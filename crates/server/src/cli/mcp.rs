//! MCP at startup: the explicit config, private host services, and the
//! account services the host selected.

use super::*;

pub(super) const MAX_MCP_CONFIG_BYTES: u64 = 1_048_576;
pub(super) const MAX_HOST_MCP_SERVICES: usize = 128;

/// A controller mutation seals its old grant before publishing the successor.
/// In-flight calls for untouched services wait for that transition. A targeted
/// cancellation, turn cancellation, or poisoned mutation lock fails closed.
pub(super) fn private_mcp_completion_allowed(
    barrier: &std::sync::RwLock<()>,
    grant_cancel: &CancellationToken,
    cancel: &dyn linden_tool_api::Cancellation,
    authority: impl Fn() -> bool,
) -> bool {
    loop {
        if grant_cancel.is_cancelled() || cancel.is_cancelled() {
            return false;
        }
        match barrier.try_read() {
            Ok(_stable) => return authority(),
            Err(std::sync::TryLockError::Poisoned(_)) => return false,
            Err(std::sync::TryLockError::WouldBlock) => {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

/// Issue one session's private MCP grant against the exact host lease that
/// exists now. Reissuing a lease for the same path never revives this handle.
pub(super) fn private_mcp_grant_for_session(
    grants: &std::sync::Arc<std::sync::RwLock<ServiceAllowlist>>,
    mutation_barrier: &std::sync::Arc<std::sync::RwLock<()>>,
    roots: &PreSessionWorkGrants,
    directory: &str,
) -> ServiceAllowlist {
    let Some(lease_id) = roots.current_grant(Path::new(directory)) else {
        return ServiceAllowlist::default();
    };
    let current = grants
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let directory = directory.to_owned();
    let roots = roots.clone();
    let completion_directory = directory.clone();
    let completion_roots = roots.clone();
    let completion_grants = grants.clone();
    let completion_barrier = mutation_barrier.clone();
    current
        .with_additional_live_gate(move || {
            roots.current_grant(Path::new(&directory)) == Some(lease_id)
        })
        .with_completion_gate(move |service_id, grant_cancel, cancel| {
            private_mcp_completion_allowed(&completion_barrier, grant_cancel, cancel, || {
                completion_roots.current_grant(Path::new(&completion_directory)) == Some(lease_id)
                    && completion_grants
                        .read()
                        .is_ok_and(|current| current.service_ids().contains(service_id))
            })
        })
}
pub(super) fn read_mcp_config(path: &PathBuf) -> Result<Vec<u8>, io::Error> {
    let mut file = std::fs::File::open(path)?;
    let mut bytes = Vec::new();
    file.by_ref()
        .take(MAX_MCP_CONFIG_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_MCP_CONFIG_BYTES {
        return Err(io::Error::other("MCP configuration is too large"));
    }
    Ok(bytes)
}

pub(super) async fn connect_mcp(options: McpOptions) -> Result<McpToolBridge, io::Error> {
    let bytes = read_mcp_config(&options.path)?;
    let parsed = parse_import(options.format, &bytes, ImportOrigin::SelectedFile)
        .map_err(|error| io::Error::other(format!("MCP configuration syntax: {error:?}")))?;
    let snapshot = CurrentSnapshot::default();
    let destination = Destination::Account {
        profile_id: "cli".into(),
    };
    let preview = preview_import(&parsed, &snapshot, &destination, Platform::Desktop);
    let decisions = preview
        .entries
        .iter()
        .map(|entry| ImportDecision {
            name: entry.name.clone(),
            kind: DecisionKind::Create,
        })
        .collect::<Vec<_>>();
    let plan = plan_import(
        &parsed,
        &decisions,
        preview.expected_revision,
        &snapshot,
        &destination,
        Platform::Desktop,
    )
    .map_err(|error| io::Error::other(format!("MCP configuration validation: {error:?}")))?;
    let mut environment = BTreeMap::new();
    for name in options.environment_names {
        let value = env::var(&name)
            .map_err(|_| io::Error::other("explicit MCP environment variable is unavailable"))?;
        environment.insert(name, value);
    }
    let bridge = McpToolBridge::new(Handle::current());
    for action in &plan.actions {
        match attach_action(
            bridge.runtime().as_ref(),
            action,
            &environment,
            Platform::Desktop,
        )
        .await
        .map_err(|error| io::Error::other(format!("MCP attachment: {error:?}")))?
        {
            AttachOutcome::Ready(_) | AttachOutcome::Disabled(_) => {}
            AttachOutcome::NeedsAuth(request) => log!(
                "MCP service {:?} requires host-managed OAuth authorization; continuing without its tools",
                request.service_id
            ),
            AttachOutcome::Failed { status, error } => log!(
                "MCP service {:?} is unavailable ({error}); continuing without its tools",
                status.id
            ),
            AttachOutcome::Skipped => {
                return Err(io::Error::other("MCP configuration was skipped"));
            }
        }
    }
    Ok(bridge)
}

/// Restore only the explicitly selected account into a fresh, host-owned
/// runtime. This is scheduled after HTTP readiness; failures stay isolated
/// and never disclose declarations, environment values, or OAuth options.
pub(super) async fn restore_private_mcp(
    options: McpPrivateOptions,
    bridge: McpToolBridge,
    grants: ServiceAllowlist,
    listing: PrivateMcpList,
    guard: std::sync::Arc<PrivateMcpRevisionGuard>,
    cancellation: CancellationToken,
) -> Result<(), io::Error> {
    // rusqlite's Connection is not Sync. Keep its entire borrowed async
    // restoration on one blocking worker; the outer future remains Send and
    // may be scheduled after HTTP readiness by the multi-threaded host.
    let handle = Handle::current();
    let rollback_grants = grants.clone();
    let failure_listing = listing.clone();
    let worker = tokio::task::spawn_blocking(move || {
        // This is a restore-only mode. A typo must not silently create a new
        // authoritative database or migrate the old JSONC configuration.
        if !options.path.is_file() {
            return Err(io::Error::other("private MCP store is unavailable"));
        }
        let store = McpConfigStore::open(&options.path)
            .map_err(|_| io::Error::other("private MCP store is unavailable"))?;
        guard
            .arm()
            .map_err(|_| io::Error::other("private MCP revision is unavailable"))?;
        let mut environment = BTreeMap::new();
        for name in options.environment_names {
            let value = env::var(&name).map_err(|_| {
                io::Error::other("explicit MCP environment variable is unavailable")
            })?;
            environment.insert(name, value);
        }
        let scope = ConfigScope {
            profile_id: options.profile_id,
            destination: ConfigDestination::Account,
        };
        let authorized_scope = scope.clone();
        let runtime = bridge.runtime();
        let mut ready_ids = HashSet::new();
        let staged_listing = listing.clone();
        let ready_listing = listing.clone();
        let result_listing = listing.clone();
        let result = handle.block_on(async {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    Err(io::Error::other("private MCP restoration cancelled"))
                }
                result = store.restore_into_empty_runtime_with_listing(
                    &scope,
                    &runtime,
                    &environment,
                    Platform::Desktop,
                    move |candidate| candidate == &authorized_scope,
                    RestoreCallbacks {
                        on_listing: move |names: Vec<String>| staged_listing.stage(names),
                        on_ready: |id: &str| {
                            ready_ids.insert(id.to_owned());
                            grants.replace(ready_ids.iter().cloned());
                            ready_listing.ready(id);
                        },
                        on_service: |service: &linden_mcp_config::RestoredService| {
                            result_listing.record(service)
                        },
                    },
                ) => result.map_err(|_| io::Error::other("private MCP restoration failed")),
            }
        });
        let mut report = match result {
            Ok(report) => report,
            Err(error) => {
                // A later revision change or shutdown must withdraw every
                // early grant, including one held by a waiting approval.
                grants.replace([]);
                return Err(error);
            }
        };
        if !guard.is_current() {
            grants.replace([]);
            listing.fail();
            return Err(io::Error::other("private MCP revision changed"));
        }
        // A restore-only host may reuse a credential bound to this exact
        // profile and service identity. It never starts a browser flow.
        let snapshot = store
            .snapshot(&scope, |candidate| candidate == &scope)
            .map_err(|_| io::Error::other("private MCP snapshot unavailable"))?;
        if snapshot.revision != report.revision {
            grants.replace([]);
            listing.fail();
            return Err(io::Error::other("private MCP revision changed"));
        }
        for service in &mut report.services {
            let resource = match &service.outcome {
                Ok(AttachOutcome::NeedsAuth(request)) if request.enabled => {
                    request.options.resource_url.clone()
                }
                _ => continue,
            };
            let Some(server) = snapshot.services.get(&service.id) else {
                continue;
            };
            let Some(reference) = store
                .service_reference(&scope, &service.id, |candidate| candidate == &scope)
                .map_err(|_| io::Error::other("private MCP service identity unavailable"))?
            else {
                continue;
            };
            if !guard.is_current() || cancellation.is_cancelled() {
                grants.replace([]);
                listing.fail();
                return Err(io::Error::other("private MCP revision changed"));
            }
            let action = PlannedAction {
                name: service.id.clone(),
                decision: DecisionKind::Create,
                server: Some(server.clone()),
            };
            // A saved grant can refresh during the first connection. Its
            // credential write ID then changes after registration, so reconnect
            // with a fresh store handle before publishing the service. This
            // also handles an independent new grant without binding its ID to
            // the old authorization object.
            for attempt in 0..2 {
                let credential_store = std::sync::Arc::new(std::sync::Mutex::new(
                    McpConfigStore::open(&options.path)
                        .map_err(|_| io::Error::other("private MCP store unavailable"))?,
                ));
                let authorized_scope = scope.clone();
                let live_guard = guard.clone();
                let live_cancel = cancellation.clone();
                let Ok(credentials) = PersistedOAuthCredentials::bind(
                    credential_store,
                    scope.clone(),
                    &service.id,
                    move |candidate| {
                        candidate == &authorized_scope
                            && live_guard.is_current()
                            && !live_cancel.is_cancelled()
                    },
                ) else {
                    break;
                };
                let Some(oauth_write_id) = store
                    .oauth_approval_write_id(
                        &scope,
                        &service.id,
                        &reference.authorization_id,
                        &|candidate| candidate == &scope,
                    )
                    .map_err(|_| io::Error::other("private MCP authorization unavailable"))?
                else {
                    // A service awaiting its first OAuth grant remains
                    // needs_auth; there is no credential generation to bind.
                    break;
                };
                let authorization = handle.block_on(async {
                    tokio::select! {
                        _ = cancellation.cancelled() => None,
                        result = linden_mcp_runtime::oauth::restore_authorization(&resource, credentials) => result.ok(),
                    }
                });
                let Some(authorization) = authorization else {
                    break;
                };
                let attached = handle.block_on(async {
                    tokio::select! {
                        _ = cancellation.cancelled() => None,
                        result = attach_authorized_action_persisted(
                            &runtime,
                            &action,
                            &environment,
                            Platform::Desktop,
                            std::sync::Arc::new(authorization),
                            (&scope, &reference, &oauth_write_id),
                        ) => Some(result),
                    }
                });
                let latest = store
                    .snapshot(&scope, |candidate| candidate == &scope)
                    .map_err(|_| io::Error::other("private MCP snapshot unavailable"))?;
                let current = store
                    .service_reference(&scope, &service.id, |candidate| candidate == &scope)
                    .map_err(|_| io::Error::other("private MCP service identity unavailable"))?;
                let current_oauth_write_id = store
                    .oauth_approval_write_id(
                        &scope,
                        &service.id,
                        &reference.authorization_id,
                        &|candidate| candidate == &scope,
                    )
                    .map_err(|_| io::Error::other("private MCP authorization unavailable"))?;
                if cancellation.is_cancelled()
                    || !guard.is_current()
                    || latest.revision != report.revision
                    || current.is_none_or(|current| {
                        current.config_ref != reference.config_ref
                            || current.authorization_id != reference.authorization_id
                    })
                {
                    grants.replace([]);
                    listing.fail();
                    return Err(io::Error::other("private MCP revision changed"));
                }
                if current_oauth_write_id.as_deref() != Some(oauth_write_id.as_str()) {
                    match handle.block_on(runtime.unregister(&service.id)) {
                        Ok(()) | Err(linden_mcp_runtime::RuntimeError::NotFound) => {}
                        Err(_) => {
                            return Err(io::Error::other("private MCP reconnect cleanup failed"));
                        }
                    }
                    if current_oauth_write_id.is_none() {
                        break;
                    }
                    if attempt == 1 {
                        return Err(io::Error::other("private MCP authorization kept changing"));
                    }
                    continue;
                }
                if let Some(Ok(outcome @ AttachOutcome::Ready(_))) = attached {
                    ready_ids.insert(service.id.clone());
                    grants.replace(ready_ids.iter().cloned());
                    listing.ready(&service.id);
                    service.outcome = Ok(outcome);
                }
                break;
            }
        }
        listing.complete(&report);
        let mut unavailable = 0usize;
        let mut needs_auth = 0usize;
        for service in report.services {
            match service.outcome {
                Ok(AttachOutcome::Ready(_)) => {}
                Ok(AttachOutcome::Disabled(_)) | Ok(AttachOutcome::Skipped) => {}
                Ok(AttachOutcome::NeedsAuth(_)) => needs_auth += 1,
                Ok(AttachOutcome::Failed { .. }) | Err(_) => unavailable += 1,
            }
        }
        let ready = ready_ids.len();
        log!(
            "private MCP restoration completed: {ready} ready, {unavailable} unavailable, {needs_auth} require authorization"
        );
        Ok(())
    });
    match worker.await {
        Ok(result) => {
            if result.is_err() {
                failure_listing.fail();
            }
            result
        }
        Err(_) => {
            rollback_grants.replace([]);
            failure_listing.fail();
            Err(io::Error::other("private MCP restoration worker failed"))
        }
    }
}

/// Read only the desktop host's explicitly supplied account configuration.
/// Never discover another application's configuration directory. This is a
/// startup snapshot; subsequent changes still come from authenticated MCP
/// management routes, not from a background file scan.
pub(super) fn host_mcp_services(config_home: &Path) -> io::Result<BTreeMap<String, Value>> {
    if !config_home.is_absolute() {
        return Err(io::Error::other("account config path must be absolute"));
    }
    let config_root = match fs::canonicalize(config_home) {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(_) => return Err(io::Error::other("account config is unavailable")),
    };
    let expected = config_root.join("linden");
    let directory = match fs::canonicalize(&expected) {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(_) => return Err(io::Error::other("account MCP config is unavailable")),
    };
    if directory != expected || !directory.is_dir() {
        return Err(io::Error::other("account MCP config directory is invalid"));
    }
    let primary = directory.join("linden.jsonc");
    let fallback = directory.join("linden.json");
    let selected = match fs::symlink_metadata(&primary) {
        Ok(_) => primary,
        Err(error) if error.kind() == io::ErrorKind::NotFound => fallback,
        Err(_) => return Err(io::Error::other("account MCP config is unavailable")),
    };
    let metadata = match fs::symlink_metadata(&selected) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(_) => return Err(io::Error::other("account MCP config is unavailable")),
    };
    if !metadata.is_file()
        || metadata.file_type().is_symlink()
        || metadata.len() > MAX_MCP_CONFIG_BYTES
    {
        return Err(io::Error::other("account MCP config is invalid"));
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    let file: File = options
        .open(selected)
        .map_err(|_| io::Error::other("account MCP config is unavailable"))?;
    let metadata = file
        .metadata()
        .map_err(|_| io::Error::other("account MCP config is unavailable"))?;
    if !metadata.is_file() || metadata.len() > MAX_MCP_CONFIG_BYTES {
        return Err(io::Error::other("account MCP config is invalid"));
    }
    let mut source = String::new();
    file.take(MAX_MCP_CONFIG_BYTES + 1)
        .read_to_string(&mut source)
        .map_err(|_| io::Error::other("account MCP config is invalid"))?;
    if source.len() as u64 > MAX_MCP_CONFIG_BYTES {
        return Err(io::Error::other("account MCP config is too large"));
    }
    let options = ParseOptions {
        allow_comments: true,
        allow_trailing_commas: true,
        ..ParseOptions::default()
    };
    let document: Value = parse_to_serde_value(&source, &options)
        .map_err(|_| io::Error::other("account MCP config is invalid"))?;
    let object = document
        .as_object()
        .ok_or_else(|| io::Error::other("account MCP config is invalid"))?;
    let Some(mcp) = object.get("mcp") else {
        return Ok(BTreeMap::new());
    };
    let mcp = mcp
        .as_object()
        .ok_or_else(|| io::Error::other("account MCP config is invalid"))?;
    let Some(servers) = mcp.get("servers") else {
        return Ok(BTreeMap::new());
    };
    let servers = servers
        .as_object()
        .filter(|servers| servers.len() <= MAX_HOST_MCP_SERVICES)
        .ok_or_else(|| io::Error::other("account MCP config is invalid"))?;
    Ok(servers
        .iter()
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect())
}
