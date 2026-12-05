mod compaction_summary;
mod host_control;
mod private_mcp_control;

use jsonc_parser::{parse_to_serde_value, ParseOptions};
#[cfg(feature = "coding")]
use linden_desktop_tools::jobs::{SessionJobs, ShellJobs};
#[cfg(feature = "coding")]
use linden_desktop_tools::shell::{ShellEnvironment, ShellLeaseRegistry, ShellRunner};
use linden_mcp_config::{
    attach_action, attach_authorized_action_persisted,
    store::{ConfigDestination, ConfigScope, McpConfigStore},
    AttachOutcome, PersistedOAuthCredentials, RestoreCallbacks,
};
use linden_mcp_import::{
    parse_import, plan_import, preview_import, CurrentSnapshot, DecisionKind, Destination,
    ImportDecision, ImportFormat, ImportOrigin, PlannedAction, Platform,
};
use linden_mcp_tool_bridge::{McpToolBridge, ServiceAllowlist};
use linden_model_adapter::{ModelGenerationOptions, ModelSettings};
use linden_model_http::GatewayModelClient;
use linden_protocol::{CatalogModel, TextModel, TextProtocol, ToolChoice};
use linden_server::{
    log_file_line, log_line, router, ModelRuntimeConfig, PreSessionWorkGrants, PrivateMcpList,
    PrivateMcpRevisionGuard, ServerState, ToolRuntime,
};
#[cfg(all(test, feature = "coding"))]
use linden_session_store::SessionStore;
use linden_session_store::{ExclusiveDatabaseOwner, SessionInfo, SessionMode};
use linden_tool_router::{
    ApprovalContext, ApprovalPolicy, BackendFailure, PolicyDecision, ToolSource, WorkspaceAccess,
};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::env;
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
#[cfg(unix)]
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

macro_rules! log {
    ($($argument:tt)*) => { log_line(&format!($($argument)*)) };
}

mod args;
mod mcp;
mod models;
mod policy;
// These exercise work folders, Git and the file and shell tools.
#[cfg(all(test, feature = "coding"))]
mod tests;

use self::args::*;
use self::mcp::*;
use self::models::*;
use self::policy::*;

/// Stop the engine on Ctrl-C or SIGTERM. A host control channel also stops it when closed.
async fn stop_requested() {
    #[cfg(unix)]
    {
        let terminate = async {
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(mut signal) => {
                    signal.recv().await;
                }
                Err(_) => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

pub async fn run() -> Result<(), Box<dyn Error>> {
    // Why a provider rejected a request goes to the local engine log only.
    linden_model_http::set_provider_rejection_log(log_file_line);
    let result = serve().await;
    if let Err(error) = &result {
        log!("Engine stopped: {error}");
    }
    result
}

async fn serve() -> Result<(), Box<dyn Error>> {
    let options = parse_args().map_err(io::Error::other)?;
    // The host owns stdin/stdout as the control channel; nothing else may
    // write to stdout, and logs go to stderr.
    let host_control_stream = options.host_control.then(host_control::Channel::stdio);
    let explicit_mcp_config = options.mcp.is_some();
    let private_mcp_config = options.mcp_private.is_some();
    let password = env::var("LINDEN_HTTP_PASSWORD")
        .map_err(|_| io::Error::other("LINDEN_HTTP_PASSWORD is required"))?;
    if password.is_empty() {
        return Err(io::Error::other("LINDEN_HTTP_PASSWORD must not be empty").into());
    }
    // A desktop host starts the engine in its account location; account-wide
    // MCP services are registered there.
    let startup_directory = env::current_dir()?;
    let desktop_host = options.desktop_host;
    if desktop_host && !options.host_control {
        return Err(io::Error::other("--desktop-host requires --host-control").into());
    }
    if private_mcp_config && desktop_host {
        return Err(
            io::Error::other("private MCP restore cannot be combined with --desktop-host").into(),
        );
    }
    // Read only the named file and explicitly allowed environment variables.
    // Invalid configuration and model catalog failures stop startup before
    // SQLite is created. An unavailable MCP service never blocks healthy ones.
    let mcp_bridge = match options.mcp {
        Some(mcp) => {
            let grant = match mcp.grant_directory.as_ref() {
                Some(directory) => {
                    let canonical = std::fs::canonicalize(directory)?;
                    if !canonical.is_dir() {
                        return Err(
                            io::Error::other("MCP grant directory is not a directory").into()
                        );
                    }
                    Some((
                        canonical,
                        mcp.allow_service_ids
                            .iter()
                            .cloned()
                            .collect::<HashSet<_>>(),
                    ))
                }
                None => None,
            };
            Some((connect_mcp(mcp).await?, grant))
        }
        None => None,
    };
    // An unreachable gateway does not stop the engine: conversations, local
    // models and everything else work, and the cloud catalogue is read again
    // when a client next asks for models. Missing credentials or a model
    // configuration the gateway contradicts still stop it.
    let mut unread_default_model = None;
    let (model_catalog, cloud_source) = match options.model {
        Some((origin, id, protocol, generation, compaction_buffer)) => {
            let bearer = env::var("LINDEN_MODEL_BEARER").map_err(|_| {
                io::Error::other("LINDEN_MODEL_BEARER is required with model options")
            })?;
            match model_config(
                origin.clone(),
                id.clone(),
                protocol,
                generation,
                compaction_buffer,
            )
            .await
            {
                Ok(StartupModelCatalog {
                    default_model_id,
                    runtimes,
                    cloud_source,
                }) => (Some((default_model_id, runtimes)), Some(cloud_source)),
                Err(CatalogError::Unavailable(reason)) => {
                    log!("Cloud model catalog unavailable at startup: {reason}");
                    unread_default_model = Some(id);
                    (None, Some((origin, bearer)))
                }
                Err(CatalogError::Invalid(error)) => return Err(error.into()),
            }
        }
        None => (None, None),
    };
    let parent = options
        .database
        .parent()
        .ok_or("database path has no parent")?;
    let chat_directory = options
        .chat_directory
        .clone()
        .unwrap_or_else(|| parent.join("chat-workspace"));
    let config_home = env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| parent.join("config"));
    // Only a desktop host's account configuration is read; generic CLI
    // invocations do not inspect an unrelated XDG configuration tree.
    // A broken account MCP file leaves MCP services out for this run (and
    // unsaved, so the file is not overwritten); it does not stop the engine.
    let account_mcp = if !explicit_mcp_config && !private_mcp_config && desktop_host {
        match host_mcp_services(&config_home) {
            Ok(entries) => Some(entries),
            Err(error) => {
                log!("Account MCP services unavailable: {error}");
                None
            }
        }
    } else {
        None
    };
    let database_owner = ExclusiveDatabaseOwner::open(&options.database)?;
    let listener = TcpListener::bind((options.hostname.as_str(), options.port)).await?;
    let address = listener.local_addr()?;
    let url = format!("http://{address}");
    let mut state =
        ServerState::new_with_exclusive_database_owner(database_owner, password, url.clone())?;
    // Before any worker or HTTP route exists, reconcile only claimless runs
    // whose previous CLI lock and database inodes are continuously proven.
    #[cfg(unix)]
    let recovered_at_ms = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    #[cfg(unix)]
    let claimless_settled = state
        .settle_claimless_accepted_runs_after_exclusive_lock(recovered_at_ms)
        .map_err(io::Error::other)?;
    #[cfg(unix)]
    if claimless_settled > 0 {
        log!(
            "Crash recovery: {claimless_settled} proven orphaned claimless run(s) settled as failed/internal; model and tools were not replayed"
        );
    }
    let trusted_work_roots = PreSessionWorkGrants::default();
    #[cfg(feature = "coding")]
    let shell_leases = ShellLeaseRegistry::default();
    // Background shell commands keep their output logs in the engine's own
    // data directory, next to the session database. Session store v32 renamed
    // the job records to tasks; the logs kept under the old name go with it.
    #[cfg(feature = "coding")]
    let shell_jobs = {
        let _ = std::fs::remove_dir_all(parent.join("jobs"));
        ShellJobs::new(parent.join("tasks"))
    };
    #[cfg(feature = "coding")]
    {
        state = state
            .with_shell_jobs(shell_jobs.clone())
            .with_conversation_files(parent.join("conversation-files"));
    }
    #[cfg(feature = "coding")]
    if options.host_control {
        trusted_work_roots.enable_call_selection(&chat_directory);
    }
    state = state.with_pre_session_work_grants(trusted_work_roots.clone());
    let prompt_chat_directory = chat_directory.clone();
    let prompt_work_roots = trusted_work_roots.clone();
    state = state.with_prompt_attachment_roots(move |session| {
        granted_workspace_roots(session, &prompt_chat_directory, &prompt_work_roots)
    });
    // Skills, terminals, agent settings and local models are each optional:
    // one that cannot start is logged and left out.
    if options.host_control {
        if let Err(error) = fs::create_dir_all(config_home.join("linden/skills")) {
            log!("Skills folder unavailable: {error}");
        }
    }
    let with_skills = state.clone().with_skill_catalog(
        config_home.join("linden/skills"),
        config_home.join("linden"),
        startup_directory.clone(),
        chat_directory.clone(),
    );
    state = match with_skills {
        Ok(with_skills) => with_skills,
        Err(error) => {
            log!("Skills unavailable: {error}");
            state
        }
    }
    .with_folderless_chat_directory(chat_directory.clone());
    let client_mcp_log = env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .map(|directory| directory.join("linden/log/linden.log"));
    state = state.with_client_mcp(client_mcp_log);
    // The desktop host gives the engine this explicit user-environment
    // snapshot. PTY is a user-operated endpoint, never a model tool. A missing
    // snapshot leaves it unavailable; do not inherit the engine environment.
    #[cfg(feature = "coding")]
    if env::var_os("LINDEN_TERMINAL_ENVIRONMENT").is_some() {
        let terminal = env::var("LINDEN_TERMINAL_ENVIRONMENT")
            .map_err(|_| "terminal environment is not valid UTF-8")
            .and_then(|snapshot| state.clone().with_terminal_registry(&snapshot));
        match terminal {
            Ok(with_terminal) => state = with_terminal,
            Err(error) => log!("Terminals unavailable: {error}"),
        }
    }
    match env::var("LINDEN_AGENT_SNAPSHOT") {
        Ok(content) => {
            // An invalid snapshot falls back to the built-in agents.
            state = match state.clone().with_agent_snapshot(&content) {
                Ok(with_agents) => with_agents,
                Err(error) => {
                    log!("Agent snapshot invalid, using built-in agents: {error}");
                    state.with_agent_snapshot("{}").map_err(io::Error::other)?
                }
            };
            if let Some(config_root) = env::var_os("XDG_CONFIG_HOME") {
                // The desktop host supplies this exact directory; do not inspect
                // another application's default config location implicitly.
                match state
                    .clone()
                    .with_agent_config_directory(PathBuf::from(config_root).join("linden"))
                {
                    Ok(with_settings) => state = with_settings,
                    Err(error) => log!("Agent settings document unavailable: {error}"),
                }
            }
        }
        Err(env::VarError::NotPresent) => {}
        Err(env::VarError::NotUnicode(_)) => {
            log!("Agent snapshot is not UTF-8, using built-in agents");
            state = state.with_agent_snapshot("{}").map_err(io::Error::other)?;
        }
    }
    if let Some((default_model_id, catalog)) = model_catalog {
        if !catalog.is_empty() {
            state = state
                .with_model_catalog(&default_model_id, catalog)
                .map_err(io::Error::other)?;
        }
    }
    if let Some(id) = unread_default_model {
        state = state.with_default_cloud_model_id(id);
    }
    if let Some((origin, bearer)) = cloud_source {
        state = state.with_cloud_model_refresh(move || {
            let (origin, bearer) = (origin.clone(), bearer.clone());
            Box::pin(async move { cloud_catalog(origin, bearer).await })
        });
    }
    if let Some(origin) = options.local_model_origin {
        let local = env::var("LINDEN_LOCAL_MODEL_BEARER")
            .map_err(|_| "LINDEN_LOCAL_MODEL_BEARER is required with --local-model-origin")
            .and_then(|bearer| state.clone().with_local_model_service(origin, bearer));
        match local {
            Ok(with_local) => state = with_local,
            Err(error) => log!("Local models unavailable: {error}"),
        }
    }
    let memory_directory = options
        .memory_directory
        .clone()
        .unwrap_or_else(|| config_home.join("linden"));
    state = state.with_memory_directory(memory_directory.clone());
    // Tools are assembled for every turn whose model takes them; whether any
    // model does is decided per turn, not by the startup catalogue.
    {
        let tool_work_roots = trusted_work_roots.clone();
        let private_chat = chat_directory.clone();
        let tool_skills_root = config_home.join("linden/skills");
        #[cfg(feature = "coding")]
        let tool_shell_leases = shell_leases.clone();
        #[cfg(feature = "coding")]
        let tool_shell_jobs = shell_jobs.clone();
        state = state.with_tool_factory(move |session, places| {
            native_question_runtime(
                session,
                places,
                &private_chat,
                &memory_directory,
                &tool_skills_root,
                &tool_work_roots,
                #[cfg(feature = "coding")]
                ShellAccess {
                    leases: &tool_shell_leases,
                    jobs: &tool_shell_jobs,
                },
            )
        });
    }
    // A private account restore starts from an empty bridge. Each service is
    // granted only after its own readiness and scope/revision checks.
    let mut private_restore = options.mcp_private.map(|private| {
        let bridge = McpToolBridge::new(Handle::current());
        let guard = std::sync::Arc::new(PrivateMcpRevisionGuard::new(
            private.path.clone(),
            private.profile_id.clone(),
        ));
        let listing = PrivateMcpList::new(bridge.runtime(), chat_directory.clone())
            .with_revision_guard(guard.clone());
        let live_guard = guard.clone();
        let grants = std::sync::Arc::new(std::sync::RwLock::new(
            ServiceAllowlist::default().with_live_gate(move || live_guard.is_current()),
        ));
        let mutation_barrier = std::sync::Arc::new(std::sync::RwLock::new(()));
        (private, bridge, grants, listing, guard, mutation_barrier)
    });
    // The host registers its built-in services over the authenticated
    // MCP management routes after startup. Keep a runtime even without a
    // startup config file so the first registration can be connected.
    let (bridge, static_grant) =
        mcp_bridge.unwrap_or_else(|| (McpToolBridge::new(Handle::current()), None));
    bridge
        .runtime()
        .set_session_context_services(options.session_context_service_ids.clone());
    if let Some((_, private_bridge, ..)) = &private_restore {
        private_bridge
            .runtime()
            .set_session_context_services(options.session_context_service_ids.clone());
    }
    if let Some(service) = options.compaction_service_id.clone() {
        let mut bridges = vec![bridge.clone()];
        if let Some((_, private_bridge, ..)) = &private_restore {
            bridges.push(private_bridge.clone());
        }
        for host in &bridges {
            host.runtime().set_host_only_services([service.clone()]);
        }
        let handle = Handle::current();
        state = state.with_compaction_selector(move |_, model| {
            compaction_summary::select(&handle, &bridges, &service, model)
        });
    }
    state = state.with_ask_actions(options.ask_actions.clone());
    if options.folder_requests {
        state = state.with_folder_requests();
    }
    if !options.chat_mcp_service_ids.is_empty() {
        let chat = options.chat_mcp_service_ids.clone();
        state = state.with_chat_mcp_service_grants(move |_| ServiceAllowlist::new(chat.clone()));
    }
    // MCP actions use the same last-match-wins session rules as local tools.
    // A connected service is never an automatic authorization by itself.
    state = state.with_mcp_approval_policy(|session| Box::new(session_file_policy(session)));
    let static_grants = move |session: &SessionInfo| {
        let Some((directory, allowed)) = &static_grant else {
            return ServiceAllowlist::default();
        };
        // Explicit CLI grants remain limited to the exact canonical work
        // directory and never imply a grant for the private chat folder.
        let matches =
            std::fs::canonicalize(&session.directory).is_ok_and(|current| current == *directory);
        if matches {
            ServiceAllowlist::new(allowed.iter().cloned())
        } else {
            ServiceAllowlist::default()
        }
    };
    let account_restore = if let Some((
        _,
        private_bridge,
        private_grants,
        private_listing,
        _,
        private_mutation_barrier,
    )) = &private_restore
    {
        let grants = private_grants.clone();
        let mutation_barrier = private_mutation_barrier.clone();
        let private_work_roots = trusted_work_roots.clone();
        state = state
            .with_mcp_bridge(private_bridge.clone(), Handle::current())
            .with_private_mcp_list(private_listing.clone())
            .with_mcp_service_grants(move |session| match session.mode {
                SessionMode::Chat | SessionMode::Unclassified => ServiceAllowlist::default(),
                SessionMode::Work => private_mcp_grant_for_session(
                    &grants,
                    &mutation_barrier,
                    &private_work_roots,
                    &session.directory,
                ),
            });
        None
    } else if let Some(entries) = account_mcp {
        state = state.with_mcp_registry_for_account(
            bridge,
            Handle::current(),
            static_grants,
            startup_directory,
            chat_directory,
        );
        Some(entries)
    } else {
        state = state.with_mcp_registry(bridge, Handle::current(), static_grants);
        None
    };
    // Reserve saved names before HTTP management routes can accept edits.
    // No MCP network connection is attempted in this readiness path.
    let account_restore = account_restore.filter(|entries| {
        state
            .stage_account_mcp_services(entries)
            .map_err(|error| log!("Saved account MCP services not restored: {error}"))
            .is_ok()
    });
    // The sidecar lock was acquired before opening this database. A lone,
    // unclaimed old move can be committed without invoking model or tools;
    // the fresh host work-root lease table remains empty.
    #[cfg(all(unix, feature = "coding"))]
    let (recovered, invalid, deferred) = state
        .recover_unclaimed_moves_after_exclusive_lock()
        .map_err(io::Error::other)?;
    #[cfg(all(unix, feature = "coding"))]
    if recovered + invalid + deferred > 0 {
        log!(
            "Crash recovery: {} move(s) completed, {} invalid target(s), {} deferred",
            recovered,
            invalid,
            deferred
        );
    }
    // At this point all trusted model/tool host configuration is available,
    // while no HTTP route can admit another run. Only this path may transfer
    // execution claims.
    #[cfg(unix)]
    let (resumed, exhausted, deferred) = state
        .recover_orphaned_runs_after_exclusive_lock()
        .map_err(io::Error::other)?;
    #[cfg(unix)]
    if resumed + exhausted + deferred > 0 {
        log!("Crash recovery: {resumed} resumed, {exhausted} exhausted, {deferred} deferred");
    }
    let private_control_init = if host_control_stream.is_some() {
        private_restore.take().map(
            |(options, bridge, grants, listing, guard, mutation_barrier)| {
                private_mcp_control::Init {
                    options,
                    bridge,
                    grants,
                    listing,
                    guard,
                    mutation_barrier,
                    handle: Handle::current(),
                }
            },
        )
    } else {
        None
    };
    let host_control_cancel = CancellationToken::new();
    // Set once the channel ends for any reason other than engine shutdown.
    let host_gone = CancellationToken::new();
    let revocation = host_control::WorkRootRevocation {
        #[cfg(feature = "coding")]
        pty: state.terminal_revoke_handle(),
        #[cfg(feature = "coding")]
        shell: shell_leases.clone(),
    };
    let listening = format!("{} listening on {url}", env!("CARGO_BIN_NAME"));
    let host_control_task = match host_control_stream {
        Some(mut stream) => {
            // The ready frame is the host's signal that HTTP is up.
            stream.announce_ready(&url)?;
            Some(stream)
        }
        None => {
            println!("{listening}");
            None
        }
    }
    .map(|stream| {
        let grants = trusted_work_roots.clone();
        let cancellation = host_control_cancel.clone();
        let host_gone = host_gone.clone();
        tokio::task::spawn_blocking(move || {
            if host_control::serve_with_private(
                stream,
                grants,
                cancellation,
                private_control_init,
                Some(config_home.join("linden/skills")),
                revocation,
            )
            .is_err()
            {
                log!("Host control channel closed after a protocol error");
            }
            host_gone.cancel();
        })
    });
    log_file_line(&listening);
    // The desktop host kills the engine if /api/linden/info does not answer in
    // roughly 30 seconds. Saved MCP services can each take that long to time
    // out, so restore them after HTTP starts and report their live status as
    // pending/connected/failed instead of holding up the readiness probe.
    let restore_task = account_restore.map(|entries| {
        let state = state.clone();
        tokio::spawn(async move {
            match state.bootstrap_account_mcp_services(entries).await {
                Ok((_, unavailable)) if unavailable > 0 => {
                    log!("{unavailable} saved account MCP service(s) could not be restored");
                }
                Ok(_) => {}
                Err(_) => log!("Saved account MCP service restoration failed"),
            }
        })
    });
    let private_restore_cancel = CancellationToken::new();
    let private_restore_task = private_restore.map(
        |(options, bridge, grants, listing, guard, _mutation_barrier)| {
            let grants = grants
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            let cancellation = private_restore_cancel.clone();
            tokio::spawn(async move {
                if restore_private_mcp(
                    options,
                    bridge,
                    grants,
                    listing,
                    guard,
                    cancellation.clone(),
                )
                .await
                .is_err()
                    && !cancellation.is_cancelled()
                {
                    log!("Private MCP service restoration failed");
                }
            })
        },
    );
    #[cfg(feature = "coding")]
    {
        let interrupted = state.start_shell_jobs(Handle::current());
        if interrupted > 0 {
            log!("{interrupted} background command(s) from the previous engine were interrupted");
        }
    }
    let result = axum::serve(listener, router(state))
        .with_graceful_shutdown(async move {
            // Without its host the engine has no one to serve: every lease
            // is already revoked when the channel ends.
            tokio::select! {
                _ = stop_requested() => {}
                _ = host_gone.cancelled() => {
                    log_file_line("Host control channel ended; stopping engine");
                }
            }
            // Open event streams would hold a graceful shutdown forever.
            tokio::spawn(async {
                tokio::time::sleep(Duration::from_secs(3)).await;
                log_file_line("Engine stopped without waiting for open connections");
                std::process::exit(0);
            });
        })
        .await;
    private_restore_cancel.cancel();
    host_control_cancel.cancel();
    if let Some(task) = host_control_task {
        let _ = task.await;
    }
    if let Some(task) = restore_task {
        task.abort();
        let _ = task.await;
    }
    if let Some(task) = private_restore_task {
        let _ = task.await;
    }
    result?;
    Ok(())
}
