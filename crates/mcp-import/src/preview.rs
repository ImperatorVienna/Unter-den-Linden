use crate::model::{
    CurrentSnapshot, DecisionKind, Destination, Diagnostic, DiagnosticCode as Code, Difference,
    DirectLocal, DirectRemote, ImportDecision, ImportOrigin, ImportPlan, ImportPreview,
    LocalConfig, ParsedEntry, ParsedImport, ParsedServer, PlanError, PlannedAction, Platform,
    PreviewEntry, RemoteConfig, RuntimeOptions, Severity, Source, Transport,
};
use crate::parse::{validate_limits, validate_name, validate_url};
use std::collections::{BTreeMap, BTreeSet};
use url::Url;

/// Convert a user-supplied local form to the same transient model used by
/// selected-file and pasted-text imports. No process starts here.
pub fn prepare_direct_local(input: DirectLocal) -> ParsedImport {
    let mut diagnostics = validate_name(&input.name);
    if input.command.trim().is_empty() {
        diagnostics.push(Diagnostic::blocked(Code::MissingRequired, "command"));
    }
    let name = input.name;
    let spec = ParsedServer {
        id: name.clone(),
        source: Source::DirectLocal,
        enabled: input.enabled,
        transport: Transport::Stdio,
        local: Some(LocalConfig {
            command: input.command,
            args: input.args,
            cwd: input.cwd,
            environment: input.environment,
            inherit_environment: Vec::new(),
        }),
        remote: None,
        runtime: RuntimeOptions::default(),
    };
    validate_limits(&spec, &mut diagnostics);
    ParsedImport {
        origin: ImportOrigin::DirectEntry,
        entries: vec![ParsedEntry {
            name,
            source: Source::DirectLocal,
            spec: Some(spec),
            diagnostics,
        }],
    }
}

/// Convert a user-supplied remote form to the same transient model. No DNS,
/// HTTP or OAuth request occurs here.
pub fn prepare_direct_remote(input: DirectRemote) -> ParsedImport {
    let mut diagnostics = validate_name(&input.name);
    if input.transport.is_local() {
        diagnostics.push(Diagnostic::blocked(Code::InvalidType, "transport"));
    }
    if input.oauth_disabled && input.oauth.is_some() {
        diagnostics.push(Diagnostic::blocked(Code::FieldConflict, "oauth"));
    }
    validate_url(&input.url, "url", &mut diagnostics);
    let name = input.name;
    let spec = ParsedServer {
        id: name.clone(),
        source: Source::DirectRemote,
        enabled: input.enabled,
        transport: input.transport,
        local: None,
        remote: Some(RemoteConfig {
            url: input.url,
            headers: input.headers,
            environment_headers: BTreeMap::new(),
            bearer_token_env_var: None,
            oauth: input.oauth,
            oauth_disabled: input.oauth_disabled,
        }),
        runtime: RuntimeOptions::default(),
    };
    validate_limits(&spec, &mut diagnostics);
    ParsedImport {
        origin: ImportOrigin::DirectEntry,
        entries: vec![ParsedEntry {
            name,
            source: Source::DirectRemote,
            spec: Some(spec),
            diagnostics,
        }],
    }
}

/// Pure, redacted preview. It never scans files, resolves environment
/// variables, connects to a service, or writes any configuration.
pub fn preview_import(
    parsed: &ParsedImport,
    snapshot: &CurrentSnapshot,
    destination: &Destination,
    platform: Platform,
) -> ImportPreview {
    let unauthorized = matches!(
        destination,
        Destination::Project {
            authorized: false,
            ..
        }
    );
    let entries = parsed
        .entries
        .iter()
        .map(|entry| {
            let mut diagnostics = entry.diagnostics.clone();
            if unauthorized {
                diagnostics.push(Diagnostic::blocked(
                    Code::DestinationNotAuthorized,
                    "destination",
                ));
            }
            let existing = snapshot.services.get(&entry.name);
            let difference = match (&entry.spec, existing) {
                (Some(candidate), Some(existing)) if candidate.same_configuration(existing) => {
                    Difference::Unchanged
                }
                (_, Some(_)) => Difference::Changed,
                _ => Difference::New,
            };
            if existing.is_some() {
                diagnostics.push(Diagnostic::warning(Code::ExistingName, "name"));
            }
            if let Some(spec) = &entry.spec {
                if platform == Platform::Chat && spec.transport.is_local() && spec.enabled {
                    diagnostics.push(Diagnostic::blocked(
                        Code::UnavailableOnPlatform,
                        "transport",
                    ));
                }
                if let Some(local) = &spec.local {
                    if !local.inherit_environment.is_empty() {
                        diagnostics
                            .push(Diagnostic::warning(Code::UnresolvedReference, "env_vars"));
                    }
                }
                if let Some(remote) = &spec.remote {
                    if !remote.environment_headers.is_empty()
                        || remote.bearer_token_env_var.is_some()
                    {
                        diagnostics.push(Diagnostic::warning(
                            Code::UnresolvedReference,
                            "environment_headers",
                        ));
                    }
                }
            }
            let remote_origin = entry
                .spec
                .as_ref()
                .and_then(|spec| spec.remote.as_ref())
                .and_then(|remote| Url::parse(&remote.url).ok())
                .map(|url| url.origin().ascii_serialization());
            PreviewEntry {
                name: entry.name.clone(),
                source: entry.source,
                transport: entry.spec.as_ref().map(|spec| spec.transport),
                enabled: entry.spec.as_ref().map(|spec| spec.enabled),
                remote_origin,
                already_exists: existing.is_some(),
                difference,
                diagnostics,
            }
        })
        .collect();
    ImportPreview {
        expected_revision: snapshot.revision,
        entries,
    }
}

/// Validate user choices against the exact snapshot used for preview. The
/// result is only an in-memory plan containing original values. It is not a
/// persistent commit: a future storage adapter must recheck revision and
/// authorization, move secrets into local credential references, atomically
/// write config, then request a runtime refresh.
pub fn plan_import(
    parsed: &ParsedImport,
    decisions: &[ImportDecision],
    expected_revision: u64,
    snapshot: &CurrentSnapshot,
    destination: &Destination,
    platform: Platform,
) -> Result<ImportPlan, PlanError> {
    if expected_revision != snapshot.revision {
        return Err(PlanError::RevisionChanged);
    }
    if matches!(
        destination,
        Destination::Project {
            authorized: false,
            ..
        }
    ) {
        return Err(PlanError::UnauthorizedDestination);
    }
    let known: BTreeSet<_> = parsed
        .entries
        .iter()
        .map(|entry| entry.name.as_str())
        .collect();
    let mut selected = BTreeMap::new();
    for decision in decisions {
        if !known.contains(decision.name.as_str()) {
            return Err(PlanError::UnknownDecision);
        }
        if selected
            .insert(decision.name.as_str(), decision.kind)
            .is_some()
        {
            return Err(PlanError::DuplicateDecision);
        }
    }
    let preview = preview_import(parsed, snapshot, destination, platform);
    let mut actions = Vec::new();
    for (entry, shown) in parsed.entries.iter().zip(preview.entries.iter()) {
        let kind = *selected
            .get(entry.name.as_str())
            .ok_or(PlanError::MissingDecision)?;
        if kind == DecisionKind::Skip {
            actions.push(PlannedAction {
                name: entry.name.clone(),
                decision: kind,
                server: None,
            });
            continue;
        }
        if shown
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.severity == Severity::Blocked)
        {
            return Err(PlanError::BlockedEntry);
        }
        let server = entry.spec.as_ref().ok_or(PlanError::BlockedEntry)?;
        match kind {
            DecisionKind::Create if snapshot.services.contains_key(&entry.name) => {
                return Err(PlanError::NameAlreadyExists);
            }
            DecisionKind::Replace => {
                let existing = snapshot
                    .services
                    .get(&entry.name)
                    .ok_or(PlanError::ReplacementMissing)?;
                if existing.transport.is_local() != server.transport.is_local() {
                    return Err(PlanError::TransportChange);
                }
            }
            _ => {}
        }
        actions.push(PlannedAction {
            name: entry.name.clone(),
            decision: kind,
            server: Some(server.clone()),
        });
    }
    Ok(ImportPlan {
        expected_revision,
        destination: destination.clone(),
        platform,
        actions,
    })
}
