use linden_mcp_config::{resolve_server, ResolveError};
use linden_mcp_import::{
    LocalConfig, OAuthOptions, ParsedServer, Platform, RemoteConfig, RuntimeOptions, Source,
    Transport,
};
use linden_mcp_runtime::{McpProtocolMode, TransportSpec};
use std::{collections::BTreeMap, time::Duration};

fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn remote(source: Source) -> ParsedServer {
    ParsedServer {
        id: "demo".into(),
        source,
        enabled: true,
        transport: Transport::StreamableHttp,
        local: None,
        remote: Some(RemoteConfig {
            url: "https://example.com/mcp".into(),
            headers: BTreeMap::new(),
            environment_headers: BTreeMap::new(),
            bearer_token_env_var: None,
            oauth: None,
            oauth_disabled: false,
        }),
        runtime: RuntimeOptions::default(),
    }
}

fn local(source: Source) -> ParsedServer {
    ParsedServer {
        id: "local".into(),
        source,
        enabled: true,
        transport: Transport::Stdio,
        local: Some(LocalConfig {
            command: "demo-command".into(),
            args: vec!["arg".into()],
            cwd: None,
            environment: BTreeMap::new(),
            inherit_environment: Vec::new(),
        }),
        remote: None,
        runtime: RuntimeOptions::default(),
    }
}

#[test]
fn claude_templates_use_only_supplied_environment_and_default() {
    let mut source = remote(Source::ClaudeJson);
    let remote = source.remote.as_mut().unwrap();
    remote.url = "https://${HOST}/mcp?scope=${SCOPE:-default}".into();
    remote.headers.insert("x-fixture".into(), "${VALUE}".into());
    let resolved = resolve_server(
        &source,
        &env(&[("HOST", "example.com"), ("VALUE", "fixture")]),
        Platform::Chat,
    )
    .unwrap();
    let TransportSpec::StreamableHttp { url, headers } = resolved.runtime.transport else {
        panic!("wrong transport")
    };
    assert_eq!(url, "https://example.com/mcp?scope=default");
    assert_eq!(headers["x-fixture"], "fixture");
    assert!(matches!(
        resolve_server(&source, &env(&[("HOST", "example.com")]), Platform::Chat),
        Err(ResolveError::MissingEnvironment)
    ));
    source.remote.as_mut().unwrap().url = "https://${HOST/mcp".into();
    assert!(matches!(
        resolve_server(
            &source,
            &env(&[("HOST", "example.com"), ("VALUE", "fixture")]),
            Platform::Chat
        ),
        Err(ResolveError::InvalidReference)
    ));
}

#[test]
fn opencode_template_and_codex_environment_header_and_bearer() {
    let mut legacy = remote(Source::OpenCodeJsonc);
    legacy.remote.as_mut().unwrap().url = "https://{env:HOST}/mcp".into();
    let resolved =
        resolve_server(&legacy, &env(&[("HOST", "example.com")]), Platform::Desktop).unwrap();
    let TransportSpec::StreamableHttp { url, .. } = resolved.runtime.transport else {
        panic!("wrong transport")
    };
    assert_eq!(url, "https://example.com/mcp");

    let mut codex = remote(Source::CodexToml);
    let remote = codex.remote.as_mut().unwrap();
    remote
        .environment_headers
        .insert("x-project".into(), "PROJECT".into());
    remote.bearer_token_env_var = Some("TOKEN".into());
    let resolved = resolve_server(
        &codex,
        &env(&[("PROJECT", "demo"), ("TOKEN", "fake")]),
        Platform::Chat,
    )
    .unwrap();
    let TransportSpec::StreamableHttp { headers, .. } = resolved.runtime.transport else {
        panic!("wrong transport")
    };
    assert_eq!(headers["x-project"], "demo");
    assert_eq!(headers["authorization"], "Bearer fake");
}

#[test]
fn static_and_environment_headers_cannot_override_each_other() {
    let mut source = remote(Source::CodexToml);
    let remote = source.remote.as_mut().unwrap();
    remote
        .headers
        .insert("Authorization".into(), "Bearer fixture".into());
    remote.bearer_token_env_var = Some("TOKEN".into());
    assert!(matches!(
        resolve_server(&source, &env(&[("TOKEN", "other")]), Platform::Chat),
        Err(ResolveError::HeaderConflict)
    ));
    source.remote.as_mut().unwrap().bearer_token_env_var = None;
    source
        .remote
        .as_mut()
        .unwrap()
        .headers
        .insert("x-bad".into(), "line\nbreak".into());
    assert!(matches!(
        resolve_server(&source, &env(&[]), Platform::Chat),
        Err(ResolveError::InvalidHeader)
    ));
}

#[test]
fn resolved_url_must_still_be_valid_and_never_embed_credentials() {
    let mut source = remote(Source::ClaudeJson);
    source.remote.as_mut().unwrap().url = "https://${HOST}/mcp".into();
    for host in [
        "bad host",
        "user:pass@example.com",
        "example.com/#fragment",
        "example.com\n",
    ] {
        assert!(matches!(
            resolve_server(&source, &env(&[("HOST", host)]), Platform::Chat),
            Err(ResolveError::InvalidUrl)
        ));
    }
}

#[test]
fn oauth_options_disabled_state_and_timeouts_survive_resolution() {
    let mut source = remote(Source::DirectRemote);
    source.enabled = false;
    source.remote.as_mut().unwrap().oauth = Some(OAuthOptions {
        client_id: Some("demo-client".into()),
        ..Default::default()
    });
    source.runtime.startup_timeout_ms = Some(1200);
    source.runtime.catalog_timeout_ms = Some(1800);
    source.runtime.tool_timeout_ms = Some(2400);
    source.runtime.codemode = Some(true);
    let resolved = resolve_server(&source, &env(&[]), Platform::Chat).unwrap();
    assert!(!resolved.runtime.enabled);
    assert_eq!(
        resolved.runtime.connect_timeout,
        Duration::from_millis(1200)
    );
    assert_eq!(
        resolved.runtime.catalog_timeout,
        Some(Duration::from_millis(1800))
    );
    assert_eq!(resolved.runtime.call_timeout, Duration::from_millis(2400));
    assert_eq!(
        resolved.oauth.unwrap().client_id.as_deref(),
        Some("demo-client")
    );
    assert_eq!(resolved.compatibility.codemode, Some(true));
    source.runtime.tool_timeout_ms = Some(0);
    assert!(matches!(
        resolve_server(&source, &env(&[]), Platform::Chat),
        Err(ResolveError::InvalidDefinition)
    ));
    // Long tools (image generation runs up to five minutes) may wait up to ten.
    source.runtime.tool_timeout_ms = Some(600_000);
    assert_eq!(
        resolve_server(&source, &env(&[]), Platform::Chat)
            .unwrap()
            .runtime
            .call_timeout,
        Duration::from_secs(600)
    );
    source.runtime.tool_timeout_ms = Some(600_001);
    assert!(matches!(
        resolve_server(&source, &env(&[]), Platform::Chat),
        Err(ResolveError::InvalidDefinition)
    ));
    source.runtime.tool_timeout_ms = Some(2400);
    source.runtime.catalog_timeout_ms = Some(0);
    assert!(matches!(
        resolve_server(&source, &env(&[]), Platform::Chat),
        Err(ResolveError::InvalidDefinition)
    ));
}

#[test]
fn stdio_is_unavailable_in_chat_or_without_desktop_feature() {
    let source = local(Source::CodexToml);
    assert!(matches!(
        resolve_server(&source, &env(&[]), Platform::Chat),
        Err(ResolveError::UnavailableOnPlatform)
    ));
    #[cfg(not(feature = "desktop-stdio"))]
    assert!(matches!(
        resolve_server(&source, &env(&[]), Platform::Desktop),
        Err(ResolveError::UnavailableOnPlatform)
    ));
}

#[cfg(feature = "desktop-stdio")]
#[test]
fn desktop_stdio_resolves_inherited_environment_without_process_lookup() {
    let mut source = local(Source::ClaudeJson);
    let local = source.local.as_mut().unwrap();
    local.command = "${PROGRAM}".into();
    local.args = vec!["--token=${TOKEN}".into()];
    local.cwd = Some("${ROOT}".into());
    local.inherit_environment = vec!["TOKEN".into()];
    local
        .environment
        .insert("EXPLICIT".into(), "${TOKEN}".into());
    let resolved = resolve_server(
        &source,
        &env(&[
            ("PROGRAM", "demo-command"),
            ("TOKEN", "fixture"),
            ("ROOT", "/tmp"),
        ]),
        Platform::Desktop,
    )
    .unwrap();
    let TransportSpec::Stdio {
        program,
        args,
        cwd,
        environment,
    } = resolved.runtime.transport
    else {
        panic!("wrong transport")
    };
    assert_eq!(program, "demo-command");
    assert_eq!(args, vec!["--token=fixture"]);
    assert_eq!(cwd.unwrap().to_str(), Some("/tmp"));
    assert_eq!(environment["TOKEN"], "fixture");
    assert_eq!(environment["EXPLICIT"], "fixture");
    assert!(matches!(
        resolve_server(
            &source,
            &env(&[("PROGRAM", "demo-command"), ("ROOT", "/tmp")]),
            Platform::Desktop
        ),
        Err(ResolveError::MissingEnvironment)
    ));
}

#[test]
fn explicit_import_plan_resolves_three_formats_without_scanning() {
    use linden_mcp_import::{
        parse_import, plan_import, CurrentSnapshot, DecisionKind, Destination, ImportDecision,
        ImportFormat, ImportOrigin,
    };
    let fixtures: &[(ImportFormat, &[u8], bool)] = &[
        (
            ImportFormat::ClaudeJson,
            br#"{"mcpServers":{"demo":{"type":"http","url":"https://example.com/mcp"}}}"#,
            true,
        ),
        (
            ImportFormat::CodexToml,
            b"[mcp_servers.demo]\nurl = 'https://example.com/mcp'\nenabled = false\n",
            false,
        ),
        (
            ImportFormat::OpenCodeJsonc,
            br#"{"mcp":{"servers":{"demo":{"type":"remote","url":"https://example.com/mcp","disabled":true}}}}"#,
            false,
        ),
    ];
    for (format, bytes, enabled) in fixtures {
        let parsed = parse_import(*format, bytes, ImportOrigin::Pasted).unwrap();
        let plan = plan_import(
            &parsed,
            &[ImportDecision {
                name: "demo".into(),
                kind: DecisionKind::Create,
            }],
            0,
            &CurrentSnapshot::default(),
            &Destination::Account {
                profile_id: "fixture-profile".into(),
            },
            Platform::Chat,
        )
        .unwrap();
        let source = plan.actions[0].server.as_ref().unwrap();
        let resolved = resolve_server(source, &env(&[]), Platform::Chat).unwrap();
        assert_eq!(resolved.runtime.id, "demo");
        assert_eq!(resolved.runtime.enabled, *enabled);
        let TransportSpec::StreamableHttp { url, .. } = resolved.runtime.transport else {
            panic!("wrong transport")
        };
        assert_eq!(url, "https://example.com/mcp");
    }
}

#[test]
fn explicit_oauth_settings_convert_without_dropping_security_fields() {
    let mut source = remote(Source::ClaudeJson);
    source.remote.as_mut().unwrap().oauth = Some(OAuthOptions {
        client_id: Some("fixture-client".into()),
        callback_port: Some(42657),
        scopes: vec!["read".into()],
        ..Default::default()
    });
    let resolved = resolve_server(&source, &env(&[]), Platform::Chat).unwrap();
    let request = resolved.oauth_request().unwrap().unwrap();
    assert_eq!(request.resource_url, "https://example.com/mcp");
    assert_eq!(request.client_id.as_deref(), Some("fixture-client"));
    assert_eq!(
        request.redirect_uri.as_deref(),
        Some("http://127.0.0.1:42657/callback")
    );
    assert_eq!(request.scopes, vec!["read"]);

    source
        .remote
        .as_mut()
        .unwrap()
        .oauth
        .as_mut()
        .unwrap()
        .client_secret = Some("fake".into());
    let resolved = resolve_server(&source, &env(&[]), Platform::Chat).unwrap();
    assert!(matches!(
        resolved.oauth_request(),
        Err(ResolveError::UnsupportedOAuthOption)
    ));
}

#[test]
fn manual_server_cannot_bypass_service_name_validation() {
    for name in ["../other", "linden_builtin", "constructor", "has space"] {
        let mut source = remote(Source::DirectRemote);
        source.id = name.into();
        assert!(matches!(
            resolve_server(&source, &env(&[]), Platform::Chat),
            Err(ResolveError::InvalidDefinition)
        ));
    }
}

#[test]
fn protocol_mode_resolves_exactly_or_fails_closed() {
    let mut source = remote(Source::OpenCodeJsonc);
    assert_eq!(
        resolve_server(&source, &env(&[]), Platform::Chat)
            .unwrap()
            .runtime
            .protocol_mode,
        McpProtocolMode::Auto
    );
    source.runtime.protocol = Some("auto".into());
    assert_eq!(
        resolve_server(&source, &env(&[]), Platform::Chat)
            .unwrap()
            .runtime
            .protocol_mode,
        McpProtocolMode::Auto
    );
    source.runtime.protocol = Some("2026-07-28".into());
    assert_eq!(
        resolve_server(&source, &env(&[]), Platform::Chat)
            .unwrap()
            .runtime
            .protocol_mode,
        McpProtocolMode::Require2026July28
    );
    source.transport = Transport::LegacySse;
    assert!(matches!(
        resolve_server(&source, &env(&[]), Platform::Chat),
        Err(ResolveError::InvalidDefinition)
    ));
    source.transport = Transport::StreamableHttp;
    source.runtime.protocol = Some("legacy".into());
    assert!(matches!(
        resolve_server(&source, &env(&[]), Platform::Chat),
        Err(ResolveError::InvalidDefinition)
    ));
}

#[test]
fn legacy_sse_oauth_cannot_be_silently_mapped_to_http_oauth() {
    let mut source = remote(Source::DirectRemote);
    source.transport = Transport::LegacySse;
    source.remote.as_mut().unwrap().oauth = Some(OAuthOptions {
        client_id: Some("fixture-client".into()),
        ..Default::default()
    });
    let resolved = resolve_server(&source, &env(&[]), Platform::Desktop).unwrap();
    assert!(matches!(
        resolved.oauth_request(),
        Err(ResolveError::UnsupportedOAuthOption)
    ));
}

#[test]
fn posthog_tool_mode_default_is_independent_of_codemode() {
    for host in [
        "mcp.posthog.com",
        "mcp-eu.posthog.com",
        "mcp.us.posthog.com",
        "mcp.eu.posthog.com",
    ] {
        for codemode in [None, Some(false), Some(true)] {
            let mut source = remote(Source::OpenCodeJsonc);
            let original_url = format!("https://{host}/mcp");
            source.remote.as_mut().unwrap().url = original_url.clone();
            source.runtime.codemode = codemode;
            let resolved = resolve_server(&source, &env(&[]), Platform::Chat).unwrap();
            assert_eq!(resolved.compatibility.codemode, codemode);
            let TransportSpec::StreamableHttp { url, headers } = resolved.runtime.transport else {
                panic!("wrong transport")
            };
            assert_eq!(url, original_url);
            assert_eq!(
                headers.get("x-posthog-mcp-mode").map(String::as_str),
                Some("tools")
            );
            assert!(source.remote.as_ref().unwrap().headers.is_empty());
        }
    }
}

#[test]
fn posthog_explicit_mode_or_header_is_preserved_and_other_hosts_are_untouched() {
    let mut source = remote(Source::DirectRemote);
    for url in [
        "https://mcp.posthog.com/mcp?mode=code",
        "https://mcp.posthog.com/mcp?other=x&mode=tools",
        "https://notposthog.com/mcp",
        "https://mcp.posthog.com.evil.invalid/mcp",
    ] {
        source.remote.as_mut().unwrap().url = url.into();
        let resolved = resolve_server(&source, &env(&[]), Platform::Chat).unwrap();
        let TransportSpec::StreamableHttp {
            url: actual,
            headers,
        } = resolved.runtime.transport
        else {
            panic!("wrong transport")
        };
        assert_eq!(actual, url);
        assert!(!headers.contains_key("x-posthog-mcp-mode"));
    }
    source.remote.as_mut().unwrap().url = "https://mcp.posthog.com/mcp".into();
    source
        .remote
        .as_mut()
        .unwrap()
        .headers
        .insert("X-PostHog-MCP-Mode".into(), "custom".into());
    let resolved = resolve_server(&source, &env(&[]), Platform::Chat).unwrap();
    let TransportSpec::StreamableHttp { headers, .. } = resolved.runtime.transport else {
        panic!("wrong transport")
    };
    assert_eq!(headers.len(), 1);
    assert_eq!(
        headers.get("X-PostHog-MCP-Mode").map(String::as_str),
        Some("custom")
    );
}
