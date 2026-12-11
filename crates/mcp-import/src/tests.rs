use super::*;
use crate::model::ParsedServer;
use std::collections::BTreeMap;

fn account() -> Destination {
    Destination::Account {
        profile_id: "test-profile".into(),
    }
}
fn parse(format: ImportFormat, source: &str) -> ParsedImport {
    parse_import(format, source.as_bytes(), ImportOrigin::Pasted).unwrap()
}
fn preview(parsed: &ParsedImport) -> ImportPreview {
    preview_import(
        parsed,
        &CurrentSnapshot::default(),
        &account(),
        Platform::Desktop,
    )
}
fn candidate<'a>(parsed: &'a ParsedImport, name: &str) -> &'a ParsedServer {
    parsed
        .entries
        .iter()
        .find(|entry| entry.name == name)
        .unwrap()
        .spec
        .as_ref()
        .unwrap()
}

#[test]
fn three_remote_formats_and_enabled_defaults() {
    let claude = parse(
        ImportFormat::ClaudeJson,
        r#"{"mcpServers":{"demo":{"type":"http","url":"https://example.com/mcp"}}}"#,
    );
    let codex = parse(
        ImportFormat::CodexToml,
        "[mcp_servers.demo]\nurl = \"https://example.com/mcp\"\nenabled = false\n",
    );
    let old = parse(
        ImportFormat::OpenCodeJsonc,
        r#"{"mcp":{"servers":{"demo":{"type":"remote","url":"https://example.com/mcp","disabled":true}}}}"#,
    );
    for parsed in [&claude, &codex, &old] {
        let item = candidate(parsed, "demo");
        assert_eq!(item.transport, Transport::StreamableHttp);
        assert_eq!(item.remote.as_ref().unwrap().url, "https://example.com/mcp");
        assert!(!preview(parsed).entries[0].blocked());
    }
    assert!(candidate(&claude, "demo").enabled);
    assert!(!candidate(&codex, "demo").enabled);
    assert!(!candidate(&old, "demo").enabled);
}

#[test]
fn stdio_fields_and_legacy_jsonc() {
    let claude = parse(
        ImportFormat::ClaudeJson,
        r#"{"mcpServers":{"a":{"command":"runner","args":["--flag"],"env":{"A":"${TEST_VAR}"}}}}"#,
    );
    assert_eq!(
        candidate(&claude, "a").local.as_ref().unwrap().environment["A"],
        "${TEST_VAR}"
    );
    let codex = parse(ImportFormat::CodexToml, "[mcp_servers.a]\ncommand = \"runner\"\nargs = [\"--flag\"]\ncwd = \"project\"\nenv_vars = [\"TEST_VAR\"]\n[mcp_servers.a.env]\nA = \"literal\"\n");
    let local = candidate(&codex, "a").local.as_ref().unwrap();
    assert_eq!(local.args, ["--flag"]);
    assert_eq!(local.cwd.as_deref(), Some("project"));
    assert_eq!(local.inherit_environment, ["TEST_VAR"]);
    let old = parse(
        ImportFormat::OpenCodeJsonc,
        r#"{// comment
      "mcp":{"servers":{"a":{"type":"local","command":["runner","--flag"],"environment":{"A":"{env:TEST_VAR}"},"timeout":{"startup":100,"catalog":200,"execution":300},"protocol":"auto",},},},
    }"#,
    );
    let local = candidate(&old, "a").local.as_ref().unwrap();
    assert_eq!(local.command, "runner");
    assert_eq!(local.args, ["--flag"]);
    assert_eq!(local.environment["A"], "{env:TEST_VAR}");
    assert_eq!(candidate(&old, "a").runtime.startup_timeout_ms, Some(100));
    assert_eq!(candidate(&old, "a").runtime.catalog_timeout_ms, Some(200));
    assert_eq!(candidate(&old, "a").runtime.tool_timeout_ms, Some(300));
    assert_eq!(
        candidate(&old, "a").runtime.protocol.as_deref(),
        Some("auto")
    );
}

#[test]
fn codex_headers_oauth_and_timeouts() {
    let parsed = parse(ImportFormat::CodexToml, "[mcp_servers.demo]\nurl = \"https://example.com/mcp\"\nbearer_token_env_var = \"MCP_TOKEN\"\nstartup_timeout_sec = 5\ntool_timeout_sec = 10\nscopes = [\"read\"]\n[mcp_servers.demo.http_headers]\nX-Static = \"secret\"\n[mcp_servers.demo.env_http_headers]\nAuthorization = \"MCP_AUTH\"\n[mcp_servers.demo.oauth]\nclient_id = \"public-client\"\ncallback_url = \"http://127.0.0.1:1234/callback\"\n");
    let item = candidate(&parsed, "demo");
    let remote = item.remote.as_ref().unwrap();
    assert_eq!(remote.headers["X-Static"], "secret");
    assert_eq!(remote.environment_headers["Authorization"], "MCP_AUTH");
    assert_eq!(remote.bearer_token_env_var.as_deref(), Some("MCP_TOKEN"));
    assert_eq!(
        remote.oauth.as_ref().unwrap().client_id.as_deref(),
        Some("public-client")
    );
    assert_eq!(remote.oauth.as_ref().unwrap().scopes, ["read"]);
    assert_eq!(item.runtime.startup_timeout_ms, Some(5000));
    assert_eq!(item.runtime.tool_timeout_ms, Some(10000));
}

#[test]
fn duplicates_and_unsupported_fields_block() {
    let duplicate = parse_import(
        ImportFormat::ClaudeJson,
        br#"{"mcpServers":{"a":{},"a":{}}}"#,
        ImportOrigin::SelectedFile,
    );
    assert!(matches!(
        duplicate,
        Err(ImportError::Syntax {
            code: SyntaxCode::DuplicateKey,
            ..
        })
    ));
    let duplicate = parse_import(
        ImportFormat::CodexToml,
        b"[mcp_servers.a]\nurl = \"https://example.com\"\n[mcp_servers.a]\ncommand = \"x\"\n",
        ImportOrigin::Pasted,
    );
    assert!(matches!(
        duplicate,
        Err(ImportError::Syntax {
            code: SyntaxCode::InvalidToml,
            ..
        })
    ));
    let claude = parse(
        ImportFormat::ClaudeJson,
        r#"{"mcpServers":{"demo":{"type":"stdio","command":"runner","headersHelper":"secret"}}}"#,
    );
    assert!(preview(&claude).entries[0].blocked());
}

#[test]
fn url_needs_explicit_claude_type_and_rejects_credentials() {
    let parsed = parse(
        ImportFormat::ClaudeJson,
        r#"{"mcpServers":{"demo":{"url":"https://example.com/mcp"}}}"#,
    );
    assert!(preview(&parsed).entries[0].blocked());
    let parsed = parse(
        ImportFormat::ClaudeJson,
        r#"{"mcpServers":{"demo":{"type":"http","url":"https://u:password@example.com/mcp"}}}"#,
    );
    assert!(preview(&parsed).entries[0].blocked());
}

#[test]
fn redacted_preview_and_difference() {
    let parsed = parse(
        ImportFormat::OpenCodeJsonc,
        r#"{"mcp":{"servers":{"demo":{"type":"remote","url":"https://example.com/mcp?token=secret-query","headers":{"Authorization":"secret-header"},"oauth":{"client_secret":"secret-oauth"}}}}}"#,
    );
    let shown = preview(&parsed);
    let text = format!("{shown:?}");
    assert!(text.contains("https://example.com"));
    for secret in ["secret-query", "secret-header", "secret-oauth", "/mcp?"] {
        assert!(!text.contains(secret), "preview leaked {secret}");
    }
    let mut snapshot = CurrentSnapshot::default();
    assert_eq!(shown.entries[0].difference, Difference::New);
    snapshot
        .services
        .insert("demo".into(), candidate(&parsed, "demo").clone());
    assert_eq!(
        preview_import(&parsed, &snapshot, &account(), Platform::Desktop).entries[0].difference,
        Difference::Unchanged
    );
    snapshot
        .services
        .get_mut("demo")
        .unwrap()
        .remote
        .as_mut()
        .unwrap()
        .headers
        .insert("X-Test".into(), "private".into());
    let shown = preview_import(&parsed, &snapshot, &account(), Platform::Desktop);
    assert_eq!(shown.entries[0].difference, Difference::Changed);
    assert!(!format!("{shown:?}").contains("private"));
}

#[test]
fn mobile_and_unauthorized_project_block() {
    let parsed = parse(
        ImportFormat::ClaudeJson,
        r#"{"mcpServers":{"a":{"command":"runner"}}}"#,
    );
    assert!(preview_import(
        &parsed,
        &CurrentSnapshot::default(),
        &account(),
        Platform::Chat
    )
    .entries[0]
        .blocked());
    let destination = Destination::Project {
        project_id: "p".into(),
        authorized: false,
    };
    assert!(preview_import(
        &parsed,
        &CurrentSnapshot::default(),
        &destination,
        Platform::Desktop
    )
    .entries[0]
        .blocked());
}

#[test]
fn plan_requires_explicit_decisions_and_matching_revision() {
    let parsed = parse(
        ImportFormat::ClaudeJson,
        r#"{"mcpServers":{"demo":{"type":"http","url":"https://example.com/mcp"}}}"#,
    );
    let snapshot = CurrentSnapshot::default();
    let create = [ImportDecision {
        name: "demo".into(),
        kind: DecisionKind::Create,
    }];
    let plan = plan_import(
        &parsed,
        &create,
        0,
        &snapshot,
        &account(),
        Platform::Desktop,
    )
    .unwrap();
    assert_eq!(plan.actions.len(), 1);
    assert!(matches!(
        plan_import(
            &parsed,
            &create,
            1,
            &snapshot,
            &account(),
            Platform::Desktop
        ),
        Err(PlanError::RevisionChanged)
    ));
    assert!(matches!(
        plan_import(&parsed, &[], 0, &snapshot, &account(), Platform::Desktop),
        Err(PlanError::MissingDecision)
    ));
    let mut snapshot = CurrentSnapshot::default();
    snapshot
        .services
        .insert("demo".into(), candidate(&parsed, "demo").clone());
    assert!(matches!(
        plan_import(
            &parsed,
            &create,
            0,
            &snapshot,
            &account(),
            Platform::Desktop
        ),
        Err(PlanError::NameAlreadyExists)
    ));
    let replace = [ImportDecision {
        name: "demo".into(),
        kind: DecisionKind::Replace,
    }];
    assert!(plan_import(
        &parsed,
        &replace,
        0,
        &snapshot,
        &account(),
        Platform::Desktop
    )
    .is_ok());
    snapshot.services.get_mut("demo").unwrap().transport = Transport::Stdio;
    assert!(matches!(
        plan_import(
            &parsed,
            &replace,
            0,
            &snapshot,
            &account(),
            Platform::Desktop
        ),
        Err(PlanError::TransportChange)
    ));
}

#[test]
fn direct_local_remote_share_preview() {
    let local = prepare_direct_local(DirectLocal {
        name: "local".into(),
        command: "runner".into(),
        args: vec!["--x".into()],
        cwd: None,
        environment: BTreeMap::new(),
        enabled: true,
    });
    let remote = prepare_direct_remote(DirectRemote {
        name: "remote".into(),
        url: "https://example.com/mcp".into(),
        transport: Transport::StreamableHttp,
        headers: BTreeMap::new(),
        oauth: None,
        oauth_disabled: false,
        enabled: true,
    });
    assert!(!preview(&local).entries[0].blocked());
    assert!(!preview(&remote).entries[0].blocked());
    assert_eq!(local.origin(), ImportOrigin::DirectEntry);
}

#[test]
fn keeps_declaration_order_in_preview() {
    let claude = parse(
        ImportFormat::ClaudeJson,
        r#"{"mcpServers":{"zeta":{"command":"runner"},"alpha":{"command":"runner"}}}"#,
    );
    let codex = parse(
        ImportFormat::CodexToml,
        "[mcp_servers.zeta]\ncommand = \"runner\"\n[mcp_servers.alpha]\ncommand = \"runner\"\n",
    );
    for parsed in [&claude, &codex] {
        let shown = preview(parsed);
        let names: Vec<_> = shown
            .entries
            .iter()
            .map(|entry| entry.name.as_str())
            .collect();
        assert_eq!(names, ["zeta", "alpha"]);
    }
}

#[test]
fn direct_entry_and_file_import_share_input_limits() {
    let oversized = "x".repeat(8193);
    let direct = prepare_direct_local(DirectLocal {
        name: "demo".into(),
        command: oversized.clone(),
        args: Vec::new(),
        cwd: None,
        environment: BTreeMap::new(),
        enabled: true,
    });
    assert!(preview(&direct).entries[0].blocked());
    let file = format!(r#"{{"mcpServers":{{"demo":{{"command":"{oversized}"}}}}}}"#);
    let imported = parse(ImportFormat::ClaudeJson, &file);
    assert!(preview(&imported).entries[0].blocked());
}

#[test]
fn wrong_transport_fields_block_instead_of_being_ignored() {
    let claude = parse(
        ImportFormat::ClaudeJson,
        r#"{"mcpServers":{"demo":{"type":"http","url":"https://example.com/mcp","env":{"A":"secret"}}}}"#,
    );
    let codex = parse(
        ImportFormat::CodexToml,
        "[mcp_servers.demo]\ncommand = \"runner\"\nhttp_headers = { Authorization = \"secret\" }\n",
    );
    let old = parse(
        ImportFormat::OpenCodeJsonc,
        r#"{"mcp":{"servers":{"demo":{"type":"local","command":["runner"],"headers":{"Authorization":"secret"}}}}}"#,
    );
    assert!(preview(&claude).entries[0].blocked());
    assert!(preview(&codex).entries[0].blocked());
    assert!(preview(&old).entries[0].blocked());
}

#[test]
fn diagnostics_do_not_echo_unknown_key_names_or_secret_values() {
    let parsed = parse(
        ImportFormat::ClaudeJson,
        r#"{"mcpServers":{"demo":{"command":"runner","private-key-secret":"private-value-secret"}}}"#,
    );
    let text = format!("{:?}", preview(&parsed));
    assert!(!text.contains("private-key-secret"));
    assert!(!text.contains("private-value-secret"));
    assert!(preview(&parsed).entries[0].blocked());
}

#[test]
fn legacy_oauth_false_is_preserved_distinct_from_implicit_oauth() {
    let parsed = parse(
        ImportFormat::OpenCodeJsonc,
        r#"{"mcp":{"servers":{"demo":{"type":"remote","url":"https://example.com/mcp","oauth":false}}}}"#,
    );
    let remote = candidate(&parsed, "demo").remote.as_ref().unwrap();
    assert!(remote.oauth_disabled);
    assert!(remote.oauth.is_none());
}

#[test]
fn independent_speech_service_name_uses_ordinary_mcp_import() {
    let parsed = parse(
        ImportFormat::ClaudeJson,
        r#"{"mcpServers":{"speech-to-text":{"type":"http","url":"https://example.com/mcp"}}}"#,
    );
    assert!(!preview(&parsed).entries[0].blocked());
    assert_eq!(candidate(&parsed, "speech-to-text").id, "speech-to-text");
}
