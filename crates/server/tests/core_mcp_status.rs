// Work-session tests need the coding build; their helpers sit idle without it.
#![cfg_attr(not(feature = "coding"), allow(dead_code, unused_imports))]
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_mcp_runtime::{ServerSpec, TransportSpec};
use linden_mcp_tool_bridge::{McpToolBridge, ServiceAllowlist};
use linden_server::{router, PreSessionWorkGrants, PrivateMcpList, ServerState};
use linden_session_store::SessionStore;
use rmcp::{
    model::{ListToolsResult, ServerCapabilities, ServerConfig, Tool},
    service::{RequestContext, RoleServer},
    transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    },
    ServerHandler,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tower::ServiceExt;

#[derive(Clone)]
struct LocalMcp;

impl ServerHandler for LocalMcp {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "transcribe",
            "Local fixture only",
            Arc::new(Default::default()),
        )]))
    }
}

async fn local_mcp() -> (String, tokio::task::JoinHandle<()>) {
    let service: StreamableHttpService<LocalMcp, LocalSessionManager> = StreamableHttpService::new(
        || Ok::<_, std::io::Error>(LocalMcp),
        Default::default(),
        StreamableHttpServerConfig::default()
            .with_legacy_session_mode(true)
            .with_json_response(true)
            .with_sse_keep_alive(None),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    (url, task)
}

async fn send(
    app: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
    authenticated: bool,
) -> (StatusCode, Value) {
    let mut request = Request::builder().method(method).uri(path);
    if authenticated {
        let token = base64::engine::general_purpose::STANDARD.encode("linden:fixture-password");
        request = request.header(header::AUTHORIZATION, format!("Basic {token}"));
    }
    let payload = if let Some(body) = body {
        request = request.header(header::CONTENT_TYPE, "application/json");
        Body::from(body.to_string())
    } else {
        Body::empty()
    };
    let response = app
        .clone()
        .oneshot(request.body(payload).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let data = serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
        .unwrap_or(Value::Null);
    (status, data)
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test]
async fn status_uses_session_mode_and_live_grants_even_when_chat_and_work_share_a_directory() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let store = SessionStore::open(&database).unwrap();
    let (url, mcp_server) = local_mcp().await;
    let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
    let runtime = bridge.runtime();
    runtime
        .register(ServerSpec::new(
            "voice",
            TransportSpec::StreamableHttp {
                url,
                headers: BTreeMap::new(),
            },
        ))
        .await
        .unwrap();
    runtime.connect("voice").await.unwrap();
    let private_list = PrivateMcpList::new(runtime.clone(), temp.path().to_path_buf());
    private_list.stage(vec!["voice".to_owned()]);
    private_list.ready("voice");
    let normal_allowed = Arc::new(AtomicBool::new(true));
    let chat_allowed = Arc::new(AtomicBool::new(false));
    let normal_gate = normal_allowed.clone();
    let chat_gate = chat_allowed.clone();
    let work_lease = Arc::new(AtomicBool::new(false));
    let work_lease_gate = work_lease.clone();
    let work_grants = PreSessionWorkGrants::default();
    let state = ServerState::new(
        store,
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_mcp_bridge(bridge, tokio::runtime::Handle::current())
    .with_private_mcp_list(private_list)
    .with_pre_session_work_grants(work_grants.clone())
    .with_prompt_attachment_roots(move |session| {
        if work_lease_gate.load(Ordering::SeqCst) {
            vec![session.directory.clone().into()]
        } else {
            Vec::new()
        }
    })
    .with_mcp_service_grants(move |_| {
        if normal_gate.load(Ordering::SeqCst) {
            ServiceAllowlist::new(["voice".to_owned()])
        } else {
            ServiceAllowlist::default()
        }
    })
    .with_chat_mcp_service_grants(move |_| {
        if chat_gate.load(Ordering::SeqCst) {
            ServiceAllowlist::new(["voice".to_owned()])
        } else {
            ServiceAllowlist::default()
        }
    });
    let app = router(state);
    let directory = temp.path().to_string_lossy();
    for (id, body) in [
        ("ses_chat", json!({"location":{"directory":directory}})),
        ("ses_work", json!({"folders":[directory]})),
    ] {
        let mut body = body;
        body["id"] = json!(id);
        let (status, body) =
            send(&app, Method::POST, "/api/linden/session", Some(body), true).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    SessionStore::open(&database)
        .unwrap()
        .switch_agent("ses_work", "engineering", 1)
        .unwrap();
    let path = "/api/linden/session/ses_chat/mcp";
    assert_eq!(
        send(&app, Method::GET, path, None, false).await.0,
        StatusCode::UNAUTHORIZED
    );
    let (status, chat) = send(&app, Method::GET, path, None, true).await;
    assert_eq!(status, StatusCode::OK, "{chat}");
    assert_eq!(chat["data"]["mode"], "chat");
    assert_eq!(chat["data"]["services"][0]["name"], "voice");
    assert_eq!(chat["data"]["services"][0]["status"]["status"], "connected");
    assert_eq!(chat["data"]["services"][0]["granted"], false);
    assert_eq!(chat["data"]["services"][0]["canExposeTools"], false);
    let (status, work) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_work/mcp",
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{work}");
    assert_eq!(work["data"]["mode"], "work");
    assert_eq!(work["data"]["services"][0]["granted"], false);
    assert_eq!(work["data"]["services"][0]["canExposeTools"], false);
    work_lease.store(true, Ordering::SeqCst);
    let host_lease = work_grants.grant(temp.path()).unwrap();
    let (_, work) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_work/mcp",
        None,
        true,
    )
    .await;
    assert_eq!(work["data"]["services"][0]["granted"], true);
    assert_eq!(work["data"]["services"][0]["canExposeTools"], true);
    SessionStore::open(&database)
        .unwrap()
        .switch_agent("ses_work", "office", 1)
        .unwrap();
    let (_, office) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_work/mcp",
        None,
        true,
    )
    .await;
    assert_eq!(office["data"]["services"][0]["canExposeTools"], false);
    chat_allowed.store(true, Ordering::SeqCst);
    let (_, office_builtin) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_work/mcp",
        None,
        true,
    )
    .await;
    assert_eq!(
        office_builtin["data"]["services"][0]["canExposeTools"],
        true
    );
    chat_allowed.store(false, Ordering::SeqCst);
    SessionStore::open(&database)
        .unwrap()
        .switch_agent("ses_work", "office", 2)
        .unwrap();
    let (_, office) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_work/mcp",
        None,
        true,
    )
    .await;
    assert_eq!(office["data"]["services"][0]["canExposeTools"], false);
    SessionStore::open(&database)
        .unwrap()
        .switch_agent("ses_work", "engineering", 3)
        .unwrap();
    drop(host_lease);
    let (_, revoked) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_work/mcp",
        None,
        true,
    )
    .await;
    assert_eq!(revoked["data"]["services"][0]["canExposeTools"], false);

    SessionStore::open(&database)
        .unwrap()
        .switch_agent("ses_work", "chat", 4)
        .unwrap();
    chat_allowed.store(true, Ordering::SeqCst);
    let (_, chat_with_folder) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_work/mcp",
        None,
        true,
    )
    .await;
    assert_eq!(
        chat_with_folder["data"]["services"][0]["canExposeTools"],
        true
    );
    SessionStore::open(&database)
        .unwrap()
        .switch_agent("ses_work", "engineering", 5)
        .unwrap();

    let (_, chat) = send(&app, Method::GET, path, None, true).await;
    assert_eq!(chat["data"]["services"][0]["canExposeTools"], true);
    normal_allowed.store(false, Ordering::SeqCst);
    let (_, chat) = send(&app, Method::GET, path, None, true).await;
    assert_eq!(chat["data"]["services"][0]["granted"], false);
    normal_allowed.store(true, Ordering::SeqCst);
    let _renewed_lease = work_grants.grant(temp.path()).unwrap();
    runtime.set_enabled("voice", false).await.unwrap();
    let (_, work) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_work/mcp",
        None,
        true,
    )
    .await;
    assert_eq!(work["data"]["services"][0]["status"]["status"], "disabled");
    assert_eq!(work["data"]["services"][0]["granted"], true);
    assert_eq!(work["data"]["services"][0]["canExposeTools"], false);

    let (status, _) = send(
        &app,
        Method::PATCH,
        "/api/linden/session/ses_work",
        Some(json!({"archived":true})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (_, archived) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_work/mcp",
        None,
        true,
    )
    .await;
    assert_eq!(archived["data"]["services"][0]["granted"], false);
    assert_eq!(
        send(
            &app,
            Method::GET,
            "/api/linden/session/missing/mcp",
            None,
            true,
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    mcp_server.abort();
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test]
async fn incomplete_private_restore_is_unavailable_instead_of_an_empty_service_list() {
    let temp = tempfile::tempdir().unwrap();
    let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
    let private_list = PrivateMcpList::new(bridge.runtime(), temp.path().to_path_buf());
    let app = router(
        ServerState::new(
            SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
            "fixture-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_mcp_bridge(bridge, tokio::runtime::Handle::current())
        .with_private_mcp_list(private_list),
    );
    let (status, body) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({
            "id":"ses_work",
            "folders":[temp.path().to_string_lossy()]
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_work/mcp",
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
}

#[tokio::test]
async fn session_status_uses_location_registry_instead_of_global_runtime_names() {
    let temp = tempfile::tempdir().unwrap();
    let a = temp.path().join("a");
    let b = temp.path().join("b");
    std::fs::create_dir_all(&a).unwrap();
    std::fs::create_dir_all(&b).unwrap();
    let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
    let app = router(
        ServerState::new(
            SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
            "fixture-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_mcp_registry(bridge, tokio::runtime::Handle::current(), |_| {
            ServiceAllowlist::default()
        }),
    );
    for (id, directory, service) in [("ses_a", &a, "only_a"), ("ses_b", &b, "only_b")] {
        let (status, body) = send(
            &app,
            Method::POST,
            "/api/linden/session",
            Some(json!({"id":id,"location":{"directory":directory}})),
            true,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let path = format!(
            "/api/linden/mcp/{service}?location%5Bdirectory%5D={}",
            directory.display()
        );
        let (status, body) = send(
            &app,
            Method::PUT,
            &path,
            Some(
                json!({"config":{"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true}}),
            ),
            true,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    }
    for (id, expected, other) in [("ses_a", "only_a", "only_b"), ("ses_b", "only_b", "only_a")] {
        let (status, body) = send(
            &app,
            Method::GET,
            &format!("/api/linden/session/{id}/mcp"),
            None,
            true,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body["data"]["services"].as_array().unwrap().len(),
            1,
            "{body}"
        );
        let row = &body["data"]["services"][0];
        assert_eq!(row["name"], expected);
        assert_eq!(row["status"]["status"], "disabled");
        assert_eq!(row["granted"], false);
        assert_eq!(row["canExposeTools"], false);
        assert!(row.get("integrationID").is_none());
        assert!(!body.to_string().contains(other));
    }
}

#[tokio::test]
async fn bridge_only_status_hides_services_not_granted_to_the_session() {
    let temp = tempfile::tempdir().unwrap();
    let (url, mcp_server) = local_mcp().await;
    let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
    let runtime = bridge.runtime();
    for name in ["visible", "other_session"] {
        runtime
            .register(ServerSpec::new(
                name,
                TransportSpec::StreamableHttp {
                    url: url.clone(),
                    headers: BTreeMap::new(),
                },
            ))
            .await
            .unwrap();
        runtime.connect(name).await.unwrap();
    }
    let app = router(
        ServerState::new(
            SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
            "fixture-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_mcp_bridge(bridge, tokio::runtime::Handle::current())
        .with_mcp_service_grants(|_| ServiceAllowlist::new(["visible".to_owned()]))
        .with_chat_mcp_service_grants(|_| ServiceAllowlist::new(["visible".to_owned()])),
    );
    let (status, body) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({
            "id":"ses_chat",

            "location":{"directory":temp.path().to_string_lossy()}
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_chat/mcp",
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let services = body["data"]["services"].as_array().unwrap();
    assert_eq!(services.len(), 1, "{body}");
    assert_eq!(services[0]["name"], "visible");
    assert_eq!(services[0]["canExposeTools"], true);
    assert!(!body.to_string().contains("other_session"));
    mcp_server.abort();
}
