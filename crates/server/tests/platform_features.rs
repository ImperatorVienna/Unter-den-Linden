//! The `coding` build feature decides whether the coding endpoints exist at
//! all. Desktop builds serve them; a chat-only build (mobile, Linden Media)
//! has no route for them, so each answers exactly like an unknown path next
//! to it.

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use base64::Engine;
use linden_server::{router, ServerState, CODING};
use linden_session_store::{CreateSession, SessionStore};
use tower::ServiceExt;

const CODING_ROUTES: [(&str, &str); 8] = [
    ("GET", "/api/linden/terminal"),
    ("GET", "/api/linden/location?directory=/tmp/fake-project"),
    ("GET", "/api/linden/fs/list?path=/tmp/fake-project"),
    ("GET", "/api/linden/fs/read/tmp/fake-project/a.txt"),
    (
        "GET",
        "/api/linden/fs/find?directory=/tmp/fake-project&query=a",
    ),
    ("GET", "/api/linden/git?directory=/tmp/fake-project"),
    ("GET", "/api/linden/git/status?directory=/tmp/fake-project"),
    ("GET", "/api/linden/session/ses_platform/diff"),
];

async fn status(method: &str, uri: &str) -> StatusCode {
    let mut store = SessionStore::in_memory().unwrap();
    store
        .create_core_session(
            CreateSession {
                id: "ses_platform".into(),
                parent_id: None,
                directory: Some("/tmp/fake-project".into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace::default(),
                &serde_json::json!([]),
            )),
        )
        .unwrap();
    let app = router(
        ServerState::new(store, "test-password".into(), "http://127.0.0.1:0".into()).unwrap(),
    );
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:test-password");
    app.oneshot(
        Request::builder()
            .method(Method::from_bytes(method.as_bytes()).unwrap())
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Basic {credential}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))
            .unwrap(),
    )
    .await
    .unwrap()
    .status()
}

#[tokio::test]
async fn coding_routes_exist_only_in_coding_builds() {
    for (method, uri) in CODING_ROUTES {
        // A path no build serves, under the same prefix, so it meets the same
        // fallback. Wildcard routes (fs/read) catch any deeper sibling, so the
        // neighbour sits one level above the route's own name.
        let path = uri.split('?').next().unwrap();
        let unknown = if path.starts_with("/api/linden/fs/read/") {
            "/api/linden/fs/linden-no-such-route".to_string()
        } else {
            format!("{}/linden-no-such-route", &path[..path.rfind('/').unwrap()])
        };
        let (served, missing) = (status(method, uri).await, status(method, &unknown).await);
        if CODING {
            assert_ne!(served, missing, "{method} {uri} should be served");
        } else {
            assert_eq!(served, missing, "{method} {uri} should not exist");
        }
    }
    // Chat endpoints, conversation rewind included, are the same in every build.
    assert_eq!(
        status("POST", "/api/linden/session/ses_platform/wait").await,
        StatusCode::NO_CONTENT
    );
    assert_ne!(
        status("GET", "/api/linden/session/ses_platform/revert").await,
        status(
            "GET",
            "/api/linden/session/ses_platform/linden-no-such-route"
        )
        .await,
    );
}
