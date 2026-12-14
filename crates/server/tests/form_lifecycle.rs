use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_server::{router, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use tower::ServiceExt;

fn request(method: Method, path: &str, body: Option<Value>) -> Request<Body> {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
    let body = if let Some(value) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        Body::from(value.to_string())
    } else {
        Body::empty()
    };
    builder.body(body).unwrap()
}

async fn send(app: &Router, req: Request<Body>) -> (StatusCode, Value) {
    let response = app.clone().oneshot(req).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, value)
}

#[tokio::test]
async fn independent_forms_are_durable_owned_and_settle_once() {
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("sessions.sqlite");
    let app = router(
        ServerState::new(
            SessionStore::open(&database).unwrap(),
            "fixture-only".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap(),
    );
    for session in ["ses_form_one", "ses_form_two"] {
        let (status, body) = send(
            &app,
            request(
                Method::POST,
                "/api/linden/session",
                Some(json!({
                    "id": session, "location":{"directory":dir.path().to_str().unwrap()}
                })),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let endpoint = "/api/linden/session/ses_form_one/form";
    let definition = json!({
        "id":"frm_independent", "title":"Other native form", "metadata":{"kind":"other"},
        "fields":[
            {"key":"confirm","type":"boolean","required":true},
            {"key":"reason","type":"string","required":true,
             "when":[{"key":"confirm","op":"eq","value":false}]}
        ]
    });
    let (status, body) = send(
        &app,
        request(Method::POST, endpoint, Some(definition.clone())),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["id"], "frm_independent");
    assert_eq!(body["data"]["sessionID"], "ses_form_one");
    let (status, body) = send(&app, request(Method::POST, endpoint, Some(definition))).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let (status, body) = send(&app, request(Method::GET, endpoint, None)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"].as_array().unwrap().len(), 1);
    let detail = "/api/linden/session/ses_form_one/form/frm_independent";
    let (status, body) = send(&app, request(Method::GET, detail, None)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["state"]["status"], "pending");
    let (status, body) = send(
        &app,
        request(
            Method::GET,
            "/api/linden/session/ses_form_two/form/frm_independent",
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send(
        &app,
        request(
            Method::POST,
            &format!("{detail}/reply"),
            Some(json!({"answer":{"confirm":false}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, body) = send(
        &app,
        request(
            Method::POST,
            &format!("{detail}/reply"),
            Some(json!({"answer":{"confirm":true,"reason":"inactive"}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, body) = send(
        &app,
        request(
            Method::POST,
            &format!("{detail}/reply"),
            Some(json!({"answer":{"confirm":false,"reason":"Done"}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, body) = send(&app, request(Method::GET, detail, None)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["state"]["answer"]["reason"], "Done");
    let (status, body) = send(
        &app,
        request(
            Method::POST,
            &format!("{detail}/reply"),
            Some(json!({"answer":{"confirm":true}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let (status, body) = send(&app, request(Method::GET, endpoint, None)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"], json!([]));
    let reopened = SessionStore::open(&database).unwrap();
    assert_eq!(
        reopened
            .form("ses_form_one", "frm_independent")
            .unwrap()
            .unwrap()
            .state["status"],
        "answered"
    );

    let (status, body) = send(
        &app,
        request(
            Method::POST,
            endpoint,
            Some(json!({
                "title":"Cancel", "fields":[{"key":"name","type":"string"}]
            })),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let id = body["data"]["id"].as_str().unwrap();
    let path = format!("{endpoint}/{id}");
    let (status, body) = send(&app, request(Method::DELETE, &path, None)).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, body) = send(&app, request(Method::GET, &path, None)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["state"], json!({"status":"cancelled"}));
    let (status, body) = send(&app, request(Method::DELETE, &path, None)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
}
