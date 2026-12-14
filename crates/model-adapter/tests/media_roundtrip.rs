use axum::{body::Body, routing::post, Json, Router};
use linden_executor::{
    Cancellation, Executor, MessageIds, NeverCancel, ResolvedRequest, RunOptions, RunOutcome,
    ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use linden_model_adapter::{project_history, HttpModelAdapter, ModelSettings};
use linden_protocol::{ContentPart, MediaKind, TextProtocol};
use linden_session_store::{AdmitInbox, CreateSession, Delivery, InboxKind, SessionStore};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use tokio::net::TcpListener;

const IMAGE_DATA: &str = "data:image/png;base64,YQ==";
const IMAGE_URL: &str = "https://media.example/still.webp";
const VIDEO_URL: &str = "https://media.example/clip.mp4";
const VIDEO_DATA: &str = "data:video/mp4;base64,YQ==";

struct NoTools;
impl ToolExecutor for NoTools {
    fn execute(
        &mut self,
        _call: &ToolCall,
        _response: Option<&ResolvedRequest>,
        _cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        panic!("media test did not offer tools")
    }
}

#[derive(Default)]
struct Ids(u32);
impl MessageIds for Ids {
    fn next_message_id(&mut self) -> String {
        self.0 += 1;
        format!("msg_auto_{}", self.0)
    }
}

fn image_video_payload() -> Value {
    json!({
        "text":"Describe attachments",
        "executor":{"version":1},
        "parts":[
            {"type":"text","text":"Describe attachments"},
            {"type":"media","kind":"image","mime_type":"image/png","location":IMAGE_DATA,"filename":"still.png"},
            {"type":"media","kind":"video","mime_type":"video/mp4","location":VIDEO_URL,"filename":"clip.mp4"},
            {"type":"media","kind":"image","mime_type":"image/webp","location":IMAGE_URL,"filename":null},
            {"type":"media","kind":"video","mime_type":"video/mp4","location":VIDEO_DATA,"filename":null}
        ]
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn user_image_and_video_survive_sqlite_reopen_and_next_model_request() {
    let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
    let captured = seen.clone();
    let router = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(body): Json<Value>| {
            let captured = captured.clone();
            async move {
                captured.lock().unwrap().push(body);
                (
                    [("content-type", "text/event-stream")],
                    Body::from(concat!(
                        "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
                        "data: [DONE]\n\n"
                    )),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let payload = image_video_payload();
    let stored_payload = payload.clone();
    let persisted = tokio::task::spawn_blocking(move || {
        let temp = TempDir::new().unwrap();
        let database = temp.path().join("sessions.sqlite");
        let mut store = SessionStore::open(&database).unwrap();
        store
            .create_session(CreateSession {
                id: "ses_media".into(),
                parent_id: None,
                directory: Some(temp.path().to_string_lossy().into_owned()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            })
            .unwrap();
        store
            .admit_inbox(AdmitInbox {
                id: "msg_user_1".into(),
                session_id: "ses_media".into(),
                kind: InboxKind::User,
                payload,
                delivery: Delivery::Queue,
                now_ms: 2,
            })
            .unwrap();
        let mut model = HttpModelAdapter::new(
            &origin,
            "fixture-token",
            ModelSettings {
                protocol: TextProtocol::ChatCompletions,
                model_id: "fixture-model".into(),
                system: vec![],
                tools: vec![],
                max_output_tokens: Some(100),
            },
        )
        .unwrap();
        let mut tools = NoTools;
        let mut ids = Ids::default();
        let first = Executor {
            store: &mut store,
            model: &mut model,
            tools: &mut tools,
            ids: &mut ids,
        }
        .run(
            "ses_media",
            RunOptions {
                now_ms: 3,
                max_steps: 2,
            },
            &NeverCancel,
        )
        .unwrap();
        assert_eq!(first, RunOutcome::Completed { steps: 1 });
        drop(store);

        let mut store = SessionStore::open(&database).unwrap();
        let first_message = &store.messages("ses_media").unwrap()[0];
        assert_eq!(first_message.body, stored_payload);
        let projected = project_history(&store.messages("ses_media").unwrap()).unwrap();
        let parts = &projected[0].content;
        assert_eq!(parts.len(), 5);
        let expected = [
            (MediaKind::Image, "image/png", IMAGE_DATA, Some("still.png")),
            (MediaKind::Video, "video/mp4", VIDEO_URL, Some("clip.mp4")),
            (MediaKind::Image, "image/webp", IMAGE_URL, None),
            (MediaKind::Video, "video/mp4", VIDEO_DATA, None),
        ];
        for (part, (kind, mime, location, filename)) in parts[1..].iter().zip(expected) {
            assert!(matches!(part, ContentPart::Media(media)
                if media.kind == kind && media.mime_type == mime
                && media.location == location && media.filename.as_deref() == filename));
        }
        store
            .admit_inbox(AdmitInbox {
                id: "msg_user_2".into(),
                session_id: "ses_media".into(),
                kind: InboxKind::User,
                payload: json!({"text":"and again"}),
                delivery: Delivery::Queue,
                now_ms: 4,
            })
            .unwrap();
        let second = Executor {
            store: &mut store,
            model: &mut model,
            tools: &mut tools,
            ids: &mut ids,
        }
        .run(
            "ses_media",
            RunOptions {
                now_ms: 5,
                max_steps: 2,
            },
            &NeverCancel,
        )
        .unwrap();
        assert_eq!(second, RunOutcome::Completed { steps: 1 });
        store.messages("ses_media").unwrap()
    })
    .await
    .unwrap();
    assert_eq!(persisted.len(), 4);
    let requests = seen.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests.iter() {
        let parts = &request["messages"][0]["content"];
        assert_eq!(
            parts[0],
            json!({"type":"text","text":"Describe attachments"})
        );
        assert_eq!(parts[1]["image_url"]["url"], IMAGE_DATA);
        assert_eq!(parts[2]["video_url"]["url"], VIDEO_URL);
        assert_eq!(parts[3]["image_url"]["url"], IMAGE_URL);
        assert_eq!(parts[4]["video_url"]["url"], VIDEO_DATA);
    }
    assert_eq!(requests[1]["messages"][2]["content"], "and again");
}
