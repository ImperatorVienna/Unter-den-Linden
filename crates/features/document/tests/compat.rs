use base64::Engine;
use linden_feature_document::{
    AppendInput, DocumentService, DocumentTasks, OpenInput, ParseInput, CHUNK_LIMIT, MAX_ACTIVE,
};
use serde_json::json;
use std::time::Duration;

fn encoded(data: impl AsRef<[u8]>) -> String {
    base64::engine::general_purpose::STANDARD.encode(data)
}

fn parse(id: &str, name: &str, bytes: impl AsRef<[u8]>) -> ParseInput {
    ParseInput {
        id: id.into(),
        name: name.into(),
        base64: encoded(bytes),
        inspection: None,
        language: None,
        ocr: false,
    }
}

#[test]
fn text_matches_utf8_format_and_utf16_length_boundaries() {
    let tasks = DocumentTasks::new();
    let result = tasks
        .parse(parse("one", "source.cpp", "你好，int main() {}"))
        .unwrap();
    assert!(result.text.contains("你好"));
    assert!(result.warnings.is_empty());
    assert!(!tasks.status("one").active);
    assert_eq!(
        tasks
            .parse(parse("binary", "a.txt", b"a\0b"))
            .unwrap_err()
            .code(),
        "format"
    );
    assert_eq!(
        tasks
            .parse(parse("utf8", "a.txt", [255, 254]))
            .unwrap_err()
            .code(),
        "format"
    );
    assert_eq!(
        tasks
            .parse(parse("blank", "a.txt", " \n "))
            .unwrap_err()
            .code(),
        "empty"
    );
    assert_eq!(
        tasks
            .parse(parse("bom", "a.txt", "\u{feff}hello"))
            .unwrap()
            .text,
        "hello"
    );
    assert_eq!(
        tasks
            .parse(parse("bom-blank", "a.txt", "\u{feff}\u{feff}"))
            .unwrap_err()
            .code(),
        "empty"
    );
    assert_eq!(
        tasks
            .parse(parse("large", "a.txt", "x".repeat(400_001)))
            .unwrap_err()
            .code(),
        "text-limit"
    );
    // JS counts astral characters as two UTF-16 units, while Rust chars count one.
    assert_eq!(
        tasks
            .parse(parse("emoji", "a.txt", "😀".repeat(200_001)))
            .unwrap_err()
            .code(),
        "text-limit"
    );
    assert_eq!(
        tasks
            .parse(parse("video", "a.mp4", "fake"))
            .unwrap_err()
            .code(),
        "unsupported"
    );
    assert_eq!(
        tasks
            .parse(parse("fake-pdf", "a.pdf", "fake"))
            .unwrap_err()
            .code(),
        "format"
    );
    assert_eq!(
        tasks
            .parse(parse("office", "a.docx", "fake"))
            .unwrap_err()
            .code(),
        "format"
    );
    assert_eq!(
        tasks
            .parse(parse("zip", "a.docx", b"PK\x03\x04"))
            .unwrap_err()
            .code(),
        if cfg!(feature = "office") {
            "format"
        } else {
            "backend-unavailable"
        }
    );
    assert_eq!(
        tasks
            .parse(parse(
                "cfb",
                "a.doc",
                [0xd0, 0xcf, 0x11, 0xe0, 0xa1, 0xb1, 0x1a, 0xe1]
            ))
            .unwrap_err()
            .code(),
        if cfg!(feature = "office") {
            "format"
        } else {
            "backend-unavailable"
        }
    );
}

#[test]
fn chunked_upload_is_bounded_canonical_and_cancellable() {
    let tasks = DocumentTasks::new();
    tasks
        .open(OpenInput {
            id: "upload".into(),
            name: "notes.md".into(),
            inspection: None,
            language: None,
            ocr: false,
        })
        .unwrap();
    assert_eq!(
        tasks
            .open(OpenInput {
                id: "upload".into(),
                name: "notes.md".into(),
                inspection: None,
                language: None,
                ocr: false,
            })
            .unwrap_err()
            .code(),
        "duplicate-task"
    );
    assert_eq!(
        tasks
            .append(AppendInput {
                id: "upload".into(),
                base64: "!!!".into()
            })
            .unwrap_err()
            .code(),
        "encoding"
    );
    assert_eq!(
        tasks
            .append(AppendInput {
                id: "upload".into(),
                base64: encoded(vec![b'x'; CHUNK_LIMIT + 1])
            })
            .unwrap_err()
            .code(),
        "encoding"
    );
    tasks
        .append(AppendInput {
            id: "upload".into(),
            base64: encoded("hello "),
        })
        .unwrap();
    tasks
        .append(AppendInput {
            id: "upload".into(),
            base64: encoded("world"),
        })
        .unwrap();
    assert_eq!(tasks.run("upload").unwrap().text, "hello world");
    assert!(!tasks.status("upload").active);
    assert_eq!(tasks.run("upload").unwrap_err().code(), "cancelled");

    tasks
        .open(OpenInput {
            id: "cancel".into(),
            name: "a.txt".into(),
            inspection: None,
            language: None,
            ocr: false,
        })
        .unwrap();
    assert!(tasks.cancel("cancel"));
    assert!(!tasks.cancel("cancel"));
    assert_eq!(
        tasks
            .append(AppendInput {
                id: "cancel".into(),
                base64: encoded("x")
            })
            .unwrap_err()
            .code(),
        "cancelled"
    );
}

#[test]
fn active_state_busy_cancel_and_cleanup_match_worker_lifecycle() {
    let tasks = DocumentTasks::new();
    let mut jobs = Vec::new();
    for i in 0..MAX_ACTIVE {
        jobs.push(
            tasks
                .begin_parse(parse(&format!("job{i}"), "a.txt", "text"))
                .unwrap(),
        );
    }
    assert!(tasks.status("job0").active);
    assert_eq!(tasks.status("job0").page, 0);
    assert_eq!(
        tasks
            .begin_parse(parse("job0", "a.txt", "text"))
            .err()
            .unwrap()
            .code(),
        "duplicate-task"
    );
    assert_eq!(
        tasks
            .begin_parse(parse("extra", "a.txt", "text"))
            .err()
            .unwrap()
            .code(),
        "busy"
    );
    assert!(tasks.cancel("job0"));
    assert!(jobs.remove(0).cancelled());
    drop(jobs);
    assert!(!tasks.status("job0").active);
    assert!(!tasks.cancel("job0"));
    assert_eq!(
        tasks.parse(parse("job0", "a.txt", "retry")).unwrap().text,
        "retry"
    );

    let running = tasks.begin_parse(parse("last", "a.txt", "text")).unwrap();
    tasks.close();
    assert_eq!(running.finish().unwrap_err().code(), "cancelled");
    assert_eq!(
        tasks.parse(parse("new", "a.txt", "x")).unwrap_err().code(),
        "cancelled"
    );
}

#[test]
fn expired_upload_is_rejected_and_id_can_be_reused() {
    let tasks = DocumentTasks::with_timeout(Duration::from_millis(20));
    tasks
        .open(OpenInput {
            id: "timer".into(),
            name: "a.txt".into(),
            inspection: None,
            language: None,
            ocr: false,
        })
        .unwrap();
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(tasks.run("timer").unwrap_err().code(), "cancelled");
    tasks
        .open(OpenInput {
            id: "timer".into(),
            name: "a.txt".into(),
            inspection: None,
            language: None,
            ocr: false,
        })
        .unwrap();
    tasks
        .append(AppendInput {
            id: "timer".into(),
            base64: encoded("new"),
        })
        .unwrap();
    assert_eq!(tasks.run("timer").unwrap().text, "new");
}

#[test]
fn rpc_method_set_and_pdf_inspection() {
    let service = DocumentService::default();
    assert_eq!(service.call("info", json!({})).unwrap()["version"], "0.1.0");
    assert_eq!(
        service.call("status", json!({"id":"missing"})).unwrap(),
        json!({"active":false,"page":0,"total":0})
    );
    assert_eq!(
        service.call("cancel", json!({"id":"missing"})).unwrap(),
        json!(false)
    );
    assert_eq!(
        service.call("bogus", json!({})).unwrap_err().code(),
        "method-not-found"
    );
    assert_eq!(
        service
            .call("open", json!({"name":"missing-id"}))
            .unwrap_err()
            .code(),
        "invalid-request"
    );
    let pdf = encoded("%PDF-1.7 fake body");
    assert_eq!(
        service
            .call(
                "parse",
                json!({"id":"inspect","name":"a.pdf","base64":pdf,"inspection":{"pages":false}})
            )
            .unwrap(),
        json!({"text":"","warnings":[],"inspected":true})
    );
    assert_eq!(service.call("parse", json!({"id":"pages","name":"a.pdf","base64":encoded("%PDF-1.7"),"inspection":{"pages":true}})).unwrap_err().code(),
        if cfg!(feature = "pdf") { "format" } else { "backend-unavailable" });
    assert_eq!(service.call("parse", json!({"id":"pages","name":"a.md","base64":encoded("abc"),"inspection":{"pages":false}})).unwrap_err().code(), "unsupported");
}
