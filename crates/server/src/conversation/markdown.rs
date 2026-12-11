//! A conversation as Markdown: what was said, by whom and when, with the
//! files sent, the tools used and replies that stopped or failed. Reasoning
//! and tool details are left out. Labels follow the requested interface language.

use crate::{lock_store, ApiError, ServerState};
use axum::extract::{Path, Query, State};
use axum::http::header;
use axum::response::{IntoResponse, Response};
use chrono::{Local, TimeZone};
use linden_session_store::MessageRecord;
use serde::Deserialize;

struct Labels {
    untitled: &'static str,
    exported: &'static str,
    folders: &'static str,
    you: &'static str,
    assistant: &'static str,
    files: &'static str,
    tools: &'static str,
    compacted: &'static str,
    agent: &'static str,
    stopped: &'static str,
    failed: &'static str,
}

const EN: Labels = Labels {
    untitled: "Untitled conversation",
    exported: "Exported",
    folders: "Folders",
    you: "You",
    assistant: "Assistant",
    files: "Files",
    tools: "Tools used",
    compacted: "Context compacted",
    agent: "Switched to the agent",
    stopped: "Stopped",
    failed: "Reply failed",
};
const DE: Labels = Labels {
    untitled: "Unbenannte Unterhaltung",
    exported: "Exportiert",
    folders: "Ordner",
    you: "Sie",
    assistant: "Assistent",
    files: "Dateien",
    tools: "Verwendete Werkzeuge",
    compacted: "Kontext zusammengefasst",
    agent: "Zum Agenten gewechselt",
    stopped: "Angehalten",
    failed: "Antwort fehlgeschlagen",
};
const JA: Labels = Labels {
    untitled: "無題の会話",
    exported: "エクスポート日時",
    folders: "フォルダー",
    you: "あなた",
    assistant: "アシスタント",
    files: "ファイル",
    tools: "使用したツール",
    compacted: "コンテキストを要約しました",
    agent: "エージェントを切り替えました",
    stopped: "停止しました",
    failed: "応答に失敗しました",
};
const ZH: Labels = Labels {
    untitled: "未命名对话",
    exported: "导出时间",
    folders: "文件夹",
    you: "你",
    assistant: "助手",
    files: "附件",
    tools: "使用的工具",
    compacted: "已生成上下文摘要",
    agent: "切换到智能体",
    stopped: "已停止",
    failed: "回复出错",
};
const ZHT: Labels = Labels {
    untitled: "未命名對話",
    exported: "匯出時間",
    folders: "資料夾",
    you: "你",
    assistant: "助手",
    files: "附件",
    tools: "使用的工具",
    compacted: "已生成上下文摘要",
    agent: "切換到智能體",
    stopped: "已停止",
    failed: "回覆出錯",
};

/// Local time, minutes precision: 2026-11-13 14:05.
fn when(ms: i64) -> String {
    Local
        .timestamp_millis_opt(ms)
        .single()
        .map(|time| time.format("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_default()
}

fn render(
    title: &str,
    folders: &[String],
    messages: &[MessageRecord],
    label: &Labels,
    now: i64,
) -> String {
    let mut header = vec![
        format!("# {title}"),
        String::new(),
        format!("{}: {}", label.exported, when(now)),
    ];
    if !folders.is_empty() {
        header.push(format!("{}: {}", label.folders, folders.join(", ")));
    }
    let mut sections = vec![header.join("\n")];
    for message in messages {
        let time = Some(message.created_at_ms);
        let heading = |name: &str| match time {
            Some(time) => format!("## {name} · {}", when(time)),
            None => format!("## {name}"),
        };
        let section = match message.kind.as_str() {
            "compaction" => vec![format!("*— {} —*", label.compacted)],
            "agent-switched" => vec![format!(
                "*— {} {} —*",
                label.agent,
                message.body["agent"].as_str().unwrap_or_default()
            )],
            "user" => {
                let files = message.body["files"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|file| file["name"].as_str().or(file["filename"].as_str()))
                    .collect::<Vec<_>>();
                let mut parts = vec![heading(label.you)];
                parts.push(
                    message.body["text"]
                        .as_str()
                        .unwrap_or_default()
                        .trim()
                        .to_owned(),
                );
                if !files.is_empty() {
                    parts.push(format!("{}: {}", label.files, files.join(", ")));
                }
                parts
            }
            "assistant" => {
                let content = message.body["parts"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let text = content
                    .iter()
                    .filter(|part| part["type"] == "text")
                    .filter_map(|part| part["text"].as_str())
                    .collect::<String>();
                let mut tools: Vec<&str> = Vec::new();
                for name in content
                    .iter()
                    .filter(|part| part["type"] == "tool_call")
                    .filter_map(|part| part["name"].as_str())
                {
                    if !tools.contains(&name) {
                        tools.push(name);
                    }
                }
                let name = message.body["executor"]["model_id"]
                    .as_str()
                    .unwrap_or(label.assistant);
                let mut parts = vec![heading(name), text.trim().to_owned()];
                if !tools.is_empty() {
                    parts.push(format!("> {}: {}", label.tools, tools.join(", ")));
                }
                if message.body["finish_reason"] == "interrupted" {
                    parts.push(format!("*{}*", label.stopped));
                } else if !message.body["error"].is_null() {
                    parts.push(format!("*{}*", label.failed));
                }
                parts
            }
            _ => continue,
        };
        sections.push(
            section
                .into_iter()
                .filter(|part| !part.is_empty())
                .collect::<Vec<_>>()
                .join("\n\n"),
        );
    }
    sections.join("\n\n---\n\n") + "\n"
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MarkdownQuery {
    /// `en` (default), `de`, `ja`, `zh` or `zht`.
    language: Option<String>,
}

pub(crate) async fn get(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
    Query(query): Query<MarkdownQuery>,
) -> Result<Response, ApiError> {
    let label = match query.language.as_deref() {
        None | Some("en") => &EN,
        Some("de") => &DE,
        Some("ja") => &JA,
        Some("zh") => &ZH,
        Some("zht") => &ZHT,
        Some(_) => return Err(ApiError::invalid("Unknown language")),
    };
    // A reply being written is not exported half-way.
    if state
        .active
        .lock()
        .map_err(|_| ApiError::unavailable())?
        .contains(&session_id)
    {
        return Err(ApiError::from(linden_session_store::StoreError::Busy(
            session_id,
        )));
    }
    let store = lock_store(&state)?;
    let session = store
        .get_session(&session_id)?
        .ok_or_else(|| ApiError::session_not_found(session_id.clone()))?;
    let root = store.session_root(&session_id)?;
    let folders = store
        .session_workspace(&root)?
        .map(|workspace| workspace.folders)
        .unwrap_or_default();
    let messages = store.messages(&session_id)?;
    drop(store);
    let title = session
        .title
        .as_deref()
        .map(str::trim)
        .filter(|title| !title.is_empty())
        .unwrap_or(label.untitled);
    let text = render(title, &folders, &messages, label, crate::now_ms());
    Ok((
        [(header::CONTENT_TYPE, "text/markdown; charset=utf-8")],
        text,
    )
        .into_response())
}
