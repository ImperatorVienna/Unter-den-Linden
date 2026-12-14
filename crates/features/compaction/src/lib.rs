//! Context compaction rules. The active core summarizes with the current
//! conversation model. An explicit external-summary boundary is reserved for a
//! host-selected service; its MCP integration is not connected yet. The core owns
//! prompt and summary state but never executes a model.

use serde_json::Value;

pub mod budget;

/// Long tool outputs keep their start and their end, where errors and totals
/// usually are (the rule follows DeepSeek Harness's tool result pruner). Counts
/// are Unicode scalar values.
const TRIM_TRIGGER: usize = 8_192;
const TRIM_HEAD: usize = 4_096;
const TRIM_TAIL: usize = 1_024;

/// One long text shortened to its start and end; shorter text is unchanged.
pub fn trim_long_text(text: &str) -> Option<String> {
    if text.len() <= TRIM_TRIGGER {
        return None;
    }
    let count = text.chars().count();
    if count <= TRIM_TRIGGER {
        return None;
    }
    let head = text.chars().take(TRIM_HEAD).collect::<String>();
    let tail = text.chars().skip(count - TRIM_TAIL).collect::<String>();
    Some(format!(
        "{head}\n[… {} characters omitted …]\n{tail}",
        count - TRIM_HEAD - TRIM_TAIL
    ))
}

/// A tool result with every long string trimmed, wherever the tool put it
/// (plain text, MCP text content, or a field of a structured result).
pub fn trim_tool_result(value: &Value) -> Value {
    match value {
        Value::String(text) => trim_long_text(text).map_or_else(|| value.clone(), Value::String),
        Value::Array(items) => Value::Array(items.iter().map(trim_tool_result).collect()),
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(key, item)| (key.clone(), trim_tool_result(item)))
                .collect(),
        ),
        _ => value.clone(),
    }
}

/// Whether trimming would shorten this tool result.
pub fn has_long_text(value: &Value) -> bool {
    match value {
        Value::String(text) => trim_long_text(text).is_some(),
        Value::Array(items) => items.iter().any(has_long_text),
        Value::Object(fields) => fields.values().any(has_long_text),
        _ => false,
    }
}

const PROMPT_TOKENS: u64 = 2_000;
const SECTIONS: &str = "## Goal\n## Decisions and constraints\n## Files and changes\n## Done so far\n## Open tasks and next steps\n## Important details";

#[derive(Clone, PartialEq, Eq)]
pub struct CompactionModel {
    pub provider_id: String,
    pub id: String,
    pub name: String,
    pub context: u64,
    pub output: u64,
}

/// A host-validated external summary generator. The budget is the service's net
/// transcript budget after its own prompt/output reservation; this is not an MCP
/// wire contract or a model resource manifest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExternalSummaryOverride {
    pub input_budget_tokens: u64,
}

#[derive(Clone, PartialEq, Eq)]
pub enum CompactionTarget {
    Conversation(CompactionModel),
    External,
}

#[derive(Clone, PartialEq, Eq)]
pub struct CompactionPlan {
    pub target: CompactionTarget,
    pub input_budget_tokens: u64,
    pub chunked: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionError {
    BudgetTooSmall,
    EmptySummary,
    Incomplete,
}

pub fn capacity(model: &CompactionModel) -> u64 {
    model
        .context
        .saturating_sub(model.output.min(8_192) + PROMPT_TOKENS)
}

pub fn estimate_tokens(text: &str) -> u64 {
    (text.len() as u64).div_ceil(3)
}

/// Select exactly one generator for the entire compaction run. An external override
/// never carries a conversation-model fallback; the host must surface its failure.
pub fn plan_compaction(
    needed: u64,
    conversation: &CompactionModel,
    external: Option<ExternalSummaryOverride>,
) -> Result<CompactionPlan, CompactionError> {
    if let Some(external) = external {
        if external.input_budget_tokens == 0 {
            return Err(CompactionError::BudgetTooSmall);
        }
        return Ok(CompactionPlan {
            target: CompactionTarget::External,
            input_budget_tokens: external.input_budget_tokens,
            chunked: needed > external.input_budget_tokens,
        });
    }
    let input_budget_tokens = capacity(conversation);
    if input_budget_tokens < 1_000 {
        return Err(CompactionError::BudgetTooSmall);
    }
    Ok(CompactionPlan {
        target: CompactionTarget::Conversation(conversation.clone()),
        input_budget_tokens,
        chunked: needed > input_budget_tokens,
    })
}

/// Split on line boundaries when possible. Unlike the old UTF-16 slicing fallback, every
/// original byte is retained exactly: concatenating the returned parts reproduces `text`.
pub fn chunks(text: &str, budget: u64) -> Result<Vec<String>, CompactionError> {
    let max_bytes = budget.saturating_mul(3).min(usize::MAX as u64) as usize;
    if max_bytes == 0 {
        return Err(CompactionError::BudgetTooSmall);
    }
    if text.is_empty() {
        return Ok(vec![String::new()]);
    }
    let mut result = Vec::new();
    let mut current = String::new();
    for line in text.split_inclusive('\n') {
        if line.len() <= max_bytes.saturating_sub(current.len()) {
            current.push_str(line);
            continue;
        }
        if !current.is_empty() {
            result.push(std::mem::take(&mut current));
        }
        if line.len() <= max_bytes {
            current.push_str(line);
            continue;
        }
        for character in line.chars() {
            if character.len_utf8() > max_bytes {
                return Err(CompactionError::BudgetTooSmall);
            }
            if character.len_utf8() > max_bytes - current.len() {
                result.push(std::mem::take(&mut current));
            }
            current.push(character);
        }
    }
    if !current.is_empty() {
        result.push(current);
    }
    Ok(result)
}

pub fn summary_prompt(
    transcript: &str,
    previous: Option<&str>,
    part: Option<(usize, usize)>,
) -> String {
    let mut sections = vec![
        "You are compacting a conversation so it can continue within a limited context. Write a faithful summary that lets the assistant carry on without the original messages.".to_string(),
        "Keep every decision, constraint, file path, identifier, number, error and unfinished task; drop pleasantries and repetition. Write in the language the conversation uses. Do not invent anything.".to_string(),
        "An older attachment placeholder gives only its media type. Its content was not supplied: do not infer or describe it unless the conversation text itself states the detail. Keep the fact that the attachment was omitted when it matters.".to_string(),
        format!("Use exactly these sections, leaving a section empty only when nothing applies:\n{SECTIONS}"),
    ];
    if let Some(previous) = previous.filter(|text| !text.is_empty()) {
        sections.push(format!("Summary of the earlier part of the conversation (update and extend it; keep what still matters):\n{previous}"));
    }
    let heading = match part {
        Some((index, total)) if total > 1 => format!("Conversation, part {} of {total}", index + 1),
        _ => "Conversation".to_string(),
    };
    sections.push(format!("{heading}:\n{transcript}"));
    sections.join("\n\n")
}

pub struct TranscriptPart<'a> {
    pub kind: &'a str,
    pub text: Option<&'a str>,
    pub name: Option<&'a str>,
    pub input: Option<&'a Value>,
    pub result: Option<&'a Value>,
    pub value: Option<&'a Value>,
}

pub enum TranscriptContent<'a> {
    Text(&'a str),
    Parts(&'a [TranscriptPart<'a>]),
}

pub struct TranscriptMessage<'a> {
    pub role: &'a str,
    pub content: TranscriptContent<'a>,
}

pub fn transcript(messages: &[TranscriptMessage<'_>]) -> String {
    messages
        .iter()
        .map(|message| {
            let body = match &message.content {
                TranscriptContent::Text(text) => (*text).to_string(),
                TranscriptContent::Parts(parts) => parts
                    .iter()
                    .map(|part| match part.kind {
                        "text" | "reasoning" => part.text.unwrap_or("").to_string(),
                        "tool-call" => format!(
                            "[tool call {}] {}",
                            part.name.unwrap_or(""),
                            json_text(part.input)
                        ),
                        "tool-result" => format!(
                            "[tool result {}] {}",
                            part.name.unwrap_or(""),
                            json_text(part.result.filter(|value| !value.is_null()).or(part.value))
                        ),
                        other => format!("[{other}]"),
                    })
                    .filter(|text| !text.is_empty())
                    .collect::<Vec<_>>()
                    .join("\n"),
            };
            let role = match message.role {
                "user" => "User",
                "assistant" => "Assistant",
                other => other,
            };
            format!("{role}: {body}")
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn json_text(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(value) => value.to_string(),
        None => String::new(),
    }
}

/// The host asks for one prompt, records its model response, then asks for the next. This
/// state machine never invokes a model or selects a different backend on failure.
pub struct RollingSummary {
    pieces: Vec<String>,
    previous: Option<String>,
    cursor: usize,
    input_budget_tokens: u64,
}

impl RollingSummary {
    pub fn new(text: &str, plan: &CompactionPlan) -> Result<Self, CompactionError> {
        let first_prompt = summary_prompt(text, None, None);
        let pieces = if plan.chunked || estimate_tokens(&first_prompt) > plan.input_budget_tokens {
            chunks(text, plan.input_budget_tokens / 2)?
        } else {
            vec![text.to_string()]
        };
        Ok(Self {
            pieces,
            previous: None,
            cursor: 0,
            input_budget_tokens: plan.input_budget_tokens,
        })
    }

    pub fn prompt(&self) -> Result<Option<String>, CompactionError> {
        let Some(piece) = self.pieces.get(self.cursor) else {
            return Ok(None);
        };
        let prompt = summary_prompt(
            piece,
            self.previous.as_deref(),
            Some((self.cursor, self.pieces.len())),
        );
        if estimate_tokens(&prompt) > self.input_budget_tokens {
            return Err(CompactionError::BudgetTooSmall);
        }
        Ok(Some(prompt))
    }

    pub fn accept(&mut self, summary: &str) -> Result<(), CompactionError> {
        if self.cursor >= self.pieces.len() {
            return Err(CompactionError::Incomplete);
        }
        let summary = summary.trim();
        if summary.is_empty() {
            return Err(CompactionError::EmptySummary);
        }
        self.previous = Some(summary.to_string());
        self.cursor += 1;
        Ok(())
    }

    pub fn finish(self) -> Result<String, CompactionError> {
        if self.cursor != self.pieces.len() {
            return Err(CompactionError::Incomplete);
        }
        self.previous.ok_or(CompactionError::EmptySummary)
    }

    pub fn source_pieces(&self) -> &[String] {
        &self.pieces
    }
}

#[cfg(test)]
mod trim_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn long_strings_keep_start_and_end_wherever_they_are() {
        let long = format!(
            "{}{}{}",
            "a".repeat(5_000),
            "m".repeat(5_000),
            "z".repeat(2_000)
        );
        let trimmed = trim_long_text(&long).unwrap();
        assert!(trimmed.starts_with(&"a".repeat(4_096)));
        assert!(trimmed.ends_with(&"z".repeat(1_024)));
        assert!(trimmed.contains("[… 6880 characters omitted …]"));
        assert!(trim_long_text(&"é".repeat(8_192)).is_none());
        let result = json!({"output":long,"exit":0,"content":[{"type":"text","text":"short"}]});
        assert!(has_long_text(&result));
        let trimmed = trim_tool_result(&result);
        assert!(!has_long_text(&trimmed));
        assert_eq!(trimmed["exit"], 0);
        assert_eq!(trimmed["content"][0]["text"], "short");
    }
}
