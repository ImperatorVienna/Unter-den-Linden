use crate::TextProtocol;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

/// Inclusive totals match the current AI layer's `Usage` semantics. A wire
/// adapter computes the non-overlapping breakdown before emitting this type.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Usage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub non_cached_input_tokens: Option<u64>,
    pub cache_read_input_tokens: Option<u64>,
    pub cache_write_input_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
}

/// Provider-specific opaque continuation. Never reinterpret one provider's
/// value as another provider's proof. Responses stores the complete
/// output_item.done reasoning item because added may be incomplete.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "protocol", rename_all = "snake_case")]
pub enum ReasoningContinuation {
    Responses { item: Value },
    Messages { signature: String },
}

/// A first subset of the old AI layer's normalized events. Protocol adapters
/// extend this enum as media, compaction, and provider-specific metadata land.
#[derive(Clone, Debug, PartialEq)]
pub enum OutputEvent {
    TextStart {
        id: String,
    },
    TextDelta {
        id: String,
        text: String,
    },
    TextEnd {
        id: String,
        text: Option<String>,
    },
    ReasoningStart {
        id: String,
    },
    ReasoningDelta {
        id: String,
        text: String,
    },
    ReasoningEnd {
        id: String,
        text: Option<String>,
        continuation: Option<ReasoningContinuation>,
    },
    RedactedThinking {
        data: String,
    },
    /// Provisional tool input for display. Only ToolCall is executable.
    ToolInputStart {
        id: String,
        name: String,
    },
    ToolInputDelta {
        id: String,
        text: String,
    },
    /// The completed JSON text replaces any provisional fragments in the UI.
    ToolInputEnd {
        id: String,
        text: Option<String>,
    },
    ToolCall {
        id: String,
        name: String,
        input: Value,
    },
    /// A provider-managed operation began; suppress transport replay even if
    /// the stream ends before a complete block can be persisted.
    ProviderActivity,
    /// Provider-managed content that must be replayed, never run as a local tool.
    ProviderBlock {
        protocol: TextProtocol,
        block: Value,
    },
    Finish {
        reason: String,
        usage: Option<Usage>,
    },
    ProviderError {
        message: String,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum OutputPart {
    Text {
        id: String,
        text: String,
    },
    Reasoning {
        id: String,
        text: String,
        continuation: Option<ReasoningContinuation>,
    },
    RedactedThinking {
        data: String,
    },
    ToolCall {
        id: String,
        name: String,
        input: Value,
    },
    ProviderBlock {
        protocol: TextProtocol,
        block: Value,
    },
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct TurnOutput {
    pub parts: Vec<OutputPart>,
    pub finish_reason: Option<String>,
    pub usage: Option<Usage>,
    pub provider_error: Option<String>,
}

/// Incremental projection for a protocol adapter's event stream. Like the old
/// event reducer, a delta can implicitly start a block; an `End` with text is
/// authoritative and replaces the concatenated deltas. An orphan end is ignored.
#[derive(Default)]
pub struct TurnCollector {
    output: TurnOutput,
    text_parts: HashMap<String, usize>,
    reasoning_parts: HashMap<String, usize>,
}

impl TurnCollector {
    pub fn push(&mut self, event: OutputEvent) {
        match event {
            OutputEvent::TextStart { id } => {
                self.ensure_text(&id);
            }
            OutputEvent::TextDelta { id, text } => {
                let index = self.ensure_text(&id);
                if let OutputPart::Text { text: current, .. } = &mut self.output.parts[index] {
                    current.push_str(&text);
                }
            }
            OutputEvent::TextEnd { id, text } => {
                if let (Some(index), Some(authoritative)) = (self.text_parts.get(&id), text) {
                    if let OutputPart::Text { text: current, .. } = &mut self.output.parts[*index] {
                        *current = authoritative;
                    }
                }
            }
            OutputEvent::ReasoningStart { id } => {
                self.ensure_reasoning(&id);
            }
            OutputEvent::ReasoningDelta { id, text } => {
                let index = self.ensure_reasoning(&id);
                if let OutputPart::Reasoning { text: current, .. } = &mut self.output.parts[index] {
                    current.push_str(&text);
                }
            }
            OutputEvent::ReasoningEnd {
                id,
                text,
                continuation,
            } => {
                if let Some(index) = self.reasoning_parts.get(&id) {
                    if let OutputPart::Reasoning {
                        text: current,
                        continuation: stored,
                        ..
                    } = &mut self.output.parts[*index]
                    {
                        if let Some(authoritative) = text {
                            *current = authoritative;
                        }
                        *stored = continuation;
                    }
                }
            }
            OutputEvent::RedactedThinking { data } => {
                self.output
                    .parts
                    .push(OutputPart::RedactedThinking { data });
            }
            OutputEvent::ToolInputStart { .. }
            | OutputEvent::ToolInputDelta { .. }
            | OutputEvent::ToolInputEnd { .. } => {}
            OutputEvent::ToolCall { id, name, input } => {
                self.output
                    .parts
                    .push(OutputPart::ToolCall { id, name, input });
            }
            OutputEvent::ProviderActivity => {}
            OutputEvent::ProviderBlock { protocol, block } => {
                self.output
                    .parts
                    .push(OutputPart::ProviderBlock { protocol, block });
            }
            OutputEvent::Finish { reason, usage } => {
                self.output.finish_reason = Some(reason);
                if let Some(usage) = usage {
                    self.output.usage = Some(usage);
                }
            }
            OutputEvent::ProviderError { message } => {
                self.output.provider_error = Some(message);
                if self.output.finish_reason.is_none() {
                    self.output.finish_reason = Some("error".to_owned());
                }
            }
        }
    }

    pub fn output(&self) -> &TurnOutput {
        &self.output
    }

    pub fn into_output(self) -> TurnOutput {
        self.output
    }

    fn ensure_text(&mut self, id: &str) -> usize {
        if let Some(index) = self.text_parts.get(id) {
            return *index;
        }
        let index = self.output.parts.len();
        self.output.parts.push(OutputPart::Text {
            id: id.to_owned(),
            text: String::new(),
        });
        self.text_parts.insert(id.to_owned(), index);
        index
    }

    fn ensure_reasoning(&mut self, id: &str) -> usize {
        if let Some(index) = self.reasoning_parts.get(id) {
            return *index;
        }
        let index = self.output.parts.len();
        self.output.parts.push(OutputPart::Reasoning {
            id: id.to_owned(),
            text: String::new(),
            continuation: None,
        });
        self.reasoning_parts.insert(id.to_owned(), index);
        index
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn interleaved_blocks_keep_start_order_and_authoritative_end() {
        let mut collector = TurnCollector::default();
        collector.push(OutputEvent::ReasoningStart { id: "r1".into() });
        collector.push(OutputEvent::TextDelta {
            id: "t1".into(),
            text: "partial".into(),
        });
        collector.push(OutputEvent::ReasoningDelta {
            id: "r1".into(),
            text: "draft".into(),
        });
        collector.push(OutputEvent::TextEnd {
            id: "t1".into(),
            text: Some("final".into()),
        });
        collector.push(OutputEvent::ToolCall {
            id: "call1".into(),
            name: "read".into(),
            input: json!({"path":"notes.md"}),
        });
        collector.push(OutputEvent::Finish {
            reason: "tool-calls".into(),
            usage: None,
        });
        assert_eq!(
            collector.into_output(),
            TurnOutput {
                parts: vec![
                    OutputPart::Reasoning {
                        id: "r1".into(),
                        text: "draft".into(),
                        continuation: None
                    },
                    OutputPart::Text {
                        id: "t1".into(),
                        text: "final".into()
                    },
                    OutputPart::ToolCall {
                        id: "call1".into(),
                        name: "read".into(),
                        input: json!({"path":"notes.md"})
                    },
                ],
                finish_reason: Some("tool-calls".into()),
                usage: None,
                provider_error: None,
            }
        );
    }

    #[test]
    fn orphan_end_does_not_create_content_and_delta_implicitly_starts_it() {
        let mut collector = TurnCollector::default();
        collector.push(OutputEvent::TextEnd {
            id: "absent".into(),
            text: Some("ghost".into()),
        });
        collector.push(OutputEvent::TextDelta {
            id: "present".into(),
            text: "hello".into(),
        });
        collector.push(OutputEvent::TextDelta {
            id: "present".into(),
            text: " world".into(),
        });
        assert_eq!(
            collector.output().parts,
            vec![OutputPart::Text {
                id: "present".into(),
                text: "hello world".into()
            }]
        );
    }

    #[test]
    fn provider_error_marks_failure_without_discarding_content() {
        let mut collector = TurnCollector::default();
        collector.push(OutputEvent::TextDelta {
            id: "t".into(),
            text: "partial".into(),
        });
        collector.push(OutputEvent::ProviderError {
            message: "transport failed".into(),
        });
        assert_eq!(collector.output().finish_reason.as_deref(), Some("error"));
        assert_eq!(
            collector.output().provider_error.as_deref(),
            Some("transport failed")
        );
        assert_eq!(collector.output().parts.len(), 1);
    }
}
