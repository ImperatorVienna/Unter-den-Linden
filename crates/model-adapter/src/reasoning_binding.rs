//! A provider binds each reasoning proof (a Messages thinking signature or
//! redacted thinking block, a Responses encrypted reasoning item) to the
//! request prefix that produced it: the system prompt, the tool set and every
//! earlier message, earlier reasoning excluded. Replaying a proof after any of
//! these changed is rejected (Anthropic: a 400 before any output, enforced by
//! default for newer accounts). The prefix legitimately changes in a session:
//! a granted folder adds tools, a move or agent switch rebuilds the system
//! prompt, compaction replaces earlier turns.
//!
//! The executor stores, with each assistant message, the fingerprint of the
//! prefix its request was sent with. Before a request, every assistant message
//! carrying proofs is compared with the fingerprint of its current prefix.
//! Proofs are kept only after the last mismatch: removing a leading run of
//! reasoning blocks is the one removal that keeps the remaining ones valid,
//! since each block also chains to the block before it. Messages without a
//! stored fingerprint (older records, imports) count as mismatched. Text and
//! tool calls are never removed; only the provider's reasoning proofs are.

use linden_protocol::{
    ContentPart, ContextUpdates, Media, MediaKind, Message, Role, ToolDefinition, ToolResult,
};
use sha2::{Digest, Sha256};

const FORMAT: &[u8] = b"linden-reasoning-binding-v1";

fn is_proof(part: &ContentPart) -> bool {
    matches!(
        part,
        ContentPart::Reasoning {
            continuation: Some(_),
            ..
        } | ContentPart::RedactedThinking { .. }
    )
}

/// Reasoning is not part of the bound prefix, whether or not it carries a proof.
fn is_reasoning(part: &ContentPart) -> bool {
    matches!(
        part,
        ContentPart::Reasoning { .. } | ContentPart::RedactedThinking { .. }
    )
}

#[derive(Clone)]
struct PrefixHasher(Sha256);

impl PrefixHasher {
    fn new(updates: ContextUpdates, system: &[String], tools: &[ToolDefinition]) -> Self {
        let mut hasher = Self(Sha256::new());
        hasher.bytes(FORMAT);
        // The model's context-update forms decide how system messages and
        // tool additions are written on the wire.
        hasher.tag(u8::from(updates.system_messages) | (u8::from(updates.inline_tools) << 1));
        hasher.count(system.len());
        for block in system {
            hasher.text(block);
        }
        // Providers bind the tool set, not its order.
        let mut tools = tools.iter().collect::<Vec<_>>();
        tools.sort_by(|left, right| left.name.cmp(&right.name));
        hasher.count(tools.len());
        for tool in tools {
            hasher.tool(tool);
        }
        hasher
    }

    fn tool(&mut self, tool: &ToolDefinition) {
        self.text(&tool.name);
        self.text(&tool.description);
        self.text(&tool.input_schema.to_string());
    }

    fn bytes(&mut self, bytes: &[u8]) {
        self.0.update((bytes.len() as u64).to_le_bytes());
        self.0.update(bytes);
    }

    fn text(&mut self, text: &str) {
        self.bytes(text.as_bytes());
    }

    fn count(&mut self, count: usize) {
        self.0.update((count as u64).to_le_bytes());
    }

    fn tag(&mut self, tag: u8) {
        self.0.update([tag]);
    }

    fn media(&mut self, media: &Media) {
        self.tag(match media.kind {
            MediaKind::Image => 0,
            MediaKind::Video => 1,
            MediaKind::Document => 2,
            MediaKind::Audio => 3,
        });
        self.text(&media.mime_type);
        self.text(&media.location);
        match &media.filename {
            Some(name) => {
                self.tag(1);
                self.text(name);
            }
            None => self.tag(0),
        }
    }

    fn parts(&mut self, parts: &[ContentPart]) {
        let bound = parts
            .iter()
            .filter(|part| !is_reasoning(part))
            .collect::<Vec<_>>();
        self.count(bound.len());
        for part in bound {
            match part {
                ContentPart::Text(text) => {
                    self.tag(0);
                    self.text(text);
                }
                ContentPart::Media(media) => {
                    self.tag(1);
                    self.media(media);
                }
                ContentPart::ToolCall { id, name, input } => {
                    self.tag(2);
                    self.text(id);
                    self.text(name);
                    self.text(&input.to_string());
                }
                ContentPart::ProviderBlock { block, .. } => {
                    self.tag(3);
                    self.text(&block.to_string());
                }
                ContentPart::ToolResult {
                    id,
                    name,
                    result,
                    is_error,
                } => {
                    self.tag(4);
                    self.text(id);
                    self.text(name);
                    self.tag(u8::from(*is_error));
                    match result {
                        ToolResult::Text(text) => {
                            self.tag(0);
                            self.text(text);
                        }
                        ToolResult::Content(parts) => {
                            self.tag(1);
                            self.parts(parts);
                        }
                    }
                }
                ContentPart::ToolAddition(tool) => {
                    self.tag(5);
                    self.tool(tool);
                }
                ContentPart::Reasoning { .. } | ContentPart::RedactedThinking { .. } => {}
            }
        }
    }

    /// A message whose only content is reasoning adds nothing to the prefix,
    /// so removing it together with its reasoning keeps later keys unchanged.
    fn push(&mut self, message: &Message) {
        if message.content.iter().all(is_reasoning) {
            return;
        }
        self.tag(match message.role {
            Role::System => 0,
            Role::User => 1,
            Role::Assistant => 2,
            Role::Tool => 3,
        });
        self.parts(&message.content);
    }

    fn key(&self) -> String {
        self.0
            .clone()
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }
}

/// Remove the reasoning proofs the provider would reject from `messages` and
/// return the fingerprint of the full prefix, to be stored with the response.
/// `stored[i]` is the fingerprint recorded with message `i` when it is an
/// assistant message from this executor. Callers resolve tool additions for
/// the model first (`resolve_context_updates`), so this hashes what is sent.
pub(crate) fn bind(
    updates: ContextUpdates,
    system: &[String],
    tools: &[ToolDefinition],
    messages: &mut Vec<Message>,
    stored: &[Option<&str>],
) -> String {
    let mut hasher = PrefixHasher::new(updates, system, tools);
    let mut last_mismatch = None;
    for (index, message) in messages.iter().enumerate() {
        if message.content.iter().any(is_proof)
            && stored.get(index).copied().flatten() != Some(hasher.key().as_str())
        {
            last_mismatch = Some(index);
        }
        hasher.push(message);
    }
    if let Some(last) = last_mismatch {
        let mut index = 0;
        messages.retain_mut(|message| {
            let within = index <= last;
            index += 1;
            if within {
                message.content.retain(|part| !is_proof(part));
                !message.content.is_empty()
            } else {
                true
            }
        });
    }
    hasher.key()
}

#[cfg(test)]
mod tests {
    use super::*;
    use linden_protocol::ReasoningContinuation;
    use serde_json::json;

    fn tool(name: &str) -> ToolDefinition {
        ToolDefinition {
            name: name.into(),
            description: format!("{name} tool"),
            input_schema: json!({"type":"object"}),
        }
    }

    fn user(text: &str) -> Message {
        Message {
            role: Role::User,
            content: vec![ContentPart::Text(text.into())],
        }
    }

    fn assistant(text: &str) -> Message {
        Message {
            role: Role::Assistant,
            content: vec![
                ContentPart::Reasoning {
                    text: String::new(),
                    continuation: Some(ReasoningContinuation::Messages {
                        signature: format!("sig-{text}"),
                    }),
                },
                ContentPart::Text(text.into()),
            ],
        }
    }

    fn proofs(messages: &[Message]) -> usize {
        messages
            .iter()
            .flat_map(|message| &message.content)
            .filter(|part| is_proof(part))
            .count()
    }

    /// Replays a conversation step by step the way the executor does: each
    /// response is stored with the key returned for the request that made it.
    fn converse(steps: &[(&[String], &[ToolDefinition])]) -> (Vec<Message>, Vec<Option<String>>) {
        let mut history = Vec::new();
        let mut keys: Vec<Option<String>> = Vec::new();
        for (turn, (system, tools)) in steps.iter().enumerate() {
            history.push(user(&format!("question {turn}")));
            keys.push(None);
            let mut sent = history.clone();
            let stored = keys.iter().map(Option::as_deref).collect::<Vec<_>>();
            let key = bind(ContextUpdates::default(), system, tools, &mut sent, &stored);
            history.push(assistant(&format!("answer {turn}")));
            keys.push(Some(key));
        }
        (history, keys)
    }

    #[test]
    fn an_unchanged_prefix_keeps_every_proof() {
        let system = vec!["work".to_owned()];
        let tools = vec![tool("read"), tool("write")];
        let (mut history, keys) = converse(&[(&system, &tools), (&system, &tools)]);
        history.push(user("next"));
        let stored = keys
            .iter()
            .map(Option::as_deref)
            .chain([None])
            .collect::<Vec<_>>();
        // Tool order is not part of the binding.
        let reordered = vec![tool("write"), tool("read")];
        bind(
            ContextUpdates::default(),
            &system,
            &reordered,
            &mut history,
            &stored,
        );
        assert_eq!(proofs(&history), 2);
    }

    #[test]
    fn a_changed_tool_set_drops_the_proofs_made_before_it() {
        let system = vec!["work".to_owned()];
        let before = vec![tool("folder_request")];
        let after = vec![tool("folder_request"), tool("write")];
        let (mut history, keys) = converse(&[(&system, &before), (&system, &after)]);
        history.push(user("next"));
        let stored = keys
            .iter()
            .map(Option::as_deref)
            .chain([None])
            .collect::<Vec<_>>();
        bind(
            ContextUpdates::default(),
            &system,
            &after,
            &mut history,
            &stored,
        );
        // The first answer was made with the old tool set; the second with the
        // current one, after the first's proof was already dropped.
        assert_eq!(proofs(&history), 1);
        assert!(matches!(
            &history[3].content[0],
            ContentPart::Reasoning { continuation: Some(ReasoningContinuation::Messages { signature }), .. }
                if signature == "sig-answer 1"
        ));
        // Text is never removed.
        assert_eq!(history.len(), 5);
        assert_eq!(
            history[1].content,
            vec![ContentPart::Text("answer 0".into())]
        );
    }

    #[test]
    fn a_changed_system_prompt_or_edited_earlier_turn_drops_the_leading_run() {
        let tools = vec![tool("read")];
        let (history, keys) = converse(&[
            (&["chat".to_owned()], &tools),
            (&["chat".to_owned()], &tools),
        ]);
        let stored = keys.iter().map(Option::as_deref).collect::<Vec<_>>();
        let mut moved = history.clone();
        bind(
            ContextUpdates::default(),
            &["work".to_owned()],
            &tools,
            &mut moved,
            &stored,
        );
        assert_eq!(proofs(&moved), 0);

        let mut edited = history.clone();
        edited[0] = user("rewritten question");
        bind(
            ContextUpdates::default(),
            &["chat".to_owned()],
            &tools,
            &mut edited,
            &stored,
        );
        assert_eq!(proofs(&edited), 0);

        // An edit invalidates the proofs after it; those before it go too,
        // because only a leading run of reasoning may be removed.
        let mut later = history;
        later[2] = user("rewritten second question");
        bind(
            ContextUpdates::default(),
            &["chat".to_owned()],
            &tools,
            &mut later,
            &stored,
        );
        assert_eq!(proofs(&later), 0);
    }

    #[test]
    fn a_message_without_a_stored_key_counts_as_mismatched() {
        let system = vec!["work".to_owned()];
        let tools = vec![tool("read")];
        let mut history = vec![user("q"), assistant("a"), user("next")];
        bind(
            ContextUpdates::default(),
            &system,
            &tools,
            &mut history,
            &[None, None, None],
        );
        assert_eq!(proofs(&history), 0);
        assert_eq!(history.len(), 3);
    }

    #[test]
    fn a_reasoning_only_message_is_removed_with_its_proof() {
        let system = vec!["work".to_owned()];
        let tools = vec![tool("read")];
        let lone = Message {
            role: Role::Assistant,
            content: vec![ContentPart::RedactedThinking {
                data: "opaque".into(),
            }],
        };
        let mut history = vec![user("q"), lone, user("next")];
        let key = bind(
            ContextUpdates::default(),
            &system,
            &tools,
            &mut history,
            &[None, None, None],
        );
        assert_eq!(history.len(), 2);
        // Its removal does not change the fingerprint later messages see.
        let mut without = vec![user("q"), user("next")];
        assert_eq!(
            bind(
                ContextUpdates::default(),
                &system,
                &tools,
                &mut without,
                &[None, None]
            ),
            key
        );
    }
}
