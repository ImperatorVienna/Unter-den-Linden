//! Interactive widgets: a self-contained HTML fragment that the client runs in an isolated,
//! offline frame inside the reply. The model uses it for quizzes, explorable charts, small
//! simulations and calculators. The core only checks the shape and size; isolation is the
//! client's job (sandboxed frame with its own content security policy and no network).

use linden_protocol::ToolDefinition;
use linden_tool_api::{
    Cancellation, ResolvedRequest, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use serde::Deserialize;
use serde_json::json;

const TOOL: &str = "show_widget";
const MAX_TITLE: usize = 80;
const MAX_HTML: usize = 200_000;

const DESCRIPTION: &str = "Show an interactive HTML widget in your reply, run in a sandboxed frame: self-contained HTML, CSS and JavaScript (DOM, events, timers, SVG, canvas). Use it when interaction or a live visual beats text: explorable charts, simulations, calculators, animated explanations, quizzes, games, filterable tables. Static diagrams are simpler as Mermaid.

- No network: inline everything (images as data: URLs). No eval, dialogs, pop-ups, devices, storage, or access to the app, conversation or files.
- As wide as the reply (about 600 to 800 px); height fits the content.
- KaTeX renders \\(...\\), \\[...\\] and $$...$$; after changing content from a script call linden.renderMath(element).
- linden.sendPrompt(text) puts text in the user's message box; it never sends.
- Theme variables: --w-text, --w-muted, --w-line, --w-surface, --w-accent and --w-blue, --w-green, --w-orange, --w-purple, --w-pink, --w-cyan. Form controls and tables are pre-styled; keep the background transparent.

Write one fragment (no <html>, <head> or <body>), at most 200000 bytes, text in the user's language. You do not see what the user does in it unless they send it to you.";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Widget {
    title: String,
    html: String,
}

pub(super) fn definition() -> ToolDefinition {
    ToolDefinition {
        name: TOOL.into(),
        description: DESCRIPTION.into(),
        input_schema: json!({"type":"object","properties":{
            "title":{"type":"string","maxLength":MAX_TITLE,"description":"Short title for the widget, in the user's language."},
            "html":{"type":"string","description":"The self-contained HTML fragment."}
        },"required":["title","html"],"additionalProperties":false}),
    }
}

fn check(widget: &Widget) -> Result<(), &'static str> {
    let title = widget.title.trim();
    if title.is_empty() || title.chars().count() > MAX_TITLE {
        return Err("The title must be 1 to 80 characters.");
    }
    if widget.html.trim().is_empty() {
        return Err("The widget HTML is empty.");
    }
    if widget.html.len() > MAX_HTML {
        return Err("The widget HTML is larger than 200000 bytes; make it smaller.");
    }
    Ok(())
}

pub(super) struct WidgetTool;

impl ToolExecutor for WidgetTool {
    fn execute(
        &mut self,
        call: &ToolCall,
        _response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        if call.name != TOOL {
            return Ok(ToolOutcome::Failed("tool_not_registered".into()));
        }
        let Ok(widget) = serde_json::from_value::<Widget>(call.input.clone()) else {
            return Ok(ToolOutcome::Failed(
                "Invalid widget: give exactly a title and html.".into(),
            ));
        };
        if let Err(message) = check(&widget) {
            return Ok(ToolOutcome::Failed(message.into()));
        }
        // The client renders the widget from the call's own input; the result only
        // confirms it, so the HTML is not carried in the conversation twice.
        Ok(ToolOutcome::Complete(json!({"shown":true})))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use linden_tool_api::NeverCancel;

    fn run(input: serde_json::Value) -> ToolOutcome {
        WidgetTool
            .execute(
                &ToolCall {
                    id: "widget".into(),
                    name: TOOL.into(),
                    input,
                },
                None,
                &NeverCancel,
            )
            .unwrap()
    }

    #[test]
    fn accepts_a_fragment_and_answers_without_echoing_it() {
        let result = run(json!({"title":"Quiz","html":"<p>1 + 1 = ?</p><button>2</button>"}));
        assert!(matches!(result, ToolOutcome::Complete(value) if value == json!({"shown":true})));
    }

    #[test]
    fn rejects_missing_empty_oversized_or_extra_fields() {
        for input in [
            json!({"title":"Quiz"}),
            json!({"title":" ","html":"<p>x</p>"}),
            json!({"title":"Quiz","html":"  "}),
            json!({"title":"Quiz","html":"x".repeat(MAX_HTML + 1)}),
            json!({"title":"Quiz","html":"<p>x</p>","css":"p{}"}),
        ] {
            assert!(matches!(run(input), ToolOutcome::Failed(_)));
        }
    }
}
