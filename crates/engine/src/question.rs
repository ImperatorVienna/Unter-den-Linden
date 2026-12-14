//! Built-in question request exposed in both chat and desktop modes.
//! Its routing and reply validation live in linden-tool-router.
use linden_protocol::ToolDefinition;
use linden_tool_router::question::NAME;
use serde_json::json;

pub fn model_definition() -> ToolDefinition {
    ToolDefinition {
        name: NAME.into(),
        description: "Ask the user multiple-choice questions and wait for the answers. Each question has a short header, the full question and options (label and description); multiple allows several choices. The user can type their own answer. Put a recommended option first, labelled (Recommended).".into(),
        input_schema: json!({
            "type": "object",
            "required": ["questions"],
            "additionalProperties": false,
            "properties": {
                "questions": {
                    "type": "array",
                    "minItems": 1,
                    "items": {
                        "type": "object",
                        "required": ["header", "question", "options"],
                        "additionalProperties": false,
                        "properties": {
                            "header": {"type": "string", "description": "Short label"},
                            "question": {"type": "string", "description": "Complete question"},
                            "options": {
                                "type": "array",
                                "items": {
                                    "type": "object",
                                    "required": ["label", "description"],
                                    "additionalProperties": false,
                                    "properties": {
                                        "label": {"type": "string"},
                                        "description": {"type": "string"}
                                    }
                                }
                            },
                            "multiple": {"type": "boolean"}
                        }
                    }
                }
            }
        }),
    }
}
