//! Validate a host answer before resolving a core permission request.

use super::ApiError;
use serde_json::{json, Value};

pub(super) fn validated_reply(input: &Value) -> Result<Value, ApiError> {
    const MAX_REJECTION_MESSAGE_BYTES: usize = 4096;
    let object = input
        .as_object()
        .filter(|object| {
            object
                .keys()
                .all(|key| matches!(key.as_str(), "decision" | "message" | "directory"))
        })
        .ok_or_else(|| ApiError::invalid("Invalid permission reply"))?;
    let decision = object
        .get("decision")
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::invalid("Invalid permission decision"))?;
    match decision {
        "once" | "reject" | "always" => {}
        _ => return Err(ApiError::invalid("Invalid permission decision")),
    }
    let message = match object.get("message") {
        None | Some(Value::Null) => None,
        Some(Value::String(message)) if decision == "reject" => {
            let normalized = message.replace("\r\n", "\n");
            let trimmed = normalized.trim();
            if trimmed.is_empty()
                || trimmed.len() > MAX_REJECTION_MESSAGE_BYTES
                || trimmed.chars().any(|character| {
                    character.is_control() && character != '\n' && character != '\t'
                })
            {
                return Err(ApiError::invalid("Invalid permission rejection message"));
            }
            Some(trimmed.to_owned())
        }
        _ => return Err(ApiError::invalid("Invalid permission rejection message")),
    };
    let mut response = json!({"decision":decision});
    if let Some(message) = message {
        response["message"] = json!(message);
    }
    // The folder chosen when approving a folder request.
    match object.get("directory") {
        None | Some(Value::Null) => {}
        Some(Value::String(directory))
            if decision != "reject" && !directory.is_empty() && directory.len() <= 4096 =>
        {
            response["directory"] = json!(directory);
        }
        _ => return Err(ApiError::invalid("Invalid folder in permission reply")),
    }
    Ok(response)
}
