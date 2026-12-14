//! Bounded, non-sensitive classification of provider failures. Only an
//! affirmative context-window signal is promoted to an automatic recovery
//! candidate; ambiguous failures stay ordinary model errors.

use serde_json::Value;

use crate::RelayRefusal;

/// A refusal by the account's relay, named by the typed code the device's
/// model service gives it.
pub(super) fn relay_refusal(value: &Value) -> Option<RelayRefusal> {
    let error = value.get("error").filter(|error| error.is_object())?;
    ["type", "code"]
        .into_iter()
        .filter_map(|key| error.get(key).and_then(Value::as_str))
        .find_map(|code| match code {
            "relay_signin" => Some(RelayRefusal::SignIn),
            "relay_off" => Some(RelayRefusal::Off),
            "relay_target" => Some(RelayRefusal::Address),
            "relay_busy" => Some(RelayRefusal::Busy),
            _ => None,
        })
}

pub(super) fn is_context_overflow(value: &Value) -> bool {
    let Some(error) = value
        .pointer("/response/error")
        .filter(|error| error.is_object())
        .or_else(|| value.pointer("/error").filter(|error| error.is_object()))
    else {
        return false;
    };

    let codes = ["code", "type", "status"]
        .into_iter()
        .filter_map(|key| error.get(key).and_then(Value::as_str));
    for code in codes {
        // A provider may quote a user's words in an unrelated error message.
        // Typed authentication, quota and throttle failures must win.
        if [
            "authentication_error",
            "permission_error",
            "permission_denied",
            "api_key_invalid",
            "invalid_api_key",
            "insufficient_quota",
            "rate_limit_exceeded",
            "RESOURCE_EXHAUSTED",
        ]
        .iter()
        .any(|excluded| code.eq_ignore_ascii_case(excluded))
        {
            return false;
        }
    }
    let codes = ["code", "type", "status"]
        .into_iter()
        .filter_map(|key| error.get(key).and_then(Value::as_str));
    if codes.into_iter().any(|code| {
        [
            "context_length_exceeded",
            "context_window_exceeded",
            "model_context_window_exceeded",
            "prompt_too_long",
            "input_too_long",
            "input_tokens_exceeded",
        ]
        .iter()
        .any(|known| code.eq_ignore_ascii_case(known))
    }) {
        return true;
    }
    if error
        .get("details")
        .and_then(Value::as_array)
        .is_some_and(|details| {
            details.iter().any(|detail| {
                detail
                    .get("reason")
                    .and_then(Value::as_str)
                    .is_some_and(|reason| reason.eq_ignore_ascii_case("CONTEXT_LENGTH_EXCEEDED"))
            })
        })
    {
        return true;
    }
    error
        .get("message")
        .and_then(Value::as_str)
        .is_some_and(is_context_overflow_message)
}

fn is_context_overflow_message(message: &str) -> bool {
    // Called only on a bounded provider error object, never on generated text.
    let lower = message.to_ascii_lowercase();
    [
        "context_length_exceeded",
        "context window exceeded",
        "context length exceeded",
        "exceeds the available context size",
        "exceeds the context window",
        "exceeded this model context window",
        "maximum context length",
        "prompt is too long",
        "prompt too long",
        "input is too long",
        "input token count exceeds",
        "number of input tokens exceeds maximum length",
    ]
    .iter()
    .any(|phrase| lower.contains(phrase))
}

/// Only a typed provider code can identify exhausted quota. A diagnostic
/// message may quote user text and must never be used for classification.
fn is_provider_quota(value: &Value) -> bool {
    value
        .pointer("/response/error")
        .filter(|error| error.is_object())
        .or_else(|| value.pointer("/error").filter(|error| error.is_object()))
        .is_some_and(|error| {
            ["code", "type"].into_iter().any(|key| {
                error
                    .get(key)
                    .and_then(Value::as_str)
                    .is_some_and(|code| code.eq_ignore_ascii_case("insufficient_quota"))
            })
        })
}

/// Inspect only the bounded SSE prefix captured by the transport. The stream
/// decoder's public event intentionally does not expose provider error codes.
pub(super) fn stream_context_overflow(bytes: &[u8]) -> bool {
    stream_error_matches(bytes, is_context_overflow)
}

pub(super) fn stream_provider_quota(bytes: &[u8]) -> bool {
    stream_error_matches(bytes, is_provider_quota)
}

fn stream_error_matches(bytes: &[u8], classify: fn(&Value) -> bool) -> bool {
    let Ok(text) = std::str::from_utf8(bytes) else {
        return false;
    };
    let normalized = text.replace("\r\n", "\n");
    for frame in normalized.rsplit("\n\n") {
        let data = frame
            .lines()
            .filter_map(|line| line.strip_prefix("data:"))
            .map(|line| line.strip_prefix(' ').unwrap_or(line))
            .collect::<Vec<_>>()
            .join("\n");
        if let Ok(value) = serde_json::from_str::<Value>(&data) {
            if value.get("error").is_some() || value.pointer("/response/error").is_some() {
                return classify(&value);
            }
        }
    }
    false
}

/// Longest provider message kept in a rejection diagnostic, in characters.
const REJECTION_MESSAGE_CHARS: usize = 300;

/// One line describing why the provider rejected a request: the HTTP status,
/// the provider's error type or code, and its message cut to
/// `REJECTION_MESSAGE_CHARS` with control characters flattened. A body that is
/// not a JSON error object contributes only its size, never its text.
pub(super) fn rejection_line(status: u16, body: &[u8], complete: bool) -> String {
    let error = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|value| {
            value
                .pointer("/response/error")
                .filter(|error| error.is_object())
                .or_else(|| value.pointer("/error").filter(|error| error.is_object()))
                .cloned()
        });
    let Some(error) = error else {
        let size = if complete {
            format!("{} bytes", body.len())
        } else {
            format!("more than {} bytes", body.len())
        };
        return format!("provider rejected request: status {status}, unstructured body ({size})");
    };
    let kind = ["type", "code", "status"]
        .into_iter()
        .filter_map(|key| match error.get(key) {
            Some(Value::String(text)) => Some(text.clone()),
            Some(Value::Number(number)) => Some(number.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/");
    let message = error.get("message").and_then(Value::as_str).unwrap_or("");
    let mut shown: String = message
        .chars()
        .take(REJECTION_MESSAGE_CHARS)
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect();
    if message.chars().count() > REJECTION_MESSAGE_CHARS {
        shown.push('…');
    }
    let kind = if kind.is_empty() {
        "unknown".into()
    } else {
        kind
    };
    format!("provider rejected request: status {status}, type {kind}, message: {shown}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn recognizes_relay_refusals_by_typed_code_only() {
        assert_eq!(
            relay_refusal(&json!({"error":{"type":"relay_off","message":"x"}})),
            Some(RelayRefusal::Off)
        );
        assert_eq!(
            relay_refusal(&json!({"error":{"code":"relay_busy"}})),
            Some(RelayRefusal::Busy)
        );
        assert_eq!(
            relay_refusal(&json!({"error":{"type":"relay_signin"}})),
            Some(RelayRefusal::SignIn)
        );
        assert_eq!(
            relay_refusal(&json!({"error":{"type":"relay_target"}})),
            Some(RelayRefusal::Address)
        );
        assert_eq!(
            relay_refusal(&json!({"error":{"type":"authentication_error","message":"relay_off"}})),
            None
        );
    }

    #[test]
    fn recognizes_three_provider_error_shapes_without_confusing_quota() {
        assert!(is_context_overflow(
            &json!({"error":{"code":"context_length_exceeded","message":"too long"}})
        ));
        assert!(is_context_overflow(
            &json!({"error":{"type":"invalid_request_error","message":"prompt is too long: 2048 tokens"}})
        ));
        assert!(is_context_overflow(
            &json!({"error":{"code":400,"status":"INVALID_ARGUMENT","message":"The input token count exceeds the maximum number of tokens allowed."}})
        ));
        assert!(!is_context_overflow(
            &json!({"error":{"code":"authentication_error","message":"prompt too long was in the request"}})
        ));
        assert!(!is_context_overflow(
            &json!({"error":{"code":"rate_limit_exceeded","message":"maximum context length in the prompt"}})
        ));
        assert!(!is_context_overflow(
            &json!({"error":{"message":"payload too large"}})
        ));
    }

    #[test]
    fn handles_crlf_multiline_sse_data() {
        assert!(stream_context_overflow(b"event: error\r\ndata: {\"type\":\"response.failed\",\r\ndata: \"response\":{\"error\":{\"code\":\"context_length_exceeded\"}}}\r\n\r\n"));
    }
}
