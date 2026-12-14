//! Validation for host-created forms. Keep this separate from native `question`
//! answers, whose q0/q1 projection is defined in `form_api`.

use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};

fn keys(object: &Map<String, Value>, allowed: &[&str]) -> bool {
    object.keys().all(|key| allowed.contains(&key.as_str()))
}
fn optional_string(object: &Map<String, Value>, key: &str) -> bool {
    object.get(key).is_none_or(Value::is_string)
}
fn optional_bool(object: &Map<String, Value>, key: &str) -> bool {
    object.get(key).is_none_or(Value::is_boolean)
}
fn optional_number(object: &Map<String, Value>, key: &str) -> bool {
    object.get(key).is_none_or(Value::is_number)
}
fn optional_uint(object: &Map<String, Value>, key: &str) -> bool {
    object.get(key).is_none_or(|value| value.as_u64().is_some())
}
fn options(value: &Value) -> bool {
    value.as_array().is_some_and(|items| {
        items.iter().all(|item| {
            item.as_object().is_some_and(|option| {
                keys(option, &["value", "label", "description"])
                    && option.get("value").is_some_and(Value::is_string)
                    && option.get("label").is_some_and(Value::is_string)
                    && optional_string(option, "description")
            })
        })
    })
}
fn option_contains(field: &Value, target: &Value) -> bool {
    field["options"].as_array().is_some_and(|options| {
        options
            .iter()
            .any(|option| option.get("value") == Some(target))
    })
}
fn condition_type(target: &Value, condition: &Value) -> bool {
    let value = &condition["value"];
    match target["type"].as_str() {
        Some("boolean") => value.is_boolean(),
        Some("number" | "integer") => value.is_number(),
        Some("string" | "multiselect") => {
            value.is_string()
                && (!matches!(target["type"].as_str(), Some("multiselect"))
                    || target["custom"] == true
                    || option_contains(target, value))
                && (!matches!(target["type"].as_str(), Some("string"))
                    || !target["options"].is_array()
                    || target["custom"] == true
                    || option_contains(target, value))
        }
        _ => false,
    }
}

/// Matches the old schema's form-field types and its create-time `when` checks.
pub(crate) fn valid_fields(fields: &[Value]) -> bool {
    if fields.is_empty() {
        return false;
    }
    let mut seen = HashSet::new();
    let mut earlier = HashMap::<String, &Value>::new();
    for field in fields {
        let Some(object) = field.as_object() else {
            return false;
        };
        let Some(key) = object.get("key").and_then(Value::as_str) else {
            return false;
        };
        if !seen.insert(key.to_owned()) {
            return false;
        }
        let Some(kind) = object.get("type").and_then(Value::as_str) else {
            return false;
        };
        let base = [
            "key",
            "type",
            "title",
            "description",
            "required",
            "hidden",
            "when",
        ];
        if !optional_string(object, "title")
            || !optional_string(object, "description")
            || !optional_bool(object, "required")
            || !optional_bool(object, "hidden")
        {
            return false;
        }
        let valid = match kind {
            "external" => {
                keys(object, &["key", "type", "url", "title", "description"])
                    && object.get("url").is_some_and(Value::is_string)
            }
            "string" => {
                let mut allowed = base.to_vec();
                allowed.extend([
                    "format",
                    "minLength",
                    "maxLength",
                    "pattern",
                    "placeholder",
                    "default",
                    "options",
                    "custom",
                ]);
                keys(object, &allowed)
                    && optional_string(object, "pattern")
                    && optional_string(object, "placeholder")
                    && optional_string(object, "default")
                    && optional_bool(object, "custom")
                    && optional_uint(object, "minLength")
                    && optional_uint(object, "maxLength")
                    && object.get("format").is_none_or(|value| {
                        matches!(value.as_str(), Some("email" | "uri" | "date" | "date-time"))
                    })
                    && object.get("options").is_none_or(options)
                    && object
                        .get("pattern")
                        .is_none_or(|value| regex::Regex::new(value.as_str().unwrap()).is_ok())
            }
            "number" | "integer" => {
                let mut allowed = base.to_vec();
                allowed.extend(["minimum", "maximum", "default"]);
                keys(object, &allowed)
                    && optional_number(object, "minimum")
                    && optional_number(object, "maximum")
                    && optional_number(object, "default")
            }
            "boolean" => {
                let mut allowed = base.to_vec();
                allowed.push("default");
                keys(object, &allowed) && optional_bool(object, "default")
            }
            "multiselect" => {
                let mut allowed = base.to_vec();
                allowed.extend(["options", "minItems", "maxItems", "custom", "default"]);
                keys(object, &allowed)
                    && object.get("options").is_some_and(options)
                    && optional_uint(object, "minItems")
                    && optional_uint(object, "maxItems")
                    && optional_bool(object, "custom")
                    && object.get("default").is_none_or(|value| {
                        value
                            .as_array()
                            .is_some_and(|items| items.iter().all(Value::is_string))
                    })
            }
            _ => false,
        };
        if !valid {
            return false;
        }
        if kind == "external" {
            continue;
        }
        if let Some(conditions) = object.get("when") {
            let Some(conditions) = conditions.as_array() else {
                return false;
            };
            for condition in conditions {
                let Some(when) = condition.as_object() else {
                    return false;
                };
                if !keys(when, &["key", "op", "value"]) || when.len() != 3 {
                    return false;
                }
                let Some(target_key) = when.get("key").and_then(Value::as_str) else {
                    return false;
                };
                let Some(target) = earlier.get(target_key) else {
                    return false;
                };
                if !matches!(when.get("op").and_then(Value::as_str), Some("eq" | "neq"))
                    || !condition_type(target, condition)
                {
                    return false;
                }
            }
        }
        earlier.insert(key.to_owned(), field);
    }
    true
}

fn active(field: &Value, answer: &Map<String, Value>) -> bool {
    field["when"].as_array().is_none_or(|conditions| {
        conditions.iter().all(|condition| {
            let key = condition["key"].as_str().expect("validated when key");
            let Some(value) = answer.get(key) else {
                return false;
            };
            let target = &condition["value"];
            let hit = value
                .as_array()
                .map_or(value == target, |values| values.contains(target));
            if condition["op"] == "eq" {
                hit
            } else {
                !hit
            }
        })
    })
}
fn valid_date(value: &str) -> bool {
    chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d").is_ok() && value.len() == 10
}
fn valid_datetime(value: &str) -> bool {
    chrono::DateTime::parse_from_rfc3339(value).is_ok()
        || chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S").is_ok()
}
fn valid_field_answer(field: &Value, value: &Value, unicode_scalar_length: bool) -> bool {
    match field["type"].as_str() {
        Some("external") => value == true,
        Some("string") => {
            let Some(text) = value.as_str() else {
                return false;
            };
            if field["required"] == true && text.is_empty() {
                return false;
            }
            let length = if unicode_scalar_length {
                text.chars().count()
            } else {
                text.encode_utf16().count()
            } as u64;
            if field["minLength"].as_u64().is_some_and(|min| length < min)
                || field["maxLength"].as_u64().is_some_and(|max| length > max)
            {
                return false;
            }
            if field["pattern"].as_str().is_some_and(|pattern| {
                !regex::Regex::new(pattern)
                    .expect("validated pattern")
                    .is_match(text)
            }) {
                return false;
            }
            let format_ok = match field["format"].as_str() {
                Some("email") => {
                    let mut parts = text.split('@');
                    matches!((parts.next(),parts.next(),parts.next()),(Some(a),Some(b),None) if !a.chars().any(char::is_whitespace) && !a.is_empty() && b.contains('.') && !b.chars().any(char::is_whitespace))
                }
                Some("uri") => url::Url::parse(text).is_ok(),
                Some("date") => valid_date(text),
                Some("date-time") => valid_datetime(text),
                _ => true,
            };
            format_ok
                && (field["options"].is_null()
                    || field["custom"] == true
                    || option_contains(field, value))
        }
        Some("number" | "integer") => {
            let Some(number) = value.as_f64() else {
                return false;
            };
            if !number.is_finite() || (field["type"] == "integer" && number.fract() != 0.0) {
                return false;
            }
            !field["minimum"].as_f64().is_some_and(|min| number < min)
                && !field["maximum"].as_f64().is_some_and(|max| number > max)
        }
        Some("boolean") => value.is_boolean(),
        Some("multiselect") => {
            let Some(values) = value.as_array() else {
                return false;
            };
            if !values.iter().all(Value::is_string) {
                return false;
            }
            if field["required"] == true && values.is_empty() {
                return false;
            }
            if field["minItems"]
                .as_u64()
                .is_some_and(|min| values.len() < min as usize)
                || field["maxItems"]
                    .as_u64()
                    .is_some_and(|max| values.len() > max as usize)
            {
                return false;
            }
            field["custom"] == true || values.iter().all(|item| option_contains(field, item))
        }
        _ => false,
    }
}

pub(crate) fn valid_answer(fields: &[Value], answer: &Map<String, Value>) -> bool {
    valid_answer_with_length(fields, answer, false)
}

/// MCP requestedSchema uses JSON Schema character counts, not the host form's UTF-16 units.
pub(crate) fn valid_mcp_answer(fields: &[Value], answer: &Map<String, Value>) -> bool {
    valid_answer_with_length(fields, answer, true)
}

fn valid_answer_with_length(
    fields: &[Value],
    answer: &Map<String, Value>,
    unicode_scalar_length: bool,
) -> bool {
    let known = fields
        .iter()
        .filter_map(|field| field["key"].as_str())
        .collect::<HashSet<_>>();
    if answer.keys().any(|key| !known.contains(key.as_str())) {
        return false;
    }
    for field in fields {
        let key = field["key"].as_str().expect("validated field key");
        let Some(value) = answer.get(key) else {
            if field["type"] == "external" || (field["required"] == true && active(field, answer)) {
                return false;
            }
            continue;
        };
        if !active(field, answer) || !valid_field_answer(field, value, unicode_scalar_length) {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_conditional_form_and_answers() {
        let fields = json!([
            {"key":"confirm","type":"boolean","required":true},
            {"key":"reason","type":"string","required":true,"when":[{"key":"confirm","op":"eq","value":false}]}
        ]);
        let fields = fields.as_array().unwrap();
        assert!(valid_fields(fields));
        assert!(valid_answer(
            fields,
            json!({"confirm":true}).as_object().unwrap()
        ));
        assert!(!valid_answer(
            fields,
            json!({"confirm":true,"reason":"x"}).as_object().unwrap()
        ));
        assert!(!valid_answer(
            fields,
            json!({"confirm":false}).as_object().unwrap()
        ));
        assert!(valid_answer(
            fields,
            json!({"confirm":false,"reason":"x"}).as_object().unwrap()
        ));
    }
}
