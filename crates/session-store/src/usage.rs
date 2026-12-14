//! Provider-reported usage aggregated from durable assistant records.

use crate::{Result, SessionStore};
use rusqlite::Connection;
use serde_json::Value;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SessionUsage {
    pub cost: f64,
    pub input: u64,
    pub output: u64,
    pub reasoning: u64,
    pub cache_read: u64,
    pub cache_write: u64,
}

impl SessionUsage {
    /// Usage recorded on one settled assistant step.
    pub fn from_assistant_body(body: &Value) -> Option<Self> {
        assistant_usage(body)
    }

    fn add(self, other: Self) -> Option<Self> {
        let cost = self.cost + other.cost;
        if !cost.is_finite() || cost < 0.0 {
            return None;
        }
        Some(Self {
            cost,
            input: self.input.checked_add(other.input)?,
            output: self.output.checked_add(other.output)?,
            reasoning: self.reasoning.checked_add(other.reasoning)?,
            cache_read: self.cache_read.checked_add(other.cache_read)?,
            cache_write: self.cache_write.checked_add(other.cache_write)?,
        })
    }
}

fn non_negative_cost(body: &Value) -> Option<f64> {
    let value = body.get("cost")?.as_f64()?;
    (value.is_finite() && value >= 0.0).then_some(value)
}

fn optional_bucket(usage: &Value, key: &str) -> Option<u64> {
    match usage.get(key) {
        None | Some(Value::Null) => Some(0),
        Some(value) => value.as_u64(),
    }
}

pub(crate) fn assistant_usage(body: &Value) -> Option<SessionUsage> {
    // An interrupted streaming step has no provider usage report. Its visible
    // partial output is durable, but it contributes nothing to the subtotal
    // of *reported* usage; never manufacture a billable count for it.
    if body["finish_reason"] == "interrupted" && body["usage"].is_null() {
        return Some(SessionUsage::default());
    }
    // A core compaction: trimming makes no model request; a summary records
    // its conversation-model usage, or that a host service billed it.
    if crate::compaction::is_trim_marker(body) {
        return Some(SessionUsage::default());
    }
    if body.get("checkpoint").is_some() {
        let usage = body.get("usage")?;
        return match usage["source"].as_str()? {
            "host" if usage.as_object()?.len() == 1 => Some(SessionUsage::default()),
            "conversation" if usage.as_object()?.len() == 2 => {
                provider_usage(&usage["tokens"], 0.0)
            }
            _ => None,
        };
    }
    if body.pointer("/executor/version").and_then(Value::as_u64) != Some(1) {
        return None;
    }
    provider_usage(body.get("usage")?, non_negative_cost(body)?)
}

/// Provider-reported usage in the protocol `Usage` shape.
fn provider_usage(usage: &Value, cost: f64) -> Option<SessionUsage> {
    let input = usage.get("input_tokens")?.as_u64()?;
    let output = usage.get("output_tokens")?.as_u64()?;
    let reasoning = optional_bucket(usage, "reasoning_tokens")?;
    let cache_read = optional_bucket(usage, "cache_read_input_tokens")?;
    let cache_write = optional_bucket(usage, "cache_write_input_tokens")?;
    let non_cached = match usage.get("non_cached_input_tokens") {
        None | Some(Value::Null) => input.checked_sub(cache_read)?.checked_sub(cache_write)?,
        Some(value) => value.as_u64()?,
    };
    // Protocol `output_tokens` includes reasoning. Old Session.Info keeps
    // visible output and reasoning in separate buckets.
    let visible_output = output.checked_sub(reasoning)?;
    if non_cached
        .checked_add(cache_read)?
        .checked_add(cache_write)?
        != input
    {
        return None;
    }
    Some(SessionUsage {
        cost,
        input: non_cached,
        output: visible_output,
        reasoning,
        cache_read,
        cache_write,
    })
}

pub(crate) fn read(conn: &Connection, session_id: &str) -> Result<Option<SessionUsage>> {
    let mut statement = conn.prepare(
        "SELECT kind,body_json FROM linden_message
          WHERE session_id=?1 AND kind IN ('assistant','compaction') ORDER BY seq",
    )?;
    let mut rows = statement.query([session_id])?;
    let mut total = SessionUsage::default();
    while let Some(row) = rows.next()? {
        let _kind: String = row.get(0)?;
        let body: Value = serde_json::from_str(&row.get::<_, String>(1)?)?;
        let Some(usage) = assistant_usage(&body) else {
            return Ok(None);
        };
        let Some(next) = total.add(usage) else {
            return Ok(None);
        };
        total = next;
    }
    Ok(Some(total))
}

impl SessionStore {
    pub fn session_usage(&self, session_id: &str) -> Result<Option<SessionUsage>> {
        read(&self.conn, session_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn usage_requires_complete_counts_and_non_overlapping_buckets() {
        let good = json!({
            "executor":{"version":1},"cost":0,
            "usage":{
                "input_tokens":10,"output_tokens":7,
                "reasoning_tokens":2,"cache_read_input_tokens":3,
                "cache_write_input_tokens":1,"non_cached_input_tokens":6
            }
        });
        assert_eq!(
            assistant_usage(&good),
            Some(SessionUsage {
                cost: 0.0,
                input: 6,
                output: 5,
                reasoning: 2,
                cache_read: 3,
                cache_write: 1,
            })
        );
        assert!(assistant_usage(&json!({"executor":{"version":1},"cost":0})).is_none());
        assert!(assistant_usage(
            &json!({"executor":{"version":1},"cost":0,"usage":{"input_tokens":1}})
        )
        .is_none());
        assert!(assistant_usage(&json!({"executor":{"version":1},"cost":0,"usage":{"input_tokens":1,"output_tokens":1,"cache_read_input_tokens":2}})).is_none());
        assert!(assistant_usage(&json!({"executor":{"version":1},"cost":0,"usage":{"input_tokens":1,"output_tokens":1,"reasoning_tokens":"0"}})).is_none());
        assert!(assistant_usage(&json!({"executor":{"version":1},"cost":0,"usage":{"input_tokens":1,"output_tokens":1,"non_cached_input_tokens":"1"}})).is_none());
    }

    #[test]
    fn compaction_usage_counts_the_conversation_model_and_not_the_host() {
        let checkpoint = json!({"version":1,"through_seq":2,"source_last_seq":3});
        let conversation = json!({"checkpoint":checkpoint,"usage":{"source":"conversation","tokens":{"input_tokens":40,"output_tokens":9}}});
        assert_eq!(
            assistant_usage(&conversation),
            Some(SessionUsage {
                input: 40,
                output: 9,
                ..SessionUsage::default()
            })
        );
        let host = json!({"checkpoint":checkpoint,"usage":{"source":"host"}});
        assert_eq!(assistant_usage(&host), Some(SessionUsage::default()));
        let trim = json!({"trim":{"version":1,"through_seq":3}});
        assert_eq!(assistant_usage(&trim), Some(SessionUsage::default()));
        // Unreported conversation usage and summaries without a record stay unknown.
        let unreported =
            json!({"checkpoint":checkpoint,"usage":{"source":"conversation","tokens":{}}});
        assert!(assistant_usage(&unreported).is_none());
        assert!(assistant_usage(&json!({"checkpoint":checkpoint})).is_none());
        assert!(assistant_usage(
            &json!({"checkpoint":checkpoint,"usage":{"source":"host","tokens":{}}})
        )
        .is_none());
    }
}
