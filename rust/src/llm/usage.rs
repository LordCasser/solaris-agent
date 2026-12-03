//! Tolerant 5-field usage normalization and accumulation across all 3 wire protocols (Layer 2).
//!
//! Zero `unsafe`. Missing or `null` subfields are treated as absent (never failing or erasing
//! previously confirmed counts). Finite non-negative whole numbers in `0..=2^53 - 1` (including
//! whole floats like `12.0`) are accepted; invalid types, negatives, fractionals, non-finite
//! numbers, and values `> 2^53 - 1` are rejected as non-retryable `invalid-usage`.

use serde_json::{Map, Value, json};

use crate::errors::{Error, Result};

/// Maximum IEEE-754 exact safe integer (`2^53 - 1`).
pub(crate) const MAX_SAFE_INT: u64 = 9_007_199_254_740_991;

/// Canonical 5-field usage key order.
pub(crate) const USAGE_FIELD_ORDER: [&str; 5] = [
    "input",
    "output",
    "cacheRead",
    "cacheWrite",
    "reasoning",
];

/// Parse a JSON number as a safe non-negative integer `0..=2^53 - 1`.
///
/// Checks `as_u64()` with early return BEFORE `as_f64()` so `2^53 + 1` is never rounded
/// into float precision ambiguity. Accepts finite non-negative whole floats (e.g. `0.0`, `12.0`).
/// Rejects booleans, strings, negatives, NaN/Infinity, fractionals, and values `> MAX_SAFE_INT`.
pub(crate) fn safe_non_negative_int(value: &Value) -> Option<u64> {
    if let Some(u) = value.as_u64() {
        return (u <= MAX_SAFE_INT).then_some(u);
    }
    if value.is_i64() {
        return None;
    }
    value
        .as_f64()
        .filter(|n| n.is_finite() && *n >= 0.0 && n.fract() == 0.0 && *n <= MAX_SAFE_INT as f64)
        .map(|n| n as u64)
}

/// Parse an optional/nullable usage count field.
///
/// `None` and `Some(Value::Null)` return `Ok(None)`; invalid non-null values fail with
/// non-retryable `invalid-usage`.
pub(crate) fn optional_safe_count(value: Option<&Value>) -> Result<Option<u64>> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(v) => safe_non_negative_int(v)
            .map(Some)
            .ok_or_else(|| Error::model("invalid-usage", false)),
    }
}

fn first_optional_count(candidates: &[Option<&Value>]) -> Result<Option<u64>> {
    for &cand in candidates {
        if let Some(n) = optional_safe_count(cand)? {
            return Ok(Some(n));
        }
    }
    Ok(None)
}

/// Cumulative usage tally that merges non-empty usage frames without ever letting later
/// missing/null fields erase previously confirmed counts.
#[derive(Clone, Debug, Default)]
pub(crate) struct UsageTally {
    usage: Map<String, Value>,
    final_fields: Vec<&'static str>,
}

impl UsageTally {
    /// Fold a normalized usage map into the tally.
    ///
    /// Returns `None` when `incoming` is empty (no `usage` event should be emitted).
    pub(crate) fn fold(&mut self, incoming: &Map<String, Value>, confirming: bool) -> Option<Value> {
        if incoming.is_empty() {
            return None;
        }
        let mut event_final_fields: Vec<&'static str> = Vec::new();
        for &field in &USAGE_FIELD_ORDER {
            if let Some(val) = incoming.get(field) {
                self.usage.insert(field.to_owned(), val.clone());
                if confirming {
                    event_final_fields.push(field);
                    if !self.final_fields.contains(&field) {
                        self.final_fields.push(field);
                    }
                }
            }
        }
        if self.usage.is_empty() {
            return None;
        }
        let final_json: Vec<Value> = if confirming {
            event_final_fields.into_iter().map(|f| json!(f)).collect()
        } else {
            Vec::new()
        };
        Some(json!({
            "type": "usage",
            "usage": Value::Object(self.usage.clone()),
            "finalFields": final_json,
        }))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.usage.is_empty()
    }

    pub(crate) fn usage_value(&self) -> Value {
        Value::Object(self.usage.clone())
    }

    pub(crate) fn final_fields_value(&self) -> Value {
        Value::Array(self.final_fields.iter().map(|f| json!(f)).collect())
    }
}

/// Normalize Chat Completions frame usage (`raw.usage`, falling back to `raw.x_groq.usage`).
///
/// Supports DeepSeek/Anthropic cache aliases, ignores non-object `*_details` and unknown fields,
/// and returns `Ok(None)` when absent, `null`, or containing no non-null recognized counts.
pub(crate) fn normalize_chat_usage(
    raw_frame: &Map<String, Value>,
) -> Result<Option<Map<String, Value>>> {
    let selected = match raw_frame.get("usage") {
        Some(v) if !v.is_null() => Some(v),
        _ => raw_frame
            .get("x_groq")
            .and_then(Value::as_object)
            .and_then(|g| g.get("usage"))
            .filter(|v| !v.is_null()),
    };
    let Some(raw_usage) = selected else {
        return Ok(None);
    };
    let Some(obj) = raw_usage.as_object() else {
        return Err(Error::model("invalid-usage", false));
    };

    let prompt_details = obj.get("prompt_tokens_details").and_then(Value::as_object);
    let completion_details = obj
        .get("completion_tokens_details")
        .and_then(Value::as_object);

    let input = optional_safe_count(obj.get("prompt_tokens"))?;
    let output = optional_safe_count(obj.get("completion_tokens"))?;
    let cache_read = first_optional_count(&[
        prompt_details.and_then(|d| d.get("cached_tokens")),
        obj.get("prompt_cache_hit_tokens"),
        obj.get("cache_read_input_tokens"),
    ])?;
    let cache_write = first_optional_count(&[
        prompt_details.and_then(|d| d.get("cache_write_tokens")),
        prompt_details.and_then(|d| d.get("cache_creation_tokens")),
        obj.get("cache_creation_input_tokens"),
    ])?;
    let reasoning =
        optional_safe_count(completion_details.and_then(|d| d.get("reasoning_tokens")))?;

    let mut out = Map::new();
    if let Some(v) = input {
        out.insert("input".to_owned(), json!(v));
    }
    if let Some(v) = output {
        out.insert("output".to_owned(), json!(v));
    }
    if let Some(v) = cache_read {
        out.insert("cacheRead".to_owned(), json!(v));
    }
    if let Some(v) = cache_write {
        out.insert("cacheWrite".to_owned(), json!(v));
    }
    if let Some(v) = reasoning {
        out.insert("reasoning".to_owned(), json!(v));
    }
    if out.is_empty() {
        Ok(None)
    } else {
        Ok(Some(out))
    }
}

/// Normalize OpenAI Responses `response.usage` (preserving `cacheWrite` aliases and ignoring
/// non-object `*_details` and unknown fields).
pub(crate) fn normalize_responses_usage(
    raw_usage: Option<&Value>,
) -> Result<Option<Map<String, Value>>> {
    let Some(raw) = raw_usage.filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let Some(obj) = raw.as_object() else {
        return Err(Error::model("invalid-usage", false));
    };

    let in_details = obj.get("input_tokens_details").and_then(Value::as_object);
    let out_details = obj.get("output_tokens_details").and_then(Value::as_object);

    let input = optional_safe_count(obj.get("input_tokens"))?;
    let output = optional_safe_count(obj.get("output_tokens"))?;
    let cache_read = optional_safe_count(in_details.and_then(|d| d.get("cached_tokens")))?;
    let cache_write = first_optional_count(&[
        in_details.and_then(|d| d.get("cache_write_tokens")),
        in_details.and_then(|d| d.get("cache_creation_tokens")),
    ])?;
    let reasoning = optional_safe_count(out_details.and_then(|d| d.get("reasoning_tokens")))?;

    let mut out = Map::new();
    if let Some(v) = input {
        out.insert("input".to_owned(), json!(v));
    }
    if let Some(v) = output {
        out.insert("output".to_owned(), json!(v));
    }
    if let Some(v) = cache_read {
        out.insert("cacheRead".to_owned(), json!(v));
    }
    if let Some(v) = cache_write {
        out.insert("cacheWrite".to_owned(), json!(v));
    }
    if let Some(v) = reasoning {
        out.insert("reasoning".to_owned(), json!(v));
    }
    if out.is_empty() {
        Ok(None)
    } else {
        Ok(Some(out))
    }
}

/// Presence-monotonic Anthropic usage accumulator.
///
/// Updates each dimension whenever a newer non-null value arrives (never taking `max()`,
/// never letting missing/`null` fields erase earlier values), maps
/// `output_tokens_details.thinking_tokens` to `reasoning`, and rejects `total_input > MAX_SAFE_INT`
/// with non-retryable `invalid-usage` instead of silently clamping.
#[derive(Clone, Debug, Default)]
pub(crate) struct AnthropicUsageAccumulator {
    raw_input: Option<u64>,
    output: Option<u64>,
    cache_read: Option<u64>,
    cache_write: Option<u64>,
    reasoning: Option<u64>,
}

impl AnthropicUsageAccumulator {
    /// Ingest one non-null usage object from `message_start` or `message_delta`.
    ///
    /// Returns `Ok(true)` if at least one recognized non-null count was present in `raw`.
    pub(crate) fn ingest(&mut self, raw: &Value) -> Result<bool> {
        let Some(obj) = raw.as_object() else {
            return Err(Error::model("invalid-usage", false));
        };
        let raw_input = optional_safe_count(obj.get("input_tokens"))?;
        let output = optional_safe_count(obj.get("output_tokens"))?;
        let cache_read = optional_safe_count(obj.get("cache_read_input_tokens"))?;
        let cache_write = optional_safe_count(obj.get("cache_creation_input_tokens"))?;
        let out_details = obj.get("output_tokens_details").and_then(Value::as_object);
        let reasoning =
            optional_safe_count(out_details.and_then(|d| d.get("thinking_tokens")))?;

        let next_raw_input = raw_input.or(self.raw_input);
        let next_cache_read = cache_read.or(self.cache_read);
        let next_cache_write = cache_write.or(self.cache_write);
        if next_raw_input.is_some() || next_cache_read.is_some() || next_cache_write.is_some() {
            let _total = checked_total_input(next_raw_input, next_cache_read, next_cache_write)?;
        }

        self.raw_input = next_raw_input;
        self.output = output.or(self.output);
        self.cache_read = next_cache_read;
        self.cache_write = next_cache_write;
        self.reasoning = reasoning.or(self.reasoning);

        Ok(raw_input.is_some()
            || output.is_some()
            || cache_read.is_some()
            || cache_write.is_some()
            || reasoning.is_some())
    }

    pub(crate) fn to_normalized(&self) -> Result<(Value, Vec<Value>)> {
        let mut u = Map::new();
        let mut fields = Vec::new();
        if self.raw_input.is_some() || self.cache_read.is_some() || self.cache_write.is_some() {
            let total_in =
                checked_total_input(self.raw_input, self.cache_read, self.cache_write)?;
            u.insert("input".to_owned(), json!(total_in));
            fields.push(json!("input"));
        }
        if let Some(out) = self.output {
            u.insert("output".to_owned(), json!(out));
            fields.push(json!("output"));
        }
        if let Some(cr) = self.cache_read {
            u.insert("cacheRead".to_owned(), json!(cr));
            fields.push(json!("cacheRead"));
        }
        if let Some(cw) = self.cache_write {
            u.insert("cacheWrite".to_owned(), json!(cw));
            fields.push(json!("cacheWrite"));
        }
        if let Some(r) = self.reasoning {
            u.insert("reasoning".to_owned(), json!(r));
            fields.push(json!("reasoning"));
        }
        Ok((Value::Object(u), fields))
    }
}

fn checked_total_input(
    raw_input: Option<u64>,
    cache_read: Option<u64>,
    cache_write: Option<u64>,
) -> Result<u64> {
    raw_input
        .unwrap_or(0)
        .checked_add(cache_read.unwrap_or(0))
        .and_then(|v| v.checked_add(cache_write.unwrap_or(0)))
        .filter(|&v| v <= MAX_SAFE_INT)
        .ok_or_else(|| Error::model("invalid-usage", false))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        AnthropicUsageAccumulator, MAX_SAFE_INT, UsageTally, normalize_chat_usage,
        normalize_responses_usage, optional_safe_count,
    };

    #[test]
    fn optional_safe_count_accepts_null_and_whole_floats_and_rejects_overflow_precision() {
        assert_eq!(optional_safe_count(None).unwrap(), None);
        assert_eq!(optional_safe_count(Some(&json!(null))).unwrap(), None);
        assert_eq!(optional_safe_count(Some(&json!(0))).unwrap(), Some(0));
        assert_eq!(optional_safe_count(Some(&json!(0.0))).unwrap(), Some(0));
        assert_eq!(optional_safe_count(Some(&json!(12.0))).unwrap(), Some(12));
        assert_eq!(
            optional_safe_count(Some(&json!(MAX_SAFE_INT))).unwrap(),
            Some(MAX_SAFE_INT)
        );

        for bad in [
            json!(MAX_SAFE_INT + 1),
            json!(MAX_SAFE_INT + 2), // 2^53 + 1: must NOT round down via f64!
            json!(-1),
            json!(-1.0),
            json!(12.5),
            json!(true),
            json!(false),
            json!("12"),
            json!({}),
            json!([]),
        ] {
            let err = optional_safe_count(Some(&bad)).unwrap_err();
            assert_eq!(err.code, "invalid-usage", "bad={bad}");
            assert!(!err.retryable);
        }
    }

    #[test]
    fn chat_and_responses_usage_handle_aliases_nulls_non_object_details_and_tally() {
        let groq_frame = json!({
            "usage": null,
            "x_groq": {
                "usage": {
                    "prompt_tokens": 100.0,
                    "completion_tokens": null,
                    "prompt_tokens_details": "ignored",
                    "prompt_cache_hit_tokens": 40,
                    "cache_creation_input_tokens": 10,
                    "completion_tokens_details": {"reasoning_tokens": 5}
                }
            }
        });
        let norm1 = normalize_chat_usage(groq_frame.as_object().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(
            norm1,
            *json!({"input": 100, "cacheRead": 40, "cacheWrite": 10, "reasoning": 5})
                .as_object()
                .unwrap()
        );

        let mut tally = UsageTally::default();
        let ev1 = tally.fold(&norm1, false).unwrap();
        assert_eq!(ev1["finalFields"], json!([]));

        let frame2 = json!({
            "usage": {
                "prompt_tokens": null,
                "completion_tokens": 25
            }
        });
        let norm2 = normalize_chat_usage(frame2.as_object().unwrap())
            .unwrap()
            .unwrap();
        let ev2 = tally.fold(&norm2, true).unwrap();
        assert_eq!(ev2["usage"]["input"], json!(100));
        assert_eq!(ev2["usage"]["output"], json!(25));
        assert_eq!(ev2["finalFields"], json!(["output"]));

        // Empty/all-null usage returns Ok(None)
        let empty_frame = json!({"usage": {"prompt_tokens": null, "extra": 1}});
        assert_eq!(
            normalize_chat_usage(empty_frame.as_object().unwrap()).unwrap(),
            None
        );

        // Responses usage preserves cacheWrite aliases & nullable subfields
        let resp_u = json!({
            "input_tokens": 50,
            "output_tokens": 12.0,
            "input_tokens_details": {"cached_tokens": null, "cache_creation_tokens": 7},
            "output_tokens_details": "not-an-object"
        });
        let resp_norm = normalize_responses_usage(Some(&resp_u)).unwrap().unwrap();
        assert_eq!(
            resp_norm,
            *json!({"input": 50, "output": 12, "cacheWrite": 7})
                .as_object()
                .unwrap()
        );
    }

    #[test]
    fn anthropic_usage_accumulator_rejects_total_input_overflow_and_tracks_thinking_tokens() {
        let mut acc = AnthropicUsageAccumulator::default();
        assert!(
            acc.ingest(&json!({
                "input_tokens": 100,
                "cache_read_input_tokens": 900,
                "cache_creation_input_tokens": 50,
                "output_tokens": 10,
                "output_tokens_details": {"thinking_tokens": 4}
            }))
            .unwrap()
        );
        // Null updates must NOT overwrite existing counts; smaller non-null replaces (no max()).
        assert!(
            acc.ingest(&json!({
                "input_tokens": null,
                "output_tokens": 40
            }))
            .unwrap()
        );
        let (u, fields) = acc.to_normalized().unwrap();
        assert_eq!(
            u,
            json!({
                "input": 1050,
                "output": 40,
                "cacheRead": 900,
                "cacheWrite": 50,
                "reasoning": 4
            })
        );
        assert_eq!(
            fields,
            vec![
                json!("input"),
                json!("output"),
                json!("cacheRead"),
                json!("cacheWrite"),
                json!("reasoning")
            ]
        );

        // Overflow past MAX_SAFE_INT -> invalid-usage (never silently saturating_add!)
        let mut overflow = AnthropicUsageAccumulator::default();
        let err = overflow
            .ingest(&json!({
                "input_tokens": MAX_SAFE_INT,
                "cache_read_input_tokens": 1
            }))
            .unwrap_err();
        assert_eq!(err.code, "invalid-usage");
        assert!(!err.retryable);
    }
}
