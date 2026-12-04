//! Request and attempt record key/change builders, `usage-statistics@0.4.0` projection,
//! and independent `maxSessionTokens` confirmed lower-bound calculation.

use std::collections::{BTreeMap, HashMap};

use serde_json::{Map, Value, json};

use crate::errors::{Error, Result};

use super::summary::{
    AttemptMeta, AttemptUsageMeta, MAX_SAFE_INTEGER, REQUEST_PREFIX, RequestMeta,
    parse_attempt_key_parts,
};

pub(crate) fn request_key(request_ref: &str) -> String {
    format!("{REQUEST_PREFIX}{request_ref}")
}

pub(crate) fn request_change(record: Value) -> Value {
    let r = record["requestRef"].as_str().unwrap_or_default().to_owned();
    json!({"id": request_key(&r), "value": record})
}

pub(crate) fn attempt_key(request_ref: &str, number: u64) -> String {
    format!("attempt:{request_ref}:{number}")
}

pub(crate) fn attempt_change(record: Value) -> Value {
    let r = record["requestRef"].as_str().unwrap_or_default().to_owned();
    let n = record["number"].as_u64().unwrap_or(1);
    json!({"id": attempt_key(&r, n), "value": record})
}

/// Scope filter for `usage-statistics@0.4.0` queries (`Session::usage_query` / `SessionInspector::usage_query`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UsageQuery {
    pub conversation_id: Option<String>,
    pub turn_id: Option<String>,
    pub purpose: Option<String>,
}

impl UsageQuery {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_conversation_id(mut self, conversation_id: impl Into<String>) -> Self {
        self.conversation_id = Some(conversation_id.into());
        self
    }

    pub fn with_turn_id(mut self, turn_id: impl Into<String>) -> Self {
        self.turn_id = Some(turn_id.into());
        self
    }

    pub fn with_purpose(mut self, purpose: impl Into<String>) -> Self {
        self.purpose = Some(purpose.into());
        self
    }

    pub(crate) fn to_scope_json(&self) -> Value {
        let mut obj = Map::new();
        if let Some(ref cid) = self.conversation_id {
            obj.insert("conversationId".into(), json!(cid));
        }
        if let Some(ref tid) = self.turn_id {
            obj.insert("turnId".into(), json!(tid));
        }
        if let Some(ref p) = self.purpose {
            obj.insert("purpose".into(), json!(p));
        }
        Value::Object(obj)
    }
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

fn overflow() -> Error {
    Error::new("usage-overflow", 503)
}

fn is_suffixed_attempt_key(key: &str) -> bool {
    parse_attempt_key_parts(key).is_some_and(|(_, num)| num.is_some())
}

fn attempts_conflict(a: &AttemptMeta, b: &AttemptMeta) -> bool {
    if !a.digest.is_empty() && !b.digest.is_empty() {
        return a.digest != b.digest;
    }
    a.status != b.status
        || a.usage != b.usage
        || a.final_fields != b.final_fields
        || a.model != b.model
        || a.purpose != b.purpose
        || a.conversation_id != b.conversation_id
        || a.turn_id != b.turn_id
}

/// Resolve unique authoritative attempt forms grouped by `(requestRef, number)`.
///
/// - Rejects any malformed attempt, invalid status, or `finalFields` referencing an absent usage field
///   with `503 corrupt-session`.
/// - When both legacy (`attempt:<ref>`) and suffixed (`attempt:<ref>:<num>`) forms exist for the same
///   `(requestRef, number)`, the suffixed form wins; if two non-pending forms disagree, returns
///   `503 corrupt-session`.
pub(crate) fn unique_attempt_forms<'a>(
    attempts: impl IntoIterator<Item = &'a AttemptMeta>,
) -> Result<Vec<&'a AttemptMeta>> {
    let mut groups: BTreeMap<(&'a str, u64), Vec<&'a AttemptMeta>> = BTreeMap::new();
    for att in attempts {
        if att.malformed
            || att.number < 1
            || att.request_ref.is_empty()
            || !matches!(
                att.status.as_str(),
                "pending" | "succeeded" | "failed" | "cancelled"
            )
        {
            return Err(corrupt());
        }
        for val_opt in [
            att.usage.input,
            att.usage.output,
            att.usage.cache_read,
            att.usage.cache_write,
            att.usage.reasoning,
        ] {
            if let Some(v) = val_opt
                && v > MAX_SAFE_INTEGER
            {
                return Err(corrupt());
            }
        }
        for field in &att.final_fields {
            if att.usage.get(field).is_none() {
                return Err(corrupt());
            }
        }
        groups
            .entry((att.request_ref.as_str(), att.number))
            .or_default()
            .push(att);
    }

    let mut out = Vec::with_capacity(groups.len());
    for group in groups.into_values() {
        let chosen = group
            .iter()
            .copied()
            .find(|a| is_suffixed_attempt_key(&a.key))
            .unwrap_or(group[0]);
        for &other in &group {
            if std::ptr::eq(other, chosen) {
                continue;
            }
            if chosen.status == "pending" || other.status == "pending" {
                continue;
            }
            if attempts_conflict(chosen, other) {
                return Err(corrupt());
            }
        }
        out.push(chosen);
    }
    Ok(out)
}

struct UsageRow<'a> {
    conversation_id: Option<&'a str>,
    turn_id: Option<&'a str>,
    model: &'a str,
    purpose: &'a str,
    usage: &'a AttemptUsageMeta,
    final_fields: &'a [String],
}

impl UsageRow<'_> {
    fn is_final(&self, field: &str) -> bool {
        self.final_fields.iter().any(|f| f == field)
    }
}

fn extract_usage_rows<'a>(
    attempts: impl IntoIterator<Item = &'a AttemptMeta>,
    requests: &'a HashMap<String, RequestMeta>,
) -> Result<Vec<UsageRow<'a>>> {
    let unique = unique_attempt_forms(attempts)?;
    let mut rows = Vec::with_capacity(unique.len());
    for att in unique {
        let req = requests.get(&request_key(&att.request_ref));
        let model = att
            .model
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| req.and_then(|r| r.model.as_deref()).filter(|s| !s.is_empty()))
            .ok_or_else(corrupt)?;
        let purpose = att
            .purpose
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| {
                req.and_then(|r| r.purpose.as_deref())
                    .filter(|s| !s.is_empty())
            })
            .ok_or_else(corrupt)?;
        let conversation_id = att
            .conversation_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| {
                req.and_then(|r| r.conversation_id.as_deref())
                    .filter(|s| !s.is_empty())
            });
        let turn_id = att
            .turn_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| {
                req.and_then(|r| r.turn_id.as_deref())
                    .filter(|s| !s.is_empty())
            });
        rows.push(UsageRow {
            conversation_id,
            turn_id,
            model,
            purpose,
            usage: &att.usage,
            final_fields: &att.final_fields,
        });
    }
    Ok(rows)
}

fn checked_add_u64(values: impl IntoIterator<Item = u64>) -> Result<u64> {
    let mut sum: u128 = 0;
    for v in values {
        sum += v as u128;
        if sum > MAX_SAFE_INTEGER as u128 {
            return Err(overflow());
        }
    }
    Ok(sum as u64)
}

fn checked_add_signed_nonneg(values: impl IntoIterator<Item = i128>) -> Result<u64> {
    let mut sum: i128 = 0;
    for v in values {
        sum = sum.checked_add(v).ok_or_else(overflow)?;
    }
    if sum < 0 || sum > MAX_SAFE_INTEGER as i128 {
        return Err(overflow());
    }
    Ok(sum as u64)
}

struct MetricSummary {
    observed: Option<u64>,
    reported_attempts: u64,
    final_attempts: u64,
}

impl MetricSummary {
    fn to_json(&self) -> Value {
        json!({
            "observed": self.observed,
            "reportedAttempts": self.reported_attempts,
            "finalAttempts": self.final_attempts,
        })
    }
}

fn metric_of(rows: &[&UsageRow<'_>], field: &str) -> Result<MetricSummary> {
    let mut reported: Vec<u64> = Vec::new();
    let mut final_attempts: u64 = 0;
    for row in rows {
        if let Some(v) = row.usage.get(field) {
            reported.push(v);
        }
        if row.is_final(field) {
            final_attempts += 1;
        }
    }
    let observed = if !reported.is_empty() || rows.is_empty() {
        Some(checked_add_u64(reported.iter().copied())?)
    } else {
        None
    };
    Ok(MetricSummary {
        observed,
        reported_attempts: reported.len() as u64,
        final_attempts,
    })
}

fn aggregate_rows(rows: &[&UsageRow<'_>]) -> Result<Value> {
    let attempts = rows.len() as u64;
    let incomplete_attempts = rows
        .iter()
        .filter(|r| !(r.is_final("input") && r.is_final("output")))
        .count() as u64;

    let input = metric_of(rows, "input")?;
    let output = metric_of(rows, "output")?;
    let cache_read = metric_of(rows, "cacheRead")?;
    let cache_write = metric_of(rows, "cacheWrite")?;
    let reasoning = metric_of(rows, "reasoning")?;

    let total: Option<u64> = if incomplete_attempts == 0 {
        Some(checked_add_u64([
            input.observed.unwrap_or(0),
            output.observed.unwrap_or(0),
        ])?)
    } else {
        None
    };

    let eligible: Vec<&UsageRow<'_>> = rows
        .iter()
        .copied()
        .filter(|r| r.is_final("input") && r.is_final("cacheRead"))
        .collect();
    let eligible_attempts = eligible.len() as u64;
    let eligible_input_tokens =
        checked_add_u64(eligible.iter().map(|r| r.usage.input.unwrap_or(0)))?;
    let hit_tokens = checked_add_u64(eligible.iter().map(|r| r.usage.cache_read.unwrap_or(0)))?;

    let every_input = input.final_attempts == attempts;
    let every_read = cache_read.final_attempts == attempts;

    let hit_rate: Option<f64> = if eligible_input_tokens == 0 {
        None
    } else {
        Some(hit_tokens as f64 / eligible_input_tokens as f64)
    };
    let attempt_coverage: Option<f64> = if attempts == 0 {
        None
    } else {
        Some(eligible_attempts as f64 / attempts as f64)
    };
    let input_coverage: Option<f64> = if every_input
        && let Some(in_obs) = input.observed
        && in_obs > 0
    {
        Some(eligible_input_tokens as f64 / in_obs as f64)
    } else {
        None
    };
    let non_read_input_tokens: Option<u64> = if every_input && every_read {
        Some(checked_add_signed_nonneg(rows.iter().map(|r| {
            (r.usage.input.unwrap_or(0) as i128) - (r.usage.cache_read.unwrap_or(0) as i128)
        }))?)
    } else {
        None
    };

    Ok(json!({
        "attempts": attempts,
        "incompleteAttempts": incomplete_attempts,
        "tokens": {
            "input": input.to_json(),
            "output": output.to_json(),
            "cacheRead": cache_read.to_json(),
            "cacheWrite": cache_write.to_json(),
            "reasoning": reasoning.to_json(),
            "total": total,
        },
        "cache": {
            "eligibleAttempts": eligible_attempts,
            "eligibleInputTokens": eligible_input_tokens,
            "hitTokens": hit_tokens,
            "hitRate": hit_rate,
            "attemptCoverage": attempt_coverage,
            "inputCoverage": input_coverage,
            "nonReadInputTokens": non_read_input_tokens,
        }
    }))
}

/// Zero-pread `usage-statistics@0.4.0` projection over all physical attempts.
pub(crate) fn project_usage_from_attempts<'a>(
    attempts: impl IntoIterator<Item = &'a AttemptMeta>,
    requests: &'a HashMap<String, RequestMeta>,
    query: &UsageQuery,
    commit_seq: u64,
) -> Result<Value> {
    let all_rows = extract_usage_rows(attempts, requests)?;
    let filtered: Vec<&UsageRow<'_>> = all_rows
        .iter()
        .filter(|row| {
            if let Some(ref cid) = query.conversation_id
                && row.conversation_id != Some(cid.as_str())
            {
                return false;
            }
            if let Some(ref tid) = query.turn_id
                && row.turn_id != Some(tid.as_str())
            {
                return false;
            }
            if let Some(ref p) = query.purpose
                && row.purpose != p.as_str()
            {
                return false;
            }
            true
        })
        .collect();

    let mut by_model_map: BTreeMap<&str, Vec<&UsageRow<'_>>> = BTreeMap::new();
    let mut by_purpose_map: BTreeMap<&str, Vec<&UsageRow<'_>>> = BTreeMap::new();
    let mut by_conv_map: BTreeMap<&str, Vec<&UsageRow<'_>>> = BTreeMap::new();
    for &row in &filtered {
        by_model_map.entry(row.model).or_default().push(row);
        by_purpose_map.entry(row.purpose).or_default().push(row);
        if let Some(cid) = row.conversation_id {
            by_conv_map.entry(cid).or_default().push(row);
        }
    }

    let totals = aggregate_rows(&filtered)?;
    let mut by_model = Vec::with_capacity(by_model_map.len());
    for (model, group) in by_model_map {
        by_model.push(json!({"model": model, "usage": aggregate_rows(&group)?}));
    }
    let mut by_purpose = Vec::with_capacity(by_purpose_map.len());
    for (purpose, group) in by_purpose_map {
        by_purpose.push(json!({"purpose": purpose, "usage": aggregate_rows(&group)?}));
    }
    let mut by_conversation = Vec::with_capacity(by_conv_map.len());
    for (cid, group) in by_conv_map {
        by_conversation.push(json!({"conversationId": cid, "usage": aggregate_rows(&group)?}));
    }

    Ok(json!({
        "scope": query.to_scope_json(),
        "snapshot": {"commitSeq": commit_seq},
        "totals": totals,
        "byModel": by_model,
        "byPurpose": by_purpose,
        "byConversation": by_conversation,
    }))
}

/// Independent `maxSessionTokens` confirmed lower-bound accounting across all physical attempts.
///
/// Sums ONLY `finalFields`-confirmed `input` and `output` tokens (never reads `totals.tokens.total`,
/// never counts unconfirmed streaming snapshots). Returns `503 corrupt-session` on malformed/conflicting
/// attempts and `503 usage-overflow` if the sum exceeds `MAX_SAFE_INTEGER`.
pub(crate) fn confirmed_session_tokens_lower_bound<'a>(
    attempts: impl IntoIterator<Item = &'a AttemptMeta>,
    requests: &'a HashMap<String, RequestMeta>,
) -> Result<u64> {
    let rows = extract_usage_rows(attempts, requests)?;
    let mut sum: u128 = 0;
    for row in &rows {
        if row.is_final("input") {
            sum += row.usage.input.unwrap_or(0) as u128;
            if sum > MAX_SAFE_INTEGER as u128 {
                return Err(overflow());
            }
        }
        if row.is_final("output") {
            sum += row.usage.output.unwrap_or(0) as u128;
            if sum > MAX_SAFE_INTEGER as u128 {
                return Err(overflow());
            }
        }
    }
    Ok(sum as u64)
}
