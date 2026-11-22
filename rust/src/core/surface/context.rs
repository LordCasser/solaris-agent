//! Numeric original request budget only; no payload, attempts, catalog or IO.

use super::request::{owner, request};
use crate::errors::{Error, Result};
use serde_json::{Value, json};
use std::collections::BTreeMap;
const MAX_SAFE: u64 = 9_007_199_254_740_991;

pub(crate) fn context_budget_view(
    records: &BTreeMap<String, Value>,
    commit_seq: u64,
    reference: &str,
) -> Result<Value> {
    if reference.is_empty() {
        return Err(Error::new("invalid-context-scope", 400));
    }
    if !records.contains_key(&format!("request:{reference}")) {
        return Err(Error::new("request-not-found", 404));
    }
    let saved = request(records, reference)?;
    owner(records, reference, saved)?;
    let model = text(saved, "model")?;
    let session = records.get("session").ok_or_else(corrupt)?;
    let session_id = text(session, "sessionId")?;
    let basis = match saved.get("contextBudget") {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.as_object().ok_or_else(corrupt)?),
    };
    let field =
        |key: &str, positive: bool| numeric(basis.and_then(|basis| basis.get(key)), positive);
    let window = field("contextTokens", true)?;
    let estimate = field("estimatedInputTokens", false)?;
    let reserved = field("reservedOutputTokens", true)?;
    // Validate the original output limit even when the basis has a value.
    let original = numeric(saved.get("maxOutputTokens"), true)?;
    if reserved.is_some() && original.is_some() && reserved != original {
        return Err(corrupt());
    }
    let reserved = reserved.or(original);
    let headroom = field("headroomTokens", false)?;
    let remaining = match (window, estimate, reserved, headroom) {
        (Some(w), Some(e), Some(o), Some(h)) => Some(w.saturating_sub(e + o + h)),
        _ => None,
    };
    Ok(
        json!({"sessionId":session_id, "requestRef":reference, "commitSeq":commit_seq, "model":model,
        "contextTokens":window, "estimatedInputTokens":estimate, "reservedOutputTokens":reserved,
        "headroomTokens":headroom, "remainingInputTokens":remaining}),
    )
}

// Same JSON numeric rule as usage metrics: 1, 1.0 and 1e0 are equivalent
// safe integers; known invalid values are corruption, never unknown.
fn numeric(value: Option<&Value>, positive: bool) -> Result<Option<u64>> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let integer = if let Some(integer) = value.as_u64() {
        (integer <= MAX_SAFE).then_some(integer)
    } else {
        value
            .as_f64()
            .filter(|number| {
                number.is_finite()
                    && *number >= 0.0
                    && *number <= MAX_SAFE as f64
                    && number.fract() == 0.0
            })
            .map(|number| number as u64)
    }
    .filter(|integer| !positive || *integer > 0)
    .ok_or_else(corrupt)?;
    Ok(Some(integer))
}
fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(corrupt)
}
fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn records() -> BTreeMap<String, Value> {
        BTreeMap::from([
            ("session".into(), json!({"sessionId":"s"})),
            ("input:r".into(), json!({"requestId":"r"})),
            (
                "request:q".into(),
                json!({"owner":{"submissionId":"r"},"model":"p/m","maxOutputTokens":10}),
            ),
        ])
    }
    #[test]
    fn exact_numeric_dto_unknown_partial_float_and_clamped_values_do_not_consume_payload_or_usage()
    {
        let mut data = records();
        assert_eq!(
            context_budget_view(&data, 7, "q").unwrap(),
            json!({"sessionId":"s","requestRef":"q","commitSeq":7,"model":"p/m","contextTokens":null,"estimatedInputTokens":null,"reservedOutputTokens":10,"headroomTokens":null,"remainingInputTokens":null})
        );
        data.get_mut("request:q").unwrap()["contextBudget"] = serde_json::from_str(
            r#"{"contextTokens":100.0,"estimatedInputTokens":2e0,"headroomTokens":0.0}"#,
        )
        .unwrap();
        assert_eq!(
            context_budget_view(&data, 7, "q").unwrap()["remainingInputTokens"],
            88
        );
        data.get_mut("request:q").unwrap()["messages"] = json!({"invalid":"not consumed"});
        data.insert("attempt:bad".into(), json!({"usage":{"input":-1}}));
        assert_eq!(
            context_budget_view(&data, 7, "q").unwrap()["estimatedInputTokens"],
            2
        );
        data.get_mut("request:q").unwrap()["contextBudget"]["estimatedInputTokens"] =
            json!(MAX_SAFE);
        data.get_mut("request:q").unwrap()["contextBudget"]["headroomTokens"] = json!(MAX_SAFE);
        assert_eq!(
            context_budget_view(&data, 7, "q").unwrap()["remainingInputTokens"],
            0
        );
        for basis in [
            Value::Null,
            json!({}),
            json!({"contextTokens":null,"estimatedInputTokens":null}),
        ] {
            data.get_mut("request:q").unwrap()["contextBudget"] = basis;
            assert_eq!(
                context_budget_view(&data, 7, "q").unwrap()["remainingInputTokens"],
                Value::Null
            );
        }
    }
    #[test]
    fn invalid_known_numbers_or_original_output_reject_instead_of_falling_back() {
        for key in [
            "contextTokens",
            "estimatedInputTokens",
            "reservedOutputTokens",
            "headroomTokens",
        ] {
            for bad in [
                json!(true),
                json!(-1),
                json!(1.5),
                json!(MAX_SAFE + 1),
                json!("1"),
                json!([]),
            ] {
                let mut data = records();
                data.get_mut("request:q").unwrap()["contextBudget"] = json!({key:bad});
                assert_eq!(
                    context_budget_view(&data, 7, "q").unwrap_err().code,
                    "corrupt-session"
                );
            }
        }
        for bad in [json!(0), json!(-1), json!(true), json!(MAX_SAFE + 1)] {
            let mut data = records();
            data.get_mut("request:q").unwrap()["maxOutputTokens"] = bad;
            data.get_mut("request:q").unwrap()["contextBudget"] =
                json!({"reservedOutputTokens":10});
            assert_eq!(
                context_budget_view(&data, 7, "q").unwrap_err().code,
                "corrupt-session"
            );
        }
        for basis in [
            json!(false),
            json!([]),
            json!({"contextTokens":0}),
            json!({"reservedOutputTokens":0}),
            json!({"reservedOutputTokens":11}),
        ] {
            let mut data = records();
            data.get_mut("request:q").unwrap()["contextBudget"] = basis;
            assert_eq!(
                context_budget_view(&data, 7, "q").unwrap_err().code,
                "corrupt-session"
            );
        }
    }
}
