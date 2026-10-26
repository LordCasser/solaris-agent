use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{Error, Result};

/// The working representation of a model attempt; the journal remains the JSON boundary.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Attempt {
    pub request_ref: String,
    pub number: usize,
    pub recorded_at: u64,
    pub usage: Map<String, Value>,
    pub usage_final: bool,
    #[serde(flatten)]
    pub outcome: Option<AttemptOutcome>,
    #[serde(flatten)]
    extra: Map<String, Value>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "lowercase")]
pub(crate) enum AttemptOutcome {
    Result,
    Error {
        code: String,
        retryable: bool,
        #[serde(rename = "retryAt")]
        retry_at: u64,
    },
}

impl Attempt {
    pub fn new(request_ref: String, number: usize, recorded_at: u64) -> Self {
        Self {
            request_ref,
            number,
            recorded_at,
            usage: Map::new(),
            usage_final: false,
            outcome: None,
            extra: Map::new(),
        }
    }

    pub fn read(value: &Value) -> Result<Self> {
        let mut attempt = Self::deserialize(value).map_err(|_| corrupt())?;
        // Optional flattened enums can discard a failed tag/variant parse as None.
        // A present outcome must therefore have decoded into a terminal variant.
        if value.get("outcome").is_some() && attempt.outcome.is_none() {
            return Err(corrupt());
        }
        // Optional flatten leaves enum fields available to the next flattened map.
        // Give those fields solely to the enum so extensions cannot overwrite it.
        attempt.extra.remove("outcome");
        for field in ["code", "retryable", "retryAt"] {
            if matches!(attempt.outcome, Some(AttemptOutcome::Error { .. })) {
                attempt.extra.remove(field);
            } else if attempt.extra.contains_key(field) {
                return Err(corrupt());
            }
        }
        Ok(attempt)
    }

    pub fn key(&self) -> String {
        format!("attempt:{}:{}", self.request_ref, self.number)
    }

    pub fn into_value(self) -> Value {
        serde_json::json!(self)
    }
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn saved() -> Value {
        json!({"requestRef":"frozen", "number":1, "recordedAt":42,
            "usage":{"input":7,"futureMeter":3}, "usageFinal":false,
            "futureField":{"kept":true}})
    }

    #[test]
    fn saved_attempts_preserve_wire_fields_unknown_usage_and_extensions() {
        for outcome in [
            json!({}),
            json!({"outcome":"result"}),
            json!({"outcome":"error","code":"transport","retryable":true,"retryAt":81}),
        ] {
            let mut value = saved();
            value
                .as_object_mut()
                .unwrap()
                .extend(outcome.as_object().unwrap().clone());
            let attempt = Attempt::read(&value).unwrap();
            assert_eq!(attempt.key(), "attempt:frozen:1");
            assert_eq!(attempt.into_value(), value);
        }
        let registered = Attempt::new("frozen".into(), 2, 43).into_value();
        assert_eq!(
            registered,
            json!({"requestRef":"frozen","number":2,"recordedAt":43,"usage":{},"usageFinal":false})
        );
        assert!(registered["usage"]["input"].is_null());

        let mut value = saved();
        value.as_object_mut().unwrap().extend(
            json!({"outcome":"error","code":"old","retryable":true,"retryAt":81})
                .as_object()
                .unwrap()
                .clone(),
        );
        let mut attempt = Attempt::read(&value).unwrap();
        attempt.outcome = Some(AttemptOutcome::Error {
            code: "new".into(),
            retryable: false,
            retry_at: 99,
        });
        let updated = attempt.into_value();
        assert_eq!(updated["code"], "new");
        assert_eq!(updated["retryable"], false);
        assert_eq!(updated["retryAt"], 99);
        assert_eq!(updated["futureField"], value["futureField"]);
    }

    #[test]
    fn malformed_or_incomplete_attempts_never_become_pending() {
        for field in ["requestRef", "number", "recordedAt", "usage", "usageFinal"] {
            let mut value = saved();
            value.as_object_mut().unwrap().remove(field);
            assert_eq!(
                Attempt::read(&value).unwrap_err().code,
                "corrupt-session",
                "missing {field}"
            );
        }
        for patch in [
            json!({"number":"1"}),
            json!({"recordedAt":null}),
            json!({"usage":[]}),
            json!({"usageFinal":0}),
            json!({"outcome":"unknown"}),
            json!({"outcome":null}),
            json!({"outcome":"error"}),
            json!({"outcome":"error","code":"transport","retryable":"yes","retryAt":81}),
            json!({"outcome":"error","code":"transport","retryable":true}),
            json!({"code":"stale"}),
            json!({"retryable":true}),
            json!({"retryAt":81}),
            json!({"outcome":"result","code":"stale"}),
            json!({"outcome":"result","retryable":true}),
            json!({"outcome":"result","retryAt":81}),
        ] {
            let mut value = saved();
            value
                .as_object_mut()
                .unwrap()
                .extend(patch.as_object().unwrap().clone());
            assert_eq!(
                Attempt::read(&value).unwrap_err().code,
                "corrupt-session",
                "{patch}"
            );
        }
    }
}
