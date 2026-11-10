use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{Error, Result, definitions::safe_integer};

pub(crate) const FIELDS: [&str; 5] = ["input", "output", "cacheRead", "cacheWrite", "reasoning"];

/// The working representation of a model attempt; the journal remains the JSON boundary.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Attempt {
    pub request_ref: String,
    pub number: usize,
    pub recorded_at: u64,
    pub usage: Map<String, Value>,
    pub final_fields: Vec<String>,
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
        #[serde(skip_serializing_if = "Option::is_none")]
        details: Option<Value>,
    },
}

impl Attempt {
    pub fn new(request_ref: String, number: usize, recorded_at: u64) -> Self {
        Self {
            request_ref,
            number,
            recorded_at,
            usage: Map::new(),
            final_fields: vec![],
            outcome: None,
            extra: Map::new(),
        }
    }

    pub fn read(value: &Value) -> Result<Self> {
        if value
            .get("details")
            .is_some_and(|details| !details.is_object())
        {
            return Err(corrupt());
        }
        let mut attempt = Self::deserialize(value).map_err(|_| corrupt())?;
        if value.get("usageFinal").is_some() {
            return Err(corrupt());
        }
        if attempt
            .usage
            .keys()
            .any(|field| !FIELDS.contains(&field.as_str()))
        {
            return Err(corrupt());
        }
        for value in attempt.usage.values_mut() {
            *value = serde_json::json!(safe_integer(value).ok_or_else(corrupt)?);
        }
        attempt.final_fields.sort();
        attempt.final_fields.dedup();
        attempt.validate_usage().map_err(|_| corrupt())?;
        // Optional flattened enums can discard a failed tag/variant parse as None.
        // A present outcome must therefore have decoded into a terminal variant.
        if value.get("outcome").is_some() && attempt.outcome.is_none() {
            return Err(corrupt());
        }
        // Optional flatten leaves enum fields available to the next flattened map.
        // Give those fields solely to the enum so extensions cannot overwrite it.
        attempt.extra.remove("outcome");
        for field in ["code", "retryable", "retryAt", "details"] {
            if matches!(attempt.outcome, Some(AttemptOutcome::Error { .. })) {
                attempt.extra.remove(field);
            } else if attempt.extra.contains_key(field) {
                return Err(corrupt());
            }
        }
        if let Some(AttemptOutcome::Error {
            details: Some(details),
            ..
        }) = &attempt.outcome
            && !details.is_object()
        {
            return Err(corrupt());
        }
        Ok(attempt)
    }

    fn validate_usage(&self) -> Result<()> {
        if self
            .final_fields
            .iter()
            .any(|field| !FIELDS.contains(&field.as_str()) || !self.usage.contains_key(field))
        {
            return Err(invalid_usage());
        }
        for (part, total) in [
            ("cacheRead", "input"),
            ("cacheWrite", "input"),
            ("reasoning", "output"),
        ] {
            if self.is_final(part)
                && (!self.is_final(total) || self.usage[part].as_u64() > self.usage[total].as_u64())
            {
                return Err(invalid_usage());
            }
        }
        Ok(())
    }

    pub fn is_final(&self, field: &str) -> bool {
        self.final_fields.iter().any(|f| f == field)
    }

    pub fn merge_usage(&mut self, event: &Value) -> Result<()> {
        if event.get("usageFinal").is_some() {
            return Err(invalid_usage());
        }
        let empty = Map::new();
        let incoming = match event.get("usage") {
            Some(value) => value.as_object().ok_or_else(invalid_usage)?,
            None => &empty,
        };
        if incoming
            .keys()
            .any(|field| !FIELDS.contains(&field.as_str()))
        {
            return Err(invalid_usage());
        }
        let finals = event
            .get("finalFields")
            .map(|v| v.as_array().ok_or_else(invalid_usage))
            .transpose()?;
        let mut usage = self.usage.clone();
        let mut confirmed = self.final_fields.clone();
        for (field, value) in incoming {
            let value = serde_json::json!(safe_integer(value).ok_or_else(invalid_usage)?);
            if self.is_final(field) && self.usage.get(field) != Some(&value) {
                return Err(invalid_usage());
            }
            usage.insert(field.clone(), value);
        }
        for field in finals.into_iter().flatten() {
            let field = field
                .as_str()
                .filter(|field| FIELDS.contains(field))
                .ok_or_else(invalid_usage)?;
            if !incoming.contains_key(field) {
                return Err(invalid_usage());
            }
            confirmed.push(field.to_owned());
        }
        confirmed.sort();
        confirmed.dedup();
        let candidate = Self {
            request_ref: self.request_ref.clone(),
            number: self.number,
            recorded_at: self.recorded_at,
            usage,
            final_fields: confirmed,
            outcome: None,
            extra: Map::new(),
        };
        candidate.validate_usage()?;
        self.usage = candidate.usage;
        self.final_fields = candidate.final_fields;
        Ok(())
    }

    pub fn validate_previous(&self, old: &Self) -> Result<()> {
        let old_details = match &old.outcome {
            Some(AttemptOutcome::Error { details, .. }) => details.as_ref(),
            _ => None,
        };
        let new_details = match &self.outcome {
            Some(AttemptOutcome::Error { details, .. }) => details.as_ref(),
            _ => None,
        };
        if self.request_ref != old.request_ref
            || self.number != old.number
            || self.recorded_at != old.recorded_at
            || matches!(&old.outcome, Some(AttemptOutcome::Error { .. }))
                && (!matches!(&self.outcome, Some(AttemptOutcome::Error { .. }))
                    || new_details != old_details)
            || old
                .final_fields
                .iter()
                .any(|field| !self.is_final(field) || self.usage.get(field) != old.usage.get(field))
        {
            return Err(corrupt());
        }
        Ok(())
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
fn invalid_usage() -> Error {
    Error::model("invalid-usage", false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn saved() -> Value {
        json!({"requestRef":"frozen", "number":1, "recordedAt":42,
            "usage":{"input":7}, "finalFields":[],
            "futureField":{"kept":true}})
    }

    #[test]
    fn saved_attempts_preserve_wire_fields_and_extensions() {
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
            json!({"requestRef":"frozen","number":2,"recordedAt":43,"usage":{},"finalFields":[]})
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
            details: None,
        });
        let updated = attempt.into_value();
        assert_eq!(updated["code"], "new");
        assert_eq!(updated["retryable"], false);
        assert_eq!(updated["retryAt"], 99);
        assert_eq!(updated["futureField"], value["futureField"]);
    }

    #[test]
    fn malformed_or_incomplete_attempts_never_become_pending() {
        for field in ["requestRef", "number", "recordedAt", "usage", "finalFields"] {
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
            json!({"finalFields":0}),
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

    #[test]
    fn partial_final_fields_merge_atomically_and_survive_later_omissions() {
        let mut attempt = Attempt::new("frozen".into(), 1, 42);
        attempt
            .merge_usage(&json!({"usage":{"input":100,"cacheRead":200}}))
            .unwrap();
        attempt.merge_usage(&json!({"usage":{"input":100.0,"output":20},"finalFields":["input","output","input"]})).unwrap();
        assert_eq!(attempt.usage["cacheRead"], 200);
        let before = attempt.into_value();
        let mut attempt = Attempt::read(&before).unwrap();
        assert_eq!(
            attempt
                .merge_usage(&json!({"usage":{"cacheRead":200},"finalFields":["cacheRead"]}))
                .unwrap_err()
                .code,
            "invalid-usage"
        );
        assert_eq!(attempt.into_value(), before);
        let mut attempt = Attempt::read(&before).unwrap();
        attempt.merge_usage(&json!({"usage":{"cacheRead":90,"cacheWrite":30,"reasoning":5},"finalFields":["cacheRead","cacheWrite","reasoning"]})).unwrap();
        attempt
            .merge_usage(&json!({"usage":{"input":100}}))
            .unwrap();
        attempt.merge_usage(&json!({"finalFields":[]})).unwrap();
        assert!(FIELDS.iter().all(|field| attempt.is_final(field)));
        assert_eq!(attempt.usage["input"].as_u64(), Some(100));
        let frozen = attempt.into_value();
        for event in [
            json!({"usage":{"input":101}}),
            json!({"usage":{},"finalFields":["input"]}),
            json!({"usage":{"output":21},"finalFields":["output"]}),
            json!({"usage":{},"finalFields":["other"]}),
            json!({"usage":{"input":true}}),
            json!({"usage":{"input":-1}}),
            json!({"usage":{"input":1.5}}),
            json!({"usage":{"input":9007199254740992_u64}}),
            json!({"finalFields":["input"]}),
        ] {
            let mut attempt = Attempt::read(&frozen).unwrap();
            assert_eq!(
                attempt.merge_usage(&event).unwrap_err().code,
                "invalid-usage",
                "{event}"
            );
            assert_eq!(attempt.into_value(), frozen);
        }
        for field in ["cacheRead", "cacheWrite", "reasoning"] {
            let mut attempt = Attempt::new("frozen".into(), 1, 42);
            let mut event = json!({"usage":{},"finalFields":[field]});
            event["usage"][field] = json!(0);
            assert_eq!(
                attempt.merge_usage(&event).unwrap_err().code,
                "invalid-usage"
            );
        }
        let mut corrected = Attempt::new("frozen".into(), 1, 42);
        for event in [
            json!({"usage":{"output":12}}),
            json!({"usage":{"output":12}}),
            json!({"usage":{"output":10},"finalFields":["output"]}),
        ] {
            corrected.merge_usage(&event).unwrap();
        }
        assert_eq!(corrected.usage["output"], 10);
    }

    #[test]
    fn saved_attempt_error_details_cannot_change_disappear_or_appear_later() {
        let original = json!({
            "requestRef":"frozen","number":1,"recordedAt":42,
            "usage":{},"finalFields":[],
            "outcome":"error","code":"conversation-forbidden",
            "retryable":false,"retryAt":0,
            "details":{"constraint":"material-read"}
        });
        let old = Attempt::read(&original).unwrap();
        for details in [json!(null), json!(["not-an-object"]), json!("private")] {
            let mut malformed = original.clone();
            malformed["details"] = details;
            assert_eq!(
                Attempt::read(&malformed).unwrap_err().code,
                "corrupt-session"
            );
        }
        for details in [None, Some(json!({"constraint":"target"}))] {
            let mut changed = original.clone();
            match details {
                Some(value) => changed["details"] = value,
                None => {
                    changed.as_object_mut().unwrap().remove("details");
                }
            }
            assert_eq!(
                Attempt::read(&changed)
                    .unwrap()
                    .validate_previous(&old)
                    .unwrap_err()
                    .code,
                "corrupt-session"
            );
        }

        let mut no_details = original;
        no_details.as_object_mut().unwrap().remove("details");
        let old = Attempt::read(&no_details).unwrap();
        no_details["details"] = json!({"constraint":"material-read"});
        assert_eq!(
            Attempt::read(&no_details)
                .unwrap()
                .validate_previous(&old)
                .unwrap_err()
                .code,
            "corrupt-session"
        );
    }
}
