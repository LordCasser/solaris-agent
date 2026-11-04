use crate::{
    Error, Result,
    core::storage::{
        attempt::{Attempt, FIELDS},
        journal::Records,
    },
    definitions::providers::model_parts,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Default)]
pub struct UsageOptions {
    pub request_id: Option<String>,
    pub investigation_ref: Option<String>,
}
fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
fn missing() -> Error {
    Error::new("usage-scope-not-found", 404)
}
pub(crate) fn request_identity(request: &Value) -> Result<(&str, &str, &str)> {
    let reference = request["requestRef"]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(corrupt)?;
    let model = request["model"].as_str().ok_or_else(corrupt)?;
    model_parts(&request["model"]).map_err(|_| corrupt())?;
    let purpose = request["purpose"]
        .as_str()
        .filter(|purpose| ["answer", "summary", "ask"].contains(purpose))
        .ok_or_else(corrupt)?;
    if !request["owner"].is_object()
        || request["owner"]["submissionId"]
            .as_str()
            .is_none_or(str::is_empty)
        || (purpose == "summary")
            != request["summaryFor"]
                .as_str()
                .is_some_and(|value| !value.is_empty())
    {
        return Err(corrupt());
    }
    Ok((reference, model, purpose))
}
fn original_owner<'a>(
    requests: &BTreeMap<&str, &'a Value>,
    request: &'a Value,
) -> Result<&'a Value> {
    if request["purpose"] == "summary" {
        let source = *requests
            .get(request["summaryFor"].as_str().ok_or_else(corrupt)?)
            .ok_or_else(corrupt)?;
        if source["purpose"] != "answer"
            || source["model"] != request["model"]
            || ["submissionId", "turnId", "configurationKey", "deadlineAt"]
                .iter()
                .any(|field| source["owner"][*field] != request["owner"][*field])
        {
            return Err(corrupt());
        }
        Ok(&source["owner"])
    } else {
        Ok(&request["owner"])
    }
}
fn add(a: u64, b: u64) -> Result<u64> {
    a.checked_add(b)
        .filter(|value| *value <= 9_007_199_254_740_991)
        .ok_or_else(|| Error::new("usage-overflow", 503))
}
#[derive(Clone, Copy, Default)]
struct Metric {
    observed: u64,
    reported: u64,
    confirmed: u64,
}
#[derive(Default)]
struct Stats {
    attempts: u64,
    incomplete: u64,
    metrics: [Metric; 5],
    eligible: u64,
    eligible_input: u64,
    hits: u64,
}
impl Stats {
    fn push(&mut self, attempt: &Attempt) -> Result<()> {
        self.attempts = add(self.attempts, 1)?;
        if !attempt.is_final("input") || !attempt.is_final("output") {
            self.incomplete = add(self.incomplete, 1)?;
        }
        for (field, metric) in FIELDS.iter().zip(&mut self.metrics) {
            if let Some(value) = attempt.usage.get(*field) {
                metric.observed = add(metric.observed, value.as_u64().ok_or_else(corrupt)?)?;
                metric.reported = add(metric.reported, 1)?;
                if attempt.is_final(field) {
                    metric.confirmed = add(metric.confirmed, 1)?;
                }
            }
        }
        if attempt.is_final("input") && attempt.is_final("cacheRead") {
            self.eligible = add(self.eligible, 1)?;
            self.eligible_input = add(
                self.eligible_input,
                attempt.usage["input"].as_u64().ok_or_else(corrupt)?,
            )?;
            self.hits = add(
                self.hits,
                attempt.usage["cacheRead"].as_u64().ok_or_else(corrupt)?,
            )?;
        }
        Ok(())
    }
    fn value(&self) -> Result<Value> {
        let mut tokens = serde_json::Map::new();
        for (field, metric) in FIELDS.iter().zip(self.metrics) {
            tokens.insert((*field).into(), json!({"observed":if self.attempts > 0 && metric.reported == 0 {None} else {Some(metric.observed)},"reportedAttempts":metric.reported,"finalAttempts":metric.confirmed}));
        }
        tokens.insert(
            "total".into(),
            json!(if self.incomplete == 0 {
                Some(add(self.metrics[0].observed, self.metrics[1].observed)?)
            } else {
                None
            }),
        );
        let input = self.metrics[0];
        let cache = self.metrics[2];
        Ok(
            json!({"attempts":self.attempts,"incompleteAttempts":self.incomplete,"tokens":tokens,"cache":{
                "eligibleAttempts":self.eligible,"eligibleInputTokens":self.eligible_input,"hitTokens":self.hits,
                "hitRate":ratio(self.hits,self.eligible_input),"attemptCoverage":ratio(self.eligible,self.attempts),
                "inputCoverage":if input.confirmed == self.attempts {ratio(self.eligible_input,input.observed)} else {None},
                "nonReadInputTokens":if input.confirmed == self.attempts && cache.confirmed == self.attempts {Some(input.observed.checked_sub(cache.observed).ok_or_else(corrupt)?)} else {None}
            }}),
        )
    }
}
fn ratio(numerator: u64, denominator: u64) -> Option<f64> {
    (denominator > 0).then(|| numerator as f64 / denominator as f64)
}

fn in_conversation(records: &Records, owner: &Value, root: &Value) -> bool {
    let Some(mut key) = owner["conversationKey"].as_str() else {
        return false;
    };
    let mut turn = &owner["turnId"];
    let mut visited = BTreeSet::new();
    while visited.insert(key) {
        if root["key"] == key && root["turn"]["id"] == *turn {
            return true;
        }
        let Some(conversation) = records.get(&format!("conversation:{key}")) else {
            return false;
        };
        let Some(parent) = conversation["parent"]["key"].as_str() else {
            return false;
        };
        key = parent;
        turn = &conversation["parent"]["turnId"];
    }
    false
}

pub(crate) fn project(records: &Records, seq: u64, options: &UsageOptions) -> Result<Value> {
    if options.investigation_ref.is_some() && options.request_id.is_none()
        || options.request_id.as_ref().is_some_and(String::is_empty)
        || options
            .investigation_ref
            .as_ref()
            .is_some_and(String::is_empty)
    {
        return Err(Error::new("invalid-usage-scope", 400));
    }
    let init = records.get("init").ok_or_else(corrupt)?;
    let input = options
        .request_id
        .as_ref()
        .map(|id| records.get(&format!("input:{id}")).ok_or_else(missing))
        .transpose()?;
    if let Some(reference) = &options.investigation_ref {
        let conversation = records
            .get(reference)
            .filter(|_| reference.starts_with("conversation:"))
            .ok_or_else(missing)?;
        if !["workflow", "loop"].contains(&init["kind"].as_str().unwrap_or_default())
            || !conversation["parent"].is_null()
            || conversation["ownerSubmissionId"] != input.unwrap()["submissionId"]
        {
            return Err(missing());
        }
    }
    let submissions: BTreeSet<_> = records
        .prefix("input:")
        .filter_map(|(_, input)| input["submissionId"].as_str())
        .collect();
    let turns: BTreeSet<_> = records
        .prefix("input:")
        .filter_map(|(_, input)| Some((input["submissionId"].as_str()?, input["turnId"].as_str()?)))
        .collect();
    let mut requests = BTreeMap::new();
    for (_, request) in records.prefix("request:") {
        let (reference, _, _) = request_identity(request)?;
        if requests.insert(reference, request).is_some() {
            return Err(corrupt());
        }
    }
    for request in requests.values() {
        let owner = original_owner(&requests, request)?;
        let submission = owner["submissionId"]
            .as_str()
            .filter(|id| submissions.contains(id))
            .ok_or_else(corrupt)?;
        if init["kind"] == "interactive"
            && !turns.contains(&(submission, owner["turnId"].as_str().ok_or_else(corrupt)?))
            && !owner["conversationKey"]
                .as_str()
                .and_then(|key| records.get(&format!("conversation:{key}")))
                .is_some_and(|conversation| {
                    !conversation["parent"].is_null()
                        && conversation["ownerSubmissionId"] == submission
                        && conversation["turn"]["id"] == owner["turnId"]
                })
        {
            return Err(corrupt());
        }
    }
    let mut totals = Stats::default();
    let mut models: BTreeMap<&str, Stats> = BTreeMap::new();
    let mut purposes: BTreeMap<&str, Stats> = BTreeMap::new();
    for (_, value) in records.prefix("attempt:") {
        let attempt = Attempt::read(value)?;
        let request = *requests
            .get(attempt.request_ref.as_str())
            .ok_or_else(corrupt)?;
        let model = request["model"].as_str().ok_or_else(corrupt)?;
        model_parts(&request["model"]).map_err(|_| corrupt())?;
        let purpose = request["purpose"]
            .as_str()
            .filter(|p| ["answer", "summary", "ask"].contains(p))
            .ok_or_else(corrupt)?;
        let owner = original_owner(&requests, request)?;
        let included = input.is_none_or(|input| {
            if init["kind"] == "interactive" {
                input["turnId"].is_string()
                    && (input["submissionId"] == owner["submissionId"]
                        || input["turnId"] == owner["turnId"])
            } else {
                input["submissionId"] == owner["submissionId"]
            }
        }) && options
            .investigation_ref
            .as_ref()
            .is_none_or(|reference| in_conversation(records, owner, &records[reference]));
        if included {
            totals.push(&attempt)?;
            models.entry(model).or_default().push(&attempt)?;
            purposes.entry(purpose).or_default().push(&attempt)?;
        }
    }
    let mut scope = json!({"channel":init["channel"],"sessionId":init["sessionId"]});
    if let Some(id) = &options.request_id {
        scope["requestId"] = json!(id);
    }
    if let Some(reference) = &options.investigation_ref {
        scope["investigationRef"] = json!(reference);
    }
    Ok(
        json!({"scope":scope,"snapshot":{"commitSeq":seq},"totals":totals.value()?,
            "byModel":models.into_iter().map(|(model,usage)|Ok(json!({"model":model,"usage":usage.value()?}))).collect::<Result<Vec<_>>>()?,
            "byPurpose":purposes.into_iter().map(|(purpose,usage)|Ok(json!({"purpose":purpose,"usage":usage.value()?}))).collect::<Result<Vec<_>>>()?
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    fn records(kind: &str) -> Records {
        let mut records = Records::new();
        records.insert(
            "init".into(),
            json!({"kind":kind,"channel":"channel","sessionId":"session"}),
        );
        for (request, sub) in [("one", "sub-one"), ("two", "sub-two")] {
            records.insert(
                format!("input:{request}"),
                json!({"requestId":request,"submissionId":sub,"turnId":format!("turn-{sub}")}),
            );
        }
        records
    }
    fn push(
        records: &mut Records,
        reference: &str,
        model: &str,
        owner: Value,
        purpose: &str,
        summary: Option<&str>,
        usage: Value,
        finals: Value,
    ) {
        let mut request =
            json!({"requestRef":reference,"model":model,"owner":owner,"purpose":purpose});
        if let Some(source) = summary {
            request["summaryFor"] = json!(source);
        }
        records.insert(format!("request:{reference}"), request);
        let mut attempt = Attempt::new(reference.into(), 1, 1);
        attempt
            .merge_usage(&json!({"usage":usage,"finalFields":finals}))
            .unwrap();
        records.insert(attempt.key(), attempt.into_value());
    }
    #[test]
    fn metrics_use_final_joint_samples_and_preserve_unknown_zero_and_overflow() {
        let mut data = records("generation");
        assert_eq!(
            project(&data, 1, &UsageOptions::default()).unwrap()["totals"]["tokens"]["total"],
            0
        );
        push(
            &mut data,
            "a",
            "a/shared",
            json!({"submissionId":"sub-one"}),
            "answer",
            None,
            json!({"input":100,"output":20,"cacheRead":90}),
            json!(["input", "output", "cacheRead"]),
        );
        push(
            &mut data,
            "b",
            "b/shared",
            json!({"submissionId":"sub-two"}),
            "answer",
            None,
            json!({"input":900,"output":0}),
            json!(["input", "output"]),
        );
        let value = project(&data, 2, &UsageOptions::default()).unwrap();
        assert_eq!(value["totals"]["tokens"]["total"], 1020);
        assert_eq!(
            value["totals"]["cache"],
            json!({"eligibleAttempts":1,"eligibleInputTokens":100,"hitTokens":90,"hitRate":0.9,"attemptCoverage":0.5,"inputCoverage":0.1,"nonReadInputTokens":null})
        );
        assert!(value["totals"]["tokens"]["cacheWrite"]["observed"].is_null());
        assert_eq!(value["byModel"][0]["model"], "a/shared");
        let mut b = Attempt::read(&data["attempt:b:1"]).unwrap();
        b.merge_usage(&json!({"usage":{"cacheRead":0},"finalFields":["cacheRead"]}))
            .unwrap();
        data.insert(b.key(), b.into_value());
        assert_eq!(
            project(&data, 3, &UsageOptions::default()).unwrap()["totals"]["cache"],
            json!({"eligibleAttempts":2,"eligibleInputTokens":1000,"hitTokens":90,"hitRate":0.09,"attemptCoverage":1.0,"inputCoverage":1.0,"nonReadInputTokens":910})
        );
        push(
            &mut data,
            "unknown",
            "a/shared",
            json!({"submissionId":"sub-one"}),
            "answer",
            None,
            json!({}),
            json!([]),
        );
        let value = project(&data, 4, &UsageOptions::default()).unwrap();
        assert_eq!(value["totals"]["incompleteAttempts"], 1);
        assert!(value["totals"]["tokens"]["total"].is_null());
        assert!(value["totals"]["cache"]["inputCoverage"].is_null());
        let mut overflow = records("generation");
        push(
            &mut overflow,
            "a",
            "a/shared",
            json!({"submissionId":"sub-one"}),
            "answer",
            None,
            json!({"input":9007199254740991_u64,"output":1}),
            json!(["input", "output"]),
        );
        assert_eq!(
            project(&overflow, 1, &UsageOptions::default())
                .unwrap_err()
                .code,
            "usage-overflow"
        );
        let mut zero = records("generation");
        push(
            &mut zero,
            "zero",
            "a/shared",
            json!({"submissionId":"sub-one"}),
            "answer",
            None,
            json!({"input":0,"output":0,"cacheRead":0}),
            json!(["input", "output", "cacheRead"]),
        );
        let zero = project(&zero, 1, &UsageOptions::default()).unwrap();
        assert!(zero["totals"]["cache"]["hitRate"].is_null());
        assert_eq!(zero["totals"]["cache"]["nonReadInputTokens"], 0);
    }

    #[test]
    fn loop_rounds_and_summary_investigations_are_scoped_by_original_input() {
        let mut data = records("loop");
        for (id, sub, model) in [
            ("one", "sub-one", "a/shared"),
            ("two", "sub-two", "b/shared"),
        ] {
            let reference = format!("conversation:{sub}:scan");
            data.insert(reference.clone(), json!({"key":format!("{sub}:scan"),"turn":{"id":format!("turn-{sub}")},"ownerSubmissionId":sub}));
            push(
                &mut data,
                id,
                model,
                json!({"submissionId":sub,"conversationKey":format!("{sub}:scan"),"turnId":format!("turn-{sub}"),"configurationKey":"worker","deadlineAt":10}),
                "answer",
                None,
                json!({"input":100,"output":20}),
                json!(["input", "output"]),
            );
        }
        push(
            &mut data,
            "summary",
            "a/shared",
            json!({"submissionId":"sub-one","turnId":"turn-sub-one","configurationKey":"worker","deadlineAt":10}),
            "summary",
            Some("one"),
            json!({"input":10,"output":5}),
            json!(["input", "output"]),
        );
        let scoped = UsageOptions {
            request_id: Some("one".into()),
            investigation_ref: Some("conversation:sub-one:scan".into()),
        };
        let value = project(&data, 8, &scoped).unwrap();
        assert_eq!(value["totals"]["attempts"], 2);
        assert_eq!(value["totals"]["tokens"]["total"], 135);
        assert_eq!(value["byPurpose"].as_array().unwrap().len(), 2);
        assert_eq!(
            project(&data, 8, &UsageOptions::default()).unwrap()["totals"]["tokens"]["total"],
            255
        );
        assert_eq!(
            project(
                &data,
                8,
                &UsageOptions {
                    request_id: Some("two".into()),
                    ..scoped.clone()
                }
            )
            .unwrap_err()
            .code,
            "usage-scope-not-found"
        );
        assert_eq!(
            project(
                &data,
                8,
                &UsageOptions {
                    request_id: None,
                    ..scoped
                }
            )
            .unwrap_err()
            .code,
            "invalid-usage-scope"
        );
        data.insert(
            "input:queued".into(),
            json!({"requestId":"queued","submissionId":"queued"}),
        );
        assert_eq!(
            project(
                &data,
                8,
                &UsageOptions {
                    request_id: Some("queued".into()),
                    investigation_ref: None
                }
            )
            .unwrap()["totals"]["attempts"],
            0
        );
    }
}
