//! Complete original response from a caller-fixed physical snapshot; no IO.

use super::request::{owner, request};
use crate::errors::{Error, Result};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub(crate) fn response_view(
    records: &BTreeMap<String, Value>,
    commit_seq: u64,
    reference: &str,
) -> Result<Value> {
    if reference.is_empty() || !records.contains_key(&format!("request:{reference}")) {
        return Err(Error::new("response-not-found", 404));
    }
    let saved = request(records, reference)?;
    owner(records, reference, saved)?;
    let model = text(saved, "model")?;
    if model.is_empty() {
        return Err(corrupt());
    }
    let session_id = records
        .get("session")
        .and_then(|session| session.get("sessionId"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(corrupt)?;
    let result = saved
        .get("result")
        .filter(|result| !result.is_null())
        .ok_or_else(|| Error::new("response-not-found", 404))?;
    exact_keys(result, &["text", "blocks", "stop"])?;
    let result_text = text(result, "text")?;
    if !matches!(result["stop"].as_str(), Some("stop" | "tools" | "length")) {
        return Err(corrupt());
    }
    let blocks = result["blocks"].as_array().ok_or_else(corrupt)?;
    let mut joined = String::new();
    for block in blocks {
        exact_keys(block, &["type", "text"])?;
        let content = text(block, "text")?;
        match block["type"].as_str() {
            Some("text") => joined.push_str(content),
            Some("reasoning") => {}
            _ => return Err(corrupt()),
        }
    }
    if result_text != joined {
        return Err(corrupt());
    }
    Ok(json!({
        "sessionId": session_id, "requestRef": reference, "commitSeq": commit_seq,
        "model": model, "text": result_text, "stop": result["stop"], "blocks": blocks,
    }))
}

fn exact_keys(value: &Value, keys: &[&str]) -> Result<()> {
    let object = value.as_object().ok_or_else(corrupt)?;
    if object.len() != keys.len() || keys.iter().any(|key| !object.contains_key(*key)) {
        return Err(corrupt());
    }
    Ok(())
}
fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value.get(field).and_then(Value::as_str).ok_or_else(corrupt)
}
fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::model::{Attribution, Purpose, Sampling, build_request};

    fn result() -> Value {
        json!({"text":"answer", "blocks":[{"type":"text","text":"answer"}], "stop":"stop"})
    }
    fn records() -> BTreeMap<String, Value> {
        BTreeMap::from([
            ("session".into(), json!({"sessionId":"s"})),
            ("input:r".into(), json!({"requestId":"r"})),
            (
                "request:q".into(),
                json!({"owner":{"submissionId":"r"},"model":"original/full/key","result":result()}),
            ),
        ])
    }
    fn error(data: &BTreeMap<String, Value>, reference: &str, code: &str, status: u16) {
        let error = response_view(data, 7, reference).unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(error.status, status);
    }

    #[test]
    fn actual_built_request_and_original_adoption_shape_produce_exact_dto() {
        let entry = json!({"id":"wire", "maxOutputTokens":100});
        let provider = json!({"id":"original"});
        let (reference, mut saved) = build_request(
            Sampling {
                model: "original/full/key",
                max_output_tokens: None,
                entry: &entry,
                provider: &provider,
            },
            &[],
            &[],
            Attribution {
                origin: "generation".into(),
                purpose: Purpose::Answer,
                owner: json!({"submissionId":"r"}),
            },
        );
        assert!(saved.get("requestRef").is_none());
        // SessionState::append_attempt_result adopts precisely these three fields.
        let terminal = json!({"status":"succeeded","text":"answer","blocks":result()["blocks"],"stop":"stop","usage":{"input":2}});
        saved["result"] =
            json!({"text":terminal["text"],"blocks":terminal["blocks"],"stop":terminal["stop"]});
        let mut data = records();
        data.remove("request:q");
        data.insert(format!("request:{reference}"), saved);
        assert_eq!(
            response_view(&data, 7, &reference).unwrap(),
            json!({
                "sessionId":"s","requestRef":reference,"commitSeq":7,"model":"original/full/key",
                "text":"answer","stop":"stop","blocks":[{"type":"text","text":"answer"}],
            })
        );
    }

    #[test]
    fn missing_and_null_results_never_fall_back_to_attempts() {
        let mut data = records();
        data.insert(
            "attempt:q:1".into(),
            json!({"status":"succeeded","text":"fallback","blocks":[],"stop":"stop"}),
        );
        for reference in ["", "missing"] {
            error(&data, reference, "response-not-found", 404);
        }
        for result in [None, Some(Value::Null)] {
            data.get_mut("request:q")
                .unwrap()
                .as_object_mut()
                .unwrap()
                .remove("result");
            if let Some(result) = result {
                data.get_mut("request:q").unwrap()["result"] = result;
            }
            error(&data, "q", "response-not-found", 404);
        }
    }

    #[test]
    fn known_request_identity_model_session_and_owner_corruption_reject() {
        for (key, field, bad) in [
            ("request:q", "requestRef", json!("other")),
            ("request:q", "requestRef", Value::Null),
            ("request:q", "model", json!("")),
            ("request:q", "model", json!(3)),
            ("request:q", "owner", json!({"submissionId":"other"})),
            ("session", "sessionId", json!("")),
            ("session", "sessionId", Value::Null),
            ("input:r", "requestId", json!("other")),
        ] {
            let mut data = records();
            data.get_mut(key).unwrap()[field] = bad;
            error(&data, "q", "corrupt-session", 503);
        }
        for bad in [Value::Null, json!([]), json!(true)] {
            let mut data = records();
            data.insert("request:q".into(), bad);
            error(&data, "q", "corrupt-session", 503);
        }
    }

    #[test]
    fn result_and_block_shapes_are_exact_and_text_must_match() {
        for bad in [
            json!({}),
            json!([]),
            json!(false),
            json!({"text":"","blocks":[],"stop":"invalid"}),
            json!({"text":null,"blocks":[],"stop":"stop"}),
            json!({"text":"","blocks":null,"stop":"stop"}),
            json!({"text":"","blocks":[],"stop":"stop","usage":{}}),
            json!({"text":"wrong","blocks":[],"stop":"stop"}),
        ] {
            let mut data = records();
            data.get_mut("request:q").unwrap()["result"] = bad;
            error(&data, "q", "corrupt-session", 503);
        }
        for bad in [
            json!({}),
            json!([]),
            Value::Null,
            json!({"type":"tool","text":""}),
            json!({"type":"text","text":2}),
            json!({"type":"text","text":"","extra":true}),
            json!({"type":"reasoning"}),
        ] {
            let mut data = records();
            data.get_mut("request:q").unwrap()["result"] =
                json!({"text":"","blocks":[bad],"stop":"stop"});
            error(&data, "q", "corrupt-session", 503);
        }
    }

    #[test]
    fn empty_adjacent_interleaved_unicode_blocks_keep_order_and_are_independent() {
        for blocks in [
            json!([]),
            json!([{"type":"reasoning","text":""}]),
            json!([
                {"type":"text","text":"汉🙂\n\""}, {"type":"text","text":"\\"},
                {"type":"reasoning","text":"私密\t思考"}, {"type":"text","text":""},
                {"type":"text","text":"é"},
            ]),
        ] {
            for stop in ["stop", "tools", "length"] {
                let mut data = records();
                let joined: String = blocks
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|b| b["type"] == "text")
                    .map(|b| b["text"].as_str().unwrap())
                    .collect();
                data.get_mut("request:q").unwrap()["result"] =
                    json!({"text":joined,"blocks":blocks,"stop":stop});
                let before = data.clone();
                let mut view = response_view(&data, 7, "q").unwrap();
                assert_eq!(view["blocks"], blocks);
                assert_eq!(view["text"], joined);
                assert_eq!(view["stop"], stop);
                if !blocks.as_array().unwrap().is_empty() {
                    view["blocks"][0]["text"] = json!("mutated nested block");
                    assert_eq!(data, before);
                    view = response_view(&data, 7, "q").unwrap();
                    data.get_mut("request:q").unwrap()["result"]["blocks"][0]["text"] =
                        json!("changed original block");
                    assert_eq!(view["blocks"], blocks);
                }
                view["blocks"] = json!([{"type":"text","text":"mutated"}]);
                data.get_mut("request:q").unwrap()["result"]["text"] = json!("changed input");
                assert_eq!(view["text"], joined);
            }
        }
    }

    #[test]
    fn summary_reuses_original_owner_and_rejects_missing_cross_owner_or_cycles() {
        let mut data = records();
        let mut summary = data["request:q"].clone();
        summary["summaryFor"] = json!("q");
        data.insert("request:summary".into(), summary);
        assert!(response_view(&data, 7, "summary").is_ok());
        for source in [json!("missing"), json!("summary"), json!(false), json!("")] {
            let mut bad = data.clone();
            bad.get_mut("request:summary").unwrap()["summaryFor"] = source;
            error(&bad, "summary", "corrupt-session", 503);
        }
        data.insert("input:other".into(), json!({"requestId":"other"}));
        data.get_mut("request:q").unwrap()["owner"]["submissionId"] = json!("other");
        error(&data, "summary", "corrupt-session", 503);
    }

    #[test]
    fn original_turn_and_recovered_investigation_owner_are_preserved() {
        let mut data = records();
        let key = "conversation:investigation:root";
        data.get_mut("request:q").unwrap()["owner"] =
            json!({"submissionId":"r","turnId":"old","conversationKey":key});
        data.insert("turn:old".into(), json!({"turnId":"old","requestId":"r"}));
        data.insert("turn:new".into(), json!({"turnId":"new","requestId":"r"}));
        data.insert(
            key.into(),
            json!({"key":key,"conversationId":"new-cid","turnId":"new","requestId":"r"}),
        );
        assert!(response_view(&data, 7, "q").is_ok());
        let mut main = data.clone();
        main.get_mut("request:q").unwrap()["owner"]["conversationKey"] = json!("conversation:main");
        main.insert(
            "conversation:main".into(),
            json!({"key":"conversation:main","conversationId":"main-cid","turnId":"new"}),
        );
        assert!(response_view(&main, 7, "q").is_ok());
        main.get_mut("conversation:main").unwrap()["key"] = json!("conversation:wrong");
        error(&main, "q", "corrupt-session", 503);
        data.get_mut("turn:old").unwrap()["requestId"] = json!("other");
        error(&data, "q", "corrupt-session", 503);
        data.get_mut("turn:old").unwrap()["requestId"] = json!("r");
        data.insert("conversation:child:other".into(), json!({"turnId":"old"}));
        error(&data, "q", "corrupt-session", 503);
    }

    #[test]
    fn unrelated_budget_attempt_payload_and_current_records_do_not_affect_response() {
        let mut data = records();
        let expected = response_view(&data, 7, "q").unwrap();
        for field in [
            "contextBudget",
            "maxOutputTokens",
            "messages",
            "historySource",
        ] {
            data.get_mut("request:q").unwrap()[field] = json!({"invalid":true});
        }
        for key in [
            "attempt:q:1",
            "request:unrelated",
            "current",
            "model:catalog",
        ] {
            data.insert(key.into(), json!({"invalid":true}));
        }
        assert_eq!(response_view(&data, 7, "q").unwrap(), expected);
        data.get_mut("request:q").unwrap()["requestRef"] = json!("q");
        assert_eq!(response_view(&data, 7, "q").unwrap(), expected);
    }
}
