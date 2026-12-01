//! Frozen `request.messages` references bound to orthogonal `conv:<cid>:msg:<index>` records.

use super::*;
use crate::storage::Journal;
use std::collections::BTreeSet;

const ORIGINAL: &str = "conv:main:msg:2";

fn result() -> Value {
    let blocks = json!([
        {"type":"reasoning","text":"私有🧠\n"},
        {"type":"text","text":""},
        {"type":"text","text":"A\"\\\n"},
        {"type":"text","text":"é界🦀"},
        {"type":"reasoning","text":""}
    ]);
    json!({"text":blocks_text(&blocks).unwrap(),"blocks":blocks,"stop":"tools"})
}

fn large_result() -> Value {
    let text = "界\"\\\n".repeat(75_000);
    json!({"text":text,"blocks":[
        {"type":"reasoning","text":"before 🧠"},
        {"type":"text","text":""},
        {"type":"text","text":text},
        {"type":"reasoning","text":""}
    ],"stop":"tools"})
}

fn original_request(result: &Value) -> Value {
    json!({"id":"request:original","value":{
        "requestRef":"original",
        "purpose":"answer",
        "owner":{"conversationId":"main","turnId":"turn-1"},
        "model":"provider/model",
        "result":result
    }})
}

fn original_message(result: &Value) -> Value {
    json!({"id":ORIGINAL,"value":{
        "index":2,
        "role":"assistant",
        "turnId":"turn-1",
        "responseRef":"original",
        "content":result["text"],
        "blocks":result["blocks"],
        "createdAt":"original-time",
        "toolCalls":[{"id":"provider-call","name":"fetch","arguments":"{\"x\":1}"}],
        "future":{"null":null,"false":false,"list":[0,null,false]}
    }})
}

fn payload_request(reference: &str, message: &Value) -> Value {
    json!({"id":format!("request:{reference}"),"value":{
        "requestRef":reference,
        "purpose":"answer",
        "owner":{"conversationId":"main","turnId":"turn-2"},
        "model":"provider/model",
        "maxOutputTokens":200,
        "messages":[
            {"role":"system","content":"fence"},
            message,
            {"role":"tool","content":"receipt","callId":"provider-call"}
        ],
        "unknown":{"keep":true}
    }})
}

fn rows(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn without_body(value: &Value) -> Value {
    let mut copy = value.clone();
    let object = copy.as_object_mut().unwrap();
    object.remove("content");
    object.remove("blocks");
    copy
}

fn assert_cold_unchanged(path: &Path) {
    let bytes = fs::read(path).unwrap();
    let error = Journal::open(path)
        .err()
        .expect("damaged complete batch must reject");
    assert_eq!(
        (error.code.as_str(), error.status),
        ("corrupt-session", 503)
    );
    assert_eq!(fs::read(path).unwrap(), bytes);
}

fn assert_rejected(journal: &mut Journal, path: &Path, changes: &[Value], label: &str) {
    let seq = journal.seq();
    let snapshot = journal.snapshot_checked(None, None).unwrap();
    let order = journal.order().to_vec();
    let versions: Vec<_> = order
        .iter()
        .map(|id| (id.clone(), journal.versions(id, None).unwrap()))
        .collect();
    let bytes = fs::read(path).unwrap();
    let error = journal.append(changes).err().expect(label);
    assert_eq!(
        (error.code.as_str(), error.status),
        ("corrupt-session", 503),
        "{label}"
    );
    assert_eq!(journal.seq(), seq, "{label}");
    assert_eq!(journal.all_records().unwrap(), snapshot, "{label}");
    assert_eq!(
        journal.snapshot_checked(None, None).unwrap(),
        snapshot,
        "{label}"
    );
    assert_eq!(journal.order(), order, "{label}");
    for (id, expected) in versions {
        assert_eq!(
            journal.versions(&id, None).unwrap(),
            expected,
            "{label}: {id}"
        );
    }
    assert_eq!(fs::read(path).unwrap(), bytes, "{label}");
}

#[test]
fn payload_same_batch_both_orders_and_own_result_restore_exact_logical_values() {
    for reverse in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let response = result();
        let original = original_message(&response);
        let mut next = payload_request("next", &original["value"]);
        next["value"]["result"] = json!({"text":"new answer","blocks":[{"type":"text","text":"new answer"}],"stop":"stop"});
        let mut changes = vec![original_request(&response), original.clone(), next.clone()];
        if reverse {
            changes.reverse();
        }
        let input = changes.clone();
        journal.append(&changes).unwrap();
        assert_eq!(changes, input);
        let expected: BTreeMap<_, _> = changes
            .iter()
            .map(|change| {
                (
                    change["id"].as_str().unwrap().to_owned(),
                    change["value"].clone(),
                )
            })
            .collect();
        let order: Vec<_> = changes
            .iter()
            .map(|change| change["id"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(journal.all_records().unwrap(), expected);
        assert_eq!(journal.order(), order);
        let physical = rows(&path);
        let encoded = physical[0]["changes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|change| change["id"] == "request:next")
            .unwrap();
        assert_eq!(
            encoded["value"]["messages"][1],
            without_body(&original["value"])
        );
        assert!(encoded["value"]["result"].get("text").is_none());
        assert_eq!(
            encoded["value"]["result"]["blocks"],
            next["value"]["result"]["blocks"]
        );
        assert_eq!(
            journal
                .snapshot_checked(Some(&BTreeSet::from([1])), Some(1))
                .unwrap(),
            expected
        );
        journal.close();
        let mut cold = Journal::open(&path).unwrap();
        assert_eq!(cold.all_records().unwrap(), expected);
        assert_eq!(cold.order(), order);
        assert_eq!(
            cold.versions("request:next", None).unwrap(),
            vec![(1, next["value"].clone())]
        );
        assert_eq!(cold.snapshot_checked(None, None).unwrap(), expected);
    }
}

#[test]
fn payload_cross_batch_revisions_and_large_body_deduplicate_without_extra_artifact_io() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let big = large_result();
    let original = original_message(&big);
    journal
        .append(&[original_request(&big), original.clone()])
        .unwrap();
    let next = payload_request("next", &original["value"]);
    {
        let _failure = fail_body(BodyFailure::Write);
        journal.append(&[next.clone()]).unwrap();
    }
    let artifact_dir = directory.path().join("session.artifacts");
    assert_eq!(fs::read_dir(&artifact_dir).unwrap().count(), 1);
    let expected = journal.all_records().unwrap();
    journal.close();

    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.all_records().unwrap(), expected);
    assert_eq!(
        cold.versions("request:next", None).unwrap(),
        vec![(2, next["value"].clone())]
    );
}

#[test]
fn payload_nested_identity_body_and_metadata_damage_reject_before_body_io() {
    let big = large_result();
    let orig_req = original_request(&big);
    let orig_msg = original_message(&big);
    let valid_next = payload_request("next", &orig_msg["value"]);

    let mut wrong_owner = valid_next.clone();
    wrong_owner["value"]["owner"]["conversationId"] = json!("other-conv");

    let mut missing_owner = valid_next.clone();
    missing_owner["value"]["owner"] = json!({});

    let mut wrong_meta = valid_next.clone();
    wrong_meta["value"]["messages"][1]["createdAt"] = json!("forged-time");

    let mut wrong_body = valid_next.clone();
    wrong_body["value"]["messages"][1]["content"] = json!("forged-body");

    let mut wrong_idx = valid_next.clone();
    wrong_idx["value"]["messages"][1]["index"] = json!(99);

    for (label, bad_req) in [
        ("wrong_owner", wrong_owner),
        ("missing_owner", missing_owner),
        ("wrong_meta", wrong_meta),
        ("wrong_body", wrong_body),
        ("wrong_idx", wrong_idx),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let _failure = fail_body(BodyFailure::Write);
        assert_rejected(
            &mut journal,
            &path,
            &[orig_req.clone(), orig_msg.clone(), bad_req],
            label,
        );
        assert!(!directory.path().join("session.artifacts").exists(), "{label}");
    }
}

#[test]
fn payload_physical_residual_body_rejects_cold_open() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let response = result();
    let original = original_message(&response);
    let next = payload_request("next", &original["value"]);
    journal
        .append(&[original_request(&response), original, next])
        .unwrap();
    journal.close();

    let mut physical = rows(&path);
    physical[0]["changes"][2]["value"]["messages"][1]["content"] = json!("residual");
    fs::write(&path, format!("{}\n", physical[0])).unwrap();
    assert_cold_unchanged(&path);
}
