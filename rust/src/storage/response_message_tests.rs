//! Original assistant-message references exercised through the real Journal boundary.

use super::*;
use crate::storage::Journal;
use std::collections::BTreeSet;

fn response() -> Value {
    let blocks = json!([
        {"type":"reasoning","text":"私有🧠\n"},
        {"type":"text","text":""},
        {"type":"text","text":"A\"\\\n"},
        {"type":"text","text":"é界🦀"},
        {"type":"reasoning","text":""}
    ]);
    json!({"text":blocks_text(&blocks).unwrap(),"blocks":blocks,"stop":"stop"})
}

fn large_response() -> Value {
    let text = "界\"\\\n".repeat(75_000);
    let blocks = json!([{"type":"reasoning","text":"🧠"},
        {"type":"text","text":text}, {"type":"text","text":""}]);
    json!({"text":text,"blocks":blocks,"stop":"stop"})
}

fn request(result: &Value) -> Value {
    json!({"id":"request:r","value":{
        "requestRef":"r","purpose":"answer","origin":"conversation-turn",
        "owner":{"submissionId":"input","turnId":"turn","conversationKey":"conversation:main"},
        "historySource":{"conversationKey":"conversation:main","conversationId":"opaque-old"},
        "result":result
    }})
}

fn message(result: &Value) -> Value {
    json!({"id":"message:opaque-old:2","value":{
        "index":2,"role":"assistant","turnId":"turn","requestId":"input",
        "responseRef":"r","content":result["text"],"blocks":result["blocks"],
        "createdAt":"then","toolCalls":[{"id":"call","arguments":"{\"x\":1}"}],
        "callRef":"original-call","unknown":{"keep":[1,null]}
    }})
}

fn rows(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn assert_physical_message(change: &Value, original: &Value) {
    let mut expected = original.clone();
    expected["value"].as_object_mut().unwrap().remove("content");
    expected["value"].as_object_mut().unwrap().remove("blocks");
    assert_eq!(change, &expected);
}

fn assert_rejected_unchanged(journal: &mut Journal, path: &Path, changes: &[Value]) {
    let seq = journal.seq();
    let records = journal.records().clone();
    let order = journal.order().to_vec();
    let snapshot = journal.snapshot(None, None);
    let versions: Vec<_> = order
        .iter()
        .map(|id| (id.clone(), journal.versions(id, None)))
        .collect();
    let bytes = fs::read(path).unwrap();
    let error = journal.append(changes).unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("corrupt-session", 503),
        "{changes:?}"
    );
    assert_eq!(journal.seq(), seq);
    assert_eq!(journal.records(), &records);
    assert_eq!(journal.order(), order);
    assert_eq!(journal.snapshot(None, None), snapshot);
    for (id, prior) in versions {
        assert_eq!(journal.versions(&id, None), prior);
    }
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn message_same_batch_both_orders_preserve_full_logic_metadata_and_order() {
    for reverse in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let result = response();
        let original = message(&result);
        let mut changes = vec![request(&result), original.clone()];
        if reverse {
            changes.reverse();
        }
        let untouched = changes.clone();
        journal.append(&changes).unwrap();
        assert_eq!(changes, untouched);
        let expected: BTreeMap<_, _> = changes
            .iter()
            .map(|v| (v["id"].as_str().unwrap().to_owned(), v["value"].clone()))
            .collect();
        assert_eq!(journal.records(), &expected);
        let order: Vec<_> = changes
            .iter()
            .map(|v| v["id"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(journal.order(), order);
        assert_eq!(
            journal.snapshot(Some(&BTreeSet::from([1])), Some(1)),
            expected
        );
        let physical = rows(&path);
        assert_physical_message(
            physical[0]["changes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|v| v["id"] == original["id"])
                .unwrap(),
            &original,
        );
        journal.close();
        let cold = Journal::open(&path).unwrap();
        assert_eq!(cold.records(), &expected);
        assert_eq!(cold.order(), order);
        assert_eq!(
            cold.versions("message:opaque-old:2", None),
            vec![(1, original["value"].clone())]
        );
    }
}

#[test]
fn message_cross_batch_revisions_keep_old_snapshots_versions_and_clones() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let first = response();
    journal.append(&[request(&first)]).unwrap();
    journal.append(&[message(&first)]).unwrap();
    let old = journal.snapshot(None, Some(2));
    let mut next = first.clone();
    next["blocks"][0]["text"] = json!("different reasoning, same text");
    journal.append(&[message(&next), request(&next)]).unwrap();
    let latest = journal.snapshot(None, None);
    let versions = journal.versions("message:opaque-old:2", None);
    assert_eq!(
        versions,
        vec![
            (2, message(&first)["value"].clone()),
            (3, message(&next)["value"].clone())
        ]
    );
    let mut copy = versions.clone();
    copy[0].1["blocks"][0]["text"] = json!("mutated clone");
    assert_eq!(journal.snapshot(None, Some(2)), old);
    assert_eq!(
        journal.versions("message:opaque-old:2", Some(2)),
        versions[..1]
    );
    assert_eq!(journal.snapshot(Some(&BTreeSet::from([3])), None), latest);
    journal.close();
    let cold = Journal::open(&path).unwrap();
    assert_eq!(cold.snapshot(None, Some(2)), old);
    assert_eq!(cold.snapshot(None, None), latest);
    assert_eq!(cold.versions("message:opaque-old:2", None), versions);
    assert_eq!(cold.order(), journal.order());
}

#[test]
fn message_original_cid_survives_latest_same_key_conversation_replacement() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let result = response();
    journal
        .append(&[
            request(&result),
            json!({"id":"conversation:main","value":{"conversationId":"opaque-new"}}),
        ])
        .unwrap();
    let mut original = message(&result);
    original["value"]
        .as_object_mut()
        .unwrap()
        .remove("requestId");
    journal.append(&[original.clone()]).unwrap();
    let mut rebound = original.clone();
    rebound["id"] = json!("message:opaque-new:2");
    assert_rejected_unchanged(&mut journal, &path, &[rebound]);
    journal.close();
    assert_eq!(
        Journal::open(&path).unwrap().records()["message:opaque-old:2"],
        original["value"]
    );
}

#[test]
fn message_large_unicode_one_artifact_no_query_or_reference_append_body_io() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let result = large_response();
    assert_eq!(result["text"].as_str().unwrap().chars().count(), 300_000);
    let original = message(&result);
    journal
        .append(&[original.clone(), request(&result)])
        .unwrap();
    let physical = rows(&path);
    assert_physical_message(&physical[0]["changes"][0], &original);
    let artifact_dir = directory.path().join("session.artifacts");
    assert_eq!(fs::read_dir(&artifact_dir).unwrap().count(), 1);
    let descriptor = &physical[0]["changes"][1]["value"]["resultBody"];
    let body = fs::read(body_path(
        &path,
        descriptor["artifactRef"].as_str().unwrap(),
    ))
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"blocks":result["blocks"]})
    );
    journal.close();
    let mut cold = Journal::open(&path).unwrap();
    let expected = cold.snapshot(None, None);
    let versions = cold.versions("message:opaque-old:2", None);
    let hidden = directory.path().join("hidden-artifacts");
    fs::rename(&artifact_dir, &hidden).unwrap();
    assert_eq!(cold.snapshot(None, None), expected);
    assert_eq!(cold.versions("message:opaque-old:2", None), versions);
    let _failure = fail_body(BodyFailure::Write);
    let mut later = original.clone();
    later["id"] = json!("message:opaque-old:3");
    later["value"]["index"] = json!(3);
    cold.append(&[later.clone()]).unwrap();
    assert_eq!(cold.records()["message:opaque-old:3"], later["value"]);
    assert!(!artifact_dir.exists());
    cold.close();
    let before = fs::read(&path).unwrap();
    assert_eq!(Journal::open(&path).err().unwrap().code, "corrupt-session");
    assert_eq!(fs::read(&path).unwrap(), before);
    fs::rename(hidden, &artifact_dir).unwrap();
    let reopened = Journal::open(&path).unwrap();
    assert_eq!(
        reopened.records()["message:opaque-old:2"],
        original["value"]
    );
    assert_eq!(reopened.records()["message:opaque-old:3"], later["value"]);
    for line in before
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        assert!(line.len() + 1 < 1024 * 1024);
    }
    assert_eq!(fs::read_dir(artifact_dir).unwrap().count(), 1);
}

#[test]
fn message_invalid_identity_and_body_reject_entire_batch_before_any_artifact_io() {
    let result = large_response();
    let valid_request = request(&result);
    let valid_message = message(&result);
    let mut cases = Vec::new();
    for (field, value) in [
        ("responseRef", json!("missing")),
        ("responseRef", json!("")),
        ("responseRef", Value::Null),
        ("turnId", json!("other")),
        ("turnId", json!("")),
        ("requestId", json!("other")),
        ("requestId", Value::Null),
        ("index", json!(-1)),
        ("index", json!(2.0)),
        ("index", json!(true)),
        ("index", json!(MAX_SAFE_INTEGER + 1)),
        ("role", json!("user")),
        ("role", json!("tool")),
        ("role", json!("system")),
        ("content", json!("wrong")),
        ("content", Value::Null),
        ("blocks", json!([])),
    ] {
        let mut bad = valid_message.clone();
        bad["value"][field] = value;
        cases.push(vec![valid_request.clone(), bad]);
    }
    for id in [
        "message:opaque-old:02",
        "message:opaque-old:2:2",
        "message::2",
        "message:opaque-new:2",
        "message:opaque-old:3",
    ] {
        let mut bad = valid_message.clone();
        bad["id"] = json!(id);
        cases.push(vec![valid_request.clone(), bad]);
    }
    for field in ["blocks", "content", "turnId", "index"] {
        let mut bad = valid_message.clone();
        bad["value"].as_object_mut().unwrap().remove(field);
        cases.push(vec![valid_request.clone(), bad]);
    }
    for (section, field, value) in [
        ("owner", "submissionId", json!("")),
        ("owner", "turnId", json!("")),
        ("owner", "conversationKey", json!("")),
        ("owner", "conversationKey", json!("conversation:other")),
        ("historySource", "conversationKey", json!("")),
        ("historySource", "conversationId", json!("")),
        ("historySource", "conversationId", json!(false)),
    ] {
        let mut bad = valid_request.clone();
        bad["value"][section][field] = value;
        cases.push(vec![bad, valid_message.clone()]);
    }
    for purpose in ["ask", "summary"] {
        let mut bad = valid_request.clone();
        bad["value"]["purpose"] = json!(purpose);
        cases.push(vec![bad, valid_message.clone()]);
    }
    for origin in ["generation", "investigation"] {
        let mut bad = valid_request.clone();
        bad["value"]["origin"] = json!(origin);
        bad["value"]["owner"] = json!({"submissionId":"input"});
        bad["value"]
            .as_object_mut()
            .unwrap()
            .remove("historySource");
        cases.push(vec![bad, valid_message.clone()]);
    }
    let mut bad = valid_request.clone();
    bad["value"]["requestRef"] = json!("other");
    cases.push(vec![bad, valid_message.clone()]);
    let mut bad = valid_request.clone();
    bad["value"]["result"]["text"] = json!("bad canonical");
    cases.push(vec![bad, valid_message.clone()]);
    for changes in cases {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        journal
            .append(&[json!({"id":"prior","value":{"keep":true}})])
            .unwrap();
        let _failure = fail_body(BodyFailure::Write);
        assert_rejected_unchanged(&mut journal, &path, &changes);
        assert!(!directory.path().join("session.artifacts").exists());
        journal
            .append(&[json!({"id":"cleanup","value":true})])
            .unwrap();
    }
}

#[test]
fn message_blocks_are_exact_ordered_including_empty_and_adjacent_blocks() {
    for blocks in [
        json!([]),
        json!([{"type":"reasoning","text":"only"}]),
        response()["blocks"].clone(),
    ] {
        let result = json!({"text":blocks_text(&blocks).unwrap(),"blocks":blocks,"stop":"stop"});
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        journal
            .append(&[request(&result), message(&result)])
            .unwrap();
        let mut bad = message(&result);
        bad["value"]["blocks"]
            .as_array_mut()
            .unwrap()
            .push(json!({"type":"text","text":""}));
        assert_rejected_unchanged(&mut journal, &path, &[bad]);
        if blocks.as_array().unwrap().len() > 1 {
            let mut reordered = message(&result);
            reordered["value"]["blocks"]
                .as_array_mut()
                .unwrap()
                .reverse();
            assert_rejected_unchanged(&mut journal, &path, &[reordered]);
        }
        journal.close();
        assert_eq!(
            Journal::open(&path).unwrap().records()["message:opaque-old:2"]["blocks"],
            blocks
        );
    }
}

#[test]
fn message_no_ref_and_unrelated_or_nested_business_values_remain_opaque() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let fake = json!({"role":"user","responseRef":"fakeRef","blocks":false,"content":12});
    let mut legacy = message(&response());
    legacy["value"]
        .as_object_mut()
        .unwrap()
        .remove("responseRef");
    legacy["value"]["blocks"] = json!(false);
    let nested_turn = json!({"id":"turn:opaque","value":{"nested":{"message":fake}}});
    // No first-level responseRef means no reference contract: any business shape stays opaque.
    let legacy_turn = json!({"id":"turn:legacy","value":{"status":"completed","output":[{"business":{"ref":"history"}}]}});
    let changes = vec![
        legacy.clone(),
        json!({"id":"business","value":fake}),
        json!({"id":"request:opaque","value":{"messages":[{"role":"assistant","blocks":false}],"nested":{"message":fake}}}),
        nested_turn.clone(),
        legacy_turn.clone(),
    ];
    journal.append(&changes).unwrap();
    assert_eq!(rows(&path)[0]["changes"], json!(changes));
    let expected = journal.snapshot(None, None);
    assert_eq!(journal.records()["message:opaque-old:2"]["blocks"], false);
    assert_eq!(
        journal.records()["request:opaque"]["nested"]["message"],
        fake
    );
    assert_eq!(journal.records()["business"], fake);
    assert_eq!(journal.records()["turn:opaque"]["nested"]["message"], fake);
    assert_eq!(journal.records()["turn:legacy"], legacy_turn["value"]);
    let bad = vec![
        json!({"id":"request:bad","value":{"messages":[fake]}}),
        json!({"id":"business:bad","value":{"keep":true}}),
    ];
    assert_rejected_unchanged(&mut journal, &path, &bad);
    // A first-level responseRef opts the turn into the explicit reference contract; its old fake
    // shape now rejects the batch without touching seq, bytes, order or versions.
    assert_rejected_unchanged(
        &mut journal,
        &path,
        &[
            json!({"id":"turn:bad","value":fake}),
            json!({"id":"business:marker","value":{"keep":true}}),
        ],
    );
    journal.close();
    assert_eq!(Journal::open(&path).unwrap().records(), &expected);
}

#[test]
fn message_physical_corruption_preserves_complete_tail_without_repair() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.jsonl");
    let mut journal = Journal::open(&source).unwrap();
    journal
        .append(&[message(&response()), request(&response())])
        .unwrap();
    journal.close();
    let original = rows(&source)[0].clone();
    let mut cases = Vec::new();
    for (field, value) in [
        ("content", Value::Null),
        ("blocks", Value::Null),
        ("responseRef", json!("other")),
        ("role", json!("user")),
        ("turnId", json!("other")),
        ("index", json!(3)),
        ("requestId", json!("other")),
    ] {
        let mut bad = original.clone();
        bad["changes"][0]["value"][field] = value;
        cases.push(bad);
    }
    let mut bad = original.clone();
    bad["changes"][1]["value"]["historySource"]["conversationId"] = json!("new");
    cases.push(bad);
    for newline in [true, false] {
        for bad in &cases {
            let path = directory.path().join("damaged.jsonl");
            let mut bytes = serde_json::to_vec(bad).unwrap();
            if newline {
                bytes.push(b'\n');
            }
            fs::write(&path, &bytes).unwrap();
            let error = Journal::open(&path).err().unwrap();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("corrupt-session", 503)
            );
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
    }
}

#[test]
fn message_newlineless_large_tail_hydrates_then_repairs_and_torn_outer_truncates() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    journal
        .append(&[json!({"id":"prior","value":true})])
        .unwrap();
    journal
        .append(&[message(&large_response()), request(&large_response())])
        .unwrap();
    let expected = journal.snapshot(None, None);
    let versions = journal.versions("message:opaque-old:2", None);
    let order = journal.order().to_vec();
    journal.close();
    let bytes = fs::read(&path).unwrap();
    fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.seq(), 2);
    assert_eq!(cold.snapshot(None, None), expected);
    assert_eq!(cold.versions("message:opaque-old:2", None), versions);
    assert_eq!(cold.order(), order);
    assert_eq!(fs::read(&path).unwrap(), bytes);
    cold.close();
    fs::write(&path, [bytes.as_slice(), b"{\"version\":1"].concat()).unwrap();
    let cold = Journal::open(&path).unwrap();
    assert_eq!(cold.seq(), 2);
    assert_eq!(cold.records(), &expected);
    assert_eq!(fs::read(&path).unwrap(), bytes);
}
