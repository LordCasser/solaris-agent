//! Explicit main-turn references through the real Journal API; Session owns completion.

use super::*;
use crate::storage::Journal;
use std::collections::BTreeSet;

fn result(blocks: Value) -> Value {
    json!({"text":blocks_text(&blocks).unwrap(),"blocks":blocks,"stop":"stop"})
}

fn mixed() -> Value {
    result(json!([{"type":"reasoning","text":"私有🧠"},
        {"type":"text","text":""},{"type":"text","text":"é界\"\\\n"},
        {"type":"text","text":"🦀"},{"type":"reasoning","text":""}]))
}

fn large() -> Value {
    result(json!([{"type":"reasoning","text":"🧠"},
        {"type":"text","text":"界\"\\\n".repeat(75_000)}]))
}

fn request(response: &Value) -> Value {
    json!({"id":"request:r","value":{"requestRef":"r","purpose":"answer",
        "owner":{"submissionId":"input","turnId":"turn","conversationKey":"conversation:main"},
        "historySource":{"conversationKey":"conversation:main","conversationId":"opaque-original-cid"},
        "result":response}})
}

fn turn(response: &Value) -> Value {
    json!({"id":"turn:turn","value":{"turnId":"turn","requestId":"input",
        "status":"completed","responseRef":"r","output":response["text"],
        "createdAt":"then","finishedAt":"now","unknown":{"keep":[null,2,1]},
        "blocks":{"business":"opaque"}}})
}

fn rows(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn write_rows(path: &Path, rows: &[Value], newline: bool) {
    let mut bytes = rows
        .iter()
        .map(|row| serde_json::to_string(row).unwrap())
        .collect::<Vec<_>>()
        .join("\n")
        .into_bytes();
    if newline {
        bytes.push(b'\n');
    }
    fs::write(path, bytes).unwrap();
}

fn assert_corrupt(path: &Path) {
    let bytes = fs::read(path).unwrap();
    let error = Journal::open(path)
        .err()
        .expect("corrupt reference must reject open");
    assert_eq!(
        (error.code.as_str(), error.status),
        ("corrupt-session", 503)
    );
    assert_eq!(fs::read(path).unwrap(), bytes);
}

fn assert_rejected(journal: &mut Journal, path: &Path, changes: &[Value]) {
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
        ("corrupt-session", 503)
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
fn terminal_inline_empty_mixed_same_batch_both_orders_without_message_or_input() {
    for response in [
        result(json!([])),
        result(json!([{"type":"reasoning","text":"only"}])),
        mixed(),
    ] {
        for reverse in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut journal = Journal::open(&path).unwrap();
            let original = turn(&response);
            let mut changes = vec![
                request(&response),
                original.clone(),
                json!({"id":"conversation:main","value":{"conversationId":"latest-different"}}),
            ];
            if reverse {
                changes.reverse();
            }
            let untouched = changes.clone();
            journal.append(&changes).unwrap();
            assert_eq!(changes, untouched);
            let order: Vec<_> = changes
                .iter()
                .map(|change| change["id"].as_str().unwrap().to_owned())
                .collect();
            assert_eq!(journal.order(), order);
            let expected = journal.records().clone();
            let mut physical = original.clone();
            physical["value"].as_object_mut().unwrap().remove("output");
            let row = rows(&path).remove(0);
            assert_eq!(
                row["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|v| v["id"] == "turn:turn"),
                Some(&physical)
            );
            assert!(!directory.path().join("session.artifacts").exists());
            assert_eq!(
                journal.snapshot(Some(&BTreeSet::from([1])), Some(1)),
                expected
            );
            journal.close();
            let cold = Journal::open(&path).unwrap();
            assert_eq!(cold.records(), &expected);
            assert_eq!(cold.order(), order);
            assert_eq!(
                cold.versions("turn:turn", None),
                vec![(1, original["value"].clone())]
            );
        }
    }
}

#[test]
fn terminal_bad_output_rejects_before_large_body_io_in_both_orders() {
    let response = large();
    for reverse in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let mut bad = turn(&response);
        bad["value"]["output"] = Value::Null;
        let mut changes = vec![request(&response), bad];
        if reverse {
            changes.reverse();
        }
        let _failure = fail_body(BodyFailure::Write);
        assert_rejected(&mut journal, &path, &changes);
        assert_eq!(journal.seq(), 0);
        assert!(!directory.path().join("session.artifacts").exists());
    }
}

#[test]
fn terminal_cross_batch_revisions_preserve_full_history_and_independent_clones() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let first = mixed();
    journal.append(&[request(&first)]).unwrap();
    journal.append(&[turn(&first)]).unwrap();
    let old = journal.snapshot(None, Some(2));
    let mut next = result(json!([{"type":"text","text":"next"}]));
    let mut revised = turn(&next);
    revised["value"]["unknown"] = json!({"keep":[3,null]});
    journal.append(&[revised.clone(), request(&next)]).unwrap();
    let latest = journal.snapshot(None, None);
    let versions = journal.versions("turn:turn", None);
    assert_eq!(
        versions,
        vec![
            (2, turn(&first)["value"].clone()),
            (3, revised["value"].clone())
        ]
    );
    assert_eq!(journal.snapshot(Some(&BTreeSet::from([1, 2])), None), old);
    assert_eq!(journal.snapshot(Some(&BTreeSet::from([3])), None), latest);
    let mut cloned_versions = journal.versions("turn:turn", None);
    cloned_versions[0].1["unknown"]["keep"][0] = json!(99);
    let mut cloned_snapshot = journal.snapshot(None, None);
    cloned_snapshot.get_mut("turn:turn").unwrap()["output"] = json!("mutated");
    revised["value"]["output"] = json!("caller mutation");
    next["text"] = json!("caller mutation");
    assert_eq!(journal.snapshot(None, Some(2)), old);
    assert_eq!(journal.records(), &latest);
    assert_eq!(journal.versions("turn:turn", Some(2)), versions[..1]);
    let bytes = fs::read(&path).unwrap();
    journal.close();
    assert_eq!(journal.versions("turn:turn", None), versions);
    let cold = Journal::open(&path).unwrap();
    assert_eq!(cold.seq(), 3);
    assert_eq!(cold.records(), &latest);
    assert_eq!(cold.snapshot(None, Some(2)), old);
    assert_eq!(cold.versions("turn:turn", None), versions);
    assert_eq!(cold.order(), journal.order());
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn terminal_large_unicode_single_artifact_and_zero_query_or_reference_append_io() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let response = large();
    assert_eq!(response["text"].as_str().unwrap().chars().count(), 300_000);
    let changes = vec![turn(&response), request(&response)];
    assert!(serde_json::to_vec(&changes).unwrap().len() > 1024 * 1024);
    journal.append(&changes).unwrap();
    let physical = rows(&path);
    assert!(physical[0]["changes"][0]["value"].get("output").is_none());
    let descriptor = &physical[0]["changes"][1]["value"]["resultBody"];
    let body = fs::read(body_path(
        &path,
        descriptor["artifactRef"].as_str().unwrap(),
    ))
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"blocks":response["blocks"]})
    );
    assert_eq!(body.len() as u64, descriptor["bytes"].as_u64().unwrap());
    let artifact_dir = directory.path().join("session.artifacts");
    assert_eq!(fs::read_dir(&artifact_dir).unwrap().count(), 1);
    journal.close();
    let mut cold = Journal::open(&path).unwrap();
    let expected = cold.snapshot(None, None);
    let versions = cold.versions("turn:turn", None);
    let hidden = directory.path().join("hidden-artifacts");
    fs::rename(&artifact_dir, &hidden).unwrap();
    assert_eq!(cold.records(), &expected);
    assert_eq!(cold.snapshot(None, None), expected);
    assert_eq!(cold.versions("turn:turn", None), versions);
    let mut later = turn(&response);
    later["value"]["finishedAt"] = json!("later");
    {
        let _failure = fail_body(BodyFailure::Write);
        cold.append(&[later.clone()]).unwrap();
    }
    assert!(!artifact_dir.exists());
    assert_eq!(cold.records()["turn:turn"], later["value"]);
    let latest = cold.snapshot(None, None);
    cold.close();
    assert_eq!(cold.snapshot(None, Some(1)), expected);
    assert_corrupt(&path);
    fs::rename(hidden, &artifact_dir).unwrap();
    let reopened = Journal::open(&path).unwrap();
    assert_eq!(reopened.records(), &latest);
    assert_eq!(reopened.versions("turn:turn", None).len(), 2);
    assert_eq!(fs::read_dir(artifact_dir).unwrap().count(), 1);
    for row in rows(&path) {
        assert!(serde_json::to_vec(&row).unwrap().len() + 1 < 1024 * 1024);
    }
}

fn invalid_batches(response: &Value) -> Vec<Vec<Value>> {
    let mut cases = Vec::new();
    for (field, values) in [
        (
            "responseRef",
            vec![
                Value::Null,
                json!(""),
                json!(false),
                json!({}),
                json!("missing"),
            ],
        ),
        (
            "turnId",
            vec![Value::Null, json!(""), json!(3), json!("other")],
        ),
        (
            "requestId",
            vec![Value::Null, json!(""), json!([]), json!("other")],
        ),
        (
            "status",
            vec![
                Value::Null,
                json!("running"),
                json!("failed"),
                json!("cancelled"),
                json!(false),
            ],
        ),
        (
            "output",
            vec![
                Value::Null,
                json!("wrong"),
                json!(false),
                json!(3),
                json!({}),
                json!([]),
            ],
        ),
    ] {
        for value in values {
            let mut bad = turn(response);
            bad["value"][field] = value;
            cases.push(vec![request(response), bad]);
        }
    }
    for field in ["turnId", "requestId", "status", "output"] {
        let mut bad = turn(response);
        bad["value"].as_object_mut().unwrap().remove(field);
        cases.push(vec![request(response), bad]);
    }
    for id in ["turn:", "turn:other", "turn:turn:extra"] {
        let mut bad = turn(response);
        bad["id"] = json!(id);
        cases.push(vec![request(response), bad]);
    }
    for field in ["purpose", "requestRef"] {
        for value in [Value::Null, json!("other"), json!(false)] {
            let mut bad = request(response);
            bad["value"][field] = value;
            cases.push(vec![bad, turn(response)]);
        }
    }
    for purpose in ["ask", "summary"] {
        let mut bad = request(response);
        bad["value"]["purpose"] = json!(purpose);
        cases.push(vec![bad, turn(response)]);
    }
    for (section, fields) in [
        ("owner", vec!["submissionId", "turnId", "conversationKey"]),
        ("historySource", vec!["conversationKey", "conversationId"]),
    ] {
        for field in fields {
            let mut values = vec![Value::Null, json!(""), json!(false), json!({})];
            if field != "conversationId" {
                values.push(json!("other"));
            }
            for value in values {
                let mut bad = request(response);
                bad["value"][section][field] = value;
                cases.push(vec![bad, turn(response)]);
            }
            let mut bad = request(response);
            bad["value"][section].as_object_mut().unwrap().remove(field);
            cases.push(vec![bad, turn(response)]);
        }
    }
    for section in ["owner", "historySource"] {
        for value in [Value::Null, json!(false), json!([])] {
            let mut bad = request(response);
            bad["value"][section] = value;
            cases.push(vec![bad, turn(response)]);
        }
    }
    for stop in [
        json!("tools"),
        json!("length"),
        json!("invalid"),
        Value::Null,
        json!(false),
    ] {
        let mut bad = request(response);
        bad["value"]["result"]["stop"] = stop;
        cases.push(vec![bad, turn(response)]);
    }
    for result in [
        Value::Null,
        json!({}),
        json!(false),
        json!({"text":"forged","blocks":[],"stop":"stop"}),
        json!({"text":"","blocks":[],"stop":"stop","extra":null}),
    ] {
        let mut bad = request(response);
        bad["value"]["result"] = result;
        cases.push(vec![bad, turn(response)]);
    }
    let mut missing = request(response);
    missing["value"].as_object_mut().unwrap().remove("result");
    cases.push(vec![missing, turn(response)]);
    cases.push(vec![turn(response)]);
    // Equal text from another request cannot override the original turn/input identity.
    let mut forged = request(response);
    forged["id"] = json!("request:other");
    forged["value"]["requestRef"] = json!("other");
    forged["value"]["owner"]["submissionId"] = json!("another-input");
    let mut wrong = turn(response);
    wrong["value"]["responseRef"] = json!("other");
    cases.push(vec![request(response), forged, wrong]);
    cases
}

#[test]
fn terminal_all_bad_identities_status_stop_and_outputs_reject_whole_candidate_before_io() {
    let response = large();
    let cases = invalid_batches(&response);
    for (index, changes) in cases.iter().enumerate() {
        for reverse in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut journal = Journal::open(&path).unwrap();
            journal
                .append(&[json!({"id":"prior","value":{"keep":index}})])
                .unwrap();
            let mut batch = changes.clone();
            if reverse {
                batch.reverse();
            }
            let _failure = fail_body(BodyFailure::Write);
            assert_rejected(&mut journal, &path, &batch);
            assert!(!directory.path().join("session.artifacts").exists());
            journal
                .append(&[json!({"id":"failed-small","value":true})])
                .unwrap();
        }
    }
}

#[test]
fn terminal_physical_bad_refs_owner_status_stop_and_residual_output_preserve_lf_and_tail_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.jsonl");
    let mut journal = Journal::open(&source).unwrap();
    journal
        .append(&[turn(&mixed()), request(&mixed())])
        .unwrap();
    journal.close();
    let original = rows(&source).remove(0);
    let mut cases = Vec::new();
    for (field, values) in [
        (
            "output",
            vec![
                Value::Null,
                json!(""),
                mixed()["text"].clone(),
                json!(false),
            ],
        ),
        (
            "responseRef",
            vec![Value::Null, json!(""), json!(false), json!("missing")],
        ),
        (
            "status",
            vec![
                Value::Null,
                json!("running"),
                json!("failed"),
                json!("cancelled"),
            ],
        ),
        (
            "turnId",
            vec![Value::Null, json!(""), json!(false), json!("other")],
        ),
        (
            "requestId",
            vec![Value::Null, json!(""), json!(false), json!("other")],
        ),
    ] {
        for value in values {
            let mut bad = original.clone();
            bad["changes"][0]["value"][field] = value;
            cases.push(bad);
        }
    }
    for field in ["status", "turnId", "requestId"] {
        let mut bad = original.clone();
        bad["changes"][0]["value"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        cases.push(bad);
    }
    for id in ["turn:", "turn:other", "turn:turn:extra"] {
        let mut bad = original.clone();
        bad["changes"][0]["id"] = json!(id);
        cases.push(bad);
    }
    for (section, fields) in [
        ("owner", vec!["submissionId", "turnId", "conversationKey"]),
        ("historySource", vec!["conversationKey", "conversationId"]),
    ] {
        for field in fields {
            let mut values = vec![Value::Null, json!(""), json!(false)];
            if field != "conversationId" {
                values.push(json!("other"));
            }
            for value in values {
                let mut bad = original.clone();
                bad["changes"][1]["value"][section][field] = value;
                cases.push(bad);
            }
            let mut bad = original.clone();
            bad["changes"][1]["value"][section]
                .as_object_mut()
                .unwrap()
                .remove(field);
            cases.push(bad);
        }
    }
    for (field, value) in [
        ("purpose", json!("ask")),
        ("purpose", json!("summary")),
        ("requestRef", json!("other")),
    ] {
        let mut bad = original.clone();
        bad["changes"][1]["value"][field] = value;
        cases.push(bad);
    }
    for stop in [json!("tools"), json!("length"), Value::Null, json!(false)] {
        let mut bad = original.clone();
        bad["changes"][1]["value"]["result"]["stop"] = stop;
        cases.push(bad);
    }
    for newline in [false, true] {
        for bad in &cases {
            let path = directory.path().join("damaged.jsonl");
            write_rows(&path, std::slice::from_ref(bad), newline);
            assert_corrupt(&path);
        }
    }
}

#[test]
fn terminal_large_complete_tail_repairs_only_after_hydration_and_torn_outer_truncates() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    journal
        .append(&[json!({"id":"prior","value":true})])
        .unwrap();
    journal
        .append(&[turn(&large()), request(&large())])
        .unwrap();
    let expected = journal.snapshot(None, None);
    let versions = journal.versions("turn:turn", None);
    let order = journal.order().to_vec();
    journal.close();
    let bytes = fs::read(&path).unwrap();
    fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.seq(), 2);
    assert_eq!(cold.records(), &expected);
    assert_eq!(cold.versions("turn:turn", None), versions);
    assert_eq!(cold.order(), order);
    assert_eq!(fs::read(&path).unwrap(), bytes);
    cold.close();
    fs::write(&path, [bytes.as_slice(), b"{\"version\":1"].concat()).unwrap();
    let reopened = Journal::open(&path).unwrap();
    assert_eq!(reopened.records(), &expected);
    assert_eq!(reopened.seq(), 2);
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn terminal_legacy_other_records_and_deep_business_json_remain_opaque() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let fake = json!({"responseRef":null,"turnId":false,"status":"failed","output":12});
    let mut legacy = turn(&mixed());
    legacy["value"]
        .as_object_mut()
        .unwrap()
        .remove("responseRef");
    legacy["value"]["output"] = json!({"legacy":true});
    let changes = vec![
        legacy,
        json!({"id":"business","value":fake}),
        json!({"id":"input:opaque","value":fake}),
        json!({"id":"turn:deep","value":{"nested":fake,"requests":[fake]}}),
        json!({"id":"request:opaque","value":{"nested":fake,"messages":[{"role":"user","content":fake.to_string()}]}}),
        json!({"id":"turn:scalar","value":false}),
    ];
    journal.append(&changes).unwrap();
    assert_eq!(rows(&path)[0]["changes"], json!(changes));
    let expected = journal.records().clone();
    journal.close();
    assert_eq!(Journal::open(&path).unwrap().records(), &expected);
}

#[test]
fn terminal_body_failure_allows_small_failure_and_original_physical_line_cap_holds() {
    for failure in [BodyFailure::Write, BodyFailure::Sync] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        {
            let _failure = fail_body(failure);
            assert_eq!(
                journal
                    .append(&[turn(&large()), request(&large())])
                    .unwrap_err()
                    .code,
                "storage-failed"
            );
        }
        assert_eq!(journal.seq(), 0);
        assert!(journal.records().is_empty());
        assert!(journal.snapshot(None, None).is_empty());
        assert!(journal.versions("turn:turn", None).is_empty());
        assert!(journal.order().is_empty());
        assert!(fs::read(&path).unwrap().is_empty());
        let artifact_dir = directory.path().join("session.artifacts");
        assert_eq!(fs::read_dir(&artifact_dir).unwrap().count(), 0);
        journal
            .append(&[
                json!({"id":"turn:turn","value":{"status":"failed","error":"storage-failed"}}),
            ])
            .unwrap();
        journal.close();
        assert_eq!(Journal::open(&path).unwrap().seq(), 1);
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let mut oversized = turn(&mixed());
    oversized["value"]["metadata"] = json!("x".repeat(1024 * 1024));
    assert_eq!(
        journal
            .append(&[request(&mixed()), oversized])
            .unwrap_err()
            .code,
        "record-too-large"
    );
    assert_eq!(journal.seq(), 0);
    assert!(journal.records().is_empty());
    assert!(journal.order().is_empty());
    assert!(journal.snapshot(None, None).is_empty());
    assert!(journal.versions("turn:turn", None).is_empty());
    assert!(fs::read(&path).unwrap().is_empty());
    assert!(!directory.path().join("session.artifacts").exists());
    journal
        .append(&[request(&mixed()), turn(&mixed())])
        .unwrap();
    assert_eq!(journal.seq(), 1);
}
