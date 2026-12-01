//! Orthogonal terminal turn (`conv:<cid>:turn:<tid>`) references through the Journal boundary.

use super::*;
use crate::storage::Journal;
use std::collections::BTreeSet;

const TURN_KEY: &str = "conv:main:turn:turn-1";

fn result(blocks: Value) -> Value {
    json!({"text":blocks_text(&blocks).unwrap(),"blocks":blocks,"stop":"stop"})
}

fn mixed() -> Value {
    result(json!([
        {"type":"reasoning","text":"私有🧠"},
        {"type":"text","text":""},
        {"type":"text","text":"é界\"\\\n"},
        {"type":"text","text":"🦀"},
        {"type":"reasoning","text":""}
    ]))
}

fn large() -> Value {
    result(json!([
        {"type":"reasoning","text":"🧠"},
        {"type":"text","text":"界\"\\\n".repeat(75_000)}
    ]))
}

fn request(response: &Value) -> Value {
    json!({"id":"request:r","value":{
        "requestRef":"r",
        "purpose":"answer",
        "owner":{"conversationId":"main","turnId":"turn-1"},
        "result":response
    }})
}

fn turn(response: &Value) -> Value {
    json!({"id":TURN_KEY,"value":{
        "conversationId":"main",
        "turnId":"turn-1",
        "status":"completed",
        "responseRef":"r",
        "output":response["text"],
        "createdAt":"then",
        "finishedAt":"now",
        "unknown":{"keep":[null,2,1]}
    }})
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
    let records = journal.all_records().unwrap();
    let order = journal.order().to_vec();
    let snapshot = journal.snapshot_checked(None, None).unwrap();
    let versions: Vec<_> = order
        .iter()
        .map(|id| (id.clone(), journal.versions(id, None).unwrap()))
        .collect();
    let bytes = fs::read(path).unwrap();
    let error = journal.append(changes).unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("corrupt-session", 503)
    );
    assert_eq!(journal.seq(), seq);
    assert_eq!(journal.all_records().unwrap(), records);
    assert_eq!(journal.order(), order);
    assert_eq!(journal.snapshot_checked(None, None).unwrap(), snapshot);
    for (id, prior) in versions {
        assert_eq!(journal.versions(&id, None).unwrap(), prior);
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
            let mut changes = vec![request(&response), original.clone()];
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
            let expected = journal.all_records().unwrap();
            let mut physical = original.clone();
            physical["value"].as_object_mut().unwrap().remove("output");
            let row = rows(&path).remove(0);
            assert_eq!(
                row["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|v| v["id"] == TURN_KEY),
                Some(&physical)
            );
            assert!(!directory.path().join("session.artifacts").exists());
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
                cold.versions(TURN_KEY, None).unwrap(),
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
    let old = journal.snapshot_checked(None, Some(2)).unwrap();
    let mut next = result(json!([{"type":"text","text":"next"}]));
    let mut revised = turn(&next);
    revised["value"]["unknown"] = json!({"keep":[3,null]});
    journal.append(&[revised.clone(), request(&next)]).unwrap();
    let latest = journal.snapshot_checked(None, None).unwrap();
    let versions = journal.versions(TURN_KEY, None).unwrap();
    assert_eq!(
        versions,
        vec![
            (2, turn(&first)["value"].clone()),
            (3, revised["value"].clone())
        ]
    );
    assert_eq!(
        journal
            .snapshot_checked(Some(&BTreeSet::from([1, 2])), None)
            .unwrap(),
        old
    );
    assert_eq!(
        journal
            .snapshot_checked(Some(&BTreeSet::from([3])), None)
            .unwrap(),
        latest
    );
    let mut cloned_versions = journal.versions(TURN_KEY, None).unwrap();
    cloned_versions[0].1["unknown"]["keep"][0] = json!(99);
    let mut cloned_snapshot = journal.snapshot_checked(None, None).unwrap();
    cloned_snapshot.get_mut(TURN_KEY).unwrap()["output"] = json!("mutated");
    revised["value"]["output"] = json!("caller mutation");
    next["text"] = json!("caller mutation");
    assert_eq!(journal.snapshot_checked(None, Some(2)).unwrap(), old);
    assert_eq!(journal.all_records().unwrap(), latest);
    assert_eq!(journal.versions(TURN_KEY, Some(2)).unwrap(), versions[..1]);
    let bytes = fs::read(&path).unwrap();
    let live_order = journal.order().to_vec();
    journal.close();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.seq(), 3);
    assert_eq!(cold.all_records().unwrap(), latest);
    assert_eq!(cold.snapshot_checked(None, Some(2)).unwrap(), old);
    assert_eq!(cold.versions(TURN_KEY, None).unwrap(), versions);
    assert_eq!(cold.order(), live_order);
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn terminal_large_unicode_single_artifact_and_zero_reference_append_write_io() {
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
    let expected = cold.snapshot_checked(None, None).unwrap();
    let mut later = turn(&response);
    later["value"]["finishedAt"] = json!("later");
    {
        let _failure = fail_body(BodyFailure::Write);
        cold.append(&[later.clone()]).unwrap();
    }
    assert_eq!(fs::read_dir(&artifact_dir).unwrap().count(), 1);
    assert_eq!(cold.all_records().unwrap()[TURN_KEY], later["value"]);
    let latest = cold.snapshot_checked(None, None).unwrap();
    assert_eq!(cold.snapshot_checked(None, Some(1)).unwrap(), expected);
    cold.close();

    let hidden = directory.path().join("hidden-artifacts");
    fs::rename(&artifact_dir, &hidden).unwrap();
    assert_corrupt(&path);
    fs::rename(hidden, &artifact_dir).unwrap();
    let mut reopened = Journal::open(&path).unwrap();
    assert_eq!(reopened.all_records().unwrap(), latest);
    assert_eq!(reopened.versions(TURN_KEY, None).unwrap().len(), 2);
    assert_eq!(fs::read_dir(artifact_dir).unwrap().count(), 1);
    for row in rows(&path) {
        assert!(serde_json::to_vec(&row).unwrap().len() + 1 < 1024 * 1024);
    }
}

#[test]
fn terminal_all_bad_identities_status_stop_and_outputs_reject_before_io() {
    let response = large();
    let mut stop_tools = response.clone();
    stop_tools["stop"] = json!("tools");

    let mut wrong_cid = turn(&response);
    wrong_cid["value"]["conversationId"] = json!("other");

    let mut wrong_tid = turn(&response);
    wrong_tid["value"]["turnId"] = json!("other-turn");

    let mut bad_status = turn(&response);
    bad_status["value"]["status"] = json!("running");

    let mut bad_ref = turn(&response);
    bad_ref["value"]["responseRef"] = json!("missing");

    let mut bad_out = turn(&response);
    bad_out["value"]["output"] = json!("tampered");

    for changes in [
        vec![request(&stop_tools), turn(&stop_tools)],
        vec![request(&response), wrong_cid],
        vec![request(&response), wrong_tid],
        vec![request(&response), bad_status],
        vec![request(&response), bad_ref],
        vec![request(&response), bad_out],
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let _failure = fail_body(BodyFailure::Write);
        assert_rejected(&mut journal, &path, &changes);
        assert_eq!(journal.seq(), 0);
        assert!(!directory.path().join("session.artifacts").exists());
    }
}

#[test]
fn terminal_complete_tail_repairs_only_after_hydration_and_residual_output_rejects() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let response = mixed();
    journal.append(&[request(&response), turn(&response)]).unwrap();
    journal.close();

    // Missing trailing newline on valid hydrated line repairs cleanly
    let mut all_rows = rows(&path);
    write_rows(&path, &all_rows, false);
    let mut repaired = Journal::open(&path).unwrap();
    assert_eq!(
        repaired.all_records().unwrap()[TURN_KEY]["output"],
        response["text"]
    );

    // Physical residual `output` field must reject as corrupt without mutating journal
    all_rows[0]["changes"][1]["value"]["output"] = json!("residual");
    write_rows(&path, &all_rows, true);
    assert_corrupt(&path);
}
