//! Orthogonal assistant-message (`conv:<cid>:msg:<index>`) references through the Journal boundary.

use super::*;
use crate::storage::Journal;
use std::collections::BTreeSet;

const MSG_KEY: &str = "conv:main:msg:2";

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
    let blocks = json!([
        {"type":"reasoning","text":"🧠"},
        {"type":"text","text":text},
        {"type":"text","text":""}
    ]);
    json!({"text":text,"blocks":blocks,"stop":"stop"})
}

fn request(result: &Value) -> Value {
    json!({"id":"request:r","value":{
        "requestRef":"r",
        "purpose":"answer",
        "owner":{"conversationId":"main","turnId":"turn-1"},
        "result":result
    }})
}

fn message(result: &Value) -> Value {
    json!({"id":MSG_KEY,"value":{
        "index":2,
        "role":"assistant",
        "turnId":"turn-1",
        "responseRef":"r",
        "content":result["text"],
        "blocks":result["blocks"],
        "createdAt":"then",
        "toolCalls":[{"id":"call","arguments":"{\"x\":1}"}],
        "unknown":{"keep":[1,null]}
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
        ("corrupt-session", 503),
        "{changes:?}"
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
        assert_eq!(journal.all_records().unwrap(), expected);
        let order: Vec<_> = changes
            .iter()
            .map(|v| v["id"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(journal.order(), order);
        assert_eq!(
            journal
                .snapshot_checked(Some(&BTreeSet::from([1])), Some(1))
                .unwrap(),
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
        let mut cold = Journal::open(&path).unwrap();
        assert_eq!(cold.all_records().unwrap(), expected);
        assert_eq!(cold.order(), order);
        assert_eq!(
            cold.versions(MSG_KEY, None).unwrap(),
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
    let old = journal.snapshot_checked(None, Some(2)).unwrap();
    let mut next = first.clone();
    next["blocks"][0]["text"] = json!("different reasoning, same text");
    journal.append(&[message(&next), request(&next)]).unwrap();
    let latest = journal.snapshot_checked(None, None).unwrap();
    let versions = journal.versions(MSG_KEY, None).unwrap();
    assert_eq!(
        versions,
        vec![
            (2, message(&first)["value"].clone()),
            (3, message(&next)["value"].clone())
        ]
    );
    let mut copy = versions.clone();
    copy[0].1["blocks"][0]["text"] = json!("mutated clone");
    assert_eq!(journal.snapshot_checked(None, Some(2)).unwrap(), old);
    assert_eq!(journal.versions(MSG_KEY, Some(2)).unwrap(), versions[..1]);
    assert_eq!(
        journal
            .snapshot_checked(Some(&BTreeSet::from([3])), None)
            .unwrap(),
        latest
    );
    let live_order = journal.order().to_vec();
    journal.close();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.snapshot_checked(None, Some(2)).unwrap(), old);
    assert_eq!(cold.snapshot_checked(None, None).unwrap(), latest);
    assert_eq!(cold.versions(MSG_KEY, None).unwrap(), versions);
    assert_eq!(cold.order(), live_order);
}

#[test]
fn message_large_unicode_one_artifact_no_reference_append_write_io() {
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
    // Referencing append MUST NOT write any new body artifact (BodyFailure::Write active).
    let mut later = original.clone();
    later["id"] = json!("conv:main:msg:3");
    later["value"]["index"] = json!(3);
    {
        let _failure = fail_body(BodyFailure::Write);
        cold.append(&[later.clone()]).unwrap();
    }
    assert_eq!(fs::read_dir(&artifact_dir).unwrap().count(), 1);
    assert_eq!(
        cold.all_records().unwrap()["conv:main:msg:3"],
        later["value"]
    );
    cold.close();

    // Missing artifact rejects reopen with 503 corrupt-session without modifying journal.
    let hidden = directory.path().join("hidden-artifacts");
    fs::rename(&artifact_dir, &hidden).unwrap();
    let before = fs::read(&path).unwrap();
    assert_eq!(Journal::open(&path).err().unwrap().code, "corrupt-session");
    assert_eq!(fs::read(&path).unwrap(), before);
    fs::rename(hidden, &artifact_dir).unwrap();
    let mut reopened = Journal::open(&path).unwrap();
    let all = reopened.all_records().unwrap();
    assert_eq!(all[MSG_KEY], original["value"]);
    assert_eq!(all["conv:main:msg:3"], later["value"]);
}

#[test]
fn message_invalid_identity_and_body_reject_entire_batch_before_any_artifact_io() {
    let large = large_response();
    let ok_req = request(&large);
    let ok_msg = message(&large);

    let mut wrong_cid = ok_msg.clone();
    wrong_cid["id"] = json!("conv:other:msg:2");

    let mut wrong_idx = ok_msg.clone();
    wrong_idx["value"]["index"] = json!(3);

    let mut wrong_role = ok_msg.clone();
    wrong_role["value"]["role"] = json!("user");

    let mut bad_content = ok_msg.clone();
    bad_content["value"]["content"] = json!("tampered");

    let mut bad_blocks = ok_msg.clone();
    bad_blocks["value"]["blocks"] = json!([]);

    let mut missing_ref = ok_msg.clone();
    missing_ref["value"]["responseRef"] = json!("unknown");

    for bad in [
        wrong_cid,
        wrong_idx,
        wrong_role,
        bad_content,
        bad_blocks,
        missing_ref,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let _failure = fail_body(BodyFailure::Write);
        assert_rejected_unchanged(&mut journal, &path, &[ok_req.clone(), bad]);
        assert!(!directory.path().join("session.artifacts").exists());
    }
}

#[test]
fn message_corrupt_physical_residual_body_rejects_cold_open_without_modifying_journal() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let result = response();
    journal
        .append(&[request(&result), message(&result)])
        .unwrap();
    journal.close();

    let mut physical = rows(&path);
    physical[0]["changes"][1]["value"]["content"] = json!("residual-body");
    fs::write(&path, format!("{}\n", physical[0])).unwrap();
    let bytes = fs::read(&path).unwrap();
    assert_eq!(Journal::open(&path).err().unwrap().code, "corrupt-session");
    assert_eq!(fs::read(&path).unwrap(), bytes);
}
