use super::*;
use crate::storage::Journal;
use std::collections::BTreeSet;

fn result(blocks: Value) -> Value {
    json!({"text": blocks_text(&blocks).unwrap(), "blocks": blocks, "stop": "stop"})
}

fn small_result() -> Value {
    result(json!([
        {"type": "reasoning", "text": "私有🧠\n"},
        {"type": "text", "text": ""},
        {"type": "text", "text": "A\"\\\n"},
        {"type": "reasoning", "text": ""},
        {"type": "text", "text": "é界🦀"}
    ]))
}

fn large_result() -> Value {
    result(json!([
        {"type": "text", "text": "界\"\\\n".repeat(37_500)},
        {"type": "reasoning", "text": "thought 🧠".repeat(12_000)},
        {"type": "text", "text": "界\"\\\n".repeat(37_500)}
    ]))
}

fn request(reference: &str, result: &Value) -> Value {
    json!({"id": format!("request:{reference}"), "value": {
        "requestRef": reference, "model": "provider/model", "result": result
    }})
}

fn attempt(reference: &str, result: &Value) -> Value {
    json!({"id": format!("attempt:{reference}:1"), "value": {
        "requestRef": reference, "responseRef": reference, "number": 1,
        "status": "succeeded", "text": result["text"], "blocks": result["blocks"],
        "stop": result["stop"], "usage": {"inputTokens": 3},
        "finalFields": ["inputTokens"], "toolCalls": [{"id": "call-1"}]
    }})
}

fn row(path: &Path) -> Value {
    let bytes = fs::read(path).unwrap();
    serde_json::from_slice(bytes.split(|byte| *byte == b'\n').next().unwrap()).unwrap()
}

fn assert_corrupt(path: &Path) {
    let before = fs::read(path).unwrap();
    assert_eq!(Journal::open(path).err().unwrap().code, "corrupt-session");
    assert_eq!(
        fs::read(path).unwrap(),
        before,
        "failed open must not alter journal bytes"
    );
}

#[test]
fn response_same_batch_both_orders_and_later_reference_keep_exact_logical_versions() {
    for attempt_first in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let response = small_result();
        let mut changes = vec![request("r", &response), attempt("r", &response)];
        if attempt_first {
            changes.reverse();
        }
        let original = changes.clone();
        journal.append(&changes).unwrap();
        assert_eq!(changes, original);
        let expected = journal.all_records().unwrap();
        let order = journal.order().to_vec();
        assert_eq!(
            order,
            changes
                .iter()
                .map(|change| change["id"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        );
        assert_eq!(journal.snapshot_checked(None, None).unwrap(), expected);
        assert_eq!(
            journal
                .snapshot_checked(Some(&BTreeSet::from([1])), Some(1))
                .unwrap(),
            expected
        );
        assert_eq!(
            journal.versions("request:r", None).unwrap(),
            vec![(1, request("r", &response)["value"].clone())]
        );
        assert_eq!(
            journal.versions("attempt:r:1", None).unwrap(),
            vec![(1, attempt("r", &response)["value"].clone())]
        );
        let first = journal.snapshot_checked(None, Some(1)).unwrap();
        let mut changed = journal.versions("request:r", None).unwrap();
        changed[0].1["result"]["blocks"][0]["text"] = json!("changed clone");
        assert_eq!(journal.snapshot_checked(None, Some(1)).unwrap(), first);
        let physical = row(&path);
        let physical_request = physical["changes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|change| change["id"] == "request:r")
            .unwrap();
        assert_eq!(
            physical_request["value"]["result"],
            json!({"blocks": response["blocks"], "stop": "stop"})
        );
        let physical_attempt = physical["changes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|change| change["id"] == "attempt:r:1")
            .unwrap();
        assert!(physical_attempt["value"].get("text").is_none());
        assert!(physical_attempt["value"].get("blocks").is_none());
        assert_eq!(
            physical_attempt["value"]["usage"],
            json!({"inputTokens": 3})
        );
        let mut next = attempt("r", &response);
        next["id"] = json!("attempt:r:2");
        next["value"]["number"] = json!(2);
        journal.append(&[next]).unwrap();
        let latest = journal.snapshot_checked(None, None).unwrap();
        assert_eq!(journal.snapshot_checked(None, Some(1)).unwrap(), first);
        let live_req_versions = journal.versions("request:r", None).unwrap();
        let live_att2_versions = journal.versions("attempt:r:2", None).unwrap();
        journal.close();
        let mut cold = Journal::open(&path).unwrap();
        assert_eq!(cold.all_records().unwrap(), latest);
        assert_eq!(cold.snapshot_checked(None, Some(1)).unwrap(), first);
        assert_eq!(cold.order()[..2], order);
        assert_eq!(cold.versions("request:r", None).unwrap(), live_req_versions);
        assert_eq!(
            cold.versions("attempt:r:2", None).unwrap(),
            live_att2_versions
        );
    }
}

#[test]
fn response_large_unicode_body_has_one_canonical_copy_and_detects_missing_artifact() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let response = large_result();
    assert_eq!(response["text"].as_str().unwrap().chars().count(), 300_000);
    let changes = vec![attempt("large", &response), request("large", &response)];
    assert!(serde_json::to_vec(&changes).unwrap().len() > 1024 * 1024);
    journal.append(&changes).unwrap();
    let logical = journal.snapshot_checked(None, None).unwrap();
    let versions = journal.versions("request:large", None).unwrap();
    let order = journal.order().to_vec();
    let physical = row(&path);
    let encoded_request = &physical["changes"][1]["value"];
    assert_eq!(encoded_request["result"], json!({"stop": "stop"}));
    let descriptor = &encoded_request["resultBody"];
    let artifact = body_path(&path, descriptor["artifactRef"].as_str().unwrap());
    let body = fs::read(&artifact).unwrap();
    assert_eq!(body.len() as u64, descriptor["bytes"].as_u64().unwrap());
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"blocks": response["blocks"]})
    );
    assert_eq!(fs::read_dir(artifact.parent().unwrap()).unwrap().count(), 1);
    assert!(fs::read(&path).unwrap().len() < 1024);
    journal.close();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.all_records().unwrap(), logical);
    assert_eq!(cold.order(), order);
    assert_eq!(cold.versions("request:large", None).unwrap(), versions);
    // In v0.10.0, disk-resident response bodies are NOT held in RAM: deleting the backing
    // artifact causes subsequent on-demand reads and cold reopens to report 503 corrupt-session.
    fs::remove_file(&artifact).unwrap();
    assert_eq!(
        cold.snapshot_checked(None, None).unwrap_err().code,
        "corrupt-session"
    );
    assert_eq!(
        cold.versions("request:large", None).unwrap_err().code,
        "corrupt-session"
    );
    cold.close();
    assert_corrupt(&path);
}

#[test]
fn response_preserves_legacy_colon_reference_and_each_original_batch_version() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let response = large_result();
    let mut legacy = attempt("legacy:ref", &response);
    legacy["id"] = json!("attempt:legacy:ref");
    journal
        .append(&[legacy, request("legacy:ref", &response)])
        .unwrap();
    let old = journal.snapshot_checked(None, None).unwrap();
    let prior_attempt = journal.versions("attempt:legacy:ref", None).unwrap();
    let next = small_result();
    let mut revised = attempt("legacy:ref", &next);
    revised["id"] = json!("attempt:legacy:ref");
    journal
        .append(&[request("legacy:ref", &next), revised])
        .unwrap();
    let latest = journal.snapshot_checked(None, None).unwrap();
    let order = journal.order().to_vec();
    assert_eq!(journal.snapshot_checked(None, Some(1)).unwrap(), old);
    assert_eq!(
        journal
            .snapshot_checked(Some(&BTreeSet::from([2])), None)
            .unwrap(),
        latest
    );
    let versions = journal.versions("request:legacy:ref", None).unwrap();
    assert_eq!(versions.len(), 2);
    assert_eq!(versions[0].1["result"], response);
    assert_eq!(versions[1].1["result"], next);
    assert_eq!(
        journal.versions("attempt:legacy:ref", Some(1)).unwrap(),
        prior_attempt
    );
    journal.close();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.snapshot_checked(None, Some(1)).unwrap(), old);
    assert_eq!(cold.snapshot_checked(None, None).unwrap(), latest);
    assert_eq!(cold.versions("request:legacy:ref", None).unwrap(), versions);
    assert_eq!(
        cold.versions("attempt:legacy:ref", Some(1)).unwrap(),
        prior_attempt
    );
    assert_eq!(cold.order(), order);
}

#[test]
fn response_inline_threshold_counts_compact_utf8_bytes() {
    for bytes in [8191, 8192, 8193] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let empty = json!({"blocks": [{"type": "text", "text": ""} ]});
        let overhead = serde_json::to_vec(&empty).unwrap().len();
        let remaining = bytes - overhead;
        let text = format!(
            "{}{}",
            "界".repeat(remaining / 3),
            "x".repeat(remaining % 3)
        );
        let response = result(json!([{"type": "text", "text": text}]));
        assert_eq!(
            serde_json::to_vec(&json!({"blocks": response["blocks"]}))
                .unwrap()
                .len(),
            bytes
        );
        journal.append(&[request("r", &response)]).unwrap();
        let physical = row(&path);
        assert_eq!(
            physical["changes"][0]["value"].get("resultBody").is_some(),
            bytes > INLINE_BODY_BYTES
        );
        journal.close();
        let mut cold = Journal::open(&path).unwrap();
        assert_eq!(cold.all_records().unwrap()["request:r"]["result"], response);
    }
}

#[test]
fn response_empty_blocks_adjacent_blocks_and_legacy_rows_round_trip() {
    for blocks in [
        json!([]),
        json!([{"type": "reasoning", "text": "only reasoning"}]),
        json!([
            {"type": "text", "text": ""}, {"type": "text", "text": "a"},
            {"type": "text", "text": ""}, {"type": "text", "text": "b"}
        ]),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let response = result(blocks);
        let mut legacy_attempt = attempt("r", &response);
        legacy_attempt["id"] = json!("attempt:r");
        let changes = vec![
            request("r", &response),
            legacy_attempt,
            json!({"id":"request:no-result", "value":{"model":"x"}}),
            json!({"id":"request:null", "value":{"result":null}}),
            json!({"id":"attempt:old:1", "value":{"number":1,"status":"succeeded","text":"legacy"}}),
        ];
        let mut journal = Journal::open(&path).unwrap();
        journal.append(&changes).unwrap();
        let expected = journal.snapshot_checked(None, None).unwrap();
        let physical = row(&path);
        assert_eq!(physical["changes"].as_array().unwrap()[2..], changes[2..]);
        assert_eq!(
            journal.all_records().unwrap()["attempt:r"]["blocks"],
            response["blocks"]
        );
        journal.close();
        assert_eq!(Journal::open(&path).unwrap().all_records().unwrap(), expected);
    }
}

#[test]
fn response_bad_logical_values_reject_without_append_or_publication() {
    let response = small_result();
    let valid_request = request("r", &response);
    let valid_attempt = attempt("r", &response);
    let mut bad_changes = Vec::new();
    for (field, value) in [
        ("responseRef", json!("other")),
        ("requestRef", json!("other")),
        ("status", json!("pending")),
        ("text", json!("bad")),
        ("stop", json!("length")),
        ("blocks", json!([])),
        ("number", json!(0)),
        ("number", json!(-1)),
        ("number", json!(1.0)),
        ("number", json!(true)),
        ("number", json!(MAX_SAFE_INTEGER + 1)),
        ("responseRef", Value::Null),
    ] {
        let mut bad = valid_attempt.clone();
        bad["value"][field] = value;
        bad_changes.push(vec![bad, valid_request.clone()]);
    }
    for id in ["attempt:r:2", "attempt:r:01", "attempt:r:x", "attempt::1"] {
        let mut bad = valid_attempt.clone();
        bad["id"] = json!(id);
        bad_changes.push(vec![valid_request.clone(), bad]);
    }
    let mut missing = valid_attempt.clone();
    missing["value"].as_object_mut().unwrap().remove("blocks");
    bad_changes.push(vec![valid_request.clone(), missing]);
    let mut wrong_owner = valid_attempt.clone();
    wrong_owner["id"] = json!("attempt:other:1");
    wrong_owner["value"]["responseRef"] = json!("other");
    wrong_owner["value"]["requestRef"] = json!("other");
    bad_changes.push(vec![valid_request.clone(), wrong_owner]);
    for response in [
        json!({"text":"bad", "blocks":[],"stop":"stop"}),
        json!({"text":"", "blocks":[],"stop":"bad"}),
        json!({"text":"", "blocks":[],"stop":"stop", "extra":true}),
        json!({"text":"", "blocks":[{"type":"reasoning", "text":"r", "extra":true}],"stop":"stop"}),
        json!({"text":"", "blocks":[{"type":"other", "text":""}],"stop":"stop"}),
        json!({"text":"", "blocks":[{"type":"text", "text":1}],"stop":"stop"}),
        json!({"text":"", "blocks":{},"stop":"stop"}),
        json!({"text":null, "blocks":[],"stop":"stop"}),
        json!({"text":"", "blocks":[]}),
    ] {
        bad_changes.push(vec![request("r", &response)]);
    }
    let mut private = valid_request.clone();
    private["value"]["resultBody"] = json!({});
    bad_changes.push(vec![private]);
    let mut private_null = request("r", &Value::Null);
    private_null["value"]["resultBody"] = Value::Null;
    bad_changes.push(vec![private_null]);
    let mut wrong_request_ref = valid_request.clone();
    wrong_request_ref["value"]["requestRef"] = json!("other");
    bad_changes.push(vec![wrong_request_ref]);
    for changes in bad_changes {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        journal
            .append(&[json!({"id":"prior", "value":true})])
            .unwrap();
        let before = fs::read(&path).unwrap();
        let snapshot = journal.snapshot_checked(None, None).unwrap();
        let order = journal.order().to_vec();
        assert_eq!(
            journal.append(&changes).unwrap_err().code,
            "corrupt-session",
            "{changes:?}"
        );
        assert_eq!(journal.seq(), 1);
        assert_eq!(journal.snapshot_checked(None, None).unwrap(), snapshot);
        assert_eq!(journal.order(), order);
        assert_eq!(fs::read(&path).unwrap(), before);
        journal
            .append(&[json!({"id":"small", "value":true})])
            .unwrap();
    }
}

#[test]
fn response_equal_text_does_not_resolve_a_different_request() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let response = small_result();
    journal
        .append(&[request("r", &response), request("other", &response)])
        .unwrap();
    let before = fs::read(&path).unwrap();
    let mut wrong = attempt("r", &response);
    wrong["value"]["responseRef"] = json!("other");
    assert_eq!(
        journal.append(&[wrong]).unwrap_err().code,
        "corrupt-session"
    );
    assert_eq!(journal.seq(), 1);
    assert_eq!(fs::read(&path).unwrap(), before);
    assert!(journal.versions("attempt:r:1", None).unwrap().is_empty());
}

struct ResetFailure;
impl Drop for ResetFailure {
    fn drop(&mut self) {
        BODY_FAILURE.with(|failure| failure.set(None));
    }
}

#[test]
fn response_body_write_and_sync_failures_allow_small_journal_cleanup() {
    for failure in [BodyFailure::Write, BodyFailure::Sync] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        journal
            .append(&[json!({"id":"prior", "value":true})])
            .unwrap();
        let snapshot = journal.snapshot_checked(None, None).unwrap();
        let bytes = fs::read(&path).unwrap();
        BODY_FAILURE.with(|point| point.set(Some(failure)));
        let reset = ResetFailure;
        let response = large_result();
        assert_eq!(
            journal
                .append(&[request("large", &response), attempt("large", &response)])
                .unwrap_err()
                .code,
            "storage-failed"
        );
        assert_eq!(journal.seq(), 1);
        assert_eq!(journal.snapshot_checked(None, None).unwrap(), snapshot);
        assert!(journal.versions("request:large", None).unwrap().is_empty());
        assert_eq!(fs::read(&path).unwrap(), bytes);
        // The failing body seam is still active: small failure cleanup needs no body I/O.
        journal
            .append(&[json!({"id":"cleanup", "value":{"status":"failed"}})])
            .unwrap();
        assert_eq!(journal.seq(), 2);
        drop(reset);
        journal.append(&[request("large", &response)]).unwrap();
    }
}

#[test]
fn response_existing_hash_file_is_verified_and_body_directory_failure_does_not_fault() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let response = large_result();
    let body = crate::util::canonical_json_bytes(&json!({"blocks": response["blocks"]}));
    let target = body_path(&path, &digest(&body));
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::write(&target, b"wrong").unwrap();
    assert_eq!(
        journal.append(&[request("r", &response)]).unwrap_err().code,
        "storage-failed"
    );
    assert_eq!(journal.seq(), 0);
    assert_eq!(fs::read(&target).unwrap(), b"wrong");
    let mut same_length = body.clone();
    same_length[0] = b'X';
    fs::write(&target, same_length).unwrap();
    assert_eq!(
        journal.append(&[request("r", &response)]).unwrap_err().code,
        "storage-failed"
    );
    assert_eq!(journal.seq(), 0);
    fs::write(&target, &body).unwrap();
    journal.append(&[request("r", &response)]).unwrap();
    journal.append(&[request("other", &response)]).unwrap();
    assert_eq!(fs::read_dir(target.parent().unwrap()).unwrap().count(), 1);
    let other_path = directory.path().join("blocked.jsonl");
    let mut blocked = Journal::open(&other_path).unwrap();
    fs::write(
        directory.path().join("blocked.artifacts"),
        b"not a directory",
    )
    .unwrap();
    assert_eq!(
        blocked.append(&[request("r", &response)]).unwrap_err().code,
        "storage-failed"
    );
    assert_eq!(blocked.seq(), 0);
    blocked
        .append(&[json!({"id":"cleanup", "value":true})])
        .unwrap();
}

#[test]
fn response_real_oversize_other_field_rejects_and_orphan_is_never_adopted() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let response = large_result();
    let mut change = request("r", &response);
    change["value"]["other"] = json!("x".repeat(1024 * 1024));
    assert_eq!(
        journal.append(&[change]).unwrap_err().code,
        "record-too-large"
    );
    assert_eq!(journal.seq(), 0);
    assert!(journal.all_records().unwrap().is_empty());
    assert!(journal.snapshot_checked(None, None).unwrap().is_empty());
    assert!(journal.versions("request:r", None).unwrap().is_empty());
    assert!(fs::read(&path).unwrap().is_empty());
    assert_eq!(
        fs::read_dir(directory.path().join("session.artifacts"))
            .unwrap()
            .count(),
        1
    );
    journal.close();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.seq(), 0);
    assert!(cold.all_records().unwrap().is_empty());
    cold.append(&[json!({"id":"small", "value":true})]).unwrap();
    assert_eq!(cold.seq(), 1);
    assert!(!cold.all_records().unwrap().contains_key("request:r"));
}

#[test]
fn response_corrupt_mandatory_files_and_descriptors_never_repair_complete_tail() {
    let valid_body = serde_json::to_vec(&json!({"blocks": small_result()["blocks"]})).unwrap();
    let bad_bodies: Vec<Option<Vec<u8>>> = vec![
        None,
        Some(b"wrong hash".to_vec()),
        Some(vec![0xff]),
        Some(b"{".to_vec()),
        Some(b"[]".to_vec()),
        Some(br#"{"blocks":[],"extra":1}"#.to_vec()),
        Some(br#"{"blocks":{}}"#.to_vec()),
        Some(br#"{"blocks":[{"type":"bad","text":""}]}"#.to_vec()),
        Some(br#"{"blocks":[{"type":"text","text":1}]}"#.to_vec()),
        Some(br#"{"blocks":[{"type":"text","text":"","extra":1}]}"#.to_vec()),
    ];
    for newline in [true, false] {
        for (index, body) in bad_bodies.iter().enumerate() {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let actual = body.as_deref().unwrap_or(&valid_body);
            // Cases after hash corruption use matching digest/length to reach decoder validation.
            let hash = if index == 1 {
                digest(&valid_body)
            } else {
                digest(actual)
            };
            let target = body_path(&path, &hash);
            fs::create_dir_all(target.parent().unwrap()).unwrap();
            if let Some(body) = body {
                fs::write(&target, body).unwrap();
            }
            let physical = json!({"version":1, "seq":1, "changes":[
                {"id":"unrelated", "value":true},
                {"id":"request:r", "value":{"result":{"stop":"stop"}, "resultBody":{"artifactRef":hash,"bytes":actual.len()}}}
            ]});
            let mut bytes = serde_json::to_vec(&physical).unwrap();
            if newline {
                bytes.push(b'\n');
            }
            fs::write(&path, bytes).unwrap();
            assert_corrupt(&path);
        }
        let hash = digest(&valid_body);
        for descriptor in [
            json!({"artifactRef":hash,"bytes":valid_body.len()+1}),
            json!({"artifactRef":hash,"bytes":-1}),
            json!({"artifactRef":hash,"bytes":1.0}),
            json!({"artifactRef":hash,"bytes":true}),
            json!({"artifactRef":hash,"bytes":MAX_SAFE_INTEGER+1}),
            json!({"artifactRef":hash.to_uppercase(),"bytes":valid_body.len()}),
            json!({"artifactRef":"../escape","bytes":1}),
            json!({"artifactRef":hash,"bytes":valid_body.len(),"extra":true}),
            json!({"artifactRef":hash}),
            Value::Null,
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let target = body_path(&path, &hash);
            fs::create_dir_all(target.parent().unwrap()).unwrap();
            fs::write(target, &valid_body).unwrap();
            let physical = json!({"version":1,"seq":1,"changes":[{"id":"request:r","value":{
                "result":{"stop":"stop"},"resultBody":descriptor
            }}]});
            let mut bytes = serde_json::to_vec(&physical).unwrap();
            if newline {
                bytes.push(b'\n');
            }
            fs::write(&path, bytes).unwrap();
            assert_corrupt(&path);
        }
    }
}

#[test]
fn response_bad_physical_request_or_attempt_is_atomic_before_tail_repair() {
    let response = small_result();
    let directory = tempfile::tempdir().unwrap();
    let base_path = directory.path().join("source.jsonl");
    let mut journal = Journal::open(&base_path).unwrap();
    journal
        .append(&[request("r", &response), attempt("r", &response)])
        .unwrap();
    let physical = row(&base_path);
    let mut damaged = Vec::new();
    for (index, field, value) in [
        (0, "requestRef", json!("other")),
        (1, "responseRef", json!("other")),
        (1, "requestRef", json!("other")),
        (1, "number", json!(2)),
        (1, "status", json!("pending")),
        (1, "text", response["text"].clone()),
        (1, "blocks", response["blocks"].clone()),
        (1, "stop", json!("length")),
    ] {
        let mut bad = physical.clone();
        bad["changes"][index]["value"][field] = value;
        damaged.push(bad);
    }
    for bad_result in [
        json!({"stop":"bad","blocks":[]}),
        json!({"stop":"stop"}),
        json!({"stop":"stop","blocks":[],"text":""}),
        json!({"stop":"stop","blocks":[{"type":"text","text":false}]}),
    ] {
        let mut bad = physical.clone();
        bad["changes"][0]["value"]["result"] = bad_result;
        damaged.push(bad);
    }
    for newline in [true, false] {
        for bad in &damaged {
            let path = directory.path().join("damaged.jsonl");
            let mut bytes = serde_json::to_vec(bad).unwrap();
            if newline {
                bytes.push(b'\n');
            }
            fs::write(&path, bytes).unwrap();
            assert_corrupt(&path);
        }
    }
}

#[test]
fn response_complete_large_tail_hydrates_before_publish_and_restores_newline() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let response = large_result();
    let mut journal = Journal::open(&path).unwrap();
    journal
        .append(&[attempt("r", &response), request("r", &response)])
        .unwrap();
    let expected = journal.snapshot_checked(None, None).unwrap();
    let order = journal.order().to_vec();
    journal.close();
    let bytes = fs::read(&path).unwrap();
    fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.seq(), 1);
    assert_eq!(cold.snapshot_checked(None, None).unwrap(), expected);
    assert_eq!(cold.order(), order);
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn reasoning_block_allowlist_and_d6_nonempty_validation() {
    let valid_blocks = json!([
        {
            "type": "reasoning",
            "text": "DeepSeek chain of thought",
            "reasoningFormat": "content",
            "reasoningSummary": "Brief summary",
            "encryptedContent": "enc_blob_1",
            "reasoningId": "rs_1"
        },
        {
            "type": "reasoning",
            "text": "OpenAI summary",
            "reasoningFormat": "summary",
            "encryptedContent": "enc_blob_2",
            "reasoningId": "rs_2"
        },
        {
            "type": "reasoning",
            "text": "Anthropic thought",
            "signature": "sig_1"
        },
        {
            "type": "reasoning",
            "text": "",
            "redactedData": "redacted_1"
        },
        {"type": "text", "text": "Final answer"}
    ]);
    let res = result(valid_blocks.clone());
    assert_eq!(res["text"], json!("Final answer"));

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("reasoning_allowlist.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    journal
        .append(&[request("r_ok", &res), attempt("r_ok", &res)])
        .unwrap();
    journal.close();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(
        cold.snapshot_checked(None, None).unwrap()["request:r_ok"]["result"]["blocks"],
        valid_blocks
    );

    // D6: every optional reasoning string key MUST be non-empty, and reasoningFormat MUST be "content" | "summary".
    for bad_block in [
        json!({"type": "reasoning", "text": "r", "signature": ""}),
        json!({"type": "reasoning", "text": "r", "redactedData": ""}),
        json!({"type": "reasoning", "text": "r", "encryptedContent": ""}),
        json!({"type": "reasoning", "text": "r", "reasoningId": ""}),
        json!({"type": "reasoning", "text": "r", "reasoningSummary": ""}),
        json!({"type": "reasoning", "text": "r", "reasoningSummary": 42}),
        json!({"type": "reasoning", "text": "r", "reasoningSummary": null}),
        json!({"type": "reasoning", "text": "r", "reasoningFormat": ""}),
        json!({"type": "reasoning", "text": "r", "reasoningFormat": "plain"}),
        json!({"type": "reasoning", "text": "r", "reasoningFormat": "CONTENT"}),
        json!({"type": "reasoning", "text": "r", "reasoningFormat": 123}),
        json!({"type": "reasoning", "text": "r", "reasoningFormat": null}),
    ] {
        let bad_res = json!({"text": "", "blocks": [bad_block.clone()], "stop": "stop"});
        let mut j = Journal::open(directory.path().join("bad_d6.jsonl")).unwrap();
        assert_eq!(
            j.append(&[request("r_bad", &bad_res)]).unwrap_err().code,
            "corrupt-session",
            "expected corrupt-session for {bad_block}"
        );
    }
}
