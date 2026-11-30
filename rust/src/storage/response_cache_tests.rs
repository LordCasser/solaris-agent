//! Explicit direct-cache references through the real private Journal API.

use super::*;
use crate::storage::Journal;

fn node(id: &str, parent: Option<&'_ str>, seq: u64, depth: u64) -> Value {
    json!({"id":format!("node:{id}"),"value":{"nodeId":id,"parent":parent,"seq":seq,"depth":depth}})
}

fn branch(id: &str, head: &str, base: &str, created: u64) -> Value {
    json!({"id":format!("branch:{id}"),"value":{
        "branchId":id,"head":head,"baseHead":base,"createdSeq":created}})
}

fn current(branch: &str, head: &str) -> Value {
    json!({"id":"current","value":{"branchId":branch,"head":head}})
}

fn continuation(input: &str, source: &str, branch: &str, head: &str) -> Value {
    json!({"id":format!("input:{input}"),"value":{"requestId":input,"branchId":branch,
        "continuation":{"requestId":source,"head":head}}})
}

// A3 is at physical seq 3, with ancestor seqs {1,3}; A4 and seq 2 are excluded.
fn a3_fixture(journal: &mut Journal, response: &Value) -> Value {
    let mut first = changes("a", response);
    first.extend([
        node("n1", None, 1, 1),
        branch("a", "n1", "n1", 1),
        current("a", "n1"),
    ]);
    journal.append(&first).unwrap();
    journal
        .append(&[json!({"id":"workflow","value":{"inputRef":"decoy",
        "requests":{"stable":{"status":"completed","text":"opaque decoy"}}}})])
        .unwrap();
    let mut a3 = workflow("a", response);
    a3["value"]["requests"]["stable"]["revision"] = json!("A3");
    journal
        .append(&[
            a3.clone(),
            node("n3", Some("n1"), 3, 2),
            branch("a", "n3", "n1", 1),
            current("a", "n3"),
        ])
        .unwrap();
    let mut a4 = a3.clone();
    a4["value"]["requests"]["stable"]["revision"] = json!("A4");
    a4["value"]["requests"]["only-a4"] = a4["value"]["requests"]["stable"].clone();
    journal
        .append(&[
            a4,
            node("n4", Some("n3"), 4, 3),
            branch("a", "n4", "n1", 1),
            current("a", "n4"),
        ])
        .unwrap();
    a3
}

fn inherited_workflow(source: &Value, input: &str) -> Value {
    let mut inherited = source.clone();
    inherited["value"]["inputRef"] = json!(input);
    inherited
}

fn b5_batch(a3: &Value) -> Vec<Value> {
    vec![
        inherited_workflow(a3, "b"),
        continuation("b", "a", "b", "n3"),
        node("b5", Some("n3"), 5, 3),
        branch("b", "b5", "n3", 5),
        current("b", "b5"),
    ]
}

fn result() -> Value {
    let blocks = json!([
        {"type":"reasoning","text":"私有🧠\n"},
        {"type":"text","text":""},
        {"type":"text","text":"A\"\\\né界🦀"},
        {"type":"text","text":""}
    ]);
    json!({"text":blocks_text(&blocks).unwrap(),"blocks":blocks,"stop":"stop"})
}

fn entry(response: &Value) -> Value {
    json!({"status":"completed","responseRef":"r","text":response["text"],
        "future":{"null":null,"flag":false,"items":[0,null,false]},"createdAt":"original"})
}

fn workflow(input: &str, response: &Value) -> Value {
    json!({"id":"workflow","value":{"inputRef":input,"requests":{"stable":entry(response)},
        "state":{"opaque":true},"saved":{},"investigations":{},"future":null}})
}

fn request(input: &str, response: &Value) -> Value {
    json!({"id":"request:r","value":{"requestRef":"r","purpose":"answer",
        "origin":"investigation","owner":{"submissionId":input},"result":response}})
}

fn changes(input: &str, response: &Value) -> Vec<Value> {
    vec![
        json!({"id":"session","value":{"kind":"workflow"}}),
        json!({"id":format!("input:{input}"),"value":{"requestId":input}}),
        request(input, response),
        workflow(input, response),
    ]
}

fn rows(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn assert_corrupt(path: &Path) {
    let before = fs::read(path).unwrap();
    let error = Journal::open(path)
        .err()
        .expect("complete damage must reject");
    assert_eq!(
        (error.code.as_str(), error.status),
        ("corrupt-session", 503)
    );
    assert_eq!(fs::read(path).unwrap(), before);
}

fn assert_rejected(journal: &mut Journal, changes: &[Value]) {
    let before = journal.snapshot(None, None);
    let order = journal.order().to_vec();
    let seq = journal.seq();
    let bytes = fs::read(journal.path()).unwrap();
    let versions: Vec<_> = order
        .iter()
        .map(|id| (id, journal.versions(id, None)))
        .collect();
    let error = journal
        .append(changes)
        .err()
        .expect("bad reference must reject");
    assert_eq!(
        (error.code.as_str(), error.status),
        ("corrupt-session", 503)
    );
    assert_eq!(journal.seq(), seq);
    assert_eq!(journal.records(), &before);
    assert_eq!(journal.snapshot(None, None), before);
    assert_eq!(journal.order(), order);
    for (id, expected) in versions {
        assert_eq!(journal.versions(id, None), expected);
    }
    assert_eq!(fs::read(journal.path()).unwrap(), bytes);
}

#[test]
fn cache_exact_a3_membership_excludes_a4_and_supports_nested_continuation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let a3 = a3_fixture(&mut journal, &result());
    let source = journal.snapshot(Some(&BTreeSet::from([1, 3])), Some(3));
    assert_eq!(source["workflow"], a3["value"]);
    let mut b5 = b5_batch(&a3);
    b5.reverse();
    journal.append(&b5).unwrap();
    let b_workflow = inherited_workflow(&a3, "b");
    journal
        .append(&[
            b_workflow.clone(),
            node("b6", Some("b5"), 6, 4),
            branch("b", "b6", "n3", 5),
            current("b", "b6"),
        ])
        .unwrap();
    let b_source = journal.snapshot(Some(&BTreeSet::from([1, 3, 5, 6])), Some(6));
    assert_eq!(b_source["workflow"], b_workflow["value"]);
    let c = inherited_workflow(&a3, "c");
    journal
        .append(&[
            continuation("c", "b", "c", "b6"),
            c,
            node("c7", Some("b6"), 7, 5),
            branch("c", "c7", "b6", 7),
            current("c", "c7"),
        ])
        .unwrap();
    assert_eq!(
        journal.records()["workflow"]["requests"]["stable"]["responseRef"],
        "r"
    );
    let final_records = journal.snapshot(None, None);
    let versions = journal.versions("workflow", None);
    let mut detached = journal.snapshot(Some(&BTreeSet::from([1, 3])), Some(3));
    detached.get_mut("workflow").unwrap()["requests"]["stable"]["revision"] = json!("mutated");
    assert_eq!(
        journal.snapshot(Some(&BTreeSet::from([1, 3])), Some(3)),
        source
    );
    journal.close();
    let cold = Journal::open(&path).unwrap();
    assert_eq!(cold.records(), &final_records);
    assert_eq!(cold.versions("workflow", None), versions);
    assert_eq!(
        cold.snapshot(Some(&BTreeSet::from([1, 3])), Some(3)),
        source
    );
}

#[test]
fn cache_inheritance_requires_same_key_entire_metadata_and_exact_source() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let a3 = a3_fixture(&mut journal, &result());
    let good = b5_batch(&a3);
    let mut cases = Vec::new();
    for (field, value) in [
        ("revision", json!("A4")),
        ("responseRef", json!("same-text-other")),
        ("createdAt", json!("later")),
        (
            "future",
            json!({"null":null,"flag":0,"items":[0,null,false]}),
        ),
    ] {
        let mut bad = good.clone();
        bad[0]["value"]["requests"]["stable"][field] = value;
        cases.push(bad);
    }
    let mut missing = good.clone();
    missing[0]["value"]["requests"]["stable"]["future"]
        .as_object_mut()
        .unwrap()
        .remove("null");
    cases.push(missing);
    let mut array_order = good.clone();
    array_order[0]["value"]["requests"]["stable"]["future"]["items"] = json!([false, null, 0]);
    cases.push(array_order);
    let mut key = good.clone();
    let cached = key[0]["value"]["requests"]
        .as_object_mut()
        .unwrap()
        .remove("stable")
        .unwrap();
    key[0]["value"]["requests"]["other-key"] = cached;
    cases.push(key);
    let mut a4_only = good.clone();
    a4_only[0]["value"]["requests"]["only-a4"] =
        journal.records()["workflow"]["requests"]["only-a4"].clone();
    cases.push(a4_only);
    for (field, value) in [
        ("requestId", json!("sibling")),
        ("head", json!("n4")),
        ("head", json!(null)),
        ("head", json!("")),
    ] {
        let mut bad = good.clone();
        bad[1]["value"]["continuation"][field] = value;
        cases.push(bad);
    }
    let mut branch_mismatch = good.clone();
    branch_mismatch[1]["value"]["branchId"] = json!("a");
    cases.push(branch_mismatch);
    let mut absent = good.clone();
    absent[1]["value"]
        .as_object_mut()
        .unwrap()
        .remove("continuation");
    cases.push(absent);
    let mut other = request("a", &result());
    other["id"] = json!("request:same-text-other");
    other["value"]["requestRef"] = json!("same-text-other");
    for mut bad in cases {
        bad.push(other.clone());
        assert_rejected(&mut journal, &bad);
        assert!(journal.versions("input:b", None).is_empty());
    }
    journal.append(&good).unwrap();
    let mut sibling = inherited_workflow(&a3, "sibling");
    sibling["value"]["requests"]["stable"]["revision"] = json!("sibling");
    let wrong = vec![
        sibling,
        continuation("sibling", "b", "sibling", "n3"),
        branch("sibling", "n3", "n3", 6),
    ];
    assert_rejected(&mut journal, &wrong);
}

#[test]
fn cache_own_workflow_and_loop_do_not_read_snapshot_and_reject_bad_owners_before_io() {
    for kind in ["workflow", "loop"] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut batch = changes("a", &result());
        batch[0]["value"]["kind"] = json!(kind);
        if kind == "loop" {
            batch[1]["value"]["round"] = json!(2);
            batch[2]["value"]["origin"] = json!("loop-round");
            batch[3]["value"]["round"] = json!(2);
        }
        let records = BTreeMap::new();
        let no_snapshot = |_: Option<&BTreeSet<u64>>, _: Option<u64>| -> BTreeMap<String, Value> {
            panic!("own input must not read snapshot")
        };
        let physical = encode(&batch, &records, &path, no_snapshot).unwrap();
        assert_eq!(
            decode(&physical, &records, &path, no_snapshot).unwrap(),
            batch
        );
        let mut journal = Journal::open(&path).unwrap();
        journal.append(&batch).unwrap();
        let mut bad_batches = Vec::new();
        for (field, value) in [
            ("purpose", json!("summary")),
            ("origin", json!("conversation-turn")),
            ("requestRef", json!("wrong")),
            ("requestRef", json!(null)),
            ("owner", json!({})),
        ] {
            let mut bad = batch.clone();
            bad[2]["value"][field] = value;
            bad_batches.push(bad);
        }
        for field in ["turnId", "conversationKey"] {
            for value in [json!(null), json!("unexpected")] {
                let mut bad = batch.clone();
                bad[2]["value"]["owner"][field] = value;
                bad_batches.push(bad);
            }
        }
        for value in [json!(null), json!(""), json!(true)] {
            let mut bad = batch.clone();
            bad[2]["value"]["owner"]["submissionId"] = value.clone();
            bad_batches.push(bad);
            let mut bad = batch.clone();
            bad[3]["value"]["inputRef"] = value.clone();
            bad_batches.push(bad);
            let mut bad = batch.clone();
            bad[3]["value"]["requests"]["stable"]["responseRef"] = value;
            bad_batches.push(bad);
        }
        for (field, value) in [
            ("status", json!("pending")),
            ("text", json!("different")),
            ("text", json!(null)),
        ] {
            let mut bad = batch.clone();
            bad[3]["value"]["requests"]["stable"][field] = value;
            bad_batches.push(bad);
        }
        for value in [json!("length"), json!("tools")] {
            let mut bad = batch.clone();
            bad[2]["value"]["result"]["stop"] = value;
            bad_batches.push(bad);
        }
        let mut bad = batch.clone();
        bad[1]["value"]["requestId"] = json!("wrong");
        bad_batches.push(bad);
        let mut bad = batch.clone();
        bad[3]["value"].as_object_mut().unwrap().remove("inputRef");
        bad_batches.push(bad);
        let mut bad = batch.clone();
        bad[3]["value"]["requests"]["stable"]
            .as_object_mut()
            .unwrap()
            .remove("text");
        bad_batches.push(bad);
        if kind == "loop" {
            for value in [
                json!(0),
                json!(-1),
                json!(1),
                json!(2.0),
                json!(true),
                json!(null),
                json!(MAX_SAFE_INTEGER + 1),
            ] {
                for ordinal in [1, 3] {
                    let mut bad = batch.clone();
                    bad[ordinal]["value"]["round"] = value.clone();
                    bad.push(json!({"id":"loop","value":{"round":2}}));
                    bad_batches.push(bad);
                }
            }
        }
        let body = json!({"id":"request:body","value":{"result":large_result()}});
        let _failure = fail_body(BodyFailure::Write);
        for mut bad in bad_batches {
            bad.insert(0, body.clone());
            assert_rejected(&mut journal, &bad);
            assert!(!directory.path().join("session.artifacts").exists());
        }
        journal
            .append(&[json!({"id":"failure","value":true})])
            .unwrap();
        journal.close();
        assert_eq!(Journal::open(&path).unwrap().records(), journal.records());
    }
}

fn large_result() -> Value {
    let text = "界\"\\\n".repeat(80_000);
    json!({"text":text,"blocks":[{"type":"reasoning","text":"think 🧠"},
        {"type":"text","text":""},{"type":"text","text":text},
        {"type":"reasoning","text":""}],"stop":"stop"})
}

#[test]
fn cache_large_unicode_revisions_and_continuations_share_one_body_and_queries_need_no_io() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let response = large_result();
    assert!(response["text"].as_str().unwrap().len() >= 300_000);
    let a3 = a3_fixture(&mut journal, &response);
    journal.append(&b5_batch(&a3)).unwrap();
    let c = inherited_workflow(&a3, "c");
    journal
        .append(&[
            c.clone(),
            continuation("c", "b", "c", "b5"),
            node("c6", Some("b5"), 6, 4),
            branch("c", "c6", "b5", 6),
            current("c", "c6"),
        ])
        .unwrap();
    let expected = journal.snapshot(None, None);
    let versions = journal.versions("workflow", None);
    let source = journal.snapshot(Some(&BTreeSet::from([1, 3])), Some(3));
    let body = serde_json::to_vec(&json!({"blocks":response["blocks"]})).unwrap();
    let artifact = body_path(&path, &digest(&body));
    assert_eq!(fs::read(&artifact).unwrap(), body);
    assert_eq!(fs::read_dir(artifact.parent().unwrap()).unwrap().count(), 1);
    for row in fs::read(&path)
        .unwrap()
        .split(|byte| *byte == b'\n')
        .filter(|row| !row.is_empty())
    {
        assert!(row.len() + 1 < 1024 * 1024);
        assert!(
            row.len() < 8_000,
            "cache revisions must not repeat large text"
        );
    }
    journal.close();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.records(), &expected);
    assert_eq!(cold.versions("workflow", None), versions);
    assert_eq!(
        cold.snapshot(Some(&BTreeSet::from([1, 3])), Some(3)),
        source
    );
    fs::remove_file(&artifact).unwrap();
    let _failure = fail_body(BodyFailure::Write);
    assert_eq!(cold.snapshot(None, None), expected);
    assert_eq!(cold.versions("workflow", None), versions);
    assert_eq!(cold.records(), &expected);
    let before = fs::read(&path).unwrap();
    cold.append(&[c]).unwrap();
    assert!(!artifact.exists());
    assert_eq!(cold.versions("workflow", None).len(), versions.len() + 1);
    assert_eq!(
        cold.records()["workflow"]["requests"]["stable"]["text"],
        response["text"]
    );
    cold.close();
    assert_eq!(cold.snapshot(None, None), expected);
    assert_corrupt(&path);
    let complete = fs::read(&path).unwrap();
    assert!(complete.len() > before.len());
    fs::write(&path, &complete[..complete.len() - 1]).unwrap();
    assert_corrupt(&path);
    fs::write(&artifact, &body).unwrap();
    let repaired = Journal::open(&path).unwrap();
    assert_eq!(repaired.records(), &expected);
    assert_eq!(fs::read(&path).unwrap(), complete);
}

#[test]
fn cache_cold_integrity_rejects_bad_refs_inputs_metadata_and_body_without_tail_repair() {
    let directory = tempfile::tempdir().unwrap();
    let original_path = directory.path().join("original.jsonl");
    let mut journal = Journal::open(&original_path).unwrap();
    let a3 = a3_fixture(&mut journal, &result());
    journal.append(&b5_batch(&a3)).unwrap();
    journal.close();
    let original = rows(&original_path);
    let mut damaged = Vec::new();
    for (field, value) in [
        ("revision", json!("A4")),
        ("text", json!(null)),
        ("responseRef", json!("missing")),
        ("status", json!("pending")),
        (
            "future",
            json!({"flag":0,"null":null,"items":[0,null,false]}),
        ),
    ] {
        let mut copy = original.clone();
        copy[4]["changes"][0]["value"]["requests"]["stable"][field] = value;
        damaged.push(copy);
    }
    let mut bad = original.clone();
    bad[4]["changes"][0]["value"]
        .as_object_mut()
        .unwrap()
        .remove("inputRef");
    damaged.push(bad);
    let mut bad = original.clone();
    bad[4]["changes"][1]["value"]["continuation"]["requestId"] = json!("sibling");
    damaged.push(bad);
    let mut bad = original.clone();
    bad[4]["changes"][1]["value"]["continuation"]["head"] = json!("n4");
    damaged.push(bad);
    let mut bad = original.clone();
    bad[0]["changes"][1]["value"]["requestId"] = json!("other");
    damaged.push(bad);
    let mut bad = original.clone();
    bad[0]["changes"][2]["value"]["owner"]["turnId"] = Value::Null;
    damaged.push(bad);
    for values in damaged {
        for newline in [false, true] {
            let path = directory.path().join("damaged.jsonl");
            let mut bytes = values
                .iter()
                .map(|row| serde_json::to_string(row).unwrap())
                .collect::<Vec<_>>()
                .join("\n")
                .into_bytes();
            if newline {
                bytes.push(b'\n');
            }
            fs::write(&path, bytes).unwrap();
            assert_corrupt(&path);
        }
    }
    // Mandatory body corruption is checked before a complete last batch is repaired.
    let path = directory.path().join("body.jsonl");
    let response = large_result();
    let mut journal = Journal::open(&path).unwrap();
    journal.append(&changes("a", &response)).unwrap();
    journal.close();
    let complete = fs::read(&path).unwrap();
    let body = serde_json::to_vec(&json!({"blocks":response["blocks"]})).unwrap();
    let artifact = body_path(&path, &digest(&body));
    let mut wrong = body.clone();
    wrong[0] = b'X';
    for corruption in [b"broken".to_vec(), wrong] {
        fs::write(&artifact, &corruption).unwrap();
        for newline in [false, true] {
            fs::write(
                &path,
                if newline {
                    &complete[..]
                } else {
                    &complete[..complete.len() - 1]
                },
            )
            .unwrap();
            assert_corrupt(&path);
        }
    }
}

#[test]
fn cache_body_failure_allows_small_failure_but_journal_fault_and_physical_cap_remain() {
    for point in [BodyFailure::Write, BodyFailure::Sync] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let before = fs::read(&path).unwrap();
        let _failure = fail_body(point);
        assert_eq!(
            journal
                .append(&changes("a", &large_result()))
                .unwrap_err()
                .code,
            "storage-failed"
        );
        assert_eq!(journal.seq(), 0);
        assert!(journal.snapshot(None, None).is_empty());
        assert!(journal.versions("workflow", None).is_empty());
        assert_eq!(fs::read(&path).unwrap(), before);
        journal
            .append(&[json!({"id":"failure","value":{"status":"failed"}})])
            .unwrap();
        assert_eq!(journal.seq(), 1);
        journal.close();
        assert_eq!(Journal::open(&path).unwrap().records(), journal.records());
    }
    for sync in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        journal.fail_append(sync);
        assert_eq!(
            journal.append(&changes("a", &result())).unwrap_err().code,
            "storage-failed"
        );
        assert_eq!(journal.seq(), 0);
        assert!(journal.versions("workflow", None).is_empty());
        let bytes = fs::read(&path).unwrap();
        assert_eq!(
            journal
                .append(&[json!({"id":"failure","value":true})])
                .unwrap_err()
                .code,
            "storage-failed"
        );
        assert_eq!(fs::read(&path).unwrap(), bytes);
        journal.close();
        let cold = Journal::open(&path).unwrap();
        assert_eq!(cold.seq(), u64::from(sync));
        if sync {
            assert_eq!(
                cold.records()["workflow"],
                workflow("a", &result())["value"]
            );
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("cap.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let mut oversized = changes("a", &result());
    oversized[3]["value"]["unknown"] = json!("x".repeat(1024 * 1024));
    assert_eq!(
        journal.append(&oversized).unwrap_err().code,
        "record-too-large"
    );
    assert_eq!(journal.seq(), 0);
    assert!(journal.snapshot(None, None).is_empty());
    assert!(journal.versions("workflow", None).is_empty());
    assert!(fs::read(&path).unwrap().is_empty());
    journal.append(&changes("a", &result())).unwrap();
    let expected = journal.snapshot(None, None);
    journal.close();
    let complete = fs::read(&path).unwrap();
    fs::write(&path, &complete[..complete.len() - 1]).unwrap();
    assert_eq!(Journal::open(&path).unwrap().records(), &expected);
    assert_eq!(fs::read(&path).unwrap(), complete);
    fs::write(&path, [complete.as_slice(), b"{\"version\":1"].concat()).unwrap();
    assert_eq!(Journal::open(&path).unwrap().records(), &expected);
    assert_eq!(fs::read(&path).unwrap(), complete);
}

#[test]
fn cache_only_first_level_explicit_entries_are_encoded_and_legacy_business_remains_opaque() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let opaque = json!({"responseRef":null,"status":"pending","text":{"anything":true}});
    let batch = vec![
        json!({"id":"workflow","value":{
        "requests":{"legacy":{"status":"completed","text":"legacy"},
            "deep":{"business":{"requests":{"k":opaque}}},"scalar":false,"array":[opaque]},
        "state":opaque,"saved":{"requests":{"k":opaque}},
        "investigations":{"k":{"candidate":opaque}},"deep":{"requests":{"k":opaque}}}}),
        json!({"id":"other","value":{"requests":{"k":opaque}}}),
        json!({"id":"workflow:other","value":{"requests":{"k":opaque}}}),
    ];
    journal.append(&batch).unwrap();
    assert_eq!(rows(&path)[0]["changes"], json!(batch));
    journal.close();
    let cold = Journal::open(&path).unwrap();
    assert_eq!(cold.records(), journal.records());
    assert_eq!(cold.snapshot(None, None), journal.snapshot(None, None));
}

#[test]
fn cache_same_batch_both_orders_cross_batch_and_new_canonical_revision() {
    for reverse in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let response = result();
        let mut batch = changes("a", &response);
        if reverse {
            batch.reverse();
        }
        let original = batch.clone();
        journal.append(&batch).unwrap();
        assert_eq!(batch, original);
        let first = journal.snapshot(None, None);
        let encoded = rows(&path);
        let encoded = encoded[0]["changes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|change| change["id"] == "workflow")
            .unwrap();
        let mut expected = workflow("a", &response);
        expected["value"]["requests"]["stable"]
            .as_object_mut()
            .unwrap()
            .remove("text");
        assert_eq!(encoded, &expected, "physical cache must omit only text");
        journal.append(&[workflow("a", &response)]).unwrap();
        let mut revised = response.clone();
        revised["text"] = json!("revised");
        revised["blocks"] = json!([{"type":"text","text":"revised"}]);
        journal
            .append(&[workflow("a", &revised), request("a", &revised)])
            .unwrap();
        let latest = journal.snapshot(None, None);
        assert_eq!(journal.snapshot(None, Some(1)), first);
        assert_eq!(journal.versions("workflow", None).len(), 3);
        journal.close();
        let cold = Journal::open(&path).unwrap();
        assert_eq!(cold.records(), &latest);
        assert_eq!(cold.snapshot(None, Some(1)), first);
        assert_eq!(
            cold.versions("workflow", None),
            journal.versions("workflow", None)
        );
    }
}

#[test]
fn cache_wrong_input_rejects_before_any_canonical_body_io() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let mut response = result();
    response["text"] = json!("界".repeat(110_000));
    response["blocks"] = json!([{"type":"text","text":response["text"]}]);
    let mut batch = changes("a", &response);
    batch[3]["value"]["inputRef"] = json!("missing");
    let _failure = fail_body(BodyFailure::Write);
    assert_rejected(&mut journal, &batch);
    assert!(!directory.path().join("session.artifacts").exists());
    journal
        .append(&[json!({"id":"failure","value":{"status":"failed"}})])
        .unwrap();
}

#[test]
fn cache_physical_text_including_null_is_corrupt_with_or_without_lf() {
    for text in [json!(null), result()["text"].clone()] {
        for newline in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut journal = Journal::open(&path).unwrap();
            journal.append(&changes("a", &result())).unwrap();
            journal.close();
            let mut row = rows(&path).remove(0);
            row["changes"][3]["value"]["requests"]["stable"]["text"] = text.clone();
            let mut bytes = serde_json::to_vec(&row).unwrap();
            if newline {
                bytes.push(b'\n');
            }
            fs::write(&path, bytes).unwrap();
            assert_corrupt(&path);
        }
    }
}
