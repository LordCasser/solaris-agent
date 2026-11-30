//! Frozen request.messages references through the real private Journal API.

use super::*;
use crate::llm::chat_completions::estimate_input_tokens;
use crate::storage::Journal;
use std::collections::BTreeSet;

const ORIGINAL: &str = "message:original-cid:2";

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

fn source() -> Value {
    json!({"branchId":null,"head":null,"untilCommit":1,
        "conversationKey":"conversation:main","conversationId":"original-cid"})
}

fn original_request(result: &Value) -> Value {
    json!({"id":"request:original","value":{
        "requestRef":"original","purpose":"answer","origin":"conversation-turn",
        "owner":{"submissionId":"old-input","turnId":"old-turn","conversationKey":"conversation:main"},
        "historySource":source(),"model":"provider/model","result":result
    }})
}

fn original_message(result: &Value) -> Value {
    json!({"id":ORIGINAL,"value":{
        "index":2,"role":"assistant","turnId":"old-turn","requestId":"old-input",
        "responseRef":"original","content":result["text"],"blocks":result["blocks"],
        "createdAt":"original-time","callRef":"call-original",
        "toolCalls":[{"callRef":"call-original","id":"provider-call","name":"fetch","arguments":"{\"x\":1}"}],
        "future":{"null":null,"false":false,"list":[0,null,false],
            "messages":[{"role":"user","responseRef":"opaque","content":false}]}
    }})
}

fn payload_request(reference: &str, message: &Value) -> Value {
    let mut history = source();
    history["untilCommit"] = json!(2);
    json!({"id":format!("request:{reference}"),"value":{
        "requestRef":reference,"purpose":"answer","origin":"conversation-turn",
        "owner":{"submissionId":"new-input","turnId":"new-turn","conversationKey":"conversation:main"},
        "historySource":history,"model":"provider/model","maxOutputTokens":200,
        "messages":[{"role":"system","content":"fence"},message,
            {"role":"tool","content":"receipt","callRef":"call-original","callId":"provider-call","name":"fetch"}],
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
    let snapshot = journal.snapshot(None, None);
    let order = journal.order().to_vec();
    let versions: Vec<_> = order
        .iter()
        .map(|id| (id.clone(), journal.versions(id, None)))
        .collect();
    let bytes = fs::read(path).unwrap();
    let error = journal.append(changes).err().expect(label);
    assert_eq!(
        (error.code.as_str(), error.status),
        ("corrupt-session", 503),
        "{label}"
    );
    assert_eq!(journal.seq(), seq, "{label}");
    assert_eq!(journal.records(), &snapshot, "{label}");
    assert_eq!(journal.snapshot(None, None), snapshot, "{label}");
    assert_eq!(journal.order(), order, "{label}");
    for (id, expected) in versions {
        assert_eq!(journal.versions(&id, None), expected, "{label}: {id}");
    }
    assert_eq!(fs::read(path).unwrap(), bytes, "{label}");
}

fn assert_invalid_before_body_io(cases: Vec<(String, Vec<Value>)>) {
    let body_write = json!({"id":"request:body-write","value":{"result":large_result()}});
    for (label, mut changes) in cases {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        journal
            .append(&[json!({"id":"prior","value":{"untouched":true}})])
            .unwrap();
        changes.insert(0, body_write.clone());
        let original = changes.clone();
        let _failure = fail_body(BodyFailure::Write);
        assert_rejected(&mut journal, &path, &changes, &label);
        assert_eq!(changes, original, "input mutation: {label}");
        assert!(
            !directory.path().join("session.artifacts").exists(),
            "{label}"
        );
        journal
            .append(&[json!({"id":"cleanup","value":true})])
            .unwrap();
    }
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
        assert_eq!(journal.records(), &expected);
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
            journal.snapshot(Some(&BTreeSet::from([1])), Some(1)),
            expected
        );
        journal.close();
        let cold = Journal::open(&path).unwrap();
        assert_eq!(cold.records(), &expected);
        assert_eq!(cold.order(), order);
        assert_eq!(
            cold.versions("request:next", None),
            vec![(1, next["value"].clone())]
        );
        assert_eq!(cold.snapshot(None, None), expected);
    }
}

#[test]
fn payload_cross_batch_revisions_keep_original_versions_and_independent_clones() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let first = result();
    let original = original_message(&first);
    journal
        .append(&[original_request(&first), original.clone()])
        .unwrap();
    let next = payload_request("next", &original["value"]);
    journal.append(&[next.clone()]).unwrap();
    let old = journal.snapshot(None, Some(2));
    let mut revised = first.clone();
    revised["blocks"][0]["text"] = json!("new reasoning, same ordinary text");
    let revised_message = original_message(&revised);
    let revised_next = payload_request("next", &revised_message["value"]);
    journal
        .append(&[
            revised_next.clone(),
            revised_message,
            original_request(&revised),
        ])
        .unwrap();
    let latest = journal.snapshot(None, None);
    let versions = vec![
        (2, next["value"].clone()),
        (3, revised_next["value"].clone()),
    ];
    assert_eq!(journal.versions("request:next", None), versions);
    let mut copy = journal.snapshot(None, Some(2));
    copy.get_mut("request:next").unwrap()["messages"][1]["blocks"][0]["text"] =
        json!("changed clone");
    let mut cloned_versions = journal.versions("request:next", None);
    cloned_versions[0].1["messages"][1]["future"]["null"] = json!("changed clone");
    assert_eq!(journal.snapshot(None, Some(2)), old);
    assert_eq!(journal.snapshot(Some(&BTreeSet::from([1, 2])), None), old);
    assert_eq!(journal.versions("request:next", Some(2)), versions[..1]);
    journal.close();
    let cold = Journal::open(&path).unwrap();
    assert_eq!(cold.records(), &latest);
    assert_eq!(cold.snapshot(None, Some(2)), old);
    assert_eq!(cold.versions("request:next", None), versions);
    assert_eq!(cold.order(), journal.order());
}

#[test]
fn payload_original_cid_cross_turn_and_ask_target_source_ignore_latest_mirror() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let response = result();
    let original = original_message(&response);
    journal.append(&[original_request(&response),original.clone(),
        json!({"id":"conversation:main","value":{"conversationId":"replacement-cid","messageCount":3}})]).unwrap();
    for (reference, purpose, origin, owner) in [
        (
            "next",
            "answer",
            "conversation-turn",
            json!({"submissionId":"new-input","turnId":"new-turn","conversationKey":"conversation:main"}),
        ),
        (
            "ask",
            "ask",
            "child-interactive",
            json!({"submissionId":"sender-input","turnId":"sender-turn","conversationKey":"conversation:child:sender"}),
        ),
        (
            "summary",
            "summary",
            "conversation-turn",
            json!({"submissionId":"new-input","turnId":"new-turn","conversationKey":"conversation:main"}),
        ),
        (
            "direct",
            "answer",
            "investigation",
            json!({"submissionId":"direct-input"}),
        ),
        (
            "generation",
            "answer",
            "generation",
            json!({"submissionId":"generation-input"}),
        ),
    ] {
        let mut next = payload_request(reference, &original["value"]);
        next["value"]["purpose"] = json!(purpose);
        next["value"]["origin"] = json!(origin);
        next["value"]["owner"] = owner;
        journal.append(&[next.clone()]).unwrap();
        assert_eq!(
            journal.records()[&format!("request:{reference}")],
            next["value"]
        );
    }
    // Storage validates source identity, while Session owns purpose-specific source availability.
    let expected = journal.snapshot(None, None);
    journal.close();
    assert_eq!(Journal::open(&path).unwrap().records(), &expected);
}

#[test]
fn payload_nested_identity_body_and_all_metadata_damage_reject_before_body_io() {
    let response = result();
    let request = original_request(&response);
    let message = original_message(&response);
    let next = payload_request("next", &message["value"]);
    let mut cases = Vec::new();
    for (field, value) in [
        ("responseRef", Value::Null),
        ("responseRef", json!("")),
        ("responseRef", json!(false)),
        ("responseRef", json!("missing")),
        ("index", json!(-1)),
        ("index", json!(2.0)),
        ("index", json!(true)),
        ("index", json!(MAX_SAFE_INTEGER + 1)),
        ("index", json!(3)),
        ("role", json!("user")),
        ("role", json!("tool")),
        ("role", json!("system")),
        ("turnId", json!("new-turn")),
        ("requestId", json!("new-input")),
        ("requestId", Value::Null),
        ("content", json!("different")),
        ("content", Value::Null),
        ("blocks", json!([])),
        ("createdAt", json!("later")),
        ("toolCalls", json!([])),
        ("callRef", json!("other-call")),
        ("future", Value::Null),
        ("extra", Value::Null),
    ] {
        let mut bad = next.clone();
        bad["value"]["messages"][1][field] = value;
        cases.push((
            format!("nested {field}"),
            vec![request.clone(), message.clone(), bad],
        ));
    }
    for field in [
        "index",
        "turnId",
        "requestId",
        "content",
        "blocks",
        "createdAt",
        "toolCalls",
        "callRef",
        "future",
    ] {
        let mut bad = next.clone();
        bad["value"]["messages"][1]
            .as_object_mut()
            .unwrap()
            .remove(field);
        cases.push((
            format!("nested missing {field}"),
            vec![request.clone(), message.clone(), bad],
        ));
    }
    let mut reordered = next.clone();
    reordered["value"]["messages"][1]["blocks"]
        .as_array_mut()
        .unwrap()
        .reverse();
    cases.push((
        "ordered blocks".into(),
        vec![request.clone(), message.clone(), reordered],
    ));
    let mut adjacent = next.clone();
    adjacent["value"]["messages"][1]["blocks"]
        .as_array_mut()
        .unwrap()
        .remove(1);
    cases.push((
        "empty blocks preserved".into(),
        vec![request.clone(), message.clone(), adjacent],
    ));
    let mut unknown = next.clone();
    unknown["value"]["messages"][1]["future"]
        .as_object_mut()
        .unwrap()
        .remove("null");
    cases.push((
        "null is not absent".into(),
        vec![request.clone(), message.clone(), unknown],
    ));
    for (field, value) in [
        ("conversationKey", json!("conversation:other")),
        ("conversationKey", json!("")),
        ("conversationId", json!("replacement-cid")),
        ("conversationId", json!("")),
        ("conversationId", Value::Null),
    ] {
        let mut bad = next.clone();
        bad["value"]["historySource"][field] = value;
        cases.push((
            format!("new source {field}"),
            vec![request.clone(), message.clone(), bad],
        ));
    }
    let mut missing = next.clone();
    missing["value"]
        .as_object_mut()
        .unwrap()
        .remove("historySource");
    cases.push((
        "new source missing".into(),
        vec![request.clone(), message.clone(), missing],
    ));
    assert_invalid_before_body_io(cases);
}

#[test]
fn payload_requires_actual_original_message_and_its_valid_canonical_owner() {
    let response = result();
    let request = original_request(&response);
    let message = original_message(&response);
    let next = payload_request("next", &message["value"]);
    let mut cases = vec![(
        "missing actual original".into(),
        vec![request.clone(), next.clone()],
    )];
    let mut legacy = message.clone();
    legacy["value"]
        .as_object_mut()
        .unwrap()
        .remove("responseRef");
    cases.push((
        "legacy original cannot acquire ref".into(),
        vec![request.clone(), legacy, next.clone()],
    ));
    for (field, value) in [
        ("content", json!("wrong")),
        ("blocks", json!([])),
        ("createdAt", json!("changed original")),
    ] {
        let mut bad = message.clone();
        bad["value"][field] = value;
        cases.push((
            format!("actual original {field}"),
            vec![request.clone(), bad, next.clone()],
        ));
    }
    for (section, field, value) in [
        ("owner", "submissionId", json!("")),
        ("owner", "turnId", json!("new-turn")),
        ("owner", "conversationKey", json!("conversation:other")),
        (
            "historySource",
            "conversationKey",
            json!("conversation:other"),
        ),
        ("historySource", "conversationId", json!("replacement-cid")),
        ("result", "text", json!("invalid canonical")),
    ] {
        let mut bad = request.clone();
        bad["value"][section][field] = value;
        cases.push((
            format!("canonical {section}.{field}"),
            vec![bad, message.clone(), next.clone()],
        ));
    }
    for purpose in ["ask", "summary"] {
        let mut bad = request.clone();
        bad["value"]["purpose"] = json!(purpose);
        cases.push((
            format!("old purpose {purpose}"),
            vec![bad, message.clone(), next.clone()],
        ));
    }
    let mut mismatch = request.clone();
    mismatch["value"]["requestRef"] = json!("different");
    cases.push((
        "canonical requestRef".into(),
        vec![mismatch, message.clone(), next.clone()],
    ));
    let mut other_request = request.clone();
    other_request["id"] = json!("request:other");
    other_request["value"]["requestRef"] = json!("other");
    let mut wrong = next.clone();
    wrong["value"]["messages"][1]["responseRef"] = json!("other");
    cases.push((
        "equal text other canonical".into(),
        vec![request, message, other_request, wrong],
    ));
    assert_invalid_before_body_io(cases);
}

#[test]
fn payload_large_shared_body_one_artifact_exact_logic_and_estimate_without_query_io() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let response = large_result();
    assert_eq!(response["text"].as_str().unwrap().chars().count(), 300_000);
    let original = original_message(&response);
    let next = payload_request("next", &original["value"]);
    let after = payload_request("after", &original["value"]);
    let changes = vec![
        after.clone(),
        next.clone(),
        original.clone(),
        original_request(&response),
    ];
    assert!(serde_json::to_vec(&changes).unwrap().len() > 1024 * 1024);
    let estimate = estimate_input_tokens(&next["value"]);
    journal.append(&changes).unwrap();
    let physical = rows(&path);
    for i in [0, 1] {
        assert_eq!(
            physical[0]["changes"][i]["value"]["messages"][1],
            without_body(&original["value"])
        );
    }
    let artifact_dir = directory.path().join("session.artifacts");
    assert_eq!(fs::read_dir(&artifact_dir).unwrap().count(), 1);
    let descriptor = &physical[0]["changes"][3]["value"]["resultBody"];
    let artifact = body_path(&path, descriptor["artifactRef"].as_str().unwrap());
    let body = fs::read(&artifact).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"blocks":response["blocks"]})
    );
    assert_eq!(
        estimate_input_tokens(&journal.records()["request:next"]),
        estimate
    );
    assert_eq!(journal.records()["request:next"], next["value"]);
    journal.close();
    let mut cold = Journal::open(&path).unwrap();
    let first = cold.snapshot(None, None);
    let versions = cold.versions("request:next", None);
    let hidden = directory.path().join("hidden-artifacts");
    fs::rename(&artifact_dir, &hidden).unwrap();
    let _failure = fail_body(BodyFailure::Write);
    assert_eq!(cold.snapshot(None, None), first);
    assert_eq!(cold.versions("request:next", None), versions);
    assert_eq!(
        estimate_input_tokens(&cold.records()["request:next"]),
        estimate
    );
    let later = payload_request("later", &original["value"]);
    cold.append(&[later.clone()]).unwrap();
    assert_eq!(cold.records()["request:later"], later["value"]);
    assert_eq!(cold.snapshot(None, Some(1)), first);
    assert!(!artifact_dir.exists());
    let latest = cold.snapshot(None, None);
    cold.close();
    assert_cold_unchanged(&path);
    fs::rename(hidden, &artifact_dir).unwrap();
    let restored = Journal::open(&path).unwrap();
    assert_eq!(restored.records(), &latest);
    assert_eq!(restored.versions("request:next", None), versions);
    assert_eq!(
        estimate_input_tokens(&restored.records()["request:next"]),
        estimate
    );
    for line in fs::read(&path)
        .unwrap()
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        assert!(line.len() + 1 < 1024 * 1024);
    }
    assert_eq!(fs::read_dir(artifact_dir).unwrap().count(), 1);
}

#[test]
fn payload_bad_physical_fields_and_complete_tails_never_repair_or_publish() {
    let directory = tempfile::tempdir().unwrap();
    let source_path = directory.path().join("source.jsonl");
    let mut journal = Journal::open(&source_path).unwrap();
    journal
        .append(&[json!({"id":"prior","value":true})])
        .unwrap();
    let response = result();
    let original = original_message(&response);
    journal
        .append(&[
            payload_request("next", &original["value"]),
            original,
            original_request(&response),
        ])
        .unwrap();
    journal.close();
    let physical = rows(&source_path);
    let prefix = format!("{}\n", physical[0]);
    let row = &physical[1];
    let mut cases = Vec::new();
    for (field, value) in [
        ("content", Value::Null),
        ("blocks", Value::Null),
        ("content", json!("")),
        ("blocks", json!([])),
        ("responseRef", Value::Null),
        ("responseRef", json!("other")),
        ("role", json!("tool")),
        ("index", json!(3)),
        ("turnId", json!("new-turn")),
        ("toolCalls", json!([])),
        ("future", json!({})),
    ] {
        let mut bad = row.clone();
        bad["changes"][0]["value"]["messages"][1][field] = value;
        cases.push(bad);
    }
    let mut bad = row.clone();
    bad["changes"][0]["value"]["historySource"]["conversationId"] = json!("new-cid");
    cases.push(bad);
    let mut bad = row.clone();
    bad["changes"].as_array_mut().unwrap().remove(1);
    cases.push(bad);
    let mut bad = row.clone();
    bad["changes"][1]["value"]["callRef"] = json!("changed original");
    cases.push(bad);
    for newline in [false, true] {
        for bad in &cases {
            let path = directory.path().join("damaged.jsonl");
            let mut bytes = prefix.as_bytes().to_vec();
            bytes.extend(serde_json::to_vec(bad).unwrap());
            if newline {
                bytes.push(b'\n');
            }
            fs::write(&path, &bytes).unwrap();
            assert_cold_unchanged(&path);
        }
    }
}

#[test]
fn payload_complete_large_tail_hydrates_before_newline_and_torn_outer_still_truncates() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    journal
        .append(&[json!({"id":"prior","value":true})])
        .unwrap();
    let response = large_result();
    let original = original_message(&response);
    journal
        .append(&[
            payload_request("next", &original["value"]),
            original,
            original_request(&response),
        ])
        .unwrap();
    let expected = journal.snapshot(None, None);
    let versions = journal.versions("request:next", None);
    let order = journal.order().to_vec();
    journal.close();
    let bytes = fs::read(&path).unwrap();
    fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
    let artifacts = directory.path().join("session.artifacts");
    let hidden = directory.path().join("hidden-artifacts");
    fs::rename(&artifacts, &hidden).unwrap();
    assert_cold_unchanged(&path);
    fs::rename(hidden, artifacts).unwrap();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.seq(), 2);
    assert_eq!(cold.records(), &expected);
    assert_eq!(cold.versions("request:next", None), versions);
    assert_eq!(cold.order(), order);
    assert_eq!(fs::read(&path).unwrap(), bytes);
    cold.close();
    fs::write(&path, [bytes.as_slice(), b"{\"version\":1"].concat()).unwrap();
    let cold = Journal::open(&path).unwrap();
    assert_eq!(cold.seq(), 2);
    assert_eq!(cold.records(), &expected);
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn payload_legacy_and_deep_business_json_remain_opaque_and_zero_index_is_valid() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let response = result();
    let mut original = original_message(&response);
    original["id"] = json!("message:original-cid:0");
    original["value"]["index"] = json!(0);
    original["value"]
        .as_object_mut()
        .unwrap()
        .remove("requestId");
    let mut next = payload_request("next", &original["value"]);
    let fake = json!({"role":"user","responseRef":"fake","content":false,"blocks":false});
    let legacy =
        json!({"role":"assistant","content":"legacy","blocks":false,"custom":{"messages":[fake]}});
    next["value"]["messages"].as_array_mut().unwrap().extend([
        Value::Null,
        json!(false),
        json!([fake]),
        legacy,
        json!({"role":"user","content":fake.to_string()}),
    ]);
    next["value"]["custom"] = json!({"messages":[fake],"saved":{"messages":[fake]}});
    let changes = vec![
        original_request(&response),
        original,
        next.clone(),
        json!({"id":"business","value":{"messages":[fake]}}),
        json!({"id":"turn:opaque","value":{"messages":[fake]}}),
        json!({"id":"request:legacy","value":{"messages":{"custom":[fake]},"saved":[fake]}}),
    ];
    journal.append(&changes).unwrap();
    let physical = rows(&path);
    let encoded = &physical[0]["changes"][2]["value"];
    assert_eq!(
        encoded["messages"][1],
        without_body(&next["value"]["messages"][1])
    );
    assert_eq!(
        encoded["messages"].as_array().unwrap()[3..],
        next["value"]["messages"].as_array().unwrap()[3..]
    );
    assert_eq!(encoded["custom"], next["value"]["custom"]);
    assert_eq!(
        physical[0]["changes"].as_array().unwrap()[3..],
        changes[3..]
    );
    let expected = journal.snapshot(None, None);
    journal.close();
    assert_eq!(Journal::open(&path).unwrap().records(), &expected);
}
