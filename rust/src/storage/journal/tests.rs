use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};

use crate::records::conversation::SESSION_SCHEMA_VERSION;

use super::{Journal, MAX_RECORD_BYTES, Sink, decode, valid_id};

/// 前若干次写入失败的句柄替身:模拟一次真实的存储故障。
///
/// 失败用尽后委托给真实文件,因此没有 faulted 不变量的日志会静默重试并
/// 继续追加,测试才能捕获回归。
struct Failing {
    failures: usize,
}

impl Sink for Failing {
    fn write_all(&mut self, _bytes: &[u8]) -> std::io::Result<()> {
        if self.failures > 0 {
            self.failures -= 1;
            return Err(std::io::Error::other("no space left on device"));
        }
        Ok(())
    }

    fn sync_all(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn journal(directory: &Path) -> Journal {
    Journal::open(directory.join("session.jsonl")).unwrap()
}

#[test]
fn journal_is_send() {
    fn assert_send<T: Send>() {}
    assert_send::<Journal>();
}

#[test]
fn change_ids_allow_record_prefixes_but_not_separators() {
    assert!(valid_id("request:5f3a"));
    assert!(valid_id("input:r1"));
    assert!(valid_id("session"));
    assert!(!valid_id(".hidden"));
    assert!(!valid_id("bad id"));
    assert!(!valid_id(""));
}

#[test]
fn long_namespaced_keys_preserve_snapshots_replay_and_batch_rejections() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut live = Journal::open(&path).unwrap();
    let key = format!("record:{}:leaf_1-2", "segment.A0:".repeat(64));
    let other = format!("{key}:next");
    assert!(key.len() > 128);
    live.append(&[json!({"id": key, "value": {"version": 1}})])
        .unwrap();
    let first = live.snapshot_checked(Some(&BTreeSet::from([1])), None).unwrap();
    live.append(&[
        json!({"id": key, "value": {"version": 2}}),
        json!({"id": other, "value": null}),
    ])
    .unwrap();
    assert_eq!(first[&key]["version"], 1);
    assert_eq!(live.snapshot_checked(None, Some(1)).unwrap(), first);
    assert_eq!(live.all_records().unwrap()[&key]["version"], 2);
    let latest = live.snapshot_checked(None, None).unwrap();
    let order = live.order().to_vec();
    let before = std::fs::read(&path).unwrap();

    let invalid = [
        vec![],
        vec![json!({"id": "", "value": true})],
        vec![json!({"id": ".hidden", "value": true})],
        vec![json!({"id": "bad/id", "value": true})],
        vec![json!({"id": "bad id", "value": true})],
        vec![json!({"id": "aé", "value": true})],
        vec![json!({"id": "missing-value"})],
        vec![json!({"value": true})],
        vec![json!(["invalid-shape"])],
        vec![
            json!({"id": key, "value": 3}),
            json!({"id": key, "value": 4}),
        ],
    ];
    for changes in invalid {
        assert_eq!(live.append(&changes).unwrap_err().code, "invalid-change");
        assert_eq!(live.seq(), 2);
        assert_eq!(live.snapshot_checked(None, None).unwrap(), latest);
        assert_eq!(live.all_records().unwrap(), latest);
        assert_eq!(live.order(), order);
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
    assert_eq!(
        live.append(&[json!({"id": "r".repeat(MAX_RECORD_BYTES), "value": true})])
            .unwrap_err()
            .code,
        "record-too-large"
    );
    assert_eq!(live.seq(), 2);
    assert_eq!(live.snapshot_checked(None, None).unwrap(), latest);
    assert_eq!(std::fs::read(&path).unwrap(), before);
    live.close();

    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.seq(), 2);
    assert_eq!(cold.all_records().unwrap(), latest);
    assert_eq!(cold.order(), order);
    assert_eq!(cold.snapshot_checked(None, None).unwrap(), latest);
    assert_eq!(
        cold.snapshot_checked(Some(&BTreeSet::from([1])), None)
            .unwrap(),
        first
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[test]
fn replayed_lines_must_match_the_batch_shape() {
    assert!(decode(r#"{"version":1,"seq":2,"changes":[]}"#, 2).is_ok());
    assert_eq!(
        decode(r#"{"version":1,"seq":3,"changes":[]}"#, 2)
            .err()
            .map(|error| error.code),
        Some("corrupt-session".into())
    );
    assert!(decode(r#"{"version":2,"seq":2,"changes":[]}"#, 2).is_err());
    assert!(decode(r#"{"version":1,"seq":2}"#, 2).is_err());
    assert!(decode(r#"{"version":1,"seq":2,"changes":[{"id":"a"}]}"#, 2).is_err());
    assert!(decode("not json", 1).is_err());
}

#[test]
fn closed_journal_rejects_further_appends() {
    let directory = tempfile::tempdir().unwrap();
    let mut journal = journal(directory.path());
    let init = json!({"id": "session", "value": {"createdAt": "t0"}});
    assert_eq!(journal.append(&[init]).unwrap(), 1);
    journal.close();
    let late = json!({"id": "session", "value": {"createdAt": "t1"}});
    assert_eq!(
        journal.append(&[late]).err().map(|error| error.code),
        Some("session-closed".into())
    );
}

#[test]
fn append_failure_faults_the_journal_without_consuming_a_seq() {
    let directory = tempfile::tempdir().unwrap();
    let mut journal = journal(directory.path());
    let init = json!({"id": "session", "value": {"createdAt": "t0"}});
    assert_eq!(journal.append(&[init]).unwrap(), 1);
    let before = journal.snapshot_checked(None, None).unwrap();
    let size_before = std::fs::metadata(directory.path().join("session.jsonl"))
        .unwrap()
        .len();
    journal.handle = Some(Box::new(Failing { failures: 1 }));

    let note = json!({"id": "input:r1", "value": {"status": "accepted"}});
    assert_eq!(
        journal
            .append(&[note.clone()])
            .err()
            .map(|error| error.code),
        Some("storage-failed".into())
    );
    assert_eq!(journal.seq(), 1, "a failed write does not consume a seq");
    assert!(
        journal.all_records().unwrap().get("input:r1").is_none(),
        "a failed write commits no record"
    );
    assert_eq!(
        journal.snapshot_checked(None, None).unwrap(),
        before,
        "a failed write publishes no version"
    );

    // 替身此后会成功,所以只有 faulted 不变量能拒绝这次追加。
    assert_eq!(
        journal.append(&[note]).err().map(|error| error.code),
        Some("storage-failed".into())
    );
    assert_eq!(journal.seq(), 1);
    assert_eq!(
        std::fs::metadata(directory.path().join("session.jsonl"))
            .unwrap()
            .len(),
        size_before
    );
}

#[test]
fn response_journal_sync_failure_faults_without_publishing_but_cold_replays_complete_bytes() {
    struct SyncFailure(std::fs::File);
    impl Sink for SyncFailure {
        fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
            std::io::Write::write_all(&mut self.0, bytes)
        }
        fn sync_all(&mut self) -> std::io::Result<()> {
            Err(std::io::Error::other("injected journal sync failure"))
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let blocks = json!([{"type":"text", "text":"界".repeat(10_000)}]);
    let result = json!({"text":"界".repeat(10_000), "blocks":blocks, "stop":"stop"});
    let changes = vec![
        json!({"id":"request:r", "value":{"result":result}}),
        json!({"id":"attempt:r:1", "value":{"number":1,"status":"succeeded","responseRef":"r",
            "text":result["text"],"blocks":result["blocks"],"stop":"stop"}}),
    ];
    journal.handle = Some(Box::new(SyncFailure(
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap(),
    )));
    assert_eq!(journal.append(&changes).unwrap_err().code, "storage-failed");
    assert_eq!(journal.seq(), 0);
    assert!(journal.all_records().unwrap().is_empty());
    assert!(journal.versions("request:r", None).unwrap().is_empty());
    let bytes = std::fs::read(&path).unwrap();
    assert!(!bytes.is_empty());
    assert_eq!(
        journal
            .append(&[json!({"id":"small", "value":true})])
            .unwrap_err()
            .code,
        "storage-failed"
    );
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    journal.close();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.seq(), 1);
    let cold_all = cold.all_records().unwrap();
    assert_eq!(cold_all["request:r"]["result"], result);
    assert_eq!(cold_all["attempt:r:1"], changes[1]["value"]);
}

#[test]
fn physical_line_limit_includes_the_newline() {
    for excess in [0, 1] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let base = json!({"version":1,"seq":1,"changes":[{"id":"value","value":""}]});
        let overhead = serde_json::to_vec(&base).unwrap().len() + 1;
        let text = "x".repeat(MAX_RECORD_BYTES - overhead + excess);
        let appended = journal.append(&[json!({"id":"value", "value":text})]);
        if excess == 0 {
            assert_eq!(appended.unwrap(), 1);
            assert_eq!(
                std::fs::metadata(&path).unwrap().len(),
                MAX_RECORD_BYTES as u64
            );
            journal.close();
            assert_eq!(Journal::open(&path).unwrap().seq(), 1);
        } else {
            assert_eq!(appended.unwrap_err().code, "record-too-large");
            assert_eq!(journal.seq(), 0);
            assert!(journal.all_records().unwrap().is_empty());
            assert!(std::fs::read(&path).unwrap().is_empty());
        }
    }
}

#[test]
fn complete_tail_without_newline_is_kept_with_its_terminator() {
    let directory = tempfile::tempdir().unwrap();
    let complete = concat!(
        r#"{"version":1,"seq":1,"changes":[{"id":"session","value":{"createdAt":"t0"}}]}"#,
        "\n",
        r#"{"version":1,"seq":2,"changes":[{"id":"input:r1","value":{"status":"completed"}}]}"#
    );
    std::fs::write(directory.path().join("session.jsonl"), complete).unwrap();

    let mut journal = journal(directory.path());
    assert_eq!(
        journal.seq(),
        2,
        "a content-complete tail is a committed batch"
    );
    assert_eq!(journal.all_records().unwrap()["input:r1"]["status"], "completed");
    let repaired = std::fs::read_to_string(directory.path().join("session.jsonl")).unwrap();
    assert_eq!(repaired, format!("{complete}\n"));
}

#[test]
fn torn_tail_is_truncated_and_never_committed() {
    let directory = tempfile::tempdir().unwrap();
    let complete = concat!(
        r#"{"version":1,"seq":1,"changes":[{"id":"session","value":{"createdAt":"t0"}}]}"#,
        "\n"
    );
    let torn = r#"{"version":1,"seq":2,"chang"#;
    std::fs::write(
        directory.path().join("session.jsonl"),
        format!("{complete}{torn}"),
    )
    .unwrap();

    let journal = journal(directory.path());
    assert_eq!(journal.seq(), 1);
    assert_eq!(
        std::fs::read_to_string(directory.path().join("session.jsonl")).unwrap(),
        complete
    );
}

#[test]
fn tail_line_with_the_wrong_seq_is_treated_as_torn() {
    let directory = tempfile::tempdir().unwrap();
    let complete = concat!(
        r#"{"version":1,"seq":1,"changes":[{"id":"session","value":{"createdAt":"t0"}}]}"#,
        "\n"
    );
    let misplaced =
        r#"{"version":1,"seq":9,"changes":[{"id":"input:r1","value":{"status":"accepted"}}]}"#;
    std::fs::write(
        directory.path().join("session.jsonl"),
        format!("{complete}{misplaced}"),
    )
    .unwrap();

    let journal = journal(directory.path());
    assert_eq!(journal.seq(), 1);
    assert_eq!(
        std::fs::read_to_string(directory.path().join("session.jsonl")).unwrap(),
        complete
    );
}

#[test]
fn snapshot_follows_the_seq_set_instead_of_a_contiguous_window() {
    let directory = tempfile::tempdir().unwrap();
    let mut journal = journal(directory.path());
    journal
        .append(&[json!({"id": "shared", "value": {"version": "A1"}})])
        .unwrap();
    journal
        .append(&[
            json!({"id": "shared", "value": {"version": "A2"}}),
            json!({"id": "nullable", "value": null}),
        ])
        .unwrap();
    journal
        .append(&[json!({"id": "shared", "value": {"version": "A3"}})])
        .unwrap();
    journal
        .append(&[
            json!({"id": "shared", "value": {"version": "A4"}}),
            json!({"id": "a4-only", "value": true}),
        ])
        .unwrap();
    journal
        .append(&[
            json!({"id": "shared", "value": {"version": "B4"}}),
            json!({"id": "b4-only", "value": true}),
        ])
        .unwrap();

    let branch = BTreeSet::from([1, 2, 3, 5]);
    let snapshot = journal.snapshot_checked(Some(&branch), None).unwrap();
    assert_eq!(snapshot["shared"]["version"], "B4");
    assert!(snapshot.get("nullable").is_some_and(Value::is_null));
    assert_eq!(snapshot["b4-only"], true);
    assert!(!snapshot.contains_key("a4-only"));

    let bounded = journal.snapshot_checked(Some(&branch), Some(4)).unwrap();
    assert_eq!(bounded["shared"]["version"], "A3");
    assert!(!bounded.contains_key("a4-only"));
    assert!(!bounded.contains_key("b4-only"));

    assert!(
        journal
            .snapshot_checked(Some(&BTreeSet::new()), None)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        journal.snapshot_checked(None, None).unwrap(),
        journal.all_records().unwrap()
    );
}

#[test]
fn live_and_cold_replay_publish_the_same_repaired_versions() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut live = Journal::open(&path).unwrap();
    live.append(&[json!({"id": "shared", "value": {"version": 1}})])
        .unwrap();
    live.append(&[
        json!({"id": "shared", "value": {"version": 2}}),
        json!({"id": "tail", "value": true}),
    ])
    .unwrap();
    let selected = live
        .snapshot_checked(Some(&BTreeSet::from([1, 2])), Some(2))
        .unwrap();
    let latest = live.snapshot_checked(None, None).unwrap();
    let versions = live.versions("shared", None).unwrap();
    live.close();

    let bytes = std::fs::read(&path).unwrap();
    assert_eq!(bytes.last(), Some(&b'\n'));
    std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.seq(), 2, "a content-complete tail is committed");
    assert_eq!(
        cold.snapshot_checked(Some(&BTreeSet::from([1, 2])), Some(2))
            .unwrap(),
        selected
    );
    assert_eq!(cold.snapshot_checked(None, None).unwrap(), latest);
    assert_eq!(cold.versions("shared", None).unwrap(), versions);
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    drop(cold);

    let complete = std::fs::read(&path).unwrap();
    let torn = [complete.as_slice(), b"{\"version\":1"].concat();
    std::fs::write(&path, torn).unwrap();
    let mut reopened = Journal::open(&path).unwrap();
    assert_eq!(reopened.seq(), 2, "a torn tail is never committed");
    assert_eq!(reopened.snapshot_checked(None, None).unwrap(), latest);
    assert_eq!(reopened.versions("shared", None).unwrap(), versions);
    assert!(reopened.versions("missing", None).unwrap().is_empty());
    assert_eq!(std::fs::read(&path).unwrap(), complete);
}

#[test]
fn record_too_large_publishes_no_version_or_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    journal
        .append(&[json!({"id": "accepted", "value": true})])
        .unwrap();
    let before = journal.snapshot_checked(None, None).unwrap();
    let versions = journal.versions("accepted", None).unwrap();
    let bytes = std::fs::read(&path).unwrap();

    let oversized = "x".repeat(MAX_RECORD_BYTES);
    assert_eq!(
        journal
            .append(&[json!({"id": "oversized", "value": oversized})])
            .err()
            .map(|error| error.code),
        Some("record-too-large".into())
    );
    assert_eq!(journal.seq(), 1);
    assert!(!journal.all_records().unwrap().contains_key("oversized"));
    assert!(journal.versions("oversized", None).unwrap().is_empty());
    assert_eq!(journal.versions("accepted", None).unwrap(), versions);
    assert_eq!(journal.snapshot_checked(None, None).unwrap(), before);
    assert_eq!(
        std::fs::read(&path).unwrap(),
        bytes,
        "size rejection precedes the write"
    );
}

#[test]
fn versions_preserve_order_bounds_and_independent_values() {
    let directory = tempfile::tempdir().unwrap();
    let mut journal = journal(directory.path());
    assert!(journal.versions("shared", None).unwrap().is_empty());
    let mut original = json!({"nested": {"count": 1}, "items": [1]});
    journal
        .append(&[json!({"id": "shared", "value": original.clone()})])
        .unwrap();
    journal
        .append(&[json!({"id": "unrelated", "value": true})])
        .unwrap();
    journal
        .append(&[json!({"id": "shared", "value": null})])
        .unwrap();
    let upper = journal.seq();
    let expected = vec![(1, original.clone()), (3, Value::Null)];
    let captured = journal.versions("shared", None).unwrap();
    assert_eq!(captured, expected);
    assert!(journal.versions("missing", None).unwrap().is_empty());
    assert!(journal.versions("shared", Some(0)).unwrap().is_empty());
    assert_eq!(journal.versions("shared", Some(2)).unwrap(), expected[..1]);
    assert_eq!(journal.versions("shared", Some(u64::MAX)).unwrap(), expected);
    original["nested"]["count"] = json!(9);
    original["items"][0] = json!(9);
    let mut returned = journal.versions("shared", None).unwrap();
    returned[0].1["nested"]["count"] = json!(8);
    returned[0].1["items"][0] = json!(8);
    journal
        .append(&[json!({"id": "shared", "value": {"next": true}})])
        .unwrap();
    assert_eq!(captured, expected);
    assert_eq!(journal.versions("shared", Some(upper)).unwrap(), expected);
    let all_live = journal.versions("shared", None).unwrap();
    assert_eq!(all_live[2], (4, json!({"next": true})));
    assert_eq!(all_live.len(), 3);
    journal.close();
    let mut cold = Journal::open(directory.path().join("session.jsonl")).unwrap();
    assert_eq!(cold.versions("shared", None).unwrap(), all_live);
    assert_eq!(cold.versions("shared", Some(upper)).unwrap(), expected);
}

#[test]
fn snapshots_are_independent_clones_of_committed_versions() {
    let directory = tempfile::tempdir().unwrap();
    let mut journal = journal(directory.path());
    let mut input = json!({"nested": {"count": 1}, "items": [{"count": 1}]});
    journal
        .append(&[json!({"id": "value", "value": input.clone()})])
        .unwrap();
    let expected = input.clone();
    let first = journal
        .snapshot_checked(Some(&BTreeSet::from([1])), None)
        .unwrap();

    input["nested"]["count"] = json!(2);
    input["items"][0]["count"] = json!(2);
    assert_eq!(journal.all_records().unwrap()["value"], expected);
    assert_eq!(first["value"], expected);

    let mut returned = journal.snapshot_checked(None, None).unwrap();
    returned.get_mut("value").unwrap()["nested"]["count"] = json!(9);
    assert_eq!(first["value"], expected);
    assert_eq!(journal.snapshot_checked(None, None).unwrap()["value"], expected);

    journal
        .append(&[json!({"id": "value", "value": {"nested": {"count": 3}}})])
        .unwrap();
    assert_eq!(first["value"], expected);
    assert_eq!(
        journal
            .snapshot_checked(Some(&BTreeSet::from([1])), None)
            .unwrap()["value"],
        expected
    );
    assert_eq!(journal.all_records().unwrap()["value"]["nested"]["count"], 3);
    assert_eq!(
        journal
            .snapshot_checked(Some(&BTreeSet::from([2])), None)
            .unwrap()["value"]["nested"]["count"],
        3
    );
}

#[test]
fn append_publishes_a_new_view_and_leaves_previous_returns_unchanged() {
    let directory = tempfile::tempdir().unwrap();
    let mut journal = journal(directory.path());
    assert_eq!(journal.first_commit_seq("a", None), None);
    journal
        .append(&[json!({"id": "a", "value": {"n": 1, "items": [{"n": 1}]}})])
        .unwrap();
    let before = journal.snapshot_checked(None, None).unwrap();
    let versions = journal.versions("a", None).unwrap();
    let mut held = journal.snapshot_checked(None, None).unwrap();
    held.insert("a".into(), json!({"n": 99}));
    held.insert("extra".into(), json!(true));
    let mut version_list = versions.clone();
    version_list.push((9, json!("nope")));
    version_list[0].1["n"] = json!(8);

    journal
        .append(&[
            json!({"id": "a", "value": {"n": 2, "items": [{"n": 2}]}}),
            json!({"id": "b", "value": true}),
        ])
        .unwrap();

    assert_eq!(before["a"]["n"], 1);
    assert_eq!(before["a"]["items"][0]["n"], 1);
    assert_eq!(versions, vec![(1, json!({"n": 1, "items": [{"n": 1}]}))]);
    assert_eq!(version_list[0].1["n"], 8);
    assert_eq!(journal.snapshot_checked(None, None).unwrap()["a"]["n"], 2);
    assert_eq!(journal.snapshot_checked(None, None).unwrap()["b"], true);
    assert!(
        !journal
            .snapshot_checked(None, Some(1))
            .unwrap()
            .contains_key("b")
    );
    assert_eq!(
        journal.versions("a", None).unwrap(),
        vec![
            (1, json!({"n": 1, "items": [{"n": 1}]})),
            (2, json!({"n": 2, "items": [{"n": 2}]})),
        ]
    );
    assert_eq!(
        journal.versions("a", Some(1)).unwrap(),
        vec![(1, json!({"n": 1, "items": [{"n": 1}]}))]
    );
    assert_eq!(journal.versions("b", None).unwrap(), vec![(2, json!(true))]);
    assert_eq!(journal.first_commit_seq("a", None), Some(1));
    assert_eq!(journal.first_commit_seq("b", Some(2)), Some(2));
    assert_eq!(journal.first_commit_seq("b", Some(1)), None);
    let mut first = journal.snapshot_checked(None, None).unwrap();
    let second = journal.snapshot_checked(None, None).unwrap();
    first.get_mut("a").unwrap()["n"] = json!(99);
    assert_eq!(second["a"]["n"], 2);
    assert_eq!(journal.versions("a", None).unwrap()[1].1["n"], 2);
    let mut listed = journal.versions("a", None).unwrap();
    let again = journal.versions("a", None).unwrap();
    listed[0].1["n"] = json!(7);
    assert_eq!(again[0].1["n"], 1);
    assert_eq!(journal.snapshot_checked(None, None).unwrap()["a"]["n"], 2);
}

#[test]
fn first_commit_seq_matches_the_first_published_version() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    assert_eq!(journal.first_commit_seq("input:a", None), None);
    journal
        .append(&[
            json!({"id": "input:a", "value": {"n": 1, "body": "a"}}),
            json!({"id": "input:b", "value": {"n": 1, "body": "b"}}),
        ])
        .unwrap();
    journal
        .append(&[json!({"id": "note", "value": {"n": 1}})])
        .unwrap();
    journal
        .append(&[json!({"id": "input:a", "value": {"n": 2, "body": "later"}})])
        .unwrap();
    let born = journal.versions("input:a", None).unwrap()[0].0;
    assert_eq!(journal.first_commit_seq("input:a", None), Some(born));
    assert_eq!(
        journal.first_commit_seq("input:b", None),
        journal
            .versions("input:b", None)
            .unwrap()
            .first()
            .map(|(seq, _)| *seq)
    );
    assert_eq!(journal.first_commit_seq("input:a", Some(born)), Some(born));
    assert_eq!(journal.first_commit_seq("input:a", Some(born - 1)), None);
    assert_eq!(journal.first_commit_seq("missing", None), None);
    assert_eq!(
        journal.first_commit_seq("note", None),
        journal
            .versions("note", None)
            .unwrap()
            .first()
            .map(|(seq, _)| *seq)
    );
    assert_eq!(
        journal.first_commit_seq("input:a", None),
        journal.first_commit_seq("input:b", None)
    );
    let seq = journal.seq();
    assert_eq!(
        journal
            .append(&[
                json!({"id": "input:a", "value": 1}),
                json!({"id": "input:a", "value": 2}),
            ])
            .unwrap_err()
            .code,
        "invalid-change"
    );
    assert_eq!(journal.seq(), seq);
    assert_eq!(journal.first_commit_seq("input:a", None), Some(born));
    let b_born = journal.first_commit_seq("input:b", None);
    journal.close();
    let mut cold = Journal::open(&path).unwrap();
    assert_eq!(cold.first_commit_seq("input:a", None), Some(born));
    assert_eq!(cold.first_commit_seq("input:b", None), b_born);
    assert_eq!(cold.versions("input:a", None).unwrap()[0].0, born);
}

#[test]
fn first_commit_seq_uses_zero_disk_preads() {
    let directory = tempfile::tempdir().unwrap();
    let mut journal = journal(directory.path());
    let body = "x".repeat(4096);
    for version in 0..12 {
        let mut changes =
            vec![json!({"id": "conv:main:msg:0", "value": {"index": 0, "role": "user", "content": body, "version": version}})];
        for other in 1..9 {
            changes.push(json!({"id": format!("conv:main:msg:{other}"), "value": {"index": other, "role": "user", "content": body}}));
        }
        journal.append(&changes).unwrap();
    }
    journal.reset_pread_count();
    assert_eq!(journal.first_commit_seq("conv:main:msg:0", None), Some(1));
    assert_eq!(
        journal.pread_count(),
        0,
        "first_commit_seq must use SecondaryMetaIndex with zero disk preads"
    );
    let listed = journal.versions("conv:main:msg:0", Some(1)).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(journal.pread_count(), 1);
}

#[test]
fn a_damaged_complete_line_is_still_corrupt_and_does_not_change_the_file() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let good = "{\"version\":1,\"seq\":1,\"changes\":[{\"id\":\"a\",\"value\":1}]}\n";
    let samples = [
        format!(
            "{good}{{broken\n{{\"version\":1,\"seq\":2,\"changes\":[{{\"id\":\"b\",\"value\":2}}]}}\n"
        ),
        format!(
            "{good}{{\"version\":1,\"seq\":3,\"changes\":[{{\"id\":\"b\",\"value\":2}}]}}\n"
        ),
    ];
    for sample in samples {
        std::fs::write(&path, &sample).unwrap();
        let before = std::fs::read(&path).unwrap();
        assert_eq!(Journal::open(&path).err().unwrap().code, "corrupt-session");
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}

#[test]
fn a_failed_write_does_not_publish_the_id_index() {
    let directory = tempfile::tempdir().unwrap();
    let mut journal = journal(directory.path());
    journal
        .append(&[json!({"id": "kept", "value": {"n": 1}})])
        .unwrap();
    let snapshot = journal.snapshot_checked(None, None).unwrap();
    let versions = journal.versions("kept", None).unwrap();
    let born = journal.first_commit_seq("kept", None);
    journal.handle = Some(Box::new(Failing { failures: 1 }));
    assert_eq!(
        journal
            .append(&[
                json!({"id": "kept", "value": {"n": 2}}),
                json!({"id": "new", "value": true}),
            ])
            .unwrap_err()
            .code,
        "storage-failed"
    );
    assert_eq!(journal.seq(), 1);
    assert_eq!(journal.snapshot_checked(None, None).unwrap(), snapshot);
    assert_eq!(journal.versions("kept", None).unwrap(), versions);
    assert!(journal.versions("new", None).unwrap().is_empty());
    assert_eq!(journal.first_commit_seq("kept", None), born);
    assert_eq!(journal.first_commit_seq("new", None), None);
    assert_eq!(
        journal
            .append(&[json!({"id": "later", "value": true})])
            .unwrap_err()
            .code,
        "storage-failed"
    );
    assert_eq!(journal.versions("kept", None).unwrap(), versions);
}

/// 缓存路径对照一份不看索引的全量重放。
#[test]
fn cached_reads_match_full_replay_across_a_random_append_sequence() {
    const BATCHES: u64 = 40;
    const ID_COUNT: usize = 8;
    const BOUNDS: usize = 5;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let mut journal = Journal::open(&path).unwrap();
    let mut lines = Vec::new();
    let ids: Vec<_> = (0..ID_COUNT).map(|index| format!("id{index}")).collect();
    let mut seed = 20_261_113u64;
    let mut random = || {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        seed
    };
    let version_compares = std::cell::Cell::new(0usize);
    let snapshot_compares = std::cell::Cell::new(0usize);

    let value_at = |batch: u64, slot: usize| -> Value {
        match (batch + slot as u64) % 6 {
            0 => json!(batch * 10 + slot as u64),
            1 => json!(format!("v{batch}.{slot}")),
            2 => Value::Null,
            3 => json!(slot % 2 == 0),
            4 => {
                json!({"nested": {"n": batch, "tag": format!("t{slot}")}, "items": [batch, {"n": slot}]})
            }
            _ => json!([batch, {"id": slot, "ok": true}]),
        }
    };
    let bounds = |batch: u64| -> [Option<u64>; BOUNDS] {
        [
            Some(0),
            Some(batch.saturating_sub(1)),
            Some(batch),
            Some(batch.saturating_add(3)),
            Some(u64::MAX),
        ]
    };
    let compare_snapshot = |journal: &mut Journal,
                            lines: &[String],
                            seqs: Option<&BTreeSet<u64>>,
                            until: Option<u64>| {
        assert_eq!(
            journal.snapshot_checked(seqs, until).unwrap(),
            replay_snapshot(lines, seqs, until)
        );
        snapshot_compares.set(snapshot_compares.get() + 1);
    };
    let compare_versions =
        |journal: &mut Journal, lines: &[String], id: &str, until: Option<u64>| {
            let actual = journal.versions(id, until).unwrap();
            let expected = replay_versions(lines, id, until);
            assert_eq!(actual, expected);
            assert_eq!(
                journal.first_commit_seq(id, until),
                expected.first().map(|(seq, _)| *seq)
            );
            version_compares.set(version_compares.get() + 1);
        };

    for batch in 1..=BATCHES {
        let width = 1 + (random() as usize % 4);
        let mut chosen = Vec::new();
        while chosen.len() < width {
            let id = ids[(random() as usize) % ids.len()].clone();
            if !chosen.contains(&id) {
                chosen.push(id);
            }
        }
        let changes: Vec<_> = chosen
            .iter()
            .enumerate()
            .map(|(slot, id)| json!({"id": id, "value": value_at(batch, slot)}))
            .collect();
        lines.push(logical_line(batch, &changes));
        journal.append(&changes).unwrap();
        compare_snapshot(&mut journal, &lines, None, None);
        compare_snapshot(&mut journal, &lines, Some(&BTreeSet::new()), None);
        let mut selected = BTreeSet::new();
        for seq in 1..=batch {
            if random() % 10 < 3 {
                selected.insert(seq);
            }
        }
        selected.insert(batch + 5);
        for until in bounds(batch) {
            compare_snapshot(&mut journal, &lines, None, until);
            compare_snapshot(&mut journal, &lines, Some(&selected), until);
            for id in &ids {
                compare_versions(&mut journal, &lines, id, until);
            }
        }
        compare_versions(&mut journal, &lines, &chosen[0], None);
        compare_versions(&mut journal, &lines, "missing", Some(batch));
        if batch % 17 == 0 {
            assert_eq!(
                journal
                    .append(&[
                        json!({"id": "bad id", "value": 1}),
                        json!({"id": "bad id", "value": 2}),
                    ])
                    .unwrap_err()
                    .code,
                "invalid-change"
            );
            compare_snapshot(&mut journal, &lines, None, None);
            compare_versions(&mut journal, &lines, &chosen[0], None);
        }
    }

    assert_eq!(journal.seq(), BATCHES);
    assert_eq!(lines.len(), BATCHES as usize);
    journal.close();
    let mut cold = Journal::open(&path).unwrap();
    compare_snapshot(&mut cold, &lines, None, None);
    compare_snapshot(
        &mut cold,
        &lines,
        Some(&BTreeSet::from([1, 20, BATCHES, 999])),
        Some(15),
    );
    for id in &ids {
        compare_versions(&mut cold, &lines, id, None);
        compare_versions(&mut cold, &lines, id, Some(10));
    }
    let rejected = (1..=BATCHES).filter(|batch| batch % 17 == 0).count();
    assert_eq!(
        version_compares.get(),
        BATCHES as usize * (ID_COUNT * BOUNDS + 2) + rejected + ID_COUNT * 2
    );
    assert_eq!(
        snapshot_compares.get(),
        BATCHES as usize * (2 + BOUNDS * 2) + rejected + 2
    );
    assert_eq!(version_compares.get(), 1_698);
    assert_eq!(snapshot_compares.get(), 484);
}

fn logical_line(seq: u64, changes: &[Value]) -> String {
    serde_json::to_string(&json!({"version": 1, "seq": seq, "changes": changes})).unwrap()
}

fn replay_snapshot(
    lines: &[String],
    seqs: Option<&BTreeSet<u64>>,
    until_seq: Option<u64>,
) -> BTreeMap<String, Value> {
    let until = until_seq.unwrap_or(lines.len() as u64);
    let mut latest = BTreeMap::new();
    for (index, line) in lines.iter().enumerate() {
        let seq = index as u64 + 1;
        if seq > until {
            break;
        }
        if seqs.is_some_and(|seqs| !seqs.contains(&seq)) {
            continue;
        }
        let row: Value = serde_json::from_str(line).unwrap();
        for change in row["changes"].as_array().unwrap() {
            latest.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    latest
}

fn replay_versions(
    lines: &[String],
    identifier: &str,
    until_seq: Option<u64>,
) -> Vec<(u64, Value)> {
    let until = until_seq.unwrap_or(lines.len() as u64);
    let mut versions = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        let seq = index as u64 + 1;
        if seq > until {
            break;
        }
        let row: Value = serde_json::from_str(line).unwrap();
        for change in row["changes"].as_array().unwrap() {
            if change["id"] == identifier {
                versions.push((seq, change["value"].clone()));
            }
        }
    }
    versions
}

fn v6_journal(dir: &Path) -> (std::path::PathBuf, Journal) {
    let path = dir.join("sessions").join("s1.jsonl");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    (path.clone(), Journal::open(&path).unwrap())
}

fn v6_init_changes() -> Vec<Value> {
    vec![
        json!({
            "id": "session:meta",
            "value": {
                "schemaVersion": SESSION_SCHEMA_VERSION,
                "sessionId": "s1",
                "rootProfileId": "main",
                "foregroundConversationId": "main",
                "createdAt": "2026-12-01T00:00:00.000Z",
                "updatedAt": "2026-12-01T00:00:00.000Z",
            }
        }),
        json!({
            "id": "conversation:main",
            "value": {
                "conversationId": "main",
                "parentId": null,
                "profileKey": "main",
                "lifecycle": "idle",
                "messageCount": 0,
                "createdAt": "2026-12-01T00:00:00.000Z",
                "updatedAt": "2026-12-01T00:00:00.000Z",
            }
        }),
    ]
}

#[test]
fn v6_publish_and_warm_hydrate_match_dense_reads_with_zero_prefix_preads() {
    let dir = tempfile::tempdir().unwrap();
    let (path, mut journal) = v6_journal(dir.path());
    journal.append(&v6_init_changes()).unwrap();
    journal
        .append(&[json!({
            "id": "conv:main:msg:0",
            "value": {
                "index": 0,
                "role": "user",
                "content": "hello world",
                "createdAt": "2026-12-01T00:01:00.000Z",
            }
        })])
        .unwrap();
    journal
        .append(&[json!({"id": "note", "value": {"ok": true, "n": 2}})])
        .unwrap();
    assert!(
        !super::super::journal_index::index_directory_for(&path)
            .join("manifest.json")
            .exists(),
        "under the threshold a live append does not publish"
    );
    journal.close();
    let index = super::super::journal_index::index_directory_for(&path);
    assert!(index.join("manifest.json").is_file());
    let generations = std::fs::read_dir(index.join("g")).unwrap().count();
    assert_eq!(generations, 1);

    let mut hydrated = Journal::open(&path).unwrap();
    assert!(hydrated.fast_installed());
    assert_eq!(hydrated.index_observations(), 1);
    assert_eq!(
        hydrated.pread_count(),
        0,
        "warm open must perform zero prefix preads"
    );
    // Active-branch message summary metadata is immediately available with 0 preads.
    let meta_slot = hydrated
        .active_conversation_messages_meta("main")
        .unwrap()
        .get(&0)
        .unwrap();
    assert_eq!(meta_slot.meta.preview, "hello world");
    assert_eq!(hydrated.pread_count(), 0);

    let snapshot = hydrated.snapshot_checked(None, None).unwrap();
    let versions = hydrated.versions("note", None).unwrap();
    assert!(hydrated.versions("missing", None).unwrap().is_empty());
    assert!(hydrated.all_records().unwrap().get("missing").is_none());
    let digest =
        super::super::journal_index::state_digest_of_records(&hydrated.all_records().unwrap())
            .unwrap();
    drop(hydrated);

    super::super::journal_index::remove_index_directory(&path).unwrap();
    let mut dense = Journal::open(&path).unwrap();
    assert!(!dense.fast_installed());
    assert_eq!(dense.snapshot_checked(None, None).unwrap(), snapshot);
    assert_eq!(dense.versions("note", None).unwrap(), versions);
    assert_eq!(
        super::super::journal_index::state_digest_of_records(&dense.all_records().unwrap())
            .unwrap(),
        digest
    );
}

#[test]
fn non_v6_sessions_do_not_publish_or_install_warm_index() {
    let dir = tempfile::tempdir().unwrap();
    let (path, mut journal) = v6_journal(dir.path());
    journal
        .append(&[json!({
            "id": "session:meta",
            "value": {"schemaVersion": 5, "sessionId": "s1"}
        })])
        .unwrap();
    journal.close();
    assert!(
        !super::super::journal_index::index_directory_for(&path)
            .join("manifest.json")
            .exists()
    );
    let reopened = Journal::open(&path).unwrap();
    assert!(!reopened.fast_installed());
    assert_eq!(reopened.seq(), 1);
    assert_eq!(reopened.index_observations(), 0);
}

#[test]
fn forced_publication_covers_the_tail_below_the_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let (path, mut journal) = v6_journal(dir.path());
    journal.append(&v6_init_changes()).unwrap();
    journal.request_forced_publication();
    journal
        .append(&[json!({"id":"rewind:r1","value":{"ok":true}})])
        .unwrap();
    let manifest: Value = serde_json::from_slice(
        &std::fs::read(
            super::super::journal_index::index_directory_for(&path).join("manifest.json"),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(manifest["frontier"]["seq"], 2);
    assert_eq!(manifest["session"]["schemaVersion"], SESSION_SCHEMA_VERSION);
    let mut cold = Journal::open(&path).unwrap();
    assert!(cold.fast_installed());
    assert_eq!(cold.all_records().unwrap()["rewind:r1"]["ok"], true);
}

fn artifact_files(path: &Path) -> Vec<std::path::PathBuf> {
    let dir = path.with_file_name(format!(
        "{}.artifacts",
        path.file_stem().unwrap().to_string_lossy()
    ));
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|file| file.extension().and_then(|ext| ext.to_str()) == Some("json"))
        .collect();
    files.sort();
    files
}

fn v6_response_round(round: u64, chars: usize, prior_msgs: &[Value]) -> (Vec<Value>, Value) {
    let text = format!("round-{round}-{}", "字".repeat(chars));
    let reference = format!("r{round}");
    let turn_id = format!("t{round}");
    let idx = round - 1;
    let blocks = json!([{"type": "text", "text": text}]);
    let msg_val = json!({
        "index": idx,
        "role": "assistant",
        "turnId": turn_id,
        "responseRef": reference,
        "content": text,
        "blocks": blocks,
        "createdAt": format!("2026-12-01T00:{:02}:00.000Z", round % 60),
    });
    let req_val = json!({
        "requestRef": reference,
        "purpose": "turn",
        "owner": {"conversationId": "main", "turnId": turn_id},
        "model": "prov/fast",
        "messages": prior_msgs,
        "result": {"text": text, "blocks": blocks, "stop": "stop"},
    });
    let changes = vec![
        json!({"id": format!("request:{reference}"), "value": req_val}),
        json!({"id": format!("conv:main:msg:{idx}"), "value": msg_val}),
    ];
    (changes, msg_val)
}

#[test]
fn warm_open_leaves_all_closed_bodies_unread_and_single_message_pread_is_o1_without_cascade() {
    let dir = tempfile::tempdir().unwrap();
    let (path, mut journal) = v6_journal(dir.path());
    journal.append(&v6_init_changes()).unwrap();
    let mut history: Vec<Value> = Vec::new();
    for (round, chars) in [(1_u64, 4000_usize), (2, 6000), (3, 8000)] {
        let (changes, msg_val) = v6_response_round(round, chars, &history);
        journal.append(&changes).unwrap();
        history.push(msg_val);
    }
    journal.close();
    let files = artifact_files(&path);
    assert_eq!(files.len(), 3);

    super::super::response::reset_body_read_bytes();
    let mut opened = Journal::open(&path).unwrap();
    assert!(opened.fast_installed());
    assert_eq!(
        opened.pread_count(),
        0,
        "warm open must do ZERO journal prefix preads"
    );
    assert_eq!(
        super::super::response::body_read_bytes(),
        0,
        "warm open must read ZERO external responseBody artifacts"
    );

    // Reading ONLY the latest message (index 2, whose request:r3.messages embeds index 0 & 1!)
    // MUST read ONLY line 4 + r3's artifact (<= 2 preads, 1 artifact), NEVER cascading into r1/r2!
    let latest_seq = opened
        .active_conversation_messages_meta("main")
        .unwrap()
        .get(&2)
        .unwrap()
        .seq;
    let msg2 = opened
        .read_message_at_seq("main", 2, latest_seq)
        .unwrap()
        .unwrap();
    assert!(msg2["content"].as_str().unwrap().starts_with("round-3-"));
    assert!(
        opened.pread_count() <= 2,
        "expected <= 2 preads for single responseRef message, got {}",
        opened.pread_count()
    );
    let r3_body_bytes = super::super::response::body_read_bytes();
    let sizes: Vec<u64> = files
        .iter()
        .map(|f| std::fs::metadata(f).unwrap().len())
        .collect();
    assert_eq!(
        sizes.iter().filter(|s| **s == r3_body_bytes).count(),
        1,
        "must read ONLY the single target responseBody artifact, not earlier request.messages bodies"
    );

    // Deleting r1 & r2's artifacts proves shallow read of index 2 NEVER touches them,
    // while reading index 0 explicitly reports 503 corrupt-session (never panics!).
    let r3_file = files
        .iter()
        .find(|f| std::fs::metadata(f).unwrap().len() == r3_body_bytes)
        .unwrap()
        .clone();
    for file in &files {
        if file != &r3_file {
            std::fs::remove_file(file).unwrap();
        }
    }
    let msg2_again = opened
        .read_message_at_seq("main", 2, latest_seq)
        .unwrap()
        .unwrap();
    assert_eq!(msg2_again["content"], msg2["content"]);

    let slot0_seq = opened
        .active_conversation_messages_meta("main")
        .unwrap()
        .get(&0)
        .unwrap()
        .seq;
    let err = opened
        .read_message_at_seq("main", 0, slot0_seq)
        .unwrap_err();
    assert_eq!(err.code, "corrupt-session");
    assert_eq!(err.status, 503);
}

#[test]
fn a_broken_manifest_reopens_dense_and_matches() {
    let dir = tempfile::tempdir().unwrap();
    let (path, mut journal) = v6_journal(dir.path());
    journal.append(&v6_init_changes()).unwrap();
    journal
        .append(&[json!({"id":"note","value":{"n":1}})])
        .unwrap();
    journal.close();
    let manifest =
        super::super::journal_index::index_directory_for(&path).join("manifest.json");
    std::fs::write(&manifest, b"{not json").unwrap();
    let mut hydrated = Journal::open(&path).unwrap();
    assert!(!hydrated.fast_installed());
    super::super::journal_index::remove_index_directory(&path).unwrap();
    let mut dense = Journal::open(&path).unwrap();
    assert_eq!(
        hydrated.snapshot_checked(None, None).unwrap(),
        dense.snapshot_checked(None, None).unwrap()
    );
}

#[test]
fn faulted_journal_does_not_publish() {
    let dir = tempfile::tempdir().unwrap();
    let (path, mut journal) = v6_journal(dir.path());
    journal.append(&v6_init_changes()).unwrap();
    journal.fail_append(false);
    assert_eq!(
        journal
            .append(&[json!({"id":"note","value":true})])
            .unwrap_err()
            .code,
        "storage-failed"
    );
    journal.close();
    assert!(
        !super::super::journal_index::index_directory_for(&path)
            .join("manifest.json")
            .exists()
    );
}

#[test]
fn publication_failure_keeps_the_committed_batch() {
    let dir = tempfile::tempdir().unwrap();
    let (path, mut journal) = v6_journal(dir.path());
    journal.append(&v6_init_changes()).unwrap();
    let index = super::super::journal_index::index_directory_for(&path);
    std::fs::write(&index, b"not-a-directory").unwrap();
    journal.request_forced_publication();
    journal
        .append(&[json!({"id":"note","value":{"kept":true}})])
        .unwrap();
    assert_eq!(journal.seq(), 2);
    assert_eq!(journal.all_records().unwrap()["note"]["kept"], true);
    journal.close();
    let cold = Journal::open(&path).unwrap();
    assert_eq!(cold.seq(), 2);
    assert!(!cold.fast_installed());
}

#[test]
fn mtime_change_at_the_frontier_falls_back_to_dense() {
    let dir = tempfile::tempdir().unwrap();
    let (path, mut journal) = v6_journal(dir.path());
    journal.append(&v6_init_changes()).unwrap();
    journal.close();
    let touched = Command::new("touch").arg(&path).status().unwrap();
    assert!(touched.success());
    let mut hydrated = Journal::open(&path).unwrap();
    assert!(!hydrated.fast_installed());
    assert_eq!(
        hydrated.snapshot_checked(None, None).unwrap()["session:meta"]["schemaVersion"],
        SESSION_SCHEMA_VERSION
    );
}

fn run_publish_child(dir: &Path, seam: &str) -> std::process::ExitStatus {
    let mut child = Command::new(std::env::current_exe().unwrap());
    child.env("SOLARIS_PUBLISH_CHILD", seam);
    child.env("SOLARIS_PUBLISH_SEAM", seam);
    child.env("SOLARIS_PUBLISH_DIR", dir);
    child.args([
        "--exact",
        "storage::journal::tests::publish_crash_windows_replay_the_batch_once",
        "--test-threads",
        "1",
    ]);
    child.status().unwrap()
}

#[test]
fn publish_crash_windows_replay_the_batch_once() {
    if let Ok(seam) = std::env::var("SOLARIS_PUBLISH_CHILD") {
        let dir = std::env::var("SOLARIS_PUBLISH_DIR").unwrap();
        let path = Path::new(&dir).join("sessions").join("s1.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        journal.request_forced_publication();
        journal
            .append(&[json!({"id":"note","value":{"seam":seam}})])
            .unwrap();
        return;
    }
    for seam in ["journal-fsynced", "generation-written", "manifest-renamed"] {
        let dir = tempfile::tempdir().unwrap();
        let (path, mut journal) = v6_journal(dir.path());
        journal.append(&v6_init_changes()).unwrap();
        journal.close();
        let before = std::fs::read(
            super::super::journal_index::index_directory_for(&path).join("manifest.json"),
        )
        .unwrap();
        let status = run_publish_child(dir.path(), seam);
        assert!(!status.success(), "{seam} child should die at the seam");
        let mut cold = Journal::open(&path).unwrap();
        assert_eq!(cold.seq(), 2, "{seam}");
        assert_eq!(cold.versions("note", None).unwrap().len(), 1, "{seam}");
        let after = std::fs::read(
            super::super::journal_index::index_directory_for(&path).join("manifest.json"),
        )
        .unwrap();
        if seam == "manifest-renamed" {
            assert_ne!(after, before, "{seam}");
            assert!(cold.fast_installed(), "{seam}");
        } else {
            assert_eq!(after, before, "{seam}");
        }
    }
}
