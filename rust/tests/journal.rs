use serde_json::json;
use solaris_agent::{
    Error, Result,
    journal::{Journal, Validate},
};

fn path(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "solaris-agent-{name}-{}.jsonl",
        uuid::Uuid::new_v4()
    ))
}

#[test]
fn commits_reload_and_repairs_only_a_trailing_fragment() {
    let path = path("journal-replay");
    let mut journal = Journal::open(&path).unwrap();
    journal.repair_tail().unwrap();
    assert_eq!(
        journal.commit(vec![("a".into(), json!({"n":1}))]).unwrap(),
        1
    );
    journal.close().unwrap();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"{unfinished")
        .unwrap();
    let mut reopened = Journal::open(&path).unwrap();
    assert_eq!(reopened.seq, 1);
    reopened.repair_tail().unwrap();
    assert_eq!(std::fs::read(&path).unwrap().last(), Some(&b'\n'));
    assert_eq!(reopened.commit(vec![("b".into(), json!(true))]).unwrap(), 2);
    reopened.close().unwrap();
    std::fs::remove_file(path).unwrap();
}

#[test]
fn rejects_duplicate_keys_in_a_batch_without_advancing_sequence() {
    let path = path("journal-duplicate");
    let mut journal = Journal::open(&path).unwrap();
    journal.repair_tail().unwrap();
    let result = journal.commit(vec![("same".into(), json!(1)), ("same".into(), json!(2))]);
    assert_eq!(result.unwrap_err().code, "invalid-change");
    assert_eq!(journal.seq, 0);
    journal.close().unwrap();
    std::fs::remove_file(path).unwrap();
}

fn validate_frozen(
    records: &std::collections::BTreeMap<String, serde_json::Value>,
    previous: Option<&std::collections::BTreeMap<String, serde_json::Value>>,
) -> Result<()> {
    if previous.is_some_and(|previous| {
        previous.get("frozen").is_some() && records.get("frozen") != previous.get("frozen")
    }) {
        return Err(Error::new("frozen-record", 409));
    }
    if records.contains_key("tail") {
        return Err(Error::new("invalid-tail-record", 409));
    }
    Ok(())
}

#[test]
fn rejects_historical_record_rewrites_during_replay() {
    let path = path("journal-rewrite");
    let mut journal = Journal::open(&path).unwrap();
    journal.repair_tail().unwrap();
    journal
        .commit(vec![("frozen".into(), json!({"text":"original"}))])
        .unwrap();
    journal
        .commit(vec![("frozen".into(), json!({"text":"changed"}))])
        .unwrap();
    journal.close().unwrap();

    let error = match Journal::open_validated(&path, validate_frozen as Validate) {
        Ok(_) => panic!("historical rewrite should be rejected"),
        Err(error) => error,
    };
    assert_eq!(error.code, "corrupt-session");
    std::fs::remove_file(path).unwrap();
}

#[test]
fn commit_validation_rejects_without_faulting_and_partial_tail_is_ignored() {
    let path = path("journal-validation");
    let mut journal = Journal::open_validated(&path, validate_frozen).unwrap();
    journal.repair_tail().unwrap();
    let error = journal
        .commit(vec![("tail".into(), json!(true))])
        .unwrap_err();
    assert_eq!(error.code, "invalid-tail-record");
    assert!(!journal.faulted);
    assert_eq!(journal.seq, 0);
    journal.commit(vec![("kept".into(), json!(true))]).unwrap();
    journal.close().unwrap();

    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(br#"{"version":1,"seq":2,"changes":[{"id":"tail","value":true}]"#)
        .unwrap();
    let mut reopened = Journal::open_validated(&path, validate_frozen).unwrap();
    assert_eq!(reopened.seq, 1);
    assert_eq!(reopened.records.get("kept"), Some(&json!(true)));
    reopened.repair_tail().unwrap();
    assert_eq!(std::fs::read(&path).unwrap().last(), Some(&b'\n'));
    reopened.close().unwrap();
    std::fs::remove_file(path).unwrap();
}

use std::io::Write;
