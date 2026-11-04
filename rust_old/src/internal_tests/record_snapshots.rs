use crate::{
    Error, Result,
    core::{
        context::history::read_payload,
        storage::journal::{Journal, Records},
    },
};
use serde_json::{Value, json};

fn path() -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "solaris-record-snapshots-{}.jsonl",
        uuid::Uuid::new_v4()
    ))
}

fn validate(records: &Records, previous: Option<&Records>) -> Result<()> {
    if let Some(previous) = previous {
        if let Some(message) = previous.get("message:main:0") {
            // Validating a candidate must borrow the existing historical body.
            assert!(std::ptr::eq(message, &records["message:main:0"]));
        }
    }
    if records.contains_key("rejected") {
        return Err(Error::new("rejected-record", 409));
    }
    Ok(())
}

#[test]
fn long_history_snapshots_share_bodies_and_keep_old_versions_after_commit_and_replay() {
    let path = path();
    let mut journal = Journal::open_validated(&path, validate).unwrap();
    journal.repair_tail().unwrap();
    let mut changes = (0..128)
        .map(|i| {
            (
                format!("message:main:{i}"),
                json!({"role":if i % 2 == 0 {"user"} else {"assistant"},"content":format!("{i}:{}", "history ".repeat(512))}),
            )
        })
        .collect::<Vec<_>>();
    let payload = json!({"model":"frozen","history":{"id":"main","count":128}});
    changes.push(("request:frozen".into(), json!({"requestRef":"frozen","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":payload})));
    changes.push(("status".into(), json!({"state":"working"})));
    journal.commit(changes).unwrap();

    let old = journal.records.clone();
    let frozen = read_payload(&old, &payload).unwrap();
    for _ in 0..32 {
        let snapshot = journal.records.clone();
        for (key, value) in snapshot.iter() {
            assert!(std::ptr::eq(value, &old[key]));
        }
    }

    journal
        .commit(vec![("status".into(), json!({"state":"completed"}))])
        .unwrap();
    assert_eq!(old["status"]["state"], "working");
    assert_eq!(journal.records["status"]["state"], "completed");
    assert!(!std::ptr::eq(&old["status"], &journal.records["status"]));
    for (key, value) in old.iter().filter(|(key, _)| key.starts_with("message:")) {
        assert!(std::ptr::eq(value, &journal.records[key]));
        assert_eq!(value["content"], journal.records[key]["content"]);
    }
    assert_eq!(read_payload(&old, &payload).unwrap(), frozen);
    assert_eq!(read_payload(&journal.records, &payload).unwrap(), frozen);

    let error = journal
        .commit(vec![("rejected".into(), Value::Bool(true))])
        .unwrap_err();
    assert_eq!(error.code, "rejected-record");
    assert!(!journal.faulted);
    assert_eq!(journal.seq, 2);
    assert!(!journal.records.contains_key("rejected"));
    assert_eq!(old["status"]["state"], "working");
    journal.close().unwrap();

    let reopened = Journal::open_validated(&path, validate).unwrap();
    assert_eq!(reopened.seq, 2);
    assert_eq!(reopened.records["status"]["state"], "completed");
    assert_eq!(read_payload(&reopened.records, &payload).unwrap(), frozen);
    assert!(!reopened.records.contains_key("rejected"));
    std::fs::remove_file(path).unwrap();
}
