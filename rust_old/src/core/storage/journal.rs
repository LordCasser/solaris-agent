use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    ops::Index,
    path::Path,
    sync::Arc,
};

use serde_json::{Value, json};

use crate::error::{Error, Result};

const MAX_RECORD_BYTES: usize = 1024 * 1024;

/// A snapshot shares its index; changed snapshots copy only keys and record references.
#[derive(Clone, Debug, Default)]
pub struct Records(
    Arc<BTreeMap<String, Arc<Value>>>,
    Arc<crate::core::records::timeline::Indexes>,
);

impl Records {
    pub(crate) fn history(&self, id: &str) -> Option<&crate::core::records::timeline::Sequence> {
        self.1.histories.get(id)
    }
    pub(crate) fn call_by_provider_call_id(
        &self,
        turn: &str,
        provider_call_id: &str,
    ) -> Option<&Value> {
        self.1
            .calls
            .get(&(turn.to_owned(), provider_call_id.to_owned()))
            .map(Arc::as_ref)
    }
    pub(crate) fn conversation_by_history(&self, id: &str) -> Option<&Value> {
        self.1.conversations.get(id).map(Arc::as_ref)
    }
    pub(crate) fn input_by_turn(&self, turn: &str) -> Option<&Value> {
        self.1.inputs.get(turn).map(Arc::as_ref)
    }
    pub(crate) fn resources(
        &self,
        head: &str,
    ) -> Option<&crate::core::records::timeline::Sequence> {
        self.1.resources.get(head)
    }
    pub(crate) fn path(&self, head: &str) -> Option<&crate::core::records::timeline::Sequence> {
        self.1.paths.get(head)
    }
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &str) -> Option<&Value> {
        self.0.get(key).map(Arc::as_ref)
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.0.contains_key(key)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &Value)> + Clone {
        self.0.iter().map(|(key, value)| (key, value.as_ref()))
    }

    pub(crate) fn prefix<'a>(
        &'a self,
        prefix: &'a str,
    ) -> impl Iterator<Item = (&'a String, &'a Value)> {
        self.0
            .range(prefix.to_owned()..)
            .take_while(move |(key, _)| key.starts_with(prefix))
            .map(|(key, value)| (key, value.as_ref()))
    }

    pub fn insert(&mut self, key: String, value: Value) {
        let value = Arc::new(value);
        if crate::core::records::timeline::Indexes::tracks(&key) {
            Arc::make_mut(&mut self.1).insert(&key, value.clone(), &self.0);
        }
        Arc::make_mut(&mut self.0).insert(key, value);
    }
}

impl Index<&str> for Records {
    type Output = Value;

    fn index(&self, key: &str) -> &Self::Output {
        &self.0[key]
    }
}

pub type Validate = fn(&Records, Option<&Records>) -> Result<()>;
type ValidateChanges = fn(&Records, &Records, &[(String, Value)]) -> Result<()>;

pub struct Journal {
    pub records: Records,
    pub seq: u64,
    pub faulted: bool,
    path: std::path::PathBuf,
    file: Option<File>,
    closed: bool,
    validate: Option<Validate>,
    validate_changes: Option<ValidateChanges>,
}

fn failure(code: &str, status: u16) -> Error {
    Error::new(code, status)
}
fn corrupt() -> Error {
    failure("corrupt-session", 503)
}
fn storage_failure() -> Error {
    failure("storage-failed", 503)
}

fn valid_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || b"_.:-".contains(b))
        && id != "."
        && id != ".."
}

fn valid_json(value: &Value) -> bool {
    match value {
        Value::Null | Value::Bool(_) | Value::String(_) => true,
        Value::Number(n) => {
            n.as_i64().is_some() || n.as_u64().is_some() || n.as_f64().is_some_and(f64::is_finite)
        }
        Value::Array(items) => items.iter().all(valid_json),
        Value::Object(items) => items.values().all(valid_json),
    }
}

fn decode(
    bytes: &[u8],
    validate: Option<Validate>,
    journal_path: &Path,
) -> Result<(Records, u64, usize)> {
    let complete = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
    let text = std::str::from_utf8(&bytes[..complete]).map_err(|_| corrupt())?;
    let mut records = Records::new();
    let mut seq = 0_u64;
    if !text.is_empty() {
        for line in text[..text.len() - 1].split('\n') {
            let parsed: Value = serde_json::from_str(line).map_err(|_| corrupt())?;
            let row = parsed.as_object().ok_or_else(corrupt)?;
            if row.get("version") != Some(&json!(1))
                || row.get("seq").and_then(Value::as_u64) != Some(seq + 1)
            {
                return Err(corrupt());
            }
            let changes = row
                .get("changes")
                .and_then(Value::as_array)
                .ok_or_else(corrupt)?;
            let mut seen = BTreeSet::new();
            let mut candidate = records.clone();
            for change in changes {
                let object = change.as_object().ok_or_else(corrupt)?;
                let id = object
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(corrupt)?;
                let value = object.get("value").ok_or_else(corrupt)?;
                if !valid_id(id) || !seen.insert(id.to_owned()) || !valid_json(value) {
                    return Err(corrupt());
                }
                let folder = journal_path.parent().unwrap_or_else(|| Path::new("."));
                let value = crate::core::storage::native_codec::decode_value(
                    folder,
                    &candidate,
                    id,
                    value.clone(),
                )?;
                candidate.insert(id.to_owned(), value);
            }
            if let Some(validate) = validate {
                validate(&candidate, Some(&records)).map_err(|_| corrupt())?;
            }
            records = candidate;
            seq += 1;
        }
    }
    if let Some(validate) = validate {
        validate(&records, None).map_err(|_| corrupt())?;
    }
    Ok((records, seq, complete))
}

impl Journal {
    #[cfg(test)]
    pub(crate) fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_inner(path, None)
    }

    pub fn open_validated(path: impl AsRef<Path>, validate: Validate) -> Result<Self> {
        Self::open_inner(path, Some(validate))
    }

    pub(crate) fn open_incremental(
        path: impl AsRef<Path>,
        validate: Validate,
        validate_changes: ValidateChanges,
    ) -> Result<Self> {
        let mut journal = Self::open_validated(path, validate)?;
        journal.validate_changes = Some(validate_changes);
        Ok(journal)
    }

    fn open_inner(path: impl AsRef<Path>, validate: Option<Validate>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut journal = Self {
            records: Records::new(),
            seq: 0,
            faulted: false,
            path,
            file: None,
            closed: false,
            validate,
            validate_changes: None,
        };
        let mut bytes = Vec::new();
        match File::open(&journal.path) {
            Ok(mut file) => {
                file.read_to_end(&mut bytes)
                    .map_err(|_| storage_failure())?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(journal),
            Err(_) => return Err(storage_failure()),
        }
        let (records, seq, _) = decode(&bytes, journal.validate, &journal.path)?;
        journal.records = records;
        journal.seq = seq;
        Ok(journal)
    }

    pub fn repair_tail(&mut self) -> Result<()> {
        if self.closed {
            return Err(failure("session-closed", 503));
        }
        if self.faulted {
            return Err(storage_failure());
        }
        if self.file.is_some() {
            return Ok(());
        }
        if let Some(parent) = self.path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent).map_err(|_| {
                self.faulted = true;
                storage_failure()
            })?;
        }
        let operation = (|| -> Result<_> {
            let mut file = OpenOptions::new()
                .create(true)
                .read(true)
                .append(true)
                .open(&self.path)
                .map_err(|_| storage_failure())?;
            let mut bytes = Vec::new();
            file.seek(SeekFrom::Start(0))
                .map_err(|_| storage_failure())?;
            file.read_to_end(&mut bytes)
                .map_err(|_| storage_failure())?;
            let (records, seq, complete) = decode(&bytes, self.validate, &self.path)?;
            if complete != bytes.len() {
                file.set_len(complete as u64)
                    .map_err(|_| storage_failure())?;
            }
            Ok((file, records, seq))
        })();
        match operation {
            Ok((file, records, seq)) => {
                self.file = Some(file);
                self.records = records;
                self.seq = seq;
                Ok(())
            }
            Err(error) if error.code == "corrupt-session" => Err(error),
            Err(_) => {
                self.faulted = true;
                self.file = None;
                Err(storage_failure())
            }
        }
    }

    pub fn commit(&mut self, changes: Vec<(String, Value)>) -> Result<u64> {
        if self.closed {
            return Err(failure("session-closed", 503));
        }
        if self.faulted {
            return Err(storage_failure());
        }
        if self.file.is_none() {
            return Err(failure("session-paused", 503));
        }
        if changes.is_empty() {
            return Ok(self.seq);
        }
        let mut seen = BTreeSet::new();
        for (id, value) in &changes {
            if !valid_id(id) || !valid_json(value) || !seen.insert(id) {
                return Err(failure("invalid-change", 400));
            }
        }
        let mut candidate = self.records.clone();
        for (id, value) in &changes {
            candidate.insert(id.clone(), value.clone());
        }
        if let Some(validate_changes) = self.validate_changes {
            validate_changes(&candidate, &self.records, &changes)?;
        } else if let Some(validate) = self.validate {
            validate(&candidate, Some(&self.records))?;
        }
        let next_seq = self.seq + 1;
        let encoded = serde_json::to_vec(&json!({"version":1,"seq":next_seq,"changes":changes.iter().map(|(id,value)| json!({"id":id,"value":crate::core::storage::native_codec::encode_value(id, value)})).collect::<Vec<_>>() }))
            .map_err(|_| failure("invalid-json", 400))?;
        if encoded.len() + 1 > MAX_RECORD_BYTES {
            return Err(failure("record-too-large", 413));
        }
        let file = self.file.as_mut().expect("checked above");
        if file
            .write_all(&encoded)
            .and_then(|_| file.write_all(b"\n"))
            .is_err()
        {
            self.faulted = true;
            return Err(storage_failure());
        }
        self.records = candidate;
        self.seq = next_seq;
        Ok(next_seq)
    }

    pub fn close(&mut self) -> Result<()> {
        self.closed = true;
        if let Some(file) = self.file.take() {
            let result = file.sync_all();
            drop(file);
            if result.is_err() {
                self.faulted = true;
                return Err(storage_failure());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_file_write_keeps_the_published_snapshot_and_sequence() {
        let path = std::env::temp_dir().join(format!(
            "solaris-failed-write-{}.jsonl",
            uuid::Uuid::new_v4()
        ));
        let mut journal = Journal::open(&path).unwrap();
        journal.repair_tail().unwrap();
        journal
            .commit(vec![
                ("state".into(), json!({"status":"working"})),
                ("compaction:span".into(), json!({"source":"source","summary":"summary","historyId":"branch","from":0,"to":1})),
                (
                    "message:branch:0".into(),
                    json!({"role":"assistant","content":"original"}),
                ),
                (
                    "call:one".into(),
                    json!({"prepared":{"query":"original"},"evidence":{"data":"saved"}}),
                ),
                (
                    "timeline-node:root".into(),
                    json!({"head":"root","parent":null,"commitSeq":1,"authRefs":["call:one"]}),
                ),
            ])
            .unwrap();
        let before = journal.records.clone();
        assert!(Arc::ptr_eq(&before.0, &journal.records.0));

        // A read-only writer fails deterministically without a production fault hook.
        journal.file = Some(File::open(&path).unwrap());
        let error = journal
            .commit(vec![
                ("state".into(), json!({"status":"completed"})),
                ("compaction:span".into(), json!({"source":"source","summary":"summary","historyId":"branch","from":0,"to":1,"replacement":"unpublished"})),
                (
                    "call:one".into(),
                    json!({"prepared":{"query":"unpublished"},"evidence":{"data":"saved"}}),
                ),
                (
                    "timeline-node:root".into(),
                    before["timeline-node:root"].clone(),
                ),
                (
                    "message:branch:1".into(),
                    json!({"role":"assistant","content":"unpublished"}),
                ),
                (
                    "timeline-node:next".into(),
                    json!({"head":"next","parent":"root","commitSeq":2}),
                ),
            ])
            .unwrap_err();
        assert_eq!(error.code, "storage-failed");
        assert!(journal.faulted);
        assert_eq!(journal.seq, 1);
        assert_eq!(journal.records.history("branch").unwrap().len(), 1);
        assert!(journal.records.path("next").is_none());
        assert!(Arc::ptr_eq(&before.0, &journal.records.0));
        assert_eq!(journal.records["state"]["status"], "working");
        assert_eq!(
            journal.records["compaction:span"],
            before["compaction:span"]
        );
        assert_eq!(
            journal
                .records
                .resources("root")
                .unwrap()
                .range(0, 1, false)[0]
                .1
                .value["prepared"]["query"],
            "original"
        );
        assert_eq!(
            journal
                .commit(vec![("later".into(), json!(true))])
                .unwrap_err()
                .code,
            "storage-failed"
        );
        journal.close().unwrap();

        let reopened = Journal::open(&path).unwrap();
        assert_eq!(reopened.seq, 1);
        assert_eq!(reopened.records["state"]["status"], "working");
        assert_eq!(
            reopened.records["compaction:span"],
            before["compaction:span"]
        );
        assert_eq!(
            reopened
                .records
                .resources("root")
                .unwrap()
                .range(0, 1, false)[0]
                .1
                .value["prepared"]["query"],
            "original"
        );
        assert!(!reopened.records.contains_key("later"));
        std::fs::remove_file(path).unwrap();
    }
}

#[cfg(all(test, unix))]
mod partial_write_tests {
    use super::*;
    use std::os::{fd::OwnedFd, unix::net::UnixStream};

    #[test]
    fn partial_append_faults_without_publication_and_repair_keeps_the_complete_prefix() {
        let path = std::env::temp_dir().join(format!(
            "solaris-partial-write-{}.jsonl",
            uuid::Uuid::new_v4()
        ));
        let mut journal = Journal::open(&path).unwrap();
        journal.repair_tail().unwrap();
        journal.commit(vec![("saved".into(), json!(1))]).unwrap();
        let before = journal.records.clone();
        let complete_len = fs::metadata(&path).unwrap().len();
        let (writer, mut reader) = UnixStream::pair().unwrap();
        let receive_path = path.clone();
        let receiver = std::thread::spawn(move || {
            let mut fragment = [0; 4096];
            let read = reader.read(&mut fragment).unwrap();
            assert!(read > 0);
            OpenOptions::new()
                .append(true)
                .open(receive_path)
                .unwrap()
                .write_all(&fragment[..read])
                .unwrap();
            // Closing after a prefix forces write_all to fail after making progress.
        });
        journal.file = Some(File::from(OwnedFd::from(writer)));
        let error = journal
            .commit(vec![
                ("partial".into(), json!("x".repeat(900_000))),
                (
                    "failure-details".into(),
                    json!({"details":{"constraint":"material-read","conversationId":"conversation-a"}}),
                ),
            ])
            .unwrap_err();
        receiver.join().unwrap();
        assert_eq!(error.code, "storage-failed");
        assert!(journal.faulted);
        assert_eq!(journal.seq, 1);
        assert!(Arc::ptr_eq(&before.0, &journal.records.0));
        assert!(!journal.records.contains_key("partial"));
        assert!(!journal.records.contains_key("failure-details"));
        assert!(fs::metadata(&path).unwrap().len() > complete_len);
        let _ = journal.close();
        let mut recovered = Journal::open(&path).unwrap();
        assert_eq!(recovered.seq, 1);
        assert_eq!(recovered.records["saved"], 1);
        assert!(!recovered.records.contains_key("partial"));
        assert!(!recovered.records.contains_key("failure-details"));
        recovered.repair_tail().unwrap();
        assert_eq!(fs::metadata(&path).unwrap().len(), complete_len);
        recovered.commit(vec![("after".into(), json!(2))]).unwrap();
        assert_eq!(recovered.seq, 2);
        recovered.close().unwrap();
        fs::remove_file(path).unwrap();
    }
}

#[cfg(test)]
mod candidate_cost_tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn unrelated_write_shares_timeline_index_roots_instead_of_cloning_maps() {
        for count in [256, 2048] {
            let mut records = Records::new();
            for i in 0..count {
                records.insert(format!("timeline-node:{i}"), json!({"head":i.to_string(),"parent":if i == 0 {Value::Null} else {json!((i-1).to_string())},"commitSeq":i+1}));
            }
            let old = records.clone();
            let started = Instant::now();
            records.insert("state".into(), json!({"status":"working"}));
            let control = started.elapsed();
            assert!(Arc::ptr_eq(&old.1, &records.1));
            let started = Instant::now();
            let mut indexed = old.clone();
            indexed.insert("input:new".into(), json!({"turnId":"new","content":"new"}));
            let indexed_time = started.elapsed();
            assert!(!Arc::ptr_eq(&old.1, &indexed.1));
            assert!(!old.contains_key("state"));
            eprintln!(
                "D-J01 timeline roots={count} main_map_key_copies={count} unrelated_index_map_key_copies=0 indexed_map_key_copies={} shared_values={count} control={control:?} indexed={indexed_time:?}",
                2 * count
            );
        }
    }
}
