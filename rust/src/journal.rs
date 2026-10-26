use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};

use serde_json::{Value, json};

use crate::error::{Error, Result};

const MAX_RECORD_BYTES: usize = 1024 * 1024;

pub type Validate = fn(&BTreeMap<String, Value>, Option<&BTreeMap<String, Value>>) -> Result<()>;

pub struct Journal {
    pub records: BTreeMap<String, Value>,
    pub seq: u64,
    pub faulted: bool,
    path: std::path::PathBuf,
    file: Option<File>,
    closed: bool,
    validate: Option<Validate>,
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
) -> Result<(BTreeMap<String, Value>, u64, usize)> {
    let complete = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
    let text = std::str::from_utf8(&bytes[..complete]).map_err(|_| corrupt())?;
    let mut records = BTreeMap::new();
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
                candidate.insert(id.to_owned(), value.clone());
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
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_inner(path, None)
    }

    pub fn open_validated(path: impl AsRef<Path>, validate: Validate) -> Result<Self> {
        Self::open_inner(path, Some(validate))
    }

    fn open_inner(path: impl AsRef<Path>, validate: Option<Validate>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut journal = Self {
            records: BTreeMap::new(),
            seq: 0,
            faulted: false,
            path,
            file: None,
            closed: false,
            validate,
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
        let (records, seq, _) = decode(&bytes, journal.validate)?;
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
            let (records, seq, complete) = decode(&bytes, self.validate)?;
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
        if let Some(validate) = self.validate {
            validate(&candidate, Some(&self.records))?;
        }
        let next_seq = self.seq + 1;
        let encoded = serde_json::to_vec(&json!({"version":1,"seq":next_seq,"changes":changes.iter().map(|(id,value)| json!({"id":id,"value":value})).collect::<Vec<_>>() }))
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
