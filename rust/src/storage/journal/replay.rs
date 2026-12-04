//! Journal streaming cold replay, true warm-prefix lazy loading, pinned read-only snapshots,
//! shallow `read_request_result` hydration, torn-tail repair, and derived index publication.

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::Value;

use crate::errors::{Error, Result};
use crate::records::conversation::{
    SESSION_META_KEY, SESSION_SCHEMA_VERSION, parse_message_key, parse_turn_key,
};
use crate::records::summary::{
    ATTEMPT_PREFIX, REQUEST_PREFIX, extract_physical_request_result_body_refs,
};

use super::Journal;
use super::codec::{
    MAX_RECORD_BYTES, collect_codec_refs, corrupt_session, decode, fast_eligible_first_line,
    storage_failed,
};
use crate::storage::journal_index::{
    self, ClassifyOptions, IndexRow, NULL_VALUE_DIGEST, RejectReason, SourceVerdict,
    find_last_newline, observe_file_metadata, observe_path_metadata, open_readonly_shared,
    read_exact_at_full, read_first_line_from_file,
};
use crate::storage::response;

const STREAM_CHUNK_BYTES: usize = 64 * 1024;

/// Internal error discriminating index `value_digest` drift on an intact `journal.jsonl` line
/// (recoverable via dense streaming replay of the authoritative log) from genuine log/artifact
/// corruption or storage errors (`503 corrupt-session` / `503 storage-failed`).
enum ReadRecordError {
    DigestDrift,
    Fatal(Error),
}

impl ReadRecordError {
    fn into_error(self) -> Error {
        match self {
            ReadRecordError::DigestDrift => corrupt_session(),
            ReadRecordError::Fatal(err) => err,
        }
    }
}

impl Journal {
    /// Load journal in either writable or read-only mode without ever calling `fs::read(&self.path)`.
    pub(super) fn load(
        &mut self,
        initial_data: Option<Vec<u8>>,
        cancel_flag: Option<&AtomicBool>,
    ) -> Result<()> {
        if let Some(bytes) = initial_data {
            let complete = bytes
                .iter()
                .rposition(|&b| b == b'\n')
                .map_or(0, |last| last + 1);
            self.size = complete as u64;
            self.snapshot_limit_offset = Some(complete as u64);
            self.initial_data = Some(bytes);
            if self.read_only {
                self.stream_cold_from_initial_data(complete, cancel_flag)?;
                return Ok(());
            }
            // Writable with initial_data is unused in production; support cleanly anyway.
            self.stream_cold_from_initial_data(complete, cancel_flag)?;
            let writer = self.open_writer()?;
            self.handle = Some(writer);
            self.reader = open_readonly_shared(&self.path).ok();
            return Ok(());
        }

        if self.read_only {
            let file = match open_readonly_shared(&self.path) {
                Ok(f) => f,
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    self.size = 0;
                    self.snapshot_limit_offset = Some(0);
                    return Ok(());
                }
                Err(_) => return Err(storage_failed()),
            };
            let limit = find_last_newline(&file).map_err(|_| storage_failed())?;
            return self.load_pinned_readonly(file, limit, cancel_flag);
        }

        // Writable mode: open read-only shared handle if file exists, NEVER `fs::read(&self.path)`.
        let existing_file = match open_readonly_shared(&self.path) {
            Ok(f) => Some(f),
            Err(err) if err.kind() == io::ErrorKind::NotFound => None,
            Err(_) => return Err(storage_failed()),
        };

        let mut verdict: Option<SourceVerdict> = None;
        let mut complete_offset = 0u64;
        let mut raw_file_len = 0u64;

        if let Some(file) = existing_file {
            raw_file_len = file.metadata().map_err(|_| storage_failed())?.len();
            complete_offset = find_last_newline(&file).map_err(|_| storage_failed())?;
            self.size = complete_offset;
            self.reader = Some(file);

            if complete_offset > 0 {
                let first_line = {
                    let reader = self.reader.as_ref().expect("reader set");
                    read_first_line_from_file(reader, complete_offset)
                        .map_err(|_| storage_failed())?
                };
                if let Some(ref fl) = first_line
                    && fast_eligible_first_line(fl)
                {
                    let v = self.observe_index_pinned(raw_file_len, false);
                    let installed = if let SourceVerdict::Accept(ref accepted) = v {
                        self.install_warm_prefix_and_tail(accepted, complete_offset, cancel_flag)?
                    } else {
                        false
                    };
                    if installed {
                        verdict = Some(v);
                    } else {
                        self.reset_state_keep_reader();
                        self.stream_range_from_reader(0, complete_offset, cancel_flag)?;
                    }
                } else {
                    self.stream_range_from_reader(0, complete_offset, cancel_flag)?;
                }
            }
        }

        let writer = self.open_writer()?;
        self.handle = Some(writer);
        if self.reader.is_none() {
            self.reader = open_readonly_shared(&self.path).ok();
        }

        if raw_file_len > complete_offset {
            let tail_len = raw_file_len - complete_offset;
            if tail_len as usize > MAX_RECORD_BYTES {
                self.truncate_tail(complete_offset)?;
            } else {
                let mut tail = vec![0u8; tail_len as usize];
                let reader = self.reader.as_ref().ok_or_else(storage_failed)?;
                let n = read_exact_at_full(reader, &mut tail, complete_offset)
                    .map_err(|_| storage_failed())?;
                tail.truncate(n);
                self.repair_tail(&tail, complete_offset)?;
            }
        }

        if let Ok(meta) = fs::metadata(&self.path) {
            self.size = meta.len();
        }
        self.settle_derived(if self.warm_prefix_installed {
            verdict.as_ref()
        } else {
            None
        });
        Ok(())
    }

    /// Load a strictly read-only Journal bound to `(file, snapshot_limit_offset)`:
    /// - Zero path re-open, zero mutation, ignores uncommitted bytes >= `snapshot_limit_offset`.
    /// - Uses warm `index/` with 1 bounded retry on `RejectReason::GenerationMissing` (`ENOENT`).
    pub(super) fn load_pinned_readonly(
        &mut self,
        file: File,
        snapshot_limit_offset: u64,
        cancel_flag: Option<&AtomicBool>,
    ) -> Result<()> {
        self.read_only = true;
        self.size = snapshot_limit_offset;
        self.snapshot_limit_offset = Some(snapshot_limit_offset);
        self.reader = Some(file);

        if snapshot_limit_offset == 0 {
            return Ok(());
        }

        let first_line = {
            let reader = self.reader.as_ref().expect("reader set");
            read_first_line_from_file(reader, snapshot_limit_offset)
                .map_err(|_| storage_failed())?
        };
        if let Some(ref fl) = first_line
            && fast_eligible_first_line(fl)
        {
            // Read-only index classification with 1 bounded retry on `GenerationMissing`
            // (eliminates live-writer generation rotation TOCTOU race).
            let mut verdict = self.observe_index_pinned(snapshot_limit_offset, true);
            if matches!(verdict, SourceVerdict::Reject(RejectReason::GenerationMissing)) {
                verdict = self.observe_index_pinned(snapshot_limit_offset, true);
            }
            if let SourceVerdict::Accept(ref accepted) = verdict
                && self.install_warm_prefix_and_tail(accepted, snapshot_limit_offset, cancel_flag)?
            {
                return Ok(());
            }
            self.reset_state_keep_reader();
        }

        self.stream_range_from_reader(0, snapshot_limit_offset, cancel_flag)
    }

    fn observe_index_pinned(&mut self, effective_size: u64, is_readonly: bool) -> SourceVerdict {
        self.index_observations += 1;
        let reader = self.reader.as_ref().expect("reader must be open");
        let stat = observe_file_metadata(reader, Some(effective_size));
        // In read-only mode against a live writer, stat.mtime/ctime may advance if a torn tail was
        // just written past `snapshot_limit_offset`; skip `stat_signals` only if file grew past
        // `effective_size` (actual file length != effective_size), otherwise check normally.
        let actual_len = reader.metadata().map(|m| m.len()).unwrap_or(effective_size);
        let check_stat = !is_readonly || actual_len == effective_size;
        journal_index::classify_source(
            &self.path,
            &stat,
            ClassifyOptions {
                verify_index: true,
                stat_signals: check_stat,
                file: Some(reader),
                from: None,
                index_dir: self.index_dir_override.as_deref(),
                session_id: self.session_id_override.as_deref(),
            },
        )
    }

    fn install_warm_prefix_and_tail(
        &mut self,
        accepted: &journal_index::AcceptedSource,
        complete_offset: u64,
        cancel_flag: Option<&AtomicBool>,
    ) -> Result<bool> {
        let Some(rows) = accepted.rows.as_ref() else {
            return Ok(false);
        };
        let Some(ws) = accepted.working_set.as_ref() else {
            return Ok(false);
        };
        if (rows.len() as u64) < accepted.frontier_seq {
            return Ok(false);
        }

        // Load verified prefix `1..=frontier_seq` purely from `g/<gen>.idx` (ZERO prefix `pread`s!).
        for row in rows.iter().take(accepted.frontier_seq as usize) {
            if check_cancelled(cancel_flag) {
                return Err(Error::new("operation-cancelled", 499));
            }
            self.secondary.apply_row(row, &mut self.order);
            self.rows.push(row.clone());
        }
        self.seq = accepted.frontier_seq;
        self.working_set = ws.records.clone();
        self.secondary.max_pending_directive_seq = ws.max_pending_directive_seq;
        self.secondary.max_schedule_terminal_order_by_turn =
            ws.max_schedule_terminal_order_by_turn.clone();
        self.warm_prefix_installed = true;
        // Restore active branch's O(1) calibration slots & O(turn delegations) bucket index from
        // the verified prefix index (zero disk `pread`s; tail lines below advance incrementally).
        self.rebuild_calibration_slots_for_active_branch();
        self.rebuild_active_delegations_for_active_branch();

        // Stream ONLY `[frontier_offset .. complete_offset]` tail!
        // If tail hydration hits `DigestDrift` on a prefix row whose line digest matches
        // `journal.jsonl`, return `Ok(false)` so the caller cleanly falls back to dense replay.
        if complete_offset > accepted.frontier_offset {
            match self.stream_range_from_reader_inner(
                accepted.frontier_offset,
                complete_offset,
                cancel_flag,
            ) {
                Ok(()) => {}
                Err(ReadRecordError::DigestDrift) => return Ok(false),
                Err(ReadRecordError::Fatal(err)) => return Err(err),
            }
        }
        Ok(true)
    }

    fn reset_state_keep_reader(&mut self) {
        self.seq = 0;
        self.working_set.clear();
        self.order.clear();
        self.rows.clear();
        self.secondary.clear();
        self.warm_prefix_installed = false;
    }

    /// Discard the derived warm index and rebuild the complete in-memory projection via streaming
    /// dense replay of the authoritative `journal.jsonl` (respecting `snapshot_limit_offset` in
    /// read-only mode, and marking writable journals for forced index self-healing on `close()`).
    fn fallback_to_dense(&mut self) -> Result<()> {
        if !self.warm_prefix_installed {
            return Ok(());
        }
        let complete = self.snapshot_limit_offset.unwrap_or(self.size);
        self.reset_state_keep_reader();
        let replay_res = if self.initial_data.is_some() {
            self.stream_cold_from_initial_data(complete as usize, None)
        } else {
            self.stream_range_from_reader(0, complete, None)
        };
        if let Err(err) = replay_res {
            self.faulted = true;
            return Err(err);
        }
        if !self.read_only {
            self.derived.published = false;
            self.derived.frontier_seq = 0;
            self.derived.frontier_offset = 0;
            self.derived.pending_batches = self.seq;
            self.derived.pending_bytes = self.size;
            self.derived.force = true;
        }
        Ok(())
    }

    /// Stream complete `\n`-terminated lines in `[start_offset .. end_offset)` from `self.reader`
    /// using bounded 64 KiB chunks (NEVER reads the entire file into RAM).
    fn stream_range_from_reader(
        &mut self,
        start_offset: u64,
        end_offset: u64,
        cancel_flag: Option<&AtomicBool>,
    ) -> Result<()> {
        self.stream_range_from_reader_inner(start_offset, end_offset, cancel_flag)
            .map_err(ReadRecordError::into_error)
    }

    fn stream_range_from_reader_inner(
        &mut self,
        start_offset: u64,
        end_offset: u64,
        cancel_flag: Option<&AtomicBool>,
    ) -> std::result::Result<(), ReadRecordError> {
        if start_offset >= end_offset {
            return Ok(());
        }
        let mut pos = start_offset;
        let mut line_start_offset = start_offset;
        let mut pending: Vec<u8> = Vec::new();
        let mut chunk = vec![0u8; STREAM_CHUNK_BYTES];

        while pos < end_offset {
            if check_cancelled(cancel_flag) {
                return Err(ReadRecordError::Fatal(Error::new("operation-cancelled", 499)));
            }
            let to_read = ((end_offset - pos) as usize).min(STREAM_CHUNK_BYTES);
            let read = {
                let reader = self
                    .reader
                    .as_ref()
                    .ok_or_else(|| ReadRecordError::Fatal(storage_failed()))?;
                read_exact_at_full(reader, &mut chunk[..to_read], pos)
                    .map_err(|_| ReadRecordError::Fatal(storage_failed()))?
            };
            if read == 0 {
                return Err(ReadRecordError::Fatal(corrupt_session()));
            }
            pos += read as u64;

            let mut slice = &chunk[..read];
            while let Some(nl_idx) = slice.iter().position(|&b| b == b'\n') {
                let seg = &slice[..=nl_idx];
                if pending.len() + seg.len() > MAX_RECORD_BYTES {
                    return Err(ReadRecordError::Fatal(corrupt_session()));
                }
                let line_bytes: Vec<u8> = if pending.is_empty() {
                    seg.to_vec()
                } else {
                    pending.extend_from_slice(seg);
                    std::mem::take(&mut pending)
                };
                let line_len = line_bytes.len() as u64;
                self.replay_single_line(&line_bytes, line_start_offset)?;
                line_start_offset += line_len;
                slice = &slice[nl_idx + 1..];
            }
            if !slice.is_empty() {
                if pending.len() + slice.len() > MAX_RECORD_BYTES {
                    return Err(ReadRecordError::Fatal(corrupt_session()));
                }
                pending.extend_from_slice(slice);
            }
        }
        if !pending.is_empty() {
            return Err(ReadRecordError::Fatal(corrupt_session()));
        }
        Ok(())
    }

    fn stream_cold_from_initial_data(
        &mut self,
        complete: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> Result<()> {
        let mut offset = 0usize;
        while offset < complete {
            if check_cancelled(cancel_flag) {
                return Err(Error::new("operation-cancelled", 499));
            }
            let line_bytes = {
                let data = self.initial_data.as_ref().ok_or_else(storage_failed)?;
                let rel = data[offset..complete]
                    .iter()
                    .position(|&b| b == b'\n')
                    .ok_or_else(corrupt_session)?;
                data[offset..=offset + rel].to_vec()
            };
            let len = line_bytes.len();
            self.replay_single_line(&line_bytes, offset as u64)
                .map_err(ReadRecordError::into_error)?;
            offset += len;
        }
        Ok(())
    }

    fn replay_single_line(
        &mut self,
        line_with_lf: &[u8],
        offset: u64,
    ) -> std::result::Result<(), ReadRecordError> {
        if line_with_lf.is_empty() || line_with_lf.last() != Some(&b'\n') {
            return Err(ReadRecordError::Fatal(corrupt_session()));
        }
        let text = std::str::from_utf8(&line_with_lf[..line_with_lf.len() - 1])
            .map_err(|_| ReadRecordError::Fatal(corrupt_session()))?;
        let row_json = decode(text, self.seq + 1).map_err(ReadRecordError::Fatal)?;
        let req_body_refs = row_json["changes"]
            .as_array()
            .map(|arr| extract_physical_request_result_body_refs(arr))
            .unwrap_or_default();
        let batch = self.decode_logical_batch_once(&row_json)?;
        let index_row = self
            .build_row_from_logical(self.seq + 1, offset, line_with_lf, &batch, &req_body_refs)
            .map_err(ReadRecordError::Fatal)?;
        self.commit_row_in_memory(index_row, &batch);
        Ok(())
    }

    /// Decode a physical JSONL batch into its logical `(id, Value)` pairs, resolving ONLY the
    /// minimal codec references (`collect_codec_refs`) via shallow lookup.
    fn decode_logical_batch_once(
        &self,
        row_json: &Value,
    ) -> std::result::Result<Vec<(String, Value)>, ReadRecordError> {
        let changes = row_json["changes"]
            .as_array()
            .ok_or_else(|| ReadRecordError::Fatal(corrupt_session()))?;
        let ref_ids = collect_codec_refs(changes);
        let in_batch: HashSet<&str> = changes.iter().filter_map(|c| c["id"].as_str()).collect();
        let mut ref_records = BTreeMap::new();
        for ref_id in ref_ids {
            if in_batch.contains(ref_id.as_str()) {
                continue;
            }
            if let Some(val) = self.get_record_for_codec_at_or_before_once(&ref_id, None)? {
                ref_records.insert(ref_id, val);
            }
        }
        let logical = response::decode_with_dir(
            changes,
            &ref_records,
            &self.path,
            self.response_artifacts_dir_override.as_deref(),
        )
        .map_err(ReadRecordError::Fatal)?;
        Ok(logical
            .into_iter()
            .map(|change| {
                (
                    change["id"].as_str().unwrap_or_default().to_owned(),
                    change["value"].clone(),
                )
            })
            .collect())
    }

    fn decode_logical_batch_with_fallback(&mut self, row_json: &Value) -> Result<Vec<(String, Value)>> {
        match self.decode_logical_batch_once(row_json) {
            Ok(batch) => Ok(batch),
            Err(ReadRecordError::DigestDrift) if self.warm_prefix_installed => {
                self.fallback_to_dense()?;
                self.decode_logical_batch_once(row_json)
                    .map_err(ReadRecordError::into_error)
            }
            Err(err) => Err(err.into_error()),
        }
    }

    /// Resolve one referenced record for `response::{encode_with_dir, decode_with_dir}` at the
    /// current physical head, automatically falling back to dense replay on `DigestDrift`.
    /// For `request:<ref>`, performs shallow result hydration ONLY (NEVER recursing into `request.messages`).
    pub(super) fn get_record_for_codec(&mut self, id: &str) -> Result<Option<Value>> {
        match self.get_record_for_codec_at_or_before_once(id, None) {
            Ok(val) => Ok(val),
            Err(ReadRecordError::DigestDrift) if self.warm_prefix_installed => {
                self.fallback_to_dense()?;
                self.get_record_for_codec_at_or_before_once(id, None)
                    .map_err(ReadRecordError::into_error)
            }
            Err(err) => Err(err.into_error()),
        }
    }

    fn get_record_for_codec_at_or_before_once(
        &self,
        id: &str,
        max_seq: Option<u64>,
    ) -> std::result::Result<Option<Value>, ReadRecordError> {
        if let Some(req_ref) = id.strip_prefix(REQUEST_PREFIX) {
            return self
                .read_request_shallow_stub(req_ref, max_seq)
                .map_err(ReadRecordError::Fatal);
        }
        let seq = match max_seq {
            None => {
                if let Some(val) = self.working_set.get(id) {
                    return Ok(Some(val.clone()));
                }
                let Some(&seq) = self.secondary.latest_live_seq.get(id) else {
                    return Ok(None);
                };
                seq
            }
            Some(limit) => {
                let Some(slots) = self.secondary.version_seqs.get(id) else {
                    return Ok(None);
                };
                let Some(&(seq, _)) = slots.iter().rev().find(|&&(s, _)| s <= limit) else {
                    return Ok(None);
                };
                seq
            }
        };
        let Some(val) = self.read_record_at_seq_once(id, seq)? else {
            return Ok(None);
        };
        if val.is_null() {
            Ok(None)
        } else {
            Ok(Some(val))
        }
    }

    /// Read and SHA-256-verify a single raw physical JSONL line at commit `seq` from the persistent
    /// read-only `File` handle (or `initial_data`).
    fn read_raw_line_at(&self, seq: u64) -> Result<(&IndexRow, Value)> {
        if seq == 0 {
            return Err(corrupt_session());
        }
        let row = self
            .rows
            .get(seq as usize - 1)
            .filter(|r| r.seq == seq)
            .ok_or_else(corrupt_session)?;
        let end = row
            .offset
            .checked_add(row.length)
            .ok_or_else(corrupt_session)?;
        if let Some(limit) = self.snapshot_limit_offset
            && end > limit
        {
            return Err(corrupt_session());
        }
        let buffer = if let Some(ref data) = self.initial_data {
            let start = row.offset as usize;
            let stop = end as usize;
            data.get(start..stop).ok_or_else(corrupt_session)?.to_vec()
        } else {
            let reader = self.reader.as_ref().ok_or_else(corrupt_session)?;
            let mut buf = vec![0u8; row.length as usize];
            let read =
                read_exact_at_full(reader, &mut buf, row.offset).map_err(|_| corrupt_session())?;
            self.pread_count.fetch_add(1, Ordering::Relaxed);
            if read != buf.len() {
                return Err(corrupt_session());
            }
            buf
        };
        if buffer.last() != Some(&b'\n') || journal_index::sha256_hex(&buffer) != row.digest {
            return Err(corrupt_session());
        }
        let text =
            std::str::from_utf8(&buffer[..buffer.len() - 1]).map_err(|_| corrupt_session())?;
        let parsed = decode(text, seq)?;
        Ok((row, parsed))
    }

    /// Global shallow request result hydration (`design.md` §2.3 #3):
    /// - Looks up global latest non-null `request:<request_ref>` at or before `max_seq` (NOT
    ///   filtered by `branch_seqs`).
    /// - Reads ONLY that 1 journal line + at most 1 external `resultBody` artifact file.
    /// - NEVER touches or recurses into `request.messages`.
    pub(crate) fn read_request_result(
        &self,
        request_ref: &str,
        max_seq: Option<u64>,
    ) -> Result<(Option<String>, Option<String>, Value)> {
        let req_key = format!("{REQUEST_PREFIX}{request_ref}");
        let seq = self
            .resolve_global_request_seq(&req_key, max_seq)
            .ok_or_else(corrupt_session)?;
        let (_, parsed) = self.read_raw_line_at(seq)?;
        let changes = parsed["changes"].as_array().ok_or_else(corrupt_session)?;
        let req_val = changes
            .iter()
            .find(|c| c["id"].as_str() == Some(req_key.as_str()))
            .map(|c| &c["value"])
            .ok_or_else(corrupt_session)?;
        let result = response::decode_request_result_shallow(
            &req_key,
            req_val,
            &self.path,
            self.response_artifacts_dir_override.as_deref(),
        )?;
        let owner_cid = req_val
            .pointer("/owner/conversationId")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let owner_tid = req_val
            .pointer("/owner/turnId")
            .and_then(Value::as_str)
            .map(str::to_owned);
        Ok((owner_cid, owner_tid, result))
    }

    fn resolve_global_request_seq(&self, req_key: &str, max_seq: Option<u64>) -> Option<u64> {
        if let Some(limit) = max_seq
            && let Some(slots) = self.secondary.version_seqs.get(req_key)
        {
            for &(s, _) in slots.iter().rev() {
                if s > limit {
                    continue;
                }
                if let Some(row) = self.rows.get(s as usize - 1)
                    && row.id_digest(req_key).is_some_and(|d| d != NULL_VALUE_DIGEST)
                {
                    return Some(s);
                }
            }
        }
        self.secondary.latest_request_seq.get(req_key).copied()
    }

    /// Shallowly construct a `request:<ref>` stub containing `requestRef`, `owner`, and hydrated
    /// `result` (WITHOUT hydrating `request.messages`) for `response::encode_with_dir` / `decode_with_dir`.
    fn read_request_shallow_stub(
        &self,
        request_ref: &str,
        max_seq: Option<u64>,
    ) -> Result<Option<Value>> {
        let req_key = format!("{REQUEST_PREFIX}{request_ref}");
        let Some(seq) = self.resolve_global_request_seq(&req_key, max_seq) else {
            return Ok(None);
        };
        let (_, parsed) = self.read_raw_line_at(seq)?;
        let changes = parsed["changes"].as_array().ok_or_else(corrupt_session)?;
        let Some(req_val) = changes
            .iter()
            .find(|c| c["id"].as_str() == Some(req_key.as_str()))
            .map(|c| &c["value"])
        else {
            return Ok(None);
        };
        if req_val.is_null() {
            return Ok(None);
        }
        let mut stub = serde_json::Map::new();
        stub.insert("requestRef".into(), Value::String(request_ref.to_owned()));
        if let Some(owner) = req_val.get("owner") {
            stub.insert("owner".into(), owner.clone());
        }
        if req_val.get("result").is_some_and(|r| !r.is_null())
            || req_val.get("resultBody").is_some()
        {
            let hydrated = response::decode_request_result_shallow(
                &req_key,
                req_val,
                &self.path,
                self.response_artifacts_dir_override.as_deref(),
            )?;
            stub.insert("result".into(), hydrated);
        }
        Ok(Some(Value::Object(stub)))
    }

    /// Global shallow read of `request:<ref>.announcedToolPool` (1 journal line, 0 artifacts,
    /// zero `request.messages` hydration).
    pub(crate) fn read_request_announced_tool_pool(&self, request_ref: &str) -> Result<Option<Value>> {
        let req_key = format!("{REQUEST_PREFIX}{request_ref}");
        let Some(&seq) = self.secondary.latest_request_seq.get(&req_key) else {
            return Ok(None);
        };
        let (_, parsed) = self.read_raw_line_at(seq)?;
        let changes = parsed["changes"].as_array().ok_or_else(corrupt_session)?;
        let Some(req_val) = changes
            .iter()
            .find(|c| c["id"].as_str() == Some(req_key.as_str()))
            .map(|c| &c["value"])
        else {
            return Ok(None);
        };
        Ok(req_val
            .get("announcedToolPool")
            .filter(|v| v.is_object())
            .cloned())
    }

    /// Read and SHA-256-verify one logical record `(id, seq)` on demand via shallow `pread`.
    ///
    /// - Mid-file `journal.jsonl` corruption (`line_digest` mismatch) or missing/corrupt external
    ///   `resultBody` artifact fails immediately with `503 corrupt-session`.
    /// - If the raw line SHA-256 matches `journal.jsonl` and logical hydration succeeds, yet the
    ///   derived `g/<gen>.idx` `value_digest` disagrees while `warm_prefix_installed == true`,
    ///   the discardable warm index is dropped, dense replay rebuilds authoritative state from
    ///   `journal.jsonl` (scheduling index self-healing on writable `close()`), and the read is
    ///   retried cleanly.
    pub(crate) fn read_record_at_seq(&mut self, id: &str, seq: u64) -> Result<Option<Value>> {
        match self.read_record_at_seq_once(id, seq) {
            Ok(val) => Ok(val),
            Err(ReadRecordError::DigestDrift) if self.warm_prefix_installed => {
                self.fallback_to_dense()?;
                self.read_record_at_seq_once(id, seq)
                    .map_err(ReadRecordError::into_error)
            }
            Err(err) => Err(err.into_error()),
        }
    }

    fn read_record_at_seq_once(
        &self,
        id: &str,
        seq: u64,
    ) -> std::result::Result<Option<Value>, ReadRecordError> {
        if self.secondary.latest_live_seq.get(id) == Some(&seq)
            && let Some(val) = self.working_set.get(id)
        {
            return Ok(Some(val.clone()));
        }
        let (row, parsed) = self
            .read_raw_line_at(seq)
            .map_err(ReadRecordError::Fatal)?;
        let changes = parsed["changes"]
            .as_array()
            .ok_or_else(|| ReadRecordError::Fatal(corrupt_session()))?;
        let Some(change) = changes.iter().find(|c| c["id"].as_str() == Some(id)) else {
            return Err(if self.warm_prefix_installed {
                ReadRecordError::DigestDrift
            } else {
                ReadRecordError::Fatal(corrupt_session())
            });
        };
        let raw_val = &change["value"];
        let logical = if raw_val.is_null() {
            Value::Null
        } else if raw_val.is_object() {
            if parse_message_key(id).is_some() && raw_val.get("responseRef").is_some() {
                let rref = raw_val["responseRef"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| ReadRecordError::Fatal(corrupt_session()))?;
                let (owner_cid, _, result) = self
                    .resolve_request_result_with_same_line(changes, rref, seq)
                    .map_err(ReadRecordError::Fatal)?;
                response::hydrate_single_message_shallow(
                    id,
                    raw_val,
                    owner_cid.as_deref(),
                    &result,
                )
                .map_err(ReadRecordError::Fatal)?
            } else if parse_turn_key(id).is_some() && raw_val.get("responseRef").is_some() {
                let rref = raw_val["responseRef"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| ReadRecordError::Fatal(corrupt_session()))?;
                let (owner_cid, owner_tid, result) = self
                    .resolve_request_result_with_same_line(changes, rref, seq)
                    .map_err(ReadRecordError::Fatal)?;
                response::hydrate_single_turn_shallow(
                    id,
                    raw_val,
                    owner_cid.as_deref(),
                    owner_tid.as_deref(),
                    &result,
                )
                .map_err(ReadRecordError::Fatal)?
            } else if id.starts_with(ATTEMPT_PREFIX) && raw_val.get("responseRef").is_some() {
                let rref = raw_val["responseRef"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| ReadRecordError::Fatal(corrupt_session()))?;
                let (_, _, result) = self
                    .resolve_request_result_with_same_line(changes, rref, seq)
                    .map_err(ReadRecordError::Fatal)?;
                response::hydrate_single_attempt_shallow(id, raw_val, &result)
                    .map_err(ReadRecordError::Fatal)?
            } else if id.starts_with(REQUEST_PREFIX) {
                // Full request decode (only reached by explicit full-record reads / unit tests).
                let single = std::slice::from_ref(change);
                let ref_ids = collect_codec_refs(single);
                let mut ref_records = BTreeMap::new();
                for rid in ref_ids {
                    if rid != id
                        && let Some(v) =
                            self.get_record_for_codec_at_or_before_once(&rid, Some(seq))?
                    {
                        ref_records.insert(rid, v);
                    }
                }
                let decoded = response::decode_with_dir(
                    single,
                    &ref_records,
                    &self.path,
                    self.response_artifacts_dir_override.as_deref(),
                )
                .map_err(ReadRecordError::Fatal)?;
                decoded
                    .into_iter()
                    .next()
                    .map(|c| c["value"].clone())
                    .ok_or_else(|| ReadRecordError::Fatal(corrupt_session()))?
            } else {
                raw_val.clone()
            }
        } else {
            raw_val.clone()
        };

        // Logical-value SHA-256 check against index row. Because `read_raw_line_at` already
        // verified `line_digest` against `journal.jsonl` and hydration succeeded, a mismatch under
        // a warm index indicates derived index drift rather than log corruption.
        let Some(expected) = row.id_digest(id) else {
            return Err(if self.warm_prefix_installed {
                ReadRecordError::DigestDrift
            } else {
                ReadRecordError::Fatal(corrupt_session())
            });
        };
        let actual = if logical.is_null() {
            NULL_VALUE_DIGEST.to_owned()
        } else {
            journal_index::value_digest(&logical).map_err(ReadRecordError::Fatal)?
        };
        if actual != expected {
            return Err(if self.warm_prefix_installed {
                ReadRecordError::DigestDrift
            } else {
                ReadRecordError::Fatal(corrupt_session())
            });
        }
        Ok(Some(logical))
    }

    fn resolve_request_result_with_same_line(
        &self,
        same_line_changes: &[Value],
        request_ref: &str,
        at_seq: u64,
    ) -> Result<(Option<String>, Option<String>, Value)> {
        let req_key = format!("{REQUEST_PREFIX}{request_ref}");
        if let Some(same_req) = same_line_changes
            .iter()
            .find(|c| c["id"].as_str() == Some(req_key.as_str()))
            .map(|c| &c["value"])
            .filter(|v| v.is_object())
        {
            let result = response::decode_request_result_shallow(
                &req_key,
                same_req,
                &self.path,
                self.response_artifacts_dir_override.as_deref(),
            )?;
            let owner_cid = same_req
                .pointer("/owner/conversationId")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let owner_tid = same_req
                .pointer("/owner/turnId")
                .and_then(Value::as_str)
                .map(str::to_owned);
            return Ok((owner_cid, owner_tid, result));
        }
        self.read_request_result(request_ref, Some(at_seq))
    }

    /// Torn-tail repair on writable open: complete outer batch gets its newline repaired after
    /// verifying logical hydration; incomplete tail is truncated to `complete_offset`.
    fn repair_tail(&mut self, tail: &[u8], complete_offset: u64) -> Result<()> {
        let row_json = match std::str::from_utf8(tail)
            .map_err(|_| corrupt_session())
            .and_then(|text| decode(text, self.seq + 1))
        {
            Ok(row) => row,
            Err(_) => return self.truncate_tail(complete_offset),
        };
        let req_body_refs = row_json["changes"]
            .as_array()
            .map(|arr| extract_physical_request_result_body_refs(arr))
            .unwrap_or_default();
        let batch = self.decode_logical_batch_with_fallback(&row_json)?;
        self.write_line(b"\n")?;
        let mut line = tail.to_vec();
        line.push(b'\n');
        let index_row = self.build_row_from_logical(
            self.seq + 1,
            complete_offset,
            &line,
            &batch,
            &req_body_refs,
        )?;
        self.commit_row_in_memory(index_row, &batch);
        self.size = complete_offset + line.len() as u64;
        Ok(())
    }

    fn truncate_tail(&mut self, size: u64) -> Result<()> {
        let handle = OpenOptions::new()
            .write(true)
            .open(&self.path)
            .map_err(|_| storage_failed())?;
        handle.set_len(size).map_err(|_| storage_failed())?;
        handle.sync_all().map_err(|_| storage_failed())?;
        self.size = size;
        Ok(())
    }

    fn settle_derived(&mut self, verdict: Option<&SourceVerdict>) {
        if let Some(SourceVerdict::Accept(accepted)) = verdict {
            self.derived.published = true;
            self.derived.frontier_seq = accepted.frontier_seq;
            self.derived.frontier_offset = accepted.frontier_offset;
            self.derived.last_generation = Some(accepted.manifest.index.generation.clone());
        }
        let (frontier_offset, frontier_seq) = if self.derived.published {
            (self.derived.frontier_offset, self.derived.frontier_seq)
        } else {
            (0, 0)
        };
        self.derived.pending_bytes = self.size.saturating_sub(frontier_offset);
        self.derived.pending_batches = self.seq.saturating_sub(frontier_seq);
    }

    pub(super) fn advance_publication(&mut self, bytes: u64) {
        self.size += bytes;
        self.derived.pending_bytes += bytes;
        self.derived.pending_batches += 1;
        if !self.derived.force
            && self.derived.pending_bytes < journal_index::PUBLISH_PENDING_BYTES
            && self.derived.pending_batches < journal_index::PUBLISH_PENDING_BATCHES
        {
            return;
        }
        self.publish_derived();
    }

    fn is_current_schema_indexable(&self) -> bool {
        self.working_set
            .get(SESSION_META_KEY)
            .and_then(|m| m["schemaVersion"].as_u64())
            == Some(SESSION_SCHEMA_VERSION)
    }

    pub(super) fn publish_derived(&mut self) {
        if self.read_only || self.faulted || self.handle.is_none() || self.rows.is_empty() {
            return;
        }
        if !self.is_current_schema_indexable() {
            self.derived.force = false;
            return;
        }
        if !self.derived.force && self.derived.pending_batches == 0 && self.derived.published {
            return;
        }
        self.derived.force = false;
        let _ = self.publish_derived_inner();
    }

    fn publish_derived_inner(&mut self) -> Result<()> {
        self.seam("journal-fsynced");
        let ws = self.current_generation_working_set();
        let bytes = journal_index::serialize_generation(&self.rows, &ws);
        let stat = observe_path_metadata(&self.path);
        let summary = self.compute_summary();
        let manifest = journal_index::build_manifest(
            &self.path,
            &self.rows,
            &bytes,
            &stat,
            self.session_id_override.as_deref(),
            summary,
        )
        .map_err(|_| storage_failed())?;
        let index_dir =
            journal_index::index_directory_for_with(&self.path, self.index_dir_override.as_deref());
        journal_index::write_generation_file(&index_dir, &manifest.index.generation, &bytes)
            .map_err(|_| storage_failed())?;
        self.seam("generation-written");
        journal_index::publish_manifest_file(&index_dir, &manifest)
            .map_err(|_| storage_failed())?;
        self.seam("manifest-renamed");
        let prev_gen = self.derived.last_generation.clone();
        journal_index::cleanup_generations(
            &index_dir,
            &manifest.index.generation,
            prev_gen.as_deref(),
        );
        self.derived.published = true;
        self.derived.frontier_seq = manifest.frontier.seq;
        self.derived.frontier_offset = manifest.frontier.offset;
        self.derived.last_generation = Some(manifest.index.generation);
        self.derived.pending_bytes = 0;
        self.derived.pending_batches = 0;
        Ok(())
    }

    fn seam(&self, point: &str) {
        let _ = point;
        #[cfg(test)]
        if std::env::var("SOLARIS_PUBLISH_SEAM").ok().as_deref() == Some(point) {
            unsafe {
                kill(getpid(), 9);
            }
        }
    }
}

fn check_cancelled(flag: Option<&AtomicBool>) -> bool {
    flag.is_some_and(|f| f.load(Ordering::SeqCst))
}

#[cfg(test)]
unsafe extern "C" {
    fn getpid() -> i32;
    fn kill(pid: i32, sig: i32) -> i32;
}
