//! Journal cold replay, torn-tail repair, lazy fast-prefix materialization, and derived index publication.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};

use serde_json::Value;

use crate::errors::{Error, Result};

use super::codec::{
    changes_of, closure_ids, collect_codec_refs, corrupt_session, decode, fast_eligible,
    physical_batch, read_exact_at, storage_failed,
};
use super::{FastPrefix, Journal};
use crate::storage::journal_index::{self, ClassifyOptions, IndexRow, SourceVerdict};
use crate::storage::response;

impl Journal {
    /// 索引源在这次 load 里只观察一次。loop/generation 且整份分类通过时，
    /// 已发布前缀不重放，只留下偏移表；未发布尾部和尾修仍走现有解码。
    pub(super) fn load(&mut self, initial_data: Option<Vec<u8>>) -> Result<()> {
        let data = match initial_data {
            Some(bytes) => bytes,
            None => match fs::read(&self.path) {
                Ok(data) => data,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
                Err(_) => return Err(storage_failed()),
            },
        };
        let complete = data
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |last| last + 1);
        if self.read_only {
            self.size = complete as u64;
            self.replay(&data[..complete])?;
            return Ok(());
        }
        self.size = data.len() as u64;
        let verdict = self.observe_index(&data);
        let installed = if let Some(SourceVerdict::Accept(accepted)) = verdict.as_ref() {
            self.try_fast(&data, accepted, complete)?
        } else {
            false
        };
        if !installed {
            self.replay(&data[..complete])?;
        }
        let writer = self.open_writer()?;
        self.handle = Some(writer);
        if let Ok(metadata) = fs::metadata(&self.path) {
            self.size = metadata.len();
        }
        let tail = &data[complete..];
        if !tail.is_empty() {
            self.repair_tail(tail, complete as u64)?;
        }
        self.settle_derived(verdict.as_ref());
        Ok(())
    }

    /// 从完整行重建 records;seq 必须从 1 连续。
    fn replay(&mut self, data: &[u8]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let text = std::str::from_utf8(data).map_err(|_| corrupt_session())?;
        for line in text[..text.len() - 1].split('\n') {
            let row = decode(line, self.seq + 1)?;
            let batch = self.logical_batch(&row)?;
            self.publish(batch);
        }
        Ok(())
    }

    /// 尾修:内容完整的一批只补换行并保留,残缺写入才截断。
    ///
    /// 尾字节按下一批的完整判据解析(`json` 解析加 `version`/`seq`/`changes`
    /// 形状校验):成立说明写入已经完成、只差终止符,于是补上新行并保留该批;
    /// 否则是撕裂写入,按最后一个完整行截断。
    fn repair_tail(&mut self, tail: &[u8], size: u64) -> Result<()> {
        let row = match std::str::from_utf8(tail)
            .map_err(|_| corrupt_session())
            .and_then(|text| decode(text, self.seq + 1))
        {
            Ok(row) => row,
            Err(_) => return self.truncate_tail(size),
        };
        // A complete outer batch must hydrate before even its newline is repaired.
        self.prepare_changes(changes_of(&row))?;
        let batch = self.logical_batch(&row)?;
        self.write_line(b"\n")?;
        let mut line = tail.to_vec();
        line.push(b'\n');
        self.publish(batch.clone());
        self.record_pending(size, &line, &batch);
        self.size = size + line.len() as u64;
        Ok(())
    }

    fn logical_batch(&self, row: &Value) -> Result<Vec<(String, Value)>> {
        let changes = row["changes"].as_array().ok_or_else(corrupt_session)?;
        let logical = response::decode_with_dir(
            changes,
            self.records(),
            &self.path,
            self.response_artifacts_dir_override.as_deref(),
            |seqs, upper| self.snapshot_from(seqs, upper),
        )?;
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

    /// 尾修:按最后一个完整行截断并落盘。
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


    fn observe_index(&mut self, data: &[u8]) -> Option<SourceVerdict> {
        self.index_observations += 1;
        let (stat, _) = journal_index::observe_source(&self.path, Some(data));
        Some(journal_index::classify_source(
            &self.path,
            &stat,
            ClassifyOptions {
                verify_index: true,
                stat_signals: true,
                logged_channel: None,
                from: Some(data),
                index_dir: self.index_dir_override.as_deref(),
                session_id: self.session_id_override.as_deref(),
            },
        ))
    }

    fn settle_derived(&mut self, verdict: Option<&SourceVerdict>) {
        if let Some(SourceVerdict::Accept(accepted)) = verdict {
            self.derived.published = true;
            self.derived.frontier_seq = accepted.frontier_seq;
            self.derived.frontier_offset = accepted.frontier_offset;
        }
        let (frontier_offset, frontier_seq) = if self.derived.published {
            (self.derived.frontier_offset, self.derived.frontier_seq)
        } else {
            (0, 0)
        };
        self.derived.pending_bytes = self.size.saturating_sub(frontier_offset);
        self.derived.pending_batches = self.seq.saturating_sub(frontier_seq);
    }

    fn try_fast(
        &mut self,
        data: &[u8],
        accepted: &journal_index::AcceptedSource,
        complete: usize,
    ) -> Result<bool> {
        if !fast_eligible(data) {
            return Ok(false);
        }
        match self.install_fast(data, accepted, complete) {
            Ok(()) => Ok(true),
            Err(error) if error.code == "digest-drift" => {
                self.reset_projection();
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    fn install_fast(
        &mut self,
        data: &[u8],
        accepted: &journal_index::AcceptedSource,
        complete: usize,
    ) -> Result<()> {
        let rows: Vec<IndexRow> = accepted
            .rows
            .clone()
            .unwrap_or_default()
            .into_iter()
            .filter(|row| row.seq <= accepted.frontier_seq)
            .collect();
        if rows.len() as u64 != accepted.frontier_seq {
            return Err(corrupt_session());
        }
        for row in &rows {
            let start = row.offset as usize;
            let end = start + row.length as usize;
            let line = data.get(start..end).ok_or_else(corrupt_session)?;
            if line.last() != Some(&b'\n') || journal_index::sha256_hex(line) != row.digest {
                return Err(corrupt_session());
            }
            let text =
                std::str::from_utf8(&line[..line.len() - 1]).map_err(|_| corrupt_session())?;
            let parsed = decode(text, row.seq)?;
            let batch = physical_batch(&parsed)?;
            self.publish(batch);
        }
        self.fast = Some(FastPrefix {
            rows,
            frontier_seq: accepted.frontier_seq,
            frontier_offset: accepted.frontier_offset,
            logical: Cell::new(false),
        });
        if complete > accepted.frontier_offset as usize {
            let tail = data
                .get(accepted.frontier_offset as usize..complete)
                .ok_or_else(corrupt_session)?;
            self.replay_region(tail)?;
        }
        // 只解码 workflow 检查点闭包(最新缓存点名的正文)。records() 会把
        // 整份前缀换成逻辑值,打开时就把已闭合历史正文读进来。
        if self.records_raw().contains_key("workflow") && !self.logical_ids.contains("workflow") {
            self.logicalize("workflow", &mut Vec::new())?;
        }
        Ok(())
    }

    fn replay_region(&mut self, data: &[u8]) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let text = std::str::from_utf8(data).map_err(|_| corrupt_session())?;
        if !text.ends_with('\n') {
            return Err(corrupt_session());
        }
        for line in text[..text.len() - 1].split('\n') {
            let row = decode(line, self.seq + 1)?;
            self.prepare_changes(changes_of(&row))?;
            let batch = self.logical_batch(&row)?;
            self.publish(batch);
        }
        Ok(())
    }

    fn reset_projection(&mut self) {
        *self.records_mut() = BTreeMap::new();
        self.order.clear();
        *self.batches_mut() = Vec::new();
        self.versions_by_id.clear();
        self.seq = 0;
        self.fast = None;
        self.logical_ids.clear();
    }

    /// `&self` 读路径上的整份回退。Journal 不是 `Sync`，这次重建期间没有别的借用。
    #[allow(invalid_reference_casting)]
    pub(super) fn fallback_dense_shared(&self) -> Result<()> {
        let data = fs::read(&self.path).map_err(|_| storage_failed())?;
        let complete = data
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |last| last + 1);
        let journal = unsafe { &mut *(self as *const Journal as *mut Journal) };
        journal.reset_projection();
        journal.replay(&data[..complete])
    }

    pub(super) fn prepare_changes(&mut self, changes: &[Value]) -> Result<()> {
        if self.fast.is_none() {
            return Ok(());
        }
        let (refs, timeline) = collect_codec_refs(changes);
        let mut stack = Vec::new();
        for id in refs {
            self.logicalize(&id, &mut stack)?;
        }
        if timeline {
            let timeline_ids = self.timeline_ids();
            for id in timeline_ids {
                self.logicalize(&id, &mut stack)?;
            }
        }
        Ok(())
    }

    pub(super) fn logicalize(&mut self, id: &str, stack: &mut Vec<String>) -> Result<()> {
        if self.fast.as_ref().is_some_and(|fast| fast.logical.get())
            || self.logical_ids.contains(id)
        {
            return Ok(());
        }
        if stack.iter().any(|seen| seen == id) {
            return Ok(());
        }
        let frontier = self
            .fast
            .as_ref()
            .map(|fast| fast.frontier_seq)
            .unwrap_or(0);
        let Some(seq) = self.latest_prefix_seq(id, frontier) else {
            return Ok(());
        };
        stack.push(id.to_owned());
        let parsed = self.read_prefix_changes(seq)?;
        let closure = closure_ids(&parsed, id);
        let subset: Vec<Value> = parsed
            .iter()
            .filter(|change| closure.contains(change["id"].as_str().unwrap_or_default()))
            .cloned()
            .collect();
        let (refs, timeline) = collect_codec_refs(&subset);
        let cross: Vec<String> = refs
            .into_iter()
            .filter(|ref_id| !closure.contains(ref_id))
            .collect();
        for ref_id in cross {
            self.logicalize(&ref_id, stack)?;
        }
        if timeline {
            let timeline_ids = self.timeline_ids();
            for ref_id in timeline_ids {
                if !closure.contains(&ref_id) {
                    self.logicalize(&ref_id, stack)?;
                }
            }
        }
        stack.pop();
        let logical = self.decode_subset(&subset)?;
        self.apply_logical(seq, &logical)
    }

    fn latest_prefix_seq(&self, id: &str, frontier: u64) -> Option<u64> {
        self.versions_by_id
            .get(id)?
            .iter()
            .rev()
            .map(|slot| slot.seq)
            .find(|seq| *seq <= frontier)
    }

    fn read_prefix_changes(&self, seq: u64) -> Result<Vec<Value>> {
        let row = self
            .fast
            .as_ref()
            .and_then(|fast| fast.rows.get(seq as usize - 1))
            .filter(|row| row.seq == seq)
            .ok_or_else(corrupt_session)?;
        let file = File::open(&self.path).map_err(|_| corrupt_session())?;
        let mut buffer = vec![0; row.length as usize];
        let read = read_exact_at(&file, &mut buffer, row.offset).map_err(|_| corrupt_session())?;
        if read != buffer.len() || journal_index::sha256_hex(&buffer) != row.digest {
            return Err(corrupt_session());
        }
        let text =
            std::str::from_utf8(&buffer[..buffer.len() - 1]).map_err(|_| corrupt_session())?;
        let parsed = decode(text, seq)?;
        let changes = parsed["changes"].as_array().ok_or_else(corrupt_session)?;
        Ok(changes.clone())
    }

    fn decode_subset(&self, subset: &[Value]) -> Result<Vec<(String, Value)>> {
        self.in_materialization.set(true);
        let decoded = response::decode_with_dir(
            subset,
            self.records(),
            &self.path,
            self.response_artifacts_dir_override.as_deref(),
            |seqs, upper| self.snapshot_from(seqs, upper),
        );
        self.in_materialization.set(false);
        Ok(decoded?
            .into_iter()
            .map(|change| {
                (
                    change["id"].as_str().unwrap_or_default().to_owned(),
                    change["value"].clone(),
                )
            })
            .collect())
    }

    fn apply_logical(&mut self, seq: u64, logical: &[(String, Value)]) -> Result<()> {
        let row = self
            .fast
            .as_ref()
            .and_then(|fast| fast.rows.get(seq as usize - 1))
            .cloned()
            .ok_or_else(corrupt_session)?;
        for (id, value) in logical {
            let expected = row.ids.get(id).ok_or_else(corrupt_session)?;
            if &journal_index::value_digest(value)? != expected {
                return Err(Error::new("digest-drift", 503));
            }
        }
        {
            let batch = &mut self.batches_mut()[seq as usize - 1];
            for (id, value) in logical {
                if let Some(slot) = batch.iter_mut().find(|(existing, _)| existing == id) {
                    slot.1 = value.clone();
                }
            }
        }
        for (id, value) in logical {
            let latest = self
                .versions_by_id
                .get(id)
                .and_then(|slots| slots.last())
                .map(|slot| slot.seq);
            if latest == Some(seq) {
                self.records_mut().insert(id.clone(), value.clone());
                self.logical_ids.insert(id.clone());
            }
        }
        Ok(())
    }

    fn timeline_ids(&self) -> Vec<String> {
        self.order
            .iter()
            .filter(|id| {
                id.starts_with("node:")
                    || id.starts_with("branch:")
                    || id.starts_with("point:")
                    || *id == "current"
            })
            .cloned()
            .collect()
    }

    pub(super) fn rebuild_logical_prefix(&self, frontier: u64) -> Result<()> {
        let mut scratch = BTreeMap::new();
        for seq in 1..=frontier {
            let changes = self.read_prefix_changes(seq)?;
            let decoded = response::decode_with_dir(
                &changes,
                &scratch,
                &self.path,
                self.response_artifacts_dir_override.as_deref(),
                |seqs, upper| self.snapshot_from(seqs, upper),
            )?;
            let pairs: Vec<(String, Value)> = decoded
                .into_iter()
                .map(|change| {
                    (
                        change["id"].as_str().unwrap_or_default().to_owned(),
                        change["value"].clone(),
                    )
                })
                .collect();
            let row = self
                .fast
                .as_ref()
                .and_then(|fast| fast.rows.get(seq as usize - 1))
                .ok_or_else(corrupt_session)?;
            for (id, value) in &pairs {
                let expected = row.ids.get(id).ok_or_else(corrupt_session)?;
                if &journal_index::value_digest(value)? != expected {
                    return Err(Error::new("digest-drift", 503));
                }
            }
            // 先写入已解码前缀，后面的 snapshot 才能看见逻辑历史。
            unsafe {
                let batches = &mut *self.batches.get();
                batches[seq as usize - 1] = pairs.clone();
            }
            for (id, value) in pairs {
                scratch.insert(id, value);
            }
        }
        let tail: Vec<Vec<(String, Value)>> = self
            .batches()
            .iter()
            .skip(frontier as usize)
            .cloned()
            .collect();
        let records = unsafe { &mut *self.records.get() };
        records.clear();
        records.extend(scratch);
        for batch in tail {
            for (id, value) in batch {
                records.insert(id, value);
            }
        }
        Ok(())
    }

    pub(super) fn record_pending(&mut self, offset: u64, line: &[u8], batch: &[(String, Value)]) {
        let mut ids = BTreeMap::new();
        for (id, value) in batch {
            let Ok(digest) = journal_index::value_digest(value) else {
                return;
            };
            ids.insert(id.clone(), digest);
        }
        self.derived.pending_rows.push(IndexRow {
            seq: self.seq,
            offset,
            length: line.len() as u64,
            digest: journal_index::sha256_hex(line),
            ids,
        });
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

    pub(super) fn publish_derived(&mut self) {
        if self.read_only || self.faulted || self.handle.is_none() {
            return;
        }
        if !self.derived.force && self.derived.pending_batches == 0 {
            return;
        }
        self.derived.force = false;
        let _ = self.publish_derived_inner();
    }

    fn publish_derived_inner(&mut self) -> Result<()> {
        self.seam("journal-fsynced");
        let (rows, bytes) = self.build_publication()?;
        let (stat, _) = journal_index::observe_source(&self.path, None);
        let manifest = journal_index::build_manifest(
            &self.path,
            &rows,
            &bytes,
            &stat,
            self.session_id_override.as_deref(),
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
        journal_index::cleanup_generations(&index_dir, &manifest.index.generation);
        self.derived.published = true;
        self.derived.frontier_seq = manifest.frontier.seq;
        self.derived.frontier_offset = manifest.frontier.offset;
        self.derived.pending_rows.clear();
        self.derived.pending_bytes = 0;
        self.derived.pending_batches = 0;
        if let Some(fast) = self.fast.as_mut() {
            fast.rows = rows;
            fast.frontier_seq = manifest.frontier.seq;
            fast.frontier_offset = manifest.frontier.offset;
            fast.logical.set(true);
        }
        Ok(())
    }

    fn build_publication(&mut self) -> Result<(Vec<IndexRow>, Vec<u8>)> {
        let (stat, _) = journal_index::observe_source(&self.path, None);
        let logged = self
            .records()
            .get("session")
            .and_then(|record| record["channel"].as_str())
            .map(str::to_owned);
        let mut prefix = Vec::new();
        let mut start_seq = 0u64;
        let mut start_offset = 0u64;
        if self.derived.published {
            let verdict = journal_index::classify_source(
                &self.path,
                &stat,
                ClassifyOptions {
                    verify_index: true,
                    stat_signals: true,
                    logged_channel: logged.as_deref(),
                    from: None,
                    index_dir: self.index_dir_override.as_deref(),
                    session_id: self.session_id_override.as_deref(),
                },
            );
            if let SourceVerdict::Accept(accepted) = verdict {
                prefix = accepted
                    .rows
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|row| row.seq <= accepted.frontier_seq)
                    .collect();
                start_seq = accepted.frontier_seq;
                start_offset = accepted.frontier_offset;
            }
        }
        if start_seq == 0 && self.fast.as_ref().is_some_and(|fast| !fast.logical.get()) {
            self.ensure_logical()?;
        }
        let mut rows = prefix;
        rows.extend(self.scan_region(start_seq, start_offset)?);
        rows.extend(self.derived.pending_rows.iter().cloned());
        let bytes = journal_index::serialize_rows(&rows);
        Ok((rows, bytes))
    }

    fn scan_region(&self, start_seq: u64, start_offset: u64) -> Result<Vec<IndexRow>> {
        let end = self
            .derived
            .pending_rows
            .first()
            .map(|row| row.offset)
            .unwrap_or(self.size);
        if end <= start_offset {
            return Ok(Vec::new());
        }
        let file = File::open(&self.path).map_err(|_| storage_failed())?;
        let mut region = vec![0; (end - start_offset) as usize];
        let read = read_exact_at(&file, &mut region, start_offset).map_err(|_| storage_failed())?;
        if read != region.len() {
            return Err(storage_failed());
        }
        let mut rows = Vec::new();
        let mut line_start = 0usize;
        while line_start < region.len() {
            let Some(relative_end) = region[line_start..].iter().position(|byte| *byte == b'\n')
            else {
                break;
            };
            let line_end = line_start + relative_end + 1;
            let line = &region[line_start..line_end];
            let seq = start_seq + rows.len() as u64 + 1;
            let batch = self
                .batches()
                .get(seq as usize - 1)
                .ok_or_else(storage_failed)?;
            let mut ids = BTreeMap::new();
            for (id, value) in batch {
                ids.insert(id.clone(), journal_index::value_digest(value)?);
            }
            rows.push(IndexRow {
                seq,
                offset: start_offset + line_start as u64,
                length: line.len() as u64,
                digest: journal_index::sha256_hex(line),
                ids,
            });
            line_start = line_end;
        }
        Ok(rows)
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

#[cfg(test)]
unsafe extern "C" {
    fn getpid() -> i32;
    fn kill(pid: i32, sig: i32) -> i32;
}

