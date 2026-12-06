"""Append-only JSONL journal: O(working_set) lazy prefix open, SecondaryMetaIndex, and fsynced batches.

The JSONL file is the sole authority; v6 sessions with a verified ``index/`` sidecar hydrate ONLY
the bounded working set and lazily ``pread`` historical records through a persistent read-only fd
with line-level SHA-256 verification and shallow ``responseRef`` hydration (zero ``request.messages``
cascade). Missing or invalid sidecars fall back cleanly to bounded streaming replay.
"""

from collections.abc import Iterable, Iterator
import hashlib
import json
import os
from pathlib import Path
import threading
from typing import Any

from ..errors import ServiceError
from ..records import timeline
from ..records.binding import BINDING_KEY
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    SESSION_SCHEMA_VERSION,
    SUBTREE_CLOSE_PREFIX,
    SUBTREE_REPARENT_PREFIX,
    message_key,
    parse_message_key,
    parse_pending_directive_key,
    parse_turn_key,
)
from ..records.delegation import DELEGATION_PREFIX, OPEN_DELEGATION_STATUSES
from ..records.interaction import INTERACTION_PREFIX
from ..records.summary import (
    ATTEMPT_PREFIX,
    CALL_PREFIX,
    REQUEST_PREFIX,
    compute_summary_from_parts,
    extract_batch_meta,
    extract_physical_request_result_body_refs,
    is_timeline_key,
)
from . import journal_index, response
from .journal_codec import (
    MAX_RECORD_BYTES,
    _ABSENT,
    _DigestDrift,
    _LazyRecords,
    _collect_codec_refs,
    _corrupt,
    _decode,
    _isolate,
    _published_values,
    _valid_change,
)
from .journal_meta import SecondaryMetaIndex

_STREAM_CHUNK_BYTES = 65536
_MAX_PARSED_PREFIX_ROWS = 64


class JournalOpenCancelled(Exception):
    """Internal signal raised when a worker thread observes ``cancel_event`` during open."""


class Journal:
    """Append-only session log with O(working_set) warm prefix open and unified ``SecondaryMetaIndex``."""

    def __init__(
        self,
        path: str | Path,
        *,
        session_id: str | None = None,
        response_artifacts_dir: str | Path | None = None,
        index_dir: str | Path | None = None,
        read_only: bool = False,
        initial_data: bytes | None = None,
        pinned_fd: int | None = None,
        snapshot_limit_offset: int | None = None,
        cancel_event: threading.Event | None = None,
    ) -> None:
        self.path = Path(path)
        self._session_id = session_id
        self._response_artifacts_dir = (
            Path(response_artifacts_dir) if response_artifacts_dir is not None else None
        )
        self._index_dir = Path(index_dir) if index_dir is not None else None
        self._read_only = bool(read_only)
        self.seq = 0
        self.fast: dict[str, Any] | None = None
        self._secondary = SecondaryMetaIndex()
        self.records: _LazyRecords = _LazyRecords(self)
        self._versions: dict[str, list[tuple[int, object]]] = {}
        self._batches: list[Any] = []
        self._rows: list[dict[str, Any]] = []
        self._traced: dict[str, Any] | None = None
        self._handle = None
        self._read_fd: int | None = None
        self._fd_lock = threading.Lock()
        self._snapshot_limit_offset: int | None = snapshot_limit_offset
        self._shallow_request_results: dict[str, dict[str, Any]] = {}
        self._shallow_announced_pools: dict[str, dict[str, Any] | None] = {}
        self._prefix_pread_count = 0
        self._faulted = False
        self._size = 0
        self._open_window = False
        self._in_materialization = False
        self._derived: dict[str, Any] = {
            "published": None,
            "pending_rows": [],
            "pending_bytes": 0,
            "pending_batches": 0,
            "force_publish": False,
        }
        self._suppress_derived_publish = False
        try:
            if not self._read_only:
                try:
                    self.path.parent.mkdir(parents=True, exist_ok=True)
                except OSError:
                    raise ServiceError("storage-failed", 503) from None
            self._load(
                initial_data=initial_data,
                pinned_fd=pinned_fd,
                cancel_event=cancel_event,
            )
        except BaseException:
            self._close_handles_quietly()
            raise

    def _close_handles_quietly(self) -> None:
        handle, self._handle = self._handle, None
        if handle is not None:
            try:
                handle.close()
            except OSError:
                pass
        rfd, self._read_fd = self._read_fd, None
        if rfd is not None:
            try:
                os.close(rfd)
            except OSError:
                pass

    @staticmethod
    def _check_cancel(cancel_event: threading.Event | None) -> None:
        if cancel_event is not None and cancel_event.is_set():
            raise JournalOpenCancelled()

    def _load(
        self,
        *,
        initial_data: bytes | None = None,
        pinned_fd: int | None = None,
        cancel_event: threading.Event | None = None,
    ) -> None:
        """Open pinned read-only fd, verify warm v6 index if present, and stream ONLY tail or dense lines."""
        self._check_cancel(cancel_event)

        if initial_data is not None:
            complete = initial_data.rfind(b"\n") + 1
            if self._read_only:
                self._size = complete
                self._replay_bytes(initial_data[:complete], start_offset=0)
                return
            torn = complete != len(initial_data)
            self._open_writer()
            self._read_fd = self._open_read_fd()
            self._replay_bytes(initial_data[:complete], start_offset=0)
            if torn:
                self._repair_tail(initial_data[complete:], complete)
            self._settle_derived(None)
            return

        if pinned_fd is not None:
            self._read_fd = pinned_fd
        elif self._read_only:
            try:
                self._read_fd = journal_index.open_readonly_shared(self.path)
            except FileNotFoundError:
                self._size = 0
                return
            except OSError:
                raise ServiceError("storage-failed", 503) from None
        else:
            self._open_writer()
            self._read_fd = self._open_read_fd()

        try:
            raw_size = os.fstat(self._read_fd).st_size
        except OSError:
            raise ServiceError("storage-failed", 503) from None

        if self._snapshot_limit_offset is not None:
            complete = min(raw_size, self._snapshot_limit_offset)
            self._snapshot_limit_offset = complete
            torn = False
        else:
            complete = journal_index.find_last_newline_offset(
                self._read_fd, raw_size, lock=self._fd_lock
            )
            torn = complete != raw_size
            if self._read_only:
                self._snapshot_limit_offset = complete

        self._size = complete
        self._check_cancel(cancel_event)

        if complete == 0:
            if not self._read_only and torn:
                tail_bytes = journal_index.read_region_fd(
                    self._read_fd, 0, raw_size, lock=self._fd_lock
                )
                if tail_bytes is None:
                    raise ServiceError("storage-failed", 503)
                self._repair_tail(tail_bytes, 0)
            self._settle_derived(None)
            return

        accepted: dict[str, Any] | None = None
        if self._fast_path_eligible_fd(complete):
            self._check_cancel(cancel_event)
            verdict = self._observe_index_fd(complete=complete, raw_size=raw_size, torn=torn)
            if verdict is not None and verdict["kind"] == "accept":
                if self._install_fast_path(verdict):
                    accepted = verdict

        if accepted is not None:
            try:
                self._replay_stream_fd(
                    accepted["frontierOffset"],
                    complete,
                    cancel_event=cancel_event,
                    propagate_drift=True,
                )
            except _DigestDrift:
                self._fallback_to_dense(end_offset=complete, cancel_event=cancel_event)
        else:
            self._replay_stream_fd(0, complete, cancel_event=cancel_event)

        if not self._read_only and torn:
            tail_bytes = journal_index.read_region_fd(
                self._read_fd, complete, raw_size, lock=self._fd_lock
            )
            if tail_bytes is None:
                raise ServiceError("storage-failed", 503)
            self._repair_tail(tail_bytes, complete, cancel_event=cancel_event)

        if not self._read_only:
            self._settle_derived(accepted if self.fast is not None else None)

    def _open_read_fd(self) -> int:
        try:
            return journal_index.open_readonly_shared(self.path)
        except OSError:
            raise ServiceError("storage-failed", 503) from None

    def _observe_index_fd(
        self,
        *,
        complete: int,
        raw_size: int,
        torn: bool,
    ) -> dict[str, Any] | None:
        """One bounded index verification using the pinned read-only fd. Sidecar trouble never fails open."""
        try:
            obs = journal_index.observe_source(
                self.path,
                fd=self._read_fd,
                limit_offset=complete,
                fd_lock=self._fd_lock,
            )
            obs_stat = dict(obs["stat"])
            obs_stat["size"] = complete
            obs_stat["rawSize"] = raw_size
            return journal_index.classify_source(
                self.path,
                obs_stat,
                verify_index=True,
                stat_signals=(not self._read_only and not torn),
                index_dir=self._index_dir,
                session_id=self._session_id,
                fd=self._read_fd,
                limit_offset=complete,
                fd_lock=self._fd_lock,
                retry_on_generation_missing=(1 if self._read_only else 0),
            )
        except Exception:
            return None

    def _fast_path_eligible_fd(self, complete: int) -> bool:
        """Enable warm prefix fast path for v6 unified sessions (``session:meta.schemaVersion == 6``)."""
        if self._read_fd is None or complete <= 0:
            return False
        first = journal_index.read_first_line_fd(self._read_fd, complete, lock=self._fd_lock)
        if not first:
            return False
        try:
            row = json.loads(first.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return False
        if not isinstance(row, dict) or not isinstance(row.get("changes"), list):
            return False
        for change in row["changes"]:
            if not isinstance(change, dict) or change.get("id") != SESSION_META_KEY:
                continue
            value = change.get("value")
            if isinstance(value, dict) and type(value.get("schemaVersion")) is int:
                return value["schemaVersion"] == SESSION_SCHEMA_VERSION
        return False

    def _install_fast_path(self, accepted: dict[str, Any]) -> bool:
        frontier_seq = accepted["frontierSeq"]
        rows = [row for row in accepted.get("rows", []) if row["seq"] <= frontier_seq]
        secondary = SecondaryMetaIndex()
        for row in rows:
            ok = secondary.apply_row(
                row["seq"],
                journal_index.row_id_pairs(row),
                row["meta"],
                verify_timeline_digests=True,
            )
            if not ok:
                return False

        self._secondary = secondary
        self.seq = frontier_seq
        if not self._read_only:
            self._rows = list(rows)
        self.fast = {
            "frontier_seq": frontier_seq,
            "frontier_offset": accepted["frontierOffset"],
            "rows": rows,
            "key_order": secondary.key_order,
            "keyset": secondary.keyset,
            "version_seqs": secondary.version_seqs,
            "latest": secondary.latest_seq,
            "lines": {},
            "parsed_rows": {},
            "record_values": {},
        }
        self._open_window = False
        return True

    def _replay_bytes(self, data: bytes, *, start_offset: int) -> None:
        """Dense-decode complete newline-terminated lines from an in-memory byte slice."""
        if not data:
            return
        pos = 0
        total = len(data)
        while pos < total:
            nl = data.find(b"\n", pos)
            if nl < 0:
                break
            raw_line = data[pos : nl + 1]
            self._replay_one_raw_line(raw_line, line_offset=start_offset + pos)
            pos = nl + 1

    def _replay_stream_fd(
        self,
        start_offset: int,
        end_offset: int,
        *,
        cancel_event: threading.Event | None = None,
        propagate_drift: bool = False,
    ) -> None:
        """Stream complete lines from ``[start_offset, end_offset)`` in bounded 64 KiB chunks."""
        if end_offset <= start_offset or self._read_fd is None:
            return
        pos = start_offset
        line_offset = start_offset
        buf = bytearray()
        lines_since_check = 0
        while pos < end_offset:
            self._check_cancel(cancel_event)
            chunk_end = min(end_offset, pos + _STREAM_CHUNK_BYTES)
            chunk = journal_index.read_region_fd(
                self._read_fd,
                pos,
                chunk_end,
                limit_offset=end_offset,
                lock=self._fd_lock,
            )
            if chunk is None:
                raise ServiceError("storage-failed", 503)
            buf.extend(chunk)
            pos = chunk_end
            cursor = 0
            while True:
                nl = buf.find(b"\n", cursor)
                if nl < 0:
                    break
                raw_line = bytes(buf[cursor : nl + 1])
                self._replay_one_raw_line(
                    raw_line,
                    line_offset=line_offset,
                    propagate_drift=propagate_drift,
                )
                line_offset += len(raw_line)
                cursor = nl + 1
                lines_since_check += 1
                if lines_since_check >= 32:
                    self._check_cancel(cancel_event)
                    lines_since_check = 0
            if cursor > 0:
                del buf[:cursor]
        if buf:
            raise _corrupt()

    def _replay_one_raw_line(
        self,
        raw_line: bytes,
        *,
        line_offset: int,
        propagate_drift: bool = False,
    ) -> None:
        try:
            text = raw_line[:-1].decode("utf-8")
        except UnicodeDecodeError:
            raise _corrupt() from None
        row = _decode(text, self.seq + 1)
        rb_refs = extract_physical_request_result_body_refs(row["changes"])
        changes = self._hydrate_changes(row["changes"], propagate_drift=propagate_drift)
        self._publish(
            row["seq"],
            changes,
            line_offset=line_offset,
            raw_line=raw_line,
            request_result_body_refs=rb_refs,
        )

    def _hydrate_changes(
        self,
        changes: list[dict[str, Any]],
        *,
        propagate_drift: bool = False,
    ) -> list[dict[str, Any]]:
        if self.fast is None:
            candidate = self.records
        elif propagate_drift:
            candidate = self._candidate_for(changes, self.seq + 1)
        else:
            candidate = self._after_drift(lambda: self._candidate_for(changes, self.seq + 1))
        return response.decode(
            changes,
            candidate,
            self.path,
            artifacts_dir=self._response_artifacts_dir,
        )

    def _build_row_entry(
        self,
        seq: int,
        offset: int,
        raw_line: bytes,
        logical_changes: list[dict[str, Any]],
        *,
        request_result_body_refs: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        id_pairs = [
            [ch["id"], journal_index.value_digest_of(ch["value"])]
            for ch in logical_changes
        ]
        meta = extract_batch_meta(
            logical_changes,
            request_result_body_refs=request_result_body_refs,
        )
        return {
            "seq": seq,
            "offset": offset,
            "length": len(raw_line),
            "digest": hashlib.sha256(raw_line).hexdigest(),
            "ids": id_pairs,
            "meta": meta,
        }

    def _publish(
        self,
        seq: int,
        changes: list[dict[str, Any]],
        *,
        line_offset: int | None = None,
        raw_line: bytes | None = None,
        request_result_body_refs: dict[str, str] | None = None,
    ) -> None:
        versions = _published_values(changes)
        logical_changes = [
            {"id": identifier, "value": value}
            for identifier, value in versions
        ]
        id_pairs = [
            [ch["id"], journal_index.value_digest_of(ch["value"])]
            for ch in logical_changes
        ]
        meta = extract_batch_meta(
            logical_changes,
            request_result_body_refs=request_result_body_refs,
        )
        self._secondary.apply_row(seq, id_pairs, meta)
        for change in changes:
            self.records[change["id"]] = change["value"]
            if change["id"].startswith(REQUEST_PREFIX) and isinstance(change["value"], dict):
                rref = change["id"][len(REQUEST_PREFIX):]
                self._shallow_request_results.pop(rref, None)
                self._shallow_announced_pools.pop(rref, None)
        self._remember_versions(seq, versions)
        self.seq = seq
        if not self._read_only and line_offset is not None and raw_line is not None:
            row_entry = {
                "seq": seq,
                "offset": line_offset,
                "length": len(raw_line),
                "digest": hashlib.sha256(raw_line).hexdigest(),
                "ids": id_pairs,
                "meta": meta,
            }
            self._rows.append(row_entry)

    def _remember_versions(
        self,
        seq: int,
        versions: tuple[tuple[str, object], ...],
    ) -> None:
        batch = []
        for identifier, value in versions:
            self._versions.setdefault(identifier, []).append((seq, value))
            batch.append({"id": identifier, "value": value})
        index = seq - 1
        if index == len(self._batches):
            self._batches.append(batch)
        else:
            while len(self._batches) < index:
                self._batches.append(None)
            if index == len(self._batches):
                self._batches.append(batch)
            else:
                self._batches[index] = batch

    def _truncate(self, size: int) -> None:
        try:
            with self.path.open("r+b") as handle:
                handle.truncate(size)
                handle.flush()
                os.fsync(handle.fileno())
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        self._size = size
        self.request_forced_publication()

    def _repair_tail(
        self,
        tail: bytes,
        size: int,
        *,
        cancel_event: threading.Event | None = None,
    ) -> None:
        try:
            text = tail.decode("utf-8")
            row = _decode(text, self.seq + 1)
        except (UnicodeDecodeError, ServiceError):
            self._truncate(size)
            return
        rb_refs = extract_physical_request_result_body_refs(row["changes"])
        try:
            changes = self._hydrate_changes(row["changes"], propagate_drift=True)
        except _DigestDrift:
            self._fallback_to_dense(end_offset=size, cancel_event=cancel_event)
            changes = self._hydrate_changes(row["changes"])
        terminated = tail + b"\n"
        try:
            self._handle.write("\n")
            self._handle.flush()
            os.fsync(self._handle.fileno())
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        self._publish(
            row["seq"],
            changes,
            line_offset=size,
            raw_line=terminated,
            request_result_body_refs=rb_refs,
        )
        self._size = size + len(terminated)

    def _open_writer(self):
        try:
            handle = self.path.open("a", encoding="utf-8", newline="\n")
            os.set_inheritable(handle.fileno(), False)
            self._size = os.fstat(handle.fileno()).st_size
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        self._handle = handle
        return handle

    def _settle_derived(self, verdict: dict[str, Any] | None) -> None:
        if verdict is not None and verdict["kind"] == "accept":
            self._derived["published"] = {
                "manifest": verdict["manifest"],
                "frontier_seq": verdict["frontierSeq"],
                "frontier_offset": verdict["frontierOffset"],
            }
        published = self._derived["published"]
        frontier_offset = 0 if published is None else published["frontier_offset"]
        frontier_seq = 0 if published is None else published["frontier_seq"]
        self._derived["pending_bytes"] = max(0, self._size - frontier_offset)
        self._derived["pending_batches"] = max(0, self.seq - frontier_seq)

    def append(self, changes: list[dict[str, Any]]) -> int:
        """Validate one batch and append it as a single fsynced JSONL line."""
        if self._handle is None:
            raise ServiceError("session-closed", 503)
        if self._faulted:
            raise ServiceError("storage-failed", 503)
        if not self._in_materialization:
            self._open_window = False
        if not isinstance(changes, list) or not changes:
            raise ServiceError("invalid-change")
        for change in changes:
            _valid_change(change)
        ids = [change["id"] for change in changes]
        if len(set(ids)) != len(ids):
            raise ServiceError("invalid-change")
        seq = self.seq + 1
        line = {"version": 1, "seq": seq, "changes": changes}
        try:
            logical_text = json.dumps(
                line, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            )
            logical_text.encode("utf-8")
            isolated_changes = json.loads(logical_text)["changes"]
            indexed_values = _published_values(isolated_changes)
        except (TypeError, ValueError, UnicodeError):
            raise ServiceError("invalid-json") from None
        if self.fast is None:
            candidate = self.records
        else:
            candidate = self._after_drift(
                lambda: self._candidate_for(isolated_changes, seq)
            )
        physical_changes = response.encode(
            isolated_changes,
            candidate,
            self.path,
            artifacts_dir=self._response_artifacts_dir,
        )
        rb_refs = extract_physical_request_result_body_refs(physical_changes)
        text = (
            json.dumps(
                {"version": 1, "seq": seq, "changes": physical_changes},
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
            )
            + "\n"
        )
        payload = text.encode("utf-8")
        if len(payload) > MAX_RECORD_BYTES:
            raise ServiceError("record-too-large", 413)
        offset = self._size
        try:
            self._handle.write(text)
            self._handle.flush()
            os.fsync(self._handle.fileno())
        except OSError:
            self._faulted = True
            raise ServiceError("storage-failed", 503) from None

        logical_changes = [
            {"id": identifier, "value": value}
            for identifier, value in indexed_values
        ]
        id_pairs = [
            [ch["id"], journal_index.value_digest_of(ch["value"])]
            for ch in logical_changes
        ]
        meta = extract_batch_meta(
            logical_changes,
            request_result_body_refs=rb_refs,
        )
        self._secondary.apply_row(seq, id_pairs, meta)
        self._remember_versions(seq, indexed_values)
        for change in changes:
            self.records[change["id"]] = change["value"]
            if change["id"].startswith(REQUEST_PREFIX):
                rref = change["id"][len(REQUEST_PREFIX):]
                self._shallow_request_results.pop(rref, None)
                self._shallow_announced_pools.pop(rref, None)
        self.seq = seq
        self._rows.append({
            "seq": seq,
            "offset": offset,
            "length": len(payload),
            "digest": hashlib.sha256(payload).hexdigest(),
            "ids": id_pairs,
            "meta": meta,
        })
        self._advance_derived(len(payload), 1)
        return seq

    def request_forced_publication(self) -> None:
        """Arm the next commit to publish regardless of size/batch thresholds."""
        if not self._suppress_derived_publish:
            self._derived["force_publish"] = True

    def suppress_derived_publication(self) -> None:
        """Skip derived index publication on close/commit (used when deleting an open session)."""
        self._suppress_derived_publish = True
        self._derived["force_publish"] = False
        self._derived["pending_batches"] = 0
        self._derived["pending_bytes"] = 0

    def _advance_derived(self, byte_count: int, batches: int) -> None:
        self._size += byte_count
        self._derived["pending_bytes"] += byte_count
        self._derived["pending_batches"] += batches
        forced = self._derived["force_publish"]
        if (
            not forced
            and self._derived["pending_bytes"] < journal_index.PUBLISH_PENDING_BYTES
            and self._derived["pending_batches"] < journal_index.PUBLISH_PENDING_BATCHES
        ):
            return
        try:
            self._publish_derived()
        except Exception:
            pass

    def _is_publishable_journal(self) -> bool:
        meta = self.records.get(SESSION_META_KEY)
        if isinstance(meta, dict):
            ver = meta.get("schemaVersion")
            if type(ver) is not int or ver != SESSION_SCHEMA_VERSION:
                return False
        return True

    def compute_active_summary(self) -> dict[str, Any]:
        """Compute deterministic active-branch session summary from working set + SecondaryMetaIndex (0 history pread)."""
        meta = self.records.get(SESSION_META_KEY)
        binding = self.records.get(BINDING_KEY)
        conversations: dict[str, dict[str, Any]] = {}
        for key in self._secondary.active_conversation_keys:
            val = self.records.get(key)
            if isinstance(val, dict) and isinstance(val.get("conversationId"), str):
                conversations[val["conversationId"]] = val
        current = self._secondary.timeline_latest.get(timeline.CURRENT_KEY)
        active_branch = None
        if isinstance(current, dict) and isinstance(current.get("branchId"), str):
            active_branch = self._secondary.timeline_latest.get(
                timeline.BRANCH_PREFIX + current["branchId"]
            )
        return compute_summary_from_parts(
            meta=meta if isinstance(meta, dict) else None,
            binding=binding if isinstance(binding, dict) else None,
            conversations=conversations,
            active_messages_by_conv=self._secondary.active_conv_messages,
            active_turns_by_conv=self._secondary.active_turns,
            active_branch=active_branch if isinstance(active_branch, dict) else None,
            rewinds=self._secondary.rewinds,
        )

    def _publish_derived(self) -> None:
        """Publish v6 derived index after the canonical line is durable. Faulted/read-only writers do not."""
        if self._read_only or self._faulted or self._handle is None or self._suppress_derived_publish:
            return
        if self.seq <= 0 or len(self._rows) != self.seq:
            return
        if not self._derived["force_publish"] and self._derived["pending_batches"] == 0:
            return
        if not self._is_publishable_journal():
            self._derived["force_publish"] = False
            return
        self._derived["force_publish"] = False
        publication = self._build_publication()
        self._write_generation_artifact(publication)
        self._publish_manifest(publication)

    def _build_publication(self) -> dict[str, Any]:
        obs = journal_index.observe_source(
            self.path,
            fd=self._read_fd,
            fd_lock=self._fd_lock,
        )
        stat = obs["stat"]
        summary = self.compute_active_summary()
        generation_bytes = journal_index.serialize_rows(self._rows)
        manifest = journal_index.build_manifest(
            journal_path=self.path,
            rows=self._rows,
            generation_bytes=generation_bytes,
            stat=stat,
            summary=summary,
            session_id=self._session_id,
        )
        return {"manifest": manifest, "generation_bytes": generation_bytes}

    def _write_generation_artifact(self, publication: dict[str, Any]) -> None:
        journal_index.write_generation_file(
            journal_index.index_directory_for(self.path, self._index_dir),
            publication["manifest"]["index"]["generation"],
            publication["generation_bytes"],
        )

    def _publish_manifest(self, publication: dict[str, Any]) -> None:
        index_dir = journal_index.index_directory_for(self.path, self._index_dir)
        prev_published = self._derived["published"]
        prev_gen = (
            prev_published["manifest"]["index"]["generation"]
            if isinstance(prev_published, dict) and isinstance(prev_published.get("manifest"), dict)
            else None
        )
        journal_index.publish_manifest_file(index_dir, publication["manifest"])
        journal_index.cleanup_generations(
            index_dir,
            publication["manifest"]["index"]["generation"],
            previous=prev_gen,
        )
        manifest = publication["manifest"]
        self._derived["published"] = {
            "manifest": manifest,
            "frontier_seq": manifest["frontier"]["seq"],
            "frontier_offset": manifest["frontier"]["offset"],
        }
        self._derived["pending_rows"] = []
        self._derived["pending_bytes"] = 0
        self._derived["pending_batches"] = 0

    # ==================== Shallow Hydration & Prefix Materialization ====================

    def read_request_result(self, request_ref: str) -> dict[str, Any]:
        """Shallow O(1) read of ``request:<request_ref>`` result (<=1 line + <=1 artifact, NEVER request.messages).

        Uses global latest non-null seq (unfiltered by ``branch_seqs``) because ``request:*``
        commits are immutable UUID-keyed accounting batches.
        """
        cached = self._shallow_request_results.get(request_ref)
        if cached is not None:
            return cached
        key = f"{REQUEST_PREFIX}{request_ref}"
        stored = self._versions.get(key)
        if stored:
            for _seq, val in reversed(stored):
                if isinstance(val, dict) and isinstance(val.get("result"), dict):
                    info = {"owner": val.get("owner"), "result": val["result"]}
                    self._shallow_request_results[request_ref] = info
                    return info
        req_seq = self._secondary.latest_non_null_seq.get(key)
        if req_seq is None:
            raise _corrupt()
        if self.fast is not None and 1 <= req_seq <= self.fast["frontier_seq"]:
            parsed = self._read_verified_prefix_row(req_seq)
            raw_change = next((ch for ch in parsed["changes"] if ch["id"] == key), None)
            if raw_change is None or not isinstance(raw_change.get("value"), dict):
                raise _corrupt()
            info = response.decode_request_result_shallow(
                key,
                raw_change["value"],
                self.path,
                artifacts_dir=self._response_artifacts_dir,
            )
            self._shallow_request_results[request_ref] = info
            return info
        raise _corrupt()

    def read_request_announced_tool_pool(self, request_ref: str) -> dict[str, Any] | None:
        """Shallow O(1) read of ``request:<request_ref>.announcedToolPool`` (<=1 line, 0 artifacts, 0 messages)."""
        if request_ref in self._shallow_announced_pools:
            val = self._shallow_announced_pools[request_ref]
            return _isolate(val) if val is not None else None
        key = f"{REQUEST_PREFIX}{request_ref}"
        stored = self._versions.get(key)
        if stored:
            for _seq, val in reversed(stored):
                if isinstance(val, dict) and isinstance(val.get("announcedToolPool"), dict):
                    pool = val["announcedToolPool"]
                    self._shallow_announced_pools[request_ref] = pool
                    return _isolate(pool)
        req_seq = self._secondary.latest_non_null_seq.get(key)
        if req_seq is None:
            return None
        if self.fast is not None and 1 <= req_seq <= self.fast["frontier_seq"]:
            parsed = self._read_verified_prefix_row(req_seq)
            raw_change = next((ch for ch in parsed["changes"] if ch["id"] == key), None)
            if raw_change is None or not isinstance(raw_change.get("value"), dict):
                raise _corrupt()
            raw_pool = raw_change["value"].get("announcedToolPool")
            pool = raw_pool if isinstance(raw_pool, dict) else None
            self._shallow_announced_pools[request_ref] = pool
            return _isolate(pool) if pool is not None else None
        return None

    def _candidate_for(self, changes: list[dict[str, Any]], before_seq: int) -> dict[str, Any]:
        fast = self.fast
        if fast is None:
            return self.records
        ids = _collect_codec_refs(changes)
        candidate: dict[str, Any] = {}
        for identifier in ids:
            if identifier.startswith(REQUEST_PREFIX):
                req_ref = identifier[len(REQUEST_PREFIX):]
                req_entry = self._secondary.requests_latest.get(req_ref)
                if (
                    req_entry is not None
                    and req_entry[0] <= fast["frontier_seq"]
                    and req_entry[0] < before_seq
                    and req_entry[1].get("hasResult") is True
                ):
                    req_seq = req_entry[0]
                    versions = self._secondary.version_seqs.get(identifier)
                    latest_before = None
                    if versions:
                        for s in reversed(versions):
                            if s < before_seq:
                                latest_before = s
                                break
                    if latest_before == req_seq:
                        req_info = self.read_request_result(req_ref)
                        candidate[identifier] = {
                            "requestRef": req_ref,
                            "owner": req_info["owner"],
                            "result": req_info["result"],
                        }
                        continue
            value = self._value_of_as_of(identifier, before_seq)
            if value is not _ABSENT:
                candidate[identifier] = value
        return candidate

    def _value_of_as_of(self, identifier: str, before_seq: int):
        stored = self._versions.get(identifier)
        if stored:
            for seq, value in reversed(stored):
                if seq < before_seq:
                    return value
        fast = self.fast
        if fast is not None:
            versions = fast["version_seqs"].get(identifier)
            if versions:
                for seq in reversed(versions):
                    if seq < before_seq and seq <= fast["frontier_seq"]:
                        return self._materialize_record(identifier, seq)
        return _ABSENT

    def _materialize_record(self, identifier: str, seq: int):
        fast = self.fast
        if fast is None:
            return _ABSENT
        cache_key = (identifier, seq)
        cached = fast["record_values"].get(cache_key, _ABSENT)
        if cached is not _ABSENT:
            return cached
        previous = self._in_materialization
        self._in_materialization = True
        try:
            return self._materialize_record_uncached(identifier, seq)
        finally:
            self._in_materialization = previous

    def _materialize_record_uncached(self, identifier: str, seq: int):
        fast = self.fast
        if fast is None:
            return _ABSENT
        row = fast["rows"][seq - 1] if 0 <= seq - 1 < len(fast["rows"]) else None
        if row is None or row["seq"] != seq:
            raise _corrupt()
        parsed = self._read_verified_prefix_row(seq)
        by_id = {change["id"]: change for change in parsed["changes"]}
        raw_change = by_id.get(identifier)
        if raw_change is None:
            raise _corrupt()
        raw_val = raw_change["value"]

        if raw_val is None or not isinstance(raw_val, dict):
            if journal_index.value_digest_of(raw_val) != journal_index.row_id_digest(row, identifier):
                raise _DigestDrift("published value digest mismatch")
            fast["record_values"][(identifier, seq)] = raw_val
            return raw_val

        # Fast shallow hydration strictly for message / attempt / turn records with responseRef
        # (ZERO request.messages cascade, aligned with cold response.decode boundaries).
        is_msg = parse_message_key(identifier) is not None
        is_att = identifier.startswith(ATTEMPT_PREFIX)
        is_turn = parse_turn_key(identifier) is not None
        if (is_msg or is_att or is_turn) and "responseRef" in raw_val:
            ref = raw_val.get("responseRef")
            if isinstance(ref, str) and ref:
                same_batch_req = by_id.get(f"{REQUEST_PREFIX}{ref}")
                if same_batch_req is not None and isinstance(same_batch_req.get("value"), dict):
                    req_info = response.decode_request_result_shallow(
                        f"{REQUEST_PREFIX}{ref}",
                        same_batch_req["value"],
                        self.path,
                        artifacts_dir=self._response_artifacts_dir,
                    )
                    self._shallow_request_results[ref] = req_info
                else:
                    req_info = self.read_request_result(ref)
                hydrated: dict[str, Any] | None = None
                if is_msg:
                    hydrated = response.hydrate_message_shallow(identifier, raw_val, req_info)
                elif is_att:
                    hydrated = response.hydrate_attempt_shallow(identifier, raw_val, req_info)
                else:
                    hydrated = response.hydrate_turn_shallow(identifier, raw_val, req_info)
                if hydrated is not None:
                    if journal_index.value_digest_of(hydrated) != journal_index.row_id_digest(row, identifier):
                        raise _DigestDrift("published value digest mismatch")
                    fast["record_values"][(identifier, seq)] = hydrated
                    return hydrated

        # Records without cross-references need zero codec closure expansion.
        if not identifier.startswith(REQUEST_PREFIX):
            if journal_index.value_digest_of(raw_val) != journal_index.row_id_digest(row, identifier):
                raise _DigestDrift("published value digest mismatch")
            fast["record_values"][(identifier, seq)] = raw_val
            return raw_val

        # Full request:<ref> record hydration (only when caller explicitly reads full request object).
        closure = {identifier}
        grew = True
        while grew:
            grew = False
            for change in parsed["changes"]:
                if change["id"] not in closure:
                    continue
                for ref_key in _collect_codec_refs([change]):
                    if ref_key in by_id and ref_key not in closure:
                        closure.add(ref_key)
                        grew = True
        subset = [change for change in parsed["changes"] if change["id"] in closure]
        logical = response.decode(
            subset,
            self._candidate_for(subset, seq),
            self.path,
            artifacts_dir=self._response_artifacts_dir,
        )
        for hydrated_ch in logical:
            if journal_index.value_digest_of(hydrated_ch["value"]) != journal_index.row_id_digest(
                row, hydrated_ch["id"]
            ):
                raise _DigestDrift("published value digest mismatch")
            fast["record_values"][(hydrated_ch["id"], seq)] = hydrated_ch["value"]
        value = fast["record_values"].get((identifier, seq), _ABSENT)
        if value is _ABSENT:
            raise _corrupt()
        return value

    def _materialize_line(self, seq: int) -> None:
        fast = self.fast
        if fast is None or seq in fast["lines"]:
            return
        previous = self._in_materialization
        self._in_materialization = True
        try:
            self._materialize_line_uncached(seq)
        finally:
            self._in_materialization = previous

    def _materialize_line_uncached(self, seq: int) -> None:
        fast = self.fast
        if fast is None or seq in fast["lines"]:
            return
        row = fast["rows"][seq - 1] if 0 <= seq - 1 < len(fast["rows"]) else None
        if row is None or row["seq"] != seq:
            raise _corrupt()
        parsed = self._read_verified_prefix_row(seq)
        logical = response.decode(
            parsed["changes"],
            self._candidate_for(parsed["changes"], seq),
            self.path,
            artifacts_dir=self._response_artifacts_dir,
        )
        stored = []
        for change in logical:
            if journal_index.value_digest_of(change["value"]) != journal_index.row_id_digest(
                row, change["id"]
            ):
                raise _DigestDrift("published value digest mismatch")
            stored.append({"id": change["id"], "value": _isolate(change["value"])})
            fast["record_values"][(change["id"], seq)] = change["value"]
        while len(self._batches) < seq:
            self._batches.append(None)
        self._batches[seq - 1] = stored
        fast["lines"][seq] = stored

    def _record_value(self, identifier: str):
        live = self.records.peek(identifier)
        if live is not _ABSENT:
            return live
        fast = self.fast
        if fast is None:
            return _ABSENT
        seq = fast["latest"].get(identifier)
        if seq is None:
            return _ABSENT
        value = self._materialize_record(identifier, seq)
        if value is _ABSENT:
            return _ABSENT
        self.records[identifier] = value
        return value

    def _journal_entries(self):
        fast = self.fast
        if fast is None:
            yield from dict.items(self.records)
            return
        for identifier in fast["key_order"]:
            value = self._record_value(identifier)
            yield identifier, None if value is _ABSENT else value

    def _read_verified_prefix_row(self, seq: int) -> dict[str, Any]:
        fast = self.fast
        row = None if fast is None or not 0 <= seq - 1 < len(fast["rows"]) else fast["rows"][seq - 1]
        if fast is None or row is None or row["seq"] != seq:
            raise _corrupt()
        parsed_cache: dict[int, dict[str, Any]] = fast["parsed_rows"]
        cached = parsed_cache.get(seq)
        if cached is not None:
            return cached
        if self._read_fd is None:
            raise ServiceError("session-closed", 503)
        self._prefix_pread_count += 1
        data = journal_index.read_region_fd(
            self._read_fd,
            row["offset"],
            row["offset"] + row["length"],
            limit_offset=self._snapshot_limit_offset,
            lock=self._fd_lock,
        )
        if data is None or hashlib.sha256(data).hexdigest() != row["digest"]:
            raise _corrupt()
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            raise _corrupt() from None
        parsed = _decode(text, seq)
        if len(parsed_cache) >= _MAX_PARSED_PREFIX_ROWS:
            oldest_key = next(iter(parsed_cache))
            parsed_cache.pop(oldest_key, None)
        parsed_cache[seq] = parsed
        return parsed

    def _batch_at(self, seq: int):
        if 1 <= seq <= len(self._batches) and self._batches[seq - 1] is not None:
            return self._batches[seq - 1]
        if self.fast is not None and 1 <= seq <= self.fast["frontier_seq"]:
            self._materialize_line(seq)
            return self._batches[seq - 1]
        raise _corrupt()

    def _fallback_to_dense(
        self,
        *,
        end_offset: int | None = None,
        cancel_event: threading.Event | None = None,
    ) -> None:
        """Fall back to dense streaming replay via the pinned fd (respecting ``snapshot_limit_offset``)."""
        if self.fast is None:
            return
        self.fast = None
        self._batches.clear()
        self._versions.clear()
        self._rows.clear()
        self._secondary.clear()
        self._shallow_request_results.clear()
        self._shallow_announced_pools.clear()
        self.seq = 0
        self.records.clear_backing()
        if self._read_fd is None:
            raise ServiceError("session-closed", 503)
        end = (
            end_offset
            if end_offset is not None
            else (
                self._snapshot_limit_offset
                if self._snapshot_limit_offset is not None
                else self._size
            )
        )
        self._replay_stream_fd(0, end, cancel_event=cancel_event)
        if not self._read_only:
            self._derived["published"] = None
            self._derived["pending_batches"] = self.seq
            self._derived["pending_bytes"] = end
            if not self._suppress_derived_publish:
                self._derived["force_publish"] = True
        else:
            published = self._derived["published"]
            frontier_seq = 0 if published is None else published["frontier_seq"]
            self._derived["pending_batches"] = max(0, self.seq - frontier_seq)

    def _after_drift(self, read):
        try:
            return read()
        except _DigestDrift:
            self._fallback_to_dense()
            return read()

    # ==================== SecondaryMetaIndex & Branch-Aware Indexed Accessors ====================

    @property
    def secondary_meta(self) -> SecondaryMetaIndex:
        return self._secondary

    def iter_keys_with_prefix(self, prefix: str) -> Iterator[str]:
        return self.records.iter_keys_with_prefix(prefix)

    def all_known_keys(self) -> set[str]:
        return set(self._secondary.keyset) | set(dict.keys(self.records))

    def iter_timeline_items(self) -> Iterator[tuple[str, dict[str, Any]]]:
        """Yield active timeline records directly from ``SecondaryMetaIndex`` (0 pread on warm index)."""
        yield from self._secondary.timeline_latest.items()

    def iter_attempt_metas(self) -> Iterator[dict[str, Any]]:
        """Yield latest attempt metadata across all physical branches (0 pread)."""
        yield from self._secondary.attempts_latest.values()

    def iter_pending_interaction_keys(self, conversation_id: str | None = None) -> list[str]:
        keys: list[str] = []
        for ikey in self._secondary.active_pending_interactions:
            entry = self._secondary.active_interactions.get(ikey)
            if entry is None:
                continue
            if conversation_id is not None and entry[1].get("conversationId") != conversation_id:
                continue
            keys.append(ikey)
        return keys

    def iter_queued_pending_directive_keys(self, conversation_id: str | None = None) -> list[str]:
        keys: list[str] = []
        for pkey in self._secondary.active_queued_directives:
            if conversation_id is not None:
                parsed = parse_pending_directive_key(pkey)
                if parsed is None or parsed[0] != conversation_id:
                    continue
            keys.append(pkey)
        return keys

    def active_running_turn_id(self, cid: str) -> str | None:
        running = self._secondary.active_running_turns.get(cid)
        if not running:
            return None
        tmap = self._secondary.active_turns.get(cid) or {}
        best: tuple[str, str] | None = None
        best_tid: str | None = None
        for tid in running:
            entry = tmap.get(tid)
            if entry is None:
                continue
            sort_key = (str(entry[1].get("createdAt") or ""), tid)
            if best is None or sort_key >= best:
                best = sort_key
                best_tid = tid
        return best_tid

    def latest_turn_id(self, cid: str, *, status: str | None = None) -> str | None:
        tmap = self._secondary.active_turns.get(cid)
        if not tmap:
            return None
        best: tuple[str, str] | None = None
        best_tid: str | None = None
        for tid, (_seq, t_meta) in tmap.items():
            if status is not None and t_meta.get("status") != status:
                continue
            sort_key = (str(t_meta.get("createdAt") or ""), tid)
            if best is None or sort_key >= best:
                best = sort_key
                best_tid = tid
        return best_tid

    def get_conversation_message_slots(
        self,
        cid: str,
        branch_seqs: set[int] | None,
    ) -> list[tuple[int, int]]:
        return self._secondary.get_conversation_message_slots(cid, branch_seqs)

    def get_conversation_message_metas(
        self,
        cid: str,
        branch_seqs: set[int] | None,
    ) -> list[dict[str, Any]]:
        return self._secondary.get_conversation_message_metas(cid, branch_seqs)

    def get_last_conversation_message(self, cid: str) -> dict[str, Any] | None:
        slots = self._secondary.get_conversation_message_slots(cid, None)
        if not slots:
            return None
        idx, seq = slots[-1]
        val = self.read_record_at_seq(message_key(cid, idx), seq)
        return val if isinstance(val, dict) else None

    def read_record_at_seq(self, identifier: str, seq: int) -> Any:
        """Read logical value of ``identifier`` at exact commit ``seq`` (warm or cold)."""
        def _read():
            stored = self._versions.get(identifier)
            if stored:
                for s, val in reversed(stored):
                    if s == seq:
                        return val
                    if s < seq:
                        break
            if self.fast is not None and 1 <= seq <= self.fast["frontier_seq"]:
                return self._materialize_record(identifier, seq)
            return _ABSENT

        val = self._after_drift(_read)
        if val is _ABSENT:
            return None
        return _isolate(val)

    def read_record_in_branch(self, identifier: str, branch_seqs: set[int] | None) -> Any:
        """Read latest logical value of ``identifier`` visible in ``branch_seqs`` (or active branch)."""
        if branch_seqs is None:
            return self.records.get(identifier)
        seq = self._secondary.latest_seq_in(identifier, branch_seqs)
        if seq is None or not self._secondary.is_non_null_at(identifier, seq):
            return None
        return self.read_record_at_seq(identifier, seq)

    def resolve_branch_seqs(
        self,
        branch_id: str | None,
    ) -> tuple[str | None, set[int] | None, dict[str, Any]]:
        """Resolve ``branch_id`` to ``(resolved_branch_id, branch_seqs_or_None_for_active, timeline_idx)``.

        Raises ``404 branch-not-found`` for an unknown branchId.
        """
        idx = timeline.checked_timeline(self.records)
        current = idx.get("current")
        if branch_id is None:
            return (current["branchId"] if current is not None else None, None, idx)
        vis = timeline.visible(idx, branch_id=branch_id)
        if vis is None:
            raise ServiceError("branch-not-found", 404, {"branchId": branch_id})
        if current is not None and branch_id == current["branchId"]:
            return (branch_id, None, idx)
        seqs = {idx["nodes"][nid]["seq"] for nid in vis["nodes"]}
        return (branch_id, seqs, idx)

    def point_ready_fast(self, *, pending_changes: list[dict[str, Any]] | None = None) -> bool:
        """Evaluate ``point_ready`` in O(working_set + len(pending_changes)) with ZERO historical preads."""
        overlay: dict[str, Any] = {}
        if pending_changes:
            for ch in pending_changes:
                if isinstance(ch, dict) and isinstance(ch.get("id"), str):
                    overlay[ch["id"]] = ch.get("value")

        sec = self._secondary

        # 1. Active conversations
        conv_keys = set(sec.active_conversation_keys)
        for k in overlay:
            if k.startswith(CONVERSATION_PREFIX):
                conv_keys.add(k)
        conv_ids: list[str] = []
        for k in conv_keys:
            val = overlay[k] if k in overlay else self.records.get(k)
            if not isinstance(val, dict):
                continue
            if val.get("lifecycle") == "active":
                return False
            if val.get("stagedEvents"):
                return False
            cid = val.get("conversationId")
            if isinstance(cid, str):
                conv_ids.append(cid)

        # 2. Running turns
        for cid, running_tids in sec.active_running_turns.items():
            for tid in running_tids:
                tkey = f"conv:{cid}:turn:{tid}"
                if tkey in overlay:
                    oval = overlay[tkey]
                    if isinstance(oval, dict) and oval.get("status") == "running":
                        return False
                else:
                    return False
        for k, oval in overlay.items():
            if ":turn:" in k and parse_turn_key(k) is not None:
                if isinstance(oval, dict) and oval.get("status") == "running":
                    return False

        # 3. Running calls
        for cref in sec.active_running_calls:
            ckey = f"{CALL_PREFIX}{cref}"
            if ckey in overlay:
                oval = overlay[ckey]
                if isinstance(oval, dict) and oval.get("status") == "running":
                    return False
            else:
                return False
        for k, oval in overlay.items():
            if k.startswith(CALL_PREFIX):
                if isinstance(oval, dict) and oval.get("status") == "running":
                    return False

        # 4. Pending interactions
        for ikey in sec.active_pending_interactions:
            if ikey in overlay:
                oval = overlay[ikey]
                if isinstance(oval, dict) and oval.get("status") == "pending":
                    return False
            else:
                return False
        for k, oval in overlay.items():
            if k.startswith(INTERACTION_PREFIX):
                if isinstance(oval, dict) and oval.get("status") == "pending":
                    return False

        # 5. Queued pending directives
        for pkey in sec.active_queued_directives:
            if pkey in overlay:
                oval = overlay[pkey]
                if isinstance(oval, dict) and oval.get("status") == "queued":
                    return False
            else:
                return False
        for k, oval in overlay.items():
            if ":pending-directive:" in k and parse_pending_directive_key(k) is not None:
                if isinstance(oval, dict) and oval.get("status") == "queued":
                    return False

        # 5b. Open delegations (queued / running)
        for dkey in sec.active_open_delegations:
            if dkey in overlay:
                oval = overlay[dkey]
                if isinstance(oval, dict) and oval.get("status") in OPEN_DELEGATION_STATUSES:
                    return False
            else:
                return False
        for k, oval in overlay.items():
            if k.startswith(DELEGATION_PREFIX):
                if isinstance(oval, dict) and oval.get("status") in OPEN_DELEGATION_STATUSES:
                    return False

        # 5c. Open durable subtree-close intents (mid-close crash barrier)
        for sckey in sec.active_subtree_close_keys:
            if sckey in overlay:
                oval = overlay[sckey]
                if isinstance(oval, dict) and oval.get("status") == "closing":
                    return False
            else:
                val = self.records.get(sckey)
                if isinstance(val, dict) and val.get("status") == "closing":
                    return False
        for k, oval in overlay.items():
            if k.startswith(SUBTREE_CLOSE_PREFIX):
                if isinstance(oval, dict) and oval.get("status") == "closing":
                    return False

        # 5d. Open durable subtree-reparent intents (mid-reparent crash barrier)
        for srkey in sec.active_subtree_reparent_keys:
            if srkey in overlay:
                oval = overlay[srkey]
                if isinstance(oval, dict) and oval.get("status") == "reparenting":
                    return False
            else:
                val = self.records.get(srkey)
                if isinstance(val, dict) and val.get("status") == "reparenting":
                    return False
        for k, oval in overlay.items():
            if k.startswith(SUBTREE_REPARENT_PREFIX):
                if isinstance(oval, dict) and oval.get("status") == "reparenting":
                    return False

        # 6. Unpaired assistant toolCalls per conversation (0 historical preads!)
        overlay_msgs_by_cid: dict[str, dict[int, Any]] = {}
        for k, oval in overlay.items():
            if k.startswith("conv:") and ":msg:" in k:
                parsed = parse_message_key(k)
                if parsed is not None:
                    overlay_msgs_by_cid.setdefault(parsed[0], {})[parsed[1]] = oval

        for cid in conv_ids:
            ov_map = overlay_msgs_by_cid.get(cid)
            if not ov_map:
                unpaired, _ = sec.find_unpaired_tool_refs(cid)
                if unpaired:
                    return False
                continue

            conv_map = sec.active_conv_messages.get(cid) or {}
            all_indices = sorted(set(conv_map.keys()) | set(ov_map.keys()))
            open_refs: set[str] = set()
            for idx in all_indices:
                if idx in ov_map:
                    m = ov_map[idx]
                    if not isinstance(m, dict):
                        continue
                    role = m.get("role")
                    if role == "assistant":
                        for tc in m.get("toolCalls") or ():
                            if isinstance(tc, dict):
                                ref = tc.get("callRef") or tc.get("id")
                                if ref:
                                    open_refs.add(ref)
                    elif role == "tool":
                        ref = m.get("callRef") or m.get("callId")
                        if ref:
                            open_refs.discard(ref)
                else:
                    m_meta = conv_map[idx][1]
                    role = m_meta.get("role")
                    if role == "assistant":
                        for ref in m_meta.get("assistantToolCallRefs") or ():
                            open_refs.add(ref)
                    elif role == "tool":
                        ref = m_meta.get("callRef") or m_meta.get("callId")
                        if ref:
                            open_refs.discard(ref)
            if open_refs:
                return False
        return True

    # ==================== Versions, First Commit Seq, Trace & Snapshot ====================

    def versions(
        self,
        identifier: str,
        *,
        until_seq: int | None = None,
    ) -> list[tuple[int, object]]:
        """Return independent committed values for one id in sequence order."""
        if not self._in_materialization:
            self._open_window = False
        if self.fast is None:
            return self._versions_dense(identifier, until_seq)
        return self._after_drift(lambda: self._versions_fast(identifier, until_seq))

    def _versions_dense(self, identifier: str, until_seq) -> list[tuple[int, object]]:
        traced = self._traced
        if traced is not None:
            traced["versions"].append(identifier)
            traced["ids"] += 1
        stored = self._versions.get(identifier)
        if not stored:
            return []
        upper = self.seq if until_seq is None else until_seq
        result = []
        for seq, value in stored:
            if traced is not None:
                traced["slots"] += 1
            if not seq <= upper:
                break
            if traced is not None:
                traced["clones"] += 1
            result.append((seq, _isolate(value)))
        return result

    def _versions_fast(self, identifier: str, until_seq) -> list[tuple[int, object]]:
        traced = self._traced
        if traced is not None:
            traced["versions"].append(identifier)
            traced["ids"] += 1
        upper = self.seq if until_seq is None else until_seq
        result = []
        frontier_seq = self.fast["frontier_seq"] if self.fast is not None else 0
        prefix = self.fast["version_seqs"].get(identifier) if self.fast is not None else None
        if prefix:
            for seq in prefix:
                if seq > frontier_seq:
                    break
                if not seq <= upper:
                    break
                if traced is not None:
                    traced["slots"] += 1
                val = self._materialize_record(identifier, seq)
                if traced is not None:
                    traced["clones"] += 1
                result.append((seq, _isolate(val)))
        stored = self._versions.get(identifier)
        if not stored:
            return result
        for seq, value in stored:
            if traced is not None:
                traced["slots"] += 1
            if not seq <= upper:
                break
            if traced is not None:
                traced["clones"] += 1
            result.append((seq, _isolate(value)))
        return result

    def first_commit_seq(
        self,
        identifier: str,
        *,
        until_seq: int | None = None,
    ) -> int | None:
        if not self._in_materialization:
            self._open_window = False
        traced = self._traced
        if traced is not None:
            traced["births"].append(identifier)
            traced["ids"] += 1
        versions = self._secondary.version_seqs.get(identifier)
        first = versions[0] if versions else None
        if first is None:
            stored = self._versions.get(identifier)
            first = None if not stored else stored[0][0]
        if first is None:
            return None
        if traced is not None:
            traced["slots"] += 1
        upper = self.seq if until_seq is None else until_seq
        if not first <= upper:
            return None
        return first

    def trace_reads(self) -> None:
        self._traced = {
            "births": [], "versions": [], "ids": 0, "slots": 0, "clones": 0
        }

    def take_traced_reads(self) -> dict[str, Any]:
        traced = self._traced
        if traced is None:
            return {
                "births": [], "versions": [], "ids": 0, "slots": 0, "clones": 0
            }
        snapshot = {
            "births": list(traced["births"]),
            "versions": list(traced["versions"]),
            "ids": traced["ids"],
            "slots": traced["slots"],
            "clones": traced["clones"],
        }
        traced["births"].clear()
        traced["versions"].clear()
        traced["ids"] = 0
        traced["slots"] = 0
        traced["clones"] = 0
        return snapshot

    def stop_trace(self) -> None:
        self._traced = None

    def snapshot(
        self,
        *,
        seqs: Iterable[int] | None = None,
        until_seq: int | None = None,
    ) -> dict[str, object]:
        """Return the last value per id within a fixed committed sequence set."""
        if not self._in_materialization:
            self._open_window = False
        if self.fast is None:
            return self._snapshot_dense(seqs=seqs, until_seq=until_seq)
        return self._after_drift(lambda: self._snapshot_fast(seqs=seqs, until_seq=until_seq))

    def _snapshot_dense(self, *, seqs, until_seq) -> dict[str, object]:
        upper = self.seq if until_seq is None else until_seq
        selected = None if seqs is None else set(seqs)
        if selected == set():
            return {}
        traced = self._traced
        if selected is None and type(upper) is int and upper >= self.seq:
            result = {}
            for identifier, versions in self._versions.items():
                if traced is not None:
                    traced["slots"] += 1
                    traced["clones"] += 1
                result[identifier] = _isolate(versions[-1][1])
            return result
        result = {}
        for identifier, versions in self._versions.items():
            for seq, value in reversed(versions):
                if traced is not None:
                    traced["slots"] += 1
                if seq > upper or (selected is not None and seq not in selected):
                    continue
                if traced is not None:
                    traced["clones"] += 1
                result[identifier] = _isolate(value)
                break
        return result

    def _snapshot_fast(self, *, seqs, until_seq) -> dict[str, object]:
        upper = self.seq if until_seq is None else until_seq
        selected = None if seqs is None else set(seqs)
        if selected == set():
            return {}
        traced = self._traced
        result: dict[str, object] = {}
        for identifier in self._secondary.key_order:
            versions = self._secondary.version_seqs.get(identifier)
            if not versions:
                continue
            target_seq: int | None = None
            for seq in reversed(versions):
                if seq > upper or (selected is not None and seq not in selected):
                    continue
                target_seq = seq
                break
            if target_seq is None:
                continue
            val = self.read_record_at_seq(identifier, target_seq)
            if traced is not None:
                traced["clones"] += 1
            result[identifier] = val
        return result

    @property
    def closed(self) -> bool:
        """Whether the journal's append/read handles are closed."""
        if self._read_only:
            return self._read_fd is None
        return self._handle is None

    def close(self) -> None:
        """Close the journal handles. In writable mode, publishes any unpublished v6 tail once."""
        handle = self._handle
        rfd = self._read_fd
        if handle is None and rfd is None:
            return
        close_err: OSError | None = None
        if handle is not None:
            try:
                self._publish_derived()
            except Exception:
                pass
            self._handle = None
            try:
                handle.close()
            except OSError as exc:
                close_err = exc
        if rfd is not None:
            self._read_fd = None
            try:
                os.close(rfd)
            except OSError as exc:
                if close_err is None:
                    close_err = exc
        if close_err is not None:
            raise ServiceError("storage-failed", 503) from None
