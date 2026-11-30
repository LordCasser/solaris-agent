"""Append-only JSONL journal: cold replay, tail repair, fsynced batches.

A loop or generation session with an accepted sidecar hydrates the published
prefix on demand. The JSONL file stays the authority; interactive and workflow
sessions, and every rejected sidecar, keep the dense replay.
"""

import copy
import hashlib
import json
import os
import re
import shutil
from collections.abc import Iterable
from pathlib import Path

from ..errors import ServiceError
from ..records import timeline
from . import journal_index, response

MAX_RECORD_BYTES = 1024 * 1024
_VALID_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]*$")
_ABSENT = object()
_DELETED_KEY = "deleted"


def _corrupt() -> ServiceError:
    return ServiceError("corrupt-session", 503)


class _DigestDrift(Exception):
    """The open-side codec derived a different logical value than the publisher."""


def _valid_change(change) -> None:
    if not isinstance(change, dict) or "value" not in change:
        raise ServiceError("invalid-change")
    identifier = change.get("id")
    if not isinstance(identifier, str) or identifier in (".", ".."):
        raise ServiceError("invalid-change")
    if _VALID_ID.fullmatch(identifier) is None:
        raise ServiceError("invalid-change")


def _isolate(value):
    """Return one caller-owned JSON value. Primitives share no mutable state."""
    if value is None or type(value) in (str, int, float, bool):
        return value
    return copy.deepcopy(value)


def _published_values(changes: list[dict]) -> tuple[tuple[str, object], ...]:
    """Copy logical values once, before a later encode can rewrite the batch."""
    return tuple((change["id"], _isolate(change["value"])) for change in changes)


def _decode(line: str, expected_seq: int) -> dict:
    """Parse one replayed line; any deviation from the batch shape is corruption."""
    try:
        row = json.loads(line)
    except ValueError:
        raise _corrupt() from None
    if not isinstance(row, dict) or type(row.get("version")) is not int or row["version"] != 1:
        raise _corrupt()
    if type(row.get("seq")) is not int or row["seq"] != expected_seq:
        raise _corrupt()
    if not isinstance(row.get("changes"), list):
        raise _corrupt()
    for change in row["changes"]:
        if not isinstance(change, dict) or not isinstance(change.get("id"), str) or "value" not in change:
            raise _corrupt()
    return row


def _nonempty(value) -> bool:
    return isinstance(value, str) and value != ""


def _collect_codec_refs(changes) -> tuple[set, bool]:
    """Record ids one batch's codec validation may look up, plus a timeline flag.

    Mirrors the lookups in ``response.decode`` / ``response.encode``. The
    workflow cache's continuation check walks the timeline, so its caller adds
    the complete timeline set.
    """
    ids = set()
    needs_timeline = False
    for change in changes:
        identifier, value = change["id"], change["value"]
        if not isinstance(value, dict):
            continue
        if identifier.startswith("request:"):
            messages = value.get("messages")
            if not isinstance(messages, list):
                continue
            owner = value.get("owner")
            owner_cid = owner.get("conversationId") if isinstance(owner, dict) else None
            source = value.get("historySource")
            located = None
            if (isinstance(source, dict) and _nonempty(source.get("conversationKey"))
                    and _nonempty(source.get("conversationId"))):
                located = (source["conversationKey"], source["conversationId"])
            for message in messages:
                if not isinstance(message, dict) or not _nonempty(message.get("responseRef")):
                    continue
                if _nonempty(owner_cid) and type(message.get("index")) is int:
                    ids.add(f"conv:{owner_cid}:msg:{message['index']}")
                elif located is not None and type(message.get("index")) is int:
                    key, cid = located
                    if key == "conversation":
                        ids.add(f"message:{message['index']}")
                    else:
                        ids.add(f"message:{cid}:{message['index']}")
                ids.add("request:" + message["responseRef"])
        elif identifier.startswith("attempt:") and "responseRef" in value:
            rest = identifier[len("attempt:"):]
            colon = rest.rfind(":")
            ids.add("request:" + (rest if colon < 0 else rest[:colon]))
        elif (identifier.startswith("message:") or ":msg:" in identifier) and _nonempty(value.get("responseRef")):
            ids.add("request:" + value["responseRef"])
        elif (identifier.startswith("turn:") or ":turn:" in identifier) and "responseRef" in value and _nonempty(value.get("responseRef")):
            ids.add("request:" + value["responseRef"])
        elif identifier == "workflow":
            requests = value.get("requests")
            if isinstance(requests, dict):
                for entry in requests.values():
                    if isinstance(entry, dict) and _nonempty(entry.get("responseRef")):
                        ids.add("request:" + entry["responseRef"])
                        needs_timeline = True
            if _nonempty(value.get("inputRef")):
                ids.add("input:" + value["inputRef"])
            ids.add("session")
    return ids, needs_timeline


class _LazyRecords(dict):
    """Hydrate-path record map. Keys and membership do not materialize.

    ``get`` resolves one id. During the restore window, iteration yields the
    parsed physical value of each id's latest line (no codec, no closed body).
    After that window, iteration resolves each id the way ``get`` does.
    A dict subclass is required: snapshot code checks ``isinstance(records, dict)``
    and ``dict(records)`` follows ``items``.
    """

    def __init__(self, journal):
        super().__init__()
        self._journal = journal

    def peek(self, key):
        if super().__contains__(key):
            return super().__getitem__(key)
        return _ABSENT

    def clear_backing(self) -> None:
        super().clear()

    def __contains__(self, key) -> bool:
        fast = self._journal.fast
        return super().__contains__(key) or (fast is not None and key in fast["keyset"])

    def __getitem__(self, key):
        if super().__contains__(key):
            return super().__getitem__(key)
        value = self.get(key, _ABSENT)
        if value is _ABSENT:
            raise KeyError(key)
        return value

    def get(self, key, default=None):
        if super().__contains__(key):
            return super().__getitem__(key)
        fast = self._journal.fast
        if fast is None or key not in fast["keyset"]:
            return default
        value = self._journal._after_drift(lambda: self._journal._record_value(key))
        return default if value is _ABSENT else value

    def __setitem__(self, key, value) -> None:
        fast = self._journal.fast
        if fast is not None and not super().__contains__(key) and key not in fast["keyset"]:
            fast["keyset"].add(key)
            fast["key_order"].append(key)
        super().__setitem__(key, value)

    def __len__(self) -> int:
        fast = self._journal.fast
        return super().__len__() if fast is None else len(fast["keyset"])

    def __iter__(self):
        fast = self._journal.fast
        if fast is None:
            return super().__iter__()
        return iter(fast["key_order"])

    def keys(self):
        fast = self._journal.fast
        if fast is None:
            return super().keys()
        return list(fast["key_order"])

    def items(self):
        if self._journal.fast is None:
            return super().items()
        return list(self._journal._journal_entries())

    def values(self):
        if self._journal.fast is None:
            return super().values()
        return [value for _, value in self.items()]

    def __eq__(self, other):
        # Dict equality reads the backing table and would miss unmaterialized
        # ids. Compare the logical keyspace, including during the restore window.
        if not isinstance(other, dict):
            return NotImplemented
        if self._journal.fast is None:
            return dict.__eq__(self, other)
        if len(other) != len(self):
            return False
        for identifier in self._journal.fast["key_order"]:
            value = self._journal._after_drift(
                lambda identifier=identifier: self._journal._record_value(identifier))
            if value is _ABSENT or other.get(identifier, _ABSENT) != value:
                return False
        return True


class Journal:
    """Append-only session log: replayed on open, fsynced on every append.

    Single process, single writer. ``records`` is the current record state —
    rebuilt from the log at open time and extended by every committed append,
    so a cold replay and live appends produce the same projection. A committed
    value is parsed once into ``_versions`` and is not reparsed on read.
    ``first_commit_seq`` returns only that earliest seq. Once a write, flush,
    or fsync fails the journal is faulted: every later append is rejected
    with ``storage-failed``, never retried or continued.

    Loop and generation sessions with a verified manifest do not replay the
    published prefix at open. Those values materialize per record from
    digest-checked journal bytes. Every other shape stays dense.
    """

    def __init__(
        self,
        path,
        *,
        session_id: str | None = None,
        response_artifacts_dir: str | Path | None = None,
        index_dir: str | Path | None = None,
        read_only: bool = False,
        initial_data: bytes | None = None,
    ):
        self.path = Path(path)
        self._session_id = session_id
        self._response_artifacts_dir = (
            Path(response_artifacts_dir) if response_artifacts_dir is not None else None
        )
        self._index_dir = Path(index_dir) if index_dir is not None else None
        self._read_only = bool(read_only)
        self.seq = 0
        self.records = {}
        self._versions: dict[str, list[tuple[int, object]]] = {}
        self._batches: list = []
        self._traced: dict | None = None
        self._handle = None
        self._faulted = False
        self._size = 0
        self.fast = None
        self._open_window = False
        self._in_materialization = False
        self._derived = {
            "published": None,
            "pending_rows": [],
            "pending_bytes": 0,
            "pending_batches": 0,
            "force_publish": False,
        }
        if not self._read_only:
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
            except OSError:
                raise ServiceError("storage-failed", 503) from None
        self._load(initial_data=initial_data)

    def _load(self, *, initial_data: bytes | None = None) -> None:
        """Replay, repair, or hydrate. Classification runs once, before tail repair."""
        if initial_data is not None:
            data = initial_data
        else:
            try:
                data = self.path.read_bytes()
            except FileNotFoundError:
                data = b""
            except OSError:
                raise ServiceError("storage-failed", 503) from None
        complete = data.rfind(b"\n") + 1
        if self._read_only:
            self._size = complete
            self._replay(data[:complete])
            return
        torn = complete != len(data)
        verdict = self._observe_index(data)
        accepted = verdict if verdict is not None and verdict["kind"] == "accept" else None
        hydrate = accepted is not None and self._fast_path_eligible(data)
        if hydrate:
            self._install_fast_path(accepted)
        handle = self._open_writer()
        try:
            if hydrate:
                self._replay_tail(data, accepted["frontierOffset"], complete)
            else:
                self._replay(data[:complete])
            if torn:
                self._repair_tail(data[complete:], complete)
        except ServiceError:
            self._handle = None
            try:
                handle.close()
            except OSError:
                pass
            raise
        self._settle_derived(accepted)

    def _observe_index(self, data: bytes):
        """One full classification per open. Sidecar trouble never fails open."""
        try:
            observation = journal_index.observe_source(self.path, data)
            return journal_index.classify_source(
                self.path, observation["stat"], verify_index=True, stat_signals=True,
                from_data=data, index_dir=self._index_dir, session_id=self._session_id)
        except Exception:
            return None

    def _fast_path_eligible(self, data: bytes) -> bool:
        """Only a loop or generation session may skip the published prefix."""
        end = data.find(b"\n")
        if end < 0:
            return False
        try:
            row = json.loads(data[:end].decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return False
        if not isinstance(row, dict) or not isinstance(row.get("changes"), list):
            return False
        for change in row["changes"]:
            if not isinstance(change, dict) or change.get("id") != "session":
                continue
            value = change.get("value")
            if isinstance(value, dict):
                return value.get("kind") in ("loop", "generation")
        return False

    def _install_fast_path(self, accepted: dict) -> None:
        frontier_seq = accepted["frontierSeq"]
        rows = [row for row in accepted.get("rows", []) if row["seq"] <= frontier_seq]
        key_order = []
        keyset = set()
        version_seqs = {}
        latest = {}
        for row in rows:
            for identifier in row["ids"]:
                versions = version_seqs.get(identifier)
                if versions is None:
                    versions = []
                    version_seqs[identifier] = versions
                    key_order.append(identifier)
                    keyset.add(identifier)
                versions.append(row["seq"])
                latest[identifier] = row["seq"]
        timeline_ids = [
            identifier for identifier in key_order
            if identifier.startswith(timeline.NODE_PREFIX)
            or identifier.startswith(timeline.BRANCH_PREFIX)
            or identifier.startswith(timeline.POINT_PREFIX)
            or identifier == timeline.CURRENT_KEY
        ]
        self.seq = frontier_seq
        self.fast = {
            "frontier_seq": frontier_seq,
            "frontier_offset": accepted["frontierOffset"],
            "rows": rows,
            "key_order": key_order,
            "keyset": keyset,
            "version_seqs": version_seqs,
            "latest": latest,
            "timeline_ids": timeline_ids,
            "lines": {},
            "record_values": {},
        }
        self._open_window = True
        self.records = _LazyRecords(self)

    def _replay(self, data: bytes) -> None:
        """Rebuild records from complete lines; seq must be contiguous from 1."""
        if not data:
            return
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            raise _corrupt() from None
        for line in text[:-1].split("\n"):
            row = _decode(line, self.seq + 1)
            changes = self._hydrate_changes(row["changes"])
            self._publish(row["seq"], changes)

    def _replay_tail(self, data: bytes, frontier_offset: int, complete: int) -> None:
        """Dense-decode only the unpublished complete lines after the frontier."""
        if complete <= frontier_offset:
            return
        try:
            text = data[frontier_offset:complete].decode("utf-8")
        except UnicodeDecodeError:
            raise _corrupt() from None
        for line in text[:-1].split("\n"):
            row = _decode(line, self.seq + 1)
            changes = self._hydrate_changes(row["changes"])
            self._publish(row["seq"], changes)

    def _hydrate_changes(self, changes):
        if self.fast is None:
            candidate = self.records
        else:
            candidate = self._after_drift(lambda: self._candidate_for(changes, self.seq + 1))
        return response.decode(
            changes, candidate, self.path, snapshot=self.snapshot,
            artifacts_dir=self._response_artifacts_dir)

    def _publish(self, seq: int, changes: list[dict]) -> None:
        versions = _published_values(changes)
        for change in changes:
            self.records[change["id"]] = change["value"]
        self._remember_versions(seq, versions)
        self.seq = seq

    def _remember_versions(
            self, seq: int, versions: tuple[tuple[str, object], ...]) -> None:
        """Publish one committed batch's already-copied values to the index."""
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
        """Tail repair: rewrite the file without the torn last line."""
        try:
            with self.path.open("r+b") as handle:
                handle.truncate(size)
                handle.flush()
                os.fsync(handle.fileno())
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        self._size = size

    def _repair_tail(self, tail: bytes, size: int) -> None:
        """Keep one content-complete tail batch; drop a torn one.

        A tail is content-complete when it parses as the next well-formed
        batch (json.loads plus the version/seq/changes shape checks): the
        write finished and only the newline is missing, so the terminator is
        persisted and the batch is kept after mandatory body validation.
        Failed outer parsing is truncated; damaged response bodies reject
        opening without altering the tail.
        """
        try:
            text = tail.decode("utf-8")
            row = _decode(text, self.seq + 1)
        except (UnicodeDecodeError, ServiceError):
            self._truncate(size)
            return
        changes = self._hydrate_changes(row["changes"])
        terminated = tail + b"\n"
        try:
            self._handle.write("\n")
            self._handle.flush()
            os.fsync(self._handle.fileno())
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        self._publish(row["seq"], changes)
        self._size = size + len(terminated)
        self._record_pending_row(size, terminated, changes)

    def _open_writer(self):
        try:
            handle = self.path.open("a", encoding="utf-8", newline="\n")
            self._size = os.fstat(handle.fileno()).st_size
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        self._handle = handle
        return handle

    def _settle_derived(self, verdict) -> None:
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

    def append(self, changes) -> int:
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
                line, ensure_ascii=False, allow_nan=False,
                separators=(",", ":"))
            logical_text.encode("utf-8")
            isolated_changes = json.loads(logical_text)["changes"]
            indexed_values = _published_values(isolated_changes)
        except (TypeError, ValueError, UnicodeError):
            raise ServiceError("invalid-json") from None
        if self.fast is None:
            candidate = self.records
        else:
            candidate = self._after_drift(
                lambda: self._candidate_for(isolated_changes, seq))
        physical_changes = response.encode(
            isolated_changes, candidate, self.path, snapshot=self.snapshot,
            artifacts_dir=self._response_artifacts_dir)
        text = json.dumps(
            {"version": 1, "seq": seq, "changes": physical_changes},
            ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n"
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
        self._remember_versions(seq, indexed_values)
        for change in changes:
            self.records[change["id"]] = change["value"]
        self.seq = seq
        logical_changes = [{"id": identifier, "value": value}
                           for identifier, value in indexed_values]
        self._record_pending_row(offset, payload, logical_changes)
        self._advance_derived(len(payload), 1)
        return seq

    def request_forced_publication(self) -> None:
        """Arm the next commit to publish regardless of the size thresholds.

        Rewind sets this before its four-record batch. The flag itself writes
        nothing. Idempotent replay does not call this. A publication failure
        does not roll back the commit that follows.
        """
        self._derived["force_publish"] = True

    def _record_pending_row(self, offset: int, line: bytes, changes) -> None:
        ids = {}
        for change in changes:
            ids[change["id"]] = journal_index.value_digest_of(change["value"])
        self._derived["pending_rows"].append({
            "seq": self.seq,
            "offset": offset,
            "length": len(line),
            "digest": hashlib.sha256(line).hexdigest(),
            "ids": ids,
        })

    def _advance_derived(self, byte_count: int, batches: int) -> None:
        self._size += byte_count
        self._derived["pending_bytes"] += byte_count
        self._derived["pending_batches"] += batches
        forced = self._derived["force_publish"]
        if (not forced
                and self._derived["pending_bytes"] < journal_index.PUBLISH_PENDING_BYTES
                and self._derived["pending_batches"] < journal_index.PUBLISH_PENDING_BATCHES):
            return
        try:
            self._publish_derived()
        except Exception:
            pass

    def _publish_derived(self) -> None:
        """Publish after the canonical line is durable. Faulted writers do not."""
        if self._faulted or self._handle is None:
            return
        if not self._derived["force_publish"] and self._derived["pending_batches"] == 0:
            return
        self._derived["force_publish"] = False
        publication = self._build_publication()
        self._write_generation_artifact(publication)
        self._publish_manifest(publication)

    def _build_publication(self) -> dict:
        stat = journal_index.observe_source(self.path)["stat"]
        prefix = []
        start_seq = 0
        start_offset = 0
        if self._derived["published"] is not None:
            logged = self.records.get("session")
            channel = logged.get("channel") if isinstance(logged, dict) else None
            if not isinstance(channel, str):
                channel = None
            verdict = journal_index.classify_source(
                self.path, stat, verify_index=True, stat_signals=True,
                logged_channel=channel, index_dir=self._index_dir,
                session_id=self._session_id)
            if verdict["kind"] == "accept":
                prefix = [row for row in verdict.get("rows", [])
                          if row["seq"] <= verdict["frontierSeq"]]
                start_seq = verdict["frontierSeq"]
                start_offset = verdict["frontierOffset"]
        rows = [*prefix, *self._scan_region_rows(start_seq, start_offset),
                *self._derived["pending_rows"]]
        generation_bytes = journal_index.serialize_rows(rows)
        manifest = journal_index.build_manifest(
            journal_path=self.path, rows=rows, generation_bytes=generation_bytes,
            stat=stat, session_id=self._session_id)
        return {"manifest": manifest, "generation_bytes": generation_bytes}

    def _scan_region_rows(self, start_seq: int, start_offset: int) -> list:
        pending = self._derived["pending_rows"]
        end_offset = self._size if not pending else pending[0]["offset"]
        if end_offset <= start_offset:
            return []
        region = journal_index.read_region(self.path, start_offset, end_offset)
        if region is None:
            raise ValueError("journal region unreadable")
        rows = []
        line_start = 0
        while line_start < len(region):
            line_end = region.find(b"\n", line_start)
            if line_end < 0:
                break
            line = region[line_start:line_end + 1]
            seq = start_seq + len(rows) + 1
            batch = self._batch_at(seq)
            ids = {}
            for change in batch:
                ids[change["id"]] = journal_index.value_digest_of(change["value"])
            rows.append({
                "seq": seq,
                "offset": start_offset + line_start,
                "length": len(line),
                "digest": hashlib.sha256(line).hexdigest(),
                "ids": ids,
            })
            line_start = line_end + 1
        return rows

    def _write_generation_artifact(self, publication: dict) -> None:
        """Seam the crash and failure tests replace. Generation, then return."""
        journal_index.write_generation_file(
            journal_index.index_directory_for(self.path, self._index_dir),
            publication["manifest"]["index"]["generation"],
            publication["generation_bytes"])

    def _publish_manifest(self, publication: dict) -> None:
        index_dir = journal_index.index_directory_for(self.path, self._index_dir)
        journal_index.publish_manifest_file(index_dir, publication["manifest"])
        journal_index.cleanup_generations(index_dir, publication["manifest"]["index"]["generation"])
        manifest = publication["manifest"]
        self._derived["published"] = {
            "manifest": manifest,
            "frontier_seq": manifest["frontier"]["seq"],
            "frontier_offset": manifest["frontier"]["offset"],
        }
        self._derived["pending_rows"] = []
        self._derived["pending_bytes"] = 0
        self._derived["pending_batches"] = 0

    def _candidate_for(self, changes, before_seq: int) -> dict:
        fast = self.fast
        if fast is None:
            return self.records
        ids, needs_timeline = _collect_codec_refs(changes)
        if needs_timeline:
            ids.update(fast["timeline_ids"])
        candidate = {}
        for identifier in ids:
            value = self._value_of_as_of(identifier, before_seq)
            if value is not _ABSENT:
                candidate[identifier] = value
        return candidate

    def _value_of_as_of(self, identifier: str, before_seq: int):
        stored = self._versions.get(identifier)
        if stored:
            last_seq, last_value = stored[-1]
            if last_seq < before_seq:
                return last_value
        fast = self.fast
        if fast is not None:
            versions = fast["version_seqs"].get(identifier)
            if versions:
                for seq in reversed(versions):
                    if seq < before_seq:
                        return self._materialize_record(identifier, seq)
        return _ABSENT

    def _materialize_record(self, identifier: str, seq: int):
        fast = self.fast
        if fast is None:
            return _ABSENT
        cache_key = f"{identifier}@{seq}"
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
        if identifier not in by_id:
            raise _corrupt()
        closure = {identifier}
        grew = True
        while grew:
            grew = False
            for change in parsed["changes"]:
                if change["id"] not in closure:
                    continue
                refs, _needs_timeline = _collect_codec_refs([change])
                for ref in refs:
                    if ref in by_id and ref not in closure:
                        closure.add(ref)
                        grew = True
        subset = [change for change in parsed["changes"] if change["id"] in closure]
        logical = response.decode(
            subset, self._candidate_for(subset, seq), self.path, snapshot=self.snapshot,
            artifacts_dir=self._response_artifacts_dir)
        for hydrated in logical:
            if journal_index.value_digest_of(hydrated["value"]) != row["ids"].get(hydrated["id"]):
                raise _DigestDrift("published value digest mismatch")
            fast["record_values"][f"{hydrated['id']}@{seq}"] = hydrated["value"]
        value = fast["record_values"].get(f"{identifier}@{seq}", _ABSENT)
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
            parsed["changes"], self._candidate_for(parsed["changes"], seq),
            self.path, snapshot=self.snapshot,
            artifacts_dir=self._response_artifacts_dir)
        stored = []
        for change in logical:
            if journal_index.value_digest_of(change["value"]) != row["ids"].get(change["id"]):
                raise _DigestDrift("published value digest mismatch")
            stored.append({"id": change["id"], "value": _isolate(change["value"])})
            fast["record_values"][f"{change['id']}@{seq}"] = change["value"]
        while len(self._batches) < seq:
            self._batches.append(None)
        self._batches[seq - 1] = stored
        fast["lines"][seq] = stored

    def _record_value(self, identifier: str):
        fast = self.fast
        if fast is None:
            return _ABSENT
        if isinstance(self.records, _LazyRecords):
            live = self.records.peek(identifier)
            if live is not _ABSENT:
                return live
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
            yield from self.records.items()
            return
        if self._open_window:
            parsed = {}
            view = self.records if isinstance(self.records, _LazyRecords) else None
            for identifier in fast["key_order"]:
                live = _ABSENT if view is None else view.peek(identifier)
                if live is not _ABSENT:
                    yield identifier, live
                    continue
                seq = fast["latest"].get(identifier)
                if seq is None:
                    yield identifier, None
                    continue
                row = parsed.get(seq)
                if row is None:
                    row = self._read_verified_prefix_row(seq)
                    parsed[seq] = row
                change = next((item for item in row["changes"] if item["id"] == identifier), None)
                if change is None:
                    raise _corrupt()
                yield identifier, change["value"]
            return
        for identifier in fast["key_order"]:
            value = self._record_value(identifier)
            yield identifier, None if value is _ABSENT else value

    def _read_verified_prefix_row(self, seq: int) -> dict:
        fast = self.fast
        row = None if fast is None or not 0 <= seq - 1 < len(fast["rows"]) else fast["rows"][seq - 1]
        if fast is None or row is None or row["seq"] != seq:
            raise _corrupt()
        data = journal_index.read_region(self.path, row["offset"], row["offset"] + row["length"])
        if data is None or hashlib.sha256(data).hexdigest() != row["digest"]:
            raise _corrupt()
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            raise _corrupt() from None
        return _decode(text, seq)

    def _batch_at(self, seq: int):
        if 1 <= seq <= len(self._batches) and self._batches[seq - 1] is not None:
            return self._batches[seq - 1]
        if self.fast is not None and 1 <= seq <= self.fast["frontier_seq"]:
            self._materialize_line(seq)
            return self._batches[seq - 1]
        raise _corrupt()

    def _fallback_to_dense(self) -> None:
        if self.fast is None:
            return
        self.fast = None
        self._batches.clear()
        self._versions.clear()
        self.seq = 0
        if isinstance(self.records, _LazyRecords):
            self.records.clear_backing()
        else:
            self.records.clear()
        try:
            data = self.path.read_bytes()
        except FileNotFoundError:
            data = b""
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        complete = data.rfind(b"\n") + 1
        self._replay(data[:complete])
        published = self._derived["published"]
        frontier_seq = 0 if published is None else published["frontier_seq"]
        self._derived["pending_batches"] = max(0, self.seq - frontier_seq)

    def _after_drift(self, read):
        try:
            return read()
        except _DigestDrift:
            self._fallback_to_dense()
            return read()

    def versions(
            self, identifier: str, *, until_seq: int | None = None
    ) -> list[tuple[int, object]]:
        """Return independent committed values for one id in sequence order.

        Cost follows this id's versions inside the bound, not the batch count.
        The list and each value are new; the index itself is not shared.
        """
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
        prefix = self.fast["version_seqs"].get(identifier) if self.fast is not None else None
        if prefix:
            for seq in prefix:
                if not seq <= upper:
                    break
                if traced is not None:
                    traced["slots"] += 1
                self._materialize_line(seq)
                change = next(item for item in self._batch_at(seq) if item["id"] == identifier)
                if traced is not None:
                    traced["clones"] += 1
                result.append((seq, _isolate(change["value"])))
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
            self, identifier: str, *, until_seq: int | None = None
    ) -> int | None:
        """First committed seq of one id at or before ``until_seq``.

        One lookup of the earliest indexed version. Unknown ids, and births
        after the bound, return None. A bound that does not order against the
        seq, such as NaN, excludes it — the same comparison ``versions`` uses.
        This knows nothing about inputs, rounds or checkpoints, and it is not
        exported from the package root.
        """
        if not self._in_materialization:
            self._open_window = False
        traced = self._traced
        if traced is not None:
            traced["births"].append(identifier)
            traced["ids"] += 1
        prefix = None
        if self.fast is not None:
            versions = self.fast["version_seqs"].get(identifier)
            if versions:
                prefix = versions[0]
        stored = self._versions.get(identifier)
        stored_first = None if not stored else stored[0][0]
        if prefix is None:
            first = stored_first
        elif stored_first is None:
            first = prefix
        else:
            first = min(prefix, stored_first)
        if first is None:
            return None
        if traced is not None:
            traced["slots"] += 1
        upper = self.seq if until_seq is None else until_seq
        if not first <= upper:
            return None
        return first

    def trace_reads(self) -> None:
        """Count id lookups, version slots and value copies until ``stop_trace``.

        Left unset, reads allocate no trace and do not count. Test observation
        only: not a storage contract and not a package export.
        """
        self._traced = {
            "births": [], "versions": [], "ids": 0, "slots": 0, "clones": 0}

    def take_traced_reads(self) -> dict:
        """Copy and clear the trace started by ``trace_reads``. Idle is empty."""
        traced = self._traced
        if traced is None:
            return {
                "births": [], "versions": [], "ids": 0, "slots": 0, "clones": 0}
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
        """Drop the read trace so later reads allocate nothing."""
        self._traced = None

    def snapshot(
            self, *, seqs: Iterable[int] | None = None,
            until_seq: int | None = None) -> dict[str, object]:
        """Return the last value per id within a fixed committed sequence set.

        Values come from the parsed index. The end bound reads each id's latest
        cached value and does not walk older versions; a filtered set or an
        earlier bound still searches that id. The returned dict and its mutable
        values are copies, so a caller cannot change the index or ``records``.
        """
        if not self._in_materialization:
            self._open_window = False
        if self.fast is None:
            return self._snapshot_dense(seqs=seqs, until_seq=until_seq)
        return self._after_drift(lambda: self._snapshot_fast(seqs=seqs, until_seq=until_seq))

    def _snapshot_dense(self, *, seqs, until_seq) -> dict:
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

    def _snapshot_fast(self, *, seqs, until_seq) -> dict:
        upper = self.seq if until_seq is None else until_seq
        selected = None if seqs is None else set(seqs)
        if selected == set():
            return {}
        traced = self._traced
        result = {}
        seq = 1
        while seq <= self.seq:
            # `>` so a non-ordered bound such as NaN excludes nothing, matching
            # the dense scan (`seq > upper` is false for NaN).
            if seq > upper or (selected is not None and seq not in selected):
                seq += 1
                continue
            for change in self._batch_at(seq):
                result[change["id"]] = change["value"]
            seq += 1
        cloned = {}
        for identifier, value in result.items():
            if traced is not None:
                traced["clones"] += 1
            cloned[identifier] = _isolate(value)
        return cloned

    @property
    def closed(self) -> bool:
        """Whether the journal's append handle has been closed."""
        return self._handle is None

    def close(self) -> None:
        """Close the append handle; later appends are rejected.

        A non-empty unpublished tail is published once. Failure keeps the old
        manifest and does not change the close error. A removed session also
        drops its ``.index`` directory so a same-id recreate cannot inherit it.
        """
        handle = self._handle
        if handle is None:
            return
        try:
            self._publish_derived()
        except Exception:
            pass
        self._handle = None
        try:
            handle.close()
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        if _DELETED_KEY in self.records:
            self._remove_index()

    def _remove_index(self) -> None:
        directory = journal_index.index_directory_for(self.path, self._index_dir)
        try:
            shutil.rmtree(directory)
        except FileNotFoundError:
            pass
        except OSError:
            raise ServiceError("storage-failed", 503) from None
