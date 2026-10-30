"""Append-only JSONL journal with atomic in-memory publication per batch."""

import asyncio
import json
import math
import os
import re
from pathlib import Path
from collections.abc import Mapping
from typing import Callable

from .errors import ServiceError
from .timeline import Records

Change = dict[str, object]
Validate = Callable[[Mapping[str, object], Mapping[str, object] | None], None]

MAX_RECORD_BYTES = 1024 * 1024
_VALID_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")


def _json_value(value: object) -> object:
    def check(item: object) -> None:
        if item is None or isinstance(item, (str, bool)):
            return
        if isinstance(item, int):
            if not math.isfinite(float(item)):
                raise ValueError()
            return
        if isinstance(item, float):
            if not math.isfinite(item):
                raise ValueError()
            return
        if isinstance(item, list):
            for nested in item:
                check(nested)
            return
        if isinstance(item, dict) and all(isinstance(key, str) for key in item):
            for nested in item.values():
                check(nested)
            return
        raise ValueError()

    try:
        check(value)
        encoded = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
        return json.loads(encoded, parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
    except (TypeError, ValueError, OverflowError, RecursionError):
        raise ServiceError("invalid-json") from None


def _valid_id(value: object) -> bool:
    return isinstance(value, str) and value not in (".", "..") and _VALID_ID.fullmatch(value) is not None


def _corrupt() -> ServiceError:
    return ServiceError("corrupt-session", 503)


def _storage_failure() -> ServiceError:
    return ServiceError("storage-failed", 503)


def _decode_log(data: bytes, validate: Validate | None, decode_change=None) -> tuple[Records, int, int]:
    complete_bytes = data.rfind(b"\n") + 1
    try:
        text = data[:complete_bytes].decode("utf-8", errors="strict")
    except UnicodeDecodeError:
        raise _corrupt() from None
    records = Records()
    seq = 0
    if text:
        try:
            for line in text[:-1].split("\n"):
                row = json.loads(line, parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
                version = row.get("version") if isinstance(row, dict) else None
                row_seq = row.get("seq") if isinstance(row, dict) else None
                valid_seq = (not isinstance(row_seq, bool) and isinstance(row_seq, (int, float))
                             and (not isinstance(row_seq, float) or row_seq.is_integer()))
                if not isinstance(row, dict) or isinstance(version, bool) or not isinstance(version, (int, float)) or version != 1 or not valid_seq:
                    raise ValueError()
                if row_seq > 9007199254740991 or row_seq != seq + 1 or not isinstance(row.get("changes"), list):
                    raise ValueError()
                changed: set[str] = set()
                candidate = records.copy()
                changes = []
                for raw in row["changes"]:
                    if not isinstance(raw, dict) or not _valid_id(raw.get("id")) or "value" not in raw or raw["id"] in changed:
                        raise ValueError()
                    changed.add(raw["id"])
                    value = _json_value(raw["value"])
                    if decode_change:
                        value = decode_change(raw["id"], value, candidate)
                    candidate[raw["id"]] = value
                    changes.append({"id": raw["id"], "value": value})
                candidate.commit_seq = int(row_seq)
                prepared_indexes = records.indexes.prepare(candidate, changes)
                candidate.candidate_versions = prepared_indexes[1]
                if validate:
                    validate(candidate, records)
                records.indexes.publish(prepared_indexes)
                records, seq = candidate, int(row_seq)
        except Exception:
            raise _corrupt() from None
    try:
        if validate:
            validate(records)
    except Exception:
        raise _corrupt() from None
    return records, seq, complete_bytes


class Journal:
    """JSONL storage; the runtime serializes preparation and publication."""

    def __init__(self, path: str | os.PathLike[str], validate: Validate | None = None, *, validate_candidate=None,
                 encode_changes=None, decode_change=None):
        self.path = Path(path)
        self.validate = validate
        self.validate_candidate = validate_candidate
        if (validate is not None and getattr(validate, "__module__", None) == "solaris_agent.core"
                and getattr(validate, "__name__", None) == "_validate"):
            from .response_storage import decode_change as decode_response_change, encode_changes as encode_response_changes
            encode_changes = encode_changes or encode_response_changes
            decode_change = decode_change or (lambda key, value, records: decode_response_change(self.path.parent, key, value, records))
        self.encode_changes = encode_changes
        self.decode_change = decode_change
        self.records = Records()
        self.seq = 0
        self.faulted = False
        self._handle = None
        self._closed = False
        try:
            data = self.path.read_bytes()
        except FileNotFoundError:
            return
        except OSError:
            raise _storage_failure() from None
        self.records, self.seq, _ = _decode_log(data, validate, decode_change)

    def repair_tail(self) -> None:
        if self._closed:
            raise ServiceError("session-closed", 503)
        if self.faulted:
            raise _storage_failure()
        if self._handle is not None:
            return
        try:
            self._handle, self.records, self.seq = self._open_writer()
        except ServiceError as error:
            if error.code != "corrupt-session":
                self.faulted = True
            raise

    def _open_writer(self):
        handle = None
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            handle = self.path.open("a+b", buffering=0)
            handle.seek(0)
            data = handle.read()
            records, seq, complete_bytes = _decode_log(data, self.validate, self.decode_change)
            if complete_bytes != len(data):
                handle.truncate(complete_bytes)
                handle.flush()
            return handle, records, seq
        except ServiceError:
            if handle is not None:
                handle.close()
            raise
        except OSError:
            if handle is not None:
                handle.close()
            raise _storage_failure() from None

    async def arepair_tail(self) -> None:
        if self._closed:
            raise ServiceError("session-closed", 503)
        if self.faulted:
            raise _storage_failure()
        if self._handle is None:
            try:
                handle, records, seq = await asyncio.to_thread(self._open_writer)
            except ServiceError as error:
                if error.code != "corrupt-session":
                    self.faulted = True
                raise
            self._handle, self.records, self.seq = handle, records, seq

    def commit(self, changes: list[dict[str, object]]) -> int:
        prepared = self._prepare(changes)
        if prepared is None:
            return self.seq
        candidate, next_seq, data, indexes, publish_validation = prepared
        try:
            self._append(data)
        except ServiceError:
            self.faulted = True
            raise
        self.records.indexes.publish(indexes)
        self.records, self.seq = candidate, next_seq
        if publish_validation:
            publish_validation()
        return next_seq

    def _prepare(self, changes):
        if self._closed:
            raise ServiceError("session-closed", 503)
        if self.faulted:
            raise _storage_failure()
        if self._handle is None:
            raise ServiceError("session-paused", 503)
        if not isinstance(changes, list):
            raise ServiceError("invalid-change")
        proposed: list[Change] = []
        for change in changes:
            if not isinstance(change, dict) or not _valid_id(change.get("id")) or "value" not in change:
                raise ServiceError("invalid-change")
            try:
                value = _json_value(change["value"])
            except ServiceError:
                raise ServiceError("invalid-json") from None
            proposed.append({"id": change["id"], "value": value})
        if not proposed:
            return None
        ids = [change["id"] for change in proposed]
        if len(set(ids)) != len(ids):
            raise ServiceError("invalid-change")
        candidate = self.records.copy()
        for change in proposed:
            candidate[change["id"]] = change["value"]
        candidate.commit_seq = self.seq + 1
        indexes = self.records.indexes.prepare(candidate, proposed)
        candidate.candidate_versions = indexes[1]
        publish_validation = None
        if self.validate_candidate:
            publish_validation = self.validate_candidate.prepare(candidate, self.records, proposed)
        elif self.validate:
            self.validate(candidate, self.records)
        next_seq = self.seq + 1
        try:
            encoded_changes = self.encode_changes(proposed, candidate) if self.encode_changes else proposed
            data = (json.dumps({"version": 1, "seq": next_seq, "changes": encoded_changes}, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n").encode("utf-8")
        except (TypeError, ValueError, UnicodeEncodeError):
            raise ServiceError("invalid-json") from None
        if len(data) > MAX_RECORD_BYTES:
            raise ServiceError("record-too-large", 413)
        return candidate, next_seq, data, indexes, publish_validation

    def _append(self, data):
        try:
            view = memoryview(data)
            offset = 0
            while offset < len(view):
                written = self._handle.write(view[offset:])
                if not written:
                    raise OSError("write made no progress")
                offset += written
        except (OSError, ValueError):
            raise _storage_failure() from None

    async def acommit(self, changes):
        prepared = self._prepare(changes)
        if prepared is None:
            return self.seq
        candidate, next_seq, data, indexes, publish_validation = prepared
        try:
            await asyncio.to_thread(self._append, data)
        except ServiceError:
            self.faulted = True
            raise
        self.records.indexes.publish(indexes)
        self.records, self.seq = candidate, next_seq
        if publish_validation:
            publish_validation()
        return next_seq

    def close(self) -> None:
        self._closed = True
        handle, self._handle = self._handle, None
        if handle is not None:
            try:
                handle.close()
            except OSError:
                self.faulted = True
                raise _storage_failure() from None
