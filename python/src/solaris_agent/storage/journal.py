"""Append-only JSONL journal: cold replay, tail repair, fsynced batches."""

import json
import os
import re
from pathlib import Path

from ..errors import ServiceError

MAX_RECORD_BYTES = 1024 * 1024
_VALID_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")


def _corrupt() -> ServiceError:
    return ServiceError("corrupt-session", 503)


def _valid_change(change) -> None:
    if not isinstance(change, dict) or "value" not in change:
        raise ServiceError("invalid-change")
    identifier = change.get("id")
    if not isinstance(identifier, str) or identifier in (".", ".."):
        raise ServiceError("invalid-change")
    if _VALID_ID.fullmatch(identifier) is None:
        raise ServiceError("invalid-change")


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


class Journal:
    """Append-only session log: replayed on open, fsynced on every append.

    Single process, single writer. `records` is the current record state —
    rebuilt from the log at open time and extended by every committed append,
    so a cold replay and live appends produce the same projection. Once a
    write, flush, or fsync fails the journal is faulted: every later append
    is rejected with `storage-failed`, never retried or continued.
    """

    def __init__(self, path):
        self.path = Path(path)
        self.seq = 0
        self.records = {}
        self._handle = None
        self._faulted = False
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._load()

    def _load(self) -> None:
        """Replay complete lines, then repair or drop one unterminated tail."""
        try:
            data = self.path.read_bytes()
        except FileNotFoundError:
            data = b""
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        complete = data.rfind(b"\n") + 1
        self._replay(data[:complete])
        self._handle = self._open_writer()
        tail = data[complete:]
        if tail:
            self._repair_tail(tail, complete)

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
            for change in row["changes"]:
                self.records[change["id"]] = change["value"]
            self.seq += 1

    def _truncate(self, size: int) -> None:
        """Tail repair: rewrite the file without the torn last line."""
        try:
            with self.path.open("r+b") as handle:
                handle.truncate(size)
                handle.flush()
                os.fsync(handle.fileno())
        except OSError:
            raise ServiceError("storage-failed", 503) from None

    def _repair_tail(self, tail: bytes, size: int) -> None:
        """Keep one content-complete tail batch; drop a torn one.

        A tail is content-complete when it parses as the next well-formed
        batch (json.loads plus the version/seq/changes shape checks): the
        write finished and only the newline is missing, so the terminator is
        persisted and the batch is kept. Anything else is a torn write and
        is truncated.
        """
        try:
            text = tail.decode("utf-8")
            _decode(text, self.seq + 1)
        except (UnicodeDecodeError, ServiceError):
            self._truncate(size)
            return
        try:
            self._handle.write("\n")
            self._handle.flush()
            os.fsync(self._handle.fileno())
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        self._replay(tail + b"\n")

    def _open_writer(self):
        try:
            return self.path.open("a", encoding="utf-8", newline="\n")
        except OSError:
            raise ServiceError("storage-failed", 503) from None

    def append(self, changes) -> int:
        """Validate one batch and append it as a single fsynced JSONL line."""
        if self._handle is None:
            raise ServiceError("session-closed", 503)
        if self._faulted:
            raise ServiceError("storage-failed", 503)
        if not isinstance(changes, list) or not changes:
            raise ServiceError("invalid-change")
        for change in changes:
            _valid_change(change)
        ids = [change["id"] for change in changes]
        if len(set(ids)) != len(ids):
            raise ServiceError("invalid-change")
        line = {"version": 1, "seq": self.seq + 1, "changes": changes}
        try:
            text = json.dumps(line, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n"
        except (TypeError, ValueError, UnicodeDecodeError):
            raise ServiceError("invalid-json") from None
        if len(text.encode("utf-8")) > MAX_RECORD_BYTES:
            raise ServiceError("record-too-large", 413)
        try:
            self._handle.write(text)
            self._handle.flush()
            os.fsync(self._handle.fileno())
        except OSError:
            self._faulted = True
            raise ServiceError("storage-failed", 503) from None
        for change in changes:
            self.records[change["id"]] = change["value"]
        self.seq += 1
        return self.seq

    def close(self) -> None:
        """Close the append handle; later appends are rejected."""
        handle, self._handle = self._handle, None
        if handle is None:
            return
        try:
            handle.close()
        except OSError:
            raise ServiceError("storage-failed", 503) from None
