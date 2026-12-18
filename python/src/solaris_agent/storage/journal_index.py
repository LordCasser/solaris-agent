"""Derived publication sidecar for one Schema v8 journal (index v10: manifest.summary + ordered ids + 4 logical meta kinds).

The JSONL file stays the only authority. ``index/`` (or ``<stem>.index/`` in flat layout) is a 100%
discardable, rebuildable derivative: immutable content-addressed ``g/<gen>.idx`` files (retaining the
latest 2 generations to eliminate concurrent rotation races) plus atomically replaced ``manifest.json``.
A missing or mismatched sidecar is discarded as a whole without affecting correctness.
This module is storage-internal (Layer 2) and imports ONLY stdlib, L0, and L1 ``records/``.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import threading
from typing import Any

from ..records.conversation import SESSION_SCHEMA_VERSION

INDEX_VERSION = 10
VALIDATION_FAMILY = "journal-v8-meta"
PUBLISH_PENDING_BYTES = 1024 * 1024
PUBLISH_PENDING_BATCHES = 128
RETAIN_GENERATIONS = 2

_MAX_SAFE = 2**53 - 1
_MAX_LINE_WINDOW = 1024 * 1024 + 1
_HEX = set("0123456789abcdef")

NO_MANIFEST = "no-manifest"
MALFORMED_MANIFEST = "malformed-manifest"
UNSUPPORTED_VERSION = "unsupported-version"
SESSION_MISMATCH = "session-mismatch"
SCHEMA_MISMATCH = "schema-mismatch"
INITIALIZATION_MISMATCH = "initialization-mismatch"
FRONTIER_BEYOND_FILE = "frontier-beyond-file"
FRONTIER_LINE_MISMATCH = "frontier-line-mismatch"
MTIME_CHANGED = "mtime-changed"
CTIME_CHANGED = "ctime-changed"
GENERATION_MISSING = "generation-missing"
GENERATION_DIGEST_MISMATCH = "generation-digest-mismatch"
GENERATION_MALFORMED = "generation-malformed"
STATE_DIGEST_MISMATCH = "state-digest-mismatch"


def canonical_json(value: Any) -> str:
    """TS ``canonicalJson``: sorted keys, no whitespace, JS number spelling."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            raise TypeError("non-finite number")
        if value == 0:
            return "0"
        if value.is_integer() and abs(value) <= _MAX_SAFE:
            return str(int(value))
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, list):
        return "[" + ",".join(canonical_json(item) for item in value) + "]"
    if isinstance(value, dict):
        return "{" + ",".join(
            json.dumps(str(key), ensure_ascii=False) + ":" + canonical_json(value[key])
            for key in sorted(value, key=lambda item: str(item))
        ) + "}"
    raise TypeError("not json")


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _hex64(value: Any) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(char in _HEX for char in value)


def _safe_int(value: Any, minimum: int) -> int | None:
    """A TS safe integer, or None. Integral floats are accepted; bools are not."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, float):
        if not value.is_integer():
            return None
        value = int(value)
    if minimum <= value <= _MAX_SAFE:
        return value
    return None


def index_directory_for(journal_path: str | Path, index_dir: str | Path | None = None) -> str:
    """The derived index directory for one journal file."""
    if index_dir is not None:
        return str(index_dir)
    path = str(journal_path)
    if path.endswith(".jsonl"):
        return path[:-len(".jsonl")] + ".index"
    return path + ".index"


def source_identity_of(
    journal_path: str | Path,
    session_id: str | None = None,
) -> dict[str, str]:
    """Session identity using explicit ``session_id`` when supplied."""
    path = Path(journal_path)
    return {
        "sessionId": path.stem if session_id is None else session_id,
    }


def value_digest_of(value: Any) -> str:
    """sha256 of one committed logical value's canonical JSON."""
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def fold_state_digest(entries) -> str:
    """sha256 of ``id\\tvalueDigest\\n`` lines sorted by id."""
    ordered = sorted(entries, key=lambda item: item[0])
    digest = hashlib.sha256()
    for identifier, value_digest in ordered:
        digest.update(f"{identifier}\t{value_digest}\n".encode("utf-8"))
    return digest.hexdigest()


def row_id_pairs(row: dict[str, Any]) -> list[list[str]]:
    """Return ordered ``[[id, digest], ...]`` pairs for one index row."""
    ids = row["ids"]
    if isinstance(ids, list):
        return ids
    return [[k, v] for k, v in ids.items()]


def row_id_digest(row: dict[str, Any], identifier: str) -> str | None:
    """Lookup one key's logical digest in an index row (caching a dict lookup lazily)."""
    lookup = row.get("_id_map")
    if lookup is None:
        ids = row["ids"]
        if isinstance(ids, list):
            lookup = {pair[0]: pair[1] for pair in ids}
        else:
            lookup = ids
        row["_id_map"] = lookup
    return lookup.get(identifier)


def fold_rows_latest(rows: list[dict[str, Any]], through_seq: int) -> str:
    """Latest value digest per id across rows through ``through_seq``."""
    latest: dict[str, str] = {}
    for row in rows:
        if row["seq"] > through_seq:
            continue
        for identifier, digest in row_id_pairs(row):
            latest[identifier] = digest
    return fold_state_digest(latest.items())


def state_digest_of_records(records: dict[str, Any]) -> str:
    """Fold of a journal's live records — the manifest fold at its frontier."""
    return fold_state_digest(
        (identifier, value_digest_of(value)) for identifier, value in records.items()
    )


def serialize_rows(rows: list[dict[str, Any]]) -> bytes:
    """One compact JSON object per row with ordered ``ids`` pairs and ``meta``, trailing newline."""
    lines: list[str] = []
    for row in rows:
        payload = {
            "seq": row["seq"],
            "offset": row["offset"],
            "length": row["length"],
            "digest": row["digest"],
            "ids": row_id_pairs(row),
            "meta": row.get("meta") or {"messages": [], "attempts": [], "calls": [], "requests": []},
        }
        lines.append(json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
    return ("\n".join(lines) + "\n").encode("utf-8")


def _valid_meta_section(meta: Any) -> dict[str, Any] | None:
    if not isinstance(meta, dict):
        return None
    for required_list in ("messages", "attempts", "calls", "requests"):
        val = meta.get(required_list)
        if not isinstance(val, list):
            return None
        for item in val:
            if not isinstance(item, dict):
                return None
    for opt_list in ("turns", "interactions", "inboxes", "pendingDirectives", "delegations", "sidebands", "rewinds"):
        if opt_list in meta:
            val = meta[opt_list]
            if not isinstance(val, list) or any(not isinstance(item, dict) for item in val):
                return None
    if "timeline" in meta:
        tl = meta["timeline"]
        if not isinstance(tl, list):
            return None
        for item in tl:
            if (
                not isinstance(item, list)
                or len(item) != 2
                or not isinstance(item[0], str)
                or not isinstance(item[1], dict)
            ):
                return None
    return meta


def parse_generation(data: bytes) -> list[dict[str, Any]]:
    """Parse index v10 generation bytes. Any shape deviation raises ``ValueError``."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("generation encoding") from None
    if not text or not text.endswith("\n"):
        raise ValueError("generation must end with a newline")
    rows: list[dict[str, Any]] = []
    for line in text[:-1].split("\n"):
        try:
            row = json.loads(line)
        except ValueError:
            raise ValueError("row json") from None
        if not isinstance(row, dict):
            raise ValueError("row must be an object")
        seq = _safe_int(row.get("seq"), 1)
        offset = _safe_int(row.get("offset"), 0)
        length = _safe_int(row.get("length"), 2)
        if seq is None or offset is None or length is None:
            raise ValueError("row bounds")
        if not _hex64(row.get("digest")):
            raise ValueError("row digest")
        raw_ids = row.get("ids")
        if not isinstance(raw_ids, list):
            raise ValueError("row ids must be ordered list")
        copied_ids: list[list[str]] = []
        seen_ids: set[str] = set()
        for pair in raw_ids:
            if (
                not isinstance(pair, list)
                or len(pair) != 2
                or not isinstance(pair[0], str)
                or not pair[0]
                or pair[0] in seen_ids
                or not _hex64(pair[1])
            ):
                raise ValueError("row id digest")
            seen_ids.add(pair[0])
            copied_ids.append([pair[0], pair[1]])
        meta = _valid_meta_section(row.get("meta"))
        if meta is None:
            raise ValueError("row meta")
        rows.append({
            "seq": seq,
            "offset": offset,
            "length": length,
            "digest": row["digest"],
            "ids": copied_ids,
            "meta": meta,
        })
    return rows


def _summary_shape(summary: Any) -> dict[str, Any] | None:
    if not isinstance(summary, dict):
        return None
    for field in ("createdAt", "updatedAt", "rootProfileId", "foregroundConversationId"):
        if not isinstance(summary.get(field), str):
            return None
    counts = summary.get("conversationMessageCounts")
    if not isinstance(counts, dict):
        return None
    for cid, cnt in counts.items():
        if not isinstance(cid, str) or not cid:
            return None
        if _safe_int(cnt, 0) is None:
            return None
    if "metadata" in summary and summary["metadata"] is not None and not isinstance(summary["metadata"], dict):
        return None
    return summary


def _manifest_shape(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    if _safe_int(value.get("indexVersion"), -_MAX_SAFE) is None:
        return None
    for section in ("session", "frontier", "index", "verification", "summary"):
        if not isinstance(value.get(section), dict):
            return None
    session = value["session"]
    frontier = value["frontier"]
    index = value["index"]
    verification = value["verification"]
    if not isinstance(session.get("sessionId"), str) or not session["sessionId"]:
        return None
    if _safe_int(session.get("schemaVersion"), 1) is None:
        return None
    if not _hex64(session.get("initializationCommitDigest")):
        return None
    if _safe_int(frontier.get("seq"), 1) is None or _safe_int(frontier.get("offset"), 1) is None:
        return None
    if not _hex64(frontier.get("lineDigest")):
        return None
    if _safe_int(frontier.get("sizeAtPublish"), 1) is None:
        return None
    if frontier.get("mtimeNs") is not None and not isinstance(frontier.get("mtimeNs"), str):
        return None
    if frontier.get("ctimeNs") is not None and not isinstance(frontier.get("ctimeNs"), str):
        return None
    if not _hex64(index.get("generation")) or not _hex64(index.get("sha256")):
        return None
    if _safe_int(index.get("bytes"), 1) is None:
        return None
    if not isinstance(verification.get("family"), str) or not _hex64(verification.get("stateDigest")):
        return None
    if _summary_shape(value["summary"]) is None:
        return None
    return value


def _timestamp_of(value: Any) -> str | None:
    return None if value is None else str(value)


def _first_line_digest(head: bytes) -> str | None:
    end = head.find(b"\n")
    if end < 0:
        return None
    return _sha256(head[:end + 1])


def _frontier_line_digest(window: bytes, window_start: int, frontier_offset: int) -> str | None:
    end = frontier_offset - window_start
    if end < 2 or end > len(window) or window[end - 1] != 0x0A:
        return None
    start = window.rfind(b"\n", 0, end - 1) + 1
    if end - start > _MAX_LINE_WINDOW:
        return None
    return _sha256(window[start:end])


def _binary_flag(flags: int) -> int:
    """Windows ``os.open`` is text unless ``O_BINARY`` is set."""
    return flags | getattr(os, "O_BINARY", 0)


def open_readonly_shared(path: str | Path) -> int:
    """Open a read-only ``CLOEXEC`` fd without blocking concurrent writers or deletion (incl. Windows share flags)."""
    path_str = os.fspath(path)
    if os.name == "nt":
        try:
            import ctypes
            import msvcrt

            GENERIC_READ = 0x80000000
            FILE_SHARE_ALL = 0x00000001 | 0x00000002 | 0x00000004
            OPEN_EXISTING = 3
            FILE_ATTRIBUTE_NORMAL = 0x80
            INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value
            CreateFileW = ctypes.windll.kernel32.CreateFileW
            CreateFileW.restype = ctypes.c_void_p
            handle = CreateFileW(
                str(path_str),
                GENERIC_READ,
                FILE_SHARE_ALL,
                None,
                OPEN_EXISTING,
                FILE_ATTRIBUTE_NORMAL,
                None,
            )
            if handle == INVALID_HANDLE_VALUE or handle is None:
                err = ctypes.get_last_error()
                if err in (2, 3):
                    raise FileNotFoundError(err, "file not found", str(path_str))
                raise OSError(err, "CreateFileW failed", str(path_str))
            fd = msvcrt.open_osfhandle(handle, os.O_RDONLY | getattr(os, "O_BINARY", 0))
            os.set_inheritable(fd, False)
            return fd
        except (ImportError, AttributeError):
            pass
    fd = os.open(path_str, _binary_flag(os.O_RDONLY))
    try:
        os.set_inheritable(fd, False)
    except OSError:
        os.close(fd)
        raise
    return fd


def _positioned_read(fd: int, length: int, offset: int, lock: threading.Lock | None = None) -> bytes:
    """Positioned read using ``os.pread`` on POSIX, falling back to locked ``lseek+read`` on Windows."""
    pread = getattr(os, "pread", None)
    if pread is not None:
        return pread(fd, length, offset)
    if lock is not None:
        with lock:
            os.lseek(fd, offset, os.SEEK_SET)
            return os.read(fd, length)
    os.lseek(fd, offset, os.SEEK_SET)
    return os.read(fd, length)


def read_window_fd(
    fd: int,
    start: int,
    length: int,
    *,
    limit_offset: int | None = None,
    lock: threading.Lock | None = None,
) -> bytes | None:
    """Read up to ``length`` bytes starting at ``start`` from a pinned fd, clamping/rejecting beyond ``limit_offset``."""
    if start < 0 or length < 0:
        return None
    if length == 0:
        return b""
    effective_len = length
    if limit_offset is not None:
        if start >= limit_offset:
            return b""
        effective_len = min(length, limit_offset - start)
    chunks: list[bytes] = []
    remaining = effective_len
    pos = start
    while remaining > 0:
        try:
            block = _positioned_read(fd, remaining, pos, lock)
        except OSError:
            return None
        if not block:
            break
        chunks.append(block)
        n = len(block)
        pos += n
        remaining -= n
    return b"".join(chunks)


def read_region_fd(
    fd: int,
    start: int,
    end: int,
    *,
    limit_offset: int | None = None,
    lock: threading.Lock | None = None,
) -> bytes | None:
    """Exact positioned read of ``[start, end)`` on a pinned fd. Refuses any read past ``limit_offset``."""
    if start < 0 or end < start:
        return None
    if limit_offset is not None and end > limit_offset:
        return None
    length = end - start
    if length == 0:
        return b""
    data = read_window_fd(fd, start, length, limit_offset=limit_offset, lock=lock)
    if data is None or len(data) != length:
        return None
    return data


def find_last_newline_offset(
    fd: int,
    size: int,
    *,
    lock: threading.Lock | None = None,
    chunk_size: int = 65536,
) -> int:
    """Return byte offset immediately after the last ``\\n`` in ``[0, size)`` without reading the full file."""
    if size <= 0:
        return 0
    end = size
    while end > 0:
        start = max(0, end - chunk_size)
        chunk = read_region_fd(fd, start, end, lock=lock)
        if chunk is None:
            return 0
        pos = chunk.rfind(b"\n")
        if pos >= 0:
            return start + pos + 1
        end = start
    return 0


def read_first_line_fd(
    fd: int,
    limit_offset: int,
    *,
    lock: threading.Lock | None = None,
) -> bytes | None:
    """Read only line 1 (up to ``_MAX_LINE_WINDOW`` bytes, within ``limit_offset``) from a pinned fd."""
    if limit_offset <= 0:
        return None
    want = min(limit_offset, _MAX_LINE_WINDOW)
    head = read_window_fd(fd, 0, want, limit_offset=limit_offset, lock=lock)
    if not head:
        return None
    nl = head.find(b"\n")
    if nl < 0:
        return None
    return head[:nl + 1]


def _read_window(journal_path: str | Path, start: int, length: int) -> bytes | None:
    try:
        fd = open_readonly_shared(journal_path)
    except OSError:
        return None
    try:
        chunks: list[bytes] = []
        remaining = length
        while remaining:
            try:
                block = _positioned_read(fd, remaining, start + (length - remaining))
            except OSError:
                return None
            if not block:
                break
            chunks.append(block)
            remaining -= len(block)
        return b"".join(chunks)
    finally:
        os.close(fd)


def _head_digest(
    journal_path: str | Path,
    from_data: bytes | None,
    *,
    fd: int | None = None,
    limit_offset: int | None = None,
    fd_lock: threading.Lock | None = None,
) -> str | None:
    if from_data is not None:
        return _first_line_digest(from_data[:_MAX_LINE_WINDOW])
    if fd is not None:
        head = read_window_fd(fd, 0, _MAX_LINE_WINDOW, limit_offset=limit_offset, lock=fd_lock)
        return None if head is None else _first_line_digest(head)
    head = _read_window(journal_path, 0, _MAX_LINE_WINDOW)
    return None if head is None else _first_line_digest(head)


def observe_source(
    journal_path: str | Path,
    from_data: bytes | None = None,
    *,
    fd: int | None = None,
    limit_offset: int | None = None,
    fd_lock: threading.Lock | None = None,
) -> dict[str, Any]:
    """Journal stat plus the first-line digest (pinned fd avoids reopening by path)."""
    size = 0
    mtime_ns = None
    ctime_ns = None
    try:
        st = os.fstat(fd) if fd is not None else os.stat(journal_path)
        size = st.st_size
        mtime_ns = st.st_mtime_ns
        ctime_ns = None if os.name == "nt" else st.st_ctime_ns
    except OSError:
        pass
    effective_size = min(size, limit_offset) if limit_offset is not None else size
    return {
        "stat": {
            "size": effective_size,
            "rawSize": size,
            "mtimeNs": mtime_ns,
            "ctimeNs": ctime_ns,
        },
        "initializationCommitDigest": _head_digest(
            journal_path,
            from_data,
            fd=fd,
            limit_offset=limit_offset,
            fd_lock=fd_lock,
        ),
    }


def _reject(reason: str) -> dict[str, Any]:
    return {"kind": "reject", "reason": reason}


def _rows_aligned(rows: list[dict[str, Any]], manifest: dict[str, Any]) -> bool:
    frontier_seq = manifest["frontier"]["seq"]
    if frontier_seq < 1 or frontier_seq > len(rows):
        return False
    offset = 0
    for index in range(frontier_seq):
        row = rows[index]
        if row["seq"] != index + 1 or row["offset"] != offset:
            return False
        offset += row["length"]
    if rows[0]["digest"] != manifest["session"]["initializationCommitDigest"]:
        return False
    frontier = rows[frontier_seq - 1]
    return offset == manifest["frontier"]["offset"] and frontier["digest"] == manifest["frontier"]["lineDigest"]


def _stat_signals_reject_reason(observation: dict[str, Any], manifest: dict[str, Any]) -> str | None:
    """Cross-platform timestamp check when file size equals frontier offset.

    On POSIX checks both ``mtimeNs`` and ``ctimeNs`` (when present). On Windows or
    when ``ctimeNs`` is ``None`` on either side, checks ``mtimeNs`` only so missing
    ``ctimeNs`` never causes permanent slow-path fallback.
    """
    obs_m = observation.get("mtimeNs")
    pub_m = manifest["frontier"].get("mtimeNs")
    if obs_m is not None or pub_m is not None:
        if obs_m is None or pub_m is None or str(obs_m) != pub_m:
            return MTIME_CHANGED
    if os.name != "nt":
        obs_c = observation.get("ctimeNs")
        pub_c = manifest["frontier"].get("ctimeNs")
        if obs_c is not None and pub_c is not None:
            if str(obs_c) != pub_c:
                return CTIME_CHANGED
    return None


def _classify_once(
    journal_path: str | Path,
    observation: dict[str, Any],
    *,
    verify_index: bool,
    stat_signals: bool,
    from_data: bytes | None,
    index_dir: str | Path | None,
    session_id: str | None,
    fd: int | None,
    limit_offset: int | None,
    fd_lock: threading.Lock | None,
) -> dict[str, Any]:
    resolved_index_dir = index_directory_for(journal_path, index_dir)
    manifest_path = os.path.join(resolved_index_dir, "manifest.json")
    try:
        parsed = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
        manifest = _manifest_shape(parsed)
        if manifest is None:
            raise ValueError("manifest shape")
    except FileNotFoundError:
        return _reject(NO_MANIFEST)
    except (OSError, ValueError, UnicodeError):
        return _reject(MALFORMED_MANIFEST)

    if (
        manifest["indexVersion"] != INDEX_VERSION
        or manifest["verification"]["family"] != VALIDATION_FAMILY
    ):
        return _reject(UNSUPPORTED_VERSION)
    if manifest["session"]["schemaVersion"] != SESSION_SCHEMA_VERSION:
        return _reject(SCHEMA_MISMATCH)

    identity = source_identity_of(journal_path, session_id=session_id)
    if manifest["session"]["sessionId"] != identity["sessionId"]:
        return _reject(SESSION_MISMATCH)

    observed_size = observation["size"]
    if observed_size < manifest["frontier"]["offset"]:
        return _reject(FRONTIER_BEYOND_FILE)

    frontier_offset = manifest["frontier"]["offset"]
    if from_data is not None:
        frontier_digest = _frontier_line_digest(from_data, 0, frontier_offset)
    elif fd is not None:
        window_start = max(0, frontier_offset - _MAX_LINE_WINDOW)
        window = read_window_fd(
            fd,
            window_start,
            frontier_offset - window_start,
            limit_offset=limit_offset,
            lock=fd_lock,
        )
        frontier_digest = (
            None
            if window is None
            else _frontier_line_digest(window, window_start, frontier_offset)
        )
    else:
        window_start = max(0, frontier_offset - _MAX_LINE_WINDOW)
        window = _read_window(journal_path, window_start, frontier_offset - window_start)
        frontier_digest = (
            None
            if window is None
            else _frontier_line_digest(window, window_start, frontier_offset)
        )
    if frontier_digest is None or frontier_digest != manifest["frontier"]["lineDigest"]:
        return _reject(FRONTIER_LINE_MISMATCH)

    initialization = _head_digest(
        journal_path,
        from_data,
        fd=fd,
        limit_offset=limit_offset,
        fd_lock=fd_lock,
    )
    if initialization is None or initialization != manifest["session"]["initializationCommitDigest"]:
        return _reject(INITIALIZATION_MISMATCH)

    raw_size = observation.get("rawSize", observed_size)
    if stat_signals and raw_size == frontier_offset and observed_size == frontier_offset:
        ts_reason = _stat_signals_reject_reason(observation, manifest)
        if ts_reason is not None:
            return _reject(ts_reason)

    rows = None
    if verify_index:
        generation_path = os.path.join(
            resolved_index_dir, "g", manifest["index"]["generation"] + ".idx"
        )
        try:
            data = Path(generation_path).read_bytes()
        except FileNotFoundError:
            return _reject(GENERATION_MISSING)
        except OSError:
            return _reject(GENERATION_MISSING)
        if len(data) != manifest["index"]["bytes"] or _sha256(data) != manifest["index"]["sha256"]:
            return _reject(GENERATION_DIGEST_MISMATCH)
        try:
            rows = parse_generation(data)
        except (ValueError, UnicodeError):
            return _reject(GENERATION_MALFORMED)
        if not _rows_aligned(rows, manifest):
            return _reject(GENERATION_MALFORMED)
        if fold_rows_latest(rows, manifest["frontier"]["seq"]) != manifest["verification"]["stateDigest"]:
            return _reject(STATE_DIGEST_MISMATCH)

    verdict: dict[str, Any] = {
        "kind": "accept",
        "tailCandidate": observed_size > frontier_offset,
        "frontierSeq": manifest["frontier"]["seq"],
        "frontierOffset": frontier_offset,
        "manifest": manifest,
    }
    if rows is not None:
        verdict["rows"] = rows
    return verdict


def classify_source(
    journal_path: str | Path,
    observation: dict[str, Any],
    *,
    verify_index: bool = False,
    stat_signals: bool = False,
    from_data: bytes | None = None,
    index_dir: str | Path | None = None,
    session_id: str | None = None,
    fd: int | None = None,
    limit_offset: int | None = None,
    fd_lock: threading.Lock | None = None,
    retry_on_generation_missing: int = 0,
) -> dict[str, Any]:
    """Validate whether the sidecar may be trusted, with optional bounded retry on ``GENERATION_MISSING``."""
    attempts = 1 + max(0, int(retry_on_generation_missing))
    verdict: dict[str, Any] = _reject(NO_MANIFEST)
    for attempt in range(attempts):
        verdict = _classify_once(
            journal_path,
            observation,
            verify_index=verify_index,
            stat_signals=stat_signals,
            from_data=from_data,
            index_dir=index_dir,
            session_id=session_id,
            fd=fd,
            limit_offset=limit_offset,
            fd_lock=fd_lock,
        )
        if verdict["kind"] == "accept" or verdict.get("reason") != GENERATION_MISSING:
            return verdict
        if attempt + 1 >= attempts:
            return verdict
    return verdict


def _rows_cover_prefix(rows: list[dict[str, Any]]) -> bool:
    offset = 0
    for index, row in enumerate(rows):
        if row["seq"] != index + 1 or row["offset"] != offset:
            return False
        offset += row["length"]
    return True


def build_manifest(
    *,
    journal_path: str | Path,
    rows: list[dict[str, Any]],
    generation_bytes: bytes,
    stat: dict[str, Any],
    summary: dict[str, Any],
    session_id: str | None = None,
) -> dict[str, Any]:
    """Manifest of one index v10 publication. ``stat.size`` must equal the frontier end."""
    if not rows or len(rows) != rows[-1]["seq"] or not _rows_cover_prefix(rows):
        raise ValueError("publication rows must cover 1..seq from offset 0")
    last = rows[-1]
    if stat["size"] != last["offset"] + last["length"]:
        raise ValueError("journal size moved during publication")
    if _summary_shape(summary) is None:
        raise ValueError("invalid manifest summary shape")
    generation = _sha256(generation_bytes)
    identity = source_identity_of(journal_path, session_id=session_id)
    return {
        "indexVersion": INDEX_VERSION,
        "session": {
            "sessionId": identity["sessionId"],
            "schemaVersion": SESSION_SCHEMA_VERSION,
            "initializationCommitDigest": rows[0]["digest"],
        },
        "frontier": {
            "seq": last["seq"],
            "offset": last["offset"] + last["length"],
            "lineDigest": last["digest"],
            "sizeAtPublish": stat["size"],
            "mtimeNs": _timestamp_of(stat["mtimeNs"]),
            "ctimeNs": _timestamp_of(stat["ctimeNs"]),
        },
        "index": {
            "generation": generation,
            "sha256": generation,
            "bytes": len(generation_bytes),
        },
        "verification": {
            "family": VALIDATION_FAMILY,
            "stateDigest": fold_rows_latest(rows, last["seq"]),
        },
        "summary": summary,
    }


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        view = view[written:]


def _fsync_directory(path: str) -> None:
    """POSIX directory entry durability. Windows has no equivalent fsync."""
    if os.name == "nt":
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_generation_file(index_dir: str, generation: str, data: bytes) -> None:
    """Content-addressed generation. Reuses an intact existing file; atomically replaces if tampered."""
    directory = os.path.join(index_dir, "g")
    os.makedirs(directory, exist_ok=True)
    target = os.path.join(directory, generation + ".idx")
    try:
        fd = os.open(target, _binary_flag(os.O_CREAT | os.O_EXCL | os.O_WRONLY))
    except FileExistsError:
        if not (_hex64(generation) and _sha256(data) == generation):
            return
        try:
            existing = Path(target).read_bytes()
            if len(existing) == len(data) and _sha256(existing) == generation:
                return
        except OSError:
            pass
        tmp = os.path.join(directory, f".{generation}.{os.getpid()}.tmp")
        fd = os.open(tmp, _binary_flag(os.O_CREAT | os.O_TRUNC | os.O_WRONLY))
        try:
            _write_all(fd, data)
            os.fsync(fd)
        except BaseException:
            os.close(fd)
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        os.close(fd)
        os.replace(tmp, target)
        _fsync_directory(directory)
        return
    try:
        _write_all(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    _fsync_directory(directory)


def publish_manifest_file(index_dir: str, manifest: dict[str, Any]) -> None:
    """``manifest.json.tmp``, fsync, same-directory rename, fsync the directory."""
    os.makedirs(index_dir, exist_ok=True)
    temporary = os.path.join(index_dir, "manifest.json.tmp")
    payload = canonical_json(manifest).encode("utf-8")
    fd = os.open(temporary, _binary_flag(os.O_CREAT | os.O_TRUNC | os.O_WRONLY))
    try:
        _write_all(fd, payload)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(temporary, os.path.join(index_dir, "manifest.json"))
    _fsync_directory(index_dir)


def cleanup_generations(
    index_dir: str,
    keep: str,
    *,
    previous: str | None = None,
    keep_count: int = RETAIN_GENERATIONS,
) -> None:
    """Retain the latest ``keep_count`` (default 2) generations to protect concurrent read-only openers."""
    directory = os.path.join(index_dir, "g")
    try:
        entries = os.listdir(directory)
    except OSError:
        return

    kept: set[str] = {keep + ".idx"}
    if previous is not None and previous != keep and len(kept) < keep_count:
        prev_name = previous + ".idx"
        if prev_name in entries:
            kept.add(prev_name)

    others: list[tuple[int, str]] = []
    for entry in entries:
        if entry in kept:
            continue
        if not entry.endswith(".idx"):
            others.append((-1, entry))
            continue
        try:
            st = os.stat(os.path.join(directory, entry))
            others.append((st.st_mtime_ns, entry))
        except OSError:
            others.append((0, entry))

    others.sort(key=lambda item: (item[0], item[1]), reverse=True)
    idx_others = [entry for mtime, entry in others if mtime >= 0 and entry.endswith(".idx")]
    for entry in idx_others:
        if len(kept) >= keep_count:
            break
        kept.add(entry)

    for entry in entries:
        if entry in kept:
            continue
        try:
            os.unlink(os.path.join(directory, entry))
        except OSError:
            pass


def read_region(journal_path: str | Path, start: int, end: int) -> bytes | None:
    """Positioned read of one byte range by path. None when the range cannot be read."""
    length = end - start
    if length <= 0:
        return b""
    data = _read_window(journal_path, start, length)
    if data is None or len(data) != length:
        return None
    return data
