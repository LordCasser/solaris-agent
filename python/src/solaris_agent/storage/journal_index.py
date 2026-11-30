"""Derived publication sidecar for one journal.

The JSONL file stays the only authority. ``<stem>.index/`` is a rebuildable
derivative: one immutable generation file per publication, plus the single
replaced ``manifest.json``. A missing or mismatched sidecar is discarded as a
whole. This module is storage-internal and is not re-exported from the package.
"""

import hashlib
import json
import os
from pathlib import Path

INDEX_VERSION = 1
VALIDATION_FAMILY = "journal-dense-v1"
PUBLISH_PENDING_BYTES = 1024 * 1024
PUBLISH_PENDING_BATCHES = 128

_MAX_SAFE = 2**53 - 1
_MAX_LINE_WINDOW = 1024 * 1024 + 1
_HEX = set("0123456789abcdef")

NO_MANIFEST = "no-manifest"
MALFORMED_MANIFEST = "malformed-manifest"
UNSUPPORTED_VERSION = "unsupported-version"
SESSION_MISMATCH = "session-mismatch"
CHANNEL_MISMATCH = "channel-mismatch"
INITIALIZATION_MISMATCH = "initialization-mismatch"
FRONTIER_BEYOND_FILE = "frontier-beyond-file"
FRONTIER_LINE_MISMATCH = "frontier-line-mismatch"
MTIME_CHANGED = "mtime-changed"
CTIME_CHANGED = "ctime-changed"
GENERATION_MISSING = "generation-missing"
GENERATION_DIGEST_MISMATCH = "generation-digest-mismatch"
GENERATION_MALFORMED = "generation-malformed"
STATE_DIGEST_MISMATCH = "state-digest-mismatch"


def canonical_json(value) -> str:
    """TS ``canonicalJson``: sorted keys, no whitespace, JS number spelling.

    Booleans stay ``true``/``false``. Integral floats spell like JS ``String``
    (``1.0`` is ``1``). A non-finite number is not JSON data.
    """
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


def _hex64(value) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(char in _HEX for char in value)


def _safe_int(value, minimum: int) -> int | None:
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


def index_directory_for(journal_path, index_dir=None) -> str:
    """The derived index directory for one journal file."""
    if index_dir is not None:
        return str(index_dir)
    path = str(journal_path)
    if path.endswith(".jsonl"):
        return path[:-len(".jsonl")] + ".index"
    return path + ".index"


def source_identity_of(
    journal_path,
    session_id: str | None = None,
    channel: str | None = None,
) -> dict:
    """Session identity using explicit ``session_id``/``channel`` when supplied."""
    path = Path(journal_path)
    return {
        "channel": path.parent.name if channel is None else channel,
        "sessionId": path.stem if session_id is None else session_id,
    }


def value_digest_of(value) -> str:
    """sha256 of one committed logical value's canonical JSON."""
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def fold_state_digest(entries) -> str:
    """sha256 of ``id\\tvalueDigest\\n`` lines sorted by id."""
    ordered = sorted(entries, key=lambda item: item[0])
    digest = hashlib.sha256()
    for identifier, value_digest in ordered:
        digest.update(f"{identifier}\t{value_digest}\n".encode("utf-8"))
    return digest.hexdigest()


def fold_rows_latest(rows, through_seq: int) -> str:
    """Latest value digest per id across rows through ``through_seq``."""
    latest = {}
    for row in rows:
        if row["seq"] > through_seq:
            continue
        for identifier, digest in row["ids"].items():
            latest[identifier] = digest
    return fold_state_digest(latest.items())


def state_digest_of_records(records) -> str:
    """Fold of a journal's live records — the manifest fold at its frontier."""
    return fold_state_digest(
        (identifier, value_digest_of(value)) for identifier, value in records.items())


def serialize_rows(rows) -> bytes:
    """One compact JSON object per row, insertion order, trailing newline."""
    lines = []
    for row in rows:
        lines.append(json.dumps(
            {"seq": row["seq"], "offset": row["offset"], "length": row["length"],
             "digest": row["digest"], "ids": row["ids"]},
            ensure_ascii=False, separators=(",", ":")))
    return ("\n".join(lines) + "\n").encode("utf-8")


def parse_generation(data: bytes) -> list:
    """Parse generation bytes. Any shape deviation raises."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("generation encoding") from None
    if not text or not text.endswith("\n"):
        raise ValueError("generation must end with a newline")
    rows = []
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
        ids = row.get("ids")
        if not isinstance(ids, dict):
            raise ValueError("row ids")
        copied = {}
        for identifier, digest in ids.items():
            if not isinstance(identifier, str) or not identifier or not _hex64(digest):
                raise ValueError("row id digest")
            copied[identifier] = digest
        rows.append({"seq": seq, "offset": offset, "length": length,
                     "digest": row["digest"], "ids": copied})
    return rows


def _manifest_shape(value) -> dict | None:
    if not isinstance(value, dict):
        return None
    if _safe_int(value.get("indexVersion"), -_MAX_SAFE) is None:
        return None
    for section in ("session", "frontier", "index", "verification"):
        if not isinstance(value.get(section), dict):
            return None
    session = value["session"]
    frontier = value["frontier"]
    index = value["index"]
    verification = value["verification"]
    if not isinstance(session.get("channel"), str) or not isinstance(session.get("sessionId"), str):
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
    return value


def _timestamp_of(value) -> str | None:
    return None if value is None else str(value)


def _same_timestamp(observed, published) -> bool:
    if observed is None or published is None:
        return False
    return str(observed) == published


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


def _positioned_read(fd: int, length: int, offset: int) -> bytes:
    """One window owns this fd, so seek/read matches ``pread`` here.

    POSIX keeps ``pread``. Windows has no ``pread``; the fallback must not
    share the descriptor with another reader.
    """
    pread = getattr(os, "pread", None)
    if pread is not None:
        return pread(fd, length, offset)
    os.lseek(fd, offset, os.SEEK_SET)
    return os.read(fd, length)


def _read_window(journal_path, start: int, length: int) -> bytes | None:
    try:
        fd = os.open(journal_path, _binary_flag(os.O_RDONLY))
    except OSError:
        return None
    try:
        chunks = []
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


def _head_digest(journal_path, from_data: bytes | None) -> str | None:
    if from_data is not None:
        return _first_line_digest(from_data[:_MAX_LINE_WINDOW])
    head = _read_window(journal_path, 0, _MAX_LINE_WINDOW)
    return None if head is None else _first_line_digest(head)


def observe_source(journal_path, from_data: bytes | None = None) -> dict:
    """Journal stat plus the first-line digest. ``from_data`` skips a re-read."""
    size = 0
    mtime_ns = None
    ctime_ns = None
    try:
        stat = os.stat(journal_path)
        size = stat.st_size
        mtime_ns = stat.st_mtime_ns
        ctime_ns = stat.st_ctime_ns
    except OSError:
        pass
    return {
        "stat": {"size": size, "mtimeNs": mtime_ns, "ctimeNs": ctime_ns},
        "initializationCommitDigest": _head_digest(journal_path, from_data),
    }


def _reject(reason: str) -> dict:
    return {"kind": "reject", "reason": reason}


def _rows_aligned(rows, manifest) -> bool:
    frontier_seq = manifest["frontier"]["seq"]
    if frontier_seq > len(rows):
        return False
    offset = 0
    for index in range(frontier_seq):
        row = rows[index]
        if row["seq"] != index + 1 or row["offset"] != offset:
            return False
        offset += row["length"]
    frontier = rows[frontier_seq - 1]
    return offset == manifest["frontier"]["offset"] and frontier["digest"] == manifest["frontier"]["lineDigest"]


def classify_source(journal_path, observation: dict, *, verify_index=False,
                    stat_signals=False, logged_channel=None,
                    from_data: bytes | None = None,
                    index_dir=None, session_id: str | None = None,
                    channel: str | None = None) -> dict:
    """Whether the sidecar may be trusted for the observed journal.

    Every reject reason discards the candidate as a whole. Stat timestamps are
    a same-length mismatch signal only; the frontier line digest is the hit.
    Inode is not part of the binding.
    """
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
    if (manifest["indexVersion"] != INDEX_VERSION
            or manifest["verification"]["family"] != VALIDATION_FAMILY):
        return _reject(UNSUPPORTED_VERSION)
    identity = source_identity_of(journal_path, session_id=session_id, channel=channel)
    if (manifest["session"]["channel"] != identity["channel"]
            or manifest["session"]["sessionId"] != identity["sessionId"]):
        return _reject(SESSION_MISMATCH)
    if logged_channel is not None and manifest["session"]["channel"] != logged_channel:
        return _reject(CHANNEL_MISMATCH)
    if observation["size"] < manifest["frontier"]["offset"]:
        return _reject(FRONTIER_BEYOND_FILE)
    if from_data is not None:
        frontier_digest = _frontier_line_digest(from_data, 0, manifest["frontier"]["offset"])
    else:
        window_start = max(0, manifest["frontier"]["offset"] - _MAX_LINE_WINDOW)
        window = _read_window(
            journal_path, window_start, manifest["frontier"]["offset"] - window_start)
        frontier_digest = None if window is None else _frontier_line_digest(
            window, window_start, manifest["frontier"]["offset"])
    if frontier_digest is None or frontier_digest != manifest["frontier"]["lineDigest"]:
        return _reject(FRONTIER_LINE_MISMATCH)
    initialization = _head_digest(journal_path, from_data)
    if initialization is None or initialization != manifest["session"]["initializationCommitDigest"]:
        return _reject(INITIALIZATION_MISMATCH)
    if observation["size"] == manifest["frontier"]["offset"] and stat_signals:
        if not _same_timestamp(observation["mtimeNs"], manifest["frontier"]["mtimeNs"]):
            return _reject(MTIME_CHANGED)
        if not _same_timestamp(observation["ctimeNs"], manifest["frontier"]["ctimeNs"]):
            return _reject(CTIME_CHANGED)
    rows = None
    if verify_index:
        generation_path = os.path.join(
            resolved_index_dir, "g", manifest["index"]["generation"] + ".idx")
        try:
            data = Path(generation_path).read_bytes()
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
    verdict = {
        "kind": "accept",
        "tailCandidate": observation["size"] > manifest["frontier"]["offset"],
        "frontierSeq": manifest["frontier"]["seq"],
        "frontierOffset": manifest["frontier"]["offset"],
        "manifest": manifest,
    }
    if rows is not None:
        verdict["rows"] = rows
    return verdict


def _rows_cover_prefix(rows) -> bool:
    offset = 0
    for index, row in enumerate(rows):
        if row["seq"] != index + 1 or row["offset"] != offset:
            return False
        offset += row["length"]
    return True


def build_manifest(*, journal_path, rows, generation_bytes: bytes, stat: dict,
                   session_id: str | None = None, channel: str | None = None) -> dict:
    """Manifest of one publication. ``stat.size`` must equal the frontier end."""
    if not rows or len(rows) != rows[-1]["seq"] or not _rows_cover_prefix(rows):
        raise ValueError("publication rows must cover 1..seq from offset 0")
    last = rows[-1]
    if stat["size"] != last["offset"] + last["length"]:
        raise ValueError("journal size moved during publication")
    generation = _sha256(generation_bytes)
    identity = source_identity_of(journal_path, session_id=session_id, channel=channel)
    return {
        "indexVersion": INDEX_VERSION,
        "session": {
            "channel": identity["channel"],
            "sessionId": identity["sessionId"],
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
        "index": {"generation": generation, "sha256": generation, "bytes": len(generation_bytes)},
        "verification": {
            "family": VALIDATION_FAMILY,
            "stateDigest": fold_rows_latest(rows, last["seq"]),
        },
    }


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        view = view[written:]


def _fsync_directory(path: str) -> None:
    """POSIX directory entry durability. Windows has no equivalent fsync.

    The sidecar is disposable. A crash may drop the directory entry; readers
    then rebuild from the journal. POSIX still syncs the directory. The
    authoritative journal fsync is unchanged.
    """
    if os.name == "nt":
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_generation_file(index_dir: str, generation: str, data: bytes) -> None:
    """Content-addressed generation. An existing same-name file is reused."""
    directory = os.path.join(index_dir, "g")
    os.makedirs(directory, exist_ok=True)
    target = os.path.join(directory, generation + ".idx")
    try:
        fd = os.open(target, _binary_flag(os.O_CREAT | os.O_EXCL | os.O_WRONLY))
    except FileExistsError:
        return
    try:
        _write_all(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    _fsync_directory(directory)


def publish_manifest_file(index_dir: str, manifest: dict) -> None:
    """``manifest.json.tmp``, fsync, same-directory rename, fsync the directory.

    Directory fsync is omitted on Windows. A failed replace leaves the previous
    ``manifest.json``. Callers still accept the sidecar only after hash and
    manifest checks; a missing or damaged index falls back to the journal.
    """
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


def cleanup_generations(index_dir: str, keep: str) -> None:
    """Drop generations the renamed manifest no longer references. Best effort."""
    directory = os.path.join(index_dir, "g")
    try:
        entries = os.listdir(directory)
    except OSError:
        return
    kept = keep + ".idx"
    for entry in entries:
        if entry == kept:
            continue
        try:
            os.unlink(os.path.join(directory, entry))
        except OSError:
            pass


def read_region(journal_path, start: int, end: int) -> bytes | None:
    """Positioned read of one byte range. None when the range cannot be read."""
    length = end - start
    if length <= 0:
        return b""
    data = _read_window(journal_path, start, length)
    if data is None or len(data) != length:
        return None
    return data
