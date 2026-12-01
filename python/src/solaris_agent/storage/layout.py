"""Declarative storage layout, neutral lock naming, and explicit per-session paths."""

from dataclasses import dataclass
import os
from pathlib import Path
import re
from typing import Any, Literal

from ..errors import ServiceError

StorageLockScope = Literal["volume", "session"]
StorageLayoutMode = Literal["per-session-dir", "flat"]

DEFAULT_LOCK_FILE = ".lock"
DEFAULT_SESSIONS_DIR = "sessions"
DEFAULT_JOURNAL_FILE = "journal.jsonl"
SKILL_BLOBS_DIR = ".skill-blobs"

_SESSION_ID_SHAPE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_RESERVED_PER_SESSION_NAMES = frozenset({"artifacts", "index", "skills.json"})
_RESERVED_FLAT_LOCK_SUFFIXES = (".jsonl", ".artifacts", ".index", ".skills.json")
_SKILL_BLOBS_LOCK_COLLISIONS = frozenset({
    SKILL_BLOBS_DIR,
    f"{SKILL_BLOBS_DIR}-journal",
    f"{SKILL_BLOBS_DIR}-wal",
    f"{SKILL_BLOBS_DIR}-shm",
})
_WINDOWS_ILLEGAL_CHARS = frozenset('<>:"|?*')
_WINDOWS_RESERVED_DEVICES = frozenset({
    "con",
    "prn",
    "aux",
    "nul",
    *(f"com{i}" for i in range(1, 10)),
    *(f"lpt{i}" for i in range(1, 10)),
})
_ALLOWED_DICT_KEYS = frozenset({
    "lock_scope",
    "lockScope",
    "lock_file",
    "lockFile",
    "layout",
    "sessions_dir",
    "sessionsDir",
    "journal_file",
    "journalFile",
})
_ALIAS_PAIRS = (
    ("lock_scope", "lockScope"),
    ("lock_file", "lockFile"),
    ("sessions_dir", "sessionsDir"),
    ("journal_file", "journalFile"),
)


@dataclass(frozen=True)
class StorageOptions:
    """Declarative storage configuration for ``create_agent_server``."""

    lock_scope: StorageLockScope = "volume"
    lock_file: str = DEFAULT_LOCK_FILE
    layout: StorageLayoutMode = "per-session-dir"
    sessions_dir: str = DEFAULT_SESSIONS_DIR
    journal_file: str = DEFAULT_JOURNAL_FILE


@dataclass(frozen=True)
class SessionPaths:
    """Explicit on-disk paths for a single session under the configured layout."""

    session_id: str
    layout: StorageLayoutMode
    session_dir: Path | None
    journal_path: Path
    artifacts_dir: Path
    index_dir: Path
    skills_path: Path
    lock_dir: Path
    lock_file: str
    lock_path: Path


def _has_control_chars(value: str) -> bool:
    return any(ord(ch) < 0x20 or 0x7F <= ord(ch) <= 0x9F for ch in value)


def _invalid_config(field: str, reason: str | None = None) -> ServiceError:
    details: dict[str, Any] = {"field": field}
    if reason is not None:
        details["reason"] = reason
    return ServiceError("invalid-server-config", 400, details)


def _validate_path_segment(value: str, field: str) -> str:
    if not value or value in (".", ".."):
        raise _invalid_config(field)
    if value != value.strip() or not value.strip():
        raise _invalid_config(field)
    if value.endswith("."):
        raise _invalid_config(field)
    if (
        "/" in value
        or "\\" in value
        or "\0" in value
        or _has_control_chars(value)
        or any(ch in _WINDOWS_ILLEGAL_CHARS for ch in value)
    ):
        raise _invalid_config(field)
    base_name = value.split(".", 1)[0].rstrip().lower()
    if base_name in _WINDOWS_RESERVED_DEVICES:
        raise _invalid_config(field, "reserved-device-name")
    return value


def _validate_single_filename(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value or len(value.encode("utf-8")) > 128:
        raise _invalid_config(field)
    return _validate_path_segment(value, field)


def _validate_relative_subdir(value: Any, field: str) -> str:
    if not isinstance(value, str) or len(value.encode("utf-8")) > 256:
        raise _invalid_config(field)
    if not value:
        return ""
    if (
        value.startswith("/")
        or value.endswith("/")
        or "\\" in value
        or "\0" in value
        or _has_control_chars(value)
    ):
        raise _invalid_config(field)
    for segment in value.split("/"):
        _validate_path_segment(segment, field)
    return value


def resolve_storage_options(raw: StorageOptions | dict[str, Any] | None) -> StorageOptions:
    """Validate and normalize optional declarative ``storage`` configuration."""
    if raw is None:
        return StorageOptions()

    if isinstance(raw, StorageOptions):
        raw_lock_scope: Any = raw.lock_scope
        raw_lock_file: Any = raw.lock_file
        raw_layout: Any = raw.layout
        raw_sessions_dir: Any = raw.sessions_dir
        raw_journal_file: Any = raw.journal_file
        has_journal_file = True
    elif isinstance(raw, dict):
        unknown = set(raw) - _ALLOWED_DICT_KEYS
        if unknown:
            raise ServiceError(
                "invalid-server-config",
                400,
                {"field": "storage", "unknownFields": sorted(unknown)},
            )
        for snake, camel in _ALIAS_PAIRS:
            if snake in raw and camel in raw:
                raise _invalid_config(f"storage.{camel}", "duplicate-key-spelling")

        def _pick(snake: str, camel: str, default: Any) -> tuple[Any, bool]:
            if snake in raw:
                return raw[snake], True
            if camel in raw:
                return raw[camel], True
            return default, False

        raw_lock_scope, _ = _pick("lock_scope", "lockScope", "volume")
        raw_lock_file, _ = _pick("lock_file", "lockFile", DEFAULT_LOCK_FILE)
        raw_layout = raw["layout"] if "layout" in raw else "per-session-dir"
        raw_sessions_dir, _ = _pick("sessions_dir", "sessionsDir", DEFAULT_SESSIONS_DIR)
        raw_journal_file, has_journal_file = _pick(
            "journal_file", "journalFile", DEFAULT_JOURNAL_FILE
        )
    else:
        raise _invalid_config("storage")

    if raw_lock_scope not in ("volume", "session"):
        raise _invalid_config("storage.lockScope")
    lock_scope: StorageLockScope = raw_lock_scope

    if raw_layout not in ("per-session-dir", "flat"):
        raise _invalid_config("storage.layout")
    layout: StorageLayoutMode = raw_layout

    lock_file = _validate_single_filename(raw_lock_file, "storage.lockFile")
    sessions_dir = _validate_relative_subdir(raw_sessions_dir, "storage.sessionsDir")

    journal_file = DEFAULT_JOURNAL_FILE
    if has_journal_file:
        validated = _validate_single_filename(raw_journal_file, "storage.journalFile")
        if (
            not validated.endswith(".jsonl")
            or len(validated) <= len(".jsonl")
            or validated.startswith(".")
        ):
            raise _invalid_config("storage.journalFile")
        if layout == "flat" and validated != DEFAULT_JOURNAL_FILE:
            raise _invalid_config(
                "storage.journalFile", "journalFile-unsupported-in-flat-layout"
            )
        journal_file = validated

    lock_lower = lock_file.lower()
    journal_lower = journal_file.lower()

    # Reject collisions with volume-level CAS skill blob store `.skill-blobs` and SQLite sidecars
    # under BOTH `volume` and `session` lock scopes.
    if sessions_dir and sessions_dir.split("/", 1)[0].lower() == SKILL_BLOBS_DIR:
        raise _invalid_config("storage.sessionsDir", "conflicts-with-skill-blobs")
    if lock_lower in _SKILL_BLOBS_LOCK_COLLISIONS:
        raise _invalid_config("storage.lockFile", "conflicts-with-skill-blobs")
    if (
        f"{lock_lower}-journal" == SKILL_BLOBS_DIR
        or f"{lock_lower}-wal" == SKILL_BLOBS_DIR
        or f"{lock_lower}-shm" == SKILL_BLOBS_DIR
    ):
        raise _invalid_config("storage.lockFile", "conflicts-with-skill-blobs")

    # Reject case-insensitive lock_file collisions with session data layout entries.
    if layout == "per-session-dir":
        if journal_lower in _RESERVED_PER_SESSION_NAMES:
            raise _invalid_config("storage.journalFile", "reserved-name")
        if lock_scope == "session" and (
            lock_lower in _RESERVED_PER_SESSION_NAMES or lock_lower == journal_lower
        ):
            raise _invalid_config("storage.lockFile", "reserved-name")
    else:
        flat_suffix_lower = lock_lower if lock_lower.startswith(".") else f".{lock_lower}"
        if lock_scope == "session" and any(
            flat_suffix_lower.endswith(sfx) for sfx in _RESERVED_FLAT_LOCK_SUFFIXES
        ):
            raise _invalid_config("storage.lockFile", "reserved-name")

    if lock_scope == "volume":
        if sessions_dir:
            first_segment_lower = sessions_dir.split("/", 1)[0].lower()
            if first_segment_lower in (
                lock_lower,
                f"{lock_lower}-journal",
                f"{lock_lower}-wal",
                f"{lock_lower}-shm",
            ):
                raise _invalid_config("storage.lockFile", "conflicts-with-sessionsDir")
        else:
            if (
                _SESSION_ID_SHAPE.fullmatch(lock_file) is not None
                or lock_lower in _RESERVED_PER_SESSION_NAMES
                or any(lock_lower.endswith(sfx) for sfx in _RESERVED_FLAT_LOCK_SUFFIXES)
            ):
                raise _invalid_config("storage.lockFile", "conflicts-with-sessions")

    return StorageOptions(
        lock_scope=lock_scope,
        lock_file=lock_file,
        layout=layout,
        sessions_dir=sessions_dir,
        journal_file=journal_file,
    )


def skill_blobs_dir_of(data_dir: str | Path) -> Path:
    """Volume-level lock-free content-addressed skill blob directory ``<dataDir>/.skill-blobs``."""
    return Path(data_dir) / SKILL_BLOBS_DIR


def sessions_root_of(data_dir: str | Path, storage: StorageOptions) -> Path:
    """Root directory where sessions are stored under ``data_dir``."""
    base = Path(data_dir)
    if not storage.sessions_dir:
        return base
    return base.joinpath(*storage.sessions_dir.split("/"))


def session_paths_of(
    data_dir: str | Path,
    storage: StorageOptions,
    session_id: str,
) -> SessionPaths:
    """Compute all on-disk paths for a single session under the configured layout."""
    root = sessions_root_of(data_dir, storage)
    if storage.layout == "per-session-dir":
        session_dir = root / session_id
        artifacts_dir = session_dir / "artifacts"
        return SessionPaths(
            session_id=session_id,
            layout="per-session-dir",
            session_dir=session_dir,
            journal_path=session_dir / storage.journal_file,
            artifacts_dir=artifacts_dir,
            index_dir=session_dir / "index",
            skills_path=session_dir / "skills.json",
            lock_dir=session_dir,
            lock_file=storage.lock_file,
            lock_path=session_dir / storage.lock_file,
        )

    flat_lock_file = (
        f"{session_id}{storage.lock_file}"
        if storage.lock_file.startswith(".")
        else f"{session_id}.{storage.lock_file}"
    )
    artifacts_dir = root / f"{session_id}.artifacts"
    return SessionPaths(
        session_id=session_id,
        layout="flat",
        session_dir=None,
        journal_path=root / f"{session_id}.jsonl",
        artifacts_dir=artifacts_dir,
        index_dir=root / f"{session_id}.index",
        skills_path=root / f"{session_id}.skills.json",
        lock_dir=root,
        lock_file=flat_lock_file,
        lock_path=root / flat_lock_file,
    )


def detect_storage_layout_mismatch(
    sessions_root: str | Path,
    storage: StorageOptions,
) -> StorageLayoutMode | None:
    """Zero-write startup probe detecting conflicting persisted layout entries under ``sessions_root``."""
    root = Path(sessions_root)
    if not root.is_dir():
        return None
    try:
        with os.scandir(root) as entries:
            if storage.layout == "per-session-dir":
                for entry in entries:
                    try:
                        name = entry.name
                        if name.startswith(".") or not entry.is_file(follow_symlinks=False):
                            continue
                        if name.endswith(".jsonl") and len(name) > len(".jsonl"):
                            return "flat"
                    except OSError:
                        continue
            else:
                for entry in entries:
                    try:
                        name = entry.name
                        if name.startswith(".") or not entry.is_dir(follow_symlinks=False):
                            continue
                        if os.path.isfile(os.path.join(entry.path, DEFAULT_JOURNAL_FILE)):
                            return "per-session-dir"
                    except OSError:
                        continue
    except OSError:
        return None
    return None


def list_stored_session_ids(
    data_dir: str | Path,
    storage: StorageOptions,
    id_pattern: re.Pattern[str],
) -> list[str]:
    """Enumerate stored session IDs matching ``id_pattern`` in ascending lexicographical order."""
    root = sessions_root_of(data_dir, storage)
    if not root.is_dir():
        return []
    ids: list[str] = []
    try:
        with os.scandir(root) as entries:
            if storage.layout == "per-session-dir":
                for entry in entries:
                    try:
                        if not entry.is_dir(follow_symlinks=False):
                            continue
                        if id_pattern.fullmatch(entry.name) is None:
                            continue
                        if os.path.isfile(os.path.join(entry.path, storage.journal_file)):
                            ids.append(entry.name)
                    except OSError:
                        continue
            else:
                for entry in entries:
                    try:
                        if not entry.is_file(follow_symlinks=False):
                            continue
                        if not entry.name.endswith(".jsonl"):
                            continue
                        stem = entry.name[:-len(".jsonl")]
                        if id_pattern.fullmatch(stem) is not None:
                            ids.append(stem)
                    except OSError:
                        continue
    except OSError:
        return []
    return sorted(ids)
