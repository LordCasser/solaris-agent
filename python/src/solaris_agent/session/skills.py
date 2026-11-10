"""Discover skill files once and keep their text in a private session snapshot.

Declaration stores the directory and the optional id list, but does not read
the tree. A new session scans that directory, writes one snapshot beside its
journal, and later sends selected text from that snapshot. Open, recover and
rebind do not look at the directory again.
"""

import json
import os
import stat
from pathlib import Path

from ..errors import ServiceError

_SKILL_FILE = "SKILL.md"


def scan_skills(directory: str, required: list | None) -> tuple[list, dict]:
    """Read ordinary ``SKILL.md`` files under ``directory``.

    Symlinks are not followed and do not enter the catalog. A real
    ``SKILL.md`` in the root, a non-file of that name, or a body that is
    not UTF-8 rejects the scan. ``required`` lists exact directory ids;
    ``None`` opens every discovered id, sorted. The returned map holds
    only the ids the catalog keeps.
    """
    root = Path(directory)
    try:
        info = root.lstat()
    except FileNotFoundError:
        raise ServiceError("invalid-configuration", 400) from None
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise ServiceError("invalid-configuration", 400)
    found = {}
    try:
        _collect(root, root, found)
    except ServiceError:
        raise
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    if required is None:
        return sorted(found), found
    if any(item not in found for item in required):
        raise ServiceError("invalid-configuration", 400)
    return list(required), {item: found[item] for item in required}


def snapshot_path(journal_path) -> Path:
    """Private snapshot file that sits beside one session journal."""
    path = Path(journal_path)
    return path.with_name(path.stem + ".skills")


def write_snapshot(journal_path, bodies: dict) -> Path:
    """Atomically replace the session snapshot. The journal is not touched."""
    target = snapshot_path(journal_path)
    temporary = target.with_name(target.name + ".tmp")
    payload = json.dumps(bodies, ensure_ascii=False, separators=(",", ":"))
    try:
        temporary.write_text(payload, encoding="utf-8")
        os.replace(temporary, target)
    except OSError:
        try:
            temporary.unlink()
        except OSError:
            pass
        raise ServiceError("storage-failed", 503) from None
    return target


def load_snapshot(journal_path) -> dict:
    """Load a snapshot written for this journal. Absence means no skills."""
    target = snapshot_path(journal_path)
    try:
        text = target.read_text(encoding="utf-8")
    except FileNotFoundError:
        return {}
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    try:
        value = json.loads(text)
    except json.JSONDecodeError:
        raise ServiceError("corrupt-session", 503) from None
    if not isinstance(value, dict):
        raise ServiceError("corrupt-session", 503)
    for key, item in value.items():
        if not isinstance(key, str) or not isinstance(item, str):
            raise ServiceError("corrupt-session", 503)
    return value


def remove_snapshot(journal_path) -> None:
    """Drop the private snapshot. A missing file is already gone."""
    try:
        snapshot_path(journal_path).unlink()
    except FileNotFoundError:
        return
    except OSError:
        raise ServiceError("storage-failed", 503) from None


def _collect(root: Path, directory: Path, found: dict) -> None:
    """Walk one real directory. Symlinks and non-skill files are skipped."""
    try:
        entries = list(os.scandir(directory))
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    for entry in entries:
        try:
            linked = entry.is_symlink()
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        if linked:
            continue
        if entry.name == _SKILL_FILE:
            _read_skill(root, entry, found)
            continue
        try:
            nested = entry.is_dir(follow_symlinks=False)
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        if nested:
            _collect(root, Path(entry.path), found)


def _read_skill(root: Path, entry, found: dict) -> None:
    """Accept one ordinary UTF-8 skill file and key it by its directory."""
    try:
        regular = entry.is_file(follow_symlinks=False)
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    if not regular:
        raise ServiceError("invalid-configuration", 400)
    parent = Path(entry.path).parent
    if parent == root:
        raise ServiceError("invalid-configuration", 400)
    try:
        raw = Path(entry.path).read_bytes()
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ServiceError("invalid-configuration", 400) from None
    found[parent.relative_to(root).as_posix()] = text
