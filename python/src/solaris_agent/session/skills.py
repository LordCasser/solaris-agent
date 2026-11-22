"""Discover skill files once and keep their text in a private session snapshot.

Declaration stores the directory and the optional id list, but does not read
the tree. A new session scans that directory once before its initialization
batch, writes one snapshot beside its journal, and later sends selected text
from that snapshot. Open, recover and rebind do not look at the directory
again. The two allowed sets — required ``knowledge`` and host-authored
``discoverableSkills`` — share one scan, and the snapshot keeps the union of
the files they actually use. A declared discoverable catalog freezes its
metadata and the catalog budget in a versioned snapshot; an older id-to-body
file still reads as a session without discovery.
"""

import json
import os
import stat
from pathlib import Path

from ..errors import ServiceError

_SKILL_FILE = "SKILL.md"

#: Snapshot layout of a versioned catalog. Anything short of the frozen
#: identity is session damage, never repaired from the deployment directory.
SNAPSHOT_VERSION = 1
_CATALOG_KEYS = {"version", "catalogBudgetTokens", "bodies", "discoverable"}
_SAFE_INTEGER = 2**53 - 1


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
    return _write_value(journal_path, bodies)


def write_catalog(journal_path, bodies: dict, entries: list, budget: int) -> Path:
    """Atomically replace the snapshot with one versioned catalog value.

    Written only when a discoverable declaration froze entries; the journal
    itself is not touched.
    """
    value = {
        "version": SNAPSHOT_VERSION,
        "catalogBudgetTokens": budget,
        "bodies": bodies,
        "discoverable": [{"id": entry["id"],
                          "description": entry["description"],
                          "whenToUse": entry["whenToUse"]}
                         for entry in entries],
    }
    return _write_value(journal_path, value)


def _write_value(journal_path, value) -> Path:
    target = snapshot_path(journal_path)
    temporary = target.with_name(target.name + ".tmp")
    payload = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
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
    """Load a snapshot written for this journal. Absence means no skills.

    A map of id to body is an old snapshot: discovery stays off. A versioned
    catalog must carry its metadata, bodies and budget; a missing piece is
    ``corrupt-session`` and is not repaired from the deployment directory.
    """
    target = snapshot_path(journal_path)
    try:
        text = target.read_text(encoding="utf-8")
    except FileNotFoundError:
        return {"bodies": {}, "entries": [], "catalogBudgetTokens": 0}
    except UnicodeDecodeError:
        raise ServiceError("corrupt-session", 503) from None
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    try:
        value = json.loads(text)
    except json.JSONDecodeError:
        raise ServiceError("corrupt-session", 503) from None
    if not isinstance(value, dict):
        raise ServiceError("corrupt-session", 503)
    if all(isinstance(item, str) for item in value.values()):
        return {"bodies": dict(value), "entries": [], "catalogBudgetTokens": 0}
    return _parse_catalog(value)


def _parse_catalog(value) -> dict:
    """A versioned catalog. Anything short of the frozen identity is damage."""
    if not isinstance(value, dict) or set(value) - _CATALOG_KEYS:
        raise ServiceError("corrupt-session", 503)
    if value.get("version") != SNAPSHOT_VERSION:
        raise ServiceError("corrupt-session", 503)
    budget = value.get("catalogBudgetTokens")
    if (isinstance(budget, bool) or not isinstance(budget, int)
            or not 1 <= budget <= _SAFE_INTEGER):
        raise ServiceError("corrupt-session", 503)
    saved = value.get("bodies")
    if not isinstance(saved, dict) or any(
            not isinstance(key, str) or not isinstance(item, str)
            for key, item in saved.items()):
        raise ServiceError("corrupt-session", 503)
    bodies = dict(saved)
    discoverable = value.get("discoverable")
    if not isinstance(discoverable, list):
        raise ServiceError("corrupt-session", 503)
    entries = []
    seen = set()
    for item in discoverable:
        if not isinstance(item, dict) or len(item) != 3:
            raise ServiceError("corrupt-session", 503)
        entry_id = item.get("id")
        description = item.get("description")
        when_to_use = item.get("whenToUse")
        if (not isinstance(entry_id, str) or not entry_id
                or not isinstance(description, str) or not description
                or not isinstance(when_to_use, str) or not when_to_use):
            raise ServiceError("corrupt-session", 503)
        if entry_id in seen or not isinstance(bodies.get(entry_id), str):
            raise ServiceError("corrupt-session", 503)
        seen.add(entry_id)
        entries.append({"id": entry_id, "description": description,
                        "whenToUse": when_to_use})
    return {"bodies": bodies, "entries": entries, "catalogBudgetTokens": budget}


def remove_snapshot(journal_path) -> None:
    """Drop the private snapshot. A missing file is already gone."""
    try:
        snapshot_path(journal_path).unlink()
    except FileNotFoundError:
        return
    except OSError:
        raise ServiceError("storage-failed", 503) from None


def capture_skills(channel, record, journal_path) -> None:
    """Scan once into the initialization record, then write the snapshot.

    The session record keeps ids only. Omitting knowledge ``ids`` opens every
    discovered id; a declared list is not expanded. Discoverable entries share
    that scan when knowledge has a directory, and otherwise use their own.
    Failure happens before the init batch. A declared id with no file fails
    the whole session. Only a declaration that froze entries writes the
    versioned catalog; knowledge alone keeps the plain id-to-body snapshot.
    """
    entries = getattr(channel, "discoverable_entries", None)
    knowledge_directory = getattr(channel, "knowledge_directory", None)
    has_knowledge = isinstance(knowledge_directory, str) and knowledge_directory
    if not has_knowledge and entries is None:
        return
    directory = (knowledge_directory if has_knowledge
                 else getattr(channel, "discoverable_directory", None))
    if not isinstance(directory, str) or not directory:
        raise ServiceError("invalid-configuration", 400)
    configuration = record.get("configuration")
    if not isinstance(configuration, dict):
        raise ServiceError("invalid-configuration", 400)
    catalog, scanned = scan_skills(directory, None)
    bodies = {}
    if has_knowledge:
        required = getattr(channel, "knowledge_ids", None)
        identifiers = catalog if required is None else required
        if required is None:
            options = configuration.get("options")
            if not isinstance(options, dict):
                raise ServiceError("invalid-configuration", 400)
            options["knowledge"] = list(catalog)
        for skill_id in identifiers:
            body = scanned.get(skill_id)
            if body is None:
                raise ServiceError("invalid-configuration", 400)
            bodies[skill_id] = body
    if entries is not None:
        for entry in entries:
            body = scanned.get(entry["id"])
            if body is None:
                raise ServiceError("invalid-configuration", 400)
            bodies[entry["id"]] = body
    if entries:
        budget = getattr(channel, "catalog_budget_tokens", None)
        write_catalog(journal_path, bodies, entries,
                      512 if budget is None else budget)
        return
    write_snapshot(journal_path, bodies)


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
