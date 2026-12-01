"""Volume-level CAS skill blob store (.skill-blobs/), lightweight skills.json v2, progressive disclosure, and search."""

from dataclasses import dataclass, field
import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat as stat_mod
from typing import Any, Iterable, Sequence

from ..definitions.skill import (
    DEFAULT_SKILL_CATALOG_BUDGET_TOKENS,
    VALID_SKILL_DISCLOSURES,
    is_valid_skill_id,
    is_valid_skill_prefix,
    match_any_skill_pattern,
    skill_canonical_descriptor,
)
from ..errors import ServiceError
from ..storage.journal_index import _fsync_directory
from ..util.ids import new_ref

SKILL_MANIFEST_VERSION = 2
DEFAULT_CATALOG_BUDGET_TOKENS = DEFAULT_SKILL_CATALOG_BUDGET_TOKENS
DEFAULT_SEARCH_SKILLS_LIMIT = 16
MAX_SEARCH_SKILLS_LIMIT = 50
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    total = len(data)
    while written < total:
        n = os.write(fd, view[written:])
        if n <= 0:
            raise OSError("short write")
        written += n


def write_skill_blob(blobs_dir: Path, body: str) -> tuple[str, int]:
    """Lock-free idempotent CAS write of UTF-8 ``body`` to ``<dataDir>/.skill-blobs/<sha256>.md``.

    Uses ``os.lstat`` (never follows symlinks), ``O_CREAT | O_EXCL`` temp file + ``fsync`` + ``os.replace``.
    """
    raw = body.encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    target = blobs_dir / f"{digest}.md"

    # Guard blobs_dir itself against symlink replacement if it exists
    try:
        dir_st = os.lstat(blobs_dir)
        if stat_mod.S_ISLNK(dir_st.st_mode) or not stat_mod.S_ISDIR(dir_st.st_mode):
            raise ServiceError("storage-failed", 503, {"reason": "skill-blobs-dir-invalid"})
    except FileNotFoundError:
        pass
    except ServiceError:
        raise
    except OSError:
        raise ServiceError("storage-failed", 503, {"reason": "skill-blobs-dir-unreadable"}) from None

    # Fast-path hit check via lstat (NEVER follows symlinks!)
    try:
        st = os.lstat(target)
        if stat_mod.S_ISLNK(st.st_mode) or not stat_mod.S_ISREG(st.st_mode):
            raise ServiceError("storage-failed", 503, {"reason": "skill-blob-symlink", "sha256": digest})
        if st.st_size == len(raw):
            return digest, len(raw)
    except FileNotFoundError:
        pass
    except ServiceError:
        raise
    except OSError:
        raise ServiceError("storage-failed", 503, {"sha256": digest}) from None

    try:
        blobs_dir.mkdir(parents=True, exist_ok=True)
        dir_st2 = os.lstat(blobs_dir)
        if stat_mod.S_ISLNK(dir_st2.st_mode) or not stat_mod.S_ISDIR(dir_st2.st_mode):
            raise ServiceError("storage-failed", 503, {"reason": "skill-blobs-dir-invalid"})
    except ServiceError:
        raise
    except OSError:
        raise ServiceError("storage-failed", 503, {"reason": "skill-blobs-mkdir-failed"}) from None

    tmp_path = blobs_dir / f".tmp-{digest}-{new_ref()}"
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_BINARY", 0)
    fd: int | None = None
    try:
        fd = os.open(str(tmp_path), flags, 0o600)
        _write_all(fd, raw)
        os.fsync(fd)
        os.close(fd)
        fd = None
        try:
            os.replace(tmp_path, target)
        except OSError:
            # Concurrent process race (notably Windows): if target now exists as matching regular non-symlink, OK!
            try:
                st_after = os.lstat(target)
                if not stat_mod.S_ISLNK(st_after.st_mode) and stat_mod.S_ISREG(st_after.st_mode) and st_after.st_size == len(raw):
                    try:
                        tmp_path.unlink(missing_ok=True)
                    except OSError:
                        pass
                    return digest, len(raw)
            except OSError:
                pass
            raise
        _fsync_directory(str(blobs_dir))
        return digest, len(raw)
    except ServiceError:
        raise
    except OSError:
        raise ServiceError("storage-failed", 503, {"sha256": digest}) from None
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
        if tmp_path.exists():
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass


def read_skill_blob(blobs_dir: Path | None, sha256_hex: str) -> str:
    """Read and SHA-256 verify ``<dataDir>/.skill-blobs/<sha256>.md``; missing/symlink/tampered -> 503 corrupt-session."""
    if blobs_dir is None or not isinstance(sha256_hex, str) or _HEX64_RE.fullmatch(sha256_hex) is None:
        raise ServiceError("corrupt-session", 503, {"reason": "invalid-skill-blob-ref"})
    target = blobs_dir / f"{sha256_hex}.md"
    try:
        st = os.lstat(target)
    except OSError:
        raise ServiceError("corrupt-session", 503, {"reason": "missing-skill-blob", "sha256": sha256_hex}) from None
    if stat_mod.S_ISLNK(st.st_mode) or not stat_mod.S_ISREG(st.st_mode):
        raise ServiceError("corrupt-session", 503, {"reason": "invalid-skill-blob", "sha256": sha256_hex})
    try:
        raw = target.read_bytes()
    except OSError:
        raise ServiceError("corrupt-session", 503, {"reason": "unreadable-skill-blob", "sha256": sha256_hex}) from None
    if hashlib.sha256(raw).hexdigest() != sha256_hex:
        raise ServiceError("corrupt-session", 503, {"reason": "skill-blob-checksum-mismatch", "sha256": sha256_hex})
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ServiceError("corrupt-session", 503, {"reason": "skill-blob-invalid-utf8", "sha256": sha256_hex}) from None


@dataclass(frozen=True)
class LoadedSkillSnapshot:
    """Immutable lightweight per-session ``skills.json`` v2 manifest referencing volume CAS blobs."""

    skills: dict[str, dict[str, Any]] = field(default_factory=dict)
    profiles: dict[str, dict[str, Any]] = field(default_factory=dict)
    blobs_dir: Path | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": SKILL_MANIFEST_VERSION,
            "skills": {sid: dict(self.skills[sid]) for sid in sorted(self.skills)},
            "profiles": {pid: dict(self.profiles[pid]) for pid in sorted(self.profiles)},
        }

    def profile_allowed_skill_ids(self, profile_id: str) -> tuple[str, ...]:
        entry = self.profiles.get(profile_id)
        if not isinstance(entry, dict):
            return ()
        return tuple(entry.get("allowedSkillIds") or ())

    def profile_default_skills(self, profile_id: str) -> tuple[str, ...]:
        entry = self.profiles.get(profile_id)
        if not isinstance(entry, dict):
            return ()
        return tuple(entry.get("defaultSkills") or ())

    def read_body(self, skill_id: str) -> str:
        entry = self.skills.get(skill_id)
        if not isinstance(entry, dict):
            raise ServiceError("corrupt-session", 503, {"reason": "missing-skill-entry", "skillId": skill_id})
        return read_skill_blob(self.blobs_dir, entry.get("sha256", ""))

    @classmethod
    def from_dict(cls, raw: Any, *, blobs_dir: Path | None = None) -> "LoadedSkillSnapshot":
        """Strictly validate ``skills.json`` v2 manifest; ANY structural violation raises ``503 corrupt-session``."""
        if not isinstance(raw, dict):
            raise ServiceError("corrupt-session", 503, {"reason": "skills-manifest-not-object"})
        if raw.get("version") != SKILL_MANIFEST_VERSION:
            raise ServiceError(
                "corrupt-session",
                503,
                {"reason": "skills-manifest-version-unsupported", "found": raw.get("version")},
            )
        raw_skills = raw.get("skills")
        raw_profiles = raw.get("profiles")
        if not isinstance(raw_skills, dict) or not isinstance(raw_profiles, dict):
            raise ServiceError("corrupt-session", 503, {"reason": "skills-manifest-malformed"})

        skills: dict[str, dict[str, Any]] = {}
        for sid, entry in raw_skills.items():
            if not is_valid_skill_id(sid) or not isinstance(entry, dict):
                raise ServiceError("corrupt-session", 503, {"reason": "skills-manifest-entry-invalid"})
            sha = entry.get("sha256")
            nbytes = entry.get("bytes")
            desc = entry.get("description")
            if (
                not isinstance(sha, str)
                or _HEX64_RE.fullmatch(sha) is None
                or type(nbytes) is not int
                or nbytes < 0
                or not isinstance(desc, str)
                or not desc.strip()
            ):
                raise ServiceError("corrupt-session", 503, {"reason": "skills-manifest-entry-invalid", "skillId": sid})
            clean_entry: dict[str, Any] = {
                "name": entry["name"] if isinstance(entry.get("name"), str) and entry["name"] else sid.rsplit("/", 1)[-1],
                "description": desc,
                "sha256": sha,
                "bytes": nbytes,
            }
            for opt_str in ("whenToUse", "license", "compatibility"):
                if opt_str in entry and entry[opt_str] is not None:
                    if not isinstance(entry[opt_str], str):
                        raise ServiceError("corrupt-session", 503, {"reason": "skills-manifest-entry-invalid"})
                    clean_entry[opt_str] = entry[opt_str]
            if "metadata" in entry and entry["metadata"] is not None:
                if not isinstance(entry["metadata"], dict) or any(
                    not isinstance(k, str) or not isinstance(v, str) for k, v in entry["metadata"].items()
                ):
                    raise ServiceError("corrupt-session", 503, {"reason": "skills-manifest-entry-invalid"})
                clean_entry["metadata"] = dict(entry["metadata"])
            if "allowedTools" in entry and entry["allowedTools"] is not None:
                if not isinstance(entry["allowedTools"], list) or any(
                    not isinstance(t, str) for t in entry["allowedTools"]
                ):
                    raise ServiceError("corrupt-session", 503, {"reason": "skills-manifest-entry-invalid"})
                clean_entry["allowedTools"] = list(entry["allowedTools"])
            if "resources" in entry and entry["resources"] is not None:
                if not isinstance(entry["resources"], list) or any(
                    not isinstance(r, dict) or not isinstance(r.get("path"), str) or not isinstance(r.get("kind"), str)
                    for r in entry["resources"]
                ):
                    raise ServiceError("corrupt-session", 503, {"reason": "skills-manifest-entry-invalid"})
                clean_entry["resources"] = [dict(r) for r in entry["resources"]]
            skills[sid] = clean_entry

        profiles: dict[str, dict[str, Any]] = {}
        for pid, pentry in raw_profiles.items():
            if not isinstance(pid, str) or not pid or not isinstance(pentry, dict):
                raise ServiceError("corrupt-session", 503, {"reason": "skills-manifest-profile-invalid"})
            def_s = pentry.get("defaultSkills")
            all_s = pentry.get("allowedSkillIds")
            disc = pentry.get("disclosure", "auto")
            has_budget = "catalogBudgetTokens" in pentry
            budget = pentry.get("catalogBudgetTokens") if has_budget else DEFAULT_CATALOG_BUDGET_TOKENS
            if (
                not isinstance(def_s, list)
                or any(not isinstance(x, str) for x in def_s)
                or not isinstance(all_s, list)
                or any(not isinstance(x, str) for x in all_s)
                or disc not in VALID_SKILL_DISCLOSURES
                or (budget is not None and (type(budget) is not int or budget < 1))
            ):
                raise ServiceError("corrupt-session", 503, {"reason": "skills-manifest-profile-invalid", "profileId": pid})
            profiles[pid] = {
                "defaultSkills": list(def_s),
                "allowedSkillIds": list(all_s),
                "disclosure": disc,
                "catalogBudgetTokens": budget,
            }

        return cls(skills=skills, profiles=profiles, blobs_dir=blobs_dir)


def reachable_profile_ids(
    root_profile_id: str,
    profiles: dict[str, Any],
    extra_profile_ids: Iterable[str] = (),
) -> list[str]:
    """BFS reachable profiles from ``root_profile_id`` (plus ``extra_profile_ids``) along ``delegation.allowedProfiles``."""
    visited: set[str] = set()
    queue: list[str] = []
    if root_profile_id:
        queue.append(root_profile_id)
    for pid in extra_profile_ids:
        if pid and pid not in queue:
            queue.append(pid)
    ordered: list[str] = []
    while queue:
        pid = queue.pop(0)
        if pid in visited:
            continue
        visited.add(pid)
        prof = profiles.get(pid)
        if prof is None:
            continue
        ordered.append(pid)
        deleg = prof.delegation
        if isinstance(deleg, dict):
            for nxt in deleg.get("allowedProfiles") or ():
                if nxt not in visited:
                    queue.append(nxt)
    return ordered


def resolve_profile_allowed_skill_ids(
    profile: Any,
    server_skills: dict[str, Any],
) -> list[str]:
    """Compute sorted effective allowed skill IDs: ``defaultSkills ∪ { s.id ∈ server.skills | matchesAny(allowedSkills) }``."""
    knowledge = getattr(profile, "knowledge", None)
    if not isinstance(knowledge, dict):
        return []
    matched: set[str] = set()
    for sid in knowledge.get("defaultSkills") or ():
        if sid in server_skills:
            matched.add(sid)
    patterns = knowledge.get("allowedSkills") or ()
    if patterns:
        for sid in server_skills:
            if match_any_skill_pattern(sid, patterns):
                matched.add(sid)
    return sorted(matched)


def _profile_manifest_entry(profile: Any, server_skills: dict[str, Any]) -> dict[str, Any]:
    knowledge = getattr(profile, "knowledge", None)
    if not isinstance(knowledge, dict):
        return {
            "defaultSkills": [],
            "allowedSkillIds": [],
            "disclosure": "auto",
            "catalogBudgetTokens": DEFAULT_CATALOG_BUDGET_TOKENS,
        }
    allowed_ids = resolve_profile_allowed_skill_ids(profile, server_skills)
    default_skills = [sid for sid in (knowledge.get("defaultSkills") or ()) if sid in server_skills]
    disclosure = knowledge.get("disclosure", "auto")
    budget = (
        knowledge["catalogBudgetTokens"]
        if "catalogBudgetTokens" in knowledge
        else DEFAULT_CATALOG_BUDGET_TOKENS
    )
    return {
        "defaultSkills": default_skills,
        "allowedSkillIds": allowed_ids,
        "disclosure": disclosure,
        "catalogBudgetTokens": budget,
    }


def _skill_manifest_entry(skill_def: Any, sha256_hex: str, utf8_bytes: int) -> dict[str, Any]:
    desc = skill_canonical_descriptor(skill_def, sha256_hex, utf8_bytes)
    desc.pop("id", None)
    return desc


def build_skill_snapshot_for_profiles(
    *,
    profile_ids: Iterable[str],
    surface: Any,
    blobs_dir: Path,
    write_blobs: bool = True,
) -> LoadedSkillSnapshot:
    """Build lightweight v2 ``LoadedSkillSnapshot`` for ``profile_ids`` and optionally materialize CAS blobs."""
    profiles_map: dict[str, dict[str, Any]] = {}
    referenced_skill_ids: set[str] = set()

    for pid in sorted(set(profile_ids)):
        prof = surface.profiles.get(pid)
        if prof is None:
            continue
        pentry = _profile_manifest_entry(prof, surface.skills)
        profiles_map[pid] = pentry
        referenced_skill_ids.update(pentry["allowedSkillIds"])
        referenced_skill_ids.update(pentry["defaultSkills"])

    skills_map: dict[str, dict[str, Any]] = {}
    for sid in sorted(referenced_skill_ids):
        sdef = surface.skills.get(sid)
        if sdef is None:
            continue
        if write_blobs:
            sha_hex, nbytes = write_skill_blob(blobs_dir, sdef.body)
        else:
            sha_hex, nbytes = surface.skill_digests[sid]
        skills_map[sid] = _skill_manifest_entry(sdef, sha_hex, nbytes)

    return LoadedSkillSnapshot(skills=skills_map, profiles=profiles_map, blobs_dir=blobs_dir)


def stage_skill_snapshot(skills_path: Path, snapshot: LoadedSkillSnapshot) -> Path:
    """Phase 1 atomic staging: write ``.skills-<ref>.tmp`` + ``fsync`` (even for empty v2 manifest)."""
    payload = json.dumps(
        snapshot.to_dict(),
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    ).encode("utf-8")
    tmp_path = skills_path.parent / f".skills-{new_ref()}.tmp"
    try:
        skills_path.parent.mkdir(parents=True, exist_ok=True)
        with tmp_path.open("wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
    except OSError:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise ServiceError("storage-failed", 503, {"path": str(skills_path)}) from None
    return tmp_path


def commit_staged_skill_snapshot(tmp_path: Path, skills_path: Path) -> None:
    """Phase 2 atomic commit: ``os.replace`` temp snapshot onto ``skills.json`` + directory fsync."""
    os.replace(tmp_path, skills_path)
    _fsync_directory(str(skills_path.parent))


def capture_skill_snapshot(
    *,
    skills_path: Path,
    blobs_dir: Path,
    root_profile_id: str,
    surface: Any,
) -> LoadedSkillSnapshot:
    """Capture initial session skill snapshot at ``create_session``.

    Writes shared blobs to ``<dataDir>/.skill-blobs/<sha256>.md`` and persists lightweight
    ``skills.json`` v2 ONLY when at least one skill is referenced (0 bytes written for 0-skill sessions).
    """
    reach = reachable_profile_ids(root_profile_id, surface.profiles)
    snapshot = build_skill_snapshot_for_profiles(
        profile_ids=reach,
        surface=surface,
        blobs_dir=blobs_dir,
        write_blobs=True,
    )
    if snapshot.skills:
        tmp = stage_skill_snapshot(skills_path, snapshot)
        try:
            commit_staged_skill_snapshot(tmp, skills_path)
        except OSError:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            raise ServiceError("storage-failed", 503, {"path": str(skills_path)}) from None
    return snapshot


def materialize_profile_into_snapshot(
    *,
    existing: LoadedSkillSnapshot,
    profile_id: str,
    surface: Any,
    blobs_dir: Path,
    skills_path: Path | None,
) -> LoadedSkillSnapshot:
    """Incrementally materialize a previously unmaterialized ``profile_id`` into ``skills.json`` (under commit_lock)."""
    if profile_id in existing.profiles:
        return existing
    prof = surface.profiles.get(profile_id)
    if prof is None:
        return existing

    pentry = _profile_manifest_entry(prof, surface.skills)
    next_profiles = {**existing.profiles, profile_id: pentry}
    next_skills = dict(existing.skills)
    added_skill_ids = set(pentry["allowedSkillIds"]) | set(pentry["defaultSkills"])
    for sid in sorted(added_skill_ids):
        if sid in next_skills:
            continue
        sdef = surface.skills.get(sid)
        if sdef is None:
            continue
        sha_hex, nbytes = write_skill_blob(blobs_dir, sdef.body)
        next_skills[sid] = _skill_manifest_entry(sdef, sha_hex, nbytes)

    next_snap = LoadedSkillSnapshot(skills=next_skills, profiles=next_profiles, blobs_dir=blobs_dir)
    should_persist = bool(next_skills) or (skills_path is not None and skills_path.exists())
    if should_persist and skills_path is not None:
        tmp = stage_skill_snapshot(skills_path, next_snap)
        try:
            commit_staged_skill_snapshot(tmp, skills_path)
        except OSError:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            raise ServiceError("storage-failed", 503, {"path": str(skills_path)}) from None
    return next_snap


def load_skill_snapshot(skills_path: Path, *, blobs_dir: Path) -> LoadedSkillSnapshot:
    """Load frozen ``skills.json`` v2 on cold open (NEVER rescans external dirs; corrupt/non-v2 -> 503 corrupt-session)."""
    try:
        st = os.lstat(skills_path)
    except FileNotFoundError:
        return LoadedSkillSnapshot(blobs_dir=blobs_dir)
    except OSError:
        raise ServiceError("corrupt-session", 503, {"reason": "skills-manifest-unreadable"}) from None

    if stat_mod.S_ISLNK(st.st_mode) or not stat_mod.S_ISREG(st.st_mode):
        raise ServiceError("corrupt-session", 503, {"reason": "skills-manifest-invalid-file"})

    try:
        raw_text = skills_path.read_text(encoding="utf-8")
        parsed = json.loads(raw_text)
    except (OSError, UnicodeDecodeError, ValueError):
        raise ServiceError("corrupt-session", 503, {"reason": "skills-manifest-corrupt-json"}) from None

    return LoadedSkillSnapshot.from_dict(parsed, blobs_dir=blobs_dir)


def load_active_skills(
    loaded_skill_ids: Sequence[str],
    *,
    skill_snapshot: LoadedSkillSnapshot | None,
) -> list[dict[str, str]]:
    """Load Layer 3 Prefix skills SOLELY from ``activeBinding['loadedSkills']`` via verified CAS blobs."""
    if not loaded_skill_ids or skill_snapshot is None:
        return []
    seen: set[str] = set()
    out: list[dict[str, str]] = []
    for sid in loaded_skill_ids:
        if not isinstance(sid, str) or sid in seen:
            continue
        seen.add(sid)
        if sid in skill_snapshot.skills:
            body = skill_snapshot.read_body(sid)
            out.append({"id": sid, "content": body})
    return out


def resolve_skill_disclosure(
    *,
    profile_id: str,
    loaded_skill_ids: Sequence[str],
    skill_snapshot: LoadedSkillSnapshot | None,
) -> dict[str, Any]:
    """Deterministic non-silent two-stage progressive disclosure over ``onDemandEntries = profileAllowed \\ loadedSkills``."""
    if skill_snapshot is None:
        return {
            "mode": "none",
            "catalog_text": None,
            "mount_load_skill": False,
            "mount_search_skills": False,
            "on_demand_ids": (),
        }
    prof_entry = skill_snapshot.profiles.get(profile_id)
    if not isinstance(prof_entry, dict):
        return {
            "mode": "none",
            "catalog_text": None,
            "mount_load_skill": False,
            "mount_search_skills": False,
            "on_demand_ids": (),
        }

    loaded_set = {s for s in loaded_skill_ids if isinstance(s, str)}
    allowed_ids = prof_entry.get("allowedSkillIds") or ()
    on_demand_ids = tuple(
        sorted(sid for sid in allowed_ids if sid not in loaded_set and sid in skill_snapshot.skills)
    )
    if not on_demand_ids:
        return {
            "mode": "none",
            "catalog_text": None,
            "mount_load_skill": False,
            "mount_search_skills": False,
            "on_demand_ids": (),
        }

    inline_lines = ["<available_skills>"]
    for sid in on_demand_ids:
        entry = skill_snapshot.skills[sid]
        when = entry.get("whenToUse")
        if isinstance(when, str) and when:
            inline_lines.append(f"- {sid}: {entry['description']} (when: {when})")
        else:
            inline_lines.append(f"- {sid}: {entry['description']}")
    inline_lines.append("</available_skills>")
    inline_text = "\n".join(inline_lines)

    disclosure = prof_entry.get("disclosure", "auto")
    budget_tokens = (
        prof_entry["catalogBudgetTokens"]
        if "catalogBudgetTokens" in prof_entry
        else DEFAULT_CATALOG_BUDGET_TOKENS
    )
    est_tokens = math.ceil(len(inline_text.encode("utf-8")) / 3)

    use_inline = (
        disclosure == "inline"
        or (disclosure == "auto" and (budget_tokens is None or est_tokens <= budget_tokens))
    )
    if use_inline:
        return {
            "mode": "inline",
            "catalog_text": inline_text,
            "mount_load_skill": True,
            "mount_search_skills": False,
            "on_demand_ids": on_demand_ids,
        }

    # Non-silent search mode: top-level '/' namespace counts ("(root)" for flat IDs)
    ns_counts: dict[str, int] = {}
    for sid in on_demand_ids:
        ns = f"{sid.split('/', 1)[0]}/*" if "/" in sid else "(root)"
        ns_counts[ns] = ns_counts.get(ns, 0) + 1
    ns_summary = ", ".join(f"{ns} ({ns_counts[ns]})" for ns in sorted(ns_counts))
    search_text = (
        f'<available_skills mode="search" total="{len(on_demand_ids)}">\n'
        f"Namespaces: {ns_summary}\n"
        "Use `search_skills({ query, prefix?, limit? })` to discover relevant skills "
        "and `load_skill({ id })` to read one.\n"
        "</available_skills>"
    )
    return {
        "mode": "search",
        "catalog_text": search_text,
        "mount_load_skill": True,
        "mount_search_skills": True,
        "on_demand_ids": on_demand_ids,
    }


def search_snapshot_skills(
    *,
    profile_id: str,
    loaded_skill_ids: Sequence[str],
    skill_snapshot: LoadedSkillSnapshot | None,
    query: Any,
    prefix: Any = None,
    limit: Any = DEFAULT_SEARCH_SKILLS_LIMIT,
) -> dict[str, Any]:
    """Search ``onDemandEntries`` in ``skill_snapshot`` with query, optional prefix, and clamped limit."""
    if not isinstance(query, str) or not query.strip():
        raise ServiceError("invalid-arguments", 400, {"field": "query"})
    if prefix is not None and not is_valid_skill_prefix(prefix):
        raise ServiceError("invalid-arguments", 400, {"field": "prefix"})
    if type(limit) is not int or limit < 1:
        raise ServiceError("invalid-arguments", 400, {"field": "limit"})

    eff_limit = min(limit, MAX_SEARCH_SKILLS_LIMIT)
    clean_query = query.strip()

    disc = resolve_skill_disclosure(
        profile_id=profile_id,
        loaded_skill_ids=loaded_skill_ids,
        skill_snapshot=skill_snapshot,
    )
    on_demand_ids: tuple[str, ...] = disc["on_demand_ids"]

    candidates: list[tuple[str, dict[str, Any]]] = []
    if skill_snapshot is not None:
        for sid in on_demand_ids:
            if prefix is not None and not sid.startswith(prefix):
                continue
            entry = skill_snapshot.skills.get(sid)
            if entry is not None:
                candidates.append((sid, entry))

    scored: list[tuple[int, str, dict[str, Any]]] = []
    if clean_query == "*":
        for sid, entry in candidates:
            scored.append((1, sid, entry))
    else:
        q_lower = clean_query.lower()
        tokens = [t for t in q_lower.split() if t]
        for sid, entry in candidates:
            id_low = sid.lower()
            name_low = str(entry.get("name") or "").lower()
            desc_low = str(entry.get("description") or "").lower()
            when_low = str(entry.get("whenToUse") or "").lower()
            compat_low = str(entry.get("compatibility") or "").lower()
            meta_low = " ".join(
                f"{k} {v}" for k, v in (entry.get("metadata") or {}).items()
            ).lower()
            hay = f"{id_low} {name_low} {desc_low} {when_low} {compat_low} {meta_low}"
            score = 0
            for tok in tokens:
                if tok in id_low or tok in name_low:
                    score += 3
                elif tok in desc_low or tok in when_low:
                    score += 2
                elif tok in hay:
                    score += 1
            if score > 0:
                scored.append((score, sid, entry))

    scored.sort(key=lambda item: (-item[0], item[1]))
    matches: list[dict[str, Any]] = []
    for _sc, sid, entry in scored[:eff_limit]:
        item: dict[str, Any] = {
            "id": sid,
            "name": entry.get("name") or sid.rsplit("/", 1)[-1],
            "description": entry["description"],
        }
        if entry.get("whenToUse"):
            item["whenToUse"] = entry["whenToUse"]
        matches.append(item)

    result: dict[str, Any] = {
        "query": clean_query,
        "totalMatched": len(scored),
        "matches": matches,
    }
    if prefix is not None:
        result["prefix"] = prefix
    return result
