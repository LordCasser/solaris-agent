"""Frozen session skill snapshot persistence, strict two-phase refresh, and catalog disclosure."""

from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import stat as stat_mod
from typing import Any, Iterable

from ...errors import ServiceError
from ...storage.journal_index import _fsync_directory
from ...util.ids import new_ref

DEFAULT_CATALOG_BUDGET_TOKENS = 1024


@dataclass(frozen=True)
class LoadedSkillSnapshot:
    """Immutable in-memory skill snapshot bound to one open Session."""

    bodies: dict[str, str] = field(default_factory=dict)
    entries: tuple[dict[str, str], ...] = ()
    catalog_budget_tokens: int = DEFAULT_CATALOG_BUDGET_TOKENS

    def to_dict(self) -> dict[str, Any]:
        return {
            "bodies": dict(self.bodies),
            "entries": [dict(e) for e in self.entries],
            "catalogBudgetTokens": self.catalog_budget_tokens,
        }

    @classmethod
    def from_dict(cls, raw: Any) -> "LoadedSkillSnapshot":
        if not isinstance(raw, dict):
            return cls()
        raw_bodies = raw.get("bodies")
        bodies = (
            {k: v for k, v in raw_bodies.items() if isinstance(k, str) and isinstance(v, str)}
            if isinstance(raw_bodies, dict)
            else {}
        )
        raw_entries = raw.get("entries")
        entries: list[dict[str, str]] = []
        if isinstance(raw_entries, list):
            for e in raw_entries:
                if (
                    isinstance(e, dict)
                    and isinstance(e.get("id"), str)
                    and isinstance(e.get("description"), str)
                    and isinstance(e.get("whenToUse"), str)
                ):
                    entries.append({
                        "id": e["id"],
                        "description": e["description"],
                        "whenToUse": e["whenToUse"],
                    })
        budget = raw.get("catalogBudgetTokens")
        eff_budget = budget if (type(budget) is int and budget > 0) else DEFAULT_CATALOG_BUDGET_TOKENS
        return cls(bodies=bodies, entries=tuple(entries), catalog_budget_tokens=eff_budget)


def _read_skill_body_from_disk(directory: str, skill_id: str, *, strict: bool) -> str | None:
    if not directory or ".." in skill_id or skill_id.startswith("/") or "\\" in skill_id:
        if strict:
            raise ServiceError("storage-failed", 503, {"skillId": skill_id, "reason": "invalid-skill-path"})
        return None
    try:
        root = Path(directory).resolve()
    except OSError:
        if strict:
            raise ServiceError("storage-failed", 503, {"skillId": skill_id, "reason": "skill-dir-unreadable"}) from None
        return None

    # Support both `<dir>/<id>/SKILL.md` and `<dir>/<id>.md`, rejecting symlinks and traversal.
    candidates = [
        root.joinpath(*skill_id.split("/"), "SKILL.md"),
        root / f"{skill_id}.md",
    ]
    last_err: OSError | None = None
    for candidate in candidates:
        try:
            resolved_parent = candidate.parent.resolve()
            if not resolved_parent.is_relative_to(root):
                continue
            st = os.lstat(candidate)
            if stat_mod.S_ISLNK(st.st_mode) or not stat_mod.S_ISREG(st.st_mode):
                if strict:
                    raise ServiceError("storage-failed", 503, {"skillId": skill_id, "reason": "skill-not-regular-file"})
                continue
            # Also reject symlinked intermediate skill directory when using `<id>/SKILL.md`.
            if candidate.name == "SKILL.md":
                dir_st = os.lstat(candidate.parent)
                if stat_mod.S_ISLNK(dir_st.st_mode):
                    if strict:
                        raise ServiceError("storage-failed", 503, {"skillId": skill_id, "reason": "skill-symlink-forbidden"})
                    continue
            return candidate.read_text(encoding="utf-8")
        except FileNotFoundError:
            continue
        except OSError as exc:
            last_err = exc
            if strict:
                raise ServiceError("storage-failed", 503, {"skillId": skill_id, "reason": "skill-unreadable"}) from None
            return None

    if strict:
        reason = "skill-unreadable" if last_err is not None else "skill-not-found"
        raise ServiceError("storage-failed", 503, {"skillId": skill_id, "reason": reason})
    return None


def scan_skill_snapshot(
    profiles: Iterable[Any],
    *,
    strict: bool = False,
) -> LoadedSkillSnapshot:
    """Scan declared skill files across all profiles into a frozen ``LoadedSkillSnapshot``."""
    bodies: dict[str, str] = {}
    entries_by_id: dict[str, dict[str, str]] = {}
    catalog_budget = DEFAULT_CATALOG_BUDGET_TOKENS

    for profile in profiles:
        knowledge = getattr(profile, "knowledge", None)
        if not isinstance(knowledge, dict):
            continue
        skills_dir = knowledge.get("skillsDirectory")
        default_skills = list(knowledge.get("defaultSkills") or ())
        on_demand = list(knowledge.get("onDemandSkills") or ())
        on_demand_set = set(on_demand)

        if default_skills or on_demand:
            if not isinstance(skills_dir, str) or not skills_dir:
                if strict:
                    raise ServiceError("storage-failed", 503, {"reason": "skills-directory-missing"})
            else:
                for sid in [*default_skills, *on_demand]:
                    if sid in bodies:
                        continue
                    body = _read_skill_body_from_disk(skills_dir, sid, strict=strict)
                    if body is not None:
                        bodies[sid] = body
                        if sid in on_demand_set and sid not in entries_by_id:
                            entries_by_id[sid] = {
                                "id": sid,
                                "description": sid,
                                "whenToUse": "on-demand skill",
                            }

        disc = knowledge.get("discoverableSkills")
        if isinstance(disc, dict):
            budget_tok = disc.get("catalogBudgetTokens")
            if type(budget_tok) is int and budget_tok > 0:
                catalog_budget = min(catalog_budget, budget_tok)
            disc_dir = disc.get("directory")
            for entry in disc.get("entries") or ():
                if not isinstance(entry, dict) or not isinstance(entry.get("id"), str):
                    continue
                eid = entry["id"]
                body = _read_skill_body_from_disk(disc_dir, eid, strict=strict)
                if body is not None:
                    bodies[eid] = body
                    entries_by_id[eid] = {
                        "id": eid,
                        "description": entry["description"],
                        "whenToUse": entry["whenToUse"],
                    }

    return LoadedSkillSnapshot(
        bodies=bodies,
        entries=tuple(entries_by_id.values()),
        catalog_budget_tokens=catalog_budget,
    )


def stage_skill_snapshot(skills_path: Path, snapshot: LoadedSkillSnapshot) -> Path:
    """Phase 1 atomic staging: write ``.skills-<ref>.tmp`` + ``fsync`` (even for empty snapshot)."""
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


def capture_skill_snapshot(skills_path: Path, profiles: Iterable[Any]) -> LoadedSkillSnapshot:
    """Capture immutable skill snapshot at session creation and persist ``skills.json`` if non-empty."""
    snapshot = scan_skill_snapshot(profiles, strict=False)
    if snapshot.bodies or snapshot.entries:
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


def load_skill_snapshot(skills_path: Path) -> LoadedSkillSnapshot:
    """Load previously frozen ``skills.json`` on cold open (NEVER rescans original skill directories)."""
    if not skills_path.is_file():
        return LoadedSkillSnapshot()
    try:
        raw = json.loads(skills_path.read_text(encoding="utf-8"))
        return LoadedSkillSnapshot.from_dict(raw)
    except (OSError, ValueError):
        return LoadedSkillSnapshot()


def load_skill_body(
    profile: Any,
    skill_id: str,
    skill_snapshot: LoadedSkillSnapshot | None,
) -> str:
    """Read one allowed skill body strictly from the session's frozen ``skill_snapshot``."""
    knowledge = getattr(profile, "knowledge", None) or {}
    allowed_ids = set(knowledge.get("onDemandSkills") or ())
    disc = knowledge.get("discoverableSkills") or {}
    for e in disc.get("entries") or ():
        if isinstance(e, dict) and isinstance(e.get("id"), str):
            allowed_ids.add(e["id"])
    if skill_id not in allowed_ids:
        raise ServiceError("invalid-arguments", 404, {"skillId": skill_id})
    if skill_snapshot is not None and skill_id in skill_snapshot.bodies:
        return skill_snapshot.bodies[skill_id]
    raise ServiceError("invalid-arguments", 404, {"skillId": skill_id})


def load_active_skills(
    profile: Any,
    loaded_skill_ids: list[str] | tuple[str, ...],
    *,
    skill_snapshot: LoadedSkillSnapshot | None = None,
) -> list[dict[str, str]]:
    """Load default skills plus dynamically loaded skills strictly from frozen ``skill_snapshot``."""
    knowledge = getattr(profile, "knowledge", None)
    if not isinstance(knowledge, dict):
        return []
    ordered: list[str] = []
    seen: set[str] = set()
    for sid in list(knowledge.get("defaultSkills") or []) + list(loaded_skill_ids):
        if sid not in seen:
            seen.add(sid)
            ordered.append(sid)
    if not ordered:
        return []
    out: list[dict[str, str]] = []
    if skill_snapshot is not None:
        for sid in ordered:
            body = skill_snapshot.bodies.get(sid)
            if body is not None:
                out.append({"id": sid, "content": body})
        return out
    return out


def render_skill_catalog(
    profile: Any,
    *,
    skill_snapshot: LoadedSkillSnapshot | None = None,
) -> str | None:
    """Render discoverable skills directory summary within optional token budget."""
    knowledge = getattr(profile, "knowledge", None)
    if not isinstance(knowledge, dict):
        return None
    disc = knowledge.get("discoverableSkills")
    if not isinstance(disc, dict):
        return None
    entries = disc.get("entries") or []
    if not entries:
        return None
    budget_tokens = disc.get("catalogBudgetTokens")
    if budget_tokens is None and skill_snapshot is not None:
        budget_tokens = skill_snapshot.catalog_budget_tokens
    char_limit = budget_tokens * 3 if isinstance(budget_tokens, int) else None
    lines = ["<available_skills>"]
    used = len(lines[0])
    for entry in entries:
        line = f"- {entry['id']}: {entry['description']} (when: {entry['whenToUse']})"
        if char_limit is not None and used + len(line) + 1 > char_limit:
            break
        lines.append(line)
        used += len(line) + 1
    lines.append("</available_skills>")
    return "\n".join(lines)


def search_discoverable_skills(profile: Any, query: str, limit: int = 8) -> list[dict[str, str]]:
    """Simple case-insensitive keyword search over discoverable skills."""
    knowledge = getattr(profile, "knowledge", None)
    if not isinstance(knowledge, dict):
        return []
    disc = knowledge.get("discoverableSkills")
    if not isinstance(disc, dict):
        return []
    q = query.strip().lower()
    tokens = [tok for tok in q.split() if tok]
    scored: list[tuple[int, dict[str, str]]] = []
    for entry in disc.get("entries") or []:
        hay = f"{entry['id']} {entry['description']} {entry['whenToUse']}".lower()
        score = sum(1 for tok in tokens if tok in hay) if tokens else 1
        if score > 0:
            scored.append((score, dict(entry)))
    scored.sort(key=lambda pair: (-pair[0], pair[1]["id"]))
    return [item for _, item in scored[:limit]]
