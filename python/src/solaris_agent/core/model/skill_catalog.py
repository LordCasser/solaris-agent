"""Skill catalog discovery and Markdown file loading for Layer 3 knowledge injection."""

from pathlib import Path
from typing import Any

from ...errors import ServiceError


def _safe_skill_path(directory: str, skill_id: str) -> Path:
    root = Path(directory).resolve()
    candidate = (root / f"{skill_id}.md").resolve()
    if not candidate.is_relative_to(root):
        raise ServiceError("invalid-arguments", 400, {"skillId": skill_id})
    return candidate


def load_skill_file(directory: str, skill_id: str) -> str:
    """Read one ``<skill_id>.md`` file from ``directory``."""
    path = _safe_skill_path(directory, skill_id)
    if not path.is_file():
        raise ServiceError("invalid-arguments", 404, {"skillId": skill_id})
    return path.read_text(encoding="utf-8")


def load_active_skills(profile: Any, loaded_skill_ids: list[str] | tuple[str, ...]) -> list[dict[str, str]]:
    """Load default skills plus dynamically loaded skills for a conversation."""
    knowledge = profile.knowledge
    if not isinstance(knowledge, dict):
        return []
    skills_dir = knowledge.get("skillsDirectory")
    disc = knowledge.get("discoverableSkills")
    disc_dir = disc.get("directory") if isinstance(disc, dict) else None
    ordered: list[str] = []
    seen: set[str] = set()
    for sid in list(knowledge.get("defaultSkills") or []) + list(loaded_skill_ids):
        if sid not in seen:
            seen.add(sid)
            ordered.append(sid)
    out: list[dict[str, str]] = []
    for sid in ordered:
        for base in (skills_dir, disc_dir):
            if not base:
                continue
            path = _safe_skill_path(base, sid)
            if path.is_file():
                out.append({"id": sid, "content": path.read_text(encoding="utf-8")})
                break
    return out


def render_skill_catalog(profile: Any) -> str | None:
    """Render discoverable skills directory summary within optional token budget."""
    knowledge = profile.knowledge
    if not isinstance(knowledge, dict):
        return None
    disc = knowledge.get("discoverableSkills")
    if not isinstance(disc, dict):
        return None
    entries = disc.get("entries") or []
    if not entries:
        return None
    budget_tokens = disc.get("catalogBudgetTokens")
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
    knowledge = profile.knowledge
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
