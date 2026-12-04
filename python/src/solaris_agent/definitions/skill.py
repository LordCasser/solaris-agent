"""Agent Skills data types, unified ASCII SKILL_ID / SKILL_PATTERN validators, and SpawnResolution."""

from dataclasses import dataclass
import hashlib
from typing import Any, Literal, Sequence

from ..errors import ServiceError
from .config_options import SKILL_ID, SKILL_SEGMENT

MAX_SKILL_ID_BYTES = 128
MAX_SKILL_ID_SEGMENTS = 8
MAX_SKILL_BODY_BYTES = 2 * 1024 * 1024
MAX_SKILL_RESOURCES_PER_SKILL = 128
MAX_SKILL_RESOURCE_PATH_BYTES = 512
DEFAULT_SKILL_CATALOG_BUDGET_TOKENS = 2048
SKILL_INLINE_RECEIPT_BYTES = 32 * 1024
MAX_SPAWN_SKILLS = 64

SkillResourceKind = Literal["script", "reference", "asset", "other"]
SkillDisclosureMode = Literal["auto", "inline", "search_only"]
SkillInheritMode = Literal["none", "intersect"]
SkillDiagnosticSeverity = Literal["warning", "error"]
SkillValidationMode = Literal["lenient", "strict"]
SkillIdStrategy = Literal["relative-path", "name"]
SkillDuplicateStrategy = Literal["first-wins", "last-wins", "error"]

VALID_SKILL_RESOURCE_KINDS: tuple[str, ...] = ("script", "reference", "asset", "other")
VALID_SKILL_DISCLOSURES: tuple[str, ...] = ("auto", "inline", "search_only")
VALID_INHERIT_SKILLS: tuple[str, ...] = ("none", "intersect")

_HOST_ONLY_SKILL_KEYS: frozenset[str] = frozenset({
    "rootDir",
    "root_dir",
    "skillDir",
    "skill_dir",
    "filePath",
    "file_path",
    "sha256",
    "resourcesTruncated",
    "resources_truncated",
})

_ALLOWED_SKILL_DICT_KEYS: frozenset[str] = frozenset({
    "id",
    "name",
    "description",
    "whenToUse",
    "when_to_use",
    "body",
    "license",
    "compatibility",
    "metadata",
    "allowedTools",
    "allowed_tools",
    "resources",
}) | _HOST_ONLY_SKILL_KEYS


class _InheritMetadataSentinel:
    """Sentinel indicating ``SpawnResolution.metadata`` was omitted (inherit parent metadata)."""

    def __repr__(self) -> str:
        return "INHERIT_METADATA"


INHERIT_METADATA = _InheritMetadataSentinel()


class _UnsetSpawnFieldSentinel:
    """Internal sentinel distinguishing omitted ``SpawnResolution`` fields from explicit ``None``."""

    def __repr__(self) -> str:
        return "UNSET_SPAWN_FIELD"


UNSET_SPAWN_FIELD = _UnsetSpawnFieldSentinel()


def _has_control_chars(value: str) -> bool:
    return any(ord(ch) < 0x20 or 0x7F <= ord(ch) <= 0x9F for ch in value)


def is_valid_skill_id(value: Any) -> bool:
    """Validate a unified ASCII SKILL_ID: 1..8 segments, <= 128 UTF-8 bytes, safe relative namespace."""
    if not isinstance(value, str) or not value:
        return False
    encoded = value.encode("utf-8")
    if len(encoded) > MAX_SKILL_ID_BYTES or not value.isascii():
        return False
    if (
        value.startswith("/")
        or value.endswith("/")
        or "//" in value
        or "\\" in value
        or "*" in value
        or "\0" in value
        or _has_control_chars(value)
    ):
        return False
    segments = value.split("/")
    if not (1 <= len(segments) <= MAX_SKILL_ID_SEGMENTS):
        return False
    for seg in segments:
        if seg in (".", "..") or SKILL_SEGMENT.fullmatch(seg) is None:
            return False
    return SKILL_ID.fullmatch(value) is not None


def is_valid_skill_pattern(value: Any) -> bool:
    """Validate a ``Profile.knowledge.allowedSkills`` pattern: ``*``, exact SKILL_ID, or trailing ``*``."""
    if not isinstance(value, str) or not value:
        return False
    if value == "*":
        return True
    if "*" not in value:
        return is_valid_skill_id(value)
    if not value.endswith("*") or value.count("*") != 1:
        return False
    prefix = value[:-1]
    if not prefix or not prefix.isascii() or len(prefix.encode("utf-8")) > MAX_SKILL_ID_BYTES:
        return False
    if prefix.endswith("/"):
        return is_valid_skill_id(prefix[:-1])
    return is_valid_skill_id(prefix)


def match_skill_pattern(skill_id: str, pattern: str) -> bool:
    """True iff ``skill_id`` matches ``pattern``."""
    if pattern == "*":
        return True
    if pattern.endswith("*"):
        return skill_id.startswith(pattern[:-1])
    return skill_id == pattern


def match_any_skill_pattern(skill_id: str, patterns: Sequence[str]) -> bool:
    return any(match_skill_pattern(skill_id, pat) for pat in patterns)


def is_valid_skill_prefix(prefix: Any) -> bool:
    """Validate a read/search prefix filter (non-empty safe ASCII relative prefix; no leading '/', '//', '..', '\\', '*', control chars)."""
    if not isinstance(prefix, str) or not prefix:
        return False
    if (
        not prefix.isascii()
        or len(prefix.encode("utf-8")) > MAX_SKILL_ID_BYTES
        or prefix.startswith("/")
        or "//" in prefix
        or "\\" in prefix
        or "*" in prefix
        or "\0" in prefix
        or _has_control_chars(prefix)
    ):
        return False
    trimmed = prefix[:-1] if prefix.endswith("/") else prefix
    if not trimmed:
        return False
    parts = trimmed.split("/")
    if not (1 <= len(parts) <= MAX_SKILL_ID_SEGMENTS):
        return False
    for seg in parts:
        if not seg or seg in (".", "..") or SKILL_SEGMENT.fullmatch(seg) is None:
            return False
    return True


def is_valid_skill_resource_path(path: Any) -> bool:
    """Validate a safe relative POSIX bundled resource path inside a skill directory."""
    if not isinstance(path, str) or not path:
        return False
    if (
        path.startswith("/")
        or path.endswith("/")
        or "//" in path
        or "\\" in path
        or "\0" in path
        or _has_control_chars(path)
        or len(path.encode("utf-8")) > MAX_SKILL_RESOURCE_PATH_BYTES
    ):
        return False
    if path == "SKILL.md":
        return False
    for seg in path.split("/"):
        if not seg or seg in (".", ".."):
            return False
    return True


def classify_skill_resource_kind(rel_posix_path: str) -> SkillResourceKind:
    """Classify a relative POSIX path per agentskills.io directory conventions."""
    if rel_posix_path.startswith("scripts/"):
        return "script"
    if rel_posix_path.startswith("references/"):
        return "reference"
    if rel_posix_path.startswith("assets/"):
        return "asset"
    return "other"


@dataclass(frozen=True)
class SkillResourceEntry:
    """Metadata for one bundled non-symlink regular file in a skill directory (never pre-reads content)."""

    path: str
    kind: SkillResourceKind
    bytes: int | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"path": self.path, "kind": self.kind}
        if self.bytes is not None:
            out["bytes"] = self.bytes
        return out


@dataclass(frozen=True)
class SkillDiscoveryDiagnostic:
    """Structured diagnostic emitted by ``parse_skill_markdown``, ``parse_skill_dir``, or ``discover_skills``."""

    severity: SkillDiagnosticSeverity
    code: str
    message: str
    path: str | None = None
    skill_id: str | None = None

    @property
    def skillId(self) -> str | None:
        return self.skill_id

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "severity": self.severity,
            "code": self.code,
            "message": self.message,
        }
        if self.path is not None:
            out["path"] = self.path
        if self.skill_id is not None:
            out["skillId"] = self.skill_id
        return out


@dataclass(frozen=True)
class ParsedSkill:
    """Pure string-parsed representation of one ``SKILL.md`` document."""

    name: str | None
    description: str
    body: str
    when_to_use: str | None = None
    license: str | None = None
    compatibility: str | None = None
    metadata: dict[str, str] | None = None
    allowed_tools: tuple[str, ...] | None = None

    @property
    def whenToUse(self) -> str | None:
        return self.when_to_use

    @property
    def allowedTools(self) -> tuple[str, ...] | None:
        return self.allowed_tools


@dataclass(frozen=True)
class SkillMarkdownParseResult:
    """Return value of ``parse_skill_markdown``."""

    skill: ParsedSkill | None
    diagnostics: tuple[SkillDiscoveryDiagnostic, ...] = ()


@dataclass(frozen=True)
class SkillDefinition:
    """Pure-data server-registered skill definition (strictly zero host filesystem paths)."""

    id: str
    description: str
    body: str
    name: str | None = None
    when_to_use: str | None = None
    license: str | None = None
    compatibility: str | None = None
    metadata: dict[str, str] | None = None
    allowed_tools: tuple[str, ...] | None = None
    resources: tuple[SkillResourceEntry, ...] | None = None

    @property
    def whenToUse(self) -> str | None:
        return self.when_to_use

    @property
    def allowedTools(self) -> tuple[str, ...] | None:
        return self.allowed_tools


@dataclass(frozen=True)
class DiscoveredSkill:
    """Host-side disk-discovered skill produced by ``parse_skill_dir`` / ``discover_skills``.

    Can be passed directly into ``create_agent_server(skills=...)`` or ``server.update_surface(skills=...)``;
    ``AgentServer`` automatically strips ``root_dir``, ``skill_dir``, ``file_path``, ``sha256``,
    and ``resources_truncated`` before storing in ``HostSurfaceSnapshot`` or persisting on disk.
    """

    id: str
    description: str
    body: str
    sha256: str
    name: str | None = None
    when_to_use: str | None = None
    license: str | None = None
    compatibility: str | None = None
    metadata: dict[str, str] | None = None
    allowed_tools: tuple[str, ...] | None = None
    resources: tuple[SkillResourceEntry, ...] | None = None
    resources_truncated: bool = False
    root_dir: str | None = None
    skill_dir: str = ""
    file_path: str = ""

    @property
    def whenToUse(self) -> str | None:
        return self.when_to_use

    @property
    def allowedTools(self) -> tuple[str, ...] | None:
        return self.allowed_tools

    @property
    def resourcesTruncated(self) -> bool:
        return self.resources_truncated

    @property
    def rootDir(self) -> str | None:
        return self.root_dir

    @property
    def skillDir(self) -> str:
        return self.skill_dir

    @property
    def filePath(self) -> str:
        return self.file_path


@dataclass(frozen=True)
class SkillDirParseResult:
    """Return value of ``parse_skill_dir``."""

    skill: DiscoveredSkill | None
    diagnostics: tuple[SkillDiscoveryDiagnostic, ...] = ()


@dataclass(frozen=True)
class SkillDiscoveryResult:
    """Return value of ``discover_skills``."""

    skills: tuple[DiscoveredSkill, ...] = ()
    diagnostics: tuple[SkillDiscoveryDiagnostic, ...] = ()


@dataclass(frozen=True)
class SpawnResolution:
    """Optional structured return object for ``AgentServer`` ``resolve_spawn`` hook.

    ``metadata`` defaults to ``INHERIT_METADATA`` (inherit parent metadata); passing ``metadata=None``
    explicitly clears metadata on the child conversation.
    ``model``, ``effort``, and ``max_output_tokens`` default to ``UNSET_SPAWN_FIELD`` (omitted):
    explicit ``model=None`` is rejected with ``400 invalid-spawn-resolution``, explicit ``effort=None``
    clears reasoning effort, and explicit ``max_output_tokens=None`` falls back/clamps to profile defaults.
    """

    metadata: Any = INHERIT_METADATA
    skills: Sequence[str] | None = None
    instruction_preset: str | None = None
    initial_tasks: Sequence[dict[str, Any]] | None = None
    model: Any = UNSET_SPAWN_FIELD
    effort: Any = UNSET_SPAWN_FIELD
    max_output_tokens: Any = UNSET_SPAWN_FIELD

    @property
    def instructionPreset(self) -> str | None:
        return self.instruction_preset

    @property
    def initialTasks(self) -> Sequence[dict[str, Any]] | None:
        return self.initial_tasks

    @property
    def maxOutputTokens(self) -> Any:
        return self.max_output_tokens


def _invalid_skill(details: dict[str, Any] | None = None) -> ServiceError:
    return ServiceError("invalid-skill", 400, details)


def _normalize_resources(raw_resources: Any) -> tuple[SkillResourceEntry, ...] | None:
    if raw_resources is None:
        return None
    if not isinstance(raw_resources, (list, tuple)):
        raise _invalid_skill({"field": "resources"})
    by_path: dict[str, SkillResourceEntry] = {}
    for item in raw_resources:
        if isinstance(item, SkillResourceEntry):
            path = item.path
            kind = item.kind
            size = item.bytes
        elif isinstance(item, str):
            path = item
            kind = classify_skill_resource_kind(path)
            size = None
        elif isinstance(item, dict):
            extra = set(item) - {"path", "kind", "bytes"}
            if extra or "path" not in item:
                raise _invalid_skill({"field": "resources", "unknownFields": sorted(extra)})
            path = item["path"]
            kind = item.get("kind")
            size = item.get("bytes")
            if kind is None and isinstance(path, str):
                kind = classify_skill_resource_kind(path)
        else:
            raise _invalid_skill({"field": "resources"})

        if not is_valid_skill_resource_path(path):
            raise _invalid_skill({"field": "resources.path", "path": path})
        if not isinstance(kind, str) or kind not in VALID_SKILL_RESOURCE_KINDS:
            raise _invalid_skill({"field": "resources.kind", "kind": kind})
        if size is not None and (type(size) is not int or size < 0):
            raise _invalid_skill({"field": "resources.bytes"})
        by_path[path] = SkillResourceEntry(path=path, kind=kind, bytes=size)  # type: ignore[arg-type]

    if not by_path:
        return None
    return tuple(by_path[p] for p in sorted(by_path))


def normalize_skill_definition(raw: Any) -> tuple[SkillDefinition, str, int]:
    """Validate and normalize a ``SkillDefinition``, ``DiscoveredSkill``, or plain dict.

    Silently strips known host-only fields (``rootDir``, ``skillDir``, ``filePath``,
    ``sha256``, ``resourcesTruncated``) and returns ``(clean_skill, sha256_hex, body_utf8_bytes)``.
    """
    if isinstance(raw, (SkillDefinition, DiscoveredSkill)):
        sid = raw.id
        name = raw.name
        description = raw.description
        when_to_use = raw.when_to_use
        body = raw.body
        license_val = raw.license
        compatibility = raw.compatibility
        metadata = raw.metadata
        allowed_tools = raw.allowed_tools
        resources = raw.resources
    elif isinstance(raw, dict):
        unknown = set(raw) - _ALLOWED_SKILL_DICT_KEYS
        if unknown:
            raise _invalid_skill({"unknownFields": sorted(unknown)})
        for camel, snake in (("whenToUse", "when_to_use"), ("allowedTools", "allowed_tools")):
            if camel in raw and snake in raw:
                raise _invalid_skill({"field": camel})
        sid = raw.get("id")
        name = raw.get("name")
        description = raw.get("description")
        when_to_use = raw.get("whenToUse", raw.get("when_to_use"))
        body = raw.get("body")
        license_val = raw.get("license")
        compatibility = raw.get("compatibility")
        metadata = raw.get("metadata")
        allowed_tools = raw.get("allowedTools", raw.get("allowed_tools"))
        resources = raw.get("resources")
    else:
        raise _invalid_skill()

    if not is_valid_skill_id(sid):
        raise _invalid_skill({"field": "id", "skillId": sid})
    assert isinstance(sid, str)

    if name is not None:
        if not isinstance(name, str) or not name.strip():
            raise _invalid_skill({"field": "name", "skillId": sid})
        clean_name: str | None = name.strip()
    else:
        clean_name = None

    if not isinstance(description, str) or not description.strip():
        raise _invalid_skill({"field": "description", "skillId": sid})
    clean_desc = description.strip()

    clean_when: str | None = None
    if when_to_use is not None:
        if not isinstance(when_to_use, str) or not when_to_use.strip():
            raise _invalid_skill({"field": "whenToUse", "skillId": sid})
        clean_when = when_to_use.strip()

    if not isinstance(body, str) or not body.strip():
        raise _invalid_skill({"field": "body", "skillId": sid})
    body_bytes = body.encode("utf-8")
    if len(body_bytes) > MAX_SKILL_BODY_BYTES:
        raise _invalid_skill({"field": "body", "skillId": sid, "maxBytes": MAX_SKILL_BODY_BYTES})
    body_sha = hashlib.sha256(body_bytes).hexdigest()

    clean_license: str | None = None
    if license_val is not None:
        if not isinstance(license_val, str) or not license_val.strip():
            raise _invalid_skill({"field": "license", "skillId": sid})
        clean_license = license_val.strip()

    clean_compat: str | None = None
    if compatibility is not None:
        if not isinstance(compatibility, str) or not compatibility.strip():
            raise _invalid_skill({"field": "compatibility", "skillId": sid})
        clean_compat = compatibility.strip()

    clean_meta: dict[str, str] | None = None
    if metadata is not None:
        if not isinstance(metadata, dict):
            raise _invalid_skill({"field": "metadata", "skillId": sid})
        clean_meta = {}
        for k, v in metadata.items():
            if not isinstance(k, str) or not k or not isinstance(v, str):
                raise _invalid_skill({"field": "metadata", "skillId": sid})
            clean_meta[k] = v
        if not clean_meta:
            clean_meta = None

    clean_allowed_tools: tuple[str, ...] | None = None
    if allowed_tools is not None:
        if not isinstance(allowed_tools, (list, tuple)):
            raise _invalid_skill({"field": "allowedTools", "skillId": sid})
        items: list[str] = []
        for t in allowed_tools:
            if not isinstance(t, str) or not t.strip():
                raise _invalid_skill({"field": "allowedTools", "skillId": sid})
            items.append(t.strip())
        clean_allowed_tools = tuple(items) if items else None

    clean_resources = _normalize_resources(resources)

    clean_skill = SkillDefinition(
        id=sid,
        name=clean_name,
        description=clean_desc,
        when_to_use=clean_when,
        body=body,
        license=clean_license,
        compatibility=clean_compat,
        metadata=clean_meta,
        allowed_tools=clean_allowed_tools,
        resources=clean_resources,
    )
    return clean_skill, body_sha, len(body_bytes)


def skill_canonical_descriptor(
    skill: SkillDefinition,
    sha256_hex: str,
    utf8_bytes: int,
) -> dict[str, Any]:
    """Deterministic pure-data skill descriptor for ``HostSurfaceSnapshot.canonical_descriptor`` and ``skills_changed``."""
    effective_name = skill.name if skill.name is not None else skill.id.rsplit("/", 1)[-1]
    out: dict[str, Any] = {
        "id": skill.id,
        "name": effective_name,
        "description": skill.description,
        "sha256": sha256_hex,
        "bytes": utf8_bytes,
    }
    if skill.when_to_use is not None:
        out["whenToUse"] = skill.when_to_use
    if skill.license is not None:
        out["license"] = skill.license
    if skill.compatibility is not None:
        out["compatibility"] = skill.compatibility
    if skill.metadata:
        out["metadata"] = {k: skill.metadata[k] for k in sorted(skill.metadata)}
    if skill.allowed_tools:
        out["allowedTools"] = list(skill.allowed_tools)
    if skill.resources:
        out["resources"] = [r.to_dict() for r in skill.resources]
    return out


def skill_summary(
    skill: SkillDefinition,
    sha256_hex: str,
    utf8_bytes: int,
) -> dict[str, Any]:
    """Read-only summary returned by ``AgentServer.list_skills`` (strictly omits ``body`` and host paths)."""
    return skill_canonical_descriptor(skill, sha256_hex, utf8_bytes)
