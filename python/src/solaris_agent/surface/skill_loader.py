"""Unified in-memory Agent Skills loader with zero-dependency debounced directory & resource watcher.

L3 ``surface/`` module with ZERO upward imports into L4/L5. ``AgentServer`` binds via the
abstract L3 ``SkillSurfaceSink`` protocol and unbinds explicitly on ``server.close()``.
"""

from __future__ import annotations

import asyncio
from collections import deque
import contextvars
import copy
from dataclasses import dataclass, replace
import hashlib
import inspect
import os
from pathlib import Path
import stat as stat_mod
import threading
import time
from typing import Any, Callable, Protocol, Sequence

from ..definitions.config_options import MAX_SAFE_INT
from ..definitions.skill import (
    MAX_SKILL_RESOURCES_PER_SKILL,
    DiscoveredSkill,
    SkillDefinition,
    SkillDiscoveryDiagnostic,
    is_valid_skill_id,
    is_valid_skill_prefix,
    normalize_skill_definition,
    skill_canonical_descriptor,
    skill_summary,
)
from ..errors import ServiceError
from .skill_parser import (
    DEFAULT_DISCOVER_MAX_DEPTH,
    DEFAULT_DISCOVER_MAX_DIRECTORIES,
    DEFAULT_IGNORED_SKILL_DIRS,
    discover_skills,
)

DEFAULT_WATCH_POLL_INTERVAL_MS = 1000
MIN_WATCH_POLL_INTERVAL_MS = 50
DEFAULT_WATCH_DEBOUNCE_MS = 150

_ALLOWED_LOADER_KEYS: frozenset[str] = frozenset({
    "roots",
    "staticSkills",
    "static_skills",
    "transform",
    "discoverOptions",
    "discover_options",
    "watch",
    "onReload",
    "on_reload",
})

_ALLOWED_WATCH_KEYS: frozenset[str] = frozenset({
    "enabled",
    "pollIntervalMs",
    "poll_interval_ms",
    "debounceMs",
    "debounce_ms",
})

_ALLOWED_DISCOVER_KEYS: frozenset[str] = frozenset({
    "validation",
    "idStrategy",
    "id_strategy",
    "idPrefix",
    "id_prefix",
    "onDuplicate",
    "on_duplicate",
    "maxDepth",
    "max_depth",
    "maxDirectories",
    "max_directories",
    "maxResourcesPerSkill",
    "max_resources_per_skill",
    "ignoreDirs",
    "ignore_dirs",
})


class SkillSurfaceSink(Protocol):
    """L3 push sink implemented by L5 ``AgentServer`` to apply atomic skill catalog updates."""

    async def apply_skills(self, skills: Sequence[SkillDefinition]) -> dict[str, Any]:
        """Atomically publish ``skills`` into the server's ``HostSurfaceSnapshot``."""
        ...


@dataclass(frozen=True)
class SkillLoaderWatchOptions:
    """Validated watch configuration for ``SkillLoader``."""

    enabled: bool = False
    poll_interval_ms: int = DEFAULT_WATCH_POLL_INTERVAL_MS
    debounce_ms: int = DEFAULT_WATCH_DEBOUNCE_MS

    @property
    def pollIntervalMs(self) -> int:
        return self.poll_interval_ms

    @property
    def debounceMs(self) -> int:
        return self.debounce_ms


@dataclass(frozen=True)
class SkillLoaderOptions:
    """Structured options container accepted by ``SkillLoader`` / ``create_skill_loader``."""

    roots: Sequence[str | os.PathLike[str]] = ()
    static_skills: Sequence[Any] = ()
    transform: Callable[[list[DiscoveredSkill], list[SkillDiscoveryDiagnostic]], Sequence[Any]] | None = None
    discover_options: dict[str, Any] | None = None
    watch: SkillLoaderWatchOptions | dict[str, Any] | None = None
    on_reload: Callable[[dict[str, Any]], Any] | None = None


class _BatchLoadError(Exception):
    """Internal wrapper carrying diagnostics collected before a fatal batch error."""

    def __init__(self, error: ServiceError, diagnostics: tuple[SkillDiscoveryDiagnostic, ...]) -> None:
        super().__init__(str(error))
        self.error = error
        self.diagnostics = diagnostics


@dataclass
class _PassRecord:
    future: asyncio.Future[dict[str, Any]]
    from_watcher: bool = False


def _invalid_config(details: dict[str, Any] | None = None) -> ServiceError:
    return ServiceError("invalid-server-config", 400, details)


def _clone_skill_def(skill: SkillDefinition) -> SkillDefinition:
    if skill.metadata is None:
        return skill
    return replace(skill, metadata=dict(skill.metadata))


def _normalize_watch_options(raw: Any) -> SkillLoaderWatchOptions:
    if raw is None:
        return SkillLoaderWatchOptions()
    if isinstance(raw, SkillLoaderWatchOptions):
        enabled = raw.enabled
        poll_ms = raw.poll_interval_ms
        debounce_ms = raw.debounce_ms
    elif isinstance(raw, dict):
        unknown = set(raw) - _ALLOWED_WATCH_KEYS
        if unknown:
            raise _invalid_config({"field": "watch", "unknownFields": sorted(unknown)})
        if "pollIntervalMs" in raw and "poll_interval_ms" in raw:
            raise _invalid_config({"field": "watch.pollIntervalMs"})
        if "debounceMs" in raw and "debounce_ms" in raw:
            raise _invalid_config({"field": "watch.debounceMs"})
        enabled = raw.get("enabled", False)
        poll_ms = raw.get("pollIntervalMs", raw.get("poll_interval_ms", DEFAULT_WATCH_POLL_INTERVAL_MS))
        debounce_ms = raw.get("debounceMs", raw.get("debounce_ms", DEFAULT_WATCH_DEBOUNCE_MS))
    else:
        raise _invalid_config({"field": "watch"})

    if type(enabled) is not bool:
        raise _invalid_config({"field": "watch.enabled"})
    if type(poll_ms) is not int or poll_ms < MIN_WATCH_POLL_INTERVAL_MS or poll_ms > MAX_SAFE_INT:
        raise _invalid_config(
            {"field": "watch.pollIntervalMs", "min": MIN_WATCH_POLL_INTERVAL_MS}
        )
    if type(debounce_ms) is not int or debounce_ms < 0 or debounce_ms > MAX_SAFE_INT:
        raise _invalid_config({"field": "watch.debounceMs", "min": 0})

    return SkillLoaderWatchOptions(
        enabled=enabled,
        poll_interval_ms=poll_ms,
        debounce_ms=debounce_ms,
    )


def _clone_static_item(item: Any) -> Any:
    """Defensively deep-clone a caller-provided static skill entry at loader construction time."""
    if isinstance(item, SkillDefinition):
        return _clone_skill_def(item)
    if isinstance(item, DiscoveredSkill):
        return replace(
            item,
            metadata=dict(item.metadata) if item.metadata is not None else None,
            allowed_tools=tuple(item.allowed_tools) if item.allowed_tools is not None else None,
            resources=tuple(replace(r) for r in item.resources) if item.resources is not None else None,
        )
    if isinstance(item, (dict, list, tuple, set)):
        return copy.deepcopy(item)
    return item


def _normalize_discover_options(raw: Any) -> dict[str, Any]:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise _invalid_config({"field": "discoverOptions"})
    unknown = set(raw) - _ALLOWED_DISCOVER_KEYS
    if unknown:
        raise _invalid_config({"field": "discoverOptions", "unknownFields": sorted(unknown)})
    pairs = (
        ("idStrategy", "id_strategy"),
        ("idPrefix", "id_prefix"),
        ("onDuplicate", "on_duplicate"),
        ("maxDepth", "max_depth"),
        ("maxDirectories", "max_directories"),
        ("maxResourcesPerSkill", "max_resources_per_skill"),
        ("ignoreDirs", "ignore_dirs"),
    )
    for camel, snake in pairs:
        if camel in raw and snake in raw:
            raise _invalid_config({"field": f"discoverOptions.{camel}"})

    out: dict[str, Any] = {}
    if "validation" in raw and raw["validation"] is not None:
        val_mode = raw["validation"]
        if not isinstance(val_mode, str) or val_mode not in ("lenient", "strict"):
            raise _invalid_config({"field": "discoverOptions.validation"})
        out["validation"] = val_mode

    for camel, snake in pairs:
        if camel in raw:
            val = raw[camel]
        elif snake in raw:
            val = raw[snake]
        else:
            continue
        if val is None:
            continue
        if snake == "id_strategy":
            if not isinstance(val, str) or val not in ("relative-path", "name"):
                raise _invalid_config({"field": "discoverOptions.idStrategy"})
            out[snake] = val
        elif snake == "id_prefix":
            if not isinstance(val, str):
                raise _invalid_config({"field": "discoverOptions.idPrefix"})
            if not is_valid_skill_id(val):
                raise ServiceError("invalid-skill-id", 400, {"field": "discoverOptions.idPrefix", "idPrefix": val})
            out[snake] = val
        elif snake == "on_duplicate":
            if not isinstance(val, str) or val not in ("first-wins", "last-wins", "error"):
                raise _invalid_config({"field": "discoverOptions.onDuplicate"})
            out[snake] = val
        elif snake == "max_depth":
            if type(val) is not int or val < 1 or val > MAX_SAFE_INT:
                raise _invalid_config({"field": "discoverOptions.maxDepth"})
            out[snake] = val
        elif snake == "max_directories":
            if type(val) is not int or val < 1 or val > MAX_SAFE_INT:
                raise _invalid_config({"field": "discoverOptions.maxDirectories"})
            out[snake] = val
        elif snake == "max_resources_per_skill":
            if type(val) is not int or val < 0 or val > MAX_SAFE_INT:
                raise _invalid_config({"field": "discoverOptions.maxResourcesPerSkill"})
            out[snake] = val
        elif snake == "ignore_dirs":
            if isinstance(val, str) or not isinstance(val, (list, tuple, set, frozenset)) or any(
                not isinstance(x, str) for x in val
            ):
                raise _invalid_config({"field": "discoverOptions.ignoreDirs"})
            out[snake] = tuple(val)

    return out


def _normalize_roots(raw: Any) -> tuple[Path, ...]:
    if isinstance(raw, (str, os.PathLike)):
        return (Path(raw),)
    if isinstance(raw, (list, tuple)):
        out: list[Path] = []
        for item in raw:
            if not isinstance(item, (str, os.PathLike)):
                raise _invalid_config({"field": "roots"})
            out.append(Path(item))
        return tuple(out)
    raise _invalid_config({"field": "roots"})


def _hash_skill_resources(
    hasher: "hashlib._Hash",
    skill_dir: Path,
    *,
    ignored_dirs: frozenset[str],
    max_depth: int,
    max_directories: int,
    dirs_visited: int,
    max_resources: int,
) -> int:
    """Bounded BFS hash of bundled non-symlink resource files ``(relPath, size, mtimeNs)``."""
    entries_collected: list[tuple[str, int, int]] = []
    truncated = False
    res_queue: deque[tuple[Path, tuple[str, ...], int]] = deque([(skill_dir, (), 0)])

    while res_queue:
        cur, rel_parts, res_depth = res_queue.popleft()
        if res_depth > 0:
            if dirs_visited >= max_directories:
                truncated = True
                break
            dirs_visited += 1
        try:
            names = sorted(os.listdir(cur))
        except OSError:
            hasher.update(b"ERR_DIR\0")
            continue
        for name in names:
            if not rel_parts and name == "SKILL.md":
                continue
            full = cur / name
            try:
                st = os.lstat(full)
            except OSError:
                continue
            if stat_mod.S_ISLNK(st.st_mode):
                continue
            if stat_mod.S_ISDIR(st.st_mode):
                if name in ignored_dirs:
                    continue
                if res_depth >= max_depth:
                    truncated = True
                    continue
                res_queue.append((full, (*rel_parts, name), res_depth + 1))
            elif stat_mod.S_ISREG(st.st_mode):
                rel_posix = "/".join((*rel_parts, name))
                entries_collected.append((rel_posix, int(st.st_size), int(st.st_mtime_ns)))

    entries_collected.sort(key=lambda item: item[0])
    if truncated:
        hasher.update(b"RES_LIMIT\0")
    total = len(entries_collected)
    hasher.update(f"RES_TOTAL:{total}\0".encode("utf-8"))
    for rel_posix, size, mtime_ns in entries_collected[:max_resources]:
        hasher.update(f"RES:{rel_posix}:{size}:{mtime_ns}\0".encode("utf-8"))
    return dirs_visited


def _compute_roots_fingerprint(
    roots: tuple[Path, ...],
    *,
    ignored_dirs: frozenset[str],
    max_depth: int,
    max_directories: int,
    max_resources_per_skill: int,
) -> str:
    """Bounded zero-symlink ``lstat`` SHA-256 fingerprint across roots, SKILL.md, and bundled resources."""
    hasher = hashlib.sha256()
    dirs_visited = 0

    for idx, root in enumerate(roots):
        hasher.update(f"ROOT:{idx}:{root}\0".encode("utf-8"))
        if dirs_visited >= max_directories:
            hasher.update(b"LIMIT\0")
            break
        try:
            root_st = os.lstat(root)
        except FileNotFoundError:
            hasher.update(b"MISSING\0")
            continue
        except OSError:
            hasher.update(b"UNREADABLE\0")
            continue

        if stat_mod.S_ISLNK(root_st.st_mode):
            hasher.update(b"SYMLINK\0")
            continue
        if not stat_mod.S_ISDIR(root_st.st_mode):
            hasher.update(b"NOTDIR\0")
            continue

        try:
            root_entries = sorted(os.listdir(root))
        except OSError:
            hasher.update(b"LIST_ERR\0")
            continue

        queue: deque[tuple[Path, str, int]] = deque()
        for name in root_entries:
            hasher.update(f"RE:{name}\0".encode("utf-8"))
            if name == "SKILL.md" or name in ignored_dirs:
                continue
            child = root / name
            try:
                cst = os.lstat(child)
            except OSError:
                continue
            if stat_mod.S_ISLNK(cst.st_mode):
                continue
            if stat_mod.S_ISDIR(cst.st_mode):
                queue.append((child, name, 1))

        while queue:
            cur_dir, rel_dir, depth = queue.popleft()
            if dirs_visited >= max_directories:
                hasher.update(b"LIMIT\0")
                break
            dirs_visited += 1
            hasher.update(f"DIR:{rel_dir}\0".encode("utf-8"))

            try:
                entries = sorted(os.listdir(cur_dir))
            except OSError:
                hasher.update(b"LIST_ERR\0")
                continue

            for name in entries:
                hasher.update(f"E:{rel_dir}/{name}\0".encode("utf-8"))

            if "SKILL.md" in entries:
                skill_md = cur_dir / "SKILL.md"
                try:
                    md_st = os.lstat(skill_md)
                    if stat_mod.S_ISLNK(md_st.st_mode):
                        hasher.update(b"MD:SYMLINK\0")
                    elif stat_mod.S_ISREG(md_st.st_mode):
                        hasher.update(
                            f"MD:{rel_dir}/SKILL.md:{int(md_st.st_size)}:{int(md_st.st_mtime_ns)}\0".encode(
                                "utf-8"
                            )
                        )
                    else:
                        hasher.update(b"MD:OTHER\0")
                except OSError:
                    hasher.update(b"MD:ERR\0")
                dirs_visited = _hash_skill_resources(
                    hasher,
                    cur_dir,
                    ignored_dirs=ignored_dirs,
                    max_depth=max_depth,
                    max_directories=max_directories,
                    dirs_visited=dirs_visited,
                    max_resources=max_resources_per_skill,
                )
                continue

            for name in entries:
                if name in ignored_dirs:
                    continue
                child = cur_dir / name
                try:
                    cst = os.lstat(child)
                except OSError:
                    continue
                if stat_mod.S_ISLNK(cst.st_mode):
                    continue
                if stat_mod.S_ISDIR(cst.st_mode) and depth < max_depth:
                    queue.append((child, f"{rel_dir}/{name}", depth + 1))

    return hasher.hexdigest()


class SkillLoader:
    """Unified in-memory Agent Skills loader with optional debounced directory/resource watcher.

    Supports standalone operation or 1-to-1 binding to a single ``AgentServer`` via ``SkillSurfaceSink``.
    """

    def __init__(
        self,
        options: SkillLoaderOptions | dict[str, Any] | None = None,
        *,
        roots: str | os.PathLike[str] | Sequence[str | os.PathLike[str]] | None = None,
        static_skills: Sequence[Any] | None = None,
        transform: Callable[[list[DiscoveredSkill], list[SkillDiscoveryDiagnostic]], Sequence[Any]] | None = None,
        discover_options: dict[str, Any] | None = None,
        watch: SkillLoaderWatchOptions | dict[str, Any] | None = None,
        on_reload: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        raw_roots: Any = ()
        raw_static: Any = ()
        raw_transform: Any = None
        raw_discover: Any = None
        raw_watch: Any = None
        raw_on_reload: Any = None

        if options is not None:
            if isinstance(options, SkillLoaderOptions):
                raw_roots = options.roots
                raw_static = options.static_skills
                raw_transform = options.transform
                raw_discover = options.discover_options
                raw_watch = options.watch
                raw_on_reload = options.on_reload
            elif isinstance(options, dict):
                unknown = set(options) - _ALLOWED_LOADER_KEYS
                if unknown:
                    raise _invalid_config({"unknownFields": sorted(unknown)})
                for camel, snake in (
                    ("staticSkills", "static_skills"),
                    ("discoverOptions", "discover_options"),
                    ("onReload", "on_reload"),
                ):
                    if camel in options and snake in options:
                        raise _invalid_config({"field": camel})
                if "roots" in options:
                    raw_roots = options["roots"]
                raw_static = options.get("staticSkills", options.get("static_skills", ()))
                raw_transform = options.get("transform")
                raw_discover = options.get("discoverOptions", options.get("discover_options"))
                raw_watch = options.get("watch")
                raw_on_reload = options.get("onReload", options.get("on_reload"))
            else:
                raise _invalid_config({"field": "options"})

        if roots is not None:
            raw_roots = roots
        if static_skills is not None:
            raw_static = static_skills
        if transform is not None:
            raw_transform = transform
        if discover_options is not None:
            raw_discover = discover_options
        if watch is not None:
            raw_watch = watch
        if on_reload is not None:
            raw_on_reload = on_reload

        if raw_roots is None:
            raise _invalid_config({"field": "roots"})
        self._roots = _normalize_roots(raw_roots)

        if raw_static is None:
            raw_static = ()
        if not isinstance(raw_static, (list, tuple)):
            raise _invalid_config({"field": "staticSkills"})
        self._static_skills: tuple[Any, ...] = tuple(_clone_static_item(item) for item in raw_static)

        if raw_transform is not None and not callable(raw_transform):
            raise _invalid_config({"field": "transform"})
        self._transform = raw_transform

        if raw_on_reload is not None and not callable(raw_on_reload):
            raise _invalid_config({"field": "onReload"})
        self._on_reload = raw_on_reload

        self._discover_kwargs = _normalize_discover_options(raw_discover)
        self._watch_options = _normalize_watch_options(raw_watch)

        self._validation: str = self._discover_kwargs.get("validation", "lenient")
        self._on_duplicate: str = self._discover_kwargs.get("on_duplicate", "first-wins")
        self._ignored_dirs: frozenset[str] = (
            frozenset(self._discover_kwargs["ignore_dirs"])
            if "ignore_dirs" in self._discover_kwargs
            else DEFAULT_IGNORED_SKILL_DIRS
        )
        self._max_depth: int = self._discover_kwargs.get("max_depth", DEFAULT_DISCOVER_MAX_DEPTH)
        self._max_directories: int = self._discover_kwargs.get(
            "max_directories", DEFAULT_DISCOVER_MAX_DIRECTORIES
        )
        self._max_resources_per_skill: int = self._discover_kwargs.get(
            "max_resources_per_skill", MAX_SKILL_RESOURCES_PER_SKILL
        )

        self._state_lock = threading.Lock()
        self._closed = False
        self._sink: SkillSurfaceSink | None = None

        # Synchronous initial load (fatal batch errors fail construction immediately).
        try:
            skills_map, digests_map, descriptors_map, diagnostics = self._load_batch()
        except _BatchLoadError as exc:
            raise exc.error from None

        self._skills: dict[str, SkillDefinition] = skills_map
        self._digests: dict[str, tuple[str, int]] = digests_map
        self._descriptors: dict[str, dict[str, Any]] = descriptors_map
        self._diagnostics: tuple[SkillDiscoveryDiagnostic, ...] = diagnostics

        # Coalescing single-flight reload state (used on the asyncio event loop).
        self._active_pass: _PassRecord | None = None
        self._pending_pass: _PassRecord | None = None
        self._inflight_tasks: set[asyncio.Task[Any]] = set()

        # Debounced watcher state.
        self._last_fingerprint: str | None = (
            self._scan_fingerprint() if self._watch_options.enabled else None
        )
        self._watch_task: asyncio.Task[None] | None = None
        self._watch_stop_event: asyncio.Event | None = None
        self._watcher_stopped = False

        if self._watch_options.enabled:
            self.ensure_watcher_started()

    # ------------------------------------------------------------------
    # Synchronous load & fingerprint helpers (lock-free, safe in threads)
    # ------------------------------------------------------------------

    def _scan_fingerprint(self) -> str:
        return _compute_roots_fingerprint(
            self._roots,
            ignored_dirs=self._ignored_dirs,
            max_depth=self._max_depth,
            max_directories=self._max_directories,
            max_resources_per_skill=self._max_resources_per_skill,
        )

    def _load_batch(
        self,
    ) -> tuple[
        dict[str, SkillDefinition],
        dict[str, tuple[str, int]],
        dict[str, dict[str, Any]],
        tuple[SkillDiscoveryDiagnostic, ...],
    ]:
        res = discover_skills(self._roots, **self._discover_kwargs)
        diagnostics: list[SkillDiscoveryDiagnostic] = list(res.diagnostics)

        # Duplicate inside discover_skills under on_duplicate='error' is ALWAYS a fatal batch error.
        if self._on_duplicate == "error":
            for diag in diagnostics:
                if diag.code == "duplicate-skill-id":
                    raise _BatchLoadError(
                        ServiceError(
                            "invalid-skill",
                            400,
                            {"duplicate": diag.skill_id, "reason": "duplicate-skill-id"},
                        ),
                        tuple(diagnostics),
                    )

        # In strict validation mode, any severity=='error' diagnostic aborts the batch.
        if self._validation == "strict":
            errors = [d for d in diagnostics if d.severity == "error"]
            if errors:
                raise _BatchLoadError(
                    ServiceError(
                        "invalid-skill",
                        400,
                        {
                            "reason": "strict-validation-failed",
                            "diagnostics": [d.to_dict() for d in errors],
                        },
                    ),
                    tuple(diagnostics),
                )

        discovered_list: list[DiscoveredSkill] = list(res.skills)
        if self._transform is not None:
            try:
                transformed = self._transform(list(discovered_list), list(diagnostics))
            except ServiceError as exc:
                raise _BatchLoadError(exc, tuple(diagnostics)) from None
            except Exception as exc:
                raise _BatchLoadError(
                    ServiceError(
                        "invalid-skill",
                        400,
                        {"reason": "transform-error", "message": str(exc)},
                    ),
                    tuple(diagnostics),
                ) from None
            if not isinstance(transformed, (list, tuple)):
                raise _BatchLoadError(
                    ServiceError("invalid-skill", 400, {"reason": "transform-must-return-sequence"}),
                    tuple(diagnostics),
                )
            combined: list[Any] = [*transformed, *self._static_skills]
        else:
            combined = [*discovered_list, *self._static_skills]

        merged_skills: dict[str, SkillDefinition] = {}
        merged_digests: dict[str, tuple[str, int]] = {}
        for raw_item in combined:
            try:
                clean_sk, sha_hex, nbytes = normalize_skill_definition(raw_item)
            except ServiceError as exc:
                raise _BatchLoadError(exc, tuple(diagnostics)) from None

            if clean_sk.id in merged_skills:
                if self._on_duplicate == "first-wins":
                    diagnostics.append(
                        SkillDiscoveryDiagnostic(
                            severity="warning",
                            code="duplicate-skill-id",
                            message=f"Duplicate skill ID {clean_sk.id!r}; keeping first skill.",
                            skill_id=clean_sk.id,
                        )
                    )
                    continue
                if self._on_duplicate == "last-wins":
                    diagnostics.append(
                        SkillDiscoveryDiagnostic(
                            severity="warning",
                            code="duplicate-skill-id",
                            message=f"Duplicate skill ID {clean_sk.id!r}; replacing with later skill.",
                            skill_id=clean_sk.id,
                        )
                    )
                    merged_skills[clean_sk.id] = clean_sk
                    merged_digests[clean_sk.id] = (sha_hex, nbytes)
                    continue
                diagnostics.append(
                    SkillDiscoveryDiagnostic(
                        severity="error",
                        code="duplicate-skill-id",
                        message=f"Duplicate skill ID {clean_sk.id!r} rejected under on_duplicate='error'.",
                        skill_id=clean_sk.id,
                    )
                )
                raise _BatchLoadError(
                    ServiceError(
                        "invalid-skill",
                        400,
                        {"duplicate": clean_sk.id, "reason": "duplicate-skill-id"},
                    ),
                    tuple(diagnostics),
                )

            merged_skills[clean_sk.id] = clean_sk
            merged_digests[clean_sk.id] = (sha_hex, nbytes)

        ordered_ids = sorted(merged_skills)
        frozen_skills = {sid: merged_skills[sid] for sid in ordered_ids}
        frozen_digests = {sid: merged_digests[sid] for sid in ordered_ids}
        frozen_descriptors = {
            sid: skill_canonical_descriptor(
                frozen_skills[sid], frozen_digests[sid][0], frozen_digests[sid][1]
            )
            for sid in ordered_ids
        }
        return frozen_skills, frozen_digests, frozen_descriptors, tuple(diagnostics)

    # ------------------------------------------------------------------
    # Read-only in-memory APIs (work even after close())
    # ------------------------------------------------------------------

    def skills(
        self,
        filter: dict[str, Any] | None = None,
        *,
        prefix: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return ASCII-sorted in-memory ``SkillSummary`` list without ``body`` or host paths."""
        if filter is not None:
            if not isinstance(filter, dict):
                raise ServiceError("invalid-input", 400, {"field": "filter"})
            extra = set(filter) - {"prefix"}
            if extra:
                raise ServiceError("invalid-input", 400, {"unknownFields": sorted(extra)})
            if prefix is None and "prefix" in filter:
                prefix = filter["prefix"]
        if prefix is not None and not is_valid_skill_prefix(prefix):
            raise ServiceError("invalid-skill-id", 400, {"field": "prefix", "prefix": prefix})

        with self._state_lock:
            skills_map = self._skills
            digests_map = self._digests

        out: list[dict[str, Any]] = []
        for sid in sorted(skills_map):
            if prefix is not None and not sid.startswith(prefix):
                continue
            sha_hex, nbytes = digests_map[sid]
            out.append(skill_summary(skills_map[sid], sha_hex, nbytes))
        return out

    def get(self, skill_id: str) -> SkillDefinition | None:
        """Return an independent ``SkillDefinition`` copy (stripped of host paths), or ``None``."""
        if not is_valid_skill_id(skill_id):
            return None
        with self._state_lock:
            sk = self._skills.get(skill_id)
        return _clone_skill_def(sk) if sk is not None else None

    def snapshot(self) -> list[SkillDefinition]:
        """Return ASCII-sorted independent copies of all loaded ``SkillDefinition`` objects."""
        with self._state_lock:
            return [_clone_skill_def(self._skills[sid]) for sid in sorted(self._skills)]

    def diagnostics(self) -> list[SkillDiscoveryDiagnostic]:
        """Return a copy of the latest load/reload diagnostics."""
        with self._state_lock:
            return list(self._diagnostics)

    # ------------------------------------------------------------------
    # L3/L5 binding lifecycle (used by AgentServer)
    # ------------------------------------------------------------------

    @property
    def is_bound(self) -> bool:
        with self._state_lock:
            return self._sink is not None

    @property
    def is_closed(self) -> bool:
        with self._state_lock:
            return self._closed

    def ensure_bindable(self) -> None:
        """Preflight check before async server startup (does NOT reserve binding)."""
        with self._state_lock:
            if self._closed:
                raise _invalid_config({"reason": "skill-loader-closed"})
            if self._sink is not None:
                raise _invalid_config({"reason": "skill-loader-already-bound"})

    def bind(self, sink: SkillSurfaceSink) -> list[SkillDefinition]:
        """Atomically bind a single ``SkillSurfaceSink`` and return the live bind-time snapshot."""
        with self._state_lock:
            if self._closed:
                raise _invalid_config({"reason": "skill-loader-closed"})
            if self._sink is not None:
                raise _invalid_config({"reason": "skill-loader-already-bound"})
            self._sink = sink
            self._watcher_stopped = False
            snap = [_clone_skill_def(self._skills[sid]) for sid in sorted(self._skills)]
        if self._watch_options.enabled:
            self.ensure_watcher_started()
        return snap

    def _rollback_bind(self, sink: SkillSurfaceSink) -> None:
        """Synchronously detach ``sink`` if server startup fails after ``bind(sink)``."""
        with self._state_lock:
            if self._sink is sink:
                self._sink = None

    async def unbind_and_drain(self) -> None:
        """Detach bound server sink, stop watcher cleanly, and drain in-flight reloads."""
        with self._state_lock:
            self._sink = None
            self._watcher_stopped = True
        await self._stop_watcher_and_drain(fail_pending=False)

    # ------------------------------------------------------------------
    # Coalescing single-flight reload() + lock-free on_reload dispatch
    # ------------------------------------------------------------------

    async def reload(self) -> dict[str, Any]:
        """Manually rescan roots and publish changes via coalescing single-flight execution."""
        with self._state_lock:
            if self._closed:
                raise ServiceError("loader-closed", 503)
            sink = self._sink
        if sink is not None:
            check_reentrant = getattr(sink, "assert_not_reentrant", None)
            if callable(check_reentrant):
                check_reentrant()
        self.ensure_watcher_started()
        return await self._enqueue_reload(from_watcher=False)

    async def _enqueue_reload(self, *, from_watcher: bool) -> dict[str, Any]:
        loop = asyncio.get_running_loop()
        with self._state_lock:
            if self._closed:
                raise ServiceError("loader-closed", 503)
            if self._active_pass is not None:
                if self._pending_pass is None:
                    self._pending_pass = _PassRecord(
                        future=loop.create_future(),
                        from_watcher=from_watcher,
                    )
                elif from_watcher:
                    self._pending_pass.from_watcher = True
                target_fut = self._pending_pass.future
            else:
                rec = _PassRecord(future=loop.create_future(), from_watcher=from_watcher)
                self._active_pass = rec
                target_fut = rec.future
                task = loop.create_task(self._run_pass(rec))
                self._inflight_tasks.add(task)
                task.add_done_callback(self._inflight_tasks.discard)
        return await asyncio.shield(target_fut)

    async def _run_pass(self, rec: _PassRecord) -> None:
        result: dict[str, Any] | None = None
        error: BaseException | None = None
        event_for_callback: dict[str, Any] | None = None
        next_rec: _PassRecord | None = None

        try:
            try:
                # 1. Lock-free disk scan + transform + normalization off the event loop.
                pre_fp: str | None = None
                if self._watch_options.enabled:
                    try:
                        pre_fp = await asyncio.to_thread(self._scan_fingerprint)
                    except Exception:
                        pre_fp = None
                try:
                    next_skills, next_digests, next_descriptors, next_diags = await asyncio.to_thread(
                        self._load_batch
                    )
                except _BatchLoadError as batch_err:
                    with self._state_lock:
                        if self._closed:
                            error = ServiceError("loader-closed", 503)
                        else:
                            self._diagnostics = batch_err.diagnostics
                            diags_copy = list(batch_err.diagnostics)
                            if pre_fp is not None:
                                self._last_fingerprint = pre_fp
                            error = batch_err.error
                            if rec.from_watcher:
                                event_for_callback = {
                                    "changed": False,
                                    "added": [],
                                    "updated": [],
                                    "removed": [],
                                    "diagnostics": diags_copy,
                                    "error": error,
                                }
                else:
                    # 2. Compute canonical diff & prepare push payload WITHOUT mutating snapshot yet!
                    with self._state_lock:
                        if self._closed:
                            error = ServiceError("loader-closed", 503)
                            sink = None
                            snap_to_push = None
                            added: list[str] = []
                            removed: list[str] = []
                            updated: list[str] = []
                            changed = False
                            diags_copy = []
                        else:
                            prev_desc = self._descriptors
                            added = sorted(sid for sid in next_descriptors if sid not in prev_desc)
                            removed = sorted(sid for sid in prev_desc if sid not in next_descriptors)
                            updated = sorted(
                                sid
                                for sid in next_descriptors
                                if sid in prev_desc and next_descriptors[sid] != prev_desc[sid]
                            )
                            changed = bool(added or removed or updated)
                            sink = self._sink if changed else None
                            snap_to_push = (
                                [_clone_skill_def(next_skills[sid]) for sid in sorted(next_skills)]
                                if sink is not None
                                else None
                            )
                            diags_copy = list(next_diags)

                    # 3. Push to bound AgentServer sink BEFORE mutating self._skills!
                    # When the sink supports synchronous commit coupling (apply_skills_with_commit),
                    # _commit_loader_state runs atomically inside the exact synchronous turn that swaps
                    # AgentServer._surface — strictly BEFORE WatchStream(skills_changed) emission and
                    # gate release — eliminating any torn-read window while preserving P0-1 rollback.
                    committed = False

                    def _commit_loader_state() -> None:
                        nonlocal committed
                        if committed:
                            return
                        with self._state_lock:
                            self._diagnostics = next_diags
                            if changed:
                                self._skills = next_skills
                                self._digests = next_digests
                                self._descriptors = next_descriptors
                            if pre_fp is not None:
                                self._last_fingerprint = pre_fp
                            committed = True

                    applied_generation: int | None = None
                    detached_closed_sink = False
                    sink_applied = False
                    if error is None and sink is not None and snap_to_push is not None:
                        try:
                            apply_with_commit = getattr(sink, "apply_skills_with_commit", None)
                            if callable(apply_with_commit):
                                sink_res = await apply_with_commit(snap_to_push, _commit_loader_state)
                            else:
                                sink_res = await sink.apply_skills(snap_to_push)
                            sink_applied = True
                            if isinstance(sink_res, dict) and isinstance(sink_res.get("generation"), int):
                                applied_generation = sink_res["generation"]
                        except ServiceError as sink_err:
                            if sink_err.code == "server-closed":
                                detached_closed_sink = True
                            else:
                                error = sink_err
                                if rec.from_watcher:
                                    event_for_callback = {
                                        "changed": False,
                                        "added": [],
                                        "updated": [],
                                        "removed": [],
                                        "diagnostics": diags_copy,
                                        "error": sink_err,
                                    }
                        except BaseException as unexpected_sink_err:
                            error = unexpected_sink_err
                            if rec.from_watcher and isinstance(unexpected_sink_err, Exception):
                                event_for_callback = {
                                    "changed": False,
                                    "added": [],
                                    "updated": [],
                                    "removed": [],
                                    "diagnostics": diags_copy,
                                    "error": unexpected_sink_err,
                                }

                    # 4. Commit snapshot atomically:
                    # - If sink already committed via _commit_loader_state or apply_skills() succeeded,
                    #   ensure loader state is committed even if close() raced concurrently, so
                    #   loader.snapshot() remains 100% consistent with AgentServer.
                    # - Otherwise, abort without mutating if close() won before publish.
                    if error is None:
                        with self._state_lock:
                            if detached_closed_sink and self._sink is sink:
                                self._sink = None
                            if self._closed and not sink_applied and not committed:
                                error = ServiceError("loader-closed", 503)
                            else:
                                if not committed:
                                    self._diagnostics = next_diags
                                    if changed:
                                        self._skills = next_skills
                                        self._digests = next_digests
                                        self._descriptors = next_descriptors
                                    if pre_fp is not None:
                                        self._last_fingerprint = pre_fp
                                    committed = True
                                result = {
                                    "changed": changed,
                                    "added": added,
                                    "updated": updated,
                                    "removed": removed,
                                    "diagnostics": diags_copy,
                                }
                                if applied_generation is not None:
                                    result["generation"] = applied_generation
                                event_for_callback = dict(result)
            except BaseException as unexpected_err:
                error = unexpected_err
                if rec.from_watcher and isinstance(unexpected_err, Exception):
                    with self._state_lock:
                        diags_copy = list(self._diagnostics)
                    event_for_callback = {
                        "changed": False,
                        "added": [],
                        "updated": [],
                        "removed": [],
                        "diagnostics": diags_copy,
                        "error": unexpected_err,
                    }
            finally:
                # 5. Release active pass / promote coalesced trailing pass BEFORE invoking on_reload!
                pending_to_fail: _PassRecord | None = None
                with self._state_lock:
                    if self._pending_pass is not None:
                        if self._closed:
                            pending_to_fail = self._pending_pass
                            self._pending_pass = None
                            self._active_pass = None
                        else:
                            next_rec = self._pending_pass
                            self._pending_pass = None
                            self._active_pass = next_rec
                    else:
                        self._active_pass = None

                if pending_to_fail is not None and not pending_to_fail.future.done():
                    pending_to_fail.future.set_exception(ServiceError("loader-closed", 503))

                if next_rec is not None:
                    try:
                        loop = asyncio.get_running_loop()
                        next_task = loop.create_task(self._run_pass(next_rec))
                        self._inflight_tasks.add(next_task)
                        next_task.add_done_callback(self._inflight_tasks.discard)
                    except BaseException as sched_err:
                        with self._state_lock:
                            if self._active_pass is next_rec:
                                self._active_pass = None
                        if not next_rec.future.done():
                            next_rec.future.set_exception(sched_err)

            # 6. Invoke on_reload completely lock-free & after sink application; isolate exceptions.
            if event_for_callback is not None and self._on_reload is not None:
                try:
                    cb_ret = self._on_reload(event_for_callback)
                    if inspect.isawaitable(cb_ret):
                        await cb_ret
                except Exception:
                    pass
        except BaseException as outer_err:
            if error is None:
                error = outer_err
        finally:
            # 7. Guarantee caller future settlement on EVERY exit path (never hang await reload()).
            if not rec.future.done():
                if error is not None:
                    rec.future.set_exception(error)
                elif result is not None:
                    rec.future.set_result(result)
                else:
                    rec.future.set_exception(ServiceError("loader-closed", 503))

    # ------------------------------------------------------------------
    # Zero-dependency debounced lstat watcher
    # ------------------------------------------------------------------

    def ensure_watcher_started(self) -> None:
        """Start the debounced watcher on the active asyncio event loop if enabled and not running."""
        if not self._watch_options.enabled:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        with self._state_lock:
            if self._closed or self._watcher_stopped:
                return
            if (
                self._watch_task is not None
                and not self._watch_task.done()
                and self._watch_task.get_loop() is loop
            ):
                return
            stop_ev = asyncio.Event()
            self._watch_stop_event = stop_ev
            self._watch_task = loop.create_task(
                self._watch_loop(stop_ev),
                context=contextvars.Context(),
            )

    async def _watch_loop(self, stop_ev: asyncio.Event) -> None:
        poll_s = self._watch_options.poll_interval_ms / 1000.0
        debounce_s = self._watch_options.debounce_ms / 1000.0

        if self._last_fingerprint is None:
            try:
                self._last_fingerprint = await asyncio.to_thread(self._scan_fingerprint)
            except Exception:
                self._last_fingerprint = ""

        pending_fp: str | None = None
        pending_since = 0.0

        while not stop_ev.is_set():
            with self._state_lock:
                if self._closed or self._watcher_stopped:
                    return

            if pending_fp is not None and debounce_s > 0:
                remaining = debounce_s - (time.monotonic() - pending_since)
                sleep_s = max(0.005, min(poll_s, remaining)) if remaining > 0 else 0.005
            else:
                sleep_s = poll_s

            try:
                await asyncio.wait_for(stop_ev.wait(), timeout=sleep_s)
                return
            except asyncio.TimeoutError:
                pass

            with self._state_lock:
                if self._closed or self._watcher_stopped:
                    return

            try:
                cur_fp = await asyncio.to_thread(self._scan_fingerprint)
            except Exception:
                continue

            with self._state_lock:
                if self._closed or self._watcher_stopped or stop_ev.is_set():
                    return

            if cur_fp == self._last_fingerprint:
                pending_fp = None
                continue

            now_mono = time.monotonic()
            if pending_fp != cur_fp:
                pending_fp = cur_fp
                pending_since = now_mono
                if debounce_s > 0:
                    continue

            if (now_mono - pending_since) >= debounce_s:
                self._last_fingerprint = pending_fp
                pending_fp = None
                try:
                    await self._enqueue_reload(from_watcher=True)
                except ServiceError as exc:
                    if exc.code in ("loader-closed", "server-closed"):
                        return
                    # Fatal batch errors are already reported via on_reload; keep watcher alive.
                except asyncio.CancelledError:
                    return
                except Exception:
                    # Never kill watcher loop on unexpected transient error.
                    pass

    async def _stop_watcher_and_drain(self, *, fail_pending: bool) -> None:
        with self._state_lock:
            stop_ev = self._watch_stop_event
            watch_task = self._watch_task
            self._watch_task = None
            self._watch_stop_event = None
            pending_to_fail = self._pending_pass if fail_pending else None
            if fail_pending:
                self._pending_pass = None

        if stop_ev is not None:
            stop_ev.set()

        if pending_to_fail is not None and not pending_to_fail.future.done():
            pending_to_fail.future.set_exception(ServiceError("loader-closed", 503))

        cur_loop = asyncio.get_running_loop()
        cur_task = asyncio.current_task()
        if (
            watch_task is not None
            and watch_task is not cur_task
            and watch_task.get_loop() is cur_loop
        ):
            try:
                await watch_task
            except Exception:
                pass

        # Drain all in-flight reload passes cleanly (skip current task if called from inside on_reload).
        while True:
            tasks = [
                t
                for t in list(self._inflight_tasks)
                if not t.done() and t is not cur_task and t.get_loop() is cur_loop
            ]
            if not tasks:
                break
            await asyncio.gather(*tasks, return_exceptions=True)

    async def close(self) -> None:
        """Idempotently stop the watcher and drain in-flight reloads without closing any bound server."""
        with self._state_lock:
            self._closed = True
            self._watcher_stopped = True
            self._sink = None
        await self._stop_watcher_and_drain(fail_pending=True)


def create_skill_loader(
    options: SkillLoaderOptions | dict[str, Any] | None = None,
    *,
    roots: str | os.PathLike[str] | Sequence[str | os.PathLike[str]] | None = None,
    static_skills: Sequence[Any] | None = None,
    transform: Callable[[list[DiscoveredSkill], list[SkillDiscoveryDiagnostic]], Sequence[Any]] | None = None,
    discover_options: dict[str, Any] | None = None,
    watch: SkillLoaderWatchOptions | dict[str, Any] | None = None,
    on_reload: Callable[[dict[str, Any]], Any] | None = None,
) -> SkillLoader:
    """Create a unified in-memory ``SkillLoader`` (factory alias for ``SkillLoader(...)``)."""
    return SkillLoader(
        options,
        roots=roots,
        static_skills=static_skills,
        transform=transform,
        discover_options=discover_options,
        watch=watch,
        on_reload=on_reload,
    )
