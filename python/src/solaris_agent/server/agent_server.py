"""In-process AgentServer: Profile/Provider/Tool assembly, declarative storage layout, ownership locks, and Session lifecycle."""

import asyncio
from contextlib import AsyncExitStack
from dataclasses import replace
import json
import os
import re
import shutil
from pathlib import Path
from typing import Any, Callable

from ..core.model.skill_catalog import (
    LoadedSkillSnapshot,
    capture_skill_snapshot,
    commit_staged_skill_snapshot,
    load_skill_snapshot,
    scan_skill_snapshot,
    stage_skill_snapshot,
)
from ..core.tool.arguments import INLINE_ARGUMENT_BYTES
from ..definitions.mcp_tool import McpToolSource, convert_face
from ..definitions.profile import ProfileDefinition
from ..definitions.tool import (
    DEFAULT_TOOL_GROUP,
    DEFAULT_TOOL_KIND,
    ToolDefinition,
    ToolGroupUpdate,
    tool_fingerprint,
)
from ..errors import ServiceError
from ..llm.default_protocol import DefaultProtocol
from ..records import binding as binding_rec, timeline
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    SESSION_SCHEMA_VERSION,
    check_session_schema_version,
    conversation_change,
    load_session_overrides,
    parse_compaction_key,
    parse_inbox_key,
    parse_message_key,
    parse_pending_directive_key,
    parse_turn_key,
    session_meta_change,
    validate_conversation_metadata,
)
from ..records.task_board import (
    build_initial_task_board,
    parse_task_board_key,
    task_board_change,
)
from ..session.session import Session
from ..session.timeline_commit import commit_with_timeline, point_ready
from ..storage.journal import Journal, MAX_RECORD_BYTES, _decode as _decode_journal_line
from ..storage.journal_index import _fsync_directory
from ..storage.layout import (
    SessionPaths,
    StorageOptions,
    detect_storage_layout_mismatch,
    list_stored_session_ids,
    resolve_storage_options,
    session_paths_of,
    sessions_root_of,
)
from ..storage.lock import VolumeLock, cleanup_lock_artifacts
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now
from .implementation import compute_session_implementation_hash
from .surface import (
    IN_COMMIT_LOCK_SESSIONS,
    HostSurfaceSnapshot,
    build_surface_snapshot,
    diff_tools_changed_event,
    initial_root_tool_pool,
    resolve_conversation_tool_states,
    retired_tool_definitions,
    surface_callables_equal,
    surface_descriptors_equal,
)

_UNSET = object()
_SESSION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_TERMINAL_CALL_STATUSES = frozenset({"succeeded", "failed", "not-executed", "backgrounded"})
_FileIdentity = tuple[int, int] | str


def _file_identity(path: Path) -> _FileIdentity | None:
    """Stable underlying file identity for case-insensitive FS aliasing checks."""
    try:
        st = os.stat(path)
    except OSError:
        return None
    if st.st_ino != 0:
        return (st.st_dev, st.st_ino)
    return os.path.realpath(path).casefold()


def _meta_session_id(records: dict[str, Any]) -> str | None:
    meta = records.get(SESSION_META_KEY)
    if isinstance(meta, dict) and isinstance(meta.get("sessionId"), str):
        return meta["sessionId"]
    return None


def _first_line_meta_info_from_line(first: bytes) -> tuple[str | None, Any, bool]:
    """Parse line 1's authoritative ``session:meta`` ``(sessionId, schemaVersion, found)``."""
    if not first.endswith(b"\n"):
        return (None, None, False)
    try:
        row = json.loads(first.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return (None, None, False)
    if not isinstance(row, dict) or not isinstance(row.get("changes"), list):
        return (None, None, False)
    for ch in row["changes"]:
        if isinstance(ch, dict) and ch.get("id") == SESSION_META_KEY:
            val = ch.get("value")
            if isinstance(val, dict):
                sid = val.get("sessionId") if isinstance(val.get("sessionId"), str) else None
                return (sid, val.get("schemaVersion"), True)
    return (None, None, False)


def _first_line_meta_info(journal_path: Path) -> tuple[str | None, Any, bool]:
    """Peek at line 1's authoritative ``session:meta`` without opening a writer or mutating disk."""
    try:
        with journal_path.open("rb") as fh:
            first = fh.readline(MAX_RECORD_BYTES + 1)
    except OSError:
        return (None, None, False)
    return _first_line_meta_info_from_line(first)


def _first_line_meta_info_from_bytes(raw_bytes: bytes) -> tuple[str | None, Any, bool]:
    """Peek at line 1's authoritative ``session:meta`` from an already-read snapshot buffer."""
    nl = raw_bytes.find(b"\n")
    if nl < 0 or nl + 1 > MAX_RECORD_BYTES + 1:
        return (None, None, False)
    return _first_line_meta_info_from_line(raw_bytes[: nl + 1])


def _validate_first_line_meta(meta_info: tuple[str | None, Any, bool], expected_session_id: str) -> None:
    """Zero-side-effect pre-check for case-alias mismatch and unsupported schemaVersion."""
    first_meta_sid, first_schema_ver, has_first_meta = meta_info
    if first_meta_sid is not None and first_meta_sid != expected_session_id:
        raise ServiceError("session-not-found", 404, {"sessionId": expected_session_id})
    if has_first_meta and (type(first_schema_ver) is not int or first_schema_ver != SESSION_SCHEMA_VERSION):
        raise ServiceError(
            "session-schema-unsupported",
            409,
            {"found": first_schema_ver, "supported": SESSION_SCHEMA_VERSION},
        )


def _parse_raw_rows(raw_bytes: bytes, read_until_seq: int) -> list[dict[str, Any]]:
    complete = raw_bytes.rfind(b"\n") + 1
    if complete <= 0:
        raise ServiceError("corrupt-session", 503)
    try:
        text = raw_bytes[:complete].decode("utf-8")
    except UnicodeDecodeError:
        raise ServiceError("corrupt-session", 503) from None
    lines = [line for line in text[:-1].split("\n") if line]
    if len(lines) < read_until_seq:
        raise ServiceError("corrupt-session", 503)
    return [_decode_journal_line(lines[i], i + 1) for i in range(read_until_seq)]


def _collect_required_artifacts(
    rewritten_batches: list[list[dict[str, Any]]],
) -> tuple[set[str], set[str], set[str]]:
    """Extract required artifact filenames strictly from storage-owned schema slots keyed by ``ch["id"]``.

    Never inspects opaque business payloads (``metadata``, inline ``evidence.value``,
    inline ``prepared``, ``turn.output``, ``post-event``, or ``content`` text).
    """
    required_artifacts: set[str] = set()
    required_responses: set[str] = set()
    optional_digests: set[str] = set()

    def _is_hex64(value: Any) -> bool:
        return isinstance(value, str) and _HEX64_RE.fullmatch(value) is not None

    def _is_exact_artifact_desc(obj: Any) -> bool:
        return (
            isinstance(obj, dict)
            and set(obj) == {"artifactRef", "bytes"}
            and _is_hex64(obj.get("artifactRef"))
            and type(obj.get("bytes")) is int
            and obj["bytes"] >= 0
        )

    def _walk_parts(parts: Any) -> None:
        if not isinstance(parts, list):
            return
        for part in parts:
            if (
                isinstance(part, dict)
                and part.get("type") == "image"
                and "data" not in part
                and _is_hex64(part.get("artifactRef"))
                and type(part.get("bytes")) is int
                and part["bytes"] > 0
            ):
                required_artifacts.add(f"{part['artifactRef']}.bin")

    def _walk_tool_calls(tool_calls: Any) -> None:
        if not isinstance(tool_calls, list):
            return
        for tc in tool_calls:
            if isinstance(tc, dict):
                args = tc.get("arguments")
                if _is_exact_artifact_desc(args):
                    required_artifacts.add(f"{args['artifactRef']}.json")

    latest_call_status: dict[str, Any] = {}
    for batch in rewritten_batches:
        for ch in batch:
            k = ch.get("id")
            v = ch.get("value")
            if isinstance(k, str) and k.startswith("call:") and isinstance(v, dict):
                latest_call_status[k] = v.get("status")

    for batch in rewritten_batches:
        for ch in batch:
            key = ch.get("id")
            val = ch.get("value")
            if not isinstance(key, str) or not isinstance(val, dict):
                continue

            if key.startswith("request:"):
                rb = val.get("resultBody")
                if _is_exact_artifact_desc(rb):
                    required_responses.add(f"{rb['artifactRef']}.json")
                msgs = val.get("messages")
                if isinstance(msgs, list):
                    for msg in msgs:
                        if isinstance(msg, dict):
                            _walk_parts(msg.get("parts"))
                            _walk_tool_calls(msg.get("toolCalls"))
                continue

            if key.startswith("attempt:"):
                _walk_tool_calls(val.get("toolCalls"))
                continue

            if key.startswith("call:"):
                ev = val.get("evidence")
                if _is_exact_artifact_desc(ev):
                    required_artifacts.add(f"{ev['artifactRef']}.json")
                raw_args = val.get("rawArguments")
                if _is_exact_artifact_desc(raw_args):
                    required_artifacts.add(f"{raw_args['artifactRef']}.json")
                prep = val.get("prepared")
                if _is_exact_artifact_desc(prep) and prep["bytes"] > INLINE_ARGUMENT_BYTES:
                    if latest_call_status.get(key) in _TERMINAL_CALL_STATUSES:
                        optional_digests.add(prep["artifactRef"])
                    else:
                        required_artifacts.add(f"{prep['artifactRef']}.json")
                for field in ("argumentsRef", "preparedRef"):
                    ref = val.get(field)
                    if _is_hex64(ref):
                        required_artifacts.add(f"{ref}.json")
                cont = val.get("continuation")
                if isinstance(cont, dict):
                    if _is_hex64(cont.get("artifactRef")):
                        required_artifacts.add(f"{cont['artifactRef']}.json")
                    if _is_hex64(cont.get("digest")):
                        optional_digests.add(cont["digest"])
                _walk_parts(val.get("receiptParts"))
                continue

            if parse_message_key(key) is not None:
                _walk_parts(val.get("parts"))
                _walk_tool_calls(val.get("toolCalls"))
                continue

            if parse_pending_directive_key(key) is not None:
                _walk_parts(val.get("messageParts"))
                behaviors = val.get("behaviors")
                if isinstance(behaviors, list):
                    for behavior in behaviors:
                        if isinstance(behavior, dict) and behavior.get("type") == "message":
                            _walk_parts(behavior.get("parts"))
                continue

            if parse_inbox_key(key) is not None:
                artifact_refs = val.get("artifactRefs")
                if isinstance(artifact_refs, list):
                    for ref in artifact_refs:
                        if isinstance(ref, str):
                            clean = ref[3:] if ref.startswith("p1.") else ref
                            if _is_hex64(clean):
                                optional_digests.add(clean)
                continue

    return required_artifacts, required_responses, optional_digests


def _release_and_remove_lock(
    lock: VolumeLock,
    lock_path: Path,
    *,
    ignore_errors: bool = True,
) -> None:
    """Rename-stage a held lock file before closing.

    On POSIX, if rename fails we NEVER unlink ``lock_path`` after unlocking,
    because another process may already own a new inode at ``lock_path``.
    Post-unlock best-effort unlink is permitted on Windows (``os.name == "nt"``)
    only, where open files cannot be renamed while locked.
    """
    staging: Path | None = None
    rename_error: OSError | None = None
    try:
        candidate = lock_path.parent / f".delete-lock-{new_ref()}"
        os.rename(lock_path, candidate)
        staging = candidate
    except FileNotFoundError:
        staging = None
    except OSError as exc:
        staging = None
        rename_error = exc
    finally:
        try:
            lock.close()
        except Exception:
            pass
    if staging is not None:
        cleanup_lock_artifacts(staging)
    elif os.name == "nt":
        cleanup_lock_artifacts(lock_path)
    elif rename_error is not None and not ignore_errors:
        raise ServiceError("storage-failed", 503) from None


class AgentServer:
    """In-process Solaris Agent host managing versioned HostSurface, storage layout, locks, and Sessions."""

    def __init__(
        self,
        *,
        data_dir: Path,
        storage: StorageOptions,
        lock: VolumeLock | None,
        surface: HostSurfaceSnapshot,
        mcp_sources: list[McpToolSource],
        resolve_credential: Callable[[str], Any],
        protocol: Any,
        owns_protocol: bool,
        on_interaction: Callable[[dict[str, Any]], Any] | None = None,
        resolve_spawn_metadata: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        self.data_dir = data_dir
        self.storage = storage
        self.sessions_dir = sessions_root_of(data_dir, storage)
        self.sessions_dir.mkdir(parents=True, exist_ok=True)
        self._lock = lock
        self._surface = surface
        self._update_lock = asyncio.Lock()
        self._mcp_sources = mcp_sources
        self._resolve_credential = resolve_credential
        self.protocol = protocol
        self._owns_protocol = owns_protocol
        self._on_interaction = on_interaction
        self._resolve_spawn_metadata = resolve_spawn_metadata
        self._open_sessions: dict[str, Session] = {}
        self._open_by_identity: dict[_FileIdentity, str] = {}
        self._identity_by_open_sid: dict[str, _FileIdentity] = {}
        self._session_locks: dict[str, VolumeLock] = {}
        self._suppress_unlock_on_close: set[str] = set()
        self._deleting_sessions: dict[str, asyncio.Future[None]] = {}
        self._deleting_by_identity: set[_FileIdentity] = set()
        self._active_tool_leases: dict[Any, int] = {}
        self._retire_waiters: list[tuple[set[Any], asyncio.Future[None]]] = []
        self._close_task: asyncio.Task[None] | None = None
        self._closed = False

    @property
    def surface(self) -> HostSurfaceSnapshot:
        return self._surface

    @property
    def generation(self) -> int:
        return self._surface.generation

    @property
    def profiles(self) -> dict[str, ProfileDefinition]:
        return self._surface.profiles

    @property
    def providers(self) -> dict[str, dict[str, Any]]:
        return self._surface.providers

    @property
    def registered_tools(self) -> dict[str, ToolDefinition]:
        return self._surface.core_tools

    @property
    def workspace_instructions(self) -> str | None:
        return self._surface.workspace_instructions

    @staticmethod
    def _tool_lease_key(tdef: ToolDefinition) -> tuple[Any, ...]:
        return (
            tdef.name,
            tdef.group or DEFAULT_TOOL_GROUP,
            id(tdef.execute),
            id(tdef.parse),
            id(tdef.to_model),
            id(tdef.to_model_parts),
            tdef.approval_policy if isinstance(tdef.approval_policy, str) else id(tdef.approval_policy),
            tool_fingerprint(tdef),
        )

    def acquire_tool_lease(self, tdef: ToolDefinition) -> Callable[[], None]:
        """Track one in-flight execution of ``tdef`` so ``update_surface().retired`` drains cleanly."""
        tid = self._tool_lease_key(tdef)
        self._active_tool_leases[tid] = self._active_tool_leases.get(tid, 0) + 1
        released = False

        def _release() -> None:
            nonlocal released
            if released:
                return
            released = True
            cur = self._active_tool_leases.get(tid, 0) - 1
            if cur <= 0:
                self._active_tool_leases.pop(tid, None)
            else:
                self._active_tool_leases[tid] = cur
            self._check_retire_waiters()

        return _release

    def _check_retire_waiters(self) -> None:
        if not self._retire_waiters:
            return
        remaining: list[tuple[set[Any], asyncio.Future[None]]] = []
        for ids, fut in self._retire_waiters:
            if fut.done():
                continue
            if all(self._active_tool_leases.get(tid, 0) == 0 for tid in ids):
                fut.set_result(None)
            else:
                remaining.append((ids, fut))
        self._retire_waiters = remaining

    def _create_retired_future(self, retired_defs: list[ToolDefinition]) -> asyncio.Future[None]:
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[None] = loop.create_future()
        ids = {self._tool_lease_key(t) for t in retired_defs}
        if not ids or all(self._active_tool_leases.get(tid, 0) == 0 for tid in ids):
            fut.set_result(None)
        else:
            self._retire_waiters.append((ids, fut))
        return fut

    def list_tools(
        self,
        filter: dict[str, Any] | None = None,
        *,
        owner: str | None = None,
        kind: str | None = None,
        group: str | None = None,
    ) -> list[dict[str, Any]]:
        """Read-only enumeration of registered tools in the current ``HostSurfaceSnapshot``."""
        self._ensure_open()
        if filter is not None:
            if not isinstance(filter, dict):
                raise ServiceError("invalid-input", 400, {"field": "filter"})
            extra = set(filter) - {"owner", "kind", "group"}
            if extra:
                raise ServiceError("invalid-input", 400, {"unknownFields": sorted(extra)})
            if owner is None:
                owner = filter.get("owner")
            if kind is None:
                kind = filter.get("kind")
            if group is None:
                group = filter.get("group")

        if owner == "system":
            return []
        if owner is not None and owner != "registered":
            raise ServiceError("invalid-input", 400, {"field": "owner", "owner": owner})

        surf = self._surface
        out: list[dict[str, Any]] = []
        for tdef in sorted(
            surf.all_tools.values(),
            key=lambda t: (
                0 if (t.group or DEFAULT_TOOL_GROUP) == DEFAULT_TOOL_GROUP else 1,
                t.group or DEFAULT_TOOL_GROUP,
                t.name,
            ),
        ):
            t_kind = tdef.kind if tdef.kind is not None else DEFAULT_TOOL_KIND
            t_group = tdef.group if tdef.group is not None else DEFAULT_TOOL_GROUP
            if kind is not None and t_kind != kind:
                continue
            if group is not None and t_group != group:
                continue
            if t_group == DEFAULT_TOOL_GROUP:
                enabled = True
                delivery = tdef.delivery if tdef.delivery is not None else "eager"
            else:
                grp_state = surf.tool_groups[t_group]
                enabled = grp_state.enabled
                delivery = (
                    tdef.delivery
                    if tdef.delivery is not None
                    else (grp_state.delivery if grp_state.delivery is not None else "deferred")
                )
            out.append({
                "name": tdef.name,
                "owner": "registered",
                "kind": t_kind,
                "group": t_group,
                "delivery": delivery,
                "enabled": enabled,
                "description": tdef.description,
                "fingerprint": surf.tool_fingerprints[tdef.name],
            })
        return out

    listTools = list_tools

    def _validate_open_sessions_referential_integrity(
        self,
        old: HostSurfaceSnapshot,
        candidate: HostSurfaceSnapshot,
        open_sessions: list[tuple[str, Session]],
    ) -> None:
        """Full-branch referential check across ALL open sessions' branches, pending spawns, and queued directives."""
        old_models = {
            f"{pid}/{m['id']}"
            for pid, prov in old.providers.items()
            for m in prov["models"]
        }
        candidate_models = {
            f"{pid}/{m['id']}"
            for pid, prov in candidate.providers.items()
            for m in prov["models"]
        }

        def _model_allowed_in_profile(prof: ProfileDefinition, mkey: str) -> bool:
            allowed = prof.models.get("allowed")
            if allowed is not None:
                return mkey in allowed
            return mkey == prof.models["default"]

        for sid, sess in open_sessions:
            used_profiles: set[str] = set()
            # (profile_id, model_key) pairs to validate both existence and models.allowed membership
            used_profile_models: set[tuple[str, str]] = set()
            # Track profile per conversationId across all branches so queued directives resolve their profile
            conv_profiles: dict[str, set[str]] = {}

            journal = sess.journal
            all_keys = set(journal.records.keys())
            if hasattr(journal, "_versions") and isinstance(journal._versions, dict):
                all_keys.update(journal._versions.keys())

            # First pass: session:meta & all conversation:* versions across all branches
            for key in all_keys:
                if key == SESSION_META_KEY:
                    for _seq, val in journal.versions(key):
                        if isinstance(val, dict) and isinstance(val.get("rootProfileId"), str) and val["rootProfileId"]:
                            used_profiles.add(val["rootProfileId"])
                elif key.startswith(CONVERSATION_PREFIX):
                    for _seq, val in journal.versions(key):
                        if not isinstance(val, dict):
                            continue
                        cid = val.get("conversationId")
                        pid = val.get("profileKey")
                        if isinstance(pid, str) and pid:
                            used_profiles.add(pid)
                            if isinstance(cid, str) and cid:
                                conv_profiles.setdefault(cid, set()).add(pid)
                        binding = val.get("activeBinding")
                        if isinstance(binding, dict):
                            mkey = binding.get("model")
                            if isinstance(mkey, str) and mkey and isinstance(pid, str) and pid:
                                used_profile_models.add((pid, mkey))

            # Include in-flight pending spawns
            for _cid, target_pid in getattr(sess, "_pending_spawn_profiles", {}).items():
                if isinstance(target_pid, str) and target_pid:
                    used_profiles.add(target_pid)
            for _cid, (target_pid, target_model) in getattr(sess, "_pending_spawn_models", {}).items():
                if isinstance(target_pid, str) and target_pid and isinstance(target_model, str) and target_model:
                    used_profile_models.add((target_pid, target_model))

            # Second pass: queued PendingDirective records (live and historical queued state)
            for key in all_keys:
                parsed_pd = parse_pending_directive_key(key)
                if parsed_pd is None:
                    continue
                cid, _req_id = parsed_pd
                live_pd = journal.records.get(key)
                if not isinstance(live_pd, dict) or live_pd.get("status") != "queued":
                    continue
                pd_models: list[str] = []
                next_b = live_pd.get("nextBinding")
                if isinstance(next_b, dict) and isinstance(next_b.get("model"), str):
                    pd_models.append(next_b["model"])
                for beh in live_pd.get("behaviors") or ():
                    if isinstance(beh, dict) and beh.get("type") == "model" and isinstance(beh.get("model"), str):
                        pd_models.append(beh["model"])
                if pd_models:
                    live_conv = journal.records.get(f"{CONVERSATION_PREFIX}{cid}")
                    pids = set(conv_profiles.get(cid, ()))
                    if isinstance(live_conv, dict) and isinstance(live_conv.get("profileKey"), str):
                        pids.add(live_conv["profileKey"])
                    for mkey in pd_models:
                        if not pids:
                            if mkey in old_models and mkey not in candidate_models:
                                raise ServiceError("model-in-use", 409, {"sessionId": sid, "model": mkey})
                        else:
                            for pid in pids:
                                used_profile_models.add((pid, mkey))

            # Reject profiles deleted by this update (never wedge on profiles already absent before cold open!)
            for pid in sorted(used_profiles):
                if pid in old.profiles and pid not in candidate.profiles:
                    raise ServiceError("surface-in-use", 409, {"sessionId": sid, "profileId": pid})

            # Reject models deleted or removed from profile.models.allowed by this update
            for pid, mkey in sorted(used_profile_models):
                if mkey in old_models and mkey not in candidate_models:
                    raise ServiceError("model-in-use", 409, {"sessionId": sid, "profileId": pid, "model": mkey})
                old_prof = old.profiles.get(pid)
                new_prof = candidate.profiles.get(pid)
                if old_prof is not None and new_prof is None:
                    raise ServiceError("surface-in-use", 409, {"sessionId": sid, "profileId": pid})
                if old_prof is not None and new_prof is not None:
                    if _model_allowed_in_profile(old_prof, mkey) and not _model_allowed_in_profile(new_prof, mkey):
                        raise ServiceError("model-in-use", 409, {"sessionId": sid, "profileId": pid, "model": mkey})

    async def update_surface(
        self,
        patch: dict[str, Any] | None = None,
        *,
        providers: Any = _UNSET,
        profiles: Any = _UNSET,
        default_profile_id: Any = _UNSET,
        registered_tools: Any = _UNSET,
        tool_groups: Any = _UNSET,
        workspace_instructions: Any = _UNSET,
        refresh_open_session_skills: bool | None = None,
    ) -> dict[str, Any]:
        """Single atomic hot-update entry with deterministic lock order, reentrancy guard, and two-phase skill refresh."""
        # Task-local reentrancy guard: fail fast with 409 instead of deadlocking on commit_lock!
        if IN_COMMIT_LOCK_SESSIONS.get():
            raise ServiceError("reentrant-surface-update", 409)
        self._ensure_open()

        if patch is not None:
            if not isinstance(patch, dict):
                raise ServiceError("invalid-configuration", 400, {"field": "patch"})
            allowed_keys = {
                "providers",
                "profiles",
                "defaultProfileId", "default_profile_id",
                "registeredTools", "registered_tools",
                "toolGroups", "tool_groups",
                "workspaceInstructions", "workspace_instructions",
                "refreshOpenSessionSkills", "refresh_open_session_skills",
            }
            extra = set(patch) - allowed_keys
            if extra:
                raise ServiceError("invalid-configuration", 400, {"unknownFields": sorted(extra)})
            for camel, snake in (
                ("defaultProfileId", "default_profile_id"),
                ("registeredTools", "registered_tools"),
                ("toolGroups", "tool_groups"),
                ("workspaceInstructions", "workspace_instructions"),
                ("refreshOpenSessionSkills", "refresh_open_session_skills"),
            ):
                if camel in patch and snake in patch:
                    raise ServiceError("invalid-configuration", 400, {"field": camel})

            if providers is _UNSET and "providers" in patch:
                providers = patch["providers"]
            if profiles is _UNSET and "profiles" in patch:
                profiles = patch["profiles"]
            if default_profile_id is _UNSET:
                if "defaultProfileId" in patch:
                    default_profile_id = patch["defaultProfileId"]
                elif "default_profile_id" in patch:
                    default_profile_id = patch["default_profile_id"]
            if registered_tools is _UNSET:
                if "registeredTools" in patch:
                    registered_tools = patch["registeredTools"]
                elif "registered_tools" in patch:
                    registered_tools = patch["registered_tools"]
            if tool_groups is _UNSET:
                if "toolGroups" in patch:
                    tool_groups = patch["toolGroups"]
                elif "tool_groups" in patch:
                    tool_groups = patch["tool_groups"]
            if workspace_instructions is _UNSET:
                if "workspaceInstructions" in patch:
                    workspace_instructions = patch["workspaceInstructions"]
                elif "workspace_instructions" in patch:
                    workspace_instructions = patch["workspace_instructions"]
            if refresh_open_session_skills is None:
                if "refreshOpenSessionSkills" in patch:
                    refresh_open_session_skills = patch["refreshOpenSessionSkills"]
                elif "refresh_open_session_skills" in patch:
                    refresh_open_session_skills = patch["refresh_open_session_skills"]

        do_refresh_skills = False if refresh_open_session_skills is None else refresh_open_session_skills
        if type(do_refresh_skills) is not bool:
            raise ServiceError("invalid-configuration", 400, {"field": "refreshOpenSessionSkills"})

        # Lock order: update_lock -> all open sessions' commit_lock in ascending session_id order -> swap snapshot!
        async with self._update_lock:
            self._ensure_open()
            open_list = sorted(
                ((sid, sess) for sid, sess in self._open_sessions.items() if not sess._closed),
                key=lambda item: item[0],
            )
            async with AsyncExitStack() as stack:
                for _sid, sess in open_list:
                    await stack.enter_async_context(sess._commit_lock)
                # Re-filter in case a session closed while waiting for its commit lock
                active_sessions = [(sid, sess) for sid, sess in open_list if not sess._closed]

                old = self._surface
                next_providers = list(old.providers.values()) if providers is _UNSET else providers
                next_profiles = list(old.profiles.values()) if profiles is _UNSET else profiles
                if default_profile_id is _UNSET:
                    # Keep old default_profile_id if still in next_profiles, else fail unless explicitly set
                    next_default_pid = old.default_profile_id
                else:
                    next_default_pid = default_profile_id
                next_static_tools = (
                    list(old.static_core_tools.values())
                    if registered_tools is _UNSET
                    else registered_tools
                )
                next_ws_inst = (
                    old.workspace_instructions
                    if workspace_instructions is _UNSET
                    else workspace_instructions
                )

                candidate = build_surface_snapshot(
                    generation=old.generation + 1,
                    providers=next_providers,
                    profiles=next_profiles,
                    default_profile_id=next_default_pid,
                    startup_mcp_tools=old.startup_mcp_tools,
                    registered_tools=next_static_tools,
                    existing_tool_groups=old.tool_groups,
                    tool_groups_patch=None if tool_groups is _UNSET else tool_groups,
                    workspace_instructions=next_ws_inst,
                    allow_group_deletion=True,
                )

                # Full-branch referential integrity validation
                self._validate_open_sessions_referential_integrity(old, candidate, active_sessions)

                descriptors_eq = surface_descriptors_equal(old, candidate)
                callables_eq = surface_callables_equal(old, candidate) if descriptors_eq else False

                # Phase 1 of two-phase atomic skill refresh (strict disk scan + stage temp files BEFORE swap!)
                staged_skills: list[tuple[str, Session, Path]] = []
                new_skill_snap: LoadedSkillSnapshot | None = None
                if do_refresh_skills:
                    try:
                        new_skill_snap = scan_skill_snapshot(candidate.profiles.values(), strict=True)
                        for sid, sess in active_sessions:
                            if sess.skills_path is not None:
                                tmp_path = stage_skill_snapshot(sess.skills_path, new_skill_snap)
                                staged_skills.append((sid, sess, tmp_path))
                    except Exception:
                        for _sid, _sess, tmp_path in staged_skills:
                            try:
                                tmp_path.unlink(missing_ok=True)
                            except OSError:
                                pass
                        raise

                def _commit_staged_skills() -> dict[str, str]:
                    failures: dict[str, str] = {}
                    assert new_skill_snap is not None
                    for sid, sess, tmp_path in staged_skills:
                        try:
                            assert sess.skills_path is not None
                            commit_staged_skill_snapshot(tmp_path, sess.skills_path)
                            sess.skill_snapshot = new_skill_snap
                        except OSError as exc:
                            try:
                                tmp_path.unlink(missing_ok=True)
                            except OSError:
                                pass
                            failures[sid] = str(exc)
                    return failures

                # Case A: True no-op (descriptors equal AND all callables identical)
                if descriptors_eq and callables_eq:
                    resolved_fut = self._create_retired_future([])
                    result: dict[str, Any] = {
                        "generation": old.generation,
                        "changed": False,
                        "retired": resolved_fut,
                    }
                    if do_refresh_skills:
                        skill_failures = _commit_staged_skills()
                        result["skillsRefreshed"] = True
                        if skill_failures:
                            result["skillRefreshFailures"] = skill_failures
                    return result

                # Case B: Closure-refresh ONLY (descriptors equal, callable identity changed e.g. MCP reconnect)
                if descriptors_eq and not callables_eq:
                    final_snap = replace(candidate, generation=old.generation)
                    retired_fut = self._create_retired_future(retired_tool_definitions(old, final_snap))
                    self._surface = final_snap
                    result = {
                        "generation": old.generation,
                        "changed": False,
                        "retired": retired_fut,
                    }
                    if do_refresh_skills:
                        skill_failures = _commit_staged_skills()
                        result["skillsRefreshed"] = True
                        if skill_failures:
                            result["skillRefreshFailures"] = skill_failures
                    return result

                # Case C: Substantive semantic change -> publish generation + 1
                pre_session_info: dict[str, tuple[bool, str]] = {}
                pre_conv_states: dict[tuple[str, str], dict[str, Any]] = {}
                for sid, sess in active_sessions:
                    impl = sess.implementation_info()
                    pre_session_info[sid] = (bool(impl["compatible"]), str(impl["availableHash"]))
                    sess_ov = load_session_overrides(sess.journal.records)
                    mem_ov = sess._memory_overrides
                    for key, val in sess.journal.records.items():
                        if not key.startswith(CONVERSATION_PREFIX) or not isinstance(val, dict):
                            continue
                        if val.get("lifecycle") == "closed":
                            continue
                        prof = old.profiles.get(val["profileKey"])
                        if prof is None:
                            continue
                        cid = val["conversationId"]
                        pre_conv_states[(sid, cid)] = resolve_conversation_tool_states(
                            surface=old,
                            profile=prof,
                            conv_record=val,
                            memory_overrides=mem_ov,
                            session_overrides=sess_ov,
                            journal=None,
                        )

                retired_fut = self._create_retired_future(retired_tool_definitions(old, candidate))
                self._surface = candidate

                skill_failures_c: dict[str, str] = {}
                if do_refresh_skills:
                    skill_failures_c = _commit_staged_skills()

                # Sync-advance BINDING_KEY ONLY for sessions already compatible BEFORE update!
                binding_failures: dict[str, str] = {}
                stamp = now()
                for sid, sess in active_sessions:
                    was_compat, old_hash = pre_session_info[sid]
                    if was_compat:
                        new_impl = sess.implementation_info()
                        new_hash = str(new_impl["availableHash"])
                        if new_hash != old_hash:
                            try:
                                sess.journal.append([
                                    {"id": binding_rec.BINDING_KEY, "value": binding_rec.record(new_hash, stamp)}
                                ])
                            except Exception as exc:
                                binding_failures[sid] = str(exc)

                    # Emit per-conversation transient `tools_changed` events
                    sess_ov = load_session_overrides(sess.journal.records)
                    mem_ov = sess._memory_overrides
                    for key, val in sess.journal.records.items():
                        if not key.startswith(CONVERSATION_PREFIX) or not isinstance(val, dict):
                            continue
                        if val.get("lifecycle") == "closed":
                            continue
                        cid = val["conversationId"]
                        before_st = pre_conv_states.get((sid, cid))
                        prof = candidate.profiles.get(val["profileKey"])
                        if before_st is None or prof is None:
                            continue
                        after_st = resolve_conversation_tool_states(
                            surface=candidate,
                            profile=prof,
                            conv_record=val,
                            memory_overrides=mem_ov,
                            session_overrides=sess_ov,
                            journal=None,
                        )
                        ev = diff_tools_changed_event(
                            conversation_id=cid,
                            generation=candidate.generation,
                            overrides_rev=sess.overrides_rev,
                            before=before_st,
                            after=after_st,
                        )
                        if ev is not None:
                            sess.emit_watch(ev)

                result = {
                    "generation": candidate.generation,
                    "changed": True,
                    "retired": retired_fut,
                }
                if do_refresh_skills:
                    result["skillsRefreshed"] = True
                    if skill_failures_c:
                        result["skillRefreshFailures"] = skill_failures_c
                if binding_failures:
                    result["bindingFailures"] = binding_failures
                return result

    updateSurface = update_surface

    def _ensure_open(self) -> None:
        if self._closed:
            raise ServiceError("server-closed", 503)

    def _register_open_session(self, session_id: str, session: Session, journal_path: Path) -> None:
        self._open_sessions[session_id] = session
        ident = _file_identity(journal_path)
        if ident is not None:
            self._open_by_identity[ident] = session_id
            self._identity_by_open_sid[session_id] = ident

    def _unregister_open_session(self, session_id: str) -> None:
        self._open_sessions.pop(session_id, None)
        ident = self._identity_by_open_sid.pop(session_id, None)
        if ident is not None and self._open_by_identity.get(ident) == session_id:
            self._open_by_identity.pop(ident, None)

    def _paths_for(self, session_id: str) -> SessionPaths:
        if not isinstance(session_id, str) or _SESSION_ID_RE.fullmatch(session_id) is None:
            raise ServiceError("invalid-session-id", 400, {"sessionId": session_id})
        return session_paths_of(self.data_dir, self.storage, session_id)

    def _release_session_lock(self, session_id: str) -> None:
        held = self._session_locks.pop(session_id, None)
        if held is None:
            return
        try:
            held.close()
        except Exception:
            pass

    def _on_session_close(self, session_id: str) -> None:
        self._unregister_open_session(session_id)
        if session_id not in self._suppress_unlock_on_close:
            self._release_session_lock(session_id)

    def _atomic_cleanup_session_files(
        self,
        paths: SessionPaths,
        held_lock: VolumeLock | None,
        *,
        remove_session_dir: bool,
        rollback: bool = False,
    ) -> None:
        """Delete session files while still holding ``held_lock``; never do post-unlock recursive rmtree or POSIX lock unlink."""
        if paths.layout == "per-session-dir" and paths.session_dir is not None and remove_session_dir:
            staging_dir: Path | None = None
            staging_lock: Path | None = None
            cleanup_error: OSError | None = None
            try:
                # Atomically move the entire locked session directory out of the active namespace before unlocking.
                candidate = self.sessions_dir / f".delete-{new_ref()}"
                os.rename(paths.session_dir, candidate)
                staging_dir = candidate
            except FileNotFoundError:
                staging_dir = None
            except OSError:
                # Fallback (e.g. Windows lock preventing directory rename): remove committed journal & data while locked.
                for action in (
                    lambda: paths.journal_path.unlink(missing_ok=True),
                    lambda: paths.skills_path.unlink(missing_ok=True),
                    lambda: shutil.rmtree(paths.artifacts_dir) if paths.artifacts_dir.exists() else None,
                    lambda: shutil.rmtree(paths.index_dir) if paths.index_dir.exists() else None,
                ):
                    try:
                        action()
                    except FileNotFoundError:
                        pass
                    except OSError as exc:
                        cleanup_error = cleanup_error or exc
                # On POSIX, isolate paths.lock_path out of session_dir WHILE STILL LOCKED before unlock & rmdir.
                if held_lock is not None and os.name != "nt":
                    try:
                        lock_candidate = self.sessions_dir / f".delete-lock-{new_ref()}"
                        os.rename(paths.lock_path, lock_candidate)
                        staging_lock = lock_candidate
                    except FileNotFoundError:
                        pass
                    except OSError as exc:
                        cleanup_error = cleanup_error or exc
            finally:
                if held_lock is not None:
                    try:
                        held_lock.close()
                    except Exception:
                        pass
            if staging_dir is not None:
                try:
                    shutil.rmtree(staging_dir)
                except FileNotFoundError:
                    pass
                except OSError as exc:
                    cleanup_error = cleanup_error or exc
            else:
                if staging_lock is not None:
                    cleanup_lock_artifacts(staging_lock)
                elif held_lock is not None and os.name == "nt":
                    cleanup_lock_artifacts(paths.lock_path)
                try:
                    paths.session_dir.rmdir()
                except FileNotFoundError:
                    pass
                except OSError:
                    # Do not recursively force-delete if a concurrent creator already claimed the directory.
                    pass
            if cleanup_error is not None and not rollback:
                raise ServiceError("storage-failed", 503) from None
            return

        # Flat layout, or per-session-dir rollback where the session directory already existed prior to this call.
        cleanup_error = None
        try:
            for action in (
                lambda: paths.journal_path.unlink(missing_ok=True),
                lambda: paths.skills_path.unlink(missing_ok=True),
                lambda: shutil.rmtree(paths.artifacts_dir) if paths.artifacts_dir.exists() else None,
                lambda: (
                    shutil.rmtree(paths.response_artifacts_dir)
                    if paths.response_artifacts_dir != paths.artifacts_dir
                    and paths.response_artifacts_dir.exists()
                    else None
                ),
                lambda: shutil.rmtree(paths.index_dir) if paths.index_dir.exists() else None,
            ):
                try:
                    action()
                except FileNotFoundError:
                    pass
                except OSError as exc:
                    cleanup_error = cleanup_error or exc
        finally:
            if held_lock is not None:
                _release_and_remove_lock(held_lock, paths.lock_path, ignore_errors=rollback)
        if cleanup_error is not None and not rollback:
            raise ServiceError("storage-failed", 503) from None

    def _acquire_existing_session_lock(self, paths: SessionPaths) -> VolumeLock:
        if not paths.journal_path.is_file():
            raise ServiceError("session-not-found", 404, {"sessionId": paths.session_id})
        lock = VolumeLock(
            paths.lock_dir,
            lock_file=paths.lock_file,
            session_id=paths.session_id,
            create_dir=False,
        )
        if not paths.journal_path.is_file():
            # Rename-stage and remove the orphan lock while still holding it (zero lock theft / zero orphan).
            _release_and_remove_lock(lock, paths.lock_path)
            raise ServiceError("session-not-found", 404, {"sessionId": paths.session_id})
        return lock

    def _acquire_new_session_lock(self, paths: SessionPaths) -> tuple[VolumeLock, bool]:
        dir_created = paths.session_dir is not None and not paths.session_dir.exists()
        try:
            lock = VolumeLock(
                paths.lock_dir,
                lock_file=paths.lock_file,
                session_id=paths.session_id,
            )
        except ServiceError as exc:
            if exc.code == "session-already-open" and paths.journal_path.exists():
                raise ServiceError(
                    "session-already-exists", 409, {"sessionId": paths.session_id}
                ) from None
            raise
        if paths.journal_path.exists():
            try:
                lock.close()
            except Exception:
                pass
            raise ServiceError("session-already-exists", 409, {"sessionId": paths.session_id})
        return lock, dir_created

    def _attach_opened_session(
        self,
        paths: SessionPaths,
        acquired_lock: VolumeLock | None,
        *,
        release_lock_on_error: bool = True,
    ) -> Session:
        journal: Journal | None = None
        try:
            # Zero-side-effect pre-check: reject case-alias mismatches and unsupported schemaVersion
            # BEFORE opening a writable Journal (zero tail truncation or index writes on rejected journals).
            _validate_first_line_meta(_first_line_meta_info(paths.journal_path), paths.session_id)
            journal = Journal(
                paths.journal_path,
                session_id=paths.session_id,
                response_artifacts_dir=paths.response_artifacts_dir,
                index_dir=paths.index_dir,
            )
            if SESSION_META_KEY not in journal.records:
                raise ServiceError("corrupt-session", 503)
            meta_sid = _meta_session_id(journal.records)
            if meta_sid != paths.session_id:
                journal._derived["pending_batches"] = 0
                journal._derived["force_publish"] = False
                raise ServiceError("session-not-found", 404, {"sessionId": paths.session_id})
            try:
                check_session_schema_version(journal.records)
            except ServiceError:
                journal._derived["pending_batches"] = 0
                journal._derived["force_publish"] = False
                raise
            skill_snap = load_skill_snapshot(paths.skills_path)
            session = Session(
                session_id=paths.session_id,
                journal=journal,
                get_surface=lambda: self._surface,
                acquire_tool_lease=self.acquire_tool_lease,
                resolve_credential=self._resolve_credential,
                protocol=self.protocol,
                compute_impl_hash=self._compute_hash,
                on_interaction=self._on_interaction,
                resolve_spawn_metadata=self._resolve_spawn_metadata,
                artifacts_dir=paths.artifacts_dir,
                skills_path=paths.skills_path,
                skill_snapshot=skill_snap,
                on_close=self._on_session_close,
            )
            self._register_open_session(paths.session_id, session, paths.journal_path)
            if acquired_lock is not None:
                self._session_locks[paths.session_id] = acquired_lock
            return session
        except Exception:
            if journal is not None:
                try:
                    journal.close()
                except Exception:
                    pass
            if release_lock_on_error and acquired_lock is not None:
                try:
                    acquired_lock.close()
                except Exception:
                    pass
            raise

    def _compute_hash(self, root_profile_id: str, extra_profile_ids: list[str]) -> str:
        surf = self._surface
        return compute_session_implementation_hash(
            root_profile_id=root_profile_id,
            profiles=surf.profiles,
            providers=surf.providers,
            registered_tools=surf.core_tools,
            extra_profile_ids=extra_profile_ids,
            workspace_instructions=surf.workspace_instructions,
        )

    def list_sessions(self) -> list[str]:
        self._ensure_open()
        return list_stored_session_ids(self.data_dir, self.storage, _SESSION_ID_RE)

    async def create_session(
        self,
        *,
        profile_id: str | None = None,
        session_id: str | None = None,
        metadata: dict[str, Any] | None = None,
        initial_tasks: list[dict[str, Any]] | None = None,
    ) -> Session:
        """Create a new durable Session initialized with root ``main`` Conversation, schema v5, and start safePoint."""
        self._ensure_open()
        async with self._update_lock:
            self._ensure_open()
            surf = self._surface
            eff_profile_id = profile_id if profile_id is not None else surf.default_profile_id
            profile = surf.profiles.get(eff_profile_id)
            if profile is None:
                raise ServiceError("unknown-profile", 404, {"profileId": eff_profile_id})
            if profile.task_board is None and initial_tasks is not None:
                if not isinstance(initial_tasks, (list, tuple)) or len(initial_tasks) > 0:
                    raise ServiceError(
                        "invalid-input",
                        400,
                        {"field": "initialTasks", "reason": "task-board-disabled"},
                    )
            sid = session_id if session_id is not None else new_ref()
            paths = self._paths_for(sid)
            if sid in self._deleting_sessions:
                raise ServiceError("session-busy", 409, {"sessionId": sid})
            if sid in self._open_sessions or paths.journal_path.exists():
                raise ServiceError("session-already-exists", 409, {"sessionId": sid})
            validated_metadata = validate_conversation_metadata(metadata)
            stamp = now()
            initial_board = (
                build_initial_task_board(
                    conversation_id="main",
                    initial_tasks=initial_tasks,
                    max_items=int(profile.task_board["maxItems"]),
                    commit_seq=1,
                    created_at=stamp,
                )
                if profile.task_board is not None
                else None
            )

            acquired_lock: VolumeLock | None = None
            dir_created = False
            if self.storage.lock_scope == "session":
                acquired_lock, dir_created = self._acquire_new_session_lock(paths)
            else:
                dir_created = paths.session_dir is not None and not paths.session_dir.exists()

            impl_hash = self._compute_hash(eff_profile_id, [eff_profile_id])
            meta_rec: dict[str, Any] = {
                "schemaVersion": SESSION_SCHEMA_VERSION,
                "sessionId": sid,
                "rootProfileId": eff_profile_id,
                "foregroundConversationId": "main",
                "createdAt": stamp,
                "updatedAt": stamp,
            }
            if validated_metadata is not None:
                meta_rec["metadata"] = clone(validated_metadata)

            active_binding: dict[str, Any] = {
                "model": profile.models["default"],
                "instructions": profile.instructions,
                "allowAskUser": bool((profile.human_interaction or {}).get("allowAskUser", False)),
                "loadedSkills": [],
            }
            if profile.models.get("defaultEffort") is not None:
                active_binding["effort"] = profile.models["defaultEffort"]
            if profile.models.get("maxOutputTokens") is not None:
                active_binding["maxOutputTokens"] = profile.models["maxOutputTokens"]
            if profile.limits.get("turnDurationMs") is not None:
                active_binding["turnDurationMs"] = profile.limits["turnDurationMs"]

            own_max_depth = (profile.delegation or {}).get("maxDepth", 0)
            initial_branch_id = new_ref()
            root_conv: dict[str, Any] = {
                "conversationId": "main",
                "parentId": None,
                "depth": 0,
                "remainingDepth": own_max_depth,
                "profileKey": eff_profile_id,
                "retention": profile.retention,
                "lifecycle": "idle",
                "activeBranchId": initial_branch_id,
                "toolPool": initial_root_tool_pool(profile, surf),
                "activeBinding": active_binding,
                "stagedBackfills": [],
                "messageCount": 0,
                "createdAt": stamp,
                "updatedAt": stamp,
            }
            if validated_metadata is not None:
                root_conv["metadata"] = clone(validated_metadata)

            journal: Journal | None = None
            try:
                journal = Journal(
                    paths.journal_path,
                    session_id=sid,
                    response_artifacts_dir=paths.response_artifacts_dir,
                    index_dir=paths.index_dir,
                )
                skill_snap = capture_skill_snapshot(paths.skills_path, surf.profiles.values())
                init_changes: list[dict[str, Any]] = [
                    session_meta_change(meta_rec),
                    {"id": binding_rec.BINDING_KEY, "value": binding_rec.record(impl_hash, stamp)},
                    conversation_change(root_conv),
                ]
                if initial_board is not None:
                    init_changes.append(task_board_change(initial_board))
                commit_with_timeline(
                    journal,
                    init_changes,
                    kind="conversation-start",
                    emit_safe_point=True,
                    initial_branch_id=initial_branch_id,
                )
                session = Session(
                    session_id=sid,
                    journal=journal,
                    get_surface=lambda: self._surface,
                    acquire_tool_lease=self.acquire_tool_lease,
                    resolve_credential=self._resolve_credential,
                    protocol=self.protocol,
                    compute_impl_hash=self._compute_hash,
                    on_interaction=self._on_interaction,
                    resolve_spawn_metadata=self._resolve_spawn_metadata,
                    artifacts_dir=paths.artifacts_dir,
                    skills_path=paths.skills_path,
                    skill_snapshot=skill_snap,
                    on_close=self._on_session_close,
                )
                self._register_open_session(sid, session, paths.journal_path)
                if acquired_lock is not None:
                    self._session_locks[sid] = acquired_lock
                return session
            except Exception:
                if journal is not None:
                    try:
                        journal.close()
                    except Exception:
                        pass
                self._atomic_cleanup_session_files(
                    paths,
                    acquired_lock,
                    remove_session_dir=dir_created,
                    rollback=True,
                )
                raise

    async def open_session(self, session_id: str) -> Session:
        """Open an existing session from disk (cold replay via Journal, schema v5 check first)."""
        self._ensure_open()
        paths = self._paths_for(session_id)
        if session_id in self._deleting_sessions:
            raise ServiceError("session-busy", 409, {"sessionId": session_id})
        existing = self._open_sessions.get(session_id)
        if existing is not None:
            if not existing._closed:
                return existing
            # Wait for in-flight close() to finish draining & releasing lock before reopening cleanly.
            await existing.close()
        async with self._update_lock:
            self._ensure_open()
            if session_id in self._deleting_sessions:
                raise ServiceError("session-busy", 409, {"sessionId": session_id})
            rechecked = self._open_sessions.get(session_id)
            if rechecked is not None and not rechecked._closed:
                return rechecked
            if not paths.journal_path.is_file():
                raise ServiceError("session-not-found", 404, {"sessionId": session_id})
            ident = _file_identity(paths.journal_path)
            if ident is not None:
                other_sid = self._open_by_identity.get(ident)
                if other_sid is not None and other_sid != session_id:
                    raise ServiceError(
                        "session-already-open",
                        409,
                        {"constraint": "storage-owner", "sessionId": session_id},
                    )
                if ident in self._deleting_by_identity:
                    raise ServiceError("session-busy", 409, {"sessionId": session_id})
            acquired_lock = (
                self._acquire_existing_session_lock(paths)
                if self.storage.lock_scope == "session"
                else None
            )
            return self._attach_opened_session(paths, acquired_lock)

    async def fork_session(
        self,
        source_session_id: str,
        options: dict[str, Any] | None = None,
        *,
        point_id: str | None = None,
        new_session_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Session:
        """Fork ``source_session_id`` into an independent ``Session`` from its quiescent head or ``point_id``."""
        self._ensure_open()
        if options is not None:
            if not isinstance(options, dict):
                raise ServiceError("invalid-input", 400, {"field": "options"})
            extra_opts = set(options) - {"pointId", "point_id", "newSessionId", "new_session_id", "metadata"}
            if extra_opts:
                raise ServiceError("invalid-input", 400, {"unknownFields": sorted(extra_opts)})
            if "pointId" in options and "point_id" in options:
                raise ServiceError("invalid-input", 400, {"field": "pointId"})
            if "newSessionId" in options and "new_session_id" in options:
                raise ServiceError("invalid-input", 400, {"field": "newSessionId"})

        eff_point_id = (
            point_id
            if point_id is not None
            else (options.get("pointId", options.get("point_id")) if options is not None else None)
        )
        eff_new_sid = (
            new_session_id
            if new_session_id is not None
            else (options.get("newSessionId", options.get("new_session_id")) if options is not None else None)
        )
        eff_meta_raw = (
            metadata
            if metadata is not None
            else (options.get("metadata") if options is not None else None)
        )

        source_paths = self._paths_for(source_session_id)
        if eff_point_id is not None and (not isinstance(eff_point_id, str) or not eff_point_id.strip()):
            raise ServiceError("invalid-input", 400, {"field": "pointId"})
        clean_metadata = validate_conversation_metadata(eff_meta_raw)

        dest_sid = eff_new_sid if eff_new_sid is not None else new_ref()
        dest_paths = self._paths_for(dest_sid)

        if source_session_id in self._deleting_sessions:
            raise ServiceError("session-busy", 409, {"sessionId": source_session_id})
        if dest_sid in self._deleting_sessions:
            raise ServiceError("session-busy", 409, {"sessionId": dest_sid})

        opened_source = self._open_sessions.get(source_session_id)
        if opened_source is None:
            if not source_paths.journal_path.is_file():
                raise ServiceError("session-not-found", 404, {"sessionId": source_session_id})
            src_ident = _file_identity(source_paths.journal_path)
            if src_ident is not None:
                if src_ident in self._deleting_by_identity:
                    raise ServiceError("session-busy", 409, {"sessionId": source_session_id})
                other_src_sid = self._open_by_identity.get(src_ident)
                if other_src_sid is not None and other_src_sid != source_session_id:
                    raise ServiceError("session-not-found", 404, {"sessionId": source_session_id})
        if dest_sid in self._open_sessions or dest_paths.journal_path.exists():
            raise ServiceError("session-already-exists", 409, {"sessionId": dest_sid})

        def _extract_cut(
            src_journal: Journal,
            live_session: Session | None,
            raw_bytes: bytes,
        ) -> tuple[
            list[dict[str, Any]],
            set[str],
            set[int],
            set[str],
            set[str],
            dict[str, int] | None,
            dict[str, Any] | None,
        ]:
            check_session_schema_version(src_journal.records)
            idx = timeline.checked_timeline(src_journal.records)
            live_limit_overrides: dict[str, int] | None = None
            if eff_point_id is None:
                vis = timeline.visible(idx)
                if vis is None or not vis["nodes"]:
                    raise ServiceError("corrupt-session", 503)
                # [P1-2]: Reject when open session is busy OR persisted state has any active/paused/unfinished work!
                if live_session is not None and live_session.is_busy():
                    raise ServiceError("session-busy", 409, {"sessionId": source_session_id})
                if not point_ready(src_journal.records) or any(
                    isinstance(v, dict) and v.get("lifecycle") in ("active", "paused")
                    for k, v in src_journal.records.items()
                    if k.startswith(CONVERSATION_PREFIX)
                ):
                    raise ServiceError("session-busy", 409, {"sessionId": source_session_id})
                path_nodes = list(vis["nodes"])
                target_seq = vis["untilSeq"] or src_journal.seq
                # [P1-3]: Read through src_journal.seq when point_id is omitted so post-node rebind/rewind/probe rows are captured!
                read_until_seq = src_journal.seq
                live_meta = src_journal.records.get(SESSION_META_KEY)
                if isinstance(live_meta, dict) and isinstance(live_meta.get("limitOverrides"), dict):
                    live_limit_overrides = clone(live_meta["limitOverrides"])
            else:
                pt = idx["points"].get(eff_point_id)
                if pt is None:
                    raise ServiceError(
                        "safe-point-not-found",
                        404,
                        {"sessionId": source_session_id, "pointId": eff_point_id},
                    )
                target_node_id = pt["nodeId"]
                target_node = idx["nodes"].get(target_node_id)
                if target_node is None:
                    raise ServiceError("corrupt-session", 503)
                path_nodes = timeline.chain(idx, target_node_id)
                target_seq = target_node["seq"]
                read_until_seq = target_seq

            visible_node_ids = set(path_nodes)
            visible_node_seqs = {idx["nodes"][nid]["seq"] for nid in path_nodes}
            branch_snap = src_journal.snapshot(seqs=visible_node_seqs, until_seq=target_seq)
            visible_turn_ids = {
                v["turnId"]
                for k, v in branch_snap.items()
                if parse_turn_key(k) is not None and isinstance(v, dict) and isinstance(v.get("turnId"), str)
            }
            visible_response_refs = {
                v["responseRef"]
                for v in branch_snap.values()
                if isinstance(v, dict) and isinstance(v.get("responseRef"), str)
            }

            # [P1-3]: Preserve standalone Session.rebind() / post-rewind binding across fork!
            src_meta = src_journal.records.get(SESSION_META_KEY) or {}
            src_root_pid = src_meta.get("rootProfileId", "") if isinstance(src_meta, dict) else ""
            src_profiles = sorted({
                v["profileKey"]
                for k, v in src_journal.records.items()
                if k.startswith(CONVERSATION_PREFIX) and isinstance(v, dict) and isinstance(v.get("profileKey"), str)
            })
            src_bind = src_journal.records.get(binding_rec.BINDING_KEY)
            src_is_compatible = False
            if (
                isinstance(src_bind, dict)
                and src_root_pid in self.profiles
                and all(pid in self.profiles for pid in src_profiles)
            ):
                src_is_compatible = src_bind.get("boundHash") == self._compute_hash(src_root_pid, src_profiles)

            fork_meta = branch_snap.get(SESSION_META_KEY)
            if not isinstance(fork_meta, dict):
                fork_meta = src_meta if isinstance(src_meta, dict) else {}
            fork_root_pid = fork_meta.get("rootProfileId", "")
            fork_profiles = sorted({
                v["profileKey"]
                for k, v in branch_snap.items()
                if k.startswith(CONVERSATION_PREFIX) and isinstance(v, dict) and isinstance(v.get("profileKey"), str)
            })

            effective_binding_rec: dict[str, Any] | None = None
            if eff_point_id is None and isinstance(src_bind, dict):
                effective_binding_rec = clone(src_bind)
            elif (
                src_is_compatible
                and fork_root_pid in self.profiles
                and all(pid in self.profiles for pid in fork_profiles)
            ):
                effective_binding_rec = binding_rec.record(
                    self._compute_hash(fork_root_pid, fork_profiles),
                    now(),
                )
            elif isinstance(branch_snap.get(binding_rec.BINDING_KEY), dict):
                effective_binding_rec = clone(branch_snap[binding_rec.BINDING_KEY])
            elif isinstance(src_bind, dict):
                effective_binding_rec = clone(src_bind)

            raw_rows = _parse_raw_rows(raw_bytes, read_until_seq)

            return (
                raw_rows,
                visible_node_ids,
                visible_node_seqs,
                visible_turn_ids,
                visible_response_refs,
                live_limit_overrides,
                effective_binding_rec,
            )

        source_lock: VolumeLock | None = None
        try:
            if opened_source is not None and not opened_source._closed:
                def _extract_from_open():
                    try:
                        raw_bytes = source_paths.journal_path.read_bytes()
                    except FileNotFoundError:
                        raise ServiceError("session-not-found", 404, {"sessionId": source_session_id}) from None
                    except OSError:
                        raise ServiceError("storage-failed", 503) from None
                    return _extract_cut(opened_source.journal, opened_source, raw_bytes)

                (
                    raw_rows,
                    visible_node_ids,
                    visible_node_seqs,
                    visible_turn_ids,
                    visible_response_refs,
                    live_limit_overrides,
                    effective_binding_rec,
                ) = await opened_source.run_with_commit_lock(_extract_from_open)

                # [P0-2]: Revalidate server open state and destination slot after crossing the await boundary.
                self._ensure_open()
                if dest_sid in self._deleting_sessions:
                    raise ServiceError("session-busy", 409, {"sessionId": dest_sid})
                if dest_sid in self._open_sessions or dest_paths.journal_path.exists():
                    raise ServiceError("session-already-exists", 409, {"sessionId": dest_sid})
            elif opened_source is not None and eff_point_id is None:
                # Source session is mid-close -> reject head fork rather than racing with drain.
                raise ServiceError("session-busy", 409, {"sessionId": source_session_id})
            else:
                # Head fork (no point_id) acquires exclusive source lock in session-lock mode
                # and holds it until referenced artifacts have been copied;
                # historical safePoint fork reads committed lines strictly read-only without blocking an active writer.
                if self.storage.lock_scope == "session" and eff_point_id is None:
                    source_lock = self._acquire_existing_session_lock(source_paths)
                temp_journal: Journal | None = None
                try:
                    try:
                        raw_bytes = source_paths.journal_path.read_bytes()
                    except FileNotFoundError:
                        raise ServiceError("session-not-found", 404, {"sessionId": source_session_id}) from None
                    except OSError:
                        raise ServiceError("storage-failed", 503) from None
                    _validate_first_line_meta(_first_line_meta_info_from_bytes(raw_bytes), source_session_id)
                    temp_journal = Journal(
                        source_paths.journal_path,
                        session_id=source_session_id,
                        response_artifacts_dir=source_paths.response_artifacts_dir,
                        index_dir=source_paths.index_dir,
                        read_only=True,
                        initial_data=raw_bytes,
                    )
                    src_meta_sid = _meta_session_id(temp_journal.records)
                    if src_meta_sid != source_session_id:
                        raise ServiceError("session-not-found", 404, {"sessionId": source_session_id})
                    (
                        raw_rows,
                        visible_node_ids,
                        visible_node_seqs,
                        visible_turn_ids,
                        visible_response_refs,
                        live_limit_overrides,
                        effective_binding_rec,
                    ) = _extract_cut(temp_journal, None, raw_bytes)
                finally:
                    if temp_journal is not None:
                        temp_journal.close()

            # Filter to visible branch node rows + referenced accounting-only rows (request:* / attempt:*).
            kept_rows: list[dict[str, Any]] = []
            last_seen_node_visible = True
            for row in raw_rows:
                rseq = row["seq"]
                rchanges = row["changes"]
                for ch in rchanges:
                    if ch["id"].startswith("node:") and isinstance(ch["value"], dict):
                        last_seen_node_visible = ch["value"].get("nodeId") in visible_node_ids
                    elif ch["id"] == timeline.CURRENT_KEY and isinstance(ch["value"], dict):
                        last_seen_node_visible = ch["value"].get("head") in visible_node_ids
                if rseq in visible_node_seqs:
                    kept_rows.append(row)
                    continue
                if rchanges and all(ch["id"].startswith(("request:", "attempt:")) for ch in rchanges):
                    keep_acc = False
                    for ch in rchanges:
                        cid_key = ch["id"]
                        cval = ch["value"]
                        if not isinstance(cval, dict):
                            continue
                        if cid_key.startswith("request:"):
                            rref = cid_key[len("request:") :]
                            owner = cval.get("owner") if isinstance(cval.get("owner"), dict) else {}
                            if (
                                rref in visible_response_refs
                                or owner.get("turnId") in visible_turn_ids
                                or (owner.get("turnId") is None and last_seen_node_visible)
                            ):
                                keep_acc = True
                                break
                        elif cid_key.startswith("attempt:"):
                            rest = cid_key[len("attempt:") :]
                            rref = rest.rsplit(":", 1)[0] if ":" in rest else rest
                            if (
                                rref in visible_response_refs
                                or cval.get("turnId") in visible_turn_ids
                                or (cval.get("turnId") is None and last_seen_node_visible)
                            ):
                                keep_acc = True
                                break
                    if keep_acc:
                        kept_rows.append(row)

            if not kept_rows:
                raise ServiceError("corrupt-session", 503)

            seq_remap = {row["seq"]: idx_pos + 1 for idx_pos, row in enumerate(kept_rows)}
            sorted_old_seqs = sorted(seq_remap)

            def _remap_seq(old_seq: int) -> int:
                if old_seq in seq_remap:
                    return seq_remap[old_seq]
                best = 1
                for k in sorted_old_seqs:
                    if k <= old_seq:
                        best = seq_remap[k]
                    else:
                        break
                return best

            fork_branch_id = f"fork_{new_ref()[:12]}"
            root_node_id: str | None = None
            root_node_seq = 1
            last_node_id: str | None = None
            node_depth = 0
            rewritten_batches: list[list[dict[str, Any]]] = []

            last_meta_row_pos = max(
                (
                    i
                    for i, r in enumerate(kept_rows)
                    if any(c["id"] == SESSION_META_KEY for c in r["changes"])
                ),
                default=-1,
            )

            for idx_pos, row in enumerate(kept_rows):
                new_seq = idx_pos + 1
                new_changes: list[dict[str, Any]] = []
                row_has_node = False

                for ch in row["changes"]:
                    key = ch["id"]
                    val = ch["value"]
                    if (
                        key == timeline.CURRENT_KEY
                        or key.startswith(timeline.BRANCH_PREFIX)
                        or key.startswith("rewind:")
                        or key.startswith("rewind-op:")
                        or key == binding_rec.BINDING_KEY
                    ):
                        continue
                    if key.startswith(timeline.POINT_PREFIX):
                        if not isinstance(val, dict) or val.get("nodeId") not in visible_node_ids:
                            continue
                        new_changes.append(clone(ch))
                        continue
                    if key.startswith(timeline.NODE_PREFIX):
                        if not isinstance(val, dict):
                            raise ServiceError("corrupt-session", 503)
                        row_has_node = True
                        node_depth += 1
                        nid = val["nodeId"]
                        if root_node_id is None:
                            root_node_id = nid
                            root_node_seq = new_seq
                        last_node_id = nid
                        new_changes.append({
                            "id": key,
                            "value": {**clone(val), "seq": new_seq, "depth": node_depth},
                        })
                        continue
                    if key == SESSION_META_KEY and isinstance(val, dict):
                        m_val = {**clone(val), "sessionId": dest_sid}
                        if clean_metadata is not None:
                            m_val["metadata"] = clone(clean_metadata)
                        if idx_pos == last_meta_row_pos and live_limit_overrides is not None:
                            m_val["limitOverrides"] = clone(live_limit_overrides)
                        new_changes.append({"id": SESSION_META_KEY, "value": m_val})
                        continue
                    if key.startswith(CONVERSATION_PREFIX) and isinstance(val, dict):
                        c_val = {**clone(val), "activeBranchId": fork_branch_id}
                        if key == "conversation:main" and clean_metadata is not None:
                            c_val["metadata"] = clone(clean_metadata)
                        new_changes.append({"id": key, "value": c_val})
                        continue
                    if key.startswith("interaction:") and isinstance(val, dict):
                        i_val = clone(val)
                        if "sessionId" in i_val:
                            i_val["sessionId"] = dest_sid
                        new_changes.append({"id": key, "value": i_val})
                        continue
                    if parse_compaction_key(key) is not None and isinstance(val, dict):
                        cp_val = clone(val)
                        if type(cp_val.get("snapshotSeq")) is int:
                            cp_val["snapshotSeq"] = _remap_seq(cp_val["snapshotSeq"])
                        if type(cp_val.get("coveredThroughSeq")) is int:
                            cp_val["coveredThroughSeq"] = _remap_seq(cp_val["coveredThroughSeq"])
                        if "branchId" in cp_val:
                            cp_val["branchId"] = fork_branch_id
                        new_changes.append({"id": key, "value": cp_val})
                        continue
                    if parse_task_board_key(key) is not None and isinstance(val, dict):
                        tb_val = clone(val)
                        if type(tb_val.get("lastUpdatedCommitSeq")) is int:
                            tb_val["lastUpdatedCommitSeq"] = _remap_seq(tb_val["lastUpdatedCommitSeq"])
                        new_changes.append({"id": key, "value": tb_val})
                        continue
                    if key.startswith("directive:") and isinstance(val, dict):
                        d_val = clone(val)
                        if type(d_val.get("commitSeq")) is int:
                            d_val["commitSeq"] = _remap_seq(d_val["commitSeq"])
                        new_changes.append({"id": key, "value": d_val})
                        continue
                    if key.startswith("post-event:") and isinstance(val, dict):
                        pe_val = clone(val)
                        if isinstance(pe_val.get("receipt"), dict) and type(pe_val["receipt"].get("commitSeq")) is int:
                            pe_val["receipt"]["commitSeq"] = _remap_seq(pe_val["receipt"]["commitSeq"])
                        new_changes.append({"id": key, "value": pe_val})
                        continue
                    if key.startswith("request:") and isinstance(val, dict):
                        req_val = clone(val)
                        if isinstance(req_val.get("owner"), dict) and type(req_val["owner"].get("snapshotSeq")) is int:
                            req_val["owner"] = {
                                **req_val["owner"],
                                "snapshotSeq": _remap_seq(req_val["owner"]["snapshotSeq"]),
                            }
                        new_changes.append({"id": key, "value": req_val})
                        continue
                    new_changes.append(clone(ch))

                if idx_pos == 0 and effective_binding_rec is not None:
                    new_changes.append({"id": binding_rec.BINDING_KEY, "value": clone(effective_binding_rec)})

                if row_has_node:
                    assert root_node_id is not None and last_node_id is not None
                    new_changes.append({
                        "id": timeline.BRANCH_PREFIX + fork_branch_id,
                        "value": timeline.new_branch(fork_branch_id, last_node_id, root_node_id, root_node_seq),
                    })
                    new_changes.append({
                        "id": timeline.CURRENT_KEY,
                        "value": timeline.new_current(fork_branch_id, last_node_id),
                    })

                if new_changes:
                    rewritten_batches.append(new_changes)

            serialized_lines: list[str] = []
            for idx_pos, chs in enumerate(rewritten_batches):
                encoded = (
                    json.dumps(
                        {"version": 1, "seq": idx_pos + 1, "changes": chs},
                        ensure_ascii=False,
                        separators=(",", ":"),
                    )
                    + "\n"
                )
                if len(encoded.encode("utf-8")) > MAX_RECORD_BYTES:
                    raise ServiceError("record-too-large", 413)
                serialized_lines.append(encoded)
            jsonl_payload = "".join(serialized_lines)

            required_artifact_files, required_response_files, optional_artifact_digests = (
                _collect_required_artifacts(rewritten_batches)
            )

            def _copy_artifacts(
                src_dir: Path,
                dst_dir: Path,
                required_files: set[str],
                optional_digests: set[str],
            ) -> None:
                if not required_files and not optional_digests:
                    return
                names_to_copy: set[str] = set(required_files)
                try:
                    src_exists = src_dir.is_dir()
                except OSError:
                    raise ServiceError("storage-failed", 503) from None
                if optional_digests and src_exists:
                    try:
                        for entry in src_dir.iterdir():
                            try:
                                if (
                                    entry.is_file()
                                    and not entry.name.startswith(".")
                                    and entry.name.split(".", 1)[0] in optional_digests
                                ):
                                    names_to_copy.add(entry.name)
                            except OSError:
                                continue
                    except FileNotFoundError:
                        pass
                    except OSError:
                        raise ServiceError("storage-failed", 503) from None
                if not names_to_copy:
                    return
                for name in sorted(required_files):
                    try:
                        req_exists = (src_dir / name).is_file()
                    except OSError:
                        raise ServiceError("storage-failed", 503) from None
                    if not req_exists:
                        raise ServiceError("artifact-unavailable", 503, {"artifact": name})
                try:
                    dst_dir.mkdir(parents=True, exist_ok=True)
                except OSError:
                    raise ServiceError("storage-failed", 503) from None
                for name in sorted(names_to_copy):
                    src_file = src_dir / name
                    try:
                        src_is_file = src_file.is_file()
                    except OSError:
                        raise ServiceError("storage-failed", 503) from None
                    if not src_is_file:
                        if name in required_files:
                            raise ServiceError("artifact-unavailable", 503, {"artifact": name})
                        continue
                    dst_file = dst_dir / name
                    try:
                        dst_exists = dst_file.exists()
                    except OSError:
                        raise ServiceError("storage-failed", 503) from None
                    if dst_exists:
                        continue
                    try:
                        os.link(src_file, dst_file)
                    except FileNotFoundError:
                        if name in required_files:
                            raise ServiceError("artifact-unavailable", 503, {"artifact": name}) from None
                        continue
                    except OSError:
                        try:
                            shutil.copy2(src_file, dst_file)
                        except FileNotFoundError:
                            if name in required_files:
                                raise ServiceError("artifact-unavailable", 503, {"artifact": name}) from None
                            continue
                        except OSError:
                            raise ServiceError("storage-failed", 503) from None
                    try:
                        copied_ok = dst_file.is_file()
                    except OSError:
                        raise ServiceError("storage-failed", 503) from None
                    if name in required_files and not copied_ok:
                        raise ServiceError("artifact-unavailable", 503, {"artifact": name})

            dest_lock: VolumeLock | None = None
            dest_dir_created = False
            if self.storage.lock_scope == "session":
                dest_lock, dest_dir_created = self._acquire_new_session_lock(dest_paths)
            else:
                dest_dir_created = dest_paths.session_dir is not None and not dest_paths.session_dir.exists()

            dest_journal_dir = dest_paths.journal_path.parent
            tmp_path = dest_journal_dir / f".fork-{new_ref()}.tmp"

            try:
                try:
                    dest_journal_dir.mkdir(parents=True, exist_ok=True)
                except OSError:
                    raise ServiceError("storage-failed", 503) from None
                if source_paths.response_artifacts_dir == source_paths.artifacts_dir:
                    _copy_artifacts(
                        source_paths.artifacts_dir,
                        dest_paths.artifacts_dir,
                        required_artifact_files | required_response_files,
                        optional_artifact_digests,
                    )
                else:
                    _copy_artifacts(
                        source_paths.artifacts_dir,
                        dest_paths.artifacts_dir,
                        required_artifact_files,
                        optional_artifact_digests,
                    )
                    _copy_artifacts(
                        source_paths.response_artifacts_dir,
                        dest_paths.response_artifacts_dir,
                        required_response_files,
                        set(),
                    )

                # Copy frozen skills snapshot if present (before releasing source_lock).
                try:
                    src_has_skills = source_paths.skills_path.is_file()
                except OSError:
                    raise ServiceError("storage-failed", 503) from None
                if src_has_skills:
                    try:
                        dest_paths.skills_path.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copy2(source_paths.skills_path, dest_paths.skills_path)
                    except OSError:
                        raise ServiceError("storage-failed", 503) from None

                # Source artifacts are copied; release source_lock before writing/opening dest.
                if source_lock is not None:
                    sl, source_lock = source_lock, None
                    try:
                        sl.close()
                    except Exception:
                        pass

                try:
                    with tmp_path.open("wb") as fh:
                        fh.write(jsonl_payload.encode("utf-8"))
                        fh.flush()
                        os.fsync(fh.fileno())
                    os.replace(tmp_path, dest_paths.journal_path)
                    _fsync_directory(str(dest_journal_dir))
                except OSError:
                    raise ServiceError("storage-failed", 503) from None

                # Hand off `dest_lock` directly into the opened Session inside the rollback boundary.
                async with self._update_lock:
                    self._ensure_open()
                    return self._attach_opened_session(
                        dest_paths,
                        dest_lock,
                        release_lock_on_error=False,
                    )
            except Exception:
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass
                self._atomic_cleanup_session_files(
                    dest_paths,
                    dest_lock,
                    remove_session_dir=dest_dir_created,
                    rollback=True,
                )
                raise
        finally:
            if source_lock is not None:
                try:
                    source_lock.close()
                except Exception:
                    pass

    forkSession = fork_session

    async def delete_session(self, session_id: str) -> None:
        """Delete a quiescent session's journal, artifacts, and index files; reject active sessions with 409 session-busy (P1-1)."""
        self._ensure_open()
        paths = self._paths_for(session_id)
        if session_id in self._deleting_sessions:
            raise ServiceError("session-busy", 409, {"sessionId": session_id})
        del_done: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._deleting_sessions[session_id] = del_done
        deleting_ident: _FileIdentity | None = None
        try:
            held_lock: VolumeLock | None = None
            opened = self._open_sessions.get(session_id)
            if opened is not None:
                if opened._closed:
                    raise ServiceError("session-busy", 409, {"sessionId": session_id})
                deleting_ident = self._identity_by_open_sid.get(session_id) or _file_identity(
                    paths.journal_path
                )
                if deleting_ident is not None:
                    self._deleting_by_identity.add(deleting_ident)

                def _check_idle_and_reserve() -> None:
                    if opened.is_busy():
                        raise ServiceError("session-busy", 409, {"sessionId": session_id})
                    # R2-P2-5: Atomically prevent concurrent submissions between busy check and close!
                    opened._closed = True

                await opened.run_with_commit_lock(_check_idle_and_reserve)
                self._suppress_unlock_on_close.add(session_id)
                try:
                    await opened.close()
                except Exception:
                    self._suppress_unlock_on_close.discard(session_id)
                    self._release_session_lock(session_id)
                    raise
                finally:
                    self._suppress_unlock_on_close.discard(session_id)
                held_lock = self._session_locks.pop(session_id, None)
            else:
                if not paths.journal_path.is_file():
                    raise ServiceError("session-not-found", 404, {"sessionId": session_id})
                ident = _file_identity(paths.journal_path)
                if ident is not None:
                    other_sid = self._open_by_identity.get(ident)
                    if other_sid is not None and other_sid != session_id:
                        raise ServiceError(
                            "session-already-open",
                            409,
                            {"constraint": "storage-owner", "sessionId": session_id},
                        )
                    if ident in self._deleting_by_identity:
                        raise ServiceError("session-busy", 409, {"sessionId": session_id})
                    deleting_ident = ident
                    self._deleting_by_identity.add(deleting_ident)
                if self.storage.lock_scope == "session":
                    held_lock = self._acquire_existing_session_lock(paths)
                try:
                    _validate_first_line_meta(_first_line_meta_info(paths.journal_path), session_id)
                    journal = Journal(
                        paths.journal_path,
                        session_id=session_id,
                        response_artifacts_dir=paths.response_artifacts_dir,
                        index_dir=paths.index_dir,
                        read_only=True,
                    )
                    try:
                        meta_sid = _meta_session_id(journal.records)
                        if SESSION_META_KEY in journal.records and meta_sid != session_id:
                            raise ServiceError("session-not-found", 404, {"sessionId": session_id})
                        check_session_schema_version(journal.records)
                        if not point_ready(journal.records):
                            raise ServiceError("session-busy", 409, {"sessionId": session_id})
                    finally:
                        journal.close()
                except Exception:
                    if held_lock is not None:
                        try:
                            held_lock.close()
                        except Exception:
                            pass
                    raise

            self._atomic_cleanup_session_files(
                paths,
                held_lock,
                remove_session_dir=True,
                rollback=False,
            )
        finally:
            if deleting_ident is not None:
                self._deleting_by_identity.discard(deleting_ident)
            self._deleting_sessions.pop(session_id, None)
            if not del_done.done():
                del_done.set_result(None)

    async def close(self) -> None:
        if self._close_task is not None:
            if not self._close_task.done():
                await asyncio.shield(self._close_task)
            return
        if self._closed:
            return
        self._closed = True

        async def _do_close() -> None:
            try:
                pending_deletes = list(self._deleting_sessions.values())
                if pending_deletes:
                    await asyncio.gather(*pending_deletes, return_exceptions=True)
                for sess in list(self._open_sessions.values()):
                    try:
                        await sess.close()
                    except Exception:
                        pass
                self._open_sessions.clear()
                self._open_by_identity.clear()
                self._identity_by_open_sid.clear()
                for sid in list(self._session_locks.keys()):
                    self._release_session_lock(sid)
                if self._owns_protocol and hasattr(self.protocol, "close"):
                    await self.protocol.close()
            finally:
                if self._lock is not None:
                    self._lock.close()

        task = asyncio.create_task(_do_close())
        self._close_task = task
        await asyncio.shield(task)


def create_agent_server(
    *,
    data_dir: str | Path,
    storage: StorageOptions | dict[str, Any] | None = None,
    profiles: list[ProfileDefinition] | tuple[ProfileDefinition, ...],
    providers: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    default_profile_id: str | None = None,
    registered_tools: list[ToolDefinition] | tuple[ToolDefinition, ...] = (),
    mcp_sources: list[McpToolSource] | tuple[McpToolSource, ...] = (),
    tool_groups: dict[str, Any] | None = None,
    workspace_instructions: str | None = None,
    resolve_credential: Callable[[str], Any] | None = None,
    protocol: Any = None,
    on_interaction: Callable[[dict[str, Any]], Any] | None = None,
    resolve_spawn_metadata: Callable[[dict[str, Any]], Any] | None = None,
) -> AgentServer:
    """Validate storage, Profiles, Providers, Tools, ToolGroups, and optional MCP sources, acquire ownership lock, and return AgentServer."""
    if not isinstance(data_dir, (str, os.PathLike)):
        raise ServiceError("invalid-server-config", 400, {"field": "dataDir"})
    try:
        raw_data_dir = os.fspath(data_dir)
    except TypeError:
        raise ServiceError("invalid-server-config", 400, {"field": "dataDir"}) from None
    if not isinstance(raw_data_dir, str) or not raw_data_dir.strip():
        raise ServiceError("invalid-server-config", 400, {"field": "dataDir"})
    resolved_storage = resolve_storage_options(storage)

    if resolve_spawn_metadata is not None and not callable(resolve_spawn_metadata):
        raise ServiceError("invalid-configuration", 400, {"field": "resolveSpawnMetadata"})

    # Convert startup connected MCP sources into startup core tools
    startup_mcp_tools: dict[str, ToolDefinition] = {}
    for source in mcp_sources:
        if not isinstance(source, McpToolSource) or source.connection is None:
            raise ServiceError("invalid-tool", 400, {"reason": "mcp-source-not-connected"})
        for mcp_tdef in convert_face(source.connection, source):
            if mcp_tdef.name in startup_mcp_tools:
                raise ServiceError(
                    "tool-name-conflict",
                    409,
                    {
                        "tool": mcp_tdef.name,
                        "existingGroup": DEFAULT_TOOL_GROUP,
                        "incomingGroup": DEFAULT_TOOL_GROUP,
                    },
                )
            startup_mcp_tools[mcp_tdef.name] = mcp_tdef

    initial_surface = build_surface_snapshot(
        generation=1,
        providers=providers,
        profiles=profiles,
        default_profile_id=default_profile_id,
        startup_mcp_tools=startup_mcp_tools,
        registered_tools=registered_tools,
        existing_tool_groups=None,
        tool_groups_patch=tool_groups,
        workspace_instructions=workspace_instructions,
        allow_group_deletion=False,
    )

    dir_path = Path(data_dir)
    volume_lock: VolumeLock | None = None
    if resolved_storage.lock_scope == "volume":
        volume_lock = VolumeLock(dir_path, lock_file=resolved_storage.lock_file)
    else:
        try:
            dir_path.mkdir(parents=True, exist_ok=True)
        except OSError:
            raise ServiceError("storage-failed", 503) from None

    try:
        sessions_root = sessions_root_of(dir_path, resolved_storage)
        detected_layout = detect_storage_layout_mismatch(sessions_root, resolved_storage)
        if detected_layout is not None:
            raise ServiceError(
                "storage-layout-mismatch",
                409,
                {
                    "constraint": "storage-layout",
                    "expectedLayout": resolved_storage.layout,
                    "detectedLayout": detected_layout,
                },
            )
        try:
            sessions_root.mkdir(parents=True, exist_ok=True)
        except OSError:
            raise ServiceError("storage-failed", 503) from None

        owns_proto = protocol is None
        eff_protocol = DefaultProtocol() if owns_proto else protocol
        eff_cred = resolve_credential if resolve_credential is not None else (lambda _ref: "dummy-credential")

        return AgentServer(
            data_dir=dir_path,
            storage=resolved_storage,
            lock=volume_lock,
            surface=initial_surface,
            mcp_sources=list(mcp_sources),
            resolve_credential=eff_cred,
            protocol=eff_protocol,
            owns_protocol=owns_proto,
            on_interaction=on_interaction,
            resolve_spawn_metadata=resolve_spawn_metadata,
        )
    except Exception:
        if volume_lock is not None:
            try:
                volume_lock.close()
            except Exception:
                pass
        raise
