"""In-process AgentServer: Profile/Provider/Tool assembly, VolumeLock ownership, and Session lifecycle."""

import re
import shutil
from pathlib import Path
from typing import Any, Callable

from ..core.model.selection import lookup_catalog_model
from ..definitions.mcp_tool import McpToolSource, convert_face
from ..definitions.profile import ProfileDefinition
from ..definitions.provider import validate_provider
from ..definitions.tool import ToolDefinition
from ..errors import ServiceError
from ..llm.default_protocol import DefaultProtocol
from ..records import binding as binding_rec
from ..records.conversation import (
    SESSION_META_KEY,
    conversation_change,
    session_meta_change,
    validate_conversation_metadata,
)
from ..session.session import Session
from ..session.timeline_commit import commit_with_timeline
from ..storage.journal import Journal
from ..storage.lock import VolumeLock
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now
from .implementation import compute_session_implementation_hash

_SESSION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


class AgentServer:
    """In-process Solaris Agent host holding exclusive VolumeLock and Session registry."""

    def __init__(
        self,
        *,
        data_dir: Path,
        lock: VolumeLock,
        profiles: dict[str, ProfileDefinition],
        providers: dict[str, dict[str, Any]],
        registered_tools: dict[str, ToolDefinition],
        mcp_sources: list[McpToolSource],
        resolve_credential: Callable[[str], Any],
        protocol: Any,
        owns_protocol: bool,
        on_interaction: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        self.data_dir = data_dir
        self.sessions_dir = data_dir / "sessions"
        self.sessions_dir.mkdir(parents=True, exist_ok=True)
        self._lock = lock
        self.profiles = profiles
        self.providers = providers
        self.registered_tools = registered_tools
        self._mcp_sources = mcp_sources
        self._resolve_credential = resolve_credential
        self.protocol = protocol
        self._owns_protocol = owns_protocol
        self._on_interaction = on_interaction
        self._open_sessions: dict[str, Session] = {}
        self._closed = False

    def _ensure_open(self) -> None:
        if self._closed:
            raise ServiceError("server-closed", 503)

    def _session_path(self, session_id: str) -> Path:
        if not isinstance(session_id, str) or _SESSION_ID_RE.fullmatch(session_id) is None:
            raise ServiceError("invalid-session-id", 400, {"sessionId": session_id})
        return self.sessions_dir / f"{session_id}.jsonl"

    def _compute_hash(self, root_profile_id: str, extra_profile_ids: list[str]) -> str:
        return compute_session_implementation_hash(
            root_profile_id=root_profile_id,
            profiles=self.profiles,
            providers=self.providers,
            registered_tools=self.registered_tools,
            extra_profile_ids=extra_profile_ids,
        )

    def list_sessions(self) -> list[str]:
        self._ensure_open()
        if not self.sessions_dir.is_dir():
            return []
        return sorted(p.stem for p in self.sessions_dir.glob("*.jsonl"))

    async def create_session(
        self,
        *,
        profile_id: str,
        session_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Session:
        """Create a new durable Session initialized with root ``main`` Conversation and start safePoint."""
        self._ensure_open()
        profile = self.profiles.get(profile_id)
        if profile is None:
            raise ServiceError("unknown-profile", 404, {"profileId": profile_id})
        sid = session_id or new_ref()
        path = self._session_path(sid)
        if sid in self._open_sessions or path.exists():
            raise ServiceError("session-already-exists", 409, {"sessionId": sid})
        validated_metadata = validate_conversation_metadata(metadata)

        journal = Journal(path)
        stamp = now()
        impl_hash = self._compute_hash(profile_id, [profile_id])
        meta_rec: dict[str, Any] = {
            "sessionId": sid,
            "rootProfileId": profile_id,
            "foregroundConversationId": "main",
            "createdAt": stamp,
            "updatedAt": stamp,
        }
        if validated_metadata is not None:
            meta_rec["metadata"] = clone(validated_metadata)

        active_binding: dict[str, Any] = {
            "model": profile.models["default"],
            "tools": list(profile.tools),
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
            "profileKey": profile_id,
            "retention": profile.retention,
            "lifecycle": "idle",
            "activeBranchId": initial_branch_id,
            "birthTools": list(profile.tools),
            "discoveredTools": [],
            "activeBinding": active_binding,
            "stagedBackfills": [],
            "messageCount": 0,
            "createdAt": stamp,
            "updatedAt": stamp,
        }
        if validated_metadata is not None:
            root_conv["metadata"] = clone(validated_metadata)

        try:
            # P2-4: Single atomic initial batch including root conversation, binding, and initial timeline branch!
            commit_with_timeline(
                journal,
                [
                    session_meta_change(meta_rec),
                    {"id": binding_rec.BINDING_KEY, "value": binding_rec.record(impl_hash, stamp)},
                    conversation_change(root_conv),
                ],
                kind="conversation-start",
                emit_safe_point=True,
                initial_branch_id=initial_branch_id,
            )
        except Exception:
            journal.close()
            raise

        session = Session(
            session_id=sid,
            journal=journal,
            profiles=self.profiles,
            providers=self.providers,
            registered_tools=self.registered_tools,
            resolve_credential=self._resolve_credential,
            protocol=self.protocol,
            compute_impl_hash=self._compute_hash,
            on_interaction=self._on_interaction,
            on_close=lambda closed_id: self._open_sessions.pop(closed_id, None),
        )
        self._open_sessions[sid] = session
        return session

    async def open_session(self, session_id: str) -> Session:
        """Open an existing session from disk (cold replay via Journal)."""
        self._ensure_open()
        if session_id in self._open_sessions:
            return self._open_sessions[session_id]
        path = self._session_path(session_id)
        if not path.is_file():
            raise ServiceError("session-not-found", 404, {"sessionId": session_id})
        journal = Journal(path)
        if SESSION_META_KEY not in journal.records:
            journal.close()
            raise ServiceError("corrupt-session", 503)
        session = Session(
            session_id=session_id,
            journal=journal,
            profiles=self.profiles,
            providers=self.providers,
            registered_tools=self.registered_tools,
            resolve_credential=self._resolve_credential,
            protocol=self.protocol,
            compute_impl_hash=self._compute_hash,
            on_interaction=self._on_interaction,
            on_close=lambda closed_id: self._open_sessions.pop(closed_id, None),
        )
        self._open_sessions[session_id] = session
        return session

    async def delete_session(self, session_id: str) -> None:
        """Delete a quiescent session's journal, artifacts, and index files; reject active sessions with 409 session-busy (P1-1)."""
        self._ensure_open()
        path = self._session_path(session_id)
        opened = self._open_sessions.get(session_id)
        if opened is not None:
            def _check_idle_and_reserve() -> None:
                if opened.is_busy():
                    raise ServiceError("session-busy", 409, {"sessionId": session_id})
                # R2-P2-5: Atomically prevent concurrent submissions between busy check and close!
                opened._closed = True

            await opened.run_with_commit_lock(_check_idle_and_reserve)
            await opened.close()
        else:
            if not path.exists():
                raise ServiceError("session-not-found", 404, {"sessionId": session_id})
            journal = Journal(path)
            try:
                from ..session.timeline_commit import point_ready

                if not point_ready(journal.records):
                    raise ServiceError("session-busy", 409, {"sessionId": session_id})
            finally:
                journal.close()
        if not path.exists():
            raise ServiceError("session-not-found", 404, {"sessionId": session_id})
        path.unlink(missing_ok=True)
        artifacts = path.with_name(path.stem + ".artifacts")
        if artifacts.exists():
            shutil.rmtree(artifacts, ignore_errors=True)
        index_dir = path.with_name(path.stem + ".index")
        if index_dir.exists():
            shutil.rmtree(index_dir, ignore_errors=True)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for sess in list(self._open_sessions.values()):
            await sess.close()
        self._open_sessions.clear()
        if self._owns_protocol and hasattr(self.protocol, "close"):
            await self.protocol.close()
        self._lock.close()


def create_agent_server(
    *,
    data_dir: str | Path,
    profiles: list[ProfileDefinition] | tuple[ProfileDefinition, ...],
    providers: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    registered_tools: list[ToolDefinition] | tuple[ToolDefinition, ...] = (),
    mcp_sources: list[McpToolSource] | tuple[McpToolSource, ...] = (),
    resolve_credential: Callable[[str], Any] | None = None,
    protocol: Any = None,
    on_interaction: Callable[[dict[str, Any]], Any] | None = None,
) -> AgentServer:
    """Validate Profiles, Providers, Tools, and optional MCP sources, acquire VolumeLock, and return AgentServer."""
    if not isinstance(profiles, (list, tuple)) or not profiles:
        raise ServiceError("invalid-profile", 400, {"reason": "profiles-required"})
    if not isinstance(providers, (list, tuple)) or not providers:
        raise ServiceError("invalid-provider", 400, {"reason": "providers-required"})

    # Validate providers
    provider_map: dict[str, dict[str, Any]] = {}
    for raw_prov in providers:
        prov = validate_provider(raw_prov)
        pid = prov["id"]
        if pid in provider_map:
            raise ServiceError("invalid-provider", 400, {"duplicate": pid})
        provider_map[pid] = prov

    # Validate & index domain tools + connected MCP sources
    tool_map: dict[str, ToolDefinition] = {}
    for tdef in registered_tools:
        if not isinstance(tdef, ToolDefinition):
            raise ServiceError("invalid-tool", 400)
        if tdef.name in tool_map:
            raise ServiceError("invalid-tool", 400, {"duplicate": tdef.name})
        tool_map[tdef.name] = tdef

    for source in mcp_sources:
        if not isinstance(source, McpToolSource) or source.connection is None:
            raise ServiceError("invalid-tool", 400, {"reason": "mcp-source-not-connected"})
        for mcp_tdef in convert_face(source.connection, source):
            if mcp_tdef.name in tool_map:
                raise ServiceError("invalid-tool", 400, {"duplicate": mcp_tdef.name})
            tool_map[mcp_tdef.name] = mcp_tdef

    # Validate profiles & cross-references (models, tools, allowedProfiles)
    profile_map: dict[str, ProfileDefinition] = {}
    for prof in profiles:
        if not isinstance(prof, ProfileDefinition):
            raise ServiceError("invalid-profile", 400)
        if prof.id in profile_map:
            raise ServiceError("invalid-profile", 400, {"duplicate": prof.id})
        profile_map[prof.id] = prof

    for prof in profile_map.values():
        # Validate default + allowed + compaction models exist in provider catalog
        check_models = [prof.models["default"], *(prof.models.get("allowed") or ())]
        comp_model = ((prof.context or {}).get("compaction") or {}).get("model")
        if comp_model:
            check_models.append(comp_model)
        for mkey in check_models:
            _, entry = lookup_catalog_model(provider_map, mkey)
            max_out = prof.models.get("maxOutputTokens")
            if max_out is not None and max_out > entry["maxOutputTokens"]:
                raise ServiceError("invalid-profile", 400, {"field": "models.maxOutputTokens"})
        # Validate defaultEffort against default model's reasoningEfforts
        def_effort = prof.models.get("defaultEffort")
        if def_effort is not None:
            _, def_entry = lookup_catalog_model(provider_map, prof.models["default"])
            supported = def_entry.get("reasoningEfforts")
            if not supported or def_effort not in supported:
                raise ServiceError("effort-not-allowed", 400, {"effort": def_effort})
        # Validate every declared tool is registered
        for tname in prof.tools:
            if tname not in tool_map:
                raise ServiceError("unknown-tool", 400, {"profile": prof.id, "tool": tname})
        # Validate delegation allowedProfiles exist
        if isinstance(prof.delegation, dict):
            for target_pid in prof.delegation.get("allowedProfiles") or ():
                if target_pid not in profile_map:
                    raise ServiceError("unknown-profile", 400, {"profile": prof.id, "target": target_pid})

    dir_path = Path(data_dir)
    dir_path.mkdir(parents=True, exist_ok=True)
    lock = VolumeLock(dir_path)

    owns_proto = protocol is None
    eff_protocol = DefaultProtocol() if owns_proto else protocol
    eff_cred = resolve_credential if resolve_credential is not None else (lambda _ref: "dummy-credential")

    return AgentServer(
        data_dir=dir_path,
        lock=lock,
        profiles=profile_map,
        providers=provider_map,
        registered_tools=tool_map,
        mcp_sources=list(mcp_sources),
        resolve_credential=eff_cred,
        protocol=eff_protocol,
        owns_protocol=owns_proto,
        on_interaction=on_interaction,
    )
