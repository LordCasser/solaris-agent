"""In-process AgentServer: Profile/Provider/Tool assembly, VolumeLock ownership, and Session lifecycle."""

import json
import os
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
from ..records import binding as binding_rec, timeline
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    conversation_change,
    parse_compaction_key,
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
from ..storage.journal import Journal, _decode as _decode_journal_line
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
        resolve_spawn_metadata: Callable[[dict[str, Any]], Any] | None = None,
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
        self._resolve_spawn_metadata = resolve_spawn_metadata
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
        initial_tasks: list[dict[str, Any]] | None = None,
    ) -> Session:
        """Create a new durable Session initialized with root ``main`` Conversation and start safePoint."""
        self._ensure_open()
        profile = self.profiles.get(profile_id)
        if profile is None:
            raise ServiceError("unknown-profile", 404, {"profileId": profile_id})
        if profile.task_board is None and initial_tasks is not None:
            if not isinstance(initial_tasks, (list, tuple)) or len(initial_tasks) > 0:
                raise ServiceError(
                    "invalid-input",
                    400,
                    {"field": "initialTasks", "reason": "task-board-disabled"},
                )
        sid = session_id or new_ref()
        path = self._session_path(sid)
        if sid in self._open_sessions or path.exists():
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

        journal = Journal(path)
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
            # P2-4: Single atomic initial batch including root conversation, binding, optional TaskBoard, and initial timeline branch!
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
            resolve_spawn_metadata=self._resolve_spawn_metadata,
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
            resolve_spawn_metadata=self._resolve_spawn_metadata,
            on_close=lambda closed_id: self._open_sessions.pop(closed_id, None),
        )
        self._open_sessions[session_id] = session
        return session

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

        source_path = self._session_path(source_session_id)
        if eff_point_id is not None and (not isinstance(eff_point_id, str) or not eff_point_id.strip()):
            raise ServiceError("invalid-input", 400, {"field": "pointId"})
        clean_metadata = validate_conversation_metadata(eff_meta_raw)

        dest_sid = eff_new_sid if eff_new_sid is not None else new_ref()
        dest_path = self._session_path(dest_sid)

        opened_source = self._open_sessions.get(source_session_id)
        if opened_source is None and not source_path.is_file():
            raise ServiceError("session-not-found", 404, {"sessionId": source_session_id})
        if dest_sid in self._open_sessions or dest_path.exists():
            raise ServiceError("session-already-exists", 409, {"sessionId": dest_sid})

        def _extract_cut(
            src_journal: Journal,
            live_session: Session | None,
        ) -> tuple[
            list[dict[str, Any]],
            set[str],
            set[int],
            set[str],
            set[str],
            dict[str, int] | None,
            dict[str, Any] | None,
        ]:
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

            raw_rows: list[dict[str, Any]] = []
            with source_path.open("r", encoding="utf-8") as fh:
                for line_no, raw_line in enumerate(fh, start=1):
                    if line_no > read_until_seq:
                        break
                    stripped = raw_line.strip()
                    if not stripped:
                        continue
                    raw_rows.append(_decode_journal_line(stripped, line_no))
            if len(raw_rows) < read_until_seq:
                raise ServiceError("corrupt-session", 503)

            return (
                raw_rows,
                visible_node_ids,
                visible_node_seqs,
                visible_turn_ids,
                visible_response_refs,
                live_limit_overrides,
                effective_binding_rec,
            )

        if opened_source is not None:
            (
                raw_rows,
                visible_node_ids,
                visible_node_seqs,
                visible_turn_ids,
                visible_response_refs,
                live_limit_overrides,
                effective_binding_rec,
            ) = await opened_source.run_with_commit_lock(lambda: _extract_cut(opened_source.journal, opened_source))
        else:
            temp_journal = Journal(source_path)
            try:
                (
                    raw_rows,
                    visible_node_ids,
                    visible_node_seqs,
                    visible_turn_ids,
                    visible_response_refs,
                    live_limit_overrides,
                    effective_binding_rec,
                ) = _extract_cut(temp_journal, None)
            finally:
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

        jsonl_payload = "".join(
            json.dumps(
                {"version": 1, "seq": idx_pos + 1, "changes": chs},
                ensure_ascii=False,
                separators=(",", ":"),
            ) + "\n"
            for idx_pos, chs in enumerate(rewritten_batches)
        )

        referenced_digests = set(re.findall(r"[0-9a-f]{64}", jsonl_payload))
        src_artifacts = source_path.with_name(source_path.stem + ".artifacts")
        dest_artifacts = dest_path.with_name(dest_path.stem + ".artifacts")
        tmp_path = self.sessions_dir / f".fork-{new_ref()}.tmp"

        try:
            if src_artifacts.is_dir() and referenced_digests:
                matched_files = [
                    entry
                    for entry in src_artifacts.iterdir()
                    if entry.is_file() and entry.name.split(".", 1)[0] in referenced_digests
                ]
                if matched_files:
                    dest_artifacts.mkdir(parents=True, exist_ok=True)
                    for entry in matched_files:
                        target_file = dest_artifacts / entry.name
                        try:
                            os.link(entry, target_file)
                        except OSError:
                            shutil.copy2(entry, target_file)

            with tmp_path.open("w", encoding="utf-8") as fh:
                fh.write(jsonl_payload)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, dest_path)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            if dest_artifacts.exists():
                shutil.rmtree(dest_artifacts, ignore_errors=True)
            dest_path.unlink(missing_ok=True)
            raise

        return await self.open_session(dest_sid)

    forkSession = fork_session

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
    resolve_spawn_metadata: Callable[[dict[str, Any]], Any] | None = None,
) -> AgentServer:
    """Validate Profiles, Providers, Tools, and optional MCP sources, acquire VolumeLock, and return AgentServer."""
    if not isinstance(profiles, (list, tuple)) or not profiles:
        raise ServiceError("invalid-profile", 400, {"reason": "profiles-required"})
    if not isinstance(providers, (list, tuple)) or not providers:
        raise ServiceError("invalid-provider", 400, {"reason": "providers-required"})
    if resolve_spawn_metadata is not None and not callable(resolve_spawn_metadata):
        raise ServiceError("invalid-configuration", 400, {"field": "resolveSpawnMetadata"})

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
        resolve_spawn_metadata=resolve_spawn_metadata,
    )
