"""Timeline commits, quiescent safe-point pagination, CAS/idempotent rewind, and session rebind."""

import re
from typing import Any

from ..errors import ServiceError
from ..observation.watch import emit_commit_watch_events
from ..records import binding as binding_rec, timeline
from ..records.closure import point_ready
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    SESSION_OVERRIDES_KEY,
    SUBTREE_CLOSE_PREFIX,
    SUBTREE_REPARENT_PREFIX,
    compaction_change,
    compaction_key,
    conversation_change,
    load_compaction_view,
    load_session_overrides,
    parse_compaction_key,
    parse_message_key,
    parse_turn_key,
)
from ..records.delegation import DELEGATION_PREFIX
from ..records.task_board import parse_task_board_key
from ..runtime.context.units import trim_compaction_view_to_messages
from ..surface.binding_fallback import (
    DEFAULT_BINDING_FALLBACK,
    materialize_resolved_binding,
    project_model_defaults,
    raise_for_binding_fallback_failure,
    resolve_binding_with_fallback,
)
from ..surface.implementation import (
    check_active_branch_referential_integrity,
    extract_active_branch_seeds,
)
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now

__all__ = [
    "commit_with_timeline",
    "list_safe_points",
    "point_ready",
    "rebind_session",
    "rewind_session",
    "rewind_to_safe_point",
]


def commit_with_timeline(
    journal: Any,
    changes: list[dict[str, Any]],
    *,
    kind: str = "conversation-turn",
    emit_safe_point: bool = True,
    initial_branch_id: str | None = None,
) -> int:
    """Append changes alongside timeline node, branch advance, current marker, and optional safePoint.

    Uses zero-copy overlay checks (never cloning ``journal.records``) so commits stay O(len(changes)).
    """
    idx = timeline.checked_timeline(journal.records)
    next_seq = journal.seq + 1
    node_id = new_ref()
    current = idx.get("current")

    extra: list[dict[str, Any]] = []
    if current is None:
        node = timeline.new_node(node_id, None, next_seq)
        branch_id = initial_branch_id or new_ref()
        branch = timeline.new_branch(branch_id, node_id, node_id, next_seq)
        cur_rec = timeline.new_current(branch_id, node_id)
        extra.extend([
            {"id": timeline.NODE_PREFIX + node_id, "value": node},
            {"id": timeline.BRANCH_PREFIX + branch_id, "value": branch},
            {"id": timeline.CURRENT_KEY, "value": cur_rec},
        ])
    else:
        parent_node = idx["nodes"][current["head"]]
        node = timeline.new_node(node_id, parent_node, next_seq)
        branch = timeline.with_head(idx["branches"][current["branchId"]], node_id)
        cur_rec = timeline.new_current(current["branchId"], node_id)
        extra.extend([
            {"id": timeline.NODE_PREFIX + node_id, "value": node},
            {"id": timeline.BRANCH_PREFIX + current["branchId"], "value": branch},
            {"id": timeline.CURRENT_KEY, "value": cur_rec},
        ])

    if emit_safe_point and point_ready(journal.records, journal=journal, pending_changes=changes):
        point_id = new_ref()
        pt = timeline.new_point(point_id, node_id, kind)
        extra.append({"id": timeline.POINT_PREFIX + point_id, "value": pt})

    return journal.append([*changes, *extra])


def list_safe_points(
    records: dict[str, Any],
    *,
    branch_id: str | None = None,
    limit: int | None = None,
    cursor: int = 0,
) -> dict[str, Any]:
    """Return paginated quiescent safe points on the visible branch."""
    if type(cursor) is not int or cursor < 0:
        raise ServiceError("invalid-cursor", 400)
    if limit is not None and (type(limit) is not int or limit < 1):
        raise ServiceError("invalid-cursor", 400)

    idx = timeline.checked_timeline(records)
    vis = timeline.visible(idx, branch_id=branch_id)
    if vis is None:
        raise ServiceError("branch-not-found", 404, {"branchId": branch_id})
    node_order = {nid: pos for pos, nid in enumerate(vis["nodes"])}

    items: list[dict[str, Any]] = []
    for pt in idx["points"].values():
        nid = pt["nodeId"]
        if nid not in node_order:
            continue
        node = idx["nodes"][nid]
        items.append({
            "pointId": pt["pointId"],
            "nodeId": nid,
            "kind": pt["kind"],
            "seq": node["seq"],
            "depth": node["depth"],
        })
    items.sort(key=lambda p: (p["seq"], p["pointId"]))
    sliced = items[cursor:]
    next_cursor: int | None = None
    if limit is not None and len(sliced) > limit:
        sliced = sliced[:limit]
        next_cursor = cursor + limit
    elif limit is not None:
        sliced = sliced[:limit]

    return {
        "items": sliced,
        "branch": vis["branchId"],
        "head": vis["head"],
        "untilCommit": vis["untilSeq"] or 0,
        "nextCursor": next_cursor,
    }


_OPERATION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")


def _norm_expected_head(expected_head: Any) -> dict[str, Any] | None:
    if expected_head is None:
        return None
    if isinstance(expected_head, dict):
        return {
            "branchId": expected_head.get("branchId"),
            "head": expected_head.get("head"),
        }
    return {"invalid": expected_head}


def _is_branch_scoped_key(key: str) -> bool:
    """Return True for keys whose state belongs to the active timeline branch."""
    return (
        key == SESSION_META_KEY
        or key == SESSION_OVERRIDES_KEY
        or key.startswith(CONVERSATION_PREFIX)
        or key.startswith(SUBTREE_CLOSE_PREFIX)
        or key.startswith(SUBTREE_REPARENT_PREFIX)
        or key.startswith(DELEGATION_PREFIX)
        or key.startswith("call:")
        or key.startswith("interaction:")
        or parse_message_key(key) is not None
        or parse_turn_key(key) is not None
        or parse_compaction_key(key) is not None
        or parse_task_board_key(key) is not None
        or ":inbox:" in key
        or ":pending-directive:" in key
    )


def rewind_to_safe_point(
    *,
    journal: Any,
    point_id: str,
    expected_head: dict[str, str] | None = None,
    operation_id: str | None = None,
    validate_target_snapshot: Any = None,
    reconcile_binding: Any = None,
    materialize_binding: Any = None,
) -> dict[str, Any]:
    """Fork a new writable branch at ``point_id`` with expectedHead CAS, operationId idempotency, and CompactionView inheritance."""
    norm_eh = _norm_expected_head(expected_head)
    if operation_id is not None:
        if not isinstance(operation_id, str) or _OPERATION_ID_RE.fullmatch(operation_id) is None:
            raise ServiceError("invalid-request-id", 400)
        op_rec = journal.records.get(f"rewind-op:{operation_id}")
        if isinstance(op_rec, dict):
            stored_eh = op_rec.get("expectedHead")
            if op_rec.get("pointId") != point_id or stored_eh != norm_eh:
                raise ServiceError("request-id-conflict", 409, {"operationId": operation_id})
            return {
                "branchId": op_rec["branchId"],
                "head": op_rec["head"],
                "pointId": point_id,
                "replayed": True,
            }

    idx = timeline.checked_timeline(journal.records)
    current = idx.get("current")
    if current is None:
        raise ServiceError("corrupt-session", 503)

    if expected_head is not None:
        if (
            not isinstance(expected_head, dict)
            or expected_head.get("branchId") != current["branchId"]
            or expected_head.get("head") != current["head"]
        ):
            raise ServiceError("stale-branch", 409, {"current": current})

    pt = idx["points"].get(point_id)
    if pt is None:
        raise ServiceError("rewind-point-not-found", 404, {"pointId": point_id})
    target_node_id = pt["nodeId"]
    target_node = idx["nodes"].get(target_node_id)
    if target_node is None:
        raise ServiceError("rewind-point-not-found", 404, {"pointId": point_id})

    path_nodes = timeline.chain(idx, target_node_id)
    path_seqs = {idx["nodes"][nid]["seq"] for nid in path_nodes}
    snap = journal.snapshot(seqs=path_seqs, until_seq=target_node["seq"])

    if validate_target_snapshot is not None:
        validate_target_snapshot(snap)

    next_seq = journal.seq + 1
    new_branch_id = new_ref()
    fork_node_id = new_ref()
    fork_node = timeline.new_node(fork_node_id, target_node, next_seq, kind="rewind")
    frozen_old = timeline.freeze(idx["branches"][current["branchId"]])
    new_branch = timeline.new_branch(new_branch_id, fork_node_id, target_node_id, next_seq)
    new_cur = timeline.new_current(new_branch_id, fork_node_id)

    changes: list[dict[str, Any]] = [
        {"id": timeline.NODE_PREFIX + fork_node_id, "value": fork_node},
        {"id": timeline.BRANCH_PREFIX + current["branchId"], "value": frozen_old},
        {"id": timeline.BRANCH_PREFIX + new_branch_id, "value": new_branch},
        {"id": timeline.CURRENT_KEY, "value": new_cur},
    ]

    handled_keys: set[str] = set()

    snap_meta = snap.get(SESSION_META_KEY)
    if isinstance(snap_meta, dict):
        restored_meta = clone(snap_meta)
        live_meta = journal.records.get(SESSION_META_KEY)
        if isinstance(live_meta, dict):
            if isinstance(live_meta.get("metadata"), dict) and live_meta["metadata"]:
                restored_meta["metadata"] = clone(live_meta["metadata"])
            else:
                restored_meta.pop("metadata", None)
            if isinstance(live_meta.get("updatedAt"), str) and live_meta["updatedAt"]:
                restored_meta["updatedAt"] = live_meta["updatedAt"]
            if isinstance(live_meta.get("limitOverrides"), dict):
                restored_meta["limitOverrides"] = clone(live_meta["limitOverrides"])
            else:
                restored_meta.pop("limitOverrides", None)
            if "rootConversationId" not in restored_meta and isinstance(live_meta.get("rootConversationId"), str) and live_meta["rootConversationId"]:
                restored_meta["rootConversationId"] = live_meta["rootConversationId"]
        # Always write session:meta inside the forkNode batch so branch-scoped reads and head forks
        # on the new branch observe preserved live session globals + restored foregroundConversationId.
        changes.append({"id": SESSION_META_KEY, "value": restored_meta})
        handled_keys.add(SESSION_META_KEY)

    binding_watch_changes: list[dict[str, Any]] = []
    binding_watch_prev: dict[str, Any] = {}
    binding_fallback_reasons: dict[str, str] = {}
    rewind_stamp = now()

    for key, val in snap.items():
        if key.startswith(CONVERSATION_PREFIX) and isinstance(val, dict):
            cid = val["conversationId"]
            upd = clone(val)
            upd["activeBranchId"] = new_branch_id
            if upd.get("lifecycle") != "closed" and materialize_binding is not None:
                mat_b, mat_changed, fb_reason = materialize_binding(
                    cid,
                    upd["profileKey"],
                    upd.get("activeBinding") or {},
                )
                if mat_changed:
                    upd["activeBinding"] = mat_b
                    upd["updatedAt"] = rewind_stamp
                    ch_obj = conversation_change(upd)
                    binding_watch_changes.append(ch_obj)
                    binding_watch_prev[key] = val
                    if isinstance(fb_reason, str) and fb_reason:
                        binding_fallback_reasons[cid] = fb_reason
            changes.append(conversation_change(upd))
            handled_keys.add(key)

            ckey = compaction_key(cid)
            snap_comp = load_compaction_view(snap, cid)
            max_idx = upd["messageCount"] - 1
            trimmed = trim_compaction_view_to_messages(snap_comp, max_idx)
            if trimmed is not None:
                if journal.records.get(ckey) != trimmed:
                    changes.append(compaction_change(cid, trimmed))
            elif journal.records.get(ckey) is not None:
                changes.append({"id": ckey, "value": None})
            handled_keys.add(ckey)

    for key, val in snap.items():
        if key in handled_keys or not _is_branch_scoped_key(key):
            continue
        handled_keys.add(key)
        if journal.records.get(key) != val:
            changes.append({"id": key, "value": clone(val)})

    sec = getattr(journal, "secondary_meta", None)
    for key in list(journal.records):
        if key in handled_keys or not _is_branch_scoped_key(key):
            continue
        if key not in snap:
            if sec is not None:
                lseq = sec.latest_seq.get(key)
                if lseq is not None and not sec.is_non_null_at(key, lseq):
                    continue
            elif journal.records.get(key) is None:
                continue
            handled_keys.add(key)
            changes.append({"id": key, "value": None})

    if reconcile_binding is not None:
        binding_change = reconcile_binding(snap)
        if binding_change is not None:
            changes.append(binding_change)

    if operation_id is not None:
        changes.append({
            "id": f"rewind-op:{operation_id}",
            "value": {
                "operationId": operation_id,
                "pointId": point_id,
                "expectedHead": norm_eh,
                "branchId": new_branch_id,
                "head": fork_node_id,
                "createdAt": now(),
            },
        })

    journal.request_forced_publication()
    commit_seq = journal.append(changes)
    out: dict[str, Any] = {
        "branchId": new_branch_id,
        "head": fork_node_id,
        "pointId": point_id,
    }
    if binding_watch_changes:
        out["_bindingWatch"] = {
            "seq": commit_seq,
            "changes": binding_watch_changes,
            "prev_map": binding_watch_prev,
            "fallback_reasons": binding_fallback_reasons,
        }
    return out


async def rebind_session(
    session: Any,
    *,
    expected_commit_seq: int | None = None,
    expected_hash: str | None = None,
) -> dict[str, Any]:
    """Rebind session implementation fingerprint with optional CAS checks, binding_fallback materialization, and strict referential checks."""
    session._ensure_open()

    def _commit() -> dict[str, Any]:
        if session.is_busy():
            raise ServiceError("session-busy", 409)
        if expected_commit_seq is not None and session._journal.seq != expected_commit_seq:
            raise ServiceError(
                "stale-branch",
                409,
                {"expectedCommitSeq": expected_commit_seq, "actual": session._journal.seq},
            )
        surf = session._surface
        policy = getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK)
        ref_check = check_active_branch_referential_integrity(
            session._journal.records,
            surf,
            binding_fallback=policy,
            session_id=session.session_id,
            phase="rebind",
        )
        missing = ref_check.get("missingProfiles")
        if missing:
            raise ServiceError("profile-not-found", 404, {"profileId": missing[0]})
        invalid_models = ref_check.get("invalidModels")
        if invalid_models:
            raise ServiceError("invalid-model", 400, {"model": invalid_models[0]})
        invalid_efforts = ref_check.get("invalidEfforts")
        if invalid_efforts:
            first_eff = invalid_efforts[0]
            raise ServiceError(
                "effort-not-allowed",
                400,
                {
                    "effort": first_eff.get("effort"),
                    "model": first_eff.get("model"),
                    "supportedEfforts": list(first_eff.get("supportedEfforts") or ()),
                },
            )
        missing_inst = ref_check.get("missingInstructionPresets")
        if missing_inst:
            raise ServiceError("invalid-instruction-preset", 400, {"preset": missing_inst[0]})
        missing_settle = ref_check.get("missingSettlePresets")
        if missing_settle:
            raise ServiceError("invalid-settle-preset", 400, {"preset": missing_settle[0]})

        root_pid, seed_profiles, active_models = extract_active_branch_seeds(
            session._journal.records,
            surface=surf,
            binding_fallback=policy,
            session_id=session.session_id,
            phase="rebind",
        )
        available_hash = session._compute_impl_hash(root_pid, seed_profiles, active_models)
        if expected_hash is not None and available_hash != expected_hash:
            raise ServiceError(
                "implementation-mismatch",
                409,
                {"expectedHash": expected_hash, "availableHash": available_hash},
            )

        stamp = now()
        changes: list[dict[str, Any]] = []
        fallback_reasons: dict[str, str] = {}
        defaults_cache = project_model_defaults(surf) if callable(policy) else None
        for key in sorted(session._journal.iter_keys_with_prefix(CONVERSATION_PREFIX)):
            val = session._journal.records.get(key)
            if not isinstance(val, dict) or val.get("lifecycle") == "closed":
                continue
            cid = val["conversationId"]
            pid = val["profileKey"]
            res = resolve_binding_with_fallback(
                surface=surf,
                policy=policy,
                phase="rebind",
                session_id=session.session_id,
                conversation_id=cid,
                profile_id=pid,
                current_binding=val.get("activeBinding") or {},
                live_defaults_cache=defaults_cache,
            )
            if not res["ok"]:
                raise_for_binding_fallback_failure(
                    res,
                    phase="rebind",
                    session_id=session.session_id,
                    conversation_id=cid,
                    profile_id=pid,
                )
            next_b, changed, fb_reason = materialize_resolved_binding(
                val.get("activeBinding") or {},
                res,
            )
            if changed:
                upd = clone(val)
                upd["activeBinding"] = next_b
                upd["updatedAt"] = stamp
                changes.append(conversation_change(upd))
                if isinstance(fb_reason, str) and fb_reason:
                    fallback_reasons[cid] = fb_reason

        rec = binding_rec.record(available_hash, stamp)
        changes.append({"id": binding_rec.BINDING_KEY, "value": rec})
        session.commit_changes(
            changes,
            fallback_reasons=fallback_reasons or None,
        )
        session._cold_open_drifted = False
        return session.implementation_info()

    return await session.run_with_commit_lock(_commit)


async def rewind_session(
    session: Any,
    *,
    point_id: str,
    expected_head: dict[str, str] | None = None,
    operation_id: str | None = None,
) -> dict[str, Any]:
    """Rewind session timeline to a quiescent safe point with CAS, binding_fallback materialization, and BINDING_KEY reconciliation."""
    session.ensure_compatible()

    def _validate_target(snap: dict[str, Any]) -> None:
        surf = session._surface
        policy = getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK)
        ref_check = check_active_branch_referential_integrity(
            snap,
            surf,
            binding_fallback=policy,
            session_id=session.session_id,
            phase="rewind",
        )
        if not ref_check["ok"]:
            details = {k: v for k, v in ref_check.items() if k != "ok" and v}
            raise ServiceError("implementation-incompatible", 409, details)

        cur_root, cur_profiles, cur_models = extract_active_branch_seeds(
            session._journal.records,
            surface=surf,
            binding_fallback=policy,
            session_id=session.session_id,
            phase="rewind",
        )
        snap_root, snap_profiles, snap_models = extract_active_branch_seeds(
            snap,
            surface=surf,
            binding_fallback=policy,
            session_id=session.session_id,
            phase="rewind",
        )
        live_profile_set = set(cur_profiles)
        target_profile_set = set(snap_profiles)
        live_model_set = set(cur_models) | {
            prof.models["default"]
            for pid in live_profile_set
            if (prof := surf.profiles.get(pid)) is not None
        }
        target_model_set = set(snap_models) | {
            prof.models["default"]
            for pid in target_profile_set
            if (prof := surf.profiles.get(pid)) is not None
        }
        if (target_profile_set - live_profile_set) or (target_model_set - live_model_set):
            target_hash = session._compute_impl_hash(snap_root, snap_profiles, snap_models)
            snap_bind = snap.get(binding_rec.BINDING_KEY)
            if isinstance(snap_bind, dict) and snap_bind.get("boundHash") != target_hash:
                raise ServiceError(
                    "implementation-incompatible",
                    409,
                    {"boundHash": snap_bind.get("boundHash"), "availableHash": target_hash},
                )

    def _reconcile_binding(snap: dict[str, Any]) -> dict[str, Any] | None:
        surf = session._surface
        policy = getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK)
        snap_root, snap_profiles, snap_models = extract_active_branch_seeds(
            snap,
            surface=surf,
            binding_fallback=policy,
            session_id=session.session_id,
            phase="rewind",
        )
        new_hash = session._compute_impl_hash(snap_root, snap_profiles, snap_models)
        cur_bind = session._journal.records.get(binding_rec.BINDING_KEY)
        snap_bind = snap.get(binding_rec.BINDING_KEY)
        cur_matches = isinstance(cur_bind, dict) and cur_bind.get("boundHash") == new_hash
        snap_matches = isinstance(snap_bind, dict) and snap_bind.get("boundHash") == new_hash
        if cur_matches and snap_matches:
            return None
        return {"id": binding_rec.BINDING_KEY, "value": binding_rec.record(new_hash, now())}

    def _commit() -> dict[str, Any]:
        if operation_id is not None:
            if not isinstance(operation_id, str) or _OPERATION_ID_RE.fullmatch(operation_id) is None:
                raise ServiceError("invalid-request-id", 400)
            op_rec = session._journal.records.get(f"rewind-op:{operation_id}")
            if isinstance(op_rec, dict):
                return rewind_to_safe_point(
                    journal=session._journal,
                    point_id=point_id,
                    expected_head=expected_head,
                    operation_id=operation_id,
                )
        if session.is_busy():
            raise ServiceError("rewind-busy", 409)
        before_sess_ov = load_session_overrides(session._journal.records)
        surf = session._surface
        policy = getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK)
        defaults_cache = project_model_defaults(surf) if callable(policy) else None

        def _materialize_binding(
            cid: str,
            pid: str,
            binding: dict[str, Any],
        ) -> tuple[dict[str, Any], bool, str | None]:
            res = resolve_binding_with_fallback(
                surface=surf,
                policy=policy,
                phase="rewind",
                session_id=session.session_id,
                conversation_id=cid,
                profile_id=pid,
                current_binding=binding,
                live_defaults_cache=defaults_cache,
            )
            if not res["ok"]:
                raise_for_binding_fallback_failure(
                    res,
                    phase="rewind",
                    session_id=session.session_id,
                    conversation_id=cid,
                    profile_id=pid,
                )
            return materialize_resolved_binding(binding, res)

        res = rewind_to_safe_point(
            journal=session._journal,
            point_id=point_id,
            expected_head=expected_head,
            operation_id=operation_id,
            validate_target_snapshot=_validate_target,
            reconcile_binding=_reconcile_binding,
            materialize_binding=_materialize_binding,
        )
        bw = res.pop("_bindingWatch", None)
        if isinstance(bw, dict) and not session._closed and session.watch_hub.has_subscribers():
            emit_commit_watch_events(
                emit_watch=session.emit_watch,
                drivers=session.drivers,
                seq=bw["seq"],
                changes=bw["changes"],
                prev_map=bw["prev_map"],
                profiles=session._surface.profiles,
                providers=session._surface.providers,
                fallback_reasons=bw["fallback_reasons"] or None,
                watch_hub=session.watch_hub,
            )
        session.wait_graph.rebuild_delegation_edges(session._journal.records)
        after_sess_ov = load_session_overrides(session._journal.records)
        if before_sess_ov != after_sess_ov:
            session._overrides_rev += 1
        return res

    res = await session.run_with_commit_lock(_commit)
    session.notify_state_change()
    return res
