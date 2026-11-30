"""Quiescent safe-point gating, timeline commits, paginated listSafePoints, and CAS/idempotent rewind."""

from typing import Any

from ..core.context.units import trim_compaction_view_to_messages
from ..errors import ServiceError
from ..records import timeline
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    SESSION_OVERRIDES_KEY,
    compaction_change,
    compaction_key,
    conversation_change,
    load_compaction_view,
    load_conversation_messages,
    load_pending_directives,
    parse_compaction_key,
    parse_message_key,
    parse_turn_key,
)
from ..records.interaction import load_interactions
from ..records.task_board import parse_task_board_key
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now


def point_ready(records: dict[str, Any]) -> bool:
    """Return True ONLY when the entire session is quiescent with zero open work.

    Checked invariants:
    - Zero active conversations (or paused conversations with running turns).
    - Zero running ``conv:*:turn:*`` records (P1-B!).
    - Zero running ``call:*`` records.
    - Zero pending ``interaction:*`` records.
    - Zero queued ``conv:*:pending-directive:*`` records (P0-A / P1-R3-1!).
    - Zero unpaired ``assistant.toolCalls`` across all conversations.
    """
    conv_ids: list[str] = []
    for key, val in records.items():
        if not isinstance(val, dict):
            continue
        if key.startswith(CONVERSATION_PREFIX):
            if val.get("lifecycle") == "active":
                return False
            conv_ids.append(val["conversationId"])
        elif ":turn:" in key and parse_turn_key(key) is not None:
            if val.get("status") == "running":
                return False
        elif key.startswith("call:"):
            if val.get("status") == "running":
                return False

    if load_interactions(records, status="pending"):
        return False
    if load_pending_directives(records, cid=None, only_queued=True):
        return False

    for cid in conv_ids:
        msgs = load_conversation_messages(records, cid)
        open_refs: set[str] = set()
        for m in msgs:
            if m.get("role") == "assistant":
                for tc in m.get("toolCalls") or ():
                    ref = tc.get("callRef") or tc.get("id")
                    if ref:
                        open_refs.add(ref)
            elif m.get("role") == "tool":
                ref = m.get("callRef") or m.get("callId")
                if ref:
                    open_refs.discard(ref)
        if open_refs:
            return False
    return True


def commit_with_timeline(
    journal: Any,
    changes: list[dict[str, Any]],
    *,
    kind: str = "conversation-turn",
    emit_safe_point: bool = True,
    initial_branch_id: str | None = None,
) -> int:
    """Append changes alongside timeline node, branch advance, current marker, and optional safePoint.

    P0-1: Every branch-scoped commit advances the active branch's node chain so ``rewind``
    always captures every message, tool call, child conversation, and ``CompactionView`` on
    the branch without ever leaking commits from abandoned sibling branches.
    """
    candidate = dict(journal.records)
    for ch in changes:
        candidate[ch["id"]] = ch["value"]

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

    if emit_safe_point and point_ready(candidate):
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
    """Return paginated quiescent safe points on the visible branch (P1-3)."""
    if type(cursor) is not int or cursor < 0:
        raise ServiceError("invalid-cursor", 400)
    if limit is not None and (type(limit) is not int or limit < 1):
        raise ServiceError("invalid-cursor", 400)

    idx = timeline.checked_timeline(records)
    vis = timeline.visible(idx, branch_id=branch_id)
    if vis is None:
        raise ServiceError("invalid-branch-id", 404)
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


def _is_branch_scoped_key(key: str) -> bool:
    """Return True for keys whose state belongs to the active timeline branch (R2-P0-1)."""
    return (
        key == SESSION_META_KEY
        or key == SESSION_OVERRIDES_KEY
        or key.startswith(CONVERSATION_PREFIX)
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
    reconcile_binding: Any = None,
) -> dict[str, Any]:
    """Fork a new writable branch at ``point_id`` with expectedHead CAS, operationId idempotency, and CompactionView inheritance."""
    # 1. Check idempotent operationId replay BEFORE CAS!
    if operation_id is not None:
        if not isinstance(operation_id, str) or not operation_id:
            raise ServiceError("invalid-request-id", 400)
        op_rec = journal.records.get(f"rewind-op:{operation_id}")
        if isinstance(op_rec, dict):
            if op_rec.get("pointId") != point_id:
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
        raise ServiceError("rewind-point-not-found", 404, {"pointId": point_id})

    # 2. Enforce expectedHead CAS (409 stale-branch)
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

    # 3. Reconstruct exact visible snapshot at target_node_id!
    path_nodes = timeline.chain(idx, target_node_id)
    path_seqs = {idx["nodes"][nid]["seq"] for nid in path_nodes}
    snap = journal.snapshot(seqs=path_seqs, until_seq=target_node["seq"])

    next_seq = journal.seq + 1
    new_branch_id = new_ref()
    frozen_old = timeline.freeze(idx["branches"][current["branchId"]])
    new_branch = timeline.new_branch(new_branch_id, target_node_id, target_node_id, next_seq)
    new_cur = timeline.new_current(new_branch_id, target_node_id)

    changes: list[dict[str, Any]] = [
        {"id": timeline.BRANCH_PREFIX + current["branchId"], "value": frozen_old},
        {"id": timeline.BRANCH_PREFIX + new_branch_id, "value": new_branch},
        {"id": timeline.CURRENT_KEY, "value": new_cur},
    ]

    handled_keys: set[str] = set()

    # R2-P0-1: Restore session:meta (restoring foregroundConversationId while preserving session-global limitOverrides).
    snap_meta = snap.get(SESSION_META_KEY)
    if isinstance(snap_meta, dict):
        restored_meta = clone(snap_meta)
        live_meta = journal.records.get(SESSION_META_KEY)
        if isinstance(live_meta, dict) and isinstance(live_meta.get("limitOverrides"), dict):
            restored_meta["limitOverrides"] = clone(live_meta["limitOverrides"])
        if journal.records.get(SESSION_META_KEY) != restored_meta:
            changes.append({"id": SESSION_META_KEY, "value": restored_meta})
        handled_keys.add(SESSION_META_KEY)

    # Restore conversation states and inherit/trim CompactionView cleanly to the rewound point!
    for key, val in snap.items():
        if key.startswith(CONVERSATION_PREFIX) and isinstance(val, dict):
            cid = val["conversationId"]
            upd = clone(val)
            upd["activeBranchId"] = new_branch_id
            changes.append(conversation_change(upd))
            handled_keys.add(key)

            # Inherit & trim CompactionView!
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

    # R2-P0-1: Restore EVERY other branch-scoped record in snap (msg, turn, call, interaction, inbox, pending-directive)
    # whenever live journal differs (fixes undo rewind T2A->T1->T2A and cross-branch T2A->T1->T2B->T2A)!
    for key, val in snap.items():
        if key in handled_keys or not _is_branch_scoped_key(key):
            continue
        handled_keys.add(key)
        if journal.records.get(key) != val:
            changes.append({"id": key, "value": clone(val)})

    # R2-P0-1: Tombstone EVERY branch-scoped record in live journal absent from snap (clears ghost calls/inbox/convs/msgs/turns)!
    for key, val in journal.records.items():
        if key in handled_keys or not _is_branch_scoped_key(key):
            continue
        if key not in snap and val is not None:
            handled_keys.add(key)
            changes.append({"id": key, "value": None})

    # R3-P1-1: Reconcile session implementation binding atomically with post-rewind live profile set
    # (prevents undrifted rewind past a non-delegated child profile from wedging into 409 implementation-incompatible,
    # while never reverting an upgraded post-rebind hash!).
    if reconcile_binding is not None:
        meta_for_root = snap.get(SESSION_META_KEY)
        if not isinstance(meta_for_root, dict):
            meta_for_root = journal.records.get(SESSION_META_KEY) or {}
        root_pid = meta_for_root.get("rootProfileId", "") if isinstance(meta_for_root, dict) else ""
        post_profiles = sorted({
            val["profileKey"]
            for key, val in snap.items()
            if key.startswith(CONVERSATION_PREFIX)
            and isinstance(val, dict)
            and isinstance(val.get("profileKey"), str)
        })
        binding_change = reconcile_binding(root_pid, post_profiles)
        if binding_change is not None:
            changes.append(binding_change)

    if operation_id is not None:
        changes.append({
            "id": f"rewind-op:{operation_id}",
            "value": {
                "operationId": operation_id,
                "pointId": point_id,
                "branchId": new_branch_id,
                "head": target_node_id,
                "createdAt": now(),
            },
        })

    journal.request_forced_publication()
    journal.append(changes)
    return {
        "branchId": new_branch_id,
        "head": target_node_id,
        "pointId": point_id,
    }
