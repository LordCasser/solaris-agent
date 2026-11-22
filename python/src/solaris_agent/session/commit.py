"""Decorate one business commit with timeline facts, without publishing it."""

from ..errors import ServiceError
from ..records import timeline
from ..util.ids import new_ref
from .status import FINISHED, OPEN_TURNS


def decorate_timeline(kind, before_records, next_seq, changes,
                      point_kind=None) -> list:
    """Add one node and head revision to an interactive/workflow batch.

    Callers request points only at their business boundaries. Qualification
    reads the complete candidate state, so auxiliary commits never invent a
    terminal point after an earlier terminal was unsafe. Rewind control
    batches use their existing physical append and do not enter this path.
    """
    if kind not in ("interactive", "workflow") or not changes:
        return changes
    index = timeline.checked_timeline(before_records)
    current = index["current"]
    node_id = new_ref()
    if current is None:
        if before_records:
            raise ServiceError("corrupt-session", 503)
        node = timeline.new_node(node_id, None, next_seq)
        branch_id = new_ref()
        branch = timeline.new_branch(branch_id, node_id, node_id, next_seq)
    else:
        branch_id = current["branchId"]
        node = timeline.new_node(node_id, index["nodes"][current["head"]],
                                 next_seq)
        branch = timeline.with_head(index["branches"][branch_id], node_id)
    batch = [*changes,
             {"id": timeline.NODE_PREFIX + node_id, "value": node},
             {"id": timeline.BRANCH_PREFIX + branch_id, "value": branch},
             {"id": timeline.CURRENT_KEY,
              "value": timeline.new_current(branch_id, node_id)}]
    if point_kind is not None:
        candidate = {**before_records,
                     **{change["id"]: change["value"] for change in changes}}
        point = timeline.safe_point(new_ref(), node_id, point_kind,
                                    settled=_point_ready(kind, candidate))
        if point is not None:
            batch.append({"id": timeline.POINT_PREFIX + point["pointId"],
                          "value": point})
    return batch


def _point_ready(kind, records) -> bool:
    """Whether the candidate closed all work relevant to this boundary.

    The workflow's accepted parent input owns the checkpoint and stays live
    across save; its calls, investigations and children must have settled.
    Pending attempts also withhold a point after a stop terminal: their later
    bookkeeping batch is only a node, never a second chance to issue a point.
    """
    calls, receipts = set(), set()
    for key, value in records.items():
        if not isinstance(value, dict):
            continue
        status = value.get("status")
        if key.startswith("input:"):
            if status in ("queued", "pending"):
                return False
            if value.get("turnId") is None and status not in FINISHED:
                if kind != "workflow" or status != "accepted":
                    return False
        elif key.startswith("turn:") and status in OPEN_TURNS:
            return False
        elif key.startswith("call:") and status == "running":
            return False
        elif key.startswith("attempt:") and status == "pending":
            return False
        elif key.startswith("conversation:child:") and status == "working":
            return False
        elif key.startswith("inbox:") and value.get("delivery") == "pending":
            return False
        elif key.startswith("message:"):
            calls.update(call["callRef"] for call in value.get("toolCalls", []))
            if value.get("role") == "tool":
                receipts.add(value["callRef"])
    return calls <= receipts
