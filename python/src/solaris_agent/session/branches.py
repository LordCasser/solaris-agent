"""Session-side branch operations: safe-point reads and rewind commands.

`safe_points` lists points already committed to one fixed path snapshot, while
`rewind` checks current open work before preparing a new branch at one of them.
Neither admits an input, dispatches a model or tool call, or revives an old
execution (design-f9 §二).

Branch membership is the seq set of an ancestor chain (design-f9 §三之二):
`records.timeline.visible` returns that chain here, and `history.snapshot`
restores its exact physical record versions. A frozen branch stays readable,
so both operations resolve a branch by name instead of following `current`
silently.

`rewind` is deliberately synchronous: the whole check-then-append block runs
without an await, so no stop decision, no new input and no terminal of an
in-flight call can interleave with it. That single block *is* the session's
serial commit boundary, which is why the switch cannot half-happen and why two
operations on the same `expectedHead` cannot both win.
"""

import base64
import binascii
import json
import re

from ..core.conversation import RECORD_KEY
from ..core.conversation.delegation import state as delegation_state
from ..core.surface import views
from ..errors import ServiceError
from ..records import loop as loop_records
from ..records import checkpoint, timeline
from ..util.ids import new_ref
from ..util.json_copy import clone
from . import history
from .status import FINISHED

INPUT_PREFIX = "input:"
TURN_PREFIX = "turn:"
CALL_PREFIX = "call:"
ATTEMPT_PREFIX = "attempt:"
CHILD_PREFIX = delegation_state.CHILD_PREFIX
INBOX_PREFIX = delegation_state.INBOX_PREFIX
RECEIPT_PREFIX = "rewind:"
CURRENT_KEY = timeline.CURRENT_KEY
#: 仍可能拥有在途派发的输入状态;`blocked` 在其中(它可被宿主显式取消),但
#: 已终结/丢弃的输入不算——那时 attempt 的终态早已先一步写下。绑定了 turn 的
#: 输入由该 turn 表示存续,输入记录本身只保留投递状态。
_LIVE_INPUTS = ("accepted", "queued", "blocked")
_LIVE_TURNS = ("running", "blocked")

#: 一条回执记录持久化的字段;`created` 是本次调用的结果,不是提交事实。
_RECEIPT_FIELDS = ("operationId", "pointId", "expectedHead", "from", "branch",
                   "commitSeq")
_HEAD_FIELDS = {"branchId", "head"}
#: operationId 遵循共同公开身份格式:1–128 个 ASCII 字符,首字符为字母数字,
#: 后续允许字母数字或 _ . : -;内部 `rewind:` 前缀不占该额度。
_OPERATION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_SAFE_POINTS_CURSOR_FIELDS = {"kind", "sessionId", "channel", "branchId", "head",
                              "untilCommit", "nextPosition"}
_SAFE_POINTS_CURSOR_TEXT = re.compile(r"^[A-Za-z0-9_-]+$")


def _corrupt() -> ServiceError:
    return ServiceError("corrupt-session", 503)


def supports(kind) -> bool:
    """Whether one channel kind can fork at all.

    The criterion is the kind, not whether the journal already has branch
    records: generation and loop never declare the four point kinds, so they
    refuse even on a log that carries a timeline (design-f9 §六).
    """
    return kind in views.REWIND_KINDS


def open_work(session) -> dict:
    """Count what one committed snapshot still leaves open, source by source.

    The counts read the journal's record state — the same facts a cold replay
    rebuilds — so a live query and a restarted one answer identically. Each
    key names one source of the contract's list. `blocked` is a checkpoint and
    not closure, and a started close is not closure either; neither ever
    reaches a terminal state, so neither lets a fold cut here.
    """
    records = session._journal.records
    counts = {"unsettled_inputs": 0, "queued_inputs": 0, "unpaired_calls": 0,
              "open_children": 0, "pending_auxiliary": 0, "scheduled_rounds": 0,
              "closing": session._closing}
    live = _live_dispatch(records)
    for key, record in records.items():
        source = _source(key, record, live)
        if source is not None:
            counts[source] += 1
    return counts


def _live_dispatch(records) -> bool:
    """Whether any input still owns a dispatch that could be running now.

    A pending model attempt is in flight only while its work is live: an open
    turn, or an input with no turn (a generation/workflow/loop input). Every
    attempt's terminal is written before its input's terminal, so an attempt
    left `pending` while no work is live is an orphan fact — a stopped or
    crashed dispatch whose local closure is already saved (`cancelled`,
    result-unknown, or the recoverable checkpoint a close keeps). Counting it
    as in-flight would make a cancelled session unfoldable forever, which the
    contract forbids: the caller stops first and may then rewind.
    """
    for key, record in records.items():
        if not isinstance(record, dict):
            continue
        if key.startswith(TURN_PREFIX) and record.get("status") in _LIVE_TURNS:
            return True
        if (key.startswith(INPUT_PREFIX)
                and record.get("status") in _LIVE_INPUTS
                and record.get("turnId") is None):
            return True
    return False


def has_open_work(counts) -> bool:
    """Whether this snapshot still holds work a fold may not cut through."""
    return any(counts.values())


def _source(key, record, live):
    """The one open-work source one committed record belongs to, if any."""
    if not isinstance(record, dict):
        return None
    status = record.get("status")
    if key.startswith(TURN_PREFIX):
        return "unsettled_inputs" if status in _LIVE_TURNS else None
    if key.startswith(INPUT_PREFIX):
        if status == "queued":
            return "queued_inputs"
        # A pending interrupt is bound to a turn and still unsettled.
        if status == "pending":
            return "unsettled_inputs"
        if status in FINISHED:
            return None
        return None if record.get("turnId") is not None else "unsettled_inputs"
    if key.startswith(CALL_PREFIX) and status == "running":
        return "unpaired_calls"
    if key.startswith(ATTEMPT_PREFIX) and status == "pending":
        return "unpaired_calls" if live else None
    if key.startswith(CHILD_PREFIX) and status == "working":
        return "open_children"
    if key.startswith(INBOX_PREFIX) and record.get("delivery") == "pending":
        return "pending_auxiliary"
    if key.startswith("compaction-op:"):
        status = record.get("status")
        if status not in ("pending", "blocked", "noop", "adopted",
                          "failed", "cancelled"):
            raise ServiceError("corrupt-session", 503)
        if not isinstance(record.get("operationId"), str):
            raise ServiceError("corrupt-session", 503)
        return "pending_auxiliary" if status in ("pending", "blocked") else None
    if key == loop_records.LOOP_KEY and isinstance(record.get("active"), str):
        return "scheduled_rounds"
    return None


def safe_points(session, *, branch=None, cursor: str | None = None, limit=None) -> dict:
    """List committed points on one fixed, authorized branch snapshot.

    A point remains listed when work starts later: its commit already recorded
    the closure that made it safe. The current open-work check belongs to
    `rewind`, which refuses a switch while that work is unsettled.

    Each page resolves the same branch, head and physical upper bound from its
    opaque cursor. Reads authorize every page and neither write nor recover.
    Each item keeps the stored point and adds that node's own `branchId` and
    `commitSeq` from this fixed snapshot: the branch that created the node,
    and the node's seq. Those are not the query branch or the page upper
    bound, and a cursor page does not reread latest. `requestId` is still
    not derived.
    """
    if not supports(session.channel.kind):
        raise ServiceError("unsupported-capability")
    session._check("read")
    size = views.DEFAULT_LIMIT if limit is None else limit
    views.bounds(0, size)

    binding = None
    if cursor is None:
        branch_id = _branch_name(branch)
        head = until_commit = None
        start = 0
    else:
        binding = _decode_safe_points_cursor(session, cursor)
        if (branch is not None
                and (not isinstance(branch, str) or not branch
                     or branch != binding["branchId"])):
            raise ServiceError("invalid-cursor")
        branch_id, head = binding["branchId"], binding["head"]
        until_commit = binding["untilCommit"]
        start = binding["nextPosition"]

    try:
        snapshot = history.snapshot(session, branch_id, head, until_commit)
    except ServiceError as error:
        if binding is not None and error.code in (
                "invalid-branch-id", "invalid-head", "invalid-input"):
            raise ServiceError("invalid-cursor") from None
        raise
    if (binding is not None
            and (snapshot.branch_id != binding["branchId"]
                 or snapshot.head != binding["head"]
                 or snapshot.until_commit != binding["untilCommit"])):
        raise ServiceError("invalid-cursor")

    index = timeline.checked_timeline(session._journal.records)
    range_ = timeline.visible(index, snapshot.branch_id, snapshot.head)
    if range_ is None:
        if binding is not None:
            raise ServiceError("invalid-cursor")
        raise ServiceError("invalid-branch-id")
    items = _items(index, range_, snapshot.records)
    origin = timeline.checked_timeline(snapshot.records)
    page = [_point_item(point, origin, snapshot.branch_id)
            for point in items[start:start + size]]
    next_position = start + len(page)
    next_cursor = (None if next_position >= len(items) else
                   _encode_safe_points_cursor({
                       "kind": "safe-points", "sessionId": session.session_id,
                       "channel": session.channel.name,
                       "branchId": snapshot.branch_id, "head": snapshot.head,
                       "untilCommit": snapshot.until_commit,
                       "nextPosition": next_position}))
    return {"items": page,
            "branch": _branch_of(range_),
            "untilCommit": snapshot.until_commit,
            "cursor": next_cursor}


def _encode_safe_points_cursor(binding) -> str:
    """Encode one process-independent safe-point page binding."""
    data = json.dumps(binding, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _decode_safe_points_cursor(session, cursor) -> dict:
    """Decode a safe-point cursor and check its session and query identity."""
    if (not isinstance(cursor, str)
            or _SAFE_POINTS_CURSOR_TEXT.fullmatch(cursor) is None):
        raise ServiceError("invalid-cursor")
    try:
        data = base64.b64decode(cursor + "=" * (-len(cursor) % 4),
                                altchars=b"-_", validate=True)
        binding = json.loads(data)
    except (ValueError, UnicodeDecodeError, binascii.Error):
        raise ServiceError("invalid-cursor") from None
    if not isinstance(binding, dict) or set(binding) != _SAFE_POINTS_CURSOR_FIELDS:
        raise ServiceError("invalid-cursor")
    branch_id, head = binding["branchId"], binding["head"]
    if (binding["kind"] != "safe-points"
            or binding["sessionId"] != session.session_id
            or binding["channel"] != session.channel.name
            or (branch_id is None) != (head is None)
            or any(not isinstance(value, str) or not value
                   for value in (branch_id, head) if value is not None)
            or type(binding["untilCommit"]) is not int
            or binding["untilCommit"] < 1
            or type(binding["nextPosition"]) is not int
            or binding["nextPosition"] < 0):
        raise ServiceError("invalid-cursor")
    return binding


def _branch_name(branch):
    """The branch a query names: absent means `current`, anything else is an id."""
    if branch is None:
        return None
    if not isinstance(branch, str) or not branch:
        raise ServiceError("invalid-branch-id")
    return branch


def _branch_of(range_) -> dict | None:
    """The query's branch as published; a branchless session names none."""
    if range_["branchId"] is None:
        return None
    return {"branchId": range_["branchId"], "head": range_["head"]}


def _items(index, range_, records) -> list:
    """Return stored points from the fixed snapshot in root-first path order.

    `checked_timeline` owns point shape and relationship validation. Points are
    immutable committed facts, so each point version in the selected snapshot
    must match that validated record. Current open work does not re-evaluate
    the point's historical qualification.
    """
    stored = {}
    for key, value in records.items():
        if not key.startswith(timeline.POINT_PREFIX):
            continue
        point_id = key[len(timeline.POINT_PREFIX):]
        point = index["points"].get(point_id)
        if point is None or point != value:
            raise _corrupt()
        stored[point_id] = point

    position = {node_id: place for place, node_id in enumerate(range_["nodes"])}
    points = [point for point in stored.values()
              if point["nodeId"] in position]
    points.sort(key=lambda point: (position[point["nodeId"]], point["pointId"]))
    return [clone(point) for point in points]


def _point_item(point, origin, query_branch) -> dict:
    """One public item: the stored point plus its own node facts.

    `commitSeq` is that node's seq in the fixed snapshot, not the page upper
    bound. `branchId` is the branch that created the node. `requestId` is
    still not derived; it needs the business input committed with the node.
    """
    item = clone(point)
    node = origin["nodes"].get(point["nodeId"])
    if node is None:
        raise _corrupt()
    item["commitSeq"] = node["seq"]
    item["branchId"] = _creating_branch(origin, node, query_branch)
    return item


def _creating_branch(index, node, query_branch):
    """The branch that was current when this node was committed.

    Among branches whose chain contains the node and whose `createdSeq` is
    at most the node's seq, the greatest `createdSeq` wins. A later fork
    shares the ancestor but was not current when the node was written.
    Creation commits are unique, so `createdSeq` does not tie. A committed
    point always has a creating branch; the query branch below is only a
    fallback and does not change the normal path.
    """
    node_id = node["nodeId"]
    seq = node["seq"]
    branch_id = None
    created = None
    for branch in index["branches"].values():
        if branch["createdSeq"] > seq:
            continue
        if node_id not in timeline.chain(index, branch["head"]):
            continue
        if created is None or branch["createdSeq"] > created:
            branch_id = branch["branchId"]
            created = branch["createdSeq"]
    if branch_id is None:
        return query_branch
    return branch_id


def rewind(session, *, operation_id, point_id, expected_head) -> dict:
    """Prepare a new branch at one safe point and select it, as one commit.

    The batch freezes the branch the caller expects, starts the new branch at
    the point's node, moves `current` to it, and keeps the receipt — so a lost
    reply replays the same receipt instead of switching twice. Nothing is
    dispatched and nothing recorded before the switch is rewritten: the old
    branch keeps every message, call fact, terminal and usage record it had,
    and the new branch inherits only its path.
    """
    if not supports(session.channel.kind):
        raise ServiceError("unsupported-capability")
    _operation(operation_id)
    branch_id, head = _expected(expected_head)
    # Captured before either host callback. A later same-branch head move is
    # this call's reentry, not a head the caller already missed.
    entry = session._journal.records.get("current")
    matched = (isinstance(entry, dict) and entry.get("branchId") == branch_id
               and entry.get("head") == head)
    session._check("rewind")
    index = timeline.checked_timeline(session._journal.records)
    stored = session._journal.records.get(RECEIPT_PREFIX + operation_id)
    if stored is not None:
        _replayed(stored, operation_id, point_id, branch_id, head)
    else:
        _current_after_callback(session, index, branch_id, head, matched)
    point = _point(index, point_id)
    if stored is None and has_open_work(open_work(session)):
        raise ServiceError("rewind-busy")
    target = _rewind_target(session, index, point)
    _authorize_rewind_target(session, target)

    # Host authorization may synchronously re-enter and commit another rewind
    # or claim this operation id. Only these freshly checked facts may commit.
    index = timeline.checked_timeline(session._journal.records)
    stored = session._journal.records.get(RECEIPT_PREFIX + operation_id)
    if stored is not None:
        return _replayed(stored, operation_id, point_id, branch_id, head)
    current = _current_after_callback(
        session, index, branch_id, head, matched)
    point = _point(index, point_id)
    if has_open_work(open_work(session)):
        raise ServiceError("rewind-busy")
    return _commit(session, index, current, point, operation_id, branch_id, head)


def _rewind_target(session, index, point):
    """Capture the point on a committed branch whose real path contains it."""
    node_id = point["nodeId"]
    current_id = index["current"]["branchId"]
    branch_ids = [current_id, *(branch_id for branch_id in index["branches"]
                                if branch_id != current_id)]
    for branch_id in branch_ids:
        branch = index["branches"][branch_id]
        if node_id in timeline.chain(index, branch["head"]):
            return history.snapshot(session, branch_id, node_id)
    raise _corrupt()


def _authorize_rewind_target(session, target) -> None:
    """Use History's original prepared/source closure at the captured point."""
    if session.channel.kind == "interactive":
        messages = history.conversation_messages(session, target)
        history.authorize(session, target, RECORD_KEY, messages)
        return
    workflow = checkpoint.checked_workflow(
        target.records.get(checkpoint.WORKFLOW_KEY))
    session._check("read")
    for entry in workflow["investigations"].values():
        key = entry["conversationKey"]
        messages = history.conversation_messages(session, target, key)
        history.authorize(session, target, key, messages)


def _operation(operation_id) -> None:
    """Check one operation id: it names a durable receipt, like a request id."""
    if not isinstance(operation_id, str) or _OPERATION_ID.fullmatch(operation_id) is None:
        raise ServiceError("invalid-request-id")


def _expected(expected_head) -> tuple:
    """The caller's snapshot as one `(branchId, head)` pair."""
    if not isinstance(expected_head, dict) or set(expected_head) != _HEAD_FIELDS:
        raise ServiceError("invalid-input")
    branch_id, head = expected_head["branchId"], expected_head["head"]
    if not isinstance(branch_id, str) or not branch_id:
        raise ServiceError("invalid-branch-id")
    if not isinstance(head, str) or not head:
        raise ServiceError("invalid-head")
    return branch_id, head


def _current_after_callback(session, index, branch_id, head, matched) -> dict:
    """Busy wins when a callback left same-branch work, even if the head moved.

    Both rewind authorization boundaries use this. A new operation whose
    branch is still the caller's, and which still has unsettled work — a
    pending interrupt input included — is ``rewind-busy``. ``stale-branch``
    stays for a real branch change or a head that drifted with nothing open.
    Replay of a stored receipt never reaches here.
    """
    current = index.get("current")
    same_branch = (isinstance(current, dict)
                   and current.get("branchId") == branch_id)
    if matched and same_branch and has_open_work(open_work(session)):
        raise ServiceError("rewind-busy")
    return _current(index, branch_id, head)


def _current(index, branch_id, head) -> dict:
    """The current marker, once it still equals the caller's whole snapshot.

    The comparison is the `{branchId, head}` pair, never the head alone: an
    empty new branch still points at the node it forked from, so a request
    that only the head still matches is stale and must not switch again.
    """
    if branch_id not in index["branches"]:
        raise ServiceError("invalid-branch-id")
    current = index["current"]
    if current is None or current != {"branchId": branch_id, "head": head}:
        raise ServiceError("stale-branch")
    return current


def _point(index, point_id) -> dict:
    """The point this session committed; an unknown one is the read's own 404."""
    if not isinstance(point_id, str) or not point_id:
        raise ServiceError("invalid-input")
    point = index["points"].get(point_id)
    if point is None:
        raise ServiceError("rewind-point-not-found", 404)
    return point


def _commit(session, index, current, point, operation_id, branch_id, head) -> dict:
    """Freeze the old branch, start the new one, select it, and keep the receipt.

    The new branch begins at the point's node without a node of its own: nodes
    are business commits, and `rewind` performs none. Its `createdSeq` is this
    commit's own sequence — the commit that creates the branch — which is later
    than the head it inherits (`createdSeq > head.seq` is legal and necessary,
    per the root timeline contract's "B's head is still A3").
    """
    frozen_id = current["branchId"]
    node_id = point["nodeId"]
    new_id = new_ref()
    receipt = {"operationId": operation_id, "pointId": point["pointId"],
               "expectedHead": {"branchId": branch_id, "head": head},
               "from": {"branchId": frozen_id, "head": current["head"]},
               "branch": {"branchId": new_id, "head": node_id},
               "commitSeq": session._journal.seq + 1}
    batch = [{"id": timeline.BRANCH_PREFIX + frozen_id,
              "value": timeline.freeze(index["branches"][frozen_id])},
             {"id": timeline.BRANCH_PREFIX + new_id,
              "value": timeline.new_branch(new_id, node_id, node_id,
                                           receipt["commitSeq"])},
             {"id": CURRENT_KEY, "value": timeline.new_current(new_id, node_id)},
             {"id": RECEIPT_PREFIX + operation_id, "value": receipt}]
    # The four records are one batch. Arm publication before that commit so
    # the rewind crosses the frontier in the same generation. Failure of the
    # publication does not roll this commit back. Replay never reaches here.
    session._journal.request_forced_publication()
    seq = session._journal.append(batch)
    session._notify_watchers(seq, batch)
    session._apply_batch(batch)
    return _published(receipt, True)


def _replayed(stored, operation_id, point_id, branch_id, head) -> dict:
    """The original receipt when the caller repeats the same operation.

    The same id with the same arguments is the same operation: it returns what
    the first commit produced — the branch it created, its commit seq and the
    branch it came from — even when that branch has moved on or another branch
    is current now. The receipt reports that commit, not the state at hand, so
    it never rolls a head back and never switches the session again. The same
    id with different arguments is a conflict.
    """
    _stored(stored, operation_id)
    expected = stored["expectedHead"]
    if (stored["pointId"] != point_id or expected["branchId"] != branch_id
            or expected["head"] != head):
        raise ServiceError("rewind-id-conflict")
    return _published(stored, False)


def _stored(stored, operation_id) -> None:
    """Check one replayed receipt's shape; a deviation is session damage."""
    if not isinstance(stored, dict) or set(stored) != set(_RECEIPT_FIELDS):
        raise _corrupt()
    if (stored["operationId"] != operation_id
            or not isinstance(stored["pointId"], str)
            or not _head(stored["expectedHead"]) or not _head(stored["from"])
            or not _head(stored["branch"])
            or type(stored["commitSeq"]) is not int):
        raise _corrupt()


def _head(value) -> bool:
    """Whether one receipt branch reference has the published shape."""
    return (isinstance(value, dict) and set(value) == _HEAD_FIELDS
            and isinstance(value["branchId"], str) and isinstance(value["head"], str))


def _published(stored, created) -> dict:
    """One receipt as the caller reads it, cloned out of the record."""
    view = {field: clone(stored[field]) for field in _RECEIPT_FIELDS
            if field != "expectedHead"}
    view["created"] = created
    return view