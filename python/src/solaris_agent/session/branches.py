"""Session-side branch operations: the safe-point query and the rewind command.

The two share one judgement — does this snapshot still leave work open? — and
differ in what they do with it: `safe_points` reports the points one fixed
snapshot offers, `rewind` prepares a new branch at one of them in a single
persistent batch. Neither admits an input, dispatches a model or tool call, or
revives an old execution (design-f9 §二): rewind only prepares a starting
point, and the continuation that lands on it is a separate action.

Branch membership is the seq set of an ancestor chain (design-f9 §三之二):
`records.timeline.visible` returns that chain here, and the read paths that
filter by it arrive with F9-3. A frozen branch stays readable, so both
operations resolve a branch by name instead of following `current` silently.

`rewind` is deliberately synchronous: the whole check-then-append block runs
without an await, so no stop decision, no new input and no terminal of an
in-flight call can interleave with it. That single block *is* the session's
serial commit boundary, which is why the switch cannot half-happen and why two
operations on the same `expectedHead` cannot both win.
"""

import re

from ..core.conversation.delegation import state as delegation_state
from ..core.surface import views
from ..errors import ServiceError
from ..records import loop as loop_records
from ..records import timeline
from ..util.ids import new_ref
from ..util.json_copy import clone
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
#: operationId 同时是回执记录的日志键片段,故长度按日志 id 规则收紧
#: (`rewind:` 前缀 7 字符 + 120 = 127,不超过日志层 128 的上限)。
_OPERATION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,119}$")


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
    records = session.journal.records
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
    if key == loop_records.LOOP_KEY and isinstance(record.get("active"), str):
        return "scheduled_rounds"
    return None


def safe_points(session, *, branch=None, cursor=None, limit=None) -> dict:
    """List the safe fork points of one branch path, from one fixed snapshot.

    The branch (defaulting to `current`), the point records and the runtime
    counts all come from the same read, and the answer runs along the path
    from the root, so repeating the query repeats the page. Anything open
    withholds every point: a busy timeline has no boundary a fold may cut
    through, and this is the same judgement `rewind` rejects with.

    Read-only: it writes nothing, recovers nothing, dispatches nothing. An
    unknown branch is the read's own `invalid-branch-id` and never damage; a
    damaged timeline is `corrupt-session` and never an empty page.
    """
    if not supports(session.channel.kind):
        raise ServiceError("unsupported-capability")
    session.check("read")
    start = views.DEFAULT_CURSOR if cursor is None else cursor
    size = views.DEFAULT_LIMIT if limit is None else limit
    views.bounds(start, size)
    index = timeline.checked_timeline(session.journal.records)
    range_ = timeline.visible(index, _branch_name(branch), None)
    if range_ is None:
        raise ServiceError("invalid-branch-id")
    items = _items(index, range_, open_work(session))
    page = items[start:start + size]
    read = start + len(page)
    return {"items": page,
            "branch": _branch_of(range_),
            "untilCommit": session.journal.seq,
            "cursor": read if read < len(items) else None}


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


def _items(index, range_, counts) -> list:
    """The points on one path, root first, each withheld while work is open.

    `records.timeline.safe_point` owns the judgement; its four inputs cover the
    contract's source list as one mapping. An unsettled or `blocked` input, an
    active loop round and a started close fold into its `settled` flag (none of
    them reached a terminal state), running calls and pending model attempts
    into `unpaired_calls`, queued followUps into `queued_inputs`, and working
    children plus unconsumed inbox callbacks into `open_children` — its
    docstring already calls that slot "children or parent callbacks that have
    not settled". A point is the stored record itself, so the page states the
    same identity the business commit wrote.
    """
    position = {node_id: place for place, node_id in enumerate(range_["nodes"])}
    points = [point for point in index["points"].values() if point["nodeId"] in position]
    points.sort(key=lambda point: (position[point["nodeId"]], point["pointId"]))
    settled = not _unsettled(counts)
    items = []
    for point in points:
        kept = timeline.safe_point(point["pointId"], point["nodeId"], point["kind"],
                                   settled=settled,
                                   unpaired_calls=counts["unpaired_calls"],
                                   queued_inputs=counts["queued_inputs"],
                                   open_children=(counts["open_children"]
                                                  + counts["pending_auxiliary"]))
        if kept is not None:
            items.append(clone(kept))
    return items


def _unsettled(counts) -> bool:
    """Whether the snapshot never reached a closed state."""
    return bool(counts["unsettled_inputs"] or counts["scheduled_rounds"]
                or counts["closing"])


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
    session.check("rewind")
    index = timeline.checked_timeline(session.journal.records)
    stored = session.journal.records.get(RECEIPT_PREFIX + operation_id)
    if stored is not None:
        return _replayed(stored, operation_id, point_id, branch_id, head)
    current = _current(index, branch_id, head)
    point = _point(index, point_id)
    if has_open_work(open_work(session)):
        raise ServiceError("rewind-busy")
    return _commit(session, index, current, point, operation_id, branch_id, head)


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
               "commitSeq": session.journal.seq + 1}
    batch = [{"id": timeline.BRANCH_PREFIX + frozen_id,
              "value": timeline.freeze(index["branches"][frozen_id])},
             {"id": timeline.BRANCH_PREFIX + new_id,
              "value": timeline.new_branch(new_id, node_id, node_id,
                                           receipt["commitSeq"])},
             {"id": CURRENT_KEY, "value": timeline.new_current(new_id, node_id)},
             {"id": RECEIPT_PREFIX + operation_id, "value": receipt}]
    session.journal.append(batch)
    session.apply_batch(batch)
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