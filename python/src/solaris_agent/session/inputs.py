"""Read one original input at fixed versions with current material authority."""

from dataclasses import dataclass
from weakref import WeakKeyDictionary

from ..core.model import public_diagnostics
from ..core.surface import fact_scope, input_view
from ..core.surface import inputs as projection
from ..errors import ServiceError
from ..records import checkpoint, timeline
from . import admission, facts, usage
from .fact_read import MaterialRead
from .history import Snapshot

_TERMINAL = ("completed", "failed", "cancelled", "discarded")
# Birth seqs already derived for one published upper bound. A cold open is a
# new journal and misses. Append does not invalidate a bound: that prefix is
# still what was published. A live journal keeps only the two most recently
# used bounds — the page being read, and the cursor from the poll before it —
# so the entry count does not grow with every upper the session has seen.
_BIRTH_BOUND_CAPACITY = 2
_input_births: WeakKeyDictionary = WeakKeyDictionary()


@dataclass(frozen=True)
class CapturedInput:
    """One call's original versions, never a saved grant."""

    view: Snapshot
    workflow: dict | None
    history_head: str | None


def find(session, request_id) -> dict | None:
    """Capture before the first reentrant host callback; never resume work."""
    if (not isinstance(request_id, str)
            or admission._REQUEST_ID.fullmatch(request_id) is None):
        raise ServiceError("invalid-request-id", 400)
    usage._metadata_open(session)
    physical_seq = session._journal.seq
    full = session._journal.snapshot(until_seq=physical_seq)
    owner = usage._metadata_owner(full)
    runtime = driving_runtime(session)
    material = MaterialRead(session, owner, full)
    error = None
    result = None
    producers = []
    try:
        result, producers = prepare(session, full, physical_seq, request_id,
                                    runtime, material)
    except ServiceError as failure:
        error = failure
    usage._authorize_metadata_read(session, owner)
    if error is not None:
        raise error
    qualify_delivery(session, owner, material, producers)
    return result


def driving_runtime(session) -> dict:
    """Copy actual drivers once per public read, separately from fixed facts."""
    return {"driving_inputs": [
        rid for rid, submission in session._submissions.items()
        if submission._task is not None and not submission._task.done()]}


def prepare(session, full, physical_seq, request_id, runtime, material,
            *, captured=None):
    """Prepare one selected input and producers without callbacks or grants.

    A caller that already selected this delivery's original path (the input
    observer does, so both its status and its messages read the same facts)
    passes it in instead of capturing a second copy.
    """
    if captured is None:
        captured = original(session, full, physical_seq, request_id)
        if captured is None:
            return None, []
    result = input_view(
        captured.view.records, physical_seq, request_id=request_id,
        content_version=full["session"].get("contentVersion"),
        runtime=runtime, workflow=captured.workflow,
        history_head=captured.history_head)
    producers = (_producers(session, full, captured, request_id, material)
                 if _has_material(result) else [])
    return result, producers


def original(session, full, physical_seq, request_id):
    """Select one input's original path once per delivery; unknown is None."""
    if projection._input(full, request_id) is None:
        return None
    return capture(session, full, physical_seq, request_id)


def qualify_delivery(session, owner, material, producers) -> None:
    """Recheck selected prepared material and lifecycle at final delivery."""
    material.authorize(producers)
    usage._authorize_metadata_read(session, owner)
    material.authorize(producers)
    usage._metadata_open(session)
    usage._belongs(session, owner)


def _has_material(result):
    """Whether this view asks about saved session material at all.

    Output and progress details are saved business values, so they always ask.
    Error details ask only when they are not a diagnostic the persist gate
    accepts. A controlled upstream token cannot carry material, and the
    missing-transport hint is a fixed install string, so neither needs a
    `read` question. Any other detail — including prose under `upstream`,
    and a falsey value, which is present by key — keeps the previous rule.
    """
    return ("output" in result or "details" in result["progress"]
            or _material_details(result.get("error", {})))


def _material_details(error):
    """Whether saved error details ask about material, not just the token.

    The persist gate owns the accepted shape, so asking it is what keeps this
    rule from drifting away from what a record may actually contain: whatever
    it would refuse is not an accepted diagnostic and stays material.
    """
    if "details" not in error:
        return False
    return public_diagnostics(error["details"]) is None


def capture(session, full, physical_seq, request_id) -> CapturedInput:
    """Select birth branch, original terminal head and input checkpoint.

    Only immutable journal versions and path membership establish boundaries;
    allocation mirrors, current branch and wall clocks do not select history.
    """
    versions = session._journal.versions("input:" + request_id,
                                        until_seq=physical_seq)
    if not versions:
        raise _corrupt()
    birth_seq, birth = versions[0]
    item = projection._input(full, request_id)
    if not isinstance(birth, dict) or birth.get("requestId") != request_id:
        raise _corrupt()
    branch_id = birth.get("branchId")
    if item.get("branchId") != branch_id:
        raise _corrupt()
    index = timeline.checked_timeline(full)
    if full["session"].get("kind") in ("interactive", "workflow"):
        if not isinstance(branch_id, str) or not branch_id:
            raise _corrupt()
    original = facts._path(session, index, branch_id, physical_seq)
    if original.seqs is not None and birth_seq not in original.seqs:
        raise _corrupt()
    selected_item = projection._input(original.records, request_id)
    if selected_item is None:
        raise _corrupt()
    turn, _canonical = projection._binding(original.records, selected_item)
    boundary = physical_seq
    if turn is not None and turn.get("status") in _TERMINAL:
        terminal_versions = session._journal.versions(
            "turn:" + turn["turnId"], until_seq=physical_seq)
        boundary = _first_terminal(terminal_versions, original.seqs)
    elif turn is None and selected_item.get("status") in _TERMINAL:
        boundary = _first_terminal(versions, original.seqs)
    elif turn is None and selected_item.get("status") == "queued":
        boundary = birth_seq
    view = facts._path(session, index, branch_id, boundary)
    kind = full["session"].get("kind")
    history_head = None
    if kind == "interactive":
        if boundary == physical_seq:
            history_head = original.head
        else:
            # A boundary seq must be the original path's actual committed node.
            nodes = [node["nodeId"] for node in index["nodes"].values()
                     if node["seq"] == boundary and boundary in original.seqs]
            if len(nodes) != 1 or view.head != nodes[0]:
                raise _corrupt()
            history_head = nodes[0]
    workflow = None
    if kind in ("workflow", "loop"):
        choices = [(seq, value) for seq, value in session._journal.versions(
            checkpoint.WORKFLOW_KEY, until_seq=boundary)
            if seq >= birth_seq and (view.seqs is None or seq in view.seqs)]
        # A next loop admission always resets the shared checkpoint. The cut is
        # the next birth seq, even when this round never settled. Capture does
        # not itself walk the siblings; the ordered births live beside it.
        if kind == "loop":
            next_birth = _next_admitted_birth(
                session._journal, full, physical_seq, birth_seq)
            if next_birth is not None:
                choices = [(seq, value) for seq, value in choices
                           if seq < next_birth]
        if not choices:
            raise _corrupt()
        workflow = checkpoint.checked_workflow(choices[-1][1])
        if kind == "loop":
            born = checkpoint.checked_workflow(choices[0][1])
            if workflow.get("round") != born.get("round"):
                raise _corrupt()
    return CapturedInput(view, workflow, history_head)


def _birth_seqs(journal, physical, until_seq) -> tuple[int, ...]:
    """Input birth seqs at `until_seq`, earliest first, each seq once.

    The first read at a bound still walks every key of the caller's full
    prefix snapshot — all records, not only inputs — then one scalar lookup
    per input id. Later reads at a retained bound, including another input
    and a later page, reuse the list. A bound that has fallen out of the two
    most recently used is derived again and matches that walk. This is not a
    split from the record count: that one walk is O(records at the bound).
    Each projection still snapshots its own path.
    """
    cached = _input_births.get(journal)
    if cached is not None and until_seq in cached:
        found = cached.pop(until_seq)
        cached[until_seq] = found
        return found
    seqs = []
    for key in physical:
        if not (isinstance(key, str) and key.startswith("input:")):
            continue
        seq = journal.first_commit_seq(key, until_seq=until_seq)
        if seq is not None:
            seqs.append(seq)
    seqs.sort()
    unique = []
    for seq in seqs:
        if not unique or unique[-1] != seq:
            unique.append(seq)
    found = tuple(unique)
    if cached is None:
        cached = {}
        _input_births[journal] = cached
    cached[until_seq] = found
    while len(cached) > _BIRTH_BOUND_CAPACITY:
        del cached[next(iter(cached))]
    return found


def _next_admitted_birth(journal, physical, until_seq, birth_seq):
    """Smallest input birth strictly after `birth_seq` at this upper bound.

    Admissions that share a seq do not bound each other. None means no later
    admission was published at or before `until_seq`. Sibling terminal state
    is not an input to this bound.
    """
    seqs = _birth_seqs(journal, physical, until_seq)
    low = 0
    high = len(seqs)
    while low < high:
        mid = (low + high) // 2
        if seqs[mid] <= birth_seq:
            low = mid + 1
        else:
            high = mid
    if low == len(seqs):
        return None
    return seqs[low]


def _first_terminal(versions, seqs):
    for seq, record in versions:
        if seqs is not None and seq not in seqs:
            continue
        if not isinstance(record, dict):
            raise _corrupt()
        if record.get("status") in _TERMINAL:
            return seq
    raise _corrupt()


def _producers(session, full, captured, request_id, material):
    view = captured.view
    kind = full["session"].get("kind")
    if kind == "interactive":
        main = view.records.get("conversation:main")
        cid = main.get("conversationId") if isinstance(main, dict) else None
        messages = material._messages(view, cid)
        return material._message_producers(view, messages, cid)
    if kind not in ("workflow", "loop"):
        return []
    index = timeline.checked_timeline(full)
    roots = {key for key, record in view.records.items()
             if key.startswith("conversation:investigation:")
             and isinstance(record, dict) and record.get("parent") is None}
    producers = []
    seen = set()
    for root in sorted(roots):
        scope = {"requestId": request_id, "investigationRef": root}
        try:
            origin, producer_scope = facts._origin(
                session, full, index, scope, view.until_commit, set())
            rows = fact_scope.selected_calls(origin.records, producer_scope)
        except ServiceError as error:
            if error.code == "investigation-forbidden":
                continue
            raise
        for call, cid, _root in rows:
            if call["callRef"] not in seen:
                seen.add(call["callRef"])
                producers.append((origin, call, cid))
    return producers


def _corrupt():
    return ServiceError("corrupt-session", 503)
