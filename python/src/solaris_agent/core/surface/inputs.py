"""Pure InputView projection over one caller-selected original input path.

Session owns the fixed commit, original version/head, workflow selection and
actual driving summary. This module neither discovers nor repairs those inputs.
Only explicitly public result/progress values are copied; input/model bodies
and the rest of a workflow checkpoint are never materialized.
"""

from ...errors import ServiceError
from ...util.json_copy import clone
from . import snapshot

_TERMINAL = ("completed", "failed", "cancelled", "discarded")
_KINDS = ("generation", "interactive", "workflow", "loop")


def input_view(records, commit_seq, *, request_id, content_version,
               runtime=None, workflow=None, history_head=None) -> dict | None:
    """Read one input without execution, authorization, clocks or journal I/O.

    ``workflow`` is the already selected checkpoint of this input/loop round;
    ``history_head`` is Session's resolved original interactive boundary node.
    Runtime contains only a list of canonical ``driving_inputs`` identities.
    """
    identity = snapshot.identity(records)
    session = records[snapshot.SESSION_KEY]
    kind = session.get("kind")
    if (not identity["sessionId"] or not identity["channel"]
            or kind not in _KINDS
            or not isinstance(content_version, str) or not content_version
            or type(commit_seq) is not int or commit_seq < 0):
        raise snapshot.corrupt()
    driving = _driving(runtime)
    item = _input(records, request_id)
    if item is None:
        return None
    turn, canonical = _binding(records, item)
    if kind == "interactive" and (
            not isinstance(history_head, str) or not history_head):
        raise snapshot.corrupt()
    if workflow is not None and not isinstance(workflow, dict):
        raise snapshot.corrupt()

    source = turn if turn is not None else item
    state = source.get("status")
    if (item.get("status") != "pending"
            and state not in (*_TERMINAL, "accepted", "queued", "running",
                              "blocked")):
        raise snapshot.corrupt()
    view = {"sessionId": identity["sessionId"], "requestId": request_id,
            "commitSeq": commit_seq, "contentVersion": content_version}
    for field in ("branchId", "turnId", "source", "scheduledAt", "deadlineAt"):
        if field in item:
            view[field] = _copy(item[field])
    if kind == "interactive":
        view["historyHead"] = history_head
        raw = item.get("status")
        if raw == "pending":
            view["delivery"] = "pending"
        elif turn is not None:
            view["delivery"] = "included"
        elif raw in ("queued", "discarded"):
            view["delivery"] = raw

    if item.get("status") == "pending":
        # Bound to the target turn, but not yet a user message or a sample.
        view.update(status="accepted", cancelRequested=False,
                    progress={"phase": "pending"})
        return view

    if state in _TERMINAL:
        status = phase = state
        if state == "completed":
            if "output" not in source:
                raise snapshot.corrupt()
            view["output"] = _copy(source["output"])
        elif state in ("failed", "discarded"):
            view["error"] = _error(source)
    elif state == "blocked" or item.get("status") == "blocked":
        status = phase = "blocked"
        blocked = source if state == "blocked" else item
        if "code" in blocked:
            view["error"] = _error(blocked)
    elif turn is None and item.get("status") == "queued":
        status, phase = "accepted", "queued"
    elif canonical not in driving:
        status = phase = "blocked"
    elif kind == "interactive":
        if turn is None:
            raise snapshot.corrupt()
        status, phase = "working", "conversation"
    elif kind in ("workflow", "loop"):
        status, phase = "working", "workflow"
    else:
        phase = _generation_phase(records, canonical)
        status = "accepted" if phase == "accepted" else "working"

    stop = records.get("stop")
    cancelled = (isinstance(stop, dict)
                 and stop.get("status") == "cancelled"
                 and stop.get("requestId") in (request_id, canonical))
    view.update(status=status, cancelRequested=state == "cancelled" or cancelled,
                progress={"phase": phase})
    if workflow is not None and "progress" in workflow:
        view["progress"]["details"] = _copy(workflow["progress"])
    return view


def _input(records, request_id) -> dict | None:
    item = records.get(snapshot.INPUT_PREFIX + request_id)
    if item is None and snapshot.INPUT_PREFIX + request_id not in records:
        # An alias is damage, not an unknown public identity.
        for key, value in records.items():
            if (key.startswith(snapshot.INPUT_PREFIX)
                    and isinstance(value, dict)
                    and value.get("requestId") == request_id):
                raise snapshot.corrupt()
        return None
    if not isinstance(item, dict) or item.get("requestId") != request_id:
        raise snapshot.corrupt()
    return item


def _binding(records, item) -> tuple[dict | None, str]:
    rid = item["requestId"]
    status = item.get("status")
    tid = item.get("turnId")
    if status == "pending":
        if not isinstance(tid, str) or not tid:
            raise snapshot.corrupt()
        return None, rid
    if status == "discarded":
        if (tid is not None or item.get("interrupt") is not None) and (not isinstance(tid, str) or not tid):
            raise snapshot.corrupt()
        return None, rid
    if status == "queued" and tid is not None:
        raise snapshot.corrupt()
    if tid is None:
        return None, rid
    if not isinstance(tid, str) or not tid:
        raise snapshot.corrupt()
    turn = records.get(snapshot.TURN_PREFIX + tid)
    if not isinstance(turn, dict) or turn.get("turnId") != tid:
        raise snapshot.corrupt()
    canonical = turn.get("requestId")
    if not isinstance(canonical, str) or not canonical:
        raise snapshot.corrupt()
    original = _input(records, canonical)
    if original is None or original.get("turnId") != tid:
        raise snapshot.corrupt()
    return turn, canonical


def _driving(runtime) -> list:
    if runtime is None:
        return []
    if (type(runtime) is not dict
            or set(runtime) - {"driving_inputs"}
            or type(runtime.get("driving_inputs", [])) is not list):
        raise ServiceError("invalid-input", 400)
    values = runtime.get("driving_inputs", [])
    if any(not isinstance(value, str) or not value for value in values):
        raise ServiceError("invalid-input", 400)
    return values


def _generation_phase(records, request_id) -> str:
    # Reuse the same authoritative old/new attempt identity arbitration as
    # usage/activity. The generation answer owns no conversation or turn;
    # summaries and child answers cannot advance its validation phase.
    requests = snapshot.requests(records)
    selected = {}
    for ref, request in requests.items():
        if (request.get("purpose") != "answer"
                or request.get("origin") != "generation"):
            continue
        owner = snapshot.owner(requests, request)
        if owner != {"submissionId": request_id, "turnId": None,
                     "conversationKey": None}:
            continue
        selected[ref] = request
    attempts = snapshot.attempts(records) if selected else {}
    present = False
    for ref, request in selected.items():
        items = attempts.get(ref, [])
        present = present or bool(items)
        if _response(request.get("result")):
            return "validating"
        if (items and items[-1].get("status") == "succeeded"
                and _response(items[-1])):
            return "validating"
    return "generating" if present else "accepted"


def _response(value) -> bool:
    return (isinstance(value, dict) and isinstance(value.get("text"), str)
            and value.get("stop") in ("stop", "tools", "length"))


def _error(source) -> dict:
    code = source.get("code")
    if not isinstance(code, str) or not code:
        raise snapshot.corrupt()
    message = source.get("message", code)
    if not isinstance(message, str):
        raise snapshot.corrupt()
    error = {"code": code, "message": message}
    if "details" in source:
        error["details"] = _copy(source["details"])
    return error


def _copy(value):
    try:
        return clone(value)
    except (TypeError, ValueError, OverflowError):
        raise snapshot.corrupt() from None
