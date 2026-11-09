"""Workflow checkpoint record: journal keys, shape, and revision helpers.

The workflow record is the durable anchor of one workflow input: every
`advance` progression re-appends it under the same journal id, so a replay
rebuilds the latest checkpoint and recovery resumes from it.
"""

import re

from ..errors import ServiceError
from ..util.json_copy import clone

WORKFLOW_KEY = "workflow"
INVESTIGATION_PREFIX = "conversation:investigation:"
INVESTIGATION_STATUSES = ("active", "completed", "failed")
_STABLE_KEY = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$")


def _corrupt() -> ServiceError:
    return ServiceError("corrupt-session", 503)


def valid_key(key) -> None:
    """Check one stable workflow key; it addresses journal record ids."""
    if not isinstance(key, str) or _STABLE_KEY.fullmatch(key) is None:
        raise ServiceError("invalid-workflow-call")


def investigation_key(key: str, scope: str = "") -> str:
    """The journal id of one investigation's conversation record.

    A loop round or explicit continuation passes its own scope so equal
    stable keys of different executions do not overwrite one conversation.
    """
    return INVESTIGATION_PREFIX + (scope + ":" if scope else "") + key


def scope_of(workflow: dict) -> str:
    """Prefer a continuation's opaque scope, then a loop round's namespace."""
    scope = workflow.get("scope")
    if scope is not None:
        return scope
    round_number = workflow.get("round")
    return "" if round_number is None else "r" + str(round_number)


def investigation_turns(records, conversation_key, turn_id) -> set[str]:
    """The turns of one submission's scoped logical investigation.

    Recovery may replace its carrier and turn. Original frozen answer requests
    retain both the admitted submission and scoped conversation key, so prior
    attempts/calls still consume this investigation's budget without importing
    ancestor submissions, other stable keys, child, ask or summary work.
    Root workflows, loop rounds and continuations use the same ownership rule.
    """
    turns = {turn_id}
    if (not isinstance(conversation_key, str)
            or not conversation_key.startswith(INVESTIGATION_PREFIX)):
        return turns
    request_id = records.get("turn:" + turn_id, {}).get("requestId")
    for key, request in records.items():
        if not key.startswith("request:") or not isinstance(request, dict):
            continue
        owner = request.get("owner", {})
        if (request.get("origin") in ("investigation", "loop-round")
                and request.get("purpose") == "answer"
                and owner.get("submissionId") == request_id
                and owner.get("conversationKey") == conversation_key
                and isinstance(owner.get("turnId"), str)):
            turns.add(owner["turnId"])
    return turns


def initial_record(state, round_number=None, schedule=None) -> dict:
    """The first checkpoint revision: parsed state, empty progress maps.

    A loop round carries its ordinal and its trusted schedule facts, so an
    advance can read this round's `scheduledAt` and its conversations stay
    addressable beside every other round's.
    """
    record = {"state": clone(state), "saved": {}, "investigations": {}, "requests": {}}
    if round_number is not None:
        record["round"] = round_number
    if schedule is not None:
        record["schedule"] = dict(schedule)
    return record


def callback_view(workflow: dict) -> dict:
    """Copy the ordinary checkpoint for host callbacks, omitting private progress."""
    return clone({key: value for key, value in workflow.items()
                  if key != "progress"})


def with_saved(workflow: dict, value) -> dict:
    """One revision holding the next sequentially keyed phase result."""
    saved = {**workflow["saved"], str(len(workflow["saved"]) + 1): clone(value)}
    return {**workflow, "saved": saved}


def with_investigation(workflow: dict, key: str, entry: dict) -> dict:
    """One revision registering or updating a single investigation entry."""
    investigations = {**workflow["investigations"], key: entry}
    return {**workflow, "investigations": investigations}


def with_investigations(workflow: dict, entries: dict) -> dict:
    """One revision merging several investigation entries at once."""
    investigations = {**workflow["investigations"], **entries}
    return {**workflow, "investigations": investigations}


def bind_input(workflow: dict, request_id: str,
               expected_previous_input: str | None = None) -> dict:
    """Copy checkpoint ownership for a direct cache or explicit continuation.

    A continuation may rebind only the owner selected at its fixed head.
    Legacy checkpoints without ownership stay unstamped on continuation.
    """
    checked_workflow(workflow)
    if not isinstance(request_id, str) or not request_id:
        raise _corrupt()
    bound = clone(workflow)
    if expected_previous_input is not None:
        if "inputRef" not in workflow:
            return bound
        if workflow["inputRef"] != expected_previous_input:
            raise _corrupt()
    elif "inputRef" in workflow and workflow["inputRef"] != request_id:
        raise _corrupt()
    bound["inputRef"] = request_id
    return bound


def with_request(workflow: dict, key: str, text: str, *,
                 response_ref: str | None = None) -> dict:
    """One revision caching direct text and its optional actual request ref."""
    entry = {"status": "completed", "text": text}
    if response_ref is not None:
        if not isinstance(response_ref, str) or not response_ref:
            raise _corrupt()
        entry["responseRef"] = response_ref
    requests = {**workflow["requests"], key: entry}
    return {**workflow, "requests": requests}


def _checked_entry(entry) -> None:
    if not isinstance(entry, dict) or entry.get("status") not in INVESTIGATION_STATUSES:
        raise _corrupt()
    if not isinstance(entry.get("conversationKey"), str):
        raise _corrupt()
    if entry["status"] == "completed" and "candidate" not in entry:
        raise _corrupt()


def checked_workflow(value) -> dict:
    """Validate one replayed workflow record; deviations are corruption."""
    if not isinstance(value, dict):
        raise _corrupt()
    if "inputRef" in value and (not isinstance(value["inputRef"], str)
                                or not value["inputRef"]):
        raise _corrupt()
    for field in ("saved", "investigations", "requests"):
        if not isinstance(value.get(field), dict):
            raise _corrupt()
    for entry in value["investigations"].values():
        _checked_entry(entry)
    for cached in value["requests"].values():
        if (not isinstance(cached, dict) or cached.get("status") != "completed"
                or not isinstance(cached.get("text"), str)):
            raise _corrupt()
    scope = value.get("scope")
    if scope is not None and (not isinstance(scope, str)
                              or len(scope) != 36
                              or _STABLE_KEY.fullmatch(scope) is None):
        raise _corrupt()
    round_number = value.get("round")
    if round_number is not None and (type(round_number) is not int or round_number < 1):
        raise _corrupt()
    schedule = value.get("schedule")
    if schedule is not None and (not isinstance(schedule, dict)
                                 or not isinstance(schedule.get("scheduledAt"), str)):
        raise _corrupt()
    return value
