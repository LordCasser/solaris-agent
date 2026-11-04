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

    A loop round passes its own scope so equal stable keys of different
    rounds address different conversations instead of overwriting one record.
    """
    return INVESTIGATION_PREFIX + (scope + ":" if scope else "") + key


def scope_of(workflow: dict) -> str:
    """The journal-id scope of one round; a plain workflow has none."""
    round_number = workflow.get("round")
    return "" if round_number is None else "r" + str(round_number)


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


def with_request(workflow: dict, key: str, text: str) -> dict:
    """One revision caching a completed direct request under its stable key."""
    requests = {**workflow["requests"], key: {"status": "completed", "text": text}}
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
    for field in ("saved", "investigations", "requests"):
        if not isinstance(value.get(field), dict):
            raise _corrupt()
    for entry in value["investigations"].values():
        _checked_entry(entry)
    for cached in value["requests"].values():
        if (not isinstance(cached, dict) or cached.get("status") != "completed"
                or not isinstance(cached.get("text"), str)):
            raise _corrupt()
    round_number = value.get("round")
    if round_number is not None and (type(round_number) is not int or round_number < 1):
        raise _corrupt()
    schedule = value.get("schedule")
    if schedule is not None and (not isinstance(schedule, dict)
                                 or not isinstance(schedule.get("scheduledAt"), str)):
        raise _corrupt()
    return value
