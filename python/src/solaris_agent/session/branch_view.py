"""Derive the interactive/workflow summary from committed branch inputs."""

from .status import FINISHED, OPEN_TURNS

KINDS = frozenset(("interactive", "workflow"))


def project(kind, current, inputs, turns) -> dict:
    """Return status, branch identity, and activity for the selected branch.

    Input dictionaries retain their physical first-insertion order when
    records are revised. Filtering that projection by the original branchId
    excludes inherited prefix inputs while preserving each kind's status
    priority. No result is cached or written back to the session.
    """
    if current is None:
        return {"status": "open", "branch": None, "active": False}

    branch_id = current["branchId"]
    records = [record for record in inputs.values()
               if record.get("branchId") == branch_id]
    if kind == "interactive":
        status = _interactive_status(records, turns)
        active = _interactive_active(records, turns)
    else:
        status = _workflow_status(records)
        active = any(record["status"] in ("accepted", "blocked")
                     for record in records)

    return {"status": status,
            "branch": {"branchId": branch_id, "head": current["head"]},
            "active": active}


def _interactive_status(records, turns) -> str:
    """Prefer an open main turn, then its queue, then the latest main turn."""
    latest = None
    for record in records:
        turn = turns.get(record.get("turnId"))
        if turn is None:
            continue
        if turn["status"] in OPEN_TURNS:
            return turn["status"]
        latest = turn
    if any(record["status"] == "queued" for record in records):
        return "queued"
    return latest["status"] if latest is not None else "open"


def _interactive_active(records, turns) -> bool:
    """Open turns and admitted deliveries are active; terminal turns are not."""
    for record in records:
        turn = turns.get(record.get("turnId"))
        if turn is not None and turn["status"] in OPEN_TURNS:
            return True
        if record["status"] == "queued":
            return True
        if record["status"] == "accepted" and turn is None:
            return True
    return False


def _workflow_status(records) -> str:
    """Prefer the earliest unfinished checkpoint, then latest kept input."""
    for record in records:
        if record["status"] not in FINISHED:
            return record["status"]
    for record in reversed(records):
        if record["status"] != "discarded":
            return record["status"]
    return records[-1]["status"] if records else "open"
