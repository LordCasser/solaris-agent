"""Claim external next-step inputs into their owning main turn."""

from ..core.conversation import inbox
from ..core.surface import submission_view
from ..errors import ServiceError
from ..util.time import now, parse


def _turn(session, record):
    if not session.interactive or session._closing:
        return None
    turn = session._turns.get(record.get("turnId"))
    if turn is None or turn["status"] != "running":
        return None
    owner = session._inputs.get(turn["requestId"])
    current = session._journal.records.get("current")
    if (owner is None or owner.get("turnId") != turn["turnId"]
            or record.get("branchId") != owner.get("branchId")
            or current is None or current["branchId"] != owner.get("branchId")
            or session._stopped_turn(turn) is not None):
        return None
    return turn


def interrupted(session, record) -> bool:
    """Whether the original main turn lost its eligibility while waiting."""
    return _turn(session, record) is None


def pending(session, record) -> list[dict]:
    """Read the unbound set in the original inputs' admission order."""
    return [item for item in session._inputs.values()
            if item["status"] == "queued"
            and item.get("delivery") == inbox.NEXT_STEP
            and item.get("branchId") == record.get("branchId")]


def stage_fallback(session, batch, record) -> None:
    """After all terminal callbacks, retain this branch's unbound FIFO entries.

    Only revise the delivery target: no clock, message, turn or queue position
    is created. Callers exclude next-step from ordinary discard staging.
    """
    for item in pending(session, record):
        batch.append({"id": "input:" + item["requestId"],
                      "value": {**item, "delivery": inbox.NEXT_TURN}})


def effective_record(session, record) -> dict:
    """Derive a round/tool/join deadline without changing admitted input."""
    turn = session._turns.get(record.get("turnId"), {})
    deadlines = [value for value in (record.get("deadlineAt"),
                                    turn.get("deadlineAt")) if value is not None]
    if not deadlines:
        return record
    return {**record, "deadlineAt": min(deadlines, key=parse)}


def claim(session, record, *, extra=None) -> bool:
    """Commit one pending set and its history, publishing only after append.

    All host time callbacks finish before the current eligibility and pending
    set are read. The remaining staging and append do not invoke host code.
    A deferred end's extra facts join this batch only for valid new entries;
    its receipt allocates before the user messages. Expired-only input leaves
    those facts staged for the caller's original atomic success commit.
    """
    if _turn(session, record) is None or not pending(session, record):
        return False
    at = now()
    turn = _turn(session, record)
    deadline = effective_record(session, record).get("deadlineAt")
    if turn is None:
        return False
    if deadline is not None and parse(deadline) <= parse(at):
        raise ServiceError("deadline")
    marks, entries, discarded = [], [], []
    deadlines = [deadline] if deadline is not None else []
    for item in pending(session, record):
        item_deadline = item.get("deadlineAt")
        if item_deadline is not None and parse(item_deadline) <= parse(at):
            changed = {**item, "status": "discarded", "code": "deadline",
                       "discardedAt": at}
            discarded.append(changed)
        else:
            changed = {**item, "status": "accepted", "delivery": "claimed",
                       "turnId": turn["turnId"]}
            entries.append({"role": "user", "content": item["content"],
                            "turnId": turn["turnId"]})
            if item_deadline is not None:
                deadlines.append(item_deadline)
        marks.append({"id": "input:" + item["requestId"], "value": changed})
    if not marks:
        return False
    if entries and deadlines:
        changed_turn = {**turn, "deadlineAt": min(deadlines, key=parse)}
        marks.append({"id": "turn:" + turn["turnId"], "value": changed_turn})
    batch = []
    conversation = session.conversation
    if entries and extra:
        for change in extra:
            if change["id"] == conversation["key"]:
                conversation = change["value"]
            else:
                batch.append(change)
    inbox.claim(batch, conversation, marks, entries)
    session._append(batch)
    session._apply_batch(batch)
    for item in discarded:
        session._submissions[item["requestId"]]._finish(submission_view(item))
    return bool(entries)


def publish(session, turn) -> None:
    """Settle every already-bound input from the same committed turn."""
    for record in session._inputs.values():
        if record.get("turnId") == turn["turnId"]:
            session._submissions[record["requestId"]]._finish(
                submission_view(record, turn))


def canonical_record(session, record) -> dict:
    """Select the original main input whose handle owns the driving task."""
    turn = session._turns.get(record.get("turnId"))
    if turn is not None:
        return session._inputs[turn["requestId"]]
    return record
