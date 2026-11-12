"""Fixed branch activity with current metadata read qualification."""

import copy

from ..core.surface import session_activity, snapshot
from ..errors import ServiceError
from ..util.json_copy import clone
from . import request_material
from .fact_read import MaterialRead
from .usage import (_authorize_metadata_read, _metadata_open,
                    _metadata_owner)


def read(session, *, conversation_id=None, branch_id=None, head=None) -> dict:
    """Capture facts and local drivers together before any host callback."""
    _metadata_open(session)
    if session.kind in ("generation", "loop") and (
            branch_id is not None or head is not None):
        raise ServiceError("unsupported-capability", 400)
    conversation_id, branch_id, head = copy.deepcopy(
        (conversation_id, branch_id, head))
    view = session._history_snapshot(branch_id=branch_id, head=head)
    runtime = _runtime(session, view.records)
    owner = _metadata_owner(view.records)
    _authorize_metadata_read(session, owner)
    result = session_activity(view.records, view.until_commit, runtime=runtime,
                              conversation_id=conversation_id)
    _authorize_partials(session, result, owner)
    _authorize_metadata_read(session, owner)
    return result


def _authorize_partials(session, result, owner) -> None:
    """Per-item current authorization of the drafts this read delivers.

    A live draft is process state, so its material closure reads the current
    journal boundary — an explicit old-head activity read must not fail
    because the streaming request committed after that head.
    """
    partials = result.get("partials")
    if not partials:
        return
    commit_seq = session._journal.seq
    physical = session._journal.snapshot(until_seq=commit_seq)
    material = MaterialRead(session, owner, physical)
    for preview in partials:
        request_material.authorize_preview(session, preview["requestRef"],
                                           commit_seq, physical, owner,
                                           material)


def _runtime(session, records) -> dict:
    """Copy exact active identities; committed running alone proves no driver."""
    attempts = snapshot.attempts(records)
    active_requests = []
    for ref, items in attempts.items():
        current = items[-1]
        observed = session._attempt_observations.get((ref, current["number"]))
        if (current.get("status") == "pending"
                and observed is not None and observed.active):
            active_requests.append(ref)

    turns = snapshot.turns(records)
    conversations = snapshot.conversations(records)
    active_turns = []
    for key, conversation in conversations.items():
        if key == "conversation:main":
            # Only the canonical opening input owns the main driver. Claimed
            # steer members share its turn but have no driving task of their own.
            if (session.conversation is None
                    or session.conversation.get("conversationId")
                    != conversation["conversationId"]):
                continue
            for record in snapshot.inputs(records).values():
                turn = turns.get(record.get("turnId"))
                if (turn is not None
                        and turn.get("requestId") == record["requestId"]
                        and _owner_live(session, turn)):
                    active_turns.append(turn["turnId"])
            continue
        turn = turns.get(conversation.get("turnId"))
        current = session._turns.get(conversation.get("turnId"))
        if (turn is None or turn.get("status") != "running"
                or current is None or current.get("status") != "running"):
            continue
        if conversation.get("parent") is None:
            carrier = session._investigations.get(key)
            live = carrier is not None and _owner_live(session, turn)
        else:
            carrier = session._children.get(key)
            live = (carrier is not None and carrier.task is not None
                    and not carrier.task.done())
        if (live and carrier.turn_id == turn["turnId"]
                and carrier.conversation.get("conversationId")
                == conversation["conversationId"]
                and carrier.conversation.get("key") == key):
            active_turns.append(turn["turnId"])
    return {"active_requests": active_requests,
            "active_tool_calls": list(session._active_tool_calls),
            "active_turns": active_turns,
            "partials": _preview_runtime(session, records)}


def _preview_runtime(session, records) -> list:
    """The preview drafts this process still holds at this boundary.

    Retention is the holding handle's own qualification; the pure projection
    then binds each entry to its committed attempt and owner identities.
    """
    if not session._attempt_observations:
        return []
    attempts = snapshot.attempts(records)
    partials = []
    for (ref, number), observed in session._attempt_observations.items():
        if observed.discarded or not observed.preview:
            continue
        items = attempts.get(ref)
        if not items or items[-1]["number"] != number:
            continue
        partials.append({"requestRef": ref, "attempt": number,
                         "blocks": clone(observed.preview)})
    return partials


def _owner_live(session, turn) -> bool:
    submission = session._submissions.get(turn.get("requestId"))
    current = session._turns.get(turn["turnId"])
    return (turn.get("status") == "running"
            and current is not None and current.get("status") == "running"
            and current.get("requestId") == turn.get("requestId")
            and submission is not None
            and submission._task is not None and not submission._task.done())
