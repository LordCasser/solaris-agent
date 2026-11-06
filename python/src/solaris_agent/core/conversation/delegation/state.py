"""Session-side delegation state: the conversation index and its snapshots."""

from ....errors import ServiceError
from ..main import RECORD_KEY
from . import specs

CHILD_PREFIX = "conversation:child:"
INBOX_PREFIX = "inbox:"
WORKING = "working"


def child_key(turn_id: str, delegation_key: str) -> str:
    """The journal id of one child conversation: parent turn plus stable key."""
    return CHILD_PREFIX + turn_id + ":" + delegation_key


def inbox_key(message_id: str) -> str:
    """The journal id of one internal inbox message; the callRef is stable."""
    return INBOX_PREFIX + message_id


def specs_for(session, generation=0):
    """The delegation system tool specs offered to one conversation."""
    if session.delegation is None:
        return None
    return specs.offer(session.delegation["maxGeneration"], generation)


def conversations(session) -> dict:
    """Index only conversations reachable from one fixed selected path.

    The carriers retain full physical state for allocation. Entries expose the
    selected historical version instead, so an old child id cannot address a
    sibling branch's material or borrow its latest status.
    """
    view = session._history_snapshot()
    index = {}
    if session.interactive:
        index[RECORD_KEY] = _main_entry(session, view)
    workflow = view.records.get("workflow")
    if session.kind in ("workflow", "loop") and workflow is not None:
        for key, entry in workflow["investigations"].items():
            index[entry["conversationKey"]] = _investigation_entry(
                session, key, entry, view)
    for key, record in view.records.items():
        if key.startswith(CHILD_PREFIX):
            carrier = session._children.get(key)
            if carrier is None:
                raise ServiceError("corrupt-session", 503)
            index[key] = _child_entry(carrier, record)
    for key, entry in index.items():
        entry["messages"] = session._history_messages(view, key)
        entry["snapshot"] = view
    return index


def _main_entry(session, view) -> dict:
    status, turn_id = _main_status(view.records)
    conversation = view.records.get(RECORD_KEY)
    if not isinstance(conversation, dict):
        raise ServiceError("corrupt-session", 503)
    return {"key": RECORD_KEY,
            "conversationId": conversation["conversationId"],
            "generation": 0, "status": status, "turn_id": turn_id,
            "carrier": session if session._active is not None else None,
            "source": session.channel, "entry": session.model_entry,
            "provider": session.provider, "parent": None}


def _main_status(records) -> tuple:
    """The selected snapshot's main status; child turns never own it."""
    latest = None
    for key, record in records.items():
        if not key.startswith("input:"):
            continue
        turn = records.get("turn:" + record.get("turnId", ""))
        if turn is None:
            continue
        if turn["status"] in ("running", "blocked"):
            return WORKING, turn["turnId"]
        latest = turn
    if latest is not None:
        return latest["status"], latest["turnId"]
    return WORKING, None


def _investigation_entry(session, key, entry, view) -> dict:
    record_key = entry["conversationKey"]
    conversation = view.records.get(record_key)
    if not isinstance(conversation, dict):
        raise ServiceError("corrupt-session", 503)
    carrier = session._investigations.get(record_key)
    status = entry["status"]
    if status in (WORKING, "active"):
        shown = WORKING
    elif status == "failed" and entry.get("code") == "cancelled":
        shown = "cancelled"
    else:
        shown = status
    configuration, model_entry, provider, _tools = \
        session.configuration(conversation["configuration"])
    return {"key": record_key,
            "conversationId": conversation["conversationId"],
            "generation": 0, "status": shown,
            "turn_id": conversation.get("turnId"),
            "carrier": carrier, "source": configuration, "entry": model_entry,
            "provider": provider, "parent": None}


def _child_entry(carrier, record) -> dict:
    return {"key": record["key"], "conversationId": record["conversationId"],
            "generation": record["generation"],
            "status": record.get("status", WORKING),
            "turn_id": record["turnId"],
            "carrier": carrier, "source": carrier.configuration,
            "entry": carrier.entry, "provider": carrier.provider,
            "parent": record["parent"]["conversationKey"]}


def find(session, conversation_id):
    """The conversation entry carrying one conversationId, when it exists."""
    for entry in conversations(session).values():
        if entry["conversationId"] == conversation_id:
            return entry
    return None


def entry_of(session, carrier):
    """The index entry of one carrier's own conversation."""
    return find(session, carrier.conversation["conversationId"])


def children_of(session, turn_id) -> list:
    """The child carriers created by one conversation turn."""
    return [carrier for carrier in session._children.values()
            if carrier.conversation["parent"]["turnId"] == turn_id]


def working(entry) -> bool:
    """Whether one index entry still describes unfinished work."""
    return entry["status"] == WORKING


def _by_id(index, conversation_id):
    for entry in index.values():
        if entry["conversationId"] == conversation_id:
            return entry
    return None


def _root_key(index, entry) -> str:
    """The root conversation key of one entry, following parent links."""
    while entry["parent"] is not None:
        entry = index.get(entry["parent"])
        if entry is None:
            raise ServiceError("corrupt-session", 503)
    return entry["key"]


def require_same_tree(session, carrier, conversation_id, allow_self=True):
    """Resolve one observable target inside the caller's own conversation tree."""
    index = conversations(session)
    caller = _by_id(index, carrier.conversation["conversationId"])
    target = _by_id(index, conversation_id)
    if target is None or (target is caller and not allow_self):
        raise ServiceError("conversation-forbidden")
    if target is not caller \
            and _root_key(index, target) != _root_key(index, caller):
        raise ServiceError("conversation-forbidden")
    return target


def summary(entry) -> dict:
    """The bounded activity snapshot of one conversation; never its history."""
    messages = entry["messages"]
    return {"conversationId": entry["conversationId"],
            "generation": entry["generation"], "status": entry["status"],
            "activity": _activity(entry),
            "modelCalls": sum(1 for m in messages if m.get("role") == "assistant"),
            "toolCalls": sum(1 for m in messages if m.get("role") == "tool")}


def _activity(entry) -> str:
    """What the conversation is doing right now: tool, model, or terminal."""
    if entry["status"] != WORKING:
        return entry["status"]
    for message in reversed(entry["messages"]):
        if message.get("role") != "assistant" or not message.get("toolCalls"):
            continue
        receipts = {m.get("callRef") for m in entry["messages"]
                    if m.get("role") == "tool"}
        if any(call["callRef"] not in receipts for call in message["toolCalls"]):
            return "tool"
        break
    return "model"


def suspended_wait(session, carrier, turn_id):
    """The trailing admitted observe(wait) call of one conversation, if any.

    New observe records become dispatchStarted=true only when their actual
    wait is admitted, with prepared.wait=true. Dispatch alone never creates
    a suspended wait. Old records without the marker keep their original
    admission meaning; false placeholders are never admitted.
    """
    for message in reversed(carrier._messages):
        if message.get("turnId") != turn_id or message.get("role") != "assistant":
            continue
        if not message.get("toolCalls"):
            continue
        for call in message["toolCalls"]:
            record = session._calls.get(call["callRef"])
            if call["name"] != "conversation_observe" or record is None \
                    or record.get("status") != "running":
                continue
            if "dispatchStarted" in record:
                prepared = record.get("prepared")
                if record["dispatchStarted"] is not True \
                        or not isinstance(prepared, dict) \
                        or prepared.get("wait") is not True:
                    continue
            return record
        return None
    return None
