"""Main conversation: persistent record, physical message history, turn records."""

from ...errors import ServiceError
from ...util.ids import new_ref
from ...util.time import now
from ..context import init_message

RECORD_KEY = "conversation:main"
_PREFIX_INDEX = 0


def message_key(conversation_id: str, index: int) -> str:
    """Return the journal key of one physically ordered conversation message."""
    return f"message:{conversation_id}:{index}"


def init_changes(instructions: str) -> list[dict]:
    """Build the batch creating the main conversation with its prefix message.

    The prefix is the physical message at index 0: the guard fence plus the
    declared instructions, assembled exactly like the generation baseline.
    The record carries its own journal key so message appends bump the right
    conversation even when a session owns several of them.
    """
    conversation_id = new_ref()
    return [
        {"id": RECORD_KEY,
         "value": {"conversationId": conversation_id, "messageCount": 1,
                   "key": RECORD_KEY}},
        {"id": message_key(conversation_id, _PREFIX_INDEX),
         "value": {"index": _PREFIX_INDEX, "role": "system",
                   "content": init_message(instructions)}},
    ]


def new_turn(request_id: str) -> tuple[str, dict]:
    """Build the running turn one input is included into.

    A turn exists only once its work starts: a queued input is a delivery
    fact with no turn, and its turn is created in the batch that includes it.
    """
    turn_id = new_ref()
    value = {"turnId": turn_id, "requestId": request_id,
             "status": "running", "startedAt": now()}
    return turn_id, value


def closed_turn(turn: dict, status: str, *, output=None, code=None,
                details=None, at: str | None = None) -> dict:
    """Close one turn record with its terminal status and outcome.

    The turn owns the terminal: `output` is the business result of a completed
    turn, `code` the stable cause of a failed one and `details` the diagnostic
    that cause allowed. The base fields are rebuilt so a closed record never
    carries an earlier checkpoint's cause; the same holds for its diagnostic,
    which is written only when this terminal has one.
    """
    value = {"turnId": turn["turnId"], "requestId": turn["requestId"],
             "status": status, "startedAt": turn["startedAt"],
             "endedAt": at if at is not None else now()}
    if output is not None:
        value["output"] = output
    if code is not None:
        value["code"] = code
    if details is not None:
        value["details"] = details
    return value


def append_messages(batch, conversation, values) -> dict:
    """Stage consecutive physical message appends plus one final count bump.

    Returns the bumped conversation view. A batch may carry only one
    conversation record (ids stay unique within a journal batch), so several
    appends share a single bump carrying the final count; the bump targets
    the conversation's own journal key, which the record carries.
    """
    for value in values:
        index = conversation["messageCount"]
        batch.append({"id": message_key(conversation["conversationId"], index),
                      "value": {**value, "index": index}})
        conversation = {**conversation, "messageCount": index + 1}
    if values:
        batch.append({"id": conversation["key"], "value": conversation})
    return conversation


def read_messages(records: dict, conversation: dict) -> list[dict]:
    """Collect the committed message list in physical order; gaps are corruption."""
    conversation_id = conversation.get("conversationId")
    count = conversation.get("messageCount")
    if not isinstance(conversation_id, str) or type(count) is not int or count < 1:
        raise ServiceError("corrupt-session", 503)
    messages = []
    for index in range(count):
        message = records.get(message_key(conversation_id, index))
        if not isinstance(message, dict) or message.get("index") != index:
            raise ServiceError("corrupt-session", 503)
        if message.get("kind") == "interrupt" and (
                message.get("role") != "system"
                or records.get(RECORD_KEY, {}).get("conversationId") != conversation_id
                or not isinstance(message.get("requestId"), str)
                or not isinstance(message.get("turnId"), str)):
            raise ServiceError("corrupt-session", 503)
        messages.append(message)
    return messages
