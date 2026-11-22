"""Model input assembly: generation fence and interactive conversation history."""

import re
from pathlib import Path

from ...util.json_copy import clone

_FOUNDATION = Path(__file__).resolve().parent.parent / "prompts" / "foundation"
STOP_NOTE = "停止说明 turnId={turn_id} code={code} stopReceipts={count}"
_STOP_NOTE_ROLE = "system"
_STOP_NOTE_FIELDS = (("{turn_id}", r"\S+"), ("{code}", r".+"),
                     ("{count}", r"\d+"))


def _stop_note_shape() -> re.Pattern:
    """The note's candidate shape, derived from the template it must render."""
    pattern = re.escape(STOP_NOTE)
    for field, capture in _STOP_NOTE_FIELDS:
        pattern = pattern.replace(re.escape(field), f"({capture})", 1)
    return re.compile("^" + pattern + "$")


_STOP_NOTE = _stop_note_shape()


def load_fence() -> str:
    """Return the no-tool L0 fence text read from the packaged prompt asset."""
    return (_FOUNDATION / "baseline.md").read_text(encoding="utf-8").strip()


def init_message(instructions: str) -> str:
    """Assemble the persistent prefix text: guard fence plus declared instructions."""
    system = load_fence()
    if instructions:
        system = system + "\n\n" + instructions
    return system


def build_generation_messages(instructions: str, content: str) -> list[dict]:
    """Assemble the frozen message list for one generation request."""
    return [
        {"role": "system", "content": init_message(instructions)},
        {"role": "user", "content": content},
    ]


def is_interrupt_note(message) -> bool:
    """A persisted in-turn interrupt note.

    It occupies a dense physical slot and is not model input. Recognition is
    the ``kind`` only: the public page checks the fixed sentence, and dropping
    the slot here must not renumber the survivors.
    """
    return isinstance(message, dict) and message.get("kind") == "interrupt"


def without_interrupt_notes(messages):
    """Drop interrupt notes without renumbering survivors.

    Callers that pair by array index must use this same list. The physical
    ``index`` on each survivor stays the journal slot.
    """
    return [message for message in messages if not is_interrupt_note(message)]


def build_interactive_messages(history: list[dict],
                               turns: dict | None = None,
                               calls: dict | None = None) -> list[dict]:
    """Project committed history and, when due, one adjacent stop note.

    `history` physically starts with the prefix system message; the payload
    keeps that prefix exactly once and appends the committed turn messages in
    order, so no caller re-prepends the prefix. Committed bodies are never
    rewritten. Interrupt notes are stored slots, removed before provider
    pairing and before the stop-note splice, so a later one-to-one cursor
    that also drops them stays aligned. When `turns` says the turn immediately
    before the latest one is cancelled and its tool calls are already paired,
    one system note is inserted in that gap. The note is not stored and is
    not an assistant answer: its text is only that turn id, the stop code,
    and how many paired calls carry that code on their committed error with
    an isError receipt. The receipt body is not read, so a JSON details
    receipt counts the same as the plain sentence.
    """
    messages = clone(without_interrupt_notes(history))
    note = _adjacent_stop_note(messages, turns, calls)
    if note is None:
        return messages
    current = _turn_ids(messages)[-1]
    index = next(position for position, message in enumerate(messages)
                 if message.get("turnId") == current)
    messages.insert(index, note)
    return messages


def stop_note(turn_id: str, code: str, count: int) -> dict:
    """The projection-only note injected into one frozen payload.

    It is not a stored message: its text is exactly `STOP_NOTE` rendered from
    the persisted turn facts, so no committed input can read as one.
    """
    return {"role": _STOP_NOTE_ROLE,
            "content": STOP_NOTE.format(turn_id=turn_id, code=code,
                                        count=count)}


def is_stop_explanation(message) -> bool:
    """True for this projection's stop note, never for a stored message.

    Recognition re-renders the note from its captured fields, so only the exact
    text `stop_note` emits matches, and only in the role that projection uses.
    Source binding uses this to ignore the injection instead of counting it as
    another original.
    """
    if not isinstance(message, dict) or message.get("role") != _STOP_NOTE_ROLE:
        return False
    content = message.get("content")
    if not isinstance(content, str):
        return False
    matched = _STOP_NOTE.fullmatch(content)
    if matched is None:
        return False
    return content == stop_note(matched[1], matched[2],
                                int(matched[3]))["content"]


def _turn_ids(messages) -> list[str]:
    """Turn ids in first-seen order, ignoring the unscoped prefix."""
    found = []
    for message in messages:
        turn_id = message.get("turnId") if isinstance(message, dict) else None
        if isinstance(turn_id, str) and turn_id and (
                not found or found[-1] != turn_id):
            found.append(turn_id)
    return found


def _adjacent_stop_note(messages, turns, calls) -> dict | None:
    """The stop note for the cancelled turn directly before the latest one."""
    if not isinstance(turns, dict):
        return None
    turn_ids = _turn_ids(messages)
    if len(turn_ids) < 2:
        return None
    previous = turn_ids[-2]
    record = turns.get(previous)
    if (not isinstance(record, dict) or record.get("status") != "cancelled"
            or record.get("turnId") != previous
            or not _calls_paired(messages, previous)):
        return None
    code = record.get("code")
    if not isinstance(code, str) or code == "":
        code = record["status"]
    return stop_note(previous, code,
                     _stop_receipts(messages, previous, code, calls))


def _calls_paired(messages, turn_id) -> bool:
    """Whether every assistant call of this turn already has a tool message."""
    receipts = set()
    calls = []
    for message in messages:
        if not isinstance(message, dict) or message.get("turnId") != turn_id:
            continue
        if message.get("role") == "tool":
            receipts.update(_identifiers(message, ("callRef", "callId")))
        elif message.get("role") == "assistant":
            declared = message.get("toolCalls")
            if not isinstance(declared, list):
                continue
            for call in declared:
                if isinstance(call, dict):
                    calls.extend(_identifiers(call, ("callRef", "id")))
    return all(ref in receipts for ref in calls)


def _identifiers(record, keys) -> list[str]:
    """The first present string identity of one call or receipt."""
    for key in keys:
        value = record.get(key)
        if isinstance(value, str) and value:
            return [value]
    return []


def _stop_receipts(messages, turn_id, code, calls) -> int:
    """Paired calls whose committed error code is this stop, not the body text.

    `calls` is the persisted call table keyed by callRef. A receipt counts
    only when its tool message is `isError` and that call's `error.code`
    equals the turn's stop code. JSON details and the plain sentence are the
    same fact; a body that merely mentions the code is not.
    """
    if not isinstance(calls, dict):
        return 0
    counted = set()
    for message in messages:
        if (not isinstance(message, dict)
                or message.get("turnId") != turn_id
                or message.get("role") != "tool"
                or message.get("isError") is not True):
            continue
        ref = message.get("callRef")
        record = calls.get(ref) if isinstance(ref, str) else None
        error = record.get("error") if isinstance(record, dict) else None
        if (isinstance(error, dict) and error.get("code") == code
                and ref not in counted):
            counted.add(ref)
    return len(counted)
