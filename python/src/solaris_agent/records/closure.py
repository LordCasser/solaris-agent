"""Derive closed answer steps from one fixed, ordered record snapshot."""

from ..errors import ServiceError


def closed_step_ends(
        records: dict, conversation_key: str,
        messages: list[dict]) -> tuple[int, ...]:
    """Return physical exclusive ends before the first open assistant step.

    ``records`` retains journal first-insertion order; ``messages`` is the
    checked original history of that same snapshot in physical-index order.
    Turn terminal status is irrelevant: each committed assistant decision
    belongs to its preceding answer request and closes independently.
    """
    answers, pending = _answer_owners(records, conversation_key, messages)
    ends, unpaired = _receipt_ends(messages)
    closed = []
    for message in messages:
        if message["role"] != "assistant":
            continue
        index = message["index"]
        family = answers.get(index)
        if family is None or family in pending or index in unpaired:
            # A prior step's late receipt must not cut across this decision.
            return tuple(end for end in closed if end <= index)
        closed.append(ends[index])
    return tuple(closed)


def _answer_owners(records, conversation_key, messages) -> tuple[dict, set]:
    """Bind assistants while scanning the actual frozen-request write order."""
    conversation_id = records[conversation_key]["conversationId"]
    assistants = {
        f"message:{conversation_id}:{message['index']}": message
        for message in messages if message["role"] == "assistant"
    }
    latest = {}
    families = {}
    answers = {}
    pending = set()
    for key, value in records.items():
        if key.startswith("request:"):
            if value.get("purpose") != "answer":
                continue
            owner = value["owner"]
            if owner.get("conversationKey") != conversation_key:
                continue
            reference = key[len("request:"):]
            # Each preparation position has at most one replacement.
            family = value.get("replaces", reference)
            families[reference] = family
            latest[owner["turnId"]] = family
        elif key.startswith("attempt:"):
            if value["status"] == "pending":
                pending.add(key[len("attempt:"):].rsplit(":", 1)[0])
        elif key in assistants:
            message = assistants[key]
            answers[message["index"]] = latest.get(message["turnId"])
    return answers, {families.get(reference, reference)
                     for reference in pending}


def _receipt_ends(messages) -> tuple[dict, set]:
    """Pair receipts by callRef, checking the original turn and provider id."""
    ends = {}
    calls = {}
    for message in messages:
        if message["role"] == "assistant":
            index = message["index"]
            ends[index] = index + 1
            for call in message.get("toolCalls", ()):
                reference = call["callRef"]
                if reference in calls:
                    raise ServiceError("corrupt-session", 503)
                calls[reference] = (message["turnId"], call["id"], index)
        elif message["role"] == "tool":
            declaration = calls.pop(message["callRef"], None)
            if (declaration is None
                    or declaration[:2] != (message["turnId"],
                                          message["callId"])):
                raise ServiceError("corrupt-session", 503)
            ends[declaration[2]] = message["index"] + 1
    return ends, {declaration[2] for declaration in calls.values()}
