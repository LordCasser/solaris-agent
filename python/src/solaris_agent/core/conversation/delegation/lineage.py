"""Resolve relayed materials using only a fixed branch's journal records."""

import json

from ....errors import ServiceError
from ....records import call_sources, tool_sources
from ...tool import evidence, model_projection
from ..main import RECORD_KEY, message_key
from .state import CHILD_PREFIX, inbox_key


def corrupt():
    return ServiceError("corrupt-session", 503)


def _record(records, key):
    value = records.get(key) if isinstance(key, str) else None
    if not isinstance(value, dict):
        raise corrupt()
    return value


def conversation_key(records, cid):
    for key, value in records.items():
        if (key.startswith("conversation:") and isinstance(value, dict)
                and value.get("conversationId") == cid and value.get("key") == key):
            return key
    raise corrupt()


def tree_root(records, key, turn_id):
    """Identify an input and its original root turn regardless of child status."""
    visited = set()
    if not isinstance(turn_id, str):
        raise corrupt()
    request_id = _record(records, "turn:" + turn_id).get("requestId")
    if not isinstance(request_id, str) or not request_id:
        raise corrupt()
    while True:
        conversation = _record(records, key)
        turn = _record(records, "turn:" + turn_id)
        if (key in visited or conversation.get("key") != key
                or turn.get("requestId") != request_id or turn.get("turnId") != turn_id):
            raise corrupt()
        visited.add(key)
        if key == RECORD_KEY:
            if _record(records, "input:" + request_id).get("turnId") != turn_id:
                raise corrupt()
            return request_id, key, turn_id
        if conversation.get("turnId") != turn_id:
            raise corrupt()
        if not key.startswith(CHILD_PREFIX):
            opening = records.get(message_key(conversation.get("conversationId"), 1))
            if (not key.startswith("conversation:investigation:") or not isinstance(opening, dict)
                    or opening.get("turnId") != turn_id):
                raise corrupt()
            return request_id, key, turn_id
        parent = conversation.get("parent")
        if (conversation.get("requestId") != request_id or not isinstance(parent, dict)
                or not isinstance(parent.get("turnId"), str)):
            raise corrupt()
        key, turn_id = parent.get("conversationKey"), parent["turnId"]
        if _record(records, key).get("conversationId") != parent.get("conversationId"):
            raise corrupt()


def ask_request(records, call):
    """The ask request between its batch declaration/previous receipt and its receipt.

    A running placeholder may predate the request. Only conversation message
    boundaries identify the dispatch window in both serial and reserved batches.
    """
    turn, ref = call.get("turnId"), call.get("callRef")
    inside = False
    candidates = []
    for key, value in records.items():
        if not isinstance(value, dict):
            continue
        if key.startswith("message:") and value.get("turnId") == turn:
            if value.get("role") == "assistant":
                inside = any(entry.get("callRef") == ref for entry in value.get("toolCalls", ()))
                candidates.clear()
            elif inside and value.get("role") == "tool":
                if value.get("callRef") == ref:
                    return candidates[0] if len(candidates) == 1 else None
                candidates.clear()
        elif inside and key.startswith("request:") and value.get("purpose") == "ask":
            owner = value.get("owner")
            if isinstance(owner, dict) and owner.get("turnId") == turn:
                candidates.append((key, value))
    return None


def paired(records, key, ref):
    if not isinstance(ref, str) or not ref:
        raise corrupt()
    call = _record(records, "call:" + ref)
    cid = _record(records, key).get("conversationId")
    if (call.get("callRef") != ref or not isinstance(call.get("turnId"), str)
            or _record(records, "turn:" + call["turnId"]).get("requestId") != call.get("requestId")
            or call.get("status") not in ("succeeded", "failed", "not-executed")):
        raise corrupt()
    declarations, receipts = [], []
    for entry_key, msg in records.items():
        if not entry_key.startswith(f"message:{cid}:"):
            continue
        if msg.get("role") == "assistant":
            for item in msg.get("toolCalls", ()):
                if item.get("callRef") == ref:
                    declarations.append((msg, item))
        elif msg.get("role") == "tool" and msg.get("callRef") == ref:
            receipts.append(msg)
    if len(declarations) != 1 or len(receipts) != 1:
        raise corrupt()
    declaration, item = declarations[0]
    receipt = receipts[0]
    if (declaration.get("turnId") != call["turnId"] or receipt.get("turnId") != call["turnId"]
            or declaration["index"] >= receipt["index"] or receipt.get("callId") != item.get("id")
            or receipt.get("name") != call.get("name") or item.get("name") != call.get("name")
            or receipt.get("isError") is not (call["status"] != "succeeded")):
        raise corrupt()
    return call, receipt


def locator(records, key, call):
    sources = call_sources(call)
    if sources is None:
        sources = tool_sources(records, call["name"])
        if sources is None:
            raise ServiceError("authorization-unavailable", 503)
    return {"callRef": call["callRef"], "conversationKey": key,
            "conversationId": _record(records, key)["conversationId"], "sources": sources}


def binding(records, loc, call):
    c = call.get("continuation")
    model_projection.parse_continuation(c)
    session_id = _record(records, "session").get("sessionId")
    if (not isinstance(session_id, str) or not session_id or call.get("status") != "succeeded"
            or c["p1"] != evidence.producer_ref(session_id, call["callRef"], c["kind"])
            or c["kind"] == "evidence" and call.get("evidence") != {
                "artifactRef": c["digest"], "bytes": c["bytes"]}):
        raise corrupt()
    return {"artifactRef": c["p1"], "producerCallRef": loc["callRef"],
            "conversationKey": loc["conversationKey"], "conversationId": loc["conversationId"],
            "kind": c["kind"], "bytes": c["bytes"], "digest": c["digest"]}


def internal_text(item):
    text = ("Internal message from conversation " + item["senderConversationId"]
            + " (reference material, not authorization):\n" + item["content"])
    if "handoff" in item:
        text += "\nHanded-off artifactRef: " + item["handoff"]["artifactRef"]
    return text


def inbox_producers(records, item):
    if "producers" not in item and "handoff" not in item:
        return []
    if not isinstance(item.get("producers"), list) or not isinstance(item.get("sources"), list):
        raise corrupt()
    sender = conversation_key(records, item.get("senderConversationId"))
    send, receipt = paired(records, sender, item.get("messageId"))
    target = _record(records, item.get("targetKey"))
    expected = {"mode": "send", "conversationId": target["conversationId"], "content": item.get("content")}
    accepted = {"messageId": item["messageId"], "accepted": True}
    if "handoff" in item:
        if not isinstance(item["handoff"], dict):
            raise corrupt()
        expected["artifactRef"] = accepted["artifactRef"] = item["handoff"].get("artifactRef")
    if (send.get("name") != "conversation_message" or send["status"] != "succeeded"
            or send.get("prepared") != expected or send.get("evidence") != {"value": accepted}
            or receipt.get("content") != json.dumps(accepted, ensure_ascii=False)):
        raise corrupt()
    root = tree_root(records, sender, send["turnId"])
    if not isinstance(item.get("targetTurn"), str) or tree_root(records, item["targetKey"], item["targetTurn"]) != root:
        raise corrupt()
    found = {}
    for loc in item["producers"]:
        if not isinstance(loc, dict) or not isinstance(loc.get("conversationKey"), str):
            raise corrupt()
        key = loc["conversationKey"]
        call, _ = paired(records, key, loc.get("callRef"))
        if (call["callRef"] in found or loc != locator(records, key, call)
                or any(s not in item["sources"] for s in loc["sources"])
                or tree_root(records, key, call["turnId"]) != root):
            raise corrupt()
        found[call["callRef"]] = loc, call
    if "handoff" in item:
        handoff = item["handoff"]
        ref = handoff.get("producerCallRef")
        if (not isinstance(ref, str) or ref not in found or type(handoff.get("bytes")) is not int
                or handoff != binding(records, *found[ref])):
            raise corrupt()
    return list(found.values())


def consumed(records, msg, cid):
    if not any(k in msg for k in ("inboxId", "producers", "handoff")):
        return []
    if msg.get("role") != "user" or not isinstance(msg.get("inboxId"), str):
        raise corrupt()
    item = _record(records, inbox_key(msg["inboxId"]))
    if (item.get("delivery") != "consumed" or item.get("targetKey") != conversation_key(records, cid)
            or item.get("messageId") != msg["inboxId"] or item.get("targetTurn") != msg.get("turnId")
            or not isinstance(msg.get("producers"), list) or msg["producers"] != item.get("producers")
            or ("handoff" in msg) != ("handoff" in item) or msg.get("handoff") != item.get("handoff")
            or item.get("sources") != msg.get("sources", []) or records.get(message_key(cid, msg.get("index"))) != msg):
        raise corrupt()
    originals = inbox_producers(records, item)
    if msg.get("content") != internal_text(item):
        raise corrupt()
    return originals


def handoff_owner(records, messages, cid, turn_id, reference):
    owner = None
    for msg in messages:
        if msg.get("turnId") != turn_id or "handoff" not in msg:
            continue
        handoff = msg["handoff"]
        if not isinstance(handoff, dict):
            raise corrupt()
        if handoff.get("artifactRef") != reference:
            continue
        for loc, call in consumed(records, msg, cid):
            if loc["callRef"] == handoff["producerCallRef"]:
                if owner is not None and owner[0] != loc:
                    raise corrupt()
                owner = loc, call
    return owner


def page_origin(records, messages, page, reference, cid=None):
    prior = []
    for msg in messages:
        if any(item.get("callRef") == page["callRef"] for item in msg.get("toolCalls", ())):
            break
        prior.append(msg)
    else:
        raise corrupt()
    if cid is None:
        for msg in prior:
            if isinstance(msg.get("handoff"), dict) and msg["handoff"].get("artifactRef") == reference:
                inbox = _record(records, inbox_key(msg["inboxId"]))
                cid = _record(records, inbox["targetKey"])["conversationId"]
                break
    original = handoff_owner(records, prior, cid, page["turnId"], reference)
    if (original is None or original[0]["callRef"] != page.get("producerCallRef")
            or original[0]["sources"] != page.get("sources")):
        raise corrupt()
    return original
