"""Pure, bounded tool facts over an original input's fixed records path.

Scope interpretation uses only committed metadata. Successful outcomes require
an original assistant declaration paired with a successful tool receipt;
evidence alone never establishes success. Values are copied or content-addressed
without parsing raw arguments, reading artifacts or invoking host code.
"""

import hashlib
import re

from ...errors import ServiceError
from ...util.json_copy import clone
from ..tool.evidence import serialize
from . import fact_scope, snapshot

DEFAULT_LIMIT = 50
MAX_LIMIT = 100
INLINE_LIMIT = 8192
_PREPARED_KEYS = ("preparedRef", "bytes")
_EVIDENCE_KEYS = ("artifactRef", "bytes")
_SHA256 = re.compile(r"[0-9a-f]{64}")


def tool_facts(records, commit_seq, *, scope, runtime=None, cursor=0,
               limit=DEFAULT_LIMIT, force_refs=False) -> dict:
    """Return `{untilCommit, items, nextCursor}` with a numeric offset.

    Scope is requestId plus exactly conversationId or investigationRef. Session
    owns branch capture, authorization, opaque cursor binding and total page
    budgeting; force_refs supplies reference-only arguments for that budget.
    """
    if (type(cursor) is not int or cursor < 0
            or type(limit) is not int or not 1 <= limit <= MAX_LIMIT):
        raise ServiceError("invalid-fact-range", 400)
    active = _active(runtime)
    selected = fact_scope.selected_calls(records, scope)
    selected.sort(key=lambda row: row[0]["callRef"].encode("utf-8"))
    facts = [_fact(records, call, cid, root, active, force_refs)
             for call, cid, root in selected]
    page = facts[cursor:cursor + limit]
    return {"untilCommit": commit_seq, "items": page,
            "nextCursor": cursor + limit if len(facts) > cursor + limit else None}


def _active(runtime) -> set:
    value = runtime.get("active_tool_calls", []) if isinstance(runtime, dict) else []
    if (not isinstance(value, list)
            or any(not isinstance(ref, str) or not ref for ref in value)):
        raise ServiceError("invalid-input", 400)
    return set(value)


def _fact(records, call, conversation, investigation_ref, active, force_refs) -> dict:
    """One public fact: original identity, paired outcome and bounded values."""
    item = {"callRef": call["callRef"], "name": _name(call),
            "status": _status(records, call, conversation, active),
            "turnId": call["turnId"], "conversationId": conversation}
    if investigation_ref is not None:
        item["investigationRef"] = investigation_ref
    error = call.get("error")
    if error is not None:
        item["code"] = _error_code(error)
        details = _error_details(error)
        if details is not None:
            item["details"] = details
    prepared = _prepared(call, force_refs)
    if prepared is not None:
        item["prepared"] = prepared
    evidence = _evidence(call)
    if evidence is not None:
        item["evidence"] = evidence
    return item


def _name(call) -> str:
    """The tool identity one committed call names."""
    name = call.get("name")
    if not isinstance(name, str) or not name:
        raise snapshot.corrupt()
    return name


def _error_code(error) -> str:
    """The closing reason a failed or refused call carries."""
    code = error.get("code") if isinstance(error, dict) else None
    if not isinstance(code, str) or not code:
        raise snapshot.corrupt()
    return code


def _error_details(error):
    """Copy a saved diagnostic object; omit it when the call has none.

    A present non-object is a damaged record. An empty object is not a
    diagnostic and is left off the fact, matching a call that never stored one.
    """
    if not isinstance(error, dict) or "details" not in error:
        return None
    details = error.get("details")
    if details is None or details == {}:
        return None
    if not isinstance(details, dict):
        raise snapshot.corrupt()
    return clone(details)


def _status(records, call, conversation, active) -> str:
    """A stored outcome plus actual dispatch and original receipt pairing."""
    paired = _successful_receipt(records, call, conversation)
    has_evidence = _evidence_present(call)
    status = call.get("status")
    if status == "running":
        if call.get("dispatchStarted") is False:
            return "not-executed"
        return "running" if call["callRef"] in active else "unknown"
    if status == "succeeded":
        return "completed" if paired and has_evidence else "unknown"
    if status == "not-executed":
        return "not-executed"
    if status == "failed":
        code = _error_code(call.get("error"))
        if code in ("result-unknown", "stop-unknown"):
            return "unknown"
        return "cancelled" if code == "cancelled" else "failed"
    raise snapshot.corrupt()


def _successful_receipt(records, call, conversation) -> bool:
    """Pair Python's declaration `id` with receipt `callId`, without bodies.

    Missing halves establish no success. Existing halves with contradictory
    producer identity are damaged records, even if another half looks valid.
    """
    ref, turn, name = call["callRef"], call["turnId"], _name(call)
    declarations, receipts = [], []
    for key, message in records.items():
        if not key.startswith("message:"):
            continue
        cid, separator, ordinal = key[len("message:"):].rpartition(":")
        if not isinstance(message, dict):
            raise snapshot.corrupt()
        role = message.get("role")
        if role == "assistant":
            declared = message.get("toolCalls", [])
            if not isinstance(declared, list):
                raise snapshot.corrupt()
            for entry in declared:
                if not isinstance(entry, dict):
                    raise snapshot.corrupt()
                if entry.get("callRef") == ref:
                    declarations.append((cid, ordinal, message, entry))
        elif role == "tool" and message.get("callRef") == ref:
            receipts.append((cid, ordinal, message, message))
    if len(declarations) > 1 or len(receipts) > 1:
        raise snapshot.corrupt()
    for cid, ordinal, message, entry in declarations + receipts:
        if (cid != conversation or message.get("turnId") != turn
                or entry.get("name") != name or not ordinal.isdecimal()
                or type(message.get("index")) is not int
                or message["index"] != int(ordinal) or int(ordinal) < 1):
            raise snapshot.corrupt()
    if declarations:
        provider_id = declarations[0][3].get("id")
        if not isinstance(provider_id, str) or not provider_id:
            raise snapshot.corrupt()
    if receipts:
        receipt = receipts[0][2]
        if (not isinstance(receipt.get("callId"), str) or not receipt["callId"]
                or type(receipt.get("isError")) is not bool):
            raise snapshot.corrupt()
    if not declarations or not receipts:
        return False
    if (provider_id != receipt["callId"]
            or declarations[0][2]["index"] >= receipt["index"]):
        raise snapshot.corrupt()
    return receipt["isError"] is False


def _prepared(call, force_refs) -> dict | None:
    """Bound the original prepared JSON independently of the writer's bound."""
    value = call.get("prepared")
    if value is None:
        return None
    marker = _marker(value, _PREPARED_KEYS, "preparedRef")
    if marker is not None:
        return {"ref": _ref(call["callRef"], "arguments", marker[1], marker[0])}
    data = _stored_bytes(value)
    if force_refs or len(data) > INLINE_LIMIT:
        return {"ref": _ref(call["callRef"], "arguments", len(data),
                            hashlib.sha256(data).hexdigest())}
    return {"value": clone(value)}


def _evidence_present(call) -> bool:
    """Check only the saved container; metadata never traverses its JSON body."""
    saved = call.get("evidence")
    if saved is None:
        return False
    if not isinstance(saved, dict):
        raise snapshot.corrupt()
    if _marker(saved, _EVIDENCE_KEYS, "artifactRef") is not None:
        return True
    if set(saved) != {"value"}:
        raise snapshot.corrupt()
    return True


def _evidence(call) -> dict | None:
    """The result reference and its shard entry; the stored value never rides along."""
    if not _evidence_present(call):
        return None
    saved = call["evidence"]
    marker = _marker(saved, _EVIDENCE_KEYS, "artifactRef")
    if marker is not None:
        return {"ref": _ref(call["callRef"], "evidence", marker[1], marker[0])}
    data = _stored_bytes(saved["value"])
    return {"ref": _ref(call["callRef"], "evidence", len(data),
                        hashlib.sha256(data).hexdigest())}


def _stored_bytes(value) -> bytes:
    """The stored form of one prepared/evidence value: writer canonical bytes."""
    try:
        return serialize(value)
    except (ServiceError, UnicodeError):
        raise snapshot.corrupt() from None


def _marker(value, keys, reference) -> tuple | None:
    """Read one content-addressed marker exactly as the writer shaped it."""
    if not isinstance(value, dict) or set(value) != set(keys):
        return None
    ref = value.get(reference)
    size = value.get("bytes")
    if (not isinstance(ref, str) or _SHA256.fullmatch(ref) is None
            or type(size) is not int or size < 0):
        raise snapshot.corrupt()
    return ref, size


def _ref(call_ref, field, size, digest) -> dict:
    """One value reference: shard-entry identity, byte length, content address."""
    if type(size) is not int or size < 0 or not isinstance(digest, str):
        raise snapshot.corrupt()
    return {"callRef": call_ref, "field": field, "bytes": size, "sha256": digest}
