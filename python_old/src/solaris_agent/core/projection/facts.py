"""Bounded, read-only projections of the original settled tool calls."""
import asyncio
import base64
import hashlib
import json

from ...config import clone
from ...errors import ServiceError


def _bytes(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def value_projection(stored, call, field, force_ref=False):
    source = call.get("prepared") if field == "arguments" else call["evidence"].get("data")
    artifact = call.get("evidence", {}).get("artifact") if field == "evidence" else call.get("preparedArtifact")
    data = None if artifact else _bytes(source)
    if not force_ref and data is not None and len(data) <= min(8192, stored.config["limits"]["maxModelOutputBytes"]):
        return {"value": clone(source)}
    return {"ref": dict(callRef=call["callRef"], field=field,
                        bytes=artifact["bytes"] if artifact else len(data),
                        sha256=artifact["sha256"] if artifact else hashlib.sha256(data).hexdigest())}


def _workflow_scope(stored, principal, ref, request_id):
    item = stored.input(request_id)
    conversation = stored.records.get(ref)
    inherited = None
    if item and item.get("inheritedHead") and isinstance(ref, str):
        inherited = stored.journal.records.indexes.view(item["inheritedHead"]).get(ref)
        if inherited and inherited.get("turn", {}).get("terminal", {}).get("status") != "completed":
            inherited = None
    if (stored.init["kind"] not in ("workflow", "loop") or not item or not isinstance(ref, str)
            or not ref.startswith("conversation:") or not conversation
            or conversation.get("ownerSubmissionId") != item["submissionId"] and not inherited
            or any(principal.get(k) != stored.init["owner"][k] for k in ("id", "namespace"))):
        raise ServiceError("investigation-forbidden", 403)
    return {**inherited, "inheritedHead": item["inheritedHead"]} if inherited else conversation


def _scope(stored, principal, investigation_ref, conversation_id, request_id):
    if (investigation_ref is not None) == (conversation_id is not None):
        raise ServiceError("invalid-fact-scope")
    item = stored.input(request_id)
    if stored.init["kind"] == "interactive" and conversation_id is not None:
        if not item or not isinstance(conversation_id, str):
            raise ServiceError("investigation-forbidden", 403)
        current = stored.records.get("current")
        head = (current["head"] if current and item.get("branchId") == current["branchId"]
                and not item.get("terminal") else item.get("historyHead"))
        version = stored.journal.records.indexes.versions.get(head) if isinstance(head, str) else None
        if not version:
            raise ServiceError("investigation-forbidden", 403)
        records = stored.journal.records.indexes.view(head)
        conversation = next((value for key, value in records.items()
                             if key.startswith("conversation:") and value.get("id") == conversation_id), None)
        if (not conversation or conversation.get("ownerSubmissionId") != item["submissionId"]
                or conversation.get("turn", {}).get("requestId") != request_id
                or any(principal.get(k) != stored.init["owner"][k] for k in ("id", "namespace"))):
            raise ServiceError("investigation-forbidden", 403)
        return item, conversation, records, stored.records["node:" + head]["seq"]
    if stored.init["kind"] in ("workflow", "loop") and investigation_ref is not None:
        conversation = _workflow_scope(stored, principal, investigation_ref, request_id)
        if conversation.get("inheritedHead"):
            records = stored.journal.records.indexes.view(conversation["inheritedHead"])
            max_commit = stored.records["node:" + conversation["inheritedHead"]]["seq"]
        else:
            records = stored.records
            max_commit = stored.journal.seq
        return item, conversation, records, max_commit
    raise ServiceError("invalid-fact-scope")


async def _authorize(stored, principal, conversation, calls):
    # Keep the captured session usable only while this exact stored object is
    # live, including across asynchronous authorization waits.
    await stored._base_read(principal)
    input_record = next((item for item in stored.inputs()
                         if item["submissionId"] == conversation.get("ownerSubmissionId")), None)
    execution = stored.execution_config(input_record) if input_record else stored.config
    sources = [item["source"] for item in execution["knowledge"]]
    configuration_value = execution["configurations"].get(conversation["configurationKey"])
    access = dict(principal=principal, owner=stored.init["owner"], action="read",
                  channel=stored.init["channel"], sources=sorted(set(sources)))
    if configuration_value:
        access["model"] = configuration_value["model"]
    try:
        await stored.server._require(access)
    except ServiceError:
        await stored._base_read(principal)
        raise
    await stored._base_read(principal)
    for call in calls:
        tool = {"name": call["name"]}
        if "prepared" in call or "preparedArtifact" in call:
            tool["arguments"] = await stored.prepared_arguments(call)
        owner_input = next((item for item in stored.inputs() if item["submissionId"] == call["submissionId"]), None)
        spec = stored.tool_spec(call["name"], conversation["configurationKey"], owner_input)
        await stored._base_read(principal)
        try:
            await stored.server._require({**access, "tool": tool,
                                         "sources": sorted(set(sources + (spec["sources"] if spec else [])))})
        except ServiceError:
            await stored._base_read(principal)
            raise
        await stored._base_read(principal)


def _boundary(stored, boundary, maximum):
    boundary = maximum if boundary is None else boundary
    if type(boundary) is not int or not 1 <= boundary <= maximum:
        raise ServiceError("invalid-commit")
    return boundary


def _calls(records, conversation, boundary):
    candidates = records.prefix("call:") if hasattr(records, "prefix") else records.items()
    return sorted((c for k, c in candidates if k.startswith("call:")
                   and c["conversationKey"] == conversation["key"] and c.get("outcome")
                   and c["commitSeq"] <= boundary), key=lambda c: (c["commitSeq"], c["callRef"]))


async def tool_facts(stored, principal, ref, request_id, boundary, limit, max_bytes, cursor, conversation_id=None):
    if type(limit) is not int or not 1 <= limit <= 100 or type(max_bytes) is not int or not 256 <= max_bytes <= 65536:
        raise ServiceError("invalid-fact-range")
    item, conversation, records, maximum = _scope(stored, principal, ref, conversation_id, request_id)
    after = None
    scope = dict(investigationRef=ref) if ref is not None else dict(conversationId=conversation_id)
    if cursor:
        try:
            decoded = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
            if (decoded["sessionId"] != stored.init["sessionId"] or decoded.get("scope") != scope
                    or decoded["requestId"] != request_id or boundary is not None and boundary != decoded["untilCommit"]):
                raise ValueError
            boundary, after = decoded["untilCommit"], decoded["after"]
        except Exception:
            raise ServiceError("invalid-cursor") from None
    boundary = _boundary(stored, boundary, maximum)
    turn_id = conversation.get("turn", {}).get("id")
    calls = _calls(records, conversation, boundary)
    calls = [call for call in calls if call.get("turnId") == turn_id]
    if after is not None:
        positions = [c["callRef"] for c in calls]
        if after not in positions:
            raise ServiceError("invalid-cursor")
        calls = calls[positions.index(after)+1:]
    result = dict(items=[], untilCommit=boundary)
    selected = []
    for call in calls:
        fact = dict(conversationId=conversation["id"], submissionId=call["submissionId"], callRef=call["callRef"],
                    name=call["name"], outcome=call["factStatus"], commitSeq=call["commitSeq"])
        if ref is not None:
            fact["investigationRef"] = ref
        if call.get("reason"):
            fact["code"] = call["reason"]
        if "details" in call:
            fact["details"] = clone(call["details"])
        if "prepared" in call or "preparedArtifact" in call:
            fact["arguments"] = value_projection(stored, call, "arguments")
        if "evidence" in call:
            fact.update(evidence=value_projection(stored, call, "evidence"), isError=call["evidence"]["isError"])
        remaining = len(selected)+1 < len(calls)
        proposed = {"untilCommit": boundary, "items": result["items"]+[fact]}
        if remaining:
            proposed["cursor"] = base64.urlsafe_b64encode(_bytes(dict(sessionId=stored.init["sessionId"], scope=scope, requestId=request_id, untilCommit=boundary, after=call["callRef"]))).decode().rstrip("=")
        if len(_bytes(proposed)) > max_bytes:
            for field in ("arguments", "evidence"):
                if field in fact and "value" in fact[field]:
                    fact[field] = value_projection(stored, call, field, force_ref=True)
        if len(_bytes(proposed)) > max_bytes:
            if not selected:
                raise ServiceError("fact-page-too-small")
            break
        result = proposed
        selected.append(call)
        if len(selected) == limit:
            break
    await _authorize(stored, principal, conversation, selected)
    return clone(result)


async def read_tool_value(stored, principal, ref, request_id, call_ref, field, boundary, offset, max_bytes, conversation_id=None):
    if field not in ("arguments", "evidence") or type(offset) is not int or offset < 0 or type(max_bytes) is not int or not 1 <= max_bytes <= 65536:
        raise ServiceError("invalid-fact-range")
    item, conversation, records, maximum = _scope(stored, principal, ref, conversation_id, request_id)
    calls = _calls(records, conversation, _boundary(stored, boundary, maximum))
    calls = [value for value in calls if value.get("turnId") == conversation.get("turn", {}).get("id")]
    call = next((c for c in calls if c["callRef"] == call_ref), None)
    if not call or (not ("prepared" in call or "preparedArtifact" in call) if field == "arguments" else "evidence" not in call):
        raise ServiceError("investigation-forbidden", 403)
    await _authorize(stored, principal, conversation, [call])
    artifact = call.get("evidence", {}).get("artifact") if field == "evidence" else call.get("preparedArtifact")
    data = await stored.io(asyncio.to_thread(stored.read_artifact, artifact)) if artifact else _bytes(call["prepared"] if field == "arguments" else call["evidence"]["data"])
    if offset > len(data) or offset < len(data) and data[offset] & 0xc0 == 0x80:
        raise ServiceError("invalid-fact-range")
    end = min(len(data), offset+max_bytes)
    while end > offset and end < len(data) and data[end] & 0xc0 == 0x80:
        end -= 1
    if end == offset and offset < len(data):
        raise ServiceError("fact-page-too-small")
    result = dict(text=data[offset:end].decode(), nextOffset=end, done=end == len(data),
                  bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
    await _authorize(stored, principal, conversation, [call])
    return result
