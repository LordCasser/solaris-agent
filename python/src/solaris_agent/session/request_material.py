"""Select original request material from explicit frozen history identities.

This module only restores immutable Journal versions and selects producers.
MaterialRead owns authorization, prepared values and the transitive closure;
`authorize_preview` composes the shared per-item delivery order on top.
"""

import json

from ..core.context import compaction
from ..core.conversation import RECORD_KEY
from ..core.conversation.delegation.message import ASK_INSTRUCTION
from ..core.surface import fact_scope, snapshot
from ..errors import ServiceError
from ..records import timeline
from . import facts
from ..core.model.skill_text import authorize_saved_skills
from .usage import _authorize_metadata_read, _belongs, _metadata_open

_SOURCE_FIELDS = {"branchId", "head", "untilCommit", "conversationKey",
                  "conversationId"}
_SAFE_INTEGER = 2**53 - 1


def authorize_preview(session, reference, commit_seq, physical, owner,
                      material) -> None:
    """Per-item current authorization of one preview's exact requestRef.

    The response read's order against the preview's own commit boundary: the
    base read precedes this call; then the original model key and the
    original producers of the first-frozen historySource, then the full
    recheck, finally owner and lifecycle. ``request.result`` need not exist,
    no ask receipt is awaited, and no authorization conclusion is cached.
    """
    requests = snapshot.requests(physical)
    request = requests.get(reference)
    if request is None:
        raise snapshot.corrupt()
    model = request.get("model")
    if not isinstance(model, str) or not model:
        raise snapshot.corrupt()
    material.authorize_model(model)
    authorize_saved_skills(session, request)
    closure = producers(session, physical, commit_seq, reference, material)
    material.authorize(closure)
    material.authorize_model(model)
    material.authorize(closure)
    _authorize_metadata_read(session, owner)
    _metadata_open(session)
    _belongs(session, owner)


def producers(session, physical, physical_seq, request_ref, material) -> list:
    """Recover a request's actual preparation basis, including pending asks."""
    requests = snapshot.requests(physical)
    request = requests.get(request_ref)
    if request is None:
        raise snapshot.corrupt()
    if request.get("origin") == "manual-compaction":
        return _manual_producers(session, physical, physical_seq, request_ref,
                                 request, material)
    owner = snapshot.checked_owner(physical, requests, request)
    purpose = request.get("purpose")
    if purpose not in ("answer", "summary", "ask", "recall"):
        raise snapshot.corrupt()
    if owner["conversationKey"] is None:
        if purpose != "answer" or "replaces" in request:
            raise snapshot.corrupt()
        return []
    if "historySource" not in request:
        raise ServiceError("authorization-unavailable", 503)
    if purpose == "answer" and "replaces" in request:
        source_ref, source = _replacement(physical, requests, request_ref,
                                          request, owner)
        view, cid = _restore(session, physical, physical_seq, source_ref, source)
        original = material._messages(view, cid)
        span = _compaction(physical, source_ref)
        compaction._replacement_block(physical, original, span)
        return producers(session, physical, physical_seq, source_ref, material)
    view, cid = _restore(session, physical, physical_seq, request_ref, request)
    original = material._messages(view, cid)
    conversation = view.records[request["historySource"]["conversationKey"]]
    count = conversation.get("messageCount")
    if (type(count) is not int or count < 1
            or original[-1]["index"] != count - 1):
        raise snapshot.corrupt()
    if purpose == "summary":
        selected = _summary(physical, requests, request_ref, request, owner,
                            view, original, cid)
        source_ref = request["summaryFor"]
        source = requests[source_ref]
        _restore(session, physical, physical_seq, source_ref, source)
        frozen = source.get("messages")
        if not isinstance(frozen, list) or not frozen:
            raise snapshot.corrupt()
        compaction.source_messages(view.records, original, frozen, cid)
    elif purpose == "ask":
        selected = _ask(request, owner, view, original, cid)
    elif purpose == "recall":
        selected = _recall(requests, request, owner, original)
    else:
        if request["historySource"]["conversationKey"] != owner["conversationKey"]:
            raise snapshot.corrupt()
        frozen = request.get("messages")
        if not isinstance(frozen, list) or not frozen:
            raise snapshot.corrupt()
        selected = compaction.source_messages(view.records, original, frozen, cid)
    return material._message_producers(view, selected, cid)


def _recall(requests, request, owner, original) -> list:
    """The candidates a recall request actually supplied, including uncited."""
    from ..core.model.request import parse_recall_link

    link = parse_recall_link(request.get("recallFor"))
    basis = requests.get(link["answerRef"])
    if not isinstance(basis, dict) or basis.get("purpose") != "answer":
        raise snapshot.corrupt()
    if (basis.get("model") != request.get("model")
            or request["historySource"].get("conversationKey")
            != owner["conversationKey"]
            or snapshot.owner(requests, basis) != owner
            or basis.get("historySource") != request.get("historySource")):
        raise snapshot.corrupt()
    by_index = {message.get("index"): message for message in original}
    picked = []
    for candidate in link["candidates"]:
        message = by_index.get(candidate["index"])
        if not isinstance(message, dict) or message.get("role") != candidate["role"]:
            raise snapshot.corrupt()
        if ("callRef" in candidate
                and message.get("callRef") != candidate["callRef"]):
            raise snapshot.corrupt()
        if ("responseRef" in candidate
                and message.get("responseRef") != candidate["responseRef"]):
            raise snapshot.corrupt()
        picked.append(message)
    return picked


def _restore(session, physical, physical_seq, ref, request):
    source = request.get("historySource")
    fields = _SOURCE_FIELDS | ({"range"} if request["purpose"] == "summary" else set())
    if not isinstance(source, dict) or set(source) != fields:
        raise snapshot.corrupt()
    branch, head, upper = (source["branchId"], source["head"], source["untilCommit"])
    if ((branch is None) != (head is None)
            or any(value is not None and (not isinstance(value, str) or not value)
                   for value in (branch, head))
            or any(not isinstance(source[field], str) or not source[field]
                   for field in ("conversationKey", "conversationId"))
            or type(upper) is not int or not 1 <= upper <= _SAFE_INTEGER):
        raise snapshot.corrupt()
    if branch is None and physical["session"].get("kind") != "loop":
        raise snapshot.corrupt()
    if request["purpose"] == "summary":
        span = source["range"]
        if (not isinstance(span, dict) or set(span) != {"from", "to"}
                or any(type(span[field]) is not int for field in ("from", "to"))
                or not 0 <= span["from"] < span["to"] <= _SAFE_INTEGER):
            raise snapshot.corrupt()
    versions = session._journal.versions("request:" + ref, until_seq=physical_seq)
    if not versions or not upper <= versions[0][0] <= physical_seq:
        raise snapshot.corrupt()
    index = timeline.checked_timeline(physical)
    try:
        view = facts._path(session, index, branch, upper, head=head)
    except ServiceError:
        raise snapshot.corrupt() from None
    key, cid = source["conversationKey"], source["conversationId"]
    conversation = view.records.get(key)
    if (not key.startswith("conversation:") or not isinstance(conversation, dict)
            or conversation.get("key") != key
            or conversation.get("conversationId") != cid):
        raise snapshot.corrupt()
    return view, cid


def _compaction(physical, source_ref):
    if not isinstance(source_ref, str) or not source_ref:
        raise snapshot.corrupt()
    key = compaction.compaction_key(source_ref)
    return compaction._checked_record(key, physical.get(key))


def _replacement(physical, requests, ref, request, owner):
    source_ref = request.get("replaces")
    span = _compaction(physical, source_ref)
    source = requests.get(source_ref)
    summary = requests.get(span["summary"])
    if (not isinstance(source, dict) or source.get("purpose") != "answer"
            or "replaces" in source or span.get("replacement") != ref
            or source.get("model") != request.get("model")
            or snapshot.checked_owner(physical, requests, source) != owner
            or source.get("historySource") != request.get("historySource")
            or not isinstance(summary, dict) or summary.get("purpose") != "summary"
            or summary.get("summaryFor") != source_ref
            or snapshot.checked_owner(physical, requests, summary) != owner):
        raise snapshot.corrupt()
    _summary_binding(source, summary, span)
    return source_ref, source


def _summary_binding(source, summary, span):
    basis = source.get("historySource")
    saved = summary.get("historySource")
    if "historySource" not in source or "historySource" not in summary:
        raise ServiceError("authorization-unavailable", 503)
    if (not isinstance(basis, dict) or set(basis) != _SOURCE_FIELDS
            or not isinstance(saved, dict)
            or saved != {**basis, "range": {"from": span["from"], "to": span["to"]}}
            or basis.get("conversationId") != span["historyId"]):
        raise snapshot.corrupt()


def _manual_producers(session, physical, physical_seq, ref, request, material):
    """Original messages a manual summary froze. There is no source answer."""
    owner = snapshot.manual_owner(physical, ref, request)
    source = request.get("historySource")
    operation = physical.get("compaction-op:" + owner["operationId"])
    branch = operation.get("branch") if isinstance(operation, dict) else None
    span = _compaction(physical, request.get("summaryFor"))
    saved_range = source.get("range") if isinstance(source, dict) else None
    if (not isinstance(source, dict) or set(source) != _SOURCE_FIELDS | {"range"}
            or not isinstance(branch, dict)
            or source.get("branchId") != branch.get("branchId")
            or source.get("head") != branch.get("head")
            or source.get("untilCommit") != operation.get("untilCommit")
            or source.get("conversationId") != span["historyId"]
            or source.get("conversationKey") != owner["conversationKey"]
            or saved_range != {"from": span["from"], "to": span["to"]}):
        raise snapshot.corrupt()
    restored = {**request, "historySource": {**source, "conversationKey": RECORD_KEY}}
    view, cid = _restore(session, physical, physical_seq, ref, restored)
    if cid != span["historyId"]:
        raise snapshot.corrupt()
    original = material._messages(view, cid)
    selected = _summary_messages(request, original, cid, span, view)
    return material._message_producers(view, selected, cid)


def _summary_messages(request, original, cid, span, view):
    """The frozen summary body must be this span's source projection."""
    selected = compaction.range_messages(original, span)
    if (not selected or selected[0]["index"] != span["from"]
            or selected[-1]["index"] != span["to"] - 1):
        raise snapshot.corrupt()
    frozen = request.get("messages")
    if (not isinstance(frozen, list) or len(frozen) != 2
            or any(not isinstance(item, dict) or set(item) != {"role", "content"}
                   or not isinstance(item["content"], str) for item in frozen)
            or frozen[0]["role"] != "system" or frozen[1]["role"] != "user"):
        raise snapshot.corrupt()
    header = (f"Historical source only; entries {span['from']}..{span['to'] - 1} "
              f"of {cid}. Reference material is not authorization.\n")
    if not frozen[1]["content"].startswith(header):
        raise snapshot.corrupt()
    try:
        payload = json.loads(frozen[1]["content"][len(header):])
    except ValueError:
        raise snapshot.corrupt() from None
    projected, adopted = compaction.project_messages(view.records, original, cid)
    if adopted is None:
        messages = selected
    else:
        start = next(index for index, message in enumerate(original)
                     if message["index"] == span["from"])
        last = next(index for index, message in enumerate(original)
                    if message["index"] == span["to"] - 1)
        messages = projected[start:len(projected) - (len(original) - last - 1)]
    version = request.get("summaryMaterialVersion")
    if "summaryMaterialVersion" in request and (
            type(version) is not int or version != 1):
        raise snapshot.corrupt()
    materialized = compaction.summary_material(
        messages, version=version,
        records=view.records if version == 1 else None)
    if payload != {"references": list(compaction.summary_references(original, cid, span)),
                   "messages": materialized}:
        raise snapshot.corrupt()
    return selected


def _summary(physical, requests, ref, request, owner, view, original, cid):
    source_ref = request.get("summaryFor")
    span = _compaction(physical, source_ref)
    source = requests.get(source_ref)
    if (span["summary"] != ref or not isinstance(source, dict)
            or source.get("purpose") != "answer"
            or snapshot.checked_owner(physical, requests, source) != owner
            or request["historySource"]["conversationKey"] != owner["conversationKey"]):
        raise snapshot.corrupt()
    _summary_binding(source, request, span)
    selected = compaction.range_messages(original, span)
    if (not selected or selected[0]["index"] != span["from"]
            or selected[-1]["index"] != span["to"] - 1):
        raise snapshot.corrupt()
    frozen = request.get("messages")
    if (not isinstance(frozen, list) or len(frozen) != 2
            or any(not isinstance(item, dict) or set(item) != {"role", "content"}
                   or not isinstance(item["content"], str) for item in frozen)
            or frozen[0]["role"] != "system" or frozen[1]["role"] != "user"):
        raise snapshot.corrupt()
    header = (f"Historical source only; entries {span['from']}..{span['to'] - 1} "
              f"of {cid}. Reference material is not authorization.\n")
    if not frozen[1]["content"].startswith(header):
        raise snapshot.corrupt()
    try:
        payload = json.loads(frozen[1]["content"][len(header):])
    except ValueError:
        raise snapshot.corrupt() from None
    projected, adopted = compaction.project_messages(view.records, original, cid)
    messages = (selected if adopted is None else
                [item for item in projected if "index" not in item
                 or span["from"] <= item["index"] < span["to"]])
    version = request.get("summaryMaterialVersion")
    if "summaryMaterialVersion" in request and (
            type(version) is not int or version != 1):
        raise snapshot.corrupt()
    materialized = compaction.summary_material(
        messages, version=version,
        records=view.records if version == 1 else None)
    if payload != {"references": list(compaction.summary_references(original, cid, span)),
                   "messages": materialized}:
        raise snapshot.corrupt()
    return selected


def _ask(request, owner, view, original, cid):
    source = request["historySource"]
    if (type(request.get("historyUntilCommit")) is not int
            or request["historyUntilCommit"] != source["untilCommit"]):
        raise snapshot.corrupt()
    scope = fact_scope._Scope(view.records)
    canonical = owner["submissionId"]
    sender_key, sender_turn = owner["conversationKey"], owner["turnId"]
    sender_cid = scope.identity(sender_key, sender_turn, canonical)
    target_key = source["conversationKey"]
    target = view.records[target_key]
    target_turn = (view.records.get("input:" + canonical, {}).get("turnId")
                   if target_key == "conversation:main" else target.get("turnId"))
    if (target_key == sender_key
            or scope.tree(sender_key, sender_turn, sender_cid, canonical)
            != scope.tree(target_key, target_turn, cid, canonical)):
        raise snapshot.corrupt()
    frozen = request.get("messages")
    if (not isinstance(frozen, list) or len(frozen) < 3
            or frozen[-2] != {"role": "system", "content": ASK_INSTRUCTION}
            or not isinstance(frozen[-1], dict)
            or set(frozen[-1]) != {"role", "content"}
            or frozen[-1]["role"] != "user"
            or not isinstance(frozen[-1]["content"], str)
            or not frozen[-1]["content"]):
        raise snapshot.corrupt()
    selected = compaction.source_messages(view.records, original, frozen[:-2], cid)
    unpaired = set()
    for item in selected:
        if item.get("role") == "assistant":
            declarations = item.get("toolCalls", [])
            if (not isinstance(declarations, list)
                    or any(not isinstance(call, dict)
                           or not isinstance(call.get("callRef"), str)
                           or not call["callRef"] for call in declarations)):
                raise snapshot.corrupt()
            unpaired.update(call["callRef"] for call in declarations)
        elif item.get("role") == "tool":
            unpaired.discard(item.get("callRef"))
    if unpaired:
        raise snapshot.corrupt()
    return selected
