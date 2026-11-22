"""Frozen logical model request for one generation submission."""

from ...definitions.provider import model_binding_hash
from ...errors import ServiceError
from ...llm import estimate_input_tokens
from ...util.ids import new_ref
from ...util.json_copy import clone
from ...util.time import now
from .route import FINGERPRINT_FIELD
from .skill_text import projected_input_tokens


def build_request(channel, entry, messages, tools=None, *,
                  origin, purpose, owner, provider=None,
                  binding_hash=None) -> tuple[str, dict]:
    """Resolve sampling limits and freeze the request record.

    Returns the unique request reference and the persisted record value; the
    record is the retry identity, so attempts always reuse its exact payload.
    A declared sampling ceiling never raises the model's own output limit: the
    request takes the smaller of the two. `tools` freezes the effective tool
    schemas of this request; the model cannot execute tools it never received.
    The two attribution axes and the owner freeze with it: `origin` is the
    execution class that initiated the sampling, `purpose` its sampling role
    (a main answer, a summary, an internal ask, or recall synthesis), and
    `owner` the business
    input it belongs to. The axes are independent — an answer, an ask and a
    summary can all run in the same conversation — so the caller states each.
    Private contextBudget freezes the actual payload estimate and this
    binding's window/output/headroom without becoming protocol input.
    ``provider`` freezes the private ``modelBindingHash`` of this pair.
    ``binding_hash`` copies an existing hash instead, which is how a summary
    keeps the source request's binding. Omitting both leaves the field off
    for a fixture that has no provider; production callers pass one of them.
    """
    declared = channel.sampling.get("maxOutputTokens")
    limit = entry["maxOutputTokens"]
    max_output = limit if declared is None else min(declared, limit)
    context_tokens = entry.get("contextTokens")
    record = {
        "model": channel.model,
        "wireModel": entry.get("wireModelId", entry["id"]),
        "maxOutputTokens": max_output,
        "origin": origin,
        "purpose": purpose,
        "owner": owner,
        "messages": clone(messages),
        "frozenAt": now(),
    }
    if binding_hash is not None:
        record[FINGERPRINT_FIELD] = binding_hash
    elif provider is not None:
        record[FINGERPRINT_FIELD] = model_binding_hash(
            channel.model, provider, entry)
    if tools:
        record["tools"] = clone(tools)
    record["contextBudget"] = {
        "contextTokens": context_tokens,
        "reservedOutputTokens": max_output,
        "headroomTokens": 0,
    }
    record["contextBudget"] = reestimate_budget(record)
    return new_ref(), record


def reestimate_budget(request: dict, session=None) -> dict:
    """Keep a frozen request's budget limits and estimate what will be sent.

    A session estimates the outbound projection, skill bodies included.
    Without one, the estimate is the frozen record alone. A compaction
    replacement owns new messages but the source's original window, output
    reservation and headroom. Mark-only revisions do not call this helper;
    they retain the original estimate too.
    """
    return {**request["contextBudget"],
            "estimatedInputTokens": input_estimate(request, session)}


def input_estimate(request: dict, session=None) -> int:
    """The input tokens the send will count for this frozen request.

    With a session this is the outbound projection. Without one it is the
    frozen record itself. Callers that compare `P < B` use this number.
    """
    if session is None:
        return estimate_input_tokens(request)
    return projected_input_tokens(session, request)


def _budget_field(budget, name, fallback):
    """One frozen budget field, or the legacy value when it was not stored."""
    if name in budget:
        return budget[name]
    return fallback


def exceeds_context(request: dict, entry: dict, session=None) -> bool:
    """Report whether a frozen request cannot fit its context window.

    The window, output reservation and headroom are the ones frozen in
    ``contextBudget``, including a null window. A field that record does
    not carry falls back to the catalog entry, the request's
    ``maxOutputTokens``, and a headroom of zero. A null window stays
    unchecked. With a session, the input cost is the outbound projection,
    the same copy dispatch sends. Without one, it is the frozen record
    alone.
    """
    budget = request.get("contextBudget")
    if not isinstance(budget, dict):
        budget = {}
    context = _budget_field(budget, "contextTokens", entry.get("contextTokens"))
    if context is None:
        return False
    reserved = _budget_field(budget, "reservedOutputTokens",
                             request["maxOutputTokens"])
    headroom = _budget_field(budget, "headroomTokens", 0)
    estimate = input_estimate(request, session)
    return estimate + reserved + headroom >= context


_RECALL_LINK_KEYS = {"callRef", "answerRef", "query", "cursor", "status",
                     "next", "cap", "candidates"}
_RECALL_CANDIDATE_KEYS = {"ref", "messageId", "role", "index", "callRef",
                          "responseRef"}
_SAFE_INTEGER = 2**53 - 1


def parse_recall_link(value) -> dict:
    """Strict ``recallFor`` link. Anything else is a damaged session."""
    if not isinstance(value, dict) or set(value) - _RECALL_LINK_KEYS:
        raise ServiceError("corrupt-session", 503)
    call_ref = value.get("callRef")
    answer_ref = value.get("answerRef")
    query = value.get("query")
    if not _nonempty(call_ref) or not _nonempty(answer_ref) or not _nonempty(query):
        raise ServiceError("corrupt-session", 503)
    if "cursor" in value and not _nonempty(value.get("cursor")):
        raise ServiceError("corrupt-session", 503)
    status = value.get("status")
    nxt = value.get("next")
    if status == "partial":
        if (not isinstance(nxt, dict) or set(nxt) != {"query", "cursor"}
                or not _nonempty(nxt.get("query"))
                or not _nonempty(nxt.get("cursor"))):
            raise ServiceError("corrupt-session", 503)
    elif status != "matches" or nxt is not None:
        raise ServiceError("corrupt-session", 503)
    cap = value.get("cap")
    if type(cap) is not int or isinstance(cap, bool) or not 1 <= cap <= _SAFE_INTEGER:
        raise ServiceError("corrupt-session", 503)
    candidates = value.get("candidates")
    if not isinstance(candidates, list) or not candidates:
        raise ServiceError("corrupt-session", 503)
    seen = set()
    for item in candidates:
        _candidate(item, seen)
    return value


def _nonempty(value) -> bool:
    return isinstance(value, str) and bool(value)


def _candidate(item, seen) -> None:
    if not isinstance(item, dict) or set(item) - _RECALL_CANDIDATE_KEYS:
        raise ServiceError("corrupt-session", 503)
    if not _nonempty(item.get("ref")) or not _nonempty(item.get("messageId")):
        raise ServiceError("corrupt-session", 503)
    if item.get("role") not in ("assistant", "tool"):
        raise ServiceError("corrupt-session", 503)
    index = item.get("index")
    if (type(index) is not int or isinstance(index, bool)
            or not 0 <= index <= _SAFE_INTEGER):
        raise ServiceError("corrupt-session", 503)
    if "callRef" in item and not _nonempty(item.get("callRef")):
        raise ServiceError("corrupt-session", 503)
    if "responseRef" in item and not _nonempty(item.get("responseRef")):
        raise ServiceError("corrupt-session", 503)
    if item["ref"] in seen:
        raise ServiceError("corrupt-session", 503)
    seen.add(item["ref"])
