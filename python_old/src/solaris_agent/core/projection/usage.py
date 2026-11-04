"""Attempt snapshots and read-only usage projection; no cumulative ledger."""
import math

from ...errors import ModelError, ServiceError
from ...config import model_key

FIELDS = ("input", "output", "cacheRead", "cacheWrite", "reasoning")
MAX_INTEGER = 9007199254740991


def merge_usage(previous, final_fields, update, confirmed=()):
    if (not isinstance(update, dict) or set(update) - set(FIELDS)
            or any(type(value) not in (int, float) or value < 0 or value > MAX_INTEGER or not math.isfinite(value) or value != int(value) for value in update.values())
            or not isinstance(confirmed, (list, tuple)) or any(not isinstance(field, str) for field in confirmed)
            or not set(confirmed) <= set(update)):
        raise ModelError("invalid-usage")
    if any(field in update and update[field] != previous[field] for field in final_fields):
        raise ModelError("invalid-usage")
    values = {field: int(value) for field, value in {**previous, **update}.items()}
    final = set(final_fields) | set(confirmed)
    for part, total in (("cacheRead", "input"), ("cacheWrite", "input"), ("reasoning", "output")):
        if part in final and (total not in final or values[part] > values[total]):
            raise ModelError("invalid-usage")
    return values, [field for field in FIELDS if field in final]


def validate_attempt(key, value, previous, requests):
    if (not isinstance(value, dict) or type(value.get("number")) is not int or not 1 <= value["number"] <= MAX_INTEGER
            or key != f"attempt:{value.get('requestRef')}:{value['number']}"
            or type(value.get("recordedAt")) is not int or value["recordedAt"] < 0
            or requests(value.get("requestRef")) is None or "usageFinal" in value
            or not isinstance(value.get("finalFields"), list)):
        raise ServiceError("corrupt-session", 503)
    try:
        merged, final = merge_usage({}, (), value.get("usage"), value["finalFields"])
        if previous is not None:
            if any(previous.get(field) != value.get(field) for field in ("requestRef", "number", "recordedAt")):
                raise ModelError("invalid-usage")
            old_final = previous["finalFields"]
            if not set(old_final) <= set(final) or not set(previous["usage"]) <= set(merged):
                raise ModelError("invalid-usage")
            merge_usage(previous["usage"], old_final, merged, final)
    except (ModelError, TypeError, KeyError):
        raise ServiceError("corrupt-session", 503) from None


def request_by_ref(records, ref):
    key = records.get("@request:" + ref) if isinstance(ref, str) else None
    request = records.get(key) if key else None
    # A malformed request record must look like a missing one, never crash readers.
    return request if isinstance(request, dict) else None


def requests_by_ref(records):
    requests = {}
    for key, value in records.items():
        if key.startswith("request:"):
            if not isinstance(value, dict):
                raise ServiceError("corrupt-session", 503)
            ref = value.get("requestRef")
            if not isinstance(ref, str) or not ref or ref in requests:
                raise ServiceError("corrupt-session", 503)
            requests[ref] = value
    return requests


def _add(values):
    total = sum(int(value) for value in values)
    if not 0 <= total <= MAX_INTEGER:
        raise ServiceError("usage-overflow", 503)
    return total


def aggregate(attempts):
    count = len(attempts)
    metrics = {}
    for field in FIELDS:
        reported = [value["usage"][field] for value in attempts if field in value["usage"]]
        metrics[field] = dict(observed=_add(reported) if reported or not count else None,
                              reportedAttempts=len(reported), finalAttempts=sum(field in value["finalFields"] for value in attempts))
    incomplete = sum(not {"input", "output"} <= set(value["finalFields"]) for value in attempts)
    metrics["total"] = None if incomplete else _add((metrics["input"]["observed"], metrics["output"]["observed"]))
    eligible = [value for value in attempts if {"input", "cacheRead"} <= set(value["finalFields"])]
    input_tokens = _add(value["usage"]["input"] for value in eligible)
    hits = _add(value["usage"]["cacheRead"] for value in eligible)
    all_input = metrics["input"]["finalAttempts"] == count
    all_read = metrics["cacheRead"]["finalAttempts"] == count
    total_input = metrics["input"]["observed"] if all_input else None
    cache = dict(eligibleAttempts=len(eligible), eligibleInputTokens=input_tokens, hitTokens=hits,
                 hitRate=hits/input_tokens if input_tokens else None,
                 attemptCoverage=len(eligible)/count if count else None,
                 inputCoverage=input_tokens/total_input if total_input else None,
                 nonReadInputTokens=_add(value["usage"]["input"]-value["usage"]["cacheRead"] for value in attempts) if all_input and all_read else None)
    return dict(attempts=count, incompleteAttempts=incomplete, tokens=metrics, cache=cache)


def _project(records, seq, request_id=None, investigation_ref=None):
    init = records["init"]
    if (request_id is not None and (not isinstance(request_id, str) or not request_id)
            or investigation_ref is not None and (not isinstance(investigation_ref, str) or not investigation_ref or request_id is None)):
        raise ServiceError("invalid-usage-scope")
    item = records.get("input:" + request_id) if request_id is not None else None
    if request_id is not None and item is None:
        raise ServiceError("usage-scope-not-found", 404)
    conversation = None
    if investigation_ref is not None:
        conversation = records.get(investigation_ref)
        if (init["kind"] not in ("workflow", "loop") or not investigation_ref.startswith("conversation:") or not conversation
                or conversation.get("parent") or conversation.get("ownerSubmissionId") != item["submissionId"]):
            raise ServiceError("usage-scope-not-found", 404)
    ancestors = {}
    tree_membership = {}
    if conversation:
        selected_turn = (conversation["id"], conversation["turn"]["id"])
        for key, value in records.items():
            if key.startswith("conversation:") and value.get("turn"):
                identity = (value["id"], value["turn"]["id"])
                parent = value.get("parent")
                ancestors[identity] = (parent["conversationId"], parent["turnId"]) if parent else None
        tree_membership[selected_turn] = True
    def in_tree(owner):
        current = records["conversation:" + owner["conversationKey"]]
        identity = (current["id"], owner["turnId"])
        path = set()
        while identity is not None and identity not in tree_membership:
            if identity in path or identity not in ancestors:
                raise ServiceError("corrupt-session", 503)
            path.add(identity)
            identity = ancestors[identity]
        included = tree_membership.get(identity, False)
        for identity in path:
            tree_membership[identity] = included
        return included
    requests = requests_by_ref(records)
    origins = {}
    def origin(ref, visiting=None):
        if ref in origins:
            return origins[ref]
        request = requests.get(ref)
        visiting = set() if visiting is None else visiting
        if not request or ref in visiting:
            raise ServiceError("corrupt-session", 503)
        visiting.add(ref)
        model_key(request.get("model"))
        owner = request.get("owner")
        if not isinstance(owner, dict) or not isinstance(owner.get("submissionId"), str) or request.get("purpose") not in ("answer", "summary", "ask"):
            raise ServiceError("corrupt-session", 503)
        if request["purpose"] == "summary":
            source = origin(request.get("summaryFor"), visiting)
            if owner.get("submissionId") != source.get("submissionId") or owner.get("turnId") != source.get("turnId"):
                raise ServiceError("corrupt-session", 503)
        else:
            source = owner
        origins[ref] = source
        return source
    selected = []
    submissions = {value["submissionId"] for key, value in records.items() if key.startswith("input:")}
    by_model, by_purpose = {}, {}
    for key, attempt in records.items():
        if not key.startswith("attempt:"):
            continue
        validate_attempt(key, attempt, None, requests.get)
        request = requests[attempt["requestRef"]]
        owner = origin(attempt["requestRef"])
        if owner["submissionId"] not in submissions:
            raise ServiceError("corrupt-session", 503)
        if item:
            if item.get("delivery") in ("queued", "discarded") and not item.get("turnId"):
                continue
            if owner["submissionId"] != item["submissionId"] and (not item.get("turnId") or owner.get("turnId") != item["turnId"]):
                continue
        if conversation and (not owner.get("conversationKey") or not in_tree(owner)):
            continue
        selected.append(attempt)
        by_model.setdefault(request["model"], []).append(attempt)
        by_purpose.setdefault(request["purpose"], []).append(attempt)
    scope = dict(channel=init["channel"], sessionId=init["sessionId"])
    if request_id is not None:
        scope["requestId"] = request_id
    if investigation_ref is not None:
        scope["investigationRef"] = investigation_ref
    return dict(scope=scope, snapshot=dict(commitSeq=seq), totals=aggregate(selected),
                byModel=[dict(model=key, usage=aggregate(by_model[key])) for key in sorted(by_model, key=lambda key: key.encode("utf-8"))],
                byPurpose=[dict(purpose=key, usage=aggregate(by_purpose[key])) for key in sorted(by_purpose, key=lambda key: key.encode("utf-8"))])


def project(records, seq, request_id=None, investigation_ref=None):
    try:
        return _project(records, seq, request_id, investigation_ref)
    except ServiceError as error:
        if error.code != "invalid-model":
            raise
        raise ServiceError("corrupt-session", 503) from None
    except (KeyError, TypeError, ValueError):
        raise ServiceError("corrupt-session", 503) from None
