"""Usage statistics: per-attempt metrics over one fixed records snapshot.

Every number comes from the original attempts' field-by-field confirmation
(usage-statistics contract): `observed` sums what was reported, `finalAttempts`
counts what was finally confirmed, and a field never reported stays unknown
rather than zero. There is no second ledger, no re-sampling and no
authorization here — the caller fixes the snapshot and checks the current read
right around it.

A committed attempt that violates the confirmation constraints (a final
component larger than its final total, a final field with no reported value, a
negative or unsafe integer) is a damaged record. The projection rejects the
whole read as corrupt-session instead of dropping or flagging that attempt:
both alternatives silently change the totals a caller reads, and one conflict
must never leave a smaller total looking complete.
"""

import math

from ...errors import ServiceError
from ...records.checkpoint import INVESTIGATION_PREFIX
from . import snapshot

FIELDS = ("input", "output", "cacheRead", "cacheWrite", "reasoning")
MAX_SAFE_INTEGER = 9007199254740991
_COMPONENTS = (("cacheRead", "input"), ("cacheWrite", "input"),
               ("reasoning", "output"))


def usage_view(records, commit_seq, *, request_id=None, investigation_ref=None) -> dict:
    """Project one usage read: scope, fixed snapshot, totals and three groupings.

    The scope is the whole session by default, one input, or one investigation
    of that input. `byModel`, `byOrigin` and `byPurpose` each partition the
    same attempts, so every grouping sums to the totals and no grouping is
    added to another. The two attribution groupings are separate axes: an
    execution class (`origin`) never implies a sampling role (`purpose`), so a
    caller reads the role split inside one origin instead of deriving it.
    """
    identity = snapshot.identity(records)
    rows = _selected(records, request_id, investigation_ref)
    return {
        "scope": _scope(identity, request_id, investigation_ref),
        "snapshot": {"commitSeq": commit_seq},
        "totals": _aggregate(rows),
        "byModel": _groups(rows, "model"),
        "byOrigin": _groups(rows, "origin"),
        "byPurpose": _groups(rows, "purpose"),
    }


def _scope(identity, request_id, investigation_ref) -> dict:
    """The scope one read actually covered, without widening it."""
    scope = {"channel": identity["channel"], "sessionId": identity["sessionId"]}
    if request_id is not None:
        scope["requestId"] = request_id
    if investigation_ref is not None:
        scope["investigationRef"] = investigation_ref
    return scope


def _check_scope(request_id, investigation_ref) -> None:
    """Refuse an unusable scope pair: an investigation needs its input."""
    for value in (request_id, investigation_ref):
        if value is not None and (not isinstance(value, str) or not value):
            raise ServiceError("invalid-usage-scope", 400)
    if request_id is None and investigation_ref is not None:
        raise ServiceError("invalid-usage-scope", 400)


def _selected(records, request_id, investigation_ref) -> list:
    """The committed attempts one scope covers, each original attempt once."""
    _check_scope(request_id, investigation_ref)
    rows = _rows(records)
    if request_id is None:
        return rows
    item = snapshot.inputs(records).get(request_id)
    if item is None:
        raise ServiceError("usage-scope-not-found", 404)
    if investigation_ref is None:
        return _in_input(records, rows, item, request_id)
    return _in_investigation(records, rows, request_id, investigation_ref)


def _rows(records) -> list:
    """Every committed attempt with its frozen request, values and final fields."""
    requests = snapshot.requests(records)
    rows = []
    for ref, items in snapshot.attempts(records).items():
        request = requests.get(ref)
        if request is None:
            raise snapshot.corrupt()
        snapshot.checked_owner(records, requests, request)
        for attempt in items:
            rows.append((request, *_checked(attempt)))
    return rows


def _checked(attempt) -> tuple:
    """One attempt's reported values and finally confirmed fields.

    ``cancelled`` is the settled in-turn interrupt. Observed usage and final
    fields stay in the totals; cancellation itself does not add an incomplete
    attempt when both totals were already confirmed. Only the cross-field
    constraints a committed attempt must already satisfy are checked: a final
    component depends on its final total and never exceeds it, and a
    confirmation cannot exist without the reported value it confirms.
    Temporary values may still be corrected by a later snapshot, so they are
    not compared here.
    """
    if attempt.get("status") not in ("pending", "succeeded", "failed",
                                     "cancelled"):
        raise snapshot.corrupt()
    values = _values(attempt.get("usage"))
    final = _final(attempt.get("finalFields"), values)
    for part, total in _COMPONENTS:
        if part in final and (total not in final or values[part] > values[total]):
            raise snapshot.corrupt()
    return values, final


def _values(usage) -> dict:
    """The reported metrics of one attempt; missing fields stay unknown."""
    if usage is None:
        return {}
    if not isinstance(usage, dict) or set(usage) - set(FIELDS):
        raise snapshot.corrupt()
    values = {}
    for field, value in usage.items():
        if not _metric(value):
            raise snapshot.corrupt()
        values[field] = int(value)
    return values


def _metric(value) -> bool:
    """Whether one reported metric is a non-negative safe integer (1.0 equals 1)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    if isinstance(value, float) and not math.isfinite(value):
        return False
    return value == int(value) and 0 <= value <= MAX_SAFE_INTEGER


def _final(value, values) -> frozenset:
    """The finally confirmed fields of one attempt, each with a reported value.

    An attempt record without `finalFields` confirmed nothing: the field is the
    set of confirmations an update carried, and its absence adds none.
    """
    if value is None:
        return frozenset()
    if not isinstance(value, list):
        raise snapshot.corrupt()
    if any(not isinstance(field, str) or field not in values for field in value):
        raise snapshot.corrupt()
    return frozenset(value)


def _in_input(records, rows, item, request_id) -> list:
    """Rows of one input: its own execution plus the turn it is bound to.

    Input views may overlap when one turn carries several inputs, so a caller
    never adds two input subtotals to get a session total.
    """
    status = item.get("status")
    turn_id = item.get("turnId")
    if turn_id is not None and not isinstance(turn_id, str):
        raise snapshot.corrupt()
    # Pending names its target turn but has not joined that execution.
    # Discarded before claim may keep the turn id and still includes nothing.
    if status == "pending":
        if not turn_id:
            raise snapshot.corrupt()
        return []
    if status in ("queued", "discarded"):
        if status == "discarded" and (turn_id is not None or item.get("interrupt") is not None) and not turn_id:
            raise snapshot.corrupt()
        return []
    submissions = {request_id}
    if turn_id is not None:
        turn = snapshot.turns(records).get(turn_id)
        canonical = turn.get("requestId") if turn is not None else None
        if not isinstance(canonical, str) or not canonical:
            raise snapshot.corrupt()
        submissions.add(canonical)
    requests = snapshot.requests(records)
    selected = []
    for row in rows:
        owner = snapshot.owner(requests, row[0])
        # A manual summary names an operation, never this input — including
        # when the operation id equals the input's request id.
        if "submissionId" not in owner:
            continue
        # Shared main-turn inputs also share descendants with separate turns:
        # those frozen requests retain the canonical submission, not the steer.
        if (owner["submissionId"] in submissions
                or turn_id is not None and owner["turnId"] == turn_id):
            selected.append(row)
    return selected


def _in_investigation(records, rows, request_id, investigation_ref) -> list:
    """Rows of one investigation root and the supervised descendants it owns.

    The root must be a conversation of this input's own turn with no parent of
    its own: a local investigation name, an internal child key or another
    input's conversation is not a query alias.
    """
    if not investigation_ref.startswith(INVESTIGATION_PREFIX):
        raise ServiceError("usage-scope-not-found", 404)
    conversations = snapshot.conversations(records)
    root = conversations.get(investigation_ref)
    if root is None or root.get("parent") is not None:
        raise ServiceError("usage-scope-not-found", 404)
    if records.get(investigation_ref) is not root:
        raise snapshot.corrupt()
    if not _owned(snapshot.turns(records), root, request_id):
        raise ServiceError("usage-scope-not-found", 404)
    snapshot.checked_conversation(records, investigation_ref, request_id)
    members = _members(conversations, investigation_ref)
    requests = snapshot.requests(records)
    selected = []
    for row in rows:
        owner = snapshot.owner(requests, row[0])
        if "submissionId" not in owner:
            continue
        if (owner["conversationKey"] in members
                and owner["submissionId"] == request_id):
            selected.append(row)
    return selected


def _owned(turns, conversation, request_id) -> bool:
    """Whether one conversation belongs to the input that opened its turn."""
    turn_id = conversation.get("turnId")
    if not isinstance(turn_id, str) or not turn_id:
        raise snapshot.corrupt()
    turn = turns.get(turn_id)
    if turn is None or not isinstance(turn.get("requestId"), str):
        raise snapshot.corrupt()
    return turn["requestId"] == request_id


def _members(conversations, root_key) -> set:
    """Logical conversation keys under one root's frozen supervision links.

    A recovered root can replace its conversationId under the same scoped key.
    Original child parent keys and original requests keep that logical scope.
    Counted requests' reference closures were validated before selection.
    """
    children = {}
    for key, record in conversations.items():
        parent = record.get("parent")
        if (isinstance(parent, dict)
                and isinstance(parent.get("conversationKey"), str)):
            children.setdefault(parent["conversationKey"], []).append(key)
    members = set()
    pending = [root_key]
    while pending:
        key = pending.pop()
        if key in members:
            continue
        members.add(key)
        pending.extend(children.get(key, ()))
    return members


def _aggregate(rows) -> dict:
    """The statistical value of one group of attempts."""
    tokens = {field: _metric_value(rows, field) for field in FIELDS}
    incomplete = sum(not {"input", "output"} <= final for _, _, final in rows)
    tokens["total"] = None if incomplete else _add(
        [tokens["input"]["observed"], tokens["output"]["observed"]])
    return {"attempts": len(rows), "incompleteAttempts": incomplete,
            "tokens": tokens, "cache": _cache(rows, tokens)}


def _metric_value(rows, field) -> dict:
    """Coverage of one metric: observed sum, how many reported and confirmed it."""
    reported = [values[field] for _, values, _ in rows if field in values]
    return {"observed": _add(reported) if reported or not rows else None,
            "reportedAttempts": len(reported),
            "finalAttempts": sum(field in final for _, _, final in rows)}


def _cache(rows, tokens) -> dict:
    """Cache hit rate and coverage over the attempts that finally confirm both."""
    eligible = [(values, final) for _, values, final in rows
                if {"input", "cacheRead"} <= final]
    inputs = _add([values["input"] for values, _ in eligible])
    hits = _add([values["cacheRead"] for values, _ in eligible])
    every_input = tokens["input"]["finalAttempts"] == len(rows)
    every_read = tokens["cacheRead"]["finalAttempts"] == len(rows)
    total_input = tokens["input"]["observed"]
    return {
        "eligibleAttempts": len(eligible),
        "eligibleInputTokens": inputs,
        "hitTokens": hits,
        "hitRate": hits / inputs if inputs else None,
        "attemptCoverage": len(eligible) / len(rows) if rows else None,
        "inputCoverage": inputs / total_input if every_input and total_input else None,
        "nonReadInputTokens": _add([values["input"] - values["cacheRead"]
                                    for _, values, _ in rows])
        if every_input and every_read else None,
    }


def _groups(rows, field) -> list:
    """Attempts partitioned by one frozen request attribute, in UTF-8 byte order."""
    groups = {}
    for row in rows:
        key = row[0].get(field)
        if not isinstance(key, str) or not key:
            raise snapshot.corrupt()
        groups.setdefault(key, []).append(row)
    return [{field: key, "usage": _aggregate(groups[key])}
            for key in sorted(groups, key=lambda value: value.encode("utf-8"))]


def _add(values) -> int:
    """Sum metrics without leaving the exact safe-integer range."""
    total = sum(values)
    if not 0 <= total <= MAX_SAFE_INTEGER:
        raise ServiceError("usage-overflow", 503)
    return total
