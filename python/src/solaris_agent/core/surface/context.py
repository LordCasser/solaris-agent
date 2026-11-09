"""Numeric context budget from one original frozen request, without body reads."""

import math

from ...errors import ServiceError
from . import snapshot

_MAX_SAFE_INTEGER = 9007199254740991
_BUDGET_FIELDS = ("contextTokens", "estimatedInputTokens",
                  "reservedOutputTokens", "headroomTokens")


def context_budget(records, commit_seq, request_ref) -> dict:
    """Project selected request metadata and validate its frozen owner closure."""
    identity = snapshot.identity(records)
    requests = snapshot.requests(records)
    request = requests.get(request_ref)
    if request is None:
        raise ServiceError("request-not-found", 404)
    snapshot.checked_owner(records, requests, request)
    model = request.get("model")
    if not isinstance(model, str) or not model:
        raise snapshot.corrupt()
    output = request.get("maxOutputTokens")
    if output is not None:
        output = _integer(output, positive=True)
    values = dict.fromkeys(_BUDGET_FIELDS)
    budget = request.get("contextBudget")
    if budget is not None:
        if not isinstance(budget, dict):
            raise snapshot.corrupt()
        for field in _BUDGET_FIELDS:
            value = budget.get(field)
            if value is not None:
                values[field] = _integer(
                    value, positive=field in ("contextTokens", "reservedOutputTokens"))
        reserved = values["reservedOutputTokens"]
        if reserved is not None and output is not None and reserved != output:
            raise snapshot.corrupt()
    if values["reservedOutputTokens"] is None:
        values["reservedOutputTokens"] = output
    window, estimate, output, headroom = (
        values[field] for field in ("contextTokens", "estimatedInputTokens",
                                   "reservedOutputTokens", "headroomTokens"))
    remaining = (None if any(value is None for value in
                             (window, estimate, output, headroom))
                 else max(0, window - estimate - output - headroom))
    return {"sessionId": identity["sessionId"], "requestRef": request_ref,
            "commitSeq": commit_seq, "model": model, **values,
            "remainingInputTokens": remaining}


def _integer(value, *, positive=False) -> int:
    """Validate a committed safe integer using the numeric metadata convention."""
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or isinstance(value, float) and not math.isfinite(value)
            or value != int(value)
            or not (1 if positive else 0) <= value <= _MAX_SAFE_INTEGER):
        raise snapshot.corrupt()
    return int(value)
