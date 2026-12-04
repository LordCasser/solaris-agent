"""Attempt record helpers, key parsing, and mixed-key form resolution."""

import re
from typing import Any, Mapping

from ..errors import ServiceError

ATTEMPT_PREFIX = "attempt:"
_POSITIVE_ORDINAL_RE = re.compile(r"^[1-9][0-9]*$")
MAX_SAFE_INT = 9_007_199_254_740_991  # 2**53 - 1


def attempt_key(request_ref: str, number: int) -> str:
    return f"{ATTEMPT_PREFIX}{request_ref}:{number}"


def attempt_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": attempt_key(record["requestRef"], record["number"]), "value": record}


def request_key(request_ref: str) -> str:
    return f"request:{request_ref}"


def request_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": request_key(record["requestRef"]), "value": record}


def parse_attempt_key(key: str) -> tuple[str, int | None] | None:
    """Parse ``attempt:<requestRef>:<number>`` or legacy ``attempt:<requestRef>``.

    Returns ``(request_ref, number_or_none)`` or ``None`` if malformed.
    """
    if not isinstance(key, str) or not key.startswith(ATTEMPT_PREFIX):
        return None
    rest = key[len(ATTEMPT_PREFIX):]
    if not rest:
        return None
    colon = rest.rfind(":")
    if colon < 0:
        return rest, None
    req_ref = rest[:colon]
    ordinal = rest[colon + 1 :]
    if not req_ref or _POSITIVE_ORDINAL_RE.fullmatch(ordinal) is None:
        return None
    num = int(ordinal)
    if num < 1 or num > MAX_SAFE_INT:
        return None
    return req_ref, num


def _is_suffixed(key: str) -> bool:
    parsed = parse_attempt_key(key)
    return parsed is not None and parsed[1] is not None


def _is_pending(val: Any) -> bool:
    return isinstance(val, dict) and val.get("status") == "pending"


def _authoritative_form(forms: list[dict[str, Any]]) -> dict[str, Any]:
    """Select the authoritative form among entries sharing ``(requestRef, number)``.

    Prefers settled over ``pending`` forms, and suffixed ``attempt:<ref>:<n>``
    over legacy unsuffixed forms; raises ``503 corrupt-session`` when two
    non-pending forms disagree.
    """
    if not forms:
        raise ServiceError("corrupt-session", 503)
    settled = [f for f in forms if not _is_pending(f["value"])]
    if settled:
        chosen = next((f for f in settled if _is_suffixed(f["id"])), settled[0])
        chosen_val = chosen["value"]
        for form in settled:
            if form is chosen:
                continue
            if form["value"] != chosen_val:
                raise ServiceError("corrupt-session", 503)
        return chosen
    return next((f for f in forms if _is_suffixed(f["id"])), forms[0])


def unique_attempt_forms(forms: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Deduplicate attempt forms by ``(requestRef, number)``, rejecting conflicting settled forms."""
    groups: dict[tuple[str, int], list[dict[str, Any]]] = {}
    for form in forms:
        ident = (str(form["requestRef"]), int(form["number"]))
        groups.setdefault(ident, []).append(form)
    return [_authoritative_form(group) for group in groups.values()]


def request_attempts(records: Mapping[str, Any], request_ref: str) -> list[dict[str, Any]]:
    """Return every authoritative attempt of ``request_ref`` ordered by ascending ``number``."""
    forms: list[dict[str, Any]] = []
    for key in records:
        parsed = parse_attempt_key(key)
        if parsed is None or parsed[0] != request_ref:
            continue
        val = records.get(key)
        if not isinstance(val, dict):
            continue
        num = parsed[1] if parsed[1] is not None else val.get("number")
        if type(num) is not int or num < 1 or num > MAX_SAFE_INT:
            continue
        forms.append({"id": key, "requestRef": request_ref, "number": num, "value": val})
    out = unique_attempt_forms(forms)
    out.sort(key=lambda item: item["number"])
    return out
