"""Attempt record helpers for model call accounting and crash detection."""

from typing import Any


def attempt_key(request_ref: str, number: int) -> str:
    return f"attempt:{request_ref}:{number}"


def attempt_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": attempt_key(record["requestRef"], record["number"]), "value": record}


def request_key(request_ref: str) -> str:
    return f"request:{request_ref}"


def request_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": request_key(record["requestRef"]), "value": record}
