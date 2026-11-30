"""Shared scalar validators and option helpers for Profile, Directive, and Provider."""

import re
from typing import Any

from ..errors import ServiceError

PROFILE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
CONVERSATION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
SKILL_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
REASONING_EFFORTS: tuple[str, ...] = ("none", "minimal", "low", "medium", "high", "xhigh", "max")
MAX_SAFE_INT = 9007199254740991


def is_json_object(value: Any) -> bool:
    return isinstance(value, dict)


def is_reasoning_effort(value: Any) -> bool:
    return isinstance(value, str) and value in REASONING_EFFORTS


def is_safe_int(value: Any) -> bool:
    return type(value) is int and -MAX_SAFE_INT <= value <= MAX_SAFE_INT


def optional_positive_int(
    value: Any,
    code: str,
    minimum: int = 1,
    maximum: int = MAX_SAFE_INT,
) -> int | None:
    if value is None:
        return None
    if type(value) is not int or value < minimum or value > maximum:
        raise ServiceError(code)
    return value


def optional_non_negative_int(
    value: Any,
    code: str,
    maximum: int = MAX_SAFE_INT,
) -> int | None:
    if value is None:
        return None
    if type(value) is not int or value < 0 or value > maximum:
        raise ServiceError(code)
    return value


def only_keys(mapping: dict[str, Any], allowed: set[str] | frozenset[str], code: str) -> None:
    if not isinstance(mapping, dict):
        raise ServiceError(code)
    extra = set(mapping) - allowed
    if extra:
        raise ServiceError(code, details={"unknownFields": sorted(extra)})


def read_field(mapping: dict[str, Any], camel: str, snake: str | None = None) -> tuple[bool, Any]:
    """Read a key accepting camelCase or optional snake_case; conflict raises 400."""
    has_camel = camel in mapping
    has_snake = snake is not None and snake != camel and snake in mapping
    if has_camel and has_snake:
        raise ServiceError("invalid-configuration", details={"field": camel})
    if has_camel:
        return True, mapping[camel]
    if has_snake and snake is not None:
        return True, mapping[snake]
    return False, None
