"""Tool argument preparation: the raw model string to a validated snapshot."""

import json

from ...errors import ServiceError
from ...util.json_copy import clone

# 0.1.0 校验子集:type/required/properties/items/enum;其余关键字接受但不生效。
_SUPPORTED = "type, required, properties, items, enum"


def _type_ok(value, name) -> bool:
    """Check one value against a JSON-schema type name (bool is not a number)."""
    if name == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if name == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if name == "boolean":
        return isinstance(value, bool)
    if name == "object":
        return isinstance(value, dict)
    if name == "array":
        return isinstance(value, list)
    if name == "string":
        return isinstance(value, str)
    return value is None


def validate(value, schema) -> None:
    """Enforce the supported schema subset; unknown keywords are ignored."""
    expected = schema.get("type")
    if isinstance(expected, str) and not _type_ok(value, expected):
        raise ServiceError("invalid-arguments")
    enum = schema.get("enum")
    if isinstance(enum, list) and value not in enum:
        raise ServiceError("invalid-arguments")
    if isinstance(value, dict):
        required = schema.get("required")
        if isinstance(required, list) and any(key not in value for key in required):
            raise ServiceError("invalid-arguments")
        properties = schema.get("properties")
        if isinstance(properties, dict):
            for key, item in value.items():
                if key in properties and isinstance(properties[key], dict):
                    validate(item, properties[key])
    elif isinstance(value, list):
        items = schema.get("items")
        if isinstance(items, dict):
            for item in value:
                validate(item, items)


def prepare(raw_arguments, parameters, parse=None):
    """Parse and validate one call's raw argument string into a snapshot.

    The raw string is parsed as JSON, validated against the tool schema,
    converted by the optional host `parse` callback, and the converted value
    is validated again: execution only ever sees a schema-conforming,
    independent snapshot.
    """
    try:
        value = json.loads(raw_arguments)
    except (TypeError, ValueError):
        raise ServiceError("invalid-arguments") from None
    try:
        validate(value, parameters)
        if parse is not None:
            value = parse(clone(value))
        validate(value, parameters)
        return clone(value)
    except ServiceError:
        raise
    except Exception:
        raise ServiceError("invalid-arguments") from None
