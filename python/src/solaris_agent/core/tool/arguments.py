"""Tool argument preparation: the raw model string to a validated snapshot."""

import json
import re

from ...errors import ServiceError
from ...util.json_copy import clone

# 0.1.0 校验子集:type/required/properties/items/enum;其余关键字接受但不生效。
_SUPPORTED = "type, required, properties, items, enum"
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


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


def _join(field, key) -> str:
    """One JSON-path step that does not echo the rejected value."""
    if isinstance(key, str) and _IDENT.fullmatch(key):
        return f"{field}.{key}"
    return field + "[" + json.dumps(key, ensure_ascii=False) + "]"


def _reject(field, expected) -> None:
    """The first violated argument constraint, without the submitted value."""
    raise ServiceError("invalid-arguments", details={
        "constraint": "arguments", "field": field, "expected": expected}) from None


def validate(value, schema, field="$") -> None:
    """Enforce the supported schema subset; unknown keywords are ignored.

    The first violated field stops the walk. `field` is a JSON path from
    `$`; `expected` names the schema type or shape, never the bad value.
    """
    expected = schema.get("type")
    if isinstance(expected, str) and not _type_ok(value, expected):
        _reject(field, expected)
    enum = schema.get("enum")
    if isinstance(enum, list) and value not in enum:
        _reject(field, "enum")
    if isinstance(value, dict):
        required = schema.get("required")
        properties = schema.get("properties")
        if isinstance(required, list):
            for key in required:
                if key not in value:
                    declared = None
                    if isinstance(properties, dict):
                        declared = properties.get(key)
                    shape = None
                    if isinstance(declared, dict):
                        shape = declared.get("type")
                    _reject(_join(field, key),
                            shape if isinstance(shape, str) else "required")
        if isinstance(properties, dict):
            for key, item in value.items():
                if key in properties and isinstance(properties[key], dict):
                    validate(item, properties[key], _join(field, key))
    elif isinstance(value, list):
        items = schema.get("items")
        if isinstance(items, dict):
            for index, item in enumerate(value):
                validate(item, items, f"{field}[{index}]")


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
        _reject("$", "json")
    try:
        validate(value, parameters)
        if parse is not None:
            value = parse(clone(value))
        validate(value, parameters)
        return clone(value)
    except ServiceError:
        raise
    except Exception:
        _reject("$", "schema")
