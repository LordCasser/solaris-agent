"""Lightweight JSON Schema validator for tool arguments, submit_turn_output, and sideband outputSchema."""

from typing import Any


def _is_int(value: Any) -> bool:
    return type(value) is int


def _is_number(value: Any) -> bool:
    return type(value) in (int, float)


def _matches_type(declared: str, value: Any) -> bool:
    if declared == "object":
        return isinstance(value, dict)
    if declared == "array":
        return isinstance(value, list)
    if declared == "string":
        return isinstance(value, str)
    if declared == "integer":
        return _is_int(value)
    if declared == "number":
        return _is_number(value)
    if declared == "boolean":
        return type(value) is bool
    if declared == "null":
        return value is None
    return True


def argument_violation(
    schema: dict[str, Any] | None,
    value: Any,
    field: str = "arguments",
    path: str = "$",
) -> dict[str, str] | None:
    """Return ``{"field": ..., "message": ...}`` on first violation, or ``None`` if valid."""
    if not isinstance(schema, dict):
        return None

    if "anyOf" in schema and isinstance(schema["anyOf"], list):
        if any(argument_violation(sub, value, field, path) is None for sub in schema["anyOf"]):
            return None
        return {"field": path, "message": "does not match anyOf schema"}

    if "oneOf" in schema and isinstance(schema["oneOf"], list):
        matches = sum(1 for sub in schema["oneOf"] if argument_violation(sub, value, field, path) is None)
        if matches == 1:
            return None
        return {"field": path, "message": "does not match oneOf schema"}

    declared_type = schema.get("type")
    if isinstance(declared_type, str):
        if not _matches_type(declared_type, value):
            return {"field": path, "message": f"expected {declared_type}"}
    elif isinstance(declared_type, list):
        if not any(_matches_type(t, value) for t in declared_type if isinstance(t, str)):
            return {"field": path, "message": f"expected one of {declared_type}"}

    if "enum" in schema and isinstance(schema["enum"], list):
        matched = False
        for item in schema["enum"]:
            if type(item) is bool or type(value) is bool:
                if type(item) is type(value) and item == value:
                    matched = True
                    break
            elif item == value:
                matched = True
                break
        if not matched:
            return {"field": path, "message": "value not in enum"}

    if isinstance(value, str):
        min_len = schema.get("minLength")
        max_len = schema.get("maxLength")
        if type(min_len) is int and len(value) < min_len:
            return {"field": path, "message": f"string shorter than minLength {min_len}"}
        if type(max_len) is int and len(value) > max_len:
            return {"field": path, "message": f"string exceeds maxLength {max_len}"}

    if _is_number(value):
        minimum = schema.get("minimum")
        maximum = schema.get("maximum")
        if _is_number(minimum) and value < minimum:
            return {"field": path, "message": f"value below minimum {minimum}"}
        if _is_number(maximum) and value > maximum:
            return {"field": path, "message": f"value above maximum {maximum}"}

    if isinstance(value, dict):
        required = schema.get("required")
        if isinstance(required, list):
            for req in required:
                if isinstance(req, str) and req not in value:
                    return {"field": f"{path}.{req}", "message": "missing required property"}
        props = schema.get("properties")
        addl = schema.get("additionalProperties", True)
        if isinstance(props, dict):
            for k, v in value.items():
                if k in props:
                    err = argument_violation(props[k], v, k, f"{path}.{k}")
                    if err is not None:
                        return err
                elif addl is False:
                    return {"field": f"{path}.{k}", "message": "unexpected additional property"}
                elif isinstance(addl, dict):
                    err = argument_violation(addl, v, k, f"{path}.{k}")
                    if err is not None:
                        return err
        elif addl is False and value:
            first_key = next(iter(value))
            return {"field": f"{path}.{first_key}", "message": "unexpected additional property"}

    if isinstance(value, list):
        min_items = schema.get("minItems")
        max_items = schema.get("maxItems")
        if type(min_items) is int and len(value) < min_items:
            return {"field": path, "message": f"array shorter than minItems {min_items}"}
        if type(max_items) is int and len(value) > max_items:
            return {"field": path, "message": f"array exceeds maxItems {max_items}"}
        items_schema = schema.get("items")
        if isinstance(items_schema, dict):
            for idx, item in enumerate(value):
                err = argument_violation(items_schema, item, field, f"{path}[{idx}]")
                if err is not None:
                    return err

    return None
