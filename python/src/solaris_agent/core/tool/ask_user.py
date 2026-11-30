"""Built-in ``ask_user`` tool definition, argument parser, and bounded timeout receipts (Layer 5)."""

import json
from typing import Any

from ...definitions.tool import ToolDefinition
from ...errors import ServiceError

ASK_USER_TOOL_NAME = "ask_user"

ASK_USER_PARAMETERS: dict[str, Any] = {
    "type": "object",
    "required": ["question"],
    "properties": {
        "question": {"type": "string", "minLength": 1},
        "options": {"type": "array", "items": {"type": "string"}},
        "multiSelect": {"type": "boolean"},
        "timeoutMs": {"type": "integer", "minimum": 1},
        "responseSchema": {"type": "object"},
    },
}


def build_ask_user_tool() -> ToolDefinition:
    return ToolDefinition(
        name=ASK_USER_TOOL_NAME,
        description=(
            "Ask the human user a clarifying question or request a decision, optionally providing "
            "structured candidate options."
        ),
        parameters=ASK_USER_PARAMETERS,
        execute=lambda _a, _c: None,
        replay="unsafe",
        idempotent=False,
        system="ask-user",
    )


def parse_ask_user_arguments(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ServiceError("invalid-arguments")
    question = raw.get("question")
    if not isinstance(question, str) or not question.strip():
        raise ServiceError("invalid-arguments")
    out: dict[str, Any] = {"question": question.strip()}
    if "options" in raw and raw["options"] is not None:
        opts = raw["options"]
        if not isinstance(opts, list) or any(not isinstance(o, str) or not o for o in opts):
            raise ServiceError("invalid-arguments")
        out["options"] = list(opts)
    if "multiSelect" in raw and raw["multiSelect"] is not None:
        if type(raw["multiSelect"]) is not bool:
            raise ServiceError("invalid-arguments")
        out["multiSelect"] = raw["multiSelect"]
    if "timeoutMs" in raw and raw["timeoutMs"] is not None:
        tms = raw["timeoutMs"]
        if type(tms) is not int or tms < 1:
            raise ServiceError("invalid-arguments")
        out["timeoutMs"] = tms
    if "responseSchema" in raw and raw["responseSchema"] is not None:
        if not isinstance(raw["responseSchema"], dict):
            raise ServiceError("invalid-arguments")
        out["responseSchema"] = raw["responseSchema"]
    return out


def ask_user_timeout_receipt() -> dict[str, Any]:
    """Graceful non-error timeout receipt (default onAskTimeout='return_timeout_notice')."""
    payload = {
        "status": "timed_out",
        "notice": (
            "The user did not respond before the ask_user timeout expired. "
            "Proceed using conservative reasonable defaults or summarize any remaining open items clearly."
        ),
    }
    return {
        "content": json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        "isError": False,
        "value": payload,
    }


def ask_user_fail_timeout_receipt() -> dict[str, Any]:
    payload = {
        "error": {
            "code": "ask-user-timed-out",
            "message": "The user did not respond before ask_user timed out.",
        }
    }
    return {
        "content": json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        "isError": True,
        "value": payload,
    }
