"""Built-in ``submit_turn_output`` tool schema and validation gate (Layer 1)."""

import asyncio
import inspect
import json
from typing import Any

from ...definitions.tool import ToolDefinition
from .records import error_content
from .schema import argument_violation

SUBMIT_TURN_OUTPUT_NAME = "submit_turn_output"


def build_submit_turn_output_tool(output_schema: dict[str, Any]) -> ToolDefinition:
    """Create the dynamic ``submit_turn_output`` built-in tool from Profile.completion.outputSchema."""
    return ToolDefinition(
        name=SUBMIT_TURN_OUTPUT_NAME,
        description=(
            "Submit the final structured turn output matching the declared output schema. "
            "Must be called alone in its own tool batch."
        ),
        parameters=output_schema,
        execute=lambda _a, _c: None,
        replay="safe",
        idempotent=True,
        system="submit-output",
    )


async def evaluate_turn_output(
    *,
    policy: dict[str, Any],
    raw_arguments: str,
    ctx: dict[str, Any],
    timeout_ms: int | None = None,
) -> dict[str, Any]:
    """Validate candidate JSON against outputSchema + optional host ``validate(candidate, ctx)``."""
    try:
        candidate = json.loads(raw_arguments)
    except (ValueError, TypeError):
        return {
            "accepted": False,
            "code": "invalid-arguments",
            "feedback": "submit_turn_output arguments must be valid JSON.",
            "receiptContent": error_content("invalid-arguments", "submit_turn_output arguments must be valid JSON."),
        }

    violation = argument_violation(policy.get("outputSchema"), candidate, "output", "$")
    if violation is not None:
        msg = f"{violation['field']}: {violation['message']}"
        return {
            "accepted": False,
            "code": "invalid-output",
            "feedback": msg,
            "receiptContent": error_content("invalid-output", msg),
        }

    validate_fn = policy.get("validate")
    if validate_fn is None:
        return {
            "accepted": True,
            "output": candidate,
            "receiptContent": json.dumps({"accepted": True, "output": candidate}, ensure_ascii=False, separators=(",", ":")),
        }

    try:
        res = validate_fn(candidate, ctx)
        if inspect.isawaitable(res):
            if timeout_ms is not None:
                res = await asyncio.wait_for(res, timeout=timeout_ms / 1000.0)
            else:
                res = await res
    except TimeoutError:
        msg = "Output validator timed out."
        return {
            "accepted": False,
            "code": "tool-timeout",
            "feedback": msg,
            "receiptContent": error_content("tool-timeout", msg),
        }
    except Exception as exc:
        msg = str(exc) or "Output validation failed."
        return {
            "accepted": False,
            "code": "invalid-output",
            "feedback": msg,
            "receiptContent": error_content("invalid-output", msg),
        }

    if not isinstance(res, dict):
        msg = "Output validator returned an invalid verdict."
        return {
            "accepted": False,
            "code": "invalid-output",
            "feedback": msg,
            "receiptContent": error_content("invalid-output", msg),
        }

    accepted = bool(res.get("accepted") if "accepted" in res else res.get("ok"))
    if accepted:
        final_output = res.get("normalizedOutput", res.get("normalized_output", candidate))
        return {
            "accepted": True,
            "output": final_output,
            "receiptContent": json.dumps(
                {"accepted": True, "output": final_output}, ensure_ascii=False, separators=(",", ":")
            ),
        }

    code = res.get("code") if isinstance(res.get("code"), str) and res["code"] else "invalid-output"
    feedback = res.get("feedback") if isinstance(res.get("feedback"), str) and res["feedback"] else "Output rejected by validator."
    return {
        "accepted": False,
        "code": code,
        "feedback": feedback,
        "receiptContent": json.dumps(
            {"accepted": False, "error": {"code": code, "message": feedback}},
            ensure_ascii=False,
            separators=(",", ":"),
        ),
    }
