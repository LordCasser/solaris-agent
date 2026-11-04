"""System end tool: the explicit completion signal of a tool loop."""

import json

from ...errors import ServiceError
from ..conversation import append_messages
from . import model_projection, receipt

SPEC = {"name": "end",
        "description": "Submit this turn's structured output and complete the "
                       "turn. Call end alone in its own batch.",
        "parameters": {"type": "object"}}

# 自动声明并冻结的完成义务:随调查 system 前缀提供,不要求宿主手写。
OBLIGATION = ("You must call end to complete this investigation with arguments "
              "matching its schema. Plain text does not complete it. Call end "
              "alone, never with other calls.")

# 遗漏 end 的运行时完成协议反馈:不是新的用户输入,不构成回执。
FEEDBACK = ("Runtime feedback: The investigation is not complete because end was "
            "not called. Continue using the existing evidence and call end alone "
            "with arguments matching its schema when ready. Do not repeat "
            "completed tool calls merely to finish.")


def spec_for(parameters) -> dict:
    """Build the end tool schema around one declared candidate schema."""
    return {"name": "end", "description": SPEC["description"],
            "parameters": parameters}


def output(provided, validate=None):
    """The validated end arguments become the completion candidate.

    `end` is the explicit completion signal, so its arguments must at least be
    a JSON object; `validate` is the carrier's final-output check (the same
    one a plain completion goes through, bound to its input), applied here so
    an `end` candidate cannot skip it.
    """
    if not isinstance(provided, dict):
        raise ServiceError("invalid-arguments")
    if validate is None:
        return provided
    try:
        return validate(provided)
    except ServiceError:
        raise
    except Exception:
        raise ServiceError("invalid-output") from None


def extra_changes(carrier, record, call, provided, evidence_record) -> list:
    """Stage the succeeded end call and its receipt for the terminal batch.

    The validated candidate is saved as the call's evidence — the structured
    value itself, not only a projection of it — so the workflow's fact read
    finds the same value it would for any other tool result.
    """
    base = carrier._calls[call["callRef"]]
    terminal = {**base, "status": "succeeded", "prepared": provided,
                "evidence": evidence_record}
    batch = [{"id": "call:" + call["callRef"], "value": terminal}]
    content = model_projection.bound_text(
        json.dumps(provided, ensure_ascii=False, allow_nan=False))
    append_messages(batch, carrier.conversation,
                    [receipt.tool_value(record["turnId"], call, content, False)])
    return batch
