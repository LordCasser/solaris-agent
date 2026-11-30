"""Tool approval gate evaluation (Tool > Profile > 'never') and Fail-Closed receipts (Layer 5)."""

import inspect
import json
from typing import Any


async def evaluate_tool_approval(
    tool_def: Any,
    prepared_args: Any,
    ctx: dict[str, Any],
    profile_policy: Any = None,
) -> dict[str, Any]:
    """Evaluate effective approval policy (Tool > Profile > 'never') BEFORE dispatchStarted."""
    policy = getattr(tool_def, "approval_policy", None)
    if policy is None:
        policy = profile_policy
    if policy is None or policy == "never":
        return {"action": "allow"}
    if policy == "always":
        return {
            "action": "require_approval",
            "summary": f"Approve call to tool '{tool_def.name}'",
        }
    if callable(policy):
        try:
            verdict = policy(prepared_args, ctx)
            if inspect.isawaitable(verdict):
                verdict = await verdict
        except Exception as exc:
            return {
                "action": "deny",
                "reason": f"Approval policy raised error: {exc}",
            }
        if type(verdict) is bool:
            if verdict:
                return {
                    "action": "require_approval",
                    "summary": f"Approve call to tool '{tool_def.name}'",
                }
            return {"action": "allow"}
        if isinstance(verdict, dict):
            status = verdict.get("status")
            if status == "allow":
                return {"action": "allow"}
            if status == "deny":
                return {
                    "action": "deny",
                    "reason": str(verdict.get("reason") or "Tool execution denied by approval policy."),
                }
            if status == "require_approval":
                out: dict[str, Any] = {
                    "action": "require_approval",
                    "summary": str(verdict.get("summary") or f"Approve call to tool '{tool_def.name}'"),
                }
                if isinstance(verdict.get("metadata"), dict):
                    out["metadata"] = verdict["metadata"]
                return out
        return {"action": "deny", "reason": "Invalid approval policy verdict (fail-closed)."}
    return {"action": "allow"}


def approval_denied_receipt(reason: str | None = None) -> str:
    return json.dumps(
        {
            "error": {
                "code": "approval-denied",
                "message": reason or "Tool execution was denied.",
            }
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )


def approval_timeout_receipt() -> str:
    return json.dumps(
        {
            "error": {
                "code": "approval-timed-out",
                "message": "Tool approval request timed out and was denied (fail-closed).",
            }
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
