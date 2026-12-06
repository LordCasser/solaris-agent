"""Persistent HITL InteractionChannel, built-in ask_user protocol, and fail-closed tool approval gate (Layer 5)."""

import asyncio
import inspect
import json
from typing import Any, Callable

from ..definitions.tool import ToolDefinition
from ..errors import ServiceError
from ..records.interaction import interaction_change, interaction_key, load_interactions
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import call_later, deadline_after, expired, now, seconds_until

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


# ==================== ask_user Built-in Tool & Timeout Receipts ====================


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


# ==================== Tool Approval Gate (Tool > Profile > 'never') ====================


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


# ==================== Persistent InteractionChannel ====================


class InteractionChannel:
    """Persistent pending-reply HITL queue with atomic commits, bounded timers, and replayable subscribe."""

    def __init__(
        self,
        *,
        host: Any,
        on_interaction: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        self._host = host
        self._on_interaction = on_interaction
        self._subscribers: list[Callable[[dict[str, Any]], Any]] = []
        self._futures: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._timers: dict[str, Any] = {}

    def list_pending(self, conversation_id: str | None = None) -> list[dict[str, Any]]:
        """Pure idempotent read of all currently pending interactions."""
        self._host._ensure_open()
        return [clone(r) for r in load_interactions(self._host._journal.records, conversation_id=conversation_id, status="pending")]

    def list_all(self, conversation_id: str | None = None) -> list[dict[str, Any]]:
        self._host._ensure_open()
        return [clone(r) for r in load_interactions(self._host._journal.records, conversation_id=conversation_id)]

    def get(self, interaction_id: str) -> dict[str, Any] | None:
        self._host._ensure_open()
        raw = self._host._journal.records.get(interaction_key(interaction_id))
        return clone(raw) if isinstance(raw, dict) else None

    def subscribe(
        self,
        callback: Callable[[dict[str, Any]], Any],
        *,
        replay_pending: bool = False,
    ) -> Callable[[], None]:
        """Subscribe to ALL interaction transitions (pending, resolved, expired, cancelled)."""
        self._host._ensure_open()
        self._subscribers.append(callback)
        if replay_pending:
            for rec in self.list_pending():
                self._safe_invoke(callback, rec)

        def _unsub() -> None:
            if callback in self._subscribers:
                self._subscribers.remove(callback)

        return _unsub

    def _safe_invoke(self, fn: Callable[[dict[str, Any]], Any], rec: dict[str, Any]) -> None:
        try:
            res = fn(clone(rec))
            if asyncio.iscoroutine(res):
                asyncio.create_task(res)
        except Exception:
            pass

    def _broadcast(self, rec: dict[str, Any], *, is_new_pending: bool = False) -> None:
        if is_new_pending and self._on_interaction is not None:
            self._safe_invoke(self._on_interaction, rec)
        for sub in list(self._subscribers):
            self._safe_invoke(sub, rec)

    def _arm_timer(self, interaction_id: str, expires_at: str) -> None:
        old = self._timers.pop(interaction_id, None)
        if old is not None:
            old.cancel()
        delay = max(0.0, seconds_until(expires_at))

        def _on_expire() -> None:
            self._timers.pop(interaction_id, None)
            asyncio.create_task(self._expire_interaction(interaction_id))

        self._timers[interaction_id] = call_later(delay, _on_expire)

    async def create_pending(
        self,
        *,
        conversation_id: str,
        turn_id: str,
        call_ref: str,
        kind: str,
        payload: dict[str, Any],
        timeout_ms: int,
        timeout_behavior: str,
        build_extra_changes: Callable[[str], list[dict[str, Any]]] | None = None,
    ) -> tuple[dict[str, Any], asyncio.Future[dict[str, Any]]]:
        """Atomically commit ``interaction:<id>`` + extra changes BEFORE broadcasting."""
        iid = new_ref()
        created_at = now()
        expires_at = deadline_after(timeout_ms)
        record: dict[str, Any] = {
            "interactionId": iid,
            "sessionId": self._host.session_id,
            "conversationId": conversation_id,
            "turnId": turn_id,
            "callRef": call_ref,
            "kind": kind,
            "status": "pending",
            "payload": clone(payload),
            "timeoutBehavior": timeout_behavior,
            "createdAt": created_at,
            "expiresAt": expires_at,
        }
        loop = asyncio.get_running_loop()
        settled_fut: asyncio.Future[dict[str, Any]] = loop.create_future()

        def _commit() -> None:
            conv = self._host.get_conversation(conversation_id)
            if (
                conv is None
                or conv.get("lifecycle") == "closed"
                or (hasattr(self._host, "is_closing") and self._host.is_closing(conversation_id))
            ):
                raise ServiceError("conversation-closed", 409, {"conversationId": conversation_id})
            changes = [interaction_change(record)]
            if build_extra_changes is not None:
                changes.extend(build_extra_changes(iid))
            self._host.commit_changes(changes)
            self._futures[iid] = settled_fut
            self._arm_timer(iid, expires_at)

        await self._host.run_with_commit_lock(_commit)
        self._broadcast(record, is_new_pending=True)
        self._host.notify_state_change()
        return clone(record), settled_fut

    def _is_conversation_closed_or_closing(self, cid: str) -> bool:
        conv = (
            self._host._peek_conversation(cid)
            if hasattr(self._host, "_peek_conversation")
            else self._host.get_conversation(cid)
        )
        if conv is None or conv.get("lifecycle") == "closed":
            return True
        if hasattr(self._host, "is_closing") and self._host.is_closing(cid):
            return True
        return False

    async def resolve(self, interaction_id: str, resolution: dict[str, Any]) -> dict[str, Any]:
        """Resolve a pending interaction durably; idempotent on exact replay, 409 on conflict/settled/closed."""
        if not isinstance(resolution, dict):
            raise ServiceError("invalid-resolution", 400)

        expired_to_broadcast: dict[str, Any] | None = None

        def _commit() -> tuple[dict[str, Any], bool]:
            nonlocal expired_to_broadcast
            existing = self._host._journal.records.get(interaction_key(interaction_id))
            if not isinstance(existing, dict):
                raise ServiceError("interaction-not-found", 404, {"interactionId": interaction_id})

            if existing["status"] == "resolved":
                if existing.get("resolution") == resolution:
                    return clone(existing), False
                raise ServiceError("interaction-already-settled", 409, {"interactionId": interaction_id, "status": "resolved"})

            if existing["status"] != "pending":
                raise ServiceError(
                    "interaction-already-settled",
                    409,
                    {"interactionId": interaction_id, "status": existing["status"]},
                )

            cid = existing.get("conversationId")
            if isinstance(cid, str) and cid and self._is_conversation_closed_or_closing(cid):
                raise ServiceError(
                    "conversation-closed",
                    409,
                    {"conversationId": cid, "interactionId": interaction_id},
                )

            if expired(existing["expiresAt"]):
                exp_rec = {**existing, "status": "expired", "settledAt": now()}
                self._host.commit_changes([interaction_change(exp_rec)])
                self._settle_in_memory(exp_rec)
                expired_to_broadcast = clone(exp_rec)
                raise ServiceError(
                    "interaction-already-settled",
                    409,
                    {"interactionId": interaction_id, "status": "expired"},
                )

            kind = existing["kind"]
            if kind == "tool_approval":
                if type(resolution.get("approved")) is not bool:
                    raise ServiceError("invalid-resolution", 400, {"field": "approved"})

            resolved_rec = {
                **existing,
                "status": "resolved",
                "resolution": clone(resolution),
                "settledAt": now(),
            }
            self._host.commit_changes([interaction_change(resolved_rec)])
            self._settle_in_memory(resolved_rec)
            return clone(resolved_rec), True

        try:
            rec, changed = await self._host.run_with_commit_lock(_commit)
        except ServiceError:
            if expired_to_broadcast is not None:
                self._broadcast(expired_to_broadcast, is_new_pending=False)
                self._host.notify_state_change()
            raise
        if changed:
            self._broadcast(rec, is_new_pending=False)
            self._host.notify_state_change()
        return rec

    async def _expire_interaction(self, interaction_id: str) -> None:
        def _commit() -> dict[str, Any] | None:
            existing = self._host._journal.records.get(interaction_key(interaction_id))
            if not isinstance(existing, dict) or existing.get("status") != "pending":
                return None
            cid = existing.get("conversationId")
            if isinstance(cid, str) and cid and self._is_conversation_closed_or_closing(cid):
                return None
            if not expired(existing["expiresAt"]):
                self._arm_timer(interaction_id, existing["expiresAt"])
                return None
            exp_rec = {**existing, "status": "expired", "settledAt": now()}
            self._host.commit_changes([interaction_change(exp_rec)])
            self._settle_in_memory(exp_rec)
            return clone(exp_rec)

        rec = await self._host.run_with_commit_lock(_commit)
        if rec is not None:
            self._broadcast(rec, is_new_pending=False)
            self._host.notify_state_change()

    def _settle_in_memory(self, rec: dict[str, Any]) -> None:
        iid = rec["interactionId"]
        timer = self._timers.pop(iid, None)
        if timer is not None:
            timer.cancel()
        fut = self._futures.pop(iid, None)
        if fut is not None and not fut.done():
            fut.set_result(clone(rec))

    def build_cancel_changes_for_conversation(self, conversation_id: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Build journal changes to cancel all pending interactions of ``conversation_id`` in one atomic batch."""
        pending = load_interactions(self._host._journal.records, conversation_id=conversation_id, status="pending")
        changes: list[dict[str, Any]] = []
        cancelled_records: list[dict[str, Any]] = []
        stamp = now()
        for rec in pending:
            upd = {**rec, "status": "cancelled", "settledAt": stamp}
            changes.append(interaction_change(upd))
            cancelled_records.append(upd)
        return changes, cancelled_records

    def finalize_settled_records(self, records: list[dict[str, Any]]) -> None:
        """Resolve in-memory futures and broadcast after an atomic cancel/expiry batch commits."""
        for rec in records:
            self._settle_in_memory(rec)
            self._broadcast(rec, is_new_pending=False)
        if records:
            self._host.notify_state_change()

    def attach_recovered_pending(self, rec: dict[str, Any]) -> asyncio.Future[dict[str, Any]]:
        """Re-arm timer and return live future for an unexpired pending interaction during ``recover()``."""
        iid = rec["interactionId"]
        existing = self._futures.get(iid)
        if existing is not None and not existing.done():
            return existing
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._futures[iid] = fut
        self._arm_timer(iid, rec["expiresAt"])
        return fut

    def close(self) -> None:
        for timer in list(self._timers.values()):
            timer.cancel()
        self._timers.clear()
        for fut in list(self._futures.values()):
            if not fut.done():
                fut.cancel()
        self._futures.clear()


__all__ = [
    "ASK_USER_PARAMETERS",
    "ASK_USER_TOOL_NAME",
    "InteractionChannel",
    "approval_denied_receipt",
    "approval_timeout_receipt",
    "ask_user_fail_timeout_receipt",
    "ask_user_timeout_receipt",
    "build_ask_user_tool",
    "evaluate_tool_approval",
    "parse_ask_user_arguments",
]
