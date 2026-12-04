"""Built-in ``conversation_observe`` tool with 4-source zero-slot SuspendWait wakeup (Layer 3)."""

import asyncio
from typing import Any, Callable

from ...errors import ServiceError


def parse_observe_arguments(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ServiceError("invalid-arguments")
    out: dict[str, Any] = {"wait": False}
    if "conversationIds" in raw and raw["conversationIds"] is not None:
        ids = raw["conversationIds"]
        if not isinstance(ids, list) or any(not isinstance(i, str) or not i for i in ids):
            raise ServiceError("invalid-arguments")
        out["conversationIds"] = list(dict.fromkeys(ids))
    if "wait" in raw and raw["wait"] is not None:
        if type(raw["wait"]) is not bool:
            raise ServiceError("invalid-arguments")
        out["wait"] = raw["wait"]
    if "timeoutMs" in raw and raw["timeoutMs"] is not None:
        tms = raw["timeoutMs"]
        if type(tms) is not int or tms < 1:
            raise ServiceError("invalid-arguments")
        out["timeoutMs"] = tms
    return out


async def run_conversation_observe(
    args: dict[str, Any],
    *,
    caller_id: str,
    cancel_event: asyncio.Event,
    resolve_target_ids: Callable[[list[str] | None], list[str]],
    snapshot_item: Callable[[str], dict[str, Any] | None],
    has_queued_inbox: Callable[[str], bool],
    has_interruptive_boundary: Callable[[], bool],
    subscribe_events: Callable[[Callable[[], None]], Callable[[], None]],
    has_unseen_settled_delegation: Callable[[list[str]], bool] | None = None,
    pre_acquired_release: Callable[[], None] | None = None,
) -> dict[str, Any]:
    """Snapshot targets immediately (wait=False) or suspend until any wake condition triggers."""
    try:
        target_ids = resolve_target_ids(args.get("conversationIds"))

        def _collect() -> list[dict[str, Any]]:
            items: list[dict[str, Any]] = []
            for tid in target_ids:
                snap = snapshot_item(tid)
                if snap is None:
                    raise ServiceError("conversation-not-found", 404, {"conversationId": tid})
                items.append(snap)
            return items

        initial = _collect()
        if not args.get("wait"):
            return {"status": "snapshot", "conversations": initial}

        if not target_ids:
            return {"status": "settled", "conversations": []}

        initial_parents = {item["conversationId"]: item.get("parentId") for item in initial}

        def _wake_reason() -> str | None:
            if cancel_event.is_set():
                return "cancelled"
            if has_interruptive_boundary():
                return "external_boundary"
            if has_queued_inbox(caller_id):
                return "inbox_message"
            if has_unseen_settled_delegation is not None and has_unseen_settled_delegation(target_ids):
                return "target_settled"
            for tid in target_ids:
                snap = snapshot_item(tid)
                if snap is None:
                    return "target_settled"
                if snap.get("parentId") != initial_parents.get(tid):
                    return "target_reparented"
                if snap.get("lifecycle") in ("idle", "paused", "closed"):
                    return "target_settled"
            return None

        reason = _wake_reason()
        if reason is not None:
            return {"status": reason, "conversations": _collect()}

        ev = asyncio.Event()
        unsub = subscribe_events(ev.set)
        timeout_ms = args.get("timeoutMs", 30_000)
        deadline = asyncio.get_running_loop().time() + (timeout_ms / 1000.0)
        try:
            while True:
                reason = _wake_reason()
                if reason is not None:
                    return {"status": reason, "conversations": _collect()}
                rem = deadline - asyncio.get_running_loop().time()
                if rem <= 0:
                    return {"status": "timed_out", "conversations": _collect()}
                ev.clear()
                reason = _wake_reason()
                if reason is not None:
                    return {"status": reason, "conversations": _collect()}
                try:
                    await asyncio.wait_for(ev.wait(), timeout=rem)
                except TimeoutError:
                    return {"status": "timed_out", "conversations": _collect()}
        finally:
            unsub()
    finally:
        if pre_acquired_release is not None:
            pre_acquired_release()
