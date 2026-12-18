"""BatchAdmit coordinator, CallRecord terminal persistence, coalescing wait, and PairReceipts."""

import asyncio
import json
from typing import Any, Callable

from ...definitions.profile import resolve_tool_output_limit
from ...records.conversation import conversation_change, message_change
from ...records.delegation import (
    SETTLED_DELEGATION_STATUSES,
    delegation_change,
    load_delegations_for_delegator_turn,
)
from ...surface.snapshot import HostSurfaceSnapshot
from ...util.json_copy import clone, sanitize_utf8
from ...util.time import now
from ..context.selection import resolve_conversation_context_tokens
from ..interaction import ASK_USER_TOOL_NAME
from ..scheduler.turn_scheduler import ScheduledCall
from ..tools.arguments import reference_prepared
from ..tools.records import (
    bounded_error_receipt_and_record,
    call_change,
    error_content,
    next_schedule_terminal_order,
    resolve_call_replay,
)
from ..tools.submit_turn_output import SUBMIT_TURN_OUTPUT_NAME
from .builtins import (
    schedule_ask_user_call,
    schedule_builtin_call,
    schedule_conversation_tool_call,
    schedule_submit_output_call,
)
from .domain_dispatch import schedule_domain_tool_call

PAIR_RECEIPTS_ROW_CAP_BYTES = 768 * 1024
ACK_CHUNK_CAP_BYTES = 512 * 1024


def _serialized_row_bytes(batch_changes: list[dict[str, Any]]) -> int:
    return (
        len(
            json.dumps(
                {"version": 1, "seq": 0, "changes": batch_changes},
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
        )
        + 1
    )


class BatchContext:
    """Shared per-batch state and durable CallRecord terminal writers for ``execute_tool_batch``."""

    def __init__(
        self,
        *,
        driver: Any,
        turn_id: str,
        request_id: str,
        response_ref: str,
        scheduling_enabled: bool,
        profile: Any,
        pinned_core: HostSurfaceSnapshot | None,
        scheduling_turn: Any,
        batch_abort: asyncio.Event,
        batch_size: int = 1,
        recall_batch_count: int = 1,
        remaining_input_tokens: int | None = None,
    ) -> None:
        self.driver = driver
        self.turn_id = turn_id
        self.request_id = request_id
        self.response_ref = response_ref
        self.scheduling_enabled = scheduling_enabled
        self.profile = profile
        self.pinned_core = pinned_core
        self.scheduling_turn = scheduling_turn
        self.batch_abort = batch_abort
        self.batch_size = max(1, batch_size)
        self.recall_batch_count = max(1, recall_batch_count)
        self.remaining_input_tokens = remaining_input_tokens
        eff_surface = pinned_core if pinned_core is not None else driver.host._surface
        providers = eff_surface.providers
        conv = driver.host.get_conversation(driver.cid)
        deleg = getattr(profile, "delegation", None)
        self.caller_can_spawn = bool(
            deleg is not None
            and isinstance(conv, dict)
            and conv.get("remainingDepth", 0) > 0
            and deleg.get("maxOpenChildren", 0) > 0
            and bool(deleg.get("allowedProfiles"))
        )
        self.context_tokens = resolve_conversation_context_tokens(
            providers,
            profile,
            conv,
            surface=eff_surface,
            binding_fallback=getattr(driver.host, "binding_fallback", "fallback"),
            session_id=getattr(driver.host, "session_id", ""),
        )
        self.effective_output_limit = resolve_tool_output_limit(
            self.context_tokens,
            getattr(profile, "context", None),
            self.batch_size,
        )
        self.batch_terminal: dict[str, dict[str, Any]] = {}
        self.non_ack_refs: set[str] = set()
        self.all_call_futures: list[asyncio.Future[None]] = []
        self.scheduled_batch: list[ScheduledCall] = []
        self.limits = driver.host.effective_limits(profile)
        self.loop = asyncio.get_running_loop()

    def write_call_terminal_locked(
        self,
        entry: dict[str, Any],
        *,
        status: str,
        content: str,
        is_error: bool,
        parts: list[dict[str, Any]] | None = None,
        prepared: Any = None,
        evidence: dict[str, Any] | None = None,
        continuation: dict[str, Any] | None = None,
        discovery: dict[str, Any] | None = None,
        error: dict[str, Any] | None = None,
        interaction_id: str | None = None,
        dispatch_started: bool | None = None,
    ) -> None:
        host = self.driver.host
        live_conv = host.get_conversation(self.driver.cid)
        if (
            not isinstance(live_conv, dict)
            or live_conv.get("lifecycle") == "closed"
            or (hasattr(host, "is_closing") and host.is_closing(self.driver.cid))
        ):
            return
        existing = host._journal.records.get(f"call:{entry['callRef']}")
        existing_dict = dict(existing) if isinstance(existing, dict) else {}
        eff_replay = existing_dict.get("replay") or entry.get("replay")
        if eff_replay not in ("safe", "unsafe"):
            eff_surface = self.pinned_core if self.pinned_core is not None else host._surface
            eff_replay = resolve_call_replay(eff_surface, entry["name"], entry.get("def"))
        order = next_schedule_terminal_order(host._journal.records, self.turn_id) if self.scheduling_enabled else None
        next_rec: dict[str, Any] = {
            "callRef": entry["callRef"],
            "callId": entry["callId"],
            "conversationId": self.driver.cid,
            "name": entry["name"],
            "rawArguments": entry["persistedRawArguments"],
            "prepared": (
                reference_prepared(prepared, host.artifacts_dir)
                if prepared is not None
                else existing_dict.get("prepared")
            ),
            "status": status,
            "dispatchStarted": (
                dispatch_started
                if dispatch_started is not None
                else bool(existing_dict.get("dispatchStarted", False))
            ),
            "replay": eff_replay,
            "turnId": self.turn_id,
            "requestId": self.request_id,
            "receiptContent": content,
            "receiptIsError": is_error,
            "createdAt": existing_dict.get("createdAt", now()),
            "finishedAt": now(),
        }
        eff_fp = existing_dict.get("toolFingerprint") or entry.get("toolFingerprint")
        if eff_fp is not None:
            next_rec["toolFingerprint"] = eff_fp
        if parts:
            next_rec["receiptParts"] = parts
        if existing_dict.get("argumentsOversized") or entry.get("isOversized"):
            next_rec["argumentsOversized"] = True
            arg_bytes = existing_dict.get("argumentsBytes")
            if type(arg_bytes) is not int and isinstance(entry.get("rawArguments"), str):
                arg_bytes = len(sanitize_utf8(entry["rawArguments"]).encode("utf-8"))
            if type(arg_bytes) is int and arg_bytes >= 0:
                next_rec["argumentsBytes"] = arg_bytes
        if evidence is not None:
            next_rec["evidence"] = evidence
        if continuation is not None:
            next_rec["continuation"] = continuation
        if discovery is not None:
            next_rec["discovery"] = discovery
        if error is not None:
            next_rec["error"] = error
        eff_inter = interaction_id if interaction_id is not None else existing_dict.get("interactionId")
        if eff_inter is not None:
            next_rec["interactionId"] = eff_inter
        if self.scheduling_enabled:
            prev_sched = dict(
                existing_dict.get("schedule") or {"batchRef": self.response_ref, "callId": entry["callId"]}
            )
            prev_sched.pop("content", None)
            prev_sched.pop("parts", None)
            if order is not None:
                prev_sched["terminalOrder"] = order
            next_rec["schedule"] = prev_sched
        host.commit_changes([call_change(next_rec)])

    async def commit_call_terminal(
        self,
        entry: dict[str, Any],
        *,
        status: str,
        content: str,
        is_error: bool,
        parts: list[dict[str, Any]] | None = None,
        prepared: Any = None,
        evidence: dict[str, Any] | None = None,
        continuation: dict[str, Any] | None = None,
        discovery: dict[str, Any] | None = None,
        error: dict[str, Any] | None = None,
        interaction_id: str | None = None,
        dispatch_started: bool | None = None,
        observe_result: dict[str, Any] | None = None,
    ) -> None:
        await self.driver.host.run_with_commit_lock(
            lambda: self.write_call_terminal_locked(
                entry,
                status=status,
                content=content,
                is_error=is_error,
                parts=parts,
                prepared=prepared,
                evidence=evidence,
                continuation=continuation,
                discovery=discovery,
                error=error,
                interaction_id=interaction_id,
                dispatch_started=dispatch_started,
            )
        )
        self.batch_terminal[entry["callRef"]] = {
            "content": content,
            "isError": is_error,
            **({"parts": parts} if parts else {}),
            **({"observeResult": observe_result} if observe_result is not None else {}),
        }
        self.scheduling_turn.notify()

    def fail_immediately(
        self,
        entry: dict[str, Any],
        code: str,
        message: str,
        *,
        details: dict[str, Any] | None = None,
    ) -> None:
        receipt_content, err_record = bounded_error_receipt_and_record(code, message, details)
        self.fail_immediately_bounded(entry, receipt_content, err_record)

    def fail_immediately_bounded(
        self,
        entry: dict[str, Any],
        receipt_content: str,
        error_record: dict[str, Any],
    ) -> None:
        fut: asyncio.Future[None] = self.loop.create_future()
        self.all_call_futures.append(fut)

        async def _run() -> None:
            try:
                if not getattr(self.driver.host, "_closed", False):
                    await self.commit_call_terminal(
                        entry,
                        status="failed",
                        content=receipt_content,
                        is_error=True,
                        error=error_record,
                        dispatch_started=False,
                    )
            except Exception as exc:
                if getattr(exc, "code", None) != "session-closed":
                    raise
            finally:
                if not fut.done():
                    fut.set_result(None)

        asyncio.create_task(_run())

    def make_cancel_queued(
        self,
        entry: dict[str, Any],
        prepared: Any,
        fut: asyncio.Future[None],
        cleanup: Callable[[], None] | None = None,
    ) -> Callable[[], None]:
        def _cancel() -> None:
            if cleanup is not None:
                cleanup()

            async def _settle() -> None:
                try:
                    if not self.driver._cancel_event.is_set():
                        await self.commit_call_terminal(
                            entry,
                            status="not-executed",
                            content=error_content("cancelled", "Queued tool call was cancelled."),
                            is_error=True,
                            error={"code": "cancelled"},
                            prepared=prepared,
                            dispatch_started=False,
                        )
                finally:
                    self.non_ack_refs.discard(entry["callRef"])
                    if not fut.done():
                        fut.set_result(None)

            asyncio.create_task(_settle())

        return _cancel


async def commit_batch_receipts(
    driver: Any,
    turn_id: str,
    request_id: str,
    batch_entries: list[dict[str, Any]],
    batch_terminal: dict[str, dict[str, Any]],
    scheduling_enabled: bool,
) -> None:
    """Commit ALL paired ``role: 'tool'`` receipts in exact declaration order in ONE atomic batch."""
    host = driver.host
    cid = driver.cid

    def _write() -> None:
        conv = host.get_conversation(cid)
        if conv is None or conv.get("lifecycle") == "closed" or (
            hasattr(host, "is_closing") and host.is_closing(cid)
        ):
            return
        ack_call_changes: list[dict[str, Any]] = []
        receipt_changes: list[dict[str, Any]] = []
        cursor = conv["messageCount"]
        stamp = now()
        for entry in batch_entries:
            term = batch_terminal.get(entry["callRef"])
            if term is not None:
                receipt_changes.append(
                    message_change(
                        cid,
                        {
                            "index": cursor,
                            "role": "tool",
                            "content": term["content"],
                            **({"parts": term["parts"]} if term.get("parts") else {}),
                            "callRef": entry["callRef"],
                            "callId": entry["callId"],
                            "name": entry["name"],
                            "isError": term["isError"],
                            "turnId": turn_id,
                            "requestId": request_id,
                            "createdAt": stamp,
                        },
                    )
                )
                cursor += 1
                continue
            raw_call = host._journal.records.get(f"call:{entry['callRef']}")
            ack = "running" if (isinstance(raw_call, dict) and raw_call.get("dispatchStarted")) else "queued"
            ack_content = json.dumps({"status": ack}, separators=(",", ":"))
            if scheduling_enabled and isinstance(raw_call, dict) and isinstance(raw_call.get("schedule"), dict):
                updated_call = clone(raw_call)
                updated_call["schedule"].pop("content", None)
                updated_call["schedule"].pop("parts", None)
                updated_call["schedule"]["ack"] = ack
                ack_call_changes.append(call_change(updated_call))
            receipt_changes.append(
                message_change(
                    cid,
                    {
                        "index": cursor,
                        "role": "tool",
                        "content": ack_content,
                        "callRef": entry["callRef"],
                        "callId": entry["callId"],
                        "name": entry["name"],
                        "isError": False,
                        "turnId": turn_id,
                        "requestId": request_id,
                        "createdAt": stamp,
                    },
                )
            )
            cursor += 1
        upd = clone(conv)
        upd["messageCount"] = cursor
        upd["updatedAt"] = stamp
        receipt_changes.append(conversation_change(upd))

        # Mark observedByDelegator atomically on PairReceipts ONLY when a successful
        # non-timeout/non-cancelled conversation_observe receipt accurately observed the
        # delegation's exact targetTurnId in a non-running (or paused) state.
        observed_items_by_target: dict[str, list[dict[str, Any]]] = {}
        for entry in batch_entries:
            if entry["name"] != "conversation_observe":
                continue
            term = batch_terminal.get(entry["callRef"])
            if term is None or term.get("isError"):
                continue
            obs_res = term.get("observeResult")
            if not isinstance(obs_res, dict):
                continue
            if obs_res.get("status") in ("timed_out", "cancelled"):
                continue
            items = obs_res.get("conversations")
            if not isinstance(items, list):
                continue
            for item in items:
                if isinstance(item, dict) and isinstance(item.get("conversationId"), str):
                    observed_items_by_target.setdefault(item["conversationId"], []).append(item)

        if observed_items_by_target:
            marked_refs: set[str] = set()
            for d in load_delegations_for_delegator_turn(host._journal.records, cid, turn_id):
                dref = d["delegationRef"]
                if dref in marked_refs:
                    continue
                if d.get("status") not in SETTLED_DELEGATION_STATUSES:
                    continue
                if d.get("observedByDelegator") is True:
                    continue
                t_tid = d.get("targetTurnId")
                if not isinstance(t_tid, str) or not t_tid:
                    continue
                cand_items = observed_items_by_target.get(d["targetConversationId"])
                if not cand_items:
                    continue
                matched = any(
                    it.get("lastTurnId") == t_tid
                    and (it.get("lastTurnStatus") != "running" or it.get("lifecycle") == "paused")
                    for it in cand_items
                )
                if matched:
                    upd_d = clone(d)
                    upd_d["observedByDelegator"] = True
                    receipt_changes.append(delegation_change(upd_d))
                    marked_refs.add(dref)

        combined = [*ack_call_changes, *receipt_changes]
        if not ack_call_changes or _serialized_row_bytes(combined) <= PAIR_RECEIPTS_ROW_CAP_BYTES:
            host.commit_changes(combined)
            return

        # Large parallel batch with heavy sibling ACK CallRecords: commit ACK updates in <= 512 KiB chunks
        # inside the same commit_lock immediately prior to pairing receipts so no row exceeds 1 MiB.
        chunk: list[dict[str, Any]] = []
        chunk_bytes = 64
        for ack_ch in ack_call_changes:
            item_bytes = (
                len(json.dumps(ack_ch, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) + 1
            )
            if chunk and chunk_bytes + item_bytes > ACK_CHUNK_CAP_BYTES:
                host.commit_changes(chunk)
                chunk = []
                chunk_bytes = 64
            chunk.append(ack_ch)
            chunk_bytes += item_bytes
        if chunk:
            host.commit_changes(chunk)
        host.commit_changes(receipt_changes)

    await host.run_with_commit_lock(_write)


async def execute_tool_batch(
    driver: Any,
    *,
    turn_id: str,
    request_id: str,
    response_ref: str,
    batch_entries: list[dict[str, Any]],
    scheduling_enabled: bool,
    profile: Any,
    pinned_core: HostSurfaceSnapshot | None = None,
    remaining_input_tokens: int | None = None,
) -> None:
    """Phases 4..7: BatchAdmit -> Lane dispatch & re-checks -> Coalescing -> PairReceipts."""
    driver.phase = "BatchAdmit"
    scheduling_turn = driver._scheduling_turn
    assert scheduling_turn is not None
    batch_abort = asyncio.Event()
    driver._batch_abort_event = batch_abort
    recall_batch_count = max(1, sum(1 for e in batch_entries if e.get("name") == "recall_context"))

    batch_ctx = BatchContext(
        driver=driver,
        turn_id=turn_id,
        request_id=request_id,
        response_ref=response_ref,
        scheduling_enabled=scheduling_enabled,
        profile=profile,
        pinned_core=pinned_core,
        scheduling_turn=scheduling_turn,
        batch_abort=batch_abort,
        batch_size=len(batch_entries),
        recall_batch_count=recall_batch_count,
        remaining_input_tokens=remaining_input_tokens,
    )
    serial_set = set((profile.tool_scheduling or {}).get("serialTools") or [])

    try:
        has_submit = any(e["name"] == SUBMIT_TURN_OUTPUT_NAME for e in batch_entries)
        if has_submit and len(batch_entries) > 1:
            for entry in batch_entries:
                batch_ctx.fail_immediately(
                    entry,
                    "invalid-tool-batch",
                    "submit_turn_output must be called alone in its own tool batch without sibling tool calls.",
                )
            await asyncio.gather(*batch_ctx.all_call_futures)
            await commit_batch_receipts(
                driver, turn_id, request_id, batch_entries, batch_ctx.batch_terminal, scheduling_enabled
            )
            return

        for entry in batch_entries:
            if entry["isOversized"]:
                batch_ctx.fail_immediately(
                    entry, "tool-arguments-too-large", "Tool arguments exceed the 1 MiB byte bound."
                )
                continue
            tdef = entry["def"]
            if tdef is None:
                batch_ctx.fail_immediately(
                    entry, "unknown-tool", f"Tool '{entry['name']}' is not available on this conversation."
                )
                continue

            if tdef.system == "submit-output":
                schedule_submit_output_call(batch_ctx, entry)
                continue

            try:
                raw_parsed = json.loads(entry["rawArguments"])
            except (ValueError, TypeError):
                batch_ctx.fail_immediately(entry, "invalid-arguments", "Tool arguments must be valid JSON.")
                continue

            if tdef.system == "ask-user" or entry["name"] == ASK_USER_TOOL_NAME:
                schedule_ask_user_call(batch_ctx, entry, raw_parsed)
                continue

            if tdef.system == "conversation":
                schedule_conversation_tool_call(batch_ctx, entry, raw_parsed)
                continue

            if tdef.system is not None:
                schedule_builtin_call(batch_ctx, entry, tdef, raw_parsed)
                continue

            schedule_domain_tool_call(batch_ctx, entry, tdef, raw_parsed, serial_set)

        if batch_ctx.scheduled_batch:
            scheduling_turn.scheduler.admit(batch_ctx.scheduled_batch)

        driver.phase = "SuspendedWait" if driver._active_suspend_count > 0 else "Coalescing"
        batch_refs = [e["callRef"] for e in batch_entries]
        if scheduling_enabled:
            await scheduling_turn.wait_for_round(
                batch_refs=batch_refs,
                non_ack_refs=batch_ctx.non_ack_refs,
                is_terminal=lambda r: r in batch_ctx.batch_terminal,
                is_error=lambda r: bool(batch_ctx.batch_terminal.get(r, {}).get("isError", False)),
                cancel_event=driver._cancel_event,
                batch_abort_event=batch_abort,
                has_boundary=driver.has_round_interrupt_boundary,
            )
            if batch_abort.is_set() and not driver._cancel_event.is_set():
                await asyncio.gather(*batch_ctx.all_call_futures, return_exceptions=True)
        else:
            await driver.quota_tracker.race_with_turn_duration(
                asyncio.gather(*batch_ctx.all_call_futures),
                lambda: driver.host.get_conversation(driver.cid)["activeBinding"].get(
                    "turnDurationMs", batch_ctx.limits.get("turnDurationMs")
                ) if driver.host.get_conversation(driver.cid) else None,
                driver._cancel_event,
            )

        if driver._cancel_event.is_set():
            return

        driver.phase = "PairReceipts"
        await commit_batch_receipts(
            driver, turn_id, request_id, batch_entries, batch_ctx.batch_terminal, scheduling_enabled
        )
    finally:
        if driver._batch_abort_event is batch_abort:
            driver._batch_abort_event = None
