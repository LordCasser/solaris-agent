"""Adversarial regression suite for verified v1.1.0 pre-release review defects (Fixes 1..6).

Covers:
  1. Persisted ``replay: 'safe' | 'unsafe'`` on ``call:<callRef>`` at admission/dispatch
     and strict classification from persisted ``replay`` on crash ``recover()``, live
     ``cancel()``, ``terminate()``, and paused ``interrupt(cancel_running_tools=True)``
     (never re-reading post-restart or hot-updated tool definitions; legacy missing
     ``replay`` conservatively ``'unsafe'`` except built-in safe system tools).
  2. Preserving confirmed ``resolved`` HITL interactions (``ask_user`` answered &
     ``tool_approval`` denied / approved) during ``active`` conversation crash recovery
     (both cold open and warm fast-open with derived index sidecar), emitting exact paired
     ``role: 'tool'`` receipts to the model without losing human answers.
  3. Decoupling pure-syntax directive normalization + canonical fingerprint from live-surface
     validation so removing a skill/tool/preset/allowAskUser via ``update_surface`` NEVER
     breaks idempotent ``request_id`` replay (nor concurrent single-flight deduplication),
     while payload conflicts still raise ``409 request-id-conflict`` and brand-new requests
     still fail live-surface validation.
  4. Non-2xx error body read cap raised to ``64 KiB`` (``65,536`` bytes) and strict JSON-like
     guard so truncated (> 64 KiB) or malformed JSON responses (by ``application/json`` /
     ``*+json`` Content-Type OR leading ``{``/``[``) NEVER fall back to plain-text overflow
     matching or populate ``upstream.message``.
  5. Leaf ``reparent()`` single-batch atomic commit (650 KB & ~950 KB instructions, zero
     ``subtree-reparent:*`` barrier) and large non-leaf Batch 0/1 split when
     ``[intent_open, target_change]`` would exceed single-row safe limit (plus single large
     ``> 512 KiB`` descendant chunking and Batch-0 crash recovery convergence).
  6. Rejecting ``conversations.create()``, ``reparent()``, and ``spawn_child_conversation``
     with ``409 invalid-reparent`` (``reason: 'reparent-recovery-pending'``) while an active
     ``subtree-reparent:*`` barrier awaits ``recover()``, plus ``update_surface`` ``retired``
     future preservation across ``workspace_instructions``-only updates.
"""

from __future__ import annotations

import asyncio
import json
import shutil
from pathlib import Path
from typing import Any

import pytest

from solaris_agent import (
    DefaultProtocol,
    ModelError,
    ServiceError,
    SkillDefinition,
    create_agent_server,
    define_profile,
    define_tool,
)
from solaris_agent.llm.wire import _NON_2XX_LIMIT
from solaris_agent.records.closure import point_ready
from solaris_agent.records.conversation import (
    SUBTREE_REPARENT_PREFIX,
    conversation_change,
    subtree_reparent_key,
)
from solaris_agent.runtime.interaction import approval_denied_receipt
from solaris_agent.session.spawn import spawn_child_conversation
from solaris_agent.storage.journal_codec import MAX_RECORD_BYTES
from tests.helpers import DEFAULT_PROVIDER, MockProtocol


def _provider(base_url: str = "https://example.invalid/v1", proto_type: str = "chat-completions") -> dict[str, Any]:
    return {
        "id": "prov",
        "type": proto_type,
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "api-key"},
        "models": [
            {
                "id": "m",
                "contextTokens": 64_000,
                "maxOutputTokens": 4096,
                "reasoningEfforts": ["low", "high"],
            }
        ],
    }


def _http_response(
    status: int,
    reason: str,
    body: bytes,
    *,
    content_type: str = "application/json",
    extra_headers: list[str] | None = None,
) -> bytes:
    lines = [
        f"HTTP/1.1 {status} {reason}",
        f"Content-Type: {content_type}",
        f"Content-Length: {len(body)}",
        "Connection: close",
    ]
    if extra_headers:
        lines.extend(extra_headers)
    return ("\r\n".join(lines) + "\r\n\r\n").encode("ascii") + body


async def _start_raw_http_server(handler):
    async def _conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            length = 0
            for line in head.split(b"\r\n"):
                if line.lower().startswith(b"content-length:"):
                    length = int(line.split(b":", 1)[1].strip())
                    break
            body = await reader.readexactly(length) if length > 0 else b""
            await handler(head, body, reader, writer)
        except (
            asyncio.CancelledError,
            asyncio.IncompleteReadError,
            BrokenPipeError,
            ConnectionResetError,
            ConnectionAbortedError,
        ):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                pass

    server = await asyncio.start_server(_conn, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    return server, f"http://127.0.0.1:{port}/v1"


# =============================================================================
# Fix 1: Persisted `replay: "safe" | "unsafe"` on `call:<callRef>`
# =============================================================================


def test_fix1_crash_recovery_uses_persisted_replay_not_post_restart_tool_def(tmp_path: Path) -> None:
    """Dispatched non-idempotent call crashed & reopened with idempotent=True MUST still settle interrupted-unknown."""

    async def run() -> None:
        entered = asyncio.Event()
        release = asyncio.Event()

        async def _slow_mut(_args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            entered.set()
            await release.wait()
            return {"ok": True}

        t_mut_v1 = define_tool(
            name="mutate_ext",
            description="Non-idempotent mutation",
            parameters={"type": "object"},
            idempotent=False,
            execute=_slow_mut,
        )
        prof = define_profile(
            id="p",
            instructions="base",
            models={"default": "prov/m"},
            tools=["mutate_ext"],
        )

        src_dir = tmp_path / "src_srv"
        crash_dir = tmp_path / "crash_srv"

        srv1 = create_agent_server(
            data_dir=src_dir,
            profiles=[prof],
            providers=[_provider()],
            registered_tools=[t_mut_v1],
            protocol=MockProtocol([
                {"toolCalls": [{"id": "tc_mut_1", "name": "mutate_ext", "arguments": "{}"}], "stop": "tools"},
                {"text": "done", "stop": "stop"},
            ]),
        )
        try:
            sess = await srv1.create_session(session_id="s-replay", profile_id="p")
            await sess.submit("go")
            await asyncio.wait_for(entered.wait(), timeout=5.0)

            # Verify call:<ref> persisted `replay: "unsafe"` and `dispatchStarted: True` on disk
            call_recs = [
                v
                for k, v in sess._journal.records.items()
                if k.startswith("call:") and isinstance(v, dict) and v.get("name") == "mutate_ext"
            ]
            assert len(call_recs) == 1
            assert call_recs[0]["dispatchStarted"] is True
            assert call_recs[0]["replay"] == "unsafe"
            cref = call_recs[0]["callRef"]

            # Snapshot the live crashed journal before releasing the tool
            crash_sess_dir = crash_dir / "sessions" / "s-replay"
            crash_sess_dir.mkdir(parents=True)
            shutil.copy2(
                src_dir / "sessions" / "s-replay" / "journal.jsonl",
                crash_sess_dir / "journal.jsonl",
            )
            release.set()
            await sess.when_idle(timeout_s=5.0)
            await sess.close()
        finally:
            await srv1.close()

        # Reopen crashed session with the SAME tool now flipped to `idempotent=True` (replay="safe")!
        t_mut_v2_safe = define_tool(
            name="mutate_ext",
            description="Non-idempotent mutation",
            parameters={"type": "object"},
            idempotent=True,
            replay="safe",
            execute=lambda _a, _c: {"ok": True},
        )
        srv2 = create_agent_server(
            data_dir=crash_dir,
            profiles=[prof],
            providers=[_provider()],
            registered_tools=[t_mut_v2_safe],
            protocol=MockProtocol([]),
        )
        try:
            reopened = await srv2.open_session("s-replay")
            await reopened.recover()

            settled = reopened._journal.records.get(f"call:{cref}")
            assert isinstance(settled, dict)
            assert settled["replay"] == "unsafe"
            assert settled["status"] == "failed"
            assert settled["error"]["code"] == "interrupted-unknown"
            assert settled.get("effectUncertain") is True
            assert settled["error"].get("effectUncertain") is True

            # Verify paired role:"tool" message carries interrupted-unknown
            tool_msgs = [m for m in reopened.messages("main") if m.get("role") == "tool"]
            assert len(tool_msgs) == 1
            assert tool_msgs[0]["callRef"] == cref
            assert tool_msgs[0]["isError"] is True
            assert "interrupted-unknown" in tool_msgs[0]["content"]
            await reopened.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_fix1_live_cancel_terminate_and_legacy_missing_replay_classification(tmp_path: Path) -> None:
    """Live cancel/terminate/interrupt honor persisted replay across hot-update; legacy missing replay is unsafe except safe builtins."""

    async def run() -> None:
        entered = asyncio.Event()
        hang = asyncio.Event()

        async def _hang_mut(_a: dict[str, Any], _c: Any) -> dict[str, Any]:
            entered.set()
            await hang.wait()
            return {"ok": True}

        t_mut = define_tool(
            name="mut_tool",
            description="Mutating tool",
            parameters={"type": "object"},
            idempotent=False,
            execute=_hang_mut,
        )
        t_safe = define_tool(
            name="safe_tool",
            description="Safe tool",
            parameters={"type": "object"},
            idempotent=True,
            execute=lambda _a, _c: {"ok": True},
        )
        prof = define_profile(
            id="p",
            instructions="base",
            models={"default": "prov/m"},
            tools=["mut_tool", "safe_tool"],
            delegation={"allowedProfiles": ["p"], "maxDepth": 2, "maxOpenChildren": 4},
        )

        srv = create_agent_server(
            data_dir=tmp_path / "cancel_replay",
            profiles=[prof],
            providers=[_provider()],
            registered_tools=[t_mut, t_safe],
            protocol=MockProtocol([
                {"toolCalls": [{"id": "tc1", "name": "mut_tool", "arguments": "{}"}], "stop": "tools"},
                {"toolCalls": [{"id": "tc2", "name": "mut_tool", "arguments": "{}"}], "stop": "tools"},
            ]),
        )
        try:
            sess = await srv.create_session(session_id="s-cancel-replay", profile_id="p")
            await sess.submit("start")
            await asyncio.wait_for(entered.wait(), timeout=5.0)

            # Hot-update surface while mut_tool is mid-flight to flip mut_tool -> idempotent=True!
            t_mut_flipped = define_tool(
                name="mut_tool",
                description="Mutating tool",
                parameters={"type": "object"},
                idempotent=True,
                replay="safe",
                execute=lambda _a, _c: {"ok": True},
            )
            await srv.update_surface(registered_tools=[t_mut_flipped, t_safe])

            # Live cancel() MUST classify strictly from persisted replay="unsafe" -> result-unknown + effectUncertain=True!
            await sess.cancel_conversation("main")
            facts = {f["name"]: f for f in sess.tool_facts("main")}
            assert facts["mut_tool"]["status"] == "failed"
            assert facts["mut_tool"]["error"]["code"] == "result-unknown"
            assert facts["mut_tool"].get("effectUncertain") is True

            # Also test live terminate() on a child conversation whose in-flight non-idempotent call
            # gets flipped to idempotent=True via update_surface before terminate()!
            entered.clear()
            await srv.update_surface(registered_tools=[t_mut, t_safe])
            child = await sess.conversations.create(profile_id="p", parent_id="main", conversation_id="child_term")
            await child.submit("start child")
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            await srv.update_surface(registered_tools=[t_mut_flipped, t_safe])
            await child.terminate()
            c_facts = {f["name"]: f for f in sess.tool_facts("child_term")}
            assert c_facts["mut_tool"]["status"] == "failed"
            assert c_facts["mut_tool"]["error"]["code"] == "result-unknown"
            assert c_facts["mut_tool"].get("effectUncertain") is True

            # Also verify legacy journal records missing `replay`:
            # - host tool (even though surface declares safe_tool idempotent=True) -> conservatively unsafe!
            # - built-in safe system tool (`read_artifact`) missing `replay` -> safe (interrupted-by-crash)!
            # - persisted `replay="safe"` even if host later flips tool -> safe (interrupted-by-crash)!
            m_rec = dict(sess.get_conversation("main"))
            m_rec["lifecycle"] = "active"
            m_rec["activeTurnId"] = "turn_leg"
            sess.commit_changes([
                conversation_change(m_rec),
                {
                    "id": "conv:main:turn:turn_leg",
                    "value": {
                        "turnId": "turn_leg",
                        "conversationId": "main",
                        "requestId": "req_leg",
                        "status": "running",
                        "createdAt": "2026-12-07T00:00:00Z",
                    },
                },
                {
                    "id": "call:c_legacy_host",
                    "value": {
                        "callRef": "c_legacy_host",
                        "callId": "id_leg_host",
                        "conversationId": "main",
                        "turnId": "turn_leg",
                        "requestId": "req_leg",
                        "name": "safe_tool",  # safe on live surface, but MISSING replay field!
                        "status": "running",
                        "dispatchStarted": True,
                        "createdAt": "2026-12-07T00:00:00Z",
                    },
                },
                {
                    "id": "call:c_legacy_builtin",
                    "value": {
                        "callRef": "c_legacy_builtin",
                        "callId": "id_leg_builtin",
                        "conversationId": "main",
                        "turnId": "turn_leg",
                        "requestId": "req_leg",
                        "name": "read_artifact",  # built-in safe tool missing replay -> safe!
                        "status": "running",
                        "dispatchStarted": True,
                        "createdAt": "2026-12-07T00:00:00Z",
                    },
                },
                {
                    "id": "call:c_persisted_safe",
                    "value": {
                        "callRef": "c_persisted_safe",
                        "callId": "id_pers_safe",
                        "conversationId": "main",
                        "turnId": "turn_leg",
                        "requestId": "req_leg",
                        "name": "mut_tool",
                        "replay": "safe",
                        "status": "running",
                        "dispatchStarted": True,
                        "createdAt": "2026-12-07T00:00:00Z",
                    },
                },
            ])
            await sess.close()
        finally:
            await srv.close()

        # Reopen with mut_tool flipped BACK to unsafe, safe_tool still idempotent=True
        srv2 = create_agent_server(
            data_dir=tmp_path / "cancel_replay",
            profiles=[prof],
            providers=[_provider()],
            registered_tools=[t_mut, t_safe],
            protocol=MockProtocol([]),
        )
        try:
            s2 = await srv2.open_session("s-cancel-replay")
            await s2.recover()

            c_lh = s2._journal.records["call:c_legacy_host"]
            assert c_lh["status"] == "failed"
            assert c_lh["error"]["code"] == "interrupted-unknown"
            assert c_lh.get("effectUncertain") is True

            c_lb = s2._journal.records["call:c_legacy_builtin"]
            assert c_lb["status"] == "failed"
            assert c_lb["error"]["code"] == "interrupted-by-crash"
            assert not c_lb.get("effectUncertain")

            c_ps = s2._journal.records["call:c_persisted_safe"]
            assert c_ps["status"] == "failed"
            assert c_ps["error"]["code"] == "interrupted-by-crash"
            assert not c_ps.get("effectUncertain")

            # Also verify paused interrupt(cancel_running_tools=True) honors persisted replay="unsafe"
            m2 = dict(s2.get_conversation("main"))
            m2["lifecycle"] = "paused"
            m2["pauseReason"] = "user_interrupt"
            m2["activeTurnId"] = "turn_pi"
            idx_m = m2["messageCount"]
            m2["messageCount"] = idx_m + 1
            s2.commit_changes([
                conversation_change(m2),
                {
                    "id": f"conv:main:msg:{idx_m}",
                    "value": {
                        "index": idx_m,
                        "role": "assistant",
                        "content": "",
                        "toolCalls": [{"id": "tc_pi", "callRef": "c_pi_unsafe", "name": "safe_tool", "arguments": "{}"}],
                        "turnId": "turn_pi",
                        "requestId": "req_pi",
                        "createdAt": "2026-12-07T00:00:01Z",
                    },
                },
                {
                    "id": "call:c_pi_unsafe",
                    "value": {
                        "callRef": "c_pi_unsafe",
                        "callId": "tc_pi",
                        "conversationId": "main",
                        "turnId": "turn_pi",
                        "requestId": "req_pi",
                        "name": "safe_tool",  # safe on live surface, but persisted replay="unsafe"!
                        "replay": "unsafe",
                        "status": "running",
                        "dispatchStarted": True,
                        "createdAt": "2026-12-07T00:00:01Z",
                    },
                },
            ])
            # Cancel via paused interrupt(cancel_running_tools=True) with a follow-up message
            # Use a fresh server with a mock reply so the resumed turn settles cleanly
            await s2.close()
        finally:
            await srv2.close()

        srv3 = create_agent_server(
            data_dir=tmp_path / "cancel_replay",
            profiles=[prof],
            providers=[_provider()],
            registered_tools=[t_mut_flipped, t_safe],
            protocol=MockProtocol([{"text": "resumed", "stop": "stop"}]),
        )
        try:
            s3 = await srv3.open_session("s-cancel-replay")
            await s3.directive(
                "interrupt",
                [{"type": "message", "content": "abort old tool"}],
                conversation_id="main",
                cancel_running_tools=True,
            )
            await s3.when_idle(timeout_s=5.0)
            c_pi = s3._journal.records["call:c_pi_unsafe"]
            assert c_pi["status"] == "failed"
            assert c_pi["error"]["code"] == "result-unknown"
            assert c_pi.get("effectUncertain") is True
            await s3.close()
        finally:
            await srv3.close()

    asyncio.run(run())


# =============================================================================
# Fix 2: Preserve confirmed `resolved` HITL interactions during `active` crash recovery
# =============================================================================


def test_fix2_active_ask_user_resolved_before_crash_delivers_confirmed_answer(tmp_path: Path) -> None:
    """active ask_user -> interactions.resolve() -> crash BEFORE tool receipt -> recover() delivers exact human answer."""

    async def run() -> None:
        prof = define_profile(
            id="p",
            instructions="base",
            models={"default": "prov/m"},
            human_interaction={"allowAskUser": True},
        )
        data_dir = tmp_path / "hitl_active_ask"
        seen_iid: list[str] = []

        # Step 1: Start a turn that emits ask_user and blocks in pending HITL
        srv1 = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[_provider()],
            protocol=MockProtocol([
                {
                    "toolCalls": [
                        {
                            "id": "tc_ask_1",
                            "name": "ask_user",
                            "arguments": json.dumps({"question": "Which region?"}),
                        }
                    ],
                    "stop": "tools",
                },
                {"text": "should-not-run", "stop": "stop"},
            ]),
        )
        try:
            sess = await srv1.create_session(
                session_id="s-ask-crash",
                profile_id="p",
            )
            sess.interactions.subscribe(lambda rec: seen_iid.append(rec["interactionId"]))
            await sess.submit("deploy please")
            for _ in range(100):
                if seen_iid:
                    break
                await asyncio.sleep(0.01)
            assert len(seen_iid) == 1
            iid = seen_iid[0]
            inter_before = sess.interactions.get(iid)
            assert inter_before is not None and inter_before["status"] == "pending"
            cref = inter_before["callRef"]

            # Simulate exact crash window: `interaction:<iid>` resolved durably on disk while
            # conversation is still `active` and `call:<cref>` is still `running` with NO paired tool message!
            # We copy the journal right after committing the resolved interaction record (without letting
            # the driver task wake up and write the terminal call/receipt).
            crash_dir = tmp_path / "hitl_active_ask_crashed"
            crash_sess_dir = crash_dir / "sessions" / "s-ask-crash"
            crash_sess_dir.mkdir(parents=True)
            shutil.copy2(
                data_dir / "sessions" / "s-ask-crash" / "journal.jsonl",
                crash_sess_dir / "journal.jsonl",
            )
            await sess.cancel_conversation("main")
            await sess.close()
        finally:
            await srv1.close()

        # Step 2: Open crashed journal, call real `interactions.resolve()` (driver is NOT running so
        # only `interaction:<iid>` commits as `resolved`, matching crash immediately after resolve()!),
        # close cleanly (which also publishes warm derived sidecar index!), then reopen & recover().
        srv2 = create_agent_server(
            data_dir=crash_dir,
            profiles=[prof],
            providers=[_provider()],
            protocol=MockProtocol([]),
        )
        try:
            s_pre = await srv2.open_session("s-ask-crash")
            resolved = await s_pre.interactions.resolve(iid, {"answer": "us-west-2"})
            assert resolved["status"] == "resolved"
            assert s_pre.get_conversation("main")["lifecycle"] == "active"
            assert s_pre._journal.records[f"call:{cref}"]["status"] == "running"
            # No paired role:"tool" message yet!
            assert [m["role"] for m in s_pre.messages("main")] == ["user", "assistant"]
            await s_pre.close()
        finally:
            await srv2.close()

        # Step 3: Reopen (warm fast-open using sidecar index!) -> recover() MUST preserve the confirmed answer!
        captured_model_msgs: list[list[dict[str, Any]]] = []

        class CaptureProtocol:
            async def stream(self, req: dict[str, Any]):
                captured_model_msgs.append(list(req["payload"]["messages"]))
                yield {"type": "delta", "text": "Deploying to us-west-2"}
                yield {"type": "result", "text": "Deploying to us-west-2", "stop": "stop"}

        srv3 = create_agent_server(
            data_dir=crash_dir,
            profiles=[prof],
            providers=[_provider()],
            protocol=CaptureProtocol(),
        )
        try:
            s_rec = await srv3.open_session("s-ask-crash")
            await s_rec.recover()

            call_after = s_rec._journal.records[f"call:{cref}"]
            assert call_after["status"] == "succeeded"
            assert call_after["receiptIsError"] is False
            assert "error" not in call_after
            expected_payload = {"status": "answered", "interactionId": iid, "answer": "us-west-2"}
            assert json.loads(call_after["receiptContent"]) == expected_payload
            assert call_after["evidence"] == {"value": expected_payload}

            msgs = s_rec.messages("main")
            assert [m["role"] for m in msgs] == ["user", "assistant", "tool"]
            assert msgs[2]["callRef"] == cref
            assert msgs[2]["isError"] is False
            assert json.loads(msgs[2]["content"]) == expected_payload

            # Next turn delivers the exact paired role:"tool" message to the model!
            await s_rec.submit("continue")
            await s_rec.when_idle(timeout_s=5.0)
            assert len(captured_model_msgs) == 1
            tool_sent = [m for m in captured_model_msgs[0] if m.get("role") == "tool"]
            assert len(tool_sent) == 1
            assert tool_sent[0].get("isError") is not True
            assert json.loads(tool_sent[0]["content"]) == expected_payload
            await s_rec.close()
        finally:
            await srv3.close()

    asyncio.run(run())


def test_fix2_active_tool_approval_denied_and_approved_crash_recovery(tmp_path: Path) -> None:
    """active tool_approval denied -> approval-denied; approved -> dispatchStarted + persisted replay rules."""

    async def run() -> None:
        t_mut = define_tool(
            name="danger_op",
            description="Dangerous op",
            parameters={"type": "object"},
            idempotent=False,
            approval_policy="always",
            execute=lambda _a, _c: {"ok": True},
        )
        t_safe = define_tool(
            name="safe_op",
            description="Safe op",
            parameters={"type": "object"},
            idempotent=True,
            approval_policy="always",
            execute=lambda _a, _c: {"ok": True},
        )
        prof = define_profile(
            id="p",
            instructions="base",
            models={"default": "prov/m"},
            tools=["danger_op", "safe_op"],
        )
        srv = create_agent_server(
            data_dir=tmp_path / "hitl_approval_crash",
            profiles=[prof],
            providers=[_provider()],
            registered_tools=[t_mut, t_safe],
            protocol=MockProtocol([]),
        )
        try:
            sess = await srv.create_session(session_id="s-app-crash", profile_id="p")
            stamp = "2026-12-07T00:00:00Z"
            conv = dict(sess.get_conversation("main"))
            conv["lifecycle"] = "active"
            conv["activeTurnId"] = "t_app"
            conv["messageCount"] = 2
            sess.commit_changes([
                conversation_change(conv),
                {
                    "id": "conv:main:turn:t_app",
                    "value": {
                        "turnId": "t_app",
                        "conversationId": "main",
                        "requestId": "req_app",
                        "status": "running",
                        "createdAt": stamp,
                    },
                },
                {
                    "id": "conv:main:msg:0",
                    "value": {
                        "index": 0,
                        "role": "user",
                        "content": "run ops",
                        "turnId": "t_app",
                        "requestId": "req_app",
                        "createdAt": stamp,
                    },
                },
                {
                    "id": "conv:main:msg:1",
                    "value": {
                        "index": 1,
                        "role": "assistant",
                        "content": "",
                        "toolCalls": [
                            {"id": "tc_deny", "callRef": "c_deny", "name": "danger_op", "arguments": "{}"},
                            {"id": "tc_app_nd", "callRef": "c_app_nd", "name": "danger_op", "arguments": "{}"},
                            {"id": "tc_app_u", "callRef": "c_app_u", "name": "danger_op", "arguments": "{}"},
                            {"id": "tc_app_s", "callRef": "c_app_s", "name": "safe_op", "arguments": "{}"},
                        ],
                        "turnId": "t_app",
                        "requestId": "req_app",
                        "createdAt": stamp,
                    },
                },
                # 1) Denied tool_approval -> failed / approval-denied
                {
                    "id": "interaction:i_deny",
                    "value": {
                        "interactionId": "i_deny",
                        "sessionId": "s-app-crash",
                        "conversationId": "main",
                        "turnId": "t_app",
                        "callRef": "c_deny",
                        "kind": "tool_approval",
                        "status": "resolved",
                        "payload": {"toolName": "danger_op"},
                        "resolution": {"approved": False, "reason": "policy-no"},
                        "timeoutBehavior": "deny_and_fail",
                        "createdAt": stamp,
                        "expiresAt": "2099-01-01T00:00:00Z",
                        "settledAt": stamp,
                    },
                },
                {
                    "id": "call:c_deny",
                    "value": {
                        "callRef": "c_deny",
                        "callId": "tc_deny",
                        "conversationId": "main",
                        "turnId": "t_app",
                        "requestId": "req_app",
                        "name": "danger_op",
                        "replay": "unsafe",
                        "status": "running",
                        "dispatchStarted": False,
                        "interactionId": "i_deny",
                        "createdAt": stamp,
                    },
                },
                # 2) Approved tool_approval, crashed BEFORE dispatchStarted -> not-executed
                {
                    "id": "interaction:i_app_nd",
                    "value": {
                        "interactionId": "i_app_nd",
                        "sessionId": "s-app-crash",
                        "conversationId": "main",
                        "turnId": "t_app",
                        "callRef": "c_app_nd",
                        "kind": "tool_approval",
                        "status": "resolved",
                        "payload": {"toolName": "danger_op"},
                        "resolution": {"approved": True},
                        "timeoutBehavior": "deny_and_fail",
                        "createdAt": stamp,
                        "expiresAt": "2099-01-01T00:00:00Z",
                        "settledAt": stamp,
                    },
                },
                {
                    "id": "call:c_app_nd",
                    "value": {
                        "callRef": "c_app_nd",
                        "callId": "tc_app_nd",
                        "conversationId": "main",
                        "turnId": "t_app",
                        "requestId": "req_app",
                        "name": "danger_op",
                        "replay": "unsafe",
                        "status": "running",
                        "dispatchStarted": False,
                        "interactionId": "i_app_nd",
                        "createdAt": stamp,
                    },
                },
                # 3) Approved tool_approval, crashed AFTER dispatchStarted on unsafe -> interrupted-unknown + effectUncertain
                {
                    "id": "interaction:i_app_u",
                    "value": {
                        "interactionId": "i_app_u",
                        "sessionId": "s-app-crash",
                        "conversationId": "main",
                        "turnId": "t_app",
                        "callRef": "c_app_u",
                        "kind": "tool_approval",
                        "status": "resolved",
                        "payload": {"toolName": "danger_op"},
                        "resolution": {"approved": True},
                        "timeoutBehavior": "deny_and_fail",
                        "createdAt": stamp,
                        "expiresAt": "2099-01-01T00:00:00Z",
                        "settledAt": stamp,
                    },
                },
                {
                    "id": "call:c_app_u",
                    "value": {
                        "callRef": "c_app_u",
                        "callId": "tc_app_u",
                        "conversationId": "main",
                        "turnId": "t_app",
                        "requestId": "req_app",
                        "name": "danger_op",
                        "replay": "unsafe",
                        "status": "running",
                        "dispatchStarted": True,
                        "interactionId": "i_app_u",
                        "createdAt": stamp,
                    },
                },
                # 4) Approved tool_approval, crashed AFTER dispatchStarted on safe -> interrupted-by-crash
                {
                    "id": "interaction:i_app_s",
                    "value": {
                        "interactionId": "i_app_s",
                        "sessionId": "s-app-crash",
                        "conversationId": "main",
                        "turnId": "t_app",
                        "callRef": "c_app_s",
                        "kind": "tool_approval",
                        "status": "resolved",
                        "payload": {"toolName": "safe_op"},
                        "resolution": {"approved": True},
                        "timeoutBehavior": "deny_and_fail",
                        "createdAt": stamp,
                        "expiresAt": "2099-01-01T00:00:00Z",
                        "settledAt": stamp,
                    },
                },
                {
                    "id": "call:c_app_s",
                    "value": {
                        "callRef": "c_app_s",
                        "callId": "tc_app_s",
                        "conversationId": "main",
                        "turnId": "t_app",
                        "requestId": "req_app",
                        "name": "safe_op",
                        "replay": "safe",
                        "status": "running",
                        "dispatchStarted": True,
                        "interactionId": "i_app_s",
                        "createdAt": stamp,
                    },
                },
            ])
            await sess.close()

            reopened = await srv.open_session("s-app-crash")
            await reopened.recover()

            cd = reopened._journal.records["call:c_deny"]
            assert cd["status"] == "failed"
            assert cd["error"] == {"code": "approval-denied", "message": "policy-no"}
            assert cd["receiptContent"] == approval_denied_receipt("policy-no")
            assert cd["receiptIsError"] is True
            assert not cd.get("effectUncertain")

            cnd = reopened._journal.records["call:c_app_nd"]
            assert cnd["status"] == "not-executed"
            assert cnd["error"]["code"] == "not-executed"
            assert not cnd.get("effectUncertain")

            cu = reopened._journal.records["call:c_app_u"]
            assert cu["status"] == "failed"
            assert cu["error"]["code"] == "interrupted-unknown"
            assert cu.get("effectUncertain") is True

            cs = reopened._journal.records["call:c_app_s"]
            assert cs["status"] == "failed"
            assert cs["error"]["code"] == "interrupted-by-crash"
            assert not cs.get("effectUncertain")

            tool_by_ref = {m["callRef"]: m for m in reopened.messages("main") if m.get("role") == "tool"}
            assert tool_by_ref["c_deny"]["content"] == approval_denied_receipt("policy-no")
            assert tool_by_ref["c_deny"]["isError"] is True
            assert "not-executed" in tool_by_ref["c_app_nd"]["content"]
            assert "interrupted-unknown" in tool_by_ref["c_app_u"]["content"]
            assert "interrupted-by-crash" in tool_by_ref["c_app_s"]["content"]
            await reopened.close()
        finally:
            await srv.close()

    asyncio.run(run())


# =============================================================================
# Fix 3: Pure-syntax directive normalization decoupled from live-surface checks
# =============================================================================


def test_fix3_directive_idempotent_replay_survives_skill_preset_tool_removal(tmp_path: Path) -> None:
    """Replaying accepted directive after removing skill/preset/tool/allowAskUser succeeds without 400/403."""

    async def run() -> None:
        sk_ephemeral = SkillDefinition(
            id="domain/temp-skill",
            name="Temp Skill",
            description="Temporary skill",
            body="Temporary guidance.",
        )
        t_dyn = define_tool(
            name="dyn_tool",
            description="Dynamic tool",
            parameters={"type": "object"},
            execute=lambda _a, _c: {"ok": True},
        )
        settle_fn = lambda _ctx: {"action": "settle"}
        prof_v1 = define_profile(
            id="p",
            instructions="base",
            instruction_presets={"strict_v1": "Be strict"},
            models={"default": "prov/m"},
            tool_pool={"mode": "dynamic", "groups": ["grp:*"]},
            knowledge={"allowedSkills": ["domain/*"]},
            human_interaction={"allowAskUser": True},
            completion={"mode": "open", "settlePresets": {"gate_v1": settle_fn}},
        )

        srv = create_agent_server(
            data_dir=tmp_path / "dir_replay",
            profiles=[prof_v1],
            providers=[_provider()],
            tool_groups={"grp:a": {"tools": [t_dyn]}},
            skills=[sk_ephemeral],
            protocol=MockProtocol([{"text": "ok", "stop": "stop"}]),
        )
        try:
            sess = await srv.create_session(session_id="s-dir-replay", profile_id="p")

            # Accept a directive referencing skill, instruction preset, dynamic tool, allowAskUser, settle preset!
            behaviors = [
                {"type": "skills", "skills": ["domain/temp-skill"]},
                {"type": "instructions", "preset": "strict_v1"},
                {"type": "tools", "tools": ["dyn_tool"]},
                {"type": "allowAskUser", "allowAskUser": True},
                {"type": "settlePolicy", "preset": "gate_v1"},
                {"type": "message", "content": "hello"},
            ]
            first = await sess.directive("followUp", behaviors, request_id="req-keep-1")
            await sess.when_idle(timeout_s=5.0)

            # Clear active instruction/settle presets on activeBinding so update_surface
            # can legally retire strict_v1 and gate_v1 without 409 surface-in-use,
            # while req-keep-1 remains persisted in directive history!
            await sess.directive(
                "followUp",
                [
                    {"type": "instructions", "preset": None},
                    {"type": "settlePolicy", "preset": None},
                ],
                request_id="req-clear-presets",
            )
            await sess.when_idle(timeout_s=5.0)

            # Hot-update surface to remove skill, remove dynamic tool group, remove presets, disallow askUser!
            prof_v2 = define_profile(
                id="p",
                instructions="base v2",
                models={"default": "prov/m"},
                tool_pool={"mode": "dynamic", "groups": ["grp:*"]},
                knowledge={"allowedSkills": ["domain/*"]},
                human_interaction={"allowAskUser": False},
                completion={"mode": "open"},
            )
            await srv.update_surface(
                profiles=[prof_v2],
                tool_groups={"grp:a": None},
                skills=[],
            )

            # 1) Exact idempotent replay of req-keep-1 MUST SUCCEED with replayed=True & same commitSeq!
            replayed = await sess.directive("followUp", behaviors, request_id="req-keep-1")
            assert replayed["replayed"] is True
            assert replayed["commitSeq"] == first["commitSeq"]
            assert replayed["requestId"] == "req-keep-1"

            # 2) Same request_id with DIFFERENT payload MUST raise 409 request-id-conflict (not 400 skill-not-registered)!
            with pytest.raises(ServiceError) as exc_conf:
                await sess.directive(
                    "followUp",
                    [{"type": "skills", "skills": ["domain/other-missing"]}, {"type": "message", "content": "diff"}],
                    request_id="req-keep-1",
                )
            assert exc_conf.value.code == "request-id-conflict" and exc_conf.value.status == 409

            # 3) Brand-new request_id referencing removed items MUST still fail live-surface validation!
            with pytest.raises(ServiceError) as exc_sk:
                await sess.directive(
                    "followUp",
                    [{"type": "skills", "skills": ["domain/temp-skill"]}],
                    request_id="req-new-sk",
                )
            assert exc_sk.value.code == "skill-not-registered" and exc_sk.value.status == 400

            with pytest.raises(ServiceError) as exc_preset:
                await sess.directive(
                    "followUp",
                    [{"type": "instructions", "preset": "strict_v1"}],
                    request_id="req-new-pre",
                )
            assert exc_preset.value.code == "invalid-instruction-preset" and exc_preset.value.status == 400

            with pytest.raises(ServiceError) as exc_tool:
                await sess.directive(
                    "followUp",
                    [{"type": "tools", "tools": ["dyn_tool"]}],
                    request_id="req-new-tool",
                )
            assert exc_tool.value.code == "tool-outside-pool" and exc_tool.value.status == 403

            with pytest.raises(ServiceError) as exc_settle:
                await sess.directive(
                    "followUp",
                    [{"type": "settlePolicy", "preset": "gate_v1"}],
                    request_id="req-new-settle",
                )
            assert exc_settle.value.code == "invalid-settle-preset" and exc_settle.value.status == 400

            # 4) Concurrent single-flight waiter MUST compare pure-syntax fingerprint without failing on removed skill!
            sf_fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
            sess._in_flight_directives[("main", "req-sf-1")] = sf_fut

            async def _waiter_match() -> dict[str, Any]:
                return await sess.directive(
                    "followUp",
                    [{"type": "skills", "skills": ["domain/temp-skill"]}],
                    request_id="req-sf-1",
                )

            async def _waiter_conflict() -> dict[str, Any]:
                return await sess.directive(
                    "followUp",
                    [{"type": "skills", "skills": ["domain/other-missing"]}],
                    request_id="req-sf-1",
                )

            t1 = asyncio.create_task(_waiter_match())
            t2 = asyncio.create_task(_waiter_conflict())
            await asyncio.sleep(0)
            from solaris_agent.session.directive_validate import normalize_directive_syntax

            expected_fp = normalize_directive_syntax(
                control="followUp",
                behaviors=[{"type": "skills", "skills": ["domain/temp-skill"]}],
            )["fingerprint"]
            sf_fut.set_result({"commitSeq": 77, "fingerprint": expected_fp})

            r1 = await t1
            assert r1["replayed"] is True and r1["commitSeq"] == 77
            with pytest.raises(ServiceError) as exc_sf_conf:
                await t2
            assert exc_sf_conf.value.code == "request-id-conflict" and exc_sf_conf.value.status == 409
            sess._in_flight_directives.pop(("main", "req-sf-1"), None)

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# =============================================================================
# Fix 4: Non-2xx 64 KiB cap + NEVER treat truncated/malformed JSON as plain text
# =============================================================================


@pytest.mark.parametrize("proto_type", ["chat-completions", "openai-responses", "anthropic-messages"])
def test_fix4_non_2xx_64kib_cap_and_json_truncation_guard(proto_type: str) -> None:
    """Verify 64 KiB cap (>8 KiB JSON parsed) and truncated/malformed JSON never falls back to plain text."""

    async def run() -> None:
        assert _NON_2XX_LIMIT == 65_536

        # 1) ~20 KiB valid JSON (> 8 KiB, <= 64 KiB) with overflow message AFTER > 10 KiB of leading padding
        large_valid_json = json.dumps(
            {
                "metadata": {"padding": "x" * 16_000},
                "error": {
                    "type": "invalid_request",
                    "message": "prompt is too long: 200000 tokens > 128000 maximum",
                },
            }
        ).encode("utf-8")
        assert 16_000 < len(large_valid_json) < 65_536

        # 2) > 64 KiB truncated JSON echoing "prompt is too long" in echoed request body!
        truncated_json_echo = (
            '{"error":{"type":"invalid_request","message":"bad field","echo":"prompt is too long: 999 tokens > 100 limit '
            + ("A" * 70_000)
            + '"}}'
        ).encode("utf-8")
        assert len(truncated_json_echo) > 65_536

        # 3) Malformed JSON with application/problem+json Content-Type containing overflow phrase
        malformed_problem_json = b'prompt is too long: 200000 tokens > 128000 maximum (not valid json)'

        # 4) Malformed JSON with text/plain Content-Type starting with '{' containing overflow phrase
        malformed_brace_text = b'  {"error": {"message": "prompt is too long: 200000 tokens > 128000 maximum"'

        # 5) Truncated/malformed JSON array starting with '[' under text/plain containing overflow phrase
        malformed_bracket_text = b'\n[{"message": "request too large"'

        # 6) Genuine non-JSON non-HTML plain text -> STILL matches context-overflow and populates upstream.message
        genuine_plain = b"Request too large: exceeds context window"

        # 7) HTML body containing overflow phrase -> MUST NOT match context-overflow or populate upstream.message
        html_overflow = b"<html><body>prompt is too long</body></html>"

        queue: list[bytes] = [
            _http_response(400, "Bad Request", large_valid_json, content_type="application/json"),
            _http_response(400, "Bad Request", truncated_json_echo, content_type="application/json; charset=utf-8"),
            _http_response(400, "Bad Request", malformed_problem_json, content_type="application/problem+json; charset=utf-8"),
            _http_response(400, "Bad Request", malformed_brace_text, content_type="text/plain"),
            _http_response(400, "Bad Request", malformed_bracket_text, content_type="text/plain"),
            _http_response(413, "Payload Too Large", genuine_plain, content_type="text/plain"),
            _http_response(400, "Bad Request", html_overflow, content_type="text/html"),
        ]

        async def _handler(_head, _body, _reader, writer) -> None:
            writer.write(queue.pop(0))
            await writer.drain()

        server, base_url = await _start_raw_http_server(_handler)
        proto = DefaultProtocol()

        async def _call_once() -> ModelError:
            req = {
                "provider": _provider(base_url=base_url, proto_type=proto_type),
                "secret": "sk-test",
                "payload": {
                    "model": "m",
                    "messages": [{"role": "user", "content": "hi"}],
                    "maxOutputTokens": 512,
                },
            }
            with pytest.raises(ModelError) as exc:
                async for _ in proto.stream(req):
                    pass
            return exc.value

        try:
            # 1) 20 KiB valid JSON -> parsed cleanly as context-overflow with upstream details!
            e1 = await _call_once()
            assert e1.code == "context-overflow" and e1.retryable is False
            assert e1.details == {
                "status": 400,
                "upstream": {
                    "type": "invalid_request",
                    "message": "prompt is too long: 200000 tokens > 128000 maximum",
                },
            }

            # 2) > 64 KiB truncated JSON -> invalid-request, status ONLY (NO context-overflow, NO upstream!)
            e2 = await _call_once()
            assert e2.code == "invalid-request" and e2.retryable is False
            assert e2.details == {"status": 400}

            # 3) application/problem+json malformed JSON -> invalid-request, status ONLY!
            e3 = await _call_once()
            assert e3.code == "invalid-request" and e3.retryable is False
            assert e3.details == {"status": 400}

            # 4) text/plain starting with '{' malformed JSON -> invalid-request, status ONLY!
            e4 = await _call_once()
            assert e4.code == "invalid-request" and e4.retryable is False
            assert e4.details == {"status": 400}

            # 5) text/plain starting with '[' malformed JSON -> invalid-request, status ONLY!
            e5 = await _call_once()
            assert e5.code == "invalid-request" and e5.retryable is False
            assert e5.details == {"status": 400}

            # 6) Genuine plain text HTTP 413 -> context-overflow + upstream.message!
            e6 = await _call_once()
            assert e6.code == "context-overflow" and e6.retryable is False
            assert e6.details == {
                "status": 413,
                "upstream": {"message": "Request too large: exceeds context window"},
            }

            # 7) HTML body containing overflow text -> invalid-request, status ONLY!
            e7 = await _call_once()
            assert e7.code == "invalid-request" and e7.retryable is False
            assert e7.details == {"status": 400}
        finally:
            await proto.close()
            server.close()
            await server.wait_closed()

    asyncio.run(run())


# =============================================================================
# Fix 5 & 6: Leaf reparent single-batch, Batch 0/1 split, create/spawn barrier,
#            and update_surface retired preservation across workspace_instructions
# =============================================================================


def test_fix5_leaf_reparent_single_batch_and_large_non_leaf_batch0_split(tmp_path: Path) -> None:
    """Leaf reparents (650 KB & ~950 KB) commit in ONE batch with zero intent; large non-leaf splits Batch 0/1 & recovers cleanly."""

    async def run() -> None:
        prof = define_profile(
            id="p",
            instructions="base",
            models={"default": "prov/m"},
            delegation={"allowedProfiles": ["p"], "maxDepth": 6, "maxOpenChildren": 16},
        )
        data_dir = tmp_path / "reparent_large"
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[_provider()],
            protocol=MockProtocol([]),
        )
        try:
            sess = await srv.create_session(session_id="s-rep-big", profile_id="p")
            await sess.conversations.create(profile_id="p", parent_id="main", conversation_id="dest_a")
            await sess.conversations.create(profile_id="p", parent_id="dest_a", conversation_id="dest_b")

            # 1) Leaf with 650 KB instructions -> single atomic batch, ZERO subtree-reparent:* intent!
            await sess.conversations.create(
                profile_id="p",
                parent_id="main",
                conversation_id="leaf_650k",
                instructions="X" * 650_000,
            )
            seq_before_650 = sess._journal.seq
            moved_650 = await sess.conversations.reparent("leaf_650k", "dest_a")
            assert moved_650["parentId"] == "dest_a"
            assert moved_650["depth"] == 2
            assert sess._journal.seq == seq_before_650 + 1
            assert sess._journal.records.get(subtree_reparent_key("leaf_650k")) is None

            # 2) Leaf with ~950 KB instructions -> single atomic batch, ZERO subtree-reparent:* intent!
            await sess.conversations.create(
                profile_id="p",
                parent_id="main",
                conversation_id="leaf_950k",
                instructions="Y" * 950_000,
            )
            seq_before_950 = sess._journal.seq
            moved_950 = await sess.conversations.reparent("leaf_950k", "dest_b")
            assert moved_950["parentId"] == "dest_b"
            assert moved_950["depth"] == 3
            assert sess._journal.seq == seq_before_950 + 1
            assert sess._journal.records.get(subtree_reparent_key("leaf_950k")) is None

            # 3) Non-leaf whose root target is ~1,045 KB (so [intent_open, target_change] > MAX_RECORD_BYTES - 2048!)
            #    AND has a 650 KB child (> 512 KiB, < 1 MiB) -> Batch 0 [intent], Batch 1 [target],
            #    Batch 2 [child], Batch 3 [clear]!
            await sess.conversations.create(
                profile_id="p",
                parent_id="main",
                conversation_id="big_root",
                instructions="R" * 1_046_000,
            )
            await sess.conversations.create(
                profile_id="p",
                parent_id="big_root",
                conversation_id="big_child",
                instructions="C" * 650_000,
            )
            seq_before_nonleaf = sess._journal.seq
            moved_big = await sess.conversations.reparent("big_root", "dest_a")
            assert moved_big["parentId"] == "dest_a"
            assert moved_big["depth"] == 2
            assert sess.get_conversation("big_child")["depth"] == 3
            assert sess._journal.records.get(subtree_reparent_key("big_root")) is None
            # Batch 0 (intent) + Batch 1 (target) + Batch 2 (650KB child) + Batch 3 (clear) = 4 batches!
            assert sess._journal.seq == seq_before_nonleaf + 4

            journal_path = data_dir / "sessions" / "s-rep-big" / "journal.jsonl"
            lines = journal_path.read_bytes().splitlines(keepends=True)
            for idx_l, raw_l in enumerate(lines, 1):
                assert len(raw_l) <= MAX_RECORD_BYTES, f"line {idx_l} exceeded 1 MiB"

            # Verify Batch 0 has ONLY intent_open (not target_change)
            b0_row = json.loads(lines[seq_before_nonleaf].decode("utf-8"))
            b0_ids = {ch["id"] for ch in b0_row["changes"]}
            assert subtree_reparent_key("big_root") in b0_ids
            assert "conversation:big_root" not in b0_ids
            assert "conversation:big_child" not in b0_ids

            # Verify Batch 1 has target_change
            b1_row = json.loads(lines[seq_before_nonleaf + 1].decode("utf-8"))
            b1_ids = {ch["id"] for ch in b1_row["changes"]}
            assert "conversation:big_root" in b1_ids

            await sess.close()
        finally:
            await srv.close()

        # 4) Simulate crash IMMEDIATELY after Batch 0 (before Batch 1 committed target_change!)
        crash_b0_dir = tmp_path / "reparent_b0_crash"
        crash_b0_sess = crash_b0_dir / "sessions" / "s-rep-big"
        crash_b0_sess.mkdir(parents=True)
        (crash_b0_sess / "journal.jsonl").write_bytes(b"".join(lines[: seq_before_nonleaf + 1]))

        srv2 = create_agent_server(
            data_dir=crash_b0_dir,
            profiles=[prof],
            providers=[_provider()],
            protocol=MockProtocol([]),
        )
        try:
            s_c = await srv2.open_session("s-rep-big")
            assert point_ready(s_c._journal.records) is False
            assert s_c.get_conversation("big_root")["parentId"] == "main"  # Batch 1 hadn't run yet!
            assert s_c.get_conversation("big_child")["depth"] == 2

            # recover() MUST converge BOTH big_root AND big_child cleanly without exceeding 1 MiB!
            rec_out = await s_c.recover()
            assert "big_root" in rec_out["recoveredConversations"]
            assert "big_child" in rec_out["recoveredConversations"]
            assert s_c.get_conversation("big_root")["parentId"] == "dest_a"
            assert s_c.get_conversation("big_root")["depth"] == 2
            assert s_c.get_conversation("big_child")["depth"] == 3
            assert s_c._journal.records.get(f"{SUBTREE_REPARENT_PREFIX}big_root") is None
            assert point_ready(s_c._journal.records) is True
            for raw_l in (crash_b0_sess / "journal.jsonl").read_bytes().splitlines(keepends=True):
                assert len(raw_l) <= MAX_RECORD_BYTES
            await s_c.close()
        finally:
            await srv2.close()

    asyncio.run(run())


def test_fix6_pending_reparent_blocks_create_spawn_reparent_and_surface_retired_identity(tmp_path: Path) -> None:
    """Active subtree-reparent:* barrier blocks create()/spawn/reparent() with 409 invalid-reparent; workspace_instructions update preserves retired tracking."""

    async def run() -> None:
        prof = define_profile(
            id="p",
            instructions="base",
            models={"default": "prov/m"},
            delegation={"allowedProfiles": ["p"], "maxDepth": 6, "maxOpenChildren": 16},
        )
        data_dir = tmp_path / "fix6_barrier"
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[_provider()],
            protocol=MockProtocol([]),
        )
        try:
            sess = await srv.create_session(session_id="s-bar", profile_id="p")
            await sess.conversations.create(profile_id="p", parent_id="main", conversation_id="dest")
            await sess.conversations.create(
                profile_id="p",
                parent_id="main",
                conversation_id="p_wide",
                instructions="P" * 400_000,
            )
            await sess.conversations.create(
                profile_id="p",
                parent_id="p_wide",
                conversation_id="c_wide",
                instructions="C" * 400_000,
            )
            seq_pre = sess._journal.seq
            await sess.conversations.reparent("p_wide", "dest")
            lines = (data_dir / "sessions" / "s-bar" / "journal.jsonl").read_bytes().splitlines(keepends=True)
            await sess.close()
        finally:
            await srv.close()

        # Truncate right after Batch 1 so subtree-reparent:p_wide is open
        crash_dir = tmp_path / "fix6_barrier_crash"
        crash_sess = crash_dir / "sessions" / "s-bar"
        crash_sess.mkdir(parents=True)
        (crash_sess / "journal.jsonl").write_bytes(b"".join(lines[: seq_pre + 1]))

        srv2 = create_agent_server(
            data_dir=crash_dir,
            profiles=[prof],
            providers=[_provider()],
            protocol=MockProtocol([]),
        )
        try:
            s_c = await srv2.open_session("s-bar")
            assert s_c._journal.records.get(subtree_reparent_key("p_wide")) is not None

            # 1) conversations.create() with parent_id rejected with 409 invalid-reparent(reparent-recovery-pending)
            with pytest.raises(ServiceError) as exc_cr:
                await s_c.conversations.create(profile_id="p", parent_id="c_wide", conversation_id="new_kid")
            assert exc_cr.value.code == "invalid-reparent" and exc_cr.value.status == 409
            assert exc_cr.value.details == {
                "conversationId": "c_wide",
                "reason": "reparent-recovery-pending",
            }
            assert s_c.get_conversation("new_kid") is None

            # 2) conversations.create() without parent_id also rejected
            with pytest.raises(ServiceError) as exc_cr2:
                await s_c.conversations.create(profile_id="p", conversation_id="new_root_kid")
            assert exc_cr2.value.code == "invalid-reparent" and exc_cr2.value.status == 409
            assert exc_cr2.value.details["reason"] == "reparent-recovery-pending"

            # 3) conversations.reparent() rejected with 409 invalid-reparent(reparent-recovery-pending)
            with pytest.raises(ServiceError) as exc_rp:
                await s_c.conversations.reparent("c_wide", "main")
            assert exc_rp.value.code == "invalid-reparent" and exc_rp.value.status == 409
            assert exc_rp.value.details == {
                "conversationId": "c_wide",
                "reason": "reparent-recovery-pending",
            }

            # 4) spawn_child_conversation() rejected with 409 invalid-reparent(reparent-recovery-pending)
            with pytest.raises(ServiceError) as exc_sp:
                await spawn_child_conversation(
                    s_c,
                    "c_wide",
                    "t_fake",
                    "c_fake",
                    {"profileId": "p", "conversationId": "sp_kid"},
                )
            assert exc_sp.value.code == "invalid-reparent" and exc_sp.value.status == 409
            assert exc_sp.value.details == {
                "conversationId": "c_wide",
                "reason": "reparent-recovery-pending",
            }

            # 5) After recover(), conversations.create() succeeds with accurate updated depth!
            await s_c.recover()
            assert s_c.get_conversation("p_wide")["depth"] == 2
            assert s_c.get_conversation("c_wide")["depth"] == 3
            created = await s_c.conversations.create(
                profile_id="p", parent_id="c_wide", conversation_id="new_kid_after"
            )
            assert created.record()["depth"] == 4
            await s_c.close()
        finally:
            await srv2.close()

        # 6) Verify update_surface retired future across workspace_instructions-only update!
        entered = asyncio.Event()
        release = asyncio.Event()

        async def _slow_tool(_a: dict[str, Any], _c: Any) -> dict[str, Any]:
            entered.set()
            await release.wait()
            return {"ok": True}

        t_slow = define_tool(
            name="slow_t",
            description="Slow tool",
            parameters={"type": "object"},
            execute=_slow_tool,
        )
        prof_t = define_profile(
            id="p",
            instructions="base",
            models={"default": "prov/m"},
            tools=["slow_t"],
        )
        prof_no_t = define_profile(
            id="p",
            instructions="base",
            models={"default": "prov/m"},
            tools=[],
        )
        srv3 = create_agent_server(
            data_dir=tmp_path / "fix6_retired_ws",
            profiles=[prof_t],
            providers=[_provider()],
            registered_tools=[t_slow],
            workspace_instructions="ws-v1",
            protocol=MockProtocol([
                {"toolCalls": [{"id": "tc_s", "name": "slow_t", "arguments": "{}"}], "stop": "tools"},
                {"text": "done", "stop": "stop"},
            ]),
        )
        try:
            s3 = await srv3.create_session(session_id="s-ws-ret", profile_id="p")
            await s3.submit("go")
            await asyncio.wait_for(entered.wait(), timeout=5.0)

            # First: workspace_instructions-only update -> slow_t NOT retired, retired resolves immediately
            u1 = await srv3.update_surface(workspace_instructions="ws-v2")
            assert u1["changed"] is True
            assert u1["retired"].done() is True

            # Second: now retire slow_t while original execution is STILL in-flight ->
            # retired future MUST stay pending until slow_t completes!
            u2 = await srv3.update_surface(profiles=[prof_no_t], registered_tools=[])
            assert u2["changed"] is True
            assert u2["retired"].done() is False

            release.set()
            await asyncio.wait_for(u2["retired"], timeout=5.0)
            await s3.when_idle(timeout_s=5.0)
            await s3.close()
        finally:
            await srv3.close()

    asyncio.run(run())
