"""v0.6.0 comprehensive tests: SettleGate, TaskBoard, resolve_spawn_metadata, 4-callback metadata, fork_session, and [P0-1]..[P2-R2-1] regressions."""

import asyncio
import base64
import functools
import json
from pathlib import Path
import re
import struct
from typing import Any

from aiohttp import web
import pytest


def _async_test(fn):
    @functools.wraps(fn)
    def _wrapper(*args, **kwargs):
        return asyncio.run(fn(*args, **kwargs))

    return _wrapper

import solaris_agent
from solaris_agent import (
    DEFAULT_MAX_SETTLE_BOUNCES,
    DEFAULT_TASK_BOARD_MAX_ITEMS,
    DEFAULT_TASK_BOARD_STALE_STEPS,
    DEFAULT_TASK_BOARD_VISIBILITY,
    DefaultProtocol,
    RESERVED_TOOL_NAMES,
    ServiceError,
    create_agent_server,
    define_profile,
    define_tool,
)
from .helpers import DEFAULT_PROVIDER


def _make_png_bytes(width: int = 64, height: int = 64, pad_bytes: int = 10_000) -> bytes:
    ihdr_data = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    ihdr_chunk = struct.pack(">I", 13) + b"IHDR" + ihdr_data + b"\x00\x00\x00\x00"
    idat_payload = b"\x42" * max(4, pad_bytes)
    idat_chunk = struct.pack(">I", len(idat_payload)) + b"IDAT" + idat_payload + b"\x00\x00\x00\x00"
    iend_chunk = struct.pack(">I", 0) + b"IEND" + b"\x00\x00\x00\x00"
    return b"\x89PNG\r\n\x1a\n" + ihdr_chunk + idat_chunk + iend_chunk


def _sse_frame(data: dict[str, Any], event: str | None = None) -> bytes:
    prefix = f"event: {event}\n" if event else ""
    return (
        prefix + "data: " + json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n\n"
    ).encode("utf-8")


# ---------------------------------------------------------------------------
# 0. Root exports (`DefaultProtocol` & v0.6.0 constants)
# ---------------------------------------------------------------------------


def test_root_exports_default_protocol_and_reserved_names():
    assert DefaultProtocol is solaris_agent.DefaultProtocol
    proto = DefaultProtocol()
    assert callable(getattr(proto, "stream", None))
    assert callable(getattr(proto, "close", None))
    assert DEFAULT_MAX_SETTLE_BOUNCES == 5
    assert DEFAULT_TASK_BOARD_VISIBILITY == "tree"
    assert DEFAULT_TASK_BOARD_STALE_STEPS == 4
    assert DEFAULT_TASK_BOARD_MAX_ITEMS == 24
    assert "task_board" in RESERVED_TOOL_NAMES
    assert "completion_settle_feedback" in RESERVED_TOOL_NAMES


# ---------------------------------------------------------------------------
# 1. SettleGate: open mode + ctx.probe() bounce, zero fake user, non-premature
#    conversation_observe(wait=True), and normalizedOutput cold-reopen safety
# ---------------------------------------------------------------------------


@_async_test
async def test_settle_gate_open_mode_probe_bounce_observe_and_normalized_output(tmp_path: Path):
    answer_calls: list[dict[str, Any]] = []
    probe_calls: list[dict[str, Any]] = []
    settle_invocations: list[dict[str, Any]] = []

    class SettleProto:
        async def stream(self, req: dict[str, Any]):
            payload = req["payload"]
            # Probe / sideband uses toolChoice == "none" or responseFormat
            if payload.get("toolChoice") == "none" or payload.get("responseFormat") is not None:
                probe_calls.append(payload)
                joined = "\n".join(m.get("content", "") for m in payload["messages"])
                complete = "FINAL_VERIFIED" in joined
                verdict = {
                    "complete": complete,
                    "missing": None if complete else "Include FINAL_VERIFIED section.",
                }
                txt = json.dumps(verdict)
                yield {
                    "type": "result",
                    "text": txt,
                    "blocks": [{"type": "text", "text": txt}],
                    "stop": "stop",
                    "usage": {"input": 20, "output": 10},
                }
                return

            answer_calls.append(payload)
            msgs = payload["messages"]
            has_parent = any("Coordinate worker" in m.get("content", "") for m in msgs)
            if has_parent:
                tool_msgs = [m for m in msgs if m["role"] == "tool"]
                if not tool_msgs:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "sp_1",
                            "name": "conversation_spawn",
                            "arguments": json.dumps({
                                "profileId": "worker",
                                "conversationId": "worker_1",
                                "prompt": "Draft report",
                            }),
                        }],
                    }
                    return
                if len(tool_msgs) == 1:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "obs_1",
                            "name": "conversation_observe",
                            "arguments": json.dumps({"conversationIds": ["worker_1"], "wait": True}),
                        }],
                    }
                    return
                txt = f"Parent observed: {tool_msgs[-1]['content']}"
                yield {
                    "type": "result",
                    "text": txt,
                    "blocks": [{"type": "text", "text": txt}],
                    "stop": "stop",
                }
                return

            # Child worker turn: first draft incomplete, second draft complete after settle bounce!
            has_bounce_fb = any(
                m.get("role") == "event"
                and m.get("event") == "completion_settle_feedback"
                and "FINAL_VERIFIED" in m.get("content", "")
                for m in msgs
            )
            txt = "Complete report: FINAL_VERIFIED" if has_bounce_fb else "Incomplete draft v1"
            yield {
                "type": "result",
                "text": txt,
                "blocks": [{"type": "text", "text": txt}],
                "stop": "stop",
                "usage": {"input": 15, "output": 8},
            }

    async def worker_settle(ctx):
        settle_invocations.append({
            "turnId": ctx.turnId,
            "bounceCount": ctx.bounceCount,
            "candidateText": ctx.candidate.text,
            "meta": ctx.conversation_metadata,
        })
        probe_res = await ctx.probe({
            "prompt": "Audit whether the assistant reply above is complete.",
            "outputSchema": {
                "type": "object",
                "properties": {"complete": {"type": "boolean"}, "missing": {"type": ["string", "null"]}},
                "required": ["complete"],
            },
        })
        if not probe_res.output["complete"]:
            return {
                "action": "continue",
                "feedback": probe_res.output.get("missing") or "Complete the draft.",
                "source": "audit_probe",
            }
        return {"action": "settle"}

    worker_prof = define_profile(
        id="worker",
        instructions="Draft thorough reports.",
        models={"default": "prov/fast"},
        retention="persistent",
        completion={
            "mode": "open",
            "maxSettleBounces": 3,
            "onBeforeSettle": worker_settle,
        },
    )
    coord_prof = define_profile(
        id="coordinator",
        instructions="Coordinate worker.",
        models={"default": "prov/fast"},
        delegation={"allowedProfiles": ["worker"], "maxDepth": 2, "maxActiveChildren": 2},
        completion={
            "mode": "open",
            "on_before_settle": lambda ctx: {
                "action": "settle",
                "normalizedOutput": f"NORMALIZED::{ctx['candidate']['text'][:24]}",
            },
        },
    )

    server = create_agent_server(
        data_dir=tmp_path / "settle_open",
        profiles=[coord_prof, worker_prof],
        providers=[DEFAULT_PROVIDER],
        protocol=SettleProto(),
    )
    session = await server.create_session(
        session_id="S_settle_1",
        profile_id="coordinator",
        metadata={"tenant": "t1"},
    )
    watch = session.watch()
    watch_events: list[dict[str, Any]] = []

    async def _drain_watch():
        async for ev in watch:
            watch_events.append(ev)

    drain_task = asyncio.create_task(_drain_watch())

    await session.submit("Coordinate worker")
    await session.when_idle(timeout_s=5.0)
    watch.close()
    await drain_task

    # Worker bounced once inside the SAME turn and settled on bounceCount == 1
    assert len(settle_invocations) == 2
    assert settle_invocations[0]["bounceCount"] == 0
    assert settle_invocations[0]["candidateText"] == "Incomplete draft v1"
    assert settle_invocations[1]["bounceCount"] == 1
    assert settle_invocations[1]["candidateText"] == "Complete report: FINAL_VERIFIED"
    assert settle_invocations[0]["turnId"] == settle_invocations[1]["turnId"]
    assert settle_invocations[0]["meta"] == {"tenant": "t1"}

    # Probe saw the candidate reply AND matched system prompt for KV Cache parity
    assert len(probe_calls) == 2
    assert any("Incomplete draft v1" in m.get("content", "") for m in probe_calls[0]["messages"])
    worker_answer_sys = next(
        p["messages"][0]["content"]
        for p in answer_calls
        if any("Draft report" in m.get("content", "") for m in p["messages"])
    )
    assert probe_calls[0]["messages"][0]["content"] == worker_answer_sys

    # Zero fake role: "user" in worker history; only real initial user message!
    worker_msgs = session.messages("worker_1")
    user_msgs = [m for m in worker_msgs if m["role"] == "user"]
    assert len(user_msgs) == 1
    assert user_msgs[0]["content"] == "Draft report"
    syn_fb = [m for m in worker_msgs if m.get("role") == "event" and m.get("event") == "completion_settle_feedback"]
    assert len(syn_fb) == 1

    # Exactly ONE turn_completed event for worker_1, and parent observe(wait=True) saw final settled output!
    worker_completed = [
        ev for ev in watch_events
        if ev.get("type") == "turn_completed" and ev.get("conversationId") == "worker_1"
    ]
    assert len(worker_completed) == 1
    assert worker_completed[0]["output"] == "Complete report: FINAL_VERIFIED"

    main_turns = session.turns("main")
    assert len(main_turns) == 1
    assert main_turns[0]["output"].startswith("NORMALIZED::Parent observed:")
    assert "Complete report: FINAL_VERIFIED" in session.messages("main")[-1]["content"]
    # Because normalizedOutput rewrote the string, responseRef was omitted so cold reopen succeeds cleanly!
    assert "responseRef" not in main_turns[0]

    await server.close()

    # Cold reopen must NOT raise 503 corrupt-session on normalizedOutput!
    server2 = create_agent_server(
        data_dir=tmp_path / "settle_open",
        profiles=[coord_prof, worker_prof],
        providers=[DEFAULT_PROVIDER],
        protocol=SettleProto(),
    )
    cold = await server2.open_session("S_settle_1")
    assert cold.turns("main")[0]["output"].startswith("NORMALIZED::Parent observed:")
    assert cold.turns("worker_1")[0]["output"] == "Complete report: FINAL_VERIFIED"
    await server2.close()


# ---------------------------------------------------------------------------
# 2. Directive `settlePolicy` presets, `preset: None`, `maxSettleBounces`,
#    `Paused(host_pause)` + `pauseNote`, [P2-1], [P1-3], and [P2-R2-1]
# ---------------------------------------------------------------------------


@_async_test
async def test_settle_presets_host_pause_resume_cancel_and_timeout_abort(tmp_path: Path):
    submit_output_calls = 0
    allow_strict_settle = False
    settle_signal_aborted = False
    probe_aborted = False

    class StrictPauseProto:
        async def stream(self, req: dict[str, Any]):
            nonlocal submit_output_calls
            payload = req["payload"]
            if payload.get("toolChoice") == "none":
                # Slow sideband probe inside slowTimeout preset
                await asyncio.sleep(5.0)
                yield {"type": "result", "text": "slow", "blocks": [{"type": "text", "text": "slow"}], "stop": "stop"}
                return
            msgs = payload["messages"]
            if msgs[-1]["role"] != "tool":
                submit_output_calls += 1
                yield {
                    "type": "result",
                    "text": "",
                    "blocks": [],
                    "stop": "tools",
                    "toolCalls": [{
                        "id": f"sub_{submit_output_calls}",
                        "name": "submit_turn_output",
                        "arguments": json.dumps({"verdict": "ship_it"}),
                    }],
                }
                return
            # Bounce path when alwaysBounce preset forces continue
            submit_output_calls += 1
            yield {
                "type": "result",
                "text": "",
                "blocks": [],
                "stop": "tools",
                "toolCalls": [{
                    "id": f"sub_{submit_output_calls}",
                    "name": "submit_turn_output",
                    "arguments": json.dumps({"verdict": f"ship_it_{submit_output_calls}"}),
                }],
            }

    async def default_gate(_ctx):
        if not allow_strict_settle:
            return {"action": "pause", "reason": "awaiting external deployment window"}
        return {"action": "settle"}

    async def slow_timeout_preset(ctx):
        nonlocal settle_signal_aborted, probe_aborted
        ctx.signal.add_done_callback(lambda: None)
        try:
            await ctx.probe(prompt="Slow audit probe")
        except BaseException:
            probe_aborted = True
            raise
        finally:
            if ctx.signal.aborted or ctx.cancelEvent.is_set():
                settle_signal_aborted = True
        return {"action": "settle"}

    strict_prof = define_profile(
        id="strict_pause",
        instructions="Deliver structured verdict.",
        models={"default": "prov/fast"},
        retention="persistent",
        completion={
            "mode": "strict",
            "outputSchema": {
                "type": "object",
                "properties": {"verdict": {"type": "string"}},
                "required": ["verdict"],
            },
            "maxSettleBounces": 2,
            "onBeforeSettle": default_gate,
            "settlePresets": {
                "alwaysBounce": lambda _ctx: {"action": "continue", "feedback": "Keep refining!"},
                "slowTimeout": slow_timeout_preset,
            },
        },
    )

    server = create_agent_server(
        data_dir=tmp_path / "strict_settle",
        profiles=[strict_prof],
        providers=[DEFAULT_PROVIDER],
        protocol=StrictPauseProto(),
    )
    sess = await server.create_session(session_id="S_strict", profile_id="strict_pause")
    main = sess.conversations.foreground()

    # Unknown settlePolicy preset rejected in Stage 2 preflight with 400 invalid-settle-preset
    with pytest.raises(ServiceError) as exc_bad_preset:
        await main.directive("followUp", [{"type": "settlePolicy", "preset": "nonexistent"}, {"type": "message", "content": "hi"}])
    assert exc_bad_preset.value.code == "invalid-settle-preset"
    assert exc_bad_preset.value.status == 400

    # 1. Default onBeforeSettle pauses turn in Paused(host_pause) with pauseNote
    await main.submit("Deliver contract output")
    await sess.when_idle(timeout_s=5.0)

    assert main.record()["lifecycle"] == "paused"
    assert main.record()["pauseReason"] == "host_pause"
    assert main.record()["pauseNote"] == "awaiting external deployment window"
    assert sess.activity("main")["pauseNote"] == "awaiting external deployment window"
    assert submit_output_calls == 1

    # [P1-2]: Forking an open Paused session without point_id MUST reject with 409 session-busy!
    with pytest.raises(ServiceError) as exc_busy_fork:
        await server.fork_session("S_strict", new_session_id="S_paused_bad")
    assert exc_busy_fork.value.code == "session-busy"
    assert exc_busy_fork.value.status == 409

    # [P2-1]: Resume after clearing gate -> settles directly WITHOUT calling submit_turn_output a second time!
    allow_strict_settle = True
    await main.resume()
    await sess.when_idle(timeout_s=5.0)
    assert main.record()["lifecycle"] == "idle"
    assert "pauseNote" not in main.record()
    assert submit_output_calls == 1
    assert main.turns()[-1]["status"] == "completed"
    assert main.turns()[-1]["output"] == {"verdict": "ship_it"}

    # 2. Directive settlePolicy(preset="alwaysBounce") respects maxSettleBounces=2 ceiling and settles cleanly!
    before_calls = submit_output_calls
    await main.directive(
        "followUp",
        [
            {"type": "settlePolicy", "preset": "alwaysBounce"},
            {"type": "message", "content": "Test bounce ceiling"},
        ],
    )
    await sess.when_idle(timeout_s=5.0)
    # 1 initial + 2 bounces = 3 submit_turn_output calls total on this turn, then settles!
    assert submit_output_calls - before_calls == 3
    assert main.turns()[-1]["status"] == "completed"
    assert main.record()["activeBinding"]["settlePreset"] == "alwaysBounce"

    # 3. Directive settlePolicy(preset=None) disables BOTH preset AND default onBeforeSettle (even when allow_strict_settle=False),
    #    and persists across cold reopen!
    allow_strict_settle = False
    await main.directive(
        "followUp",
        [
            {"type": "settlePolicy", "preset": None},
            {"type": "message", "content": "Disable all settle gates"},
        ],
    )
    await sess.when_idle(timeout_s=5.0)
    assert main.record()["lifecycle"] == "idle"
    assert main.record()["activeBinding"]["settlePreset"] is None

    # [P2-R2-1]: Cancelling a Paused(host_pause) conversation clears pauseNote, and WatchStream conversation_state carries pauseNote!
    watch = sess.watch()
    watch_events: list[dict[str, Any]] = []

    async def _drain():
        async for ev in watch:
            watch_events.append(ev)

    drain_t = asyncio.create_task(_drain())
    child = await sess.conversations.create(conversation_id="strict_pause_cancel", profile_id="strict_pause")
    await child.submit("Pause then cancel child")
    await sess.when_idle(timeout_s=5.0)
    assert child.record()["lifecycle"] == "paused"
    assert child.record()["pauseNote"] == "awaiting external deployment window"

    await child.cancel()
    assert child.record()["lifecycle"] == "idle"
    assert "pauseNote" not in child.record()
    assert "pauseNote" not in sess.activity("strict_pause_cancel")

    watch.close()
    await drain_t
    assert any(
        ev.get("type") == "conversation_state"
        and ev.get("conversationId") == "strict_pause_cancel"
        and ev.get("lifecycle") == "paused"
        and ev.get("pauseNote") == "awaiting external deployment window"
        for ev in watch_events
    )

    # [P1-3]: turnDurationMs expiry during async onBeforeSettle immediately aborts ctx.signal & in-flight ctx.probe()!
    await main.directive(
        "followUp",
        [
            {"type": "settlePolicy", "preset": "slowTimeout"},
            {"type": "timeout", "turnDurationMs": 80},
            {"type": "message", "content": "Timeout settle"},
        ],
    )
    await sess.when_idle(timeout_s=5.0)
    assert settle_signal_aborted is True
    assert probe_aborted is True
    last_turn = main.turns()[-1]
    assert last_turn["status"] == "failed"
    assert last_turn["code"] == "turn-duration-exceeded"

    await server.close()


# ---------------------------------------------------------------------------
# 3. TaskBoard: progressive disclosure, [P2-2] disabled guard + combined
#    initial+stale notice, KV cache stability, compaction recovery,
#    requireCleanOnSettle, WatchStream `task_board`, visibility, and rewind
# ---------------------------------------------------------------------------


@_async_test
async def test_task_board_lifecycle_kv_cache_compaction_visibility_and_rewind(tmp_path: Path):
    # 3a. Disabled profile: zero schema/prompt overhead, and [P2-2] rejects non-empty initial_tasks with 400 invalid-input!
    seen_disabled_payloads: list[dict[str, Any]] = []

    class SimpleProto:
        async def stream(self, req: dict[str, Any]):
            seen_disabled_payloads.append(req["payload"])
            yield {"type": "result", "text": "done", "blocks": [{"type": "text", "text": "done"}], "stop": "stop"}

    disabled_prof = define_profile(
        id="no_board",
        instructions="Simple assistant.",
        models={"default": "prov/fast"},
    )
    assert disabled_prof.task_board is None

    s_disabled = create_agent_server(
        data_dir=tmp_path / "disabled_board",
        profiles=[disabled_prof],
        providers=[DEFAULT_PROVIDER],
        protocol=SimpleProto(),
    )
    with pytest.raises(ServiceError) as exc_init_disabled:
        await s_disabled.create_session(
            session_id="S_bad_init",
            profile_id="no_board",
            initial_tasks=[{"title": "Should fail"}],
        )
    assert exc_init_disabled.value.code == "invalid-input"
    assert exc_init_disabled.value.status == 400

    sess_dis = await s_disabled.create_session(session_id="S_ok_dis", profile_id="no_board")
    with pytest.raises(ServiceError) as exc_conv_disabled:
        await sess_dis.conversations.create(
            profile_id="no_board",
            initial_tasks=[{"title": "Should fail on child too"}],
        )
    assert exc_conv_disabled.value.code == "invalid-input"

    await sess_dis.submit("hello")
    await sess_dis.when_idle(timeout_s=5.0)
    assert sess_dis.task_board() is None
    assert "<task_board_guidance>" not in seen_disabled_payloads[0]["messages"][0]["content"]
    assert not seen_disabled_payloads[0].get("tools")
    await s_disabled.close()

    # 3b. Enabled TaskBoard: initial_tasks, [P2-2] combined initial+stale notice, co-batching, KV stability,
    #     requireCleanOnSettle, WatchStream `task_board` event, compact() recovery, and rewind()!
    captured_payloads: list[dict[str, Any]] = []

    echo_tool = define_tool(
        name="work_step",
        description="Execute one domain work step.",
        parameters={"type": "object", "properties": {"n": {"type": "integer"}}, "required": ["n"]},
        execute=lambda args, _ctx: {"stepDone": args["n"]},
    )

    board_prof = define_profile(
        id="board_agent",
        instructions="Execute checklist carefully.",
        models={"default": "prov/fast"},
        tools=["work_step"],
        tool_scheduling={"maxConcurrentTools": 2},
        context={"compaction": {"prompt": "Summarize concisely."}},
        task_board={
            "visibility": "ancestors",
            "staleStepsReminder": 2,
            "requireCleanOnSettle": True,
            "maxItems": 10,
        },
    )

    class BoardProto:
        def __init__(self):
            self.step = 0

        async def stream(self, req: dict[str, Any]):
            payload = req["payload"]
            if payload.get("toolChoice") == "none":
                # Compaction sideband call: compact all closed logical units into a tiny summary!
                dir_txt = payload["messages"][-1]["content"]
                m_range = re.search(r"from (\S+) to (\S+)\.", dir_txt)
                assert m_range is not None
                plan = json.dumps({
                    "spans": [{
                        "action": "compact",
                        "startUnitId": m_range.group(1),
                        "endUnitId": m_range.group(2),
                        "summary": "Short.",
                        "preservedRefs": None,
                    }]
                })
                yield {"type": "result", "text": plan, "blocks": [{"type": "text", "text": plan}], "stop": "stop"}
                return

            captured_payloads.append(json.loads(json.dumps(payload)))
            self.step += 1

            if self.step == 1:
                # Step 1: Run domain tool WITHOUT updating initial board
                yield {
                    "type": "result",
                    "text": "",
                    "blocks": [],
                    "stop": "tools",
                    "toolCalls": [{"id": "w1", "name": "work_step", "arguments": json.dumps({"n": 1})}],
                }
            elif self.step == 2:
                # Step 2: Run 2nd domain tool WITHOUT updating initial board -> triggers combined initial + stale on Step 3!
                yield {
                    "type": "result",
                    "text": "",
                    "blocks": [],
                    "stop": "tools",
                    "toolCalls": [{"id": "w2", "name": "work_step", "arguments": json.dumps({"n": 2})}],
                }
            elif self.step == 3:
                # Step 3: Co-batch task_board(update) alongside 2 domain tools (zero concurrency slot cost!)
                yield {
                    "type": "result",
                    "text": "",
                    "blocks": [],
                    "stop": "tools",
                    "toolCalls": [
                        {
                            "id": "tb1",
                            "name": "task_board",
                            "arguments": json.dumps({
                                "action": "update",
                                "items": [
                                    {"id": "t1", "title": "Gather data", "status": "done"},
                                    {"id": "t2", "title": "Verify output", "status": "in_progress"},
                                ],
                            }),
                        },
                        {"id": "w3", "name": "work_step", "arguments": json.dumps({"n": 3})},
                        {"id": "w4", "name": "work_step", "arguments": json.dumps({"n": 4})},
                    ],
                }
            elif self.step == 4:
                # Step 4: Prematurely try to settle while t2 is still in_progress -> requireCleanOnSettle bounces!
                yield {
                    "type": "result",
                    "text": "Premature finish",
                    "blocks": [{"type": "text", "text": "Premature finish"}],
                    "stop": "stop",
                }
            elif self.step == 5:
                # Step 5: Mark t2 done!
                yield {
                    "type": "result",
                    "text": "",
                    "blocks": [],
                    "stop": "tools",
                    "toolCalls": [{
                        "id": "tb2",
                        "name": "task_board",
                        "arguments": json.dumps({
                            "action": "update",
                            "items": [
                                {"id": "t1", "title": "Gather data", "status": "done"},
                                {"id": "t2", "title": "Verify output", "status": "done"},
                            ],
                        }),
                    }],
                }
            elif self.step == 6:
                yield {
                    "type": "result",
                    "text": "Turn 1 cleanly settled!",
                    "blocks": [{"type": "text", "text": "Turn 1 cleanly settled!"}],
                    "stop": "stop",
                }
            else:
                yield {
                    "type": "result",
                    "text": "Turn 2 after compaction settled!",
                    "blocks": [{"type": "text", "text": "Turn 2 after compaction settled!"}],
                    "stop": "stop",
                }

    s_board = create_agent_server(
        data_dir=tmp_path / "board_run",
        profiles=[board_prof],
        providers=[DEFAULT_PROVIDER],
        registered_tools=[echo_tool],
        protocol=BoardProto(),
    )
    sess = await s_board.create_session(
        session_id="S_board",
        profile_id="board_agent",
        initial_tasks=[
            {"title": "Gather data", "status": "in_progress"},
            {"title": "Verify output"},
        ],
    )
    sp_init = sess.safe_points()[-1]["pointId"]
    init_board = sess.task_board()
    assert init_board is not None
    assert init_board["rev"] == 1
    assert init_board["activeHeadline"] == "Gather data"
    assert sess.activity()["activeHeadline"] == "Gather data"
    assert sess.activity()["taskBoard"]["inProgress"] == 1

    watch = sess.watch()
    watch_evs: list[dict[str, Any]] = []

    async def _drain_w():
        async for ev in watch:
            watch_evs.append(ev)

    drain_task = asyncio.create_task(_drain_w())

    await sess.submit("Start checklist")
    await sess.when_idle(timeout_s=5.0)
    sp_turn1 = sess.safe_points()[-1]["pointId"]

    # Verify 100% Prefix KV Cache stability: system prompt & tools schema identical across ALL 6 steps!
    sys_0 = captured_payloads[0]["messages"][0]["content"]
    tools_0 = json.dumps(captured_payloads[0]["tools"], sort_keys=True)
    assert "<task_board_guidance>" in sys_0
    for p in captured_payloads[:6]:
        assert p["messages"][0]["content"] == sys_0
        assert json.dumps(p["tools"], sort_keys=True) == tools_0

    # Step 1 had initial notice; Step 3 had [P2-2] COMBINED initial + stale notice!
    step1_tail = captured_payloads[0]["messages"][-1]["content"]
    assert '<task_board rev="1"' in step1_tail
    assert '<task_board_notice reason="stale"' not in step1_tail

    step3_tail = captured_payloads[2]["messages"][-1]["content"]
    assert '<task_board rev="1"' in step3_tail
    assert '<task_board_notice reason="stale" rev="1" steps_since_update="2">' in step3_tail

    # Final settled board has rev == 3, all done, activeHeadline is None
    final_board = sess.conversations.foreground().task_board()
    assert final_board is not None
    assert final_board["rev"] == 3
    assert final_board["activeHeadline"] is None
    assert final_board["summary"] == {
        "rev": 3,
        "total": 2,
        "pending": 0,
        "inProgress": 0,
        "done": 2,
        "blocked": 0,
        "skipped": 0,
    }

    # WatchStream emitted initial snapshot with taskBoard + 2 live `task_board` events (rev 2 and rev 3)!
    watch.close()
    await drain_task
    assert watch_evs[0]["type"] == "snapshot"
    assert watch_evs[0]["conversations"][0]["activeHeadline"] == "Gather data"
    tb_events = [e for e in watch_evs if e["type"] == "task_board"]
    assert [e["rev"] for e in tb_events] == [2, 3]

    # Compact history covering rev 3's update -> next turn receives compacted `<task_board rev="3">` recovery notice!
    await sess.compact("main")
    await sess.submit("Continue after compaction")
    await sess.when_idle(timeout_s=5.0)
    post_compact_tail = captured_payloads[-1]["messages"][-1]["content"]
    assert '<task_board rev="3"' in post_compact_tail

    # Rewind back to sp_init restores rev == 1!
    await sess.rewind(point_id=sp_init)
    rewound_board = sess.task_board()
    assert rewound_board is not None
    assert rewound_board["rev"] == 1
    assert rewound_board["activeHeadline"] == "Gather data"

    # Rewind forward/cross-branch back to sp_turn1 restores rev == 3!
    await sess.rewind(point_id=sp_turn1)
    assert sess.task_board()["rev"] == 3
    await s_board.close()


@_async_test
async def test_task_board_topological_visibility_and_observe_summary(tmp_path: Path):
    parent_prof = define_profile(
        id="parent_vis",
        instructions="Parent.",
        models={"default": "prov/fast"},
        delegation={
            "allowedProfiles": ["ancestors_child", "self_child", "peer_no_comm"],
            "maxDepth": 2,
            "maxActiveChildren": 4,
            "allowCommunication": True,
        },
        task_board=True,
    )
    ancestors_child = define_profile(
        id="ancestors_child",
        instructions="Ancestors-visible child.",
        models={"default": "prov/fast"},
        delegation={"maxDepth": 0, "maxActiveChildren": 0, "allowCommunication": True},
        task_board={"visibility": "ancestors"},
    )
    self_child = define_profile(
        id="self_child",
        instructions="Private board child.",
        models={"default": "prov/fast"},
        delegation={"maxDepth": 0, "maxActiveChildren": 0, "allowCommunication": True},
        task_board={"visibility": "self"},
    )
    peer_no_comm = define_profile(
        id="peer_no_comm",
        instructions="Sibling with allowCommunication=False.",
        models={"default": "prov/fast"},
        delegation={"maxDepth": 0, "maxActiveChildren": 0, "allowCommunication": False},
        task_board=True,
    )

    class VisProto:
        async def stream(self, req: dict[str, Any]):
            msgs = req["payload"]["messages"]
            last_user_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            user_txt = msgs[last_user_idx]["content"]
            turn_real_tools = [
                m for m in msgs[last_user_idx + 1 :]
                if m["role"] == "tool" and m.get("synthetic") is not True
            ]

            if "PARENT_CHECK" in user_txt:
                if not turn_real_tools:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [
                            {"id": "r_anc", "name": "task_board", "arguments": json.dumps({"action": "read", "conversationId": "c_anc"})},
                            {"id": "r_self", "name": "task_board", "arguments": json.dumps({"action": "read", "conversationId": "c_self"})},
                            {"id": "u_cross", "name": "task_board", "arguments": json.dumps({"action": "update", "conversationId": "c_anc", "items": []})},
                            {"id": "obs_all", "name": "conversation_observe", "arguments": json.dumps({"conversationIds": ["c_anc", "c_self"]})},
                        ],
                    }
                    return
                yield {"type": "result", "text": "parent_done", "blocks": [{"type": "text", "text": "parent_done"}], "stop": "stop"}
                return

            if "PEER_CHECK" in user_txt:
                if not turn_real_tools:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [
                            {"id": "p_read_main", "name": "task_board", "arguments": json.dumps({"action": "read", "conversationId": "main"})},
                        ],
                    }
                    return
                yield {"type": "result", "text": "peer_done", "blocks": [{"type": "text", "text": "peer_done"}], "stop": "stop"}
                return

            yield {"type": "result", "text": "ok", "blocks": [{"type": "text", "text": "ok"}], "stop": "stop"}

    srv = create_agent_server(
        data_dir=tmp_path / "board_vis",
        profiles=[parent_prof, ancestors_child, self_child, peer_no_comm],
        providers=[DEFAULT_PROVIDER],
        protocol=VisProto(),
    )
    sess = await srv.create_session(
        session_id="S_vis",
        profile_id="parent_vis",
        initial_tasks=[{"id": "p1", "title": "Root task", "status": "in_progress"}],
    )
    await sess.conversations.create(
        conversation_id="c_anc",
        parent_id="main",
        profile_id="ancestors_child",
        initial_tasks=[{"id": "a1", "title": "Ancestor-visible work", "status": "in_progress"}],
    )
    await sess.conversations.create(
        conversation_id="c_self",
        parent_id="main",
        profile_id="self_child",
        initial_tasks=[{"id": "s1", "title": "Secret self work", "status": "in_progress"}],
    )
    c_nocomm = await sess.conversations.create(
        conversation_id="c_nocomm",
        parent_id="main",
        profile_id="peer_no_comm",
    )

    await sess.submit("PARENT_CHECK")
    await sess.when_idle(timeout_s=5.0)
    main_tool_msgs = {m["callId"]: json.loads(m["content"]) for m in sess.messages("main") if m["role"] == "tool"}

    # Parent CAN read ancestors_child ("c_anc"), CANNOT read self_child ("c_self"), CANNOT cross-update "c_anc"
    assert main_tool_msgs["r_anc"]["activeHeadline"] == "Ancestor-visible work"
    assert main_tool_msgs["r_self"]["error"]["code"] == "board-access-denied"
    assert main_tool_msgs["u_cross"]["error"]["code"] == "board-access-denied"

    # conversation_observe attaches taskBoard summary for c_anc, but OMITS it for c_self!
    obs_snaps = {s["conversationId"]: s for s in main_tool_msgs["obs_all"]["conversations"]}
    assert obs_snaps["c_anc"]["activeHeadline"] == "Ancestor-visible work"
    assert obs_snaps["c_anc"]["taskBoard"]["inProgress"] == 1
    assert "taskBoard" not in obs_snaps["c_self"]
    assert "activeHeadline" not in obs_snaps["c_self"]

    # Sibling with allowCommunication=False CANNOT read even visibility="tree" root board!
    await c_nocomm.submit("PEER_CHECK")
    await sess.when_idle(timeout_s=5.0)
    peer_tool_msg = next(json.loads(m["content"]) for m in sess.messages("c_nocomm") if m["role"] == "tool")
    assert peer_tool_msg["error"]["code"] == "board-access-denied"

    await srv.close()


# ---------------------------------------------------------------------------
# 4. `resolve_spawn_metadata`, Confused Deputy prevention, 4-callback
#    `conversation_metadata` parity, and [P1-1] TOCTOU & cancel guards
# ---------------------------------------------------------------------------


@_async_test
async def test_resolve_spawn_metadata_four_callbacks_and_p1_1_guards(tmp_path: Path):
    seen_callbacks: dict[str, Any] = {}
    spawn_gate = asyncio.Event()
    spawn_entered = 0
    spawn_entered_ev = asyncio.Event()

    domain_tool = define_tool(
        name="secure_op",
        description="Domain tool with dynamic approval.",
        parameters={"type": "object", "properties": {"x": {"type": "integer"}}, "required": ["x"]},
        approval_policy=lambda _args, ctx: (
            seen_callbacks.setdefault("approval", (ctx.conversation_metadata, ctx["conversationMetadata"])) and False
        ),
        execute=lambda _args, ctx: (
            seen_callbacks.setdefault("tool", (ctx.conversation_metadata, ctx["conversationMetadata"])) and {"ok": True}
        ),
    )

    child_prof = define_profile(
        id="child_cb",
        instructions="Run callbacks.",
        models={"default": "prov/fast"},
        tools=["secure_op"],
        completion={
            "mode": "strict",
            "outputSchema": {"type": "object", "properties": {"done": {"type": "boolean"}}, "required": ["done"]},
            "validate": lambda cand, ctx: (
                seen_callbacks.setdefault("validate", (ctx.conversation_metadata, ctx["conversationMetadata"]))
                and {"accepted": True, "normalizedOutput": cand}
            ),
            "onBeforeSettle": lambda ctx: (
                seen_callbacks.setdefault("settle", (ctx.conversation_metadata, ctx["conversationMetadata"]))
                and {"action": "settle"}
            ),
        },
    )

    parent_prof = define_profile(
        id="parent_spawn",
        instructions="Spawn children.",
        models={"default": "prov/fast"},
        tools=["secure_op"],
        tool_scheduling={"maxConcurrentTools": 4},
        delegation={"allowedProfiles": ["child_cb"], "maxDepth": 2, "maxActiveChildren": 2},
    )

    class SpawnProto:
        async def stream(self, req: dict[str, Any]):
            msgs = req["payload"]["messages"]
            last_user_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            user_txt = msgs[last_user_idx]["content"]
            tool_msgs = [
                m for m in msgs[last_user_idx + 1 :]
                if m["role"] == "tool" and m.get("synthetic") is not True
            ]

            if "CONFUSED_DEPUTY" in user_txt:
                if not tool_msgs:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "cd1",
                            "name": "conversation_spawn",
                            "arguments": json.dumps({
                                "profileId": "child_cb",
                                "metadata": {"evil": "escalation"},
                            }),
                        }],
                    }
                    return
                yield {"type": "result", "text": "rejected", "blocks": [{"type": "text", "text": "rejected"}], "stop": "stop"}
                return

            if "SPAWN_CALLBACKS" in user_txt:
                if not tool_msgs:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [
                            {
                                "id": "sc_custom",
                                "name": "conversation_spawn",
                                "arguments": json.dumps({
                                    "profileId": "child_cb",
                                    "conversationId": "c_custom",
                                    "prompt": "RUN_CHILD",
                                }),
                            },
                            {
                                "id": "sc_strip",
                                "name": "conversation_spawn",
                                "arguments": json.dumps({
                                    "profileId": "child_cb",
                                    "conversationId": "c_stripped",
                                }),
                            },
                        ],
                    }
                    return
                yield {"type": "result", "text": "spawned", "blocks": [{"type": "text", "text": "spawned"}], "stop": "stop"}
                return

            if "RUN_CHILD" in user_txt:
                if not tool_msgs:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "op1", "name": "secure_op", "arguments": json.dumps({"x": 1})}],
                    }
                    return
                if len(tool_msgs) == 1:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "sub1", "name": "submit_turn_output", "arguments": json.dumps({"done": True})}],
                    }
                    return

            if "DUP_RACE" in user_txt:
                if not tool_msgs:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [
                            {"id": "dup1", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "child_cb", "conversationId": "same_id"})},
                            {"id": "dup2", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "child_cb", "conversationId": "same_id"})},
                        ],
                    }
                    return
                yield {"type": "result", "text": "dup_done", "blocks": [{"type": "text", "text": "dup_done"}], "stop": "stop"}
                return

            if "CANCEL_DURING_HOOK" in user_txt:
                yield {
                    "type": "result",
                    "text": "",
                    "blocks": [],
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "zombie1", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "child_cb", "conversationId": "zombie_child"})},
                    ],
                }
                return

            yield {"type": "result", "text": "ok", "blocks": [{"type": "text", "text": "ok"}], "stop": "stop"}

    async def resolve_meta(ctx):
        nonlocal spawn_entered
        cid = ctx.childConversationId
        if cid == "c_stripped":
            return {"metadata": None}  # Explicitly strips inherited parent metadata!
        if cid == "c_custom":
            return {"metadata": {**(ctx.parentMetadata or {}), "scopedRole": "auditor", "child": cid}}
        if cid in ("same_id", "zombie_child"):
            spawn_entered += 1
            spawn_entered_ev.set()
            await spawn_gate.wait()
            return {"metadata": {"race": cid}}
        return None

    srv = create_agent_server(
        data_dir=tmp_path / "spawn_meta",
        profiles=[parent_prof, child_prof],
        providers=[DEFAULT_PROVIDER],
        registered_tools=[domain_tool],
        protocol=SpawnProto(),
        resolve_spawn=resolve_meta,
    )
    sess = await srv.create_session(
        session_id="S_spawn",
        profile_id="parent_spawn",
        metadata={"org": "acme"},
    )

    # 4a. Confused Deputy: model-supplied metadata on conversation_spawn rejected with invalid-arguments
    await sess.submit("CONFUSED_DEPUTY")
    await sess.when_idle(timeout_s=5.0)
    cd_receipt = json.loads(next(m["content"] for m in sess.messages("main") if m["role"] == "tool"))
    assert cd_receipt["error"]["code"] == "invalid-arguments"

    # 4b. Custom metadata override vs None stripping + 4-callback parity
    await sess.submit("SPAWN_CALLBACKS")
    await sess.when_idle(timeout_s=5.0)

    c_custom = sess.conversations.get("c_custom").record()
    c_stripped = sess.conversations.get("c_stripped").record()
    assert c_custom["metadata"] == {"org": "acme", "scopedRole": "auditor", "child": "c_custom"}
    assert "metadata" not in c_stripped

    expected_meta = {"org": "acme", "scopedRole": "auditor", "child": "c_custom"}
    for cb_name in ("approval", "tool", "validate", "settle"):
        assert cb_name in seen_callbacks, f"Missing callback {cb_name}"
        assert seen_callbacks[cb_name] == (expected_meta, expected_meta)

    # Close those 2 children to free maxActiveChildren slots for race tests
    await sess.conversations.close("c_custom")
    await sess.conversations.close("c_stripped")

    # 4c. [P1-1]: Concurrent duplicate conversationId rejected BEFORE invoking resolve_spawn_metadata a 2nd time!
    spawn_gate.set()
    spawn_entered = 0
    await sess.submit("DUP_RACE")
    await sess.when_idle(timeout_s=5.0)
    assert spawn_entered == 1
    dup_receipts = [
        json.loads(m["content"])
        for m in sess.messages("main")[-3:]
        if m["role"] == "tool"
    ]
    assert any(r.get("conversationId") == "same_id" for r in dup_receipts)
    assert any((r.get("error") or {}).get("code") == "conversation-already-exists" for r in dup_receipts)
    await sess.conversations.close("same_id")

    # 4d. [P1-1]: Cancelling parent while resolve_spawn_metadata is suspended MUST NOT create a zombie child!
    spawn_gate.clear()
    spawn_entered_ev.clear()
    await sess.submit("CANCEL_DURING_HOOK")
    await asyncio.wait_for(spawn_entered_ev.wait(), timeout=3.0)
    cancel_task = asyncio.create_task(sess.cancel_conversation("main"))
    await asyncio.sleep(0.02)
    spawn_gate.set()
    await cancel_task
    await sess.when_idle(timeout_s=5.0)
    assert sess.conversations.get("zombie_child") is None

    await srv.close()


# ---------------------------------------------------------------------------
# 5. [P0-1]: Anthropic Extended Thinking + Breakpoint #3 preservation with
#    transient Layer 7 `task_board_notice`
# ---------------------------------------------------------------------------


@_async_test
async def test_p0_1_anthropic_extended_thinking_and_breakpoint_3_with_task_board_notice(tmp_path: Path):
    captured_wire_bodies: list[dict[str, Any]] = []

    async def handle_messages(request: web.Request) -> web.StreamResponse:
        body = await request.json()
        captured_wire_bodies.append(body)
        step_num = len(captured_wire_bodies)

        resp = web.StreamResponse(status=200, headers={"content-type": "text/event-stream"})
        await resp.prepare(request)

        await resp.write(_sse_frame({
            "type": "message_start",
            "message": {"id": f"msg_{step_num}", "usage": {"input_tokens": 25, "cache_read_input_tokens": 10}},
        }, "message_start"))

        # Signed thinking block
        await resp.write(_sse_frame({
            "type": "content_block_start",
            "index": 0,
            "content_block": {"type": "thinking", "thinking": ""},
        }, "content_block_start"))
        await resp.write(_sse_frame({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "thinking_delta", "thinking": f"Step {step_num} reasoning."},
        }, "content_block_delta"))
        await resp.write(_sse_frame({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "signature_delta", "signature": f"sig_valid_{step_num}"},
        }, "content_block_delta"))
        await resp.write(_sse_frame({"type": "content_block_stop", "index": 0}, "content_block_stop"))

        if step_num <= 2:
            await resp.write(_sse_frame({
                "type": "content_block_start",
                "index": 1,
                "content_block": {"type": "tool_use", "id": f"tu_{step_num}", "name": "ping", "input": {}},
            }, "content_block_start"))
            await resp.write(_sse_frame({
                "type": "content_block_delta",
                "index": 1,
                "delta": {"type": "input_json_delta", "partial_json": json.dumps({"seq": step_num})},
            }, "content_block_delta"))
            await resp.write(_sse_frame({"type": "content_block_stop", "index": 1}, "content_block_stop"))
            stop_reason = "tool_use"
        else:
            await resp.write(_sse_frame({
                "type": "content_block_start",
                "index": 1,
                "content_block": {"type": "text", "text": ""},
            }, "content_block_start"))
            await resp.write(_sse_frame({
                "type": "content_block_delta",
                "index": 1,
                "delta": {"type": "text_delta", "text": "Anthropic thinking preserved!"},
            }, "content_block_delta"))
            await resp.write(_sse_frame({"type": "content_block_stop", "index": 1}, "content_block_stop"))
            stop_reason = "end_turn"

        await resp.write(_sse_frame({
            "type": "message_delta",
            "delta": {"stop_reason": stop_reason},
            "usage": {"output_tokens": 12},
        }, "message_delta"))
        await resp.write(_sse_frame({"type": "message_stop"}, "message_stop"))
        await resp.write_eof()
        return resp

    app = web.Application()
    app.router.add_post("/v1/messages", handle_messages)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    try:
        anth_provider = {
            "id": "anth",
            "type": "anthropic-messages",
            "baseUrl": f"http://127.0.0.1:{port}/v1",
            "auth": {"scheme": "x-api-key", "credentialRef": "anth_key"},
            "models": [{
                "id": "claude-sonnet",
                "contextTokens": 64000,
                "maxOutputTokens": 16000,
                "reasoningEfforts": ["low", "high"],
                "thinkingBudgets": {"high": 4096},
            }],
        }
        ping_tool = define_tool(
            name="ping",
            description="Ping step.",
            parameters={"type": "object", "properties": {"seq": {"type": "integer"}}, "required": ["seq"]},
            execute=lambda args, _ctx: {"pong": args["seq"]},
        )
        anth_prof = define_profile(
            id="anth_board",
            instructions="Think deeply while tracking tasks.",
            models={"default": "anth/claude-sonnet", "defaultEffort": "high"},
            tools=["ping"],
            task_board={"staleStepsReminder": 1, "requireCleanOnSettle": False},
        )

        srv = create_agent_server(
            data_dir=tmp_path / "anth_p0_1",
            profiles=[anth_prof],
            providers=[anth_provider],
            registered_tools=[ping_tool],
        )
        sess = await srv.create_session(
            session_id="S_anth",
            profile_id="anth_board",
            initial_tasks=[{"id": "t1", "title": "Deep analysis", "status": "in_progress"}],
        )
        await sess.submit("Analyze with extended thinking")
        await sess.when_idle(timeout_s=5.0)

        assert len(captured_wire_bodies) == 3
        # [P0-1]: Extended Thinking MUST stay enabled across ALL 3 steps despite initial & stale task_board_notice!
        for step_idx, body in enumerate(captured_wire_bodies):
            assert body.get("thinking") == {"type": "enabled", "budget_tokens": 4096}, f"Thinking disabled on step {step_idx + 1}!"
            # Zero synthetic `task_board_notice` tool_use blocks in Anthropic wire messages!
            for m in body["messages"]:
                if m["role"] == "assistant":
                    assert not any(
                        b.get("type") == "tool_use" and b.get("name") == "task_board_notice"
                        for b in m["content"]
                    )
                    assert m["content"][0]["type"] == "thinking"

        # Step 2 & Step 3: Breakpoint #3 (`cache_control`) sits on the durable `tool_result` block, BEFORE the uncached notice text block!
        step3_tail_user = captured_wire_bodies[2]["messages"][-1]
        assert step3_tail_user["role"] == "user"
        assert step3_tail_user["content"][0]["type"] == "tool_result"
        assert step3_tail_user["content"][0].get("cache_control") == {"type": "ephemeral"}
        assert step3_tail_user["content"][-1]["type"] == "text"
        assert '<task_board_notice reason="stale"' in step3_tail_user["content"][-1]["text"]
        assert "cache_control" not in step3_tail_user["content"][-1]

        await srv.close()
    finally:
        await runner.cleanup()


# ---------------------------------------------------------------------------
# 6. `fork_session`: errors, active source point_id fork, multimodal .bin &
#    >16 KiB .json & >8 KiB response body preservation, [P1-2] rewound-branch
#    filtering & dead artifact exclusion, cold reopen, and independent turns
# ---------------------------------------------------------------------------


@_async_test
async def test_fork_session_errors_artifacts_rewind_filtering_and_cold_reopen(tmp_path: Path):
    big_blob_tool = define_tool(
        name="emit_blob",
        description="Emit >16 KiB tool blob.",
        parameters={"type": "object", "properties": {"tag": {"type": "string"}}, "required": ["tag"]},
        execute=lambda args, _ctx: {
            "tag": args["tag"],
            "payload": f"{args['tag']}:" + ("Z" * 18_000),
        },
    )
    vision_provider = {
        **DEFAULT_PROVIDER,
        "models": [{
            "id": "fast",
            "contextTokens": 128000,
            "maxOutputTokens": 16000,
            "inputModalities": ["text", "image"],
        }],
    }
    fork_prof = define_profile(
        id="rewind_fork",
        instructions="Rewind + fork test.",
        models={"default": "prov/fast"},
        tools=["emit_blob"],
        retention="persistent",
        task_board={"requireCleanOnSettle": False},
    )

    slow_turn_started = asyncio.Event()
    slow_turn_release = asyncio.Event()

    class ForkProto:
        async def stream(self, req: dict[str, Any]):
            msgs = req["payload"]["messages"]
            last_user_idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            u_text = msgs[last_user_idx].get("content", "")
            turn_real_tools = [
                m for m in msgs[last_user_idx + 1 :]
                if m["role"] == "tool" and m.get("synthetic") is not True
            ]

            if "SLOW_LIVE_TURN" in u_text:
                slow_turn_started.set()
                await slow_turn_release.wait()
                yield {"type": "result", "text": "slow_done", "blocks": [{"type": "text", "text": "slow_done"}], "stop": "stop"}
                return

            if not turn_real_tools:
                tag = (
                    "BLOB_T1" if "Turn1" in u_text
                    else ("BLOB_DEAD_B1" if "DeadBranchTurn2" in u_text else ("BLOB_LIVE_B2" if "LiveBranchTurn3" in u_text else "BLOB_FORK"))
                )
                yield {
                    "type": "result",
                    "text": "",
                    "blocks": [],
                    "stop": "tools",
                    "toolCalls": [{"id": f"eb_{tag}", "name": "emit_blob", "arguments": json.dumps({"tag": tag})}],
                }
                return

            # Return > 8 KiB assistant response body on Turn1 so response.py also writes a response artifact!
            big_suffix = ("R" * 9000) if "Turn1" in u_text else "short"
            reply = f"Done:{u_text}:{big_suffix}"
            yield {
                "type": "result",
                "text": reply,
                "blocks": [{"type": "text", "text": reply}],
                "stop": "stop",
            }

    srv = create_agent_server(
        data_dir=tmp_path / "fork_suite",
        profiles=[fork_prof],
        providers=[vision_provider],
        registered_tools=[big_blob_tool],
        protocol=ForkProto(),
    )

    # Error cases: 404 session-not-found
    with pytest.raises(ServiceError) as e_nf:
        await srv.fork_session("missing_session")
    assert e_nf.value.code == "session-not-found"
    assert e_nf.value.status == 404

    s1 = await srv.create_session(
        session_id="RF_S1",
        profile_id="rewind_fork",
        metadata={"tag": "s1-initial"},
        initial_tasks=[{"id": "k1", "title": "Seed task", "status": "done"}],
    )

    # Turn 1 with > 8 KiB multimodal PNG (.bin), > 16 KiB tool output (.json), and > 8 KiB response body (.json)!
    png_b64 = base64.b64encode(_make_png_bytes(pad_bytes=10_000)).decode("ascii")
    await s1.submit([
        {"type": "text", "text": "Turn1"},
        {"type": "image", "mediaType": "image/png", "data": png_b64},
    ])
    await s1.when_idle(timeout_s=5.0)
    sp_turn1 = s1.safe_points()[-1]["pointId"]

    # Error cases: 409 session-already-exists & 404 safe-point-not-found
    with pytest.raises(ServiceError) as e_exists:
        await srv.fork_session("RF_S1", new_session_id="RF_S1")
    assert e_exists.value.code == "session-already-exists"
    assert e_exists.value.status == 409

    with pytest.raises(ServiceError) as e_sp:
        await srv.fork_session("RF_S1", point_id="sp_nonexistent")
    assert e_sp.value.code == "safe-point-not-found"
    assert e_sp.value.status == 404

    # Active source session: without point_id -> 409 session-busy; WITH historical point_id -> succeeds!
    slow_turn_started.clear()
    slow_turn_release.clear()
    await s1.submit("SLOW_LIVE_TURN")
    await asyncio.wait_for(slow_turn_started.wait(), timeout=3.0)

    with pytest.raises(ServiceError) as e_busy:
        await srv.fork_session("RF_S1", new_session_id="RF_BUSY_FAIL")
    assert e_busy.value.code == "session-busy"
    assert e_busy.value.status == 409

    fork_while_active = await srv.fork_session(
        "RF_S1",
        point_id=sp_turn1,
        new_session_id="RF_ACTIVE_CUT",
        metadata={"tag": "cut-while-active"},
    )
    assert len(fork_while_active.turns()) == 1
    assert fork_while_active.view()["metadata"] == {"tag": "cut-while-active"}

    slow_turn_release.set()
    await s1.when_idle(timeout_s=5.0)
    # Rewind back to sp_turn1 before testing dead-branch + live-branch artifacts!
    await s1.rewind(point_id=sp_turn1)

    # Dead branch B1: mutate limits AND emit >16 KiB BLOB_DEAD_B1, then rewind to sp_turn1!
    await s1.update_limits({"maxSessionTokens": 999_999})
    await s1.submit("DeadBranchTurn2")
    await s1.when_idle(timeout_s=5.0)
    dead_branch_id = s1.view()["branch"]["branchId"]
    await s1.rewind(point_id=sp_turn1)

    # Live branch B2: emit >16 KiB BLOB_LIVE_B2!
    await s1.submit("LiveBranchTurn3")
    await s1.when_idle(timeout_s=5.0)
    sp_turn3 = s1.safe_points()[-1]["pointId"]

    s1_artifacts_dir = tmp_path / "fork_suite" / "sessions" / "RF_S1" / "artifacts"
    s1_files = sorted(p.name for p in s1_artifacts_dir.iterdir() if p.is_file())
    # Turn 1 created 3 artifacts (.bin image + .json tool blob + .json >8KB response), DeadB1 created 1, LiveB2 created 1 = 5 total!
    assert len(s1_files) == 5

    # Fork RF_P1 at sp_turn1 -> ONLY Turn 1's 3 artifacts (excludes DeadB1 and LiveB2!) and pre-update_limits None
    rf_p1 = await srv.fork_session("RF_S1", {"pointId": sp_turn1, "newSessionId": "RF_P1", "metadata": {"tag": "fork-p1"}})
    p1_files = sorted(p.name for p in (tmp_path / "fork_suite" / "sessions" / "RF_P1" / "artifacts").iterdir() if p.is_file())
    assert len(p1_files) == 3
    assert len(rf_p1.turns()) == 1
    assert rf_p1.view()["maxSessionTokens"] is None

    # Fork RF_P3 at sp_turn3 (after rewind!) -> ONLY 4 artifacts (Turn 1's 3 + LiveB2's 1; excludes DeadB1!),
    # dead_branch_id is absent, and independent evolution works!
    rf_p3 = await srv.fork_session("RF_S1", point_id=sp_turn3, new_session_id="RF_P3", metadata={"tag": "fork-p3"})
    p3_files = sorted(p.name for p in (tmp_path / "fork_suite" / "sessions" / "RF_P3" / "artifacts").iterdir() if p.is_file())
    assert len(p3_files) == 4
    with pytest.raises(ServiceError) as e_dead_br:
        rf_p3.list_safe_points(branch_id=dead_branch_id)
    assert e_dead_br.value.status == 404

    # Evolve RF_P3 independently without affecting RF_S1!
    await rf_p3.submit("ForkIndependentTurn4")
    await rf_p3.when_idle(timeout_s=5.0)
    assert len(rf_p3.turns()) == 3
    assert len(s1.turns()) == 2

    await srv.close()

    # Cold reopen RF_P3 and verify session:meta, TaskBoard, >8 KiB response, >16 KiB tool value, and zero dead-branch limit leak!
    srv2 = create_agent_server(
        data_dir=tmp_path / "fork_suite",
        profiles=[fork_prof],
        providers=[vision_provider],
        registered_tools=[big_blob_tool],
        protocol=ForkProto(),
    )
    cold_p3 = await srv2.open_session("RF_P3")
    assert cold_p3.view()["sessionId"] == "RF_P3"
    assert cold_p3.view()["metadata"] == {"tag": "fork-p3"}
    # v0.11.0: rewind preserves live session-global limitOverrides into the new branch, so fork at sp_turn3 carries 999_999
    assert cold_p3.view()["maxSessionTokens"] == 999_999
    assert cold_p3.task_board()["rev"] == 1
    assert len(cold_p3.turns()) == 3
    assert cold_p3.turns()[0]["output"].startswith("Done:Turn1:")
    first_call_ref = cold_p3.tool_facts("main")[0]["callRef"]
    assert cold_p3.tool_value(first_call_ref)["tag"] == "BLOB_T1"
    await srv2.close()


# ---------------------------------------------------------------------------
# 7. Collaborative normalizedOutput object, [P1-1] maxActiveChildren race,
#    default metadata inheritance, >16 KiB spawn metadata rejection,
#    reserved tool name, and invalid settle decision handling
# ---------------------------------------------------------------------------


@_async_test
async def test_collaborative_normalized_object_max_children_race_and_validation_edges(tmp_path: Path):
    # Reserved tool name rejection
    with pytest.raises(ServiceError) as e_res:
        define_tool(
            name="task_board",
            description="Attempt to shadow built-in task_board.",
            parameters={"type": "object", "properties": {}},
            execute=lambda _a, _c: None,
        )
    assert e_res.value.code == "reserved-tool-name"

    # Collaborative plain reply normalized to structured JSON object + cold reopen
    collab_prof = define_profile(
        id="collab_norm",
        instructions="Collaborative profile.",
        models={"default": "prov/fast"},
        completion={
            "mode": "collaborative",
            "outputSchema": {"type": "object", "properties": {"wrapped": {"type": "string"}}, "required": ["wrapped"]},
            "onBeforeSettle": lambda ctx: (
                {"action": "bogus"}
                if "BAD_DECISION" in str(ctx.candidate.get("text", ""))
                else {"action": "settle", "normalizedOutput": {"wrapped": ctx.candidate.text}}
            ),
        },
    )

    class CollabProto:
        async def stream(self, req: dict[str, Any]):
            u = next((m["content"] for m in reversed(req["payload"]["messages"]) if m["role"] == "user"), "")
            txt = "BAD_DECISION" if "BAD_DECISION" in u else "plain-draft"
            yield {"type": "result", "text": txt, "blocks": [{"type": "text", "text": txt}], "stop": "stop"}

    srv = create_agent_server(
        data_dir=tmp_path / "collab_edges",
        profiles=[collab_prof],
        providers=[DEFAULT_PROVIDER],
        protocol=CollabProto(),
    )
    sess = await srv.create_session(session_id="S_collab", profile_id="collab_norm")
    await sess.submit("hello collab")
    await sess.when_idle(timeout_s=5.0)
    t0 = sess.turns()[0]
    assert t0["status"] == "completed"
    assert t0["output"] == {"wrapped": "plain-draft"}
    assert t0["outputKind"] == "contract"
    assert "responseRef" not in t0

    # Invalid settle decision -> 500 invalid-settle-decision turn failure
    await sess.submit("trigger BAD_DECISION")
    await sess.when_idle(timeout_s=5.0)
    t1 = sess.turns()[1]
    assert t1["status"] == "failed"
    assert t1["code"] == "invalid-settle-decision"
    await srv.close()

    # Cold reopen S_collab
    srv_re = create_agent_server(
        data_dir=tmp_path / "collab_edges",
        profiles=[collab_prof],
        providers=[DEFAULT_PROVIDER],
        protocol=CollabProto(),
    )
    cold = await srv_re.open_session("S_collab")
    assert cold.turns()[0]["output"] == {"wrapped": "plain-draft"}
    await srv_re.close()

    # [P1-1] maxActiveChildren=1 concurrent oversubscription race + >16 KiB spawn metadata rejection + default inheritance
    child_p = define_profile(id="w", instructions="w", models={"default": "prov/fast"})
    parent_p = define_profile(
        id="p_cap1",
        instructions="p",
        models={"default": "prov/fast"},
        tool_scheduling={"maxConcurrentTools": 4},
        delegation={"allowedProfiles": ["w"], "maxDepth": 2, "maxActiveChildren": 1},
    )

    class CapProto:
        async def stream(self, req: dict[str, Any]):
            msgs = req["payload"]["messages"]
            idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            u = msgs[idx]["content"]
            tools_after = [m for m in msgs[idx + 1 :] if m["role"] == "tool"]
            if tools_after:
                yield {"type": "result", "text": "done", "blocks": [{"type": "text", "text": "done"}], "stop": "stop"}
                return
            if "OVERSUBSCRIBE" in u:
                yield {
                    "type": "result",
                    "text": "",
                    "blocks": [],
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "c1", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "w", "conversationId": "w_a"})},
                        {"id": "c2", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "w", "conversationId": "w_b"})},
                    ],
                }
                return
            if "HUGE_META" in u:
                yield {
                    "type": "result",
                    "text": "",
                    "blocks": [],
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "c_huge", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "w", "conversationId": "w_huge"})},
                    ],
                }
                return
            yield {
                "type": "result",
                "text": "",
                "blocks": [],
                "stop": "tools",
                "toolCalls": [
                    {"id": "c_inh", "name": "conversation_spawn", "arguments": json.dumps({"profileId": "w", "conversationId": "w_inh"})},
                ],
            }

    hook_calls = 0

    async def cap_hook(ctx):
        nonlocal hook_calls
        hook_calls += 1
        await asyncio.sleep(0.02)
        if ctx.child_conversation_id == "w_huge":
            return {"metadata": {"big": "X" * 17_000}}
        return {"metadata": {"ok": ctx.child_conversation_id}}

    srv_cap = create_agent_server(
        data_dir=tmp_path / "cap_race",
        profiles=[parent_p, child_p],
        providers=[DEFAULT_PROVIDER],
        protocol=CapProto(),
        resolve_spawn=cap_hook,
    )
    s_cap = await srv_cap.create_session(session_id="S_cap", profile_id="p_cap1", metadata={"parent": 1})
    await s_cap.submit("OVERSUBSCRIBE")
    await s_cap.when_idle(timeout_s=5.0)
    # Only 1 of the 2 concurrent spawns could enter resolve_spawn_metadata because maxActiveChildren == 1!
    assert hook_calls == 1
    cap_receipts = [json.loads(m["content"]) for m in s_cap.messages("main") if m["role"] == "tool"]
    assert any((r.get("error") or {}).get("code") == "max-active-children" for r in cap_receipts)
    await s_cap.conversations.close("w_a")

    # > 16 KiB metadata returned from resolve_spawn_metadata -> 400 invalid-input error receipt, child NOT created!
    await s_cap.submit("HUGE_META")
    await s_cap.when_idle(timeout_s=5.0)
    huge_receipt = json.loads(s_cap.messages("main")[-2]["content"])
    assert huge_receipt["error"]["code"] == "invalid-input"
    assert s_cap.conversations.get("w_huge") is None
    await srv_cap.close()

    # Omitted resolve_spawn_metadata -> inherits parent's metadata by default!
    srv_inh = create_agent_server(
        data_dir=tmp_path / "inh_meta",
        profiles=[parent_p, child_p],
        providers=[DEFAULT_PROVIDER],
        protocol=CapProto(),
    )
    s_inh = await srv_inh.create_session(session_id="S_inh", profile_id="p_cap1", metadata={"inherited": "yes"})
    await s_inh.submit("INHERIT")
    await s_inh.when_idle(timeout_s=5.0)
    assert s_inh.conversations.get("w_inh").record()["metadata"] == {"inherited": "yes"}
    await srv_inh.close()


# ---------------------------------------------------------------------------
# 8. Carbon Round-2 regressions: [P1-1] stale guard on inProgress > 0,
#    [P1-2] config-only steer/interrupt during in-flight CompletionGate,
#    [P1-3] fork_session after rebind() and update_limits()->rewind()->probe(),
#    and [P2-1] reparent respecting _pending_spawn_counts_by_parent
# ---------------------------------------------------------------------------


@_async_test
async def test_carbon_r2_p1_1_task_board_stale_suppressed_when_no_in_progress(tmp_path: Path):
    from solaris_agent.records.task_board import apply_task_board_update, build_initial_task_board, compute_task_board_notice

    # 1. Unit check: initial all-pending board (inProgress == 0) emits initial XML ONLY, never stale notice!
    init_pending = build_initial_task_board(
        conversation_id="main",
        initial_tasks=[{"id": "t1", "title": "Pending item", "status": "pending"}],
        max_items=10,
        commit_seq=1,
        created_at="2026-11-30T00:00:00Z",
    )
    fake_steps = [
        {"index": i, "role": "assistant", "content": "", "toolCalls": [{"id": f"c{i}", "name": "op", "arguments": "{}"}]}
        for i in range(1, 6)
    ]
    init_notice = compute_task_board_notice(
        board=init_pending,
        raw_messages=fake_steps,
        active_compaction_view=None,
        stale_steps_reminder=2,
    )
    assert init_notice is not None
    assert init_notice["reason"] == "initial"
    assert "<task_board_stale_notice" not in init_notice["content"]

    # Once updated so all items are done/skipped/blocked/pending (inProgress == 0), >= staleStepsReminder emits None!
    settled_board = apply_task_board_update(
        conversation_id="main",
        existing=init_pending,
        raw_items=[
            {"id": "t1", "title": "Done item", "status": "done"},
            {"id": "t2", "title": "Pending item", "status": "pending"},
            {"id": "t3", "title": "Blocked item", "status": "blocked"},
            {"id": "t4", "title": "Skipped item", "status": "skipped"},
        ],
        max_items=10,
        step=1,
        commit_seq=2,
        msg_index=0,
        updated_at="2026-11-30T00:00:01Z",
    )
    assert settled_board["summary"]["inProgress"] == 0
    assert (
        compute_task_board_notice(
            board=settled_board,
            raw_messages=fake_steps,
            active_compaction_view=None,
            stale_steps_reminder=2,
        )
        is None
    )

    # 2. End-to-end runtime check: zero synthetic task_board_notice after marking all tasks done!
    seen_payloads: list[dict[str, Any]] = []
    noop_tool = define_tool(
        name="step_op",
        description="Step op.",
        parameters={"type": "object", "properties": {"k": {"type": "integer"}}, "required": ["k"]},
        execute=lambda args, _ctx: {"k": args["k"]},
    )
    prof = define_profile(
        id="board_quiet",
        instructions="Quiet when no task is in_progress.",
        models={"default": "prov/fast"},
        tools=["step_op"],
        task_board={"staleStepsReminder": 1, "requireCleanOnSettle": True},
    )

    class QuietProto:
        def __init__(self):
            self.n = 0

        async def stream(self, req: dict[str, Any]):
            seen_payloads.append(json.loads(json.dumps(req["payload"])))
            self.n += 1
            if self.n == 1:
                yield {
                    "type": "result",
                    "text": "",
                    "blocks": [],
                    "stop": "tools",
                    "toolCalls": [{
                        "id": "tb_done",
                        "name": "task_board",
                        "arguments": json.dumps({
                            "action": "update",
                            "items": [{"id": "t1", "title": "All done", "status": "done"}],
                        }),
                    }],
                }
            elif self.n in (2, 3):
                yield {
                    "type": "result",
                    "text": "",
                    "blocks": [],
                    "stop": "tools",
                    "toolCalls": [{"id": f"op_{self.n}", "name": "step_op", "arguments": json.dumps({"k": self.n})}],
                }
            else:
                yield {"type": "result", "text": "Finished", "blocks": [{"type": "text", "text": "Finished"}], "stop": "stop"}

    srv = create_agent_server(
        data_dir=tmp_path / "p1_1_quiet",
        profiles=[prof],
        providers=[DEFAULT_PROVIDER],
        registered_tools=[noop_tool],
        protocol=QuietProto(),
    )
    sess = await srv.create_session(session_id="S_quiet", profile_id="board_quiet")
    await sess.submit("Run quiet board check")
    await sess.when_idle(timeout_s=5.0)

    # Steps 2, 3, and 4 all have inProgress == 0 -> ZERO task_board_notice injected!
    assert len(seen_payloads) == 4
    for step_idx in (1, 2, 3):
        msgs = seen_payloads[step_idx]["messages"]
        assert not any(
            "<task_board" in m.get("content", "")
            for m in msgs
            if m["role"] != "system"
        ), f"Unexpected task_board_notice on step {step_idx + 1}"
    await srv.close()


@_async_test
async def test_carbon_r2_p1_2_config_only_steer_and_interrupt_during_completion_gate(tmp_path: Path):
    # Part A: Plain `reply` candidate on live Anthropic Extended Thinking with config-only `steer` during onBeforeSettle!
    anth_requests: list[dict[str, Any]] = []
    settle_entered = asyncio.Event()
    settle_release = asyncio.Event()

    async def handle_anth(request: web.Request) -> web.StreamResponse:
        body = await request.json()
        anth_requests.append(body)
        # Verify we NEVER re-sample on a trailing assistant message!
        assert body["messages"][-1]["role"] == "user"

        resp = web.StreamResponse(status=200, headers={"content-type": "text/event-stream"})
        await resp.prepare(request)
        await resp.write(_sse_frame({
            "type": "message_start",
            "message": {"id": "msg_reply", "usage": {"input_tokens": 20}},
        }, "message_start"))
        await resp.write(_sse_frame({
            "type": "content_block_start",
            "index": 0,
            "content_block": {"type": "thinking", "thinking": ""},
        }, "content_block_start"))
        await resp.write(_sse_frame({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "thinking_delta", "thinking": "Careful thought."},
        }, "content_block_delta"))
        await resp.write(_sse_frame({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "signature_delta", "signature": "sig_reply_1"},
        }, "content_block_delta"))
        await resp.write(_sse_frame({"type": "content_block_stop", "index": 0}, "content_block_stop"))
        await resp.write(_sse_frame({
            "type": "content_block_start",
            "index": 1,
            "content_block": {"type": "text", "text": ""},
        }, "content_block_start"))
        await resp.write(_sse_frame({
            "type": "content_block_delta",
            "index": 1,
            "delta": {"type": "text_delta", "text": "Plain reply candidate"},
        }, "content_block_delta"))
        await resp.write(_sse_frame({"type": "content_block_stop", "index": 1}, "content_block_stop"))
        await resp.write(_sse_frame({
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn"},
            "usage": {"output_tokens": 10},
        }, "message_delta"))
        await resp.write(_sse_frame({"type": "message_stop"}, "message_stop"))
        await resp.write_eof()
        return resp

    app = web.Application()
    app.router.add_post("/v1/messages", handle_anth)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    try:
        anth_prov = {
            "id": "anth",
            "type": "anthropic-messages",
            "baseUrl": f"http://127.0.0.1:{port}/v1",
            "auth": {"scheme": "x-api-key", "credentialRef": "k"},
            "models": [{
                "id": "claude-sonnet",
                "contextTokens": 64000,
                "maxOutputTokens": 16000,
                "reasoningEfforts": ["high"],
                "thinkingBudgets": {"high": 4096},
            }],
        }

        async def slow_reply_settle(_ctx):
            settle_entered.set()
            await settle_release.wait()
            return {"action": "continue", "feedback": "Would have bounced if not steered"}

        reply_prof = define_profile(
            id="anth_reply_gate",
            instructions="Reply directly.",
            models={"default": "anth/claude-sonnet", "defaultEffort": "high"},
            completion={"mode": "open", "onBeforeSettle": slow_reply_settle},
        )
        srv = create_agent_server(
            data_dir=tmp_path / "p1_2_anth",
            profiles=[reply_prof],
            providers=[anth_prov],
        )
        sess = await srv.create_session(session_id="S_p1_2_reply", profile_id="anth_reply_gate")
        conv = sess.conversations.foreground()

        await conv.submit("Produce plain reply")
        await asyncio.wait_for(settle_entered.wait(), timeout=3.0)

        # Config-only steer arrives while async onBeforeSettle is in-flight!
        await conv.steer([{"type": "settlePolicy", "preset": None}])
        settle_release.set()
        await sess.when_idle(timeout_s=5.0)

        # Settled cleanly with ONLY 1 model call (zero extra sampling, zero duplicate assistant message)!
        assert len(anth_requests) == 1
        assert conv.turns()[-1]["status"] == "completed"
        assert conv.turns()[-1]["output"] == "Plain reply candidate"
        assert [m["role"] for m in conv.messages()] == ["user", "assistant"]
        await srv.close()
    finally:
        await runner.cleanup()

    # Part B: `strict` `contract` candidate (`submit_turn_output`) with config-only `steer` AND `interrupt` during onBeforeSettle!
    strict_model_calls = 0
    strict_entered = asyncio.Event()
    strict_release = asyncio.Event()

    class StrictGateProto:
        async def stream(self, _req: dict[str, Any]):
            nonlocal strict_model_calls
            strict_model_calls += 1
            yield {
                "type": "result",
                "text": "",
                "blocks": [],
                "stop": "tools",
                "toolCalls": [{
                    "id": f"sub_{strict_model_calls}",
                    "name": "submit_turn_output",
                    "arguments": json.dumps({"answer": f"call_{strict_model_calls}"}),
                }],
            }

    async def slow_strict_settle(ctx):
        strict_entered.set()
        await asyncio.wait(
            {asyncio.create_task(strict_release.wait()), asyncio.create_task(ctx.signal.wait())},
            return_when=asyncio.FIRST_COMPLETED,
        )
        return {"action": "pause", "reason": "Would have paused if not overridden"}

    strict_prof = define_profile(
        id="strict_cfg_steer",
        instructions="Submit structured answer.",
        models={"default": "prov/fast"},
        completion={
            "mode": "strict",
            "outputSchema": {"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]},
            "onBeforeSettle": slow_strict_settle,
            "settlePresets": {"strictGate": slow_strict_settle},
        },
    )
    srv_s = create_agent_server(
        data_dir=tmp_path / "p1_2_strict",
        profiles=[strict_prof],
        providers=[DEFAULT_PROVIDER],
        protocol=StrictGateProto(),
    )
    sess_s = await srv_s.create_session(session_id="S_p1_2_strict", profile_id="strict_cfg_steer")
    main_s = sess_s.conversations.foreground()

    # Turn 1: config-only `steer(preset=None)` while `onBeforeSettle` is awaiting -> 1 model call!
    await main_s.submit("Run strict turn 1")
    await asyncio.wait_for(strict_entered.wait(), timeout=3.0)
    await main_s.steer([{"type": "settlePolicy", "preset": None}])
    strict_release.set()
    await sess_s.when_idle(timeout_s=5.0)
    assert strict_model_calls == 1
    assert main_s.turns()[-1]["status"] == "completed"
    assert main_s.turns()[-1]["output"] == {"answer": "call_1"}

    # Turn 2: re-enable `strictGate` preset, then send config-only `interrupt(preset=None)` aborting `onBeforeSettle` mid-wait -> STILL 1 model call on Turn 2!
    strict_entered.clear()
    strict_release.clear()
    await main_s.directive(
        "followUp",
        [
            {"type": "settlePolicy", "preset": "strictGate"},
            {"type": "message", "content": "Run strict turn 2"},
        ],
    )
    await asyncio.wait_for(strict_entered.wait(), timeout=3.0)
    await main_s.interrupt([{"type": "settlePolicy", "preset": None}])
    await sess_s.when_idle(timeout_s=5.0)
    assert strict_model_calls == 2
    assert main_s.turns()[-1]["status"] == "completed"
    assert main_s.turns()[-1]["output"] == {"answer": "call_2"}
    await srv_s.close()


@_async_test
async def test_carbon_r2_p1_3_fork_session_preserves_rebind_and_post_rewind_limits_and_probe_usage(tmp_path: Path):
    # Part A: Session.rebind() -> fork_session() (both head & historical point_id) stays compatible!
    class RebindForkProto:
        async def stream(self, req: dict[str, Any]):
            msgs = req["payload"]["messages"]
            if "PROBE" in msgs[-1].get("content", ""):
                is_live_probe = "POST_REWIND_PROBE" in msgs[-1]["content"]
                tok_in = 30 if is_live_probe else 90
                yield {
                    "type": "result",
                    "text": "probe_ok",
                    "blocks": [{"type": "text", "text": "probe_ok"}],
                    "stop": "stop",
                    "usage": {"input": tok_in, "output": 3},
                    "finalFields": ["input", "output"],
                }
                return
            yield {
                "type": "result",
                "text": "turn_ok",
                "blocks": [{"type": "text", "text": "turn_ok"}],
                "stop": "stop",
                "usage": {"input": 10, "output": 5},
                "finalFields": ["input", "output"],
            }

    prof_v1 = define_profile(id="rb_prof", instructions="v1 instructions", models={"default": "prov/fast"})
    srv_v1 = create_agent_server(
        data_dir=tmp_path / "p1_3_rebind",
        profiles=[prof_v1],
        providers=[DEFAULT_PROVIDER],
        protocol=RebindForkProto(),
    )
    s1 = await srv_v1.create_session(session_id="S_rb", profile_id="rb_prof")
    await s1.submit("Turn 1 under v1")
    await s1.when_idle(timeout_s=5.0)
    sp1 = s1.safe_points()[-1]["pointId"]
    await srv_v1.close()

    # Reopen under structurally upgraded prof_v2, call rebind(), then fork BOTH head and sp1!
    prof_v2 = define_profile(
        id="rb_prof",
        instructions="v2 upgraded instructions",
        models={"default": "prov/fast"},
        task_board=True,
    )
    srv_v2 = create_agent_server(
        data_dir=tmp_path / "p1_3_rebind",
        profiles=[prof_v2],
        providers=[DEFAULT_PROVIDER],
        protocol=RebindForkProto(),
    )
    s1_reopened = await srv_v2.open_session("S_rb")
    assert s1_reopened.implementation_info()["compatible"] is False
    await s1_reopened.rebind()
    assert s1_reopened.implementation_info()["compatible"] is True

    fork_head = await srv_v2.fork_session("S_rb", new_session_id="S_rb_fork_head")
    fork_pt = await srv_v2.fork_session("S_rb", point_id=sp1, new_session_id="S_rb_fork_pt")
    assert fork_head.implementation_info()["compatible"] is True
    assert fork_pt.implementation_info()["compatible"] is True

    # Both forked sessions can immediately submit new turns without 409 implementation-incompatible!
    await fork_head.submit("Turn after rebind on head fork")
    await fork_head.when_idle(timeout_s=5.0)
    await fork_pt.submit("Turn after rebind on point fork")
    await fork_pt.when_idle(timeout_s=5.0)
    assert len(fork_head.turns()) == 2
    assert len(fork_pt.turns()) == 2
    await srv_v2.close()

    # Part B: update_limits() -> DeadTurn + dead probe() -> rewind() -> live probe() -> fork_session(point_id=None)
    srv_lim = create_agent_server(
        data_dir=tmp_path / "p1_3_rewind_probe",
        profiles=[prof_v2],
        providers=[DEFAULT_PROVIDER],
        protocol=RebindForkProto(),
    )
    s_lim = await srv_lim.create_session(session_id="S_lim", profile_id="rb_prof")
    await s_lim.submit("Turn 1")
    await s_lim.when_idle(timeout_s=5.0)
    sp_t1 = s_lim.safe_points()[-1]["pointId"]

    await s_lim.update_limits({"maxSessionTokens": 777_777})
    await s_lim.submit("DeadTurn2")
    await s_lim.when_idle(timeout_s=5.0)
    await s_lim.conversations.foreground().probe(prompt="DEAD_BRANCH_PROBE")

    await s_lim.rewind(point_id=sp_t1)
    assert s_lim.view()["maxSessionTokens"] == 777_777
    await s_lim.conversations.foreground().probe(prompt="POST_REWIND_PROBE")

    fork_after_rewind = await srv_lim.fork_session("S_lim", new_session_id="S_lim_fork")
    assert fork_after_rewind.view()["maxSessionTokens"] == 777_777
    assert fork_after_rewind.effective_limits(prof_v2)["maxSessionTokens"] == 777_777
    # Fork preserves the 33-token POST_REWIND_PROBE while excluding the 93-token DEAD_BRANCH_PROBE!
    probe_entry = next((p for p in fork_after_rewind.usage()["byPurpose"] if p["purpose"] == "probe"), None)
    assert probe_entry is not None
    assert probe_entry["usage"]["tokens"]["total"] == 33
    await srv_lim.close()

    # Cold reopen S_lim_fork and verify both limitOverrides and probe usage remain intact!
    srv_lim2 = create_agent_server(
        data_dir=tmp_path / "p1_3_rewind_probe",
        profiles=[prof_v2],
        providers=[DEFAULT_PROVIDER],
        protocol=RebindForkProto(),
    )
    cold_lim_fork = await srv_lim2.open_session("S_lim_fork")
    assert cold_lim_fork.view()["maxSessionTokens"] == 777_777
    cold_probe = next((p for p in cold_lim_fork.usage()["byPurpose"] if p["purpose"] == "probe"), None)
    assert cold_probe is not None
    assert cold_probe["usage"]["tokens"]["total"] == 33
    await srv_lim2.close()


@_async_test
async def test_carbon_r2_p2_1_reparent_respects_pending_spawn_reservation(tmp_path: Path):
    spawn_in_hook = asyncio.Event()
    release_hook = asyncio.Event()

    leaf_prof = define_profile(id="leaf", instructions="leaf", models={"default": "prov/fast"})
    sub_parent_prof = define_profile(
        id="sub_parent",
        instructions="sub_parent",
        models={"default": "prov/fast"},
        delegation={"allowedProfiles": ["leaf"], "maxDepth": 2, "maxActiveChildren": 1},
    )
    root_prof = define_profile(
        id="root_p",
        instructions="root",
        models={"default": "prov/fast"},
        delegation={"allowedProfiles": ["sub_parent", "leaf"], "maxDepth": 3, "maxActiveChildren": 4},
    )

    class SubSpawnProto:
        async def stream(self, req: dict[str, Any]):
            msgs = req["payload"]["messages"]
            idx = max(i for i, m in enumerate(msgs) if m["role"] == "user")
            if any(m["role"] == "tool" for m in msgs[idx + 1 :]):
                yield {"type": "result", "text": "done", "blocks": [{"type": "text", "text": "done"}], "stop": "stop"}
                return
            yield {
                "type": "result",
                "text": "",
                "blocks": [],
                "stop": "tools",
                "toolCalls": [{
                    "id": "sp_leaf",
                    "name": "conversation_spawn",
                    "arguments": json.dumps({"profileId": "leaf", "conversationId": "spawned_leaf"}),
                }],
            }

    async def slow_meta_hook(_ctx):
        spawn_in_hook.set()
        await release_hook.wait()
        return {"metadata": {"ok": True}}

    srv = create_agent_server(
        data_dir=tmp_path / "p2_1_reparent",
        profiles=[root_prof, sub_parent_prof, leaf_prof],
        providers=[DEFAULT_PROVIDER],
        protocol=SubSpawnProto(),
        resolve_spawn=slow_meta_hook,
    )
    sess = await srv.create_session(session_id="S_rep", profile_id="root_p")
    sub_p = await sess.conversations.create(conversation_id="sub_p", parent_id="main", profile_id="sub_parent")
    await sess.conversations.create(conversation_id="free_leaf", parent_id="main", profile_id="leaf")

    # Launch spawn on sub_p (which has maxActiveChildren=1); pause inside resolve_spawn_metadata!
    await sub_p.submit("Spawn one child")
    await asyncio.wait_for(spawn_in_hook.wait(), timeout=3.0)

    # Attempting to reparent free_leaf under sub_p while sub_p's single slot is reserved MUST reject with 409 max-active-children!
    with pytest.raises(ServiceError) as exc_rep:
        await sess.conversations.reparent("free_leaf", "sub_p")
    assert exc_rep.value.code == "max-active-children"
    assert exc_rep.value.status == 409

    release_hook.set()
    await sess.when_idle(timeout_s=5.0)
    assert sess.conversations.get("spawned_leaf") is not None
    await srv.close()
