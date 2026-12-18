"""v1.5.0 Cancelled-turn partial output replay (TurnRecord.partialOutput) unit & E2E adversarial tests."""

from __future__ import annotations

import ast
import asyncio
import json
from pathlib import Path
from typing import Any, AsyncIterator, Callable

import solaris_agent
from solaris_agent import (
    MAX_PARTIAL_OUTPUT_BLOCKS,
    MAX_PARTIAL_OUTPUT_REASONING_BYTES,
    MAX_PARTIAL_OUTPUT_TEXT_BYTES,
    ModelError,
    SESSION_SCHEMA_VERSION,
    create_agent_server,
    define_profile,
    define_tool,
)
from solaris_agent.records import partial_output as partial_output_mod
from solaris_agent.records.partial_output import (
    PartialOutputBuffer,
    materialize_turn_partial_output,
)
from solaris_agent.surface.implementation import IMPLEMENTATION_DESCRIPTOR_VERSION
from solaris_agent.util.json_copy import serialized_inner_json_bytes

from .helpers import DEFAULT_PROVIDER


class _ScriptedStreamProtocol:
    """Async streaming protocol double yielding fine-grained deltas and supporting mid-stream gates."""

    def __init__(
        self,
        handlers: list[Callable[[dict[str, Any]], AsyncIterator[dict[str, Any]]]]
        | Callable[[dict[str, Any]], AsyncIterator[dict[str, Any]]],
    ) -> None:
        self._handlers = handlers
        self._idx = 0
        self.requests: list[dict[str, Any]] = []

    async def stream(self, request: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
        self.requests.append(request)
        if callable(self._handlers):
            gen = self._handlers(request)
        else:
            handler = self._handlers[min(self._idx, len(self._handlers) - 1)]
            self._idx += 1
            gen = handler(request)
        async for ev in gen:
            yield ev


def _simple_stream(
    text: str,
    *,
    reasoning: str | None = None,
    tool_calls: list[dict[str, Any]] | None = None,
    stop: str = "stop",
) -> Callable[[dict[str, Any]], AsyncIterator[dict[str, Any]]]:
    async def _gen(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
        blocks: list[dict[str, Any]] = []
        bidx = 0
        if reasoning:
            yield {"type": "delta", "kind": "reasoning", "blockIndex": bidx, "text": reasoning}
            blocks.append({"type": "reasoning", "text": reasoning})
            bidx += 1
        if text:
            yield {"type": "delta", "kind": "text", "blockIndex": bidx, "text": text}
            blocks.append({"type": "text", "text": text})
        usage = {"input": 10, "output": 5}
        yield {"type": "usage", "usage": usage, "finalFields": ["input", "output"]}
        res: dict[str, Any] = {
            "type": "result",
            "text": text,
            "blocks": blocks,
            "stop": stop,
            "usage": usage,
        }
        if tool_calls:
            res["toolCalls"] = tool_calls
        yield res

    return _gen


def _default_profile(
    *,
    pid: str = "main",
    tools: list[str] | None = None,
    limits: dict[str, Any] | None = None,
    delegation: dict[str, Any] | None = None,
    compaction: dict[str, Any] | None = None,
) -> Any:
    kwargs: dict[str, Any] = {
        "id": pid,
        "instructions": "You are a concise assistant.",
        "models": {"default": "prov/fast"},
    }
    if tools is not None:
        kwargs["tools"] = tools
    if limits is not None:
        kwargs["limits"] = limits
    if delegation is not None:
        kwargs["delegation"] = delegation
    if compaction is not None:
        kwargs["context"] = {"compaction": compaction}
    return define_profile(**kwargs)


# ==============================================================================
# 1. Exports, Constants, Pure L1 Guard, and PartialOutputBuffer Unit Matrix
# ==============================================================================


def test_exports_constants_and_l1_purity() -> None:
    assert MAX_PARTIAL_OUTPUT_TEXT_BYTES == 65_536
    assert MAX_PARTIAL_OUTPUT_REASONING_BYTES == 32_768
    assert MAX_PARTIAL_OUTPUT_BLOCKS == 64
    assert SESSION_SCHEMA_VERSION == 8

    for sym in (
        "MAX_PARTIAL_OUTPUT_TEXT_BYTES",
        "MAX_PARTIAL_OUTPUT_REASONING_BYTES",
        "MAX_PARTIAL_OUTPUT_BLOCKS",
    ):
        assert sym in solaris_agent.__all__
        assert sym in solaris_agent.records.__all__
        assert getattr(solaris_agent, sym) == getattr(partial_output_mod, sym)

    src_path = Path(partial_output_mod.__file__).resolve()
    tree = ast.parse(src_path.read_text(encoding="utf-8"), filename=str(src_path))
    forbidden_io = {"os", "subprocess", "tempfile", "pathlib", "shutil", "socket", "http", "mcp"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.split(".")[0] not in forbidden_io
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module:
                assert node.module.split(".")[0] not in forbidden_io
            elif node.level > 0 and node.module:
                top = node.module.split(".")[0]
                assert top in {"util", "errors"}


def test_partial_output_buffer_unit_matrix() -> None:
    # 1. Empty / unknown kind / empty chunks -> None
    empty_buf = PartialOutputBuffer("req_empty", 1)
    assert empty_buf.finalize() is None
    empty_buf.push("text", 0, "")
    empty_buf.push("reasoning", 0, "")
    empty_buf.push("tool_call", 0, '{"a":1}')
    assert empty_buf.finalize() is None

    # 2. Interleaved reasoning + text merging by (kind, block_index) and stripping block_index
    buf = PartialOutputBuffer("req_1", 1)
    buf.push("reasoning", 0, "Step 1: ")
    buf.push("reasoning", 0, "analyze")
    buf.push("text", 1, "Hello ")
    buf.push("text", 1, "world")
    buf.push("text", 2, "\nSecond block")
    draft = buf.finalize()
    assert draft == {
        "text": "Hello world\nSecond block",
        "blocks": [
            {"type": "reasoning", "text": "Step 1: analyze"},
            {"type": "text", "text": "Hello world"},
            {"type": "text", "text": "\nSecond block"},
        ],
        "requestRef": "req_1",
        "attempt": 1,
        "truncated": False,
    }
    for blk in draft["blocks"]:
        assert set(blk.keys()) == {"type", "text"}

    # 3. Reasoning-only -> text == ""
    rbuf = PartialOutputBuffer("req_r", 2)
    rbuf.push("reasoning", 0, "Deep thought only")
    rdraft = rbuf.finalize()
    assert rdraft == {
        "text": "",
        "blocks": [{"type": "reasoning", "text": "Deep thought only"}],
        "requestRef": "req_r",
        "attempt": 2,
        "truncated": False,
    }

    # 4. Exact-limit fit is NOT truncated
    exact = PartialOutputBuffer("req_exact", 1)
    exact.push("reasoning", 0, "r" * MAX_PARTIAL_OUTPUT_REASONING_BYTES)
    exact.push("text", 1, "t" * MAX_PARTIAL_OUTPUT_TEXT_BYTES)
    edraft = exact.finalize()
    assert edraft is not None
    assert edraft["truncated"] is False
    assert len(edraft["blocks"][0]["text"]) == MAX_PARTIAL_OUTPUT_REASONING_BYTES
    assert len(edraft["blocks"][1]["text"]) == MAX_PARTIAL_OUTPUT_TEXT_BYTES

    # 5. Independent 64 KiB text + 32 KiB reasoning budgets
    indep = PartialOutputBuffer("req_indep", 1)
    indep.push("reasoning", 0, "R" * (MAX_PARTIAL_OUTPUT_REASONING_BYTES + 10_000))
    indep.push("text", 1, "T" * 40_000)
    idraft = indep.finalize()
    assert idraft is not None
    assert idraft["truncated"] is True
    assert serialized_inner_json_bytes(idraft["blocks"][0]["text"]) == MAX_PARTIAL_OUTPUT_REASONING_BYTES
    assert idraft["blocks"][1]["text"] == "T" * 40_000
    assert idraft["text"] == "T" * 40_000

    # 6. Strict prefix monotonicity on multi-byte emoji (4 B) & CJK (3 B), while other kind remains open
    mono = PartialOutputBuffer("req_mono", 1)
    mono.push("text", 0, "a" * (MAX_PARTIAL_OUTPUT_TEXT_BYTES - 2))
    mono.push("text", 0, "😀")  # 4 B > remaining 2 B -> exhausted["text"] = True
    mono.push("text", 0, "Z")  # 1 B <= 2 B numerically, MUST be dropped for strict prefix monotonicity
    mono.push("reasoning", 1, "思考😀完成")
    mdraft = mono.finalize()
    assert mdraft is not None
    assert mdraft["truncated"] is True
    assert mdraft["text"] == "a" * (MAX_PARTIAL_OUTPUT_TEXT_BYTES - 2)
    assert mdraft["blocks"][1] == {"type": "reasoning", "text": "思考😀完成"}

    # CJK mid-chunk prefix cut lands on valid UTF-8 scalar boundary and locks kind
    cjk = PartialOutputBuffer("req_cjk", 1)
    cjk.push("text", 0, "a" * (MAX_PARTIAL_OUTPUT_TEXT_BYTES - 5))
    cjk.push("text", 0, "中文测试")  # 3 B per char -> only "中" (3 B) fits in 5 B, leaving 2 B
    cjk.push("text", 0, "x")  # MUST be dropped!
    cdraft = cjk.finalize()
    assert cdraft is not None
    assert cdraft["truncated"] is True
    assert cdraft["text"].endswith("中")
    assert not cdraft["text"].endswith("x")
    assert serialized_inner_json_bytes(cdraft["text"]) == MAX_PARTIAL_OUTPUT_TEXT_BYTES - 2
    cdraft["text"].encode("utf-8")

    # 7. Lone UTF-16 surrogates replaced cleanly with U+FFFD
    surr = PartialOutputBuffer("req_surr", 1)
    surr.push("text", 0, "hi\ud800mid\udfffend")
    sdraft = surr.finalize()
    assert sdraft is not None
    assert sdraft["text"] == "hi\ufffdmid\ufffdend"
    json.dumps(sdraft, ensure_ascii=False, allow_nan=False).encode("utf-8")

    # 8. Worst-case \x00 JSON escaping (6 bytes per NUL: \u0000) stays bounded well below 512 KiB
    nul = PartialOutputBuffer("req_nul", 1)
    nul.push("text", 0, "\x00" * 20_000)
    nul.push("text", 0, "after")
    nul.push("reasoning", 1, "\x00" * 10_000)
    ndraft = nul.finalize()
    assert ndraft is not None
    assert ndraft["truncated"] is True
    assert not ndraft["text"].endswith("after")
    assert serialized_inner_json_bytes(ndraft["blocks"][0]["text"]) <= MAX_PARTIAL_OUTPUT_TEXT_BYTES
    assert serialized_inner_json_bytes(ndraft["blocks"][1]["text"]) <= MAX_PARTIAL_OUTPUT_REASONING_BYTES
    assert len(ndraft["blocks"][0]["text"]) == MAX_PARTIAL_OUTPUT_TEXT_BYTES // 6
    assert len(ndraft["blocks"][1]["text"]) == MAX_PARTIAL_OUTPUT_REASONING_BYTES // 6
    mat_worst = materialize_turn_partial_output(ndraft, 10)
    wire_bytes = len(json.dumps(mat_worst, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    assert wire_bytes < 180_000  # strictly << 512 KiB CLOSE_BATCH_CAP_BYTES

    # 9. 64-block cap: 64 distinct blocks + merge into 64th allowed; 65th sets truncated=True & drops
    blk_buf = PartialOutputBuffer("req_blocks", 1)
    for idx in range(MAX_PARTIAL_OUTPUT_BLOCKS):
        kind = "reasoning" if idx % 2 == 0 else "text"
        blk_buf.push(kind, idx, f"b{idx}")
    blk_buf.push("text", MAX_PARTIAL_OUTPUT_BLOCKS - 1, "_tail")
    bdraft_ok = blk_buf.finalize()
    assert bdraft_ok is not None
    assert bdraft_ok["truncated"] is False
    assert len(bdraft_ok["blocks"]) == MAX_PARTIAL_OUTPUT_BLOCKS
    assert bdraft_ok["blocks"][-1]["text"] == f"b{MAX_PARTIAL_OUTPUT_BLOCKS - 1}_tail"

    blk_buf.push("reasoning", MAX_PARTIAL_OUTPUT_BLOCKS, "overflow_block")
    bdraft_cap = blk_buf.finalize()
    assert bdraft_cap is not None
    assert bdraft_cap["truncated"] is True
    assert len(bdraft_cap["blocks"]) == MAX_PARTIAL_OUTPUT_BLOCKS

    # 10. materialize_turn_partial_output afterMessageIndex and deep-copy isolation
    m0 = materialize_turn_partial_output(draft, 0)
    assert m0["afterMessageIndex"] is None
    m3 = materialize_turn_partial_output(draft, 3)
    assert m3["afterMessageIndex"] == 2
    m3["blocks"][0]["text"] = "MUTATED"
    assert draft["blocks"][0]["text"] == "Step 1: analyze"


# ==============================================================================
# 2. E2E Single-Step Cancel: Warm/Cold/Inspector Parity, 0-Watcher Parity,
#    Deep-Clone Isolation, Lightweight WatchEvent, Zero LLM/Compaction Pollution
# ==============================================================================


def test_single_step_cancel_partial_output_parity_and_context_isolation(tmp_path: Path) -> None:
    async def run() -> None:
        first_deltas_sent = asyncio.Event()
        hold_stream = asyncio.Event()

        async def _streaming_cancel_handler(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "Plan: "}
            yield {"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "check files"}
            yield {"type": "delta", "kind": "text", "blockIndex": 1, "text": "Draft line 1\n"}
            yield {"type": "delta", "kind": "text", "blockIndex": 1, "text": "Draft line 2"}
            first_deltas_sent.set()
            await hold_stream.wait()
            yield {
                "type": "result",
                "text": "Draft line 1\nDraft line 2",
                "blocks": [
                    {"type": "reasoning", "text": "Plan: check files", "signature": "sig_secret"},
                    {"type": "text", "text": "Draft line 1\nDraft line 2"},
                ],
                "stop": "stop",
                "usage": {"input": 10, "output": 8},
            }

        def _compaction_plan_handler(req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            # Inspect the exact compaction request messages and keep all logical units
            import re as _re

            blob = json.dumps(req["payload"]["messages"], ensure_ascii=False)
            assert "Draft line 1" not in blob
            assert "Plan: check files" not in blob
            unit_ids = _re.findall(r"\bu_\d+\b", blob)
            spans = (
                [
                    {
                        "action": "keep",
                        "startUnitId": unit_ids[0],
                        "endUnitId": unit_ids[-1],
                        "summary": None,
                        "preservedRefs": None,
                    }
                ]
                if unit_ids
                else []
            )
            return _simple_stream(json.dumps({"spans": spans}))(req)

        proto = _ScriptedStreamProtocol([
            _streaming_cancel_handler,
            _simple_stream("Next turn clean answer"),
            _compaction_plan_handler,
        ])
        server = create_agent_server(
            data_dir=tmp_path,
            protocol=proto,
            providers=[DEFAULT_PROVIDER],
            profiles=[
                _default_profile(
                    compaction={"backgroundTriggerRatio": 0.75, "blockingLimitRatio": 0.95},
                )
            ],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            session = await server.create_session()
            sid = session.session_id
            impl_before = session.implementation_info()

            watch_events: list[dict[str, Any]] = []
            ws = session.watch()

            async def _drain_watch() -> None:
                try:
                    async for ev in ws:
                        watch_events.append(ev)
                except Exception:
                    pass

            watch_task = asyncio.create_task(_drain_watch())

            sub = await session.submit("Write a draft")
            tid = sub["turnId"]
            await asyncio.wait_for(first_deltas_sent.wait(), timeout=5.0)

            await session.directive("cancel", [])
            await session.when_idle()

            for _ in range(50):
                if any(ev.get("type") == "turn_cancelled" for ev in watch_events):
                    break
                await asyncio.sleep(0.01)
            await ws.aclose()
            await watch_task

            # 1. WatchEvent(turn_cancelled) remains lightweight (no partialOutput payload)
            tc_events = [ev for ev in watch_events if ev.get("type") == "turn_cancelled"]
            assert len(tc_events) == 1
            assert set(tc_events[0].keys()) == {
                "type",
                "commitSeq",
                "conversationId",
                "turnId",
                "requestId",
            }
            assert "partialOutput" not in tc_events[0]

            # 2. Warm turns() / conv.turns() carry exact partialOutput
            warm_turns = session.turns()
            assert len(warm_turns) == 1
            t0 = warm_turns[0]
            assert t0["turnId"] == tid
            assert t0["status"] == "cancelled"
            po = t0["partialOutput"]
            assert po["text"] == "Draft line 1\nDraft line 2"
            assert po["blocks"] == [
                {"type": "reasoning", "text": "Plan: check files"},
                {"type": "text", "text": "Draft line 1\nDraft line 2"},
            ]
            for blk in po["blocks"]:
                assert set(blk.keys()) == {"type", "text"}
            assert isinstance(po["requestRef"], str) and po["requestRef"]
            assert po["attempt"] == 1
            assert po["afterMessageIndex"] == 0
            assert po["truncated"] is False
            assert session.conversations.foreground().turns() == warm_turns

            # 3. Deep-clone isolation
            po["text"] = "POLLUTED"
            po["blocks"][0]["text"] = "POLLUTED"
            assert session.turns()[0]["partialOutput"]["text"] == "Draft line 1\nDraft line 2"
            assert session.turns()[0]["partialOutput"]["blocks"][0]["text"] == "Plan: check files"

            # 4. conv:<cid>:msg:* has ONLY the user message (no cancelled draft)
            msgs = session.messages()
            assert [m["role"] for m in msgs] == ["user"]
            assert msgs[0]["index"] == 0

            # 5. implementationHash v8 invariant before/after cancel with partialOutput
            impl_after = session.implementation_info()
            assert IMPLEMENTATION_DESCRIPTOR_VERSION == 8
            assert impl_after["boundHash"] == impl_before["boundHash"]
            assert impl_after["availableHash"] == impl_before["availableHash"]
            assert impl_after["compatible"] is True

            # 6. Lock-free inspect_session() parity while warm session is still open
            with (await server.inspect_session(sid)) as insp:
                insp_turns = insp.turns()
                assert insp_turns[0]["partialOutput"] == session.turns()[0]["partialOutput"]

            await session.close()

            # 7. Cold reopen parity
            reopened = await server.open_session(sid)
            cold_turns = reopened.turns()
            assert len(cold_turns) == 1
            assert cold_turns[0]["partialOutput"] == insp_turns[0]["partialOutput"]

            # 8. Next turn LLM request + CompactionView / compact() prompt MUST NOT include cancelled partialOutput
            await reopened.submit("Fresh question")
            await reopened.when_idle()
            assert len(proto.requests) == 2
            next_req_json = json.dumps(proto.requests[1]["payload"]["messages"], ensure_ascii=False)
            assert "Draft line 1" not in next_req_json
            assert "Plan: check files" not in next_req_json

            # Also verify manual compact() planner request & CompactionView exclude partialOutput
            await reopened.compact()
            await reopened.when_idle()
            assert len(proto.requests) == 3
            comp_req_json = json.dumps(proto.requests[2]["payload"]["messages"], ensure_ascii=False)
            assert "Draft line 1" not in comp_req_json
            assert "Plan: check files" not in comp_req_json

            ctx_view = reopened.context()
            ctx_json = json.dumps(ctx_view, ensure_ascii=False)
            assert "Draft line 1" not in ctx_json
            assert "Plan: check files" not in ctx_json

            await reopened.close()
        finally:
            await server.close()

    asyncio.run(run())


def test_zero_watch_subscribers_reasoning_only_and_overflow_independent_budgets(tmp_path: Path) -> None:
    async def run() -> None:
        r_sent = asyncio.Event()
        ov_sent = asyncio.Event()
        never_done = asyncio.Event()

        async def _reasoning_only_handler(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "Silent thought..."}
            r_sent.set()
            await never_done.wait()
            yield {"type": "result", "text": "", "blocks": [], "stop": "stop"}

        long_reasoning = "思" * 15_000  # 45,000 UTF-8 bytes > 32,768 B
        visible_text = "Visible answer must stay intact!"

        async def _overflow_handler(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": long_reasoning}
            yield {"type": "delta", "kind": "text", "blockIndex": 1, "text": visible_text}
            ov_sent.set()
            await never_done.wait()
            yield {"type": "result", "text": visible_text, "blocks": [], "stop": "stop"}

        proto = _ScriptedStreamProtocol([_reasoning_only_handler, _overflow_handler])
        server = create_agent_server(
            data_dir=tmp_path,
            protocol=proto,
            providers=[DEFAULT_PROVIDER],
            profiles=[_default_profile()],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            # ZERO WatchStream subscribers attached throughout!
            session = await server.create_session()

            # Turn 1: reasoning-only cancel with 0 watch subscribers
            await session.submit("Think only")
            await asyncio.wait_for(r_sent.wait(), timeout=5.0)
            await session.directive("cancel", [])
            await session.when_idle()

            t1 = session.turns()[0]
            assert t1["status"] == "cancelled"
            assert t1["partialOutput"]["text"] == ""
            assert t1["partialOutput"]["blocks"] == [{"type": "reasoning", "text": "Silent thought..."}]
            assert t1["partialOutput"]["afterMessageIndex"] == 0
            assert t1["partialOutput"]["truncated"] is False

            # Turn 2: > 32 KiB reasoning overflow MUST NOT starve independent 64 KiB text budget or trigger 413
            await session.submit("Long thought + text")
            await asyncio.wait_for(ov_sent.wait(), timeout=5.0)
            await session.directive("cancel", [])
            await session.when_idle()

            t2 = session.turns()[1]
            assert t2["status"] == "cancelled"
            po2 = t2["partialOutput"]
            assert po2["truncated"] is True
            assert len(po2["blocks"]) == 2
            assert po2["blocks"][0]["type"] == "reasoning"
            assert serialized_inner_json_bytes(po2["blocks"][0]["text"]) <= MAX_PARTIAL_OUTPUT_REASONING_BYTES
            assert po2["blocks"][1] == {"type": "text", "text": visible_text}
            assert po2["text"] == visible_text
            assert po2["afterMessageIndex"] == 1  # user msg 0 + user msg 1

            await session.close()
        finally:
            await server.close()

    asyncio.run(run())


# ==============================================================================
# 3. E2E Multi-Step Tool Loop: Step 1 Committed + Step 2 Cancelled Mid-Stream
# ==============================================================================


def test_multistep_tool_loop_step1_intact_and_step2_partial_output(tmp_path: Path) -> None:
    async def run() -> None:
        step2_started = asyncio.Event()
        hold_step2 = asyncio.Event()

        echo_tool = define_tool(
            name="lookup",
            description="Lookup a value.",
            parameters={
                "type": "object",
                "properties": {"q": {"type": "string"}},
                "required": ["q"],
            },
            execute=lambda args, _ctx: {"found": f"val:{args['q']}"},
        )

        async def _step2_handler(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "Step 2 summary so far..."}
            step2_started.set()
            await hold_step2.wait()
            yield {"type": "result", "text": "Step 2 summary so far...", "blocks": [], "stop": "stop"}

        proto = _ScriptedStreamProtocol([
            _simple_stream(
                "Calling lookup now.",
                tool_calls=[{"id": "call_1", "name": "lookup", "arguments": '{"q":"alpha"}'}],
                stop="tools",
            ),
            _step2_handler,
        ])
        server = create_agent_server(
            data_dir=tmp_path,
            protocol=proto,
            providers=[DEFAULT_PROVIDER],
            profiles=[_default_profile(tools=["lookup"])],
            default_profile_id="main",
            registered_tools=[echo_tool],
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            session = await server.create_session()
            sid = session.session_id
            await session.submit("Look up alpha")
            await asyncio.wait_for(step2_started.wait(), timeout=5.0)

            await session.directive("cancel", [])
            await session.when_idle()

            msgs = session.messages()
            assert [m["role"] for m in msgs] == ["user", "assistant", "tool"]
            assert [m["index"] for m in msgs] == [0, 1, 2]
            assert msgs[1]["content"] == "Calling lookup now."
            assert msgs[2]["name"] == "lookup"

            turns = session.turns()
            assert len(turns) == 1
            po = turns[0]["partialOutput"]
            # Must contain ONLY Step 2 draft, NEVER Step 1's committed assistant text
            assert po["text"] == "Step 2 summary so far..."
            assert po["blocks"] == [{"type": "text", "text": "Step 2 summary so far..."}]
            assert po["afterMessageIndex"] == 2
            assert po["attempt"] == 1
            assert po["truncated"] is False

            # Paged O(1) anchoring check via messages_page(mode="latest", limit=2)
            page = session.messages_page(mode="latest", limit=2)
            assert any(item["index"] == po["afterMessageIndex"] for item in page["items"])

            await session.close()
            with (await server.inspect_session(sid)) as insp:
                assert insp.turns()[0]["partialOutput"] == po
        finally:
            await server.close()

    asyncio.run(run())


# ==============================================================================
# 4. E2E Exclusions: Retry Backoff, Retry Attempt 2 Only, Tool-Call-Only,
#    0-Delta, interrupt([]) -> Paused -> cancel, interrupt([msg]), Crash recover()
# ==============================================================================


def test_exclusions_retry_backoff_and_attempt2_supersedes_attempt1(tmp_path: Path) -> None:
    async def run() -> None:
        # Subcase A: attempt:1 emits delta then fails -> enters backoff sleep -> cancel -> NO partialOutput
        backoff_watch_seen = asyncio.Event()

        async def _fail_after_delta(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "stale attempt 1 draft"}
            raise ModelError("transport", retryable=True)

        proto_a = _ScriptedStreamProtocol([_fail_after_delta])
        server_a = create_agent_server(
            data_dir=tmp_path / "case_a",
            protocol=proto_a,
            providers=[DEFAULT_PROVIDER],
            profiles=[
                _default_profile(
                    limits={
                        "modelRetry": {
                            "maxAttempts": 3,
                            "initialDelayMs": 5_000,
                            "maxDelayMs": 5_000,
                            "retryOnMidStream": True,
                        }
                    }
                )
            ],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            sess_a = await server_a.create_session()
            ws = sess_a.watch(include_types=["attempt_retry"])

            async def _wait_retry() -> None:
                async for ev in ws:
                    if ev.get("type") == "attempt_retry":
                        backoff_watch_seen.set()
                        break

            wtask = asyncio.create_task(_wait_retry())
            await sess_a.submit("Retry backoff cancel")
            await asyncio.wait_for(backoff_watch_seen.wait(), timeout=5.0)

            await sess_a.directive("cancel", [])
            await sess_a.when_idle()
            await ws.aclose()
            await wtask

            turns_a = sess_a.turns()
            assert len(turns_a) == 1
            assert turns_a[0]["status"] == "cancelled"
            assert "partialOutput" not in turns_a[0]
            await sess_a.close()
        finally:
            await server_a.close()

        # Subcase B: attempt:1 fails -> attempt:2 streams -> cancel -> ONLY attempt:2 partialOutput
        attempt2_sent = asyncio.Event()
        hold_attempt2 = asyncio.Event()

        async def _attempt2_stream(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "fresh attempt 2 draft"}
            attempt2_sent.set()
            await hold_attempt2.wait()
            yield {"type": "result", "text": "fresh attempt 2 draft", "blocks": [], "stop": "stop"}

        proto_b = _ScriptedStreamProtocol([_fail_after_delta, _attempt2_stream])
        server_b = create_agent_server(
            data_dir=tmp_path / "case_b",
            protocol=proto_b,
            providers=[DEFAULT_PROVIDER],
            profiles=[
                _default_profile(
                    limits={
                        "modelRetry": {
                            "maxAttempts": 3,
                            "initialDelayMs": 1,
                            "maxDelayMs": 5,
                            "retryOnMidStream": True,
                        }
                    }
                )
            ],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            sess_b = await server_b.create_session()
            await sess_b.submit("Retry attempt 2 cancel")
            await asyncio.wait_for(attempt2_sent.wait(), timeout=5.0)
            await sess_b.directive("cancel", [])
            await sess_b.when_idle()

            turns_b = sess_b.turns()
            assert len(turns_b) == 1
            assert turns_b[0]["status"] == "cancelled"
            po = turns_b[0]["partialOutput"]
            assert po["attempt"] == 2
            assert po["text"] == "fresh attempt 2 draft"
            assert "stale attempt 1" not in po["text"]
            await sess_b.close()
        finally:
            await server_b.close()

    asyncio.run(run())


def test_exclusions_tool_only_zero_delta_interrupt_and_crash_recover(tmp_path: Path) -> None:
    async def run() -> None:
        hold = asyncio.Event()

        tool_stream_started = asyncio.Event()
        zero_delta_started = asyncio.Event()
        int_pause_deltas = asyncio.Event()
        int_msg_deltas = asyncio.Event()
        crash_deltas = asyncio.Event()

        async def _tool_only_stream(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            # Emit usage event only (like streaming tool_call arguments with 0 text/reasoning deltas)
            yield {"type": "usage", "usage": {"input": 10}}
            tool_stream_started.set()
            await hold.wait()
            yield {"type": "result", "text": "", "blocks": [], "stop": "tools", "toolCalls": []}

        async def _zero_delta_stream(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            zero_delta_started.set()
            await hold.wait()
            yield {"type": "result", "text": "", "blocks": [], "stop": "stop"}

        async def _interrupt_pause_stream(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "aborted by interrupt([])"}
            int_pause_deltas.set()
            await hold.wait()
            yield {"type": "result", "text": "", "blocks": [], "stop": "stop"}

        async def _interrupt_msg_stream(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "aborted by interrupt(msg)"}
            int_msg_deltas.set()
            await hold.wait()
            yield {"type": "result", "text": "", "blocks": [], "stop": "stop"}

        async def _crash_stream(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "unsaved crash draft"}
            crash_deltas.set()
            await hold.wait()
            yield {"type": "result", "text": "", "blocks": [], "stop": "stop"}

        proto = _ScriptedStreamProtocol([
            _tool_only_stream,
            _zero_delta_stream,
            _interrupt_pause_stream,
            _interrupt_msg_stream,
            _simple_stream("Redirected completion"),
        ])
        server = create_agent_server(
            data_dir=tmp_path / "main",
            protocol=proto,
            providers=[DEFAULT_PROVIDER],
            profiles=[_default_profile()],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            session = await server.create_session()

            # Case 1: tool-call-only (0 visible text/reasoning deltas) -> omit partialOutput
            await session.submit("tool only")
            await asyncio.wait_for(tool_stream_started.wait(), timeout=5.0)
            await session.directive("cancel", [])
            await session.when_idle()
            assert session.turns()[0]["status"] == "cancelled"
            assert "partialOutput" not in session.turns()[0]

            # Case 2: 0-delta cancel -> omit partialOutput
            await session.submit("zero delta")
            await asyncio.wait_for(zero_delta_started.wait(), timeout=5.0)
            await session.directive("cancel", [])
            await session.when_idle()
            assert session.turns()[1]["status"] == "cancelled"
            assert "partialOutput" not in session.turns()[1]

            # Case 3: interrupt([]) mid-stream -> Paused -> cancel -> omit partialOutput
            await session.submit("will pause")
            await asyncio.wait_for(int_pause_deltas.wait(), timeout=5.0)
            await session.directive("interrupt", [])
            for _ in range(100):
                if session.conversations.foreground().record()["lifecycle"] == "paused":
                    break
                await asyncio.sleep(0.01)
            assert session.conversations.foreground().record()["lifecycle"] == "paused"
            await session.directive("cancel", [])
            await session.when_idle()
            assert session.turns()[2]["status"] == "cancelled"
            assert "partialOutput" not in session.turns()[2]

            # Case 4: interrupt([message]) mid-stream -> no partialOutput
            await session.submit("will redirect")
            await asyncio.wait_for(int_msg_deltas.wait(), timeout=5.0)
            await session.directive("interrupt", [{"type": "message", "content": "new direction"}])
            await session.when_idle()
            assert session.turns()[3]["status"] == "completed"
            assert "partialOutput" not in session.turns()[3]

            await session.close()
        finally:
            await server.close()

        # Case 5: Crash recovery (`recover()`) MUST omit partialOutput
        proto_c = _ScriptedStreamProtocol([_crash_stream])
        server_c = create_agent_server(
            data_dir=tmp_path / "crash",
            protocol=proto_c,
            providers=[DEFAULT_PROVIDER],
            profiles=[_default_profile()],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            sess_c = await server_c.create_session()
            sid_c = sess_c.session_id
            await sess_c.submit("about to crash")
            await asyncio.wait_for(crash_deltas.wait(), timeout=5.0)
            # Simulate process death leaving running turn persisted (close aborts driver without settling turn)
            await sess_c.close()

            reopened_c = await server_c.open_session(sid_c)
            await reopened_c.recover()
            await reopened_c.when_idle()
            rec_turns = reopened_c.turns()
            assert len(rec_turns) == 1
            assert rec_turns[0]["status"] in ("failed", "cancelled")
            assert "partialOutput" not in rec_turns[0]
            await reopened_c.close()
        finally:
            await server_c.close()

    asyncio.run(run())


# ==============================================================================
# 5. E2E `conversations.terminate()` on Active Streaming Child
# ==============================================================================


def test_terminate_active_streaming_child_preserves_partial_output(tmp_path: Path) -> None:
    async def run() -> None:
        child_deltas_sent = asyncio.Event()
        hold_child = asyncio.Event()

        async def _child_stream(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "Child thinking"}
            yield {"type": "delta", "kind": "text", "blockIndex": 1, "text": "Child partial report"}
            child_deltas_sent.set()
            await hold_child.wait()
            yield {"type": "result", "text": "Child partial report", "blocks": [], "stop": "stop"}

        proto = _ScriptedStreamProtocol([_child_stream])
        server = create_agent_server(
            data_dir=tmp_path,
            protocol=proto,
            providers=[DEFAULT_PROVIDER],
            profiles=[
                _default_profile(
                    delegation={"maxDepth": 2, "maxOpenChildren": 4, "allowedProfiles": ["worker"]},
                ),
                _default_profile(pid="worker"),
            ],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            session = await server.create_session()
            sid = session.session_id
            child = await session.conversations.create(profile_id="worker", parent_id="main")
            await child.submit("Run analysis")
            await asyncio.wait_for(child_deltas_sent.wait(), timeout=5.0)

            term_res = await session.conversations.terminate(child.id)
            assert term_res["lifecycle"] == "closed"

            child_turns = session.turns(child.id)
            assert len(child_turns) == 1
            assert child_turns[0]["status"] == "cancelled"
            po = child_turns[0]["partialOutput"]
            assert po["text"] == "Child partial report"
            assert po["blocks"] == [
                {"type": "reasoning", "text": "Child thinking"},
                {"type": "text", "text": "Child partial report"},
            ]
            assert po["attempt"] == 1
            assert po["afterMessageIndex"] == 0
            assert po["truncated"] is False

            await session.close()

            reopened = await server.open_session(sid)
            assert reopened.turns(child.id)[0]["partialOutput"] == po
            await reopened.close()

            with (await server.inspect_session(sid)) as insp:
                assert insp.turns(child.id)[0]["partialOutput"] == po
        finally:
            await server.close()

    asyncio.run(run())


# ==============================================================================
# 6. E2E `fork_session()`, `rewind()` (Active vs Frozen Branch),
#    and `stagedEvents` Materialized on Cancel Advancing `afterMessageIndex`
# ==============================================================================


def test_fork_rewind_branches_and_staged_events_after_message_index(tmp_path: Path) -> None:
    async def run() -> None:
        turn2_sent = asyncio.Event()
        hold_turn2 = asyncio.Event()

        async def _turn2_cancel(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "Turn 2 thought"}
            yield {"type": "delta", "kind": "text", "blockIndex": 1, "text": "Turn 2 half answer"}
            turn2_sent.set()
            await hold_turn2.wait()
            yield {"type": "result", "text": "Turn 2 half answer", "blocks": [], "stop": "stop"}

        proto = _ScriptedStreamProtocol([
            _simple_stream("Turn 1 complete"),
            _turn2_cancel,
        ])
        server = create_agent_server(
            data_dir=tmp_path / "fork_rewind",
            protocol=proto,
            providers=[DEFAULT_PROVIDER],
            profiles=[_default_profile()],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            session = await server.create_session()
            sid = session.session_id

            # Turn 1 completes -> capture safe point P1 and initial branchId
            await session.submit("First turn")
            await session.when_idle()
            pts = session.list_safe_points()["items"]
            p1_id = pts[-1]["pointId"]
            orig_branch_id = session.branches()[0]["branchId"]

            # Turn 2 streams and cancels
            await session.submit("Second turn")
            await asyncio.wait_for(turn2_sent.wait(), timeout=5.0)
            await session.directive("cancel", [])
            await session.when_idle()

            turns_before = session.turns()
            assert len(turns_before) == 2
            t2_po = turns_before[1]["partialOutput"]
            assert t2_po["text"] == "Turn 2 half answer"
            assert t2_po["blocks"] == [
                {"type": "reasoning", "text": "Turn 2 thought"},
                {"type": "text", "text": "Turn 2 half answer"},
            ]
            # msg 0: user1, msg 1: assistant1, msg 2: user2 -> afterMessageIndex == 2
            assert t2_po["afterMessageIndex"] == 2

            # 1. fork_session preserves Turn 2 partialOutput verbatim
            forked = await server.fork_session(sid)
            forked_turns = forked.turns()
            assert len(forked_turns) == 2
            assert forked_turns[1]["partialOutput"] == t2_po
            await forked.close()

            # 2. rewind to P1 removes Turn 2 from active branch while preserving it on frozen orig branch
            await session.rewind(point_id=p1_id)
            active_after_rewind = session.turns()
            assert len(active_after_rewind) == 1
            assert active_after_rewind[0]["status"] == "completed"

            frozen_turns = session.turns(branch_id=orig_branch_id)
            assert len(frozen_turns) == 2
            assert frozen_turns[1]["status"] == "cancelled"
            assert frozen_turns[1]["partialOutput"] == t2_po

            with (await server.inspect_session(sid)) as insp:
                assert len(insp.turns()) == 1
                assert insp.turns(branch_id=orig_branch_id)[1]["partialOutput"] == t2_po

            await session.close()
        finally:
            await server.close()

        # 3. stagedEvents materialized on cancel advance afterMessageIndex accurately
        main_streaming = asyncio.Event()
        hold_main = asyncio.Event()

        def _staged_router(req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            msgs_str = json.dumps(req["payload"]["messages"])
            if "SIDEBAND_STAGE_PROBE" in msgs_str:
                return _simple_stream("Sideband result")(req)

            async def _main_gen() -> AsyncIterator[dict[str, Any]]:
                yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "Main partial before cancel"}
                main_streaming.set()
                await hold_main.wait()
                yield {"type": "result", "text": "Main partial before cancel", "blocks": [], "stop": "stop"}

            return _main_gen()

        proto_s = _ScriptedStreamProtocol(_staged_router)
        server_s = create_agent_server(
            data_dir=tmp_path / "staged",
            protocol=proto_s,
            providers=[DEFAULT_PROVIDER],
            profiles=[_default_profile()],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            sess_s = await server_s.create_session()
            await sess_s.submit("Main streaming request")
            await asyncio.wait_for(main_streaming.wait(), timeout=5.0)

            # While main turn is active, stage an event via sideband
            await sess_s.conversations.foreground().sideband(
                directive_prompt="SIDEBAND_STAGE_PROBE",
                on_complete=lambda _res, commit: commit.record_event({
                    "event": "conversation_consulted",
                    "content": "Consulted note staged during active stream",
                }),
            )
            assert len(sess_s.conversations.foreground().record()["stagedEvents"]) == 1

            # Now cancel -> stagedEvent materializes as msg index 1 -> afterMessageIndex MUST be 1
            await sess_s.directive("cancel", [])
            await sess_s.when_idle()

            msgs_s = sess_s.messages()
            assert [m["role"] for m in msgs_s] == ["user", "event"]
            assert [m["index"] for m in msgs_s] == [0, 1]
            assert sess_s.conversations.foreground().record()["messageCount"] == 2
            assert sess_s.conversations.foreground().record()["stagedEvents"] == []

            po_s = sess_s.turns()[0]["partialOutput"]
            assert po_s["text"] == "Main partial before cancel"
            assert po_s["afterMessageIndex"] == 1

            await sess_s.close()
        finally:
            await server_s.close()

    asyncio.run(run())


# ==============================================================================
# 7. E2E Post-Stream Cancel Race Guard (Cancel Set Right Before Commit 1)
# ==============================================================================


def test_post_stream_cancel_race_captures_partial_output(tmp_path: Path) -> None:
    async def run() -> None:
        session_holder: dict[str, Any] = {}

        async def _race_stream(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "Race partial output"}
            # Flip cancel event right before yielding result, simulating post-stream cancel race
            sess = session_holder["session"]
            drv = sess.drivers[sess.conversations.foreground().id]
            drv._cancel_event.set()
            yield {
                "type": "result",
                "text": "Race partial output",
                "blocks": [{"type": "text", "text": "Race partial output"}],
                "stop": "stop",
                "usage": {"input": 10, "output": 4},
            }

        proto = _ScriptedStreamProtocol([_race_stream])
        server = create_agent_server(
            data_dir=tmp_path,
            protocol=proto,
            providers=[DEFAULT_PROVIDER],
            profiles=[_default_profile()],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            session = await server.create_session()
            session_holder["session"] = session
            await session.submit("Trigger race")
            drv = session.drivers[session.conversations.foreground().id]
            await drv.wait_done()
            await session.directive("cancel", [])
            await session.when_idle()

            # Assistant message was NOT committed; cancelled turn preserves partialOutput
            assert [m["role"] for m in session.messages()] == ["user"]
            turns = session.turns()
            assert len(turns) == 1
            assert turns[0]["status"] == "cancelled"
            assert turns[0]["partialOutput"]["text"] == "Race partial output"
            assert turns[0]["partialOutput"]["afterMessageIndex"] == 0

            await session.close()
        finally:
            await server.close()

    asyncio.run(run())


# ==============================================================================
# 8. Additional Adversarial Guards: Attempt-2 Pre-Delta Cancel, Tool-Phase Cancel,
#    Delegated Child Cancel (`delegation_settled` Isolation), and `ServiceError` Cancel
# ==============================================================================


def test_adversarial_attempt2_pre_delta_tool_phase_and_delegation_isolation(tmp_path: Path) -> None:
    async def run() -> None:
        hold = asyncio.Event()

        # 1. attempt:1 emits delta + fails -> attempt:2 starts -> cancel BEFORE attempt:2 first delta -> NO partialOutput
        attempt2_entered = asyncio.Event()

        async def _a1_fail(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "attempt 1 stale text"}
            raise ModelError("transport", retryable=True)

        async def _a2_pre_delta(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            attempt2_entered.set()
            await hold.wait()
            yield {"type": "result", "text": "", "blocks": [], "stop": "stop"}

        proto1 = _ScriptedStreamProtocol([_a1_fail, _a2_pre_delta])
        srv1 = create_agent_server(
            data_dir=tmp_path / "a2_pre_delta",
            protocol=proto1,
            providers=[DEFAULT_PROVIDER],
            profiles=[
                _default_profile(
                    limits={
                        "modelRetry": {
                            "maxAttempts": 3,
                            "initialDelayMs": 1,
                            "maxDelayMs": 5,
                            "retryOnMidStream": True,
                        }
                    }
                )
            ],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            s1 = await srv1.create_session()
            await s1.submit("cancel before a2 first token")
            await asyncio.wait_for(attempt2_entered.wait(), timeout=5.0)
            await s1.directive("cancel", [])
            await s1.when_idle()
            assert s1.turns()[0]["status"] == "cancelled"
            assert "partialOutput" not in s1.turns()[0]
            await s1.close()
        finally:
            await srv1.close()

        # 2. Step 1 commits assistant(toolCalls) -> cancel DURING slow tool execution -> NO partialOutput
        tool_entered = asyncio.Event()

        async def _slow_tool(_args: dict[str, Any], _ctx: Any) -> dict[str, Any]:
            tool_entered.set()
            await asyncio.sleep(30.0)
            return {"ok": True}

        slow_tool_def = define_tool(
            name="slow_op",
            description="Slow tool.",
            parameters={"type": "object", "properties": {}},
            execute=_slow_tool,
        )
        proto2 = _ScriptedStreamProtocol([
            _simple_stream(
                "Step 1 committed text before slow tool",
                tool_calls=[{"id": "c_slow", "name": "slow_op", "arguments": "{}"}],
                stop="tools",
            ),
        ])
        srv2 = create_agent_server(
            data_dir=tmp_path / "tool_phase",
            protocol=proto2,
            providers=[DEFAULT_PROVIDER],
            profiles=[_default_profile(tools=["slow_op"])],
            default_profile_id="main",
            registered_tools=[slow_tool_def],
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            s2 = await srv2.create_session()
            await s2.submit("run slow tool")
            await asyncio.wait_for(tool_entered.wait(), timeout=5.0)
            await s2.directive("cancel", [])
            await s2.when_idle()
            # Step 1 assistant text is already persisted as msg[1], NOT duplicated as partialOutput
            assert [m["role"] for m in s2.messages()] == ["user", "assistant", "tool"]
            assert s2.turns()[0]["status"] == "cancelled"
            assert "partialOutput" not in s2.turns()[0]
            await s2.close()
        finally:
            await srv2.close()

        # 3. Delegated child streaming cancelled -> child preserves partialOutput, parent's delegation_settled excludes it
        child_streaming = asyncio.Event()
        parent_calls = 0

        def _deleg_router(req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            nonlocal parent_calls
            sys_txt = req["payload"]["messages"][0]["content"]
            if "WORKER_SYS" in sys_txt:
                async def _worker_gen() -> AsyncIterator[dict[str, Any]]:
                    yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "SECRET_CHILD_PARTIAL"}
                    child_streaming.set()
                    await hold.wait()
                    yield {"type": "result", "text": "SECRET_CHILD_PARTIAL", "blocks": [], "stop": "stop"}

                return _worker_gen()

            parent_calls += 1
            if parent_calls == 1:
                return _simple_stream(
                    "Spawning worker",
                    tool_calls=[
                        {
                            "id": "call_spawn",
                            "name": "conversation_spawn",
                            "arguments": json.dumps({
                                "profileId": "worker",
                                "prompt": "Do delegated task",
                            }),
                        }
                    ],
                    stop="tools",
                )(req)
            return _simple_stream("Parent observed cancellation cleanly")(req)

        proto3 = _ScriptedStreamProtocol(_deleg_router)
        srv3 = create_agent_server(
            data_dir=tmp_path / "deleg",
            protocol=proto3,
            providers=[DEFAULT_PROVIDER],
            profiles=[
                _default_profile(
                    delegation={"maxDepth": 2, "maxOpenChildren": 4, "allowedProfiles": ["worker"]},
                ),
                define_profile(
                    id="worker",
                    instructions="WORKER_SYS: perform delegated work.",
                    models={"default": "prov/fast"},
                ),
            ],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            s3 = await srv3.create_session()
            await s3.submit("Delegate work to child")
            await asyncio.wait_for(child_streaming.wait(), timeout=5.0)

            children = s3.conversations.children_of("main")
            assert len(children) == 1
            child_cid = children[0]["conversationId"]

            await s3.conversations.terminate(child_cid)
            await s3.when_idle()

            child_turns = s3.turns(child_cid)
            assert len(child_turns) == 1
            assert child_turns[0]["status"] == "cancelled"
            assert child_turns[0]["partialOutput"]["text"] == "SECRET_CHILD_PARTIAL"

            # Parent's delegation_settled event & subsequent LLM prompt MUST NOT contain child's partialOutput
            parent_msgs_json = json.dumps(s3.messages("main"), ensure_ascii=False)
            assert "delegation_settled" in parent_msgs_json
            assert "SECRET_CHILD_PARTIAL" not in parent_msgs_json
            await s3.close()
        finally:
            await srv3.close()

    asyncio.run(run())


def test_review_p2_1_generic_exception_on_cancel_teardown_preserves_partial_output(tmp_path: Path) -> None:
    async def run() -> None:
        streamed = asyncio.Event()
        hold = asyncio.Event()

        async def _teardown_error_stream(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "Thought before teardown error"}
            yield {"type": "delta", "kind": "text", "blockIndex": 1, "text": "Draft before teardown RuntimeError"}
            streamed.set()
            try:
                await hold.wait()
            except asyncio.CancelledError:
                raise RuntimeError("socket teardown error during cancel") from None
            yield {"type": "result", "text": "unreachable", "blocks": [], "stop": "stop"}

        proto = _ScriptedStreamProtocol([_teardown_error_stream])
        server = create_agent_server(
            data_dir=tmp_path / "p2_1",
            protocol=proto,
            providers=[DEFAULT_PROVIDER],
            profiles=[_default_profile()],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            sess = await server.create_session()
            await sess.submit("Stream then raise RuntimeError during cancel teardown")
            await asyncio.wait_for(streamed.wait(), timeout=5.0)

            await sess.directive("cancel", [])
            await sess.when_idle()

            assert [m["role"] for m in sess.messages()] == ["user"]
            turns = sess.turns()
            assert len(turns) == 1
            assert turns[0]["status"] == "cancelled"
            po = turns[0]["partialOutput"]
            assert po["text"] == "Draft before teardown RuntimeError"
            assert po["blocks"] == [
                {"type": "reasoning", "text": "Thought before teardown error"},
                {"type": "text", "text": "Draft before teardown RuntimeError"},
            ]
            assert po["afterMessageIndex"] == 0
            assert po["attempt"] == 1
            assert po["truncated"] is False

            # Attempt MUST be settled as cancelled (not failed/internal-error)
            att = sess._journal.records.get(f"attempt:{po['requestRef']}:1")
            assert isinstance(att, dict)
            assert att["status"] == "cancelled"
            await sess.close()
        finally:
            await server.close()

    asyncio.run(run())


# ==============================================================================
# 9. Review Adversarial Regressions: P2-3 Commit-1 terminate() Usage Parity,
#    P2-5a/b > 512 KiB Multi-Child Cascade Cancel & 2-Level Subtree Terminate,
#    and P2-5c Active-Stream session.close() -> recover() Zero partialOutput
# ==============================================================================


def _assert_all_journal_rows_le_512kib(journal_path: Path) -> None:
    lines = journal_path.read_bytes().splitlines(keepends=True)
    assert lines, "expected non-empty journal.jsonl"
    for idx, line in enumerate(lines):
        assert len(line) <= 524_288, f"journal row {idx} exceeded 512 KiB: {len(line)} bytes"


def _assert_no_duplicate_change_ids_in_journal(journal_path: Path) -> list[tuple[int, dict[str, Any]]]:
    raw_lines = journal_path.read_bytes().splitlines(keepends=True)
    assert raw_lines, "expected non-empty journal.jsonl"
    parsed: list[tuple[int, dict[str, Any]]] = []
    for idx, raw in enumerate(raw_lines):
        row = json.loads(raw.decode("utf-8"))
        ids = [ch["id"] for ch in row.get("changes") or () if isinstance(ch, dict) and "id" in ch]
        assert len(ids) == len(set(ids)), f"duplicate change IDs in journal row {idx} (seq={row.get('seq')}): {ids}"
        parsed.append((len(raw), row))
    return parsed


def test_review_p2_3_commit1_terminate_race_preserves_usage_and_partial_output(
    tmp_path: Path,
) -> None:
    async def run() -> None:
        deltas_ready = asyncio.Event()
        allow_result = asyncio.Event()
        result_yielded = asyncio.Event()

        async def _race_child_stream(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "Commit-1 race thought"}
            yield {"type": "delta", "kind": "text", "blockIndex": 1, "text": "Commit-1 race partial text"}
            yield {
                "type": "usage",
                "usage": {"input": 120, "output": 45},
                "finalFields": ["input", "output"],
            }
            deltas_ready.set()
            await allow_result.wait()
            yield {
                "type": "result",
                "text": "Commit-1 race partial text",
                "blocks": [
                    {"type": "reasoning", "text": "Commit-1 race thought"},
                    {"type": "text", "text": "Commit-1 race partial text"},
                ],
                "stop": "stop",
                "usage": {"input": 120, "output": 45},
                "finalFields": ["input", "output"],
            }
            result_yielded.set()

        proto = _ScriptedStreamProtocol([_race_child_stream])
        server = create_agent_server(
            data_dir=tmp_path / "p2_3",
            protocol=proto,
            providers=[DEFAULT_PROVIDER],
            profiles=[
                _default_profile(
                    delegation={"maxDepth": 2, "maxOpenChildren": 4, "allowedProfiles": ["worker"]},
                ),
                _default_profile(pid="worker"),
            ],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            session = await server.create_session()
            sid = session.session_id
            child = await session.conversations.create(profile_id="worker", parent_id="main")
            await child.submit("Trigger Commit-1 terminate race")
            await asyncio.wait_for(deltas_ready.wait(), timeout=5.0)

            lock_acquired = asyncio.Event()
            release_lock = asyncio.Event()

            async def _hold_commit_lock() -> None:
                lock_acquired.set()
                await release_lock.wait()

            lock_task = asyncio.create_task(session.run_with_commit_lock(_hold_commit_lock))
            await asyncio.wait_for(lock_acquired.wait(), timeout=5.0)

            # Queue terminate() FIRST on _commit_lock while is_closing(child.id) is still False.
            term_task = asyncio.create_task(session.conversations.terminate(child.id))
            for _ in range(5):
                await asyncio.sleep(0)
            assert not session.is_closing(child.id)

            # Let model stream finish; execute_sampling_step passes post-stream check and
            # queues SECOND on _commit_lock at Commit 1 (_commit_assistant_step).
            allow_result.set()
            await asyncio.wait_for(result_yielded.wait(), timeout=5.0)
            drv = session.drivers[child.id]
            for _ in range(20):
                if drv._active_model_task is None:
                    break
                await asyncio.sleep(0)
            assert drv._active_model_task is None
            for _ in range(5):
                await asyncio.sleep(0)

            # Release _commit_lock: terminate() marks is_closing(child.id)=True FIRST,
            # then Commit 1 sees is_closing(child.id)==True and aborts cleanly while still
            # persisting confirmed usage/finalFields and capturing partialOutput.
            release_lock.set()
            term_res = await asyncio.wait_for(term_task, timeout=5.0)
            await lock_task

            assert term_res["lifecycle"] == "closed"
            assert [m["role"] for m in session.messages(child.id)] == ["user"]

            child_turns = session.turns(child.id)
            assert len(child_turns) == 1
            assert child_turns[0]["status"] == "cancelled"
            po = child_turns[0]["partialOutput"]
            assert po["text"] == "Commit-1 race partial text"
            assert po["blocks"] == [
                {"type": "reasoning", "text": "Commit-1 race thought"},
                {"type": "text", "text": "Commit-1 race partial text"},
            ]
            assert po["attempt"] == 1
            assert po["afterMessageIndex"] == 0
            assert po["truncated"] is False

            att = session._journal.records.get(f"attempt:{po['requestRef']}:1")
            assert isinstance(att, dict)
            assert att["status"] == "cancelled"
            assert att["error"] == {"code": "cancelled"}
            assert att["usage"] == {"input": 120, "output": 45}
            assert att["finalFields"] == ["input", "output"]

            u_live = session.usage()
            assert u_live["totals"]["tokens"]["input"]["observed"] == 120
            assert u_live["totals"]["tokens"]["output"]["observed"] == 45
            assert session.confirmed_session_tokens_lower_bound() == 165

            # P2-A guard: calling record_attempt_terminal again on an already-settled attempt
            # MUST be a no-op (zero extra journal rows, preserved original usage/finalFields).
            from solaris_agent.runtime.execution.sampling import record_attempt_terminal

            seq_before_dup = session._journal.seq
            await record_attempt_terminal(
                drv,
                po["requestRef"],
                child_turns[0]["turnId"],
                "prov/fast",
                att["createdAt"],
                "failed",
                "internal-error",
                attempt_number=1,
                usage={"input": 999, "output": 999},
                final_fields=["input", "output"],
            )
            assert session._journal.seq == seq_before_dup
            assert session._journal.records[f"attempt:{po['requestRef']}:1"]["status"] == "cancelled"
            assert session._journal.records[f"attempt:{po['requestRef']}:1"]["usage"] == {
                "input": 120,
                "output": 45,
            }

            await session.close()

            reopened = await server.open_session(sid)
            assert reopened.turns(child.id)[0]["partialOutput"] == po
            assert reopened.usage() == u_live
            await reopened.close()
        finally:
            await server.close()

    asyncio.run(run())


def test_review_p2_5a_cascade_cancel_five_large_children_chunks_without_413(
    tmp_path: Path,
) -> None:
    async def run() -> None:
        num_children = 5
        streamed_events = [asyncio.Event() for _ in range(num_children)]
        hold = asyncio.Event()

        def _child_router(req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            user_text = ""
            for msg in req["payload"]["messages"]:
                if msg.get("role") == "user":
                    user_text = str(msg.get("content", ""))
            idx = int(user_text.split("CHILD_TAG_", 1)[1].split()[0])
            r_prefix = f"R{idx}:"
            t_prefix = f"T{idx}:"

            async def _gen() -> AsyncIterator[dict[str, Any]]:
                yield {
                    "type": "delta",
                    "kind": "reasoning",
                    "blockIndex": 0,
                    "text": r_prefix + ("r" * 40_000),
                }
                yield {
                    "type": "delta",
                    "kind": "text",
                    "blockIndex": 1,
                    "text": t_prefix + ("t" * 70_000),
                }
                streamed_events[idx].set()
                await hold.wait()
                yield {"type": "result", "text": "unreachable", "blocks": [], "stop": "stop"}

            return _gen()

        proto = _ScriptedStreamProtocol(_child_router)
        server = create_agent_server(
            data_dir=tmp_path / "p2_5a",
            protocol=proto,
            providers=[DEFAULT_PROVIDER],
            profiles=[
                _default_profile(
                    delegation={"maxDepth": 2, "maxOpenChildren": 8, "allowedProfiles": ["worker"]},
                ),
                _default_profile(pid="worker"),
            ],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            session = await server.create_session()
            sid = session.session_id
            journal_path = Path(session._journal.path)

            children = [
                await session.conversations.create(profile_id="worker", parent_id="main")
                for _ in range(num_children)
            ]
            for i, ch in enumerate(children):
                await ch.submit(f"Stream large partial CHILD_TAG_{i} payload")
            await asyncio.wait_for(
                asyncio.gather(*(ev.wait() for ev in streamed_events)),
                timeout=10.0,
            )

            seq_before = session._journal.seq
            cancel_res = await session.cancel_conversation("main", cascade_children=True)
            await session.when_idle()
            seq_after = session._journal.seq

            assert cancel_res["conversationId"] == "main"
            assert seq_after - seq_before >= 2, (
                f"expected multi-batch chunking (> 800 KiB > 512 KiB cap), got seq delta {seq_after - seq_before}"
            )
            _assert_all_journal_rows_le_512kib(journal_path)
            parsed_rows = _assert_no_duplicate_change_ids_in_journal(journal_path)

            # P1-B invariant: NO conversation:<cid> may commit lifecycle == "idle" in an earlier
            # journal row than its own conv:<cid>:turn:<tid> committing status == "cancelled".
            child_ids = {ch.id for ch in children}
            turn_cancelled_seq: dict[str, int] = {}
            conv_idle_seq: dict[str, int] = {}
            for _raw_len, row in parsed_rows:
                seq = int(row["seq"])
                if seq <= seq_before:
                    continue
                for ch_entry in row.get("changes") or ():
                    cid_key = ch_entry.get("id", "")
                    val = ch_entry.get("value")
                    if not isinstance(val, dict):
                        continue
                    if cid_key.startswith("conv:") and ":turn:" in cid_key:
                        c_id = val.get("conversationId")
                        if c_id in child_ids and val.get("status") == "cancelled":
                            turn_cancelled_seq.setdefault(c_id, seq)
                    elif cid_key.startswith("conversation:"):
                        c_id = val.get("conversationId")
                        if c_id in child_ids and val.get("lifecycle") == "idle":
                            conv_idle_seq.setdefault(c_id, seq)
            assert set(turn_cancelled_seq.keys()) == child_ids
            assert set(conv_idle_seq.keys()) == child_ids
            for c_id in child_ids:
                assert turn_cancelled_seq[c_id] <= conv_idle_seq[c_id], (
                    f"P1-B violated for {c_id}: conversation committed idle at seq={conv_idle_seq[c_id]} "
                    f"before turn committed cancelled at seq={turn_cancelled_seq[c_id]}"
                )

            live_pos: dict[str, dict[str, Any]] = {}
            for i, ch in enumerate(children):
                turns = session.turns(ch.id)
                assert len(turns) == 1
                assert turns[0]["status"] == "cancelled"
                po = turns[0]["partialOutput"]
                assert po["truncated"] is True
                assert po["attempt"] == 1
                assert po["afterMessageIndex"] == 0
                assert po["text"].startswith(f"T{i}:")
                assert serialized_inner_json_bytes(po["text"]) == MAX_PARTIAL_OUTPUT_TEXT_BYTES
                assert len(po["blocks"]) == 2
                assert po["blocks"][0]["type"] == "reasoning"
                assert po["blocks"][0]["text"].startswith(f"R{i}:")
                assert (
                    serialized_inner_json_bytes(po["blocks"][0]["text"])
                    == MAX_PARTIAL_OUTPUT_REASONING_BYTES
                )
                assert po["blocks"][1] == {"type": "text", "text": po["text"]}
                live_pos[ch.id] = po

            with (await server.inspect_session(sid)) as insp:
                for ch in children:
                    assert insp.turns(ch.id)[0]["partialOutput"] == live_pos[ch.id]

            await session.close()

            reopened = await server.open_session(sid)
            for ch in children:
                r_turns = reopened.turns(ch.id)
                assert len(r_turns) == 1
                assert r_turns[0]["status"] == "cancelled"
                assert r_turns[0]["partialOutput"] == live_pos[ch.id]
            await reopened.close()
        finally:
            await server.close()

    asyncio.run(run())


def test_review_p2_5b_terminate_two_level_subtree_over_600kib_chunks_without_413(
    tmp_path: Path,
) -> None:
    async def run() -> None:
        node_tags = ["CHILD", "GC_0", "GC_1", "GC_2", "GC_3"]
        streamed_events = {tag: asyncio.Event() for tag in node_tags}
        hold = asyncio.Event()

        def _subtree_router(req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            user_text = ""
            for msg in req["payload"]["messages"]:
                if msg.get("role") == "user":
                    user_text = str(msg.get("content", ""))
            tag = user_text.split("NODE_TAG_", 1)[1].split()[0]

            async def _gen() -> AsyncIterator[dict[str, Any]]:
                yield {
                    "type": "delta",
                    "kind": "reasoning",
                    "blockIndex": 0,
                    "text": f"R_{tag}:" + ("r" * 40_000),
                }
                yield {
                    "type": "delta",
                    "kind": "text",
                    "blockIndex": 1,
                    "text": f"T_{tag}:" + ("t" * 70_000),
                }
                streamed_events[tag].set()
                await hold.wait()
                yield {"type": "result", "text": "unreachable", "blocks": [], "stop": "stop"}

            return _gen()

        proto = _ScriptedStreamProtocol(_subtree_router)
        server = create_agent_server(
            data_dir=tmp_path / "p2_5b",
            protocol=proto,
            providers=[DEFAULT_PROVIDER],
            profiles=[
                _default_profile(
                    delegation={"maxDepth": 3, "maxOpenChildren": 8, "allowedProfiles": ["manager"]},
                ),
                _default_profile(
                    pid="manager",
                    delegation={"maxDepth": 2, "maxOpenChildren": 8, "allowedProfiles": ["worker"]},
                ),
                _default_profile(pid="worker"),
            ],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            session = await server.create_session()
            sid = session.session_id
            journal_path = Path(session._journal.path)

            child = await session.conversations.create(profile_id="manager", parent_id="main")
            grandchildren = [
                await session.conversations.create(profile_id="worker", parent_id=child.id)
                for _ in range(4)
            ]
            all_nodes = [("CHILD", child), *((f"GC_{i}", gc) for i, gc in enumerate(grandchildren))]

            for tag, handle in all_nodes:
                await handle.submit(f"Stream subtree partial NODE_TAG_{tag} payload")
            await asyncio.wait_for(
                asyncio.gather(*(ev.wait() for ev in streamed_events.values())),
                timeout=10.0,
            )

            seq_before = session._journal.seq
            term_res = await session.conversations.terminate(child.id)
            seq_after = session._journal.seq

            assert term_res["lifecycle"] == "closed"
            assert seq_after - seq_before >= 2, (
                f"expected multi-batch subtree terminate (> 600 KiB > 512 KiB cap), got seq delta {seq_after - seq_before}"
            )
            _assert_all_journal_rows_le_512kib(journal_path)
            assert not any(
                k.startswith("subtree-close:") and isinstance(v, dict) and v.get("status") == "closing"
                for k, v in session._journal.records.items()
            )

            live_pos: dict[str, dict[str, Any]] = {}
            for tag, handle in all_nodes:
                rec = session.get_conversation(handle.id)
                assert rec is not None and rec["lifecycle"] == "closed"
                turns = session.turns(handle.id)
                assert len(turns) == 1
                assert turns[0]["status"] == "cancelled"
                po = turns[0]["partialOutput"]
                assert po["truncated"] is True
                assert po["attempt"] == 1
                assert po["afterMessageIndex"] == 0
                assert po["text"].startswith(f"T_{tag}:")
                assert serialized_inner_json_bytes(po["text"]) == MAX_PARTIAL_OUTPUT_TEXT_BYTES
                assert len(po["blocks"]) == 2
                assert po["blocks"][0]["type"] == "reasoning"
                assert po["blocks"][0]["text"].startswith(f"R_{tag}:")
                assert (
                    serialized_inner_json_bytes(po["blocks"][0]["text"])
                    == MAX_PARTIAL_OUTPUT_REASONING_BYTES
                )
                assert po["blocks"][1] == {"type": "text", "text": po["text"]}
                live_pos[handle.id] = po

            with (await server.inspect_session(sid)) as insp:
                for _tag, handle in all_nodes:
                    assert insp.turns(handle.id)[0]["partialOutput"] == live_pos[handle.id]

            await session.close()

            reopened = await server.open_session(sid)
            for _tag, handle in all_nodes:
                rec_cold = reopened.get_conversation(handle.id)
                assert rec_cold is not None and rec_cold["lifecycle"] == "closed"
                r_turns = reopened.turns(handle.id)
                assert len(r_turns) == 1
                assert r_turns[0]["status"] == "cancelled"
                assert r_turns[0]["partialOutput"] == live_pos[handle.id]
            await reopened.close()
        finally:
            await server.close()

    asyncio.run(run())


def test_review_p2_5c_active_stream_session_close_then_recover_persists_zero_partial_output(
    tmp_path: Path,
) -> None:
    async def run() -> None:
        streamed = asyncio.Event()
        hold = asyncio.Event()

        async def _active_stream(_req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            yield {
                "type": "delta",
                "kind": "reasoning",
                "blockIndex": 0,
                "text": "CLOSE_CRASH_REASONING_DRAFT",
            }
            yield {
                "type": "delta",
                "kind": "text",
                "blockIndex": 1,
                "text": "CLOSE_CRASH_VISIBLE_TEXT_DRAFT",
            }
            streamed.set()
            await hold.wait()
            yield {"type": "result", "text": "unreachable", "blocks": [], "stop": "stop"}

        proto = _ScriptedStreamProtocol([_active_stream])
        server = create_agent_server(
            data_dir=tmp_path / "p2_5c",
            protocol=proto,
            providers=[DEFAULT_PROVIDER],
            profiles=[_default_profile()],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            session = await server.create_session()
            sid = session.session_id
            journal_path = Path(session._journal.path)

            await session.submit("Close session mid-stream without cancelling")
            await asyncio.wait_for(streamed.wait(), timeout=5.0)
            await session.close()

            reopened = await server.open_session(sid)
            await reopened.recover()
            await reopened.when_idle()

            turns = reopened.turns()
            assert len(turns) == 1
            assert turns[0]["status"] in ("failed", "cancelled")
            assert "partialOutput" not in turns[0]

            with (await server.inspect_session(sid)) as insp:
                insp_turns = insp.turns()
                assert len(insp_turns) == 1
                assert "partialOutput" not in insp_turns[0]

            raw_journal = journal_path.read_text(encoding="utf-8")
            assert "partialOutput" not in raw_journal
            assert "CLOSE_CRASH_REASONING_DRAFT" not in raw_journal
            assert "CLOSE_CRASH_VISIBLE_TEXT_DRAFT" not in raw_journal

            await reopened.close()
        finally:
            await server.close()

    asyncio.run(run())


def test_review_p2_b_large_staged_events_and_partial_output_multi_batch_cancel_invariant(
    tmp_path: Path,
) -> None:
    """P2-B + P1-B: 8x70 KiB stagedEvents + ~164 KiB partialOutput multi-batch cancel & Chunk-0 crash recovery."""

    async def run() -> None:
        streamed = asyncio.Event()
        hold = asyncio.Event()
        staged_count = 8
        huge_reasoning = "R-MAIN-" + ("r" * 40_000)
        huge_text = "T-MAIN-" + ("t" * 70_000)

        def _router(req: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
            blob = json.dumps(req["payload"]["messages"], ensure_ascii=False)
            if "SIDEBAND_STAGE_8X70K" in blob:
                return _simple_stream("sideband ok")(req)

            async def _main_gen() -> AsyncIterator[dict[str, Any]]:
                yield {"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": huge_reasoning}
                yield {"type": "delta", "kind": "text", "blockIndex": 1, "text": huge_text}
                streamed.set()
                await hold.wait()
                yield {"type": "result", "text": "unreachable", "blocks": [], "stop": "stop"}

            return _main_gen()

        proto = _ScriptedStreamProtocol(_router)
        server = create_agent_server(
            data_dir=tmp_path / "p2_b_live",
            protocol=proto,
            providers=[DEFAULT_PROVIDER],
            profiles=[_default_profile()],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        sid = "s-large-staged-p2b"
        cancel_req_id = "req-large-staged-cancel-1"
        raw_journal_lines: list[bytes] = []
        chunk0_line_idx: int | None = None
        main_turn_id = ""
        try:
            session = await server.create_session(session_id=sid)
            journal_path = Path(session._journal.path)

            sub = await session.submit("Stream large partial output")
            main_turn_id = sub["turnId"]
            await asyncio.wait_for(streamed.wait(), timeout=5.0)

            def _stage_eight_large_events(_res: Any, commit: Any) -> None:
                for i in range(staged_count):
                    commit.record_event({
                        "event": "conversation_consulted",
                        "content": f"STAGED-EVENT-{i}-" + ("e" * 70_000),
                    })

            await session.conversations.foreground().sideband(
                directive_prompt="SIDEBAND_STAGE_8X70K",
                on_complete=_stage_eight_large_events,
            )
            assert len(session.conversations.foreground().record()["stagedEvents"]) == staged_count

            seq_before = session._journal.seq
            cancel_res = await session.directive("cancel", [], request_id=cancel_req_id)
            await session.when_idle()

            raw_journal_lines = journal_path.read_bytes().splitlines(keepends=True)
            parsed_rows = _assert_no_duplicate_change_ids_in_journal(journal_path)

            cancel_rows: list[tuple[int, int, dict[str, Any]]] = []
            turn_cancelled_seq: int | None = None
            conv_idle_seq: int | None = None
            directive_seq: int | None = None
            saw_intermediate_active_with_staged = False

            for line_idx, (raw_len, row) in enumerate(parsed_rows):
                assert raw_len <= 1_048_576, f"row {line_idx} exceeded 1 MiB journal cap: {raw_len} B"
                seq = int(row["seq"])
                if seq > seq_before:
                    cancel_rows.append((line_idx, raw_len, row))
                for ch_entry in row.get("changes") or ():
                    ch_id = ch_entry.get("id", "")
                    val = ch_entry.get("value")
                    if not isinstance(val, dict):
                        continue
                    if ch_id == "conversation:main":
                        lc = val.get("lifecycle")
                        rem_staged = val.get("stagedEvents") or []
                        assert not (lc == "idle" and len(rem_staged) > 0), (
                            f"P2-B violated at seq={seq}: lifecycle=='idle' with len(stagedEvents)={len(rem_staged)}"
                        )
                        if seq > seq_before:
                            if lc == "active" and 0 < len(rem_staged) < staged_count:
                                saw_intermediate_active_with_staged = True
                                if chunk0_line_idx is None:
                                    chunk0_line_idx = line_idx
                            if lc == "idle" and conv_idle_seq is None:
                                conv_idle_seq = seq
                    elif ch_id == f"conv:main:turn:{main_turn_id}":
                        if val.get("status") == "cancelled" and turn_cancelled_seq is None:
                            turn_cancelled_seq = seq
                    elif ch_id == f"directive:main:{cancel_req_id}":
                        directive_seq = int(val["commitSeq"])
                        assert directive_seq == seq

            assert len(cancel_rows) >= 3, (
                f"expected >= 3 multi-batch cancel commits (Phase 2 split + Phase 3), got {len(cancel_rows)}"
            )
            assert saw_intermediate_active_with_staged is True
            assert chunk0_line_idx is not None
            # Every chunk after the irreducible single-msg + remaining-stagedEvents Chunk 0 is <= 512 KiB.
            le_512k_cancel_batches = [r for r in cancel_rows if r[1] <= 524_288]
            assert len(le_512k_cancel_batches) >= 2
            assert turn_cancelled_seq is not None and conv_idle_seq is not None
            assert turn_cancelled_seq <= conv_idle_seq, (
                f"P1-B violated: conversation:main committed idle at seq={conv_idle_seq} "
                f"before turn committed cancelled at seq={turn_cancelled_seq}"
            )
            max_cancel_seq = max(int(r[2]["seq"]) for r in cancel_rows)
            assert directive_seq == max_cancel_seq
            assert cancel_res["commitSeq"] == max_cancel_seq

            # Idempotent cancel replay returns exact same final commitSeq.
            replay_res = await session.directive("cancel", [], request_id=cancel_req_id)
            assert replay_res["replayed"] is True
            assert replay_res["commitSeq"] == cancel_res["commitSeq"]

            # Verify final messages (1 user + 8 materialized stagedEvents) and TurnRecord.partialOutput.
            msgs = session.messages()
            assert len(msgs) == 1 + staged_count
            for i in range(staged_count):
                assert msgs[1 + i]["role"] == "event"
                assert msgs[1 + i]["event"] == "conversation_consulted"
                assert msgs[1 + i]["content"].startswith(f"STAGED-EVENT-{i}-")

            turns = session.turns()
            assert len(turns) == 1 and turns[0]["status"] == "cancelled"
            po = turns[0]["partialOutput"]
            assert po["afterMessageIndex"] == staged_count
            assert po["truncated"] is True
            assert po["text"].startswith("T-MAIN-")
            assert serialized_inner_json_bytes(po["text"]) == MAX_PARTIAL_OUTPUT_TEXT_BYTES
            assert len(po["blocks"]) == 2
            assert po["blocks"][0]["type"] == "reasoning"
            assert po["blocks"][0]["text"].startswith("R-MAIN-")
            assert (
                serialized_inner_json_bytes(po["blocks"][0]["text"])
                == MAX_PARTIAL_OUTPUT_REASONING_BYTES
            )
            assert po["blocks"][1] == {"type": "text", "text": po["text"]}

            await session.close()

            reopened = await server.open_session(sid)
            assert len(reopened.messages()) == 1 + staged_count
            assert reopened.turns()[0]["partialOutput"] == po
            await reopened.close()
        finally:
            await server.close()

        # Simulate mid-cancel crash IMMEDIATELY after Chunk 0 (before Chunk 1 & Phase 3 committed).
        assert chunk0_line_idx is not None
        crash_dir = tmp_path / "p2_b_crash_chunk0"
        crash_sess_dir = crash_dir / "sessions" / sid
        crash_sess_dir.mkdir(parents=True)
        crash_journal = crash_sess_dir / "journal.jsonl"
        crash_journal.write_bytes(b"".join(raw_journal_lines[: chunk0_line_idx + 1]))

        crash_server = create_agent_server(
            data_dir=crash_dir,
            protocol=_ScriptedStreamProtocol([]),
            providers=[DEFAULT_PROVIDER],
            profiles=[_default_profile()],
            default_profile_id="main",
            resolve_credential=lambda _ref: "sk-test",
        )
        try:
            s_crash = await crash_server.open_session(sid)
            pre_conv = s_crash.get_conversation("main")
            assert pre_conv is not None
            assert pre_conv["lifecycle"] == "active"
            assert pre_conv.get("activeTurnId") == main_turn_id
            assert 0 < len(pre_conv.get("stagedEvents") or []) < staged_count
            assert s_crash.turns()[0]["status"] == "running"

            rec_res = await s_crash.recover()
            await s_crash.when_idle()
            assert "main" in rec_res["recoveredConversations"]

            post_conv = s_crash.get_conversation("main")
            assert post_conv is not None
            assert post_conv["lifecycle"] == "idle"
            assert post_conv.get("stagedEvents") == []
            assert "activeTurnId" not in post_conv

            # ZERO stranded running turns, ZERO partialOutput on crash recovery,
            # and ALL 8 stagedEvents preserved with zero loss and zero duplication.
            post_turns = s_crash.turns()
            assert len(post_turns) == 1
            assert post_turns[0]["status"] == "failed"
            assert "partialOutput" not in post_turns[0]

            post_msgs = s_crash.messages()
            assert len(post_msgs) == 1 + staged_count
            assert [m["index"] for m in post_msgs] == list(range(1 + staged_count))
            for i in range(staged_count):
                assert post_msgs[1 + i]["role"] == "event"
                assert post_msgs[1 + i]["content"].startswith(f"STAGED-EVENT-{i}-")

            # Verify crash-recovered journal also upholds every batch invariant.
            for raw_len, row in _assert_no_duplicate_change_ids_in_journal(crash_journal):
                assert raw_len <= 1_048_576
                for ch_entry in row.get("changes") or ():
                    if ch_entry.get("id") == "conversation:main" and isinstance(ch_entry.get("value"), dict):
                        v = ch_entry["value"]
                        assert not (v.get("lifecycle") == "idle" and len(v.get("stagedEvents") or []) > 0)

            await s_crash.close()
        finally:
            await crash_server.close()

    asyncio.run(run())




