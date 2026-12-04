"""REAL OS subprocess SIGKILL crash-recovery integration tests (Layers 1–5)."""

import asyncio
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

from solaris_agent import create_agent_server, define_profile, define_tool
from .helpers import DEFAULT_PROVIDER, MockProtocol

_WORKER_SCRIPT = r'''
import asyncio, json, os, sys
from pathlib import Path
from solaris_agent import create_agent_server, define_profile, define_tool

mode = sys.argv[1]
data_dir = Path(sys.argv[2])
ready_file = Path(sys.argv[3])

PROV = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://api.example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "prov-key"},
    "models": [
        {"id": "fast", "contextTokens": 32000, "maxOutputTokens": 4000, "reasoningEfforts": ["low", "medium", "high"]},
        {"id": "tiny", "contextTokens": 1200, "maxOutputTokens": 200},
        {"id": "alt", "contextTokens": 32000, "maxOutputTokens": 4000, "reasoningEfforts": ["low", "high"]},
    ],
}

class WorkerProto:
    def __init__(self, responses):
        self._responses = responses
        self._i = 0

    async def stream(self, _req):
        item = self._responses[self._i] if self._i < len(self._responses) else {"text": "ok", "stop": "stop"}
        self._i += 1
        yield {"type": "result", "text": item.get("text", ""), "blocks": [], "stop": item.get("stop", "stop"),
               **({"toolCalls": item["toolCalls"]} if item.get("toolCalls") else {}), "usage": {"input": 5, "output": 5}}

async def main():
    if mode == "mid_tool":
        async def hang(_a, _c):
            ready_file.write_text("READY", encoding="utf-8")
            await asyncio.sleep(60)
            return "never"
        t = define_tool(name="hang_tool", description="Hang", parameters={"type": "object"}, execute=hang)
        p = define_profile(id="main", instructions="M", models={"default": "prov/fast"}, tools=["hang_tool"])
        srv = create_agent_server(
            data_dir=data_dir, profiles=[p], providers=[PROV], registered_tools=[t],
            protocol=WorkerProto([{"text": "", "stop": "tools", "toolCalls": [{"id": "h1", "name": "hang_tool", "arguments": "{}"}]}]),
        )
        s = await srv.create_session(session_id="s1", profile_id="main")
        await s.submit("run hang")
        await asyncio.sleep(60)

    elif mode == "commit2_before_commit3":
        # Two tools: fast_done finishes (Commit 2 persisted receiptContent!), slow_hang hangs so Commit 3 hasn't run!
        fast_done = asyncio.Event()
        def fast_fn(_a, _c):
            fast_done.set()
            return {"fastResult": "SAVED_AT_COMMIT_2"}
        async def slow_fn(_a, _c):
            await fast_done.wait()
            await asyncio.sleep(0.05)
            ready_file.write_text("READY", encoding="utf-8")
            await asyncio.sleep(60)
            return "never"
        t1 = define_tool(name="fast_tool", description="Fast", parameters={"type": "object"}, execute=fast_fn)
        t2 = define_tool(name="slow_tool", description="Slow", parameters={"type": "object"}, execute=slow_fn)
        p = define_profile(id="main", instructions="M", models={"default": "prov/fast"}, tools=["fast_tool", "slow_tool"],
                           tool_scheduling={"maxConcurrentTools": 2})
        srv = create_agent_server(
            data_dir=data_dir, profiles=[p], providers=[PROV], registered_tools=[t1, t2],
            protocol=WorkerProto([{
                "text": "", "stop": "tools",
                "toolCalls": [
                    {"id": "f1", "name": "fast_tool", "arguments": "{}"},
                    {"id": "s1", "name": "slow_tool", "arguments": "{}"},
                ],
            }]),
        )
        s = await srv.create_session(session_id="s1", profile_id="main")
        await s.submit("mixed batch")
        await asyncio.sleep(60)

    elif mode in ("ask_unexpired", "ask_offline_expired"):
        timeout_ms = 60_000 if mode == "ask_unexpired" else 120
        p = define_profile(id="main", instructions="M", models={"default": "prov/fast"},
                           human_interaction={"allowAskUser": True, "askTimeoutMs": timeout_ms})
        srv = create_agent_server(
            data_dir=data_dir, profiles=[p], providers=[PROV],
            protocol=WorkerProto([{"text": "", "stop": "tools", "toolCalls": [{"id": "ak1", "name": "ask_user", "arguments": json.dumps({"question": "confirm?"})}]}]),
            on_interaction=lambda r: ready_file.write_text(r["interactionId"], encoding="utf-8"),
        )
        s = await srv.create_session(session_id="s1", profile_id="main")
        await s.submit("need input")
        await asyncio.sleep(60)

    elif mode in ("approval_approve", "approval_deny"):
        t = define_tool(name="risky", description="Risky", parameters={"type": "object"},
                        approval_policy="always", execute=lambda _a, _c: {"ran": True})
        p = define_profile(id="main", instructions="M", models={"default": "prov/fast"}, tools=["risky"],
                           human_interaction={"approvalTimeoutMs": 60_000})
        srv = create_agent_server(
            data_dir=data_dir, profiles=[p], providers=[PROV], registered_tools=[t],
            protocol=WorkerProto([{"text": "", "stop": "tools", "toolCalls": [{"id": "rk1", "name": "risky", "arguments": "{}"}]}]),
            on_interaction=lambda r: ready_file.write_text(r["interactionId"], encoding="utf-8"),
        )
        s = await srv.create_session(session_id="s1", profile_id="main")
        await s.submit("do risky")
        await asyncio.sleep(60)

    elif mode == "queued_followup":
        entered = asyncio.Event()
        async def hang(_a, _c):
            entered.set()
            await asyncio.sleep(60)
            return "never"
        t = define_tool(name="hang_tool", description="Hang", parameters={"type": "object"}, execute=hang)
        p = define_profile(id="main", instructions="M", models={"default": "prov/fast"}, tools=["hang_tool"])
        srv = create_agent_server(
            data_dir=data_dir, profiles=[p], providers=[PROV], registered_tools=[t],
            protocol=WorkerProto([{"text": "", "stop": "tools", "toolCalls": [{"id": "h1", "name": "hang_tool", "arguments": "{}"}]}]),
        )
        s = await srv.create_session(session_id="s1", profile_id="main")
        await s.submit("turn 1")
        await entered.wait()
        await s.directive("followUp", [{"type": "message", "content": "turn 2 survived crash"}], request_id="fu-req-1")
        ready_file.write_text("READY", encoding="utf-8")
        await asyncio.sleep(60)

asyncio.run(main())
'''


def _spawn_and_sigkill(tmp_path: Path, mode: str) -> str:
    ready_file = tmp_path / f"ready-{mode}.txt"
    env = dict(os.environ)
    src_path = str(Path(__file__).resolve().parents[1] / "src")
    env["PYTHONPATH"] = src_path + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    proc = subprocess.Popen(
        [sys.executable, "-c", _WORKER_SCRIPT, mode, str(tmp_path), str(ready_file)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    deadline = time.monotonic() + 10.0
    while not ready_file.exists():
        if proc.poll() is not None:
            out, err = proc.communicate()
            raise RuntimeError(f"Worker exited prematurely ({proc.returncode}): {err.decode()}")
        if time.monotonic() > deadline:
            proc.kill()
            proc.wait()
            raise TimeoutError(f"Worker {mode} never became ready")
        time.sleep(0.02)
    payload = ready_file.read_text(encoding="utf-8")
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait(timeout=5.0)
    return payload


def test_sigkill_mid_tool_recovery_repairs_and_pairs_receipt(tmp_path: Path):
    _spawn_and_sigkill(tmp_path, "mid_tool")

    async def verify():
        t = define_tool(name="hang_tool", description="Hang", parameters={"type": "object"}, execute=lambda _a, _c: "ok")
        p = define_profile(id="main", instructions="M", models={"default": "prov/fast"}, tools=["hang_tool"])
        srv = create_agent_server(
            data_dir=tmp_path, profiles=[p], providers=[DEFAULT_PROVIDER], registered_tools=[t],
            protocol=MockProtocol([{"text": "after-recovery", "stop": "stop"}]),
        )
        try:
            sess = await srv.open_session("s1")
            rec = await sess.recover()
            assert "main" in rec["recoveredConversations"]
            assert sess.conversations.foreground().record()["lifecycle"] == "idle"
            # Paired tool receipt exists for crashed non-idempotent hang_tool (interrupted-unknown)!
            tool_msgs = [m for m in sess.messages("main") if m["role"] == "tool"]
            assert len(tool_msgs) == 1
            assert "interrupted-unknown" in tool_msgs[0]["content"]
            assert len(sess.safe_points()) >= 2

            await sess.submit("continue after crash")
            await sess.when_idle()
            assert sess.turns("main")[-1]["output"] == "after-recovery"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(verify())


def test_sigkill_p0_c_mixed_batch_commit2_preserved_before_commit3(tmp_path: Path):
    _spawn_and_sigkill(tmp_path, "commit2_before_commit3")

    async def verify():
        t1 = define_tool(name="fast_tool", description="Fast", parameters={"type": "object"}, execute=lambda _a, _c: "x")
        t2 = define_tool(name="slow_tool", description="Slow", parameters={"type": "object"}, execute=lambda _a, _c: "y")
        p = define_profile(
            id="main", instructions="M", models={"default": "prov/fast"},
            tools=["fast_tool", "slow_tool"], tool_scheduling={"maxConcurrentTools": 2},
        )
        srv = create_agent_server(
            data_dir=tmp_path, profiles=[p], providers=[DEFAULT_PROVIDER], registered_tools=[t1, t2],
            protocol=MockProtocol(),
        )
        try:
            sess = await srv.open_session("s1")
            await sess.recover()
            tool_msgs = [m for m in sess.messages("main") if m["role"] == "tool"]
            assert len(tool_msgs) == 2
            # Declaration order preserved: [0] fast_tool (Commit 2 receipt preserved!), [1] slow_tool (crashed)!
            assert tool_msgs[0]["callId"] == "f1"
            assert "SAVED_AT_COMMIT_2" in tool_msgs[0]["content"]
            assert tool_msgs[0]["isError"] is False
            assert tool_msgs[1]["callId"] == "s1"
            assert "interrupted-unknown" in tool_msgs[1]["content"]
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(verify())


def test_sigkill_ask_user_offline_expired_and_unexpired_resume(tmp_path: Path):
    # 1) Offline-expired ask_user -> recover() deterministically expires and continues Turn!
    d1 = tmp_path / "exp"
    d1.mkdir()
    iid1 = _spawn_and_sigkill(d1, "ask_offline_expired")
    time.sleep(0.2)

    async def verify_exp():
        p = define_profile(
            id="main", instructions="M", models={"default": "prov/fast"},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 120},
        )
        srv = create_agent_server(
            data_dir=d1, profiles=[p], providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([{"text": "continued-after-offline-timeout", "stop": "stop"}]),
        )
        try:
            sess = await srv.open_session("s1")
            rec = await sess.recover()
            assert iid1 in rec["expiredInteractions"]
            await sess.when_idle(timeout_s=5.0)
            assert sess.interactions.get(iid1)["status"] == "expired"
            assert sess.turns("main")[-1]["status"] == "completed"
            assert sess.turns("main")[-1]["output"] == "continued-after-offline-timeout"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(verify_exp())

    # 2) Unexpired ask_user -> recover() resumes -> host resolves -> Turn completes!
    d2 = tmp_path / "live"
    d2.mkdir()
    iid2 = _spawn_and_sigkill(d2, "ask_unexpired")

    async def verify_live():
        p = define_profile(
            id="main", instructions="M", models={"default": "prov/fast"},
            human_interaction={"allowAskUser": True, "askTimeoutMs": 60_000},
        )
        srv = create_agent_server(
            data_dir=d2, profiles=[p], providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([{"text": "resumed-ask-done", "stop": "stop"}]),
        )
        try:
            sess = await srv.open_session("s1")
            rec = await sess.recover()
            assert iid2 in rec["resumedInteractions"]
            assert len(sess.interactions.list_pending()) == 1
            await sess.interactions.resolve(iid2, {"answer": "YES"})
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["output"] == "resumed-ask-done"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(verify_live())


def test_sigkill_tool_approval_unexpired_approve_and_deny(tmp_path: Path):
    # 1) Approve after SIGKILL -> tool runs ONCE -> Turn completes!
    d1 = tmp_path / "approve"
    d1.mkdir()
    iid1 = _spawn_and_sigkill(d1, "approval_approve")

    async def verify_approve():
        exec_count = 0

        def risky_exec(_a, _c):
            nonlocal exec_count
            exec_count += 1
            return {"executedAfterCrash": True}

        t = define_tool(name="risky", description="Risky", parameters={"type": "object"}, approval_policy="always", execute=risky_exec)
        p = define_profile(id="main", instructions="M", models={"default": "prov/fast"}, tools=["risky"], human_interaction={"approvalTimeoutMs": 60_000})
        srv = create_agent_server(
            data_dir=d1, profiles=[p], providers=[DEFAULT_PROVIDER], registered_tools=[t],
            protocol=MockProtocol([{"text": "approved-post-crash", "stop": "stop"}]),
        )
        try:
            sess = await srv.open_session("s1")
            await sess.recover()
            assert exec_count == 0
            await sess.interactions.resolve(iid1, {"approved": True})
            await sess.when_idle(timeout_s=5.0)
            assert exec_count == 1
            assert sess.turns("main")[-1]["output"] == "approved-post-crash"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(verify_approve())

    # 2) Deny after SIGKILL -> tool runs ZERO times -> Turn completes!
    d2 = tmp_path / "deny"
    d2.mkdir()
    iid2 = _spawn_and_sigkill(d2, "approval_deny")

    async def verify_deny():
        exec_count = 0
        t = define_tool(
            name="risky", description="Risky", parameters={"type": "object"},
            approval_policy="always", execute=lambda _a, _c: (exec_count := exec_count + 1),
        )
        p = define_profile(id="main", instructions="M", models={"default": "prov/fast"}, tools=["risky"], human_interaction={"approvalTimeoutMs": 60_000})
        srv = create_agent_server(
            data_dir=d2, profiles=[p], providers=[DEFAULT_PROVIDER], registered_tools=[t],
            protocol=MockProtocol([{"text": "denied-post-crash", "stop": "stop"}]),
        )
        try:
            sess = await srv.open_session("s1")
            await sess.recover()
            await sess.interactions.resolve(iid2, {"approved": False, "reason": "nope"})
            await sess.when_idle(timeout_s=5.0)
            assert exec_count == 0
            assert sess.turns("main")[-1]["output"] == "denied-post-crash"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(verify_deny())


def test_sigkill_p0_a_queued_followup_directive_survives_crash_and_drains(tmp_path: Path):
    _spawn_and_sigkill(tmp_path, "queued_followup")

    async def verify():
        t = define_tool(name="hang_tool", description="Hang", parameters={"type": "object"}, execute=lambda _a, _c: "ok")
        p = define_profile(id="main", instructions="M", models={"default": "prov/fast"}, tools=["hang_tool"])
        proto = MockProtocol([{"text": "turn-2-after-sigkill", "stop": "stop"}])
        srv = create_agent_server(
            data_dir=tmp_path, profiles=[p], providers=[DEFAULT_PROVIDER], registered_tools=[t], protocol=proto
        )
        try:
            sess = await srv.open_session("s1")
            await sess.recover()
            await sess.when_idle(timeout_s=5.0)
            # The queued followUp directive MUST have been drained & executed as Turn 2!
            turns = sess.turns("main")
            assert len(turns) == 2
            assert turns[0]["status"] == "failed" and turns[0]["code"] == "interrupted-by-crash"
            assert turns[1]["status"] == "completed" and turns[1]["output"] == "turn-2-after-sigkill"
            assert any(m["role"] == "user" and m["content"] == "turn 2 survived crash" for m in sess.messages("main"))
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(verify())
