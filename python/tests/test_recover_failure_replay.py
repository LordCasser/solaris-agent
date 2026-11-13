"""Cold recovery replays the model failure its own dispatch had already judged.

A send registers its attempt before dispatching and replaces it under the same
journal id with `failed` plus the code (and the one diagnostic) the cause was
allowed to keep. A process that dies between that write and the input terminal
therefore leaves a verdict on record, not a lost outcome: `recover()` reports
that verdict instead of rewriting the input as `result-unknown`, keeps the
diagnostic on the same record, and reaches no provider a second time.

Every case freezes the on-disk journal while the dispatch is still open — the
`.artifacts` bodies too, since a large content address lives beside the log —
and then opens a second server over a byte copy of it, which is exactly what a
killed process leaves behind. The cold server's protocol records any dispatch,
so "the retry never happened" is an assertion and not a description. Stop
decisions and an already reached deadline keep their priority over the replay:
both close with their own code and no diagnostic.

A delegated child owns its own conversation terminal, which carries the `code`
alone (`delegation/child.py` states that boundary): the failed attempt keeps the
allowed block under `attempt:<requestRef>:<n>.error.details`, and the replay
must not downgrade the child's verdict to `result-unknown` on the way out.
"""

import asyncio
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel
from solaris_agent.core.conversation.delegation import child as delegation_child

from .fakes import (PRINCIPAL, PROVIDER, make_interactive_server, make_server)
from .test_delegation import (Lane, RouterProtocol, create_call,
                              observe_child, text_result)
from .test_failure_diagnostics import UPSTREAM, FailingProtocol, model_error

PARENT_MARKER = "Chat briefly."
PROBE_MARKER = "Probe deeply."
PARENT_ANSWER = "done"
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
DELEGATION = {"maxGeneration": 2, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": PROBE_MARKER,
                                    "end": END_SCHEMA}}}
# 前沿不追;一个已到期的原期限用真实时钟等到即可。
DEADLINE_MS = 500


def _die(*_args, **_kwargs):
    """Die where the terminal write would have happened."""
    asyncio.current_task().cancel()
    raise asyncio.CancelledError


class UnusedProtocol:
    """A cold server's protocol: any dispatch means recovery resent the request."""

    def __init__(self):
        self.calls = 0

    def stream(self, _request):
        self.calls += 1
        return self._fail()

    async def _fail(self):
        raise AssertionError("recovery dispatched the failed request again")
        yield None  # unreachable: an async stream still needs one yield


class FailingLane(Lane):
    """One conversation's lane whose dispatch raises the prepared model failure."""

    def __init__(self, error, gate=None):
        super().__init__([])
        self.error = error
        self.gate = gate

    def stream(self, request):
        self.streams += 1
        return self._fail()

    async def _fail(self):
        if self.gate is not None:
            await self.gate.wait()
        raise self.error
        yield None  # unreachable: an async stream still needs one yield


def observe_running(records) -> bool:
    """Whether the parent committed an observe call and is still waiting on it."""
    return any(key.startswith("call:")
               and value.get("name") == "conversation_observe"
               and value.get("status") == "running"
               for key, value in records.items())


def failed_attempt(records) -> dict:
    """The one attempt this log settled as failed."""
    [attempt] = [value for key, value in records.items()
                 if key.startswith("attempt:") and value.get("status") == "failed"]
    return attempt


class RecoverFailureReplayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-replay-")
        self.data_dir = Path(self._temp.name)
        self._servers = []
        self._copies = []

    async def asyncTearDown(self):
        for server in self._servers:
            await server.close()
        for directory in self._copies:
            shutil.rmtree(directory, ignore_errors=True)
        self._temp.cleanup()

    # --- fixtures -----------------------------------------------------------

    def _keep(self, server):
        self._servers.append(server)
        return server

    def _generation(self, data_dir, protocol, *, limits=None, session_id=None):
        server = self._keep(make_server(data_dir, protocol, limits=limits))
        return (server,
                server.create_session(channel="gen",
                                      session_id=session_id or str(uuid4()),
                                      principal=PRINCIPAL))

    def _interactive(self, data_dir, protocol, *, session_id=None):
        server = self._keep(make_interactive_server(data_dir, protocol))
        return (server,
                server.create_session(channel="chat",
                                      session_id=session_id or str(uuid4()),
                                      principal=PRINCIPAL))

    def _delegating(self, data_dir, protocol, *, session_id=None):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION)
        server = self._keep(create_agent_server(
            data_dir=data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol))
        return (server,
                server.create_session(channel="chat",
                                      session_id=session_id or str(uuid4()),
                                      principal=PRINCIPAL))

    def _copy(self, session, channel) -> Path:
        """Freeze this session's log and its artifacts into a volume of its own."""
        directory = Path(tempfile.mkdtemp(prefix="solaris-replay-cold-"))
        self._copies.append(directory)
        source = self.data_dir / channel / (session.session_id + ".jsonl")
        target = directory / channel / source.name
        target.parent.mkdir(parents=True)
        target.write_bytes(source.read_bytes())
        artifacts = source.with_name(source.stem + ".artifacts")
        if artifacts.is_dir():
            shutil.copytree(artifacts, target.with_name(target.stem + ".artifacts"))
        return directory

    def _commit_stop(self, directory, channel, session_id) -> None:
        """Commit one stop decision into the frozen copy.

        Neither the stop batch nor a terminal can be caught half-written, so a
        log that holds the decision without the outcome is seeded here: the
        host saved the decision first and the process died before the terminal.
        The record is the shape `interactive.stage_cancel`/`workflow.stage_cancel`
        write — status, the input it names and the instant it was requested.
        """
        path = directory / channel / (session_id + ".jsonl")
        last = json.loads(path.read_text(encoding="utf-8").splitlines()[-1])
        decision = {"status": "cancelled", "requestId": "r1",
                    "requestedAt": "2026-01-01T00:00:03Z"}
        line = {"version": 1, "seq": last["seq"] + 1,
                "changes": [{"id": "stop", "value": decision}]}
        with path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(line, ensure_ascii=False) + "\n")

    @staticmethod
    async def _until(records, predicate, timeout=3.0):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate(records):
                return
            await asyncio.sleep(0.01)
        raise AssertionError("the journal never reached the expected fact")

    async def _replay(self, session) -> dict:
        """Crash, then read back the position a killed process would leave."""
        submission = await session.submit(request_id="r1", content="hello")
        await submission._join()
        records = dict(session._journal.records)
        attempt = failed_attempt(records)
        self.assertEqual(attempt["error"],
                         {"code": "model-error", "details": UPSTREAM})
        self.assertEqual(records["input:r1"]["status"], "accepted")
        return records

    # --- ① generation -------------------------------------------------------

    async def test_generation_replays_the_failure_its_attempt_judged(self):
        protocol = FailingProtocol(model_error("model-error", UPSTREAM))
        server, session = self._generation(self.data_dir, protocol)
        with mock.patch.object(session, "_fail_input", _die):
            records = await self._replay(session)
        [attempt_key] = [key for key in records if key.startswith("attempt:")]
        self.assertEqual(protocol.calls, 1)
        copy = self._copy(session, "gen")
        await server.close()

        _cold_server, cold = self._generation(copy, UnusedProtocol(),
                                              session_id=session.session_id)
        submission = await cold.submit(request_id="r1", content="ignored on replay")
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "model-error",
                          "details": UPSTREAM, "retryable": False})
        terminal = cold._journal.records["input:r1"]
        self.assertEqual((terminal["status"], terminal["code"]),
                         ("failed", "model-error"))
        # 终态与 attempt 的诊断是同一份:恢复没有重新推导,也没有丢掉它。
        self.assertEqual(terminal["details"],
                         cold._journal.records[attempt_key]["error"]["details"])
        # 零新增 attempt、零第二次调用:判定的失败不是待重发的请求。
        self.assertEqual(sorted(key for key in cold._journal.records
                                if key.startswith("attempt:")), [attempt_key])
        self.assertEqual(cold.protocol.calls, 0)
        self.assertEqual(cold.view()["status"], "failed")

    # --- ② interactive turn -------------------------------------------------

    async def test_an_interactive_turn_replays_the_failure_it_judged(self):
        protocol = FailingProtocol(model_error("model-error", UPSTREAM))
        server, session = self._interactive(self.data_dir, protocol)
        with mock.patch.object(session, "_fail_input", _die):
            records = await self._replay(session)
        turn_id = records["input:r1"]["turnId"]
        self.assertEqual(records["turn:" + turn_id]["status"], "running")
        copy = self._copy(session, "chat")
        await server.close()

        _cold_server, cold = self._interactive(copy, UnusedProtocol(),
                                               session_id=session.session_id)
        submission = await cold.submit(request_id="r1", content="ignored on replay")
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "model-error",
                          "details": UPSTREAM, "retryable": False})
        turn = cold._journal.records["turn:" + turn_id]
        self.assertEqual((turn["status"], turn["code"]), ("failed", "model-error"))
        self.assertEqual(turn["details"],
                         failed_attempt(records)["error"]["details"])
        self.assertEqual(cold.protocol.calls, 0)

    # --- ③ delegated child --------------------------------------------------

    async def test_a_child_terminal_keeps_the_code_its_own_round_judged(self):
        gate = asyncio.Event()
        parent = Lane([create_call("a"), observe_child(), text_result(PARENT_ANSWER)])
        child = FailingLane(model_error("model-error", UPSTREAM), gate)
        server, session = self._delegating(
            self.data_dir, RouterProtocol({PARENT_MARKER: parent,
                                           PROBE_MARKER: child}))
        with mock.patch.object(delegation_child, "close", _die):
            await session.submit(request_id="r1", content="go")
            await self._until(session._journal.records, observe_running)
            # 父 turn 已停在 observe 等待上,child 这一轮才被判定失败并崩溃。
            gate.set()
            await self._until(session._journal.records,
                              lambda log: any(
                                  key.startswith("attempt:")
                                  and value.get("status") == "failed"
                                  for key, value in log.items()))
            await asyncio.sleep(0.01)
        records = dict(session._journal.records)
        self.assertEqual(failed_attempt(records)["error"],
                         {"code": "model-error", "details": UPSTREAM})
        self.assertEqual([value["status"] for key, value in records.items()
                          if key.startswith("conversation:child:")], ["working"])
        copy = self._copy(session, "chat")
        await server.close()

        cold_parent = Lane([text_result(PARENT_ANSWER)])
        cold_child = Lane([])
        _cold_server, cold = self._delegating(
            copy, RouterProtocol({PARENT_MARKER: cold_parent,
                                  PROBE_MARKER: cold_child}),
            session_id=session.session_id)
        submission = await cold.submit(request_id="r1", content="ignored on replay")
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3),
                         {"status": "completed", "output": PARENT_ANSWER})
        [conversation] = [value for key, value in cold._journal.records.items()
                          if key.startswith("conversation:child:")]
        # child 终态保留判定的 code,不降级成 result-unknown;诊断留在
        # attempt 记录上(child 终态没有诊断字段)。
        self.assertEqual((conversation["status"], conversation["code"]),
                         ("failed", "model-error"))
        self.assertNotIn("details", conversation)
        self.assertEqual(failed_attempt(cold._journal.records)["error"],
                         {"code": "model-error", "details": UPSTREAM})
        self.assertEqual(cold_child.streams, 0)
        self.assertEqual(cold_parent.streams, 1)

    # --- ④ saved stop decision ---------------------------------------------

    async def test_a_saved_stop_decision_still_wins_over_the_judged_failure(self):
        protocol = FailingProtocol(model_error("model-error", UPSTREAM))
        server, session = self._generation(self.data_dir, protocol)
        with mock.patch.object(session, "_fail_input", _die):
            await self._replay(session)
        copy = self._copy(session, "gen")
        self._commit_stop(copy, "gen", session.session_id)
        await server.close()

        _cold_server, cold = self._generation(copy, UnusedProtocol(),
                                              session_id=session.session_id)
        submission = await cold.submit(request_id="r1", content="ignored on replay")
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "cancelled"})
        terminal = cold._journal.records["input:r1"]
        self.assertEqual(terminal["status"], "cancelled")
        self.assertNotIn("code", terminal)
        self.assertNotIn("details", terminal)
        self.assertEqual(cold.protocol.calls, 0)

    # --- ⑤ already reached deadline ----------------------------------------

    async def test_an_already_reached_deadline_still_wins_over_the_replay(self):
        protocol = FailingProtocol(model_error("model-error", UPSTREAM))
        server, session = self._generation(self.data_dir, protocol,
                                           limits={"timeoutMs": DEADLINE_MS})
        with mock.patch.object(session, "_fail_input", _die):
            records = await self._replay(session)
        deadline_at = records["input:r1"]["deadlineAt"]
        copy = self._copy(session, "gen")
        await server.close()
        # 崩溃后进程不再运行:期限在这段时间里到达。
        await asyncio.sleep(DEADLINE_MS / 1000 + 0.1)

        _cold_server, cold = self._generation(copy, UnusedProtocol(),
                                              limits={"timeoutMs": DEADLINE_MS},
                                              session_id=session.session_id)
        submission = await cold.submit(request_id="r1", content="ignored on replay")
        self.assertTrue(cold.recover())
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "deadline"})
        terminal = cold._journal.records["input:r1"]
        self.assertEqual((terminal["status"], terminal["code"]),
                         ("failed", "deadline"))
        self.assertEqual(terminal["deadlineAt"], deadline_at)
        self.assertNotIn("details", terminal)
        self.assertEqual(cold.protocol.calls, 0)


if __name__ == "__main__":
    unittest.main()
