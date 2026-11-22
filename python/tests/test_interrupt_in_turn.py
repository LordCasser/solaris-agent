"""Real journal boundaries of an interrupted interactive answer."""

import asyncio
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from solaris_agent import ServiceError, define_interactive_channel, define_tool
from solaris_agent.session import admission

from .fakes import FakeProtocol, PRINCIPAL, make_interactive_server


class HeldAnswer:
    def __init__(self, replies=()):
        self.started = asyncio.Event()
        self.cancelled = asyncio.Event()
        self.release = asyncio.Event()
        self.requests = []
        self.replies = iter(replies)

    async def stream(self, request):
        self.requests.append(request)
        if len(self.requests) == 1:
            yield {"type": "usage", "usage": {"input": 10}, "finalFields": ["input"]}
            yield {"type": "delta", "kind": "text", "text": "obsolete preview"}
            self.started.set()
            try:
                await self.release.wait()
            except asyncio.CancelledError:
                self.cancelled.set()
                await self.release.wait()
            yield {"type": "result", "text": "obsolete answer", "stop": "tools",
                   "usage": {"output": 2}, "toolCalls": [{"id": "late", "name": "echo", "arguments": "{}"}]}
        else:
            yield next(self.replies, {"type": "result", "text": "fresh", "stop": "stop"})


class InterruptTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.protocol = HeldAnswer()
        self.addCleanup(self.protocol.release.set)
        self.servers = []
        self.runs = []
        self.allow = True
        self.model_grant = True
        self.tool = define_tool(name="echo", description="Echo.", parameters={"type": "object"},
                                execute=lambda ctx: self.runs.append(ctx) or "ok")

    async def asyncTearDown(self):
        self.protocol.release.set()
        for server in self.servers:
            await asyncio.wait_for(server.close(), 5)

    def server(self, path, protocol, *, limits=None, configuration=None):
        channel = define_interactive_channel(name="chat", version="1", model="prov/text",
                                             instructions="Chat.", tools=["echo"], limits=limits,
                                             configuration=configuration)
        def authorize(access):
            if access["action"] == "execute":
                return self.model_grant if access.get("model") else self.allow
            return True
        server = make_interactive_server(path, protocol, channels=[channel], registered=[self.tool],
                                         authorize=authorize)
        self.servers.append(server)
        return server

    async def start(self, *, selection=None, **options):
        self.session = self.server(self.root / "gold", self.protocol, **options).create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        if selection is not None:
            self.session.configure(selection, branch_id=self.session.configuration()["branchId"])
        self.owner = await self.session.submit(request_id="owner", content="question", submitter=PRINCIPAL)
        await asyncio.wait_for(self.protocol.started.wait(), 2)
        self.turn = self.session._inputs["owner"]["turnId"]

    async def fix(self, request_id="fix", **options):
        return await self.session.submit(request_id=request_id, content=request_id, mode="interrupt",
                                         turn_id=self.turn, **options)

    async def test_effect_claim_order_and_late_tool_isolation(self):
        await self.start(limits={"maxQueuedInputs": 2})
        await self.session.submit(request_id="s1", content="s1", mode="steer")
        follow = await self.session.submit(request_id="follow", content="follow")
        correction = await self.fix()
        accepted = self.session._inputs["fix"]
        ref = accepted["interrupt"]["requestRef"]
        effect = self.session._journal.seq
        birth = self.session._journal.snapshot(until_seq=effect)
        decision = birth[f"interrupt:{ref}:1"]
        self.assertEqual(accepted["status"], "pending")
        self.assertEqual(birth[f"attempt:{ref}:1"]["usage"], {"input": 10})
        self.assertEqual(self.session._messages[decision["index"]]["kind"], "interrupt")
        self.assertTrue(self.session._attempt_observations[(ref, 1)].discarded)
        self.assertIs(correction, await self.session.submit(request_id="fix", content="", mode="other"))
        with self.assertRaisesRegex(ServiceError, "no-interruptible-answer"):
            await self.fix("other")
        self.assertEqual(self.session._journal.seq, effect)
        await asyncio.wait_for(self.protocol.cancelled.wait(), 2)
        self.protocol.release.set()
        self.assertEqual(await asyncio.wait_for(correction.wait(), 2), await self.owner.wait())
        self.assertEqual(await follow.wait(), {"status": "completed", "output": "fresh"})
        old = self.session._attempt_record(ref, 1)
        self.assertEqual((old["status"], old["usage"]), ("cancelled", {"input": 10, "output": 2}))
        self.assertEqual(self.runs, [])
        continued = self.protocol.requests[1]["payload"]["messages"]
        self.assertEqual([m["content"] for m in continued if m["role"] == "user"], ["question", "s1", "fix"])
        self.assertFalse(any("obsolete" in m["content"] or "本轮回答采样已被打断。" in m["content"] for m in continued))
        refs = [v for k, v in self.session._journal.records.items() if k.startswith("request:")]
        self.assertEqual(refs[0]["submitterInputId"], "owner")
        self.assertNotIn("submitterInputId", refs[1])
        self.assertEqual(refs[0]["owner"], refs[1]["owner"])

    async def test_successive_started_answers_can_each_be_interrupted(self):
        from .test_cancel_queue_order import _DispatchGateProtocol
        protocol = _DispatchGateProtocol()
        session = self.server(self.root / "repeat", protocol).create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        root = await session.submit(request_id="q", content="q")
        turn = session._inputs["q"]["turnId"]
        fixes = []
        for n in range(2):
            await asyncio.wait_for(protocol.started[n].wait(), 2)
            fixes.append(await session.submit(request_id=f"i{n}", content=f"fix-{n}",
                                              mode="interrupt", turn_id=turn))
        protocol.release[2].set()
        for handle in [root, *fixes]:
            self.assertEqual((await asyncio.wait_for(handle.wait(), 2))["output"], "answer-3")
        self.assertEqual(len([k for k in session._journal.records if k.startswith("interrupt:")]), 2)
        self.assertEqual([m["content"] for m in protocol.requests[-1]["payload"]["messages"] if m["role"] == "user"],
                         ["q", "fix-0", "fix-1"])

    async def test_cancellation_before_claim_never_promotes_correction(self):
        await self.start()
        fix = await self.fix()
        await asyncio.wait_for(self.protocol.cancelled.wait(), 2)
        stop = asyncio.create_task(self.session.cancel(turn_id=self.turn, queue="preserve"))
        await asyncio.sleep(0)
        self.protocol.release.set()
        await asyncio.wait_for(stop, 2)
        self.assertEqual(await fix.wait(), {"status": "discarded", "code": "cancelled"})
        self.assertEqual(await self.owner.wait(), {"status": "cancelled"})
        self.assertEqual(self.session._inputs["fix"]["turnId"], self.turn)
        self.assertEqual(len(self.protocol.requests), 1)

    async def test_quota_closes_before_claim(self):
        await self.start(limits={"maxModelCalls": 2}, configuration={"limits": {"maxModelCalls": {"min": 1, "max": 2}}},
                         selection={"limits": {"maxModelCalls": 1}})
        fix = await self.fix()
        self.protocol.release.set()
        self.assertEqual(await asyncio.wait_for(fix.wait(), 2), {"status": "discarded", "code": "model-call-limit"})
        self.assertEqual((await self.owner.wait())["code"], "model-call-limit")
        self.assertEqual(len(self.protocol.requests), 1)

    async def test_effect_append_failure_leaves_stream_live(self):
        await self.start()
        with patch.object(self.session, "_append", side_effect=ServiceError("storage-failed", 503)):
            with self.assertRaisesRegex(ServiceError, "storage-failed"):
                await self.fix()
        self.assertFalse(self.protocol.cancelled.is_set())
        self.assertNotIn("fix", self.session._inputs)
        self.protocol.release.set()
        await asyncio.wait_for(self.owner.wait(), 2)
        self.assertEqual(len(self.runs), 1)

    async def test_started_answer_can_be_interrupted_inside_success_commit(self):
        await self.start()
        persist = self.session._record_attempt
        def reenter(rid, ref, attempt):
            if rid == "owner" and attempt["status"] == "succeeded" and "fix" not in self.session._inputs:
                observation = self.session._attempt_observations[(ref, 1)]
                self.assertFalse(observation.active)
                admission.submit(self.session, request_id="fix", content="correct", mode="interrupt", turn_id=self.turn)
            return persist(rid, ref, attempt)
        with patch.object(self.session, "_record_attempt", side_effect=reenter):
            self.protocol.release.set()
            self.assertEqual(await asyncio.wait_for(self.owner.wait(), 2), {"status": "completed", "output": "fresh"})
        self.assertFalse(self.runs)

    async def test_missing_effect_acknowledgement_uses_committed_decision(self):
        await self.start()
        append = self.session._append
        def lose_ack(batch, **options):
            append(batch, **options)
            raise ServiceError("storage-failed", 503)
        with patch.object(self.session, "_append", side_effect=lose_ack):
            fix = await self.fix()
        self.assertIs(fix, await self.fix())
        await asyncio.wait_for(self.protocol.cancelled.wait(), 2)
        self.protocol.release.set()
        self.assertEqual((await asyncio.wait_for(fix.wait(), 2))["output"], "fresh")
        self.assertEqual(len([k for k in self.session._journal.records if k.startswith("interrupt:")]), 1)

    async def test_finite_drain_isolates_a_still_running_transport(self):
        await self.start()
        with patch("solaris_agent.session.session.stop_wait", return_value=0.01):
            fix = await self.fix()
            outcome = await asyncio.wait_for(fix.wait(), 2)
        self.assertEqual(outcome["output"], "fresh")
        ref = self.session._inputs["fix"]["interrupt"]["requestRef"]
        self.assertEqual(self.session._attempt_record(ref, 1)["usage"], {"input": 10})
        seq = self.session._journal.seq
        self.protocol.release.set()
        await asyncio.sleep(0)
        self.assertEqual(self.session._journal.seq, seq)
        self.assertEqual(self.runs, [])

    async def test_model_execute_unknown_blocks_zero_attempt_and_resumes_same_request(self):
        await self.start()
        fix = await self.fix()
        self.model_grant = None
        self.protocol.release.set()
        self.assertEqual(await asyncio.wait_for(fix.wait(), 2), {"status": "blocked", "code": "authorization-unavailable"})
        records = self.session._journal.records
        refs = [k[8:] for k in records if k.startswith("request:")]
        self.assertEqual(len(refs), 2)
        self.assertIsNone(self.session._attempt_record(refs[-1], 1))
        self.model_grant = True
        self.assertTrue(self.session.recover())
        self.assertEqual((await asyncio.wait_for(fix.wait(), 2))["output"], "fresh")
        self.assertEqual(len([k for k in records if k.startswith("request:")]), 2)
        self.assertEqual(self.session._attempt_record(refs[-1], 1)["status"], "succeeded")

    async def test_submit_callback_can_win_same_attempt_only_once(self):
        await self.start()
        authorize = self.session.authorize
        reentered = False
        def competing(access):
            nonlocal reentered
            if access["action"] == "submit" and not reentered:
                reentered = True
                admission.submit(self.session, request_id="first", content="winner", mode="interrupt", turn_id=self.turn)
            return authorize(access)
        with patch.object(self.session, "authorize", side_effect=competing):
            with self.assertRaisesRegex(ServiceError, "no-interruptible-answer"):
                await self.fix()
        self.assertNotIn("fix", self.session._inputs)
        self.protocol.release.set()
        self.assertEqual((await asyncio.wait_for(self.owner.wait(), 2))["output"], "fresh")

    async def test_shape_and_exact_target(self):
        await self.start()
        for options, code in [({"mode": "interrupt"}, "invalid-input"),
                              ({"mode": "steer", "turn_id": self.turn}, "invalid-input"),
                              ({"mode": "interrupt", "turn_id": self.turn, "queue": "preserve"}, "invalid-input"),
                              ({"mode": "interrupt", "turn_id": self.turn, "scope": "session"}, "invalid-input"),
                              ({"mode": "interrupt", "turn_id": "missing", "branch_id": "old"}, "stale-branch"),
                              ({"mode": "interrupt", "turn_id": "missing"}, "turn-not-found"),
                              ({"mode": "interrupt", "turn_id": self.turn, "submitter": PRINCIPAL}, "unsupported-capability")]:
            with self.subTest(options=options), self.assertRaisesRegex(ServiceError, code):
                await self.session.submit(request_id="bad", content="bad", **options)
        self.assertNotIn("bad", self.session._inputs)
        self.protocol.release.set()
        await asyncio.wait_for(self.owner.wait(), 2)
        with self.assertRaisesRegex(ServiceError, "turn-finished"):
            await self.fix()

    def reopen(self, label, body, protocol):
        path = self.root / label
        source = self.session._journal.path
        target = path / "chat" / source.name
        target.parent.mkdir(parents=True)
        target.write_bytes(body)
        artifacts = source.with_suffix(".artifacts")
        if artifacts.exists():
            shutil.copytree(artifacts, target.with_suffix(".artifacts"))
        return self.server(path, protocol).open_session(channel="chat", session_id=self.session.session_id,
                                                        principal=PRINCIPAL)

    async def test_real_volume_recovery_prefixes(self):
        large = {"value": "x" * 66000}
        calls = [{"id": "first", "name": "echo", "arguments": "{}"},
                 {"id": "second", "name": "echo", "arguments": json.dumps(large)}]
        self.protocol.replies = iter([{"type": "result", "text": "", "stop": "tools", "toolCalls": calls}])
        await self.start()
        fix = await self.fix()
        self.protocol.release.set()
        await asyncio.wait_for(fix.wait(), 3)
        lines = self.session._journal.path.read_bytes().splitlines(keepends=True)
        rows = [json.loads(line)["changes"] for line in lines]
        def index(predicate):
            return next(i for i, row in enumerate(rows) if any(predicate(c["id"], c["value"]) for c in row))
        effect = index(lambda k, v: k.startswith("interrupt:"))
        claim = index(lambda k, v: k == "input:fix" and v.get("delivery") == "claimed")
        frozen = next(i for i in range(claim + 1, len(rows)) if any(c["id"].startswith("request:") for c in rows[i]))
        ref = next(c["id"][8:] for c in rows[frozen] if c["id"].startswith("request:"))
        registered = index(lambda k, v: k == f"attempt:{ref}:1" and v["status"] == "pending")
        saved = index(lambda k, v: k == f"attempt:{ref}:1" and "candidates" in v)
        declared = index(lambda k, v: k.startswith("message:") and v.get("responseRef") == ref)
        for label, cut in [("effect", effect), ("half", claim - 1), ("claim", claim), ("frozen", frozen),
                           ("registered", registered), ("saved", saved), ("declared", declared)]:
            with self.subTest(checkpoint=label):
                protocol = FakeProtocol()
                prefix = b"".join(lines[:cut + 1])
                if label == "half":
                    prefix += lines[claim][:len(lines[claim]) // 2]
                opened = self.reopen(label, prefix, protocol)
                before = opened._journal.seq
                same = await opened.submit(request_id="fix", content="other")
                self.assertEqual((opened._journal.seq, protocol.calls), (before, 0))
                late_steer = None
                if label == "claim":
                    late_steer = await opened.submit(request_id="late", content="beyond claim", mode="steer")
                if label == "registered":
                    self.allow = False
                    with self.assertRaisesRegex(ServiceError, "forbidden"):
                        opened.recover()
                    self.assertEqual(opened._journal.seq, before)
                    self.allow = True
                ran = len(self.runs)
                self.assertTrue(opened.recover())
                opened.recover()
                outcome = await asyncio.wait_for(same.wait(), 3)
                if label in ("registered", "declared"):
                    self.assertEqual(outcome["code"], "result-unknown")
                    self.assertEqual(protocol.calls, 0)
                else:
                    self.assertEqual(outcome, {"status": "completed", "output": "answer"})
                    self.assertEqual(protocol.calls, 2 if late_steer else 1)
                expected_users = ["question", "fix"]
                if late_steer is not None:
                    self.assertEqual(await late_steer.wait(), outcome)
                    expected_users.append("beyond claim")
                    self.assertNotIn("beyond claim", [m["content"] for m in protocol.requests[0]["payload"]["messages"]])
                self.assertEqual([m["content"] for m in opened._messages if m["role"] == "user"], expected_users)
                if label == "frozen":
                    self.assertEqual(opened._attempt_record(ref, 1)["status"], "succeeded")
                if label == "saved":
                    self.assertEqual([run["arguments"] for run in self.runs[ran:]], [{}, large])
                    declaration = next(m for m in opened._messages if m.get("responseRef") == ref)
                    self.assertEqual([c["id"] for c in declaration["toolCalls"]], ["first", "second"])
        corrupt = json.loads(lines[effect])
        corrupt["changes"] = [c for c in corrupt["changes"] if not c["id"].startswith("interrupt:")]
        with self.assertRaisesRegex(ServiceError, "corrupt-session"):
            self.reopen("corrupt", b"".join(lines[:effect]) + json.dumps(corrupt).encode() + b"\n", FakeProtocol())
