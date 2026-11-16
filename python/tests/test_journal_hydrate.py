"""Hydrate cold-open against the dense oracle (T6 slices 3–4)."""

import asyncio
import json
import random
import shutil
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server, define_loop_channel,
                           define_tool)
from solaris_agent.storage import journal_index
from solaris_agent.storage.journal import Journal
from solaris_agent.util import time as time_util

from .fakes import PRINCIPAL, PROVIDER, FakeProtocol, make_server

START = "2026-01-01T10:00:00+00:00"
HOUR_MS = 3_600_000
BIG = "z" * 9000
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"], "additionalProperties": False}


class FakeTimer:
    def __init__(self, at, callback):
        self.at = at
        self.callback = callback
        self.cancelled = False

    def cancel(self):
        self.cancelled = True


class FakeClock:
    def __init__(self):
        self.current = datetime.fromisoformat(START)
        self.armed = []

    def now(self):
        return self.current

    def call_later(self, seconds, callback):
        timer = FakeTimer(self.current + timedelta(seconds=seconds), callback)
        self.armed.append(timer)
        return timer

    def at(self, instant):
        self.current = datetime.fromisoformat(instant)

    def fire_due(self):
        due = [timer for timer in self.armed
               if not timer.cancelled and timer.at <= self.current]
        self.armed = [timer for timer in self.armed if timer not in due]
        for timer in due:
            timer.callback()
        return len(due)


class IdleProtocol:
    def stream(self, _request):
        raise AssertionError("capture must not dispatch")


class RoundProtocol:
    """Two investigations per round; direct and done answers exceed 8192 bytes."""

    def __init__(self):
        self.calls = 0
        self._big = 0

    def stream(self, request):
        self.calls += 1
        messages = (request.get("payload") or {}).get("messages") or []
        instruction = next((message.get("content") for message in reversed(messages)
                            if message.get("role") == "user"), None)
        assistants = sum(message.get("role") == "assistant" for message in messages)
        call = self.calls
        if instruction == "seed":
            self._big += 1
            event = {"type": "result", "text": f"{BIG}-{self._big}", "stop": "stop"}
        elif instruction == "work":
            event = {"type": "result", "text": f"small-{call}", "stop": "tools",
                     "toolCalls": [{"id": f"end-{call}", "name": "end",
                                    "arguments": '{"answer":"done"}'}]}
        elif assistants == 0:
            event = {"type": "result", "text": "", "stop": "tools",
                     "toolCalls": [{"id": f"work-{call}", "name": "work",
                                    "arguments": '{"value":"v"}'}]}
        else:
            self._big += 1
            event = {"type": "result", "text": f"{BIG}-{self._big}", "stop": "tools",
                     "toolCalls": [{"id": f"end-{call}", "name": "end",
                                    "arguments": '{"answer":"done"}'}]}

        async def generate():
            yield event

        return generate()


def _channel():
    async def advance(_progress, ctx):
        await ctx.request("direct", "direct", "seed")
        done, work = await asyncio.gather(
            ctx.investigate("done", "probe", "done"),
            ctx.investigate("work", "probe", "work"))
        ctx.finish({"done": done, "work": work})

    return define_loop_channel(
        name="tick", version="1", interval_ms=HOUR_MS,
        execute={"configurations": {
            "direct": {"model": "prov/text", "instructions": "Direct."},
            "probe": {"model": "prov/text", "instructions": "Probe.",
                      "tools": ["work"], "end": END_SCHEMA},
        }},
        initial=lambda _content: {}, advance=advance)


def _tool():
    return define_tool(
        name="work", description="Work.",
        parameters={"type": "object",
                    "properties": {"value": {"type": "string"}},
                    "required": ["value"]},
        execute=lambda context: context["arguments"])


def _corrupt(error) -> bool:
    return isinstance(error, ServiceError) and error.code == "corrupt-session"


def _dump(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      default=lambda item: list(item) if isinstance(item, tuple) else item)


def _lines(path: Path) -> list:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def _essential_artifacts(path: Path) -> set:
    rows = _lines(path)
    latest = next((row for row in reversed(rows)
                   if any(change["id"] == "workflow" for change in row["changes"])), None)
    cited = set()
    if latest is not None:
        for change in latest["changes"]:
            requests = change["value"].get("requests") if change["id"] == "workflow" else None
            if isinstance(requests, dict):
                for entry in requests.values():
                    if isinstance(entry, dict) and entry.get("responseRef"):
                        cited.add("request:" + entry["responseRef"])
    refs = set()
    for row in rows:
        for change in row["changes"]:
            body = change["value"].get("resultBody") if isinstance(change["value"], dict) else None
            if change["id"] in cited and isinstance(body, dict) and body.get("artifactRef"):
                refs.add(body["artifactRef"] + ".json")
    return refs


def _manifest(path: Path) -> dict:
    return json.loads((Path(journal_index.index_directory_for(path)) / "manifest.json").read_text(encoding="utf-8"))


class _Harness:
    def __init__(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-journal-hydrate-")
        self.data_dir = Path(self.temp.name)
        self.session_id = str(uuid4())
        self.journal_path = self.data_dir / "tick" / (self.session_id + ".jsonl")
        self.clock = FakeClock()
        self.auth_calls = 0
        self.server = None
        self._previous = time_util.clock()
        self._created = False
        time_util.use_clock(self.clock)

    async def aclose(self):
        await self.close_server()
        time_util.use_clock(self._previous)
        self.temp.cleanup()

    async def close_server(self):
        server, self.server = self.server, None
        if server is not None:
            await server.close()

    def build(self, protocol):
        def authorize(_access):
            self.auth_calls += 1
            return True

        return create_agent_server(
            data_dir=self.data_dir, channels=[_channel()], providers=[PROVIDER],
            registered_tools=[_tool()], protocol=protocol, authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret")

    def open_live(self, protocol):
        if self.server is not None:
            raise AssertionError("one volume owner at a time")
        self.server = self.build(protocol)
        if not self._created:
            self._created = True
            return self.server.create_session(
                channel="tick", session_id=self.session_id, principal=PRINCIPAL)
        return self.server.open_session(
            channel="tick", session_id=self.session_id, principal=PRINCIPAL)


def _capture(session, harness) -> str:
    journal = session._journal
    snapshot = journal.snapshot()
    first = next((key[len("request:"):] for key in journal.records if key.startswith("request:")), None)

    def classified(read):
        try:
            return read()
        except ServiceError as error:
            return {"error": f"{error.code}/{error.status}"}

    return _dump({
        "snapshot": snapshot,
        "records": list(journal.records.items()),
        "workflowVersions": journal.versions("workflow"),
        "firstRequestVersions": [] if first is None else journal.versions("request:" + first),
        "firstRequestBirth": None if first is None else journal.first_commit_seq("request:" + first),
        "listInputs": session.list_inputs(limit=50),
        "view": session.view(),
        "safePoints": classified(lambda: session.safe_points()),
        "messages": classified(lambda: session.messages(limit=50)),
        "coveredMiss": session.find_input("does-not-exist-at-all"),
        "authCalls": harness.auth_calls,
    })


def _artifact_bytes(callback):
    """Bytes read from `<stem>.artifacts` while `callback` runs."""
    total = {"bytes": 0}
    original = Path.read_bytes

    def counted(self, *args, **kwargs):
        data = original(self, *args, **kwargs)
        if self.parent.name.endswith(".artifacts"):
            total["bytes"] += len(data)
        return data

    Path.read_bytes = counted
    try:
        return callback(), total["bytes"]
    finally:
        Path.read_bytes = original


def _accepts(path: Path) -> bool:
    observed = journal_index.observe_source(path)
    verdict = journal_index.classify_source(
        path, observed["stat"], verify_index=True, stat_signals=True)
    return verdict["kind"] == "accept"


async def _capture_both(harness: _Harness):
    accepts = _accepts(harness.journal_path)
    session = harness.open_live(IdleProtocol())
    installed = session._journal.fast is not None
    if installed != accepts:
        raise AssertionError("hydrate installs exactly when classification accepts")
    harness.auth_calls = 0
    hydrate = _capture(session, harness)
    await harness.close_server()
    shutil.rmtree(journal_index.index_directory_for(harness.journal_path), ignore_errors=True)
    session = harness.open_live(IdleProtocol())
    if session._journal.fast is not None:
        raise AssertionError("without a manifest the replay stays dense")
    harness.auth_calls = 0
    dense = _capture(session, harness)
    await harness.close_server()
    return hydrate, dense


async def _complete(harness: _Harness, rounds: int):
    session = harness.open_live(RoundProtocol())
    submission = await session.submit(request_id="round-0", content="go")
    await submission.wait()
    await session.when_idle()
    for index in range(2, rounds + 1):
        instant = datetime.fromisoformat(START) + timedelta(milliseconds=(index - 1) * HOUR_MS)
        harness.clock.at(instant.isoformat())
        harness.clock.fire_due()
        await asyncio.sleep(0)
        await session.when_idle()
    return session


async def _rejects_corrupt(test, harness: _Harness, drop_index: bool):
    if drop_index:
        shutil.rmtree(journal_index.index_directory_for(harness.journal_path), ignore_errors=True)
    try:
        harness.open_live(IdleProtocol())
    except ServiceError as error:
        await harness.close_server()
        test.assertTrue(_corrupt(error), error)
        return
    await harness.close_server()
    test.fail("expected the open to reject with corrupt-session")


class JournalHydrateTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.harnesses = []

    async def asyncTearDown(self):
        # Later harnesses saved the previous harness's clock. Restore from
        # the newest so the process clock is the original one afterwards.
        for harness in reversed(self.harnesses):
            await harness.aclose()

    def harness(self) -> _Harness:
        harness = _Harness()
        self.harnesses.append(harness)
        return harness

    async def test_hydrate_tail_matches_dense_reads(self):
        harness = self.harness()
        await _complete(harness, 3)
        before = harness.journal_path.read_bytes()
        await harness.close_server()
        self.assertTrue((Path(journal_index.index_directory_for(harness.journal_path)) / "manifest.json").is_file())
        self.assertEqual(harness.journal_path.read_bytes(), before)
        hydrate, dense = await _capture_both(harness)
        self.assertEqual(hydrate, dense)
        session = harness.open_live(IdleProtocol())
        self.assertIsNotNone(session._journal.fast)
        self.assertEqual(
            journal_index.state_digest_of_records(session._journal.snapshot()),
            journal_index.state_digest_of_records(dict(session._journal.records.items())))

    async def test_random_restart_sequence_matches_dense(self):
        harness = self.harness()
        await _complete(harness, 3)
        await harness.close_server()
        rng = random.Random(20261116)
        for iteration in range(12):
            roll = rng.random()
            if roll < 0.4:
                live = harness.open_live(IdleProtocol())
                live._journal.append([{"id": f"note:rand-{iteration}", "value": {"n": iteration}}])
                await harness.close_server()
            elif roll < 0.6:
                data = bytearray(harness.journal_path.read_bytes())
                if data and data[-1] == 0x0A:
                    harness.journal_path.write_bytes(data[:-1])
            elif roll < 0.8:
                live = harness.open_live(IdleProtocol())
                self.assertGreater(live._journal.seq, 0)
                await harness.close_server()
            else:
                shutil.rmtree(journal_index.index_directory_for(harness.journal_path), ignore_errors=True)
            hydrate, dense = await _capture_both(harness)
            self.assertEqual(hydrate, dense, f"iteration {iteration}")

    async def test_covered_miss_is_not_corruption(self):
        harness = self.harness()
        await _complete(harness, 2)
        await harness.close_server()
        cold = harness.open_live(IdleProtocol())
        self.assertIsNotNone(cold._journal.fast)
        self.assertIsNone(cold.find_input("no-such-input"))
        self.assertNotIn("input:no-such-input", cold._journal.records)
        self.assertIsNone(cold._journal.first_commit_seq("input:no-such-input"))
        admitted = next(key for key in cold._journal.records if key.startswith("input:"))
        self.assertIsNotNone(cold.find_input(admitted[len("input:"):]))

    async def test_torn_tail_is_kept_before_manifest_judgment(self):
        harness = self.harness()
        await _complete(harness, 2)
        await harness.close_server()
        descriptor = None
        for row in _lines(harness.journal_path):
            for change in row["changes"]:
                if change["id"].startswith("request:") and isinstance(change["value"], dict):
                    if "resultBody" in change["value"]:
                        descriptor = change["value"]["resultBody"]
        self.assertIsNotNone(descriptor)
        artifact = (harness.journal_path.parent / (harness.session_id + ".artifacts")
                    / (descriptor["artifactRef"] + ".json"))
        self.assertTrue(artifact.is_file())

        def write_torn():
            current = _lines(harness.journal_path)
            physical = {"version": 1, "seq": len(current) + 1, "changes": [{
                "id": "request:tail-cite",
                "value": {"requestRef": "tail-cite", "result": {"stop": "stop"},
                          "resultBody": descriptor}}]}
            payload = json.dumps(physical, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            with harness.journal_path.open("ab") as handle:
                handle.write(payload)

        write_torn()
        kept = harness.open_live(IdleProtocol())
        self.assertIsNotNone(kept._journal.fast)
        self.assertIn("request:tail-cite", kept._journal.records)
        await harness.close_server()
        write_torn()
        artifact.unlink()
        await _rejects_corrupt(self, harness, False)

    async def test_corruption_matrix_matches_dense_class(self):
        shifted = self.harness()
        await _complete(shifted, 2)
        await shifted.close_server()
        data = bytearray(shifted.journal_path.read_bytes())
        text = data.decode("utf-8")
        marker = text.find('"input:round-0"')
        self.assertGreaterEqual(marker, 0)
        start = text.rfind("\n", 0, marker) + 1
        end = text.find("\n", marker)
        line = text[start:end]
        if '"seq":2' in line:
            replacement = line.replace('"seq":2', '"seq":9', 1)
        else:
            replacement = line.replace('"seq":1', '"seq":8', 1)
        self.assertNotEqual(replacement, line)
        shifted.journal_path.write_bytes(
            text[:start].encode("utf-8") + replacement.encode("utf-8") + text[end:].encode("utf-8"))
        await _rejects_corrupt(self, shifted, False)
        await _rejects_corrupt(self, shifted, True)

        utf8 = self.harness()
        await _complete(utf8, 2)
        await utf8.close_server()
        raw = bytearray(utf8.journal_path.read_bytes())
        marker = raw.find(b'"input:round-0"')
        raw[raw.rfind(b"\n", 0, marker) + 1 + 10] = 0xFF
        utf8.journal_path.write_bytes(raw)
        await _rejects_corrupt(self, utf8, False)
        await _rejects_corrupt(self, utf8, True)

        body = self.harness()
        await _complete(body, 2)
        await body.close_server()
        artifact_dir = body.journal_path.parent / (body.session_id + ".artifacts")
        essential = _essential_artifacts(body.journal_path)
        closed = [path for path in artifact_dir.glob("*.json") if path.name not in essential]
        self.assertTrue(closed)
        target = closed[0]
        blob = target.read_text(encoding="utf-8")
        target.write_text("x" + blob[1:], encoding="utf-8")
        cold = body.open_live(IdleProtocol())
        self.assertIsNotNone(cold._journal.fast)
        with self.assertRaises(ServiceError) as raised:
            cold._journal.snapshot()
        self.assertEqual(raised.exception.code, "corrupt-session")
        try:
            await body.close_server()
        except ServiceError as error:
            self.assertTrue(_corrupt(error))
        await _rejects_corrupt(self, body, True)

        intact = self.harness()
        await _complete(intact, 2)
        await intact.close_server()
        baseline_h, baseline_d = await _capture_both(intact)
        self.assertEqual(baseline_h, baseline_d)
        generation = next((Path(journal_index.index_directory_for(intact.journal_path)) / "g").iterdir())
        original = generation.read_bytes()
        generation.write_bytes(original[:-4])
        truncated_h, truncated_d = await _capture_both(intact)
        self.assertEqual(truncated_h, truncated_d)
        generation = next((Path(journal_index.index_directory_for(intact.journal_path)) / "g").iterdir())
        flipped = bytearray(generation.read_bytes())
        flipped[10] ^= 0xFF
        generation.write_bytes(flipped)
        flipped_h, flipped_d = await _capture_both(intact)
        self.assertEqual(flipped_h, flipped_d)

        mutations = [
            lambda manifest: manifest.__setitem__("indexVersion", 99),
            lambda manifest: manifest["session"].__setitem__("channel", "elsewhere"),
            lambda manifest: manifest["frontier"].__setitem__("lineDigest", "f" * 64),
            lambda manifest: manifest["frontier"].__setitem__("offset", 3),
            lambda manifest: manifest["index"].__setitem__("generation", "a" * 64),
            lambda manifest: manifest["verification"].__setitem__("stateDigest", "e" * 64),
            lambda manifest: manifest["verification"].__setitem__("family", "someone-else"),
        ]
        for mutate in mutations:
            tampered = self.harness()
            await _complete(tampered, 2)
            await tampered.close_server()
            manifest_path = Path(journal_index.index_directory_for(tampered.journal_path)) / "manifest.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            mutate(manifest)
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            hydrate, dense = await _capture_both(tampered)
            self.assertEqual(hydrate, dense)

    async def test_forced_publication_realigns_state_digest(self):
        harness = self.harness()
        await _complete(harness, 2)
        await harness.close_server()
        cold = harness.open_live(IdleProtocol())
        self.assertIsNotNone(cold._journal.fast)
        frontier = _manifest(harness.journal_path)["frontier"]["seq"]
        cold._journal.append([{"id": "note:after-frontier", "value": {"ok": True}}])
        self.assertEqual(cold._journal.seq, frontier + 1)
        cold._journal.request_forced_publication()
        cold._journal.append([{"id": "note:force", "value": {"ok": True}}])
        self.assertEqual(_manifest(harness.journal_path)["frontier"]["seq"], cold._journal.seq)
        steady = journal_index.state_digest_of_records(cold._journal.snapshot())
        self.assertEqual(steady, journal_index.state_digest_of_records(dict(cold._journal.records.items())))
        await harness.close_server()
        reopened = harness.open_live(IdleProtocol())
        self.assertIsNotNone(reopened._journal.fast)
        self.assertEqual(
            journal_index.state_digest_of_records(reopened._journal.snapshot()),
            journal_index.state_digest_of_records(dict(reopened._journal.records.items())))

    async def test_residency_skips_closed_bodies(self):
        rounds = 4
        harness = self.harness()
        await _complete(harness, rounds)
        await harness.close_server()
        artifact_dir = harness.journal_path.parent / (harness.session_id + ".artifacts")
        bodies = list(artifact_dir.glob("*.json"))
        self.assertEqual(len(bodies), rounds * 2)
        essential = _essential_artifacts(harness.journal_path)
        self.assertEqual(len(essential), 1)
        for path in bodies:
            if path.name not in essential:
                path.unlink()
        cold = harness.open_live(IdleProtocol())
        self.assertIsNotNone(cold._journal.fast)
        self.assertEqual(len(cold._journal.fast["lines"]), 0)
        with self.assertRaises(ServiceError) as raised:
            cold._journal.snapshot()
        self.assertEqual(raised.exception.code, "corrupt-session")
        try:
            await harness.close_server()
        except ServiceError as error:
            self.assertTrue(_corrupt(error))
        await _rejects_corrupt(self, harness, True)

    async def test_generation_child_open_skips_closed_bodies(self):
        """A generation log that contains a child does not read closed bodies on open.

        The child key used to force a full snapshot while building the
        conversation index. Hydrate and dense public reads stay identical,
        and the open itself reads no closed-body artifact bytes.
        """
        temp = tempfile.TemporaryDirectory(prefix="solaris-journal-hydrate-child-")
        self.addCleanup(temp.cleanup)
        data_dir = Path(temp.name)
        session_id = str(uuid4())
        path = data_dir / "gen" / (session_id + ".jsonl")
        counter = type("Auth", (), {"auth_calls": 0})()

        def authorize(_access):
            counter.auth_calls += 1
            return True

        server = make_server(data_dir, FakeProtocol(text=BIG), authorize=authorize)
        session = server.create_session(channel="gen", session_id=session_id, principal=PRINCIPAL)
        self.assertEqual((await (await session.submit(request_id="r1", content="hello")).wait())["status"],
                         "completed")
        await server.close()
        journal = Journal(path)
        journal.append([{
            "id": "conversation:child:t1:probe",
            "value": {
                "key": "conversation:child:t1:probe",
                "status": "completed",
                "conversationId": "c-child",
                "turnId": "t1",
                "generation": 1,
                "requestId": "r1",
                "messageCount": 0,
                "parent": {"conversationKey": "conversation", "turnId": "t1",
                           "conversationId": "main"},
                "target": "probe",
                "birthTools": [],
            },
        }])
        journal.close()
        artifact_dir = path.parent / (session_id + ".artifacts")
        bodies = list(artifact_dir.glob("*.json"))
        self.assertGreaterEqual(len(bodies), 1)
        self.assertTrue((Path(journal_index.index_directory_for(path)) / "manifest.json").is_file())

        def open_cold():
            opened = make_server(data_dir, IdleProtocol(), authorize=authorize)
            return opened, opened.open_session(channel="gen", session_id=session_id, principal=PRINCIPAL)

        (server, cold), read = _artifact_bytes(open_cold)
        self.assertEqual(read, 0)
        self.assertIsNotNone(cold._journal.fast)
        self.assertEqual(len(cold._journal.fast["lines"]), 0)
        self.assertEqual(cold._children, {})
        self.assertIn("conversation:child:t1:probe", cold._journal.records)
        counter.auth_calls = 0
        hydrate = _capture(cold, counter)
        await server.close()

        shutil.rmtree(journal_index.index_directory_for(path))
        server, dense_session = open_cold()
        self.assertIsNone(dense_session._journal.fast)
        self.assertEqual(dense_session._children, {})
        counter.auth_calls = 0
        dense = _capture(dense_session, counter)
        self.assertEqual(hydrate, dense)
        await server.close()

        for body in bodies:
            body.unlink()
        (server, again), read = _artifact_bytes(open_cold)
        self.assertEqual(read, 0)
        self.assertIsNotNone(again._journal.fast)
        self.assertEqual(len(again._journal.fast["lines"]), 0)
        with self.assertRaises(ServiceError) as raised:
            again._journal.snapshot()
        self.assertEqual(raised.exception.code, "corrupt-session")
        try:
            await server.close()
        except ServiceError as error:
            self.assertTrue(_corrupt(error))

    async def test_missing_essential_body_fails_hydrate_open(self):
        harness = self.harness()
        await _complete(harness, 1)
        await harness.close_server()
        artifact_dir = harness.journal_path.parent / (harness.session_id + ".artifacts")
        for path in artifact_dir.glob("*.json"):
            path.unlink()
        await _rejects_corrupt(self, harness, False)

    async def test_interactive_reopen_stays_dense(self):
        from solaris_agent import define_interactive_channel

        temp = tempfile.TemporaryDirectory(prefix="solaris-journal-hydrate-interactive-")
        self.addCleanup(temp.cleanup)
        data_dir = Path(temp.name)
        session_id = "7f9b1c72-0d1a-4c66-9a34-0f6b0d24e001"
        journal_path = data_dir / "talk" / (session_id + ".jsonl")

        class Protocol:
            def stream(self, _request):
                async def generate():
                    yield {"type": "result", "text": "ans", "stop": "stop"}
                return generate()

        channel = define_interactive_channel(
            name="talk", version="1", model="prov/text", instructions="Talk.")
        server = create_agent_server(
            data_dir=data_dir, channels=[channel], providers=[PROVIDER],
            protocol=Protocol(), authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret")
        session = server.create_session(channel="talk", session_id=session_id, principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="hello")
        await submission.wait()
        await server.close()
        self.assertTrue((Path(journal_index.index_directory_for(journal_path)) / "manifest.json").is_file())
        server = create_agent_server(
            data_dir=data_dir, channels=[channel], providers=[PROVIDER],
            protocol=IdleProtocol(), authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret")
        reopened = server.open_session(channel="talk", session_id=session_id, principal=PRINCIPAL)
        self.assertIsNone(reopened._journal.fast)
        page = reopened.list_inputs(limit=10)
        self.assertEqual(len(page["items"]), 1)
        self.assertEqual(page["items"][0]["status"], "completed")
        await server.close()

    async def test_one_load_observes_the_index_once(self):
        path_dir = tempfile.TemporaryDirectory(prefix="solaris-journal-observe-")
        self.addCleanup(path_dir.cleanup)
        path = Path(path_dir.name) / "tick" / "s.jsonl"
        journal = Journal(path)
        journal.append([{"id": "session", "value": {"kind": "loop", "channel": "tick", "sessionId": "s"}}])
        journal.append([{"id": "input:a", "value": {"requestId": "a"}}])
        journal.close()
        seen = {"count": 0}
        original = Journal._observe_index

        def counted(self, data):
            seen["count"] += 1
            return original(self, data)

        Journal._observe_index = counted
        try:
            seen["count"] = 0
            cold = Journal(path)
            self.assertEqual(seen["count"], 1)
            cold.close()
            raw = bytearray(path.read_bytes())
            path.write_bytes(raw[:-1])
            seen["count"] = 0
            repaired = Journal(path)
            self.assertEqual(seen["count"], 1)
            self.assertEqual(repaired.seq, 2)
            repaired.close()
            seen["count"] = 0
            again = Journal(path)
            self.assertEqual(seen["count"], 1)
            again.close()
        finally:
            Journal._observe_index = original

    def test_deleted_session_drops_the_index(self):
        path_dir = tempfile.TemporaryDirectory(prefix="solaris-journal-delete-")
        self.addCleanup(path_dir.cleanup)
        path = Path(path_dir.name) / "tick" / "s.jsonl"
        journal = Journal(path)
        journal.append([{"id": "session", "value": {"kind": "loop", "channel": "tick", "sessionId": "s"}}])
        journal.append([{"id": "deleted", "value": {"sessionId": "s", "channel": "tick"}}])
        journal.close()
        self.assertFalse(Path(journal_index.index_directory_for(path)).exists())

    def test_faulted_writer_does_not_publish(self):
        path_dir = tempfile.TemporaryDirectory(prefix="solaris-journal-fault-")
        self.addCleanup(path_dir.cleanup)
        path = Path(path_dir.name) / "tick" / "s.jsonl"
        journal = Journal(path)
        journal.append([{"id": "a", "value": 1}])
        before = path.read_bytes()

        def fail(_text):
            raise OSError("disk full")

        journal.request_forced_publication()
        journal._handle.write = fail
        with self.assertRaises(ServiceError) as raised:
            journal.append([{"id": "b", "value": 2}])
        self.assertEqual(raised.exception.code, "storage-failed")
        self.assertFalse(Path(journal_index.index_directory_for(path)).exists())
        journal.close()
        self.assertFalse(Path(journal_index.index_directory_for(path)).exists())
        self.assertEqual(path.read_bytes(), before)
