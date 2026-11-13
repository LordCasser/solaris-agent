"""Loop nextBirth: the next admission cuts the interval, terminal state does not."""

import asyncio
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server, define_loop_channel,
                           define_workflow_channel)
from solaris_agent.session.inputs import (
    _birth_seqs, _input_births, _next_admitted_birth)
from solaris_agent.storage.journal import Journal

from .fakes import FakeProtocol, PRINCIPAL, PROVIDER

END = {"type": "object", "properties": {"answer": {"type": "string"}},
       "required": ["answer"]}
HOUR_MS = 3_600_000


class CountingDict(dict):
    """Counts full iterations so a birth-index walk cannot hide in a helper."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.walks = 0
        self.keys_seen = 0

    def __iter__(self):
        self.walks += 1
        self.keys_seen += len(self)
        return super().__iter__()


class BirthIndexTests(unittest.TestCase):
    def test_same_batch_births_do_not_bound_each_other_and_history_is_bounded(self):
        with tempfile.TemporaryDirectory() as temp:
            journal = Journal(Path(temp) / "session.jsonl")
            try:
                journal.append([
                    {"id": "input:a", "value": {"requestId": "a"}},
                    {"id": "input:b", "value": {"requestId": "b"}},
                    {"id": "note:1", "value": {"n": 1}},
                ])
                shared = journal.seq
                journal.append([
                    {"id": "note:2", "value": {"n": 2}},
                    {"id": "input:c", "value": {"requestId": "c"}},
                ])
                later = journal.first_commit_seq("input:c")
                physical = CountingDict(journal.snapshot())
                notes = sum(1 for key in journal.snapshot() if key.startswith("note:"))
                self.assertGreater(notes, 0)
                self.assertEqual(journal.first_commit_seq("input:a"), shared)
                self.assertEqual(journal.first_commit_seq("input:b"), shared)
                self.assertEqual(
                    _next_admitted_birth(journal, physical, journal.seq, shared),
                    later)
                self.assertEqual(physical.walks, 1)
                self.assertEqual(physical.keys_seen, len(physical))
                self.assertGreater(len(physical), 3)
                self.assertIsNone(_next_admitted_birth(
                    journal, physical, shared, shared))
                self.assertEqual(physical.walks, 2)
                again = _birth_seqs(journal, physical, journal.seq)
                self.assertEqual(again, (shared, later))
                self.assertEqual(physical.walks, 2)
            finally:
                journal.close()

    def test_the_first_walk_scans_every_physical_key_and_copies_no_sibling(self):
        with tempfile.TemporaryDirectory() as temp:
            journal = Journal(Path(temp) / "session.jsonl")
            try:
                body = "x" * 64
                for index in range(6):
                    journal.append([
                        {"id": f"input:n{index}", "value": {"index": index, "body": body}},
                        {"id": f"note:{index}", "value": {"body": body}},
                    ])
                physical = CountingDict(journal.snapshot())
                journal.trace_reads()
                seqs = _birth_seqs(journal, physical, journal.seq)
                trace = journal.take_traced_reads()
                _birth_seqs(journal, physical, journal.seq)
                hot = journal.take_traced_reads()
                journal.stop_trace()
                self.assertEqual(seqs, tuple(range(1, 7)))
                self.assertEqual(physical.walks, 1)
                self.assertEqual(physical.keys_seen, len(physical))
                self.assertEqual(
                    sorted(trace["births"]),
                    [f"input:n{index}" for index in range(6)])
                self.assertEqual(trace["versions"], [])
                self.assertEqual(trace["clones"], 0)
                self.assertEqual(trace["slots"], 6)
                self.assertEqual(hot["births"], [])
                self.assertEqual(hot["versions"], [])
                self.assertEqual(physical.walks, 1)
            finally:
                journal.close()

    def test_a_live_journal_keeps_only_the_two_newest_birth_bounds(self):
        with tempfile.TemporaryDirectory() as temp:
            journal = Journal(Path(temp) / "session.jsonl")
            try:
                for index in range(4):
                    journal.append([
                        {"id": f"input:n{index}", "value": {"index": index}},
                        {"id": f"note:{index}", "value": {"n": index}},
                    ])
                physical = CountingDict(journal.snapshot())
                journal.trace_reads()
                read = {}
                for upper in range(1, 21):
                    read[upper] = _birth_seqs(journal, physical, upper)
                cached = _input_births[journal]
                self.assertLessEqual(
                    len(cached), 2, f"retained {len(cached)} birth bounds")
                self.assertEqual(set(cached), {19, 20})

                journal.take_traced_reads()
                seen = physical.keys_seen
                walks = physical.walks
                hit = _birth_seqs(journal, physical, 20)
                self.assertEqual(hit, read[20])
                self.assertEqual(physical.keys_seen, seen)
                self.assertEqual(physical.walks, walks)
                self.assertEqual(journal.take_traced_reads()["births"], [])

                # The cursor from the previous poll stays hot across one new bound.
                seen = physical.keys_seen
                previous = _birth_seqs(journal, physical, 19)
                self.assertEqual(previous, read[19])
                self.assertEqual(physical.keys_seen, seen)
                _birth_seqs(journal, physical, 21)
                seen = physical.keys_seen
                self.assertEqual(_birth_seqs(journal, physical, 19), read[19])
                self.assertEqual(physical.keys_seen, seen)

                before = physical.keys_seen
                evicted = _birth_seqs(journal, physical, 1)
                self.assertGreater(physical.keys_seen, before)
                self.assertEqual(evicted, read[1])
                self.assertEqual(evicted, (1,))
                self.assertEqual(read[20], (1, 2, 3, 4))

                _input_births.pop(journal, None)
                recomputed = _birth_seqs(journal, physical, 20)
                self.assertEqual(len(hit), len(recomputed))
                for left, right in zip(hit, recomputed):
                    self.assertEqual(left, right)
                self.assertEqual(hit, recomputed)
            finally:
                journal.close()


class NextBirthTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-next-birth-")
        self.servers = []
        self.release = asyncio.Event()
        self.started = asyncio.Event()

    async def asyncTearDown(self):
        self.release.set()
        for server in self.servers:
            await server.close()
        self._temp.cleanup()

    def _server(self, channel, data_dir=None):
        server = create_agent_server(
            data_dir=data_dir or self._temp.name, channels=[channel],
            providers=[PROVIDER], authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=FakeProtocol(), registered_tools=[])
        self.servers.append(server)
        return server

    def _loop_channel(self):
        async def advance(_state, _ctx):
            self.started.set()
            await self.release.wait()

        return define_loop_channel(
            name="tick", version="birth-v1", interval_ms=HOUR_MS,
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": "Probe.", "end": END}}},
            initial=lambda content: {"question": content}, advance=advance)

    async def _parked(self):
        channel = self._loop_channel()
        session = self._server(channel).create_session(
            channel="tick", session_id=str(uuid4()), principal=PRINCIPAL)
        await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(self.started.wait(), 2)
        self._admit_progress(session, 1, "round-1")
        return session

    def _checkpoint(self, session, round_number, progress):
        _seq, born = session._journal.versions("workflow")[0]
        value = {**born, "round": round_number, "progress": progress}
        if "saved" in value:
            value["saved"] = dict(value["saved"])
        return value

    def _admitted(self, session, request_id, round_number, status="accepted"):
        _seq, born = session._journal.versions("input:r1")[0]
        value = dict(born)
        value["requestId"] = request_id
        value["status"] = status
        value["source"] = "schedule"
        value["round"] = round_number
        return value

    def _admit(self, session, request_id, round_number, progress, status="accepted"):
        session._journal.append([
            {"id": "input:" + request_id,
             "value": self._admitted(session, request_id, round_number, status)},
            {"id": "workflow",
             "value": self._checkpoint(session, round_number, progress)},
        ])

    def _admit_progress(self, session, round_number, progress):
        session._journal.append([{
            "id": "workflow",
            "value": self._checkpoint(session, round_number, progress),
        }])

    def _details(self, session, request_id):
        view = session.find_input(request_id)
        self.assertIsNotNone(view)
        return {"status": view["status"], "progress": view["progress"].get("details")}

    async def test_an_unfinished_round_is_cut_at_the_next_admission(self):
        session = await self._parked()
        self._admit(session, "c2", 2, "round-2")
        self._admit_progress(session, 2, "round-2-fixed")
        self._admit(session, "c3", 3, "round-3", status="cancelled")
        self.assertEqual(self._details(session, "r1"),
                         {"status": "working", "progress": "round-1"})
        self.assertEqual(self._details(session, "c2"),
                         {"status": "blocked", "progress": "round-2-fixed"})
        self.assertEqual(self._details(session, "c3"),
                         {"status": "cancelled", "progress": "round-3"})

        first = session.list_inputs(limit=1)
        self.assertEqual(
            [first["items"][0]["requestId"], first["items"][0]["progress"]["details"]],
            ["r1", "round-1"])
        saved = first["nextCursor"]
        self.assertIsNotNone(saved)
        self._admit(session, "c4", 4, "round-4")
        reread = session.list_inputs(cursor=saved)
        self.assertEqual(
            [item["requestId"] for item in reread["items"]], ["c2", "c3"])
        self.assertEqual(
            [item["progress"]["details"] for item in reread["items"]],
            ["round-2-fixed", "round-3"])

        session._journal.trace_reads()
        self.assertEqual(session.find_input("r1")["progress"]["details"], "round-1")
        built = session._journal.take_traced_reads()
        self.assertEqual(session.find_input("c4")["progress"]["details"], "round-4")
        sibling = session._journal.take_traced_reads()
        self.assertEqual(session.find_input("r1")["progress"]["details"], "round-1")
        hot = session._journal.take_traced_reads()
        page = session.list_inputs(limit=1)
        session._journal.take_traced_reads()
        continued = session.list_inputs(cursor=page["nextCursor"])
        continuation = session._journal.take_traced_reads()
        session._journal.stop_trace()
        self.assertEqual(
            sorted(built["births"]),
            ["input:c2", "input:c3", "input:c4", "input:r1"])
        self.assertEqual(
            [item for item in built["versions"] if item.startswith("input:")],
            ["input:r1"])
        self.assertEqual(sibling["births"], [])
        self.assertEqual(
            [item for item in sibling["versions"] if item.startswith("input:")],
            ["input:c4"])
        self.assertEqual(hot["births"], [])
        self.assertEqual(continuation["births"], [])
        self.assertEqual(
            [item for item in continuation["versions"] if item.startswith("input:")],
            ["input:" + item["requestId"] for item in continued["items"]])

        cold_dir = Path(self._temp.name) / "cold"
        cold_path = cold_dir / "tick" / session._journal.path.name
        cold_path.parent.mkdir(parents=True)
        cold_path.write_bytes(session._journal.path.read_bytes())
        cold = self._server(self._loop_channel(), cold_dir).create_session(
            channel="tick", session_id=session.session_id, principal=PRINCIPAL)
        self.assertEqual(cold.find_input("r1")["progress"]["details"], "round-1")
        self.assertEqual(cold.find_input("c2")["progress"]["details"], "round-2-fixed")
        self.assertEqual(cold.find_input("c3")["progress"]["details"], "round-3")
        self.assertEqual(cold.find_input("c3")["status"], "cancelled")

    async def test_inputs_admitted_in_one_batch_do_not_bound_each_other(self):
        session = await self._parked()
        session._journal.append([
            {"id": "input:c2", "value": self._admitted(session, "c2", 2)},
            {"id": "input:c3",
             "value": self._admitted(session, "c3", 3, status="cancelled")},
            {"id": "workflow",
             "value": self._checkpoint(session, 2, "same-batch")},
        ])
        self._admit_progress(session, 2, "same-round-later")
        self.assertEqual(session.find_input("r1")["progress"]["details"], "round-1")
        self.assertEqual(
            session.find_input("c2")["progress"]["details"], "same-round-later")
        self.assertEqual(session.find_input("c3")["progress"]["details"], "same-batch")
        self._admit(session, "c4", 4, "correction")
        self.assertEqual(
            session.find_input("c2")["progress"]["details"], "same-round-later")
        self.assertEqual(session.find_input("c3")["progress"]["details"], "same-batch")
        self.assertEqual(session.find_input("c4")["progress"]["details"], "correction")
        self.assertEqual(session.find_input("r1")["progress"]["details"], "round-1")

    async def test_a_round_change_inside_one_open_interval_is_corrupt(self):
        session = await self._parked()
        self._admit_progress(session, 2, "other-round")
        with self.assertRaises(ServiceError) as raised:
            session.find_input("r1")
        self.assertEqual(
            (raised.exception.code, raised.exception.status),
            ("corrupt-session", 503))
        self.assertIsNone(session.find_input("missing"))

    async def test_a_workflow_projection_does_not_ask_for_input_births(self):
        def advance(_state, ctx):
            ctx.finish({"answer": "done"})

        channel = define_workflow_channel(
            name="flow", version="birth-v1",
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": "Probe.", "end": END}}},
            initial=lambda content: {"question": content}, advance=advance)
        session = self._server(channel).create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual((await submission.wait())["status"], "completed")
        await session.when_idle()
        session._journal.trace_reads()
        view = session.find_input("r1")
        trace = session._journal.take_traced_reads()
        session._journal.stop_trace()
        self.assertEqual(view["output"], {"answer": "done"})
        self.assertEqual(trace["births"], [])


if __name__ == "__main__":
    unittest.main()
