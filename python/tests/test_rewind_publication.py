"""Rewind commits publish into the same generation (T6 slice 5)."""

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError, create_agent_server, define_interactive_channel
from solaris_agent.records import timeline
from solaris_agent.storage import journal_index
from solaris_agent.storage.journal import Journal

from .fakes import PRINCIPAL, PROVIDER
from .rewind_publication_child import (CHANNEL, OPERATION_ID, WIDE_PROVIDER,
                                       rewind_server)

BIG = "Z" * 9000


class CutProtocol:
    def __init__(self):
        self.calls = 0

    def stream(self, _request):
        self.calls += 1
        text = "small-cut" if self.calls == 1 else f"{BIG}-{self.calls}"

        async def generate():
            yield {"type": "result", "text": text, "stop": "stop"}

        return generate()


class IdleProtocol:
    def stream(self, _request):
        raise AssertionError("cold open must not stream")


def _lines(path: Path) -> list:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def _manifest(path: Path) -> dict:
    return json.loads((Path(journal_index.index_directory_for(path)) / "manifest.json").read_text(encoding="utf-8"))


def _rows(path: Path) -> list:
    manifest = _manifest(path)
    blob = (Path(journal_index.index_directory_for(path)) / "g" / (manifest["index"]["generation"] + ".idx")).read_bytes()
    return journal_index.parse_generation(blob), blob


def _capture(session) -> str:
    records = session._journal.records
    keys = sorted(key for key in records if key.startswith("branch:") or key.startswith("rewind:") or key == "current")
    return json.dumps({
        "records": [[key, records.get(key)] for key in keys],
        "safePoints": session.safe_points(limit=50),
        "listInputs": session.list_inputs(limit=50),
    }, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _assert_generation(test, path, session, operation_id, branch_id):
    manifest = _manifest(path)
    rows, _blob = _rows(path)
    rewind_seq = next(row["seq"] for row in _lines(path)
                      if any(change["id"] == f"rewind:{operation_id}" for change in row["changes"]))
    test.assertGreaterEqual(manifest["frontier"]["seq"], rewind_seq)
    row = next(candidate for candidate in rows if candidate["seq"] == rewind_seq)
    for identifier in (f"rewind:{operation_id}", f"branch:{branch_id}", "current"):
        test.assertIsInstance(row["ids"].get(identifier), str)
    test.assertEqual(sum(identifier.startswith("branch:") for identifier in row["ids"]), 2)
    test.assertFalse(any(
        candidate["seq"] <= manifest["frontier"]["seq"]
        and any(identifier.startswith("node:") for identifier in candidate["ids"])
        and candidate["seq"] == rewind_seq
        for candidate in rows))
    test.assertEqual(journal_index.fold_rows_latest(rows, manifest["frontier"]["seq"]),
                     manifest["verification"]["stateDigest"])
    test.assertEqual(journal_index.state_digest_of_records(session._journal.records),
                     manifest["verification"]["stateDigest"])
    test.assertIsNone(session._journal.fast)
    test.assertEqual(session._journal.records.get("current")["branchId"], branch_id)


class RewindPublicationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-rewind-publication-")
        self.data_dir = Path(self.temp.name)
        self.session_id = str(uuid4())
        self.path = self.data_dir / CHANNEL / (self.session_id + ".jsonl")
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    def open_new(self, protocol=None):
        if self.server is not None:
            raise AssertionError("close the volume before opening another server")
        self.server = rewind_server(self.data_dir, protocol or IdleProtocol())
        return self.server.open_session(
            channel=CHANNEL, session_id=self.session_id, principal=PRINCIPAL)

    async def completed(self):
        self.server = rewind_server(self.data_dir, CutProtocol())
        session = self.server.create_session(
            channel=CHANNEL, session_id=self.session_id, principal=PRINCIPAL)
        submission = await session.submit(request_id="A", content="body")
        self.assertEqual(await submission.wait(), {"status": "completed", "output": "done"})
        await session.when_idle()
        return session

    def checkpoint_rewind(self, session, operation_id):
        page = session.safe_points()
        self.assertIsNotNone(page["branch"])
        point = next(item for item in page["items"] if item["kind"] == "workflow-checkpoint")
        receipt = session.rewind(
            operation_id=operation_id, point_id=point["pointId"], expected_head=page["branch"])
        return page, point, receipt

    async def test_rewind_batch_is_in_generation_and_cold_open_matches_dense(self):
        live = await self.completed()
        before = len(_lines(self.path))
        _page, _point, receipt = self.checkpoint_rewind(live, "cut")
        committed = _lines(self.path)
        self.assertEqual(len(committed), before + 1)
        self.assertEqual(
            [change["id"].split(":")[0] for change in committed[-1]["changes"]],
            ["branch", "branch", "current", "rewind"])
        self.assertEqual(_manifest(self.path)["frontier"]["seq"], live._journal.seq)
        branch = live._journal.records.get("branch:" + receipt["branch"]["branchId"])
        node = live._journal.records.get("node:" + branch["head"])
        self.assertGreater(branch["createdSeq"], node["seq"])
        await self.server.close()
        self.server = None
        cold = self.open_new()
        _assert_generation(self, self.path, cold, "cut", receipt["branch"]["branchId"])
        published = _capture(cold)
        await self.server.close()
        self.server = None
        shutil.rmtree(journal_index.index_directory_for(self.path))
        dense = self.open_new()
        self.assertIsNone(dense._journal.fast)
        self.assertEqual(_capture(dense), published)

    async def test_empty_branch_does_not_own_shared_head_points(self):
        live = await self.completed()
        current = timeline.checked_timeline(live._journal.records)["current"]
        live._journal.append([{"id": "point:shared-head", "value": {
            "pointId": "shared-head", "nodeId": current["head"], "kind": "workflow-checkpoint"}}])
        expected = live.safe_points()["branch"]
        receipt = live.rewind(
            operation_id="share", point_id="shared-head", expected_head=expected)
        self.assertEqual(receipt["branch"]["head"], current["head"])
        stored = live._journal.records.get("branch:" + receipt["branch"]["branchId"])
        head = live._journal.records.get("node:" + current["head"])
        self.assertEqual(stored["head"], current["head"])
        self.assertGreater(stored["createdSeq"], head["seq"])
        self.assertNotIn("frozen", stored)
        frozen = live._journal.records.get("branch:" + expected["branchId"])
        self.assertTrue(frozen.get("frozen"))
        self.assertEqual(frozen["head"], current["head"])
        for item in live.safe_points()["items"]:
            self.assertNotEqual(item["branchId"], receipt["branch"]["branchId"])
        await self.server.close()
        self.server = None
        cold = self.open_new()
        _assert_generation(self, self.path, cold, "share", receipt["branch"]["branchId"])
        published = _capture(cold)
        await self.server.close()
        self.server = None
        shutil.rmtree(journal_index.index_directory_for(self.path))
        dense = self.open_new()
        self.assertEqual(_capture(dense), published)

    async def test_replay_does_not_publish_and_conflicts_write_nothing(self):
        live = await self.completed()
        expected = live.safe_points()["branch"]
        point = next(item for item in live.safe_points()["items"] if item["kind"] == "workflow-checkpoint")
        call = {"operation_id": "op1", "point_id": point["pointId"], "expected_head": expected}
        first = live.rewind(**call)
        self.assertTrue(first["created"])
        await self.server.close()
        self.server = None
        cold = self.open_new()
        cold._journal.append([{"id": "note:unpublished", "value": {"n": 1}}])
        frontier = _manifest(self.path)["frontier"]["seq"]
        size = self.path.stat().st_size
        replayed = cold.rewind(**call)
        self.assertFalse(replayed["created"])
        self.assertEqual(
            [replayed["branch"], replayed["from"], replayed["commitSeq"], replayed["pointId"]],
            [first["branch"], first["from"], first["commitSeq"], first["pointId"]])
        self.assertEqual(self.path.stat().st_size, size)
        self.assertEqual(_manifest(self.path)["frontier"]["seq"], frontier)
        with self.assertRaises(ServiceError) as conflict:
            cold.rewind(operation_id="op1", point_id="missing-point", expected_head=expected)
        self.assertEqual((conflict.exception.code, conflict.exception.status), ("rewind-id-conflict", 409))
        with self.assertRaises(ServiceError) as stale:
            cold.rewind(operation_id="op2", point_id=point["pointId"], expected_head=expected)
        self.assertEqual((stale.exception.code, stale.exception.status), ("stale-branch", 409))
        self.assertEqual(self.path.stat().st_size, size)
        cold._journal.append([{"id": "input:busy", "value": {"requestId": "busy", "status": "accepted"}}])
        after = self.path.stat().st_size
        with self.assertRaises(ServiceError) as busy:
            cold.rewind(operation_id="op3", point_id=point["pointId"],
                        expected_head=cold.safe_points()["branch"])
        self.assertEqual((busy.exception.code, busy.exception.status), ("rewind-busy", 409))
        self.assertEqual(self.path.stat().st_size, after)

    async def test_publication_failure_keeps_the_rewind_commit(self):
        await self.completed()
        await self.server.close()
        self.server = None
        cold = self.open_new()
        before = (Path(journal_index.index_directory_for(self.path)) / "manifest.json").read_bytes()
        rows = len(_lines(self.path))

        def fail(_self, _publication):
            raise OSError("index write failed")

        original = Journal._write_generation_artifact
        Journal._write_generation_artifact = fail
        try:
            _page, _point, receipt = self.checkpoint_rewind(cold, "kept")
            self.assertTrue(receipt["created"])
            self.assertEqual(len(_lines(self.path)), rows + 1)
            self.assertEqual(
                (Path(journal_index.index_directory_for(self.path)) / "manifest.json").read_bytes(),
                before)
            self.assertIn("rewind:" + receipt["operationId"], cold._journal.records)
        finally:
            Journal._write_generation_artifact = original

    async def test_generation_does_not_store_discarded_body(self):
        live = await self.completed()
        _page, _point, receipt = self.checkpoint_rewind(live, "cut")
        await self.server.close()
        self.server = None
        bodies = []
        for row in _lines(self.path):
            for change in row["changes"]:
                value = change["value"]
                body = value.get("resultBody") if isinstance(value, dict) else None
                if isinstance(body, dict) and body.get("artifactRef") and body.get("bytes", 0) > 8192:
                    bodies.append((row["seq"], body["artifactRef"] + ".json"))
        self.assertEqual(len(bodies), 1)
        seq, name = bodies[0]
        self.assertLess(seq, receipt["commitSeq"])
        _rows_parsed, blob = _rows(self.path)
        self.assertNotIn(b"Z" * 64, blob)
        cold = self.open_new()
        _assert_generation(self, self.path, cold, "cut", receipt["branch"]["branchId"])
        self.assertNotIn(name[:64], json.dumps(cold.list_inputs(limit=50)))
        await self.server.close()
        self.server = None
        artifact = self.path.parent / (self.session_id + ".artifacts") / name
        artifact.unlink()
        self.server = rewind_server(self.data_dir)
        with self.assertRaises(ServiceError) as raised:
            self.server.open_session(channel=CHANNEL, session_id=self.session_id, principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "corrupt-session")
        self.assertGreaterEqual(_manifest(self.path)["frontier"]["seq"], receipt["commitSeq"])

    async def test_interactive_rewind_publishes_and_reopens_dense(self):
        temp = tempfile.TemporaryDirectory(prefix="solaris-rewind-publication-interactive-")
        self.addCleanup(temp.cleanup)
        data_dir = Path(temp.name)
        session_id = str(uuid4())
        path = data_dir / "talk" / (session_id + ".jsonl")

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
        self.assertEqual((await submission.wait())["status"], "completed")
        await session.when_idle()
        page = session.safe_points()
        point = page["items"][-1]
        receipt = session.rewind(
            operation_id="op", point_id=point["pointId"], expected_head=page["branch"])
        self.assertTrue(receipt["created"])
        self.assertEqual(_manifest(path)["frontier"]["seq"], session._journal.seq)
        rows, _blob = _rows(path)
        row = next(candidate for candidate in rows if candidate["seq"] == receipt["commitSeq"])
        self.assertIn("rewind:" + receipt["operationId"], row["ids"])
        await server.close()
        server = create_agent_server(
            data_dir=data_dir, channels=[channel], providers=[PROVIDER],
            protocol=IdleProtocol(), authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret")
        cold = server.open_session(channel="talk", session_id=session_id, principal=PRINCIPAL)
        self.assertIsNone(cold._journal.fast)
        stored = cold._journal.records.get("rewind:op")
        replayed = cold.rewind(
            operation_id="op", point_id=stored["pointId"], expected_head=stored["expectedHead"])
        self.assertFalse(replayed["created"])
        await server.close()

    def _crash(self, crash_point: str):
        child = Path(__file__).with_name("rewind_publication_child.py")
        env = os.environ.copy()
        env["SOLARIS_REWIND_PUBLICATION_CHILD"] = "1"
        env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
        proc = subprocess.Popen(
            [sys.executable, str(child), str(self.data_dir), self.session_id, crash_point],
            env=env)
        self.addCleanup(proc.kill)
        try:
            code = proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
            self.fail("rewind publication child never crashed")
        self.assertEqual(code, -signal.SIGKILL)

    async def test_kill_before_rename_replays_receipt_from_the_tail(self):
        await self.completed()
        await self.server.close()
        self.server = None
        old = (Path(journal_index.index_directory_for(self.path)) / "manifest.json").read_bytes()
        base = len(_lines(self.path))
        self._crash("journal-fsynced")
        self.assertEqual(
            (Path(journal_index.index_directory_for(self.path)) / "manifest.json").read_bytes(), old)
        self.assertEqual(len(_lines(self.path)), base + 1)
        verdict = journal_index.classify_source(
            self.path, journal_index.observe_source(self.path)["stat"],
            verify_index=True, stat_signals=True)
        self.assertEqual(verdict["kind"], "accept")
        self.assertTrue(verdict["tailCandidate"])
        cold = self.open_new()
        self.assertIsNone(cold._journal.fast)
        size = self.path.stat().st_size
        point = next(item for item in cold.safe_points()["items"] if item["kind"] == "workflow-checkpoint")
        expected = []
        for row in _lines(self.path):
            for change in row["changes"]:
                if change["id"] == f"rewind:{OPERATION_ID}":
                    expected.append(change["value"])
        self.assertEqual(len(expected), 1)
        replayed = cold.rewind(
            operation_id=OPERATION_ID, point_id=point["pointId"],
            expected_head=expected[0]["expectedHead"])
        self.assertFalse(replayed["created"])
        self.assertEqual(self.path.stat().st_size, size)
        self.assertEqual(sum(
            any(change["id"] == f"rewind:{OPERATION_ID}" for change in row["changes"])
            for row in _lines(self.path)), 1)

    async def test_kill_after_rename_keeps_the_frontier(self):
        await self.completed()
        await self.server.close()
        self.server = None
        old = (Path(journal_index.index_directory_for(self.path)) / "manifest.json").read_bytes()
        self._crash("manifest-renamed")
        current = (Path(journal_index.index_directory_for(self.path)) / "manifest.json").read_bytes()
        self.assertNotEqual(current, old)
        self.assertEqual(_manifest(self.path)["frontier"]["seq"], len(_lines(self.path)))
        cold = self.open_new()
        _assert_generation(
            self, self.path, cold, OPERATION_ID, cold._journal.records.get("current")["branchId"])
        size = self.path.stat().st_size
        stored = cold._journal.records.get(f"rewind:{OPERATION_ID}")
        replayed = cold.rewind(
            operation_id=OPERATION_ID, point_id=stored["pointId"],
            expected_head=stored["expectedHead"])
        self.assertFalse(replayed["created"])
        self.assertEqual(self.path.stat().st_size, size)
        self.assertEqual(sum(
            any(change["id"] == f"rewind:{OPERATION_ID}" for change in row["changes"])
            for row in _lines(self.path)), 1)
