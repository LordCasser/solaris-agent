"""Named-turn cancellation preserves queued FIFO order and deadlines."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from .fakes import PRINCIPAL, make_interactive_server


class _DispatchGateProtocol:
    """Hold each model request until the test releases that dispatch."""

    def __init__(self):
        self.requests = []
        self.started = [asyncio.Event() for _ in range(3)]
        self.release = [asyncio.Event() for _ in range(3)]

    def stream(self, request):
        number = len(self.requests)
        self.requests.append(request)
        return self._stream(number)

    async def _stream(self, number):
        self.started[number].set()
        await self.release[number].wait()
        yield {"type": "result", "text": f"answer-{number + 1}",
               "stop": "stop"}


class CancelQueueOrderTests(unittest.IsolatedAsyncioTestCase):
    """Exercise preserve after a real turn-id cancel through the public API."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-cancel-order-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await asyncio.wait_for(self.server.close(), 5)
        finally:
            self._temp.cleanup()

    def _batches(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [json.loads(line)["changes"]
                for line in path.read_text(encoding="utf-8").splitlines()]

    async def test_whole_turn_stops_on_either_side_of_correction_claim(self):
        for combined in (False, True):
            for claimed in (False, True):
                with self.subTest(combined=combined, claimed=claimed):
                    protocol = _DispatchGateProtocol()
                    self.server = make_interactive_server(self.data_dir, protocol)
                    session = self.server.create_session(channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
                    root = await session.submit(request_id="root", content="q")
                    await asyncio.wait_for(protocol.started[0].wait(), 2)
                    turn = session._inputs["root"]["turnId"]
                    fix = await session.submit(request_id="fix", content="correction", mode="interrupt", turn_id=turn)
                    if claimed:
                        await asyncio.wait_for(protocol.started[1].wait(), 2)
                    if combined:
                        follow = await session.interrupt_and_send(request_id="follow", content="next", turn_id=turn, queue="preserve")
                        protocol.release[2 if claimed else 1].set()
                        self.assertEqual((await asyncio.wait_for(follow.wait(), 2))["status"], "completed")
                    else:
                        await session.cancel(turn_id=turn, queue="preserve")
                    self.assertEqual(await root.wait(), {"status": "cancelled"})
                    expected = {"status": "cancelled"} if claimed else {"status": "discarded", "code": "cancelled"}
                    self.assertEqual(await fix.wait(), expected)
                    self.assertEqual(session._inputs["fix"]["turnId"], turn)
                    await self.server.close()
                    self.server = None

    async def test_named_turn_cancel_preserves_queued_inputs_in_fifo_order(self):
        protocol = _DispatchGateProtocol()
        self.server = make_interactive_server(
            self.data_dir, protocol, limits={"timeoutMs": 120_000})
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)

        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started[0].wait(), 2)

        # The IDs sort opposite to admission order, so a key-sorted queue fails.
        first_queued_id = "z-r2"
        second_queued_id = "a-r3"
        second = await session.submit(request_id=first_queued_id,
                                      content="question-2")
        third = await session.submit(request_id=second_queued_id,
                                     content="question-3")
        original = {
            request_id: dict(session._journal.records["input:" + request_id])
            for request_id in (first_queued_id, second_queued_id)
        }
        for record in original.values():
            self.assertEqual(record["status"], "queued")
            self.assertIn("acceptedAt", record)
            self.assertIn("deadlineAt", record)

        turn_id = session._journal.records["input:r1"]["turnId"]
        self.assertEqual(await asyncio.wait_for(
            session.cancel(turn_id=turn_id, queue="preserve"), 3),
            {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(first.wait(), 2),
                         {"status": "cancelled"})

        batches = self._batches(session)
        stop_batches = [batch for batch in batches
                        if any(change["id"] == "stop" for change in batch)]
        self.assertEqual(len(stop_batches), 1)
        stop_batch = stop_batches[0]
        stop_ids = {change["id"] for change in stop_batch}
        self.assertEqual(
            next(change["value"] for change in stop_batch
                 if change["id"] == "stop")["queue"], "preserve")
        self.assertNotIn("input:" + first_queued_id, stop_ids)
        self.assertNotIn("input:" + second_queued_id, stop_ids)

        await asyncio.wait_for(protocol.started[1].wait(), 2)
        promoted_first = session._journal.records["input:" + first_queued_id]
        still_queued = session._journal.records["input:" + second_queued_id]
        self.assertEqual(promoted_first["status"], "accepted")
        self.assertEqual((promoted_first["acceptedAt"],
                          promoted_first["deadlineAt"]),
                         (original[first_queued_id]["acceptedAt"],
                          original[first_queued_id]["deadlineAt"]))
        self.assertTrue(promoted_first.get("turnId"))
        self.assertEqual(still_queued["status"], "queued")
        self.assertNotIn("turnId", still_queued)
        self.assertEqual((still_queued["acceptedAt"],
                          still_queued["deadlineAt"]),
                         (original[second_queued_id]["acceptedAt"],
                          original[second_queued_id]["deadlineAt"]))

        protocol.release[1].set()
        self.assertEqual(await asyncio.wait_for(second.wait(), 3),
                         {"status": "completed", "output": "answer-2"})
        await asyncio.wait_for(protocol.started[2].wait(), 2)
        promoted_second = session._journal.records["input:" + second_queued_id]
        self.assertEqual(promoted_second["status"], "accepted")
        self.assertEqual((promoted_second["acceptedAt"],
                          promoted_second["deadlineAt"]),
                         (original[second_queued_id]["acceptedAt"],
                          original[second_queued_id]["deadlineAt"]))
        self.assertTrue(promoted_second.get("turnId"))

        protocol.release[2].set()
        self.assertEqual(await asyncio.wait_for(third.wait(), 3),
                         {"status": "completed", "output": "answer-3"})
        self.assertEqual(len(protocol.requests), 3)
        self.assertEqual(
            [request["payload"]["messages"][-1]["content"]
             for request in protocol.requests],
            ["question-1", "question-2", "question-3"])

        changes = [change for batch in self._batches(session)
                   for change in batch]
        for request_id in (first_queued_id, second_queued_id):
            values = [change["value"] for change in changes
                      if change["id"] == "input:" + request_id]
            self.assertNotIn("discarded", [value["status"] for value in values])
            self.assertEqual((values[-1]["acceptedAt"],
                              values[-1]["deadlineAt"]),
                             (original[request_id]["acceptedAt"],
                              original[request_id]["deadlineAt"]))
            turn = session._journal.records["turn:" + values[-1]["turnId"]]
            self.assertEqual(turn["status"], "completed")


if __name__ == "__main__":
    unittest.main()
