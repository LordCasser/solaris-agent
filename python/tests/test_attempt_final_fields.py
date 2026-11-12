"""Attempt usage confirmation (A13): the stored attempt keeps its finalFields.

The writer is the only place an attempt record is built, so these cases drive
it through its real entries — `run_attempt` folds the protocol's usage events
and `succeeded_attempt` builds the record — and then read that record back
through the usage projection. Only a protocol event may confirm a metric: a
successful result, its text, its stop and the HTTP outcome confirm nothing.

Record shapes follow the usage-statistics contract: `usage` holds the observed
metrics, `finalFields` the metric names this attempt confirmed, and a missing
`finalFields` means the event that produced the record added no confirmation.
"""

import os
import tempfile
import unittest

from solaris_agent import ServiceError
from solaris_agent.core.model import run_attempt, succeeded_attempt
from solaris_agent.core.surface import usage
from solaris_agent.storage import Journal

from .fakes import PRINCIPAL, make_server

PROVIDER = {"id": "prov", "baseUrl": "https://example.invalid/v1"}
SECRET = "secret"
REQUEST = {"wireModel": "same-wire",
           "messages": [{"role": "user", "content": "hi"}],
           "maxOutputTokens": 16}
REF = "req-1"
ALL_FIVE = ["input", "output", "cacheRead", "cacheWrite", "reasoning"]
MEASURED = {"input": 100, "output": 20, "cacheRead": 60, "cacheWrite": 30,
            "reasoning": 5}


class ScriptedProtocol:
    """Protocol double that yields one fixed event script per dispatch."""

    def __init__(self, *events):
        self.events = list(events)
        self.dispatches = 0

    def stream(self, _request):
        self.dispatches += 1
        return self._stream()

    async def _stream(self):
        for event in self.events:
            yield event


def usage_event(values, final_fields=None) -> dict:
    """One protocol usage event; no `finalFields` key when nothing is confirmed."""
    event = {"type": "usage", "usage": values}
    if final_fields is not None:
        event["finalFields"] = final_fields
    return event


def result_event(**extra) -> dict:
    """One successful result event, shaped as a protocol reports it."""
    return {"type": "result", "text": "answer", "stop": "stop", **extra}


def snapshot(record) -> dict:
    """One records snapshot around a written attempt: session, request, attempt.

    The stored attempt gains the request identity the projection indexes
    attempts by; every metric and confirmation the cases assert on comes from
    the writer unchanged.
    """
    attempt = {"requestRef": REF, **record}
    return {
        "session": {"sessionId": "s1", "channel": "ch"},
        "input:r1": {"requestId": "r1", "status": "completed"},
        "request:" + REF: {"requestRef": REF, "origin": "generation",
                           "purpose": "answer", "model": "a/m",
                           "owner": {"submissionId": "r1"}},
        "attempt:" + REF: attempt,
    }


class AttemptWriterCase(unittest.IsolatedAsyncioTestCase):
    """Shared entry: one attempt through the writer that builds its record."""

    async def attempt(self, *events) -> dict:
        """Drive one attempt through its real entries and return the record."""
        result = await run_attempt(ScriptedProtocol(*events), PROVIDER, REQUEST,
                                   SECRET)
        return succeeded_attempt(result)


class WrittenAttemptTests(AttemptWriterCase):
    """The writer's record for one attempt with protocol usage events."""

    async def test_a_confirmed_event_stores_values_and_fields(self) -> None:
        record = await self.attempt(usage_event(MEASURED, ALL_FIVE), result_event())
        self.assertEqual(record["status"], "succeeded")
        self.assertEqual(record["usage"], MEASURED)
        self.assertEqual(record["finalFields"], ALL_FIVE)

    async def test_a_later_event_keeps_omitted_values_and_adds_fields(self) -> None:
        record = await self.attempt(
            usage_event({"input": 100, "cacheRead": 60}),
            usage_event({"input": 100, "output": 20}, ["input", "output"]),
            result_event())
        self.assertEqual(record["usage"],
                         {"input": 100, "cacheRead": 60, "output": 20})
        self.assertEqual(record["finalFields"], ["input", "output"])

    async def test_two_confirming_events_union_their_fields(self) -> None:
        record = await self.attempt(
            usage_event({"input": 100, "cacheRead": 60}, ["input", "cacheRead"]),
            usage_event({"input": 100, "output": 20}, ["input", "output"]),
            result_event())
        self.assertEqual(record["usage"],
                         {"input": 100, "cacheRead": 60, "output": 20})
        self.assertEqual(record["finalFields"], ["input", "cacheRead", "output"])
        self.assertEqual(len(record["finalFields"]), 3)

    async def test_one_name_confirmed_twice_counts_once(self) -> None:
        record = await self.attempt(
            usage_event({"input": 100}, ["input"]),
            usage_event({"input": 100}, ["input"]),
            result_event(usage={"input": 100}, finalFields=["input"]))
        self.assertEqual(record["finalFields"], ["input"])

    async def test_an_event_without_confirmations_stores_no_fields(self) -> None:
        record = await self.attempt(usage_event({"input": 100, "output": 20}),
                                    result_event())
        self.assertEqual(record["usage"], {"input": 100, "output": 20})
        self.assertNotIn("finalFields", record)

    async def test_an_empty_confirmation_stores_no_fields(self) -> None:
        record = await self.attempt(usage_event({"input": 100}, []), result_event())
        self.assertEqual(record["usage"], {"input": 100})
        self.assertNotIn("finalFields", record)

    async def test_a_success_result_alone_confirms_nothing(self) -> None:
        record = await self.attempt(result_event())
        self.assertEqual(record["status"], "succeeded")
        self.assertNotIn("usage", record)
        self.assertNotIn("finalFields", record)

    async def test_reported_values_without_confirmation_confirm_nothing(self) -> None:
        for extra in ({"usage": {"input": 10, "output": 1}},
                      {"usage": {"input": 10}, "finalFields": []}):
            record = await self.attempt(result_event(**extra))
            self.assertNotIn("finalFields", record)
            self.assertIn("usage", record)


class StoredAttemptReadTests(AttemptWriterCase):
    """What the usage projection reads from an attempt the writer produced."""

    async def test_the_projection_counts_the_written_confirmations(self) -> None:
        record = await self.attempt(usage_event(MEASURED, ALL_FIVE),
                                    result_event(usage=MEASURED,
                                                 finalFields=ALL_FIVE))
        totals = usage.usage_view(snapshot(record), 1)["totals"]
        self.assertEqual((totals["attempts"], totals["incompleteAttempts"]), (1, 0))
        self.assertEqual(totals["tokens"]["total"], 120)
        self.assertEqual(totals["tokens"]["input"],
                         {"observed": 100, "reportedAttempts": 1,
                          "finalAttempts": 1})
        self.assertEqual(totals["cache"], {
            "eligibleAttempts": 1, "eligibleInputTokens": 100, "hitTokens": 60,
            "hitRate": 0.6, "attemptCoverage": 1.0, "inputCoverage": 1.0,
            "nonReadInputTokens": 40})

    async def test_a_temporary_metric_stays_out_of_the_final_sample(self) -> None:
        record = await self.attempt(
            usage_event({"input": 100, "cacheRead": 60}),
            usage_event({"input": 100, "output": 20}, ["input", "output"]),
            result_event())
        totals = usage.usage_view(snapshot(record), 1)["totals"]
        self.assertEqual(totals["incompleteAttempts"], 0)
        self.assertEqual(totals["tokens"]["cacheRead"],
                         {"observed": 60, "reportedAttempts": 1, "finalAttempts": 0})
        self.assertEqual(totals["cache"], {
            "eligibleAttempts": 0, "eligibleInputTokens": 0, "hitTokens": 0,
            "hitRate": None, "attemptCoverage": 0.0, "inputCoverage": 0.0,
            "nonReadInputTokens": None})

    async def test_values_and_confirmations_commit_as_one_record(self) -> None:
        record = await self.attempt(usage_event(MEASURED, ALL_FIVE),
                                    result_event())
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "session.jsonl")
            writer = Journal(path)
            writer.append([{"id": "attempt:" + REF, "value": record}])
            writer.close()
            with open(path, encoding="utf-8") as handle:
                self.assertEqual(len(handle.readlines()), 1)
            reopened = Journal(path)
            stored = reopened.records["attempt:" + REF]
            reopened.close()
        self.assertEqual(stored["usage"], MEASURED)
        self.assertEqual(stored["finalFields"], ALL_FIVE)


class StoredAttemptShapeTests(unittest.TestCase):
    """A stored confirmation outside the contract is damage, not a smaller total."""

    def test_a_stored_confirmation_outside_the_contract_is_corrupt(self) -> None:
        for final_fields in ("input", {"input": True}, ["input", 1],
                             ["bogus"], ["output"]):
            record = {"number": 1, "status": "succeeded", "usage": {"input": 100},
                      "finalFields": final_fields}
            with self.assertRaises(ServiceError) as caught:
                usage.usage_view(snapshot(record), 1)
            self.assertEqual((caught.exception.code, caught.exception.status),
                             ("corrupt-session", 503))


class GenerationAttemptTests(unittest.IsolatedAsyncioTestCase):
    """The same write through a real session, where the caller persists it."""

    async def test_a_generation_attempt_persists_its_confirmations(self) -> None:
        protocol = ScriptedProtocol(usage_event({"input": 12, "output": 3},
                                                ["input", "output"]),
                                    result_event())
        with tempfile.TemporaryDirectory() as directory:
            server = make_server(directory, protocol)
            session = server.create_session(
                channel="gen", principal=PRINCIPAL,
                session_id="8c0a4a52-6b4b-4b0e-9a63-1f5a1c0d2e3f")
            submission = await session.submit(request_id="r1", content="hi")
            self.assertEqual((await submission.wait())["status"], "completed")
            attempts = [value for key, value in session._journal.records.items()
                        if key.startswith("attempt:")]
            await server.close()
        self.assertEqual(protocol.dispatches, 1)
        self.assertEqual([record["status"] for record in attempts], ["succeeded"])
        self.assertEqual(attempts[0]["usage"], {"input": 12, "output": 3})
        self.assertEqual(attempts[0]["finalFields"], ["input", "output"])
