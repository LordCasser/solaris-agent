"""Snapshot key identity: requests and attempts indexed by their journal key.

The key is the identity a projection references: `request:<requestRef>` and
`attempt:<requestRef>:<number>`. A real writer omits `requestRef` from the
frozen request but does number its attempt keys, so the read must not depend
on a value-carried identity in either case. These cases cover the suffixed
key, a retry's two attempts, the legacy unsuffixed key an older journal
still holds, a key/value disagreement, and the mixed-key resolution that
keeps one identity counted once.

`usage_view` reads a real generation session end to end: the frozen request
carries its `purpose` and `owner` (A16), so the identity chain and the totals
are proven both through `usage._rows`/`usage._aggregate` and through the whole
projection.
"""

import asyncio
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError
from solaris_agent.core.surface import activity, snapshot, usage

from .fakes import PRINCIPAL, make_server

NOW = "2026-11-03T00:00:00+00:00"
SESSION = ("session", {"sessionId": "s1", "channel": "ch"})
INPUT = ("input:r1", {"requestId": "r1", "content": "task",
                      "status": "completed", "acceptedAt": NOW})


# ----------------------------------------------------------------- (fixtures)

def records_of(*entries) -> dict:
    """One fixed records snapshot from `(journal key, value)` pairs."""
    return dict(entries)


def request_record(ref="req-1", *, origin="interactive-turn", purpose="answer",
                   owner=None, model="a/m") -> tuple:
    """One frozen request as the writer stores it: identity only in the key."""
    record = {"model": model, "wireModel": "m", "maxOutputTokens": 8,
              "messages": [], "frozenAt": NOW, "origin": origin,
              "purpose": purpose,
              "owner": {"submissionId": "r1"} if owner is None else owner}
    return ("request:" + ref, record)


def attempt_value(number, status="succeeded", *, usage_values=None, final=None,
                  error=None, request_ref=None) -> dict:
    """One attempt record; the key carries the identity the writer omits."""
    record = {"number": number, "status": status}
    if usage_values is not None:
        record["usage"] = usage_values
    if final is not None:
        record["finalFields"] = final
    if error is not None:
        record["error"] = {"code": error}
    if request_ref is not None:
        record["requestRef"] = request_ref
    return record


def new_attempt(ref, number, **extra) -> tuple:
    """One attempt under the suffixed key `attempt:<ref>:<number>`."""
    return ("attempt:%s:%d" % (ref, number), attempt_value(number, **extra))


def legacy_attempt(ref, **extra) -> tuple:
    """One attempt under the legacy key `attempt:<ref>`."""
    number = extra.pop("number", 1)
    return ("attempt:" + ref, attempt_value(number, **extra))


def conversation_record(key, conversation_id) -> tuple:
    """One committed conversation keyed by its public key."""
    return (key, {"key": key, "conversationId": conversation_id})


class KeyIdentityCase(unittest.TestCase):
    """Shared assertion for one damaged snapshot read."""

    def assert_corrupt(self, call) -> None:
        """Assert one read fails as corrupt-session 503."""
        with self.assertRaises(ServiceError) as caught:
            call()
        self.assertEqual((caught.exception.code, caught.exception.status),
                         ("corrupt-session", 503))


# ------------------------------------------------------------ (key parsing)

class ParsedKeyTests(KeyIdentityCase):
    """The attempt key splits at its last colon and validates its ordinal."""

    def test_an_attempt_key_carries_its_reference_and_ordinal(self):
        self.assertEqual(snapshot.parse_attempt_key("attempt:req-1:1"),
                         ("req-1", 1))
        self.assertEqual(snapshot.parse_attempt_key("attempt:a:b:2"),
                         ("a:b", 2))
        self.assertEqual(snapshot.parse_attempt_key("attempt:req-1"),
                         ("req-1", None))

    def test_a_malformed_attempt_key_is_damage(self):
        for key in ("attempt:", "attempt:req-1:", "attempt::1",
                    "attempt:req-1:0", "attempt:req-1:01",
                    "attempt:req-1:x", "attempt:req-1:1.5",
                    "attempt:req-1:9007199254740992"):
            with self.subTest(key=key):
                self.assert_corrupt(
                    lambda key=key: snapshot.parse_attempt_key(key))

    def test_a_malformed_key_fails_the_attempt_read(self):
        records = records_of(SESSION, request_record(),
                             ("attempt:req-1:01", attempt_value(1)))
        self.assert_corrupt(lambda: snapshot.attempts(records))


class RequestIndexTests(KeyIdentityCase):
    """A request is indexed by the reference its journal key carries."""

    def test_the_request_key_is_its_identity(self):
        value = request_record("req-1")[1]
        index = snapshot.requests(records_of(SESSION, request_record("req-1")))
        self.assertEqual(index, {"req-1": value})
        self.assertNotIn("requestRef", index["req-1"])

    def test_a_reference_containing_a_colon_stays_whole(self):
        index = snapshot.requests(records_of(SESSION, request_record("a:b")))
        self.assertEqual(set(index), {"a:b"})

    def test_a_request_value_that_repeats_its_key_is_fine(self):
        value = {**request_record()[1], "requestRef": "req-1"}
        index = snapshot.requests(records_of(("request:req-1", value)))
        self.assertEqual(set(index), {"req-1"})

    def test_a_request_value_that_disagrees_with_its_key_is_damage(self):
        for divergence in ({"requestRef": "req-2"}, {"requestRef": None},
                           {"requestRef": 1}, {"requestRef": ""}):
            with self.subTest(divergence=divergence):
                value = {**request_record()[1], **divergence}
                self.assert_corrupt(lambda value=value: snapshot.requests(
                    records_of(("request:req-1", value))))

    def test_an_unusable_request_record_is_damage(self):
        self.assert_corrupt(
            lambda: snapshot.requests(records_of(("request:", {}))))
        self.assert_corrupt(
            lambda: snapshot.requests(records_of(("request:req-1", "no"))))


class AttemptIndexTests(KeyIdentityCase):
    """Attempt identity comes from the key; a retry keeps both attempts."""

    def test_two_suffixed_attempts_of_one_request_stay_visible(self):
        records = records_of(
            SESSION, INPUT, request_record(owner={"submissionId": "r1"}),
            new_attempt("req-1", 1, status="failed", error="deadline",
                        usage_values={"input": 10}),
            new_attempt("req-1", 2, usage_values={"input": 20, "output": 2},
                        final=["input", "output"]))
        attempts = snapshot.attempts(records)
        self.assertEqual([item["number"] for item in attempts["req-1"]],
                         [1, 2])
        totals = usage.usage_view(records, 3)["totals"]
        self.assertEqual((totals["attempts"], totals["incompleteAttempts"]),
                         (2, 1))
        self.assertEqual(totals["tokens"]["input"],
                         {"observed": 30, "reportedAttempts": 2,
                          "finalAttempts": 1})
        self.assertIsNone(totals["tokens"]["total"])
        listing = activity.session_activity(records, 3)["requests"]
        self.assertEqual([item["status"] for item in listing], ["completed"])

    def test_a_preview_binds_the_pending_attempt_number_under_new_keys(self):
        records = records_of(
            SESSION, (INPUT[0], {**INPUT[1], "status": "accepted"}),
            request_record(owner={"submissionId": "r1"}),
            new_attempt("req-1", 1, status="failed", error="deadline"),
            new_attempt("req-1", 2, status="pending"))
        runtime = {
            "active_requests": ["req-1"],
            "partials": [
                {"requestRef": "req-1", "attempt": 1,
                 "blocks": [{"text": "old"}]},
                {"requestRef": "req-1", "attempt": 2,
                 "blocks": [{"text": "new"}]},
                {"requestRef": "req-1", "attempt": 3, "blocks": []},
            ],
        }
        view = activity.session_activity(records, 7, runtime=runtime)
        self.assertEqual([(item["requestRef"], item["attempt"])
                          for item in view["partials"]], [("req-1", 2)])
        self.assertEqual([item["status"] for item in view["requests"]],
                         ["running"])

    def test_a_suffixed_attempt_must_agree_with_its_recorded_ordinal(self):
        records = records_of(SESSION, request_record(),
                             ("attempt:req-1:2", attempt_value(1)))
        self.assert_corrupt(lambda: snapshot.attempts(records))
        self.assert_corrupt(lambda: usage.usage_view(records, 1))
        self.assert_corrupt(lambda: activity.session_activity(records, 1))

    def test_a_legacy_key_takes_its_ordinal_from_the_record(self):
        records = records_of(
            SESSION, INPUT, request_record(),
            legacy_attempt("req-1", number=2, status="failed",
                           error="deadline", usage_values={"input": 5}))
        attempts = snapshot.attempts(records)
        self.assertEqual([item["number"] for item in attempts["req-1"]], [2])
        totals = usage.usage_view(records, 1)["totals"]
        self.assertEqual(totals["attempts"], 1)
        self.assertEqual(totals["tokens"]["input"]["observed"], 5)

    def test_an_attempt_without_a_usable_ordinal_is_damage(self):
        for value in ({"status": "failed"}, attempt_value(0),
                      attempt_value(-1), attempt_value(True),
                      attempt_value(1.0), attempt_value("1"),
                      attempt_value(None), attempt_value(9007199254740992)):
            with self.subTest(value=value):
                records = records_of(SESSION, request_record(),
                                     ("attempt:req-1", value))
                self.assert_corrupt(lambda records=records:
                                    snapshot.attempts(records))

    def test_an_attempt_value_that_disagrees_with_its_key_reference_is_damage(
            self):
        entries = (new_attempt("req-1", 1, request_ref="req-2"),
                   legacy_attempt("req-1", request_ref="req-2"),
                   ("attempt:req-1:1", {**attempt_value(1),
                                        "requestRef": None}))
        for entry in entries:
            with self.subTest(entry=entry):
                records = records_of(SESSION, request_record(), entry)
                self.assert_corrupt(lambda records=records:
                                    snapshot.attempts(records))

    def test_a_reference_containing_a_colon_keeps_its_ordinal(self):
        records = records_of(
            SESSION, INPUT, request_record("a:b"),
            new_attempt("a:b", 2, usage_values={"input": 7}, final=["input"]))
        attempts = snapshot.attempts(records)
        self.assertEqual([item["number"] for item in attempts["a:b"]], [2])
        self.assertEqual(usage.usage_view(records, 1)["totals"]["attempts"], 1)


class MixedKeyTests(KeyIdentityCase):
    """One identity under both key shapes counts once, by the suffixed form."""

    def test_the_suffixed_settled_form_supersedes_the_legacy_pending_one(self):
        records = records_of(
            SESSION, INPUT, request_record(owner={"submissionId": "r1"}),
            legacy_attempt("req-1", status="pending"),
            new_attempt("req-1", 1, usage_values={"input": 10, "output": 2},
                        final=["input", "output"]))
        attempts = snapshot.attempts(records)
        self.assertEqual(len(attempts["req-1"]), 1)
        totals = usage.usage_view(records, 4)["totals"]
        self.assertEqual((totals["attempts"], totals["tokens"]["total"]),
                         (1, 12))
        listing = activity.session_activity(records, 4)["requests"]
        self.assertEqual([item["status"] for item in listing], ["completed"])

    def test_the_suffixed_pending_form_wins_over_the_legacy_settled_one(self):
        records = records_of(
            SESSION, INPUT, request_record(owner={"submissionId": "r1"}),
            legacy_attempt("req-1", status="failed", error="deadline"),
            new_attempt("req-1", 1, status="pending"))
        attempts = snapshot.attempts(records)
        self.assertEqual(len(attempts["req-1"]), 1)
        totals = usage.usage_view(records, 4)["totals"]
        self.assertEqual(totals["attempts"], 1)
        self.assertIsNone(totals["tokens"]["input"]["observed"])
        listing = activity.session_activity(records, 4)["requests"]
        self.assertEqual([item["status"] for item in listing], ["unknown"])

    def test_two_settled_forms_that_agree_count_once(self):
        settled = {"status": "failed", "error": "deadline",
                   "usage_values": {"input": 10}}
        records = records_of(
            SESSION, INPUT, request_record(),
            legacy_attempt("req-1", **settled),
            new_attempt("req-1", 1, **settled))
        attempts = snapshot.attempts(records)
        self.assertEqual(len(attempts["req-1"]), 1)
        self.assertEqual(usage.usage_view(records, 1)["totals"]["attempts"], 1)

    def test_two_settled_forms_that_disagree_are_damage(self):
        records = records_of(
            SESSION, request_record(),
            legacy_attempt("req-1", status="failed", error="deadline"),
            new_attempt("req-1", 1, status="failed", error="model-auth"))
        self.assert_corrupt(lambda: snapshot.attempts(records))
        self.assert_corrupt(lambda: usage.usage_view(records, 1))
        self.assert_corrupt(lambda: activity.session_activity(records, 1))


class AssociationTests(KeyIdentityCase):
    """Key-parsed requests keep activity and usage associated by reference."""

    def test_key_parsed_requests_feed_activity_and_usage(self):
        records = records_of(
            SESSION, ("input:r1", {**INPUT[1], "turnId": "t1"}),
            ("turn:t1", {"turnId": "t1", "requestId": "r1", "status": "completed"}),
            request_record(owner={"submissionId": "r1", "turnId": "t1",
                                  "conversationKey": "conversation:main"}),
            conversation_record("conversation:main", "c0"),
            new_attempt("req-1", 1, usage_values={"input": 5, "output": 1},
                        final=["input", "output"]))
        listing = activity.session_activity(records, 1)["requests"]
        self.assertEqual(listing, [{"requestRef": "req-1",
                                    "origin": "interactive-turn",
                                    "purpose": "answer", "status": "completed",
                                    "conversationId": "c0"}])
        view = usage.usage_view(records, 1, request_id="r1")
        self.assertEqual(view["scope"],
                         {"channel": "ch", "sessionId": "s1",
                          "requestId": "r1"})
        self.assertEqual(view["totals"]["attempts"], 1)
        self.assertEqual([group["model"] for group in view["byModel"]],
                         ["a/m"])
        self.assertEqual([group["origin"] for group in view["byOrigin"]],
                         ["interactive-turn"])
        self.assertEqual([group["purpose"] for group in view["byPurpose"]],
                         ["answer"])


# ------------------------------------------------------- (real writer chain)

class ScriptedUsageProtocol:
    """One confirming usage event, then a successful result."""

    def __init__(self, usage_values, final_fields):
        self._usage = dict(usage_values)
        self._final = list(final_fields)
        self.calls = 0

    def stream(self, _request):
        self.calls += 1
        return self._events()

    async def _events(self):
        yield {"type": "usage", "usage": self._usage,
               "finalFields": self._final}
        yield {"type": "result", "text": "answer", "stop": "stop"}


def real_generation_records() -> tuple:
    """Run one real generation session and return its committed snapshot."""
    async def run():
        protocol = ScriptedUsageProtocol({"input": 12, "output": 3},
                                         ["input", "output"])
        with tempfile.TemporaryDirectory(
                prefix="solaris-key-identity-") as directory:
            server = make_server(Path(directory), protocol)
            try:
                session = server.create_session(
                    channel="gen", principal=PRINCIPAL,
                    session_id=str(uuid4()))
                submission = await session.submit(request_id="r1",
                                                  content="hi")
                await submission.wait()
                return dict(session._journal.records), session._journal.seq
            finally:
                await server.close()

    return asyncio.run(run())


class RealGenerationTests(KeyIdentityCase):
    """A real generation journal reads by key with its frozen attribution."""

    def test_a_real_generation_session_reads_identity_and_totals(self):
        records, seq = real_generation_records()
        request_key = next(key for key in records
                           if key.startswith(snapshot.REQUEST_PREFIX))
        ref = request_key[len(snapshot.REQUEST_PREFIX):]
        # The writer stores no requestRef; the reference comes from the key.
        self.assertEqual(set(snapshot.requests(records)), {ref})
        attempts = snapshot.attempts(records)
        self.assertEqual([item["number"] for item in attempts[ref]], [1])
        totals = usage._aggregate(usage._rows(records))
        self.assertEqual((totals["attempts"], totals["incompleteAttempts"]),
                         (1, 0))
        self.assertEqual(totals["tokens"]["total"], 15)
        self.assertEqual(totals["tokens"]["input"],
                         {"observed": 12, "reportedAttempts": 1,
                          "finalAttempts": 1})
        self.assertEqual(totals["tokens"]["output"],
                         {"observed": 3, "reportedAttempts": 1,
                          "finalAttempts": 1})
        self.assertGreater(seq, 0)

    def test_a_real_generation_session_reads_its_usage_end_to_end(self):
        records, seq = real_generation_records()
        view = usage.usage_view(records, seq)
        self.assertEqual(view["totals"]["tokens"]["total"], 15)
        # 两轴:执行类是 generation,采样角色是主回答 answer
        self.assertEqual([group["origin"] for group in view["byOrigin"]],
                         ["generation"])
        self.assertEqual([group["purpose"] for group in view["byPurpose"]],
                         ["answer"])


if __name__ == "__main__":
    unittest.main()
