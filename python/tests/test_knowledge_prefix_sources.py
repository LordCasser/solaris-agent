"""Knowledge count and revoked skill sources on a retained answer.

The historical prefix is one projection of persisted history
(``build_interactive_messages``). Selected skill bodies are not part of that
prefix: ``outbound`` appends them only to the protocol copy, after the frozen
messages, and a later selection does not rewrite an earlier request.

A retained answer keeps the ``skill:<id>`` sources frozen with it.
``authorize_saved_skills`` reads those sources, not the session's current
knowledge. Dropping the skill from the current selection does not drop them
from a later ``response`` read.
"""

import copy
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel)

from .fakes import PRINCIPAL, PROVIDER, FakeProtocol


BODY_A = "SKILLBODY_PREFIX_A"
BODY_B = "SKILLBODY_PREFIX_B"
BODY_C = "SKILLBODY_PREFIX_C"
OLD_SKILL = "skill:a/review"
NEW_SKILL = "skill:b/review"


def _write(root, relative, text):
    directory = root.joinpath(*relative.split("/"))
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "SKILL.md").write_text(text, encoding="utf-8")


def _channel(root):
    return define_interactive_channel(
        name="chat", version="1", model="prov/text",
        instructions="Chat briefly.",
        sampling={"maxOutputTokens": 32},
        configuration={"knowledge": {
            "directory": str(root),
            "ids": ["a/review", "b/review", "c/review"],
        }})


def _history_of(messages):
    """Persisted-history projection: skill bodies are a trailing suffix."""
    end = len(messages)
    while end > 0:
        message = messages[end - 1]
        content = message.get("content") if isinstance(message, dict) else None
        if (not isinstance(message, dict) or message.get("role") != "system"
                or not isinstance(content, str)
                or not content.startswith("skill:")):
            break
        end -= 1
    return messages[:end]


def _prefix_length(messages):
    """Leading system messages. The initialization prefix is this run, once."""
    count = 0
    for message in messages:
        if not isinstance(message, dict) or message.get("role") != "system":
            break
        count += 1
    return count


def _frozen_answers(session):
    return [record for record in session._journal.records.values()
            if isinstance(record, dict) and record.get("purpose") == "answer"
            and isinstance(record.get("messages"), list)]


class KnowledgePrefixSourceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(
            prefix="solaris-knowledge-prefix-")
        self.data_dir = Path(self.temp.name) / "data"
        self.skills = Path(self.temp.name) / "skills"
        self.skills.mkdir()
        _write(self.skills, "a/review", BODY_A)
        _write(self.skills, "b/review", BODY_B)
        _write(self.skills, "c/review", BODY_C)
        self.server = None
        self.protocol = None
        self.actions = []
        self.revoke = False

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await self.server.close()
        finally:
            self.temp.cleanup()

    def authorize(self, access):
        self.actions.append(access)
        sources = access.get("sources") or []
        if (self.revoke and access.get("action") == "read"
                and OLD_SKILL in sources):
            return False
        return True

    def make_server(self):
        self.protocol = FakeProtocol(text="ok")
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[_channel(self.skills)],
            providers=[PROVIDER], protocol=self.protocol,
            authorize=self.authorize, resolve_credential=lambda _principal, _ref: "secret")
        return self.server

    def create(self):
        return self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)

    def _payload(self, index):
        return self.protocol.requests[index]["payload"]["messages"]

    async def test_knowledge_count_does_not_change_the_historical_prefix(self):
        self.make_server()
        session = self.create()
        branch_id = session.configuration()["branchId"]
        self.assertEqual(session.configuration()["values"]["knowledge"], [])

        first = await session.submit(request_id="none", content="first")
        self.assertEqual(await first.wait(),
                         {"status": "completed", "output": "ok"})
        first_frozen = copy.deepcopy(_frozen_answers(session)[0]["messages"])
        first_payload = self._payload(0)
        first_prefix = _prefix_length(first_payload)
        self.assertEqual(len(_history_of(first_payload)), len(first_frozen))
        self.assertEqual(_history_of(first_payload), first_frozen)
        self.assertEqual(len(first_payload), len(first_frozen))

        session.configure({"knowledge": ["a/review"]}, branch_id=branch_id)
        second = await session.submit(request_id="one", content="second")
        self.assertEqual(await second.wait(),
                         {"status": "completed", "output": "ok"})
        second_payload = self._payload(1)
        second_history = _history_of(second_payload)
        self.assertEqual(_prefix_length(second_payload), first_prefix)
        self.assertEqual(second_history[:len(first_frozen)], first_frozen)
        self.assertEqual(len(second_history), len(first_frozen) + 2)
        self.assertEqual(len(second_payload), len(second_history) + 1)
        self.assertEqual(second_history, _frozen_answers(session)[1]["messages"])
        self.assertEqual(_frozen_answers(session)[0]["messages"], first_frozen)
        self.assertNotIn(BODY_A, str(_frozen_answers(session)[0]["messages"]))
        self.assertIn(BODY_A, str(second_payload[-1]["content"]))
        self.assertNotIn(BODY_A, str(second_payload[0]["content"]))

        second_frozen = copy.deepcopy(_frozen_answers(session)[1]["messages"])
        session.configure(
            {"knowledge": ["a/review", "b/review", "c/review"]},
            branch_id=branch_id)
        third = await session.submit(request_id="three", content="third")
        self.assertEqual(await third.wait(),
                         {"status": "completed", "output": "ok"})
        third_payload = self._payload(2)
        third_history = _history_of(third_payload)
        self.assertEqual(_prefix_length(third_payload), first_prefix)
        self.assertEqual(third_history[:len(second_frozen)], second_frozen)
        self.assertEqual(len(third_history), len(second_frozen) + 2)
        self.assertEqual(len(third_payload), len(third_history) + 3)
        self.assertEqual(third_history, _frozen_answers(session)[2]["messages"])
        self.assertEqual(_frozen_answers(session)[0]["messages"], first_frozen)
        self.assertEqual(_frozen_answers(session)[1]["messages"], second_frozen)
        frozen_text = str([_frozen_answers(session)[0]["messages"],
                           _frozen_answers(session)[1]["messages"]])
        self.assertNotIn(BODY_A, frozen_text)
        self.assertNotIn(BODY_B, frozen_text)
        self.assertNotIn(BODY_C, frozen_text)
        suffix = [message["content"]
                  for message in third_payload[len(third_history):]]
        self.assertEqual(
            [content.startswith("skill:") for content in suffix],
            [True, True, True])
        self.assertFalse(any(
            BODY_A in content and BODY_B in content and BODY_C in content
            for content in suffix))
        self.assertEqual(len([
            content for content in suffix
            if BODY_A in content or BODY_B in content or BODY_C in content
        ]), 3)

    async def test_retained_response_keeps_its_revoked_skill_source(self):
        self.make_server()
        session = self.create()
        branch_id = session.configuration()["branchId"]
        session.configure({"knowledge": ["a/review"]}, branch_id=branch_id)
        kept = await session.submit(request_id="kept", content="question")
        self.assertEqual(await kept.wait(),
                         {"status": "completed", "output": "ok"})
        ref = next(item["requestRef"] for item in session.activity()["requests"]
                   if item["purpose"] == "answer")
        self.assertIsInstance(ref, str)
        frozen = next(record for record in _frozen_answers(session)
                      if record.get("sources"))
        self.assertIn(OLD_SKILL, frozen["sources"])
        session.configure({"knowledge": ["b/review"]}, branch_id=branch_id)
        self.assertEqual(session.configuration()["values"]["knowledge"],
                         ["b/review"])

        self.revoke = True
        self.actions.clear()
        view = None
        error = None
        try:
            view = session.response(ref)
        except ServiceError as caught:
            error = caught
        material = [item.get("sources") for item in self.actions
                    if item.get("action") == "read" and item.get("sources")]
        self.assertTrue(any(OLD_SKILL in sources for sources in material),
                        f"sources {material}")
        self.assertFalse(all(sources == [NEW_SKILL] for sources in material))
        self.assertIsNone(view)
        self.assertIsNotNone(error)
        self.assertEqual((error.code, error.status), ("forbidden", 403))
