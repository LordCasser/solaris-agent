"""Skills discovery, private snapshot, and per-input selection (D4).

A new session scans the declared directory once. Public configuration keeps
ids only. Skill text is a private snapshot: open, recover, and rebind do not
read the directory again, and the journal does not store the text.
"""

import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel)

from .fakes import PRINCIPAL, PROVIDER, FakeProtocol


SHOWN = "SKILLBODY_SHOWN_7f3a"
HIDDEN = "SKILLBODY_HIDDEN_91c2"
ORIGINAL = "SKILLBODY_ORIGINAL_aa01"
UPDATED = "SKILLBODY_UPDATED_bb02"
EXTRA = "SKILLBODY_EXTRA_cc03"
LINKED = "SKILLBODY_LINKED_SHOULD_SKIP"
IGNORED = "NOTES_SECRET_NOT_A_SKILL"


def _write(root, relative, text):
    directory = root.joinpath(*relative.split("/"))
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "SKILL.md").write_text(text, encoding="utf-8")
    return directory


def _channel(root, *, ids=None, omit_ids=False):
    knowledge = {"directory": str(root)}
    if not omit_ids:
        knowledge["ids"] = ids if ids is not None else [
            "b/review", "a/review"]
    return define_interactive_channel(
        name="chat", version="1", model="prov/text",
        instructions="Chat briefly.",
        sampling={"maxOutputTokens": 32},
        configuration={"knowledge": knowledge})


class SkillTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-skills-")
        self.data_dir = Path(self.temp.name) / "data"
        self.skills = Path(self.temp.name) / "skills"
        self.skills.mkdir()
        self.server = None
        self.protocol = FakeProtocol(text="ok")
        self.actions = []
        self.read_sources = {}

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await self.server.close()
        finally:
            self.temp.cleanup()

    def authorize(self, access):
        self.actions.append(access)
        if access.get("action") == "read" and access.get("sources"):
            key = tuple(access["sources"])
            if key in self.read_sources:
                return self.read_sources[key]
        return True

    def make_server(self, channel=None):
        self.protocol = FakeProtocol(text="ok")
        self.server = create_agent_server(
            data_dir=self.data_dir,
            channels=[channel or _channel(self.skills)],
            providers=[PROVIDER], protocol=self.protocol,
            authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server

    async def reopen(self, channel=None):
        if self.server is not None:
            await self.server.close()
            self.server = None
        return self.make_server(channel)

    def create(self):
        return self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)

    def journal(self, session):
        return self.data_dir / "chat" / (session.session_id + ".jsonl")

    def snapshot(self, session):
        return self.data_dir / "chat" / (session.session_id + ".skills")

    def _payload(self):
        return self.protocol.requests[-1]["payload"]

    def _frozen(self, session):
        return next(record for record in session._journal.records.values()
                    if isinstance(record, dict)
                    and record.get("purpose") == "answer")

    async def test_scan_projects_ids_and_hides_bodies(self):
        _write(self.skills, "a/review", SHOWN)
        _write(self.skills, "b/review", HIDDEN)
        _write(self.skills, "extra", EXTRA)
        (self.skills / "a" / "review" / "notes.md").write_text(
            IGNORED, encoding="utf-8")
        self.make_server()
        session = self.create()
        view = session.configuration()
        self.assertEqual(view["options"]["knowledge"],
                         ["b/review", "a/review"])
        self.assertEqual(view["values"]["knowledge"], [])
        rendered = json.dumps(view, ensure_ascii=False)
        for secret in (SHOWN, HIDDEN, EXTRA, IGNORED, str(self.skills)):
            self.assertNotIn(secret, rendered)
        self.assertNotIn("directory", rendered)
        saved = self.snapshot(session).read_text(encoding="utf-8")
        self.assertIn(SHOWN, saved)
        self.assertIn(HIDDEN, saved)
        self.assertNotIn(EXTRA, saved)
        self.assertNotIn(IGNORED, saved)
        self.assertNotIn(SHOWN.encode(), self.journal(session).read_bytes())

        omitted = _channel(self.skills, omit_ids=True)
        await self.reopen(omitted)
        opened = self.create()
        self.assertEqual(opened.configuration()["options"]["knowledge"],
                         ["a/review", "b/review", "extra"])

    async def test_layout_rejection_and_symlink_skip(self):
        missing = self.skills / "absent"
        defined = _channel(missing, ids=["a/review"])
        self.assertIsNotNone(defined.configuration)
        self.make_server(defined)
        with self.assertRaises(ServiceError) as raised:
            self.create()
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("invalid-configuration", 400))

        _write(self.skills, "real", "REAL_BODY")
        alias = self.skills / "alias"
        alias.symlink_to(self.skills / "real", target_is_directory=True)
        linked = self.skills / "linked"
        linked.mkdir()
        (linked / "SKILL.md").symlink_to(self.skills / "real" / "SKILL.md")
        (self.skills / "SKILL.md").symlink_to(self.skills / "real" / "SKILL.md")
        await self.reopen(_channel(self.skills, omit_ids=True))
        found = self.create()
        self.assertEqual(found.configuration()["options"]["knowledge"],
                         ["real"])
        self.assertNotIn(LINKED, self.snapshot(found).read_text(
            encoding="utf-8"))

        rooted = Path(self.temp.name) / "rooted"
        rooted.mkdir()
        (rooted / "SKILL.md").write_text("ROOT_SKILL_BODY", encoding="utf-8")
        _write(rooted, "real", "REAL_BODY")
        await self.reopen(_channel(rooted, omit_ids=True))
        with self.assertRaises(ServiceError) as raised:
            self.create()
        self.assertEqual(raised.exception.code, "invalid-configuration")
        self.assertFalse(any(b"ROOT_SKILL_BODY" in path.read_bytes()
                             for path in self.data_dir.rglob("*")
                             if path.is_file()))

        broken = Path(self.temp.name) / "broken"
        target = broken / "bad"
        target.mkdir(parents=True)
        (target / "SKILL.md").write_bytes(b"\xff\xfe not utf-8")
        await self.reopen(_channel(broken, omit_ids=True))
        with self.assertRaises(ServiceError) as raised:
            self.create()
        self.assertEqual(raised.exception.code, "invalid-configuration")

        nested = Path(self.temp.name) / "nested"
        (nested / "odd" / "SKILL.md").mkdir(parents=True)
        await self.reopen(_channel(nested, omit_ids=True))
        with self.assertRaises(ServiceError) as raised:
            self.create()
        self.assertEqual(raised.exception.code, "invalid-configuration")

        only_link = Path(self.temp.name) / "only-link"
        _write(only_link, "real", "REAL_BODY")
        (only_link / "alias").symlink_to(
            only_link / "real", target_is_directory=True)
        await self.reopen(_channel(only_link, ids=["alias"]))
        with self.assertRaises(ServiceError) as raised:
            self.create()
        self.assertEqual(raised.exception.code, "invalid-configuration")

    async def test_open_recover_and_rebind_keep_the_snapshot(self):
        _write(self.skills, "a/review", ORIGINAL)
        _write(self.skills, "b/review", HIDDEN)
        self.make_server()
        session = self.create()
        branch_id = session.configuration()["branchId"]
        session.configure({"knowledge": ["a/review"]}, branch_id=branch_id)
        first = await session.submit(request_id="first", content="question")
        self.assertEqual(await first.wait(),
                         {"status": "completed", "output": "ok"})
        self.assertIn(ORIGINAL, self._payload()["messages"][-1]["content"])
        _write(self.skills, "a/review", UPDATED)
        again = await session.submit(request_id="again", content="more")
        self.assertEqual(await again.wait(),
                         {"status": "completed", "output": "ok"})
        self.assertIn(ORIGINAL, self._payload()["messages"][-1]["content"])
        self.assertNotIn(UPDATED, self._payload()["messages"][-1]["content"])

        other = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        other_branch = other.configuration()["branchId"]
        other.configure({"knowledge": ["a/review"]}, branch_id=other_branch)
        fresh = await other.submit(request_id="fresh", content="question")
        self.assertEqual(await fresh.wait(),
                         {"status": "completed", "output": "ok"})
        self.assertIn(UPDATED, self._payload()["messages"][-1]["content"])

        session_id = session.session_id
        await self.server.close()
        self.server = None
        os.replace(self.skills, Path(self.temp.name) / "skills-removed")
        self.make_server()
        restored = self.server.open_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        self.assertFalse(restored.recover())
        head = restored.view()["branch"]
        available = restored.view()["implementation"]["availableHash"]
        self.server.rebind_session(
            channel="chat", session_id=session_id, expected_head=head,
            implementation_hash=available)
        branch_id = restored.configuration()["branchId"]
        restored.configure({"knowledge": ["a/review"]}, branch_id=branch_id)
        kept = await restored.submit(request_id="kept", content="after")
        self.assertEqual(await kept.wait(),
                         {"status": "completed", "output": "ok"})
        self.assertIn(ORIGINAL, self._payload()["messages"][-1]["content"])
        self.assertNotIn(UPDATED, self._payload()["messages"][-1]["content"])
        with self.assertRaises(ServiceError) as raised:
            self.server.create_session(
                channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "invalid-configuration")

    async def test_selected_skill_is_a_source_and_injected_on_send(self):
        _write(self.skills, "a/review", SHOWN)
        _write(self.skills, "b/review", HIDDEN)
        (self.skills / "a" / "review" / "notes.md").write_text(
            IGNORED, encoding="utf-8")
        self.make_server()
        session = self.create()
        branch_id = session.configuration()["branchId"]
        session.configure({"knowledge": ["a/review"]}, branch_id=branch_id)
        observer = None
        submitted = await session.submit(request_id="use", content="question")
        observer = session.watch(request_id="use")
        self.assertEqual(await submitted.wait(),
                         {"status": "completed", "output": "ok"})
        frozen = self._frozen(session)
        self.assertEqual(frozen["sources"], ["skill:a/review"])
        self.assertNotIn(SHOWN, json.dumps(frozen["messages"]))
        payload = self._payload()
        self.assertIn("Chat briefly.", payload["messages"][0]["content"])
        joined = json.dumps(payload["messages"], ensure_ascii=False)
        self.assertIn(SHOWN, joined)
        self.assertIn("skill:a/review", joined)
        self.assertNotIn(HIDDEN, joined)
        self.assertNotIn(IGNORED, joined)
        self.assertNotIn(SHOWN.encode(), self.journal(session).read_bytes())
        self.assertNotIn(HIDDEN.encode(), self.journal(session).read_bytes())
        events = await self._events(observer)
        rendered = json.dumps(events, ensure_ascii=False)
        self.assertNotIn(SHOWN, rendered)
        self.assertNotIn(HIDDEN, rendered)

    async def test_unselected_skill_needs_no_read_permission(self):
        _write(self.skills, "a/review", SHOWN)
        _write(self.skills, "b/review", HIDDEN)
        self.read_sources[("skill:b/review",)] = False
        self.make_server()
        session = self.create()
        branch_id = session.configuration()["branchId"]
        self.actions.clear()
        plain = await session.submit(request_id="plain", content="question")
        self.assertEqual(await plain.wait(),
                         {"status": "completed", "output": "ok"})
        self.assertFalse(any("skill:" in "".join(item.get("sources") or [])
                             for item in self.actions
                             if item.get("action") == "read"))

        self.actions.clear()
        session.configure({"knowledge": ["a/review"]}, branch_id=branch_id)
        configured = [item for item in self.actions
                      if item.get("action") == "configure" and item.get("sources")]
        self.assertEqual(configured, [{
            "action": "configure", "channel": "chat",
            "sessionId": session.session_id, "principal": PRINCIPAL,
            "sources": ["skill:a/review"]}])
        self.actions.clear()
        chosen = await session.submit(request_id="chosen", content="next")
        self.assertEqual(await chosen.wait(),
                         {"status": "completed", "output": "ok"})
        reads = [item.get("sources") for item in self.actions
                 if item.get("action") == "read" and item.get("sources")]
        self.assertTrue(reads)
        self.assertTrue(all(item == ["skill:a/review"] for item in reads))

        session.configure({"knowledge": ["b/review"]}, branch_id=branch_id)
        before = self.journal(session).read_bytes()
        self.actions.clear()
        with self.assertRaises(ServiceError) as raised:
            await session.submit(request_id="denied", content="no")
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("forbidden", 403))
        self.assertEqual(self.journal(session).read_bytes(), before)
        self.assertNotIn("denied", session._inputs)
        denied = [item for item in self.actions
                  if item.get("action") == "read" and item.get("sources")]
        self.assertEqual(denied[-1]["sources"], ["skill:b/review"])
        self.assertNotIn("skill:a/review",
                         json.dumps(denied, ensure_ascii=False))

        self.read_sources[("skill:b/review",)] = None
        self.actions.clear()
        with self.assertRaises(ServiceError) as raised:
            await session.submit(request_id="unknown", content="no")
        self.assertEqual(
            (raised.exception.code, raised.exception.status),
            ("authorization-unavailable", 503))
        self.assertEqual(self.journal(session).read_bytes(), before)

    async def _events(self, observer):
        events = []

        async def collect():
            async for event in observer:
                events.append(event)
                if event.get("type") == "result":
                    break
            return events

        try:
            return await asyncio.wait_for(collect(), 2)
        finally:
            await observer.aclose()
