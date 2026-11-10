"""Session configuration GET view (D1).

The public read is `Session.configuration()` with no argument. It projects
the declaration frozen into the creation record: instruction presets keep
only `label`, knowledge keeps only ids, and missing selections are the host
defaults captured at initialization. It does not read the live channel, and
it does not write, dispatch, or recover.
"""

import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel, define_interactive_channel,
                           define_tool, define_workflow_channel)

from .fakes import PRINCIPAL, PROVIDER, FakeProtocol


def _tool(name):
    return define_tool(
        name=name, description=name, parameters={"type": "object"},
        execute=lambda _arguments: {"ok": True})


def _chat(*, model="prov/text", timeout_ms=30000, tools=("read", "search"),
          configuration=None):
    return define_interactive_channel(
        name="chat", version="1", model=model, instructions="Chat briefly.",
        sampling={"maxOutputTokens": 128},
        limits={"timeoutMs": timeout_ms}, tools=list(tools),
        delegation={
            "maxGeneration": 2, "maxChildren": 4,
            "targets": {
                "research": {"model": "prov/text", "instructions": "Look.",
                             "end": {"type": "object"}},
                "writer": {"model": "prov/text", "instructions": "Write.",
                           "end": {"type": "object"}},
            },
        },
        configuration=configuration)


def _declared_configuration():
    """One open surface whose private instruction text must not be returned."""
    return {
        "conversations": {
            "main": {
                "instructions": {
                    "review": {"label": "代码审查", "value": "PRIVATE_REVIEW"},
                    "plain": {"value": "PRIVATE_PLAIN"},
                },
                "model": ["prov/text", "prov/other"],
                "maxOutputTokens": {"min": 1, "max": 128},
                "tools": ["read"],
            },
            "delegate:research": {"model": ["prov/text"]},
        },
        "limits": {"timeoutMs": {"min": 1000, "max": 30000}},
        "delegation": {
            "maxGeneration": {"min": 0, "max": 2},
            "maxChildren": {"min": 1, "max": 4},
            "targets": ["research"],
        },
        "knowledge": {"directory": "/host/SKILLS",
                      "ids": ["software-engineer/archtecture"]},
    }


class SessionConfigurationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-configuration-")
        self.data_dir = Path(self.temp.name)
        self.server = None
        self.protocol = FakeProtocol()
        self.actions = []
        self.decisions = {}

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await self.server.close()
        finally:
            self.temp.cleanup()

    def authorize(self, access):
        self.actions.append(access)
        return self.decisions.get(access["action"], True)

    def make_server(self, channels):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=channels, providers=[PROVIDER],
            registered_tools=[_tool("read"), _tool("search")],
            protocol=self.protocol, authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server

    def create(self, channel):
        return self.server.create_session(
            channel=channel, session_id=str(uuid4()), principal=PRINCIPAL)

    def path(self, session_id, channel):
        return self.data_dir / channel / (session_id + ".jsonl")

    def test_closed_channel_has_empty_view(self):
        generation = define_generation_channel(
            name="gen", version="1", model="prov/text", instructions="Answer.")
        self.make_server([generation, _chat()])
        plain = self.create("gen")
        view = plain.configuration()
        self.assertEqual(view["options"], {})
        self.assertEqual(view["values"], {})
        self.assertNotIn("branchId", view)
        self.assertEqual(view["sessionId"], plain.session_id)
        self.assertEqual(view["commitSeq"], plain.journal.seq)
        saved = json.loads(self.path(plain.session_id, "gen")
                           .read_text(encoding="utf-8").splitlines()[0])
        record = next(change["value"] for change in saved["changes"]
                      if change["id"] == "session")
        self.assertNotIn("configuration", record)

        branched = self.create("chat")
        view = branched.configuration()
        self.assertEqual(view["options"], {})
        self.assertEqual(view["values"], {})
        self.assertEqual(view["branchId"],
                         branched.journal.records["current"]["branchId"])

    def test_declared_projection_hides_private_text(self):
        self.make_server([_chat(configuration=_declared_configuration())])
        session = self.create("chat")
        view = session.configuration()
        main = view["options"]["conversations"]["main"]
        self.assertEqual(main["instructions"], {
            "review": {"label": "代码审查"},
            "plain": {"label": "plain"},
        })
        self.assertEqual(main["model"], ["prov/text", "prov/other"])
        self.assertEqual(main["maxOutputTokens"], {"min": 1, "max": 128})
        self.assertEqual(main["tools"], ["read"])
        self.assertEqual(view["options"]["limits"],
                         {"timeoutMs": {"min": 1000, "max": 30000}})
        self.assertEqual(view["options"]["delegation"]["targets"], ["research"])
        self.assertEqual(view["options"]["knowledge"],
                         ["software-engineer/archtecture"])
        rendered = json.dumps(view, ensure_ascii=False)
        self.assertNotIn("PRIVATE_REVIEW", rendered)
        self.assertNotIn("PRIVATE_PLAIN", rendered)
        self.assertNotIn("/host/SKILLS", rendered)
        self.assertNotIn("directory", rendered)
        self.assertEqual(view["values"], {
            "conversations": {
                "main": {"model": "prov/text", "maxOutputTokens": 128,
                         "tools": ["read", "search"]},
                "delegate:research": {"model": "prov/text"},
            },
            "limits": {"timeoutMs": 30000},
            "delegation": {"maxGeneration": 2, "maxChildren": 4,
                           "targets": ["research", "writer"]},
            "knowledge": [],
        })

    async def test_defaults_stay_on_the_creation_snapshot(self):
        original = _declared_configuration()
        self.make_server([_chat(configuration=original)])
        session = self.create("chat")
        session_id = session.session_id
        first = session.configuration()
        original["conversations"]["main"]["model"] = ["prov/other"]
        original["limits"]["timeoutMs"] = {"min": 1000, "max": 10000}
        self.assertEqual(session.configuration()["values"], first["values"])

        await self.server.close()
        self.server = None
        other = {**PROVIDER, "models": [
            *PROVIDER["models"],
            {"id": "other", "contextTokens": 4096, "maxOutputTokens": 256}]}
        narrowed = _declared_configuration()
        narrowed["conversations"]["main"]["model"] = ["prov/other"]
        narrowed["limits"]["timeoutMs"] = {"min": 1000, "max": 10000}
        self.server = create_agent_server(
            data_dir=self.data_dir,
            channels=[_chat(model="prov/other", timeout_ms=10000,
                            configuration=narrowed)],
            providers=[other],
            registered_tools=[_tool("read"), _tool("search")],
            protocol=self.protocol, authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret")
        reopened = self.server.open_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        again = reopened.configuration()
        self.assertEqual(again["values"], first["values"])
        self.assertEqual(again["options"], first["options"])
        self.assertEqual(again["values"]["conversations"]["main"]["model"],
                         "prov/text")
        self.assertEqual(again["values"]["limits"]["timeoutMs"], 30000)

    def test_read_is_three_state_metadata_only(self):
        self.make_server([_chat(configuration=_declared_configuration())])
        session = self.create("chat")
        self.actions.clear()
        session.configuration()
        self.assertEqual(len(self.actions), 1)
        access = self.actions[0]
        self.assertEqual(set(access),
                         {"action", "channel", "sessionId", "principal"})
        self.assertEqual(access["action"], "read")
        self.assertEqual(access["sessionId"], session.session_id)

        self.decisions["read"] = False
        with self.assertRaises(ServiceError) as raised:
            session.configuration()
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("forbidden", 403))

        self.decisions["read"] = None
        with self.assertRaises(ServiceError) as raised:
            session.configuration()
        self.assertEqual(
            (raised.exception.code, raised.exception.status),
            ("authorization-unavailable", 503))

    def test_read_does_not_write_or_dispatch(self):
        self.make_server([_chat(configuration=_declared_configuration())])
        session = self.create("chat")
        before = self.path(session.session_id, "chat").read_bytes()
        seq = session.journal.seq
        session.configuration()
        self.assertEqual(self.path(session.session_id, "chat").read_bytes(),
                         before)
        self.assertEqual(session.journal.seq, seq)
        self.assertEqual(self.protocol.calls, 0)

    async def test_cold_open_returns_the_same_view(self):
        self.make_server([_chat(configuration=_declared_configuration())])
        session = self.create("chat")
        session_id = session.session_id
        first = session.configuration()
        await self.server.close()
        self.server = None
        self.make_server([_chat(configuration=_declared_configuration())])
        reopened = self.server.open_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        self.assertEqual(reopened.configuration(), first)

    def test_old_journal_without_snapshot_stays_closed(self):
        generation = define_generation_channel(
            name="gen", version="1", model="prov/text", instructions="Answer.",
            configuration={"conversations": {"generate": {
                "model": ["prov/text"],
                "instructions": {"review": {"label": "Review",
                                            "value": "PRIVATE"}},
            }}})
        # The live channel is open, but this journal predates the field.
        self.make_server([generation])
        session_id = str(uuid4())
        path = self.path(session_id, "gen")
        path.parent.mkdir(parents=True, exist_ok=True)
        record = {"sessionId": session_id, "channel": "gen",
                  "kind": "generation", "owner": PRINCIPAL,
                  "createdAt": "2026-01-01T00:00:00Z"}
        path.write_text(json.dumps(
            {"version": 1, "seq": 1, "changes": [
                {"id": "session", "value": record}]},
            ensure_ascii=False) + "\n", encoding="utf-8")
        opened = self.server.open_session(
            channel="gen", session_id=session_id, principal=PRINCIPAL)
        view = opened.configuration()
        self.assertEqual(view["options"], {})
        self.assertEqual(view["values"], {})
        self.assertNotIn("branchId", view)
        self.assertNotIn("PRIVATE", json.dumps(view))

    def test_unknown_declaration_field_is_rejected(self):
        with self.assertRaises(ServiceError) as raised:
            _chat(configuration={"conversations": {"main": {"role": "system"}}})
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("invalid-configuration", 400))
        with self.assertRaises(ServiceError) as raised:
            _chat(configuration={"conversations": {"missing": {
                "model": ["prov/text"]}}})
        self.assertEqual(raised.exception.code, "invalid-configuration")

    def test_workflow_selector_uses_its_own_host_model(self):
        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {"investigate": {
                "model": "prov/text", "instructions": "Look.",
                "sampling": {"maxOutputTokens": 64},
            }}},
            initial=lambda content=None: {"stage": 0},
            advance=lambda checkpoint, ctx: ctx.finish("done"),
            configuration={"conversations": {"investigate": {
                "model": ["prov/text"],
                "maxOutputTokens": {"min": 1, "max": 64},
                "instructions": {"brief": {"value": "PRIVATE_WF"}},
            }}},
        )
        self.make_server([channel])
        view = self.create("flow").configuration()
        self.assertEqual(
            view["options"]["conversations"]["investigate"]["instructions"],
            {"brief": {"label": "brief"}})
        self.assertEqual(view["values"]["conversations"]["investigate"],
                         {"model": "prov/text", "maxOutputTokens": 64})
        self.assertIn("branchId", view)
        self.assertNotIn("PRIVATE_WF", json.dumps(view))
