"""Session configuration GET view (D1).

The public read is `Session.configuration()` with no argument. It projects
the declaration frozen into the creation record: instruction presets keep
only `label`, knowledge keeps only ids, and missing selections are the host
defaults captured at initialization. It does not read the live channel, and
it does not write, dispatch, or recover.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel, define_interactive_channel,
                           define_tool, define_workflow_channel)

from .fakes import PRINCIPAL, PROVIDER, FakeProtocol, PendingProtocol

_SKILL_BODY = "ARCH_SKILL_PRIVATE"
_SKILL_ROOT = Path(tempfile.mkdtemp(prefix="solaris-config-skills-"))
(_SKILL_ROOT / "software-engineer" / "archtecture").mkdir(parents=True)
(_SKILL_ROOT / "software-engineer" / "archtecture" / "SKILL.md").write_text(
    _SKILL_BODY, encoding="utf-8")


def _rich_provider():
    """Catalog where one declared model cannot carry the host output cap."""
    return {**PROVIDER, "models": [
        *PROVIDER["models"],
        {"id": "other", "contextTokens": 8192, "maxOutputTokens": 64},
    ]}


def _selection():
    """One full explicit layer. `prov/other` fits only with a lower output."""
    return {
        "conversations": {"main": {
            "instructions": "review",
            "model": "prov/other",
            "maxOutputTokens": 32,
            "tools": ["read"],
        }},
        "limits": {"timeoutMs": 2000},
        "knowledge": ["software-engineer/archtecture"],
    }


def _tool(name):
    return define_tool(
        name=name, description=name, parameters={"type": "object"},
        execute=lambda _arguments: {"ok": True})


def _chat(*, model="prov/text", timeout_ms=30000, tools=("read", "search"),
          configuration=None, instructions="Chat briefly."):
    return define_interactive_channel(
        name="chat", version="1", model=model, instructions=instructions,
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
        "knowledge": {"directory": str(_SKILL_ROOT),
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
        self.model_decisions = {}
        self.on_authorize = None

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await self.server.close()
        finally:
            self.temp.cleanup()

    def authorize(self, access):
        self.actions.append(access)
        if self.on_authorize is not None:
            self.on_authorize(access)
        model = access.get("model")
        if model is not None and model in self.model_decisions:
            return self.model_decisions[model]
        return self.decisions.get(access["action"], True)

    def make_server(self, channels, providers=None):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=channels,
            providers=providers if providers is not None else [PROVIDER],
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
        self.assertEqual(view["commitSeq"], plain._journal.seq)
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
                         branched._journal.records["current"]["branchId"])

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
        self.assertNotIn(str(_SKILL_ROOT), rendered)
        self.assertNotIn(_SKILL_BODY, rendered)
        self.assertNotIn("/host/SKILLS", rendered)
        self.assertNotIn("directory", rendered)
        saved = self.path(session.session_id, "chat").read_bytes()
        self.assertNotIn(_SKILL_BODY.encode(), saved)
        self.assertNotIn(str(_SKILL_ROOT).encode(), saved)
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
        seq = session._journal.seq
        session.configuration()
        self.assertEqual(self.path(session.session_id, "chat").read_bytes(),
                         before)
        self.assertEqual(session._journal.seq, seq)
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

    def _declared(self):
        self.make_server(
            [_chat(configuration=_declared_configuration())],
            providers=[_rich_provider()])
        return self.create("chat")

    def _lines(self, session, channel="chat"):
        return self.path(session.session_id, channel).read_text(
            encoding="utf-8").splitlines()

    def _last_batch(self, session, channel="chat"):
        return json.loads(self._lines(session, channel)[-1])

    def _business(self, session):
        kept = ("request:", "input:", "turn:", "message:", "attempt:",
                "call:")
        return {key: value for key, value in session._journal.records.items()
                if key.startswith(kept)}

    def test_put_replaces_the_explicit_layer_in_one_batch(self):
        session = self._declared()
        before = session.configuration()
        branch_id = before["branchId"]
        head = session._journal.records["current"]["head"]
        lines = len(self._lines(session))
        self.actions.clear()
        view = session.configure(_selection(), branch_id=branch_id)
        self.assertEqual(view["values"]["conversations"]["main"], {
            "model": "prov/other", "maxOutputTokens": 32, "tools": ["read"],
            "instructions": "review"})
        self.assertEqual(view["values"]["limits"]["timeoutMs"], 2000)
        self.assertEqual(view["values"]["knowledge"],
                         ["software-engineer/archtecture"])
        self.assertEqual(view["values"]["delegation"],
                         before["values"]["delegation"])
        self.assertEqual(
            view["values"]["conversations"]["delegate:research"],
            before["values"]["conversations"]["delegate:research"])
        self.assertEqual(view["options"], before["options"])
        self.assertEqual(view["branchId"], branch_id)
        self.assertEqual(view["commitSeq"], session._journal.seq)
        self.assertEqual(len(self._lines(session)), lines + 1)
        batch = self._last_batch(session)
        stored = next(change["value"] for change in batch["changes"]
                      if change["id"] == "configuration")
        self.assertEqual(stored, _selection())
        self.assertNotEqual(session._journal.records["current"]["head"], head)
        self.assertEqual(session._journal.records["current"]["branchId"],
                         branch_id)
        self.assertEqual(len(session._journal.versions("binding")), 1)
        self.assertEqual(self.protocol.calls, 0)
        self.assertEqual(session._inputs, {})
        self.assertEqual(
            [(item["action"], item.get("model"), item.get("sources"))
             for item in self.actions],
            [("configure", None, None),
             ("configure", "prov/other", None),
             ("configure", None, ["skill:software-engineer/archtecture"])])
        self.assertTrue(all("tool" not in item for item in self.actions))

    async def test_put_survives_cold_open(self):
        session = self._declared()
        branch_id = session.configuration()["branchId"]
        view = session.configure(_selection(), branch_id=branch_id)
        session_id = session.session_id
        await self.server.close()
        self.server = None
        self.make_server(
            [_chat(configuration=_declared_configuration())],
            providers=[_rich_provider()])
        reopened = self.server.open_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        self.assertEqual(reopened.configuration(), view)

    def test_empty_values_restore_host_defaults(self):
        session = self._declared()
        defaults = session.configuration()
        branch_id = defaults["branchId"]
        session.configure(_selection(), branch_id=branch_id)
        lines = len(self._lines(session))
        restored = session.configure({}, branch_id=branch_id)
        self.assertEqual(restored["values"], defaults["values"])
        self.assertEqual(restored["options"], defaults["options"])
        self.assertEqual(len(self._lines(session)), lines + 1)
        stored = next(change["value"]
                      for change in self._last_batch(session)["changes"]
                      if change["id"] == "configuration")
        self.assertEqual(stored, {})

    def test_shape_failures_write_nothing(self):
        session = self._declared()
        branch_id = session.configuration()["branchId"]
        rejected = (
            {"role": "system"},
            {"conversations": {"main": {"role": "system"}}},
            {"conversations": {"main": {"tools": ["read", "read"]}}},
            {"limits": {"timeoutMs": None}},
            {"conversations": {"missing": {"model": "prov/text"}}},
            {"conversations": {"main": {"model": "prov/absent"}}},
            {"limits": {"timeoutMs": True}},
            {"limits": {"timeoutMs": 0}},
            {"conversations": {"main": {"model": "prov/other"}}},
            {"knowledge": ["software-engineer/archtecture",
                           "software-engineer/archtecture"]},
        )
        before = self.path(session.session_id, "chat").read_bytes()
        for values in rejected:
            with self.subTest(values=values):
                self.actions.clear()
                with self.assertRaises(ServiceError) as raised:
                    session.configure(values, branch_id=branch_id)
                self.assertEqual(
                    (raised.exception.code, raised.exception.status),
                    ("invalid-configuration", 400))
                self.assertEqual(
                    self.path(session.session_id, "chat").read_bytes(), before)
                self.assertEqual(self.actions, [])

    def test_configure_permission_is_three_state(self):
        session = self._declared()
        branch_id = session.configuration()["branchId"]
        before = self.path(session.session_id, "chat").read_bytes()
        for decision, code, status in (
                (False, "forbidden", 403),
                (None, "authorization-unavailable", 503)):
            self.decisions["configure"] = decision
            self.actions.clear()
            with self.assertRaises(ServiceError) as raised:
                session.configure(_selection(), branch_id=branch_id)
            self.assertEqual((raised.exception.code, raised.exception.status),
                             (code, status))
            self.assertEqual(
                self.path(session.session_id, "chat").read_bytes(), before)
            self.assertEqual([item.get("model") for item in self.actions],
                             [None])
        # 形状通过后才问 configure;拒绝必须抢在缺 branchId 之前。
        self.decisions["configure"] = False
        self.actions.clear()
        with self.assertRaises(ServiceError) as raised:
            session.configure(_selection())
        self.assertEqual(raised.exception.code, "forbidden")
        self.assertEqual(self.actions[0]["action"], "configure")
        self.assertEqual(
            self.path(session.session_id, "chat").read_bytes(), before)
        self.decisions.pop("configure")

    def test_branch_is_required_and_current(self):
        session = self._declared()
        branch_id = session.configuration()["branchId"]
        before = self.path(session.session_id, "chat").read_bytes()
        for value, code, status in (
                (None, "invalid-branch-id", 400),
                ("", "invalid-branch-id", 400),
                (1, "invalid-branch-id", 400),
                ("expired-branch", "stale-branch", 409)):
            kwargs = {} if value is None else {"branch_id": value}
            self.actions.clear()
            with self.assertRaises(ServiceError) as raised:
                session.configure(_selection(), **kwargs)
            self.assertEqual((raised.exception.code, raised.exception.status),
                             (code, status))
            self.assertEqual(self.actions[0]["action"], "configure")
            self.assertNotIn("model", self.actions[0])
        self.assertEqual(
            self.path(session.session_id, "chat").read_bytes(), before)

    def test_generation_configure_has_no_branch(self):
        generation = define_generation_channel(
            name="gen", version="1", model="prov/text", instructions="Answer.",
            sampling={"maxOutputTokens": 64},
            configuration={"conversations": {"generate": {
                "model": ["prov/text"],
                "maxOutputTokens": {"min": 1, "max": 64},
            }}})
        self.make_server([generation], providers=[_rich_provider()])
        plain = self.create("gen")
        view = plain.configure(
            {"conversations": {"generate": {"maxOutputTokens": 16}}})
        self.assertNotIn("branchId", view)
        self.assertEqual(view["values"]["conversations"]["generate"],
                         {"model": "prov/text", "maxOutputTokens": 16})
        self.assertEqual(
            [change["id"] for change in self._last_batch(plain, "gen")["changes"]],
            ["configuration"])
        lines = len(self._lines(plain, "gen"))
        with self.assertRaises(ServiceError) as raised:
            plain.configure({}, branch_id="nope")
        self.assertEqual(
            (raised.exception.code, raised.exception.status),
            ("unsupported-capability", 400))
        self.assertEqual(len(self._lines(plain, "gen")), lines)

    def test_same_explicit_layer_does_not_append(self):
        session = self._declared()
        branch_id = session.configuration()["branchId"]
        session.configure(_selection(), branch_id=branch_id)
        seq = session._journal.seq
        before = self.path(session.session_id, "chat").read_bytes()
        calls = self.protocol.calls
        self.actions.clear()
        again = session.configure(
            json.loads(json.dumps(_selection())), branch_id=branch_id)
        self.assertEqual(again["values"]["conversations"]["main"]["model"],
                         "prov/other")
        self.assertEqual(session._journal.seq, seq)
        self.assertEqual(
            self.path(session.session_id, "chat").read_bytes(), before)
        self.assertEqual(self.protocol.calls, calls)
        self.assertEqual(self.actions[0]["action"], "configure")

    def test_selected_model_without_permission_writes_nothing(self):
        session = self._declared()
        branch_id = session.configuration()["branchId"]
        before = self.path(session.session_id, "chat").read_bytes()
        for decision, code, status in (
                (False, "forbidden", 403),
                (None, "authorization-unavailable", 503)):
            self.model_decisions["prov/other"] = decision
            self.actions.clear()
            with self.assertRaises(ServiceError) as raised:
                session.configure(_selection(), branch_id=branch_id)
            self.assertEqual((raised.exception.code, raised.exception.status),
                             (code, status))
            self.assertEqual(
                self.path(session.session_id, "chat").read_bytes(), before)
            models = [item.get("model") for item in self.actions]
            self.assertEqual(models, [None, "prov/other"])
            self.assertTrue(all("tool" not in item for item in self.actions))
        self.model_decisions.pop("prov/other")

    async def test_rebind_clears_the_explicit_layer(self):
        session = self._declared()
        defaults = session.configuration()["values"]
        branch_id = session.configuration()["branchId"]
        session.configure(_selection(), branch_id=branch_id)
        session_id = session.session_id
        await self.server.close()
        self.server = None
        self.server = create_agent_server(
            data_dir=self.data_dir,
            channels=[_chat(instructions="Chat v2.",
                            configuration=_declared_configuration())],
            providers=[_rich_provider()],
            registered_tools=[_tool("read"), _tool("search")],
            protocol=self.protocol, authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret")
        session = self.server.open_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        self.assertFalse(session.view()["implementation"]["compatible"])
        self.assertEqual(
            session.configuration()["values"]["conversations"]["main"]["model"],
            "prov/other")
        head = session.view()["branch"]
        available = session.view()["implementation"]["availableHash"]
        self.server.rebind_session(
            channel="chat", session_id=session_id, expected_head=head,
            implementation_hash=available)
        self.assertEqual(session.view()["branch"], head)
        self.assertEqual(session.configuration()["values"], defaults)
        self.assertEqual(session._journal.records["configuration"], {})
        batch = self._last_batch(session)
        ids = [change["id"] for change in batch["changes"]]
        self.assertIn("binding", ids)
        self.assertIn("configuration", ids)
        self.assertEqual(
            next(change["value"] for change in batch["changes"]
                 if change["id"] == "configuration"),
            {})
        binding = next(change["value"] for change in batch["changes"]
                       if change["id"] == "binding")
        self.assertNotIn("values", binding)

    def test_two_puts_on_one_head_let_only_one_commit(self):
        session = self._declared()
        branch_id = session.configuration()["branchId"]
        head = session._journal.records["current"]["head"]
        seq = session._journal.seq
        state = {"done": False, "inner": None, "error": None}

        def hook(access):
            if access.get("model") != "prov/other" or state["done"]:
                return
            state["done"] = True
            try:
                state["inner"] = session.configure(
                    {"limits": {"timeoutMs": 1500}}, branch_id=branch_id)
            except ServiceError as error:
                state["error"] = error

        self.on_authorize = hook
        with self.assertRaises(ServiceError) as raised:
            session.configure(
                {"conversations": {"main": {"model": "prov/other",
                                            "maxOutputTokens": 32}}},
                branch_id=branch_id)
        self.on_authorize = None
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("stale-branch", 409))
        self.assertIsNone(state["error"])
        self.assertEqual(state["inner"]["values"]["limits"]["timeoutMs"], 1500)
        self.assertEqual(
            state["inner"]["values"]["conversations"]["main"]["model"],
            "prov/text")
        self.assertEqual(session._journal.seq, seq + 1)
        self.assertNotEqual(session._journal.records["current"]["head"], head)
        self.assertEqual(session._journal.records["configuration"],
                         {"limits": {"timeoutMs": 1500}})
        self.assertEqual(self.protocol.calls, 0)

    async def test_configure_does_not_touch_a_running_turn(self):
        self.protocol = PendingProtocol()
        session = self._declared()
        owner = await session.submit(request_id="running", content="question")
        await asyncio.wait_for(self.protocol.started.wait(), 2)
        await session.submit(request_id="queued", content="later")
        branch_id = session.configuration()["branchId"]
        frozen = self._business(session)
        view = session.configure(
            {"limits": {"timeoutMs": 1500}}, branch_id=branch_id)
        self.assertEqual(view["values"]["limits"]["timeoutMs"], 1500)
        self.assertEqual(self._business(session), frozen)
        self.assertEqual(session._journal.records["input:queued"]["status"],
                         "queued")
        self.assertFalse(self.protocol.cancelled)
        self.assertEqual(self.protocol.calls, 1)
        self.protocol.release.set()
        self.assertEqual(await owner.wait(),
                         {"status": "completed", "output": "late"})
