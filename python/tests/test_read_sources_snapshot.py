"""Original read sources: atomic creation and pure fixed-record interpretation."""

import copy
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel,
                           define_interactive_channel, define_loop_channel,
                           define_tool, define_workflow_channel)
from solaris_agent.records import tool_sources
from solaris_agent.storage import Journal
from solaris_agent.storage.journal import MAX_RECORD_BYTES

from .fakes import FakeProtocol, PRINCIPAL, PROVIDER

BUILTINS = {name: [] for name in (
    "end", "read_artifact", "recall", "search_tools", "conversation_create",
    "conversation_observe", "conversation_cancel", "conversation_message",
    "search_skills", "load_skill")}
END = {"type": "object"}


def tool(name, sources):
    def unexpected(*_args):
        raise AssertionError("source snapshot must not execute callbacks")

    return define_tool(name=name, description=name,
                       parameters={"type": "object"}, sources=sources,
                       parse=unexpected, execute=unexpected,
                       to_model=unexpected)


def delegation(names):
    return {"maxGeneration": 2, "maxChildren": 4, "targets": {
        "child": {"model": "prov/text", "instructions": "Child.",
                  "end": END, "tools": names}}}


class ReadSourcesTests(unittest.TestCase):
    def assert_error(self, records, code):
        with self.assertRaises(ServiceError) as raised:
            tool_sources(records, "selected")
        self.assertEqual((raised.exception.code, raised.exception.status),
                         (code, 503))

    def test_missing_unrecognized_and_declared_empty_are_distinct(self):
        self.assert_error({"session": {}}, "authorization-unavailable")
        records = {"session": {"toolSources": {
            "selected": ["original"], "empty": []}}}
        self.assertIsNone(tool_sources(records, "unrecognized"))
        self.assertEqual(tool_sources(records, "empty"), [])
        self.assertEqual(tool_sources(records, "selected"), ["original"])
        self.assertIsNone(tool_sources({"session": {"toolSources": {}}},
                                       "selected"))

    def test_every_entry_is_checked_even_when_requested_name_is_valid(self):
        bad_entries = [
            {"bad.name": []}, {"": []}, {"a" * 65: []}, {1: []},
            {"other": None}, {"other": "source"}, {"other": ("source",)},
            {"other": [""]}, {"other": [1]}, {"other": [False]},
            {"other": [{}]}, {"other": [["nested"]]},
            {"other": ["same", "same"]},
        ]
        for bad in bad_entries:
            with self.subTest(bad=bad):
                records = {"session": {"toolSources": {
                    "selected": ["valid"], **bad}}}
                self.assert_error(records, "corrupt-session")
                with self.assertRaises(ServiceError):
                    tool_sources(records, "unrecognized")

    def test_bad_session_and_present_invalid_field_are_corruption(self):
        for records in (None, [], {}, {"session": None}, {"session": []},
                        {"session": "bad"}):
            with self.subTest(records=records):
                self.assert_error(records, "corrupt-session")
        for value in (None, [], "bad", 0):
            with self.subTest(value=value):
                self.assert_error({"session": {"toolSources": value}},
                                  "corrupt-session")

    def test_legal_names_and_sources_are_copied_without_normalizing(self):
        records = {"session": {"toolSources": {
            "0_valid-Name": ["source", "源", " "], "a" * 64: []}}}
        before = copy.deepcopy(records)
        selected = tool_sources(records, "0_valid-Name")
        selected.append("caller edit")
        selected[0] = "changed"
        self.assertEqual(records, before)
        self.assertEqual(tool_sources(records, "0_valid-Name"),
                         ["source", "源", " "])
        self.assertEqual(tool_sources(records, "a" * 64), [])


class ReadSourcesCreationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-read-sources-")
        self.directory = Path(self.temp.name)
        self.servers = []
        self.protocols = []

    async def asyncTearDown(self):
        for server in self.servers:
            await server.close()
        self.temp.cleanup()

    def server(self, channel, tools, *, directory=None):
        protocol = FakeProtocol()

        def unexpected_credential(*_args):
            raise AssertionError("source snapshot must not resolve credentials")

        server = create_agent_server(
            data_dir=directory or self.directory, channels=[channel],
            providers=[PROVIDER], registered_tools=tools, protocol=protocol,
            authorize=lambda _access: True,
            resolve_credential=unexpected_credential)
        self.servers.append(server)
        self.protocols.append(protocol)
        return server

    def create(self, server, name, session_id=None):
        return server.create_session(channel=name,
                                     session_id=session_id or str(uuid4()),
                                     principal=PRINCIPAL)

    def assert_initial(self, session, expected):
        self.assertEqual(session._journal.seq, 1)
        rows = [json.loads(line) for line in
                session._journal.path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(len(rows), 1)
        record = next(change["value"] for change in rows[0]["changes"]
                      if change["id"] == "session")
        self.assertEqual(record["toolSources"], {**BUILTINS, **expected})
        self.assertEqual(session._journal.snapshot()["session"]["toolSources"],
                         record["toolSources"])
        self.assertTrue(all(protocol.calls == 0 for protocol in self.protocols))
        return rows[0]

    async def test_interactive_main_and_child_selected_sources_in_initial_batch(self):
        main = tool("main", ["main-source"])
        child = tool("child", ["child-source", "shared"])
        empty = tool("empty", [])
        unused = tool("unused", ["must-not-persist"])
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["main", "empty", "child"],
            delegation=delegation(["child", "main"]))
        server = self.server(channel, [main, child, empty, unused])
        session = self.create(server, "chat")
        row = self.assert_initial(session, {
            "main": ["main-source"], "child": ["child-source", "shared"],
            "empty": []})
        self.assertIn("conversation:main", {item["id"] for item in row["changes"]})
        main.sources.append("later")
        self.assertEqual(tool_sources(session._journal.records, "main"),
                         ["main-source"])
        self.assertIsNone(tool_sources(session._journal.records, "unused"))
        self.assertIs(self.create(server, "chat", session.session_id), session)
        self.assertEqual(session._journal.seq, 1)

    async def test_workflow_and_loop_union_all_configurations_and_targets(self):
        tools = [tool("probe", ["research"]), tool("direct", ["direct-source"]),
                 tool("child", ["delegated"]), tool("unused", ["excluded"])]
        for kind, factory in (("workflow", define_workflow_channel),
                              ("loop", define_loop_channel)):
            with self.subTest(kind=kind):
                options = {"interval_ms": 3600000} if kind == "loop" else {}
                channel = factory(
                    name="flow", version="1", initial=lambda content: content,
                    advance=lambda _state, _ctx: None,
                    execute={"configurations": {
                        "investigate": {"model": "prov/text", "instructions": "Probe.",
                                        "end": END, "tools": ["probe"]},
                        "direct": {"model": "prov/text", "instructions": "Direct.",
                                   "tools": ["direct", "probe"]}}},
                    delegation=delegation(["child"]), **options)
                server = self.server(channel, tools, directory=self.directory / kind)
                self.assert_initial(self.create(server, "flow"), {
                    "probe": ["research"], "direct": ["direct-source"],
                    "child": ["delegated"]})

    async def test_generation_only_persists_reserved_tools(self):
        channel = define_generation_channel(
            name="gen", version="1", model="prov/text", instructions="Answer.")
        server = self.server(channel, [tool("unused", ["excluded"])])
        self.assert_initial(self.create(server, "gen"), {})

    async def test_cold_open_keeps_removed_tool_and_changed_sources_without_writes(self):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["removed", "changed"])
        server = self.server(channel, [tool("removed", ["old-removed"]),
                                       tool("changed", ["old-changed"])])
        session = self.create(server, "chat")
        original = session._journal.snapshot()["session"]["toolSources"]
        path, session_id = session._journal.path, session.session_id
        await server.close()
        before = path.read_bytes()
        replacement = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="New.",
            tools=["changed"])
        cold = self.create(self.server(replacement, [tool("changed", ["new"])]),
                           "chat", session_id)
        self.assertEqual(cold._journal.snapshot()["session"]["toolSources"], original)
        for name in ("removed", "changed"):
            self.assertEqual(tool_sources(cold._journal.snapshot(), name),
                             original[name])
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(cold._journal.seq, 1)
        self.assertTrue(all(protocol.calls == 0 for protocol in self.protocols))

    async def test_cold_open_does_not_supplement_missing_snapshot(self):
        channel = define_generation_channel(
            name="gen", version="1", model="prov/text", instructions="Answer.")
        server = self.server(channel, [])
        session = self.create(server, "gen")
        legacy = dict(session._journal.records["session"])
        del legacy["toolSources"]
        session._journal.append([{"id": "session", "value": legacy}])
        path, session_id = session._journal.path, session.session_id
        await server.close()
        before = path.read_bytes()
        cold = self.create(self.server(channel, []), "gen", session_id)
        self.assertNotIn("toolSources", cold._journal.records["session"])
        with self.assertRaises(ServiceError) as raised:
            tool_sources(cold._journal.snapshot(), "end")
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("authorization-unavailable", 503))
        self.assertEqual(path.read_bytes(), before)

    async def test_real_journal_size_rejection_is_zero_fact_and_retry_succeeds(self):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["selected"])
        server = self.server(channel, [tool("selected", ["x" * MAX_RECORD_BYTES])])
        session_id = str(uuid4())
        with self.assertRaises(ServiceError) as raised:
            self.create(server, "chat", session_id)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("record-too-large", 413))
        self.assertEqual(server._sessions, {})
        path = self.directory / "chat" / (session_id + ".jsonl")
        self.assertEqual(path.read_bytes(), b"")
        journal = Journal(path)
        try:
            self.assertEqual(journal.seq, 0)
            self.assertEqual(journal.snapshot(), {})
            self.assertEqual(journal.records, {})
        finally:
            journal.close()
        await server.close()
        smaller = self.server(channel, [tool("selected", ["small"])])
        session = self.create(smaller, "chat", session_id)
        self.assert_initial(session, {"selected": ["small"]})
        self.assertEqual(list(smaller._sessions.values()), [session])
