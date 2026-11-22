"""Host-declared skill discovery: snapshot, catalog disclosure, exact load and
source closure.

The cases mirror the accepted TypeScript wave (`test/discover-load-skills.test.ts`)
one for one: declaration and scan rejections, the union snapshot, public-view
and input freezing, small-catalog listing with exact loads, large-catalog
search with next-answer loads, the receipt byte boundary, indistinguishable
denials, cold opens, the compaction replacement's frozen disclosure, a later
denial's zero-delivery rule, and the reserved names. The recovery wave adds
the committed search and load evidence pairings, the historical namesake, the
skill barrier's stop shapes, and the rebind zero-rescan rule.
"""

import asyncio
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel,
                           define_interactive_channel, define_tool,
                           define_workflow_channel)
from solaris_agent.core.context.compaction import HEADINGS
from solaris_agent.core.tool.skill_tools import (LOAD_SKILL_SPEC,
                                                 declares_skill_load)

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import text_result, tool_result
from .test_compaction_trigger import ScriptedProtocol

BODY = "SKILLBODY_PLAIN_7f3a"
HOST_DESCRIPTION = "宿主写的说明"
HOST_WHEN = "宿主写的时机"
SHORT_SUMMARY = "\n".join(f"{heading}\n无记录" for heading in HEADINGS)

#: The receipt shape recovery pairs: search `{items}` with whole entries.
PLANTED_SEARCH = {"items": [{"id": "planted-hit", "description": "不是目录",
                             "whenToUse": "恢复专用"}]}
COMMITTED_BODY = "COMMITTED_BODY_NOT_SNAPSHOT"
SIBLING_BODY = "SIBLING_BODY_NOT_BORROWED"


def _large_catalog(root, guide_body=BODY):
    _write(root, "guide", guide_body)
    _write(root, "guide-extra", "EXTRA_BODY")
    for name in ("alpha", "beta", "gamma", "delta"):
        _write(root, name, f"{name}-body")
    return _channel(root, {
        "directory": str(root),
        "entries": [_entry("guide"), _entry("guide-extra"), _entry("alpha"),
                    _entry("beta"), _entry("gamma"), _entry("delta")],
        "catalogBudgetTokens": 250})


def _journal_file(directory):
    """The one session journal inside a frozen volume."""
    return next((directory / "chat").glob("*.jsonl"))


def _patch_journal(directory, visit):
    """Rewrite committed values in place, the crash shape the live batch
    never publishes. `visit` sees each change id and its dict value."""
    path = _journal_file(directory)
    rewritten = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line:
            continue
        row = json.loads(line)
        for change in row.get("changes") or []:
            if isinstance(change.get("value"), dict):
                visit(change.get("id"), change["value"])
        rewritten.append(json.dumps(row, ensure_ascii=False,
                                    separators=(",", ":")))
    path.write_text("\n".join(rewritten) + "\n", encoding="utf-8")


def _mutate_snapshot(directory):
    """Point every snapshot body at a marker no honest read may deliver."""
    path = _journal_file(directory)
    snapshot = path.with_name(path.stem + ".skills")
    catalog = json.loads(snapshot.read_text("utf-8"))
    for skill_id in catalog.get("bodies", {}):
        catalog["bodies"][skill_id] = "MUTATED_SNAPSHOT"
    snapshot.write_text(json.dumps(catalog, ensure_ascii=False,
                                   separators=(",", ":")), encoding="utf-8")


def _compact(value):
    """The receipt encoding recovery and the live batch share."""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


async def _until(predicate, timeout=10.0):
    """Wait for a committed state the batch reaches asynchronously."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("expected committed state was not reached")
        await asyncio.sleep(0.002)


def _write(root, relative, text):
    directory = root.joinpath(*relative.split("/"))
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "SKILL.md").write_text(text, encoding="utf-8")


def _entry(skill_id, description=HOST_DESCRIPTION, when_to_use=HOST_WHEN):
    return {"id": skill_id, "description": description, "whenToUse": when_to_use}


def _declaration(root, discoverable, knowledge_ids=None):
    declared = {"discoverableSkills": discoverable}
    if knowledge_ids is not None:
        declared["knowledge"] = {"directory": str(root), "ids": list(knowledge_ids)}
    return declared


def _channel(root, discoverable, knowledge_ids=None):
    return define_interactive_channel(
        name="chat", version="1", model="prov/text", instructions="Chat briefly.",
        sampling={"maxOutputTokens": 32},
        configuration=_declaration(root, discoverable, knowledge_ids))


def _names_of(request):
    return [spec["name"] for spec in request["payload"].get("tools") or []]


def _text_of(request):
    return json.dumps(request["payload"]["messages"], ensure_ascii=False)


def _skill(id, name, arguments):
    return (name, json.dumps(arguments, ensure_ascii=False))


class DiscoverLoadSkillsTests(unittest.IsolatedAsyncioTestCase):
    """Shared harness: one temporary volume per test, servers closed after."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-discover-")
        self.temp = Path(self._temp.name)
        self.data_dir = self.temp / "data"
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _open(self, defined, protocol=None, decisions=None, provider=None):
        actions = []

        def authorize(access):
            actions.append(access)
            if (access.get("action") == "read" and access.get("sources")
                    and decisions is not None):
                key = json.dumps(access["sources"], ensure_ascii=False)
                if key in decisions:
                    return decisions[key]
            return True

        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[defined],
            providers=[provider or PROVIDER], authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol or ScriptedProtocol(["ok"]))
        return actions

    def _create(self):
        return self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)

    def _records(self, session, prefix):
        return [value for key, value in session._journal.records.items()
                if key.startswith(prefix) and isinstance(value, dict)]

    def _input_selection(self, session, request_id):
        saved = session._journal.records.get("input:" + request_id) or {}
        return saved.get("selection") or {}

    def _snapshot_file(self, session):
        return self.data_dir / "chat" / (session.session_id + ".skills")

    def _requests(self, protocol):
        return protocol.requests

    def _journal_bytes(self, session):
        return (self.data_dir / "chat" / (session.session_id + ".jsonl")).read_bytes()


class DeclarationTests(DiscoverLoadSkillsTests):
    async def test_declaration_rejects_a_bad_discoverable_catalog(self):
        root = self.temp / "skills"
        _write(root, "doc", BODY)
        bad = [
            {"directory": str(root), "entries": [_entry("doc"), _entry("doc")]},
            {"directory": str(root), "entries": [_entry("doc", "   ")]},
            {"directory": str(root), "entries": [{**_entry("doc"), "extra": True}]},
            {"directory": str(root), "entries": [_entry("doc")],
             "catalogBudgetTokens": 0},
        ]
        for discoverable in bad:
            with self.assertRaises(ServiceError) as raised:
                _channel(root, discoverable)
            self.assertEqual(raised.exception.code, "invalid-configuration")
        with self.assertRaises(ServiceError) as raised:
            _channel(root, {"directory": str(root), "entries": [_entry("doc")]},
                     knowledge_ids=["doc"])
        self.assertEqual(raised.exception.code, "invalid-configuration")

    async def test_scan_rejects_mismatched_id_symlink_and_second_directory(self):
        root = self.temp / "skills"
        _write(root, "doc", BODY)
        (root / "alias").symlink_to(root / "doc", target_is_directory=True)
        self._open(_channel(root, {"directory": str(root),
                                   "entries": [_entry("Doc")]}))
        with self.assertRaises(ServiceError) as raised:
            self._create()
        self.assertEqual(raised.exception.code, "invalid-configuration")
        await self.server.close()
        self.server = None
        linked = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat briefly.",
            sampling={"maxOutputTokens": 32},
            configuration={"discoverableSkills": {"directory": str(root),
                                                  "entries": [_entry("alias")]}})
        self._open(linked)
        with self.assertRaises(ServiceError) as raised:
            self._create()
        self.assertEqual(raised.exception.code, "invalid-configuration")


class SnapshotTests(DiscoverLoadSkillsTests):
    async def test_discover_only_and_overlapping_knowledge_share_one_snapshot(self):
        root = self.temp / "skills"
        _write(root, "guide", f"# 标题\n{BODY}")
        _write(root, "other", "OTHER_BODY")
        self._open(_channel(root, {"entries": [_entry("guide"), _entry("other")]},
                            knowledge_ids=["guide"]))
        session = self._create()
        view = session.configuration()
        self.assertEqual(view["options"]["knowledge"], ["guide"])
        self.assertEqual(view["options"]["discoverableSkills"], ["guide", "other"])
        rendered = json.dumps(view, ensure_ascii=False)
        self.assertNotIn(BODY, rendered)
        self.assertNotIn(str(root), rendered)
        snapshot = json.loads(self._snapshot_file(session).read_text("utf-8"))
        self.assertEqual(snapshot["bodies"]["guide"], f"# 标题\n{BODY}")
        self.assertEqual(snapshot["bodies"]["other"], "OTHER_BODY")
        self.assertEqual(len(snapshot["bodies"]), 2)
        branch_id = view["branchId"]
        with self.assertRaises(ServiceError) as raised:
            session.configure({"knowledge": ["other"]}, branch_id=branch_id)
        self.assertEqual(raised.exception.code, "invalid-configuration")

    async def test_cold_open_keeps_snapshot_and_damage_is_not_repaired(self):
        root = self.temp / "skills"
        _write(root, "doc", BODY)
        self._open(_channel(root, {"directory": str(root), "entries": [_entry("doc")]}))
        session = self._create()
        session_id = session.session_id
        _write(root, "doc", "CHANGED_BODY")
        await self.server.close()
        self.server = None
        protocol = ScriptedProtocol([tool_result(_skill("exact", "load_skill",
                                                        {"id": "doc"})),
                                     text_result("done")])
        self._open(_channel(root, {"directory": str(root),
                                   "entries": [_entry("doc")]}), protocol)
        restored = self.server.open_session(channel="chat", session_id=session_id,
                                            principal=PRINCIPAL)
        self.assertEqual((await (await restored.submit(
            request_id="kept", content="question")).wait())["status"], "completed")
        loaded = next(record for record in self._records(restored, "call:")
                      if record["name"] == "load_skill")
        self.assertIn(BODY, json.dumps(loaded, ensure_ascii=False))
        self.assertNotIn("CHANGED_BODY", json.dumps(loaded, ensure_ascii=False))
        fresh = self._create()
        await self.server.close()
        self.server = None
        protocol = ScriptedProtocol([tool_result(_skill("exact", "load_skill",
                                                        {"id": "doc"})),
                                     text_result("done")])
        self._open(_channel(root, {"directory": str(root),
                                   "entries": [_entry("doc")]}), protocol)
        created = self.server.open_session(channel="chat",
                                           session_id=fresh.session_id,
                                           principal=PRINCIPAL)
        self.assertEqual((await (await created.submit(
            request_id="new", content="question")).wait())["status"], "completed")
        self.assertIn("CHANGED_BODY",
                      json.dumps(self._records(created, "call:"), ensure_ascii=False))
        broken = self._snapshot_file(created)
        broken.write_text(json.dumps(
            {"version": 1, "catalogBudgetTokens": 512, "bodies": {},
             "discoverable": [_entry("doc")]}), encoding="utf-8")
        await self.server.close()
        self.server = None
        self._open(_channel(root, {"directory": str(root),
                                   "entries": [_entry("doc")]}))
        with self.assertRaises(ServiceError) as raised:
            self.server.open_session(channel="chat", session_id=created.session_id,
                                     principal=PRINCIPAL)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("corrupt-session", 503))


class DisclosureTests(DiscoverLoadSkillsTests):
    async def test_explicit_empty_disables_discovery_and_omit_restores_default(self):
        root = self.temp / "skills"
        _write(root, "doc", BODY)
        protocol = ScriptedProtocol([text_result("one"), text_result("two"),
                                     text_result("three")])
        self._open(_channel(root, {"directory": str(root), "entries": [_entry("doc")]}),
                   protocol)
        session = self._create()
        branch_id = session.configuration()["branchId"]
        self.assertEqual(await (await session.submit(
            request_id="first", content="question")).wait(),
            {"status": "completed", "output": "one"})
        self.assertEqual(self._input_selection(session, "first")
                         ["discoverableSkills"], ["doc"])
        self.assertIn("load_skill", _names_of(self._requests(protocol)[0]))
        self.assertIn(HOST_DESCRIPTION, _text_of(self._requests(protocol)[0]))
        self.assertNotIn(BODY, _text_of(self._requests(protocol)[0]))
        session.configure({"discoverableSkills": []}, branch_id=branch_id)
        self.assertEqual(self._input_selection(session, "first")
                         ["discoverableSkills"], ["doc"])
        self.assertEqual(await (await session.submit(
            request_id="second", content="question")).wait(),
            {"status": "completed", "output": "two"})
        self.assertEqual(self._input_selection(session, "second")
                         ["discoverableSkills"], [])
        self.assertNotIn("load_skill", _names_of(self._requests(protocol)[1]))
        self.assertNotIn("search_skills", _names_of(self._requests(protocol)[1]))
        session.configure({}, branch_id=branch_id)
        self.assertEqual(await (await session.submit(
            request_id="third", content="question")).wait(),
            {"status": "completed", "output": "three"})
        self.assertEqual(self._input_selection(session, "third")
                         ["discoverableSkills"], ["doc"])
        self.assertIn("load_skill", _names_of(self._requests(protocol)[2]))

    async def test_small_catalog_lists_metadata_once_and_loads_exact_id(self):
        root = self.temp / "skills"
        plain = f"---\ndescription: 从文件猜的\n---\n{BODY}"
        _write(root, "doc", plain)
        protocol = ScriptedProtocol([
            tool_result(_skill("load", "load_skill", {"id": "doc", "extra": True})),
            tool_result(_skill("glob", "load_skill", {"id": "doc*"})),
            tool_result(_skill("exact", "load_skill", {"id": "doc"})),
            text_result("done"),
        ])
        self._open(_channel(root, {"directory": str(root), "entries": [_entry("doc")]}),
                   protocol)
        session = self._create()
        self.assertEqual(await (await session.submit(
            request_id="use", content="question")).wait(),
            {"status": "completed", "output": "done"})
        first = self._requests(protocol)[0]
        self.assertEqual(_names_of(first), ["load_skill"])
        self.assertIn(HOST_DESCRIPTION, _text_of(first))
        self.assertNotIn("从文件猜的", _text_of(first))
        loads = [record for record in self._records(session, "call:")
                 if record["name"] == "load_skill"]
        self.assertEqual([record["status"] for record in loads],
                         ["failed", "failed", "succeeded"])
        for rejected in loads[:2]:
            self.assertNotIn(BODY, json.dumps(rejected, ensure_ascii=False))
        self.assertIn("从文件猜的", json.dumps(loads[2], ensure_ascii=False))
        self.assertIn(BODY, json.dumps(loads[2], ensure_ascii=False))
        self.assertNotIn(BODY, _text_of(first))

    async def test_large_catalog_searches_before_load_and_empty_clears_hits(self):
        root = self.temp / "skills"
        _write(root, "guide", BODY)
        _write(root, "guide-extra", "EXTRA_BODY")
        for name in ("alpha", "beta", "gamma", "delta"):
            _write(root, name, f"{name}-body")
        protocol = ScriptedProtocol([
            tool_result(_skill("both", "search_skills", {"query": "guide"}),
                        _skill("guess", "load_skill", {"id": "guide"})),
            tool_result(_skill("again", "search_skills", {"query": "missing-term"})),
            text_result("done"),
        ])
        defined = _channel(root, {
            "directory": str(root),
            "entries": [_entry("guide"), _entry("guide-extra"), _entry("alpha"),
                        _entry("beta"), _entry("gamma"), _entry("delta")],
            "catalogBudgetTokens": 250,
        })
        self._open(defined, protocol)
        session = self._create()
        outcome = await (await session.submit(
            request_id="search", content="question")).wait()
        self.assertEqual(outcome["status"], "completed", json.dumps(outcome))
        first = self._requests(protocol)[0]
        self.assertIn("search_skills", _names_of(first))
        self.assertNotIn("load_skill", _names_of(first))
        self.assertNotIn(HOST_DESCRIPTION, _text_of(first))
        self.assertNotIn(BODY, _text_of(first))
        first_search = next(record for record in self._records(session, "call:")
                            if record["name"] == "search_skills"
                            and record["status"] == "succeeded")
        self.assertEqual([hit["id"] for hit in first_search["skillHits"]],
                         ["guide", "guide-extra"])
        guessed = [record for record in self._records(session, "call:")
                   if record["name"] == "load_skill"]
        self.assertEqual(len(guessed), 1)
        self.assertEqual(guessed[0]["status"], "not-executed")
        self.assertEqual(guessed[0]["error"]["code"], "tool-not-allowed")
        self.assertNotIn(BODY, json.dumps(guessed, ensure_ascii=False))
        second = self._requests(protocol)[1]
        self.assertIn("load_skill", _names_of(second))
        self.assertNotIn(BODY, _text_of(second))
        third = self._requests(protocol)[2]
        self.assertNotIn("load_skill", _names_of(third))
        self.assertNotIn(BODY, _text_of(third))

    async def test_load_receipt_boundary_is_one_byte(self):
        root = self.temp / "skills"

        def sized(skill_id, total):
            overhead = len(json.dumps({"id": skill_id, "body": ""},
                                      ensure_ascii=False,
                                      separators=(",", ":")).encode("utf-8"))
            return "x" * (total - overhead)

        fit = sized("fit", 8192)
        over = sized("over", 8193)
        _write(root, "fit", fit)
        _write(root, "over", over)
        protocol = ScriptedProtocol([
            tool_result(_skill("ok", "load_skill", {"id": "fit"}),
                        _skill("big", "load_skill", {"id": "over"})),
            text_result("done"),
        ])
        self._open(_channel(root, {"directory": str(root),
                                   "entries": [_entry("fit"), _entry("over")]}),
                   protocol)
        session = self._create()
        self.assertEqual((await (await session.submit(
            request_id="size", content="question")).wait())["status"], "completed")
        loads = [record for record in self._records(session, "call:")
                 if record["name"] == "load_skill"]
        fitted = next(record for record in loads
                      if "fit" in json.dumps(record["rawArguments"]))
        overflow = next(record for record in loads
                        if "over" in json.dumps(record["rawArguments"]))
        self.assertEqual(fitted["status"], "succeeded")
        self.assertIn(fit, json.dumps(fitted, ensure_ascii=False))
        self.assertEqual(overflow["status"], "failed")
        self.assertEqual(overflow["error"]["code"], "skill-too-large")
        self.assertNotIn(over, json.dumps(overflow, ensure_ascii=False))
        self.assertEqual(overflow["sources"], ["skill:over"])

    async def test_unread_and_unknown_ids_stay_indistinguishable_and_denied_hidden(self):
        root = self.temp / "skills"
        _write(root, "public", BODY)
        _write(root, "secret", "SECRET_BODY")
        decisions = {
            json.dumps(["skill:secret"], ensure_ascii=False): False,
            json.dumps(["skill:missing"], ensure_ascii=False): False,
        }
        protocol = ScriptedProtocol([text_result("ok"), text_result("ok")])
        actions = self._open(
            _channel(root, {"directory": str(root),
                            "entries": [_entry("public"),
                                        _entry("secret", "机密说明")]}),
            protocol, decisions)
        session = self._create()
        branch_id = session.configuration()["branchId"]
        self.assertEqual(session.configuration()["options"]["discoverableSkills"],
                         ["public"])
        self.assertNotIn("secret",
                         json.dumps(session.configuration(), ensure_ascii=False))
        before = self._journal_bytes(session)
        with self.assertRaises(ServiceError) as raised:
            session.configure({"discoverableSkills": ["secret"]}, branch_id=branch_id)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("forbidden", 403))
        with self.assertRaises(ServiceError) as raised:
            session.configure({"discoverableSkills": ["missing"]}, branch_id=branch_id)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("forbidden", 403))
        self.assertEqual(self._journal_bytes(session), before)
        decisions[json.dumps(["skill:secret"], ensure_ascii=False)] = None
        with self.assertRaises(ServiceError) as raised:
            session.configuration()
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("authorization-unavailable", 503))
        with self.assertRaises(ServiceError) as raised:
            session.configure({"discoverableSkills": ["secret"]}, branch_id=branch_id)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("authorization-unavailable", 503))
        self.assertEqual(self._journal_bytes(session), before)
        decisions[json.dumps(["skill:secret"], ensure_ascii=False)] = False
        self.assertEqual(await (await session.submit(
            request_id="shown", content="question")).wait(),
            {"status": "completed", "output": "ok"})
        first = self._requests(protocol)[0]
        self.assertNotIn("机密说明", _text_of(first))
        self.assertNotIn("secret", _text_of(first))
        self.assertIn(HOST_DESCRIPTION, _text_of(first))
        decisions[json.dumps(["skill:public"], ensure_ascii=False)] = None
        blocked = await (await session.submit(
            request_id="blocked", content="question")).wait()
        self.assertEqual(blocked, {"status": "blocked",
                                   "code": "authorization-unavailable"})
        self.assertFalse(any(
            isinstance(record.get("owner"), dict)
            and record["owner"].get("submissionId") == "blocked"
            for record in self._records(session, "request:")))
        self.assertTrue(any("skill:public" in (item.get("sources") or [])
                            for item in actions
                            if item.get("action") == "read"))

    async def test_later_denial_does_not_rewrite_delivered_load_or_resend(self):
        root = self.temp / "skills"
        _write(root, "doc", BODY)
        decisions = {}
        protocol = ScriptedProtocol([
            tool_result(_skill("exact", "load_skill", {"id": "doc"})),
            text_result("done"),
            text_result("should-not-send"),
        ])
        self._open(_channel(root, {"directory": str(root), "entries": [_entry("doc")]}),
                   protocol, decisions)
        session = self._create()
        self.assertEqual((await (await session.submit(
            request_id="loaded", content="question")).wait())["status"], "completed")
        delivered = next(record for record in self._records(session, "call:")
                         if record["name"] == "load_skill")
        saved = json.dumps(delivered, ensure_ascii=False)
        self.assertIn(BODY, saved)
        decisions[json.dumps(["skill:doc"], ensure_ascii=False)] = False
        revoked = await (await session.submit(
            request_id="again", content="question")).wait()
        self.assertEqual(revoked["status"], "failed")
        self.assertNotIn("should-not-send",
                         _text_of(self._requests(protocol)[-1]))
        self.assertEqual(len(self._requests(protocol)), 2)
        still = next(record for record in self._records(session, "call:")
                     if record["name"] == "load_skill")
        self.assertEqual(json.dumps(still, ensure_ascii=False), saved)

    async def test_replacement_keeps_a_large_catalog_search(self):
        root = self.temp / "skills"
        long = "手册" * 400
        _write(root, "doc", BODY)
        protocol = ScriptedProtocol(["a" * 12000, SHORT_SUMMARY, "after"])
        defined = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat briefly.",
            sampling={"maxOutputTokens": 64},
            configuration={"discoverableSkills": {
                "directory": str(root),
                "entries": [_entry("doc", long)],
                "catalogBudgetTokens": 512}})
        provider = {**PROVIDER,
                    "models": [{"id": "text", "contextTokens": 6000,
                                "maxOutputTokens": 64}]}
        self._open(defined, protocol, provider=provider)
        session = self._create()
        first = await (await session.submit(request_id="first", content="short")).wait()
        second = await (await session.submit(
            request_id="second", content="u" * 6000)).wait()
        self.assertEqual(first["status"], "completed", json.dumps(first))
        self.assertEqual(second["status"], "completed", json.dumps(second))
        fact = self._records(session, "compaction:")[0]
        self.assertIsInstance(fact.get("replacement"), str)
        replacement = session._journal.records.get("request:" + fact["replacement"])
        source = session._journal.records.get("request:" + fact["source"])
        self.assertEqual(source["skillDisclosure"]["mode"], "search")
        self.assertEqual(replacement["skillDisclosure"]["mode"], "search")
        self.assertTrue(any(tool["name"] == "search_skills"
                            for tool in replacement["tools"]))
        self.assertFalse(any(tool["name"] == "load_skill"
                             for tool in replacement["tools"]))
        self.assertFalse(any(long in message["content"]
                             for message in replacement["messages"]))
        summary_request = session._journal.records.get("request:" + fact["summary"])
        self.assertFalse(any(tool["name"] in ("search_skills", "load_skill")
                             for tool in summary_request.get("tools") or []))


class BoundaryTests(DiscoverLoadSkillsTests):
    async def test_parallel_batch_keeps_skill_calls_serial_barriers(self):
        root = self.temp / "skills"
        _write(root, "doc", BODY)

        def echo(_context):
            return "echoed"

        echo_tool = define_tool(name="echo", description="Echo.",
                                parameters={"type": "object", "properties": {}},
                                execute=echo)
        protocol = ScriptedProtocol([
            tool_result(_skill("exact", "load_skill", {"id": "doc"}),
                        ("echo", "{}")),
            text_result("done"),
        ])
        defined = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat briefly.",
            sampling={"maxOutputTokens": 64}, tools=["echo"],
            limits={"maxConcurrentTools": 2},
            configuration={"discoverableSkills": {
                "directory": str(root), "entries": [_entry("doc")]}})
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[defined], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[echo_tool])
        session = self._create()
        self.assertEqual(await (await session.submit(
            request_id="parallel", content="question")).wait(),
            {"status": "completed", "output": "done"})
        loads = [record for record in self._records(session, "call:")
                 if record["name"] == "load_skill"]
        echoes = [record for record in self._records(session, "call:")
                  if record["name"] == "echo"]
        self.assertEqual([record["status"] for record in loads], ["succeeded"])
        self.assertEqual([record["status"] for record in echoes], ["succeeded"])
        self.assertIn(BODY, json.dumps(loads[0], ensure_ascii=False))
        self.assertEqual(len(self._requests(protocol)), 2)

    async def test_generation_receives_no_skill_tools_and_namesake_is_not_system(self):
        root = self.temp / "skills"
        _write(root, "doc", BODY)
        protocol = ScriptedProtocol([text_result("ok")])
        defined = define_generation_channel(
            name="once", version="1", model="prov/text", instructions="Answer.",
            configuration={"discoverableSkills": {
                "directory": str(root), "entries": [_entry("doc")]}})
        self._open(defined, protocol)
        session = self.server.create_session(channel="once", session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        self.assertEqual((await (await session.submit(
            request_id="once", content="question")).wait())["status"], "completed")
        only = self._requests(protocol)[0]
        self.assertNotIn("load_skill", _names_of(only))
        self.assertNotIn("search_skills", _names_of(only))
        self.assertTrue(declares_skill_load([dict(LOAD_SKILL_SPEC)]))
        self.assertFalse(declares_skill_load(
            [{"name": "load_skill", "description": "business",
              "parameters": {"type": "object"}}]))
        for name in ("load_skill", "search_skills"):
            with self.assertRaises(ServiceError) as raised:
                define_tool(name=name, description="x",
                            parameters={"type": "object"}, execute=lambda _c: 1)
            self.assertEqual(raised.exception.code, "reserved-tool-name")


class RecoveryTests(DiscoverLoadSkillsTests):
    """Explicit recovery and stop shapes over a frozen on-disk volume.

    The freeze copies the journal and the skill snapshot mid-call, so a
    planted running record is the crash shape the live batch never writes.
    Each volume variant replays one cause: a committed receipt pairs once,
    no evidence stays result-unknown, and an expired deadline keeps its own
    code. None of them samples, rescans the directory or reads the snapshot.
    """

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self._copies = []

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
            self.server = None
        for directory in self._copies:
            shutil.rmtree(directory, ignore_errors=True)
        await super().asyncTearDown()

    def _freeze(self, session):
        """Copy this session's journal and skill snapshot into its own volume."""
        directory = Path(tempfile.mkdtemp(prefix="solaris-discover-recover-"))
        self._copies.append(directory)
        source = Path(session._journal.path)
        target = directory / "chat" / source.name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(source.read_bytes())
        skills = source.with_name(source.stem + ".skills")
        if skills.exists():
            (directory / "chat" / skills.name).write_bytes(skills.read_bytes())
        return directory

    def _copy_volume(self, directory):
        """One more variant of a frozen volume, patched independently."""
        clone = Path(tempfile.mkdtemp(prefix="solaris-discover-recover-"))
        self._copies.append(clone)
        shutil.copytree(directory, clone, dirs_exist_ok=True)
        return clone

    def _volume_records(self, directory):
        """The latest committed value per journal key inside a volume."""
        latest = {}
        for line in _journal_file(directory).read_text(
                encoding="utf-8").splitlines():
            if not line:
                continue
            for change in json.loads(line).get("changes") or []:
                latest[change["id"]] = change["value"]
        return latest

    async def _reopen(self, directory, defined, protocol, decisions=None,
                      tools=None):
        """Open the frozen volume cold; count every skill read it asks for."""
        if self.server is not None:
            await self.server.close()
            self.server = None
        reads = []

        def authorize(access):
            if access.get("action") == "read":
                sources = access.get("sources") or []
                if any(str(source).startswith("skill:") for source in sources):
                    reads.append(_compact(sources))
                key = _compact(sources)
                if decisions is not None and key in decisions:
                    return decisions[key]
            return True

        self.server = create_agent_server(
            data_dir=directory, channels=[defined], providers=[PROVIDER],
            authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol,
            registered_tools=None if tools is None else list(tools))
        session_id = _journal_file(directory).stem
        session = self.server.open_session(channel="chat",
                                           session_id=session_id,
                                           principal=PRINCIPAL)
        return session, reads

    def _call_named(self, records, name, needle=None):
        """The one call record of `name`; tool messages carry no raw
        arguments, so a string rawArguments isolates the call record."""
        values = records.values() if isinstance(records, dict) else records
        return next(value for value in values
                    if isinstance(value, dict) and value.get("name") == name
                    and isinstance(value.get("rawArguments"), str)
                    and (needle is None or needle in value["rawArguments"]))

    async def test_committed_search_evidence_pairs_once_without_reread_or_borrow(self):
        root = self.temp / "skills"
        defined = _large_catalog(root)
        protocol = ScriptedProtocol([
            tool_result(_skill("first", "search_skills", {"query": "guide"})),
            tool_result(_skill("second", "search_skills",
                               {"query": "zzzz-planted"})),
            text_result("done"),
        ])
        frozen = []
        holder = {}

        def authorize(access):
            # 第二次搜索的条目读权检查时拷贝卷：此刻该调用已 running、
            # 尚未提交任何证据，正是崩溃形状。
            if (not frozen and holder.get("session") is not None
                    and access.get("action") == "read"
                    and any(str(source).startswith("skill:")
                            for source in access.get("sources") or [])):
                session = holder["session"]
                searches = [value for value in session._journal.records.values()
                            if isinstance(value, dict)
                            and value.get("name") == "search_skills"]
                if (any(item.get("status") == "succeeded" for item in searches)
                        and any(item.get("status") == "running"
                                for item in searches)):
                    frozen.append(self._freeze(session))
            return True

        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[defined], providers=[PROVIDER],
            authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        session = self._create()
        holder["session"] = session
        outcome = await (await session.submit(
            request_id="search", content="question")).wait()
        self.assertEqual(outcome["status"], "completed", json.dumps(outcome))
        self.assertTrue(frozen, "missing snapshot")
        snapshot = frozen[0]
        deadline_copy = self._copy_volume(snapshot)
        bare_copy = self._copy_volume(snapshot)

        def plant(_change_id, value):
            if (value.get("name") == "search_skills"
                    and value.get("status") == "running"):
                value["evidence"] = {"value": PLANTED_SEARCH}

        _patch_journal(snapshot, plant)
        _patch_journal(deadline_copy, plant)

        def expire(change_id, value):
            if change_id == "input:search":
                value["deadlineAt"] = "2000-01-01T00:00:00.000Z"

        _patch_journal(deadline_copy, expire)
        _mutate_snapshot(snapshot)
        shutil.rmtree(root)

        # 另一分支已成功搜索同名 ID：它的命中不可被恢复借用。
        sibling_root = self.temp / "sibling"
        sibling_defined = _large_catalog(sibling_root, guide_body=SIBLING_BODY)
        sibling_protocol = ScriptedProtocol([
            tool_result(_skill("other", "search_skills", {"query": "guide"})),
            text_result("done"),
        ])
        await self.server.close()
        self.server = None
        self.server = create_agent_server(
            data_dir=self.temp / "sibling-volume", channels=[sibling_defined],
            providers=[PROVIDER], authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=sibling_protocol)
        sibling = self._create()
        self.assertEqual((await (await sibling.submit(
            request_id="sib", content="question")).wait())["status"],
            "completed")
        sibling_hit = self._call_named(self._records(sibling, "call:"),
                                       "search_skills")
        self.assertIn("guide", json.dumps(sibling_hit, ensure_ascii=False))

        cold_protocol = ScriptedProtocol([text_result("should-not-sample")])
        decisions = {_compact(["skill:planted-hit"]): False}
        cold, reads = await self._reopen(snapshot, defined, cold_protocol, decisions)
        self.assertEqual(cold_protocol.requests, [])
        cold.messages()
        cold.activity()
        visible = json.dumps(cold.configuration(), ensure_ascii=False)
        self.assertNotIn("MUTATED_SNAPSHOT", visible)
        self.assertNotIn(str(root), visible)
        baseline = len(reads)
        self.assertEqual(cold_protocol.requests, [])
        cold.recover()
        self.assertEqual(cold_protocol.requests, [])
        self.assertEqual(len(reads), baseline)
        records = self._volume_records(snapshot)
        paired = self._call_named(records, "search_skills", "zzzz-planted")
        self.assertEqual(paired["status"], "succeeded")
        self.assertEqual(paired["sources"], ["skill:planted-hit"])
        self.assertEqual(paired["skillHits"], PLANTED_SEARCH["items"])
        with self.assertRaises(ServiceError) as denied_msg:
            cold.messages()
        self.assertEqual(denied_msg.exception.code, "forbidden")
        with self.assertRaises(ServiceError) as denied_val:
            cold.read_tool_value(
                request_id="search",
                conversation_id=cold.conversation["conversationId"],
                call_ref=paired["callRef"], field="evidence")
        self.assertEqual(denied_val.exception.code, "forbidden")
        decisions.clear()
        receipt = next(message for message in cold.messages()["messages"]
                       if message.get("role") == "tool"
                       and message.get("callRef") == paired["callRef"])
        self.assertEqual(receipt["content"], _compact(PLANTED_SEARCH))
        self.assertEqual(
            json.loads(cold.read_tool_value(
                request_id="search",
                conversation_id=cold.conversation["conversationId"],
                call_ref=paired["callRef"], field="evidence")["text"]),
            PLANTED_SEARCH)
        self.assertNotIn("MUTATED_SNAPSHOT",
                         json.dumps(paired, ensure_ascii=False))
        self.assertNotIn(SIBLING_BODY, receipt["content"])
        earlier = self._call_named(records, "search_skills", '"guide"')
        self.assertEqual([hit["id"] for hit in earlier["skillHits"]],
                         ["guide", "guide-extra"])

        unknown_protocol = ScriptedProtocol([text_result("no")])
        unknown, _ = await self._reopen(bare_copy, defined, unknown_protocol)
        unknown.recover()
        self.assertEqual(unknown_protocol.requests, [])
        lost = self._call_named(self._volume_records(bare_copy),
                                "search_skills", "zzzz-planted")
        self.assertEqual(lost["status"], "failed")
        self.assertEqual(lost["error"]["code"], "result-unknown")
        self.assertNotIn("skillHits", lost)
        self.assertNotIn("planted-hit",
                         json.dumps(unknown.messages(), ensure_ascii=False))

        expired_protocol = ScriptedProtocol([text_result("no")])
        expired, _ = await self._reopen(deadline_copy, defined, expired_protocol)
        expired.recover()
        self.assertEqual(expired_protocol.requests, [])
        closed = self._call_named(self._volume_records(deadline_copy),
                                  "search_skills", "zzzz-planted")
        self.assertEqual(closed["status"], "failed")
        self.assertEqual(closed["error"]["code"], "deadline")
        self.assertNotIn("skillHits", closed)
        self.assertNotIn("planted-hit",
                         json.dumps(expired.messages(), ensure_ascii=False))

    async def test_committed_load_evidence_pairs_without_reading_snapshot_again(self):
        root = self.temp / "skills"
        _write(root, "doc", BODY)
        defined = _channel(root, {"directory": str(root),
                                  "entries": [_entry("doc")]})
        protocol = ScriptedProtocol([
            tool_result(_skill("exact", "load_skill", {"id": "doc"})),
            text_result("done"),
        ])
        copied = {}
        holder = {}

        def authorize(access):
            # 加载的读权检查时拷贝卷：调用已 running、证据未提交。
            if ("path" not in copied and holder.get("session") is not None
                    and access.get("action") == "read"
                    and "skill:doc" in (access.get("sources") or [])):
                records = holder["session"]._journal.records
                if any(isinstance(value, dict)
                       and value.get("name") == "load_skill"
                       and value.get("status") == "running"
                       for value in records.values()):
                    copied["path"] = self._freeze(holder["session"])
            return True

        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[defined], providers=[PROVIDER],
            authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        session = self._create()
        holder["session"] = session
        self.assertEqual((await (await session.submit(
            request_id="loaded", content="question")).wait())["status"],
            "completed")
        snapshot = copied["path"]

        def plant(_change_id, value):
            if (value.get("name") == "load_skill"
                    and value.get("status") == "running"):
                value["evidence"] = {"value": {"id": "doc",
                                               "body": COMMITTED_BODY}}

        _patch_journal(snapshot, plant)
        _mutate_snapshot(snapshot)
        shutil.rmtree(root)
        skills_file = _journal_file(snapshot)
        skills_file = skills_file.with_name(skills_file.stem + ".skills")
        snapshot_bytes = skills_file.read_bytes()
        cold_protocol = ScriptedProtocol([text_result("should-not-sample")])
        decisions = {_compact(["skill:doc"]): False}
        cold, reads = await self._reopen(snapshot, defined, cold_protocol, decisions)
        skill_reads = lambda: sum(1 for item in reads if "skill:" in item)
        with self.assertRaises(ServiceError) as denied_before:
            cold.messages()
        self.assertEqual(denied_before.exception.code, "forbidden")
        self.assertEqual(denied_before.exception.status, 403)
        cold.activity()
        before_recover = skill_reads()
        self.assertEqual(cold_protocol.requests, [])
        cold.recover()
        self.assertEqual(cold_protocol.requests, [])
        self.assertEqual(skill_reads(), before_recover)
        self.assertEqual(skills_file.read_bytes(), snapshot_bytes)
        paired = self._call_named(self._volume_records(snapshot),
                                  "load_skill")
        self.assertEqual(paired["name"], "load_skill")
        self.assertEqual(paired["status"], "succeeded")
        self.assertEqual(paired["sources"], ["skill:doc"])
        self.assertEqual(paired["evidence"],
                         {"value": {"id": "doc", "body": COMMITTED_BODY}})
        with self.assertRaises(ServiceError) as denied_after:
            cold.messages()
        self.assertEqual(denied_after.exception.code, "forbidden")
        with self.assertRaises(ServiceError) as denied_facts:
            cold.tool_facts(
                request_id="loaded",
                conversation_id=cold.conversation["conversationId"])
        self.assertEqual(denied_facts.exception.code, "forbidden")
        with self.assertRaises(ServiceError) as denied_val:
            cold.read_tool_value(
                request_id="loaded",
                conversation_id=cold.conversation["conversationId"],
                call_ref=paired["callRef"], field="evidence")
        self.assertEqual(denied_val.exception.code, "forbidden")
        decisions.clear()
        receipt = next(message for message in cold.messages()["messages"]
                       if message.get("role") == "tool")
        self.assertEqual(receipt["content"],
                         _compact({"id": "doc", "body": COMMITTED_BODY}))
        rendered = json.dumps(cold.messages(), ensure_ascii=False)
        self.assertNotIn("MUTATED_SNAPSHOT", rendered)
        self.assertNotIn(BODY, rendered)
        self.assertEqual(
            json.loads(cold.read_tool_value(
                request_id="loaded",
                conversation_id=cold.conversation["conversationId"],
                call_ref=paired["callRef"], field="evidence")["text"]),
            {"id": "doc", "body": COMMITTED_BODY})

    async def test_a_historical_ordinary_load_skill_is_not_rebound_to_the_system_loader(self):
        defined = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat briefly.", tools=["work"])
        protocol = ScriptedProtocol([
            tool_result(_skill("biz", "work", {"note": "keep"})),
            text_result("done"),
        ])
        ran = []
        copied = {}
        holder = {}

        def run(_context):
            ran.append("ran")
            if "path" not in copied and holder.get("session") is not None:
                copied["path"] = self._freeze(holder["session"])
            return {"note": "ran"}

        business = define_tool(
            name="work", description="Business work.",
            parameters={"type": "object",
                        "properties": {"note": {"type": "string"}},
                        "required": ["note"], "additionalProperties": False},
            execute=run)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[defined], providers=[PROVIDER],
            registered_tools=[business], authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        session = self._create()
        holder["session"] = session
        self.assertEqual((await (await session.submit(
            request_id="old", content="question")).wait())["status"],
            "completed")
        self.assertEqual(ran, ["ran"])
        snapshot = copied["path"]

        def rename(_change_id, value):
            # 升级前的旧事实:同名普通工具与它的证据,没有系统身份。
            if value.get("name") == "work" and value.get("status") == "running":
                value["name"] = "load_skill"
                value["evidence"] = {"value": {"id": "doc",
                                               "body": "LEAK_BODY"}}
            for call in value.get("toolCalls") or []:
                if isinstance(call, dict) and call.get("name") == "work":
                    call["name"] = "load_skill"
            for tool in value.get("tools") or []:
                if isinstance(tool, dict) and tool.get("name") == "work":
                    tool["name"] = "load_skill"
                    tool["description"] = "business loader"

        _patch_journal(snapshot, rename)
        again = []
        cold_tool = define_tool(
            name="work", description="Business work.",
            parameters={"type": "object",
                        "properties": {"note": {"type": "string"}},
                        "required": ["note"], "additionalProperties": False},
            execute=lambda _context: again.append("again") or {"note": "again"})
        cold_protocol = ScriptedProtocol([text_result("should-not-sample")])
        cold, _ = await self._reopen(snapshot, defined, cold_protocol,
                               tools=[cold_tool])
        self.assertEqual(cold_protocol.requests, [])
        cold.messages()
        cold.activity()
        cold.recover()
        self.assertEqual(cold_protocol.requests, [])
        self.assertEqual(again, [])
        self.assertEqual(ran, ["ran"])
        call = self._call_named(self._volume_records(snapshot),
                                "load_skill")
        self.assertEqual(call["status"], "failed")
        self.assertEqual(call["error"]["code"], "result-unknown")
        self.assertNotIn("skillHits", call)
        self.assertNotIn("LEAK_BODY",
                         json.dumps(cold.messages(), ensure_ascii=False))

    async def test_a_skill_barrier_waits_for_its_own_pairing_and_a_stop_discards_a_late_skill_result(self):
        root = self.temp / "skills"
        _write(root, "guide", BODY)
        _write(root, "guide-extra", "EXTRA_BODY")
        for name in ("alpha", "beta", "gamma", "delta"):
            _write(root, name, f"{name}-body")
        defined = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat briefly.", sampling={"maxOutputTokens": 32},
            tools=["work"], limits={"maxConcurrentTools": 2},
            configuration={"discoverableSkills": {
                "directory": str(root),
                "entries": [_entry("guide"), _entry("guide-extra"),
                            _entry("alpha"), _entry("beta"), _entry("gamma"),
                            _entry("delta")],
                "catalogBudgetTokens": 250}})
        release = asyncio.Event()
        started = []

        async def work(context):
            started.append(context["arguments"]["n"])
            await release.wait()
            return {"n": context["arguments"]["n"]}

        work_tool = define_tool(
            name="work", description="Do one unit of work.",
            parameters={"type": "object", "properties": {"n": {"type": "number"}},
                        "required": ["n"], "additionalProperties": False},
            execute=work)
        protocol = ScriptedProtocol([
            tool_result(_skill("w0", "work", {"n": 0}),
                        _skill("find", "search_skills", {"query": "guide"}),
                        _skill("w1", "work", {"n": 1})),
            text_result("should-not-sample"),
        ])
        holder = {}
        pending = []
        cancelled = []

        def authorize(access):
            session = holder.get("session")
            if (not cancelled and session is not None
                    and access.get("action") == "read"
                    and "skill:guide" in (access.get("sources") or ())
                    and any(isinstance(value, dict)
                            and value.get("name") == "search_skills"
                            and value.get("status") == "running"
                            for value in session._journal.records.values())):
                cancelled.append(True)
                # 在 search_skills 已 running 且读权回调返回放行前同步落盘停止决定，
                # 钉住与 TS/Rust 等价的“停止优先、迟到技能结果零采纳”边界。
                coroutine = session.cancel()
                try:
                    coroutine.send(None)
                except StopIteration:
                    pass
                else:
                    pending.append(coroutine)
            return True

        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[defined], providers=[PROVIDER],
            registered_tools=[work_tool], authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        session = self._create()
        holder["session"] = session
        try:
            submission = await session.submit(request_id="barrier",
                                              content="question")
            await _until(lambda: 0 in started)
            # 屏障先序:w0 在飞时搜索未派发,后面的 work 也没启动。
            self.assertEqual(started, [0])
            records = session._journal.records
            self.assertFalse(any(isinstance(value, dict)
                                 and value.get("name") == "search_skills"
                                 and value.get("status") == "succeeded"
                                 for value in records.values()))
            release.set()
            self.assertEqual(await submission.wait(), {"status": "cancelled"})
            await session.when_idle()
            self.assertEqual(cancelled, [True])
            self.assertEqual(started, [0])
            search = self._call_named(session._journal.records, "search_skills")
            self.assertEqual(search["status"], "failed")
            self.assertEqual(search["error"]["code"], "cancelled")
            self.assertNotIn("skillHits", search)
            self.assertNotIn("evidence", search)
            self.assertNotIn(HOST_DESCRIPTION,
                             json.dumps(search, ensure_ascii=False))
            works = [value for key, value in session._journal.records.items()
                     if key.startswith("call:") and value.get("name") == "work"]
            finished = next(item for item in works
                            if json.loads(item["rawArguments"]) == {"n": 0})
            waiting = next(item for item in works
                           if json.loads(item["rawArguments"]) == {"n": 1})
            self.assertEqual(finished["status"], "succeeded")
            self.assertEqual(waiting["status"], "not-executed")
            self.assertEqual(waiting["error"]["code"], "cancelled")
            saved = self._journal_bytes(session)
            await asyncio.sleep(0.02)
            self.assertEqual(self._journal_bytes(session), saved)
            self.assertEqual(len(self._requests(protocol)), 1)
            session_id = session.session_id
            await self.server.close()
            self.server = None
            cold_protocol = ScriptedProtocol([text_result("should-not-sample")])
            self.server = create_agent_server(
                data_dir=self.data_dir, channels=[defined], providers=[PROVIDER],
                registered_tools=[work_tool], authorize=lambda _a: True,
                resolve_credential=lambda _p, _r: "secret",
                protocol=cold_protocol)
            cold = self.server.open_session(
                channel="chat", session_id=session_id, principal=PRINCIPAL)
            cold.recover()
            self.assertEqual(cold_protocol.requests, [])
            cold_search = self._call_named(cold._journal.records, "search_skills")
            self.assertEqual(cold_search["status"], "failed")
            self.assertEqual(cold_search["error"]["code"], "cancelled")
            self.assertNotIn("skillHits", cold_search)
            self.assertNotIn(HOST_DESCRIPTION,
                             json.dumps(cold.messages(), ensure_ascii=False))
        finally:
            release.set()
            for coroutine in pending:
                coroutine.close()

    async def test_a_load_skill_barrier_stop_discards_late_body(self):
        root = self.temp / "skills"
        _write(root, "guide", BODY)
        defined = _channel(root, {"directory": str(root),
                                  "entries": [_entry("guide")]})
        protocol = ScriptedProtocol([
            tool_result(_skill("ld", "load_skill", {"id": "guide"})),
            text_result("should-not-sample"),
        ])
        holder = {}
        pending = []
        cancelled = []

        def authorize(access):
            session = holder.get("session")
            if (not cancelled and session is not None
                    and access.get("action") == "read"
                    and "skill:guide" in (access.get("sources") or ())
                    and any(isinstance(value, dict)
                            and value.get("name") == "load_skill"
                            and value.get("status") == "running"
                            for value in session._journal.records.values())):
                cancelled.append(True)
                coroutine = session.cancel()
                try:
                    coroutine.send(None)
                except StopIteration:
                    pass
                else:
                    pending.append(coroutine)
            return True

        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[defined], providers=[PROVIDER],
            authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        session = self._create()
        holder["session"] = session
        try:
            outcome = await (await session.submit(
                request_id="load-barrier", content="question")).wait()
            self.assertEqual(outcome, {"status": "cancelled"})
            await session.when_idle()
            self.assertEqual(cancelled, [True])
            loaded = self._call_named(session._journal.records, "load_skill")
            self.assertEqual(loaded["status"], "failed")
            self.assertEqual(loaded["error"]["code"], "cancelled")
            self.assertNotIn("evidence", loaded)
            self.assertNotIn(BODY, self._journal_bytes(session).decode("utf-8"))
            self.assertNotIn(BODY, json.dumps(session.messages(), ensure_ascii=False))
            saved = self._journal_bytes(session)
            await asyncio.sleep(0.02)
            self.assertEqual(self._journal_bytes(session), saved)
            self.assertEqual(len(self._requests(protocol)), 1)
            session_id = session.session_id
            await self.server.close()
            self.server = None
            cold_protocol = ScriptedProtocol([text_result("should-not-sample")])
            self.server = create_agent_server(
                data_dir=self.data_dir, channels=[defined], providers=[PROVIDER],
                authorize=lambda _a: True,
                resolve_credential=lambda _p, _r: "secret",
                protocol=cold_protocol)
            cold = self.server.open_session(
                channel="chat", session_id=session_id, principal=PRINCIPAL)
            cold.recover()
            self.assertEqual(cold_protocol.requests, [])
            cold_loaded = self._call_named(cold._journal.records, "load_skill")
            self.assertEqual(cold_loaded["status"], "failed")
            self.assertEqual(cold_loaded["error"]["code"], "cancelled")
            self.assertNotIn("evidence", cold_loaded)
            self.assertNotIn(BODY, json.dumps(cold.messages(), ensure_ascii=False))
        finally:
            for coroutine in pending:
                coroutine.close()

    async def test_cancelling_an_unsafe_group_leaves_the_following_skill_barrier_unexecuted(self):
        root = self.temp / "skills"
        _write(root, "guide", BODY)
        _write(root, "guide-extra", "EXTRA_BODY")
        for name in ("alpha", "beta", "gamma", "delta"):
            _write(root, name, f"{name}-body")
        defined = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat briefly.", sampling={"maxOutputTokens": 32},
            tools=["work"], limits={"maxConcurrentTools": 2},
            configuration={"discoverableSkills": {
                "directory": str(root),
                "entries": [_entry("guide"), _entry("guide-extra"),
                            _entry("alpha"), _entry("beta"), _entry("gamma"),
                            _entry("delta")],
                "catalogBudgetTokens": 250}})
        release = asyncio.Event()
        started = []

        async def work(context):
            started.append(context["arguments"]["n"])
            await release.wait()
            return {"n": context["arguments"]["n"], "late": True}

        work_tool = define_tool(
            name="work", description="Do one unit of work.",
            parameters={"type": "object", "properties": {"n": {"type": "number"}},
                        "required": ["n"], "additionalProperties": False},
            execute=work)
        protocol = ScriptedProtocol([
            tool_result(_skill("w0", "work", {"n": 0}),
                        _skill("w1", "work", {"n": 1}),
                        _skill("find", "search_skills", {"query": "guide"}),
                        _skill("w2", "work", {"n": 2})),
            text_result("should-not-sample"),
        ])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[defined], providers=[PROVIDER],
            registered_tools=[work_tool], authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        session = self._create()
        submission = await session.submit(request_id="shape",
                                          content="question")
        await _until(lambda: len(started) == 2)
        self.assertEqual(sorted(started), [0, 1])
        stopping = asyncio.create_task(session.cancel())
        await _until(lambda: isinstance(session._journal.records.get("stop"),
                                        dict))
        release.set()
        self.assertEqual(await stopping, {"status": "cancelled"})
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        await asyncio.sleep(0.02)
        records = {key: value for key, value in
                   session._journal.records.items()
                   if key.startswith("call:")}
        by_name = lambda name: [value for value in records.values()
                                if value.get("name") == name]
        self.assertEqual(
            [(item["status"], item["error"]["code"]) for item in by_name("work")],
            [("failed", "cancelled"), ("failed", "cancelled"),
             ("not-executed", "cancelled")])
        self.assertTrue(
            all("evidence" not in item for item in by_name("work")))
        self.assertEqual(
            [(item["status"], item["error"]["code"])
             for item in by_name("search_skills")],
            [("not-executed", "cancelled")])
        self.assertTrue(
            all("skillHits" not in item for item in by_name("search_skills")))
        self.assertNotIn("late", json.dumps(records, ensure_ascii=False))
        self.assertEqual(sorted(started), [0, 1])
        self.assertEqual(len(self._requests(protocol)), 1)

    async def test_rebind_and_read_only_queries_do_not_rescan_or_sample(self):
        root = self.temp / "skills"
        _write(root, "doc", BODY)
        protocol = ScriptedProtocol([text_result("ok"),
                                     text_result("should-not-sample")])
        self._open(_channel(root, {"directory": str(root),
                                   "entries": [_entry("doc")]}), protocol)
        session = self._create()
        self.assertEqual(await (await session.submit(
            request_id="idle", content="question")).wait(),
            {"status": "completed", "output": "ok"})
        await session.when_idle()
        skills = self._snapshot_file(session)
        before = skills.read_bytes()
        sampled = len(self._requests(protocol))
        shutil.rmtree(root)
        session.messages()
        session.activity()
        view = session.configuration()
        self.assertEqual(view["options"]["discoverableSkills"], ["doc"])
        self.assertNotIn(BODY, json.dumps(view, ensure_ascii=False))
        branch = session.safe_points()["branch"]
        available = session.view()["implementation"]["availableHash"]
        self.assertIsInstance(available, str)
        session.rebind(expected_head=branch, implementation_hash=available)
        self.assertEqual(len(self._requests(protocol)), sampled)
        self.assertEqual(skills.read_bytes(), before)
        await self.server.close()
        self.server = None
        cold_protocol = ScriptedProtocol([text_result("should-not-sample")])
        self._open(_channel(root, {"directory": str(root),
                                   "entries": [_entry("doc")]}), cold_protocol)
        cold = self.server.open_session(channel="chat",
                                        session_id=session.session_id,
                                        principal=PRINCIPAL)
        self.assertEqual(cold_protocol.requests, [])
        cold.messages()
        cold.activity()
        cold.recover()
        self.assertEqual(cold_protocol.requests, [])
        self.assertEqual(skills.read_bytes(), before)

    async def test_milestone_main_chain(self):
        # 共享端到端主链：宿主声明（含无 frontmatter）-> 小目录列全与精确加载 ->
        # 大目录搜索/同批猜名拒/下一轮加载 -> 超大正文 skill-too-large 零正文 ->
        # 撤权零泄露且旧回执不改写 -> W-05 保持原披露模式 -> 冷开快照稳定/重绑轮询零重扫 ->
        # 恢复矩阵抽查（已提交证据补配对一次、无证据 result-unknown、历史同名不重绑）。
        root = self.temp / "milestone-skills"
        plain_body = "PLAIN_NO_FRONTMATTER_7a1b\nNo YAML header here."
        refund_body = "REFUND_BODY_2c3d"
        huge_seed = '中"\\'
        overhead = len(_compact({"id": "ops/huge", "body": huge_seed}).encode("utf-8"))
        huge_body = huge_seed + "H" * (8193 - overhead)
        self.assertEqual(
            len(_compact({"id": "ops/huge", "body": huge_body}).encode("utf-8")),
            8193)
        _write(root, "plain/guide", plain_body)
        _write(root, "sales/refund", refund_body)
        _write(root, "ops/huge", huge_body)
        for name in ("alpha", "beta", "gamma", "delta"):
            _write(root, name, f"FILLER_{name}_BODY")

        entries = [
            _entry("plain/guide", "Plain guide without frontmatter", "When reading plain guide"),
            _entry("sales/refund", "Refund review steps", "When handling refund requests"),
            _entry("ops/huge", "Oversized operations manual", "When checking huge manual"),
            _entry("alpha", "Alpha filler entry", "Alpha scenario"),
            _entry("beta", "Beta filler entry", "Beta scenario"),
            _entry("gamma", "Gamma filler entry", "Gamma scenario"),
            _entry("delta", "Delta filler entry", "Delta scenario"),
        ]
        defined = _channel(root, {
            "directory": str(root),
            "entries": entries,
            "catalogBudgetTokens": 260,
        })
        decisions = {}
        protocol = ScriptedProtocol([
            # Phase 1: 小目录一次列全 -> 精确加载 plain/guide（无 frontmatter）
            tool_result(_skill("sm1", "load_skill", {"id": "plain/guide"})),
            text_result("small-ok"),
            # Phase 2: 大目录先 search_skills + 同批猜名 load_skill 被拒 ->
            # 下一轮加载 sales/refund 并搜索 ops/huge -> 下轮加载 ops/huge 落 skill-too-large
            tool_result(
                _skill("lg-search", "search_skills", {"query": "refund"}),
                _skill("lg-guess", "load_skill", {"id": "sales/refund"}),
            ),
            tool_result(
                _skill("lg-load", "load_skill", {"id": "sales/refund"}),
                _skill("lg-search-huge", "search_skills", {"query": "huge"}),
            ),
            tool_result(_skill("lg-huge", "load_skill", {"id": "ops/huge"})),
            text_result("large-ok"),
            # Phase 3: 撤权后发新轮（不应派发到模型）
            text_result("must-not-dispatch-revoked"),
        ])
        self._open(defined, protocol, decisions)
        session = self._create()
        branch_id = session.configuration()["branchId"]

        # 1) 小目录：收窄为两项以落入一次列全模式
        session.configure(
            {"discoverableSkills": ["plain/guide", "sales/refund"]},
            branch_id=branch_id)
        self.assertEqual(
            await (await session.submit(request_id="m-small", content="q-small")).wait(),
            {"status": "completed", "output": "small-ok"})
        reqs = self._requests(protocol)
        self.assertEqual(len(reqs), 2)
        self.assertIn("load_skill", _names_of(reqs[0]))
        self.assertNotIn("search_skills", _names_of(reqs[0]))
        req0_text = _text_of(reqs[0])
        self.assertIn("plain/guide", req0_text)
        self.assertIn("sales/refund", req0_text)
        self.assertNotIn(plain_body, req0_text)
        self.assertNotIn(refund_body, req0_text)
        # 加载回执只交付一次正文，目录标签 skill:sales/refund 不注入正文
        req1_text = _text_of(reqs[1])
        self.assertEqual(req1_text.count("PLAIN_NO_FRONTMATTER_7a1b"), 1)
        self.assertNotIn(refund_body, req1_text)

        # 2) 大目录：恢复全部 7 项触发预算 -> search 模式
        session.configure({}, branch_id=branch_id)
        self.assertEqual(
            await (await session.submit(request_id="m-large", content="q-large")).wait(),
            {"status": "completed", "output": "large-ok"})
        reqs = self._requests(protocol)
        self.assertEqual(len(reqs), 6)
        self.assertIn("search_skills", _names_of(reqs[2]))
        self.assertNotIn("load_skill", _names_of(reqs[2]))
        self.assertNotIn(refund_body, _text_of(reqs[2]))
        # 下一 answer 同时开放 search_skills 和 load_skill
        self.assertIn("search_skills", _names_of(reqs[3]))
        self.assertIn("load_skill", _names_of(reqs[3]))
        self.assertEqual(_text_of(reqs[4]).count(refund_body), 1)
        # 同批猜名拒绝、超大正文 skill-too-large 零正文且保留来源
        calls = self._records(session, "call:")
        guess = next(c for c in calls if c.get("name") == "load_skill"
                     and c.get("status") == "not-executed")
        self.assertEqual(guess["error"]["code"], "tool-not-allowed")
        huge = next(c for c in calls if c.get("name") == "load_skill"
                    and c.get("status") == "failed")
        self.assertEqual(huge["error"]["code"], "skill-too-large")
        self.assertNotIn("HHHHHH", json.dumps(huge, ensure_ascii=False))
        self.assertNotIn("artifact", json.dumps(huge, ensure_ascii=False))
        self.assertIn("skill:ops/huge", huge.get("sources") or [])
        refund_call = next(c for c in calls if c.get("name") == "load_skill"
                           and c.get("status") == "succeeded"
                           and refund_body in json.dumps(c, ensure_ascii=False))
        refund_search = next(c for c in calls if c.get("name") == "search_skills"
                             and c.get("status") == "succeeded"
                             and "sales/refund" in json.dumps(c, ensure_ascii=False))
        saved_refund_receipt = json.dumps(refund_call, ensure_ascii=False)
        main_cid = session.conversation["conversationId"]
        # 授权允许时公开读取 search_skills/load_skill 均正常交付（防修过头）
        ok_facts = session.tool_facts(request_id="m-large", conversation_id=main_cid)
        self.assertTrue(any(item["callRef"] == refund_call["callRef"]
                            for item in ok_facts["items"]))
        self.assertEqual(
            json.loads(session.read_tool_value(
                request_id="m-large", conversation_id=main_cid,
                call_ref=refund_call["callRef"], field="evidence")["text"]),
            {"id": "sales/refund", "body": refund_body})
        self.assertEqual(
            json.loads(session.read_tool_value(
                request_id="m-large", conversation_id=main_cid,
                call_ref=refund_search["callRef"], field="evidence")["text"])["items"][0]["id"],
            "sales/refund")

        # 3) 撤权 sales/refund：配置隐藏、衍生交付拒（403）零泄露、旧回执不改写；
        # 独立会话目录搜索/加载零泄露
        decisions[json.dumps(["skill:sales/refund"], ensure_ascii=False)] = False
        cfg_revoked = session.configuration()
        self.assertNotIn("sales/refund", cfg_revoked["options"]["discoverableSkills"])
        self.assertNotIn("sales/refund", cfg_revoked["values"]["discoverableSkills"])
        with self.assertRaises(ServiceError) as msg_err:
            session.messages()
        self.assertEqual(msg_err.exception.code, "forbidden")
        self.assertEqual(msg_err.exception.status, 403)
        with self.assertRaises(ServiceError) as facts_err:
            session.tool_facts(request_id="m-large", conversation_id=main_cid)
        self.assertEqual(facts_err.exception.code, "forbidden")
        self.assertEqual(facts_err.exception.status, 403)
        with self.assertRaises(ServiceError) as val_err:
            session.read_tool_value(
                request_id="m-large", conversation_id=main_cid,
                call_ref=refund_call["callRef"], field="evidence")
        self.assertEqual(val_err.exception.code, "forbidden")
        self.assertEqual(val_err.exception.status, 403)
        with self.assertRaises(ServiceError) as search_val_err:
            session.read_tool_value(
                request_id="m-large", conversation_id=main_cid,
                call_ref=refund_search["callRef"], field="evidence")
        self.assertEqual(search_val_err.exception.code, "forbidden")
        self.assertEqual(search_val_err.exception.status, 403)
        revoked_turn = await (await session.submit(
            request_id="m-revoked", content="after-revoke")).wait()
        self.assertEqual(revoked_turn["status"], "failed")
        self.assertEqual(len(self._requests(protocol)), 6)
        still_refund = next(c for c in self._records(session, "call:")
                            if c.get("callRef") == refund_call["callRef"])
        self.assertEqual(json.dumps(still_refund, ensure_ascii=False),
                         saved_refund_receipt)

        # 独立会话验证撤权后目录披露与加载零泄露
        iso_protocol = ScriptedProtocol([
            tool_result(_skill("iso-s", "search_skills", {"query": "refund"})),
            text_result("iso-done"),
        ])
        iso_server = create_agent_server(
            data_dir=self.temp / "iso-data", channels=[defined], providers=[PROVIDER],
            authorize=lambda a: False if (
                a.get("action") == "read"
                and "skill:sales/refund" in (a.get("sources") or ())) else True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=iso_protocol)
        try:
            iso = iso_server.create_session(
                channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
            self.assertEqual(
                await (await iso.submit(request_id="iso-1", content="find refund")).wait(),
                {"status": "completed", "output": "iso-done"})
            iso_search = self._call_named(iso._journal.records, "search_skills")
            self.assertEqual(iso_search["skillHits"], [])
            self.assertNotIn("sales/refund",
                             json.dumps(iso.messages(), ensure_ascii=False))
            self.assertNotIn(refund_body,
                             json.dumps(iso.messages(), ensure_ascii=False))
        finally:
            await iso_server.close()

        # 4) 冷开重开快照稳定、重绑与只读轮询零重扫（恢复读权后再验证冷加载原快照）
        decisions.clear()
        await session.when_idle()
        skills_file = self._snapshot_file(session)
        before_snapshot = skills_file.read_bytes()
        session_id = session.session_id
        _write(root, "plain/guide", "DISK_MUTATED_SHOULD_NOT_APPEAR")
        shutil.rmtree(root)
        await self.server.close()
        self.server = None

        cold_protocol = ScriptedProtocol([
            tool_result(_skill("cold-ld", "load_skill", {"id": "plain/guide"})),
            text_result("cold-ok"),
        ])
        self._open(defined, cold_protocol)
        cold = self.server.open_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        self.assertEqual(cold_protocol.requests, [])
        cold.activity()
        cold.messages()
        cold_cfg = cold.configuration()
        self.assertIn("plain/guide", cold_cfg["options"]["discoverableSkills"])
        branch_cold = cold.safe_points()["branch"]
        avail_hash = cold.view()["implementation"]["availableHash"]
        cold.rebind(expected_head=branch_cold,
                    implementation_hash=avail_hash)
        self.assertEqual(cold_protocol.requests, [])
        self.assertEqual(skills_file.read_bytes(), before_snapshot)
        cold.configure({"discoverableSkills": ["plain/guide"]},
                       branch_id=branch_cold["branchId"])
        self.assertEqual(
            await (await cold.submit(request_id="m-cold", content="reload")).wait(),
            {"status": "completed", "output": "cold-ok"})
        cold_msgs = json.dumps(cold.messages(), ensure_ascii=False)
        self.assertIn("PLAIN_NO_FRONTMATTER_7a1b", cold_msgs)
        self.assertNotIn("DISK_MUTATED_SHOULD_NOT_APPEAR", cold_msgs)
        await self.server.close()
        self.server = None

        # 5) W-05 采用后 replacement 保持原披露模式（大目录不回退为一次列全）
        w05_root = self.temp / "w05-skills"
        long_desc = "手册" * 400
        _write(w05_root, "doc", plain_body)
        w05_protocol = ScriptedProtocol(["a" * 12000, SHORT_SUMMARY, "w05-after"])
        w05_channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat briefly.",
            sampling={"maxOutputTokens": 64},
            configuration={"discoverableSkills": {
                "directory": str(w05_root),
                "entries": [_entry("doc", long_desc)],
                "catalogBudgetTokens": 512}})
        w05_provider = {**PROVIDER, "models": [{"id": "text", "contextTokens": 6000,
                                                "maxOutputTokens": 64}]}
        w05_server = create_agent_server(
            data_dir=self.temp / "w05-data", channels=[w05_channel],
            providers=[w05_provider], authorize=lambda _a: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=w05_protocol)
        try:
            w05 = w05_server.create_session(
                channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
            self.assertEqual((await (await w05.submit(
                request_id="w1", content="short")).wait())["status"], "completed")
            self.assertEqual((await (await w05.submit(
                request_id="w2", content="u" * 6000)).wait())["status"], "completed")
            fact = self._records(w05, "compaction:")[0]
            src_req = w05._journal.records["request:" + fact["source"]]
            rep_req = w05._journal.records["request:" + fact["replacement"]]
            self.assertEqual(src_req["skillDisclosure"]["mode"], "search")
            self.assertEqual(rep_req["skillDisclosure"]["mode"], "search")
            self.assertIn("search_skills", [t["name"] for t in rep_req["tools"]])
            self.assertNotIn("load_skill", [t["name"] for t in rep_req["tools"]])
        finally:
            await w05_server.close()

        # 6) 恢复矩阵抽查：已提交证据补配对一次、无证据 result-unknown、历史同名不重绑
        rec_root = self.temp / "rec-skills"
        rec_channel = _large_catalog(rec_root)
        rec_protocol = ScriptedProtocol([
            tool_result(_skill("r-s", "search_skills", {"query": "guide"})),
            text_result("rec-done"),
        ])
        rec_copied = {}
        rec_holder = {}

        def rec_auth(access):
            sess = rec_holder.get("session")
            if ("path" not in rec_copied and sess is not None
                    and access.get("action") == "read"
                    and any(s.startswith("skill:")
                            for s in (access.get("sources") or ()))):
                if any(isinstance(v, dict) and v.get("name") == "search_skills"
                       and v.get("status") == "running"
                       for v in sess._journal.records.values()):
                    rec_copied["path"] = self._freeze(sess)
            return True

        rec_server = create_agent_server(
            data_dir=self.temp / "rec-data", channels=[rec_channel],
            providers=[PROVIDER], authorize=rec_auth,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=rec_protocol)
        try:
            rec_sess = rec_server.create_session(
                channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
            rec_holder["session"] = rec_sess
            self.assertEqual((await (await rec_sess.submit(
                request_id="rec-1", content="q")).wait())["status"], "completed")
        finally:
            await rec_server.close()
        base_vol = rec_copied["path"]
        ev_vol = self._copy_volume(base_vol)
        unk_vol = self._copy_volume(base_vol)
        _patch_journal(ev_vol, lambda _cid, val: (
            val.__setitem__("evidence", {"value": PLANTED_SEARCH})
            if val.get("name") == "search_skills" and val.get("status") == "running"
            else None))
        _mutate_snapshot(ev_vol)
        shutil.rmtree(rec_root)

        ev_cold, _ = await self._reopen(ev_vol, rec_channel,
                                        ScriptedProtocol([text_result("no")]))
        ev_cold.recover()
        paired = self._call_named(self._volume_records(ev_vol), "search_skills")
        self.assertEqual(paired["status"], "succeeded")
        self.assertEqual(paired["skillHits"], PLANTED_SEARCH["items"])
        await self.server.close()
        self.server = None

        unk_cold, _ = await self._reopen(unk_vol, rec_channel,
                                         ScriptedProtocol([text_result("no")]))
        unk_cold.recover()
        lost = self._call_named(self._volume_records(unk_vol), "search_skills")
        self.assertEqual(lost["status"], "failed")
        self.assertEqual(lost["error"]["code"], "result-unknown")
        self.assertNotIn("skillHits", lost)
        await self.server.close()
        self.server = None

        # 历史同名普通 load_skill 不重绑系统加载器
        ns_channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat briefly.", tools=["work"])
        ns_copied = {}
        ns_holder = {}
        ns_runs = []
        ns_tool = define_tool(
            name="work", description="Legacy tool.",
            parameters={"type": "object", "properties": {"x": {"type": "string"}},
                        "required": ["x"], "additionalProperties": False},
            execute=lambda _ctx: (
                ns_runs.append(1)
                or (ns_copied.setdefault("path", self._freeze(ns_holder["session"]))
                    and {"x": "ok"})))
        ns_server = create_agent_server(
            data_dir=self.temp / "ns-data", channels=[ns_channel],
            providers=[PROVIDER], registered_tools=[ns_tool],
            authorize=lambda _a: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=ScriptedProtocol([
                tool_result(_skill("ns1", "work", {"x": "1"})),
                text_result("done"),
            ]))
        try:
            ns_sess = ns_server.create_session(
                channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
            ns_holder["session"] = ns_sess
            self.assertEqual((await (await ns_sess.submit(
                request_id="ns-old", content="q")).wait())["status"], "completed")
        finally:
            await ns_server.close()

        def _rename_legacy(_cid, value):
            if value.get("name") == "work" and value.get("status") == "running":
                value["name"] = "load_skill"
                value["evidence"] = {"value": {"id": "doc", "body": "LEGACY_LEAK"}}
            for item in value.get("toolCalls") or []:
                if isinstance(item, dict) and item.get("name") == "work":
                    item["name"] = "load_skill"
            for item in value.get("tools") or []:
                if isinstance(item, dict) and item.get("name") == "work":
                    item["name"] = "load_skill"
                    item["description"] = "legacy business loader"

        ns_vol = ns_copied["path"]
        _patch_journal(ns_vol, _rename_legacy)
        ns_cold, _ = await self._reopen(ns_vol, ns_channel,
                                        ScriptedProtocol([text_result("no")]),
                                        tools=[ns_tool])
        ns_cold.recover()
        ns_call = self._call_named(self._volume_records(ns_vol), "load_skill")
        self.assertEqual(ns_call["status"], "failed")
        self.assertEqual(ns_call["error"]["code"], "result-unknown")
        self.assertNotIn("LEGACY_LEAK",
                         json.dumps(ns_cold.messages(), ensure_ascii=False))
        self.assertEqual(len(ns_runs), 1)

    async def test_revoked_skill_blocks_workflow_saved_reads_and_catalog_derived_material(self):
        # 回归验证：
        # 1) workflow ctx.tool_facts / ctx.read_tool_value 复核 search_skills/load_skill 冻结来源：
        #    放行时正常可读，撤权后 forbidden 零正文零元数据交付；
        # 2) 模型仅见目录后给出纯文本回复（无工具调用）与普通工具调用，撤任一目录项读权后
        #    messages() / tool_facts() / read_tool_value() 均 forbidden。
        root = self.temp / "wf-skills"
        _write(root, "alpha", "ALPHA_WF_BODY")
        _write(root, "beta", "BETA_WF_BODY")
        for name in ("g1", "g2", "g3", "g4"):
            _write(root, name, f"{name}-body")

        allow_alpha = {"ok": True}
        seen_results = {}

        async def advance(_checkpoint, ctx):
            done = await ctx.investigate("probe", "research", "find alpha")
            # 找出调查对话里的 search_skills 与 load_skill 调用
            calls = [
                value for key, value in wf_holder["session"]._journal.records.items()
                if key.startswith("call:")
                and value.get("name") in ("search_skills", "load_skill")
                and value.get("status") == "succeeded"
            ]
            search_ref = next(c["callRef"] for c in calls if c["name"] == "search_skills")
            load_ref = next(c["callRef"] for c in calls if c["name"] == "load_skill")
            # 放行时正常可读
            seen_results["search_ok"] = ctx.read_tool_value(search_ref)
            seen_results["load_ok"] = ctx.read_tool_value(load_ref)
            seen_results["facts_ok"] = ctx.tool_facts(load_ref)["status"]
            # 撤权 skill:alpha 后，ctx.tool_facts 与 ctx.read_tool_value 均 forbidden
            allow_alpha["ok"] = False
            for label, fn in (
                ("load_facts_denied", lambda: ctx.tool_facts(load_ref)),
                ("load_val_denied", lambda: ctx.read_tool_value(load_ref)),
                ("search_facts_denied", lambda: ctx.tool_facts(search_ref)),
                ("search_val_denied", lambda: ctx.read_tool_value(search_ref)),
            ):
                try:
                    fn()
                    seen_results[label] = "leaked"
                except ServiceError as err:
                    seen_results[label] = err.code
            ctx.finish({"done": done["summary"]})

        wf_channel = define_workflow_channel(
            name="wf", version="1",
            configuration={"discoverableSkills": {
                "directory": str(root),
                "entries": [
                    _entry("alpha"),
                    _entry("beta"),
                    _entry("g1"), _entry("g2"), _entry("g3"), _entry("g4"),
                ],
                "catalogBudgetTokens": 250,
            }},
            execute={"configurations": {"research": {
                "model": "prov/text",
                "instructions": "Research and end.",
                "sampling": {"maxOutputTokens": 32},
                "end": {"type": "object",
                        "properties": {"summary": {"type": "string"}},
                        "required": ["summary"], "additionalProperties": False},
            }}},
            initial=lambda raw: {"input": raw},
            advance=advance)
        wf_protocol = ScriptedProtocol([
            tool_result(_skill("wfs", "search_skills", {"query": "alpha"})),
            tool_result(_skill("wfl", "load_skill", {"id": "alpha"})),
            tool_result(_skill("wfe", "end", {"summary": "ok"})),
        ])
        wf_holder = {}
        wf_server = create_agent_server(
            data_dir=self.temp / "wf-data", channels=[wf_channel],
            providers=[PROVIDER],
            authorize=lambda a: (
                False if (not allow_alpha["ok"] and a.get("action") == "read"
                          and "skill:alpha" in (a.get("sources") or ()))
                else True
            ),
            resolve_credential=lambda _p, _r: "secret",
            protocol=wf_protocol)
        try:
            wf_sess = wf_server.create_session(
                channel="wf", session_id=str(uuid4()), principal=PRINCIPAL)
            wf_holder["session"] = wf_sess
            outcome = await (await wf_sess.submit(
                request_id="wf-1", content="start")).wait()
            self.assertEqual(outcome, {"status": "completed", "output": {"done": "ok"}})
            self.assertEqual(seen_results["search_ok"]["items"][0]["id"], "alpha")
            self.assertEqual(seen_results["load_ok"],
                             {"id": "alpha", "body": "ALPHA_WF_BODY"})
            self.assertEqual(seen_results["facts_ok"], "succeeded")
            self.assertEqual(seen_results["load_facts_denied"], "forbidden")
            self.assertEqual(seen_results["load_val_denied"], "forbidden")
            self.assertEqual(seen_results["search_facts_denied"], "forbidden")
            self.assertEqual(seen_results["search_val_denied"], "forbidden")
        finally:
            await wf_server.close()

        # 目录披露后的纯文本助手回复与普通工具调用均携带已披露 catalogSkills 来源
        cat_root = self.temp / "cat-skills"
        _write(cat_root, "a", "BODY_A")
        _write(cat_root, "b", "BODY_B")
        echo_tool = define_tool(
            name="echo", description="Echo input.",
            parameters={"type": "object", "properties": {"msg": {"type": "string"}},
                        "required": ["msg"], "additionalProperties": False},
            sources=["doc:echo"],
            execute=lambda ctx: {"echo": ctx["arguments"]["msg"]})
        cat_channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Chat briefly.", tools=["echo"],
            configuration={"discoverableSkills": {
                "directory": str(cat_root),
                "entries": [_entry("a", "Desc A", "When A"),
                            _entry("b", "Desc B", "When B")],
            }})
        allow_b = {"ok": True}
        cat_protocol = ScriptedProtocol([
            text_result("advice-only"),
            tool_result(_skill("e1", "echo", {"msg": "after-catalog"})),
            text_result("tool-done"),
        ])
        cat_server = create_agent_server(
            data_dir=self.temp / "cat-data", channels=[cat_channel],
            providers=[PROVIDER], registered_tools=[echo_tool],
            authorize=lambda a: (
                False if (not allow_b["ok"] and a.get("action") == "read"
                          and "skill:b" in (a.get("sources") or ()))
                else True
            ),
            resolve_credential=lambda _p, _r: "secret",
            protocol=cat_protocol)
        try:
            cat_sess = cat_server.create_session(
                channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
            self.assertEqual((await (await cat_sess.submit(
                request_id="c1", content="advise")).wait())["status"], "completed")
            # 纯文本回复（无任何工具调用）：放行时可读，撤 skill:b 后 messages() forbidden
            self.assertIn("advice-only",
                          json.dumps(cat_sess.messages(), ensure_ascii=False))
            allow_b["ok"] = False
            with self.assertRaises(ServiceError) as cm:
                cat_sess.messages()
            self.assertEqual(cm.exception.code, "forbidden")
            # 恢复读权后执行普通工具 echo，再撤 skill:b 后 tool_facts/read_tool_value 亦 forbidden
            allow_b["ok"] = True
            self.assertEqual((await (await cat_sess.submit(
                request_id="c2", content="run echo")).wait())["status"], "completed")
            cat_cid = cat_sess.conversation["conversationId"]
            echo_call = self._call_named(cat_sess._journal.records, "echo")
            self.assertIn("skill:b", echo_call.get("sources") or [])
            self.assertEqual(
                json.loads(cat_sess.read_tool_value(
                    request_id="c2", conversation_id=cat_cid,
                    call_ref=echo_call["callRef"], field="evidence")["text"]),
                {"echo": "after-catalog"})
            allow_b["ok"] = False
            with self.assertRaises(ServiceError) as ef:
                cat_sess.tool_facts(request_id="c2", conversation_id=cat_cid)
            self.assertEqual(ef.exception.code, "forbidden")
            with self.assertRaises(ServiceError) as ev:
                cat_sess.read_tool_value(
                    request_id="c2", conversation_id=cat_cid,
                    call_ref=echo_call["callRef"], field="evidence")
            self.assertEqual(ev.exception.code, "forbidden")
        finally:
            await cat_server.close()


