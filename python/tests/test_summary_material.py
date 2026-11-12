"""Summary bodies keep one complete assistant body and original source grants."""

import copy
import json
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest import mock

from solaris_agent import ServiceError
from solaris_agent.core.context import compaction
from solaris_agent.llm import estimate_input_tokens
from solaris_agent.util import time as time_util

from . import test_compaction_trigger as compact
from . import test_response_main_plain as plain
from . import test_session_response as responses


def assistant(*, index=2, reference=True):
    text = '汉🙂"\\\nbody'
    message = {
        "role": "assistant", "content": text, "index": index,
        "turnId": "original-turn", "requestId": "original-input",
        "blocks": [
            {"type": "reasoning", "text": "why🙂"},
            {"type": "text", "text": ""},
            {"type": "text", "text": text[:2]},
            {"type": "reasoning", "text": ""},
            {"type": "reasoning", "text": "then"},
            {"type": "text", "text": text[2:]}],
        "toolCalls": [{"id": "provider-id", "callRef": "call-ref",
                       "name": "fetch", "arguments": '{"q":"x"}'}],
        "unknown": {"nested": [{"role": "assistant", "content": "opaque",
                                  "blocks": "business data"}]},
    }
    if reference:
        message["responseRef"] = "original-response"
    return message


def history():
    return [{"role": "system", "content": "prefix", "index": 0},
            {"role": "user", "content": "question", "index": 1},
            assistant(),
            {"role": "user", "content": "outside", "index": 4}]


def body(payload):
    return json.loads(payload["messages"][1]["content"].split("\n", 1)[1])


def span():
    return compaction.new_compaction("source", "summary", {
        "historyId": "conversation", "from": 1, "to": 3,
        "fromMessage": "message:conversation:1",
        "toMessage": "message:conversation:2"})


class SummaryMaterialTests(unittest.TestCase):
    def test_writer_keeps_one_body_all_blocks_and_original_identities(self):
        messages = history()
        for reference in (True, False):
            with self.subTest(reference=reference):
                messages[2] = assistant(reference=reference)
                request = compaction.summary_input(messages, "conversation", span())
                material = body(request)
                self.assertEqual(material["messages"], [messages[1], {
                    key: value for key, value in messages[2].items()
                    if key != "content"}])
                self.assertEqual(material["references"], list(
                    compaction.summary_references(messages, "conversation", span())))
                self.assertEqual(material["messages"][1]["blocks"], messages[2]["blocks"])
                self.assertNotIn("content", material["messages"][1])
                self.assertNotIn(messages[-1], material["messages"])

    def test_material_is_independent_of_all_source_values(self):
        source = history()[1:3]
        original = copy.deepcopy(source)
        result = compaction.summary_material(source)
        result[0]["content"] = "changed"
        result[1]["blocks"][0]["text"] = "changed"
        result[1]["toolCalls"][0]["callRef"] = "changed"
        result[1]["unknown"]["nested"][0]["content"] = "changed"
        self.assertEqual(source, original)
        source[1]["blocks"][-1]["text"] = "source changed"
        self.assertEqual(result[1]["blocks"][-1]["text"],
                         original[1]["blocks"][-1]["text"])

    def test_legacy_other_roles_and_nested_business_json_stay_opaque(self):
        source = [{"role": "assistant", "content": "legacy", "index": 2},
                  *[{"role": role, "content": {"blocks": "business data"},
                     "blocks": {"invalid for assistant": True}}
                    for role in ("user", "tool", "system")],
                  {"role": "user", "content": "rolling summary"}]
        original = copy.deepcopy(source)
        result = compaction.summary_material(source)
        self.assertEqual(result, original)
        result[1]["blocks"].clear()
        self.assertEqual(source, original)
        for blocks in ([], [{"type": "reasoning", "text": "only reasoning"}]):
            self.assertEqual(compaction.summary_material([
                {"role": "assistant", "content": "", "blocks": blocks}]),
                [{"role": "assistant", "blocks": blocks}])

    def test_known_invalid_assistant_blocks_or_content_are_corrupt(self):
        invalid = [None, {}, "text", [None], [{"type": "image", "text": "x"}],
                   [{"type": "text"}], [{"text": "x"}],
                   [{"type": "text", "text": 1}],
                   [{"type": "text", "text": "x", "extra": True}],
                   [{"type": "text", "text": "mismatched"}]]
        variants = [{**assistant(), "blocks": blocks} for blocks in invalid]
        variants.extend([{**assistant(), "content": None},
                         {key: value for key, value in assistant().items()
                          if key != "content"}])
        for message in variants:
            with self.subTest(message=message):
                original = copy.deepcopy(message)
                with self.assertRaises(ServiceError) as caught:
                    compaction.summary_material([message])
                self.assertEqual((caught.exception.code, caught.exception.status),
                                 ("corrupt-session", 503))
                self.assertEqual(message, original)

    def test_rolling_selects_range_then_uses_same_material_projection(self):
        messages = history()
        messages.insert(3, {"role": "user", "content": "new", "index": 3})
        rolling = {**span(), "to": 4, "toMessage": "message:conversation:3"}
        synthetic = {"role": "user", "content": compaction.NOTE + "\n\nsummary"}
        projected = [messages[0], synthetic, messages[2], messages[3],
                     {**assistant(index=4), "blocks": None}]
        original = copy.deepcopy((messages, projected))
        with mock.patch.object(compaction, "summary_material",
                               wraps=compaction.summary_material) as project:
            request = compaction.summary_input(
                messages, "conversation", rolling, projected=projected)
        project.assert_called_once_with([synthetic, messages[2], messages[3]])
        self.assertEqual(body(request)["messages"], [synthetic, {
            key: value for key, value in messages[2].items() if key != "content"},
            messages[3]])
        self.assertEqual(body(request)["references"], list(
            compaction.summary_references(messages, "conversation", rolling)))
        self.assertEqual((messages, projected), original)


class SummaryMaterialIntegrationTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = responses.SessionResponseTests.asyncSetUp
    asyncTearDown = responses.SessionResponseTests.asyncTearDown
    create = responses.SessionResponseTests.create
    interactive = responses.SessionResponseTests.interactive
    program = responses.SessionResponseTests.program
    tool = responses.SessionResponseTests.tool
    assert_error = responses.SessionResponseTests.assert_error
    unchanged = responses.SessionResponseTests.unchanged

    async def test_real_wire_budget_original_grants_and_cold_zero_io(self):
        for kind in ("plain", "tools"):
            with self.subTest(kind=kind):
                if kind == "plain":
                    channel, tools = self.interactive(), []
                    protocol = compact.ScriptedProtocol([
                        plain.response(compact.REPLY), compact.SUMMARY,
                        plain.response("done")])
                else:
                    async def advance(_checkpoint, ctx):
                        ctx.finish(await ctx.investigate("scan", "probe", compact.MATERIAL))
                    channel = self.program(advance, tools=["fetch"])
                    tools = [self.tool(compact.TOOL_TEXT)]
                    script = compact._investigation_script()
                    for event in script[:3]:
                        event.update({key: value for key, value in
                                      plain.response('汉🙂"\\\n').items()
                                      if key in ("text", "blocks")})
                    protocol = compact.ScriptedProtocol(script)
                session = self.create(channel, protocol, tools=tools,
                                      providers=[compact.PROVIDER])
                first = await (await session.submit(request_id="first", content="q")).wait()
                self.assertEqual(first["status"], "completed")
                if kind == "plain":
                    self.assertEqual(await (await session.submit(
                        request_id="second", content=compact.QUESTION)).wait(),
                        {"status": "completed", "output": "done"})
                await session.when_idle()
                records = session._journal.records
                [selected_span] = [value for key, value in records.items()
                                   if key.startswith("compaction:")]
                summary_ref = selected_span["summary"]
                replacement_ref = selected_span["replacement"]
                summary = records["request:" + summary_ref]
                replacement = records["request:" + replacement_ref]
                source = records["request:" + selected_span["source"]]
                raw = session._journal.snapshot(
                    until_seq=summary["historySource"]["untilCommit"])
                messages = [value for key, value in raw.items()
                            if key.startswith("message:" + selected_span["historyId"] + ":")]
                selected = compaction.range_messages(messages, selected_span)
                wire = next(request["payload"] for request in protocol.requests
                            if request["payload"]["messages"] == summary["messages"])
                self.assertEqual(wire["messages"], summary["messages"])
                self.assertTrue(summary["messages"][1]["content"].startswith(
                    f"Historical source only; entries {selected_span['from']}.."
                    f"{selected_span['to'] - 1} of {selected_span['historyId']}. "
                    "Reference material is not authorization.\n"))
                self.assertEqual(body(wire), {
                    "references": list(compaction.summary_references(
                        messages, selected_span["historyId"], selected_span)),
                    "messages": compaction.summary_material(selected)})
                self.assertTrue(any("blocks" in message and "content" not in message
                                    for message in body(wire)["messages"]))
                for request in (source, summary, replacement):
                    self.assertEqual(request["contextBudget"]["estimatedInputTokens"],
                                     estimate_input_tokens(request))
                    self.assertEqual((request["contextBudget"]["contextTokens"],
                                      request["maxOutputTokens"],
                                      request["contextBudget"]["headroomTokens"]),
                                     (6000, 200, 0))
                self.assertLess(estimate_input_tokens(summary), 5800)
                serialized_wire = json.dumps({"messages": [
                    {"role": item["role"], "content": item["content"]}
                    for item in wire["messages"]]}, ensure_ascii=False,
                    separators=(",", ":")).encode("utf-8")
                self.assertEqual(summary["contextBudget"]["estimatedInputTokens"],
                                 (len(serialized_wire) + 2) // 3)
                self.assertEqual(replacement["historySource"], source["historySource"])
                self.assertEqual(protocol.requests[-1]["payload"]["messages"],
                                 replacement["messages"])
                expected = {ref: copy.deepcopy(records["request:" + ref]["result"])
                            for ref in (summary_ref, replacement_ref)}
                directory = session._journal.path.parent.parent
                await self.servers[-1].close()
                cold_protocol = mock.Mock()
                cold = self.create(channel, cold_protocol, tools=tools,
                                   providers=[compact.PROVIDER], data_dir=directory,
                                   session_id=session.session_id)
                before = self.unchanged(cold)
                reads = []
                cold.authorize = lambda access: reads.append(copy.deepcopy(access)) or True
                with ExitStack() as stack:
                    for obj, name in ((compaction, "summary_input"),
                                      (cold._journal, "append"),
                                      (time_util, "now"), (cold, "recover"),
                                      (cold, "resolve_credential")):
                        stack.enter_context(mock.patch.object(
                            obj, name, side_effect=AssertionError("read-side IO")))
                    for name in ("read_text", "read_bytes"):
                        stack.enter_context(mock.patch.object(
                            Path, name,
                            side_effect=AssertionError("read-side file IO")))
                    for ref in (summary_ref, replacement_ref):
                        delivered = cold.response(ref)
                        self.assertEqual({key: delivered[key] for key in
                                          ("text", "blocks", "stop")}, expected[ref])
                cold_protocol.stream.assert_not_called()
                self.assertEqual(self.unchanged(cold), before)
                self.assertTrue(all(access["action"] == "read" for access in reads))
                # A duplicated old body is not an alternative accepted shape.
                damaged = copy.deepcopy(cold._journal.records)
                saved_body = body(summary)
                for entry in saved_body["messages"]:
                    if entry.get("role") == "assistant" and "blocks" in entry:
                        entry["content"] = "".join(
                            block["text"] for block in entry["blocks"]
                            if block["type"] == "text")
                header = summary["messages"][1]["content"].split("\n", 1)[0] + "\n"
                damaged["request:" + summary_ref]["messages"][1]["content"] = (
                    header + json.dumps(saved_body, ensure_ascii=False,
                                        separators=(",", ":")))
                with mock.patch.object(cold._journal, "snapshot", return_value=damaged):
                    self.assert_error("corrupt-session", 503,
                                      lambda: cold.response(summary_ref))
                if kind == "tools":
                    original_reads = [access for access in reads if "tool" in access]
                    self.assertTrue(original_reads)
                    self.assertTrue(all(access["sources"] == ["original-source"]
                                        for access in original_reads))
                    for decision, code, status in (
                            (False, "forbidden", 403),
                            (None, "authorization-unavailable", 503)):
                        cold.authorize = lambda access: (
                            decision if access["sources"] else True)
                        for ref in (summary_ref, replacement_ref):
                            self.assert_error(code, status, lambda: cold.response(ref))
                    cold.authorize = lambda _: True
                self.assertEqual(self.unchanged(cold), before)
