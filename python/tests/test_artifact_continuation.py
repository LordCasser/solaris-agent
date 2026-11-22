"""Truncated model text: the continuation marker, byte reuse, and the call link.

Aligned with the TypeScript acceptance suite (`artifact-continuation.test.ts`):
the marker is asserted byte for byte, the locator is the NUL-separated SHA-256,
the bytes are reused when the display equals the evidence artifact and stored
beside it when they differ, and the producer link commits in the same journal
batch as the receipt that carries it.
"""

import asyncio
import copy
import hashlib
import json
import re
import tempfile
import time
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel)
from solaris_agent.core.conversation.delegation import message
from solaris_agent.core.context.compaction import HEADINGS
from solaris_agent.core.tool import batch as tool_batch
from solaris_agent.core.tool import evidence
from solaris_agent.core.tool.evidence import producer_ref
from solaris_agent.core.tool.model_projection import (Producer,
                                                     parse_continuation,
                                                     parse_producer_call_ref,
                                                     receipt_projection)
from solaris_agent.core.tool.read_artifact import encode_page
from solaris_agent.definitions import define_tool

from .fakes import PROVIDER, PRINCIPAL, make_interactive_server
from .test_delegation import (CHILD_MARKER, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, observe_child)
from .test_send_material_sources import Authority, send_to_parent

SESSION_ID = "11111111-1111-4111-8111-111111111111"
CALL_REF = "22222222-2222-4222-8222-222222222222"
OTHER_CALL = "33333333-3333-4333-8333-333333333333"

_MARKER = re.compile(
    r"^(?P<prefix>[\s\S]*)\n\[truncated model text; "
    r"source=(?P<kind>evidence|projection)]\n"
    r'read_artifact\(\{"artifactRef":"(?P<ref>p1\.[0-9a-f]{64})",'
    r'"offset":(?P<offset>\d+),"limit":8192\}\)$')


def text_result(text):
    """One plain completion result event."""
    return {"type": "result", "text": text, "stop": "stop"}


def tool_result(*calls):
    """One tool-call result event; each call is a (name, raw-arguments) pair."""
    return {"type": "result", "text": "", "stop": "tools",
            "toolCalls": [{"id": f"call_{index}", "name": name, "arguments": arguments}
                          for index, (name, arguments) in enumerate(calls)]}


class ScriptProtocol:
    """Protocol double yielding a scripted sequence of full result events."""

    def __init__(self, results):
        self.calls = 0
        self.requests = []
        self._results = list(results)

    def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        yield dict(self._results.pop(0))


def echo(execute=None, to_model=None):
    """One echo tool over the shared schema, with an optional display text."""
    def run(_context):
        return execute() if execute is not None else {"ok": True}
    return define_tool(name="echo", description="Echo.",
                       parameters={"type": "object"}, execute=run,
                       sources=["notes"], replay="safe", to_model=to_model)


def hashed(session_id, call_ref, kind):
    """The independent spelling of the locator, not a call into producer_ref."""
    return "p1." + hashlib.sha256(
        f"p1\0{session_id}\0{call_ref}\0{kind}".encode("utf-8")).hexdigest()


def digest_of(text):
    """The content address of one display text's UTF-8 bytes."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def assert_receipt(test, content, full, kind, ref):
    """The receipt keeps a code-point prefix plus the exact two-line marker."""
    matched = _MARKER.match(content)
    test.assertIsNotNone(matched)
    prefix = matched.group("prefix")
    offset = int(matched.group("offset"))
    test.assertEqual(matched.group("kind"), kind)
    test.assertEqual(matched.group("ref"), ref)
    # offset 是前缀本身的 UTF-8 字节数,与整份正文的前缀逐字节一致,
    # 且切点不落在多字节字符内部。
    test.assertEqual(offset, len(prefix.encode("utf-8")))
    test.assertEqual(
        content,
        f'{prefix}\n[truncated model text; source={kind}]\n'
        f'read_artifact({{"artifactRef":"{ref}","offset":{offset},"limit":8192}})')
    test.assertLessEqual(len(content.encode("utf-8")), 8192)
    full_bytes = full.encode("utf-8")
    test.assertLess(offset, len(full_bytes))
    test.assertEqual(full_bytes[:offset].decode("utf-8"), prefix)
    test.assertNotEqual(full_bytes[offset] & 0xC0, 0x80)
    test.assertTrue(full.startswith(prefix))


class ContinuationUnits(unittest.TestCase):
    """The locator spelling, the persisted link shape, and the lazy session."""

    def setUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-continuation-")
        self.directory = Path(self._temp.name)

    def tearDown(self):
        self._temp.cleanup()

    def test_producer_ref_is_the_nul_separated_sha256_and_changes_with_the_call(self):
        self.assertEqual(producer_ref(SESSION_ID, CALL_REF, "evidence"),
                         hashed(SESSION_ID, CALL_REF, "evidence"))
        self.assertEqual(producer_ref(SESSION_ID, CALL_REF, "projection"),
                         hashed(SESSION_ID, CALL_REF, "projection"))
        # 同一输入总是同一值;不同 callRef 与不同 kind 不共用定位符。
        self.assertEqual(producer_ref(SESSION_ID, CALL_REF, "evidence"),
                         producer_ref(SESSION_ID, CALL_REF, "evidence"))
        self.assertNotEqual(producer_ref(SESSION_ID, CALL_REF, "evidence"),
                            producer_ref(SESSION_ID, OTHER_CALL, "evidence"))
        self.assertNotEqual(producer_ref(SESSION_ID, CALL_REF, "evidence"),
                            producer_ref(SESSION_ID, CALL_REF, "projection"))

    def test_parse_continuation_accepts_the_exact_link_and_rejects_junk(self):
        parse_continuation({"p1": "p1." + "a" * 64, "kind": "evidence",
                            "bytes": 8062, "digest": "b" * 64})
        broken = [
            {"p1": "p1.ab", "kind": "evidence", "bytes": 1, "digest": "b" * 64},
            {"p1": "p1." + "a" * 64, "kind": "projection", "bytes": 1},
            {"p1": "p1." + "a" * 64, "kind": "evidence", "bytes": 1,
             "digest": "b" * 64, "extra": 2},
            {"p1": "p1." + "A" * 64, "kind": "evidence", "bytes": 1,
             "digest": "b" * 64},
            {"p1": "p1." + "a" * 64, "kind": "evidence", "bytes": 1,
             "digest": "b" * 63},
            {"p1": "p1." + "a" * 64, "kind": "other", "bytes": 1, "digest": "b" * 64},
            {"p1": "p1." + "a" * 64, "kind": "evidence", "bytes": -1,
             "digest": "b" * 64},
            {"p1": "p1." + "a" * 64, "kind": "evidence", "bytes": 1.0,
             "digest": "b" * 64},
            {"p1": "p1." + "a" * 64, "kind": "evidence", "bytes": True,
             "digest": "b" * 64},
            {"p1": "p1." + "a" * 64, "kind": "evidence", "bytes": 2**53,
             "digest": "b" * 64},
            {"p1": "p1." + "a" * 64, "kind": "evidence", "bytes": 1,
             "digest": "B" * 64},
            {"p1": "p1." + "a" * 64, "kind": "evidence", "bytes": 1},
            "p1." + "a" * 64,
        ]
        for shape in broken:
            with self.subTest(shape=shape):
                with self.assertRaises(ServiceError) as raised:
                    parse_continuation(shape)
                self.assertEqual(raised.exception.code, "corrupt-session")

    def test_fitting_receipt_skips_the_session_and_writes_nothing(self):
        reads = []

        def session_id():
            reads.append("session")
            return SESSION_ID

        fitting, link = receipt_projection(
            {"value": {"ok": True}}, echo(), self.directory,
            producer=Producer(CALL_REF, session_id))
        self.assertEqual(fitting, '{"ok": true}')
        self.assertIsNone(link)
        self.assertEqual(reads, [])
        self.assertEqual(list(self.directory.rglob("*.json")), [])

    def test_a_truncated_receipt_with_a_damaged_session_writes_nothing(self):
        formats = []

        def to_model(_value):
            formats.append(1)
            return "中" * 4000

        def damaged_session():
            raise ServiceError("corrupt-session", 503)

        with self.assertRaises(ServiceError) as raised:
            receipt_projection({"value": {"n": 1}}, echo(to_model=to_model),
                               self.directory,
                               producer=Producer(CALL_REF, damaged_session))
        self.assertEqual(raised.exception.code, "corrupt-session")
        # 展示文本求值了一次,但会话记录损坏时任何文件都不落盘。
        self.assertEqual(formats, [1])
        self.assertEqual(list(self.directory.rglob("*.json")), [])

    def test_parse_producer_call_ref_accepts_only_a_succeeded_read_page(self):
        parse_producer_call_ref(OTHER_CALL, CALL_REF, "read_artifact", "succeeded")
        rejected = [
            ("", "read_artifact", "succeeded"),
            ("bad ref", "read_artifact", "succeeded"),
            ("bad\nref", "read_artifact", "succeeded"),
            (CALL_REF, "read_artifact", "succeeded"),
            (OTHER_CALL, "echo", "succeeded"),
            (OTHER_CALL, "read_artifact", "failed"),
            (OTHER_CALL, "read_artifact", "running"),
            (OTHER_CALL, "read_artifact", "not-executed"),
            (None, "read_artifact", "succeeded"),
        ]
        for value, name, status in rejected:
            with self.subTest(value=value, name=name, status=status):
                with self.assertRaises(ServiceError) as raised:
                    parse_producer_call_ref(value, CALL_REF, name, status)
                self.assertEqual(raised.exception.code, "corrupt-session")
                self.assertEqual(raised.exception.status, 503)

    def test_continuation_bytes_require_the_digest_and_the_declared_length(self):
        payload = "\uFEFF引号\"\\\n\x01".encode("utf-8")
        digest = hashlib.sha256(payload).hexdigest()
        path = self.directory / (digest + ".json")
        path.write_bytes(payload)
        link = {"p1": "p1." + "a" * 64, "kind": "projection",
                "bytes": len(payload), "digest": digest}
        self.assertEqual(evidence.continuation_bytes(self.directory, link), payload)
        with self.assertRaises(ServiceError) as raised:
            evidence.continuation_bytes(
                self.directory, {**link, "bytes": len(payload) - 1})
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("artifact-unavailable", 503))
        path.write_bytes(payload + b"x")
        with self.assertRaises(ServiceError) as raised:
            evidence.continuation_bytes(self.directory, link)
        self.assertEqual(raised.exception.code, "artifact-unavailable")
        path.unlink()
        with self.assertRaises(ServiceError) as raised:
            evidence.continuation_bytes(self.directory, link)
        self.assertEqual(raised.exception.code, "artifact-unavailable")

    def test_escape_dense_pages_reassemble_and_honor_both_ceilings(self):
        # 页首 BOM、引号、反斜线、换行、控制字符和中文都留在目标字节里。
        text = "\uFEFF" + "\"引号\\路径\n\x01中" + "尾" * 4000
        data = text.encode("utf-8")
        reference = "p1." + "ab" * 32
        for limit in (8192, 4):
            with self.subTest(limit=limit):
                offset = 0
                parts = []
                for _step in range(len(data) + 2):
                    page, content = encode_page(data, reference, offset, limit)
                    self.assertLessEqual(len(content.encode("utf-8")), 8192)
                    self.assertEqual(json.loads(content), page)
                    self.assertEqual(
                        content,
                        json.dumps(page, ensure_ascii=False, allow_nan=False))
                    start = offset
                    while start < len(data) and (data[start] & 0xC0) == 0x80:
                        start += 1
                    self.assertEqual(page["text"].encode("utf-8"),
                                     data[start:page["nextOffset"]])
                    self.assertLessEqual(page["nextOffset"] - start, limit)
                    self.assertEqual(page["artifactRef"], reference)
                    parts.append(page["text"])
                    if page["done"]:
                        self.assertEqual(page["nextOffset"], len(data))
                        break
                    self.assertGreater(page["nextOffset"], offset)
                    offset = page["nextOffset"]
                else:
                    self.fail("paging did not finish")
                self.assertEqual("".join(parts).encode("utf-8"), data)
                self.assertTrue(parts[0].startswith("\uFEFF"))
        empty, empty_text = encode_page(data, reference, len(data), 8192)
        self.assertEqual((empty["text"], empty["done"], empty["nextOffset"]),
                         ("", True, len(data)))
        self.assertLessEqual(len(empty_text.encode("utf-8")), 8192)
        # 转义拉长 JSON,但不改变 nextOffset 指向的原始字节。
        quotes = b"\"" * 64
        quoted, quoted_text = encode_page(quotes, reference, 0, 64)
        self.assertEqual(quoted["text"], "\"" * quoted["nextOffset"])
        self.assertGreater(len(quoted_text.encode("utf-8")), quoted["nextOffset"])
        with self.assertRaises(ServiceError) as raised:
            encode_page("\uFEFF".encode("utf-8"), reference, 0, 2)
        self.assertEqual(raised.exception.code, "invalid-arguments")
        multibyte = "a中b".encode("utf-8")
        aligned, _content = encode_page(multibyte, reference, 2, 8192)
        self.assertEqual(aligned["text"], "b")
        self.assertEqual(aligned["nextOffset"], len(multibyte))
        for offset, limit in ((len(multibyte) + 1, 4), (-1, 4), (0, 0),
                              (0, 8193)):
            with self.subTest(offset=offset, limit=limit):
                with self.assertRaises(ServiceError) as raised:
                    encode_page(multibyte, reference, offset, limit)
                self.assertEqual(raised.exception.code, "invalid-arguments")


class ArtifactContinuationTests(unittest.IsolatedAsyncioTestCase):
    """End-to-end receipts over the real batch write path."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-continuation-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    async def _run(self, tool, results=None):
        """Submit one input over a scripted protocol; returns session and view."""
        if self.server is not None:
            await self.server.close()
            self.server = None
        if results is None:
            results = [tool_result(("echo", '{"word": "hi"}')),
                       text_result("done")]
        protocol = ScriptProtocol(results)
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["echo"])
        self.server = _server(self.data_dir, channel, protocol, tool)
        session = self.server.create_session(channel="chat",
                                             session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="q")
        return session, await submission.wait()

    def _journal_lines(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [json.loads(line)
                for line in path.read_text(encoding="utf-8").splitlines()]

    def _artifacts(self, session):
        return self.data_dir / "chat" / (session.session_id + ".artifacts")

    def _terminal(self, session, status="succeeded"):
        """One echo call's terminal record, its receipt, and their journal line.

        The returned line is the committed batch that carries both the call
        record and the paired tool message, so the same-batch assertion reads
        the physical journal, not the in-memory projection.
        """
        record = None
        for line in self._journal_lines(session):
            for change in line["changes"]:
                value = change["value"]
                if (change["id"].startswith("call:")
                        and value.get("name") == "echo"
                        and value.get("status") == status):
                    record = value
        self.assertIsNotNone(record)
        call_ref = record["callRef"]
        line = next(line for line in self._journal_lines(session)
                    if any(change["id"] == "call:" + call_ref
                           and change["value"].get("status") == status
                           for change in line["changes"]))
        receipt = next(change["value"] for change in line["changes"]
                       if change["value"].get("role") == "tool"
                       and change["value"].get("callRef") == call_ref)
        return call_ref, record, receipt, line

    def _succeeded(self, session):
        """The succeeded echo terminal, for the truncated-receipt assertions."""
        return self._terminal(session, "succeeded")

    async def test_a_real_call_reuses_evidence_bytes_and_commits_the_link_with_the_receipt(self):
        value = {"data": "x" * 9000}
        formats = []

        def to_model(copy):
            formats.append(copy)
            return json.dumps(copy, ensure_ascii=False, separators=(",", ":"))

        session, view = await self._run(echo(lambda: value, to_model))
        self.assertEqual(view, {"status": "completed", "output": "done"})
        # to_model 对已存证据求值了恰一次,展示文本就是紧凑序列化本身。
        self.assertEqual(len(formats), 1)
        display = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        digest = digest_of(display)
        call_ref, record, receipt, line = self._succeeded(session)
        self.assertEqual(record["evidence"], {"artifactRef": digest,
                                              "bytes": len(display.encode("utf-8"))})
        link = record["continuation"]
        self.assertEqual(
            link,
            {"p1": producer_ref(session.session_id, call_ref, "evidence"),
             "kind": "evidence", "bytes": len(display.encode("utf-8")),
             "digest": digest})
        # 同字节复用:不写新文件,原附件内容保持展示字节。
        artifacts = self._artifacts(session)
        self.assertEqual([path.name for path in artifacts.iterdir()],
                         [digest + ".json"])
        self.assertEqual((artifacts / (digest + ".json")).read_bytes(),
                         display.encode("utf-8"))
        assert_receipt(self, receipt["content"], display, "evidence", link["p1"])
        # 回执与带链接的 call 记录在同一物理批次提交,没有中间形态。
        changes = [(change["id"], change["value"]) for change in line["changes"]]
        self.assertIn(("call:" + call_ref, record), changes)
        self.assertIn(receipt, [value for _id, value in changes])
        # 冷重放按严格形状采纳已提交的链接。
        await self.server.close()
        self.server = None
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["echo"])
        self.server = _server(self.data_dir, channel, ScriptProtocol([]),
                              echo(lambda: value, to_model))
        restored = self.server.create_session(channel="chat",
                                              session_id=session.session_id,
                                              principal=PRINCIPAL)
        self.assertEqual(restored.view()["status"], "completed")

    async def test_an_amplified_inline_value_is_stored_as_the_display_and_the_original_evidence_stays_inline(self):
        report = ("\uFEFF报告\n\"引号\"\n\\path\n" + "中" * 2900
                  + "\U0001F600结尾")
        formats = []

        def to_model(_copy):
            formats.append(1)
            return report

        session, view = await self._run(echo(lambda: {"n": 1}, to_model))
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertEqual(formats, [1])
        call_ref, record, receipt, line = self._succeeded(session)
        # 原证据保持内联,原值没有被物化。
        self.assertEqual(record["evidence"], {"value": {"n": 1}})
        digest = digest_of(report)
        link = record["continuation"]
        self.assertEqual(
            link,
            {"p1": producer_ref(session.session_id, call_ref, "projection"),
             "kind": "projection", "bytes": len(report.encode("utf-8")),
             "digest": digest})
        artifacts = self._artifacts(session)
        self.assertEqual([path.name for path in artifacts.iterdir()],
                         [digest + ".json"])
        # 文件内容就是展示文本的字节,不是对展示文本再作的 JSON 序列化。
        self.assertEqual((artifacts / (digest + ".json")).read_bytes(),
                         report.encode("utf-8"))
        inline_digest = digest_of(json.dumps({"n": 1}, ensure_ascii=False,
                                             separators=(",", ":")))
        self.assertFalse((artifacts / (inline_digest + ".json")).exists())
        # BOM 是数据的一部分:前缀逐字保留它。
        self.assertTrue(receipt["content"].startswith("\uFEFF"))
        self.assertEqual(receipt["content"].encode("utf-8")[0], 0xEF)
        assert_receipt(self, receipt["content"], report, "projection", link["p1"])
        changes = [(change["id"], change["value"]) for change in line["changes"]]
        self.assertIn(("call:" + call_ref, record), changes)
        self.assertIn(receipt, [value for _id, value in changes])

    async def test_a_different_formatter_keeps_the_evidence_file_and_stores_the_display_beside_it(self):
        value = {"data": "y" * 9000}
        report = "其他" + "z" * 9000
        session, view = await self._run(echo(lambda: value, lambda _copy: report))
        self.assertEqual(view, {"status": "completed", "output": "done"})
        call_ref, record, receipt, _line = self._succeeded(session)
        evidence_digest = digest_of(json.dumps(value, ensure_ascii=False,
                                               separators=(",", ":")))
        self.assertEqual(record["evidence"], {"artifactRef": evidence_digest,
                                              "bytes": len(json.dumps(
                                                  value, ensure_ascii=False,
                                                  separators=(",", ":")).encode("utf-8"))})
        link = record["continuation"]
        display_digest = digest_of(report)
        self.assertNotEqual(link["digest"], evidence_digest)
        self.assertEqual(
            link,
            {"p1": producer_ref(session.session_id, call_ref, "projection"),
             "kind": "projection", "bytes": len(report.encode("utf-8")),
             "digest": display_digest})
        artifacts = self._artifacts(session)
        self.assertEqual(sorted(path.name for path in artifacts.iterdir()),
                         sorted([evidence_digest + ".json",
                                 display_digest + ".json"]))
        # 原证据文件字节不变,展示文本按自己的摘要另存。
        self.assertEqual((artifacts / (evidence_digest + ".json")).read_bytes(),
                         json.dumps(value, ensure_ascii=False,
                                    separators=(",", ":")).encode("utf-8"))
        self.assertEqual((artifacts / (display_digest + ".json")).read_bytes(),
                         report.encode("utf-8"))
        assert_receipt(self, receipt["content"], report, "projection", link["p1"])

    async def test_fitting_failure_and_short_summary_receipts_stay_unchanged(self):
        # 放得下的短摘要保持原回执,没有链接,也没有新文件。
        session, view = await self._run(echo(lambda: {"data": "x" * 9000},
                                             lambda _copy: "short"))
        self.assertEqual(view, {"status": "completed", "output": "done"})
        _call_ref, record, receipt, _line = self._succeeded(session)
        evidence_digest = digest_of(json.dumps({"data": "x" * 9000},
                                               ensure_ascii=False,
                                               separators=(",", ":")))
        self.assertEqual(receipt["content"], "short")
        self.assertNotIn("continuation", record)
        self.assertEqual([path.name for path in self._artifacts(session).iterdir()],
                         [evidence_digest + ".json"])

        # 放得下的普通结果同样保持原回执。
        session, view = await self._run(echo())
        self.assertEqual(view, {"status": "completed", "output": "done"})
        _call_ref, record, receipt, _line = self._succeeded(session)
        self.assertEqual(receipt["content"], '{"ok": true}')
        self.assertNotIn("continuation", record)
        self.assertFalse(self._artifacts(session).exists())

        # 失败回执不变:没有引用、没有续读标记、没有附件;turn 继续完成。
        def broken():
            raise RuntimeError("boom")

        session, view = await self._run(echo(broken))
        self.assertEqual(view, {"status": "completed", "output": "done"})
        _call_ref, record, receipt, _line = self._terminal(session, "failed")
        self.assertEqual(record["status"], "failed")
        self.assertEqual(receipt["content"], "Tool error: tool-failed.")
        self.assertNotIn("continuation", record)
        self.assertNotIn("read_artifact", receipt["content"])
        self.assertFalse(self._artifacts(session).exists())

    async def test_public_paging_reassembles_the_target_and_the_third_round_is_normal(self):
        text = "\uFEFF" + "\"引号\\路径\n\x01中" + "尾" * 4000
        seen = []

        def execute():
            seen.append("execute")
            return {"n": 1}

        def to_model(_copy):
            seen.append("to_model")
            return text

        protocol = _Steps()
        session = await self._open(echo(execute, to_model), protocol)
        state = {"ref": None, "pages": [], "tail": False}

        def first():
            return tool_result(("echo", "{}"))

        def follow():
            last = _last_tool(protocol.requests[-1])
            if state["ref"] is None:
                matched = _MARKER.match(last)
                self.assertIsNotNone(matched)
                state["ref"] = matched.group("ref")
                state["prefix"] = matched.group("prefix")
                state["offset"] = int(matched.group("offset"))
                return _read(state["ref"], state["offset"], 8192)
            page = json.loads(last)
            self.assertLessEqual(len(last.encode("utf-8")), 8192)
            self.assertEqual(page["artifactRef"], state["ref"])
            state["pages"].append(page)
            if page["done"] and not state["tail"]:
                state["tail"] = True
                return _read(page["artifactRef"], page["nextOffset"], 4)
            return text_result("done")

        protocol.steps.extend((first, *[follow] * 6))
        view = await _submit(session, "r1", "question")
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertEqual(seen, ["execute", "to_model"])
        # 第 3 次模型请求已经看得到可解析的首页,公开 messages() 同样放得下。
        third = protocol.requests[2]
        first_page = json.loads(_last_tool(third))
        self.assertEqual(first_page["artifactRef"], state["ref"])
        self.assertLessEqual(len(_last_tool(third).encode("utf-8")), 8192)
        self.assertGreater(len(protocol.requests), 2)
        public = session.messages()
        pages = [json.loads(message["content"])
                 for message in public["messages"]
                 if message["role"] == "tool"
                 and message["content"].startswith("{")]
        self.assertIn(first_page, pages)
        body = state["pages"][-2] if state["tail"] else state["pages"][-1]
        self.assertTrue(body["done"])
        tail = state["pages"][-1]
        self.assertEqual((tail["text"], tail["done"]), ("", True))
        joined = state["prefix"].encode("utf-8") + b"".join(
            page["text"].encode("utf-8")
            for page in state["pages"][:-1])
        self.assertEqual(joined, text.encode("utf-8"))
        read_call = self._calls(session, "read_artifact")[-1]
        producer = self._calls(session, "echo")[-1]
        self.assertEqual(read_call["producerCallRef"], producer["callRef"])
        self.assertEqual(read_call["evidence"], {"value": tail})
        self.assertNotIn("continuation", read_call)
        self.assertEqual(
            self._tool_content(session, read_call["callRef"]),
            json.dumps(tail, ensure_ascii=False, allow_nan=False))
        digest = producer["continuation"]["digest"]
        self.assertEqual(sorted(path.name for path in self._artifacts(session).iterdir()),
                         [digest + ".json"])

    async def test_limit_4_pages_round_trip_through_submit(self):
        # 目标超过一页,但公开入口只翻两页;整份 limit=4 重组在编码单元测试里完成。
        text = "\uFEFF\"\\\n\x01中" + "页" * 3000
        protocol = _Steps()
        seen = []
        session = await self._open(
            echo(lambda: seen.append("execute") or {"n": 1},
                 lambda _copy: seen.append("model") or text),
            protocol)
        state = {"ref": None, "pages": []}

        def first():
            return tool_result(("echo", "{}"))

        def follow():
            last = _last_tool(protocol.requests[-1])
            if state["ref"] is None:
                matched = _MARKER.match(last)
                state["ref"] = matched.group("ref")
                return _read(state["ref"], 0, 4)
            page = json.loads(last)
            self.assertLessEqual(len(last.encode("utf-8")), 8192)
            self.assertLessEqual(len(page["text"].encode("utf-8")), 4)
            state["pages"].append(page)
            if len(state["pages"]) == 2:
                return text_result("done")
            return _read(page["artifactRef"], page["nextOffset"], 4)

        protocol.steps.extend((first, follow, follow, follow))
        view = await _submit(session, "r1", "question")
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertEqual(seen, ["execute", "model"])
        self.assertEqual(len(state["pages"]), 2)
        self.assertGreater(state["pages"][0]["nextOffset"], 0)
        self.assertEqual(state["pages"][1]["text"],
                         text.encode("utf-8")[
                             state["pages"][0]["nextOffset"]:
                             state["pages"][1]["nextOffset"]].decode("utf-8"))
        self.assertFalse(state["pages"][1]["done"])
        self.assertTrue(state["pages"][0]["text"].startswith("\uFEFF"))

    async def test_same_batch_earlier_call_is_readable_and_duplicate_p1_is_corrupt(self):
        report = "DRAFT_P1_" + "q" * 9000
        known = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        armed = []
        real = tool_batch.new_ref

        def allocated():
            if armed:
                return armed.pop(0)
            return real()

        holder = []
        accesses = []
        file_reads = []
        protocol = _Steps()
        real_read = evidence.read

        def authorize(access):
            running = any(call["name"] == "read_artifact"
                          and call["status"] == "running"
                          for call in holder[0]._calls.values()) if holder else False
            if (running and access["action"] == "read" and "tool" in access):
                accesses.append(access["tool"]["name"])
            return True

        def read_file(directory, artifact_ref):
            running = any(call["name"] == "read_artifact"
                          and call["status"] == "running"
                          for call in holder[0]._calls.values())
            if running:
                file_reads.append(artifact_ref)
            return real_read(directory, artifact_ref)

        session = await self._open(echo(lambda: {"n": 1}, lambda _copy: report),
                                   protocol, authorize=authorize)
        holder.append(session)

        def same_batch():
            armed.append(known)
            reference = producer_ref(holder[0].session_id, known, "projection")
            return tool_result(
                ("echo", "{}"),
                ("read_artifact", json.dumps(
                    {"artifactRef": reference, "offset": 0, "limit": 64},
                    separators=(",", ":"))))

        protocol.steps.extend((same_batch, text_result("done")))
        with patch.object(tool_batch, "new_ref", allocated), \
                patch.object(evidence, "read", read_file):
            view = await _submit(session, "same-batch", "same-batch")
        self.assertEqual(view, {"status": "completed", "output": "done"})
        producer = self._calls(session, "echo")[-1]
        reader = self._calls(session, "read_artifact")[-1]
        self.assertEqual(producer["callRef"], known)
        self.assertEqual(reader["status"], "succeeded")
        self.assertEqual(reader["producerCallRef"], known)
        page = reader["evidence"]["value"]
        self.assertEqual(page["artifactRef"], producer["continuation"]["p1"])
        self.assertEqual(page["text"], report[:64])
        self.assertEqual(accesses, ["read_artifact", "echo"])
        self.assertEqual(file_reads, [producer["continuation"]["digest"]])

        protocol.steps.extend((lambda: tool_result(("echo", "{}")),
                               text_result("second")))
        with patch.object(tool_batch, "new_ref", allocated):
            self.assertEqual((await _submit(session, "second", "second"))["status"],
                             "completed")
        second = [call for call in self._calls(session, "echo")
                  if call["callRef"] != known][-1]
        tampered = copy.deepcopy(second)
        tampered["continuation"] = copy.deepcopy(producer["continuation"])
        batch = [{"id": "call:" + second["callRef"], "value": tampered}]
        session._append(batch)
        session._apply_batch(batch)
        accesses.clear()
        file_reads.clear()
        protocol.steps.append(lambda: _read(producer["continuation"]["p1"], 0, 32))
        with patch.object(evidence, "read", read_file):
            failed = await _submit(session, "read-dup", "read-dup")
        self.assertEqual(failed, {"status": "failed", "code": "corrupt-session"})
        self.assertEqual(accesses, [])
        self.assertEqual(file_reads, [])

    async def test_a_missing_or_short_target_is_unavailable_after_both_gates(self):
        report = "SECRET_" + "m" * 9000
        for mode in ("deleted", "short"):
            with self.subTest(mode=mode):
                accesses = []
                holder = []
                protocol = _Steps()

                def authorize(access, _protocol=protocol):
                    if (holder and _protocol.in_tool and access["action"] == "read"
                            and "tool" in access
                            and any(call["name"] == "read_artifact"
                                    and call["status"] == "running"
                                    for call in holder[0]._calls.values())):
                        accesses.append(access["tool"]["name"])
                        if (mode == "deleted" and access["tool"]["name"] == "echo"):
                            path.unlink()
                    return True

                session = await self._open(
                    echo(lambda: {"n": 1}, lambda _copy: report), protocol,
                    authorize=authorize)
                holder.append(session)
                protocol.steps.extend((lambda: tool_result(("echo", "{}")),
                                       text_result("produced")))
                self.assertEqual(
                    (await _submit(session, "produce-" + mode, "produce"))["status"],
                    "completed")
                producer = self._calls(session, "echo")[-1]
                link = producer["continuation"]
                path = self._artifacts(session) / (link["digest"] + ".json")
                if mode == "short":
                    tampered = copy.deepcopy(producer)
                    tampered["continuation"] = {**link, "bytes": link["bytes"] - 1}
                    batch = [{"id": "call:" + producer["callRef"],
                              "value": tampered}]
                    session._append(batch)
                    session._apply_batch(batch)
                accesses.clear()
                protocol.steps.extend((_read(link["p1"], 0, 64),
                                       text_result("after")))
                view = await _submit(session, "read-" + mode, "read")
                self.assertEqual(view, {"status": "completed", "output": "after"})
                reader = self._calls(session, "read_artifact")[-1]
                self.assertEqual((reader["status"], reader["error"]["code"]),
                                 ("failed", "artifact-unavailable"))
                self.assertNotIn("evidence", reader)
                self.assertNotIn("producerCallRef", reader)
                receipt = self._tool_content(session, reader["callRef"])
                self.assertEqual(receipt, "Tool error: artifact-unavailable.")
                self.assertNotIn("SECRET_", receipt)
                self.assertEqual(accesses, ["read_artifact", "echo"])

    async def test_a_garbage_producer_locator_is_corrupt_on_restore(self):
        protocol = _Steps()
        session = await self._open(echo(lambda: {"n": 1}, lambda _copy: "z" * 9000),
                                   protocol)
        protocol.steps.extend((lambda: tool_result(("echo", "{}")),
                               lambda: _read("pending", 0, 8),
                               text_result("done")))
        # The first follow closure reads the marker the echo receipt just stored.
        produced = {}

        def follow():
            if "ref" not in produced:
                matched = _MARKER.match(_last_tool(protocol.requests[-1]))
                produced["ref"] = matched.group("ref")
                return _read(produced["ref"], 0, 32)
            return text_result("done")

        protocol.steps.clear()
        protocol.steps.extend((lambda: tool_result(("echo", "{}")), follow, follow))
        self.assertEqual((await _submit(session, "r1", "q"))["status"], "completed")
        reader = self._calls(session, "read_artifact")[-1]
        broken = {**reader, "producerCallRef": "bad ref"}
        batch = [{"id": "call:" + reader["callRef"], "value": broken}]
        session._append(batch)
        session._apply_batch(batch)
        await self.server.close()
        self.server = None
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["echo"])
        self.server = _server(self.data_dir, channel, _Steps(), echo())
        with self.assertRaises(ServiceError) as raised:
            self.server.create_session(channel="chat", session_id=session.session_id,
                                       principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "corrupt-session")

    async def test_invalid_page_arguments_fail_the_call_without_a_body(self):
        protocol = _Steps()
        text = "中" * 3000
        session = await self._open(echo(lambda: {"n": 1}, lambda _copy: text),
                                   protocol)
        produced = {}

        def follow():
            if "ref" not in produced:
                matched = _MARKER.match(_last_tool(protocol.requests[-1]))
                produced["ref"] = matched.group("ref")
                produced["length"] = len(text.encode("utf-8"))
                return _read(produced["ref"], produced["length"] + 1, 4)
            return text_result("done")

        protocol.steps.extend((lambda: tool_result(("echo", "{}")), follow, follow))
        self.assertEqual((await _submit(session, "r1", "q"))["status"], "completed")
        reader = self._calls(session, "read_artifact")[-1]
        self.assertEqual((reader["status"], reader["error"]["code"]),
                         ("failed", "invalid-arguments"))
        self.assertNotIn(text, self._tool_content(session, reader["callRef"]))
        for request_id, arguments in (
                ("neg", {"artifactRef": produced["ref"], "offset": -1, "limit": 4}),
                ("zero", {"artifactRef": produced["ref"], "offset": 0, "limit": 0}),
                ("huge", {"artifactRef": produced["ref"], "offset": 0, "limit": 8193})):
            protocol.steps.extend((_read_raw(arguments), text_result("next")))
            self.assertEqual((await _submit(session, request_id, "again"))["status"],
                             "completed")
            call = self._calls(session, "read_artifact")[-1]
            self.assertEqual(call["error"]["code"], "invalid-arguments", arguments)
        # 码点中间的起点向前对齐,而不是失败。
        self.assertNotIn("producerCallRef", reader)
        protocol.steps.extend((_read(produced["ref"], 1, 8), text_result("aligned")))
        self.assertEqual((await _submit(session, "mid", "mid"))["status"],
                         "completed")
        aligned = self._calls(session, "read_artifact")[-1]
        self.assertEqual(aligned["status"], "succeeded")
        self.assertEqual(aligned["producerCallRef"],
                         self._calls(session, "echo")[-1]["callRef"])
        self.assertTrue(aligned["evidence"]["value"]["text"].startswith("中"))

    async def test_p1_page_with_a_bad_producer_is_corrupt_without_fallback(self):
        report = "P" * 20_000
        protocol = _Steps()
        side = define_tool(name="side", description="Other.",
                           parameters={"type": "object"}, sources=["other"],
                           execute=lambda _context: "side")
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["echo", "side"])
        tool = echo(lambda: report, lambda _copy: report)
        self.server = make_interactive_server(
            self.data_dir, protocol, channels=[channel], tools=["echo", "side"],
            registered=[tool, side])
        session = self.server.create_session(channel="chat", session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        state = {"stage": 0}

        def step():
            stage = state["stage"]
            state["stage"] = stage + 1
            if stage == 0:
                return tool_result(("echo", "{}"))
            receipt = _last_tool(protocol.requests[-1])
            if stage == 1:
                matched = _MARKER.search(receipt)
                self.assertIsNotNone(matched)
                return _read(matched.group("ref"), 0, 64)
            if stage == 2:
                return tool_result(("side", "{}"))
            return text_result("done")

        protocol.steps.extend((step, step, step, step))
        self.assertEqual((await _submit(session, "r1", "go"))["status"], "completed")
        producer = self._calls(session, "echo")[-1]
        page = next(call for call in self._calls(session, "read_artifact")
                    if call["status"] == "succeeded")
        other = self._calls(session, "side")[-1]
        self.assertEqual(page["producerCallRef"], producer["callRef"])
        self.assertEqual(producer["continuation"]["p1"],
                         page["prepared"]["artifactRef"])
        saved = copy.deepcopy(page)
        conversation_id = session.conversation["conversationId"]

        def corrupt(value):
            session._append([{"id": "call:" + page["callRef"], "value": value}])
            for read in (
                    lambda: session.messages(limit=200),
                    lambda: session.tool_facts(request_id="r1",
                                               conversation_id=conversation_id)):
                with self.assertRaises(ServiceError) as raised:
                    read()
                self.assertEqual((raised.exception.code, raised.exception.status),
                                 ("corrupt-session", 503))

        missing = {key: value for key, value in saved.items()
                   if key != "producerCallRef"}
        corrupt(missing)
        corrupt({**saved, "producerCallRef": other["callRef"]})
        corrupt({**saved, "producerCallRef": "99999999-9999-4999-8999-999999999999"})
        session._append([{"id": "call:" + page["callRef"], "value": saved}])
        restored = session.messages(limit=200)["messages"]
        self.assertTrue(any(message.get("callRef") == page["callRef"]
                            and not message.get("isError") for message in restored))

    async def test_recovered_observe_publishes_p1_and_pages_after_cold_open(self):
        child_count = 70
        gate = asyncio.Event()
        held = {"n": 0}

        async def hold(_context):
            held["n"] += 1
            await gate.wait()
            return {"ok": True}

        hold_tool = define_tool(name="hold", description="Hold until released.",
                                parameters={"type": "object"}, execute=hold)
        end_schema = {"type": "object", "properties": {"answer": {"type": "string"}},
                      "required": ["answer"]}
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="COORD_PARENT",
            tools=["hold"],
            delegation={"maxGeneration": 1, "maxChildren": child_count,
                        "targets": {"worker": {"model": "prov/text",
                                               "instructions": "COORD_CHILD",
                                               "tools": ["hold"],
                                               "end": end_schema}}})
        roomy = {**PROVIDER, "models": [{**PROVIDER["models"][0],
                                         "contextTokens": 200_000}]}
        parent_step = {"n": 0}
        resumed = {"p1": "", "prefix": "", "collected": "", "offset": 0}

        def parent_result(request):
            parent_step["n"] += 1
            if parent_step["n"] == 1:
                creates = [{"id": f"cc-{index}", "name": "conversation_create",
                            "arguments": json.dumps({"key": f"k{index}",
                                                     "target": "worker"})}
                           for index in range(child_count)]
                creates.append({"id": "obs", "name": "conversation_observe",
                                "arguments": '{"wait":true}'})
                return {"type": "result", "text": "", "stop": "tools",
                        "toolCalls": creates}
            last = request["payload"]["messages"][-1]
            self.assertEqual(last["role"], "tool")
            if last.get("callId") == "obs":
                matched = _MARKER.match(last["content"])
                self.assertIsNotNone(matched)
                self.assertIn(matched.group("kind"), ("evidence", "projection"))
                resumed["kind"] = matched.group("kind")
                resumed["prefix"] = matched.group("prefix")
                resumed["p1"] = matched.group("ref")
                resumed["offset"] = int(matched.group("offset"))
                return {"type": "result", "text": "", "stop": "tools",
                        "toolCalls": [{"id": "obs-p1", "name": "read_artifact",
                                       "arguments": json.dumps({
                                           "artifactRef": resumed["p1"],
                                           "offset": resumed["offset"],
                                           "limit": 8192})}]}
            self.assertTrue(str(last.get("callId", "")).startswith("obs-p"))
            self.assertLessEqual(len(last["content"].encode("utf-8")), 8192)
            page = json.loads(last["content"])
            self.assertEqual(page["artifactRef"], resumed["p1"])
            resumed["collected"] += page["text"]
            if not page["done"]:
                resumed["offset"] = page["nextOffset"]
                return {"type": "result", "text": "", "stop": "tools",
                        "toolCalls": [{
                            "id": f"obs-p-{resumed['offset']}",
                            "name": "read_artifact",
                            "arguments": json.dumps({
                                "artifactRef": resumed["p1"],
                                "offset": resumed["offset"], "limit": 8192})}]}
            return text_result("resumed-and-paged")

        class _Protocol:
            def __init__(self, parent):
                self.parent = parent
                self.requests = []

            def stream(self, request):
                self.requests.append(request)
                marker = request["payload"]["messages"][0]["content"]
                if "COORD_CHILD" in marker:
                    return self._child()
                return self._parent(request)

            async def _child(self):
                if self.parent:
                    yield tool_result(("hold", "{}"))
                else:
                    yield tool_result(("end", '{"answer":"child-done"}'))

            async def _parent(self, request):
                yield parent_result(request)

        if self.server is not None:
            await self.server.close()
            self.server = None
        first = _Protocol(parent=True)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[roomy],
            registered_tools=[hold_tool], protocol=first, authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret")
        session_id = str(uuid4())
        session = self.server.create_session(channel="chat", session_id=session_id,
                                             principal=PRINCIPAL)
        await session.submit(request_id="r1", content="start")
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            running = any(call["name"] == "conversation_observe"
                          and call["status"] == "running"
                          and isinstance(call.get("prepared"), dict)
                          and call["prepared"].get("wait") is True
                          for call in session._calls.values())
            if held["n"] == child_count and running:
                break
            await asyncio.sleep(0.02)
        else:
            self.fail(f"observe was not admitted (held={held['n']})")
        observe = next(call for call in session._calls.values()
                       if call["name"] == "conversation_observe"
                       and call["status"] == "running")
        observe_ref = observe["callRef"]
        await self.server.close()
        self.server = None
        gate.set()
        second = _Protocol(parent=False)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[roomy],
            registered_tools=[hold_tool], protocol=second,
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret")
        reopened = self.server.create_session(channel="chat", session_id=session_id,
                                              principal=PRINCIPAL)
        self.assertTrue(reopened.recover())
        replayed = await reopened.submit(request_id="r1", content="start")
        self.assertEqual(await replayed.wait(),
                         {"status": "completed", "output": "resumed-and-paged"})
        completed = reopened._calls[observe_ref]
        self.assertEqual(completed["status"], "succeeded")
        link = completed["continuation"]
        self.assertEqual(link["kind"], resumed["kind"])
        self.assertEqual(link["p1"], hashed(session_id, observe_ref, resumed["kind"]))
        self.assertEqual(resumed["p1"], link["p1"])
        reassembled = resumed["prefix"] + resumed["collected"]
        self.assertEqual(len(reassembled.encode("utf-8")), link["bytes"])
        parsed = json.loads(reassembled)
        self.assertEqual(len(parsed["items"]), child_count)
        self.assertEqual(parsed["reason"], "completed")

    async def test_milestone_main_chain_compaction_cold_reopen_refresh_and_revoke(self):
        escape_unit = 'A"\\中\x07\n😀'
        full_report = "\ufeff" + (escape_unit * 1100) + "END"
        self.assertGreater(len(full_report.encode("utf-8")), 12_000)
        short_summary = "\n".join(f"## {h}\n无记录" for h in HEADINGS)

        counts = {"exec": 0, "fmt": 0, "compactions": 0, "pages": 0, "revoked_calls": 0}
        state = {"phase": "produce", "p1": "", "prefix": "", "offset": 0,
                 "collected": "", "refreshed_p1": "", "deny_prepared": False,
                 "unknown_prepared": False}

        def run_report(_ctx):
            counts["exec"] += 1
            return {"id": "rep-1", "seq": counts["exec"]}

        def fmt_report(_val):
            counts["fmt"] += 1
            return full_report if counts["fmt"] == 1 else f"REFRESHED_{counts['fmt']}_{full_report}"

        report_tool = define_tool(
            name="report",
            description="Produce an escape-dense report.",
            parameters={"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]},
            sources=["vault"],
            execute=run_report,
            to_model=fmt_report,
        )
        provider = {
            **PROVIDER,
            "models": [{"id": "text", "contextTokens": 20_000, "maxOutputTokens": 200}],
        }
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Main milestone chain.", tools=["report"],
        )

        def authorize(access):
            if (access.get("action") == "read"
                    and isinstance(access.get("tool"), dict)
                    and access["tool"].get("name") == "report"
                    and isinstance(access["tool"].get("arguments"), dict)
                    and access["tool"]["arguments"].get("id") == "rep-1"):
                if state["unknown_prepared"]:
                    return None
                if state["deny_prepared"]:
                    return False
            return True

        class _Proto:
            def stream(self, request):
                return self._run(request)

            async def _run(self, request):
                if state["phase"] == "revoked":
                    counts["revoked_calls"] += 1
                    yield text_result("must-not-send")
                    return
                if not request["payload"].get("tools"):
                    counts["compactions"] += 1
                    yield text_result(short_summary)
                    return
                last = request["payload"]["messages"][-1]
                phase = state["phase"]
                if phase == "produce":
                    if last["role"] == "user":
                        yield tool_result(("report", '{"id":"rep-1"}'))
                        return
                    assert last["role"] == "tool"
                    assert any(t["name"] == "read_artifact" for t in request["payload"]["tools"])
                    m = _MARKER.match(last["content"])
                    assert m is not None
                    assert m.group("kind") == "projection"
                    state["prefix"] = m.group("prefix")
                    state["p1"] = m.group("ref")
                    state["offset"] = int(m.group("offset"))
                    assert len(state["prefix"].encode("utf-8")) == state["offset"]
                    yield text_result("produced_" + ("a" * 36_000))
                    return
                if phase == "compact":
                    yield text_result("compacted")
                    return
                if phase == "page":
                    if last["role"] == "user":
                        yield _read(state["p1"], state["offset"], 8192)
                        return
                    assert last["role"] == "tool"
                    assert len(last["content"].encode("utf-8")) <= 8192
                    assert "[truncated model text" not in last["content"]
                    page = json.loads(last["content"])
                    assert page["artifactRef"] == state["p1"]
                    counts["pages"] += 1
                    state["collected"] += page["text"]
                    if not page["done"]:
                        assert len(page["text"]) > 0 and page["nextOffset"] > state["offset"]
                        yield _read(state["p1"], page["nextOffset"], 8192)
                        return
                    yield text_result("paged-to-done")
                    return
                if phase == "cold-page":
                    if last["role"] == "user":
                        yield _read(state["p1"], 0, 64)
                        return
                    page = json.loads(last["content"])
                    assert page["artifactRef"] == state["p1"]
                    assert page["text"].startswith("\ufeff")
                    assert page["done"] is False
                    yield text_result("cold-paged")
                    return
                if phase == "refresh":
                    if last["role"] == "user":
                        yield tool_result(("report", '{"id":"rep-1"}'))
                        return
                    m = _MARKER.match(last["content"])
                    assert m is not None
                    state["refreshed_p1"] = m.group("ref")
                    yield text_result("refreshed")
                    return
                raise AssertionError(f"unexpected phase {phase}")

        proto = _Proto()
        session_id = str(uuid4())
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[provider],
            registered_tools=[report_tool], protocol=proto,
            authorize=authorize, resolve_credential=lambda _p, _r: "secret",
        )
        s1 = self.server.create_session(channel="chat", session_id=session_id, principal=PRINCIPAL)
        r1 = await _submit(s1, "r1", "make report")
        self.assertEqual(r1["status"], "completed")
        self.assertEqual((counts["exec"], counts["fmt"]), (1, 1))

        state["phase"] = "compact"
        self.assertEqual(await _submit(s1, "r2", "u" * 28_000),
                         {"status": "completed", "output": "compacted"})
        self.assertEqual(counts["compactions"], 1)
        self.assertTrue(any(
            k.startswith("compaction:") and v.get("replacement")
            for k, v in s1._journal.records.items()))

        state["phase"] = "page"
        self.assertEqual(await _submit(s1, "r3", "read rest"),
                         {"status": "completed", "output": "paged-to-done"})
        self.assertGreaterEqual(counts["pages"], 2)
        self.assertEqual(state["prefix"] + state["collected"], full_report)
        self.assertEqual((counts["exec"], counts["fmt"]), (1, 1))
        await self.server.close()
        self.server = None

        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[provider],
            registered_tools=[report_tool], protocol=proto,
            authorize=authorize, resolve_credential=lambda _p, _r: "secret",
        )
        s2 = self.server.open_session(channel="chat", session_id=session_id, principal=PRINCIPAL)
        state["phase"] = "cold-page"
        self.assertEqual(await _submit(s2, "r4", "cold continue"),
                         {"status": "completed", "output": "cold-paged"})
        self.assertEqual((counts["exec"], counts["fmt"]), (1, 1))

        state["phase"] = "refresh"
        self.assertEqual(await _submit(s2, "r5", "refresh"),
                         {"status": "completed", "output": "refreshed"})
        self.assertEqual((counts["exec"], counts["fmt"]), (2, 2))
        self.assertNotEqual(state["refreshed_p1"], state["p1"])

        state["phase"] = "revoked"
        state["deny_prepared"] = True
        with self.assertRaises(ServiceError) as msg_err:
            s2.messages()
        self.assertEqual(msg_err.exception.code, "forbidden")
        with self.assertRaises(ServiceError) as fact_err:
            s2.tool_facts(request_id="r3", conversation_id=s2.conversation["conversationId"])
        self.assertEqual(fact_err.exception.code, "forbidden")
        self.assertEqual(await _submit(s2, "r6-deny", "after revoke"),
                         {"status": "failed", "code": "forbidden"})
        self.assertEqual(counts["revoked_calls"], 0)

        state["deny_prepared"] = False
        state["unknown_prepared"] = True
        with self.assertRaises(ServiceError) as unk_err:
            s2.messages()
        self.assertEqual(unk_err.exception.code, "authorization-unavailable")
        self.assertEqual(await _submit(s2, "r7-unk", "after unknown"),
                         {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(counts["revoked_calls"], 0)

    async def test_milestone_delegation_ask_prepared_revocation_and_send_p1_closure(self):
        payload = {"blob": "S" * 12_000}
        fetch_tool = define_tool(
            name="fetch",
            description="Fetch secret doc.",
            parameters={"type": "object", "properties": {"doc": {"type": "string"}}, "required": ["doc"]},
            sources=["vault"],
            execute=lambda _ctx: payload,
        )
        end_schema = {"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}
        delegation = {
            "maxGeneration": 1,
            "maxChildren": 2,
            "targets": {
                "worker": {"model": "prov/text", "instructions": "RELAY_CHILD",
                           "tools": ["fetch"], "end": end_schema},
            },
        }
        roomy = {**PROVIDER, "models": [{"id": "text", "contextTokens": 65_536, "maxOutputTokens": 512}]}
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="RELAY_PARENT", tools=["fetch"], delegation=delegation,
        )
        flags = {"deny_prepared": False, "unknown_prepared": False, "deny_sources_only": False,
                 "post_revoke": False, "post_calls": 0, "child_step": 0, "parent_step": 0, "child_id": ""}

        def authorize(access):
            if access.get("action") != "read":
                return True
            tool = access.get("tool")
            if tool is None:
                if flags["deny_sources_only"] and "vault" in (access.get("sources") or ()):
                    return False
                return True
            if tool.get("name") == "fetch" and isinstance(tool.get("arguments"), dict) and tool["arguments"].get("doc") == "secret":
                if flags["unknown_prepared"]:
                    return None
                if flags["deny_prepared"]:
                    return False
            return True

        class _Proto:
            def stream(self, request):
                return self._run(request)

            async def _run(self, request):
                if flags["post_revoke"]:
                    flags["post_calls"] += 1
                    yield text_result("must-not-send")
                    return
                sys_msg = request["payload"]["messages"][0]["content"]
                if "RELAY_CHILD" in sys_msg:
                    flags["child_step"] += 1
                    if flags["child_step"] == 1:
                        yield tool_result(("fetch", '{"doc":"secret"}'))
                        return
                    if flags["child_step"] == 2:
                        m = _MARKER.match(request["payload"]["messages"][-1]["content"])
                        assert m is not None
                        yield _read(m.group("ref"), int(m.group("offset")), 64)
                        return
                    if flags["child_step"] == 3:
                        pm = re.search(r"your parent conversation ID is ([^.;\s]+)", sys_msg)
                        assert pm is not None
                        flags["deny_sources_only"] = True
                        yield tool_result(("conversation_message", json.dumps({
                            "mode": "send", "conversationId": pm.group(1),
                            "content": "relayed secret snippet",
                        })))
                        return
                    flags["deny_sources_only"] = False
                    yield tool_result(("end", '{"answer":"child-finished"}'))
                    return
                if not request["payload"].get("tools"):
                    yield text_result("ask-summary-of-child-page")
                    return
                flags["parent_step"] += 1
                if flags["parent_step"] == 1:
                    yield tool_result(("conversation_create", '{"key":"w1","target":"worker","material":"read doc"}'))
                    return
                if flags["parent_step"] == 2:
                    created = json.loads(request["payload"]["messages"][-1]["content"])
                    flags["child_id"] = created["conversationId"]
                    yield tool_result(("conversation_observe", json.dumps({
                        "conversationIds": [flags["child_id"]], "wait": True,
                    })))
                    return
                if flags["parent_step"] == 3:
                    yield tool_result(("conversation_message", json.dumps({
                        "mode": "ask", "conversationId": flags["child_id"],
                        "content": "summarize the read page",
                    })))
                    return
                yield text_result("parent-done")

        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[roomy],
            registered_tools=[fetch_tool], protocol=_Proto(),
            authorize=authorize, resolve_credential=lambda _p, _r: "secret",
        )
        session = self.server.create_session(channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        self.assertEqual(await _submit(session, "r1", "go"),
                         {"status": "completed", "output": "parent-done"})

        # Child's send carrying p1 read_artifact was refused on sources-level read and wrote zero inbox record.
        refused_send = next(
            (c for c in session._calls.values()
             if c["name"] == "conversation_message" and c["status"] == "failed"),
            None,
        )
        self.assertIsNotNone(refused_send)
        self.assertEqual(refused_send["error"]["code"], "conversation-forbidden")
        self.assertFalse(any(k.startswith("inbox:") for k in session._journal.records))

        # Revoke ONLY specific prepared resource fetch({doc:"secret"}) while sources-level vault stays ALLOWED.
        flags["post_revoke"] = True
        flags["deny_prepared"] = True
        with self.assertRaises(ServiceError) as msg_err:
            session.messages()
        self.assertEqual(msg_err.exception.code, "forbidden")
        with self.assertRaises(ServiceError) as fact_err:
            session.tool_facts(request_id="r1", conversation_id=session.conversation["conversationId"])
        self.assertEqual(fact_err.exception.code, "forbidden")
        self.assertEqual(await _submit(session, "r2-deny", "continue"),
                         {"status": "failed", "code": "forbidden"})
        self.assertEqual(flags["post_calls"], 0)

        flags["deny_prepared"] = False
        flags["unknown_prepared"] = True
        with self.assertRaises(ServiceError) as unk_err:
            session.messages()
        self.assertEqual(unk_err.exception.code, "authorization-unavailable")
        self.assertEqual(await _submit(session, "r3-unk", "continue"),
                         {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(flags["post_calls"], 0)

    async def test_milestone_fault_injection_orphan_and_tool_budget(self):
        roomy = {**PROVIDER, "models": [{"id": "text", "contextTokens": 65_536, "maxOutputTokens": 512}]}

        # (a) Display file write failure: place a regular file at `<sessionId>.artifacts` so writing display fails with storage-failed.
        fail_sid = str(uuid4())
        (self.data_dir / "chat").mkdir(parents=True, exist_ok=True)
        (self.data_dir / "chat" / f"{fail_sid}.artifacts").write_text("block-dir", encoding="utf-8")
        display_text = "W" * 12_000
        write_fail_tool = define_tool(
            name="echo", description="Echo.", parameters={"type": "object"},
            execute=lambda _ctx: {"small": 1}, to_model=lambda _val: display_text,
        )
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.", tools=["echo"],
        )
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[roomy],
            registered_tools=[write_fail_tool],
            protocol=ScriptProtocol([tool_result(("echo", "{}")), text_result("after-fail")]),
            authorize=lambda _a: True, resolve_credential=lambda _p, _r: "secret",
        )
        fail_session = self.server.create_session(channel="chat", session_id=fail_sid, principal=PRINCIPAL)
        self.assertEqual(await _submit(fail_session, "r-wf", "go"),
                         {"status": "completed", "output": "after-fail"})
        fail_calls = list(fail_session._calls.values())
        self.assertEqual(len(fail_calls), 1)
        self.assertEqual(fail_calls[0]["status"], "failed")
        self.assertEqual(fail_calls[0]["error"]["code"], "storage-failed")
        self.assertEqual(fail_calls[0]["evidence"], {"value": {"small": 1}})
        self.assertNotIn("continuation", fail_calls[0])
        await self.server.close()
        self.server = None

        # (b) Orphan display file on disk without a committed call/continuation link is unaddressable.
        orphan_sid = str(uuid4())
        orphan_dir = self.data_dir / "chat" / f"{orphan_sid}.artifacts"
        orphan_dir.mkdir(parents=True, exist_ok=True)
        orphan_bytes = b'{"orphan":"never-committed"}'
        orphan_digest = hashlib.sha256(orphan_bytes).hexdigest()
        (orphan_dir / f"{orphan_digest}.json").write_bytes(orphan_bytes)
        fake_p1 = producer_ref(orphan_sid, str(uuid4()), "projection")

        orphan_state = {"in_dispatch": False, "producer_auth": 0, "body": ""}

        def orphan_auth(access):
            if (orphan_state["in_dispatch"] and access.get("action") == "read"
                    and isinstance(access.get("tool"), dict)
                    and access["tool"].get("name") != "read_artifact"):
                orphan_state["producer_auth"] += 1
            return True

        class _OrphanProto:
            def __init__(self):
                self.step = 0

            def stream(self, request):
                return self._run(request)

            async def _run(self, request):
                self.step += 1
                if self.step == 1:
                    orphan_state["in_dispatch"] = True
                    yield tool_result(
                        ("read_artifact", json.dumps({"artifactRef": fake_p1, "offset": 0, "limit": 64})),
                        ("read_artifact", json.dumps({"artifactRef": orphan_digest, "offset": 0, "limit": 64})),
                    )
                    return
                orphan_state["in_dispatch"] = False
                orphan_state["body"] = "\n".join(
                    m["content"] for m in request["payload"]["messages"] if m["role"] == "tool")
                yield text_result("done")

        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[roomy],
            registered_tools=[define_tool(name="echo", description="Echo.", parameters={"type": "object"}, execute=lambda _c: {"ok": True})],
            protocol=_OrphanProto(), authorize=orphan_auth, resolve_credential=lambda _p, _r: "secret",
        )
        orphan_session = self.server.create_session(channel="chat", session_id=orphan_sid, principal=PRINCIPAL)
        self.assertEqual(await _submit(orphan_session, "r-orp", "probe"),
                         {"status": "completed", "output": "done"})
        self.assertEqual(orphan_state["producer_auth"], 0)
        self.assertNotIn("never-committed", orphan_state["body"])
        orphan_calls = [c for c in orphan_session._calls.values() if c["name"] == "read_artifact"]
        self.assertEqual(len(orphan_calls), 2)
        self.assertTrue(all(c["status"] == "failed" and c["error"]["code"] == "artifact-not-found" for c in orphan_calls))
        await self.server.close()
        self.server = None

        # (c) maxToolCalls quota is not bypassed by read_artifact paging.
        quota_channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["echo"], limits={"maxToolCalls": 2},
        )
        long_text = "Q" * 20_000
        qstate = {"step": 0, "p1": ""}

        class _QuotaProto:
            def stream(self, request):
                return self._run(request)

            async def _run(self, request):
                qstate["step"] += 1
                if qstate["step"] == 1:
                    yield tool_result(("echo", "{}"))
                    return
                last = request["payload"]["messages"][-1]["content"]
                if qstate["step"] == 2:
                    m = _MARKER.match(last)
                    assert m is not None
                    qstate["p1"] = m.group("ref")
                    yield _read(qstate["p1"], int(m.group("offset")), 64)
                    return
                page = json.loads(last)
                yield _read(qstate["p1"], page["nextOffset"], 64)

        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[quota_channel], providers=[roomy],
            registered_tools=[define_tool(name="echo", description="Echo.", parameters={"type": "object"}, execute=lambda _c: {"big": long_text})],
            protocol=_QuotaProto(), authorize=lambda _a: True, resolve_credential=lambda _p, _r: "secret",
        )
        quota_session = self.server.create_session(channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        self.assertEqual(await _submit(quota_session, "r-quota", "go"),
                         {"status": "failed", "code": "tool-limit"})

    def _calls(self, session, name):
        return [call for call in session._calls.values() if call["name"] == name]

    def _tool_content(self, session, call_ref):
        return next(message["content"] for message in session.messages()["messages"]
                    if message.get("role") == "tool"
                    and message.get("callRef") == call_ref)

    async def _open(self, tool, protocol, authorize=None):
        if self.server is not None:
            await self.server.close()
            self.server = None
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["echo"])
        self.server = _server(self.data_dir, channel, protocol, tool,
                              authorize=authorize)
        return self.server.create_session(channel="chat", session_id=str(uuid4()),
                                          principal=PRINCIPAL)


SEND_END_SCHEMA = {"type": "object",
                   "properties": {"answer": {"type": "string"}},
                   "required": ["answer"]}
SEND_DELEGATION = {"maxGeneration": 1, "maxChildren": 2,
                   "targets": {"probe": {"model": "prov/text",
                                         "instructions": CHILD_MARKER,
                                         "end": SEND_END_SCHEMA}}}


class ContinuationSendClosureTests(unittest.IsolatedAsyncioTestCase):
    """The send closure resolves succeeded pages through `producerCallRef`.

    A committed p1 page freezes its producer's sources for the receiver's
    check through the committed locator. A page whose locator is missing or
    names another call corrupts that closure instead of falling back to the
    earliest owner, and a receiver without current read of the frozen set
    refuses the delivery without any inbox write.
    """

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(
            prefix="solaris-continuation-send-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.authority = Authority()

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    async def _open(self, child_results):
        """One parent that observes its child running `child_results`."""
        parent = Lane([create_call("a"), observe_child(), text_result("done")])
        child = Lane(child_results)
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        if self.server is not None:
            await self.server.close()
            self.server = None
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=SEND_DELEGATION,
            tools=["query"])
        self.server = make_interactive_server(
            self.data_dir, protocol, channels=[channel], tools=["query"],
            registered=[_artifact_tool()], authorize=self.authority)
        return self.server.create_session(channel="chat",
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _records(self, session, prefix):
        """The latest record values under one journal id prefix."""
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        latest = {}
        for line in path.read_text(encoding="utf-8").splitlines():
            for change in json.loads(line)["changes"]:
                if change["id"].startswith(prefix):
                    latest[change["id"]] = change["value"]
        return latest

    def _calls(self, session, name):
        """The succeeded committed calls of one tool name, in commit order."""
        return [record for record in self._records(session, "call:").values()
                if record.get("name") == name
                and record.get("status") == "succeeded"]

    def _call_error(self, session, name):
        """The first persisted error of one tool name, if any."""
        for record in self._records(session, "call:").values():
            if record.get("name") == name and record.get("error"):
                return record["error"]
        return None

    @staticmethod
    def _carrier(session):
        return next(iter(session._children.values()))

    @staticmethod
    async def _eventually(predicate, timeout=3.0):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError("condition not reached")

    async def test_a_missing_or_wrong_page_locator_corrupts_the_send_closure(self):
        session = await self._open([tool_result(("query", "{}")), _page_read,
                                    tool_result(("query", "{}")),
                                    tool_result(("end", '{"answer": "ok"}'))])
        self.assertEqual(await (await session.submit(
            request_id="r1", content="go")).wait(),
            {"status": "completed", "output": "done"})
        carrier = self._carrier(session)
        record = {"turnId": "cold-send"}
        queries = self._calls(session, "query")
        page = self._calls(session, "read_artifact")[0]
        # 真实提交页的 locator 指向真实生产者:send 闭包沿它解析并冻结 doc:a。
        self.assertEqual(page["producerCallRef"], queries[0]["callRef"])
        self.assertEqual(message.sent_sources(session, carrier, record),
                         ["doc:a"])
        view = session._history_snapshot()
        for rewrite in (_without_locator, _with_wrong_locator):
            with self.subTest(rewrite=rewrite.__name__):
                tampered = replace(view, records={
                    **view.records,
                    "call:" + page["callRef"]: rewrite(page, queries)})

                def snapshot(*args, **kwargs):
                    return tampered

                original = session._history_snapshot
                session._history_snapshot = snapshot
                try:
                    with self.assertRaises(ServiceError) as raised:
                        message.sent_sources(session, carrier, record)
                finally:
                    session._history_snapshot = original
                # corrupt-session:不回退最早拥有者,也不接受非真实生产者。
                self.assertEqual(raised.exception.code, "corrupt-session")
                self.assertEqual(raised.exception.status, 503)

    async def test_a_revoked_source_refuses_the_page_send_without_an_inbox_write(self):
        send_ready, send_gate = asyncio.Event(), asyncio.Event()

        def parked_send(request):
            send_ready.set()
            return send_to_parent("relay the page")(request)

        session = await self._open([tool_result(("query", "{}")), _page_read,
                                    (send_gate, parked_send),
                                    tool_result(("end", '{"answer": "ok"}'))])
        submission = await session.submit(request_id="r1", content="go")
        await self._eventually(send_ready.is_set)
        queries = self._calls(session, "query")
        page = self._calls(session, "read_artifact")[0]
        self.assertEqual(page["producerCallRef"], queries[0]["callRef"])
        self.assertEqual(page["sources"], ["doc:a"])
        # 接收方对 producer 来源的 read 被撤:send 明确拒绝,零收件写入。
        self.authority.deny("doc:a")
        send_gate.set()
        await self._eventually(
            lambda: self._call_error(session, "conversation_message"))
        error = self._call_error(session, "conversation_message")
        self.assertEqual(error["code"], "conversation-forbidden")
        self.assertEqual(error["details"]["constraint"], "material-read")
        self.assertEqual(error["details"]["conversationId"],
                         session.conversation["conversationId"])
        self.assertEqual(self._records(session, "inbox:"), {})
        self.assertEqual(await asyncio.wait_for(submission.wait(), 5),
                         {"status": "completed", "output": "done"})


def _server(data_dir, channel, protocol, tool, authorize=None):
    """Assemble one server over one interactive channel with a single tool."""
    return make_interactive_server(data_dir, protocol, channels=[channel],
                                   tools=["echo"], registered=[tool],
                                   authorize=authorize)


class _Steps:
    """One scripted result per model call. A step may be a dict or a closure."""

    def __init__(self):
        self.steps = []
        self.requests = []
        self.calls = 0
        self.in_tool = False

    def stream(self, request):
        self.in_tool = False
        self.calls += 1
        self.requests.append(request)
        step = self.steps.pop(0)
        return self._stream(step() if callable(step) else step)

    async def _stream(self, result):
        self.in_tool = True
        yield result


def _read(reference, offset, limit):
    return _read_raw({"artifactRef": reference, "offset": offset, "limit": limit})


def _read_raw(arguments):
    return tool_result(("read_artifact", json.dumps(arguments, separators=(",", ":"))))


def _last_tool(request):
    return next(message["content"] for message in reversed(
        request["payload"]["messages"]) if message["role"] == "tool")


def _artifact_tool():
    """One source-carrying read tool whose display always truncates."""
    return define_tool(name="query", description="Look one record up",
                       parameters={"type": "object"},
                       execute=lambda _context: {"blob": "x" * 8300},
                       sources=["doc:a"])


def _page_read(request):
    """One small read_artifact call on the locator the receipt published."""
    matched = _MARKER.match(_last_tool(request))
    assert matched is not None, "no continuation marker in the sender receipt"
    return _read(matched.group("ref"), 0, 16)


def _without_locator(page, _queries):
    """One tampered page: a p1 reference stripped of its producer locator."""
    return {name: item for name, item in page.items()
            if name != "producerCallRef"}


def _with_wrong_locator(page, queries):
    """One tampered page: the locator names another committed call."""
    return {**page, "producerCallRef": queries[1]["callRef"]}


async def _submit(session, request_id, content):
    return await (await session.submit(request_id=request_id, content=content)).wait()
