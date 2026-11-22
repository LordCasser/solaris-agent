"""Explicit same-tree handoff through real coordination, paging and recovery."""

import asyncio
import copy
import json
import re
import shutil
from contextlib import asynccontextmanager
from functools import wraps
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest

from solaris_agent import (ModelError, ServiceError, create_agent_server, define_interactive_channel,
                           define_tool, define_workflow_channel)
from solaris_agent.core.context.compaction import HEADINGS
from solaris_agent.core.conversation.delegation import lineage, message
from solaris_agent.core.tool import batch, evidence
from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import END_SCHEMA, PARENT_ID, create_call, text_result, tool_result

REPORT = "Report on R1. " * 850
REF = re.compile(r"p1\.[a-f0-9]{64}")


def run(test):
    @wraps(test)
    def invoke(*args, **kwargs):
        asyncio.run(asyncio.wait_for(test(*args, **kwargs), 15))
    return invoke


def tool(name, **args):
    return tool_result((name, json.dumps(args)))


class Tree:
    def __init__(self, path, mode="handoff", fault=None, workflow=False):
        self.path, self.mode, self.fault = path, mode, fault
        self.workflow = workflow
        self.id = str(uuid4())
        self.servers, self.requests, self.accesses, self.page_questions = [], [], [], []
        self.executions = self.formats = 0
        self.sent, self.leaf_sent, self.release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        self.readable = True
        self.reference = self.probe = self.next_input = None
        self.batch_ref = None

    def authorize(self, access):
        self.accesses.append(access)
        if access["action"] != "read":
            return True
        name = access.get("tool", {}).get("name")
        if self.fault == "summary" and any(r.get("purpose") == "summary" for r in self.records("request:")):
            self.readable = False
        if self.fault in ("operation", "resource"):
            if name == "read_artifact" and not self.page_questions:
                self.page_questions.append(name)
                return self.fault != "operation"
            if name == "resource" and self.page_questions == ["read_artifact"] and self.fault == "resource":
                self.page_questions.append(name)
                return False
        if name == "resource" and access["tool"]["arguments"].get("id") != "R2":
            return self.readable
        return True

    def records(self, prefix):
        return [v for k, v in self.session._journal.records.items() if k.startswith(prefix)]

    def calls(self, name):
        return [c for c in self.records("call:") if c["name"] == name]

    def pages(self):
        return [c["evidence"]["value"] for c in self.calls("read_artifact") if c["status"] == "succeeded"]

    def send_args(self, target):
        args = {"mode": "send", "conversationId": target, "content": "R1 conclusion"}
        if self.mode != "plain":
            args["artifactRef"] = self.probe if self.probe is not None else self.reference
        return args

    async def stream(self, request):
        yield await self.respond(request)

    async def respond(self, request):
        self.requests.append(request)
        messages = request["payload"]["messages"]
        prefix, last = messages[0]["content"], messages[-1]
        internal = next((m for m in reversed(messages) if m["role"] == "user" and "Internal message from conversation" in m["content"]), None)
        if self.fault in ("summary", "recall"):
            if any(m["role"] == "user" and m["content"].startswith("Historical source only") for m in messages):
                return text_result("\n".join(f"## {h}\n无记录" for h in HEADINGS))
            if any(d["name"] == "recall" for d in request["payload"].get("tools", [])):
                self.readable = False
                return tool("recall", query="DERIVED")
        if self.mode == "two-hop" and self.fault == "consume" and "LEAF" not in prefix and "RELAY" not in prefix:
            if last["role"] == "tool":
                if "wait" in json.loads(last["content"]):
                    return tool("conversation_observe", wait=True)
                return text_result("closed")
        if self.next_input:
            if "LEAF" in prefix:
                await self.release.wait()
                return tool("end", answer="done")
            if last["content"] == "next tree":
                return create_call("other", "leaf")
            if last["role"] == "tool" and "wait" in last["content"]:
                args = self.send_args(json.loads(last["content"])["conversationId"])
                if self.next_input == "plain":
                    args.pop("artifactRef")
                return tool("conversation_message", **args)
            self.release.set()
            return text_result("checked")
        if "LEAF" in prefix:
            parent = PARENT_ID.search(prefix).group(1)
            if last["role"] == "user":
                argument = "R1" * 36000 if self.fault in ("operation", "resource") else "R1"
                if self.batch_ref:
                    self.reference = evidence.producer_ref(self.id, self.batch_ref, "projection")
                    return tool_result(("resource", json.dumps({"id": argument})),
                                      ("conversation_message", json.dumps(self.send_args(parent))))
                return tool("resource", id=argument)
            if REF.search(last["content"]) and "truncated model text" in last["content"]:
                self.reference = REF.search(last["content"]).group()
                return tool("conversation_message", **self.send_args(parent))
            if self.fault == "consume":
                self.readable = False
            self.leaf_sent.set()
            if self.mode != "two-hop":
                self.sent.set()
            raise ModelError("invalid-stream")
        if "RELAY" in prefix:
            if last["role"] == "user" and not internal:
                return create_call("leaf", "leaf")
            if not internal:
                await self.leaf_sent.wait()
                return tool("conversation_observe")
            if last["role"] == "tool" and '"accepted"' in last["content"]:
                self.sent.set()
                return tool("end", answer="relayed")
            reference = REF.search(internal["content"]).group()
            pages = [json.loads(m["content"]) for m in messages if m["role"] == "tool" and '"nextOffset"' in m["content"]]
            if len(pages) < 2:
                return tool("read_artifact", artifactRef=reference, offset=pages[-1]["nextOffset"] if pages else 0, limit=1024)
            assert "".join(p["text"] for p in pages) == REPORT[:pages[-1]["nextOffset"]]
            return tool("conversation_message", mode="send", conversationId=PARENT_ID.search(prefix).group(1), content="R1 conclusion", artifactRef=reference)
        if last["content"] == "R2 only":
            return tool("resource", id="R2")
        if last["role"] == "tool" and "truncated model text" in last["content"]:
            return text_result("R2 done")
        if last["content"] == "safe":
            return text_result("safe")
        if last["content"] == "fork":
            return tool("read_artifact", artifactRef=self.reference, offset=0, limit=100)
        if last["role"] == "tool" and last["content"].startswith("Tool error:"):
            return text_result("finished")
        if last["role"] == "tool" and ("nextOffset" in last["content"] or '"error"' in last["content"]):
            page = json.loads(last["content"])
            if not page.get("error") and not page["done"]:
                return tool("read_artifact", artifactRef=self.reference, offset=page["nextOffset"], limit=8192)
            if self.fault in ("summary", "recall"):
                return text_result("DERIVED " + "a" * 12000)
            return tool("end", answer="finished") if self.workflow else text_result("finished")
        if internal:
            if self.fault in ("summary", "recall") and self.mode != "two-hop":
                return text_result("DERIVED " + "a" * 12000)
            if self.fault == "completion":
                self.readable = False
            if self.mode == "plain" or self.fault == "completion":
                return text_result("R1 final")
            if self.fault in ("missing", "damaged"):
                digest = self.records("inbox:")[0]["handoff"]["digest"]
                path = evidence.artifacts_dir(self.session) / (digest + ".json")
                if self.fault == "missing":
                    path.unlink()
                else:
                    path.write_bytes(b"damaged")
            return tool("read_artifact", artifactRef=REF.search(internal["content"]).group(), offset=0, limit=8192)
        if last["role"] == "tool":
            await self.sent.wait()
            return tool("end", answer="stale") if self.workflow else text_result("stale")
        target = "relay" if self.mode == "two-hop" else "leaf"
        return create_call(target, target)

    def open(self, directory):
        def execute(_):
            self.executions += 1
            return {"title": REPORT if self.fault == "evidence" else "R1"}

        def format_value(value):
            self.formats += 1
            return evidence.serialize(value).decode() if self.fault == "evidence" else REPORT

        resource = define_tool(name="resource", description="Read the resource", sources=["library"],
                               parameters={"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]},
                               execute=execute, to_model=format_value)
        target = {"end": END_SCHEMA, "model": "prov/text"}
        delegation = {"maxGeneration": 3, "maxChildren": 5, "targets": {
            "leaf": {**target, "instructions": "LEAF", "tools": ["resource"]},
            "relay": {**target, "instructions": "RELAY"}}}
        if self.workflow:
            async def advance(_, ctx):
                ctx.finish(await ctx.investigate("work", "parent", "investigate"))
            channel = define_workflow_channel(name="chat", version="1", delegation=delegation,
                        execute={"configurations": {"parent": {**target, "instructions": "PARENT", "tools": []}}},
                        initial=lambda _: {}, advance=advance)
        else:
            channel = define_interactive_channel(name="chat", version="1", model="prov/text", instructions="PARENT",
                                                 tools=["resource"], delegation=delegation)
        window = 200000
        if self.fault in ("summary", "recall"):
            window = 12000 if self.mode == "two-hop" else 6500
        provider = {**PROVIDER, "models": [{**PROVIDER["models"][0], "contextTokens": window, "maxOutputTokens": 200}]}
        server = create_agent_server(data_dir=directory, channels=[channel], registered_tools=[resource],
                                    providers=[provider], resolve_credential=lambda *_: "secret", authorize=self.authorize, protocol=self)
        self.servers.append(server)
        self.session = server.create_session(channel="chat", session_id=self.id, principal=PRINCIPAL)
        return self.session

    async def submit(self, request="tree", content="investigate"):
        submission = await self.session.submit(request_id=request, content=content)
        return await submission.wait()

    def rows(self):
        return [json.loads(line) for line in Path(self.session._journal.path).read_text().splitlines()]

    def replay(self, source, rows, tail=""):
        directory = self.path / str(uuid4())
        artifacts = evidence.artifacts_dir(source)
        shutil.copytree(artifacts, directory / "chat" / artifacts.name)
        journal = directory / "chat" / Path(source._journal.path).name
        journal.write_text("".join(json.dumps(row) + "\n" for row in rows) + tail)
        return self.open(directory)


@asynccontextmanager
async def tree(path, **options):
    subject = Tree(path, **options)
    subject.open(path)
    try:
        yield subject
    finally:
        subject.sent.set()
        subject.release.set()
        subject.leaf_sent.set()
        for server in reversed(subject.servers):
            await server.close()


def error_is(code):
    return pytest.raises(ServiceError, match=f"^{code}$")


@pytest.mark.parametrize("mode", ["handoff", "two-hop"])
@run
async def test_child_failure_and_branch_rewind(tmp_path, mode):
    async with tree(tmp_path, mode=mode) as t:
        await t.submit("safe", "safe")
        point = t.session.safe_points()["items"][-1]
        assert await t.submit() == {"status": "completed", "output": "finished"}
        inboxes = t.records("inbox:")
        assert len(inboxes) == (2 if mode == "two-hop" else 1)
        original = inboxes[0]["handoff"]
        for inbox in inboxes:
            assert inbox["delivery"] == "consumed" and inbox["handoff"] == original
            loc = {"conversationId": original["conversationId"], "conversationKey": original["conversationKey"],
                   "callRef": original["producerCallRef"], "sources": ["library"]}
            assert inbox["producers"] == [loc]
            rows = [row["changes"] for row in t.rows() if any(c["id"] == "inbox:" + inbox["messageId"] for c in row["changes"])]
            accepted, consumed = rows
            assert any(c["id"] == "call:" + inbox["messageId"] and c["value"]["status"] == "succeeded" for c in accepted)
            assert any(c["value"].get("role") == "tool" and json.loads(c["value"]["content"]) == {
                "accepted": True, "messageId": inbox["messageId"], "artifactRef": t.reference} for c in accepted)
            assert any(c["value"].get("inboxId") == inbox["messageId"] and c["value"]["producers"] == [loc] for c in consumed)
        assert t.session._journal.records[original["conversationKey"]]["status"] == "failed"
        parent_pages = [json.loads(m["content"]) for m in t.session.messages(limit=200)["messages"] if m.get("name") == "read_artifact"]
        assert parent_pages[-1]["done"] and "".join(p["text"] for p in parent_pages) == REPORT
        assert len(t.pages()) - len(parent_pages) == (2 if mode == "two-hop" else 0)
        assert all(c["producerCallRef"] == original["producerCallRef"] for c in t.calls("read_artifact"))
        if mode == "two-hop":
            source, rows = t.session, t.rows()
            recipient = next(i for i in inboxes if i["targetKey"] == source.conversation["key"])
            key = "inbox:" + recipient["messageId"]
            sent = next(i for i, row in enumerate(rows) if any(c["id"] == key for c in row["changes"]))
            first_page = next(i for i, row in enumerate(rows) if any(c["value"].get("turnId") == recipient["targetTurn"] and c["value"].get("name") == "read_artifact" and c["value"].get("status") == "succeeded" for c in row["changes"]))
            assert first_page > sent > 0
            before = len(t.requests)
            line = json.dumps(rows[sent])
            t.replay(source, rows[:sent], line[:len(line) // 2])
            assert len(t.records("inbox:")) == 1
            assert t.session._journal.records.get("call:" + recipient["messageId"], {}).get("status") != "succeeded"
            cold = t.replay(source, rows[:first_page + 1])
            assert sum(m.get("name") == "read_artifact" for m in cold.messages(limit=200)["messages"]) == 1
            assert len(t.requests) == before and cold.recover()
            assert await t.submit() == {"status": "completed", "output": "finished"}
            recovered = [json.loads(m["content"]) for m in cold.messages(limit=200)["messages"] if m.get("name") == "read_artifact"]
            assert recovered[-1]["done"] and "".join(p["text"] for p in recovered) == REPORT
            denied = t.replay(source, rows[:sent + 1])
            t.readable = False
            assert denied.recover()
            assert (await t.submit())["code"] == "conversation-forbidden"
            assert denied._journal.records[key]["delivery"] == "discarded"
            t.readable = True
            t.session = source
        assert (t.executions, t.formats) == (1, 1)
        t.readable = False
        with error_is("forbidden"):
            t.session.messages()
        with error_is("forbidden"):
            t.session.tool_facts(request_id="tree", conversation_id=t.session.conversation["conversationId"])
        if mode == "two-hop":
            relay_id = next(i["senderConversationId"] for i in inboxes if i["targetKey"] == t.session.conversation["key"])
            with error_is("forbidden"):
                t.session.tool_facts(request_id="tree", conversation_id=relay_id)
            mark = len(t.requests)
            assert (await t.submit("revoked", "next"))["status"] == "failed"
            assert len(t.requests) == mark
        t.readable = True
        t.session.rewind(operation_id="fork", point_id=point["pointId"], expected_head=t.session.safe_points()["branch"])
        mark = len(t.accesses)
        await t.submit("fork", "fork")
        assert t.calls("read_artifact")[-1]["error"]["code"] == "artifact-not-found"
        assert not any(a.get("tool", {}).get("name") == "resource" for a in t.accesses[mark:])


@pytest.mark.parametrize("mode", ["plain", "handoff"])
@pytest.mark.parametrize("fault", ["consume", "completion"])
@run
async def test_revocation(tmp_path, mode, fault):
    async with tree(tmp_path, mode=mode, fault=fault) as t:
        assert (await t.submit("r2", "R2 only"))["status"] == "completed"
        assert (await t.submit())["code"] == "conversation-forbidden"
        assert t.session.tool_facts(request_id="r2", conversation_id=t.session.conversation["conversationId"])["items"]
        assert t.records("inbox:")[0]["delivery"] == ("discarded" if fault == "consume" else "consumed")
        assert not any(m.get("content") == "R1 final" for m in t.records("message:"))
        if fault == "completion":
            with error_is("forbidden"):
                t.session.messages()


@run
async def test_relay_refuses_grandchild_before_consumption(tmp_path):
    async with tree(tmp_path, mode="two-hop", fault="consume") as t:
        await t.submit()
        inbox, = t.records("inbox:")
        assert inbox["delivery"] == "discarded"
        assert inbox["targetKey"] != t.session.conversation["key"]
        assert not t.calls("read_artifact")
        assert all("Internal message from conversation" not in m["content"] for request in t.requests
                   for m in request["payload"]["messages"] if m["role"] == "user")
        assert (t.executions, t.formats) == (1, 1)


@pytest.mark.parametrize("fault", ["damaged", "missing"])
@run
async def test_unavailable_bytes(tmp_path, fault):
    async with tree(tmp_path, fault=fault) as t:
        await t.submit()
        assert t.calls("read_artifact")[0]["error"]["code"] == "artifact-unavailable"
        at = next(i for i,a in enumerate(t.accesses) if a.get("tool", {}).get("name") == "read_artifact")
        assert t.accesses[at + 1]["tool"] == {"name": "resource", "arguments": {"id": "R1"}}


@run
async def test_workflow_receives_without_execution_right(tmp_path):
    async with tree(tmp_path, workflow=True) as t:
        assert await t.submit() == {"status": "completed", "output": {"answer": "finished"}}
        assert "".join(p["text"] for p in t.pages()) == REPORT
        assert all(not any(s["name"] == "resource" for s in r["payload"]["tools"])
                   for r in t.requests if "PARENT" in r["payload"]["messages"][0]["content"])


@run
async def test_evidence_representation(tmp_path):
    async with tree(tmp_path, fault="evidence") as t:
        await t.submit()
        assert t.records("inbox:")[0]["handoff"]["kind"] == "evidence"
        assert json.loads("".join(p["text"] for p in t.pages())) == {"title": REPORT}
        assert (t.executions, t.formats) == (1, 1)


@run
async def test_serial_predecessor(tmp_path):
    async with tree(tmp_path) as t:
        t.batch_ref = str(uuid4())
        original = batch.adopted_calls
        def calls(result):
            if result.get("toolCalls", [{}])[0].get("name") == "resource":
                with patch.object(batch, "new_ref", side_effect=[t.batch_ref, str(uuid4())]):
                    return original(result)
            return original(result)
        with patch.object(batch, "adopted_calls", calls):
            assert (await t.submit())["status"] == "completed"
        assert t.records("inbox:")[0]["handoff"]["producerCallRef"] == t.batch_ref
        assert "".join(p["text"] for p in t.pages()) == REPORT


@run
async def test_cold_recovery_at_send_pending_and_first_page(tmp_path):
    async with tree(tmp_path) as t:
        await t.submit()
        source, rows = t.session, t.rows()
        inbox = t.records("inbox:")[0]
        key = "inbox:" + inbox["messageId"]
        accepted = next(i for i,row in enumerate(rows) if any(c["id"] == key for c in row["changes"]))
        first_page = next(i for i,row in enumerate(rows) if any(c["id"].startswith("call:") and c["value"].get("name") == "read_artifact" and c["value"]["status"] == "succeeded" for c in row["changes"]))
        before = len(t.requests)
        t.replay(source, rows[:accepted], json.dumps(rows[accepted])[:80])
        assert len(t.requests) == before and t.records("inbox:") == []
        assert t.session._journal.records.get("call:" + inbox["messageId"], {}).get("status") != "succeeded"
        t.session.recover()
        assert t.records("inbox:") == []
        for cut in (accepted, first_page):
            before = len(t.requests)
            session = t.replay(source, rows[:cut + 1])
            view = session._history_snapshot()
            owner = lineage.handoff_owner(view.records, session._history_messages(view, inbox["targetKey"]),
                                         session.conversation["conversationId"], inbox["targetTurn"], t.reference)
            assert (owner is not None) == (cut == first_page)
            assert len(t.requests) == before
            assert session.recover()
            assert await t.submit() == {"status": "completed", "output": "finished"}
            assert "".join(p["text"] for p in t.pages()) == REPORT
            assert [c["value"]["delivery"] for row in t.rows() for c in row["changes"] if c["id"] == key] == ["pending", "consumed"]
            assert (t.executions, t.formats) == (1, 1)
        for allowed in (None, False):
            session = t.replay(source, rows[:accepted + 1])
            t.readable = allowed
            assert session.recover()
            outcome = await t.submit()
            if allowed is None:
                assert outcome == {"status": "blocked", "code": "authorization-unavailable"}
                assert t.records("inbox:")[0]["delivery"] == "pending"
                t.readable = True
                assert session.recover()
                assert (await t.submit())["status"] == "completed"
            else:
                assert outcome["code"] == "conversation-forbidden"
                assert t.records("inbox:")[0]["delivery"] == "discarded"
            assert (t.executions, t.formats) == (1, 1)


@run
async def test_legacy_source_only_reopens(tmp_path):
    async with tree(tmp_path, mode="plain") as t:
        await t.submit()
        rows = t.rows()
        for row in rows:
            for change in row["changes"]:
                for key in ("inboxId", "producers", "handoff"):
                    change["value"].pop(key, None)
        session = t.replay(t.session, rows)
        t.readable = False
        assert any("R1 conclusion" in m["content"] for m in session.messages()["messages"])
        assert not session.recover()


@run
async def test_unreachable_precedes_all_questions_and_io(tmp_path):
    async with tree(tmp_path) as t:
        t.probe = "p1." + "0" * 64
        with patch.object(evidence, "read", wraps=evidence.read) as io:
            await t.submit()
        assert not io.called
        assert t.calls("conversation_message")[0]["error"]["code"] == "artifact-not-found"
        assert not any(a["action"] == "execute" and a.get("tool", {}).get("name") == "conversation_message" for a in t.accesses)
        assert t.records("inbox:") == []


@pytest.mark.parametrize("mode", ["plain", "handoff", "two-hop"])
@pytest.mark.parametrize("phase", ["summary", "recall"])
@run
async def test_compaction_and_recall_recheck_original(tmp_path, mode, phase):
    async with tree(tmp_path, mode=mode, fault=phase) as t:
        assert (await t.submit())["status"] == "completed"
        if mode == "two-hop":
            assert t.pages()[-1]["done"] and (t.executions, t.formats) == (1, 1)
        result = await t.submit("next", "u" * (21000 if mode == "two-hop" else 9000))
        assert t.readable is False and result["status"] == "failed"
        if phase == "summary":
            assert all(not any(m["content"].startswith("Historical source only") for m in r["payload"]["messages"]) for r in t.requests)
        else:
            recall = t.calls("recall")[0]
            assert recall["error"]["code"] == "forbidden" and "evidence" not in recall


@pytest.mark.parametrize("mode", ["plain", "explicit"])
@run
async def test_later_input_rejects_before_execute(tmp_path, mode):
    async with tree(tmp_path) as t:
        await t.submit()
        t.next_input = mode
        mark = len(t.accesses)
        assert (await t.submit("other", "next tree"))["status"] == "completed"
        call = t.calls("conversation_message")[-1]
        assert call["requestId"] == "other"
        assert call["error"]["code"] == ("conversation-forbidden" if mode == "plain" else "artifact-not-found")
        if mode == "plain":
            assert call["error"]["details"]["constraint"] == "material-read"
        assert len(t.records("inbox:")) == 1
        assert not any(a["action"] == "execute" and a.get("tool", {}).get("name") == "conversation_message" for a in t.accesses[mark:])


@run
async def test_running_and_foreign_producers(tmp_path):
    async with tree(tmp_path) as t, tree(tmp_path / "other") as other:
        await t.submit()
        await other.submit()
        ref = t.calls("resource")[0]["callRef"]
        rows = t.rows()
        opened = next(i for i,row in enumerate(rows) if any(c["id"] == "call:" + ref and c["value"]["status"] == "running" for c in row["changes"]))
        session = t.replay(t.session, rows[:opened + 1])
        session._ensure_child_carriers()
        carrier = next(iter(session._children.values()))
        mark = len(t.accesses)
        with patch.object(evidence, "read", wraps=evidence.read) as io:
            for reference in (other.reference, t.reference):
                args = {"conversationId": session.conversation["conversationId"], "artifactRef": reference}
                with error_is("artifact-not-found"):
                    message.prepare_send(session, carrier, {"requestId": "tree", "turnId": carrier.turn_id}, args)
        assert not io.called and len(t.accesses) == mark and t.records("inbox:") == []


@run
async def test_inconsistent_durable_binding(tmp_path):
    async with tree(tmp_path) as t:
        await t.submit()
        view = t.session._history_snapshot()
        item = t.records("inbox:")[0]
        cid = t.session.conversation["conversationId"]
        msg = next(m for m in t.session._history_messages(view, item["targetKey"]) if "inboxId" in m)
        ikey = "inbox:" + item["messageId"]
        mkey = f"message:{cid}:{msg['index']}"
        ref = item["handoff"]["producerCallRef"]
        for update in ({"bytes": -1}, {"conversationId": cid}, {"producerCallRef": "missing"}):
            records = copy.deepcopy(view.records)
            for key in (ikey, mkey):
                records[key]["handoff"].update(update)
            with error_is("corrupt-session"):
                lineage.consumed(records, records[mkey], cid)
        for key in ("call:" + ref, "call:" + item["messageId"], ikey):
            records = dict(view.records)
            del records[key]
            with error_is("corrupt-session"):
                lineage.consumed(records, msg, cid)
        records = copy.deepcopy(view.records)
        records["call:" + ref]["sources"] = []
        with error_is("corrupt-session"):
            lineage.consumed(records, msg, cid)


@pytest.mark.parametrize("gate", ["operation", "resource"])
@run
async def test_denied_gate_never_reads_projection(tmp_path, gate):
    async with tree(tmp_path, fault=gate) as t:
        io = []
        original = Path.read_bytes
        def read(path):
            if t.page_questions and not any(c["status"] != "running" for c in t.calls("read_artifact")):
                io.append(path.name)
            return original(path)
        with patch.object(Path, "read_bytes", read):
            await t.submit()
        page = t.calls("read_artifact")[0]
        assert page["error"]["code"] == "forbidden" and "evidence" not in page
        assert t.page_questions == (["read_artifact"] if gate == "operation" else ["read_artifact", "resource"])
        digest = t.records("inbox:")[0]["handoff"]["digest"]
        prepared = t.calls("resource")[0]["prepared"]["preparedRef"]
        assert digest + ".json" not in io
        assert (prepared + ".json" in io) == (gate == "resource")


@run
async def test_send_argument_shapes(tmp_path):
    valid = "p1." + "a" * 64
    async with tree(tmp_path) as t:
        t.batch_ref = str(uuid4())
        invalid = [("ask", valid), ("send", [valid]), ("send", "a" * 64), ("send", " "), ("send", None)]
        def invalid_batch(result):
            entries = result.get("toolCalls", [])
            if len(entries) == 2 and entries[0]["name"] == "resource":
                return tool_result(*[("conversation_message", json.dumps({"mode": mode, "artifactRef": ref,
                    "content": "x", "conversationId": t.session.conversation["conversationId"]})) for mode, ref in invalid])
            return result
        original = t.stream
        async def stream(request):
            async for result in original(request):
                yield invalid_batch(result)
        t.stream = stream
        await t.submit()
        assert [c["error"]["code"] for c in t.calls("conversation_message")] == ["invalid-arguments"] * len(invalid)
        assert not any(a["action"] == "execute" and a.get("tool", {}).get("name") == "conversation_message" for a in t.accesses)
        assert t.records("inbox:") == []
