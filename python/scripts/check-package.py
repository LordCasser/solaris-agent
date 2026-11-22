#!/usr/bin/env python3
"""Check that the built solaris-agent wheel is consumable on its own.

The check builds a wheel from a temporary copy of this package, installs it
into a fresh virtual environment, and runs a generation-only consumer that
imports nothing but the public `solaris_agent` entry. The default mode also
proves the optional `mcp` dependency is absent; `--mcp` installs the wheel
with that extra and checks its public declaration instead.

Run it with the package's development interpreter:

    .venv/bin/python scripts/check-package.py
    .venv/bin/python scripts/check-package.py --mcp

The build frontend (`build`) is a development tool, never a runtime
dependency. The `--mcp` install may need network access when pip has no
cached wheels.
"""

import argparse
import email
import importlib.util
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
# 期望版本从 pyproject 派生，避免每次发布手工同步本脚本。
EXPECTED_VERSION = re.search(
    r'^version = "([^"]+)"',
    (PROJECT_ROOT / "pyproject.toml").read_text(),
    re.M,
).group(1)
BUILD_TIMEOUT = 600
INSTALL_TIMEOUT = 900
CONSUMER_TIMEOUT = 180
OUTPUT_TAIL = 4000
EXTRA_MARKER = re.compile(r'extra\s*==\s*["\']([^"\']+)["\']')

#: Runs inside the temporary venv. It may import only the public package
#: entry, so a wheel missing a module or depending on the source tree fails
#: here. The fake protocol keeps the run offline and makes model dispatches
#: countable.
CONSUMER = r'''
import asyncio
import importlib
import sys
import tempfile
from importlib import metadata as importlib_metadata
from pathlib import Path
from uuid import uuid4

import solaris_agent
from solaris_agent import (ModelError, ServiceError, create_agent_server,
                           define_generation_channel,
                           define_interactive_channel, define_tool)

MODE = sys.argv[1] if len(sys.argv) > 1 else "default"
if MODE not in {"default", "mcp"}:
    raise SystemExit(f"unknown consumer mode: {MODE}")

PACKAGE_FILE = Path(solaris_agent.__file__).resolve()
PREFIX = Path(sys.prefix).resolve()
if (PREFIX not in PACKAGE_FILE.parents
        or "site-packages" not in PACKAGE_FILE.parts):
    raise SystemExit(
        f"solaris_agent was imported outside the check venv: {PACKAGE_FILE}")

if MODE == "default":
    try:
        importlib.import_module("mcp")
    except ImportError:
        MCP_STATE = "absent"
    else:
        raise SystemExit("mcp is importable in the default wheel environment")
else:
    try:
        importlib.import_module("mcp")
    except ImportError:
        raise SystemExit(
            "mcp is missing after installing the [mcp] extra") from None
    from solaris_agent import define_mcp_tools

    source = define_mcp_tools(
        command=["solaris-check-mcp"], name_prefix="probe_")
    if (source.command != ["solaris-check-mcp"]
            or source.name_prefix != "probe_"):
        raise SystemExit(f"unexpected MCP source declaration: {source!r}")
    MCP_STATE = "mcp-" + importlib_metadata.version("mcp")

PROVIDER = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
}
PRINCIPAL = {"namespace": "package-check", "id": "consumer"}


class FakeProtocol:
    """Offline protocol double that counts stream dispatches."""

    def __init__(self):
        self.calls = 0

    def stream(self, request):
        self.calls += 1
        return self._stream()

    async def _stream(self):
        yield {"type": "result", "text": "answer", "stop": "stop"}


def assemble(data_dir, protocol):
    channel = define_generation_channel(
        name="gen", version="1", model="prov/text",
        instructions="Answer briefly.",
        read_output=lambda text, _content: {"text": text.upper()})
    return create_agent_server(
        data_dir=data_dir, channels=[channel], providers=[PROVIDER],
        authorize=lambda _access: True,
        resolve_credential=lambda _principal, _ref: "secret",
        protocol=protocol)


async def consume():
    with tempfile.TemporaryDirectory(
            prefix="solaris-wheel-consumer-") as data_dir:
        session_id = str(uuid4())

        first_protocol = FakeProtocol()
        first_server = assemble(data_dir, first_protocol)
        try:
            session = first_server.create_session(
                channel="gen", session_id=session_id, principal=PRINCIPAL)
            submission = await session.submit(
                request_id="check-request", content="hello")
            first = await submission.wait()
        finally:
            await first_server.close()

        if first != {"status": "completed", "output": {"text": "ANSWER"}}:
            raise SystemExit(f"unexpected first result: {first!r}")
        if first_protocol.calls != 1:
            raise SystemExit(
                f"first submission dispatched {first_protocol.calls} model "
                "calls, expected 1")

        replay_protocol = FakeProtocol()
        replay_server = assemble(data_dir, replay_protocol)
        try:
            reopened = replay_server.open_session(
                channel="gen", session_id=session_id, principal=PRINCIPAL)
            submission = await reopened.submit(
                request_id="check-request", content="hello")
            replayed = await submission.wait()
        finally:
            await replay_server.close()

        if replayed != first:
            raise SystemExit(
                f"replayed result changed: first={first!r} "
                f"replay={replayed!r}")
        if replay_protocol.calls != 0:
            raise SystemExit(
                f"replay dispatched {replay_protocol.calls} model calls, "
                "expected 0")

        # Real interactive channel from public `solaris_agent` entry only:
        # full-page parseable JSON to done, report suffix readable, single execution,
        # and zero delivery after revocation.
        import json
        import re

        escape_unit = 'A"\\中\n😀'
        full_report = "\ufeff" + (escape_unit * 2000) + "SUFFIX_TAIL"
        marker = re.compile(
            r"^(?P<prefix>[\s\S]*)\n\[truncated model text; "
            r"source=(?P<kind>evidence|projection)]\n"
            r'read_artifact\(\{"artifactRef":"(?P<ref>p1\.[0-9a-f]{64})",'
            r'"offset":(?P<offset>\d+),"limit":8192\}\)$')
        state = {"exec": 0, "fmt": 0, "deny": False, "revoked_calls": 0,
                 "p1": "", "prefix": "", "collected": "", "pages": 0, "phase": "run"}

        def run_report(_ctx):
            state["exec"] += 1
            return {"id": "rep-1"}

        def fmt_report(_val):
            state["fmt"] += 1
            return full_report

        report_tool = define_tool(
            name="report",
            description="Expand inline value into a long escape-dense report.",
            parameters={"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]},
            sources=["vault"],
            execute=run_report,
            to_model=fmt_report,
        )
        interactive = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Answer with tools.", tools=["report"],
        )
        roomy_provider = {
            **PROVIDER,
            "models": [{"id": "text", "contextTokens": 65536, "maxOutputTokens": 512}],
        }

        class InteractiveProtocol:
            def stream(self, request):
                return self._run(request)

            async def _run(self, request):
                if state["phase"] == "revoked":
                    state["revoked_calls"] += 1
                    yield {"type": "result", "text": "must-not-send", "stop": "stop"}
                    return
                last = request["payload"]["messages"][-1]
                if last["role"] == "user":
                    yield {"type": "result", "text": "", "stop": "tools",
                           "toolCalls": [{"id": "t1", "name": "report", "arguments": '{"id":"rep-1"}'}]}
                    return
                if not state["p1"]:
                    m = marker.match(last["content"])
                    if m is None or m.group("kind") != "projection":
                        raise SystemExit(f"missing two-line p1 projection marker: {last['content'][-160:]!r}")
                    state["prefix"] = m.group("prefix")
                    state["p1"] = m.group("ref")
                    yield {"type": "result", "text": "", "stop": "tools",
                           "toolCalls": [{"id": "p0", "name": "read_artifact",
                                          "arguments": json.dumps({"artifactRef": state["p1"], "offset": int(m.group("offset")), "limit": 8192})}]}
                    return
                if len(last["content"].encode("utf-8")) > 8192:
                    raise SystemExit("full page JSON exceeded 8192 UTF-8 bytes")
                page = json.loads(last["content"])
                if page["artifactRef"] != state["p1"]:
                    raise SystemExit("page artifactRef mismatch")
                state["pages"] += 1
                state["collected"] += page["text"]
                if not page["done"]:
                    if not page["text"]:
                        raise SystemExit("non-terminal page must advance")
                    yield {"type": "result", "text": "", "stop": "tools",
                           "toolCalls": [{"id": f"p{state['pages']}", "name": "read_artifact",
                                          "arguments": json.dumps({"artifactRef": state["p1"], "offset": page["nextOffset"], "limit": 8192})}]}
                    return
                yield {"type": "result", "text": "all-read", "stop": "stop"}

        def authorize_chat(access):
            if (state["deny"] and access.get("action") == "read"
                    and isinstance(access.get("tool"), dict)
                    and access["tool"].get("name") == "report"
                    and isinstance(access["tool"].get("arguments"), dict)
                    and access["tool"]["arguments"].get("id") == "rep-1"):
                return False
            return True

        chat_server = create_agent_server(
            data_dir=data_dir, channels=[interactive], providers=[roomy_provider],
            registered_tools=[report_tool], authorize=authorize_chat,
            resolve_credential=lambda _p, _r: "secret", protocol=InteractiveProtocol(),
        )
        try:
            chat = chat_server.create_session(
                channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
            outcome = await (await chat.submit(request_id="i1", content="read report")).wait()
            if outcome != {"status": "completed", "output": "all-read"}:
                raise SystemExit(f"unexpected interactive result: {outcome!r}")
            if state["pages"] < 2:
                raise SystemExit(f"expected >= 2 pages, got {state['pages']}")
            if state["prefix"] + state["collected"] != full_report:
                raise SystemExit("prefix + paged text did not reconstruct full report suffix verbatim")
            if state["exec"] != 1 or state["fmt"] != 1:
                raise SystemExit(f"expected single execution/format, got {state['exec']}/{state['fmt']}")
            state["phase"] = "revoked"
            state["deny"] = True
            try:
                chat.messages()
            except ServiceError as err:
                if err.code != "forbidden":
                    raise SystemExit(f"expected forbidden on messages, got {err.code}") from None
            else:
                raise SystemExit("messages() succeeded after revocation")
            denied = await (await chat.submit(request_id="i2", content="after revoke")).wait()
            if denied != {"status": "failed", "code": "forbidden"}:
                raise SystemExit(f"expected failed/forbidden after revocation, got {denied!r}")
            if state["revoked_calls"] != 0:
                raise SystemExit(f"expected 0 model calls after revocation, got {state['revoked_calls']}")
        finally:
            await chat_server.close()

        # Consume a child projection through explicit send, then recheck its original resource on cold open.
        handoff = {"calls": 0, "text": "", "pages": 0, "deny": False}
        sent = asyncio.Event()
        e_channel = define_interactive_channel(name="handoff", version="1", model="prov/text", instructions="PARENT",
            tools=["report"], delegation={"maxGeneration": 2, "maxChildren": 1, "targets": {"leaf": {
                "instructions": "LEAF", "model": "prov/text", "tools": ["report"], "end": {"type": "object"}}}})

        def e_call(name, **args):
            return {"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": name, "name": name, "arguments": json.dumps(args)}]}

        class HandoffProtocol:
            async def stream(self, request):
                handoff["calls"] += 1
                messages = request["payload"]["messages"]
                last = messages[-1]
                if "LEAF" in messages[0]["content"]:
                    if last["role"] == "user":
                        yield e_call("report", id="rep-1")
                    elif last.get("callId") == "report":
                        parent = re.search(r"your parent conversation ID is ([^.;\s]+)", messages[0]["content"]).group(1)
                        yield e_call("conversation_message", mode="send", conversationId=parent, content="report", artifactRef=marker.match(last["content"]).group("ref"))
                    else:
                        assert json.loads(last["content"])["accepted"]
                        sent.set()
                        yield e_call("end")
                elif last.get("callId") == "read_artifact":
                    page = json.loads(last["content"])
                    assert len(last["content"].encode()) <= 8192
                    handoff["text"] += page["text"]
                    handoff["pages"] += 1
                    if page["done"]:
                        yield {"type": "result", "text": "received", "stop": "stop"}
                    else:
                        yield e_call("read_artifact", artifactRef=page["artifactRef"], offset=page["nextOffset"], limit=8192)
                elif "Internal message from conversation" in last["content"]:
                    ref = re.search(r"p1\.[a-f0-9]{64}", last["content"]).group()
                    yield e_call("read_artifact", artifactRef=ref, offset=0, limit=8192)
                elif last.get("callId") == "conversation_create":
                    await sent.wait()
                    yield {"type": "result", "text": "stale", "stop": "stop"}
                else:
                    yield e_call("conversation_create", key="leaf", target="leaf", material="Produce report")

        def e_server():
            def authorize(access):
                tool = access.get("tool") or {}
                return not (handoff["deny"] and access["action"] == "read" and tool.get("name") == "report" and tool["arguments"].get("id") == "rep-1")
            return create_agent_server(data_dir=data_dir, channels=[e_channel], registered_tools=[report_tool], providers=[roomy_provider],
                authorize=authorize, resolve_credential=lambda *_: "secret", protocol=HandoffProtocol())

        identity = dict(channel="handoff", session_id=str(uuid4()), principal=PRINCIPAL)
        before_exec, before_fmt = state["exec"], state["fmt"]
        e = e_server()
        try:
            s = e.create_session(**identity)
            outcome = await asyncio.wait_for((await s.submit(request_id="e", content="start")).wait(), 15)
            assert outcome == {"status": "completed", "output": "received"}, outcome
            assert handoff["pages"] >= 2 and handoff["text"] == full_report
        finally:
            await e.close()
        calls = handoff["calls"]
        e = e_server()
        try:
            s = e.open_session(**identity)
            assert await (await s.submit(request_id="e", content="start")).wait() == outcome
            handoff["deny"] = True
            try:
                s.messages()
            except ServiceError as err:
                assert err.code == "forbidden"
            else:
                raise AssertionError("revoked handoff remained readable")
            assert (await (await s.submit(request_id="denied", content="after revoke")).wait())["status"] == "failed"
            assert (handoff["calls"] - calls, state["exec"] - before_exec, state["fmt"] - before_fmt) == (0, 1, 1)
        finally:
            await e.close()

        # Real recall main chain from public `solaris_agent` entry only:
        # W-05 adoption -> Chinese recall with synthesis -> precise read to end ->
        # read_artifact(p1) to done -> revoke uncited candidate zero delivery.
        recall_report = f"初测耗时17秒：{escape_unit * 1800}RECALL_WHEEL_TAIL"
        recall_correction = "更正耗时5秒，替代初测17秒"
        short_summary = "\n".join(
            f"{h}\n无记录"
            for h in ("任务与约束", "事实与证据", "已完成动作", "未决问题", "当时的工作位置"))
        rc = {
            "report_exec": 0, "amend_exec": 0, "synth": 0,
            "summaries": 0, "overflow_sent": False, "checking_old_ref": False,
            "revoke": False, "revoked_calls": 0, "stage": 0,
            "initial_ref": "", "precise_offset": 0, "precise_pages": 0,
            "reassembled": "", "p1": "", "prefix": "", "collected": "", "art_pages": 0,
        }

        def rc_report(_ctx):
            rc["report_exec"] += 1
            return recall_report

        def rc_amend(_ctx):
            rc["amend_exec"] += 1
            return recall_correction

        rc_report_tool = define_tool(
            name="fetch_report", description="Fetch long report for recall.",
            parameters={"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]},
            sources=["reports"], execute=rc_report, to_model=lambda v: v)
        rc_amend_tool = define_tool(
            name="amend_note", description="Fetch correction for recall.",
            parameters={"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]},
            sources=["corrections"], execute=rc_amend, to_model=lambda v: v)
        rc_channel = define_interactive_channel(
            name="recall-chat", version="1", model="prov/text",
            instructions="Recall wheel consumer.",
            tools=["fetch_report", "amend_note"],
            recall={"synthesis": True})
        rc_provider = {
            **PROVIDER,
            "models": [{"id": "text", "contextTokens": 30000, "maxOutputTokens": 200}],
        }

        class RecallProtocol:
            def stream(self, request):
                return self._run(request)

            async def _run(self, request):
                if rc["revoke"]:
                    rc["revoked_calls"] += 1
                    yield {"type": "result", "text": "must-not-send", "stop": "stop"}
                    return
                tools = request["payload"].get("tools")
                if tools is None:
                    user_text = next(
                        (m.get("content", "") for m in request["payload"]["messages"]
                         if m.get("role") == "user"), "")
                    if user_text.startswith("Historical source only"):
                        rc["summaries"] += 1
                        if rc["overflow_sent"]:
                            assert "FIRST_SUMMARY" in user_text, "W-05 omitted the previous manual summary"
                        yield {"type": "result", "text": short_summary + (" ROLLED_SUMMARY" if rc["overflow_sent"] else " FIRST_SUMMARY"), "stop": "stop"}
                        return
                    rc["synth"] += 1
                    body = json.loads(user_text[user_text.index("{"):])
                    if len(body["candidates"]) != 2:
                        raise SystemExit(f"expected 2 recall candidates, got {len(body['candidates'])}")
                    yield {
                        "type": "result", "stop": "stop",
                        "text": json.dumps({"status": "answered", "answer": "初测17秒", "citations": [body["candidates"][0]["ref"]]}),
                        "usage": {"input": 50, "output": 12},
                        "finalFields": ["input", "output"],
                    }
                    return
                messages = request["payload"]["messages"]
                last = messages[-1]
                if last["role"] == "user" and last["content"].startswith("roll "):
                    if not rc["overflow_sent"]:
                        rc["overflow_sent"] = True
                        raise ModelError("context-overflow")
                    assert any("ROLLED_SUMMARY" in m["content"] for m in messages)
                    rc["checking_old_ref"] = True
                    yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": "stale", "name": "recall", "arguments": json.dumps({"ref": rc["initial_ref"]})}]}
                    return
                if rc["checking_old_ref"]:
                    assert last["role"] == "tool" and "recall-not-found" in last["content"]
                    rc["checking_old_ref"] = False
                    yield {"type": "result", "text": "stale confirmed", "stop": "stop"}
                    return
                if last["role"] == "user" and last["content"] in {"before adoption", "after adoption"}:
                    inherited = last["content"] == "after adoption"
                    assert any(t["name"] == "recall" for t in tools) == inherited
                    assert any("FIRST_SUMMARY" in m["content"] for m in messages) == inherited
                    yield {"type": "result", "text": "branch confirmed", "stop": "stop"}
                    return
                if any(t.get("name") == "recall" for t in tools):
                    if last["role"] == "user":
                        assert any("FIRST_SUMMARY" in m["content"] for m in messages)
                    if not rc["initial_ref"]:
                        if last["role"] == "user":
                            yield {"type": "result", "text": "", "stop": "tools",
                                   "toolCalls": [{"id": "rq1", "name": "recall", "arguments": '{"query":"耗时"}'}]}
                            return
                        found = json.loads(last["content"])
                        if found["status"] != "matches" or found["synthesis"] != "answered" or len(found["evidence"]) != 2:
                            raise SystemExit(f"unexpected recall query result: {found!r}")
                        rc["initial_ref"] = found["evidence"][0]["ref"]
                        yield {"type": "result", "text": "", "stop": "tools",
                               "toolCalls": [{"id": "rp0", "name": "recall",
                                              "arguments": json.dumps({"ref": rc["initial_ref"], "offset": 0, "limit": 1500})}]}
                        return
                    if not rc["p1"]:
                        if len(last["content"].encode("utf-8")) > 4096:
                            raise SystemExit("recall precise page exceeded 4096 bytes")
                        page = json.loads(last["content"])
                        rc["reassembled"] += page["text"]
                        rc["precise_offset"] = page["nextOffset"]
                        rc["precise_pages"] += 1
                        if not page["done"]:
                            yield {"type": "result", "text": "", "stop": "tools",
                                   "toolCalls": [{"id": f"rp{rc['precise_pages']}", "name": "recall",
                                                  "arguments": json.dumps({"ref": rc["initial_ref"], "offset": rc["precise_offset"], "limit": 1500})}]}
                            return
                        m = marker.match(rc["reassembled"])
                        if m is None:
                            raise SystemExit(f"reassembled recall receipt missing p1 marker: {rc['reassembled'][-180:]!r}")
                        rc["prefix"] = m.group("prefix")
                        rc["p1"] = m.group("ref")
                        yield {"type": "result", "text": "", "stop": "tools",
                               "toolCalls": [{"id": "ra0", "name": "read_artifact",
                                              "arguments": json.dumps({"artifactRef": rc["p1"], "offset": int(m.group("offset")), "limit": 8192})}]}
                        return
                    if len(last["content"].encode("utf-8")) > 8192:
                        raise SystemExit("read_artifact page exceeded 8192 bytes")
                    art = json.loads(last["content"])
                    rc["art_pages"] += 1
                    rc["collected"] += art["text"]
                    if not art["done"]:
                        yield {"type": "result", "text": "", "stop": "tools",
                               "toolCalls": [{"id": f"ra{rc['art_pages']}", "name": "read_artifact",
                                              "arguments": json.dumps({"artifactRef": rc["p1"], "offset": art["nextOffset"], "limit": 8192})}]}
                        return
                    yield {"type": "result", "text": "recall-chain-done", "stop": "stop"}
                    return
                rc["stage"] += 1
                if rc["stage"] == 1:
                    yield {"type": "result", "text": "", "stop": "tools",
                           "toolCalls": [{"id": "rb1", "name": "fetch_report", "arguments": '{"id":"r1"}'}]}
                    return
                if rc["stage"] == 2:
                    yield {"type": "result", "text": "", "stop": "tools",
                           "toolCalls": [{"id": "rb2", "name": "amend_note", "arguments": '{"id":"a1"}'}]}
                    return
                yield {"type": "result", "text": "a" * (105000 if rc["manual"] else 66000), "stop": "stop"}

        def authorize_recall(access):
            if rc["revoke"] and access.get("action") == "read":
                tool = access.get("tool") or {}
                if tool.get("name") == "amend_note" or "corrections" in (access.get("sources") or ()):
                    return False
            return True

        rc_options = dict(
            data_dir=data_dir, channels=[rc_channel], providers=[rc_provider],
            registered_tools=[rc_report_tool, rc_amend_tool],
            authorize=authorize_recall,
            resolve_credential=lambda _p, _r: "secret",
            protocol=RecallProtocol(),
        )
        empty_rc = rc.copy()
        rc_server = create_agent_server(**rc_options)

        async def check_recall_chain(manual):
            nonlocal rc_server
            rc.update(empty_rc, manual=manual)
            identity = dict(channel="recall-chat", session_id=str(uuid4()), principal=PRINCIPAL)
            rc_sess = rc_server.create_session(**identity)
            if (await (await rc_sess.submit(request_id="rc1", content="seed")).wait())["status"] != "completed":
                raise SystemExit("recall seed turn failed")
            if manual:
                await rc_sess.when_idle()
                points = rc_sess.safe_points()
                before_point = points["items"][-1]["pointId"]
                request = {"operationId": "rc1", "expectedHead": points["branch"]}
                input_usage = rc_sess.usage(request_id="rc1")["totals"]
                receipt = await rc_sess.compact(request)
                assert (receipt["status"], receipt["created"]) == ("adopted", True), receipt
                assert rc_sess.safe_points()["branch"] == points["branch"]
                assert rc_sess.safe_points()["items"] == points["items"]
                await rc_server.close()
                rc_server = create_agent_server(**rc_options)
                rc_sess = rc_server.open_session(**identity)
                assert await rc_sess.compact(request) == {**receipt, "created": False}
                try:
                    await rc_sess.compact({**request, "expectedHead": {**points["branch"], "head": "other"}})
                except ServiceError as error:
                    assert (error.code, error.status) == ("compaction-id-conflict", 409)
                else:
                    raise AssertionError("conflicting replay succeeded")
                assert rc_sess.usage(request_id="rc1")["totals"] == input_usage
                assert next(row for row in rc_sess.usage()["byOrigin"] if row["origin"] == "manual-compaction")["usage"]["attempts"] == 1
            done = await (await rc_sess.submit(request_id="rc2", content="find report" if manual else "u" * 27000)).wait()
            if done != {"status": "completed", "output": "recall-chain-done"}:
                raise SystemExit(f"unexpected recall main chain result: {done!r}")
            if rc["report_exec"] != 1 or rc["amend_exec"] != 1 or rc["synth"] != 1:
                raise SystemExit(f"unexpected recall counts: {rc!r}")
            if rc["art_pages"] < 2 or rc["prefix"] + rc["collected"] != recall_report:
                raise SystemExit("recall + read_artifact did not reconstruct full report verbatim")
            await rc_sess.when_idle()
            after = rc_sess.safe_points()
            after_point = after["items"][-1]["pointId"]
            if manual:
                again = await rc_sess.compact({"operationId": "again", "expectedHead": after["branch"]})
                assert again["status"] == "noop", again
                assert rc["summaries"] == 1
            rc["revoke"] = True
            try:
                rc_sess.messages()
            except ServiceError as err:
                if err.code != "forbidden":
                    raise SystemExit(f"expected forbidden on recall messages, got {err.code}") from None
            else:
                raise SystemExit("recall messages() succeeded after uncited revocation")
            denied_rc = await (await rc_sess.submit(request_id="rc3", content="after-revoke")).wait()
            if denied_rc != {"status": "failed", "code": "forbidden"}:
                raise SystemExit(f"expected failed/forbidden after uncited revocation, got {denied_rc!r}")
            if rc["revoked_calls"] != 0:
                raise SystemExit(f"expected 0 model calls after uncited revocation, got {rc['revoked_calls']}")
            if manual:
                rc["revoke"] = False
                await rc_sess.when_idle()
                result = await (await rc_sess.submit(request_id="roll", content="roll " + "x" * 105000)).wait()
                assert result == {"status": "completed", "output": "stale confirmed"}, result
                assert rc["summaries"] == 2
                for op, point, text in (("inherited", after_point, "after adoption"),
                                        ("earlier", before_point, "before adoption")):
                    await rc_sess.when_idle()
                    rc_sess.rewind(operation_id=op, point_id=point, expected_head=rc_sess.safe_points()["branch"])
                    result = await (await rc_sess.submit(request_id=op, content=text)).wait()
                    assert result == {"status": "completed", "output": "branch confirmed"}, result
                assert rc["report_exec"] == 1
        try:
            await check_recall_chain(False)
            await rc_server.close()
            # Hold the entire read-back exchange in the recent tail until the next long input.
            rc_options["providers"] = [{**rc_provider, "models": [{"id": "text", "contextTokens": 128000, "maxOutputTokens": 200}]}]
            rc_server = create_agent_server(**rc_options)
            await check_recall_chain(True)
        finally:
            await rc_server.close()

        # Real deferred tool discovery main chain from public `solaris_agent` entry only:
        # deferred_tools hides schema -> search_tools hits + same-batch guess refused (tool-not-allowed) ->
        # next answer freezes real schema -> original-name call executes once -> cold reopen idempotent replay.
        df = {"execs": 0, "stage": 0, "replay_calls": 0}
        df_schema = {
            "type": "object",
            "properties": {"id": {"type": "string"}},
            "required": ["id"],
        }

        def df_orders(_ctx):
            df["execs"] += 1
            return {"status": "shipped"}

        df_clock = define_tool(
            name="clock", description="Read the clock.",
            parameters={"type": "object", "properties": {}},
            execute=lambda _ctx: "12:00")
        df_orders_tool = define_tool(
            name="orders_lookup", description="Look up order status by id.",
            parameters=dict(df_schema), sources=["orders-catalog"],
            execute=df_orders)
        df_channel = define_interactive_channel(
            name="deferred-chat", version="1", model="prov/text",
            instructions="Deferred wheel consumer.",
            tools=["clock", "orders_lookup"],
            deferred_tools=["orders_lookup"])

        class DeferredProtocol:
            def stream(self, request):
                return self._run(request)

            async def _run(self, request):
                df["stage"] += 1
                tools = request["payload"].get("tools") or []
                names = [t.get("name") for t in tools]
                if df["stage"] == 1:
                    if "clock" not in names or "search_tools" not in names:
                        raise SystemExit(f"first deferred answer missing direct/search tools: {names!r}")
                    if "orders_lookup" in names:
                        raise SystemExit(f"first deferred answer leaked hidden tool: {names!r}")
                    yield {
                        "type": "result", "text": "", "stop": "tools",
                        "toolCalls": [
                            {"id": "ds1", "name": "search_tools", "arguments": '{"query":"orders"}'},
                            {"id": "dg1", "name": "orders_lookup", "arguments": '{"id":"guess"}'},
                        ],
                    }
                    return
                if df["stage"] == 2:
                    spec = next((t for t in tools if t.get("name") == "orders_lookup"), None)
                    if spec is None or spec.get("parameters") != df_schema:
                        raise SystemExit(f"second answer missing admitted real schema: {spec!r}")
                    yield {
                        "type": "result", "text": "", "stop": "tools",
                        "toolCalls": [{"id": "du1", "name": "orders_lookup", "arguments": '{"id":"ord-1"}'}],
                    }
                    return
                yield {"type": "result", "text": "deferred-wheel-done", "stop": "stop"}

        class DeferredReplayProtocol:
            def stream(self, _request):
                df["replay_calls"] += 1
                return self._run()

            async def _run(self):
                yield {"type": "result", "text": "must-not-run", "stop": "stop"}

        df_session_id = str(uuid4())
        df_server = create_agent_server(
            data_dir=data_dir, channels=[df_channel], providers=[PROVIDER],
            registered_tools=[df_clock, df_orders_tool],
            authorize=lambda _access: True,
            resolve_credential=lambda _p, _r: "secret",
            protocol=DeferredProtocol(),
        )
        try:
            df_sess = df_server.create_session(
                channel="deferred-chat", session_id=df_session_id, principal=PRINCIPAL)
            df_done = await (await df_sess.submit(request_id="d1", content="find order")).wait()
            if df_done != {"status": "completed", "output": "deferred-wheel-done"}:
                raise SystemExit(f"unexpected deferred main chain result: {df_done!r}")
            if df["execs"] != 1:
                raise SystemExit(f"expected 1 deferred target execution, got {df['execs']}")
            main_cid = next(
                c["conversationId"]
                for c in df_sess.activity()["conversations"]
                if c.get("parentConversationId") is None)
            facts = df_sess.tool_facts(request_id="d1", conversation_id=main_cid)["items"]
            guess = next((i for i in facts if i["name"] == "orders_lookup" and i["status"] == "not-executed"), None)
            if guess is None or guess.get("code") != "tool-not-allowed":
                raise SystemExit(f"expected tool-not-allowed on guessed deferred tool, got {guess!r}")
        finally:
            await df_server.close()

        df_replay_server = create_agent_server(
            data_dir=data_dir, channels=[df_channel], providers=[PROVIDER],
            registered_tools=[df_clock, df_orders_tool],
            authorize=lambda _access: True,
            resolve_credential=lambda _p, _r: "secret",
            protocol=DeferredReplayProtocol(),
        )
        try:
            df_cold = df_replay_server.open_session(
                channel="deferred-chat", session_id=df_session_id, principal=PRINCIPAL)
            df_replay = await (await df_cold.submit(request_id="d1", content="find order")).wait()
            if df_replay != {"status": "completed", "output": "deferred-wheel-done"}:
                raise SystemExit(f"unexpected deferred cold replay result: {df_replay!r}")
            if df["replay_calls"] != 0 or df["execs"] != 1:
                raise SystemExit(f"deferred cold replay must dispatch zero calls: {df!r}")
        finally:
            await df_replay_server.close()

        # Real discover-and-load-skills main chain from public `solaris_agent` entry only:
        # host-declared discoverableSkills (incl. plain no-frontmatter SKILL.md) -> large catalog
        # search_skills + same-batch guess rejected (tool-not-allowed) -> next-answer load_skill
        # delivers exact snapshot body once -> revoke skill:<id> blocks messages/tool_facts/
        # read_tool_value (forbidden) and next turn (zero model calls) -> delete disk dir + cold
        # reopen idempotent replay zero calls & zero rescan.
        import shutil
        skill_root = Path(data_dir).parent / "pkg-skills"
        skill_plain_body = "PKG_PLAIN_NO_FRONTMATTER_9e1a\\nNo YAML header."
        for rel, body in [("plain/guide", skill_plain_body),
                          *[(f"s{i}", f"BODY_s{i}") for i in range(1, 6)]]:
            target = skill_root.joinpath(*rel.split("/"))
            target.mkdir(parents=True, exist_ok=True)
            (target / "SKILL.md").write_text(body, encoding="utf-8")
        sk = {"stage": 0, "revoked": False, "revoked_calls": 0, "replay_calls": 0}
        sk_channel = define_interactive_channel(
            name="skill-chat", version="1", model="prov/text",
            instructions="Skill wheel consumer.",
            sampling={"maxOutputTokens": 32},
            configuration={"discoverableSkills": {
                "directory": str(skill_root),
                "entries": [
                    {"id": "plain/guide", "description": "宿主写的说明", "whenToUse": "宿主写的时机"},
                    *[{"id": f"s{i}", "description": "宿主写的说明", "whenToUse": "宿主写的时机"}
                      for i in range(1, 6)],
                ],
                "catalogBudgetTokens": 250,
            }})

        class SkillProtocol:
            def stream(self, request):
                return self._run(request)

            async def _run(self, request):
                if sk["revoked"]:
                    sk["revoked_calls"] += 1
                    yield {"type": "result", "text": "must-not-dispatch", "stop": "stop"}
                    return
                sk["stage"] += 1
                names = [t.get("name") for t in (request["payload"].get("tools") or [])]
                body_text = json.dumps(request["payload"].get("messages") or [], ensure_ascii=False)
                if sk["stage"] == 1:
                    if "search_skills" not in names or "load_skill" in names:
                        raise SystemExit(f"unexpected first skill tools: {names!r}")
                    if "PKG_PLAIN_NO_FRONTMATTER_9e1a" in body_text:
                        raise SystemExit("catalog leaked skill body")
                    yield {
                        "type": "result", "text": "", "stop": "tools",
                        "toolCalls": [
                            {"id": "sks1", "name": "search_skills", "arguments": '{"query":"plain"}'},
                            {"id": "skg1", "name": "load_skill", "arguments": '{"id":"plain/guide"}'},
                        ],
                    }
                    return
                if sk["stage"] == 2:
                    if "search_skills" not in names or "load_skill" not in names:
                        raise SystemExit(f"second skill answer missing load_skill: {names!r}")
                    yield {
                        "type": "result", "text": "", "stop": "tools",
                        "toolCalls": [{"id": "skl1", "name": "load_skill", "arguments": '{"id":"plain/guide"}'}],
                    }
                    return
                if body_text.count("PKG_PLAIN_NO_FRONTMATTER_9e1a") != 1:
                    raise SystemExit("loaded skill body must appear once in receipt")
                yield {"type": "result", "text": "skill-wheel-done", "stop": "stop"}

        class SkillReplayProtocol:
            def stream(self, _request):
                sk["replay_calls"] += 1
                return self._run()

            async def _run(self):
                yield {"type": "result", "text": "must-not-run", "stop": "stop"}

        sk_session_id = str(uuid4())
        sk_server = create_agent_server(
            data_dir=data_dir, channels=[sk_channel], providers=[PROVIDER],
            authorize=lambda a: False if (
                sk["revoked"] and a.get("action") == "read"
                and "skill:plain/guide" in (a.get("sources") or ())) else True,
            resolve_credential=lambda _p, _r: "secret",
            protocol=SkillProtocol(),
        )
        try:
            sk_sess = sk_server.create_session(
                channel="skill-chat", session_id=sk_session_id, principal=PRINCIPAL)
            sk_done = await (await sk_sess.submit(request_id="sk1", content="find plain guide")).wait()
            if sk_done != {"status": "completed", "output": "skill-wheel-done"}:
                raise SystemExit(f"unexpected skill main chain result: {sk_done!r}")
            sk_cid = next(
                c["conversationId"]
                for c in sk_sess.activity()["conversations"]
                if c.get("parentConversationId") is None)
            sk_facts = sk_sess.tool_facts(request_id="sk1", conversation_id=sk_cid)["items"]
            sk_guess = next((i for i in sk_facts if i["name"] == "load_skill" and i["status"] == "not-executed"), None)
            sk_load = next((i for i in sk_facts if i["name"] == "load_skill" and i["status"] == "completed"), None)
            if sk_guess is None or sk_guess.get("code") != "tool-not-allowed":
                raise SystemExit(f"expected tool-not-allowed on guessed skill load, got {sk_guess!r}")
            if sk_load is None:
                raise SystemExit("missing completed load_skill fact")
            loaded_val = json.loads(sk_sess.read_tool_value(
                request_id="sk1", conversation_id=sk_cid,
                call_ref=sk_load["callRef"], field="evidence")["text"])
            if loaded_val != {"id": "plain/guide", "body": skill_plain_body}:
                raise SystemExit(f"unexpected loaded skill value: {loaded_val!r}")
            sk["revoked"] = True
            for label, fn in (
                ("messages", lambda: sk_sess.messages()),
                ("tool_facts", lambda: sk_sess.tool_facts(request_id="sk1", conversation_id=sk_cid)),
                ("read_tool_value", lambda: sk_sess.read_tool_value(
                    request_id="sk1", conversation_id=sk_cid,
                    call_ref=sk_load["callRef"], field="evidence")),
            ):
                try:
                    fn()
                except ServiceError as err:
                    if err.code != "forbidden":
                        raise SystemExit(f"expected forbidden on skill {label}, got {err.code}") from None
                else:
                    raise SystemExit(f"skill {label} succeeded after revocation")
            sk_denied = await (await sk_sess.submit(request_id="sk2", content="after-revoke")).wait()
            if sk_denied.get("status") != "failed" or sk["revoked_calls"] != 0:
                raise SystemExit(f"revoked skill turn leaked: {sk_denied!r} calls={sk['revoked_calls']}")
        finally:
            await sk_server.close()

        shutil.rmtree(skill_root)
        sk_replay_server = create_agent_server(
            data_dir=data_dir, channels=[sk_channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _p, _r: "secret",
            protocol=SkillReplayProtocol(),
        )
        try:
            sk_cold = sk_replay_server.open_session(
                channel="skill-chat", session_id=sk_session_id, principal=PRINCIPAL)
            sk_replay = await (await sk_cold.submit(request_id="sk1", content="find plain guide")).wait()
            if sk_replay != {"status": "completed", "output": "skill-wheel-done"}:
                raise SystemExit(f"unexpected skill cold replay result: {sk_replay!r}")
            if sk["replay_calls"] != 0:
                raise SystemExit(f"skill cold replay must dispatch zero calls: {sk!r}")
        finally:
            await sk_replay_server.close()

        return (first_protocol.calls, replay_protocol.calls, state["pages"],
                before_exec, state["revoked_calls"],
                rc["synth"], rc["art_pages"], rc["report_exec"], rc["revoked_calls"],
                df["execs"], df["replay_calls"],
                sk["revoked_calls"], sk["replay_calls"])


def main():
    (first_calls, replay_calls, pages, executions, revoked_calls,
     recall_attempts, recall_pages, recall_exec, recall_revoked,
     deferred_exec, deferred_replay,
     skill_revoked, skill_replay) = asyncio.run(consume())
    print(
        f"consumer: mode={MODE} package={PACKAGE_FILE} mcp={MCP_STATE} "
        f"model_calls={first_calls} replay_model_calls={replay_calls} "
        f"artifact_pages={pages} artifact_executions={executions} "
        f"artifact_revoked_calls={revoked_calls} "
        f"recall_attempts={recall_attempts} recall_pages={recall_pages} "
        f"recall_executions={recall_exec} recall_revoked_calls={recall_revoked} "
        f"deferred_executions={deferred_exec} deferred_replay_calls={deferred_replay} "
        f"skill_revoked_calls={skill_revoked} skill_replay_calls={skill_replay}")


main()
'''


class PackageCheckError(Exception):
    """One failed assertion about the built wheel or its consumption."""


def _tail(text):
    text = text.strip()
    if not text:
        return "<empty>"
    if len(text) <= OUTPUT_TAIL:
        return text
    return "..." + text[-OUTPUT_TAIL:]


def _run(command, *, cwd=None, env=None, timeout):
    """Run one command; any non-zero exit fails the check with its output."""
    try:
        completed = subprocess.run(
            command, cwd=cwd, env=env, text=True, capture_output=True,
            timeout=timeout, check=False)
    except FileNotFoundError as error:
        raise PackageCheckError(
            f"cannot run {command[0]!r}: {error}") from None
    except subprocess.TimeoutExpired:
        raise PackageCheckError(
            f"command timed out after {timeout}s: "
            f"{shlex.join(command)}") from None
    if completed.returncode != 0:
        raise PackageCheckError(
            f"command failed with exit {completed.returncode}: "
            f"{shlex.join(command)}\n"
            f"stdout:\n{_tail(completed.stdout)}\n"
            f"stderr:\n{_tail(completed.stderr)}")
    return completed


def _copy_build_inputs(temp_root):
    """Copy only the files the distribution is built from.

    Building a copy keeps egg-info, build output and the source tree itself
    untouched, and proves the shipped input set does not need a checkout.
    Tests, examples and caches never enter that copy.
    """
    source = temp_root / "source"
    source.mkdir()
    for name in ("pyproject.toml", "README.md", "LICENSE"):
        origin = PROJECT_ROOT / name
        if not origin.is_file():
            raise PackageCheckError(f"missing build input: {origin}")
        shutil.copy2(origin, source / name)
    source_root = PROJECT_ROOT / "src"
    if not source_root.is_dir():
        raise PackageCheckError(f"missing build input: {source_root}")
    shutil.copytree(
        source_root, source / "src",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.egg-info"))
    return source


def _build_wheel(temp_root):
    if importlib.util.find_spec("build") is None:
        raise PackageCheckError(
            "the build frontend is missing from this interpreter; install "
            "it with `python -m pip install build`")
    source = _copy_build_inputs(temp_root)
    dist = temp_root / "dist"
    _run([sys.executable, "-m", "build", "--wheel",
          "--outdir", str(dist), str(source)], timeout=BUILD_TIMEOUT)
    wheels = sorted(dist.glob("*.whl"))
    if len(wheels) != 1:
        raise PackageCheckError(
            f"expected exactly one wheel in {dist}, found {len(wheels)}")
    wheel = wheels[0]
    expected = f"solaris_agent-{EXPECTED_VERSION}-"
    if not wheel.name.startswith(expected):
        raise PackageCheckError(
            f"unexpected wheel name {wheel.name!r}; expected {expected}*")
    return wheel


def _forbidden_entry(name):
    parts = name.split("/")
    if any(part in {"tests", "examples", "__pycache__"} for part in parts):
        return True
    return any(part == ".env" or part.startswith(".env.") for part in parts)


def _inspect_wheel(wheel):
    """Assert the wheel's content and METADATA, returning release facts."""
    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
        if "solaris_agent/__init__.py" not in names:
            raise PackageCheckError(
                "wheel does not contain solaris_agent/__init__.py")
        metadata_names = [
            name for name in names
            if name.endswith(".dist-info/METADATA")]
        if len(metadata_names) != 1:
            raise PackageCheckError(
                "expected exactly one .dist-info/METADATA, found "
                f"{len(metadata_names)}")
        raw_metadata = archive.read(metadata_names[0]).decode("utf-8")
        license_names = [
            name for name in names
            if name.endswith(".dist-info/licenses/LICENSE")]
        if len(license_names) != 1:
            raise PackageCheckError(
                "expected exactly one packaged LICENSE, found "
                f"{len(license_names)}")
        packaged_license = archive.read(license_names[0])

    forbidden = [name for name in names if _forbidden_entry(name)]
    if forbidden:
        raise PackageCheckError(
            "wheel contains non-distribution entries: "
            + ", ".join(sorted(forbidden)))
    prompt_assets = [
        name for name in names
        if name.startswith("solaris_agent/core/prompts/")
        and name.endswith(".md") and not name.endswith("/README.md")]
    if not prompt_assets:
        raise PackageCheckError("wheel lost its packaged prompt assets")

    metadata = email.message_from_string(raw_metadata)
    if metadata.get("Name") != "solaris-agent":
        raise PackageCheckError(
            f"unexpected Metadata Name: {metadata.get('Name')!r}")
    if metadata.get("Version") != EXPECTED_VERSION:
        raise PackageCheckError(
            f"unexpected Metadata Version: {metadata.get('Version')!r}")
    if metadata.get("Summary") != "Native cloud agent SDK for Python":
        raise PackageCheckError(
            f"unexpected Metadata Summary: {metadata.get('Summary')!r}")
    project_urls = metadata.get_all("Project-URL") or []
    repository = "Repository, https://github.com/LordCasser/solaris-agent"
    if repository not in project_urls:
        raise PackageCheckError(
            f"Metadata lacks the Repository project URL: {project_urls!r}")

    classifiers = set(metadata.get_all("Classifier") or [])
    for wanted in ("License :: Other/Proprietary License",
                   "Programming Language :: Python :: 3.12"):
        if wanted not in classifiers:
            raise PackageCheckError(
                f"Metadata lacks classifier: {wanted}")

    license_header = metadata.get("License") or ""
    license_files = metadata.get_all("License-File") or []
    if "Proprietary" not in license_header:
        raise PackageCheckError(
            "Metadata License header does not carry the proprietary notice")
    if "LICENSE" not in license_files:
        raise PackageCheckError(
            "Metadata does not declare License-File: LICENSE")
    project_license = (PROJECT_ROOT / "LICENSE").read_bytes()
    if packaged_license != project_license:
        raise PackageCheckError(
            "packaged LICENSE differs from the project LICENSE")

    content_type = metadata.get("Description-Content-Type") or ""
    if not content_type.startswith("text/markdown"):
        raise PackageCheckError(
            "Metadata lacks a markdown Description-Content-Type: "
            f"{content_type!r}")
    readme = (PROJECT_ROOT / "README.md").read_text(encoding="utf-8")
    body = metadata.get_payload()
    if body.strip().replace("\r\n", "\n") != readme.strip().replace(
            "\r\n", "\n"):
        raise PackageCheckError(
            "Metadata long description is not the project README")

    requires = metadata.get_all("Requires-Dist") or []
    unconditional = [
        item for item in requires if EXTRA_MARKER.search(item) is None]
    if unconditional:
        raise PackageCheckError(
            "wheel declares runtime dependencies: "
            + ", ".join(unconditional))
    extras = set(metadata.get_all("Provides-Extra") or [])
    for extra in ("dev", "mcp", "aiohttp"):
        if extra not in extras:
            raise PackageCheckError(f"wheel lost the {extra!r} extra")
    mcp_requirement = next(
        (item for item in requires
         if (marker := EXTRA_MARKER.search(item)) is not None
         and marker.group(1) == "mcp" and item.startswith("mcp")),
        None)
    if (mcp_requirement is None or ">=2.3.0" not in mcp_requirement
            or "<2.4" not in mcp_requirement):
        raise PackageCheckError(
            "wheel lost the pinned mcp optional dependency")

    return {
        "version": metadata.get("Version"),
        "entries": len(names),
        "size": wheel.stat().st_size,
        "description_type": content_type.split(";")[0].strip(),
        "license_file": next(
            name for name in license_files if name == "LICENSE"),
    }


def _create_venv(temp_root):
    venv_dir = temp_root / "venv"
    _run([sys.executable, "-m", "venv", str(venv_dir)],
         timeout=INSTALL_TIMEOUT)
    executable = venv_dir / (
        "Scripts/python.exe" if os.name == "nt" else "bin/python")
    if not executable.is_file():
        raise PackageCheckError(
            f"venv interpreter was not created: {executable}")
    return executable


def _install_wheel(wheel, venv_python, with_mcp):
    target = str(wheel) + ("[mcp]" if with_mcp else "")
    command = [
        str(venv_python), "-m", "pip", "install",
        "--disable-pip-version-check", "--no-input",
    ]
    if not with_mcp:
        command.append("--no-deps")
    command.append(target)
    _run(command, timeout=INSTALL_TIMEOUT)


def _run_consumer(venv_python, temp_root, with_mcp):
    environment = os.environ.copy()
    environment.pop("PYTHONPATH", None)
    environment["PYTHONNOUSERSITE"] = "1"
    completed = _run(
        [str(venv_python), "-c", CONSUMER, "mcp" if with_mcp else "default"],
        cwd=temp_root, env=environment, timeout=CONSUMER_TIMEOUT)
    milestone = temp_root / "test_interrupt_milestone.py"
    shutil.copyfile(PROJECT_ROOT / "tests" / milestone.name, milestone)
    _run([str(venv_python), "-I", str(milestone)], cwd=temp_root,
         env=environment, timeout=CONSUMER_TIMEOUT)
    match = re.search(
        r"model_calls=(\d+) replay_model_calls=(\d+) "
        r"artifact_pages=(\d+) artifact_executions=(\d+) "
        r"artifact_revoked_calls=(\d+) "
        r"recall_attempts=(\d+) recall_pages=(\d+) "
        r"recall_executions=(\d+) recall_revoked_calls=(\d+) "
        r"deferred_executions=(\d+) deferred_replay_calls=(\d+) "
        r"skill_revoked_calls=(\d+) skill_replay_calls=(\d+)",
        completed.stdout)
    if match is None:
        raise PackageCheckError(
            "consumer did not report its model/artifact/recall/deferred/skill counts:\n"
            f"{_tail(completed.stdout)}")
    pages = int(match.group(3))
    executions = int(match.group(4))
    revoked_calls = int(match.group(5))
    recall_attempts = int(match.group(6))
    recall_pages = int(match.group(7))
    recall_exec = int(match.group(8))
    recall_revoked = int(match.group(9))
    deferred_exec = int(match.group(10))
    deferred_replay = int(match.group(11))
    skill_revoked = int(match.group(12))
    skill_replay = int(match.group(13))
    if pages < 2 or executions != 1 or revoked_calls != 0:
        raise PackageCheckError(
            f"unexpected artifact continuation metrics: pages={pages} "
            f"executions={executions} revoked_calls={revoked_calls}")
    if (recall_attempts != 1 or recall_pages < 2
            or recall_exec != 1 or recall_revoked != 0):
        raise PackageCheckError(
            f"unexpected recall metrics: attempts={recall_attempts} "
            f"pages={recall_pages} executions={recall_exec} "
            f"revoked_calls={recall_revoked}")
    if deferred_exec != 1 or deferred_replay != 0:
        raise PackageCheckError(
            f"unexpected deferred discovery metrics: executions={deferred_exec} "
            f"replay_calls={deferred_replay}")
    if skill_revoked != 0 or skill_replay != 0:
        raise PackageCheckError(
            f"unexpected skill discovery metrics: revoked_calls={skill_revoked} "
            f"replay_calls={skill_replay}")
    return (int(match.group(1)), int(match.group(2)), pages,
            recall_attempts, recall_pages, deferred_exec, deferred_replay)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Check the built solaris-agent wheel on its own.")
    parser.add_argument(
        "--mcp", action="store_true",
        help="install the wheel with the mcp extra and check its declaration")
    arguments = parser.parse_args(argv)

    try:
        with tempfile.TemporaryDirectory(
                prefix="solaris-package-check-") as temporary:
            temp_root = Path(temporary)
            wheel = _build_wheel(temp_root)
            facts = _inspect_wheel(wheel)
            venv_python = _create_venv(temp_root)
            _install_wheel(wheel, venv_python, arguments.mcp)
            (first_calls, replay_calls, artifact_pages,
             recall_attempts, recall_pages,
             deferred_exec, deferred_replay) = _run_consumer(
                venv_python, temp_root, arguments.mcp)
    except PackageCheckError as error:
        print(f"package-check: FAILED: {error}", file=sys.stderr)
        return 1

    print(
        f"package-check: OK {wheel.name} version={facts['version']} "
        f"mode={'mcp' if arguments.mcp else 'default'} "
        f"entries={facts['entries']} size={facts['size']}B "
        f"readme={facts['description_type']} "
        f"license={facts['license_file']} "
        f"consumer_calls={first_calls} replay_calls={replay_calls} "
        f"artifact_pages={artifact_pages} handoff=passed interrupt=live-child-and-recovery manual_compaction=adopted-noop-rolled "
        f"recall_attempts={recall_attempts} recall_pages={recall_pages} "
        f"deferred_execs={deferred_exec} deferred_replays={deferred_replay}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
