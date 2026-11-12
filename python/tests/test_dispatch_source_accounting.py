"""A refused material check never registers an attempt that counts as spend.

Every real send point (an answer round, a compaction summary, a delegated
``ask``, a workflow direct request and a generation sample) checks the frozen
request's whole ``sources`` set after its last host callback and before it
registers the pending attempt. A dispatch the host refuses is therefore ``failed``/
``forbidden`` and an unconfirmable one is ``blocked``/
``authorization-unavailable`` with zero provider calls *and* no
``attempt:`` record: the metrics of a send that never happened cannot count
as spend, matching the frozen-History window the material recheck already
defines (``test_dispatch_material_window``). An allowed dispatch keeps the
previous behaviour — one numbered attempt per send, its observed ``usage``
intact.

Most sources here are a selected ``skill:<id>``; the ask case uses the
material a consumed internal message relayed, which is the send's own closure.
Either way the check sees the request's ``sources`` rather than the history
basis the round already rechecks. The host gate only decides plain material
reads (a source set, no tool); everything else is allowed.
"""

import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (create_agent_server, define_generation_channel,
                           define_interactive_channel, define_tool,
                           define_workflow_channel)
from solaris_agent.core.conversation.delegation import message

from .fakes import PRINCIPAL, PROVIDER
from .test_compaction_trigger import (PROVIDER as COMPACT_PROVIDER, QUESTION,
                                      REPLY, SUMMARY, ScriptedProtocol)
from .test_delegation import (CHILD_MARKER, Lane, RouterProtocol, create_call,
                              message_call, observe_child, text_result,
                              tool_result)
from .test_send_material_sources import send_to_parent

SKILL_BODY = "SKILLBODY_DISPATCH_SOURCE_ACCOUNTING_7f3a"
PARENT_MARKER = "Chat briefly."
END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
ECHO_SCHEMA = {"type": "object", "properties": {"word": {"type": "string"}},
               "required": ["word"]}
DELEGATION = {"maxGeneration": 2, "maxChildren": 4,
              "targets": {"probe": {"model": "prov/text",
                                    "instructions": CHILD_MARKER,
                                    "end": END_SCHEMA}}}
USAGE = {"input": 11, "output": 7}


def write_skill(root, name, body):
    """One skill directory holding its ``SKILL.md`` body."""
    directory = root.joinpath(*name.split("/"))
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "SKILL.md").write_text(body, encoding="utf-8")


class SourceGate:
    """The host's current authority: record accesses, refuse plain reads.

    Only a plain material read (an explicit source set, no tool) is decided
    here; every other access is allowed. `allow` is how many such reads stay
    allowed; from the next one on the gate answers `verdict` (``False`` is an
    explicit refusal, ``None`` reports the decision unavailable) unless
    `once` limits that to exactly one check.
    """

    def __init__(self, allow=1 << 20, verdict=False, once=False):
        self.allow = allow
        self.verdict = verdict
        self.once = once
        self.checks = 0
        self.seen = []

    def __call__(self, access):
        self.seen.append(access)
        if access.get("action") != "read" or "tool" in access:
            return True
        if not access.get("sources"):
            return True
        self.checks += 1
        if self.checks <= self.allow:
            return True
        if self.once and self.checks > self.allow + 1:
            return True
        return self.verdict

    def deny_once(self):
        """Refuse exactly the next plain material read, then allow again."""
        self.allow = self.checks
        self.once = True

    def source_reads(self):
        """The plain material reads: one source set, no tool."""
        return [access for access in self.seen
                if access.get("action") == "read"
                and access.get("sources") and "tool" not in access]


class UsageProtocol:
    """Protocol double reporting one usage snapshot, then a scripted result."""

    def __init__(self, results):
        self.calls = 0
        self.requests = []
        self._results = list(results)

    def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        yield {"type": "usage", "usage": dict(USAGE)}
        yield dict(self._results.pop(0))


class DispatchSourceAccountingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-source-spend-")
        self.servers = []
        self.executed = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await server.close()
        self.temp.cleanup()

    def skills(self) -> Path:
        """One directory with the single ``doc`` skill the inputs select."""
        root = Path(self.temp.name) / "skills"
        write_skill(root, "doc", SKILL_BODY)
        return root

    def echo(self):
        """One tool with a source, recording every execution."""
        def run(context):
            self.executed.append(context)
            return {"echo": context["arguments"]["word"]}
        return define_tool(name="echo", description="Echo one word.",
                           parameters=ECHO_SCHEMA, execute=run,
                           sources=["notes"], replay="safe")

    @staticmethod
    def query():
        """One read tool whose material comes from a single source."""
        return define_tool(name="query", description="Look one record up",
                           parameters={"type": "object"},
                           execute=lambda _context: {"found": "the record"},
                           sources=["doc:a"])

    @staticmethod
    def credential(_principal, _reference):
        return "secret"

    def server(self, channel, protocol, gate, *, providers=None,
               registered=None, credential=None):
        server = create_agent_server(
            data_dir=Path(self.temp.name) / str(uuid4()), channels=[channel],
            providers=list(providers or [PROVIDER]), authorize=gate,
            resolve_credential=credential or self.credential,
            protocol=protocol, registered_tools=registered)
        self.servers.append(server)
        return server

    @staticmethod
    def open(server, channel, session_id=None):
        return server.create_session(channel=channel.name,
                                     session_id=session_id or str(uuid4()),
                                     principal=PRINCIPAL)

    @staticmethod
    def select_skill(session):
        """Select the one declared skill for this session's next inputs."""
        branch = session.configuration().get("branchId")
        session.configure({"knowledge": ["doc"]},
                          branch_id=branch if isinstance(branch, str) else None)

    @staticmethod
    def attempts(session):
        return {key: value for key, value in session._journal.records.items()
                if key.startswith("attempt:")}

    @staticmethod
    def requests(session):
        return {key: value for key, value in session._journal.records.items()
                if key.startswith("request:")}

    @staticmethod
    def call_error(session, name):
        """The persisted error of one coordination call, if it has one."""
        for key, value in session._journal.records.items():
            if (key.startswith("call:") and value.get("name") == name
                    and value.get("error")):
                return value["error"]
        return None

    async def submit(self, session, request_id, content="q"):
        return await (await session.submit(request_id=request_id,
                                           content=content)).wait()

    def interactive(self, *, tools=("echo",), delegation=None):
        options = {"delegation": delegation} if delegation is not None else {}
        return define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, tools=list(tools) if tools else None,
            configuration={"knowledge": {"directory": str(self.skills())}},
            **options)

    async def test_an_answer_refusal_registers_no_attempt(self):
        """The second round's source was consumed, then revoked before send."""
        gate = SourceGate(allow=2)
        protocol = ScriptedProtocol([tool_result(("echo", '{"word": "hi"}')),
                                     text_result("never")])
        channel = self.interactive()
        session = self.open(self.server(channel, protocol, gate,
                                        registered=[self.echo()]), channel)
        self.select_skill(session)
        view = await self.submit(session, "r1")
        # 撤权沿既有失败路径落地,provider 第二轮零调用
        self.assertEqual(view, {"status": "failed", "code": "forbidden"})
        self.assertEqual(len(protocol.requests), 1)
        self.assertEqual(len(self.executed), 1)
        # 冻结的第二轮请求保留来源,拒绝不改写它
        answers = [value for value in self.requests(session).values()
                   if value.get("purpose") == "answer"]
        self.assertEqual([request.get("sources") for request in answers],
                         [["skill:doc"], ["skill:doc"]])
        # 接纳、第一轮派发、第二轮派发(拒绝)各询问一次来源
        self.assertEqual([access["sources"] for access in gate.source_reads()],
                         [["skill:doc"]] * 3)
        # 被拒派发没有 pending attempt:只有第一轮那一次
        attempts = self.attempts(session)
        self.assertEqual(len(attempts), 1)
        [attempt] = attempts.values()
        self.assertEqual((attempt["number"], attempt["status"]),
                         (1, "succeeded"))

    async def test_an_unconfirmed_answer_blocks_without_an_attempt(self):
        """An unavailable acquisition keeps the blocked mapping and no spend."""
        gate = SourceGate(allow=2, verdict=None)
        protocol = ScriptedProtocol([tool_result(("echo", '{"word": "hi"}')),
                                     text_result("never")])
        channel = self.interactive()
        session = self.open(self.server(channel, protocol, gate,
                                        registered=[self.echo()]), channel)
        self.select_skill(session)
        view = await self.submit(session, "r1")
        self.assertEqual(view, {"status": "blocked",
                                "code": "authorization-unavailable"})
        self.assertEqual(len(protocol.requests), 1)
        attempts = self.attempts(session)
        self.assertEqual([value["status"] for value in attempts.values()],
                         ["succeeded"])
        self.assertFalse(any(value.get("status") == "pending"
                             for value in attempts.values()))

    async def test_an_allowed_dispatch_registers_its_attempt_and_usage(self):
        """Without a revocation each send keeps one numbered, observed attempt."""
        gate = SourceGate()
        protocol = UsageProtocol([tool_result(("echo", '{"word": "hi"}')),
                                  text_result("done")])
        channel = self.interactive()
        session = self.open(self.server(channel, protocol, gate,
                                        registered=[self.echo()]), channel)
        self.select_skill(session)
        self.assertEqual(await self.submit(session, "r1"),
                         {"status": "completed", "output": "done"})
        self.assertEqual(len(protocol.requests), 2)
        self.assertEqual([access["sources"] for access in gate.source_reads()],
                         [["skill:doc"]] * 3)
        attempts = list(self.attempts(session).values())
        # 每次真实发送各有同号 attempt,provider 报的 usage 原样保留
        self.assertEqual([(value["number"], value["status"])
                          for value in attempts],
                         [(1, "succeeded"), (1, "succeeded")])
        self.assertEqual([value.get("usage") for value in attempts],
                         [USAGE, USAGE])

    async def test_a_summary_refusal_registers_no_attempt(self):
        """A revoked source stops the summary send, not its frozen request."""
        gate = SourceGate(allow=1)
        protocol = ScriptedProtocol([REPLY, SUMMARY])
        channel = self.interactive(tools=())
        session = self.open(self.server(channel, protocol, gate,
                                        providers=[COMPACT_PROVIDER]), channel)
        self.assertEqual((await self.submit(session, "first"))["status"],
                         "completed")
        # 第二个输入才选定 skill:它的接纳是第一次来源询问,摘要发送是第二次
        self.select_skill(session)
        view = await self.submit(session, "second", content=QUESTION)
        self.assertEqual(view, {"status": "failed", "code": "forbidden"})
        # 摘要从未发送:只有首轮 REPLY
        self.assertEqual(len(protocol.requests), 1)
        self.assertEqual([access["sources"] for access in gate.source_reads()],
                         [["skill:doc"], ["skill:doc"]])
        [span] = [value for key, value in session._journal.records.items()
                  if key.startswith("compaction:")]
        self.assertNotIn("replacement", span)
        summary = session._journal.records["request:" + span["summary"]]
        # 摘要请求已冻结并保留来源;被拒派发没有登记它的 attempt
        self.assertEqual(summary["sources"], ["skill:doc"])
        attempts = self.attempts(session)
        self.assertFalse(any(key.startswith("attempt:" + span["summary"] + ":")
                             for key in attempts))
        [first] = [key for key, value in self.requests(session).items()
                   if (value.get("owner") or {}).get("submissionId") == "first"]
        self.assertEqual(list(attempts), ["attempt:" + first[8:] + ":1"])

    async def test_ask_refusal_registers_no_attempt(self):
        """A relayed source the sender consumed is checked before the ask."""
        gate = SourceGate()
        parent = Lane([create_call("a"), observe_child(),
                       message_call("ask", "status?"), text_result("done")])
        child = Lane([tool_result(("query", "{}")),
                      send_to_parent("relay me"),
                      tool_result(("end", '{"answer": "ok"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        channel = self.interactive(tools=("query",), delegation=DELEGATION)
        session = self.open(self.server(channel, protocol, gate,
                                        registered=[self.query()]), channel)
        freeze = message.build_request

        def build(*args, **kwargs):
            # ask 请求一冻结就撤权:派发前的来源检查必须拒绝它
            built = freeze(*args, **kwargs)
            gate.deny_once()
            return built

        with mock.patch.object(message, "build_request", side_effect=build):
            result = await self.submit(session, "r1", content="go")
        self.assertEqual(result, {"status": "completed", "output": "done"})
        # 转述消息已被发送方消费,ask 才在派发前被拒:provider 没有 ask 调用
        [entry] = [value for key, value in session._journal.records.items()
                   if key.startswith("inbox:")]
        self.assertEqual((entry["sources"], entry["delivery"]),
                         (["doc:a"], "consumed"))
        refused = self.call_error(session, "conversation_message")
        self.assertEqual(refused["code"], "forbidden")
        self.assertFalse(any(
            item.get("content") == message.ASK_INSTRUCTION
            for request in protocol.requests
            for item in request["payload"]["messages"]))
        self.assertEqual(protocol.calls, 7)
        [ref, request] = next((key, value)
                              for key, value in self.requests(session).items()
                              if value.get("purpose") == "ask")
        self.assertEqual(request["sources"], ["doc:a"])
        self.assertEqual([key for key in self.attempts(session)
                          if key.startswith("attempt:" + ref[8:] + ":")], [])
        # 其余派发照旧登记,没有被同一撤销波及
        self.assertEqual(len(self.attempts(session)), 7)

    async def test_an_unconfirmed_generation_blocks_and_resumes(self):
        """No attempt at the refusal; recovery sends the same request once."""
        gate = SourceGate(allow=1, verdict=None)
        protocol = UsageProtocol([text_result("answer")])
        channel = define_generation_channel(
            name="gen", version="1", model="prov/text",
            instructions="Answer briefly.",
            read_output=lambda text, _content: {"text": text.upper()},
            configuration={"knowledge": {"directory": str(self.skills())}})
        session = self.open(self.server(channel, protocol, gate), channel)
        self.select_skill(session)
        submission = await session.submit(request_id="r1", content="hello")
        self.assertEqual(await submission.wait(),
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(self.attempts(session), {})
        [frozen] = list(self.requests(session))
        # 获准后重发同一冻结请求;被拒那次没有占号,仍从第 1 次开始
        gate.allow = 1 << 20
        self.assertTrue(session.recover())
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"text": "ANSWER"}})
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(list(self.requests(session)), [frozen])
        [attempt] = self.attempts(session).values()
        self.assertEqual((attempt["number"], attempt["status"],
                          attempt.get("usage")), (1, "succeeded", USAGE))

    async def test_a_direct_request_refusal_registers_no_attempt(self):
        """A workflow direct request checks its own source set before send."""
        gate = SourceGate(allow=1)

        async def advance(_checkpoint, ctx):
            ctx.finish(await ctx.request("phase", "probe", "material"))

        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {"probe": {"model": "prov/text",
                                                  "instructions": "Probe."}}},
            initial=lambda _content: {}, advance=advance,
            configuration={"knowledge": {"directory": str(self.skills())}})
        protocol = ScriptedProtocol([text_result("never")])
        session = self.open(self.server(channel, protocol, gate), channel)
        self.select_skill(session)
        self.assertEqual(await self.submit(session, "r1", content="go"),
                         {"status": "failed", "code": "forbidden"})
        # 直接请求已冻结并保留来源,但从未发送,也没有 attempt
        self.assertEqual(protocol.requests, [])
        self.assertEqual(self.attempts(session), {})
        [request] = [value for value in self.requests(session).values()
                     if value.get("purpose") == "answer"]
        self.assertEqual(request["sources"], ["skill:doc"])
        self.assertEqual([access["sources"] for access in gate.source_reads()],
                         [["skill:doc"], ["skill:doc"]])


if __name__ == "__main__":
    unittest.main()
