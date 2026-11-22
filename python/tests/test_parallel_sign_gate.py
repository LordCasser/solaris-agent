"""Signed parallel calls recheck eligibility on the worker's first step.

The driver already refuses after the signer returns. Another scheduled
task can still stop, close, or expire the input before that worker
awaits tools/call. An ordinary coroutine keeps the previous path.
"""

import asyncio
import tempfile
import unittest
import warnings
from pathlib import Path
from uuid import uuid4

from solaris_agent import (create_agent_server, define_tool,
                           define_workflow_channel)

from .fakes import PRINCIPAL, PROVIDER
from .test_tools import ScriptProtocol, tool_result

_SCHEMA = {"type": "object", "properties": {"index": {"type": "integer"}},
           "required": ["index"]}
_END = {"type": "object", "properties": {"answer": {"type": "string"}},
        "required": ["answer"]}


def _calls(count):
    return tool_result(*[("work", '{"index": %d}' % index)
                         for index in range(count)])


def _signed(sent):
    def execute(context):
        async def call():
            sent.append(context["arguments"]["index"])
            return {"index": context["arguments"]["index"]}

        return call()

    execute.signs_before_send = True
    return execute


class ParallelSignGateTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-sign-gate-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _session(self, protocol, execute):
        async def advance(_state, context):
            context.finish(await context.investigate("probe", "probe", "work"))

        channel = define_workflow_channel(
            name="flow", version="1", limits={"maxConcurrentTools": 2},
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": "Probe.",
                "tools": ["work"], "end": _END}}},
            initial=lambda content: content, advance=advance)
        tool = define_tool(name="work", description="Work.",
                           parameters=_SCHEMA, execute=execute)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol,
            registered_tools=[tool])
        return self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)

    async def test_sibling_deadline_closes_unentered_call(self):
        sent = []
        signed = _signed(sent)

        def execute(context):
            if context["arguments"]["index"] == 1:
                record = session._inputs[context["requestId"]]
                record["deadlineAt"] = "2000-01-01T00:00:00+00:00"
            return signed(context)

        execute.signs_before_send = True

        session = self._session(ScriptProtocol([_calls(2)]), execute)
        with warnings.catch_warnings():
            warnings.simplefilter("error", RuntimeWarning)
            submission = await session.submit(request_id="r1", content="work")
            view = await submission.wait()
        self.assertEqual(view["status"], "failed", view)
        self.assertEqual(view.get("code"), "deadline")
        self.assertEqual(sent, [])

    async def test_worker_rechecks_stop_before_send(self):
        sent = []
        signed = _signed(sent)
        holder = {}

        def execute(context):
            holder["id"] = context["requestId"]
            if context["arguments"]["index"] == 0:
                asyncio.get_running_loop().call_soon(_close)
            return signed(context)

        execute.signs_before_send = True

        session = self._session(ScriptProtocol([_calls(1)]), execute)

        def _close():
            session._inputs[holder["id"]]["deadlineAt"] = (
                "2000-01-01T00:00:00+00:00")

        with warnings.catch_warnings():
            warnings.simplefilter("error", RuntimeWarning)
            submission = await session.submit(request_id="r1", content="work")
            view = await submission.wait()
        self.assertEqual(view, {"status": "failed", "code": "deadline"})
        self.assertEqual(sent, [])

    async def test_unsigned_worker_still_sends(self):
        sent = []

        def execute(context):
            def expire():
                session._inputs[context["requestId"]]["deadlineAt"] = (
                    "2000-01-01T00:00:00+00:00")

            asyncio.get_running_loop().call_soon(expire)

            async def call():
                sent.append(context["arguments"]["index"])
                return {"index": 0}

            return call()

        session = self._session(ScriptProtocol([_calls(1)]), execute)
        submission = await session.submit(request_id="r1", content="work")
        view = await submission.wait()
        self.assertEqual(sent, [0])
        self.assertEqual(view, {"status": "failed", "code": "deadline"})
