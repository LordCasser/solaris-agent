"""Workflow ``read_output`` receives the whole checkpoint state."""

import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import create_agent_server, define_workflow_channel

from .fakes import PRINCIPAL, PROVIDER

SUBMITTED = {
    "question": "q",
    "ticket": 0,
    "nested": {"ok": False},
    "note": None,
}


class _Protocol:
    def stream(self, _request):
        async def _stream():
            yield {"type": "result", "text": "unused", "stop": "stop"}
        return _stream()


class ReadOutputStateTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-read-output-")
        self.data = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    async def test_second_argument_is_the_whole_workflow_state(self):
        def advance(_progress, ctx):
            ctx.finish({"done": True})

        def read_output(output, state):
            return {"output": output, "state": state}

        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe."},
            }},
            initial=lambda content: json.loads(content),
            advance=advance, read_output=read_output)
        self.server = create_agent_server(
            data_dir=self.data, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=_Protocol())
        session = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(
            request_id="r1", content=json.dumps(SUBMITTED))
        self.assertEqual(await submission.wait(), {
            "status": "completed",
            "output": {"output": {"done": True}, "state": SUBMITTED},
        })
