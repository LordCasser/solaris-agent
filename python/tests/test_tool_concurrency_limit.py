"""Python channel declarations and session snapshots for tool concurrency."""

import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel,
                           define_interactive_channel, define_loop_channel,
                           define_workflow_channel)

from .fakes import FakeProtocol, PRINCIPAL, PROVIDER

MAX_SAFE_INTEGER = 2**53 - 1
EXECUTE = {"configurations": {
    "ask": {"model": "prov/text", "instructions": "Answer."}}}


def channels(limits):
    """Build every tool-capable public channel with one shared limit value."""
    return [
        define_interactive_channel(name="chat", version="1", model="prov/text",
                                   instructions="Chat.", limits=limits),
        define_workflow_channel(name="flow", version="1", execute=EXECUTE,
                                initial=lambda content: content,
                                advance=lambda state, context: None,
                                limits=limits),
        define_loop_channel(name="tick", version="1", interval_ms=1000,
                            execute=EXECUTE, initial=lambda content: content,
                            advance=lambda state, context: None, limits=limits),
    ]


class ToolConcurrencyLimitTests(unittest.IsolatedAsyncioTestCase):
    def _server(self, data_dir, channel_definitions):
        return create_agent_server(
            data_dir=data_dir, channels=channel_definitions, providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _reference: "secret",
            protocol=FakeProtocol())

    def test_tool_channels_accept_safe_positive_integers(self):
        for value in (1, 2, MAX_SAFE_INTEGER):
            with self.subTest(value=value):
                for channel in channels({"maxConcurrentTools": value}):
                    self.assertEqual(channel.limits["maxConcurrentTools"], value)

    def test_invalid_values_are_rejected_as_invalid_limits(self):
        for value in (True, False, 1.0, 0.0, None, 0, -1, MAX_SAFE_INTEGER + 1):
            with self.subTest(value=value):
                for channel_factory in (
                        lambda limits: define_interactive_channel(
                            name="chat", version="1", model="prov/text",
                            instructions="Chat.", limits=limits),
                        lambda limits: define_workflow_channel(
                            name="flow", version="1", execute=EXECUTE,
                            initial=lambda content: content,
                            advance=lambda state, context: None, limits=limits),
                        lambda limits: define_loop_channel(
                            name="tick", version="1", interval_ms=1000,
                            execute=EXECUTE, initial=lambda content: content,
                            advance=lambda state, context: None, limits=limits)):
                    with self.assertRaises(ServiceError) as raised:
                        channel_factory({"maxConcurrentTools": value})
                    self.assertEqual(raised.exception.code, "invalid-limits")

    def test_default_is_absent_and_generation_rejects_the_field(self):
        for channel in channels(None):
            self.assertNotIn("maxConcurrentTools", channel.limits)
        generation = dict(name="gen", version="1", model="prov/text",
                          instructions="Generate.")
        with self.assertRaises(ServiceError) as raised:
            define_generation_channel(
                **generation, limits={"maxConcurrentTools": 1})
        self.assertEqual(raised.exception.code, "invalid-limits")

    async def test_reopened_sessions_keep_the_original_channel_limit(self):
        with tempfile.TemporaryDirectory(prefix="solaris-tool-limit-") as directory:
            data_dir = Path(directory)
            original = channels({"maxConcurrentTools": 2})
            default_channel = define_interactive_channel(
                name="default-chat", version="1", model="prov/text",
                instructions="Chat.")
            server = self._server(data_dir, [*original, default_channel])
            session_ids = {}
            for name in ("chat", "flow", "tick"):
                session_id = str(uuid4())
                session_ids[name] = session_id
                session = server.create_session(
                    channel=name, session_id=session_id, principal=PRINCIPAL)
                self.assertEqual(session.channel.limits["maxConcurrentTools"], 2)
                self.assertEqual(session._journal.records["session"]["toolLimits"],
                                 {"maxConcurrentTools": 2})
                # Mutating the declaration after create cannot change this session.
                next(channel for channel in original if channel.name == name).limits[
                    "maxConcurrentTools"] = 3
                self.assertEqual(session.channel.limits["maxConcurrentTools"], 2)
            default_id = str(uuid4())
            session_ids["default-chat"] = default_id
            default_session = server.create_session(
                channel="default-chat", session_id=default_id, principal=PRINCIPAL)
            self.assertNotIn("maxConcurrentTools", default_session.channel.limits)
            self.assertEqual(default_session._journal.records["session"]["toolLimits"], {})
            await server.close()

            revised = channels({"maxConcurrentTools": 5})
            revised_default = define_interactive_channel(
                name="default-chat", version="1", model="prov/text",
                instructions="Chat.", limits={"maxConcurrentTools": 5})
            reopened = self._server(data_dir, [*revised, revised_default])
            try:
                for name, session_id in session_ids.items():
                    session = reopened.create_session(
                        channel=name, session_id=session_id, principal=PRINCIPAL)
                    if name == "default-chat":
                        self.assertNotIn("maxConcurrentTools", session.channel.limits)
                    else:
                        self.assertEqual(session.channel.limits["maxConcurrentTools"], 2)
                    self.assertNotIn("maxConcurrentTools", session.view())
                fresh = reopened.create_session(
                    channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
                self.assertEqual(fresh.channel.limits["maxConcurrentTools"], 5)
            finally:
                await reopened.close()


if __name__ == "__main__":
    unittest.main()
