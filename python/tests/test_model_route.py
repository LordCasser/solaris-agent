"""A selected provider/model dispatches that pair, not the channel default."""

import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel)
from solaris_agent.core.model.route import route_persisted
from solaris_agent.definitions.provider import model_binding_hash

from .fakes import PRINCIPAL, FakeProtocol


def _provider(identifier, reference):
    return {
        "id": identifier,
        "type": "chat-completions",
        "baseUrl": "https://" + identifier + ".example/v1",
        "auth": {"scheme": "bearer", "credentialRef": reference},
        "models": [{
            "id": "text",
            "wireModelId": "same-wire",
            "contextTokens": 8192,
            "maxOutputTokens": 512,
        }],
    }


A = _provider("a", "ref-a")
B = _provider("b", "ref-b")


def _channel():
    return define_interactive_channel(
        name="chat", version="1", model="a/text", instructions="Chat.",
        delegation={
            "maxGeneration": 1, "maxChildren": 1,
            "targets": {
                "research": {"model": "b/text", "instructions": "Look.",
                             "end": {"type": "object"}},
            },
        },
        configuration={"conversations": {"main": {
            "model": ["a/text", "b/text"],
        }}},
    )


class _Host:
    """Records credential refs. Execute for ``b/text`` follows ``b_execute``."""

    def __init__(self, b_execute=True):
        self.b_execute = b_execute
        self.refs = []
        self.models = []

    def authorize(self, access):
        if access.get("action") != "execute":
            return True
        model = access.get("model")
        if model is not None:
            self.models.append(model)
        if model == "b/text":
            return self.b_execute
        return True

    def resolve(self, _principal, reference):
        self.refs.append(reference)
        return "secret-" + reference


class ModelRouteTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-model-route-")
        self.data_dir = Path(self.temp.name)
        self.server = None

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await self.server.close()
        finally:
            self.temp.cleanup()

    def _server(self, host, protocol):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[_channel()],
            providers=[A, B], protocol=protocol,
            authorize=host.authorize, resolve_credential=host.resolve)
        return self.server

    def _open(self, host, protocol, session_id=None):
        server = self._server(host, protocol)
        return server.create_session(
            channel="chat",
            session_id=session_id if session_id is not None else str(uuid4()),
            principal=PRINCIPAL)

    def _select_b(self, session):
        branch_id = session.configuration()["branchId"]
        session.configure(
            {"conversations": {"main": {"model": "b/text"}}},
            branch_id=branch_id)

    def _frozen(self, session):
        return next(record for record in session._journal.records.values()
                    if isinstance(record, dict)
                    and record.get("purpose") == "answer")

    async def test_only_b_is_dispatched_and_resolved(self):
        host = _Host()
        protocol = FakeProtocol(text="from-b")
        session = self._open(host, protocol)
        self._select_b(session)
        submission = await session.submit(request_id="r1", content="question")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "from-b"})
        self.assertEqual(protocol.calls, 1)
        sent = protocol.requests[0]
        self.assertEqual(sent["provider"]["id"], "b")
        self.assertEqual(sent["provider"]["auth"]["credentialRef"], "ref-b")
        self.assertEqual(sent["payload"]["model"], "same-wire")
        self.assertEqual(sent["secret"], "secret-ref-b")
        self.assertEqual(host.refs, ["ref-b"])
        self.assertEqual(self.models_seen(host), ["b/text"])
        frozen = self._frozen(session)
        self.assertEqual(frozen["model"], "b/text")
        self.assertEqual(frozen["wireModel"], "same-wire")
        self.assertEqual(frozen["modelBindingHash"], model_binding_hash(
            "b/text", sent["provider"], B["models"][0]))

    async def test_denied_b_sends_nothing(self):
        host = _Host(False)
        protocol = FakeProtocol(text="from-a")
        session = self._open(host, protocol)
        self._select_b(session)
        submission = await session.submit(request_id="r1", content="question")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "forbidden"})
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(host.refs, [])

    async def test_unconfirmed_b_sends_nothing(self):
        host = _Host(None)
        protocol = FakeProtocol(text="from-a")
        session = self._open(host, protocol)
        self._select_b(session)
        submission = await session.submit(request_id="r1", content="question")
        self.assertEqual(await submission.wait(),
                         {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(host.refs, [])

    async def test_cold_open_does_not_fall_back_to_a(self):
        host = _Host(None)
        protocol = FakeProtocol(text="from-a")
        session = self._open(host, protocol)
        session_id = session.session_id
        self._select_b(session)
        submission = await session.submit(request_id="r1", content="question")
        self.assertEqual((await submission.wait())["status"], "blocked")
        await self.server.close()
        self.server = None
        restored_protocol = FakeProtocol(text="from-a")
        restored = self._open(host, restored_protocol, session_id)
        again = await restored.submit(request_id="r1", content="question")
        self.assertEqual((await again.wait())["status"], "blocked")
        self.assertTrue(restored.recover())
        self.assertEqual((await again.wait())["status"], "blocked")
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(restored_protocol.calls, 0)
        self.assertEqual(host.refs, [])

    def models_seen(self, host):
        return host.models


class PersistedRouteTests(unittest.TestCase):
    def test_legacy_without_hash_refuses_another_provider(self):
        session = _Routes({"b/text": (B, B["models"][0]),
                           "a/text": (A, A["models"][0])})
        request = {"model": "b/text", "wireModel": "same-wire"}
        with self.assertRaises(ServiceError) as raised:
            route_persisted(session, request, A)
        self.assertEqual(raised.exception.code, "implementation-incompatible")

    def test_matching_hash_may_use_the_other_provider(self):
        entry = B["models"][0]
        session = _Routes({"b/text": (B, entry)})
        request = {"model": "b/text", "wireModel": "same-wire",
                   "modelBindingHash": model_binding_hash("b/text", B, entry)}
        provider, found = route_persisted(session, request, A)
        self.assertIs(provider, B)
        self.assertIs(found, entry)

    def test_missing_entry_or_wire_mismatch_refuses(self):
        session = _Routes({"a/text": (A, A["models"][0])})
        missing = {"model": "b/text", "wireModel": "same-wire"}
        drifted = {"model": "a/text", "wireModel": "other-wire"}
        for request in (missing, drifted):
            with self.assertRaises(ServiceError) as raised:
                route_persisted(session, request, A)
            self.assertEqual(
                raised.exception.code, "implementation-incompatible")


class _Routes:
    def __init__(self, routes):
        self._routes = routes

    def _bound_routes(self):
        return self._routes
