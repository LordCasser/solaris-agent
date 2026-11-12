"""Rewind operation IDs follow the shared public identity contract."""

import copy
import json

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel, define_tool)

from . import test_rewind_authority as authority
from . import test_timeline_commands as commands
from .fakes import PRINCIPAL, PROVIDER
from .test_workflow import ScriptProtocol, text_result, tool_result


class RewindIdTests(commands.TimelineCommandTestCase):
    path = authority.RewindAuthorityTests.path
    unchanged = authority.RewindAuthorityTests.unchanged
    finish = authority.RewindAuthorityTests.finish

    async def test_operation_id_format_preserves_identity_and_rejects_zero_write(self):
        session = self._create()
        point = await self.finish(session, "original")
        for length in (1, 120, 121, 128):
            operation_id = "A" + ("a0_.:-" * 22)[:length - 1]
            with self.subTest(length=length):
                before = self.unchanged(session, self.protocol)
                receipt = session.rewind(
                    operation_id=operation_id, point_id=point["pointId"],
                    expected_head=dict(session._journal.records["current"]))
                self.assertTrue(receipt["created"])
                self.assertEqual(receipt["operationId"], operation_id)
                self.assertEqual(receipt["branch"]["head"], point["nodeId"])
                self.assertEqual(session._journal.seq, before[0] + 1)
                appended = json.loads(self.path(session).read_bytes()[len(before[1]):])
                self.assertEqual(
                    [change["id"].split(":")[0] for change in appended["changes"]],
                    ["branch", "branch", "current", "rewind"])
                stored = session._journal.records["rewind:" + operation_id]
                self.assertEqual(stored["operationId"], operation_id)
                self.assertEqual(appended["changes"][-1], {
                    "id": "rewind:" + operation_id, "value": stored})
                self.assertEqual(self.unchanged(session, self.protocol)[3:],
                                 before[3:])

        before = self.unchanged(session, self.protocol)
        records = copy.deepcopy(session._journal.records)
        for operation_id in ("A" * 129, "", "_first", "op/id", "op id",
                             "é", "op\n", None, [], {}, False, 7, 1.5):
            with self.subTest(invalid=operation_id):
                with self.assertRaises(ServiceError) as raised:
                    session.rewind(
                        operation_id=operation_id, point_id=point["pointId"],
                        expected_head=dict(session._journal.records["current"]))
                self.assertEqual((raised.exception.code, raised.exception.status),
                                 ("invalid-request-id", 400))
                self.assertEqual(self.unchanged(session, self.protocol), before)
                self.assertEqual(session._journal.records, records)
        self.assertEqual(self.protocol.calls, 1)

    async def test_long_id_replay_keeps_authority_conflicts_and_cold_current(self):
        decisions, accesses = {}, []

        def authorize(access):
            accesses.append(copy.deepcopy(access))
            if access["action"] == "read" and "tool" in access:
                return decisions.get("target", True)
            return decisions.get(access["action"], True)

        fetch = define_tool(
            name="fetch", description="Read original source.",
            parameters={"type": "object"}, sources=["original-source"],
            execute=lambda context: context["arguments"])
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["fetch"])
        protocol = ScriptProtocol([
            tool_result(("fetch", '{"resource":"original"}')),
            text_result("original"), text_result("later"), text_result("new")])
        session = authority.RewindAuthorityTests.create(
            self, protocol, channel=channel, tools=[fetch], authorize=authorize)
        point = await self.finish(session, "original")
        later = await self.finish(session, "later")
        arguments = {"operation_id": "R" * 128, "point_id": point["pointId"],
                     "expected_head": dict(session._journal.records["current"])}
        receipt = session.rewind(**arguments)
        self.assertEqual(receipt["operationId"], arguments["operation_id"])
        for permission in ("rewind", "target"):
            for decision, code, status in (
                    (False, "forbidden", 403),
                    (None, "authorization-unavailable", 503),
                    (True, None, None)):
                with self.subTest(permission=permission, decision=decision):
                    decisions.clear()
                    decisions[permission] = decision
                    accesses.clear()
                    before = self.unchanged(session, protocol)
                    if code is None:
                        self.assertEqual(session.rewind(**arguments),
                                         {**receipt, "created": False})
                    else:
                        with self.assertRaises(ServiceError) as raised:
                            session.rewind(**arguments)
                        self.assertEqual(
                            (raised.exception.code, raised.exception.status),
                            (code, status))
                    self.assertEqual(self.unchanged(session, protocol), before)
                    self.assertEqual(accesses[0]["action"], "rewind")
                    if permission == "target" or code is None:
                        reads = [access for access in accesses if "tool" in access]
                        self.assertTrue(reads)
                        self.assertTrue(all(access["tool"] == {
                            "name": "fetch", "arguments": {"resource": "original"}}
                            and access["sources"] == ["original-source"]
                            for access in reads))
        decisions.clear()
        await self.finish(session, "new")
        current = session.rewind(
            operation_id="other", point_id=later["pointId"],
            expected_head=dict(session._journal.records["current"]))["branch"]
        session_id = session.session_id
        await self.server.close()
        self.server = None
        cold = ScriptProtocol([])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            registered_tools=[fetch], protocol=cold, authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret")
        restored = self.server.create_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        before = self.unchanged(restored, cold)
        self.assertEqual(restored.rewind(**arguments),
                         {**receipt, "created": False})
        self.assertEqual(restored._journal.records["current"], current)
        self.assertEqual(self.unchanged(restored, cold), before)
        for change in ({"point_id": later["pointId"]},
                       {"expected_head": current}):
            with self.subTest(conflict=change):
                with self.assertRaises(ServiceError) as raised:
                    restored.rewind(**{**arguments, **change})
                self.assertEqual((raised.exception.code, raised.exception.status),
                                 ("rewind-id-conflict", 409))
                self.assertEqual(self.unchanged(restored, cold), before)
        self.assertEqual(cold.calls, 0)
        self.assertEqual(protocol.calls, 4)
