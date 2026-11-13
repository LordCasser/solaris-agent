"""Wait-graph release follows the wait's own committed ending.

A finished target, an empty target list, or a message the caller can read
right now may complete the wait. None of those facts drops its edges. The
edges leave only after that wait's own paired receipt commits, and a later
admission settles a ready wait inside the same serial boundary before it
builds the graph. These cases use the admitted observe path and the real
graph walk.
"""

import asyncio
import inspect
import json
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel
from solaris_agent.core.conversation.delegation import (child, message, observe,
                                                       receipts, state,
                                                       wait_graph)
from solaris_agent.core.tool import evidence
from solaris_agent.errors import ServiceError

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, text_result,
                              tool_result)

HIDDEN_SOURCE = "source:hidden"
_ROLE_A_ONE = re.compile(r"role=a (\S+)")
_ROLE_A_TWO = re.compile(r"role=a (\S+) (\S+)")


def _created_ids(request):
    """Child ids from the caller's committed create receipts, in order."""
    found = []
    for message in request["payload"]["messages"]:
        if message.get("role") != "tool":
            continue
        match = re.search(r'"conversationId": "([0-9a-f-]{36})"',
                          message.get("content", ""))
        if match is not None:
            found.append(match.group(1))
    return found


def _now(result):
    async def generate():
        yield dict(result)
    return generate()


def _later(hold, build):
    """Yield one result after `hold`; `build` runs only once the hold opens."""
    async def generate():
        await hold.wait()
        yield dict(build())
    return generate()


def _end(answer):
    return tool_result(("end", json.dumps({"answer": answer})))


def _observe(conversation_id):
    return tool_result(("conversation_observe", json.dumps(
        {"conversationIds": [conversation_id], "wait": True})))


# 合法 observe JSON 前加空白,使原文超过 64KiB 内联上限,持久化为 argumentsRef。
_OVERSIZE = 70051
# 两键齐全、字段类型错。这种形状到不了 prepare,只可能是持久化损坏。
_BAD_MARKER = json.dumps(
    {"argumentsRef": "ab" * 32, "bytes": "3"}, separators=(",", ":"))


def _oversized_observe(conversation_id):
    """One legal observe(wait) whose raw text is stored by argumentsRef."""
    body = json.dumps({"conversationIds": [conversation_id], "wait": True},
                      separators=(",", ":"))
    raw = (" " * (_OVERSIZE - len(body))) + body
    return raw, tool_result(("conversation_observe", raw))


class _Script:
    """One protocol lane whose stream is supplied by the test."""

    def __init__(self, stream):
        self._stream = stream

    def stream(self, request):
        return self._stream(request)


def _blob(request):
    return "\n".join(message.get("content", "")
                     for message in request["payload"]["messages"])


def _answered(request):
    return any(message.get("role") == "tool"
               for message in request["payload"]["messages"])


class WaitGraphReleaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-wait-graph-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _create(self, protocol, authorize=None, session_id=None):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(
            channel="chat", session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    def _records(self, session, prefix):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        latest = {}
        for line in path.read_text(encoding="utf-8").splitlines():
            for change in json.loads(line)["changes"]:
                if change["id"].startswith(prefix):
                    latest[change["id"]] = change["value"]
        return latest

    def _child(self, session, key):
        for carrier in session._children.values():
            if carrier.conversation.get("delegationKey") == key:
                return carrier
        self.fail(f"missing child {key}")

    def _named_graph(self, session):
        """Explicit wait edges among A/B/C, labeled by delegation key.

        Parent join edges stay in the real graph and are not part of this
        projection: the stale edge under test is the admitted observe edge.
        """
        labels = {carrier.key: carrier.conversation["delegationKey"].upper()
                  for carrier in session._children.values()
                  if carrier.conversation.get("delegationKey") in ("a", "b", "c")}
        graph = {}
        for source, targets in wait_graph._edges(session).items():
            label = labels.get(source)
            if label is None:
                continue
            named = sorted(labels[item] for item in targets if item in labels)
            if named:
                graph[label] = named
        return graph

    def _observe_on(self, session, conversation_id):
        for call in self._records(session, "call:").values():
            if call.get("name") != "conversation_observe":
                continue
            if conversation_id in str(call.get("rawArguments", "")):
                return call
        return None

    def _observe_of(self, session, key):
        """The observe call on one child, including a referenced argument string."""
        carrier = next((item for item in session._children.values()
                        if item.conversation.get("delegationKey") == key), None)
        if carrier is None:
            return None
        found = [call for call in self._records(session, "call:").values()
                 if call.get("name") == "conversation_observe"
                 and call.get("turnId") == carrier.turn_id]
        return found[-1] if found else None

    def _receipts_for(self, session, call_ref):
        """Committed tool messages paired with one call, in log order."""
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        found = []
        for line in path.read_text(encoding="utf-8").splitlines():
            for change in json.loads(line)["changes"]:
                value = change.get("value")
                if (isinstance(value, dict) and value.get("role") == "tool"
                        and value.get("callRef") == call_ref):
                    found.append(value)
        return found

    async def _until(self, predicate, timeout=3):
        deadline = asyncio.get_running_loop().time() + timeout
        while not predicate():
            if asyncio.get_running_loop().time() > deadline:
                self.fail("condition not reached")
            await asyncio.sleep(0.01)

    async def _finish(self, session, submission, *holds):
        for hold in holds:
            hold.set()
        try:
            await asyncio.wait_for(submission.wait(), 3)
        except TimeoutError:
            await session.cancel()
            await asyncio.wait_for(submission.wait(), 3)

    async def test_finished_wait_any_target_drops_the_stale_edge(self):
        """C finishing lets A complete, but only A's own receipt drops the edge."""
        hold_b = asyncio.Event()
        hold_c = asyncio.Event()
        hold_a = asyncio.Event()
        hold_main = asyncio.Event()
        ids = {}

        def create_a(request):
            first, second = _created_ids(request)
            return tool_result(("conversation_create", json.dumps({
                "key": "a", "target": "probe",
                "material": f"role=a {first} {second}"})))

        parent = Lane([
            create_call("b", material="role=b"),
            create_call("c", material="role=c"),
            create_a,
            (hold_main, text_result("done"))])

        def children(request):
            blob = _blob(request)
            if "role=b" in blob:
                if not _answered(request):
                    return _later(hold_b, lambda: _observe(ids["a"]))
                return _later(hold_b, lambda: _end("b"))
            if "role=c" in blob:
                return _later(hold_c, lambda: _end("c"))
            match = _ROLE_A_TWO.search(blob)
            self.assertIsNotNone(match)
            if _answered(request):
                return _later(hold_a, lambda: _end("a"))
            return _now(tool_result(("conversation_observe", json.dumps({
                "conversationIds": [match.group(1), match.group(2)],
                "wait": True}))))

        session = self._create(RouterProtocol(
            {PARENT_MARKER: parent, CHILD_MARKER: _Script(children)}))
        submission = await session.submit(request_id="r1", content="go")
        try:
            await self._until(lambda: any(
                call.get("name") == "conversation_observe"
                and call.get("status") == "running"
                and isinstance(call.get("prepared"), dict)
                and call["prepared"].get("wait") is True
                for call in self._records(session, "call:").values()))
            waiter = self._child(session, "a")
            sibling = self._child(session, "b")
            finished = self._child(session, "c")
            # C's terminal commits before A's waiter is scheduled to receipt
            # the wait. The probe is synchronous, so the running call is the
            # admission the stale edge used to survive.
            # C's close would also wake A. Leave that waiter parked so the
            # receipt below can only have been committed by B's admission.
            with mock.patch.object(wait_graph, "notify"):
                child.close(session, finished, "completed",
                            candidate={"answer": "c"})
            admitted = self._observe_on(session, sibling.conversation[
                "conversationId"])
            self.assertEqual(finished.conversation["status"], "completed")
            self.assertEqual(admitted["status"], "running")
            # The stale edge is still there: C's terminal is only a reason
            # the wait can finish, not the fact that ends it.
            self.assertEqual(self._named_graph(session), {"A": ["B", "C"]})
            ids["a"] = waiter.conversation["conversationId"]
            real_deadlock = wait_graph.deadlock_target

            def probing(current, caller, targets):
                receipt = self._observe_on(
                    current, sibling.conversation["conversationId"])
                probing.receipt_status = receipt["status"]
                return real_deadlock(current, caller, targets)

            probing.receipt_status = None
            with mock.patch.object(wait_graph, "deadlock_target", probing):
                hold_b.set()
                await self._until(lambda: (
                    (call := self._observe_on(session, waiter.conversation[
                        "conversationId"])) is not None
                    and call["status"] in ("running", "failed")))
            admitted_b = self._observe_on(session, waiter.conversation[
                "conversationId"])
            settled_a = self._observe_on(session, sibling.conversation[
                "conversationId"])
            # Sampled inside the cycle walk: the receipt is already
            # committed, and dropping the edge alone would not have written it.
            self.assertEqual(probing.receipt_status, "succeeded")
            self.assertEqual(settled_a["status"], "succeeded")
            self.assertEqual(admitted_b["status"], "running")
            self.assertEqual(self._named_graph(session), {"B": ["A"]})
        finally:
            await self._finish(session, submission, hold_b, hold_c, hold_a,
                               hold_main)

    async def _admit_sibling_wait(self, authorize=None):
        """A has admitted a wait on B; B has not answered yet."""
        hold_b = asyncio.Event()
        hold_after = asyncio.Event()
        hold_main = asyncio.Event()
        ids = {}

        def create_a(request):
            return tool_result(("conversation_create", json.dumps({
                "key": "a", "target": "probe",
                "material": "role=a " + _created_ids(request)[-1]})))

        parent = Lane([
            create_call("b", material="role=b"),
            create_a,
            (hold_main, text_result("done"))])

        def children(request):
            blob = _blob(request)
            answered = _answered(request)
            if "role=b" in blob:
                if not answered:
                    return _later(hold_b, lambda: _observe(ids["a"]))
                return _later(hold_after, lambda: _end("b"))
            match = _ROLE_A_ONE.search(blob)
            self.assertIsNotNone(match)
            if answered:
                return _later(hold_after, lambda: _end("a"))
            return _now(_observe(match.group(1)))

        session = self._create(RouterProtocol(
            {PARENT_MARKER: parent, CHILD_MARKER: _Script(children)}),
            authorize=authorize)
        submission = await session.submit(request_id="r1", content="go")
        await self._until(lambda: any(
            call.get("name") == "conversation_observe"
            and call.get("status") == "running"
            for call in self._records(session, "call:").values()))
        ids["a"] = self._child(session, "a").conversation["conversationId"]
        ids["b"] = self._child(session, "b").conversation["conversationId"]
        return session, submission, hold_b, hold_after, hold_main, ids

    def _commit_hidden(self, session, target):
        message_id = str(uuid4())
        pending = {
            "messageId": message_id,
            "senderConversationId": session.conversation["conversationId"],
            "targetKey": target.key,
            "targetTurn": target.turn_id,
            "content": "not readable yet",
            "delivery": "pending",
            "sources": [HIDDEN_SOURCE]}
        batch = [{"id": "inbox:" + message_id, "value": pending}]
        session._append(batch)
        session._apply_batch(batch)

    async def test_committed_ending_stays_gone_when_a_target_returns(self):
        """A finished wait does not grow edges when a target is working again."""
        session, submission, hold_b, hold_after, hold_main, ids = \
            await self._admit_sibling_wait()
        try:
            waiting = self._child(session, "a")
            sibling = self._child(session, "b")
            self.assertEqual(self._named_graph(session), {"A": ["B"]})
            child.close(session, sibling, "completed", candidate={"answer": "b"})
            await self._until(lambda: self._observe_on(
                session, ids["b"])["status"] == "succeeded")
            self.assertEqual(self._named_graph(session), {})
            sibling.conversation["status"] = "working"
            self.assertEqual(self._named_graph(session), {})
            self.assertIsNone(state.suspended_wait(
                session, waiting, waiting.turn_id))
        finally:
            sibling.conversation["status"] = "completed"
            await self._finish(session, submission, hold_b, hold_after,
                               hold_main)

    async def test_uncommittable_ready_wait_keeps_its_edge(self):
        """A ready wait whose receipt cannot commit still occupies its edges."""
        session, submission, hold_b, hold_after, hold_main, ids = \
            await self._admit_sibling_wait()
        try:
            waiting = self._child(session, "a")
            sibling = self._child(session, "b")
            # A readable message makes A's wait ready without closing B, so
            # B can still request the opposite edge. No wake: A's driver must
            # not be the one that discovers the refusal.
            self._commit_hidden(session, waiting)
            real_succeed = receipts.succeed

            def refused(carrier, record, call, prepared, value, staged=(), *,
                        adopt=None, sources=None):
                if call["name"] == "conversation_observe":
                    raise ServiceError("storage-failed", 503)
                return real_succeed(carrier, record, call, prepared, value,
                                    staged, adopt=adopt, sources=sources)

            with mock.patch.object(receipts, "succeed", refused):
                hold_b.set()
                await self._until(lambda: (
                    (call := self._observe_on(session, ids["a"])) is not None
                    and call["status"] == "failed"))
            kept = self._observe_on(session, ids["b"])
            blocked = self._observe_on(session, ids["a"])
            self.assertEqual(kept["status"], "running")
            self.assertEqual(self._named_graph(session), {"A": ["B"]})
            self.assertEqual(blocked["status"], "failed")
            self.assertEqual(blocked["error"]["code"], "wait-deadlock")
            self.assertEqual(blocked["error"]["details"], {
                "constraint": "wait-cycle",
                "conversationId": sibling.conversation["conversationId"],
                "targetConversationId": ids["a"]})
        finally:
            await self._finish(session, submission, hold_b, hold_after,
                               hold_main)

    async def test_revocable_read_keeps_the_edge(self):
        """A read allowed only during the walk must not drop the cycle edge."""
        allow_hidden = False

        def authorize(access):
            sources = access.get("sources") or []
            if access.get("action") == "read" and HIDDEN_SOURCE in sources:
                return allow_hidden
            return True

        session, submission, hold_b, hold_after, hold_main, ids = \
            await self._admit_sibling_wait(authorize)
        try:
            waiting = self._child(session, "a")
            sibling = self._child(session, "b")
            b_id = sibling.conversation["conversationId"]
            self._commit_hidden(session, waiting)
            wait_graph.notify(session)
            await self._until(lambda: (
                len(session._waiters) >= 1
                and self._observe_on(session, b_id)["status"] == "running"))
            real = wait_graph.deadlock_target

            def probing(current, caller, targets):
                nonlocal allow_hidden
                allow_hidden = True
                try:
                    return real(current, caller, targets)
                finally:
                    allow_hidden = False

            with mock.patch.object(wait_graph, "deadlock_target", probing):
                hold_b.set()
                await self._until(lambda: (
                    (call := self._observe_on(session, ids["a"])) is not None
                    and call["status"] in ("failed", "running")))
            blocked = self._observe_on(session, ids["a"])
            kept = self._observe_on(session, b_id)
            running = [call for call in self._records(session, "call:").values()
                       if call.get("name") == "conversation_observe"
                       and call.get("status") == "running"]
            self.assertEqual(blocked["status"], "failed")
            self.assertEqual(blocked["error"]["code"], "wait-deadlock")
            self.assertEqual(blocked["error"]["details"], {
                "constraint": "wait-cycle",
                "conversationId": self._child(session, "b").conversation[
                    "conversationId"],
                "targetConversationId": ids["a"]})
            self.assertEqual(kept["status"], "running")
            self.assertEqual(len(running), 1)
            self.assertNotEqual(len(session._waiters), 2)
        finally:
            await self._finish(session, submission, hold_b, hold_after,
                               hold_main)

    async def _assert_execute_gate(self, decision):
        """A is ready to return; settling it re-asks that observe's execute."""
        rechecks = []
        phase = {"on": False}
        seen = {}

        def authorize(access):
            tool = access.get("tool") or {}
            arguments = tool.get("arguments")
            target = seen.get("b")
            if (phase["on"] and isinstance(target, str)
                    and access.get("action") == "execute"
                    and tool.get("name") == "conversation_observe"
                    and target in str(arguments)):
                rechecks.append({
                    "action": access.get("action"),
                    "tool": {"name": tool.get("name"), "arguments": arguments},
                    "sources": list(access.get("sources") or [])})
                return decision
            return True

        session, submission, hold_b, hold_after, hold_main, ids = \
            await self._admit_sibling_wait(authorize)
        seen["b"] = ids["b"]
        try:
            waiting = self._child(session, "a")
            sibling = self._child(session, "b")
            admitted = self._observe_on(session, ids["b"])
            self.assertEqual(admitted["status"], "running")
            self.assertEqual(self._named_graph(session), {"A": ["B"]})
            # A readable message makes the wait ready without finishing B
            # and without waking A's own driver, so only B's admission can
            # settle it.
            self._commit_hidden(session, waiting)
            self.assertTrue(message.consumable_pending(
                session, waiting, waiting.turn_id))
            phase["on"] = True
            hold_b.set()
            await self._until(lambda: (
                (call := self._observe_on(session, ids["a"])) is not None
                and call["status"] in ("failed", "running")))
            kept = self._observe_on(session, ids["b"])
            blocked = self._observe_on(session, ids["a"])
            self.assertGreaterEqual(
                len(rechecks), 1,
                f"kept={kept['status']} blocked={blocked['status']}")
            expected = {
                "action": "execute",
                "tool": {"name": "conversation_observe",
                         "arguments": admitted["rawArguments"]},
                "sources": []}
            self.assertEqual(rechecks, [expected] * len(rechecks))
            if decision is True:
                self.assertEqual(kept["status"], "succeeded")
                self.assertEqual(blocked["status"], "running")
                self.assertEqual(self._named_graph(session), {"B": ["A"]})
                receipts_for_a = self._receipts_for(session, kept["callRef"])
                self.assertEqual(
                    [item["isError"] for item in receipts_for_a], [False])
                return
            self.assertEqual(
                kept["status"], "running",
                f"execute rechecks={len(rechecks)} "
                f"b={blocked['status']}")
            self.assertEqual(blocked["status"], "failed")
            self.assertEqual(blocked["error"]["code"], "wait-deadlock")
            self.assertEqual(blocked["error"]["details"], {
                "constraint": "wait-cycle",
                "conversationId": sibling.conversation["conversationId"],
                "targetConversationId": ids["a"]})
            self.assertEqual(self._named_graph(session), {"A": ["B"]})
            self.assertEqual(self._receipts_for(session, kept["callRef"]), [])
        finally:
            await self._finish(session, submission, hold_b, hold_after,
                               hold_main)

    async def test_denied_execute_keeps_the_ready_edge(self):
        """A denied execute leaves the ready wait running inside the cycle."""
        await self._assert_execute_gate(False)

    async def test_unconfirmed_execute_keeps_the_ready_edge(self):
        """An unconfirmable execute decision keeps the same edge."""
        await self._assert_execute_gate(None)

    async def test_allowed_execute_settles_the_ready_wait(self):
        """An explicit execute allow commits A's receipt and admits B."""
        await self._assert_execute_gate(True)

    async def test_unreleased_sibling_cycle_is_wait_deadlock(self):
        """Neither release holds: B waiting on A is still the same deadlock."""
        session, submission, hold_b, hold_after, hold_main, ids = \
            await self._admit_sibling_wait()
        try:
            self.assertEqual(session._inbox, {})
            hold_b.set()
            await self._until(lambda: (
                (call := self._observe_on(session, ids["a"])) is not None
                and call["status"] == "failed"))
            sibling = self._child(session, "b")
            blocked = self._observe_on(session, ids["a"])
            self.assertEqual(blocked["status"], "failed")
            self.assertEqual(blocked["error"]["code"], "wait-deadlock")
            self.assertEqual(blocked["error"]["details"], {
                "constraint": "wait-cycle",
                "conversationId": sibling.conversation["conversationId"],
                "targetConversationId": ids["a"]})
            running = [call for call in self._records(session, "call:").values()
                       if call.get("name") == "conversation_observe"
                       and call.get("status") == "running"]
            self.assertEqual(len(running), 1)
        finally:
            await self._finish(session, submission, hold_b, hold_after,
                               hold_main)

    async def _admit_oversized_wait(self, authorize=None):
        """A has admitted an oversized wait on B; B has not answered yet."""
        hold_b = asyncio.Event()
        hold_after = asyncio.Event()
        hold_main = asyncio.Event()
        ids = {}
        originals = {}

        def create_a(request):
            return tool_result(("conversation_create", json.dumps({
                "key": "a", "target": "probe",
                "material": "role=a " + _created_ids(request)[-1]})))

        parent = Lane([
            create_call("b", material="role=b"),
            create_a,
            (hold_main, text_result("done"))])

        def children(request):
            blob = _blob(request)
            answered = _answered(request)
            if "role=b" in blob:
                if not answered:
                    def build():
                        raw, result = _oversized_observe(ids["a"])
                        originals["b"] = raw
                        return result
                    return _later(hold_b, build)
                return _later(hold_after, lambda: _end("b"))
            match = _ROLE_A_ONE.search(blob)
            self.assertIsNotNone(match)
            if answered:
                return _later(hold_after, lambda: _end("a"))
            raw, result = _oversized_observe(match.group(1))
            originals["a"] = raw
            return _now(result)

        session = self._create(RouterProtocol(
            {PARENT_MARKER: parent, CHILD_MARKER: _Script(children)}),
            authorize=authorize)
        submission = await session.submit(request_id="r1", content="go")
        await self._until(lambda: (
            (call := self._observe_of(session, "a")) is not None
            and call["status"] == "running"))
        ids["a"] = self._child(session, "a").conversation["conversationId"]
        ids["b"] = self._child(session, "b").conversation["conversationId"]
        return (session, submission, hold_b, hold_after, hold_main, ids,
                originals)

    def _argument_kind(self, item, originals):
        """A short label so a 70KB mismatch does not flood the assertion."""
        if item == originals.get("a"):
            return "original-a"
        if item == originals.get("b"):
            return "original-b"
        if isinstance(item, str) and item.startswith('{"argumentsRef":'):
            return "marker:" + str(len(item))
        if isinstance(item, str):
            return "other:" + str(len(item))
        return "other:" + type(item).__name__

    async def test_referenced_arguments_keep_the_cycle_edge(self):
        """An argumentsRef marker still draws the wait, so the cycle is seen."""
        session, submission, hold_b, hold_after, hold_main, ids, originals = \
            await self._admit_oversized_wait()
        try:
            admitted = self._observe_of(session, "a")
            self.assertEqual(len(originals["a"]), _OVERSIZE)
            self.assertIn("argumentsRef", admitted["rawArguments"])
            self.assertNotEqual(admitted["rawArguments"], originals["a"])
            self.assertEqual(self._named_graph(session), {"A": ["B"]})
            hold_b.set()
            await self._until(lambda: (
                (call := self._observe_of(session, "b")) is not None
                and call["status"] == "failed"))
            blocked = self._observe_of(session, "b")
            self.assertEqual(blocked["error"]["code"], "wait-deadlock")
            self.assertEqual(self._named_graph(session), {"A": ["B"]})
            self.assertEqual(self._observe_of(session, "a")["status"],
                             "running")
        finally:
            await self._finish(session, submission, hold_b, hold_after,
                               hold_main)

    async def test_referenced_arguments_recheck_sees_the_original(self):
        """Settling a referenced wait re-authorizes the original argument text."""
        rechecks = []
        phase = {"on": False}
        seen = {}

        def authorize(access):
            tool = access.get("tool") or {}
            if (phase["on"] and access.get("action") == "execute"
                    and tool.get("name") == "conversation_observe"):
                arguments = tool.get("arguments")
                rechecks.append(arguments)
                if arguments == seen.get("original"):
                    return False
            return True

        session, submission, hold_b, hold_after, hold_main, ids, originals = \
            await self._admit_oversized_wait(authorize)
        seen["original"] = originals["a"]
        try:
            waiting = self._child(session, "a")
            admitted = self._observe_of(session, "a")
            self.assertIn("argumentsRef", admitted["rawArguments"])
            phase["on"] = True
            allowed = observe._execute_allowed(session, waiting, admitted)
            kinds = [self._argument_kind(item, originals) for item in rechecks]
            self.assertIn("original-a", kinds, kinds)
            self.assertFalse(allowed)
            self.assertEqual(len(rechecks[0]), _OVERSIZE)
            rechecks.clear()
            self._commit_hidden(session, waiting)
            hold_b.set()
            await self._until(lambda: (
                (call := self._observe_of(session, "b")) is not None
                and call["status"] in ("failed", "running")))
            kinds = [self._argument_kind(item, originals) for item in rechecks]
            self.assertIn("original-a", kinds, kinds)
            self.assertNotIn("marker", ",".join(kinds))
            matched = [item for item in rechecks if item == originals["a"]]
            self.assertEqual(len(matched[0]), _OVERSIZE)
            blocked = self._observe_of(session, "b")
            self.assertEqual(blocked["status"], "failed")
            self.assertEqual(blocked["error"]["code"], "wait-deadlock")
            self.assertEqual(self._observe_of(session, "a")["status"],
                             "running")
            self.assertEqual(self._named_graph(session), {"A": ["B"]})
        finally:
            await self._finish(session, submission, hold_b, hold_after,
                               hold_main)

    async def test_missing_arguments_artifact_is_corrupt(self):
        """A missing arguments artifact fails closed; the marker is not used."""
        seen = []

        def authorize(access):
            tool = access.get("tool") or {}
            if access.get("action") == "execute":
                seen.append(tool.get("arguments"))
            return True

        session, submission, hold_b, hold_after, hold_main, ids, originals = \
            await self._admit_oversized_wait(authorize)
        try:
            call = self._observe_of(session, "a")
            marker = json.loads(call["rawArguments"])
            path = evidence.artifacts_dir(session) / (
                marker["argumentsRef"] + ".json")
            self.assertTrue(path.is_file())
            path.unlink()
            seen.clear()
            with self.assertRaises(ServiceError) as raised:
                wait_graph._edges(session)
            self.assertEqual(raised.exception.code, "corrupt-session")
            with self.assertRaises(ServiceError) as raised:
                observe._execute_allowed(
                    session, self._child(session, "a"), call)
            self.assertEqual(raised.exception.code, "corrupt-session")
            self.assertEqual(seen, [])
            self.assertNotEqual(call["rawArguments"], originals["a"])
        finally:
            await self._finish(session, submission, hold_b, hold_after,
                               hold_main)

    async def test_bad_marker_field_fails_admission(self):
        """A two-key marker with a bad field is corrupt, not every child.

        prepare rejects this shape, so a persisted copy is damaged data.
        Treating the missing conversationIds as omitted would wait for
        every direct child.
        """
        session, submission, hold_b, hold_after, hold_main, ids = \
            await self._admit_sibling_wait()
        try:
            admitted = self._observe_on(session, ids["b"])
            live = session._calls[admitted["callRef"]]
            self.assertEqual(self._named_graph(session), {"A": ["B"]})
            live["rawArguments"] = _BAD_MARKER
            from_wait = []
            real = state.children_of

            def spy(current, turn_id):
                found = real(current, turn_id)
                if any(frame.function == "_wait_targets"
                       for frame in inspect.stack()):
                    from_wait.append([
                        item.conversation.get("delegationKey")
                        for item in found])
                return found

            with mock.patch.object(state, "children_of", spy):
                hold_b.set()
                await self._until(lambda: (
                    self._child(session, "b").conversation.get("status")
                    == "failed"
                    or (call := self._observe_on(session, ids["a"]))
                    is not None and call.get("status") == "running"))
            child_b = self._child(session, "b").conversation
            observed = self._observe_on(session, ids["a"])
            observed_status = None if observed is None else observed["status"]
            self.assertEqual(
                (child_b.get("status"), child_b.get("code"), from_wait),
                ("failed", "corrupt-session", []))
            self.assertNotEqual(observed_status, "running", observed_status)
            self.assertNotEqual(live["rawArguments"], admitted["rawArguments"])
        finally:
            await self._finish(session, submission, hold_b, hold_after,
                               hold_main)

    async def test_bad_marker_field_fails_execute_recheck(self):
        """The same damaged marker is corrupt before execute is re-asked."""
        seen = []
        armed = {"on": False}

        def authorize(access):
            if armed["on"]:
                seen.append(access.get("action"))
            return True

        session, submission, hold_b, hold_after, hold_main, ids = \
            await self._admit_sibling_wait(authorize)
        try:
            admitted = self._observe_on(session, ids["b"])
            live = session._calls[admitted["callRef"]]
            saved = live["rawArguments"]
            live["rawArguments"] = _BAD_MARKER
            armed["on"] = True
            try:
                with self.assertRaises(ServiceError) as raised:
                    observe._execute_allowed(
                        session, self._child(session, "a"), live)
                self.assertEqual(raised.exception.code, "corrupt-session")
                self.assertEqual(raised.exception.status, 503)
                self.assertEqual(seen, [])
            finally:
                live["rawArguments"] = saved
                armed["on"] = False
        finally:
            await self._finish(session, submission, hold_b, hold_after,
                               hold_main)

    def _parent_observe(self, session):
        """The main turn's observe call, when that turn has admitted one."""
        turn_id = session._inputs["r1"]["turnId"]
        found = [call for call in self._records(session, "call:").values()
                 if call.get("name") == "conversation_observe"
                 and call.get("turnId") == turn_id]
        return found[-1] if found else None

    async def _admit_referenced_parent_wait(self):
        """Parent has admitted an oversized wait on B; A is only a sibling.

        B itself waits on C, so a restart can keep B working after C is
        closed. A has no admitted wait and becomes ``result-unknown``. The
        parent's direct children are therefore not the wait it admitted.
        """
        session_id = str(uuid4())
        originals = {}
        hold_a = asyncio.Event()
        hold_c = asyncio.Event()

        def observe_only_b(request):
            target = _created_ids(request)[0]
            raw, result = _oversized_observe(target)
            originals["raw"] = raw
            originals["b"] = target
            return result

        parent = Lane([
            create_call("b", material="role=b"),
            create_call("a", material="role=a"),
            observe_only_b])

        def children(request):
            blob = _blob(request)
            if "role=b" in blob:
                if not _answered(request):
                    return _now(create_call("c", material="role=c"))
                return _now(tool_result(("conversation_observe", json.dumps({
                    "conversationIds": [_created_ids(request)[-1]],
                    "wait": True}))))
            if "role=a" in blob:
                return _later(hold_a, lambda: text_result("never"))
            if "role=c" in blob:
                return _later(hold_c, lambda: text_result("never"))
            raise AssertionError("unexpected child: " + blob[:80])

        session = self._create(RouterProtocol(
            {PARENT_MARKER: parent, CHILD_MARKER: _Script(children)}),
            session_id=session_id)
        await session.submit(request_id="r1", content="go")
        await self._until(lambda: (
            (call := self._parent_observe(session)) is not None
            and call["status"] == "running"
            and "argumentsRef" in call.get("rawArguments", "")
            and (child := self._observe_of(session, "b")) is not None
            and child["status"] == "running"))
        admitted = self._parent_observe(session)
        self.assertEqual(len(originals["raw"]), _OVERSIZE)
        self.assertNotEqual(admitted["rawArguments"], originals["raw"])
        self.assertEqual(self._child(session, "b").conversation[
            "conversationId"], originals["b"])
        return session, session_id, originals, admitted

    async def test_old_record_fallback_restores_referenced_arguments(self):
        """An old running observe restores the marker before it is a wait."""
        session, submission, hold_b, hold_after, hold_main, ids, originals = \
            await self._admit_oversized_wait()
        try:
            admitted = self._observe_of(session, "a")
            self.assertEqual(
                observe._stored_wait(session, admitted)["conversationIds"],
                [ids["b"]])
            old = {key: value for key, value in admitted.items()
                   if key != "dispatchStarted"}
            old["prepared"] = None
            restored = observe._stored_wait(session, old)
            self.assertEqual(restored["conversationIds"], [ids["b"]])
            self.assertIs(restored["wait"], True)
            inline = dict(old, rawArguments=json.dumps({
                "conversationIds": [ids["b"]], "wait": True}))
            self.assertEqual(
                observe._stored_wait(session, inline)["conversationIds"],
                [ids["b"]])
            marker = json.loads(admitted["rawArguments"])
            path = evidence.artifacts_dir(session) / (
                marker["argumentsRef"] + ".json")
            path.unlink()
            with self.assertRaises(ServiceError) as raised:
                observe._stored_wait(session, old)
            self.assertEqual(raised.exception.code, "corrupt-session")
            self.assertNotEqual(old["rawArguments"], originals["a"])
        finally:
            await self._finish(session, submission, hold_b, hold_after,
                               hold_main)

    async def test_cold_resume_keeps_the_referenced_target(self):
        """A restarted oversized wait still watches B, not the marker object."""
        _session, session_id, originals, admitted = \
            await self._admit_referenced_parent_wait()
        b_id = originals["b"]
        await self.server.close()
        self.server = None
        hold_b = asyncio.Event()
        reached = {}

        def resumed_children(request):
            self.assertIn("role=b", _blob(request))
            reached["b"] = True
            return _later(hold_b, lambda: _end("b"))

        resumed_parent = Lane([text_result("done")])
        reopened = self._create(RouterProtocol(
            {PARENT_MARKER: resumed_parent,
             CHILD_MARKER: _Script(resumed_children)}),
            session_id=session_id)
        resolved = []
        real_resolve = observe.resolve_targets

        def spy(current, carrier, turn_id, prepared):
            if carrier is reopened:
                resolved.append(prepared.get("conversationIds"))
            return real_resolve(current, carrier, turn_id, prepared)

        with mock.patch.object(observe, "resolve_targets", spy):
            self.assertTrue(reopened.recover())
            replayed = await reopened.submit(request_id="r1", content="go")
            await self._until(lambda: reached.get("b") and resolved)
            self.assertEqual(resolved, [[b_id]])
            self.assertEqual(self._parent_observe(reopened)["status"],
                             "running")
            self.assertEqual(self._child(reopened, "b").conversation["status"],
                             "working")
            self.assertEqual(self._child(reopened, "a").conversation["status"],
                             "failed")
        hold_b.set()
        self.assertEqual(await replayed.wait(),
                         {"status": "completed", "output": "done"})
        observed = next(json.loads(message["content"])
                        for message in reopened.messages(limit=200)["messages"]
                        if message.get("role") == "tool"
                        and message.get("name") == "conversation_observe")
        self.assertEqual(observed["reason"], "completed")
        self.assertEqual([item["conversationId"] for item in observed["items"]],
                         [b_id])
        self.assertNotEqual(admitted["rawArguments"], originals["raw"])

    async def test_cold_resume_missing_artifact_is_corrupt(self):
        """Cold resume fails closed when the arguments artifact is gone."""
        _session, session_id, _originals, admitted = \
            await self._admit_referenced_parent_wait()
        marker = json.loads(admitted["rawArguments"])
        await self.server.close()
        self.server = None
        path = self.data_dir / "chat" / (session_id + ".artifacts") / (
            marker["argumentsRef"] + ".json")
        self.assertTrue(path.is_file())
        path.unlink()
        reopened = self._create(RouterProtocol(
            {PARENT_MARKER: Lane([text_result("done")]),
             CHILD_MARKER: _Script(lambda _request: _now(text_result("no")))}),
            session_id=session_id)
        self.assertTrue(reopened.recover())
        replayed = await reopened.submit(request_id="r1", content="go")
        self.assertEqual(await replayed.wait(),
                         {"status": "failed", "code": "corrupt-session"})
