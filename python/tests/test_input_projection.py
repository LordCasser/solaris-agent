"""Fixed-input pure projection, including snapshots from real drivers."""

import asyncio
import copy
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel)
from solaris_agent.core.surface import input_view

from .fakes import (FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER,
                    make_interactive_server)


def records(kind="generation"):
    return {"session": {"sessionId": "s", "channel": "ch", "kind": kind},
            "input:r": {"requestId": "r", "status": "accepted",
                        "content": "private", "origin": "private-origin"}}


def interactive():
    data = records("interactive")
    data["input:r"].update(turnId="main", branchId="b")
    data["turn:main"] = {"turnId": "main", "requestId": "r",
                         "status": "running"}
    data["input:steer"] = {"requestId": "steer", "status": "accepted",
                           "turnId": "main", "branchId": "b"}
    data["turn:child"] = {"turnId": "child", "requestId": "r",
                          "status": "completed", "output": "child-only"}
    return data


def answer(data, *, purpose="answer", status=None, **extra):
    data["request:q"] = {
        "requestRef": "q", "origin": "generation", "purpose": purpose,
        "owner": {"submissionId": "r"}, "messages": "private", **extra}
    if status is not None:
        data["attempt:q:1"] = {"requestRef": "q", "number": 1,
                               "status": status}


def project(data, *, request_id="r", live=False, **kwargs):
    return input_view(data, 17, request_id=request_id, content_version="original",
                      history_head="node-original", runtime={
                          "driving_inputs": ["r"] if live else []}, **kwargs)


class JsonTrap:
    def __deepcopy__(self, _memo):
        raise AssertionError("private material copied")

    def __iter__(self):
        raise AssertionError("private material traversed")


class MetadataRecord(dict):
    """Fail even on fetching a private body, before JSON copying can occur."""

    def __getitem__(self, key):
        if key in {"content", "messages", "saved", "current", "requests",
                   "investigations"}:
            raise AssertionError("private material read")
        return super().__getitem__(key)

    def get(self, key, default=None):
        if key in self:
            return self[key]
        return default


class InputProjectionTests(unittest.TestCase):
    def assert_error(self, data, code="corrupt-session", status=503, **kwargs):
        with self.assertRaises(ServiceError) as caught:
            input_view(data, kwargs.pop("commit_seq", 1),
                       request_id=kwargs.pop("request_id", "r"),
                       content_version=kwargs.pop("content_version", "v"),
                       history_head=kwargs.pop("history_head", "node"), **kwargs)
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    def test_unknown_checks_fixed_identity_but_does_not_require_head(self):
        data = records("interactive")
        self.assertIsNone(input_view(data, 1, request_id="unknown",
                                     content_version="v"))
        data["session"]["sessionId"] = None
        self.assert_error(data, request_id="unknown")

    def test_damaged_target_alias_value_and_binding_are_corrupt(self):
        cases = []
        for value in (None, [], {"requestId": "other"}):
            data = records()
            data["input:r"] = value
            cases.append(data)
        data = records()
        data["input:alias"] = data.pop("input:r")
        cases.append(data)
        for mutate in (
                lambda d: d.pop("turn:main"),
                lambda d: d["turn:main"].update(turnId="other"),
                lambda d: d["turn:main"].update(requestId="unknown"),
                lambda d: d["input:r"].update(turnId="child")):
            data = interactive()
            mutate(data)
            cases.append(data)
        for data in cases:
            with self.subTest(data=data):
                self.assert_error(data, request_id="steer" if "input:steer" in data
                                  else "r")

    def test_version_identity_and_interactive_head_are_not_repaired(self):
        for field, value in (("sessionId", ""), ("channel", 3), ("kind", None)):
            data = records()
            data["session"][field] = value
            self.assert_error(data)
        for value in (None, "", 4):
            self.assert_error(records(), content_version=value)
            self.assert_error(interactive(), history_head=value)
        self.assert_error(records(), commit_seq=True)

    def test_runtime_requires_only_plain_string_list(self):
        for runtime in ([], "r", {"driving_inputs": None},
                        {"driving_inputs": ("r",)},
                        {"driving_inputs": [False]},
                        {"driving_inputs": [""]}, {"active_turns": ["main"]}):
            with self.subTest(runtime=runtime):
                self.assert_error(records(), "invalid-input", 400,
                                  runtime=runtime)

    def test_shared_turn_uses_canonical_driver_without_child_substitution(self):
        data = interactive()
        view = project(data, request_id="steer", live=True)
        self.assertEqual((view["requestId"], view["turnId"], view["delivery"],
                          view["status"], view["progress"]),
                         ("steer", "main", "included", "working",
                          {"phase": "conversation"}))
        view = input_view(data, 1, request_id="steer", content_version="v",
                          history_head="n", runtime={"driving_inputs": ["steer"]})
        self.assertEqual(view["status"], "blocked")
        data["turn:main"].update(status="completed", output={"answer": [1]})
        for rid in ("r", "steer"):
            view = project(data, request_id=rid, live=True)
            self.assertEqual((view["status"], view["output"]),
                             ("completed", {"answer": [1]}))
            self.assertFalse(view["cancelRequested"])

    def test_queued_steer_and_discard_keep_delivery_without_next_step(self):
        data = interactive()
        data["input:pending"] = {"requestId": "pending", "status": "queued",
                                 "delivery": "next-step", "branchId": "b"}
        for live in (False, True):
            view = project(data, request_id="pending", live=live)
            self.assertEqual((view["status"], view["delivery"], view["progress"]),
                             ("accepted", "queued", {"phase": "queued"}))
            self.assertNotIn("turnId", view)
        data["input:pending"].update(status="discarded", code="cancelled")
        view = project(data, request_id="pending", live=True)
        self.assertEqual((view["status"], view["delivery"], view["error"]),
                         ("discarded", "discarded",
                          {"code": "cancelled", "message": "cancelled"}))

    def test_terminal_and_blocked_win_over_runtime(self):
        for bound in (False, True):
            for state in ("completed", "failed", "cancelled", "discarded", "blocked"):
                data = interactive() if bound else records()
                source = data["turn:main"] if bound else data["input:r"]
                source.update(status=state, output={"answer": 1}, code="original",
                              message="reason", details={"allowed": [1]})
                view = project(data, live=True)
                self.assertEqual((view["status"], view["progress"]["phase"]),
                                 (state, state))
                self.assertEqual("output" in view, state == "completed")
                self.assertEqual("error" in view,
                                 state in ("failed", "discarded", "blocked"))
                self.assertEqual(view["cancelRequested"], state == "cancelled")
                if "error" in view:
                    self.assertEqual(view["error"]["message"], "reason")
                    view["error"]["details"]["allowed"].append(2)
                    self.assertEqual(source["details"], {"allowed": [1]})
        data = records()
        data["input:r"]["status"] = "blocked"
        self.assertNotIn("error", project(data, live=True))

    def test_cold_open_stays_blocked_and_never_invents_deadline(self):
        for kind in ("generation", "interactive", "workflow", "loop"):
            data = interactive() if kind == "interactive" else records(kind)
            data["input:r"]["deadlineAt"] = "1900-01-01T00:00:00Z"
            before = copy.deepcopy(data)
            view = project(data)
            self.assertEqual((view["status"], view["progress"]),
                             ("blocked", {"phase": "blocked"}))
            self.assertFalse(view["cancelRequested"])
            self.assertEqual(data, before)

    def test_generation_attempt_phases_and_real_succeeded_record_shape(self):
        data = records()
        self.assertEqual(project(data, live=True)["progress"], {"phase": "accepted"})
        answer(data)
        self.assertEqual(project(data, live=True)["status"], "accepted")
        for state in ("pending", "failed", "succeeded"):
            answer(data, status=state)
            self.assertEqual(project(data, live=True)["progress"],
                             {"phase": "generating"})
        data["attempt:q:1"].update(text="protocol answer", stop="stop")
        view = project(data, live=True)
        self.assertEqual((view["status"], view["progress"]),
                         ("working", {"phase": "validating"}))
        self.assertNotIn("output", view)
        data["attempt:q:1"]["status"] = "failed"
        self.assertEqual(project(data, live=True)["progress"]["phase"], "generating")
        data["request:q"]["result"] = {"text": "accepted", "stop": "stop"}
        self.assertEqual(project(data, live=True)["progress"]["phase"], "validating")

    def test_summary_and_other_owner_cannot_mark_generation_validating(self):
        data = records()
        answer(data, purpose="summary", status="succeeded",
               result={"text": "summary", "stop": "stop"})
        self.assertEqual(project(data, live=True)["progress"]["phase"], "accepted")
        data["request:q"].update(purpose="answer", owner={"submissionId": "other"})
        self.assertEqual(project(data, live=True)["progress"]["phase"], "accepted")
        data["request:q"]["owner"] = {"submissionId": "r", "turnId": "child"}
        self.assertEqual(project(data, live=True)["progress"]["phase"], "accepted")

    def test_attempt_authority_and_retry_use_latest_identity(self):
        data = records()
        answer(data, status="succeeded")
        data["attempt:q:1"].update(text="answer", stop="stop")
        data["attempt:q"] = {"number": 1, "status": "pending"}
        self.assertEqual(project(data, live=True)["progress"]["phase"], "validating")
        data["attempt:q:2"] = {"number": 2, "status": "pending"}
        self.assertEqual(project(data, live=True)["progress"]["phase"], "generating")
        data["attempt:q:2"]["number"] = 3
        self.assert_error(data, runtime={"driving_inputs": ["r"]})
        data.pop("attempt:q:2")
        data["attempt:q"] = {"number": 1, "status": "failed"}
        self.assert_error(data, runtime={"driving_inputs": ["r"]})

    def test_workflow_details_clone_including_falsey_values_and_no_guessing(self):
        for kind in ("workflow", "loop"):
            for details in (None, False, 0, {"steps": [1]}):
                workflow = {"progress": details, "saved": JsonTrap(),
                            "requests": JsonTrap(), "investigations": JsonTrap()}
                view = project(records(kind), live=True, workflow=workflow)
                self.assertEqual((view["status"], view["progress"]),
                                 ("working", {"phase": "workflow", "details": details}))
                if isinstance(details, dict):
                    view["progress"]["details"]["steps"].append(2)
                    self.assertEqual(details, {"steps": [1]})
            view = project(records(kind), workflow={"saved": {"steps": [1]}})
            self.assertEqual(view["progress"], {"phase": "blocked"})
            for field in ("turnId", "delivery", "origin"):
                self.assertNotIn(field, view)

    def test_stop_only_matches_input_or_canonical_and_not_later_unrelated(self):
        data = interactive()
        for stop_id, expected in (("later", False), ("r", True), ("steer", True)):
            data["stop"] = {"status": "cancelled", "requestId": stop_id}
            self.assertEqual(project(data, request_id="steer")["cancelRequested"],
                             expected)
        data["turn:main"].update(status="completed", output="done")
        data["stop"] = {"status": "cancelled", "requestId": "later"}
        self.assertFalse(project(data, request_id="steer")["cancelRequested"])
        data["turn:main"]["status"] = "cancelled"
        self.assertTrue(project(data, request_id="steer")["cancelRequested"])

    def test_private_bodies_and_candidates_are_not_read_or_copied(self):
        data = records("workflow")
        data["input:r"]["content"] = JsonTrap()
        data["input:r"] = MetadataRecord(data["input:r"])
        data["private:body"] = JsonTrap()
        workflow = MetadataRecord({"saved": JsonTrap(), "current": JsonTrap(),
                                   "requests": JsonTrap(), "investigations": JsonTrap(),
                                   "progress": {"step": 1}})
        view = project(data, live=True, workflow=workflow)
        self.assertEqual(set(view), {"sessionId", "requestId", "commitSeq",
                                     "contentVersion", "status", "cancelRequested",
                                     "progress"})
        data = records()
        data["input:r"]["content"] = JsonTrap()
        answer(data, status="succeeded", messages=JsonTrap())
        data["input:r"] = MetadataRecord(data["input:r"])
        data["request:q"] = MetadataRecord(data["request:q"])
        data["attempt:q:1"].update(text="answer", stop="stop", private=JsonTrap())
        self.assertEqual(project(data, live=True)["progress"], {"phase": "validating"})


class TwoStepProtocol(PendingProtocol):
    """Hold the original step, then hold its real post-steer step."""

    def __init__(self):
        super().__init__()
        self.second_started = asyncio.Event()
        self.second_release = asyncio.Event()

    async def _stream(self):
        if self.calls == 1:
            self.started.set()
            await self.release.wait()
        else:
            self.second_started.set()
            await self.second_release.wait()
        yield {"type": "result", "text": "answer", "stop": "stop"}


class RealInputSnapshotTests(unittest.IsolatedAsyncioTestCase):
    async def test_generation_read_output_window_and_terminal_snapshot(self):
        with tempfile.TemporaryDirectory(prefix="input-projection-") as directory:
            holder = {}
            observed = []

            def read_output(text, _content):
                session = holder["session"]
                seq = session._journal.seq
                fixed = session._journal.snapshot(until_seq=seq)
                view = input_view(fixed, seq, request_id="r", content_version="v1",
                                  runtime={"driving_inputs": ["r"]})
                observed.append(view)
                return {"text": text.upper()}

            channel = define_generation_channel(
                name="gen", version="v1", model="prov/text", instructions="Answer",
                read_output=read_output)
            server = create_agent_server(
                data_dir=Path(directory), channels=[channel], providers=[PROVIDER],
                authorize=lambda _access: True,
                resolve_credential=lambda _principal, _ref: "secret",
                protocol=FakeProtocol())
            try:
                session = server.create_session(channel="gen", session_id=str(uuid4()),
                                                principal=PRINCIPAL)
                holder["session"] = session
                result = await (await session.submit(request_id="r", content="hi")).wait()
                self.assertEqual(observed[0]["progress"], {"phase": "validating"})
                self.assertEqual(observed[0]["status"], "working")
                self.assertNotIn("output", observed[0])
                seq = session._journal.seq
                view = input_view(session._journal.snapshot(until_seq=seq), seq,
                                  request_id="r", content_version="v1")
                self.assertEqual((view["status"], view["output"]),
                                 (result["status"], result["output"]))
            finally:
                await server.close()

    async def test_interactive_real_pending_queue_shared_turn_and_cancel(self):
        with tempfile.TemporaryDirectory(prefix="input-projection-") as directory:
            protocol = TwoStepProtocol()
            server = make_interactive_server(Path(directory), protocol)
            try:
                session = server.create_session(channel="chat", session_id=str(uuid4()),
                                                principal=PRINCIPAL)
                submission = await session.submit(request_id="r", content="hi")
                await asyncio.wait_for(protocol.started.wait(), 2)
                await session.submit(request_id="steer", content="more", mode="steer")
                seq = session._journal.seq
                fixed = session._journal.snapshot(until_seq=seq)
                view = input_view(fixed, seq, request_id="r", content_version="1",
                                  history_head="fixed-node",
                                  runtime={"driving_inputs": ["r"]})
                self.assertEqual((view["status"], view["delivery"], view["progress"]),
                                 ("working", "included", {"phase": "conversation"}))
                pending = input_view(fixed, seq, request_id="steer", content_version="1",
                                     history_head="steer-admission")
                self.assertEqual((pending["delivery"], pending["progress"]["phase"]),
                                 ("queued", "queued"))
                self.assertEqual(input_view(fixed, seq, request_id="r", content_version="1",
                                           history_head="fixed-node")["status"], "blocked")
                await session.submit(request_id="queued", content="next")
                protocol.release.set()
                await asyncio.wait_for(protocol.second_started.wait(), 2)
                seq = session._journal.seq
                fixed = session._journal.snapshot(until_seq=seq)
                shared = input_view(fixed, seq, request_id="steer", content_version="1",
                                    history_head="shared-node",
                                    runtime={"driving_inputs": ["r"]})
                self.assertEqual((shared["requestId"], shared["turnId"],
                                  shared["delivery"], shared["progress"]["phase"]),
                                 ("steer", view["turnId"], "included", "conversation"))
                await session.cancel()
                self.assertEqual((await submission.wait())["status"], "cancelled")
                seq = session._journal.seq
                fixed = session._journal.snapshot(until_seq=seq)
                final = input_view(fixed, seq, request_id="r", content_version="1",
                                   history_head="terminal-node")
                self.assertEqual((final["status"], final["cancelRequested"]),
                                 ("cancelled", True))
                shared_final = input_view(fixed, seq, request_id="steer", content_version="1",
                                          history_head="terminal-node")
                self.assertEqual((shared_final["status"], shared_final["cancelRequested"]),
                                 ("cancelled", True))
                discarded = input_view(fixed, seq, request_id="queued", content_version="1",
                                       history_head="discard-node")
                self.assertEqual((discarded["status"], discarded["delivery"]),
                                 ("discarded", "discarded"))
            finally:
                await server.close()
