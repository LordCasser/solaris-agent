"""Pure response projection; real adoption supplies one fixed Journal snapshot."""

import copy
import tempfile
import unittest
from pathlib import Path

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel)
from solaris_agent.core.surface import response_view

from .fakes import PRINCIPAL, PROVIDER
from .test_workflow import ScriptProtocol


def records():
    return {
        "session": {"sessionId": "session", "channel": "channel"},
        "input:input": {"requestId": "input"},
        "request:original": {
            "model": "provider/original",
            "owner": {"submissionId": "input", "turnId": None,
                      "conversationKey": None},
            "result": {"text": "ab", "stop": "stop", "blocks": [
                {"type": "reasoning", "text": "first"},
                {"type": "text", "text": ""},
                {"type": "text", "text": "a"},
                {"type": "text", "text": "b"},
                {"type": "reasoning", "text": "last"}]}}}


class Unreadable(dict):
    def get(self, *args):
        raise AssertionError("unrelated body was accessed")

    def __iter__(self):
        raise AssertionError("unrelated body was iterated")


class ResponseViewTests(unittest.TestCase):
    def assert_error(self, data, code="corrupt-session", status=503,
                     ref="original"):
        with self.assertRaises(ServiceError) as caught:
            response_view(data, 17, ref)
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    def test_exact_response_preserves_blocks_and_copies_each_entry(self):
        data = records()
        before = copy.deepcopy(data)
        view = response_view(data, 17, "original")
        self.assertEqual(view, {"sessionId": "session", "requestRef": "original",
                               "commitSeq": 17, "model": "provider/original",
                               **data["request:original"]["result"]})
        view["blocks"][0]["text"] = "changed"
        view["blocks"].append({"type": "text", "text": "later"})
        self.assertEqual(data, before)
        for stop in ("stop", "tools", "length"):
            data["request:original"]["result"] = {
                "text": "", "stop": stop, "blocks": []}
            self.assertEqual(response_view(data, 18, "original")["blocks"], [])

    def test_missing_null_result_and_unknown_never_borrow_attempt_or_preview(self):
        for absent in (True, False):
            data = records()
            if absent:
                del data["request:original"]["result"]
            else:
                data["request:original"]["result"] = None
            data["attempt:original:1"] = Unreadable(text="complete", blocks=[])
            data["partials"] = Unreadable(text="preview")
            self.assert_error(data, "response-not-found", 404)
            self.assert_error(data, "response-not-found", 404, ref="unknown")

    def test_budget_history_payload_and_attempt_are_not_response_inputs(self):
        data = records()
        request = data["request:original"]
        for field in ("contextBudget", "maxOutputTokens", "historySource",
                      "messages"):
            request[field] = Unreadable(broken=True)
        data["attempt:original:1"] = Unreadable(broken=True)
        self.assertEqual(response_view(data, 17, "original")["text"], "ab")

    def test_canonical_damage_is_refused_without_legacy_synthesis(self):
        valid = records()["request:original"]["result"]
        bad_results = [False, [], "body", {},
                       {"text": "ab", "stop": "stop"},
                       {**valid, "extra": None},
                       {**valid, "text": None},
                       {**valid, "stop": None},
                       {**valid, "stop": []},
                       {**valid, "stop": "cancelled"},
                       {**valid, "blocks": ()},
                       {**valid, "blocks": [None]},
                       {**valid, "blocks": [{"type": "text"}]},
                       {**valid, "blocks": [{"type": "tool", "text": "ab"}]},
                       {**valid, "blocks": [{"type": [], "text": "ab"}]},
                       {**valid, "blocks": [{"type": "text", "text": 1}]},
                       {**valid, "blocks": [{"type": "text", "text": "ab",
                                             "extra": True}]},
                       {**valid, "blocks": [{"type": "reasoning", "text": "ab"}]},
                       {**valid, "blocks": [{"type": "text", "text": "ba"}]}]
        for result in bad_results:
            with self.subTest(result=result):
                data = records()
                data["request:original"]["result"] = result
                self.assert_error(data)

    def test_selected_identity_model_and_owner_closure_damage(self):
        for field, value in (("model", ""), ("model", None),
                             ("model", 1), ("requestRef", "other"),
                             ("owner", None), ("summaryFor", "missing")):
            with self.subTest(field=field, value=value):
                data = records()
                data["request:original"][field] = value
                self.assert_error(data)
        for key, value in (("session", None), ("input:input", None),
                           ("input:input", {"requestId": "other"})):
            data = records()
            data[key] = value
            self.assert_error(data)

    def test_turn_conversation_and_summary_keep_original_owner(self):
        data = records()
        owner = {"submissionId": "input", "turnId": "turn",
                 "conversationKey": "conversation:main"}
        data["input:input"]["turnId"] = "turn"
        data["turn:turn"] = {"turnId": "turn", "requestId": "input"}
        data["conversation:main"] = {"key": "conversation:main",
                                      "conversationId": "recovered-id",
                                      "turnId": "turn"}
        data["request:original"]["owner"] = owner
        data["request:summary"] = {
            **copy.deepcopy(data["request:original"]), "summaryFor": "original"}
        self.assertEqual(response_view(data, 17, "summary")["requestRef"], "summary")
        for key, field, value in (("turn:turn", "requestId", "other"),
                                  ("conversation:main", "key", "other"),
                                  ("request:summary", "owner", {
                                      **owner, "submissionId": "other"}),
                                  ("request:original", "summaryFor", "summary")):
            broken = copy.deepcopy(data)
            broken[key][field] = value
            self.assert_error(broken, ref="summary")


class AdoptedResponseViewTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_adopted_generation_snapshot_mixed_blocks(self):
        blocks = [{"type": "reasoning", "text": "想🙂"},
                  {"type": "text", "text": ""},
                  {"type": "text", "text": "a"},
                  {"type": "text", "text": "β"},
                  {"type": "reasoning", "text": "end"}]
        event = {"type": "result", "text": "aβ", "stop": "stop",
                 "blocks": blocks}
        with tempfile.TemporaryDirectory(prefix="solaris-response-view-") as root:
            server = create_agent_server(
                data_dir=Path(root), channels=[define_generation_channel(
                    name="flow", version="1", model="prov/text",
                    instructions="Host.")], providers=[PROVIDER],
                protocol=ScriptProtocol([event]), authorize=lambda _: True,
                resolve_credential=lambda *_: "secret")
            try:
                session = server.create_session(channel="flow", principal=PRINCIPAL,
                                                session_id="00000000-0000-4000-8000-000000000001")
                self.assertEqual(await (await session.submit(
                    request_id="input", content="go")).wait(),
                    {"status": "completed", "output": "aβ"})
                seq = session._journal.seq
                fixed = copy.deepcopy(session._journal.snapshot(until_seq=seq))
                [ref] = [key.removeprefix("request:") for key in fixed
                         if key.startswith("request:")]
                before = copy.deepcopy(fixed)
                self.assertEqual(response_view(fixed, seq, ref), {
                    "sessionId": session.session_id, "requestRef": ref,
                    "commitSeq": seq, "model": "prov/text", "text": "aβ",
                    "stop": "stop", "blocks": blocks})
                self.assertEqual(fixed, before)
            finally:
                await server.close()
