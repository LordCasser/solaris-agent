"""Original content version belongs to the atomic session birth snapshot."""

import json
import unittest

from solaris_agent import (define_generation_channel,
                           define_interactive_channel, define_loop_channel,
                           define_workflow_channel)

from .fakes import PRINCIPAL
from . import test_read_sources_snapshot as sources


def unexpected(*_args):
    raise AssertionError("birth snapshot must not call business callbacks")


def channel(kind, version):
    if kind == "generation":
        return define_generation_channel(
            name="content", version=version, model="prov/text",
            instructions="Answer.", read_output=unexpected)
    if kind == "interactive":
        return define_interactive_channel(
            name="content", version=version, model="prov/text",
            instructions="Chat.", read_output=unexpected)
    factory = (define_loop_channel if kind == "loop"
               else define_workflow_channel)
    options = {"interval_ms": 3600000} if kind == "loop" else {}
    return factory(
        name="content", version=version, initial=unexpected,
        advance=unexpected, read_output=unexpected,
        execute={"configurations": {
            "direct": {"model": "prov/text", "instructions": "Answer."}}},
        **options)


class ContentVersionSnapshotTests(unittest.IsolatedAsyncioTestCase):
    # Reuse the real server/Journal lifecycle and rejection fixture.
    asyncSetUp = sources.ReadSourcesCreationTests.asyncSetUp
    asyncTearDown = sources.ReadSourcesCreationTests.asyncTearDown
    server = sources.ReadSourcesCreationTests.server
    create = sources.ReadSourcesCreationTests.create

    def assert_initial(self, session, expected):
        row = sources.ReadSourcesCreationTests.assert_initial(
            self, session, expected)
        record = next(change["value"] for change in row["changes"]
                      if change["id"] == "session")
        self.assertEqual(record["contentVersion"], session.channel.version)
        self.assertEqual(record["sessionId"], session.session_id)
        self.assertEqual(record["owner"], PRINCIPAL)
        return row

    async def test_all_kinds_keep_birth_version_on_hot_and_cold_reopen(self):
        for kind in ("generation", "interactive", "workflow", "loop"):
            with self.subTest(kind=kind):
                original = channel(kind, "original-version")
                server = self.server(original, [],
                                     directory=self.directory / kind)
                session = self.create(server, "content")
                self.assert_initial(session, {})
                path, session_id = session._journal.path, session.session_id
                before = path.read_bytes()
                replacement = channel(kind, "new-deployment-version")
                # Replace only the deployed definition, keeping the resolved
                # binding shape; a hot hit must return the original carrier.
                binding = server._bindings["content"]
                server._bindings["content"] = (replacement, *binding[1:])
                self.assertIs(self.create(server, "content", session_id),
                              session)
                self.assertEqual(path.read_bytes(), before)
                await server.close()
                cold = self.create(self.server(
                    replacement, [], directory=self.directory / kind),
                    "content", session_id)
                self.assertEqual(cold._journal.records["session"]
                                 ["contentVersion"], "original-version")
                self.assertEqual(cold._journal.seq, 1)
                self.assertEqual(path.read_bytes(), before)
                rows = [json.loads(line) for line in before.splitlines()]
                self.assertEqual(len(rows), 1)
        self.assertTrue(all(p.calls == 0 for p in self.protocols))

    async def test_missing_birth_version_is_not_backfilled(self):
        server = self.server(channel("generation", "old"), [])
        session = self.create(server, "content")
        legacy = dict(session._journal.records["session"])
        del legacy["contentVersion"]
        session._journal.append([{"id": "session", "value": legacy}])
        path, session_id = session._journal.path, session.session_id
        before = path.read_bytes()
        self.assertIs(self.create(server, "content", session_id), session)
        self.assertNotIn("contentVersion", session._journal.records["session"])
        await server.close()
        cold = self.create(self.server(channel("generation", "new"), []),
                           "content", session_id)
        self.assertNotIn("contentVersion", cold._journal.records["session"])
        self.assertEqual(path.read_bytes(), before)
        self.assertTrue(all(p.calls == 0 for p in self.protocols))

    async def test_real_journal_rejection_leaves_no_birth_version_or_identity(self):
        await sources.ReadSourcesCreationTests.\
            test_real_journal_size_rejection_is_zero_fact_and_retry_succeeds(self)
