"""Missing prompt assets fail closed; restoring the file works again.

Generation reads ``baseline.md`` on each fence assembly. The summary
instruction is bound when ``compaction`` is imported, so a missing
``summary.md`` fails that import and is not observed again afterwards.
The package copy is private to this test.
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

_PACKAGE = Path(__file__).resolve().parents[1] / "src" / "solaris_agent"

_IMPORT_WORKER = textwrap.dedent("""
    import json
    import sys

    try:
        import solaris_agent
    except FileNotFoundError as error:
        json.dump({
            "type": "FileNotFoundError",
            "errno": error.errno,
            "filename": error.filename,
        }, sys.stdout)
    else:
        json.dump({"imported": True}, sys.stdout)
        sys.exit(1)
""")

_RUNTIME_WORKER = textwrap.dedent("""
    import asyncio
    import json
    import sys
    import tempfile
    from pathlib import Path
    from uuid import uuid4

    import solaris_agent
    from solaris_agent.core.context.compaction import (
        SUMMARY_INSTRUCTIONS, summary_input)
    from solaris_agent.core.context.messages import (
        build_generation_messages, load_fence)
    from solaris_agent.errors import ServiceError

    ROOT = Path(solaris_agent.__file__).resolve().parent
    BASELINE = ROOT / "core" / "prompts" / "foundation" / "baseline.md"
    SUMMARY = ROOT / "core" / "prompts" / "compaction" / "summary.md"
    PROVIDER = {
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{
            "id": "text", "contextTokens": 8192, "maxOutputTokens": 512,
        }],
    }


    class Protocol:
        def __init__(self):
            self.calls = 0
            self.system = None
            self.user = None

        def stream(self, request):
            self.calls += 1
            messages = request["payload"]["messages"]
            self.system = messages[0]["content"]
            self.user = messages[-1]["content"]

            async def _stream():
                yield {"type": "result", "text": "answer", "stop": "stop"}

            return _stream()


    def missing(error):
        return {
            "type": type(error).__name__,
            "errno": getattr(error, "errno", None),
            "isService": isinstance(error, ServiceError),
            "code": getattr(error, "code", None),
        }


    def journal(data, session):
        path = data / "gen" / (session.session_id + ".jsonl")
        lines = [json.loads(line) for line in path.read_text().splitlines()]
        return [{
            "seq": line["seq"],
            "ids": [change["id"] for change in line["changes"]],
            "values": [change["value"] for change in line["changes"]],
        } for line in lines]


    async def drive(content):
        data = Path(tempfile.mkdtemp(prefix="solaris-prompt-data-"))
        protocol = Protocol()
        channel = solaris_agent.define_generation_channel(
            name="gen", version="1", model="prov/text",
            instructions="Answer briefly.",
            sampling={"maxOutputTokens": 256},
            read_output=lambda text, echoed: {"text": text, "echoed": echoed})
        server = solaris_agent.create_agent_server(
            data_dir=data, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        try:
            session = server.create_session(
                channel="gen", session_id=str(uuid4()),
                principal={"namespace": "test", "id": "alice"})
            waited = await (await session.submit(
                request_id="r1", content=content)).wait()
            return {
                "wait": waited,
                "calls": protocol.calls,
                "system": protocol.system,
                "user": protocol.user,
                "journal": journal(data, session),
            }
        finally:
            await server.close()


    async def main():
        report = {}
        bound = SUMMARY_INSTRUCTIONS
        on_disk = SUMMARY.read_text(encoding="utf-8").strip()
        report["summaryBound"] = bound == on_disk and bound.startswith(
            "<summary_task>")
        present = await drive("hello-present")
        report["present"] = present
        report["fenceHead"] = load_fence()[:24]
        hidden_baseline = BASELINE.with_name("baseline.md.missing")
        BASELINE.rename(hidden_baseline)
        try:
            try:
                load_fence()
                report["fence"] = {"ok": True}
            except Exception as error:
                report["fence"] = missing(error)
            try:
                build_generation_messages("Answer briefly.", "hello")
                report["build"] = {"ok": True}
            except Exception as error:
                report["build"] = missing(error)
            report["failed"] = await drive("hello-missing")
        finally:
            hidden_baseline.rename(BASELINE)
        report["restoredFence"] = load_fence()
        report["restored"] = await drive("hello-restored")
        hidden_summary = SUMMARY.with_name("summary.md.missing")
        SUMMARY.rename(hidden_summary)
        try:
            body = summary_input([], "conv", dict(_SPAN))
            report["summaryAfterDelete"] = {
                "same": body["messages"][0]["content"] == bound,
                "head": body["messages"][0]["content"][:24],
            }
        except Exception as error:
            report["summaryAfterDelete"] = missing(error)
        finally:
            hidden_summary.rename(SUMMARY)
        report["summaryRestored"] = (
            summary_input([], "conv", dict(_SPAN))["messages"][0]["content"]
            == bound)
        json.dump(report, sys.stdout)


    _SPAN = {"historyId": "conv", "from": 0, "to": 1}
    asyncio.run(main())
""")


def _run(root, script):
    """Execute one worker against the copied package and return its JSON."""
    path = root / "_worker.py"
    path.write_text(script, encoding="utf-8")
    env = os.environ.copy()
    env["PYTHONPATH"] = str(root)
    completed = subprocess.run(
        [sys.executable, str(path)], cwd=root, env=env,
        capture_output=True, text=True, check=False)
    if completed.returncode != 0:
        raise AssertionError(completed.stderr or completed.stdout)
    return json.loads(completed.stdout)


def _assert_failed_journal(lines):
    """Admission plus the crash terminal, and no frozen model request."""
    assert [line["seq"] for line in lines] == [1, 2, 3]
    assert lines[0]["ids"] == ["session", "binding"]
    assert lines[1]["ids"] == ["input:r1"]
    assert lines[1]["values"][0]["status"] == "accepted"
    assert "code" not in lines[1]["values"][0]
    assert lines[2]["ids"] == ["input:r1"]
    assert lines[2]["values"][0]["status"] == "failed"
    assert lines[2]["values"][0]["code"] == "internal-error"
    ids = [item for line in lines for item in line["ids"]]
    assert not any(item.startswith("request:") or item.startswith("attempt:")
                   for item in ids)


class PromptAssetTests(unittest.TestCase):
    def test_missing_assets_fail_closed_and_work_again_once_restored(self):
        root = Path(tempfile.mkdtemp(prefix="solaris-prompt-assets-"))
        self.addCleanup(shutil.rmtree, root, True)
        shutil.copytree(_PACKAGE, root / "solaris_agent")
        summary = (root / "solaris_agent" / "core" / "prompts"
                   / "compaction" / "summary.md")
        baseline = (root / "solaris_agent" / "core" / "prompts"
                    / "foundation" / "baseline.md")

        runtime = _run(root, _RUNTIME_WORKER)
        self.assertTrue(runtime["summaryBound"])
        self.assertEqual(runtime["present"]["wait"], {
            "status": "completed",
            "output": {"text": "answer", "echoed": "hello-present"},
        })
        self.assertEqual(runtime["present"]["calls"], 1)
        self.assertTrue(runtime["present"]["system"].startswith(
            "<baseline_conduct>"))
        self.assertIn("Answer briefly.", runtime["present"]["system"])
        self.assertEqual(runtime["present"]["user"], "hello-present")
        self.assertEqual(runtime["fence"], {
            "type": "FileNotFoundError", "errno": 2,
            "isService": False, "code": None,
        })
        self.assertEqual(runtime["build"], runtime["fence"])
        failed = runtime["failed"]
        self.assertEqual(failed["wait"], {
            "status": "failed", "code": "internal-error",
        })
        self.assertEqual(failed["calls"], 0)
        self.assertIsNone(failed["system"])
        _assert_failed_journal(failed["journal"])
        self.assertTrue(runtime["restoredFence"].startswith(
            "<baseline_conduct>"))
        self.assertEqual(runtime["restored"]["wait"], {
            "status": "completed",
            "output": {"text": "answer", "echoed": "hello-restored"},
        })
        self.assertEqual(runtime["restored"]["calls"], 1)
        self.assertTrue(runtime["restored"]["system"].startswith(
            runtime["restoredFence"]))
        self.assertEqual(runtime["restored"]["user"], "hello-restored")
        # The summary text is already bound. Removing the file after import
        # does not fail a later summary request and writes nothing.
        self.assertEqual(runtime["summaryAfterDelete"], {
            "same": True, "head": "<summary_task>\nSummarize",
        })
        self.assertTrue(runtime["summaryRestored"])

        hidden = summary.with_name("summary.md.missing")
        summary.rename(hidden)
        try:
            marker = root / "no-journal"
            imported = _run(root, _IMPORT_WORKER)
        finally:
            hidden.rename(summary)
        self.assertEqual(imported["type"], "FileNotFoundError")
        self.assertEqual(imported["errno"], 2)
        self.assertEqual(
            os.path.realpath(imported["filename"]), os.path.realpath(summary))
        self.assertFalse(marker.exists())
        self.assertTrue(baseline.is_file())
        again = _run(root, _RUNTIME_WORKER)
        self.assertTrue(again["summaryBound"])
        self.assertEqual(again["present"]["wait"]["status"], "completed")
        self.assertEqual(again["present"]["calls"], 1)
