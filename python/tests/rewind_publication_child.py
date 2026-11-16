"""Crash child for rewind same-generation publication. Not a test module."""

import os
import signal
import sys

from solaris_agent import create_agent_server, define_workflow_channel
from solaris_agent.storage.journal import Journal

CHANNEL = "flow"
OPERATION_ID = "rewind-op"
PRINCIPAL = {"namespace": "test", "id": "alice"}
PROVIDER = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
}

WIDE_PROVIDER = {
    **PROVIDER,
    "models": [{
        **PROVIDER["models"][0],
        "contextTokens": 2_000_000,
        "maxOutputTokens": 100_000,
    }],
}


class IdleProtocol:
    def stream(self, _request):
        raise AssertionError("rewind publication child must not stream")


def rewind_server(data_dir, protocol=None):
    """The workflow shape both processes open."""
    async def advance(progress, ctx):
        if "1" not in progress.get("saved", {}):
            await ctx.request("cut", "sample")
            ctx.save("cut")
        else:
            await ctx.request("a4", "sample")
            ctx.finish("done")

    channel = define_workflow_channel(
        name=CHANNEL, version="1",
        execute={"configurations": {
            "sample": {"model": "prov/text", "instructions": "Answer."},
        }},
        initial=lambda _content: {}, advance=advance)
    return create_agent_server(
        data_dir=data_dir, channels=[channel], providers=[WIDE_PROVIDER],
        protocol=protocol or IdleProtocol(), authorize=lambda _access: True,
        resolve_credential=lambda _principal, _ref: "secret")


def main(argv) -> int:
    if os.environ.get("SOLARIS_REWIND_PUBLICATION_CHILD") != "1":
        return 0
    if len(argv) != 3:
        sys.stderr.write("rewind publication child expected data dir, session, crash point\n")
        return 9
    data_dir, session_id, crash_point = argv
    if crash_point not in ("journal-fsynced", "manifest-renamed"):
        sys.stderr.write(f"unknown crash point: {crash_point}\n")
        return 9
    server = rewind_server(data_dir)
    session = server.open_session(channel=CHANNEL, session_id=session_id, principal=PRINCIPAL)
    page = session.safe_points()
    point = next((item for item in page["items"] if item.get("kind") == "workflow-checkpoint"), None)
    if page["branch"] is None or point is None:
        sys.stderr.write("rewind child found no checkpoint\n")
        return 9
    original = Journal._publish_derived
    if crash_point == "journal-fsynced":
        def kill_at_entry(_self):
            os.kill(os.getpid(), signal.SIGKILL)
        Journal._publish_derived = kill_at_entry
    else:
        def kill_after(self):
            original(self)
            os.kill(os.getpid(), signal.SIGKILL)
        Journal._publish_derived = kill_after
    session.rewind(operation_id=OPERATION_ID, point_id=point["pointId"], expected_head=page["branch"])
    sys.stderr.write("rewind publication child did not crash\n")
    return 9


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
