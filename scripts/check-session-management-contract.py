#!/usr/bin/env python3
"""Verify metadata persistence and deletion through the three native HTTP hosts."""
import argparse
import importlib.util
from pathlib import Path
import uuid

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("timeline_contract", ROOT / "scripts/check-timeline-contract.py")
timeline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(timeline)
base = timeline.base


def check(language):
    with timeline.fixture(language) as (service, provider):
        client = timeline.Client(service)
        collection = "/channels/chat/sessions"
        path = collection + "/" + str(uuid.uuid4())
        metadata = {"war_room_session_id": "shared-business-id", "nested": {"label": "会话", "values": [1, True, None]}}
        view = client.call("PUT", path, 201, {"metadata": metadata})
        assert view["metadata"] == metadata
        assert client.call("PUT", path, 200, {"metadata": {"replacement": True}})["metadata"] == metadata
        assert client.call("GET", path)["metadata"] == metadata
        other = collection + "/" + str(uuid.uuid4())
        assert client.call("PUT", other, 201, {"metadata": metadata})["metadata"] == metadata
        empty, empty_view = client.create()
        assert "metadata" not in empty_view
        for invalid in (None, [], "value", 17):
            timeline.assert_error(client.call("PUT", collection + "/" + str(uuid.uuid4()), 400, {"metadata": invalid}), "invalid-metadata")
        saved = {item["sessionId"]: item for item in client.call("GET", collection)["items"]}
        assert saved[path.rsplit("/", 1)[1]]["metadata"] == metadata
        assert len(saved) == 3 and len(provider.calls) == 0
        service.stop(crash=True)
        service.start()
        assert client.call("GET", path)["metadata"] == metadata and len(provider.calls) == 0

        assert client.call("DELETE", empty, 204) is None
        for suffix in ("", "/inputs", "/activity"):
            timeline.assert_error(client.call("GET", empty + suffix, 404), "session-not-found")
        timeline.assert_error(client.call("DELETE", empty, 404), "session-not-found")
        assert all(item["sessionId"] != empty.rsplit("/", 1)[1] for item in client.call("GET", collection)["items"])
        service.stop(crash=True)
        service.start()
        timeline.assert_error(client.call("GET", empty, 404), "session-not-found")
        recreated = client.call("PUT", empty, 201, {"metadata": {"new": True}})
        assert recreated["metadata"] == {"new": True} and client.call("GET", empty + "/inputs")["items"] == []

        # Complete this work while the host still explicitly recovers at startup.
        other_view = client.call("GET", other)
        client.submit(other, "old", "completed-old", other_view["branch"]["branchId"])
        assert client.terminal(other, "old")["status"] == "completed"
        client.idle(other)

        branch = client.call("GET", path)["branch"]["branchId"]
        client.submit(path, "active", "held", branch)
        base.eventually(lambda: provider.matching(lambda payload: timeline.last_user(payload) == "held"), bool, "held input")
        client.submit(path, "queued", "queued", branch)
        before = client.call("GET", path)
        timeline.assert_error(client.call("DELETE", path, 409), "session-busy")
        after = client.call("GET", path)
        assert before["commitSeq"] == after["commitSeq"] and not after["cancelRequested"]
        assert client.call("GET", path + "/inputs/queued")["delivery"] == "queued"
        assert not provider.matching(lambda payload: timeline.last_user(payload) == "queued")
        service.stop(crash=True)
        service.env["SOLARIS_RECOVER"] = "0"
        calls = len(provider.calls)
        service.start()
        timeline.assert_error(client.call("DELETE", path, 409), "session-busy")
        assert len(provider.calls) == calls
        client.call("POST", path + "/cancellations", 200, {"branchId": branch})
        provider.gates["held"].set()
        assert client.terminal(path, "active")["status"] == "cancelled"
        assert client.terminal(path, "queued")["status"] == "discarded"
        client.idle(path)
        assert client.call("DELETE", path, 204) is None
        timeline.assert_error(client.call("GET", path, 404), "session-not-found")

        flow, flow_view = client.create("flow")
        client.submit(flow, "work", "delete-flow", flow_view["branch"]["branchId"])
        base.eventually(lambda: provider.matching(lambda payload: timeline.last_user(payload).startswith("phase-final|")), bool, "workflow final request")
        timeline.assert_error(client.call("DELETE", flow, 409), "session-busy")
        provider.gates["phase-final"].set()
        assert client.terminal(flow, "work")["status"] == "completed"
        client.idle(flow)
        assert client.call("DELETE", flow, 204) is None

        # Removing an idle session does not require its implementation to remain available.
        calls = len(provider.calls)
        service.stop()
        service.env["SOLARIS_CHAT_IMPLEMENTATION_HASH"] = "b" * 64
        service.start()
        assert client.call("GET", other)["implementation"]["compatible"] is False
        assert client.call("DELETE", other, 204) is None
        assert len(provider.calls) == calls
        service.stop(crash=True)
        service.start()
        remaining = client.call("GET", collection)["items"]
        assert len(remaining) == 1 and remaining[0]["sessionId"] == empty.rsplit("/", 1)[1]
        assert remaining[0]["metadata"] == {"new": True} and len(provider.calls) == calls
    return {"metadataAtomicValue": True, "idempotentMetadata": True, "businessIdNotUnique": True,
            "optionalMetadata": True, "coldRead": True, "deleteInvisible": True,
            "explicitRecreation": True, "busyNoCancel": True, "coldPendingBusy": True,
            "workflowDelete": True, "unavailableImplementationDelete": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=["typescript", "python", "rust"])
    results = {}
    for language in parser.parse_args().languages or ["typescript", "python", "rust"]:
        results[language] = check(language)
        print(f"{language}: metadata, deletion, busy work and explicit recreation passed", flush=True)
    assert all(result == next(iter(results.values())) for result in results.values()), results
    print(f"{len(results)} implementations: {len(next(iter(results.values())))} session management results match", flush=True)


if __name__ == "__main__":
    main()
