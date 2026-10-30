#!/usr/bin/env python3
"""Exercise channel-scoped bindings with real native HTTP hosts.

All model responses are controlled locally. Process restart/SIGKILL evidence
does not imply a production provider or host power-loss validation.
"""
import argparse
import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("timeline_contract", ROOT / "scripts/check-timeline-contract.py")
timeline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(timeline)
base = timeline.base
A, B = "a" * 64, "b" * 64


def stable_input(value):
    return {key: item for key, item in value.items() if key != "commitSeq"}


def check(language):
    with timeline.fixture(language) as (service, provider):
        client = timeline.Client(service)
        path, initial = client.create()
        flow, _ = client.create("flow")
        missing = path.rsplit("/", 1)[0] + "/00000000-0000-4000-8000-000000000000"
        timeline.assert_error(client.call("GET", missing, 404), "session-not-found")
        assert client.call("PUT", path, 200, {})["branch"] == initial["branch"]
        branch = initial["branch"]["branchId"]
        client.submit(path, "old", "old", branch)
        original_input = stable_input(client.terminal(path, "old"))
        client.idle(path)
        original_messages, original_page = client.pages(path, "messages")
        point = next(p for p in client.points(path) if p.get("requestId") == "old")
        original_usage = client.call("GET", path + "/usage?requestId=old")["totals"]
        before = len(provider.calls)

        service.stop()
        service.env["SOLARIS_CHAT_IMPLEMENTATION_HASH"] = B
        service.env["SOLARIS_RECOVER"] = "0"
        service.start()
        blocked = client.call("GET", path)
        assert blocked["implementation"] == {"boundHash": A, "availableHash": B, "compatible": False}, blocked
        assert client.call("GET", flow)["implementation"] == {"boundHash": A, "availableHash": A, "compatible": True}
        assert stable_input(client.call("GET", path + "/inputs/old")) == original_input
        assert client.pages(path, "messages")[0] == original_messages
        assert len(provider.calls) == before, "open/view/history dispatched work"
        # Host recovery is explicit and separate from opening/read-only views.
        service.stop()
        service.env["SOLARIS_RECOVER"] = "1"
        service.start()
        assert len(provider.calls) == before
        client.submit(path, "blocked", "must not execute", branch, 503)
        assert len(provider.calls) == before

        body = {"expectedHead": client.call("GET", path)["branch"], "implementationHash": B}
        timeline.assert_error(client.call("POST", path + "/rebind", 409, {**body, "implementationHash": A}), "implementation-conflict")
        stale = {**body, "expectedHead": {**body["expectedHead"], "head": initial["branch"]["head"]}}
        timeline.assert_error(client.call("POST", path + "/rebind", 409, stale), "stale-branch")
        rebound = client.call("POST", path + "/rebind", 200, body)
        assert rebound["implementation"] == {"boundHash": B, "availableHash": B, "compatible": True}
        assert stable_input(client.call("GET", path + "/inputs/old")) == original_input
        assert client.call("GET", path + "/usage?requestId=old")["totals"] == original_usage
        assert client.pages(path, "messages", branchId=branch, head=original_page["head"])[0] == original_messages
        assert len(provider.calls) == before, "rebind executed work"
        client.submit(path, "new", "new", rebound["branch"]["branchId"])
        assert client.terminal(path, "new")["status"] == "completed"
        client.idle(path)
        new_payload = provider.matching(lambda p: timeline.last_user(p) == "new")[-1]
        assert timeline.users(new_payload["messages"]) == ["old", "new"]

        # Unrelated channel remains executable even though chat changed.
        flow_view = client.call("GET", flow)
        timeline.assert_error(client.call("POST", flow + "/rebind", 400,
                              {"expectedHead": flow_view["branch"], "implementationHash": A}), "unsupported-capability")
        provider.gates["phase-final"].set()
        client.submit(flow, "independent", "independent", flow_view["branch"]["branchId"])
        assert client.terminal(flow, "independent")["status"] == "completed"
        client.idle(flow)

        # Rewind adopts the cutoff binding rather than silently adopting B.
        _, rewound = client.rewind(path, point)
        old_binding = client.call("GET", path)
        assert old_binding["implementation"] == {"boundHash": A, "availableHash": B, "compatible": False}
        assert timeline.users(client.pages(path, "messages")[0]) == ["old"]
        rebound = client.call("POST", path + "/rebind", 200,
                              {"expectedHead": rewound["branch"], "implementationHash": B})
        branch = rebound["branch"]["branchId"]
        client.submit(path, "held", "held", branch)
        base.eventually(lambda: len(provider.matching(lambda p: timeline.last_user(p) == "held")), lambda n: n == 1, "busy provider")
        view = client.call("GET", path)
        timeline.assert_error(client.call("POST", path + "/rebind", 409,
                              {"expectedHead": view["branch"], "implementationHash": B}), "session-busy")
        client.call("POST", path + "/inputs", 202,
                    {"requestId": "queued", "content": "never sampled", "mode": "followUp", "branchId": branch})
        held = client.call("GET", path + "/inputs/held")
        client.call("POST", path + "/cancellations", 200, {"turnId": held["turnId"], "branchId": branch})
        provider.gates["held"].set()
        assert client.terminal(path, "held")["status"] == "cancelled"
        assert client.terminal(path, "queued")["status"] == "discarded"
        client.idle(path)
        settled = client.call("GET", path)
        client.call("POST", path + "/rebind", 200, {"expectedHead": settled["branch"], "implementationHash": B})
        assert not provider.matching(lambda p: timeline.last_user(p) == "never sampled")

        before_restart = len(provider.calls)
        service.stop(crash=True)
        service.env["SOLARIS_RECOVER"] = "0"
        service.start()
        assert client.call("GET", path)["implementation"] == {"boundHash": B, "availableHash": B, "compatible": True}
        assert stable_input(client.call("GET", path + "/inputs/old")) == original_input
        assert client.call("GET", path + "/usage?requestId=old")["totals"] == original_usage
        assert len(provider.calls) == before_restart
        return {"missingOpen": True, "idempotentCreate": True, "channelIsolation": True,
                "explicitRebind": True, "oldHistory": True, "oldUsage": True,
                "rewindBinding": True, "busyRejection": True, "cancelQueue": True, "coldBinding": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=["typescript", "python", "rust"])
    args = parser.parse_args()
    results = {}
    for language in args.languages or ["typescript", "python", "rust"]:
        results[language] = check(language)
        print(f"{language}: channel binding, history, busy and restart passed", flush=True)
    assert all(item == next(iter(results.values())) for item in results.values()), results
    print(f"{len(results)} implementations: {len(next(iter(results.values())))} observable rebind results match", flush=True)


if __name__ == "__main__":
    main()
