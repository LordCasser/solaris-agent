#!/usr/bin/env python3
"""Verify frozen request budget provenance, arithmetic and read-only behavior."""
import argparse
import hashlib
import importlib.util
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("timeline_contract", ROOT / "scripts/check-timeline-contract.py")
timeline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(timeline)
base = timeline.base
FIELDS = {"sessionId", "requestRef", "commitSeq", "model", "contextTokens", "estimatedInputTokens",
          "reservedOutputTokens", "headroomTokens", "remainingInputTokens"}


def estimate(wire):
    payload = {"messages": wire["messages"]}
    if "tools" in wire:
        payload["tools"] = wire["tools"]
    return math.ceil(len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()) / 3)


def stable(value):
    return {key: item for key, item in value.items() if key != "commitSeq"}


def validate(value):
    assert set(value) == FIELDS, value
    assert value["contextTokens"] > 0 and value["estimatedInputTokens"] > 0
    assert value["reservedOutputTokens"] == 128 and value["headroomTokens"] >= 0
    assert value["remainingInputTokens"] == max(0, value["contextTokens"] - value["estimatedInputTokens"]
                                                - value["reservedOutputTokens"] - value["headroomTokens"])
    return value


def journals(service):
    root = Path(service.env["SOLARIS_DATA_DIR"])
    return {str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest() for path in root.rglob("*.jsonl")}


def check(language):
    with base.fixture(language) as (service, provider):
        path = "/channels/text/sessions/00000000-0000-4000-8000-000000000003"
        base.expect(service.port, "PUT", path, 201, {})
        base.expect(service.port, "POST", path + "/inputs", 202, {"requestId": "q", "content": "held"})
        base.eventually(lambda: provider.requests("held"), bool, "frozen held request")
        activity = base.expect(service.port, "GET", path + "/activity", 200)[1]
        ref = activity["requests"][0]["requestRef"]
        resource = path + "/context?requestRef=" + ref
        before = journals(service)
        budget = validate(base.expect(service.port, "GET", resource, 200)[1])
        assert budget["contextTokens"] == 8192 and budget["estimatedInputTokens"] == estimate(provider.requests("held")[0])
        for _ in range(2):
            assert base.expect(service.port, "GET", resource, 200)[1] == budget
        assert journals(service) == before and len(provider.requests("held")) == 1
        for query in ("", "?requestId=q", "?requestRef=", "?requestRef=" + ref + "&requestRef=" + ref):
            value = base.expect(service.port, "GET", path + "/context" + query, 400)[1]
            timeline.assert_error(value, "invalid-context-scope")
        value = base.expect(service.port, "GET", path + "/context?requestRef=00000000-0000-4000-8000-000000000000", 404)[1]
        timeline.assert_error(value, "request-not-found")
        provider.gates["held"].set()
        base.eventually(lambda: base.expect(service.port, "GET", path + "/inputs/q", 200)[1],
                        lambda item: item["status"] == "completed", "budget completion")
        assert stable(base.expect(service.port, "GET", resource, 200)[1]) == stable(budget)
        usage = base.expect(service.port, "GET", path + "/usage", 200)[1]
        assert usage["totals"]["tokens"]["input"]["observed"] == 20
        assert budget["estimatedInputTokens"] != 20, "fixture must distinguish provider usage from estimation"
        service.stop(crash=True)
        service.start()
        assert stable(base.expect(service.port, "GET", resource, 200)[1]) == stable(budget)
        assert len(provider.requests("held")) == 1

    with timeline.fixture(language) as (service, provider):
        client = timeline.Client(service)
        path, view = client.create()
        client.submit(path, "old-budget", "old-budget", view["branch"]["branchId"])
        assert client.terminal(path, "old-budget")["status"] == "completed"
        client.idle(path)
        old_ref = client.call("GET", path + "/activity")["requests"][0]["requestRef"]
        old_budget = validate(client.call("GET", path + "/context?requestRef=" + old_ref))
        point = next(item for item in client.points(path) if item.get("requestId") == "old-budget")
        service.stop()
        service.env["SOLARIS_CHAT_IMPLEMENTATION_HASH"] = "b" * 64
        service.env["SOLARIS_CONTEXT_TOKENS"] = "16384"
        service.start()
        assert stable(client.call("GET", path + "/context?requestRef=" + old_ref)) == stable(old_budget)
        view = client.call("GET", path)
        rebound = client.call("POST", path + "/rebind", 200,
                              {"expectedHead": view["branch"], "implementationHash": "b" * 64})
        client.submit(path, "new-budget", "new-budget", rebound["branch"]["branchId"])
        assert client.terminal(path, "new-budget")["status"] == "completed"
        client.idle(path)
        refs = client.call("GET", path + "/activity")["requests"]
        new_ref = next(item["requestRef"] for item in refs if item["requestRef"] != old_ref)
        new_budget = validate(client.call("GET", path + "/context?requestRef=" + new_ref))
        assert old_budget["contextTokens"] == 8192 and new_budget["contextTokens"] == 16384
        assert new_budget["estimatedInputTokens"] == estimate(provider.matching(lambda p: timeline.last_user(p) == "new-budget")[0])
        calls = len(provider.calls)
        client.rewind(path, point)
        assert stable(client.call("GET", path + "/context?requestRef=" + new_ref)) == stable(new_budget)
        assert stable(client.call("GET", path + "/context?requestRef=" + old_ref)) == stable(old_budget)
        service.stop(crash=True)
        service.start()
        assert stable(client.call("GET", path + "/context?requestRef=" + new_ref)) == stable(new_budget)
        assert len(provider.calls) == calls

        # The estimate includes the actual schemas and closed tool batch.
        flow, view = client.create("flow")
        client.submit(flow, "tools", "tool-budget", view["branch"]["branchId"])
        base.eventually(lambda: provider.matching(lambda p: timeline.last_user(p).startswith("phase-final|")), bool, "tool batch and final request")
        requests = client.call("GET", flow + "/activity")["requests"]
        worker_refs = [item["requestRef"] for item in requests if item["conversationId"] is not None]
        budgets = [validate(client.call("GET", flow + "/context?requestRef=" + ref)) for ref in worker_refs]
        wire = provider.matching(lambda p: timeline.last_user(p) == "tool-budget")
        assert len(budgets) == len(wire) == 2
        assert sorted(value["estimatedInputTokens"] for value in budgets) == sorted(estimate(payload) for payload in wire)
        provider.gates["phase-final"].set()
        assert client.terminal(flow, "tools")["status"] == "completed"
    return {"frozenBeforeResponse": True, "wireEstimate": True, "arithmetic": True,
            "readOnly": True, "usageSeparate": True, "coldStable": True,
            "bindingStable": True, "historicalBranch": True, "toolSchemas": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=["typescript", "python", "rust"])
    results = {}
    for language in parser.parse_args().languages or ["typescript", "python", "rust"]:
        results[language] = check(language)
        print(f"{language}: frozen budgets, wire provenance, history and read-only checks passed", flush=True)
    assert all(value == next(iter(results.values())) for value in results.values()), results
    print(f"{len(results)} implementations: {len(next(iter(results.values())))} context results match", flush=True)


if __name__ == "__main__":
    main()
