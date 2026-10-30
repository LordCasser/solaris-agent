#!/usr/bin/env python3
"""Compare session activity and tool SSE using controlled native HTTP hosts."""
import argparse
import hashlib
import http.client
import importlib.util
import json
from pathlib import Path
import socket
import threading

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("timeline_contract", ROOT / "scripts/check-timeline-contract.py")
timeline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(timeline)
base = timeline.base


class Observer:
    def __init__(self, service, path):
        self.connection = http.client.HTTPConnection("127.0.0.1", service.port, timeout=base.WAIT_SECONDS)
        self.connection.request("GET", path, headers={"Authorization": f"Bearer {base.API_TOKEN}"})
        self.response = self.connection.getresponse()
        assert self.response.status == 200, (self.response.status, self.response.read())
        self.events = []
        self.lock = threading.Lock()
        self.closed = False
        self.error = None
        self.thread = threading.Thread(target=self.read, daemon=True)
        self.thread.start()
        base.eventually(self.snapshot, lambda items: bool(items), "initial activity SSE snapshot")
        assert self.snapshot()[0]["type"] == "snapshot"

    def read(self):
        try:
            while not self.closed:
                line = self.response.readline()
                if not line:
                    return
                if line.startswith(b"data: "):
                    value = json.loads(line[6:])
                    with self.lock:
                        self.events.append(value)
        except Exception as error:
            if not self.closed:
                self.error = error

    def snapshot(self):
        if self.error is not None:
            raise AssertionError("activity observer failed") from self.error
        with self.lock:
            return list(self.events)

    def close(self):
        self.closed = True
        if self.connection.sock:
            try:
                self.connection.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self.thread.join(timeout=2)
        self.response.close()
        self.connection.close()
        assert not self.thread.is_alive(), "activity observer did not settle"
        self.snapshot()


def check(language):
    with timeline.fixture(language) as (service, provider):
        client = timeline.Client(service)
        path, view = client.create()
        initial = client.call("GET", path + "/activity")
        assert set(initial) == {"sessionId", "commitSeq", "conversations", "requests"}
        assert len(initial["conversations"]) == 1 and not initial["requests"]
        root = initial["conversations"][0]
        assert root["conversationId"] == view["conversationId"]
        assert root["parentConversationId"] is None and root["generation"] == 0 and "role" not in root
        assert root["status"] == "idle" and root["modelCalls"] == root["toolCalls"] == 0
        observer = Observer(service, path + "/events")
        try:
            client.submit(path, "held", "held", view["branch"]["branchId"])
            base.eventually(lambda: len(provider.matching(lambda p: timeline.last_user(p) == "held")), lambda n: n == 1, "held activity model")
            active = client.call("GET", path + "/activity")
            assert active["conversations"][0]["status"] == "working"
            assert active["conversations"][0]["modelCalls"] == 1
            assert active["requests"] and active["requests"][-1]["conversationId"] == root["conversationId"]
            scope = "?conversationId=" + root["conversationId"]
            scoped = client.call("GET", path + "/activity" + scope)
            assert all(item["conversationId"] == root["conversationId"] for item in scoped["conversations"] + scoped["requests"])
            timeline.assert_error(client.call("GET", path + "/activity?conversationId=00000000-0000-4000-8000-000000000000", 404), "conversation-not-found")
            base.eventually(observer.snapshot, lambda events: any(e["type"] == "activity" and e["requests"] for e in events), "activity increments")
        finally:
            observer.close()
        assert client.call("GET", path + "/inputs/held")["status"] == "working"
        reconnect = Observer(service, path + "/events")
        try:
            assert reconnect.snapshot()[0]["conversations"][0]["modelCalls"] == 1
            provider.gates["held"].set()
            assert client.terminal(path, "held")["status"] == "completed"
            client.idle(path)
        finally:
            reconnect.close()

        flow, view = client.create("flow")
        observer = Observer(service, flow + "/events")
        try:
            provider.gates["phase-final"].set()
            client.submit(flow, "work", "work", view["branch"]["branchId"])
            assert client.terminal(flow, "work")["status"] == "completed"
            client.idle(flow)
            events = base.eventually(observer.snapshot, lambda events: any(e["type"] == "tool" and e["name"] == "lookup" and e["status"] == "completed" for e in events), "tool completion SSE")
            tools = [e for e in events if e["type"] == "tool"]
            assert all(set(e) >= {"sessionId", "commitSeq", "conversationId", "callRef", "name", "status", "startedAt", "endedAt", "argsDigest"} for e in tools)
            assert all(not ({"arguments", "evidence", "result", "rawArguments"} & set(e)) for e in tools)
            previous = {}
            for event in tools:
                state = {key: value for key, value in event.items() if key not in ("type", "sessionId", "commitSeq")}
                assert previous.get(event["callRef"]) != state, "unchanged tool replayed at a new commit"
                previous[event["callRef"]] = state
            finished = next(e for e in tools if e["name"] == "lookup" and e["status"] == "completed")
            assert isinstance(finished["startedAt"], int) and isinstance(finished["endedAt"], int)
            assert finished["argsDigest"] == hashlib.sha256(json.dumps({"query": "evidence"}).encode()).hexdigest()
            activity = client.call("GET", flow + "/activity")
            assert any(item["conversationId"] is None for item in activity["requests"]), activity
            progress = client.call("GET", flow + "/inputs/work")["progress"]
            assert progress["phase"] == "completed" and progress["details"] == {"stage": 1}
        finally:
            observer.close()
        final = client.call("GET", flow + "/activity")
        calls = len(provider.calls)
        service.stop(crash=True)
        service.start()
        assert client.call("GET", flow + "/activity") == final
        assert client.call("GET", flow + "/inputs/work")["progress"] == progress
        assert len(provider.calls) == calls
    with base.fixture(language) as (service, _provider):
        path = "/channels/text/sessions/00000000-0000-4000-8000-000000000001"
        base.expect(service.port, "PUT", path, 201, {})
        base.expect(service.port, "POST", path + "/inputs", 202, {"requestId": "q", "content": "direct"})
        base.eventually(lambda: base.expect(service.port, "GET", path + "/inputs/q", 200)[1], lambda item: item["status"] == "completed", "direct generation")
        direct = base.expect(service.port, "GET", path + "/activity", 200)[1]
        assert not direct["conversations"] and direct["requests"]
        assert all(item["conversationId"] is None for item in direct["requests"])
    return {"snapshot": True, "scope": True, "increments": True, "disconnect": True,
            "toolSummary": True, "directRequest": True, "progress": True, "coldRebuild": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=["typescript", "python", "rust"])
    results = {}
    for language in parser.parse_args().languages or ["typescript", "python", "rust"]:
        results[language] = check(language)
        print(f"{language}: activity snapshot, scoped SSE, tools, progress and cold reads passed", flush=True)
    assert all(value == next(iter(results.values())) for value in results.values()), results
    print(f"{len(results)} implementations: {len(next(iter(results.values())))} activity results match", flush=True)


if __name__ == "__main__":
    main()
