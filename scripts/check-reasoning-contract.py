#!/usr/bin/env python3
"""Check real Chat Completions reasoning channels with local native hosts."""
import argparse
import importlib.util
import json
from pathlib import Path
import threading

ROOT = Path(__file__).resolve().parents[1]


def module(name, file):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / file)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


activity = module("activity_contract", "check-activity-contract.py")
timeline, base = activity.timeline, activity.base
Observer = activity.Observer
OriginalProvider = timeline.Provider
BLOCKS = [{"type": "reasoning", "text": "plan "}, {"type": "text", "text": "answer "},
          {"type": "reasoning", "text": "check"}, {"type": "text", "text": "done"}]


class Provider(OriginalProvider):
    def __init__(self):
        super().__init__()
        self.gates.update({key: threading.Event() for key in ("begin", "finish", "retry-begin", "cancel-begin", "cancel-finish")})


class Handler(timeline.ProviderHandler):
    def do_POST(self):
        assert self.path == "/v1/chat/completions"
        assert self.headers.get("Authorization") == f"Bearer {base.MODEL_KEY}"
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        content = timeline.last_user(payload)
        with self.server.lock:
            self.server.calls.append(payload)
            ordinal = sum(timeline.last_user(p) == content for p in self.server.calls)
        begin = {"reason-held": "begin", "retry": "retry-begin", "cancel-reason": "cancel-begin"}.get(content)
        if begin and not self.server.gates[begin].wait(base.WAIT_SECONDS):
            return
        if content == "retry" and ordinal == 1:
            deltas = [{"reasoning_content": "discard this preview"}]
            finished = False
        elif content == "retry":
            deltas = [{"reasoning_content": "clean retry"}, {"content": "retry answer"}]
            finished = True
        elif content == "plain":
            deltas = [{"content": "plain answer", "reasoning": "not a supported channel",
                       "summary": "not reasoning", "signature": "not text", "encrypted": "not text"}]
            finished = True
        else:
            deltas = [{"reasoning_content": "plan "}, {"content": "answer "},
                      {"reasoning_content": "check"}, {"content": "done"}]
            finished = True
        frames = [{"choices": [{"index": 0, "delta": delta, "finish_reason": None}]} for delta in deltas]
        if finished:
            frames += [{"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]},
                       {"choices": [], "usage": {"prompt_tokens": 20, "completion_tokens": 12,
                                                  "completion_tokens_details": {"reasoning_tokens": 5}, "total_tokens": 32}}]
        encoded = [("data: " + json.dumps(frame) + "\n\n").encode() for frame in frames] + [b"data: [DONE]\n\n"]
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(sum(len(frame) for frame in encoded)))
            self.end_headers()
            for index, frame in enumerate(encoded):
                self.wfile.write(frame)
                self.wfile.flush()
                if index == 1 and content in ("reason-held", "cancel-reason"):
                    finish = "finish" if content == "reason-held" else "cancel-finish"
                    if not self.server.gates[finish].wait(base.WAIT_SECONDS):
                        return
        except (BrokenPipeError, ConnectionResetError):
            pass


timeline.Provider, timeline.ProviderHandler = Provider, Handler
base.Provider = Provider


def delta(events, kind):
    return [event["delta"] for event in events if event["type"] == "delta" and event["delta"]["kind"] == kind]


def check(language):
    with timeline.fixture(language) as (service, provider):
        client = timeline.Client(service)
        path, view = client.create()
        branch = view["branch"]["branchId"]
        session_events = Observer(service, path + "/events")
        try:
            client.submit(path, "reason", "reason-held", branch)
            input_events = Observer(service, path + "/inputs/reason/events")
            try:
                provider.gates["begin"].set()
                events = base.eventually(input_events.snapshot, lambda items: bool(delta(items, "reasoning")), "reasoning preview")
                preview = delta(events, "reasoning")[0]
                ref = preview["requestRef"]
                assert preview["blockIndex"] == 0 and preview["attempt"] == 1
                assert set(preview) == {"turnId", "requestRef", "attempt", "messageId", "text", "kind", "blockIndex", "sequence"}
                live = client.call("GET", path + "/activity")
                partial = next(item for item in live["partials"] if item["requestRef"] == ref)
                assert set(partial) == {"requestRef", "attempt", "conversationId", "turnId", "blocks"}
                assert partial["conversationId"] == view["conversationId"] and partial["turnId"] == preview["turnId"]
                replay = Observer(service, path + "/inputs/reason/events")
                try:
                    assert set(replay.snapshot()[0]["partial"]) == {"turnId", "requestRef", "attempt", "messageId", "text", "blocks"}
                finally:
                    replay.close()
                timeline.assert_error(client.call("GET", path + "/responses/" + ref, 404), "response-not-found")
                assert not any(message["role"] == "assistant" for message in client.pages(path, "messages")[0])
                session_preview = base.eventually(session_events.snapshot, lambda items: bool(delta(items, "reasoning")), "session reasoning preview")
                event = next(e for e in session_preview if e["type"] == "delta" and e["delta"]["requestRef"] == ref)
                assert event["conversationId"] == view["conversationId"] and event["turnId"] is not None
                provider.gates["finish"].set()
                result = client.terminal(path, "reason")
                assert result["output"] == "answer done"
                client.idle(path)
                response = client.call("GET", path + "/responses/" + ref)
                assert response["blocks"] == BLOCKS and response["text"] == "answer done"
                assistant = next(m for m in client.pages(path, "messages")[0] if m["role"] == "assistant")
                assert assistant["blocks"] == BLOCKS and assistant["content"] == "answer done"
            finally:
                input_events.close()

            client.submit(path, "plain", "plain", branch)
            assert client.terminal(path, "plain")["status"] == "completed"
            client.idle(path)
            plain_wire = provider.matching(lambda p: timeline.last_user(p) == "plain")[-1]
            previous = next(message for message in plain_wire["messages"] if message["role"] == "assistant")
            assert previous["reasoning_content"] == "plan check", previous
            messages = client.pages(path, "messages")[0]
            plain = [m for m in messages if m["role"] == "assistant"][-1]
            assert plain["blocks"] == [{"type": "text", "text": "plain answer"}]

            client.submit(path, "retry", "retry", branch)
            retry_events = Observer(service, path + "/inputs/retry/events")
            try:
                provider.gates["retry-begin"].set()
                assert client.terminal(path, "retry")["status"] == "completed"
                client.idle(path)
                received = base.eventually(retry_events.snapshot,
                    lambda items: any(e["type"] == "result" for e in items), "retry accepted result")
                assert {piece["attempt"] for piece in delta(received, "reasoning")} == {1, 2}
                retry_ref = delta(received, "reasoning")[-1]["requestRef"]
                accepted = [m for m in client.pages(path, "messages")[0] if m["role"] == "assistant"][-1]
                assert accepted["blocks"] == [{"type": "reasoning", "text": "clean retry"}, {"type": "text", "text": "retry answer"}]
                assert "discard" not in json.dumps(accepted)
            finally:
                retry_events.close()

            client.submit(path, "cancel", "cancel-reason", branch)
            cancelled_events = Observer(service, path + "/inputs/cancel/events")
            try:
                provider.gates["cancel-begin"].set()
                received = base.eventually(cancelled_events.snapshot, lambda items: bool(delta(items, "reasoning")), "cancel preview")
                cancelled_ref = delta(received, "reasoning")[0]["requestRef"]
                current = client.call("GET", path + "/inputs/cancel")
                client.call("POST", path + "/cancellations", 200, {"branchId": branch, "turnId": current["turnId"]})
                provider.gates["cancel-finish"].set()
                assert client.terminal(path, "cancel")["status"] == "cancelled"
                client.idle(path)
                timeline.assert_error(client.call("GET", path + "/responses/" + cancelled_ref, 404), "response-not-found")
            finally:
                cancelled_events.close()
        finally:
            session_events.close()
        calls = len(provider.calls)
        saved_messages, saved_page = client.pages(path, "messages")
        retry_response = client.call("GET", path + "/responses/" + retry_ref)
        point = next(item for item in client.points(path) if item.get("requestId") == "reason")
        client.rewind(path, point)
        assert client.call("GET", path + "/responses/" + retry_ref)["blocks"] == retry_response["blocks"]
        assert len(provider.calls) == calls
        service.stop(crash=True)
        service.start()
        assert client.call("GET", path + "/responses/" + ref)["blocks"] == BLOCKS
        assert client.call("GET", path + "/responses/" + retry_ref)["blocks"] == retry_response["blocks"]
        assert client.pages(path, "messages", branchId=branch, head=saved_page["head"])[0] == saved_messages
        assert len(provider.calls) == calls

    with base.fixture(language) as (service, provider):
        path = "/channels/text/sessions/00000000-0000-4000-8000-000000000002"
        base.expect(service.port, "PUT", path, 201, {})
        stream = Observer(service, path + "/events")
        try:
            base.expect(service.port, "POST", path + "/inputs", 202, {"requestId": "q", "content": "direct"})
            base.eventually(lambda: base.expect(service.port, "GET", path + "/inputs/q", 200)[1], lambda value: value["status"] == "completed", "direct reasoning")
            events = base.eventually(stream.snapshot, lambda items: bool(delta(items, "reasoning")), "direct reasoning preview")
            event = next(e for e in events if e["type"] == "delta")
            assert event["conversationId"] is None and event["turnId"] is None
            response = base.expect(service.port, "GET", path + "/responses/" + event["delta"]["requestRef"], 200)[1]
            assert response["blocks"] == BLOCKS
        finally:
            stream.close()
    return {"typedPreview": True, "sessionPreview": True, "acceptedBlocks": True,
            "wireContinuation": True, "noSyntheticReasoning": True, "retryDiscard": True,
            "cancelDiscard": True, "coldHistory": True, "historicalBranch": True, "directRequest": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=["typescript", "python", "rust"])
    results = {}
    for language in parser.parse_args().languages or ["typescript", "python", "rust"]:
        results[language] = check(language)
        print(f"{language}: reasoning channels, attempt previews, accepted blocks and cold reads passed", flush=True)
    assert all(value == next(iter(results.values())) for value in results.values()), results
    print(f"{len(results)} implementations: {len(next(iter(results.values())))} reasoning results match", flush=True)


if __name__ == "__main__":
    main()
