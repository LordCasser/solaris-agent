#!/usr/bin/env python3
"""Compare large tool arguments through native HTTP hosts and a real local SSE provider."""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import threading

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("timeline_contract", ROOT / "scripts/check-timeline-contract.py")
timeline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(timeline)
base = timeline.base
CASES = {
    "single200": [("a", "x" * 200_000)],
    "single490": [("a", "x" * 490_000)],
    "single520": [("a", "x" * 520_000)],
    "escaped": [("a", '"\\\n汉' * 8_000)],
    "multi": [("a", "x" * 230_000), ("b", "y" * 230_000)],
    "crash": [("a", "z" * 490_000)],
}


def seed(case):
    return f"TOOL_CASE={case};" + "q" * (48_000 - len(f"TOOL_CASE={case};"))


def raw_arguments(slot, blob):
    # Keep harmless whitespace to catch reconstruction from parsed arguments.
    return '{ "blob" : ' + json.dumps(blob, ensure_ascii=False) + ', "slot" : ' + json.dumps(slot) + ' }'


class Provider(timeline.Provider):
    def __init__(self):
        super().__init__()
        self.final_entered, self.release_final = threading.Event(), threading.Event()
        self.gates["tool-final"] = self.release_final


class Handler(timeline.ProviderHandler):
    def do_POST(self):
        assert self.path == "/v1/chat/completions"
        assert self.headers.get("Authorization") == f"Bearer {base.MODEL_KEY}"
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append(payload)
        content = timeline.last_user(payload)
        if content == "follow":
            delta, reason = {"content": "followed"}, "stop"
        else:
            case = content.split(";", 1)[0].split("=", 1)[1]
            results = [message for message in payload["messages"] if message["role"] == "tool"]
            if results:
                expected = [dict(bytes=len(blob.encode()), sha256=hashlib.sha256(blob.encode()).hexdigest(), slot=slot)
                            for slot, blob in CASES[case]]
                assert [json.loads(message["content"]) for message in results] == expected
                if case == "crash":
                    self.server.final_entered.set()
                    assert self.server.release_final.wait(30)
                delta, reason = {"content": "done"}, "stop"
            else:
                delta = {"tool_calls": [dict(index=index, id=f"provider-{slot}", type="function",
                                            function=dict(name="large", arguments=raw_arguments(slot, blob)))
                                        for index, (slot, blob) in enumerate(CASES[case])]}
                reason = "tool_calls"
        frames = [dict(choices=[dict(index=0, delta=delta, finish_reason=None)]),
                  dict(choices=[dict(index=0, delta={}, finish_reason=reason)])]
        wire = ("".join("data: " + json.dumps(frame, ensure_ascii=False) + "\n\n" for frame in frames) + "data: [DONE]\n\n").encode()
        assert len(wire) < 512 * 1024
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(wire)))
            self.end_headers()
            self.wfile.write(wire)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass


OriginalService = timeline.Service


class Service(OriginalService):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.env["SOLARIS_MAX_OUTPUT_TOKENS"] = "200000"


timeline.Provider, timeline.ProviderHandler, timeline.Service = Provider, Handler, Service


def matching(provider, case):
    return provider.matching(lambda payload: timeline.last_user(payload) == seed(case))


def verify_calls(payload, case):
    calls = [call for message in payload["messages"] for call in message.get("tool_calls", [])]
    assert [(call["id"], call["function"]["name"], call["function"]["arguments"]) for call in calls] == [
        (f"provider-{slot}", "large", raw_arguments(slot, blob)) for slot, blob in CASES[case]]


def check(language):
    with timeline.fixture(language, context_tokens=1_000_000) as (service, provider):
        client = timeline.Client(service)
        for case in CASES:
            path, initial = client.create("tools")
            branch = initial["branch"]["branchId"]
            client.submit(path, "first", seed(case), branch)
            if case == "crash":
                assert provider.final_entered.wait(base.WAIT_SECONDS)
                before = client.call("GET", path + "/activity")
                assert before["conversations"][0]["toolCalls"] == 1
                service.stop(crash=True)
                provider.release_final.set()
                service.start()
            result = client.terminal(path, "first")
            assert result["status"] == "completed" and result["output"] == "done", (language, case, result)
            client.idle(path)
            calls = matching(provider, case)
            assert len(calls) == (3 if case == "crash" else 2)
            verify_calls(calls[-1], case)
            if case == "crash":
                assert calls[1] == calls[2], "recovery changed frozen payload"
            activity = client.call("GET", path + "/activity")
            assert activity["conversations"][0]["toolCalls"] == len(CASES[case])
            messages, page = client.pages(path, "messages")
            assert len([message for message in messages if message["role"] == "tool"]) == len(CASES[case])
            first_ref = next(item["requestRef"] for item in activity["requests"]
                             if client.call("GET", path + "/responses/" + item["requestRef"])["stop"] == "tools")
            count = len(provider.calls)
            service.stop(crash=True)
            service.start()
            assert len(provider.calls) == count
            assert client.call("GET", path + "/responses/" + first_ref)["stop"] == "tools"
            assert client.pages(path, "messages", branchId=branch, head=page["head"])[0] == messages
            client.submit(path, "next", "follow", branch)
            assert client.terminal(path, "next")["output"] == "followed"
            client.idle(path)
            follow = provider.matching(lambda payload: timeline.last_user(payload) == "follow")[-1]
            verify_calls(follow, case)
        logs = list(Path(service.env["SOLARIS_DATA_DIR"]).rglob("main.jsonl"))
        assert logs
        assert all(len(line) <= 1024 * 1024 for log in logs for line in log.read_bytes().splitlines(keepends=True))
    return dict(single200=True, single490=True, single520=True, escaped=True, multi=True,
                coldRead=True, frozenPayload=True, journalLimit=True, crashRecovery=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=["typescript", "python", "rust"])
    values = {}
    for language in parser.parse_args().languages or ["typescript", "python", "rust"]:
        values[language] = check(language)
        print(f"{language}: large arguments, raw pairing, cold reads and crash recovery passed", flush=True)
    assert all(value == next(iter(values.values())) for value in values.values())
    print(f"{len(values)} implementations: {len(next(iter(values.values())))} tool argument results match", flush=True)


if __name__ == "__main__":
    main()
