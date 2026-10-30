#!/usr/bin/env python3
"""Check accepted large model bodies through native HTTP/SSE hosts and cold reads."""
import argparse
import importlib.util
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("timeline_contract", ROOT / "scripts/check-timeline-contract.py")
timeline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(timeline)
base = timeline.base

PLAIN = "x" * 300_000
NEAR_WIRE = "y" * 500_000
ESCAPED = ('"\\\n汉字' * 10_000)
BLOCKS = [dict(type="reasoning", text=ESCAPED), dict(type="text", text=ESCAPED),
          dict(type="reasoning", text="checked"), dict(type="text", text="done")]


class Handler(timeline.ProviderHandler):
    def do_POST(self):
        assert self.path == "/v1/chat/completions"
        assert self.headers.get("Authorization") == f"Bearer {base.MODEL_KEY}"
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append(payload)
        content = timeline.last_user(payload)
        if content == "large-plain":
            blocks = [dict(type="text", text=PLAIN)]
        elif content == "large-near-wire":
            blocks = [dict(type="text", text=NEAR_WIRE)]
        elif content == "large-escaped":
            blocks = BLOCKS
        else:
            blocks = [dict(type="text", text="followed")]
        frames = [dict(choices=[dict(index=0, delta={"content" if b["type"] == "text" else "reasoning_content": b["text"]}, finish_reason=None)]) for b in blocks]
        frames.append(dict(choices=[dict(index=0, delta={}, finish_reason="stop")]))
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


timeline.ProviderHandler = Handler
OriginalService = timeline.Service


class Service(OriginalService):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.env["SOLARIS_MAX_OUTPUT_TOKENS"] = "200000"


timeline.Service = Service


def check(language):
    with timeline.fixture(language, context_tokens=1_000_000) as (service, provider):
        client = timeline.Client(service)
        for label, blocks in (("large-plain", [dict(type="text", text=PLAIN)]),
                              ("large-near-wire", [dict(type="text", text=NEAR_WIRE)]),
                              ("large-escaped", BLOCKS)):
            path, initial = client.create()
            branch = initial["branch"]["branchId"]
            client.submit(path, label, label, branch)
            final = client.terminal(path, label)
            assert final["status"] == "completed", (language, label, final)
            text = "".join(b["text"] for b in blocks if b["type"] == "text")
            assert final["output"] == text
            client.idle(path)
            activity = client.call("GET", path + "/activity")
            assert len(activity["requests"]) == 1
            ref = activity["requests"][0]["requestRef"]
            response = client.call("GET", path + "/responses/" + ref)
            assert response["text"] == text and response["blocks"] == blocks
            messages, page = client.pages(path, "messages")
            assistant = next(m for m in messages if m["role"] == "assistant")
            assert assistant["content"] == text and assistant["blocks"] == blocks
            count = len(provider.calls)
            service.stop(crash=True)
            service.start()
            assert len(provider.calls) == count
            assert client.call("GET", path + "/responses/" + ref) == response
            assert client.call("GET", path + "/inputs/" + label)["output"] == text
            assert client.pages(path, "messages", branchId=branch, head=page["head"])[0] == messages
            client.submit(path, "follow", "follow", branch)
            assert client.terminal(path, "follow")["status"] == "completed"
            client.idle(path)
            wire = provider.matching(lambda p: timeline.last_user(p) == "follow")[-1]
            previous = next(m for m in wire["messages"] if m["role"] == "assistant")
            assert previous["content"] == text
            reasoning = "".join(b["text"] for b in blocks if b["type"] == "reasoning")
            assert previous.get("reasoning_content", "") == reasoning
            assert len(provider.calls) == count + 1
        # Check physical batch sizes without assuming a language's internal row shape.
        logs = list(Path(service.env["SOLARIS_DATA_DIR"]).rglob("main.jsonl"))
        assert logs
        assert all(len(line) <= 1024 * 1024 for log in logs for line in log.read_bytes().splitlines(keepends=True))
        assert all(PLAIN.encode() not in log.read_bytes() and NEAR_WIRE.encode() not in log.read_bytes() for log in logs)
    return dict(plain=True, escaped=True, reasoning=True, cold=True, frozenHistory=True, nextPayload=True, batchLimit=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=["typescript", "python", "rust"])
    results = {}
    for language in parser.parse_args().languages or ["typescript", "python", "rust"]:
        results[language] = check(language)
        print(f"{language}: large response, escaped blocks, cold reads and next payload passed", flush=True)
    assert all(value == next(iter(results.values())) for value in results.values())
    print(f"{len(results)} implementations: {len(next(iter(results.values())))} large-response results match", flush=True)


if __name__ == "__main__":
    main()
