#!/usr/bin/env python3
"""Exercise the reference HTTP delivery layer against one controlled contract.

This runner is a **reference-contract harness, not an SDK acceptance gate**.
The SDK ships native function APIs only; each language's `examples/` carries a
small reference server that wraps them, and this runner checks that a host
following that reference sees the same observable delivery in all three
languages. Build them first:

    python:  nothing to build (runs from `python/examples/http_server.py`)
    ts:      cd typescript && npm run build
    rust:    cd rust && cargo build --example http_server

All credentials, model responses and data volumes are local fixtures. This
verifies process crashes, not host power-loss durability.
"""
import argparse
from collections import Counter
from contextlib import contextmanager
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
API_TOKEN = "local-contract-token-not-a-real-secret"
MODEL_KEY = "local-model-key-not-a-real-secret"
WAIT_SECONDS = 10


def eventually(read, predicate, label):
    deadline = time.monotonic() + WAIT_SECONDS
    while True:
        value = read()
        if predicate(value):
            return value
        if time.monotonic() >= deadline:
            raise AssertionError(f"{label}: last value {value!r}")
        time.sleep(0.02)


class Provider(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), ProviderHandler)
        self.calls = []
        self.lock = threading.Lock()
        self.gates = {name: threading.Event() for name in ("held", "cancel", "recover")}
        self.responded = {name: threading.Event() for name in self.gates}

    def requests(self, content):
        with self.lock:
            return [item for item in self.calls if item["messages"][-1]["content"] == content]


class ProviderHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def handle(self):
        try:
            super().handle()
        except ConnectionResetError:
            pass  # A service killed by the fixture can reset an idle keep-alive socket.

    def do_POST(self):
        assert self.path == "/v1/chat/completions", self.path
        assert self.headers.get("Authorization") == f"Bearer {MODEL_KEY}"
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        content = request["messages"][-1]["content"]
        with self.server.lock:
            self.server.calls.append(request)
        gate = self.server.gates.get(content)
        if gate is not None and not gate.wait(WAIT_SECONDS):
            return
        reason = "length" if content == "truncated" else "stop"
        frames = [
            {"choices": [{"index": 0, "delta": {"content": "contract answer"}, "finish_reason": None}]},
            {"choices": [{"index": 0, "delta": {}, "finish_reason": reason}]},
            {"choices": [], "usage": {"prompt_tokens": 20, "completion_tokens": 2, "total_tokens": 22}},
        ]
        data = ("".join("data: " + json.dumps(frame) + "\n\n" for frame in frames) + "data: [DONE]\n\n").encode()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass  # The test deliberately cancels or kills the caller.
        finally:
            if content in self.server.responded:
                self.server.responded[content].set()


def request(port, method, path, body=None, token=API_TOKEN):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=WAIT_SECONDS)
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    try:
        connection.request(method, path, None if body is None else json.dumps(body), headers)
        response = connection.getresponse()
        data = response.read()
        result = (data.decode() if "text/event-stream" in response.getheader("Content-Type", "")
                  else json.loads(data) if data else None)
        return response.status, dict(response.getheaders()), result
    finally:
        connection.close()


def expect(port, method, path, status, body=None, token=API_TOKEN):
    actual, headers, result = request(port, method, path, body, token)
    assert actual == status, (method, path, actual, result)
    assert next(v for k, v in headers.items() if k.lower() == "cache-control") == "no-store"
    return headers, result


class Service:
    def __init__(self, language, data_dir, provider, log):
        commands = {
            "typescript": ["node", str(ROOT / "typescript/dist/examples/http-server.js")],
            "python": [str(ROOT / "python/.venv/bin/python"), str(ROOT / "python/examples/http_server.py")],
            "rust": [str(ROOT / "rust/target/debug/examples/http_server")],
        }
        self.command = commands[language]
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            self.port = listener.getsockname()[1]
        self.env = {
            **os.environ,
            "SOLARIS_API_TOKEN": API_TOKEN, "SOLARIS_LLM_KEY": MODEL_KEY,
            "SOLARIS_ENDPOINT": f"http://127.0.0.1:{provider.server_port}/v1",
            "SOLARIS_MODEL": "contract-model", "SOLARIS_CONTEXT_TOKENS": "8192",
            "SOLARIS_MAX_OUTPUT_TOKENS": "128", "SOLARIS_DATA_DIR": str(data_dir),
            "HOST": "127.0.0.1", "PORT": str(self.port),
            "PYTHONPATH": str(ROOT / "python/src"), "NO_PROXY": "127.0.0.1,localhost",
        }
        self.log = log
        self.process = None

    def start(self):
        self.process = subprocess.Popen(self.command, cwd=ROOT, env=self.env, stdout=self.log, stderr=self.log)

        def ready():
            assert self.process.poll() is None, "server exited; inspect fixture stderr"
            try:
                return request(self.port, "GET", "/channels/text/sessions")[0]
            except (ConnectionError, OSError):
                return None

        eventually(ready, lambda value: value == 200, "server startup")

    def stop(self, crash=False):
        if self.process is None or self.process.poll() is not None:
            return
        if crash:
            self.process.kill()
        else:
            self.process.terminate()
        try:
            self.process.wait(timeout=WAIT_SECONDS)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
            raise AssertionError("server did not close within fixture deadline") from None


@contextmanager
def fixture(language):
    with tempfile.TemporaryDirectory(prefix=f"solaris-contract-{language}-") as folder:
        with open(Path(folder) / "stderr.log", "w+") as log, Provider() as provider:
            thread = threading.Thread(target=provider.serve_forever, daemon=True)
            thread.start()
            service = Service(language, Path(folder) / "data", provider, log)
            try:
                service.start()
                yield service, provider
            except BaseException:
                log.seek(0)
                print(log.read())
                raise
            finally:
                for gate in provider.gates.values():
                    gate.set()
                try:
                    service.stop()
                finally:
                    provider.shutdown()
                    thread.join()


def check(language, session_ids):
    with fixture(language) as (service, provider):
        port = service.port
        transcript = {}
        identities = iter(session_ids)
        _, denied = expect(port, "GET", "/channels/text/sessions", 401, token="wrong")
        transcript["unauthenticated"] = denied

        def create():
            path = f"/channels/text/sessions/{next(identities)}"
            headers, view = expect(port, "PUT", path, 201, {})
            assert next(v for k, v in headers.items() if k.lower() == "location") == path
            assert view["kind"] == "generation"
            assert view["capabilities"]["rewind"] is False
            transcript["session-shape"] = (sorted(view), view["capabilities"], view["active"], view["cancelRequested"])
            return path

        def submit(path, content):
            headers, receipt = expect(port, "POST", path + "/inputs", 202, {"requestId": "q", "content": content})
            assert receipt["status"] == "accepted"
            assert next(v for k, v in headers.items() if k.lower() == "location") == path + "/inputs/q"
            transcript["acceptance-shape"] = (sorted(receipt), receipt["progress"], receipt["cancelRequested"])
            return receipt

        def terminal(path):
            return eventually(lambda: expect(port, "GET", path + "/inputs/q", 200)[1],
                              lambda view: view["status"] in {"completed", "failed", "cancelled"}, "terminal input")

        path = create()
        expect(port, "PUT", path, 200, {})
        for method, suffix, body in (("GET", "/safe-points", None),
                                     ("POST", "/rewinds", {"operationId": "unsupported", "pointId": "point", "expectedHead": {"branchId": "branch", "head": "head"}})):
            _, unsupported = expect(port, method, path + suffix, 400, body)
            assert unsupported["error"]["code"] == "unsupported-capability", unsupported
        headers, method = expect(port, "PATCH", path, 405)
        assert next(v for k, v in headers.items() if k.lower() == "allow") == "GET, PUT, DELETE"
        transcript["method"] = method
        _, invalid = expect(port, "POST", path + "/inputs", 400, {"requestId": "q", "content": "held", "mode": "followUp"})
        transcript["generation-mode"] = invalid
        submit(path, "held")
        eventually(lambda: len(provider.requests("held")), lambda count: count == 1, "model started")
        _, duplicate = expect(port, "POST", path + "/inputs", 200, {"requestId": "q", "content": "must not replace original"})
        assert duplicate["requestId"] == "q"
        _, conflict = expect(port, "POST", path + "/inputs", 409, {"requestId": "q2", "content": "second"})
        transcript["second-input"] = conflict

        # Closing an SSE observer while the provider is held must not cancel work.
        observer = http.client.HTTPConnection("127.0.0.1", port, timeout=WAIT_SECONDS)
        observer.request("GET", path + "/inputs/q/events", headers={"Authorization": f"Bearer {API_TOKEN}"})
        stream = observer.getresponse()
        assert stream.status == 200 and stream.readline().strip() == b"event: snapshot"
        stream.close()
        observer.close()
        provider.gates["held"].set()
        completed = terminal(path)
        assert completed["status"] == "completed" and completed["output"] == {"text": "contract answer"}
        _, sse = expect(port, "GET", path + "/inputs/q/events", 200)
        assert sse.startswith("event: snapshot\n") and "event: result\n" in sse and "event: delta" not in sse
        assert len(provider.requests("held")) == 1
        transcript["completion"] = completed["output"]
        transcript["completion-shape"] = (sorted(completed), completed["progress"], completed["cancelRequested"])
        _, usage = expect(port, "GET", path + "/usage", 200)
        assert usage["totals"]["attempts"] == 1 and usage["totals"]["tokens"]["total"] == 22, usage
        assert usage["totals"]["tokens"]["cacheRead"]["observed"] is None
        _, scoped_usage = expect(port, "GET", path + "/usage?requestId=q", 200)
        assert scoped_usage["totals"] == usage["totals"]
        transcript["usage"] = usage["totals"]
        _, stopped_after_success = expect(port, "POST", path + "/cancellations", 200, {})
        transcript["success-before-cancel"] = stopped_after_success

        # A successful commit survives SIGKILL, and restart must not resample it.
        service.stop(crash=True)
        service.start()
        reopened = terminal(path)
        assert reopened["output"] == completed["output"] and reopened["commitSeq"] == completed["commitSeq"]
        assert len(provider.requests("held")) == 1
        assert expect(port, "GET", path + "/usage", 200)[1] == usage

        cancelled_path = create()
        submit(cancelled_path, "cancel")
        eventually(lambda: len(provider.requests("cancel")), lambda count: count == 1, "cancel call started")
        _, cancellation = expect(port, "POST", cancelled_path + "/cancellations", 200, {})
        assert cancellation["status"] == "cancelled"
        provider.gates["cancel"].set()
        assert provider.responded["cancel"].wait(WAIT_SECONDS), "cancelled provider attempt did not finish"
        cancelled = terminal(cancelled_path)
        assert cancelled["status"] == "cancelled" and "output" not in cancelled
        transcript["cancel-before-success"] = cancellation

        truncated_path = create()
        submit(truncated_path, "truncated")
        truncated = terminal(truncated_path)
        assert truncated["status"] == "failed" and truncated["error"]["code"] == "truncated-output" and "output" not in truncated
        transcript["truncated"] = (truncated["status"], truncated["error"])

        # Recovery settles an interrupted request without re-sending it: its
        # frozen attempt stays one `pending` record, the input closes as
        # failed/result-unknown, and no second provider call is made. A host
        # that wants the retry submits a new input explicitly.
        recovered_path = create()
        submit(recovered_path, "recover")
        eventually(lambda: len(provider.requests("recover")), lambda count: count == 1, "frozen request sent")
        service.stop(crash=True)
        service.start()
        recovered = terminal(recovered_path)
        assert recovered["status"] == "failed" and "output" not in recovered
        assert recovered["error"]["code"] == "result-unknown", recovered
        assert len(provider.requests("recover")) == 1, "recovery re-sampled the frozen request"
        _, recovered_usage = expect(port, "GET", recovered_path + "/usage", 200)
        assert recovered_usage["totals"]["attempts"] == 1, recovered_usage
        assert recovered_usage["totals"]["incompleteAttempts"] == 1
        assert recovered_usage["totals"]["tokens"]["input"]["observed"] is None
        assert recovered_usage["totals"]["tokens"]["total"] is None
        transcript["recovered-usage"] = recovered_usage["totals"]
        transcript["recovery"] = (recovered["status"], recovered["error"]["code"])
        transcript["provider-call-counts"] = dict(Counter(item["messages"][-1]["content"] for item in provider.calls))
        return transcript


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=["typescript", "rust", "python"])
    args = parser.parse_args()
    languages = args.languages or ["typescript", "rust", "python"]
    results = {}
    session_ids = [str(uuid.uuid4()) for _ in range(4)]
    for language in languages:
        results[language] = check(language, session_ids)
        print(f"{language}: HTTP, SSE, cancellation and SIGKILL recovery passed", flush=True)
    reference = results[languages[0]]
    assert all(result == reference for result in results.values()), results
    print(f"{len(languages)} implementations: {len(reference)} observable results match", flush=True)


if __name__ == "__main__":
    main()
