#!/usr/bin/env python3
"""Drive native timeline fixtures through HTTP, SSE and a controlled provider.

See timeline-contract-fixture.md. This uses real local processes and SIGKILL;
it does not claim real provider/MCP or host power-loss validation.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
from urllib.parse import urlencode
import uuid


ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("http_contract", ROOT / "scripts/check-http-contract.py")
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)
COMMANDS = {
    "typescript": ["node", str(ROOT / "typescript/dist/test/timeline-contract-server.js")],
    "python": [str(ROOT / "python/.venv/bin/python"), str(ROOT / "python/scripts/timeline-contract-server.py")],
    "rust": [str(ROOT / "rust/target/debug/examples/timeline_contract_server")],
}
SUMMARY = "任务与约束\n历史任务。\n事实与证据\n已保存历史记录。\n已完成动作\n历史回答已提交。\n未决问题\n无记录\n当时的工作位置\n无记录"


class Provider(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), ProviderHandler)
        self.calls = []
        self.lock = threading.Lock()
        self.gates = {key: threading.Event() for key in ("held", "recover", "phase-final")}
        self.overflow_once = set()

    def matching(self, predicate):
        with self.lock:
            return [item for item in self.calls if predicate(item)]


def last_user(payload):
    return next(message["content"] for message in reversed(payload["messages"]) if message["role"] == "user")


def is_summary(payload):
    return any(message["role"] == "system" and "Summarize only" in message["content"] for message in payload["messages"])


class ProviderHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def handle(self):
        try:
            super().handle()
        except ConnectionResetError:
            pass  # A deliberately killed process can reset its provider connection.

    def do_POST(self):
        assert self.path == "/v1/chat/completions", self.path
        assert self.headers.get("Authorization") == f"Bearer {base.MODEL_KEY}"
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append(payload)
        content = last_user(payload)
        with self.server.lock:
            overflow = not is_summary(payload) and content in self.server.overflow_once
            if overflow:
                self.server.overflow_once.remove(content)
        if overflow:
            data = json.dumps({"error": {"code": "context_length_exceeded", "message": "Controlled context overflow"}}).encode()
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            self.wfile.flush()
            return
        gate = self.server.gates.get("phase-final" if content.startswith("phase-final|") else content)
        if gate is not None and not gate.wait(30):
            return
        tools = {item["function"]["name"] for item in payload.get("tools", [])}
        if is_summary(payload):
            delta, reason = {"content": SUMMARY}, "stop"
        elif "end" in tools:
            name = "end" if any(message["role"] == "tool" for message in payload["messages"]) else "lookup"
            arguments = {"answer": "evidence"} if name == "end" else {"query": "evidence"}
            delta = {"tool_calls": [{"index": 0, "id": name + "-same-provider-call", "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}]}
            reason = "tool_calls"
        else:
            text = "flow done" if content.startswith("phase-final|") else "answer:" + content
            if content.startswith("long-"):
                text += " historical-detail" * 160
            delta, reason = {"content": text}, "stop"
        frames = [
            {"choices": [{"index": 0, "delta": delta, "finish_reason": None}]},
            {"choices": [{"index": 0, "delta": {}, "finish_reason": reason}]},
            {"choices": [], "usage": {"prompt_tokens": 20, "completion_tokens": 12, "total_tokens": 32}},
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
            pass  # The fixture deliberately cancels or kills this request's owner.


class Service(base.Service):
    def __init__(self, language, directory, provider, log, context_tokens):
        super().__init__(language, directory, provider, log)
        self.command = COMMANDS[language]
        self.env["SOLARIS_CONTEXT_TOKENS"] = str(context_tokens)

    def start(self):
        self.process = subprocess.Popen(self.command, cwd=ROOT, env=self.env, stdout=self.log, stderr=self.log)

        def ready():
            assert self.process.poll() is None, "timeline fixture exited; inspect stderr"
            try:
                return base.request(self.port, "GET", "/channels/chat/sessions")[0]
            except (ConnectionError, OSError):
                return None

        base.eventually(ready, lambda status: status == 200, "timeline fixture startup")


@contextmanager
def fixture(language, context_tokens=8192):
    with tempfile.TemporaryDirectory(prefix=f"solaris-timeline-{language}-") as directory:
        with open(Path(directory) / "stderr.log", "w+") as log, Provider() as provider:
            thread = threading.Thread(target=provider.serve_forever, daemon=True)
            thread.start()
            service = Service(language, Path(directory) / "data", provider, log, context_tokens)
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


class Client:
    def __init__(self, service):
        self.service = service

    def call(self, method, path, status=200, body=None):
        return base.expect(self.service.port, method, path, status, body)[1]

    def create(self, channel="chat"):
        path = f"/channels/{channel}/sessions/{uuid.uuid4()}"
        view = self.call("PUT", path, 201, {})
        assert view["capabilities"]["rewind"] is True and not view["active"]
        assert set(view["branch"]) == {"branchId", "head"}
        return path, view

    def submit(self, path, request_id, content, branch_id, status=202):
        return self.call("POST", path + "/inputs", status, {"requestId": request_id, "content": content, "branchId": branch_id})

    def terminal(self, path, request_id):
        return base.eventually(lambda: self.call("GET", path + "/inputs/" + request_id),
                               lambda view: view["status"] in {"completed", "failed", "cancelled", "discarded"}, "terminal timeline input")

    def idle(self, path):
        return base.eventually(lambda: self.call("GET", path), lambda view: not view["active"], "timeline local completion")

    def pages(self, path, resource, **query):
        items = []
        first = None
        while True:
            page = self.call("GET", path + "/" + resource + ("?" + urlencode(query) if query else ""))
            if first is None:
                first = page
            if resource == "messages":
                assert (page["branchId"], page["head"], page["untilCommit"]) == (first["branchId"], first["head"], first["untilCommit"])
            items.extend(page["items"])
            if "cursor" not in page:
                return items, first
            query = {"cursor": page["cursor"]}

    def points(self, path):
        return self.pages(path, "safe-points")[0]

    def rewind(self, path, point, operation_id=None, expected=None, status=201):
        args = {"operationId": operation_id or str(uuid.uuid4()), "pointId": point["pointId"],
                "expectedHead": expected or self.call("GET", path)["branch"]}
        return args, self.call("POST", path + "/rewinds", status, args)


def assert_error(value, code):
    assert value["error"]["code"] == code, value


def users(messages):
    return [item["content"] for item in messages if item["role"] == "user"]


def check_interactive(language):
    with fixture(language) as (service, provider):
        client = Client(service)
        path, initial = client.create()
        branch_a = initial["branch"]["branchId"]
        start = client.points(path)
        assert len(start) == 1 and start[0]["kind"] == "interactive-start"
        other_path, _ = client.create()
        foreign = client.points(other_path)[0]
        assert_error(client.rewind(path, foreign, status=404)[1], "rewind-point-not-found")
        client.call("POST", path + "/inputs", 400, {"requestId": "missing", "content": "not accepted"})
        points = {}
        for request_id in ("A1", "A2", "A3"):
            client.submit(path, request_id, request_id, branch_a)
            completed = client.terminal(path, request_id)
            assert completed["status"] == "completed" and completed["branchId"] == branch_a
            assert isinstance(completed["historyHead"], str)
            client.idle(path)
            points[request_id] = next(point for point in client.points(path) if point.get("requestId") == request_id)
        original, original_page = client.pages(path, "messages", limit=2)
        assert users(original) == ["A1", "A2", "A3"]
        first = client.call("GET", path + "/messages?limit=1")
        old_branch = client.call("GET", path)["branch"]
        count_before = len(provider.calls)
        args, receipt = client.rewind(path, points["A2"], expected=old_branch)
        branch_b = receipt["branch"]["branchId"]
        assert branch_b != branch_a and receipt["from"] == old_branch
        assert set(receipt) == {"operationId", "pointId", "from", "branch", "commitSeq"}
        assert client.call("GET", path)["branch"] == receipt["branch"] and not client.call("GET", path)["active"]
        assert client.call("POST", path + "/rewinds", 200, args) == receipt
        assert_error(client.call("POST", path + "/rewinds", 409, {**args, "operationId": "stale-cas"}), "stale-branch")
        assert_error(client.call("POST", path + "/rewinds", 409, {**args, "pointId": points["A1"]["pointId"]}), "rewind-id-conflict")
        assert_error(client.submit(path, "stale", "never sampled", branch_a, 409), "stale-branch")
        assert_error(client.call("POST", path + "/cancellations", 409, {"branchId": branch_a}), "stale-branch")
        client.call("POST", path + "/cancellations", 400, {})
        old = client.submit(path, "A3", "do not replace", branch_b, 200)
        assert old["branchId"] == branch_a and old["status"] == "completed"
        client.call("POST", path + "/inputs", 400, {"requestId": "bad-continuation", "branchId": branch_b, "continuation": True})
        assert len(provider.calls) == count_before, "rewind/read/retry dispatched work"

        client.submit(path, "B4", "B4", branch_b)
        assert client.terminal(path, "B4")["status"] == "completed"
        client.idle(path)
        payload = provider.matching(lambda value: not is_summary(value) and last_user(value) == "B4")[-1]
        assert users(payload["messages"]) == ["A1", "A2", "B4"], payload
        current, _ = client.pages(path, "messages", limit=2)
        assert users(current) == ["A1", "A2", "B4"]
        assert [item["messageId"] for item in current[:4]] == [item["messageId"] for item in original[:4]]
        assert client.pages(path, "messages", branchId=branch_a, head=original_page["head"])[0] == original
        remaining, _ = client.pages(path, "messages", cursor=first["cursor"])
        assert first["items"] + remaining == original, "cursor switched to current"
        client.call("GET", path + "/messages?" + urlencode({"cursor": first["cursor"], "branchId": branch_b}), 400)
        old_sse = client.call("GET", path + "/inputs/A3/events")
        events = [json.loads(line[6:]) for line in old_sse.splitlines() if line.startswith("data: ")]
        assert events and all(event["input"]["branchId"] == branch_a for event in events)
        assert events[0]["input"]["historyHead"] == old["historyHead"]

        latest = client.call("GET", path)["branch"]
        assert client.call("POST", path + "/rewinds", 200, args) == receipt
        assert client.call("GET", path)["branch"] == latest, "idempotent retry rewound B"
        _, c = client.rewind(path, points["A2"])
        _, d = client.rewind(path, points["A2"], expected=c["branch"])
        assert c["branch"]["head"] == d["branch"]["head"] and c["branch"]["branchId"] != d["branch"]["branchId"]
        assert_error(client.rewind(path, points["A2"], expected=c["branch"], status=409)[1], "stale-branch")
        assert client.call("POST", path + "/rewinds", 200, args) == receipt
        assert client.call("GET", path)["branch"] == d["branch"]
        race = [{"operationId": str(uuid.uuid4()), "pointId": point["pointId"], "expectedHead": d["branch"]}
                for point in (points["A1"], points["A2"])]
        with ThreadPoolExecutor(max_workers=2) as pool:
            competing = list(pool.map(lambda body: base.request(service.port, "POST", path + "/rewinds", body), race))
        assert sorted(item[0] for item in competing) == [201, 409], competing
        d = next(item[2] for item in competing if item[0] == 201)
        assert_error(next(item[2] for item in competing if item[0] == 409), "stale-branch")
        count_before = len(provider.calls)
        service.stop(crash=True)
        service.start()
        assert client.call("GET", path)["branch"] == d["branch"]
        assert not client.call("GET", path)["active"]
        assert client.call("POST", path + "/rewinds", 200, args) == receipt
        assert client.pages(path, "messages", branchId=branch_a, head=original_page["head"])[0] == original
        assert len(provider.calls) == count_before, "empty branch resumed without new input"
        usage = client.call("GET", path + "/usage")
        assert usage["totals"]["attempts"] == 4 and usage["totals"]["tokens"]["total"] == 128, usage
        assert client.call("GET", path + "/usage?requestId=A3")["totals"]["tokens"]["total"] == 32
        assert client.call("GET", path + "/usage?requestId=B4")["totals"]["tokens"]["total"] == 32
        return {"oldUsers": users(original), "newUsers": users(current), "calls": len(provider.calls),
                "receiptKeys": sorted(receipt), "messageKeys": sorted(original_page), "safePointKeys": sorted(points["A1"])}


def check_cancellation_recovery(language):
    with fixture(language) as (service, provider):
        client = Client(service)
        path, view = client.create()
        branch = view["branch"]["branchId"]
        point = client.points(path)[0]
        client.submit(path, "held", "held", branch)
        base.eventually(lambda: len(provider.matching(lambda value: last_user(value) == "held")), lambda count: count == 1, "held request")
        assert_error(client.rewind(path, point, status=409)[1], "rewind-busy")
        client.call("POST", path + "/inputs", 202, {"requestId": "queued", "content": "never sampled", "mode": "followUp", "branchId": branch})
        assert_error(client.rewind(path, point, status=409)[1], "rewind-busy")
        held = client.call("GET", path + "/inputs/held")
        cancelled = client.call("POST", path + "/cancellations", 200, {"branchId": branch, "turnId": held["turnId"]})
        provider.gates["held"].set()
        assert client.terminal(path, "held")["status"] == "cancelled"
        assert client.terminal(path, "queued")["status"] == "discarded"
        client.idle(path)
        _, receipt = client.rewind(path, point)
        assert client.call("POST", path + "/cancellations", 200, {"branchId": branch, "turnId": held["turnId"]}) == cancelled
        assert client.call("GET", path)["branch"] == receipt["branch"]
        assert not provider.matching(lambda value: last_user(value) == "never sampled")
        client.submit(path, "recover", "recover", receipt["branch"]["branchId"])
        base.eventually(lambda: len(provider.matching(lambda value: last_user(value) == "recover")), lambda count: count == 1, "recovery frozen request")
        service.stop(crash=True)
        service.start()
        base.eventually(lambda: len(provider.matching(lambda value: last_user(value) == "recover")), lambda count: count == 2, "explicit fixture startup resume")
        samples = provider.matching(lambda value: last_user(value) == "recover")
        assert samples[0] == samples[1], "restart changed frozen payload"
        provider.gates["recover"].set()
        assert client.terminal(path, "recover")["status"] == "completed"
        assert users(client.pages(path, "messages")[0]) == ["recover"]
        return {"cancelled": True, "queuedDiscarded": True, "frozenRequests": len(samples), "calls": len(provider.calls)}


def check_workflow(language):
    with fixture(language) as (service, provider):
        client = Client(service)
        path, initial = client.create("flow")
        branch_a = initial["branch"]["branchId"]
        client.submit(path, "first", "investigate evidence", branch_a)
        finals = lambda: provider.matching(lambda value: last_user(value).startswith("phase-final|"))
        base.eventually(lambda: len(finals()), lambda count: count == 1, "parent checkpoint and final request")
        points = client.points(path)
        checkpoint = next(point for point in points if point["kind"] == "workflow-checkpoint")
        assert any(point["kind"] == "workflow-start" for point in points)
        assert_error(client.rewind(path, checkpoint, status=409)[1], "rewind-busy")
        provider.gates["phase-final"].set()
        first = client.terminal(path, "first")
        assert first["status"] == "completed", first
        assert first["output"]["names"] == ["lookup", "end"]
        client.idle(path)
        before = len(provider.calls)
        args, receipt = client.rewind(path, checkpoint)
        branch_b = receipt["branch"]["branchId"]
        assert not client.call("GET", path)["active"]
        client.call("POST", path + "/inputs", 400, {"requestId": "wrong-body", "content": "cannot replace seed", "branchId": branch_b})
        assert len(provider.calls) == before
        client.call("POST", path + "/inputs", 202, {"requestId": "continued", "branchId": branch_b, "continuation": True})
        continued = client.terminal(path, "continued")
        assert continued["status"] == "completed", continued
        assert continued["output"] == first["output"], "continuation reparsed/reinitialized/lost inherited facts"
        assert len(provider.calls) == before + 1, "continuation reran a settled investigation"
        assert last_user(finals()[0]) == last_user(finals()[1])
        client.idle(path)
        current = client.call("GET", path)["branch"]
        assert client.call("POST", path + "/rewinds", 200, args) == receipt
        assert client.call("GET", path)["branch"] == current
        original = client.submit(path, "first", "do not replace original", branch_b, 200)
        assert original["branchId"] == branch_a and original["output"] == first["output"]
        count = len(provider.calls)
        service.stop(crash=True)
        service.start()
        assert client.call("GET", path)["branch"] == current
        assert client.call("GET", path + "/inputs/continued")["output"] == first["output"]
        assert client.call("GET", path + "/inputs/first")["output"] == first["output"]
        assert len(provider.calls) == count
        usage = client.call("GET", path + "/usage")
        assert usage["totals"]["attempts"] == count and usage["totals"]["tokens"]["total"] == 32 * count, usage
        return {"names": continued["output"]["names"], "text": continued["output"]["text"],
                "calls": count, "safeKinds": sorted(point["kind"] for point in points), "continuationStable": True}


def check_compaction(language):
    with fixture(language) as (service, provider):
        # Exercise the established provider-overflow path twice while leaving
        # room for the summary source and mandatory retained input text.
        provider.overflow_once.update({"long-A4", "long-A6"})
        client = Client(service)
        path, initial = client.create()
        branch_a = initial["branch"]["branchId"]
        point = None
        for index in range(1, 7):
            name = f"long-A{index}"
            client.submit(path, name, name, branch_a)
            result = client.terminal(path, name)
            assert result["status"] == "completed", result
            client.idle(path)
            if index == 2:
                point = next(item for item in client.points(path) if item.get("requestId") == name)
        summaries = provider.matching(is_summary)
        assert len(summaries) >= 2, "fixture did not exercise rolling compaction"
        old, old_page = client.pages(path, "messages")
        assert users(old) == [f"long-A{index}" for index in range(1, 7)]
        frozen = list(provider.calls)
        _, receipt = client.rewind(path, point)
        assert len(provider.calls) == len(frozen), "rewind sampled a summary"
        client.submit(path, "B3", "B3", receipt["branch"]["branchId"])
        assert client.terminal(path, "B3")["status"] == "completed"
        client.idle(path)
        payload = provider.matching(lambda value: not is_summary(value) and last_user(value) == "B3")[-1]
        text = json.dumps(payload, ensure_ascii=False)
        assert "long-A1" in text and "long-A2" in text and "B3" in text
        assert all(f"long-A{index}" not in text for index in range(3, 7)), "future summary/history leaked across cut"
        assert users(client.pages(path, "messages")[0]) == ["long-A1", "long-A2", "B3"]
        # Compact the new branch too: the source and replacement must preserve
        # only its selected ancestry, even though A's future remains in JSONL.
        provider.overflow_once.add("long-B4")
        before_summary = len(provider.matching(is_summary))
        client.submit(path, "long-B4", "long-B4", receipt["branch"]["branchId"])
        result = client.terminal(path, "long-B4")
        assert result["status"] == "completed", result
        client.idle(path)
        assert len(provider.matching(is_summary)) > before_summary
        branch_payload = provider.matching(lambda value: not is_summary(value) and last_user(value) == "long-B4")[-1]
        branch_text = json.dumps(branch_payload, ensure_ascii=False)
        assert all(name in branch_text for name in ("long-A1", "long-A2", "B3", "long-B4"))
        assert all(f"long-A{index}" not in branch_text for index in range(3, 7))
        new_history, new_page = client.pages(path, "messages")
        assert users(new_history) == ["long-A1", "long-A2", "B3", "long-B4"]
        count = len(provider.calls)
        service.stop(crash=True)
        service.start()
        assert client.pages(path, "messages", branchId=branch_a, head=old_page["head"])[0] == old
        assert client.pages(path, "messages", branchId=new_page["branchId"], head=new_page["head"])[0] == new_history
        assert len(provider.calls) == count
        usage = client.call("GET", path + "/usage")
        assert usage["totals"]["attempts"] == count, usage
        assert usage["totals"]["incompleteAttempts"] == 3 and usage["totals"]["tokens"]["total"] is None, usage
        assert usage["totals"]["tokens"]["input"]["finalAttempts"] == count - 3, usage
        assert next(row for row in usage["byPurpose"] if row["purpose"] == "summary")["usage"]["attempts"] == len(provider.matching(is_summary))
        return {"rollingCompaction": True, "forkCompaction": True, "oldUsers": users(old), "newUsers": users(new_history), "reopenStable": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=list(COMMANDS))
    parser.add_argument("--case", choices=["interactive", "cancellation", "workflow", "compaction"])
    args = parser.parse_args()
    languages = args.languages or list(COMMANDS)
    checks = {"interactive": check_interactive, "cancellation": check_cancellation_recovery,
              "workflow": check_workflow, "compaction": check_compaction}
    if args.case:
        checks = {args.case: checks[args.case]}
    for name, check in checks.items():
        results = {language: check(language) for language in languages}
        assert all(result == results[languages[0]] for result in results.values()), (name, results)
        print(f"{name}: {len(languages)} implementations match {json.dumps(results[languages[0]], ensure_ascii=False)}", flush=True)
    print(f"{len(languages)} implementations: {len(checks)} timeline HTTP scenario groups passed", flush=True)


if __name__ == "__main__":
    main()
