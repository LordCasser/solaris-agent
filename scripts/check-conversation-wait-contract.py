#!/usr/bin/env python3
"""Check same-tree wait admission and durable wakeups via native HTTP hosts."""
import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import json
from pathlib import Path
import re
import tempfile
import threading
import uuid

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("activity_contract", ROOT / "scripts/check-activity-contract.py")
activity = importlib.util.module_from_spec(spec)
spec.loader.exec_module(activity)
timeline, base = activity.timeline, activity.base
CASES = ("siblings", "cycle", "chain", "self", "ancestor", "message", "foreign", "cancel", "recovery")


def exchanges(payload):
    calls, results = {}, []
    for message in payload["messages"]:
        for call in message.get("tool_calls", []):
            calls[call["id"]] = call["function"]
        if message["role"] == "tool":
            function = calls[message["tool_call_id"]]
            try:
                data = json.loads(message["content"])
            except ValueError:
                data = {"text": message["content"]}
            results.append((function["name"], json.loads(function["arguments"]), data))
    return results


def label(payload):
    text = "\n".join(message.get("content") or "" for message in payload["messages"] if message["role"] == "user")
    worker = re.search(r"WAIT_CASE=(\w+);WORKER=([ABC])", text)
    if worker:
        return worker.group(1), worker.group(2)
    return re.search(r"WAIT_CASE=(\w+);MAIN", text).group(1), "main"


class Provider(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), ProviderHandler)
        self.lock = threading.Lock()
        self.calls, self.emissions, self.seen, self.errors = [], [], {}, []
        self.ids, self.parents, self.foreign = {}, {}, {}
        self.ready = {case: threading.Event() for case in CASES}
        self.finish_b = {case: threading.Event() for case in CASES}
        self.send_message = threading.Event()

    def snapshot(self):
        with self.lock:
            return list(self.calls), list(self.emissions), dict(self.seen), list(self.errors)

    def action(self, payload):
        case, who = label(payload)
        history = exchanges(payload)
        with self.lock:
            self.calls.append((case, who, payload))
            self.seen[(case, who)] = history
        if who == "main":
            for name, args, data in history:
                if name == "conversation_create":
                    key = args["key"]
                    assert data["wait"] == {"conversationIds": [data["conversationId"]], "wait": True}, data
                    self.ids.setdefault(case, {})[key] = data["conversationId"]
            ids = self.ids.get(case, {})
            if not ids:
                workers = "ABC" if case == "chain" else "AB" if case in ("siblings", "cycle", "message", "cancel", "recovery") else "A"
                return [("conversation_create", {"key": key, "target": "worker", "material": f"WAIT_CASE={case};WORKER={key}"}) for key in workers]
            self.ready[case].set()
            if case == "message" and not any(name == "conversation_message" for name, _, _ in history):
                assert self.send_message.wait(30), "test did not release message sender"
                return [("conversation_message", {"mode": "send", "conversationId": ids["A"], "content": "Resume independent work; the peer is still running."})]
            statuses = {item["conversationId"]: item["status"] for name, _, data in history
                        if name == "conversation_observe" for item in data.get("items", [])}
            unfinished = [cid for cid in ids.values() if statuses.get(cid) not in ("completed", "failed", "cancelled")]
            return [("conversation_observe", {"conversationIds": unfinished, "wait": True})] if unfinished else "done"

        assert self.ready[case].wait(30), "parent did not expose creation receipts"
        ids = self.ids[case]
        previous = [data for name, _, data in history if name in ("conversation_observe", "conversation_cancel")]
        if previous:
            return [("end", {"answer": "done"})]
        if who == "B" and case in ("siblings", "message", "cancel", "recovery"):
            assert self.finish_b[case].wait(30), "test did not release target response"
            return [("end", {"answer": "done"})]
        if case == "self":
            target = ids[who]
        elif case == "ancestor":
            target = self.parents[case]
        elif case == "foreign":
            target = self.foreign[case]
        elif case == "chain":
            target = ids[{"A": "B", "B": "C", "C": "A"}[who]]
        else:
            target = ids["B" if who == "A" else "A"]
        return [("conversation_cancel", {"conversationId": target})] if case == "cancel" else [("conversation_observe", {"conversationIds": [target], "wait": True})]


class ProviderHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def handle(self):
        try:
            super().handle()
        except ConnectionResetError:
            pass  # A deliberate SIGKILL can reset the provider keep-alive socket.

    def do_POST(self):
        try:
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert self.path == "/v1/chat/completions"
            assert self.headers["Authorization"] == "Bearer " + base.MODEL_KEY
            action = self.server.action(payload)
            case, who = label(payload)
            with self.server.lock:
                self.server.emissions.append((case, who, action))
            delta = ({"content": action} if isinstance(action, str) else {"tool_calls": [
                {"index": index, "id": f"{name}-{len(exchanges(payload))}-{index}", "type": "function",
                 "function": {"name": name, "arguments": json.dumps(args)}} for index, (name, args) in enumerate(action)]})
            frames = [{"choices": [{"index": 0, "delta": delta, "finish_reason": None}]},
                      {"choices": [{"index": 0, "delta": {}, "finish_reason": "stop" if isinstance(action, str) else "tool_calls"}]}]
            data = ("".join("data: " + json.dumps(frame) + "\n\n" for frame in frames) + "data: [DONE]\n\n").encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass  # The recovery case deliberately kills the caller.
        except Exception as error:
            with self.server.lock:
                self.server.errors.append(repr(error))
            raise


@contextmanager
def fixture(language):
    with tempfile.TemporaryDirectory(prefix=f"solaris-wait-{language}-") as directory:
        with open(Path(directory) / "stderr.log", "w+") as log, Provider() as provider:
            thread = threading.Thread(target=provider.serve_forever, daemon=True)
            thread.start()
            service = timeline.Service(language, Path(directory) / "data", provider, log, 8192)
            try:
                service.start()
                yield service, provider
            except BaseException:
                log.seek(0)
                print(log.read())
                raise
            finally:
                provider.send_message.set()
                for gate in [*provider.ready.values(), *provider.finish_b.values()]:
                    gate.set()
                try:
                    service.stop()
                finally:
                    provider.shutdown()
                    thread.join()


def check(language):
    with fixture(language) as (service, provider):
        client = timeline.Client(service)
        outcomes = {}
        for case in CASES:
            path, view = client.create("wait")
            provider.parents[case] = view["conversationId"]
            if case == "foreign":
                _, foreign = client.create("wait")
                provider.foreign[case] = foreign["conversationId"]
            observer = activity.Observer(service, path + "/events")
            try:
                client.submit(path, "q", f"WAIT_CASE={case};MAIN", view["branch"]["branchId"])
                if case in ("siblings", "message", "recovery"):
                    def admitted(events):
                        ids = provider.ids.get(case, {})
                        return any(event["type"] == "tool" and event["conversationId"] == ids.get("A")
                                   and event["name"] == "conversation_observe" and event.get("startedAt") is not None
                                   and event.get("endedAt") is None for event in events)
                    base.eventually(observer.snapshot, admitted, "durable peer wait admission")
                    calls = provider.snapshot()[0]
                    assert sum(c == case and who == "A" for c, who, _ in calls) == 1, "waiting must not resample A"
                    if case == "message":
                        provider.send_message.set()
                        history = base.eventually(lambda: provider.snapshot()[2].get((case, "A"), []),
                                                  lambda values: any(name == "conversation_observe" for name, _, _ in values), "message wakeup receipt")
                        data = next(data for name, _, data in history if name == "conversation_observe")
                        assert data["reason"] == "message" and data["items"][0]["status"] == "working", data
                    if case == "recovery":
                        observer.close()
                        observer = None
                        refs = {item["requestRef"] for item in client.call("GET", path + "/activity")["requests"]}
                        service.stop(crash=True)
                        service.env["SOLARIS_RECOVER"] = "0"
                        count = len(provider.snapshot()[0])
                        service.start()
                        assert {item["requestRef"] for item in client.call("GET", path + "/activity")["requests"]} == refs
                        assert len(provider.snapshot()[0]) == count, "read-only restart resumed work"
                        service.stop()
                        service.env["SOLARIS_RECOVER"] = "1"
                        service.start()
                        base.eventually(lambda: provider.snapshot()[0],
                                        lambda values: sum(c == case and who == "B" for c, who, _ in values) == 2, "explicit recovery dispatch")
                    provider.finish_b[case].set()
                elif case == "cancel":
                    base.eventually(lambda: provider.snapshot()[2].get((case, "A"), []),
                                    lambda values: any(name == "conversation_cancel" for name, _, _ in values), "sibling cancellation denied")
                    provider.finish_b[case].set()
                assert client.terminal(path, "q")["status"] == "completed"
                client.idle(path)
            finally:
                if observer:
                    observer.close()

            calls, emissions, seen, errors = provider.snapshot()
            assert not errors, errors
            worker_results = {who: [data for name, _, data in history if name == "conversation_observe"]
                              for (c, who), history in seen.items() if c == case and who != "main"}
            cycle_errors = [(who, data["error"]) for who, values in worker_results.items() for data in values
                            if isinstance(data, dict) and data.get("error", {}).get("code") == "wait-deadlock"]
            if case in ("cycle", "chain", "self", "ancestor"):
                assert len(cycle_errors) == 1, (case, worker_results)
                who, error = cycle_errors[0]
                details = error["details"]
                assert set(details) == {"constraint", "conversationId", "targetConversationId"}, details
                assert details["constraint"] == "wait-cycle" and details["conversationId"] == provider.ids[case][who]
                target = (provider.parents[case] if case == "ancestor" else provider.ids[case][who] if case == "self"
                          else provider.ids[case][{"A": "B", "B": "C", "C": "A"}[who]] if case == "chain"
                          else provider.ids[case]["B" if who == "A" else "A"])
                assert details["targetConversationId"] == target
            elif case == "foreign":
                assert "conversation-forbidden" in json.dumps(worker_results["A"]), worker_results
            elif case == "cancel":
                assert "conversation-forbidden" in json.dumps(seen[(case, "A")]), seen[(case, "A")]
            else:
                data = worker_results["A"][0]
                assert data["reason"] == ("message" if case == "message" else "completed"), data
            created = [args for c, who, actions in emissions if c == case and who == "main" and isinstance(actions, list)
                       for name, args in actions if name == "conversation_create"]
            assert len(created) == len(provider.ids[case]), "creation replayed"
            assert sum(c == case and who == "A" for c, who, _ in calls) == 2, "A was sampled while waiting or replayed after recovery"
            states = client.call("GET", path + "/activity")["conversations"]
            assert all(item["status"] == "completed" for item in states), states
            outcomes[case] = {"completed": True, "cycleErrors": len(cycle_errors), "children": len(created),
                              "aModelCalls": 2, "bModelCalls": sum(c == case and who == "B" for c, who, _ in calls)}
    return outcomes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=["typescript", "python", "rust"])
    results = {}
    for language in parser.parse_args().languages or ["typescript", "python", "rust"]:
        results[language] = check(language)
        print(f"{language}: same-tree waits, cycle rejection and durable wakeups passed", flush=True)
    assert all(value == next(iter(results.values())) for value in results.values()), results
    print(f"{len(results)} implementations: {len(next(iter(results.values())))} conversation wait results match", flush=True)


if __name__ == "__main__":
    main()
