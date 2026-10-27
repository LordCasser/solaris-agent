#!/usr/bin/env python3
"""Compare real-process journal recovery and corruption rejection across SDKs.

Native tests compare hot candidate validation to the full validator. This
independent check edits copies of actual committed JSONL and starts the public
HTTP hosts, so a valid final state cannot conceal an invalid middle batch.
Internal record encodings are fixture adapters, not a shared storage format.
"""
import argparse
from copy import deepcopy
import importlib.util
import json
from pathlib import Path
import subprocess
import uuid

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("timeline_contract", ROOT / "scripts/check-timeline-contract.py")
timeline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(timeline)


def rows_of(data):
    return [json.loads(line) for line in data.splitlines()]


def encoded(rows):
    return ("\n".join(json.dumps(row, ensure_ascii=False, separators=(",", ":")) for row in rows) + "\n").encode()


def entries(rows):
    for index, row in enumerate(rows):
        for change in row["changes"]:
            yield index, change


def replace_at(rows, index, change):
    batch = rows[index]["changes"]
    for offset, existing in enumerate(batch):
        if existing["id"] == change["id"]:
            batch[offset] = change
            return
    batch.append(change)


def corruption_cases(language, original):
    """Same semantic violations, applied to each SDK's committed encoding."""
    mutations = {}
    source = rows_of(original)

    rows = deepcopy(source)
    _, request = next((i, item) for i, item in entries(rows)
                      if item["id"].startswith("request:") and "payload" in item["value"])
    request = deepcopy(request)
    request["value"]["payload"]["maxOutputTokens"] += 1
    replace_at(rows, len(rows)-1, request)
    mutations["frozen-request-rewrite"] = encoded(rows)

    rows = deepcopy(source)
    born, message = next((i, item) for i, item in entries(rows)
                         if item["id"].startswith("message:") and item["value"].get("role") == "assistant")
    # Rewrite and then restore the same message. The final folded state is the
    # original one; only validation of every complete middle batch rejects it.
    changed = deepcopy(message)
    changed["value"]["content"] = "forged middle history"
    assert born + 1 < len(rows)-1
    replace_at(rows, born+1, changed)
    replace_at(rows, len(rows)-1, deepcopy(message))
    mutations["middle-message-rewrite-restored-at-end"] = encoded(rows)

    rows = deepcopy(source)
    _, point = next((i, item) for i, item in entries(rows)
                   if item["id"].startswith(("point:", "safe-point:"))) if language != "typescript" else (None, None)
    if language == "typescript":
        row = next(row for row in rows if row.get("point"))
        row["point"]["kind"] = "workflow-checkpoint"
    else:
        point["value"]["kind"] = "workflow-checkpoint"
    mutations["forged-safe-point-kind"] = encoded(rows)

    rows = deepcopy(source)
    invalid_head = str(uuid.uuid4())
    if language == "typescript":
        next(row for row in rows if row.get("rewind"))["rewind"]["expectedHead"]["head"] = invalid_head
    else:
        _, item = next((i, item) for i, item in entries(rows) if item["id"].startswith("rewind:"))
        receipt = item["value"].get("receipt", item["value"])
        receipt["from"]["head"] = invalid_head
    mutations["rewind-receipt-source-mismatch"] = encoded(rows)

    rows = deepcopy(source)
    index, message = next((i, item) for i, item in entries(rows)
                          if item["id"].startswith("message:") and item["value"].get("role") == "assistant")
    rows[index]["changes"] = [item for item in rows[index]["changes"] if item["id"] != message["id"]]
    mutations["missing-original-message-with-summary-present"] = encoded(rows)

    # The replacement summary and accepted input are real committed facts;
    # only their frozen attribution is forged, not their JSON representation.
    rows = deepcopy(source)
    saved = {item["id"]: item["value"] for _, item in entries(rows)}
    spans = [(key, value) for key, value in saved.items()
             if key.startswith("compaction:") and value.get("replacement")]
    key, span = spans[0]
    other = next(value for _, value in spans if value["summary"] != span["summary"])
    replace_at(rows, len(rows)-1, {"id": key, "value": {**span, "summary": other["summary"]}})
    mutations["adopted-summary-reference-rebinding"] = encoded(rows)

    rows = deepcopy(source)
    accepted = next(value for key, value in saved.items()
                    if key.startswith("input:") and value.get("turnId"))
    alias = {**accepted, "requestId": "forged-source-alias", "submissionId": str(uuid.uuid4())}
    replace_at(rows, len(rows)-1, {"id": "input:forged-source-alias", "value": alias})
    mutations["same-content-input-source-rebinding"] = encoded(rows)
    return mutations


def rejected_on_start(service, path, damaged):
    path.write_bytes(damaged)
    log_start = service.log.tell()
    service.process = subprocess.Popen(service.command, cwd=ROOT, env=service.env,
                                       stdout=service.log, stderr=service.log)
    try:
        code = service.process.wait(timeout=15)
    except subprocess.TimeoutExpired:
        service.stop()
        raise AssertionError("corrupt journal was accepted by the public host") from None
    service.log.seek(log_start)
    details = service.log.read()
    service.log.seek(0, 2)
    assert code != 0 and "corrupt-session" in details, details
    return "corrupt-session"


def check(language):
    with timeline.fixture(language) as (service, provider):
        provider.overflow_once.update({"long-A4", "long-A6"})
        client = timeline.Client(service)
        path, initial = client.create()
        branch = initial["branch"]["branchId"]
        for index in range(1, 7):
            name = f"long-A{index}"
            client.submit(path, name, name, branch)
            assert client.terminal(path, name)["status"] == "completed"
            client.idle(path)
        assert len(provider.matching(timeline.is_summary)) >= 2
        old, old_page = client.pages(path, "messages")
        point = next(point for point in client.points(path) if point.get("requestId") == "long-A2")
        operation, receipt = client.rewind(path, point)
        client.submit(path, "B3", "B3", receipt["branch"]["branchId"])
        assert client.terminal(path, "B3")["status"] == "completed"
        client.idle(path)
        new, new_page = client.pages(path, "messages")
        calls = len(provider.calls)
        service.stop(crash=True)
        journals = list(Path(service.env["SOLARIS_DATA_DIR"]).rglob("*.jsonl"))
        assert len(journals) == 1, journals
        journal = journals[0]
        original = journal.read_bytes()
        mutations = corruption_cases(language, original)
        results = {}
        for name, damaged in mutations.items():
            results[name] = rejected_on_start(service, journal, damaged)
            assert len(provider.calls) == calls, "corrupt recovery dispatched a model"

        # An incomplete uncommitted tail is repairable; complete invalid rows
        # above are not. The old and selected branch must remain unchanged.
        journal.write_bytes(original + b'{"version":1,"seq":')
        service.start()
        assert client.pages(path, "messages", branchId=branch, head=old_page["head"])[0] == old
        assert client.pages(path, "messages", branchId=new_page["branchId"], head=new_page["head"])[0] == new
        assert client.call("POST", path + "/rewinds", 200, operation) == receipt
        assert len(provider.calls) == calls
        assert journal.read_bytes() == original
        results["partial-tail-repair-preserves-both-branches"] = "unchanged"
        return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=list(timeline.COMMANDS))
    args = parser.parse_args()
    languages = args.languages or list(timeline.COMMANDS)
    results = {language: check(language) for language in languages}
    first = next(iter(results.values()))
    assert all(result == first for result in results.values()), results
    for name, outcome in first.items():
        print(f"{name}: {len(results)} implementations match ({outcome})")
    print(f"{len(results)} implementations: {len(first)} journal recovery/corruption scenarios passed")


if __name__ == "__main__":
    main()
