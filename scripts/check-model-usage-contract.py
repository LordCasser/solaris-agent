#!/usr/bin/env python3
"""Compare provider/model identity and usage through each language's public SDK.

Build TypeScript and Rust's model_usage_contract example first. These controlled
fixtures do not contact providers. Native tests cover retries, summaries, loop
rounds, rewind, authorization races and journal failure injection separately.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess


ROOT = Path(__file__).resolve().parents[1]
COMMANDS = {
    "typescript": ["node", str(ROOT / "typescript/dist/test/model-usage-contract-runner.js")],
    "python": [str(ROOT / "python/.venv/bin/python"), str(ROOT / "python/scripts/model-usage-contract-runner.py")],
    "rust": [str(ROOT / "rust/target/debug/examples/model_usage_contract")],
}


def at(value, path):
    for part in path.split("."):
        value = value[part]
    return value


def check(language, cases):
    process = subprocess.run(COMMANDS[language], input=json.dumps({"cases": cases}),
                             text=True, capture_output=True, timeout=120, cwd=ROOT,
                             env={**os.environ, "PYTHONPATH": str(ROOT / "python/src")})
    assert process.returncode == 0, (language, process.stdout, process.stderr)
    rows = json.loads(process.stdout)["cases"]
    assert [row["id"] for row in rows] == [case["id"] for case in cases], language
    normalized = []
    for case, row in zip(cases, rows):
        usage = row["usage"]
        assert row["coldUsage"] == usage, (language, case["id"], "cold facts changed")
        scoped = row["scopeUsage"]
        assert scoped["scope"] == {**usage["scope"], "requestId": "input"}, (language, case["id"], scoped)
        assert {k: v for k, v in scoped.items() if k != "scope"} == {k: v for k, v in usage.items() if k != "scope"}, (language, case["id"], "input scope differs")
        assert usage["scope"] == {"channel": "usage", "sessionId": case["id"]}, (language, case["id"], usage["scope"])
        assert type(usage["snapshot"]["commitSeq"]) is int and usage["snapshot"]["commitSeq"] > 0, (language, case["id"], usage)
        assert row["unchanged"] is True, (language, case["id"], "read mutated journal")
        for path, expected in case["expected"].items():
            assert at(usage, path) == expected, (language, case["id"], path, at(usage, path), expected)
        keys = sorted({step["model"] for step in case["steps"]}, key=lambda key: key.encode("utf-8"))
        assert [group["model"] for group in usage["byModel"]] == keys, (language, case["id"], "model identity/order")
        assert row["wireModels"] == ["same-wire"] * len(case["steps"]), (language, case["id"], row["wireModels"])
        assert set(row["authorizedModels"]) == set(keys), (language, case["id"], row["authorizedModels"], keys)
        assert row["errors"] == {
            "unknownQuery": {"status": 400, "code": "invalid-usage-scope"},
            "missingScope": {"status": 404, "code": "usage-scope-not-found"},
        }, (language, case["id"], row["errors"])
        normalized.append({k: v for k, v in usage.items() if k not in ("scope", "snapshot")})
    return normalized


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=list(COMMANDS))
    args = parser.parse_args()
    languages = args.languages or list(COMMANDS)
    cases = json.loads((ROOT / "scripts/model-usage-contract-cases.json").read_text())
    outputs = {language: check(language, cases) for language in languages}
    for i, case in enumerate(cases):
        values = {language: rows[i] for language, rows in outputs.items()}
        assert all(value == values[languages[0]] for value in values.values()), (case["id"], values)
        print(f"{case['name']}: {len(languages)} implementations match", flush=True)
    print(f"{len(languages)} implementations: {len(cases)} model/usage scenarios passed", flush=True)


if __name__ == "__main__":
    main()
