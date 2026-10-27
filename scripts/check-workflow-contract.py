#!/usr/bin/env python3
"""Compare native SDK workflow behavior using identical controlled responses.

Build TypeScript and Rust's workflow_contract example first. Each language's
small adapter uses public SDK operations and prints a JSON transcript. Package
consumption, MCP transport, and process fault injection have separate tests.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess


ROOT = Path(__file__).resolve().parents[1]
COMMANDS = {
    "typescript": ["node", str(ROOT / "typescript/dist/test/workflow-contract-runner.js")],
    "python": [str(ROOT / "python/.venv/bin/python"), str(ROOT / "python/scripts/workflow-contract-runner.py")],
    "rust": [str(ROOT / "rust/target/debug/examples/workflow_contract")],
}


def check_case(language, case):
    process = subprocess.run(
        COMMANDS[language], input=json.dumps(case["input"]), text=True,
        capture_output=True, timeout=30, cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT / "python/src")},
    )
    assert process.returncode == 0, (language, case["id"], process.stdout, process.stderr)
    transcript = json.loads(process.stdout)
    expected = case["expected"]
    for key, value in expected.items():
        assert transcript.get(key) == value, (language, case["id"], key, transcript.get(key), value)
    if transcript["modelCalls"]:
        assert transcript["endDeclared"] is True, (language, case["id"], "missing end schema/system obligation")
    if transcript["status"] == "completed":
        assert transcript["candidateMatchesEnd"] is True, (language, case["id"], "candidate provenance")
    assert transcript["reopenStable"] is True, (language, case["id"], "reopened facts changed")
    assert transcript["readModelCalls"] == 0, (language, case["id"], "read triggered execution")
    assert len(transcript["correctionHistories"]) == transcript["modelCalls"], (language, case["id"], "missing request history")
    # Internal identities and commit granularity are not a cross-language format.
    return {key: transcript.get(key) for key in (
        "status", "code", "candidate", "modelCalls", "toolExecutions", "facts",
        "endDeclared", "candidateMatchesEnd", "reopenStable", "readModelCalls",
        "correctionHistories",
    )}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=list(COMMANDS))
    args = parser.parse_args()
    languages = args.languages or list(COMMANDS)
    cases = json.loads((ROOT / "scripts/workflow-contract-cases.json").read_text())
    for case in cases:
        results = {language: check_case(language, case) for language in languages}
        first = results[languages[0]]
        assert all(value == first for value in results.values()), (case["id"], results)
        print(f"{case['id']}: {len(languages)} implementations match", flush=True)
    print(f"{len(languages)} implementations: {len(cases)} workflow scenarios passed", flush=True)


if __name__ == "__main__":
    main()
