#!/usr/bin/env python3
"""Compare the public parent/child conversation contract across native SDKs."""
import argparse
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]
COMMANDS = {
    "typescript": ["node", str(ROOT / "typescript/dist/test/delegation-contract-runner.js")],
    "python": [str(ROOT / "python/.venv/bin/python"), str(ROOT / "python/scripts/delegation-contract-runner.py")],
    "rust": [str(ROOT / "rust/target/debug/examples/delegation_contract")],
}
EXPECTED = {"status": "completed", "children": 2, "childModelCalls": 2, "askCalls": 1,
            "observeStatuses": ["completed", "completed"], "askAnswer": "child summary",
            "createVisibleAtLimit": False, "parallel": True}

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("languages", nargs="*", choices=list(COMMANDS))
languages = parser.parse_args().languages or list(COMMANDS)

for kind in ("workflow", "interactive"):
    expected = {**EXPECTED, "usage": {
        "attemptsMatchCalls": True, "totalMatchesCalls": True,
        "inputMatchesSession": True, "models": ["model/parent", "model/worker"],
        "workerAttempts": 3, "askAttempts": 1, "askTokens": 10,
        "cacheHitRate": 2 / 7, "cacheAttemptCoverage": 1, "cacheInputCoverage": 1,
        "investigationMatchesInput": True if kind == "workflow" else None,
        "coldStable": True, "readOnly": True, "wireModels": ["same-wire"],
    }}
    for language in languages:
        command = COMMANDS[language]
        result = subprocess.run(command, input=json.dumps({"kind": kind}), text=True,
                                capture_output=True, timeout=40, cwd=ROOT,
                                env={**os.environ, "PYTHONPATH": str(ROOT / "python/src")})
        assert result.returncode == 0, (kind, language, result.stdout, result.stderr)
        assert json.loads(result.stdout) == expected, (kind, language, result.stdout)
    print(f"{kind}: {len(languages)} native SDKs agree on delegation, identity, usage and cold reads", flush=True)

AUDIT_EXPECTED = {
    "status": "completed",
    "children": 1,
    "childModelCalls": 2,
    "narrowChildModelCalls": 0,
    "askCalls": 1,
    "observeStatuses": ["completed"],
    "observeReasons": ["snapshot", "completed"],
    "narrowCreateError": "conversation-forbidden",
    "narrowCreateDetails": {"constraint": "material-read", "sourceTool": "query",
                            "hasSourceCallRef": True, "hasConversationId": True},
    "sendAccepted": True,
}
for mode in ("workflow", "interactive"):
    for language in languages:
        result = subprocess.run(COMMANDS[language], input=json.dumps({"scenario": "audit", "mode": mode}), text=True,
                                capture_output=True, timeout=40, cwd=ROOT,
                                env={**os.environ, "PYTHONPATH": str(ROOT / "python/src")})
        assert result.returncode == 0, ("audit", mode, language, result.stdout, result.stderr)
        actual = json.loads(result.stdout)
        comparable = {key: actual.get(key) for key in AUDIT_EXPECTED}
        assert comparable == AUDIT_EXPECTED, ("audit", mode, language, comparable)
    print(f"audit/{mode}: {len(languages)} native SDKs agree on snapshot/wait, restricted creation, send and ask", flush=True)
print(f"{len(languages)} implementations: 4 delegation contract scenarios passed", flush=True)
