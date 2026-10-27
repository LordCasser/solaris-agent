#!/usr/bin/env python3
"""Verify the public session configuration contract in all native SDKs."""
import argparse
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]
COMMANDS = {
    "typescript": ["node", str(ROOT / "typescript/dist/test/configuration-contract-runner.js")],
    "python": [str(ROOT / "python/.venv/bin/python"), str(ROOT / "python/scripts/configuration-contract-runner.py")],
    "rust": [str(ROOT / "rust/target/debug/examples/configuration_contract")],
}
EXPECTED = {
    "skillIds": ["software-engineer/archtecture"], "privateHidden": True,
    "invalidAtomic": True,
    "payloads": [{"model": model, "output": output, "review": selected, "skill": selected}
                 for model, output, selected in [("old", 1000, False), ("old", 1000, False), ("new", 2000, True)]],
    "queuedModelsFrozen": True, "coldStable": True,
    "statuses": ["completed", "completed", "completed"],
    "admissionRace": {"deniedBeforeAcceptance": True, "latestSelection": True, "coldStable": True},
    "budgets": {
        "model": {"status": "failed", "code": "model-call-limit", "withinLimit": True, "coldStable": True},
        "tool": {"status": "failed", "code": "tool-call-limit", "externalCalls": 0, "coldStable": True},
    },
}
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=list(COMMANDS))
    for language in parser.parse_args().languages or list(COMMANDS):
        result = subprocess.run(COMMANDS[language], capture_output=True, text=True, cwd=ROOT,
                                env={**os.environ, "PYTHONPATH": str(ROOT / "python/src")}, timeout=40)
        assert result.returncode == 0, (language, result.stdout, result.stderr)
        assert json.loads(result.stdout) == EXPECTED, (language, result.stdout)
        print(f"{language}: public options, admission race, queued selection, shared tree budgets and cold recovery agree", flush=True)


if __name__ == "__main__":
    main()
