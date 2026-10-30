#!/usr/bin/env python3
"""Compare real process ownership and recovery through the native HTTP hosts."""
import argparse
import importlib.util
from pathlib import Path
import subprocess
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("http_contract", ROOT / "scripts/check-http-contract.py")
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)


def journals(folder):
    return {str(path.relative_to(folder)): path.read_bytes() for path in folder.rglob("*.jsonl")}


def rejected_owner(language, folder, provider):
    with tempfile.TemporaryFile(mode="w+") as log:
        contender = base.Service(language, folder, provider, log)
        process = subprocess.Popen(contender.command, cwd=ROOT, env=contender.env, stdout=log, stderr=log)
        try:
            code = process.wait(timeout=base.WAIT_SECONDS)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise AssertionError("second owner did not reject immediately") from None
        log.seek(0)
        diagnostic = log.read()
        assert code != 0 and "volume-already-open" in diagnostic, (language, code, diagnostic)


def terminal(service, path):
    return base.eventually(
        lambda: base.expect(service.port, "GET", path + "/inputs/q", 200)[1],
        lambda view: view["status"] in {"completed", "failed", "cancelled"},
        "terminal input",
    )


def check(language):
    with base.fixture(language) as (service, provider):
        folder = Path(service.env["SOLARIS_DATA_DIR"])
        path = f"/channels/text/sessions/{uuid.uuid4()}"
        base.expect(service.port, "PUT", path, 201, {})
        base.expect(service.port, "POST", path + "/inputs", 202, {"requestId": "q", "content": "owner"})
        original = terminal(service, path)
        assert original["status"] == "completed"
        saved = journals(folder)
        rejected_owner(language, folder, provider)
        assert journals(folder) == saved, "failed contender changed a Journal"

        alias = folder.parent / "data-alias"
        alias.symlink_to(folder, target_is_directory=True)
        rejected_owner(language, alias, provider)
        assert journals(folder) == saved, "path alias bypassed ownership"

        with tempfile.TemporaryFile(mode="w+") as log:
            independent = base.Service(language, folder.parent / "independent", provider, log)
            try:
                independent.start()
                base.expect(independent.port, "GET", "/channels/text/sessions", 200)
            finally:
                independent.stop()

        # Reuse the existing host shutdown/start protocol; no creation retry is used.
        service.stop()
        service.start()
        reopened = terminal(service, path)
        assert reopened["output"] == original["output"] and len(provider.requests("owner")) == 1

        active = f"/channels/text/sessions/{uuid.uuid4()}"
        base.expect(service.port, "PUT", active, 201, {})
        base.expect(service.port, "POST", active + "/inputs", 202, {"requestId": "q", "content": "recover"})
        base.eventually(lambda: len(provider.requests("recover")), lambda count: count == 1, "attempt dispatched")
        service.stop(crash=True)
        provider.gates["recover"].set()
        # Example hosts explicitly invoke recover at startup; GET itself remains read-only.
        service.start()
        recovered = terminal(service, active)
        assert recovered["status"] == "completed" and len(provider.requests("recover")) == 2
        return {
            "secondOwnerRejected": True,
            "aliasRejected": True,
            "contenderDidNotWrite": True,
            "independentVolume": True,
            "terminationReleased": True,
            "savedResultNotResampled": True,
            "sigkillReleasedAndRecovered": True,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("languages", nargs="*", choices=["typescript", "python", "rust"])
    languages = parser.parse_args().languages or ["typescript", "python", "rust"]
    results = {}
    for language in languages:
        results[language] = check(language)
        print(f"{language}: real owner contention, aliases and SIGKILL recovery passed", flush=True)
    reference = results[languages[0]]
    assert all(result == reference for result in results.values()), results
    print(f"{len(languages)} implementations: {len(reference)} storage ownership results match", flush=True)


if __name__ == "__main__":
    main()
