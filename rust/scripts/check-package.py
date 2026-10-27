#!/usr/bin/env python3
"""Compile the packaged crate as an independent downstream consumer."""

from __future__ import annotations

import os
import json
import runpy
import shutil
import subprocess
import tarfile
import tempfile
import tomllib
from pathlib import Path


RUST_DIR = Path(__file__).resolve().parents[1]
TARGET_DIR = RUST_DIR / "target"


def run(
    command: list[str], *, cwd: Path, env: dict[str, str], capture: bool = False
) -> str | None:
    print("+", " ".join(command), flush=True)
    result = subprocess.run(
        command,
        cwd=cwd,
        env=env,
        check=True,
        capture_output=capture,
        text=capture,
    )
    if capture:
        print(result.stdout, end="", flush=True)
        print(result.stderr, end="", flush=True)
        return result.stdout
    return None


def main() -> None:
    with (RUST_DIR / "Cargo.toml").open("rb") as manifest_file:
        package = tomllib.load(manifest_file)["package"]
    crate_name = package["name"]
    crate_version = package["version"]
    archive = TARGET_DIR / "package" / f"{crate_name}-{crate_version}.crate"

    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = str(TARGET_DIR)
    run(
        [
            "cargo",
            "package",
            "--manifest-path",
            str(RUST_DIR / "Cargo.toml"),
            "--locked",
            "--allow-dirty",
        ],
        cwd=RUST_DIR,
        env=env,
    )
    if not archive.is_file():
        raise FileNotFoundError(f"cargo package did not produce {archive}")

    with tempfile.TemporaryDirectory(prefix="solaris-agent-consumer-") as temp:
        temp_dir = Path(temp)
        package_dir = temp_dir / "package"
        package_dir.mkdir()
        with tarfile.open(archive, "r:gz") as crate:
            crate.extractall(package_dir, filter="data")
        unpacked = package_dir / f"{crate_name}-{crate_version}"
        if not (unpacked / "Cargo.toml").is_file():
            raise FileNotFoundError("unpacked crate is missing Cargo.toml")

        consumer = temp_dir / "consumer"
        (consumer / "tests").mkdir(parents=True)
        (consumer / "examples").mkdir()
        shutil.copyfile(RUST_DIR / "examples" / "delegation_contract.rs", consumer / "examples" / "delegation_contract.rs")
        shutil.copyfile(RUST_DIR / "examples" / "configuration_contract.rs", consumer / "examples" / "configuration_contract.rs")
        shutil.copyfile(RUST_DIR / "tests" / "public_api.rs", consumer / "tests" / "public_api.rs")
        manifest = consumer / "Cargo.toml"
        manifest.write_text(
            "\n".join(
                [
                    "[package]",
                    'name = "solaris-agent-consumer-check"',
                    'version = "0.0.0"',
                    'edition = "2024"',
                    "",
                    "[dependencies]",
                    f'solaris-agent = {{ path = "{unpacked.as_posix()}" }}',
                    "",
                    "[dev-dependencies]",
                    'async-trait = "0.1"',
                    'axum = "0.8"',
                    'futures-util = "0.3"',
                    'serde_json = "1"',
                    'tokio = { version = "1", features = ["macros", "rt-multi-thread"] }',
                    'uuid = { version = "1", features = ["v4"] }',
                    "",
                    "[features]",
                    'mcp = ["solaris-agent/mcp"]',
                    "",
                ]
            ),
            encoding="utf-8",
        )
        run(
            ["cargo", "test", "--manifest-path", str(manifest), "--test", "public_api"],
            cwd=consumer,
            env=env,
        )
        output = run(
            ["cargo", "run", "--manifest-path", str(manifest), "--example", "configuration_contract"],
            cwd=consumer,
            env=env,
            capture=True,
        )
        expected = runpy.run_path(
            str(RUST_DIR.parent / "scripts" / "check-configuration-contract.py")
        )["EXPECTED"]
        if json.loads(output or "null") != expected:
            raise AssertionError("packaged configuration contract output differs from the shared fixture")
        run(
            [
                "cargo",
                "test",
                "--manifest-path",
                str(manifest),
                "--test",
                "public_api",
                "--features",
                "mcp",
            ],
            cwd=consumer,
            env=env,
        )
    print(f"Independent consumer checks passed for {crate_name} {crate_version}.")


if __name__ == "__main__":
    main()
