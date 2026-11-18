#!/usr/bin/env python3
"""Check that the built solaris-agent wheel is consumable on its own.

The check builds a wheel from a temporary copy of this package, installs it
into a fresh virtual environment, and runs a generation-only consumer that
imports nothing but the public `solaris_agent` entry. The default mode also
proves the optional `mcp` dependency is absent; `--mcp` installs the wheel
with that extra and checks its public declaration instead.

Run it with the package's development interpreter:

    .venv/bin/python scripts/check-package.py
    .venv/bin/python scripts/check-package.py --mcp

The build frontend (`build`) is a development tool, never a runtime
dependency. The `--mcp` install may need network access when pip has no
cached wheels.
"""

import argparse
import email
import importlib.util
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
# 期望版本从 pyproject 派生，避免每次发布手工同步本脚本。
EXPECTED_VERSION = re.search(
    r'^version = "([^"]+)"',
    (PROJECT_ROOT / "pyproject.toml").read_text(),
    re.M,
).group(1)
BUILD_TIMEOUT = 600
INSTALL_TIMEOUT = 900
CONSUMER_TIMEOUT = 180
OUTPUT_TAIL = 4000
EXTRA_MARKER = re.compile(r'extra\s*==\s*["\']([^"\']+)["\']')

#: Runs inside the temporary venv. It may import only the public package
#: entry, so a wheel missing a module or depending on the source tree fails
#: here. The fake protocol keeps the run offline and makes model dispatches
#: countable.
CONSUMER = r'''
import asyncio
import importlib
import sys
import tempfile
from importlib import metadata as importlib_metadata
from pathlib import Path
from uuid import uuid4

import solaris_agent
from solaris_agent import create_agent_server, define_generation_channel

MODE = sys.argv[1] if len(sys.argv) > 1 else "default"
if MODE not in {"default", "mcp"}:
    raise SystemExit(f"unknown consumer mode: {MODE}")

PACKAGE_FILE = Path(solaris_agent.__file__).resolve()
PREFIX = Path(sys.prefix).resolve()
if (PREFIX not in PACKAGE_FILE.parents
        or "site-packages" not in PACKAGE_FILE.parts):
    raise SystemExit(
        f"solaris_agent was imported outside the check venv: {PACKAGE_FILE}")

if MODE == "default":
    try:
        importlib.import_module("mcp")
    except ImportError:
        MCP_STATE = "absent"
    else:
        raise SystemExit("mcp is importable in the default wheel environment")
else:
    try:
        importlib.import_module("mcp")
    except ImportError:
        raise SystemExit(
            "mcp is missing after installing the [mcp] extra") from None
    from solaris_agent import define_mcp_tools

    source = define_mcp_tools(
        command=["solaris-check-mcp"], name_prefix="probe_")
    if (source.command != ["solaris-check-mcp"]
            or source.name_prefix != "probe_"):
        raise SystemExit(f"unexpected MCP source declaration: {source!r}")
    MCP_STATE = "mcp-" + importlib_metadata.version("mcp")

PROVIDER = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
}
PRINCIPAL = {"namespace": "package-check", "id": "consumer"}


class FakeProtocol:
    """Offline protocol double that counts stream dispatches."""

    def __init__(self):
        self.calls = 0

    def stream(self, request):
        self.calls += 1
        return self._stream()

    async def _stream(self):
        yield {"type": "result", "text": "answer", "stop": "stop"}


def assemble(data_dir, protocol):
    channel = define_generation_channel(
        name="gen", version="1", model="prov/text",
        instructions="Answer briefly.",
        read_output=lambda text, _content: {"text": text.upper()})
    return create_agent_server(
        data_dir=data_dir, channels=[channel], providers=[PROVIDER],
        authorize=lambda _access: True,
        resolve_credential=lambda _principal, _ref: "secret",
        protocol=protocol)


async def consume():
    with tempfile.TemporaryDirectory(
            prefix="solaris-wheel-consumer-") as data_dir:
        session_id = str(uuid4())

        first_protocol = FakeProtocol()
        first_server = assemble(data_dir, first_protocol)
        try:
            session = first_server.create_session(
                channel="gen", session_id=session_id, principal=PRINCIPAL)
            submission = await session.submit(
                request_id="check-request", content="hello")
            first = await submission.wait()
        finally:
            await first_server.close()

        if first != {"status": "completed", "output": {"text": "ANSWER"}}:
            raise SystemExit(f"unexpected first result: {first!r}")
        if first_protocol.calls != 1:
            raise SystemExit(
                f"first submission dispatched {first_protocol.calls} model "
                "calls, expected 1")

        replay_protocol = FakeProtocol()
        replay_server = assemble(data_dir, replay_protocol)
        try:
            reopened = replay_server.open_session(
                channel="gen", session_id=session_id, principal=PRINCIPAL)
            submission = await reopened.submit(
                request_id="check-request", content="hello")
            replayed = await submission.wait()
        finally:
            await replay_server.close()

        if replayed != first:
            raise SystemExit(
                f"replayed result changed: first={first!r} "
                f"replay={replayed!r}")
        if replay_protocol.calls != 0:
            raise SystemExit(
                f"replay dispatched {replay_protocol.calls} model calls, "
                "expected 0")
        return first_protocol.calls, replay_protocol.calls


def main():
    first_calls, replay_calls = asyncio.run(consume())
    print(
        f"consumer: mode={MODE} package={PACKAGE_FILE} mcp={MCP_STATE} "
        f"model_calls={first_calls} replay_model_calls={replay_calls}")


main()
'''


class PackageCheckError(Exception):
    """One failed assertion about the built wheel or its consumption."""


def _tail(text):
    text = text.strip()
    if not text:
        return "<empty>"
    if len(text) <= OUTPUT_TAIL:
        return text
    return "..." + text[-OUTPUT_TAIL:]


def _run(command, *, cwd=None, env=None, timeout):
    """Run one command; any non-zero exit fails the check with its output."""
    try:
        completed = subprocess.run(
            command, cwd=cwd, env=env, text=True, capture_output=True,
            timeout=timeout, check=False)
    except FileNotFoundError as error:
        raise PackageCheckError(
            f"cannot run {command[0]!r}: {error}") from None
    except subprocess.TimeoutExpired:
        raise PackageCheckError(
            f"command timed out after {timeout}s: "
            f"{shlex.join(command)}") from None
    if completed.returncode != 0:
        raise PackageCheckError(
            f"command failed with exit {completed.returncode}: "
            f"{shlex.join(command)}\n"
            f"stdout:\n{_tail(completed.stdout)}\n"
            f"stderr:\n{_tail(completed.stderr)}")
    return completed


def _copy_build_inputs(temp_root):
    """Copy only the files the distribution is built from.

    Building a copy keeps egg-info, build output and the source tree itself
    untouched, and proves the shipped input set does not need a checkout.
    Tests, examples and caches never enter that copy.
    """
    source = temp_root / "source"
    source.mkdir()
    for name in ("pyproject.toml", "README.md", "LICENSE"):
        origin = PROJECT_ROOT / name
        if not origin.is_file():
            raise PackageCheckError(f"missing build input: {origin}")
        shutil.copy2(origin, source / name)
    source_root = PROJECT_ROOT / "src"
    if not source_root.is_dir():
        raise PackageCheckError(f"missing build input: {source_root}")
    shutil.copytree(
        source_root, source / "src",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.egg-info"))
    return source


def _build_wheel(temp_root):
    if importlib.util.find_spec("build") is None:
        raise PackageCheckError(
            "the build frontend is missing from this interpreter; install "
            "it with `python -m pip install build`")
    source = _copy_build_inputs(temp_root)
    dist = temp_root / "dist"
    _run([sys.executable, "-m", "build", "--wheel",
          "--outdir", str(dist), str(source)], timeout=BUILD_TIMEOUT)
    wheels = sorted(dist.glob("*.whl"))
    if len(wheels) != 1:
        raise PackageCheckError(
            f"expected exactly one wheel in {dist}, found {len(wheels)}")
    wheel = wheels[0]
    expected = f"solaris_agent-{EXPECTED_VERSION}-"
    if not wheel.name.startswith(expected):
        raise PackageCheckError(
            f"unexpected wheel name {wheel.name!r}; expected {expected}*")
    return wheel


def _forbidden_entry(name):
    parts = name.split("/")
    if any(part in {"tests", "examples", "__pycache__"} for part in parts):
        return True
    return any(part == ".env" or part.startswith(".env.") for part in parts)


def _inspect_wheel(wheel):
    """Assert the wheel's content and METADATA, returning release facts."""
    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
        if "solaris_agent/__init__.py" not in names:
            raise PackageCheckError(
                "wheel does not contain solaris_agent/__init__.py")
        metadata_names = [
            name for name in names
            if name.endswith(".dist-info/METADATA")]
        if len(metadata_names) != 1:
            raise PackageCheckError(
                "expected exactly one .dist-info/METADATA, found "
                f"{len(metadata_names)}")
        raw_metadata = archive.read(metadata_names[0]).decode("utf-8")
        license_names = [
            name for name in names
            if name.endswith(".dist-info/licenses/LICENSE")]
        if len(license_names) != 1:
            raise PackageCheckError(
                "expected exactly one packaged LICENSE, found "
                f"{len(license_names)}")
        packaged_license = archive.read(license_names[0])

    forbidden = [name for name in names if _forbidden_entry(name)]
    if forbidden:
        raise PackageCheckError(
            "wheel contains non-distribution entries: "
            + ", ".join(sorted(forbidden)))
    prompt_assets = [
        name for name in names
        if name.startswith("solaris_agent/core/prompts/")
        and name.endswith(".md") and not name.endswith("/README.md")]
    if not prompt_assets:
        raise PackageCheckError("wheel lost its packaged prompt assets")

    metadata = email.message_from_string(raw_metadata)
    if metadata.get("Name") != "solaris-agent":
        raise PackageCheckError(
            f"unexpected Metadata Name: {metadata.get('Name')!r}")
    if metadata.get("Version") != EXPECTED_VERSION:
        raise PackageCheckError(
            f"unexpected Metadata Version: {metadata.get('Version')!r}")
    if metadata.get("Summary") != "Native cloud agent SDK for Python":
        raise PackageCheckError(
            f"unexpected Metadata Summary: {metadata.get('Summary')!r}")
    project_urls = metadata.get_all("Project-URL") or []
    repository = "Repository, https://github.com/LordCasser/solaris-agent"
    if repository not in project_urls:
        raise PackageCheckError(
            f"Metadata lacks the Repository project URL: {project_urls!r}")

    classifiers = set(metadata.get_all("Classifier") or [])
    for wanted in ("License :: Other/Proprietary License",
                   "Programming Language :: Python :: 3.12"):
        if wanted not in classifiers:
            raise PackageCheckError(
                f"Metadata lacks classifier: {wanted}")

    license_header = metadata.get("License") or ""
    license_files = metadata.get_all("License-File") or []
    if "Proprietary" not in license_header:
        raise PackageCheckError(
            "Metadata License header does not carry the proprietary notice")
    if "LICENSE" not in license_files:
        raise PackageCheckError(
            "Metadata does not declare License-File: LICENSE")
    project_license = (PROJECT_ROOT / "LICENSE").read_bytes()
    if packaged_license != project_license:
        raise PackageCheckError(
            "packaged LICENSE differs from the project LICENSE")

    content_type = metadata.get("Description-Content-Type") or ""
    if not content_type.startswith("text/markdown"):
        raise PackageCheckError(
            "Metadata lacks a markdown Description-Content-Type: "
            f"{content_type!r}")
    readme = (PROJECT_ROOT / "README.md").read_text(encoding="utf-8")
    body = metadata.get_payload()
    if body.strip().replace("\r\n", "\n") != readme.strip().replace(
            "\r\n", "\n"):
        raise PackageCheckError(
            "Metadata long description is not the project README")

    requires = metadata.get_all("Requires-Dist") or []
    unconditional = [
        item for item in requires if EXTRA_MARKER.search(item) is None]
    if unconditional:
        raise PackageCheckError(
            "wheel declares runtime dependencies: "
            + ", ".join(unconditional))
    extras = set(metadata.get_all("Provides-Extra") or [])
    for extra in ("dev", "mcp", "aiohttp"):
        if extra not in extras:
            raise PackageCheckError(f"wheel lost the {extra!r} extra")
    mcp_requirement = next(
        (item for item in requires
         if (marker := EXTRA_MARKER.search(item)) is not None
         and marker.group(1) == "mcp" and item.startswith("mcp")),
        None)
    if (mcp_requirement is None or ">=2.3.0" not in mcp_requirement
            or "<2.4" not in mcp_requirement):
        raise PackageCheckError(
            "wheel lost the pinned mcp optional dependency")

    return {
        "version": metadata.get("Version"),
        "entries": len(names),
        "size": wheel.stat().st_size,
        "description_type": content_type.split(";")[0].strip(),
        "license_file": next(
            name for name in license_files if name == "LICENSE"),
    }


def _create_venv(temp_root):
    venv_dir = temp_root / "venv"
    _run([sys.executable, "-m", "venv", str(venv_dir)],
         timeout=INSTALL_TIMEOUT)
    executable = venv_dir / (
        "Scripts/python.exe" if os.name == "nt" else "bin/python")
    if not executable.is_file():
        raise PackageCheckError(
            f"venv interpreter was not created: {executable}")
    return executable


def _install_wheel(wheel, venv_python, with_mcp):
    target = str(wheel) + ("[mcp]" if with_mcp else "")
    command = [
        str(venv_python), "-m", "pip", "install",
        "--disable-pip-version-check", "--no-input",
    ]
    if not with_mcp:
        command.append("--no-deps")
    command.append(target)
    _run(command, timeout=INSTALL_TIMEOUT)


def _run_consumer(venv_python, temp_root, with_mcp):
    environment = os.environ.copy()
    environment.pop("PYTHONPATH", None)
    environment["PYTHONNOUSERSITE"] = "1"
    completed = _run(
        [str(venv_python), "-c", CONSUMER, "mcp" if with_mcp else "default"],
        cwd=temp_root, env=environment, timeout=CONSUMER_TIMEOUT)
    match = re.search(
        r"model_calls=(\d+) replay_model_calls=(\d+)", completed.stdout)
    if match is None:
        raise PackageCheckError(
            "consumer did not report its model call counts:\n"
            f"{_tail(completed.stdout)}")
    return int(match.group(1)), int(match.group(2))


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Check the built solaris-agent wheel on its own.")
    parser.add_argument(
        "--mcp", action="store_true",
        help="install the wheel with the mcp extra and check its declaration")
    arguments = parser.parse_args(argv)

    try:
        with tempfile.TemporaryDirectory(
                prefix="solaris-package-check-") as temporary:
            temp_root = Path(temporary)
            wheel = _build_wheel(temp_root)
            facts = _inspect_wheel(wheel)
            venv_python = _create_venv(temp_root)
            _install_wheel(wheel, venv_python, arguments.mcp)
            first_calls, replay_calls = _run_consumer(
                venv_python, temp_root, arguments.mcp)
    except PackageCheckError as error:
        print(f"package-check: FAILED: {error}", file=sys.stderr)
        return 1

    print(
        f"package-check: OK {wheel.name} version={facts['version']} "
        f"mode={'mcp' if arguments.mcp else 'default'} "
        f"entries={facts['entries']} size={facts['size']}B "
        f"readme={facts['description_type']} "
        f"license={facts['license_file']} "
        f"consumer_calls={first_calls} replay_calls={replay_calls}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
