"""Cold recovery checks the frozen model binding before resolving credentials."""

import asyncio
import json
import shutil
from contextlib import asynccontextmanager
from datetime import timedelta
from uuid import uuid4

import pytest

from solaris_agent import (
    ModelError,
    ServiceError,
    create_agent_server,
    define_generation_channel,
    define_interactive_channel,
)
from solaris_agent.util.time import clock

from .fakes import FakeProtocol, PRINCIPAL, PROVIDER
from .test_compaction_trigger import REPLY, SHORT_SUMMARY, ScriptedProtocol
from .test_delegation import (
    CHILD_MARKER,
    PARENT_MARKER,
    Lane,
    RouterProtocol,
    create_call,
    observe_child,
    text_result,
)
from .test_summary_resume import HeldDispatch


_BASE_URL = "https://gateway.example.test/v1"
_AUTH = {"scheme": "bearer", "credentialRef": "gateway-key"}
_SELECTED = {**PROVIDER["models"][0], "wireModelId": "wire-text"}
_UNRELATED = {**_SELECTED, "id": "other"}
_LEGACY = {
    "id": "gateway",
    "baseUrl": _BASE_URL,
    "auth": _AUTH,
    "models": [_SELECTED, _UNRELATED],
}
_MODEL = "gateway/text"
_BLOCKED = {"status": "blocked", "code": "authorization-unavailable"}
_COMPLETED = {"status": "completed", "output": "answer"}


def _generation():
    return define_generation_channel(
        name="generate", version="1", model=_MODEL, instructions="Answer briefly.",
        limits={"timeoutMs": 60_000},
    )


@asynccontextmanager
async def _deployment(data_dir, channel, providers, *, credential=None,
                      protocol=None):
    refs = []
    if protocol is None:
        protocol = FakeProtocol()

    def resolve_credential(_principal, ref):
        refs.append(ref)
        # Credential lookup follows request freeze. Park the first deployment
        # here so the cold reopen starts with a request that has never streamed.
        if credential is None:
            raise ServiceError("authorization-unavailable")
        return credential

    server = create_agent_server(
        data_dir=data_dir, channels=[channel], providers=providers,
        authorize=lambda _: True, resolve_credential=resolve_credential,
        protocol=protocol,
    )
    try:
        yield server, protocol, refs
    finally:
        await server.close()


async def _submit(session):
    return await session.submit(request_id="r1", content="question")


async def _wait(submission):
    return await asyncio.wait_for(submission.wait(), 5)


@asynccontextmanager
async def _cold_generation(data_dir, current_provider):
    address = {
        "channel": "generate", "session_id": str(uuid4()), "principal": PRINCIPAL,
    }
    async with _deployment(data_dir, _generation(), [_LEGACY]) as (server, protocol, refs):
        session = server.create_session(**address)
        assert await _wait(await _submit(session)) == _BLOCKED
        [request] = session.activity()["requests"]
        history = session.find_input("r1")
        assert history is not None
        binding = session.view()["implementation"]
        assert refs == [_AUTH["credentialRef"]]
        assert protocol.calls == 0

    async with _deployment(
        data_dir, _generation(), [current_provider], credential="rotated-secret",
    ) as (server, protocol, refs):
        session = server.open_session(**address)
        # Isolate the request gate from the older channel implementation gate.
        assert session.view()["implementation"] == binding
        assert binding["compatible"] is True
        assert session.find_input("r1") == history
        [reopened] = session.activity()["requests"]
        assert reopened["requestRef"] == request["requestRef"]
        await asyncio.sleep(0)
        assert refs == []
        assert protocol.calls == 0
        yield server, session, protocol, refs, request["requestRef"]


@pytest.mark.parametrize("changes", [
    pytest.param({"baseUrl": "https://different.example.test/v1"}, id="address"),
    pytest.param({"auth": {**_AUTH, "credentialRef": "different-ref"}}, id="credential-ref"),
])
def test_cold_recover_refuses_legacy_route_drift(tmp_path, changes):
    async def run():
        current = {**_LEGACY, **changes}
        async with _cold_generation(tmp_path, current) as (server, session, protocol, refs, _):
            with pytest.raises(ServiceError) as raised:
                server.recover()
            assert (raised.value.code, raised.value.status) == (
                "implementation-incompatible", 409,
            )
            assert await _wait(await _submit(session)) == _BLOCKED
            await asyncio.sleep(0)
            assert refs == []
            assert protocol.calls == 0

    asyncio.run(run())


@pytest.mark.parametrize("changes", [
    pytest.param({}, id="credential-value-rotation"),
    pytest.param({"models": [{**_UNRELATED, "contextTokens": 4096}, _SELECTED]},
                 id="unrelated-catalog-drift"),
])
def test_cold_recover_resumes_equivalent_frozen_binding(tmp_path, changes):
    async def run():
        current = {**_LEGACY, **changes}
        async with _cold_generation(tmp_path, current) as (server, session, protocol, refs, ref):
            submission = await _submit(session)
            assert await _wait(submission) == _BLOCKED
            server.recover()
            assert await _wait(submission) == _COMPLETED
            assert refs == [_AUTH["credentialRef"]]
            [sent] = protocol.requests
            assert sent["provider"]["baseUrl"] == _BASE_URL
            assert sent["payload"]["model"] == _SELECTED["wireModelId"]
            assert sent["secret"] == "rotated-secret"
            [resumed] = session.activity()["requests"]
            assert resumed["requestRef"] == ref

    asyncio.run(run())


def test_cold_recover_settles_expired_request_before_checking_drift(tmp_path, monkeypatch):
    async def run():
        current = {**_LEGACY, "baseUrl": "https://different.example.test/v1"}
        async with _cold_generation(tmp_path, current) as (server, session, protocol, refs, _):
            future = clock().now() + timedelta(minutes=2)
            monkeypatch.setattr(clock(), "now", lambda: future)
            submission = await _submit(session)
            server.recover()
            assert await _wait(submission) == {"status": "failed", "code": "deadline"}
            assert refs == []
            assert protocol.calls == 0

    asyncio.run(run())


def _copy_crash_position(session, data_dir):
    source = session._journal.path
    target = data_dir / source.parent.name / source.name
    target.parent.mkdir(parents=True)
    shutil.copyfile(source, target)
    artifacts = source.with_suffix(".artifacts")
    if artifacts.is_dir():
        shutil.copytree(artifacts, target.with_suffix(".artifacts"))


@pytest.mark.parametrize("exhausted", [False, True], ids=["retry-left", "attempts-spent"])
def test_cold_summary_gate_only_checks_requests_with_attempts_left(
    tmp_path, monkeypatch, exhausted,
):
    def channel():
        return define_interactive_channel(
            name="chat", version="1", model=_MODEL, instructions="Chat briefly.",
        )

    async def run():
        live_dir, cold_dir = tmp_path / "live", tmp_path / "cold"
        address = {"channel": "chat", "session_id": str(uuid4()), "principal": PRINCIPAL}
        entry = {**_SELECTED, "contextTokens": 6000, "maxOutputTokens": 200}
        original = {**_LEGACY, "models": [entry]}
        current = {**original, "baseUrl": "https://different.example.test/v1"}
        question = "u" * 4800
        protocol = HeldDispatch([
            REPLY, ModelError("context-overflow"), ModelError("transport"), SHORT_SUMMARY,
        ], index=3)
        async with _deployment(
            live_dir, channel(), [original], credential="test-value", protocol=protocol,
        ) as (server, _, _):
            session = server.create_session(**address)
            first = await session.submit(request_id="r1", content="earlier question")
            assert await _wait(first) == {"status": "completed", "output": REPLY}
            record_attempt = session._record_attempt

            def snapshot_after_failure(request_id, ref, attempt):
                committed = record_attempt(request_id, ref, attempt)
                if (committed and request_id == "r2"
                        and attempt.get("error", {}).get("code") == "transport"):
                    _copy_crash_position(session, cold_dir)
                return committed

            if not exhausted:
                monkeypatch.setattr(session, "_record_attempt", snapshot_after_failure)
            await session.submit(request_id="r2", content=question)
            await asyncio.wait_for(protocol.started.wait(), 5)
            [span] = [value for key, value in session._journal.records.items()
                      if key.startswith("compaction:")]
            summary_ref = span["summary"]
            binding = session.view()["implementation"]
            if exhausted:
                _copy_crash_position(session, cold_dir)

        async with _deployment(
            cold_dir, channel(), [current], credential="test-value",
        ) as (server, protocol, refs):
            session = server.open_session(**address)
            assert session.view()["implementation"] == binding
            assert binding["compatible"] is True
            submission = await session.submit(request_id="r2", content=question)
            records = session._journal.records
            source_attempt = records[f"attempt:{span['source']}:1"]
            assert source_attempt["error"]["code"] == "context-overflow"
            assert records[f"attempt:{summary_ref}:1"]["error"]["code"] == "transport"
            attempt_2 = f"attempt:{summary_ref}:2"
            if exhausted:
                assert records[attempt_2]["status"] == "pending"
                server.recover()
                assert (await _wait(submission))["code"] == "context-budget"
                assert session._journal.records[attempt_2]["error"]["code"] == "stop-unknown"
            else:
                assert attempt_2 not in records
                journal_before = session._journal.path.read_bytes()
                with pytest.raises(ServiceError) as raised:
                    server.recover()
                assert (raised.value.code, raised.value.status) == (
                    "implementation-incompatible", 409,
                )
                await asyncio.sleep(0)
                assert session._journal.path.read_bytes() == journal_before
            assert refs == []
            assert protocol.calls == 0

    asyncio.run(run())


@pytest.mark.parametrize("route_drift", [True, False], ids=["route-drift", "no-credential"])
@pytest.mark.parametrize(("outcome", "expected"), [
    pytest.param("replacement answer",
                 {"status": "completed", "output": "replacement answer"},
                 id="saved-answer"),
    pytest.param(ModelError("model-error"),
                 {"status": "failed", "code": "model-error", "retryable": False},
                 id="judged-failure"),
])
def test_cold_replacement_replays_judged_outcome(
    tmp_path, monkeypatch, route_drift, outcome, expected,
):
    async def run():
        channel = define_interactive_channel(
            name="chat", version="1", model=_MODEL, instructions="Chat briefly.",
        )
        address = {"channel": "chat", "session_id": str(uuid4()), "principal": PRINCIPAL}
        entry = {**_SELECTED, "contextTokens": 6000, "maxOutputTokens": 200}
        original = {**_LEGACY, "models": [entry]}
        current = ({**original, "baseUrl": "https://different.example.test/v1"}
                   if route_drift else original)
        cold_dir = tmp_path / "cold"
        question = "u" * 4800
        protocol = ScriptedProtocol([
            REPLY, ModelError("context-overflow"), SHORT_SUMMARY, outcome,
        ])
        async with _deployment(
            tmp_path / "live", channel, [original], credential="secret", protocol=protocol,
        ) as (server, _, _):
            session = server.create_session(**address)
            assert await _wait(await _submit(session)) == {"status": "completed", "output": REPLY}
            record_attempt = session._record_attempt

            def snapshot_after_replacement(request_id, ref, attempt):
                committed = record_attempt(request_id, ref, attempt)
                if (committed and attempt["status"] in ("succeeded", "failed")
                        and session._journal.records["request:" + ref].get("replaces")):
                    _copy_crash_position(session, cold_dir)
                return committed

            monkeypatch.setattr(session, "_record_attempt", snapshot_after_replacement)
            submission = await session.submit(request_id="r2", content=question)
            assert await _wait(submission) == expected

        credential = "secret" if route_drift else None
        async with _deployment(
            cold_dir, channel, [current], credential=credential,
        ) as (server, protocol, refs):
            session = server.open_session(**address)
            submission = await session.submit(request_id="r2", content=question)
            attempts = {key: value for key, value in session._journal.records.items()
                        if key.startswith("attempt:")}
            server.recover()
            assert await _wait(submission) == expected
            assert refs == []
            assert protocol.calls == 0
            assert {key: value for key, value in session._journal.records.items()
                    if key.startswith("attempt:")} == attempts

    asyncio.run(run())


def test_cold_recover_closes_interrupted_child_despite_route_drift(tmp_path):
    def channel():
        return define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=PARENT_MARKER,
            delegation={"maxGeneration": 1, "maxChildren": 1, "targets": {
                "probe": {"model": _MODEL, "instructions": CHILD_MARKER,
                          "end": {"type": "object"}},
            }},
        )

    async def run():
        live_dir, cold_dir = tmp_path / "live", tmp_path / "cold"
        address = {"channel": "chat", "session_id": str(uuid4()), "principal": PRINCIPAL}
        child = Lane([(asyncio.Event(), text_result("too late"))])
        protocol = RouterProtocol({
            PARENT_MARKER: Lane([create_call("probe"), observe_child()]),
            CHILD_MARKER: child,
        })
        async with _deployment(
            live_dir, channel(), [PROVIDER, _LEGACY], credential="test-value",
            protocol=protocol,
        ) as (server, _, _):
            session = server.create_session(**address)
            await _submit(session)
            async with asyncio.timeout(5):
                while not (child.streams and session._waiters):
                    await asyncio.sleep(0)
            binding = session.view()["implementation"]
            [child_key] = session._children
            [request_ref] = [
                key.removeprefix("request:")
                for key, request in session._journal.records.items()
                if key.startswith("request:")
                and request["owner"].get("conversationKey") == child_key
            ]
            attempt_key = f"attempt:{request_ref}:1"
            assert session._journal.records[attempt_key]["status"] == "pending"
            _copy_crash_position(session, cold_dir)

        current = {**_LEGACY, "baseUrl": "https://different.example.test/v1"}
        async with _deployment(
            cold_dir, channel(), [PROVIDER, current], credential="test-value",
        ) as (server, protocol, refs):
            session = server.open_session(**address)
            assert session.view()["implementation"] == binding
            assert binding["compatible"] is True
            assert session._journal.records[attempt_key]["status"] == "pending"
            submission = await _submit(session)
            server.recover()
            assert await _wait(submission) == _COMPLETED
            closed = session._journal.records[child_key]
            assert (closed["status"], closed["code"]) == ("failed", "result-unknown")
            assert refs == [PROVIDER["auth"]["credentialRef"]]
            [sent] = protocol.requests
            assert sent["provider"]["id"] == PROVIDER["id"]

    asyncio.run(run())


@pytest.mark.parametrize("legacy", [False, True], ids=["binding-hash", "legacy-request"])
def test_cold_recover_selected_provider_requires_original_binding(tmp_path, legacy):
    def channel():
        return define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Answer briefly.",
            configuration={"conversations": {"main": {"model": ["prov/text", _MODEL]}}},
            delegation={"maxGeneration": 1, "maxChildren": 1, "targets": {
                "answer": {"model": _MODEL, "instructions": "Answer briefly.",
                           "end": {"type": "object"}},
            }},
        )

    async def run():
        address = {"channel": "chat", "session_id": str(uuid4()), "principal": PRINCIPAL}
        providers = [PROVIDER, _LEGACY]
        async with _deployment(tmp_path, channel(), providers) as (server, protocol, refs):
            session = server.create_session(**address)
            session.configure(
                {"conversations": {"main": {"model": _MODEL}}},
                branch_id=session.configuration()["branchId"],
            )
            assert await _wait(await _submit(session)) == _BLOCKED
            [request] = session.activity()["requests"]
            assert refs == [_AUTH["credentialRef"]]
            assert protocol.calls == 0
            journal_path = session._journal.path

        if legacy:
            rows = [json.loads(line) for line in journal_path.read_bytes().splitlines()]
            request_key = "request:" + request["requestRef"]
            for row in rows:
                for change in row["changes"]:
                    if change["id"] == request_key:
                        del change["value"]["modelBindingHash"]
            journal_path.write_text(
                "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8",
            )

        async with _deployment(
            tmp_path, channel(), providers, credential="rotated-secret",
        ) as (server, protocol, refs):
            session = server.open_session(**address)
            submission = await _submit(session)
            assert await _wait(submission) == _BLOCKED
            assert refs == []
            assert protocol.calls == 0
            if legacy:
                with pytest.raises(ServiceError) as raised:
                    server.recover()
                assert (raised.value.code, raised.value.status) == (
                    "implementation-incompatible", 409,
                )
                await asyncio.sleep(0)
                assert refs == []
                assert protocol.calls == 0
                return
            server.recover()
            assert await _wait(submission) == _COMPLETED
            assert refs == [_AUTH["credentialRef"]]
            [sent] = protocol.requests
            assert sent["provider"]["id"] == "gateway"
            assert sent["payload"]["model"] == _SELECTED["wireModelId"]

    asyncio.run(run())
