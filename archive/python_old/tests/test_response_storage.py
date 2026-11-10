import asyncio
from functools import wraps
import json
from pathlib import Path
from uuid import uuid4

import pytest

from solaris_agent import ServiceError, create_agent_server, define_interactive_channel
from solaris_agent.core import _validate
from solaris_agent.core.storage.response_storage import decode_change


OWNER = {"namespace": "response-storage", "id": "owner", "scope": "test"}
PROVIDER = {"id": "model", "type": "chat-completions", "baseUrl": "https://invalid.test/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 3_000_000, "maxOutputTokens": 1_000_000}]}
HASH = "a" * 64


def run_async(function):
    @wraps(function)
    def run(*args, **kwargs):
        return asyncio.run(function(*args, **kwargs))
    return run


class Model:
    def __init__(self, bodies):
        self.bodies = bodies
        self.requests = []

    async def stream(self, request):
        self.requests.append(request)
        yield {"type": "result", "text": self.bodies[len(self.requests) - 1], "stop": "stop"}


async def make_core(directory, model):
    channel = define_interactive_channel(
        name="chat", version="1",
        conversation={"model": "model/text", "instructions": "Answer",
                      "sampling": {"maxOutputTokens": 1_000_000}},
        limits={"timeoutMs": 30000, "requestTimeoutMs": 30000},
    )
    return await create_agent_server(
        data_dir=directory, channels=[channel], providers=[PROVIDER],
        implementation_hashes={"chat": HASH}, authorize=lambda _: True,
        resolve_credential=lambda *_: "key", protocol=model,
        max_model_output_bytes=1024 * 1024,
    )


async def completed(session, request_id, content):
    branch = (await session.view())["branch"]["branchId"]
    receipt = await session.submit(branch_id=branch, request_id=request_id, content=content)
    return await asyncio.wait_for(receipt.wait(), 10)


@run_async
async def test_large_response_is_artifact_backed_once_and_survives_cold_read(tmp_path):
    body = "x" * 800_000 + "\\\n" * 50_000
    model = Model([body, "next answer"])
    core = await make_core(tmp_path, model)
    session_id = str(uuid4())
    try:
        session = await core.create_session(channel="chat", session_id=session_id, principal=OWNER)
        assert await completed(session, "first", "large") == {"status": "completed", "output": body}
        first_request = (await session.activity())["requests"][0]["requestRef"]
        response = await session.response(first_request)
        assert response["text"] == body
        assert "".join(block["text"] for block in response["blocks"] if block["type"] == "text") == body
        assert (await session.find_input("first"))["output"] == body
        assistant_key, assistant = next((key, value) for key, value in session._stored.records.items()
                                        if key.startswith("message:") and value.get("responseRef") == first_request)
        candidate = session._stored.records.copy()
        candidate[assistant_key] = {**assistant, "responseRef": str(uuid4())}
        with pytest.raises(ServiceError, match="corrupt-session"):
            _validate(candidate)
        altered = session._stored.records.copy()
        request_key = "request:" + first_request
        altered[request_key] = {**altered[request_key],
                                "resultBody": {**altered[request_key]["resultBody"], "sha256": "0" * 64}}
        with pytest.raises(ServiceError, match="corrupt-session"):
            _validate(altered, session._stored.records)
        raw_rows = [json.loads(line) for line in (session._stored.folder / "main.jsonl").read_text().splitlines()]
        request_row = next(change["value"] for row in reversed(raw_rows) for change in row["changes"]
                           if change["id"] == "request:" + first_request)
        assert "resultBody" in request_row and "text" not in request_row["result"] and "blocks" not in request_row["result"]
        assert (session._stored.folder / "main.jsonl").stat().st_size < 1024 * 1024

        assert await completed(session, "second", "next") == {"status": "completed", "output": "next answer"}
        payload = model.requests[1]["payload"]
        assert any(message.get("content") == body for message in payload["messages"])
    finally:
        await core.close()

    reopened = await make_core(tmp_path, Model([]))
    try:
        session = await reopened.open_session(channel="chat", session_id=session_id, principal=OWNER)
        response = await session.response(first_request)
        assert response["text"] == body
        assert (await session.find_input("first"))["output"] == body
    finally:
        await reopened.close()


@run_async
async def test_response_body_artifact_failure_does_not_retry_model(tmp_path):
    model = Model(["answer", "must not be sampled again"])
    core = await make_core(tmp_path, model)
    try:
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)

        def fail_write(_reference, _data):
            raise OSError("disk unavailable")

        session._stored.write_artifact = fail_write
        result = await completed(session, "failed", "question")
        assert result == {"status": "failed", "code": "storage-failed"}
        assert len(model.requests) == 1
        assert (await session.find_input("failed"))["status"] == "failed"
        attempt, = [value for key, value in session._stored.records.items() if key.startswith("attempt:")]
        assert attempt["outcome"] == "error" and attempt["code"] == "storage-failed" and not attempt["retryable"]
    finally:
        await core.close()


@run_async
async def test_missing_response_body_artifact_rejects_cold_open(tmp_path):
    model = Model(["answer"])
    core = await make_core(tmp_path, model)
    session_id = str(uuid4())
    try:
        session = await core.create_session(channel="chat", session_id=session_id, principal=OWNER)
        assert (await completed(session, "run", "question"))["status"] == "completed"
        request_ref = (await session.activity())["requests"][0]["requestRef"]
        artifact = session._stored.records["request:" + request_ref]["resultBody"]
        artifact_path = session._stored.folder / "artifacts" / (artifact["ref"] + ".json")
    finally:
        await core.close()

    artifact_path.unlink()
    reopened = await make_core(tmp_path, Model([]))
    try:
        with pytest.raises(ServiceError, match="corrupt-session"):
            await reopened.open_session(channel="chat", session_id=session_id, principal=OWNER)
    finally:
        await reopened.close()


def test_decoder_rejects_unsafe_artifact_ref_and_conflicting_response_fields(tmp_path, monkeypatch):
    def unexpected_read(_path):
        raise AssertionError("path must be validated before filesystem access")

    monkeypatch.setattr(Path, "read_bytes", unexpected_read)
    bad_request = {"resultBody": {"ref": "../../outside", "bytes": 1, "sha256": "0" * 64},
                   "result": {"stop": "stop"}}
    with pytest.raises(ServiceError, match="corrupt-session"):
        decode_change(tmp_path, "request:ref", bad_request, {})

    with pytest.raises(ServiceError, match="corrupt-session"):
        decode_change(tmp_path, "message:conversation:message", {
            "responseRef": "ref", "turnId": "turn", "content": "conflict", "blocks": []}, {})

    with pytest.raises(ServiceError, match="corrupt-session"):
        decode_change(tmp_path, "message:conversation:message", {
            "responseRef": "ref", "turnId": "turn", "toolCalls": []}, {})
