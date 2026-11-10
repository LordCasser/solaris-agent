import asyncio
from functools import wraps
import hashlib
import json
from uuid import uuid4

from solaris_agent import ServiceError, create_agent_server, define_interactive_channel, define_tool


OWNER = {"namespace": "tool-arguments", "id": "owner", "scope": "test"}
PROVIDER = {"id": "model", "type": "chat-completions", "baseUrl": "https://invalid.test/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 1_000_000, "maxOutputTokens": 200_000}]}
HASH = "a" * 64
ROLE = {"model": "model/text", "instructions": "Call the tool.",
        "sampling": {"maxOutputTokens": 100_000}, "context": {"headroomTokens": 0, "keepRecentTokens": 256}}
SCHEMA = {"type": "object", "properties": {"blob": {"type": "string"}},
          "required": ["blob"], "additionalProperties": False}


def run_async(function):
    @wraps(function)
    def wrapped(*args, **kwargs):
        return asyncio.run(function(*args, **kwargs))
    return wrapped


class Protocol:
    def __init__(self, results):
        self.results = results
        self.requests = []

    async def stream(self, request):
        self.requests.append(request)
        yield {"type": "result", **self.results[len(self.requests) - 1]}


def result(text="done"):
    return {"text": text, "blocks": [{"type": "text", "text": text}] if text else [], "stop": "stop"}


def large_tool(*, parse=lambda value: value, execute=None):
    return define_tool(name="large", description="Inspect a large blob.", parameters=SCHEMA,
                       parse_arguments=parse,
                       execute=execute or (lambda args, *_: {"data": {"bytes": len(args["blob"].encode()),
                           "sha256": hashlib.sha256(args["blob"].encode()).hexdigest()}}), replay="safe")


def channel():
    return define_interactive_channel(name="chat", version="1", tools=["large"],
                                      conversation=ROLE, limits={"timeoutMs": 60000, "requestTimeoutMs": 60000})


async def server(path, protocol, tool, authorize=lambda _access: True):
    return await create_agent_server(data_dir=path, channels=[channel()], providers=[PROVIDER],
                                     registered_tools=[tool], implementation_hashes={"chat": HASH},
                                     authorize=authorize, resolve_credential=lambda *_: "key", protocol=protocol,
                                     max_model_output_bytes=1024, max_artifact_bytes=2_000_000)


@run_async
async def test_tool_arguments_are_referenced_once_and_prepared_parse_survives_cold_resume(tmp_path):
    source = "x" * 20_000
    raw = '{ "blob" : ' + json.dumps(source) + ' }'
    parse_calls, executed = [], []

    def parse(value):
        parse_calls.append(value["blob"])
        return {"blob": value["blob"].upper() * 56}

    def execute(arguments, *_):
        executed.append(arguments["blob"])
        return {"data": {"bytes": len(arguments["blob"].encode()),
                          "sha256": hashlib.sha256(arguments["blob"].encode()).hexdigest()}}

    tool = large_tool(parse=parse, execute=execute)
    prepared_wait, release_auth = asyncio.Event(), asyncio.Event()
    hold_prepared_authorization = True

    async def authorize(access):
        if (hold_prepared_authorization and access.get("action") == "tool"
                and "arguments" in access.get("tool", {})):
            prepared_wait.set()
            await release_auth.wait()
        return True

    first_protocol = Protocol([{"text": "", "blocks": [], "stop": "tools", "toolCalls": [
        {"id": "provider-large", "name": "large", "arguments": raw}]}])
    core = await server(tmp_path, first_protocol, tool, authorize)
    session_id = str(uuid4())
    try:
        session = await core.create_session(channel="chat", session_id=session_id, principal=OWNER)
        branch_id = (await session.view())["branch"]["branchId"]
        await session.submit(branch_id=branch_id, request_id="first", content="question")
        await asyncio.wait_for(prepared_wait.wait(), 3)
        stored = session._stored
        call_key, call = next((key, value) for key, value in stored.records.items() if key.startswith("call:"))
        request = stored.records["request:" + call["responseRef"]]
        assert len(parse_calls) == 1 and call["attempts"] == 0 and "preparedArtifact" in call
        assert request["result"]["toolCalls"][0]["arguments"] == raw
        rows = [json.loads(line) for line in stored.journal.path.read_text().splitlines()]
        physical_request = next(change["value"] for row in reversed(rows) for change in row["changes"]
                                if change["id"] == "request:" + call["responseRef"])
        physical_call = next(change["value"] for row in rows for change in row["changes"]
                             if change["id"] == call_key)
        physical_assistant = next(change["value"] for row in rows for change in row["changes"]
                                  if change["id"].startswith("message:") and change["value"].get("responseRef") == call["responseRef"])
        assert "toolCalls" not in physical_request["result"]
        assert "rawArguments" not in physical_call and physical_call["responseRef"] == call["responseRef"]
        assert "toolCalls" not in physical_assistant and "content" not in physical_assistant
        await session.close()
    finally:
        release_auth.set()
        await core.close()

    hold_prepared_authorization = False
    reopened_protocol = Protocol([result()])
    reopened = await server(tmp_path, reopened_protocol, tool, authorize)
    try:
        session = await reopened.open_session(channel="chat", session_id=session_id, principal=OWNER)
        await session.resume()
        assert await asyncio.wait_for(session.submission("first").wait(), 10) == {"status": "completed", "output": "done"}
        assert len(parse_calls) == 1
        transformed = source.upper() * 56
        assert executed == [transformed]
        conversation_id = (await session.activity())["conversations"][0]["conversationId"]
        facts = await session.tool_facts(conversation_id=conversation_id, request_id="first")
        fact = next(item for item in facts["items"] if item["name"] == "large")
        assert "ref" in fact["arguments"]
        value = await session.read_tool_value(conversation_id=conversation_id, request_id="first",
                                              call_ref=fact["callRef"], field="arguments", max_bytes=65536)
        reconstructed = value["text"]
        while not value["done"]:
            value = await session.read_tool_value(conversation_id=conversation_id, request_id="first",
                                                  call_ref=fact["callRef"], field="arguments",
                                                  offset=value["nextOffset"], max_bytes=65536)
            reconstructed += value["text"]
        assert json.loads(reconstructed) == {"blob": transformed}
    finally:
        await reopened.close()


@run_async
async def test_prepared_argument_file_failure_is_not_executed_storage_failure(tmp_path):
    blob = "y" * 10_000
    raw = json.dumps({"blob": blob})
    executed = []
    tool = large_tool(execute=lambda value, *_: (executed.append(value) or {"data": {"ok": True}}))
    protocol = Protocol([{"text": "", "blocks": [], "stop": "tools", "toolCalls": [
        {"id": "provider-large", "name": "large", "arguments": raw}]}, result()])
    core = await server(tmp_path, protocol, tool)
    try:
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        original_write = session._stored.write_artifact
        writes = 0

        def fail_prepared_write(reference, data):
            nonlocal writes
            writes += 1
            if writes == 2:
                raise OSError("disk unavailable")
            return original_write(reference, data)

        session._stored.write_artifact = fail_prepared_write
        branch_id = (await session.view())["branch"]["branchId"]
        await session.submit(branch_id=branch_id, request_id="failed-write", content="question")
        assert await asyncio.wait_for(session.submission("failed-write").wait(), 10) == {
            "status": "completed", "output": "done"}
        assert not executed
        conversation_id = (await session.activity())["conversations"][0]["conversationId"]
        facts = await session.tool_facts(conversation_id=conversation_id, request_id="failed-write")
        failed, = [fact for fact in facts["items"] if fact["name"] == "large"]
        assert failed["outcome"] == "not-executed" and failed["code"] == "storage-failed"
        assert len(protocol.requests) == 2
    finally:
        await core.close()


@run_async
async def test_prepared_arguments_over_artifact_limit_are_not_written(tmp_path):
    executed = []
    tool = large_tool(parse=lambda _value: {"blob": "z" * 2_000_001},
                      execute=lambda value, *_: (executed.append(value) or {"data": {"ok": True}}))
    protocol = Protocol([{"text": "", "blocks": [], "stop": "tools", "toolCalls": [
        {"id": "provider-large", "name": "large", "arguments": json.dumps({"blob": "small"})}]}, result()])
    core = await server(tmp_path, protocol, tool)
    try:
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        writes = []
        original_write = session._stored.write_artifact

        def record_write(reference, data):
            writes.append(data)
            return original_write(reference, data)

        session._stored.write_artifact = record_write
        branch_id = (await session.view())["branch"]["branchId"]
        await session.submit(branch_id=branch_id, request_id="oversized-prepared", content="question")
        assert await asyncio.wait_for(session.submission("oversized-prepared").wait(), 10) == {
            "status": "completed", "output": "done"}
        assert len(writes) == 2 and max(map(len, writes)) < 2_000_000
        assert not executed and len(protocol.requests) == 2
        conversation_id = (await session.activity())["conversations"][0]["conversationId"]
        facts = await session.tool_facts(conversation_id=conversation_id, request_id="oversized-prepared")
        failed, = [fact for fact in facts["items"] if fact["name"] == "large"]
        assert failed["outcome"] == "not-executed" and failed["code"] == "tool-arguments-too-large"
    finally:
        await core.close()


@run_async
async def test_cold_replay_rejects_inline_tool_calls_next_to_response_reference(tmp_path):
    tool = large_tool()
    protocol = Protocol([{"text": "", "blocks": [], "stop": "tools", "toolCalls": [
        {"id": "provider-large", "name": "large", "arguments": json.dumps({"blob": "small"})}]}, result()])
    core = await server(tmp_path, protocol, tool)
    session_id = str(uuid4())
    try:
        session = await core.create_session(channel="chat", session_id=session_id, principal=OWNER)
        branch_id = (await session.view())["branch"]["branchId"]
        receipt = await session.submit(branch_id=branch_id, request_id="conflicting-ref", content="question")
        assert await asyncio.wait_for(receipt.wait(), 10) == {"status": "completed", "output": "done"}
        journal_path = session._stored.journal.path
    finally:
        await core.close()

    rows = [json.loads(line) for line in journal_path.read_text().splitlines()]
    message = next(change["value"] for row in rows for change in row["changes"]
                   if change["id"].startswith("message:") and change["value"].get("responseRef"))
    message["toolCalls"] = []
    journal_path.write_text("".join(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n"
                                       for row in rows))

    reopened = await server(tmp_path, Protocol([]), tool)
    try:
        try:
            await reopened.open_session(channel="chat", session_id=session_id, principal=OWNER)
        except ServiceError as error:
            assert error.code == "corrupt-session"
        else:
            raise AssertionError("cold replay accepted inline toolCalls beside a responseRef")
    finally:
        await reopened.close()
