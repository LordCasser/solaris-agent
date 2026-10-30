import asyncio
import json
import tempfile
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel, define_tool

OWNER = {"namespace": "audit", "id": "owner", "scope": "test"}
PROVIDER = {
    "id": "model", "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": 4096, "maxOutputTokens": 256}],
}
ROLE = {"model": "model/text", "instructions": "Answer", "sampling": {"maxOutputTokens": 64}}
HASH = "a" * 64


class Model:
    def __init__(self):
        self.calls = 0

    async def stream(self, _request):
        self.calls += 1
        if self.calls == 1:
            yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                {"id": "lookup-call", "name": "lookup", "arguments": json.dumps({"query": "private query"})}
            ]}
        else:
            yield {"type": "result", "text": "done", "stop": "stop"}


async def main():
    with tempfile.TemporaryDirectory(prefix="solaris-audit-delete-facts-") as directory:
        channel = define_interactive_channel(name="chat", version="1", tools=["lookup"], conversation=ROLE)
        lookup = define_tool(
            name="lookup", description="Lookup", parameters={
                "type": "object",
                "properties": {"query": {"type": "string"}},
                "required": ["query"],
                "additionalProperties": False,
            },
            execute=lambda args, _context: {"data": {"secret": args["query"]}},
        )
        core = await create_agent_server(
            data_dir=directory,
            channels=[channel],
            providers=[PROVIDER],
            registered_tools=[lookup],
            implementation_hashes={"chat": HASH},
            authorize=lambda _access: True,
            resolve_credential=lambda *_: "key",
            protocol=Model(),
        )
        try:
            session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
            initial = await session.view()
            branch = initial["branch"]
            receipt = await session.submit(branch_id=branch["branchId"], request_id="run", content="start")
            print("submission:", await receipt.wait())
            conversation_id = initial["conversationId"]
            before = await session.tool_facts(request_id="run", conversation_id=conversation_id)
            print("before delete facts:", before["items"])
            fact = next(item for item in before["items"] if item["name"] == "lookup")
            await core.delete_session(channel="chat", session_id=session.session_id, principal=OWNER)
            after_facts = await session.tool_facts(request_id="run", conversation_id=conversation_id)
            after_value = await session.read_tool_value(
                request_id="run", conversation_id=conversation_id,
                call_ref=fact["callRef"], field="evidence",
            )
            print("old handle facts after delete:", after_facts["items"])
            print("old handle evidence after delete:", after_value)
        finally:
            await core.close()


if __name__ == "__main__":
    asyncio.run(main())
