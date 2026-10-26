"""Run a complete generation session against a controlled local model."""
import asyncio
import tempfile
from uuid import uuid4

from solaris_agent import create_agent_server, define_generation_channel


class ControlledModel:
    async def stream(self, _request):
        yield {"type": "result", "text": "The answer came from the controlled model.", "stop": "stop"}


async def main():
    channel = define_generation_channel(
        name="text",
        version="1",
        generate={
            "model": {"endpoint": "local", "modelId": "controlled"},
            "instructions": "Answer concisely using the supplied material.",
            "sampling": {"maxOutputTokens": 128},
        },
        parse_input=lambda value: value,
        render_input=lambda value: value["prompt"],
        read_output=lambda text, _input: {"text": text},
    )
    endpoint = {
        "id": "local",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "controlled"},
        "models": [{"id": "controlled", "contextTokens": 4096, "maxOutputTokens": 512}],
    }
    owner = {"namespace": "example", "id": "local-user", "scope": "demo"}

    with tempfile.TemporaryDirectory(prefix="solaris-generation-") as data_dir:
        server = await create_agent_server(
            data_dir=data_dir,
            channels=[channel],
            endpoints=[endpoint],
            implementation_hash="0" * 64,
            authorize=lambda _access: True,
            resolve_credential=lambda _owner, _ref: "controlled-secret",
            protocol=ControlledModel(),
        )
        try:
            session = await server.create_session(
                channel="text", session_id=str(uuid4()), principal=owner
            )
            submission = await session.submit(
                request_id="example-request", content={"prompt": "Explain durable generation."}
            )
            result = await submission.wait()
            print(result)
        finally:
            await server.close()


if __name__ == "__main__":
    asyncio.run(main())
