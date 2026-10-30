import asyncio
import tempfile
from uuid import uuid4

from solaris_agent import ServiceError, create_agent_server, define_generation_channel

OWNER = {"namespace": "audit", "id": "owner", "scope": "test"}
PROVIDER = {
    "id": "model", "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": 4096, "maxOutputTokens": 256}],
}
HASH = "a" * 64


class Model:
    async def stream(self, _request):
        yield {"type": "result", "text": "answer", "stop": "stop"}


async def main():
    with tempfile.TemporaryDirectory(prefix="solaris-audit-request-ref-") as directory:
        deny_private_read = False
        deny_all_read = False

        async def authorize(access):
            return not (
                access["action"] == "read"
                and (deny_all_read or deny_private_read and access.get("sources"))
            )

        channel = define_generation_channel(
            name="gen", version="1",
            knowledge=[{"source": "private", "text": "secret"}],
            generate={"model": "model/text", "instructions": "Answer",
                      "sampling": {"maxOutputTokens": 64}},
            read_output=lambda text, _parsed=None: {"text": text},
        )
        core = await create_agent_server(
            data_dir=directory, channels=[channel], providers=[PROVIDER],
            implementation_hashes={"gen": HASH}, authorize=authorize,
            resolve_credential=lambda *_: "key", protocol=Model(),
        )
        try:
            session = await core.create_session(
                channel="gen", session_id=str(uuid4()), principal=OWNER,
            )
            receipt = await session.submit(request_id="one", content="hello")
            print("submission:", await receipt.wait())
            existing_ref = (await session.activity())["requests"][0]["requestRef"]
            deny_private_read = True
            for method in (session.context, session.response):
                for ref in (existing_ref, "not-a-ref"):
                    try:
                        await method(ref)
                    except ServiceError as error:
                        print(f"{method.__name__}({ref!r}) -> {error.code} {error.status}")
            deny_all_read = True
            for ref in (existing_ref, str(uuid4())):
                try:
                    await session.response(ref)
                except ServiceError as error:
                    print(f"all-read-revoked response({ref!r}) -> {error.code} {error.status}")
        finally:
            await core.close()


if __name__ == "__main__":
    asyncio.run(main())
