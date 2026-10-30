"""Start the example BYOK HTTP service."""
import asyncio
import hmac
import os
from pathlib import Path
import signal
import sys

from aiohttp import web

from solaris_agent import create_agent_server, define_generation_channel, hash_artifacts
from solaris_agent.http import create_http_app


PYTHON_DIR = Path(__file__).resolve().parents[1]
PRINCIPAL = {"namespace": "local", "id": "demo-user", "scope": "demo"}


def required(name):
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing environment variable: {name}")
    return value


async def main():
    token = required("SOLARIS_API_TOKEN")
    if len(token) < 24:
        raise RuntimeError("SOLARIS_API_TOKEN must contain at least 24 characters")
    model_id = required("SOLARIS_MODEL")
    context_tokens = int(required("SOLARIS_CONTEXT_TOKENS"))
    max_output_tokens = int(required("SOLARIS_MAX_OUTPUT_TOKENS"))

    def read_output(text, _input):
        if not text.strip():
            raise ValueError("Empty output")
        return {"text": text}

    channel = define_generation_channel(
        name="text",
        version="1",
        generate={
            "model": "primary/" + model_id,
            "instructions": "Return a concise answer using only the supplied material.",
            "sampling": {"maxOutputTokens": max_output_tokens},
        },
        read_output=read_output,
    )
    provider = {
        "id": "primary",
        "type": "chat-completions",
        "baseUrl": required("SOLARIS_ENDPOINT"),
        "auth": {"scheme": "bearer", "credentialRef": "primary-key"},
        "models": [{"id": model_id, "contextTokens": context_tokens, "maxOutputTokens": max_output_tokens}],
    }
    core = await create_agent_server(
        data_dir=os.environ.get("SOLARIS_DATA_DIR", "data"),
        channels=[channel],
        providers=[provider],
        implementation_hashes={"text": hash_artifacts([
            PYTHON_DIR / "src",
            Path(__file__),
            PYTHON_DIR / "pyproject.toml",
            PYTHON_DIR / "uv.lock",
        ])},
        authorize=lambda access: (
            access["principal"].get("namespace") == PRINCIPAL["namespace"]
            and access["principal"].get("id") == PRINCIPAL["id"]
            and access["principal"].get("scope") == PRINCIPAL["scope"]
            and access["channel"] == "text"
        ),
        resolve_credential=lambda _owner, _ref: required("SOLARIS_LLM_KEY"),
        log=lambda event: print(event, file=sys.stderr),
    )
    await core.recover()

    def authenticate(request):
        supplied = request.headers.get("Authorization", "")
        if not supplied.startswith("Bearer "):
            return None
        if hmac.compare_digest(supplied[7:].encode(), token.encode()):
            return PRINCIPAL
        return None

    app = create_http_app(core, authenticate)
    app.on_shutdown.append(lambda _: core.close())
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, os.environ.get("HOST", "0.0.0.0"), int(os.environ.get("PORT", "3000")))
    try:
        await site.start()
        stopped = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stopped.set)
        await stopped.wait()
    finally:
        await runner.cleanup()
        await core.close()


if __name__ == "__main__":
    asyncio.run(main())
