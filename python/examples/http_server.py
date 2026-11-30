"""Minimal stdlib HTTP/SSE delivery layer over Solaris Agent Python SDK (Layers 1–5)."""

import asyncio
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from solaris_agent import (
    ServiceError,
    create_agent_server,
    define_profile,
    define_tool,
)


def build_reference_server(data_dir: Path, protocol: Any = None):
    """Assemble a minimal reference AgentServer with one echo tool and unified Profile."""
    echo_tool = define_tool(
        name="echo",
        description="Echo back the provided message.",
        usage_prompt="Use `echo` to test tool invocation.",
        parameters={
            "type": "object",
            "required": ["text"],
            "properties": {"text": {"type": "string"}},
        },
        execute=lambda args, _ctx: {"echo": args["text"]},
        idempotent=True,
    )
    main_profile = define_profile(
        id="main",
        instructions="You are a concise Solaris Agent assistant.",
        models={"default": "openai/gpt-4o-mini"},
        tools=["echo"],
        tool_scheduling={"maxConcurrentTools": 4},
        human_interaction={"allowAskUser": True, "askTimeoutMs": 300_000},
    )
    provider = {
        "id": "openai",
        "type": "chat-completions",
        "baseUrl": os.environ.get("OPENAI_BASE_URL", "https://api.openai.com/v1"),
        "auth": {"scheme": "bearer", "credentialRef": "openai-key"},
        "models": [
            {"id": "gpt-4o-mini", "contextTokens": 128_000, "maxOutputTokens": 4_096},
        ],
    }
    return create_agent_server(
        data_dir=data_dir,
        profiles=[main_profile],
        providers=[provider],
        registered_tools=[echo_tool],
        resolve_credential=lambda _ref: os.environ.get("OPENAI_API_KEY", ""),
        protocol=protocol,
    )


def run_http_server(host: str = "127.0.0.1", port: int = 8080, data_dir: str = "./.solaris-data") -> None:
    """Start a minimal HTTP delivery server exposing session, directive, and interaction endpoints."""
    loop = asyncio.new_event_loop()
    server = build_reference_server(Path(data_dir))

    def _run(coro):
        return asyncio.run_coroutine_threadsafe(coro, loop).result()

    class Handler(BaseHTTPRequestHandler):
        def _send_json(self, status: int, body: Any) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            try:
                if self.path == "/sessions":
                    self._send_json(200, {"sessions": server.list_sessions()})
                    return
                self._send_json(404, {"error": "not-found"})
            except ServiceError as exc:
                self._send_json(exc.status, {"error": exc.code, "details": exc.details})

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}
            try:
                if self.path == "/sessions":
                    sess = _run(server.create_session(profile_id=body.get("profileId", "main"), session_id=body.get("sessionId")))
                    self._send_json(201, sess.view())
                    return
                parts = [p for p in self.path.split("/") if p]
                if len(parts) == 3 and parts[0] == "sessions" and parts[2] == "directives":
                    sess = _run(server.open_session(parts[1]))
                    res = _run(
                        sess.directive(
                            body["control"],
                            body.get("behaviors", []),
                            conversation_id=body.get("conversationId"),
                            request_id=body.get("requestId"),
                            cancel_running_tools=bool(body.get("cancelRunningTools", False)),
                        )
                    )
                    self._send_json(202, res)
                    return
                if len(parts) == 4 and parts[0] == "sessions" and parts[2] == "interactions":
                    sess = _run(server.open_session(parts[1]))
                    res = _run(sess.interactions.resolve(parts[3], body))
                    self._send_json(200, res)
                    return
                self._send_json(404, {"error": "not-found"})
            except ServiceError as exc:
                self._send_json(exc.status, {"error": exc.code, "details": exc.details})

    import threading

    bg = threading.Thread(target=loop.run_forever, daemon=True)
    bg.start()
    httpd = ThreadingHTTPServer((host, port), Handler)
    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()
        _run(server.close())
        loop.call_soon_threadsafe(loop.stop)


if __name__ == "__main__":
    run_http_server()
