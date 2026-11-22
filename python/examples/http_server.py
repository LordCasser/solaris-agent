#!/usr/bin/env python3
"""Reference HTTP/SSE delivery for the Solaris Agent Python SDK.

Not part of the SDK contract
----------------------------
The SDK ships in-process APIs only: assemble a server, create a session, then
submit, read, cancel and close. It exports no HTTP server, no routes and no
authentication, because a deployment owns its network surface. This module is
a **reference delivery layer** -- a small, copyable example of wrapping the
public API with the Python standard library. It is not imported by the
package, not listed in ``solaris_agent.__all__``, and nothing in the SDK
depends on it. Application code is expected to copy and modify it.

It serves one generation channel named ``text``:

    GET    /channels/text/sessions
    PUT    /channels/text/sessions/{sessionId}
    GET    /channels/text/sessions/{sessionId}
    DELETE /channels/text/sessions/{sessionId}
    POST   /channels/text/sessions/{sessionId}/inputs
    GET    /channels/text/sessions/{sessionId}/inputs/{requestId}
    GET    /channels/text/sessions/{sessionId}/inputs/{requestId}/events
    GET    /channels/text/sessions/{sessionId}/usage
    POST   /channels/text/sessions/{sessionId}/cancellations
    GET    /channels/text/sessions/{sessionId}/safe-points
    POST   /channels/text/sessions/{sessionId}/rewinds
    POST   /channels/text/sessions/{sessionId}/compactions

Every response carries ``Cache-Control: no-store``; errors are
``{"error": {"code": ...}}`` with the SDK ``ServiceError`` status. Start it
with ``<venv python> python/examples/http_server.py``; the environment
variables are documented in ``examples/README.md``.
"""

import asyncio
import hmac
import json
import os
import signal
import sys
import threading
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel, define_interactive_channel)

#: The one channel this reference declares. Routes carry it in the path; any
#: other name reaches the SDK and is refused there as `unknown-channel`.
CHANNEL = "text"
#: Provider and credential references used by the declared channel.
PROVIDER = "primary"
CREDENTIAL = "llm"
#: The single principal the HTTP layer authenticates. A real host replaces
#: this with its own identity and its own `authorize` policy.
PRINCIPAL = {"namespace": "reference", "id": "http-example"}
#: Input states that mean the session still holds unfinished work.
OPEN_STATUS = ("accepted", "queued", "running", "blocked")
#: Upper bound for one request body; the SDK refuses oversized records later.
MAX_BODY_BYTES = 1 << 20


def _required(environment, name):
    """Read one mandatory environment variable."""
    value = environment.get(name)
    if not value:
        raise SystemExit(f"missing required environment variable: {name}")
    return value


def _integer(environment, name, default=None):
    """Read one integer environment variable, keeping its declared default."""
    raw = environment.get(name)
    if not raw:
        if default is None:
            raise SystemExit(f"missing required environment variable: {name}")
        return default
    try:
        return int(raw)
    except ValueError:
        raise SystemExit(f"{name} must be an integer") from None


def _session_view(view):
    """Add the two delivery facts published beside the SDK session view.

    ``session.view()`` reports the committed status, kind, capabilities and
    implementation binding. The delivery contract publishes two more facts:
    ``active`` (the session still holds unfinished work; interactive and
    workflow already project their own branch-local value, so it is kept) and
    ``cancelRequested`` (the latest input was settled by a cancel decision).
    Both are derived from the one read, so a cold session projects the same
    view as a live one.
    """
    view = dict(view)
    view.setdefault("active", view["status"] in OPEN_STATUS)
    view["cancelRequested"] = view["status"] == "cancelled"
    return view


def _input_body(view):
    """Publish one input view as the field set the delivery contract names.

    ``commitSeq`` and ``contentVersion`` are part of it; ``output`` is copied
    only when the SDK includes it, which happens once the input is terminal.
    ``InputView.error`` keeps ``message`` and optional ``details`` for
    in-process callers, but the delivered error is the stable code only: the
    SDK's ``message`` is either empty or a repeat of the code, so forwarding
    it would make the same failure differ by language.
    """
    body = {"requestId": view["requestId"], "sessionId": view["sessionId"],
            "status": view["status"], "progress": view["progress"],
            "cancelRequested": view["cancelRequested"],
            "commitSeq": view["commitSeq"],
            "contentVersion": view["contentVersion"]}
    if "delivery" in view:
        for field in ("delivery", "turnId", "branchId", "historyHead"):
            if field in view:
                body[field] = view[field]
    if "output" in view:
        body["output"] = view["output"]
    if "error" in view:
        body["error"] = {"code": view["error"]["code"]}
    return body


def _single_values(query, names, code):
    """Read a query string with at most one value per declared parameter."""
    values = parse_qs(query, keep_blank_values=True)
    if set(values) - set(names) or any(len(items) != 1 for items in values.values()):
        raise ServiceError(code)
    return {name: items[0] for name, items in values.items()}


class Application:
    """The assembled SDK server plus the HTTP facts every route needs."""

    def __init__(self, environment=None):
        environment = os.environ if environment is None else environment
        self.token = _required(environment, "SOLARIS_API_TOKEN")
        self._model_key = _required(environment, "SOLARIS_LLM_KEY")
        endpoint = _required(environment, "SOLARIS_ENDPOINT")
        model = _required(environment, "SOLARIS_MODEL")
        context_tokens = _integer(environment, "SOLARIS_CONTEXT_TOKENS")
        max_output_tokens = _integer(environment, "SOLARIS_MAX_OUTPUT_TOKENS")
        self.host = environment.get("HOST") or "127.0.0.1"
        self.port = _integer(environment, "PORT", 3000)
        self.loop = None  # Bound by `serve` before any HTTP thread can call in.
        declaration = dict(name=CHANNEL, version="1", model=f"{PROVIDER}/{model}",
                           instructions="Answer the caller's input in a few sentences.",
                           sampling={"maxOutputTokens": max_output_tokens})
        channel = (define_interactive_channel(**declaration)
                   if environment.get("SOLARIS_INTERACTIVE") == "1"
                   else define_generation_channel(**declaration, read_output=lambda text, _content: {"text": text}))
        self.server = create_agent_server(
            data_dir=environment.get("SOLARIS_DATA_DIR") or "data",
            channels=[channel],
            providers=[{
                "id": PROVIDER,
                "type": "chat-completions",
                "baseUrl": endpoint,
                "auth": {"scheme": "bearer", "credentialRef": CREDENTIAL},
                "models": [{"id": model, "contextTokens": context_tokens,
                            "maxOutputTokens": max_output_tokens}]}],
            authorize=lambda access: access["principal"] == PRINCIPAL,
            resolve_credential=self._credential)

    def _credential(self, _principal, reference):
        """BYOK: hand out the deployment key for its one declared provider."""
        if reference != CREDENTIAL:
            raise ServiceError("invalid-credential", 503)
        return self._model_key

    def call(self, coroutine):
        """Run one SDK coroutine on the loop from an HTTP worker thread."""
        return asyncio.run_coroutine_threadsafe(coroutine, self.loop).result()

    def authenticated(self, authorization):
        """Compare the Bearer token without leaking matching prefixes."""
        scheme, _, token = (authorization or "").partition(" ")
        if scheme != "Bearer":
            return False
        return hmac.compare_digest(token.encode(), self.token.encode())

    # Every route below is a coroutine: session state belongs to the loop, so
    # an HTTP worker thread never reads or writes it directly.

    # -- session routes ---------------------------------------------------

    async def sessions(self, channel):
        return [_session_view(view) for view in
                self.server.list_sessions(channel=channel, principal=PRINCIPAL)]

    async def open(self, channel, session_id):
        """Open one logged session; never creates, recovers or schedules one."""
        return self.server.open_session(channel=channel, session_id=session_id,
                                        principal=PRINCIPAL)

    async def create(self, channel, session_id):
        """Create idempotently; 201 only when this call created the session."""
        try:
            session = await self.open(channel, session_id)
        except ServiceError as error:
            if error.code != "session-not-found":
                raise
            created = self.server.create_session(
                channel=channel, session_id=session_id, principal=PRINCIPAL)
            return 201, _session_view(created.view())
        return 200, _session_view(session.view())

    async def view(self, channel, session_id):
        return _session_view((await self.open(channel, session_id)).view())

    async def delete(self, channel, session_id):
        self.server.delete_session(channel=channel, session_id=session_id)

    # -- input routes -----------------------------------------------------

    async def admit(self, channel, session_id, body):
        """Admit one input; the first commit answers 202, a replay 200."""
        session = await self.open(channel, session_id)
        if set(body) - {"requestId", "content", "mode", "branchId", "turnId"}:
            raise ServiceError("invalid-input")
        request_id = body.get("requestId")
        if not isinstance(request_id, str):
            raise ServiceError("invalid-input")
        replay = session.find_input(request_id)
        if replay is None:
            mode = body.get("mode", "followUp")
            if "mode" in body and mode != "interrupt" and session.view()["kind"] != "interactive":
                raise ServiceError("unsupported-capability")
            branch = body.get("branchId")
            if mode == "interrupt" and (not isinstance(branch, str) or not branch):
                raise ServiceError("invalid-branch-id")
            target = {"turn_id": body["turnId"]} if "turnId" in body else {}
            await session.submit(request_id=request_id, content=body.get("content"),
                                 mode=mode, branch_id=branch, **target)
        # `status` and `progress` are pinned to the admission instant and
        # built from what this call established instead of re-read: a fresh
        # read could already report `generating` if the model starts before
        # the reply is written. A replay is not a new admission and only
        # reports whether that original input has since been stopped.
        # `commitSeq`/`contentVersion` belong to the input view, not here.
        receipt = {"requestId": request_id, "sessionId": session_id,
                   "status": "accepted", "progress": {"phase": "accepted"},
                   "cancelRequested": (replay["cancelRequested"]
                                       if replay is not None else False)}
        location = {"Location": f"/channels/{channel}/sessions/{session_id}"
                                f"/inputs/{request_id}"}
        return (200 if replay is not None else 202,
                {} if replay is not None else location, receipt)

    async def input_view(self, channel, session_id, request_id):
        view = (await self.open(channel, session_id)).find_input(request_id)
        if view is None:
            raise ServiceError("input-not-found", 404)
        return _input_body(view)

    async def events(self, channel, session_id, request_id):
        """Open one input observation; the handler streams it below."""
        stream = InputStream(await self.open(channel, session_id), request_id)
        await stream.open()  # A missing input must fail before any header.
        return stream

    # -- usage and control routes -----------------------------------------

    async def usage(self, channel, session_id, query):
        values = _single_values(query, ("requestId", "investigationRef"),
                                "invalid-usage-scope")
        return (await self.open(channel, session_id)).usage(
            request_id=values.get("requestId"),
            investigation_ref=values.get("investigationRef"))

    async def cancel(self, channel, session_id, body):
        if set(body) - {"turnId", "branchId"}:
            raise ServiceError("invalid-input")
        session = await self.open(channel, session_id)
        return await session.cancel(turn_id=body.get("turnId"), branch_id=body.get("branchId"))

    async def safe_points(self, channel, session_id):
        return (await self.open(channel, session_id)).safe_points()

    async def compact(self, channel, session_id, body):
        """Manual compaction. 201 is the commit; 200 is a same-argument replay."""
        session = await self.open(channel, session_id)
        receipt = await session.compact(body)
        created = receipt.pop("created")
        return (201 if created else 200), {}, receipt

    async def rewind(self, channel, session_id, body):
        receipt = (await self.open(channel, session_id)).rewind(
            operation_id=body.get("operationId"),
            point_id=body.get("pointId"),
            expected_head=body.get("expectedHead"))
        created = receipt.pop("created", False)
        return (201 if created else 200), {}, receipt


class InputStream:
    """One SSE reply's observation of one original input.

    Opening registers an SDK watch; closing releases only that observation.
    Neither step cancels, resumes or rewinds the input: a disconnected
    observer must not change the business outcome it was watching.
    """

    def __init__(self, session, request_id):
        self._session = session
        self._request_id = request_id
        self._watch = None

    async def open(self):
        if self._session.find_input(self._request_id) is None:
            raise ServiceError("input-not-found", 404)
        self._watch = self._session.watch(request_id=self._request_id)

    async def next_event(self):
        """The next committed event, or None once the observation ended."""
        try:
            return await anext(self._watch)
        except StopAsyncIteration:
            return None

    async def close(self):
        if self._watch is not None:
            await self._watch.aclose()


class Handler(BaseHTTPRequestHandler):
    """Translate one HTTP request into SDK calls and one JSON or SSE reply."""

    protocol_version = "HTTP/1.1"
    server_version = "solaris-reference/0.1"

    def do_GET(self):
        self._dispatch("GET")

    def do_PUT(self):
        self._dispatch("PUT")

    def do_POST(self):
        self._dispatch("POST")

    def do_DELETE(self):
        self._dispatch("DELETE")

    def do_PATCH(self):
        self._dispatch("PATCH")

    # -- routing ----------------------------------------------------------

    def _dispatch(self, method):
        # One request per connection: the SSE body ends at EOF, and a plain
        # response must not hold a worker thread for a client that has moved on.
        self.close_connection = True
        try:
            if not self.server.application.authenticated(
                    self.headers.get("Authorization")):
                status, headers, body = (401, {},
                                         {"error": {"code": "unauthenticated"}})
            else:
                status, headers, body = self._route(method)
        except ServiceError as error:
            status, headers, body = self._error(error)
        except (BrokenPipeError, ConnectionResetError):
            return
        except Exception:
            traceback.print_exc()
            status, headers, body = (500, {},
                                     {"error": {"code": "internal-error"}})
        if isinstance(body, InputStream):
            self._stream(body)
        else:
            self._send(status, headers, body)

    def _route(self, method):
        parts = [unquote(part) for part in urlsplit(self.path).path.split("/")
                 if part]
        if len(parts) < 3 or parts[0] != "channels":
            raise ServiceError("not-found", 404)
        channel, tail = parts[1], parts[2:]
        application = self.server.application
        if tail == ["sessions"]:
            if method != "GET":
                return _method_not_allowed(["GET"])
            return 200, {}, application.call(application.sessions(channel))
        if tail[:1] != ["sessions"] or len(tail) < 2:
            raise ServiceError("not-found", 404)
        session_id, resource = tail[1], tail[2:]
        if not resource:
            if method not in ("GET", "PUT", "DELETE"):
                return _method_not_allowed(["GET", "PUT", "DELETE"])
            if method == "PUT":
                status, view = application.call(
                    application.create(channel, session_id))
                location = {"Location": f"/channels/{channel}/sessions/{session_id}"}
                return status, location, view
            if method == "DELETE":
                application.call(application.delete(channel, session_id))
                return 204, {}, None
            return 200, {}, application.call(application.view(channel, session_id))
        if resource == ["inputs"]:
            if method != "POST":
                return _method_not_allowed(["POST"])
            return application.call(
                application.admit(channel, session_id, self._json_body()))
        if len(resource) == 2 and resource[0] == "inputs":
            if method != "GET":
                return _method_not_allowed(["GET"])
            return 200, {}, application.call(
                application.input_view(channel, session_id, resource[1]))
        if len(resource) == 3 and resource[0] == "inputs" and resource[2] == "events":
            if method != "GET":
                return _method_not_allowed(["GET"])
            return 200, {}, application.call(
                application.events(channel, session_id, resource[1]))
        if resource == ["usage"]:
            if method != "GET":
                return _method_not_allowed(["GET"])
            return 200, {}, application.call(
                application.usage(channel, session_id, urlsplit(self.path).query))
        if resource == ["cancellations"]:
            if method != "POST":
                return _method_not_allowed(["POST"])
            return 200, {}, application.call(
                application.cancel(channel, session_id, self._json_body()))
        if resource == ["safe-points"]:
            if method != "GET":
                return _method_not_allowed(["GET"])
            return 200, {}, application.call(
                application.safe_points(channel, session_id))
        if resource == ["rewinds"]:
            if method != "POST":
                return _method_not_allowed(["POST"])
            return application.call(
                application.rewind(channel, session_id, self._json_body()))
        if resource == ["compactions"]:
            if method != "POST":
                return _method_not_allowed(["POST"])
            return application.call(
                application.compact(channel, session_id, self._json_value()))
        raise ServiceError("not-found", 404)

    # -- request and response bodies --------------------------------------

    def _json_body(self):
        value = self._json_value()
        if not isinstance(value, dict):
            raise ServiceError("invalid-json")
        return value

    def _json_value(self):
        """Read bounded JSON, leaving route-specific shape validation to the SDK."""
        length = self.headers.get("Content-Length")
        if not length:
            return {}
        try:
            size = int(length)
        except ValueError:
            raise ServiceError("invalid-json") from None
        if size < 0:
            raise ServiceError("invalid-json")
        if size > MAX_BODY_BYTES:
            raise ServiceError("payload-too-large", 413)
        raw = self.rfile.read(size)
        if not raw:
            return {}
        try:
            value = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise ServiceError("invalid-json") from None
        return value

    def _error(self, error):
        """One SDK refusal as the shared error body, with its own status.

        Only the stable code is published: the SDK's `message` is either
        empty or a repeat of the code, so forwarding it would make the same
        refusal differ between languages, and `details` is an in-process
        diagnostic rather than part of the delivered error body.
        """
        return error.status, {}, {"error": {"code": error.code}}

    def _send(self, status, headers, body):
        data = (b"" if body is None else
                json.dumps(body, ensure_ascii=False,
                           separators=(",", ":")).encode("utf-8"))
        self.send_response(status)
        self.send_header("Cache-Control", "no-store")
        if body is not None:
            self.send_header("Content-Type", "application/json; charset=utf-8")
        if status != 204:
            self.send_header("Content-Length", str(len(data)))
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("Connection", "close")
        self.end_headers()
        if data:
            self.wfile.write(data)

    def _stream(self, stream):
        """Write one input observation as SSE until its `result` event."""
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("Connection", "close")
        self.end_headers()
        application = self.server.application
        try:
            while True:
                event = application.call(stream.next_event())
                if event is None:
                    break
                self.wfile.write(_frame(event))
                self.wfile.flush()
                if event["type"] == "result":
                    break
        except (BrokenPipeError, ConnectionResetError):
            pass  # The observer left; the input it watched keeps running.
        except ServiceError as error:
            print(f"observation ended: {error.code}", file=sys.stderr)
        finally:
            try:
                application.call(stream.close())
            except Exception:  # The loop may already be closing the server.
                pass


def _method_not_allowed(allowed):
    return 405, {"Allow": ", ".join(allowed)}, {"error": {"code": "method-not-allowed"}}


def _frame(event):
    """One SSE frame carrying the SDK's own event object as JSON."""
    data = json.dumps(event, ensure_ascii=False, separators=(",", ":"))
    return f"event: {event['type']}\ndata: {data}\n\n".encode("utf-8")


class HTTPServer(ThreadingHTTPServer):
    """Threaded HTTP front end; each request thread only borrows the loop."""

    daemon_threads = True

    def __init__(self, address, application):
        super().__init__(address, Handler)
        self.application = application


async def restore(application):
    """Open every logged session, then let the SDK settle interrupted work.

    `list_sessions` is a read-only enumeration that neither registers nor
    recovers cold sessions, so each listed session is opened explicitly.
    `recover()` is the SDK's explicit recovery entry and runs inside the loop:
    it settles stopped, expired and unjudged interruptions and continues what
    the SDK may still resume, without waiting for a client to ask.
    """
    for view in await application.sessions(CHANNEL):
        application.server.open_session(channel=CHANNEL,
                                        session_id=view["sessionId"],
                                        principal=PRINCIPAL)
    application.server.recover()


async def serve():
    """Assemble, restore, serve until SIGINT/SIGTERM, then close the SDK."""
    application = Application()
    application.loop = asyncio.get_running_loop()
    httpd = None
    stopping = asyncio.Event()
    try:
        await restore(application)
        httpd = HTTPServer((application.host, application.port), application)
        threading.Thread(target=httpd.serve_forever, name="http",
                         daemon=True).start()
        print(f"solaris reference HTTP delivery on "
              f"http://{application.host}:{application.port}", file=sys.stderr)
        for name in (signal.SIGINT, signal.SIGTERM):
            application.loop.add_signal_handler(name, stopping.set)
        await stopping.wait()
    finally:
        if httpd is not None:
            await asyncio.to_thread(httpd.shutdown)
            httpd.server_close()
        await application.server.close()


if __name__ == "__main__":
    asyncio.run(serve())
