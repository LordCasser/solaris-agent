"""Reference HTTP delivery layer for the session HTTP contract.

参考交付层,非 SDK 合同;使用方可复制修改。SDK 本体只提供原生函数 API,
HTTP 路由、SSE 与鉴权暴露由使用方自行包装(见根 openspec demote-http-delivery)。
"""
import asyncio
import inspect
import json
import math
import re
from urllib.parse import unquote_to_bytes

from aiohttp import web

from solaris_agent.errors import ServiceError


MAX_BODY = 128 * 1024


def _reject_json_constant(_value):
    raise ValueError


def create_http_app(core, authenticate):
    async def principal(request):
        value = authenticate(request)
        if inspect.isawaitable(value):
            try:
                value = await asyncio.wait_for(value, 5)
            except TimeoutError:
                raise ServiceError("timeout", 503) from None
        if value is None:
            raise ServiceError("unauthenticated", 401)
        if not isinstance(value, dict) or any(
            not isinstance(value.get(key), str) or not value[key]
            for key in ("namespace", "id", "scope")
        ):
            raise ServiceError("unauthenticated", 401)
        return value

    def path_parts(request):
        raw_path = request.raw_path.split("?", 1)[0]
        parts = []
        for part in raw_path.split("/"):
            if not part:
                continue
            if re.search(r"%(?![0-9A-Fa-f]{2})", part):
                raise ServiceError("invalid-request")
            try:
                parts.append(unquote_to_bytes(part).decode("utf-8"))
            except UnicodeDecodeError:
                raise ServiceError("invalid-request") from None
        return parts

    async def body(request):
        if request.content_type != "application/json":
            raise ServiceError("json-required", 415)
        chunks = []
        size = 0
        async for chunk in request.content.iter_chunked(8192):
            size += len(chunk)
            if size > MAX_BODY:
                raise ServiceError("body-too-large", 413)
            chunks.append(chunk)
        try:
            value = json.loads(b"".join(chunks), parse_constant=_reject_json_constant)
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
            raise ServiceError("invalid-json") from None
        if not isinstance(value, dict):
            raise ServiceError("invalid-json")
        return value

    def keys(value, allowed):
        if set(value) - set(allowed):
            raise ServiceError("invalid-input")

    def number(value):
        try:
            parsed = float(value)
        except ValueError:
            return math.nan
        return int(parsed) if parsed.is_integer() else parsed

    async def require_identity(request, expected):
        current = await principal(request)
        if any(current.get(key) != expected.get(key) for key in ("id", "namespace", "scope")):
            raise ServiceError("forbidden", 403)

    async def sse(request, response, session, principal_value, request_id):
        events = session.watch(request_id=request_id).__aiter__()
        response_started = False

        async def write(value):
            nonlocal response_started
            await require_identity(request, principal_value)
            await session.find_input(request_id)
            if not response_started:
                await response.prepare(request)
                response_started = True
            await response.write(value.encode())

        event_task = None
        heartbeat_task = None
        try:
            # Resolve the first event and all access checks before sending SSE headers.
            first = await anext(events)
            await write(f"event: {first['type']}\ndata: {json.dumps(first, separators=(',', ':'))}\n\n")
            event_task = asyncio.create_task(anext(events))
            heartbeat_task = asyncio.create_task(asyncio.sleep(15))
            while True:
                done, _ = await asyncio.wait((event_task, heartbeat_task), return_when=asyncio.FIRST_COMPLETED)
                if event_task in done:
                    try:
                        event = event_task.result()
                    except StopAsyncIteration:
                        break
                    await write(f"event: {event['type']}\ndata: {json.dumps(event, separators=(',', ':'))}\n\n")
                    event_task = asyncio.create_task(anext(events))
                    if heartbeat_task in done:
                        heartbeat_task = asyncio.create_task(asyncio.sleep(15))
                else:
                    await write(": keep-alive\n\n")
                    heartbeat_task = asyncio.create_task(asyncio.sleep(15))
            await response.write_eof()
        finally:
            for task in (event_task, heartbeat_task):
                if task and not task.done():
                    task.cancel()
            pending = [task for task in (event_task, heartbeat_task) if task]
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            await events.aclose()

    async def activity_sse(request, response, session, principal_value, conversation_id):
        events = session.watch(conversation_id=conversation_id).__aiter__()
        response_started = False

        async def write(value):
            nonlocal response_started
            await require_identity(request, principal_value)
            await session.activity(conversation_id=conversation_id)
            if not response_started:
                await response.prepare(request)
                response_started = True
            await response.write(value.encode())

        event_task = None
        heartbeat_task = None
        try:
            first = await anext(events)
            await write(f"event: {first['type']}\ndata: {json.dumps(first, separators=(',', ':'))}\n\n")
            event_task = asyncio.create_task(anext(events))
            heartbeat_task = asyncio.create_task(asyncio.sleep(15))
            while True:
                done, _ = await asyncio.wait((event_task, heartbeat_task), return_when=asyncio.FIRST_COMPLETED)
                if event_task in done:
                    try:
                        event = event_task.result()
                    except StopAsyncIteration:
                        break
                    await write(f"event: {event['type']}\ndata: {json.dumps(event, separators=(',', ':'))}\n\n")
                    event_task = asyncio.create_task(anext(events))
                    if heartbeat_task in done:
                        heartbeat_task = asyncio.create_task(asyncio.sleep(15))
                else:
                    await write(": keep-alive\n\n")
                    heartbeat_task = asyncio.create_task(asyncio.sleep(15))
            await response.write_eof()
        finally:
            for task in (event_task, heartbeat_task):
                if task and not task.done():
                    task.cancel()
            pending = [task for task in (event_task, heartbeat_task) if task]
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            await events.aclose()

    async def handle(request):
        stream_response = None
        try:
            principal_value = await principal(request)
            parts = path_parts(request)
            if (len(parts) < 3 or len(parts) > 7 or parts[0] != "channels" or parts[2] != "sessions"):
                raise ServiceError("not-found", 404)
            channel = parts[1]
            session_id = parts[3] if len(parts) > 3 else None
            resource = parts[4] if len(parts) > 4 else None
            request_id = parts[5] if len(parts) > 5 else None
            events = parts[6] if len(parts) > 6 else None
            method = request.method

            allowed = (["GET"] if not session_id else ["GET", "PUT", "DELETE"] if not resource else
                       ["GET", "PUT"] if resource == "configuration" and not request_id else
                       ["POST"] if resource == "rebind" and not request_id else
                       ["GET"] if resource == "context" and not request_id else
                       ["GET"] if resource == "activity" and not request_id else
                       ["GET"] if resource == "events" and not request_id else
                       ["GET"] if resource == "responses" and request_id and not events else
                       ["GET", "POST"] if resource == "inputs" and not request_id else
                       ["GET"] if resource == "inputs" and request_id and (not events or events == "events") else
                       ["GET"] if resource in ("messages", "safe-points", "usage") and not request_id else
                       ["POST"] if resource == "rewinds" and not request_id else
                       ["POST"] if resource == "cancellations" and not request_id else [])
            if not allowed:
                raise ServiceError("not-found", 404)
            if method not in allowed:
                return web.json_response({"error": {"code": "method-not-allowed", "message": "method-not-allowed"}},
                                         status=405, headers={"Allow": ", ".join(allowed), "Cache-Control": "no-store"})

            if not session_id:
                options = {}
                if "limit" in request.query:
                    options["limit"] = number(request.query["limit"])
                if "cursor" in request.query:
                    options["cursor"] = request.query["cursor"]
                return web.json_response(await core.list_sessions(channel=channel, principal=principal_value, **options), headers={"Cache-Control": "no-store"})

            if method == "DELETE" and not resource:
                if request.query:
                    raise ServiceError("invalid-input")
                await core.delete_session(channel=channel, session_id=session_id, principal=principal_value)
                return web.Response(status=204, headers={"Cache-Control": "no-store"})

            if resource == "configuration":
                if request.query:
                    raise ServiceError("invalid-configuration")
                session = await core.open_session(channel=channel, session_id=session_id, principal=principal_value,
                                                  **({"access": "configure"} if method == "PUT" else {}))
                if method == "GET":
                    return web.json_response(await session.configuration(), headers={"Cache-Control": "no-store"})
                value = await body(request)
                if set(value) - {"values", "branchId"}:
                    raise ServiceError("invalid-configuration")
                if "values" not in value:
                    raise ServiceError("invalid-configuration")
                return web.json_response(await session.configure(values=value["values"], branch_id=value.get("branchId")),
                                         headers={"Cache-Control": "no-store"})

            if resource == "rebind":
                if request.query:
                    raise ServiceError("invalid-rebind")
                session = await core.open_session(channel=channel, session_id=session_id, principal=principal_value,
                                                  access="configure")
                value = await body(request)
                if set(value) != {"expectedHead", "implementationHash"}:
                    raise ServiceError("invalid-rebind")
                return web.json_response(await session.rebind(expected_head=value["expectedHead"],
                                                              implementation_hash=value["implementationHash"]),
                                         headers={"Cache-Control": "no-store"})

            if method == "PUT":
                value = await body(request)
                keys(value, ("metadata",))
                session = await core.create_session(channel=channel, session_id=session_id,
                                                    principal=principal_value, **value)
                headers = {"Cache-Control": "no-store"}
                if session.created:
                    headers["Location"] = request.path
                return web.json_response(await session.view(), status=201 if session.created else 200, headers=headers)

            if resource == "usage":
                if set(request.query) - {"requestId", "investigationRef"} or len(set(request.query)) != len(request.query):
                    raise ServiceError("invalid-usage-scope")
                session = await core.open_session(channel=channel, session_id=session_id, principal=principal_value)
                await require_identity(request, principal_value)
                result = await session.usage(request_id=request.query.get("requestId"), investigation_ref=request.query.get("investigationRef"))
                return web.json_response(result, headers={"Cache-Control": "no-store"})

            if resource in ("activity", "events"):
                if set(request.query) - {"conversationId"} or len(set(request.query)) != len(request.query):
                    raise ServiceError("invalid-activity-scope")
                conversation_id = request.query.get("conversationId")
                session = await core.open_session(channel=channel, session_id=session_id, principal=principal_value)
                if resource == "activity":
                    return web.json_response(await session.activity(conversation_id=conversation_id),
                                             headers={"Cache-Control": "no-store"})
                stream_response = web.StreamResponse(headers={"Content-Type": "text/event-stream; charset=utf-8",
                                                               "Cache-Control": "no-store", "X-Accel-Buffering": "no"})
                await activity_sse(request, stream_response, session, principal_value, conversation_id)
                return stream_response

            session = await core.open_session(channel=channel, session_id=session_id, principal=principal_value,
                                              **({"access": "cancel"} if resource == "cancellations" else {}))
            if not resource:
                return web.json_response(await session.view(), headers={"Cache-Control": "no-store"})
            if resource == "cancellations":
                value = await body(request)
                keys(value, ("turnId", "branchId"))
                turn_id = value.get("turnId")
                if "turnId" in value and not isinstance(turn_id, str):
                    raise ServiceError("invalid-turn-id")
                return web.json_response(await session.cancel(turn_id=turn_id, branch_id=value.get("branchId")), headers={"Cache-Control": "no-store"})

            if resource == "rewinds":
                value = await body(request)
                keys(value, ("operationId", "pointId", "expectedHead"))
                result = await session.rewind(operation_id=value.get("operationId"), point_id=value.get("pointId"), expected_head=value.get("expectedHead"))
                created = result.pop("created")
                return web.json_response(result, status=201 if created else 200, headers={"Cache-Control": "no-store"})

            if resource == "responses":
                if request.query:
                    raise ServiceError("invalid-response")
                result = await session.response(request_id)
                await require_identity(request, principal_value)
                return web.json_response(result, headers={"Cache-Control": "no-store"})

            if resource == "context":
                refs = request.query.getall("requestRef", [])
                if set(request.query) != {"requestRef"} or len(refs) != 1 or not refs[0]:
                    raise ServiceError("invalid-context-scope")
                result = await session.context(refs[0])
                await require_identity(request, principal_value)
                return web.json_response(result, headers={"Cache-Control": "no-store"})


            options = {}
            if resource in ("messages", "safe-points") and "branchId" in request.query:
                options["branch_id"] = request.query["branchId"]
            if "limit" in request.query:
                options["limit"] = number(request.query["limit"])
            if "cursor" in request.query:
                options["cursor"] = request.query["cursor"]
            if resource == "safe-points":
                return web.json_response(await session.safe_points(**options), headers={"Cache-Control": "no-store"})
            if resource == "messages":
                if "head" in request.query:
                    options["head"] = request.query["head"]
                if "untilCommit" in request.query:
                    options["until_commit"] = number(request.query["untilCommit"])
                return web.json_response(await session.messages(**options), headers={"Cache-Control": "no-store"})

            if method == "POST":
                value = await body(request)
                keys(value, ("requestId", "content", "mode", "branchId", "continuation"))
                if not isinstance(value.get("requestId"), str):
                    raise ServiceError("invalid-input")
                if value.get("continuation") is True and "mode" in value:
                    raise ServiceError("invalid-input")
                if "mode" in value and not isinstance(value["mode"], str):
                    raise ServiceError("invalid-input-mode")
                receipt = await session.submit(request_id=value["requestId"], **({"content": value["content"]} if "content" in value else {}), branch_id=value.get("branchId"), continuation=value.get("continuation", False), mode=value.get("mode"))
                # Acceptance is durable even if the client disconnects; recheck before returning its data.
                await require_identity(request, principal_value)
                await session.find_input(receipt.request_id)
                headers = {"Cache-Control": "no-store"}
                if receipt.created:
                    headers["Location"] = f"{request.path}/{receipt.request_id}"
                return web.json_response(receipt.input, status=202 if receipt.created else 200, headers=headers)

            if not request_id:
                return web.json_response(await session.list_inputs(**options), headers={"Cache-Control": "no-store"})
            if not events:
                value = await session.find_input(request_id)
                if value is None:
                    raise ServiceError("input-not-found", 404)
                return web.json_response(value, headers={"Cache-Control": "no-store"})

            stream_response = web.StreamResponse(headers={"Content-Type": "text/event-stream; charset=utf-8",
                                                           "Cache-Control": "no-store", "X-Accel-Buffering": "no"})
            await sse(request, stream_response, session, principal_value, request_id)
            return stream_response
        except asyncio.CancelledError:
            raise
        except ServiceError as error:
            if stream_response and stream_response.prepared:
                stream_response.force_close()
                return stream_response
            value = {"code": error.code, "message": error.code}
            if error.details is not None:
                value["details"] = error.details
            return web.json_response({"error": value}, status=error.status,
                                     headers={"Cache-Control": "no-store"})
        except (ConnectionResetError, asyncio.IncompleteReadError):
            raise
        except Exception:
            return web.json_response({"error": {"code": "internal-error", "message": "internal-error"}}, status=500,
                                     headers={"Cache-Control": "no-store"})

    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", handle)
    return app
