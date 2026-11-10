"""Model request lifecycle: preparation, attempts, streaming sampling and compaction."""
import asyncio

from ...config import clone, model_key
from ...errors import ModelError, ServiceError
from ...llm import estimate_input_tokens
from .._state import bounded, change, invoke, now, uid
from ..context import (history_changes, physical_prefix_count, read_payload, select_range,
                      summary_payload, valid_summary, validate_blocks)
from ..projection.usage import merge_usage, request_by_ref
from ..storage.response_storage import store_response_body
from ..storage.timeline import overlay
from . import _delegation as delegates
from ._tools import _end_spec


def prepare_request(stored, role, messages, owner, tools=(), configuration=None):
    configuration = configuration or stored.config
    ref = uid()
    catalog = next(m for m in role["provider"]["models"] if m["id"] == model_key(role["model"])[1])
    fixed = dict(model=catalog.get("wireModelId", catalog["id"]), maxOutputTokens=role["sampling"]["maxOutputTokens"])
    if tools:
        specs = [t for t in configuration["tools"] if t["name"] in tools]
        specs.extend(delegates.specs(configuration["delegation"]["targets"])[name] for name in tools if name in delegates.SYSTEM_TOOLS)
        if "end" in tools:
            specs.append(_end_spec(role))
        fixed["tools"] = [{k: t[k] for k in ("name", "description", "parameters")} for t in specs]
    if isinstance(messages, list):
        payload = {**fixed, "history": {"id": ref, "count": len(messages)}}
        appended = history_changes(ref, 0, messages)
    else:
        payload, appended = {**fixed, "history": messages}, []
    candidate = overlay(stored.records, appended)
    estimate = estimate_input_tokens(read_payload(candidate, payload))
    input_record = next((item for item in stored.inputs() if item.get("submissionId") == owner.get("submissionId")), None)
    limits = stored.execution_config(input_record)["limits"] if input_record else stored.config["limits"]
    if isinstance(messages, list) and estimate >= stored.server._budget(role, limits)[0]:
        raise ServiceError("context-budget")
    return dict(requestRef=ref, model=role["model"], payload=payload, estimatedInputTokens=estimate, owner=owner, purpose="answer"), appended


def attempts(stored, ref):
    return sorted([v for k, v in stored.records.items() if k.startswith("attempt:") and v["requestRef"] == ref], key=lambda a: a["number"])


def _request_origin(stored, request):
    owner = request.get("owner", {})
    conversation = stored.records.get("conversation:" + owner.get("conversationKey", "")) if owner.get("conversationKey") else None
    if conversation is None and request.get("summaryFor"):
        source = request_by_ref(stored.records, request["summaryFor"])
        return stored._request_origin(source) if source else (None, None)
    return (conversation.get("id") if conversation else None, owner.get("turnId"))


def _preview_delta(stored, request, request_id, number, event):
    kind = event.get("kind", "text")
    text = event.get("text")
    if kind not in ("text", "reasoning") or not isinstance(text, str):
        raise ModelError("invalid-stream")
    if not text:
        return
    ref = request["requestRef"]
    preview = stored.partials.get(ref)
    if preview is None or preview["attempt"] != number:
        conversation_id, turn_id = stored._request_origin(request)
        preview = dict(requestId=request_id, requestRef=ref, attempt=number,
                       conversationId=conversation_id, turnId=turn_id,
                       submissionId=request["owner"]["submissionId"], text="", blocks=[], sequence=0)
        stored.partials[ref] = preview
    visible_bytes = (len(preview["text"].encode("utf-8"))
                     + sum(len(block["text"].encode("utf-8")) for block in preview["blocks"]
                           if block["type"] == "reasoning")
                     + len(text.encode("utf-8")))
    if visible_bytes > 1024 * 1024:
        raise ModelError("output-too-large")
    block_index = len(preview["blocks"])-1 if preview["blocks"] and preview["blocks"][-1]["type"] == kind else len(preview["blocks"])
    if block_index == len(preview["blocks"]):
        preview["blocks"].append({"type": kind, "text": text})
    else:
        preview["blocks"][block_index]["text"] += text
    if kind == "text":
        preview["text"] += text
    preview["sequence"] += 1
    if request.get("messageId") and request["owner"].get("conversationKey") == "main":
        stored.partial = {key: clone(preview[key]) for key in
                        ("turnId", "requestRef", "attempt", "text", "blocks")}
        stored.partial["messageId"] = request["messageId"]
    delta = {key: preview[key] for key in ("requestRef", "attempt", "conversationId", "turnId")}
    delta.update(kind=kind, blockIndex=block_index, text=text, sequence=preview["sequence"])
    if request.get("messageId") and request["owner"].get("conversationKey") == "main":
        delta["messageId"] = request["messageId"]
    stored.notify(delta=delta)


def partial_views(stored, submission_id=None, conversation_id=None):
    result = []
    for preview in stored.partials.values():
        if submission_id is not None and preview.get("submissionId") != submission_id:
            continue
        if conversation_id is not None and preview.get("conversationId") != conversation_id:
            continue
        result.append({key: clone(preview[key]) for key in
                       ("requestRef", "attempt", "conversationId", "turnId", "blocks")})
    return result


async def sample(stored, key, role, request_id, epoch):
    limits = stored.execution_config(stored.input(request_id))["limits"]
    while await stored.execution_allowed(epoch, request_id, role["model"], stored.records[key]["owner"]["deadlineAt"]):
        if stored.server._providers.get(role["provider"]["id"]) != role["provider"]:
            await stored.block("implementation-unavailable", epoch, request_id)
            return
        request = stored.records[key]
        if request.get("replacedBy"):
            key = "request:" + request["replacedBy"]
            continue
        deadline = request["owner"]["deadlineAt"]
        if now() >= deadline:
            await stored.save_stop(request_id, "cancelled", "deadline", epoch)
            return
        if request.get("result"):
            return request["result"]
        attempts = stored.attempts(request["requestRef"])
        previous = attempts[-1] if attempts else {}
        if request["purpose"] == "answer" and request["owner"].get("conversationKey") and (
            "compaction:" + request["requestRef"] in stored.records or request["estimatedInputTokens"] >= stored.server._budget(role, limits)[0]
            or previous.get("code") == "context-overflow" and not request.get("compactionAttempted")):
            await stored.compact(key, role, request_id, epoch)
            if not stored.live(epoch, request_id) or not stored.records[key].get("replacedBy"):
                return
            continue
        if request["purpose"] == "summary" and (previous.get("outcome") == "error" and not previous.get("retryable") or len(attempts) >= 2):
            raise ServiceError("context-budget")
        if previous.get("outcome") == "error" and not previous.get("retryable"):
            raise ServiceError(previous.get("code", "model-error"))
        if len(attempts) >= request.get("attemptLimit", limits["maxAttempts"]):
            raise ServiceError(previous.get("code", "attempt-limit"))
        if previous.get("retryAt", 0) > now():
            await asyncio.sleep(min(previous["retryAt"]-now(), max(0, deadline-now()))/1000)
        async with stored.server._permits:
            if not await stored.execution_allowed(epoch, request_id, role["model"], deadline):
                return
            try:
                secret = await bounded(invoke(stored.server._resolve_credential, clone(stored.init["owner"]), role["provider"]["auth"]["credentialRef"]), stored.server._authorization_timeout_ms)
            except Exception:
                await stored.block("credential-unavailable", epoch, request_id)
                return
            if not stored.live(epoch, request_id):
                return
            if not secret:
                await stored.block("credential-unavailable", epoch, request_id)
                return
            if not await stored.execution_allowed(epoch, request_id, role["model"], deadline):
                return
            number = len(attempts) + 1
            attempt_key = f"attempt:{request['requestRef']}:{number}"
            attempt = dict(requestRef=request["requestRef"], number=number, recordedAt=now(), usage={}, finalFields=[])
            if not await stored.active_commit(epoch, request_id, lambda: [change(attempt_key, attempt)]):
                return
            stored.partials.pop(request["requestRef"], None)
            if request.get("messageId"):
                stored.partial = None
            if not await stored.execution_allowed(epoch, request_id, role["model"], deadline):
                return
            result = None
            async def stream():
                nonlocal result
                async for event in stored.server._protocol.stream(dict(provider=clone(role["provider"]), payload=read_payload(stored.records, request["payload"]), secret=secret)):
                    if not stored.live(epoch, request_id):
                        return
                    if result is not None:
                        raise ModelError("invalid-stream")
                    if event["type"] == "delta":
                        stored._preview_delta(request, request_id, number, event)
                        continue
                    if "usage" in event or "finalFields" in event:
                        if "usageFinal" in event:
                            raise ModelError("invalid-usage")
                        current = stored.records[attempt_key]
                        usage, final = merge_usage(current["usage"], current["finalFields"], event.get("usage", {}), event.get("finalFields", []))
                        await stored.active_commit(epoch, request_id, lambda: [change(attempt_key, {**current, "usage": usage, "finalFields": final})])
                    if event["type"] == "result":
                        result = clone({k: v for k, v in event.items() if k != "type"})
                if result is None:
                    raise ModelError("incomplete-stream", True)
            try:
                await stored.bounded(stream(), min(limits["requestTimeoutMs"], deadline-now()))
                if not stored.live(epoch, request_id):
                    return
                if "blocks" not in result:
                    preview = stored.partials.get(request["requestRef"])
                    if preview and preview["text"] == result.get("text", ""):
                        result["blocks"] = clone(preview["blocks"])
                    elif preview and not preview["text"] and any(block["type"] == "reasoning" for block in preview["blocks"]):
                        result["blocks"] = clone(preview["blocks"])
                        if result.get("text"):
                            result["blocks"].append({"type": "text", "text": result["text"]})
                    else:
                        result["blocks"] = [{"type": "text", "text": result.get("text", "")}] if result.get("text") else []
                if "text" not in result:
                    result["text"] = "".join(block["text"] for block in result["blocks"] if block["type"] == "text")
                try:
                    validate_blocks(result["blocks"], result["text"])
                except ServiceError:
                    raise ModelError("invalid-stream") from None
                if sum(len(block["text"].encode("utf-8")) for block in result["blocks"]) > 1024 * 1024:
                    raise ModelError("output-too-large")
            except asyncio.CancelledError:
                raise
            except Exception as error:
                stored.partials.pop(request["requestRef"], None)
                if request.get("messageId"):
                    stored.partial = None
                if not stored.live(epoch, request_id):
                    return
                result = None
                error = error if isinstance(error, ModelError) else ModelError("transport", True)
                await stored.active_commit(epoch, request_id, lambda: [change(attempt_key, {**stored.records[attempt_key], "outcome": "error", "code": error.code, "retryable": error.retryable, "retryAt": now()+min(30000, max(100, error.retry_after_ms))})])
            finally:
                stored.partials.pop(request["requestRef"], None)
                if stored.partial and stored.partial.get("requestRef") == request["requestRef"]:
                    stored.partial = None
            if result is not None and stored.live(epoch, request_id):
                try:
                    result_body = await store_response_body(stored, result)
                except ServiceError as error:
                    if error.code != "storage-failed":
                        raise
                    await stored.active_commit(epoch, request_id, lambda: [change(
                        attempt_key, {**stored.records[attempt_key], "outcome": "error",
                                      "code": "storage-failed", "retryable": False, "retryAt": now()})])
                    await stored.save_stop(request_id, "failed", "storage-failed", epoch)
                    return
                saved_request = {**request, "result": result}
                if result_body:
                    saved_request["resultBody"] = result_body
                await stored.active_commit(epoch, request_id, lambda: [change(attempt_key, {**stored.records[attempt_key], "outcome": "result"}), change(key, saved_request)])


async def compact(stored, key, role, request_id, epoch):
    source = stored.records[key]
    limits = stored.execution_config(stored.input(request_id))["limits"]
    remaining = source.get("attemptLimit", limits["maxAttempts"]) - len(stored.attempts(source["requestRef"]))
    if remaining <= 0:
        raise ServiceError("context-budget")
    span_key = "compaction:" + source["requestRef"]
    span = stored.records.get(span_key)
    if span is None:
        if source.get("compactionAttempted"):
            raise ServiceError("context-budget")
        execution = stored.execution_config(stored.input(request_id))
        fixed_end = (physical_prefix_count(stored.records, source["payload"]["history"])
                     if stored.init["kind"] == "interactive" and source["owner"].get("conversationKey") == "main"
                     else 1+len(execution["knowledge"]))
        selected = select_range(stored.records, source["payload"], fixed_end, source["owner"]["turnId"], stored.server._budget(role, limits)[1], estimate_input_tokens)
        if selected is None:
            raise ServiceError("context-budget")
        payload = summary_payload(stored.records, source["payload"], selected)
        ref = uid()
        # renamed from the original local `stored` (the receiver parameter now owns that name)
        stored_payload = {k: v for k, v in payload.items() if k != "messages"}
        stored_payload["history"] = {"id": ref, "count": len(payload["messages"])}
        estimate = estimate_input_tokens(payload)
        catalog = next(m for m in role["provider"]["models"] if m["id"] == model_key(role["model"])[1])
        if estimate >= catalog["contextTokens"] - payload["maxOutputTokens"] - role.get("context", {}).get("headroomTokens", limits["headroomTokens"]):
            raise ServiceError("context-budget")
        summary = dict(requestRef=ref, model=source["model"], payload=stored_payload, estimatedInputTokens=estimate,
                       owner={k: v for k, v in source["owner"].items() if k != "conversationKey"}, purpose="summary", summaryFor=source["requestRef"], attemptLimit=2)
        span = dict(source=source["requestRef"], summary=ref, historyId=source["payload"]["history"]["id"], historyRef=source["payload"]["history"].get("ref"), **selected)
        if source["payload"]["history"].get("compaction"):
            span["previous"] = source["payload"]["history"]["compaction"]
        if not await stored.active_commit(epoch, request_id, lambda: [change(key, {**source, "compactionAttempted": True}), change(span_key, span), change("request:"+ref, summary), *history_changes(ref, 0, payload["messages"])]):
            return
    result = await stored.sample("request:" + span["summary"], role, request_id, epoch)
    if not result or not await stored.execution_allowed(epoch, request_id, role["model"]):
        return
    source = stored.records[key]
    c = stored.records["conversation:" + source["owner"]["conversationKey"]]
    if c["turn"].get("request") != key or c["turn"]["id"] != source["owner"]["turnId"] or c.get("compaction") != span.get("previous"):
        return
    if not valid_summary(result, read_payload(stored.records, stored.records["request:" + span["summary"]]["payload"])):
        raise ServiceError("context-budget")
    ref = uid()
    adopted = {**span, "replacement": ref}
    payload = {**source["payload"], "history": {**source["payload"]["history"], "compaction": source["requestRef"]}}
    estimate = estimate_input_tokens(read_payload(overlay(stored.records, [change(span_key, adopted)]), {**payload, "history": {**payload["history"], "head": None}}))
    if estimate >= stored.server._budget(role, limits)[0] or estimate >= source["estimatedInputTokens"]:
        raise ServiceError("context-budget")
    replacement = {**source, "requestRef": ref, "payload": payload, "estimatedInputTokens": estimate,
                   "replaces": source["requestRef"], "attemptLimit": remaining}
    await stored.active_commit(epoch, request_id, lambda: [change(span_key, adopted), change(key, {**source, "replacedBy": ref}),
        change("request:"+ref, replacement), change("conversation:"+c["key"], {**c, "compaction": source["requestRef"], "turn": {**c["turn"], "request": "request:"+ref}})])
