"""Tool resolution, authorization, execution and artifact storage."""
import asyncio
import hashlib
import json

from ...config import clone, uuid_like
from ...errors import ServiceError
from ...tools import bounded_text
from .._state import change, invoke, now, uid
from . import _delegation as delegates


def _end_spec(role):
    return dict(name="end", description="Submit the structured candidate and complete this investigation. Call end alone.",
                parameters=role["end"], replay="safe", sources=[])


def tool_spec(stored, name, configuration_key=None, item=None):
    config = stored.binding_for_input(item)["config"] if item else stored.config
    if name in delegates.SYSTEM_TOOLS:
        return delegates.specs(config["delegation"]["targets"])[name] if config.get("delegation") else None
    if name == "end":
        definition = config["configurations"].get(configuration_key)
        return _end_spec(definition) if definition and "end" in definition else None
    return next((t for t in config["tools"] if t["name"] == name), None)


async def effective_tools(stored, configuration_value, init=None, generation=0, item=None, configuration_key=None, config=None):
    init = init or stored.init
    result = []
    if config is None:
        config = stored.execution_config(item) if item else init["config"]
    if configuration_key:
        configuration_value = config["configurations"][configuration_key]
    names = configuration_value.get("tools", [tool["name"] for tool in config["tools"]])
    if item and configuration_key:
        selection = item.get("configurationValues", {}).get("conversations", {}).get(configuration_key, {})
        if "tools" in selection:
            names = [name for name in names if name in selection["tools"]]
    for name in names:
        spec = next(t for t in config["tools"] if t["name"] == name)
        allowed = await stored.server._allowed(dict(principal=init["owner"], owner=init["owner"], action="tool", channel=init["channel"], sources=[k["source"] for k in config["knowledge"]] + spec["sources"], tool={"name": name}))
        if allowed not in (True, False):
            raise ServiceError("authorization-unavailable", 503)
        if allowed:
            result.append(name)
    if "end" in configuration_value:
        access = dict(principal=init["owner"], owner=init["owner"], action="tool", channel=init["channel"], sources=[k["source"] for k in config["knowledge"]], tool={"name": "end"})
        allowed = await stored.server._allowed(access)
        if allowed is not True:
            raise ServiceError("tool-permission-denied" if allowed is False else "authorization-unavailable")
        result.append("end")
    result.extend(delegates.available(config, generation))
    return result


def turn_tools(stored, conversation, item):
    names = conversation["tools"]
    selection = item.get("configurationValues", {}).get("conversations", {}).get(conversation["configurationKey"], {}).get("tools")
    execution = stored.execution_config(item)
    available_system = delegates.available(execution, conversation.get("generation", 0))
    return [name for name in names
            if name in available_system or name == "end"
            or name not in delegates.SYSTEM_TOOLS and (selection is None or name in selection)]


async def tool_allowed(stored, call, request_id, epoch):
    if not await stored.execution_allowed(epoch, request_id):
        return False
    spec = stored.tool_spec(call["name"], stored.records["conversation:" + call["conversationKey"]]["configurationKey"], stored.input(request_id))
    access, _ = stored.access(stored.init["owner"], "tool", stored.input(request_id))
    access.update(sources=sorted(set(access["sources"]+spec["sources"])), tool={"name": call["name"], **({"arguments": await stored.prepared_arguments(call)} if "prepared" in call or "preparedArtifact" in call else {})})
    result = await stored.server._allowed(access)
    if not stored.live(epoch, request_id):
        return False
    if result not in (True, False):
        await stored.block("authorization-unavailable", epoch, request_id)
    return result is True


async def tool_message(stored, ref, message, outcome, request_id, epoch, reason=None, status=None, details=None):
    call = stored.records["call:" + ref]
    if call.get("outcome"):
        return
    c = stored.records["conversation:" + call["conversationKey"]]
    saved_call = {**call, "message": message, "outcome": outcome, "reason": reason,
                  "factStatus": status or ("succeeded" if outcome == "completed" else "failed"), "terminalAt": now()}
    if details is not None:
        saved_call["details"] = clone(details)
    await stored.active_commit(epoch, request_id, lambda: [change("call:" + ref, saved_call),
        *stored.conversation_changes(c, [{"role": "tool", "content": message, "callId": call["providerCallId"]}])])


async def execute_tool(stored, ref, request_id, epoch):
    call_key = "call:" + ref
    call = stored.records[call_key]
    if call.get("outcome"):
        return
    c = stored.records["conversation:" + call["conversationKey"]]
    spec = stored.tool_spec(call["name"], c["configurationKey"], stored.input(request_id))
    tool = stored.server._registered_tools.get(call["name"])
    async def fail(code, details=None):
        current = stored.records[call_key]
        status = "not-executed" if not current["attempts"] else "failed" if current.get("evidence") else "unknown"
        message = f"Tool error: {code}."
        if details is not None:
            message = json.dumps({"error": {"code": code, "message": code, "details": details}},
                                 ensure_ascii=False, separators=(",", ":"))
        await stored.tool_message(ref, message, "failed", request_id, epoch, code, status, details)
        if call["name"] == "end" and code == "tool-permission-denied":
            raise ServiceError(code, details=details)
    execution = stored.execution_config(stored.input(request_id))
    if call["name"] == "conversation_create" and execution.get("delegation") and c.get("generation", 0) >= execution["delegation"]["maxGeneration"]:
        await fail("delegation-generation-limit", dict(constraint="generation", conversationId=c["id"],
                                                          limit=execution["delegation"]["maxGeneration"],
                                                          actual=c.get("generation", 0)))
        return
    turn = c.get("turn", {})
    allowed_tools = stored.turn_tools(c, stored.input(request_id))
    if not spec or call["name"] not in allowed_tools or not tool and call["name"] not in ("read_artifact", "end", *delegates.SYSTEM_TOOLS):
        await fail("tool-not-allowed", dict(constraint="conversation-tools", tool=call["name"],
                                              conversationId=c["id"], callRef=ref))
        return
    if now() >= call["deadlineAt"]:
        await fail("tool-timeout-outcome-unknown" if call["attempts"] else "tool-timeout-not-executed")
        return
    if "prepared" not in call and "preparedArtifact" not in call:
        try:
            raw = json.loads(call["rawArguments"])
            if tool:
                prepared = tool.parse_arguments(raw)
            else:
                from jsonschema.validators import validator_for
                validator_for(spec["parameters"])(spec["parameters"]).validate(raw)
                prepared = clone(raw)
        except Exception:
            await fail("invalid-tool-arguments")
            return
        data = json.dumps(prepared, ensure_ascii=False, separators=(",", ":")).encode()
        if len(data) > stored.config["limits"]["maxArtifactBytes"]:
            await fail("tool-arguments-too-large")
            return
        if len(data) > min(8192, stored.config["limits"]["maxModelOutputBytes"]):
            artifact_ref = uid()
            try:
                await stored.io(asyncio.to_thread(stored.write_artifact, artifact_ref, data))
            except OSError:
                await fail("storage-failed")
                return
            prepared_field = {"preparedArtifact": dict(ref=artifact_ref, bytes=len(data), sha256=hashlib.sha256(data).hexdigest())}
        else:
            prepared_field = {"prepared": clone(prepared)}
        await stored.active_commit(epoch, request_id, lambda: [change(call_key, {**call, **prepared_field})])
        call = stored.records[call_key]
    if not await stored.tool_allowed(call, request_id, epoch):
        if stored.live(epoch, request_id):
            await fail("tool-permission-denied")
        return
    prepared = await stored.prepared_arguments(call)
    if call["name"] == "end":
        await delegates.wait(stored, c, delegates.children(stored, c), request_id, epoch, finish=True)
        if delegates.pending(stored, c):
            await fail("pending-parent-message")
            return
    if not call.get("evidence") and call["name"] in delegates.SYSTEM_TOOLS:
        try:
            value = await delegates.dispatch(stored, ref, prepared, request_id, epoch)
            if not stored.records[call_key].get("evidence"):
                await stored.active_commit(epoch, request_id, lambda: [change(call_key, {**stored.records[call_key], "attempts": 1, "evidence": {"data": value, "isError": False}})])
            call = stored.records[call_key]
        except asyncio.CancelledError:
            raise
        except Exception as error:
            if stored.live(epoch, request_id):
                if isinstance(error, ServiceError) and error.code == "authorization-unavailable":
                    await stored.block(error.code, epoch, request_id)
                else:
                    await fail(error.code if isinstance(error, ServiceError) else "tool-unavailable",
                               error.details if isinstance(error, ServiceError) else None)
            return
    if not call.get("evidence"):
        if call["attempts"] and spec["replay"] != "safe":
            await fail("external-outcome-unknown")
            return
        limits = stored.execution_config(stored.input(request_id))["limits"]
        if call["attempts"] >= limits["maxToolAttempts"] or call["attempts"] and c["turn"]["toolCalls"] >= limits["maxToolCalls"]:
            await fail("tool-attempt-limit")
            return
        context = dict(principal=clone(stored.init["owner"]), channel=stored.init["channel"], sessionId=stored.init["sessionId"],
                       conversationId=c["id"], turnId=c["turn"]["id"], generation=c.get("generation", 0),
                       parentConversationId=(c.get("parent") or {}).get("conversationId"),
                       configurationKey=c["configurationKey"], callRef=ref, deadlineAt=call["deadlineAt"], signal=delegates.signal(stored))
        async def execute():
            async with stored.server._tool_permits:
                binding = None
                try:
                    if not await stored.tool_allowed(call, request_id, epoch):
                        if stored.live(epoch, request_id):
                            await fail("tool-permission-denied")
                        return
                    if tool and tool.bind:
                        binding = await tool.bind(context)
                    if not await stored.tool_allowed(call, request_id, epoch):
                        if stored.live(epoch, request_id):
                            await fail("tool-permission-denied")
                        return
                    current = stored.records[call_key]
                    dispatched = {**current, "attempts": current["attempts"]+1}
                    if "startedAt" in current:
                        dispatched["startedAt"] = current["startedAt"]
                    elif current["attempts"] == 0:
                        dispatched["startedAt"] = now()
                    changes = [change(call_key, dispatched)]
                    if current["attempts"]:
                        conversation = stored.records["conversation:" + c["key"]]
                        changes.append(change("conversation:"+c["key"], {**conversation, "turn": {**conversation["turn"], "toolCalls": conversation["turn"]["toolCalls"]+1}}))
                    if not await stored.active_commit(epoch, request_id, lambda: changes):
                        return
                    if not await stored.tool_allowed(stored.records[call_key], request_id, epoch):
                        if stored.live(epoch, request_id):
                            await fail("tool-permission-denied")
                        return
                    if call["name"] == "end":
                        if delegates.pending(stored, c):
                            raise ServiceError("pending-parent-message")
                        result = {"data": clone(prepared)}
                    elif call["name"] == "read_artifact":
                        result = await stored.artifact_slice(c["key"], prepared, request_id, epoch)
                    else:
                        result = await invoke(binding.execute if binding else tool.execute, clone(prepared), *(() if binding else (context,)))
                    if not stored.live(epoch, request_id):
                        return
                    value = clone(result["data"])
                    if "isError" in result and type(result["isError"]) is not bool:
                        raise ServiceError("invalid-tool-result")
                    data = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
                    if len(data) > limits["maxArtifactBytes"]:
                        raise ServiceError("tool-evidence-too-large")
                    evidence = {"isError": bool(result.get("isError"))}
                    if call["name"] == "end" and "preparedArtifact" in call:
                        evidence["artifact"] = call["preparedArtifact"]
                    elif len(data) > min(limits["maxModelOutputBytes"], spec.get("maxModelOutputBytes", limits["maxModelOutputBytes"])):
                        artifact_ref = uid()
                        await stored.io(asyncio.to_thread(stored.write_artifact, artifact_ref, data))
                        evidence["artifact"] = dict(ref=artifact_ref, bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
                    else:
                        evidence["data"] = value
                    await stored.active_commit(epoch, request_id, lambda: [change(call_key, {**stored.records[call_key], "evidence": evidence})])
                finally:
                    if binding:
                        await binding.close()
        try:
            await stored.bounded(execute(), call["deadlineAt"]-now())
        except asyncio.CancelledError:
            raise
        except Exception as error:
            if stored.live(epoch, request_id):
                await fail(error.code if isinstance(error, ServiceError) else "external-outcome-unknown" if stored.records[call_key]["attempts"] else "tool-unavailable",
                           error.details if isinstance(error, ServiceError) else None)
            return
    if not stored.live(epoch, request_id):
        return
    call = stored.records[call_key]
    if call.get("outcome") or not call.get("evidence"):
        return
    if not await stored.tool_allowed(call, request_id, epoch):
        if stored.live(epoch, request_id):
            await fail("tool-permission-denied")
        return
    try:
        evidence = call["evidence"]
        result = json.loads(await stored.io(asyncio.to_thread(stored.read_artifact, evidence["artifact"]))) if "artifact" in evidence else evidence["data"]
        text = tool.to_model(clone(result)) if tool and tool.to_model else result if isinstance(result, str) else json.dumps(result, ensure_ascii=False)
        if not isinstance(text, str):
            raise ServiceError("invalid-tool-projection")
        message = bounded_text(("Tool returned an error: " if evidence["isError"] else "")+text,
                               min(stored.config["limits"]["maxModelOutputBytes"], spec.get("maxModelOutputBytes", stored.config["limits"]["maxModelOutputBytes"])), evidence.get("artifact", {}).get("ref"))
    except Exception:
        await fail("tool-result-unavailable")
        return
    if await stored.tool_allowed(call, request_id, epoch):
        await stored.tool_message(ref, message, "failed" if evidence["isError"] else "completed", request_id, epoch, "tool-returned-error" if evidence["isError"] else None)
    elif stored.live(epoch, request_id):
        await fail("tool-permission-denied")


async def prepared_arguments(stored, call):
    if "preparedArtifact" in call:
        return json.loads(await stored.io(asyncio.to_thread(stored.read_artifact, call["preparedArtifact"])))
    return call["prepared"]


def write_artifact(stored, artifact_ref, data):
    folder = stored.folder / "artifacts"
    folder.mkdir(exist_ok=True)
    temp = folder / (artifact_ref + ".tmp")
    temp.write_bytes(data)
    temp.rename(folder / (artifact_ref + ".json"))


def read_artifact(stored, artifact):
    uuid_like(artifact["ref"])
    try:
        data = (stored.folder / "artifacts" / (artifact["ref"]+".json")).read_bytes()
    except OSError:
        raise ServiceError("artifact-unavailable", 503) from None
    if len(data) != artifact["bytes"] or hashlib.sha256(data).hexdigest() != artifact["sha256"]:
        raise ServiceError("artifact-corrupt", 503)
    return data


async def artifact_slice(stored, conversation_key, args, request_id, epoch):
    ref, offset, count = args["artifactRef"], args["offset"], args["maxBytes"]
    limit = stored.config["limits"]["maxModelOutputBytes"]
    if type(offset) is not int or type(count) is not int or offset < 0 or not 0 < count <= limit:
        raise ServiceError("invalid-artifact-range")
    call = next((c for k, c in stored.records.items() if k.startswith("call:") and c["conversationKey"] == conversation_key and c.get("outcome") and c.get("evidence", {}).get("artifact", {}).get("ref") == ref), None)
    if not call or not await stored.execution_allowed(epoch, request_id):
        raise ServiceError("artifact-forbidden")
    data = await stored.io(asyncio.to_thread(stored.read_artifact, call["evidence"]["artifact"]))
    if not await stored.execution_allowed(epoch, request_id):
        raise ServiceError("artifact-forbidden")
    if offset > len(data) or offset < len(data) and data[offset] & 0xc0 == 0x80:
        raise ServiceError("invalid-artifact-range")
    end = min(len(data), offset+count)
    while end >= offset:
        try:
            text = data[offset:end].decode("utf-8")
        except UnicodeDecodeError:
            end -= 1
            continue
        result = dict(artifactRef=ref, text=text, nextOffset=end, done=end == len(data))
        if len(json.dumps(result, ensure_ascii=False).encode()) <= limit:
            if end == offset and end < len(data):
                break
            return {"data": result}
        end -= 1
    raise ServiceError("artifact-page-too-small")
