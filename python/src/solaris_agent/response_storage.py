"""Journal encoding for response bodies shared by requests and history."""
import hashlib
import json
import asyncio
from pathlib import Path
from uuid import uuid4

from .config import session_id
from .errors import ServiceError
from .history import validate_blocks


def _response(records, reference):
    request = records.get("request:" + reference) if isinstance(reference, str) else None
    if not request or not isinstance(request.get("result"), dict):
        raise ServiceError("corrupt-session", 503)
    return request


def _same_response(records, reference, *, conversation_key=None, turn_id=None, submission_id=None):
    request = _response(records, reference)
    owner = request.get("owner", {})
    if (conversation_key is not None and owner.get("conversationKey") != conversation_key
            or turn_id is not None and owner.get("turnId") != turn_id
            or submission_id is not None and owner.get("submissionId") != submission_id):
        raise ServiceError("corrupt-session", 503)
    return request["result"]


def response_content(result):
    content = {"blocks": result["blocks"]}
    if "toolCalls" in result:
        content["toolCalls"] = result["toolCalls"]
    return content


def response_content_bytes(result):
    return json.dumps(response_content(result), ensure_ascii=False, allow_nan=False,
                      separators=(",", ":")).encode("utf-8")


async def store_response_body(stored, result):
    if not result["blocks"] and "toolCalls" not in result:
        return None
    data = response_content_bytes(result)
    reference = str(uuid4())
    try:
        await stored.io(asyncio.to_thread(stored.write_artifact, reference, data))
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    return dict(ref=reference, bytes=len(data), sha256=hashlib.sha256(data).hexdigest())


def encode_changes(changes, records):
    encoded = []
    for item in changes:
        key, value = item["id"], item["value"]
        if isinstance(value, dict):
            value = dict(value)
        if key.startswith("request:") and isinstance(value.get("result"), dict):
            result = dict(value["result"])
            if value.get("resultBody"):
                validate_blocks(result["blocks"], result["text"])
                result.pop("text")
                result.pop("blocks")
                result.pop("toolCalls", None)
                value["result"] = result
        elif key.startswith("message:") and value.get("responseRef"):
            request = _response(records, value["responseRef"])
            owner = request.get("owner", {})
            conversation = records.get("conversation:" + owner.get("conversationKey", ""))
            if not conversation:
                raise ServiceError("corrupt-session", 503)
            result = _same_response(records, value["responseRef"], conversation_key=conversation["key"],
                                    turn_id=value.get("turnId"), submission_id=owner.get("submissionId"))
            if value.get("content") != result["text"] or value.get("blocks") != result["blocks"]:
                raise ServiceError("corrupt-session", 503)
            if ("toolCalls" in value) != ("toolCalls" in result) or (
                    "toolCalls" in value and value["toolCalls"] != result["toolCalls"]):
                raise ServiceError("corrupt-session", 503)
            value.pop("content")
            value.pop("blocks")
            value.pop("toolCalls", None)
        elif key.startswith("call:"):
            if "rawArguments" not in value or not isinstance(value.get("responseRef"), str):
                raise ServiceError("corrupt-session", 503)
            reference = value["responseRef"]
            request = _response(records, reference)
            owner = request.get("owner", {})
            if (owner.get("conversationKey") != value.get("conversationKey")
                    or owner.get("turnId") != value.get("turnId")
                    or owner.get("submissionId") != value.get("submissionId")):
                raise ServiceError("corrupt-session", 503)
            matches = [call for call in request["result"].get("toolCalls", [])
                       if call.get("id") == value.get("providerId")]
            if len(matches) != 1 or matches[0].get("name") != value.get("name") or matches[0].get("arguments") != value.get("rawArguments"):
                raise ServiceError("corrupt-session", 503)
            value.pop("rawArguments")
        elif key.startswith("conversation:"):
            terminal = value.get("turn", {}).get("terminal")
            if terminal and terminal.get("responseRef"):
                result = _same_response(records, terminal["responseRef"], conversation_key=value["key"],
                                        turn_id=value["turn"]["id"],
                                        submission_id=value.get("ownerSubmissionId"))
                if terminal.get("text") != result["text"]:
                    raise ServiceError("corrupt-session", 503)
                terminal = dict(terminal)
                terminal.pop("text")
                value["turn"] = {**value["turn"], "terminal": terminal}
        elif key.startswith("input:"):
            terminal = value.get("terminal")
            if terminal and terminal.get("responseRef"):
                result = _same_response(records, terminal["responseRef"], conversation_key="main",
                                        turn_id=value.get("turnId"), submission_id=value.get("submissionId"))
                if terminal.get("output") != result["text"]:
                    raise ServiceError("corrupt-session", 503)
                terminal = dict(terminal)
                terminal.pop("output")
                value["terminal"] = terminal
        encoded.append({"id": key, "value": value})
    return encoded


def is_encoded_change(key, value):
    if key.startswith("request:") and value.get("resultBody"):
        result = value.get("result", {})
        return "text" not in result and "blocks" not in result and "toolCalls" not in result
    if key.startswith("message:") and value.get("responseRef"):
        return "content" not in value and "blocks" not in value and "toolCalls" not in value
    if key.startswith("call:") and value.get("responseRef"):
        return "rawArguments" not in value
    if key.startswith("conversation:"):
        terminal = value.get("turn", {}).get("terminal")
        return bool(terminal and terminal.get("responseRef") and "text" not in terminal)
    if key.startswith("input:"):
        terminal = value.get("terminal")
        return bool(terminal and terminal.get("responseRef") and "output" not in terminal)
    return False


def decode_change(folder, key, value, records):
    if key.startswith("request:") and isinstance(value.get("result"), dict):
        result = value["result"]
        artifact = value.get("resultBody")
        if artifact:
            try:
                session_id(artifact["ref"])
                if (set(artifact) != {"ref", "bytes", "sha256"} or type(artifact["bytes"]) is not int
                        or artifact["bytes"] < 0 or not isinstance(artifact["sha256"], str)
                        or len(artifact["sha256"]) != 64):
                    raise ValueError
                if "text" in result or "blocks" in result or "toolCalls" in result:
                    raise ValueError
                data = (Path(folder) / "artifacts" / (artifact["ref"] + ".json")).read_bytes()
                if (len(data) != artifact["bytes"]
                        or hashlib.sha256(data).hexdigest() != artifact["sha256"]):
                    raise ValueError
                content = json.loads(data)
                if (not isinstance(content, dict) or set(content) - {"blocks", "toolCalls"}
                        or "blocks" not in content):
                    raise ValueError
                blocks = content["blocks"]
                text = "".join(block["text"] for block in blocks if block["type"] == "text")
                validate_blocks(blocks, text)
            except Exception:
                raise ServiceError("corrupt-session", 503) from None
            result = {**result, "text": text, "blocks": blocks,
                      **({"toolCalls": content["toolCalls"]} if "toolCalls" in content else {})}
            value["result"] = result
    elif key.startswith("message:") and value.get("responseRef"):
        if "content" in value or "blocks" in value or "toolCalls" in value:
            raise ServiceError("corrupt-session", 503)
        request = _response(records, value["responseRef"])
        owner = request.get("owner", {})
        conversation = records.get("conversation:" + owner.get("conversationKey", ""))
        message_conversation_id = key[len("message:"):].split(":", 1)[0]
        if not conversation or conversation.get("id") != message_conversation_id:
            raise ServiceError("corrupt-session", 503)
        result = _same_response(records, value["responseRef"], conversation_key=conversation["key"],
                                turn_id=value.get("turnId"), submission_id=owner.get("submissionId"))
        value = {**value, "content": result["text"], "blocks": result["blocks"],
                 **({"toolCalls": result["toolCalls"]} if "toolCalls" in result else {})}
    elif key.startswith("call:") and value.get("responseRef"):
        if "rawArguments" in value:
            raise ServiceError("corrupt-session", 503)
        request = _response(records, value["responseRef"])
        owner = request.get("owner", {})
        if (owner.get("conversationKey") != value.get("conversationKey")
                or owner.get("turnId") != value.get("turnId")
                or owner.get("submissionId") != value.get("submissionId")):
            raise ServiceError("corrupt-session", 503)
        matches = [call for call in request["result"].get("toolCalls", [])
                   if call.get("id") == value.get("providerId")]
        if len(matches) != 1 or matches[0].get("name") != value.get("name"):
            raise ServiceError("corrupt-session", 503)
        value = {**value, "rawArguments": matches[0]["arguments"]}
    elif key.startswith("conversation:"):
        terminal = value.get("turn", {}).get("terminal")
        if terminal and terminal.get("responseRef"):
            if "text" in terminal:
                raise ServiceError("corrupt-session", 503)
            result = _same_response(records, terminal["responseRef"], conversation_key=value["key"],
                                    turn_id=value["turn"]["id"], submission_id=value.get("ownerSubmissionId"))
            value = {**value, "turn": {**value["turn"], "terminal": {**terminal, "text": result["text"]}}}
    elif key.startswith("input:"):
        terminal = value.get("terminal")
        if terminal and terminal.get("responseRef"):
            if "output" in terminal:
                raise ServiceError("corrupt-session", 503)
            result = _same_response(records, terminal["responseRef"], conversation_key="main",
                                    turn_id=value.get("turnId"), submission_id=value.get("submissionId"))
            value = {**value, "terminal": {**terminal, "output": result["text"]}}
    return value
