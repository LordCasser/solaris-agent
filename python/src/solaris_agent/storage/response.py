"""Private response physical encoding; Journal owns publication."""

import hashlib
import json
import os
import re
import tempfile
from copy import deepcopy
from pathlib import Path

from ..errors import ServiceError
from ..records.conversation import message_key, parse_message_key, parse_turn_key
from ..records.summary import MutableOverlay

INLINE_BODY_BYTES = 8192
_MAX_SAFE_INTEGER = 9007199254740991
_DIGEST = re.compile(r"[0-9a-f]{64}")
_ORDINAL = re.compile(r"[1-9][0-9]*")


def _corrupt():
    return ServiceError("corrupt-session", 503)


_REASONING_OPTIONAL_KEYS = (
    "signature",
    "redactedData",
    "encryptedContent",
    "reasoningId",
    "reasoningFormat",
    "reasoningSummary",
)
_REASONING_ALLOWED_KEYS = frozenset({"type", "text", *_REASONING_OPTIONAL_KEYS})
_REASONING_FORMATS = frozenset({"content", "summary"})


def _blocks_text(blocks):
    if not isinstance(blocks, list):
        raise _corrupt()
    for block in blocks:
        if not isinstance(block, dict):
            raise _corrupt()
        btype = block.get("type")
        if btype == "text":
            if set(block) != {"type", "text"} or not isinstance(block.get("text"), str):
                raise _corrupt()
        elif btype == "reasoning":
            if (
                not set(block).issubset(_REASONING_ALLOWED_KEYS)
                or "text" not in block
                or not isinstance(block["text"], str)
                or any(
                    key in block and (not isinstance(block[key], str) or not block[key])
                    for key in _REASONING_OPTIONAL_KEYS
                )
                or (
                    "reasoningFormat" in block
                    and block["reasoningFormat"] not in _REASONING_FORMATS
                )
            ):
                raise _corrupt()
        else:
            raise _corrupt()
    return "".join(block["text"] for block in blocks
                   if block["type"] == "text")


def _result(value):
    if (not isinstance(value, dict)
            or set(value) != {"text", "blocks", "stop"}
            or value["stop"] not in ("stop", "tools", "length")
            or not isinstance(value["text"], str)
            or value["text"] != _blocks_text(value["blocks"])):
        raise _corrupt()
    return value


def _request_ref(identifier, value):
    ref = identifier[len("request:"):]
    if not ref or ("requestRef" in value and value["requestRef"] != ref):
        raise _corrupt()
    return ref


def _attempt_result(identifier, value, candidate):
    rest = identifier[len("attempt:"):]
    number = value.get("number")
    if type(number) is not int or not 1 <= number <= _MAX_SAFE_INTEGER:
        raise _corrupt()
    if ":" in rest:
        ref, ordinal = rest.rsplit(":", 1)
        if _ORDINAL.fullmatch(ordinal) is None or ordinal != str(number):
            raise _corrupt()
    else:
        ref = rest
    if (not ref or value.get("responseRef") != ref
            or ("requestRef" in value and value["requestRef"] != ref)
            or value.get("status") != "succeeded"):
        raise _corrupt()
    request = candidate.get("request:" + ref)
    if not isinstance(request, dict):
        raise _corrupt()
    _request_ref("request:" + ref, request)
    return _result(request.get("result"))


def _message_result(identifier, value, candidate):
    parsed = parse_message_key(identifier)
    if parsed is None:
        raise _corrupt()
    cid, parsed_idx = parsed
    index = value.get("index")
    ref = value.get("responseRef")
    if (
        type(index) is not int
        or not 0 <= index <= _MAX_SAFE_INTEGER
        or index != parsed_idx
        or value.get("role") != "assistant"
        or not isinstance(ref, str)
        or not ref
    ):
        raise _corrupt()
    request = candidate.get("request:" + ref)
    if not isinstance(request, dict):
        raise _corrupt()
    _request_ref("request:" + ref, request)
    owner = request.get("owner")
    if not isinstance(owner, dict) or owner.get("conversationId") != cid:
        raise _corrupt()
    return _result(request.get("result"))


def _turn_result(identifier, value, candidate):
    parsed = parse_turn_key(identifier)
    if parsed is None:
        raise _corrupt()
    cid, tid = parsed
    ref = value.get("responseRef")
    if (
        value.get("turnId") != tid
        or value.get("conversationId") != cid
        or value.get("status") != "completed"
        or not isinstance(ref, str)
        or not ref
    ):
        raise _corrupt()
    request = candidate.get("request:" + ref)
    if not isinstance(request, dict):
        raise _corrupt()
    _request_ref("request:" + ref, request)
    owner = request.get("owner")
    if (
        not isinstance(owner, dict)
        or owner.get("conversationId") != cid
        or owner.get("turnId") != tid
    ):
        raise _corrupt()
    result = _result(request.get("result"))
    if result["stop"] not in ("stop", "length"):
        raise _corrupt()
    return result


def _payload_references(request):
    messages = request.get("messages")
    if isinstance(messages, list):
        for message in messages:
            if isinstance(message, dict) and "responseRef" in message:
                yield message


def _without_message_body(message):
    return {key: value for key, value in message.items()
            if key not in ("content", "blocks")}


def _json_values_equal(left, right):
    """Compare JSON values while keeping booleans distinct from numbers."""
    if isinstance(left, bool) or isinstance(right, bool):
        return isinstance(left, bool) and isinstance(right, bool) and left == right
    if isinstance(left, (int, float)) or isinstance(right, (int, float)):
        return (isinstance(left, (int, float))
                and isinstance(right, (int, float)) and left == right)
    if isinstance(left, dict) or isinstance(right, dict):
        return (isinstance(left, dict) and isinstance(right, dict)
                and left.keys() == right.keys()
                and all(_json_values_equal(left[key], right[key])
                        for key in left))
    if isinstance(left, list) or isinstance(right, list):
        return (isinstance(left, list) and isinstance(right, list)
                and len(left) == len(right)
                and all(_json_values_equal(a, b)
                        for a, b in zip(left, right)))
    if left is None or right is None:
        return left is None and right is None
    return isinstance(left, str) and isinstance(right, str) and left == right


def _check_message_body(message, result):
    if ("content" not in message or message["content"] != result["text"]
            or "blocks" not in message
            or message["blocks"] != result["blocks"]):
        raise _corrupt()


def _payload_original(request, message, candidate):
    """Bind a frozen item to its actual message and original answer result."""
    owner = request.get("owner")
    if (
        not isinstance(owner, dict)
        or not isinstance(owner.get("conversationId"), str)
        or not owner["conversationId"]
    ):
        raise _corrupt()
    cid = owner["conversationId"]
    idx = message.get("index")
    if type(idx) is not int or idx < 0:
        raise _corrupt()
    identifier = message_key(cid, idx)
    result = _message_result(identifier, message, candidate)
    original = candidate.get(identifier)
    if (not isinstance(original, dict)
            or not _json_values_equal(
                _without_message_body(original),
                _without_message_body(message))):
        raise _corrupt()
    _check_message_body(original, result)
    return original, result


def _body_path(path, digest, artifacts_dir=None):
    base = (
        Path(artifacts_dir)
        if artifacts_dir is not None
        else path.with_name(path.stem + ".artifacts")
    )
    return base / (digest + ".json")


_WINDOWS = os.name == "nt"


def _sync_directory(path):
    """POSIX directory entry durability; Windows has no directory fsync."""
    if _WINDOWS:
        return
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _write_body(path, body, artifacts_dir=None):
    """Persist bytes and directory entries before Journal may append a ref."""
    digest = hashlib.sha256(body).hexdigest()
    target = _body_path(path, digest, artifacts_dir)
    temporary = None
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        _sync_directory(target.parent.parent)
        if target.exists():
            with target.open("rb") as handle:
                existing = handle.read()
                if (len(existing) != len(body)
                        or hashlib.sha256(existing).hexdigest() != digest):
                    raise OSError("response body does not match its address")
                if not _WINDOWS:
                    os.fsync(handle.fileno())
        else:
            with tempfile.NamedTemporaryFile(
                    dir=target.parent, prefix=".response-", delete=False
            ) as handle:
                temporary = Path(handle.name)
                handle.write(body)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, target)
            temporary = None
        _sync_directory(target.parent)
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    finally:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                raise ServiceError("storage-failed", 503) from None
    return {"artifactRef": digest, "bytes": len(body)}


def _read_body(path, descriptor, artifacts_dir=None):
    if (not isinstance(descriptor, dict)
            or set(descriptor) != {"artifactRef", "bytes"}
            or not isinstance(descriptor["artifactRef"], str)
            or _DIGEST.fullmatch(descriptor["artifactRef"]) is None
            or type(descriptor["bytes"]) is not int
            or not 0 <= descriptor["bytes"] <= _MAX_SAFE_INTEGER):
        raise _corrupt()
    try:
        body = _body_path(path, descriptor["artifactRef"], artifacts_dir).read_bytes()
        if (len(body) != descriptor["bytes"]
                or hashlib.sha256(body).hexdigest() != descriptor["artifactRef"]):
            raise _corrupt()
        decoded = json.loads(body.decode("utf-8"))
    except (OSError, UnicodeDecodeError, ValueError):
        raise _corrupt() from None
    if not isinstance(decoded, dict) or set(decoded) != {"blocks"}:
        raise _corrupt()
    return decoded["blocks"]


def decode_request_result_shallow(identifier, raw_request, path, *, artifacts_dir=None):
    """Shallowly hydrate ONLY ``request.result`` (+ optional ``resultBody`` artifact) without touching ``request.messages``."""
    if not isinstance(raw_request, dict):
        raise _corrupt()
    _request_ref(identifier, raw_request)
    if raw_request.get("result") is None and "resultBody" not in raw_request:
        raise _corrupt()
    result = raw_request.get("result")
    expected = {"stop"} if "resultBody" in raw_request else {"stop", "blocks"}
    if not isinstance(result, dict) or set(result) != expected:
        raise _corrupt()
    blocks = (
        _read_body(path, raw_request["resultBody"], artifacts_dir)
        if "resultBody" in raw_request
        else result["blocks"]
    )
    hydrated_result = _result({
        "text": _blocks_text(blocks),
        "blocks": blocks,
        "stop": result["stop"],
    })
    return {
        "owner": raw_request.get("owner"),
        "result": hydrated_result,
    }


def hydrate_message_shallow(identifier, raw_value, request_info):
    """Hydrate one ``conv:<cid>:msg:<index>`` carrying ``responseRef`` using shallow ``request_info``."""
    if not isinstance(raw_value, dict):
        raise _corrupt()
    parsed = parse_message_key(identifier)
    if parsed is None:
        raise _corrupt()
    cid, parsed_idx = parsed
    index = raw_value.get("index")
    ref = raw_value.get("responseRef")
    if (
        type(index) is not int
        or not 0 <= index <= _MAX_SAFE_INTEGER
        or index != parsed_idx
        or raw_value.get("role") != "assistant"
        or not isinstance(ref, str)
        or not ref
    ):
        raise _corrupt()
    if "content" in raw_value or "blocks" in raw_value:
        raise _corrupt()
    owner = request_info.get("owner")
    if not isinstance(owner, dict) or owner.get("conversationId") != cid:
        raise _corrupt()
    result = request_info["result"]
    return {
        **raw_value,
        "content": result["text"],
        "blocks": [dict(block) for block in result["blocks"]],
    }


def hydrate_attempt_shallow(identifier, raw_value, request_info):
    """Hydrate one ``attempt:<ref>`` carrying ``responseRef`` using shallow ``request_info``."""
    if not isinstance(raw_value, dict):
        raise _corrupt()
    rest = identifier[len("attempt:"):]
    number = raw_value.get("number")
    if type(number) is not int or not 1 <= number <= _MAX_SAFE_INTEGER:
        raise _corrupt()
    if ":" in rest:
        ref, ordinal = rest.rsplit(":", 1)
        if _ORDINAL.fullmatch(ordinal) is None or ordinal != str(number):
            raise _corrupt()
    else:
        ref = rest
    if (
        not ref
        or raw_value.get("responseRef") != ref
        or ("requestRef" in raw_value and raw_value["requestRef"] != ref)
        or raw_value.get("status") != "succeeded"
    ):
        raise _corrupt()
    result = request_info["result"]
    if "text" in raw_value or "blocks" in raw_value or raw_value.get("stop") != result["stop"]:
        raise _corrupt()
    return {
        **raw_value,
        "text": result["text"],
        "blocks": [dict(block) for block in result["blocks"]],
    }


def hydrate_turn_shallow(identifier, raw_value, request_info):
    """Hydrate one ``conv:<cid>:turn:<tid>`` carrying ``responseRef`` using shallow ``request_info``."""
    if not isinstance(raw_value, dict):
        raise _corrupt()
    parsed = parse_turn_key(identifier)
    if parsed is None:
        raise _corrupt()
    cid, tid = parsed
    ref = raw_value.get("responseRef")
    if (
        raw_value.get("turnId") != tid
        or raw_value.get("conversationId") != cid
        or raw_value.get("status") != "completed"
        or not isinstance(ref, str)
        or not ref
    ):
        raise _corrupt()
    owner = request_info.get("owner")
    if (
        not isinstance(owner, dict)
        or owner.get("conversationId") != cid
        or owner.get("turnId") != tid
    ):
        raise _corrupt()
    result = request_info["result"]
    if result["stop"] not in ("stop", "length") or "output" in raw_value:
        raise _corrupt()
    return {**raw_value, "output": result["text"]}


def encode(changes, records, path, *, artifacts_dir=None):
    """Return physical changes, leaving logical inputs and records untouched.

    Inputs are Journal's already JSON-isolated batch. Explicit references
    carry complete logical blocks; validate the whole batch before body I/O.
    """
    candidate = MutableOverlay(records)
    candidate.update_pairs((change["id"], change["value"]) for change in changes)
    for change in changes:
        identifier, value = change["id"], change["value"]
        if identifier.startswith("request:") and isinstance(value, dict):
            if "resultBody" in value:
                raise _corrupt()
            if value.get("result") is not None:
                _request_ref(identifier, value)
                _result(value["result"])
            for message in _payload_references(value):
                _, result = _payload_original(value, message, candidate)
                _check_message_body(message, result)
        if (identifier.startswith("attempt:") and isinstance(value, dict)
                and "responseRef" in value):
            result = _attempt_result(identifier, value, candidate)
            if any(field not in value or value[field] != result[field]
                   for field in ("text", "blocks", "stop")):
                raise _corrupt()
        if (parse_message_key(identifier) is not None and isinstance(value, dict)
                and "responseRef" in value):
            result = _message_result(identifier, value, candidate)
            _check_message_body(value, result)
        if (parse_turn_key(identifier) is not None and isinstance(value, dict)
                and "responseRef" in value):
            result = _turn_result(identifier, value, candidate)
            if (not isinstance(value.get("output"), str)
                    or value["output"] != result["text"]):
                raise _corrupt()
    physical = []
    for change in changes:
        identifier, value = change["id"], change["value"]
        if (identifier.startswith("request:") and isinstance(value, dict)
                and value.get("result") is not None):
            result = value["result"]
            body = json.dumps({"blocks": result["blocks"]}, ensure_ascii=False,
                              separators=(",", ":")).encode("utf-8")
            value = dict(value)
            value["result"] = {"stop": result["stop"]}
            if len(body) <= INLINE_BODY_BYTES:
                value["result"]["blocks"] = result["blocks"]
            else:
                value["resultBody"] = _write_body(path, body, artifacts_dir)
        if (identifier.startswith("request:") and isinstance(value, dict)
                and any(_payload_references(value))):
            value = {**value, "messages": [
                _without_message_body(message)
                if isinstance(message, dict) and "responseRef" in message
                else message for message in value["messages"]
            ]}
        if (identifier.startswith("attempt:") and isinstance(value, dict)
                and "responseRef" in value):
            value = {key: item for key, item in value.items()
                     if key not in ("text", "blocks")}
        elif (parse_message_key(identifier) is not None and isinstance(value, dict)
                and "responseRef" in value):
            value = _without_message_body(value)
        elif (parse_turn_key(identifier) is not None and isinstance(value, dict)
                and "responseRef" in value):
            value = {key: item for key, item in value.items()
                     if key != "output"}
        physical.append({**change, "value": value})
    return physical


def decode(changes, records, path, *, artifacts_dir=None):
    """Hydrate explicit references; preserve original batch order."""
    candidate = MutableOverlay(records)
    logical = [{**change} for change in changes]
    for change in logical:
        identifier, value = change["id"], change["value"]
        if identifier.startswith("request:") and isinstance(value, dict):
            if value.get("result") is not None or "resultBody" in value:
                _request_ref(identifier, value)
                result = value.get("result")
                expected = {"stop"} if "resultBody" in value else {"stop", "blocks"}
                if not isinstance(result, dict) or set(result) != expected:
                    raise _corrupt()
                blocks = (_read_body(path, value["resultBody"], artifacts_dir)
                          if "resultBody" in value else result["blocks"])
                value = {key: item for key, item in value.items()
                         if key != "resultBody"}
                value["result"] = _result({
                    "text": _blocks_text(blocks), "blocks": blocks,
                    "stop": result["stop"],
                })
                change["value"] = value
        candidate[identifier] = value
    for change in logical:
        identifier, value = change["id"], change["value"]
        if (identifier.startswith("attempt:") and isinstance(value, dict)
                and "responseRef" in value):
            result = _attempt_result(identifier, value, candidate)
            if ("text" in value or "blocks" in value
                    or value.get("stop") != result["stop"]):
                raise _corrupt()
            change["value"] = {
                **value, "text": result["text"],
                "blocks": [dict(block) for block in result["blocks"]],
            }
    for change in logical:
        identifier, value = change["id"], change["value"]
        if (parse_message_key(identifier) is not None and isinstance(value, dict)
                and "responseRef" in value):
            result = _message_result(identifier, value, candidate)
            if "content" in value or "blocks" in value:
                raise _corrupt()
            change["value"] = {
                **value, "content": result["text"],
                "blocks": [dict(block) for block in result["blocks"]],
            }
            candidate[identifier] = change["value"]
    for change in logical:
        identifier, value = change["id"], change["value"]
        if (identifier.startswith("request:") and isinstance(value, dict)
                and any(_payload_references(value))):
            messages = []
            for message in value["messages"]:
                if isinstance(message, dict) and "responseRef" in message:
                    if "content" in message or "blocks" in message:
                        raise _corrupt()
                    original, _ = _payload_original(value, message, candidate)
                    message = deepcopy(original)
                messages.append(message)
            change["value"] = {**value, "messages": messages}
    for change in logical:
        identifier, value = change["id"], change["value"]
        if (parse_turn_key(identifier) is not None and isinstance(value, dict)
                and "responseRef" in value):
            result = _turn_result(identifier, value, candidate)
            if "output" in value:
                raise _corrupt()
            change["value"] = {**value, "output": result["text"]}
    return logical
