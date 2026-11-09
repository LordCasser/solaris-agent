"""Complete adopted response from one caller-fixed physical snapshot."""

from ...errors import ServiceError
from . import snapshot


def response_view(records, commit_seq, request_ref) -> dict:
    """Copy canonical content after validating the original request owner."""
    identity = snapshot.identity(records)
    requests = snapshot.requests(records)
    request = requests.get(request_ref)
    if request is None:
        raise ServiceError("response-not-found", 404)
    snapshot.checked_owner(records, requests, request)
    model = request.get("model")
    if not isinstance(model, str) or not model:
        raise snapshot.corrupt()
    result = request.get("result")
    if result is None:
        raise ServiceError("response-not-found", 404)
    if (not isinstance(result, dict)
            or set(result) != {"text", "blocks", "stop"}
            or not isinstance(result["text"], str)
            or result["stop"] not in ("stop", "tools", "length")
            or not isinstance(result["blocks"], list)):
        raise snapshot.corrupt()
    blocks = []
    for block in result["blocks"]:
        if (not isinstance(block, dict) or set(block) != {"type", "text"}
                or block["type"] not in ("text", "reasoning")
                or not isinstance(block["text"], str)):
            raise snapshot.corrupt()
        blocks.append({"type": block["type"], "text": block["text"]})
    if "".join(block["text"] for block in blocks
               if block["type"] == "text") != result["text"]:
        raise snapshot.corrupt()
    return {"sessionId": identity["sessionId"], "requestRef": request_ref,
            "commitSeq": commit_seq, "model": model, "text": result["text"],
            "stop": result["stop"], "blocks": blocks}
