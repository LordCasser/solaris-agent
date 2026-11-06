"""Single model attempt: one protocol send consumed to its result event."""

import asyncio

from ...errors import ModelError
from ...util.time import now, seconds_until
from ..tool.receipt import arguments_marker

_STOP_VALUES = ("stop", "tools", "length")
_OBSERVATION = "attemptObservation"


def _carry(error, snapshot):
    """Attach one attempt's observation to the terminal that ended it.

    A failed attempt is still spend, and its accumulator lives inside the
    dispatch that raised: the caller only still holds the error, so the
    observation travels with it. The error keeps its type and fields, and the
    copy taken here is what the record is built from — the metrics the attempt
    had reported up to its failure, not whatever the accumulator holds later.
    Returns the same error, so every exit path reads `raise _carry(...)`.
    """
    setattr(error, _OBSERVATION,
            {"usage": {**snapshot["usage"]},
             "finalFields": dict(snapshot["finalFields"])})
    return error


def _observation(cause) -> dict | None:
    """The observation one failure terminal carries, if the attempt had any."""
    return getattr(cause, _OBSERVATION, None) if cause is not None else None


def _observe(snapshot, event) -> None:
    """Fold one event's usage into the cumulative observation of the attempt.

    A usage event is a snapshot of the whole attempt, not a delta: a metric it
    carries replaces the earlier observation and a metric it omits stays
    observed. Confirmations only add up — a repeated name still counts once and
    an event without `finalFields` withdraws nothing.
    """
    usage = event.get("usage")
    if isinstance(usage, dict):
        snapshot["usage"].update(usage)
    fields = event.get("finalFields")
    if isinstance(fields, list):
        snapshot["finalFields"].update(dict.fromkeys(fields))


def _snapshot() -> dict:
    """One attempt's empty accumulator: observed metrics and their confirmations."""
    return {"usage": {}, "finalFields": {}}


async def _consume(protocol, provider, payload, secret, snapshot, qualify):
    """Iterate the protocol stream and fold its usage into the result event.

    The accumulated usage is attached to a copy of the result event, so a
    protocol's own event object is never rewritten by this layer. `snapshot`
    belongs to the attempt rather than to this call, so a stream that ends
    early still leaves the metrics it reported with its caller.
    """
    result = None
    if qualify is not None:
        qualify()
    async for event in protocol.stream({"provider": provider, "payload": payload, "secret": secret}):
        if not isinstance(event, dict):
            continue
        if event.get("type") == "usage":
            _observe(snapshot, event)
        elif event.get("type") == "result":
            result = event
    if result is None:
        return None
    _observe(snapshot, result)
    merged = {**result}
    if snapshot["usage"]:
        merged["usage"] = snapshot["usage"]
    if snapshot["finalFields"]:
        merged["finalFields"] = list(snapshot["finalFields"])
    return merged


async def run_attempt(protocol, provider, request, secret, deadline_at=None,
                      *, qualify=None) -> dict:
    """Send the frozen request exactly once and return the result event.

    Delta events stay unread; usage events fold into the cumulative usage and
    its confirmations, which the returned result event then carries. Any
    protocol failure raises ModelError carrying the attempt's observation, so
    the caller that records its failed terminal can keep what the lost stream
    already reported. A declared deadline bounds the wait: its expiry raises
    `TimeoutError` with the same observation, and cooperatively cancels the
    stream. Caller-side cancellation (`asyncio.CancelledError`) is never
    swallowed either, so a cancelling session also ends the stream.
    """
    payload = {
        "model": request["wireModel"],
        "messages": request["messages"],
        "maxOutputTokens": request["maxOutputTokens"],
    }
    if request.get("tools") is not None:
        payload["tools"] = request["tools"]
    snapshot = _snapshot()
    pending = _consume(protocol, provider, payload, secret, snapshot, qualify)
    try:
        if deadline_at is None:
            result = await pending
        else:
            result = await asyncio.wait_for(pending, seconds_until(deadline_at))
    except BaseException as error:
        raise _carry(error, snapshot)
    if result is None or not isinstance(result.get("text"), str):
        raise _carry(ModelError("invalid-stream"), snapshot)
    if result.get("stop") not in _STOP_VALUES:
        raise _carry(ModelError("invalid-stream"), snapshot)
    return result


def pending_attempt() -> dict:
    """Build the persisted record of an attempt registered before dispatch."""
    return {"number": 1, "status": "pending", "startedAt": now()}


def succeeded_attempt(result: dict, started_at: str | None = None) -> dict:
    """Build the persisted record for a finished successful attempt."""
    record = {"number": 1, "status": "succeeded"}
    if started_at is not None:
        record["startedAt"] = started_at
    record["text"] = result["text"]
    record["stop"] = result["stop"]
    record["finishedAt"] = now()
    if result.get("toolCalls"):
        # 超限参数只留 {argumentsRef} 标记;全文唯一存放处是 call 记录侧的 artifact。
        record["toolCalls"] = [
            {**call, "arguments": arguments_marker(call.get("arguments"))}
            for call in result["toolCalls"]]
    if "usage" in result:
        record["usage"] = result["usage"]
    if result.get("finalFields"):
        # 只持久协议确认的字段;空集合表示本次没有新增确认,不写空列表。
        record["finalFields"] = result["finalFields"]
    return record


def failed_attempt(code: str, started_at: str | None = None, cause=None) -> dict:
    """Build the persisted record for a failed attempt.

    A failed, cancelled or truncated attempt is still spend: the metrics its
    stream reported stay observed, and the fields a protocol event already
    confirmed stay confirmed, because a failure terminal adds no confirmation
    and withdraws none (usage-statistics, 原 attempt 是唯一统计事实).
    `cause` is the failure that ended the dispatch — passing it is what carries
    the observation here; an attempt that observed nothing stays a plain record.
    """
    record = {"number": 1, "status": "failed"}
    if started_at is not None:
        record["startedAt"] = started_at
    record["error"] = {"code": code}
    record["finishedAt"] = now()
    observed = _observation(cause)
    if observed is not None and observed["usage"]:
        record["usage"] = observed["usage"]
    if observed is not None and observed["finalFields"]:
        record["finalFields"] = list(observed["finalFields"])
    return record


def stopped_unknown_attempt(attempt: dict) -> dict:
    """Build the record of a pending attempt whose stop outcome never arrived.

    `cancel`/`close` stop waiting after their bound; the attempt keeps its
    original number and start, and only its outcome becomes `stop-unknown`.
    Anything the abandoned record already carried — its metrics and their
    confirmations — survives that new terminal.
    """
    return {**attempt, "status": "failed", "error": {"code": "stop-unknown"},
            "finishedAt": now()}
