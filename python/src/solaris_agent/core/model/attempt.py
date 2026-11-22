"""Single model attempt: one protocol send consumed to its result event."""

import asyncio
import re

from ...errors import ModelError, ServiceError
from ...llm.chat_completions import ChatCompletions, _catalog_entry
from ...util.time import now, parse, seconds_until
from ..tool.receipt import arguments_marker

_STOP_VALUES = ("stop", "tools", "length")
_OBSERVATION = "attemptObservation"
# The one token grammar a persisted diagnostic may carry. The protocol layer
# checks it before it emits; this gate is what keeps a caller that hands over
# raw wire text from widening the record.
_UPSTREAM_TOKEN = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
# Missing Chat Completions transport. Exact mapping only — the same dict
# ``llm.chat_completions`` raises — so an install hint stays a fixed SDK
# string and cannot become a place to hide provider or session text.
_CHAT_COMPLETIONS_DEPENDENCY = {
    "capability": "chat-completions",
    "install": 'pip install "solaris-agent[aiohttp]"',
}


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


_DELTA_KINDS = ("text", "reasoning")


class AttemptObservation:
    """Local dispatch observation; Session alone commits and seals it.

    The same handle also accumulates the real preview while its protocol
    stream is open: folded delta chunks keep kind, block index, the chunk
    text and an attempt-scoped sequence that starts at 1. Merging never
    crosses attempts because every attempt binds its own handle. A sealed or
    discarded handle ignores late events, so a late stream can neither
    rewrite frozen usage nor reactivate a dropped draft.
    """

    def __init__(self):
        self.snapshot = _snapshot()
        self.active = False
        self._started = False
        self._sealed = False
        self._reference = None
        self._number = None
        self._notify = None
        self._blocks = None
        self._sequence = 0
        self._last = None
        self.retained = False
        self.discarded = False

        self.transport = None
        self.interrupted = False
        self.local_stop = None
        self.drain_timeout = None
        self.deadline_timer = None
        self.deadline_at = None
        self.deadline_reached = False

    @property
    def started(self):
        return self._started

    def interrupt(self):
        self.interrupted = True
        self.discard()
        self._stop_transport()

    def _stop_transport(self):
        if self.local_stop is not None and self.local_stop.done():
            return
        if self.local_stop is not None:
            self.local_stop.set_result(None)
        if self.transport is not None and not self.transport.done():
            self.transport.cancel()

    def tighten_deadline(self, deadline):
        if self.deadline_at is not None and parse(self.deadline_at) <= parse(deadline):
            return
        self.deadline_at = deadline
        if self.deadline_timer is not None:
            self.deadline_timer.cancel()
        if self.transport is not None and not self.transport.done():
            self.deadline_timer = asyncio.get_running_loop().call_later(
                max(0, seconds_until(deadline)), self._expire)

    def _expire(self):
        self.deadline_reached = True
        self._stop_transport()

    def bind_preview(self, reference, number, notify) -> None:
        """Attach the Session identity and its local wakeup to this handle."""
        self._reference = reference
        self._number = number
        self._notify = notify

    @property
    def preview(self):
        """The accumulated draft blocks, or None before the first delta."""
        return self._blocks

    @property
    def last_delta(self):
        """The last accepted chunk, the payload one local wakeup carries."""
        return self._last

    def start(self) -> None:
        if self._started or self._sealed:
            raise asyncio.CancelledError
        self._started = True
        self.active = True

    def observe(self, event) -> None:
        if not self._sealed:
            _observe(self.snapshot, event)

    def observe_delta(self, event) -> None:
        """Fold one protocol chunk into the preview; invalid fields fail the stream."""
        if self._sealed or self.discarded:
            return
        kind = event.get("kind")
        text = event.get("text")
        index = event.get("blockIndex")
        if kind not in _DELTA_KINDS or not isinstance(text, str) or not text:
            raise ModelError("invalid-stream")
        blocks = [] if self._blocks is None else self._blocks
        if index is None:
            # 缺 blockIndex:只合并连续同 kind 块,切换 kind 开新块。
            index = (len(blocks) - 1 if blocks
                     and blocks[-1]["type"] == kind else len(blocks))
        elif type(index) is not int:
            raise ModelError("invalid-stream")
        if index == len(blocks):
            blocks.append({"type": kind, "text": text})
        elif index == len(blocks) - 1 and blocks[index]["type"] == kind:
            blocks[index] = {"type": kind, "text": blocks[index]["text"] + text}
        else:
            raise ModelError("invalid-stream")
        self._blocks = blocks
        self._sequence += 1
        self._last = {"requestRef": self._reference, "attempt": self._number,
                      "kind": kind, "blockIndex": index, "text": text,
                      "sequence": self._sequence}
        if self._notify is not None:
            self._notify()

    def discard(self) -> None:
        """Drop the draft; a discarded handle never folds or shows again."""
        self.discarded = True
        self.retained = False
        self._blocks = None
        self._last = None

    def freeze(self, attempt) -> dict:
        """Copy observed fields into a candidate, without consuming them."""
        changed = {**attempt}
        usage = {**attempt.get("usage", {}), **self.snapshot["usage"]}
        if usage:
            changed["usage"] = usage
        fields = dict.fromkeys(attempt.get("finalFields", ()))
        fields.update(self.snapshot["finalFields"])
        if fields:
            changed["finalFields"] = list(fields)
        return changed

    def seal(self) -> None:
        """Called synchronously only after the terminal append succeeded."""
        self._sealed = True
        self.active = False


def _protocol_events(protocol, provider, payload, secret, model_key):
    """Open one protocol stream without widening the host request.

    The built-in decoder is given the catalog entry the full model key
    names. Any other protocol still receives only provider, payload and
    secret, and ``payload['model']`` stays the wire name.
    """
    request = {"provider": provider, "payload": payload, "secret": secret}
    if isinstance(protocol, ChatCompletions) and isinstance(model_key, str):
        entry = _catalog_entry(provider, model_key)
        if entry is None:
            raise ServiceError("invalid-model")
        return protocol._stream(request, entry)
    return protocol.stream(request)


async def _consume(protocol, provider, payload, secret, observation, qualify,
                   model_key):
    """Iterate the protocol stream and fold its usage into the result event.

    The accumulated usage is attached to a copy of the result event, so a
    protocol's own event object is never rewritten by this layer. The handle
    belongs to the attempt rather than to this call, so a stream that ends
    early still leaves the metrics it reported with the Session owner.
    """
    result = None
    if qualify is not None:
        qualify()
    if observation.local_stop is not None:
        observation.transport = asyncio.current_task()
    observation.start()
    try:
        async for event in _protocol_events(protocol, provider, payload, secret,
                                            model_key):
            if not isinstance(event, dict):
                continue
            if event.get("type") == "usage":
                observation.observe(event)
            elif event.get("type") == "delta":
                observation.observe_delta(event)
            elif event.get("type") == "result":
                observation.observe(event)
                result = event
    finally:
        observation.active = False
    if result is None:
        return None
    merged = {**result}
    snapshot = observation.snapshot
    if snapshot["usage"]:
        merged["usage"] = {**snapshot["usage"]}
    if snapshot["finalFields"]:
        merged["finalFields"] = list(snapshot["finalFields"])
    return merged


def _response_blocks(result: dict) -> list:
    """Validate complete content before copying its ordered plain blocks."""
    text = result.get("text")
    if not isinstance(text, str):
        raise ModelError("invalid-stream")
    if "blocks" not in result:
        return [{"type": "text", "text": text}] if text else []
    blocks = result["blocks"]
    if not isinstance(blocks, list):
        raise ModelError("invalid-stream")
    for block in blocks:
        if (not isinstance(block, dict) or set(block) != {"type", "text"}
                or block["type"] not in ("text", "reasoning")
                or not isinstance(block["text"], str)):
            raise ModelError("invalid-stream")
    if "".join(block["text"] for block in blocks
               if block["type"] == "text") != text:
        raise ModelError("invalid-stream")
    return [{"type": block["type"], "text": block["text"]}
            for block in blocks]


async def _controlled_consume(pending, observation, deadline_at):
    """A local invalidation bounds only this transport's drain."""
    loop = asyncio.get_running_loop()
    signal = loop.create_future()
    observation.local_stop = signal
    # Preserve synchronous streams' ordering with child creation and inbox delivery.
    task = asyncio.Task(pending, loop=loop, eager_start=True)
    observation.transport = task
    if deadline_at is not None:
        observation.tighten_deadline(deadline_at)
    try:
        try:
            if not task.done() and not signal.done():
                await asyncio.wait((task, signal), return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            # Whole-turn cancellation retains its own bounded join and late-result policy.
            task.cancel()
            return await task
        if observation.interrupted:
            if not task.done():
                await asyncio.wait((task,), timeout=observation.drain_timeout())
            raise ModelError("cancelled")
        if observation.deadline_reached:
            raise TimeoutError
        return await task
    finally:
        if observation.deadline_timer is not None:
            observation.deadline_timer.cancel()
        signal.cancel()
        observation.transport = None
        task.add_done_callback(lambda done: None if done.cancelled() else done.exception())


async def run_attempt(protocol, provider, request, secret, deadline_at=None,
                      *, qualify=None, observation=None) -> dict:
    """Send the frozen request exactly once and return the result event.

    Delta events fold into the handle's preview at this actual consumption
    point; usage events fold into the cumulative usage and its confirmations,
    which the returned result event then carries. Any protocol failure —
    including a delta with invalid known fields — raises ModelError carrying
    the attempt's observation, so the caller that records its failed terminal
    can keep what the lost stream already reported. A declared deadline
    bounds the wait: its expiry raises `TimeoutError` with the same
    observation, and cooperatively cancels the stream. Caller-side
    cancellation (`asyncio.CancelledError`) is never swallowed either, so a
    cancelling session also ends the stream.
    """
    payload = {
        "model": request["wireModel"],
        "messages": request["messages"],
        "maxOutputTokens": request["maxOutputTokens"],
    }
    if request.get("tools") is not None:
        payload["tools"] = request["tools"]
    observation = observation if observation is not None else AttemptObservation()
    snapshot = observation.snapshot
    pending = _consume(protocol, provider, payload, secret, observation, qualify,
                       request.get("model"))
    try:
        if observation.drain_timeout is not None:
            result = await _controlled_consume(pending, observation, deadline_at)
        elif deadline_at is None:
            result = await pending
        else:
            result = await asyncio.wait_for(pending, seconds_until(deadline_at))
    except BaseException as error:
        raise _carry(error, snapshot)
    if result is None or not isinstance(result.get("text"), str):
        raise _carry(ModelError("invalid-stream"), snapshot)
    if result.get("stop") not in _STOP_VALUES:
        raise _carry(ModelError("invalid-stream"), snapshot)
    try:
        blocks = _response_blocks(result)
    except ModelError as error:
        raise _carry(error, snapshot)
    return {**result, "blocks": blocks}


def pending_attempt() -> dict:
    """Build the persisted record of an attempt registered before dispatch."""
    return {"number": 1, "status": "pending", "startedAt": now()}


def succeeded_attempt(result: dict, started_at: str | None = None) -> dict:
    """Build the persisted record for a finished successful attempt."""
    blocks = _response_blocks(result)
    record = {"number": 1, "status": "succeeded"}
    if started_at is not None:
        record["startedAt"] = started_at
    record["text"] = result["text"]
    record["blocks"] = blocks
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


def public_diagnostics(details) -> dict | None:
    """The one shape a failure may persist beside its code, or None.

    An error can carry more than one kind of detail. The provider's own
    diagnostic of a failed response is worth keeping — it is what lets a host
    tell two failures of the same code apart — while the transport's probe of
    a non-event-stream body (`status`, wire `code`) is private protocol state
    that only describes how this SDK read one response. The upstream
    diagnostic keeps one controlled token: `{"upstream": {"type": <token>}}`.
    Upstream prose is
    not kept because it cannot be redacted reliably — a provider may repeat
    the offending request body in `error.message` — and because it takes no
    part in the classification. The other accepted mapping is the fixed
    missing-transport hint `{"capability", "install"}` and nothing wider.
    Anything else, including an `upstream` block with any other key, yields
    None so the record keeps its previous code-only form instead of an empty
    object. A malformed diagnostic is rejected whole rather than repaired,
    because a diagnostic this layer rewrote would no longer be what was said.

    Callers use this as the single gate before writing diagnostics, so a
    producer cannot widen what a persisted record contains; the material-read
    rule in `session/inputs.py` asks the same question, so the two can never
    disagree. Persisted details pass through unchanged, which is what lets
    recovery replay them.
    """
    if details == _CHAT_COMPLETIONS_DEPENDENCY:
        return dict(_CHAT_COMPLETIONS_DEPENDENCY)
    if not isinstance(details, dict) or set(details) != {"upstream"}:
        return None
    upstream = details["upstream"]
    if not isinstance(upstream, dict) or set(upstream) != {"type"}:
        return None
    token = upstream["type"]
    if not isinstance(token, str) or _UPSTREAM_TOKEN.fullmatch(token) is None:
        return None
    return {"upstream": {"type": token}}


def failed_attempt(code: str, started_at: str | None = None, cause=None) -> dict:
    """Build the persisted record for a failed attempt.

    A failed, cancelled or truncated attempt is still spend: the metrics its
    stream reported stay observed, and the fields a protocol event already
    confirmed stay confirmed, because a failure terminal adds no confirmation
    and withdraws none (usage-statistics, 原 attempt 是唯一统计事实).
    `cause` is the failure that ended the dispatch — passing it is what carries
    the observation here and the diagnostic the cause itself allowed; an
    attempt that observed nothing and diagnosed nothing stays a plain record.
    """
    record = {"number": 1, "status": "failed"}
    if started_at is not None:
        record["startedAt"] = started_at
    record["error"] = {"code": code}
    diagnostics = public_diagnostics(getattr(cause, "details", None))
    if diagnostics is not None:
        record["error"]["details"] = diagnostics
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
