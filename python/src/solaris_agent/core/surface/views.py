"""Read-only projections of committed session, submission, and message facts."""

from ...errors import ServiceError
from ...util.json_copy import clone
from ..conversation import RECORD_KEY, read_messages

DEFAULT_LIMIT = 50
MAX_LIMIT = 200
DEFAULT_CURSOR = 0
# Fixed public text of one in-turn interrupt note. The journal stores it.
INTERRUPT_NOTE = "本轮回答采样已被打断。"
# 只有声明了四类 point kind 的 channel 才能分叉(design-f9 六节):判据是 kind,
# 不是"日志里是否已有分支记录"。
REWIND_KINDS = ("interactive", "workflow")

_TERMINAL_VIEWS = {"completed": ("output",), "failed": ("code",),
                   "cancelled": (), "blocked": ("code",), "discarded": ("code",)}

# The one retry table of the public surface. A failed submission publishes
# `retryable` only for a verdict on the model request. Three of them answer
# yes — `transport` and `rate-limit` never got a usable answer, and
# `incomplete-stream` lost a started stream before it produced a result — so
# one more send of the same request is worth trying. Every other verdict is a
# deterministic judgement on this request or the result it produced, so
# sending it again reproduces the same terminal. Everything else that can end
# an input — a host deadline, an exhausted model/tool quota, an unknown
# recovery outcome, rejected tool arguments, authorization, storage, damaged
# records, a host exception — is not a verdict on the model request, so it
# gets no field at all. `retryable` never enters a record: the fact is saved,
# the verdict is derived here on read.
_RETRYABLE_FAILURES = frozenset({"transport", "rate-limit",
                                 "incomplete-stream"})
_MODEL_FAILURES = frozenset({
    # The rest of one send's protocol classification (llm/README), plus the two
    # size verdicts this SDK reaches on the same request: context-budget
    # before dispatch and model-output-too-large after it.
    "transport", "rate-limit", "model-error", "model-auth",
    "invalid-request", "invalid-stream", "context-overflow", "context-budget",
    "model-output-too-large", "model-stream-too-large", "protocol-closed",
    "invalid-usage", "unsupported-finish-reason",
    # The default transport is missing: sending again in this process
    # reproduces the failure. Installing the extra is a new runtime.
    "unsupported-capability",
})


def model_retryable(code: str) -> bool | None:
    """The retry classification of one model failure, or None for any other.

    This answers one question: may a host that retries on failure send the
    same request again? True means the failure looks transient (transport,
    rate limit, a stream cut off before its result); False means retrying
    reproduces it. It is **not** a promise that the terminal can be resumed in
    place, that a remote side effect may be performed twice, or that this SDK
    already retried the request.
    """
    if code in _RETRYABLE_FAILURES:
        return True
    if code in _MODEL_FAILURES:
        return False
    return None


def submission_view(record: dict, turn: dict | None = None) -> dict:
    """Project one input's result as the Submission.wait() surface.

    The turn owns the terminal when the input has one: `completed` carries the
    business output, `cancelled` a saved stop decision, and `failed` /
    `blocked` their stable code. Blocked stays distinct from failed: unknown
    authorization is a checkpoint, not a failure. An input without a turn —
    a queued delivery dropped as `discarded`, or a channel whose input is its
    own processing record — projects its own delivery state.

    A `failed` terminal also publishes the optional diagnostic the record
    kept (`details`) and, for a model failure, its retry classification
    (`retryable`, see `model_retryable`). Both sit beside `code` rather than
    inside a nested error object, and either is absent when the record has
    nothing to say. Only `failed` carries them: `blocked` is a checkpoint,
    `discarded` a cascade the input never ran, and `cancelled` a decision.

    This is the single read of a replayed terminal record, so a record without
    its required fields (status, output, code, requestId) is a corrupt session
    and never a bare lookup error.
    """
    source = turn if turn is not None else record
    if not isinstance(source, dict) or not isinstance(source.get("requestId"), str):
        raise ServiceError("corrupt-session", 503)
    status = source.get("status")
    required = _TERMINAL_VIEWS.get(status)
    if required is None:
        raise ServiceError("corrupt-session", 503)
    if any(field not in source for field in required):
        raise ServiceError("corrupt-session", 503)
    if "code" in required and not isinstance(source["code"], str):
        raise ServiceError("corrupt-session", 503)
    view = {"status": status}
    if status == "completed":
        view["output"] = source["output"]
    elif status != "cancelled":
        view["code"] = source["code"]
        if status == "failed":
            _failure_fields(view, source)
    return view


def _failure_fields(view, source) -> None:
    """Copy the failure's diagnostic and derive its retry class, if any."""
    if "details" in source:
        try:
            view["details"] = clone(source["details"])
        except (TypeError, ValueError, OverflowError):
            raise ServiceError("corrupt-session", 503) from None
    retryable = model_retryable(source["code"])
    if retryable is not None:
        view["retryable"] = retryable


def session_view(session_id, channel, kind, status, created_at, loop=None,
                 implementation=None) -> dict:
    """Project the minimal Session.view() summary.

    `status` is the caller's committed projection: the open turn, else the
    pending queue, else the latest terminal — a session that never took work
    reads `open`. `loop` is the caller's schedule projection; it is attached
    only when the session has one, so other channels keep their exact shape.
    `implementation` is the caller's binding projection (`boundHash`,
    `availableHash`, `compatible`); it is attached only for a bound session,
    so journals written before bindings existed keep their exact shape.
    `capabilities` is present for every kind: it declares the session-level
    operations the caller may ask for, and only the on/off facts that follow
    from the kind rather than from current state (design-f9 §六) — a session
    that has never forked still supports rewind.
    """
    view = {
        "sessionId": session_id,
        "channel": channel,
        "kind": kind,
        "status": status,
        "createdAt": created_at,
        "capabilities": {"rewind": kind in REWIND_KINDS,
                         "manualCompact": kind == "interactive",
                         "interruptInTurn": kind == "interactive"},
    }
    if loop is not None:
        view["loop"] = loop
    if implementation is not None:
        view["implementation"] = implementation
    return view


def message_page(messages, cursor=DEFAULT_CURSOR, limit=DEFAULT_LIMIT) -> dict:
    """Paginate public turn messages by physical index; the prefix stays private.

    `messages` is the full physical history including the system prefix at
    index 0. User, assistant and tool messages are public, and one in-turn
    interrupt note is projected once from its own physical index. Tool entries
    carry the bounded projection text, never the raw evidence value. `cursor`
    is the physical index to read from, `nextCursor` continues after the page.
    `limit` is bounded by 1..`MAX_LIMIT`.

    This is the list-layer page used by `history_page`; a caller reading a
    records snapshot goes through that entry so the snapshot owns its history.
    """
    bounds(cursor, limit)
    public = []
    for message in messages:
        if message["index"] < max(cursor, 1):
            continue
        entry = _public_entry(message)
        if entry is not None:
            public.append(entry)
    page = public[:limit]
    next_cursor = page[-1]["index"] + 1 if len(public) > limit else None
    return {"messages": clone(page), "nextCursor": next_cursor}


def _public_entry(message):
    """One public message, or None for a private system slot.

    An interrupt note is projected once from its physical index. The body is
    the fixed sentence, not a model instruction, and the slot is not renumbered.
    Any other shape of that kind is damage.
    """
    if message.get("kind") == "interrupt":
        request_id = message.get("requestId")
        turn_id = message.get("turnId")
        if (message.get("role") != "system"
                or message.get("content") != INTERRUPT_NOTE
                or not isinstance(request_id, str) or not request_id
                or not isinstance(turn_id, str) or not turn_id):
            raise ServiceError("corrupt-session", 503)
        return {"index": message["index"], "role": "system",
                "kind": "interrupt", "content": INTERRUPT_NOTE,
                "requestId": request_id, "turnId": turn_id}
    if message.get("role") in ("user", "assistant", "tool"):
        return message
    return None


def history_page(records, *, cursor=None, limit=DEFAULT_LIMIT) -> dict:
    """Project one bounded page of the main conversation's public history.

    Transitional name: F11-2 converges this into the single public paging entry
    (session.messages delegates here plus authorization) and `message_page`
    becomes the list-layer helper. `records` is one fixed journal snapshot; the
    function reads only its main conversation, so a later branch-filtered
    snapshot can be passed in unchanged. It authorizes nothing, awaits nothing
    and writes nothing.

    The page is the one `message_page` gives: physical indexes from `cursor`
    (0 starts at the first public message), the index-0 prefix never returned,
    `limit` bounded by 1..200. The bounds are refused before the snapshot is
    consulted, so an unusable request never reads a history it will not get,
    and the paging rule itself stays in `message_page`. A snapshot whose main
    conversation record is missing or malformed is damaged rather than empty:
    the read fails as corrupt-session, and a non-interactive session never
    reaches this function because the session layer refuses it with
    unsupported-capability.
    """
    start = DEFAULT_CURSOR if cursor is None else cursor
    bounds(start, limit)
    return message_page(_history(records), start, limit)


def _history(records) -> list:
    """The committed physical history of the main conversation."""
    conversation = records.get(RECORD_KEY) if isinstance(records, dict) else None
    if not isinstance(conversation, dict):
        raise ServiceError("corrupt-session", 503)
    return read_messages(records, conversation)


def bounds(cursor, limit) -> None:
    """Refuse a paging request no page could honour: both bounds are declared.

    This is the session-wide bounded-list rule (default 50, range 1..`MAX_LIMIT`),
    so the message page and the safe-point page answer the same way.
    """
    if type(cursor) is not int or cursor < 0:
        raise ServiceError("invalid-input")
    if type(limit) is not int or not 1 <= limit <= MAX_LIMIT:
        raise ServiceError("invalid-input")

