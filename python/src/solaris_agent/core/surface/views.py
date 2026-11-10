"""Read-only projections of committed session, submission, and message facts."""

from ...errors import ServiceError
from ...util.json_copy import clone
from ..conversation import RECORD_KEY, read_messages

DEFAULT_LIMIT = 50
MAX_LIMIT = 200
DEFAULT_CURSOR = 0
# 只有声明了四类 point kind 的 channel 才能分叉(design-f9 六节):判据是 kind,
# 不是"日志里是否已有分支记录"。
REWIND_KINDS = ("interactive", "workflow")

_TERMINAL_VIEWS = {"completed": ("output",), "failed": ("code",),
                   "cancelled": (), "blocked": ("code",), "discarded": ("code",)}


def submission_view(record: dict, turn: dict | None = None) -> dict:
    """Project one input's result as the Submission.wait() surface.

    The turn owns the terminal when the input has one: `completed` carries the
    business output, `cancelled` a saved stop decision, and `failed` /
    `blocked` their stable code. Blocked stays distinct from failed: unknown
    authorization is a checkpoint, not a failure. An input without a turn —
    a queued delivery dropped as `discarded`, or a channel whose input is its
    own processing record — projects its own delivery state.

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
    return view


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
        "capabilities": {"rewind": kind in REWIND_KINDS},
    }
    if loop is not None:
        view["loop"] = loop
    if implementation is not None:
        view["implementation"] = implementation
    return view


def message_page(messages, cursor=DEFAULT_CURSOR, limit=DEFAULT_LIMIT) -> dict:
    """Paginate public turn messages by physical index; the prefix stays private.

    `messages` is the full physical history including the system prefix at
    index 0. Only user/assistant/tool turn messages are public — tool entries
    carry the bounded projection text, never the raw evidence value — and
    `cursor` is the physical index to read from, `nextCursor` continues after
    the page. `limit` is bounded by 1..`MAX_LIMIT`.

    This is the list-layer page used by `history_page`; a caller reading a
    records snapshot goes through that entry so the snapshot owns its history.
    """
    bounds(cursor, limit)
    public = [message for message in messages if message["index"] >= max(cursor, 1)
              and message["role"] in ("user", "assistant", "tool")]
    page = public[:limit]
    next_cursor = page[-1]["index"] + 1 if len(public) > limit else None
    return {"messages": clone(page), "nextCursor": next_cursor}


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

