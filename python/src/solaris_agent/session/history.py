"""Fixed branch history, current source authorization and public cursors.

The Journal retains physical versions; this module supplies the exact ancestor
sequence set and projects only a target conversation's message records. Physical
conversation mirrors remain untouched, including their global high-water mark.
"""

import base64
import binascii
import json
import re
from collections.abc import Callable
from dataclasses import dataclass

from ..core.context.compaction import project_messages, source_messages
from ..core.conversation import RECORD_KEY, message_key, read_messages
from ..core.surface.views import bounds, message_page
from ..core.tool import evidence, model_projection
from ..errors import ServiceError
from ..records import call_sources, timeline
from ..util.json_copy import clone

_CURSOR_FIELDS = {"sessionId", "channel", "branchId", "head", "untilCommit",
                  "nextPhysicalIndex", "conversationId", "kind"}
_CURSOR_TEXT = re.compile(r"^[A-Za-z0-9_-]+$")


@dataclass(frozen=True)
class Snapshot:
    records: dict
    branch_id: str | None
    head: str | None
    until_commit: int
    seqs: frozenset[int] | None


@dataclass(frozen=True)
class Context:
    snapshot: Snapshot
    original: list[dict]
    messages: list[dict]
    compaction: dict | None
    recheck: Callable[[], None]


def snapshot(session, branch_id=None, head=None, until_commit=None) -> Snapshot:
    """Resolve a fixed path and restore every id's version on that path.

    This synchronous read captures current/head/physical upper bound together.
    An omitted head and an old upper bound select the path prefix at that bound.
    The returned seq set is membership, never a continuous physical window.
    """
    index = timeline.checked_timeline(session._journal.records)
    upper = session._journal.seq if until_commit is None else until_commit
    if type(upper) is not int or not 1 <= upper <= session._journal.seq:
        raise ServiceError("invalid-input")
    if branch_id is not None and (not isinstance(branch_id, str) or not branch_id):
        raise ServiceError("invalid-branch-id")
    if head is not None and (not isinstance(head, str) or not head):
        raise ServiceError("invalid-head")
    if branch_id is None and index["current"] is not None:
        branch_id = index["current"]["branchId"]
    if branch_id is None:
        if head is not None:
            raise ServiceError("invalid-head")
        return Snapshot(session._journal.snapshot(until_seq=upper),
                        None, None, upper, None)
    branch = index["branches"].get(branch_id)
    if branch is None:
        raise ServiceError("invalid-branch-id")
    path = timeline.chain(index, branch["head"])
    if head is not None and head not in path:
        raise ServiceError("invalid-head")
    if branch["createdSeq"] > session._journal.seq or any(
            index["nodes"][node]["seq"] > session._journal.seq for node in path):
        raise ServiceError("corrupt-session", 503)
    if upper < branch["createdSeq"]:
        raise ServiceError("invalid-input")
    if head is None:
        path = tuple(node for node in path if index["nodes"][node]["seq"] <= upper)
        head = path[-1]
    else:
        if index["nodes"][head]["seq"] > upper:
            raise ServiceError("invalid-input")
        path = path[:path.index(head) + 1]
    seqs = frozenset(index["nodes"][node]["seq"] for node in path)
    records = session._journal.snapshot(seqs=seqs, until_seq=upper)
    return Snapshot(records, branch_id, head, upper, seqs)


def conversation_messages(session, view, conversation_key=RECORD_KEY) -> list[dict]:
    """Select sparse message keys after checking the full physical history.

    `read_messages` keeps its contiguous physical integrity rule. A branch's
    messageCount is a historical high-water mark, never the visible list size.
    """
    conversation = view.records.get(conversation_key)
    physical = session._journal.records.get(conversation_key)
    if not isinstance(conversation, dict) or not isinstance(physical, dict):
        raise ServiceError("corrupt-session", 503)
    full = read_messages(session._journal.records, physical)
    conversation_id = conversation.get("conversationId")
    count = conversation.get("messageCount")
    if (conversation_id != physical.get("conversationId")
            or conversation.get("key") != conversation_key
            or type(count) is not int or not 1 <= count <= len(full)):
        raise ServiceError("corrupt-session", 503)
    prefix = "message:" + conversation_id + ":"
    selected = []
    for key, message in view.records.items():
        if not key.startswith(prefix):
            continue
        index = message.get("index") if isinstance(message, dict) else None
        if (type(index) is not int or not 0 <= index < count
                or key != message_key(conversation_id, index)
                or message != full[index]):
            raise ServiceError("corrupt-session", 503)
        selected.append(message)
    selected.sort(key=lambda message: message["index"])
    if (not selected or selected[0]["index"] != 0
            or selected[-1]["index"] != count - 1):
        raise ServiceError("corrupt-session", 503)
    return selected


def context(session, conversation_key=RECORD_KEY, *, view=None,
            through_index=None) -> Context:
    """Authorize and prepare one conversation's actual model projection."""
    view = snapshot(session) if view is None else view
    original = conversation_messages(session, view, conversation_key)
    if through_index is not None:
        original = [message for message in original
                    if message["index"] <= through_index]
    authorize(session, view, conversation_key, original)
    conversation_id = view.records[conversation_key]["conversationId"]
    messages, compaction = project_messages(view.records, original, conversation_id)
    return Context(view, original, messages, compaction,
                   lambda: authorize(session, view, conversation_key, original))


def authorize(session, view, conversation_key, messages) -> None:
    """Recheck the selected conversation's real tool/source closure once.

    Follow message callRefs and actual coordination references inside the same
    snapshot. Neither the full call table nor all declared sources authorize a
    history. Each original call is read with its frozen sources: the set saved
    on that call, otherwise the snapshot's `toolSources`. A name missing from
    the live registry is not an empty grant. Raw covered messages remain the
    source basis after compaction.
    """
    session._check("read")
    conversations = {value["conversationId"]: key
                     for key, value in view.records.items()
                     if key.startswith("conversation:") and isinstance(value, dict)
                     and isinstance(value.get("conversationId"), str)}
    pending = [messages]
    calls = set()
    while pending:
        original = pending.pop()
        for message in original:
            refs = [call["callRef"] for call in message.get("toolCalls", ())]
            if message.get("role") == "tool":
                refs.append(message["callRef"])
            for ref in refs:
                if ref in calls:
                    continue
                call = view.records.get("call:" + ref)
                if call is None and message.get("role") == "assistant":
                    # Assistant calls commit before interpretation starts.
                    continue
                if (not isinstance(call, dict) or call.get("callRef") != ref
                        or call.get("turnId") != message.get("turnId")):
                    raise ServiceError("corrupt-session", 503)
                calls.add(ref)
                if call.get("prepared") is None and "evidence" not in call:
                    # A parse rejection carries no prepared resource or result.
                    continue
                prepared = _prepared(session, call)
                session._check_tool(
                    "read", {"name": call["name"], "arguments": clone(prepared)},
                    sources=_frozen_sources(view.records, call))
                pending.extend(_target_messages(
                    session, view, call, prepared, conversations))


def _frozen_sources(records, call) -> list:
    """The material sources a current read of this original call must present.

    Prefer the set frozen on the call when dispatch saved it. Otherwise use
    the same session-snapshot resolution as fact reads. Never consult the
    live tool face: a later refresh that drops the name must not narrow the
    closure to an empty list.
    """
    frozen = call_sources(call)
    if frozen is not None:
        return frozen
    from .fact_read import snapshot_tool_sources
    return snapshot_tool_sources(records, call["name"])


def _prepared(session, call):
    """Recover the prepared resource arguments, including referenced snapshots."""
    value = call.get("prepared")
    if isinstance(value, dict) and set(value) == {"preparedRef", "bytes"}:
        try:
            return json.loads(evidence.read(evidence.artifacts_dir(session),
                                            value["preparedRef"]))
        except (ValueError, UnicodeDecodeError):
            raise ServiceError("corrupt-session", 503) from None
    return value


def _target_messages(session, view, call, prepared, conversations) -> list[list]:
    """Expand only material the original coordination result actually used."""
    if "evidence" not in call:
        return []
    name = call["name"]
    if name == "conversation_observe":
        value = model_projection.value(call["evidence"], evidence.artifacts_dir(session))
        return [_observed_receipts(_target_history(
            session, view, conversations, item["conversationId"]), item)
            for item in value["items"]]
    if (name == "conversation_message" and isinstance(prepared, dict)
            and prepared.get("mode") == "ask"):
        _, request = _ask_request(view.records, call)
        prepared_view = _ask_snapshot(session, view, request)
        original = _target_history(session, prepared_view, conversations,
                                   prepared["conversationId"])
        frozen = request.get("messages")
        if (not isinstance(frozen, list) or len(frozen) < 3
                or frozen[-1] != {"role": "user", "content": prepared["content"]}
                or frozen[-2].get("role") != "system"):
            raise ServiceError("corrupt-session", 503)
        return [source_messages(prepared_view.records, original, frozen[:-2],
                                prepared["conversationId"])]
    # create returns identity and supervision bounds, not future child text.
    return []


def _target_history(session, view, conversations, conversation_id) -> list:
    key = conversations.get(conversation_id)
    if key is None:
        raise ServiceError("corrupt-session", 503)
    return conversation_messages(session, view, key)


def _observed_receipts(messages, item) -> list:
    """The receipt source prefix counted in the original observe result.

    An assistant call that was still unpaired then cannot import the later
    prepared arguments/result now present in the snapshot's call record.
    """
    expected = (item.get("modelCalls"), item.get("toolCalls"))
    if any(type(count) is not int or count < 0 for count in expected):
        raise ServiceError("corrupt-session", 503)
    models = tools = 0
    receipts = []
    for message in messages:
        role = message.get("role")
        if role == "assistant":
            if models == expected[0]:
                break
            models += 1
        elif role == "tool":
            if tools == expected[1]:
                break
            tools += 1
            receipts.append(message)
    if (models, tools) != expected:
        raise ServiceError("corrupt-session", 503)
    return receipts


def _ask_request(records, call) -> tuple[str, dict]:
    """Find one serial ask's original request using committed first-insert order.

    Journal snapshots preserve physical key insertion order. Coordination
    calls run in a serial for/await loop; ask has no running record, so its
    call key first appears after its own frozen request. The previous call's
    first insertion or this batch's assistant declaration starts the window.
    Later same-turn asks occur after this call key and cannot enter it.
    """
    candidates = []
    for key, value in records.items():
        if key == "call:" + call["callRef"]:
            if len(candidates) != 1:
                break
            request_key = candidates[0]
            return request_key, records[request_key]
        if isinstance(value, dict):
            if (key.startswith("call:") and value.get("turnId") == call["turnId"]
                    or key.startswith("message:")
                    and value.get("turnId") == call["turnId"]
                    and value.get("role") == "assistant"):
                candidates.clear()
            if (key.startswith("request:") and value.get("purpose") == "ask"
                    and value.get("owner", {}).get("turnId") == call["turnId"]):
                candidates.append(key)
    raise ServiceError("corrupt-session", 503)


def _ask_snapshot(session, view, request) -> Snapshot:
    """Restore the authorized preparation bound on this selected path."""
    upper = request.get("historyUntilCommit")
    if type(upper) is not int or not 1 <= upper <= view.until_commit:
        raise ServiceError("corrupt-session", 503)
    selected = (None if view.seqs is None else
                frozenset(seq for seq in view.seqs if seq <= upper))
    records = session._journal.snapshot(seqs=selected, until_seq=upper)
    head = None if selected is None else records["current"]["head"]
    return Snapshot(records, view.branch_id, head, upper, selected)


def _check_options(session, branch_id, head, until_commit) -> None:
    """Validate bare path options before a cursor can reinterpret them.

    messages compares explicit options with the decoded binding, so a
    malformed value must fail as itself rather than as a mismatch. Path
    existence stays with snapshot, after that comparison.
    """
    upper = session._journal.seq if until_commit is None else until_commit
    if type(upper) is not int or not 1 <= upper <= session._journal.seq:
        raise ServiceError("invalid-input")
    if branch_id is not None and (not isinstance(branch_id, str)
                                  or not branch_id):
        raise ServiceError("invalid-branch-id")
    if head is not None and (not isinstance(head, str) or not head):
        raise ServiceError("invalid-head")


def messages(session, *, branch_id=None, head=None, cursor=None, limit=50,
             until_commit=None) -> dict:
    """One public original-message page bound to a fixed branch snapshot."""
    if not session.interactive:
        raise ServiceError("unsupported-capability")
    bounds(0, limit)
    _check_options(session, branch_id, head, until_commit)
    start = 0
    if cursor is not None:
        binding = _decode_cursor(session, cursor)
        for explicit, field in ((branch_id, "branchId"), (head, "head"),
                                (until_commit, "untilCommit")):
            if explicit is not None and (type(explicit) is not type(binding[field])
                                         or explicit != binding[field]):
                raise ServiceError("invalid-cursor")
        branch_id, head, until_commit = (binding["branchId"], binding["head"],
                                        binding["untilCommit"])
        start = binding["nextPhysicalIndex"]
    try:
        view = snapshot(session, branch_id, head, until_commit)
    except ServiceError as error:
        if cursor is not None and error.code in (
                "invalid-branch-id", "invalid-head", "invalid-input"):
            raise ServiceError("invalid-cursor") from None
        raise
    original = conversation_messages(session, view)
    conversation_id = view.records[RECORD_KEY]["conversationId"]
    if cursor is not None and (binding["conversationId"] != conversation_id
                               or binding["branchId"] != view.branch_id
                               or binding["head"] != view.head):
        raise ServiceError("invalid-cursor")
    authorize(session, view, RECORD_KEY, original)
    page = message_page(original, start, limit)
    next_index = page["nextCursor"]
    page["nextCursor"] = (None if next_index is None else _encode_cursor({
        "sessionId": session.session_id, "channel": session.channel.name,
        "branchId": view.branch_id, "head": view.head,
        "untilCommit": view.until_commit, "nextPhysicalIndex": next_index,
        "conversationId": conversation_id, "kind": "messages"}))
    return {**page, "branchId": view.branch_id, "head": view.head,
            "untilCommit": view.until_commit}


def _encode_cursor(binding) -> str:
    data = json.dumps(binding, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _decode_cursor(session, cursor) -> dict:
    """Decode an unsigned, process-independent cursor and validate its identity."""
    if not isinstance(cursor, str) or _CURSOR_TEXT.fullmatch(cursor) is None:
        raise ServiceError("invalid-cursor")
    try:
        data = base64.b64decode(cursor + "=" * (-len(cursor) % 4),
                                altchars=b"-_", validate=True)
        binding = json.loads(data)
    except (ValueError, UnicodeDecodeError, binascii.Error):
        raise ServiceError("invalid-cursor") from None
    if not isinstance(binding, dict) or set(binding) != _CURSOR_FIELDS:
        raise ServiceError("invalid-cursor")
    if (binding["sessionId"] != session.session_id
            or binding["channel"] != session.channel.name
            or binding["kind"] != "messages"
            or not isinstance(binding["conversationId"], str)
            or not binding["conversationId"]
            or type(binding["untilCommit"]) is not int
            or type(binding["nextPhysicalIndex"]) is not int
            or binding["nextPhysicalIndex"] < 0
            or any(value is not None and (not isinstance(value, str) or not value)
                   for value in (binding["branchId"], binding["head"]))):
        raise ServiceError("invalid-cursor")
    return binding
