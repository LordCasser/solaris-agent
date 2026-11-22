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
from ..core.context.messages import is_interrupt_note, without_interrupt_notes
from ..core.conversation import RECORD_KEY, message_key, read_messages
from ..core.conversation.delegation import lineage
from ..core.model.skill_text import authorize_skill_read, skill_source_names
from ..core.surface.views import bounds, message_page
from ..core.tool import evidence, model_projection
from ..errors import ServiceError
from ..records import call_sources, timeline
from ..util.json_copy import clone

_CURSOR_FIELDS = {"sessionId", "channel", "branchId", "head", "untilCommit",
                  "nextPhysicalIndex", "conversationId", "kind"}
_CURSOR_TEXT = re.compile(r"^[A-Za-z0-9_-]+$")
_P1_REF = re.compile(r"^p1\.[0-9a-f]{64}$")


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
    seqs = operation_seqs(session, index, path, branch_id, upper,
                          {index["nodes"][node]["seq"] for node in path})
    records = session._journal.snapshot(seqs=seqs, until_seq=upper)
    return Snapshot(records, branch_id, head, upper, seqs)


def operation_seqs(session, index, path, branch_id, until_commit, seqs) -> frozenset:
    """Node seqs plus manual-compaction batches owned by this path.

    A non-node batch sits on the node chain. It belongs to the path when the
    last node's branch is the operation's branch, or when the successor node
    was created by that branch. The node's own creating branch is not the
    owner: a rewind from the pre-compaction point must not inherit it.
    """
    found = set(seqs)
    nodes = list(path)
    if not nodes:
        return frozenset(found)
    captured = nodes[-1]
    for key, operation in session._journal.records.items():
        if not isinstance(key, str) or not key.startswith("compaction-op:"):
            continue
        branch = operation.get("branch") if isinstance(operation, dict) else None
        head = branch.get("head") if isinstance(branch, dict) else None
        if (not isinstance(operation, dict) or not isinstance(branch, dict)
                or not isinstance(head, str)):
            raise ServiceError("corrupt-session", 503)
        if head not in nodes:
            continue
        at = nodes.index(head)
        owner = branch_id
        if at + 1 < len(nodes):
            owner = _creator(index, nodes[at + 1], captured)
            if owner is None:
                raise ServiceError("corrupt-session", 503)
        if owner != branch.get("branchId"):
            continue
        for seq, _value in session._journal.versions(key, until_seq=until_commit):
            found.add(seq)
    return frozenset(found)


def _creator(index, node_id, captured_head):
    """Creating branch of one node on the chain truncated at ``captured_head``."""
    shared = timeline.chain(index, captured_head)
    shared_at = {node: position for position, node in enumerate(shared)}
    winner = None
    created = None
    for branch in index["branches"].values():
        end = shared_at.get(branch["head"])
        if end is None:
            covered = timeline.chain(index, branch["head"])
            if node_id not in covered:
                continue
        else:
            covered = shared[:end + 1]
            if node_id not in covered:
                continue
        node = index["nodes"].get(node_id)
        if node is None or branch["createdSeq"] > node["seq"]:
            continue
        if created is None or branch["createdSeq"] > created:
            winner = branch["branchId"]
            created = branch["createdSeq"]
    return winner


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
    # Model history drops the control slot before original↔wire pairing.
    # The public page still reads the physical list, including the note.
    visible = without_interrupt_notes(original)
    messages, compaction = project_messages(
        view.records, visible, conversation_id)
    return Context(view, visible, messages, compaction,
                   lambda: authorize(session, view, conversation_key, original))


def committed_page_producer(records, messages, page, artifact_ref, conversation_id):
    """The persisted producer of one succeeded page, or None for a legacy digest.

    Return the original call and its conversation id. A cross-conversation
    producer requires a matching handoff consumed before the page declaration.
    A `p1.` page with no locator, or a locator whose
    continuation is not that `p1`, is corrupt and is not reread as the earliest
    `owned_refs` owner. A bare digest written before the field returns None so
    the caller keeps that walk.
    """
    if "producerCallRef" not in page:
        if isinstance(artifact_ref, str) and _P1_REF.fullmatch(artifact_ref):
            raise ServiceError("corrupt-session", 503)
        return None
    model_projection.parse_producer_call_ref(
        page.get("producerCallRef"), page.get("callRef"), page.get("name"),
        page.get("status"))
    locator = page["producerCallRef"]
    saved = records.get("call:" + locator)
    if not isinstance(saved, dict) or saved.get("callRef") != locator:
        raise ServiceError("corrupt-session", 503)
    if saved.get("status") != "succeeded":
        raise ServiceError("corrupt-session", 503)
    if not _same_conversation_call(messages, saved):
        loc, call = lineage.page_origin(records, messages, page, artifact_ref, conversation_id)
        return call, loc["conversationId"]
    if isinstance(artifact_ref, str) and _P1_REF.fullmatch(artifact_ref):
        continuation = saved.get("continuation")
        if (not isinstance(continuation, dict)
                or continuation.get("p1") != artifact_ref):
            raise ServiceError("corrupt-session", 503)
        model_projection.parse_continuation(continuation)
    return saved, conversation_id


def _same_conversation_call(messages, call) -> bool:
    """Whether this conversation committed `call` on the selected path."""
    ref = call.get("callRef")
    turn = call.get("turnId")
    name = call.get("name")
    for message in messages:
        if message.get("turnId") != turn:
            continue
        if (message.get("role") == "tool" and message.get("callRef") == ref
                and message.get("name") == name):
            return True
        for entry in message.get("toolCalls") or ():
            if (isinstance(entry, dict) and entry.get("callRef") == ref
                    and entry.get("name") == name):
                return True
    return False


def _earliest_owner(calls, page, artifact_ref):
    """The first earlier call in this walk that exposes one bare digest."""
    for candidate in calls:
        if candidate.get("callRef") == page.get("callRef"):
            return None
        if artifact_ref in evidence.owned_refs(candidate):
            return candidate
    return None


def authorize(session, view, conversation_key, messages) -> None:
    """Recheck the selected conversation's real tool/source closure once.

    Follow message callRefs and actual coordination references inside the same
    snapshot. Neither the full call table nor all declared sources authorize a
    history. Each original call is read with its frozen sources: the set saved
    on that call, otherwise the snapshot's `toolSources`. A name missing from
    the live registry is not an empty grant. Raw covered messages remain the
    source basis after compaction.

    A succeeded `read_artifact` page is not an independent material source.
    Its operation is checked with the sources frozen on that page — dispatch
    saved the producer's set there — and only then is the producer located
    and checked. A refused page never restores the producer snapshot. The
    locator is resolved against every committed call of this conversation on
    the selected path, not the model window. A `p1.` page whose locator is
    missing or is not that producer is `corrupt-session`; a bare digest
    without the field keeps the earliest `owned_refs` owner.
    """
    session._check("read")
    seen = set()

    def walk(current, key, original, original_sources=None) -> None:
        cid = current.records[key]["conversationId"]
        conversations = {
            value["conversationId"]: record_key
            for record_key, value in current.records.items()
            if record_key.startswith("conversation:")
            and isinstance(value, dict)
            and isinstance(value.get("conversationId"), str)}
        ordered = []
        known = set()
        for message in original:
            # The note stays in the physical history. It is not a source.
            if is_interrupt_note(message):
                continue
            refs = [call["callRef"] for call in message.get("toolCalls", ())]
            if message.get("role") == "tool":
                refs.append(message["callRef"])
            for ref in refs:
                if ref in known:
                    continue
                call = current.records.get("call:" + ref)
                if call is None and message.get("role") == "assistant":
                    # Assistant calls commit before interpretation starts.
                    continue
                if (not isinstance(call, dict) or call.get("callRef") != ref
                        or call.get("turnId") != message.get("turnId")):
                    raise ServiceError("corrupt-session", 503)
                known.add(ref)
                ordered.append(call)
        # Hold a page's producer until the page's operation gate passes.
        # Calls without producerCallRef stay on the previous walk.
        deferred = {
            call["producerCallRef"] for call in ordered
            if call.get("name") == "read_artifact"
            and call.get("status") == "succeeded"
            and isinstance(call.get("producerCallRef"), str)
            and call["producerCallRef"]}
        full = None

        def conversation_full():
            nonlocal full
            if full is None:
                full = conversation_messages(session, current, key)
            return full

        def read_original(call, origin, sources):
            if call["callRef"] in seen:
                return
            if origin == cid:
                authorize_call(call, True, sources)
                return
            origin_key = lineage.conversation_key(current.records, origin)
            receipts = [msg for msg in conversation_messages(session, current, origin_key)
                        if msg.get("role") == "tool" and msg.get("callRef") == call["callRef"]]
            if len(receipts) != 1:
                raise lineage.corrupt()
            walk(current, origin_key, receipts, sources)

        def authorize_call(call, from_page=False, gate_sources=None) -> None:
            ref = call.get("callRef")
            if not isinstance(ref, str) or not ref:
                raise ServiceError("corrupt-session", 503)
            if ref in seen:
                return
            if not from_page and ref in deferred:
                return
            seen.add(ref)
            if call.get("prepared") is None and "evidence" not in call:
                # A parse rejection carries no prepared resource or result.
                return
            if from_page:
                # The page gate's callback may have closed or replaced this
                # call. Re-read the captured id before opening its snapshot.
                call = current.records.get("call:" + ref)
                if (not isinstance(call, dict) or call.get("callRef") != ref):
                    raise ServiceError("corrupt-session", 503)
            prepared = _prepared(session, call)
            sources = (list(gate_sources) if gate_sources is not None
                       else _frozen_sources(current.records, call))
            session._check_tool(
                "read", {"name": call["name"], "arguments": clone(prepared)},
                sources=sources)
            if (call.get("name") == "read_artifact"
                    and call.get("status") == "succeeded"):
                if (not isinstance(prepared, dict)
                        or not isinstance(prepared.get("artifactRef"), str)):
                    raise ServiceError("corrupt-session", 503)
                artifact_ref = prepared["artifactRef"]
                located = committed_page_producer(
                    current.records, conversation_full(), call, artifact_ref,
                    cid)
                source, origin = (located if located is not None else
                                  (_earliest_owner(ordered, call, artifact_ref), cid))
                if source is None:
                    raise ServiceError("artifact-not-found", 503)
                relay = (sources if call.get("producerCallRef")
                         == source.get("callRef") else None)
                read_original(source, origin, relay)
            if (call.get("name") == "recall"
                    and isinstance(call.get("recallRequestRef"), str)):
                # The receipt's own sources are not the closure. Every
                # candidate the auxiliary request saw, cited or not, is read
                # again from the same commit.
                from ..core.model.skill_text import authorize_request_read
                from ..core.recall.recall import recall_candidate_messages
                candidates = recall_candidate_messages(
                    current.records, conversation_full(), ref,
                    call["recallRequestRef"])
                for candidate in candidates:
                    nested_ref = candidate.get("callRef")
                    if (candidate.get("role") == "tool"
                            and isinstance(nested_ref, str)
                            and nested_ref != ref):
                        nested = current.records.get("call:" + nested_ref)
                        if (not isinstance(nested, dict)
                                or nested.get("callRef") != nested_ref):
                            raise ServiceError("corrupt-session", 503)
                        authorize_call(nested)
                    elif (candidate.get("role") == "assistant"
                          and isinstance(candidate.get("responseRef"), str)):
                        producing = current.records.get(
                            "request:" + candidate["responseRef"])
                        if not isinstance(producing, dict):
                            raise ServiceError("corrupt-session", 503)
                        authorize_request_read(session, producing)
            for child_view, child_key, child_messages in _target_messages(
                    session, current, call, prepared, conversations):
                walk(child_view, child_key, child_messages)

        for call in ordered:
            authorize_call(call, gate_sources=original_sources)

        catalog_sources = []
        for message in original:
            if is_interrupt_note(message):
                continue
            for loc, producer in lineage.consumed(current.records, message, cid):
                read_original(producer, loc["conversationId"], loc["sources"])
            if (message.get("role") == "assistant"
                    and isinstance(message.get("responseRef"), str)):
                request = current.records.get("request:" + message["responseRef"])
                if isinstance(request, dict):
                    for source in skill_source_names(request.get("catalogSkills")):
                        if source not in catalog_sources:
                            catalog_sources.append(source)
        if catalog_sources:
            authorize_skill_read(session, catalog_sources)

    walk(view, conversation_key, messages)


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


def _target_messages(session, view, call, prepared, conversations) -> list:
    """Expand only material the original coordination result actually used.

    Each item is the snapshot, conversation key and message list the nested
    walk authorizes. An ask uses the snapshot frozen on its request; observe
    stays on the caller's selected path.
    """
    if "evidence" not in call:
        return []
    name = call["name"]
    if name == "conversation_observe":
        value = model_projection.value(
            call["evidence"], evidence.artifacts_dir(session))
        found = []
        for item in value["items"]:
            key = conversations.get(item["conversationId"])
            if key is None:
                raise ServiceError("corrupt-session", 503)
            history = conversation_messages(session, view, key)
            found.append((view, key, _observed_receipts(history, item)))
        return found
    if (name == "conversation_message" and isinstance(prepared, dict)
            and prepared.get("mode") == "ask"):
        key = conversations.get(prepared["conversationId"])
        if key is None:
            raise ServiceError("corrupt-session", 503)
        _, request = _ask_request(view.records, call)
        prepared_view = _ask_snapshot(session, view, request)
        original = conversation_messages(session, prepared_view, key)
        frozen = request.get("messages")
        if (not isinstance(frozen, list) or len(frozen) < 3
                or frozen[-1] != {"role": "user", "content": prepared["content"]}
                or frozen[-2].get("role") != "system"):
            raise ServiceError("corrupt-session", 503)
        return [(prepared_view, key, source_messages(
            prepared_view.records, original, frozen[:-2],
            prepared["conversationId"]))]
    # create returns identity and supervision bounds, not future child text.
    return []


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
    found = lineage.ask_request(records, call)
    if found is None:
        raise ServiceError("corrupt-session", 503)
    return found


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
