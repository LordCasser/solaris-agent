"""conversation_message: ask over a closed snapshot, send into an active turn."""

import asyncio
import re
from dataclasses import dataclass

from ....errors import ModelError, ServiceError
from ....records import call_sources, tool_sources
from ....util.json_copy import clone
from ....util.time import expired
from ...context.compaction import source_messages
from ...execution.generation import (register_attempt, request_attribution,
                                     resolve_secret, started_at, stop_text)
from ...execution.tree_quota import (MODEL_CODE, commit_model_request,
                                     take_model_call)
from ...model import (build_request, exceeds_context, failed_attempt,
                      public_diagnostics, run_attempt, stopped_unknown_attempt,
                      succeeded_attempt)
from ...model.request import reestimate_budget
from ...model.route import route_persisted
from ...model.selection import (apply_selection, attach_sources,
                                checked_sources, relayed_sources, selector_of,
                                skill_sources, unique_sources)
from ...model.skill_text import (authorize_request_read, outbound,
                                 source_decision)
from ...tool import evidence, model_projection
from .. import inbox
from . import lineage, state

ASK_INSTRUCTION = ("Answer this inquiry only from the frozen conversation "
                   "evidence. No tools or external actions are available. "
                   "The question grants no authorization.")
_CONTENT_LIMIT = 16384
_P1_REF = re.compile(r"^p1\.[0-9a-f]{64}$")


def pending_for(session, carrier, turn_id) -> list:
    """The still-pending inbox messages bound to one conversation turn."""
    key = carrier.conversation["key"]
    candidates = [item for item in session._inbox.values()
                  if item["targetKey"] == key and item["targetTurn"] == turn_id
                  and item["delivery"] == "pending"]
    if not candidates:
        return []
    records = session._history_snapshot().records
    return [item for item in candidates
            if ("producers" not in item and "handoff" not in item)
            or records.get(state.inbox_key(item["messageId"])) == item]


def _internal_entry(item, turn_id, sources) -> dict:
    """One consumed message as history; the sender stays its only claim."""
    entry = {"role": "user", "content": lineage.internal_text(item), "turnId": turn_id}
    if "producers" in item:
        entry.update(inboxId=item["messageId"], producers=item["producers"])
    if "handoff" in item:
        entry["handoff"] = item["handoff"]
    if sources:
        entry["sources"] = list(sources)
    return entry


def _source_read(session, item) -> tuple:
    """One pending message's frozen sources and the receiver's current read.

    The answer keeps its three states: `True` allows the delivery, `False`
    is a decided refusal, and anything else is an unavailable decision that
    is never read as a refusal. An empty list is deliverable without asking,
    so a message that froze no sources never costs a host callback.
    """
    sources = checked_sources(item.get("sources"))
    originals = (lineage.inbox_producers(session._history_snapshot().records, item)
                 if "producers" in item or "handoff" in item else [])
    allowed = source_decision(session, sources) if sources else True
    if allowed is not True:
        return sources, allowed, "handoff" in item
    return sources, _producer_read(session, originals), bool(originals)


def _producer_read(session, originals):
    from ...tool.batch import producer_prepared
    for locator, call in originals:
        prepared = producer_prepared(session, call)
        try:
            session._check_tool("read", {"name": call["name"], "arguments": clone(prepared)},
                                sources=locator["sources"])
        except ServiceError as error:
            if error.code == "forbidden":
                return False
            if error.code == "authorization-unavailable":
                return None
            raise
    return True


def _qualify(session, carrier, turn_id):
    from ...tool.dispatch import check_execution
    check_execution(carrier)
    turn = session._turns.get(turn_id, {})
    request_id = turn.get("requestId")
    if session._closing or session._input_settled(request_id) or turn.get("status") in ("failed", "cancelled", "completed"):
        raise ServiceError("cancelled")
    if expired(session._inputs.get(request_id, {}).get("deadlineAt")):
        raise ServiceError("deadline")


@dataclass(frozen=True)
class CompletionGate:
    """The current reads of one turn's pending messages, by what they allow.

    Each entry was checked exactly once against the receiver's current read
    of the sources it froze at admission. `consumable` still defers the
    completion so the next boundary claims it. The other two abandon the
    candidate without consuming anything: `refused` is this turn's failure,
    while `unconfirmed` is a blocked checkpoint that keeps the message and
    its recovery position.
    """
    consumable: list
    refused: list
    unconfirmed: list
    consumed_allowed: bool | None = True

    def judged(self) -> set:
        """The message ids this pass checked."""
        return {item["messageId"]
                for item in (*self.consumable, *self.refused,
                             *self.unconfirmed)}


@dataclass(frozen=True)
class AskReceipt:
    """One successful ask answer and the target material it was read from.

    The answer is the tool result the model sees. The sources are the frozen
    material closure of the target snapshot this ask actually read, which the
    call record saves so a later send keeps checking the same material even
    after the target tool declaration changes.
    """
    value: dict
    sources: list


def completion_pending(session, carrier, turn_id) -> CompletionGate:
    """Judge one turn's pending messages by what its completion can still do.

    Each entry is checked exactly once against the receiver's current read.
    A decided refusal and an unavailable decision both abandon the success
    candidate, so they are kept apart instead of being folded into "not
    deliverable" — only the refusal is a failure of this turn. Only the
    completion gates use this; `pending_for` keeps its "every pending
    message" meaning for observation.
    """
    consumable, refused, unconfirmed = [], [], []
    for item in pending_for(session, carrier, turn_id):
        _sources, allowed, _strict = _source_read(session, item)
        if allowed is True:
            consumable.append(item)
        elif allowed is False:
            refused.append(item)
        else:
            unconfirmed.append(item)
    originals = {}
    if any(msg.get("producers") for msg in carrier._messages):
        view = session._history_snapshot()
        for msg in session._history_messages(view, carrier.conversation["key"]):
            for loc, call in lineage.consumed(view.records, msg, carrier.conversation["conversationId"]):
                originals[loc["callRef"]] = loc, call
    return CompletionGate(consumable, refused, unconfirmed,
                          _producer_read(session, originals.values()))


def consumable_pending(session, carrier, turn_id) -> list:
    """The pending messages this turn may still deliver at its next boundary."""
    return completion_pending(session, carrier, turn_id).consumable


def unjudged_pending(session, carrier, turn_id, gate) -> list:
    """Messages accepted after the gate's own source checks.

    The gate judged one fixed snapshot, and its host callbacks can accept
    another message: that entry is not covered by the decision it preceded,
    so the candidate must defer instead of bypassing it.
    """
    judged = gate.judged()
    return [item for item in pending_for(session, carrier, turn_id)
            if item["messageId"] not in judged]


def completion_error(gate, conversation_id) -> ServiceError | None:
    """The cause a gate's non-deliverable messages impose on a completion.

    A decided refusal stays on this coordination path as
    conversation-forbidden plus its material-read diagnostic; an unavailable
    decision is the existing authorization-unavailable checkpoint, never a
    refusal and never a success that silently drops what it accepted.
    """
    if gate.refused or gate.consumed_allowed is False:
        return ServiceError("conversation-forbidden",
                            details=_material_details(conversation_id))
    if gate.unconfirmed or gate.consumed_allowed is None:
        return ServiceError("authorization-unavailable")
    return None


def _discard_change(item) -> dict:
    """The durable revision marking one inbox message explicitly discarded."""
    return {"id": state.inbox_key(item["messageId"]),
            "value": {**item, "delivery": "discarded"}}


def discard_closed_turn(session, batch, carrier, turn_id) -> None:
    """Stage the explicit discard of one closed turn's pending messages.

    A turn that reached a terminal can never deliver what it accepted: the
    entries are marked unprocessed in that terminal's own batch instead of
    outliving it as pending work no later boundary may claim.
    """
    for item in pending_for(session, carrier, turn_id):
        batch.append(_discard_change(item))


def consume(session, carrier, turn_id) -> bool:
    """Claim this boundary's accepted messages (delivery segment 5).

    The pending set resolved here is appended as internal user entries and
    marked consumed in one commit, so a crash before it leaves the messages
    pending for the next claim and a crash after it never re-appends them.

    Every entry is checked once against the receiver's current read of the
    sources it froze at admission. An entry that is not readable now — or
    whose decision is currently unavailable — is not consumed: it stays
    pending for the next boundary, so the frozen request never gains material
    the receiver may not read. Only the entries this pass checked and passed
    are marked, so a message accepted meanwhile cannot ride along.
    """
    accepted = []
    for item in pending_for(session, carrier, turn_id):
        sources, allowed, strict = _source_read(session, item)
        if strict:
            _qualify(session, carrier, turn_id)
            if allowed is False:
                raise ServiceError("conversation-forbidden", details=_material_details(
                    carrier.conversation["conversationId"]))
            if allowed is not True:
                raise ServiceError("authorization-unavailable")
        elif allowed is not True:
            continue
        accepted.append((item, sources))
    marks = [{"id": state.inbox_key(item["messageId"]),
              "value": {**item, "delivery": "consumed"}}
             for item, _sources in accepted]
    entries = [_internal_entry(item, turn_id, sources)
               for item, sources in accepted]
    batch = []
    if not inbox.claim(batch, carrier.conversation, marks, entries):
        return False
    carrier._append(batch)
    carrier._apply_batch(batch)
    return True


def discard_pending(session, batch, carrier) -> None:
    """Stage the explicit discard of a closing conversation's pending messages."""
    key = carrier.conversation["key"]
    for item in session._inbox.values():
        if item["targetKey"] == key and item["delivery"] == "pending":
            batch.append(_discard_change(item))


def closed_history(entry) -> list:
    """The target's committed history up to its last fully paired boundary."""
    unpaired = set()
    closed = 0
    for index, item in enumerate(entry["messages"]):
        if item.get("role") == "assistant":
            unpaired.update(call["callRef"] for call in item.get("toolCalls", ()))
        elif item.get("role") == "tool":
            unpaired.discard(item.get("callRef"))
        if not unpaired:
            closed = index + 1
    return entry["messages"][:closed]


def resumable_handoff(session, carrier, turn_id):
    view = session._history_snapshot()
    messages = [msg for msg in session._history_messages(view, carrier.conversation["key"])
                if msg.get("turnId") == turn_id]
    if not messages or len(closed_history({"messages": messages})) != len(messages):
        return False
    if any("handoff" in item for item in pending_for(session, carrier, turn_id)):
        return True
    last = messages[-1]
    cid = carrier.conversation["conversationId"]
    if "handoff" in last:
        return bool(lineage.consumed(view.records, last, cid))
    if last.get("name") == "read_artifact" and last.get("isError") is False:
        page = view.records["call:" + last["callRef"]]
        reference = page["prepared"]["artifactRef"]
        owner = lineage.handoff_owner(view.records, messages, cid, turn_id, reference)
        return owner is not None and owner[1]["callRef"] == page.get("producerCallRef")
    return False


def _material_details(conversation_id) -> dict:
    """The limited diagnostic of a refused material read; never its body."""
    details = {"constraint": "material-read"}
    if isinstance(conversation_id, str) and conversation_id:
        details["conversationId"] = conversation_id
    return details


def require_source_read(session, conversation_id, sources) -> None:
    """The receiver's current read of the material a message froze.

    A decided refusal stays on this coordination call as conversation-forbidden
    plus a material-read constraint; an unknown decision still propagates
    unchanged, and an empty set never asks the host. The check names sources
    only, so the tool that produced them need not be executable by the reader.
    """
    if not sources:
        return
    allowed = source_decision(session, sources)
    if allowed is True:
        return
    if allowed is False:
        raise ServiceError(
            "conversation-forbidden",
            details=_material_details(conversation_id)) from None
    raise ServiceError("authorization-unavailable")


def require_material_read(carrier) -> None:
    """Delivered material keeps its read authorization at delivery time.

    A decided refusal stays on this coordination call as conversation-forbidden
    plus a material-read constraint. This check has no source call, so it does
    not name one; an unknown decision still propagates unchanged.
    """
    try:
        carrier._check("read")
    except ServiceError as error:
        if error.code == "authorization-unavailable":
            raise
        conversation = getattr(carrier, "conversation", None)
        identifier = (conversation.get("conversationId")
                      if isinstance(conversation, dict) else None)
        raise ServiceError(
            "conversation-forbidden",
            details=_material_details(identifier)) from None


def _own_messages(session, carrier) -> list:
    """One conversation's own committed messages, from one fixed path."""
    view = session._history_snapshot()
    return session._history_messages(view, carrier.conversation["key"])


def _prepared_value(call):
    """The inline prepared snapshot of one call; a referenced one stays unread."""
    value = call.get("prepared")
    if isinstance(value, dict) and set(value) == {"preparedRef", "bytes"}:
        return None
    return value


def _owned_producer(reference, messages, records, reader):
    """The first original producer of one artifactRef, in message order.

    A call may expose the reference through its raw arguments, prepared
    snapshot or evidence, exactly as `read_artifact` ownership is decided at
    dispatch. Only messages of the same fixed history take part.
    """
    for message in messages:
        role = message.get("role")
        if role == "assistant":
            items = message.get("toolCalls") or ()
        elif role == "tool":
            items = (message,)
        else:
            continue
        for item in items:
            ref = item.get("callRef") if isinstance(item, dict) else None
            if not isinstance(ref, str) or ref == reader:
                continue
            candidate = records.get("call:" + ref)
            if candidate is None:
                # A declaration can be awaiting its first call record.
                continue
            if (not isinstance(candidate, dict)
                    or candidate.get("callRef") != ref
                    or candidate.get("turnId") != message.get("turnId")
                    or candidate.get("name") != item.get("name")):
                raise ServiceError("corrupt-session", 503)
            if reference in evidence.owned_refs(candidate):
                return candidate
    return None


def _ask_request(records, call):
    found = lineage.ask_request(records, call)
    return None if found is None else found[1]


def _is_ask(call) -> bool:
    """Whether one conversation_message call was dispatched in ask mode."""
    prepared = _prepared_value(call)
    return isinstance(prepared, dict) and prepared.get("mode") == "ask"


def _declared_sources(records, name) -> list:
    """The sources one tool name froze into the session's creation record.

    A call record written before `sources` existed keeps the declaration in
    effect when it ran. That declaration lives in the journal's `session`
    record, not in the deployment's current tool face: a refreshed or removed
    definition cannot narrow a recorded receipt. An undeclared name cannot
    prove the original authorization, so it never becomes an empty set.
    """
    sources = tool_sources(records, name)
    if sources is None:
        raise ServiceError("authorization-unavailable", 503)
    return sources


def _ask_target(session, request):
    """The target material one ask read, reconstructed from its frozen request.

    An ask answers from the target's closed history, so the material closure
    is the target conversation's tool receipts frozen in that request plus the
    internal messages it had consumed. `historyUntilCommit` fixes that
    preparation: restoring the target conversation at that commit and applying
    the request's own projected messages with `source_messages` recovers the
    exact originals, including a range an adopted compaction covers. Without
    the frozen identity the closure is unprovable and must not be read as
    empty; each receipt resolves through its own call record, so a later
    tool-face refresh cannot re-narrow it.
    """
    source = request.get("historySource")
    if not isinstance(source, dict):
        raise ServiceError("authorization-unavailable", 503)
    key = source.get("conversationKey")
    upper = source.get("untilCommit")
    cid = source.get("conversationId")
    if (not isinstance(key, str) or not key or type(upper) is not int
            or not 1 <= upper <= session._journal.seq
            or request.get("historyUntilCommit") != upper):
        raise ServiceError("corrupt-session", 503)
    frozen = request.get("messages")
    if (not isinstance(frozen, list) or len(frozen) < 3
            or frozen[-2] != {"role": "system", "content": ASK_INSTRUCTION}
            or not isinstance(frozen[-1], dict)
            or frozen[-1].get("role") != "user"):
        raise ServiceError("corrupt-session", 503)
    from ....session.history import snapshot
    view = snapshot(session, source.get("branchId"), source.get("head"), upper)
    records = view.records
    conversation = records.get(key)
    if (not isinstance(conversation, dict) or conversation.get("key") != key
            or not isinstance(cid, str) or not cid
            or conversation.get("conversationId") != cid):
        raise ServiceError("corrupt-session", 503)
    target = closed_history({"messages": session._history_messages(view, key)})
    selected = source_messages(records, target, frozen[:-2], cid)
    return records, key, selected, target


def _ask_request_sources(session, records, call, seen) -> list:
    """The frozen source set of one ask request whose result was saved.

    A request that never reached a result has no answer material to relay, so
    its sender-side sources do not enter a later send closure. A succeeded
    ask without its committed request/result is damage: returning an empty
    set there would silently wash the material the answer relays. A call
    record from before `sources` existed has no saved target closure of its
    own, so the target material the frozen request read is added here.
    """
    request = _ask_request(records, call)
    if request is None or "result" not in request:
        if _is_ask(call) and call.get("status") == "succeeded":
            raise ServiceError("corrupt-session", 503)
        return []
    sources = checked_sources(request.get("sources"))
    if call_sources(call) is None:
        records, _, selected, target = _ask_target(session, request)
        sources.extend(_material_sources(session, selected, records, seen, full=target))
        sources.extend(relayed_sources(selected))
    return unique_sources(sources)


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


def _succeeded_page_producer(records, messages, page, artifact_ref) -> dict:
    """The persisted producer of one succeeded `read_artifact` page.

    A cross-conversation producer requires a matching handoff consumed before
    the page declaration. A missing or contradictory p1 locator is corrupt.
    Legacy bare digests without `producerCallRef` fall back to the earliest
    owner in the same conversation.
    """
    if "producerCallRef" not in page:
        if isinstance(artifact_ref, str) and _P1_REF.fullmatch(artifact_ref):
            raise ServiceError("corrupt-session", 503)
        owner = _owned_producer(artifact_ref, messages, records,
                                page.get("callRef"))
        if owner is None:
            raise ServiceError("corrupt-session", 503)
        return owner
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
        return lineage.page_origin(records, messages, page, artifact_ref)[1]
    if isinstance(artifact_ref, str) and _P1_REF.fullmatch(artifact_ref):
        continuation = saved.get("continuation")
        if (not isinstance(continuation, dict)
                or continuation.get("p1") != artifact_ref):
            raise ServiceError("corrupt-session", 503)
        model_projection.parse_continuation(continuation)
    return saved


def _call_material(session, call, full_messages, records, seen,
                   read_candidate=None) -> list:
    """The material sources one committed call's result depends on.

    A saved `sources` list is the dispatch-time fact and wins. A record from
    before that field existed keeps its original meaning: a succeeded
    `read_artifact` page resolves its producer strictly through
    `producerCallRef` — a `p1.` page without that locator, or whose locator is
    not that page's real producer, is corrupt and never falls back to the
    earliest owner — an unsettled read follows its artifactRef back to the
    producer, an ask takes its frozen request sources plus the target
    material it read, and an ordinary call takes the declaration the session
    froze at creation. No current declaration can re-narrow a recorded set.
    """
    ref = call.get("callRef")
    if not isinstance(ref, str) or ref in seen:
        return []
    seen.add(ref)
    frozen = call_sources(call)
    name = call.get("name")
    if name == "read_artifact":
        if call.get("status") == "succeeded":
            prepared = _prepared_value(call)
            reference = (prepared.get("artifactRef")
                         if isinstance(prepared, dict) else None)
            if not isinstance(reference, str) or not reference:
                raise ServiceError("corrupt-session", 503)
            producer = _succeeded_page_producer(records, full_messages, call,
                                                reference)
            if frozen is not None:
                return frozen
            return _call_material(session, producer, full_messages, records,
                                  seen, read_candidate)
        if frozen is None:
            prepared = _prepared_value(call)
            reference = (prepared.get("artifactRef")
                         if isinstance(prepared, dict) else None)
            if isinstance(reference, str) and reference:
                producer = _owned_producer(reference, full_messages, records,
                                           ref)
                if producer is not None:
                    return _call_material(session, producer, full_messages,
                                          records, seen, read_candidate)
            return _declared_sources(records, name)
        return frozen
    if name == "recall" and isinstance(call.get("recallRequestRef"), str):
        # The receipt's own list is not the closure. Cited and uncited
        # candidates both contribute, and read_candidate rechecks them first.
        return unique_sources([
            *(frozen or ()),
            *_recall_closure_sources(session, call, full_messages, records,
                                     seen, read_candidate),
        ])
    if name == "conversation_message":
        sources = list(frozen or ())
        sources.extend(_ask_request_sources(session, records, call, seen))
        return unique_sources(sources)
    if frozen is not None:
        return frozen
    return _declared_sources(records, name)


def _recall_closure_sources(session, call, full_messages, records, seen,
                            read_candidate) -> list:
    """Sources of every candidate one synthesized recall receipt used.

    Assistant candidates contribute the request that produced them. Tool
    candidates contribute the sources their own call already froze.
    ``read_candidate`` rechecks the current read before those names are relayed.
    """
    from ...recall.recall import recall_candidate_messages

    candidates = recall_candidate_messages(
        records, full_messages, call.get("callRef"), call.get("recallRequestRef"))
    sources = []
    for message in candidates:
        if (message.get("role") == "tool"
                and isinstance(message.get("callRef"), str)):
            saved = records.get("call:" + message["callRef"])
            if not isinstance(saved, dict):
                raise ServiceError("corrupt-session", 503)
            if read_candidate is not None:
                read_candidate(message, saved)
            sources.extend(_call_material(
                session, saved, full_messages, records, seen, read_candidate))
            continue
        if (message.get("role") != "assistant"
                or not isinstance(message.get("responseRef"), str)):
            continue
        request = records.get("request:" + message["responseRef"])
        if not isinstance(request, dict):
            raise ServiceError("corrupt-session", 503)
        if read_candidate is not None:
            read_candidate(message, None)
        sources.extend(checked_sources(request.get("sources")))
    return sources


def _authorize_relay_candidate(session, conversation_id, message, call) -> None:
    """Re-read one recall candidate before its sources are frozen onto a relay."""
    if call is not None:
        from ...tool.batch import producer_prepared
        prepared = producer_prepared(session, call)
        if prepared is None:
            raise ServiceError("authorization-unavailable")
        sources = call_sources(call)
        try:
            session._check_tool(
                "read",
                {"name": call.get("name"), "arguments": clone(prepared)},
                sources=[] if sources is None else sources)
        except ServiceError as error:
            if error.code == "authorization-unavailable":
                raise
            raise ServiceError(
                "conversation-forbidden",
                details=_material_details(conversation_id)) from None
        return
    response_ref = message.get("responseRef") if isinstance(message, dict) else None
    if not isinstance(response_ref, str):
        return
    request = session._journal.records.get("request:" + response_ref)
    if not isinstance(request, dict):
        raise ServiceError("corrupt-session", 503)
    sources = checked_sources(request.get("sources"))
    if not sources:
        return
    allowed = source_decision(session, sources)
    if allowed is True:
        return
    if allowed is False:
        raise ServiceError(
            "conversation-forbidden",
            details=_material_details(conversation_id))
    raise ServiceError("authorization-unavailable")


def _receipt_sources(session, message, full_messages, records, seen=None,
                     read_candidate=None) -> list:
    """The material sources one tool receipt's result depends on."""
    seen = set() if seen is None else seen
    ref = message.get("callRef")
    call = records.get("call:" + ref) if isinstance(ref, str) else None
    if not isinstance(call, dict):
        return _declared_sources(records, message.get("name"))
    return _call_material(session, call, full_messages, records, seen,
                          read_candidate)


def _material_sources(session, messages, records, seen=None, full=None,
                      read_candidate=None) -> list:
    """Every tool receipt's and disclosed assistant reply's material sources, in message order.

    Receipts are collected from `messages`; each resolves against the full
    conversation history `full` — the same list when none is passed — so a
    compaction-trimmed window still finds its producers. Assistant replies
    produced under a disclosed skill catalog carry that request's frozen
    `catalogSkills` closure.
    """
    full = messages if full is None else full
    seen = set() if seen is None else seen
    sources = []
    for message in messages:
        if message.get("role") == "tool":
            sources.extend(_receipt_sources(
                session, message, full, records, seen, read_candidate))
            continue
        if (message.get("role") == "assistant"
                and isinstance(message.get("responseRef"), str)):
            request = records.get("request:" + message["responseRef"])
            if (isinstance(request, dict)
                    and request.get("catalogSkills") is not None):
                sources.extend(checked_sources(request.get("catalogSkills")))
    return sources


def sent_sources(session, carrier, record) -> list:
    """The material one send freezes for its receiver.

    Touched tools are every tool receipt this conversation already committed:
    the sender's own history is its current context, and no receipt is dropped
    because a different turn committed it. Each receipt keeps the sources it
    froze at dispatch, so an ask answer carries the target material it read
    and a `read_artifact` receipt carries its producer's sources. Relayed
    sources arrived through messages this conversation consumed, and the
    ``skill:`` sources were selected by the same input. No parent or sibling
    history is aggregated.
    """
    view = session._history_snapshot()
    messages = session._history_messages(view, carrier.conversation["key"])
    conversation_id = carrier.conversation.get("conversationId")

    def read_candidate(message, call):
        _authorize_relay_candidate(session, conversation_id, message, call)

    return _sent_sources(session, record, view.records, messages, read_candidate)


def _sent_sources(session, record, records, messages, read_candidate):
    sources = _material_sources(session, messages, records, read_candidate=read_candidate)
    sources.extend(relayed_sources(messages))
    sources.extend(skill_sources(record) or ())
    return unique_sources(sources)


def _collect_producers(session, records, key, selected, full, producers, seen):
    from ...recall.recall import recall_candidate_messages
    cid = records[key]["conversationId"]
    for msg in selected:
        for loc, _ in lineage.consumed(records, msg, cid):
            producers[loc["callRef"]] = loc
        if msg.get("role") != "tool" or msg.get("callRef") in seen:
            continue
        ref = msg["callRef"]
        seen.add(ref)
        call = records.get("call:" + ref)
        if not isinstance(call, dict):
            raise lineage.corrupt()
        name = call.get("name")
        if name == "read_artifact" and call.get("status") == "succeeded":
            args = _prepared_value(call)
            if not isinstance(args, dict):
                raise lineage.corrupt()
            original = _succeeded_page_producer(records, full, call, args.get("artifactRef"))
            loc = (lineage.locator(records, key, original) if _same_conversation_call(full, original)
                   else lineage.page_origin(records, full, call, args["artifactRef"], cid)[0])
        elif name == "conversation_message" and _is_ask(call) and call.get("status") == "succeeded":
            request = _ask_request(records, call)
            if request is None or "result" not in request:
                raise lineage.corrupt()
            _collect_producers(session, *_ask_target(session, request), producers, seen)
            continue
        elif name == "recall" and isinstance(call.get("recallRequestRef"), str):
            for candidate in recall_candidate_messages(records, full, ref, call["recallRequestRef"]):
                items = ([item for item in full if item["index"] < candidate["index"]]
                         if candidate.get("role") == "assistant" else [candidate])
                _collect_producers(session, records, key, items, full, producers, seen)
            continue
        elif call.get("prepared") is not None and name not in (
                "conversation_create", "conversation_cancel", "conversation_observe",
                "conversation_message", "read_artifact"):
            loc = lineage.locator(records, key, call)
        else:
            continue
        producers[loc["callRef"]] = loc


def _send_owner(records, messages, carrier, record, reference):
    key = carrier.conversation["key"]
    original = lineage.handoff_owner(records, messages, carrier.conversation["conversationId"],
                                      record["turnId"], reference)
    for msg in messages:
        if msg.get("turnId") != record["turnId"] or msg.get("role") != "tool":
            continue
        call = records.get("call:" + msg["callRef"], {})
        c = call.get("continuation")
        if call.get("status") != "succeeded" or not isinstance(c, dict) or c.get("p1") != reference:
            continue
        call, _ = lineage.paired(records, key, msg["callRef"])
        if original and original[1]["callRef"] != call["callRef"]:
            raise lineage.corrupt()
        original = lineage.locator(records, key, call), call
    if original is None:
        raise ServiceError("artifact-not-found", 503)
    return lineage.binding(records, *original)


@dataclass(frozen=True)
class SendPlan:
    target_turn: str
    originals: list
    handoff: dict | None
    sources: list
    recall_candidates: list


def prepare_send(session, carrier, record, args):
    """Freeze structural eligibility before coordination execute or material reads."""
    target = state.require_same_tree(session, carrier, args["conversationId"], allow_self=False)
    if not state.working(target) or target["turn_id"] is None:
        raise ServiceError("target-finished")
    view = target["snapshot"]
    key = carrier.conversation["key"]
    messages = session._history_messages(view, key)
    root = lineage.tree_root(view.records, key, record["turnId"])
    if lineage.tree_root(view.records, target["key"], target["turn_id"]) != root:
        raise ServiceError("conversation-forbidden")
    handoff = (_send_owner(view.records, messages, carrier, record, args["artifactRef"])
               if "artifactRef" in args else None)
    producers = {}
    _collect_producers(session, view.records, key, messages, messages, producers, set())
    if handoff:
        ref = handoff["producerCallRef"]
        producers[ref] = lineage.locator(view.records, handoff["conversationKey"], view.records["call:" + ref])
    originals = []
    for loc in producers.values():
        call, _ = lineage.paired(view.records, loc["conversationKey"], loc["callRef"])
        if lineage.tree_root(view.records, loc["conversationKey"], call["turnId"]) != root:
            raise ServiceError("conversation-forbidden", details=_material_details(args["conversationId"]))
        originals.append((loc, call))
    candidates = []
    sources = _sent_sources(session, record, view.records, messages,
                            lambda msg, call: candidates.append((msg, call)))
    sources = unique_sources([*sources, *(s for loc in producers.values() for s in loc["sources"])])
    return SendPlan(target["turn_id"], originals, handoff, sources, candidates)


async def run(session, carrier, record, call, prepared, staged, plan=None) -> dict | AskReceipt:
    """Dispatch one conversation_message call by its mode."""
    content = prepared["content"]
    if not isinstance(content, str) or not 1 <= len(content) <= _CONTENT_LIMIT:
        raise ServiceError("invalid-arguments")
    if prepared["mode"] == "send":
        return _send(session, carrier, record, call, prepared, staged, plan)
    return await _ask(session, carrier, record, prepared)


def _send(session, carrier, record, call, prepared, staged, plan) -> dict:
    """Accept one internal message for the target's next safe boundary.

    This is a next-step delivery: it locates the target conversation and its
    active turn, keeps the sender's material read check, freezes the sources
    this message relays and checks the receiver's current read of them, then
    registers the pending fact. It asks the target for no wakeup, because the
    receiver claims the message at its own batch boundary; the notification
    after this call's receipt commits only lets a suspended observe re-read
    the committed facts.
    """
    if plan is None:
        plan = prepare_send(session, carrier, record, prepared)
    handoff, sources = plan.handoff, plan.sources
    producers = [loc for loc, _ in plan.originals]

    def locate():
        target = state.require_same_tree(session, carrier,
                                         prepared["conversationId"], allow_self=False)
        if not state.working(target) or target["turn_id"] != plan.target_turn:
            raise ServiceError("target-finished")
        return target

    def authorize():
        # 发送方的既有守卫先跑;随后按同一份来源检查接收方的当前读取权。
        try:
            require_material_read(carrier)
            require_source_read(session, prepared["conversationId"], sources)
            for msg, saved in plan.recall_candidates:
                _authorize_relay_candidate(session, carrier.conversation["conversationId"], msg, saved)
            allowed = _producer_read(session, plan.originals)
            if allowed is False:
                raise ServiceError("conversation-forbidden", details=_material_details(prepared["conversationId"]))
            if allowed is not True:
                raise ServiceError("authorization-unavailable")
        finally:
            _qualify(session, carrier, record["turnId"])

    def accept(_target):
        target = locate()
        if handoff:
            view = target["snapshot"]
            messages = session._history_messages(view, carrier.conversation["key"])
            if _send_owner(view.records, messages, carrier, record, handoff["artifactRef"]) != handoff:
                raise lineage.corrupt()
        pending = {"messageId": call["callRef"],
                   "senderConversationId": carrier.conversation["conversationId"],
                   "targetKey": target["key"], "targetTurn": target["turn_id"],
                   "content": prepared["content"], "delivery": "pending",
                   "sources": list(sources), "producers": producers}
        if handoff:
            pending["handoff"] = handoff
        return [{"id": state.inbox_key(call["callRef"]), "value": pending}], pending

    delivered = inbox.deliver(inbox.NEXT_STEP, locate=locate, accept=accept,
                              authorize=authorize)
    staged.extend(delivered["batch"])
    accepted = {"messageId": call["callRef"], "accepted": True}
    if handoff:
        accepted["artifactRef"] = handoff["artifactRef"]
    return accepted


def _settle_attempt(session, record, request_ref, attempt, terminal) -> None:
    """Write one registered attempt's terminal before its failure propagates.

    The record keeps the number it was registered under. Only a dispatch that
    already registered an attempt is settled: a refusal before registration
    stays zero-attempt. The write goes through the session rather than the
    invoked carrier's qualified view, because the qualification that refused
    the send has already revoked that view; the revocation must not swallow
    the terminal it caused. The session's own closing and settled-input guards
    still decide whether the write is accepted, so a stop or close that won
    keeps its own pending-attempt settlement.
    """
    if attempt is None:
        return
    session._record_attempt(record["requestId"], request_ref,
                           {**terminal, "number": attempt["number"]})


async def _ask(session, carrier, record, prepared) -> AskReceipt:
    """One tool-free sample over the target's frozen closed snapshot.

    The sample is the sender's own model call, so it takes the sender
    conversation's channel ceiling in the same synchronous window that
    freezes the request: an ask that would exceed it fails the whole input
    before anything is written and before the provider is reached. The
    successful answer reports the target material it read so the call record
    can freeze that closure; a later send then checks the same material.
    """
    target = state.require_same_tree(session, carrier,
                                     prepared["conversationId"], allow_self=False)
    require_material_read(carrier)
    closed = closed_history(target)
    history = session._history_context(target["key"], view=target["snapshot"],
                                       through_index=closed[-1]["index"])
    # The answer is sampled from the target's closed history: that material is
    # what this ask reads, so the call record freezes its sources alongside
    # the request. It is not a second authorization point; it keeps a later
    # send from relaying the answer without the target's original sources.
    conversation_id = carrier.conversation.get("conversationId")

    def read_candidate(message, call):
        _authorize_relay_candidate(session, conversation_id, message, call)

    material = unique_sources([
        *_material_sources(session, history.original, history.snapshot.records,
                           read_candidate=read_candidate),
        *relayed_sources(history.original)])
    messages = [*history.messages,
                {"role": "system", "content": ASK_INSTRUCTION},
                {"role": "user", "content": prepared["content"]}]
    conversation = history.snapshot.records.get(target["key"])
    source, entry, provider, messages, _specs = apply_selection(
        session, record, selector_of(conversation), target["source"],
        target["entry"], messages, provider=target["provider"])
    origin, owner = request_attribution(carrier.channel.kind, record,
                                        carrier.conversation)
    request_ref, request = build_request(source, entry, messages,
                                         origin=origin, purpose="ask",
                                         owner=owner, provider=provider)
    attach_sources(request, record, _own_messages(session, carrier))
    request["contextBudget"] = reestimate_budget(request, session)
    request["historyUntilCommit"] = history.snapshot.until_commit
    request["historySource"] = {
        "branchId": history.snapshot.branch_id,
        "head": history.snapshot.head,
        "untilCommit": history.snapshot.until_commit,
        "conversationKey": target["key"],
        "conversationId": history.snapshot.records[target["key"]]["conversationId"],
    }
    take_model_call(carrier, record)
    if not commit_model_request(
            carrier, record,
            [{"id": "request:" + request_ref, "value": request}]):
        raise ServiceError(MODEL_CODE)
    provider, entry = route_persisted(session, request, provider)
    carrier._check("execute", model=request["model"])
    secret = resolve_secret(provider, carrier)
    # The sender's selected skills and relayed material are on this request;
    # checking them here, after the last host callback and before the pending
    # attempt, keeps a refused ask from counting as spend. The frozen target
    # History is rechecked the same way: the ask answers from material the
    # request's own `sources` cannot name, so its closure is only covered by
    # that History's own current read. Permission is decided before the
    # budget branch.
    history.recheck()
    authorize_request_read(session, request)
    if exceeds_context(request, entry, session):
        raise ServiceError("context-budget")
    attempt = register_attempt(carrier, record, request_ref)
    if attempt is None:
        raise asyncio.CancelledError
    try:
        result = await run_attempt(
            carrier.protocol, provider, outbound(session, request),
            secret,
            record.get("deadlineAt"), qualify=getattr(carrier, "qualify", None),
            observation=carrier._observe_attempt(
                record["requestId"], request_ref, attempt["number"]))
    except asyncio.CancelledError:
        # A stop or close that wins after registration leaves this send's
        # outcome unknown instead of a pending record no caller can settle.
        _settle_attempt(session, record, request_ref, attempt,
                        stopped_unknown_attempt(attempt))
        raise
    except TimeoutError as error:
        _settle_attempt(session, record, request_ref, attempt,
                        failed_attempt("deadline", started_at(attempt), error))
        raise ServiceError("deadline") from None
    except ModelError as error:
        _settle_attempt(session, record, request_ref, attempt,
                        failed_attempt(error.code, started_at(attempt), error))
        # The failure stays this call's own, so the diagnostic the model
        # error allowed becomes the call failure's details: the same narrow
        # shape gate decides what may be written, and a code-only failure
        # keeps its previous receipt.
        raise ServiceError(error.code, details=public_diagnostics(
            getattr(error, "details", None))) from None
    except ServiceError as error:
        # The qualification that guards the send can refuse it before the
        # stream (an already reached deadline, or a cause the invocation lost).
        # The registered attempt takes that failure's terminal, and the error
        # keeps its existing passthrough mapping for the call and the input.
        _settle_attempt(session, record, request_ref, attempt,
                        failed_attempt(error.code, started_at(attempt), error))
        raise
    carrier._record_attempt(record["requestId"], request_ref,
                           succeeded_attempt(result, started_at(attempt)))
    return AskReceipt({"answer": stop_text(result)}, material)
