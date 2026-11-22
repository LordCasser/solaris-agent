"""Blocking context compaction: trigger, sampling, adoption and its recovery.

Execution layer of design §8.5: before a round dispatches, measure the frozen
request against `B = W - O - H`, select the oldest closed range, sample the
summary through the same binding without tools, and commit the adoption once.
The trigger consumes the round's already authorized fixed history and rechecks
stop, close, deadline, execution and source authority after sampling, before
adoption; each summary attempt additionally rechecks the same frozen history
after its last host callback and before its own send (design-f12 B4), so a
basis revoked in that window costs zero provider calls. Pure block projection
lives in core/context.

A conversation answer has one compaction opportunity. Local `P >= B` and an
endpoint `context-overflow` both spend it here; a request already marked
`compactionAttempted` is not summarized again. No declaration carries a
headroom or a retained-tail budget yet, so `H` stays 0 and a quarter of `B`
is kept as recent verbatim history; `core/context/compaction.py` owns the
rest of the arithmetic.

`resume_interrupted` is the same opportunity continued after a crash: the
summary request, the compaction record and the source it serves are already
committed, so recovery resends that exact request at its next attempt ordinal
under its original deadline, or adopts the candidate the crash had already
saved, instead of opening a second compaction. `unfinished` is the read both
sides share — recovery finds the position it must finish, and the trigger
refuses to spend a position whose one attempt is still open.
"""

import asyncio

from ..recall.recall import (declares_system_recall, hint_replacement,
                             with_recall_tools)
from ..tool.discovery import discovery_status_text
from ..context.compaction import (NOTE, adopted, check_summary,
                                  checked_compactions, closed_range,
                                  compaction_key, fits, input_budget,
                                  new_compaction, replacement_messages,
                                  summary_input, summary_references)
from ..conversation import RECORD_KEY
from ..model import (build_request, failed_attempt, pending_attempt, run_attempt,
                     stopped_unknown_attempt, succeeded_attempt)
from ..model.request import input_estimate, reestimate_budget
from ..model.route import route_persisted
from ..model.skill_catalog import disclosure_prompt
from ..surface import snapshot
from ...errors import ModelError, ServiceError
from ...records.checkpoint import investigation_turns
from ...records.closure import closed_step_ends
from ...util.ids import new_ref
from ...util.json_copy import clone
from ...util.time import expired, now
from ..tool.dispatch import check_execution
from .generation import next_attempt_number, resolve_secret, started_at
from .tree_quota import commit_model_request, take_model_call
from ..model.skill_text import authorize_request_read, outbound

COMPACT_ORIGINS = frozenset({
    "interactive-turn", "investigation", "loop-round",
    "child-interactive", "child-workflow", "child-loop",
})
SUMMARY_ATTEMPTS = 2
RETAIN_DIVISOR = 4
# The two verdicts recovery reports back to its caller: the one opportunity
# ended with an adopted block, or it ended without one — a refused candidate,
# both attempts spent, or a replacement that still does not fit, which is the
# same `context-budget` the round itself would have failed with.
ADOPTED = "adopted"
BUDGET = "context-budget"


async def compact_before_dispatch(carrier, source, entry, record, frozen,
                                  secret, history, *, provider, overflow=False):
    """Spend this frozen request's one compaction before it is dispatched.

    Returns the pair to dispatch: the frozen one unchanged when the input
    already fits, this position may not compact, no closed range exists, or a
    step of the summary path dropped the candidate; the adopted replacement
    when the range was summarized and the re-estimated request still fits.
    `overflow` is the same opportunity after the endpoint reported
    `context-overflow`: the local estimate may still fit, but a position that
    already carries `compactionAttempted` is not summarized again. A
    conversation that already spent its channel `maxModelCalls` raises
    `model-limit` before the summary request is frozen, so the position leaves
    no start that could never be sampled.
    """
    request_ref, request = frozen
    check_execution(carrier)
    session = _session(carrier)
    budget = _budget(entry, request)
    locally_over = (budget is not None
                    and not fits(input_estimate(request, session), budget))
    if not locally_over and not overflow:
        return frozen
    if budget is None or not _compressible(request):
        return frozen
    if unfinished(carrier, record, _frozen_conversation(request)):
        # This position's one opportunity is already committed and still open:
        # the crash left it to recovery, and this round must not open a second
        # summary for the same position. Another conversation of the input owns
        # its own opportunity. The input lands as a budget failure.
        return frozen
    messages = history.original
    previous = history.compaction
    closed_ends = closed_step_ends(history.snapshot.records,
                                   carrier.conversation["key"], messages)
    span = closed_range(messages, carrier.conversation["conversationId"],
                        keep_recent=max(1, budget // RETAIN_DIVISOR),
                        closed_ends=closed_ends, previous=previous)
    if span is None:
        return frozen
    summary_ref, summary, references = _summary_request(
        source, entry, request_ref, messages, span, request, history)
    summary["contextBudget"] = reestimate_budget(summary, session)
    if not fits(summary["contextBudget"]["estimatedInputTokens"], budget):
        return frozen
    previous_ref = previous["source"] if previous is not None else None
    # The attempt is this conversation's own model call, so the remaining
    # channel ceiling is checked before the summary request and its marker are
    # frozen: a position that cannot be sampled leaves no half-written start.
    take_model_call(carrier, record)
    if not _start(carrier, record, request_ref, request, span, summary_ref,
                  summary, previous_ref):
        return frozen
    candidate = await _sample(carrier, record, summary_ref, summary, secret,
                              history.recheck, provider=provider)
    if not _can_continue(carrier, record):
        return frozen
    if candidate is None:
        return frozen
    verdict = check_summary(candidate, references)
    if not verdict["accepted"]:
        return frozen
    carrier._check("execute")
    if not _can_continue(carrier, record):
        return frozen
    history.recheck()
    return _adopt(carrier, record, budget, frozen, span, messages, summary_ref,
                  verdict["text"], previous_ref)


def _can_continue(carrier, record) -> bool:
    """Preserve a saved stop, close cancellation and the original deadline."""
    session = _session(carrier)
    if session._input_settled(record["requestId"]):
        return False
    if session._closing:
        # A provider may swallow task cancellation. Returning the frozen
        # request here would let round fail the recoverable input for budget.
        raise asyncio.CancelledError
    deadline_expired = expired(record.get("deadlineAt"))
    check_execution(carrier)
    if deadline_expired:
        raise ServiceError("deadline")
    return True


def _budget(entry, request):
    """`B = W - O - H` for one request; None when no window is declared."""
    window = entry.get("contextTokens")
    if window is None:
        return None
    output = request["maxOutputTokens"]
    if window <= output:
        return None
    return input_budget(window, output, 0)


def _session(carrier):
    """The session owning one carrier; a session carrier owns itself."""
    return getattr(carrier, "session", carrier)


def _compressible(request) -> bool:
    """Whether this preparation position may compact at all.

    Only a conversation answer compacts: a generation or direct workflow
    request has no compressible history, and a summary must not summarize
    itself. Delegated children use the same entry as the main turn and
    investigations. A position whose `compactionAttempted` marker is already
    committed never compacts twice.
    """
    if request.get("purpose") != "answer":
        return False
    if request.get("origin") not in COMPACT_ORIGINS:
        return False
    return not request.get("compactionAttempted")


def _summary_request(source, entry, request_ref, messages, span, request, history):
    """One range's tool-free summary request: its ref, its record, its refs.

    The record carries `summaryFor` back to the request it serves; the summary
    is sampled by `_sample` rather than by a round, so it can never re-enter
    the trigger and open a recursive compaction. Its sampling role is
    `summary` while its execution origin and owner carry over from the request
    it serves: the summary belongs to the turn that needed it, not to an
    execution of its own.
    """
    projected = history.messages if history.compaction is not None else None
    payload = summary_input(messages, span["historyId"], span,
                            projected=projected,
                            records=history.snapshot.records)
    summary_ref, summary = build_request(
        source, entry, payload["messages"], origin=request["origin"],
        purpose="summary", owner=request["owner"],
        binding_hash=request.get("modelBindingHash"))
    summary["summaryFor"] = request_ref
    # Same filter requestMaterial replays. Absence keeps an older unfiltered body.
    summary["summaryMaterialVersion"] = 1
    if request.get("sources"):
        summary["sources"] = list(request["sources"])
    summary["historySource"] = {
        **clone(request["historySource"]),
        "range": {"from": span["from"], "to": span["to"]},
    }
    return summary_ref, summary, payload["references"]


def _start(carrier, record, request_ref, request, span, summary_ref, summary,
           previous) -> bool:
    """Commit the marker, the range and the summary request before sampling.

    Design §8.5 puts all three in one commit ahead of the summary stage, so
    replay retains the complete start facts and marks this preparation
    position as spent. The summary request has its own reference and never
    re-enters the trigger; interrupted-summary recovery is separate. A shared
    model quota that cannot fit the summary fails the input instead, and
    leaves this position unmarked so the summary was never frozen.
    """
    batch = [{"id": "request:" + request_ref,
              "value": {**request, "compactionAttempted": True}},
             {"id": compaction_key(request_ref),
              "value": new_compaction(request_ref, summary_ref, span, previous)},
             {"id": "request:" + summary_ref, "value": summary}]
    if not commit_model_request(carrier, record, batch):
        return False
    carrier._apply_batch(batch)
    return True


async def _sample(carrier, record, summary_ref, request, secret, recheck, *,
                  provider, first=1):
    """Sample one summary request within its two attempts; None when it fails.

    The summary keeps the original deadline and never resets the main
    request's quota. A request that fails outright is tried once more; a
    summary that returns but fails the candidate check is not retried at all,
    so no repair round is ever added. Each dispatch is charged against the
    conversation's channel `maxModelCalls` first, so a retry is one more call
    and never a second charge for the attempts already recorded. Each dispatch
    has its own attempt number;
    pending and terminal updates retain that identity and observed spend.
    `first` is the ordinal this call starts at: a round starts at 1, and
    recovery continues at the next number of the same committed request, so the
    two-attempt ceiling covers both directions and no third send exists.
    Every attempt rechecks the frozen History's read right and the summary's
    own `sources` after its last host callback and before the send
    (design-f12 B4, the round's dispatch-window mechanism): a callback that
    revoked a source's read right fails through the existing ServiceError
    mapping (deny → failed, unknown → blocked) with zero provider calls and
    no attempt record.
    """
    session = _session(carrier)
    provider, _entry = route_persisted(session, request, provider)
    for number in range(first, SUMMARY_ATTEMPTS + 1):
        if not _can_continue(carrier, record):
            return None
        if number > 1:
            carrier._check("execute", model=request["model"])
            if not _can_continue(carrier, record):
                return None
        # Every send is its own attempt of this conversation's spend, whether
        # the trigger opened it or recovery resumed the frozen request; the
        # attempt records already written are what make a retry cost exactly
        # one more call instead of re-charging the ones behind it.
        take_model_call(carrier, record)
        # Send-window recheck (design-f12 B4): the host callbacks above may
        # have revoked a source's current read right after this frozen
        # History was authorized; the same entry as the round's dispatch
        # window fails here, before the attempt exists and before the send.
        recheck()
        # The summary carries the sources of the request it serves, so the
        # same window checks them too: a refused summary registers no attempt.
        authorize_request_read(_session(carrier), request)
        attempt = {**pending_attempt(), "number": number}
        if not carrier._record_attempt(record["requestId"], summary_ref, attempt):
            return None
        try:
            result = await run_attempt(
                carrier.protocol, provider,
                outbound(_session(carrier), request),
                secret,
                record.get("deadlineAt"), qualify=getattr(carrier, "qualify", None),
                observation=carrier._observe_attempt(
                    record["requestId"], summary_ref, number))
        except (TimeoutError, ModelError) as error:
            terminal = failed_attempt(_code(error), started_at(attempt), error)
            carrier._record_attempt(record["requestId"], summary_ref,
                                   {**terminal, "number": number})
            continue
        terminal = succeeded_attempt(result, started_at(attempt))
        carrier._record_attempt(record["requestId"], summary_ref,
                               {**terminal, "number": number})
        return result
    return None


def _code(error) -> str:
    """The failure code one failed summary attempt records."""
    return "deadline" if isinstance(error, TimeoutError) else error.code


def _adopt(carrier, record, budget, frozen, span, messages, summary_ref, text,
           previous):
    """Commit the adopted range and the request that dispatches its projection.

    Adoption happens only when the replacement request still fits the budget
    strictly; otherwise the candidate is dropped and the original context stays
    in force for the caller's own budget failure. The replacement is a new
    request reference carrying the marker, so it can never compact again.
    """
    request_ref, request = frozen
    replacement_ref = new_ref()
    # The hint and the system schemas are part of the measured replacement.
    # A budget that no longer fits drops the candidate; nothing is committed.
    hinted = hint_replacement(replacement_messages(messages, span, text), NOTE)
    # The replacement inherits the source answer's admission sentence. It
    # does not search again, and freed space does not enlarge the tool table.
    status = discovery_status_text(request.get("messages"))
    if status is not None:
        hinted = [*hinted, {"role": "system", "content": status}]
    # The freed window does not reopen a large catalog as a full listing:
    # the replacement keeps the source answer's frozen disclosure — its
    # mode, metadata, loadable ids and schemas — and re-projects the same
    # prompt from that copy.
    disclosure = request.get("skillDisclosure")
    if disclosure is not None:
        hinted = [*hinted, {"role": "system",
                            "content": disclosure_prompt(disclosure)}]
    replacement = {**request,
                   "historySource": clone(request["historySource"]),
                   "messages": hinted,
                   "tools": with_recall_tools(request.get("tools")),
                   "replaces": request_ref, "compactionAttempted": True,
                   "frozenAt": now()}
    if (_recall_synthesis(carrier)
            and declares_system_recall(replacement.get("tools"))):
        replacement["recallSynthesis"] = True
    if "modelBindingHash" in request:
        replacement["modelBindingHash"] = request["modelBindingHash"]
    replacement["contextBudget"] = reestimate_budget(
        replacement, _session(carrier))
    replacement_tokens = replacement["contextBudget"]["estimatedInputTokens"]
    if not _can_continue(carrier, record):
        return frozen
    if not fits(replacement_tokens, budget):
        return frozen
    batch = [{"id": compaction_key(request_ref),
              "value": adopted(new_compaction(request_ref, summary_ref, span,
                                               previous), replacement_ref)},
             {"id": "request:" + replacement_ref, "value": replacement}]
    carrier._append(batch)
    carrier._apply_batch(batch)
    return replacement_ref, replacement


def awaiting(carrier, record) -> bool:
    """Whether recovery must finish or continue a compaction for this input.

    Both shapes keep the input's own position open: an unfinished summary is
    continued to its adoption, and an adopted replacement still has to be
    dispatched on the conversation it belongs to — the main turn, an
    investigation, or the delegated child whose round was compacting.
    """
    session = _session(carrier)
    if any(_continuable(session, found["sourceRequest"])
           and _position_open(session, found["sourceRequest"])
           for found in unfinished(carrier, record)):
        return True
    return bool(continuations(carrier, record))


def continuations(carrier, record) -> list[dict]:
    """Adopted replacements this input still has to dispatch.

    An adoption is not the input's answer: the replacement request is what
    continues the original conversation and turn. The position stays open
    while the replacement is still the latest answer inside its own
    conversation and turn scope, so a later answer retires it exactly like an
    unfinished summary, and while that turn can still accept it.
    """
    session = _session(carrier)
    request_id = record.get("requestId")
    if not isinstance(request_id, str):
        return []
    records = session._journal.records
    found = []
    for source, span in checked_compactions(records).items():
        replacement_ref = span.get("replacement")
        if not isinstance(replacement_ref, str):
            continue
        source_request = records.get("request:" + source)
        if not _owned_answer(source_request, request_id):
            continue
        replacement = records.get("request:" + replacement_ref)
        if (not isinstance(replacement, dict)
                or replacement.get("purpose") != "answer"
                or replacement.get("replaces") != source):
            raise ServiceError("corrupt-session", 503)
        if _superseded(records, replacement_ref, replacement, request_id):
            continue
        if not _continuable(session, source_request):
            continue
        if not _position_open(session, source_request):
            continue
        found.append({"source": source, "sourceRequest": source_request,
                      "replacement": replacement_ref,
                      "replacementRequest": replacement,
                      "conversationKey": _frozen_conversation(source_request)})
    return found


def _continuable(session, request) -> bool:
    """Whether recovery can continue this position on its own carrier.

    The main turn and an investigation have a driver recovery can restart
    from a frozen request; a delegated child has one too — `delegation.child`
    drives the adopted replacement on the child's own conversation and turn
    and then settles through its ordinary terminal. A conversation this
    session holds no live carrier for cannot be continued here.
    """
    key = _frozen_conversation(request)
    if key is None:
        return False
    if key == RECORD_KEY:
        return True
    if key in getattr(session, "_children", {}):
        return True
    return key in getattr(session, "_investigations", {})


def _position_open(session, request) -> bool:
    """Whether the position's own carrier can still continue.

    The main turn and a delegated child continue while their own turn is
    open — a child commits its terminal together with its turn close — and an
    investigation continues while its checkpoint entry is still active.
    """
    key = _frozen_conversation(request)
    owner = request.get("owner")
    turn_id = owner.get("turnId") if isinstance(owner, dict) else None
    if key == RECORD_KEY or key in getattr(session, "_children", {}):
        return _turn_open(session, turn_id)
    workflow = getattr(session, "_workflow", None)
    if not isinstance(workflow, dict):
        return True
    entries = workflow.get("investigations", {})
    entry = next((value for value in entries.values()
                  if isinstance(value, dict)
                  and value.get("conversationKey") == key), None)
    return entry is not None and entry.get("status") == "active"


def _turn_open(session, turn_id) -> bool:
    """Whether one conversation turn can still accept the adopted replacement."""
    turns = getattr(session, "_turns", {})
    turn = turns.get(turn_id) if turn_id is not None else None
    return turn is None or turn.get("status") in ("running", "blocked")


def unfinished(carrier, record, conversation_key=None) -> list:
    """Every compaction this input left committed but unfinished.

    A compaction stays unfinished while its record carries no `replacement`,
    its source request is still the latest answer of its own conversation and
    turn, and the summary request it froze is on record. Two readers share this
    fact: recovery takes every position the interrupted input left behind in
    the conversation each one belongs to, and the trigger asks only about the
    conversation whose round it is preparing — another conversation of the same
    input owns its own opportunity.
    """
    session = _session(carrier)
    request_id = record.get("requestId")
    if not isinstance(request_id, str):
        return []
    records = session._journal.records
    found = []
    for source, span in checked_compactions(records).items():
        if "replacement" in span:
            continue
        request = records.get("request:" + source)
        if not _owned_answer(request, request_id):
            continue
        if not request.get("compactionAttempted"):
            continue
        summary = records.get("request:" + span["summary"])
        if (not isinstance(summary, dict) or summary.get("purpose") != "summary"
                or summary.get("summaryFor") != source):
            raise ServiceError("corrupt-session", 503)
        if _superseded(records, source, request, request_id):
            continue
        if (conversation_key is not None
                and _frozen_conversation(request) != conversation_key):
            continue
        found.append({"source": source, "sourceRequest": request,
                      "summary": span["summary"], "summaryRequest": summary,
                      "span": span})
    return found


def summary_requests_to_retry(carrier, record):
    """Read which unfinished summaries can send another attempt on recovery."""
    session = _session(carrier)
    records = session._journal.records
    for found in unfinished(carrier, record):
        source = found["sourceRequest"]
        if not _continuable(session, source) or not _position_open(session, source):
            continue
        reference, summary = found["summary"], found["summaryRequest"]
        # Settling a pending attempt preserves its ordinal, so selection can
        # check the retry limit without first changing the journal.
        if (next_attempt_number(session, reference) <= SUMMARY_ATTEMPTS
                and _saved_candidate(records, reference, summary) is None):
            yield summary


async def resume_interrupted(carrier, record):
    """Finish the compaction an interrupted input left in flight.

    The committed facts already name the position: the same summary request,
    the range it covers and the source it serves. Recovery adopts a candidate
    the crash had saved; otherwise it resends that exact request at its next
    attempt ordinal under the input's original deadline. A second summary
    request and a second compaction record are never created. The resend and
    the adoption keep the round's own checks: the same two-attempt ceiling,
    the same dispatch-window recheck between the last host callback and the
    send, the same candidate check, source recheck and budget test before the
    commit — so a basis revoked or a deadline reached here costs no adoption.

    Returns `ADOPTED` when a replacement was committed, `BUDGET` when the one
    opportunity ended without one (refused candidate, both attempts spent, or
    a replacement that still does not fit), and None when nothing was written
    and the caller's own settlement keeps its verdict.
    """
    session = _session(carrier)
    verdict = None
    for found in unfinished(carrier, record):
        # A position whose conversation already closed is not this
        # resumption's work; the owner that closed it keeps its decision.
        if not _continuable(session, found["sourceRequest"]):
            continue
        if not _position_open(session, found["sourceRequest"]):
            continue
        outcome = await _finish(session, record, found)
        if outcome == BUDGET:
            verdict = BUDGET
        elif outcome == ADOPTED and verdict is None:
            verdict = ADOPTED
    return verdict


async def _finish(session, record, found):
    """Resume one unfinished compaction, then adopt its block or end it."""
    if (expired(record.get("deadlineAt"))
            or session._stopped_terminal(record) is not None):
        return None
    source_ref, source = found["source"], found["sourceRequest"]
    summary_ref, span = found["summary"], found["span"]
    carrier = _conversation_carrier(session, source)
    prepared = session._history_context(_conversation_key(source))
    references = summary_references(prepared.original, span["historyId"], span)
    candidate = _saved_candidate(session._journal.records, summary_ref,
                                 found["summaryRequest"])
    if candidate is None:
        settle_abandoned(session, record, summary_ref)
        number = next_attempt_number(session, summary_ref)
        if number > SUMMARY_ATTEMPTS:
            return BUDGET
        provider, _entry = route_persisted(
            session, found["summaryRequest"], carrier.provider)
        carrier._check("execute", model=found["summaryRequest"]["model"])
        candidate = await _sample(carrier, record, summary_ref,
                                  found["summaryRequest"],
                                  resolve_secret(provider, carrier),
                                  prepared.recheck, provider=provider,
                                  first=number)
        if candidate is None:
            return BUDGET
    verdict = check_summary(candidate, references)
    if not verdict["accepted"]:
        return BUDGET
    carrier._check("execute")
    if not _can_continue(carrier, record):
        return None
    prepared.recheck()
    replacement, _ = _adopt(carrier, record, _frozen_budget(source),
                            (source_ref, source), span, prepared.original,
                            summary_ref, verdict["text"], span.get("previous"))
    return ADOPTED if replacement != source_ref else BUDGET


def _owned_answer(request, request_id) -> bool:
    """Whether one committed request is this input's conversation answer."""
    if not isinstance(request, dict) or request.get("purpose") != "answer":
        return False
    owner = request.get("owner")
    return isinstance(owner, dict) and owner.get("submissionId") == request_id


def _frozen_conversation(request) -> str | None:
    """The conversation one frozen answer request belongs to, if it names one."""
    owner = request.get("owner") if isinstance(request, dict) else None
    key = owner.get("conversationKey") if isinstance(owner, dict) else None
    return key if isinstance(key, str) and key else None


def _superseded(records, source, request, request_id) -> bool:
    """Whether a later answer in the source's own conversation replaced it.

    A summary serves exactly one request, so only that request's own
    conversation can move the position on: a later answer there, inside the
    turn scope `investigation_turns` gives that conversation, is what retires
    the frozen summary. Another conversation of the same input — a delegated
    child, an investigation, the parent it belongs to — freezes answers of its
    own and replaces nothing here, and neither does a summary or an ask. Journal
    records keep first-insertion order, which is commit order, so "later" is
    simply every request after the source's own reference.
    """
    conversation_key = _frozen_conversation(request)
    if conversation_key is None:
        return False
    owner = request["owner"]
    turn_id = owner.get("turnId")
    # A conversation without a turn identity can only be compared as a whole;
    # an investigation keeps every turn its recovery gave it in one scope.
    turns = (investigation_turns(records, conversation_key, turn_id)
             if isinstance(turn_id, str) and turn_id else None)
    seen = False
    for key, value in records.items():
        if key == "request:" + source:
            seen = True
            continue
        if not seen or not isinstance(value, dict):
            continue
        if key.startswith("interrupt:") and value.get("requestRef") == source:
            return True
        if key.startswith("message:"):
            if (value.get("role") == "assistant"
                    and value.get("responseRef") == source
                    and (turns is None or value.get("turnId") in turns)):
                return True
            continue
        if not key.startswith("request:"):
            continue
        link = value.get("recallFor")
        later = value.get("owner") if isinstance(value.get("owner"), dict) else {}
        if (value.get("purpose") == "recall" and isinstance(link, dict)
                and link.get("answerRef") == source
                and later.get("submissionId") == request_id
                and later.get("conversationKey") == conversation_key
                and (turns is None or later.get("turnId") in turns)):
            return True
        if _owned_answer(value, request_id):
            if (later.get("conversationKey") == conversation_key
                    and (turns is None or later.get("turnId") in turns)):
                return True
    return False


def _recall_synthesis(carrier) -> bool:
    """Whether the carrier channel froze auxiliary recall synthesis on."""
    recall = getattr(getattr(carrier, "channel", None), "recall", None)
    return isinstance(recall, dict) and recall.get("synthesis") is True


def _conversation_key(source) -> str:
    """The conversation one compaction's source request answered in."""
    owner = source.get("owner")
    key = owner.get("conversationKey") if isinstance(owner, dict) else None
    if not isinstance(key, str) or not key:
        raise ServiceError("corrupt-session", 503)
    return key


def _conversation_carrier(session, source):
    """The carrier owning the conversation this summary was frozen in.

    The resend needs that conversation's provider and authorization surface: an
    investigation or delegation configuration may use another model binding
    than the session's own channel.
    """
    key = _conversation_key(source)
    if key == RECORD_KEY:
        return session
    carrier = session._investigations.get(key) or session._children.get(key)
    if carrier is None:
        raise ServiceError("corrupt-session", 503)
    return carrier


def _saved_candidate(records, summary_ref, summary):
    """The candidate one interrupted summary already saved, if its send ended.

    The succeeded attempt keeps the whole answer, including a tool call the
    candidate check must still see; a request result written beside it lacks
    only that field, so it stands in when no attempt record survived.
    """
    for attempt in reversed(snapshot.attempts(records).get(summary_ref, ())):
        if attempt.get("status") == "succeeded":
            return attempt
    result = summary.get("result")
    return result if isinstance(result, dict) else None


def settle_abandoned(session, record, reference) -> None:
    """Record the outcome the crash lost for the attempt it left pending.

    The dispatch died with the process, so its terminal never arrived: the
    record keeps its number, start, observed usage and confirmations and only
    becomes `stop-unknown`. Settling it first is what makes the resumed send
    the next ordinal instead of a second send under the same identity. Both
    recovery directions share this: a summary resend and a replacement the
    interruption caught in flight.
    """
    attempts = snapshot.attempts(session._journal.records).get(reference, ())
    for attempt in attempts:
        if attempt.get("status") == "pending":
            session._record_attempt(record["requestId"], reference,
                                   stopped_unknown_attempt(attempt))


def _frozen_budget(source):
    """The source request's own input budget, as frozen with that request.

    A crash outlives the binding it ran under, so the replacement is measured
    against the window and output reservation the source itself carries rather
    than whatever the reopened deployment now declares.
    """
    limits = source.get("contextBudget")
    window = limits.get("contextTokens") if isinstance(limits, dict) else None
    budget = (None if window is None
              else _budget({"contextTokens": window}, source))
    if budget is None:
        raise ServiceError("corrupt-session", 503)
    return budget
