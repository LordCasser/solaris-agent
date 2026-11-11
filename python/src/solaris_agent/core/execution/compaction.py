"""Blocking context compaction: trigger, summary sampling, adoption commit.

Execution layer of design §8.5: before a round dispatches, measure the frozen
request against `B = W - O - H`, select the oldest closed range, sample the
summary through the same binding without tools, and commit the adoption once.
The trigger consumes the round's already authorized fixed history and rechecks
stop, close, deadline, execution and source authority after sampling, before
adoption; each summary attempt additionally rechecks the same frozen history
after its last host callback and before its own send (design-f12 B4), so a
basis revoked in that window costs zero provider calls. Pure block projection
lives in core/context. Interrupted-summary recovery is separate.

A conversation answer has one compaction opportunity. Local `P >= B` and an
endpoint `context-overflow` both spend it here; a request already marked
`compactionAttempted` is not summarized again. No declaration carries a
headroom or a retained-tail budget yet, so `H` stays 0 and a quarter of `B`
is kept as recent verbatim history; `core/context/compaction.py` owns the
rest of the arithmetic.
"""

import asyncio

from ..context.compaction import (NOTE, adopted, check_summary, closed_range,
                                  compaction_key, fits, input_budget,
                                  new_compaction, replacement_messages,
                                  summary_input)
from ..model import (build_request, failed_attempt, pending_attempt, run_attempt,
                     succeeded_attempt)
from ..model.request import reestimate_budget
from ...errors import ModelError, ServiceError
from ...llm import estimate_input_tokens
from ...records.closure import closed_step_ends
from ...util.ids import new_ref
from ...util.json_copy import clone
from ...util.time import expired, now
from ..tool.dispatch import check_execution
from .generation import started_at
from .tree_quota import commit_model_request
from ..model.skill_text import outbound

COMPACT_ORIGINS = frozenset({
    "interactive-turn", "investigation", "loop-round",
    "child-interactive", "child-workflow", "child-loop",
})
SUMMARY_ATTEMPTS = 2
RETAIN_DIVISOR = 4


async def compact_before_dispatch(carrier, source, entry, record, frozen,
                                  secret, history, *, overflow=False):
    """Spend this frozen request's one compaction before it is dispatched.

    Returns the pair to dispatch: the frozen one unchanged when the input
    already fits, this position may not compact, no closed range exists, or a
    step of the summary path dropped the candidate; the adopted replacement
    when the range was summarized and the re-estimated request still fits.
    `overflow` is the same opportunity after the endpoint reported
    `context-overflow`: the local estimate may still fit, but a position that
    already carries `compactionAttempted` is not summarized again.
    """
    request_ref, request = frozen
    check_execution(carrier)
    budget = _budget(entry, request)
    locally_over = (budget is not None
                    and not fits(estimate_input_tokens(request), budget))
    if not locally_over and not overflow:
        return frozen
    if budget is None or not _compressible(request):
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
    if not fits(estimate_input_tokens(summary), budget):
        return frozen
    previous_ref = previous["source"] if previous is not None else None
    if not _start(carrier, record, request_ref, request, span, summary_ref,
                  summary, previous_ref):
        return frozen
    candidate = await _sample(carrier, record, summary_ref, summary, secret,
                              history.recheck)
    if not _can_continue(carrier, record):
        return frozen
    if candidate is None:
        return frozen
    verdict = check_summary(candidate, references)
    if not verdict["accepted"]:
        return frozen
    carrier.check("execute")
    if not _can_continue(carrier, record):
        return frozen
    history.recheck()
    return _adopt(carrier, record, budget, frozen, span, messages, summary_ref,
                  verdict["text"], previous_ref)


def _can_continue(carrier, record) -> bool:
    """Preserve a saved stop, close cancellation and the original deadline."""
    session = getattr(carrier, "session", carrier)
    if session.input_settled(record["requestId"]):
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
    payload = summary_input(messages, span["historyId"], span, projected=projected)
    summary_ref, summary = build_request(source, entry, payload["messages"],
                                         origin=request["origin"],
                                         purpose="summary",
                                         owner=request["owner"])
    summary["summaryFor"] = request_ref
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
    carrier.apply_batch(batch)
    return True


async def _sample(carrier, record, summary_ref, request, secret, recheck):
    """Sample one summary request within its two attempts; None when it fails.

    The summary keeps the original deadline and never resets the main
    request's quota. A request that fails outright is tried once more; a
    summary that returns but fails the candidate check is not retried at all,
    so no repair round is ever added. Each dispatch has its own attempt number;
    pending and terminal updates retain that identity and observed spend.
    Every attempt rechecks the frozen History's read right after its last
    host callback and before the send (design-f12 B4, the round's
    dispatch-window mechanism): a callback that revoked a source's read right
    fails through the existing ServiceError mapping (deny → failed,
    unknown → blocked) with zero provider calls and no attempt record.
    """
    for number in range(1, SUMMARY_ATTEMPTS + 1):
        if not _can_continue(carrier, record):
            return None
        if number > 1:
            carrier.check("execute")
            if not _can_continue(carrier, record):
                return None
        # Send-window recheck (design-f12 B4): the host callbacks above may
        # have revoked a source's current read right after this frozen
        # History was authorized; the same entry as the round's dispatch
        # window fails here, before the attempt exists and before the send.
        recheck()
        attempt = {**pending_attempt(), "number": number}
        if not carrier.record_attempt(record["requestId"], summary_ref, attempt):
            return None
        try:
            result = await run_attempt(
                carrier.protocol, carrier.provider, outbound(carrier, request),
                secret,
                record.get("deadlineAt"), qualify=getattr(carrier, "qualify", None),
                observation=carrier.observe_attempt(
                    record["requestId"], summary_ref, number))
        except (TimeoutError, ModelError) as error:
            terminal = failed_attempt(_code(error), started_at(attempt), error)
            carrier.record_attempt(record["requestId"], summary_ref,
                                   {**terminal, "number": number})
            continue
        terminal = succeeded_attempt(result, started_at(attempt))
        carrier.record_attempt(record["requestId"], summary_ref,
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
    replacement = {**request,
                   "historySource": clone(request["historySource"]),
                   "messages": replacement_messages(messages, span, text),
                   "replaces": request_ref, "compactionAttempted": True,
                   "frozenAt": now()}
    replacement["contextBudget"] = reestimate_budget(replacement)
    replacement_tokens = replacement["contextBudget"]["estimatedInputTokens"]
    if not _can_continue(carrier, record):
        return frozen
    if not fits(replacement_tokens, budget):
        return frozen
    batch = [{"id": compaction_key(request_ref),
              "value": adopted(new_compaction(request_ref, summary_ref, span,
                                               previous), replacement_ref)},
             {"id": "request:" + replacement_ref, "value": replacement}]
    carrier.append(batch)
    carrier.apply_batch(batch)
    return replacement_ref, replacement
