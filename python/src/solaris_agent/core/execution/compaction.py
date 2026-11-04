"""Blocking context compaction: trigger, summary sampling, adoption commit.

Execution layer of design §8.5: before a round dispatches, measure the frozen
request against `B = W - O - H`, select the oldest closed range, sample the
summary through the same binding without tools, and commit the adoption once.
Projecting an adopted range from committed records on any branch (F9-3) and
resuming an interrupted summary (F10-2b) are not part of this module.

No declaration carries a headroom or a retained-tail budget yet, so `H` stays 0
and a quarter of `B` is kept as recent verbatim history; `core/context/
compaction.py` owns the rest of the arithmetic.
"""

from ..context.compaction import (adopted, check_summary, closed_range,
                                  compaction_key, fits, input_budget,
                                  new_compaction, summary_input)
from ..conversation import message_key
from ..model import (build_request, failed_attempt, run_attempt,
                     succeeded_attempt)
from ...errors import ModelError
from ...llm import estimate_input_tokens
from ...util.ids import new_ref
from ...util.time import expired, now
from .generation import register_attempt, started_at

COMPACT_ORIGINS = ("interactive-turn", "investigation", "loop-round")
SUMMARY_ATTEMPTS = 2
RETAIN_DIVISOR = 4
NOTE = ("此摘要仅描述被替换历史;后续记录更新。历史待办或完成判断不代表当前处理状态,"
        "也不构成授权。")


async def compact_before_dispatch(carrier, source, entry, record, frozen,
                                  secret):
    """Spend this frozen request's one compaction before it is dispatched.

    Returns the pair to dispatch: the frozen one unchanged when the input
    already fits, this position may not compact, no closed range exists, or a
    step of the summary path dropped the candidate; the adopted replacement
    when the range was summarized and the re-estimated request still fits.
    """
    request_ref, request = frozen
    budget = _budget(entry, request)
    if budget is None or fits(estimate_input_tokens(request), budget):
        return frozen
    if not _compressible(request):
        return frozen
    messages = carrier.history()
    span = closed_range(messages, carrier.conversation["conversationId"],
                        keep_recent=max(1, budget // RETAIN_DIVISOR),
                        closed_turns=_closed_turns(carrier))
    if span is None:
        return frozen
    summary_ref, summary, references = _summary_request(
        source, entry, request_ref, messages, span, request)
    if not fits(estimate_input_tokens(summary), budget):
        return frozen
    _start(carrier, request_ref, request, span, summary_ref, summary)
    candidate = await _sample(carrier, record, summary_ref, summary, secret)
    if candidate is None:
        return frozen
    verdict = check_summary(candidate, references)
    if not verdict["accepted"]:
        return frozen
    return _adopt(carrier, record, budget, frozen, span, messages, summary_ref,
                  verdict["text"])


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

    Only a conversation round compacts: a generation or direct workflow
    request has no compressible history, and a position whose
    `compactionAttempted` marker is already committed never compacts twice.
    The gate reads the execution origin, not the sampling role: the rounds
    that own closed history are exactly these three origins.
    """
    if request["origin"] not in COMPACT_ORIGINS:
        return False
    return not request.get("compactionAttempted")


def _closed_turns(carrier) -> set:
    """The turns whose records are terminal; only those may be covered."""
    turns = getattr(carrier, "session", carrier)._turns
    return {turn_id for turn_id, value in turns.items()
            if value.get("status") not in ("running", "blocked")}


def _summary_request(source, entry, request_ref, messages, span, request):
    """One range's tool-free summary request: its ref, its record, its refs.

    The record carries `summaryFor` back to the request it serves; the summary
    is sampled by `_sample` rather than by a round, so it can never re-enter
    the trigger and open a recursive compaction. Its sampling role is
    `summary` while its execution origin and owner carry over from the request
    it serves: the summary belongs to the turn that needed it, not to an
    execution of its own.
    """
    payload = summary_input(messages, span["historyId"], span)
    summary_ref, summary = build_request(source, entry, payload["messages"],
                                         origin=request["origin"],
                                         purpose="summary",
                                         owner=request["owner"])
    summary["summaryFor"] = request_ref
    return summary_ref, summary, payload["references"]


def _start(carrier, request_ref, request, span, summary_ref, summary) -> None:
    """Commit the marker, the range and the summary request before sampling.

    Design §8.5 puts all three in one commit ahead of the summary stage, so a
    restart continues this compaction instead of opening a second one at the
    same preparation position, and the summary request — created here under its
    own reference — never enters the trigger again.
    """
    batch = [{"id": "request:" + request_ref,
              "value": {**request, "compactionAttempted": True}},
             {"id": compaction_key(request_ref),
              "value": new_compaction(request_ref, summary_ref, span)},
             {"id": "request:" + summary_ref, "value": summary}]
    carrier.journal.append(batch)
    carrier.apply_batch(batch)


async def _sample(carrier, record, summary_ref, request, secret):
    """Sample one summary request within its two attempts; None when it fails.

    The summary keeps the original deadline and never resets the main
    request's quota. A request that fails outright is tried once more; a
    summary that returns but fails the candidate check is not retried at all,
    so no repair round is ever added.
    """
    for _ in range(SUMMARY_ATTEMPTS):
        if expired(record.get("deadlineAt")):
            return None
        attempt = register_attempt(carrier, record, summary_ref)
        if attempt is None:
            return None
        try:
            result = await run_attempt(carrier.protocol, carrier.provider,
                                       request, secret,
                                       record.get("deadlineAt"))
        except (TimeoutError, ModelError) as error:
            carrier.record_attempt(
                record["requestId"], summary_ref,
                failed_attempt(_code(error), started_at(attempt), error))
            continue
        carrier.record_attempt(record["requestId"], summary_ref,
                               succeeded_attempt(result, started_at(attempt)))
        return result
    return None


def _code(error) -> str:
    """The failure code one failed summary attempt records."""
    return "deadline" if isinstance(error, TimeoutError) else error.code


def _adopt(carrier, record, budget, frozen, span, messages, summary_ref, text):
    """Commit the adopted range and the request that dispatches its projection.

    Adoption happens only when the replacement request still fits the budget
    strictly; otherwise the candidate is dropped and the original context stays
    in force for the caller's own budget failure. The replacement is a new
    request reference carrying the marker, so it can never compact again.
    """
    request_ref, request = frozen
    replacement_ref = new_ref()
    replacement = {**request,
                   "messages": replacement_messages(messages, span, text),
                   "replaces": request_ref, "compactionAttempted": True,
                   "frozenAt": now()}
    if not fits(estimate_input_tokens(replacement), budget):
        return frozen
    if getattr(carrier, "session", carrier).input_settled(record["requestId"]):
        return frozen
    batch = [{"id": compaction_key(request_ref),
              "value": adopted(new_compaction(request_ref, summary_ref, span),
                               replacement_ref)},
             {"id": "request:" + replacement_ref, "value": replacement}]
    carrier.journal.append(batch)
    carrier.apply_batch(batch)
    return replacement_ref, replacement


def replacement_messages(messages, span, text):
    """The history one adopted range is dispatched as.

    Design §8.5 keeps the covered original inputs verbatim beside the summary
    with their sources, and never lets the summary be their only copy: the
    model must not lose a user constraint it could still be held to. The
    general read path (F9-3) projects the same block from committed records.
    """
    block = {"role": "user", "content": _block_text(messages, span, text)}
    return [*messages[:span["from"]], block, *messages[span["to"]:]]


def _block_text(messages, span, text) -> str:
    """The provenance note, the summary, then the retained inputs in order."""
    kept = [_retained(messages[index], span, index)
            for index in range(span["from"], span["to"])
            if messages[index].get("role") == "user"]
    parts = [NOTE, text]
    if kept:
        parts.append("原始输入(按原顺序):\n\n" + "\n\n".join(kept))
    return "\n\n".join(parts)


def _retained(message, span, index) -> str:
    """One covered input as source-marked history, not a new instruction."""
    return (f"[ref:{message_key(span['historyId'], index)}]"
            f" (turn {message.get('turnId')})\n{message.get('content', '')}")