"""Frozen logical model request for one generation submission."""

from ...llm import estimate_input_tokens
from ...util.ids import new_ref
from ...util.json_copy import clone
from ...util.time import now


def build_request(channel, entry, messages, tools=None, *,
                  origin, purpose, owner) -> tuple[str, dict]:
    """Resolve sampling limits and freeze the request record.

    Returns the unique request reference and the persisted record value; the
    record is the retry identity, so attempts always reuse its exact payload.
    A declared sampling ceiling never raises the model's own output limit: the
    request takes the smaller of the two. `tools` freezes the effective tool
    schemas of this request; the model cannot execute tools it never received.
    The two attribution axes and the owner freeze with it: `origin` is the
    execution class that initiated the sampling, `purpose` its sampling role
    (a main answer, a summary or an internal ask), and `owner` the business
    input it belongs to. The axes are independent — an answer, an ask and a
    summary can all run in the same conversation — so the caller states each.
    """
    declared = channel.sampling.get("maxOutputTokens")
    limit = entry["maxOutputTokens"]
    max_output = limit if declared is None else min(declared, limit)
    record = {
        "model": channel.model,
        "wireModel": entry.get("wireModelId", entry["id"]),
        "maxOutputTokens": max_output,
        "origin": origin,
        "purpose": purpose,
        "owner": owner,
        "messages": clone(messages),
        "frozenAt": now(),
    }
    if tools:
        record["tools"] = clone(tools)
    return new_ref(), record


def exceeds_context(request: dict, entry: dict) -> bool:
    """Report whether a frozen request cannot fit the model's context window.

    Minimal budget check before dispatch: the input cost is the wire payload
    serialized as UTF-8 bytes over three rounded up, and the output
    reservation is the request's `maxOutputTokens`. A conversation round runs
    this same check again after its one blocking compaction
    (`core/execution/compaction.py`); headroom and usage correction are not
    implemented, and a model without a declared `contextTokens` stays
    unchecked.
    """
    context = entry.get("contextTokens")
    if context is None:
        return False
    return estimate_input_tokens(request) + request["maxOutputTokens"] >= context
