"""Interactive turn execution: history assembly, attempts, tool batches, commit."""

import asyncio

from ...errors import ServiceError
from ..conversation import delegation
from ..tool import batch as tool_batch
from ..tool import receipt
from ..model.selection import selected_tools
from ..tool import registry
from .generation import fail_or_block, stop_text
from .round import run_frozen_round, run_round


def _discard_late(session, record) -> bool:
    """Drop one model result that landed after its input settled.

    The saved decision already won: nothing dispatches, and anything the
    late batch had committed into history closes with the settling cause so
    the pairing invariant survives (stop priority inside the turn).
    """
    request_id = record["requestId"]
    receipt.close_late_result(session, record["turnId"], request_id,
                              session._settled_code(request_id))
    return False


async def _ready_to_complete(session, record, *, extra=None) -> bool:
    """Retain staged end facts unless new material invalidates its candidate."""
    def internal_pending():
        """Whether this turn still holds material it can deliver."""
        return bool(extra and delegation.message.consumable_pending(
            session, session, record["turnId"]))

    while not session._input_settled(record["requestId"]):
        if session._closing:
            raise asyncio.CancelledError
        if session._claim_steer(record, extra=extra):
            return False
        effective = session._effective_record(record)
        ready = await delegation.wait_graph.ready_to_finish(
            session, session, record["turnId"], effective,
            interrupted=lambda: (session._turn_interrupted(record)
                                 or session._steer_pending(record)
                                 or internal_pending()))
        if ready:
            return True
        if internal_pending():
            session._defer_completion(record, extra)
            return False
        if not session._steer_pending(record):
            return False
    return False


async def _after_result(session, submission, record, specs, tools, result,
                        request=None) -> bool:
    """Close the turn on a plain completion; otherwise run the tool batch.

    `request` is the frozen request this round sent. Only the ordinary tool
    batch receives it; a plain completion does not consult it.
    """
    if session._input_settled(record["requestId"]):
        return _discard_late(session, record)
    if not result.get("toolCalls"):
        text = stop_text(result)
        if not await _ready_to_complete(session, record):
            return True
        return not session._complete_turn(submission, record, text,
                                          assistant_text=text, _response=result)
    offered = specs or (isinstance(request, dict) and request.get("tools"))
    if not offered:
        session._fail_input(submission, record, "unexpected-tool-call")
        return False

    # The main turn has no end contract. A spontaneous `end` is an ordinary
    # tool that was not offered; allowed calls in the same batch still run.
    # `request` is also the frozen answer: system recall reads it, while
    # ordinary tools still use it only for the submitter.
    return await tool_batch.run_batch(session, session._effective_record(record),
                                      tool_batch.adopted_calls(result), None,
                                      response=result, tools=tools,
                                      submitter_request=request, answer=request)


def _handler(session, submission, record, specs, tools):
    """The turn's one result handler and its terminal failure mapping.

    `request` is the frozen request when this round named a submitter input.
    A round without that id calls `handle(result)` and the default stays None.
    """

    async def handle(result, *, request=None):
        return await _after_result(session, submission, record, specs, tools,
                                   result, request=request)

    def fail(code, details=None):
        fail_or_block(session, submission, record, code, details)

    return handle, fail


def _sweep_stranded(session) -> None:
    """Close calls left running under already-closed turns (P0-2 rescue)."""
    batch = []
    receipt.stage_stranded_closures(session, session._turns, batch)
    if batch:
        session._append(batch)
        session._apply_batch(batch)


async def run_turn(session, submission, record, *, resume=None, claimed=False) -> None:
    """Drive one accepted interactive turn to its persisted terminal state.

    Rounds repeat while the model answers with tool calls: each batch
    executes under the turn's tool budget, its receipts join the history,
    and the next request carries them in order. The turn completes on a
    normal assistant reply with no tool calls, after delegated children
    that still owe a message have joined.

    `resume` is the `(request_ref, request)` pair a compaction adopted before
    the interruption: it is this turn's next round, not a new logical answer,
    so it is dispatched as frozen and only the later rounds build requests.
    The turn identity, its deadline and its remaining budget are unchanged.

    The user-tool face is captured once per turn together with the frozen
    request specs: a server-level MCP refresh that replaces the session's
    registration face mid-turn cannot silently re-parameterize the frozen
    request — the next turn of the same session resolves the new face.
    """
    tools = session.tools
    names = selected_tools(record, "main")
    if names is not None:
        allowed = set(names)
        tools = [tool for tool in tools if tool.name in allowed]
    specs = registry.request_specs(tools,
                                   system=delegation.state.specs_for(session))
    handle, fail = _handler(session, submission, record, specs, tools)
    frozen = resume
    _sweep_stranded(session)
    while not session._input_settled(record["requestId"]):
        if session._closing:
            raise asyncio.CancelledError
        if not claimed:
            try:
                await delegation.observe.before_round(
                    session, session, record["turnId"], session._effective_record(record))
                session._claim_steer(record)
            except ServiceError as error:
                fail(error.code, error.details)
                return
        claimed = False
        if session._closing:
            raise asyncio.CancelledError
        if session._turn_interrupted(record):
            return
        effective = session._effective_record(record)
        if frozen is not None:
            request_ref, request = frozen
            frozen = None
            continued = await run_frozen_round(session, effective, request_ref,
                                               request, handle, fail)
        else:
            continued = await run_round(session, session.channel,
                                        session.model_entry, effective, specs,
                                        handle, fail)
        if not continued:
            return
