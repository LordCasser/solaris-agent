"""Interactive turn execution: history assembly, attempts, tool batches, commit."""

from ..conversation import delegation
from ..tool import batch as tool_batch
from ..tool import receipt
from ..tool import registry
from .generation import fail_or_block, stop_text
from .round import run_round


def _discard_late(session, record) -> bool:
    """Drop one model result that landed after its input settled.

    The saved decision already won: nothing dispatches, and anything the
    late batch had committed into history closes with the settling cause so
    the pairing invariant survives (stop priority inside the turn).
    """
    request_id = record["requestId"]
    receipt.close_late_result(session, record["turnId"], request_id,
                              session.settled_code(request_id))
    return False


async def _after_result(session, submission, record, specs, result) -> bool:
    """Close the turn on a plain completion; otherwise run the tool batch."""
    if session.input_settled(record["requestId"]):
        return _discard_late(session, record)
    if not result.get("toolCalls"):
        text = stop_text(result)
        if not await delegation.wait_graph.ready_to_finish(
                session, session, record["turnId"], record):
            return True
        session.complete_turn(submission, record, text, assistant_text=text)
        return False
    if not specs:
        session.fail_input(submission, record, "unexpected-tool-call")
        return False

    async def complete(output, extra):
        if not await delegation.wait_graph.ready_to_finish(
                session, session, record["turnId"], record):
            session.journal.append(extra)
            session.apply_batch(extra)
            return True
        session.complete_turn(submission, record, output, extra=extra)
        return False

    return await tool_batch.run_batch(session, record,
                                      tool_batch.adopted_calls(result), complete)


async def _round(session, submission, record, specs) -> bool:
    """Drive one model round of the main conversation."""

    async def handle(result):
        return await _after_result(session, submission, record, specs, result)

    def fail(code):
        fail_or_block(session, submission, record, code)

    return await run_round(session, session.channel, session.model_entry, record,
                           specs, handle, fail)


def _sweep_stranded(session) -> None:
    """Close calls left running under already-closed turns (P0-2 rescue)."""
    batch = []
    receipt.stage_stranded_closures(session, session._turns, batch)
    if batch:
        session.journal.append(batch)
        session.apply_batch(batch)


async def run_turn(session, submission, record) -> None:
    """Drive one accepted interactive turn to its persisted terminal state.

    Rounds repeat while the model answers with tool calls: each batch
    executes serially under the turn's tool budget, its receipts join the
    history, and the next request carries them in order. A standalone end
    call completes the turn with its validated arguments as the output, and
    a plain completion first joins the turn's delegated children.
    """
    specs = registry.request_specs(session.tools,
                                   system=delegation.state.specs_for(session))
    _sweep_stranded(session)
    while not session.input_settled(record["requestId"]):
        await delegation.observe.before_round(session, session, record["turnId"],
                                              record)
        if not await _round(session, submission, record, specs):
            return
