"""Loop execution: one scheduled round driven as an ordinary workflow input."""

from ..workflow import run_workflow


async def run_loop(session, submission, record) -> None:
    """Drive one loop round to its persisted terminal.

    A round owns its own submission, checkpoint, and conversation tree, so it
    is an ordinary workflow input and is driven unchanged. The schedule moves
    in the same batch as the round's terminal (`session/loop.py`), so nothing
    here remembers a timer: a settled, failed, or blocked round already
    carries the next point it leaves behind. A failed round is not retried in
    place — the next round is simply the next fixed point.
    """
    await run_workflow(session, submission, record)
