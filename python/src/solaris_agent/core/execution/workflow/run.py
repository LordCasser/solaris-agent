"""Workflow execution: the advance loop from the checkpoint to a terminal."""

import asyncio
import inspect

from ....errors import ModelError, ServiceError
from ....util.json_copy import clone
from ..generation import fail_or_block
from .context import WorkflowContext


def _invoke(channel, workflow, context):
    """Call the host advance with the current checkpoint; sync and async both work."""
    outcome = channel.advance(clone(workflow), context)
    if inspect.isawaitable(outcome):
        return outcome
    return None


async def run_workflow(session, submission, record) -> None:
    """Drive one accepted workflow input by invoking advance per phase.

    Each invocation hands the host the latest committed checkpoint and a
    fresh WorkflowContext; phases persist through `ctx.save`, the terminal
    through `ctx.finish`. An advance that returns without persisting
    anything cannot loop forever: the input fails with `workflow-no-progress`.
    Every error — model, service, or authorization — maps through
    fail_or_block so the input always reaches a persisted terminal.
    """
    channel = session.channel
    while not session.input_settled(record["requestId"]):
        context = WorkflowContext(session, submission, record)
        try:
            outcome = _invoke(channel, session._workflow, context)
            if outcome is not None:
                await outcome
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            fail_or_block(session, submission, record, "deadline")
            return
        except ModelError as error:
            fail_or_block(session, submission, record, error.code)
            return
        except ServiceError as error:
            fail_or_block(session, submission, record, error.code)
            return
        finally:
            context._closed = True
        if session.input_settled(record["requestId"]):
            return
        if not context._changed:
            session.fail_input(submission, record, "workflow-no-progress")
            return
