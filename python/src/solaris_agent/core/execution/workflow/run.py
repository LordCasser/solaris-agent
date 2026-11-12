"""Workflow execution: the advance loop from the checkpoint to a terminal."""

import asyncio
import inspect

from ....errors import ModelError, ServiceError
from ....records.checkpoint import callback_view
from ....util.time import seconds_until
from ..generation import fail_or_block
from ..qualification import consume_task
from .context import WorkflowContext


def _invoke(channel, workflow, context):
    """Call the host advance with the current checkpoint; sync and async both work."""
    outcome = channel.advance(callback_view(workflow), context)
    if inspect.isawaitable(outcome):
        return outcome
    return None


async def _await_phase(outcome, context, record):
    """The original driver owns this one host wait; cancellation is bounded."""
    phase = asyncio.ensure_future(outcome)
    phase.add_done_callback(consume_task)
    context._tasks[phase] = context._tasks.get(phase, 0) + 1
    deadline = record.get("deadlineAt")
    timeout = None if deadline is None else max(0.0, seconds_until(deadline))
    done, _pending = await asyncio.wait(
        (phase, context._revoked), timeout=timeout,
        return_when=asyncio.FIRST_COMPLETED)
    if phase in done:
        return phase.result()
    if context._revoked in done:
        # The local investigation failure already saved its original cause.
        if context._session._input_settled(record["requestId"]):
            return
        if context._session._closing:
            raise asyncio.CancelledError
        raise ServiceError(context._revoked.result() or "invalid-workflow-call")
    raise ServiceError("deadline")


async def _cleanup(context, record):
    """Cancel original tasks and observe them without an unbounded gather."""
    context._revoke()
    current = asyncio.current_task()
    tasks = set(context._tasks)
    tasks.update(context._session._workflow_child_tasks(record))
    pending = {task for task in tasks if task is not current and not task.done()}
    for task in pending:
        task.add_done_callback(consume_task)
        task.cancel()
    if pending:
        try:
            await asyncio.wait(pending,
                               timeout=context._session._workflow_stop_wait(record))
        finally:
            # Fees/unknown outcomes belong to Session, not to revoked views.
            context._session._record_stop_unknown(record["requestId"])


async def run_workflow(session, submission, record) -> None:
    """Advance by invocation, revoke first on every exit, then finitely drain."""
    channel = session.channel
    while not session._input_settled(record["requestId"]):
        context = WorkflowContext(session, submission, record)
        try:
            context._execution_check()
            outcome = _invoke(channel, session._workflow, context)
            if outcome is not None:
                await _await_phase(outcome, context, record)
            if context._active_investigations:
                raise ServiceError("invalid-workflow-call")
        except asyncio.CancelledError:
            context._revoke()
            raise
        except (TimeoutError, ModelError, ServiceError) as error:
            context._revoke()
            code = "deadline" if isinstance(error, TimeoutError) else error.code
            # A cause that carried a diagnostic keeps it into the input
            # terminal; the terminal applies the same narrow shape gate the
            # attempt record used, so a plain code keeps its old form.
            fail_or_block(session, submission, record, code,
                          getattr(error, "details", None))
            return
        except BaseException:
            context._revoke()
            raise
        finally:
            await _cleanup(context, record)
        if session._input_settled(record["requestId"]):
            return
        if not context._changed:
            session._fail_input(submission, record, "workflow-no-progress")
            return
