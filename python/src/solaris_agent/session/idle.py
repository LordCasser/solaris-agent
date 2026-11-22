"""Idle wait: return once no committed fact is still open.

The judgement is the one `rewind` and `safe_points` already use —
`branches.open_work` — read here as its third consumer instead of keeping a
second state owner. The wait is write-free by construction: it records
nothing, dispatches nothing, recovers nothing, and keeps no waiter list of its
own; it only joins the driving tasks the session already holds.
"""

import asyncio

from . import branches


def _settling(session) -> list:
    """The submissions whose driving task is attached and not yet done.

    A submission without a task is a replayed delivery, and a finished task
    already wrote its terminal: neither is in-flight work, so neither is
    something this entry could wait for.
    """
    found = [submission for submission in session._submissions.values()
             if submission._task is not None and not submission._task.done()]
    driver = session._manual_driver
    if driver is not None and driver._task is not None and not driver._task.done():
        found.append(driver)
    return found


async def when_idle(session, bound) -> None:
    """Wait until this session has no open work, then return.

    The counts read committed facts, so every round re-counts after the tasks
    settle instead of trusting the flag that started the wait. `bound` is the
    session's own stop-wait bound (`session.stop_wait`), passed in so this
    module does not import its owner back.

    Two shapes end the wait:

    * the counts reach zero: the session is idle and the caller may rewind,
      fold or report;
    * the counts stay non-zero while no attached driving task is still
      running. A `blocked` checkpoint, a started close, and a pending attempt
      whose dispatch already saved its local closure are committed facts with
      no task behind them; waiting for a blocked turn to resume is `recover`'s
      job, not this entry's, and an abandoned late call must not hang the
      caller. Returning there is what keeps the wait from spinning on work
      that nothing is going to settle.

    A driving task that is still running is real in-flight work: its turn or
    input is still open, so the wait takes another round, joining again within
    the bound. A provider that ignores cancellation delays this entry exactly
    the way it delays `cancel`, and the counts only close when it does. Because
    each round waits with a bound, the entry yields between rounds instead of
    sitting in one unbounded await, so a caller can still cancel it.
    """
    while True:
        if not branches.has_open_work(branches.open_work(session)):
            return
        settling = _settling(session)
        if not settling:
            return
        await asyncio.gather(*(
            submission._join(bound(session._inputs.get(submission.request_id) or {}))
            for submission in settling))