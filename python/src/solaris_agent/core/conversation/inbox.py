"""Unified delivery: the five segments both input paths share (design-f85).

The two record shapes stay separate on purpose: an admitted `input:<requestId>`
is a public business fact claimed when its turn starts, an `inbox:<messageId>`
is an internal coordination fact claimed when a model or tool batch closes.
What they share is the mechanism, and it lives here:

1. 定位   `deliver` runs the caller's locator; a missing or finished target
          keeps the structured error that locator raises.
2. 授权   `deliver` runs the caller's own current-authorization check for this
          target kind. A next-step delivery checks read of the material here; a
          next-turn delivery keeps create at `create_session` and execute at
          each model round, so admission adds no checkpoint of its own.
3. 接纳   the caller's `accept` stages the durable facts of its record shape.
4. 唤醒   `wakes(target)`: a next-turn delivery asks for advancement, a
          next-step one only registers and its receiver claims at a boundary.
5. claim  `claim` appends one definite pending set to the history and marks it
          claimed in the same batch.

Nothing here commits. The caller owns the commit boundary, because each record
shape must land in the batch that already carries its own facts — a send's
receipt, an input's turn record. `deliver` is an internal mechanism, not a
public API: the host surface stays `submit`/`cancel`.
"""

from .main import append_messages

NEXT_TURN = "next-turn"
NEXT_STEP = "next-step"


def deliver(target, *, locate, accept, authorize=None) -> dict:
    """Run one delivery's first four segments and report what to commit.

    `locate()` resolves the target conversation and turn, `authorize()` is the
    caller's existing action check (omitted when that check already ran at its
    own position), and `accept(location)` stages the durable facts. The result
    carries the batch, the accepted record, and the wakeup decision; the caller
    commits first and only then acts on the wakeup, because a wakeup asks for
    advancement and is not part of the admission.
    """
    location = locate()
    if authorize is not None:
        authorize()
    batch, record = accept(location)
    return {"batch": batch, "record": record, "wakeup": wakes(target)}


def wakes(target) -> bool:
    """Segment 4: whether one target kind asks its receiver to advance now."""
    return target == NEXT_TURN


def claim(batch, conversation, marks, entries) -> bool:
    """Segment 5: append one definite pending set and mark it claimed.

    `marks` are the durable revisions recording that set as claimed, `entries`
    the history messages it adds. Both land in `batch` as one commit: a crash
    before it leaves the set pending, so a restart claims it again, and a crash
    after it never re-appends, because the marks are already durable. Only the
    marks handed in are claimed, so an item accepted while the set was being
    resolved waits for the next claim. Returns whether anything was claimed.
    """
    if not marks:
        return False
    batch.extend(marks)
    append_messages(batch, conversation, entries)
    return True
