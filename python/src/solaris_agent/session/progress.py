"""Evaluate a declared business projection without owning execution or state."""

import inspect

from ..errors import ServiceError
from ..records.checkpoint import callback_view
from ..util.json_copy import clone


def evaluate(channel, workflow):
    """Call synchronous progress once and copy its JSON result.

    The caller owns the prospective checkpoint and its original commit batch.
    Initial admission and explicit save use this evaluator while retaining
    their own admission or invocation and final commit qualification.
    """
    try:
        projected = channel.progress(callback_view(workflow))
        if inspect.isawaitable(projected):
            if inspect.iscoroutine(projected):
                projected.close()
            raise ServiceError("invalid-progress")
        return clone(projected)
    except ServiceError:
        raise
    except Exception:
        raise ServiceError("invalid-progress") from None
