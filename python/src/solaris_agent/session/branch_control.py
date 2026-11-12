"""Branch binding checks for cancel and interrupt-and-send control entries."""

from ..errors import ServiceError

_TIMELINE_KINDS = ("interactive", "workflow")


def capture_cancel_branch(session, branch_id):
    """Capture a control target before host authorization can reenter."""
    if branch_id is not None and (not isinstance(branch_id, str) or not branch_id):
        raise ServiceError("invalid-branch-id")
    if session.kind not in _TIMELINE_KINDS:
        if branch_id is not None:
            raise ServiceError("unsupported-capability")
        return None
    if branch_id is not None:
        return branch_id
    current = session._journal.records.get("current")
    if not isinstance(current, dict) or not isinstance(current.get("branchId"), str):
        raise ServiceError("corrupt-session", 503)
    return current["branchId"]


def require_input_branch(record, branch_id):
    """Keep an exact turn lookup bound to the input's original branch."""
    if branch_id is not None and record.get("branchId") != branch_id:
        raise ServiceError("nothing-to-cancel")


def require_current_branch(session, branch_id):
    """Reject a control commit if authorization or staging changed current."""
    if branch_id is None:
        return
    current = session._journal.records.get("current")
    if not isinstance(current, dict) or current.get("branchId") != branch_id:
        raise ServiceError("stale-branch")
