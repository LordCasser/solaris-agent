"""conversation_cancel: stop one direct child and its descendants."""

from ....errors import ServiceError
from . import child, state


async def run(session, carrier, record, call, prepared) -> dict:
    """Cancel one direct child subtree; the receipt reports its final status."""
    target = _direct_child(session, record["turnId"], prepared["conversationId"])
    if target is None:
        raise ServiceError("conversation-forbidden")
    status = target.conversation.get("status")
    if status != state.WORKING:
        return {"conversationId": prepared["conversationId"], "status": status}
    child.close_subtree(session, target, "cancelled", "cancelled")
    child.cancel_tasks(session, record["turnId"])
    return {"conversationId": prepared["conversationId"], "status": "cancelled"}


def _direct_child(session, turn_id, conversation_id):
    """The direct child of one turn carrying one conversationId, when present."""
    for carrier in state.children_of(session, turn_id):
        if carrier.conversation["conversationId"] == conversation_id:
            return carrier
    return None
