"""Schemas and fixed guidance of the four coordination system tools."""

CREATE_SPEC = {
    "name": "conversation_create",
    "description": "Create an independent supervised child conversation and "
                   "return immediately with its conversationId and wait "
                   "parameters. Do independent work first, then pass the "
                   "returned wait object to conversation_observe; do not "
                   "create sleep tasks or poll snapshots.",
    "parameters": {"type": "object",
                   "properties": {"key": {"type": "string"},
                                  "target": {"type": "string"},
                                  "material": {"type": "string"}},
                   "required": ["key", "target"]},
}

OBSERVE_SPEC = {
    "name": "conversation_observe",
    "description": "Observe same-tree conversations without reading their "
                   "history. Omit conversationIds for direct children. "
                   "wait=true suspends this call without model calls until a "
                   "target finishes or a message arrives. Wait on the "
                   "original dependency ids only when they are needed next; "
                   "independent work may continue first. Do not create sleep "
                   "tasks or poll snapshots.",
    "parameters": {"type": "object",
                   "properties": {"conversationIds":
                                  {"type": "array", "items": {"type": "string"}},
                                  "wait": {"type": "boolean"}}},
}

CANCEL_SPEC = {
    "name": "conversation_cancel",
    "description": "Cancel a direct child of this turn and its descendants. "
                   "Local cancellation does not undo external side effects.",
    "parameters": {"type": "object",
                   "properties": {"conversationId": {"type": "string"}},
                   "required": ["conversationId"]},
}

MESSAGE_SPEC = {
    "name": "conversation_message",
    "description": "ask makes one independent, tool-free inquiry against the "
                   "target's closed context; send durably supplies "
                   "information for the target's next safe model boundary. "
                   "Neither grants permissions.",
    "parameters": {"type": "object",
                   "properties": {"mode": {"type": "string",
                                           "enum": ["ask", "send"]},
                                  "conversationId": {"type": "string"},
                                  "content": {"type": "string"},
                                  "artifactRef": {"type": "string", "description":
                                                "Optional in send mode. One reachable p1. continuation."}},
                   "required": ["mode", "conversationId", "content"]},
}

ALL = {spec["name"]: spec
       for spec in (CREATE_SPEC, OBSERVE_SPEC, CANCEL_SPEC, MESSAGE_SPEC)}
SYSTEM_TOOLS = tuple(ALL)


def offer(max_generation: int, generation: int) -> list:
    """The specs offered to one conversation; deep generations lose create."""
    offered = [OBSERVE_SPEC, CANCEL_SPEC, MESSAGE_SPEC]
    if generation < max_generation:
        offered.insert(0, CREATE_SPEC)
    return offered
