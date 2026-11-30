"""Solaris Agent native Python SDK (Layers 1–5 unified Conversation runtime)."""

from .definitions import (
    McpToolSource,
    ProfileDefinition,
    ToolDefinition,
    define_mcp_tools,
    define_profile,
    define_tool,
)
from .errors import ModelError, ServiceError
from .server import AgentServer, create_agent_server
from .session import (
    ConversationHandle,
    ConversationRegistry,
    InteractionChannel,
    Session,
    WatchStream,
)
from .util.time import SystemClock, clock, use_clock

__all__ = [
    "AgentServer",
    "ConversationHandle",
    "ConversationRegistry",
    "InteractionChannel",
    "McpToolSource",
    "ModelError",
    "ProfileDefinition",
    "ServiceError",
    "Session",
    "SystemClock",
    "ToolDefinition",
    "WatchStream",
    "clock",
    "create_agent_server",
    "define_mcp_tools",
    "define_profile",
    "define_tool",
    "use_clock",
]
