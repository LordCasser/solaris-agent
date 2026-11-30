"""Solaris Agent native Python SDK (Layers 1–5 unified Conversation runtime)."""

from .definitions import (
    DEFAULT_MAX_SETTLE_BOUNCES,
    DEFAULT_TASK_BOARD_MAX_ITEMS,
    DEFAULT_TASK_BOARD_STALE_STEPS,
    DEFAULT_TASK_BOARD_VISIBILITY,
    DEFAULT_TOOL_GROUP,
    DEFAULT_TOOL_KIND,
    LAYER7_NOTICE_NAMES,
    McpToolSource,
    ProfileDefinition,
    RESERVED_TOOL_NAMES,
    ToolDefinition,
    ToolGroupUpdate,
    define_mcp_tools,
    define_profile,
    define_tool,
)
from .errors import ModelError, ServiceError
from .llm.default_protocol import DefaultProtocol
from .records.conversation import SESSION_SCHEMA_VERSION
from .server import (
    AgentServer,
    HostSurfaceSnapshot,
    ToolGroupState,
    create_agent_server,
    intersect_group_patterns,
)
from .session import (
    ConversationHandle,
    ConversationRegistry,
    InteractionChannel,
    Session,
    WatchStream,
)
from .storage.layout import StorageOptions
from .util.time import SystemClock, clock, use_clock

__all__ = [
    "AgentServer",
    "ConversationHandle",
    "ConversationRegistry",
    "DEFAULT_MAX_SETTLE_BOUNCES",
    "DEFAULT_TASK_BOARD_MAX_ITEMS",
    "DEFAULT_TASK_BOARD_STALE_STEPS",
    "DEFAULT_TASK_BOARD_VISIBILITY",
    "DEFAULT_TOOL_GROUP",
    "DEFAULT_TOOL_KIND",
    "DefaultProtocol",
    "HostSurfaceSnapshot",
    "InteractionChannel",
    "LAYER7_NOTICE_NAMES",
    "McpToolSource",
    "ModelError",
    "ProfileDefinition",
    "RESERVED_TOOL_NAMES",
    "SESSION_SCHEMA_VERSION",
    "ServiceError",
    "Session",
    "StorageOptions",
    "SystemClock",
    "ToolDefinition",
    "ToolGroupState",
    "ToolGroupUpdate",
    "WatchStream",
    "clock",
    "create_agent_server",
    "define_mcp_tools",
    "define_profile",
    "define_tool",
    "intersect_group_patterns",
    "use_clock",
]
