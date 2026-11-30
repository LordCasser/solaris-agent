"""Public MCP tool source: declared launch command and converted ToolDefinition list.

Business IAM / submitter attestations are removed per Layer 1 contract; MCP
tools execute through the same ``ToolDefinition`` path as local domain tools.
"""

import copy
from dataclasses import dataclass
from typing import Any

from ..core.tool import mcp as _mcp_runtime
from ..errors import ServiceError
from ..util.json_copy import clone

_SUBSET = ("type", "required", "properties", "items", "enum", "description")


@dataclass(frozen=True)
class McpToolSource:
    """One declared stdio MCP tool source."""

    command: list[str]
    env: dict[str, str] | None
    name_prefix: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "_connection", None)

    @property
    def connection(self) -> Any:
        return self._connection

    @property
    def tools(self) -> Any:
        conn = self._connection
        return None if conn is None else conn.tools

    async def connect(self) -> Any:
        if self._connection is not None:
            return self._connection
        conn = await _mcp_runtime.connect(self)
        self._store(conn)
        return conn

    def _store(self, connection: Any) -> None:
        object.__setattr__(self, "_connection", connection)


def define_mcp_tools(
    *,
    command: list[str] | tuple[str, ...],
    env: dict[str, str] | None = None,
    name_prefix: str = "mcp_",
) -> McpToolSource:
    """Validate and freeze one optional stdio MCP tool source."""
    _mcp_runtime.require_mcp()
    if (
        not isinstance(command, (list, tuple))
        or not command
        or any(not isinstance(part, str) or not part for part in command)
    ):
        raise ServiceError("invalid-tool")
    if env is not None and (
        not isinstance(env, dict)
        or any(not isinstance(k, str) or not isinstance(v, str) for k, v in env.items())
    ):
        raise ServiceError("invalid-tool")
    if not isinstance(name_prefix, str):
        raise ServiceError("invalid-tool")
    return McpToolSource(
        command=copy.deepcopy(list(command)),
        env=copy.deepcopy(dict(env)) if env else None,
        name_prefix=name_prefix,
    )


def _check_subset(schema: Any, problems: list[str], path: str) -> None:
    if not isinstance(schema, dict):
        problems.append(path)
        return
    for keyword in schema:
        if keyword not in _SUBSET:
            problems.append(f"{path}.{keyword}")
    declared = schema.get("type")
    if declared is not None and not isinstance(declared, str):
        problems.append(f"{path}.type")
    required = schema.get("required")
    if required is not None and (
        not isinstance(required, list) or any(not isinstance(k, str) for k in required)
    ):
        problems.append(f"{path}.required")
    properties = schema.get("properties")
    if properties is not None:
        if not isinstance(properties, dict):
            problems.append(f"{path}.properties")
        else:
            for key, sub in properties.items():
                _check_subset(sub, problems, f"{path}.properties.{key}")
    items = schema.get("items")
    if items is not None:
        _check_subset(items, problems, f"{path}.items")
    enum = schema.get("enum")
    if enum is not None and not isinstance(enum, list):
        problems.append(f"{path}.enum")


def _parameters(tool: Any, name: str) -> dict[str, Any]:
    schema = getattr(tool, "input_schema", None)
    if schema is None:
        return {"type": "object"}
    problems: list[str] = []
    _check_subset(schema, problems, "$")
    if problems:
        raise ServiceError("invalid-profile", details={"tool": name, "unsupported": problems})
    return clone(schema)


def _success_text(result: Any) -> str:
    if getattr(result, "is_error", False):
        raise ServiceError("tool-failed")
    texts: list[str] = []
    for item in getattr(result, "content", ()) or ():
        if getattr(item, "type", None) != "text" or not isinstance(getattr(item, "text", None), str):
            raise ServiceError("invalid-tool")
        texts.append(item.text)
    return "\n".join(texts)


def convert_face(connection: Any, source: McpToolSource) -> list[Any]:
    """Convert listed MCP tools into unified ToolDefinition instances."""
    from .tool import define_tool

    face = []
    for tool in connection.tools:
        mcp_name = getattr(tool, "name", None)
        if not isinstance(mcp_name, str) or not mcp_name:
            raise ServiceError(
                "invalid-profile",
                details={"toolSource": source.name_prefix, "reason": "mcp-tool-without-name"},
            )
        name = f"{source.name_prefix}{mcp_name}"
        description = getattr(tool, "description", None)
        if not isinstance(description, str) or not description:
            raise ServiceError(
                "invalid-profile",
                details={"tool": name, "reason": "mcp-tool-without-description"},
            )

        async def _execute(args: Any, _ctx: Any, _conn: Any = connection, _mname: str = mcp_name) -> str:
            result = await _conn.call_tool(_mname, args)
            return _success_text(result)

        face.append(
            define_tool(
                name=name,
                description=description,
                parameters=_parameters(tool, name),
                execute=_execute,
                replay="unsafe",
                idempotent=False,
                kind="mcp",
            )
        )
    return face
