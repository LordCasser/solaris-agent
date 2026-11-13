"""Public MCP tool source: declared launch command, converted tool face.

`define_mcp_tools` only freezes the declaration (lazy — nothing connects).
The host connects before assembly with `McpToolSource.connect`, which
handshakes and lists tools through
[core/tool/mcp](../core/tool/README.md) and stores that connection on the
source. Assembly stays synchronous and only converts the already listed
tools into the same `ToolDefinition` shape a local `define_tool` produces,
so the execution fact path (arguments, prepared authorization, evidence,
pairing, recovery) is shared unchanged. The `mcp` package import lives in
the runtime module; this module is importable without the optional
dependency and works on the wire types by attribute only.
"""

import copy
from dataclasses import dataclass

from ..core.tool import mcp as _mcp_runtime
from ..errors import ServiceError
from ..util.json_copy import clone

#: 0.1.0 JSON schema subset accepted for a converted tool's `parameters`;
#: any other keyword (e.g. `$schema`, `oneOf`, `additionalProperties`) at any
#: depth is a superset the conversion refuses, naming the field.
_SUBSET = ("type", "required", "properties", "items", "enum")


@dataclass(frozen=True)
class McpToolSource:
    """One declared MCP server: launch command, extra env, name prefix.

    The declaration fields stay frozen. The connection lifecycle belongs
    to this source: `connect` stores the live session and the tools it
    listed; refresh replaces that stored connection only after the new
    face validates. Assembly reads the stored connection and does not
    connect.
    """

    command: list
    env: dict | None
    name_prefix: str

    def __post_init__(self):
        # 连接不是声明字段:冻结 dataclass 只保护 command/env/prefix。
        object.__setattr__(self, "_connection", None)

    @property
    def connection(self):
        """The stored connection, or None until `connect` succeeds."""
        return self._connection

    @property
    def tools(self):
        """Tools listed by the stored connection, or None if unconnected."""
        connection = self._connection
        if connection is None:
            return None
        return connection.tools

    async def connect(self):
        """Handshake, list tools, and store the connection on this source.

        A repeated call is idempotent: while a connection is already
        stored it returns that same object and does not open another
        process, including after the connection has been closed. Reconnect
        and re-list belong to `AgentServer.refresh_mcp_tools`, which
        replaces the stored connection only after the new face validates.
        Failure stays in the `invalid-channel` family (or
        `unsupported-capability` when the optional dependency is missing)
        and stores nothing — the runtime closes a half-open connection
        before raising.
        """
        if self._connection is not None:
            return self._connection
        connection = await _mcp_runtime.connect(self)
        self._store(connection)
        return connection

    def _store(self, connection) -> None:
        """Remember a connection this source now owns.

        `connect` calls this only after handshake and listing succeed.
        Refresh calls it only after the candidate registration face
        validates, so a failed refresh leaves the previous connection.
        """
        object.__setattr__(self, "_connection", connection)


def define_mcp_tools(*, command, env=None, name_prefix="mcp_") -> McpToolSource:
    """Validate and freeze one MCP tool source declaration.

    The declaration is lazy: nothing starts or connects here. The optional
    `mcp` dependency is required already at declaration time, so a host
    missing the extras group gets one explicit error instead of an
    assembly-time surprise. Declaration shape errors follow the local
    `define_tool` refusal (`invalid-tool`).
    """
    _mcp_runtime.require_mcp()
    if (not isinstance(command, (list, tuple)) or not command
            or any(not isinstance(part, str) or not part for part in command)):
        raise ServiceError("invalid-tool")
    if env is not None and (not isinstance(env, dict)
                            or any(not isinstance(key, str)
                                   or not isinstance(value, str)
                                   for key, value in env.items())):
        raise ServiceError("invalid-tool")
    if not isinstance(name_prefix, str):
        raise ServiceError("invalid-tool")
    return McpToolSource(command=copy.deepcopy(list(command)),
                         env=copy.deepcopy(dict(env)) if env else None,
                         name_prefix=name_prefix)


def _check_subset(schema, problems, path) -> None:
    """Walk one schema depth; record every keyword outside the 0.1.0 subset."""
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
    if required is not None and (not isinstance(required, list)
                                 or any(not isinstance(key, str)
                                        for key in required)):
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


def _parameters(tool, name) -> dict:
    """The converted `parameters`: 0.1.0 subset of the MCP inputSchema.

    A missing inputSchema is the minimal object schema; a superset keyword
    anywhere in the schema refuses the conversion in the `invalid-channel`
    family with the offending field paths, never a guessed partial mapping.
    """
    schema = getattr(tool, "input_schema", None)
    if schema is None:
        return {"type": "object"}
    problems: list = []
    _check_subset(schema, problems, "$")
    if problems:
        raise ServiceError("invalid-channel", details={
            "tool": name, "unsupported": problems})
    return clone(schema)


def _execute(connection, mcp_name):
    """The tool's execute callback: one `call_tool` on the source session.

    Text content items join as the returned value; an MCP-level error result
    or any non-text content item fails the call through the existing tool
    failure codes, never fabricating a success.
    """
    async def execute(context):
        result = await connection.session.call_tool(mcp_name,
                                                    context["arguments"])
        if getattr(result, "is_error", False):
            raise ServiceError("tool-failed")
        texts = []
        for item in getattr(result, "content", ()) or ():
            if getattr(item, "type", None) != "text" \
                    or not isinstance(getattr(item, "text", None), str):
                raise ServiceError("invalid-tool-result")
            texts.append(item.text)
        return "\n".join(texts)
    return execute


def convert_face(connection, source) -> list:
    """Convert one connection's listed tools into registered definitions.

    Names gain the declared prefix; reserved names and registration conflicts
    keep their existing local refusals. `sources` carries the stable
    `mcp:<launch command>:<tool name>` identity — identical across refreshes
    of the same declaration — and `replay` is `unsafe`: MCP tools run on an
    external server, so a repeat is never presumed safe. `parse` stays unset:
    the prepared snapshot is the validated JSON object itself. Every execute
    callback rides the connection's live session.
    """
    from .tool import define_tool
    face = []
    for tool in connection.tools:
        mcp_name = getattr(tool, "name", None)
        if not isinstance(mcp_name, str) or not mcp_name:
            # `server_id` 是启动命令,只留给材料来源身份。公开 details 用
            # 宿主声明的前缀,不回显命令、参数或 env。
            raise ServiceError("invalid-channel", details={
                "toolSource": source.name_prefix,
                "reason": "mcp-tool-without-name"})
        name = f"{source.name_prefix}{mcp_name}"
        description = getattr(tool, "description", None)
        if not isinstance(description, str) or not description:
            raise ServiceError("invalid-channel", details={
                "tool": name, "reason": "mcp-tool-without-description"})
        face.append(define_tool(
            name=name, description=description,
            parameters=_parameters(tool, name),
            execute=_execute(connection, mcp_name),
            sources=[f"mcp:{connection.server_id}:{mcp_name}"],
            replay="unsafe"))
    return face
