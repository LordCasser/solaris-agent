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

Optional `submitter_attestations` freezes, by the remote MCP tool name, a
host audience and two synchronous callbacks. `tools/list` cannot choose
them. A protected execute signs before it returns the `tools/call`
coroutine; the runtime attaches that token only as `_meta`. Unprotected
tools keep the original wire and never call the signer.
"""

import copy
import inspect
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from ..core.tool import mcp as _mcp_runtime
from ..errors import ServiceError
from ..util.json_copy import clone

_POLICY_FIELDS = ("audience", "sign", "project_result")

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

    `submitter_attestations` is the frozen remote-name map, or None when
    no tool on this source requires a submitter attestation.
    """

    command: list
    env: dict | None
    name_prefix: str
    submitter_attestations: Mapping | None = None

    def __post_init__(self):
        # 连接不是声明字段:冻结 dataclass 保护 command/env/prefix/策略。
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


def _sync_callback(value) -> bool:
    """A host callback that runs to completion before returning."""
    return callable(value) and not inspect.iscoroutinefunction(value)


def _freeze_attestations(value):
    """Freeze policies keyed by the remote MCP tool name.

    None and an empty map protect nothing. Each policy keeps the host
    callables and the audience string captured here; the map cannot be
    updated from `tools/list` or by mutating the caller's dict afterwards.
    """
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ServiceError("invalid-tool")
    frozen = {}
    for name, policy in value.items():
        if not isinstance(name, str) or name == "":
            raise ServiceError("invalid-tool")
        if not isinstance(policy, dict) or set(policy) != set(_POLICY_FIELDS):
            raise ServiceError("invalid-tool")
        audience = policy["audience"]
        sign = policy["sign"]
        project_result = policy["project_result"]
        if not isinstance(audience, str) or audience == "":
            raise ServiceError("invalid-tool")
        if not _sync_callback(sign) or not _sync_callback(project_result):
            raise ServiceError("invalid-tool")
        frozen[name] = MappingProxyType({
            "audience": audience,
            "sign": sign,
            "project_result": project_result,
        })
    if not frozen:
        return None
    return MappingProxyType(frozen)


def define_mcp_tools(*, command, env=None, name_prefix="mcp_",
                     submitter_attestations=None) -> McpToolSource:
    """Validate and freeze one MCP tool source declaration.

    The declaration is lazy: nothing starts or connects here. The optional
    `mcp` dependency is required already at declaration time, so a host
    missing the extras group gets one explicit error instead of an
    assembly-time surprise. Declaration shape errors follow the local
    `define_tool` refusal (`invalid-tool`).

    `submitter_attestations` maps a remote MCP tool name to
    `{audience, sign, project_result}`. Both callbacks are synchronous.
    The SDK does not choose a signature algorithm or hold a key.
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
    return McpToolSource(
        command=copy.deepcopy(list(command)),
        env=copy.deepcopy(dict(env)) if env else None,
        name_prefix=name_prefix,
        submitter_attestations=_freeze_attestations(submitter_attestations))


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


def _submitter_snapshot(value):
    """The trusted `{namespace, id}` pair, or None when it is not one.

    The same plain object dispatch copies onto the tool context: exactly
    two non-empty strings. A subclass, an extra field, or a missing field
    is not a trusted submitter, and the caller refuses before signing.
    """
    if type(value) is not dict or set(value) != {"namespace", "id"}:
        return None
    namespace = value["namespace"]
    identifier = value["id"]
    if (type(namespace) is not str or type(identifier) is not str
            or not namespace or not identifier):
        return None
    return {"namespace": namespace, "id": identifier}


def _text_id(context, key):
    """One non-empty claim string, or None."""
    value = context.get(key)
    if isinstance(value, str) and value != "":
        return value
    return None


def _close_unused(value) -> None:
    """Close a coroutine or generator that must not be awaited or resumed."""
    close = getattr(value, "close", None)
    if not callable(close):
        return
    try:
        close()
    except Exception:
        return


def _issued_token(sign, claims):
    """Ask the host to sign an independent claims snapshot.

    The object passed to `sign` is not the snapshot that will be sent.
    A refusal, a raised exception, or a value that is not a non-empty
    string becomes `submitter-attestation-failed` with no public details.
    """
    try:
        offered = clone(claims)
    except Exception:
        raise ServiceError("submitter-attestation-failed") from None
    try:
        token = sign(offered)
    except Exception:
        raise ServiceError("submitter-attestation-failed") from None
    if inspect.iscoroutine(token) or inspect.isgenerator(token):
        _close_unused(token)
        raise ServiceError("submitter-attestation-failed")
    if not isinstance(token, str) or token == "":
        raise ServiceError("submitter-attestation-failed")
    return token


def _success_text(result) -> str:
    """Join text content, or refuse an MCP error or a non-text item."""
    if getattr(result, "is_error", False):
        raise ServiceError("tool-failed")
    texts = []
    for item in getattr(result, "content", ()) or ():
        if getattr(item, "type", None) != "text" \
                or not isinstance(getattr(item, "text", None), str):
            raise ServiceError("invalid-tool-result")
        texts.append(item.text)
    return "\n".join(texts)


def _project(project_result, text) -> str:
    """Apply the host whitelist. Failure carries neither the text nor the cause."""
    try:
        projected = project_result(text)
    except Exception:
        raise ServiceError("invalid-tool-result") from None
    if inspect.iscoroutine(projected) or inspect.isgenerator(projected):
        _close_unused(projected)
        raise ServiceError("invalid-tool-result")
    if not isinstance(projected, str):
        raise ServiceError("invalid-tool-result")
    return projected


def _plain_execute(connection, mcp_name):
    """One unprotected `tools/call`: no signer and no attestation meta."""

    async def execute(context):
        result = await connection.call_tool(mcp_name, context["arguments"])
        return _success_text(result)
    return execute


def _attested_execute(connection, mcp_name, policy):
    """Sign, then return the coroutine that performs `tools/call`.

    The synchronous signer runs before this function returns. The batch
    sees `signs_before_send` and reads stop, close and deadline again
    before it awaits the coroutine, so a decision that lands inside the
    signer still sends nothing. The signer receives its own claims copy;
    the arguments closed over for the wire are a separate copy.
    """
    audience = policy["audience"]
    sign = policy["sign"]
    project_result = policy["project_result"]

    def execute(context):
        if not isinstance(context, dict):
            raise ServiceError("submitter-required")
        submitter = _submitter_snapshot(context.get("submitter"))
        if submitter is None:
            raise ServiceError("submitter-required")
        session_id = _text_id(context, "sessionId")
        request_id = _text_id(context, "requestId")
        call_ref = _text_id(context, "callRef")
        if session_id is None or request_id is None or call_ref is None:
            raise ServiceError("submitter-attestation-failed")
        try:
            arguments = clone(context["arguments"])
        except Exception:
            raise ServiceError("submitter-attestation-failed") from None
        claims = {
            "audience": audience,
            "tool": mcp_name,
            "sessionId": session_id,
            "requestId": request_id,
            "callRef": call_ref,
            "submitter": submitter,
            "arguments": arguments,
        }
        token = _issued_token(sign, claims)
        sending = clone(arguments)

        async def call():
            result = await connection.call_tool(
                mcp_name, sending, attestation=token)
            return _project(project_result, _success_text(result))
        return call()

    execute.signs_before_send = True
    return execute


def _execute(connection, mcp_name, policy=None):
    """The tool execute callback for one listed remote name."""
    if policy is None:
        return _plain_execute(connection, mcp_name)
    return _attested_execute(connection, mcp_name, policy)


def convert_face(connection, source) -> list:
    """Convert one connection's listed tools into registered definitions.

    Names gain the declared prefix; reserved names and registration conflicts
    keep their existing local refusals. `sources` carries the stable
    `mcp:<launch command>:<tool name>` identity — identical across refreshes
    of the same declaration — and `replay` is `unsafe`: MCP tools run on an
    external server, so a repeat is never presumed safe. `parse` stays unset:
    the prepared snapshot is the validated JSON object itself. Every execute
    callback rides the connection's live session. A submitter policy is
    taken from the frozen remote-name map; a name with no entry stays on
    the original wire.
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
        policies = source.submitter_attestations
        policy = None if policies is None else policies.get(mcp_name)
        face.append(define_tool(
            name=name, description=description,
            parameters=_parameters(tool, name),
            execute=_execute(connection, mcp_name, policy),
            sources=[f"mcp:{connection.server_id}:{mcp_name}"],
            replay="unsafe"))
    return face
