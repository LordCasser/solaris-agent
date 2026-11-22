"""In-process runtime assembly: server creation, cold load, recovery, close."""

import copy
import shutil
from pathlib import Path

from ..core.conversation import init_changes
from ..core.tool import mcp as mcp_runtime
from ..core.tool import registry as tool_registry
from ..definitions import (GenerationChannel, InteractiveChannel, LoopChannel,
                           WorkflowChannel, WorkflowConfiguration, split_model,
                           validate_provider)
from ..definitions.configuration import freeze_surface
from ..definitions.delegation import Delegation
from ..definitions.mcp_tool import McpToolSource, convert_face
from ..definitions.tool import RESERVED_NAMES, ToolDefinition
from ..errors import ServiceError
from ..llm import ChatCompletions
from ..records import binding as binding_records
from ..records import loop as loop_records
from ..session import Session, require_authority, watch
from ..session.skills import capture_skills, remove_snapshot
from ..session.branches import has_open_work, open_work
from ..session.loop import record_holds_no_wait
from ..session.session import _tool_limit_snapshot
from ..session.commit import decorate_timeline
from ..storage import Journal, VolumeLock
from ..util.ids import is_uuid
from ..util.json_copy import clone
from ..util.time import now
from .implementation import implementation_descriptor, implementation_hash

#: 已接受删除的会话在 Journal 里的墓碑记录键:先于文件清理提交,使
#: 清理中断的残件不再作为有效 session 被 list/open/create 呈现。
DELETED_KEY = "deleted"


def _resolve_model(catalog, model) -> tuple:
    """Resolve one model key against the provider catalog."""
    provider_id, model_id = split_model(model)
    provider = catalog.get(provider_id)
    if provider is None:
        raise ServiceError("unknown-provider")
    entry = next((item for item in provider["models"] if item["id"] == model_id), None)
    if entry is None:
        raise ServiceError("invalid-model")
    return provider, entry


def _conversation_face(declared, registry, ceiling):
    """Assembly resolution of one conversation's three-valued tools."""
    return tool_registry.resolve_conversation_tools(
        declared, registry, ceiling, reject_unknown=True)


def _require_deferred(names, face, registry) -> None:
    """Reject a deferred name that is repeated, reserved, unregistered, or
    outside the position's static ordinary ceiling.

    `face` is that ceiling after the channel cap: an inherited configuration
    uses the registry, an explicit list uses that intersection, and an
    interactive channel uses its declared `tools`.
    """
    if not names:
        return
    allowed = set(face)
    seen = set()
    for name in names:
        if (name in seen or name in RESERVED_NAMES or name not in registry
                or name not in allowed):
            raise ServiceError("invalid-channel")
        seen.add(name)


def _workflow_configurations(catalog, registry, channel) -> dict:
    """Resolve one workflow channel's configurations to runnable bindings.

    Each named configuration resolves its own provider and model entry.
    Omitted `tools` inherits every registered user tool, because a workflow
    or loop channel has no channel-level ceiling. `[]` selects none. An
    explicit list intersects that face; an unregistered name rejects with
    `invalid-channel`. `deferredTools` validates against that same face.
    Direct requests still sample without tools.
    """
    configurations = {}
    for name, config in channel.execute["configurations"].items():
        provider, entry = _resolve_model(catalog, config.model)
        face = _conversation_face(config.tools, registry, None)
        _require_deferred(config.deferred_tools,
                          [tool.name for tool in face], registry)
        configurations[name] = (config, entry, provider, face)
    return configurations


def _delegation_binding(catalog, registry, declaration, ceiling) -> dict:
    """Resolve one channel's delegation targets to runnable bindings.

    `ceiling` is the interactive channel's resolved user tools, or None
    when the channel has no tool ceiling and the target inherits the
    registry. The target declaration uses the same three states as a
    workflow configuration, and its `deferredTools` validates against its
    own resolved face.
    """
    targets = {}
    for name, config in declaration.targets.items():
        provider, entry = _resolve_model(catalog, config.model)
        face = _conversation_face(config.tools, registry, ceiling)
        _require_deferred(config.deferred_tools,
                          [tool.name for tool in face], registry)
        targets[name] = (config, entry, provider, face)
    return {"targets": targets, "maxGeneration": declaration.max_generation,
            "maxChildren": declaration.max_children}


def _tool_sources(tools, configurations, delegation) -> dict:
    """Copy original read sources from the resolved dispatchable tool faces."""
    sources = {name: [] for name in RESERVED_NAMES}
    faces = [tools]
    faces.extend(binding[3] for binding in configurations.values())
    if delegation is not None:
        faces.extend(binding[3] for binding in delegation["targets"].values())
    for face in faces:
        for tool in face:
            sources[tool.name] = list(tool.sources)
    return sources


def _metadata_value(metadata):
    """Validate optional create metadata: omitted stays absent, objects pass.

    An explicit non-object is the contract's `invalid-metadata` refusal; the
    check runs before any persistence, so a refused create leaves no file,
    no session and no initialization record.
    """
    if metadata is None or isinstance(metadata, dict):
        return metadata
    raise ServiceError("invalid-metadata")


def _clear_session_files(journal) -> None:
    """Clear one removed session's journal file and its artifact directory.

    Called only after the removal is committed (the tombstone is already in
    the journal), so a failure here leaves an already-removed session whose
    leftover files no entry presents as valid.
    """
    path = journal.path
    artifacts = path.with_name(path.stem + ".artifacts")
    journal.close()
    try:
        path.unlink()
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    try:
        shutil.rmtree(artifacts)
    except FileNotFoundError:
        pass
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    remove_snapshot(path)


def _principal_key(principal):
    """Owner identity of a principal: its namespace and id, else None."""
    if not isinstance(principal, dict):
        return None
    namespace = principal.get("namespace")
    identifier = principal.get("id")
    if not isinstance(namespace, str) or not isinstance(identifier, str):
        return None
    return (namespace, identifier)


def _close_quietly(journal) -> None:
    """Release a rejected journal's handle without masking the rejection reason."""
    try:
        journal.close()
    except ServiceError:
        pass


def _mcp_registration(sources) -> list:
    """Convert each already-connected MCP source into a registration face.

    Assembly does not connect. An unconnected source refuses with
    `invalid-channel` and names the declared `name_prefix`, not the launch
    command; conversion keeps the existing reserved-name and conflict
    refusals. Nothing here opens or closes a connection — the source owns
    that lifecycle — so a refused assembly leaves the host's connections as
    they were and creates no server.
    """
    faces = []
    for source in sources:
        if not isinstance(source, McpToolSource):
            raise ServiceError("invalid-tool")
        connection = source.connection
        if connection is None:
            # 公开 details 只用宿主声明的前缀。启动命令、参数和 env 可能含
            # 凭证,不进入这条拒绝。
            raise ServiceError("invalid-channel", details={
                "toolSource": source.name_prefix,
                "reason": "mcp-source-not-connected"})
        faces.append((connection, convert_face(connection, source)))
    return faces


def _container_snapshot(container):
    """Copy one assembly container without copying the objects inside it.

    A later append, clear, or item replacement on the host's list or dict
    must not retarget the server. The elements stay the caller's objects:
    connected MCP sources remain the instances `refresh_mcp_tools` manages,
    and callbacks stay on the definitions the host already adopted. Shapes
    this function does not copy are left unchanged so the existing validator
    still reports them.
    """
    if isinstance(container, dict):
        return dict(container)
    if isinstance(container, (list, tuple)):
        return list(container)
    return container


def _adopt_configuration(config):
    """Copy one configuration and its nested JSON."""
    end = None if config.end is None else copy.deepcopy(config.end)
    deferred = getattr(config, "deferred_tools", None)
    return WorkflowConfiguration(
        config.name, config.model, config.instructions,
        copy.deepcopy(config.sampling), copy.deepcopy(config.tools), end,
        None if deferred is None else copy.deepcopy(deferred))


def _adopt_delegation(delegation):
    """Copy delegation bounds and each target configuration."""
    if not isinstance(delegation, Delegation):
        return delegation
    targets = {name: _adopt_configuration(config)
               for name, config in delegation.targets.items()}
    return Delegation(delegation.max_generation, delegation.max_children,
                      targets)


def _adopt_channel(channel):
    """Copy one channel declaration without copying its callbacks.

    Nested JSON is deep-copied. `initial`, `advance`, `read_output`, and
    `progress` stay the host's callables. A non-channel is returned as it
    is, so the existing assembly checks still report it.
    """
    if not isinstance(channel, (GenerationChannel, InteractiveChannel,
                                WorkflowChannel, LoopChannel)):
        return channel
    adopted = copy.copy(channel)
    adopted.limits = copy.deepcopy(channel.limits)
    sampling = getattr(channel, "sampling", None)
    if sampling is not None:
        adopted.sampling = copy.deepcopy(sampling)
    tools = getattr(channel, "tools", None)
    if tools is not None:
        adopted.tools = copy.deepcopy(tools)
    deferred = getattr(channel, "deferred_tools", None)
    if deferred is not None:
        adopted.deferred_tools = copy.deepcopy(deferred)
    execute = getattr(channel, "execute", None)
    configurations = None
    if isinstance(execute, dict):
        configurations = execute.get("configurations")
    if isinstance(configurations, dict):
        adopted.execute = {"configurations": {
            name: _adopt_configuration(config)
            for name, config in configurations.items()}}
    delegation = getattr(channel, "delegation", None)
    if delegation is not None:
        adopted.delegation = _adopt_delegation(delegation)
    surface = getattr(channel, "configuration", None)
    if surface is not None:
        adopted.configuration = copy.deepcopy(surface)
    declaration = getattr(channel, "configuration_declaration", None)
    adopted.configuration_declaration = (
        None if declaration is None else copy.deepcopy(declaration))
    identifiers = getattr(channel, "knowledge_ids", None)
    adopted.knowledge_directory = getattr(channel, "knowledge_directory", None)
    adopted.knowledge_ids = None if identifiers is None else list(identifiers)
    entries = getattr(channel, "discoverable_entries", None)
    adopted.discoverable_entries = (
        None if entries is None else copy.deepcopy(entries))
    adopted.discoverable_directory = getattr(
        channel, "discoverable_directory", None)
    adopted.catalog_budget_tokens = getattr(
        channel, "catalog_budget_tokens", None)
    return adopted


def _adopt_channels(channels):
    """Copy channel declarations inside an already snapshotted list."""
    if not isinstance(channels, list):
        return channels
    return [_adopt_channel(channel) for channel in channels]


def _adopt_tool(tool):
    """Copy one tool declaration; its callbacks stay the host's objects."""
    if not isinstance(tool, ToolDefinition):
        return tool
    return ToolDefinition(
        tool.name, tool.description, copy.deepcopy(tool.parameters),
        tool.parse, tool.execute, tool.to_model,
        copy.deepcopy(tool.sources), tool.replay)


def _adopt_tools(tools):
    """Copy tool declarations inside an already snapshotted list."""
    if not isinstance(tools, list):
        return tools
    return [_adopt_tool(tool) for tool in tools]


def create_agent_server(*, data_dir, channels, providers, authorize,
                        resolve_credential, protocol=None,
                        registered_tools=None, mcp_sources=None):
    """Validate deployment declarations and assemble one in-process server.

    Assembly is synchronous. `registered_tools` is the server-level tool
    registry; an interactive channel's declared `tools` names resolve
    against it (an unregistered name rejects with `invalid-channel`), and
    the resolved list is that channel's user-tool upper bound. A workflow
    or loop configuration omits `tools` to inherit the whole registry,
    uses `[]` for no user tools, or intersects an explicit list with that
    face. Delegation targets do the same, under the interactive ceiling
    when the channel has one. Once every binding is resolved, each adopted
    channel's public configuration surface is frozen again over those
    faces, so a `tools` option and its host default never exceed the tools
    the conversation really has (see `_rebuilt_surfaces`).

    `mcp_sources` are MCP tool sources the host already connected with
    `source.connect()`. Assembly resolves the registration face from the
    tools each source has listed and intersects that face with
    `channel.tools`. An unconnected source rejects with `invalid-channel`
    naming the declared `name_prefix`, before any session exists.
    """
    if not callable(authorize) or not callable(resolve_credential):
        raise ServiceError("invalid-callbacks")
    channels = _container_snapshot(channels)
    providers = _container_snapshot(providers)
    if registered_tools is not None:
        registered_tools = _container_snapshot(registered_tools)
    if mcp_sources is not None:
        mcp_sources = _container_snapshot(mcp_sources)
    channels = _adopt_channels(channels)
    registered_tools = _adopt_tools(registered_tools)
    catalog = {}
    for provider in providers:
        checked = validate_provider(provider)
        if checked["id"] in catalog:
            raise ServiceError("invalid-provider-id")
        catalog[checked["id"]] = checked
    sources = list(mcp_sources) if mcp_sources is not None else []
    connections = _mcp_registration(sources)
    registry = tool_registry.build_registry(
        list(registered_tools or [])
        + [tool for _connection, face in connections for tool in face])
    bindings = _channel_bindings(catalog, registry, channels)
    _adopt_surfaces(bindings, _rebuilt_surfaces(bindings))
    directory = Path(data_dir)
    directory.mkdir(parents=True, exist_ok=True)
    return AgentServer(data_dir=directory, bindings=bindings, authorize=authorize,
                       resolve_credential=resolve_credential,
                       protocol=protocol if protocol is not None else ChatCompletions(),
                       registered_tools=registered_tools,
                       mcp_connections=connections)


def _channel_bindings(catalog, registry, channels) -> dict:
    """Resolve every channel to its runnable binding over one registry.

    Interactive channels resolve their declared tool names against the
    registry (an unregistered name refuses with `invalid-channel`); that
    face is the ceiling for their delegation targets. Workflow and loop
    channels have no channel ceiling, so a configuration or target that
    omits `tools` inherits the registry. The implementation identity hashes
    declared tool names, not this resolved face, so a later registry
    refresh cannot move it.
    """
    bindings = {}
    for channel in channels:
        if channel.name in bindings:
            raise ServiceError("invalid-channel-id")
        provider = None
        entry = None
        tools = []
        configurations = {}
        delegation = None
        ceiling = None
        if channel.kind == "interactive":
            _provider, entry = _resolve_model(catalog, channel.model)
            provider = _provider
            tools = tool_registry.channel_tools(channel, registry)
            ceiling = tools
            _require_deferred(getattr(channel, "deferred_tools", None),
                              [tool.name for tool in tools], registry)
        elif channel.kind in ("workflow", "loop"):
            configurations = _workflow_configurations(catalog, registry, channel)
        else:
            _provider, entry = _resolve_model(catalog, channel.model)
            provider = _provider
        if getattr(channel, "delegation", None) is not None:
            delegation = _delegation_binding(
                catalog, registry, channel.delegation, ceiling)
        available_hash = implementation_hash(implementation_descriptor(
            channel, provider, entry, tools, configurations, delegation))
        bindings[channel.name] = (channel, provider, entry, tools, configurations,
                                  delegation, available_hash)
    return bindings


def _effective_faces(channel, tools, configurations, delegation) -> dict:
    """The user tool names each configuration selector really has.

    `main` is an interactive channel's resolved user tools, each workflow or
    loop configuration is its binding's face, and `delegate:<target>` is the
    target binding's face. Generation opens no tool selector.
    """
    faces = {}
    if channel.kind == "interactive":
        faces["main"] = [tool.name for tool in tools]
    for name, binding in configurations.items():
        faces[name] = [tool.name for tool in binding[3]]
    for name, binding in (delegation or {}).get("targets", {}).items():
        faces["delegate:" + name] = [tool.name for tool in binding[3]]
    return faces


def _rebuilt_surfaces(bindings) -> dict:
    """Re-freeze each adopted channel's public surface over its tool faces.

    The definition-time surface cannot open `tools` on a conversation that
    omitted them, and elsewhere it only knows the declared ceiling. Once a
    binding set is resolved, a channel's public surface is built again: a
    `tools` option stays within the effective face and its host default
    becomes that face itself. Only the adopted copy is meant to change — the
    host's declaration, its defaults and the implementation hash (which
    hashes declared names) keep what the deployment declared.

    This only computes the surfaces, so a caller that is replacing a whole
    binding set (an MCP refresh) can validate everything before anything is
    adopted. `_adopt_surfaces` installs the result.
    """
    surfaces = {}
    for name, binding in bindings.items():
        (channel, _provider, _entry, tools, configurations, delegation,
         _hash) = binding
        declaration = getattr(channel, "configuration_declaration", None)
        if declaration is None:
            continue
        surfaces[name] = freeze_surface(
            channel, declaration,
            effective=_effective_faces(channel, tools, configurations,
                                       delegation))
    return surfaces


def _adopt_surfaces(bindings, surfaces) -> None:
    """Install rebuilt public surfaces on the channels these bindings hold.

    Sessions born afterwards freeze the new surface into their own record;
    an existing session keeps the snapshot it created with, so a refresh
    never rewrites an admitted selection. This shares the atomic segment of
    the caller's binding swap and must not be split across an await.
    """
    for name, surface in surfaces.items():
        bindings[name][0].configuration = surface


def _resolved(names, registry) -> list:
    """The declared names ∩ registry, preserving declaration order."""
    return [registry[name] for name in names if name in registry]


def _refreshed_binding(binding, registry) -> tuple:
    """One channel's binding re-resolved after an MCP refresh.

    Refresh-time resolution drops a name the registry no longer lists
    instead of refusing the refresh; calls to it land on the existing
    `tool-not-allowed` semantics. An omitted conversation declaration
    inherits the current ceiling again (the whole registry for workflow
    and loop, the re-resolved channel tools for an interactive target).
    The implementation identity is recomputed from the declarations, not
    this face: a refresh that adds, drops or re-schemas a tool leaves the
    deployed hash unchanged.
    """
    channel, provider, entry, _tools, configurations, delegation, _hash = binding
    tools = (_resolved(channel.tools, registry)
             if channel.kind == "interactive" else [])
    ceiling = tools if channel.kind == "interactive" else None

    def face(declared):
        return tool_registry.resolve_conversation_tools(
            declared, registry, ceiling, reject_unknown=False)

    configurations = {name: (config, config_entry, config_provider,
                             face(config.tools))
                      for name, (config, config_entry, config_provider, _face)
                      in configurations.items()}
    if delegation is not None:
        delegation = {"targets": {name: (config, config_entry, config_provider,
                                         face(config.tools))
                                  for name, (config, config_entry,
                                             config_provider, _face)
                                  in delegation["targets"].items()},
                      "maxGeneration": delegation["maxGeneration"],
                      "maxChildren": delegation["maxChildren"]}
    available_hash = implementation_hash(implementation_descriptor(
        channel, provider, entry, tools, configurations, delegation))
    return (channel, provider, entry, tools, configurations, delegation,
            available_hash)



def _capture_skills(definition, record, journal) -> None:
    """Scan the declared directories once and store the snapshot beside the
    journal. See `session.skills.capture_skills` for the union scan rules."""
    capture_skills(definition, record, journal.path)


class AgentServer:
    """Registry of live sessions over one volume-locked data directory.

    A server owns its volume lock from assembly until `close()` completes or
    the process exits: it anchors itself against garbage collection, so
    dropping every reference without closing keeps the volume owned and
    another server on the same volume is refused. Hosts must close servers
    explicitly; there is no `__del__` fallback.
    """

    _owners = set()

    def __init__(self, *, data_dir, bindings, authorize, resolve_credential,
                 protocol, registered_tools=None, mcp_connections=None):
        self._data_dir = data_dir
        self._bindings = bindings
        self._authorize = authorize
        self._resolve_credential = resolve_credential
        self._protocol = protocol
        self._local_tools = list(registered_tools or [])
        self._mcp = {id(connection.source): (connection, face)
                     for connection, face in (mcp_connections or [])}
        self._lock = VolumeLock(data_dir)
        self._closed = False
        self._sessions = {}
        AgentServer._owners.add(self)

    async def refresh_mcp_tools(self, source) -> dict:
        """Reconnect one declared MCP source and replace its registered face.

        Reconnects, re-lists and re-converts, then rebuilds the whole
        registration face: the refreshed source's new definitions replace its
        old ones, every other source and the local registrations stay
        untouched, and each channel's face re-resolves as its declared names
        ∩ the new registry. Each adopted channel's public configuration
        surface is rebuilt over the refreshed faces in that same commit, so
        a session created afterwards opens exactly the tools the channel now
        has; a session created earlier keeps the surface snapshot it froze.
        Only after the complete candidate registry and bindings validate does
        the swap commit — live sessions move onto the new faces for their
        NEXT model round, while a turn already driving keeps the face its
        specs froze with, so a frozen request never silently switches
        parameters. Any failure keeps the entire old face and raises (`invalid-channel` family for a broken connection;
        conversion keeps the existing reserved-name and conflict refusals) —
        never a half update. The source stores the replacement only then.
        In-flight `call_tool`s on the previous connection drain before it
        closes, so a frozen request already inside a call is not cut off.
        `aclose` itself still closes immediately and does not drain. A
        second `source.connect()` is not a refresh: it returns the stored
        connection. Returns the tool-name diff against the replaced face:
        `{"added": [...], "removed": [...]}`, sorted.
        """
        if self._closed:
            raise ServiceError("server-closed")
        if not isinstance(source, McpToolSource):
            raise ServiceError("invalid-tool")
        current = self._mcp.get(id(source))
        if current is None:
            raise ServiceError("invalid-channel", details={
                "reason": "unknown-mcp-source"})
        old_connection, old_face = current
        connection = await mcp_runtime.connect(source)
        try:
            face = convert_face(connection, source)
            candidate = list(self._local_tools)
            for key, (_existing, existing_face) in self._mcp.items():
                candidate.extend(face if key == id(source) else existing_face)
            registry = tool_registry.build_registry(candidate)
            bindings = {name: _refreshed_binding(binding, registry)
                        for name, binding in self._bindings.items()}
            surfaces = _rebuilt_surfaces(bindings)
        except BaseException:
            await connection.aclose()
            raise
        self._bindings = bindings
        _adopt_surfaces(bindings, surfaces)
        self._mcp[id(source)] = (connection, face)
        source._store(connection)
        self._refresh_sessions(bindings)
        # 已进入的 call_tool 仍走旧连接。先等到它们离开(返回、异常或取消
        # 都减计数)再关闭。drain 观察到 0 才返回;返回后到 aclose 置关闭
        # 信号之间没有 await。失败路径在上面收尾新连接,不会走到这里。
        await old_connection.drain()
        await old_connection.aclose()
        old_names = {tool.name for tool in old_face}
        new_names = {tool.name for tool in face}
        return {"added": sorted(new_names - old_names),
                "removed": sorted(old_names - new_names)}

    def _refresh_sessions(self, bindings) -> None:
        """Move live sessions onto the refreshed binding faces.

        Sessions hold their assembly faces as copies, so a refresh replaces
        them wholesale (never in place): the next turn of an existing session
        resolves the new face, while a turn already driving keeps its own
        captured list. Workflow configurations and delegation targets move
        the same way, and the presented implementation identity follows the
        recomputed hash (bound hashes stay — rebind remains explicit).
        """
        for session in self._sessions.values():
            binding = bindings.get(session.channel.name)
            if binding is None:
                continue
            (_channel, _provider, _entry, tools, configurations, delegation,
             available_hash) = binding
            session.tools = tools
            session.configurations = dict(configurations)
            session.delegation = delegation
            session.available_hash = available_hash

    def _journal_path(self, channel, session_id) -> Path:
        """The journal file path of one session on this volume."""
        return self._data_dir / channel / (session_id + ".jsonl")

    @staticmethod
    def _removed(journal) -> bool:
        """Whether this journal belongs to a session already removed from
        the visible set by an accepted delete whose file cleanup may have
        been interrupted."""
        return DELETED_KEY in journal.records

    @staticmethod
    def _logged_record(journal, channel) -> dict:
        """The persisted session record of one logged journal.

        The persisted channel must match the requested channel (a misplaced
        journal is corruption).
        """
        record = journal.records.get("session")
        if not isinstance(record, dict) or record.get("channel") != channel:
            raise ServiceError("corrupt-session", 503)
        return record

    @classmethod
    def _verify_logged(cls, journal, channel, principal) -> None:
        """Check a logged session record against the request before reuse.

        A persisted owner binds the session to one principal by namespace
        and id; a different principal is forbidden without revealing whether
        the session exists. A record without an owner claims no identity, so
        it stays reopenable.
        """
        owner = _principal_key(cls._logged_record(journal, channel).get("owner"))
        if owner is not None and owner != _principal_key(principal):
            raise ServiceError("forbidden", 403)

    def _logged_session(self, binding, channel, session_id, journal,
                        principal) -> Session:
        """Cold-load one logged session over its replayed journal."""
        (definition, provider, entry, tools, configurations, delegation,
         available_hash) = binding
        return Session.restore(session_id=session_id, channel=definition,
                               provider=provider, model_entry=entry, journal=journal,
                               protocol=self._protocol, authorize=self._authorize,
                               resolve_credential=self._resolve_credential,
                               principal=principal, tools=tools,
                               configurations=configurations,
                               delegation=delegation,
                               available_hash=available_hash)

    def create_session(self, *, channel, session_id, principal,
                       metadata=None) -> Session:
        """Create one session, or idempotently reopen the logged one.

        `metadata` is an optional JSON object saved atomically inside the
        first initialization batch, next to the session identity and owner;
        an explicit non-object refuses with `invalid-metadata` before
        anything persists. An idempotent retry returns the original session
        with its first-saved metadata — retry parameters never overwrite it.
        A retry that lands on the leftover of an accepted delete whose file
        cleanup was interrupted finishes that cleanup first, then creates a
        genuinely new object.
        """
        if self._closed:
            raise ServiceError("server-closed")
        binding = self._bindings.get(channel)
        if binding is None:
            raise ServiceError("unknown-channel", 404)
        if not is_uuid(session_id):
            raise ServiceError("invalid-session-id")
        metadata = _metadata_value(metadata)
        require_authority(self._authorize, "create", channel=channel,
                          session_id=session_id, principal=principal)
        existing = self._sessions.get((channel, session_id))
        if existing is not None:
            self._verify_logged(existing._journal, channel, principal)
            return existing
        journal = Journal(self._journal_path(channel, session_id))
        try:
            if self._removed(journal):
                # 墓碑残件:先补完被中断的清理,再在同一 ID 上初始化新对象。
                _clear_session_files(journal)
                journal = Journal(self._journal_path(channel, session_id))
            if journal.seq == 0:
                session = self._initialize(session_id, binding, journal, principal,
                                           metadata=metadata)
            else:
                self._verify_logged(journal, channel, principal)
                session = self._logged_session(binding, channel, session_id,
                                               journal, principal)
        except BaseException:
            # 拒绝的日志不进入 registry:先释放它的句柄,再抛原始原因。
            _close_quietly(journal)
            raise
        self._sessions[(channel, session_id)] = session
        return session

    def open_session(self, *, channel, session_id, principal) -> Session:
        """Open an existing session without creating or scheduling anything.

        The current `read` decision gates the entry before existence is
        resolved. A live handle returns as-is; a cold session loads from its
        replayed journal and joins the registry, but nothing it left behind
        recovers or dispatches until the host explicitly calls `recover()`.
        A missing, uninitialized or already-removed session refuses with
        `session-not-found`: open never creates a journal file, an empty
        session or an initialization record.
        """
        if self._closed:
            raise ServiceError("server-closed")
        binding = self._bindings.get(channel)
        if binding is None:
            raise ServiceError("unknown-channel", 404)
        if not is_uuid(session_id):
            raise ServiceError("invalid-session-id")
        require_authority(self._authorize, "read", channel=channel,
                          session_id=session_id, principal=principal)
        existing = self._sessions.get((channel, session_id))
        if existing is not None:
            self._verify_logged(existing._journal, channel, principal)
            return existing
        path = self._journal_path(channel, session_id)
        if not path.exists():
            raise ServiceError("session-not-found", 404)
        journal = Journal(path)
        try:
            if self._removed(journal) or "session" not in journal.records:
                raise ServiceError("session-not-found", 404)
            self._verify_logged(journal, channel, principal)
            session = self._logged_session(binding, channel, session_id,
                                           journal, principal)
        except BaseException:
            _close_quietly(journal)
            raise
        self._sessions[(channel, session_id)] = session
        return session

    def _allowed(self, action, channel, session_id, principal) -> bool:
        """One item-level three-state decision.

        A refused or currently unavailable item stops its delivery; the list
        keeps the entries that remain authorized.
        """
        allowed = self._authorize({"action": action, "channel": channel,
                                   "sessionId": session_id,
                                   "principal": principal})
        return allowed is True

    def list_sessions(self, *, channel, principal) -> list:
        """List the channel's currently readable sessions with their views.

        A read-only entry: the channel-level `read` decision gates the
        listing, and every delivered item rechecks the caller's current
        `read` permission. Sessions whose record binds another principal
        stay unlisted without a callback. Enumeration neither recovers,
        schedules, nor creates: cold sessions load from their journals only
        to project their views and never join the registry. The result is
        the bounded whole visible set sorted by session id — the contract
        declares no pagination for this entry.
        """
        if self._closed:
            raise ServiceError("server-closed")
        binding = self._bindings.get(channel)
        if binding is None:
            raise ServiceError("unknown-channel", 404)
        require_authority(self._authorize, "read", channel=channel,
                          session_id=None, principal=principal)
        caller = _principal_key(principal)
        items = []
        live = {session_id: session
                for (name, session_id), session in self._sessions.items()
                if name == channel}
        for session_id in sorted(live):
            session = live[session_id]
            record = session._journal.records.get("session")
            owner = (_principal_key(record.get("owner"))
                     if isinstance(record, dict) else None)
            if owner is not None and owner != caller:
                continue
            if self._allowed("read", channel, session_id, principal):
                items.append(session._view_projection())
        directory = self._data_dir / channel
        if directory.is_dir():
            for path in sorted(directory.glob("*.jsonl")):
                session_id = path.stem
                if session_id in live or not is_uuid(session_id):
                    continue
                view = self._cold_view(binding, channel, session_id, path,
                                       caller, principal)
                if view is not None:
                    items.append(view)
        items.sort(key=lambda view: view["sessionId"])
        return items

    def _cold_view(self, binding, channel, session_id, path, caller,
                   principal):
        """Project one cold session for the list without registering it.

        Removed journals and uninitialized orphans are skipped; a misplaced
        or corrupt journal is reported instead of silently hidden. The
        loaded journal always closes before returning.
        """
        journal = Journal(path)
        try:
            if self._removed(journal) or "session" not in journal.records:
                return None
            owner = _principal_key(
                self._logged_record(journal, channel).get("owner"))
            if owner is not None and owner != caller:
                return None
            if not self._allowed("read", channel, session_id, principal):
                return None
            session = self._logged_session(binding, channel, session_id,
                                           journal, principal)
            return session._view_projection()
        finally:
            _close_quietly(journal)

    @staticmethod
    def _delete_busy(session) -> bool:
        """Whether one session still holds work a delete may not cut through.

        The open-work counts are the same committed facts `when_idle` and
        `rewind` read. A loop schedule that still holds future triggers also
        keeps the session busy: deleting it would strand those triggers, and
        stopping them is the explicit cancel decision delete must not imply.
        """
        if has_open_work(open_work(session)):
            return True
        schedule = session._journal.records.get(loop_records.LOOP_KEY)
        return schedule is not None and not record_holds_no_wait(schedule)

    def delete_session(self, *, channel, session_id) -> None:
        """Delete one quiescent session, then clear its persistent files.

        The current `delete` decision is checked for the session's own bound
        principal. A busy session — the open-work criterion above, plus a
        loop schedule holding future triggers — refuses with `session-busy`
        and is never implicitly cancelled, stopped or dropped. The check and
        the removal share one synchronous segment, so no admission, stop or
        terminal can interleave. The tombstone commit marks the session
        removed first; only then do the registry entry, the journal file and
        the session's artifact directory clear, so an interrupted cleanup
        cannot present the session again through list, open, recover or a
        same-id create. A missing object refuses with `session-not-found`.
        """
        if self._closed:
            raise ServiceError("server-closed")
        binding = self._bindings.get(channel)
        if binding is None:
            raise ServiceError("unknown-channel", 404)
        if not is_uuid(session_id):
            raise ServiceError("invalid-session-id")
        key = (channel, session_id)
        session = self._sessions.get(key)
        cold = None
        if session is None:
            path = self._journal_path(channel, session_id)
            if not path.exists():
                raise ServiceError("session-not-found", 404)
            journal = Journal(path)
            try:
                if self._removed(journal):
                    # 已接受删除的残件:补完清理;对象不再作为有效 session 出现。
                    _clear_session_files(journal)
                    raise ServiceError("session-not-found", 404)
                record = self._logged_record(journal, channel)
                cold = self._logged_session(binding, channel, session_id,
                                            journal, record.get("owner"))
            except BaseException:
                _close_quietly(journal)
                raise
            session = cold
        try:
            require_authority(self._authorize, "delete", channel=channel,
                              session_id=session_id,
                              principal=session.principal)
            if self._delete_busy(session):
                raise ServiceError("session-busy", 409)
            session._journal.append([{"id": DELETED_KEY,
                                     "value": {"sessionId": session_id,
                                               "channel": channel,
                                               "deletedAt": now()}}])
        except BaseException:
            if cold is not None:
                _close_quietly(cold._journal)
            raise
        # 可见集合先移除,文件随后清理:两步之间没有 await,而墓碑已先落盘。
        self._sessions.pop(key, None)
        watch.close(session)
        _clear_session_files(session._journal)

    def rebind_session(self, *, channel, session_id, expected_head,
                       implementation_hash) -> dict:
        """Rebind one quiescent interactive session to the deployed implementation.

        The `configure` decision is checked for the session's own bound
        principal. Session resolution is the same as delete's: a live handle
        is used as-is; otherwise the journal cold-loads (a removed or missing
        one refuses with `session-not-found`) without joining the registry.
        The whole check-and-commit path is synchronous, so it forms one serial
        commit boundary: the caller's `{branchId, head}` confirmation, the
        deployment-hash confirmation and the quiescence criterion (the same
        open-work source `delete_session` reads) are re-checked against the
        state that the binding append commits into. A mismatching head or
        hash refuses with 409 (`stale-branch` / `implementation-mismatch`)
        without mis-admitting a concurrent update; busy work refuses with
        `session-busy` and is never implicitly cancelled or migrated.
        Success appends the accepted binding snapshot — the initial record
        and every earlier one stay addressable through the journal's version
        history — mirrors the new bound hash and returns the updated view
        with its `implementation` section. A non-empty explicit configuration
        layer is cleared in that commit. A session already bound to the
        deployed hash, whose explicit layer is already empty, re-accepts the
        same confirmation without appending. Rebind changes no input, no
        history, no frozen request and no branch head: only inputs admitted
        afterwards run under the new binding.
        """
        if self._closed:
            raise ServiceError("server-closed")
        binding = self._bindings.get(channel)
        if binding is None:
            raise ServiceError("unknown-channel", 404)
        if not is_uuid(session_id):
            raise ServiceError("invalid-session-id")
        session = self._sessions.get((channel, session_id))
        cold = None
        if session is None:
            path = self._journal_path(channel, session_id)
            if not path.exists():
                raise ServiceError("session-not-found", 404)
            journal = Journal(path)
            try:
                if self._removed(journal):
                    raise ServiceError("session-not-found", 404)
                record = self._logged_record(journal, channel)
                cold = self._logged_session(binding, channel, session_id,
                                            journal, record.get("owner"))
            except BaseException:
                _close_quietly(journal)
                raise
            session = cold
        try:
            session.rebind(expected_head=expected_head,
                           implementation_hash=implementation_hash)
            view = session._view_projection()
        except BaseException:
            if cold is not None:
                _close_quietly(cold._journal)
            raise
        if cold is not None:
            cold._journal.close()
        return view

    def _initialize(self, session_id, binding, journal, principal,
                    metadata=None) -> Session:
        """Persist the session record and build the live session over it.

        An interactive session creates its main conversation in the same
        initial batch: the persistent prefix message (guard fence plus the
        declared instructions) is written before the first input is admitted.
        The optional create metadata is part of that same batch — session
        identity, owner and metadata are one atomic fact. The creation-time
        implementation binding is part of it too: the session is born bound
        to the hash the deploying channel presents at that moment.
        """
        (definition, provider, entry, tools, configurations, delegation,
         available_hash) = binding
        created_at = now()
        record = {"sessionId": session_id,
                  "channel": definition.name,
                  "kind": definition.kind,
                  "contentVersion": definition.version,
                  "owner": principal,
                  "createdAt": created_at,
                  "toolSources": _tool_sources(
                      tools, configurations, delegation),
                  "toolLimits": _tool_limit_snapshot(
                      definition)}
        if metadata is not None:
            record["metadata"] = clone(metadata)
        # 声明投影与宿主默认值在创建时冻结。未声明则不写该字段,旧日志
        # 因此读成空配置面,而不回落到当前 channel。
        surface = getattr(definition, "configuration", None)
        if surface is not None:
            record["configuration"] = clone(surface)
        _capture_skills(definition, record, journal)
        changes = [{"id": "session", "value": record}]
        point_kind = None
        if definition.kind == "interactive":
            changes.extend(init_changes(definition.instructions))
            point_kind = "interactive-start"
        # 创建即绑定:初始绑定快照与 session 身份同一批原子提交(排在业务
        # 事实之后,时间线记录之前)。
        changes.append({"id": binding_records.BINDING_KEY,
                        "value": binding_records.record(available_hash,
                                                        created_at)})
        journal.append(decorate_timeline(definition.kind, journal.records,
                                         journal.seq + 1, changes, point_kind))
        return Session(session_id=session_id, channel=definition, provider=provider,
                       model_entry=entry, journal=journal, protocol=self._protocol,
                       authorize=self._authorize, resolve_credential=self._resolve_credential,
                       principal=principal, created_at=created_at, tools=tools,
                       configurations=configurations, delegation=delegation,
                       available_hash=available_hash)

    def recover(self) -> None:
        """Explicit recovery entry: finalize interrupted inputs in loaded sessions."""
        for session in self._sessions.values():
            session.recover()

    async def close(self) -> None:
        """Settle in-flight work, close every journal, then release the volume lock.

        Every started attempt is cancelled and awaited before its journal
        closes, within each session's own bound. MCP tool connections close
        after the sessions settle (an in-flight MCP call finishes on its own
        connection first). One session's or connection's cleanup failure — a
        service error, an unexpected exception, or a cancellation of this
        call — does not stop the others: the server ends up closed, the
        volume ownership is always released, and the first failure is
        re-raised after cleanup completes.
        """
        failure = None
        try:
            for session in self._sessions.values():
                try:
                    await session.close()
                except BaseException as error:
                    if failure is None:
                        failure = error
            self._sessions.clear()
        finally:
            self._closed = True
            AgentServer._owners.discard(self)
            for connection, _face in self._mcp.values():
                try:
                    await connection.aclose()
                except BaseException as error:
                    if failure is None:
                        failure = error
            self._lock.close()
        if failure is not None:
            raise failure
