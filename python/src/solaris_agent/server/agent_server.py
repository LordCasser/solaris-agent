"""In-process runtime assembly: server creation, cold load, recovery, close."""

from pathlib import Path

from ..core.conversation import init_changes
from ..core.tool import registry as tool_registry
from ..definitions import split_model, validate_provider
from ..definitions.tool import RESERVED_NAMES
from ..errors import ServiceError
from ..llm import ChatCompletions
from ..session import Session, require_authority
from ..session.session import _tool_limit_snapshot
from ..session.commit import decorate_timeline
from ..storage import Journal, VolumeLock
from ..util.ids import is_uuid
from ..util.time import now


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


def _workflow_configurations(catalog, registry, channel) -> dict:
    """Resolve one workflow channel's configurations to runnable bindings.

    Each named configuration resolves its own provider, model entry, and
    user-tool list, so investigations and direct requests sample exactly the
    declared model with the declared tools.
    """
    configurations = {}
    for name, config in channel.execute["configurations"].items():
        provider, entry = _resolve_model(catalog, config.model)
        configurations[name] = (config, entry, provider,
                                tool_registry.channel_tools(config, registry))
    return configurations


def _delegation_binding(catalog, registry, declaration) -> dict:
    """Resolve one channel's delegation targets to runnable bindings."""
    targets = {}
    for name, config in declaration.targets.items():
        provider, entry = _resolve_model(catalog, config.model)
        targets[name] = (config, entry, provider,
                         tool_registry.channel_tools(config, registry))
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


def create_agent_server(*, data_dir, channels, providers, authorize, resolve_credential,
                        protocol=None, registered_tools=None):
    """Validate deployment declarations and assemble one in-process server.

    `registered_tools` is the server-level tool registry; an interactive
    channel's declared `tools` names resolve against it at assembly (an
    unregistered name rejects with `invalid-channel`), and the resolved list
    is that channel's user-tool upper bound. A workflow channel resolves
    each of its `execute.configurations` the same way, per configuration.
    """
    if not callable(authorize) or not callable(resolve_credential):
        raise ServiceError("invalid-callbacks")
    catalog = {}
    for provider in providers:
        checked = validate_provider(provider)
        if checked["id"] in catalog:
            raise ServiceError("invalid-provider-id")
        catalog[checked["id"]] = checked
    registry = tool_registry.build_registry(registered_tools)
    bindings = {}
    for channel in channels:
        if channel.name in bindings:
            raise ServiceError("invalid-channel-id")
        provider = None
        entry = None
        tools = []
        configurations = {}
        delegation = None
        if getattr(channel, "delegation", None) is not None:
            delegation = _delegation_binding(catalog, registry, channel.delegation)
        if channel.kind in ("workflow", "loop"):
            configurations = _workflow_configurations(catalog, registry, channel)
        else:
            _provider, entry = _resolve_model(catalog, channel.model)
            provider = _provider
            if channel.kind == "interactive":
                tools = tool_registry.channel_tools(channel, registry)
        bindings[channel.name] = (channel, provider, entry, tools, configurations,
                                  delegation)
    directory = Path(data_dir)
    directory.mkdir(parents=True, exist_ok=True)
    return AgentServer(data_dir=directory, bindings=bindings, authorize=authorize,
                       resolve_credential=resolve_credential,
                       protocol=protocol if protocol is not None else ChatCompletions())


class AgentServer:
    """Registry of live sessions over one volume-locked data directory.

    A server owns its volume lock from assembly until `close()` completes or
    the process exits: it anchors itself against garbage collection, so
    dropping every reference without closing keeps the volume owned and
    another server on the same volume is refused. Hosts must close servers
    explicitly; there is no `__del__` fallback.
    """

    _owners = set()

    def __init__(self, *, data_dir, bindings, authorize, resolve_credential, protocol):
        self._data_dir = data_dir
        self._bindings = bindings
        self._authorize = authorize
        self._resolve_credential = resolve_credential
        self._protocol = protocol
        self._lock = VolumeLock(data_dir)
        self._closed = False
        self._sessions = {}
        AgentServer._owners.add(self)

    def create_session(self, *, channel, session_id, principal) -> Session:
        """Create one session, or idempotently reopen the logged one."""
        if self._closed:
            raise ServiceError("server-closed")
        binding = self._bindings.get(channel)
        if binding is None:
            raise ServiceError("unknown-channel", 404)
        if not is_uuid(session_id):
            raise ServiceError("invalid-session-id")
        require_authority(self._authorize, "create", channel=channel,
                          session_id=session_id, principal=principal)
        existing = self._sessions.get((channel, session_id))
        if existing is not None:
            self._verify_logged(existing.journal, channel, principal)
            return existing
        definition, provider, entry, tools, configurations, delegation = binding
        journal = Journal(self._data_dir / channel / (session_id + ".jsonl"))
        try:
            if journal.seq == 0:
                session = self._initialize(session_id, definition, provider, entry,
                                           journal, principal, tools, configurations,
                                           delegation)
            else:
                self._verify_logged(journal, channel, principal)
                session = Session.restore(session_id=session_id, channel=definition,
                                          provider=provider, model_entry=entry, journal=journal,
                                          protocol=self._protocol, authorize=self._authorize,
                                          resolve_credential=self._resolve_credential,
                                          principal=principal, tools=tools,
                                          configurations=configurations,
                                          delegation=delegation)
        except BaseException:
            # 拒绝的日志不进入 registry:先释放它的句柄,再抛原始原因。
            _close_quietly(journal)
            raise
        self._sessions[(channel, session_id)] = session
        return session

    @staticmethod
    def _verify_logged(journal, channel, principal) -> None:
        """Check a logged session record against the request before reuse.

        The persisted channel must match the requested channel (a misplaced
        journal is corruption). A persisted owner binds the session to one
        principal by namespace and id; a different principal is forbidden
        without revealing whether the session exists. A record without an
        owner claims no identity, so it stays reopenable.
        """
        record = journal.records.get("session")
        if not isinstance(record, dict) or record.get("channel") != channel:
            raise ServiceError("corrupt-session", 503)
        owner = _principal_key(record.get("owner"))
        if owner is not None and owner != _principal_key(principal):
            raise ServiceError("forbidden", 403)

    def _initialize(self, session_id, definition, provider, entry, journal,
                    principal, tools, configurations, delegation) -> Session:
        """Persist the session record and build the live session over it.

        An interactive session creates its main conversation in the same
        initial batch: the persistent prefix message (guard fence plus the
        declared instructions) is written before the first input is admitted.
        """
        created_at = now()
        changes = [{"id": "session", "value": {"sessionId": session_id,
                                               "channel": definition.name,
                                               "kind": definition.kind,
                                               "contentVersion": definition.version,
                                               "owner": principal,
                                               "createdAt": created_at,
                                               "toolSources": _tool_sources(
                                                   tools, configurations, delegation),
                                               "toolLimits": _tool_limit_snapshot(
                                                   definition)}}]
        point_kind = None
        if definition.kind == "interactive":
            changes.extend(init_changes(definition.instructions))
            point_kind = "interactive-start"
        journal.append(decorate_timeline(definition.kind, journal.records,
                                         journal.seq + 1, changes, point_kind))
        return Session(session_id=session_id, channel=definition, provider=provider,
                       model_entry=entry, journal=journal, protocol=self._protocol,
                       authorize=self._authorize, resolve_credential=self._resolve_credential,
                       principal=principal, created_at=created_at, tools=tools,
                       configurations=configurations, delegation=delegation)

    def recover(self) -> None:
        """Explicit recovery entry: finalize interrupted inputs in loaded sessions."""
        for session in self._sessions.values():
            session.recover()

    async def close(self) -> None:
        """Settle in-flight work, close every journal, then release the volume lock.

        Every started attempt is cancelled and awaited before its journal
        closes, within each session's own bound. One session's cleanup failure
        — a service error, an unexpected exception, or a cancellation of this
        call — does not stop the others: the server ends up closed, the volume
        ownership is always released, and the first failure is re-raised after
        cleanup completes.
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
            self._lock.close()
        if failure is not None:
            raise failure
