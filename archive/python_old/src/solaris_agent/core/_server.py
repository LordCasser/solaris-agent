"""AgentServer directory lifecycle and session management internals."""
import asyncio
import os
import shutil
from pathlib import Path

from ..config import clone, identifier, model_key, positive, session_id
from ..errors import ServiceError
from .context import model_messages
from ._state import (_ABSENT, _Stored, _after, _finish_io, _limit, _owned, _page, _principal,
                      bounded, change, invoke, now, uid)
from ._validation import _validate, _validate_current, _validate_record, _validate_timeline_record
from .storage.candidate_validation import CandidateValidation
from .storage.journal import Journal, _json_value
from .storage.response_storage import (decode_change as decode_response_change,
                                       encode_changes as encode_response_changes)


class Permits:
    def __init__(self, count, waiting):
        positive(count)
        positive(waiting)
        self.semaphore, self.capacity, self.waiting = asyncio.Semaphore(count), waiting, 0

    async def __aenter__(self):
        if self.semaphore.locked() and self.waiting >= self.capacity:
            raise ServiceError("capacity", 429)
        self.waiting += 1
        try:
            await self.semaphore.acquire()
        finally:
            self.waiting -= 1

    async def __aexit__(self, *_):
        self.semaphore.release()


_volumes = set()


def _prepare_directory(data_dir):
    directory = Path(data_dir).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def _move_session_directory(source, destination):
    try:
        os.replace(source, destination)
    except OSError:
        raise ServiceError("storage-failed", 503) from None


def _remove_session_directory(path):
    try:
        shutil.rmtree(path)
    except OSError:
        raise ServiceError("storage-failed", 503) from None


async def _thread_io(function, *args):
    task = asyncio.create_task(asyncio.to_thread(function, *args))
    return await _finish_io(task)


def _session_busy(stored):
    loop = stored.records.get("loop")
    children = any(key.startswith("conversation:") and value.get("parent")
                   and not value.get("turn", {}).get("terminal")
                   for key, value in stored.records.items())
    return (any(not item.get("terminal") for item in stored.inputs())
            or stored.job and not stored.job.done()
            or stored.resuming and not stored.resuming.done()
            or stored.triggering and not stored.triggering.done()
            or children
            or any(not task.done() for task in stored.child_jobs.values())
            or stored.callbacks or stored.pending_io
            or loop and loop.get("first") and "stoppedAt" not in loop)


# AgentServer behavior; the class in __init__.py only delegates.

def channel_snapshot(server, channel, *, load_skills=True):
    config = clone(channel.config)
    if load_skills and config.get("configuration", {}).get("knowledge"):
        knowledge = config["configuration"]["knowledge"]
        root = Path(knowledge["directory"])
        if not root.is_dir():
            raise ServiceError("invalid-configuration")
        if (root / "SKILL.md").exists():
            raise ServiceError("invalid-configuration")
        skills = {}
        pending = [root]
        try:
            while pending:
                folder = pending.pop()
                for entry in os.scandir(folder):
                    if entry.is_symlink():
                        continue
                    if entry.is_dir(follow_symlinks=False):
                        pending.append(Path(entry.path))
                    elif entry.name == "SKILL.md" and entry.is_file(follow_symlinks=False):
                        skill_id = Path(entry.path).parent.relative_to(root).as_posix()
                        try:
                            skills[skill_id] = Path(entry.path).read_text(encoding="utf-8")
                        except (OSError, UnicodeError):
                            raise ServiceError("invalid-configuration") from None
        except OSError:
            raise ServiceError("invalid-configuration") from None
        if knowledge.get("ids") is not None:
            if (len(set(knowledge["ids"])) != len(knowledge["ids"])
                    or not set(knowledge["ids"]) <= set(skills)):
                raise ServiceError("invalid-configuration")
            knowledge["ids"] = list(knowledge["ids"])
        else:
            knowledge["ids"] = sorted(skills)
        config["skillContents"] = skills
    limits = dict(timeoutMs=120000, requestTimeoutMs=60000, maxAttempts=2, headroomTokens=1024)
    if channel.kind != "generation":
        limits.update(maxTransitions=32, maxQueuedInputs=16, maxModelCalls=12, maxToolCalls=24,
                      maxToolAttempts=2, toolTimeoutMs=30000, maxModelOutputBytes=server._max_model_output_bytes,
                      maxArtifactBytes=server._max_artifact_bytes)
    limits.update(config["limits"])
    config["limits"] = limits
    if config.get("delegation"):
        config["configurations"].update({"delegate:" + name: clone(value) for name, value in config["delegation"]["targets"].items()})
    configurations = config["configurations"].values()
    configuration_models = {}
    for selector, choices in config.get("configuration", {}).get("conversations", {}).items():
        for model_key_value in choices.get("model", []):
            try:
                provider_id, model_id = model_key(model_key_value)
            except ServiceError:
                raise ServiceError("invalid-configuration") from None
            provider = server._providers.get(provider_id)
            if not provider or not any(candidate["id"] == model_id for candidate in provider["models"]):
                raise ServiceError("invalid-configuration")
            configuration_models[model_key_value] = clone(provider)
    if configuration_models:
        config["configurationModels"] = configuration_models
    channel_tools = config["tools"]
    if not set(channel_tools) <= server._registered_tools.keys():
        raise ServiceError("unknown-tool")
    for configuration_value in configurations:
        if "tools" in configuration_value:
            selected = configuration_value["tools"]
            if not set(selected) <= server._registered_tools.keys():
                raise ServiceError("unknown-tool")
            configuration_value["tools"] = [name for name in selected if name in channel_tools]
        provider_id, model_id = model_key(configuration_value["model"])
        provider = server._providers.get(provider_id)
        catalog = next((m for m in provider["models"] if m["id"] == model_id), None) if provider else None
        if not catalog or configuration_value["sampling"]["maxOutputTokens"] > catalog["maxOutputTokens"]:
            raise ServiceError("unknown-model")
        configuration_value["provider"] = provider
        if channel.kind == "generation" and "headroomTokens" not in channel.config["limits"]:
            limits["headroomTokens"] = max(1024, (catalog["contextTokens"] + 19)//20)
        server._budget(configuration_value, limits)
    config["tools"] = [clone(server._registered_tools[name].spec) if name != "read_artifact" else dict(
        name="read_artifact", description="Read a bounded UTF-8 slice of retained evidence. References are not authorization.",
        parameters={"type": "object", "properties": {"artifactRef": {"type": "string"}, "offset": {"type": "integer", "minimum": 0}, "maxBytes": {"type": "integer", "minimum": 1}},
                    "required": ["artifactRef", "offset", "maxBytes"], "additionalProperties": False}, replay="safe", sources=[])
                       for name in config["tools"]]
    return config


def budget(role, limits):
    catalog = next(m for m in role["provider"]["models"] if m["id"] == model_key(role["model"])[1])
    context = role.get("context", {})
    available = catalog["contextTokens"] - role["sampling"]["maxOutputTokens"] - context.get("headroomTokens", limits["headroomTokens"])
    recent = context.get("keepRecentTokens", available//4)
    if not 0 < recent < available:
        raise ServiceError("invalid-budget")
    return available, recent


async def allowed(server, access):
    try:
        return await bounded(invoke(server._authorize, clone(access)), server._authorization_timeout_ms)
    except Exception:
        return "unknown"


async def require(server, access):
    result = await server._allowed(access)
    if result is not True:
        raise ServiceError("forbidden" if result is False else "authorization-unavailable", 403 if result is False else 503)


async def load(server, channel, sid):
    async with server._storage_gate:
        task = server._load_task(channel, sid)
    stored, _ = await _finish_io(task)
    if server._closed:
        raise ServiceError("server-closed", 503)
    if stored.deleted:
        raise ServiceError("session-not-found", 404)
    return stored


def load_task(server, channel, sid):
    if server._closed:
        raise ServiceError("server-closed", 503)
    identifier(channel)
    session_id(sid)
    key = (channel, sid)
    if key not in server._loading:
        server._loading[key] = asyncio.create_task(server._load_session(key))
    return server._loading[key]


async def load_session(server, key):
    channel, sid = key
    lifecycle = server._lifecycle_locks.setdefault(key, asyncio.Lock())
    try:
        async with lifecycle:
            if server._closed:
                raise ServiceError("server-closed", 503)
            stored = server._sessions.get(key)
            if stored is None or stored.deleted:
                folder = server._data_dir / channel / "sessions" / sid
                journal = await asyncio.to_thread(
                    Journal, folder / "main.jsonl", validate=_validate,
                    validate_candidate=CandidateValidation(_validate, _validate_record, _validate_timeline_record, _validate_current),
                    encode_changes=encode_response_changes,
                    decode_change=lambda key, value, records: decode_response_change(folder, key, value, records))
                if server._closed:
                    await asyncio.to_thread(journal.close)
                    raise ServiceError("server-closed", 503)
                stored = _Stored(server, journal, folder)
                if stored.init and (stored.init["channel"] != channel or stored.init["sessionId"] != sid):
                    await asyncio.to_thread(journal.close)
                    raise ServiceError("corrupt-session", 503)
                server._sessions[key] = stored
            # Capture initialization with the object; a later create must not
            # turn an empty load into work selected by an earlier recover.
            return stored, bool(stored.init)
    finally:
        server._loading.pop(key, None)


async def create_session(server, *, channel, session_id, principal, metadata=_ABSENT):
    from . import Session
    _principal(principal)
    if metadata is not _ABSENT:
        if not isinstance(metadata, dict):
            raise ServiceError("invalid-metadata")
        metadata = _json_value(metadata)
    stored = await server._load(channel, session_id)
    if stored.init:
        await stored._require(principal, "read")
        return Session(stored, principal, False)
    definition = server._channels.get(channel)
    if definition is None:
        raise ServiceError("unknown-channel", 404)
    config = server._channel_snapshot(definition)
    await server._require(dict(principal=principal, channel=channel, action="create", sources=[k["source"] for k in config["knowledge"]],
                            **({"model": config["configurations"]["generate"]["model"]} if definition.kind == "generation" else {})))
    if server._closed:
        raise ServiceError("server-closed", 503)
    if stored.init:
        await stored._require(principal, "read")
        return Session(stored, principal, False)
    init = dict(sessionId=session_id, channel=channel, owner=clone(principal), kind=definition.kind,
                implementationHash=server._implementation_hashes[channel], createdAt=now(), config=config)
    if metadata is not _ABSENT:
        init["metadata"] = metadata
    changes = [change("init", init)]
    if "configuration" in config:
        changes.append(change("configuration", {"values": {}}))
    if definition.kind == "loop":
        changes.append(change("loop", {}))
    if definition.kind == "interactive":
        configuration_value = config["configurations"]["main"]
        selected = await stored.effective_tools(configuration_value, init, configuration_key="main")
        c = dict(id=uid(), key="main", configurationKey="main", tools=selected, messageCount=0, generation=0)
        messages = model_messages(config, configuration_value, selected)
        if config.get("delegation"):
            messages[0]["content"] += f"\n\nYour conversation ID is {c['id']}; generation 0."
        changes.extend(stored.conversation_changes(c, messages))
    created = False
    key = (channel, session_id)
    lifecycle = server._lifecycle_locks[key]
    async with lifecycle:
        if server._sessions.get(key) is not stored or stored.deleted:
            raise ServiceError("session-not-found", 404)
        async with stored.storage:
            if server._closed:
                raise ServiceError("server-closed", 503)
            if not stored.init:
                await stored.repair()
                if server._closed:
                    raise ServiceError("server-closed", 503)
                await stored.commit(changes)
                created = True
    await stored._require(principal, "read")
    await stored.resume()
    return Session(stored, principal, created)


async def open_session(server, *, channel, session_id, principal, access="read"):
    from . import Session
    _principal(principal)
    stored = await server._load(channel, session_id)
    if not stored.init:
        raise ServiceError("session-not-found", 404)
    if access == "read":
        await stored._base_read(principal)
    else:
        await stored._require(principal, access)
    return Session(stored, principal, False)


def ids(server, channel=None):
    if server._closed:
        raise ServiceError("server-closed", 503)
    folders = [server._data_dir / channel] if channel else sorted(server._data_dir.iterdir())
    return [(folder.name, p.name) for folder in folders if folder.is_dir()
            for p in sorted((folder / "sessions").glob("*")) if p.is_dir()]


async def recover(server):
    async with server._storage_gate:
        if server._closed:
            raise ServiceError("server-closed", 503)
        sessions, loads = [], []
        for channel, sid in await _thread_io(server._ids):
            stored = server._sessions.get((channel, sid))
            if stored is not None and not stored.deleted:
                if stored.init:
                    sessions.append(stored)
            else:
                loads.append(server._load_task(channel, sid))
    loaded = await _finish_io(asyncio.gather(*loads, return_exceptions=True))
    for result in loaded:
        if isinstance(result, BaseException):
            raise result
        stored, initialized = result
        if initialized:
            sessions.append(stored)
    for stored in sessions:
        if not stored.deleted:
            try:
                await stored.resume()
            except ServiceError as error:
                if error.code != "session-closed":
                    raise


async def list_sessions(server, *, channel, principal, limit=50, cursor=None):
    from . import Session
    _limit(limit)
    items = [await server._load(ch, sid) for ch, sid in await asyncio.to_thread(server._ids, channel)]
    items = sorted([s for s in items if s.init and _owned(principal, s.init["owner"])], key=lambda s: (s.init["createdAt"], s.init["sessionId"]))
    start = _after([s.init["sessionId"] for s in items], cursor)
    visible = []
    for stored in items[start:]:
        try:
            visible.append(await Session(stored, principal, False).view())
        except ServiceError as error:
            if error.code not in ("forbidden", "session-closed"):
                raise
        if len(visible) > limit:
            break
    return _page(visible, limit, "sessionId")


async def delete_session(server, *, channel, session_id, principal):
    _principal(principal)
    key = (channel, session_id)
    stored = await server._load(channel, session_id)
    if not stored.init:
        raise ServiceError("session-not-found", 404)
    await stored._require_delete(principal)
    async with server._storage_gate:
        if server._closed:
            raise ServiceError("server-closed", 503)
        destination = server._data_dir / channel / (".solaris-agent-deleted-" + uid())
        deletion = asyncio.create_task(server._delete_session_storage(key, stored, destination))
        server._deletions.add(deletion)
    await _finish_io(deletion)


async def delete_session_storage(server, key, stored, destination):
    error = None
    try:
        async with server._lifecycle_locks[key]:
            if server._closed:
                raise ServiceError("server-closed", 503)
            if server._sessions.get(key) is not stored or stored.deleted or not stored.init:
                raise ServiceError("session-not-found", 404)
            async with stored.storage:
                if server._closed:
                    raise ServiceError("server-closed", 503)
                if server._sessions.get(key) is not stored or stored.deleted:
                    raise ServiceError("session-not-found", 404)
                if _session_busy(stored):
                    raise ServiceError("session-busy", 409)
                stored.deleting = True
                stored.epoch += 1
            try:
                async with server._storage_gate:
                    await _thread_io(_move_session_directory, stored.folder, destination)
                    async with stored.storage:
                        stored.invalidate(deleted=True)
                        try:
                            stored.journal.close()
                        except BaseException as failure:
                            error = failure
                        finally:
                            if server._sessions.get(key) is stored:
                                server._sessions.pop(key, None)
            except BaseException:
                if not stored.deleted:
                    async with stored.storage:
                        stored.deleting = False
                raise
        try:
            await _thread_io(_remove_session_directory, destination)
        except BaseException as failure:
            error = error or failure
        if error:
            raise error
    finally:
        server._deletions.discard(asyncio.current_task())


async def close(server):
    if server._closing is None:
        server._closed = True
        server._closing = asyncio.create_task(server._close())
    await asyncio.shield(server._closing)


async def close_all(server):
    async with server._storage_gate:
        tasks = (*server._loading.values(), *server._deletions)
    errors = list(await asyncio.gather(*tasks, return_exceptions=True))
    # In-flight structural operations reject new work once close begins;
    # that expected rejection is not a resource-cleanup failure.
    errors = [error for error in errors
              if not isinstance(error, ServiceError) or error.code != "server-closed"]
    async with server._storage_gate:
        sessions = tuple(server._sessions.values())
    async def dispose(stored):
        try:
            await stored.close()
        finally:
            await asyncio.to_thread(stored.journal.close)
    results = await asyncio.gather(*(dispose(s) for s in sessions), return_exceptions=True)
    errors.extend(results)
    try:
        if server._owns_protocol:
            await server._protocol.close()
    except Exception as error:
        errors.append(error)
    try:
        await asyncio.to_thread(server._volume_lock.close)
    except Exception as error:
        errors.append(error)
    finally:
        _volumes.discard(server._data_dir)
    for error in errors:
        if isinstance(error, BaseException):
            raise error
