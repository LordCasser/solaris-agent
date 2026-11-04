"""Thin composition shells over the core runtime modules (see _server/_state/session/execution)."""
import asyncio
from dataclasses import replace

from ..config import clone, positive, validate_provider
from ..errors import ServiceError
from ..llm import ChatCompletions
from . import _server
from .execution import _delegation as delegates
from ._server import Permits, _prepare_directory, _volumes
from .storage.storage_lock import VolumeLock
from ._state import _ABSENT, now
from .execution._conversation import MISSING_END_FEEDBACK
from .execution import _workflow
from .session import _commands, _lifecycle, _queries, _watch
from ._validation import _validate, _validate_current, _validate_record, _validate_timeline_record


async def create_agent_server(**options):
    options["data_dir"] = await asyncio.to_thread(_prepare_directory, options["data_dir"])
    server = AgentServer.__new__(AgentServer)
    server._initialize(**options)
    return server


class AgentServer:

    def __init__(self, **options):
        options["data_dir"] = _prepare_directory(options["data_dir"])
        self._initialize(**options)

    def _initialize(self, *, data_dir, channels, providers, implementation_hashes, authorize,
                 resolve_credential, protocol=None, registered_tools=(), max_concurrent_requests=4,
                 max_waiting_requests=64, max_concurrent_tools=4, max_waiting_tools=64,
                 max_model_output_bytes=8192, max_artifact_bytes=8*1024*1024,
                 authorization_timeout_ms=5000, log=None):
        channel_names = {channel.name for channel in channels}
        if (not isinstance(implementation_hashes, dict) or set(implementation_hashes) != channel_names
                or any(not isinstance(value, str) or len(value) != 64
                       or any(c not in "0123456789abcdef" for c in value)
                       for value in implementation_hashes.values())):
            raise ServiceError("invalid-implementation-hash")
        self._data_dir = data_dir
        self._channels = {c.name: replace(c, config=clone(c.config)) for c in channels}
        self._providers = {e["id"]: validate_provider(e) for e in providers}
        self._registered_tools = {t.name: replace(t, spec=clone(t.spec)) for t in registered_tools}
        if len(self._channels) != len(channels) or len(self._providers) != len(providers) or len(self._registered_tools) != len(registered_tools):
            raise ServiceError("duplicate-definition")
        if {"end", *delegates.SYSTEM_TOOLS} & self._registered_tools.keys():
            raise ServiceError("reserved-tool-name")
        self._implementation_hashes = clone(implementation_hashes)
        self._authorize, self._resolve_credential = authorize, resolve_credential
        self._owns_protocol = protocol is None
        self._protocol = protocol
        self._authorization_timeout_ms, self._log = authorization_timeout_ms, log
        self._max_model_output_bytes, self._max_artifact_bytes = max_model_output_bytes, max_artifact_bytes
        for value in (authorization_timeout_ms, max_model_output_bytes, max_artifact_bytes):
            positive(value)
        self._permits = Permits(max_concurrent_requests, max_waiting_requests)
        self._tool_permits = Permits(max_concurrent_tools, max_waiting_tools)
        self._sessions, self._closed, self._closing = {}, False, None
        # Only directory snapshots and task registration share this gate.
        # Per-session lifecycle locks own journal loading, initialization and deletion.
        self._storage_gate = asyncio.Lock()
        self._loading = {}
        self._lifecycle_locks, self._deletions = {}, set()
        for channel in self._channels.values():
            self._channel_snapshot(channel, load_skills=False)
        if self._data_dir in _volumes:
            raise ServiceError("volume-already-open", 409, {"constraint": "storage-owner"})
        volume_lock = VolumeLock(self._data_dir)
        try:
            _volumes.add(self._data_dir)
            self._protocol = ChatCompletions() if self._owns_protocol else protocol
        except BaseException:
            _volumes.discard(self._data_dir)
            volume_lock.close()
            raise
        self._volume_lock = volume_lock

    def _channel_snapshot(self, channel, *, load_skills=True):
        return _server.channel_snapshot(self, channel, load_skills=load_skills)

    @staticmethod
    def _budget(role, limits):
        return _server.budget(role, limits)

    async def _allowed(self, access):
        return await _server.allowed(self, access)

    async def _require(self, access):
        return await _server.require(self, access)

    async def _load(self, channel, sid):
        return await _server.load(self, channel, sid)

    def _load_task(self, channel, sid):
        return _server.load_task(self, channel, sid)

    async def _load_session(self, key):
        return await _server.load_session(self, key)

    async def create_session(self, *, channel, session_id, principal, metadata=_ABSENT):
        return await _server.create_session(self, channel=channel, session_id=session_id, principal=principal, metadata=metadata)

    async def open_session(self, *, channel, session_id, principal, access="read"):
        return await _server.open_session(self, channel=channel, session_id=session_id, principal=principal, access=access)

    def _ids(self, channel=None):
        return _server.ids(self, channel)

    async def recover(self):
        return await _server.recover(self, )

    async def list_sessions(self, *, channel, principal, limit=50, cursor=None):
        return await _server.list_sessions(self, channel=channel, principal=principal, limit=limit, cursor=cursor)

    async def delete_session(self, *, channel, session_id, principal):
        return await _server.delete_session(self, channel=channel, session_id=session_id, principal=principal)

    async def _delete_session_storage(self, key, stored, destination):
        return await _server.delete_session_storage(self, key, stored, destination)

    async def close(self):
        return await _server.close(self, )

    async def _close(self):
        return await _server.close_all(self, )


class WorkflowContext:

    def __init__(self, stored, key, request_id, epoch):
        self._stored, self._key, self._request_id, self._epoch = stored, key, request_id, epoch
        self._revision = stored.records[key]["revision"]
        self._open, self._changed, self._observed, self._requested = True, False, False, False
        self.input = clone(stored.input(request_id)["parsed"])
        self.deadline_at = stored.input(request_id)["deadlineAt"]
        self.scheduled_at = stored.input(request_id).get("scheduledAt")
        self.signal = stored.signal

    def _check(self):
        return _workflow.context__check(self, )

    async def _authorized(self):
        return await _workflow.context__authorized(self, )

    def _settled(self):
        return _workflow.context__settled(self, )

    async def request(self, key, configuration_key, material):
        return await _workflow.context_request(self, key, configuration_key, material)

    async def investigate(self, key, configuration_key, material, deadline_at=None):
        return await _workflow.context_investigate(self, key, configuration_key, material, deadline_at)

    async def _obtain(self, kind, key, configuration_key, material, deadline):
        return await _workflow.context__obtain(self, kind, key, configuration_key, material, deadline)

    async def tool_facts(self, investigation_ref, **options):
        return await _workflow.context_tool_facts(self, investigation_ref, **options)

    async def read_tool_value(self, investigation_ref, call_ref, field, **options):
        return await _workflow.context_read_tool_value(self, investigation_ref, call_ref, field, **options)

    async def save(self, checkpoint):
        return await _workflow.context_save(self, checkpoint)

    async def finish(self, candidate):
        return await _workflow.context_finish(self, candidate)


class Session:

    def __init__(self, stored, principal, created=False):
        self._stored, self._principal, self.created = stored, clone(principal), created
        self.session_id = stored.init["sessionId"]

    async def view(self):
        return await _queries.session_view(self, )

    async def find_input(self, request_id):
        return await _queries.session_find_input(self, request_id)

    def _configuration_view(self, records=None):
        return _queries.session__configuration_view(self, records)

    def _validate_configuration(self, values):
        return _commands.session__validate_configuration(self, values)

    async def configuration(self):
        return await _queries.session_configuration(self, )

    async def configure(self, *, values, branch_id=None):
        return await _commands.session_configure(self, values=values, branch_id=branch_id)

    async def rebind(self, *, expected_head, implementation_hash):
        return await _commands.session_rebind(self, expected_head=expected_head, implementation_hash=implementation_hash)

    async def submit(self, *, request_id, content=_ABSENT, branch_id=None, continuation=False, mode=None):
        return await _commands.session_submit(self, request_id=request_id, content=content, branch_id=branch_id, continuation=continuation, mode=mode)

    async def list_inputs(self, *, limit=50, cursor=None):
        return await _queries.session_list_inputs(self, limit=limit, cursor=cursor)

    async def usage(self, *, request_id=None, investigation_ref=None):
        return await _queries.session_usage(self, request_id=request_id, investigation_ref=investigation_ref)

    def _activity_state(self, conversation_id=None):
        return _watch.session__activity_state(self, conversation_id)

    async def activity(self, *, conversation_id=None):
        return await _watch.session_activity(self, conversation_id=conversation_id)

    def _request_read_scope(self, request_ref, *, missing_code="request-not-found"):
        return _queries.session__request_read_scope(self, request_ref, missing_code=missing_code)

    async def context(self, request_ref):
        return await _queries.session_context(self, request_ref)

    async def response(self, request_ref):
        return await _queries.session_response(self, request_ref)

    async def tool_facts(self, investigation_ref=None, *, request_id, conversation_id=None, until_commit=None, limit=50, max_bytes=65536, cursor=None):
        return await _queries.session_tool_facts(self, investigation_ref, request_id=request_id, conversation_id=conversation_id, until_commit=until_commit, limit=limit, max_bytes=max_bytes, cursor=cursor)

    async def read_tool_value(self, investigation_ref=None, call_ref=None, field=None, *, request_id, conversation_id=None, until_commit=None, offset=0, max_bytes=8192):
        return await _queries.session_read_tool_value(self, investigation_ref, call_ref, field, request_id=request_id, conversation_id=conversation_id, until_commit=until_commit, offset=offset, max_bytes=max_bytes)

    def _branch_snapshot(self, branch_id=None, head=None, until_commit=None):
        return _queries.session__branch_snapshot(self, branch_id, head, until_commit)

    def _read_cursor(self, cursor, branch_id, head, until_commit, resource="messages"):
        return _queries.session__read_cursor(self, cursor, branch_id, head, until_commit, resource)

    def _cursor(self, branch, boundary, after, resource="messages"):
        return _queries.session__cursor(self, branch, boundary, after, resource)

    async def messages(self, *, branch_id=None, head=None, until_commit=None, limit=50, cursor=None):
        return await _queries.session_messages(self, branch_id=branch_id, head=head, until_commit=until_commit, limit=limit, cursor=cursor)

    async def safe_points(self, *, branch_id=None, limit=50, cursor=None):
        return await _queries.session_safe_points(self, branch_id=branch_id, limit=limit, cursor=cursor)

    async def rewind(self, *, operation_id, point_id, expected_head):
        return await _commands.session_rewind(self, operation_id=operation_id, point_id=point_id, expected_head=expected_head)

    async def _rewind(self, *, operation_id, point_id, expected_head):
        return await _commands.session__rewind(self, operation_id=operation_id, point_id=point_id, expected_head=expected_head)

    async def cancel(self, *, turn_id=None, branch_id=None):
        return await _commands.session_cancel(self, turn_id=turn_id, branch_id=branch_id)

    async def resume(self):
        return await _lifecycle.session_resume(self, )

    async def close(self):
        return await _lifecycle.session_close(self, )

    def submission(self, request_id):
        return _commands.session_submission(self, request_id)

    def watch(self, *, request_id=None, conversation_id=None):
        return _watch.session_watch(self, request_id=request_id, conversation_id=conversation_id)

    def _watch_activity(self, conversation_id):
        return _watch.session__watch_activity(self, conversation_id)


class Submission:

    def __init__(self, session, request_id, input, created):
        self.session, self.request_id, self.input, self.created = session, request_id, input, created

    async def wait(self):
        return await _watch.submission_wait(self, )
