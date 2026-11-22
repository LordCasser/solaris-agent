"""WorkflowContext: the public host handle of one advance invocation."""

import asyncio

from ....errors import ModelError, ServiceError
from ....records import call_sources, checkpoint
from ....util.json_copy import clone
from ....util.time import expired
from ...context import build_generation_messages
from ...model import (build_request, exceeds_context, pending_attempt,
                      public_diagnostics, run_attempt, stopped_unknown_attempt,
                      succeeded_attempt)
from ...model.request import reestimate_budget
from ...model.route import FINGERPRINT_FIELD, route_persisted
from ...model.selection import apply_selection, attach_sources
from ...model.skill_text import authorize_request_read, outbound
from ...surface import snapshot
from ..generation import (failed_attempt, request_attribution,
                          resolve_secret, started_at, stop_text)
from ..tree_quota import MODEL_CODE, commit_model_request
from ..qualification import consume_task
from . import investigation


class WorkflowContext:
    """Public handle the host's `advance` drives one workflow phase through.

    Stable keys address direct requests and investigations across the whole
    workflow: a completed entry is found back by its key instead of being
    re-created, and a not-yet-terminal investigation is reused. The handle is
    valid only inside its own `advance` invocation.
    """

    def __init__(self, session, submission, record):
        self._session = session
        self._submission = submission
        self._record = record
        self._closed = False
        self._changed = False
        self._active_investigations = set()
        self._active_requests = set()
        self._tasks = {}
        self._revoked = asyncio.get_running_loop().create_future()

    def _revoke(self, code=None) -> None:
        """Close eligibility before cancellation or any failure callbacks."""
        self._closed = True
        if not self._revoked.done():
            self._revoked.set_result(code)

    def _track(self):
        """Remember the host's existing task, including nested calls in it."""
        task = asyncio.current_task()
        if task not in self._tasks:
            task.add_done_callback(consume_task)
        self._tasks[task] = self._tasks.get(task, 0) + 1
        return task

    def _release(self, task) -> None:
        count = self._tasks[task] - 1
        if count:
            self._tasks[task] = count
        else:
            del self._tasks[task]

    def _execution_check(self) -> None:
        """The captured invocation must still own every new action/commit."""
        deadline_expired = expired(self._record.get("deadlineAt"))
        session = self._session
        request_id = self._record["requestId"]
        stop = session._stop
        if (self._closed or session._closing or session._input_settled(request_id)
                or (stop is not None and "operationId" not in stop
                    and stop.get("requestId") in (None, request_id))):
            self._revoke()
            raise asyncio.CancelledError
        if deadline_expired:
            self._revoke("deadline")
            raise ServiceError("deadline")
        if session.kind == "workflow":
            branch = session._journal.records.get("current")
            if branch is None or branch["branchId"] != self._record.get("branchId"):
                self._revoke()
                raise asyncio.CancelledError
        elif session.kind == "loop" and session._loop.get("active") != request_id:
            self._revoke()
            raise asyncio.CancelledError

    def _check(self) -> None:
        """Reject use outside a live advance of a still-runnable input."""
        if self._closed or self._session._input_settled(self._record["requestId"]):
            raise ServiceError("invalid-workflow-call")

    async def request(self, key, configuration, material=None):
        """One direct no-tool sample; its text is cached under the stable key.

        The cache entry only lands with the sample's completion, so a second
        call of the same key is rejected while the first is still in flight.
        This invocation's own gate: it never blocks `save`/`finish`.
        """
        self._check()
        checkpoint.valid_key(key)
        if key in self._active_requests:
            raise ServiceError("invalid-workflow-call")
        self._active_requests.add(key)
        task = self._track()
        try:
            config, entry, provider, _tools = self._session.configuration(configuration)
            cached = self._session._workflow["requests"].get(key)
            if cached is not None and cached.get("status") == "completed":
                return cached["text"]
            return await _sample(self, key, config, entry, provider, material)
        finally:
            self._active_requests.remove(key)
            self._release(task)

    async def investigate(self, key, configuration, material=None):
        """Drive one stable key; reject a second driver in this invocation."""
        self._check()
        checkpoint.valid_key(key)
        if key in self._active_investigations:
            raise ServiceError("invalid-workflow-call")
        self._active_investigations.add(key)
        task = self._track()
        try:
            session = self._session
            session.configuration(configuration)
            existing = session._workflow["investigations"].get(key)
            if existing is not None and existing.get("status") == "completed":
                session._history_context(existing["conversationKey"])
                self._execution_check()
                return existing["candidate"]
            carrier = None
            if existing is not None:
                carrier = session._investigations.get(existing.get("conversationKey"))
            if (existing is None or existing.get("status") != "active"
                    or carrier is None):
                carrier = investigation.create(
                    session, self._record, key, configuration, material,
                    qualify=self._execution_check)
            run = investigation.InvestigationRun(carrier, self._execution_check)
            return await investigation.drive(
                session, self._submission, self._record, run, self._revoke)
        finally:
            self._active_investigations.remove(key)
            self._release(task)

    def save(self, value) -> None:
        """Persist one phase result as the next checkpoint revision."""
        self._admissible()
        # Cloning may enter host code on a JSON container subclass. Finish
        # it before deriving this revision from the latest checkpoint.
        value = clone(value)
        self._session._commit_workflow(
            lambda workflow: checkpoint.with_saved(workflow, value),
            qualify=self._qualify)
        self._changed = True

    def finish(self, output) -> None:
        """Validate the final output, then complete the workflow input."""
        self._admissible()
        channel = self._session.channel
        final = output
        if channel.read_output is not None:
            try:
                final = channel.read_output(output,
                                            clone(self._session._workflow["state"]))
            except ServiceError:
                raise
            except Exception:
                raise ServiceError("invalid-output") from None
        try:
            final = clone(final)
        except (TypeError, ValueError, UnicodeDecodeError):
            raise ServiceError("invalid-json") from None
        self._session._complete_input(self._submission, self._record, final,
                                     qualify=self._qualify)
        self._changed = True

    def _qualify(self) -> None:
        """Check this invocation immediately before append, without authority.

        Read the clock first: it may reenter host code too. All remaining
        checks read current state synchronously, after every host callback.
        """
        deadline_expired = expired(self._record.get("deadlineAt"))
        self._check()
        session = self._session
        request_id = self._record["requestId"]
        current = session._inputs.get(request_id)
        stop = session._stop
        if (self._active_investigations or session._closing
                or current is None or current["status"] != "accepted"
                or (stop is not None and "operationId" not in stop
                    and stop.get("requestId") in (None, request_id))):
            raise ServiceError("invalid-workflow-call")
        if session.kind == "workflow":
            branch = session._journal.records.get("current")
            if branch is None or branch["branchId"] != self._record.get("branchId"):
                raise ServiceError("invalid-workflow-call")
        elif session.kind == "loop" and session._loop.get("active") != request_id:
            raise ServiceError("invalid-workflow-call")
        if deadline_expired:
            raise ServiceError("deadline")

    def _admissible(self) -> None:
        """Re-check stop, deadline, and authorization before any commit.

        A workflow phase or final result may not commit after the host stopped
        the session, the input's deadline passed, or the current authority no
        longer allows execution — a local success must not advance the flow
        once the surrounding decision already settled it. The raised code
        reaches `advance` through the driver, which maps an unknown
        authorization to `blocked` rather than to a failed flow.
        """
        self._check()
        if self._active_investigations:
            raise ServiceError("invalid-workflow-call")
        if expired(self._record.get("deadlineAt")):
            raise ServiceError("deadline")
        self._session._check("execute")

    def tool_facts(self, call_ref) -> dict:
        """Project one committed investigation tool call by its callRef.

        The call must belong to this submission's tree or the fixed prefix
        explicitly inherited by its continuation. Sibling facts stay outside
        that boundary, whatever callRef the caller knew.
        """
        self._check()
        call = self._owned_call(call_ref)
        tool = self._facts_tool(call)
        self._authorize_saved_read(call, tool)
        facts = {"callRef": call["callRef"], "name": call["name"],
                 "status": call["status"], "prepared": clone(call.get("prepared"))}
        if call.get("error") is not None:
            facts["error"] = clone(call["error"])
        return facts

    def read_tool_value(self, call_ref):
        """Read one committed call's full evidence value by its callRef."""
        self._check()
        call = self._owned_call(call_ref)
        tool = self._facts_tool(call)
        if "evidence" not in call:
            raise ServiceError("invalid-workflow-call")
        self._authorize_saved_read(call, tool)
        return clone(investigation.evidence_value(self._session, call["evidence"]))

    def _authorize_saved_read(self, call, tool) -> None:
        """Re-read one saved call with its frozen system/catalog skill sources."""
        name = call.get("name")
        if (name in ("search_tools", "search_skills", "load_skill")
                and "sources" in call):
            sources = call_sources(call)
            self._session._check_tool("read", tool,
                                      sources=[] if sources is None else sources)
            return
        frozen = call_sources(call)
        extra = [source for source in (frozen or ())
                 if source.startswith("skill:")]
        if not extra:
            self._session._check_tool("read", tool)
            return
        merged = list(self._session._sources_for(tool))
        for source in extra:
            if source not in merged:
                merged.append(source)
        self._session._check_tool("read", tool, sources=merged)

    def _owned_call(self, call_ref) -> dict:
        """Read this submission's tree or its explicitly inherited fixed prefix."""
        session = self._session
        request_id = self._record["requestId"]
        call = session._calls.get(call_ref)
        if call is not None and call.get("requestId") == request_id:
            turn = session._turns.get(call.get("turnId"))
            if turn is not None and turn.get("requestId") == request_id:
                return call
        inherited = self._record.get("continuation")
        if inherited is not None:
            view = session._history_snapshot(
                branch_id=self._record["branchId"], head=inherited["head"])
            call = view.records.get("call:" + str(call_ref))
            if isinstance(call, dict) and call.get("callRef") == call_ref:
                turn = view.records.get("turn:" + str(call.get("turnId")))
                if (isinstance(turn, dict)
                        and turn.get("requestId") == call.get("requestId")
                        and isinstance(call.get("requestId"), str)):
                    return call
        raise ServiceError("invalid-workflow-call")

    def _facts_tool(self, call) -> dict:
        """The authorization subject of one fact read: the producing tool."""
        prepared = call.get("prepared")
        if isinstance(prepared, dict) and set(prepared) == {"preparedRef", "bytes"}:
            prepared = investigation.evidence_value(
                self._session, {"artifactRef": prepared["preparedRef"],
                                "bytes": prepared["bytes"]})
        return {"name": call["name"], "arguments": clone(prepared)}


async def _sample(context, key, config, entry, provider, material) -> str:
    """Sample within the captured invocation; late text cannot revise a phase."""
    session, record = context._session, context._record
    request_ref = None
    attempt = None
    messages = build_generation_messages(config.instructions, clone(material or ""))
    source, entry, provider, messages, _specs = apply_selection(
        session, record, config.name, config, entry, messages,
        provider=provider)
    origin, owner = request_attribution(session.kind, record)
    request_ref, request = build_request(source, entry, messages,
                                         origin=origin, purpose="answer",
                                         owner=owner, provider=provider)
    attach_sources(request, record)
    request["contextBudget"] = reestimate_budget(request, session)
    context._execution_check()
    # Stop and deadline keep deciding first; only then does an already
    # judged failure of this same request replace the dispatch. The
    # rebuilt estimate is not part of that match.
    replay = _failed_sample(session, request)
    if replay is not None:
        raise replay
    if not commit_model_request(
            session, record,
            [{"id": "request:" + request_ref, "value": request}]):
        raise ServiceError(MODEL_CODE)
    provider, entry = route_persisted(session, request, provider)
    session._check("execute", model=request["model"])
    context._execution_check()
    secret = resolve_secret(provider, session)
    context._execution_check()
    # The direct request's own sources are checked after the last host
    # callback and before the attempt exists: a refused sample registers
    # no spend.
    authorize_request_read(session, request)
    if exceeds_context(request, entry, session):
        raise ServiceError("context-budget")
    attempt = pending_attempt()
    context._execution_check()
    if not session._record_attempt(record["requestId"], request_ref, attempt):
        raise ServiceError("invalid-workflow-call")
    # Registration is not send permission. A stop, deadline or refused
    # authorization that wins before the stream means the attempt's outcome
    # is known locally; settle it under the identity it registered with so
    # no caller finds a pending record for a send that never happened.
    try:
        result = await run_attempt(session.protocol, provider,
                                   outbound(session, request), secret,
                                   record.get("deadlineAt"),
                                   qualify=context._execution_check,
                                   observation=session._observe_attempt(
                                       record["requestId"], request_ref,
                                       attempt["number"]))
    except asyncio.CancelledError:
        _settle_attempt(session, record, request_ref, attempt,
                        stopped_unknown_attempt(attempt))
        raise
    except (TimeoutError, ModelError) as error:
        code = "deadline" if isinstance(error, TimeoutError) else error.code
        _settle_attempt(session, record, request_ref, attempt,
                        failed_attempt(code, started_at(attempt), error))
        # A stop or expiry that won during the failed send still decides the
        # input after the attempt's own outcome is durable.
        context._execution_check()
        # The failure leaves this sample as a service error, so the cause's
        # diagnostic travels with it: the same allowed shape the attempt
        # already kept reaches the input terminal instead of being dropped by
        # the layer change.
        raise ServiceError(code, details=public_diagnostics(
            getattr(error, "details", None))) from None
    except ServiceError as error:
        _settle_attempt(session, record, request_ref, attempt,
                        failed_attempt(error.code, started_at(attempt), error))
        raise
    context._execution_check()
    try:
        text = stop_text(result)
    except ServiceError:
        terminal = succeeded_attempt(result, started_at(attempt))
        context._execution_check()
        session._record_attempt(record["requestId"], request_ref, terminal)
        raise
    terminal = succeeded_attempt(result, started_at(attempt))
    context._execution_check()
    workflow = checkpoint.bind_input(session._workflow, record["requestId"])
    session._commit_sample(record["requestId"], request_ref, terminal,
                          checkpoint.with_request(workflow, key, text,
                                                  response_ref=request_ref))
    return text


def _settle_attempt(session, record, request_ref, attempt, terminal) -> None:
    """Write one registered attempt's terminal before its failure propagates.

    Only a dispatch that already registered an attempt is settled: a refusal
    before registration stays zero-attempt, and the session's own closing and
    settled-input guards decide whether the write is still accepted.
    """
    if request_ref is None or attempt is None:
        return
    session._record_attempt(record["requestId"], request_ref, terminal)


#: Failure outcomes that are not a judgment of the request that was sent.
_UNJUDGED = ("stop-unknown",)


def _semantics(request: dict) -> dict:
    """The logical request a re-drive must match, without derived metadata.

    `frozenAt` is the earlier process's clock. `modelBindingHash` is the
    private dispatch fingerprint, and `estimatedInputTokens` is derived
    again from the outbound projection. Neither is part of what was asked.
    The logical payload and the window identity — model, messages, tools,
    sources, attribution, and the budget's window, output and headroom —
    still have to match.
    """
    body = {field: value for field, value in request.items()
            if field not in ("frozenAt", FINGERPRINT_FIELD)}
    budget = body.get("contextBudget")
    if isinstance(budget, dict):
        body["contextBudget"] = {
            field: value for field, value in budget.items()
            if field != "estimatedInputTokens"}
    return body


def _failed_sample(session, request):
    """The judged failure this same direct request already met, if any.

    A stable key's cache entry names its request only once the sample
    completed, and a failure leaves no entry at all: the frozen request and
    the attempt that ended it are then the only durable identity that key
    has. Recovery re-drives `advance` from the checkpoint and rebuilds that
    same request, so the attempt is found back by the request's own
    semantics — no in-memory index and no new clock reading take part. The
    recorded `code` and the diagnostic the attempt already kept become the
    phase's failure, which is what keeps a judged sample from being sent
    twice: a retry is the host's new input, not this re-drive.

    `stop-unknown` is not such a judgment — the send's outcome was lost
    rather than decided — so it stays resampleable, as the round entry
    keeps it.
    """
    records = session._journal.records
    identity = _semantics(request)
    attempts = snapshot.attempts(records)
    for reference, frozen in snapshot.requests(records).items():
        if not attempts.get(reference) or _semantics(frozen) != identity:
            continue
        for attempt in attempts[reference]:
            error = attempt.get("error")
            if (attempt.get("status") != "failed"
                    or not isinstance(error, dict)):
                continue
            code = error.get("code")
            if not isinstance(code, str) or code in _UNJUDGED:
                continue
            return ServiceError(code, details=public_diagnostics(
                error.get("details")))
    return None
