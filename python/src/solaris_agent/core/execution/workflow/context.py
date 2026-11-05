"""WorkflowContext: the public host handle of one advance invocation."""

from ....errors import ModelError, ServiceError
from ....records import checkpoint
from ....util.json_copy import clone
from ....util.time import expired
from ...context import build_generation_messages
from ...model import build_request, run_attempt, succeeded_attempt
from ..generation import (failed_attempt, register_attempt, request_attribution,
                          resolve_secret, started_at, stop_text)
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

    def _check(self) -> None:
        """Reject use outside a live advance of a still-runnable input."""
        if self._closed or self._session.input_settled(self._record["requestId"]):
            raise ServiceError("invalid-workflow-call")

    async def request(self, key, configuration, material=None):
        """One direct no-tool sample; its text is cached under the stable key."""
        self._check()
        checkpoint.valid_key(key)
        config, entry, provider, _tools = self._session.configuration(configuration)
        cached = self._session._workflow["requests"].get(key)
        if cached is not None and cached.get("status") == "completed":
            return cached["text"]
        return await _sample(self._session, self._record, key, config, entry,
                             provider, material)

    async def investigate(self, key, configuration, material=None):
        """Create or reuse the isolated investigation named by the stable key."""
        self._check()
        checkpoint.valid_key(key)
        session = self._session
        session.configuration(configuration)
        existing = session._workflow["investigations"].get(key)
        if existing is not None and existing.get("status") == "completed":
            session._history_context(existing["conversationKey"])
            return existing["candidate"]
        carrier = None
        if existing is not None:
            carrier = session._investigations.get(existing.get("conversationKey"))
        if existing is None or existing.get("status") != "active" or carrier is None:
            carrier = investigation.create(session, self._record, key, configuration,
                                           material)
        return await investigation.drive(session, self._submission, self._record,
                                          carrier)

    def save(self, value) -> None:
        """Persist one phase result as the next checkpoint revision."""
        self._admissible()
        workflow = checkpoint.with_saved(self._session._workflow, value)
        self._session.commit_workflow(workflow)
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
        self._session.complete_input(self._submission, self._record, final)
        self._changed = True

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
        if expired(self._record.get("deadlineAt")):
            raise ServiceError("deadline")
        self._session.check("execute")

    def tool_facts(self, call_ref) -> dict:
        """Project one committed investigation tool call by its callRef.

        The call must belong to this submission's tree or the fixed prefix
        explicitly inherited by its continuation. Sibling facts stay outside
        that boundary, whatever callRef the caller knew.
        """
        self._check()
        call = self._owned_call(call_ref)
        tool = self._facts_tool(call)
        self._session.check_tool("read", tool)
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
        self._session.check_tool("read", tool)
        return clone(investigation.evidence_value(self._session, call["evidence"]))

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


async def _sample(session, record, key, config, entry, provider, material) -> str:
    """Run one direct no-tool sample and cache its text under the stable key.

    Attempt bookkeeping follows the generation chain: the attempt registers
    as pending before dispatch and completes under the same journal id; a
    failure raises so the driver maps the workflow input's terminal. The
    successful attempt and the stable-key cache commit in one batch, so a
    crash can never leave an answered request that the next phase re-samples.
    """
    request_ref = None
    attempt = None
    try:
        messages = build_generation_messages(config.instructions, material or "")
        origin, owner = request_attribution(session.kind, record)
        request_ref, request = build_request(config, entry, messages,
                                             origin=origin, purpose="answer",
                                             owner=owner)
        session.append([{"id": "request:" + request_ref, "value": request}])
        session.check("execute")
        secret = resolve_secret(provider, session)
        attempt = register_attempt(session, record, request_ref)
        if attempt is None:
            raise ServiceError("invalid-workflow-call")
        result = await run_attempt(session.protocol, provider, request, secret)
        text = stop_text(result)
    except TimeoutError as error:
        session.record_attempt(record["requestId"], request_ref,
                               failed_attempt("deadline", started_at(attempt), error))
        raise ServiceError("deadline") from None
    except ModelError as error:
        if request_ref is not None:
            session.record_attempt(record["requestId"], request_ref,
                                   failed_attempt(error.code, started_at(attempt), error))
        raise ServiceError(error.code) from None
    session.commit_sample(record["requestId"], request_ref,
                          succeeded_attempt(result, started_at(attempt)),
                          checkpoint.with_request(session._workflow, key, text))
    return text
