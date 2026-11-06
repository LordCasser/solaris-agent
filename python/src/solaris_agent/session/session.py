"""Session: persistent admission, the followUp queue, and stop decisions."""

import asyncio
import copy

from ..core.conversation import RECORD_KEY, read_messages
from ..core.conversation.delegation import child as delegation_child
from ..core.conversation.delegation import state as delegation_state
from ..core.execution import run_generation, run_loop, run_turn, run_workflow
from ..core.model import stopped_unknown_attempt
from ..core.surface import session_view, snapshot, submission_view
from ..core.tool import end as system_end
from ..core.tool import receipt as tool_receipt
from ..errors import ServiceError
from ..records import checkpoint
from ..records import loop as loop_records
from ..util.json_copy import clone
from ..util.time import now, seconds_until
from . import (admission, branch_view, branches, continuation, history, idle,
               interactive, loop as loop_session, steer, stop, workflow)
from .commit import decorate_timeline
from .status import FINISHED, SETTLED
from .submission import Submission

ATTEMPT_PREFIX = "attempt:"
_INPUT_STATUSES = ("accepted", "queued", "blocked", "completed", "failed",
                   "cancelled", "discarded")
_CALL_STATUSES = ("running", "succeeded", "failed", "not-executed")

# 取消/关闭后等待驱动任务结算的固定宽限;声明期限时再加剩余期限。
STOP_WAIT_SECONDS = 60.0
_TOOL_CONCURRENCY_LIMIT = "maxConcurrentTools"
_MAX_SAFE_INTEGER = 2**53 - 1


def _tool_limit_snapshot(channel) -> dict:
    """Copy the optional tool-concurrency declaration into session metadata."""
    if _TOOL_CONCURRENCY_LIMIT not in channel.limits:
        return {}
    return {_TOOL_CONCURRENCY_LIMIT: channel.limits[_TOOL_CONCURRENCY_LIMIT]}


def _session_channel_limits(channel, session_record) -> dict:
    """Restore the original tool-concurrency declaration for this session."""
    limits = dict(channel.limits)
    limits.pop(_TOOL_CONCURRENCY_LIMIT, None)
    if "toolLimits" in session_record:
        declared = session_record["toolLimits"]
        if not isinstance(declared, dict) or set(declared) - {_TOOL_CONCURRENCY_LIMIT}:
            raise ServiceError("corrupt-session", 503)
        value = declared.get(_TOOL_CONCURRENCY_LIMIT)
        if (_TOOL_CONCURRENCY_LIMIT in declared
                and (type(value) is not int or not 1 <= value <= _MAX_SAFE_INTEGER)):
            raise ServiceError("corrupt-session", 503)
        if channel.kind == "generation" and declared:
            raise ServiceError("corrupt-session", 503)
        limits.update(declared)
    # Older sessions had no saved tool limit and therefore retain the serial
    # default rather than inheriting a later deployment opt-in.
    return limits


def stop_wait(record) -> float:
    """Bound on waiting for a stopped driving task to settle.

    A provider may ignore cooperative cancellation, so the caller waits until
    the input's own deadline plus one fixed grace, or the grace alone when no
    deadline was declared. The saved decision has already won either way.
    """
    deadline = record.get("deadlineAt")
    if deadline is None:
        return STOP_WAIT_SECONDS
    return max(0.0, seconds_until(deadline)) + STOP_WAIT_SECONDS


def _valid_input(record, request_id) -> bool:
    """Check the replay shape of one input record.

    Only the fields the session reads back are required: the identity, the
    status vocabulary and the admitted content a promoted queue or recovered
    turn reuses. Settled terminals additionally need their output or code,
    which `submission_view` checks.
    """
    if not isinstance(record, dict):
        return False
    if record.get("requestId") != request_id or record.get("status") not in _INPUT_STATUSES:
        return False
    return isinstance(record.get("content"), str)


def _adopted_stop(record) -> dict | None:
    """Adopt a replayed stop decision; a malformed one is session corruption."""
    if record is None:
        return None
    if not isinstance(record, dict) or not isinstance(record.get("status"), str):
        raise ServiceError("corrupt-session")
    target = record.get("requestId")
    if target is not None and not isinstance(target, str):
        raise ServiceError("corrupt-session")
    return record


def attempt_key(reference, attempt) -> str:
    """The journal id of one attempt: `attempt:<requestRef>:<number>`.

    The number belongs to the record, so a retry's second attempt lands under
    its own id instead of overwriting the first one; a pending attempt and its
    terminal share it because both are built from the same registered record.
    """
    return ATTEMPT_PREFIX + reference + ":" + str(attempt["number"])


def require_authority(authorize, action, *, channel, session_id, principal) -> None:
    """Pass one action decision (create/execute/read/cancel) to the host callback.

    `True` allows the action, `False` denies it (forbidden), and any other
    value means the current decision is unavailable: the caller blocks instead
    of failing.
    """
    allowed = authorize({"action": action, "channel": channel,
                         "sessionId": session_id, "principal": principal})
    if allowed is True:
        return
    if allowed is False:
        raise ServiceError("forbidden")
    raise ServiceError("authorization-unavailable")


def end_validator(channel, content):
    """Bind one channel's final-output check to the input it validates.

    An interactive conversation has no separate final-output contract, so its
    declared `read_output` is also what checks an `end` candidate, and it
    receives the admitted content exactly as a plain completion does. Without
    one, `end` still requires a JSON object — the tool's own check.
    """
    check = getattr(channel, "read_output", None)
    if check is None:
        return None

    def validate(output):
        return check(output, clone(content))
    return validate


class Session:
    """Write coordination for one session's inputs, conversation, and stops.

    A generation session keeps its single input; an interactive session owns
    the main conversation and runs its inputs as turns, queueing followUps
    FIFO while a turn is active.
    """

    def __init__(self, *, session_id, channel, provider, model_entry, journal, protocol,
                 authorize, resolve_credential, principal, created_at, tools=(),
                 configurations=(), delegation=None, channel_limits=None):
        self.session_id = session_id
        self.channel = copy.copy(channel)
        self.channel.limits = dict(channel.limits if channel_limits is None
                                   else channel_limits)
        channel = self.channel
        self.provider = provider
        self.model_entry = model_entry
        self.journal = journal
        self.protocol = protocol
        self.principal = principal
        self.authorize = authorize
        self.resolve_credential = resolve_credential
        self.created_at = created_at
        self.kind = channel.kind
        self.interactive = channel.kind == "interactive"
        self.tools = list(tools)
        self.end_parameters = system_end.SPEC["parameters"]
        self._end_check = getattr(channel, "read_output", None)
        self.configurations = dict(configurations)
        self.delegation = delegation
        self.generation = 0
        self.conversation = None
        self._messages = []
        self._inputs = {}
        self._turns = {}
        self._calls = {}
        self._submissions = {}
        self._active = None
        self._recovering = None
        self._stop = None
        self._workflow = None
        self._investigations = {}
        self._children = {}
        self._inbox = {}
        self._waiters = []
        self._loop = None
        self._loop_timer = None
        self._closing = False
        if self.interactive:
            self._adopt_conversation()

    @classmethod
    def restore(cls, *, session_id, channel, provider, model_entry, journal, protocol,
                authorize, resolve_credential, principal, tools=(), configurations=(),
                delegation=None):
        """Reopen one session from its replayed journal records."""
        created = journal.records.get("session")
        if not isinstance(created, dict) or not isinstance(created.get("createdAt"), str):
            raise ServiceError("corrupt-session")
        session = cls(session_id=session_id, channel=channel, provider=provider,
                      model_entry=model_entry, journal=journal, protocol=protocol,
                      authorize=authorize, resolve_credential=resolve_credential,
                      principal=principal, created_at=created["createdAt"], tools=tools,
                      configurations=configurations, delegation=delegation,
                      channel_limits=_session_channel_limits(channel, created))
        session._stop = _adopted_stop(journal.records.get("stop"))
        for key, record in journal.records.items():
            if key.startswith("turn:"):
                session._adopt_turn(key, record)
        for key, record in journal.records.items():
            if key.startswith("input:"):
                session._adopt_input(key[len("input:"):], record)
            elif key.startswith("call:"):
                session._adopt_call(key[len("call:"):], record)
            elif key.startswith("inbox:"):
                session._inbox[key[len("inbox:"):]] = record
        if session.interactive:
            for record in session._inputs.values():
                turn_id = record.get("turnId")
                if turn_id is None:
                    if record["status"] == "accepted":
                        raise ServiceError("corrupt-session")
                elif turn_id not in session._turns:
                    raise ServiceError("corrupt-session")
        if session.interactive or session.kind in ("workflow", "loop"):
            for record in session._calls.values():
                if record.get("turnId") not in session._turns:
                    raise ServiceError("corrupt-session")
        if session.kind in ("workflow", "loop"):
            workflow.adopt(session, journal.records.get(checkpoint.WORKFLOW_KEY))
        if session.kind == "loop":
            loop_session.adopt(session, journal.records.get(loop_records.LOOP_KEY))
        delegation_child.adopt_children(session)
        return session

    def _adopt_conversation(self) -> None:
        """Load the replayed main conversation and its physical history."""
        conversation = self.journal.records.get(RECORD_KEY)
        if not isinstance(conversation, dict):
            raise ServiceError("corrupt-session")
        self.conversation = conversation
        self._messages = read_messages(self.journal.records, conversation)

    def _adopt_input(self, request_id, record) -> None:
        """Adopt one replayed input: settled work publishes, interrupted work
        awaits recover, and a queued delivery simply waits for its turn."""
        if not _valid_input(record, request_id):
            raise ServiceError("corrupt-session")
        self._inputs[request_id] = record
        submission = Submission(request_id)
        settled = self.settled_view(record)
        if settled is not None:
            submission.finish(settled)
        elif self._recovering is None and self._awaits_recovery(record):
            self._recovering = (submission, record)
        self._submissions[request_id] = submission

    def _adopt_turn(self, key, record) -> None:
        """Adopt one replayed turn; its journal key carries its turn id."""
        if (not isinstance(record, dict)
                or not isinstance(record.get("turnId"), str)
                or key != "turn:" + record["turnId"]):
            raise ServiceError("corrupt-session")
        self._turns[record["turnId"]] = record

    def _adopt_call(self, ref, record) -> None:
        """Adopt one replayed tool-call record keyed by its call reference."""
        if (not isinstance(record, dict) or record.get("callRef") != ref
                or record.get("status") not in _CALL_STATUSES
                or not isinstance(record.get("turnId"), str)):
            raise ServiceError("corrupt-session")
        self._calls[ref] = record

    def append(self, changes, *, point_kind=None) -> int:
        """Append one decorated business batch; callers mirror after success.

        Keeping the existing mirror and publication steps at their callsites
        preserves handle registration and the stop/terminal batch boundaries.
        The journal alone owns the committed head, including on write failure.
        """
        batch = decorate_timeline(self.kind, self.journal.records,
                                  self.journal.seq + 1, changes, point_kind)
        return self.journal.append(batch)

    def apply_batch(self, batch) -> None:
        """Mirror one committed batch into the in-memory projections."""
        interactive.apply_changes(self, batch)
        for change in batch:
            if change["id"] == loop_records.LOOP_KEY:
                loop_session.apply(self, change["value"])

    def loop_terminal(self, terminal) -> list:
        """The loop schedule revision that belongs in one round's terminal batch."""
        return loop_session.terminal_changes(self, terminal)

    def loop_stop(self) -> list:
        """The loop schedule revision that ends future triggers."""
        return loop_session.stop_changes(self)

    def commit_workflow(self, revise, *, qualify) -> None:
        """Qualify a save, then derive it from the latest committed checkpoint.

        The Context's internal builder captures only an already cloned JSON
        value, so deriving it after qualification cannot reenter host code.
        """
        qualify()
        changed = revise(self._workflow)
        batch = [{"id": checkpoint.WORKFLOW_KEY, "value": changed}]
        self.append(batch, point_kind="workflow-checkpoint")
        self.apply_batch(batch)

    def commit_sample(self, request_id, reference, attempt, workflow) -> None:
        """Commit a direct request's attempt result and its cache in one batch.

        The stable-key cache and the attempt that produced it are one fact: a
        crash between them would let the next phase re-sample a request the
        journal already shows as answered, so both land together.
        """
        if self.input_settled(request_id):
            return
        batch = [{"id": attempt_key(reference, attempt), "value": attempt},
                 {"id": checkpoint.WORKFLOW_KEY, "value": workflow}]
        self.append(batch)
        self.apply_batch(batch)

    def configuration(self, name) -> tuple:
        """Resolve one workflow configuration name to its runtime binding.

        Returns the frozen configuration, its model catalog entry, its
        provider, and its resolved tool list.
        """
        binding = self.configurations.get(name) if isinstance(name, str) else None
        if binding is None:
            raise ServiceError("invalid-workflow-call")
        return binding

    def input_settled(self, request_id) -> bool:
        """Whether one input already reached a terminal or checkpoint state.

        An interactive input is settled by its turn: the delivery record keeps
        reporting that the input was included, never what came of it.
        """
        record = self._inputs.get(request_id)
        return record is not None and self.settled_view(record) is not None

    def settled_view(self, record) -> dict | None:
        """One input's settled result, or None while its work is still open."""
        turn = self._turns.get(record.get("turnId"))
        if turn is not None:
            if turn["status"] == "running":
                return None
            return submission_view(record, turn)
        if record["status"] in SETTLED:
            return submission_view(record)
        return None

    def result_view(self, record) -> dict:
        """The public result of one terminal input: its turn owns it when bound."""
        return submission_view(record, self._turns.get(record.get("turnId")))

    def settled_code(self, request_id) -> str:
        """The cause that settled one input, read from its turn when it has one."""
        record = self._inputs.get(request_id)
        if record is None:
            return "cancelled"
        turn = self._turns.get(record.get("turnId"))
        return tool_receipt.settled_close_code(turn if turn is not None else record)

    def _awaits_recovery(self, record) -> bool:
        """Whether one input's work was interrupted and needs explicit recovery."""
        if self.kind == "workflow":
            current = self.journal.records.get("current")
            if current is None or record.get("branchId") != current["branchId"]:
                return False
        turn = self._turns.get(record.get("turnId"))
        if turn is not None:
            return turn["status"] == "running"
        return not self.interactive and record["status"] == "accepted"

    def check(self, action) -> None:
        """Check one action against the host authorization callback."""
        require_authority(self.authorize, action, channel=self.channel.name,
                          session_id=self.session_id, principal=self.principal)

    def check_tool(self, action, tool) -> None:
        """Check one action that reads a specific tool's committed material.

        A fact or evidence read names the tool whose sources bound it, so the
        host sees the same `tool`+`sources` shape a dispatch authorization
        carries and can decide per resource rather than per action name.
        """
        access = {"action": action, "channel": self.channel.name,
                  "sessionId": self.session_id, "principal": self.principal,
                  "tool": tool, "sources": self.sources_for(tool)}
        allowed = self.authorize(access)
        if allowed is True:
            return
        if allowed is False:
            raise ServiceError("forbidden")
        raise ServiceError("authorization-unavailable")

    def sources_for(self, tool) -> list:
        """The declared material sources of one tool name, deduplicated.

        A tool name resolves against this session's whole declared surface —
        the channel's own tools plus every workflow/delegation configuration —
        because a fact read may address a call an investigation made with a
        configured tool the main channel never declared.
        """
        name = (tool or {}).get("name")
        for definition in self._definitions():
            if definition.name == name:
                return list(definition.sources)
        return []

    def _definitions(self) -> list:
        """Every tool definition this session can have dispatched."""
        found = list(self.tools)
        for _config, _entry, _provider, tools in self.configurations.values():
            found.extend(tools)
        if self.delegation is not None:
            for _config, _entry, _provider, tools in self.delegation["targets"].values():
                found.extend(tools)
        return found

    def end_validate(self, record):
        """The end-argument check bound to one input's admitted content."""
        return end_validator(self.channel, record["content"])

    @property
    def input_record(self) -> dict | None:
        """The latest input record; a generation session keeps exactly one."""
        records = list(self._inputs.values())
        return records[-1] if records else None

    def _history_snapshot(self, *, branch_id=None, head=None):
        """The fixed path used by internal conversation and fact readers."""
        return history.snapshot(self, branch_id, head)

    def _history_messages(self, view, conversation_key):
        """Validated original messages for a conversation in a fixed snapshot."""
        return history.conversation_messages(self, view, conversation_key)

    def _history_context(self, conversation_key=RECORD_KEY, *, view=None,
                         through_index=None):
        """Prepare one authorized branch projection without changing allocation."""
        return history.context(self, conversation_key, view=view,
                               through_index=through_index)

    def history(self) -> list[dict]:
        """The current branch's actual model messages, including adopted summary."""
        return self._history_context().messages

    async def submit(self, *, request_id, content, branch_id=None,
                     mode="followUp") -> Submission:
        """Admit followUp or steer on current; old ids read the original.

        Branch validation and persistence share the synchronous commit segment
        in `admission.submit`, including queued input registration.
        """
        return admission.submit(self, request_id=request_id, content=content,
                                branch_id=branch_id, mode=mode)

    async def continue_workflow(self, *, request_id, branch_id) -> Submission:
        """Continue a selected rewind branch from its inherited checkpoint."""
        return continuation.continue_workflow(
            self, request_id=request_id, branch_id=branch_id)

    def _drive(self, submission, record) -> None:
        """Start the driving task for one immediately running input."""
        self._active = record["requestId"]
        task = asyncio.create_task(self._run(submission, record))
        submission.attach(task)

    async def _run(self, submission, record) -> None:
        """Drive one input so wait() always resolves to a persisted terminal.

        Every failure — a service error, an unexpected exception, or a host
        callback raising outside `Exception` — becomes the input's persisted
        terminal, matching the crash rule that a panic still finalizes work;
        a failed write still publishes the same code so a waiter never hangs
        on a result that cannot arrive. Process-level signals are re-raised
        after that write instead of being swallowed.
        """
        try:
            if self.interactive:
                await run_turn(self, submission, record)
            elif self.kind == "workflow":
                await run_workflow(self, submission, record)
            elif self.kind == "loop":
                await run_loop(self, submission, record)
            else:
                await run_generation(self, submission, record)
        except asyncio.CancelledError:
            raise
        except BaseException as error:
            code = error.code if isinstance(error, ServiceError) else "internal-error"
            try:
                self.fail_input(submission, record, code)
            except Exception:
                submission.finish({"status": "failed", "code": code})
            if isinstance(error, (KeyboardInterrupt, SystemExit)):
                raise

    def workflow_child_tasks(self, record) -> list:
        """Existing descendant tasks owned by this original workflow input."""
        return [child.task for child in self._children.values()
                if child.request_id == record["requestId"] and child.task is not None]

    def workflow_stop_wait(self, record) -> float:
        """Give the invocation driver the original bounded stop policy."""
        return stop_wait(record)

    def complete_input(self, submission, record, output, *, qualify=None) -> None:
        """Stage success, then qualify after the terminal and schedule clocks."""
        self._publish(submission, {**record, "status": "completed", "output": output,
                                   "completedAt": now()}, qualify=qualify)

    def claim_steer(self, record, *, extra=None) -> bool:
        """Claim pending input, pairing a deferred end before its new messages."""
        return steer.claim(self, record, extra=extra)

    def defer_completion(self, record, extra) -> None:
        """Pair a staged end when accepted internal material defers success."""
        interactive.defer_completion(self, record, extra)

    def steer_pending(self, record) -> bool:
        """Whether a completion wait must recheck unbound external input."""
        return bool(steer.pending(self, record))

    def turn_interrupted(self, record) -> bool:
        """Whether the main turn is no longer eligible for completion."""
        return steer.interrupted(self, record)

    def effective_record(self, record) -> dict:
        """Use the current turn's tightened deadline for the next boundary."""
        return steer.effective_record(self, record)

    def complete_turn(self, submission, record, output, assistant_text=None,
                      extra=None) -> bool:
        """Persist one turn terminal, then start the next queued input.

        A plain completion carries its assistant message; an end completion
        carries the end call receipt (`extra`) and the validated end
        arguments as the output instead.
        """
        completed = interactive.close_turn(
            self, submission, self._turn_of(record), "completed", output=output,
            assistant_text=assistant_text, extra=extra)
        if completed:
            interactive.pump(self)
        return completed

    def fail_input(self, submission, record, code, *, interrupted=False) -> None:
        """Persist the failed terminal record and publish the failure.

        An interactive failure closes its turn and discards the queued inputs
        in the same batch: only a saved failure or stop decision may drop the
        queue. A workflow failure instead closes its active investigations and
        their open tool calls in the same batch. `interrupted` marks the
        outcome a crash lost rather than one the service judged (see
        `recover`); it is the only shape that also honors a decision naming
        another input.
        """
        if self.interactive:
            interactive.close_turn(self, submission, self._turn_of(record),
                                   "failed", code=code, interrupted=interrupted)
            interactive.pump(self)
        elif self.kind in ("workflow", "loop"):
            terminal = {**record, "status": "failed", "code": code,
                        "failedAt": now()}
            workflow.close_input(self, submission, terminal)
        else:
            self._publish(submission, {**record, "status": "failed", "code": code,
                                       "failedAt": now()})

    def block_input(self, submission, record, code) -> None:
        """Persist the blocked checkpoint; blocked stays distinct from failed."""
        if self.interactive:
            interactive.block_turn(self, submission, record, code)
            return
        self._publish(submission, {**record, "status": "blocked", "code": code,
                                   "blockedAt": now()})

    def _turn_of(self, record) -> dict:
        """The turn one interactive input is included in."""
        turn = self._turns.get(record.get("turnId"))
        if turn is None:
            raise ServiceError("corrupt-session", 503)
        return turn

    def record_attempt(self, request_id, reference, attempt) -> bool:
        """Persist one attempt record unless its input already settled.

        An attempt is registered as `pending` before dispatch and replaced by
        its terminal record under the same journal id — the id carries the
        attempt's own number — so a crash during the call leaves a real fact
        instead of an invisible invocation. Returns whether the record was
        written; a stopped or terminal input rejects both the registration and
        its completion.
        """
        if self.input_settled(request_id):
            return False
        self.append([{"id": attempt_key(reference, attempt),
                      "value": attempt}])
        return True

    def stopped_terminal(self, record) -> dict | None:
        """The saved stop decision as one input's terminal, when it addresses it.

        A stop record written before decisions named their input has no
        `requestId`; it then addresses every unfinished input of the session,
        the only recoverable reading of that older shape.
        """
        stop = self._stop
        if stop is None or record["status"] == "cancelled":
            return None
        target = stop.get("requestId")
        if target is not None and target != record["requestId"]:
            return None
        stopped = {key: value for key, value in record.items()
                   if key not in ("code", "blockedAt", "failedAt", "completedAt")}
        return {**stopped, "status": "cancelled",
                "cancelledAt": stop.get("requestedAt") or now()}

    def stopped_turn(self, turn) -> dict | None:
        """The saved stop decision as one turn's terminal, when it addresses it.

        A terminal that arrives after the stop was saved must not rewrite it:
        the turn closes as cancelled at the stop's own request time. A stop
        saved before decisions named their input addresses every open turn.
        """
        stop = self._stop
        if stop is None or turn["status"] != "running":
            return None
        target = stop.get("requestId")
        if target is not None and target != turn["requestId"]:
            return None
        return {**turn, "status": "cancelled",
                "endedAt": stop.get("requestedAt") or now()}

    def _pending_attempts(self, request_id=None) -> list[tuple[str, dict]]:
        """Pending authoritative attempts owned by one input or this session."""
        records = self.journal.records
        requests = snapshot.requests(records)
        pending = []
        for reference, attempts in snapshot.attempts(records).items():
            request = requests.get(reference)
            if request is None:
                raise snapshot.corrupt()
            owner = snapshot.owner(requests, request)
            if request_id is not None and owner["submissionId"] != request_id:
                continue
            for attempt in attempts:
                if attempt.get("status") != "pending":
                    continue
                number = attempt["number"]
                suffixed_key = attempt_key(reference, attempt)
                key = (suffixed_key if suffixed_key in records
                       else ATTEMPT_PREFIX + reference)
                pending.append((key, attempt))
        return pending

    def record_stop_unknown(self, request_id=None) -> None:
        """Batch-settle pending attempts belonging to a stopped input.

        With no input id, settle every pending request owned by this session,
        as used by close. Request attribution comes from each frozen request;
        no execution class or neighboring input is inferred.
        """
        changes = [{"id": key, "value": stopped_unknown_attempt(attempt)}
                   for key, attempt in self._pending_attempts(request_id)]
        if changes:
            self.append(changes)

    def _publish(self, submission, changed, *, qualify=None) -> None:
        """Commit one input record unless a terminal already won.

        A saved stop decision addresses its own input, so an input left
        unfinished after a stop (for example a crash before the terminal
        write) still finishes as cancelled instead of being dropped. A loop
        round carries its schedule revision in the same batch.
        """
        current = self._inputs.get(changed["requestId"])
        if current is not None and current["status"] in SETTLED:
            if qualify is not None:
                qualify()
            return
        changed = self.stopped_terminal(changed) or changed
        batch = [{"id": "input:" + changed["requestId"], "value": changed}]
        batch.extend(self.loop_terminal(changed))
        if qualify is not None:
            qualify()
        self.append(batch)
        self.apply_batch(batch)
        submission.finish(submission_view(changed))

    async def cancel(self, turn_id=None, *, scope=None, queue=None,
                     branch_id=None) -> dict:
        """Stop the captured target through the cancel transaction in `.stop`."""
        return await stop.cancel(self, turn_id, scope=scope, queue=queue,
                                 branch_id=branch_id)

    async def interrupt_and_send(self, *, request_id, content, turn_id=None,
                                 scope=None, queue=None,
                                 branch_id=None) -> Submission:
        """Admit and stop through the single-commit transaction in `.stop`."""
        return await stop.interrupt_and_send(
            self, request_id=request_id, content=content, turn_id=turn_id,
            scope=scope, queue=queue, branch_id=branch_id)

    async def _settle_stop(self, record, stopped) -> None:
        """Wait for the abandoned driver, then promote the preserved head.

        If the bounded wait expires, settle every pending request frozen for
        the canonical input in one journal batch. Promotion comes last so a
        newly started turn's requests cannot enter that settlement.
        """
        if self.interactive:
            record = steer.canonical_record(self, record)
            steer.publish(self, stopped)
        submission = self._submissions[record["requestId"]]
        submission.finish(self.result_view(stopped))
        submission.cancel()
        if not await submission.join(stop_wait(self.effective_record(record))):
            self.record_stop_unknown(record["requestId"])
        interactive.pump(self)

    async def when_idle(self) -> None:
        """Return once this session has no open work left to settle.

        The wait reads the same busy criterion `rewind` and `safe_points` use
        (`branches.open_work`) rather than keeping a second state owner, and it
        writes nothing: no journal record, no dispatch, no recovery, no waiter
        list. See `.idle.when_idle` for the two shapes that end the wait — the
        counts reach zero, or every remaining count is a committed fact with no
        driving task behind it.
        """
        await idle.when_idle(self, stop_wait)

    def recover(self) -> bool:
        """Finalize interrupted work after an explicit host recovery call.

        A driving attempt cannot survive a restart, so the interrupted input
        is closed with `result-unknown`; for interactive this failure also
        settles the not-yet-started queue in the same batch, because only
        a saved failure or stop decision may drop queued inputs. That finalize
        is marked `interrupted`: the outcome was lost, not judged, so a saved
        `queue=preserve` decision governs it even when it named the input the
        crash had already left behind. A stop decision saved before the crash
        keeps precedence and finishes its own input as cancelled instead. A
        turn interrupted while suspended in one observe wait resumes instead:
        the wait rebuilds from the admitted ToolCall and its children keep
        running. Call inside the host event loop so a resumed turn can start;
        a loop session additionally re-derives its next fixed point and
        re-arms the timer there.
        """
        if self.kind == "loop":
            return loop_session.recover(self)
        if self.kind == "workflow":
            return workflow.recover(self)
        if self._recovering is not None:
            submission, record = self._recovering
            self._recovering = None
            if self._resumable(record):
                delegation_child.resume_after_restart(self, record["turnId"])
                self._drive(submission, record)
                return True
            self.fail_input(submission, record, "result-unknown",
                            interrupted=True)
            # 停止决定要求保留队列时,这次收尾没有丢弃它们:收尾后按原序
            # 启动队首,别把保留的输入留在无人推进的状态。丢弃过队列时
            # pump 自然找不到队首,故不分支。
            interactive.pump(self)
            return True
        if self.interactive:
            return interactive.resume_queue(self)
        return False

    def _resumable(self, record) -> bool:
        """Whether an interrupted interactive turn resumes from its wait.

        A trailing admitted observe(wait) is the turn's committed position:
        its own model round already completed (the batch exists), so the
        wait rebuilds from the original ToolCall. Any other interruption
        point closes as result-unknown; only a turn still running can resume.
        """
        if not self.interactive or record.get("turnId") is None:
            return False
        turn = self._turns.get(record["turnId"])
        if turn is None or turn["status"] != "running":
            return False
        return delegation_state.suspended_wait(self, self, record["turnId"]) is not None

    async def close(self) -> None:
        """Cancel in-flight work, wait for it within a bound, then close the journal.

        Closing keeps the recoverable checkpoint: it is not a business cancel
        and never writes a stop decision or a terminal input record. It is also
        not a fold boundary, so the closing flag withholds safe points while it
        runs. A provider that ignores cancellation must not keep the server open
        forever, so each driving task is awaited only until its bound expires:
        the abandoned attempt is recorded, the waiter is released, and the
        journal is closed even when settling fails for a reason other than a
        service error.
        """
        try:
            self._closing = True
            loop_session.cancel_timer(self)
            delegation_child.cancel_tasks(self)
            for submission in self._submissions.values():
                submission.cancel()
            for request_id, submission in self._submissions.items():
                if await submission.join(stop_wait(self._inputs.get(request_id) or {})):
                    continue
                submission.finish({"status": "failed", "code": "stop-unknown"})
            self.record_stop_unknown()
        finally:
            # 收尾期间结算的轮次可能又装上新定时器:关日志前再撤一次。
            loop_session.cancel_timer(self)
            self.journal.close()

    def messages(self, *, branch_id=None, head=None, cursor=None, limit=50,
                 until_commit=None) -> dict:
        """Read original messages from one fixed branch/head/commit snapshot."""
        return history.messages(self, branch_id=branch_id, head=head,
                                cursor=cursor, limit=limit,
                                until_commit=until_commit)

    def safe_points(self, *, branch=None, cursor=None, limit=None) -> dict:
        """List the points where this session may safely fork, on one branch path.

        A read: it authorizes, takes one snapshot of the committed timeline and
        the runtime counts, and answers from them without writing anything. The
        branch defaults to `current`; a frozen branch stays readable by name.
        Only `interactive` and `workflow` can fork, so other kinds refuse by
        kind before anything is read (design-f9 §六).
        """
        return branches.safe_points(self, branch=branch, cursor=cursor, limit=limit)

    def rewind(self, *, operation_id, point_id, expected_head) -> dict:
        """Fork a new branch at one safe point and select it, in one commit.

        The command checks the caller's `{branchId, head}` snapshot against the
        current marker, refuses while any work is still open, and then freezes
        the old branch, starts the new one at the point's node, selects it and
        keeps the receipt in a single batch. It only prepares a starting point:
        no input is admitted, nothing is dispatched, and no old execution
        revives (design-f9 §二). Repeating the same operation id with the same
        arguments returns the original receipt instead of switching twice.
        """
        return branches.rewind(self, operation_id=operation_id, point_id=point_id,
                               expected_head=expected_head)

    def view(self) -> dict:
        """Return the committed status and minimal current session summary.

        Interactive/workflow add a branch-local status, branch identity, and
        active flag derived from their committed inputs/turns. Generation keeps
        its original fields; loop also projects its schedule, whose `active`
        field describes the schedule rather than branch activity. This view
        never carries round content or local task-settling state.
        """
        self.check("read")
        section = loop_session.view(self) if self.kind == "loop" else None
        projection = None
        if self.kind in branch_view.KINDS:
            projection = branch_view.project(
                self.kind, self.journal.records.get("current"),
                self._inputs, self._turns)
            status = projection.pop("status")
        else:
            record = self._view_record()
            status = record["status"] if record is not None else "open"
        view = session_view(self.session_id, self.channel.name, self.channel.kind,
                            status, self.created_at, section)
        if projection is not None:
            view.update(projection)
        return view

    def _view_record(self) -> dict | None:
        """Pick the unfinished input, else the latest non-discarded input."""
        records = list(self._inputs.values())
        for record in records:
            if record["status"] not in FINISHED:
                return record
        for record in reversed(records):
            if record["status"] != "discarded":
                return record
        return records[-1] if records else None
