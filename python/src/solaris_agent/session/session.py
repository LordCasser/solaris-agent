"""Session: persistent admission, the followUp queue, and stop decisions."""

import asyncio
import re

from ..core.conversation import RECORD_KEY, read_messages
from ..core.conversation.delegation import child as delegation_child
from ..core.conversation.delegation import state as delegation_state
from ..core.execution import run_generation, run_loop, run_turn, run_workflow
from ..core.model import stopped_unknown_attempt
from ..core.surface import message_page, session_view, submission_view
from ..core.tool import end as system_end
from ..core.tool import receipt as tool_receipt
from ..errors import ServiceError
from ..records import checkpoint
from ..records import loop as loop_records
from ..util.json_copy import clone
from ..util.time import now, seconds_until
from . import branches, idle, interactive, loop as loop_session, workflow
from .status import FINISHED, OPEN_TURNS, SETTLED, TERMINAL
from .submission import Submission

_REQUEST_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
ATTEMPT_PREFIX = "attempt:"
_INPUT_STATUSES = ("accepted", "queued", "blocked", "completed", "failed",
                   "cancelled", "discarded")
_CALL_STATUSES = ("running", "succeeded", "failed", "not-executed")
#: 取消的两个正交参数:scope 决定停不停未来触发,queue 决定排队输入的处置。
_SCOPES = ("current-turn", "session")
_QUEUES = ("discard", "preserve")

# 取消/关闭后等待驱动任务结算的固定宽限;声明期限时再加剩余期限。
STOP_WAIT_SECONDS = 60.0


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


def _validate(request_id, content) -> None:
    if not isinstance(request_id, str) or request_id in (".", ".."):
        raise ServiceError("invalid-request-id")
    if _REQUEST_ID.fullmatch(request_id) is None:
        raise ServiceError("invalid-request-id")
    if not isinstance(content, str) or not content:
        raise ServiceError("invalid-input")


def cancel_choices(kind, scope, queue) -> tuple[str, str]:
    """Resolve one cancel's two orthogonal parameters against their defaults.

    `scope` is observable only for a schedule: a loop's `session` scope also
    ends every future trigger, `current-turn` leaves them running. No other
    kind has a future trigger to stop, so both values mean the same thing
    there — which is why the default is per kind: the session-wide cancel
    keeps covering a loop's future triggers, while the other kinds keep their
    present and only possible reading. `queue` defaults to `discard`, the
    shape every stop record written before the parameter existed already
    carries by omitting the field.

    Both parameters are public enums, so an unknown value is the existing
    `invalid-input` refusal rather than a new code.
    """
    if scope is not None and scope not in _SCOPES:
        raise ServiceError("invalid-input")
    if queue is not None and queue not in _QUEUES:
        raise ServiceError("invalid-input")
    return (scope or ("session" if kind == "loop" else "current-turn"),
            queue or "discard")


class Session:
    """Write coordination for one session's inputs, conversation, and stops.

    A generation session keeps its single input; an interactive session owns
    the main conversation and runs its inputs as turns, queueing followUps
    FIFO while a turn is active.
    """

    def __init__(self, *, session_id, channel, provider, model_entry, journal, protocol,
                 authorize, resolve_credential, principal, created_at, tools=(),
                 configurations=(), delegation=None):
        self.session_id = session_id
        self.channel = channel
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
                      configurations=configurations, delegation=delegation)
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

    def commit_workflow(self, changed) -> None:
        """Commit one workflow checkpoint revision and mirror it in memory."""
        batch = [{"id": checkpoint.WORKFLOW_KEY, "value": changed}]
        self.journal.append(batch)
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
        self.journal.append(batch)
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
        return found

    def end_validate(self, record):
        """The end-argument check bound to one input's admitted content."""
        return end_validator(self.channel, record["content"])

    @property
    def input_record(self) -> dict | None:
        """The latest input record; a generation session keeps exactly one."""
        records = list(self._inputs.values())
        return records[-1] if records else None

    def history(self) -> list[dict]:
        """Return the committed physical message list of the main conversation."""
        return self._messages

    async def submit(self, *, request_id, content) -> Submission:
        """Accept one business input; identical request ids are idempotent.

        An idle conversation starts the input immediately and appends its user
        message; a busy one persists the input as queued behind the active
        turn, keeping the queued input's own admission deadline. An interactive
        input goes through the shared delivery mechanism as a next-turn
        delivery; the other channel kinds keep their own admission batches.
        """
        existing = self._submissions.get(request_id)
        if existing is not None:
            return existing
        if not self.interactive and self._submissions:
            raise ServiceError("input-limit")
        _validate(request_id, content)
        wakeup = True
        if self.kind == "loop":
            batch, record = loop_session.stage_first(self, request_id, content)
        elif self.kind == "workflow":
            batch, record = workflow.stage_admission(self, request_id, content)
        else:
            delivered = interactive.deliver_input(self, request_id, content)
            batch, record = delivered["batch"], delivered["record"]
            wakeup = delivered["wakeup"]
        self.journal.append(batch)
        self.apply_batch(batch)
        submission = Submission(request_id)
        self._submissions[request_id] = submission
        if wakeup and record["status"] == "accepted":
            self._drive(submission, record)
        return submission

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

    def complete_input(self, submission, record, output) -> None:
        """Persist the completed terminal record and publish the result."""
        self._publish(submission, {**record, "status": "completed", "output": output,
                                   "completedAt": now()})

    def complete_turn(self, submission, record, output, assistant_text=None,
                      extra=None) -> None:
        """Persist one turn terminal, then start the next queued input.

        A plain completion carries its assistant message; an end completion
        carries the end call receipt (`extra`) and the validated end
        arguments as the output instead.
        """
        interactive.close_turn(self, submission, self._turn_of(record),
                               "completed", output=output,
                               assistant_text=assistant_text, extra=extra)
        interactive.pump(self)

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
        self.journal.append([{"id": attempt_key(reference, attempt),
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

    def _pending_attempt(self) -> tuple[str, dict] | None:
        """The latest attempt record while it still has no observed outcome."""
        for key in reversed(self.journal.records):
            if not key.startswith(ATTEMPT_PREFIX):
                continue
            value = self.journal.records[key]
            if isinstance(value, dict) and value.get("status") == "pending":
                return key, value
            return None
        return None

    def record_stop_unknown(self) -> None:
        """Record that an abandoned attempt never confirmed its stop.

        `cancel()` / `close()` stop waiting once their bound expires, so the
        model call that ignored cancellation must not stay `pending` forever:
        the input keeps its saved decision (or recoverable checkpoint), and
        only the attempt's outcome is recorded as unknown.
        """
        pending = self._pending_attempt()
        if pending is None:
            return
        key, attempt = pending
        self.journal.append([{"id": key, "value": stopped_unknown_attempt(attempt)}])

    def _publish(self, submission, changed) -> None:
        """Commit one input record unless a terminal already won.

        A saved stop decision addresses its own input, so an input left
        unfinished after a stop (for example a crash before the terminal
        write) still finishes as cancelled instead of being dropped. A loop
        round carries its schedule revision in the same batch.
        """
        current = self._inputs.get(changed["requestId"])
        if current is not None and current["status"] in SETTLED:
            return
        changed = self.stopped_terminal(changed) or changed
        batch = [{"id": "input:" + changed["requestId"], "value": changed}]
        batch.extend(self.loop_terminal(changed))
        self.journal.append(batch)
        self.apply_batch(batch)
        submission.finish(submission_view(changed))

    def _cancel_target(self) -> dict | None:
        """The input a session-wide cancel addresses.

        A loop session addresses the round that still holds its schedule (none
        when it is merely waiting); the others take the active input, the
        restored input whose turn is still open, else the latest input.
        """
        if self.kind == "loop":
            return loop_session.unfinished(self)
        if self._active is not None:
            return self._inputs[self._active]
        if self.interactive:
            for record in self._inputs.values():
                turn = self._turns.get(record.get("turnId"))
                if turn is not None and turn["status"] in OPEN_TURNS:
                    return record
            for record in reversed(list(self._inputs.values())):
                if record.get("turnId") is not None:
                    return record
        return self.input_record

    def _stop_idle_loop(self, scope) -> dict:
        """Stop a waiting loop, or refuse when only future triggers remain.

        A waiting loop has no round to finish, only future triggers, so
        `scope=session` saves the schedule stop and reports the latest round;
        `scope=current-turn` has nothing it may stop and refuses with the same
        code an interactive session uses when no turn is open.
        """
        record = self.input_record
        if record is None:
            raise ServiceError("nothing-to-cancel")
        if scope != "session":
            raise ServiceError("nothing-to-cancel")
        batch = self.loop_stop()
        if batch:
            self.journal.append(batch)
            self.apply_batch(batch)
        return submission_view(record)

    def _turn_target(self, turn_id) -> dict:
        """The input one explicitly named main-conversation turn is included in.

        Main-conversation membership is the criterion the read projections
        already use: the turn is the one a record in `_inputs` is bound to. A
        child or investigation turn lives in `_turns` too and carries its
        parent's requestId, so resolving a turn id through `_turns` alone would
        stop the parent instead — an unknown id, a non-main turn and a
        non-interactive session all find no bound input and are the same
        `nothing-to-cancel`. A bound turn that already closed is left to
        `_settled_cancel`, which reports its original outcome instead.
        """
        for record in self._inputs.values():
            if record.get("turnId") == turn_id:
                return record
        raise ServiceError("nothing-to-cancel")

    def _settled_cancel(self, record) -> dict | None:
        """The view of a cancel target that already reached a terminal state.

        An interactive input is never its own terminal: an input whose turn
        already closed reports that turn's outcome instead of being cancelled
        again, and a queued delivery with no turn has nothing to stop.
        """
        if self.interactive:
            turn = self._turns.get(record.get("turnId"))
            if turn is None:
                raise ServiceError("nothing-to-cancel")
            if turn["status"] not in OPEN_TURNS:
                return submission_view(turn)
            return None
        if record["status"] in TERMINAL:
            return submission_view(record)
        return None

    async def cancel(self, turn_id=None, *, scope=None, queue=None) -> dict:
        """Save the stop decision, end the target input, and return its view.

        The stop decision, the cancelled terminal, and — for interactive — the
        disposal of the queued inputs commit in one batch, so a late model
        result can only run its bounded finalize and cannot overwrite them. A
        waiting loop has no round to finish and only saves its stop; a target
        that already reached a terminal state returns unchanged. The driving
        task is then awaited within a bound; a provider that ignores
        cancellation leaves its attempt recorded as stop-unknown instead of
        blocking the caller forever.

        `turn_id` only changes target resolution: the named main turn's input
        replaces the session-wide target, and the stop batch behind it is the
        same one. An unknown or non-main turn id is `nothing-to-cancel`, and a
        named turn that already closed reports its original outcome, so a lost
        cancel reply can be retried without touching a later turn.

        `scope` and `queue` are the two orthogonal parameters of the stop
        decision (`cancel_choices` resolves them against their per-kind
        defaults). They parameterize this one batch rather than opening a
        second stop path: the decision keeps naming the input it stopped, and
        the queue choice is written into it so recovery reads the same intent.
        """
        self.check("cancel")
        scope, queue = cancel_choices(self.kind, scope, queue)
        if turn_id is None:
            record = self._cancel_target()
        else:
            record = self._turn_target(turn_id)
        if self.kind == "loop" and record is None:
            return self._stop_idle_loop(scope)
        if record is None:
            raise ServiceError("nothing-to-cancel")
        settled = self._settled_cancel(record)
        if settled is not None:
            return settled
        stopped = self._commit_stop(record, scope, queue)
        await self._settle_stop(record, stopped)
        return self.result_view(stopped)

    async def interrupt_and_send(self, *, request_id, content, turn_id=None,
                                 scope=None, queue=None) -> Submission:
        """Admit one input and save the stop decision in a single commit.

        The new input's admission and the decision to stop the turn it takes
        over are one `journal.append`, not two. A batch is one JSONL line, so
        "the turn was stopped but the instruction never entered" is a state the
        log cannot hold — the failure atomicity is the commit's, which is why
        nothing here needs to roll back. A caller that only had two commits
        would have to undo the first on failure.

        `request_id` is the idempotency key, exactly as in `submit`: a replay
        returns the original handle and stops nothing else. The first call
        already saved its decision, and a second stop would address whichever
        turn happens to be open now.

        An idle conversation has no open turn to interrupt, so the call
        degrades to a plain admission — the same code path as `submit`. It
        writes no stop record: a decision with nothing to stop would claim a
        stop that never happened and make the late-result guards reject the new
        input's own result.

        `turn_id`, `scope` and `queue` mean what `cancel` gives them, resolved
        through the same `_turn_target`/`_cancel_target`/`cancel_choices` and
        staged by the same `stage_cancel`. The new input is registered for the
        next turn and started by the promotion that follows the stop's bounded
        settle, so where it lands is the delivery layer's decision. The entry
        authorizes as a control operation before the replay short-circuit: a
        denied stop is never silently downgraded into an admission.
        """
        self.check("cancel")
        existing = self._submissions.get(request_id)
        if existing is not None:
            return existing
        _validate(request_id, content)
        scope, queue = cancel_choices(self.kind, scope, queue)
        record = (self._cancel_target() if turn_id is None
                  else self._turn_target(turn_id))
        if not self._has_open_turn(record):
            # 无开放 turn 可打断:退化为纯接纳,走 submit 的现成路径。单输入
            # kind 永远走到这里(它们没有 turn),忙碌时由 submit 自己以
            # input-limit 拒绝,且此前什么都没提交。
            return await self.submit(request_id=request_id, content=content)
        if queue == "preserve":
            # 容量按本批留下的队列判:discard 时整队同批丢弃,新输入就是唯一
            # 占位者,拿旧队列去拒会在"队列已满但正是要清空"时误报。
            interactive.require_queue_capacity(self)
        admission, admitted = interactive.stage_admission(self, request_id,
                                                         content, False)
        stop_batch, stopped, staged = self._stage_stop(record, scope, queue,
                                                       (request_id,), (admitted,))
        # 一次 append,不是两次:Journal 每批整行落盘或整行失败,所以"已停但新
        # 指令未进入"在日志里不可表达,不需要回滚逻辑。`admitted` 让丢弃级联
        # 看到本批新接纳的输入(它此时还不在投影里),`keep` 再把该 id 排除,
        # 于是级联覆盖的只是决定之前排队的输入。
        batch = admission + stop_batch
        self.journal.append(batch)
        # 句柄登记必须夹在"落盘"与"镜像"之间:晚于 append 才保住 `submit` 的
        # "被拒写的批次不登记死句柄",早于 `_mirror_stop` 才让"批已落盘、镜像
        # 未完成"这个窗口里的同键重试命中幂等短路。Python 没有 Rust 那种"锁内
        # 无可失败调用"的结构性保证——`apply_batch` 是普通方法,可能抛——所以
        # 幂等键的可见点只能取在事实已成、镜像未成的那一刻:否则调用方看到失败
        # 后重试,会重新组装并再落一份停止批,而此刻恰好开放的可能是别的 turn。
        submission = Submission(request_id)
        self._submissions[request_id] = submission
        self._mirror_stop(batch, staged)
        await self._settle_stop(record, stopped)
        return submission

    def _has_open_turn(self, record) -> bool:
        """Whether one candidate input still holds a turn this entry may stop.

        This is the degrade gate: no target, a target with no turn, and a
        target whose turn already closed all mean the conversation is idle, so
        the entry falls back to a plain admission instead of writing a stop
        decision that names nothing. It reads the turn's own committed status —
        the same `OPEN_TURNS` vocabulary the stop path guards on — rather than
        keeping a second notion of "open".
        """
        turn = self._turns.get(record.get("turnId")) if record is not None else None
        return turn is not None and turn["status"] in OPEN_TURNS

    def _stage_stop(self, record, scope, queue, keep=(),
                    pending=()) -> tuple[list, dict, list]:
        """Assemble one decision's stop batch without committing it.

        Assembling and committing are separate so a caller that must put other
        facts in the same commit (`interrupt_and_send` merges an admission
        batch) can append once instead of twice. `keep` and `pending` describe
        the queue that commit leaves behind — the ids it must not drop, and the
        same-commit admissions not yet in the projections. The workflow and
        loop kinds have no queued inputs, so neither applies there.
        """
        if self.kind in ("workflow", "loop"):
            batch, stopped = workflow.stage_cancel(self, record, scope)
            return batch, stopped, []
        return interactive.stage_cancel(self, record, queue, keep, pending)

    def _commit_stop(self, record, scope, queue) -> dict:
        """Commit the one stop batch for this decision and return its terminal.

        Committing is a plain block with no `await`, so the decision and
        everything it disposes of land as one commit: nothing can be admitted
        or settle between the decision and its consequences.
        """
        batch, stopped, staged = self._stage_stop(record, scope, queue)
        self._apply_stop(batch, staged)
        return stopped

    def _apply_stop(self, batch, staged) -> None:
        """Commit one assembled stop batch and mirror its consequences.

        The batch is the only durable half: everything below it — cancelling
        the abandoned child tasks, adopting the decision for the late-result
        guards, publishing the discarded queue entries, releasing the open turn
        slot — is a mirror of facts that are already on disk, so a failure in
        any of them cannot leave the log disagreeing with itself.
        """
        self.journal.append(batch)
        self._mirror_stop(batch, staged)

    def _mirror_stop(self, batch, staged) -> None:
        """Mirror one already committed stop batch's consequences.

        Split out of `_apply_stop` for `interrupt_and_send` alone: it appends
        the merged batch itself and must register the new input's handle before
        the mirror runs, because Python cannot promise the mirror never raises
        the way Rust's in-lock block can. Registering between the two halves is
        what lets a same-key retry after a mid-commit failure find the original
        handle instead of committing a second decision (see its caller).
        """
        self.apply_batch(batch)
        delegation_child.cancel_tasks(self)
        self._stop = next(change["value"] for change in batch if change["id"] == "stop")
        for item in staged:
            self._submissions[item["requestId"]].finish(self.result_view(item["record"]))
        if self.interactive or self.kind in ("workflow", "loop"):
            self._active = None

    async def _settle_stop(self, record, stopped) -> None:
        """Wait for the abandoned driving task, then promote the preserved head.

        The wait is bounded, so a provider that ignores cancellation cannot
        block the caller: its attempt is recorded as stop-unknown instead.
        Promotion comes last and unguarded — with `queue=discard` the queue is
        already empty, so it is a no-op. Its order is load-bearing: the
        stop-unknown decision looks at the single latest attempt key, so a
        promoted head that registered its own attempt first would make that
        scan answer "nothing abandoned" and leave the stopped attempt pending
        forever.
        """
        submission = self._submissions[record["requestId"]]
        submission.finish(self.result_view(stopped))
        submission.cancel()
        if not await submission.join(stop_wait(record)):
            self.record_stop_unknown()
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
                self.record_stop_unknown()
                submission.finish({"status": "failed", "code": "stop-unknown"})
        finally:
            # 收尾期间结算的轮次可能又装上新定时器:关日志前再撤一次。
            loop_session.cancel_timer(self)
            self.journal.close()

    def messages(self, *, cursor=0, limit=50) -> dict:
        """Read one page of public main-conversation messages by physical index."""
        if not self.interactive:
            raise ServiceError("unsupported-capability")
        self.check("read")
        return message_page(self._messages, cursor, limit)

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
        """Return the minimal read-only session summary.

        The status is the committed projection of this session's work: for an
        interactive conversation the open turn, then a pending queue, then the
        latest turn terminal; other kinds report their input's state. A loop
        session also projects its schedule: the running/settled round count,
        the next fixed point, and whether the schedule is stopped or blocked.
        The projection never carries round content.
        """
        self.check("read")
        section = loop_session.view(self) if self.kind == "loop" else None
        return session_view(self.session_id, self.channel.name, self.channel.kind,
                            self._status(), self.created_at, section)

    def _status(self) -> str:
        """The status a view projects: the open turn, queue, or latest terminal.

        Only turns an input is bound to belong to the main conversation; a
        child or investigation turn is not the session's own state.
        """
        if not self.interactive:
            record = self._view_record()
            return record["status"] if record is not None else "open"
        latest = None
        for record in self._inputs.values():
            turn = self._turns.get(record.get("turnId"))
            if turn is None:
                continue
            if turn["status"] in OPEN_TURNS:
                return turn["status"]
            latest = turn
        if any(record["status"] == "queued" for record in self._inputs.values()):
            return "queued"
        return latest["status"] if latest is not None else "open"

    def _view_record(self) -> dict | None:
        """Pick the input describing activity: the unfinished head, else the
        latest non-discarded record (discarded queue entries are cascades)."""
        records = list(self._inputs.values())
        for record in records:
            if record["status"] not in FINISHED:
                return record
        for record in reversed(records):
            if record["status"] != "discarded":
                return record
        return records[-1] if records else None
