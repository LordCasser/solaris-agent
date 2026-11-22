"""Session: persistent admission, the followUp queue, and stop decisions."""

import asyncio
import copy
import json
from contextlib import contextmanager

from ..core.conversation import RECORD_KEY, read_messages
from ..core.conversation.delegation import child as delegation_child
from ..core.conversation.delegation import state as delegation_state
from ..core.execution import compaction
from ..core.execution import run_generation, run_loop, run_turn, run_workflow
from ..core.execution.generation import frozen_answer_ref, judged_failure
from ..core.execution.qualification import consume_task
from ..core.model import AttemptObservation, public_diagnostics, stopped_unknown_attempt
from ..core.model.selection import skill_sources
from ..core.surface import session_view, snapshot, submission_view
from ..core.tool import model_projection
from ..core.tool import receipt as tool_receipt
from ..core.tool.discovery import parse_discovery
from ..definitions.configuration import (EXPLICIT_KEY, accept_explicit,
                                         branch_explicit_id, project_values)
from ..errors import ServiceError
from ..storage import response as response_body
from ..storage.journal import MAX_RECORD_BYTES
from ..records import binding as binding_records
from ..records import checkpoint
from ..records import loop as loop_records
from ..records import timeline
from ..util.json_copy import clone
from ..util.time import expired, now, seconds_until
from . import (activity, admission, branch_view, branches, context, continuation, facts,
               history, idle, input_list, inputs, interactive, interrupt,
               loop as loop_session, progress, response, steer, stop, tool_value, usage,
               workflow, watch)
from .commit import decorate_timeline
from ..core.model.skill_text import authorize_skill_read, source_decision
from ..core.tool.skill_tools import parse_skill_hits
from .skills import load_snapshot
from .status import FINISHED, SETTLED
from .submission import Submission

ATTEMPT_PREFIX = "attempt:"
_CONFIGURATION_ARGUMENT = object()
_INPUT_STATUSES = ("accepted", "queued", "pending", "blocked", "completed", "failed",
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
    operation = record.get("operationId")
    if target is not None and not isinstance(target, str):
        raise ServiceError("corrupt-session")
    if operation is not None and not isinstance(operation, str):
        raise ServiceError("corrupt-session")
    return record


def _recovery_code(error) -> tuple[str, bool]:
    """Map one recovery failure to its terminal cause and block shape.

    A refused resume is `forbidden`, an unavailable decision is a blocked
    checkpoint (not a lost result), an expired deadline keeps `deadline`, a
    storage failure keeps its own cause, and anything unexpected settles as
    `internal-error` so a waiter never hangs on a driver that is gone.
    """
    if isinstance(error, TimeoutError):
        return "deadline", False
    if isinstance(error, ServiceError):
        code = error.code
        if code == "authorization-unavailable":
            return code, True
        if code in ("deadline", "forbidden", "context-budget", "model-limit"):
            return code, False
        if code.startswith("storage-"):
            return code, False
    return "internal-error", False


def attempt_key(reference, attempt) -> str:
    """The journal id of one attempt: `attempt:<requestRef>:<number>`.

    The number belongs to the record, so a retry's second attempt lands under
    its own id instead of overwriting the first one; a pending attempt and its
    terminal share it because both are built from the same registered record.
    """
    return ATTEMPT_PREFIX + reference + ":" + str(attempt["number"])


def require_authority(authorize, action, *, channel, session_id, principal,
                      submitter=None, model=None) -> None:
    """Pass one action decision (create/submit/read/execute/cancel/rewind/
    delete) to the host callback.

    `True` allows the action, `False` denies it (forbidden), and any other
    value means the current decision is unavailable: the caller blocks instead
    of failing. A new submit that carries a trusted submitter attaches an
    independent copy of that identity; `principal` stays the session owner.
    Callers that omit it keep the original access shape.
    """
    access = {"action": action, "channel": channel,
              "sessionId": session_id, "principal": principal}
    if submitter is not None:
        access["submitter"] = {"namespace": submitter["namespace"],
                               "id": submitter["id"]}
    if isinstance(model, str) and model:
        access["model"] = model
    allowed = authorize(access)
    if allowed is True:
        return
    if allowed is False:
        raise ServiceError("forbidden")
    raise ServiceError("authorization-unavailable")


class Session:
    """Write coordination for one session's inputs, conversation, and stops.

    A generation session keeps its single input; an interactive session owns
    the main conversation and runs its inputs as turns, queueing followUps
    FIFO while a turn is active.
    """

    def __init__(self, *, session_id, channel, provider, model_entry, journal, protocol,
                 authorize, resolve_credential, principal, created_at, tools=(),
                 configurations=(), delegation=None, channel_limits=None,
                 available_hash=None):
        self.session_id = session_id
        self.channel = copy.copy(channel)
        self.channel.limits = dict(channel.limits if channel_limits is None
                                   else channel_limits)
        channel = self.channel
        self.provider = provider
        self.model_entry = model_entry
        self._journal = journal
        loaded = load_snapshot(journal.path)
        self.skill_snapshot = loaded["bodies"]
        # The frozen catalog beside the snapshot: entries plus the catalog
        # budget the host declared. Empty entries mean discovery stays off.
        self.skill_catalog = {"entries": loaded["entries"],
                              "catalogBudgetTokens":
                                  loaded["catalogBudgetTokens"]}
        self.protocol = protocol
        self.principal = principal
        self.authorize = authorize
        self.resolve_credential = resolve_credential
        self.created_at = created_at
        # The deployed implementation identity this server's channel presents.
        # A fresh session is born bound to it (the init batch persists the
        # first binding snapshot); restore replaces this with the persisted
        # record's bound hash — or none for journals written before bindings.
        self.available_hash = available_hash
        self.bound_hash = available_hash
        self.kind = channel.kind
        self.interactive = channel.kind == "interactive"
        self.tools = list(tools)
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
        # Live sessions adopt children as they are created. Restore clears
        # this for loop/generation so a cold open does not build the index.
        self._children_ready = True
        self._inbox = {}
        self._waiters = []
        self._loop = None
        self._loop_timer = None
        self._closing = False
        self._attempt_observations = {}
        self._active_tool_calls = set()
        self._watchers = set()
        self._manual_driver = None
        if self.interactive:
            self._adopt_conversation()

    @classmethod
    def restore(cls, *, session_id, channel, provider, model_entry, journal, protocol,
                authorize, resolve_credential, principal, tools=(), configurations=(),
                delegation=None, available_hash=None):
        """Reopen one session from its replayed journal records."""
        created = journal.records.get("session")
        if not isinstance(created, dict) or not isinstance(created.get("createdAt"), str):
            raise ServiceError("corrupt-session")
        session = cls(session_id=session_id, channel=channel, provider=provider,
                      model_entry=model_entry, journal=journal, protocol=protocol,
                      authorize=authorize, resolve_credential=resolve_credential,
                      principal=principal, created_at=created["createdAt"], tools=tools,
                      configurations=configurations, delegation=delegation,
                      channel_limits=_session_channel_limits(channel, created),
                      available_hash=available_hash)
        binding = journal.records.get(binding_records.BINDING_KEY)
        # A journal written before bindings existed carries none: it keeps its
        # original reopen behaviour instead of inventing a bound identity.
        session.bound_hash = (None if binding is None
                              else binding_records.checked_binding(binding)["boundHash"])
        session._stop = _adopted_stop(journal.records.get("stop"))
        # Turns first, then inputs. An interrupted input is recoverable only
        # once its turn is already adopted. Both walks happen inside the
        # hydrate restore window, so they see digest-checked physical values
        # and do not decode closed bodies.
        restored = list(journal.records.items())
        for key, record in restored:
            if key.startswith("turn:"):
                session._adopt_turn(key, record)
        for key, record in restored:
            if key.startswith("input:"):
                session._adopt_input(key[len("input:"):], record)
            elif key.startswith("call:"):
                session._adopt_call(key[len("call:"):], record)
            elif key.startswith("inbox:"):
                session._inbox[key[len("inbox:"):]] = record
        if session.interactive:
            interrupt.validate(session)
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
        # Building the child index snapshots the journal and decodes closed
        # bodies. Interactive and workflow stay dense and adopt now. Loop and
        # generation do not: a cold open must not read those bodies, and a
        # loop rebuilds carriers the first time recover or cancel needs them.
        # Generation never claims children.
        if session.kind in ("generation", "loop"):
            session._children_ready = False
        elif any(key.startswith(delegation_state.CHILD_PREFIX) for key in journal.records):
            delegation_child.adopt_children(session)
        return session

    def _ensure_child_carriers(self) -> None:
        """Adopt replayed loop children once, off the cold-open path.

        Generation has nothing to adopt. Loop waits until recover or cancel
        actually disposes of a child, so opening does not snapshot closed
        bodies just to index conversations this open does not read.
        """
        if self._children_ready:
            return
        if self.kind == "generation":
            self._children_ready = True
            return
        if any(key.startswith(delegation_state.CHILD_PREFIX) for key in self._journal.records):
            delegation_child.adopt_children(self)
        self._children_ready = True

    def _adopt_conversation(self) -> None:
        """Load the replayed main conversation and its physical history."""
        conversation = self._journal.records.get(RECORD_KEY)
        if not isinstance(conversation, dict):
            raise ServiceError("corrupt-session")
        self.conversation = conversation
        self._messages = read_messages(self._journal.records, conversation)

    def _adopt_input(self, request_id, record) -> None:
        """Adopt one replayed input: settled work publishes, interrupted work
        awaits recover, and a queued delivery simply waits for its turn."""
        if not _valid_input(record, request_id):
            raise ServiceError("corrupt-session")
        self._inputs[request_id] = record
        submission = Submission(request_id)
        settled = self._settled_view(record)
        if settled is not None:
            submission._finish(settled)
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
        # A record older than either field keeps its original meaning. A
        # present producer link, and a present page-producer locator, must
        # each be the exact persisted shape.
        continuation = record.get("continuation")
        if continuation is not None:
            model_projection.parse_continuation(continuation)
        if "producerCallRef" in record:
            model_projection.parse_producer_call_ref(
                record.get("producerCallRef"), ref, record.get("name"),
                record.get("status"))
        # A record older than directory replacement keeps its original
        # meaning. A present field must be the exact persisted shape.
        if "discovery" in record:
            parse_discovery(record.get("discovery"), record.get("name"),
                            record.get("status"))
        # A record older than skill discovery keeps its original meaning. A
        # present hit list belongs only to a succeeded system search.
        if "skillHits" in record:
            parse_skill_hits(record.get("skillHits"), record.get("name"),
                             record.get("status"))
        self._calls[ref] = record

    def _append(self, changes, *, point_kind=None) -> int:
        """Append one decorated business batch; callers mirror after success.

        Keeping the existing mirror and publication steps at their callsites
        preserves handle registration and the stop/terminal batch boundaries.
        The journal alone owns the committed head, including on write failure.
        The preview registry settles before the notifications this batch
        publishes, so its events already see the committed draft state.
        """
        changes = self._carry_explicit_layer(changes)
        batch = decorate_timeline(self.kind, self._journal.records,
                                  self._journal.seq + 1, changes, point_kind)
        seq = self._journal.append(batch)
        self._settle_previews(batch)
        self._notify_watchers(seq, batch)
        return seq

    def _append_manual(self, changes) -> int:
        """Append one manual-compaction batch without a timeline node.

        Adoption must not move ``branch.head`` or invent a safe point. The
        batch still publishes, so a watch sees the committed revision.
        """
        seq = self._journal.append(changes)
        self._settle_previews(changes)
        self._notify_watchers(seq, changes)
        return seq

    def _followup_exceeds(self, predecessor, followups, *,
                          point_kind=None) -> bool:
        """Whether a later batch would exceed one journal line after `predecessor`.

        Neither batch is written. The predecessor is projected first — the
        explicit layer, the timeline node, and the same JSONL line
        `Journal.append` builds — and each followup is measured against that
        projected head. `point_kind` applies only to followups, matching a
        close that asks for a point. A batch that cannot be encoded is
        already too large to commit.
        """
        records = self._journal.records
        seq = self._journal.seq + 1
        _size, records, absorbed = self._projected_line(
            predecessor, records, seq, carry=True)
        carry = not absorbed
        for changes in followups:
            seq += 1
            size, records, absorbed = self._projected_line(
                changes, records, seq, carry=carry, point_kind=point_kind)
            if size > MAX_RECORD_BYTES:
                return True
            if absorbed:
                carry = False
        return False

    def _projected_line(self, changes, records, seq, *, carry,
                        point_kind=None):
        """Return size, projected records, and whether the layer was absorbed."""
        staged = self._carry_explicit_layer(changes) if carry else changes
        batch = decorate_timeline(
            self.kind, records, seq, staged, point_kind)
        try:
            isolated = json.loads(json.dumps(
                batch, ensure_ascii=False, allow_nan=False,
                separators=(",", ":")))
            physical = response_body.encode(
                isolated, records, self._journal.path,
                snapshot=self._journal.snapshot)
            text = json.dumps(
                {"version": 1, "seq": seq, "changes": physical},
                ensure_ascii=False, allow_nan=False,
                separators=(",", ":")) + "\n"
            size = len(text.encode("utf-8"))
        except (TypeError, ValueError, UnicodeError):
            return MAX_RECORD_BYTES + 1, records, False
        projected = dict(records)
        for change in batch:
            projected[change["id"]] = change["value"]
        absorbed = any(change["id"] == EXPLICIT_KEY for change in batch)
        return size, projected, absorbed

    def _settle_previews(self, batch) -> None:
        """Resolve the preview drafts this committed batch decides about.

        A terminal attempt record freezes its candidate: a conversation
        answer keeps its draft until its assistant message commits, while
        every other path (direct, generation, summary, ask) and every failed
        terminal drops the draft here. A committed assistant message clears
        the draft of its responseRef, and a failed or cancelled turn
        discards the drafts its answer candidates held. No host callback
        runs and nothing reaches the notifications this batch queues.
        """
        for change in batch:
            key, value = change["id"], change["value"]
            if key.startswith(ATTEMPT_PREFIX):
                if not isinstance(value, dict):
                    continue
                ref, number = snapshot.parse_attempt_key(key)
                observed = self._attempt_observations.get((ref, number))
                if observed is None or observed.retained or observed.discarded:
                    continue
                if value.get("status") == "succeeded":
                    request = self._journal.records.get("request:" + ref)
                    owner = (request.get("owner")
                             if isinstance(request, dict) else None)
                    if (isinstance(owner, dict)
                            and request.get("purpose") == "answer"
                            and isinstance(owner.get("conversationKey"), str)):
                        # 保留资格:conversation answer 留到同 ref 消息提交。
                        observed.retained = True
                        continue
                observed.discard()
            elif (key.startswith("message:") and isinstance(value, dict)
                    and isinstance(value.get("responseRef"), str)
                    and value["responseRef"]):
                self._drop_previews(reference=value["responseRef"])
            elif (key.startswith("input:") and isinstance(value, dict)
                    and value.get("delivery") == "claimed"):
                # 有效 steer 接纳使原 plain/end 完成候选失效:同批丢弃其草稿。
                self._drop_previews(turn_id=value.get("turnId"))
            elif (key.startswith("turn:") and isinstance(value, dict)
                    and value.get("status") in ("failed", "cancelled")):
                self._drop_previews(turn_id=value.get("turnId"))

    def _drop_previews(self, *, reference=None, turn_id=None) -> None:
        """Discard retained drafts whose candidate this commit invalidated."""
        for key, observed in list(self._attempt_observations.items()):
            if not observed.retained:
                continue
            if reference is not None and key[0] != reference:
                continue
            if turn_id is not None:
                request = self._journal.records.get("request:" + key[0])
                owner = (request.get("owner")
                         if isinstance(request, dict) else None)
                if (not isinstance(owner, dict)
                        or owner.get("turnId") != turn_id):
                    continue
            observed.discard()
            del self._attempt_observations[key]

    def _notify_watchers(self, seq, batch) -> None:
        """Queue committed activity; caller still owns apply and publication."""
        watch.notify(self, seq, batch)

    def _apply_batch(self, batch, *, rearm_loop=True) -> None:
        """Mirror one committed batch into the in-memory projections.

        `rearm_loop=False` mirrors a settle-time schedule revision without
        re-deriving the timer (B3): the committed next point stays the fact,
        while the recover gate owns re-arming through the resume half.
        """
        interactive.apply_changes(self, batch)
        for change in batch:
            if change["id"] == loop_records.LOOP_KEY:
                loop_session.apply(self, change["value"],
                                   rearm_timer=rearm_loop)

    def _loop_terminal(self, terminal) -> list:
        """The loop schedule revision that belongs in one round's terminal batch."""
        return loop_session.terminal_changes(self, terminal)

    def _loop_stop(self) -> list:
        """The loop schedule revision that ends future triggers."""
        return loop_session.stop_changes(self)

    def _commit_workflow(self, revise, *, qualify) -> None:
        """Save a prospective checkpoint and its optional business projection.

        With no callback, derive from the latest checkpoint after qualifying.
        A declared callback requires qualification again after evaluation and
        must not publish a projection based on a replaced checkpoint mirror.
        """
        qualify()
        basis = self._workflow
        changed = revise(basis)
        if self.channel.progress is not None:
            changed["progress"] = progress.evaluate(self.channel, changed)
            qualify()
            # Committed checkpoint revisions replace this plain JSON mirror;
            # unrelated request/attempt batches leave its identity intact.
            if self._workflow is not basis:
                raise ServiceError("invalid-workflow-call")
        batch = [{"id": checkpoint.WORKFLOW_KEY, "value": changed}]
        self._append(batch, point_kind="workflow-checkpoint")
        self._apply_batch(batch)

    def _commit_sample(self, request_id, reference, attempt, workflow) -> None:
        """Commit a direct response, original attempt and cache in one batch.

        The stable-key cache and the attempt that produced it are one fact: a
        crash between them would let the next phase re-sample a request the
        journal already shows as answered, so both land together.
        """
        if self._closing or self._input_settled(request_id):
            return
        current = self._attempt_record(reference, attempt["number"])
        if current is not None and current.get("status") != "pending":
            return
        attempt = self._freeze_attempt(reference, attempt)
        batch = self._commit_response(
            request_id, reference, attempt,
            extra=[{"id": checkpoint.WORKFLOW_KEY, "value": workflow}])
        self._apply_batch(batch)

    def configuration(self, name=_CONFIGURATION_ARGUMENT):
        """Resolve one workflow binding, or project the public configuration.

        `configuration(name)` returns that binding's frozen configuration,
        model entry, provider, and tool list. An unknown name is
        `invalid-workflow-call`, including a name that is not a string.

        `configuration()` with no argument is the read-only GET view
        (`{sessionId, commitSeq, branchId?, options, values}`). `options`
        come from the snapshot frozen into the session record at creation.
        `values` fill that snapshot's host defaults over the explicit layer
        at the current head. A journal written without the snapshot, and a
        channel that declared nothing, both return empty options and values.
        The read checks session metadata `read` and does not append,
        dispatch, or recover.
        """
        if name is not _CONFIGURATION_ARGUMENT:
            binding = (self.configurations.get(name)
                       if isinstance(name, str) else None)
            if binding is None:
                raise ServiceError("invalid-workflow-call")
            return binding
        self._check("read")
        return self._filter_discoverable(self._configuration_view())

    def configure(self, values, branch_id=None) -> dict:
        """Replace the sparse explicit layer and return the public view.

        The order is fixed: shape (unknown fields, null, duplicate items,
        types, ranges, undeclared selectors, model/output fit), then the
        `configure` decision, then the branch, then the current read of each
        explicitly listed discoverable id, then the current permission of
        each selected model and skill, then a head recheck in the same
        synchronous segment as the append. `values` of `{}` clears the
        layer back to the creation snapshot's host defaults. An identical
        layer does not append. The session may be busy: this path does not
        touch inputs, the queue, execution, or the binding record.
        """
        options, defaults = self._configuration_surface()
        explicit = accept_explicit(
            options, defaults, values, models=self._configuration_models(),
            hosts={}, output_caps={})
        self._check("configure")
        captured = self._configuration_branch(branch_id)
        self._authorize_discoverable_choice(explicit, options)
        self._authorize_explicit(explicit)
        self._recheck_configuration_head(captured)
        if explicit == self._explicit_layer():
            return self._filter_discoverable(self._configuration_view())
        # The receipt is filtered by the same reads. An unconfirmable
        # disclosure fails before the append, so a view that cannot be
        # returned is not stored.
        self._filter_discoverable(self._configuration_view())
        changes = [{"id": EXPLICIT_KEY, "value": explicit}]
        if captured is not None:
            changes.append({"id": branch_explicit_id(captured[0]),
                            "value": explicit})
        self._append(changes)
        return self._filter_discoverable(self._configuration_view())

    def _authorize_discoverable_choice(self, explicit, options) -> None:
        """Read each explicit discoverable id before saying whether it is
        selectable.

        A denial and an unknown decision look the same for a hidden id and
        for an id that was never declared, because membership is reported
        only after the read is allowed.
        """
        listed = explicit.get("discoverableSkills")
        if listed is None:
            return
        for item in listed:
            decision = source_decision(self, ["skill:" + item])
            if decision is not True:
                if decision is False:
                    raise ServiceError("forbidden", 403)
                raise ServiceError("authorization-unavailable", 503)
        allowed = set(options.get("discoverableSkills") or [])
        if any(item not in allowed for item in listed):
            raise ServiceError("invalid-configuration")

    def _filter_discoverable(self, view) -> dict:
        """Drop discoverable ids the caller cannot read. An unknown read
        returns no partial view."""
        option_ids = view["options"].get("discoverableSkills")
        value_ids = view["values"].get("discoverableSkills")
        if option_ids is None and value_ids is None:
            return view
        seen = []
        for identifier in [*(option_ids or []), *(value_ids or [])]:
            if identifier not in seen:
                seen.append(identifier)
        readable = set()
        for identifier in seen:
            decision = source_decision(self, ["skill:" + identifier])
            if decision is None:
                raise ServiceError("authorization-unavailable", 503)
            if decision is True:
                readable.add(identifier)
        options = dict(view["options"])
        values = dict(view["values"])
        if option_ids is not None:
            options["discoverableSkills"] = [
                item for item in option_ids if item in readable]
        if value_ids is not None:
            values["discoverableSkills"] = [
                item for item in value_ids if item in readable]
        return {**view, "options": options, "values": values}

    def _configuration_surface(self) -> tuple:
        """The creation snapshot, or two empty objects when none was stored."""
        record = self._journal.records.get("session")
        stored = record.get("configuration") if isinstance(record, dict) else None
        if stored is None:
            return {}, {}
        if (not isinstance(stored, dict)
                or not isinstance(stored.get("options"), dict)
                or not isinstance(stored.get("values"), dict)):
            raise ServiceError("corrupt-session")
        return stored["options"], stored["values"]

    def _configuration_view(self) -> dict:
        """Project options from the snapshot and values from the explicit layer."""
        options, defaults = self._configuration_surface()
        view = {"sessionId": self.session_id, "commitSeq": self._journal.seq}
        current = self._journal.records.get("current")
        if isinstance(current, dict) and isinstance(current.get("branchId"), str):
            view["branchId"] = current["branchId"]
        view["options"] = clone(options)
        view["values"] = project_values(defaults, self._explicit_layer())
        return view

    def _bound_routes(self) -> dict:
        """``provider/model`` to the one ``(provider, entry)`` pair in range.

        The positions are the session provider, each configuration binding
        and each delegation target. A repeated key keeps the later binding,
        which is the same collision rule the configuration fit check uses.
        """
        routes = {}

        def absorb(provider) -> None:
            if not isinstance(provider, dict):
                return
            provider_id = provider.get("id")
            entries = provider.get("models")
            if not isinstance(provider_id, str) or not isinstance(entries, list):
                return
            for entry in entries:
                if isinstance(entry, dict) and isinstance(entry.get("id"), str):
                    routes[provider_id + "/" + entry["id"]] = (provider, entry)

        absorb(self.provider)
        for binding in self.configurations.values():
            if isinstance(binding, tuple) and len(binding) >= 3:
                absorb(binding[2])
        if isinstance(self.delegation, dict):
            for binding in self.delegation.get("targets", {}).values():
                if isinstance(binding, tuple) and len(binding) >= 3:
                    absorb(binding[2])
        return routes

    def _configuration_models(self) -> dict:
        """Catalog entries keyed by `provider/model` for the bound positions."""
        return {key: entry for key, (_provider, entry)
                in self._bound_routes().items()}

    def _configuration_branch(self, branch_id):
        """Require the current branch id when this session has one.

        Generation and loop have no branch: an explicit id is
        `unsupported-capability`, and omission captures nothing. A current
        branch requires a non-empty string equal to that branch.
        """
        if self.kind not in ("interactive", "workflow"):
            if branch_id is not None:
                raise ServiceError("unsupported-capability")
            return None
        if not isinstance(branch_id, str) or not branch_id:
            raise ServiceError("invalid-branch-id")
        current = self._journal.records.get("current")
        if (not isinstance(current, dict)
                or not isinstance(current.get("branchId"), str)
                or not current["branchId"]
                or not isinstance(current.get("head"), str)
                or not current["head"]):
            raise ServiceError("corrupt-session")
        if branch_id != current["branchId"]:
            raise ServiceError("stale-branch")
        return (current["branchId"], current["head"])

    def _recheck_configuration_head(self, captured) -> None:
        """Reject the commit when the head moved during authorization."""
        if captured is None:
            if self._journal.records.get("current") is not None:
                raise ServiceError("stale-branch")
            return
        current = self._journal.records.get("current")
        observed = (current.get("branchId"), current.get("head")) if isinstance(
            current, dict) else None
        if observed != captured:
            raise ServiceError("stale-branch")

    def _authorize_explicit(self, explicit) -> None:
        """Check current permission of the models and skills this layer selects.

        Host defaults the caller did not select are not asked. Previously
        stored selections are not asked either: the replacement is complete.
        """
        seen = []
        conversations = explicit.get("conversations")
        if isinstance(conversations, dict):
            for choice in conversations.values():
                model = choice.get("model") if isinstance(choice, dict) else None
                if isinstance(model, str) and model not in seen:
                    seen.append(model)
                    self._authorize_configure_material(model=model)
        knowledge = explicit.get("knowledge")
        if isinstance(knowledge, list) and knowledge:
            self._authorize_configure_material(
                sources=["skill:" + item for item in knowledge])

    def _authorize_configure_material(self, *, model=None, sources=None) -> None:
        """One `configure` decision for a selected model or skill list."""
        access = {"action": "configure", "channel": self.channel.name,
                  "sessionId": self.session_id, "principal": self.principal}
        if model is not None:
            access["model"] = model
        if sources is not None:
            access["sources"] = list(sources)
        allowed = self.authorize(access)
        if allowed is True:
            return
        if allowed is False:
            raise ServiceError("forbidden")
        raise ServiceError("authorization-unavailable")

    def _explicit_layer(self) -> dict:
        """The sparse layer visible at the current head, or `{}` when absent.

        A branch that has its own record wins: rebind clears that record
        without a timeline node. A new branch has no record yet and inherits
        the latest layer whose commit is a node on the head's chain.
        """
        current = self._journal.records.get("current")
        if isinstance(current, dict) and isinstance(current.get("branchId"), str):
            key = branch_explicit_id(current["branchId"])
            if key in self._journal.records:
                layer = self._journal.records[key]
            else:
                head = current.get("head")
                if not isinstance(head, str) or not head:
                    raise ServiceError("corrupt-session")
                layer = self._chained_explicit(current["branchId"], head)
        else:
            layer = self._journal.records.get(EXPLICIT_KEY, {})
        if not isinstance(layer, dict):
            raise ServiceError("corrupt-session")
        return layer

    def _chained_explicit(self, branch_id, head) -> dict:
        """The explicit layer carried by nodes on one head's ancestor chain."""
        index = timeline.checked_timeline(self._journal.records)
        resolved = timeline.visible(index, branch_id, head)
        if resolved is None:
            raise ServiceError("corrupt-session")
        seqs = [index["nodes"][node_id]["seq"] for node_id in resolved["nodes"]]
        found = self._journal.snapshot(seqs=seqs).get(EXPLICIT_KEY, {})
        if not isinstance(found, dict):
            raise ServiceError("corrupt-session")
        return found

    def _carry_explicit_layer(self, changes) -> list:
        """Copy a sidecar explicit layer into the next timeline batch.

        Configure already commits the layer on its own node. Rebind's clear
        is not a node; the next business batch carries it so a later fork of
        that node inherits the clear. Branchless sessions and batches that
        already write the record are left alone.
        """
        if self.kind not in ("interactive", "workflow"):
            return changes
        if any(change["id"] == EXPLICIT_KEY for change in changes):
            return changes
        current = self._journal.records.get("current")
        if not isinstance(current, dict):
            return changes
        branch_id, head = current.get("branchId"), current.get("head")
        if not isinstance(branch_id, str) or not isinstance(head, str):
            return changes
        key = branch_explicit_id(branch_id)
        if key not in self._journal.records:
            return changes
        layer = self._journal.records[key]
        if not isinstance(layer, dict):
            raise ServiceError("corrupt-session")
        if layer == self._chained_explicit(branch_id, head):
            return changes
        return [*changes, {"id": EXPLICIT_KEY, "value": clone(layer)}]

    def _explicit_reset_changes(self) -> list:
        """Journal changes that clear a non-empty explicit layer, if any."""
        if not self._explicit_layer():
            return []
        changes = [{"id": EXPLICIT_KEY, "value": {}}]
        current = self._journal.records.get("current")
        if isinstance(current, dict) and isinstance(current.get("branchId"), str):
            changes.append({"id": branch_explicit_id(current["branchId"]),
                            "value": {}})
        return changes

    def _input_settled(self, request_id) -> bool:
        """Whether one input already reached a terminal or checkpoint state.

        An interactive input is settled by its turn: the delivery record keeps
        reporting that the input was included, never what came of it.
        """
        record = self._inputs.get(request_id)
        return record is not None and self._settled_view(record) is not None

    def _settled_view(self, record) -> dict | None:
        """One input's settled result, or None while its work is still open."""
        if record["status"] == "discarded":
            return submission_view(record)
        if record["status"] == "pending":
            return None
        turn = self._turns.get(record.get("turnId"))
        if turn is not None:
            if turn["status"] == "running":
                return None
            return submission_view(record, turn)
        if record["status"] in SETTLED:
            return submission_view(record)
        return None

    def _result_view(self, record) -> dict:
        """The public result of one terminal input: its turn owns it when bound."""
        return submission_view(record, self._turns.get(record.get("turnId")))

    def _settled_code(self, request_id) -> str:
        """The cause that settled one input, read from its turn when it has one."""
        record = self._inputs.get(request_id)
        if record is None:
            return "cancelled"
        turn = self._turns.get(record.get("turnId"))
        return tool_receipt.settled_close_code(turn if turn is not None else record)

    def _awaits_recovery(self, record) -> bool:
        """Whether one input's work was interrupted and needs explicit recovery."""
        if self.kind == "workflow":
            current = self._journal.records.get("current")
            if current is None or record.get("branchId") != current["branchId"]:
                return False
        turn = self._turns.get(record.get("turnId"))
        if turn is not None:
            return turn["status"] == "running" and turn["requestId"] == record["requestId"]
        return not self.interactive and record["status"] == "accepted"

    def _check(self, action, *, submitter=None, model=None) -> None:
        """Check one action against the host authorization callback.

        ``model`` is the complete catalog key of a model attempt. Session
        resume, tool dispatch and phase commits omit it.
        """
        require_authority(self.authorize, action, channel=self.channel.name,
                          session_id=self.session_id, principal=self.principal,
                          submitter=submitter, model=model)

    def _check_tool(self, action, tool, *, sources=None) -> None:
        """Check one action that reads a specific tool's committed material.

        A fact or evidence read names the tool whose sources bound it, so the
        host sees the same `tool`+`sources` shape a dispatch authorization
        carries and can decide per resource rather than per action name.
        History passes the call's frozen sources. Other callers still resolve
        the live declaration; an omitted `sources` is that lookup, while an
        explicit list — including an empty one — is used as given.
        """
        if sources is None:
            sources = self._sources_for(tool)
        else:
            sources = list(sources)
        access = {"action": action, "channel": self.channel.name,
                  "sessionId": self.session_id, "principal": self.principal,
                  "tool": tool, "sources": sources}
        allowed = self.authorize(access)
        if allowed is True:
            return
        if allowed is False:
            raise ServiceError("forbidden")
        raise ServiceError("authorization-unavailable")

    def _sources_for(self, tool) -> list:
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

    @property
    def _input_record(self) -> dict | None:
        """The latest input record; a generation session keeps exactly one."""
        records = list(self._inputs.values())
        return records[-1] if records else None

    def _input_record_of(self, request_id):
        """One admitted input, from memory or the journal. Missing stays None."""
        if not isinstance(request_id, str) or not request_id:
            return None
        found = self._inputs.get(request_id)
        if isinstance(found, dict):
            return found
        saved = self._journal.records.get("input:" + request_id)
        return saved if isinstance(saved, dict) else None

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

    def _frozen_history(self, request):
        source = request.get("historySource")
        if not isinstance(source, dict) or source.get("conversationKey") != RECORD_KEY:
            raise ServiceError("corrupt-session", 503)
        view = history.snapshot(self, source["branchId"], source["head"], source["untilCommit"])
        return self._history_context(view=view)

    def _history(self) -> list[dict]:
        """The current branch's actual model messages, including adopted summary."""
        return self._history_context().messages

    async def submit(self, *, request_id, content, branch_id=None,
                     mode="followUp", submitter=None, turn_id=admission._NO_TURN,
                     **extra_options) -> Submission:
        """Admit followUp, steer, or an interrupt targeting an exact main turn.

        Branch validation and persistence share the synchronous commit segment
        in `admission.submit`, including queued input registration. `submitter`
        is only a host-authenticated native identity for a new interactive
        followUp; it is not read from request content.
        """
        return admission.submit(self, request_id=request_id, content=content,
                                branch_id=branch_id, mode=mode,
                                submitter=submitter, turn_id=turn_id, extra_options=extra_options)

    async def continue_workflow(self, *, request_id, branch_id) -> Submission:
        """Continue a selected rewind branch from its inherited checkpoint."""
        return continuation.continue_workflow(
            self, request_id=request_id, branch_id=branch_id)

    def _drive(self, submission, record, *, resume_ref=None) -> None:
        """Start the driving task for one immediately running input.

        Generation recovery supplies the original request reference. Interactive
        recovery supplies its frozen answer (if any) and whether the previous
        main step has already claimed external inputs.
        """
        self._active = record["requestId"]
        task = asyncio.create_task(
            self._run(submission, record, resume_ref=resume_ref))
        submission._attach(task)

    async def _run(self, submission, record, *, resume_ref=None) -> None:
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
                if resume_ref is None:
                    await run_turn(self, submission, record)
                else:
                    frozen, claimed = resume_ref
                    await run_turn(self, submission, record, resume=frozen, claimed=claimed)
            elif self.kind == "workflow":
                await run_workflow(self, submission, record)
            elif self.kind == "loop":
                await run_loop(self, submission, record)
            else:
                await run_generation(self, submission, record,
                                     resume_ref=resume_ref)
        except asyncio.CancelledError:
            raise
        except BaseException as error:
            code = error.code if isinstance(error, ServiceError) else "internal-error"
            try:
                self._fail_input(submission, record, code)
            except Exception:
                submission._finish({"status": "failed", "code": code})
            if isinstance(error, (KeyboardInterrupt, SystemExit)):
                raise

    def _workflow_child_tasks(self, record) -> list:
        """Existing descendant tasks owned by this original workflow input."""
        return [child.task for child in self._children.values()
                if child.request_id == record["requestId"] and child.task is not None]

    def _workflow_stop_wait(self, record) -> float:
        """Give the invocation driver the original bounded stop policy."""
        return stop_wait(record)

    def _complete_input(self, submission, record, output, *, qualify=None) -> None:
        """Stage success, then qualify after the terminal and schedule clocks."""
        self._publish(submission, {**record, "status": "completed", "output": output,
                                   "completedAt": now()}, qualify=qualify)

    def _claim_steer(self, record, *, extra=None) -> bool:
        """Claim pending input, pairing a deferred end before its new messages."""
        return steer.claim(self, record, extra=extra)

    def _defer_completion(self, record, extra) -> None:
        """Pair a staged end when accepted internal material defers success."""
        interactive.defer_completion(self, record, extra)

    def _steer_pending(self, record) -> bool:
        """Whether a completion wait must recheck unbound external input."""
        return bool(steer.pending(self, record))

    def _turn_interrupted(self, record) -> bool:
        """Whether the main turn is no longer eligible for completion."""
        return steer.interrupted(self, record)

    def _effective_record(self, record) -> dict:
        """Use the current turn's tightened deadline for the next boundary."""
        return steer.effective_record(self, record)

    def _complete_turn(self, submission, record, output, assistant_text=None,
                      extra=None, *, _response=None) -> bool:
        """Persist one turn terminal, then start the next queued input.

        A plain completion carries its assistant message; an end completion
        carries the end call receipt (`extra`) and the validated end
        arguments as the output instead. Only the plain caller supplies its
        adopted `_response`; the final turn owner decides whether to use it.
        """
        completed = interactive.close_turn(
            self, submission, self._turn_of(record), "completed", output=output,
            assistant_text=assistant_text, extra=extra, _response=_response)
        if completed:
            interactive.pump(self)
        return completed

    def _fail_input(self, submission, record, code, *, details=None,
                   interrupted=False, pump=True) -> None:
        """Persist the failed terminal record and publish the failure.

        An interactive failure closes its turn and discards the queued inputs
        in the same batch: only a saved failure or stop decision may drop the
        queue. A workflow failure instead closes its active investigations and
        their open tool calls in the same batch. `interrupted` marks the
        outcome a crash lost rather than one the service judged (see
        `recover`); it is the only shape that also honors a decision naming
        another input. `pump` hands the freed conversation slot to the next
        queued input on the driving failure paths; recovery's settlement
        closes with `pump=False` because the queue-head promotion is the
        resume the `execute` gate rules (design-f12 B3+③), never a
        settlement step.

        `details` is the failed cause's own diagnostic. It is filtered here,
        at the one boundary every terminal passes, so no caller can widen
        what a record keeps: a cause with no allowed diagnostic still closes
        with its code alone, and a stop decision that arrives afterwards
        keeps its own cancelled terminal without one.
        """
        details = public_diagnostics(details)
        if self.interactive:
            interactive.close_turn(self, submission, self._turn_of(record),
                                   "failed", code=code, details=details,
                                   interrupted=interrupted)
            if pump:
                interactive.pump(self)
            return
        terminal = {**record, "status": "failed", "code": code,
                    "failedAt": now()}
        if details is not None:
            terminal["details"] = details
        if self.kind in ("workflow", "loop"):
            workflow.close_input(self, submission, terminal)
        else:
            self._publish(submission, terminal)

    def _block_input(self, submission, record, code, *, details=None) -> None:
        """Persist the blocked checkpoint; blocked stays distinct from failed.

        Like a failure terminal, the checkpoint keeps only the diagnostic the
        narrow gate allows — an authorization checkpoint has none — and the
        reopen that resumes it drops whatever it had.
        """
        details = public_diagnostics(details)
        if self.interactive:
            interactive.block_turn(self, submission, record, code, details)
            return
        blocked = {**record, "status": "blocked", "code": code,
                   "blockedAt": now()}
        if details is not None:
            blocked["details"] = details
        self._publish(submission, blocked)

    def _turn_of(self, record) -> dict:
        """The turn one interactive input is included in."""
        turn = self._turns.get(record.get("turnId"))
        if turn is None:
            raise ServiceError("corrupt-session", 503)
        return turn

    @contextmanager
    def _track_tool(self, call_ref):
        """Track an actual local call until it exits; grant no permission."""
        self._active_tool_calls.add(call_ref)
        try:
            yield
        finally:
            self._active_tool_calls.discard(call_ref)

    def _observe_attempt(self, request_id, reference, number):
        """Bind a local handle to the registered dispatch, never a latest key.

        Registration is bookkeeping, not execution permission. Invocation
        qualification still runs at consume and commit in its original owner.
        """
        attempt = self._attempt_record(reference, number)
        if (self._closing or self._input_settled(request_id)
                or attempt is None or attempt.get("status") != "pending"):
            raise asyncio.CancelledError
        identity = (reference, number)
        if identity not in self._attempt_observations:
            observed = AttemptObservation()
            if self.interactive:
                observed.drain_timeout = lambda: stop_wait(
                    self._effective_record(self._inputs[request_id]))
            # 唤醒属于同一观察所有者的本地事件,不是第二条总线;句柄不回调用户。
            observed.bind_preview(reference, number,
                                  lambda: watch.notify_preview(self, reference,
                                                               number))
            self._attempt_observations[identity] = observed
        return self._attempt_observations[identity]

    def _attempt_record(self, reference, number):
        records = self._journal.records
        key = attempt_key(reference, {"number": number})
        if key in records:
            return records[key]
        legacy = records.get(ATTEMPT_PREFIX + reference)
        return legacy if legacy is not None and legacy.get("number") == number else None

    def _freeze_attempt(self, reference, attempt):
        observed = self._attempt_observations.get((reference, attempt["number"]))
        return observed.freeze(attempt) if observed is not None else attempt

    def _seal_attempt(self, reference, attempt) -> None:
        observed = self._attempt_observations.pop((reference, attempt["number"]), None)
        if observed is None:
            return
        observed.seal()
        if not observed.retained:
            observed.discard()
            return
        # 这段本地保留期由原注册表继续持同一句柄:不是执行者,也不是永久记录。
        self._attempt_observations[(reference, attempt["number"])] = observed

    def _commit_response(self, request_id, reference, attempt, *, extra=()):
        """Adopt one original response with its attempt and optional cache."""
        request = self._journal.records.get("request:" + reference)
        if (not isinstance(request, dict)
                or not isinstance(request.get("owner"), dict)
                or request["owner"].get("submissionId") != request_id
                or ("requestRef" in request
                    and request["requestRef"] != reference)):
            raise ServiceError("corrupt-session", 503)
        result = {"text": attempt["text"], "blocks": clone(attempt["blocks"]),
                  "stop": attempt["stop"]}
        adopted = {**attempt, "responseRef": reference}
        batch = [{"id": "request:" + reference,
                  "value": {**request, "result": result}},
                 {"id": attempt_key(reference, adopted), "value": adopted},
                 *extra]
        try:
            self._append(batch)
        except ServiceError as error:
            if error.code == "storage-failed":
                # Body persistence may fail before Journal writes. A faulted
                # Journal rejects this same one-shot accounting attempt too.
                failed = {key: attempt[key] for key in (
                    "number", "startedAt", "finishedAt", "usage", "finalFields")
                    if key in attempt}
                failed.update(status="failed", error={"code": "storage-failed"})
                try:
                    self._append([{"id": attempt_key(reference, failed),
                                  "value": failed}])
                except ServiceError:
                    pass
                else:
                    self._seal_attempt(reference, failed)
            raise
        self._seal_attempt(reference, adopted)
        return batch

    def _settle_invalidated(self, reference, number):
        return interrupt.settle(self, reference, number)

    def _record_attempt(self, request_id, reference, attempt) -> bool:
        """Persist one attempt record unless its input already settled.

        An attempt is registered as `pending` before dispatch and replaced by
        its terminal record under the same journal id — the id carries the
        attempt's own number — so a crash during the call leaves a real fact
        instead of an invisible invocation. Returns whether the record was
        written; a stopped or terminal input rejects both the registration and
        its completion.
        """
        if self._closing or self._input_settled(request_id):
            return False
        current = self._attempt_record(reference, attempt["number"])
        if current is not None and current.get("status") != "pending":
            return False
        if f"interrupt:{reference}:{attempt['number']}" in self._journal.records:
            return False
        terminal = attempt["status"] != "pending"
        if terminal and "_observed" not in attempt:
            attempt = self._freeze_attempt(reference, attempt)
        attempt.pop("_observed", None)
        if attempt["status"] == "succeeded":
            self._commit_response(request_id, reference, attempt)
            return True
        self._append([{"id": attempt_key(reference, attempt),
                      "value": attempt}])
        if terminal:
            self._seal_attempt(reference, attempt)
        return True

    def _stopped_terminal(self, record) -> dict | None:
        """The saved stop decision as one input's terminal, when it addresses it.

        A stop record written before decisions named their input has no
        `requestId`; it then addresses every unfinished input of the session,
        the only recoverable reading of that older shape.
        """
        stop = self._stop
        if stop is None or record["status"] == "cancelled":
            return None
        if stop.get("operationId") is not None:
            return None
        target = stop.get("requestId")
        if target is not None and target != record["requestId"]:
            return None
        stopped = {key: value for key, value in record.items()
                   if key not in ("code", "details", "blockedAt", "failedAt",
                                  "completedAt")}
        return {**stopped, "status": "cancelled",
                "cancelledAt": stop.get("requestedAt") or now()}

    def _stopped_turn(self, turn) -> dict | None:
        """The saved stop decision as one turn's terminal, when it addresses it.

        A terminal that arrives after the stop was saved must not rewrite it:
        the turn closes as cancelled at the stop's own request time. A stop
        saved before decisions named their input addresses every open turn.
        """
        stop = self._stop
        if stop is None or turn["status"] not in ("running", "blocked"):
            return None
        if stop.get("operationId") is not None:
            return None
        target = stop.get("requestId")
        if target is not None and target != turn["requestId"]:
            return None
        stopped = {key: value for key, value in turn.items()
                   if key not in ("code", "details", "blockedAt")}
        return {**stopped, "status": "cancelled",
                "endedAt": stop.get("requestedAt") or now()}

    def _pending_attempts(self, request_id=None) -> list[tuple[str, str, dict]]:
        """Pending authoritative attempts owned by one input or this session."""
        records = self._journal.records
        requests = snapshot.requests(records)
        pending = []
        for reference, attempts in snapshot.attempts(records).items():
            request = requests.get(reference)
            if request is None:
                raise snapshot.corrupt()
            owner = snapshot.owner(requests, request)
            if "submissionId" not in owner:
                continue
            if request_id is not None and owner["submissionId"] != request_id:
                continue
            for attempt in attempts:
                if attempt.get("status") != "pending":
                    continue
                suffixed_key = attempt_key(reference, attempt)
                key = (suffixed_key if suffixed_key in records
                       else ATTEMPT_PREFIX + reference)
                pending.append((key, reference, attempt))
        return pending

    def _record_stop_unknown(self, request_id=None) -> None:
        """Batch-settle pending attempts belonging to a stopped input.

        With no input id, settle every pending request owned by this session,
        as used by close. Request attribution comes from each frozen request;
        no execution class or neighboring input is inferred.
        """
        pending = [(key, reference, stopped_unknown_attempt(attempt))
                   for key, reference, attempt in self._pending_attempts(request_id)]
        # Terminal clocks may reenter. Recheck the committed identity after all
        # callbacks, then freeze and append in one synchronous segment.
        pending = [(key, reference, attempt)
                   for key, reference, attempt in pending
                   if (self._attempt_record(reference, attempt["number"]) or {})
                   .get("status") == "pending"]
        for _, reference, attempt in pending:
            if f"interrupt:{reference}:{attempt['number']}" in self._journal.records:
                attempt["status"] = "cancelled"
                attempt.pop("error", None)
        changes = [{"id": key, "value": self._freeze_attempt(reference, attempt)}
                   for key, reference, attempt in pending]
        if changes:
            self._append(changes)
            for _, reference, attempt in pending:
                self._seal_attempt(reference, attempt)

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
        changed = self._stopped_terminal(changed) or changed
        batch = [{"id": "input:" + changed["requestId"], "value": changed}]
        batch.extend(self._loop_terminal(changed))
        if qualify is not None:
            qualify()
        self._append(batch)
        self._apply_batch(batch)
        submission._finish(submission_view(changed))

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

        After either a timely or bounded join, settle every pending request
        frozen for the canonical input in one journal batch. Promotion comes
        last so a newly started turn's requests cannot enter that settlement.
        """
        if self.interactive:
            record = steer.canonical_record(self, record)
            steer.publish(self, stopped)
        submission = self._submissions[record["requestId"]]
        submission._finish(self._result_view(stopped))
        submission._cancel()
        await submission._join(stop_wait(self._effective_record(record)))
        self._record_stop_unknown(record["requestId"])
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
        # Idle exposes the busy/idle fact to the caller, so entry decides by
        # the read action; the wait itself stays write-free (design-f12 D2).
        self._check("read")
        await idle.when_idle(self, stop_wait)

    def recover(self) -> bool:
        """Finalize interrupted work after an explicit host recovery call.

        A driving attempt cannot survive a restart, so the interrupted input
        is closed with the cause its own last round already judged (a `failed`
        attempt with the one diagnostic it was allowed to keep), or
        `result-unknown` when the crash left no verdict; neither re-dispatches
        the request. For interactive this failure also settles the
        not-yet-started queue in the same batch, because only a saved failure
        or stop decision may drop queued inputs. That finalize is marked
        `interrupted` — the crash, not a completion, ended this position — so
        a saved `queue=preserve` decision governs it even when it named the
        input the crash had already left behind. A stop decision saved before
        the crash keeps precedence and finishes its own input as cancelled
        instead. A turn interrupted while suspended in one observe wait resumes
        instead while its original deadline still lives — the wait rebuilds from
        the admitted ToolCall and its children keep running; an expired
        suspension is not a revival position, the deadline judgment below
        runs first and lands the deadline terminal. A blocked checkpoint is
        not that lost result: after the same stop and deadline settlement,
        an allowed recover continues it in place. Generation resends the
        frozen request and records the next attempt; interactive continues
        the same turn and does not start a later queued input; workflow and
        an active loop round continue the saved checkpoint. A loop schedule
        that is blocked with no active round stays blocked. Refusal writes
        nothing further and does not reset the deadline or counted quota.
        Call inside the host
        event loop so a resumed turn can start;
        a loop session additionally re-derives its next fixed point and
        re-arms the timer there.

        The `execute` check gates the resume, not the settlement
        (design-f12 D3): the settlement is pure persistent fact disposal and
        runs under every decision — the interrupted input's own finalize and
        the expired queued head's discarded/deadline revision — while the
        re-drive, revival and queue promotion behind the gate wait for allow.
        An active input is first judged by its original deadline: an expired
        one lands the deadline terminal (priority 3, the existing deadline
        path and cause word), only a live interruption lands result-unknown;
        a saved stop decision keeps precedence inside the turn closure. A
        refusal raises forbidden/authorization-unavailable after settling;
        work that could resume keeps its interrupted state, so a later
        allowed call resumes it. The parallel-resume guard is unchanged.

        An interruption inside a blocking compaction is not a lost answer, so
        that input is routed instead (`compaction.awaiting`): it stays open,
        the same committed summary request is resumed and adopted, and the
        adopted replacement then continues the original conversation and turn
        — the same interactive turn, or the same investigation whose workflow
        advance resumes from its saved checkpoint. Only after that position
        concludes does the input take its ordinary settlement. A saved stop
        decision, an already reached deadline, a refusal or a storage failure
        keeps its fixed cause; an unavailable authorization blocks the
        checkpoint and keeps the position for a later allowed recover, and any
        unexpected failure settles `internal-error`. The routed input's
        terminal is therefore published by a task this call starts, which
        carries the submission, so `close` cancels it and `wait` resolves on
        that terminal or the blocked checkpoint.
        """
        # An open manual compaction is resumed before ordinary settlement.
        # Stop and an expired deadline are settled by that same driver; a
        # drifted binding refuses before it reads a credential.
        from . import manual
        if manual.open_manual(self) is not None:
            return manual.recover(self)
        # Settlement first (priority 1-3 closures): pure fact disposal under
        # every decision (design-f12 D3 + B3+③) — no promotion, no driving,
        # no wait revival; the gates below rule only the resume.
        interrupted_summary = self._interrupted_summary()
        interrupted_recall = (None if interrupted_summary is not None
                              else self._interrupted_recall())
        if interrupted_summary is not None or interrupted_recall is not None:
            # This input's own position is the interrupted summary or recall,
            # not a lost answer: settlement belongs to that resume.
            resume = None
        else:
            resume = self._settle_recovering()
        if self.interactive:
            interactive.discard_expired_heads(self)
        # Blocked checkpoints share the same settlement order. Stop and an
        # already reached deadline close them before either gate; a live
        # block is not result-unknown and is not rewritten here.
        self._settle_blocked()
        # Check the channel and unfinished request bindings before granting
        # execution or starting any driver that could resolve credentials.
        if (self._implementation_drifted()
                or self._recovery_model_binding_drifted(
                    interrupted_summary, interrupted_recall)):
            raise ServiceError("implementation-incompatible", 409)
        self._check("execute")
        if interrupted_summary is not None:
            self._resume_summary(interrupted_summary)
            return True
        if interrupted_recall is not None:
            self._resume_recall(interrupted_recall)
            return True
        resumed = resume() if resume is not None else False
        if self._resume_blocked():
            return True
        if self.interactive and not resumed:
            return interactive.resume_queue(self)
        return resumed

    def _recovery_model_binding_drifted(self, interrupted_summary,
                                        interrupted_recall=None) -> bool:
        """Compare known bindings only for frozen requests recovery may send."""
        from ..core.model.route import FINGERPRINT_FIELD, bound_pair, route_persisted
        from ..definitions.provider import model_binding_hash

        for request, original_provider in self._recovery_model_requests(
                interrupted_summary, interrupted_recall):
            model = request.get("model")
            if FINGERPRINT_FIELD in request:
                pair = bound_pair(self, model)
                if pair is None or request[FINGERPRINT_FIELD] != model_binding_hash(
                    model, *pair,
                ):
                    return True
            elif original_provider is not None and isinstance(model, str):
                provider_id, separator, model_id = model.partition("/")
                if not (provider_id and separator and model_id and request.get("wireModel")):
                    continue
                try:
                    route_persisted(self, request, original_provider)
                except ServiceError as error:
                    if error.code != "implementation-incompatible":
                        raise
                    return True
        return False

    def _recovery_model_requests(self, interrupted_summary,
                                 interrupted_recall=None):
        """Select the frozen sends reached by the explicit recovery paths."""
        if interrupted_recall is not None:
            _submission, _record, positions = interrupted_recall
            for position in positions:
                # Row 4 reparses a saved attempt and does not send.
                if position["stage"] != "frozen":
                    continue
                carrier = compaction._conversation_carrier(
                    self, position["answer"])
                yield position["request"], getattr(carrier, "provider",
                                                    self.provider)
            return
        if interrupted_summary is not None:
            from ..core.execution import round as model_round

            _, record = interrupted_summary
            for request in compaction.summary_requests_to_retry(self, record):
                yield request, None
            for position in compaction.continuations(self, record):
                ref = position["replacement"]
                carrier = compaction._conversation_carrier(
                    self, position["sourceRequest"],
                )
                if model_round._result_committed(carrier, ref):
                    continue
                attempt = model_round._latest_attempt(self, ref)
                if (attempt is not None and attempt["status"] == "failed"
                        and (attempt.get("error") or {}).get("code") != "stop-unknown"):
                    continue
                if model_round._saved_answer(self, ref) is None:
                    yield position["replacementRequest"], None
            return

        if self.kind not in ("generation", "interactive"):
            return
        if self.interactive and self._recovering is not None:
            _, original = self._recovering
            if interrupt.last_input(self, original["turnId"]) is not None:
                answer = interrupt.latest_answer(self, original["turnId"])
                if answer is not None:
                    yield answer[1], self.provider
        for request_id, record in self._inputs.items():
            submission = self._submissions.get(request_id)
            if submission is None or not self._is_blocked_checkpoint(record):
                continue
            task = submission._task
            if task is not None and not task.done():
                continue
            if self.kind == "generation":
                ref = frozen_answer_ref(self, request_id)
                if ref is not None:
                    yield self._journal.records["request:" + ref], self.provider
            else:
                request = self._blocked_main_answer(record)
                if request is not None:
                    yield request, self.provider

    def _blocked_main_answer(self, record) -> dict | None:
        """Find the parked main answer that will be prepared again on resume."""
        if interrupt.last_input(self, record["turnId"]) is not None:
            latest = interrupt.latest_answer(self, record["turnId"])
            if latest is not None:
                return latest[1]
        records = self._journal.records
        for ref, request in reversed(snapshot.requests(records).items()):
            owner = request.get("owner") or {}
            if (request.get("purpose") != "answer"
                    or owner.get("submissionId") != record["requestId"]
                    or owner.get("turnId") != record["turnId"]
                    or owner.get("conversationKey") != RECORD_KEY):
                continue
            attempts = snapshot.attempts(records).get(ref)
            if not attempts:
                return request
            last = attempts[-1]
            if (last["status"] == "failed"
                    and (last.get("error") or {}).get("code") == "authorization-unavailable"):
                return request
            # Earlier answers are history. An interrupted ordinary child is
            # handled by the child recovery path, outside this selection.
            return None
        return None

    def _settle_recovering(self):
        """Settle the input awaiting recovery and return its gated resume."""
        if self.kind == "loop":
            return loop_session.settle(self)
        if self.kind == "workflow":
            return workflow.settle(self)
        return self._settle_interrupted()

    def _interrupted_recall(self):
        """Row 2 or row 4 recall synthesis this recover may finish once."""
        from .recall_resume import interrupted_recall

        return interrupted_recall(self)

    def _resume_recall(self, pending) -> None:
        """Finish one interrupted recall, then continue its conversation."""
        submission, _record, _positions = pending
        self._recovering = None
        submission._reopen()
        task = asyncio.create_task(self._recover_recall(pending))
        submission._attach(task)
        task.add_done_callback(
            lambda done: self._resume_finished(
                (submission, pending[1]), done))
        task.add_done_callback(consume_task)

    async def _recover_recall(self, pending) -> None:
        """Pair the saved recall once, then drive the owning conversation."""
        from .recall_resume import (continue_after_recall,
                                    resume_interrupted_recall)

        submission, record, positions = pending
        try:
            current = self._inputs.get(record["requestId"], record)
            if self._is_blocked_checkpoint(current):
                current = self._reopen_recovery(submission, current)
                record = current
            outcome = await resume_interrupted_recall(self, record, positions)
        except asyncio.CancelledError:
            if not self._input_settled(record["requestId"]):
                self._recovering = (submission, record)
            raise
        except BaseException as error:
            self._recovery_settled((submission, record), error)
            if isinstance(error, (KeyboardInterrupt, SystemExit)):
                raise
            return
        if outcome == "stopped":
            return
        if outcome == "blocked":
            self._recovery_settled((submission, record),
                                   ServiceError("authorization-unavailable"))
            return
        current = self._inputs.get(record["requestId"], record)
        try:
            await continue_after_recall(self, submission, current, positions)
        except asyncio.CancelledError:
            if not self._input_settled(record["requestId"]):
                self._recovering = (submission, current)
            raise
        except BaseException as error:
            self._recovery_settled((submission, current), error)
            if isinstance(error, (KeyboardInterrupt, SystemExit)):
                raise
            return
        current = self._inputs.get(record["requestId"], current)
        if self._is_blocked_checkpoint(current):
            self._recovering = (submission, current)
            return
        if self._input_settled(record["requestId"]):
            if self.interactive:
                interactive.pump(self)
            return
        self._recovery_resume((submission, current))

    def _interrupted_summary(self):
        """The awaiting input whose crash left a compaction position open.

        Recovery continues that position instead of settling the input as a
        lost answer: an unfinished summary is finished and adopted, and an
        already adopted replacement is dispatched on its own conversation.
        This answers only while the position can still be resumed — a saved
        stop decision and an already reached deadline keep their own
        settlement — and a replacement superseded by a later answer is no
        longer open.
        """
        if self._recovering is None:
            return None
        submission, record = self._recovering
        if (self._stopped_terminal(record) is not None
                or expired(record.get("deadlineAt"))
                or not compaction.awaiting(self, record)):
            return None
        return submission, record

    def _resume_summary(self, pending) -> None:
        """Continue an interrupted compaction, then settle and drive its input.

        The task runs after the `execute` grant this call already passed, and
        the resume rechecks the same gates and source authority before its own
        send. It carries the submission so `close` cancels it like any other
        drive, and the terminal it publishes is what `wait` returns. While it
        runs the input owns no awaiting recovery: that is what keeps a repeated
        call from settling the input a second time under the same position. A
        task that ends without settling the input puts the position back, so a
        later `recover` can retry instead of leaving the turn running forever.
        """
        submission, _record = pending
        self._recovering = None
        # A blocked checkpoint already woke its waiter once; this resumed
        # drive publishes the later terminal through the same handle.
        submission._reopen()
        task = asyncio.create_task(self._recover_summary(pending))
        submission._attach(task)
        task.add_done_callback(
            lambda done: self._resume_finished(pending, done))
        task.add_done_callback(consume_task)

    def _resume_finished(self, pending, task) -> None:
        """Keep an unsettled interruption recoverable after its task ends.

        A cancelled task (close or a stop decision) must not consume the
        position silently; a task that failed without settling publishes an
        `internal-error` terminal so no waiter stays on an input whose driver
        is gone.
        """
        submission, record = pending
        request_id = record["requestId"]
        if self._closing or self._input_settled(request_id):
            return
        if task.cancelled():
            self._recovering = (submission,
                                self._inputs.get(request_id, record))
            return
        if task.exception() is None:
            if self._recovering is None:
                # No settled input and no retained position would let a later
                # recover miss this interruption entirely.
                self._recovering = (submission,
                                    self._inputs.get(request_id, record))
            return
        self._recovering = (submission, self._inputs.get(request_id, record))
        try:
            self._fail_input(submission, self._inputs.get(request_id, record),
                            "internal-error", pump=False)
        except Exception:
            submission._finish({"status": "failed", "code": "internal-error"})

    async def _recover_summary(self, pending) -> None:
        """Finish or continue the interrupted compaction, then settle its input.

        `resume_interrupted` finishes an unfinished summary and adopts its
        replacement; the adopted replacement (or one a previous crash already
        adopted) is then dispatched on the conversation and turn it belongs
        to. Only then does the input take the same settlement path it would
        have taken without a compaction — for interactive that path is the
        continued turn's own terminal, for workflow/loop it is the checkpoint
        advance. An exhausted opportunity is the input's own budget failure,
        which is what the interrupted round would have ended as.
        """
        submission, record = pending
        try:
            # A blocked checkpoint already woke its waiter; this recovery
            # passed the `execute` gate, so the position is opened before the
            # summary resumes or its replacement continues. Every later write
            # still rechecks the current authority.
            current = self._inputs.get(record["requestId"], record)
            if self._is_blocked_checkpoint(current):
                current = self._reopen_recovery(submission, current)
                record = current
            verdict = await compaction.resume_interrupted(self, record)
        except asyncio.CancelledError:
            if not self._input_settled(record["requestId"]):
                self._recovering = pending
            raise
        except BaseException as error:
            self._recovery_settled(pending, error)
            if isinstance(error, (KeyboardInterrupt, SystemExit)):
                raise
            return
        current = self._inputs.get(record["requestId"], record)
        if verdict == compaction.BUDGET:
            # A decision saved while the opportunity was spent (or the
            # original deadline reaching it) keeps its priority over the
            # round's own budget failure.
            if (self._stopped_terminal(current) is not None
                    or expired(current.get("deadlineAt"))):
                self._recovery_resume((submission, current))
            else:
                self._recovery_settled(pending,
                                       ServiceError(compaction.BUDGET))
            return
        if (self._stopped_terminal(current) is not None
                or expired(current.get("deadlineAt"))):
            self._recovery_resume((submission, current))
            return
        try:
            for position in compaction.continuations(self, current):
                await self._continue_compaction(submission, current, position)
                current = self._inputs.get(record["requestId"], current)
                if self._is_blocked_checkpoint(current):
                    break
        except asyncio.CancelledError:
            if not self._input_settled(record["requestId"]):
                self._recovering = (submission, current)
            raise
        except BaseException as error:
            self._recovery_settled((submission, current), error)
            if isinstance(error, (KeyboardInterrupt, SystemExit)):
                raise
            return
        current = self._inputs.get(record["requestId"], current)
        if self._is_blocked_checkpoint(current):
            self._recovering = (submission, current)
            return
        if self._input_settled(record["requestId"]):
            if self.interactive:
                interactive.pump(self)
            return
        self._recovery_resume((submission, current))

    def _reopen_recovery(self, submission, record) -> dict:
        """Open a blocked position so its compaction can continue.

        The caller already passed `execute`; the summary resend and the
        replacement dispatch each recheck that grant before their own send.
        Returns the opened input record.
        """
        if self.interactive:
            interactive.reopen_turn(self, record)
            submission._reopen()
            return self._inputs.get(record["requestId"], record)
        return self._reopen_input(submission, record)

    async def _continue_compaction(self, submission, record, position) -> None:
        """Dispatch one adopted replacement on its original carrier.

        The position names its own conversation, so the owner of that
        conversation drives the replacement: the main turn keeps its turn,
        an investigation keeps its checkpoint, and a delegated child keeps its
        conversation and turn. Each drive returns once its own carrier reaches
        a terminal; the input's settlement stays with `_recovery_resume`.
        """
        self._ensure_child_carriers()
        key = position["conversationKey"]
        if key == RECORD_KEY:
            await interactive.continue_turn(self, submission, record, position)
        elif key in self._children:
            await delegation_child.continue_child(self, key, position)
        else:
            await workflow.continue_investigation(self, submission, record,
                                                  position)

    def _recovery_resume(self, pending) -> None:
        """Settle the remaining positions, then run the gated resume.

        This is the same settlement every interrupted input takes when no
        compaction is open (design-f12 D3): a saved stop decision and a
        deadline close first, and only the re-drive behind them waits for the
        `execute` grant. For workflow/loop the investigation just continued
        is already completed, so the closures leave it alone and the advance
        resumes from the saved checkpoint.
        """
        submission, record = pending
        try:
            self._recovering = pending
            resume = self._settle_recovering()
            self._check("execute")
            resumed = resume() if resume is not None else False
        except ServiceError:
            return
        if self._resume_blocked():
            return
        if self.interactive and not resumed:
            interactive.resume_queue(self)

    def _recovery_settled(self, pending, error) -> None:
        """Settle one failed recovery under its fixed cause mapping.

        A refused resume is a business failure, an unconfirmed decision is a
        blocked checkpoint that keeps its recovery position, a deadline or
        storage failure keeps its own code, and any unexpected failure is
        `internal-error` so the submission always resolves to a terminal.
        """
        submission, record = pending
        request_id = record["requestId"]
        current = self._inputs.get(request_id, record)
        if self._is_blocked_checkpoint(current):
            # The position already blocked itself (for example an unconfirmed
            # read during the replacement dispatch); keep it for a later
            # allowed recover instead of relabeling it with a secondary code.
            self._recovering = (submission, current)
            return
        code, blocked = _recovery_code(error)
        if blocked:
            self._recovering = (submission, current)
            try:
                self._block_input(submission, current, code)
            except Exception:
                submission._finish({"status": "failed", "code": code})
            return
        self._recovering = None
        try:
            self._fail_input(submission, current, code, pump=False)
        except Exception:
            # The write did not land; keep the position for a later recover
            # and still release the waiter with the same explainable cause.
            self._recovering = (submission, current)
            submission._finish({"status": "failed", "code": code})

    def _settle_interrupted(self):
        """Settlement half of recovery for generation/interactive inputs.

        A non-resumable interruption finalizes now — the original deadline's
        terminal when already expired, the cause its own last round had already
        judged when the crash left that attempt on record, result-unknown for a
        live interruption, or a saved stop decision's cancelled — whatever the
        resume gate decides, and promotes nothing (`pump=False`): the
        queue-head start it may owe stays behind the gate. A turn suspended
        in one observe wait whose original deadline still lives settles
        nothing and stays pending: a later allowed recover resumes the same
        interruption. An expired suspension is not a revival position — it
        lands the deadline terminal like any other interruption, and its
        wait closes with the turn's existing interruption semantics.
        """
        if self._recovering is None:
            return None
        submission, record = self._recovering
        # 期限判定先于复活资格(B3):已到期的挂起等待不再是可复活位置,
        # 与其他中断一样按 deadline 终态收尾,等待随 turn 既有中断语义闭合。
        if self.interactive:
            record = self._effective_record(record)
            correction = interrupt.last_input(self, record["turnId"])
            if correction is not None:
                if (not expired(record.get("deadlineAt"))
                        and self._stopped_turn(self._turns[record["turnId"]]) is None):
                    return lambda: interrupt.resume_position(self, submission, record, correction)
                old = correction["interrupt"]
                interrupt.settle(self, old["requestRef"], old["attempt"])
        if not expired(record.get("deadlineAt")) and self._resumable(record):

            def resume():
                if self._recovering is None:
                    return False
                self._recovering = None
                self._ensure_child_carriers()
                delegation_child.resume_after_restart(self, record["turnId"])
                self._drive(submission, record)
                return True
            return resume
        self._recovering = None
        if expired(record.get("deadlineAt")):
            # 期限在崩溃前已成立:按 deadline 终态判定(优先序 3),不是
            # 丢失的结果;已保存的停止决定仍在 close_turn 内保持先位。
            self._fail_input(submission, record, "deadline", pump=False)
        else:
            # 本轮若已在崩溃前判定失败(attempt 已 failed 并带 code),恢复
            # 重放该判定,不改写成"结果未知":code 与允许的诊断都读自
            # attempt 记录,既不再派发也不再次采样。
            judged = judged_failure(
                self, record["requestId"], turn_id=record.get("turnId"),
                conversation_key=RECORD_KEY if self.interactive else None)
            self._fail_input(submission, record,
                            "result-unknown" if judged is None else judged["code"],
                            details=None if judged is None else judged["details"],
                            interrupted=True, pump=False)
        # 停止决定要求保留队列时,这次收尾没有丢弃它们:获准续行后按原序
        # 启动队首,别把保留的输入留在无人推进的状态。丢弃过队列时
        # pump 自然找不到队首,故不分支。
        def resume():
            interactive.pump(self)
            return True
        return resume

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
        if delegation_state.suspended_wait(self, self, record["turnId"]) is not None:
            return True
        from ..core.conversation.delegation import message
        return message.resumable_handoff(self, self, record["turnId"])

    def _is_blocked_checkpoint(self, record) -> bool:
        """Whether this input is a blocked checkpoint, not a finished result."""
        if self.kind == "workflow":
            current = self._journal.records.get("current")
            if (current is None
                    or record.get("branchId") != current.get("branchId")):
                return False
        if self.interactive:
            turn = self._turns.get(record.get("turnId"))
            return (turn is not None and turn.get("status") == "blocked"
                    and turn.get("requestId") == record["requestId"])
        return record.get("status") == "blocked"

    def _settle_blocked(self) -> None:
        """Close blocked checkpoints that a stop or a deadline already owns.

        A live block is left untouched: clearing it is the resume, and that
        waits for the execute grant. Settlement does not re-arm a loop timer.
        """
        for record in list(self._inputs.values()):
            if not self._is_blocked_checkpoint(record):
                continue
            submission = self._submissions.get(record["requestId"])
            if submission is None:
                continue
            if self.interactive:
                self._settle_blocked_turn(submission, record)
            else:
                self._settle_blocked_input(submission, record)

    def _settle_blocked_turn(self, submission, record) -> None:
        turn = self._turns.get(record.get("turnId"))
        if turn is None or turn["status"] != "blocked":
            return
        if self._stopped_turn(turn) is not None:
            interactive.close_turn(self, submission, turn, "cancelled")
            return
        if expired(self._effective_record(record).get("deadlineAt")):
            interactive.close_turn(self, submission, turn, "failed",
                                   code="deadline")

    def _settle_blocked_input(self, submission, record) -> None:
        if record["status"] != "blocked":
            return
        stopped = self._stopped_terminal(record)
        if stopped is not None:
            self._close_blocked(submission, stopped)
            return
        if expired(record.get("deadlineAt")):
            closed = {key: value for key, value in record.items()
                      if key not in ("code", "details", "blockedAt")}
            closed.update(status="failed", code="deadline", failedAt=now())
            self._close_blocked(submission, closed)

    def _close_blocked(self, submission, terminal) -> None:
        """Replace one blocked input with a stop or deadline terminal."""
        if self.kind in ("workflow", "loop"):
            cause = ("result-unknown" if terminal.get("code") == "deadline"
                     else None)
            workflow.close_input(self, submission, terminal, cause=cause,
                                 rearm_loop=False, replace_blocked=True)
            return
        batch = [{"id": "input:" + terminal["requestId"], "value": terminal}]
        self._append(batch)
        self._apply_batch(batch)
        submission._finish(submission_view(terminal))

    def _resume_blocked(self) -> bool:
        """Continue live blocked checkpoints after the execute grant.

        Nothing here runs unless `recover` already passed settlement, the
        binding gate and `check("execute")`. A refusal therefore never
        reaches this write. A schedule-level loop block has no active round
        and is left blocked. A checkpoint whose own driver is still alive was
        not raised by that driver: it is the position a delegated child's
        unavailable completion gate handed to the input that admitted it, so
        the waiting driver is left in place and only the position and its
        child are resumed.

        A checkpoint with no driver left is that same position after a
        restart: nothing waits for the child any more, so reopening the
        position also re-arms the children its gate parked. `resume_parked`
        re-drives only a working child of this input that owns no driver and
        no pending attempt, which is exactly the position the gate parked, and
        leaves a child that reached its own terminal alone — a decided refusal
        stays that child's failure. A child the crash caught inside its own
        model round still owns a pending attempt for that round: it is an
        interrupted round, not a resume point, so it settles through the same
        restart rule instead of dispatching that round a second time.
        """
        resumed = False
        for record in list(self._inputs.values()):
            if not self._is_blocked_checkpoint(record):
                continue
            if (self.kind == "loop"
                    and (self._loop or {}).get("active") != record["requestId"]):
                continue
            submission = self._submissions.get(record["requestId"])
            if submission is None:
                continue
            task = submission._task
            if task is not None and not task.done():
                self._ensure_child_carriers()
                self._reopen_parked(submission, record)
                resumed = True
                continue
            resume_ref = None
            if self.kind == "generation":
                resume_ref = frozen_answer_ref(self, record["requestId"])
                if resume_ref is None:
                    continue
            self._authorize_blocked_sources(record)
            if self.interactive:
                turn = self._turns[record["turnId"]]
                correction = interrupt.last_input(self, turn["turnId"])
                frozen = None
                if turn.get("resumeAfterInterrupt") and correction is not None:
                    latest = interrupt.latest_answer(self, turn["turnId"])
                    if latest and latest[0] != correction["interrupt"]["requestRef"]:
                        attempts = snapshot.attempts(self._journal.records).get(latest[0], ())
                        if attempts and attempts[-1]["status"] == "pending":
                            self._fail_input(submission, record, "result-unknown", interrupted=True)
                            resumed = True
                            continue
                        frozen = latest
                interactive.reopen_turn(self, record)
                submission._reopen()
                if frozen is None:
                    self._drive(submission, self._inputs[record["requestId"]])
                else:
                    self._drive(submission, record, resume_ref=(frozen, True))
            else:
                opened = self._reopen_input(submission, record)
                self._drive(submission, opened, resume_ref=resume_ref)
            # 崩溃前挂在该位置上的 child 与这里重开的驱动一样没有活驱动:
            # 同一判定只重驱仍 working、无驱动且无 pending attempt 的 parked
            # child;已终结的不动,留在在途轮上的按重启规则收束而不是重派发。
            self._ensure_child_carriers()
            delegation_child.resume_parked(self, record["requestId"])
            resumed = True
        return resumed

    def _reopen_parked(self, submission, record) -> None:
        """Reopen one parked checkpoint and re-arm the child that stopped it.

        The input's own driver is suspended in a wait for that child, so
        reopening the position and re-driving the child is the whole resume:
        the waiting driver continues from its own wait once the child reaches
        its terminal, and no second driver runs beside it. The caller already
        passed `execute`; the skill sources are rechecked before the reopen
        and every later write still rechecks its own grant.
        """
        self._authorize_blocked_sources(record)
        if self.interactive:
            interactive.reopen_turn(self, record)
            submission._reopen()
        else:
            self._reopen_input(submission, record)
        self._ensure_child_carriers()
        delegation_child.resume_parked(self, record["requestId"])

    def _reopen_input(self, submission, record) -> dict:
        """Put a blocked input back to accepted without touching its deadline."""
        opened = {key: value for key, value in record.items()
                  if key not in ("code", "details", "blockedAt")}
        opened["status"] = "accepted"
        batch = [{"id": "input:" + opened["requestId"], "value": opened}]
        self._append(batch, point_kind=None)
        self._apply_batch(batch, rearm_loop=False)
        submission._reopen()
        return opened

    def _authorize_blocked_sources(self, record) -> None:
        """Recheck the input's own skill sources before a blocked resume.

        Empty means there is nothing further to ask. The execute grant
        already happened; this only refuses the resume write.
        """
        authorize_skill_read(self, skill_sources(record))

    def _implementation_drifted(self) -> bool:
        """Whether the recorded binding no longer names the deployed implementation.

        A session without a binding record keeps its original behaviour: the
        journal proves no drift, so no gate may invent one.
        """
        return (self.bound_hash is not None
                and self.bound_hash != self.available_hash)

    def _implementation_view(self) -> dict | None:
        """The implementation section of the view, once a binding exists."""
        if self.bound_hash is None:
            return None
        return {"boundHash": self.bound_hash,
                "availableHash": self.available_hash,
                "compatible": self.bound_hash == self.available_hash}

    def rebind(self, *, expected_head, implementation_hash) -> None:
        """Accept the deployed implementation at a quiescent turn boundary.

        First-version scope is the interactive kind only; other kinds refuse
        with `unsupported-capability` and never migrate a workflow checkpoint.
        The request format is checked first (a malformed body is 400), then
        the current `configure` decision for the session's own bound
        principal, then the caller's confirmations: the exact committed
        `{branchId, head}` marker (`stale-branch`/409 otherwise) and the
        deployed hash (`implementation-mismatch`/409 otherwise), and finally
        the quiescence criterion — the same open-work source `rewind` and
        delete read, which for interactive is exactly the contract's
        "initial or turn-finished" boundary (in-flight calls, queued or
        pending inputs, pending auxiliary deliveries and open children keep
        it busy, `session-busy`/409, never implicitly cancelled). All checks
        and the append share one synchronous segment, so no admission, stop
        or terminal can interleave. Committing appends the binding snapshot
        when the deployed hash differs, and clears a non-empty explicit
        configuration layer in that same batch (or alone, when the hash
        already matches). A session already bound to the deployed hash whose
        explicit layer is empty accepts the same confirmation without
        appending. Nothing else changes: no input, no history, no frozen
        request, no branch head, and the creation snapshot stays the source
        of options and host defaults.
        """
        if self.kind != "interactive":
            raise ServiceError("unsupported-capability")
        branch_id, head = branches._expected(expected_head)
        if not isinstance(implementation_hash, str) or not implementation_hash:
            raise ServiceError("invalid-input")
        self._check("configure")
        current = self._journal.records.get("current")
        if not isinstance(current, dict):
            raise ServiceError("corrupt-session", 503)
        if current != {"branchId": branch_id, "head": head}:
            raise ServiceError("stale-branch")
        if implementation_hash != self.available_hash:
            raise ServiceError("implementation-mismatch")
        if branches.has_open_work(branches.open_work(self)):
            raise ServiceError("session-busy", 409)
        self._commit_rebind()

    def _commit_rebind(self) -> None:
        """Append a new binding snapshot and clear the explicit configuration.

        The append bypasses the timeline decorator on purpose: a rebind adds
        no node and must not move the branch head the caller just confirmed.
        The binding record is coordination, not activity, so no watcher sees
        it; the journal's version history keeps every earlier snapshot. A
        non-empty explicit layer is cleared in the same batch, which resets
        the public values to the creation snapshot's host defaults without
        rewriting that snapshot. When the hash already matches and the layer
        is already empty, nothing is appended.
        """
        changes = self._explicit_reset_changes()
        if self.bound_hash != self.available_hash:
            changes.insert(0, {"id": binding_records.BINDING_KEY,
                               "value": binding_records.record(
                                   self.available_hash, now())})
        if not changes:
            return
        self._journal.append(changes)
        self.bound_hash = self.available_hash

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
            watch.close(self)
            self._drop_previews()
            driver = self._manual_driver
            if driver is not None:
                from . import manual
                operation = manual.get_manual(self, driver.request_id) or {}
                driver._cancel()
                await driver._join(stop_wait(operation))
            loop_session.cancel_timer(self)
            delegation_child.cancel_tasks(self)
            for submission in self._submissions.values():
                submission._cancel()
            for request_id, submission in self._submissions.items():
                if await submission._join(stop_wait(self._inputs.get(request_id) or {})):
                    continue
                submission._finish({"status": "failed", "code": "stop-unknown"})
            self._record_stop_unknown()
        finally:
            # 收尾期间结算的轮次可能又装上新定时器:关日志前再撤一次。
            loop_session.cancel_timer(self)
            self._journal.close()

    def find_input(self, request_id) -> dict | None:
        """Read one original input's fixed progress and authorized result."""
        return inputs.find(self, request_id)

    def list_inputs(self, *, cursor=None, limit=50) -> dict:
        """Read an authorized page in fixed physical input admission order."""
        return input_list.read(self, cursor=cursor, limit=limit)

    def response(self, request_ref) -> dict:
        """Read an adopted response with current original-material permission."""
        return response.read(self, request_ref)

    def context(self, request_ref) -> dict:
        """Read original request budget metadata at one physical commit."""
        return context.read(self, request_ref)

    def usage(self, *, request_id=None, investigation_ref=None) -> dict:
        """Read numeric usage across all physical branches at one commit."""
        return usage.read(self, request_id=request_id,
                          investigation_ref=investigation_ref)

    def activity(self, *, conversation_id=None, branch_id=None, head=None) -> dict:
        """Read fixed branch activity and actual local drivers at one commit."""
        return activity.read(self, conversation_id=conversation_id,
                             branch_id=branch_id, head=head)

    def watch(self, *, request_id=None, conversation_id=None):
        """Observe committed activity or one original input; await aclose()."""
        return watch.observe(self, request_id=request_id,
                             conversation_id=conversation_id)

    def tool_facts(self, *, request_id, conversation_id=None,
                   investigation_ref=None, until_commit=None, cursor=None,
                   limit=50, max_bytes=65536) -> dict:
        """Read a bounded original fact page with current material permission."""
        return facts.read(self, request_id=request_id,
                          conversation_id=conversation_id,
                          investigation_ref=investigation_ref,
                          until_commit=until_commit, cursor=cursor,
                          limit=limit, max_bytes=max_bytes)

    def read_tool_value(self, *, request_id, call_ref, field,
                        conversation_id=None, investigation_ref=None,
                        until_commit=None, offset=0, max_bytes=65536) -> dict:
        """Read one authorized UTF-8 slice of an original saved JSON value."""
        return tool_value.read(
            self, request_id=request_id, call_ref=call_ref, field=field,
            conversation_id=conversation_id, investigation_ref=investigation_ref,
            until_commit=until_commit, offset=offset, max_bytes=max_bytes)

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

    async def compact(self, request) -> dict:
        """Admit one idle manual compaction, or replay its receipt.

        The synchronous admission segment checks authority, head and open
        work again after every host callback, then appends without moving
        the branch head. A new pending operation is driven to its terminal
        before this call returns.
        """
        from . import manual
        return await manual.compact(self, request)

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
        never carries round content or local task-settling state. Saved create
        metadata is part of the view; a session created without one carries no
        `metadata` key.
        """
        self._check("read")
        return self._view_projection()

    def _view_projection(self) -> dict:
        """Build the view body; callers own the read decision.

        `list_sessions` reuses this projection after its own per-item
        authorization so a listed session costs exactly one callback.
        """
        section = loop_session.view(self) if self.kind == "loop" else None
        projection = None
        if self.kind in branch_view.KINDS:
            projection = branch_view.project(
                self.kind, self._journal.records.get("current"),
                self._inputs, self._turns)
            status = projection.pop("status")
        else:
            record = self._view_record()
            status = record["status"] if record is not None else "open"
        view = session_view(self.session_id, self.channel.name, self.channel.kind,
                            status, self.created_at, section,
                            implementation=self._implementation_view())
        if projection is not None:
            view.update(projection)
        created = self._journal.records.get("session")
        if isinstance(created, dict) and "metadata" in created:
            view["metadata"] = clone(created["metadata"])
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
