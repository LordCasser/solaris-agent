"""Cancel and interrupt transactions over the owning session's existing state.

Target selection, stop staging, append and mirror keep their original order.
The session remains the journal, projection and driving-task lifecycle owner;
these entries request its existing bounded settle after committing the stop.
"""

from ..core.conversation.delegation import child as delegation_child
from ..core.surface import submission_view
from ..errors import ServiceError
from . import branch_control, interactive, loop as loop_session, workflow
from .admission import _lookup_submission, _validate
from .selection import stamp
from .status import OPEN_TURNS, TERMINAL
from .submission import Submission

#: 取消的两个正交参数:scope 决定停不停未来触发,queue 决定排队输入的处置。
_SCOPES = ("current-turn", "session")
_QUEUES = ("discard", "preserve")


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


def _cancel_target(session, branch_id=None) -> dict | None:
    """The input a session-wide cancel addresses.

    A loop session addresses the round that still holds its schedule (none
    when it is merely waiting); others take the active input or latest
    input. Timeline sessions restrict this lookup to the captured branch,
    so an empty rewind branch cannot target an ancestor input.
    """
    if session.kind == "loop":
        return loop_session.unfinished(session)
    if branch_id is not None:
        records = [record for record in session._inputs.values()
                   if record.get("branchId") == branch_id]
        if not records:
            return None
        if session._active is not None:
            active = session._inputs[session._active]
            if active.get("branchId") == branch_id:
                return active
        if session.interactive:
            for record in records:
                turn = session._turns.get(record.get("turnId"))
                if turn is not None and turn["status"] in OPEN_TURNS:
                    return record
            for record in reversed(records):
                if record.get("turnId") is not None:
                    return record
            return None
        return records[-1]
    if session._active is not None:
        return session._inputs[session._active]
    if session.interactive:
        for record in session._inputs.values():
            turn = session._turns.get(record.get("turnId"))
            if turn is not None and turn["status"] in OPEN_TURNS:
                return record
        for record in reversed(list(session._inputs.values())):
            if record.get("turnId") is not None:
                return record
    return session._input_record


def _stop_idle_loop(session, scope) -> dict:
    """Stop a waiting loop, or refuse when only future triggers remain.

    A waiting loop has no round to finish, only future triggers, so
    `scope=session` saves the schedule stop and reports the latest round.
    Before the first admission that same scope still persists the stop —
    `{stoppedAt, rounds:0}`, no input or anchor — and returns the session
    receipt. `scope=current-turn` has nothing it may stop and refuses with
    the same code an interactive session uses when no turn is open, and
    that refusal writes nothing.
    """
    record = session._input_record
    if record is None:
        if scope != "session":
            raise ServiceError("nothing-to-cancel")
        loop_session.commit_unadmitted_stop(session)
        return {"sessionId": session.session_id, "status": "stopped",
                "cancelRequested": True}
    if scope != "session":
        raise ServiceError("nothing-to-cancel")
    batch = session._loop_stop()
    if batch:
        session._append(batch)
        session._apply_batch(batch)
    return submission_view(record)


def _turn_target(session, turn_id) -> dict:
    """The input one explicitly named main-conversation turn is included in.

    Main-conversation membership is the criterion the read projections
    already use: the turn is the one a record in `session._inputs` is bound to.
    A child or investigation turn lives in `session._turns` too and carries its
    parent's requestId, so resolving a turn id through `session._turns` alone
    would stop the parent instead — an unknown id, a non-main turn and a
    non-interactive session all find no bound input and are the same
    `nothing-to-cancel`. A bound turn that already closed is left to
    `_settled_cancel`, which reports its original outcome instead.
    """
    for record in session._inputs.values():
        if record.get("turnId") == turn_id:
            return record
    raise ServiceError("nothing-to-cancel")


def _settled_cancel(session, record) -> dict | None:
    """The view of a cancel target that already reached a terminal state.

    An interactive input is never its own terminal: an input whose turn
    already closed reports that turn's outcome instead of being cancelled
    again, and a queued delivery with no turn has nothing to stop.
    """
    if session.interactive:
        turn = session._turns.get(record.get("turnId"))
        if turn is None:
            raise ServiceError("nothing-to-cancel")
        if turn["status"] not in OPEN_TURNS:
            return submission_view(turn)
        return None
    if record["status"] in TERMINAL:
        return submission_view(record)
    return None


async def cancel(session, turn_id=None, *, scope=None, queue=None,
                 branch_id=None) -> dict:
    """Stop the captured branch target, or read a matching settled turn.

    The stop decision, the cancelled terminal, and — for interactive — the
    disposal of the queued inputs commit in one batch, so a late model
    result can only run its bounded finalize and cannot overwrite them. A
    waiting loop has no round to finish and only saves its stop; a target
    that already reached a terminal state returns unchanged. The driving
    task is then awaited within a bound; a provider that ignores
    cancellation leaves its attempt recorded as stop-unknown instead of
    blocking the caller forever.

    `branch_id` is captured before the host cancel authorization callback.
    Interactive/workflow session-wide target lookup is restricted to that
    branch. A precisely named turn must belong to it; a matching settled
    turn returns its original receipt even after current moved. Open targets
    are checked again at the stop batch's append boundary.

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
    from . import manual
    target_branch = branch_control.capture_cancel_branch(session, branch_id)
    session._check("cancel")
    scope, queue = cancel_choices(session.kind, scope, queue)
    if turn_id is None and not _main_turn_open(session):
        operation = manual.open_manual(session)
        if operation is not None:
            return await manual.cancel_manual(session, operation, target_branch)
    if turn_id is None:
        branch_control.require_current_branch(session, target_branch)
        record = _cancel_target(session, target_branch)
    else:
        record = _turn_target(session, turn_id)
        branch_control.require_input_branch(record, target_branch)
    if session.kind == "loop" and record is None:
        return _stop_idle_loop(session, scope)
    if record is None:
        raise ServiceError("nothing-to-cancel")
    settled = _settled_cancel(session, record)
    if settled is not None:
        return settled
    branch_control.require_current_branch(session, target_branch)
    stopped = _commit_stop(session, record, scope, queue,
                           branch_id=target_branch)
    await session._settle_stop(record, stopped)
    return session._result_view(stopped)


async def interrupt_and_send(session, *, request_id, content, turn_id=None,
                             scope=None, queue=None,
                             branch_id=None) -> Submission:
    """Admit one input and save the stop decision in a single commit.

    The new input's admission and the decision to stop the turn it takes
    over are one `journal.append`, not two. A batch is one JSONL line, so
    "the turn was stopped but the instruction never entered" is a state the
    log cannot hold — the failure atomicity is the commit's, which is why
    nothing here needs to roll back. A caller that only had two commits
    would have to undo the first on failure.

    `request_id` is the idempotency key, exactly as in `Session.submit`: a replay
    checks current cancel and read authority, returns the original handle,
    and stops nothing else, regardless of new branch/content/turn values.
    A new id captures its explicit branch or original current before host
    cancel authorization, then rechecks current after authorization and
    both staging steps. The queued input stays bound to that branch.

    An idle conversation has no open turn to interrupt, so the call
    degrades to a plain admission — the same code path as `Session.submit`. It
    writes no stop record: a decision with nothing to stop would claim a
    stop that never happened and make the late-result guards reject the new
    input's own result.

    `turn_id`, `scope` and `queue` share `cancel`'s target resolution and
    choices through `_turn_target`/`_cancel_target`/`cancel_choices`, with
    the same `interactive.stage_cancel` for an open turn. A matching settled
    turn instead takes the plain-admission path above. The new input is
    registered for the next turn and started by the promotion that
    follows the stop's bounded settle, so where it lands is the delivery
    layer's decision. The entry
    authorizes as a control operation before the replay short-circuit: a
    denied stop is never silently downgraded into an admission.
    """
    # Capture only new requests: an old id takes precedence over invalid
    # new parameters, while cancel authorization still runs on every call.
    from . import manual
    existing = _lookup_submission(session, request_id)
    if existing is None:
        manual.require_idle(session)
        # design-f12 D1: the input this entry admits passes the shared
        # submit gate before the interrupt it carries, so a refusal costs
        # no admission and no stop; the cancel/read checks below keep
        # their original order and meaning once it allows.
        session._check("submit")
    target_branch = (branch_control.capture_cancel_branch(session, branch_id)
                     if existing is None else None)
    session._check("cancel")
    existing = _lookup_submission(session, request_id)
    if existing is not None:
        session._check("read")
        return existing
    _validate(request_id, content)
    scope, queue = cancel_choices(session.kind, scope, queue)
    if turn_id is None:
        branch_control.require_current_branch(session, target_branch)
        record = _cancel_target(session, target_branch)
    else:
        record = _turn_target(session, turn_id)
        branch_control.require_input_branch(record, target_branch)
        branch_control.require_current_branch(session, target_branch)
    if not _has_open_turn(session, record):
        # 无开放 turn 可打断:退化为纯接纳,走 Session.submit 的现成路径。单输入
        # kind 永远走到这里(它们没有 turn),忙碌时由 submit 自己以
        # input-limit 拒绝,且此前什么都没提交。
        return await session.submit(request_id=request_id, content=content,
                                    branch_id=target_branch)
    interactive.require_queue_capacity(session,
                                       discard_followups=queue == "discard")
    admission, admitted = interactive.stage_admission(session, request_id,
                                                     content, False)
    if target_branch is not None:
        admitted["branchId"] = target_branch
    stop_batch, stopped, staged = _stage_stop(session, record, scope, queue,
                                             (request_id,), (admitted,))
    # 一次 append,不是两次:Journal 每批整行落盘或整行失败,所以"已停但新
    # 指令未进入"在日志里不可表达,不需要回滚逻辑。`admitted` 让丢弃级联
    # 看到本批新接纳的输入(它此时还不在投影里),`keep` 再把该 id 排除,
    # 于是级联覆盖的只是决定之前排队的输入。
    batch = admission + stop_batch
    branch_control.require_current_branch(session, target_branch)
    # Staging can call host time/output hooks that admit another steer.
    # Judge the actual surviving queue again before committing either half.
    interactive.require_queue_capacity(session,
                                       discard_followups=queue == "discard")
    stamp(session, admitted)
    manual.require_idle(session)
    session._append(batch, point_kind="interactive-turn")
    # 句柄登记必须夹在"落盘"与"镜像"之间:晚于 append 才保住 `Session.submit` 的
    # "被拒写的批次不登记死句柄",早于 `_mirror_stop` 才让"批已落盘、镜像
    # 未完成"这个窗口里的同键重试命中幂等短路。Python 没有 Rust 那种"锁内
    # 无可失败调用"的结构性保证——`Session._apply_batch` 是普通方法,可能抛——所以
    # 幂等键的可见点只能取在事实已成、镜像未成的那一刻:否则调用方看到失败
    # 后重试,会重新组装并再落一份停止批,而此刻恰好开放的可能是别的 turn。
    submission = Submission(request_id)
    session._submissions[request_id] = submission
    _mirror_stop(session, batch, staged)
    await session._settle_stop(record, stopped)
    return submission


def _main_turn_open(session) -> bool:
    """Whether the main conversation still has a turn cancel must address."""
    if not session.interactive:
        return session._active is not None
    for record in session._inputs.values():
        turn = session._turns.get(record.get("turnId"))
        if turn is not None and turn["status"] in OPEN_TURNS:
            return True
    return False


def _has_open_turn(session, record) -> bool:
    """Whether one candidate input still holds a turn this entry may stop.

    This is the degrade gate: no target, a target with no turn, and a
    target whose turn already closed all mean the conversation is idle, so
    the entry falls back to a plain admission instead of writing a stop
    decision that names nothing. It reads the turn's own committed status —
    the same `OPEN_TURNS` vocabulary the stop path guards on — rather than
    keeping a second notion of "open".
    """
    turn = session._turns.get(record.get("turnId")) if record is not None else None
    return turn is not None and turn["status"] in OPEN_TURNS


def _stage_stop(session, record, scope, queue, keep=(),
                pending=()) -> tuple[list, dict, list]:
    """Assemble one decision's stop batch without committing it.

    Assembling and committing are separate so a caller that must put other
    facts in the same commit (`interrupt_and_send` merges an admission
    batch) can append once instead of twice. `keep` and `pending` describe
    the queue that commit leaves behind — the ids it must not drop, and the
    same-commit admissions not yet in the projections. The workflow and
    loop kinds have no queued inputs, so neither applies there.
    """
    if session.kind in ("workflow", "loop"):
        batch, stopped = workflow.stage_cancel(session, record, scope)
        return batch, stopped, []
    return interactive.stage_cancel(session, record, queue, keep, pending)


def _commit_stop(session, record, scope, queue, *, branch_id=None) -> dict:
    """Commit one stop batch and recheck a branch target at its boundary.

    Committing is a plain block with no `await`, so the decision and
    everything it disposes of land as one commit: nothing can be admitted
    or settle between the decision and its consequences. `cancel` checks
    its captured branch after staging and immediately before this append.
    """
    batch, stopped, staged = _stage_stop(session, record, scope, queue)
    branch_control.require_current_branch(session, branch_id)
    _apply_stop(session, batch, staged)
    return stopped


def _apply_stop(session, batch, staged) -> None:
    """Commit one assembled stop batch and mirror its consequences.

    The batch is the only durable half: everything below it — cancelling
    the abandoned child tasks, adopting the decision for the late-result
    guards, publishing the discarded queue entries, releasing the open turn
    slot — is a mirror of facts that are already on disk, so a failure in
    any of them cannot leave the log disagreeing with itself.
    """
    point_kind = "interactive-turn" if session.interactive else None
    session._append(batch, point_kind=point_kind)
    _mirror_stop(session, batch, staged)


def _mirror_stop(session, batch, staged) -> None:
    """Mirror one already committed stop batch's consequences.

    Split out of `_apply_stop` for `interrupt_and_send` alone: it appends
    the merged batch itself and must register the new input's handle before
    the mirror runs, because Python cannot promise the mirror never raises
    the way Rust's in-lock block can. Registering between the two halves is
    what lets a same-key retry after a mid-commit failure find the original
    handle instead of committing a second decision (see its caller).
    """
    session._apply_batch(batch)
    delegation_child.cancel_tasks(session)
    session._stop = next(change["value"] for change in batch if change["id"] == "stop")
    for item in staged:
        session._submissions[item["requestId"]]._finish(session._result_view(item["record"]))
    if session.interactive or session.kind in ("workflow", "loop"):
        session._active = None
