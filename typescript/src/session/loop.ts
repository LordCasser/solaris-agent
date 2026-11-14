/** Session-side coordination of loop rounds: admission, schedule and stop.

    A loop session owns exactly one fixed external input; every later round is
    admitted by the service at a fixed point and runs as its own workflow
    input. The schedule record lives in `records/loop.ts`, the round's work in
    `core/execution/workflow`, and this module keeps the two in one commit: a
    round terminal always carries the schedule revision it leaves behind. */
import type { LoopChannel } from '../definitions/loopChannel.js';
import { ServiceError } from '../errors/serviceError.js';
import type { RoundSchedule } from '../records/checkpoint.js';
import { WORKFLOW_KEY, initialRecord } from '../records/checkpoint.js';
import {
  LOOP_KEY,
  REQUEST_PREFIX,
  admitted,
  blocked as blockedRecord,
  checkedLoop,
  firstRecord,
  later,
  passedPoint,
  requestId as roundRequestId,
  settled as settledRecord,
  stopped as stoppedRecord,
  stoppedUnadmitted,
} from '../records/loop.js';
import type { LoopRecord, StoredLoop } from '../records/loop.js';
import type { SubmissionResult } from '../core/surface/views.js';
import { submissionView } from '../core/surface/views.js';
import type { Change } from '../storage/journal.js';
import { callLater, deadlineAfter, expired, millisecondsUntil, now } from '../util/time.js';
import type { Timer } from '../util/time.js';
import type { CancelScope, InputRecord, Session, SessionStopReceipt, TerminalInput } from './session.js';
import { FINISHED } from './status.js';
import type { Submission } from './submission.js';
import { parseInitial } from './workflow.js';
import { evaluateProgress } from './progress.js';

/** The read-only schedule section of one loop session view. */
export type LoopView = {
  status: 'running' | 'waiting' | 'stopped' | 'blocked';
  active: string | null;
  rounds: number;
  anchorAt?: string;
  intervalMs?: number;
  nextAt?: string;
  stoppedAt?: string;
  blocked?: string;
};

/** One round's accepted input record, carrying its trusted schedule facts. */
export type RoundInput = InputRecord & { scheduledAt: string; source: string; round: number };

/** The schedule revision of one journal change. */
function change(value: StoredLoop): Change {
  return { id: LOOP_KEY, value };
}

/** Whether the record is an admitted schedule rather than a pre-round stop. */
function isAdmitted(record: StoredLoop): record is LoopRecord {
  return 'anchorAt' in record;
}

/** Whether one schedule state admits no timer: running, stopped or blocked.

    A stop saved before the first round has no next point to arm. */
export function holdsNoWait(record: StoredLoop): boolean {
  if (!isAdmitted(record)) return true;
  return Boolean(record.stoppedAt) || Boolean(record.blocked) || record.active !== null;
}

/** An admitted schedule that is still waiting for its next fixed point. */
function waitsForPoint(record: StoredLoop): record is LoopRecord {
  return isAdmitted(record) && !holdsNoWait(record);
}

/** The schedule state: stopped, blocked, running, or waiting for a point. */
function scheduleStatus(record: LoopRecord): LoopView['status'] {
  if (record.stoppedAt !== undefined) return 'stopped';
  if (record.blocked !== undefined) return 'blocked';
  return record.active === null ? 'waiting' : 'running';
}

/** One round's first checkpoint: fresh progress plus its trusted schedule. */
function roundCheckpoint(channel: LoopChannel, state: unknown, record: RoundInput) {
  const schedule: RoundSchedule = { source: record.source, scheduledAt: record.scheduledAt };
  if (record.deadlineAt !== undefined) schedule.deadlineAt = record.deadlineAt;
  const checkpoint = initialRecord(state, record.round, schedule);
  if (channel.progress !== undefined) checkpoint.progress = evaluateProgress(channel, checkpoint);
  return checkpoint;
}

/** One round's accepted record; a declared timeout starts its deadline here. */
function roundInput(channel: LoopChannel, requestId: string, content: string, scheduledAt: string, acceptedAt: string, source: string, round: number): RoundInput {
  const record: RoundInput = { requestId, content, status: 'accepted', acceptedAt, scheduledAt, source, round };
  const timeout = channel.limits.timeoutMs;
  if (timeout !== undefined) record.deadlineAt = deadlineAfter(timeout);
  return record;
}

/** Stage the first external round: its input, checkpoint and schedule.

    The admission anchor, the first round's point and the parsed state are one
    committed fact, so a lost receipt replays the same round instead of
    starting a second schedule. The reserved `loop-` prefix names
    service-generated rounds and cannot be claimed by an external submit. */
export function stageFirst(channel: LoopChannel, requestId: string, content: string): { changes: Change[]; record: RoundInput; schedule: LoopRecord } {
  if (requestId.startsWith(REQUEST_PREFIX)) throw new ServiceError('invalid-request-id');
  const at = now();
  const record = roundInput(channel, requestId, content, at, at, 'external', 1);
  const changes: Change[] = [
    { id: `input:${requestId}`, value: record },
    { id: WORKFLOW_KEY, value: roundCheckpoint(channel, parseInitial(channel, content), record) },
    change(firstRecord(at, channel.intervalMs, requestId)),
  ];
  return { changes, record, schedule: firstRecord(at, channel.intervalMs, requestId) };
}

/** The state of one loop session: its schedule, its rounds and its one timer. */
export class LoopSession {
  record: StoredLoop | null = null;
  private timer: Timer | null = null;

  constructor(readonly session: Session, readonly channel: LoopChannel) {}

  /** Stage, commit and start the first external round.

      A session stop already saved, including one that lands inside `initial`,
      refuses with `loop-stopped` and does not create the round. The reserved
      prefix is refused first, so a bad id never reports that stop instead. */
  submit(requestId: string, content: string): Submission {
    if (requestId.startsWith(REQUEST_PREFIX)) throw new ServiceError('invalid-request-id');
    this.rejectStopped();
    const { changes, record, schedule } = stageFirst(this.channel, requestId, content);
    // A session stop that committed inside initial won the race: this batch
    // is still only staged, so discarding it leaves the first round uncreated.
    this.rejectStopped();
    const existing = this.session.submissions.get(requestId);
    if (existing !== undefined) {
      this.session.check('read');
      return existing;
    }
    if (this.session.submissions.size > 0) throw new ServiceError('input-limit', 409);
    // `initial` may configure: the first round fixes the layer it leaves.
    this.session.stampSelection(record, changes);
    this.session.admitChanges(changes, record);
    this.apply(schedule);
    const submission = this.session.registerSubmission(requestId);
    this.session.launchWorkflowRound(submission, record, changes);
    return submission;
  }

  /** Adopt the replayed schedule; a malformed one is session corruption. */
  restore(value: unknown): void {
    this.record = value === undefined ? null : checkedLoop(value);
  }

  /** Mirror one committed schedule and re-derive the one in-process timer.

      The schedule is the timer's only source of truth: a running, stopped or
      blocked schedule admits no timer, a waiting one arms exactly the next
      point. A `false` rearm only mirrors: the recovery settlement commits
      its terminal batch under every gate decision, so its timer belongs to
      the gated resume (design-f12 D3). */
  apply(value: StoredLoop, rearm = true): void {
    this.record = value;
    if (rearm) this.rearm();
  }

  /** The schedule revision that belongs in one round's terminal batch.

      A finished round clears the active marker and moves the next point past
      the instant it ended; a blocked round keeps its checkpoint and stops the
      schedule until a host decision. Another round's terminal is not this
      schedule's fact. A `current-turn` cancel reaches this very revision: that
      round ends and the schedule stays armed for its next fixed point. */
  terminalChanges(terminal: TerminalInput, at?: string): Change[] {
    const record = this.record;
    if (record === null || !isAdmitted(record) || record.active !== terminal.requestId) return [];
    if (record.stoppedAt !== undefined) return [];
    if (terminal.status === 'blocked') return [change(blockedRecord(record, terminal.code))];
    if (FINISHED.includes(terminal.status)) return [change(settledRecord(record, at ?? now()))];
    return [];
  }

  /** The schedule revision that ends future triggers exactly once. */
  stopChanges(): Change[] {
    const record = this.record;
    if (record === null || !isAdmitted(record) || record.stoppedAt !== undefined) return [];
    return [change(stoppedRecord(record, now()))];
  }

  /** Refuse a new round once a session stop has been saved. */
  private rejectStopped(): void {
    const record = this.record;
    if (record !== null && record.stoppedAt !== undefined) throw new ServiceError('loop-stopped', 409);
  }

  /** Persist a session stop that precedes the first round, and drop timers.

      The saved record is only `{stoppedAt, rounds:0}`: no anchor and no input.
      Repeating it does not append again. A schedule that already exists keeps
      the ordinary stop revision instead of being replaced by that empty shape. */
  private commitUnadmittedStop(): void {
    const record = this.record;
    if (record === null) {
      this.session.commitBatch([change(stoppedUnadmitted(now()))]);
      return;
    }
    if (record.stoppedAt !== undefined) {
      this.cancelTimer();
      return;
    }
    const batch = this.stopChanges();
    if (batch.length > 0) this.session.commitBatch(batch);
    else this.cancelTimer();
  }

  /** The round that still holds the schedule, if any. */
  unfinished(): InputRecord | null {
    for (const record of this.session.inputs.values()) {
      if (!FINISHED.includes(record.status)) return record;
    }
    return null;
  }

  /** Project the persisted schedule: its state, round count and next point. */
  view(): LoopView | null {
    const record = this.record;
    if (record === null) return null;
    if (!isAdmitted(record)) {
      return { status: 'stopped', active: null, rounds: 0, stoppedAt: record.stoppedAt };
    }
    const section: LoopView = {
      status: scheduleStatus(record),
      active: record.active,
      rounds: record.rounds,
      anchorAt: record.anchorAt,
      intervalMs: record.intervalMs,
      nextAt: record.nextAt,
    };
    if (record.stoppedAt !== undefined) section.stoppedAt = record.stoppedAt;
    if (record.blocked !== undefined) section.blocked = record.blocked;
    return section;
  }

  /** Drop the armed timer; an already fired one has released itself. */
  cancelTimer(): void {
    const timer = this.timer;
    this.timer = null;
    if (timer !== null) timer.cancel();
  }

  /** Mirror the schedule revision of one committed batch; other ids are not ours. */
  adoptSchedule(changes: readonly Change[], rearm = true): void {
    for (const change of changes) {
      if (change.id === LOOP_KEY) this.apply(change.value as StoredLoop, rearm);
    }
  }

  /** Stop a waiting loop, or refuse when only future triggers remain.

      An active round is a different cancel (the session ends it together with
      the schedule), so this returns null and the caller takes that path. A
      waiting schedule owns nothing but its triggers, so only `session` scope
      has something to stop here and reports the latest round. Before the
      first admission that same scope still persists the stop — `{stoppedAt,
      rounds:0}`, no input or anchor — and returns the session receipt.
      `current-turn` asks to finish a round and there is none, which is the
      same `nothing-to-cancel` an interactive conversation raises when no turn
      is open, and that refusal writes nothing. */
  waitingStop(scope: CancelScope): SubmissionResult | SessionStopReceipt | null {
    if (this.unfinished() !== null) return null;
    const latest = this.session.inputRecord;
    if (latest === null) {
      if (scope !== 'session') throw new ServiceError('nothing-to-cancel', 409);
      this.commitUnadmittedStop();
      return { sessionId: this.session.sessionId, status: 'stopped', cancelRequested: true };
    }
    if (scope !== 'session') throw new ServiceError('nothing-to-cancel', 409);
    this.session.commitBatch(this.stopChanges());
    return submissionView(latest);
  }

  /** Settlement half of loop recovery; returns the gated resume (design-f12 D3).

      The interrupted round's saved-decision closures run through the session's
      workflow settlement whatever the resume gate decides, and its terminal
      batch adopts the schedule revision without arming the timer; re-deriving
      the next fixed point and re-arming the timer is the resume the `execute`
      gate rules, so the returned closure re-arms once the gate allows —
      covering the settled round whose only remaining business is the waiting
      schedule (a round still holding the schedule installs nothing here). */
  settleRecovery(): (() => boolean) | null {
    const workflow = this.session.workflow;
    const resumeRound = workflow === null ? null : this.session.settleWorkflow(workflow);
    if (resumeRound === null) {
      const record = this.record;
      return record === null ? null : () => this.resumeWait(record);
    }
    return () => {
      const resumed = resumeRound();
      this.rearm();
      return resumed;
    };
  }

  /** Derive the one in-process timer from the persisted schedule. */
  private rearm(): void {
    this.cancelTimer();
    const record = this.record;
    if (record === null || !waitsForPoint(record)) return;
    this.timer = callLater(millisecondsUntil(record.nextAt), () => this.fire());
  }

  /** Timer callback: admit the most recent due point, or save the blocker.

      A wake that crossed several points takes only the latest one, and a wake
      that arrives early re-arms instead of admitting. A failed admission saves
      the reason and ends the schedule instead of retrying in the callback. */
  private fire(): void {
    this.timer = null;
    const record = this.record;
    try {
      this.admitDueRound();
    } catch (error) {
      // A staging callback may have committed a stop or another round.
      if (record !== null && this.record === record && !holdsNoWait(record) && !this.session.closing) {
        this.block(error instanceof ServiceError ? error.code : 'internal-error');
      }
    }
  }

  /** Admit one round for the point that is due and start driving it. */
  private admitDueRound(): void {
    const record = this.record;
    if (record === null || !waitsForPoint(record)) return;
    if (!expired(record.nextAt)) {
      this.rearm();
      return;
    }
    const at = later(record.nextAt, passedPoint(record.anchorAt, record.intervalMs, now()));
    this.startRound(at, record);
  }

  /** Commit and start one scheduled round over the fixed input.

      The round re-parses the admitted content, so its state starts empty: no
      saved phase, cached request or investigation of an earlier round is
      reachable from it, and its conversations are scoped to its own ordinal. */
  private startRound(at: string, record: LoopRecord): void {
    const fixed = this.session.inputs.get(record.first);
    if (fixed === undefined) throw new ServiceError('corrupt-session', 503);
    this.session.check('execute');
    const state = parseInitial(this.channel, fixed.content);
    const requestId = roundRequestId(at);
    const admittedRound = roundInput(this.channel, requestId, fixed.content, at, now(), 'schedule', record.rounds + 1);
    const changes: Change[] = [
      { id: `input:${requestId}`, value: admittedRound },
      { id: WORKFLOW_KEY, value: roundCheckpoint(this.channel, state, admittedRound) },
      change(admitted(record, requestId, at)),
    ];
    if (this.record !== record || holdsNoWait(record) || this.session.closing) throw new ServiceError('invalid-workflow-call');
    // A later round is a new input of its own: it fixes the layer in force now.
    this.session.stampSelection(admittedRound, changes);
    this.session.admitChanges(changes, admittedRound);
    this.adoptSchedule(changes);
    const submission = this.session.registerSubmission(requestId);
    this.session.launchWorkflowRound(submission, admittedRound, changes);
  }

  /** Persist the scheduling stop reason; a timer never retries by itself. */
  private block(code: string): void {
    const record = this.record;
    if (record === null || !isAdmitted(record) || record.blocked === code || record.stoppedAt !== undefined) return;
    try {
      this.session.commitBatch([change(blockedRecord(record, code))]);
    } catch {
      // The schedule write itself failed: keep the committed position and
      // drop the timer instead of retrying in a callback.
      this.cancelTimer();
    }
  }

  /** Skip every point that passed while offline; only a future one is kept. */
  private resumeWait(record: StoredLoop): boolean {
    if (!waitsForPoint(record)) {
      this.rearm();
      return false;
    }
    const awaited = settledRecord(record, now());
    if (awaited.nextAt === record.nextAt) {
      this.rearm();
      return false;
    }
    this.session.commitBatch([change(awaited)]);
    return true;
  }
}