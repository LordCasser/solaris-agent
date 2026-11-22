/** Interactive sessions: main conversation admission, FIFO queue and turn commits. */
import { CONVERSATION_KEY, loadMessages, parseMessage } from '../core/conversation/conversation.js';
import type { ConversationMessage } from '../core/conversation/conversation.js';
import { claim, deliver } from '../core/conversation/inbox.js';
import { loadTurns, open, parseTurn, terminalTurn, turnChange } from '../core/conversation/turn.js';
import type { TurnOutcome, TurnRecord } from '../core/conversation/turn.js';
import { turnView } from '../core/surface/views.js';
import type { SubmissionResult } from '../core/surface/views.js';
import { artifactsDirOf } from '../core/tool/evidence.js';
import { originalArguments, referenceArguments } from '../core/tool/arguments.js';
import { runRecall } from './recall.js';
import { runTurn } from '../core/execution/interactive/turn.js';
import type { TurnContext } from '../core/execution/interactive/turn.js';
import type { FrozenAnswer } from '../core/execution/compaction.js';
import type { FrozenRequest } from '../core/model/request.js';
import { effectiveTools, modelTools } from '../core/tool/registry.js';
import { loadCalls } from '../core/tool/records.js';
import type { ToolChain } from '../core/tool/batch.js';
import type { ToolDefinition } from '../definitions/tool.js';
import type { ModelTool } from '../llm/types.js';
import type { InteractiveChannel } from '../definitions/interactiveChannel.js';
import type { ConfigurationValues } from '../definitions/configuration.js';
import { selectedTools, skillSources } from '../core/model/selection.js';
import { authorizeRequestRead, authorizeSourceRead, skillOutbound } from '../core/model/skillText.js';
import { ServiceError } from '../errors/serviceError.js';
import type { AttemptRecord } from '../core/model/attempt.js';
import { attemptKey } from '../records/attempt.js';
import { nextAttemptNumber } from './attempts.js';
import { remainingSharedModelCalls } from '../core/execution/treeQuota.js';
import type { Change } from '../storage/journal.js';
import type { PointKind } from '../records/timeline.js';
import { newRef } from '../util/ids.js';
import { isJsonObject } from '../util/json.js';
import { deadlineAfter, epochMs, expired, now } from '../util/time.js';
import { validSubmitter, validateInput } from './input.js';
import type { SubmitMode, Submitter } from './input.js';
import { assertAdmissionBranch, currentBranch } from './branchAdmission.js';
import { requireCurrentBranch } from './branchControl.js';
import type { Caller, DelegationState } from '../core/conversation/delegation/state.js';
import { resumableHandoff } from '../core/conversation/delegation/message.js';
import { suspendedCall } from '../core/conversation/delegation/state.js';
import { overlayMessages, PREVIEW_STAMP, stageOpenClosures, stageRunningClosures } from '../core/conversation/delegation/receipts.js';
import type { ClosureView } from '../core/conversation/delegation/receipts.js';
import { resumeAfterRestart, hasParkedChild, resumeParked, stageTurnClosures } from '../core/conversation/delegation/child.js';
import { beforeRound as delegationBeforeRound } from '../core/conversation/delegation/observe.js';
import { discardClosedTurn, completionError, completionGate, unjudgedPending } from '../core/conversation/delegation/message.js';
import { readyToFinish as delegationReadyToFinish, notify } from '../core/conversation/delegation/waitGraph.js';
import { coordinationChain } from '../core/conversation/delegation/tools.js';
import { offer } from '../core/conversation/delegation/specs.js';
import type { QueueChoice, Session, StopRecord } from './session.js';
import { stopWaitMs } from './session.js';
import { Submission } from './submission.js';
import { captureHistory, checkedMessages, messages, readContext, readHistory } from './history.js';
import type { MessagePage, MessageQuery } from './history.js';

/** Delivery state of one accepted input; the turn record owns what happened to it.

    `turnId` is set when the input leaves the queue and its turn starts: a
    queued input is not bound to a turn yet, and the turn record — not this
    record — owns the processing status. */
export type InteractiveInput = {
  requestId: string;
  content: string;
  /** Fixed at acceptance, including while queued and after promotion. */
  branchId: string;
  status: 'queued' | 'pending' | 'included' | 'discarded';
  /** The exact sample this input invalidated, retained through disposition. */
  interrupt?: { requestRef: string; attempt: number };
  /** Unbound steer waits for a main step; absence retains ordinary next-turn delivery. */
  delivery?: 'next-step' | 'claimed' | 'next-turn';
  acceptedAt: string;
  /** The resolved selection this admission fixed; later configures never move it. */
  selection?: ConfigurationValues;
  turnId?: string;
  deadlineAt?: string;
  includedAt?: string;
  discardedAt?: string;
  reason?: string;
  /** Copied at acceptance. Later queue and inclusion revisions keep this object. */
  submitter?: Submitter;
};

/** One batch under construction: its changes and the next free physical message index. */
type Draft = { changes: Change[]; nextIndex: number };

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** Parse one replayed input record; the record id must carry its own request id. */
function parseInput(requestId: string, value: unknown): InteractiveInput {
  if (!isJsonObject(value) || value.requestId !== requestId) throw corrupt();
  if (typeof value.content !== 'string' || typeof value.acceptedAt !== 'string') throw corrupt();
  if (value.branchId !== undefined && (typeof value.branchId !== 'string' || value.branchId === '')) throw corrupt();
  const status = value.status;
  if (status !== 'queued' && status !== 'pending' && status !== 'included' && status !== 'discarded') throw corrupt();
  if (status === 'pending' && !isJsonObject(value.interrupt)) throw corrupt();
  if (value.submitter !== undefined && !validSubmitter(value.submitter)) throw corrupt();
  return value as InteractiveInput;
}

function inputChange(input: InteractiveInput): Change {
  return { id: `input:${input.requestId}`, value: input };
}

/** Build the discarded record: the input was never included and has no answer. */
function discardChange(input: InteractiveInput, code: string): Change {
  return inputChange({ ...input, status: 'discarded', discardedAt: now(), reason: code });
}

/** Append one physical message to the batch and advance its index. */
function addMessage(draft: Draft, role: 'user' | 'assistant', content: string, requestId: string, turnId: string, createdAt: string,
  response?: Extract<TurnOutcome, { status: 'completed' }>['response']): void {
  const message: ConversationMessage = { index: draft.nextIndex, role, content, createdAt, requestId, turnId,
    ...(response === undefined ? {} : { responseRef: response.responseRef, blocks: structuredClone(response.blocks) }) };
  draft.nextIndex += 1;
  draft.changes.push({ id: `message:${message.index}`, value: message });
}

/** Append one turn's creation, its input inclusion and its physical input message. */
function startTurn(draft: Draft, input: InteractiveInput): void {
  const startedAt = now();
  const turn: TurnRecord = { turnId: newRef(), requestId: input.requestId, status: 'running', startedAt };
  draft.changes.push(turnChange(turn));
  draft.changes.push(inputChange({ ...input, status: 'included', turnId: turn.turnId, includedAt: startedAt }));
  addMessage(draft, 'user', input.content, input.requestId, turn.turnId, startedAt);
}

/** Append the next startable queued input; expired heads are discarded without a turn. */
function startNext(state: InteractiveSession, draft: Draft): boolean {
  for (const requestId of state.queue) {
    const input = state.inputs.get(requestId);
    if (input === undefined || input.status !== 'queued' || input.delivery === 'next-step') continue;
    if (expired(input.deadlineAt)) {
      draft.changes.push(discardChange(input, 'deadline'));
      continue;
    }
    startTurn(draft, input);
    return true;
  }
  return false;
}

/** Stage queue disposal after every host callback, without calling another one.

    Unclaimed external steer survives its branch's terminal as next-turn;
    ordinary followUp keeps the original discard/preserve choice. Same-batch
    admissions are not in state.queue yet, so they cannot be discarded here. */
function settleQueued(state: InteractiveSession, changes: Change[], branchId: string, code: string, at: string, discard: boolean): void {
  const pending = state.pendingInterrupt;
  if (pending?.branchId === branchId) changes.push(inputChange({ ...pending, status: 'discarded', discardedAt: at, reason: code }));
  for (const requestId of state.queue) {
    const input = state.inputs.get(requestId);
    if (input?.status !== 'queued') continue;
    if (input.delivery === 'next-step') {
      if (input.branchId === branchId) changes.push(inputChange({ ...input, delivery: 'next-turn' }));
    } else if (discard) {
      changes.push(inputChange({ ...input, status: 'discarded', discardedAt: at, reason: code }));
    }
  }
}

/**
 * Interactive session state: the main conversation's history, its input queue
 * and the one turn slot. Every mutation goes through a journal batch first and
 * is adopted from that batch afterwards, so cold replay and live execution
 * rebuild the same memory.
 */
export class InteractiveSession {
  readonly history: ConversationMessage[] = [];
  readonly inputs = new Map<string, InteractiveInput>();
  /** Every turn record, keyed by its own turn id. */
  readonly turns = new Map<string, TurnRecord>();
  readonly queue: string[] = [];
  /** The sole interrupt accepted for the open turn and still awaiting its boundary. */
  pendingInterrupt: InteractiveInput | undefined;
  /** The input whose turn holds the conversation's single open turn slot. */
  active: string | null = null;
  /** A restored running turn, by turn id; only an explicit recover() finalizes it. */
  private unfinished: string | null = null;
  /** The model-visible schema list; empty keeps the F4 no-tool contract.

      Replaced wholesale by `rebindTools`. A turn already driving captured
      the previous array and does not read this field again. */
  tools: readonly ModelTool[] = [];
  /** The effective tool set of a tool-enabled conversation; null when disabled. */
  private definitions: ReadonlyMap<string, ToolDefinition> | null = null;

  constructor(readonly session: Session, readonly channel: InteractiveChannel) {
    const delegation = session.delegation;
    if (channel.tools.length > 0 || delegation !== null) {
      const effective = effectiveTools(channel.tools, session.tools);
      // The main conversation is generation 0: it keeps create while depth allows.
      if (delegation !== null) for (const tool of offer(delegation.maxGeneration, 0)) effective.set(tool.name, tool);
      this.definitions = effective;
      this.tools = modelTools(effective);
    }
    delegation?.bindBoundary(changes => this.commit(changes));
  }

  /** Rebuild the effective face from the session registry after an MCP refresh.

      System tools and the delegation offer stay. A name the registry no
      longer holds drops out; the next turn's context reads the new maps. */
  rebindTools(): void {
    const delegation = this.session.delegation;
    if (this.channel.tools.length === 0 && delegation === null) return;
    const effective = effectiveTools(this.channel.tools, this.session.tools);
    if (delegation !== null) for (const tool of offer(delegation.maxGeneration, 0)) effective.set(tool.name, tool);
    this.definitions = effective;
    this.tools = modelTools(effective);
  }

  /** Rebuild this state from the replayed records; a restored running turn awaits recover(). */
  reopen(): void {
    this.history.push(...loadMessages(this.session.journal.records));
    if (this.history.length === 0) throw corrupt();
    loadCalls(this.session.journal.records);
    for (const turn of loadTurns(this.session.journal.records).values()) this.adoptTurn(turn);
    for (const [key, value] of this.session.journal.records) {
      if (key.startsWith('input:')) this.adoptInput(parseInput(key.slice('input:'.length), value));
    }
    this.validateInterrupts();
    const openTurn = this.active === null ? undefined : this.turnOf(this.active);
    if (openTurn !== undefined && openTurn.status === 'running') this.unfinished = openTurn.turnId;
    for (const requestId of this.inputs.keys()) this.session.submissions.set(requestId, new Submission(requestId));
    this.publish();
  }

  /** Latest correction of this turn, including a correction discarded at claim. */
  private lastInterrupt(turnId: string): InteractiveInput | undefined {
    return [...this.inputs.values()].findLast(input => input.turnId === turnId && input.interrupt !== undefined);
  }

  /** Recheck the binding before recovery consumes this turn's continuation. */
  recoveryAnswer(): FrozenAnswer | undefined {
    const turn = this.unfinished === null ? undefined : this.turns.get(this.unfinished);
    if (turn?.status !== 'running' || this.lastInterrupt(turn.turnId) === undefined) return undefined;
    return this.latestAnswer(turn.turnId);
  }

  /** Cross-check each control slot against its admission batch and stopped sample. */
  private validateInterrupts(): void {
    const journal = this.session.journal;
    const slots = new Set<number>();
    const inputs = new Set<string>();
    for (const [id, decision] of journal.records) {
      if (!id.startsWith('interrupt:')) continue;
      if (!isJsonObject(decision) || typeof decision.requestRef !== 'string' || typeof decision.requestId !== 'string'
        || typeof decision.attempt !== 'number' || !Number.isSafeInteger(decision.attempt) || decision.attempt < 1
        || typeof decision.index !== 'number' || id !== `interrupt:${decision.requestRef}:${decision.attempt}`) throw corrupt();
      const input = this.inputs.get(decision.requestId);
      const slot = this.history[decision.index];
      const request = journal.records.get(`request:${decision.requestRef}`);
      const attempt = journal.records.get(attemptKey(decision.requestRef, decision.attempt));
      const seq = journal.versions(id)[0]?.commitSeq;
      const birth = journal.versions(`input:${decision.requestId}`)[0];
      if (!isJsonObject(birth?.value) || birth.value.status !== 'pending' || birth.commitSeq !== seq) throw corrupt();
      if (input?.interrupt?.requestRef !== decision.requestRef || input.interrupt.attempt !== decision.attempt
        || input.turnId !== decision.turnId || input.branchId !== decision.branchId || typeof input.turnId !== 'string'
        || !isJsonObject(request) || request.result !== undefined || request.origin !== 'interactive-turn' || request.purpose !== 'answer'
        || !isJsonObject(request.owner) || request.owner.turnId !== input.turnId || request.owner.conversationKey !== CONVERSATION_KEY
        || request.owner.submissionId !== this.turns.get(input.turnId)?.requestId
        || !isJsonObject(attempt) || attempt.number !== decision.attempt || !['cancelled', 'pending'].includes(String(attempt.status))
        || slot?.role !== 'system' || slot.kind !== 'interrupt' || slot.turnId !== input.turnId || slot.requestId !== input.requestId
        || slot.content !== '本轮回答采样已被打断。' || slots.has(slot.index) || inputs.has(input.requestId)
        || journal.versions(`message:${slot.index}`)[0]?.commitSeq !== seq) throw corrupt();
      slots.add(slot.index);
      inputs.add(input.requestId);
    }
    if (this.history.some(message => message.kind === 'interrupt' && !slots.has(message.index))
      || [...this.inputs.values()].some(input => (input.status === 'pending' || input.interrupt !== undefined) && !inputs.has(input.requestId))) throw corrupt();
  }

  /** Adopt one batch that was appended for this session. */
  adoptBatch(changes: readonly Change[]): void {
    for (const change of changes) this.adopt(change.id, change.value);
  }

  /** Accept one input; identical request ids return the original handle.

      The admission batch commits before the Submission is registered, so a
      rejected write leaves no dead handle behind and a retry re-runs
      admission instead of returning an answer that can never arrive. */
  async submit(requestId: string, content: string, branchId?: string, mode: SubmitMode = 'followUp', submitter?: Submitter): Promise<Submission> {
    const existing = this.session.replaySubmit(requestId, submitter);
    if (existing !== undefined) return existing;
    validateInput(requestId, content);
    const input = this.accepted(requestId, content, branchId, submitter);
    // Admission timestamps may reenter: choose the target from the resulting open slot.
    const target = mode === 'steer' && this.openTurnOrNull() !== null ? 'next-step' : 'next-turn';
    if (target === 'next-step') input.delivery = target;
    const delivery = deliver(target, () => input, () => {
      // Admission adds no authorization; the original driver checks execution.
    }, accepted => {
      const draft: Draft = { changes: [], nextIndex: this.history.length };
      if (target === 'next-step') {
        draft.changes.push(inputChange(accepted));
      } else if (this.active !== null || startNext(this, draft)) {
        // A busy conversation, or an older queued input taking the slot, queues this one.
        draft.changes.push(inputChange(accepted));
      } else startTurn(draft, accepted);
      return { changes: draft.changes, record: accepted };
    });
    const reentrant = this.session.replaySubmit(requestId, submitter);
    if (reentrant !== undefined) return reentrant;
    assertAdmissionBranch('interactive', this.session.journal.records, delivery.record.branchId);
    this.assertQueueCapacity(delivery.changes);
    // Staging callbacks may configure: the layer this input fixes is the one
    // visible in this same synchronous segment, immediately before the append.
    this.session.stampSelection(delivery.record, delivery.changes);
    const admitted = this.session.replaySubmit(requestId, submitter);
    if (admitted !== undefined) return admitted;
    this.session.requireNoManual();
    assertAdmissionBranch('interactive', this.session.journal.records, delivery.record.branchId);
    this.commit(delivery.changes);
    const submission = new Submission(requestId);
    this.session.submissions.set(requestId, submission);
    this.publish();
    if (delivery.wakeup) this.launch();
    else if (this.session.delegation !== null) notify(this.session.delegation);
    return submission;
  }

  /** Find the newest frozen main answer in physical registration order. */
  private latestAnswer(turnId: string): FrozenAnswer | undefined {
    let latest: FrozenAnswer | undefined;
    for (const [id, record] of this.session.journal.records) {
      if (id.startsWith('request:') && isJsonObject(record) && record.origin === 'interactive-turn'
        && record.purpose === 'answer' && isJsonObject(record.owner) && record.owner.turnId === turnId
        && record.owner.conversationKey === CONVERSATION_KEY) {
        latest = { requestRef: id.slice(8), record: record as FrozenRequest };
      }
    }
    return latest;
  }

  interruptCandidate(turnId: string): InteractiveInput['interrupt'] {
    const answer = this.latestAnswer(turnId);
    if (answer === undefined || 'result' in answer.record) return undefined;
    const { requestRef } = answer;
    const records = this.session.journal.records;
    const attempt = nextAttemptNumber(records, requestRef) - 1;
    if (attempt < 1 || records.has(`interrupt:${requestRef}:${attempt}`)) return undefined;
    const pending = records.get(attemptKey(requestRef, attempt));
    return isJsonObject(pending) && pending.status === 'pending' && this.session.findAttemptObservation(requestRef, attempt)?.started
      ? { requestRef, attempt } : undefined;
  }

  submitInterrupt(requestId: string, content: string, branchId: string, turnId: string,
    entryBranch: string, captured: InteractiveInput['interrupt'], authorize: () => void): Submission {
    authorize();
    const replay = this.session.replaySubmit(requestId);
    if (replay !== undefined) return replay;
    this.session.requireNoManual();
    const input = this.accepted(requestId, content, branchId);
    const timeout = this.session.selectedInputTimeout();
    if (timeout !== undefined) input.deadlineAt = deadlineAfter(timeout);
    authorize();
    const at = now();
    const existing = this.session.replaySubmit(requestId);
    if (existing !== undefined) return existing;
    this.session.requireNoManual();
    assertAdmissionBranch('interactive', this.session.journal.records, entryBranch);
    assertAdmissionBranch('interactive', this.session.journal.records, branchId);
    const turn = this.turns.get(turnId);
    if (turn === undefined) throw new ServiceError('turn-not-found', 404);
    if (this.inputs.get(turn.requestId)?.branchId !== branchId || (this.active !== null && this.active !== turn.requestId)) {
      throw new ServiceError('turn-mismatch', 409);
    }
    const deadline = this.effectiveDeadline(turn.requestId);
    if (!open(turn) || this.session.stopAddresses(turn.requestId) || (deadline !== undefined && epochMs(at) >= epochMs(deadline))) {
      throw new ServiceError('turn-finished', 409);
    }
    const current = this.interruptCandidate(turnId);
    if (this.session.closing || turn.status !== 'running' || captured === undefined || current?.requestRef !== captured.requestRef
      || current.attempt !== captured.attempt) throw new ServiceError('no-interruptible-answer', 409);
    const { requestRef, attempt } = current;
    const observation = this.session.findAttemptObservation(requestRef, attempt)!;
    const metrics = observation.snapshot();
    const index = this.history.length;
    const pendingKey = attemptKey(requestRef, attempt);
    const pending = this.session.journal.records.get(pendingKey) as AttemptRecord;
    this.commit([
      inputChange({ ...input, status: 'pending', turnId, interrupt: current }),
      { id: `interrupt:${requestRef}:${attempt}`, value: { requestId, turnId, branchId, ...current, index } },
      { id: `message:${index}`, value: { index, role: 'system', kind: 'interrupt', content: '本轮回答采样已被打断。', requestId, turnId, createdAt: at } },
      { id: pendingKey, value: { ...pending,
        ...(Object.keys(metrics.usage).length > 0 ? { usage: metrics.usage } : {}),
        ...(metrics.finalFields.size > 0 ? { finalFields: [...metrics.finalFields] } : {}),
      } },
    ]);
    const submission = new Submission(requestId);
    this.session.submissions.set(requestId, submission);
    observation.interrupt();
    return submission;
  }

  /** Cancel the open turn, or the turn the caller named; both share the same stop batch.

      A named turn only changes how the target is resolved: it must be the turn
      one input record of this conversation is bound to, which is the
      main-conversation membership criterion the read paths already use. An
      unknown id is the same `nothing-to-cancel` a session-wide cancel raises,
      and a named turn that already closed reports its original outcome
      read-only when its original input branch matches the captured target,
      even after that branch freezes. A mutable target must still be current
      when the stop batch commits. `queue` is the caller's already-resolved
      disposal choice, so this entry never re-applies a default of its own. */
  async cancel(turnId: string | undefined, queue: QueueChoice, branchId = currentBranch(this.session.journal.records)): Promise<SubmissionResult> {
    this.session.check('cancel');
    if (turnId === undefined) {
      requireCurrentBranch(this.session.journal.records, branchId);
      return this.stop(this.turnTarget(this.openTurn().turnId, branchId), queue, branchId);
    }
    const turn = this.turnTarget(turnId, branchId);
    if (open(turn)) return this.stop(turn, queue, branchId);
    return this.closedView(turn);
  }

  /** The turn holding the conversation's single open slot; none is nothing-to-cancel. */
  private openTurn(): TurnRecord {
    const turn = this.openTurnOrNull();
    if (turn === null) throw new ServiceError('nothing-to-cancel', 409);
    return turn;
  }

  /** The open turn, or null when the conversation is idle. */
  private openTurnOrNull(): TurnRecord | null {
    const requestId = this.active;
    const turn = requestId === null ? undefined : this.turnOf(requestId);
    return turn !== undefined && open(turn) ? turn : null;
  }

  /** Resolve one named turn through the input record bound to it.

      Input records belong to this conversation alone: a child or investigation
      turn is addressed by its own conversation record and never enters this
      table, so requiring a bound input is what keeps a named cancel inside the
      main conversation. A turn id no input names, or whose original branch
      differs from the target, is `nothing-to-cancel`. */
  private turnTarget(turnId: string, branchId?: string): TurnRecord {
    const bound = [...this.inputs.values()].some(input => input.turnId === turnId && (branchId === undefined || input.branchId === branchId));
    const turn = bound ? this.turns.get(turnId) : undefined;
    if (turn === undefined) throw new ServiceError('nothing-to-cancel', 409);
    return turn;
  }

  /** The projection of a closed turn: the outcome a lost cancel reply replays.

      Only a running turn projects null, and a closed turn is never running. */
  private closedView(turn: TurnRecord): SubmissionResult {
    return turnView(turn) as SubmissionResult;
  }

  /** Stop one open turn: commit its batch, settle the driver, promote the head.

      The decision, the cancelled turn and the queue consequence are one
      commit (`stageStop` + `commitStop`), so a crash cannot leave a stop that
      dropped a queue it asked to keep. `settleStop` then waits for the
      abandoned driver within a bound and starts the next head last. */
  private async stop(turn: TurnRecord, queue: QueueChoice, branchId: string): Promise<SubmissionResult> {
    const { changes, stop } = this.stageStop(turn, queue);
    if (!this.commitStop(changes, stop, branchId)) return this.closedView(this.turns.get(turn.turnId)!);
    await this.settleStop(turn);
    return { status: 'cancelled' };
  }

  /** Admit one input and save the stop decision that interrupts the open turn.

      The admission and the decision are one `journal.append`, not two. A batch
      is one JSONL line, so "the turn was stopped but the instruction never
      entered" is a state the log cannot hold: the atomicity is the commit's,
      which is why nothing here needs to roll back, while a caller that
      committed twice would have to undo its first write on failure.

      `turnId`, `queue` and the captured branch are the caller's resolved
      parameters; the input is already authorized and validated by the entry.
      Only this branch's open main turn is a default target. An idle
      conversation, including a named closed turn, uses plain admission with
      that same branch; a new input never uses cancel's frozen-receipt exception.
      No stop record is written when there is nothing to interrupt.

      The terminal queue scan reads only previously committed inputs after
      all staging callbacks return. This admission has not entered that queue,
      so discard applies only to old followUp; unclaimed steer survives. The
      final capacity check counts both the survivors and this new input. The
      promotion after the old driver settles starts the original FIFO head. */
  async interruptAndSend(requestId: string, content: string, turnId: string | undefined, queue: QueueChoice, branchId: string): Promise<Submission> {
    const target = turnId === undefined ? this.openTurnOrNull() : this.turnTarget(turnId, branchId);
    if (target === null || !open(target) || this.inputs.get(target.requestId)?.branchId !== branchId) {
      // Nothing to interrupt: the entry degrades to the full ordinary
      // admission, so the entry gate and the admission gate each record one
      // `submit` — the fixed observable sequence of design-f12 D1.
      return this.session.submit(requestId, content, { branchId });
    }
    const admitted = this.accepted(requestId, content, branchId);
    const { changes, stop } = this.stageStop(target, queue);
    // Timestamp and host callbacks may synchronously reenter during staging.
    const existing = this.session.submissions.get(requestId);
    if (existing !== undefined) {
      this.session.check('read');
      return existing;
    }
    const batch = [inputChange(admitted), ...changes];
    // Same rule as plain admission: after every staging callback, before append.
    this.session.stampSelection(admitted, batch);
    const replay = this.session.replaySubmit(requestId);
    if (replay !== undefined) return replay;
    this.session.requireNoManual();
    if (!this.commitStop(batch, stop, branchId)) return this.submit(requestId, content, branchId);
    const submission = new Submission(requestId);
    this.session.submissions.set(requestId, submission);
    await this.settleStop(target);
    return submission;
  }

  /** Assemble one open turn's stop batch without committing it.

      Assembling and committing are separate so a caller that must put other
      facts in the same commit (`interruptAndSend` merges an admission) can
      append once instead of twice. Queue revisions are selected only in
      commitStop, after the clocks and all tool/child closure staging return. */
  private stageStop(turn: TurnRecord, queue: QueueChoice): { changes: Change[]; stop: StopRecord } {
    const stoppedAt = now();
    const stop: StopRecord = {
      status: 'cancelled',
      requestId: turn.requestId,
      requestedAt: stoppedAt,
      ...(queue === 'preserve' ? { queue } : {}),
    };
    const changes: Change[] = [{ id: 'stop', value: stop }, turnChange(terminalTurn(turn, { status: 'cancelled' }, stoppedAt))];
    this.stageClosures(changes, turn, 'cancelled');
    return { changes, stop };
  }

  /** Commit one assembled stop batch, then mirror its consequences.

      The batch is the only durable half: adopting the decision for the
      late-result guards, releasing the reopened turn slot, waking the
      delegation tree and publishing the discarded waiters all mirror facts
      already on disk. Staging may invoke a synchronous timestamp callback,
      so both cancellation and combined interruption recheck their captured
      branch here, after every staged fact and immediately before append. */
  private commitStop(changes: Change[], stop: StopRecord, expectedBranch: string): boolean {
    requireCurrentBranch(this.session.journal.records, expectedBranch);
    if (this.session.closing || (this.session.delegation?.closing ?? false)) throw new ServiceError('session-closed', 503);
    const turn = this.turnOf(stop.requestId!);
    if (turn === undefined || !open(turn)) return false;
    // No host callback remains: include reentrant admissions in both disposal
    // and the original transaction's final capacity decision before append.
    settleQueued(this, changes, expectedBranch, 'cancelled', stop.requestedAt, stop.queue !== 'preserve');
    this.assertQueueCapacity(changes);
    this.commit(changes, 'interactive-turn');
    this.session.adoptStop(stop);
    this.unfinished = null;
    if (this.session.delegation !== null) notify(this.session.delegation);
    this.publish();
    return true;
  }

  /** Wait for a stopped turn's driver, then promote the next head.

      The wait is bounded, so a provider that ignores cancellation cannot block
      the caller: its attempts are recorded as stop-unknown instead. Promotion
      stays last: settlement uses the canonical input owner before the next
      head can register attempts. */
  private async settleStop(turn: TurnRecord): Promise<void> {
    const submission = this.session.submissions.get(turn.requestId);
    if (submission !== undefined) {
      submission.abort();
      await submission.join(stopWaitMs(this.inputs.get(turn.requestId)?.deadlineAt));
      this.session.recordStopUnknown(turn.requestId);
    }
    this.resumeQueue();
  }

  /**
      The input whose restored turn still awaits recovery, with its own deadline.

      Only a running turn holds one: a settled turn's input already reached its
      terminal, and a turn whose interruption this process already settled is no
      awaiting position any more. Recovery reads this to decide whether the
      input's own committed summary is the position it must resume. */
  awaitingRecovery(): { requestId: string; deadlineAt?: string } | null {
    if (this.unfinished === null) return null;
    const turn = this.turns.get(this.unfinished);
    if (turn === undefined || turn.status !== 'running') return null;
    const input = this.inputs.get(turn.requestId);
    if (input === undefined) throw corrupt();
    return { requestId: input.requestId, ...(input.deadlineAt === undefined ? {} : { deadlineAt: input.deadlineAt }) };
  }

  /** Settlement half of recovery; returns the resume the `execute` gate rules.

      The turn interrupted inside one admitted observe(wait) re-enters that
      wait from its committed ToolCall while its original deadline is still
      live; an expired wait can no longer be honored, so it is not revived —
      it settles as the `deadline` failure below with its call closed per the
      ordinary interrupted semantics. Any other interruption point closes as
      result-unknown. Its queue consequence is the `interrupted` reading of the
      saved stop decision: a crash that lost this turn's outcome judged
      nothing, so the decision still in force — even one that named another
      input — keeps its `preserve` choice, and a crash between the decision and
      the head's promotion never turns `preserve` back into the default
      discard for followUp. Unclaimed steer always falls back in that terminal
      batch.

      The settlement only disposes of persistent facts, under every gate
      decision: the interrupted active input is deadline-checked first, so an
      expired turn closes as the `deadline` failure it had already reached
      while a live one keeps result-unknown, and the expired queued heads are
      dropped by their own `discarded/deadline` revision. It never promotes and
      never drives: the revival and the queue-head start are the resume, and
      while the resume is refused the interruption state stays as settlement
      left it (design-f12 D3). With nothing interrupted the settlement is only
      the expired heads' pure disposal — an unconditional settle action under
      every gate decision — and the caller's fallback starts the queued head
      behind the gate.

      `failure` is the code a resume that ended on its own budget failure
      already concluded with; any other interruption lands the deadline it
      reached or result-unknown. While a recovery task is still resuming this
      input's own committed summary the position belongs to that task, so this
      settlement only disposes of the expired queue heads. */
  settleRecovery(failure?: string): (() => boolean) | null {
    const turnId = this.unfinished;
    // The awaited input's own position may be a compaction a recovery task is
    // still resuming: that task owns the settlement, so this call only disposes
    // of the queue and a repeated recover() neither settles nor samples again.
    if (this.session.summaryResuming()) {
      this.discardExpiredHeads();
      return null;
    }
    // The expired heads' pure disposal is an unconditional settle-segment
    // action (design-f12 D3 priority 3): with no interrupt work of its own
    // the settlement still commits it before returning, and the caller's
    // fallback keeps owning the promotion behind the gate.
    if (turnId === null) {
      this.discardExpiredHeads();
      return null;
    }
    const turn = this.turns.get(turnId);
    if (turn === undefined || turn.status !== 'running') {
      this.unfinished = null;
      this.discardExpiredHeads();
      return () => false;
    }
    const delegation = this.session.delegation;
    const interrupt = this.lastInterrupt(turnId);
    if (interrupt?.interrupt !== undefined && failure === undefined && this.session.stopInstant(turn.requestId) === null
      && !expired(this.effectiveDeadline(turn.requestId))) {
      const oldRef = interrupt.interrupt.requestRef;
      const latest = this.latestAnswer(turnId);
      if (latest === undefined) throw corrupt();
      return () => {
        if (this.unfinished !== turnId || this.session.closing || this.turns.get(turnId)?.status !== 'running') return false;
        if (expired(this.effectiveDeadline(turn.requestId))) return this.settleRecovery('deadline')?.() ?? false;
        if (this.unfinished !== turnId || this.session.closing || this.turns.get(turnId)?.status !== 'running') return false;
        if (latest.requestRef !== oldRef) {
          const count = nextAttemptNumber(this.session.journal.records, latest.requestRef) - 1;
          const declared = this.history.some(message => message.responseRef === latest.requestRef);
          if (count > 0 && (!('result' in latest.record) || declared)) return this.settleRecovery('result-unknown')?.() ?? false;
        }
        const submission = this.session.submissions.get(turn.requestId);
        if (submission === undefined) throw corrupt();
        this.unfinished = null;
        this.settleInterrupted(oldRef);
        if (delegation !== null) resumeAfterRestart(delegation, turnId);
        submission.attach(this.drive(submission, turn.requestId, latest.requestRef === oldRef ? undefined : latest,
          turn.resumeAfterInterrupt === interrupt.requestId));
        return true;
      };
    }
    // A pending observe(wait) revives only while its original deadline is
    // still live — the same criterion `deadlineOf` bounds the wait by. An
    // expired one falls through to the settlement below, which closes it as
    // the `deadline` failure it had already reached.
    if (failure === undefined && delegation !== null && this.session.stopInstant(turn.requestId) === null && !expired(this.effectiveDeadline(turn.requestId))
      && (suspendedCall(delegation, this.mainCaller(turn)) !== undefined || resumableHandoff(delegation, this.mainCaller(turn)))) {
      return () => {
        if (this.unfinished === null) return false;
        resumeAfterRestart(delegation, turn.turnId);
        this.unfinished = null;
        this.publish();
        this.resumeTurn(turn.requestId);
        return true;
      };
    }
    // A resume that ended on its own budget failure names that code here; an
    // interrupted turn otherwise lands the deadline it reached or result-unknown.
    const code = failure ?? (expired(this.effectiveDeadline(turn.requestId)) ? 'deadline' : 'result-unknown');
    const staged = this.stageRecovery(turn, code);
    if (interrupt?.interrupt !== undefined) this.settleInterrupted(interrupt.interrupt.requestRef);
    if (this.session.closing || (delegation?.closing ?? false) || this.turns.get(turnId)?.status !== 'running') return () => false;
    const branchId = this.inputs.get(turn.requestId)!.branchId;
    requireCurrentBranch(this.session.journal.records, branchId);
    settleQueued(this, staged.changes, branchId, code, staged.finishedAt, !this.session.stopPreservesQueue(turn.requestId, 'interrupted'));
    this.commit(staged.changes, 'interactive-turn');
    this.discardExpiredHeads();
    this.unfinished = null;
    if (delegation !== null) notify(delegation);
    this.publish();
    return () => {
      this.resumeQueue();
      return true;
    };
  }

  /** Settle's expired-head disposal: the deadline fact of the surviving queue.

      Walking the FIFO the same way the later promotion will, every expired
      `next-turn` head closes as `discarded/deadline` and the scan stops at
      the first head an allowed pump would start. The revision commits on its
      own, under every gate decision (design-f12 D3 priority 3), and never
      starts a turn — promotion stays behind the `execute` gate. Recovery calls
      it directly when a running summary resume owns the awaited input. */
  discardExpiredHeads(): void {
    if (this.active !== null) return;
    const draft: Draft = { changes: [], nextIndex: this.history.length };
    for (const requestId of this.queue) {
      const input = this.inputs.get(requestId);
      if (input === undefined || input.status !== 'queued' || input.delivery === 'next-step') continue;
      if (!expired(input.deadlineAt)) break;
      draft.changes.push(discardChange(input, 'deadline'));
    }
    if (draft.changes.length === 0) return;
    this.commit(draft.changes);
    this.publish();
  }

  /** Close blocked turns that a stop or a reached deadline already owns.

      A live block stays blocked. This does not start the queue. */
  settleBlockedTurns(): void {
    for (const input of [...this.inputs.values()]) {
      const turn = this.turnOf(input.requestId);
      if (turn?.status !== 'blocked') continue;
      if (this.session.stopInstant(turn.requestId) !== null) {
        this.closeBlocked(turn, { status: 'cancelled' });
        continue;
      }
      if (expired(this.effectiveDeadline(turn.requestId))) this.closeBlocked(turn, { status: 'failed', code: 'deadline' });
    }
  }

  /** Persist the blocked checkpoint a delegated child's completion gate handed up.

      A child has no blocked state of its own, so the input that admitted it owns
      the position: the turn keeps the conversation's single open slot (the queue
      stays where it stands) and `recover` continues this same turn after the
      grant. Nothing is failed or discarded here. */
  blockTurn(requestId: string, code: string): void {
    const turn = this.turnOf(requestId);
    if (turn === undefined || turn.status !== 'running') return;
    this.commit([turnChange(terminalTurn(turn, { status: 'blocked', code }, now()))]);
    this.publish();
  }

  /** Continue each blocked turn after the execute grant. Queued inputs stay queued. */
  resumeBlockedTurns(): boolean {
    let resumed = false;
    const delegation = this.session.delegation;
    for (const input of [...this.inputs.values()]) {
      const turn = this.turnOf(input.requestId);
      if (turn?.status !== 'blocked') continue;
      const submission = this.session.submissions.get(input.requestId);
      if (submission === undefined || (submission.settling() && !submission.blocked())) continue;
      authorizeSourceRead(this.session, skillSources(input));
      const opened: TurnRecord = {
        turnId: turn.turnId,
        requestId: turn.requestId,
        status: 'running',
        startedAt: turn.startedAt,
        ...(turn.deadlineAt === undefined ? {} : { deadlineAt: turn.deadlineAt }),
        ...(turn.resumeAfterInterrupt === undefined ? {} : { resumeAfterInterrupt: turn.resumeAfterInterrupt }),
      };
      this.commit([turnChange(opened)]);
      submission.reopen();
      // The checkpoint a child's completion gate handed up has no finished
      // driver to restart: this turn's own driver is still suspended in the wait
      // for that child, so re-arming the child is the resume and a second input
      // driver beside the waiting one would judge the same turn twice.
      const parked = delegation !== null && hasParkedChild(delegation, input.requestId);
      if (delegation !== null && parked) resumeParked(delegation, input.requestId);
      if (!parked || !submission.running()) {
        const interrupt = this.lastInterrupt(turn.turnId)?.interrupt;
        const latest = interrupt === undefined ? undefined : this.latestAnswer(turn.turnId);
        const frozen = latest?.requestRef === interrupt?.requestRef ? undefined : latest;
        if (frozen !== undefined && nextAttemptNumber(this.session.journal.records, frozen.requestRef) > 1
          && (!('result' in frozen.record) || this.history.some(message => message.responseRef === frozen.requestRef))) {
          this.settle(input.requestId, { status: 'failed', code: 'result-unknown' });
        } else submission.attach(this.drive(submission, input.requestId, frozen));
      }
      resumed = true;
    }
    return resumed;
  }

  /** Replace one blocked turn with a failed or cancelled terminal. Does not promote. */
  private closeBlocked(turn: TurnRecord, outcome: { status: 'failed'; code: string } | { status: 'cancelled' }): void {
    const current = this.turnOf(turn.requestId);
    if (current === undefined || current.status !== 'blocked') return;
    const stoppedAt = this.session.stopInstant(current.requestId);
    const finishedAt = stoppedAt ?? now();
    const terminal = stoppedAt !== null ? terminalTurn(current, { status: 'cancelled' }, finishedAt) : terminalTurn(current, outcome, finishedAt);
    const draft: Draft = { changes: [turnChange(terminal)], nextIndex: this.history.length };
    const code = terminal.status === 'cancelled' ? 'cancelled' : terminal.code ?? 'deadline';
    this.stageClosures(draft.changes, current, code);
    const branchId = this.inputs.get(current.requestId)?.branchId;
    if (branchId === undefined) throw corrupt();
    requireCurrentBranch(this.session.journal.records, branchId);
    settleQueued(this, draft.changes, branchId, code, finishedAt, !this.session.stopPreservesQueue(current.requestId, 'judged'));
    this.commit(draft.changes, 'interactive-turn');
    if (this.session.delegation !== null) notify(this.session.delegation);
    this.publish();
  }

  /** Start the queued head once no open turn holds the conversation's slot.

      A closed turn no longer holds the single open slot even though its input
      keeps the delivery state that included it, so the head may start: its
      turn, the input revision binding it and its user message commit as one
      batch, then `launch()` drives it. An expired head is discarded on the way
      instead of blocking the queue — that batch holds nothing but the discard,
      so it still commits and publishes: the input it drops was answered
      `discarded`, never left waiting on a turn nobody will start. Recovery's
      fallback reaches this promotion only behind the `execute` gate
      (design-f12 D3). */
  resumeQueue(): boolean {
    if (this.active !== null) return false;
    const draft: Draft = { changes: [], nextIndex: this.history.length };
    const started = startNext(this, draft);
    if (draft.changes.length === 0) return false;
    this.commit(draft.changes);
    this.publish();
    if (started) this.launch();
    return started;
  }

  /** Return one fixed branch page; the physical history still owns append indices. */
  messages(options: MessageQuery = {}): MessagePage {
    return messages(this.session, options);
  }

  /** Judge the queue this staged admission leaves after promotion or discard.

      Run after staging callbacks: a synchronous clock callback can admit
      another input while the candidate batch is being assembled. This set
      derives only from committed queue state and this batch's input revisions. */
  private assertQueueCapacity(changes: readonly Change[]): void {
    const maximum = this.channel.limits.maxQueuedInputs;
    if (maximum === undefined) return;
    const queued = new Set(this.queue);
    for (const change of changes) {
      if (!change.id.startsWith('input:')) continue;
      const input = change.value as InteractiveInput;
      if (input.status === 'queued') queued.add(input.requestId);
      else queued.delete(input.requestId);
    }
    if (queued.size > maximum) throw new ServiceError('queue-full', 429);
  }

  /** Build the admission record; a declared timeout starts its deadline here. */
  private accepted(requestId: string, content: string, branchId = currentBranch(this.session.journal.records), submitter?: Submitter): InteractiveInput {
    // Copy before the acceptance clock: that callback can reenter and can still
    // see the caller's object, but neither can alias this record's identity.
    const frozen = submitter === undefined ? undefined : { namespace: submitter.namespace, id: submitter.id };
    const record: InteractiveInput = {
      requestId, content, branchId, status: 'queued', acceptedAt: now(),
      ...(frozen === undefined ? {} : { submitter: frozen }),
    };
    const timeout = this.channel.limits.timeoutMs;
    if (timeout !== undefined) record.deadlineAt = deadlineAfter(timeout);
    return record;
  }

  /** Append one batch, then adopt it: the journal stays the only source of truth. */
  private commit(changes: readonly Change[], pointKind?: PointKind): void {
    this.session.appendBusiness(changes, pointKind);
    this.adoptBatch(changes);
    this.session.delegation?.adopt(changes);
  }

  /** Apply one persisted change to the rebuildable state, ignoring unrelated records. */
  private adopt(id: string, value: unknown): void {
    // Only the plain physical ids belong to the main conversation: scoped
    // ids address an isolated conversation of the session's tree.
    if (/^message:\d+$/.test(id)) this.adoptMessage(parseMessage(value));
    else if (id.startsWith('input:')) this.adoptInput(parseInput(id.slice('input:'.length), value));
    else if (id.startsWith('turn:')) this.adoptTurn(parseTurn(value));
  }

  private adoptMessage(message: ConversationMessage): void {
    if (message.index !== this.history.length) throw corrupt();
    this.history.push(message);
  }

  private adoptInput(input: InteractiveInput): void {
    this.inputs.set(input.requestId, input);
    if (input.status === 'pending') {
      if (this.pendingInterrupt !== undefined && this.pendingInterrupt.requestId !== input.requestId) throw corrupt();
      this.pendingInterrupt = input;
    } else if (this.pendingInterrupt?.requestId === input.requestId) this.pendingInterrupt = undefined;
    if (input.status === 'queued') {
      if (!this.queue.includes(input.requestId)) this.queue.push(input.requestId);
    } else this.dequeue(input.requestId);
  }

  private adoptTurn(turn: TurnRecord): void {
    this.turns.set(turn.turnId, turn);
    if (open(turn)) this.active = turn.requestId;
    else if (this.active === turn.requestId) this.active = null;
  }

  /** The turn one input is bound to; a queued input is bound to none yet. */
  private turnOf(requestId: string): TurnRecord | undefined {
    const turnId = this.inputs.get(requestId)?.turnId;
    return turnId === undefined ? undefined : this.turns.get(turnId);
  }

  /** Whether this input's turn already left `running`. A queued input has none. */
  turnSettled(requestId: string): boolean {
    const turn = this.turnOf(requestId);
    return turn !== undefined && turn.status !== 'running';
  }

  /** Fail the external input by closing its turn. A settled turn is left alone. */
  failTree(requestId: string, code: string): void {
    this.settle(requestId, { status: 'failed', code });
  }

  /** The turn currently addressing the main conversation.

      The open turn of the active input when there is one, otherwise the last
      committed turn: a session that finished keeps publishing the outcome of
      the work it last did. */
  currentTurn(): TurnRecord | null {
    if (this.active !== null) return this.turnOf(this.active) ?? null;
    return [...this.turns.values()].at(-1) ?? null;
  }

  private dequeue(requestId: string): void {
    const at = this.queue.indexOf(requestId);
    if (at >= 0) this.queue.splice(at, 1);
  }

  /** Publish every settled projection to its handle; pending inputs stay unanswered. */
  private publish(): void {
    for (const [requestId, submission] of this.session.submissions) {
      const view = this.result(requestId);
      if (view !== null) submission.finish(view);
    }
  }

  /** Project one input's settled result; null while it is still queued or running. */
  private result(requestId: string): SubmissionResult | null {
    const input = this.inputs.get(requestId);
    if (input?.status === 'included') {
      const turn = this.turnOf(requestId);
      return turn === undefined ? null : turnView(turn);
    }
    if (input?.status !== 'discarded') return null;
    return { status: 'discarded', code: input.reason ?? 'discarded' };
  }

  /** Start the driving promise of the open turn once its start batch is persisted. */
  private launch(): void {
    if (this.unfinished !== null) return;
    const requestId = this.active;
    if (requestId === null) return;
    const turn = this.turnOf(requestId);
    const submission = this.session.submissions.get(requestId);
    if (turn === undefined || turn.status !== 'running' || submission === undefined) return;
    if (submission.attached()) return;
    submission.attach(this.drive(submission, requestId));
  }

  /** Start the turn an explicit recovery reopened.

      A recovery-owned summary resume still holds this handle while it settles,
      so the resumed turn attaches its own driver instead of waiting for a
      `launch` that declines attached work. The resumed drive is the only one:
      the summary task ends once this resume returned. */
  private resumeTurn(requestId: string): boolean {
    const turn = this.turnOf(requestId);
    const submission = this.session.submissions.get(requestId);
    if (turn === undefined || turn.status !== 'running' || submission === undefined) return false;
    submission.attach(this.drive(submission, requestId));
    return true;
  }

  /** Continue the interrupted turn from a replacement a compaction adopted.

      The replacement is the round frozen before the interruption, so this drive
      is the same turn on the same conversation: no turn opens, the queued
      inputs stay behind it, and its terminal is the outcome `wait()` returns.
      Suspended children are rebuilt and the other interrupted children close
      through the same restart rule an ordinary resume uses, because this turn's
      completion gate waits for them.

      The caller has already opened the position behind the `execute` gate and
      re-armed the submission; every round still rechecks that grant and the
      original deadline before its own send. */
  async continueTurn(submission: Submission, requestId: string, position?: { readonly replacement: string; readonly replacementRequest: FrozenRequest }): Promise<void> {
    const turn = this.turnOf(requestId);
    if (turn === undefined) throw corrupt();
    if (turn.status !== 'running' || this.session.inputSettled(requestId)) return;
    if (this.unfinished === turn.turnId) this.unfinished = null;
    const delegation = this.session.delegation;
    if (delegation !== null) resumeAfterRestart(delegation, turn.turnId);
    await this.drive(submission, requestId, position === undefined ? undefined : { requestRef: position.replacement, record: position.replacementRequest });
  }

  /** Reopen one blocked main turn so an explicit recall recovery can finish pairing it. */
  reopenBlockedTurn(requestId: string): boolean {
    const turn = this.turnOf(requestId);
    if (turn?.status !== 'blocked') return false;
    const submission = this.session.submissions.get(requestId);
    if (submission === undefined || (submission.settling() && !submission.blocked())) return false;
    const opened: TurnRecord = {
      turnId: turn.turnId,
      requestId: turn.requestId,
      status: 'running',
      startedAt: turn.startedAt,
      ...(turn.deadlineAt === undefined ? {} : { deadlineAt: turn.deadlineAt }),
      ...(turn.resumeAfterInterrupt === undefined ? {} : { resumeAfterInterrupt: turn.resumeAfterInterrupt }),
    };
    this.commit([turnChange(opened)]);
    submission.reopen();
    return true;
  }

  /** Blocked main turns that may still hold an unpaired resumable recall call. */
  blockedSubjects(): { readonly requestId: string; readonly deadlineAt?: string }[] {
    const subjects: { readonly requestId: string; readonly deadlineAt?: string }[] = [];
    for (const input of this.inputs.values()) {
      const turn = this.turnOf(input.requestId);
      if (turn?.status !== 'blocked') continue;
      const deadlineAt = this.effectiveDeadline(input.requestId);
      subjects.push({ requestId: input.requestId, ...(deadlineAt === undefined ? {} : { deadlineAt }) });
    }
    return subjects;
  }

  /** @internal Freeze a `purpose: 'recall'` request on the open main turn under shared quota. */
  commitRecallRequest(requestId: string, changes: readonly Change[]): boolean {
    return this.appendContext(requestId, changes);
  }

  /** @internal Record an attempt of a `purpose: 'recall'` request (including stop-unknown settlement). */
  recordRecallAttempt(requestId: string, ref: string, attempt: AttemptRecord): boolean {
    return this.recordSummaryAttempt(requestId, ref, attempt);
  }

  /** @internal Commit a recovered recall pairing batch on the open main turn. */
  commitRecallPairing(requestId: string, changes: readonly Change[]): void {
    const turn = this.turnOf(requestId);
    if (this.session.closing || (this.session.delegation?.closing ?? false) || turn?.status !== 'running') {
      throw new ServiceError('cancelled');
    }
    requireCurrentBranch(this.session.journal.records, this.inputs.get(requestId)?.branchId);
    this.commit(changes);
  }

  /** Drive one started turn to its persisted outcome.
      `resume` continues an adopted replacement as this turn's next round. */
  private async drive(submission: Submission, requestId: string, resume?: FrozenAnswer, claimed = false): Promise<void> {
    try {
      await runTurn(this.context(requestId), submission.signal, resume, claimed);
    } catch (error) {
      const code = error instanceof ServiceError ? error.code : 'internal-error';
      try {
        this.settle(requestId, code === 'authorization-unavailable' ? { status: 'blocked', code } : { status: 'failed', code });
      } catch {
        // The terminal write failed: publish the same code in memory only, so
        // the waiter is released instead of the task rejecting unhandled.
        submission.finish(code === 'authorization-unavailable' ? { status: 'blocked', code } : { status: 'failed', code });
      }
    }
  }

  /** Read the tightened original turn deadline without changing any admission fact. */
  private effectiveDeadline(requestId: string): string | undefined {
    return this.turnOf(requestId)?.deadlineAt ?? this.inputs.get(requestId)?.deadlineAt;
  }

  /** Recheck the original main owner after every synchronous host callback. */
  private liveTurn(requestId: string): TurnRecord | null {
    const turn = this.turnOf(requestId);
    if (this.session.closing || (this.session.delegation?.closing ?? false)
      || this.session.submissions.get(requestId)?.signal.aborted || this.session.stopAddresses(requestId)
      || this.active !== requestId || turn?.status !== 'running') return null;
    requireCurrentBranch(this.session.journal.records, this.inputs.get(requestId)?.branchId);
    return turn;
  }

  /** A join may yield only for valid main material or a stopped original owner. */
  private interruptCompletion(requestId: string): boolean {
    const at = epochMs(now());
    const turn = this.liveTurn(requestId);
    if (turn === null) return true;
    const deadline = this.effectiveDeadline(requestId);
    if (deadline !== undefined && epochMs(deadline) <= at) return true;
    const branchId = this.inputs.get(requestId)?.branchId;
    return this.queue.some(id => {
      const input = this.inputs.get(id);
      return input?.status === 'queued' && input.delivery === 'next-step' && input.branchId === branchId
        && (input.deadlineAt === undefined || epochMs(input.deadlineAt) > at);
    });
  }

  /** Claim all pending external steer at one paired main boundary, synchronously. */
  private claimSteer(requestId: string, includedAt = now()): boolean {
    const turn = this.liveTurn(requestId);
    if (turn === null) return false;
    const at = epochMs(includedAt);
    let deadlineAt = this.effectiveDeadline(requestId);
    if (deadlineAt !== undefined && epochMs(deadlineAt) <= at) throw new ServiceError('deadline');
    const branchId = this.inputs.get(requestId)?.branchId;
    const marks: Change[] = [];
    const draft: Draft = { changes: [], nextIndex: this.history.length };
    const pending = this.pendingInterrupt;
    if (pending === undefined && this.queue.length === 0) return false;
    if (pending !== undefined && pending.turnId !== turn.turnId) throw corrupt();
    if (pending !== undefined && (remainingSharedModelCalls(this.session.journal.records, this.inputs.get(requestId), requestId) ?? Infinity) <= 0) {
      throw new ServiceError('model-call-limit');
    }
    // Map insertion order is the input's physical birth order, even after revisions.
    for (const input of this.inputs.values()) {
      if (input !== pending && (input.status !== 'queued' || input.delivery !== 'next-step')) continue;
      if (input.branchId !== branchId) continue;
      if (input.deadlineAt !== undefined && epochMs(input.deadlineAt) <= at) {
        marks.push(inputChange({ ...input, status: 'discarded', discardedAt: includedAt, reason: 'deadline' }));
        continue;
      }
      marks.push(inputChange({ ...input, status: 'included', delivery: 'claimed', turnId: turn.turnId, includedAt }));
      addMessage(draft, 'user', input.content, input.requestId, turn.turnId, includedAt);
      if (input.deadlineAt !== undefined && (deadlineAt === undefined || epochMs(input.deadlineAt) < epochMs(deadlineAt))) deadlineAt = input.deadlineAt;
    }
    if (marks.length === 0) return false;
    const changes = claim(marks, draft.changes);
    const tightened = deadlineAt !== undefined && deadlineAt !== turn.deadlineAt && draft.changes.length > 0;
    if (tightened || pending !== undefined) {
      changes.push(turnChange({ ...turn, ...(tightened ? { deadlineAt } : {}),
        ...(pending === undefined ? {} : { resumeAfterInterrupt: pending.requestId }) }));
    }
    // Selection, physical allocation, append and adoption contain no host callback or await.
    this.commit(changes);
    if (tightened && deadlineAt !== undefined) {
      this.session.tightenTreeDeadline(requestId, deadlineAt);
    }
    this.publish();
    return draft.changes.length > 0 || pending !== undefined;
  }

  /** Main completion gate; child/workflow gates never see external input state. */
  private async readyToFinish(requestId: string): Promise<boolean> {
    if (this.claimSteer(requestId)) return false;
    const turn = this.liveTurn(requestId);
    if (turn === null) return false;
    const delegation = this.session.delegation;
    if (delegation === null) return true;
    const ready = await delegationReadyToFinish(delegation, this.mainCaller(turn), () => this.interruptCompletion(requestId));
    if (this.claimSteer(requestId)) return false;
    return ready;
  }

  /** Close only the attempt named by this durable invalidation. */
  private settleInterrupted(requestRef: string): boolean {
    const records = this.session.journal.records;
    const number = nextAttemptNumber(records, requestRef) - 1;
    if (!records.has(`interrupt:${requestRef}:${number}`)) return false;
    if (this.session.closing) return true;
    const id = attemptKey(requestRef, number);
    const finishedAt = now();
    const attempt = records.get(id);
    if (!this.session.closing && isJsonObject(attempt) && attempt.status === 'pending') {
      this.commit([{ id, value: { ...attempt, status: 'cancelled', finishedAt } }]);
    }
    return true;
  }

  /** The tool face this input fixed: a selection narrows declared ordinary tools only.

      The frozen request schemas and the dispatch face come from this one set,
      so a call for a tool the input never offered cannot execute; system tools
      on this face (`read_artifact`, coordination) are not part of a selector's
      list and therefore stay. The main face has no `end`. */
  private selectedFace(requestId: string): { tools: readonly ModelTool[]; definitions: ReadonlyMap<string, ToolDefinition> | null } {
    const names = selectedTools(this.inputs.get(requestId), 'main');
    const definitions = this.definitions;
    if (names === undefined) return { tools: this.tools, definitions };
    const allowed = new Set(names);
    const declared = new Set(this.channel.tools);
    const kept = (name: string): boolean => !declared.has(name) || allowed.has(name);
    return {
      tools: this.tools.filter(tool => kept(tool.name)),
      definitions: definitions === null ? null : new Map([...definitions].filter(([name]) => kept(name))),
    };
  }

  private context(requestId: string): TurnContext {
    const session = this.session;
    const state = this;
    const turn = this.turnOf(requestId);
    const delegation = session.delegation;
    const face = this.selectedFace(requestId);
    const context: TurnContext = {
      channel: this.channel,
      model: session.model,
      provider: session.provider,
      protocol: session.protocol,
      outbound: request => skillOutbound(session, request),
      authorizeSources: request => authorizeRequestRead(session, request),
      readSources: sources => session.sourceDecision(sources),
      skillCatalog: session.skillCatalog,
      readContext: () => readContext(session, captureHistory(session), CONVERSATION_KEY),
      settled: () => session.closing || this.turnOf(requestId)?.status !== 'running',
      appendContext: changes => this.appendContext(requestId, changes),
      recordSummaryAttempt: (ref, attempt) => this.recordSummaryAttempt(requestId, ref, attempt),
      tools: face.tools,
      toolChain: this.toolChain(requestId, turn, face.definitions),
      registry: () => session.tools,
      toolChainFor: definitions => this.toolChain(requestId, turn, definitions),
      requestId,
      selection: session.selectionFor(requestId),
      turnId: turn?.turnId ?? '',
      get deadlineAt() { return state.effectiveDeadline(requestId); },
      executeDecision: model => session.executeDecision(model),
      resolveSecret: provider => session.secretFor(provider),
      attemptObservation: (ref, number) => session.attemptObservation(ref, number),
      recordAttempt: (requestRef, attempt) => this.recordAttempt(requestId, requestRef, attempt),
      restoreCandidates: attempt => {
        if (attempt.candidates === undefined) return undefined;
        if (!Array.isArray(attempt.candidates)) throw corrupt();
        return attempt.candidates.map(call => {
          if (!isJsonObject(call) || typeof call.id !== 'string' || typeof call.name !== 'string') throw corrupt();
          const args = typeof call.argumentsMarker === 'string'
            ? originalArguments(call.argumentsMarker, artifactsDirOf(session.journal.path)) : call.arguments;
          if (typeof args !== 'string') throw corrupt();
          return { id: call.id, name: call.name, arguments: args };
        });
      },
      interrupted: (ref, number) => session.journal.records.has(`interrupt:${ref}:${number}`),
      settleInterrupted: async ref => {
        const number = nextAttemptNumber(session.journal.records, ref) - 1;
        if (!session.journal.records.has(`interrupt:${ref}:${number}`)) return false;
        const signal = session.submissions.get(requestId)!.signal;
        await session.findAttemptObservation(ref, number)?.drain(signal, stopWaitMs(this.effectiveDeadline(requestId)));
        return this.settleInterrupted(ref);
      },
      stopUnknown: () => session.recordStopUnknown(requestId),
      persistRequest: (ref, record) => {
        if (session.closing || session.submissions.get(requestId)?.signal.aborted || this.turnOf(requestId)?.status !== 'running') return false;
        return session.commitOwnedModel(requestId, [{ id: `request:${ref}`, value: record }], changes => this.commit(changes));
      },
      sessionId: session.sessionId,
      qualifyContinuation: request => {
        if (turn === undefined || this.turns.get(turn.turnId)?.resumeAfterInterrupt === undefined) return;
        const source = request.historySource;
        if (source === undefined) throw corrupt();
        readHistory(session, captureHistory(session, {
          ...(source.branchId === null ? {} : { branchId: source.branchId }),
          ...(source.head === null ? {} : { head: source.head }), untilCommit: source.untilCommit,
        }), source.conversationKey);
        authorizeRequestRead(session, request);
        session.check('execute', request.model);
        if (expired(this.effectiveDeadline(requestId))) throw new ServiceError('deadline');
      },
      historyRecords: source => captureHistory(session, {
        ...(source.branchId === null ? {} : { branchId: source.branchId }),
        ...(source.head === null ? {} : { head: source.head }),
        untilCommit: source.untilCommit,
      }).records,
      settle: outcome => this.settle(requestId, outcome),
    };
    context.beforeRound = () => {
      if (delegation !== null && turn !== undefined) {
        return delegationBeforeRound(delegation, this.mainCaller(turn)).then(() => {
          this.claimSteer(requestId);
        }, error => {
          // A close abort ends the original wait without writing.
          if (!delegation.closing) throw error;
        });
      }
      this.claimSteer(requestId);
    };
    context.readyToFinish = () => this.readyToFinish(requestId);
    return context;
  }

  /** Build the tool chain of one turn; null keeps the no-tool contract. */
  private toolChain(requestId: string, turn: TurnRecord | undefined, definitions: ReadonlyMap<string, ToolDefinition> | null = this.definitions): ToolChain | null {
    if (definitions === null) return null;
    const session = this.session;
    const state = this;
    const delegation = session.delegation;
    const chain: ToolChain = {
      trackTool: ref => session.trackTool(ref),
      definitions,
      registry: session.tools,
      maxToolCalls: this.channel.limits.maxToolCalls,
      maxConcurrentTools: this.channel.limits.maxConcurrentTools,
      get deadlineAt() { return state.effectiveDeadline(requestId); },
      dispatchOpen: () => !session.closing && this.turnOf(requestId)?.status === 'running' && !(delegation?.closing ?? false),
      artifactsDir: artifactsDirOf(session.journal.path),
      records: session.journal.records,
      turnId: turn?.turnId ?? '',
      requestId,
      messages: () => this.history,
      artifactMessages: () => checkedMessages(session, captureHistory(session), CONVERSATION_KEY),
      authorize: action => session.toolDecision(action.action, action.tool, action.sources, action.submitter),
      readSources: sources => session.sourceDecision(sources),
      recall: execution => runRecall(session, execution),
      tree: {
        admit: calls => session.admitOwnedTools(requestId, calls),
        ceiling: () => session.ownedToolCeiling(requestId),
        fail: code => session.failOwnedTree(requestId, code),
      },
      commit: changes => this.appendBatchFacts(requestId, changes),
      settle: outcome => this.settle(requestId, outcome),
      readyToFinish: () => this.readyToFinish(requestId),
      recoveryBytes: pending => session.previewRecoveryBytes(pending),
    };
    if (delegation !== null && turn !== undefined) {
      const caller = () => this.mainCaller(turn);
      chain.coordination = coordinationChain(delegation, caller());
    }
    return chain;
  }

  /** The coordination caller view of the main conversation inside one turn. */
  private mainCaller(turn: TurnRecord): Caller {
    const delegation = this.session.delegation;
    const state = this;
    const requestId = turn.requestId;
    return {
      conversationId: 'main',
      journalKey: 'conversation',
      generation: 0,
      turnId: turn.turnId,
      requestId,
      get deadlineAt() { return state.effectiveDeadline(requestId); },
      scope: undefined,
      history: () => this.history,
      live: () => this.turns.get(turn.turnId)?.status === 'running' && !(delegation?.closing ?? false),
    };
  }

  /** Commit one tool batch's produced facts, even after its turn settled.

      A call this batch already dispatched happened externally, so its record
      and receipt must persist instead of reading as if it never did: the stop
      decision settles the turn's status, not the durability of the facts the
      turn produced. Attempts and terminals keep their own guards, so only
      batch facts — the declaration, the call records and their paired
      receipts — may land late. A session close stops every write instead: it
      is not a business stop and keeps the checkpoint exactly as committed. */
  private appendBatchFacts(requestId: string, changes: readonly Change[]): void {
    if (this.session.closing || (this.session.delegation?.closing ?? false)) return;
    if (this.turnOf(requestId) === undefined) return;
    this.commit(changes);
  }

  /** Compaction facts stay with the original running turn and admitted branch. */
  private appendContext(requestId: string, changes: readonly Change[]): boolean {
    const turn = this.turnOf(requestId);
    if (this.session.closing || this.session.submissions.get(requestId)?.signal.aborted || turn?.status !== 'running') return false;
    requireCurrentBranch(this.session.journal.records, this.inputs.get(requestId)?.branchId);
    return this.session.commitOwnedModel(requestId, changes, batch => this.commit(batch));
  }

  /** A stop closes only this summary's already-registered pending attempt. */
  private recordSummaryAttempt(requestId: string, ref: string, attempt: AttemptRecord): boolean {
    if (this.session.closing) return false;
    if (attempt.status !== 'failed' || attempt.error.code !== 'stop-unknown') return this.recordAttempt(requestId, ref, attempt);
    const id = attemptKey(ref, attempt.number);
    const pending = this.session.journal.records.get(id);
    if (!isJsonObject(pending) || pending.status !== 'pending') return false;
    this.commit([{ id, value: attempt }]);
    return true;
  }

  /** Persist one attempt unless the turn already settled; a saved stop wins.

      The pending record commits before dispatch; a turn that stopped meanwhile
      reports false so the caller never sends the model call. */
  private recordAttempt(requestId: string, requestRef: string, attempt: AttemptRecord): boolean {
    if (attempt.status === 'succeeded' && this.session.closing) return false;
    if (this.session.delegation?.closing ?? false) return false;
    const turn = this.turnOf(requestId);
    if (turn === undefined || turn.status !== 'running') return false;
    const records = this.session.journal.records;
    if (records.has(`interrupt:${requestRef}:${attempt.number}`)) return false;
    if (attempt.status === 'succeeded' && attempt.toolCalls !== undefined) {
      const { toolCalls, ...body } = attempt;
      const dir = artifactsDirOf(this.session.journal.path);
      const candidates = toolCalls.map(({ id, name, arguments: args }) => {
        const stored = referenceArguments(args, dir);
        return { id, name, ...(stored === args ? { arguments: args } : { argumentsMarker: stored }) };
      });
      const saved = { ...body, candidates };
      return this.session.commitAttempt(turn.requestId, requestRef, saved, [], changes => this.commit(changes));
    }
    return this.session.commitAttempt(turn.requestId, requestRef, attempt, [], changes => this.commit(changes));
  }

  /** Commit one outcome with its message and its queue consequence in one batch.

      This is the turn ending on its own — a business failure, a completion or
      a blocked checkpoint — so its queue consequence is the `judged` reading of
      the saved decision: only a decision naming this very input covers it, and
      a turn still running cannot be the one a committed decision stopped. A
      stop decision already committed its own cancelled terminal and queue
      choice, and a turn that settled is never rewritten here. */
  private settle(requestId: string, outcome: TurnOutcome): boolean {
    while (true) {
      if (this.session.closing || (this.session.delegation?.closing ?? false)) return true;
      const finishedAt = now();
      const turn = this.turnOf(requestId);
      if (turn?.status === 'blocked') {
        // A blocked turn is not a successful completion. Settlement may still
        // close it as failed or cancelled; a plain completion must not free
        // the queue ahead of that turn.
        if (outcome.status === 'completed' && this.session.stopInstant(turn.requestId) === null) return false;
        if (outcome.status === 'failed' || outcome.status === 'cancelled' || this.session.stopInstant(turn.requestId) !== null) {
          this.closeBlocked(turn, outcome.status === 'failed' ? outcome : { status: 'cancelled' });
        }
        return true;
      }
      if (turn === undefined || turn.status !== 'running') return true;
      if (outcome.status === 'completed' && this.claimSteer(requestId, finishedAt)) return false;
      const delegation = this.session.delegation;
      if (outcome.status === 'completed' && delegation !== null) {
        // The async gate ran before this synchronous commit, and each of its
        // source reads reentered the host. Read the accepted messages, this
        // turn's own terminal, the close and the deadline again: a stop or a
        // passed deadline saved inside the callback wins over the candidate,
        // and a message accepted there defers instead of being bypassed.
        const gate = completionGate(delegation, this.mainCaller(turn));
        if (this.turnOf(requestId)?.status !== 'running' || this.session.closing || (delegation.closing ?? false)) return true;
        const deadline = this.effectiveDeadline(requestId);
        if (deadline !== undefined && expired(deadline)) throw new ServiceError('deadline');
        if (gate.consumable.length > 0 || unjudgedPending(delegation, this.mainCaller(turn), gate).length > 0) return false;
        const error = completionError(gate, 'main');
        if (error !== undefined) throw error;
      }
      const before = this.session.journal.seq;
      const draft: Draft = { changes: [], nextIndex: this.history.length };
      if (outcome.status === 'completed' && outcome.answer !== undefined) {
        addMessage(draft, 'assistant', outcome.answer, requestId, turn.turnId, finishedAt, outcome.response);
      }
      draft.changes.push(turnChange(terminalTurn(turn, outcome, finishedAt)));
      if (outcome.status === 'completed') startNext(this, draft);
      else if (outcome.status !== 'blocked') {
        const code = outcome.status === 'cancelled' ? 'cancelled' : outcome.code;
        this.stageClosures(draft.changes, turn, code);
      }
      if (outcome.status === 'completed') {
        // Staging clocks can admit steer after the async completion gate. Drop
        // this candidate and tell the same loop to continue if claim found it.
        if (this.claimSteer(requestId)) return false;
        if (this.liveTurn(requestId) === null) return true;
        // Rebuild physical indices and queued promotion after any reentrant commit.
        if (this.session.journal.seq !== before) continue;
      } else if (this.session.closing || (this.session.delegation?.closing ?? false) || this.turnOf(requestId)?.status !== 'running') return true;
      if (outcome.status !== 'completed' && outcome.status !== 'blocked') {
        const branchId = this.inputs.get(requestId)!.branchId;
        requireCurrentBranch(this.session.journal.records, branchId);
        const code = outcome.status === 'cancelled' ? 'cancelled' : outcome.code;
        settleQueued(this, draft.changes, branchId, code, finishedAt, !this.session.stopPreservesQueue(requestId, 'judged'));
      }
      this.commit(draft.changes, outcome.status === 'blocked' ? undefined : 'interactive-turn');
      if (this.session.delegation !== null) notify(this.session.delegation);
      this.publish();
      if (outcome.status === 'completed') this.launch();
      else if (outcome.status !== 'blocked') this.resumeQueue();
      return true;
    }
  }

  /** The open main turn, if this session is inside one. */
  private runningTurn(): TurnRecord | undefined {
    if (this.active === null) return undefined;
    const turn = this.turnOf(this.active);
    return turn?.status === 'running' ? turn : undefined;
  }

  /** Changes `recover()` would stage for the open turn after `pending` commits.

      A live suspended wait is revived instead of closed, so that recover
      writes nothing here. Anything else is the same turn terminal, call
      closures, discarded inbox and queue disposal `settleRecovery` commits. */
  previewRecovery(records: ReadonlyMap<string, unknown>, pending: readonly Change[]): Change[] {
    const turn = this.runningTurn();
    if (turn === undefined) return [];
    const delegation = this.session.delegation;
    const inputDeadline = this.inputs.get(turn.requestId)?.deadlineAt;
    // No input deadline: `expired(undefined)` is false and does not read the
    // clock, so a suspended wait is still revived and recover writes nothing.
    if (inputDeadline === undefined && delegation !== null && suspendedCall(delegation, this.mainCaller(turn)) !== undefined) {
      return [];
    }
    // A stored deadline is judged by the host clock. That callback can throw,
    // and the answer picks the close: a live suspended wait recovers as
    // nothing, an expired turn closes as `deadline`, and a live one closes as
    // `result-unknown`. The full close stamped `result-unknown` is at least as
    // large as the same close stamped `deadline` — the code is longer and the
    // records match — and larger than the empty revival. Counting it does not
    // read `now()`.
    const code = 'result-unknown';
    const history = overlayMessages(this.history, undefined, pending);
    const view: ClosureView = {
      records,
      history: scope => {
        if (scope === undefined) return history;
        const child = [...(delegation?.children.values() ?? [])].find(item => item.record.conversationId === scope);
        return child === undefined ? undefined : overlayMessages(child.messages, scope, pending);
      },
    };
    const staged = this.stageRecovery(turn, code, { records, history, view });
    const input = this.inputs.get(turn.requestId);
    if (input === undefined) return staged.changes;
    settleQueued(this, staged.changes, input.branchId, code, staged.finishedAt, !this.session.stopPreservesQueue(turn.requestId, 'interrupted'));
    return staged.changes;
  }

  /** Stage the turn terminal and the call closures that share its batch.

      Only the reopened session closes what a crash left unpaired. A live
      stop must not: the tool batch closes its own dispatched calls after
      the stop decision, per the committed order (05-conversations §5.5).
      `preview` supplies the journal as it will be once the dispatch commits;
      the live path reads the carriers that are already there. */
  private stageRecovery(turn: TurnRecord, code: string, preview?: { records: ReadonlyMap<string, unknown>; history: readonly ConversationMessage[]; view: ClosureView }): { changes: Change[]; finishedAt: string } {
    // The preview must not call `now()`: a hooked clock is a host callback
    // and would revoke the invocation whose recovery line is being measured.
    const finishedAt = preview === undefined ? now() : PREVIEW_STAMP;
    const changes: Change[] = [turnChange(terminalTurn(turn, { status: 'failed', code }, finishedAt))];
    const delegation = this.session.delegation;
    const history = preview?.history ?? this.history;
    const records = preview?.records ?? this.session.journal.records;
    const caller = { requestId: turn.requestId, turnId: turn.turnId };
    if (delegation === null) {
      stageRunningClosures(changes, history, records, caller, history.length, code, 'the interrupted turn never confirmed this call', preview === undefined ? undefined : PREVIEW_STAMP);
    } else if (preview === undefined) {
      this.stageClosures(changes, turn, code);
    } else {
      stageOpenClosures(changes, delegation, history, caller, code, {}, preview.view, PREVIEW_STAMP);
      discardClosedTurn(delegation, changes, this.mainCaller(turn));
      stageTurnClosures(delegation, changes, turn.turnId, code, preview.view, PREVIEW_STAMP);
    }
    return { changes, finishedAt };
  }

  /** Stage the open-call pairings and child closures of one ending turn.

      A turn that ends without completing can never deliver what it accepted,
      so its pending internal messages are marked unprocessed in this same
      terminal batch: they do not outlive the turn as work no later boundary
      may claim. */
  private stageClosures(changes: Change[], turn: TurnRecord, code: string): void {
    const delegation = this.session.delegation;
    if (delegation === null) return;
    stageOpenClosures(changes, delegation, this.history, { requestId: turn.requestId, turnId: turn.turnId }, code);
    discardClosedTurn(delegation, changes, this.mainCaller(turn));
    stageTurnClosures(delegation, changes, turn.turnId, code);
  }
}
