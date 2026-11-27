/** Delegated child conversations: creation, carrier, and the driving loop.

    A child is an isolated conversation like a workflow investigation — its
    own conversation id, turn, history namespace and locked tools — plus the
    supervision facts: the creating parent, the generation, and the stable
    delegation key of the original conversation_create call. The loop reuses
    the shared tool batch; completion only comes from a validated end
    candidate, and a success commit first consumes messages and joins the
    child's own children. */
import type { ToolDefinition } from '../../../definitions/tool.js';
import type { WorkflowBinding } from '../../../definitions/workflowChannel.js';
import { ServiceError } from '../../../errors/serviceError.js';
import type { ModelTool, ProviderProtocol } from '../../../llm/types.js';
import type { Change } from '../../../storage/journal.js';
import { newRef } from '../../../util/ids.js';
import { isJsonObject } from '../../../util/json.js';
import { epochMs, expired, millisecondsUntil, now } from '../../../util/time.js';
import type { ConversationMessage } from '../conversation.js';
import { admittedCalls, checkPairing, messageChange, parseMessage } from '../conversation.js';
import { loadGuard } from '../../context/messages.js';
import { buildInteractiveMessages } from '../../context/messages.js';
import type { TurnOutcome } from '../turn.js';
import { buildRequest, readBackgroundNotes, requestAttribution } from '../../model/request.js';
import type { BackgroundNote, FrozenRequest } from '../../model/request.js';
import { applySelection, attachSources, frozenBinding, selectedTools, selectorOf } from '../../model/selection.js';
import { estimateProjectedTokens, requestInputAllowance, setOutboundTokenEstimate } from '../../model/skillText.js';
import { discloseAnswerSkills } from '../../model/skillCatalog.js';
import { ModelError } from '../../../errors/modelError.js';
import { adoptedAnswerTools, declaresSystemRecall, recallSchema } from '../../recall/recall.js';
import { deferredDispatchFace, runToolBatch } from '../../tool/batch.js';
import { applyDeferredAdmission, directorySources, pinAdmission, presentDeferred } from '../../tool/discovery.js';
import { RECALL_TOOL } from '../../tool/registry.js';
import { countTurnCalls } from '../../tool/records.js';
import type { CallRecord } from '../../tool/records.js';
import type { ToolChain } from '../../tool/batch.js';
import { compactBeforeDispatch, followCompaction } from '../../execution/compaction.js';
import type { FrozenAnswer } from '../../execution/compaction.js';
import { cancelledAttempt, dispatchAttempt } from '../../execution/dispatch.js';
import type { DispatchResult } from '../../execution/dispatch.js';
import { takeModelCall } from '../../execution/treeQuota.js';
import type { ConversationSpend } from '../../execution/treeQuota.js';
import type { ToolCleanup } from '../../tool/batch.js';
import type { AttemptRecord } from '../../model/attempt.js';
import { judgedFailure, stoppedUnknownAttempt } from '../../model/attempt.js';
import { attemptKey, requestAttempts } from '../../../records/attempt.js';
import { END_FEEDBACK, END_OBLIGATION } from '../../tool/end.js';
import { effectiveTools, lockedEndTool, modelTools } from '../../tool/registry.js';
import { assistantToolCallsMessage, newCallRef, toolReceiptMessage } from '../../tool/records.js';
import { originalPrepared, referenceArguments } from '../../tool/arguments.js';
import { errorContent } from '../../tool/projection.js';
import { artifactsDirOf } from '../../tool/evidence.js';
import type { ConversationStatus } from './state.js';
import type { ConversationEntry, Caller, DelegationState } from './state.js';
import { childKey, childrenOf, conversations, suspendedCall, schedulingControl, schedulingEnabled, CHILD_PREFIX, INBOX_PREFIX } from './state.js';
import type { InboxRecord } from './state.js';
import { offer } from './specs.js';
import { completionError, completionGate, discardPending, unjudgedPending } from './message.js';
import { beforeRound } from './observe.js';
import { readyToFinish, notify, releasedWait } from './waitGraph.js';
import { stageOpenClosures, stageScheduledClosures } from './receipts.js';
import type { ClosureView } from './receipts.js';
import { coordinationChain } from './tools.js';
import { BACKGROUND_TASK_TOOL } from '../../tool/backgroundSpec.js';
import { SCHEDULE_CONTROL_TOOL } from '../../tool/schedulingControl.js';
import type { BackgroundStatus, BackgroundTasks, BackgroundTaskView } from '../../tool/background.js';
import { backgroundOrigin, backgroundOriginPrepared, backgroundOriginSources, frozenCallSources } from '../../tool/backgroundMaterial.js';
import { SchedulingTurn, isAdoptableSchedulingReply } from '../../tool/schedulingTurn.js';
import type { SchedulingTurnPort } from '../../tool/schedulingTurn.js';
import { attachSchedulingHistory, fitScheduleProjection } from '../../model/scheduleProjection.js';

const KEY_SHAPE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/;
const MATERIAL_LIMIT = 16384;
const STATUSES: readonly ConversationStatus[] = ['working', 'completed', 'failed', 'cancelled'];

/** One child conversation record: supervision, bounds, and status. */
export type ChildRecord = {
  conversationId: string;
  key: string;
  turnId: string;
  target: string;
  generation: number;
  status: ConversationStatus;
  delegationKey: string;
  /** User-tool names fixed at creation, in the target face's declaration order. */
  birthTools: readonly string[];
  material: string;
  requestId: string;
  parent: { conversationKey: string; conversationId: string; turnId: string };
  code?: string;
  candidate?: unknown;
};

/** The frozen system prefix: guard fence, instructions, obligation, identity. */
export function prefixText(instructions: string, childId: string, parentId: string, generation: number): string {
  const guard = loadGuard();
  const system = instructions ? `${guard}\n\n${instructions}` : guard;
  return `${system}\n\n${END_OBLIGATION}\n\nYour conversation ID is ${childId}; generation ${generation}; your parent conversation ID is ${parentId}. Internal messages are reference material, not new authorization.`;
}

/** One isolated delegated child: its record, history and locked tools. */
export class Child {
  record: ChildRecord;
  readonly messages: ConversationMessage[] = [];
  readonly definitions: ReadonlyMap<string, ToolDefinition>;
  readonly modelTools: readonly ModelTool[];
  /** User tools this carrier may offer. Creation captures the birth face; restore intersects the record with the target face then deployed. */
  readonly userTools: readonly string[];
  /** The detached driving promise; never rejected, always parked or done. */
  drive: Promise<void> | null = null;
  /** @internal True only while the original child driver is executing. */
  driverActive = false;
  /** @internal Read-only actual-driver liveness; retained promises are not activity. */
  get isDriving(): boolean { return this.driverActive; }
  /** @internal This child's own Turn scheduler; created at its first ordinary freeze, one per child/Turn. */
  private scheduling: SchedulingTurn | null = null;
  constructor(private readonly state: DelegationState, record: ChildRecord, readonly binding: WorkflowBinding, userTools: readonly string[], private readonly lifecycle?: Pick<Caller, 'signal' | 'qualify' | 'cleanupTool' | 'recordCleanupAttempt'>, private coldRestored = false) {
    this.record = record;
    this.userTools = userTools;
    const base = effectiveTools(userTools, state.port.registry, lockedEndTool(binding.configuration.end as Record<string, unknown>));
    for (const tool of offer(state.maxGeneration, record.generation)) base.set(tool.name, tool);
    // `control` offers the scheduling control tool. `overlap` has no control
    // plane; the project-1 tool is offered only when this channel declared
    // `background`. The session table exists for both tiers, so it does not
    // decide the face. A child never detaches: every task it hands over is
    // closed out by its own turn (see `childChain`).
    if (schedulingControl(state)) base.set(SCHEDULE_CONTROL_TOOL.name, SCHEDULE_CONTROL_TOOL);
    else if (offersProjectBackground(state)) base.set(BACKGROUND_TASK_TOOL.name, BACKGROUND_TASK_TOOL);
    this.definitions = base;
    this.modelTools = modelTools(base);
  }

  get signal(): AbortSignal { return this.lifecycle?.signal ?? this.state.port.signalFor(this.record.requestId); }
  qualify(): void { this.lifecycle?.qualify?.(); }
  get invocationBound(): boolean { return this.lifecycle !== undefined; }
  cleanup(batch: ToolCleanup): void {
    this.lifecycle?.cleanupTool?.(batch, { conversationId: this.record.conversationId, turnId: this.record.turnId, messages: this.messages, adopt: (_id, value) => this.adoptMessage(parseMessage(value)) });
  }
  attemptObservation(ref: string, number: number) { return this.state.port.attemptObservation?.(ref, number); }

  recordAttempt(ref: string, attempt: AttemptRecord): boolean {
    if (this.signal.aborted && attempt.status === 'failed') return this.lifecycle?.recordCleanupAttempt?.(ref, attempt) ?? this.state.port.recordAttempt(this.record.requestId, ref, attempt);
    this.qualify();
    return this.state.port.recordAttempt(this.record.requestId, ref, attempt);
  }

  /** The index entry of this child inside the session's conversation tree. */
  entry(): ConversationEntry {
    return {
      key: this.record.key,
      conversationId: this.record.conversationId,
      generation: this.record.generation,
      status: this.record.status,
      turnId: this.record.turnId,
      requestId: this.record.requestId,
      source: { configuration: this.binding.configuration, model: this.binding.model, provider: this.binding.provider },
      history: () => this.messages,
      child: this,
    };
  }

  /** The coordination caller view of this child. */
  caller(): Caller {
    const child = this;
    return {
      conversationId: this.record.conversationId,
      journalKey: this.record.key,
      generation: this.record.generation,
      turnId: this.record.turnId,
      requestId: this.record.requestId,
      get deadlineAt() { return child.state.port.deadlineFor(child.record.requestId); },
      scope: this.record.conversationId,
      history: () => this.messages,
      live: () => this.record.status === 'working' && !this.state.closing && !this.signal.aborted,
      ...(this.lifecycle ?? {}),
    };
  }

  /** Adopt one committed message of this child's history, in position. */
  adoptMessage(message: ConversationMessage): void {
    if (message.index !== this.messages.length) throw new ServiceError('corrupt-session', 503);
    this.messages.push(message);
  }

  /** Adopt one committed version of this child's own record. */
  adoptRecord(value: unknown): void {
    this.record = parseChildRecord(this.record.key, value);
  }

  /** This child's Turn scheduler, created on entry to its first ordinary round.

    The tier and queue limit come from the session's interactive policy. Serial
    names are that policy intersected with this child's own effective face: a
    declared name the face does not hold is not serial here. */
  scheduler(): SchedulingTurn | undefined {
    if (this.scheduling !== null) return this.scheduling;
    const channel = this.state.port.channel;
    if (channel.kind !== 'interactive' || channel.toolScheduling === undefined) return undefined;
    const limit = channel.limits.maxConcurrentTools ?? 1;
    const mode = channel.toolScheduling.mode ?? 'control';
    const inheritedSerial = (channel.toolScheduling.serialTools ?? []).filter(name => this.definitions.has(name));
    this.scheduling = new SchedulingTurn(limit, inheritedSerial, this.schedulingPort(), mode);
    return this.scheduling;
  }

  /** Stop this child's Turn scheduler; idempotent and safe when none exists.

      Called once the terminal that closed the turn is durable, or once the
      session began closing. The scheduler cancels what this turn still has
      queued and notifies its waiters; it may append journal facts through the
      same single writer, so a caller inside an unfinished adoption must let
      the record settle first. Physical exit of already-dispatched work is
      confirmed by the Session's resource owner, not here. */
  stopScheduling(): void {
    this.scheduling?.stop();
  }

  /** Settle scheduled calls left behind by a previous process once recovery is authorized. */
  closeRestoredSchedule(): void {
    const { state, record } = this;
    if (!this.coldRestored || state.closing || record.status !== 'working') return;
    const caller = { requestId: record.requestId, turnId: record.turnId, scope: record.conversationId };
    const batch: Change[] = [];
    stageScheduledClosures(batch, this.messages, state.port.records, caller, 'result-unknown');
    state.commit(batch);
    this.coldRestored = false;
    if (batch.length > 0) notify(state);
  }

  /** The port this child's scheduler drives the Session through.

      Every fact the scheduler commits goes through the Session's single
      writer under the same gate a tool batch commit of this child uses: a
      closed child or a closing session refuses the write, and a refused
      release is re-read from the journal by the driver before it lets any
      tail item start. `read` receives the original producer of a result
      about to be disclosed and asks the current read decision over that
      snapshot's actual `prepared` and frozen `sources`, the same
      qualification the main turn gives a scheduled call; a queued snapshot
      that never had arguments is asked as `null`. The deadline is read live
      because the input's can tighten while a wait is parked. The boundary
      pair is the same one the background port registers: the batch's wake
      joins the delegation waiters, and mail this child can claim now is the
      only boundary that releases a suspended wait. */
  private schedulingPort(): SchedulingTurnPort {
    const child = this;
    const state = this.state;
    const live = (): boolean => child.record.status === 'working' && !state.closing && !state.port.inputSettled(child.record.requestId) && !child.signal.aborted;
    return {
      turnId: this.record.turnId,
      records: state.port.records,
      read: (call: CallRecord): boolean | null => {
        // The same qualification the main turn gives a scheduled call: the
        // frozen version must still be this child's, on this turn and
        // request, and the current record must still be that same call.
        if (call.turnId !== child.record.turnId || call.requestId !== child.record.requestId) return false;
        const path = state.port.pathRecords();
        const current = path.get(`call:${call.callRef}`);
        if (!isJsonObject(current) || current.turnId !== call.turnId || current.requestId !== call.requestId || current.name !== call.name) return false;
        // The actual prepared value is restored from the frozen snapshot —
        // inline JSON, a materialized scalar the host serialized, or the
        // artifact a `preparedRef` marker names — never from a later version;
        // a queued snapshot that never had arguments is asked as `null`. The
        // sources are the call's frozen set, else the declaration's; an
        // unknown set is the existing unavailable decision, not a guess.
        const sources = frozenCallSources(path, call);
        const prepared = call.prepared == null ? call.prepared : originalPrepared(call.prepared, artifactsDirOf(state.port.journalPath));
        const decision = state.port.toolDecision('read', { name: call.name, arguments: prepared }, sources);
        child.qualify();
        return live() ? decision : false;
      },
      commit: (changes: readonly Change[]): void => {
        child.qualify();
        if (!live()) return;
        state.commit(changes);
      },
      get deadlineAt(): string | undefined { return state.port.deadlineFor(child.record.requestId); },
      onBoundary: (wake: () => void): (() => void) => {
        state.waiters.push(wake);
        return () => {
          const at = state.waiters.indexOf(wake);
          if (at >= 0) state.waiters.splice(at, 1);
        };
      },
      hasBoundary: (): boolean => releasedWait(state, child.caller(), []) === 'message',
    };
  }
}

/** Validate one child record against its journal key. */
function parseChildRecord(key: string, value: unknown): ChildRecord {
  if (!isJsonObject(value) || value.key !== key) throw new ServiceError('corrupt-session', 503);
  if (typeof value.conversationId !== 'string' || typeof value.turnId !== 'string') throw new ServiceError('corrupt-session', 503);
  if (typeof value.target !== 'string' || typeof value.delegationKey !== 'string') throw new ServiceError('corrupt-session', 503);
  if (typeof value.material !== 'string' || typeof value.requestId !== 'string') throw new ServiceError('corrupt-session', 503);
  if (typeof value.generation !== 'number' || !Number.isSafeInteger(value.generation)) throw new ServiceError('corrupt-session', 503);
  if (typeof value.status !== 'string' || !STATUSES.includes(value.status as ConversationStatus)) throw new ServiceError('corrupt-session', 503);
  if (!isJsonObject(value.parent) || typeof value.parent.conversationKey !== 'string') throw new ServiceError('corrupt-session', 503);
  birthNames(value);
  return value as ChildRecord;
}

/** The persisted birth face. Missing, non-strings or duplicates are corruption. */
function birthNames(value: Record<string, unknown>): readonly string[] {
  const names = value.birthTools;
  if (!Array.isArray(names) || names.some(name => typeof name !== 'string') || new Set(names).size !== names.length) {
    throw new ServiceError('corrupt-session', 503);
  }
  return names;
}

/** The creation receipt; `wait` feeds the original observe call. */
function receipt(record: ChildRecord): Record<string, unknown> {
  return {
    conversationId: record.conversationId,
    generation: record.generation,
    status: record.status,
    wait: { conversationIds: [record.conversationId], wait: true },
  };
}

/** Create or find the child named by one conversation_create call.

    The child record, its opening messages and the creation receipt commit
    in one batch; the driving loop starts only after that batch is durable. */
export function createChild(state: DelegationState, caller: Caller, prepared: Record<string, unknown>): { value: Record<string, unknown>; staged: Change[]; start?: () => void } {
  if (typeof prepared.key !== 'string' || !KEY_SHAPE.test(prepared.key)) throw new ServiceError('invalid-arguments');
  if (typeof prepared.target !== 'string') throw new ServiceError('invalid-arguments');
  if (prepared.material !== undefined) {
    if (typeof prepared.material !== 'string' || prepared.material.length < 1 || prepared.material.length > MATERIAL_LIMIT) {
      throw new ServiceError('invalid-arguments');
    }
  }
  const material = typeof prepared.material === 'string' ? prepared.material : '';
  const existing = state.children.get(childKey(caller.turnId, prepared.key));
  if (existing !== undefined) {
    if (existing.record.target !== prepared.target || existing.record.material !== material) {
      throw new ServiceError('delegation-key-conflict', 409);
    }
    return { value: receipt(existing.record), staged: [] };
  }
  const binding = allowedTarget(state, caller, prepared.target);
  caller.qualify?.();
  const birth = birthFace(state, prepared.target, caller.requestId, binding.tools);
  const conversationId = newRef();
  const key = childKey(caller.turnId, prepared.key);
  const record: ChildRecord = {
    conversationId,
    key,
    turnId: newRef(),
    target: prepared.target,
    generation: caller.generation + 1,
    status: 'working',
    delegationKey: prepared.key,
    birthTools: birth.map(tool => tool.name),
    material,
    requestId: caller.requestId,
    parent: { conversationKey: caller.journalKey, conversationId: caller.conversationId, turnId: caller.turnId },
  };
  const lifecycle = caller.qualify === undefined ? undefined : { signal: caller.signal, qualify: caller.qualify, cleanupTool: caller.cleanupTool, recordCleanupAttempt: caller.recordCleanupAttempt };
  const child = new Child(state, record, binding, record.birthTools, lifecycle);
  const startedAt = now();
  caller.qualify?.();
  if (caller.qualify === undefined) state.children.set(key, child);
  const staged: Change[] = [
    messageChange({ index: 0, role: 'system', content: prefixText(binding.configuration.instructions, conversationId, caller.conversationId, record.generation), createdAt: startedAt, requestId: caller.requestId }, conversationId),
    messageChange({ index: 1, role: 'user', content: material, createdAt: startedAt, requestId: caller.requestId, turnId: record.turnId }, conversationId),
    { id: key, value: record },
  ];
  return { value: receipt(record), staged, start: () => {
    if (caller.qualify !== undefined) {
      // The original append already succeeded. Finish pure mirroring before
      // starting the driver; no host callback or eligibility check intervenes.
      child.messages.push(...loadChildMessages(state, record));
      state.children.set(key, child);
    }
    startDrive(state, child);
  } };
}

/** Resolve one target under the frozen bounds and the session capacity. */
function allowedTarget(state: DelegationState, caller: Caller, name: string): WorkflowBinding {
  const conversationId = caller.conversationId;
  const binding = state.targets.get(name);
  if (binding === undefined) {
    throw new ServiceError('delegation-target-not-allowed', 400, { constraint: 'target', target: name, conversationId });
  }
  const limit = state.maxGeneration;
  const actual = caller.generation + 1;
  if (actual > limit) {
    throw new ServiceError('delegation-generation-limit', 400, { constraint: 'generation', limit, actual, conversationId });
  }
  const active = [...state.children.values()].filter(child => child.record.status === 'working').length;
  if (active >= state.maxChildren) {
    throw new ServiceError('delegation-capacity', 409, {
      constraint: 'capacity', limit: state.maxChildren, actual: active, conversationId,
    });
  }
  return binding;
}

/** The child's user-tool face, fixed at creation and never widened after.

    Four scopes intersect and each restricts only when it declares a bound:
    the channel's user-tool upper bound, the target's resolved tools, the
    original input's frozen selection, and the authorization in force right
    now. A denial narrows the face; an unavailable decision propagates instead
    of guessing one. The creating conversation's own face takes no part. */
function birthFace(state: DelegationState, target: string, requestId: string, tools: readonly ToolDefinition[]): ToolDefinition[] {
  const cap = channelCap(state.port.channel);
  const selected = selectedBound(state, requestId, target);
  const face: ToolDefinition[] = [];
  for (const tool of tools) {
    if (cap !== null && !cap.has(tool.name)) continue;
    if (selected !== null && !selected.has(tool.name)) continue;
    if (!creationAuthorized(state, tool)) continue;
    face.push(tool);
  }
  return face;
}

/** Whether this session's children run background tasks.

    Only an interactive channel that enabled the experiment has a table, and
    its branch reader names the branch every task of the tree binds to. Both
    come from the same Session wiring, so a child is enabled by both or none.
    A workflow or loop channel has no table and keeps its children as they
    were. */
function backgroundEnabled(state: DelegationState): boolean {
  return state.port.channel.kind === 'interactive' && state.port.background !== undefined && state.port.background !== null
    && state.port.backgroundBranch !== undefined;
}

/** Whether this child offers the project-1 `background_task` tool.

    The session task table exists for every scheduling tier, so the table
    alone cannot decide the face. `overlap` offers this tool only when the
    channel itself declared `background`. A channel without `toolScheduling`
    keeps the original experiment face. `control` never reaches this helper:
    it mounts the scheduling control tool first. */
function offersProjectBackground(state: DelegationState): boolean {
  if (!backgroundEnabled(state)) return false;
  const channel = state.port.channel;
  if (channel.kind !== 'interactive' || channel.toolScheduling === undefined) return true;
  return channel.background !== undefined;
}

/** The table and the current branch one child batch addresses; null when disabled. */
function childBackground(state: DelegationState): ChildBackground | null {
  if (!backgroundEnabled(state)) return null;
  const tasks = state.port.background as BackgroundTasks;
  return { tasks, branchId: (state.port.backgroundBranch as () => string)() };
}

/** The child's background tasks as its chain and gate address them. */
type ChildBackground = { readonly tasks: BackgroundTasks; readonly branchId: string };

/** One channel's declared user-tool upper bound; none when it declares none.

    An interactive channel's empty `tools` is its "not declared" value, and a
    workflow or loop channel has no channel-level user tools. Both leave this
    side of the intersection open. */
function channelCap(channel: DelegationState['port']['channel']): ReadonlySet<string> | null {
  if (channel.kind !== 'interactive' || channel.tools.length === 0) return null;
  return new Set(channel.tools);
}

/** The original input's frozen selection of one target, if that side was opened. */
function selectedBound(state: DelegationState, requestId: string, target: string): ReadonlySet<string> | null {
  const names = selectedTools(state.port.selectionFor(requestId).record, `delegate:${target}`);
  return names === undefined ? null : new Set(names);
}

/** Whether creation-time authorization covers one user tool.

    The check carries the same action, tool and sources shape a dispatch does.
    Only an explicit denial narrows; an unavailable decision is not guessed. */
function creationAuthorized(state: DelegationState, tool: ToolDefinition): boolean {
  const decision = state.port.toolDecision('execute', { name: tool.name, arguments: {} }, tool.sources);
  if (decision === true) return true;
  if (decision === false) return false;
  throw new ServiceError('authorization-unavailable', 503);
}

/** Start the detached driving loop once the creation batch is durable. */
function startDrive(state: DelegationState, child: Child): void {
  child.driverActive = true;
  child.drive = driveChild(state, child).catch(() => undefined);
}

/** Drive one child conversation to its end candidate or persisted closure.

    Each round is the child conversation's own model call, so it is charged
    against that conversation's channel ceiling before the request is frozen,
    exactly as an investigation charges its rounds. The child is a conversation
    with a terminal of its own: an exhausted ceiling closes it as
    `failed/model-limit` through the same escaped-failure path as a round error,
    and the input that admitted it decides what comes next.

    `resume` is the replacement a compaction adopted before the interruption: it
    is this conversation's next round on the same conversation and turn, so it is
    dispatched as frozen instead of freezing a new request.

    An unavailable decision from the child's own completion gate is not this
    child's terminal. The gate's end receipt is already paired and the accepted
    message stays pending, so this driver stops without closing anything and the
    input that admitted the child takes the blocked checkpoint instead. */
async function driveChild(state: DelegationState, child: Child, resume?: FrozenAnswer): Promise<void> {
  // Set by the completion gate when an unavailable decision escaped this
  // child's own commit; the admitting input owns that checkpoint.
  let escalated = false;
  const escalate = (): void => { escalated = true; };
  try {
    let frozen = resume;
    while (child.record.status === 'working' && !state.closing && !state.port.inputSettled(child.record.requestId)) {
      // One ordinary answer holds this turn's lease from before its boundary
      // and freeze until its reply is adopted — a parked wait that releases
      // while the lease is held contributes its result to this freeze. The
      // lease ends before the reply's tool batch or its exclusive end runs,
      // so a batch never samples under it and an end never waits on itself.
      const scheduling = child.scheduler();
      const release = scheduling === undefined ? undefined : await scheduling.acquireAnswer(child.signal);
      let answered: Answered | null;
      try {
        child.qualify();
        await beforeRound(state, child.caller());
        child.qualify();
        if (child.record.status !== 'working' || state.closing) return;
        takeModelCall(spend(state, child));
        if (frozen !== undefined) {
          const round = frozen;
          frozen = undefined;
          answered = await sendFrozenRound(state, child, round);
        } else {
          answered = await sendRound(state, child, escalate);
        }
      } finally {
        release?.();
      }
      if (answered === null) return;
      child.qualify();
      if (!(await handleResult(state, child, answered.result, escalate, answered.answer))) return;
    }
  } catch (error) {
    if (!state.closing && escalated && error instanceof ServiceError && error.code === 'authorization-unavailable') {
      state.port.blockOwner(child.record.requestId);
      return;
    }
    stopChild(state, child, error);
  } finally {
    child.driverActive = false;
  }
}

/** One adopted (or saved) reply of this child and the frozen answer it answers. */
type Answered = { readonly result: DispatchResult; readonly answer: FrozenAnswer };

/** The ceiling this child's own rounds, summaries and asks spend.

    The conversation is the child's; the submission is the input that created
    it, because a delegated descendant never becomes a separate business input. */
function spend(state: DelegationState, child: Child): ConversationSpend {
  return {
    records: state.port.records,
    ceiling: state.port.channel.limits.maxModelCalls,
    requestId: child.record.requestId,
    conversationKey: child.record.key,
  };
}

/** Close one child on an escaped failure; a stopped child keeps its terminal. */
function stopChild(state: DelegationState, child: Child, error: unknown): void {
  if (child.record.status !== 'working' || state.closing || (child.invocationBound && child.signal.aborted)) return;
  const code = error instanceof ServiceError ? error.code : error instanceof ModelError ? error.code : 'internal-error';
  closeChild(state, child, 'failed', code);
}

/** One frozen model round of a child: freeze and send; the reply goes back to the driver.

    The round is this child's own main answer, sampled in its own conversation
    under its own turn but owned by the input that created the child: a
    delegated descendant never becomes a separate business input. Null means
    this round ended without a reply and the driver stops here. */
async function sendRound(state: DelegationState, child: Child, escalate: () => void): Promise<Answered | null> {
  const attribution = requestAttribution(state.port.channel.kind, 'answer', child.record.requestId, child.record);
  const history = state.port.readContext(child.record.key);
  child.qualify();
  // A child dispatches under the selection of the input that created it.
  // Ordinary tools are the birth face: a later selection can only narrow it.
  const selection = state.port.selectionFor(child.record.requestId);
  const selected = applySelection(selection.host, {
    record: selection.record, selector: selectorOf(child.record.key, child.record),
    source: child.binding.configuration,
    binding: { provider: child.binding.provider, entry: child.binding.model },
    messages: buildInteractiveMessages(history.messages), specs: adoptedAnswerTools(child.modelTools, history.compaction !== null),
    ordinary: child.userTools,
  });
  const presented = presentDeferred(selected.specs, child.binding.configuration.deferredTools);
  const frozen = buildRequest(selected.source, selected.binding, selected.messages, attribution, presented.specs);
  if (presented.discoverable.length > 0) frozen.record.discoverableTools = presented.discoverable;
  const baseMessages = frozen.record.messages.map(message => ({ ...message }));
  // This child's Turn scheduler is bound to the request every later freeze of
  // this turn reuses: the snapshot and the history it projects are fixed
  // here, before the first budget estimate reads the record, and before any
  // compaction may replace the request.
  const scheduling = child.scheduler();
  if (scheduling !== undefined) {
    frozen.record.scheduling = scheduling.freeze(history.records, frozen.record.messages);
    attachSchedulingHistory(frozen.record, history.records);
  }
  // The background tasks this round shows the model freeze with it, before
  // the first budget estimate reads the record.
  const background = childBackground(state);
  const notes = background === null ? [] : frozenChildNotes(state, child, background, history.records, history.original, escalate);
  if (notes.length > 0) frozen.record.backgroundNotes = notes;
  applyDeferredAdmission(frozen.record, {
    records: history.records, history: history.original, registry: state.port.registry,
    read: tool => state.port.toolDecision('read', { name: tool.name, arguments: { name: tool.name } }, directorySources(tool)),
    estimate: (tools, note) => estimateProjectedTokens({
      ...frozen.record, tools, messages: note === undefined ? baseMessages : [...baseMessages, { role: 'system', content: note }],
    }, candidate => state.port.outbound(candidate)),
    budget: requestInputAllowance(frozen.record),
  });
  pinAdmission(frozen.ref, frozen.record.admittedTools, state.port.registry);
  if (history.compaction !== null && state.port.channel.recall?.synthesis === true
    && declaresSystemRecall(frozen.record.tools, recallSchema(RECALL_TOOL))) {
    frozen.record.recallSynthesis = true;
  }
  attachSources(frozen.record, selection.record, history.original);
  try {
    discloseAnswerSkills(frozen.record, state.port.skillCatalog(), {
      selection: selection.record,
      records: history.records,
      messages: history.original,
      turnId: child.record.turnId,
      requestId: child.record.requestId,
      read: id => state.port.sourceDecision([`skill:${id}`]),
      estimate: (messages, tools) => estimateProjectedTokens(
        { ...frozen.record, messages: [...messages], tools: tools === undefined ? undefined : [...tools] },
        candidate => state.port.outbound(candidate),
      ),
      allowance: requestInputAllowance(frozen.record),
    });
  } catch (error) {
    if (error instanceof ServiceError && error.code === 'authorization-unavailable') escalate();
    throw error;
  }
  if (scheduling !== undefined) {
    // The snapshot's result bodies share the request's budget with the skills
    // just disclosed: what does not fit stays in the buffer for a later
    // request, and the final estimate below reads the fitted projection.
    const declared = frozen.record.scheduling;
    if (declared !== undefined) {
      frozen.record.scheduling = fitScheduleProjection(declared, candidate =>
        estimateProjectedTokens({ ...frozen.record, scheduling: candidate }, request => state.port.outbound(request)) < requestInputAllowance(frozen.record));
    }
  }
  setOutboundTokenEstimate(frozen.record, estimateProjectedTokens(frozen.record, candidate => state.port.outbound(candidate)));
  child.qualify();
  frozen.record.historySource = structuredClone(history.historySource);
  child.qualify();
  if (scheduling !== undefined) {
    // The scheduling snapshot and its history were attached above the host
    // callbacks that followed them; the frozen request re-checks its whole
    // source set once more, against that same history cut, before it becomes
    // the durable input of this round. The send checks it again before send.
    state.port.authorizeSources(frozen.record);
    if (!child.caller().live() || state.port.inputSettled(child.record.requestId)) return null;
  }
  if (!state.port.commitModel(child.record.requestId, [{ id: `request:${frozen.ref}`, value: frozen.record }])) return null;
  // The request that shows these terminals is durable: none of them is
  // hinted again, and each stays claimable by a single-target wait.
  for (const note of notes) {
    if (ended(note.status)) background?.tasks.markNotified(note.taskId);
  }
  const { provider, entry } = frozenBinding(selection.host, frozen.record, child.binding.provider);
  const port = {
    model: entry, provider, protocol: state.port.protocol, signal: child.signal,
    deadlineAt: state.port.deadlineFor(child.record.requestId),
    settled: () => child.record.status !== 'working' || state.closing || state.port.inputSettled(child.record.requestId),
    check: (model: string) => { state.port.check('execute', model); child.qualify(); },
    secret: () => { const secret = state.port.secretFor(provider); child.qualify(); return secret; },
    attemptObservation: (ref: string, number: number) => child.attemptObservation(ref, number),
    recordAttempt: (ref: string, attempt: AttemptRecord) => child.recordAttempt(ref, attempt),
    outbound: (request: FrozenRequest) => state.port.outbound(request),
    authorizeSources: (request: FrozenRequest) => state.port.authorizeSources(request),
    append: (changes: readonly Change[]) => {
      child.qualify();
      if (child.record.status !== 'working' || state.closing || state.port.inputSettled(child.record.requestId) || child.signal.aborted) return false;
      return state.port.commitModel(child.record.requestId, changes);
    },
    charge: () => takeModelCall(spend(state, child)),
    ...(state.port.channel.recall?.synthesis === true ? { recallSynthesis: true } : {}),
  };
  const prepared = compactBeforeDispatch(port, history, { requestRef: frozen.ref, record: frozen.record });
  const adopted = prepared instanceof Promise ? await prepared : prepared;
  if (adopted === null) return null;
  const followed = followCompaction(port, history, adopted);
  const result = await send(state, child, {
    get frozen() { return followed.current(); },
    recheck: followed.recheck,
    recoverOverflow: followed.recoverOverflow,
  });
  return result === null ? null : { result, answer: followed.current() };
}

/** Dispatch a replacement a compaction adopted before the interruption.

    The replacement carries `replaces`, so it is the same logical answer as the
    round the crash interrupted: no request is frozen here, and the child keeps
    its conversation, turn and committed history. The send keeps the round's own
    window — current execute right, the frozen History's source recheck after the
    last host callback, one attempt — while `compactionAttempted` spends the one
    opportunity, so an endpoint overflow is `context-budget` instead of a second
    summary. A plain answer the crash already saved is handed on rather than
    sampled twice, and an attempt that died with its process is closed as
    `stop-unknown` under its own identity before the resend. */
async function sendFrozenRound(state: DelegationState, child: Child, frozen: FrozenAnswer): Promise<Answered | null> {
  const history = state.port.readContext(child.record.key);
  const saved = savedPlainAnswer(state.port.records, frozen.requestRef);
  if (saved !== null) return { result: saved, answer: frozen };
  const interrupted = interruptedAttempt(state.port.records, frozen.requestRef);
  if (interrupted.changes.length > 0) state.commit(interrupted.changes);
  child.qualify();
  const result = await send(state, child, {
    frozen,
    recheck: () => history.recheck(),
    recoverOverflow: () => null,
    attemptNumber: interrupted.number,
  });
  return result === null ? null : { result, answer: frozen };
}

/** Keep one plain stop, or run its tool batch through the child's own chain. */
async function handleResult(state: DelegationState, child: Child, result: DispatchResult, escalate: () => void, answer: FrozenAnswer): Promise<boolean> {
  // The child's own terminal is the gate, not the input that admitted it: a
  // local cancel closes this conversation while that input keeps running, so
  // the input's settled state cannot see it.
  if (ownCloseCode(child) !== undefined || state.port.inputSettled(child.record.requestId)) {
    discardLateResult(state, child, result);
    return false;
  }
  const scheduling = child.scheduler();
  const calls = result.toolCalls ?? [];
  const hasTools = calls.length > 0;
  if (scheduling !== undefined) {
    if (state.closing || child.signal.aborted) return false;
    // The same adoption rule the main turn applies: only the adopted,
    // protocol-valid reply of this exact frozen request advances delivery.
    // A reply to another request, a duplicate provider id or a stop that
    // contradicts its own calls is not an answer this turn can adopt; a
    // plain candidate can still wait for work or yield to a newer boundary.
    if (expired(state.port.deadlineFor(child.record.requestId))) throw new ServiceError('deadline');
    if (result.responseRef !== answer.requestRef) throw new ServiceError('result-unknown');
    if (isAdoptableSchedulingReply(result)) scheduling.accepted(answer.requestRef, answer.record);
  }
  if (!hasTools || (scheduling !== undefined && result.stop !== 'tools')) {
    rememberPlainText(state, child, result);
    return true;
  }
  const chain = childChain(state, child, escalate);
  const outcome = await runToolBatch(chain, child.signal, calls, countTurnCalls(state.port.records, child.record.turnId), result, deferredDispatchFace(chain.definitions, state.port.registry, answer), undefined, answer);
  return !outcome.done;
}

/** The child's own terminal cause, or undefined while it is still working. */
function ownCloseCode(child: Child): string | undefined {
  if (child.record.status === 'working') return undefined;
  return child.record.code ?? child.record.status;
}

/** One model result that landed after this child or its admitting input closed.

    Nothing dispatches and no completion runs: the saved terminal already won.
    A batch that declared tool calls still enters the child history so those
    calls pair with the cause that closed it — each record is `not-executed`
    and carries exactly one receipt. A plain late answer has no completion
    action to keep, so it only closes what an earlier batch left open. The
    child terminal, its candidate and its turn are never rewritten. */
function discardLateResult(state: DelegationState, child: Child, result: DispatchResult): void {
  if (state.closing) return;
  const cause = ownCloseCode(child) ?? 'cancelled';
  const reason = 'the child already closed before this call ran';
  const conversationId = child.record.conversationId;
  const createdAt = now();
  const batch: Change[] = [];
  let index = child.messages.length;
  const calls = result.toolCalls ?? [];
  if (calls.length > 0) {
    const entries = calls.map(call => ({ callRef: newCallRef(), id: call.id, name: call.name, arguments: call.arguments }));
    batch.push(messageChange(assistantToolCallsMessage(index, entries, createdAt, child.record.requestId, child.record.turnId, result), conversationId));
    index += 1;
    const artifactsDir = artifactsDirOf(state.port.journalPath);
    for (const entry of entries) {
      batch.push(
        { id: `call:${entry.callRef}`, value: { callRef: entry.callRef, name: entry.name, rawArguments: referenceArguments(entry.arguments, artifactsDir), prepared: null, status: 'not-executed', error: { code: cause, message: reason }, turnId: child.record.turnId, requestId: child.record.requestId } },
        messageChange(toolReceiptMessage(index, entry.callRef, entry.name, errorContent(cause, reason), true, createdAt, child.record.requestId, child.record.turnId), conversationId),
      );
      index += 1;
    }
  }
  stageOpenClosures(batch, state, child.messages, { requestId: child.record.requestId, turnId: child.record.turnId, scope: conversationId }, cause, { message: reason });
  if (batch.length === 0) return;
  state.commit(batch);
}

/** A successful plain answer one frozen request already saved.

    A crash between the attempt's terminal and the child's own commit keeps the
    whole answer, so recovery hands it on instead of sampling the replacement
    again. A result that declared tool calls is not rebuilt here: its arguments
    may exist only in the process that was lost. */
function savedPlainAnswer(records: ReadonlyMap<string, unknown>, ref: string): DispatchResult | null {
  const latest = requestAttempts(records, ref).at(-1);
  if (latest === undefined || latest.value.status !== 'succeeded') return null;
  const blocks = latest.value.blocks;
  if (latest.value.stop !== 'stop' || typeof latest.value.text !== 'string' || !Array.isArray(blocks)) return null;
  return { text: latest.value.text, stop: 'stop', blocks: structuredClone(blocks as NonNullable<DispatchResult['blocks']>), responseRef: ref };
}

/** The resend ordinal of one frozen request, closing its abandoned attempt.

    A dispatch that died with its process never wrote its own terminal, so the
    pending record keeps its number, start and observations and only its outcome
    becomes `stop-unknown`. The resend is then the next ordinal of the same
    frozen request instead of a second send under that identity. */
function interruptedAttempt(records: ReadonlyMap<string, unknown>, ref: string): { changes: Change[]; number: number } {
  const latest = requestAttempts(records, ref).at(-1);
  if (latest === undefined) return { changes: [], number: 1 };
  if (latest.value.status !== 'pending') return { changes: [], number: latest.number + 1 };
  return {
    changes: [{ id: attemptKey(ref, latest.number), value: stoppedUnknownAttempt(latest.value as unknown as AttemptRecord) }],
    number: latest.number + 1,
  };
}

/** Send one frozen request once; null means this child round is over.

    The round checks its own `execute` authority before the call, so a refusal is
    one dispatch fact among the others; a failure closes the child on its own
    terminal, while a cancelled attempt only records its stop-unknown fact and
    leaves the terminal to the saved stop decision. `attemptNumber` continues a
    frozen request a crash interrupted; a fresh round keeps the first ordinal. */
async function send(state: DelegationState, child: Child, round: {
  readonly frozen: FrozenAnswer;
  recheck(): void;
  recoverOverflow(): FrozenAnswer | null | Promise<FrozenAnswer | null>;
  readonly attemptNumber?: number;
}): Promise<DispatchResult | null> {
  const request = round.frozen.record;
  const { provider, entry } = frozenBinding(state.port.selectionFor(child.record.requestId).host, request, child.binding.provider);
  const scheduling = child.scheduler();
  const sendStartedAt = scheduling !== undefined ? epochMs(now()) : undefined;
  const result = await dispatchAttempt({
    requestRef: round.frozen.requestRef,
    ...(round.attemptNumber === undefined ? {} : { attemptNumber: round.attemptNumber }),
    attemptObservation: (ref, number) => child.attemptObservation(ref, number),
    request,
    protocol: state.port.protocol,
    provider,
    contextTokens: entry.contextTokens,
    // Read live: the admitting input's deadline can tighten between two
    // attempts of one request, and every bound of this dispatch must see it.
    get deadlineAt() { return state.port.deadlineFor(child.record.requestId); },
    signal: child.signal,
    // The scheduler's own failure (a force-send window that no transport
    // event closed) aborts this send the same way a stop does, and the
    // send window is rechecked in the dispatch's own pre-send recheck.
    ...(scheduling === undefined ? {} : {
      schedulingSignal: scheduling.failureSignal,
      checkSchedulingWindow: () => scheduling.checkSendWindow(),
    }),
    secret: () => { const secret = state.port.secretFor(provider); child.qualify(); return secret; },
    outbound: request => state.port.outbound(request),
    recheck: round.recheck,
    authorizeSources: request => state.port.authorizeSources(request),
    recoverOverflow: () => round.recoverOverflow(),
    record: attempt => child.recordAttempt(round.frozen.requestRef, attempt),
    check: () => { state.port.check('execute', request.model); child.qualify(); },
    charge: () => takeModelCall(spend(state, child)),
    // One transport confirmation per (requestRef, attempt). The callback
    // names the request that was actually sent — a compaction replacement,
    // not the round's original — and is bound to the scheduler only after
    // this child is still working, the attempt is its pending one and no
    // stop or close came first. A confirmation the owner cannot adopt
    // releases nothing; the journal decides what a tail item may start.
    ...(scheduling === undefined ? {} : {
      onTransportConfirmed: (requestRef: string, attempt: number) => {
        transportConfirmed(state, child, scheduling, requestRef, attempt);
      },
    }),
  }, {
    recordsUnsent: true,
    keepsCause: true,
    deadlineFirst: false,
    settlesUnknown: true,
    fail: code => {
      if (child.record.status === 'working' && !state.closing) closeChild(state, child, 'failed', code);
    },
    // A stop abandons the attempt this send actually registered, named by the
    // dispatch itself: a resend continues the same frozen request at its next
    // ordinal, and a compaction replacement changes the request. The fact is
    // written only while that attempt is still the request's pending one, so
    // an earlier attempt's real failure (and its usage) is never overwritten
    // and the abandoned ordinal is closed exactly once.
    cancel: (startedAt, error, requestRef, attempt) => {
      const pending = requestAttempts(state.port.records, requestRef).at(-1);
      if (pending === undefined || pending.number !== attempt || pending.value.status !== 'pending') return;
      child.recordAttempt(requestRef, { ...cancelledAttempt(startedAt, error), number: attempt });
    },
  });
  if (sendStartedAt !== undefined && result !== null) {
    scheduling?.recordModelLatency(Math.max(0, epochMs(now()) - sendStartedAt));
  }
  return result;
}

/** Bind one transport confirmation to the scheduler of this child's turn.

    The protocol reports `(requestRef, attempt)` of the request it actually
    sent, which after a compaction is the replacement, not the round's
    original. The frozen record is read back from the journal and must be
    this child's own main answer sampling; the attempt must still be this
    child's pending one, so a confirmation that arrives after the attempt
    already ended, after a stop or close, or for a request this child does
    not own releases nothing. `confirmed` then verifies and commits the
    release against the journal itself; whether a tail item may start is
    decided there, never here. */
function transportConfirmed(state: DelegationState, child: Child, scheduling: SchedulingTurn, requestRef: string, attempt: number): void {
  if (child.record.status !== 'working' || state.closing || state.port.inputSettled(child.record.requestId) || child.signal.aborted) return;
  const value = state.port.records.get(`request:${requestRef}`);
  if (!isJsonObject(value) || !ownsAnswer(value, child.record)) return;
  const latest = requestAttempts(state.port.records, requestRef).at(-1);
  if (latest === undefined || latest.number !== attempt || latest.value.status !== 'pending') return;
  scheduling.confirmed(requestRef, value as unknown as FrozenRequest, attempt);
}

/** Keep one plain-text stop and append the runtime completion feedback. */
function rememberPlainText(state: DelegationState, child: Child, result: DispatchResult): void {
  const base = child.messages.length;
  const createdAt = now();
  const assistant: ConversationMessage = { index: base, role: 'assistant', content: result.text, createdAt, requestId: child.record.requestId, turnId: child.record.turnId };
  if (result.responseRef !== undefined) {
    assistant.blocks = structuredClone(result.blocks);
    assistant.responseRef = result.responseRef;
  }
  const staged: Change[] = [
    messageChange(assistant, child.record.conversationId),
    messageChange({ index: base + 1, role: 'user', content: END_FEEDBACK, createdAt, requestId: child.record.requestId, turnId: child.record.turnId }, child.record.conversationId),
  ];
  child.qualify();
  // The host callbacks above (clock, qualification) may commit a stop or close
  // synchronously. The adopted result stays; only this correction needs a live
  // child, so skip the batch instead of appending it to a terminal conversation.
  if (child.record.status !== 'working' || state.closing) return;
  state.commit(staged);
}

/** The tool chain of one child: its own conversation, turn and history.

    `escalate` records the completion gate's unavailable decision before it
    escapes: that cause hands the checkpoint to the admitting input instead of
    closing this child. */
function childChain(state: DelegationState, child: Child, escalate: () => void): ToolChain {
  const caller = child.caller();
  // The branch is read once per batch: a turn runs on one branch, and every
  // task this batch hands over or lists binds to that same one.
  const background = childBackground(state);
  // The scheduler exists once this turn froze its first ordinary request;
  // the lone end batch below never reaches it.
  const scheduling = child.scheduler();
  const chain: ToolChain = {
    definitions: child.definitions,
    trackTool: ref => state.port.trackTool(ref),
    registry: state.port.registry,
    maxToolCalls: state.port.channel.limits.maxToolCalls,
    maxConcurrentTools: state.port.channel.limits.maxConcurrentTools,
    // The input's deadline can tighten while a suspended wait is parked, so
    // every read sees the current value instead of the one at chain creation.
    get deadlineAt() { return state.port.deadlineFor(child.record.requestId); },
    dispatchOpen: () => child.record.status === 'working' && !state.closing && !state.port.inputSettled(child.record.requestId) && !child.signal.aborted,
    ...(child.invocationBound ? { qualify: () => child.qualify(), cleanup: (batch: ToolCleanup) => child.cleanup(batch) } : {}),
    artifactsDir: artifactsDirOf(state.port.journalPath),
    records: state.port.records,
    turnId: child.record.turnId,
    requestId: child.record.requestId,
    conversationId: child.record.conversationId,
    messages: () => child.messages,
    // A child owns one physical conversation and never borrows a parent fork,
    // so its artifact ownership path is that same committed history.
    artifactMessages: () => child.messages,
    ...(background === null ? {} : childBackgroundPort(state, child, caller, background)),
    authorize: action => { const decision = state.port.toolDecision(action.action, action.tool, action.sources); child.qualify(); return decision; },
    readSources: sources => state.port.sourceDecision(sources),
    recall: execution => state.port.recall(execution),
    tree: {
      admit: calls => state.port.admitTools(child.record.requestId, calls),
      ceiling: () => state.port.toolCeiling(child.record.requestId),
      fail: code => state.port.failTree(child.record.requestId, code),
    },
    recoveryBytes: pending => state.port.recoveryBytes(pending),
    commit: changes => {
      if (child.invocationBound) {
        child.qualify();
        if (child.record.status !== 'working' || state.closing) throw new ServiceError('cancelled');
        state.commit(changes);
      } else if (child.record.status === 'working' && !state.closing) state.commit(changes);
    },
    settle: outcome => {
      try {
        return settleChild(state, child, outcome, escalate);
      } catch (error) {
        // The completion gate's second read found the receiver's current read
        // unavailable after the end receipt was paired. That is not this
        // child's terminal: the admitting input owns the blocked checkpoint.
        if (error instanceof ServiceError && error.code === 'authorization-unavailable') escalate();
        throw error;
      }
    },
    coordination: coordinationChain(state, child.caller()),
    // This child's Turn scheduler, on the chain every batch of this turn
    // reads. The lone `end` is never handed to it: that batch keeps the
    // exclusive end path below, and the gate must not wait for the call
    // that is itself asking to finish.
    ...(scheduling === undefined ? {} : { scheduling }),
    readyToFinish: async () => {
      try {
        // An outstanding send barrier or unseen result can defer `end`
        // before joining descendants or background work.
        if (scheduling !== undefined && !(await scheduling.readyToFinish(child.signal))) return false;
        if (!(await readyToFinish(state, child.caller()))) return false;
        return background === null || await childBackgroundReady(state, child, background, escalate);
      } catch (error) {
        // The gate's own source check found the receiver's current read
        // unavailable. That is not this child's terminal, so the handoff is
        // recorded before the cause escapes to the driver.
        if (error instanceof ServiceError && error.code === 'authorization-unavailable') escalate();
        throw error;
      }
    },
  };
  return chain;
}

/** The background-task port of one child chain.

    Tasks are addressed by this child's own conversation key, so its turn's
    tasks converge with it and its persisted terminal stops what that turn
    still runs. A child never detaches: the Session closes out a task only
    when the main conversation that created it hands it over.

    `onBoundary` registers the batch's wake among the delegation waiters; the
    tree's one notification reaches them after every commit that may deliver
    mail. `hasBoundary` then reads the current permission, so only mail this
    child can claim now releases a suspended wait as a message. */
function childBackgroundPort(state: DelegationState, child: Child, caller: Caller, background: ChildBackground): Pick<ToolChain, 'background'> {
  return {
    background: {
      tasks: background.tasks,
      branchId: background.branchId,
      conversationKey: child.record.key,
      allowDetach: false,
      onBoundary: wake => {
        state.waiters.push(wake);
        return () => {
          const at = state.waiters.indexOf(wake);
          if (at >= 0) state.waiters.splice(at, 1);
        };
      },
      hasBoundary: () => releasedWait(state, caller, []) === 'message',
    },
  };
}

/** The tasks of this child's own turn, in the table's start order. */
function ownTasks(background: ChildBackground, child: Child): BackgroundTaskView[] {
  return background.tasks.list().filter(view => view.origin.conversationKey === child.record.key && view.origin.turnId === child.record.turnId);
}

/** Whether one task's work ended; `stopping` still runs and still holds its slot. */
function ended(status: BackgroundStatus): boolean {
  return status === 'completed' || status === 'failed' || status === 'cancelled' || status === 'timed_out';
}

/** The current read of one task's original call material.

    The handoff receipt sits in this child's own fixed history, so the origin
    is resolved there and asked as a read over its frozen `prepared` and
    `sources`. The host callback may stop or close this child, so the child
    qualifies again before the decision is used. */
function taskRead(state: DelegationState, child: Child, records: ReadonlyMap<string, unknown>, messages: readonly ConversationMessage[], view: BackgroundTaskView): boolean | null {
  const origin = backgroundOrigin(records, messages, view.origin.taskId);
  const decision = state.port.toolDecision('read', { name: origin.name, arguments: backgroundOriginPrepared(artifactsDirOf(state.port.journalPath), origin) }, backgroundOriginSources(origin));
  child.qualify();
  return decision;
}

/** The task list one frozen child round shows the model.

    Every task of this child on the frozen branch is listed while it runs;
    a terminal one is listed until a committed request has shown it, which is
    how the model learns to claim it with a single-target wait. A decided
    refusal leaves the task out; an unavailable decision is the existing
    `authorization-unavailable` checkpoint and names no task. A child the
    host callback just stopped lists nothing: its round is already over.

    The table keeps terminal tombstones beside running work, so more tasks
    may be tellable than one request may freeze. Terminals lead and the list
    stops at the Session capacity, which `readBackgroundNotes` accepts: a
    candidate may not commit before every readable terminal was shown, so
    the cap must never crowd one out for good. */
function childNotes(state: DelegationState, child: Child, background: ChildBackground, records: ReadonlyMap<string, unknown>, messages: readonly ConversationMessage[]): BackgroundNote[] {
  const tellable = ownTasks(background, child).filter(view => view.origin.branchId === background.branchId && !(ended(view.status) && view.notified));
  tellable.sort((left, right) => Number(ended(right.status)) - Number(ended(left.status)));
  const notes: BackgroundNote[] = [];
  for (const view of tellable.slice(0, background.tasks.maxTasks())) {
    const read = taskRead(state, child, records, messages, view);
    if (child.record.status !== 'working' || state.closing) return [];
    if (read === null) throw new ServiceError('authorization-unavailable');
    if (!read) continue;
    notes.push({ taskId: view.origin.taskId, status: view.status, retention: view.retention });
  }
  return notes;
}

/** The frozen task list of one child round, in the order every projection shares.

    An unavailable origin read is recorded before it escapes, so the driver
    hands the checkpoint to the admitting input instead of closing this child. */
function frozenChildNotes(state: DelegationState, child: Child, background: ChildBackground, records: ReadonlyMap<string, unknown>, messages: readonly ConversationMessage[], escalate: () => void): readonly BackgroundNote[] {
  try {
    return readBackgroundNotes(childNotes(state, child, background, records, messages));
  } catch (error) {
    if (error instanceof ServiceError && error.code === 'authorization-unavailable') escalate();
    throw error;
  }
}

/** Whether a terminal of this turn the model can read now was never delivered.

    Delivered means a committed receipt or frozen note already showed that
    terminal. A terminal the current read refuses is not a reason for another
    round: nothing of it may be disclosed. False as well once the host
    callback stopped this child: its terminal is no longer this call's. */
function undelivered(state: DelegationState, child: Child, background: ChildBackground): boolean {
  for (const view of ownTasks(background, child)) {
    if (!ended(view.status) || view.notified) continue;
    const read = taskRead(state, child, state.port.records, child.messages, view);
    if (child.record.status !== 'working' || state.closing) return false;
    if (read === null) throw new ServiceError('authorization-unavailable');
    if (read) return true;
  }
  return false;
}

/** Await the next task event, tree notification, this child's deadline or its stop.

    The task table is one more wake source beside the delegation waiters:
    a task that settles wakes the gate even when no other fact of the tree
    moved. Every registration is released before the caller looks again. */
async function watchTasks(state: DelegationState, child: Child, tasks: BackgroundTasks): Promise<void> {
  const caller = child.caller();
  if (caller.signal?.aborted) throw new ServiceError('cancelled');
  const { promise, resolve } = Promise.withResolvers<void>();
  state.waiters.push(resolve);
  const unsubscribe = tasks.subscribe(() => resolve());
  const abort = (): void => resolve();
  caller.signal?.addEventListener('abort', abort, { once: true });
  let timer: NodeJS.Timeout | undefined;
  try {
    if (caller.deadlineAt !== undefined) timer = setTimeout(resolve, Math.max(0, millisecondsUntil(caller.deadlineAt)));
    await promise;
  } finally {
    const at = state.waiters.indexOf(resolve);
    if (at >= 0) state.waiters.splice(at, 1);
    unsubscribe();
    if (timer !== undefined) clearTimeout(timer);
    caller.signal?.removeEventListener('abort', abort);
  }
  if (caller.signal?.aborted) throw new ServiceError('cancelled');
  if (expired(caller.deadlineAt) && !state.closing) throw new ServiceError('deadline');
}

/** The background half of one child's completion gate.

    The child's own turn closes out its tasks, so a candidate first waits,
    bounded by this child's deadline, until every task of the turn ended its
    work. Mail the child can claim ends the wait first: the next round judges
    it, and the model may then decide what to do with a task still running.
    A terminal the model can read but has not been shown defers the candidate
    (`false`): the next round's frozen note points at it and the model claims
    it with a single-target wait. A stop the work never confirmed is this
    child's own failure, as it is the main conversation's. An unavailable read
    of one origin is recorded before it escapes, so the admitting input takes
    the checkpoint instead of this child's terminal. */
async function childBackgroundReady(state: DelegationState, child: Child, background: ChildBackground, escalate: () => void): Promise<boolean> {
  const caller = child.caller();
  try {
    while (true) {
      if (child.record.status !== 'working' || state.closing) return false;
      if (releasedWait(state, caller, []) === 'message') return false;
      const views = ownTasks(background, child);
      if (views.some(view => view.stopUnconfirmed)) throw new ServiceError('stop-unconfirmed');
      if (!views.some(view => !ended(view.status))) return !undelivered(state, child, background);
      await watchTasks(state, child, background.tasks);
    }
  } catch (error) {
    if (error instanceof ServiceError && error.code === 'authorization-unavailable') escalate();
    throw error;
  }
}

/** Map one batch outcome onto the child's own terminal.

    A deferred completion keeps the child working and lets the loop judge the
    accepted message at its next boundary, so the outcome result is forwarded
    to the shared end owner. */
function settleChild(state: DelegationState, child: Child, outcome: TurnOutcome, escalate: () => void): boolean {
  if (child.record.status !== 'working' || state.closing) return true;
  if (outcome.status === 'completed') {
    child.qualify();
    return closeChild(state, child, 'completed', undefined, outcome.output);
  }
  if (outcome.status === 'cancelled') {
    closeChild(state, child, 'cancelled', 'cancelled');
    return true;
  }
  // An undecided decision inside a background-enabled batch is not this
  // child's terminal: the batch already paired the receipt, so the child
  // parks on its working record and the input that admitted it takes the
  // blocked checkpoint, exactly as this child's own completion gate does.
  // Explicit recovery re-arms the child from that checkpoint.
  if (outcome.status === 'blocked' && backgroundEnabled(state)) {
    escalate();
    state.port.blockOwner(child.record.requestId);
    return true;
  }
  closeChild(state, child, 'failed', outcome.code);
  return true;
}

/** Commit one child terminal; failures also close its unreceipted calls.

    A child a stop or cancel batch already closed keeps that terminal: a late
    end never rewrites a cancelled child to completed or publishes its
    candidate. A confirmed success asks one last time what the messages it
    accepted can still do, because the async gate's source read reentered the
    host: the child's own terminal, the admitting input, a session close and
    the deadline are read again and win when they moved. A message the next
    boundary may deliver defers the success (`false`) with the end receipt
    already paired; an unavailable decision is not this child's failure, so the
    child stays working with the message pending and the cause reaches the
    admitting input; a decided refusal fails this child locally. Returns
    whether this call closed the child. */
export function closeChild(state: DelegationState, child: Child, status: ConversationStatus, code?: string, candidate?: unknown): boolean {
  if (child.record.status !== 'working') return true;
  if (status === 'completed') {
    if (state.closing) return true;
    const caller = child.caller();
    const gate = completionGate(state, caller);
    if (child.record.status !== 'working' || state.closing) return true;
    if (state.port.inputSettled(child.record.requestId)) {
      // The admitting input's own terminal cascade normally closed this child
      // first; this keeps a completion from publishing a candidate under an
      // input that no longer runs.
      status = 'cancelled';
      code = 'cancelled';
    } else if (expired(state.port.deadlineFor(child.record.requestId))) {
      status = 'failed';
      code = 'deadline';
    } else if (gate.consumable.length > 0 || unjudgedPending(state, caller, gate).length > 0) {
      return false;
    } else {
      const error = completionError(gate, child.record.conversationId);
      if (error !== undefined) {
        if (error.code === 'authorization-unavailable') throw error;
        status = 'failed';
        code = error.code;
      }
    }
    // The gate above may have waited for this turn's background tasks, and
    // each of its reads reentered the host: before a success commits, the
    // tasks are read again here, synchronously. A task still running, or a
    // readable terminal the model has not been shown, defers the candidate
    // to one more round; an unavailable read is the same checkpoint. A
    // candidate the input or the deadline already turned into a failure or a
    // cancellation closes as that, and the stop below ends the tasks.
    if (status === 'completed') {
      const background = childBackground(state);
      if (background !== null && (ownTasks(background, child).some(view => !ended(view.status)) || undelivered(state, child, background))) return false;
      // Each task read reentered the host: the terminal, the close, the
      // admitting input and the deadline are read again and win when they moved.
      if (child.record.status !== 'working' || state.closing) return true;
      if (state.port.inputSettled(child.record.requestId)) {
        status = 'cancelled';
        code = 'cancelled';
      } else if (expired(state.port.deadlineFor(child.record.requestId))) {
        status = 'failed';
        code = 'deadline';
      }
    }
  }
  const batch: Change[] = [];
  if (status === 'failed' || status === 'cancelled') {
    stageOpenClosures(batch, state, child.messages, { requestId: child.record.requestId, turnId: child.record.turnId, scope: child.record.conversationId }, code ?? status);
    discardPending(state, batch, child.record.key);
  }
  batch.push({ id: child.record.key, value: terminal(child.record, status, code, candidate) });
  state.commit(batch);
  notify(state);
  return true;
}

/** The terminal version of one child record. */
function terminal(record: ChildRecord, status: ConversationStatus, code: string | undefined, candidate: unknown): ChildRecord {
  const value: ChildRecord = { ...record, status };
  if (code !== undefined) value.code = code;
  if (candidate !== undefined) value.candidate = candidate;
  return value;
}

/** Collect one child subtree breadth-first, the root first. */
function subtree(state: DelegationState, root: Child): Child[] {
  const ordered = [root];
  for (let at = 0; at < ordered.length; at += 1) {
    ordered.push(...childrenOf(state, ordered[at].record.turnId));
  }
  return ordered;
}

/** Commit the terminal closure of one child and all its descendants. */
export function closeSubtree(state: DelegationState, root: Child, status: ConversationStatus, code: string): void {
  const batch: Change[] = [];
  for (const child of subtree(state, root).reverse()) {
    if (child.record.status !== 'working') continue;
    stageOpenClosures(batch, state, child.messages, { requestId: child.record.requestId, turnId: child.record.turnId, scope: child.record.conversationId }, code);
    discardPending(state, batch, child.record.key);
    batch.push({ id: child.record.key, value: terminal(child.record, status, code, undefined) });
  }
  if (batch.length === 0) return;
  state.commit(batch);
  notify(state);
}

/** Stage the closure of every working child created by one turn.

    `view` is the preflight's picture of the journal after the dispatch
    commits. Live closures omit it and read the carriers as they are. */
export function stageTurnClosures(state: DelegationState, batch: Change[], turnId: string, code: string, view?: ClosureView, at?: string): void {
  for (const child of childrenOf(state, turnId)) {
    if (child.record.status !== 'working') continue;
    stageCascade(state, batch, child, 'cancelled', code, view, at);
  }
}

/** Stage the terminal closure of one child subtree, deepest first. */
function stageCascade(state: DelegationState, batch: Change[], root: Child, status: ConversationStatus, code: string, view?: ClosureView, at?: string): void {
  for (const child of subtree(state, root).reverse()) {
    if (child.record.status !== 'working') continue;
    const history = view?.history?.(child.record.conversationId) ?? child.messages;
    stageOpenClosures(batch, state, history, { requestId: child.record.requestId, turnId: child.record.turnId, scope: child.record.conversationId }, code, {}, view, at);
    discardPending(state, batch, child.record.key);
    batch.push({ id: child.record.key, value: terminal(child.record, status, code, undefined) });
  }
}

/** Rebuild the carriers and inboxes of replayed child conversations. */
export function adoptChildren(state: DelegationState): void {
  for (const [key, value] of state.port.records) {
    if (key.startsWith(CHILD_PREFIX)) state.children.set(key, restoredChild(state, key, value));
    if (key.startsWith(INBOX_PREFIX)) state.inbox.set(key.slice(INBOX_PREFIX.length), value as InboxRecord);
  }
  for (const child of state.children.values()) {
    if (child.record.status !== 'working') continue;
    const parent = conversations(state).get(child.record.parent.conversationKey);
    if (parent === undefined || parent.status !== 'working') throw new ServiceError('corrupt-session', 503);
  }
}

/** Recorded birth names that the current target face can still dispatch.

    The record is the ceiling. A tool the deployment added later stays out,
    and a recorded tool whose definition is gone cannot be offered. */
function restoredFace(binding: WorkflowBinding, names: readonly string[]): string[] {
  const birth = new Set(names);
  return binding.tools.map(tool => tool.name).filter(name => birth.has(name));
}

/** Validate one replayed child record and rebuild its carrier.

    The rebuilt carrier carries the cold mark: a working one whose original
    turn still shows running calls settles them before anything drives it. */
function restoredChild(state: DelegationState, key: string, value: unknown): Child {
  const record = parseChildRecord(key, value);
  const binding = state.targets.get(record.target);
  if (binding === undefined) throw new ServiceError('corrupt-session', 503);
  const child = new Child(state, record, binding, restoredFace(binding, record.birthTools), undefined, true);
  child.messages.push(...loadChildMessages(state, record));
  return child;
}

/** Rebuild one child's message list in physical order; gaps are corruption. */
function loadChildMessages(state: DelegationState, record: ChildRecord): ConversationMessage[] {
  const prefix = `message:${record.conversationId}:`;
  const messages = [...state.port.records.keys()]
    .filter(key => key.startsWith(prefix))
    .map(key => parseMessage(state.port.records.get(key)))
    .sort((left, right) => left.index - right.index);
  for (const [position, message] of messages.entries()) {
    if (message.index !== position) throw new ServiceError('corrupt-session', 503);
  }
  checkPairing(messages, admittedCalls(state.port.records));
  return messages;
}

/** Resume suspended children of one turn; close interrupted subtrees.

    Only a child still working is a position a restart interrupted: it either
    rebuilds its admitted wait or closes with the cause its own last answer
    round already judged — `result-unknown` only when the crash left no verdict
    — and takes its subtree with it. The terminal keeps that `code` alone: a
    child conversation has no diagnostic field, so the block the failed attempt
    was allowed to keep stays on `attempt:<requestRef>:<n>.error.details`. A
    child that already reached a terminal keeps it, because the cascade stages
    nothing for it. A child that still owns a live driver is not a restart
    position either: a continuation that resumes the same tree in this process
    must not start a second driver beside it. */
export function resumeAfterRestart(state: DelegationState, turnId: string): void {
  for (const child of childrenOf(state, turnId)) {
    if (child.record.status !== 'working' || child.isDriving) continue;
    if (suspendedCall(state, child.caller()) !== undefined) {
      closeChildSchedule(state, child);
      if (child.record.status !== 'working') continue;
      startDrive(state, child);
      resumeAfterRestart(state, child.record.turnId);
    } else {
      closeSubtree(state, child, 'failed', childVerdict(state, child) ?? 'result-unknown');
    }
  }
}

/** The failure this child's own last answer round already judged, if any.

    A send registers its attempt before dispatching and its own failure ends
    that attempt as `failed` under the same journal id, so a crash between that
    write and the child terminal leaves a verdict on record; recovery replays it
    instead of closing the conversation as a lost result.

    Only this child's own answer sampling answers. The freeze recorded the
    business input narrowed to its turn and conversation as `owner` and the
    sampling role as `purpose`, which is what tells the round apart from a
    summary it compacted with and from an ask it sent. The last matching request
    that has attempts decides, and its last attempt is the verdict — an attempt
    that succeeded or is still pending is not a judgment. */
function childVerdict(state: DelegationState, child: Child): string | undefined {
  const records = state.port.records;
  let verdict: ReturnType<typeof judgedFailure> = undefined;
  for (const [key, value] of records) {
    if (!key.startsWith('request:') || !isJsonObject(value) || !ownsAnswer(value, child.record)) continue;
    const attempts = requestAttempts(records, key.slice('request:'.length));
    if (attempts.length === 0) continue;
    verdict = judgedFailure(attempts[attempts.length - 1].value);
  }
  return verdict?.code;
}

/** Whether one frozen request is this child's own main answer sampling. */
function ownsAnswer(request: Record<string, unknown>, record: ChildRecord): boolean {
  if (request.purpose !== undefined && request.purpose !== 'answer') return false;
  const owner = request.owner;
  return isJsonObject(owner) && owner.submissionId === record.requestId
    && owner.turnId === record.turnId && owner.conversationKey === record.key;
}

/** Re-drive the children one blocked checkpoint parked without a terminal.

    A child whose completion gate found an unavailable decision leaves the input
    that admitted it to hold the checkpoint and stops its own driver. Resuming
    that checkpoint re-enters this child's loop: the message is consumed at its
    next boundary and the child finishes through its ordinary terminal. Only a
    working child of this input with no live driver is re-armed, so a sibling
    that kept working keeps its own driver.

    Cold-restored carriers close scheduled work left by the previous process
    before re-entering the loop. A child parked in this process retains its
    own dispatch state. */
export function resumeParked(state: DelegationState, requestId: string): void {
  for (const child of state.children.values()) {
    if (child.record.requestId !== requestId || child.record.status !== 'working' || child.isDriving) continue;
    closeChildSchedule(state, child);
    if (child.record.status !== 'working') continue;
    startDrive(state, child);
  }
}

/** Close the scheduled work a cold-restored child's original turn still shows as running.

    Explicit recovery uses this before sampling on the restored child. The
    Session writer closes undispatched work as `not-executed` and dispatched
    work whose outcome was lost as `result-unknown`. It preserves the original
    ACK and any committed terminal. Live carriers retain their dispatch state. */
export function closeChildSchedule(state: DelegationState, child: Child): void {
  if (schedulingEnabled(state)) child.closeRestoredSchedule();
}

/** Whether one input has a working child whose own driver already stopped.

    That is the position a delegated child's unavailable completion gate handed
    to the input that admitted it: the input's own driver is suspended in the
    wait for that child, so resuming it re-arms the child instead of starting a
    second input driver beside the waiting one. */
export function hasParkedChild(state: DelegationState, requestId: string): boolean {
  for (const child of state.children.values()) {
    if (child.record.requestId === requestId && child.record.status === 'working' && !child.isDriving) return true;
  }
  return false;
}

/** Continue one child from a compaction replacement adopted before the crash.

    The replacement is the round frozen before the interruption, so the child
    keeps its conversation, turn and committed history: this drive dispatches
    that exact request, which carries `replaces` and therefore spends no new
    logical answer call. A child that already reached its terminal is never
    driven again, so this cannot rewrite one.

    The child can reach its own end only after its descendants are settled,
    because the join it performs waits for them. They are the interrupted
    positions of the same restart, so the subtree is rebuilt or closed through
    the same rule before this drive starts; no working descendant is left for a
    join that nothing would ever wake. The scheduled calls this child's own
    original turn left open are closed before the replacement is sent, so a
    resumed child never re-drives a dispatch its lost driver owned. */
export async function continueChild(state: DelegationState, key: string, position?: { readonly replacement: string; readonly replacementRequest: FrozenRequest }): Promise<void> {
  const child = state.children.get(key);
  if (child === undefined) throw new ServiceError('corrupt-session', 503);
  if (child.record.status !== 'working' || child.isDriving) return;
  resumeAfterRestart(state, child.record.turnId);
  closeChildSchedule(state, child);
  child.driverActive = true;
  try {
    await driveChild(state, child, position === undefined ? undefined : { requestRef: position.replacement, record: position.replacementRequest });
  } finally {
    child.driverActive = false;
  }
}
