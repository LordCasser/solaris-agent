/** Session: persistent admission, stop decisions, recovery, and the input lifecycle. */
import { AttemptObservations } from './attempts.js';
import { branchSessionView } from './branchView.js';
import { sessionView, submissionView } from '../core/surface/views.js';
import type { ImplementationView, SessionView, SubmissionResult } from '../core/surface/views.js';
import { RESERVED_TOOL_NAMES } from '../definitions/tool.js';
import type { ToolAccess, ToolDefinition } from '../definitions/tool.js';
import type { Channel } from '../definitions/channel.js';
import { acceptExplicit, branchExplicitId, EXPLICIT_KEY, projectValues } from '../definitions/configuration.js';
import type { ConfigurationOptions, ConfigurationSurface, ConfigurationValues, ConfigurationView } from '../definitions/configuration.js';
import type { LoopChannel } from '../definitions/loopChannel.js';
import type { WorkflowBinding, WorkflowChannel } from '../definitions/workflowChannel.js';
import type { Provider, ProviderModel } from '../definitions/provider.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ProviderProtocol } from '../llm/types.js';
import { stoppedUnknownAttempt, publicDiagnostics } from '../core/model/attempt.js';
import type { AttemptRecord, PublicDiagnostics } from '../core/model/attempt.js';
import { frozenBinding, skillSources } from '../core/model/selection.js';
import type { FrozenRequest } from '../core/model/request.js';
import type { ModelBinding, SelectionHost, SelectionSource } from '../core/model/selection.js';
import { authorizeRequestRead, authorizeSourceRead, skillOutbound } from '../core/model/skillText.js';
import { readBackgroundNotes } from '../core/model/request.js';
import { runRecall } from './recall.js';
import { interruptedRecall, resumeInterruptedRecall } from './recallResume.js';
import type { InterruptedRecall } from './recallResume.js';
import { conversationInit, CONVERSATION_KEY } from '../core/conversation/conversation.js';
import { attemptKey, parseAttemptKey, requestAttempts, uniqueAttemptForms } from '../records/attempt.js';
import { BINDING_KEY, bindingRecord, checkedBinding } from '../records/binding.js';
import { LOOP_KEY } from '../records/loop.js';
import { WORKFLOW_KEY } from '../records/checkpoint.js';
import type { WorkflowRecord } from '../records/checkpoint.js';
import type { CallRecord } from '../core/tool/records.js';
import { BackgroundTasks, BACKGROUND_STOP_CONFIRM_MS } from '../core/tool/background.js';
import type { BackgroundTaskView } from '../core/tool/background.js';
import { backgroundOrigin, backgroundOriginPrepared, backgroundOriginSources } from '../core/tool/backgroundMaterial.js';
import { artifactsDirOf } from '../core/tool/evidence.js';
import { DelegationState } from '../core/conversation/delegation/state.js';
import type { ConversationStatus, DelegationPort } from '../core/conversation/delegation/state.js';
import { adoptChildren, continueChild, hasParkedChild, resumeParked } from '../core/conversation/delegation/child.js';
import { notify } from '../core/conversation/delegation/waitGraph.js';
import type { DelegationBinding } from '../definitions/delegation.js';
import type { InteractiveChannel } from '../definitions/interactiveChannel.js';
import { isJsonObject, clone, persistableReplacer, sameJson } from '../util/json.js';
import type { Change, Journal } from '../storage/journal.js';
import { callLater, deadlineAfter, expired, millisecondsUntil, now } from '../util/time.js';
import { resolveSecret } from './credential.js';
import { frozenAnswerRef, runGeneration } from './generation.js';
import { awaitingContinuation, interruptedSummary, resumeInterruptedSummary } from './summaryResume.js';
import { admitManual, cancelManual, getManual, openManual, resumeManual, type CompactRequest, type CompactReceipt, type ManualOperation } from './summaryResume.js';
import type { SummarySubject } from './summaryResume.js';
import { adoptedContinuations, continuationState, unfinishedCompactions, willResendSummary } from '../core/execution/compaction.js';
import type { CompactionContinuation, SummaryResume } from '../core/execution/compaction.js';
import { admitToolBatch, commitModelRequest, failTree, toolCeiling } from '../core/execution/treeQuota.js';
import type { TreeAdmission, TreeLedger } from '../core/execution/treeQuota.js';
import { runWorkflow } from '../core/execution/workflow/run.js';
import { runLoop } from '../core/execution/loop/run.js';
import { continueWorkflow } from './continuation.js';
import { carriedSubmitter, validateInput } from './input.js';
import type { SubmitOptions, Submitter } from './input.js';
import { assertAdmissionBranch, branchForSubmit, currentBranch } from './branchAdmission.js';
import { captureControlBranch, requireCurrentBranch } from './branchControl.js';
import { InteractiveSession } from './interactive.js';
import { whenIdle } from './idle.js';
import { LoopSession } from './loop.js';
import { SETTLED, TERMINAL } from './status.js';
import { stageAdmission as stageWorkflowAdmission, WorkflowSession } from './workflow.js';
import { evaluateProgress } from './progress.js';
import { Submission } from './submission.js';
import { rewind as rewindBranch, safePoints as safePointPage, expectedHead, openWork, backgroundResourcesActive } from './timeline.js';
import type { BranchRef, RewindReceipt, RewindRequest, SafePointPage, SafePointQuery } from './timeline.js';
import { checkedTimeline, CURRENT_KEY, hasOpenWork, visible } from '../records/timeline.js';
import type { PointKind } from '../records/timeline.js';
import { PREVIEW_STAMP } from '../core/conversation/delegation/receipts.js';
import { decorateTimeline } from './timelineCommit.js';
import { captureHistory, checkedMessages, historyConversations, readContext, readHistory } from './history.js';
import { authorizeSchedulingSources } from './requestMaterial.js';
import { captureSkills, loadSnapshot } from './skills.js';
import type { MessagePage, MessageQuery } from './history.js';
import { readActivity } from './activity.js';
import type { ActivityQuery } from './activity.js';
import { closeWatchers, notifyPreview, notifyWatchers, watchSession } from './watch.js';
import type {
  WatchActivityQuery, WatchEvent, WatchInputQuery, WatchInputEvent, WatchInputStream, WatchQuery, WatchRegistration, WatchStream,
} from './watch.js';
import type { ActivityView } from '../core/surface/activity.js';
import { readContextBudget } from './context.js';
import { readResponse } from './response.js';
import type { ResponseView } from '../core/surface/response.js';
import type { ContextBudgetView } from '../core/surface/context.js';
import { readUsage } from './usage.js';
import { readToolFacts } from './facts.js';
import type { ToolFactsQuery, ToolFactPage } from './facts.js';
import { readToolValue } from './toolValue.js';
import type { ToolValueQuery, ToolValuePage } from './toolValue.js';
import { findInput } from './inputs.js';
import { listInputs } from './inputList.js';
import type { InputQuery, InputPage } from './inputList.js';
import type { InputView } from '../core/surface/inputs.js';
import type { UsageQuery, UsageView } from '../core/surface/usage.js';
import type { SessionHandle } from './public.js';

/** The action vocabulary every host authorization callback may see.

    `submit` decides the admission of a new input id (design-f12 D1); a
    replayed id keeps its original `read`. `configure` decides one explicit
    implementation rebind, ruled for the session's own bound principal. */
export type Action = 'create' | 'submit' | 'execute' | 'read' | 'cancel' | 'rewind' | 'delete' | 'configure';

export type { ToolAccess };

export type Access = {
  action: Action;
  channel: string;
  /** Null on channel-scoped decisions such as the authorized session list. */
  sessionId: string | null;
  principal: unknown;
  tool?: ToolAccess;
  /** Complete model key on model selection, model dispatch, and response-body reads. */
  model?: string;
  sources?: readonly string[];
  /** Trusted submitter snapshot. It never replaces `principal`.

      `submit` carries the identity this new admission is binding, and only
      when that attempt supplied one. `execute` carries the identity already
      frozen on the input that owns the call, attached by the tool path.
      The two are separate copies. Every other action omits the field. */
  submitter?: Submitter;
};

export type Authorize = (access: Access) => boolean | null | undefined;

export type ResolveCredential = (principal: unknown, credentialRef: string) => string;

const INPUT_STATUSES: readonly string[] = ['accepted', 'completed', 'failed', 'cancelled', 'blocked'];

/** Fixed grace added to a stopped input's own deadline while waiting for its driver.

    A provider or host callback may ignore cooperative cancellation, so
    cancel/close wait only this long; tests shrink the holder instead of
    waiting the production grace. */
const STOP_WAIT = { ms: 60_000 };

/** Bound on waiting for stopped driving work: its deadline plus one grace. */
export function stopWaitMs(deadlineAt: string | undefined): number {
  const remaining = deadlineAt === undefined ? 0 : Math.max(0, millisecondsUntil(deadlineAt));
  return remaining + STOP_WAIT.ms;
}

/** A saved stop decision; the first persisted one is the reason that wins.

    `requestId` names the input the decision stopped; a record written before
    decisions named their input carries none and addresses every unfinished
    input of the session. `queue` records what the caller asked to happen to
    the inputs still waiting when the decision was saved: only `preserve` is
    written, so every record without the field — including every one written
    before the parameter existed — already reads as the default `discard`. */
export type StopRecord = { status: 'cancelled'; requestId?: string; operationId?: string; requestedAt: string; queue?: 'preserve' };

/** Scope and queue choice, with an optional target for branching kinds. */
export type CancelScope = 'current-turn' | 'session';
export type QueueChoice = 'discard' | 'preserve';
export type CancelOptions = { scope?: CancelScope; queue?: QueueChoice; branchId?: string };

/** One same-branch main-conversation task, as the host may list or cancel it.

    The raw staged result stays off this view. Progress is the latest summary
    the task itself reported, and `stopUnconfirmed` means a requested stop has
    not been confirmed. */
export type BackgroundTaskListing = {
  readonly origin: {
    readonly taskId: string;
    readonly branchId: string;
    readonly conversationKey: string;
    readonly turnId: string;
    readonly requestId: string;
    readonly toolName: string;
    readonly allowDetach: boolean;
  };
  readonly expiresAt: string;
  readonly retention: 'turn' | 'session';
  readonly status: 'running' | 'stopping' | 'completed' | 'failed' | 'cancelled' | 'timed_out';
  readonly progress?: string;
  readonly stopUnconfirmed?: true;
};

/** Drop the staged result before a host sees the task. */
function backgroundListing(view: BackgroundTaskView): BackgroundTaskListing {
  return {
    origin: { ...view.origin },
    expiresAt: view.expiresAt,
    retention: view.retention,
    status: view.status,
    ...(view.progress === undefined ? {} : { progress: view.progress }),
    ...(view.stopUnconfirmed === true ? { stopUnconfirmed: true as const } : {}),
  };
}

/** Receipt of a session-scoped loop stop that precedes the first round.

    No round was cancelled, so this is not an input result: the session
    itself is stopped and the caller can see that the cancel was accepted. */
export type SessionStopReceipt = {
  sessionId: string;
  status: 'stopped';
  cancelRequested: true;
};

/** What produced a turn's terminal, which bounds how far the saved decision reaches.

    `judged` is the terminal the turn reached on its own — a failure, a
    deadline, a cancellation decided while it ran. `interrupted` is the
    finalize a crash forced, which lost whatever the turn would have judged;
    recovery is its only caller. */
export type FinalizeSource = 'judged' | 'interrupted';

const CANCEL_SCOPES: readonly string[] = ['current-turn', 'session'];
const CANCEL_QUEUES: readonly string[] = ['discard', 'preserve'];

/** Resolve one cancel's two orthogonal parameters against their defaults.

    `scope` is observable only where a schedule exists: `session` also ends a
    loop's future triggers, `current-turn` only finishes the round it named.
    No other kind has a future trigger to end, so the default is per kind —
    the session-wide cancel keeps covering a loop's schedule while every other
    kind keeps the only reading it ever had. `queue` decides what happens to
    the inputs still waiting; `discard` is the shape every stop record written
    before the parameter existed already carries by omitting the field.

    Both are public enums, so an unknown value is the existing `invalid-input`
    refusal rather than a new code. */
export function cancelChoices(kind: Channel['kind'], options: CancelOptions = {}): { scope: CancelScope; queue: QueueChoice } {
  const { scope, queue } = options;
  if (scope !== undefined && !CANCEL_SCOPES.includes(scope)) throw new ServiceError('invalid-input');
  if (queue !== undefined && !CANCEL_QUEUES.includes(queue)) throw new ServiceError('invalid-input');
  return { scope: scope ?? (kind === 'loop' ? 'session' : 'current-turn'), queue: queue ?? 'discard' };
}

/** The trusted schedule facts of one loop round, persisted on its input.

    They are written by the service, never by a submitter: `source` says the
    round was admitted by a schedule point, `scheduledAt` names that point,
    and `round` is the ordinal the round's conversations are scoped to. */
export type RoundOrigin = { scheduledAt: string; source: string; round: number };

export type WorkflowContinuation = { requestId: string; head: string };

export type AcceptedInput = {
  requestId: string;
  content: string;
  status: 'accepted';
  acceptedAt: string;
  deadlineAt?: string;
  /** The source input and fixed inherited head of an explicit continuation. */
  continuation?: WorkflowContinuation;
  /** The branch fixed by workflow admission; absent on generation/loop. */
  branchId?: string;
  /** The resolved selection this admission fixed, copied from the layer at commit. */
  selection?: ConfigurationValues;
} & Partial<RoundOrigin>;

export type TerminalInput = (
  | { requestId: string; content: string; status: 'completed'; output: unknown; acceptedAt: string; completedAt: string; deadlineAt?: string }
  | { requestId: string; content: string; status: 'failed'; code: string; details?: PublicDiagnostics; acceptedAt: string; failedAt: string; deadlineAt?: string }
  | { requestId: string; content: string; status: 'cancelled'; acceptedAt: string; cancelledAt: string; deadlineAt?: string }
  | { requestId: string; content: string; status: 'blocked'; code: string; acceptedAt: string; blockedAt: string; deadlineAt?: string }
) & { branchId?: string; continuation?: WorkflowContinuation; selection?: ConfigurationValues };

export type InputRecord = (AcceptedInput | TerminalInput) & Partial<RoundOrigin>;

export type SessionOptions = {
  sessionId: string;
  channel: Channel;
  provider: Provider;
  model: ProviderModel;
  journal: Journal;
  protocol: ProviderProtocol;
  tools: ReadonlyMap<string, ToolDefinition>;
  /** The resolved runtime binding of each workflow configuration, by name. */
  configurations?: ReadonlyMap<string, WorkflowBinding>;
  /** The resolved runtime binding of an interactive channel's delegation. */
  delegation?: DelegationBinding;
  authorize: Authorize;
  resolveCredential: ResolveCredential;
  principal: unknown;
  /** The deployed implementation identity this server's channel presents. */
  availableHash: string;
  /** Optional create metadata; saved inside the first initialization batch. */
  metadata?: unknown;
  createdAt: string;
};

export type RestoreOptions = Omit<SessionOptions, 'createdAt'>;

/** What one explicit rebind confirms: the snapshot it expects and the deployment it accepts. */
export type RebindRequest = { expectedHead: unknown; implementationHash: unknown };

/** What one configuration replacement names: the branch its caller read.

    Omission is the only way to say "this session has no branch"; an explicit
    id on generation or loop is `unsupported-capability`. */
export type ConfigureOptions = { branchId?: string };

/** Whether the committed current marker still equals the caller's whole snapshot.

    The comparison is the exact `{branchId, head}` pair, never the head alone:
    an empty new branch still points at the node it forked from, so a request
    that only the head still matches is stale and must not rebind again. */
function currentMatches(record: Record<string, unknown>, expected: BranchRef): boolean {
  return Object.keys(record).length === 2 && record.branchId === expected.branchId && record.head === expected.head;
}

/** Pass one action decision to the host callback.

    `true` allows, `false` denies (forbidden), and any other value means the
    current decision is unavailable: execution blocks instead of failing. */
export function authorityDecision(authorize: Authorize, access: Access): boolean | null {
  const allowed = authorize(access);
  if (allowed === true) return true;
  if (allowed === false) return false;
  return null;
}

/** Require an allowing decision; denial and unavailability are distinct failures. */
export function requireAuthority(authorize: Authorize, access: Access): void {
  const decision = authorityDecision(authorize, access);
  if (decision === true) return;
  if (decision === false) throw new ServiceError('forbidden', 403);
  throw new ServiceError('authorization-unavailable', 503);
}

/** The turn record currently addressing the main conversation. */
function mainTurn(interactive: InteractiveSession): import('../core/conversation/turn.js').TurnRecord | null {
  return interactive.currentTurn();
}

/** The supervision status of the main conversation. */
function mainStatus(interactive: InteractiveSession): ConversationStatus {
  if (interactive.active !== null) return 'working';
  const last = interactive.currentTurn();
  if (last === null || last.status === 'blocked') return 'working';
  if (last.status === 'completed') return 'completed';
  if (last.status === 'cancelled') return 'cancelled';
  return 'failed';
}

/** Adopt one replayed stop decision; a malformed one is session corruption.

    The replay keeps the record as written, `queue` included: the choice is a
    fact of the decision, and only the deciding side ever wrote it. */
function adoptedStop(value: unknown): StopRecord | null {
  if (value === undefined) return null;
  if (!isJsonObject(value) || typeof value.status !== 'string') throw new ServiceError('corrupt-session', 503);
  if (value.requestId !== undefined && typeof value.requestId !== 'string') throw new ServiceError('corrupt-session', 503);
  if (value.operationId !== undefined && (typeof value.operationId !== 'string' || value.operationId === '' || value.requestId !== undefined)) {
    throw new ServiceError('corrupt-session', 503);
  }
  return value as StopRecord;
}

/** Check one replay shape of the loop round fields; absent keeps a plain input. */
function validOrigin(record: Record<string, unknown>): boolean {
  if (record.source === undefined && record.scheduledAt === undefined && record.round === undefined) return true;
  if (typeof record.source !== 'string' || typeof record.scheduledAt !== 'string') return false;
  return Number.isSafeInteger(record.round) && (record.round as number) >= 1;
}

/** Check the replay shape of one input record against its journal key.

    Only the fields the session reads back are required: the identity, the
    status vocabulary and the admitted content a recovery reuses. Settled
    terminals additionally need their output or code, which `submissionView`
    checks. */
function validInputRecord(record: unknown, requestId: string): boolean {
  if (!isJsonObject(record) || record.requestId !== requestId) return false;
  if (typeof record.content !== 'string') return false;
  if (record.branchId !== undefined && (typeof record.branchId !== 'string' || record.branchId === '')) return false;
  if (record.continuation !== undefined && (!isJsonObject(record.continuation)
    || typeof record.continuation.requestId !== 'string' || record.continuation.requestId === ''
    || typeof record.continuation.head !== 'string' || record.continuation.head === ''
    || typeof record.branchId !== 'string')) return false;
  if (!INPUT_STATUSES.includes(record.status as string)) return false;
  if (!validOrigin(record)) return false;
  if (record.status === 'completed') return 'output' in record;
  if (record.status === 'failed' || record.status === 'blocked') return typeof record.code === 'string';
  return true;
}

/** The cause one workflow terminal gives its interrupted investigations. */
/** UTF-8 bytes of one journal line, or infinity when it cannot be spelled. */
function journalLineBytes(seq: number, changes: readonly Change[]): number {
  try {
    const text = `${JSON.stringify({ version: 1, seq, changes }, persistableReplacer)}\n`;
    return Buffer.byteLength(text, 'utf8');
  } catch {
    return Number.POSITIVE_INFINITY;
  }
}

function closureCode(terminal: TerminalInput): string {
  if (terminal.status === 'failed' || terminal.status === 'blocked') return terminal.code;
  return terminal.status;
}

/** Keep the admission's branch and loop round facts on a replacement terminal. */
function keepOrigin(record: InputRecord): Partial<RoundOrigin> & { branchId?: string; continuation?: WorkflowContinuation } {
  const origin: Partial<RoundOrigin> & { branchId?: string; continuation?: WorkflowContinuation } = {};
  if (record.branchId !== undefined) origin.branchId = record.branchId;
  if (record.continuation !== undefined) origin.continuation = record.continuation;
  if (record.scheduledAt !== undefined) origin.scheduledAt = record.scheduledAt;
  if (record.source !== undefined) origin.source = record.source;
  if (record.round !== undefined) origin.round = record.round;
  return origin;
}

/** Whether one channel kind runs its work through the workflow strategy. */
function pathWorkflow(channel: Channel): boolean {
  return channel.kind === 'workflow' || channel.kind === 'loop';
}

/** Restore the recall synthesis choice captured when this session was created.

    Older records have no snapshot field and default to false, rather than
    adopting a later deployment's declaration. */
function restoredRecallSynthesis(value: unknown): boolean {
  if (value === undefined) return false;
  if (!isJsonObject(value)) throw new ServiceError('corrupt-session', 503);
  const keys = Reflect.ownKeys(value);
  if (keys.length !== 1 || keys[0] !== 'synthesis' || typeof value.synthesis !== 'boolean') {
    throw new ServiceError('corrupt-session', 503);
  }
  return value.synthesis;
}

/** Restore the tool-batch limit and recall choice captured when this session was created.

    Older records have no snapshot field and therefore retain the consumer
    defaults (concurrency 1, synthesis false), rather than adopting a later
    deployment's declaration. */
function restoredToolConcurrency(channel: Channel, value: unknown, recallValue?: unknown): Channel {
  if (channel.kind === 'generation') return channel;
  const maxConcurrentTools = value === undefined ? 1 : value;
  if (typeof maxConcurrentTools !== 'number' || !Number.isSafeInteger(maxConcurrentTools) || maxConcurrentTools < 1) {
    throw new ServiceError('corrupt-session', 503);
  }
  return {
    ...channel,
    limits: { ...channel.limits, maxConcurrentTools },
    recall: { synthesis: restoredRecallSynthesis(recallValue) },
  };
}

/** Give a new session its own copy of the declared channel limits and recall choice. */
function captureSessionChannel(channel: Channel): Channel {
  if (channel.kind === 'generation') return channel;
  return {
    ...channel,
    limits: { ...channel.limits },
    ...(channel.recall === undefined ? {} : { recall: { synthesis: channel.recall.synthesis } }),
  };
}

/** Copy only the sources of the resolved, dispatchable user-tool surfaces. */
function captureToolSources(options: RestoreOptions): Record<string, readonly string[]> {
  const selected = new Map<string, ToolDefinition>();
  if (options.channel.kind === 'interactive') {
    for (const name of options.channel.tools) {
      const tool = options.tools.get(name);
      if (tool !== undefined) selected.set(name, tool);
    }
  }
  for (const binding of options.configurations?.values() ?? []) {
    for (const tool of binding.tools) selected.set(tool.name, tool);
  }
  for (const binding of options.delegation?.targets.values() ?? []) {
    for (const tool of binding.tools) selected.set(tool.name, tool);
  }
  const sources = new Map<string, readonly string[]>();
  for (const [name, tool] of selected) sources.set(name, [...new Set(tool.sources)]);
  for (const name of RESERVED_TOOL_NAMES) sources.set(name, []);
  return Object.fromEntries(sources);
}

/** Write coordination for one session: its inputs, its open work and its journal.

    A host reaches a session through `SessionHandle` in [public.ts](public.ts);
    everything below beyond that contract — the journal, the admitted-input and
    submission registries, the commit paths and the execution state — is the
    session's own coordination surface for the layers that drive it. */
export class Session implements SessionHandle {
  readonly sessionId: string;
  readonly channel: Channel;
  readonly provider: Provider;
  readonly model: ProviderModel;
  readonly journal: Journal;
  readonly protocol: ProviderProtocol;
  /** The server registry. Refresh replaces the map; a driving turn keeps the copy it captured. */
  tools: ReadonlyMap<string, ToolDefinition>;
  /** Every configured conversation of this session, by configuration name. */
  configurations: ReadonlyMap<string, WorkflowBinding>;
  readonly authorize: Authorize;
  readonly resolveCredential: ResolveCredential;
  readonly principal: unknown;
  readonly createdAt: string;
  /** The deployed implementation identity this server's channel presents.

      A fresh session is born bound to it (the init batch persists the first
      binding snapshot); restore replaces the bound hash with the persisted
      record's value — or null for journals written before bindings. Refresh
      recomputes the presented hash; the bound hash stays until an explicit
      rebind. */
  availableHash: string;
  /** The binding the session recorded; null keeps its original reopen behaviour. */
  boundHash: string | null;
  /** Skill text captured beside the journal. Open, recover and rebind only read this. */
  readonly skillSnapshot: Readonly<Record<string, string>>;
  /** Discoverable metadata frozen with that snapshot. Empty means this session has no discovery. */
  readonly skillCatalog: { readonly entries: readonly { readonly id: string; readonly description: string; readonly whenToUse: string }[]; readonly catalogBudgetTokens: number };
  readonly submissions = new Map<string, Submission>();
  /** The interactive state; null for every other channel kind. */
  readonly interactive: InteractiveSession | null;
  /** The workflow state of a workflow session or of one loop round's work. */
  readonly workflow: WorkflowSession | null;
  /** The schedule state of a loop session; null for every other channel kind. */
  readonly loop: LoopSession | null;
  /** Delegation state; only a channel that declared one owns it. */
  readonly delegation: DelegationState | null;
  /** The one in-memory background task table. Null keeps both experiments closed.

      An interactive channel that declared `background` or project 2
      `toolScheduling` has one. Tool scheduling alone still gets the table:
      services need a quota even when the host did not declare project 1.
      The main conversation and every delegation child share it. The default
      quota is 8; a declared `background.maxTasks` wins when both are set. */
  readonly background: BackgroundTasks | null;
  /** Every admitted input record, by request id; a loop admits one per round. */
  readonly inputs = new Map<string, InputRecord>();
  inputRecord: InputRecord | null = null;
  /** Set once the session begins closing: a started close is not a fork boundary. */
  closing = false;
  private stop: StopRecord | null = null;
  private recovering: Submission | null = null;
  /** The submission a recovery-owned summary resume still drives. */
  private summaryResume: Submission | null = null;
  manualDriver: Submission | null = null;

  private readonly attemptObservations = new AttemptObservations();

  /** @internal Actual tool work still owned by this process.

      Project 2 ordinary host work stays here until that work's own promise
      settles. Ending or stopping the turn does not drop the entry. */
  readonly activeToolCalls = new Set<string>();

  /** Wakes project 2 exit waits. Release is the only signal; nothing polls. */
  private readonly toolExitWaiters = new Set<() => void>();

  /** @internal Existing committed observations of this session, whatever scope. */
  readonly watchers = new Set<WatchRegistration>();

  /** @internal Register actual entry only; this grants no dispatch permission.

      The returned function is the physical exit and releases once. A second
      call does not wake waiters again. */
  trackTool(callRef: string): () => void {
    this.activeToolCalls.add(callRef);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.activeToolCalls.delete(callRef);
      if (this.toolExitWaiters.size === 0) return;
      for (const wake of [...this.toolExitWaiters]) wake();
    };
  }

  /** Whether this live channel opted into project 2. */
  private projectScheduling(): boolean {
    return this.channel.kind === 'interactive' && this.channel.toolScheduling !== undefined;
  }

  /** One physically entered project 2 call that still holds an ordinary slot.

      Attribution is the persisted `schedule.batchRef` and that answer's owner.
      A ready service is stored as `backgrounded` and is not an ordinary job.
      A call with no `schedule` is outside this experiment, including a
      project 1 handoff. A missing owner still counts as physical work for
      maintenance; the turn gate requires the conversation and does not
      exempt the turn being entered. */
  private ordinaryScheduledCall(callRef: string): { conversationKey?: string; turnId?: string } | undefined {
    if (!this.projectScheduling()) return undefined;
    const call = this.journal.records.get(`call:${callRef}`);
    if (!isJsonObject(call) || call.status === 'backgrounded' || !isJsonObject(call.schedule)) return undefined;
    const batchRef = call.schedule.batchRef;
    if (typeof batchRef !== 'string') return undefined;
    const request = this.journal.records.get(`request:${batchRef}`);
    if (!isJsonObject(request) || !isJsonObject(request.owner)) return {};
    const conversationKey = request.owner.conversationKey;
    const turnId = request.owner.turnId;
    return {
      ...(typeof conversationKey === 'string' && conversationKey !== '' ? { conversationKey } : {}),
      ...(typeof turnId === 'string' && turnId !== '' ? { turnId } : {}),
    };
  }

  /** @internal Project 2 ordinary host work this process still owns.

      Ready services are omitted. `whenIdle` does not read this; maintenance
      does, through `backgroundResourcesActive`. */
  schedulingResourcesActive(): boolean {
    for (const callRef of this.activeToolCalls) {
      if (this.ordinaryScheduledCall(callRef) !== undefined) return true;
    }
    return false;
  }

  /** Ordinary project 2 work already admitted for this conversation.

      The entering turn is not an exemption. A new driver calls this before
      it dispatches any tool of its own, including when it re-enters a turn
      whose previous drive left host work running. */
  private priorScheduledActive(conversationKey: string): boolean {
    for (const callRef of this.activeToolCalls) {
      const owner = this.ordinaryScheduledCall(callRef);
      if (owner?.conversationKey === conversationKey) return true;
    }
    return false;
  }

  /** Wait until this conversation no longer owns ordinary project 2 host work.

      The driver passes the turn it is about to start and calls this before
      that turn dispatches anything. Project 2 only: every other channel
      returns without reading `activeToolCalls`. A blocking call is still in
      that set, its record has `schedule.batchRef`, and
      `request:<batchRef>.owner.conversationKey` is this conversation. The
      same turn is included; `turnId` names the drive being entered and does
      not filter leftovers out. `status: 'backgrounded'` is a ready service
      and does not block. The wait wakes when `trackTool` releases that call.
      An aborted `signal` rejects `cancelled`. A `deadlineAt` that arrives
      before the shared 5s grace rejects `deadline`. Work still running when
      the grace ends rejects `stop-unconfirmed`. The grace is measured from
      this call, so the wait cannot run forever. */
  async waitForPriorScheduledTools(conversationKey: string, turnId: string, signal: AbortSignal, deadlineAt?: string): Promise<void> {
    if (typeof conversationKey !== 'string' || conversationKey === '' || typeof turnId !== 'string' || turnId === ''
      || !(signal instanceof AbortSignal) || (deadlineAt !== undefined && typeof deadlineAt !== 'string')) {
      throw new ServiceError('invalid-input');
    }
    if (!this.projectScheduling()) return;
    if (this.closing || this.journal.closed) throw new ServiceError('session-closed', 503);
    if (signal.aborted) throw new ServiceError('cancelled');
    if (deadlineAt !== undefined && expired(deadlineAt)) throw new ServiceError('deadline');
    if (!this.priorScheduledActive(conversationKey)) return;
    await new Promise<void>((resolve, reject) => {
      let done = false;
      const finish = (error?: ServiceError): void => {
        if (done) return;
        done = true;
        timer.cancel();
        signal.removeEventListener('abort', onAbort);
        this.toolExitWaiters.delete(onExit);
        if (error === undefined) resolve();
        else reject(error);
      };
      const onExit = (): void => {
        if (!this.priorScheduledActive(conversationKey)) finish();
      };
      const onAbort = (): void => finish(new ServiceError('cancelled'));
      const remaining = deadlineAt === undefined ? BACKGROUND_STOP_CONFIRM_MS : Math.max(0, millisecondsUntil(deadlineAt));
      const limit = Math.min(BACKGROUND_STOP_CONFIRM_MS, remaining);
      const timer = callLater(limit, () => {
        if (!this.priorScheduledActive(conversationKey)) {
          finish();
          return;
        }
        finish(deadlineAt !== undefined && expired(deadlineAt)
          ? new ServiceError('deadline')
          : new ServiceError('stop-unconfirmed', 503));
      });
      signal.addEventListener('abort', onAbort, { once: true });
      this.toolExitWaiters.add(onExit);
      onExit();
    });
  }

  /** Exact identity supplied by the dispatch that registered this attempt. */
  attemptObservation(requestRef: string, number: number) {
    const observation = this.attemptObservations.handle(requestRef, number);
    // 唤醒属于同一观察所有者的本地事件,不是第二条总线;句柄不回调用户。
    observation.bindPreview(requestRef, number, () => notifyPreview(this, requestRef, number));
    return observation;
  }

  /** Propagate an earlier included deadline to streams and waiters already on this tree. */
  tightenTreeDeadline(requestId: string, deadlineAt: string): void {
    for (const entry of this.previewObservations()) {
      const request = this.journal.records.get(`request:${entry.requestRef}`);
      if (isJsonObject(request) && isJsonObject(request.owner) && request.owner.submissionId === requestId) {
        entry.observation.tightenDeadline(deadlineAt);
      }
    }
    this.background?.tightenDeadline(requestId, deadlineAt);
    if (this.delegation !== null) notify(this.delegation);
  }

  /** @internal One existing attempt observation, without registering a new one. */
  findAttemptObservation(requestRef: string, number: number) {
    return this.attemptObservations.find(requestRef, number);
  }

  /** @internal The registry's preview observations with their identities. */
  previewObservations() {
    return this.attemptObservations.previews();
  }

  /** @internal Read only existing dispatch observations at a fixed records boundary. */
  activeRequestRefs(records: ReadonlyMap<string, unknown>): readonly string[] {
    return this.attemptObservations.activeRefs(records);
  }

  constructor(options: SessionOptions) {
    this.sessionId = options.sessionId;
    this.channel = options.channel;
    this.provider = options.provider;
    this.model = options.model;
    this.journal = options.journal;
    this.protocol = options.protocol;
    this.tools = options.tools;
    this.configurations = options.configurations ?? new Map();
    this.authorize = options.authorize;
    this.resolveCredential = options.resolveCredential;
    this.principal = options.principal;
    this.createdAt = options.createdAt;
    this.availableHash = options.availableHash;
    this.boundHash = options.availableHash;
    const loadedSkills = loadSnapshot(options.journal.path);
    this.skillSnapshot = loadedSkills.bodies;
    this.skillCatalog = { entries: loadedSkills.entries, catalogBudgetTokens: loadedSkills.catalogBudgetTokens };
    const channel = options.channel;
    const declared = channel.kind === 'interactive' ? channel.background : undefined;
    const scheduling = channel.kind === 'interactive' && channel.toolScheduling !== undefined;
    this.background = declared === undefined && !scheduling ? null : new BackgroundTasks(declared?.maxTasks ?? 8);
    this.delegation = this.buildDelegation(channel, options.delegation);
    this.interactive = channel.kind === 'interactive' ? new InteractiveSession(this, channel) : null;
    this.loop = channel.kind === 'loop' ? new LoopSession(this, channel) : null;
    this.workflow = pathWorkflow(channel) ? new WorkflowSession(this, channel as WorkflowChannel, options.configurations ?? new Map()) : null;
  }

  /** Build the delegation state of a channel that declared one. */
  private buildDelegation(channel: Channel, binding: DelegationBinding | undefined): DelegationState | null {
    if (channel.kind === 'generation' || binding === undefined || channel.delegation === undefined) return null;
    return new DelegationState(this.delegationPort(channel), channel.delegation, binding.targets);
  }

  /** The structural port the delegation subsystem drives this session through.

      An interactive session binds its main conversation; a workflow session
      has none and serves its investigations as tree entries instead. */
  private delegationPort(channel: InteractiveChannel | WorkflowChannel | LoopChannel): DelegationPort {
    const session = this;
    const interactive = (): InteractiveSession => {
      const state = session.interactive;
      if (state === null) throw new ServiceError('corrupt-session', 503);
      return state;
    };
    return {
      channel,
      protocol: this.protocol,
      registry: this.tools,
      journalPath: this.journal.path,
      records: this.journal.records,
      main: channel.kind === 'interactive' ? {
        status: () => mainStatus(interactive()),
        turnId: () => mainTurn(interactive())?.turnId ?? null,
        requestId: () => mainTurn(interactive())?.requestId ?? null,
        history: () => interactive().history,
        source: () => ({ configuration: channel, model: session.model, provider: session.provider }),
      } : null,
      investigations: () => session.workflow?.delegationEntries() ?? [],
      historyConversations: entries => historyConversations(session, entries),
      readHistory: key => readHistory(session, captureHistory(session), key),
      readContext: (key, throughIndex) => readContext(session, captureHistory(session), key, throughIndex),
      check: (action, model) => this.check(action, model),
      toolDecision: (action, tool, sources) => this.toolDecision(action, tool, sources),
      sourceDecision: sources => this.sourceDecision(sources),
      ...(session.background === null ? {} : {
        background: session.background,
        backgroundBranch: () => currentBranch(session.journal.records),
      }),
      readRecords: (untilCommit, branchId, head) => captureHistory(session, { untilCommit, branchId, head }).records,
      pathRecords: () => captureHistory(session).records,
      secretFor: provider => this.secretFor(provider),
      signalFor: requestId => this.submissions.get(requestId)?.signal ?? new AbortController().signal,
      deadlineFor: requestId => this.deadlineOf(requestId),
      inputSettled: requestId => this.inputSettled(requestId),
      trackTool: ref => this.trackTool(ref),
      attemptObservation: (ref, number) => this.attemptObservation(ref, number),
      recordAttempt: (requestId, requestRef, attempt) => this.recordDelegationAttempt(requestId, requestRef, attempt),
      selectionFor: requestId => this.selectionFor(requestId),
      commitModel: (requestId, changes) => {
        const state = this.delegation;
        if (state === null) throw new ServiceError('corrupt-session', 503);
        return this.commitOwnedModel(requestId, changes, batch => state.commit(batch));
      },
      admitTools: (requestId, calls) => this.admitOwnedTools(requestId, calls),
      toolCeiling: requestId => this.ownedToolCeiling(requestId),
      failTree: (requestId, code) => this.failOwnedTree(requestId, code),
      blockOwner: requestId => this.blockOwnedInput(requestId),
      outbound: request => skillOutbound(this, request),
      authorizeSources: request => this.authorizeAnswerSources(request),
      recall: execution => runRecall(this, execution),
      recoveryBytes: pending => this.previewRecoveryBytes(pending),
      skillCatalog: () => this.skillCatalog,
    };
  }

  /** Create one session: the initialization batch commits before the object is used. */
  static create(options: RestoreOptions): Session {
    const createdAt = now();
    const channel = captureSessionChannel(options.channel);
    const sessionRecord: Record<string, unknown> = {
      sessionId: options.sessionId,
      channel: channel.name,
      kind: channel.kind,
      contentVersion: channel.version,
      owner: options.principal,
      createdAt,
      toolSources: captureToolSources(options),
    };
    if (channel.kind !== 'generation') {
      sessionRecord.maxConcurrentTools = channel.limits.maxConcurrentTools ?? 1;
      if (channel.recall !== undefined) sessionRecord.recall = { synthesis: channel.recall.synthesis };
    }
    // The optional create metadata is part of the same atomic batch: session
    // identity, owner and metadata are one committed fact. An omitted or null
    // metadata keeps the record without the key.
    if (options.metadata !== undefined && options.metadata !== null) sessionRecord.metadata = options.metadata;
    // The declaration projection and its host defaults freeze here. A channel
    // that opened nothing writes no field, so a journal that predates it reads
    // as the empty surface instead of falling back to the current channel.
    if (channel.configuration !== undefined) sessionRecord.configuration = clone(channel.configuration);
    // Scan before the init batch. A rejected directory writes no session record.
    captureSkills(channel, sessionRecord, options.journal.path);
    const init: Change[] = [{ id: 'session', value: sessionRecord }];
    if (channel.kind === 'interactive') init.push(...conversationInit(channel.instructions, createdAt));
    // Born bound: the creation-time binding snapshot commits atomically in
    // the same initial batch, after the business facts, before the timeline.
    init.push({ id: BINDING_KEY, value: bindingRecord(options.availableHash, createdAt) });
    const session = new Session({ ...options, channel, createdAt });
    session.appendBusiness(init, channel.kind === 'interactive' ? 'interactive-start' : undefined);
    session.interactive?.adoptBatch(init);
    return session;
  }

  /** Reopen one session from its replayed journal records. */
  static restore(options: RestoreOptions): Session {
    const created = options.journal.records.get('session');
    if (!isJsonObject(created) || typeof created.createdAt !== 'string') {
      throw new ServiceError('corrupt-session', 503);
    }
    const channel = restoredToolConcurrency(options.channel, created.maxConcurrentTools, created.recall);
    const session = new Session({ ...options, channel, createdAt: created.createdAt });
    const binding = options.journal.records.get(BINDING_KEY);
    // A journal written before bindings existed carries none: it keeps its
    // original reopen behaviour instead of inventing a bound identity.
    session.boundHash = binding === undefined ? null : checkedBinding(binding).boundHash;
    session.stop = adoptedStop(options.journal.records.get('stop'));
    if (channel.kind === 'interactive') {
      session.interactiveState().reopen();
      if (session.delegation !== null) adoptChildren(session.delegation);
      return session;
    }
    if (pathWorkflow(channel)) session.restoreWorkflowState(options);
    else session.adoptInputs(options);
    return session;
  }

  /** Rebuild the checkpoint, its live investigations and every admitted input.

      A loop session also adopts its schedule: the timer is derived from it,
      never from the order records happened to replay in. */
  private restoreWorkflowState(options: RestoreOptions): void {
    const records = this.channel.kind === 'workflow' ? captureHistory(this).records : options.journal.records;
    this.workflowState().restore(records.get(WORKFLOW_KEY));
    this.adoptInputs(options);
    this.loop?.restore(options.journal.records.get(LOOP_KEY));
    if (this.delegation !== null) adoptChildren(this.delegation);
  }

  /** Adopt every replayed input record under its own journal key.

      Walk keys first and materialize only `input:` records. A hydrate-path
      open keeps closed history physical until a value is touched; iterating
      the whole map would parse every latest line and put the dense replay
      cost back on the open path. Key order is unchanged. */
  private adoptInputs(options: RestoreOptions): void {
    for (const key of options.journal.records.keys()) {
      if (!key.startsWith('input:')) continue;
      this.adoptInput(key.slice('input:'.length), options.journal.records.get(key));
    }
  }

  /** Adopt one replayed input; settled records publish, others await recover().

      A loop session keeps every round addressable, so an interrupted round is
      recovered from its own record instead of the latest one standing in for
      it. At most one round can still hold a schedule, so the first unfinished
      input is the one recovery resumes. A workflow only selects inputs
      admitted by its current branch; inherited accepted ancestors stay idle. */
  private adoptInput(requestId: string, record: unknown): void {
    if (!validInputRecord(record, requestId)) throw new ServiceError('corrupt-session', 503);
    const adopted = record as InputRecord;
    this.inputs.set(requestId, adopted);
    const currentInput = this.channel.kind !== 'workflow' || adopted.branchId === checkedTimeline(this.journal.records).current?.branchId;
    if (currentInput) this.inputRecord = adopted;
    const submission = new Submission(requestId);
    if (SETTLED.includes(adopted.status)) submission.finish(submissionView(adopted));
    else if (currentInput && this.recovering === null) this.recovering = submission;
    this.submissions.set(requestId, submission);
  }

  /** Check one action against the host authorization callback. */
  check(action: Action, model?: string): void {
    requireAuthority(this.authorize, {
      action,
      channel: this.channel.name,
      sessionId: this.sessionId,
      principal: this.principal,
      ...(model === undefined ? {} : { model }),
    });
  }

  /** Authorize one new input. A carried submitter is an independent snapshot. */
  private authorizeSubmit(submitter?: Submitter): void {
    requireAuthority(this.authorize, {
      action: 'submit',
      channel: this.channel.name,
      sessionId: this.sessionId,
      principal: this.principal,
      ...(submitter === undefined ? {} : { submitter: { namespace: submitter.namespace, id: submitter.id } }),
    });
  }

  /** Replay one admitted id after the current read.

      The identity is copied before the read callback, so that callback cannot
      change the comparison. A missing or different binding conflicts and
      writes nothing. Omitting it keeps the original read-only replay. */
  replaySubmit(requestId: string, submitter?: Submitter): Submission | undefined {
    const existing = this.submissions.get(requestId);
    if (existing === undefined) return undefined;
    const claimed = submitter === undefined ? undefined : { namespace: submitter.namespace, id: submitter.id };
    this.check('read');
    if (claimed !== undefined) this.conflictUnlessBound(requestId, claimed);
    return existing;
  }

  /** The first admission's submitter, or a conflict when this attempt differs. */
  private conflictUnlessBound(requestId: string, submitter: Submitter): void {
    const bound = this.interactive?.inputs.get(requestId)?.submitter;
    if (bound !== undefined && bound.namespace === submitter.namespace && bound.id === submitter.id) return;
    throw new ServiceError('submitter-conflict', 409);
  }

  /** Check the execute action without deciding it: false denies, null is unknown. */
  executeDecision(model?: string): boolean | null {
    return authorityDecision(this.authorize, {
      action: 'execute',
      channel: this.channel.name,
      sessionId: this.sessionId,
      principal: this.principal,
      ...(model === undefined ? {} : { model }),
    });
  }

  /** Decide one tool action on the facts that action actually carries.

      `tool.arguments` is what the action uses — a dispatch's prepared
      snapshot, an evidence read's own prepared arguments — and `sources` is
      the declared material scope behind it, so the host decides per resource
      rather than per action name. */
  toolDecision(action: 'execute' | 'read', tool: ToolAccess, sources: readonly string[], submitter?: Submitter): boolean | null {
    return authorityDecision(this.authorize, {
      action,
      channel: this.channel.name,
      sessionId: this.sessionId,
      principal: this.principal,
      tool: submitter === undefined ? tool : { name: tool.name, arguments: clone(tool.arguments) },
      sources,
      ...(submitter === undefined ? {} : { submitter: clone(submitter) }),
    });
  }

  /** The host's current read decision for one bare material source set.

      Delivery and consumption authorize the sources a message froze, not the
      tool that produced them, so the access names no tool: a receiver need
      not be able to execute the original producer. */
  sourceDecision(sources: readonly string[]): boolean | null {
    return authorityDecision(this.authorize, {
      action: 'read',
      channel: this.channel.name,
      sessionId: this.sessionId,
      principal: this.principal,
      sources: [...sources],
    });
  }

  /** Require an allowing decision for one tool action; denial and unknown differ.

      Callers that already hold a call's frozen sources pass them. Omitting
      them keeps the live declaration, which is what an in-registry execute
      or a workflow fact read still asks. */
  checkTool(action: 'read' | 'execute', tool: ToolAccess, sources?: readonly string[]): void {
    const decision = this.toolDecision(action, tool, sources ?? this.sourcesOf(tool.name));
    if (decision === true) return;
    if (decision === false) throw new ServiceError('forbidden', 403);
    throw new ServiceError('authorization-unavailable', 503);
  }

  /** Move this live session onto a refreshed registration.

      The maps are replaced, not mutated, so a turn or investigation that
      already captured its definitions keeps that object. The next turn,
      investigation or delegated child reads these fields. The bound hash
      stays — accepting the new identity is still an explicit rebind. */
  adoptRegistration(registry: ReadonlyMap<string, ToolDefinition>, configurations: ReadonlyMap<string, WorkflowBinding>, availableHash: string, targets: ReadonlyMap<string, WorkflowBinding> | undefined): void {
    this.tools = registry;
    this.configurations = configurations;
    this.availableHash = availableHash;
    if (targets !== undefined) this.delegation?.replaceFace(targets, registry);
    this.workflow?.replaceConfigurations(configurations);
    this.interactive?.rebindTools();
  }

  /** The declared material sources of one tool name, across the session surface.

      A fact read may address a call an investigation or a delegated child made
      with a configured tool the main channel never declared, so the name
      resolves against every conversation tool this session can dispatch. */
  sourcesOf(name: string): readonly string[] {
    const declared = this.tools.get(name);
    if (declared !== undefined) return declared.sources;
    for (const binding of this.conversationBindings()) {
      const configured = binding.tools.find(tool => tool.name === name);
      if (configured !== undefined) return configured.sources;
    }
    return [];
  }

  /** Every resolved conversation binding of this session, in declaration order. */
  private conversationBindings(): WorkflowBinding[] {
    return [...this.configurations.values(), ...(this.delegation?.targets.values() ?? [])];
  }

  /** Return the absolute deadline persisted at submit, if the channel set one. */
  deadlineAt(): string | undefined {
    return this.inputRecord?.deadlineAt;
  }

  /** Accept one business input; identical request ids are idempotent.

      A loop session owns exactly one fixed external input: its first submit
      commits the input, the first checkpoint and the schedule as one fact and
      runs the first round at once. Every later round is admitted by the
      service at its own fixed point, never by another external submit. */
  async submit(requestId: string, content: string, options: SubmitOptions = {}): Promise<Submission> {
    const existing = this.submissions.get(requestId);
    if (existing !== undefined) {
      // Copy the carried identity, or stage its shape error, before read can
      // mutate the caller's options. A refused read still wins; the staged
      // shape error is reported only after read allows.
      let submitter: Submitter | undefined;
      let invalid: ServiceError | undefined;
      try {
        submitter = carriedSubmitter(options);
      } catch (error) {
        if (!(error instanceof ServiceError)) throw error;
        invalid = error;
      }
      this.check('read');
      if (invalid !== undefined) throw invalid;
      if (submitter !== undefined) this.conflictUnlessBound(requestId, submitter);
      return existing;
    }
    if (!isJsonObject(options)) throw new ServiceError('invalid-input');
    const mode = options.mode;
    if (mode !== undefined && mode !== 'followUp' && mode !== 'steer' && mode !== 'interrupt') throw new ServiceError('invalid-input');
    const turnId = options.turnId;
    if (mode === 'interrupt') {
      if (typeof turnId !== 'string' || turnId === '' || 'queue' in options || 'scope' in options) throw new ServiceError('invalid-input');
      if (options.branchId !== undefined && (typeof options.branchId !== 'string' || options.branchId === '')) throw new ServiceError('invalid-branch-id');
      validateInput(requestId, content);
      const submitter = carriedSubmitter(options);
      const interactive = this.interactive;
      if (interactive === null || submitter !== undefined) throw new ServiceError('unsupported-capability');
      const entryBranch = currentBranch(this.journal.records);
      const branchId = options.branchId ?? entryBranch;
      const candidate = interactive.interruptCandidate(turnId);
      return interactive.submitInterrupt(requestId, content, branchId, turnId, entryBranch, candidate, () => this.authorizeSubmit());
    }
    if ('turnId' in options) throw new ServiceError('invalid-input');
    const interactive = this.interactive;
    if (mode === 'steer' && interactive === null) throw new ServiceError('unsupported-capability');
    validateInput(requestId, content);
    const submitter = carriedSubmitter(options);
    // Only a new interactive followUp can freeze a submitter. Steer and every
    // other channel keep their original admission when the field is absent.
    if (submitter !== undefined && (mode === 'steer' || interactive === null)) throw new ServiceError('unsupported-capability');
    // New-ID submit authorization sits after the idempotency lookup and
    // input-shape validation but before every host staging callback and
    // business check: a deny or unknown decision must cost zero appends and
    // zero callbacks (design-f12 D1); the replay path above stays `read`.
    this.authorizeSubmit(submitter);
    // That callback can admit this id before the branch is resolved. Compare a
    // carried identity under the current read first, so a bad or stale branch
    // cannot precede it. An attempt without one keeps the original order.
    if (submitter !== undefined) {
      const claimed = this.replaySubmit(requestId, submitter);
      if (claimed !== undefined) return claimed;
    }
    if (interactive !== null && !this.submissions.has(requestId)) this.requireNoManual();
    const branchId = branchForSubmit(this.channel.kind, this.journal.records, options);
    if (interactive !== null) return interactive.submit(requestId, content, branchId, mode, submitter);
    if (this.submissions.size > 0) throw new ServiceError('input-limit', 409);
    const loop = this.loop;
    if (loop !== null) return loop.submit(requestId, content);
    const { changes, record } = this.stageAdmission(requestId, content);
    const reentrant = this.replaySubmit(requestId, submitter);
    if (reentrant !== undefined) return reentrant;
    if (branchId !== undefined) record.branchId = branchId;
    assertAdmissionBranch(this.channel.kind, this.journal.records, branchId);
    // initial/progress callbacks may configure: fix the layer they left behind.
    this.stampSelection(record, changes);
    this.admitChanges(changes, record, this.channel.kind === 'workflow' ? 'workflow-start' : undefined);
    const submission = this.registerSubmission(requestId);
    submission.attach(this.driveBinding(this.bindingFor(), submission, record, changes));
    return submission;
  }

  /** Continue one selected rewind branch from its fixed workflow checkpoint. */
  async continueWorkflow(requestId: string, options: { branchId: string }): Promise<Submission> {
    return continueWorkflow(this, requestId, options);
  }

  /** Copy the resolved selection onto one input that is about to commit.

      Host defaults over the explicit layer, including an empty layer. This
      runs after every host staging callback and immediately before the
      append, so a `configure` a callback performed is the layer this input
      fixes. The copy is not a pointer at that layer: a later configure, clear
      or rebind does not change this record. A selected `timeoutMs` replaces
      the deadline the staging pass already computed from the channel ceiling.
      A revision of this same input that the batch staged is a copy taken
      before this call, so it is stamped too; the journal and the mirror must
      carry the same fixed fact.

      Nothing resolved means no `selection` field at all: a channel that
      declares no configuration (or whose snapshot and layer are both empty)
      projects to `{}`, and stamping that would change the log shape of every
      such record. Dispatch reads a missing selection as the channel binding,
      which is what that empty object resolves to. */
  stampSelection(record: { requestId: string; deadlineAt?: string; selection?: ConfigurationValues }, changes: readonly Change[] = []): void {
    const declared = this.configurationSurface();
    const selection = projectValues(declared.values, this.explicitLayer());
    if (Object.keys(selection).length > 0) record.selection = selection;
    const timeout = selection.limits?.timeoutMs;
    if (typeof timeout === 'number' && Number.isSafeInteger(timeout) && record.deadlineAt !== undefined) {
      record.deadlineAt = deadlineAfter(timeout);
    }
    for (const change of changes) {
      if (change.id !== `input:${record.requestId}` || change.value === record) continue;
      const staged = change.value as { requestId: string; deadlineAt?: string; selection?: ConfigurationValues };
      // An empty resolution leaves the key off the staged copy too: dispatch
      // must not find `selection: undefined` where `{}` used to be.
      if (record.selection !== undefined) staged.selection = record.selection;
      if (record.deadlineAt !== undefined) staged.deadlineAt = record.deadlineAt;
    }
    // Selected skills only. An empty layer asks for no skill read, and a
    // denial here is still before the admission append.
    authorizeSourceRead(this, skillSources(record));
  }

  /** Commit one admission batch, then mirror it into the input projections. */
  admitChanges(changes: readonly Change[], record: InputRecord, pointKind?: PointKind): void {
    this.appendBusiness(changes, pointKind);
    this.inputRecord = record;
    this.inputs.set(record.requestId, record);
  }

  /** Register the handle of one just-admitted input. */
  registerSubmission(requestId: string): Submission {
    const submission = new Submission(requestId);
    this.submissions.set(requestId, submission);
    return submission;
  }

  /** Drive one admitted continuation or loop round through the original workflow strategy. */
  launchWorkflowRound(submission: Submission, record: InputRecord, changes: readonly Change[]): void {
    submission.attach(this.driveBinding(this.channel, submission, record, changes));
  }

  /** The declared channel resolved into its runtime binding, once per admitted input. */
  private bindingFor(): Channel {
    const channel = this.channel;
    if (channel.kind === 'workflow') return channel;
    if (channel.kind !== 'generation') throw new ServiceError('invalid-channel');
    return channel;
  }

  /** Stage the admission batch of one channel kind; its record stays the input record.

      A loop admits its first round through its own schedule staging, so only a
      plain workflow reaches this reader. */
  private stageAdmission(requestId: string, content: string): { changes: Change[]; record: InputRecord } {
    const workflow = this.workflow;
    if (workflow !== null) return stageWorkflowAdmission(workflow.channel, requestId, content);
    const record = this.acceptedInput(requestId, content);
    return { changes: [{ id: `input:${requestId}`, value: record }], record };
  }

  /** Build the accepted record; a declared timeout starts its deadline here. */
  private acceptedInput(requestId: string, content: string): AcceptedInput {
    const record: AcceptedInput = { requestId, content, status: 'accepted', acceptedAt: now() };
    const timeout = this.channel.limits.timeoutMs;
    if (timeout !== undefined) record.deadlineAt = deadlineAfter(timeout);
    return record;
  }

  /** Return the current channel summary without advancing or restoring execution.

      Interactive/workflow summaries derive status, branch and activity from
      the current branch's own inputs and main turns. The generation/loop view
      keeps its existing input status and optional schedule projection. Saved
      create metadata is part of the view; a session created without one
      carries no `metadata` key. */
  view(): SessionView {
    this.check('read');
    return this.viewProjection();
  }

  /** Build the view body; the caller owns the read decision.

      `listSessions` reuses this projection after its own per-item
      authorization so a listed session costs exactly one callback. */
  viewProjection(): SessionView {
    const initial = this.journal.records.get('session');
    const kind = isJsonObject(initial) && typeof initial.kind === 'string' ? initial.kind : this.channel.kind;
    if (kind === 'interactive' || kind === 'workflow') {
      const timeline = checkedTimeline(this.journal.records);
      const current = timeline.current;
      let records: ReadonlyMap<string, unknown> = new Map();
      if (current !== null) {
        const path = visible(timeline, current.branchId);
        if (path === null) throw new ServiceError('corrupt-session', 503);
        records = this.journal.snapshot({ ...(path.seqs === null ? {} : { seqs: path.seqs }), untilSeq: this.journal.seq });
      }
      const branch = current === null ? null : { branchId: current.branchId, head: current.head };
      const summary = branchSessionView(records, kind, branch);
      const view = sessionView(this.sessionId, this.channel.name, kind, summary.status, this.createdAt, null, this.implementationView());
      view.branch = summary.branch;
      view.active = summary.active;
      return this.withMetadata(view);
    }
    const status = this.inputRecord === null ? 'open' : this.inputRecord.status;
    return this.withMetadata(sessionView(this.sessionId, this.channel.name, kind, status, this.createdAt, this.loop?.view(), this.implementationView()));
  }

  /** Attach the saved create metadata as an independent copy.

      The saved record is the single source; a session created without
      metadata carries no `metadata` key at all. */
  private withMetadata(view: SessionView): SessionView {
    const created = this.journal.records.get('session');
    if (isJsonObject(created) && 'metadata' in created) view.metadata = clone(created.metadata);
    return view;
  }

  /** Read numeric usage from one physical snapshot, with current read authority at delivery. */
  usage(options?: UsageQuery): UsageView {
    return readUsage(this, options);
  }

  /** Read numeric metadata from one original frozen request budget. */
  context(requestRef: string): ContextBudgetView {
    return readContextBudget(this, requestRef);
  }

  /** Read the original complete response with current model/material authority. */
  response(requestRef: string): ResponseView {
    return readResponse(this, requestRef);
  }

  /** Read one original input without starting or recovering its execution. */
  findInput(requestId: string): InputView | null {
    return findInput(this, requestId);
  }

  /** Read a fixed page in physical input admission order across all branches. */
  listInputs(query?: InputQuery): InputPage {
    return listInputs(this, query);
  }

  /** Read an authorized bounded page from the original input's fixed tool scope. */
  toolFacts(query: ToolFactsQuery): ToolFactPage {
    return readToolFacts(this, query);
  }

  /** Read a UTF-8 slice of one saved value in the original tool scope. */
  readToolValue(query: ToolValueQuery): ToolValuePage {
    return readToolValue(this, query);
  }

  /** Read activity from one selected path and the same local runtime boundary. */
  activity(options?: ActivityQuery): ActivityView {
    return readActivity(this, options);
  }

  /** Observe this session's, or one conversation's, committed activity.

      Registration fixes the selected path, the commit seq, the committed owner
      and the current runtime without a host callback; the initial snapshot is
      therefore the state this call returned over. Every delivered event is
      re-authorized twice from the complete physical snapshot of its own
      commit, so a later rewind, a rewritten principal or a revoked read
      authorization ends the observation instead of re-binding it. Only one
      delivery may be in flight, and `return()`, `close()` or an overflow
      releases the observer without cancelling, recovering or writing business
      facts. See design-f11-watch. */
  watch(options: WatchInputQuery): WatchInputStream;
  watch(options?: WatchActivityQuery): WatchStream;
  watch(options?: WatchQuery): WatchStream | WatchInputStream {
    return watchSession(this, options as WatchActivityQuery);
  }

  /** Return one bounded page of interactive history; other kinds keep no public history. */
  messages(options: MessageQuery = {}): MessagePage {
    const interactive = this.interactive;
    if (interactive === null) {
      this.check('read');
      throw new ServiceError('unsupported-capability');
    }
    return interactive.messages(options);
  }

  /** List persisted fork points from one fixed branch snapshot.

      Each page captures its branch, head, physical upper bound and point
      records before checking current read authorization. A later busy turn or
      close does not erase an already committed point; `rewind` still refuses
      while current work is open. The string cursor binds the snapshot and the
      next point ordinal. */
  safePoints(options: SafePointQuery = {}): SafePointPage {
    return safePointPage(this, options);
  }

  compact(request: CompactRequest): Promise<CompactReceipt> { return admitManual(this, request); }

  requireNoManual(): void {
    if (openManual(this) !== undefined) throw new ServiceError('compaction-busy', 409);
  }

  /** A correction contributes its selected deadline; it never selects a new model or skills. */
  selectedInputTimeout(): number | undefined {
    return projectValues(this.configurationSurface().values, this.explicitLayer()).limits?.timeoutMs;
  }

  manualSelection(): ConfigurationValues {
    return projectValues(this.configurationSurface().values, this.explicitLayer());
  }

  driveManual(op: ManualOperation): Promise<void> {
    const driver = new Submission(op.operationId);
    this.manualDriver = driver;
    const task = Promise.resolve().then(() => resumeManual(this, op, driver.signal)).finally(() => {
      if (this.manualDriver === driver) this.manualDriver = null;
    });
    driver.attach(task);
    return task;
  }

  appendManual(changes: readonly Change[]): void {
    this.attemptObservations.append(changes, batch => this.commitChanges(batch));
  }

  /** Fork a new branch at one safe point and select it, in one commit.

      The command compares the caller's `{branchId, head}` snapshot with the
      current marker, refuses while any work is still open, then freezes the old
      branch, starts the new one at the point's node, selects it and keeps the
      receipt in a single batch. It only prepares a starting point: no input is
      admitted, nothing is dispatched, and no old execution revives (design-f9
      §二). Repeating the same operation id with the same arguments returns the
      original receipt instead of switching twice. */
  rewind(request: RewindRequest): RewindReceipt {
    return rewindBranch(this, request);
  }

  /** Project the public configuration view: options from the creation snapshot, values from the layer.

      `options` come from the surface frozen into the session record at
      creation. `values` fill that surface's host defaults over the explicit
      layer at the current head. A journal written without the surface, and a
      channel that opened nothing, both return empty options and values. The
      read checks session metadata `read` and does not append, dispatch or
      recover. */
  configuration(): ConfigurationView {
    this.check('read');
    return this.filterDiscoverable(this.configurationView());
  }

  /** What one dispatch copies from: the admitted input's recorded selection and its host facts.

      `record` is the committed input record, never a live projection of the
      current layer. An id this session never admitted yields an empty record,
      which keeps the caller's own binding. */
  selectionFor(requestId: string): SelectionSource {
    const record = this.inputs.get(requestId) ?? this.journal.records.get(`input:${requestId}`);
    return { record: isJsonObject(record) ? record : {}, host: this.selectionHost() };
  }

  /** Host facts one stored selection resolves against. */
  selectionHost(): SelectionHost {
    return {
      bindingFor: model => this.configureBindings().get(model),
      presetFor: (selector, presetId) => this.channel.instructionPresets?.[selector]?.[presetId],
    };
  }

  /** Replace the sparse explicit layer and return the public view.

      The order is fixed: shape (unknown fields, null, duplicate items, types,
      ranges, undeclared selectors, model/output fit), then the `configure`
      decision, then the branch, then the current permission of each selected
      model and skill, then a head recheck in the same synchronous segment as
      the append. `values` of `{}` clears the layer back to the creation
      snapshot's host defaults. An identical layer does not append. The
      session may be busy: this path does not touch inputs, the queue,
      execution or the binding record. */
  configure(values: unknown, options: ConfigureOptions = {}): ConfigurationView {
    const { branchId } = options;
    const declared = this.configurationSurface();
    const models = new Map([...this.configureBindings()].map(([key, { entry }]) => [key, entry]));
    const explicit = acceptExplicit(declared.options, declared.values, values, models);
    this.check('configure');
    const captured = this.configureBranch(branchId);
    this.authorizeDiscoverableChoice(explicit, declared.options);
    this.configureMaterial(explicit);
    this.recheckConfigurationHead(captured);
    if (sameJson(explicit, this.explicitLayer())) return this.filterDiscoverable(this.configurationView());
    // The receipt is filtered by the same reads. An unconfirmable disclosure
    // fails before the append, so a view that cannot be returned is not stored.
    this.filterDiscoverable(this.configurationView());
    const changes: Change[] = [{ id: EXPLICIT_KEY, value: explicit }];
    if (captured !== null) changes.push({ id: branchExplicitId(captured.branchId), value: explicit });
    this.appendBusiness(changes);
    return this.filterDiscoverable(this.configurationView());
  }

  /** Read each explicit discoverable id before saying whether it is selectable.

      A denial and an unknown decision look the same for a hidden id and for
      an id that was never declared, because membership is reported only after
      the read is allowed. */
  private authorizeDiscoverableChoice(explicit: Record<string, unknown>, options: ConfigurationOptions): void {
    const listed = explicit.discoverableSkills;
    if (listed === undefined) return;
    if (!Array.isArray(listed)) throw new ServiceError('invalid-configuration');
    for (const id of listed) {
      if (typeof id !== 'string') throw new ServiceError('invalid-configuration');
      const decision = this.sourceDecision([`skill:${id}`]);
      if (decision !== true) throw new ServiceError(decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503);
    }
    const allowed = new Set(options.discoverableSkills ?? []);
    for (const id of listed) {
      if (!allowed.has(id as string)) throw new ServiceError('invalid-configuration');
    }
  }

  /** Drop discoverable ids the caller cannot read. An unknown read returns no partial view. */
  private filterDiscoverable(view: ConfigurationView): ConfigurationView {
    const optionIds = view.options.discoverableSkills;
    const valueIds = view.values.discoverableSkills;
    if (optionIds === undefined && valueIds === undefined) return view;
    const seen: string[] = [];
    for (const id of [...(optionIds ?? []), ...(valueIds ?? [])]) {
      if (!seen.includes(id)) seen.push(id);
    }
    const readable = new Set<string>();
    for (const id of seen) {
      const decision = this.sourceDecision([`skill:${id}`]);
      if (decision === null) throw new ServiceError('authorization-unavailable', 503);
      if (decision === true) readable.add(id);
    }
    const options = { ...view.options };
    const values = { ...view.values };
    if (optionIds !== undefined) options.discoverableSkills = optionIds.filter(id => readable.has(id));
    if (valueIds !== undefined) values.discoverableSkills = valueIds.filter(id => readable.has(id));
    return { ...view, options, values };
  }

  /** The creation snapshot, or two empty objects when no surface was stored. */
  private configurationSurface(): ConfigurationSurface {
    const record = this.journal.records.get('session');
    const stored = isJsonObject(record) ? record.configuration : undefined;
    if (stored === undefined || stored === null) return { options: {}, values: {} };
    if (!isJsonObject(stored) || !isJsonObject(stored.options) || !isJsonObject(stored.values)) {
      throw new ServiceError('corrupt-session', 503);
    }
    return { options: stored.options as ConfigurationOptions, values: stored.values as ConfigurationValues };
  }

  /** Project the creation snapshot and the current explicit layer. */
  private configurationView(): ConfigurationView {
    const declared = this.configurationSurface();
    const current = this.journal.records.get(CURRENT_KEY);
    const branch = isJsonObject(current) && typeof current.branchId === 'string' ? { branchId: current.branchId } : {};
    return {
      sessionId: this.sessionId,
      commitSeq: this.journal.seq,
      ...branch,
      options: clone(declared.options),
      values: projectValues(declared.values, this.explicitLayer()),
    };
  }

  /** Catalog bindings by `provider/model` for this session's bound positions. */
  private configureBindings(): ReadonlyMap<string, ModelBinding> {
    const models = new Map<string, ModelBinding>();
    const absorb = (provider: Provider): void => {
      for (const entry of provider.models) models.set(`${provider.id}/${entry.id}`, { provider, entry });
    };
    absorb(this.provider);
    for (const binding of this.configurations.values()) absorb(binding.provider);
    for (const binding of this.delegation?.targets.values() ?? []) absorb(binding.provider);
    return models;
  }

  /** Require the current branch id when this session has one.

      Generation and loop have no branch: an explicit id is
      `unsupported-capability`, and omission captures nothing. A current
      branch requires a non-empty string equal to that branch. */
  private configureBranch(requested: unknown): { branchId: string; head: string } | null {
    if (this.channel.kind !== 'interactive' && this.channel.kind !== 'workflow') {
      if (requested !== undefined) throw new ServiceError('unsupported-capability');
      return null;
    }
    if (typeof requested !== 'string' || requested === '') throw new ServiceError('invalid-branch-id');
    const current = this.journal.records.get(CURRENT_KEY);
    if (!isJsonObject(current) || typeof current.branchId !== 'string' || current.branchId === ''
      || typeof current.head !== 'string' || current.head === '') {
      throw new ServiceError('corrupt-session', 503);
    }
    if (requested !== current.branchId) throw new ServiceError('stale-branch', 409);
    return { branchId: current.branchId, head: current.head };
  }

  /** Reject the commit when the head moved during authorization. */
  private recheckConfigurationHead(captured: { branchId: string; head: string } | null): void {
    const current = this.journal.records.get(CURRENT_KEY);
    if (captured === null) {
      if (current !== undefined && current !== null) throw new ServiceError('stale-branch', 409);
      return;
    }
    if (!isJsonObject(current) || current.branchId !== captured.branchId || current.head !== captured.head) {
      throw new ServiceError('stale-branch', 409);
    }
  }

  /** Check current permission of the models and skills this layer selects.

      Host defaults the caller did not select are not asked. Previously stored
      selections are not asked either: the replacement is complete. */
  private configureMaterial(explicit: Record<string, unknown>): void {
    const seen: string[] = [];
    const conversations = explicit.conversations;
    if (isJsonObject(conversations)) {
      for (const choice of Object.values(conversations)) {
        const model = isJsonObject(choice) ? choice.model : undefined;
        if (typeof model === 'string' && !seen.includes(model)) {
          seen.push(model);
          this.requireConfigureMaterial({ model });
        }
      }
    }
    const knowledge = explicit.knowledge;
    if (Array.isArray(knowledge) && knowledge.length > 0) {
      this.requireConfigureMaterial({ sources: knowledge.map(item => `skill:${String(item)}`) });
    }
  }

  /** One `configure` decision for a selected model or skill list. */
  private requireConfigureMaterial(material: { model?: string; sources?: readonly string[] }): void {
    const decision = authorityDecision(this.authorize, { action: 'configure', channel: this.channel.name, sessionId: this.sessionId, principal: this.principal, ...material });
    if (decision === true) return;
    if (decision === false) throw new ServiceError('forbidden', 403);
    throw new ServiceError('authorization-unavailable', 503);
  }

  /** The sparse layer visible at the current head, or `{}` when absent.

      A branch that has its own record wins: rebind clears that record without
      a timeline node. A new branch has no record yet and inherits the latest
      layer whose commit is a node on the head's chain. */
  private explicitLayer(): Record<string, unknown> {
    const current = this.journal.records.get(CURRENT_KEY);
    let layer: unknown;
    if (isJsonObject(current) && typeof current.branchId === 'string') {
      const key = branchExplicitId(current.branchId);
      if (this.journal.records.has(key)) {
        layer = this.journal.records.get(key);
      } else {
        const head = current.head;
        if (typeof head !== 'string' || head === '') throw new ServiceError('corrupt-session', 503);
        layer = this.chainedExplicit(current.branchId, head);
      }
    } else {
      layer = this.journal.records.has(EXPLICIT_KEY) ? this.journal.records.get(EXPLICIT_KEY) : {};
    }
    if (!isJsonObject(layer)) throw new ServiceError('corrupt-session', 503);
    return layer;
  }

  /** The explicit layer carried by the nodes on one head's ancestor chain. */
  private chainedExplicit(branchId: string, head: string): Record<string, unknown> {
    const index = checkedTimeline(this.journal.records);
    const range = visible(index, branchId, head);
    if (range === null || range.seqs === null) throw new ServiceError('corrupt-session', 503);
    const found = this.journal.snapshot({ seqs: range.seqs }).get(EXPLICIT_KEY);
    if (found === undefined) return {};
    if (!isJsonObject(found)) throw new ServiceError('corrupt-session', 503);
    return found;
  }

  /** Copy a sidecar explicit layer into the next timeline batch.

      Configure already commits the layer on its own node. Rebind's clear is
      not a node; the next business batch carries it so a later fork of that
      node inherits the clear. Branchless sessions and batches that already
      write the record are left alone. */
  private carryExplicitLayer(changes: readonly Change[]): readonly Change[] {
    if (this.channel.kind !== 'interactive' && this.channel.kind !== 'workflow') return changes;
    if (changes.some(change => change.id === EXPLICIT_KEY)) return changes;
    const current = this.journal.records.get(CURRENT_KEY);
    if (!isJsonObject(current)) return changes;
    const { branchId, head } = current;
    if (typeof branchId !== 'string' || typeof head !== 'string') return changes;
    const key = branchExplicitId(branchId);
    if (!this.journal.records.has(key)) return changes;
    const layer = this.journal.records.get(key);
    if (!isJsonObject(layer)) throw new ServiceError('corrupt-session', 503);
    if (sameJson(layer, this.chainedExplicit(branchId, head))) return changes;
    return [...changes, { id: EXPLICIT_KEY, value: clone(layer) }];
  }

  /** Journal changes that clear a non-empty explicit layer, if any. */
  private explicitResetChanges(): Change[] {
    if (Object.keys(this.explicitLayer()).length === 0) return [];
    const changes: Change[] = [{ id: EXPLICIT_KEY, value: {} }];
    const current = this.journal.records.get(CURRENT_KEY);
    if (isJsonObject(current) && typeof current.branchId === 'string') {
      changes.push({ id: branchExplicitId(current.branchId), value: {} });
    }
    return changes;
  }

  /** Persist the completed terminal record and publish the result. */
  completeInput(submission: Submission, record: InputRecord, output: unknown, qualify?: () => void): void {
    this.finishInput(submission, { ...record, status: 'completed', output, completedAt: now() }, false, qualify);
  }

  /** Persist the failed terminal record and publish the failure.

      `details` is the failed cause's own diagnostic. It is filtered here, at
      the one boundary every non-interactive terminal passes, so no caller can
      widen what a record keeps: a cause with no allowed diagnostic still
      closes with its code alone, and an interactive turn keeps its own copy
      through `TurnOutcome`. */
  failInput(submission: Submission, record: InputRecord, code: string, details?: unknown): void {
    const diagnostics = publicDiagnostics(details);
    this.finishInput(submission, {
      ...record, status: 'failed', code, failedAt: now(),
      ...(diagnostics === undefined ? {} : { details: diagnostics }),
    });
  }

  /** Persist the blocked checkpoint; blocked stays distinct from failed. */
  blockInput(submission: Submission, record: InputRecord, code: string): void {
    this.finishInput(submission, { ...record, status: 'blocked', code, blockedAt: now() });
  }

  /** Hand one child's unavailable completion decision to its admitting input.

      A child has no blocked checkpoint of its own, so the input that created it
      owns the position: nothing is failed, no accepted message is discarded and
      the child keeps its conversation, turn and pending message. An interactive
      turn takes the checkpoint on the turn; every other kind writes it on the
      input record. */
  private blockOwnedInput(requestId: string): void {
    const submission = this.submissions.get(requestId);
    if (submission === undefined) throw new ServiceError('corrupt-session', 503);
    const interactive = this.interactive;
    if (interactive !== null) {
      interactive.blockTurn(requestId, 'authorization-unavailable');
      return;
    }
    const record = this.inputs.get(requestId);
    if (record === undefined) throw new ServiceError('corrupt-session', 503);
    this.blockInput(submission, record, 'authorization-unavailable');
  }

  /** Persist one attempt record unless its input already settled.

      An attempt is registered as `pending` before dispatch and replaced by its
      terminal record under the same journal id, so a crash during the call
      leaves a real fact instead of an invisible invocation. Returns whether
      the record was written; a settled input rejects both the registration
      and its completion. */
  recordAttempt(requestRef: string, attempt: AttemptRecord): boolean {
    if (attempt.status === 'succeeded' && this.closing) return false;
    const status = this.inputRecord?.status;
    if (status !== undefined && SETTLED.includes(status)) return false;
    const requestId = this.inputRecord?.requestId;
    if (requestId === undefined) return false;
    return this.commitAttempt(requestId, requestRef, attempt, [], changes => {
      this.attemptObservations.append(changes, batch => this.commitChanges(batch));
    });
  }

  /** Adopt a qualified sampling result through its caller's original sync append.

      Request ownership belongs here, after the caller's invocation/turn guard;
      generic business batches never infer adoption from an arbitrary success. */
  commitAttempt(requestId: string | { operationId: string }, requestRef: string, attempt: AttemptRecord, extraChanges: readonly Change[], append: (changes: readonly Change[]) => void): boolean {
    if (this.journal.records.has(`interrupt:${requestRef}:${attempt.number}`)) return false;
    const id = attemptKey(requestRef, attempt.number);
    const forms = [id, `attempt:${requestRef}`].flatMap(key => {
      const value = this.journal.records.get(key);
      return isJsonObject(value) && value.number === attempt.number
        ? [{ id: key, requestRef, number: attempt.number, value }] : [];
    });
    const previous = uniqueAttemptForms(forms)[0]?.value;
    if (attempt.status !== 'succeeded') {
      // The original failure wrapper may report the body error again. Keep the
      // small terminal below, including its original captured timestamps.
      if (previous?.status === 'failed' && isJsonObject(previous.error) && previous.error.code === 'storage-failed') return false;
      append([{ id, value: attempt }, ...extraChanges]);
      return true;
    }
    if (previous !== undefined && previous.status !== 'pending') return false;
    const request = this.journal.records.get(`request:${requestRef}`);
    if (!isJsonObject(request) || (request.requestRef !== undefined && request.requestRef !== requestRef)
      || !isJsonObject(request.owner) || (typeof requestId === 'string' ? request.owner.submissionId !== requestId
        : request.origin !== 'manual-compaction' || request.owner.operationId !== requestId.operationId)) {
      throw new ServiceError('corrupt-session', 503);
    }
    const result = { text: attempt.text, blocks: attempt.blocks.map(block => ({ ...block })), stop: attempt.stop };
    try {
      append([
        { id: `request:${requestRef}`, value: { ...request, result } },
        { id, value: { ...attempt, responseRef: requestRef } },
        ...extraChanges,
      ]);
    } catch (error) {
      if (error instanceof ServiceError && error.code === 'storage-failed') {
        const failure: AttemptRecord = {
          number: attempt.number, status: 'failed',
          ...(attempt.startedAt === undefined ? {} : { startedAt: attempt.startedAt }),
          finishedAt: attempt.finishedAt, error: { code: 'storage-failed' },
          ...(attempt.usage === undefined ? {} : { usage: { ...attempt.usage } }),
          ...(attempt.finalFields === undefined ? {} : { finalFields: [...attempt.finalFields] }),
        };
        // Body persistence may fail before Journal I/O. Reuse the observation
        // handle and original small batch; a faulted Journal rejects it as well.
        try { append([{ id, value: failure }]); } catch { /* Preserve the original storage error. */ }
      }
      throw error;
    }
    return true;
  }

  /** Mark pending attempts abandoned by one input (or all inputs) unknown.

      The frozen request owner determines which attempt families belong to an
      input, including summaries. The input keeps its saved stop decision or
      recoverable checkpoint; all matching pending records are replaced in one
      journal batch. */
  recordStopUnknown(requestId?: string): void {
    const owners = new Set<string>();
    for (const [id, value] of this.journal.records) {
      if (!id.startsWith('request:') || !isJsonObject(value) || !isJsonObject(value.owner)) continue;
      const submissionId = value.owner.submissionId;
      if (typeof submissionId !== 'string' || (requestId !== undefined && submissionId !== requestId)) continue;
      owners.add(id.slice('request:'.length));
    }

    const forms: Array<{ id: string; value: AttemptRecord; requestRef: string; number: number }> = [];
    for (const [id, value] of this.journal.records) {
      const key = parseAttemptKey(id);
      if (key === null || !isJsonObject(value) || !owners.has(key.requestRef)) continue;
      const number = key.number ?? value.number;
      if (typeof number !== 'number' || !Number.isSafeInteger(number) || number < 1) continue;
      forms.push({ id, value: value as AttemptRecord, requestRef: key.requestRef, number });
    }

    const changes: Change[] = [];
    for (const form of uniqueAttemptForms(forms)) {
      if (form.value.status === 'pending' && !this.journal.records.has(`interrupt:${form.requestRef}:${form.number}`)) {
        changes.push({ id: form.id, value: stoppedUnknownAttempt(form.value) });
      }
    }
    if (changes.length > 0) this.appendBusiness(changes);
  }

  /** Remember one just-persisted stop decision. */
  adoptStop(stop: StopRecord): void {
    this.stop = stop;
  }

  /** Whether one finalize keeps the queued inputs because the saved decision asked to.

      `queue` travels with the decision, so the finalize it causes reads that
      choice instead of re-applying the default. How far the choice reaches is
      what `source` settles: a `judged` terminal is a verdict of its own, and
      only the decision naming this very input covers it — a live path that
      judged a failure must not let a decision about another input keep a queue
      it never covered. An `interrupted` finalize judged nothing (a crash lost
      the outcome), so the decision still in force is the only surviving
      instruction about the queue and covers it even when it named another
      input. That is why the naming requirement cannot simply be dropped: it
      would give every judged failure the crash reading. A record without the
      field — every one written before the parameter existed — asked nothing
      and reads as `discard`. */
  stopPreservesQueue(requestId: string, source: FinalizeSource): boolean {
    const stop = this.stop;
    if (stop === null || stop.operationId !== undefined || stop.queue !== 'preserve') return false;
    return source === 'interrupted' || this.stopAddresses(requestId);
  }

  /** The saved stop's request time when it addresses this input; null otherwise. */
  stopInstant(requestId: string): string | null {
    const stop = this.stop;
    if (stop === null || !this.stopAddresses(requestId)) return null;
    return stop.requestedAt || now();
  }

  /** Report whether the saved stop decision addresses one input. */
  stopAddresses(requestId: string): boolean {
    const stop = this.stop;
    return stop !== null && stop.operationId === undefined && (stop.requestId === undefined || stop.requestId === requestId);
  }

  /** The saved stop decision as one input's terminal, when it addresses it.

      A stop record written before decisions named their input has no
      `requestId`; it then addresses every unfinished input of the session,
      the only recoverable reading of that older shape. */
  private stoppedTerminal(record: InputRecord, at?: string): TerminalInput | null {
    const stop = this.stop;
    if (stop === null || record.status === 'cancelled') return null;
    if (!this.stopAddresses(record.requestId)) return null;
    const terminal: TerminalInput = {
      requestId: record.requestId,
      content: record.content,
      status: 'cancelled',
      acceptedAt: record.acceptedAt,
      cancelledAt: stop.requestedAt || at || now(),
      ...(record.deadlineAt === undefined ? {} : { deadlineAt: record.deadlineAt }),
    };
    // A stop closes the input, not the selection it had already fixed.
    return { ...keepOrigin(record), ...(record.selection === undefined ? {} : { selection: record.selection }), ...terminal };
  }

  /** Report whether this session's input already reached a terminal or checkpoint state. */
  private settled(requestId?: string): boolean {
    const target = requestId ?? this.inputRecord?.requestId;
    return target !== undefined && this.inputSettled(target);
  }

  /** Save the stop decision, end the attempt, and return the terminal view.

      The stop decision, the cancelled terminal and the schedule revision the
      scope asks for commit in one batch, so a late model result or failure can
      only run its bounded finalize and cannot overwrite them. Cancellation is
      cooperative: the driving work is aborted and awaited. A terminal result
      that committed first is returned unchanged and never rolled back.

      A `turnId` only changes target resolution and only an interactive session
      has turns: the named turn's own stop batch replaces the session-wide
      target, and any other kind of session rejects the id as
      `nothing-to-cancel` after the same cancel authorization check.

      `scope` and `queue` parameterize that one batch instead of opening a
      second stop path: `scope` decides whether a schedule's future triggers
      end with the round, `queue` what happens to the waiting inputs. Both are
      resolved once here, so each target kind receives the reading it can act
      on and nowhere re-applies a default. Resolution precedes the target
      path's own `cancel` authorization check; nothing is written before that
      check. Interactive/workflow capture their explicit branch or current
      before authorization, then recheck it at the original stop append. A
      closed exact turn may return its original receipt on a frozen branch;
      every mutable target stays bound to the captured current branch. */
  async cancel(turnId?: string, options: CancelOptions = {}): Promise<SubmissionResult | SessionStopReceipt> {
    const { scope, queue } = cancelChoices(this.channel.kind, options);
    const branchId = captureControlBranch(this.channel.kind, this.journal.records, options);
    const interactive = this.interactive;
    if (interactive !== null) {
      const op = turnId === undefined && interactive.active === null ? openManual(this) : undefined;
      if (op !== undefined) return cancelManual(this, op, branchId);
      return interactive.cancel(turnId, queue, branchId);
    }
    if (turnId === undefined) return this.cancelSingle(scope, branchId);
    this.check('cancel');
    throw new ServiceError('nothing-to-cancel', 409);
  }

  /** Admit one input and save the stop decision that interrupts the open turn.

      The two facts are one `journal.append`, so no state in which the turn was
      stopped and the instruction never entered exists to roll back; the
      interactive state assembles and commits them together. `requestId` is the
      idempotency key of the admission, exactly as in `submit`: a replay
      returns the original handle and stops nothing else, because a second
      decision would address whichever turn happens to be open by then.

      New IDs capture their branch before cancel authorization. Every replay,
      including one admitted by a synchronous authorization callback, requires
      current cancel and read authority, then returns the original handle
      without inspecting this call's content, target or choices. New inputs are
      validated and the decision's two parameters resolved in their original
      order; the captured target must still be current. A generation, workflow
      or loop session, or an idle conversation, uses plain submit with that
      captured target and keeps its original admission rules. */
  async interruptAndSend(requestId: string, content: string, options: CancelOptions & { turnId?: string } = {}): Promise<Submission> {
    // design-f12 D1: the input this entry admits passes the shared submit gate
    // before the interrupt it carries, so a refusal costs no admission and no
    // stop; the cancel/read checks below keep their original order and meaning
    // once it allows. An id whose replay this call returns never passes it.
    if (!this.submissions.has(requestId)) {
      this.requireNoManual();
      this.check('submit');
    }
    const branchId = this.submissions.has(requestId) ? undefined : captureControlBranch(this.channel.kind, this.journal.records, options);
    this.check('cancel');
    const existing = this.submissions.get(requestId);
    if (existing !== undefined) {
      this.check('read');
      return existing;
    }
    this.requireNoManual();
    validateInput(requestId, content);
    const { queue } = cancelChoices(this.channel.kind, options);
    requireCurrentBranch(this.journal.records, branchId);
    const interactive = this.interactive;
    if (interactive === null) return this.submit(requestId, content, { branchId });
    // A new interactive ID always captured a nonempty branch above.
    return interactive.interruptAndSend(requestId, content, options.turnId, queue, branchId!);
  }

  /** Return once no committed fact is still open and no driver is still running.

      The wait reads the same busy criterion `safePoints` and `rewind` use
      (`openWork`) instead of keeping a second state owner, and it writes
      nothing: no journal record, no dispatch, no recovery, no waiter list. See
      `.idle.whenIdle` for the two shapes that end the wait. The entry decides
      by the read action because the wait exposes the busy/idle fact to the
      caller; the wait itself stays write-free (design-f12 D2). */
  async whenIdle(): Promise<void> {
    this.check('read');
    await whenIdle(this, requestId => stopWaitMs(this.deadlineOf(requestId)));
  }

  /** Cancel one single-input session: a generation, a workflow or a loop round.

      Only the loop has a choice behind `scope`: `session` ends its future
      triggers in the same batch, `current-turn` releases the round through its
      own terminal revision and leaves the schedule armed. */
  private async cancelSingle(scope: CancelScope, branchId?: string): Promise<SubmissionResult | SessionStopReceipt> {
    this.check('cancel');
    requireCurrentBranch(this.journal.records, branchId);
    const loop = this.loop;
    const waiting = loop === null ? null : loop.waitingStop(scope);
    if (waiting !== null) return waiting;
    const record = this.cancelTarget(branchId);
    if (record === null) throw new ServiceError('nothing-to-cancel', 409);
    if (TERMINAL.includes(record.status)) return submissionView(record as TerminalInput);
    const cancelledAt = now();
    const stopped: TerminalInput = { ...record, status: 'cancelled', cancelledAt };
    const stop: StopRecord = { status: 'cancelled', requestId: record.requestId, requestedAt: cancelledAt };
    const closures = this.workflow?.closureChanges('cancelled') ?? [];
    const schedule = scope === 'session' ? this.loop?.stopChanges() ?? [] : this.loop?.terminalChanges(stopped) ?? [];
    const changes: Change[] = [
      { id: 'stop', value: stop },
      { id: `input:${record.requestId}`, value: stopped },
      ...closures,
      ...schedule,
    ];
    requireCurrentBranch(this.journal.records, branchId);
    this.appendBusiness(changes);
    this.adoptStop(stop);
    this.inputRecord = stopped;
    this.inputs.set(stopped.requestId, stopped);
    this.workflow?.adoptClosures(closures);
    this.loop?.adoptSchedule(changes);
    if (this.delegation !== null) notify(this.delegation);
    const submission = this.submissions.get(record.requestId) as Submission;
    submission.finish(submissionView(stopped));
    submission.abort();
    await submission.join(stopWaitMs(record.deadlineAt));
    this.recordStopUnknown(record.requestId);
    return submissionView(stopped);
  }

  /** The input a session-wide cancel addresses.

      A loop session addresses the round that still holds its schedule (none
      when it is merely waiting); a workflow selects its captured branch's
      own input, and generation keeps its single input. */
  private cancelTarget(branchId?: string): InputRecord | null {
    const loop = this.loop;
    if (loop !== null) return loop.unfinished();
    if (branchId !== undefined) return [...this.inputs.values()].filter(input => input.branchId === branchId).at(-1) ?? null;
    return this.inputRecord;
  }

  /** Finalize interrupted work after an explicit host recovery call.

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
      running. A blocked checkpoint is not that lost result: after the same
      stop and deadline settlement, an allowed recover continues it in
      place. Generation resends the frozen request and records the next
      attempt; interactive continues the same turn and does not start a
      later queued input; workflow and an active loop round continue the
      saved checkpoint. A loop schedule that is blocked with no active
      round stays blocked. Refusal writes nothing further and does not
      reset the deadline or counted quota. Call inside the host event loop
      so a resumed turn can start; a loop session additionally re-derives
      its next fixed point and re-arms the timer there.

      The `execute` check gates the resume, not the settlement
      (design-f12 D3): the closures that extend decisions already saved —
      the interrupted input's own finalize (deadline-checked first: an
      expired one ends `deadline`, a live one `result-unknown`), the
      stop-decision settlement and the expired queued heads' pure
      discarded/deadline disposal — run under every decision, and only the
      re-drive, revival and queue promotion behind the gate wait for allow.
      A refusal raises forbidden/authorization-unavailable after settling;
      work that could resume keeps its interrupted state, so a later allowed
      call resumes it. The parallel-resume guard is unchanged.

      An interruption inside a blocking compaction is not a lost answer, so
      that input is routed instead ([summaryResume](summaryResume.ts)): it stays
      open, and the same committed summary request is resumed, adopted and only
      then settled as its own position concluded. A stop decision or an already
      reached deadline keeps the settlement above (priority 1-3) and never
      resumes the summary; a refusal writes no summary fact and leaves the
      input's existing settlement in force. The routed input's terminal is
      therefore published by a task this call starts, which carries the
      submission, so `close` cancels it and `wait` resolves on that terminal. */
  recover(): boolean {
    const op = openManual(this);
    if (op !== undefined) {
      if (this.manualDriver !== null || this.closing) return false;
      const stop = this.journal.records.get('stop');
      if (!(isJsonObject(stop) && stop.operationId === op.operationId) && !expired(op.deadlineAt)
        && (this.implementationDrifted() || this.boundHash !== op.boundHash)) throw new ServiceError('implementation-incompatible', 409);
      // The installed clock can synchronously close, cancel or start recovery.
      if (this.closing || this.manualDriver !== null || openManual(this)?.operationId !== op.operationId) return false;
      void this.driveManual(op);
      return true;
    }
    // Settlement first (priority 1-3 closures): these extend decisions
    // already saved, not new execution, so the gate below rules only the
    // resume (design-f12 D3).
    const pending = this.awaitingSummary();
    const pendingRecall = pending === null ? this.awaitingRecall() : null;
    let resume: (() => boolean) | null = null;
    if (pending === null && pendingRecall === null) resume = this.settleRecovery();
    // The routed input keeps its own settlement for the resume above, but the
    // expired heads' pure disposal still commits here under every decision.
    else this.interactive?.discardExpiredHeads();
    // Blocked checkpoints share that settlement order. Stop and an already
    // reached deadline close them before either gate; a live block is not
    // result-unknown and is not rewritten here. Settlement does not re-arm
    // a loop timer.
    this.settleBlocked();
    // The implementation gate rules before the execute gate: work recorded
    // under the original binding never resumes under a different one —
    // rebind, not recover, is what accepts a changed deployment.
    if (this.implementationDrifted()) throw new ServiceError('implementation-incompatible', 409);
    this.checkRecoveryBindings(pending?.subject, pendingRecall);
    this.check('execute');
    if (pending !== null) {
      this.resumeSummary(pending);
      return true;
    }
    if (pendingRecall !== null) {
      this.resumeRecall(pendingRecall);
      return true;
    }
    return this.continueRecovery(resume);
  }

  /** Check the frozen positions the selected recovery branch can send. */
  private checkRecoveryBindings(
    summary: SummarySubject | undefined,
    recall: { readonly subject: SummarySubject; readonly positions: readonly InterruptedRecall[] } | null = null,
  ): void {
    if (this.closing) return;
    const records = this.journal.records;
    const turn = this.interactive?.currentTurn();
    if (recall !== null) {
      if (expired(turn?.deadlineAt ?? recall.subject.deadlineAt)) return;
      for (const position of recall.positions) {
        if (position.stage !== 'frozen') continue;
        const provider = this.recallRecoveryProvider(position.conversationKey, recall.subject.requestId);
        if (provider !== undefined) this.checkRecoveryBinding(recall.subject.requestId, position.recallRequest, provider);
      }
      return;
    }
    if (summary !== undefined) {
      if (expired(turn?.deadlineAt ?? summary.deadlineAt)) return;
      const requestId = summary.requestId;
      for (const position of unfinishedCompactions(records, requestId)) {
        const provider = this.compactionRecoveryProvider(position.sourceRequest.owner.conversationKey, requestId);
        if (provider !== undefined && willResendSummary(records, position.summary)) {
          this.checkRecoveryBinding(requestId, position.summaryRequest, provider);
        }
      }
      for (const position of adoptedContinuations(records, requestId)) {
        const provider = this.compactionRecoveryProvider(position.conversationKey, requestId);
        if (provider === undefined) continue;
        const { saved, cause } = continuationState(records, position.replacement);
        if (saved === null && cause === null) this.checkRecoveryBinding(requestId, position.replacementRequest, provider);
      }
      return;
    }

    const input = this.inputRecord;
    if (this.channel.kind === 'generation' && input?.status === 'blocked') {
      const ref = frozenAnswerRef(this, input.requestId);
      if (ref !== null) this.checkRecoveryBinding(input.requestId, records.get(`request:${ref}`), this.provider);
    }
    const continuation = this.interactive?.recoveryAnswer();
    if (continuation !== undefined && turn?.status === 'running') {
      this.checkRecoveryBinding(turn.requestId, continuation.record, this.provider);
      return;
    }
    if (turn?.status !== 'blocked') return;
    const submission = this.submissions.get(turn.requestId);
    if (submission === undefined || (submission.settling() && !submission.blocked())) return;
    if (submission.running() && this.delegation !== null && hasParkedChild(this.delegation, turn.requestId)) return;

    // A blocked main turn rebuilds its latest answer. A cold ordinary child
    // round either closes or resumes its admitted wait before any new freeze.
    let answer: { ref: string; request: Record<string, unknown> } | undefined;
    for (const key of records.keys()) {
      if (!key.startsWith('request:')) continue;
      const request = records.get(key);
      if (!isJsonObject(request) || !isJsonObject(request.owner)) continue;
      if (request.purpose !== undefined && request.purpose !== 'answer') continue;
      const { owner } = request;
      if (owner.submissionId === turn.requestId && owner.turnId === turn.turnId && owner.conversationKey === CONVERSATION_KEY) {
        answer = { ref: key.slice('request:'.length), request };
      }
    }
    if (answer === undefined) return;
    const attempt = requestAttempts(records, answer.ref).at(-1)?.value;
    const failure = attempt?.error;
    if (attempt === undefined || (isJsonObject(failure) && failure.code === 'authorization-unavailable')) {
      this.checkRecoveryBinding(turn.requestId, answer.request, this.provider);
    }
  }

  private recallRecoveryProvider(key: string, requestId: string): Provider | undefined {
    if (key === CONVERSATION_KEY) {
      const turn = this.interactive?.currentTurn();
      return (turn?.status === 'running' || turn?.status === 'blocked') && turn.requestId === requestId ? this.provider : undefined;
    }
    const child = this.delegation?.children.get(key);
    if (child !== undefined) {
      return child.record.requestId === requestId && child.record.status === 'working' && !child.isDriving
        ? child.binding.provider : undefined;
    }
    return this.workflow?.investigationByHistory(key)?.binding.provider;
  }

  private compactionRecoveryProvider(key: string | undefined, requestId: string): Provider | undefined {
    if (key === undefined) return undefined;
    if (key === CONVERSATION_KEY) {
      const turn = this.interactive?.currentTurn();
      return turn?.status === 'running' && turn.requestId === requestId ? this.provider : undefined;
    }
    const child = this.delegation?.children.get(key);
    if (child !== undefined) {
      return child.record.requestId === requestId && child.record.status === 'working' && !child.isDriving
        ? child.binding.provider : undefined;
    }
    return this.workflow?.investigationByHistory(key)?.binding.provider;
  }

  private checkRecoveryBinding(requestId: string, request: unknown, carrier: Provider): void {
    if (!isJsonObject(request) || typeof request.model !== 'string' || typeof request.wireModel !== 'string') {
      throw new ServiceError('corrupt-session', 503);
    }
    frozenBinding(this.selectionFor(requestId).host, request as FrozenRequest, carrier);
  }

  /** Settlement of the input awaiting recovery, returning the gated resume. */
  private settleRecovery(): (() => boolean) | null {
    const interactive = this.interactive;
    if (interactive !== null) return interactive.settleRecovery();
    const loop = this.loop;
    if (loop !== null) return loop.settleRecovery();
    const workflow = this.workflow;
    if (workflow !== null) return this.settleWorkflow(workflow);
    return this.settleInterrupted();
  }

  /** What follows the execute grant: the resume, blocked work, the next head. */
  private continueRecovery(resume: (() => boolean) | null): boolean {
    const resumed = resume?.() ?? false;
    if (this.resumeBlocked()) return true;
    const interactive = this.interactive;
    if (interactive !== null && !resumed) return interactive.resumeQueue();
    return resumed;
  }

  /** The admitted input recovery may resume, with the deadline it was given. */
  private awaitingRecovery(): SummarySubject | null {
    // A recovery-owned resume already holds this input's position: a repeated
    // call neither settles it nor starts a second sampling.
    if (this.summaryResume !== null) return null;
    const interactive = this.interactive;
    if (interactive !== null) return interactive.awaitingRecovery();
    const submission = this.recovering;
    if (submission === null) return null;
    const record = this.inputs.get(submission.requestId);
    if (record === undefined) return null;
    return { requestId: record.requestId, ...(record.deadlineAt === undefined ? {} : { deadlineAt: record.deadlineAt }) };
  }

  /** The recall synthesis position (Row 2 or Row 4) this recover() call may resume. */
  private awaitingRecall(): { submission: Submission; subject: SummarySubject; positions: readonly InterruptedRecall[]; fromBlocked: boolean } | null {
    if (this.summaryResume !== null) return null;
    const recovery = this.awaitingRecovery();
    const found = interruptedRecall(this, recovery);
    if (found !== null) {
      const submission = this.submissions.get(found.subject.requestId);
      if (submission !== undefined) return { submission, subject: found.subject, positions: found.positions, fromBlocked: false };
    }
    const blocked: SummarySubject[] = this.interactive !== null
      ? this.interactive.blockedSubjects()
      : [...this.inputs.values()]
        .filter(record => this.isBlockedCheckpoint(record) && (this.channel.kind !== 'loop' || this.loop?.view()?.active === record.requestId))
        .map(record => ({ requestId: record.requestId, ...(record.deadlineAt === undefined ? {} : { deadlineAt: record.deadlineAt }) }));
    for (const candidate of blocked) {
      const matched = interruptedRecall(this, candidate);
      if (matched === null) continue;
      const submission = this.submissions.get(candidate.requestId);
      if (submission === undefined || (submission.settling() && !submission.blocked())) continue;
      return { submission, subject: matched.subject, positions: matched.positions, fromBlocked: true };
    }
    return null;
  }

  /** Start the explicit recall recovery task after gates have passed. */
  private resumeRecall(pending: { submission: Submission; subject: SummarySubject; positions: readonly InterruptedRecall[]; fromBlocked: boolean }): void {
    const requestId = pending.subject.requestId;
    if (pending.fromBlocked) {
      if (this.interactive !== null) {
        this.interactive.reopenBlockedTurn(requestId);
      } else {
        const record = this.inputs.get(requestId);
        if (record !== undefined && this.isBlockedCheckpoint(record)) this.reopenBlockedInput(pending.submission, record);
      }
    }
    this.recovering = null;
    this.summaryResume = pending.submission;
    pending.submission.attach(this.finishRecall(pending));
  }

  /** Complete Row 2 dispatch or Row 4 pairing, then continue the owning conversation. */
  private async finishRecall(pending: { submission: Submission; subject: SummarySubject; positions: readonly InterruptedRecall[] }): Promise<void> {
    const requestId = pending.subject.requestId;
    try {
      const outcome = await resumeInterruptedRecall(this, pending.submission, pending);
      if (this.closing) return;
      if (outcome === 'stopped') return;
      if (outcome === 'blocked') {
        if (this.interactive !== null) this.interactive.blockTurn(requestId, 'authorization-unavailable');
        else {
          this.blockOwnedInput(requestId);
          this.recovering = pending.submission;
        }
        return;
      }
      if (typeof outcome === 'object') {
        this.failTreeInput(requestId, outcome.failed);
        return;
      }
      await this.continueAfterRecall(pending.submission, requestId, pending.positions);
      const continued = this.inputs.get(requestId);
      if (continued !== undefined && this.isBlockedCheckpoint(continued)) {
        this.recovering = pending.submission;
        return;
      }
      if (this.closing || this.carrierSettled(requestId)) return;
      if (this.summaryResume === pending.submission) this.summaryResume = null;
      this.recovering = pending.submission;
      const resume = this.settleRecovery();
      this.check('execute');
      this.continueRecovery(resume);
    } catch (error) {
      if (error instanceof ServiceError) return;
      throw error;
    } finally {
      if (this.summaryResume === pending.submission) this.summaryResume = null;
    }
  }

  /** Continue the conversations whose recall calls were just paired. */
  private async continueAfterRecall(submission: Submission, requestId: string, positions: readonly InterruptedRecall[]): Promise<void> {
    const keys = [...new Set(positions.map(position => position.conversationKey))];
    const delegation = this.delegation;
    if (delegation !== null) {
      for (const key of keys) {
        if (this.closing || this.carrierSettled(requestId)) return;
        const child = delegation.children.get(key);
        if (child !== undefined && child.record.requestId === requestId && child.record.status === 'working') {
          await continueChild(delegation, key);
        }
      }
    }
    for (const key of keys) {
      if (this.closing || this.carrierSettled(requestId)) return;
      const current = this.inputs.get(requestId);
      if (current !== undefined && this.isBlockedCheckpoint(current)) return;
      if (this.interactive !== null && key === CONVERSATION_KEY) {
        await this.interactive.continueTurn(submission, requestId);
        continue;
      }
      if (this.workflow?.investigationByHistory(key) !== undefined) {
        const record = this.inputs.get(requestId);
        if (record === undefined) throw new ServiceError('corrupt-session', 503);
        this.workflow.bind(submission, record, this.journal.records.get(WORKFLOW_KEY));
        await this.workflow.continueInvestigation({ conversationKey: key });
      }
    }
  }

  /** @internal Read one input record for shared-quota inspection. */
  inputRecordOf(requestId: string): unknown {
    return this.inputs.get(requestId) ?? this.journal.records.get(`input:${requestId}`);
  }

  /** @internal Read one input's effective absolute deadline. */
  deadlineFor(requestId: string): string | undefined {
    return this.deadlineOf(requestId);
  }

  /** @internal Commit a recovered recall pairing batch on the owning conversation carrier. */
  appendRecallPairing(conversationKey: string, requestId: string, changes: readonly Change[]): void {
    if (conversationKey === CONVERSATION_KEY) {
      this.interactiveState().commitRecallPairing(requestId, changes);
      return;
    }
    if (this.workflow?.investigationByHistory(conversationKey) !== undefined) {
      this.workflow.commitRecallPairing(changes);
      return;
    }
    if (this.delegation?.children.has(conversationKey)) {
      if (this.closing || this.delegation.closing) throw new ServiceError('cancelled');
      this.delegation.commit(changes);
      return;
    }
    throw new ServiceError('corrupt-session', 503);
  }

  /** The compaction position this call may start, if it is still open. */
  private awaitingSummary(): { submission: Submission; subject: SummarySubject } | null {
    const recovery = this.awaitingRecovery();
    const subject = interruptedSummary(this, recovery) ?? awaitingContinuation(this, recovery);
    if (subject === null) return null;
    const submission = this.submissions.get(subject.requestId);
    return submission === undefined ? null : { submission, subject };
  }

  /** Whether this input's own carrier already published a terminal.

      A workflow or loop input settles through its record; an interactive one
      keeps the delivery state that included it and the turn is its terminal. */
  private carrierSettled(requestId: string): boolean {
    return this.inputSettled(requestId) || (this.interactive?.turnSettled(requestId) ?? false);
  }

  /** Dispatch every replacement one input's conversations still owe.

      Descendants go first: an interactive completion gate waits for its
      children, so a continuing parent must not see a child that still holds an
      adopted replacement closed as an interrupted position. Each position then
      names its own conversation, whose carrier drives it to that carrier's own
      terminal; the input's settlement stays with this recovery task. A stopped,
      closed or settled input ends the loop, and a blocked checkpoint keeps its
      recovery position for a later allowed call. */
  private async continueAdopted(submission: Submission, requestId: string): Promise<void> {
    await this.continueAdoptedChildren(requestId);
    // One snapshot: a drive that publishes its own terminal does not have to
    // re-derive the same positions, and one that fails before writing leaves
    // this call unable to dispatch the same replacement twice.
    const positions = adoptedContinuations(this.journal.records, requestId);
    for (const position of positions) {
      if (this.closing || this.carrierSettled(requestId)) return;
      const current = this.inputs.get(requestId);
      if (current !== undefined && this.isBlockedCheckpoint(current)) return;
      const interactive = this.interactive;
      if (interactive !== null && position.conversationKey === CONVERSATION_KEY) {
        await interactive.continueTurn(submission, requestId, position);
        continue;
      }
      if (this.workflow?.investigationByHistory(position.conversationKey) !== undefined) {
        await this.continueInvestigation(submission, requestId, position);
      }
    }
  }

  /** Dispatch every replacement one input's child conversations still owe.

      The position names its own conversation, so the child whose round was
      compacting drives the adopted request on that same conversation and turn
      and settles through its ordinary terminal; the parent's wait then wakes
      through the existing notification. */
  private async continueAdoptedChildren(requestId: string): Promise<void> {
    const delegation = this.delegation;
    if (delegation === null) return;
    for (const child of [...delegation.children.values()]) {
      if (child.record.requestId !== requestId || child.record.status !== 'working') continue;
      const positions = adoptedContinuations(this.journal.records, requestId)
        .filter(position => position.conversationKey === child.record.key);
      for (const position of positions) {
        await continueChild(delegation, child.record.key, position);
      }
    }
  }

  /** Continue one investigation from the replacement it adopted before the crash.

      The awaiting input is bound to its latest committed checkpoint first, so
      the drive reads the same workflow state and cancel signal this session
      owns; its end candidate commits into the same checkpoint entry, and the
      settlement that follows advances from that saved checkpoint. */
  private async continueInvestigation(submission: Submission, requestId: string, position: CompactionContinuation): Promise<void> {
    const workflow = this.workflow;
    const record = this.inputs.get(requestId);
    if (workflow === null || record === undefined) throw new ServiceError('corrupt-session', 503);
    workflow.bind(submission, record, this.journal.records.get(WORKFLOW_KEY));
    await workflow.continueInvestigation(position);
  }

  /** Start the summary resume the awaiting input's own position owns.

      The task runs after the `execute` grant this call already passed, and the
      resume rechecks the same gates and source authority before its own send.
      It carries the submission so `close` cancels it like any other drive, and
      the terminal it publishes is what `wait` returns. While it runs the input
      owns no awaiting recovery: that is what keeps a repeated call from
      settling the input a second time under the same position. */
  private resumeSummary(pending: { submission: Submission; subject: SummarySubject }): void {
    this.recovering = null;
    this.summaryResume = pending.submission;
    pending.submission.attach(this.finishSummary(pending));
  }

  /** @internal Whether a recovery-owned summary resume is still running. */
  summaryResuming(): boolean {
    return this.summaryResume !== null;
  }

  /** Finish the interrupted compaction, continue its adopted replacement, then settle.

      An exhausted opportunity is the input's own budget failure, which is what
      the interrupted round would have ended as; anything else — an adopted
      block, a refused resume or a superseded position — leaves the input's
      settlement to the same path it would have taken without a compaction,
      after the adopted block exists.

      An adopted replacement is not the input's answer: the conversation whose
      round was compacting continues it on its own identity before the input's
      own settlement, exactly as the interrupted round would. That drive can
      reach its own terminal, which already carried the queue or schedule
      consequence, or publish a blocked checkpoint that keeps the recovery
      position for a later allowed call. A saved stop decision and a reached
      deadline keep their own settlement instead. */
  private async finishSummary(pending: { submission: Submission; subject: SummarySubject }): Promise<void> {
    const requestId = pending.subject.requestId;
    try {
      let verdict: SummaryResume = null;
      try {
        verdict = await resumeInterruptedSummary(this, pending.submission, pending.subject);
      } catch (error) {
        // 拒绝/不可确认/期限:摘要续做零写入,收尾仍由既有优先级判定。
        if (!(error instanceof ServiceError)) throw error;
        verdict = null;
      }
      // A close began meanwhile: it publishes the stop-unknown projection in
      // memory and keeps the checkpoint, so this settlement writes nothing.
      if (this.closing) return;
      try {
        const current = this.inputs.get(requestId);
        const concluded = current !== undefined && (this.stoppedTerminal(current) !== null || expired(current.deadlineAt));
        if (verdict !== 'context-budget' && !concluded) await this.continueAdopted(pending.submission, requestId);
        const continued = this.inputs.get(requestId);
        if (continued !== undefined && this.isBlockedCheckpoint(continued)) {
          // The continuation itself found the decision unavailable: that
          // checkpoint is the position a later allowed recover re-enters, so
          // this call neither settles nor samples it again.
          this.recovering = pending.submission;
          return;
        }
        // The continuation published its own terminal through the ordinary
        // path, which already carried the queue promotion or schedule revision.
        if (this.closing || this.carrierSettled(requestId)) return;
        // Sampling and dispatch are over: from here the settlement owns the
        // input, so a repeated recover() may run its own path again.
        if (this.summaryResume === pending.submission) this.summaryResume = null;
        let resume: (() => boolean) | null = null;
        if (verdict === 'context-budget') {
          const interactive = this.interactive;
          if (interactive !== null) resume = interactive.settleRecovery(verdict);
          else {
            const record = this.inputs.get(requestId);
            if (record !== undefined) this.failInput(pending.submission, record, verdict);
          }
        } else {
          this.recovering = pending.submission;
          resume = this.settleRecovery();
        }
        this.check('execute');
        this.continueRecovery(resume);
      } catch (error) {
        if (error instanceof ServiceError) return;
        throw error;
      }
    } finally {
      if (this.summaryResume === pending.submission) this.summaryResume = null;
    }
  }

  /** Close blocked checkpoints that a stop or a deadline already owns.

      A live block is left untouched: clearing it is the resume, and that
      waits for the execute grant. */
  private settleBlocked(): void {
    const interactive = this.interactive;
    if (interactive !== null) {
      interactive.settleBlockedTurns();
      return;
    }
    for (const record of [...this.inputs.values()]) {
      if (!this.isBlockedCheckpoint(record)) continue;
      const submission = this.submissions.get(record.requestId);
      if (submission === undefined || record.status !== 'blocked') continue;
      const stopped = this.stoppedTerminal(record);
      if (stopped !== null) {
        this.closeBlockedInput(submission, record, stopped);
        continue;
      }
      if (!expired(record.deadlineAt)) continue;
      this.closeBlockedInput(submission, record, {
        requestId: record.requestId,
        content: record.content,
        status: 'failed',
        code: 'deadline',
        acceptedAt: record.acceptedAt,
        failedAt: now(),
        ...(record.deadlineAt === undefined ? {} : { deadlineAt: record.deadlineAt }),
        ...(record.selection === undefined ? {} : { selection: record.selection }),
        ...keepOrigin(record),
      });
    }
  }

  /** Continue live blocked checkpoints after the execute grant.

      Nothing here runs unless settlement, the binding gate and `check('execute')`
      already passed. A schedule-level loop block has no active round and is
      left blocked. A workflow or loop checkpoint a delegated child's
      unavailable completion gate handed up has no finished driver to restart:
      that driver is still suspended in the wait for the child, so re-arming the
      child is the resume and a second driver beside the waiting one would judge
      the same work twice. */
  private resumeBlocked(): boolean {
    const interactive = this.interactive;
    if (interactive !== null) return interactive.resumeBlockedTurns();
    let resumed = false;
    for (const record of [...this.inputs.values()]) {
      if (!this.isBlockedCheckpoint(record)) continue;
      if (this.channel.kind === 'loop' && this.loop?.view()?.active !== record.requestId) continue;
      const submission = this.submissions.get(record.requestId);
      if (submission === undefined || (submission.settling() && !submission.blocked())) continue;
      if (this.channel.kind === 'generation') {
        const found = frozenAnswerRef(this, record.requestId);
        if (found === null) continue;
        authorizeSourceRead(this, skillSources(record));
        const opened = this.reopenBlockedInput(submission, record);
        submission.attach(runGeneration(this, this.channel, submission, opened, found));
        resumed = true;
        continue;
      }
      authorizeSourceRead(this, skillSources(record));
      const delegation = this.delegation;
      const parked = delegation !== null && hasParkedChild(delegation, record.requestId);
      const opened = this.reopenBlockedInput(submission, record);
      if (delegation !== null && parked) resumeParked(delegation, record.requestId);
      if (parked && submission.running()) {
        resumed = true;
        continue;
      }
      const workflow = this.workflow;
      if (workflow === null) throw new ServiceError('corrupt-session', 503);
      workflow.bind(submission, opened, this.journal.records.get(WORKFLOW_KEY));
      submission.attach(this.resumeWorkflow(workflow, submission, opened));
      resumed = true;
    }
    return resumed;
  }

  /** Whether this input is a blocked checkpoint, not a finished result. */
  private isBlockedCheckpoint(record: InputRecord): boolean {
    if (this.channel.kind === 'workflow') {
      const current = this.journal.records.get(CURRENT_KEY);
      if (!isJsonObject(current) || record.branchId !== current.branchId) return false;
    }
    return record.status === 'blocked';
  }

  /** Replace one blocked input with a stop or deadline terminal. No timer. */
  private closeBlockedInput(submission: Submission, record: InputRecord, terminal: TerminalInput): void {
    this.workflow?.bind(submission, record, this.journal.records.get(WORKFLOW_KEY));
    this.finishInput(submission, terminal, true, undefined, true);
  }

  /** Put a blocked input back to accepted without touching its deadline. */
  private reopenBlockedInput(submission: Submission, record: InputRecord): InputRecord {
    if (record.status !== 'blocked') throw new ServiceError('corrupt-session', 503);
    const opened: InputRecord = {
      requestId: record.requestId,
      content: record.content,
      status: 'accepted',
      acceptedAt: record.acceptedAt,
      ...(record.deadlineAt === undefined ? {} : { deadlineAt: record.deadlineAt }),
      ...(record.selection === undefined ? {} : { selection: record.selection }),
      ...keepOrigin(record),
    };
    this.appendBusiness([{ id: `input:${opened.requestId}`, value: opened }]);
    this.inputRecord = opened;
    this.inputs.set(opened.requestId, opened);
    submission.reopen();
    return opened;
  }

  /** Whether the recorded binding no longer names the deployed implementation.

      A session without a binding record keeps its original behaviour: the
      journal proves no drift, so no gate may invent one. */
  implementationDrifted(): boolean {
    return this.boundHash !== null && this.boundHash !== this.availableHash;
  }

  /** The implementation section of the view, once a binding exists. */
  private implementationView(): ImplementationView | null {
    if (this.boundHash === null) return null;
    return { boundHash: this.boundHash, availableHash: this.availableHash, compatible: this.boundHash === this.availableHash };
  }

  /** Accept the deployed implementation at a quiescent turn boundary.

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
      explicit layer is already empty accepts the same confirmation without
      appending. Nothing else changes: no input, no history, no frozen
      request, no branch head, and the creation snapshot stays the source of
      options and host defaults. */
  rebind(request: RebindRequest): void {
    if (this.channel.kind !== 'interactive') throw new ServiceError('unsupported-capability');
    const expected = expectedHead(request.expectedHead);
    const { implementationHash } = request;
    if (typeof implementationHash !== 'string' || implementationHash === '') throw new ServiceError('invalid-input');
    this.check('configure');
    const current = this.journal.records.get(CURRENT_KEY);
    if (!isJsonObject(current)) throw new ServiceError('corrupt-session', 503);
    if (!currentMatches(current, expected)) throw new ServiceError('stale-branch', 409);
    if (implementationHash !== this.availableHash) throw new ServiceError('implementation-mismatch', 409);
    if (hasOpenWork(openWork(this)) || backgroundResourcesActive(this)) throw new ServiceError('session-busy', 409);
    this.commitRebind();
  }

  /** Append the accepted binding snapshot and clear the explicit configuration.

      The append bypasses the timeline decorator on purpose: a rebind adds
      no node and must not move the branch head the caller just confirmed.
      The binding record is coordination, not activity, so no watcher sees
      it; the journal's version history keeps every earlier snapshot. A
      non-empty explicit layer is cleared in the same batch, which resets the
      public values to the creation snapshot's host defaults without
      rewriting that snapshot. When the hash already matches and the layer is
      already empty, nothing is appended. */
  private commitRebind(): void {
    const changes = this.explicitResetChanges();
    if (this.boundHash !== this.availableHash) {
      changes.unshift({ id: BINDING_KEY, value: bindingRecord(this.availableHash, now()) });
    }
    if (changes.length === 0) return;
    this.journal.append(changes);
    this.boundHash = this.availableHash;
  }

  /** Settlement half of generation recovery: the interrupted input closes
      with its own deadline fact first — an expired input ends as the
      `deadline` failure it had already reached, a live one with
      `result-unknown` — under every gate decision, and nothing resumes
      (design-f12 D3). */
  private settleInterrupted(): (() => boolean) | null {
    const submission = this.recovering;
    if (submission === null) return null;
    this.recovering = null;
    const record = this.inputRecord as InputRecord;
    this.failInput(submission, record, expired(this.deadlineOf(record.requestId)) ? 'deadline' : 'result-unknown');
    return () => true;
  }

  /** Settlement half of workflow recovery; returns the resume the gate rules.

      The closures are the priority 1-3 extensions of decisions already saved
      (design-f12 D3), so they run under every gate decision: a saved stop
      decision finishes the input as cancelled and resolves the interruption;
      the input's own deadline is judged next exactly as generation recovery
      judges it — an expired one ends as the `deadline` failure it had already
      reached, its investigation closures and, for a loop round, the schedule
      revision committing in that one batch, and nothing resumes — while a
      live deadline keeps the checkpoint and lets the interruption closure
      commit alone. The returned closure re-drives the input from the checkpoint
      — only that resume waits for `execute`, and while it is refused the
      interruption stays pending, so a later allowed recover resumes the same
      input. Loop recovery reuses this settlement for its interrupted round. */
  settleWorkflow(workflow: WorkflowSession): (() => boolean) | null {
    const submission = this.recovering;
    const record = submission === null ? null : this.inputs.get(submission.requestId) ?? null;
    if (submission === null || record === null) return null;
    workflow.bind(submission, record, this.journal.records.get(WORKFLOW_KEY));
    const stopped = this.stoppedTerminal(record);
    if (stopped !== null) {
      this.recovering = null;
      // The saved stop decision reopened this session, so the investigation
      // closures it finishes belong to the recovery family (§5.5).
      this.finishInput(submission, stopped, true);
      return () => true;
    }
    // The original deadline is judged before the checkpoint is kept, the same
    // criterion generation recovery applies: an expired one ends as the
    // `deadline` failure it had already reached — the terminal and the
    // interrupted investigations' closures commit as one batch, a loop round
    // carrying its schedule revision too — and nothing re-drives.
    if (expired(this.deadlineOf(record.requestId))) {
      this.recovering = null;
      // The interruption reopened this session, so these closures belong to
      // the recovery family (§5.5) exactly like the stop settlement above.
      this.finishInput(submission, { ...record, status: 'failed', code: 'deadline', failedAt: now() }, true);
      return () => true;
    }
    // The interruption closure commits alone: the input itself keeps its
    // checkpoint, and advance resumes from the last committed revision.
    const closures = workflow.closureChanges('result-unknown', true);
    if (closures.length > 0) {
      this.appendBusiness(closures);
      workflow.adoptClosures(closures);
      if (this.delegation !== null) notify(this.delegation);
    }
    return () => {
      if (this.recovering === null) return false;
      this.recovering = null;
      submission.attach(this.resumeWorkflow(workflow, submission, record));
      return true;
    };
  }

  /** Resume the workflow driver; a failure still reaches a persisted terminal.

      A close() abort keeps the checkpoint instead: close() releases the waiter
      in memory with `stop-unknown`, and a business cancel already persisted its
      own terminal. */
  private async resumeWorkflow(workflow: WorkflowSession, submission: Submission, record: InputRecord): Promise<void> {
    try {
      await runWorkflow(workflow);
    } catch (error) {
      if (submission.signal.aborted && !this.settled(record.requestId)) return;
      this.finalize(submission, record, error instanceof ServiceError ? error.code : 'internal-error');
    }
  }

  /** Return the deadline one admitted input persisted at submit, if any. */
  private deadlineOf(requestId: string): string | undefined {
    const input = this.interactive?.inputs.get(requestId);
    if (input !== undefined) return (input.turnId === undefined ? undefined : this.interactive?.turns.get(input.turnId)?.deadlineAt) ?? input.deadlineAt;
    return this.inputs.get(requestId)?.deadlineAt;
  }

  /** Cancel in-flight work, wait for it within a bound, then close the journal.

      Closing keeps the recoverable checkpoint: it is not a business cancel
      and never writes a stop decision or a terminal record. A provider or
      host callback that ignores cooperative cancellation cannot keep the
      server open forever: the wait is bounded, and a waiter whose input
      never reached a projection is released with `stop-unknown` — the same
      code the abandoned attempt recorded — while the journal still closes.
      The loop timer is dropped first, and once more before the journal
      closes: a round settling during the wait may have armed a new one.

      Background work is sealed in the same first step. Every task this
      session still manages is signalled immediately and joined in parallel
      with the existing drivers, under one grace measured from this call.
      Project 2 ordinary host work still in `activeToolCalls` shares that
      same grace and is not reported done before it leaves. The journal
      still closes when the grace ends without a confirmed exit; the host
      then hears `stop-unconfirmed` and the original slot stays occupied.
      A session that did not opt into project 2 does not wait on
      `activeToolCalls`. */
  async close(): Promise<void> {
    this.closing = true;
    const backgroundStopped = this.background?.close(BACKGROUND_STOP_CONFIRM_MS) ?? Promise.resolve(true);
    const scheduledStopped = this.confirmScheduledExit(BACKGROUND_STOP_CONFIRM_MS);
    // Observations end where closing begins: a queued terminal is never
    // leaked to a caller whose session is gone, and no observer waits for the
    // business join below. The retained preview drafts are dropped right
    // after their owners are invalidated.
    closeWatchers(this.watchers);
    this.attemptObservations.dropRetained({}, this.journal.records);
    let failure: unknown = null;
    try {
      // Wake the delegation tree first: its drives stop without writing, so
      // the recoverable checkpoints stay exactly as committed.
      this.loop?.cancelTimer();
      this.delegation?.beginClose();
      if (this.manualDriver !== null) {
        const driver = this.manualDriver;
        driver.abort();
        await driver.join(stopWaitMs(getManual(this, driver.requestId)?.deadlineAt));
      }
      for (const submission of this.submissions.values()) submission.abort();
      const joined = await Promise.allSettled([...this.submissions].map(async ([requestId, submission]) => {
        await submission.join(stopWaitMs(this.deadlineOf(requestId)));
        if (!submission.published()) submission.finish({ status: 'failed', code: 'stop-unknown' });
      }));
      const rejected = joined.find(item => item.status === 'rejected');
      if (rejected?.status === 'rejected') throw rejected.reason;
      this.recordStopUnknown();
    } catch (error) {
      failure = error;
    }
    let confirmed = true;
    try {
      confirmed = (await backgroundStopped) && (await scheduledStopped);
    } catch (error) {
      if (failure === null) failure = error;
      confirmed = false;
    }
    try {
      this.loop?.cancelTimer();
      this.journal.close();
    } catch (error) {
      if (failure === null) failure = error;
    }
    if (failure !== null) throw failure;
    if (!confirmed) throw new ServiceError('stop-unconfirmed', 503);
  }

  /** Project 2 ordinary work shares close's grace. Any other session is already confirmed.

      The promise stays pending until the calls leave or the grace fires.
      Resolving `true` is the actual exit, not the decision to stop. */
  private confirmScheduledExit(graceMs: number): Promise<boolean> {
    if (!this.schedulingResourcesActive()) return Promise.resolve(true);
    if (!(Number.isFinite(graceMs) && graceMs > 0)) return Promise.resolve(false);
    return new Promise(resolve => {
      let done = false;
      const finish = (confirmed: boolean): void => {
        if (done) return;
        done = true;
        timer.cancel();
        this.toolExitWaiters.delete(onExit);
        resolve(confirmed);
      };
      const onExit = (): void => {
        if (!this.schedulingResourcesActive()) finish(true);
      };
      this.toolExitWaiters.add(onExit);
      const timer = callLater(graceMs, () => finish(!this.schedulingResourcesActive()));
      onExit();
    });
  }

  /** Current read of one frozen answer, including each background note's original tool.

      The note list is not material by itself. A non-empty list is re-read from
      the request's own fixed history, restoring each handed-off call's prepared
      value and dispatch sources, and asked as that original tool's current
      `read`. An empty list keeps the request's existing source check only. */
  authorizeAnswerSources(request: FrozenRequest): void {
    authorizeRequestRead(this, request);
    authorizeSchedulingSources(this, request);
    const notes = readBackgroundNotes(request.backgroundNotes);
    if (notes.length === 0) return;
    const source = request.historySource;
    if (source === undefined) throw new ServiceError('corrupt-session', 503);
    const snapshot = captureHistory(this, {
      ...(source.branchId === null ? {} : { branchId: source.branchId }),
      ...(source.head === null ? {} : { head: source.head }),
      untilCommit: source.untilCommit,
    });
    const messages = checkedMessages(this, snapshot, source.conversationKey);
    const artifactsDir = artifactsDirOf(this.journal.path);
    for (const { taskId } of notes) {
      const origin = backgroundOrigin(snapshot.records, messages, taskId);
      this.checkTool('read', {
        name: origin.name,
        arguments: backgroundOriginPrepared(artifactsDir, origin),
      }, backgroundOriginSources(origin));
    }
  }

  /** List the current branch's visible main-conversation tasks. No raw result.

      The host may call this when no turn is active; an open later turn does
      not by itself refuse the list. Each task is kept only when the current
      `read` of its original prepared value and frozen sources allows it; a
      denial omits that task, and an unavailable decision fails the whole list. */
  listBackgroundTasks(): BackgroundTaskListing[] {
    const tasks = this.requireBackground('read');
    const snapshot = captureHistory(this);
    const messages = checkedMessages(this, snapshot, CONVERSATION_KEY);
    const branchId = currentBranch(this.journal.records);
    const listed: BackgroundTaskListing[] = [];
    for (const view of tasks.list()) {
      if (view.origin.branchId !== branchId || view.origin.conversationKey !== CONVERSATION_KEY) continue;
      const decision = this.backgroundRead(snapshot.records, messages, view.origin.taskId);
      if (decision === false) continue;
      if (decision !== true) throw new ServiceError('authorization-unavailable', 503);
      listed.push(backgroundListing(view));
    }
    if (this.closing || this.journal.closed) throw new ServiceError('session-closed', 503);
    return listed;
  }

  /** Ask one same-branch main-conversation task to stop, then return its listing.

      `cancel` is checked before the task is identified. An open later turn
      does not refuse this. The original tool is then read with the prepared
      value and sources frozen on its handed-off call. The returned view
      never carries the raw result. */
  cancelBackgroundTask(taskId: string): BackgroundTaskListing {
    if (typeof taskId !== 'string' || taskId === '') throw new ServiceError('invalid-input');
    const tasks = this.requireBackground('cancel');
    const view = tasks.get(taskId);
    const branchId = currentBranch(this.journal.records);
    if (view === undefined || view.origin.branchId !== branchId || view.origin.conversationKey !== CONVERSATION_KEY) {
      throw new ServiceError('background-task-not-found', 404);
    }
    const snapshot = captureHistory(this);
    const messages = checkedMessages(this, snapshot, CONVERSATION_KEY);
    const decision = this.backgroundRead(snapshot.records, messages, taskId);
    if (decision === false) throw new ServiceError('forbidden', 403);
    if (decision !== true) throw new ServiceError('authorization-unavailable', 503);
    if (this.closing || this.journal.closed) throw new ServiceError('session-closed', 503);
    tasks.cancel(taskId);
    const next = tasks.get(taskId);
    if (next === undefined) throw new ServiceError('background-task-not-found', 404);
    return backgroundListing(next);
  }

  /** The enabled table. The action gate runs before the close re-check.

      An authorization callback can re-enter and start `close`, so a session
      that was open at entry is closed again after the decision. An open turn
      is not a refusal: the host may use this when no turn is active, and may
      also stop a same-branch main task while a later turn is running. */
  private requireBackground(action: 'read' | 'cancel'): BackgroundTasks {
    if (this.background === null) throw new ServiceError('unsupported-capability');
    if (this.closing || this.journal.closed) throw new ServiceError('session-closed', 503);
    this.check(action);
    if (this.closing || this.journal.closed) throw new ServiceError('session-closed', 503);
    return this.background;
  }

  /** Current `read` of one published task's original tool, from the fixed path. */
  private backgroundRead(records: ReadonlyMap<string, unknown>, messages: ReturnType<typeof checkedMessages>, taskId: string): boolean | null {
    const origin = backgroundOrigin(records, messages, taskId);
    return this.toolDecision('read', {
      name: origin.name,
      arguments: backgroundOriginPrepared(artifactsDirOf(this.journal.path), origin),
    }, backgroundOriginSources(origin));
  }

  /** Append the terminal record, adopt it and publish the projection.

      A workflow terminal also closes its still-active investigations in the
      same batch, so no phase conclusion survives a stopped flow. A loop round
      carries its schedule revision in that batch too, so a finished round and
      its next fixed point are one fact. A recovery finish (`recoverInput`)
      belongs to the reopened session: only then may the plain investigations'
      unpaired dispatch markers close, and its batch commits under every gate
      decision — it adopts the schedule revision but leaves the timer to the
      gated resume (design-f12 D3). */
  private finishInput(submission: Submission, terminal: TerminalInput, recoverInput = false, qualify?: () => void, replaceBlocked = false): void {
    const current = this.inputs.get(terminal.requestId);
    const replacing = replaceBlocked && current?.status === 'blocked';
    if (!replacing && this.inputSettled(terminal.requestId)) {
      qualify?.();
      return;
    }
    const stopped = this.stoppedTerminal(terminal) ?? terminal;
    const closureCheckpoint = qualify === undefined ? undefined : this.workflow?.record();
    const closureCause = replacing && stopped.status === 'failed' && stopped.code === 'deadline'
      ? 'result-unknown'
      : stopped.status === 'cancelled' ? 'cancelled' : closureCode(stopped);
    let closures = this.workflow?.closureChanges(closureCause, recoverInput || replacing) ?? [];
    const schedule = this.loop?.terminalChanges(stopped) ?? [];
    // Workflow success supplies its invocation gate. Staging above can invoke
    // the host clock; final checkpoint rebasing and append invoke no callbacks.
    qualify?.();
    if (closureCheckpoint !== undefined) closures = this.workflowState().refreshClosureCheckpoint(closures, closureCheckpoint);
    this.appendBusiness([{ id: `input:${stopped.requestId}`, value: stopped }, ...closures, ...schedule]);
    this.inputRecord = stopped;
    this.inputs.set(stopped.requestId, stopped);
    this.workflow?.adoptClosures(closures);
    this.loop?.adoptSchedule(schedule, !recoverInput);
    if (this.delegation !== null) notify(this.delegation);
    submission.finish(submissionView(stopped));
  }

  /** Return the interactive state; only interactive sessions carry one. */
  private interactiveState(): InteractiveSession {
    const interactive = this.interactive;
    if (interactive === null) throw new ServiceError('invalid-channel');
    return interactive;
  }

  /** Return the workflow state; only workflow sessions carry one. */
  private workflowState(): WorkflowSession {
    const workflow = this.workflow;
    if (workflow === null) throw new ServiceError('invalid-channel');
    return workflow;
  }

  /** Bytes of the journal line `recover()` would append after `pending` commits.

      The running mark is applied to a copy, then the same closure constructors
      `recover()` uses stage the close against that copy. Nothing is written
      and no carrier, checkpoint or revision is changed. A line that cannot be
      spelled does not fit. The measurement does not read the host clock. A
      stored workflow or loop deadline would choose between two closes; both
      are measured and the larger line wins. */
  previewRecoveryBytes(pending: readonly Change[]): number {
    const kind = this.channel.kind;
    if (kind !== 'interactive' && kind !== 'workflow' && kind !== 'loop') return 0;
    const runningSeq = this.journal.seq + 1;
    const running = this.decorateCommitted(this.journal.records, runningSeq, pending);
    const after = new Map(this.journal.records);
    for (const change of running) after.set(change.id, change.value);
    const shapes = kind === 'interactive'
      ? [this.interactiveState().previewRecovery(after, pending)]
      : this.workflowRecoveryShapes(after, pending);
    const seq = runningSeq + 1;
    const point: PointKind | undefined = kind === 'interactive' ? 'interactive-turn' : undefined;
    let largest = 0;
    for (const business of shapes) {
      if (business.length === 0) continue;
      const bytes = journalLineBytes(seq, this.decorateCommitted(after, seq, business, point));
      if (bytes > largest) largest = bytes;
    }
    return largest;
  }

  /** The workflow or loop closes `recover()` might commit, without reading the clock.

      A saved stop is one close. With no deadline the live `result-unknown`
      close is the only one. A stored deadline is not compared with `now()`:
      the live close omits the input terminal and the schedule, while the
      expired close adds both and stamps `deadline`. Neither shape contains
      the other, so the caller keeps the larger byte count. */
  private workflowRecoveryShapes(records: ReadonlyMap<string, unknown>, pending: readonly Change[]): Change[][] {
    const workflow = this.workflow;
    if (workflow === null || workflow.requestId === '') return [[]];
    const record = this.inputs.get(workflow.requestId);
    const preview = { records, pending };
    if (record === undefined) return [workflow.closureChanges('result-unknown', true, preview)];
    const saved = this.stoppedTerminal(record, PREVIEW_STAMP);
    if (saved !== null) return [this.finishPreview(saved, preview)];
    const live = workflow.closureChanges('result-unknown', true, preview);
    if (this.deadlineOf(record.requestId) === undefined) return [live];
    const failed: TerminalInput = { ...record, status: 'failed', code: 'deadline', failedAt: PREVIEW_STAMP };
    return [live, this.finishPreview(failed, preview)];
  }

  /** The input-terminal batch `finishInput` commits for a recovery close, without writing it.

      An empty saved `requestedAt` is stamped with {@link PREVIEW_STAMP}, the
      same width as `now()`, so this preview does not read the host clock. */
  private finishPreview(terminal: TerminalInput, preview: { records: ReadonlyMap<string, unknown>; pending: readonly Change[] }): Change[] {
    const stopped = this.stoppedTerminal(terminal, PREVIEW_STAMP) ?? terminal;
    const cause = stopped.status === 'cancelled' ? 'cancelled' : closureCode(stopped);
    const closures = this.workflow?.closureChanges(cause, true, preview) ?? [];
    const schedule = this.loop?.terminalChanges(stopped, PREVIEW_STAMP) ?? [];
    return [{ id: `input:${stopped.requestId}`, value: stopped }, ...closures, ...schedule];
  }

  /** Timeline decoration of one business batch, the same shape `appendBusiness` commits. */
  private decorateCommitted(before: ReadonlyMap<string, unknown>, seq: number, changes: readonly Change[], pointKind?: PointKind): readonly Change[] {
    let decorated: readonly Change[] = changes;
    this.attemptObservations.append(changes, merged => {
      decorated = decorateTimeline(this.channel.kind, before, seq, this.carryExplicitLayer(merged), pointKind);
    });
    return decorated;
  }

  /** Append one business batch with its timeline facts, without mirroring it.

      The journal publishes the business records and their node atomically. A
      failed append therefore leaves both the records and current head where
      they were; callers keep their existing adopt/register/publish order after
      this method returns. */
  appendBusiness(changes: readonly Change[], pointKind?: PointKind): void {
    this.attemptObservations.append(changes, merged => {
      const carried = this.carryExplicitLayer(merged);
      const batch = decorateTimeline(this.channel.kind, this.journal.records, this.journal.seq + 1, carried, pointKind);
      this.commitChanges(batch);
    });
  }

  /** @internal Commit one final batch, then publish its committed-activity notice.

      The Journal owns the physical batch: only a successful append publishes a
      notice, and a capture or queue failure ends affected observers instead of
      turning the committed business write into a failure. Callers keep their
      own mirror, adoption and handle-registration order after this returns;
      the Journal never learns about observers. The preview registry settles
      before the notifications this batch publishes, so its events already see
      the committed draft state. */
  commitChanges(changes: readonly Change[]): number {
    const seq = this.journal.append(changes);
    this.attemptObservations.settle(changes, this.journal.records);
    notifyWatchers(this.watchers, this, seq, changes);
    return seq;
  }

  /** Commit one batch that changes no input record, then mirror its records. */
  commitBatch(changes: readonly Change[]): void {
    if (changes.length === 0) return;
    this.commitChanges(changes);
    this.loop?.adoptSchedule(changes);
  }

  /** Append one workflow batch through the session's commit boundary. */
  appendWorkflow(changes: readonly Change[]): void {
    this.appendBusiness(changes);
  }

  /** Report whether one input already reached a terminal or checkpoint state. */
  inputSettled(requestId: string): boolean {
    const record = this.inputs.get(requestId);
    return record !== undefined && SETTLED.includes(record.status);
  }

  /** Whether a new tree-quota stop would be a second terminal.

      An interactive input stays `included` for its whole turn. The turn is
      what settles it, matching the shared input-tree rule. A session that is
      already closing does not take a new quota failure either. */
  treeSettled(requestId: string): boolean {
    if (this.closing) return true;
    if (this.interactive?.turnSettled(requestId) === true) return true;
    return this.inputSettled(requestId);
  }

  /** Freeze logical model requests for one external input, or fail it closed.

      `append` is the carrier's own commit. The quota read and that append
      share this call and do not wait. */
  commitOwnedModel(requestId: string, changes: readonly Change[], append: (changes: readonly Change[]) => void): boolean {
    return commitModelRequest(this.treeLedger(append), requestId, changes);
  }

  /** Admit one tool batch against the input's shared tool quota. */
  admitOwnedTools(requestId: string, calls: readonly { readonly callRef: string }[]): TreeAdmission {
    return admitToolBatch(this.treeLedger(() => undefined), requestId, calls);
  }

  /** The shared tool ceiling fixed on this input, if it declared one. */
  ownedToolCeiling(requestId: string): number | undefined {
    return toolCeiling(this.treeLedger(() => undefined), requestId);
  }

  /** Fail one external input for a shared quota unless it already stopped. */
  failOwnedTree(requestId: string, code: string): void {
    failTree(this.treeLedger(() => undefined), requestId, code);
  }

  /** The committed facts and the stop this input's shared quota reads. */
  private treeLedger(append: (changes: readonly Change[]) => void): TreeLedger {
    const session = this;
    return {
      get records() { return session.journal.records; },
      settled: requestId => session.treeSettled(requestId),
      input: requestId => session.inputs.get(requestId) ?? session.journal.records.get(`input:${requestId}`),
      hasSubmission: requestId => session.submissions.has(requestId),
      append,
      fail: (requestId, code) => session.failTreeInput(requestId, code),
    };
  }

  /** Close one external input. An interactive failure closes its turn. */
  private failTreeInput(requestId: string, code: string): void {
    if (this.interactive !== null) {
      this.interactive.failTree(requestId, code);
      return;
    }
    const submission = this.submissions.get(requestId);
    const record = this.inputs.get(requestId);
    if (submission === undefined || record === undefined) throw new ServiceError(code);
    this.failInput(submission, record, code);
  }

  /** One committed tool call record, resolved by its callRef. */
  callRecord(callRef: unknown): CallRecord | undefined {
    if (typeof callRef !== 'string') return undefined;
    const value = this.journal.records.get(`call:${callRef}`);
    return isJsonObject(value) ? (value as CallRecord) : undefined;
  }

  /** Ask the host for one provider's credential for this session principal. */
  secretFor(provider: Provider): string {
    return resolveSecret({ provider, principal: this.principal, resolveCredential: this.resolveCredential });
  }

  /** Persist one attempt of a workflow phase unless its input already settled. */
  recordWorkflowAttempt(requestId: string, requestRef: string, attempt: AttemptRecord): boolean {
    if (this.inputSettled(requestId)) return false;
    return this.commitAttempt(requestId, requestRef, attempt, [], changes => this.appendBusiness(changes));
  }

  /** Persist one attempt of a delegated conversation unless its input settled. */
  recordDelegationAttempt(requestId: string, requestRef: string, attempt: AttemptRecord): boolean {
    if (this.inputSettled(requestId)) return false;
    return this.commitAttempt(requestId, requestRef, attempt, [], changes => this.appendBusiness(changes));
  }

  /** Persist an explicit workflow save and request its qualified point. */
  commitWorkflow(revise: (latest: WorkflowRecord) => WorkflowRecord, qualify?: () => void): WorkflowRecord {
    qualify?.();
    // The qualifier's clock may itself commit a sibling revision. The supplied
    // revision is pure over a prepared JSON value, so read latest only now.
    const workflow = this.workflowState();
    const basis = workflow.record();
    const record = revise(basis);
    if (workflow.channel.progress !== undefined) {
      record.progress = evaluateProgress(workflow.channel, record);
      qualify?.();
      // Projection and its JSON getters, then the final qualifier's clock, may
      // commit a newer checkpoint. Unrelated request/attempt batches are allowed.
      if (workflow.record() !== basis) throw new ServiceError('invalid-workflow-call');
    }
    this.appendBusiness([{ id: WORKFLOW_KEY, value: record }], 'workflow-checkpoint');
    return record;
  }

  /** Guard the driving task so wait() always resolves to a settled view.

      A close() abort is not a business failure: the input keeps its recoverable
      checkpoint, so no terminal is persisted and close() publishes the
      stop-unknown projection in memory instead. */
  private async driveBinding(channel: Channel, submission: Submission, record: InputRecord, changes: readonly Change[]): Promise<void> {
    try {
      if (pathWorkflow(channel)) {
        const workflow = this.workflowState();
        workflow.bind(submission, record, this.journal.records.get(WORKFLOW_KEY));
        workflow.adopt(changes);
        // A loop round is an ordinary workflow input; only its name differs.
        if (channel.kind === 'loop') await runLoop(workflow);
        else await runWorkflow(workflow);
        return;
      }
      if (channel.kind !== 'generation') throw new ServiceError('invalid-channel');
      await runGeneration(this, channel, submission, record);
    } catch (error) {
      if (submission.signal.aborted && !this.settled(record.requestId)) return;
      this.finalize(submission, record, error instanceof ServiceError ? error.code : 'internal-error');
    }
  }

  /** Persist the failure terminal; a failed write still publishes in memory.

      An unexpected exception — including a host callback error outside
      `Error` — becomes the input's persisted terminal, so a crash never
      leaves a waiter hanging on a result that cannot arrive. When the
      terminal write itself fails, the same code publishes in memory only. */
  private finalize(submission: Submission, record: InputRecord, code: string): void {
    try {
      this.failInput(submission, record, code);
    } catch {
      submission.finish({ status: 'failed', code });
    }
  }
}
