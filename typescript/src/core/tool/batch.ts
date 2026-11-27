/** Tool batches: serial by default, bounded ordinary groups when explicitly enabled.

    With a frozen maxConcurrentTools above one, the full declaration commits
    with undispatched markers, each ordinary group commits its prepared dispatch
    facts before any handler, and receipts commit in model order after all of
    that group's waits. Artifact, conversation and background control calls
    remain serial barriers. A background-eligible wait may end with a handoff.
    The original call and receipt commit before the Session task is published.
    A control call commits its own receipt before applying any task changes.
    The original replay-tier commit behavior below applies to the default path.

    Per call the chain is fixed: parse+schema first (over the raw value and
    again over the `parse` result), then an evidence read resolves its
    reference against the current path's own material. Ordinary execution is
    authorized with the prepared value it will run. An evidence read first
    authorizes the read_artifact operation, then the producing call's
    original prepared value, both over the producer's sources. A background
    continuation then authorizes the original tools over their own frozen
    prepared values and sources. The saved stop is re-read before dispatch. A call whose arguments
    cannot be parsed or validated was accepted and interpreted, so it closes
    `failed`/`invalid-arguments` before authorization. An unaddressable
    reference also stays before authorization. A stop that landed while an
    earlier call awaited leaves this call not-executed: it was never attempted.

    Where the batch's facts commit follows the replay tier until execute is
    entered. A `replay: "safe"` call writes nothing through authorization, so
    a crash or stop before its own execute leaves no declaration and no call.
    A `replay: "unsafe"` call (the default: its external effect must not
    quietly repeat) persists a running dispatch marker before it can leave
    the process. Either tier, at the moment execute is entered, commits that
    same running marker with the prepared snapshot and frozen sources. The
    commit also carries the assistant declaration and a record for every
    sibling, because a durable declaration cannot leave a call with no record.
    A sibling this serial batch has not entered is `dispatchStarted: false`
    whatever its own replay says. Only the call that just crossed its
    linearization point is an unmarked running record. A crash after entry
    reopens that call as dispatched, outcome unconfirmed, and closes it
    through recovery as `failed`/`result-unknown`. Siblings that have not
    crossed their own point close as not-executed, and nothing is run again.

    An early exit — an undecided
    authorization or the turn's stop signal — commits what the batch already
    produced *before* it settles, because external actions already happened and
    the persistence layer must not read as if they never did.

    A serial close that pairs a call already marked `running` cannot fail open.
    The receipt code is judged with the same persistability rule as its message,
    and a thrown value that cannot be read becomes a fixed sentence. If the
    journal still rejects that closing batch with `invalid-json` or
    `record-too-large`, the batch is split one call at a time — each call with
    its receipt — and the original code, message and details stay. Only a
    single call the journal still rejects is retried with the sanitized code
    alone, then with `internal-error`. A `record-too-large` or `invalid-json`
    that still rejects that bounded call stays that input error. It is not
    rewritten into `storage-failed`, and it is not a reason
    to commit `running` in the first place: the dispatch mark is written only
    when the journal line `recover()` would append after that mark still fits.
    A measurement that throws — the host clock, a constructor, serialization,
    an internal assertion — is the same refusal: the call closes
    `not-executed` and `execute` is not entered. The measurement itself does
    not read the host clock.
    Building the close is not allowed to drop the draft either. The receipt
    stamp reads the host clock, but a throw there is replaced with
    {@link PREVIEW_STAMP} and the same diagnosis is still staged: the clock
    changes timestamp precision only, and it does not become the turn's
    `internal-error`. Deadline checks keep reading `deadlineAt` through their
    own `now()`; they do not read the receipt stamp. Details whose keys or
    getter cannot be read are omitted, and the code and message stay. Any
    other throw while a failure record or its receipt is built stages that
    call with its code alone, then with `internal-error`, and still submits.
    The only close that may still fail the turn is a journal write the ladder
    below cannot store.
    The owner builds that line with the same closure constructors the recovery
    close uses — the call terminals and receipts, a working child's subtree,
    a workflow checkpoint revision, the turn or input terminal, and the
    timeline node — against the journal as it will be once the mark commits.
    Otherwise the call closes `not-executed`/`record-too-large` and `execute`
    is not entered. A real write or fsync failure is still `storage-failed`
    and still faults the journal.

    A batch holding a coordination call cannot wait for that boundary: the call
    may suspend on a wait, so the declaration commits ahead of dispatch together
    with a `dispatchStarted: false` placeholder for every call the batch names.
    That placeholder is not a dispatch. Admission of a wait, or entry into
    `execute`, replaces it for that call alone. A crash before either point
    reads the call as not-executed, never as a declaration whose calls have
    no record at all. */
import type { ToolSchedulingMode } from '../../definitions/interactiveChannel.js';
import type { Submitter, ToolAccess, ToolBackground, ToolContext, ToolDefinition } from '../../definitions/tool.js';
import { COORDINATION_TOOL_NAMES, DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS, DEFAULT_TOOL_MAX_LIFETIME_MS } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelToolCall } from '../../llm/types.js';
import { MAX_RECORD_BYTES, type Change } from '../../storage/journal.js';
import { canPersist, clone, isJsonObject, persistableReplacer } from '../../util/json.js';
import { callLater, deadlineAfter, epochMs, expired, millisecondsUntil, now } from '../../util/time.js';
import type { Timer } from '../../util/time.js';
import type { ConversationMessage, ToolCallEntry } from '../conversation/conversation.js';
import type { FrozenRequest } from '../model/request.js';
import { CONVERSATION_KEY, messageChange } from '../conversation/conversation.js';
import { overlayMessages, PREVIEW_STAMP } from '../conversation/delegation/receipts.js';
import type { ReceivedArtifact, SendPlan } from '../conversation/delegation/message.js';
import { COORDINATION_TOOLS, prepareArguments } from '../conversation/delegation/specs.js';
import { terminalTurn, turnChange, type TurnOutcome, type TurnRecord } from '../conversation/turn.js';
import { ARGUMENTS_INLINE_BYTES, ArgumentError, originalPrepared, oversizedPrepared, oversizedRaw, ownedRefs, prepare, referenceArguments, referencePrepared } from './arguments.js';
import { BACKGROUND_STOP_CONFIRM_MS } from './background.js';
import type { BackgroundTasks } from './background.js';
import type { BackgroundControlOutcome } from './backgroundControl.js';
import { backgroundOriginPrepared, backgroundOriginSources, backgroundOrigins } from './backgroundMaterial.js';
import { authorizeBackgroundOperation, runBackgroundOperation, type BackgroundOperationScope } from './backgroundOperations.js';
import { parseBackgroundArguments } from './backgroundSpec.js';
import { CONTINUATION_REF, INLINE_EVIDENCE_BYTES, evidenceValue, jsonCopy, readArtifactPage, storeEvidence } from './evidence.js';
import type { EncodedArtifactPage } from './evidence.js';
import { MODEL_OUTPUT_BYTES, boundedText, errorContent, projectedContent } from './projection.js';
import { assistantToolCallsMessage, callChange, callsAlreadyClosed, isCallResultProducer, newCallRef, parseCall, parseContinuation, toolReceiptMessage } from './records.js';
import type { CallContinuation, CallEvidence, CallRecord, ToolBatchResponse } from './records.js';
import { BRANCH_PREFIX, CURRENT_KEY, NODE_PREFIX, POINT_PREFIX, type PointKind } from '../../records/timeline.js';
import { callSources, toolSources } from '../../records/readSources.js';
import { MODEL_CODE, TOOL_CODE } from '../execution/treeQuota.js';
import { declaresSystemRecall, recallSchema } from '../recall/recall.js';
import { declaresSystemSearch, definitionFingerprint, directoryReceipt, directorySources, pinnedTool, rankDirectory, SEARCH_RECEIPT_BYTES, SEARCH_TOOL, searchDiscovery } from './discovery.js';
import { LOAD_SKILL_TOOL, SEARCH_SKILLS_TOOL, declaresSkillLoad, declaresSkillSearch, skillLoad, skillSearch } from './skillTools.js';
import { loadSnapshot } from '../../session/skills.js';
import { dirname } from 'node:path';
import type { DirectoryEntry } from './discovery.js';
import { READ_ARTIFACT_TOOL, RECALL_TOOL } from './registry.js';
import { recheckMcpDispatch } from './mcp.js';
import type { TreeAdmission } from '../execution/treeQuota.js';
import { commitScheduledTerminal, markScheduledDispatch, markScheduledDispatchBatch, onceScheduledBatch, pairScheduledBatch, scheduledPlaceholder, scheduledRecord } from './scheduledBatch.js';
import type { CallSchedule, ScheduledMark, StagedScheduledDispatch } from './scheduledBatch.js';
import { parseScheduleControlArguments, runScheduledBackgroundOperation, schedulingControlScope } from './schedulingControl.js';
import type { SchedulingControlOutcome } from './schedulingControl.js';
import { splitSchedulingArguments } from './schedulingSchema.js';
import { nextScheduleTerminalOrder, scheduleDeliveredAt } from './schedulingTurn.js';
import type { SchedulingTurn } from './schedulingTurn.js';
import type { ScheduledCall } from './turnScheduler.js';

/** Context passed to the session's system recall executor. */
export type RecallExecution = {
  readonly callRef: string;
  readonly prepared: unknown;
  readonly answerRef: string;
  readonly answer: FrozenRequest;
  readonly signal: AbortSignal;
  readonly deadlineAt?: string;
  readonly turnId: string;
  readonly requestId: string;
  readonly conversationId?: string;
  readonly qualify?: () => void;
  readonly dispatchOpen?: () => boolean;
};

/** One successful system recall result: the complete receipt JSON and optional synthesis request link. */
export type RecallOutcome = string | { readonly content: string; readonly recallRequestRef?: string };

/** Everything the batch runner needs from the owning turn and its session. */
export type ToolChain = {
  /** Actual work lifetime, independent of the driver's bounded wait. */
  trackTool(callRef: string): () => void;
  readonly definitions: ReadonlyMap<string, ToolDefinition>;
  readonly registry: ReadonlyMap<string, ToolDefinition>;
  readonly maxToolCalls?: number;
  /** One frozen channel limit; omission keeps the original serial path. */
  readonly maxConcurrentTools?: number;
  /** Opt-in scheduler owned by this conversation's current Turn. */
  readonly scheduling?: SchedulingTurn;
  /** Original input deadline and live dispatch gate. */
  readonly deadlineAt?: string;
  dispatchOpen?(): boolean;
  /** Workflow invocation checks; other consumers keep their original lifecycle. */
  qualify?(): void;
  cleanup?(batch: ToolCleanup): void;
  readonly artifactsDir: string;
  readonly records: ReadonlyMap<string, unknown>;
  readonly turnId: string;
  readonly requestId: string;
  /** The owning conversation id; absent means the main conversation. */
  readonly conversationId?: string;
  /** The supervised-conversation port of a delegation-enabled channel. */
  coordination?: CoordinationChain;
  /** The Session task owner for a conversation that enables background execution. */
  background?: {
    readonly tasks: BackgroundTasks;
    readonly branchId: string;
    readonly conversationKey: string;
    readonly allowDetach: boolean;
    onBoundary?(wake: () => void): () => void;
    hasBoundary?(): boolean;
  };
  /** Gate one completion candidate; false keeps the loop running. */
  readyToFinish?: () => Promise<boolean>;
  /** This conversation's physical committed history for append allocation. */
  messages(): readonly ConversationMessage[];
  /** This conversation's full committed history on the current path, for material ownership and lineage. */
  artifactMessages(): readonly ConversationMessage[];
  /** System recall of one frozen answer. Absent means this chain has no adopted range. */
  recall?(execution: RecallExecution): Promise<RecallOutcome> | RecallOutcome;
  /** The answer this batch continues. Recall binds its range here, not to a later head. */
  answer?: { readonly requestRef: string; readonly record: FrozenRequest };
  /** Decide one dispatch or evidence read on the facts it actually carries. */
  authorize(action: ToolAction): boolean | null;
  /** Current read of one bare source set. Skill disclosure uses this, not a tool name. */
  readSources?(sources: readonly string[]): boolean | null;
  commit(changes: readonly Change[]): void;
  /** Shared input-tree tool quota. Absent keeps the per-conversation ceiling only. */
  tree?: {
    admit(calls: readonly { readonly callRef: string }[]): TreeAdmission;
    ceiling(): number | undefined;
    fail(code: string): void;
  };
  /** An investigation owns successful end facts and its candidate in one commit.
      When supplied, this owner also handles readiness and material deferral. */
  completeEnd?(candidate: unknown, extra: readonly Change[]): Promise<boolean | void>;
  /** False defers a successful end at its owner's final synchronous boundary. */
  settle(outcome: TurnOutcome): boolean | void;
  /** Set for one ordinary batch pinned from the frozen answer. Absent means no submitter. */
  attribution?: ToolAttribution;
  /** Bytes of the journal line `recover()` would append after `pending` commits.

      The owner stages that line with the same closure constructors the
      recovery close uses, and does not write, advance a revision, or mutate
      session state. A chain with no session keeps the call-only estimate. */
  recoveryBytes?(pending: readonly Change[]): number;
};

/** The authorization fact of one tool action: what is used, and its material scope.

    Execute actions carry the prepared value they will run. For an artifact
    read, the read_artifact operation keeps the page arguments. Each resource
    scope carries the producing call's own frozen prepared value and sources. */
export type ToolAction = {
  action: 'execute' | 'read';
  tool: { name: string; arguments: unknown };
  sources: readonly string[];
  /** Independent snapshot. Present only on an ordinary execute that has one trusted submitter. */
  submitter?: Submitter;
  /** Interactive session of that same execute. Omitted with `submitter`. */
  sessionId?: string;
};

/** The submitter and session one frozen main answer may pass to ordinary tools. */
export type ToolAttribution = {
  readonly submitter: Submitter;
  readonly sessionId: string;
};

/** One coordination system call, run inside its owning conversation. */
export type CoordinationChain = {
  run(entry: ToolCallEntry, plan?: SendPlan, signal?: AbortSignal): Promise<CoordinationOutcome>;
  prepareSend(target: string, reference: string | undefined, preceding: readonly Change[]): SendPlan;
  qualifySend(target: string, turn: string): void;
  handoffOwner(reference: string): ReceivedArtifact | undefined;
};

/** What one coordination handler hands back to the tool batch.

    `staged` entries — a created child, an accepted inbox message — commit
    atomically with the call record and its receipt; `start` runs once that
    batch is durable (the child drive). */
export type CoordinationOutcome = {
  value: unknown;
  prepared: unknown;
  staged: readonly Change[];
  /** The material a successful result actually read, when the handler resolved it. */
  sources?: readonly string[];
  askRequestRef?: string;
  start?: () => void;
};

/** The driving decision after one batch: end the turn, or request the model again. */
export type BatchOutcome = { done: boolean; used: number };

/** What one call of the batch decided for the rest of it. */
type CallFlow = 'next' | 'blocked' | 'stopped' | 'deadline';

export type ToolCleanupOwner = {
  readonly conversationId: string;
  readonly turnId: string;
  readonly messages: readonly ConversationMessage[];
  adopt(id: string, value: unknown): void;
};
export type ToolCleanup = {
  readonly declaration: Change;
  /** Original declaration metadata already uses argumentsRef where required. */
  readonly entries: readonly ToolCallEntry[];
  /** Actually entered calls only; snapshots are pure inline JSON or preparedRef. */
  readonly entered: Map<string, unknown>;
};
type BackgroundTask = NonNullable<ReturnType<BackgroundTasks['start']>>;
type BackgroundBatch = { port: NonNullable<ToolChain['background']>; ownerSignal: AbortSignal; unpublished: Set<BackgroundTask> };
type Batch = { draft: Draft; entries: ToolCallEntry[]; cleanup: ToolCleanup; background?: BackgroundBatch };
type Draft = {
  changes: Change[];
  index: number;
  cleanup?: ToolCleanup;
  /** Inline terminals for a refused declaration or the standalone end tool. */
  schedules?: ReadonlyMap<string, CallSchedule>;
  terminalOrder?: number;
  /** Out-of-order execution stages never allocate physical message positions. */
  commitScheduled?: (changes: readonly Change[], verify?: () => void) => boolean;
};
type ScheduledDispatch = {
  readonly raw: string;
  mark(prepared: unknown, sources: readonly string[]): ScheduledMark;
  markWave?(prepared: unknown, sources: readonly string[]): ScheduledMark | Promise<ScheduledMark>;
  stop(): 'cancelled' | 'deadline' | null;
  block(): void;
  expire(): void;
  fail(error: unknown): void;
};
type BackgroundResult =
  | { background: 'handoff'; running: Record<string, unknown>; task: BackgroundTask }
  | { background: 'capacity'; running: Record<string, unknown> };
type StagedHandoff = { callRef: string; receiptId: string; task: BackgroundTask };
type ExecutionResult = { value: unknown } | { failure: unknown };
type ExecutionOutcome = { stopped: true } | { deadline: true } | ExecutionResult | BackgroundResult;

/** The complete authorization action one dispatch presents to its owner. */
type Scope = ToolAction;

/** The receipt text of one refused oversized-argument call. */
const TOO_LARGE = 'arguments exceed the persisted bound';

/** Refusal text when the running mark could be stored but its recovery close could not. */
const UNPAIRABLE = 'the dispatch record cannot be paired';

/** Reserved ordinary-work backlog; a control can still run at capacity. */
const SCHEDULED_BACKLOG_LIMIT = 256;

/** JSON can expand each projection byte to six bytes. Set aside inline evidence and terminal metadata too. */
const SCHEDULED_TERMINAL_SLACK = 6 * MODEL_OUTPUT_BYTES + INLINE_EVIDENCE_BYTES + 1024;

/** Code and sentence `recover()` writes for an interrupted dispatched call. */
const RECOVERY_CODE = 'result-unknown';
const RECOVERY_REASON = 'the interrupted turn never confirmed this call';

const BOUND_NODE = 'ffffffff-ffff-ffff-ffff-ffffffffffff';
const BOUND_POINT = '00000000-0000-0000-0000-000000000000';

/** Headroom so a seq a few digits ahead of the node, or a small carried record, still refuses. */
const PAIRING_SLACK = 64;

/** The stop signal abandoned this call; its external outcome is unconfirmed. */
const ABANDONED = new Error('stopped before the outcome was confirmed');

/** Code stored when the caller's code cannot be persisted, or cannot fit in the closing batch. */
const SAFE_CODE = 'internal-error';

/** Sentence stored when the thrown value cannot be read as text. */
const UNREADABLE = 'unreadable error';

/** Failures that belong to the whole input or the storage itself; they
    propagate past the per-call receipt boundary instead of becoming one. */
const PASSTHROUGH: readonly string[] = [
  'deadline',
  'authorization-unavailable',
  'corrupt-session',
  'storage-failed',
  'session-closed',
  'invalid-change',
  'invalid-json',
  'record-too-large',
  'cancelled',
  MODEL_CODE,
  TOOL_CODE,
  // An ask spends the sender conversation's own channel ceiling; exhausting it
  // is that conversation's cause, not this one call's tool error, so it closes
  // the carrier that owns the round (the child, or the input behind an
  // investigation) instead of becoming a receipt it could work around.
  'model-limit',
];

/** Execute a model batch under its frozen channel limit and original owner.

    `face`, when passed, is the dispatch map captured for this batch. Otherwise
    the chain's own map is used. Getters on the chain (the live deadline) stay
    in place: only `definitions` is overlaid, so the batch does not observe a
    registration replaced after the capture. */
function chainWithFace(chain: ToolChain, face: ReadonlyMap<string, ToolDefinition> | undefined, attribution?: ToolAttribution, answer?: { requestRef: string; record: FrozenRequest }): ToolChain {
  if (face === undefined && attribution === undefined && answer === undefined) return chain;
  const pinned: ToolChain = { ...chain, ...(face === undefined ? {} : { definitions: face }), ...(answer === undefined ? {} : { answer }) };
  if (attribution === undefined) delete pinned.attribution;
  else pinned.attribution = attribution;
  const deadline = Object.getOwnPropertyDescriptor(chain, 'deadlineAt');
  if (deadline?.get !== undefined) Object.defineProperty(pinned, 'deadlineAt', deadline);
  return pinned;
}

/** Add system recall to a face only when this frozen answer declares it.

    A historical business tool of the same name keeps the captured definition. */
export function recallFace(face: ReadonlyMap<string, ToolDefinition>, answer: { record: FrozenRequest }): ReadonlyMap<string, ToolDefinition> {
  if (!declaresSystemRecall(answer.record.tools, recallSchema(RECALL_TOOL))) return face;
  const next = new Map(face);
  if (!next.has(RECALL_TOOL.name)) next.set(RECALL_TOOL.name, RECALL_TOOL);
  if (answer.record.tools?.some(tool => tool.name === READ_ARTIFACT_TOOL.name) && !next.has(READ_ARTIFACT_TOOL.name)) next.set(READ_ARTIFACT_TOOL.name, READ_ARTIFACT_TOOL);
  return next;
}

/** Add system search only when this frozen answer declares that schema.

    A historical business tool of the same name keeps the captured definition.
    The directory ceiling stays on the frozen answer, not on this face. */
export function searchFace(face: ReadonlyMap<string, ToolDefinition>, answer: { record: FrozenRequest }): ReadonlyMap<string, ToolDefinition> {
  if (!declaresSystemSearch(answer.record.tools)) return face;
  if (face.get(SEARCH_TOOL.name)?.system === 'search') return face;
  const next = new Map(face);
  if (!next.has(SEARCH_TOOL.name)) next.set(SEARCH_TOOL.name, SEARCH_TOOL);
  return next;
}

/** The tools one frozen answer may dispatch.

    Direct and system tools stay on the face captured for the turn. A deferred
    name is added only when this answer admitted it and the current registry
    entry still has that fingerprint. A guessed name, a drifted definition, or
    a historical business tool is not given the system directory identity. */
export function deferredDispatchFace(
  captured: ReadonlyMap<string, ToolDefinition> | undefined,
  registry: ReadonlyMap<string, ToolDefinition> | undefined,
  answer: { requestRef?: string; record: FrozenRequest },
): ReadonlyMap<string, ToolDefinition> {
  const hidden = new Set(answer.record.discoverableTools ?? []);
  const admitted = new Map((answer.record.admittedTools ?? []).map(item => [item.name, item.fingerprint]));
  const face = new Map<string, ToolDefinition>();
  for (const spec of answer.record.tools ?? []) {
    const fingerprint = admitted.get(spec.name);
    if (fingerprint !== undefined) {
      const current = pinnedTool(answer.requestRef, answer.record.replaces, spec.name, fingerprint) ?? registry?.get(spec.name);
      if (current === undefined || current.system !== undefined || definitionFingerprint(current) !== fingerprint) continue;
      face.set(spec.name, current);
      continue;
    }
    if (hidden.has(spec.name)) continue;
    const defined = captured?.get(spec.name);
    if (defined !== undefined) face.set(spec.name, defined);
  }
  return skillFace(searchFace(recallFace(face, answer), answer), answer);
}

/** Add system skill tools only when this frozen answer declared them.

    A historical business tool of the same name keeps the captured definition.
    The loadable ids stay on the frozen answer. */
function skillFace(face: ReadonlyMap<string, ToolDefinition>, answer: { record: FrozenRequest }): ReadonlyMap<string, ToolDefinition> {
  const disclosure = answer.record.skillDisclosure;
  if (disclosure === undefined) return face;
  const next = new Map(face);
  if (disclosure.mode === 'search' && declaresSkillSearch(answer.record.tools) && !next.has(SEARCH_SKILLS_TOOL.name)) {
    next.set(SEARCH_SKILLS_TOOL.name, SEARCH_SKILLS_TOOL);
  }
  const wantsLoad = (disclosure.mode === 'list' || disclosure.loadable.length > 0) && declaresSkillLoad(answer.record.tools);
  if (wantsLoad && !next.has(LOAD_SKILL_TOOL.name)) next.set(LOAD_SKILL_TOOL.name, LOAD_SKILL_TOOL);
  return next;
}

export async function runToolBatch(chain: ToolChain, signal: AbortSignal, calls: readonly ModelToolCall[], used: number, response?: ToolBatchResponse, face?: ReadonlyMap<string, ToolDefinition>, attribution?: ToolAttribution, answer?: { requestRef: string; record: FrozenRequest }): Promise<BatchOutcome> {
  const pinned = chainWithFace(chain, face, attribution, answer);
  if (pinned.scheduling === undefined) return await runBatch(pinned, signal, calls, used, response);
  if (calls.length === 0) return { done: false, used };
  const batchRef = pinned.answer?.requestRef;
  if (batchRef === undefined) throw new ServiceError('internal-error', 500);
  return await onceScheduledBatch(pinned, pinned.scheduling, batchRef, calls, used, () => runBatch(pinned, signal, calls, used, response, batchRef));
}

async function runBatch(pinned: ToolChain, signal: AbortSignal, calls: readonly ModelToolCall[], used: number, response?: ToolBatchResponse, batchRef?: string): Promise<BatchOutcome> {
  const total = used + calls.length;
  pinned.qualify?.();
  const batch = begin(pinned, calls, response);
  if (batchRef !== undefined) batch.draft.schedules = new Map(batch.entries.map(entry => [entry.callRef, { batchRef, callId: entry.id }]));
  if (pinned.background !== undefined && batchRef === undefined) batch.background = { port: pinned.background, ownerSignal: signal, unpublished: new Set() };
  const decision = pinned.tree?.admit(batch.entries) ?? 'execute';
  if (decision === 'settled') return { done: true, used };
  if (decision === 'over') {
    // The original calls and their unexecuted receipts are the quota facts.
    // Nothing in the batch is prepared or dispatched.
    for (const entry of batch.entries) refuse(pinned, batch.draft, entry, TOOL_CODE, 'shared tool quota exhausted');
    flush(pinned, batch.draft);
    pinned.tree?.fail(TOOL_CODE);
    return { done: true, used };
  }
  // The channel ceiling stays beside a shared quota. It refuses without
  // writing: the shared over path above is the one that keeps the calls.
  if (pinned.maxToolCalls !== undefined && total > pinned.maxToolCalls) {
    pinned.settle({ status: 'failed', code: 'tool-limit' });
    return { done: true, used };
  }
  // A shared quota reserves every new call ref before the first wait, or a
  // sibling batch can pass the same remainder. Parallel batches already
  // reserve inside their own declaration; a mixed end batch is refused
  // synchronously and does not need a placeholder.
  if (batchRef === undefined && reservesSharedQuota(pinned, calls)) {
    declareRunning(pinned, batch);
    flush(pinned, batch.draft);
  }
  pinned.qualify?.();
  try {
    return await driveBatch(pinned, signal, calls, batch, total);
  } finally {
    if (batch.background !== undefined) {
      for (const task of batch.background.unpublished) task.abandon();
    }
    if (pinned.dispatchOpen?.() === false) pinned.cleanup?.(batch.cleanup);
  }
}

async function driveBatch(chain: ToolChain, signal: AbortSignal, calls: readonly ModelToolCall[], batch: Batch, total: number): Promise<BatchOutcome> {
  if (systemEnd(chain) && calls.length > 1 && calls.some(call => call.name === 'end')) {
    for (const entry of batch.entries) refuse(chain, batch.draft, entry, 'invalid-batch', 'end must be called alone');
    flush(chain, batch.draft);
    return { done: false, used: total };
  }
  if (systemEnd(chain) && batch.entries.length === 1 && batch.entries[0].name === 'end') {
    if (chain.scheduling === undefined) return await endBatch(chain, signal, batch, total);
    const item = splitScheduledEntry(chain, batch.entries[0], chain.scheduling.limit, chain.scheduling.mode);
    batch.draft.schedules = new Map([[item.entry.callRef, item.schedule]]);
    if ('raw' in item) return await endBatch(chain, signal, batch, total, item.raw);
    rejectScheduledArguments(chain, batch.draft, item);
    return closedEnd(chain, batch.draft, total);
  }
  if (chain.scheduling !== undefined) return await driveScheduledBatch(chain, chain.scheduling, signal, batch, total);
  if ((chain.maxConcurrentTools ?? 1) > 1) {
    try {
      return await runParallelBatch(chain, signal, batch, total);
    } catch (error) {
      // A rejected group append can leave a durable declaration behind. Pair
      // those open positions before the original owner settles the failure;
      // a faulted journal still leaves its original recovery checkpoint.
      try {
        closeFailedBatch(chain, batch.entries, error);
      } catch {
        // Preserve the original failure when the journal cannot close calls.
      }
      throw error;
    }
  }
  // A coordination call may suspend the batch, so its model declaration
  // persists before the first call runs: an interrupted wait stays paired.
  if (chain.coordination !== undefined && calls.some(call => COORDINATION_TOOL_NAMES.includes(call.name))) {
    // A shared-quota reservation already wrote the undispatched markers.
    if (!batch.entries.every(entry => isJsonObject(chain.records.get(`call:${entry.callRef}`)))) declareRunning(chain, batch);
    flush(chain, batch.draft);
  }
  for (const [at, entry] of batch.entries.entries()) {
    const flow = await runOne(chain, signal, batch, entry);
    if (flow === 'deadline') return closeParallel(chain, batch, at, 'deadline', total);
    if (flow !== 'next') return exitEarly(chain, batch, at, flow, total, true);
  }
  commitDraft(chain, batch.draft);
  return { done: false, used: total };
}

type ScheduledEntry = { entry: ToolCallEntry; schedule: CallSchedule } &
  ({ raw: string } | { tooLarge: true } | { invalid: unknown });
type ScheduledStop = 'cancelled' | 'deadline' | 'authorization-unavailable';

function splitScheduledEntry(chain: ToolChain, entry: ToolCallEntry, limit: number, mode: ToolSchedulingMode): ScheduledEntry {
  const batchRef = chain.answer?.requestRef;
  if (batchRef === undefined) throw new ServiceError('internal-error', 500);
  const schedule: CallSchedule = { batchRef, callId: entry.id };
  if (oversizedRaw(entry.arguments)) return { entry, schedule, tooLarge: true };
  try {
    const { raw, queueId, forceSerial } = splitSchedulingArguments(entry.arguments, limit, mode);
    return { entry, raw, schedule: { ...schedule, ...(queueId === undefined ? {} : { queueId }), ...(forceSerial ? { forceSerial } : {}) } };
  } catch (invalid) {
    return { entry, schedule, invalid };
  }
}

function rejectScheduledArguments(chain: ToolChain, draft: Draft, item: Exclude<ScheduledEntry, { raw: string }>): void {
  if ('tooLarge' in item) refuse(chain, draft, item.entry, 'tool-arguments-too-large', TOO_LARGE);
  else failArguments(chain, draft, item.entry, item.invalid);
}

function schedulingMode(chain: ToolChain, scheduling: SchedulingTurn, item: ScheduledEntry): ScheduledCall['mode'] {
  if (item.schedule.forceSerial === true) return 'force';
  const name = item.entry.name;
  const system = chain.definitions.get(name)?.system;
  if (system === 'background-task') return 'control';
  if (scheduling.serialTools.has(name) || (chain.coordination !== undefined && COORDINATION_TOOL_NAMES.includes(name))
    || system === 'read-artifact' || system === 'recall' || system === 'search' || system === 'skill-search') return 'serial';
  return 'parallel';
}

/** Reserve all positions before the scheduler may enter the first dispatch. */
async function driveScheduledBatch(chain: ToolChain, scheduling: SchedulingTurn, signal: AbortSignal, batch: Batch, used: number): Promise<BatchOutcome> {
  const items = batch.entries.map(entry => splitScheduledEntry(chain, entry, scheduling.limit, scheduling.mode));
  const pending = [batch.cleanup.declaration, ...items.map((item, at) => {
    const definition = chain.definitions.get(item.entry.name);
    const sources = definition === undefined ? [] : frozenCallMaterial(chain, definition);
    return scheduledPlaceholder(chain, batch.cleanup.entries[at], item.schedule, sources);
  })];
  const fits = (changes: readonly Change[]): boolean => scheduledRecoveryFits(chain, changes);
  const exceedsCapacity = scheduledOverCapacity(chain, scheduling, items);
  if (exceedsCapacity || !fits(pending)) {
    const code = exceedsCapacity ? 'tool-scheduling-capacity' : 'record-too-large';
    const reason = exceedsCapacity ? 'the scheduled tool backlog is full' : UNPAIRABLE;
    batch.draft.schedules = new Map(items.map(item => [item.entry.callRef, item.schedule]));
    for (const { entry } of items) refuse(chain, batch.draft, entry, code, reason);
    commitDraft(chain, batch.draft);
    return { done: false, used };
  }
  chain.commit(pending);
  if (!chain.records.has(pending[0].id)) return { done: true, used };

  const { scheduler } = scheduling;
  const round = new AbortController();
  const waitSignal = AbortSignal.any([signal, round.signal]);
  let stopping: ScheduledStop | undefined;
  let fatal: { error: unknown } | undefined;
  let returned = false;
  const ownerStop = (): 'cancelled' | 'deadline' | null => backgroundStop(chain, signal);
  const settle = (code: ScheduledStop): void => {
    if (code === 'authorization-unavailable') chain.settle({ status: 'blocked', code });
    else if (code === 'deadline') chain.settle({ status: 'failed', code });
  };
  const stop = (code: ScheduledStop): void => {
    if (stopping !== undefined || fatal !== undefined) return;
    stopping = code;
    scheduler.stop();
    round.abort();
    if (returned && code !== 'cancelled') scheduling.fail(new ServiceError(ownerStop() ?? code));
  };
  const pair = (): boolean => pairScheduledBatch(chain, batch.entries, receiptStamp(), scheduling.mode);
  const fitsLine = (changes: readonly Change[]): boolean => lineBytes(chain.records, changes, false) <= MAX_RECORD_BYTES;
  const dispatchFits = (changes: readonly Change[]): boolean =>
    lineBytes(chain.records, changes, false) + SCHEDULED_TERMINAL_SLACK <= MAX_RECORD_BYTES && fits(changes);
  const commit = (entry: ToolCallEntry, changes: readonly Change[], entered: boolean, verify?: () => void): boolean => {
    const openBatch = entered && stopping === undefined && fatal === undefined;
    return commitScheduledTerminal(
      chain, scheduling, entry, changes, openBatch, { fits, fitsLine, pair }, verify,
      openBatch && !returned ? batch.entries : undefined, scheduling.mode,
    );
  };
  const close = (entry: ToolCallEntry, code: string, error: unknown, entered = false): void => {
    const record = scheduledRecord(chain, entry.callRef);
    if (record?.status !== 'running') return;
    const draft: Draft = { changes: [], index: 0 };
    if (record.dispatchStarted === true) failCall(chain, draft, entry, record, code, error);
    else refuse(chain, draft, entry, code, messageOf(error));
    commit(entry, draft.changes, entered);
  };
  let wave: StagedScheduledDispatch[] | null = null;
  const jobs: ScheduledCall[] = [];
  try {
    for (const item of items) {
      const { entry, schedule } = item;
      if (!('raw' in item)) {
        const draft: Draft = { changes: [], index: 0 };
        rejectScheduledArguments(chain, draft, item);
        commit(entry, draft.changes, false);
        continue;
      }
      jobs.push({
        callRef: entry.callRef, queueId: schedule.queueId, mode: schedulingMode(chain, scheduling, item),
        cancelQueued: () => {
          const code = ownerStop() ?? stopping ?? (fatal !== undefined ? failureCode(fatal.error) : 'cancelled');
          close(entry, code, new ServiceError(code));
        },
        start: async (queueId, schedulerSignal) => {
          const dispatch: ScheduledDispatch = {
            raw: item.raw,
            mark: (prepared, sources) => {
              chain.qualify?.();
              return markScheduledDispatch(chain, entry, queueId, prepared, sources,
                () => dispatch.stop() === null, { fits: dispatchFits, pair });
            },
            markWave: (prepared, sources) => {
              if (wave === null) return dispatch.mark(prepared, sources);
              const { promise, resolve, reject } = Promise.withResolvers<ScheduledMark>();
              wave.push({ entry, queueId, prepared, sources, open: () => dispatch.stop() === null, resolve, reject });
              return promise;
            },
            stop: () => ownerStop() ?? (schedulerSignal.aborted || stopping !== undefined || fatal !== undefined ? 'cancelled' : null),
            block: () => stop('authorization-unavailable'),
            expire: () => {
              const owner = ownerStop();
              if (owner !== null) stop(owner);
              const code = owner ?? 'timed_out';
              close(entry, code, new ServiceError(code), owner === null);
            },
            fail: error => {
              const owner = ownerStop();
              if (owner !== null) {
                stop(owner);
                return;
              }
              fatal ??= { error };
              round.abort();
              scheduling.fail(error);
            },
          };
          const draft: Draft = {
            changes: [], index: 0, cleanup: batch.cleanup,
            commitScheduled: (changes, verify) => commit(entry, changes, true, verify),
          };
          const local: Batch = { draft, entries: [entry], cleanup: batch.cleanup };
          try {
            const current = dispatch.stop();
            if (current !== null) {
              stop(current);
              close(entry, current, new ServiceError(current));
              return;
            }
            const workSignal = AbortSignal.any([signal, schedulerSignal]);
            const flow = await runScheduledOne(chain, scheduling, workSignal, local, entry, dispatch);
            const owner = ownerStop() ?? (flow === 'deadline' ? 'deadline' : null);
            if (owner !== null) stop(owner);
            if (owner !== null || (schedulerSignal.aborted && flow !== 'blocked') || flow === 'stopped') {
              const code = owner ?? stopping ?? (fatal === undefined ? 'cancelled' : failureCode(fatal.error));
              close(entry, code, new ServiceError(code), owner === null);
            } else {
              if (flow === 'blocked') stop('authorization-unavailable');
              commitDraft(chain, draft);
            }
            if (ownerStop() === null && scheduledRecord(chain, entry.callRef)?.status === 'running') {
              throw new ServiceError('storage-failed', 503);
            }
          } catch (error) {
            fatal ??= { error };
            round.abort();
            // The scheduler seals the turn and surfaces a late failure to its owner.
            try { close(entry, failureCode(error), error); } catch { /* Keep the original failure. */ }
            throw error;
          }
        },
      });
    }
    const before = ownerStop();
    if (before !== null) stop(before);
    else {
      const staged: StagedScheduledDispatch[] = [];
      wave = staged;
      let admitted = false;
      try {
        scheduler.admit(jobs);
        admitted = true;
      } finally {
        wave = null;
        if (admitted) {
          if (staged.length > 0) markScheduledDispatchBatch(chain, staged, { fits: dispatchFits, pair });
        } else {
          for (const item of staged) item.resolve('closed');
        }
      }
    }
    if (stopping === undefined && fatal === undefined) {
      await scheduling.waitForRound(batch.entries.map(entry => entry.callRef), waitSignal, chain.deadlineAt);
    }
  } catch (error) {
    if (stopping === undefined && ownerStop() === null && fatal === undefined) fatal = { error };
  }
  if (fatal !== undefined) {
    scheduler.stop();
    try {
      for (const { entry } of items) close(entry, failureCode(fatal.error), fatal.error);
      pair();
    } catch { /* A faulted journal keeps its recovery checkpoint. */ }
    throw fatal.error;
  }
  const stamp = receiptStamp();
  const stopped = ownerStop() ?? stopping;
  if (stopped !== undefined) {
    stop(stopped);
    for (const { entry } of items) close(entry, stopped, new ServiceError(stopped));
  }
  const paired = pairScheduledBatch(chain, batch.entries, stamp, scheduling.mode);
  if (stopped !== undefined) settle(stopped);
  returned = true;
  return { done: stopped !== undefined || !paired, used };
}

function scheduledOverCapacity(chain: ToolChain, scheduling: SchedulingTurn, entries: readonly ScheduledEntry[]): boolean {
  const ordinary = entries.filter(item => chain.definitions.get(item.entry.name)?.system !== 'background-task').length;
  if (ordinary === 0) return false;
  const delivered = scheduleDeliveredAt(chain.records, chain.turnId);
  const active = new Set(scheduling.scheduler.snapshot().map(item => item.callRef));
  let outstanding = 0;
  for (const [id, value] of chain.records) {
    if (!id.startsWith('call:') || !isJsonObject(value) || value.turnId !== chain.turnId
      || value.schedule === undefined || value.name === 'background_task') continue;
    const callRef = id.slice('call:'.length);
    if (value.status === 'running' || active.has(callRef) || !delivered.has(callRef)) outstanding += 1;
  }
  return outstanding + ordinary > SCHEDULED_BACKLOG_LIMIT;
}

function failureCode(error: unknown): string {
  return error instanceof ServiceError ? error.code : 'internal-error';
}

async function runScheduledOne(chain: ToolChain, scheduling: SchedulingTurn, signal: AbortSignal, batch: Batch, entry: ToolCallEntry, dispatching: ScheduledDispatch): Promise<CallFlow> {
  chain.qualify?.();
  const definition = chain.definitions.get(entry.name);
  if (chain.coordination !== undefined && (definition?.system === 'conversation'
    || (definition === undefined && COORDINATION_TOOL_NAMES.includes(entry.name)))) {
    return await coordination(chain, batch.draft, entry, signal, false, { dispatching, scheduling });
  }
  if (definition === undefined) {
    refuse(chain, batch.draft, entry, 'tool-not-allowed', 'not an enabled tool of this channel', null, conversationTools(chain, entry));
    return 'next';
  }
  if (definition.system === 'background-task') return await controlScheduled(chain, scheduling.limit, signal, batch.draft, entry, definition, dispatching);
  return await dispatch(chain, signal, batch, entry, definition, false, dispatching);
}

/** Use the owner's real recovery constructors; lightweight consumers measure their own closure. */
function scheduledRecoveryFits(chain: ToolChain, pending: readonly Change[]): boolean {
  try {
    if (chain.recoveryBytes !== undefined) return chain.recoveryBytes(pending) <= MAX_RECORD_BYTES;
    const after = new Map(chain.records);
    for (const change of pending) after.set(change.id, change.value);
    const closure: Change[] = [];
    const history = overlayMessages(chain.messages(), chain.conversationId, pending);
    let index = history.length;
    const paired = new Set(history.filter(message => message.role === 'tool').map(message => message.callRef));
    for (const [id, value] of after) {
      if (!id.startsWith('call:') || !isJsonObject(value) || !isJsonObject(value.schedule) || value.turnId !== chain.turnId) continue;
      const call = parseCall(id.slice('call:'.length), value);
      if (call.status === 'running') closure.push({ id, value: { ...recoveryFromStored(value), schedule: value.schedule } });
      if (paired.has(call.callRef)) continue;
      closure.push(call.schedule?.content === undefined ? recoveryReceipt(chain, index, call.callRef, call.name)
        : messageChange(toolReceiptMessage(index, call.callRef, call.name, call.schedule.content,
          call.status === 'failed' || call.status === 'not-executed', PREVIEW_STAMP, chain.requestId, chain.turnId), chain.conversationId));
      index += 1;
    }
    return lineBytes(after, closure, true) + PAIRING_SLACK <= MAX_RECORD_BYTES;
  } catch {
    return false;
  }
}

type PreparedCall = {
  entry: ToolCallEntry;
  definition?: ToolDefinition;
  prepared?: unknown;
  refusal?: { code: string; message: string; prepared?: unknown; details?: Record<string, unknown> };
  /** The call was accepted and argument interpretation failed. That is `failed`, not a refusal. */
  argumentFailure?: unknown;
};

/** System controls of the frozen face delimit ordinary execution groups. */
function serialBarrier(chain: ToolChain, name: string): boolean {
  if (name === 'read_artifact' || COORDINATION_TOOL_NAMES.includes(name)) return true;
  const system = chain.definitions.get(name)?.system;
  return system === 'recall' || system === 'search' || system === 'skill-search' || system === 'skill-load' || system === 'background-task';
}

/** Parallel batches own one physical receipt index; only external awaits overlap. */
async function runParallelBatch(chain: ToolChain, signal: AbortSignal, batch: Batch, used: number): Promise<BatchOutcome> {
  declareRunning(chain, batch);
  flush(chain, batch.draft);
  const entries = batch.entries;
  const limit = chain.maxConcurrentTools as number;
  for (let at = 0; at < entries.length;) {
    const blocked = parallelStop(chain, signal);
    if (blocked !== null) return closeParallel(chain, batch, at, blocked, used);
    const entry = entries[at];
    if (serialBarrier(chain, entry.name)) {
      const flow = await runOne(chain, signal, batch, entry, true);
      const stopped = parallelStop(chain, signal);
      if (stopped !== null) {
        batch.draft = { changes: [], index: chain.messages().length };
        return closeParallel(chain, batch, at, stopped, used);
      }
      if (flow === 'deadline') return closeParallel(chain, batch, at, 'deadline', used);
      if (flow !== 'next') return exitEarly(chain, batch, at, flow, used);
      flush(chain, batch.draft);
      at += 1;
      continue;
    }
    let end = at;
    while (end < entries.length && end - at < limit && !serialBarrier(chain, entries[end].name)) end += 1;
    const group = entries.slice(at, end);
    const prepared: PreparedCall[] = [];
    let undecided = false;
    for (const call of group) {
      if (parallelStop(chain, signal) !== null) break;
      const item = prepareParallel(chain, call);
      prepared.push(item);
      if (item.refusal?.code === 'authorization-unavailable') {
        undecided = true;
        break;
      }
    }
    const stopped = parallelStop(chain, signal);
    if (stopped !== null) return closeParallel(chain, batch, at, stopped, used);
    if (undecided) {
      for (const call of group) {
        const item = prepared.find(candidate => candidate.entry === call);
        if (item?.argumentFailure !== undefined) {
          failArguments(chain, batch.draft, call, item.argumentFailure);
          continue;
        }
        const refusal = item?.refusal;
        refuse(chain, batch.draft, call, refusal?.code ?? 'authorization-unavailable', refusal?.message ?? 'execution undecided', item?.prepared);
      }
      return exitEarly(chain, batch, end - 1, 'blocked', used);
    }
    // Persist the entire group's dispatch facts before invoking any handler.
    // A rejected append leaves all of its false declaration placeholders intact.
    // The mark is skipped when the minimum recovery close would not fit: a
    // durable `running` record promises a later pairing batch.
    const dispatch = prepared.filter(item => item.refusal === undefined && item.argumentFailure === undefined);
    let runnable = dispatch;
    if (dispatch.length > 0) {
      const budget = runningBudget(chain, batch.draft, dispatch.map(item => ({
        entry: item.entry, prepared: item.prepared, sources: item.definition === undefined ? undefined : frozenCallMaterial(chain, item.definition), parallel: true,
      })));
      if (budget === 'refuse') {
        for (const item of dispatch) item.refusal = { code: 'record-too-large', message: UNPAIRABLE, prepared: item.prepared };
        runnable = [];
      } else {
        chain.commit(dispatch.map(item => {
          const snapshot = backgroundPolicy(chain, item.definition) === undefined ? item.prepared : clone(item.prepared);
          const sources = item.definition === undefined ? undefined : frozenCallMaterial(chain, item.definition);
          return callChange({ ...callBase(chain, item.entry, snapshot, sources), status: 'running', dispatchStarted: true } as CallRecord);
        }));
      }
    }
    const results = new Map<string, Promise<ExecutionOutcome>>();
    const deadline = chain.deadlineAt;
    const controller = new AbortController();
    const timer = deadline === undefined ? undefined : callLater(Math.max(0, millisecondsUntil(deadline)), () => controller.abort());
    const runningSignal = deadline === undefined ? signal : AbortSignal.any([signal, controller.signal]);
    try {
      for (const item of runnable) {
        if (parallelStop(chain, signal, controller.signal) !== null) break;
        // An owning port may decline a commit after a synchronous close. No
        // handler may run without its actual durable dispatch marker.
        const record = chain.records.get(`call:${item.entry.callRef}`);
        if (!isJsonObject(record) || record.status !== 'running' || record.dispatchStarted !== true) break;
        results.set(item.entry.callRef, executeCall(chain, runningSignal, item.definition as ToolDefinition, item.entry, item.prepared, batch));
      }
      const finished = await Promise.all([...results].map(async ([ref, result]) => [ref, await result] as const));
      const outcomeByRef = new Map(finished);
      const stoppedAfter = parallelStop(chain, signal, controller.signal);
      const gateDeadline = [...outcomeByRef.values()].some(value => 'deadline' in value);
      // Saved stop or the parallel deadline timer wins over a gate mark.
      // A short group is not-executed, not a cancelled turn that never settles.
      if (stoppedAfter !== null) return closeParallel(chain, batch, at, stoppedAfter, used);
      if (gateDeadline) return closeParallel(chain, batch, at, 'deadline', used);
      if (results.size !== runnable.length || [...outcomeByRef.values()].some(value => 'stopped' in value)) {
        return closeParallel(chain, batch, at, 'cancelled', used);
      }
      const handoffs: StagedHandoff[] = [];
      for (const item of prepared) {
        if (item.argumentFailure !== undefined) failArguments(chain, batch.draft, item.entry, item.argumentFailure);
        else if (item.refusal !== undefined) refuse(chain, batch.draft, item.entry, item.refusal.code, item.refusal.message, item.refusal.prepared, item.refusal.details);
        else {
          const outcome = outcomeByRef.get(item.entry.callRef) as ExecutionResult | BackgroundResult;
          if ('background' in outcome) {
            const handoff = stageBackground(chain, batch.draft, item.entry, outcome);
            if (handoff !== undefined) handoffs.push(handoff);
          } else {
            complete(chain, batch.draft, item.entry, item.definition as ToolDefinition, item.prepared, outcome, item.definition === undefined ? undefined : frozenCallMaterial(chain, item.definition));
          }
        }
        const stoppedBeforePairing = handoffs.length === 0
          ? parallelStop(chain, signal, controller.signal)
          : backgroundStop(chain, signal, controller.signal);
        if (stoppedBeforePairing !== null) {
          batch.draft = { changes: [], index: chain.messages().length };
          return closeParallel(chain, batch, at, stoppedBeforePairing, used);
        }
      }
      flush(chain, batch.draft);
      for (const handoff of handoffs) publishBackground(chain, batch, handoff);
    } finally {
      timer?.cancel();
    }
    at = end;
  }
  return { done: false, used };
}

/** Pair a declared batch's still-open positions after a rejected append. */
function closeFailedBatch(chain: ToolChain, entries: readonly ToolCallEntry[], error: unknown): void {
  const draft: Draft = { changes: [], index: chain.messages().length };
  const code = error instanceof ServiceError ? error.code : 'internal-error';
  for (const entry of entries) {
    const record = chain.records.get(`call:${entry.callRef}`);
    if (!isJsonObject(record) || record.status !== 'running') continue;
    if (record.dispatchStarted === false) refuse(chain, draft, entry, code, messageOf(error));
    else failCall(chain, draft, entry, record, code, error);
  }
  commitDraft(chain, draft);
}

/** A preparation decision is held in memory until every earlier position can pair. */
function prepareParallel(chain: ToolChain, entry: ToolCallEntry): PreparedCall {
  const item: PreparedCall = { entry };
  if (oversizedRaw(entry.arguments)) return { ...item, refusal: { code: 'tool-arguments-too-large', message: TOO_LARGE } };
  const definition = chain.definitions.get(entry.name);
  if (definition === undefined) {
    return { ...item, refusal: { code: 'tool-not-allowed', message: 'not an enabled tool of this channel', details: conversationTools(chain, entry) } };
  }
  item.definition = definition;
  try {
    item.prepared = prepare(definition, entry.arguments);
  } catch (error) {
    item.argumentFailure = error;
    return item;
  }
  if (oversizedPrepared(item.prepared)) {
    item.refusal = { code: 'tool-arguments-too-large', message: TOO_LARGE };
    return item;
  }
  const decision = chain.authorize(executeAuthorization(chain, entry.name, item.prepared, frozenCallMaterial(chain, definition), definition.system === undefined));
  if (decision !== true) item.refusal = {
    code: decision === false ? 'forbidden' : 'authorization-unavailable',
    message: decision === false ? 'execution denied' : 'execution undecided',
    prepared: item.prepared,
  };
  return item;
}

/** Saved stop and close win over an expired deadline or a late handler result. */
function parallelStop(chain: ToolChain, signal: AbortSignal, deadlineSignal?: AbortSignal): 'cancelled' | 'deadline' | null {
  if (signal.aborted || chain.dispatchOpen?.() === false) return 'cancelled';
  if (deadlineSignal?.aborted || expired(chain.deadlineAt)) return 'deadline';
  return null;
}

/** The deadline's clock can re-enter the owner and save a stop. */
function backgroundStop(chain: ToolChain, signal: AbortSignal, deadlineSignal?: AbortSignal): 'cancelled' | 'deadline' | null {
  const stop = parallelStop(chain, signal, deadlineSignal);
  return signal.aborted || chain.dispatchOpen?.() === false ? 'cancelled' : stop;
}

/** Pair all remaining declared positions from their durable dispatch facts. */
function closeParallel(chain: ToolChain, batch: Batch, at: number, code: 'cancelled' | 'deadline', used: number): BatchOutcome {
  for (const entry of batch.entries.slice(at)) {
    const record = chain.records.get(`call:${entry.callRef}`);
    if (isJsonObject(record) && record.status !== 'running') continue;
    if (isJsonObject(record) && record.dispatchStarted !== false) {
      // A dispatched position keeps the material set its own dispatch froze.
      failCall(chain, batch.draft, entry, { ...callBase(chain, entry, null), prepared: record.prepared, ...(Array.isArray(record.sources) ? { sources: record.sources } : {}), dispatchStarted: true }, code, new ServiceError(code));
    } else {
      refuse(chain, batch.draft, entry, code, 'the batch was stopped before this call ran');
    }
  }
  flush(chain, batch.draft);
  if (code === 'deadline') chain.settle({ status: 'failed', code });
  return { done: true, used };
}

/** Whether this face locked the system completion tool. A name that is absent is an ordinary unknown tool. */
function systemEnd(chain: ToolChain): boolean {
  return chain.definitions.get('end')?.system === 'end';
}

/** Whether this batch must reserve its call refs before the first wait.

    Parallel batches write the same undispatched marker themselves. A mixed
    `end` batch is rejected synchronously, so it never needs a placeholder. */
function reservesSharedQuota(chain: ToolChain, calls: readonly { readonly name: string }[]): boolean {
  if (chain.tree?.ceiling() === undefined) return false;
  const mixedEnd = systemEnd(chain) && calls.some(call => call.name === 'end');
  if (mixedEnd && calls.length > 1) return false;
  if ((chain.maxConcurrentTools ?? 1) > 1 && !mixedEnd) return false;
  return true;
}

/** Commit one batch's produced facts, unless another batch already closed them.

    A stop or cancel batch may close this batch's calls while it is in flight;
    such a call keeps the state that batch gave it, so a late commit skips
    instead of rewriting or duplicating its record and receipt. Under the
    single-batch-atomic declaration this is the only race window, and skipping
    it keeps the history pairable instead of corrupting the message indices. */
function flush(chain: ToolChain, draft: Draft): void {
  if (draft.changes.length === 0) return;
  if (!callsAlreadyClosed(chain.records, draft.changes)) chain.commit(draft.changes);
  draft.changes = [];
}

/** Commit one serial draft, and do not leave an already-running call without a terminal.

    Parallel batches keep {@link flush}. A dispatch batch that has not yet
    marked any call running still fails atomically: there is no orphan to
    pair. Once a call is running, a journal rejection of `invalid-json` or
    `record-too-large` is a property of this closing payload. The calls are
    written again one at a time, still with the original diagnostic. Only a
    call whose own line is still rejected loses its message and details, and
    only a call that still does not fit is rewritten to `internal-error`.
    A rejection that survives that stays the journal's own `invalid-json` or
    `record-too-large`; it is not rewritten into
    `storage-failed`. The running mark itself is withheld when that minimum
    close would not fit. */
function commitDraft(chain: ToolChain, draft: Draft): void {
  if (draft.changes.length === 0) return;
  if (draft.commitScheduled !== undefined) {
    draft.commitScheduled(draft.changes);
    draft.changes = [];
    return;
  }
  if (callsAlreadyClosed(chain.records, draft.changes)) {
    draft.changes = [];
    return;
  }
  commitClosing(chain, draft.changes);
  draft.changes = [];
}

/** Write `changes`, degrading only a single call that still will not fit.

    The whole line is tried first, so a batch that fits stays one append.
    A rejection splits before any diagnostic is rewritten: another call in the
    same draft may still fit with its original code, message and details.
    Each append is still atomic. The turn terminal is not in this draft. */
function commitClosing(chain: ToolChain, changes: readonly Change[]): void {
  try {
    chain.commit(changes);
    return;
  } catch (error) {
    if (!closingRejection(error) || !runningAlready(chain, changes)) throw error;
  }
  for (const group of groupsOf(changes)) commitGroup(chain, group);
}

/** Commit one call with its receipt, or one other change, then degrade that group alone.

    A payload the journal rejects as `invalid-json` or `record-too-large` keeps
    that code. Rewriting it into `storage-failed` would claim a faulted volume
    for an input that is simply too large. The dispatch preflight is what
    keeps that rejection from landing on a call already marked `running`. */
function commitGroup(chain: ToolChain, group: readonly Change[]): void {
  if (accepted(chain, group)) return;
  if (accepted(chain, minimizeClosing(group, false))) return;
  chain.commit(minimizeClosing(group, true));
}

/** Whether this payload committed. A payload rejection returns false; any other error escapes. */
function accepted(chain: ToolChain, changes: readonly Change[]): boolean {
  try {
    chain.commit(changes);
    return true;
  } catch (error) {
    if (!closingRejection(error)) throw error;
    return false;
  }
}

/** Whether the journal rejected the payload itself and left the session writable. */
function closingRejection(error: unknown): boolean {
  return error instanceof ServiceError && (error.code === 'invalid-json' || error.code === 'record-too-large');
}

/** Whether one of these calls is already `running` in the journal. */
function runningAlready(chain: ToolChain, changes: readonly Change[]): boolean {
  return changes.some(change => {
    if (!change.id.startsWith('call:')) return false;
    const committed = chain.records.get(change.id);
    return isJsonObject(committed) && committed.status === 'running';
  });
}

/** One call's record beside its receipt, or a single other change, in batch order. */
function groupsOf(changes: readonly Change[]): Change[][] {
  const groups: Change[][] = [];
  for (let index = 0; index < changes.length; index += 1) {
    const change = changes[index];
    const callRef = change.id.startsWith('call:') ? change.id.slice('call:'.length) : undefined;
    const next = changes[index + 1];
    if (callRef !== undefined && next !== undefined && isToolReceipt(next, callRef)) {
      groups.push([change, next]);
      index += 1;
      continue;
    }
    groups.push([change]);
  }
  return groups;
}

/** Whether `change` is the tool receipt for `callRef`. */
function isToolReceipt(change: Change, callRef: string): boolean {
  return isJsonObject(change.value) && change.value.role === 'tool' && change.value.callRef === callRef;
}

/** Drop message, details and the receipt projection. `forceSafe` also replaces the code. */
function minimizeClosing(changes: readonly Change[], forceSafe: boolean): Change[] {
  const codes = new Map<string, string>();
  const records = changes.map(change => {
    if (!change.id.startsWith('call:') || !isJsonObject(change.value)) return change;
    if (change.value.status !== 'failed' && change.value.status !== 'not-executed') return change;
    const error = isJsonObject(change.value.error) ? change.value.error : undefined;
    const original = typeof error?.code === 'string' ? error.code : SAFE_CODE;
    const code = forceSafe ? SAFE_CODE : persistedCode(original);
    codes.set(change.id.slice('call:'.length), code);
    return { ...change, value: { ...change.value, error: { code } } };
  });
  return records.map(change => {
    if (!isJsonObject(change.value) || change.value.role !== 'tool' || change.value.isError !== true) return change;
    const callRef = change.value.callRef;
    if (typeof callRef !== 'string') return change;
    const code = codes.get(callRef);
    if (code === undefined) return change;
    return { ...change, value: { ...change.value, content: errorContent(code, code) } };
  });
}

/** A failure code the journal can store. Anything else becomes {@link SAFE_CODE}. */
function persistedCode(code: string): string {
  return typeof code === 'string' && canPersist(code) ? code : SAFE_CODE;
}

/** Pair one early exit's open calls, commit the produced facts, then settle.

    The already-executed calls of this batch happened externally, so their
    records and receipts commit before the settling terminal instead of being
    dropped with the draft; a stop needs no settle, the stop side owns it. */
function exitEarly(chain: ToolChain, batch: Batch, at: number, flow: 'blocked' | 'stopped', used: number, durable = false): BatchOutcome {
  closeRemaining(chain, batch.draft, batch.entries, at, flow);
  if (durable) commitDraft(chain, batch.draft);
  else flush(chain, batch.draft);
  if (flow === 'blocked') chain.settle({ status: 'blocked', code: 'authorization-unavailable' });
  return { done: true, used };
}

/** Pair every call this early exit never reached.

    The exiting call already paired itself — a blocked one as not-executed
    (it never dispatched), a stopped one either as not-executed (the saved stop
    landed before its dispatch) or as failed (its outcome is unknown).
    But the declared assistant message names the whole batch, so each call
    after it still needs a receipt to keep the history pairable. */
function closeRemaining(chain: ToolChain, draft: Draft, entries: readonly ToolCallEntry[], at: number, flow: 'blocked' | 'stopped'): void {
  const code = flow === 'stopped' ? 'cancelled' : 'authorization-unavailable';
  const message = flow === 'stopped' ? 'the batch was stopped before this call ran' : 'execution undecided';
  for (const entry of entries.slice(at + 1)) refuse(chain, draft, entry, code, message);
}

/** One started batch: the persisted assistant declaration and its stable call refs. */
function begin(chain: ToolChain, calls: readonly ModelToolCall[], response?: ToolBatchResponse): Batch {
  const entries = calls.map(call => ({ callRef: newCallRef(), id: call.id, name: call.name, arguments: call.arguments }));
  const metadata = declared(chain, entries);
  const createdAt = now();
  const message = assistantToolCallsMessage(chain.messages().length, metadata, createdAt, chain.requestId, chain.turnId, response);
  const declaration = messageChange(message, chain.conversationId);
  const cleanup: ToolCleanup = { declaration, entries: metadata, entered: new Map() };
  return { draft: { changes: [declaration], index: message.index + 1, cleanup }, entries, cleanup };
}

/** Mark every call of a batch that commits its declaration ahead of dispatch.

    A batch holding a coordination call, a shared-quota reservation, or a
    parallel group persists its declaration before the first call runs. Each
    declared call is `dispatchStarted: false` in that same commit: the
    placeholder keeps the history pairable, and it is not a dispatch. A crash
    before that call's own linearization point — admission for a wait, the
    group commit for a parallel member, `execute` for a serial call — reads
    as not-executed. Replay would treat a declaration with no call record as
    damage, because no receipt can ever pair it.

    The marker carries no prepared snapshot: parse has not run yet. That is
    what separates it from an admitted coordination wait — `admitCall` replaces
    this call's record with the parsed wait and drops `false`, and only such
    an admission is resumed after a restart. */
function declareRunning(chain: ToolChain, batch: Batch): void {
  for (const entry of batch.entries) {
    batch.draft.changes.push(callChange({ ...callBase(chain, entry, null), status: 'running', dispatchStarted: false } as CallRecord));
  }
}

type DispatchCandidate = {
  entry: ToolCallEntry;
  prepared: unknown;
  sources?: readonly string[];
  parallel: boolean;
};

/** The argument text a call record stores: inline, or the fixed-width artifact marker. */
function persistedRaw(rawArguments: string): string {
  if (Buffer.byteLength(rawArguments, 'utf8') <= ARGUMENTS_INLINE_BYTES) return rawArguments;
  return JSON.stringify({ argumentsRef: 'a'.repeat(64), bytes: Buffer.byteLength(rawArguments, 'utf8') });
}

/** The prepared snapshot a call record stores. Oversized values keep only the marker. */
function persistedPrepared(prepared: unknown): unknown {
  if (prepared === null || prepared === undefined) return null;
  let text: string;
  try {
    text = JSON.stringify(prepared);
  } catch {
    return prepared;
  }
  if (text === undefined || Buffer.byteLength(text, 'utf8') <= ARGUMENTS_INLINE_BYTES) return prepared;
  return { preparedRef: 'a'.repeat(64), bytes: Buffer.byteLength(text, 'utf8') };
}

/** One digit past the next node seq, so a journal seq slightly ahead of the node still counts. */
function envelopeSeq(records: ReadonlyMap<string, unknown>): number {
  const current = records.get(CURRENT_KEY);
  const parent = isJsonObject(current) && typeof current.head === 'string' ? records.get(`${NODE_PREFIX}${current.head}`) : undefined;
  const next = isJsonObject(parent) && typeof parent.seq === 'number' ? parent.seq + 1 : 1;
  const digits = String(Math.max(1, next)).length + 1;
  return Math.min(10 ** digits - 1, Number.MAX_SAFE_INTEGER);
}

/** Interactive recovery closes the turn in the same batch; other kinds do not. */
function recoveryIncludesTurn(records: ReadonlyMap<string, unknown>): boolean {
  const session = records.get('session');
  if (!isJsonObject(session)) return true;
  return session.kind === 'interactive';
}

/** The point kind a later timeline commit of this session would use, when it has one. */
function recoveryPointKind(records: ReadonlyMap<string, unknown>): PointKind | undefined {
  const session = records.get('session');
  if (!isJsonObject(session)) return 'interactive-turn';
  if (session.kind === 'interactive') return 'interactive-turn';
  if (session.kind === 'workflow') return 'workflow-checkpoint';
  return undefined;
}

/** Node, branch head and current marker. Recovery of an interactive or workflow session also takes a point. */
function withTimeline(records: ReadonlyMap<string, unknown>, changes: readonly Change[], point: boolean, seq: number): Change[] | undefined {
  const current = records.get(CURRENT_KEY);
  if (!isJsonObject(current) || typeof current.head !== 'string' || typeof current.branchId !== 'string') return [...changes];
  const parent = records.get(`${NODE_PREFIX}${current.head}`);
  const branch = records.get(`${BRANCH_PREFIX}${current.branchId}`);
  if (!isJsonObject(parent) || typeof parent.seq !== 'number' || typeof parent.depth !== 'number' || !isJsonObject(branch)) return undefined;
  const node = { nodeId: BOUND_NODE, parent: current.head, seq, depth: parent.depth + 1 };
  const decorated: Change[] = [
    ...changes,
    { id: `${NODE_PREFIX}${BOUND_NODE}`, value: node },
    { id: `${BRANCH_PREFIX}${current.branchId}`, value: { ...branch, head: BOUND_NODE } },
    { id: CURRENT_KEY, value: { branchId: current.branchId, head: BOUND_NODE } },
  ];
  if (!point) return decorated;
  const kind = recoveryPointKind(records);
  if (kind === undefined) return decorated;
  decorated.push({ id: `${POINT_PREFIX}${BOUND_POINT}`, value: { pointId: BOUND_POINT, nodeId: BOUND_NODE, kind } });
  return decorated;
}

/** UTF-8 bytes of one journal line, or infinity when the line cannot be spelled. */
function lineBytes(records: ReadonlyMap<string, unknown>, changes: readonly Change[], point: boolean): number {
  const seq = envelopeSeq(records);
  const decorated = withTimeline(records, changes, point, seq);
  if (decorated === undefined) return Number.POSITIVE_INFINITY;
  try {
    const text = `${JSON.stringify({ version: 1, seq, changes: decorated }, persistableReplacer)}\n`;
    return Buffer.byteLength(text, 'utf8');
  } catch {
    return Number.POSITIVE_INFINITY;
  }
}

/** Whether this conversation already has a tool receipt for `callRef`. */
function receipted(chain: ToolChain, callRef: string): boolean {
  return chain.messages().some(message => message.role === 'tool' && message.callRef === callRef);
}

/** Tool receipts already staged in this draft. They commit with the running mark, so recovery will not close them. */
function draftReceipts(draft: Draft): Set<string> {
  const refs = new Set<string>();
  for (const change of draft.changes) {
    if (isJsonObject(change.value) && change.value.role === 'tool' && typeof change.value.callRef === 'string') refs.add(change.value.callRef);
  }
  return refs;
}

/** Calls this draft already closes. They are not part of the recovery batch. */
function draftTerminals(draft: Draft): Set<string> {
  const refs = new Set<string>();
  for (const change of draft.changes) {
    if (!change.id.startsWith('call:') || !isJsonObject(change.value) || change.value.status === 'running') continue;
    refs.add(change.id.slice('call:'.length));
  }
  return refs;
}

/** The running record `markDispatch` would push, without writing artifacts. */
function runningValue(chain: ToolChain, candidate: DispatchCandidate): Record<string, unknown> {
  return {
    callRef: candidate.entry.callRef,
    name: candidate.entry.name,
    rawArguments: persistedRaw(candidate.entry.arguments),
    prepared: persistedPrepared(candidate.prepared),
    ...(candidate.sources === undefined ? {} : { sources: [...candidate.sources] }),
    turnId: chain.turnId,
    requestId: chain.requestId,
    status: 'running',
    ...(candidate.parallel ? { dispatchStarted: true } : {}),
  };
}

/** The minimum failed record recovery writes for one dispatched call: base fields plus `{code}` only. */
function recoveryValue(chain: ToolChain, candidate: DispatchCandidate): Record<string, unknown> {
  const { status: _status, ...identity } = runningValue(chain, candidate);
  return { ...identity, status: 'failed', error: { code: RECOVERY_CODE } };
}

/** The minimum close of a call that is already `running` in the journal. */
function recoveryFromStored(record: Record<string, unknown>): Record<string, unknown> {
  const neverDispatched = record.dispatchStarted === false;
  return {
    callRef: record.callRef,
    name: record.name,
    rawArguments: record.rawArguments,
    prepared: record.prepared ?? null,
    ...(record.dispatchStarted === true || record.dispatchStarted === false ? { dispatchStarted: record.dispatchStarted } : {}),
    ...(Array.isArray(record.sources) ? { sources: record.sources } : {}),
    turnId: record.turnId ?? '',
    requestId: record.requestId,
    status: neverDispatched ? 'not-executed' : 'failed',
    error: { code: RECOVERY_CODE },
  };
}

/** A sibling this serial commit would declare but not dispatch. Recovery closes it as not-executed. */
function recoverySibling(chain: ToolChain, entry: ToolCallEntry): Record<string, unknown> {
  return {
    callRef: entry.callRef,
    name: entry.name,
    rawArguments: persistedRaw(entry.arguments),
    prepared: null,
    dispatchStarted: false,
    turnId: chain.turnId,
    requestId: chain.requestId,
    status: 'not-executed',
    error: { code: RECOVERY_CODE },
  };
}

/** The interactive turn terminal that shares the recovery batch. */
function recoveryTurn(chain: ToolChain): Change | undefined {
  if (!recoveryIncludesTurn(chain.records)) return undefined;
  const value = chain.records.get(`turn:${chain.turnId}`);
  if (!isJsonObject(value) || value.status !== 'running') return undefined;
  if (typeof value.turnId !== 'string' || typeof value.requestId !== 'string' || typeof value.startedAt !== 'string') return undefined;
  return turnChange(terminalTurn(value as TurnRecord, { status: 'failed', code: RECOVERY_CODE }, PREVIEW_STAMP));
}

/** One minimum tool receipt: the fixed recovery sentence, no projection and no details. */
function recoveryReceipt(chain: ToolChain, index: number, callRef: string, name: string): Change {
  const message = toolReceiptMessage(index, callRef, name, errorContent(RECOVERY_CODE, RECOVERY_REASON), true, PREVIEW_STAMP, chain.requestId, chain.turnId);
  return messageChange(message, chain.conversationId);
}

/** Business changes of the smallest batch that can pair every call this dispatch would leave running. */
function recoveryBusiness(chain: ToolChain, draft: Draft, candidates: readonly DispatchCandidate[], siblings?: readonly ToolCallEntry[]): Change[] {
  const changes: Change[] = [];
  const turn = recoveryTurn(chain);
  if (turn !== undefined) changes.push(turn);
  const skip = new Set([...draftTerminals(draft), ...draftReceipts(draft)]);
  const pending = new Map(candidates.map(candidate => [candidate.entry.callRef, candidate]));
  const closing: { callRef: string; name: string; value: Record<string, unknown> }[] = [];
  for (const [id, value] of chain.records) {
    if (!id.startsWith('call:') || !isJsonObject(value) || value.status !== 'running') continue;
    const callRef = id.slice('call:'.length);
    if (skip.has(callRef) || receipted(chain, callRef)) continue;
    const candidate = pending.get(callRef);
    if (candidate !== undefined) {
      closing.push({ callRef, name: candidate.entry.name, value: recoveryValue(chain, candidate) });
      pending.delete(callRef);
      continue;
    }
    closing.push({ callRef, name: typeof value.name === 'string' ? value.name : '', value: recoveryFromStored(value) });
  }
  for (const candidate of pending.values()) {
    closing.push({ callRef: candidate.entry.callRef, name: candidate.entry.name, value: recoveryValue(chain, candidate) });
  }
  if (siblings !== undefined) {
    const seen = new Set(closing.map(item => item.callRef));
    for (const entry of siblings) {
      if (seen.has(entry.callRef) || skip.has(entry.callRef) || receipted(chain, entry.callRef) || chain.records.has(`call:${entry.callRef}`)) continue;
      closing.push({ callRef: entry.callRef, name: entry.name, value: recoverySibling(chain, entry) });
    }
  }
  let index = chain.messages().length;
  for (const change of draft.changes) if (change.id.startsWith('message:')) index += 1;
  for (const item of closing) {
    changes.push({ id: `call:${item.callRef}`, value: item.value }, recoveryReceipt(chain, index, item.callRef, item.name));
    index += 1;
  }
  return changes;
}

/** The line that would commit these running marks, including serial siblings declared in that same line. */
function runningBusiness(chain: ToolChain, draft: Draft, candidates: readonly DispatchCandidate[], siblings?: readonly ToolCallEntry[]): Change[] {
  if (siblings === undefined) {
    return candidates.map(candidate => ({ id: `call:${candidate.entry.callRef}`, value: runningValue(chain, candidate) }));
  }
  const changes = [...draft.changes];
  const recorded = new Set<string>();
  for (const key of chain.records.keys()) if (key.startsWith('call:')) recorded.add(key);
  for (const change of changes) if (change.id.startsWith('call:')) recorded.add(change.id);
  for (const candidate of candidates) {
    const id = `call:${candidate.entry.callRef}`;
    // Dispatch replaces the earlier undispatched placeholder, if there is one.
    changes.push({ id, value: runningValue(chain, candidate) });
    recorded.add(id);
  }
  for (const entry of siblings) {
    const id = `call:${entry.callRef}`;
    if (recorded.has(id)) continue;
    changes.push({ id, value: {
      callRef: entry.callRef, name: entry.name, rawArguments: persistedRaw(entry.arguments), prepared: null,
      turnId: chain.turnId, requestId: chain.requestId, status: 'running', dispatchStarted: false,
    } });
  }
  return changes;
}

/** Whether the running mark may be committed.

    `refuse` means the mark itself would fit but the recovery close would
    not, so the caller pairs the call as not-executed instead. A thrown
    measurement is that same refusal: the preflight is only a judgment about
    whether dispatch is safe, and a judgment that fails is "not safe". It
    must not escape onto a sibling already marked `running`.
    `record-too-large` is thrown when the mark's own line cannot be stored:
    that is the existing size rejection, and nothing here is marked running.
    The recovery size is the line `recover()` would append after this mark,
    built by the session's own closure constructors. A chain that has none
    falls back to the call, receipt and timeline estimate. */
function runningBudget(chain: ToolChain, draft: Draft, candidates: readonly DispatchCandidate[], siblings?: readonly ToolCallEntry[]): 'commit' | 'refuse' {
  const pending = runningBusiness(chain, draft, candidates, siblings);
  let recovery: number;
  try {
    recovery = chain.recoveryBytes?.(pending)
      ?? lineBytes(chain.records, recoveryBusiness(chain, draft, candidates, siblings), true) + PAIRING_SLACK;
  } catch {
    return 'refuse';
  }
  if (recovery <= MAX_RECORD_BYTES) return 'commit';
  const running = lineBytes(chain.records, pending, false);
  if (running > MAX_RECORD_BYTES) throw new ServiceError('record-too-large', 413);
  return 'refuse';
}

/** Persist one replay-unsafe call's running dispatch marker ahead of its dispatch.

    This is the per-call sibling of `declareRunning`: where that routine marks
    every declared call of a batch that may suspend inside a coordination
    wait, this one marks exactly the one call whose dispatch is about to
    leave, and only when its own replay tier says the external effect must not
    become a silent repeat. The snapshot is present because parse already ran
    — the same state a stop after dispatch persists — so the record recovery
    closes keeps the fact of what was about to run, and the journal still
    pairs every declared call with a record. */
function markDispatch(chain: ToolChain, draft: Draft, entry: ToolCallEntry, prepared: unknown, sources?: readonly string[], parallel = false): void {
  draft.changes.push(callChange({ ...callBase(chain, entry, prepared, sources), status: 'running', ...(parallel ? { dispatchStarted: true } : {}) } as CallRecord));
}

/** Whether one call already has its parsed, pre-dispatch running marker.

    A declaration marker has `prepared: null`; when an ordinary tool reaches
    dispatch, it replaces that marker with the real prepared snapshot. */
function alreadyRunning(chain: ToolChain, callRef: string): boolean {
  const committed = chain.records.get(`call:${callRef}`);
  return isJsonObject(committed) && committed.status === 'running' && committed.prepared !== null;
}

/** Keep every declared sibling pairable when one call's dispatch commits.

    The dispatching call already has its real prepared snapshot. Siblings with
    no fact yet receive only the pre-parse running shape; staged successes or
    refusals remain untouched. Replay does not choose the shape. A sibling
    this serial batch has not entered has not crossed its own linearization
    point, so it is `dispatchStarted: false` and restart reads it as
    not-executed instead of an unknown external effect. */
function declareUnrecorded(chain: ToolChain, draft: Draft, entries: readonly ToolCallEntry[]): void {
  const recorded = new Set<string>();
  for (const key of chain.records.keys()) {
    if (key.startsWith('call:')) recorded.add(key);
  }
  for (const change of draft.changes) {
    if (change.id.startsWith('call:')) recorded.add(change.id);
  }
  for (const entry of entries) {
    const id = `call:${entry.callRef}`;
    if (recorded.has(id)) continue;
    draft.changes.push(callChange({ ...callBase(chain, entry, null), status: 'running', dispatchStarted: false } as CallRecord));
    recorded.add(id);
  }
}

/** The persisted declaration: oversized arguments become their artifact marker. */
function declared(chain: ToolChain, entries: readonly ToolCallEntry[]): ToolCallEntry[] {
  return entries.map(entry => ({ ...entry, arguments: referenceArguments(entry.arguments, chain.artifactsDir) }));
}

/** Run one call of the batch: definition, argument budget, then dispatch. */
async function runOne(chain: ToolChain, signal: AbortSignal, batch: Batch, entry: ToolCallEntry, parallel = false): Promise<CallFlow> {
  const { draft } = batch;
  if (oversizedRaw(entry.arguments)) {
    refuse(chain, draft, entry, 'tool-arguments-too-large', TOO_LARGE);
    return 'next';
  }
  const definition = chain.definitions.get(entry.name);
  if (definition === undefined) {
    // A reserved coordination name routes even when hidden from the tool
    // list: the declaration bounds, not the model's offering, decide.
    if (chain.coordination !== undefined && COORDINATION_TOOL_NAMES.includes(entry.name)) {
      return await coordination(chain, draft, entry, signal, parallel);
    }
    refuse(chain, draft, entry, 'tool-not-allowed', 'not an enabled tool of this channel', null, conversationTools(chain, entry));
    return 'next';
  }
  if (definition.system === 'conversation') {
    if (chain.coordination === undefined) throw new ServiceError('internal-error', 500);
    return await coordination(chain, draft, entry, signal, parallel);
  }
  if (definition.system === 'background-task') {
    const port = chain.background;
    if (port === undefined) {
      refuse(chain, draft, entry, 'tool-not-allowed', 'not an enabled tool of this channel');
      return 'next';
    }
    try {
      return await controlBackground(chain, signal, batch, entry, definition, port, parallel);
    } catch (error) {
      if (!parallel) {
        try { closeFailedBatch(chain, batch.entries, error); } catch { /* Keep the original failure. */ }
      }
      throw error;
    }
  }
  return await dispatch(chain, signal, batch, entry, definition, parallel);
}

/** One background control is a serial dispatch and owns its durable receipt. */
async function controlBackground(
  chain: ToolChain,
  signal: AbortSignal,
  batch: Batch,
  entry: ToolCallEntry,
  definition: ToolDefinition,
  port: NonNullable<ToolChain['background']>,
  parallel: boolean,
): Promise<CallFlow> {
  const { draft, entries } = batch;
  let prepared;
  try {
    prepared = parseBackgroundArguments(prepare(definition, entry.arguments), port.tasks.maxTasks());
  } catch (error) {
    failArguments(chain, draft, entry, error);
    return 'next';
  }

  const stop = backgroundStop(chain, signal);
  if (stop === 'deadline') return 'deadline';
  if (stop === 'cancelled') {
    refuse(chain, draft, entry, 'cancelled', 'the batch was stopped before this call ran', prepared);
    return 'stopped';
  }
  const sources = definition.sources;
  if (runningBudget(chain, draft, [{ entry, prepared, sources, parallel }], parallel ? undefined : entries) === 'refuse') {
    refuse(chain, draft, entry, 'record-too-large', UNPAIRABLE, prepared);
    return 'next';
  }
  markDispatch(chain, draft, entry, prepared, sources, parallel);
  if (!parallel) declareUnrecorded(chain, draft, entries);
  // This also publishes any staged earlier receipts before target lookup.
  commitDraft(chain, draft);
  const callId = `call:${entry.callRef}`;
  const running = chain.records.get(callId);
  if (!isJsonObject(running) || running.status !== 'running' || running.dispatchStarted === false) return 'stopped';

  const scope: BackgroundOperationScope = {
    tasks: port.tasks,
    records: chain.records,
    messages: () => chain.artifactMessages(),
    branchId: port.branchId,
    conversationKey: port.conversationKey,
    turnId: chain.turnId,
    allowDetach: port.allowDetach,
    artifactsDir: chain.artifactsDir,
    signal,
    get deadlineAt() { return chain.deadlineAt; },
    authorize: action => {
      try {
        return chain.authorize(action);
      } finally {
        if (chain.dispatchOpen?.() === false) throw new ServiceError('cancelled');
      }
    },
    onBoundary: port.onBoundary?.bind(port),
    hasBoundary: port.hasBoundary?.bind(port),
  };

  const closing: Draft = { changes: [], index: draft.index };
  let outcome: BackgroundControlOutcome;
  let receipt: Change;
  try {
    requireBackgroundOpen(chain, signal);
    outcome = await runBackgroundOperation(prepared, scope);
    requireBackgroundOpen(chain, signal);
    if (outcome.format !== undefined) {
      authorizeBackgroundOperation(prepared, scope);
      requireBackgroundOpen(chain, signal);
    }
    try {
      receipt = stageControlReceipt(chain, closing, entry, definition, running, outcome);
    } finally {
      // A formatter or receipt clock can re-enter the host. Decide the
      // original material again before adopting any success or projection error.
      requireBackgroundOpen(chain, signal);
      authorizeBackgroundOperation(prepared, scope);
    }
    requireBackgroundOpen(chain, signal);
    // The final permission check can cancel the task by re-entering the host.
    // Keep the durable detach proof consistent with the ownership change.
    if (prepared.action === 'detach' && port.tasks.get(prepared.taskId)?.status !== 'running') {
      throw new ServiceError('background-task-not-running');
    }
  } catch (error) {
    const code = backgroundStop(chain, signal) ?? (error instanceof ServiceError ? error.code : 'tool-error');
    if (code === 'deadline') return 'deadline';
    if (code === 'cancelled') {
      failCall(chain, draft, entry, running, 'result-unknown', ABANDONED);
      return 'stopped';
    }
    if (code !== 'authorization-unavailable' && PASSTHROUGH.includes(code)) throw error;
    failCall(chain, draft, entry, running, code, error);
    return code === 'authorization-unavailable' ? 'blocked' : 'next';
  }

  // A success pair is indivisible. A rejected payload closes from the running
  // marker in the failure path, without retrying the successful receipt.
  flush(chain, closing);
  const terminal = chain.records.get(callId);
  const saved = chain.records.get(receipt.id);
  if (!isJsonObject(terminal) || terminal.status === 'running' || !isJsonObject(saved) || saved.role !== 'tool' || saved.callRef !== entry.callRef) {
    draft.index = chain.messages().length;
    if (isJsonObject(terminal) && terminal.status === 'running') {
      failCall(chain, draft, entry, running, 'result-unknown', ABANDONED);
    }
    return 'stopped';
  }
  draft.index = closing.index;
  if (terminal.status === 'succeeded' && saved.isError === false && isJsonObject(receipt.value) && saved.content === receipt.value.content) {
    outcome.commit?.();
  }
  return 'next';
}

/** The P2 control closes its own work record before applying the planned action. */
async function controlScheduled(
  chain: ToolChain, limit: number, signal: AbortSignal, draft: Draft, entry: ToolCallEntry,
  definition: ToolDefinition, scheduled: ScheduledDispatch,
): Promise<CallFlow> {
  let prepared;
  try {
    prepared = parseScheduleControlArguments(prepare(definition, scheduled.raw), { concurrencyLimit: limit });
  } catch (error) {
    failArguments(chain, draft, entry, error);
    return 'next';
  }
  const release = chain.trackTool(entry.callRef);
  try {
    const mark = scheduled.mark(prepared, definition.sources);
    if (mark === 'closed') return 'stopped';
    if (mark === 'too-large') {
      refuse(chain, draft, entry, 'record-too-large', UNPAIRABLE, prepared);
      return 'next';
    }
    const running = scheduledRecord(chain, entry.callRef);
    if (running?.status !== 'running') return 'stopped';
    let outcome: SchedulingControlOutcome;
    let committed: boolean;
    try {
      requireBackgroundOpen(chain, signal);
      const decided = await runScheduledBackgroundOperation(prepared, schedulingControlScope(chain, entry.callRef, signal));
      outcome = decided;
      const recheck = (): void => {
        requireBackgroundOpen(chain, signal);
        decided.recheck();
        requireBackgroundOpen(chain, signal);
      };
      try {
        stageControlReceipt(chain, draft, entry, definition, {
          ...running,
          ...(outcome.backgroundPrepared === undefined ? {} : { prepared: outcome.backgroundPrepared }),
          schedule: {
            ...(outcome.scheduleOriginRefs === undefined ? {} : { originRefs: [...outcome.scheduleOriginRefs] }),
            ...(outcome.deliveredRef === undefined ? {} : { deliveredRef: outcome.deliveredRef }),
          },
        }, outcome);
      } finally {
        recheck();
      }
      committed = commitCoordination(chain, draft, recheck);
    } catch (error) {
      draft.changes = [];
      const code = scheduled.stop() ?? (error instanceof ServiceError ? error.code : 'tool-error');
      if (code === 'deadline') return 'deadline';
      if (code === 'cancelled') return 'stopped';
      if (code !== 'authorization-unavailable' && PASSTHROUGH.includes(code)) throw error;
      failCall(chain, draft, entry, running, code, error);
      return code === 'authorization-unavailable' ? 'blocked' : 'next';
    }
    if (committed) outcome.commit?.();
    return 'next';
  } finally {
    release();
  }
}

function requireBackgroundOpen(chain: ToolChain, signal: AbortSignal): void {
  const stop = backgroundStop(chain, signal);
  if (stop !== null) throw new ServiceError(stop);
}

/** Run a coordination call and commit the staged effects with its terminal.

    The fixed-batch path authorizes the raw string. A scheduled call authorizes
    the same structured arguments that its dispatch and later wait checks use. */
async function coordination(chain: ToolChain, draft: Draft, entry: ToolCallEntry, signal: AbortSignal, parallel: boolean, scheduled?: { dispatching: ScheduledDispatch; scheduling: SchedulingTurn }): Promise<CallFlow> {
  const port = chain.coordination as CoordinationChain;
  const definition = COORDINATION_TOOLS.get(entry.name);
  if (definition === undefined) throw new ServiceError('internal-error', 500);
  const raw = scheduled?.dispatching.raw ?? entry.arguments;
  let prepared: Record<string, unknown> | undefined;
  let plan: SendPlan | undefined;
  if (entry.name === 'conversation_message' || scheduled !== undefined) {
    try {
      prepared = prepareArguments(definition, raw);
      if (entry.name === 'conversation_message' && prepared.mode === 'send') {
        plan = port.prepareSend(String(prepared.conversationId), prepared.artifactRef as string | undefined, draft.changes);
      }
    } catch (error) {
      if (!(error instanceof ServiceError) || PASSTHROUGH.includes(error.code)) throw error;
      failCall(chain, draft, entry, callBase(chain, entry, null), error.code, error);
      commitCoordination(chain, draft);
      return 'next';
    }
  }
  const authorized = scheduled === undefined ? raw : structuredClone(prepared);
  const decision = chain.authorize({ action: 'execute', tool: { name: entry.name, arguments: authorized }, sources: definition.sources });
  if (plan || scheduled !== undefined) {
    const stop = parallelStop(chain, signal);
    if (stop === 'deadline') return 'deadline';
    if (stop === 'cancelled') {
      refuse(chain, draft, entry, 'cancelled', 'the batch was stopped before this call ran');
      return 'stopped';
    }
  }
  if (decision === false) {
    refuse(chain, draft, entry, 'forbidden', 'execution denied');
    commitCoordination(chain, draft);
    return 'next';
  }
  if (decision === null) {
    // The whole turn blocks; the undecided call still pairs as not-executed.
    refuse(chain, draft, entry, 'authorization-unavailable', 'execution undecided', prepared);
    if (scheduled !== undefined) {
      commitCoordination(chain, draft);
      scheduled.dispatching.block();
    }
    return 'blocked';
  }
  if (scheduled !== undefined) {
    const mark = scheduled.dispatching.mark(prepared ?? null, definition.sources);
    if (mark === 'closed') return 'stopped';
    if (mark === 'too-large') {
      refuse(chain, draft, entry, 'record-too-large', UNPAIRABLE, prepared);
      return 'next';
    }
  }
  if (parallel) {
    if (parallelStop(chain, signal) !== null) {
      refuse(chain, draft, entry, 'cancelled', 'the batch was stopped before this call ran');
      return 'stopped';
    }
    if (runningBudget(chain, draft, [{ entry, prepared: null, parallel: true }]) === 'refuse') {
      refuse(chain, draft, entry, 'record-too-large', UNPAIRABLE);
      return 'next';
    }
    markDispatch(chain, draft, entry, null, undefined, true);
    flush(chain, draft);
    if (parallelStop(chain, signal) !== null) {
      closeStopped(chain, draft, entry, null);
      return 'stopped';
    }
  }
  if (signal.aborted || chain.dispatchOpen?.() === false) {
    refuse(chain, draft, entry, 'cancelled', 'the batch was stopped before this call ran');
    return 'stopped';
  }
  let outcome: CoordinationOutcome;
  const endWait = scheduled !== undefined && entry.name === 'conversation_observe' && prepared?.wait === true
    ? holdObserveRound(scheduled.scheduling, signal) : undefined;
  try {
    draft.cleanup?.entered.set(entry.callRef, scheduledRecord(chain, entry.callRef)?.prepared ?? null);
    outcome = scheduled === undefined ? await port.run(entry, plan) : await port.run({ ...entry, arguments: raw }, plan, signal);
    if (scheduled !== undefined && scheduledRecord(chain, entry.callRef)?.status !== 'running') return 'next';
    if (plan && isJsonObject(outcome.prepared)) {
      port.qualifySend(String(outcome.prepared.conversationId), plan.targetTurn);
      plan.recheck(draft.changes);
    }
  } catch (error) {
    if (scheduled !== undefined) {
      const stop = scheduled.dispatching.stop();
      if (stop === 'deadline') return 'deadline';
      if (stop === 'cancelled') return 'stopped';
      if (error instanceof ServiceError && error.code === 'authorization-unavailable') {
        failCall(chain, draft, entry, callBase(chain, entry, prepared ?? null), error.code, error);
        commitCoordination(chain, draft);
        scheduled.dispatching.block();
        return 'blocked';
      }
    }
    if (!(error instanceof ServiceError) || PASSTHROUGH.includes(error.code)) {
      // Commit what already happened; the failing turn closes its own calls.
      commitCoordination(chain, draft);
      throw error;
    }
    failCall(chain, draft, entry, callBase(chain, entry, null), 'tool-error', error);
    if (parallel) commitCoordination(chain, draft);
    else commitDraft(chain, draft);
    return 'next';
  } finally {
    endWait?.();
  }
  if (scheduled !== undefined) {
    const stop = scheduled.dispatching.stop();
    if (stop !== null) return stop === 'deadline' ? 'deadline' : 'stopped';
  } else if (parallel && parallelStop(chain, signal) !== null) {
    closeStopped(chain, draft, entry, outcome.prepared);
    return 'stopped';
  }
  const insertAt = draft.changes.length;
  complete(chain, draft, entry, definition, outcome.prepared, { value: outcome.value }, outcome.sources);
  const terminal = staged(chain, draft, entry.callRef);
  const succeeded = isJsonObject(terminal) && terminal.status === 'succeeded';
  if (succeeded) {
    if (scheduled !== undefined && outcome.askRequestRef !== undefined) {
      terminal.schedule = { askRequestRef: outcome.askRequestRef };
    }
    draft.changes.splice(insertAt, 0, ...outcome.staged);
  }
  const committed = commitCoordination(chain, draft);
  if (succeeded && committed && outcome.start !== undefined) outcome.start();
  return 'next';
}

/** A released force barrier can start an observe while the preceding answer still owns sampling. */
function holdObserveRound(scheduling: SchedulingTurn, signal: AbortSignal): () => void {
  let release: (() => void) | undefined;
  let acquiring = false;
  const park = (): void => {
    if (release !== undefined || acquiring || signal.aborted || !scheduling.canParkWait()) return;
    acquiring = true;
    try { release = scheduling.beginWait(); } finally { acquiring = false; }
  };
  const unsubscribe = scheduling.subscribe(park);
  try { park(); } catch (error) { unsubscribe(); throw error; }
  return () => { unsubscribe(); release?.(); };
}

/** Commit one coordination call's staged facts, receipt and terminal. */
function commitCoordination(chain: ToolChain, draft: Draft, verify?: () => void): boolean {
  if (draft.commitScheduled !== undefined) {
    const committed = draft.commitScheduled(draft.changes, verify);
    draft.changes = [];
    return committed;
  }
  const committed = draft.changes.length > 0 && !callsAlreadyClosed(chain.records, draft.changes);
  if (committed) chain.commit(draft.changes);
  draft.changes = [];
  return committed;
}

/** Prepare one call's arguments, authorize that value, then execute it.

    The chain is parse+schema (raw and parse result) → the prepared-size bound
    → an evidence read's reference resolved against this conversation's own
    material (not addressable → artifact-not-found, no authorization asked) →
    authorization on the value(s) relevant to that action (the execution's own
    prepared value, or an evidence read's operation, producer, and any
    background origins) → a stop re-read before dispatch → execution of
    that same value. The re-read matters because the stop of an
    earlier call's await window lands *between* calls: this call was never
    dispatched, so it closes not-executed instead of starting an external
    action the saved stop already forbids. */
async function dispatch(chain: ToolChain, signal: AbortSignal, batch: Batch, entry: ToolCallEntry, definition: ToolDefinition, parallel = false, scheduled?: ScheduledDispatch): Promise<CallFlow> {
  const { draft, entries } = batch;
  let prepared: unknown;
  try {
    prepared = prepare(definition, scheduled?.raw ?? entry.arguments);
  } catch (error) {
    failArguments(chain, draft, entry, error);
    return 'next';
  }
  if (oversizedPrepared(prepared)) {
    refuse(chain, draft, entry, 'tool-arguments-too-large', TOO_LARGE);
    return 'next';
  }
  const producer = definition.system === 'read-artifact' ? resolveArtifactOwner(chain, draft, readReference(prepared), entry.callRef) : undefined;
  if (definition.system === 'read-artifact' && producer === undefined) {
    const unaddressable = new ServiceError('artifact-not-found', 503);
    failCall(chain, draft, entry, callBase(chain, entry, prepared), 'artifact-not-found', unaddressable);
    return 'next';
  }
  // The material set this dispatch freezes on its record and authorizes with:
  // an artifact read carries its producer's original sources, an ordinary
  // call its own declaration. Nothing here reads a deployment's later face.
  const sources = producer === undefined ? frozenCallMaterial(chain, definition) : producerSources(chain, producer);
  for (const toScope of scopeOf(chain, definition, prepared, producer, sources)) {
    const scope = toScope();
    const decision = chain.authorize(scheduled === undefined ? scope : { ...scope, tool: { ...scope.tool, arguments: structuredClone(scope.tool.arguments) }, sources: [...scope.sources] });
    if (producer?.backgroundOrigins !== undefined || scheduled !== undefined) {
      // A host gate can stop its owner before the next scope restores parameters.
      const stop = scheduled?.stop() ?? backgroundStop(chain, signal);
      if (stop === 'deadline') return 'deadline';
      if (stop === 'cancelled') {
        refuse(chain, draft, entry, 'cancelled', 'the batch was stopped before this call ran', prepared);
        return 'stopped';
      }
    }
    if (decision === false) {
      const details = producer === undefined ? undefined : materialRead(chain, producer);
      refuse(chain, draft, entry, 'forbidden', 'execution denied', prepared, details);
      return 'next';
    }
    if (decision === null) {
      // The whole turn blocks; the undecided call still pairs as not-executed.
      refuse(chain, draft, entry, 'authorization-unavailable', 'execution undecided', prepared);
      if (scheduled !== undefined) {
        commitDraft(chain, draft);
        scheduled.block();
      }
      return 'blocked';
    }
  }
  const policy = backgroundPolicy(chain, definition);
  const beforeDispatch = scheduled !== undefined ? scheduled.stop() : policy === undefined ? null : backgroundStop(chain, signal);
  if (beforeDispatch === 'deadline') return 'deadline';
  if (beforeDispatch === 'cancelled' || signal.aborted || chain.dispatchOpen?.() === false || (parallel && parallelStop(chain, signal) !== null)) {
    refuse(chain, draft, entry, 'cancelled', 'the batch was stopped before this call ran', prepared);
    return 'stopped';
  }
  // System artifact reads form their own dispatch boundary in a parallel
  // declaration. Its false placeholder must change before any read can run.
  if (parallel) {
    if (runningBudget(chain, draft, [{ entry, prepared, sources, parallel: true }]) === 'refuse') {
      refuse(chain, draft, entry, 'record-too-large', UNPAIRABLE, prepared);
      return 'next';
    }
    markDispatch(chain, draft, entry, prepared, sources, true);
    flush(chain, draft);
    if (parallelStop(chain, signal) !== null) {
      closeStopped(chain, draft, entry, prepared, sources);
      return 'stopped';
    }
  }
  // Both tiers record the dispatch at the moment execute is entered, after
  // authorization and the stop re-read. `safe` has written nothing before
  // this point, so a crash there is still not-executed; `unsafe` reaches the
  // same commit. The mark flushes the batch draft, so the declaration rides
  // along and the crash shape is a call whose outcome is unconfirmed, never a
  // declaration whose calls have no record. A call that already carries its
  // parsed running snapshot is left as declared.
  if (scheduled === undefined && !parallel && !alreadyRunning(chain, entry.callRef)) {
    if (runningBudget(chain, draft, [{ entry, prepared, sources, parallel: false }], entries) === 'refuse') {
      refuse(chain, draft, entry, 'record-too-large', UNPAIRABLE, prepared);
      return 'next';
    }
    const snapshot = policy === undefined ? prepared : clone(prepared);
    markDispatch(chain, draft, entry, snapshot, sources);
    declareUnrecorded(chain, draft, entries);
    commitDraft(chain, draft);
  }
  const outcome = scheduled === undefined
    ? await executeCall(chain, signal, definition, entry, prepared, batch, producer)
    : await executeScheduledCall(chain, signal, definition, entry, prepared, sources, draft, scheduled, producer);
  if ('handled' in outcome) return 'next';
  if ('refusal' in outcome) {
    const { code, message } = outcome.refusal;
    refuse(chain, draft, entry, code, message, prepared);
    return 'next';
  }
  if ('stopped' in outcome) {
    if (scheduled === undefined) closeStopped(chain, draft, entry, prepared, sources);
    return 'stopped';
  }
  // The gate's own deadline signal — not a host ServiceError('deadline').
  // closeParallel pairs this running call and every sibling not yet run.
  if ('deadline' in outcome) return 'deadline';
  if ('background' in outcome) {
    const offset = draft.changes.length;
    const index = draft.index;
    const handoff = stageBackground(chain, draft, entry, outcome);
    if (handoff === undefined) return 'next';
    const stop = backgroundStop(chain, signal);
    if (stop !== null) {
      draft.changes.length = offset;
      draft.index = index;
      if (stop === 'deadline') return 'deadline';
      failCall(chain, draft, entry, outcome.running, 'result-unknown', ABANDONED);
      return 'stopped';
    }
    try {
      commitDraft(chain, draft);
    } catch (error) {
      // A rejected handoff payload leaves the original call and siblings open.
      // Close them from the durable markers if the journal can still write.
      try { closeFailedBatch(chain, entries, error); } catch { /* Keep the original storage error. */ }
      throw error;
    }
    publishBackground(chain, batch, handoff);
    return 'next';
  }
  if ('failure' in outcome && definition.system === 'recall') {
    const failure = outcome.failure;
    if (failure instanceof ServiceError && failure.code === 'authorization-unavailable') {
      failCall(chain, draft, entry, callBase(chain, entry, prepared, sources), 'authorization-unavailable', failure);
      return 'blocked';
    }
    if (failure instanceof ServiceError && (PASSTHROUGH.includes(failure.code) || failure.code === 'implementation-incompatible')) {
      if (failure.code === 'cancelled') {
        closeStopped(chain, draft, entry, prepared, sources);
        return 'stopped';
      }
      if (failure.code === 'deadline') return 'deadline';
      if (failure.code !== MODEL_CODE && chain.dispatchOpen?.() === false) {
        closeStopped(chain, draft, entry, prepared, sources);
        return 'stopped';
      }
      failCall(chain, draft, entry, callBase(chain, entry, prepared, sources), failure.code, failure);
      const at = entries.indexOf(entry);
      if (at >= 0) {
        for (const sibling of entries.slice(at + 1)) refuse(chain, draft, sibling, failure.code, messageOf(failure));
      }
      commitDraft(chain, draft);
      throw failure;
    }
  }
  if (definition.system === 'search') {
    if ('failure' in outcome) {
      const failure = outcome.failure;
      if (failure instanceof ServiceError && failure.code === 'authorization-unavailable') {
        failCall(chain, draft, entry, callBase(chain, entry, prepared, sources), 'authorization-unavailable', failure);
        return 'blocked';
      }
      if (failure instanceof ServiceError && failure.code === 'forbidden') {
        failCall(chain, draft, entry, callBase(chain, entry, prepared, sources), 'forbidden', failure);
        return 'next';
      }
    } else if ('value' in outcome) {
      const receipt = searchReceipt(outcome.value);
      if (receipt === undefined) throw new ServiceError('internal-error', 500);
      completeSearch(chain, draft, entry, prepared, receipt);
      return 'next';
    }
  }
  if (definition.system === 'skill-search' || definition.system === 'skill-load') {
    return finishSkill(chain, draft, entry, definition, prepared, outcome, sources);
  }
  complete(chain, draft, entry, definition, prepared, outcome, sources, producer);
  return 'next';
}

/** Build each authorization scope only after the previous gate allows the call.

    A page first authorizes its own arguments, then the producer's prepared
    snapshot over its frozen sources. For a background result, the consumer
    is that producer. Each original tool then supplies its own
    prepared snapshot and sources. Restoring any prepared attachment waits
    for the preceding gate, and reading the page waits for every gate. */
function* scopeOf(chain: ToolChain, definition: ToolDefinition, prepared: unknown, producer: ArtifactOwner | undefined, sources: readonly string[]): Iterable<() => Scope> {
  if (definition.system === 'search' || definition.system === 'skill-search' || definition.system === 'skill-load') {
    yield () => ({ action: 'read', tool: { name: definition.name, arguments: prepared }, sources: [] });
    return;
  }
  if (producer === undefined) {
    yield () => executeAuthorization(chain, definition.name, prepared, sources, definition.system === undefined);
    return;
  }
  yield () => ({ action: 'read', tool: { name: definition.name, arguments: prepared }, sources });
  yield () => ({ action: 'read', tool: { name: producer.name, arguments: ownerPrepared(chain, producer.record) }, sources });
  for (const origin of producer.backgroundOrigins?.() ?? []) {
    yield () => ({
      action: 'read',
      tool: { name: origin.name, arguments: backgroundOriginPrepared(chain.artifactsDir, origin) },
      sources: backgroundOriginSources(origin),
    });
  }
  for (const origin of producer.scheduledOrigins?.() ?? []) {
    yield () => ({
      action: 'read',
      tool: { name: origin.name, arguments: ownerPrepared(chain, origin) },
      sources: backgroundOriginSources(origin),
    });
  }
}

/** The producer's material: its dispatch fact, else the declaration it ran under.

    A saved call set is what the original read was authorized with. Only a
    record written before that field existed falls back to the declaration
    captured when the conversation was opened, never to the deployment's
    current registry: a refreshed or removed definition cannot narrow what an
    earlier call already read, and an undeclared name never becomes empty. */
function producerSources(chain: ToolChain, owner: ArtifactOwner): readonly string[] {
  const frozen = callSources(owner.record);
  if (frozen !== undefined) return frozen;
  const declared = chain.definitions.get(owner.name);
  if (declared !== undefined) return declared.sources;
  const saved = toolSources(chain.records, owner.name);
  if (saved === undefined) throw new ServiceError('authorization-unavailable', 503);
  return saved;
}

/** The artifact reference of one read_artifact call its schema already bounded. */
function readReference(prepared: unknown): string {
  return (prepared as { artifactRef: string }).artifactRef;
}

type ArtifactOwner = {
  callRef: string;
  name: string;
  record: unknown;
  continuation?: CallContinuation;
  backgroundOrigins?: () => readonly CallRecord[];
  scheduledOrigins?: () => readonly CallRecord[];
};

/** Resolve one `read_artifact` reference against this path's own calls.

    A `p1.` locator resolves strictly by `continuation.p1`, rejecting any
    malformed, contradictory, or duplicate continuation link on the selected
    path as `corrupt-session`. A bare 64-hex reference keeps the existing
    earliest-owner resolution across arguments, prepared, and evidence. */
function resolveArtifactOwner(chain: ToolChain, draft: Draft, reference: string, currentCallRef: string): ArtifactOwner | undefined {
  if (reference.startsWith('p1.')) {
    if (!CONTINUATION_REF.test(reference)) return undefined;
    const local = continuationOwners(chain, draft, currentCallRef).get(reference);
    const transferred = chain.coordination?.handoffOwner(reference);
    if (!transferred) return local;
    const { call } = transferred;
    if (local && local.callRef !== call.callRef) throw new ServiceError('corrupt-session', 503);
    return {
      callRef: call.callRef, name: call.name, record: call, continuation: call.continuation,
      ...(transferred.backgroundOrigins.length === 0 ? {} : { backgroundOrigins: () => transferred.backgroundOrigins }),
    };
  }
  return ownedArtifacts(chain, draft, currentCallRef).get(reference);
}

/** Every `p1.` producer on the selected path, rejecting malformed or duplicate links. */
function continuationOwners(chain: ToolChain, draft: Draft, currentCallRef: string): Map<string, ArtifactOwner> {
  const owners = new Map<string, ArtifactOwner>();
  const seen = new Set<string>();
  for (const call of declaredCalls(chain, draft)) {
    if (call.callRef === currentCallRef || seen.has(call.callRef)) continue;
    seen.add(call.callRef);
    const record = staged(chain, draft, call.callRef);
    if (!isJsonObject(record) || record.continuation === undefined) continue;
    if (record.name !== call.name || !isCallResultProducer(parseCall(call.callRef, record))) {
      throw new ServiceError('corrupt-session', 503);
    }
    const continuation = parseContinuation(record.continuation);
    if (continuation.kind === 'evidence') {
      const evidence = record.evidence;
      if (!isJsonObject(evidence) || evidence.artifactRef !== continuation.digest || evidence.bytes !== continuation.bytes) {
        throw new ServiceError('corrupt-session', 503);
      }
    }
    if (owners.has(continuation.p1)) throw new ServiceError('corrupt-session', 503);
    owners.set(continuation.p1, localArtifactOwner(chain, call, record, continuation));
  }
  return owners;
}

/** This path's own bare artifact references, mapped to their earliest producing call.

    The fixed-path committed declarations come from `artifactMessages`; this
    batch's draft is overlaid so a later call may read an earlier call's output
    before the atomic batch commits. Physical records remain the source of the
    selected call's latest value and of all persistence/race checks. */
function ownedArtifacts(chain: ToolChain, draft: Draft, currentCallRef: string): Map<string, ArtifactOwner> {
  const owned = new Map<string, ArtifactOwner>();
  for (const call of declaredCalls(chain, draft)) {
    if (call.callRef === currentCallRef) continue;
    const record = staged(chain, draft, call.callRef);
    for (const ref of ownedRefs(record)) {
      if (!ref.startsWith('p1.') && !owned.has(ref)) owned.set(ref, localArtifactOwner(chain, call, record));
    }
  }
  return owned;
}

function localArtifactOwner(chain: ToolChain, call: ToolCallEntry, record: unknown, continuation?: CallContinuation): ArtifactOwner {
  const owner: ArtifactOwner = { callRef: call.callRef, name: call.name, record, continuation };
  if (!isJsonObject(record)) return owner;
  if (record.schedule !== undefined) {
    const consumer = parseCall(call.callRef, record);
    const refs = consumer.schedule?.originRefs ?? consumer.backgroundOriginRefs;
    if (refs !== undefined) owner.scheduledOrigins = () => scheduledArtifactOrigins(chain, consumer, refs);
  } else if (record.backgroundOriginRefs !== undefined) {
    owner.backgroundOrigins = () => backgroundOrigins(chain.records, chain.artifactMessages(), parseCall(call.callRef, record));
  }
  return owner;
}

/** The control already pinned these identities. The current path must still reach each producer. */
function scheduledArtifactOrigins(chain: ToolChain, consumer: CallRecord, refs: readonly string[]): readonly CallRecord[] {
  const preceding = new Set<string>();
  for (const message of chain.artifactMessages()) {
    for (const entry of message.toolCalls ?? []) {
      if (entry.callRef === consumer.callRef) {
        return refs.map(ref => {
          if (!preceding.has(ref)) throw new ServiceError('corrupt-session', 503);
          return parseCall(ref, chain.records.get(`call:${ref}`));
        });
      }
      preceding.add(entry.callRef);
    }
  }
  throw new ServiceError('corrupt-session', 503);
}

/** Restore the producing call's prepared snapshot for the current read check. */
function ownerPrepared(chain: ToolChain, record: unknown): unknown {
  if (!isJsonObject(record)) throw new ServiceError('corrupt-session', 503);
  if (record.schedule !== undefined) return originalPrepared(record.prepared, chain.artifactsDir);
  const prepared = record.prepared;
  if (!isJsonObject(prepared) || Object.keys(prepared).length !== 2 || !('preparedRef' in prepared) || !('bytes' in prepared)) {
    return prepared;
  }
  if (typeof prepared.preparedRef !== 'string' || typeof prepared.bytes !== 'number'
    || !Number.isSafeInteger(prepared.bytes) || prepared.bytes < 0) {
    throw new ServiceError('corrupt-session', 503);
  }
  return evidenceValue(chain.artifactsDir, { artifactRef: prepared.preparedRef, bytes: prepared.bytes });
}

/** Every tool call the current path declares.

    A batch commits its declaration atomically, so the calls this batch staged
    itself count as declared: an evidence read may address an artifact a call
    of the same batch produced. */
function declaredCalls(chain: ToolChain, draft: Draft): ToolCallEntry[] {
  const calls = chain.artifactMessages().flatMap(message => message.toolCalls ?? []);
  for (const change of draft.changes) {
    const value = change.value;
    if (isJsonObject(value) && Array.isArray(value.toolCalls)) calls.push(...(value.toolCalls as ToolCallEntry[]));
  }
  return calls;
}

/** One selected call's latest record: the batch's staged value, else physical state. */
function staged(chain: ToolChain, draft: Draft, callRef: string): unknown {
  for (const change of [...draft.changes].reverse()) {
    if (change.id === `call:${callRef}`) return change.value;
  }
  return chain.records.get(`call:${callRef}`);
}

/** Set only when this call's own gate observes the original deadline. */
type DeadlineMark = { hit: boolean };

function backgroundPolicy(chain: ToolChain, definition: ToolDefinition | undefined): ToolBackground | undefined {
  return chain.background !== undefined && definition?.system === undefined ? definition?.background : undefined;
}

/** Await one execution, bounded by the turn's cooperative stop signal. */
async function executeCall(chain: ToolChain, signal: AbortSignal, definition: ToolDefinition, entry: ToolCallEntry, prepared: unknown, batch: Batch, producer?: ArtifactOwner): Promise<ExecutionOutcome> {
  const deadlineMark: DeadlineMark | undefined = chain.attribution === undefined ? undefined : { hit: false };
  try {
    if (signal.aborted || chain.dispatchOpen?.() === false) return { stopped: true };
    if (chain.cleanup !== undefined) {
      chain.qualify?.();
      const previous = chain.records.get(`call:${entry.callRef}`);
      let metadata: unknown;
      if (isJsonObject(previous) && previous.status === 'running' && previous.prepared !== null) metadata = previous.prepared;
      else {
        // Snapshot host-owned arguments while the original invocation is valid.
        // Revoked cleanup consumes only this persisted shape, never toJSON/I/O.
        const snapshot = clone(prepared);
        chain.qualify?.();
        metadata = referencePrepared(snapshot, chain.artifactsDir);
      }
      chain.qualify?.();
      if (signal.aborted || chain.dispatchOpen?.() === false) return { stopped: true };
      batch.cleanup.entered.set(entry.callRef, metadata);
    }
    const policy = backgroundPolicy(chain, definition);
    if (policy !== undefined && batch.background !== undefined) {
      return await executeBackground(chain, batch.background, signal, definition, entry, policy, context =>
        executionWork(chain, context.signal, deadlineMark, definition, entry, prepared, undefined, context));
    }
    const work = executionWork(chain, signal, deadlineMark, definition, entry, prepared, producer);
    const stopped = await Promise.race([settledExecution(work), stopSignal(signal)]);
    if (stopped === 'stopped' || signal.aborted || chain.dispatchOpen?.() === false) return { stopped: true };
    if (deadlineMark?.hit === true) return { deadline: true };
    return stopped;
  } catch (failure) {
    if (signal.aborted || chain.dispatchOpen?.() === false) return { stopped: true };
    if (deadlineMark?.hit === true) return { deadline: true };
    return { failure };
  }
}

type ScheduledExecutionOutcome = ExecutionResult | { stopped: true } | { deadline: true } | { handled: true }
  | { refusal: { code: string; message: string } };

function scheduledRefusal(code: string, message: string): ScheduledExecutionOutcome {
  return { refusal: { code, message } };
}

/** The scheduler owns the slot until the real work settles, even after a timeout was reported. */
async function executeScheduledCall(
  chain: ToolChain,
  signal: AbortSignal,
  definition: ToolDefinition,
  entry: ToolCallEntry,
  prepared: unknown,
  sources: readonly string[],
  draft: Draft,
  scheduled: ScheduledDispatch,
  producer?: ArtifactOwner,
): Promise<ScheduledExecutionOutcome> {
  const deadlineMark: DeadlineMark | undefined = chain.attribution === undefined ? undefined : { hit: false };
  const enter = (): ScheduledMark => {
    const mark = scheduled.mark(prepared, sources);
    if (mark === 'entered') draft.cleanup?.entered.set(entry.callRef, scheduledRecord(chain, entry.callRef)?.prepared);
    return mark;
  };
  const work = (workSignal: AbortSignal, context?: Pick<ToolContext, 'signal' | 'expiresAt' | 'reportProgress' | 'ready'>): Promise<unknown> =>
    executionWork(chain, workSignal, deadlineMark, definition, entry, prepared, producer, context);
  const interruption = (): { stopped: true } | { deadline: true } | undefined => {
    const stop = scheduled.stop();
    if (stop === 'cancelled') return { stopped: true };
    if (stop === 'deadline' || deadlineMark?.hit === true) return { deadline: true };
    return undefined;
  };
  const owner = chain.background;
  const policy = backgroundPolicy(chain, definition);
  if (owner !== undefined && policy !== undefined) {
    return await executeScheduledBackground(chain, owner, signal, entry, definition, prepared, sources, draft, scheduled, policy, enter, work, interruption);
  }

  const life = new AbortController();
  const workSignal = AbortSignal.any([signal, life.signal]);
  const lifetime = definition.system === undefined ? deadlineAfter(DEFAULT_TOOL_MAX_LIFETIME_MS) : undefined;
  const deadline = chain.deadlineAt;
  const expiresAt = lifetime === undefined || (deadline !== undefined && epochMs(deadline) <= epochMs(lifetime)) ? deadline : lifetime;
  let lifetimeFailure: { error: unknown } | undefined;
  const expire = (): void => {
    if (life.signal.aborted || signal.aborted) return;
    life.abort();
    try { scheduled.expire(); } catch (error) {
      lifetimeFailure = { error };
      try { scheduled.fail(error); } catch { /* The failed terminal append remains the cause. */ }
    }
  };
  const timer = expiresAt === undefined ? undefined : callLater(Math.max(0, millisecondsUntil(expiresAt)), expire);
  try {
    const stopped = interruption();
    if (stopped !== undefined) return stopped;
    if (expired(expiresAt) || life.signal.aborted) {
      expire();
      return { handled: true };
    }
    const marked = definition.system === undefined && scheduled.markWave !== undefined
      ? scheduled.markWave(prepared, sources)
      : scheduled.mark(prepared, sources);
    const mark = marked instanceof Promise ? await marked : marked;
    if (mark === 'entered') draft.cleanup?.entered.set(entry.callRef, scheduledRecord(chain, entry.callRef)?.prepared);
    if (mark === 'too-large') return scheduledRefusal('record-too-large', UNPAIRABLE);
    if (mark === 'closed') return interruption() ?? { stopped: true };
    if (lifetimeFailure !== undefined) throw lifetimeFailure.error;
    const afterMark = interruption();
    if (afterMark !== undefined) return afterMark;
    if (expired(expiresAt) || life.signal.aborted) {
      expire();
      const failure = lifetimeFailure as { error: unknown } | undefined;
      if (failure !== undefined) throw failure.error;
      return { handled: true };
    }
    let outcome: ExecutionResult;
    const confirm = confirmScheduledStop(workSignal, scheduled);
    try {
      outcome = await settledExecution(work(workSignal, definition.system === undefined ? { signal: workSignal, expiresAt } : undefined));
    } catch (failure) {
      outcome = { failure };
    } finally {
      confirm();
    }
    const postWorkFailure = lifetimeFailure as { error: unknown } | undefined;
    if (postWorkFailure !== undefined) throw postWorkFailure.error;
    const interrupted = interruption();
    if (interrupted !== undefined) return interrupted;
    if (expired(expiresAt) || life.signal.aborted) {
      expire();
      const failure = lifetimeFailure as { error: unknown } | undefined;
      if (failure !== undefined) throw failure.error;
      return { handled: true };
    }
    return outcome;
  } finally {
    timer?.cancel();
  }
}

/** Maintain actual liveness independently of the Turn's bounded confirmation. */
function confirmScheduledStop(signal: AbortSignal, scheduled: ScheduledDispatch): () => void {
  let timer: Timer | undefined;
  const onStop = (): void => {
    timer = callLater(BACKGROUND_STOP_CONFIRM_MS, () => {
      try { scheduled.fail(new ServiceError('stop-unconfirmed')); } catch { /* The scheduler was already sealed. */ }
    });
  };
  if (signal.aborted) onStop();
  else signal.addEventListener('abort', onStop, { once: true });
  return () => {
    signal.removeEventListener('abort', onStop);
    timer?.cancel();
  };
}

/** Session capacity is reserved before the Journal can mark dispatch. For a service, ready is the startup result. */
async function executeScheduledBackground(
  chain: ToolChain,
  port: NonNullable<ToolChain['background']>,
  signal: AbortSignal,
  entry: ToolCallEntry,
  definition: ToolDefinition,
  prepared: unknown,
  sources: readonly string[],
  draft: Draft,
  scheduled: ScheduledDispatch,
  policy: ToolBackground,
  enter: () => ScheduledMark,
  work: (signal: AbortSignal, context: Pick<ToolContext, 'signal' | 'expiresAt' | 'reportProgress' | 'ready'>) => Promise<unknown>,
  interruption: () => { stopped: true } | { deadline: true } | undefined,
): Promise<ScheduledExecutionOutcome> {
  const service = policy.kind === 'service';
  const maxLifetimeMs = policy.maxLifetimeMs ?? DEFAULT_TOOL_MAX_LIFETIME_MS;
  let mark: ScheduledMark | undefined;
  let markError: { error: unknown } | undefined;
  let managed: { signal: AbortSignal; expiresAt: string } | undefined;
  const task = port.tasks.start({
    taskId: entry.callRef, branchId: port.branchId, conversationKey: port.conversationKey,
    turnId: chain.turnId, requestId: chain.requestId, toolName: entry.name,
    allowDetach: service && policy.allowDetach === true && port.allowDetach && port.conversationKey === CONVERSATION_KEY,
  }, {
    // In scheduled mode the original call owns the result. The manager owns its resource and lifetime.
    foregroundTimeoutMs: maxLifetimeMs,
    maxLifetimeMs,
    ownerDeadlineAt: chain.deadlineAt,
    ...(service ? { kind: 'service' } : {}),
    onStopUnconfirmed: () => scheduled.fail(new ServiceError('stop-unconfirmed')),
  }, signal, context => {
    managed = context;
    try { mark = enter(); } catch (error) { markError = { error }; throw error; }
    if (mark !== 'entered' || context.signal.aborted) return undefined;
    return work(context.signal, context);
  });
  if (task === null) return interruption() ?? scheduledRefusal('background-capacity', 'background task capacity is full');

  const readyStop = (): 'deadline' | 'cancelled' | 'timed_out' | null => {
    const timedOut = managed?.signal.reason === 'timed_out' || expired(managed?.expiresAt);
    const stopped = interruption();
    if (stopped !== undefined) return 'deadline' in stopped ? 'deadline' : 'cancelled';
    if (managed?.signal.aborted) return managed.signal.reason === 'timed_out' ? 'timed_out' : 'cancelled';
    return timedOut ? 'timed_out' : null;
  };
  const requireReady = (): void => {
    const reason = readyStop();
    if (reason !== null) throw new ServiceError(reason);
  };
  const waitForExit = async (): Promise<void> => {
    task.abandon();
    await task.exited;
  };
  let published = false;
  try {
    const foreground = await task.foreground;
    if (markError !== undefined) throw markError.error;
    if (mark === 'too-large') return scheduledRefusal('record-too-large', UNPAIRABLE);
    if (foreground.kind === 'stopped' && foreground.reason === 'timed_out') scheduled.expire();
    if (mark !== 'entered' || foreground.kind === 'stopped' || interruption() !== undefined) {
      await waitForExit();
      return interruption() ?? (foreground.kind === 'stopped' && foreground.reason === 'timed_out' ? { handled: true } : { stopped: true });
    }
    if (foreground.kind === 'finished') {
      if (service && 'failure' in foreground.outcome && managed?.signal.aborted) {
        // A rejected ready value is already a startup failure. The process still has to exit.
        complete(chain, draft, entry, definition, prepared, foreground.outcome, sources);
        commitDraft(chain, draft);
        await waitForExit();
        return { handled: true };
      }
      await task.exited;
      if (service && 'value' in foreground.outcome) return { failure: new ServiceError('service-not-ready') };
      return interruption() ?? foreground.outcome;
    }
    if (foreground.kind === 'handoff') return interruption() ?? await task.exited;

    try {
      requireReady();
      complete(chain, draft, entry, definition, prepared, { value: foreground.value }, sources);
      requireReady();
      const terminal = staged(chain, draft, entry.callRef);
      if (isJsonObject(terminal) && terminal.status === 'succeeded') {
        terminal.status = 'backgrounded';
        if (commitCoordination(chain, draft, requireReady)) published = task.publish();
      } else {
        commitDraft(chain, draft);
      }
    } catch (error) {
      if (!(error instanceof ServiceError)) throw error;
      const stop = readyStop();
      if (stop === null || error.code !== stop) throw error;
      draft.changes = [];
      if (stop === 'timed_out') scheduled.expire();
      await waitForExit();
      return stop === 'timed_out' ? { handled: true } : stop === 'deadline' ? { deadline: true } : { stopped: true };
    }
    if (!published) await waitForExit();
    return { handled: true };
  } finally {
    if (!published) task.abandon();
  }
}

/** Reserve and run once under the original owner. The shorter wait only bounds this batch. */
async function executeBackground(
  chain: ToolChain,
  batch: BackgroundBatch,
  signal: AbortSignal,
  definition: ToolDefinition,
  entry: ToolCallEntry,
  policy: ToolBackground,
  work: Parameters<BackgroundTasks['start']>[3],
): Promise<ExecutionOutcome> {
  const before = backgroundStop(chain, batch.ownerSignal, signal);
  if (before !== null) return before === 'deadline' ? { deadline: true } : { stopped: true };
  const running = chain.records.get(`call:${entry.callRef}`);
  if (!isJsonObject(running) || running.status !== 'running' || running.dispatchStarted === false) return { stopped: true };
  const { port } = batch;
  const task = port.tasks.start({
    taskId: entry.callRef,
    branchId: port.branchId,
    conversationKey: port.conversationKey,
    turnId: chain.turnId,
    requestId: chain.requestId,
    toolName: entry.name,
    allowDetach: policy.allowDetach === true && port.allowDetach && port.conversationKey === CONVERSATION_KEY,
  }, {
    foregroundTimeoutMs: policy.foregroundTimeoutMs ?? DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS,
    maxLifetimeMs: policy.maxLifetimeMs ?? DEFAULT_TOOL_MAX_LIFETIME_MS,
    ownerDeadlineAt: chain.deadlineAt,
    toModel: definition.toModel,
  }, batch.ownerSignal, work);
  if (task === null) {
    const stop = backgroundStop(chain, batch.ownerSignal, signal);
    if (stop !== null) return stop === 'deadline' ? { deadline: true } : { stopped: true };
    return { background: 'capacity', running };
  }
  batch.unpublished.add(task);

  const { promise, resolve } = Promise.withResolvers<'stopped'>();
  const onStop = (): void => resolve('stopped');
  if (signal.aborted) onStop();
  else signal.addEventListener('abort', onStop, { once: true });
  try {
    const foreground = await Promise.race([task.foreground, promise]);
    const stop = backgroundStop(chain, batch.ownerSignal, signal);
    if (stop !== null) return stop === 'deadline' ? { deadline: true } : { stopped: true };
    if (foreground === 'stopped') return { stopped: true };
    if (foreground.kind === 'stopped') {
      return foreground.reason === 'cancelled' ? { stopped: true } : { failure: new ServiceError('timed_out') };
    }
    if (foreground.kind === 'handoff') return { background: 'handoff', running, task };
    if (foreground.kind === 'ready') throw new ServiceError('internal-error', 500);
    batch.unpublished.delete(task);
    return foreground.outcome;
  } finally {
    signal.removeEventListener('abort', onStop);
  }
}

/** Identity facts of one host call, plus where that conversation sits.

    configurationKey, generation and parentConversationId are read from the
    owning conversation record. They are not persisted and do not replace
    the current authorization decision. */
type ExecutionContext = ToolContext & {
  configurationKey: string | null;
  generation: number;
  parentConversationId: string | null;
};

/** The conversation record that owns this chain: the main record, or the one named by conversationId. */
function owningConversation(chain: ToolChain): Record<string, unknown> | undefined {
  if (chain.conversationId === undefined) {
    const value = chain.records.get(CONVERSATION_KEY);
    return isJsonObject(value) ? value : undefined;
  }
  for (const [key, value] of chain.records) {
    if (key !== CONVERSATION_KEY && !key.startsWith('conversation:')) continue;
    if (isJsonObject(value) && value.conversationId === chain.conversationId) return value;
  }
  return undefined;
}

/** One call's execution context. A root has generation 0 and no parent; a child uses its record.

    A frozen submitter also gets a non-enumerable dispatch recheck. It does
    not authorize again: the same prepared value already passed, and the
    callback only reports whether that dispatch is still open. */
function toolContext(chain: ToolChain, signal: AbortSignal, deadlineMark: DeadlineMark | undefined, entry: ToolCallEntry): ExecutionContext {
  const conversation = owningConversation(chain);
  const parent = conversation !== undefined && isJsonObject(conversation.parent) ? conversation.parent : undefined;
  const named = conversation?.configuration;
  const configurationKey = typeof named === 'string' ? named : typeof conversation?.target === 'string' ? conversation.target : null;
  const context: ExecutionContext = {
    callRef: entry.callRef,
    name: entry.name,
    requestId: chain.requestId,
    turnId: chain.turnId,
    configurationKey,
    generation: parent === undefined ? 0 : typeof conversation?.generation === 'number' ? conversation.generation : 0,
    parentConversationId: parent !== undefined && typeof parent.conversationId === 'string' ? parent.conversationId : null,
  };
  const attribution = chain.attribution;
  if (attribution === undefined) return context;
  const bound: ExecutionContext = { ...context, submitter: clone(attribution.submitter), sessionId: attribution.sessionId };
  Object.defineProperty(bound, recheckMcpDispatch, {
    enumerable: false,
    value: () => mcpDispatchStillOpen(chain, signal, deadlineMark),
  });
  return bound;
}

/** Whether the execute that just authorized this call may still leave the process.

    The boolean is all the adapter sees. A saved stop or a closed dispatch
    returns false and does not mark the deadline. Only this gate, after stop
    loses, sets `deadlineMark` when the original deadline is past. `qualify`
    can re-enter during that read; a later stop still wins because the caller
    checks the turn signal before the mark. A qualification error stays a
    closed boolean and does not set it. The mark exists only for an attributed
    call; a missing mark cannot report a deadline. */
function mcpDispatchStillOpen(chain: ToolChain, signal: AbortSignal, deadlineMark: DeadlineMark | undefined): boolean {
  if (signal.aborted || chain.dispatchOpen?.() === false) return false;
  if (markDeadline(chain, deadlineMark)) return false;
  try {
    chain.qualify?.();
  } catch {
    return false;
  }
  if (signal.aborted || chain.dispatchOpen?.() === false) return false;
  if (markDeadline(chain, deadlineMark)) return false;
  return true;
}

/** Record the original deadline on this call's mark. A host-thrown deadline is not this. */
function markDeadline(chain: ToolChain, deadlineMark: DeadlineMark | undefined): boolean {
  if (deadlineMark === undefined || !expired(chain.deadlineAt)) return false;
  deadlineMark.hit = true;
  return true;
}

/** One execute question. Ordinary host tools with a frozen submitter get their own clones.

    Coordination, end, and evidence reads keep the original object. The clone is
    what the authorization callback may change; the prepared value that runs
    stays the caller's object. */
function executeAuthorization(chain: ToolChain, name: string, prepared: unknown, sources: readonly string[], hostTool: boolean): ToolAction {
  const attribution = hostTool ? chain.attribution : undefined;
  if (attribution === undefined) return { action: 'execute', tool: { name, arguments: prepared }, sources };
  return {
    action: 'execute',
    tool: { name, arguments: clone(prepared) },
    sources,
    submitter: clone(attribution.submitter),
    sessionId: attribution.sessionId,
  };
}

/** The pending work of one call: a system tool runs internally, others call the host. */
function executionWork(chain: ToolChain, signal: AbortSignal, deadlineMark: DeadlineMark | undefined, definition: ToolDefinition, entry: ToolCallEntry, prepared: unknown, producer?: ArtifactOwner, task?: Pick<ToolContext, 'signal' | 'expiresAt' | 'reportProgress' | 'ready'>): Promise<unknown> {
  const context = toolContext(chain, signal, deadlineMark, entry);
  if (task !== undefined) Object.assign(context, task);
  const release = chain.trackTool(entry.callRef);
  try {
    let work: unknown;
    if (definition.system === 'read-artifact') work = readArtifactCall(chain, prepared, producer);
    else if (definition.system === 'recall') work = recallCall(chain, signal, entry, prepared);
    else if (definition.system === 'search') work = searchCall(chain, prepared);
    else if (definition.system === 'skill-search') work = skillSearchCall(chain, prepared);
    else if (definition.system === 'skill-load') work = skillLoadCall(chain, prepared);
    else {
      if (definition.system !== undefined) throw new ServiceError('internal-error', 500);
      work = definition.execute(prepared, context);
    }
    // The driver can abandon its race while a host ignores abort. Only the
    // actual work's settlement releases liveness; settledExecution consumes it.
    return Promise.resolve(work).finally(release);
  } catch (error) {
    release();
    throw error;
  }
}

/** Resolve the work to a value or a failure; never reject. */
async function settledExecution(work: Promise<unknown>): Promise<ExecutionResult> {
  try {
    return { value: await work };
  } catch (failure) {
    return { failure };
  }
}

/** A promise that resolves when the turn's stop signal fires. */
function stopSignal(signal: AbortSignal): Promise<'stopped'> {
  if (signal.aborted) return Promise.resolve('stopped');
  const { promise, resolve } = Promise.withResolvers<'stopped'>();
  signal.addEventListener('abort', () => resolve('stopped'), { once: true });
  return promise;
}

/** The internal body of one read_artifact call.

    The batch already resolved the reference against the current path's own
    material and authorized both the read_artifact operation and the producing
    call; what remains is the one complete, bounded JSON page of that target. */
/** The internal body of one system recall call. Identity is the frozen declaration, not the name. */
function recallCall(chain: ToolChain, signal: AbortSignal, entry: ToolCallEntry, prepared: unknown): Promise<RecallOutcome> | RecallOutcome {
  const answer = chain.answer;
  if (answer === undefined || chain.recall === undefined) throw new ServiceError('internal-error', 500);
  return chain.recall({
    callRef: entry.callRef,
    prepared,
    answerRef: answer.requestRef,
    answer: answer.record,
    signal,
    deadlineAt: chain.deadlineAt,
    turnId: chain.turnId,
    requestId: chain.requestId,
    conversationId: chain.conversationId,
    qualify: chain.qualify,
    dispatchOpen: chain.dispatchOpen,
  });
}

/** The directory receipt `searchCall` returns. Anything else is an internal fault. */
function searchReceipt(value: unknown): { content: string; sources: readonly string[] } | undefined {
  if (!isJsonObject(value) || typeof value.content !== 'string' || !Array.isArray(value.sources)) return undefined;
  const sources: string[] = [];
  for (const source of value.sources) {
    if (typeof source !== 'string') return undefined;
    sources.push(source);
  }
  return { content: value.content, sources };
}

/** One published snapshot of the frozen ceiling. Item denial drops that item; an unknown decision fails the whole search.

    The operation `read` already passed before this runs. A denial or an
    unknown answer while the receipt is being committed fails the whole
    search; it does not drop that entry and save a smaller hit. */
function searchCall(chain: ToolChain, prepared: unknown): { content: string; sources: readonly string[] } {
  const answer = chain.answer;
  if (answer === undefined || !declaresSystemSearch(answer.record.tools)) throw new ServiceError('internal-error', 500);
  const ceiling = answer.record.discoverableTools ?? [];
  const published = chain.registry;
  const catalog: DirectoryEntry[] = [];
  for (const name of ceiling) {
    const tool = published.get(name);
    if (tool === undefined || tool.system !== undefined) continue;
    catalog.push({ name: tool.name, description: tool.description, sources: directorySources(tool) });
  }
  const readEntry = (entry: DirectoryEntry): boolean | null => chain.authorize({
    action: 'read',
    tool: { name: entry.name, arguments: { name: entry.name } },
    sources: entry.sources,
  });
  const visible: DirectoryEntry[] = [];
  for (const entry of catalog) {
    const decision = readEntry(entry);
    if (decision === null) throw new ServiceError('authorization-unavailable', 503);
    if (decision === true) visible.push(entry);
  }
  const ranked = rankDirectory(queryOf(prepared), visible);
  const receipt = directoryReceipt(ranked);
  const operation = chain.authorize({ action: 'read', tool: { name: SEARCH_TOOL.name, arguments: prepared }, sources: [] });
  if (operation !== true) throw new ServiceError(operation === false ? 'forbidden' : 'authorization-unavailable', operation === false ? 403 : 503);
  const sources: string[] = [];
  for (const entry of receipt.delivered) {
    const decision = readEntry(entry);
    if (decision !== true) throw new ServiceError(decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503);
    for (const source of entry.sources) {
      if (!sources.includes(source)) sources.push(source);
    }
  }
  return { content: receipt.content, sources };
}

/** Declared sources plus the catalog this answer already disclosed.

    Skill search and load record the ids they actually deliver, not the whole listing. */
function frozenCallMaterial(chain: ToolChain, definition: ToolDefinition): readonly string[] {
  if (definition.system === 'skill-search' || definition.system === 'skill-load') return definition.sources;
  const merged = [...definition.sources];
  for (const source of chain.answer?.record.catalogSkills ?? []) {
    if (!merged.includes(source)) merged.push(source);
  }
  return merged;
}

/** Pair one system skill call. A known refusal fails that call; an unknown read blocks the turn. */
function finishSkill(chain: ToolChain, draft: Draft, entry: ToolCallEntry, definition: ToolDefinition, prepared: unknown, outcome: ExecutionResult, sources: readonly string[]): CallFlow {
  if ('failure' in outcome) {
    const failure = outcome.failure;
    if (failure instanceof ServiceError && failure.code === 'authorization-unavailable') {
      failCall(chain, draft, entry, callBase(chain, entry, prepared, sources), 'authorization-unavailable', failure);
      return 'blocked';
    }
    if (failure instanceof ServiceError && (failure.code === 'forbidden' || failure.code === 'invalid-arguments' || failure.code === 'skill-catalog-budget' || failure.code === 'skill-too-large')) {
      const delivered = failure.code === 'skill-too-large' && isJsonObject(prepared) && typeof prepared.id === 'string' ? [`skill:${prepared.id}`] : sources;
      failCall(chain, draft, entry, callBase(chain, entry, prepared, delivered), failure.code, failure);
      return 'next';
    }
  } else if ('value' in outcome) {
    if (definition.system === 'skill-search') {
      const receipt = skillSearchReceipt(outcome.value);
      if (receipt === undefined) throw new ServiceError('internal-error', 500);
      completeSkillSearch(chain, draft, entry, prepared, receipt);
      return 'next';
    }
    const receipt = skillLoadReceipt(outcome.value);
    if (receipt === undefined) throw new ServiceError('internal-error', 500);
    completeSkillLoad(chain, draft, entry, prepared, receipt);
    return 'next';
  }
  complete(chain, draft, entry, definition, prepared, outcome, sources);
  return 'next';
}

function skillSearchReceipt(value: unknown): { content: string; sources: readonly string[]; hits: readonly { id: string; description: string; whenToUse: string }[] } | undefined {
  if (!isJsonObject(value) || typeof value.content !== 'string' || !Array.isArray(value.sources) || !Array.isArray(value.hits)) return undefined;
  const sources: string[] = [];
  for (const source of value.sources) {
    if (typeof source !== 'string') return undefined;
    sources.push(source);
  }
  const hits: { id: string; description: string; whenToUse: string }[] = [];
  for (const hit of value.hits) {
    if (!isJsonObject(hit) || typeof hit.id !== 'string' || typeof hit.description !== 'string' || typeof hit.whenToUse !== 'string') return undefined;
    hits.push({ id: hit.id, description: hit.description, whenToUse: hit.whenToUse });
  }
  return { content: value.content, sources, hits };
}

function skillLoadReceipt(value: unknown): { content: string; sources: readonly string[] } | undefined {
  if (!isJsonObject(value) || typeof value.content !== 'string' || !Array.isArray(value.sources)) return undefined;
  const sources: string[] = [];
  for (const source of value.sources) {
    if (typeof source !== 'string') return undefined;
    sources.push(source);
  }
  return { content: value.content, sources };
}

function skillRead(chain: ToolChain, id: string): boolean | null {
  const read = chain.readSources;
  if (read === undefined) throw new ServiceError('internal-error', 500);
  return read([`skill:${id}`]);
}

function skillSearchCall(chain: ToolChain, prepared: unknown): { content: string; sources: readonly string[]; hits: readonly { id: string; description: string; whenToUse: string }[] } {
  const disclosure = chain.answer?.record.skillDisclosure;
  if (disclosure === undefined || disclosure.mode !== 'search') throw new ServiceError('internal-error', 500);
  return skillSearch(disclosure, prepared, id => skillRead(chain, id));
}

function skillLoadCall(chain: ToolChain, prepared: unknown): { content: string; sources: readonly string[] } {
  const disclosure = chain.answer?.record.skillDisclosure;
  if (disclosure === undefined) throw new ServiceError('internal-error', 500);
  const journal = `${dirname(chain.artifactsDir)}.jsonl`;
  return skillLoad(disclosure, prepared, id => loadSnapshot(journal).bodies[id], id => skillRead(chain, id));
}

function completeSkillSearch(chain: ToolChain, draft: Draft, entry: ToolCallEntry, prepared: unknown, receipt: { content: string; sources: readonly string[]; hits: readonly { id: string; description: string; whenToUse: string }[] }): void {
  if (Buffer.byteLength(receipt.content, 'utf8') > 8192) throw new ServiceError('internal-error', 500);
  let value: unknown;
  try { value = JSON.parse(receipt.content); } catch { throw new ServiceError('internal-error', 500); }
  const base = callBase(chain, entry, prepared, receipt.sources);
  chain.qualify?.();
  if (chain.dispatchOpen?.() === false) { closeStopped(chain, draft, entry, prepared, receipt.sources); return; }
  appendTerminal(chain, draft, entry, { ...base, status: 'succeeded', evidence: { value }, skillHits: receipt.hits.map(hit => ({ ...hit })) }, receipt.content, false);
}

function completeSkillLoad(chain: ToolChain, draft: Draft, entry: ToolCallEntry, prepared: unknown, receipt: { content: string; sources: readonly string[] }): void {
  if (Buffer.byteLength(receipt.content, 'utf8') > 8192) throw new ServiceError('internal-error', 500);
  let value: unknown;
  try { value = JSON.parse(receipt.content); } catch { throw new ServiceError('internal-error', 500); }
  const base = callBase(chain, entry, prepared, receipt.sources);
  chain.qualify?.();
  if (chain.dispatchOpen?.() === false) { closeStopped(chain, draft, entry, prepared, receipt.sources); return; }
  appendTerminal(chain, draft, entry, { ...base, status: 'succeeded', evidence: { value } }, receipt.content, false);
}

function queryOf(prepared: unknown): string {
  if (!isJsonObject(prepared) || typeof prepared.query !== 'string') throw new ServiceError('internal-error', 500);
  return prepared.query;
}

function readArtifactCall(chain: ToolChain, prepared: unknown, producer: ArtifactOwner | undefined): EncodedArtifactPage {
  if (producer === undefined) throw new ServiceError('internal-error', 500);
  const read = prepared as { artifactRef: string; offset: number; limit: number };
  return readArtifactPage(chain.artifactsDir, read.artifactRef, read.offset, read.limit, producer.continuation);
}

/** Use the dispatch's frozen record. The running task owns any later result. */
function stageBackground(chain: ToolChain, draft: Draft, entry: ToolCallEntry, outcome: BackgroundResult): StagedHandoff | undefined {
  if (outcome.background === 'capacity') {
    const code = 'background-capacity';
    const identity = { ...outcome.running, dispatchStarted: false };
    stageDiagnosed(chain, draft, entry, identity, 'not-executed', code, () => callError(code, 'background task capacity is full', undefined));
    return undefined;
  }
  const content = JSON.stringify({
    status: 'backgrounded', taskId: entry.callRef,
    use: 'background_task: status/cancel(taskId), wait(taskIds)',
  });
  const record = { ...outcome.running, status: 'backgrounded' } as CallRecord;
  const receipt = receiptChange(chain, draft, entry, content, false);
  draft.changes.push(callChange(record), receipt);
  return { callRef: entry.callRef, receiptId: receipt.id, task: outcome.task };
}

/** A stopped owner can decline an append. Publish only after both facts are adopted. */
function publishBackground(chain: ToolChain, batch: Batch, handoff: StagedHandoff): void {
  const { callRef, receiptId, task } = handoff;
  const record = chain.records.get(`call:${callRef}`);
  const receipt = chain.records.get(receiptId);
  const committed = isJsonObject(record) && record.status === 'backgrounded' && isToolReceipt({ id: receiptId, value: receipt }, callRef);
  if (!committed || !task.publish()) task.abandon();
  batch.background?.unpublished.delete(task);
}

/** Stage material under the control call's identity, with the original tool's display for a claimed result. */
function stageControlReceipt(chain: ToolChain, draft: Draft, entry: ToolCallEntry, definition: ToolDefinition, running: Record<string, unknown>, outcome: Pick<BackgroundControlOutcome, 'value' | 'sources' | 'format'> & { originRefs?: readonly string[] }): Change {
  const value = jsonCopy(outcome.value);
  const evidence = storeEvidence(value, chain.artifactsDir);
  const projection = { ...definition, toModel: outcome.format };
  let projected;
  try {
    projected = projectedContent(projection, evidence, value, chain.artifactsDir, chain.qualify, {
      callRef: entry.callRef,
      sessionId: () => committedSessionId(chain),
    });
  } catch {
    // A host formatter may put the result into a thrown diagnostic.
    throw new ServiceError('invalid-projection');
  }
  const record = {
    ...running,
    status: 'succeeded',
    sources: [...outcome.sources],
    evidence,
    ...(outcome.originRefs === undefined ? {} : { backgroundOriginRefs: [...outcome.originRefs] }),
    ...(projected.continuation === undefined ? {} : { continuation: projected.continuation }),
  };
  return appendTerminal(chain, draft, entry, record, projected.content, false);
}

/** Store one finished call: evidence first, then the bounded projection. */
function complete(chain: ToolChain, draft: Draft, entry: ToolCallEntry, definition: ToolDefinition, prepared: unknown, outcome: ExecutionResult, sources?: readonly string[], producer?: ArtifactOwner): void {
  if (chain.dispatchOpen?.() === false) { closeStopped(chain, draft, entry, prepared, sources); return; }
  const base = callBase(chain, entry, prepared, sources);
  if ('failure' in outcome) {
    failCall(chain, draft, entry, base, 'tool-error', outcome.failure);
    return;
  }
  if (definition.system === 'read-artifact') {
    completeReadArtifact(chain, draft, entry, prepared, base, outcome.value as EncodedArtifactPage, sources, producer);
    return;
  }
  if (definition.system === 'recall') {
    completeRecall(chain, draft, entry, prepared, base, outcome.value as RecallOutcome, sources);
    return;
  }
  let evidence: CallEvidence;
  let value = outcome.value;
  try {
    // Workflow host values may run toJSON. Materialize before the final
    // eligibility check, then evidence I/O only consumes the pure value.
    // A plain clone would spell NaN / ±Infinity as null and this write would
    // persist that stand-in; jsonCopy refuses them as invalid-tool-result.
    if (chain.qualify !== undefined || draft.commitScheduled !== undefined) {
      value = jsonCopy(value);
      chain.qualify?.();
    }
    evidence = storeEvidence(value, chain.artifactsDir);
  } catch (error) {
    failCall(chain, draft, entry, base, 'invalid-evidence', error);
    return;
  }
  try {
    // One display string. A suffix publishes its producer link on the same
    // record as the receipt; a text that fits adds nothing.
    const projected = projectedContent(definition, evidence, value, chain.artifactsDir, chain.qualify, {
      callRef: entry.callRef,
      sessionId: () => committedSessionId(chain),
    });
    if (chain.dispatchOpen?.() === false) { closeStopped(chain, draft, entry, prepared, sources); return; }
    const record = {
      ...base,
      status: 'succeeded',
      evidence,
      ...(projected.continuation === undefined ? {} : { continuation: projected.continuation }),
    };
    appendTerminal(chain, draft, entry, record, projected.content, false);
  } catch (error) {
    failCall(chain, draft, entry, { ...base, evidence }, 'invalid-projection', error);
  }
}

/** Persist one successful read_artifact page directly, with inline evidence and producer link.

    The encoded JSON is already complete and bounded to 8192 UTF-8 bytes, so it
    bypasses generic projection, never truncates, never writes a page artifact,
    and never publishes a continuation link. */
function completeReadArtifact(
  chain: ToolChain,
  draft: Draft,
  entry: ToolCallEntry,
  prepared: unknown,
  base: Record<string, unknown>,
  encoded: EncodedArtifactPage,
  sources: readonly string[] | undefined,
  producer: ArtifactOwner | undefined,
): void {
  if (producer === undefined) throw new ServiceError('internal-error', 500);
  chain.qualify?.();
  if (chain.dispatchOpen?.() === false) { closeStopped(chain, draft, entry, prepared, sources); return; }
  const record = {
    ...base,
    status: 'succeeded',
    evidence: { value: encoded.page },
    producerCallRef: producer.callRef,
  };
  appendTerminal(chain, draft, entry, record, encoded.content, false);
}

/** Persist one successful search receipt. Its JSON is already complete and at most 2048 bytes.

    The call keeps the delivered entries' read sources. A later loss refuses the
    whole delivery; this write does not shrink a closed hit into an empty search. */
function completeSearch(chain: ToolChain, draft: Draft, entry: ToolCallEntry, prepared: unknown, receipt: { content: string; sources: readonly string[] }): void {
  if (Buffer.byteLength(receipt.content, 'utf8') > SEARCH_RECEIPT_BYTES) throw new ServiceError('internal-error', 500);
  let value: unknown;
  try { value = JSON.parse(receipt.content); } catch { throw new ServiceError('internal-error', 500); }
  const base = callBase(chain, entry, prepared, receipt.sources);
  chain.qualify?.();
  if (chain.dispatchOpen?.() === false) { closeStopped(chain, draft, entry, prepared, receipt.sources); return; }
  const requestRef = chain.answer?.requestRef;
  if (requestRef === undefined) throw new ServiceError('internal-error', 500);
  const discovery = searchDiscovery(requestRef, receipt.content, chain.registry);
  appendTerminal(chain, draft, entry, { ...base, status: 'succeeded', evidence: { value }, discovery }, receipt.content, false);
}

/** Persist one successful recall receipt. Its JSON is already complete and at most 4096 bytes. */
function completeRecall(chain: ToolChain, draft: Draft, entry: ToolCallEntry, prepared: unknown, base: Record<string, unknown>, outcome: RecallOutcome, sources: readonly string[] | undefined): void {
  const content = typeof outcome === 'string' ? outcome : outcome.content;
  const recallRequestRef = typeof outcome === 'string' ? undefined : outcome.recallRequestRef;
  if (Buffer.byteLength(content, 'utf8') > 4096) throw new ServiceError('context-budget');
  let value: unknown;
  try { value = JSON.parse(content); } catch { throw new ServiceError('internal-error', 500); }
  chain.qualify?.();
  if (chain.dispatchOpen?.() === false) { closeStopped(chain, draft, entry, prepared, sources); return; }
  appendTerminal(chain, draft, entry, {
    ...base,
    status: 'succeeded',
    evidence: { value },
    ...(recallRequestRef === undefined ? {} : { recallRequestRef }),
  }, content, false);
}

/** The session id baked into a continuation locator. A journal without one is damaged. */
function committedSessionId(chain: ToolChain): string {
  const saved = chain.records.get('session');
  if (!isJsonObject(saved) || typeof saved.sessionId !== 'string' || saved.sessionId.length === 0) {
    throw new ServiceError('corrupt-session', 503);
  }
  return saved.sessionId;
}

/** An accepted call whose arguments could not be interpreted is a failure.

    The call was admitted and the SDK tried to parse or validate it. That is
    not an unattempted call: `not-executed` stays with batch rejection, a
    sibling this batch never reached, and a stop that closed the call first. */
function failArguments(chain: ToolChain, draft: Draft, entry: ToolCallEntry, failure: unknown): void {
  failCall(chain, draft, entry, callBase(chain, entry, null), 'invalid-arguments', failure);
}

/** Append one failed call, keeping any evidence already stored.

    Building the record is not allowed to discard the draft. The full
    diagnosis is staged first; a throw keeps the code that was already read
    and drops the message and details; a second throw stores
    {@link SAFE_CODE}. The journal ladder still runs when this payload is
    committed. */
function failCall(chain: ToolChain, draft: Draft, entry: ToolCallEntry, base: Record<string, unknown>, code: string, failure: unknown): void {
  stageDiagnosed(chain, draft, entry, base, 'failed', code, () => {
    const finalCode = failure instanceof ServiceError ? failure.code : code;
    return callError(finalCode, messageOf(failure), detailsOf(failure));
  });
}

/** Close the call the stop signal abandoned, so the history stays pairable.

    The call was dispatched, so its external outcome is unknown rather than
    absent: it closes as failed with `result-unknown`, the conservative cause
    for an action that started but never confirmed a result. Its prepared
    snapshot persists, because parsing already produced that fact before the
    dispatch. */
function closeStopped(chain: ToolChain, draft: Draft, entry: ToolCallEntry, prepared: unknown, sources?: readonly string[]): void {
  failCall(chain, draft, entry, callBase(chain, entry, prepared, sources), 'result-unknown', ABANDONED);
}

/** One standalone end call: validate its arguments, then hand the candidate to the owner. */
async function endBatch(chain: ToolChain, signal: AbortSignal, batch: Batch, used: number, raw = batch.entries[0].arguments): Promise<BatchOutcome> {
  const entry = batch.entries[0];
  const draft = batch.draft;
  const definition = chain.definitions.get('end');
  if (definition === undefined) throw new ServiceError('internal-error', 500);
  if (oversizedRaw(entry.arguments)) {
    refuse(chain, draft, entry, 'tool-arguments-too-large', TOO_LARGE);
    return closedEnd(chain, draft, used);
  }
  let prepared: unknown;
  try {
    prepared = prepare(definition, raw);
  } catch (error) {
    failCall(chain, draft, entry, callBase(chain, entry, null), 'invalid-arguments', error);
    return closedEnd(chain, draft, used);
  }
  if (oversizedPrepared(prepared)) {
    refuse(chain, draft, entry, 'tool-arguments-too-large', TOO_LARGE);
    return closedEnd(chain, draft, used);
  }
  const decision = chain.authorize({ action: 'execute', tool: { name: definition.name, arguments: prepared }, sources: definition.sources });
  if (decision === null) {
    // The whole turn blocks; the undecided end call still pairs as not-executed.
    refuse(chain, draft, entry, 'authorization-unavailable', 'execution undecided', prepared);
    return exitEarly(chain, batch, 0, 'blocked', used, true);
  }
  if (decision === false) {
    refuse(chain, draft, entry, 'forbidden', 'execution denied', prepared);
    return closedEnd(chain, draft, used);
  }
  if (signal.aborted || chain.dispatchOpen?.() === false) {
    refuse(chain, draft, entry, 'cancelled', 'the batch was stopped before this call ran', prepared);
    return exitEarly(chain, batch, 0, 'stopped', used, true);
  }
  const release = chain.trackTool(entry.callRef);
  try {
    return await completeEnd(chain, batch, prepared, prepared, used);
  } finally {
    release();
  }
}

/** Commit one end call that did not complete and keep the loop running.

    The receipt is already paired, so the model can correct the candidate
    inside its original budget instead of leaving the history unpairable. */
function closedEnd(chain: ToolChain, draft: Draft, used: number): BatchOutcome {
  commitDraft(chain, draft);
  return { done: false, used };
}

/** Save one authorized end candidate and complete the turn through its owner. */
async function completeEnd(chain: ToolChain, batch: Batch, prepared: unknown, candidate: unknown, used: number): Promise<BatchOutcome> {
  chain.qualify?.();
  const entry = batch.entries[0];
  const draft = batch.draft;
  if (chain.qualify !== undefined) {
    try {
      // Same materialization as a host result: non-finite numbers fail the
      // call instead of being cloned into null and then stored.
      candidate = jsonCopy(candidate);
    } catch (error) {
      if (!(error instanceof ServiceError)) throw error;
      failCall(chain, draft, entry, callBase(chain, entry, prepared), 'invalid-evidence', error);
      return closedEnd(chain, draft, used);
    }
  }
  chain.qualify?.();
  let evidence: CallEvidence;
  try {
    evidence = storeEvidence(candidate, chain.artifactsDir);
  } catch (error) {
    failCall(chain, draft, entry, callBase(chain, entry, prepared), 'invalid-evidence', error);
    return closedEnd(chain, draft, used);
  }
  // The validated candidate is the call's evidence, so a workflow fact read
  // finds the same structured value it would for any other tool result.
  const record = { ...callBase(chain, entry, prepared), status: 'succeeded', evidence };
  appendTerminal(chain, draft, entry, record, boundedText(JSON.stringify(candidate)), false);
  if (chain.completeEnd !== undefined) {
    return { done: (await chain.completeEnd(candidate, draft.changes)) !== false, used };
  }
  chain.commit(draft.changes);
  draft.changes = [];
  if (chain.readyToFinish !== undefined && !(await chain.readyToFinish())) {
    // An accepted message defers the candidate: the receipt stays paired
    // and the next model round, not the completion, judges it.
    return { done: false, used };
  }
  return { done: chain.settle({ status: 'completed', output: candidate }) !== false, used };
}

/** The shared identity fields of one call record.

    The raw string and the prepared snapshot each persist inline, or as the
    marker of the content-addressed artifact holding their only full copy.
    `sources` is the material set this dispatch froze; a record written before
    the field existed keeps its original shape and is resolved through the
    session's saved declaration instead. */
function callBase(chain: ToolChain, entry: ToolCallEntry, prepared: unknown, sources?: readonly string[]): Record<string, unknown> {
  chain.qualify?.();
  const snapshot = chain.qualify === undefined || prepared === null ? prepared : clone(prepared);
  chain.qualify?.();
  return {
    callRef: entry.callRef,
    name: entry.name,
    rawArguments: referenceArguments(entry.arguments, chain.artifactsDir),
    prepared: snapshot === null ? null : referencePrepared(snapshot, chain.artifactsDir),
    ...(sources === undefined ? {} : { sources: [...sources] }),
    turnId: chain.turnId,
    requestId: chain.requestId,
  };
}

/** Append one refused (never dispatched) call and its error receipt.

    `prepared` is the parse snapshot when the refusal happened after parsing —
    a denial, an undecided authorization, or an oversized prepared value — so
    the record keeps the fact that was already produced; a refusal before the
    call was attempted (an unknown tool, invalid-batch, oversized raw) has
    none. Argument interpretation uses `failArguments`, not this path. */
function refuse(chain: ToolChain, draft: Draft, entry: ToolCallEntry, code: string, message: string, prepared: unknown = null, details?: unknown): void {
  let identity: Record<string, unknown>;
  try {
    identity = callBase(chain, entry, prepared);
  } catch {
    // The snapshot is part of the evidence, not of the call's identity. A
    // throw while copying it must not drop the refusal or a sibling already
    // staged in this draft.
    identity = {
      callRef: entry.callRef,
      name: entry.name,
      rawArguments: entry.arguments,
      prepared: null,
      turnId: chain.turnId,
      requestId: chain.requestId,
    };
  }
  stageDiagnosed(chain, draft, entry, identity, 'not-executed', code, () => callError(code, message, details));
}

/** Stage one failure with its diagnosis, then without it, then with the safe code.

    The first attempt keeps the code, message and details `diagnose` built.
    A throw after that code was read retries with `{code}` only. A throw that
    prevents even that read uses `fallback`. Neither attempt commits; a journal
    rejection of the staged line stays on {@link commitClosing}. */
function stageDiagnosed(
  chain: ToolChain,
  draft: Draft,
  entry: ToolCallEntry,
  identity: Record<string, unknown>,
  status: 'failed' | 'not-executed',
  fallback: string,
  diagnose: () => { code: string; message?: string; details?: Record<string, unknown> },
): void {
  let kept = fallback;
  try {
    const error = diagnose();
    kept = error.code;
    const record = { ...identity, status, error } as CallRecord;
    appendTerminal(chain, draft, entry, record, receiptText(error.code, error.message, error.details), true);
  } catch {
    stageCodeOnly(chain, draft, entry, identity, status, kept);
  }
}

/** Stage `{code}` only, then {@link SAFE_CODE} if that record cannot be built. */
function stageCodeOnly(chain: ToolChain, draft: Draft, entry: ToolCallEntry, identity: Record<string, unknown>, status: 'failed' | 'not-executed', code: string): void {
  const kept = persistedCode(code);
  try {
    const record = { ...identity, status, error: { code: kept } } as CallRecord;
    appendTerminal(chain, draft, entry, record, errorContent(kept, kept), true);
  } catch {
    const record = { ...identity, status, error: { code: SAFE_CODE } } as CallRecord;
    appendTerminal(chain, draft, entry, record, errorContent(SAFE_CODE, SAFE_CODE), true);
  }
}

/** Append one terminal call record and its paired receipt to the batch. */
function appendTerminal(chain: ToolChain, draft: Draft, entry: ToolCallEntry, record: Record<string, unknown>, content: string, isError: boolean): Change {
  const receipt = receiptChange(chain, draft, entry, content, isError);
  const identity = draft.schedules?.get(entry.callRef);
  if (identity !== undefined) {
    const terminalOrder = Math.max(draft.terminalOrder ?? 1, nextScheduleTerminalOrder(chain.records, chain.turnId));
    record = { ...record, schedule: { ...identity, content, terminalOrder } };
    draft.terminalOrder = terminalOrder + 1;
  }
  draft.changes.push(callChange(record as CallRecord), receipt);
  return receipt;
}

/** The receipt's timestamp. A throwing host clock does not fail the close.

    Deadline judgments read `deadlineAt` through their own `now()`. This stamp
    is not one of them, so a failure here only loses precision: the receipt
    keeps {@link PREVIEW_STAMP}, the same width as a real timestamp, and the
    call still pairs. */
function receiptStamp(): string {
  try {
    return now();
  } catch {
    return PREVIEW_STAMP;
  }
}

/** Build one receipt message change and advance the physical index. */
function receiptChange(chain: ToolChain, draft: Draft, entry: ToolCallEntry, content: string, isError: boolean): Change {
  const stamp = draft.commitScheduled === undefined ? receiptStamp() : PREVIEW_STAMP;
  const message = toolReceiptMessage(draft.index, entry.callRef, entry.name, content, isError, stamp, chain.requestId, chain.turnId);
  draft.index += 1;
  return messageChange(message, chain.conversationId);
}

/** A stable bounded message for any thrown value.

    `Error.message` and `toString` are host-controlled. Either one throwing, or
    a message that is not a string, must not escape the receipt: the running
    mark is already durable, and this function runs before that close is staged. */
function messageOf(error: unknown): string {
  try {
    const message = error instanceof Error ? error.message : String(error);
    if (typeof message === 'string') return message;
    return String(message);
  } catch {
    return UNREADABLE;
  }
}

/** A non-empty JSON object, or nothing when this failure has no diagnostic.

    `clone` would spell a non-finite number as `null` and would keep an unpaired
    surrogate. The terminal batch would then either store the stand-in or be
    rejected by the journal, leaving a call that already committed `running`
    without a receipt. This snapshot uses the journal replacer, so a value that
    becomes illegal only inside `toJSON` is dropped before the receipt is staged.
    A legal value keeps `clone`'s spelling, including dropped `undefined`.
    Enumerating the keys is part of that attempt: `ownKeys` throwing means the
    diagnostic cannot be stored, so it is omitted and the code and message stay. */
function savedDetails(details: unknown): Record<string, unknown> | undefined {
  try {
    if (!isJsonObject(details) || Object.keys(details).length === 0) return undefined;
    const spelled = JSON.stringify(details, persistableReplacer);
    if (spelled === undefined) return undefined;
    return JSON.parse(spelled) as Record<string, unknown>;
  } catch {
    return undefined;
  }
}

/** Details a caught failure already made public, if any.

    A throwing getter is the same as details that cannot be stored: the code
    and message of this failure stay, and the diagnostic is omitted. */
function detailsOf(error: unknown): unknown {
  try {
    if (error instanceof ServiceError || error instanceof ArgumentError) return error.details;
  } catch {
    return undefined;
  }
  return undefined;
}

/** The persisted error. An empty object is not stored as a diagnostic.

    A message the journal cannot store is omitted, and its details go with it.
    Illegal details are omitted on their own, without a `null` stand-in, while
    a persistable message stays. A code the journal cannot store is replaced
    with {@link SAFE_CODE}; every other code is kept. Dropping the diagnostic
    does not change which failure closed the call, except for that replacement. */
function callError(code: string, message: string, details: unknown): { code: string; message?: string; details?: Record<string, unknown> } {
  const safeCode = persistedCode(code);
  if (typeof message !== 'string' || !canPersist(message)) return { code: safeCode };
  const saved = savedDetails(details);
  return saved === undefined ? { code: safeCode, message } : { code: safeCode, message, details: saved };
}

/** Model text: JSON when the call has details, otherwise the original sentence.

    `message` is the sentence `callError` kept. When that sentence was dropped,
    the receipt repeats the code, so the model still sees which failure closed
    the call and neither field can carry a value the journal would reject. */
function receiptText(code: string, message: string | undefined, details: Record<string, unknown> | undefined): string {
  const sentence = message ?? code;
  if (details === undefined) return errorContent(code, sentence);
  return boundedText(JSON.stringify({ error: { code, message: sentence, details } }));
}

/** The carrier conversation id, when the record actually has one. */
function conversationIdOf(chain: ToolChain): string | undefined {
  const identifier = owningConversation(chain)?.conversationId;
  return typeof identifier === 'string' && identifier !== '' ? identifier : undefined;
}

/** Why this name is outside the frozen conversation tool face. */
function conversationTools(chain: ToolChain, entry: ToolCallEntry): Record<string, unknown> {
  const details: Record<string, unknown> = { constraint: 'conversation-tools', tool: entry.name, callRef: entry.callRef };
  const conversationId = conversationIdOf(chain);
  if (conversationId !== undefined) details.conversationId = conversationId;
  return details;
}

/** A source-read refusal naming the producer, never its body. */
function materialRead(chain: ToolChain, owner: ArtifactOwner): Record<string, unknown> | undefined {
  if (!isJsonObject(owner.record) || typeof owner.record.callRef !== 'string' || owner.record.callRef === '') return undefined;
  const details: Record<string, unknown> = {
    constraint: 'material-read', sourceTool: owner.name, sourceCallRef: owner.record.callRef,
  };
  const conversationId = conversationIdOf(chain);
  if (conversationId !== undefined) details.conversationId = conversationId;
  return details;
}

