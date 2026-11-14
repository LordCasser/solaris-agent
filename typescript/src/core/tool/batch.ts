/** Tool batches: serial by default, bounded ordinary groups when explicitly enabled.

    With a frozen maxConcurrentTools above one, the full declaration commits
    with undispatched markers, each ordinary group commits its prepared dispatch
    facts before any handler, and receipts commit in model order after all of
    that group's waits. Artifact and conversation calls remain serial barriers.
    The original replay-tier commit behavior below applies to the default path.

    Per call the chain is fixed: parse+schema first (over the raw value and
    again over the `parse` result), then an evidence read resolves its
    reference against the current path's own material. Ordinary execution is
    authorized with the prepared value it will run; an evidence read is
    authorized twice over the producer's sources — first the read_artifact
    operation with the reader's own read arguments, then the producing call's
    original prepared value — so the operation policy and the specific material
    are each re-decided without presenting the guessed reference as a resource.
    The saved stop is then re-read before dispatch. A call whose arguments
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
import type { ToolAccess, ToolContext, ToolDefinition } from '../../definitions/tool.js';
import { COORDINATION_TOOL_NAMES } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelToolCall } from '../../llm/types.js';
import { MAX_RECORD_BYTES, type Change } from '../../storage/journal.js';
import { canPersist, clone, isJsonObject, persistableReplacer } from '../../util/json.js';
import { callLater, expired, millisecondsUntil, now } from '../../util/time.js';
import type { ConversationMessage, ToolCallEntry } from '../conversation/conversation.js';
import { CONVERSATION_KEY, messageChange } from '../conversation/conversation.js';
import { PREVIEW_STAMP } from '../conversation/delegation/receipts.js';
import { COORDINATION_TOOLS } from '../conversation/delegation/specs.js';
import { terminalTurn, turnChange, type TurnOutcome, type TurnRecord } from '../conversation/turn.js';
import { ARGUMENTS_INLINE_BYTES, ArgumentError, oversizedPrepared, oversizedRaw, ownedRefs, prepare, referenceArguments, referencePrepared } from './arguments.js';
import { MAX_READ_BYTES, evidenceValue, jsonCopy, readArtifact, storeEvidence } from './evidence.js';
import type { ArtifactPage } from './evidence.js';
import { boundedText, errorContent, projectedContent } from './projection.js';
import { assistantToolCallsMessage, callChange, callsAlreadyClosed, newCallRef, toolReceiptMessage } from './records.js';
import type { CallEvidence, CallRecord, ToolBatchResponse } from './records.js';
import { BRANCH_PREFIX, CURRENT_KEY, NODE_PREFIX, POINT_PREFIX, type PointKind } from '../../records/timeline.js';
import { callSources, toolSources } from '../../records/readSources.js';
import { MODEL_CODE, TOOL_CODE } from '../execution/treeQuota.js';
import type { TreeAdmission } from '../execution/treeQuota.js';

/** Everything the batch runner needs from the owning turn and its session. */
export type ToolChain = {
  /** Actual work lifetime, independent of the driver's bounded wait. */
  trackTool(callRef: string): () => void;
  readonly definitions: ReadonlyMap<string, ToolDefinition>;
  readonly registry: ReadonlyMap<string, ToolDefinition>;
  readonly maxToolCalls?: number;
  /** One frozen channel limit; omission keeps the original serial path. */
  readonly maxConcurrentTools?: number;
  /** Original input deadline and live dispatch gate, used only by parallel batches. */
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
  /** Gate one completion candidate; false keeps the loop running. */
  readyToFinish?: () => Promise<boolean>;
  /** Validate one end candidate; absent keeps the tool's own object check. */
  endValidate?(prepared: unknown): unknown;
  /** This conversation's physical committed history for append allocation. */
  messages(): readonly ConversationMessage[];
  /** The current path's committed history for artifact ownership only. */
  artifactMessages(): readonly ConversationMessage[];
  /** Decide one dispatch or evidence read on the facts it actually carries. */
  authorize(action: ToolAction): boolean | null;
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
  /** Bytes of the journal line `recover()` would append after `pending` commits.

      The owner stages that line with the same closure constructors the
      recovery close uses, and does not write, advance a revision, or mutate
      session state. A chain with no session keeps the call-only estimate. */
  recoveryBytes?(pending: readonly Change[]): number;
};

/** The authorization fact of one tool action: what is used, and its material scope.

    Execute actions carry the prepared value they will run. A read is asked as
    two actions over the producing call's sources: the read_artifact operation
    keeps the reader's own read arguments, and the producer resource carries
    that call's original prepared value — so the operation policy and the
    specific material are each re-decided without presenting the reader's
    guessed reference as a producing resource. */
export type ToolAction = {
  action: 'execute' | 'read';
  tool: { name: string; arguments: unknown };
  sources: readonly string[];
};

/** One coordination system call, run inside its owning conversation. */
export type CoordinationChain = {
  run(entry: ToolCallEntry): Promise<CoordinationOutcome>;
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
  start?: () => void;
};

/** The driving decision after one batch: end the turn, or request the model again. */
export type BatchOutcome = { done: boolean; used: number };

/** What one call of the batch decided for the rest of it. */
type CallFlow = 'next' | 'blocked' | 'stopped';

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
type Batch = { draft: Draft; entries: ToolCallEntry[]; cleanup: ToolCleanup };
type Draft = { changes: Change[]; index: number; cleanup?: ToolCleanup };
type ExecutionResult = { value: unknown } | { failure: unknown };
type ExecutionOutcome = { stopped: true } | ExecutionResult;

/** The complete authorization action one dispatch presents to its owner. */
type Scope = ToolAction;

/** The receipt text of one refused oversized-argument call. */
const TOO_LARGE = 'arguments exceed the persisted bound';

/** Refusal text when the running mark could be stored but its recovery close could not. */
const UNPAIRABLE = 'the dispatch record cannot be paired';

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
function chainWithFace(chain: ToolChain, face: ReadonlyMap<string, ToolDefinition> | undefined): ToolChain {
  if (face === undefined) return chain;
  const pinned: ToolChain = { ...chain, definitions: face };
  const deadline = Object.getOwnPropertyDescriptor(chain, 'deadlineAt');
  if (deadline?.get !== undefined) Object.defineProperty(pinned, 'deadlineAt', deadline);
  return pinned;
}

export async function runToolBatch(chain: ToolChain, signal: AbortSignal, calls: readonly ModelToolCall[], used: number, response?: ToolBatchResponse, face?: ReadonlyMap<string, ToolDefinition>): Promise<BatchOutcome> {
  const pinned = chainWithFace(chain, face);
  const total = used + calls.length;
  pinned.qualify?.();
  const batch = begin(pinned, calls, response);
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
  if (reservesSharedQuota(pinned, calls)) {
    declareRunning(pinned, batch);
    flush(pinned, batch.draft);
  }
  pinned.qualify?.();
  try {
    return await driveBatch(pinned, signal, calls, batch, total);
  } finally {
    if (pinned.dispatchOpen?.() === false) pinned.cleanup?.(batch.cleanup);
  }
}

async function driveBatch(chain: ToolChain, signal: AbortSignal, calls: readonly ModelToolCall[], batch: Batch, total: number): Promise<BatchOutcome> {
  if (calls.length > 1 && calls.some(call => call.name === 'end')) {
    for (const entry of batch.entries) refuse(chain, batch.draft, entry, 'invalid-batch', 'end must be called alone');
    flush(chain, batch.draft);
    return { done: false, used: total };
  }
  if (batch.entries.length === 1 && batch.entries[0].name === 'end') return await endBatch(chain, signal, batch, total);
  if ((chain.maxConcurrentTools ?? 1) > 1) {
    try {
      return await runParallelBatch(chain, signal, batch, total);
    } catch (error) {
      // A rejected group append can leave a durable declaration behind. Pair
      // those open positions before the original owner settles the failure;
      // a faulted journal still leaves its original recovery checkpoint.
      try {
        closeFailedParallel(chain, batch.entries, error);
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
    const flow = await runOne(chain, signal, batch.draft, entry, batch.entries);
    if (flow !== 'next') return exitEarly(chain, batch, at, flow, total, true);
  }
  commitDraft(chain, batch.draft);
  return { done: false, used: total };
}

type PreparedCall = {
  entry: ToolCallEntry;
  definition?: ToolDefinition;
  prepared?: unknown;
  refusal?: { code: string; message: string; prepared?: unknown; details?: Record<string, unknown> };
  /** The call was accepted and argument interpretation failed. That is `failed`, not a refusal. */
  argumentFailure?: unknown;
};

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
    if (entry.name === 'read_artifact' || COORDINATION_TOOL_NAMES.includes(entry.name)) {
      const flow = await runOne(chain, signal, batch.draft, entry, entries, true);
      const stopped = parallelStop(chain, signal);
      if (stopped !== null) {
        batch.draft = { changes: [], index: chain.messages().length };
        return closeParallel(chain, batch, at, stopped, used);
      }
      if (flow !== 'next') return exitEarly(chain, batch, at, flow, used);
      flush(chain, batch.draft);
      at += 1;
      continue;
    }
    let end = at;
    while (end < entries.length && end - at < limit && entries[end].name !== 'read_artifact' && !COORDINATION_TOOL_NAMES.includes(entries[end].name)) end += 1;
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
        entry: item.entry, prepared: item.prepared, sources: item.definition?.sources, parallel: true,
      })));
      if (budget === 'refuse') {
        for (const item of dispatch) item.refusal = { code: 'record-too-large', message: UNPAIRABLE, prepared: item.prepared };
        runnable = [];
      } else {
        chain.commit(dispatch.map(item => callChange({ ...callBase(chain, item.entry, item.prepared, item.definition?.sources), status: 'running', dispatchStarted: true } as CallRecord)));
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
        results.set(item.entry.callRef, executeCall(chain, runningSignal, item.definition as ToolDefinition, item.entry, item.prepared, batch.cleanup));
      }
      const finished = await Promise.all([...results].map(async ([ref, result]) => [ref, await result] as const));
      const outcomeByRef = new Map(finished);
      const stoppedAfter = parallelStop(chain, signal, controller.signal);
      // `runnable` is the subset actually marked running. A group refused by
      // the pairing budget has an empty runnable set and must close here as
      // not-executed, not as a cancelled batch that never settles the turn.
      if (stoppedAfter !== null || results.size !== runnable.length || [...outcomeByRef.values()].some(value => 'stopped' in value)) {
        return closeParallel(chain, batch, at, stoppedAfter ?? 'cancelled', used);
      }
      for (const item of prepared) {
        if (item.argumentFailure !== undefined) failArguments(chain, batch.draft, item.entry, item.argumentFailure);
        else if (item.refusal !== undefined) refuse(chain, batch.draft, item.entry, item.refusal.code, item.refusal.message, item.refusal.prepared, item.refusal.details);
        else complete(chain, batch.draft, item.entry, item.definition as ToolDefinition, item.prepared, outcomeByRef.get(item.entry.callRef) as ExecutionResult, item.definition?.sources);
        const stoppedBeforePairing = parallelStop(chain, signal, controller.signal);
        if (stoppedBeforePairing !== null) {
          batch.draft = { changes: [], index: chain.messages().length };
          return closeParallel(chain, batch, at, stoppedBeforePairing, used);
        }
      }
      flush(chain, batch.draft);
    } finally {
      timer?.cancel();
    }
    at = end;
  }
  return { done: false, used };
}

/** Pair a declared batch's still-open positions after an escaped failure. */
function closeFailedParallel(chain: ToolChain, entries: readonly ToolCallEntry[], error: unknown): void {
  const draft: Draft = { changes: [], index: chain.messages().length };
  const code = error instanceof ServiceError ? error.code : 'internal-error';
  for (const entry of entries) {
    const record = chain.records.get(`call:${entry.callRef}`);
    if (!isJsonObject(record) || record.status !== 'running') continue;
    if (record.dispatchStarted === false) refuse(chain, draft, entry, code, messageOf(error));
    else failCall(chain, draft, entry, record, code, error);
  }
  flush(chain, draft);
}

/** A preparation decision is held in memory until every earlier position can pair. */
function prepareParallel(chain: ToolChain, entry: ToolCallEntry): PreparedCall {
  const item: PreparedCall = { entry };
  if (oversizedRaw(entry.arguments)) return { ...item, refusal: { code: 'tool-arguments-too-large', message: TOO_LARGE } };
  const definition = chain.definitions.get(entry.name);
  if (definition === undefined) {
    return { ...item, refusal: { code: 'unknown-tool', message: 'not an enabled tool of this channel', details: conversationTools(chain, entry) } };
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
  const decision = chain.authorize({ action: 'execute', tool: { name: entry.name, arguments: item.prepared }, sources: definition.sources });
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

/** Whether this batch must reserve its call refs before the first wait.

    Parallel batches write the same undispatched marker themselves. A mixed
    `end` batch is rejected synchronously, so it never needs a placeholder. */
function reservesSharedQuota(chain: ToolChain, calls: readonly { readonly name: string }[]): boolean {
  if (chain.tree?.ceiling() === undefined) return false;
  const mixedEnd = calls.some(call => call.name === 'end');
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
  const message = assistantToolCallsMessage(chain.messages().length, metadata, now(), chain.requestId, chain.turnId, response);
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
    if (recorded.has(id)) continue;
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
async function runOne(chain: ToolChain, signal: AbortSignal, draft: Draft, entry: ToolCallEntry, entries: readonly ToolCallEntry[], parallel = false): Promise<CallFlow> {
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
    refuse(chain, draft, entry, 'unknown-tool', 'not an enabled tool of this channel', null, conversationTools(chain, entry));
    return 'next';
  }
  if (definition.system === 'conversation') {
    if (chain.coordination === undefined) throw new ServiceError('internal-error', 500);
    return await coordination(chain, draft, entry, signal, parallel);
  }
  return await dispatch(chain, signal, draft, entry, definition, entries, parallel);
}

/** Run one coordination call; its staged facts commit with its receipt.

    A coordination call authorizes its raw arguments: its reserved schema has
    no `parse` conversion, so the raw string is the value that runs. */
async function coordination(chain: ToolChain, draft: Draft, entry: ToolCallEntry, signal: AbortSignal, parallel: boolean): Promise<CallFlow> {
  const port = chain.coordination as CoordinationChain;
  const definition = COORDINATION_TOOLS.get(entry.name);
  if (definition === undefined) throw new ServiceError('internal-error', 500);
  const decision = chain.authorize({ action: 'execute', tool: { name: entry.name, arguments: entry.arguments }, sources: definition.sources });
  if (decision === false) {
    refuse(chain, draft, entry, 'forbidden', 'execution denied');
    commitCoordination(chain, draft);
    return 'next';
  }
  if (decision === null) {
    // The whole turn blocks; the undecided call still pairs as not-executed.
    refuse(chain, draft, entry, 'authorization-unavailable', 'execution undecided');
    return 'blocked';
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
  try {
    draft.cleanup?.entered.set(entry.callRef, null);
    outcome = await port.run(entry);
  } catch (error) {
    if (!(error instanceof ServiceError) || PASSTHROUGH.includes(error.code)) {
      // Commit what already happened; the failing turn closes its own calls.
      commitCoordination(chain, draft);
      throw error;
    }
    failCall(chain, draft, entry, callBase(chain, entry, null), 'tool-error', error);
    if (parallel) commitCoordination(chain, draft);
    else commitDraft(chain, draft);
    return 'next';
  }
  if (parallel && parallelStop(chain, signal) !== null) {
    closeStopped(chain, draft, entry, outcome.prepared);
    return 'stopped';
  }
  draft.changes.push(...outcome.staged);
  complete(chain, draft, entry, definition, outcome.prepared, { value: outcome.value }, outcome.sources);
  const committed = commitCoordination(chain, draft);
  if (committed && outcome.start !== undefined) outcome.start();
  return 'next';
}

/** Commit one coordination call's staged facts, receipt and terminal. */
function commitCoordination(chain: ToolChain, draft: Draft): boolean {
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
    prepared value, or an evidence read's read_artifact operation then its
    producer snapshot) → a stop re-read before dispatch →
    execution of that same value. The re-read matters because the stop of an
    earlier call's await window lands *between* calls: this call was never
    dispatched, so it closes not-executed instead of starting an external
    action the saved stop already forbids. */
async function dispatch(chain: ToolChain, signal: AbortSignal, draft: Draft, entry: ToolCallEntry, definition: ToolDefinition, entries: readonly ToolCallEntry[], parallel = false): Promise<CallFlow> {
  let prepared: unknown;
  try {
    prepared = prepare(definition, entry.arguments);
  } catch (error) {
    failArguments(chain, draft, entry, error);
    return 'next';
  }
  if (oversizedPrepared(prepared)) {
    refuse(chain, draft, entry, 'tool-arguments-too-large', TOO_LARGE);
    return 'next';
  }
  const producer = definition.system === 'read-artifact' ? ownedArtifacts(chain, draft).get(readReference(prepared)) : undefined;
  // The material set this dispatch freezes on its record and authorizes with:
  // an artifact read carries its producer's original sources, an ordinary
  // call its own declaration. Nothing here reads a deployment's later face.
  const sources = producer === undefined ? definition.sources : producerSources(chain, producer);
  const scopes = scopeOf(chain, definition, prepared, producer, sources);
  if (scopes === null) {
    // An artifact no call of this conversation wrote is not addressable here:
    // the refusal comes before the authorization question, so a known reference
    // stays a reference the host is never asked to judge.
    const unaddressable = new ServiceError('artifact-not-found', 503);
    failCall(chain, draft, entry, callBase(chain, entry, prepared), 'artifact-not-found', unaddressable);
    return 'next';
  }
  // Execute asks one question; an evidence read asks the read_artifact
  // operation and then the producer resource. Each scope is resolved just
  // before it is asked, so the producer snapshot — which may read a prepared
  // artifact's bytes — is materialized only once the operation is allowed: an
  // operation denial reads nothing. Either denial refuses this call before any
  // evidence I/O, and either undecided answer blocks the turn.
  for (const toScope of scopes) {
    const decision = chain.authorize(toScope());
    if (decision === false) {
      const details = producer === undefined ? undefined : materialRead(chain, producer);
      refuse(chain, draft, entry, 'forbidden', 'execution denied', prepared, details);
      return 'next';
    }
    if (decision === null) {
      // The whole turn blocks; the undecided call still pairs as not-executed.
      refuse(chain, draft, entry, 'authorization-unavailable', 'execution undecided', prepared);
      return 'blocked';
    }
  }
  if (signal.aborted || chain.dispatchOpen?.() === false || (parallel && parallelStop(chain, signal) !== null)) {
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
  if (!parallel && !alreadyRunning(chain, entry.callRef)) {
    if (runningBudget(chain, draft, [{ entry, prepared, sources, parallel: false }], entries) === 'refuse') {
      refuse(chain, draft, entry, 'record-too-large', UNPAIRABLE, prepared);
      return 'next';
    }
    markDispatch(chain, draft, entry, prepared, sources);
    declareUnrecorded(chain, draft, entries);
    commitDraft(chain, draft);
  }
  const outcome = await executeCall(chain, signal, definition, entry, prepared, draft.cleanup);
  if ('stopped' in outcome) {
    closeStopped(chain, draft, entry, prepared, sources);
    return 'stopped';
  }
  complete(chain, draft, entry, definition, prepared, outcome, sources);
  return 'next';
}

/** The deferred authorization actions of one dispatch: an evidence read follows its producer.

    A read is resolved against the current path's own artifact set before the
    authorization. It yields two host questions over the producing call's
    sources, each built only when it is about to be asked: the read_artifact
    operation keeps the reader's own read arguments, so the host's original "no
    read_artifact" policy still applies, and the producer resource carries that
    call's original prepared value, so the specific material is re-decided. The
    producer thunk is the one that may read a prepared artifact's bytes, so it
    stays deferred until the operation question is allowed — an operation denial
    reads nothing. null means the reference is not addressable here, so neither
    authorization nor evidence I/O can happen. */
function scopeOf(chain: ToolChain, definition: ToolDefinition, prepared: unknown, producer: ArtifactOwner | undefined, sources: readonly string[]): readonly (() => Scope)[] | null {
  if (definition.system !== 'read-artifact') {
    return [() => ({ action: 'execute', tool: { name: definition.name, arguments: prepared }, sources })];
  }
  if (producer === undefined) return null;
  return [
    () => ({ action: 'read', tool: { name: definition.name, arguments: prepared }, sources }),
    () => ({ action: 'read', tool: { name: producer.name, arguments: ownerPrepared(chain, producer.record) }, sources }),
  ];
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

type ArtifactOwner = { name: string; record: unknown };

/** This path's own artifact references, mapped to their producing call.

    The fixed-path committed declarations come from `artifactMessages`; this
    batch's draft is overlaid so a later call may read an earlier call's output
    before the atomic batch commits. Physical records remain the source of the
    selected call's latest value and of all persistence/race checks. */
function ownedArtifacts(chain: ToolChain, draft: Draft): Map<string, ArtifactOwner> {
  const owned = new Map<string, ArtifactOwner>();
  for (const call of declaredCalls(chain, draft)) {
    const record = staged(chain, draft, call.callRef);
    for (const ref of ownedRefs(record)) {
      if (!owned.has(ref)) owned.set(ref, { name: call.name, record });
    }
  }
  return owned;
}

/** Restore the producing call's prepared snapshot for the current read check. */
function ownerPrepared(chain: ToolChain, record: unknown): unknown {
  if (!isJsonObject(record)) throw new ServiceError('corrupt-session', 503);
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

/** Await one execution, bounded by the turn's cooperative stop signal. */
async function executeCall(chain: ToolChain, signal: AbortSignal, definition: ToolDefinition, entry: ToolCallEntry, prepared: unknown, cleanup?: ToolCleanup): Promise<ExecutionOutcome> {
  try {
    if (signal.aborted || chain.dispatchOpen?.() === false) return { stopped: true };
    if (chain.cleanup !== undefined && cleanup !== undefined) {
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
      cleanup.entered.set(entry.callRef, metadata);
    }
    const work = executionWork(chain, definition, entry, prepared);
    const stopped = await Promise.race([settledExecution(work), stopSignal(signal)]);
    return stopped === 'stopped' || signal.aborted || chain.dispatchOpen?.() === false ? { stopped: true } : stopped;
  } catch (failure) {
    return { failure };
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

/** One call's execution context. A root has generation 0 and no parent; a child uses its record. */
function toolContext(chain: ToolChain, entry: ToolCallEntry): ExecutionContext {
  const conversation = owningConversation(chain);
  const parent = conversation !== undefined && isJsonObject(conversation.parent) ? conversation.parent : undefined;
  const named = conversation?.configuration;
  const configurationKey = typeof named === 'string' ? named : typeof conversation?.target === 'string' ? conversation.target : null;
  return {
    callRef: entry.callRef,
    name: entry.name,
    requestId: chain.requestId,
    turnId: chain.turnId,
    configurationKey,
    generation: parent === undefined ? 0 : typeof conversation?.generation === 'number' ? conversation.generation : 0,
    parentConversationId: parent !== undefined && typeof parent.conversationId === 'string' ? parent.conversationId : null,
  };
}

/** The pending work of one call: a system tool runs internally, others call the host. */
function executionWork(chain: ToolChain, definition: ToolDefinition, entry: ToolCallEntry, prepared: unknown): Promise<unknown> {
  const context = toolContext(chain, entry);
  const release = chain.trackTool(entry.callRef);
  try {
    let work: unknown;
    if (definition.system === 'read-artifact') work = readArtifactCall(chain, prepared);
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
    call; what remains is the one bounded page of that resolved target. */
function readArtifactCall(chain: ToolChain, prepared: unknown): ArtifactPage {
  const read = prepared as { artifactRef: string; offset: number; limit: number };
  if (!Number.isSafeInteger(read.offset) || read.offset < 0) throw new ServiceError('invalid-arguments');
  if (!Number.isSafeInteger(read.limit) || read.limit < 1 || read.limit > MAX_READ_BYTES) {
    throw new ServiceError('invalid-arguments');
  }
  return readArtifact(chain.artifactsDir, read.artifactRef, read.offset, read.limit);
}

/** Store one finished call: evidence first, then the bounded projection. */
function complete(chain: ToolChain, draft: Draft, entry: ToolCallEntry, definition: ToolDefinition, prepared: unknown, outcome: ExecutionResult, sources?: readonly string[]): void {
  if (chain.dispatchOpen?.() === false) { closeStopped(chain, draft, entry, prepared, sources); return; }
  const base = callBase(chain, entry, prepared, sources);
  if ('failure' in outcome) {
    failCall(chain, draft, entry, base, 'tool-error', outcome.failure);
    return;
  }
  let evidence: CallEvidence;
  let value = outcome.value;
  try {
    // Workflow host values may run toJSON. Materialize before the final
    // eligibility check, then evidence I/O only consumes the pure value.
    // A plain clone would spell NaN / ±Infinity as null and this write would
    // persist that stand-in; jsonCopy refuses them as invalid-tool-result.
    if (chain.qualify !== undefined) { value = jsonCopy(value); chain.qualify(); }
    evidence = storeEvidence(value, chain.artifactsDir);
  } catch (error) {
    failCall(chain, draft, entry, base, 'invalid-evidence', error);
    return;
  }
  try {
    const content = projectedContent(definition, evidence, value, chain.artifactsDir, chain.qualify);
    if (chain.dispatchOpen?.() === false) { closeStopped(chain, draft, entry, prepared, sources); return; }
    appendTerminal(chain, draft, entry, { ...base, status: 'succeeded', evidence }, content, false);
  } catch (error) {
    failCall(chain, draft, entry, { ...base, evidence }, 'invalid-projection', error);
  }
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
async function endBatch(chain: ToolChain, signal: AbortSignal, batch: Batch, used: number): Promise<BatchOutcome> {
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
    prepared = prepare(definition, entry.arguments);
  } catch (error) {
    failCall(chain, draft, entry, callBase(chain, entry, null), 'invalid-arguments', error);
    return closedEnd(chain, draft, used);
  }
  const candidate = endCandidate(chain, draft, entry, prepared);
  if (candidate === null) return closedEnd(chain, draft, used);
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
    return await completeEnd(chain, batch, prepared, candidate, used);
  } finally {
    release();
  }
}

/** Run the owner's declared end check; null already staged the failed receipt.

    Without a declared check the locked schema already bounded the arguments,
    so the prepared value itself is the completion candidate. */
function endCandidate(chain: ToolChain, draft: Draft, entry: ToolCallEntry, prepared: unknown): unknown | null {
  const validate = chain.endValidate;
  if (validate === undefined) return prepared;
  try {
    return validate(prepared);
  } catch (error) {
    const code = error instanceof ServiceError ? error.code : 'invalid-output';
    failCall(chain, draft, entry, callBase(chain, entry, prepared), code, error);
    return null;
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
    draft.changes.push(callChange(record), receiptChange(chain, draft, entry, receiptText(error.code, error.message, error.details), true));
  } catch {
    stageCodeOnly(chain, draft, entry, identity, status, kept);
  }
}

/** Stage `{code}` only, then {@link SAFE_CODE} if that record cannot be built. */
function stageCodeOnly(chain: ToolChain, draft: Draft, entry: ToolCallEntry, identity: Record<string, unknown>, status: 'failed' | 'not-executed', code: string): void {
  const kept = persistedCode(code);
  try {
    const record = { ...identity, status, error: { code: kept } } as CallRecord;
    draft.changes.push(callChange(record), receiptChange(chain, draft, entry, errorContent(kept, kept), true));
  } catch {
    const record = { ...identity, status, error: { code: SAFE_CODE } } as CallRecord;
    draft.changes.push(callChange(record), receiptChange(chain, draft, entry, errorContent(SAFE_CODE, SAFE_CODE), true));
  }
}

/** Append one terminal call record and its paired receipt to the batch. */
function appendTerminal(chain: ToolChain, draft: Draft, entry: ToolCallEntry, record: Record<string, unknown>, content: string, isError: boolean): void {
  draft.changes.push(callChange(record as CallRecord), receiptChange(chain, draft, entry, content, isError));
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
  const message = toolReceiptMessage(draft.index, entry.callRef, entry.name, content, isError, receiptStamp(), chain.requestId, chain.turnId);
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

