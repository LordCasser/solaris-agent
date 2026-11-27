/** P2 background_task on a fixed declaration path. The receipt owner adopts the plan before running its effects. */
import type { ToolDefinition } from '../../definitions/tool.js';
import { RESERVED_TOOL_NAMES } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import { isUuid, newRef } from '../../util/ids.js';
import { isJsonObject } from '../../util/json.js';
import { callLater, deadlineAfter, epochMs, expired, millisecondsUntil } from '../../util/time.js';
import type { ConversationMessage } from '../conversation/conversation.js';
import { scheduleTaskLocator } from '../model/scheduleProjection.js';
import type { BackgroundTaskView } from './background.js';
import { runBackgroundWait } from './backgroundControl.js';
import { authorizeBackgroundOperation, runBackgroundOperation } from './backgroundOperations.js';
import type { BackgroundOperationScope } from './backgroundOperations.js';
import { BACKGROUND_TASK_TOOL } from './backgroundSpec.js';
import type { BackgroundArguments } from './backgroundSpec.js';
import { requireBackgroundTarget } from './backgroundTarget.js';
import type { ToolChain, ToolAction } from './batch.js';
import { artifactBytes } from './evidence.js';
import { MODEL_OUTPUT_BYTES } from './projection.js';
import { parseCall } from './records.js';
import type { CallRecord } from './records.js';

const WAIT_TARGETS_MAX = 32;
const LIST_LIMIT = 20;
const LIST_LIMIT_MAX = 50;
const WAIT_TIMEOUT_MS = 30_000;
const WAIT_TIMEOUT_MAX_MS = 60_000;

export type ScheduleTarget =
  | { readonly ref: 'raw'; readonly id: string }
  | { readonly ref: 'qualified'; readonly batchRef: string; readonly callId: string }
  | { readonly ref: 'call'; readonly callRef: string };

type Wait = {
  readonly action: 'wait';
  readonly targets: readonly ScheduleTarget[];
  readonly mode: 'any' | 'all';
  readonly until: 'progress' | 'terminal';
  readonly timeoutMs: number;
};
type List = { readonly action: 'list'; readonly limit: number; readonly queueId?: number; readonly cursor?: string };

export type ScheduleControlArguments = Wait | List | {
  readonly action: 'status' | 'cancel' | 'detach'; readonly target: ScheduleTarget;
};

const TARGET_SCHEMA = {
  anyOf: [
    { type: 'string', minLength: 1 },
    { type: 'object', properties: { batch_ref: { type: 'string' }, call_id: { type: 'string' } }, required: ['batch_ref', 'call_id'], additionalProperties: false },
    { type: 'object', properties: { call_ref: { type: 'string' } }, required: ['call_ref'], additionalProperties: false },
  ],
};

/** The one P2 system declaration. The common scheduling projection adds the call's own queue_id and force_serial. */
export const SCHEDULE_CONTROL_TOOL: ToolDefinition = {
  ...BACKGROUND_TASK_TOOL,
  description: 'Manage earlier turn tasks. Targets: call_id, {batch_ref, call_id}, or {call_ref}. Example wait: {"action":"wait","taskIds":[{"batch_ref":"...","call_id":"..."}],"mode":"any","until":"terminal"}. Only eligible services detach.',
  parameters: {
    type: 'object',
    properties: {
      action: {
        type: 'string',
        enum: ['status', 'wait', 'cancel', 'detach', 'list'],
        description: 'Action.',
      },
      taskId: {
        ...TARGET_SCHEMA,
        description: 'status/cancel/detach only: single target (never use taskId for wait).',
      },
      taskIds: {
        type: 'array',
        items: TARGET_SCHEMA,
        minItems: 1,
        maxItems: WAIT_TARGETS_MAX,
        description: 'wait only: JSON array of target strings or objects (never taskId, never a JSON-encoded string).',
      },
      mode: {
        type: 'string',
        enum: ['any', 'all'],
        description: 'wait: "any" or "all" (default "all").',
      },
      until: {
        type: 'string',
        enum: ['progress', 'terminal'],
        description: 'wait: "terminal" or "progress".',
      },
      timeoutMs: {
        type: 'integer',
        minimum: 100,
        maximum: WAIT_TIMEOUT_MAX_MS,
        description: 'wait: ms cap (default 30000; does not cancel).',
      },
      queueId: {
        type: 'integer',
        minimum: 1,
        description: 'list: queue filter.',
      },
      cursor: {
        type: 'string',
        description: 'list: page cursor.',
      },
      limit: {
        type: 'integer',
        minimum: 1,
        maximum: LIST_LIMIT_MAX,
        description: 'list: page size (default 20).',
      },
    },
    required: ['action'],
    additionalProperties: false,
  },
};

const invalid = (reason: string): ServiceError => new ServiceError('invalid-arguments', 400, { status: 'failed', reason });
const missing = (): ServiceError => new ServiceError('background-task-not-found', 404);
const corrupt = (): ServiceError => new ServiceError('corrupt-session', 503);

function text(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && value.isWellFormed();
}

function keys(value: Record<string, unknown>, allowed: readonly string[]): boolean {
  return Object.keys(value).every(key => allowed.includes(key));
}

function integer(value: unknown, min: number, max: number): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= min && value <= max;
}

function parseTarget(value: unknown): ScheduleTarget {
  if (text(value)) return { ref: 'raw', id: value };
  if (isJsonObject(value)) {
    if (keys(value, ['call_ref']) && isUuid(value.call_ref)) return { ref: 'call', callRef: value.call_ref };
    if (keys(value, ['batch_ref', 'call_id']) && text(value.batch_ref) && text(value.call_id)) {
      return { ref: 'qualified', batchRef: value.batch_ref, callId: value.call_id };
    }
  }
  throw invalid('target must be a non-empty call_id string, {batch_ref, call_id}, or {call_ref}');
}

export function parseScheduleControlArguments(value: unknown, limits: { readonly concurrencyLimit?: number } = {}): ScheduleControlArguments {
  if (!isJsonObject(value)) throw invalid('control arguments must be a JSON object');
  const { action } = value;
  if (action === 'status' || action === 'cancel' || action === 'detach') {
    if (!keys(value, ['action', 'taskId']) || value.taskId === undefined) {
      throw invalid('status, cancel, and detach require taskId');
    }
    return { action, target: parseTarget(value.taskId) };
  }
  if (action === 'list') {
    if (!keys(value, ['action', 'queueId', 'cursor', 'limit'])) {
      throw invalid('list accepts only optional queueId (1..N), cursor, and limit (1..50)');
    }
    const { queueId, cursor, limit = LIST_LIMIT } = value;
    if (cursor !== undefined && !isUuid(cursor)) throw invalid('invalid pagination cursor');
    if (!integer(limit, 1, LIST_LIMIT_MAX)
      || (queueId !== undefined && !integer(queueId, 1, limits.concurrencyLimit ?? Number.MAX_SAFE_INTEGER))) {
      throw invalid('list accepts only optional queueId (1..N), cursor, and limit (1..50)');
    }
    return { action, limit, ...(queueId === undefined ? {} : { queueId }), ...(cursor === undefined ? {} : { cursor }) };
  }
  if (action === 'wait') {
    if (!keys(value, ['action', 'taskIds', 'mode', 'until', 'timeoutMs']) || !Array.isArray(value.taskIds)) {
      throw invalid('wait requires taskIds array (not taskId) and optional mode, until, timeoutMs');
    }
    const { taskIds, mode = 'all', until = 'terminal', timeoutMs = WAIT_TIMEOUT_MS } = value;
    if (!integer(taskIds.length, 1, WAIT_TARGETS_MAX)
      || (mode !== 'any' && mode !== 'all') || (until !== 'progress' && until !== 'terminal')
      || !integer(timeoutMs, 100, WAIT_TIMEOUT_MAX_MS)) {
      throw invalid('wait requires 1..32 taskIds and optional mode ("any"|"all"), until ("terminal"|"progress"), timeoutMs (100..60000)');
    }
    const targets = Array.from(taskIds, parseTarget);
    if (new Set(targets.map(target => JSON.stringify(target))).size !== targets.length) {
      throw invalid('wait taskIds must not contain duplicate targets');
    }
    return { action, targets, mode, until, timeoutMs };
  }
  throw invalid('unknown or missing control action');
}

/** One declaration on the fixed path, with the work's actual durable status and authorization facts. */
export type SchedulingControlView = Pick<CallRecord, 'callRef' | 'name' | 'status' | 'prepared' | 'schedule'
  | 'dispatchStarted' | 'sources' | 'error' | 'evidence' | 'continuation'> & {
    readonly system?: 'schedule' | 'background';
    readonly progress?: string;
    readonly barrier?: boolean;
    /** Keep this alias in collision detection even when the caller cannot select its row. */
    readonly aliasOnly?: boolean;
    /** A detached candidate from an older turn can only be resolved through P1 proof. */
    readonly previousTurn?: boolean;
  };

/** Read admission order from this conversation's committed path, stopping before the control itself.
    Include prior handoffs only for P1 resolution. Current decisions must not filter the collision index. */
export function schedulingControlViews(
  records: ReadonlyMap<string, unknown>, messages: readonly ConversationMessage[], turnId: string, controlCallRef?: string,
): SchedulingControlView[] {
  const views: SchedulingControlView[] = [];
  for (const message of messages) {
    if (message.role !== 'assistant') continue;
    for (const entry of message.toolCalls ?? []) {
      if (entry.callRef === controlCallRef) return views;
      const raw = records.get(`call:${entry.callRef}`);
      if (!isJsonObject(raw) || (raw.schedule === undefined && raw.status !== 'backgrounded')) continue;
      const call = parseCall(entry.callRef, raw);
      if (call.turnId !== message.turnId || call.requestId !== message.requestId || call.name !== entry.name
        || (call.schedule !== undefined && call.schedule.callId !== entry.id)) throw corrupt();
      if (call.turnId !== turnId && call.status !== 'backgrounded') continue;
      const aliasOnly = RESERVED_TOOL_NAMES.includes(call.name) && call.name !== 'load_skill';
      views.push({
        ...call,
        ...(call.status === 'backgrounded' ? { system: 'background' as const } : {}),
        ...(call.turnId !== turnId ? { previousTurn: true } : {}),
        ...(aliasOnly ? { aliasOnly: true } : {}),
      });
    }
  }
  // A specified control is a declaration cutoff, never an invitation to scan the live tail.
  if (controlCallRef !== undefined) throw corrupt();
  return views;
}

type Qualified = { readonly callRef: string; readonly batchRef: string; readonly callId: string };
export type ScheduleResolution =
  | ({ readonly kind: 'scheduled'; readonly queueId?: number } & Qualified)
  | { readonly kind: 'background'; readonly callRef: string }
  | { readonly kind: 'ambiguous'; readonly id: string; readonly alternatives: readonly Qualified[] }
  | { readonly kind: 'missing' };

function qualified(view: SchedulingControlView): Qualified | undefined {
  if (view.schedule === undefined) return undefined;
  const { batchRef, callId } = view.schedule;
  return { callRef: view.callRef, batchRef, callId };
}

function background(view: SchedulingControlView): boolean {
  return view.system === 'background' || view.status === 'backgrounded';
}

function resolveTarget(target: ScheduleTarget, views: readonly SchedulingControlView[]): ScheduleResolution {
  const candidates = views.filter(view => {
    switch (target.ref) {
      case 'call': return view.callRef === target.callRef;
      case 'qualified': return view.schedule?.batchRef === target.batchRef && view.schedule.callId === target.callId;
      case 'raw': return !view.previousTurn && (view.schedule?.callId === target.id || (background(view) && view.callRef === target.id));
    }
  });
  if (target.ref === 'raw' && candidates.length > 1) {
    return { kind: 'ambiguous', id: target.id, alternatives: candidates.flatMap(view => qualified(view) ?? []) };
  }
  const view = candidates[0];
  if (candidates.length !== 1 || view.aliasOnly) return { kind: 'missing' };
  if (background(view)) return { kind: 'background', callRef: view.callRef };
  const ref = qualified(view);
  if (ref === undefined) return { kind: 'missing' };
  const queueId = view.schedule?.queueId;
  return { kind: 'scheduled', ...ref, ...(queueId === undefined ? {} : { queueId }) };
}

const targetsOf = (args: ScheduleControlArguments): readonly ScheduleTarget[] =>
  args.action === 'list' ? [] : args.action === 'wait' ? args.targets : [args.target];

/** Pure resolution for the exact path and declaration cutoff. Recheck access before disclosing its results. */
export function resolveScheduleTargets(args: ScheduleControlArguments, views: readonly SchedulingControlView[]): readonly ScheduleResolution[] {
  return targetsOf(args).map(target => resolveTarget(target, views));
}

type WaitReason = 'terminal' | 'progress' | 'timeout' | 'message' | 'barrier';

export type SchedulingControlScope = {
  readonly signal: AbortSignal;
  readonly deadlineAt?: string;
  readonly concurrencyLimit?: number;
  readonly background?: BackgroundOperationScope;
  /** Stable owner of one Turn's pagination. Direct callers may reuse their scope object. */
  readonly cursorScope?: object;
  views(): readonly SchedulingControlView[];
  authorize(action: ToolAction): boolean | null;
  prepared?(view: SchedulingControlView): unknown;
  subscribe(wake: () => void): () => void;
  /** Read answer ownership synchronously. The subscription wakes when that ownership changes. */
  canParkWait?(): boolean;
  beginWait?(): (() => void) | undefined;
  onBoundary?(wake: () => void): () => void;
  hasBoundary?(): boolean;
  cancel(callRef: string): unknown;
};

export type SchedulingControlOutcome = {
  readonly value: unknown;
  readonly sources: readonly string[];
  readonly scheduleOriginRefs?: readonly string[];
  readonly deliveredRef?: string;
  readonly originRefs?: readonly string[];
  readonly backgroundPrepared?: BackgroundArguments;
  readonly delegated?: 'background';
  readonly format?: (value: unknown) => string;
  /** Recheck after any yield or host callback and just before adopting the receipt. */
  recheck(): void;
  /** Call synchronously once the matching successful receipt has committed. */
  readonly commit?: () => void;
};

function requireOpen(scope: Pick<SchedulingControlScope, 'signal' | 'deadlineAt'>): void {
  if (scope.signal.aborted) throw new ServiceError('cancelled');
  const deadline = expired(scope.deadlineAt);
  if (scope.signal.aborted) throw new ServiceError('cancelled');
  if (deadline) throw new ServiceError('deadline');
}

function decision(scope: SchedulingControlScope, action: ToolAction): boolean {
  requireOpen(scope);
  let allowed: boolean | null;
  try { allowed = scope.authorize(action); } finally { requireOpen(scope); }
  if (allowed !== false && allowed !== true) throw new ServiceError('authorization-unavailable', 503);
  return allowed;
}

function requireDecision(allowed: boolean): void {
  if (!allowed) throw new ServiceError('forbidden', 403);
}

function controlDecision(scope: SchedulingControlScope, args: ScheduleControlArguments, sources: readonly string[]): boolean {
  return decision(scope, {
    action: args.action === 'cancel' || args.action === 'detach' ? 'execute' : 'read',
    tool: { name: SCHEDULE_CONTROL_TOOL.name, arguments: structuredClone(args) }, sources: [...sources],
  });
}

function originDecision(scope: SchedulingControlScope, view: SchedulingControlView): boolean {
  // An admitted, undispatched call may have null prepared and still has its frozen sources.
  if (view.sources === undefined) return false;
  requireOpen(scope);
  const prepared = scope.prepared === undefined ? structuredClone(view.prepared) : scope.prepared(view);
  return decision(scope, { action: 'read', tool: { name: view.name, arguments: prepared }, sources: [...view.sources] });
}

function sourcesOf(views: readonly SchedulingControlView[]): readonly string[] {
  return [...new Set(views.flatMap(view => view.sources ?? []))];
}

function readFixed(scope: SchedulingControlScope, refs: readonly string[], includePriorHandoffs = false): SchedulingControlView[] {
  requireOpen(scope);
  const live = new Map(scope.views().map(view => [view.callRef, view]));
  return refs.map(ref => {
    const view = live.get(ref);
    if (view === undefined || view.aliasOnly || (view.previousTurn && (!includePriorHandoffs || !background(view)))) throw missing();
    return view;
  });
}

function authorizeFixed(scope: SchedulingControlScope, args: ScheduleControlArguments, refs: readonly string[]): SchedulingControlView[] {
  const views = readFixed(scope, refs);
  requireDecision(controlDecision(scope, args, sourcesOf(views)));
  for (const view of views) requireDecision(originDecision(scope, view));
  return views;
}

function state(view: SchedulingControlView): 'queued' | 'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded' {
  if (view.status === 'running' && view.dispatchStarted === false) return 'queued';
  // An ACK is historical. A later durable dispatch supersedes a prior queued ACK.
  if (view.status === 'running' && view.dispatchStarted === undefined && view.schedule?.ack === 'queued') return 'queued';
  return view.status;
}

function terminal(view: SchedulingControlView): boolean {
  const status = state(view);
  return status !== 'queued' && status !== 'running' && status !== 'backgrounded';
}

function reference(view: SchedulingControlView): ReturnType<typeof scheduleTaskLocator> {
  const ref = qualified(view);
  return ref === undefined ? { call_ref: view.callRef } : scheduleTaskLocator(ref);
}

function statusItem(view: SchedulingControlView) {
  return {
    taskId: reference(view), tool: view.name, status: state(view),
    ...(view.schedule?.queueId === undefined ? {} : { queue_id: view.schedule.queueId }),
    ...(view.error === undefined ? {} : { errorCode: view.error.code }),
    ...(view.progress === undefined ? {} : { progress: view.progress }),
  };
}

function plan(
  scope: SchedulingControlScope, args: ScheduleControlArguments, views: readonly SchedulingControlView[], value: unknown,
  extra: Pick<SchedulingControlOutcome, 'commit' | 'deliveredRef'> = {},
): SchedulingControlOutcome {
  const refs = views.map(view => view.callRef);
  return {
    value, sources: sourcesOf(views), ...(refs.length === 0 ? {} : { scheduleOriginRefs: refs }), ...extra,
    recheck: () => { authorizeFixed(scope, args, refs); },
  };
}

/** One immutable page candidate. Keep only visible metadata and the producer's read facts at the query cut. */
type PageCandidate = { readonly origin: SchedulingControlView; readonly item: ReturnType<typeof statusItem> };
type Cursor = { readonly queueId?: number; readonly candidates: readonly PageCandidate[]; readonly offset: number };
const cursors = new WeakMap<object, Map<string, Cursor>>();
const CURSORS_PER_TURN = 256;

function listSnapshot(scope: SchedulingControlScope, args: List, admission: readonly SchedulingControlView[]): PageCandidate[] {
  const candidates: PageCandidate[] = [];
  for (const view of admission) {
    if (view.aliasOnly || view.previousTurn || background(view) || view.schedule === undefined
      || (args.queueId !== undefined && view.schedule.queueId !== args.queueId) || !originDecision(scope, view)) continue;
    const { callRef, name, status, prepared, sources } = view;
    candidates.push({ origin: { callRef, name, status, prepared, sources }, item: statusItem(view) });
  }
  return candidates;
}

function canReadPageCandidate(scope: SchedulingControlScope, saved: SchedulingControlView, live: SchedulingControlView): boolean {
  if (!originDecision(scope, saved)) return false;
  if (saved.prepared === live.prepared && saved.sources === live.sources) return true;
  return originDecision(scope, live);
}

function page(scope: SchedulingControlScope, args: List, admission: readonly SchedulingControlView[]): SchedulingControlOutcome {
  const owner = scope.cursorScope ?? scope;
  const prior = args.cursor === undefined ? undefined : cursors.get(owner)?.get(args.cursor);
  if (args.cursor !== undefined && (prior === undefined || prior.queueId !== args.queueId)) throw invalid('invalid pagination cursor');
  const candidates = prior?.candidates ?? listSnapshot(scope, args, admission);
  const live = new Map(admission.map(view => [view.callRef, view]));
  const shown: SchedulingControlView[] = [];
  const items: ReturnType<typeof statusItem>[] = [];
  let offset = prior?.offset ?? 0;
  const cursor = newRef();
  while (offset < candidates.length && items.length < args.limit) {
    const { origin, item } = candidates[offset];
    const current = live.get(origin.callRef);
    if (current === undefined || current.aliasOnly || current.previousTurn || (prior !== undefined && !canReadPageCandidate(scope, origin, current))) {
      offset += 1;
      continue;
    }
    if (Buffer.byteLength(JSON.stringify({ items: [...items, item], nextCursor: cursor }), 'utf8') > MODEL_OUTPUT_BYTES) {
      if (items.length === 0) throw new ServiceError('record-too-large');
      break;
    }
    offset += 1;
    shown.push(origin);
    items.push(item);
  }
  const sources = sourcesOf(shown);
  requireDecision(controlDecision(scope, args, sources));
  const next = offset < candidates.length;
  const outcome = plan(scope, args, shown, next ? { items, nextCursor: cursor } : { items });
  const recheck = (): void => {
    const current = readFixed(scope, shown.map(view => view.callRef));
    requireDecision(controlDecision(scope, args, sources));
    for (const [index, saved] of shown.entries()) requireDecision(canReadPageCandidate(scope, saved, current[index]));
  };
  if (!next) return { ...outcome, recheck };
  return {
    ...outcome, recheck,
    commit: () => {
      let pages = cursors.get(owner);
      if (pages === undefined) cursors.set(owner, pages = new Map());
      if (pages.has(cursor)) return;
      if (pages.size >= CURSORS_PER_TURN) {
        const oldest = pages.keys().next().value;
        if (oldest !== undefined) pages.delete(oldest);
      }
      pages.set(cursor, { queueId: args.queueId, candidates, offset });
    },
  };
}

type WaitView = SchedulingControlView & { readonly managed?: BackgroundTaskView };

function waitService(scope: SchedulingControlScope, view: SchedulingControlView): WaitView {
  const port = scope.background;
  if (port === undefined) throw missing();
  const { branchId, conversationKey, turnId, records, tasks } = port;
  const messages = port.messages();
  if (view.previousTurn || messages.some(message => message.role === 'tool' && message.callRef === view.callRef)) {
    const proven = requireBackgroundTarget({ branchId, conversationKey, turnId, records, tasks, messages }, view.callRef);
    return { ...view, prepared: proven.origin.prepared, sources: proven.sources, managed: proven.view };
  }
  // A current scheduled service can become ready while its original ACK is held by this wait.
  // The admitted path, durable ready terminal and exact published owner then establish the same scope.
  const call = parseCall(view.callRef, records.get(`call:${view.callRef}`));
  if (call.schedule === undefined || call.status !== 'backgrounded' || call.turnId !== turnId) throw missing();
  const live = tasks.get(view.callRef);
  const owner = live?.origin;
  if (owner !== undefined && (owner.taskId !== call.callRef || owner.branchId !== branchId || owner.conversationKey !== conversationKey
    || owner.turnId !== turnId || owner.requestId !== call.requestId || owner.toolName !== call.name)) throw corrupt();
  return { ...view, prepared: call.prepared, sources: call.sources, managed: live };
}

function authorizeWait(scope: SchedulingControlScope, args: Wait, refs: readonly string[]): WaitView[] {
  const views = readFixed(scope, refs, true).map(view => background(view) ? waitService(scope, view) : view);
  requireDecision(controlDecision(scope, args, sourcesOf(views)));
  for (const view of views) requireDecision(originDecision(scope, view));
  if (views.some(view => background(view) && (view as WaitView).managed === undefined)) throw new ServiceError('result-unknown');
  return views;
}

function waitTerminal(view: WaitView): boolean {
  const managed = view.managed;
  return managed === undefined ? terminal(view) : managed.status !== 'running' && managed.status !== 'stopping';
}

function waitItem(view: WaitView) {
  const managed = view.managed;
  if (managed === undefined) return statusItem(view);
  return {
    taskId: reference(view), tool: view.name, status: managed.status,
    ...(view.schedule?.queueId === undefined ? {} : { queue_id: view.schedule.queueId }),
    ...(managed.progress === undefined ? {} : { progress: managed.progress }),
    ...(managed.errorCode === undefined ? {} : { errorCode: managed.errorCode }),
    ...(managed.stopUnconfirmed === true ? { code: 'stop-unconfirmed' } : {}),
  };
}

function waitReason(scope: SchedulingControlScope, args: Pick<Wait, 'mode' | 'until'>, views: readonly WaitView[], deadline: string): WaitReason | undefined {
  const matches = (predicate: (view: WaitView) => boolean): boolean =>
    args.mode === 'all' ? views.every(predicate) : views.some(predicate);
  if (matches(waitTerminal)) return 'terminal';
  const qualifies = (view: WaitView): boolean => waitTerminal(view) || (args.until === 'progress' && (view.managed?.progress ?? view.progress) !== undefined);
  if (matches(qualifies)) return 'progress';
  if (scope.hasBoundary?.() === true) return 'message';
  if (expired(deadline)) return 'timeout';
  // Any can still finish independently when at least one unmatched target can progress.
  const pending = views.filter(view => !qualifies(view));
  const blocked = (view: WaitView): boolean => view.managed === undefined && view.barrier === true;
  if (args.mode === 'all' ? pending.some(blocked) : pending.every(blocked)) return 'barrier';
  return undefined;
}

function armWait(scope: SchedulingControlScope, deadline: string) {
  const { promise, resolve } = Promise.withResolvers<void>();
  const cleanups: (() => void)[] = [];
  let woken = false;
  const wake = (): void => { woken = true; resolve(); };
  const close = (): void => { for (const cleanup of cleanups.reverse()) cleanup(); };
  try {
    cleanups.push(scope.subscribe(wake));
    if (scope.background !== undefined) cleanups.push(scope.background.tasks.subscribe(wake));
    if (scope.onBoundary !== undefined) cleanups.push(scope.onBoundary(wake));
    scope.signal.addEventListener('abort', wake, { once: true });
    cleanups.push(() => scope.signal.removeEventListener('abort', wake));
    const turnDeadline = scope.deadlineAt;
    const earlier = turnDeadline !== undefined && epochMs(turnDeadline) < epochMs(deadline) ? turnDeadline : deadline;
    const timer = callLater(Math.max(0, millisecondsUntil(earlier)), wake);
    cleanups.push(() => timer.cancel());
  } catch (error) {
    close();
    throw error;
  }
  return { promise, close, get woken() { return woken; } };
}

/** Observe tasks while an answer owns the driver, then park only if the wait still needs it. */
async function waitForCondition<T>(scope: SchedulingControlScope, deadline: string, outcome: () => T | undefined): Promise<T> {
  let endWait: (() => void) | undefined;
  try {
    for (;;) {
      const immediate = outcome();
      requireOpen(scope);
      if (immediate !== undefined) return immediate;
      const armed = armWait(scope, deadline);
      try {
        // Register before refreshing task facts. A reentrant wake lets the loop recheck before parking.
        const refreshed = outcome();
        requireOpen(scope);
        if (refreshed !== undefined) return refreshed;
        if (endWait === undefined && scope.canParkWait?.() !== false && !armed.woken) endWait = scope.beginWait?.();
        requireOpen(scope);
        await armed.promise;
      } finally { armed.close(); }
    }
  } finally { endWait?.(); }
}

function wait(scope: SchedulingControlScope, args: Wait, refs: readonly string[], deadline: string): Promise<SchedulingControlOutcome> {
  const current = () => authorizeWait(scope, args, refs);
  return waitForCondition(scope, deadline, () => {
    const views = current();
    const reason = waitReason(scope, args, views, deadline);
    if (reason === undefined) return undefined;
    const value = { reason, items: views.map(waitItem) };
    const recheck = (): void => { current(); };
    const single = views.length === 1 ? views[0] : undefined;
    if (single !== undefined && single.managed === undefined && terminal(single) && single.schedule?.content !== undefined) {
      const withResult = { ...value, result: { call_ref: single.callRef, content: single.schedule.content } };
      if (Buffer.byteLength(JSON.stringify(withResult), 'utf8') <= MODEL_OUTPUT_BYTES) {
        return { ...plan(scope, args, views, withResult, { deliveredRef: single.callRef }), recheck };
      }
    }
    return { ...plan(scope, args, views, value), recheck };
  });
}

function backgroundArgs(args: Exclude<ScheduleControlArguments, List>, refs: readonly string[]): BackgroundArguments {
  if (args.action !== 'wait') return { action: args.action, taskId: refs[0] };
  const { mode, until, timeoutMs } = args;
  return { action: 'wait', taskIds: refs, mode, until, timeoutMs };
}

async function delegateWait(
  scope: SchedulingControlScope, background: BackgroundOperationScope, args: Extract<BackgroundArguments, { action: 'wait' }>,
  deadline: string, authorized: () => ReturnType<typeof authorizeBackgroundOperation>,
) {
  const waitScope: SchedulingControlScope = {
    ...scope,
    signal: background.signal,
    get deadlineAt() { return background.deadlineAt; },
    hasBoundary: background.hasBoundary?.bind(background) ?? scope.hasBoundary,
    onBoundary: background.onBoundary?.bind(background) ?? scope.onBoundary,
  };
  const ready = await waitForCondition(waitScope, deadline, () => {
    const { targets } = authorized();
    const views: WaitView[] = targets.map(({ taskId, target }) => ({
      callRef: taskId, name: target.view.origin.toolName, status: 'backgrounded', prepared: null, managed: target.view,
    }));
    const reason = waitReason(waitScope, args, views, deadline);
    return reason === undefined ? undefined : { targets, reason };
  });
  // The P2 wait already reached its condition. Use P1 to build its native receipt and claim without a second park.
  return runBackgroundWait({ ...args, timeoutMs: 0 }, {
    tasks: background.tasks,
    signal: waitScope.signal,
    get deadlineAt() { return waitScope.deadlineAt; },
    resolveTargets: () => ready.targets,
    hasBoundary: () => ready.reason === 'message',
  });
}

async function delegate(
  scope: SchedulingControlScope, args: Exclude<ScheduleControlArguments, List>, refs: readonly string[], deadline?: string,
): Promise<SchedulingControlOutcome> {
  const background = scope.background;
  if (background === undefined) throw missing();
  if (args.action === 'wait' && refs.length > background.tasks.maxTasks()) {
    throw invalid('wait target count exceeds background task limit');
  }
  const prepared = backgroundArgs(args, refs);
  const authorized = () => authorizeBackgroundOperation(prepared, background);
  const recheck = (): void => {
    const { targets } = authorized();
    if (prepared.action === 'detach' && targets[0].target.view.status !== 'running') {
      throw new ServiceError('background-task-not-running');
    }
  };
  const outcome = prepared.action === 'wait' && deadline !== undefined
    ? await delegateWait(scope, background, prepared, deadline, authorized)
    : await runBackgroundOperation(prepared, background);
  recheck();
  return { ...outcome, delegated: 'background', backgroundPrepared: prepared, recheck };
}

/** Execute a parsed control against its frozen admission range. Waits pin callRefs before yielding. */
export async function runScheduledBackgroundOperation(args: ScheduleControlArguments, scope: SchedulingControlScope): Promise<SchedulingControlOutcome> {
  requireOpen(scope);
  const deadline = args.action === 'wait' ? deadlineAfter(args.timeoutMs) : undefined;
  if (args.action === 'list') requireDecision(controlDecision(scope, args, []));
  const views = scope.views();
  if (args.action === 'list') return page(scope, args, views);
  const targets = targetsOf(args);
  const resolved = resolveScheduleTargets(args, views).map((result, index) => {
    if (result.kind !== 'missing' || scope.background === undefined) return result;
    const target = targets[index];
    // An explicit internal reference can reach a legacy handoff through its P1 proof.
    return target.ref === 'call' ? { kind: 'background' as const, callRef: target.callRef } : result;
  });
  if (resolved.some(result => result.kind === 'missing')) throw missing();
  const ambiguous = resolved.find(result => result.kind === 'ambiguous');
  if (ambiguous !== undefined) {
    const alternatives = new Set(ambiguous.alternatives.map(alternative => alternative.callRef));
    const readable = views.filter(view => alternatives.has(view.callRef) && !view.aliasOnly && !view.previousTurn
      && !background(view) && originDecision(scope, view)).slice(0, LIST_LIMIT_MAX);
    requireDecision(controlDecision(scope, args, sourcesOf(readable)));
    return plan(scope, args, readable, { status: 'ambiguous', alternatives: readable.map(reference) });
  }
  const located = resolved.flatMap(result => result.kind === 'scheduled' || result.kind === 'background' ? [result] : []);
  const refs = located.map(result => result.callRef);
  if (new Set(refs).size !== refs.length) throw invalid('wait taskIds must not resolve to the same task');
  if (located.every(result => result.kind === 'background')) {
    const messages = scope.background?.messages() ?? [];
    const paired = refs.every(ref => messages.some(message => message.role === 'tool' && message.callRef === ref));
    if (args.action !== 'wait' || paired) return await delegate(scope, args, refs, deadline);
  }
  if (args.action === 'wait' && deadline !== undefined) return await wait(scope, args, refs, deadline);
  const fixed = authorizeFixed(scope, args, refs);
  if (args.action === 'detach') throw new ServiceError('background-detach-not-allowed');
  const view = fixed[0];
  const item = statusItem(view);
  if (args.action === 'cancel' && !terminal(view)) {
    const receipt = plan(scope, args, fixed, { ...item, status: item.status === 'queued' ? 'not-executed' : 'stopping' }, {
      commit: () => { scope.cancel(view.callRef); },
    });
    return {
      ...receipt,
      recheck: () => {
        receipt.recheck();
        // An ACK claiming a queued cancellation cannot be adopted after dispatch won the race.
        if (state(readFixed(scope, refs)[0]) !== item.status) throw new ServiceError('result-unknown');
      },
    };
  }
  return plan(scope, args, fixed, item);
}

/** Build the batch and history adapter from the existing Turn, dispatch gate and fixed declaration path. */
export function schedulingControlScope(chain: ToolChain, callRef: string, signal: AbortSignal): SchedulingControlScope {
  const turn = chain.scheduling;
  if (turn === undefined) throw new ServiceError('internal-error', 500);
  const { scheduler, limit } = turn;
  const authorize = (action: ToolAction) => {
    try { return chain.authorize(action); } finally {
      if (chain.dispatchOpen?.() === false) throw new ServiceError('cancelled');
    }
  };
  const port = chain.background;
  const background = port === undefined ? undefined : {
    tasks: port.tasks, records: chain.records, messages: () => chain.artifactMessages(),
    branchId: port.branchId, conversationKey: port.conversationKey, turnId: chain.turnId,
    allowDetach: port.allowDetach, artifactsDir: chain.artifactsDir, signal,
    get deadlineAt() { return chain.deadlineAt; }, authorize,
    onBoundary: port.onBoundary?.bind(port), hasBoundary: port.hasBoundary?.bind(port),
  };
  return {
    signal, cursorScope: turn, concurrencyLimit: limit, background,
    get deadlineAt() { return chain.deadlineAt; },
    views: () => {
      const states = scheduler.snapshot();
      const barrierIndex = states.findIndex(call => call.state === 'awaiting-send');
      const behindBarrier = new Set(barrierIndex < 0 ? [] : states.slice(barrierIndex + 1).map(call => call.callRef));
      return schedulingControlViews(chain.records, chain.artifactMessages(), chain.turnId, callRef).map(view =>
        behindBarrier.has(view.callRef) ? { ...view, barrier: true } : view);
    },
    authorize,
    prepared: ({ prepared }) => {
      if (!isJsonObject(prepared) || Object.keys(prepared).length !== 2 || !('preparedRef' in prepared) || !('bytes' in prepared)) {
        return structuredClone(prepared);
      }
      if (typeof prepared.preparedRef !== 'string' || !integer(prepared.bytes, 0, Number.MAX_SAFE_INTEGER)) throw corrupt();
      try {
        const data = artifactBytes(chain.artifactsDir, prepared.preparedRef);
        if (data.length !== prepared.bytes) throw corrupt();
        return JSON.parse(new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(data)) as unknown;
      } catch { throw corrupt(); }
    },
    subscribe: wake => turn.subscribe(wake),
    canParkWait: () => turn.canParkWait(),
    beginWait: () => turn.beginWait(),
    onBoundary: port?.onBoundary?.bind(port), hasBoundary: port?.hasBoundary?.bind(port),
    cancel: ref => scheduler.cancel(ref),
  };
}
