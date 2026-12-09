/** Bounded committed & transient observation stream with L5.0 WatchHub, type-bitmask filtering, and lossless causal-barrier delta coalescing. */
import type { ActivityView } from './activity.js';
import type { ToolEvent } from './toolEvents.js';
import type { ReasoningEffort } from '../definitions/configOptions.js';
import { ServiceError } from '../errors/serviceError.js';
import type { RetryableModelCode } from '../errors/modelError.js';
import type { ContentBlock, Usage, UsageField } from '../llm/types.js';
import type { ConversationLifecycle, PauseReason, ReActPhase } from '../records/conversation.js';
import type { InteractionRecord } from '../records/interaction.js';
import type { TaskBoardItem, TaskBoardSummary } from '../records/taskBoard.js';
import type { RequestPurpose } from '../runtime/context/request.js';
import type { AttemptRetryWatchEvent } from '../runtime/modelRetry.js';
import type { BindingFallbackReason } from '../surface/bindingFallback.js';
import { clone, isJsonObject } from '../util/json.js';

export type { AttemptRetryWatchEvent, RetryableModelCode };

export type WatchCompactionTrigger = 'background' | 'blocking' | 'manual';

export type WatchCompactionStatus = 'committed' | 'noop' | 'cancelled' | 'failed';

export type WatchUsageAttemptStatus = 'succeeded' | 'failed' | 'cancelled';

export type ConversationBindingChangedField = 'effort' | 'maxOutputTokens' | 'model';

export type ConversationBindingWatchEvent = {
  readonly type: 'conversation_binding';
  readonly commitSeq: number;
  readonly conversationId: string;
  readonly model: string;
  readonly effort?: ReasoningEffort;
  readonly maxOutputTokens?: number;
  readonly changedFields: readonly ConversationBindingChangedField[];
  readonly fallbackReason?: BindingFallbackReason;
};

export type UsageWatchEvent = {
  readonly type: 'usage';
  readonly commitSeq: number;
  readonly conversationId: string;
  readonly turnId?: string;
  readonly requestRef: string;
  readonly attempt: number;
  readonly purpose: RequestPurpose;
  readonly model: string;
  readonly status: WatchUsageAttemptStatus;
  readonly usage: Usage;
  readonly finalFields?: readonly UsageField[];
};

export type WatchEvent =
  | (ActivityView & { readonly type: 'snapshot' })
  | (ActivityView & { readonly type: 'activity' })
  | {
      readonly type: 'delta';
      readonly conversationId: string;
      readonly turnId: string | null;
      readonly requestRef: string;
      readonly attempt: number;
      readonly kind: ContentBlock['type'];
      readonly blockIndex: number;
      readonly text: string;
      readonly sequence: number;
    }
  | {
      readonly type: 'turn_started';
      readonly commitSeq: number;
      readonly conversationId: string;
      readonly turnId: string;
      readonly requestId: string;
      readonly branchId: string;
    }
  | {
      readonly type: 'turn_completed';
      readonly commitSeq: number;
      readonly conversationId: string;
      readonly turnId: string;
      readonly requestId: string;
      readonly branchId: string;
      readonly output: unknown;
      readonly outputKind?: 'reply' | 'contract';
    }
  | {
      readonly type: 'turn_failed';
      readonly commitSeq: number;
      readonly conversationId: string;
      readonly turnId: string;
      readonly requestId: string;
      readonly branchId: string;
      readonly code: string;
      readonly details?: Record<string, unknown>;
    }
  | {
      readonly type: 'turn_cancelled';
      readonly commitSeq: number;
      readonly conversationId: string;
      readonly turnId: string;
      readonly requestId: string;
      readonly branchId: string;
    }
  | {
      readonly type: 'conversation_state';
      readonly commitSeq: number;
      readonly conversationId: string;
      readonly lifecycle: ConversationLifecycle;
      readonly phase: ReActPhase;
      readonly pauseReason?: PauseReason;
      readonly pauseNote?: string;
      readonly activeTurnId: string | null;
    }
  | ConversationBindingWatchEvent
  | ToolEvent
  | UsageWatchEvent
  | AttemptRetryWatchEvent
  | {
      readonly type: 'tool_progress';
      readonly conversationId: string;
      readonly turnId: string;
      readonly callRef: string;
      readonly name: string;
      readonly summary: string;
    }
  | {
      readonly type: 'interaction';
      readonly commitSeq: number;
      readonly conversationId: string;
      readonly interaction: InteractionRecord;
    }
  | {
      readonly type: 'task_board';
      readonly commitSeq: number;
      readonly conversationId: string;
      readonly rev: number;
      readonly activeHeadline: string | null;
      readonly summary: TaskBoardSummary;
      readonly items: readonly TaskBoardItem[];
    }
  | {
      readonly type: 'compaction_started';
      readonly conversationId: string;
      readonly trigger: WatchCompactionTrigger;
      readonly snapshotSeq: number;
      readonly focus?: string;
    }
  | {
      readonly type: 'compaction_settled';
      readonly conversationId: string;
      readonly trigger: WatchCompactionTrigger;
      readonly compacted: boolean;
      readonly status: WatchCompactionStatus;
      readonly commitSeq?: number;
      readonly viewId?: string;
      readonly coveredThroughSeq?: number;
      readonly beforeTokens?: number;
      readonly afterTokens?: number;
      readonly reason?: string;
      readonly stopReason?: string;
    }
  | {
      readonly type: 'tools_changed';
      readonly conversationId: string;
      readonly generation: number;
      readonly overridesRev: number;
      readonly addedGroups: readonly string[];
      readonly removedGroups: readonly string[];
      readonly disabledGroups: readonly string[];
      readonly enabledGroups: readonly string[];
      readonly addedTools: readonly string[];
      readonly removedTools: readonly string[];
    }
  | {
      readonly type: 'skills_changed';
      readonly conversationId: string;
      readonly generation: number;
      readonly addedSkills: readonly string[];
      readonly removedSkills: readonly string[];
      readonly updatedSkills: readonly string[];
    };

/** Canonical 19 WatchEvent discriminants accepted by `includeTypes` / `excludeTypes`. */
export const WATCH_EVENT_TYPES = Object.freeze([
  'snapshot',
  'activity',
  'delta',
  'turn_started',
  'turn_completed',
  'turn_failed',
  'turn_cancelled',
  'conversation_state',
  'conversation_binding',
  'tool',
  'usage',
  'attempt_retry',
  'tool_progress',
  'interaction',
  'task_board',
  'compaction_started',
  'compaction_settled',
  'tools_changed',
  'skills_changed',
] as const);

export type WatchEventType = WatchEvent['type'];

// Compile-time bijection check between `WATCH_EVENT_TYPES` and `WatchEvent['type']`.
type _AssertWatchEventTypeBijection =
  Exclude<WatchEventType, (typeof WATCH_EVENT_TYPES)[number]> extends never
    ? Exclude<(typeof WATCH_EVENT_TYPES)[number], WatchEventType> extends never
      ? true
      : never
    : never;
const _WATCH_EVENT_TYPE_BIJECTION: _AssertWatchEventTypeBijection = true;
void _WATCH_EVENT_TYPE_BIJECTION;

export const DEFAULT_WATCH_QUEUE_ITEMS = 128;
export const MIN_WATCH_QUEUE_ITEMS = 1;
export const MAX_CONFIGURED_WATCH_QUEUE_ITEMS = 16_384;
export const DEFAULT_WATCH_QUEUE_BYTES = 1_048_576;
export const MIN_WATCH_QUEUE_BYTES = 1_024;
export const MAX_CONFIGURED_WATCH_QUEUE_BYTES = 67_108_864;

export const MAX_WATCH_QUEUE = DEFAULT_WATCH_QUEUE_ITEMS;
export const MAX_WATCH_QUEUE_BYTES = DEFAULT_WATCH_QUEUE_BYTES;

/** Server-level transport and backpressure defaults for `Session.watch` / `ConversationHandle.watch`. */
export type WatchServerOptions = {
  readonly maxQueueItems?: number;
  readonly maxQueueBytes?: number;
  readonly coalesceDeltas?: boolean;
};

/** Per-subscription observation filter and queue configuration. */
export type WatchOptions = {
  readonly conversationId?: string;
  readonly signal?: AbortSignal;
  readonly includeTypes?: readonly WatchEventType[];
  readonly excludeTypes?: readonly WatchEventType[];
  readonly maxQueueItems?: number;
  readonly maxQueueBytes?: number;
  readonly coalesceDeltas?: boolean;
};

/** Per-conversation observation filter and queue configuration (binds `handle.id`; rejects explicit `conversationId`). */
export type ConversationWatchOptions = Omit<WatchOptions, 'conversationId'>;

export type WatchStream = AsyncIterableIterator<WatchEvent> & {
  return(): Promise<IteratorResult<WatchEvent>>;
};

/** Internal validated server watch defaults (NOT exported from package root). */
export type ResolvedWatchServerOptions = {
  readonly maxQueueItems: number;
  readonly maxQueueBytes: number;
  readonly coalesceDeltas: boolean;
};

/** Internal validated per-subscription watch options (NOT exported from package root). */
export type ResolvedWatchOptions = {
  readonly conversationId?: string;
  readonly signal?: AbortSignal;
  readonly typeMask: number;
  readonly maxQueueItems: number;
  readonly maxQueueBytes: number;
  readonly coalesceDeltas: boolean;
};

export const DEFAULT_WATCH_SERVER_OPTIONS: ResolvedWatchServerOptions = Object.freeze({
  maxQueueItems: DEFAULT_WATCH_QUEUE_ITEMS,
  maxQueueBytes: DEFAULT_WATCH_QUEUE_BYTES,
  coalesceDeltas: false,
});

const WATCH_TYPE_INDEX = new Map<string, number>(
  WATCH_EVENT_TYPES.map((type, idx) => [type, idx]),
);

const ALL_WATCH_TYPES_MASK = (1 << WATCH_EVENT_TYPES.length) - 1;
const SNAPSHOT_TYPE_BIT = 1 << WATCH_TYPE_INDEX.get('snapshot')!;
const ACTIVITY_TYPE_BIT = 1 << WATCH_TYPE_INDEX.get('activity')!;

const ALLOWED_SERVER_WATCH_KEYS: ReadonlySet<string> = new Set([
  'maxQueueItems',
  'maxQueueBytes',
  'coalesceDeltas',
]);

const ALLOWED_SESSION_WATCH_KEYS: ReadonlySet<string> = new Set([
  'conversationId',
  'signal',
  'includeTypes',
  'excludeTypes',
  'maxQueueItems',
  'maxQueueBytes',
  'coalesceDeltas',
]);

const ALLOWED_CONVERSATION_WATCH_KEYS: ReadonlySet<string> = new Set([
  'signal',
  'includeTypes',
  'excludeTypes',
  'maxQueueItems',
  'maxQueueBytes',
  'coalesceDeltas',
]);

function watchTypeBit(type: WatchEventType): number {
  const idx = WATCH_TYPE_INDEX.get(type);
  return idx === undefined ? 0 : (1 << idx);
}

function isAbortSignalLike(value: unknown): value is AbortSignal {
  if (typeof value !== 'object' || value === null) return false;
  const candidate = value as { aborted?: unknown; addEventListener?: unknown };
  return typeof candidate.aborted === 'boolean' && typeof candidate.addEventListener === 'function';
}

function validateQueueItems(value: unknown, code: 'invalid-server-config' | 'invalid-input', field: string): number {
  if (
    typeof value !== 'number'
    || !Number.isSafeInteger(value)
    || value < MIN_WATCH_QUEUE_ITEMS
    || value > MAX_CONFIGURED_WATCH_QUEUE_ITEMS
  ) {
    throw new ServiceError(code, 400, {
      field,
      min: MIN_WATCH_QUEUE_ITEMS,
      max: MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
    });
  }
  return value;
}

function validateQueueBytes(value: unknown, code: 'invalid-server-config' | 'invalid-input', field: string): number {
  if (
    typeof value !== 'number'
    || !Number.isSafeInteger(value)
    || value < MIN_WATCH_QUEUE_BYTES
    || value > MAX_CONFIGURED_WATCH_QUEUE_BYTES
  ) {
    throw new ServiceError(code, 400, {
      field,
      min: MIN_WATCH_QUEUE_BYTES,
      max: MAX_CONFIGURED_WATCH_QUEUE_BYTES,
    });
  }
  return value;
}

function validateCoalesceDeltas(
  value: unknown,
  code: 'invalid-server-config' | 'invalid-input',
  field: string,
): boolean {
  if (typeof value !== 'boolean') {
    throw new ServiceError(code, 400, { field });
  }
  return value;
}

/** Synchronously validate and normalize optional `AgentServerOptions.watch` before touching disk, locks, MCP, or SkillLoader. */
export function resolveWatchServerOptions(input?: unknown): ResolvedWatchServerOptions {
  if (input === undefined) {
    return DEFAULT_WATCH_SERVER_OPTIONS;
  }
  if (!isJsonObject(input)) {
    throw new ServiceError('invalid-server-config', 400, { field: 'watch' });
  }
  const unknownFields = Object.keys(input).filter(key => !ALLOWED_SERVER_WATCH_KEYS.has(key));
  if (unknownFields.length > 0) {
    throw new ServiceError('invalid-server-config', 400, { field: 'watch', unknownFields });
  }
  const maxQueueItems = input.maxQueueItems === undefined
    ? DEFAULT_WATCH_QUEUE_ITEMS
    : validateQueueItems(input.maxQueueItems, 'invalid-server-config', 'watch.maxQueueItems');
  const maxQueueBytes = input.maxQueueBytes === undefined
    ? DEFAULT_WATCH_QUEUE_BYTES
    : validateQueueBytes(input.maxQueueBytes, 'invalid-server-config', 'watch.maxQueueBytes');
  const coalesceDeltas = input.coalesceDeltas === undefined
    ? false
    : validateCoalesceDeltas(input.coalesceDeltas, 'invalid-server-config', 'watch.coalesceDeltas');
  return Object.freeze({ maxQueueItems, maxQueueBytes, coalesceDeltas });
}

/** Validate and resolve per-subscription `WatchOptions` against server defaults (`subscription ?? serverDefault ?? sdkDefault`). */
export function resolveWatchOptions(
  input: unknown,
  serverDefaults: ResolvedWatchServerOptions = DEFAULT_WATCH_SERVER_OPTIONS,
  mode?: { readonly allowConversationId?: boolean },
): ResolvedWatchOptions {
  if (input === undefined) {
    return {
      typeMask: ALL_WATCH_TYPES_MASK,
      maxQueueItems: serverDefaults.maxQueueItems,
      maxQueueBytes: serverDefaults.maxQueueBytes,
      coalesceDeltas: serverDefaults.coalesceDeltas,
    };
  }
  if (!isJsonObject(input)) {
    throw new ServiceError('invalid-input', 400, { field: 'options' });
  }
  const allowConversationId = mode?.allowConversationId !== false;
  const allowedKeys = allowConversationId ? ALLOWED_SESSION_WATCH_KEYS : ALLOWED_CONVERSATION_WATCH_KEYS;
  const unknownFields = Object.keys(input).filter(key => !allowedKeys.has(key));
  if (unknownFields.length > 0) {
    throw new ServiceError('invalid-input', 400, { unknownFields });
  }

  let conversationId: string | undefined;
  if (allowConversationId && input.conversationId !== undefined) {
    if (typeof input.conversationId !== 'string') {
      throw new ServiceError('invalid-input', 400, { field: 'conversationId' });
    }
    conversationId = input.conversationId;
  }

  let signal: AbortSignal | undefined;
  if (input.signal !== undefined) {
    if (!isAbortSignalLike(input.signal)) {
      throw new ServiceError('invalid-input', 400, { field: 'signal' });
    }
    signal = input.signal;
  }

  const maxQueueItems = input.maxQueueItems === undefined
    ? serverDefaults.maxQueueItems
    : validateQueueItems(input.maxQueueItems, 'invalid-input', 'maxQueueItems');
  const maxQueueBytes = input.maxQueueBytes === undefined
    ? serverDefaults.maxQueueBytes
    : validateQueueBytes(input.maxQueueBytes, 'invalid-input', 'maxQueueBytes');
  const coalesceDeltas = input.coalesceDeltas === undefined
    ? serverDefaults.coalesceDeltas
    : validateCoalesceDeltas(input.coalesceDeltas, 'invalid-input', 'coalesceDeltas');

  if (input.includeTypes !== undefined && input.excludeTypes !== undefined) {
    throw new ServiceError('invalid-input', 400, {
      field: 'includeTypes',
      reason: 'mutually-exclusive-with-excludeTypes',
    });
  }

  let typeMask = ALL_WATCH_TYPES_MASK;
  if (input.includeTypes !== undefined) {
    if (!Array.isArray(input.includeTypes)) {
      throw new ServiceError('invalid-input', 400, { field: 'includeTypes' });
    }
    if (input.includeTypes.length === 0) {
      throw new ServiceError('invalid-input', 400, { field: 'includeTypes', reason: 'empty' });
    }
    typeMask = 0;
    for (const raw of input.includeTypes) {
      if (typeof raw !== 'string') {
        throw new ServiceError('invalid-input', 400, { field: 'includeTypes' });
      }
      const idx = WATCH_TYPE_INDEX.get(raw);
      if (idx === undefined) {
        throw new ServiceError('invalid-input', 400, { field: 'includeTypes', eventType: raw });
      }
      typeMask |= 1 << idx;
    }
  } else if (input.excludeTypes !== undefined) {
    if (!Array.isArray(input.excludeTypes)) {
      throw new ServiceError('invalid-input', 400, { field: 'excludeTypes' });
    }
    for (const raw of input.excludeTypes) {
      if (typeof raw !== 'string') {
        throw new ServiceError('invalid-input', 400, { field: 'excludeTypes' });
      }
      const idx = WATCH_TYPE_INDEX.get(raw);
      if (idx === undefined) {
        throw new ServiceError('invalid-input', 400, { field: 'excludeTypes', eventType: raw });
      }
      typeMask &= ~(1 << idx);
    }
    if (typeMask === 0) {
      throw new ServiceError('invalid-input', 400, { field: 'excludeTypes', reason: 'excludes-all-types' });
    }
  }

  return {
    ...(conversationId === undefined ? {} : { conversationId }),
    ...(signal === undefined ? {} : { signal }),
    typeMask,
    maxQueueItems,
    maxQueueBytes,
    coalesceDeltas,
  };
}

type WatchDeltaEvent = Extract<WatchEvent, { type: 'delta' }>;

type EncodedWatchEvent = {
  readonly json: string;
  readonly bytes: number;
};

type CoalescedDeltaMeta = {
  readonly conversationId: string;
  readonly turnId: string | null | undefined;
  readonly requestRef: string;
  readonly attempt: number;
  readonly kind: 'text' | 'reasoning';
  readonly blockIndex: number;
  sequence: number;
  readonly chunks: string[];
};

type QueuedWatchItem = {
  readonly event: WatchEvent;
  bytes: number;
  readonly deltaMeta?: CoalescedDeltaMeta;
};

function eventConversationId(event: WatchEvent): string | undefined {
  if ('conversationId' in event && typeof event.conversationId === 'string' && event.conversationId.length > 0) {
    return event.conversationId;
  }
  return undefined;
}

function isCoalescableDelta(event: WatchEvent): event is WatchDeltaEvent {
  if (event.type !== 'delta') return false;
  const raw = event as Record<string, unknown>;
  if ('commitSeq' in raw && raw.commitSeq !== undefined) return false;
  if (typeof event.conversationId !== 'string' || event.conversationId.length === 0) return false;
  if (event.turnId !== undefined && event.turnId !== null && typeof event.turnId !== 'string') return false;
  if (typeof event.requestRef !== 'string' || event.requestRef.length === 0) return false;
  if (typeof event.attempt !== 'number' || !Number.isSafeInteger(event.attempt) || event.attempt < 1) return false;
  if (event.kind !== 'text' && event.kind !== 'reasoning') return false;
  if (typeof event.blockIndex !== 'number' || !Number.isSafeInteger(event.blockIndex) || event.blockIndex < 0) {
    return false;
  }
  if (typeof event.text !== 'string') return false;
  if (typeof event.sequence !== 'number' || !Number.isSafeInteger(event.sequence) || event.sequence < 0) return false;
  return true;
}

export type SessionWatchObserverConfig = {
  readonly conversationId?: string;
  readonly typeMask: number;
  readonly maxQueueItems: number;
  readonly maxQueueBytes: number;
  readonly coalesceDeltas: boolean;
  readonly signal?: AbortSignal;
  readonly closed?: boolean;
};

/** Bounded per-subscriber async iterator with type-bitmask filtering and optional causal-barrier `delta` coalescing. */
export class SessionWatchObserver implements WatchStream {
  readonly conversationId: string | undefined;
  readonly typeMask: number;
  private readonly maxQueueItems: number;
  private readonly maxQueueBytes: number;
  private readonly coalesceDeltas: boolean;
  private queue: Array<QueuedWatchItem | undefined> = [];
  private head = 0;
  private queuedBytes = 0;
  private readonly pendingDeltaByConv = new Map<string, QueuedWatchItem>();
  private lastDeliveredSeq = 0;
  private waiter: (() => void) | null = null;
  private closed = false;
  private disposed = false;
  private error: ServiceError | null = null;
  private readonly onDispose: () => void;

  constructor(
    config: SessionWatchObserverConfig,
    initial: WatchEvent | null,
    onDispose: () => void,
  ) {
    this.conversationId = config.conversationId;
    this.typeMask = config.typeMask;
    this.maxQueueItems = config.maxQueueItems;
    this.maxQueueBytes = config.maxQueueBytes;
    this.coalesceDeltas = config.coalesceDeltas;

    const signal = config.signal;
    if (config.closed === true || signal?.aborted) {
      this.onDispose = onDispose;
      this.closed = true;
      this.disposed = true;
      return;
    }

    if (initial !== null) {
      // Frame-0 `snapshot` is enqueued unconditionally even if its JSON size exceeds a small `maxQueueBytes`.
      const first = clone(initial);
      const firstBytes = Buffer.byteLength(JSON.stringify(first), 'utf8');
      this.queue.push({ event: first, bytes: firstBytes });
      this.queuedBytes = firstBytes;
    }

    if (signal !== undefined) {
      const onAbort = (): void => this.close();
      signal.addEventListener('abort', onAbort, { once: true });
      this.onDispose = () => {
        if (typeof signal.removeEventListener === 'function') {
          signal.removeEventListener('abort', onAbort);
        }
        onDispose();
      };
    } else {
      this.onDispose = onDispose;
    }
  }

  private get queueLength(): number {
    return this.queue.length - this.head;
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<WatchEvent> {
    return this;
  }

  acceptsType(type: WatchEventType): boolean {
    return !this.closed && (this.typeMask & watchTypeBit(type)) !== 0;
  }

  matchesBitAndCid(bit: number, cid: string | undefined): boolean {
    if (this.closed || (this.typeMask & bit) === 0) return false;
    if (this.conversationId !== undefined && cid !== undefined && cid !== this.conversationId) {
      return false;
    }
    return true;
  }

  push(event: WatchEvent): void {
    const bit = watchTypeBit(event.type);
    const cid = eventConversationId(event);
    if (!this.matchesBitAndCid(bit, cid)) return;
    let encoded: EncodedWatchEvent | null = null;
    this.pushEncoded(event, cid, () => {
      if (encoded === null) {
        const json = JSON.stringify(event);
        encoded = { json, bytes: Buffer.byteLength(json, 'utf8') };
      }
      return encoded;
    });
  }

  pushEncoded(
    event: WatchEvent,
    cid: string | undefined,
    getEncoded: () => EncodedWatchEvent,
  ): void {
    if (this.closed) return;

    // Check coalescing eligibility BEFORE `queueLength >= maxQueueItems` (coalescing adds 0 queue slots).
    if (this.coalesceDeltas && isCoalescableDelta(event)) {
      const pending = this.pendingDeltaByConv.get(event.conversationId);
      if (
        pending !== undefined
        && pending.deltaMeta !== undefined
        && pending.deltaMeta.conversationId === event.conversationId
        && pending.deltaMeta.turnId === event.turnId
        && pending.deltaMeta.requestRef === event.requestRef
        && pending.deltaMeta.attempt === event.attempt
        && pending.deltaMeta.kind === event.kind
        && pending.deltaMeta.blockIndex === event.blockIndex
      ) {
        const targetSeq = Math.max(pending.deltaMeta.sequence, event.sequence);
        const addedBytes =
          (Buffer.byteLength(JSON.stringify(event.text), 'utf8') - 2)
          + (String(targetSeq).length - String(pending.deltaMeta.sequence).length);
        if (this.queuedBytes + addedBytes > this.maxQueueBytes) {
          this.overflow();
          return;
        }
        pending.deltaMeta.chunks.push(event.text);
        pending.deltaMeta.sequence = targetSeq;
        pending.bytes += addedBytes;
        this.queuedBytes += addedBytes;
        this.wake();
        return;
      }
    }

    const { json, bytes } = getEncoded();
    if (this.queueLength >= this.maxQueueItems || this.queuedBytes + bytes > this.maxQueueBytes) {
      this.overflow();
      return;
    }

    const copy = JSON.parse(json) as WatchEvent;
    if (this.coalesceDeltas) {
      if (isCoalescableDelta(copy)) {
        const item: QueuedWatchItem = {
          event: copy,
          bytes,
          deltaMeta: {
            conversationId: copy.conversationId,
            turnId: copy.turnId,
            requestRef: copy.requestRef,
            attempt: copy.attempt,
            kind: copy.kind,
            blockIndex: copy.blockIndex,
            sequence: copy.sequence,
            chunks: [copy.text],
          },
        };
        this.queue.push(item);
        this.queuedBytes += bytes;
        this.pendingDeltaByConv.set(copy.conversationId, item);
      } else {
        this.queue.push({ event: copy, bytes });
        this.queuedBytes += bytes;
        if (cid === undefined) {
          // Session-wide event (`conversationId` absent/empty) clears ALL per-conversation coalescing barriers.
          this.pendingDeltaByConv.clear();
        } else {
          // Non-coalesced event for `cid` clears `cid`'s coalescing barrier.
          this.pendingDeltaByConv.delete(cid);
        }
      }
    } else {
      this.queue.push({ event: copy, bytes });
      this.queuedBytes += bytes;
    }
    this.wake();
  }

  fail(error: ServiceError): void {
    if (this.closed) return;
    this.clearQueue();
    this.error = error;
    this.closed = true;
    this.disposeOnce();
    this.wake();
  }

  close(): void {
    // Must NEVER overwrite an already-latched terminal error (e.g. `503 slow-observer`).
    if (this.closed) return;
    this.clearQueue();
    this.closed = true;
    this.disposeOnce();
    this.wake();
  }

  async next(): Promise<IteratorResult<WatchEvent>> {
    while (true) {
      if (this.queueLength > 0) {
        const item = this.shiftItem()!;
        const value = this.materializeItem(item);
        if (
          'commitSeq' in value
          && typeof value.commitSeq === 'number'
          && Number.isSafeInteger(value.commitSeq)
          && value.commitSeq >= 0
        ) {
          this.lastDeliveredSeq = Math.max(this.lastDeliveredSeq, value.commitSeq);
        }
        return { done: false, value };
      }
      if (this.error !== null) {
        const err = this.error;
        this.error = null;
        throw err;
      }
      if (this.closed) {
        return { done: true, value: undefined };
      }
      await new Promise<void>(resolve => {
        this.waiter = resolve;
      });
      this.waiter = null;
    }
  }

  async return(): Promise<IteratorResult<WatchEvent>> {
    this.close();
    this.error = null;
    return { done: true, value: undefined };
  }

  private overflow(): void {
    this.fail(
      new ServiceError('slow-observer', 503, {
        constraint: 'observation',
        lastCommitSeq: this.lastDeliveredSeq,
      }),
    );
  }

  private clearQueue(): void {
    this.queue.length = 0;
    this.head = 0;
    this.queuedBytes = 0;
    this.pendingDeltaByConv.clear();
  }

  private shiftItem(): QueuedWatchItem | undefined {
    if (this.head >= this.queue.length) return undefined;
    const item = this.queue[this.head]!;
    this.queue[this.head] = undefined;
    this.head += 1;
    if (this.head === this.queue.length) {
      this.queue.length = 0;
      this.head = 0;
    } else if (this.head >= 64 && this.head * 2 >= this.queue.length) {
      this.queue = this.queue.slice(this.head);
      this.head = 0;
    }
    this.queuedBytes = Math.max(0, this.queuedBytes - item.bytes);
    if (item.deltaMeta !== undefined && this.pendingDeltaByConv.get(item.deltaMeta.conversationId) === item) {
      this.pendingDeltaByConv.delete(item.deltaMeta.conversationId);
    }
    return item;
  }

  private materializeItem(item: QueuedWatchItem): WatchEvent {
    const meta = item.deltaMeta;
    if (meta === undefined || (meta.chunks.length === 1 && item.event.type === 'delta' && item.event.sequence === meta.sequence)) {
      return item.event;
    }
    return {
      ...(item.event as WatchDeltaEvent),
      text: meta.chunks.join(''),
      sequence: meta.sequence,
    };
  }

  private disposeOnce(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.onDispose();
  }

  private wake(): void {
    const fn = this.waiter;
    this.waiter = null;
    fn?.();
  }
}

export type WatchHubSubscribeParams = {
  readonly options?: unknown;
  readonly allowConversationId?: boolean;
  readonly boundConversationId?: string;
  readonly assertConversationExists?: (conversationId: string) => void;
  readonly buildSnapshot: (conversationId?: string) => ActivityView;
};

/** Internal L5.0 observation hub encapsulating observer lifecycle, 19-slot type refcounts, `activeTypeMask`, and lazy single-encode fan-out. */
export class WatchHub {
  private readonly defaults: ResolvedWatchServerOptions;
  private readonly observers = new Set<SessionWatchObserver>();
  private readonly typeCounts = new Int32Array(WATCH_EVENT_TYPES.length);
  private activeTypeMask = 0;
  private closed = false;

  constructor(defaults: ResolvedWatchServerOptions = DEFAULT_WATCH_SERVER_OPTIONS) {
    this.defaults = defaults;
  }

  hasSubscribers(): boolean {
    return this.observers.size > 0;
  }

  hasSubscribersFor(type: WatchEventType): boolean {
    return (this.activeTypeMask & watchTypeBit(type)) !== 0;
  }

  subscribe(params: WatchHubSubscribeParams): SessionWatchObserver {
    if (this.closed) {
      return new SessionWatchObserver(
        {
          typeMask: 0,
          maxQueueItems: this.defaults.maxQueueItems,
          maxQueueBytes: this.defaults.maxQueueBytes,
          coalesceDeltas: this.defaults.coalesceDeltas,
          closed: true,
        },
        null,
        () => undefined,
      );
    }
    const resolved = resolveWatchOptions(params.options, this.defaults, {
      allowConversationId: params.allowConversationId,
    });
    const conversationId = params.boundConversationId !== undefined
      ? params.boundConversationId
      : resolved.conversationId;
    const wantsSnapshot = (resolved.typeMask & SNAPSHOT_TYPE_BIT) !== 0;

    if (resolved.signal?.aborted) {
      if (conversationId !== undefined) {
        params.assertConversationExists?.(conversationId);
      }
      // Pre-aborted signal returns a closed stream immediately without registering in the hub or mutating refcounts.
      return new SessionWatchObserver(
        {
          conversationId,
          typeMask: resolved.typeMask,
          maxQueueItems: resolved.maxQueueItems,
          maxQueueBytes: resolved.maxQueueBytes,
          coalesceDeltas: resolved.coalesceDeltas,
          signal: resolved.signal,
        },
        null,
        () => undefined,
      );
    }

    let initial: WatchEvent | null = null;
    if (wantsSnapshot) {
      initial = {
        ...params.buildSnapshot(conversationId),
        type: 'snapshot',
      };
    } else if (conversationId !== undefined) {
      params.assertConversationExists?.(conversationId);
    }

    let observer!: SessionWatchObserver;
    observer = new SessionWatchObserver(
      {
        conversationId,
        typeMask: resolved.typeMask,
        maxQueueItems: resolved.maxQueueItems,
        maxQueueBytes: resolved.maxQueueBytes,
        coalesceDeltas: resolved.coalesceDeltas,
        signal: resolved.signal,
      },
      initial,
      () => {
        this.removeObserver(observer);
      },
    );
    this.addObserver(observer);
    return observer;
  }

  emit(event: WatchEvent): void {
    if (this.closed) return;
    const bit = watchTypeBit(event.type);
    if ((this.activeTypeMask & bit) === 0 || this.observers.size === 0) return;
    const cid = eventConversationId(event);
    let encoded: EncodedWatchEvent | null = null;
    const getEncoded = (): EncodedWatchEvent => {
      if (encoded === null) {
        const json = JSON.stringify(event);
        encoded = { json, bytes: Buffer.byteLength(json, 'utf8') };
      }
      return encoded;
    };
    for (const observer of [...this.observers]) {
      if (!observer.matchesBitAndCid(bit, cid)) continue;
      try {
        observer.pushEncoded(event, cid, getEncoded);
      } catch {
        // Isolate observer errors from runtime & durable commits.
      }
    }
  }

  /** Lazily project and fan out per-scope `activity` events ONLY for matching subscribers whose scope was touched. */
  emitActivity(
    touchedSessionWide: boolean,
    touchedCids: ReadonlySet<string>,
    projectActivity: (conversationId?: string) => ActivityView,
  ): void {
    if (this.closed || (this.activeTypeMask & ACTIVITY_TYPE_BIT) === 0 || this.observers.size === 0) return;
    const byScope = new Map<string | undefined, {
      readonly event: WatchEvent;
      encoded: EncodedWatchEvent | null;
    }>();
    for (const observer of [...this.observers]) {
      if (!observer.acceptsType('activity')) continue;
      const scope = observer.conversationId;
      if (scope !== undefined && !touchedSessionWide && !touchedCids.has(scope)) continue;
      try {
        let entry = byScope.get(scope);
        if (entry === undefined) {
          const event: WatchEvent = { ...projectActivity(scope), type: 'activity' };
          entry = { event, encoded: null };
          byScope.set(scope, entry);
        }
        const cached = entry;
        const getEncoded = (): EncodedWatchEvent => {
          if (cached.encoded === null) {
            const json = JSON.stringify(cached.event);
            cached.encoded = { json, bytes: Buffer.byteLength(json, 'utf8') };
          }
          return cached.encoded;
        };
        observer.pushEncoded(cached.event, undefined, getEncoded);
      } catch {
        // Isolate observer errors from durable commits.
      }
    }
  }

  close(): void {
    this.closed = true;
    for (const observer of [...this.observers]) {
      observer.close();
    }
    this.observers.clear();
    this.typeCounts.fill(0);
    this.activeTypeMask = 0;
  }

  private addObserver(observer: SessionWatchObserver): void {
    if (this.observers.has(observer)) return;
    this.observers.add(observer);
    const mask = observer.typeMask;
    for (let i = 0; i < WATCH_EVENT_TYPES.length; i += 1) {
      if ((mask & (1 << i)) !== 0) {
        const next = this.typeCounts[i]! + 1;
        this.typeCounts[i] = next;
        if (next === 1) {
          this.activeTypeMask |= 1 << i;
        }
      }
    }
  }

  private removeObserver(observer: SessionWatchObserver): void {
    if (!this.observers.delete(observer)) return;
    const mask = observer.typeMask;
    for (let i = 0; i < WATCH_EVENT_TYPES.length; i += 1) {
      if ((mask & (1 << i)) !== 0) {
        const next = this.typeCounts[i]! - 1;
        if (next <= 0) {
          this.typeCounts[i] = 0;
          this.activeTypeMask &= ~(1 << i);
        } else {
          this.typeCounts[i] = next;
        }
      }
    }
  }
}
