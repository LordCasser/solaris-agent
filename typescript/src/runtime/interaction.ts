/** Cohesive Layer 5 HITL runtime: persistent `InteractionChannel`, zero-slot `ask_user`, and `tool_approval` gate. */
import type { ApprovalEvaluationContext, ApprovalPolicy, ToolDefinition } from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import type { Change } from '../records/change.js';
import {
  interactionChange,
  interactionKey,
  isTerminalInteraction,
  loadPendingInteractions,
  parseInteraction,
  type InteractionKind,
  type InteractionRecord,
  type InteractionTimeoutBehavior,
} from '../records/interaction.js';
import { runDetachedFromCommitLock } from '../surface/concurrency.js';
import { newRef } from '../util/ids.js';
import { canPersist, clone, isJsonObject, sameJson } from '../util/json.js';
import { callLater, deadlineAfter, expired, millisecondsUntil, now, type Timer } from '../util/time.js';
import { argumentViolation, type Schema } from './tools/schema.js';

// ==================== `ask_user` Built-in Tool ====================

export const ASK_USER_TOOL_NAME = 'ask_user';

export type AskUserOption = {
  readonly id: string;
  readonly label: string;
  readonly description?: string;
};

export type AskUserArguments = {
  readonly question: string;
  readonly options?: readonly AskUserOption[];
  readonly multiSelect?: boolean;
  readonly timeoutMs?: number;
  readonly responseSchema?: Record<string, unknown>;
};

const ASK_USER_PARAMETERS = {
  type: 'object',
  properties: {
    question: { type: 'string', description: 'Concise question or clarification request for the human user.' },
    options: {
      type: 'array',
      description: 'Optional discrete choices for single-select or multi-select answers.',
      items: {
        type: 'object',
        properties: {
          id: { type: 'string' },
          label: { type: 'string' },
          description: { type: 'string' },
        },
        required: ['id', 'label'],
      },
    },
    multiSelect: { type: 'boolean', description: 'Whether the user may select multiple options.' },
    timeoutMs: { type: 'integer', description: 'Optional bounded timeout override in milliseconds.' },
  },
  required: ['question'],
};

export const ASK_USER_TOOL: ToolDefinition = {
  name: ASK_USER_TOOL_NAME,
  description:
    'Ask the human user a clarifying question or request a decision via the persistent InteractionChannel. '
    + 'Suspends without consuming a tool concurrency slot until the user replies or the bounded timeout expires.',
  parameters: ASK_USER_PARAMETERS,
  system: 'ask-user',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'unsafe',
  idempotent: false,
};

export function parseAskUserArguments(value: unknown): AskUserArguments {
  if (!isJsonObject(value)) throw new ServiceError('invalid-arguments');
  if (typeof value.question !== 'string' || value.question.trim().length === 0) {
    throw new ServiceError('invalid-arguments');
  }
  let options: AskUserOption[] | undefined;
  if (value.options !== undefined) {
    if (!Array.isArray(value.options) || value.options.length === 0) throw new ServiceError('invalid-arguments');
    const seen = new Set<string>();
    options = [];
    for (const item of value.options) {
      if (!isJsonObject(item) || typeof item.id !== 'string' || item.id === '' || seen.has(item.id)
        || typeof item.label !== 'string' || item.label === '') {
        throw new ServiceError('invalid-arguments');
      }
      if (item.description !== undefined && typeof item.description !== 'string') throw new ServiceError('invalid-arguments');
      seen.add(item.id);
      options.push({
        id: item.id,
        label: item.label,
        ...(item.description === undefined ? {} : { description: item.description }),
      });
    }
  }
  if (value.multiSelect !== undefined && typeof value.multiSelect !== 'boolean') {
    throw new ServiceError('invalid-arguments');
  }
  if (value.timeoutMs !== undefined && (typeof value.timeoutMs !== 'number' || !Number.isSafeInteger(value.timeoutMs) || value.timeoutMs < 1)) {
    throw new ServiceError('invalid-arguments');
  }
  if (value.responseSchema !== undefined && !isJsonObject(value.responseSchema)) {
    throw new ServiceError('invalid-arguments');
  }
  return {
    question: value.question.trim(),
    ...(options === undefined ? {} : { options }),
    ...(value.multiSelect === undefined ? {} : { multiSelect: value.multiSelect }),
    ...(value.timeoutMs === undefined ? {} : { timeoutMs: value.timeoutMs }),
    ...(value.responseSchema === undefined ? {} : { responseSchema: value.responseSchema }),
  };
}

/** Graceful default timeout receipt for `ask_user` so the model can finish without crashing the turn. */
export function askUserTimeoutReceipt(): { content: string; isError: boolean } {
  return {
    content: JSON.stringify({
      status: 'timed_out',
      answered: false,
      message: 'User did not respond within the timeout window. Proceed with conservative defaults or summarize pending assumptions.',
    }),
    isError: false,
  };
}

/** Fail-tool timeout receipt when `onAskTimeout === 'fail_tool'`. */
export function askUserFailTimeoutReceipt(): { content: string; isError: boolean } {
  return {
    content: JSON.stringify({
      error: 'ask_user_timed_out',
      message: 'User did not respond within the timeout window.',
    }),
    isError: true,
  };
}

// ==================== `tool_approval` Gate ====================

export type EvaluatedApproval =
  | { readonly action: 'allow' }
  | { readonly action: 'deny'; readonly reason: string }
  | { readonly action: 'require_approval'; readonly summary: string; readonly metadata?: Record<string, unknown> };

/** Evaluate effective approval policy (precedence: Tool > Profile > 'never') prior to writing `dispatchStarted: true`. */
export async function evaluateToolApproval(
  tool: ToolDefinition,
  preparedArgs: unknown,
  ctx: ApprovalEvaluationContext,
  profilePolicy?: ApprovalPolicy,
): Promise<EvaluatedApproval> {
  const policy = tool.approvalPolicy ?? profilePolicy;
  if (policy === undefined || policy === 'never') {
    return { action: 'allow' };
  }
  if (policy === 'always') {
    return {
      action: 'require_approval',
      summary: `Approve execution of tool "${tool.name}"`,
    };
  }
  try {
    const decision = await policy(clone(preparedArgs), ctx);
    if (typeof decision === 'boolean') {
      return decision
        ? { action: 'require_approval', summary: `Approve execution of tool "${tool.name}"` }
        : { action: 'allow' };
    }
    if (isJsonObject(decision)) {
      if (decision.status === 'allow') return { action: 'allow' };
      if (decision.status === 'deny') {
        return {
          action: 'deny',
          reason: typeof decision.reason === 'string' && decision.reason.length > 0
            ? decision.reason
            : 'Tool execution denied by approval policy.',
        };
      }
      if (decision.status === 'require_approval') {
        return {
          action: 'require_approval',
          summary: typeof decision.summary === 'string' && decision.summary.length > 0
            ? decision.summary
            : `Approve execution of tool "${tool.name}"`,
          ...(isJsonObject(decision.metadata) ? { metadata: clone(decision.metadata) } : {}),
        };
      }
    }
    return { action: 'deny', reason: 'Approval policy returned an invalid verdict.' };
  } catch (error) {
    return {
      action: 'deny',
      reason: error instanceof Error && error.message
        ? `Approval policy evaluation failed: ${error.message}`
        : 'Approval policy evaluation failed.',
    };
  }
}

export function approvalDeniedReceipt(reason?: string): string {
  return JSON.stringify({
    error: 'approval_denied',
    message: reason && reason.trim().length > 0
      ? `Tool call failed: approval denied (${reason.trim()}).`
      : 'Tool call failed: user denied tool approval.',
  });
}

export function approvalTimeoutReceipt(): string {
  return JSON.stringify({
    error: 'approval_timed_out',
    message: 'Tool call failed: user approval timed out.',
  });
}

// ==================== Persistent `InteractionChannel` ====================

const MAX_TIMER_MS = 2_147_483_647;

export type InteractionFilter = {
  readonly conversationId?: string;
  readonly kind?: InteractionKind;
};

export type InteractionSubscribeOptions = InteractionFilter & {
  readonly replayPending?: boolean;
  readonly signal?: AbortSignal;
};

export type AskUserResolution = {
  readonly kind?: 'ask_user';
  readonly answer?: string;
  readonly selectedOptionIds?: readonly string[];
  readonly data?: unknown;
};

export type ToolApprovalResolution = {
  readonly kind?: 'tool_approval';
  readonly approved: boolean;
  readonly reason?: string;
};

export type InteractionResolution = AskUserResolution | ToolApprovalResolution;

export type InteractionHook = (interaction: InteractionRecord) => void | Promise<void>;

export type InteractionChannel = {
  listPending(filter?: InteractionFilter): InteractionRecord[];
  get(interactionId: string): InteractionRecord | undefined;
  subscribe(options?: InteractionSubscribeOptions): AsyncIterable<InteractionRecord>;
  resolve(interactionId: string, resolution: InteractionResolution): Promise<InteractionRecord>;
};

type PendingWaiter = {
  readonly promise: Promise<InteractionRecord>;
  readonly resolve: (record: InteractionRecord) => void;
};

type Subscriber = {
  readonly filter: InteractionFilter;
  readonly queue: InteractionRecord[];
  notify: (() => void) | null;
  closed: boolean;
};

export type InteractionStorePort = {
  readonly sessionId: string;
  readonly onInteraction?: InteractionHook;
  commitChanges(changes: readonly Change[]): number;
  runWithLock<T>(fn: () => Promise<T>): Promise<T>;
  isConversationClosedOrClosing?(conversationId: string): boolean;
  onSettled?(record: InteractionRecord): void;
  onChanged?(conversationId: string): void;
};

function matchesFilter(record: InteractionRecord, filter: InteractionFilter): boolean {
  if (filter.conversationId !== undefined && record.conversationId !== filter.conversationId) return false;
  if (filter.kind !== undefined && record.kind !== filter.kind) return false;
  return true;
}

function validateAndNormalizeResolution(
  record: InteractionRecord,
  raw: unknown,
): Readonly<Record<string, unknown>> {
  if (!isJsonObject(raw)) {
    throw new ServiceError('invalid-interaction-resolution', 400, { interactionId: record.interactionId });
  }
  if (raw.kind !== undefined && raw.kind !== record.kind) {
    throw new ServiceError('invalid-interaction-resolution', 400, {
      interactionId: record.interactionId,
      expectedKind: record.kind,
      actualKind: raw.kind,
    });
  }

  if (record.kind === 'tool_approval') {
    if (typeof raw.approved !== 'boolean') {
      throw new ServiceError('invalid-interaction-resolution', 400, {
        interactionId: record.interactionId,
        field: 'approved',
      });
    }
    if (raw.reason !== undefined && typeof raw.reason !== 'string') {
      throw new ServiceError('invalid-interaction-resolution', 400, {
        interactionId: record.interactionId,
        field: 'reason',
      });
    }
    return clone({
      kind: 'tool_approval',
      approved: raw.approved,
      ...(raw.reason === undefined ? {} : { reason: raw.reason }),
    });
  }

  const hasAnswer = raw.answer !== undefined;
  const hasSelected = raw.selectedOptionIds !== undefined;
  const hasData = raw.data !== undefined;
  if (!hasAnswer && !hasSelected && !hasData) {
    throw new ServiceError('invalid-interaction-resolution', 400, {
      interactionId: record.interactionId,
      reason: 'empty-resolution',
    });
  }
  if (hasAnswer && typeof raw.answer !== 'string') {
    throw new ServiceError('invalid-interaction-resolution', 400, {
      interactionId: record.interactionId,
      field: 'answer',
    });
  }
  if (hasSelected) {
    if (!Array.isArray(raw.selectedOptionIds) || raw.selectedOptionIds.some(id => typeof id !== 'string' || id === '')) {
      throw new ServiceError('invalid-interaction-resolution', 400, {
        interactionId: record.interactionId,
        field: 'selectedOptionIds',
      });
    }
    const rawOptions = record.payload.options;
    if (Array.isArray(rawOptions)) {
      const validIds = new Set(
        rawOptions
          .filter((o): o is Record<string, unknown> => isJsonObject(o) && typeof o.id === 'string')
          .map(o => o.id as string),
      );
      for (const id of raw.selectedOptionIds as string[]) {
        if (!validIds.has(id)) {
          throw new ServiceError('invalid-interaction-resolution', 400, {
            interactionId: record.interactionId,
            field: 'selectedOptionIds',
            invalidOptionId: id,
          });
        }
      }
      const multi = record.payload.multiSelect === true;
      if (!multi && raw.selectedOptionIds.length > 1) {
        throw new ServiceError('invalid-interaction-resolution', 400, {
          interactionId: record.interactionId,
          field: 'selectedOptionIds',
          reason: 'multi-select-not-allowed',
        });
      }
    }
  }
  if (hasData) {
    if (!canPersist(raw.data)) {
      throw new ServiceError('invalid-interaction-resolution', 400, {
        interactionId: record.interactionId,
        field: 'data',
      });
    }
    const schema = record.payload.responseSchema;
    if (isJsonObject(schema)) {
      const violation = argumentViolation(schema as Schema, raw.data, 'data', '$');
      if (violation !== null) {
        throw new ServiceError('invalid-interaction-resolution', 400, {
          interactionId: record.interactionId,
          field: violation.field,
          expected: violation.expected,
        });
      }
    }
  }

  return clone({
    kind: 'ask_user',
    ...(hasAnswer ? { answer: raw.answer } : {}),
    ...(hasSelected ? { selectedOptionIds: [...(raw.selectedOptionIds as string[])] } : {}),
    ...(hasData ? { data: raw.data } : {}),
  });
}

export class InteractionChannelImpl implements InteractionChannel {
  private readonly records = new Map<string, InteractionRecord>();
  private backingRecords: ReadonlyMap<string, unknown> | null = null;
  private readonly waiters = new Map<string, PendingWaiter>();
  private readonly timers = new Map<string, Timer>();
  private readonly subscribers = new Set<Subscriber>();
  private closed = false;

  constructor(private readonly port: InteractionStorePort) {}

  hydrate(journalRecords: ReadonlyMap<string, unknown>): void {
    this.clearAllTimers();
    this.records.clear();
    this.backingRecords = journalRecords;
    const loaded = loadPendingInteractions(journalRecords);
    for (const [id, rec] of loaded) {
      this.records.set(id, clone(rec));
    }
  }

  private lookupRecord(interactionId: string): InteractionRecord | undefined {
    const cached = this.records.get(interactionId);
    if (cached !== undefined) return cached;
    if (this.backingRecords === null) return undefined;
    const raw = this.backingRecords.get(interactionKey(interactionId));
    if (raw === undefined) return undefined;
    return parseInteraction(interactionId, raw);
  }

  armPendingTimers(): void {
    if (this.closed) return;
    for (const rec of this.records.values()) {
      if (rec.status === 'pending') {
        this.armTimer(rec);
      }
    }
  }

  buildRecoveryExpiryChanges(): { changes: Change[]; expiredRecords: InteractionRecord[] } {
    const changes: Change[] = [];
    const expiredRecords: InteractionRecord[] = [];
    const stamp = now();
    for (const rec of this.records.values()) {
      if (rec.status !== 'pending') continue;
      if (expired(rec.expiresAt)) {
        const settled: InteractionRecord = {
          ...rec,
          status: 'expired',
          settledAt: stamp,
        };
        changes.push(interactionChange(settled));
        expiredRecords.push(settled);
      }
    }
    return { changes, expiredRecords };
  }

  adoptRecovered(expiredRecords: readonly InteractionRecord[]): void {
    for (const rec of expiredRecords) {
      this.records.set(rec.interactionId, clone(rec));
      this.clearTimer(rec.interactionId);
      this.wakeWaiter(rec);
      this.publishToSubscribers(rec);
      this.port.onSettled?.(clone(rec));
      this.port.onChanged?.(rec.conversationId);
    }
    this.armPendingTimers();
  }

  listPending(filter: InteractionFilter = {}): InteractionRecord[] {
    const out: InteractionRecord[] = [];
    for (const rec of this.records.values()) {
      if (rec.status !== 'pending') continue;
      if (!matchesFilter(rec, filter)) continue;
      out.push(clone(rec));
    }
    out.sort((a, b) => a.createdAt.localeCompare(b.createdAt) || a.interactionId.localeCompare(b.interactionId));
    return out;
  }

  get(interactionId: string): InteractionRecord | undefined {
    const rec = this.lookupRecord(interactionId);
    return rec === undefined ? undefined : clone(rec);
  }

  pendingCount(): number {
    let count = 0;
    for (const rec of this.records.values()) {
      if (rec.status === 'pending') count += 1;
    }
    return count;
  }

  subscribe(options: InteractionSubscribeOptions = {}): AsyncIterable<InteractionRecord> {
    const filter: InteractionFilter = {
      ...(options.conversationId === undefined ? {} : { conversationId: options.conversationId }),
      ...(options.kind === undefined ? {} : { kind: options.kind }),
    };
    const replayPending = options.replayPending !== false;
    const signal = options.signal;
    const self = this;

    return {
      [Symbol.asyncIterator](): AsyncIterator<InteractionRecord> {
        const sub: Subscriber = {
          filter,
          queue: replayPending ? self.listPending(filter) : [],
          notify: null,
          closed: self.closed || signal?.aborted === true,
        };
        if (!sub.closed) {
          self.subscribers.add(sub);
        }
        const onAbort = (): void => {
          sub.closed = true;
          self.subscribers.delete(sub);
          sub.notify?.();
          sub.notify = null;
        };
        if (signal !== undefined && !sub.closed) {
          signal.addEventListener('abort', onAbort, { once: true });
        }

        const cleanup = (): void => {
          sub.closed = true;
          self.subscribers.delete(sub);
          signal?.removeEventListener('abort', onAbort);
          sub.notify?.();
          sub.notify = null;
        };

        return {
          async next(): Promise<IteratorResult<InteractionRecord>> {
            while (true) {
              if (sub.queue.length > 0) {
                return { value: clone(sub.queue.shift()!), done: false };
              }
              if (sub.closed) {
                cleanup();
                return { value: undefined as unknown as InteractionRecord, done: true };
              }
              await new Promise<void>(resolve => {
                sub.notify = resolve;
              });
              sub.notify = null;
            }
          },
          async return(): Promise<IteratorResult<InteractionRecord>> {
            cleanup();
            return { value: undefined as unknown as InteractionRecord, done: true };
          },
        };
      },
    };
  }

  async createPending(params: {
    readonly conversationId: string;
    readonly turnId: string;
    readonly callRef: string;
    readonly kind: InteractionKind;
    readonly payload: Record<string, unknown>;
    readonly timeoutMs: number;
    readonly timeoutBehavior: InteractionTimeoutBehavior;
    readonly extraChanges?: readonly Change[];
    readonly buildExtraChanges?: (interactionId: string) => readonly Change[];
  }): Promise<{ readonly record: InteractionRecord; readonly settled: Promise<InteractionRecord> }> {
    const createdAt = now();
    const interactionId = newRef();
    const record: InteractionRecord = {
      interactionId,
      sessionId: this.port.sessionId,
      conversationId: params.conversationId,
      turnId: params.turnId,
      callRef: params.callRef,
      kind: params.kind,
      payload: clone(params.payload),
      createdAt,
      expiresAt: deadlineAfter(params.timeoutMs),
      timeoutBehavior: params.timeoutBehavior,
      status: 'pending',
    };

    let settled!: Promise<InteractionRecord>;

    await this.port.runWithLock(async () => {
      if (this.closed) throw new ServiceError('session-closed', 503);
      const extra = params.buildExtraChanges !== undefined
        ? params.buildExtraChanges(interactionId)
        : (params.extraChanges ?? []);
      const changes: Change[] = [
        ...extra,
        interactionChange(record),
      ];
      this.port.commitChanges(changes);
      this.records.set(record.interactionId, clone(record));
      settled = this.ensureWaiter(record.interactionId).promise;
    });

    this.armTimer(record);
    this.publishPending(record);
    return { record: clone(record), settled };
  }

  waitForSettlement(interactionId: string): Promise<InteractionRecord> {
    const existing = this.lookupRecord(interactionId);
    if (existing !== undefined && isTerminalInteraction(existing.status)) {
      return Promise.resolve(clone(existing));
    }
    return this.ensureWaiter(interactionId).promise;
  }

  async resolve(interactionId: string, resolution: InteractionResolution): Promise<InteractionRecord> {
    return await this.port.runWithLock(async () => {
      if (this.closed) throw new ServiceError('session-closed', 503);
      const current = this.lookupRecord(interactionId);
      if (current === undefined) {
        throw new ServiceError('interaction-not-found', 404, { interactionId });
      }
      const normalized = validateAndNormalizeResolution(current, resolution);

      if (current.status === 'resolved') {
        if (current.resolution !== undefined && sameJson(current.resolution, normalized)) {
          return clone(current);
        }
        throw new ServiceError('interaction-already-settled', 409, {
          interactionId,
          status: current.status,
        });
      }
      if (current.status === 'expired' || current.status === 'cancelled') {
        throw new ServiceError('interaction-already-settled', 409, {
          interactionId,
          status: current.status,
        });
      }

      if (this.port.isConversationClosedOrClosing?.(current.conversationId) === true) {
        throw new ServiceError('conversation-closed', 409, {
          conversationId: current.conversationId,
          interactionId,
        });
      }

      if (expired(current.expiresAt)) {
        const expiredRecord: InteractionRecord = {
          ...current,
          status: 'expired',
          settledAt: now(),
        };
        this.port.commitChanges([interactionChange(expiredRecord)]);
        this.records.set(interactionId, clone(expiredRecord));
        this.clearTimer(interactionId);
        this.wakeWaiter(expiredRecord);
        this.publishToSubscribers(expiredRecord);
        this.port.onSettled?.(clone(expiredRecord));
        this.port.onChanged?.(expiredRecord.conversationId);
        throw new ServiceError('interaction-already-settled', 409, {
          interactionId,
          status: 'expired',
        });
      }

      const settled: InteractionRecord = {
        ...current,
        status: 'resolved',
        resolution: normalized,
        settledAt: now(),
      };
      this.port.commitChanges([interactionChange(settled)]);
      this.records.set(interactionId, clone(settled));
      this.clearTimer(interactionId);
      this.wakeWaiter(settled);
      this.publishToSubscribers(settled);
      this.port.onSettled?.(clone(settled));
      this.port.onChanged?.(settled.conversationId);
      return clone(settled);
    });
  }

  prepareCancelForConversations(
    conversationIds: ReadonlySet<string>,
    reason: string,
  ): { readonly changes: Change[]; readonly cancelled: InteractionRecord[] } {
    const changes: Change[] = [];
    const cancelled: InteractionRecord[] = [];
    const stamp = now();
    for (const rec of this.records.values()) {
      if (rec.status !== 'pending') continue;
      if (!conversationIds.has(rec.conversationId)) continue;
      const updated: InteractionRecord = {
        ...rec,
        status: 'cancelled',
        settledAt: stamp,
        cancelReason: reason,
      };
      changes.push(interactionChange(updated));
      cancelled.push(updated);
    }
    return { changes, cancelled };
  }

  adoptCancelled(cancelled: readonly InteractionRecord[]): void {
    for (const rec of cancelled) {
      this.records.set(rec.interactionId, clone(rec));
      this.clearTimer(rec.interactionId);
      this.wakeWaiter(rec);
      this.publishToSubscribers(rec);
      this.port.onSettled?.(clone(rec));
      this.port.onChanged?.(rec.conversationId);
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.clearAllTimers();
    for (const sub of [...this.subscribers]) {
      sub.closed = true;
      sub.notify?.();
      sub.notify = null;
    }
    this.subscribers.clear();
  }

  private ensureWaiter(interactionId: string): PendingWaiter {
    let waiter = this.waiters.get(interactionId);
    if (waiter === undefined) {
      const { promise, resolve } = Promise.withResolvers<InteractionRecord>();
      waiter = { promise, resolve };
      this.waiters.set(interactionId, waiter);
    }
    return waiter;
  }

  private wakeWaiter(record: InteractionRecord): void {
    const waiter = this.waiters.get(record.interactionId);
    if (waiter !== undefined) {
      this.waiters.delete(record.interactionId);
      waiter.resolve(clone(record));
    }
  }

  private publishToSubscribers(record: InteractionRecord): void {
    const copy = clone(record);
    for (const sub of [...this.subscribers]) {
      if (sub.closed || !matchesFilter(copy, sub.filter)) continue;
      sub.queue.push(clone(copy));
      sub.notify?.();
      sub.notify = null;
    }
  }

  private publishPending(record: InteractionRecord): void {
    this.publishToSubscribers(record);
    this.port.onChanged?.(record.conversationId);
    const copy = clone(record);
    if (this.port.onInteraction !== undefined) {
      try {
        void Promise.resolve(this.port.onInteraction(clone(copy))).catch(() => undefined);
      } catch {
        // Ignore synchronous hook error.
      }
    }
  }

  private armTimer(record: InteractionRecord): void {
    if (this.closed) return;
    this.clearTimer(record.interactionId);
    if (this.port.isConversationClosedOrClosing?.(record.conversationId) === true) {
      return;
    }
    const remaining = millisecondsUntil(record.expiresAt);
    if (remaining <= 0) {
      void runDetachedFromCommitLock(() => this.expireInteraction(record.interactionId));
      return;
    }
    const step = Math.min(remaining, MAX_TIMER_MS);
    const timer = runDetachedFromCommitLock(() =>
      callLater(step, () => {
        this.timers.delete(record.interactionId);
        if (this.closed) return;
        const latest = this.records.get(record.interactionId);
        if (latest === undefined || latest.status !== 'pending') return;
        if (expired(latest.expiresAt)) {
          void this.expireInteraction(record.interactionId);
        } else {
          this.armTimer(latest);
        }
      }),
    );
    this.timers.set(record.interactionId, timer);
  }

  private clearTimer(interactionId: string): void {
    const timer = this.timers.get(interactionId);
    if (timer !== undefined) {
      this.timers.delete(interactionId);
      timer.cancel();
    }
  }

  private clearAllTimers(): void {
    for (const timer of this.timers.values()) {
      timer.cancel();
    }
    this.timers.clear();
  }

  private async expireInteraction(interactionId: string): Promise<void> {
    if (this.closed) return;
    try {
      await this.port.runWithLock(async () => {
        if (this.closed) return;
        const current = this.records.get(interactionId);
        if (current === undefined || current.status !== 'pending') return;
        if (this.port.isConversationClosedOrClosing?.(current.conversationId) === true) {
          this.clearTimer(interactionId);
          return;
        }
        if (!expired(current.expiresAt)) {
          this.armTimer(current);
          return;
        }
        const settled: InteractionRecord = {
          ...current,
          status: 'expired',
          settledAt: now(),
        };
        this.port.commitChanges([interactionChange(settled)]);
        this.records.set(interactionId, clone(settled));
        this.clearTimer(interactionId);
        this.wakeWaiter(settled);
        this.publishToSubscribers(settled);
        this.port.onSettled?.(clone(settled));
        this.port.onChanged?.(settled.conversationId);
      });
    } catch {
      // Session may have closed concurrently; ignore teardown errors.
    }
  }
}
