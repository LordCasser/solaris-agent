/** Bounded committed & transient observation stream for Session activity, deltas, turns, tools, HITL, and compaction. */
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
import { clone } from '../util/json.js';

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
  | (ActivityView & { readonly type: 'snapshot' | 'activity' })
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

export type WatchOptions = {
  readonly conversationId?: string;
  readonly signal?: AbortSignal;
};

export type WatchStream = AsyncIterableIterator<WatchEvent> & {
  return(): Promise<IteratorResult<WatchEvent>>;
};

export const MAX_WATCH_QUEUE = 128;
export const MAX_WATCH_QUEUE_BYTES = 1024 * 1024;

type QueuedWatchItem = {
  readonly event: WatchEvent;
  readonly bytes: number;
};

export class SessionWatchObserver implements WatchStream {
  private readonly queue: QueuedWatchItem[] = [];
  private queuedBytes = 0;
  private lastDeliveredSeq = 0;
  private waiter: (() => void) | null = null;
  private closed = false;
  private error: ServiceError | null = null;

  constructor(
    readonly conversationId: string | undefined,
    initial: WatchEvent,
    private readonly onDispose: () => void,
    signal?: AbortSignal,
  ) {
    const first = clone(initial);
    const firstBytes = Buffer.byteLength(JSON.stringify(first), 'utf8');
    this.queue.push({ event: first, bytes: firstBytes });
    this.queuedBytes = firstBytes;

    if (signal?.aborted) {
      this.close();
    } else if (signal !== undefined) {
      const onAbort = (): void => this.close();
      signal.addEventListener('abort', onAbort, { once: true });
      const prevDispose = this.onDispose;
      this.onDispose = () => {
        signal.removeEventListener('abort', onAbort);
        prevDispose();
      };
    }
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<WatchEvent> {
    return this;
  }

  push(event: WatchEvent): void {
    if (this.closed) return;
    const copy = clone(event);
    const bytes = Buffer.byteLength(JSON.stringify(copy), 'utf8');
    if (this.queue.length >= MAX_WATCH_QUEUE || this.queuedBytes + bytes > MAX_WATCH_QUEUE_BYTES) {
      this.queue.length = 0;
      this.queuedBytes = 0;
      this.fail(
        new ServiceError('slow-observer', 503, {
          constraint: 'observation',
          lastCommitSeq: this.lastDeliveredSeq,
        }),
      );
      return;
    }
    this.queue.push({ event: copy, bytes });
    this.queuedBytes += bytes;
    this.wake();
  }

  fail(error: ServiceError): void {
    if (this.closed) return;
    this.queue.length = 0;
    this.queuedBytes = 0;
    this.error = error;
    this.closed = true;
    this.onDispose();
    this.wake();
  }

  close(): void {
    if (this.closed) return;
    this.queue.length = 0;
    this.queuedBytes = 0;
    this.closed = true;
    this.onDispose();
    this.wake();
  }

  async next(): Promise<IteratorResult<WatchEvent>> {
    while (true) {
      if (this.queue.length > 0) {
        const item = this.queue.shift()!;
        this.queuedBytes = Math.max(0, this.queuedBytes - item.bytes);
        if ('commitSeq' in item.event && typeof item.event.commitSeq === 'number') {
          this.lastDeliveredSeq = Math.max(this.lastDeliveredSeq, item.event.commitSeq);
        }
        return { done: false, value: item.event };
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
    return { done: true, value: undefined };
  }

  private wake(): void {
    const fn = this.waiter;
    this.waiter = null;
    fn?.();
  }
}
