/** Built-in `conversation_observe` inspector and zero-slot `SuspendWait` observer (Layer 3). */
import type { ReasoningEffort } from '../../definitions/configOptions.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ConversationRecord, TurnRecord } from '../../records/conversation.js';
import type { TaskBoardSummary } from '../../records/taskBoard.js';
import { isJsonObject } from '../../util/json.js';
import { callLater, epochMs, expired, isoAt, millisecondsUntil, now, type Timer } from '../../util/time.js';
import type { DependencyWaitGraph } from './waitGraph.js';

const DEFAULT_OBSERVE_TIMEOUT_MS = 30_000;
const MAX_OBSERVE_TIMEOUT_MS = 3_600_000;

export type ObserveArguments = {
  readonly conversationIds?: readonly string[];
  readonly wait: boolean;
  readonly timeoutMs: number;
};

export function parseObserveArguments(value: unknown): ObserveArguments {
  if (!isJsonObject(value)) throw new ServiceError('invalid-arguments');
  let conversationIds: string[] | undefined;
  if (value.conversationIds !== undefined) {
    if (!Array.isArray(value.conversationIds) || value.conversationIds.length === 0
      || value.conversationIds.some(id => typeof id !== 'string' || id.trim().length === 0)) {
      throw new ServiceError('invalid-arguments');
    }
    conversationIds = [...new Set(value.conversationIds.map(id => (id as string).trim()))];
  }
  if (value.wait !== undefined && typeof value.wait !== 'boolean') {
    throw new ServiceError('invalid-arguments');
  }
  let timeoutMs = DEFAULT_OBSERVE_TIMEOUT_MS;
  if (value.timeoutMs !== undefined) {
    if (typeof value.timeoutMs !== 'number' || !Number.isSafeInteger(value.timeoutMs)
      || value.timeoutMs < 1 || value.timeoutMs > MAX_OBSERVE_TIMEOUT_MS) {
      throw new ServiceError('invalid-arguments');
    }
    timeoutMs = value.timeoutMs;
  }
  return {
    ...(conversationIds === undefined ? {} : { conversationIds }),
    wait: value.wait === true,
    timeoutMs,
  };
}

export type ObserveItem = {
  readonly conversationId: string;
  readonly parentId: string | null;
  readonly profileKey: string;
  readonly model: string;
  readonly effort?: ReasoningEffort;
  readonly lifecycle: ConversationRecord['lifecycle'];
  readonly acceptsSend: boolean;
  readonly closedAt?: string;
  readonly pauseReason?: ConversationRecord['pauseReason'];
  readonly pauseNote?: string;
  readonly activeTurnId: string | null;
  readonly lastTurnId?: string;
  readonly lastTurnStatus?: TurnRecord['status'];
  readonly lastTurnOutput?: unknown;
  readonly lastTurnError?: TurnRecord['error'];
  readonly lastAssistantPreview?: string;
  readonly activeHeadline?: string | null;
  readonly taskBoard?: TaskBoardSummary;
};

export type ObserveWakeReason =
  | 'snapshot'
  | 'settled'
  | 'reparented'
  | 'inbox'
  | 'boundary'
  | 'timeout';

export type ObservePort = {
  readonly callerId: string;
  readonly signal: AbortSignal;
  readonly waitGraph: DependencyWaitGraph;
  resolveTargetIds(requested?: readonly string[]): string[];
  snapshotItem(conversationId: string): ObserveItem | undefined;
  hasUnseenSettledDelegation?(targetIds: readonly string[]): boolean;
  hasQueuedInbox(conversationId: string): boolean;
  hasExternalBoundary(): boolean;
  onExternalBoundary(wake: () => void): () => void;
};

/** Inspect target conversations (`wait: false`) or suspend zero-slot (`wait: true`)
 *  with synchronous `DependencyWaitGraph` deadlock prevention and 4 wake sources.
 *
 *  `preAcquiredRelease` allows the caller (`BatchAdmit`) to acquire the WaitGraph edge
 *  synchronously before async dispatch begins, guaranteeing deterministic cycle detection. */
export async function runConversationObserve(
  args: ObserveArguments,
  port: ObservePort,
  preAcquiredRelease?: () => void,
): Promise<{ readonly reason: ObserveWakeReason; readonly conversations: readonly ObserveItem[] }> {
  const targetIds = port.resolveTargetIds(args.conversationIds);
  for (const id of targetIds) {
    if (port.snapshotItem(id) === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: id });
    }
  }

  const collect = (): ObserveItem[] =>
    targetIds
      .map(id => port.snapshotItem(id))
      .filter((item): item is ObserveItem => item !== undefined);

  if (!args.wait || targetIds.length === 0) {
    preAcquiredRelease?.();
    return { reason: 'snapshot', conversations: collect() };
  }

  const releaseEdge = preAcquiredRelease ?? port.waitGraph.tryAcquireWaitEdge(port.callerId, targetIds, { includeDelegations: true });
  try {
    const initialParents = new Map<string, string | null>();
    for (const item of collect()) {
      initialParents.set(item.conversationId, item.parentId);
    }

    const waitUntil = isoAt(epochMs(now()) + args.timeoutMs);

    while (true) {
      if (port.signal.aborted) {
        throw new ServiceError('cancelled', 499);
      }
      const items = collect();
      // Wake source 1: any target settled (idle / paused / closed)
      if (items.some(item => item.lifecycle !== 'active')) {
        return { reason: 'settled', conversations: items };
      }
      // Wake source 1b: any target reparented
      if (items.some(item => initialParents.get(item.conversationId) !== item.parentId)) {
        return { reason: 'reparented', conversations: items };
      }
      // Wake source 1c: any unseen settled delegation owned by caller's active turn targeting targetIds
      if (port.hasUnseenSettledDelegation?.(targetIds) === true) {
        return { reason: 'settled', conversations: items };
      }
      // Wake source 2: inbound cross-conversation `send` for caller
      if (port.hasQueuedInbox(port.callerId)) {
        return { reason: 'inbox', conversations: items };
      }
      // Wake source 3: external `steer` / `interrupt` boundary
      if (port.hasExternalBoundary()) {
        return { reason: 'boundary', conversations: items };
      }
      // Wake source 4: `timeoutMs`
      if (expired(waitUntil)) {
        return { reason: 'timeout', conversations: items };
      }

      const { promise, resolve } = Promise.withResolvers<void>();
      let timer: Timer | undefined;
      const wake = (): void => resolve();
      const offGraph = port.waitGraph.subscribe(wake);
      const offBoundary = port.onExternalBoundary(wake);
      port.signal.addEventListener('abort', wake, { once: true });
      const remaining = Math.max(0, millisecondsUntil(waitUntil));
      timer = callLater(remaining, wake);
      try {
        await promise;
      } finally {
        timer.cancel();
        offGraph();
        offBoundary();
        port.signal.removeEventListener('abort', wake);
      }
    }
  } finally {
    releaseEdge();
  }
}
