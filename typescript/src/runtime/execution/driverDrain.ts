/** Idle/post-turn strict persisted-FIFO directive queue draining and wakeup scheduling (Layer 4). */
import {
  compactReclaimedPendingDirective,
  conversationChange,
  loadQueuedPendingDirectives,
  type ActiveBinding,
  type ConversationRecord,
  type SessionMetaRecord,
  pendingDirectiveChange,
} from '../../records/conversation.js';
import {
  isOpenDelegationStatus,
  loadDelegationByRef,
  type DelegationRecord,
} from '../../records/delegation.js';
import type { Change } from '../../storage/journal.js';
import type { BindingFallbackReason } from '../../surface/bindingFallback.js';
import { runDetachedFromCommitLock } from '../../surface/concurrency.js';
import type { HostSurfaceSnapshot } from '../../surface/snapshot.js';
import { newRef } from '../../util/ids.js';
import { clone } from '../../util/json.js';
import { now } from '../../util/time.js';
import { hasIdleWakeableInbox } from '../collaboration/inbox.js';
import { applyDirectiveToConv, hasDirectiveMessage } from './boundary.js';
import type {
  DriverExecutionContext,
  PendingDirectiveItem,
  ReducedBehaviorSet,
} from './types.js';

export type DriverLoopStartOptions = {
  readonly resumeExistingTurn?: boolean;
  readonly openingDirective?: PendingDirectiveItem;
  readonly openingDelegation?: { readonly item: PendingDirectiveItem; readonly record: DelegationRecord };
  readonly preAppliedConv?: ConversationRecord;
  readonly preChanges?: readonly Change[];
  readonly prePendingMeta?: SessionMetaRecord | null;
  readonly preFallbackReason?: BindingFallbackReason;
  readonly buildExtraChanges?: (turnId: string, binding: ActiveBinding) => readonly Change[];
};

export interface DriverDrainContext extends DriverExecutionContext {
  drainPromise: Promise<void> | null;
  drainNeedsRescan: boolean;
  syncFromRecord(): void;
  pruneSettledQueues(settledRequestIds: ReadonlySet<string>): void;
  wakeIdleWaiters(): void;
  hasPendingAskUser(): boolean;
  resolveBindingForDriver(
    conv: ConversationRecord,
    surface: HostSurfaceSnapshot,
  ): { readonly conv: ConversationRecord; readonly fallbackReason?: BindingFallbackReason };
  startLoop(requestId: string, options?: DriverLoopStartOptions): string;
}

/** Synchronously schedule post-turn / idle FIFO queue drain with tracked `drainPromise` (awaited by `whenIdle()`). */
export function scheduleDriverDrain(ctx: DriverDrainContext): void {
  if (ctx.drainPromise !== null) {
    ctx.drainNeedsRescan = true;
    return;
  }
  let p!: Promise<void>;
  p = runDetachedFromCommitLock(async () => {
    try {
      do {
        ctx.drainNeedsRescan = false;
        await ctx.host.runWithCommitLock(async () => {
          drainDriverFollowUpsLocked(ctx);
        });
      } while (
        ctx.drainNeedsRescan
        && ctx.loopPromise === null
        && !ctx.host.sessionSignal.aborted
        && ctx.pendingCancel === null
      );
    } catch {
      // Isolate background drain errors from unhandledRejection.
    } finally {
      if (ctx.drainPromise === p) {
        ctx.drainPromise = null;
      }
      if (ctx.loopPromise === null && ctx.drainPromise === null) {
        ctx.wakeIdleWaiters();
      }
    }
  });
  ctx.drainPromise = p;
}

/** Atomically drain leading binding-only queued directives in strict persisted FIFO order inside an already-held `commitMutex`.
 *  - Consecutive leading binding-only directives apply sequentially onto `activeBinding` without launching ghost turns.
 *  - If followed by a `message` directive or queued delegation: opens ONE single Turn with all merged bindings.
 *  - Else if a `wake: 'always'` queued inbox exists (and no pending `ask_user`): opens ONE inbox Turn with merged bindings.
 *  - Else if `absorbedCount > 0`: stays `idle`, commits with `{ safePoint: true }` (`pointReady`-gated), zero turn events. */
export function drainDriverFollowUpsLocked(ctx: DriverDrainContext): string | null {
  if (
    ctx.loopPromise !== null
    || ctx.host.sessionSignal.aborted
    || ctx.pendingCancel !== null
    || ctx.host.isClosing(ctx.host.conversationId)
  ) {
    return null;
  }
  if (!ctx.host.isCompatible()) {
    return null;
  }
  const fresh = ctx.host.getConversation(ctx.host.conversationId);
  if (fresh === undefined || fresh.lifecycle !== 'idle') {
    return null;
  }

  // Strict persisted FIFO order on `idle` (no secondary control-type re-sorting).
  const durableQueued = loadQueuedPendingDirectives(ctx.host.records, ctx.host.conversationId);
  const stamp = now();
  const liveSurface = ctx.host.getSurface();
  const catalog = liveSurface.modelCatalog;
  let fallbackReason: BindingFallbackReason | undefined;
  let updConv: ConversationRecord = fresh;
  const initFb = ctx.resolveBindingForDriver(updConv, liveSurface);
  updConv = initFb.conv;
  if (initFb.fallbackReason !== undefined) fallbackReason = initFb.fallbackReason;
  const metaBox: { current: SessionMetaRecord | null } = { current: null };
  const changes: Change[] = [];
  let absorbedCount = 0;
  let nextMessageItem: PendingDirectiveItem | null = null;
  let nextDelegationItem: { readonly item: PendingDirectiveItem; readonly record: DelegationRecord } | null = null;
  const settledRequestIds = new Set<string>();

  for (const rec of durableQueued) {
    const item: PendingDirectiveItem = {
      requestId: rec.requestId,
      control: rec.control,
      reduced: clone(rec.reduced) as ReducedBehaviorSet,
      nextBinding: clone(rec.nextBinding),
      ...(rec.nextMaxSessionTokens === undefined ? {} : { nextMaxSessionTokens: rec.nextMaxSessionTokens }),
      ...(rec.delegation === undefined ? {} : { delegation: clone(rec.delegation) }),
      ...(rec.reclaimQueuedInputs === undefined ? {} : { reclaimQueuedInputs: rec.reclaimQueuedInputs }),
      ...(rec.cancelRunningTools === undefined ? {} : { cancelRunningTools: rec.cancelRunningTools }),
      ...(rec.discardUncommittedDraft === undefined ? {} : { discardUncommittedDraft: rec.discardUncommittedDraft }),
    };
    if (rec.delegation !== undefined) {
      const delRec = loadDelegationByRef(ctx.host.records, rec.delegation.delegationRef);
      if (delRec === null || !isOpenDelegationStatus(delRec.status)) {
        changes.push(pendingDirectiveChange(compactReclaimedPendingDirective(rec, stamp)));
        settledRequestIds.add(rec.requestId);
        absorbedCount += 1;
        continue;
      }
      nextDelegationItem = { item, record: delRec };
      settledRequestIds.add(rec.requestId);
      break;
    }
    if (!hasDirectiveMessage(item.reduced)) {
      if (Object.keys(item.reduced).length > 0) {
        updConv = {
          ...applyDirectiveToConv(
            ctx,
            updConv,
            item,
            changes,
            updConv.messageCount,
            stamp,
            undefined,
            metaBox,
            catalog,
          ),
          lifecycle: 'idle',
          pauseReason: undefined,
          pauseNote: undefined,
          activeTurnId: null,
        };
        const stepFb = ctx.resolveBindingForDriver(updConv, liveSurface);
        updConv = stepFb.conv;
        if (stepFb.fallbackReason !== undefined) fallbackReason = stepFb.fallbackReason;
      }
      changes.push(pendingDirectiveChange({ ...rec, status: 'included', settledAt: stamp }));
      settledRequestIds.add(rec.requestId);
      absorbedCount += 1;
      continue;
    }
    nextMessageItem = item;
    settledRequestIds.add(rec.requestId);
    break;
  }

  if (nextDelegationItem !== null) {
    const turnId = ctx.startLoop(nextDelegationItem.item.requestId, {
      openingDelegation: nextDelegationItem,
      preAppliedConv: updConv,
      preChanges: changes,
      prePendingMeta: metaBox.current,
      preFallbackReason: fallbackReason,
    });
    ctx.pruneSettledQueues(settledRequestIds);
    return turnId;
  }

  if (nextMessageItem !== null) {
    const turnId = ctx.startLoop(nextMessageItem.requestId, {
      openingDirective: nextMessageItem,
      preAppliedConv: updConv,
      preChanges: changes,
      prePendingMeta: metaBox.current,
      preFallbackReason: fallbackReason,
    });
    ctx.pruneSettledQueues(settledRequestIds);
    return turnId;
  }

  const canWakeInbox = hasIdleWakeableInbox(ctx.host.records, fresh.conversationId) && !ctx.hasPendingAskUser();
  if (canWakeInbox) {
    const turnId = ctx.startLoop(newRef(), {
      preAppliedConv: updConv,
      preChanges: changes,
      prePendingMeta: metaBox.current,
      preFallbackReason: fallbackReason,
    });
    ctx.pruneSettledQueues(settledRequestIds);
    return turnId;
  }

  if (absorbedCount > 0) {
    changes.push(conversationChange(updConv));
    const fallbackReasons = fallbackReason === undefined
      ? undefined
      : new Map<string, BindingFallbackReason>([[fresh.conversationId, fallbackReason]]);
    ctx.host.commitChanges(changes, {
      safePoint: true,
      ...(fallbackReasons === undefined ? {} : { fallbackReasons }),
    });
    if (metaBox.current !== null) ctx.host.adoptMeta(metaBox.current);
    ctx.host.adoptConversation(updConv);
    ctx.phaseValue = 'Idle';
    ctx.pruneSettledQueues(settledRequestIds);
    ctx.host.onStateChanged?.();
    return null;
  }

  // No durable queued directives and no wakeable inbox: ensure stale in-memory queues match durable state.
  ctx.followUpQueue.length = 0;
  ctx.steerQueue.length = 0;
  ctx.pendingInterrupt = null;
  return null;
}

/** Auto-wake an `idle` conversation, wake a `Paused` conversation, or drain recovered queued directives. */
export function wakeDriverForPendingWork(
  ctx: DriverDrainContext,
  reason: 'inbox' | 'resume' | 'queued',
  options?: {
    readonly requestId?: string;
    readonly buildExtraChanges?: (turnId: string) => readonly Change[];
  },
): string | null {
  const conv = ctx.host.getConversation(ctx.host.conversationId);
  if (conv === undefined || conv.lifecycle === 'closed' || ctx.host.isClosing(ctx.host.conversationId)) return null;
  if (ctx.loopPromise !== null) {
    ctx.notifyBoundary();
    return ctx.activeTurnId;
  }
  if (reason === 'inbox' && conv.lifecycle !== 'idle') return null;
  if (reason === 'queued') {
    return drainDriverFollowUpsLocked(ctx);
  }
  if (reason === 'resume') {
    if (conv.lifecycle === 'paused') {
      return ctx.startLoop(newRef(), { resumeExistingTurn: true });
    }
    if (conv.lifecycle === 'idle') {
      return drainDriverFollowUpsLocked(ctx);
    }
    return null;
  }
  return ctx.startLoop(options?.requestId ?? newRef(), {
    resumeExistingTurn: false,
    ...(options?.buildExtraChanges === undefined ? {} : { buildExtraChanges: tid => options.buildExtraChanges!(tid) }),
  });
}
