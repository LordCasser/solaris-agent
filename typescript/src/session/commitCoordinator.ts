/** Session journal commit pipeline (binding auto-sync, timeline decoration, watch publishing) and atomic `resume` / `resumeAll` coordination (Layer 5). */
import { resolveEffectiveMaxSessionTokens } from '../definitions/profile.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ActivityView } from '../observation/activity.js';
import { confirmedSessionTokensLowerBound } from '../observation/usage.js';
import type { WatchHub } from '../observation/watch.js';
import { ATTEMPT_PREFIX } from '../records/attempt.js';
import { BINDING_KEY, bindingRecord } from '../records/binding.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  CONVERSATION_PREFIX,
  loadQueuedPendingDirectives,
  parseConversationRecord,
  type ActiveBinding,
  type ConversationRecord,
} from '../records/conversation.js';
import { OverlayRecords } from '../records/metaIndex.js';
import { hasIdleWakeableInbox } from '../runtime/collaboration/inbox.js';
import { isSessionTokenWatermarkReached } from '../runtime/execution/quotas.js';
import { preparePausedUnpairedHitlForResume, type PausedUnpairedHitlPlan } from '../runtime/execution/recoveryHitl.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import type { InteractionChannelImpl } from '../runtime/interaction.js';
import type { Change, Journal } from '../storage/journal.js';
import type { LazyBranchView } from '../storage/secondaryIndex.js';
import {
  resolveExecutionBindingOrThrow,
  type BindingFallbackPolicy,
  type BindingFallbackReason,
} from '../surface/bindingFallback.js';
import type { CommitMutex } from '../surface/concurrency.js';
import {
  extractActiveBranchImplementationSeeds,
  type ActiveBranchImplementationSeeds,
} from '../surface/implementation.js';
import type { HostSurfaceSnapshot } from '../surface/snapshot.js';
import { isJsonObject } from '../util/json.js';
import { now } from '../util/time.js';
import type { AttemptObservations } from './attempts.js';
import type { ResumeResult } from './conversationHandle.js';
import { publishSessionWatchEvents } from './events.js';
import type { ConversationRegistry } from './registry.js';
import { decorateTimeline } from './timeline.js';

export type CommitCoordinatorContext = {
  readonly sessionId: string;
  readonly journal: Journal;
  readonly branchRecords: LazyBranchView;
  readonly observations: AttemptObservations;
  readonly watchHub: WatchHub;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  readonly lastPublishedConvState: Map<string, string>;
  readonly bindingFallback: BindingFallbackPolicy;
  isClosed(): boolean;
  isCompatible(): boolean;
  getSurface(): HostSurfaceSnapshot;
  getAvailableHash(): string;
  setAvailableHash(hash: string): void;
  computeAvailableHash(seeds: ActiveBranchImplementationSeeds): string;
  activity(conversationId?: string): ActivityView;
};

export type SessionCommitOptions = {
  readonly safePoint?: boolean;
  readonly emitWatch?: boolean;
  readonly fallbackReasons?: ReadonlyMap<string, BindingFallbackReason>;
};

/** Commit a change batch to the Session journal with active-branch binding sync, timeline decoration, and WatchStream publishing. */
export function executeSessionCommit(
  ctx: CommitCoordinatorContext,
  changes: readonly Change[],
  options?: SessionCommitOptions,
): number {
  if (ctx.isClosed()) throw new ServiceError('session-closed', 503);
  let effectiveChanges: readonly Change[] = changes;
  let pendingNextAvailableHash: string | undefined;
  const touchesConversation = changes.some(c => c.id.startsWith(CONVERSATION_PREFIX));
  const hasExplicitBinding = changes.some(c => c.id === BINDING_KEY);
  if (touchesConversation && !hasExplicitBinding && ctx.isCompatible()) {
    const candRecords = new OverlayRecords(ctx.branchRecords, changes);
    const surface = ctx.getSurface();
    const seeds = extractActiveBranchImplementationSeeds(candRecords, surface.defaultProfileId, {
      surface,
      policy: ctx.bindingFallback,
      sessionId: ctx.sessionId,
      phase: 'execution',
    });
    const nextHash = ctx.computeAvailableHash(seeds);
    if (nextHash !== ctx.getAvailableHash()) {
      effectiveChanges = [...changes, { id: BINDING_KEY, value: bindingRecord(nextHash, now()) }];
      pendingNextAvailableHash = nextHash;
    }
  }

  const decorated = decorateTimeline(
    ctx.journal.records,
    ctx.branchRecords,
    ctx.journal.seq + 1,
    effectiveChanges,
    options?.safePoint ? 'quiescent-turn' : undefined,
  );
  const shouldEmitWatch = options?.emitWatch !== false && ctx.watchHub.hasSubscribers();
  let prevAttemptStatuses: Map<string, string | undefined> | undefined;
  let prevConvBindings: Map<string, ActiveBinding | undefined> | undefined;
  if (shouldEmitWatch) {
    const wantsUsage = ctx.watchHub.hasSubscribersFor('usage');
    const wantsBinding = ctx.watchHub.hasSubscribersFor('conversation_binding');
    if (wantsUsage || wantsBinding) {
      const metaView = wantsUsage ? getBranchMetaView(ctx.branchRecords) : undefined;
      for (const ch of decorated.changes) {
        if (wantsUsage && ch.id.startsWith(ATTEMPT_PREFIX)) {
          prevAttemptStatuses ??= new Map<string, string | undefined>();
          if (metaView?.attemptByKey !== undefined) {
            prevAttemptStatuses.set(ch.id, metaView.attemptByKey(ch.id)?.meta.status);
          } else {
            const prev = ctx.branchRecords.get(ch.id);
            prevAttemptStatuses.set(
              ch.id,
              isJsonObject(prev) && typeof prev.status === 'string' ? prev.status : undefined,
            );
          }
          continue;
        }
        if (wantsBinding && ch.id.startsWith(CONVERSATION_PREFIX)) {
          const cid = ch.id.slice(CONVERSATION_PREFIX.length);
          prevConvBindings ??= new Map<string, ActiveBinding | undefined>();
          const prevRaw = ctx.branchRecords.get(ch.id);
          prevConvBindings.set(
            cid,
            prevRaw === undefined ? undefined : parseConversationRecord(cid, prevRaw).activeBinding,
          );
        }
      }
    }
  }
  let seq = ctx.journal.seq;
  let appendedBatch: readonly Change[] = decorated.changes;
  ctx.observations.append(decorated.changes, batch => {
    appendedBatch = batch;
    seq = ctx.journal.append(batch);
  });
  if (pendingNextAvailableHash !== undefined) {
    ctx.setAvailableHash(pendingNextAvailableHash);
  }
  ctx.branchRecords.addCommitSeq(seq);
  ctx.observations.settle(appendedBatch, ctx.branchRecords);
  if (
    ctx.lastPublishedConvState.size > 0
    && (!shouldEmitWatch || !ctx.watchHub.hasSubscribersFor('conversation_state'))
  ) {
    ctx.lastPublishedConvState.clear();
  }
  if (shouldEmitWatch) {
    publishSessionWatchEvents(
      {
        watchHub: ctx.watchHub,
        drivers: ctx.drivers,
        lastPublishedConvState: ctx.lastPublishedConvState,
        getBranchRecords: () => ctx.branchRecords,
        activity: cid => ctx.activity(cid),
      },
      seq,
      appendedBatch,
      prevAttemptStatuses,
      prevConvBindings,
      options?.fallbackReasons,
    );
  }
  return seq;
}

export type ResumeCoordinatorContext = {
  readonly sessionId: string;
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  readonly interactionChannel: InteractionChannelImpl;
  readonly bindingFallback: BindingFallbackPolicy;
  requireOpen(): void;
  requireCompatible(): void;
  isClosing(conversationId: string): boolean;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  getSurface(): HostSurfaceSnapshot;
  ensureDriver(conversationId: string): ConversationTurnDriver;
};

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function hasIdleDrainableWork(
  records: ReadonlyMap<string, unknown>,
  interactions: InteractionChannelImpl,
  cid: string,
): boolean {
  if (loadQueuedPendingDirectives(records, cid).length > 0) return true;
  if (!hasIdleWakeableInbox(records, cid)) return false;
  return !interactions.listPending({ conversationId: cid }).some(item => item.kind === 'ask_user');
}

type PreflightedPausedTarget = {
  readonly conv: ConversationRecord;
  readonly resolvedBinding: ActiveBinding;
  readonly fallbackReason?: BindingFallbackReason;
  readonly hitlPlan: PausedUnpairedHitlPlan;
};

/** Single-target `session.resume(conversationId?)` defaulting strictly to `foregroundConversationId`. */
export async function executeSessionResume(
  ctx: ResumeCoordinatorContext,
  conversationId?: string,
): Promise<ResumeResult> {
  ctx.requireOpen();
  ctx.requireCompatible();

  while (true) {
    let unwindingLoop: Promise<void> | null = null;
    const outcome = await ctx.commitMutex.run(async (): Promise<ResumeResult | null> => {
      ctx.requireOpen();
      ctx.requireCompatible();

      const cid = conversationId ?? ctx.registry.foregroundConversationId;
      const conv = ctx.registry.peek(cid);
      if (conv === undefined) {
        throw new ServiceError('conversation-not-found', 404, { conversationId: cid });
      }
      if (ctx.isClosing(cid) || conv.lifecycle === 'closed') {
        throw new ServiceError('conversation-closed', 409, { conversationId: cid });
      }

      // Quiesce any unwinding `paused` driver outside `commitMutex` before committing `paused -> active`
      // (strictly NEVER awaits an `active` driver).
      if (conv.lifecycle === 'paused') {
        const existingDriver = ctx.drivers.get(cid);
        if (existingDriver !== undefined && existingDriver.isRunning && existingDriver.loopPromise !== null) {
          unwindingLoop = existingDriver.loopPromise;
          return null;
        }
      }

      const branchRecords = ctx.getBranchRecords();
      if (conv.lifecycle === 'idle' && hasIdleDrainableWork(branchRecords, ctx.interactionChannel, cid)) {
        const driver = ctx.ensureDriver(cid);
        driver.syncFromRecord();
        driver.scheduleDrain();
        return { conversationId: cid, status: 'draining' };
      }
      if (conv.lifecycle !== 'paused') {
        throw new ServiceError('not-paused', 409, { conversationId: cid, lifecycle: conv.lifecycle });
      }

      const surface = ctx.getSurface();
      const profile = surface.profiles.get(conv.profileKey);
      if (profile === undefined) {
        throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });
      }

      if (conv.pauseReason === 'quota_paused') {
        const limit = resolveEffectiveMaxSessionTokens(ctx.registry.meta.maxSessionTokens, profile);
        const actual = confirmedSessionTokensLowerBound(branchRecords);
        if (isSessionTokenWatermarkReached(actual, limit)) {
          throw new ServiceError('session-token-quota-reached', 429, { limit, actual });
        }
      }

      const fb = resolveExecutionBindingOrThrow({
        surface,
        policy: ctx.bindingFallback,
        sessionId: ctx.sessionId,
        conversationId: cid,
        profileId: conv.profileKey,
        currentBinding: conv.activeBinding,
      });
      const stamp = now();
      const hitlPlan = preparePausedUnpairedHitlForResume({
        records: branchRecords,
        interactionChannel: ctx.interactionChannel,
        conv,
        cancelRunningTools: false,
        stamp,
      });

      const driver = ctx.ensureDriver(cid);
      const committed = driver.commitPausedResumeLocked({
        conv,
        resolvedBinding: fb.binding,
        fallbackReason: fb.fallbackReason,
        hitlPlan,
        stamp,
      });
      committed.launch();
      return { conversationId: cid, turnId: committed.turnId, status: 'resumed' };
    });
    if (outcome !== null) return outcome;
    if (unwindingLoop !== null) {
      await (unwindingLoop as Promise<void>).catch(() => undefined);
    }
  }
}

/** Single-lock whole-batch atomic `session.resumeAll()` across all paused / idle-drainable active-branch conversations in ASCII `conversationId` order. */
export async function executeSessionResumeAll(
  ctx: ResumeCoordinatorContext,
): Promise<readonly ResumeResult[]> {
  ctx.requireOpen();
  ctx.requireCompatible();

  while (true) {
    const unwindingLoops: Promise<void>[] = [];
    const outcome = await ctx.commitMutex.run(async (): Promise<readonly ResumeResult[] | null> => {
      ctx.requireOpen();
      ctx.requireCompatible();

      const branchRecords = ctx.getBranchRecords();
      const allConvs = [...ctx.registry.all()].sort((a, b) => asciiCompare(a.conversationId, b.conversationId));
      const orderedTargets: Array<{ readonly kind: 'paused' | 'idle'; readonly conv: ConversationRecord }> = [];
      for (const conv of allConvs) {
        if (conv.lifecycle === 'closed' || ctx.isClosing(conv.conversationId)) continue;
        if (conv.lifecycle === 'paused') {
          const existingDriver = ctx.drivers.get(conv.conversationId);
          if (existingDriver !== undefined && existingDriver.isRunning && existingDriver.loopPromise !== null) {
            unwindingLoops.push(existingDriver.loopPromise);
          }
          orderedTargets.push({ kind: 'paused', conv });
        } else if (conv.lifecycle === 'idle' && hasIdleDrainableWork(branchRecords, ctx.interactionChannel, conv.conversationId)) {
          orderedTargets.push({ kind: 'idle', conv });
        }
      }
      // Quiesce any unwinding `paused` drivers outside `commitMutex` before committing the batch
      // (strictly NEVER awaits `active` drivers).
      if (unwindingLoops.length > 0) {
        return null;
      }
      if (orderedTargets.length === 0) {
        return [];
      }

      // Whole-batch atomic preflight BEFORE any write commit (zero half-resumed state).
      const surface = ctx.getSurface();
      const stamp = now();
      let cachedActualTokens: number | undefined;
      const preflightedPaused = new Map<string, PreflightedPausedTarget>();

      for (const target of orderedTargets) {
        if (target.kind !== 'paused') continue;
        const { conv } = target;
        const profile = surface.profiles.get(conv.profileKey);
        if (profile === undefined) {
          throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });
        }
        if (conv.pauseReason === 'quota_paused') {
          const limit = resolveEffectiveMaxSessionTokens(ctx.registry.meta.maxSessionTokens, profile);
          cachedActualTokens ??= confirmedSessionTokensLowerBound(branchRecords);
          if (isSessionTokenWatermarkReached(cachedActualTokens, limit)) {
            throw new ServiceError('session-token-quota-reached', 429, { limit, actual: cachedActualTokens });
          }
        }
        const fb = resolveExecutionBindingOrThrow({
          surface,
          policy: ctx.bindingFallback,
          sessionId: ctx.sessionId,
          conversationId: conv.conversationId,
          profileId: conv.profileKey,
          currentBinding: conv.activeBinding,
        });
        const hitlPlan = preparePausedUnpairedHitlForResume({
          records: branchRecords,
          interactionChannel: ctx.interactionChannel,
          conv,
          cancelRunningTools: false,
          stamp,
        });
        preflightedPaused.set(conv.conversationId, {
          conv,
          resolvedBinding: fb.binding,
          fallbackReason: fb.fallbackReason,
          hitlPlan,
        });
      }

      // Commit ALL paused -> active transitions sequentially inside the single lock before launching any driver loop.
      const launches: Array<() => void> = [];
      const results: ResumeResult[] = [];
      for (const target of orderedTargets) {
        const cid = target.conv.conversationId;
        if (target.kind === 'paused') {
          const pre = preflightedPaused.get(cid)!;
          const driver = ctx.ensureDriver(cid);
          const committed = driver.commitPausedResumeLocked({
            conv: pre.conv,
            resolvedBinding: pre.resolvedBinding,
            fallbackReason: pre.fallbackReason,
            hitlPlan: pre.hitlPlan,
            stamp,
          });
          launches.push(committed.launch);
          results.push({ conversationId: cid, turnId: committed.turnId, status: 'resumed' });
        } else {
          const driver = ctx.ensureDriver(cid);
          driver.syncFromRecord();
          launches.push(() => {
            driver.scheduleDrain();
          });
          results.push({ conversationId: cid, status: 'draining' });
        }
      }

      // Arm all driver loops & idle drains synchronously (each executes detached from commitMutex).
      for (const launch of launches) {
        launch();
      }
      return results;
    });
    if (outcome !== null) return outcome;
    await Promise.all(unwindingLoops.map(p => p.catch(() => undefined)));
  }
}
