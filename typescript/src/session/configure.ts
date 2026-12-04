/** Non-waking safe-boundary conversation configuration (`conversations.configure` / `handle.configure` / `conversation_configure`) (Layer 5). */
import { ServiceError } from '../errors/serviceError.js';
import {
  conversationChange,
  loadQueuedPendingDirectives,
  pendingDirectiveChange,
  sessionMetaChange,
  type ActiveBinding,
  type ConversationRecord,
  type SessionMetaRecord,
} from '../records/conversation.js';
import { hasDirectiveMessage } from '../runtime/execution/boundary.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import type { ReducedBehaviorSet } from '../runtime/execution/types.js';
import type { Change } from '../storage/journal.js';
import {
  DEFAULT_BINDING_FALLBACK,
  resolveExecutionBindingOrThrow,
  type BindingFallbackPolicy,
  type BindingFallbackReason,
} from '../surface/bindingFallback.js';
import type { CommitMutex } from '../surface/concurrency.js';
import type { HostSurfaceSnapshot } from '../surface/snapshot.js';
import { newRef } from '../util/ids.js';
import { clone } from '../util/json.js';
import { now } from '../util/time.js';
import {
  buildUpdatedBinding,
  formatConfigureConversationResult,
  parseConfigurePatch,
  replayQueuedDeltaWithFallback,
  resolveBaseForPatch,
  validateModelBindingPatch,
  type ConfigureConversationPatch,
  type ConfigureConversationResult,
} from './directiveValidation.js';
import type { ConversationRegistry } from './registry.js';

export { formatConfigureConversationResult, type ConfigureConversationPatch, type ConfigureConversationResult };

export type ConfigureExecutionContext = {
  readonly sessionId: string;
  readonly bindingFallback: BindingFallbackPolicy;
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  requireOpen(): void;
  requireCompatible(): void;
  isClosing(conversationId: string): boolean;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  getSurface(): HostSurfaceSnapshot;
  ensureDriver(conversationId: string): ConversationTurnDriver;
  commitInternal(
    changes: readonly Change[],
    options?: {
      readonly safePoint?: boolean;
      readonly fallbackReasons?: ReadonlyMap<string, BindingFallbackReason>;
    },
  ): number;
};

export type ConfigureExecutionResult = {
  readonly record: ConversationRecord;
  readonly applied: 'immediate' | 'queued';
  readonly projectedBinding: ActiveBinding;
};

/** Dedicated non-waking, safe-boundary configuration primitive shared by `conversations.configure()`,
 *  `handle.configure()`, and built-in `conversation_configure`. */
export async function executeSessionConfigure(
  ctx: ConfigureExecutionContext,
  conversationId: string,
  patch: ConfigureConversationPatch,
  options?: { readonly requiredAncestor?: string },
): Promise<ConfigureExecutionResult> {
  ctx.requireOpen();
  const reduced = parseConfigurePatch(patch);
  const requiredAncestor = options?.requiredAncestor;

  while (true) {
    let unwindingLoop: Promise<void> | null = null;
    const outcome = await ctx.commitMutex.run(async (): Promise<ConfigureExecutionResult | null> => {
      ctx.requireOpen();
      ctx.requireCompatible();

      const conv = ctx.registry.peek(conversationId);
      if (conv === undefined) {
        throw new ServiceError('conversation-not-found', 404, { conversationId });
      }
      if (requiredAncestor !== undefined && !ctx.registry.isDescendant(requiredAncestor, conversationId)) {
        throw new ServiceError('not-descendant', 403, {
          callerId: requiredAncestor,
          targetId: conversationId,
        });
      }
      if (conv.lifecycle === 'closed' || ctx.isClosing(conversationId)) {
        if (requiredAncestor !== undefined) {
          throw new ServiceError('target-closed', 409, {
            conversationId,
            retention: conv.retention,
            canAsk: true,
            ...(conv.closedAt === undefined ? {} : { closedAt: conv.closedAt }),
          });
        }
        throw new ServiceError('conversation-closed', 409, { conversationId });
      }

      const existingDriver = ctx.drivers.get(conversationId);
      if (conv.lifecycle === 'paused' && existingDriver !== undefined && existingDriver.isRunning && existingDriver.loopPromise !== null) {
        unwindingLoop = existingDriver.loopPromise;
        return null;
      }
      const liveSurface = ctx.getSurface();
      const policy = ctx.bindingFallback ?? DEFAULT_BINDING_FALLBACK;
      const liveProfile = liveSurface.profiles.get(conv.profileKey);
      if (liveProfile === undefined) {
        throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });
      }

      // 1. Active turn: project `activeBinding -> queued interrupt -> queued steer`, dual-validate against
      //    BOTH `pinnedCoreSurface` and `liveSurface`, enqueue non-interruptive config-only `steer`.
      if (conv.lifecycle === 'active' || existingDriver?.isRunning === true) {
        const pinnedSurface = existingDriver !== undefined ? existingDriver.effectiveTurnSurface() : liveSurface;
        const pinnedProfile = pinnedSurface.profiles.get(conv.profileKey);
        if (pinnedProfile === undefined) {
          throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });
        }
        let projectedBinding = conv.activeBinding;
        let hasQueuedProjection = false;
        const projectPinnedQueued = (delta: ReducedBehaviorSet): void => {
          if (!hasQueuedProjection) {
            hasQueuedProjection = true;
            projectedBinding = resolveExecutionBindingOrThrow({
              surface: pinnedSurface,
              policy,
              sessionId: ctx.sessionId,
              conversationId,
              profileId: conv.profileKey,
              currentBinding: projectedBinding,
            }).binding;
          }
          projectedBinding = replayQueuedDeltaWithFallback({
            base: projectedBinding,
            delta,
            surface: pinnedSurface,
            profile: pinnedProfile,
            policy,
            sessionId: ctx.sessionId,
            conversationId,
          }).binding;
        };
        if (existingDriver !== undefined && existingDriver.isRunning) {
          if (existingDriver.pendingInterrupt !== null) {
            projectPinnedQueued(existingDriver.pendingInterrupt.reduced);
          }
          for (const queuedSteer of existingDriver.steerQueue) {
            projectPinnedQueued(queuedSteer.reduced);
          }
        }
        const resolvedPinnedBase = resolveBaseForPatch({
          baseBinding: projectedBinding,
          reduced,
          surface: pinnedSurface,
          policy,
          sessionId: ctx.sessionId,
          conversationId,
          profileId: conv.profileKey,
        });
        const validatedPinned = validateModelBindingPatch({
          baseBinding: resolvedPinnedBase.binding,
          reduced,
          profile: pinnedProfile,
          catalog: pinnedSurface.modelCatalog,
        });
        const resolvedLiveBase = resolveBaseForPatch({
          baseBinding: projectedBinding,
          reduced,
          surface: liveSurface,
          policy,
          sessionId: ctx.sessionId,
          conversationId,
          profileId: conv.profileKey,
        });
        validateModelBindingPatch({
          baseBinding: resolvedLiveBase.binding,
          reduced,
          profile: liveProfile,
          catalog: liveSurface.modelCatalog,
        });
        const nextBinding = buildUpdatedBinding(resolvedPinnedBase.binding, validatedPinned);
        const driver = ctx.ensureDriver(conversationId);
        driver.enqueueConfigSteer({
          requestId: newRef(),
          control: 'steer',
          reduced,
          nextBinding,
        });
        return {
          record: ctx.registry.get(conversationId)!,
          applied: 'queued',
          projectedBinding: nextBinding,
        };
      }

      // 2. Paused: update `activeBinding` in-place while strictly preserving `lifecycle: 'paused'`,
      //    `pauseReason`, `pauseNote`, and `activeTurnId` (NEVER wakes the conversation).
      if (conv.lifecycle === 'paused') {
        const resolvedBase = resolveBaseForPatch({
          baseBinding: conv.activeBinding,
          reduced,
          surface: liveSurface,
          policy,
          sessionId: ctx.sessionId,
          conversationId,
          profileId: conv.profileKey,
        });
        const validated = validateModelBindingPatch({
          baseBinding: resolvedBase.binding,
          reduced,
          profile: liveProfile,
          catalog: liveSurface.modelCatalog,
        });
        const nextBinding = buildUpdatedBinding(resolvedBase.binding, validated);
        const updatedConv: ConversationRecord = {
          ...conv,
          activeBinding: nextBinding,
        };
        const fallbackReasons = resolvedBase.fallbackReason === undefined
          ? undefined
          : new Map<string, BindingFallbackReason>([[conversationId, resolvedBase.fallbackReason]]);
        ctx.commitInternal([conversationChange(updatedConv)], fallbackReasons === undefined ? undefined : { fallbackReasons });
        ctx.registry.adoptConversation(updatedConv);
        return {
          record: clone(updatedConv),
          applied: 'immediate',
          projectedBinding: nextBinding,
        };
      }

      // 3. Idle: inspect durable queued directives in strict persisted FIFO order (no control-type re-sorting).
      const branchRecords = ctx.getBranchRecords();
      const durableQueued = loadQueuedPendingDirectives(branchRecords, conversationId);
      if (durableQueued.length === 0) {
        const resolvedBase = resolveBaseForPatch({
          baseBinding: conv.activeBinding,
          reduced,
          surface: liveSurface,
          policy,
          sessionId: ctx.sessionId,
          conversationId,
          profileId: conv.profileKey,
        });
        const validated = validateModelBindingPatch({
          baseBinding: resolvedBase.binding,
          reduced,
          profile: liveProfile,
          catalog: liveSurface.modelCatalog,
        });
        const nextBinding = buildUpdatedBinding(resolvedBase.binding, validated);
        const updatedConv: ConversationRecord = {
          ...conv,
          activeBinding: nextBinding,
          lifecycle: 'idle',
          pauseReason: undefined,
          pauseNote: undefined,
          activeTurnId: null,
        };
        const fallbackReasons = resolvedBase.fallbackReason === undefined
          ? undefined
          : new Map<string, BindingFallbackReason>([[conversationId, resolvedBase.fallbackReason]]);
        ctx.commitInternal([conversationChange(updatedConv)], {
          safePoint: true,
          ...(fallbackReasons === undefined ? {} : { fallbackReasons }),
        });
        ctx.registry.adoptConversation(updatedConv);
        return {
          record: clone(updatedConv),
          applied: 'immediate',
          projectedBinding: nextBinding,
        };
      }

      let fallbackReason: BindingFallbackReason | undefined;
      const initResolved = resolveExecutionBindingOrThrow({
        surface: liveSurface,
        policy,
        sessionId: ctx.sessionId,
        conversationId,
        profileId: conv.profileKey,
        currentBinding: conv.activeBinding,
      });
      let projectedBinding = initResolved.binding;
      if (initResolved.fallbackReason !== undefined) fallbackReason = initResolved.fallbackReason;
      let hasAnyMessage = false;
      for (const rec of durableQueued) {
        const recReduced = rec.reduced as ReducedBehaviorSet;
        if (hasDirectiveMessage(recReduced) || rec.delegation !== undefined) hasAnyMessage = true;
        const stepRes = replayQueuedDeltaWithFallback({
          base: projectedBinding,
          delta: recReduced,
          surface: liveSurface,
          profile: liveProfile,
          policy,
          sessionId: ctx.sessionId,
          conversationId,
        });
        projectedBinding = stepRes.binding;
        if (stepRes.fallbackReason !== undefined) fallbackReason = stepRes.fallbackReason;
      }
      const resolvedFinalBase = resolveBaseForPatch({
        baseBinding: projectedBinding,
        reduced,
        surface: liveSurface,
        policy,
        sessionId: ctx.sessionId,
        conversationId,
        profileId: conv.profileKey,
      });
      if (resolvedFinalBase.fallbackReason !== undefined) fallbackReason = resolvedFinalBase.fallbackReason;
      const validated = validateModelBindingPatch({
        baseBinding: resolvedFinalBase.binding,
        reduced,
        profile: liveProfile,
        catalog: liveSurface.modelCatalog,
      });
      const nextBinding = buildUpdatedBinding(resolvedFinalBase.binding, validated);

      if (!hasAnyMessage) {
        const stamp = now();
        const changes: Change[] = [];
        const settledIds = new Set<string>();
        let nextMeta: SessionMetaRecord | null = null;
        for (const rec of durableQueued) {
          const recReduced = rec.reduced as ReducedBehaviorSet;
          const maxSessionTokens = recReduced.maxSessionTokens !== undefined
            ? recReduced.maxSessionTokens
            : rec.nextMaxSessionTokens;
          if (maxSessionTokens !== undefined) {
            nextMeta = { ...(nextMeta ?? ctx.registry.meta), maxSessionTokens };
          }
          changes.push(pendingDirectiveChange({ ...rec, status: 'included', settledAt: stamp }));
          settledIds.add(rec.requestId);
        }
        if (nextMeta !== null) {
          changes.push(sessionMetaChange(nextMeta));
        }
        const updatedConv: ConversationRecord = {
          ...conv,
          activeBinding: nextBinding,
          lifecycle: 'idle',
          pauseReason: undefined,
          pauseNote: undefined,
          activeTurnId: null,
        };
        changes.push(conversationChange(updatedConv));
        const fallbackReasons = fallbackReason === undefined
          ? undefined
          : new Map<string, BindingFallbackReason>([[conversationId, fallbackReason]]);
        ctx.commitInternal(changes, {
          safePoint: true,
          ...(fallbackReasons === undefined ? {} : { fallbackReasons }),
        });
        if (nextMeta !== null) ctx.registry.adoptMeta(nextMeta);
        ctx.registry.adoptConversation(updatedConv);
        existingDriver?.pruneSettledQueues(settledIds);
        return {
          record: clone(updatedConv),
          applied: 'immediate',
          projectedBinding: nextBinding,
        };
      }

      const driver = ctx.ensureDriver(conversationId);
      driver.enqueueConfigFollowUp({
        requestId: newRef(),
        control: 'followUp',
        reduced,
        nextBinding,
      });
      return {
        record: ctx.registry.get(conversationId)!,
        applied: 'queued',
        projectedBinding: nextBinding,
      };
    });
    if (outcome !== null) return outcome;
    if (unwindingLoop !== null) {
      await (unwindingLoop as Promise<void>).catch(() => undefined);
    }
  }
}
