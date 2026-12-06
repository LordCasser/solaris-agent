/** Stage 1–3 orthogonal directive submission (`followUp` / `steer` / `interrupt` / `cancel`) with single-flight idempotency (Layer 5). */
import { resolveEffectiveMaxSessionTokens } from '../definitions/profile.js';
import { ServiceError } from '../errors/serviceError.js';
import { confirmedSessionTokensLowerBound } from '../observation/usage.js';
import {
  loadQueuedPendingDirectives,
  pendingDirectiveKey,
  type ActiveBinding,
  type ConversationRecord,
  type PauseReason,
} from '../records/conversation.js';
import { isSessionTokenWatermarkReached } from '../runtime/execution/quotas.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import type { DirectiveControl, ReducedBehaviorSet } from '../runtime/execution/types.js';
import type { Change } from '../storage/journal.js';
import {
  DEFAULT_BINDING_FALLBACK,
  resolveExecutionBindingOrThrow,
  type BindingFallbackPolicy,
} from '../surface/bindingFallback.js';
import type { CommitMutex } from '../surface/concurrency.js';
import { resolveProfileAllowedSkillIds } from '../surface/skills.js';
import type { HostSurfaceSnapshot } from '../surface/snapshot.js';
import { newRef } from '../util/ids.js';
import { canonicalJson, clone, isJsonObject } from '../util/json.js';
import { now } from '../util/time.js';
import {
  materializeDirectiveMessageParts,
  preflightDirectiveBinding,
  reduceBehaviorSet,
  replayQueuedDeltaWithFallback,
  resolveBaseForPatch,
  validateDirectiveControl,
  validateDirectiveOptions,
  validateModelBindingPatch,
  type ConfigureConversationPatch,
  type ConfigureConversationResult,
  type DirectiveBehavior,
  type DirectiveOptions,
  type DirectiveResult,
  type DirectiveSubmission,
  type PreflightResult,
} from './directiveValidation.js';
import type { ConversationRegistry } from './registry.js';

export {
  materializeDirectiveMessageParts,
  preflightDirectiveBinding,
  reduceBehaviorSet,
  validateDirectiveControl,
  validateDirectiveOptions,
  validateModelBindingPatch,
  type ConfigureConversationPatch,
  type ConfigureConversationResult,
  type DirectiveBehavior,
  type DirectiveControl,
  type DirectiveOptions,
  type DirectiveResult,
  type DirectiveSubmission,
  type PreflightResult,
  type ReducedBehaviorSet,
};

export type DirectiveExecutionContext = {
  readonly sessionId: string;
  readonly bindingFallback: BindingFallbackPolicy;
  readonly artifactsDir: string;
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  readonly inFlightDirectives: Map<string, { fingerprint: string; promise: Promise<DirectiveResult> }>;
  requireOpen(): void;
  requireCompatible(): void;
  isCompatible(): boolean;
  isClosing(conversationId: string): boolean;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  getSurface(): HostSurfaceSnapshot;
  ensureDriver(conversationId: string): ConversationTurnDriver;
};

/** Stage 1-3 directive submission with single-flight idempotency, atomic preflight, and driver dispatch. */
export async function executeSessionDirective(
  ctx: DirectiveExecutionContext,
  conversationId: string,
  control: DirectiveControl,
  behaviors?: readonly DirectiveBehavior[],
  options?: DirectiveOptions,
): Promise<DirectiveResult> {
  ctx.requireOpen();

  // Stage 1: Commutative slot reduction & strict option/control constraints (zero side effects!)
  validateDirectiveOptions(options);
  const requestId = options?.requestId ?? newRef();
  const reduced = reduceBehaviorSet(behaviors);
  validateDirectiveControl(control, reduced, options);

  const reclaimQueued = options?.reclaimQueuedInputs ?? (control === 'cancel');
  const cancelRunningTools = options?.cancelRunningTools ?? (control === 'cancel');
  const cascadeChildren = options?.cascadeChildren ?? (control === 'cancel');
  const discardUncommittedDraft = options?.discardUncommittedDraft ?? false;

  const fingerprint = canonicalJson({
    control,
    reduced,
    reclaimQueuedInputs: reclaimQueued,
    cancelRunningTools,
    cascadeChildren,
    discardUncommittedDraft,
  });
  const idemKey = `directive:${conversationId}:${requestId}`;

  // Single-flight deduplication for concurrent identical requestIds.
  const activeInFlight = ctx.inFlightDirectives.get(idemKey);
  if (activeInFlight !== undefined) {
    if (activeInFlight.fingerprint !== fingerprint) {
      throw new ServiceError('request-id-conflict', 409, { requestId, conversationId });
    }
    const res = await activeInFlight.promise;
    return { ...res, replayed: true };
  }

  const workPromise = (async (): Promise<DirectiveResult> => {
    if (control === 'cancel') {
      // Stage 2 (cancel): atomic preflight + idempotency check under lock.
      const cancelPre = await ctx.commitMutex.run(async () => {
        ctx.requireOpen();
        const existing = ctx.getBranchRecords().get(idemKey);
        if (isJsonObject(existing)) {
          if (existing.fingerprint === fingerprint && isJsonObject(existing.result)) {
            return { replayed: true as const, result: clone(existing.result) as DirectiveResult };
          }
          throw new ServiceError('request-id-conflict', 409, { requestId, conversationId });
        }
        // Universal `cancel` remains available even when `compatible === false`
        // so drifted sessions with active HITL can always be cancelled and then rebound.
        const conv = ctx.registry.peek(conversationId);
        if (conv === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
        if (conv.lifecycle === 'closed' || ctx.isClosing(conversationId)) {
          throw new ServiceError('conversation-closed', 409, { conversationId });
        }
        if (options?.branchId !== undefined && options.branchId !== conv.activeBranchId) {
          throw new ServiceError('stale-branch', 409, {
            expected: conv.activeBranchId,
            actual: options.branchId,
          });
        }
        return { replayed: false as const };
      });
      if (cancelPre.replayed) {
        return { ...cancelPre.result, replayed: true };
      }

      // Cancel strict descendants bottom-up when `cascadeChildren` is enabled (default true) without closing persistent descendants.
      const deferredDrainDrivers: ConversationTurnDriver[] = [];
      let capturedOutcome: DirectiveResult | null = null;
      try {
        if (cascadeChildren) {
          const descendants = ctx.registry.subtreeIds(conversationId).filter(id => id !== conversationId).reverse();
          for (const cid of descendants) {
            const rec = ctx.registry.peek(cid);
            if (rec === undefined || rec.lifecycle === 'closed' || ctx.isClosing(cid)) continue;
            const driver = ctx.ensureDriver(cid);
            await driver.submitCancel(newRef(), undefined, reclaimQueued, { deferDrain: !reclaimQueued });
            if (!reclaimQueued) {
              deferredDrainDrivers.push(driver);
            }
          }
        }

        // Cancel target conversation AND persist directive idempotency record in ONE atomic commit batch.
        await ctx.ensureDriver(conversationId).submitCancel(
          requestId,
          nextConv => {
            const res: DirectiveResult = {
              control,
              conversationId,
              requestId,
              branchId: nextConv.activeBranchId,
              accepted: true,
              lifecycle: nextConv.lifecycle,
              binding: nextConv.activeBinding,
            };
            capturedOutcome = res;
            return [{
              id: idemKey,
              value: { requestId, control, fingerprint, result: res, createdAt: now() },
            }];
          },
          reclaimQueued,
        );
      } finally {
        for (const driver of deferredDrainDrivers) {
          driver.schedulePreservedDrainAfterCancel();
        }
      }
      if (capturedOutcome !== null) return capturedOutcome;
      const latest = ctx.registry.get(conversationId)!;
      return {
        control,
        conversationId,
        requestId,
        branchId: latest.activeBranchId,
        accepted: true,
        lifecycle: latest.lifecycle,
        binding: latest.activeBinding,
      };
    }

    // Stage 2 + 3 (`followUp` / `steer` / `interrupt`): ONE single commitMutex acquisition & ONE atomic batch
    // (releasing lock briefly only if target is `paused` with an unwinding driver loop).
    while (true) {
      let unwindingLoop: Promise<void> | null = null;
      const result = await ctx.commitMutex.run(async (): Promise<DirectiveResult | null> => {
        ctx.requireOpen();
        const branchRecords = ctx.getBranchRecords();
        const existing = branchRecords.get(idemKey);
        if (isJsonObject(existing)) {
          if (existing.fingerprint === fingerprint && isJsonObject(existing.result)) {
            // If a durably queued directive survived SIGKILL and has not yet been drained,
            // replaying the identical requestId while the conversation is idle wakes it cleanly.
            const pendingRec = branchRecords.get(pendingDirectiveKey(conversationId, requestId));
            const convRec = ctx.registry.peek(conversationId);
            if (isJsonObject(pendingRec) && pendingRec.status === 'queued' && convRec?.lifecycle === 'idle' && ctx.isCompatible()) {
              ctx.ensureDriver(conversationId).wakeForPendingWork('queued');
            }
            return { ...(clone(existing.result) as DirectiveResult), replayed: true };
          }
          throw new ServiceError('request-id-conflict', 409, { requestId, conversationId });
        }

        ctx.requireCompatible();

        const conv = ctx.registry.peek(conversationId);
        if (conv === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
        if (conv.lifecycle === 'closed' || ctx.isClosing(conversationId)) {
          throw new ServiceError('conversation-closed', 409, { conversationId });
        }
        if (options?.branchId !== undefined && options.branchId !== conv.activeBranchId) {
          throw new ServiceError('stale-branch', 409, {
            expected: conv.activeBranchId,
            actual: options.branchId,
          });
        }

        const existingDriver = ctx.drivers.get(conversationId);
        if (conv.lifecycle === 'paused' && existingDriver !== undefined && existingDriver.isRunning && existingDriver.loopPromise !== null) {
          unwindingLoop = existingDriver.loopPromise;
          return null;
        }
        const isActiveRunning = conv.lifecycle === 'active' && existingDriver !== undefined && existingDriver.isRunning;
        const isMidTurnOverride = (control === 'steer' || control === 'interrupt') && isActiveRunning;
        const surface = isMidTurnOverride
          ? existingDriver.effectiveTurnSurface()
          : ctx.getSurface();
        const profile = surface.profiles.get(conv.profileKey);
        if (profile === undefined) throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });

        // Joint Preflight gate for `paused(quota_paused)`: reject any waking directive
        // (`followUp`, `steer`, non-empty `interrupt`) while confirmed lower bound >= effective `maxSessionTokens`.
        const isEmptyInterrupt = control === 'interrupt' && Object.keys(reduced).length === 0;
        if (conv.lifecycle === 'paused' && conv.pauseReason === 'quota_paused' && !isEmptyInterrupt) {
          const limit = resolveEffectiveMaxSessionTokens(ctx.registry.meta.maxSessionTokens, profile);
          const actual = confirmedSessionTokensLowerBound(branchRecords);
          if (isSessionTokenWatermarkReached(actual, limit)) {
            throw new ServiceError('session-token-quota-reached', 429, { limit, actual });
          }
        }

        const availableSkills = new Set(resolveProfileAllowedSkillIds(profile, surface.skills));
        const policy = ctx.bindingFallback ?? DEFAULT_BINDING_FALLBACK;
        let projectedBinding = conv.activeBinding;
        let hasQueuedProjection = false;
        const projectQueued = (delta: ReducedBehaviorSet): void => {
          if (!hasQueuedProjection) {
            hasQueuedProjection = true;
            projectedBinding = resolveExecutionBindingOrThrow({
              surface,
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
            surface,
            profile,
            policy,
            sessionId: ctx.sessionId,
            conversationId,
          }).binding;
        };
        if (isActiveRunning) {
          if (existingDriver.pendingInterrupt !== null) {
            projectQueued(existingDriver.pendingInterrupt.reduced);
          }
          for (const queuedSteer of existingDriver.steerQueue) {
            projectQueued(queuedSteer.reduced);
          }
          if (control === 'followUp') {
            for (const queuedFollowUp of existingDriver.followUpQueue) {
              projectQueued(queuedFollowUp.reduced);
            }
          }
        } else if (conv.lifecycle === 'idle' && control === 'followUp') {
          // Strict persisted FIFO order on `idle` (no control-type re-sorting).
          const durableQueued = loadQueuedPendingDirectives(branchRecords, conversationId);
          for (const rec of durableQueued) {
            projectQueued(rec.reduced as ReducedBehaviorSet);
          }
        }
        const resolvedBase = resolveBaseForPatch({
          baseBinding: projectedBinding,
          reduced,
          surface,
          policy,
          sessionId: ctx.sessionId,
          conversationId,
          profileId: conv.profileKey,
        });
        const checked = preflightDirectiveBinding({
          conversation: { ...conv, activeBinding: resolvedBase.binding },
          profile,
          reduced,
          catalog: surface.modelCatalog,
          surface,
          availableSkillIds: availableSkills,
        });

        // Active-turn dual-surface validation: prevent mid-turn `steer`/`interrupt` from binding a model retired on `liveSurface`.
        if (
          isMidTurnOverride
          && (reduced.model !== undefined || reduced.effort !== undefined || reduced.maxOutputTokens !== undefined)
        ) {
          const liveSurface = ctx.getSurface();
          const liveProfile = liveSurface.profiles.get(conv.profileKey);
          if (liveProfile === undefined) {
            throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });
          }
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
        }

        const persistedReduced = materializeDirectiveMessageParts(reduced, ctx.artifactsDir);
        const driver = ctx.ensureDriver(conversationId);
        const pendingItem = {
          requestId,
          control,
          reduced: persistedReduced,
          nextBinding: checked.nextBinding,
          nextMaxSessionTokens: checked.nextMaxSessionTokens,
          reclaimQueuedInputs: reclaimQueued,
          cancelRunningTools,
          discardUncommittedDraft,
        };

        let outcome: DirectiveResult | null = null;
        const buildIdemChanges = (applied: {
          turnId?: string;
          lifecycle: ConversationRecord['lifecycle'];
          pauseReason?: PauseReason;
          binding?: ActiveBinding;
        }): readonly Change[] => {
          const res: DirectiveResult = {
            control,
            conversationId,
            requestId,
            branchId: conv.activeBranchId,
            accepted: true,
            ...(applied.turnId === undefined ? {} : { turnId: applied.turnId }),
            lifecycle: applied.lifecycle,
            ...(applied.pauseReason === undefined ? {} : { pauseReason: applied.pauseReason }),
            binding: applied.binding ?? checked.nextBinding,
          };
          outcome = res;
          return [{
            id: idemKey,
            value: { requestId, control, fingerprint, result: res, createdAt: now() },
          }];
        };

        const applied: {
          turnId?: string;
          lifecycle: ConversationRecord['lifecycle'];
          pauseReason?: PauseReason;
          binding?: ActiveBinding;
        } = control === 'followUp'
          ? driver.submitFollowUp(pendingItem, buildIdemChanges)
          : control === 'steer'
            ? driver.submitSteer(pendingItem, buildIdemChanges)
            : driver.submitInterrupt(pendingItem, buildIdemChanges);

        if (outcome !== null) return outcome;
        return {
          control,
          conversationId,
          requestId,
          branchId: conv.activeBranchId,
          accepted: true,
          ...(applied.turnId === undefined ? {} : { turnId: applied.turnId }),
          lifecycle: applied.lifecycle,
          ...(applied.pauseReason === undefined ? {} : { pauseReason: applied.pauseReason }),
          binding: applied.binding ?? checked.nextBinding,
        };
      });
      if (result !== null) return result;
      if (unwindingLoop !== null) {
        await (unwindingLoop as Promise<void>).catch(() => undefined);
      }
    }
  })();

  ctx.inFlightDirectives.set(idemKey, { fingerprint, promise: workPromise });
  try {
    return await workPromise;
  } finally {
    if (ctx.inFlightDirectives.get(idemKey)?.promise === workPromise) {
      ctx.inFlightDirectives.delete(idemKey);
    }
  }
}
