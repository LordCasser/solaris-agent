/** Directive admission (`followUp`, `steer`, `interrupt`, `cancel`) and config queueing handlers for `ConversationTurnDriver` (Layer 4). */
import { ServiceError } from '../../errors/serviceError.js';
import { getBranchMetaView } from '../../records/branchMetaView.js';
import {
  CLOSE_CHUNK_BUDGET_BYTES,
  conversationChange,
  estimateChangesBytes,
  loadConversationMessages,
  loadQueuedPendingDirectives,
  maybeResetForegroundOnClose,
  messageChange,
  messageKey,
  packChangeGroupsIntoChunks,
  parseStoredMessage,
  pendingDirectiveChange,
  sessionMetaChange,
  turnChange,
  type ActiveBinding,
  type ConversationRecord,
  type PauseReason,
  type SessionMetaRecord,
  type TurnRecord,
} from '../../records/conversation.js';
import { buildDelegationOutcome } from '../../records/delegation.js';
import { materializeRuntimeEvents } from '../../records/runtimeEvent.js';
import type { Change } from '../../storage/journal.js';
import type { BindingFallbackReason } from '../../surface/bindingFallback.js';
import { runDetachedFromCommitLock } from '../../surface/concurrency.js';
import { isJsonObject } from '../../util/json.js';
import { now } from '../../util/time.js';
import {
  collectActiveDelegationMirrorEdges,
  collectDelegatorTurnOpenCallRefs,
  settleClosedSubtreeDelegationsChanges,
  settleReclaimedDelegationDirectivesChanges,
  settleTargetPausedDelegationsChanges,
  settleTargetRunningDelegationChanges,
} from '../collaboration/delegationLifecycle.js';
import { cancelQueuedInboxChanges } from '../collaboration/inbox.js';
import { errorContent } from '../tools/projection.js';
import { callChange, isCallReplaySafe, parseCall, type CallRecord } from '../tools/records.js';
import {
  applyDirectiveToConv,
  hasDirectiveMessage,
  reclaimDurableDirectives,
  toPendingDirectiveRecord,
} from './boundary.js';
import { scheduleDriverDrain, type DriverDrainContext } from './driverDrain.js';
import {
  preparePausedUnpairedHitlForResume,
  resumeDriverRecoveredPendingInteractions,
} from './recoveryHitl.js';
import type { PendingCancelState, PendingDirectiveItem } from './types.js';

/** Enqueue a non-interruptive config-only `steer` directive during an active turn (`conversations.configure` / `conversation_configure`). */
export function enqueueDriverConfigSteer(ctx: DriverDrainContext, item: PendingDirectiveItem): void {
  const stamp = now();
  ctx.host.commitChanges([
    pendingDirectiveChange(toPendingDirectiveRecord(ctx, item, 'queued', stamp)),
  ]);
  ctx.steerQueue.push(item);
}

/** Enqueue a config-only `followUp` directive at FIFO tail behind existing message-bearing `followUp` directives in `idle` state. */
export function enqueueDriverConfigFollowUp(ctx: DriverDrainContext, item: PendingDirectiveItem): void {
  const durableQueued = loadQueuedPendingDirectives(ctx.host.records, ctx.host.conversationId);
  for (const rec of durableQueued) {
    if (rec.order > ctx.nextDirectiveOrder) ctx.nextDirectiveOrder = rec.order;
  }
  if (ctx.followUpQueue.length === 0 && durableQueued.length > 0) {
    ctx.syncFromRecord();
  }
  const stamp = now();
  ctx.host.commitChanges([
    pendingDirectiveChange(toPendingDirectiveRecord(ctx, item, 'queued', stamp)),
  ]);
  ctx.followUpQueue.push(item);
  if (!ctx.host.sessionSignal.aborted && ctx.pendingCancel === null && ctx.host.isCompatible()) {
    scheduleDriverDrain(ctx);
  }
}

export function applyDriverIdleBindingOnly(
  ctx: DriverDrainContext,
  conv: ConversationRecord,
  item: PendingDirectiveItem,
  leadingChanges: readonly Change[],
  buildExtraChanges?: (applied: {
    turnId?: string;
    lifecycle: ConversationRecord['lifecycle'];
    binding?: ActiveBinding;
  }) => readonly Change[],
): { lifecycle: 'idle'; binding: ActiveBinding } {
  const stamp = now();
  const changes: Change[] = [...leadingChanges];
  const metaBox: { current: SessionMetaRecord | null } = { current: null };
  const liveSurface = ctx.host.getSurface();
  let baseConv = conv;
  let fallbackReason: BindingFallbackReason | undefined;
  if (item.reduced.model === undefined) {
    const profile = liveSurface.profiles.get(conv.profileKey);
    const allowed = profile === undefined ? undefined : new Set(profile.models.allowed ?? [profile.models.default]);
    const modelValid =
      profile !== undefined
      && liveSurface.modelCatalog.has(conv.activeBinding.model)
      && allowed!.has(conv.activeBinding.model);
    if (!modelValid || item.reduced.effort === undefined) {
      const res = ctx.resolveBindingForDriver(conv, liveSurface);
      baseConv = res.conv;
      fallbackReason = res.fallbackReason;
    }
  }
  const updatedConv: ConversationRecord = {
    ...applyDirectiveToConv(
      ctx,
      baseConv,
      item,
      changes,
      baseConv.messageCount,
      stamp,
      undefined,
      metaBox,
      liveSurface.modelCatalog,
    ),
    lifecycle: 'idle',
    pauseReason: undefined,
    pauseNote: undefined,
    activeTurnId: null,
  };
  const applied = { lifecycle: 'idle' as const, binding: updatedConv.activeBinding };
  const extra = buildExtraChanges?.(applied) ?? [];
  changes.push(conversationChange(updatedConv), ...extra);
  const fallbackReasons = fallbackReason === undefined
    ? undefined
    : new Map<string, BindingFallbackReason>([[conv.conversationId, fallbackReason]]);
  ctx.host.commitChanges(changes, {
    safePoint: true,
    ...(fallbackReasons === undefined ? {} : { fallbackReasons }),
  });
  if (metaBox.current !== null) ctx.host.adoptMeta(metaBox.current);
  ctx.host.adoptConversation(updatedConv);
  ctx.phaseValue = 'Idle';
  ctx.host.onStateChanged?.();
  return applied;
}

/** Handle waking a `paused` conversation that carries unpaired `running` HITL calls (e.g. `paused(implementation-drift)`). */
export function resumeDriverPausedWithHitlDirective(
  ctx: DriverDrainContext,
  conv: ConversationRecord,
  item: PendingDirectiveItem,
  control: 'followUp' | 'steer' | 'interrupt',
  preReclaimChanges: readonly Change[],
  buildExtraChanges?: (applied: {
    turnId?: string;
    lifecycle: ConversationRecord['lifecycle'];
    binding?: ActiveBinding;
  }) => readonly Change[],
): { turnId?: string; lifecycle: ConversationRecord['lifecycle']; binding?: ActiveBinding } | null {
  const stamp = now();
  const plan = preparePausedUnpairedHitlForResume({
    records: ctx.host.records,
    interactionChannel: ctx.host.interactions,
    conv,
    cancelRunningTools: control === 'interrupt' && item.cancelRunningTools === true,
    stamp,
  });
  if (plan.kind === 'none') return null;

  if (plan.kind === 'settled') {
    const preAppliedConv: ConversationRecord = {
      ...conv,
      messageCount: plan.nextMessageCount,
    };
    let appliedBinding: ActiveBinding | undefined;
    const turnId = ctx.startLoop(item.requestId, {
      resumeExistingTurn: true,
      openingDirective: item,
      preAppliedConv,
      preChanges: [...preReclaimChanges, ...plan.changes],
      buildExtraChanges: (tid, binding) => {
        appliedBinding = binding;
        return buildExtraChanges?.({ turnId: tid, lifecycle: 'active', binding }) ?? [];
      },
    });
    if (plan.cancelledInteractions.length > 0) {
      ctx.host.interactions.adoptCancelled(plan.cancelledInteractions);
    }
    if (plan.expiredInteractions.length > 0) {
      ctx.host.interactions.adoptRecovered(plan.expiredInteractions);
    }
    return { turnId, lifecycle: 'active', ...(appliedBinding === undefined ? {} : { binding: appliedBinding }) };
  }

  const turnSurface = ctx.host.getSurface();
  const fb = ctx.resolveBindingForDriver(conv, turnSurface);
  const turnId = conv.activeTurnId ?? plan.waitingItems[0]!.call.turnId;
  const activeConv: ConversationRecord = {
    ...fb.conv,
    lifecycle: 'active',
    pauseReason: undefined,
    pauseNote: undefined,
    activeTurnId: turnId,
    messageCount: plan.nextMessageCount,
  };
  const applied = {
    turnId,
    lifecycle: 'active' as const,
    binding: item.nextBinding,
  };
  const extra = buildExtraChanges?.(applied) ?? [];
  const fallbackReasons = fb.fallbackReason === undefined
    ? undefined
    : new Map<string, BindingFallbackReason>([[conv.conversationId, fb.fallbackReason]]);
  ctx.host.commitChanges(
    [
      ...preReclaimChanges,
      ...plan.preChanges,
      pendingDirectiveChange(toPendingDirectiveRecord(ctx, item, 'queued', stamp)),
      conversationChange(activeConv),
      ...extra,
    ],
    fallbackReasons === undefined ? undefined : { fallbackReasons },
  );
  ctx.host.interactions.adoptRecovered(plan.expiredInteractions);
  ctx.host.adoptConversation(activeConv);
  ctx.host.waitGraph.syncDelegations(collectActiveDelegationMirrorEdges(ctx.host.records));
  if (control === 'followUp') {
    ctx.followUpQueue.push(item);
  } else if (control === 'steer') {
    ctx.steerQueue.push(item);
  } else {
    ctx.pendingInterrupt = item;
  }
  ctx.host.onStateChanged?.();
  resumeDriverRecoveredPendingInteractions(ctx, plan.waitingItems);
  return applied;
}

/** Enqueue a validated `followUp` directive. */
export function submitDriverFollowUp(
  ctx: DriverDrainContext,
  item: PendingDirectiveItem,
  buildExtraChanges?: (applied: {
    turnId?: string;
    lifecycle: ConversationRecord['lifecycle'];
    binding?: ActiveBinding;
  }) => readonly Change[],
): { turnId?: string; lifecycle: ConversationRecord['lifecycle']; binding?: ActiveBinding } {
  const conv = ctx.host.getConversation(ctx.host.conversationId);
  if (conv === undefined) throw new ServiceError('conversation-not-found', 404);
  if (conv.lifecycle === 'closed' || ctx.host.isClosing(ctx.host.conversationId)) {
    throw new ServiceError('conversation-closed', 409, { conversationId: ctx.host.conversationId });
  }

  const maxQueued = ctx.activeProfile().limits.maxQueuedInputs;
  if (ctx.loopPromise !== null) {
    if (maxQueued !== undefined && ctx.followUpQueue.length >= maxQueued) {
      throw new ServiceError('queue-full', 429, { limit: maxQueued });
    }
    const stamp = now();
    const applied = {
      ...(ctx.activeTurnId === null ? {} : { turnId: ctx.activeTurnId }),
      lifecycle: 'active' as const,
      binding: item.nextBinding,
    };
    const extra = buildExtraChanges?.(applied) ?? [];
    ctx.host.commitChanges([
      pendingDirectiveChange(toPendingDirectiveRecord(ctx, item, 'queued', stamp)),
      ...extra,
    ]);
    ctx.followUpQueue.push(item);
    return applied;
  }

  if (conv.lifecycle === 'idle') {
    const durableQueued = loadQueuedPendingDirectives(ctx.host.records, ctx.host.conversationId);
    if (ctx.followUpQueue.length > 0 || durableQueued.length > 0) {
      const queuedFollowUpCount = Math.max(
        ctx.followUpQueue.length,
        durableQueued.filter(rec => rec.control === 'followUp').length,
      );
      if (maxQueued !== undefined && queuedFollowUpCount >= maxQueued) {
        throw new ServiceError('queue-full', 429, { limit: maxQueued });
      }
      for (const rec of durableQueued) {
        if (rec.order > ctx.nextDirectiveOrder) ctx.nextDirectiveOrder = rec.order;
      }
      if (ctx.followUpQueue.length === 0 && durableQueued.length > 0) {
        ctx.syncFromRecord();
      }
      const stamp = now();
      const applied = { lifecycle: 'idle' as const, binding: item.nextBinding };
      const extra = buildExtraChanges?.(applied) ?? [];
      ctx.host.commitChanges([
        pendingDirectiveChange(toPendingDirectiveRecord(ctx, item, 'queued', stamp)),
        ...extra,
      ]);
      ctx.followUpQueue.push(item);
      if (!ctx.host.sessionSignal.aborted && ctx.pendingCancel === null && ctx.host.isCompatible()) {
        scheduleDriverDrain(ctx);
      }
      return applied;
    }

    if (!hasDirectiveMessage(item.reduced)) {
      return applyDriverIdleBindingOnly(ctx, conv, item, [], buildExtraChanges);
    }
  }

  const resumeExisting = conv.lifecycle === 'paused';
  if (resumeExisting) {
    const hitlOutcome = resumeDriverPausedWithHitlDirective(ctx, conv, item, 'followUp', [], buildExtraChanges);
    if (hitlOutcome !== null) return hitlOutcome;
  }
  let appliedBinding: ActiveBinding | undefined;
  const turnId = ctx.startLoop(item.requestId, {
    resumeExistingTurn: resumeExisting,
    openingDirective: item,
    buildExtraChanges: (tid, binding) => {
      appliedBinding = binding;
      return buildExtraChanges?.({ turnId: tid, lifecycle: 'active', binding }) ?? [];
    },
  });
  return { turnId, lifecycle: 'active', ...(appliedBinding === undefined ? {} : { binding: appliedBinding }) };
}

/** Stage a validated `steer` directive. */
export function submitDriverSteer(
  ctx: DriverDrainContext,
  item: PendingDirectiveItem,
  buildExtraChanges?: (applied: {
    turnId?: string;
    lifecycle: ConversationRecord['lifecycle'];
    binding?: ActiveBinding;
  }) => readonly Change[],
): { turnId?: string; lifecycle: ConversationRecord['lifecycle']; binding?: ActiveBinding } {
  const conv = ctx.host.getConversation(ctx.host.conversationId);
  if (conv === undefined) throw new ServiceError('conversation-not-found', 404);
  if (conv.lifecycle === 'closed' || ctx.host.isClosing(ctx.host.conversationId)) {
    throw new ServiceError('conversation-closed', 409, { conversationId: ctx.host.conversationId });
  }

  if (ctx.loopPromise === null) {
    if (conv.lifecycle === 'idle' && !hasDirectiveMessage(item.reduced)) {
      return applyDriverIdleBindingOnly(ctx, conv, item, [], buildExtraChanges);
    }
    const resumeExisting = conv.lifecycle === 'paused';
    if (resumeExisting) {
      const hitlOutcome = resumeDriverPausedWithHitlDirective(ctx, conv, item, 'steer', [], buildExtraChanges);
      if (hitlOutcome !== null) return hitlOutcome;
    }
    let appliedBinding: ActiveBinding | undefined;
    const turnId = ctx.startLoop(item.requestId, {
      resumeExistingTurn: resumeExisting,
      openingDirective: item,
      buildExtraChanges: (tid, binding) => {
        appliedBinding = binding;
        return buildExtraChanges?.({ turnId: tid, lifecycle: 'active', binding }) ?? [];
      },
    });
    return { turnId, lifecycle: 'active', ...(appliedBinding === undefined ? {} : { binding: appliedBinding }) };
  }

  const stamp = now();
  const applied = {
    ...(ctx.activeTurnId === null ? {} : { turnId: ctx.activeTurnId }),
    lifecycle: 'active' as const,
    binding: item.nextBinding,
  };
  const extra = buildExtraChanges?.(applied) ?? [];
  ctx.host.commitChanges([
    pendingDirectiveChange(toPendingDirectiveRecord(ctx, item, 'queued', stamp)),
    ...extra,
  ]);
  ctx.steerQueue.push(item);
  if (hasDirectiveMessage(item.reduced)) {
    ctx.notifyBoundary();
  }
  return applied;
}

/** Apply an `interrupt` directive. */
export function submitDriverInterrupt(
  ctx: DriverDrainContext,
  item: PendingDirectiveItem,
  buildExtraChanges?: (applied: {
    turnId?: string;
    lifecycle: ConversationRecord['lifecycle'];
    pauseReason?: PauseReason;
    binding?: ActiveBinding;
  }) => readonly Change[],
): { turnId?: string; lifecycle: ConversationRecord['lifecycle']; pauseReason?: PauseReason; binding?: ActiveBinding } {
  const conv = ctx.host.getConversation(ctx.host.conversationId);
  if (conv === undefined) throw new ServiceError('conversation-not-found', 404);
  if (conv.lifecycle === 'closed' || ctx.host.isClosing(ctx.host.conversationId)) {
    throw new ServiceError('conversation-closed', 409, { conversationId: ctx.host.conversationId });
  }
  ctx.clearCancelledPartialOutput();

  const stamp = now();
  const reclaimed = item.reclaimQueuedInputs === true
    ? reclaimDurableDirectives(ctx, true, stamp)
    : { changes: [] as Change[], reclaimed: [] };
  const reclaimedDels = reclaimed.reclaimed.length > 0
    ? settleReclaimedDelegationDirectivesChanges(ctx.host.records, reclaimed.reclaimed, new Set(), stamp)
    : { changes: [] as Change[], settledCallRefs: [] as string[], affectedDelegatorIds: new Set<string>() };
  const reclaimChanges: Change[] = [...reclaimed.changes, ...reclaimedDels.changes];
  const settledReclaimRefs = new Set<string>(reclaimedDels.settledCallRefs);
  if (item.reclaimQueuedInputs === true) {
    ctx.followUpQueue.length = 0;
    ctx.steerQueue.length = 0;
  }

  const isEmpty = Object.keys(item.reduced).length === 0;
  if (ctx.loopPromise === null) {
    if (isEmpty) {
      const hitlPlan = item.cancelRunningTools === true
        ? preparePausedUnpairedHitlForResume({
            records: ctx.host.records,
            interactionChannel: ctx.host.interactions,
            conv,
            cancelRunningTools: true,
            stamp,
          })
        : { kind: 'none' as const };
      const preparedHitl = hitlPlan.kind === 'settled'
        ? { changes: hitlPlan.changes, cancelled: hitlPlan.cancelledInteractions }
        : item.cancelRunningTools === true
          ? ctx.host.interactions.prepareCancelForConversations(new Set([ctx.host.conversationId]), 'directive-interrupted')
          : { changes: [] as Change[], cancelled: [] };
      const pausedDels = settleTargetPausedDelegationsChanges(
        ctx.host.records,
        ctx.host.conversationId,
        'user_interrupt',
        stamp,
      );
      const ownedOpenRefs = conv.activeTurnId === null
        ? []
        : collectDelegatorTurnOpenCallRefs(ctx.host.records, ctx.host.conversationId, conv.activeTurnId);
      const filteredPausedChanges = pausedDels.changes.filter(ch => {
        if (ch.id.startsWith('delegation:')) {
          return !settledReclaimRefs.has(ch.id.slice('delegation:'.length));
        }
        if (item.reclaimQueuedInputs === true && ch.id.includes(':pending-directive:')) {
          return false;
        }
        return true;
      });
      const paused: ConversationRecord = {
        ...conv,
        lifecycle: 'paused',
        pauseReason: 'user_interrupt',
        pauseNote: undefined,
        ...(hitlPlan.kind === 'settled' ? { messageCount: hitlPlan.nextMessageCount } : {}),
      };
      const applied = { lifecycle: 'paused' as const, pauseReason: 'user_interrupt' as const };
      const extra = buildExtraChanges?.(applied) ?? [];
      ctx.host.commitChanges([
        ...preparedHitl.changes,
        ...reclaimChanges,
        ...filteredPausedChanges,
        conversationChange(paused),
        ...extra,
      ]);
      ctx.host.waitGraph.removeDelegationEdges([...reclaimedDels.settledCallRefs, ...pausedDels.settledCallRefs, ...ownedOpenRefs]);
      ctx.pruneSettledQueues(pausedDels.reclaimedDirectiveIds);
      if (preparedHitl.cancelled.length > 0) ctx.host.interactions.adoptCancelled(preparedHitl.cancelled);
      ctx.host.adoptConversation(paused);
      for (const id of new Set([...reclaimedDels.affectedDelegatorIds, ...pausedDels.affectedDelegatorIds])) {
        ctx.host.waitGraph.notify(id);
      }
      ctx.phaseValue = 'Paused';
      ctx.host.onStateChanged?.();
      return applied;
    }
    if (conv.lifecycle === 'idle' && !hasDirectiveMessage(item.reduced)) {
      const preparedHitl = item.cancelRunningTools === true
        ? ctx.host.interactions.prepareCancelForConversations(new Set([ctx.host.conversationId]), 'directive-interrupted')
        : { changes: [] as Change[], cancelled: [] };
      const result = applyDriverIdleBindingOnly(
        ctx,
        conv,
        item,
        [...preparedHitl.changes, ...reclaimChanges],
        buildExtraChanges,
      );
      ctx.host.waitGraph.removeDelegationEdges(reclaimedDels.settledCallRefs);
      if (preparedHitl.cancelled.length > 0) ctx.host.interactions.adoptCancelled(preparedHitl.cancelled);
      for (const id of reclaimedDels.affectedDelegatorIds) ctx.host.waitGraph.notify(id);
      return result;
    }
    const resumeExisting = conv.lifecycle === 'paused';
    if (resumeExisting) {
      const hitlOutcome = resumeDriverPausedWithHitlDirective(
        ctx,
        conv,
        item,
        'interrupt',
        reclaimChanges,
        buildExtraChanges,
      );
      if (hitlOutcome !== null) {
        ctx.host.waitGraph.removeDelegationEdges(reclaimedDels.settledCallRefs);
        for (const id of reclaimedDels.affectedDelegatorIds) ctx.host.waitGraph.notify(id);
        return hitlOutcome;
      }
    }
    let appliedBinding: ActiveBinding | undefined;
    const turnId = ctx.startLoop(item.requestId, {
      resumeExistingTurn: resumeExisting,
      openingDirective: item,
      buildExtraChanges: (tid, binding) => {
        appliedBinding = binding;
        return [...reclaimChanges, ...(buildExtraChanges?.({ turnId: tid, lifecycle: 'active', binding }) ?? [])];
      },
    });
    ctx.host.waitGraph.removeDelegationEdges(reclaimedDels.settledCallRefs);
    for (const id of reclaimedDels.affectedDelegatorIds) ctx.host.waitGraph.notify(id);
    return { turnId, lifecycle: 'active', ...(appliedBinding === undefined ? {} : { binding: appliedBinding }) };
  }

  const applied = {
    ...(ctx.activeTurnId === null ? {} : { turnId: ctx.activeTurnId }),
    lifecycle: (isEmpty ? 'paused' : 'active') as ConversationRecord['lifecycle'],
    ...(isEmpty ? { pauseReason: 'user_interrupt' as const } : {}),
    binding: item.nextBinding,
  };
  const extra = buildExtraChanges?.(applied) ?? [];
  const preparedHitl = item.cancelRunningTools === true
    ? ctx.host.interactions.prepareCancelForConversations(new Set([ctx.host.conversationId]), 'directive-interrupted')
    : { changes: [] as Change[], cancelled: [] };
  const commitBatch: Change[] = [
    ...preparedHitl.changes,
    ...reclaimChanges,
    ...(isEmpty ? [] : [pendingDirectiveChange(toPendingDirectiveRecord(ctx, item, 'queued', stamp))]),
    ...extra,
  ];
  if (commitBatch.length > 0) ctx.host.commitChanges(commitBatch);
  ctx.host.waitGraph.removeDelegationEdges(reclaimedDels.settledCallRefs);
  for (const id of reclaimedDels.affectedDelegatorIds) ctx.host.waitGraph.notify(id);
  if (preparedHitl.cancelled.length > 0) ctx.host.interactions.adoptCancelled(preparedHitl.cancelled);

  ctx.pendingInterrupt = item;
  runDetachedFromCommitLock(() => {
    ctx.streamAbort?.abort(new ServiceError('directive-interrupted'));
    if (item.cancelRunningTools === true) {
      const toCancel = new Set<string>(ctx.activeToolCallRefs);
      for (const snap of ctx.schedulingTurn?.scheduler.snapshot() ?? []) {
        if (snap.state === 'running' || snap.state === 'queued') {
          toCancel.add(snap.callRef);
        }
      }
      for (const ref of toCancel) {
        ctx.schedulingTurn?.scheduler.cancel(ref);
      }
      ctx.batchToolsAbort?.abort(new ServiceError('directive-interrupted'));
    }
    ctx.notifyBoundary();
  });
  return applied;
}

/** Schedule post-cancel FIFO drain when preserved queued `followUp` directives remain on an idle conversation. */
export function trySchedulePreservedDrain(ctx: DriverDrainContext): boolean {
  const latest = ctx.host.getConversation(ctx.host.conversationId);
  const shouldDrain =
    latest !== undefined
    && latest.lifecycle === 'idle'
    && !ctx.host.sessionSignal.aborted
    && ctx.pendingCancel === null
    && !ctx.host.isClosing(ctx.host.conversationId)
    && ctx.host.isCompatible()
    && (
      ctx.followUpQueue.length > 0
      || loadQueuedPendingDirectives(ctx.host.records, latest.conversationId).length > 0
    );
  if (shouldDrain) {
    scheduleDriverDrain(ctx);
    return true;
  }
  return false;
}

/** Apply a `cancel` directive on this conversation (aborts stream + tools + turns; never closes `persistent` conversations). */
export async function submitDriverCancel(
  ctx: DriverDrainContext,
  requestId: string,
  buildExtraChanges?: (conv: ConversationRecord) => readonly Change[],
  reclaimQueuedInputs = true,
  deferDrain = false,
): Promise<{ cancelledInteractions: number }> {
  const conv = ctx.host.getConversation(ctx.host.conversationId);
  if (conv === undefined || ctx.host.isClosing(ctx.host.conversationId)) {
    return { cancelledInteractions: 0 };
  }

  const cancelState: PendingCancelState = {
    requestId,
    reclaimQueuedInputs,
    buildExtraChanges,
    extraCommitted: false,
  };
  ctx.pendingCancel = cancelState;
  ctx.lastCancelledInteractions = 0;
  if (reclaimQueuedInputs) {
    ctx.followUpQueue.length = 0;
  }
  ctx.steerQueue.length = 0;
  ctx.pendingInterrupt = null;

  if (ctx.loopPromise !== null) {
    ctx.streamAbort?.abort(new ServiceError('cancelled'));
    ctx.batchToolsAbort?.abort(new ServiceError('cancelled'));
    ctx.turnAbort?.abort(new ServiceError('cancelled'));
    ctx.schedulingTurn?.stop();
    ctx.notifyBoundary();
    await ctx.loopPromise.catch(() => undefined);
  }

  if (!cancelState.extraCommitted) {
    await ctx.host.runWithCommitLock(async () => {
      const latest = ctx.host.getConversation(ctx.host.conversationId);
      if (latest === undefined || ctx.host.isClosing(ctx.host.conversationId)) {
        return;
      }
      const stamp = now();
      const prepared = ctx.host.interactions.prepareCancelForConversations(
        new Set([ctx.host.conversationId]),
        'conversation-cancelled',
      );
      const reclaimed = reclaimDurableDirectives(ctx, reclaimQueuedInputs, stamp);
      const changes: Change[] = [...prepared.changes, ...reclaimed.changes];
      const settledDelRefs = new Set<string>();
      const affectedDelegators = new Set<string>();
      let ownedOpenRefs: string[] = [];
      let nextConv = latest;
      if (latest.lifecycle !== 'closed') {
        const metaView = getBranchMetaView(ctx.host.records);
        const runningCalls: CallRecord[] = [];
        if (metaView !== undefined) {
          for (const slot of metaView.calls(ctx.host.conversationId)) {
            if (slot.meta.status !== 'running') continue;
            const raw = ctx.host.records.get(`call:${slot.meta.callRef}`);
            if (!isJsonObject(raw)) continue;
            const call = parseCall(slot.meta.callRef, raw);
            if (call.conversationId === ctx.host.conversationId && call.status === 'running') {
              runningCalls.push(call);
            }
          }
        } else {
          for (const key of ctx.host.records.keys()) {
            if (!key.startsWith('call:')) continue;
            const raw = ctx.host.records.get(key);
            if (!isJsonObject(raw)) continue;
            const callRef = key.slice('call:'.length);
            const call = parseCall(callRef, raw);
            if (call.conversationId === ctx.host.conversationId && call.status === 'running') {
              runningCalls.push(call);
            }
          }
        }
        let msgCursor = latest.messageCount;
        if (runningCalls.length > 0) {
          const pairedRefs = new Set<string>();
          const callIdByRef = new Map<string, string>();
          if (metaView !== undefined) {
            const runningRefSet = new Set(runningCalls.map(c => c.callRef));
            const slots = metaView.messagesForConversation(ctx.host.conversationId);
            for (const slot of slots) {
              if (slot.meta.role === 'tool' && typeof slot.meta.callRef === 'string') {
                pairedRefs.add(slot.meta.callRef);
              }
            }
            for (const slot of slots) {
              const refs = slot.meta.assistantToolCallRefs;
              if (slot.meta.role !== 'assistant' || refs === undefined || !refs.some(r => runningRefSet.has(r))) continue;
              const key = messageKey(ctx.host.conversationId, slot.meta.index);
              const rawMsg = ctx.host.records.get(key);
              if (rawMsg === undefined) continue;
              const msg = parseStoredMessage(key, ctx.host.conversationId, rawMsg);
              for (const tc of msg.toolCalls ?? []) callIdByRef.set(tc.callRef, tc.id);
            }
          } else {
            const existingMsgs = loadConversationMessages(ctx.host.records, ctx.host.conversationId);
            for (const msg of existingMsgs) {
              if (msg.role === 'assistant') {
                for (const tc of msg.toolCalls ?? []) callIdByRef.set(tc.callRef, tc.id);
              } else if (msg.role === 'tool' && msg.callRef) {
                pairedRefs.add(msg.callRef);
              }
            }
          }
          for (const call of runningCalls) {
            const callRef = call.callRef;
            const notStarted = call.dispatchStarted !== true;
            const isUncertain = !notStarted && !isCallReplaySafe(call);
            const code = isUncertain ? 'result-unknown' : 'cancelled';
            const status: CallRecord['status'] = notStarted ? 'not-executed' : 'failed';
            const msg = isUncertain
              ? `Tool "${call.name}" cancelled after dispatch started; external effect is uncertain.`
              : `Tool "${call.name}" cancelled.`;
            const receipt = errorContent(code, msg);
            changes.push(
              callChange({
                ...call,
                status,
                ...(isUncertain ? { effectUncertain: true } : {}),
                receiptContent: receipt,
                receiptIsError: true,
                error: { code, message: msg, ...(isUncertain ? { effectUncertain: true } : {}) },
              }),
            );
            if (!pairedRefs.has(callRef)) {
              const callId = callIdByRef.get(callRef) ?? call.callId ?? call.schedule?.callId ?? callRef;
              changes.push(
                messageChange(ctx.host.conversationId, {
                  index: msgCursor,
                  role: 'tool',
                  content: receipt,
                  callRef,
                  callId,
                  name: call.name,
                  isError: true,
                  turnId: call.turnId,
                  requestId: call.requestId,
                  createdAt: stamp,
                }),
              );
              msgCursor += 1;
              pairedRefs.add(callRef);
            }
          }
        }
        if (latest.activeTurnId !== null) {
          const rawTurn = ctx.host.records.get(`conv:${ctx.host.conversationId}:turn:${latest.activeTurnId}`);
          if (isJsonObject(rawTurn) && rawTurn.status === 'running') {
            const turn = rawTurn as unknown as TurnRecord;
            changes.push(
              turnChange({
                ...turn,
                status: 'cancelled',
                error: { code: 'cancelled' },
                finishedAt: stamp,
              }),
            );
          }
          const runningDelSettled = settleTargetRunningDelegationChanges(
            ctx.host.records,
            ctx.host.conversationId,
            latest.activeTurnId,
            'cancelled',
            buildDelegationOutcome({ status: 'cancelled', error: { code: 'cancelled' } }),
            stamp,
          );
          changes.push(...runningDelSettled.changes);
          for (const ref of runningDelSettled.settledCallRefs) settledDelRefs.add(ref);
          for (const id of runningDelSettled.affectedDelegatorIds) affectedDelegators.add(id);
          ownedOpenRefs = collectDelegatorTurnOpenCallRefs(
            ctx.host.records,
            ctx.host.conversationId,
            latest.activeTurnId,
          );
        }
        const shouldClose =
          latest.retention === 'ephemeral'
          && ctx.host.conversationId !== ctx.host.getSessionMeta().rootConversationId;
        let nextMeta: SessionMetaRecord | null = null;
        if (shouldClose) {
          if (!reclaimQueuedInputs) {
            changes.push(...reclaimDurableDirectives(ctx, true, stamp).changes);
          }
          changes.push(...cancelQueuedInboxChanges(ctx.host.records, ctx.host.conversationId, stamp));
          const closedDels = settleClosedSubtreeDelegationsChanges(
            ctx.host.records,
            new Set([ctx.host.conversationId]),
            settledDelRefs,
            stamp,
          );
          changes.push(...closedDels.changes);
          for (const ref of closedDels.settledCallRefs) settledDelRefs.add(ref);
          for (const id of closedDels.affectedDelegatorIds) affectedDelegators.add(id);
          ctx.followUpQueue.length = 0;
          ctx.steerQueue.length = 0;
          ctx.pendingInterrupt = null;
          nextMeta = maybeResetForegroundOnClose(ctx.host.getSessionMeta(), new Set([ctx.host.conversationId]));
          if (nextMeta !== null) {
            changes.push(sessionMetaChange(nextMeta));
          }
        } else {
          if (reclaimed.reclaimed.length > 0) {
            const reclaimedDels = settleReclaimedDelegationDirectivesChanges(
              ctx.host.records,
              reclaimed.reclaimed,
              settledDelRefs,
              stamp,
            );
            changes.push(...reclaimedDels.changes);
            for (const ref of reclaimedDels.settledCallRefs) settledDelRefs.add(ref);
            for (const id of reclaimedDels.affectedDelegatorIds) affectedDelegators.add(id);
          }
          if (latest.stagedEvents.length > 0) {
            const materialized = materializeRuntimeEvents({
              events: latest.stagedEvents,
              startIndex: msgCursor,
              ...(latest.activeTurnId === null ? {} : { turnId: latest.activeTurnId }),
              requestId,
            });
            for (const msg of materialized) {
              changes.push(messageChange(ctx.host.conversationId, msg));
            }
            msgCursor += materialized.length;
          }
        }
        const needsLifecycleUpdate =
          shouldClose
          || latest.lifecycle !== 'idle'
          || latest.activeTurnId !== null
          || latest.pauseReason !== undefined
          || latest.pauseNote !== undefined
          || latest.stagedEvents.length > 0
          || msgCursor !== latest.messageCount;
        if (needsLifecycleUpdate) {
          nextConv = {
            ...latest,
            lifecycle: shouldClose ? 'closed' : 'idle',
            pauseReason: undefined,
            pauseNote: undefined,
            activeTurnId: null,
            messageCount: msgCursor,
            stagedEvents: [],
            ...(shouldClose ? { closedAt: stamp } : {}),
          };
          changes.push(conversationChange(nextConv));
        }
        const extraChanges = buildExtraChanges !== undefined ? buildExtraChanges(nextConv) : [];
        commitIdleCancelChanges(ctx, changes, extraChanges);
        ctx.host.waitGraph.removeDelegationEdges([...settledDelRefs, ...ownedOpenRefs]);
        cancelState.extraCommitted = true;
        if (prepared.cancelled.length > 0) {
          ctx.host.interactions.adoptCancelled(prepared.cancelled);
          ctx.lastCancelledInteractions += prepared.cancelled.length;
        }
        if (nextMeta !== null) {
          ctx.host.adoptMeta(nextMeta);
        }
        if (nextConv !== latest) {
          ctx.host.adoptConversation(nextConv);
          ctx.activeTurnId = null;
          ctx.phaseValue = nextConv.lifecycle === 'closed' ? 'Closed' : 'Idle';
          if (nextConv.lifecycle === 'idle') ctx.quotaTracker.reset();
        }
        for (const id of affectedDelegators) {
          ctx.host.waitGraph.notify(id);
        }
      } else {
        const extraChanges = buildExtraChanges !== undefined ? buildExtraChanges(nextConv) : [];
        commitIdleCancelChanges(ctx, changes, extraChanges);
        cancelState.extraCommitted = true;
        if (prepared.cancelled.length > 0) {
          ctx.host.interactions.adoptCancelled(prepared.cancelled);
          ctx.lastCancelledInteractions += prepared.cancelled.length;
        }
      }
    });
  }

  if (ctx.host.getConversation(ctx.host.conversationId)?.lifecycle === 'closed') {
    ctx.host.backgroundTasks.stopConversation(ctx.host.conversationId);
    void ctx.compaction.close();
  }

  const cancelledInteractions = ctx.lastCancelledInteractions;
  if (!ctx.host.isClosing(ctx.host.conversationId)) {
    ctx.clearCancelledPartialOutput();
  }
  ctx.pendingCancel = null;
  const scheduledDrain = !deferDrain && !reclaimQueuedInputs && trySchedulePreservedDrain(ctx);
  ctx.host.onStateChanged?.();
  if (!scheduledDrain) {
    ctx.wakeIdleWaiters();
  }
  return { cancelledInteractions };
}

function commitIdleCancelChanges(
  ctx: DriverDrainContext,
  changes: readonly Change[],
  extraChanges: readonly Change[],
): void {
  const allChanges = [...changes, ...extraChanges];
  if (allChanges.length === 0) return;
  if (estimateChangesBytes(allChanges) <= CLOSE_CHUNK_BUDGET_BYTES) {
    ctx.host.commitChanges(allChanges);
    return;
  }
  const primary: Change[] = [];
  const rest: Change[] = [];
  for (const ch of changes) {
    if (ch.id === `conversation:${ctx.host.conversationId}` || ch.id === 'session:meta' || ch.id.includes(':msg:')) {
      primary.push(ch);
    } else {
      rest.push(ch);
    }
  }
  const chunks: Change[][] = [
    ...packChangeGroupsIntoChunks([primary]),
    ...packChangeGroupsIntoChunks(rest.map(ch => [ch])),
  ];
  if (extraChanges.length > 0) {
    const last = chunks[chunks.length - 1];
    if (last !== undefined && estimateChangesBytes([...last, ...extraChanges]) <= CLOSE_CHUNK_BUDGET_BYTES) {
      chunks[chunks.length - 1] = [...last, ...extraChanges];
    } else {
      chunks.push([...extraChanges]);
    }
  }
  for (const chunk of chunks) {
    ctx.host.commitChanges(chunk);
  }
}
