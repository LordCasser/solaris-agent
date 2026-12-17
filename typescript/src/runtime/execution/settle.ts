/** CompletionGate (strict/collaborative/TaskBoard clean/SettlePolicy/Paused(host_pause)) and terminal turn finalizers. */
import {
  DEFAULT_MAX_SETTLE_BOUNCES,
  type SettleCandidate,
  type SettleDecision,
  type SettlePolicyFn,
  type TurnSettleContext,
} from '../../definitions/profile.js';
import { ModelError } from '../../errors/modelError.js';
import { ServiceError } from '../../errors/serviceError.js';
import { publicDiagnostics } from '../../llm/attempt.js';
import {
  CLOSE_CHUNK_BUDGET_BYTES,
  conversationChange,
  estimateChangesBytes,
  maybeResetForegroundOnClose,
  messageChange,
  packChangeGroupsIntoChunks,
  sessionMetaChange,
  turnChange,
  type ConversationRecord,
  type SessionMetaRecord,
  type TurnRecord,
} from '../../records/conversation.js';
import {
  buildDelegationOutcome,
  isAbnormalOrPausedDelegationStatus,
  isOpenDelegationStatus,
  loadDelegationsForTurn,
} from '../../records/delegation.js';
import { materializeTurnPartialOutput } from '../../records/partialOutput.js';
import {
  buildCompletionSettleFeedbackEvent,
  buildStrictModeNudgeEvent,
  buildTaskBoardSettleReminderEvent,
  materializeRuntimeEvents,
} from '../../records/runtimeEvent.js';
import { loadTaskBoard } from '../../records/taskBoard.js';
import type { Change } from '../../storage/journal.js';
import { canPersist, clone, isJsonObject } from '../../util/json.js';
import { now } from '../../util/time.js';
import {
  collectDelegatorTurnOpenCallRefs,
  isDelegationHitlBlocked,
  settleClosedSubtreeDelegationsChanges,
  settleReclaimedDelegationDirectivesChanges,
  settleTargetPausedDelegationsChanges,
  settleTargetRunningDelegationChanges,
} from '../collaboration/delegationLifecycle.js';
import { cancelQueuedInboxChanges, hasActiveWakeableInbox } from '../collaboration/inbox.js';
import type { SchedulingTurn } from '../scheduler/schedulingTurn.js';
import { runConversationProbe, type SidebandPort } from '../sideband.js';
import { checkTaskBoardCleanOnSettle } from '../taskboard.js';
import { reclaimDurableDirectives } from './boundary.js';
import type { CompletionCandidate, DriverExecutionContext } from './types.js';

const STRICT_REMINDER =
  'Strict completion mode is enabled: you must call `submit_turn_output` alone in a tool call '
  + 'with JSON matching the required output schema before finishing this turn.';

function commitTerminalWithOptionalChunking(
  ctx: DriverExecutionContext,
  plan: {
    readonly singleBatchChanges: readonly Change[];
    readonly chunkedPrimaryGroups: readonly (readonly Change[])[];
    readonly chunkedTailChanges: readonly Change[];
    readonly finalExtraChanges: readonly Change[];
    readonly safePointOnFinal: boolean;
  },
): void {
  if (estimateChangesBytes(plan.singleBatchChanges) <= CLOSE_CHUNK_BUDGET_BYTES) {
    ctx.host.commitChanges(
      plan.singleBatchChanges,
      plan.safePointOnFinal ? { safePoint: true } : undefined,
    );
    return;
  }
  const chunks: Change[][] = [
    ...packChangeGroupsIntoChunks(plan.chunkedPrimaryGroups),
    ...packChangeGroupsIntoChunks(plan.chunkedTailChanges.map(ch => [ch])),
  ];
  if (plan.finalExtraChanges.length > 0) {
    const last = chunks[chunks.length - 1];
    const finalIds = new Set(plan.finalExtraChanges.map(ch => ch.id));
    if (
      last !== undefined
      && !last.some(ch => finalIds.has(ch.id))
      && estimateChangesBytes([...last, ...plan.finalExtraChanges]) <= CLOSE_CHUNK_BUDGET_BYTES
    ) {
      chunks[chunks.length - 1] = [...last, ...plan.finalExtraChanges];
    } else {
      chunks.push(...packChangeGroupsIntoChunks([plan.finalExtraChanges]));
    }
  }
  const committed: Change[] = [];
  try {
    for (let i = 0; i < chunks.length; i += 1) {
      const isFinal = i === chunks.length - 1;
      const chunk = chunks[i]!;
      ctx.host.commitChanges(chunk, isFinal && plan.safePointOnFinal ? { safePoint: true } : undefined);
      committed.push(...chunk);
    }
  } catch (error) {
    for (const ch of committed) {
      if (ch.id === 'session:meta') {
        ctx.host.adoptMeta(ch.value as SessionMetaRecord);
      } else if (ch.id === `conversation:${ctx.host.conversationId}`) {
        ctx.host.adoptConversation(ch.value as ConversationRecord);
      }
    }
    throw error;
  }
}

/** CompletionGate:
 *  1. Drain active scheduled tools & direct active child conversations;
 *  2. Enforce `CompletionPolicy` (`open` | `strict` | `collaborative`), `TaskBoard` clean guard, and host `SettlePolicy`;
 *  3. Transition persistent -> `idle` (resetting Tier 1 quotas!) or ephemeral -> `closed`. */
export async function executeCompletionGate(
  ctx: DriverExecutionContext,
  turnId: string,
  requestId: string,
  schedulingTurn: SchedulingTurn,
  schedulingEnabled: boolean,
  candidate: CompletionCandidate,
  signal: AbortSignal,
): Promise<'finished' | 'keep-candidate' | 'clear-candidate'> {
  const cid = ctx.host.conversationId;
  ctx.phaseValue = 'CompletionGate';

  // 1. Wait for any in-flight scheduled tool work / unseen late results.
  if (schedulingEnabled) {
    const ready = await schedulingTurn.readyToFinish(signal);
    if (!ready) return 'clear-candidate';
  }

  // 2. Drain formal delegations owned by `(cid, turnId)` via the unique 4-level priority order
  //    (POSIX WUNTRACED / OTP DOWN preemption, SIGTTIN strict non-empty transitive HITL clock freeze,
  //     SuspendedWait phase, and turnDurationMs timeout racing).
  let exitSuspend: (() => void) | null = null;
  let inGateWait = false;
  let releaseHitlFreeze: (() => void) | null = null;
  const syncHitlFreeze = (shouldFreeze: boolean): void => {
    if (shouldFreeze && releaseHitlFreeze === null) {
      releaseHitlFreeze = ctx.quotaTracker.enterHitlWait();
    } else if (!shouldFreeze && releaseHitlFreeze !== null) {
      releaseHitlFreeze();
      releaseHitlFreeze = null;
    }
  };
  try {
    while (true) {
      if (signal.aborted || ctx.pendingCancel !== null) return 'clear-candidate';

      const owned = loadDelegationsForTurn(ctx.host.records, cid, turnId);
      // Level 1: Unseen abnormal or paused settled delegation -> immediate preemption to BoundaryCommit
      if (
        owned.some(
          d => isAbnormalOrPausedDelegationStatus(d.status) && !d.deliveredToDelegator && !d.observedByDelegator,
        )
      ) {
        return 'clear-candidate';
      }

      // Level 2: Open (`queued` | `running`) delegations -> suspend and wait
      const openDelegations = owned.filter(d => isOpenDelegationStatus(d.status));
      if (openDelegations.length > 0) {
        if (ctx.hasInterruptiveBoundary() || hasActiveWakeableInbox(ctx.host.records, cid)) {
          return 'keep-candidate';
        }
        if (exitSuspend === null) {
          exitSuspend = ctx.enterSuspendPhase();
        }
        if (!inGateWait) {
          inGateWait = true;
          ctx.host.waitGraph.enterDelegationGateWait(cid);
        }

        const { promise, resolve } = Promise.withResolvers<void>();
        let woke = false;
        const wake = (): void => {
          if (woke) return;
          woke = true;
          resolve();
        };
        const offGraph = ctx.host.waitGraph.subscribe(wake);
        const offBoundary = ctx.onBoundary(wake);
        try {
          if (
            signal.aborted
            || ctx.pendingCancel !== null
            || ctx.hasInterruptiveBoundary()
            || hasActiveWakeableInbox(ctx.host.records, cid)
          ) {
            continue;
          }
          const freshOwned = loadDelegationsForTurn(ctx.host.records, cid, turnId);
          if (
            freshOwned.some(
              d => isAbnormalOrPausedDelegationStatus(d.status) && !d.deliveredToDelegator && !d.observedByDelegator,
            )
          ) {
            return 'clear-candidate';
          }
          const freshOpen = freshOwned.filter(d => isOpenDelegationStatus(d.status));
          if (freshOpen.length === 0) {
            continue;
          }
          const allHitlBlocked = freshOpen.every(d =>
            isDelegationHitlBlocked({
              records: ctx.host.records,
              delegation: d,
              getConversation: id => ctx.host.getConversation(id),
              hasPendingInteraction: id => ctx.host.interactions.listPending({ conversationId: id }).length > 0,
              isInDelegationGateWait: id => ctx.host.waitGraph.isInDelegationGateWait(id),
              visited: new Set([cid]),
            }),
          );
          syncHitlFreeze(allHitlBlocked);
          if (!woke) {
            await ctx.quotaTracker.raceWithTurnDuration(
              promise,
              () => ctx.host.getConversation(cid)?.activeBinding.turnDurationMs,
              signal,
            );
          }
        } finally {
          offGraph();
          offBoundary();
        }
        continue;
      }

      // Level 3: All owned delegations settled; any unseen settled delegation -> single-batch delivery in BoundaryCommit
      if (owned.some(d => !isOpenDelegationStatus(d.status) && !d.deliveredToDelegator && !d.observedByDelegator)) {
        return 'clear-candidate';
      }

      // Level 4: Zero open delegations and all settled delegations already seen -> straight to Step ③
      break;
    }
  } finally {
    syncHitlFreeze(false);
    if (inGateWait) {
      inGateWait = false;
      ctx.host.waitGraph.leaveDelegationGateWait(cid);
    }
    if (exitSuspend !== null) {
      exitSuspend();
      exitSuspend = null;
      const currentPhase: string = ctx.phaseValue;
      if (currentPhase !== 'Paused' && currentPhase !== 'Closed' && currentPhase !== 'Idle') {
        ctx.phaseValue = 'CompletionGate';
      }
    }
  }

  // Re-check for late arrivals right before committing turn completion.
  if (ctx.hasExternalBoundary() || hasActiveWakeableInbox(ctx.host.records, cid)) {
    return 'keep-candidate';
  }

  // 3. Enforce CompletionPolicy (`strict` rejects plain reply without `submit_turn_output`).
  const gateProfile = ctx.activeProfile();
  if (candidate.kind === 'reply' && gateProfile.completion.mode === 'strict') {
    await ctx.host.runWithCommitLock(async () => {
      const conv = ctx.host.getConversation(cid);
      if (conv === undefined || conv.lifecycle === 'closed' || ctx.host.isClosing(cid)) return;
      const stamp = now();
      const changes: Change[] = [];
      let cursor = conv.messageCount;
      if (candidate.alreadyCommitted !== true) {
        changes.push(
          messageChange(cid, {
            index: cursor,
            role: 'assistant',
            content: candidate.text,
            model: candidate.model,
            ...(candidate.modelBindingHash === undefined ? {} : { modelBindingHash: candidate.modelBindingHash }),
            blocks: candidate.blocks,
            responseRef: candidate.responseRef,
            turnId,
            requestId,
            createdAt: stamp,
          }),
        );
        cursor += 1;
      }
      const reminderEvent = buildStrictModeNudgeEvent({ message: STRICT_REMINDER, createdAt: stamp });
      const eventMsgs = materializeRuntimeEvents({
        events: [reminderEvent],
        startIndex: cursor,
        turnId,
        requestId,
      });
      for (const m of eventMsgs) changes.push(messageChange(cid, m));
      cursor += eventMsgs.length;
      const nextConv: ConversationRecord = { ...conv, messageCount: cursor };
      changes.push(conversationChange(nextConv));
      ctx.host.commitChanges(changes);
      ctx.host.adoptConversation(nextConv);
    });
    return 'clear-candidate';
  }

  // 3b. Enforce optional TaskBoard clean-settle guard (`requireCleanOnSettle`, max once per board `rev`).
  if (gateProfile.taskBoard?.requireCleanOnSettle === true) {
    const dirty = checkTaskBoardCleanOnSettle(ctx.host.records, cid, ctx.cleanBoardRemindedRev);
    if (dirty !== null) {
      ctx.cleanBoardRemindedRev = dirty.rev;
      await ctx.host.runWithCommitLock(async () => {
        const conv = ctx.host.getConversation(cid);
        if (conv === undefined || conv.lifecycle === 'closed' || ctx.host.isClosing(cid)) return;
        const stamp = now();
        const changes: Change[] = [];
        let cursor = conv.messageCount;
        if (candidate.kind === 'reply' && candidate.alreadyCommitted !== true) {
          changes.push(
            messageChange(cid, {
              index: cursor,
              role: 'assistant',
              content: candidate.text,
              model: candidate.model,
              ...(candidate.modelBindingHash === undefined ? {} : { modelBindingHash: candidate.modelBindingHash }),
              blocks: candidate.blocks,
              responseRef: candidate.responseRef,
              turnId,
              requestId,
              createdAt: stamp,
            }),
          );
          cursor += 1;
        }
        const reminderEvent = buildTaskBoardSettleReminderEvent({
          rev: dirty.rev,
          inProgressIds: dirty.inProgressIds,
          message: dirty.message,
          createdAt: stamp,
        });
        const eventMsgs = materializeRuntimeEvents({
          events: [reminderEvent],
          startIndex: cursor,
          turnId,
          requestId,
        });
        for (const msg of eventMsgs) changes.push(messageChange(cid, msg));
        cursor += eventMsgs.length;
        const nextConv: ConversationRecord = { ...conv, messageCount: cursor };
        changes.push(conversationChange(nextConv));
        ctx.host.commitChanges(changes);
        ctx.host.adoptConversation(nextConv);
      });
      return 'clear-candidate';
    }
  }

  // 3c. Evaluate optional host settle policy (`settlePresets[activeBinding.settlePreset]` or `onBeforeSettle`).
  let resolvedOutput = candidate.kind === 'contract' ? candidate.output : candidate.text;
  const convSnapshot = ctx.host.getConversation(cid)!;
  const completion = gateProfile.completion;
  const activePreset = convSnapshot.activeBinding.settlePreset;
  let policyFn: SettlePolicyFn | undefined;
  let effectivePreset: string | null = null;
  if (activePreset === null) {
    policyFn = undefined;
    effectivePreset = null;
  } else if (typeof activePreset === 'string') {
    effectivePreset = activePreset;
    policyFn = completion.settlePresets?.[activePreset];
  } else {
    policyFn = completion.onBeforeSettle;
  }

  if (policyFn !== undefined) {
    const maxBounces = completion.maxSettleBounces ?? DEFAULT_MAX_SETTLE_BOUNCES;
    const settleAbort = new AbortController();
    ctx.streamAbort = settleAbort;
    const onTurnAbort = (): void => {
      if (!settleAbort.signal.aborted) settleAbort.abort(signal.reason);
    };
    signal.addEventListener('abort', onTurnAbort, { once: true });
    const offBoundaryAbort = ctx.onBoundary(() => {
      if (ctx.pendingInterrupt !== null || ctx.pendingCancel !== null) {
        if (!settleAbort.signal.aborted) settleAbort.abort(new ServiceError('cancelled'));
      }
    });

    const basePort = ctx.host.createSidebandPort(cid);
    const settlePort: SidebandPort = candidate.kind !== 'reply' || candidate.alreadyCommitted === true
      ? basePort
      : {
          ...basePort,
          captureSnapshot: includeDeferredToolCatalog => {
            const snap = basePort.captureSnapshot(includeDeferredToolCatalog);
            return {
              ...snap,
              messages: [
                ...snap.messages,
                {
                  role: 'assistant',
                  content: candidate.text,
                  model: candidate.model,
                  ...(candidate.modelBindingHash === undefined ? {} : { modelBindingHash: candidate.modelBindingHash }),
                  blocks: clone(candidate.blocks),
                },
              ],
            };
          },
        };

    const settleCandidate: SettleCandidate = candidate.kind === 'reply'
      ? {
          kind: 'reply',
          text: candidate.text,
          model: candidate.model,
          responseRef: candidate.responseRef,
        }
      : {
          kind: 'contract',
          output: clone(candidate.output),
        };
    const convMeta = ctx.frozenConversationMetadata(convSnapshot);
    const settleCtx: TurnSettleContext = {
      sessionId: ctx.host.sessionId,
      conversationId: cid,
      parentConversationId: convSnapshot.parentId,
      depth: convSnapshot.depth,
      profileKey: convSnapshot.profileKey,
      turnId,
      candidate: settleCandidate,
      bounceCount: ctx.settleBounceCount,
      maxSettleBounces: maxBounces,
      preset: effectivePreset,
      ...(convMeta === undefined ? {} : { conversationMetadata: convMeta }),
      taskBoard: loadTaskBoard(ctx.host.records, cid),
      probe: options =>
        runConversationProbe(settlePort, {
          ...options,
          signal: options.signal === undefined
            ? settleAbort.signal
            : AbortSignal.any([settleAbort.signal, options.signal]),
        }),
      signal: settleAbort.signal,
    };

    let decision: SettleDecision;
    try {
      decision = await ctx.quotaTracker.raceWithTurnDuration(
        Promise.resolve(policyFn(settleCtx)),
        () => ctx.host.getConversation(cid)?.activeBinding.turnDurationMs,
        settleAbort.signal,
      );
    } catch (err) {
      if (!settleAbort.signal.aborted) {
        settleAbort.abort(err);
      }
      if (signal.aborted || ctx.pendingCancel !== null || ctx.pendingInterrupt !== null) {
        return 'keep-candidate';
      }
      throw err;
    } finally {
      if (!settleAbort.signal.aborted) {
        settleAbort.abort(new ServiceError('cancelled'));
      }
      signal.removeEventListener('abort', onTurnAbort);
      offBoundaryAbort();
      if (ctx.streamAbort === settleAbort) ctx.streamAbort = null;
    }

    if (signal.aborted || ctx.pendingCancel !== null || ctx.hasExternalBoundary() || hasActiveWakeableInbox(ctx.host.records, cid)) {
      return 'keep-candidate';
    }
    if (!isJsonObject(decision) || (decision.action !== 'settle' && decision.action !== 'continue' && decision.action !== 'pause')) {
      throw new ServiceError('invalid-settle-decision', 500);
    }

    if (decision.action === 'continue') {
      if (typeof decision.feedback !== 'string' || decision.feedback.trim().length === 0) {
        throw new ServiceError('invalid-settle-decision', 500, { reason: 'missing-feedback' });
      }
      if (decision.source !== undefined && typeof decision.source !== 'string') {
        throw new ServiceError('invalid-settle-decision', 500, { reason: 'invalid-source' });
      }
      if (ctx.settleBounceCount < maxBounces) {
        ctx.settleBounceCount += 1;
        const feedback = decision.feedback.trim();
        const source = typeof decision.source === 'string' && decision.source.trim().length > 0
          ? decision.source.trim()
          : undefined;
        await ctx.host.runWithCommitLock(async () => {
          const conv = ctx.host.getConversation(cid);
          if (conv === undefined || conv.lifecycle === 'closed' || ctx.host.isClosing(cid)) return;
          const stamp = now();
          const changes: Change[] = [];
          let cursor = conv.messageCount;
          if (candidate.kind === 'reply' && candidate.alreadyCommitted !== true) {
            changes.push(
              messageChange(cid, {
                index: cursor,
                role: 'assistant',
                content: candidate.text,
                model: candidate.model,
                ...(candidate.modelBindingHash === undefined ? {} : { modelBindingHash: candidate.modelBindingHash }),
                blocks: candidate.blocks,
                responseRef: candidate.responseRef,
                turnId,
                requestId,
                createdAt: stamp,
              }),
            );
            cursor += 1;
          }
          const feedbackEvent = buildCompletionSettleFeedbackEvent({
            feedback,
            bounceCount: ctx.settleBounceCount,
            maxBounces,
            ...(source === undefined ? {} : { source }),
            preset: effectivePreset,
            createdAt: stamp,
          });
          const eventMsgs = materializeRuntimeEvents({
            events: [feedbackEvent],
            startIndex: cursor,
            turnId,
            requestId,
          });
          for (const msg of eventMsgs) changes.push(messageChange(cid, msg));
          cursor += eventMsgs.length;
          const nextConv: ConversationRecord = { ...conv, messageCount: cursor };
          changes.push(conversationChange(nextConv));
          ctx.host.commitChanges(changes);
          ctx.host.adoptConversation(nextConv);
        });
        return 'clear-candidate';
      }
    } else if (decision.action === 'pause') {
      if (decision.reason !== undefined && typeof decision.reason !== 'string') {
        throw new ServiceError('invalid-settle-decision', 500, { reason: 'invalid-pause-reason' });
      }
      const pauseNote = typeof decision.reason === 'string' && decision.reason.trim().length > 0
        ? decision.reason.trim()
        : undefined;
      await ctx.host.runWithCommitLock(async () => {
        const conv = ctx.host.getConversation(cid);
        if (conv === undefined || conv.lifecycle === 'closed' || ctx.host.isClosing(cid)) return;
        const stamp = now();
        const changes: Change[] = [];
        let cursor = conv.messageCount;
        if (candidate.kind === 'reply' && candidate.alreadyCommitted !== true) {
          changes.push(
            messageChange(cid, {
              index: cursor,
              role: 'assistant',
              content: candidate.text,
              model: candidate.model,
              ...(candidate.modelBindingHash === undefined ? {} : { modelBindingHash: candidate.modelBindingHash }),
              blocks: candidate.blocks,
              responseRef: candidate.responseRef,
              turnId,
              requestId,
              createdAt: stamp,
            }),
          );
          cursor += 1;
        }
        const pausedDels = settleTargetPausedDelegationsChanges(ctx.host.records, cid, 'host_pause', stamp);
        const ownedOpenRefs = collectDelegatorTurnOpenCallRefs(ctx.host.records, cid, turnId);
        const pausedConv: ConversationRecord = {
          ...conv,
          lifecycle: 'paused',
          pauseReason: 'host_pause',
          pauseNote,
          messageCount: cursor,
        };
        changes.push(...pausedDels.changes, conversationChange(pausedConv));
        ctx.host.commitChanges(changes);
        ctx.host.waitGraph.removeDelegationEdges([...pausedDels.settledCallRefs, ...ownedOpenRefs]);
        if (pausedDels.reclaimedDirectiveIds.size > 0) {
          for (let i = ctx.followUpQueue.length - 1; i >= 0; i -= 1) {
            if (pausedDels.reclaimedDirectiveIds.has(ctx.followUpQueue[i]!.requestId)) {
              ctx.followUpQueue.splice(i, 1);
            }
          }
        }
        ctx.host.adoptConversation(pausedConv);
        for (const delegatorId of pausedDels.affectedDelegatorIds) {
          ctx.host.waitGraph.notify(delegatorId);
        }
        ctx.phaseValue = 'Paused';
      });
      return 'finished';
    } else if (decision.normalizedOutput !== undefined) {
      if (!canPersist(decision.normalizedOutput)) {
        throw new ServiceError('invalid-normalized-output', 500);
      }
      resolvedOutput = clone(decision.normalizedOutput);
    }
  }

  // 4. Commit terminal turn output + stagedEvents materialization + delegation settlement + retention lifecycle atomically!
  await ctx.host.runWithCommitLock(async () => {
    const conv = ctx.host.getConversation(cid);
    const rawTurn = ctx.host.records.get(`conv:${cid}:turn:${turnId}`);
    if (
      conv === undefined
      || conv.lifecycle === 'closed'
      || ctx.host.isClosing(cid)
      || !isJsonObject(rawTurn)
      || rawTurn.status !== 'running'
    ) {
      return;
    }
    const stamp = now();
    const changes: Change[] = [];
    let msgCount = conv.messageCount;

    if (candidate.kind === 'reply' && candidate.alreadyCommitted !== true) {
      changes.push(
        messageChange(cid, {
          index: msgCount,
          role: 'assistant',
          content: candidate.text,
          model: candidate.model,
          ...(candidate.modelBindingHash === undefined ? {} : { modelBindingHash: candidate.modelBindingHash }),
          blocks: candidate.blocks,
          responseRef: candidate.responseRef,
          turnId,
          requestId,
          createdAt: stamp,
        }),
      );
      msgCount += 1;
    }

    const isEphemeral = conv.retention === 'ephemeral' && cid !== ctx.host.getSessionMeta().rootConversationId;
    // Enforce global invariant `lifecycle === 'idle' => stagedEvents.length === 0`.
    if (!isEphemeral && conv.stagedEvents.length > 0) {
      const materialized = materializeRuntimeEvents({
        events: conv.stagedEvents,
        startIndex: msgCount,
        turnId,
        requestId,
      });
      for (const msg of materialized) {
        changes.push(messageChange(cid, msg));
      }
      msgCount += materialized.length;
    }

    const hasCustomNormalizedOutput = candidate.kind === 'reply' && resolvedOutput !== candidate.text;
    const outputKind: 'reply' | 'contract' = candidate.kind === 'contract'
      ? 'contract'
      : typeof resolvedOutput === 'string'
        ? 'reply'
        : 'contract';
    const turnRecord: TurnRecord = {
      turnId,
      conversationId: cid,
      requestId,
      branchId: conv.activeBranchId,
      status: 'completed',
      output: resolvedOutput,
      outputKind,
      ...(candidate.kind === 'reply' && !hasCustomNormalizedOutput ? { responseRef: candidate.responseRef } : {}),
      startedAt: typeof rawTurn.startedAt === 'string' ? rawTurn.startedAt : stamp,
      finishedAt: stamp,
    };
    changes.push(turnChange(turnRecord));

    const targetOutcome = buildDelegationOutcome({
      status: 'completed',
      outputKind,
      output: resolvedOutput,
      ...(candidate.kind === 'reply' ? { assistantSummary: candidate.text } : {}),
    });
    const runningDelSettled = settleTargetRunningDelegationChanges(
      ctx.host.records,
      cid,
      turnId,
      'completed',
      targetOutcome,
      stamp,
    );

    const settledRefs = new Set<string>(runningDelSettled.settledCallRefs);
    const affectedDelegators = new Set<string>(runningDelSettled.affectedDelegatorIds);

    const tailChanges: Change[] = [...runningDelSettled.changes];
    let nextMeta: SessionMetaRecord | null = null;
    if (isEphemeral) {
      const reclaimed = reclaimDurableDirectives(ctx, true, stamp);
      tailChanges.push(...reclaimed.changes);
      tailChanges.push(...cancelQueuedInboxChanges(ctx.host.records, cid, stamp));
      const closedDels = settleClosedSubtreeDelegationsChanges(
        ctx.host.records,
        new Set([cid]),
        settledRefs,
        stamp,
      );
      tailChanges.push(...closedDels.changes);
      for (const ref of closedDels.settledCallRefs) settledRefs.add(ref);
      for (const id of closedDels.affectedDelegatorIds) affectedDelegators.add(id);
      ctx.followUpQueue.length = 0;
      ctx.steerQueue.length = 0;
      ctx.pendingInterrupt = null;
      nextMeta = maybeResetForegroundOnClose(ctx.host.getSessionMeta(), new Set([cid]));
      if (nextMeta !== null) {
        changes.push(sessionMetaChange(nextMeta));
      }
    }

    const ownedOpenRefs = collectDelegatorTurnOpenCallRefs(ctx.host.records, cid, turnId);

    const nextConv: ConversationRecord = {
      ...conv,
      lifecycle: isEphemeral ? 'closed' : 'idle',
      pauseReason: undefined,
      pauseNote: undefined,
      activeTurnId: null,
      messageCount: msgCount,
      stagedEvents: [],
      ...(isEphemeral ? { closedAt: stamp } : {}),
    };
    changes.push(conversationChange(nextConv));

    commitTerminalWithOptionalChunking(ctx, {
      singleBatchChanges: [...changes, ...tailChanges],
      chunkedPrimaryGroups: [changes],
      chunkedTailChanges: tailChanges,
      finalExtraChanges: [],
      safePointOnFinal: true,
    });
    ctx.host.waitGraph.removeDelegationEdges([...settledRefs, ...ownedOpenRefs]);
    if (nextMeta !== null) ctx.host.adoptMeta(nextMeta);
    ctx.host.adoptConversation(nextConv);
    for (const delegatorId of affectedDelegators) {
      ctx.host.waitGraph.notify(delegatorId);
    }
    ctx.activeTurnId = null;
    ctx.clearCancelledPartialOutput();
    ctx.phaseValue = isEphemeral ? 'Closed' : 'Idle';
    if (!isEphemeral) {
      ctx.quotaTracker.reset();
    }
  });

  return 'finished';
}

export async function finalizeCancelledTurn(
  ctx: DriverExecutionContext,
  turnId: string,
  requestId: string,
): Promise<void> {
  const cid = ctx.host.conversationId;
  await ctx.host.runWithCommitLock(async () => {
    const conv = ctx.host.getConversation(cid);
    const existingTurn = ctx.host.records.get(`conv:${cid}:turn:${turnId}`);
    if (
      conv === undefined
      || conv.lifecycle === 'closed'
      || ctx.host.isClosing(cid)
      || !isJsonObject(existingTurn)
      || existingTurn.status !== 'running'
    ) {
      if (!ctx.host.isClosing(cid)) {
        ctx.clearCancelledPartialOutput();
      }
      return;
    }
    const stamp = now();
    const startedAt = typeof existingTurn.startedAt === 'string' ? existingTurn.startedAt : stamp;
    const shouldClose =
      conv.retention === 'ephemeral'
      && cid !== ctx.host.getSessionMeta().rootConversationId;
    const materialized = !shouldClose && conv.stagedEvents.length > 0
      ? materializeRuntimeEvents({
          events: conv.stagedEvents,
          startIndex: conv.messageCount,
          turnId,
          requestId,
        })
      : [];
    const msgCount = conv.messageCount + materialized.length;

    const partialDraft = ctx.peekCancelledPartialOutput(turnId);
    const partialOutput = partialDraft === undefined
      ? undefined
      : materializeTurnPartialOutput(partialDraft, msgCount);

    const nextConv: ConversationRecord = {
      ...conv,
      lifecycle: shouldClose ? 'closed' : 'idle',
      pauseReason: undefined,
      pauseNote: undefined,
      activeTurnId: null,
      messageCount: msgCount,
      stagedEvents: [],
      ...(shouldClose ? { closedAt: stamp } : {}),
    };
    const turnRecord: TurnRecord = {
      turnId,
      conversationId: cid,
      requestId,
      branchId: conv.activeBranchId,
      status: 'cancelled',
      error: { code: 'cancelled' },
      ...(partialOutput === undefined ? {} : { partialOutput }),
      startedAt,
      finishedAt: stamp,
    };
    const preparedInteractions = ctx.host.interactions.prepareCancelForConversations(
      new Set([cid]),
      'conversation-cancelled',
    );
    const reclaimed = reclaimDurableDirectives(
      ctx,
      shouldClose || ctx.pendingCancel?.reclaimQueuedInputs !== false,
      stamp,
    );

    const runningDelSettled = settleTargetRunningDelegationChanges(
      ctx.host.records,
      cid,
      turnId,
      'cancelled',
      buildDelegationOutcome({ status: 'cancelled', error: { code: 'cancelled' } }),
      stamp,
    );
    const settledRefs = new Set<string>(runningDelSettled.settledCallRefs);
    const affectedDelegators = new Set<string>(runningDelSettled.affectedDelegatorIds);
    const delegationChanges: Change[] = [...runningDelSettled.changes];

    const closeExtra: Change[] = [];
    let nextMeta: SessionMetaRecord | null = null;
    if (shouldClose) {
      closeExtra.push(...cancelQueuedInboxChanges(ctx.host.records, cid, stamp));
      const closedDels = settleClosedSubtreeDelegationsChanges(
        ctx.host.records,
        new Set([cid]),
        settledRefs,
        stamp,
      );
      delegationChanges.push(...closedDels.changes);
      for (const ref of closedDels.settledCallRefs) settledRefs.add(ref);
      for (const id of closedDels.affectedDelegatorIds) affectedDelegators.add(id);
      ctx.followUpQueue.length = 0;
      ctx.steerQueue.length = 0;
      ctx.pendingInterrupt = null;
      nextMeta = maybeResetForegroundOnClose(ctx.host.getSessionMeta(), new Set([cid]));
    } else if (reclaimed.reclaimed.length > 0) {
      const reclaimedDels = settleReclaimedDelegationDirectivesChanges(
        ctx.host.records,
        reclaimed.reclaimed,
        settledRefs,
        stamp,
      );
      delegationChanges.push(...reclaimedDels.changes);
      for (const ref of reclaimedDels.settledCallRefs) settledRefs.add(ref);
      for (const id of reclaimedDels.affectedDelegatorIds) affectedDelegators.add(id);
    }

    const ownedOpenRefs = collectDelegatorTurnOpenCallRefs(ctx.host.records, cid, turnId);
    const extra = ctx.pendingCancel?.buildExtraChanges?.(nextConv) ?? [];
    const otherTailChanges: Change[] = [
      ...preparedInteractions.changes,
      ...reclaimed.changes,
      ...delegationChanges,
      ...closeExtra,
    ];
    const singleBatchChanges: Change[] = [
      ...materialized.map(msg => messageChange(cid, msg)),
      ...(nextMeta === null ? [] : [sessionMetaChange(nextMeta)]),
      turnChange(turnRecord),
      conversationChange(nextConv),
      ...otherTailChanges,
      ...extra,
    ];
    const chunkedPrimaryGroups: Change[][] = [];
    if (shouldClose) {
      chunkedPrimaryGroups.push([
        conversationChange({ ...nextConv, messageCount: conv.messageCount }),
        ...(nextMeta === null ? [] : [sessionMetaChange(nextMeta)]),
      ]);
    } else {
      for (let i = 0; i < materialized.length; i += 1) {
        chunkedPrimaryGroups.push([
          messageChange(cid, materialized[i]!),
          conversationChange({
            ...conv,
            lifecycle: conv.lifecycle,
            activeTurnId: turnId,
            messageCount: conv.messageCount + i + 1,
            stagedEvents: conv.stagedEvents.slice(i + 1),
          }),
        ]);
      }
    }
    const chunkedTailChanges: Change[] = [
      turnChange(turnRecord),
      ...otherTailChanges,
    ];
    commitTerminalWithOptionalChunking(ctx, {
      singleBatchChanges,
      chunkedPrimaryGroups,
      chunkedTailChanges,
      finalExtraChanges: shouldClose ? extra : [conversationChange(nextConv), ...extra],
      safePointOnFinal: false,
    });
    ctx.host.waitGraph.removeDelegationEdges([...settledRefs, ...ownedOpenRefs]);
    if (ctx.pendingCancel !== null) {
      ctx.pendingCancel.extraCommitted = true;
    }
    if (preparedInteractions.cancelled.length > 0) {
      ctx.host.interactions.adoptCancelled(preparedInteractions.cancelled);
      ctx.lastCancelledInteractions += preparedInteractions.cancelled.length;
    }
    if (nextMeta !== null) ctx.host.adoptMeta(nextMeta);
    ctx.host.adoptConversation(nextConv);
    for (const delegatorId of affectedDelegators) {
      ctx.host.waitGraph.notify(delegatorId);
    }
    ctx.activeTurnId = null;
    ctx.clearCancelledPartialOutput();
    ctx.phaseValue = shouldClose ? 'Closed' : 'Idle';
    if (!shouldClose) ctx.quotaTracker.reset();
  });
}

export async function finalizeFailedTurn(
  ctx: DriverExecutionContext,
  turnId: string,
  requestId: string,
  error: unknown,
): Promise<void> {
  const cid = ctx.host.conversationId;
  const code = error instanceof ServiceError || error instanceof ModelError ? error.code : 'internal-error';
  const errMessage = error instanceof Error && error.message.length > 0 ? error.message : undefined;
  let details: Record<string, unknown> | undefined;
  if (error instanceof ModelError) {
    const diag = publicDiagnostics(error.code, error.details);
    if (diag !== undefined) {
      details = clone(diag as Record<string, unknown>);
    }
  } else if (error instanceof ServiceError && error.details !== undefined) {
    details = clone(error.details as Record<string, unknown>);
  }
  await ctx.host.runWithCommitLock(async () => {
    const conv = ctx.host.getConversation(cid);
    const existingTurn = ctx.host.records.get(`conv:${cid}:turn:${turnId}`);
    if (
      conv === undefined
      || conv.lifecycle === 'closed'
      || ctx.host.isClosing(cid)
      || !isJsonObject(existingTurn)
      || existingTurn.status !== 'running'
    ) {
      if (!ctx.host.isClosing(cid)) {
        ctx.clearCancelledPartialOutput();
      }
      return;
    }
    const stamp = now();
    const startedAt = typeof existingTurn.startedAt === 'string' ? existingTurn.startedAt : stamp;
    const shouldClose = conv.retention === 'ephemeral' && cid !== ctx.host.getSessionMeta().rootConversationId;
    const primaryChanges: Change[] = [];
    let msgCount = conv.messageCount;
    if (!shouldClose && conv.stagedEvents.length > 0) {
      const materialized = materializeRuntimeEvents({
        events: conv.stagedEvents,
        startIndex: msgCount,
        turnId,
        requestId,
      });
      for (const msg of materialized) {
        primaryChanges.push(messageChange(cid, msg));
      }
      msgCount += materialized.length;
    }

    const runningDelSettled = settleTargetRunningDelegationChanges(
      ctx.host.records,
      cid,
      turnId,
      'failed',
      buildDelegationOutcome({
        status: 'failed',
        error: { code, ...(errMessage === undefined ? {} : { message: errMessage }) },
      }),
      stamp,
    );
    const tailChanges: Change[] = [...runningDelSettled.changes];
    const settledRefs = new Set<string>(runningDelSettled.settledCallRefs);
    const affectedDelegators = new Set<string>(runningDelSettled.affectedDelegatorIds);

    let nextMeta: SessionMetaRecord | null = null;
    if (shouldClose) {
      const reclaimed = reclaimDurableDirectives(ctx, true, stamp);
      tailChanges.push(...reclaimed.changes);
      tailChanges.push(...cancelQueuedInboxChanges(ctx.host.records, cid, stamp));
      const closedDels = settleClosedSubtreeDelegationsChanges(
        ctx.host.records,
        new Set([cid]),
        settledRefs,
        stamp,
      );
      tailChanges.push(...closedDels.changes);
      for (const ref of closedDels.settledCallRefs) settledRefs.add(ref);
      for (const id of closedDels.affectedDelegatorIds) affectedDelegators.add(id);
      ctx.followUpQueue.length = 0;
      ctx.steerQueue.length = 0;
      ctx.pendingInterrupt = null;
      nextMeta = maybeResetForegroundOnClose(ctx.host.getSessionMeta(), new Set([cid]));
      if (nextMeta !== null) {
        primaryChanges.push(sessionMetaChange(nextMeta));
      }
    }

    const ownedOpenRefs = collectDelegatorTurnOpenCallRefs(ctx.host.records, cid, turnId);

    const nextConv: ConversationRecord = {
      ...conv,
      lifecycle: shouldClose ? 'closed' : 'idle',
      pauseReason: undefined,
      pauseNote: undefined,
      activeTurnId: null,
      messageCount: msgCount,
      stagedEvents: [],
      ...(shouldClose ? { closedAt: stamp } : {}),
    };
    const turnRecord: TurnRecord = {
      turnId,
      conversationId: cid,
      requestId,
      branchId: conv.activeBranchId,
      status: 'failed',
      error: { code, ...(details === undefined ? {} : { details }) },
      startedAt,
      finishedAt: stamp,
    };
    primaryChanges.push(turnChange(turnRecord), conversationChange(nextConv));
    commitTerminalWithOptionalChunking(ctx, {
      singleBatchChanges: [...primaryChanges, ...tailChanges],
      chunkedPrimaryGroups: [primaryChanges],
      chunkedTailChanges: tailChanges,
      finalExtraChanges: [],
      safePointOnFinal: false,
    });
    ctx.host.waitGraph.removeDelegationEdges([...settledRefs, ...ownedOpenRefs]);
    if (nextMeta !== null) ctx.host.adoptMeta(nextMeta);
    ctx.host.adoptConversation(nextConv);
    for (const delegatorId of affectedDelegators) {
      ctx.host.waitGraph.notify(delegatorId);
    }
    ctx.activeTurnId = null;
    ctx.clearCancelledPartialOutput();
    ctx.phaseValue = shouldClose ? 'Closed' : 'Idle';
    if (!shouldClose) ctx.quotaTracker.reset();
  });
}
