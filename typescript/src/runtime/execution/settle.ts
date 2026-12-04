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
  conversationChange,
  maybeResetForegroundOnClose,
  messageChange,
  sessionMetaChange,
  turnChange,
  type ConversationRecord,
  type SessionMetaRecord,
  type TurnRecord,
} from '../../records/conversation.js';
import {
  buildCompletionReminderExchange,
  buildSettleFeedbackExchange,
  buildTaskBoardCleanReminderExchange,
  materializeSyntheticMessages,
} from '../../records/synthetic.js';
import { loadTaskBoard } from '../../records/taskBoard.js';
import type { Change } from '../../storage/journal.js';
import { canPersist, clone, isJsonObject } from '../../util/json.js';
import { now } from '../../util/time.js';
import { cancelQueuedInboxChanges, hasActiveWakeableInbox } from '../collaboration/inbox.js';
import type { SchedulingTurn } from '../scheduler/schedulingTurn.js';
import { runConversationProbe, type SidebandPort } from '../sideband.js';
import { checkTaskBoardCleanOnSettle } from '../taskboard.js';
import { reclaimDurableDirectivesChanges } from './boundary.js';
import type { CompletionCandidate, DriverExecutionContext } from './types.js';

const STRICT_REMINDER =
  'Strict completion mode is enabled: you must call `submit_turn_output` alone in a tool call '
  + 'with JSON matching the required output schema before finishing this turn.';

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

  // 2. Drain any active direct child conversations (implicit parent->child dependency).
  while (true) {
    if (signal.aborted || ctx.pendingCancel !== null) return 'clear-candidate';
    if (ctx.hasExternalBoundary() || hasActiveWakeableInbox(ctx.host.records, cid)) {
      return 'keep-candidate';
    }
    const activeChildren = ctx.host.activeChildIds(cid);
    if (activeChildren.length === 0) break;
    const { promise, resolve } = Promise.withResolvers<void>();
    const wake = (): void => resolve();
    const offGraph = ctx.host.waitGraph.subscribe(wake);
    const offBoundary = ctx.onBoundary(wake);
    signal.addEventListener('abort', wake, { once: true });
    try {
      await promise;
    } finally {
      offGraph();
      offBoundary();
      signal.removeEventListener('abort', wake);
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
      const reminderExchange = buildCompletionReminderExchange({ message: STRICT_REMINDER, createdAt: stamp });
      const syntheticMsgs = materializeSyntheticMessages([reminderExchange], cursor, stamp, turnId, requestId);
      for (const m of syntheticMsgs) changes.push(messageChange(cid, m));
      cursor += syntheticMsgs.length;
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
        const reminderExchange = buildTaskBoardCleanReminderExchange({
          rev: dirty.rev,
          inProgressIds: dirty.inProgressIds,
          message: dirty.message,
          createdAt: stamp,
        });
        const syntheticMsgs = materializeSyntheticMessages([reminderExchange], cursor, stamp, turnId, requestId);
        for (const msg of syntheticMsgs) changes.push(messageChange(cid, msg));
        cursor += syntheticMsgs.length;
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
          captureSnapshot: () => {
            const snap = basePort.captureSnapshot();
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
          const feedbackExchange = buildSettleFeedbackExchange({
            feedback,
            bounce: ctx.settleBounceCount,
            maxBounces,
            ...(source === undefined ? {} : { source }),
            preset: effectivePreset,
            createdAt: stamp,
          });
          const syntheticMsgs = materializeSyntheticMessages([feedbackExchange], cursor, stamp, turnId, requestId);
          for (const msg of syntheticMsgs) changes.push(messageChange(cid, msg));
          cursor += syntheticMsgs.length;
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
        const pausedConv: ConversationRecord = {
          ...conv,
          lifecycle: 'paused',
          pauseReason: 'host_pause',
          pauseNote,
          messageCount: cursor,
        };
        changes.push(conversationChange(pausedConv));
        ctx.host.commitChanges(changes);
        ctx.host.adoptConversation(pausedConv);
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

  // 4. Commit terminal turn output + retention lifecycle transition atomically!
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

    const isEphemeral = conv.retention === 'ephemeral';
    let nextMeta: SessionMetaRecord | null = null;
    if (isEphemeral) {
      changes.push(...reclaimDurableDirectivesChanges(ctx, true, stamp));
      changes.push(...cancelQueuedInboxChanges(ctx.host.records, cid, stamp));
      ctx.followUpQueue.length = 0;
      ctx.steerQueue.length = 0;
      ctx.pendingInterrupt = null;
      nextMeta = maybeResetForegroundOnClose(ctx.host.getSessionMeta(), new Set([cid]));
      if (nextMeta !== null) {
        changes.push(sessionMetaChange(nextMeta));
      }
    }

    const nextConv: ConversationRecord = {
      ...conv,
      lifecycle: isEphemeral ? 'closed' : 'idle',
      pauseReason: undefined,
      pauseNote: undefined,
      activeTurnId: null,
      messageCount: msgCount,
      ...(isEphemeral ? { stagedBackfills: [], closedAt: stamp } : {}),
    };
    changes.push(conversationChange(nextConv));

    ctx.host.commitChanges(changes, { safePoint: true });
    if (nextMeta !== null) ctx.host.adoptMeta(nextMeta);
    ctx.host.adoptConversation(nextConv);
    ctx.activeTurnId = null;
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
      return;
    }
    const stamp = now();
    const startedAt = typeof existingTurn.startedAt === 'string' ? existingTurn.startedAt : stamp;
    const shouldClose = ctx.pendingCancel?.closeConversation === true || conv.retention === 'ephemeral';
    const nextConv: ConversationRecord = {
      ...conv,
      lifecycle: shouldClose ? 'closed' : 'idle',
      pauseReason: undefined,
      pauseNote: undefined,
      activeTurnId: null,
      ...(shouldClose ? { stagedBackfills: [], closedAt: stamp } : {}),
    };
    const turnRecord: TurnRecord = {
      turnId,
      conversationId: cid,
      requestId,
      branchId: conv.activeBranchId,
      status: 'cancelled',
      error: { code: 'cancelled' },
      startedAt,
      finishedAt: stamp,
    };
    const preparedInteractions = ctx.host.interactions.prepareCancelForConversations(
      new Set([cid]),
      'conversation-cancelled',
    );
    const reclaimChanges = reclaimDurableDirectivesChanges(
      ctx,
      shouldClose || ctx.pendingCancel?.reclaimQueuedInputs !== false,
      stamp,
    );
    const closeExtra: Change[] = [];
    let nextMeta: SessionMetaRecord | null = null;
    if (shouldClose) {
      closeExtra.push(...cancelQueuedInboxChanges(ctx.host.records, cid, stamp));
      ctx.followUpQueue.length = 0;
      ctx.steerQueue.length = 0;
      ctx.pendingInterrupt = null;
      nextMeta = maybeResetForegroundOnClose(ctx.host.getSessionMeta(), new Set([cid]));
      if (nextMeta !== null) {
        closeExtra.push(sessionMetaChange(nextMeta));
      }
    }
    const extra = ctx.pendingCancel?.buildExtraChanges?.(nextConv) ?? [];
    ctx.host.commitChanges([
      ...preparedInteractions.changes,
      ...reclaimChanges,
      ...closeExtra,
      turnChange(turnRecord),
      conversationChange(nextConv),
      ...extra,
    ]);
    if (ctx.pendingCancel !== null) {
      ctx.pendingCancel.extraCommitted = true;
    }
    if (preparedInteractions.cancelled.length > 0) {
      ctx.host.interactions.adoptCancelled(preparedInteractions.cancelled);
      ctx.lastCancelledInteractions += preparedInteractions.cancelled.length;
    }
    if (nextMeta !== null) ctx.host.adoptMeta(nextMeta);
    ctx.host.adoptConversation(nextConv);
    ctx.activeTurnId = null;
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
      return;
    }
    const stamp = now();
    const startedAt = typeof existingTurn.startedAt === 'string' ? existingTurn.startedAt : stamp;
    const shouldClose = conv.retention === 'ephemeral';
    const changes: Change[] = [];
    let nextMeta: SessionMetaRecord | null = null;
    if (shouldClose) {
      changes.push(...reclaimDurableDirectivesChanges(ctx, true, stamp));
      changes.push(...cancelQueuedInboxChanges(ctx.host.records, cid, stamp));
      ctx.followUpQueue.length = 0;
      ctx.steerQueue.length = 0;
      ctx.pendingInterrupt = null;
      nextMeta = maybeResetForegroundOnClose(ctx.host.getSessionMeta(), new Set([cid]));
      if (nextMeta !== null) {
        changes.push(sessionMetaChange(nextMeta));
      }
    }
    const nextConv: ConversationRecord = {
      ...conv,
      lifecycle: shouldClose ? 'closed' : 'idle',
      pauseReason: undefined,
      pauseNote: undefined,
      activeTurnId: null,
      ...(shouldClose ? { stagedBackfills: [], closedAt: stamp } : {}),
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
    changes.push(turnChange(turnRecord), conversationChange(nextConv));
    ctx.host.commitChanges(changes);
    if (nextMeta !== null) ctx.host.adoptMeta(nextMeta);
    ctx.host.adoptConversation(nextConv);
    ctx.activeTurnId = null;
    ctx.phaseValue = shouldClose ? 'Closed' : 'Idle';
    if (!shouldClose) ctx.quotaTracker.reset();
  });
}
