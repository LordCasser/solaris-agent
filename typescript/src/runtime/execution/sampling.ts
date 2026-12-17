/** TurnDriver Sampling phase orchestration over L2 `llm/attempt` primitives with bounded in-step model retries. */
import { resolveModelRetryPolicy } from '../../definitions/profile.js';
import { ModelError } from '../../errors/modelError.js';
import { ServiceError } from '../../errors/serviceError.js';
import {
  AttemptAborted,
  AttemptObservation,
  failedAttempt,
  pendingAttempt,
  runAttempt,
  succeededAttempt,
} from '../../llm/attempt.js';
import type { ContentBlock, ModelResult } from '../../llm/types.js';
import type { ConversationRecord } from '../../records/conversation.js';
import { PartialOutputBuffer } from '../../records/partialOutput.js';
import type { ModelBinding } from '../../surface/snapshot.js';
import { deadlineAfter, epochMs, now } from '../../util/time.js';
import { providerRequest, type FrozenRequest } from '../context/request.js';
import type { AssembledCapabilities } from '../context/selection.js';
import {
  DEFAULT_MODEL_ERROR_POLICY,
  evaluateModelErrorPolicy,
} from '../modelErrorPolicy.js';
import {
  buildAttemptRetryEvent,
  sleepRetryBackoff,
} from '../modelRetry.js';
import { buildScheduleDeliveredChanges, type SchedulingTurn } from '../scheduler/schedulingTurn.js';
import { resolveModelMessagesModalities } from '../tools/imageArtifact.js';
import type { DriverExecutionContext } from './types.js';

export type SamplingOutcome =
  | { readonly kind: 'retry-boundary'; readonly overflowRetried: boolean }
  | { readonly kind: 'retry-overflow'; readonly overflowRetried: true }
  | { readonly kind: 'cancelled' }
  | {
      readonly kind: 'succeeded';
      readonly completedRequest: FrozenRequest;
      readonly sampleResult: ModelResult;
      readonly completedBlocks: ContentBlock[];
      readonly overflowRetried: false;
    };

/** Execute the Sampling phase for one turn step: commit request+pending, stream attempt with bounded retries on retryable model errors, handle interrupts/overflow/errors, and commit accepted response. */
export async function executeSamplingPhase(
  ctx: DriverExecutionContext,
  params: {
    readonly conv: ConversationRecord;
    readonly turnId: string;
    readonly prepared: {
      readonly request: FrozenRequest;
      readonly binding: ModelBinding;
      readonly capabilities: AssembledCapabilities;
    };
    readonly schedulingTurn: SchedulingTurn;
    readonly schedulingEnabled: boolean;
    readonly signal: AbortSignal;
    readonly overflowRetried: boolean;
    readonly skipStepQuota?: boolean;
  },
): Promise<SamplingOutcome> {
  const { conv, turnId, prepared, schedulingTurn, schedulingEnabled, signal } = params;
  const cid = ctx.host.conversationId;
  let overflowRetried = params.overflowRetried;

  ctx.phaseValue = 'Sampling';
  ctx.clearCancelledPartialOutput();
  const samplingProfile = ctx.activeProfile();
  const retryPolicy = resolveModelRetryPolicy(samplingProfile.limits.modelRetry ?? ctx.host.modelRetry);
  if (params.skipStepQuota !== true) {
    ctx.quotaTracker.recordStep(samplingProfile.limits);
  }
  ctx.quotaTracker.checkAndRecordModelCall(samplingProfile.limits);

  const releaseAnswer = schedulingEnabled ? await schedulingTurn.acquireAnswer(signal) : () => undefined;
  let sampleResult!: ModelResult;
  let attemptNumber = 1;
  let finalPendingStartedAt = '';
  let lastPartialBuffer: PartialOutputBuffer | null = null;

  const streamController = new AbortController();
  ctx.streamAbort = streamController;
  const onTurnAbort = (): void => {
    if (!streamController.signal.aborted) streamController.abort(signal.reason);
  };
  signal.addEventListener('abort', onTurnAbort, { once: true });

  const commitInterruptCancelledAttempt = async (
    attNum: number,
    startedAt: string,
    obs: AttemptObservation,
  ): Promise<void> => {
    await ctx.host.runWithCommitLock(async () => {
      const liveConv = ctx.host.getConversation(cid);
      if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
        return;
      }
      const observed = obs.snapshot();
      ctx.host.commitChanges([
        {
          id: `directive-interrupt:${prepared.request.requestRef}:${attNum}`,
          value: { requestRef: prepared.request.requestRef, attempt: attNum, createdAt: now() },
        },
        {
          id: `attempt:${prepared.request.requestRef}:${attNum}`,
          value: {
            number: attNum,
            status: 'cancelled',
            startedAt,
            finishedAt: now(),
            ...(Object.keys(observed.usage).length === 0 ? {} : { usage: observed.usage }),
            ...(observed.finalFields.size === 0 ? {} : { finalFields: [...observed.finalFields] }),
          },
        },
      ]);
    });
  };

  try {
    while (true) {
      ctx.clearCancelledPartialOutput();
      const pending = pendingAttempt(attemptNumber);
      finalPendingStartedAt = pending.startedAt;
      const observation = new AttemptObservation();
      const partialBuffer = new PartialOutputBuffer(prepared.request.requestRef, attemptNumber);
      lastPartialBuffer = partialBuffer;
      observation.setDeltaRecorder((kind, blockIndex, text) => {
        partialBuffer.push(kind, blockIndex, text);
      });
      ctx.host.onObservation?.(prepared.request.requestRef, attemptNumber, observation, turnId);
      const captureCancelledPartialOutput = (): void => {
        ctx.setCancelledPartialOutput(turnId, partialBuffer.finalize());
      };

      let abortedForClose = false;
      await ctx.host.runWithCommitLock(async () => {
        const liveConv = ctx.host.getConversation(cid);
        if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
          abortedForClose = true;
          return;
        }
        if (attemptNumber === 1) {
          ctx.host.commitChanges([
            { id: `request:${prepared.request.requestRef}`, value: prepared.request },
            { id: `attempt:${prepared.request.requestRef}:1`, value: pending },
          ]);
        } else {
          ctx.host.commitChanges([
            { id: `attempt:${prepared.request.requestRef}:${attemptNumber}`, value: pending },
          ]);
        }
      });
      if (abortedForClose) {
        return { kind: 'cancelled' };
      }

      try {
        const secret = await ctx.host.resolveSecret(prepared.binding.provider);
        const turnDurationLimit = ctx.host.getConversation(cid)?.activeBinding.turnDurationMs
          ?? conv.activeBinding.turnDurationMs;
        const remainingTurnMs = ctx.quotaTracker.remainingTurnDurationMs(turnDurationLimit);
        const turnDeadlineAt = remainingTurnMs !== undefined ? deadlineAfter(remainingTurnMs) : undefined;
        const supportsImage = (prepared.binding.entry.inputModalities ?? ['text']).includes('image');
        const t0 = epochMs(now());
        sampleResult = await runAttempt(
          ctx.host.protocol,
          prepared.binding.provider,
          prepared.request,
          secret,
          {
            signal: streamController.signal,
            ...(turnDeadlineAt === undefined ? {} : { deadlineAt: turnDeadlineAt }),
            streamIdleTimeoutMs: samplingProfile.limits.streamIdleTimeoutMs,
            outbound: req => {
              const visible = providerRequest(req);
              return {
                ...visible,
                messages: resolveModelMessagesModalities(visible.messages, supportsImage, ctx.host.artifactsDir),
              };
            },
          },
          observation,
        );
        schedulingTurn.recordModelLatency(Math.max(0, epochMs(now()) - t0));
        overflowRetried = false;

        // If cancel, close, or interrupt landed right as the stream finished, discard this response.
        if (signal.aborted || ctx.pendingCancel !== null || ctx.host.isClosing(cid)) {
          captureCancelledPartialOutput();
          await ctx.host.runWithCommitLock(async () => {
            const liveConv = ctx.host.getConversation(cid);
            if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
              return;
            }
            ctx.host.commitChanges([
              {
                id: `attempt:${prepared.request.requestRef}:${attemptNumber}`,
                value: {
                  ...failedAttempt('cancelled', pending.startedAt, undefined, attemptNumber),
                  ...(sampleResult.usage === undefined ? {} : { usage: sampleResult.usage }),
                  ...(sampleResult.finalFields === undefined || sampleResult.finalFields.length === 0
                    ? {}
                    : { finalFields: sampleResult.finalFields }),
                },
              },
            ]);
          });
          return { kind: 'cancelled' };
        }
        if (ctx.pendingInterrupt !== null) {
          ctx.clearCancelledPartialOutput();
          await commitInterruptCancelledAttempt(attemptNumber, pending.startedAt, observation);
          return { kind: 'retry-boundary', overflowRetried };
        }
        break;
      } catch (error) {
        // Capture `hadDelta` BEFORE committing failed `:k` (commit settles & discards `observation.lastDelta`).
        const hadDelta = observation.lastDelta !== null;

        // Strict preemption precedence: external cancel > interrupt > turnDurationMs > retryable model error.
        if (signal.aborted || ctx.pendingCancel !== null || ctx.host.isClosing(cid)) {
          captureCancelledPartialOutput();
          await ctx.host.runWithCommitLock(async () => {
            const liveConv = ctx.host.getConversation(cid);
            if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
              return;
            }
            ctx.host.commitChanges([
              {
                id: `attempt:${prepared.request.requestRef}:${attemptNumber}`,
                value: failedAttempt('cancelled', pending.startedAt, error, attemptNumber),
              },
            ]);
          });
          return { kind: 'cancelled' };
        }

        if (ctx.pendingInterrupt !== null) {
          ctx.clearCancelledPartialOutput();
          ctx.interruptedStreamRef = { requestRef: prepared.request.requestRef, attempt: attemptNumber };
          await commitInterruptCancelledAttempt(attemptNumber, pending.startedAt, observation);
          return { kind: 'retry-boundary', overflowRetried };
        }

        if (error instanceof AttemptAborted && error.reason === 'deadline') {
          let closedBeforeCommit = false;
          await ctx.host.runWithCommitLock(async () => {
            const liveConv = ctx.host.getConversation(cid);
            if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
              closedBeforeCommit = true;
              return;
            }
            ctx.host.commitChanges([
              {
                id: `attempt:${prepared.request.requestRef}:${attemptNumber}`,
                value: failedAttempt('turn-duration-exceeded', pending.startedAt, error, attemptNumber),
              },
            ]);
          });
          if (closedBeforeCommit) {
            return { kind: 'cancelled' };
          }
          const turnDurationLimit = ctx.host.getConversation(cid)?.activeBinding.turnDurationMs
            ?? conv.activeBinding.turnDurationMs;
          throw new ServiceError(
            'turn-duration-exceeded',
            408,
            turnDurationLimit === undefined
              ? undefined
              : { limit: turnDurationLimit, actual: ctx.quotaTracker.elapsedComputeMs() },
          );
        }

        const code = error instanceof ModelError || error instanceof ServiceError ? error.code : 'model-failed';
        let failedCommitSeq = 0;
        let closedBeforeCommit = false;
        await ctx.host.runWithCommitLock(async () => {
          const liveConv = ctx.host.getConversation(cid);
          if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
            closedBeforeCommit = true;
            return;
          }
          failedCommitSeq = ctx.host.commitChanges([
            {
              id: `attempt:${prepared.request.requestRef}:${attemptNumber}`,
              value: failedAttempt(code, pending.startedAt, error, attemptNumber),
            },
          ]);
        });
        if (closedBeforeCommit) {
          return { kind: 'cancelled' };
        }

        // Non-ModelError (e.g. credential resolution / ServiceError) bypasses `modelErrorPolicy`.
        if (!(error instanceof ModelError)) {
          throw error;
        }

        // Strict preemption & close guard BEFORE evaluating `modelErrorPolicy` (cancel > interrupt > turnDurationMs > close).
        if (signal.aborted || ctx.pendingCancel !== null) {
          return { kind: 'cancelled' };
        }
        if (ctx.pendingInterrupt !== null) {
          return { kind: 'retry-boundary', overflowRetried };
        }
        const liveAfterCommit = ctx.host.getConversation(cid);
        if (liveAfterCommit === undefined || liveAfterCommit.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
          return { kind: 'cancelled' };
        }
        const turnDurationLimit = liveAfterCommit.activeBinding.turnDurationMs
          ?? conv.activeBinding.turnDurationMs;
        const preRemainingMs = ctx.quotaTracker.remainingTurnDurationMs(turnDurationLimit);
        if (preRemainingMs !== undefined && preRemainingMs <= 0) {
          throw new ServiceError('turn-duration-exceeded', 408, {
            limit: turnDurationLimit,
            actual: ctx.quotaTracker.elapsedComputeMs(),
          });
        }

        // Evaluate `modelErrorPolicy` strictly OUTSIDE `commitMutex`.
        const outcome = evaluateModelErrorPolicy({
          policy: ctx.host.modelErrorPolicy ?? DEFAULT_MODEL_ERROR_POLICY,
          sessionId: ctx.host.sessionId,
          conversationId: cid,
          turnId,
          profileId: samplingProfile.id,
          purpose: 'turn',
          requestRef: prepared.request.requestRef,
          model: prepared.request.model,
          providerId: prepared.binding.provider.id,
          protocol: prepared.binding.provider.type ?? 'chat-completions',
          attemptNumber,
          retryPolicy,
          hadDelta,
          overflowCompacted: overflowRetried,
          compactionConfigured: samplingProfile.context?.compaction !== undefined,
          hasModelCallBudget: ctx.quotaTracker.hasModelCallBudget(samplingProfile.limits),
          getRemainingTurnMs: () => {
            const limit = ctx.host.getConversation(cid)?.activeBinding.turnDurationMs
              ?? conv.activeBinding.turnDurationMs;
            return ctx.quotaTracker.remainingTurnDurationMs(limit);
          },
          error,
        });

        if (outcome.action === 'invalid-policy') {
          throw outcome.error;
        }
        if (outcome.action === 'turn-duration-exceeded') {
          throw new ServiceError(
            'turn-duration-exceeded',
            408,
            turnDurationLimit === undefined
              ? undefined
              : { limit: turnDurationLimit, actual: ctx.quotaTracker.elapsedComputeMs() },
          );
        }
        if (outcome.action === 'fail') {
          throw error;
        }

        if (outcome.action === 'compact_and_retry') {
          overflowRetried = true;
          ctx.phaseValue = 'BlockingCompact';
          const prevCoveredSeq = ctx.host.getActiveCompactionView(cid)?.coveredThroughSeq ?? 0;
          const compactPort = ctx.host.createSidebandPort(cid);

          const compactAbort = new AbortController();
          const onCompactAbort = (): void => {
            if (!compactAbort.signal.aborted) {
              compactAbort.abort(streamController.signal.reason ?? signal.reason);
            }
          };
          if (streamController.signal.aborted || signal.aborted) {
            onCompactAbort();
          } else {
            streamController.signal.addEventListener('abort', onCompactAbort, { once: true });
          }
          let deadlineFired = false;
          let deadlineTimer: ReturnType<typeof setTimeout> | undefined;
          const armDeadline = (): void => {
            if (deadlineTimer !== undefined) {
              clearTimeout(deadlineTimer);
              deadlineTimer = undefined;
            }
            if (compactAbort.signal.aborted) return;
            const rem = ctx.quotaTracker.remainingTurnDurationMs(turnDurationLimit);
            if (rem === undefined) return;
            if (rem <= 0) {
              deadlineFired = true;
              compactAbort.abort(new ServiceError('deadline'));
              return;
            }
            deadlineTimer = setTimeout(() => {
              deadlineTimer = undefined;
              armDeadline();
            }, rem);
            deadlineTimer.unref?.();
          };
          armDeadline();

          let outcomeCompacted = false;
          try {
            const compactOutcome = await ctx.compaction.runBlocking(
              compactPort,
              () => (ctx.host.getActiveCompactionView(cid)?.coveredThroughSeq ?? 0) <= prevCoveredSeq,
              ctx.compactionOptions(compactAbort.signal),
            );
            outcomeCompacted = compactOutcome.compacted;
          } catch {
            // Compaction failure MUST NEVER mask the original `ModelError`.
            outcomeCompacted = false;
          } finally {
            if (deadlineTimer !== undefined) clearTimeout(deadlineTimer);
            streamController.signal.removeEventListener('abort', onCompactAbort);
          }

          // Strict preemption order BEFORE checking `outcomeCompacted`: cancel > interrupt > turnDurationMs.
          if (signal.aborted || ctx.pendingCancel !== null) {
            return { kind: 'cancelled' };
          }
          if (ctx.pendingInterrupt !== null) {
            return { kind: 'retry-boundary', overflowRetried };
          }
          const postRemainingMs = ctx.quotaTracker.remainingTurnDurationMs(turnDurationLimit);
          if (deadlineFired || (postRemainingMs !== undefined && postRemainingMs <= 0)) {
            throw new ServiceError('turn-duration-exceeded', 408, {
              limit: turnDurationLimit,
              actual: ctx.quotaTracker.elapsedComputeMs(),
            });
          }
          if (outcomeCompacted) {
            return { kind: 'retry-overflow', overflowRetried: true };
          }
          throw error;
        }

        const delayMs = outcome.delayMs;
        const remainingMs = ctx.quotaTracker.remainingTurnDurationMs(turnDurationLimit);

        ctx.host.onAttemptRetry?.(
          buildAttemptRetryEvent({
            commitSeq: failedCommitSeq,
            conversationId: cid,
            turnId,
            requestRef: prepared.request.requestRef,
            purpose: 'turn',
            model: prepared.request.model,
            failedAttempt: attemptNumber,
            maxAttempts: retryPolicy.maxAttempts,
            delayMs,
            code: error.code,
            hadDelta,
            rawDetails: error.details,
          }),
        );

        const sleepOutcome = await sleepRetryBackoff(delayMs, [streamController.signal, signal], remainingMs);

        // Post-sleep strict preemption precedence (zero phantom attempt `:(k+1)` and zero leaked `modelCalls`).
        if (signal.aborted || ctx.pendingCancel !== null) {
          return { kind: 'cancelled' };
        }
        if (ctx.pendingInterrupt !== null) {
          return { kind: 'retry-boundary', overflowRetried };
        }
        const postRemainingMs = ctx.quotaTracker.remainingTurnDurationMs(turnDurationLimit);
        if (sleepOutcome === 'deadline' || (postRemainingMs !== undefined && postRemainingMs <= 0)) {
          throw new ServiceError(
            'turn-duration-exceeded',
            408,
            turnDurationLimit === undefined
              ? undefined
              : { limit: turnDurationLimit, actual: ctx.quotaTracker.elapsedComputeMs() },
          );
        }
        if (sleepOutcome === 'aborted' || streamController.signal.aborted) {
          return { kind: 'cancelled' };
        }

        ctx.clearCancelledPartialOutput();
        ctx.quotaTracker.checkAndRecordModelCall(samplingProfile.limits);
        attemptNumber += 1;
      }
    }
  } finally {
    signal.removeEventListener('abort', onTurnAbort);
    if (ctx.streamAbort === streamController) ctx.streamAbort = null;
    releaseAnswer();
  }

  const completedBlocks: ContentBlock[] = sampleResult.blocks
    ?? (sampleResult.text === '' ? [] : [{ type: 'text', text: sampleResult.text }]);
  const completedRequest: FrozenRequest = {
    ...prepared.request,
    result: {
      text: sampleResult.text,
      blocks: completedBlocks,
      stop: sampleResult.stop,
    },
  };
  const succeeded = {
    ...succeededAttempt(sampleResult, finalPendingStartedAt, attemptNumber),
    responseRef: completedRequest.requestRef,
    ...(schedulingEnabled ? { schedulingAccepted: true as const } : {}),
  };

  let closedBeforeCommit = false;
  let cancelledBeforeCommit = false;
  await ctx.host.runWithCommitLock(async () => {
    const liveConv = ctx.host.getConversation(cid);
    if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
      closedBeforeCommit = true;
      return;
    }
    if (signal.aborted || ctx.pendingCancel !== null) {
      cancelledBeforeCommit = true;
      ctx.host.commitChanges([
        {
          id: `attempt:${completedRequest.requestRef}:${attemptNumber}`,
          value: {
            ...failedAttempt('cancelled', finalPendingStartedAt, undefined, attemptNumber),
            ...(sampleResult.usage === undefined ? {} : { usage: sampleResult.usage }),
            ...(sampleResult.finalFields === undefined || sampleResult.finalFields.length === 0
              ? {}
              : { finalFields: sampleResult.finalFields }),
          },
        },
      ]);
      return;
    }
    const deliveredChanges = schedulingEnabled
      ? buildScheduleDeliveredChanges(ctx.host.records, turnId, completedRequest, sampleResult.stop)
      : [];
    const primaryChanges = [
      { id: `request:${completedRequest.requestRef}`, value: completedRequest },
      { id: `attempt:${completedRequest.requestRef}:${attemptNumber}`, value: succeeded },
    ];
    if (deliveredChanges.length === 0) {
      ctx.host.commitChanges(primaryChanges);
      return;
    }
    const SAMPLING_ROW_CAP_BYTES = 768 * 1024;
    const DELIVERED_CHUNK_CAP_BYTES = 512 * 1024;
    const {
      messages: _m,
      tools: _t,
      scheduling: _s,
      schedulingHistory: _sh,
      result: _r,
      ...inlineReq
    } = completedRequest;
    const rawReqBytes = Buffer.byteLength(JSON.stringify(completedRequest), 'utf8');
    const estPhysicalReqBytes = rawReqBytes > 65_536
      ? Math.min(rawReqBytes, Buffer.byteLength(JSON.stringify(inlineReq), 'utf8') + 8 * 1024)
      : rawReqBytes;
    const inlineAtt = Object.fromEntries(
      Object.entries(succeeded).filter(([k]) => k !== 'text' && k !== 'blocks'),
    );
    let primaryUsed = estPhysicalReqBytes + Buffer.byteLength(JSON.stringify(inlineAtt), 'utf8') + 256;
    const fitDelivered = [];
    let idx = 0;
    while (idx < deliveredChanges.length) {
      const ch = deliveredChanges[idx]!;
      const itemBytes = Buffer.byteLength(JSON.stringify(ch), 'utf8') + 1;
      if (primaryUsed + itemBytes > SAMPLING_ROW_CAP_BYTES) break;
      fitDelivered.push(ch);
      primaryUsed += itemBytes;
      idx += 1;
    }
    ctx.host.commitChanges([...primaryChanges, ...fitDelivered]);
    while (idx < deliveredChanges.length) {
      const chunk = [];
      let chunkBytes = 64;
      while (idx < deliveredChanges.length) {
        const ch = deliveredChanges[idx]!;
        const itemBytes = Buffer.byteLength(JSON.stringify(ch), 'utf8') + 1;
        if (chunk.length > 0 && chunkBytes + itemBytes > DELIVERED_CHUNK_CAP_BYTES) break;
        chunk.push(ch);
        chunkBytes += itemBytes;
        idx += 1;
      }
      ctx.host.commitChanges(chunk);
    }
  });
  if (closedBeforeCommit || cancelledBeforeCommit) {
    if ((ctx.host.isClosing(cid) || cancelledBeforeCommit) && lastPartialBuffer !== null) {
      ctx.setCancelledPartialOutput(turnId, lastPartialBuffer.finalize());
    }
    return { kind: 'cancelled' };
  }
  ctx.clearCancelledPartialOutput();
  schedulingTurn.accepted(completedRequest.requestRef, completedRequest);

  return {
    kind: 'succeeded',
    completedRequest,
    sampleResult,
    completedBlocks,
    overflowRetried: false,
  };
}
