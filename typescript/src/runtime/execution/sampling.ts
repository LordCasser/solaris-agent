/** TurnDriver Sampling phase orchestration over L2 `llm/attempt` primitives. */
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
import type { ModelBinding } from '../../surface/snapshot.js';
import { deadlineAfter, epochMs, now } from '../../util/time.js';
import { providerRequest, type FrozenRequest } from '../context/request.js';
import type { AssembledCapabilities } from '../context/selection.js';
import { buildScheduleDeliveredChanges, type SchedulingTurn } from '../scheduler/schedulingTurn.js';
import { resolveModelMessagesModalities } from '../tools/imageArtifact.js';
import type { DriverExecutionContext } from './types.js';

export type SamplingOutcome =
  | { readonly kind: 'retry-boundary'; readonly overflowRetried: boolean }
  | { readonly kind: 'cancelled' }
  | {
      readonly kind: 'succeeded';
      readonly completedRequest: FrozenRequest;
      readonly sampleResult: ModelResult;
      readonly completedBlocks: ContentBlock[];
      readonly overflowRetried: false;
    };

/** Execute the Sampling phase for one turn step: commit request+pending, stream attempt, handle interrupts/overflow/errors, and commit accepted response. */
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
  },
): Promise<SamplingOutcome> {
  const { conv, turnId, prepared, schedulingTurn, schedulingEnabled, signal } = params;
  const cid = ctx.host.conversationId;
  let overflowRetried = params.overflowRetried;

  ctx.phaseValue = 'Sampling';
  const samplingProfile = ctx.activeProfile();
  ctx.quotaTracker.recordStep(samplingProfile.limits);
  ctx.quotaTracker.checkAndRecordModelCall(samplingProfile.limits);

  const releaseAnswer = schedulingEnabled ? await schedulingTurn.acquireAnswer(signal) : () => undefined;
  let sampleResult: ModelResult;
  const attemptNumber = 1;
  const pending = pendingAttempt();
  const observation = new AttemptObservation();
  ctx.host.onObservation?.(prepared.request.requestRef, attemptNumber, observation, turnId);

  const streamController = new AbortController();
  ctx.streamAbort = streamController;
  const onTurnAbort = (): void => {
    if (!streamController.signal.aborted) streamController.abort(signal.reason);
  };
  signal.addEventListener('abort', onTurnAbort, { once: true });

  const commitInterruptCancelledAttempt = async (): Promise<void> => {
    await ctx.host.runWithCommitLock(async () => {
      const observed = observation.snapshot();
      ctx.host.commitChanges([
        {
          id: `directive-interrupt:${prepared.request.requestRef}:${attemptNumber}`,
          value: { requestRef: prepared.request.requestRef, attempt: attemptNumber, createdAt: now() },
        },
        {
          id: `attempt:${prepared.request.requestRef}:${attemptNumber}`,
          value: {
            number: attemptNumber,
            status: 'cancelled',
            startedAt: pending.startedAt,
            finishedAt: now(),
            ...(Object.keys(observed.usage).length === 0 ? {} : { usage: observed.usage }),
            ...(observed.finalFields.size === 0 ? {} : { finalFields: [...observed.finalFields] }),
          },
        },
      ]);
    });
  };

  try {
    await ctx.host.runWithCommitLock(async () => {
      ctx.host.commitChanges([
        { id: `request:${prepared.request.requestRef}`, value: prepared.request },
        { id: `attempt:${prepared.request.requestRef}:${attemptNumber}`, value: pending },
      ]);
    });

    const secret = await ctx.host.resolveSecret(prepared.binding.provider);
    const remainingTurnMs = ctx.quotaTracker.remainingTurnDurationMs(conv.activeBinding.turnDurationMs);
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
  } catch (error) {
    const wasInterrupt = ctx.pendingInterrupt !== null && !signal.aborted && ctx.pendingCancel === null;
    if (wasInterrupt) {
      ctx.interruptedStreamRef = { requestRef: prepared.request.requestRef, attempt: attemptNumber };
      await commitInterruptCancelledAttempt();
      return { kind: 'retry-boundary', overflowRetried };
    }

    if (error instanceof ModelError && error.code === 'context-overflow' && !overflowRetried) {
      overflowRetried = true;
      await ctx.host.runWithCommitLock(async () => {
        ctx.host.commitChanges([
          { id: `attempt:${prepared.request.requestRef}:${attemptNumber}`, value: failedAttempt(error.code, pending.startedAt, error) },
        ]);
      });
      ctx.phaseValue = 'BlockingCompact';
      const compactPort = ctx.host.createSidebandPort(cid);
      const outcome = await ctx.compaction.runBlocking(
        compactPort,
        () => true,
        ctx.compactionOptions(signal),
      );
      if (outcome.compacted) {
        return { kind: 'retry-boundary', overflowRetried };
      }
    }

    if (error instanceof AttemptAborted && error.reason === 'deadline') {
      await ctx.host.runWithCommitLock(async () => {
        ctx.host.commitChanges([
          { id: `attempt:${prepared.request.requestRef}:${attemptNumber}`, value: failedAttempt('turn-duration-exceeded', pending.startedAt, error) },
        ]);
      });
      throw new ServiceError('turn-duration-exceeded', 408);
    }

    if (signal.aborted || ctx.pendingCancel !== null) {
      await ctx.host.runWithCommitLock(async () => {
        ctx.host.commitChanges([
          { id: `attempt:${prepared.request.requestRef}:${attemptNumber}`, value: failedAttempt('cancelled', pending.startedAt, error) },
        ]);
      });
      return { kind: 'cancelled' };
    }

    const code = error instanceof ModelError || error instanceof ServiceError ? error.code : 'model-failed';
    await ctx.host.runWithCommitLock(async () => {
      ctx.host.commitChanges([
        { id: `attempt:${prepared.request.requestRef}:${attemptNumber}`, value: failedAttempt(code, pending.startedAt, error) },
      ]);
    });
    throw error;
  } finally {
    signal.removeEventListener('abort', onTurnAbort);
    if (ctx.streamAbort === streamController) ctx.streamAbort = null;
    releaseAnswer();
  }

  // If an interrupt landed right as the stream finished, discard this response and re-enter BoundaryCommit.
  if (ctx.pendingInterrupt !== null && !signal.aborted && ctx.pendingCancel === null) {
    await commitInterruptCancelledAttempt();
    return { kind: 'retry-boundary', overflowRetried };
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
    ...succeededAttempt(sampleResult, pending.startedAt),
    responseRef: completedRequest.requestRef,
    ...(schedulingEnabled ? { schedulingAccepted: true as const } : {}),
  };

  await ctx.host.runWithCommitLock(async () => {
    const deliveredChanges = schedulingEnabled
      ? buildScheduleDeliveredChanges(ctx.host.records, turnId, completedRequest, sampleResult.stop)
      : [];
    ctx.host.commitChanges([
      { id: `request:${completedRequest.requestRef}`, value: completedRequest },
      { id: `attempt:${completedRequest.requestRef}:${attemptNumber}`, value: succeeded },
      ...deliveredChanges,
    ]);
  });
  schedulingTurn.accepted(completedRequest.requestRef, completedRequest);

  return {
    kind: 'succeeded',
    completedRequest,
    sampleResult,
    completedBlocks,
    overflowRetried: false,
  };
}
