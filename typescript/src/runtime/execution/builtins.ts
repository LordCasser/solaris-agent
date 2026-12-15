/** Built-in system tool lane admission and execution (`submit_turn_output`, `ask_user`, collaboration, discovery, recall, task_board, background_task). */
import {
  DEFAULT_ASK_TIMEOUT_MS,
  resolveModelRetryPolicy,
  resolveToolOutputLimit,
  type ProfileDefinition,
} from '../../definitions/profile.js';
import { modelBindingHash } from '../../definitions/provider.js';
import type { ToolDefinition } from '../../definitions/tool.js';
import { ModelError } from '../../errors/modelError.js';
import { ServiceError } from '../../errors/serviceError.js';
import { loadConversationMessages } from '../../records/conversation.js';
import {
  applyTaskBoardUpdate,
  emptyTaskBoardSummary,
  loadTaskBoard,
  taskBoardChange,
} from '../../records/taskBoard.js';
import { raceWithAbort } from '../../util/async.js';
import { newRef } from '../../util/ids.js';
import { isJsonObject, onlyKeys } from '../../util/json.js';
import { now } from '../../util/time.js';
import {
  DEFAULT_BINDING_FALLBACK,
  resolveBindingWithFallback,
  resolveExecutionBindingOrThrow,
} from '../../surface/bindingFallback.js';
import { onDemandSkillEntriesFor, resolveProfileAllowedSkillIds } from '../../surface/skills.js';
import { toolFingerprint } from '../../surface/snapshot.js';
import { deriveAdmittedDeferredTools, resolveConversationToolStates } from '../../surface/toolPool.js';
import { parseAskArguments, runConversationAsk } from '../collaboration/ask.js';
import { parseCancelArguments, runConversationCancel } from '../collaboration/cancel.js';
import { parseConfigureToolArguments, runConversationConfigure } from '../collaboration/configure.js';
import { parseDelegateArguments, runConversationDelegate } from '../collaboration/delegate.js';
import { hasUnseenSettledDelegationForTargets } from '../collaboration/delegationLifecycle.js';
import { hasActiveWakeableInbox, resolveSessionArtifactProducer } from '../collaboration/inbox.js';
import { parseObserveArguments, runConversationObserve } from '../collaboration/observe.js';
import { parseSendArguments, runConversationSend } from '../collaboration/send.js';
import { parseSpawnArguments, runConversationSpawn } from '../collaboration/spawn.js';
import { parseTerminateArguments, runConversationTerminate } from '../collaboration/terminate.js';
import {
  buildLoadSkillReceipt,
  parseLoadSkillArguments,
  parseSearchSkillsArguments,
  parseSearchToolsArguments,
  searchDeferredTools,
  searchSkillCatalog,
} from '../context/discovery.js';
import {
  collectCompactedRecallItems,
  formatRecallEvidence,
  parseRecallArguments,
  readCompactedUnitRange,
  recallPage,
  searchCompactedRecall,
} from '../context/recall.js';
import { AttemptAborted, failedAttempt, pendingAttempt, runAttempt, succeededAttempt } from '../../llm/attempt.js';
import { computeBudgetWithRaw, effectiveMaxOutputTokens, providerRequest, type FrozenRequest } from '../context/request.js';
import type { AssembledCapabilities } from '../context/selection.js';
import { buildRecallSynthesisMessages, validateSynthesisResult } from '../context/synthesis.js';
import {
  askUserFailTimeoutReceipt,
  askUserTimeoutReceipt,
  parseAskUserArguments,
} from '../interaction.js';
import {
  DEFAULT_MODEL_ERROR_POLICY,
  evaluateModelErrorPolicy,
} from '../modelErrorPolicy.js';
import {
  buildAttemptRetryEvent,
  sleepRetryBackoff,
} from '../modelRetry.js';
import { runBackgroundWait } from '../scheduler/backgroundControl.js';
import { parseBackgroundArguments } from '../scheduler/backgroundSpec.js';
import type { SchedulingTurn } from '../scheduler/schedulingTurn.js';
import type { ScheduledCall } from '../scheduler/turnScheduler.js';
import { canReadConversationTaskBoard, parseTaskBoardArguments } from '../taskboard.js';
import { referencePrepared } from '../tools/arguments.js';
import { CONTINUATION_REF, readArtifactPage } from '../tools/evidence.js';
import { publicDiagnostics } from '../../llm/transportDiagnostics.js';
import { collaborationErrorReceiptAndRecord, boundedErrorReceiptAndRecord, errorContent } from '../tools/projection.js';
import { callChange } from '../tools/records.js';
import { evaluateTurnOutput } from '../tools/submitTurnOutput.js';
import {
  type BatchEntry,
  type BuiltinToolOutcome,
  type CommitCallTerminalFn,
  type DriverExecutionContext,
  type FailCallImmediatelyFn,
  type MakeCancelQueuedFn,
} from './types.js';

export type BuiltinAdmissionEnv = {
  readonly ctx: DriverExecutionContext;
  readonly cid: string;
  readonly turnId: string;
  readonly requestId: string;
  readonly responseRef: string;
  readonly batchProfile: ProfileDefinition;
  readonly batchSize: number;
  readonly capabilities: AssembledCapabilities;
  readonly schedulingTurn: SchedulingTurn;
  readonly schedulingEnabled: boolean;
  readonly batchAbort: AbortController;
  readonly nonAckRefs: Set<string>;
  readonly allCallPromises: Promise<void>[];
  readonly scheduledBatch: ScheduledCall[];
  readonly commitCallTerminal: CommitCallTerminalFn;
  readonly failCallImmediately: FailCallImmediatelyFn;
  readonly makeCancelQueued: MakeCancelQueuedFn;
};

/** Admit Lane 5 ExclusiveTerminal `submit_turn_output`. */
export function admitSubmitTurnOutput(env: BuiltinAdmissionEnv, entry: BatchEntry): void {
  const { ctx, cid, turnId, batchProfile, nonAckRefs, allCallPromises, scheduledBatch, commitCallTerminal, makeCancelQueued } = env;
  nonAckRefs.add(entry.callRef);
  const { promise, resolve } = Promise.withResolvers<void>();
  allCallPromises.push(promise);
  scheduledBatch.push({
    callRef: entry.callRef,
    mode: 'serial',
    start: async callSignal => {
      try {
        const policy = batchProfile.completion;
        if (policy.mode !== 'strict' && policy.mode !== 'collaborative') {
          await commitCallTerminal(entry, {
            status: 'failed',
            content: errorContent('invalid-tool', 'submit_turn_output is not enabled on this profile.'),
            isError: true,
            error: { code: 'invalid-tool' },
          });
          return;
        }
        const conv = ctx.host.getConversation(cid)!;
        const validationMeta = ctx.frozenConversationMetadata(conv);
        const evaluation = await evaluateTurnOutput({
          policy,
          rawArguments: entry.rawArguments,
          ctx: {
            sessionId: ctx.host.sessionId,
            conversationId: cid,
            parentConversationId: conv.parentId,
            depth: conv.depth,
            profileKey: conv.profileKey,
            turnId,
            callRef: entry.callRef,
            ...(validationMeta === undefined ? {} : { conversationMetadata: validationMeta }),
          },
          parentSignal: callSignal,
          timeoutMs: batchProfile.limits.toolExecutionTimeoutMs,
        });
        if (evaluation.accepted) {
          ctx.acceptedContractOutput = { hasOutput: true, value: evaluation.output };
          await commitCallTerminal(entry, {
            status: 'succeeded',
            content: evaluation.receiptContent,
            isError: false,
            evidence: { value: evaluation.output },
            dispatchStarted: true,
          });
        } else {
          await commitCallTerminal(entry, {
            status: 'failed',
            content: evaluation.receiptContent,
            isError: true,
            error: { code: evaluation.code, message: evaluation.feedback },
            dispatchStarted: true,
          });
        }
      } finally {
        resolve();
      }
    },
    cancelQueued: makeCancelQueued(entry, undefined, resolve),
  });
}

/** Admit Lane 2 SuspendWait `ask_user`. */
export function admitAskUser(env: BuiltinAdmissionEnv, entry: BatchEntry, rawParsed: unknown): void {
  const {
    ctx, cid, turnId, requestId, responseRef, batchProfile, schedulingTurn, schedulingEnabled,
    batchAbort, nonAckRefs, allCallPromises, scheduledBatch, commitCallTerminal, failCallImmediately, makeCancelQueued,
  } = env;
  const conv = ctx.host.getConversation(cid)!;
  if (conv.activeBinding.allowAskUser !== true) {
    failCallImmediately(entry, 'ask-user-not-allowed', 'ask_user is disabled on this conversation.');
    return;
  }
  let askArgs: ReturnType<typeof parseAskUserArguments>;
  try {
    askArgs = parseAskUserArguments(rawParsed);
  } catch {
    failCallImmediately(entry, 'invalid-arguments', 'Invalid ask_user arguments.');
    return;
  }
  nonAckRefs.add(entry.callRef);
  const { promise, resolve } = Promise.withResolvers<void>();
  allCallPromises.push(promise);
  scheduledBatch.push({
    callRef: entry.callRef,
    mode: 'suspend',
    start: async callSignal => {
      const releaseWait = schedulingTurn.beginWait();
      const exitSuspend = ctx.enterSuspendPhase();
      const exitHitl = ctx.quotaTracker.enterHitlWait();
      try {
        if (callSignal.aborted || batchAbort.signal.aborted) {
          await commitCallTerminal(entry, {
            status: 'failed',
            content: errorContent('cancelled', 'ask_user interaction was cancelled.'),
            isError: true,
            error: { code: 'cancelled' },
            prepared: askArgs,
            dispatchStarted: false,
          });
          return;
        }
        const cfg = batchProfile.humanInteraction;
        const timeoutMs = askArgs.timeoutMs ?? cfg?.askTimeoutMs ?? DEFAULT_ASK_TIMEOUT_MS;
        const timeoutBehavior = cfg?.onAskTimeout ?? 'return_timeout_notice';
        let created: Awaited<ReturnType<typeof ctx.host.interactions.createPending>>;
        try {
          created = await ctx.host.interactions.createPending({
            conversationId: cid,
            turnId,
            callRef: entry.callRef,
            kind: 'ask_user',
            payload: {
              question: askArgs.question,
              ...(askArgs.options === undefined ? {} : { options: askArgs.options }),
              ...(askArgs.multiSelect === undefined ? {} : { multiSelect: askArgs.multiSelect }),
              ...(askArgs.responseSchema === undefined ? {} : { responseSchema: askArgs.responseSchema }),
            },
            timeoutMs,
            timeoutBehavior,
            buildExtraChanges: interactionId => {
              const liveConv = ctx.host.getConversation(cid);
              if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
                throw new ServiceError('conversation-closed', 409, { conversationId: cid });
              }
              return [
                callChange({
                  callRef: entry.callRef,
                  callId: entry.callId,
                  conversationId: cid,
                  name: entry.name,
                  rawArguments: entry.persistedRawArguments,
                  prepared: referencePrepared(askArgs, ctx.host.artifactsDir),
                  status: 'running',
                  dispatchStarted: true,
                  replay: 'safe',
                  interactionId,
                  turnId,
                  requestId,
                  ...(schedulingEnabled ? { schedule: { batchRef: responseRef, callId: entry.callId } } : {}),
                }),
              ];
            },
          });
        } catch (err) {
          if (err instanceof ServiceError && (err.code === 'conversation-closed' || err.code === 'session-closed')) {
            return;
          }
          const code = err instanceof ServiceError ? err.code : 'tool-error';
          await commitCallTerminal(entry, {
            status: 'failed',
            content: errorContent(code, 'Failed to create ask_user interaction.'),
            isError: true,
            error: { code },
            prepared: askArgs,
            dispatchStarted: false,
          }).catch(() => undefined);
          return;
        }
        const { record: interaction, settled } = created;

        const outcome = await raceWithAbort(settled, AbortSignal.any([callSignal, batchAbort.signal]));
        if (outcome === 'aborted' || outcome.status === 'cancelled') {
          await commitCallTerminal(entry, {
            status: 'failed',
            content: errorContent('cancelled', 'ask_user interaction was cancelled.'),
            isError: true,
            error: { code: 'cancelled' },
            interactionId: interaction.interactionId,
            prepared: askArgs,
            dispatchStarted: true,
          });
          return;
        }
        if (outcome.status === 'expired') {
          const receipt = timeoutBehavior === 'fail_tool'
            ? askUserFailTimeoutReceipt()
            : askUserTimeoutReceipt();
          await commitCallTerminal(entry, {
            status: receipt.isError ? 'failed' : 'succeeded',
            content: receipt.content,
            isError: receipt.isError,
            ...(receipt.isError ? { error: { code: 'ask-user-timed-out' } } : { evidence: { value: JSON.parse(receipt.content) } }),
            interactionId: interaction.interactionId,
            prepared: askArgs,
            dispatchStarted: true,
          });
          return;
        }
        const resolution = outcome.resolution ?? {};
        const resultPayload = {
          status: 'answered',
          interactionId: interaction.interactionId,
          ...resolution,
        };
        await commitCallTerminal(entry, {
          status: 'succeeded',
          content: JSON.stringify(resultPayload),
          isError: false,
          evidence: { value: resultPayload },
          interactionId: interaction.interactionId,
          prepared: askArgs,
          dispatchStarted: true,
        });
      } finally {
        exitHitl();
        exitSuspend();
        releaseWait?.();
        resolve();
      }
    },
    cancelQueued: makeCancelQueued(entry, askArgs, resolve),
  });
}

/** Admit built-in Conversation Collaboration tools (`spawn` / `configure` / `cancel` / `terminate` / `observe` / `ask` / `delegate` / `send`). */
export function admitConversationTool(env: BuiltinAdmissionEnv, entry: BatchEntry, rawParsed: unknown): void {
  const {
    ctx, cid, turnId, capabilities, schedulingTurn, batchAbort, nonAckRefs, allCallPromises, scheduledBatch,
    commitCallTerminal, failCallImmediately, makeCancelQueued,
  } = env;
  const callerCanSpawn = capabilities.canSpawn;

  const failCollabImmediately = (err: unknown): void => {
    const outcome = collaborationErrorReceiptAndRecord(err, entry.name, callerCanSpawn);
    failCallImmediately(entry, outcome.error.code, outcome.error.message, outcome.error.details);
  };

  if (entry.name === 'conversation_observe') {
    let obsArgs: ReturnType<typeof parseObserveArguments>;
    try {
      obsArgs = parseObserveArguments(rawParsed);
    } catch (err) {
      failCollabImmediately(err);
      return;
    }
    if (!obsArgs.wait) {
      nonAckRefs.add(entry.callRef);
      const { promise, resolve } = Promise.withResolvers<void>();
      allCallPromises.push(promise);
      scheduledBatch.push({
        callRef: entry.callRef,
        mode: 'control',
        start: async callSignal => {
          try {
            if (callSignal.aborted || batchAbort.signal.aborted || ctx.pendingCancel !== null) {
              throw new ServiceError('cancelled');
            }
            const res = await runConversationObserve(obsArgs, {
              callerId: cid,
              signal: callSignal,
              waitGraph: ctx.host.waitGraph,
              resolveTargetIds: req => ctx.host.resolveObserveTargets(cid, req),
              snapshotItem: id => ctx.host.snapshotObserveItem(cid, id),
              hasQueuedInbox: id => hasActiveWakeableInbox(ctx.host.records, id),
              hasUnseenSettledDelegation: ids =>
                hasUnseenSettledDelegationForTargets(ctx.host.records, cid, turnId, ids),
              hasExternalBoundary: () => ctx.hasExternalBoundary(),
              onExternalBoundary: wake => ctx.onBoundary(wake),
            });
            await commitCallTerminal(entry, {
              status: 'succeeded',
              content: JSON.stringify(res),
              isError: false,
              evidence: { value: res },
              prepared: obsArgs,
              dispatchStarted: true,
            });
          } catch (err) {
            const outcome = collaborationErrorReceiptAndRecord(err, entry.name, callerCanSpawn);
            await commitCallTerminal(entry, {
              status: 'failed',
              content: outcome.content,
              isError: true,
              error: outcome.error,
              prepared: obsArgs,
              dispatchStarted: true,
            });
          } finally {
            resolve();
          }
        },
        cancelQueued: makeCancelQueued(entry, obsArgs, resolve),
      });
      return;
    }

    // Lane 2 (`SuspendWait`): `conversation_observe({ wait: true })` with synchronous WaitGraph cycle check
    let targetIds: string[];
    try {
      targetIds = ctx.host.resolveObserveTargets(cid, obsArgs.conversationIds);
      for (const tid of targetIds) {
        if (ctx.host.snapshotObserveItem(cid, tid) === undefined) {
          throw new ServiceError('conversation-not-found', 404, { conversationId: tid });
        }
      }
    } catch (err) {
      failCollabImmediately(err);
      return;
    }

    let preAcquiredRelease: (() => void) | undefined;
    try {
      if (targetIds.length > 0) {
        preAcquiredRelease = ctx.host.waitGraph.tryAcquireWaitEdge(cid, targetIds, { includeDelegations: true });
      }
    } catch (err) {
      failCollabImmediately(err);
      return;
    }

    nonAckRefs.add(entry.callRef);
    const { promise, resolve } = Promise.withResolvers<void>();
    allCallPromises.push(promise);
    scheduledBatch.push({
      callRef: entry.callRef,
      mode: 'suspend',
      start: async callSignal => {
        const releaseWait = schedulingTurn.beginWait();
        const exitSuspend = ctx.enterSuspendPhase();
        try {
          if (callSignal.aborted || batchAbort.signal.aborted || ctx.pendingCancel !== null) {
            throw new ServiceError('cancelled');
          }
          const res = await runConversationObserve(
            obsArgs,
            {
              callerId: cid,
              signal: callSignal,
              waitGraph: ctx.host.waitGraph,
              resolveTargetIds: () => targetIds,
              snapshotItem: id => ctx.host.snapshotObserveItem(cid, id),
              hasQueuedInbox: id => hasActiveWakeableInbox(ctx.host.records, id),
              hasUnseenSettledDelegation: ids =>
                hasUnseenSettledDelegationForTargets(ctx.host.records, cid, turnId, ids),
              hasExternalBoundary: () => ctx.hasInterruptiveBoundary(),
              onExternalBoundary: wake => ctx.onBoundary(wake),
            },
            preAcquiredRelease,
          );
          await commitCallTerminal(entry, {
            status: 'succeeded',
            content: JSON.stringify(res),
            isError: false,
            evidence: { value: res },
            prepared: obsArgs,
            dispatchStarted: true,
          });
        } catch (err) {
          preAcquiredRelease?.();
          const outcome = collaborationErrorReceiptAndRecord(err, entry.name, callerCanSpawn);
          await commitCallTerminal(entry, {
            status: 'failed',
            content: outcome.content,
            isError: true,
            error: outcome.error,
            prepared: obsArgs,
            dispatchStarted: true,
          });
        } finally {
          exitSuspend();
          releaseWait?.();
          resolve();
        }
      },
      cancelQueued: makeCancelQueued(entry, obsArgs, resolve, () => {
        preAcquiredRelease?.();
      }),
    });
    return;
  }

  // `conversation_spawn`, `conversation_send`, `conversation_cancel`, `conversation_terminate` -> Lane 1 (`control`)
  // `conversation_ask` -> Lane 3 (`parallel`, async sideband call, registered in DependencyWaitGraph!)
  const isAsk = entry.name === 'conversation_ask';
  let preAcquiredAskEdge: (() => void) | undefined;
  let parsedAskArgs: ReturnType<typeof parseAskArguments> | undefined;
  if (isAsk) {
    try {
      parsedAskArgs = parseAskArguments(rawParsed);
    } catch (err) {
      failCollabImmediately(err);
      return;
    }
    if (parsedAskArgs.targetId === cid) {
      failCollabImmediately(new ServiceError('self-target-forbidden', 400, { conversationId: cid }));
      return;
    }
    try {
      preAcquiredAskEdge = ctx.host.waitGraph.tryAcquireWaitEdge(cid, [parsedAskArgs.targetId], {
        includeDelegations: false,
      });
    } catch (err) {
      failCollabImmediately(err);
      return;
    }
  }
  if (!isAsk) nonAckRefs.add(entry.callRef);
  const { promise, resolve } = Promise.withResolvers<void>();
  allCallPromises.push(promise);
  scheduledBatch.push({
    callRef: entry.callRef,
    mode: isAsk ? 'parallel' : 'control',
    start: async callSignal => {
      try {
        if (callSignal.aborted || batchAbort.signal.aborted || ctx.pendingCancel !== null) {
          throw new ServiceError('cancelled');
        }
        let value: Record<string, unknown>;
        if (entry.name === 'conversation_spawn') {
          const parsed = parseSpawnArguments(rawParsed);
          value = await runConversationSpawn(parsed, {
            callerId: cid,
            turnId,
            callRef: entry.callRef,
            spawnChild: args =>
              ctx.host.spawnChild(
                cid,
                turnId,
                entry.callRef,
                args,
                AbortSignal.any([callSignal, batchAbort.signal]),
              ),
          });
        } else if (entry.name === 'conversation_configure') {
          const parsed = parseConfigureToolArguments(rawParsed);
          value = await runConversationConfigure(parsed, {
            callerId: cid,
            configureDescendant: (targetId, requiredAncestor, patch) =>
              ctx.host.configureDescendant(targetId, requiredAncestor, patch),
          });
        } else if (entry.name === 'conversation_delegate') {
          const parsed = parseDelegateArguments(rawParsed);
          value = await runConversationDelegate(parsed, {
            callerId: cid,
            turnId,
            callRef: entry.callRef,
            delegateTask: args => ctx.host.delegateTask(cid, turnId, entry.callRef, args),
          });
        } else if (entry.name === 'conversation_send') {
          const parsed = parseSendArguments(rawParsed);
          value = await ctx.host.runWithCommitLock(async () => {
            const liveCaller = ctx.host.getConversation(cid);
            if (liveCaller === undefined || liveCaller.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
              throw new ServiceError('conversation-closed', 409, { conversationId: cid });
            }
            return runConversationSend(parsed, {
              callerId: cid,
              callRef: entry.callRef,
              records: ctx.host.records,
              getConversation: id => ctx.host.getConversation(id),
              isClosing: id => ctx.host.isClosing(id),
              hasPendingAskUser: id => ctx.host.hasPendingAskUser(id),
              commitChanges: ch => ctx.host.commitChanges(ch),
              wakeTarget: (targetId, mode) => ctx.host.wakePeer(targetId, mode),
            });
          });
        } else if (entry.name === 'conversation_cancel') {
          const parsed = parseCancelArguments(rawParsed);
          value = await runConversationCancel(parsed, {
            callerId: cid,
            cancelSubtree: (targetId, requiredAncestor) => ctx.host.cancelSubtree(targetId, requiredAncestor),
          });
        } else if (entry.name === 'conversation_terminate') {
          const parsed = parseTerminateArguments(rawParsed);
          value = await runConversationTerminate(parsed, {
            callerId: cid,
            terminateSubtree: (targetId, requiredAncestor) => ctx.host.terminateSubtree(targetId, requiredAncestor),
          });
        } else {
          ctx.activeToolCallRefs.add(entry.callRef);
          value = await runConversationAsk(parsedAskArgs!, {
            callerId: cid,
            signal: AbortSignal.any([callSignal, batchAbort.signal]),
            getConversation: id => ctx.host.getConversation(id),
            runSideband: (targetId, spec) => ctx.host.runPeerSideband(targetId, spec),
          });
        }
        await commitCallTerminal(entry, {
          status: 'succeeded',
          content: JSON.stringify(value),
          isError: false,
          evidence: { value },
          prepared: rawParsed,
          dispatchStarted: true,
        });
      } catch (err) {
        const outcome = collaborationErrorReceiptAndRecord(err, entry.name, callerCanSpawn);
        await commitCallTerminal(entry, {
          status: 'failed',
          content: outcome.content,
          isError: true,
          error: outcome.error,
          prepared: rawParsed,
          dispatchStarted: true,
        });
      } finally {
        preAcquiredAskEdge?.();
        resolve();
      }
    },
    cancelQueued: makeCancelQueued(entry, rawParsed, resolve, () => {
      preAcquiredAskEdge?.();
    }),
  });
}

/** Admit built-in utility tools (`search_tools`, `search_skills`, `load_skill`, `read_artifact`, `recall_context`, `task_board`, `background_task`). */
export function admitSystemBuiltin(
  env: BuiltinAdmissionEnv,
  entry: BatchEntry,
  role: NonNullable<ToolDefinition['system']>,
  rawParsed: unknown,
): void {
  const {
    ctx, turnId, requestId, batchSize, capabilities, schedulingTurn, nonAckRefs, allCallPromises, scheduledBatch,
    commitCallTerminal, makeCancelQueued,
  } = env;
  const isBackgroundWait = role === 'background-task' && isJsonObject(rawParsed) && rawParsed.action === 'wait';
  const isSerialBuiltin = role === 'read-artifact' || role === 'recall';
  nonAckRefs.add(entry.callRef);
  const { promise, resolve } = Promise.withResolvers<void>();
  allCallPromises.push(promise);
  scheduledBatch.push({
    callRef: entry.callRef,
    mode: isBackgroundWait ? 'suspend' : isSerialBuiltin ? 'serial' : 'control',
    start: async callSignal => {
      const releaseWait = isBackgroundWait ? schedulingTurn.beginWait() : undefined;
      const exitSuspend = isBackgroundWait ? ctx.enterSuspendPhase() : undefined;
      try {
        const outcome = await executeBuiltinTool(ctx, role, entry, rawParsed, capabilities, turnId, requestId, callSignal, batchSize);
        await commitCallTerminal(entry, {
          status: 'succeeded',
          content: outcome.content,
          isError: false,
          evidence: outcome.evidence,
          continuation: outcome.continuation,
          discovery: outcome.discovery,
          producerCallRef: outcome.producerCallRef,
          recallRequestRef: outcome.recallRequestRef,
          prepared: rawParsed,
          dispatchStarted: true,
        });
      } catch (err) {
        const code = err instanceof ServiceError || err instanceof ModelError ? err.code : 'tool-error';
        const msg = err instanceof Error ? err.message : `${entry.name} failed`;
        const details = err instanceof ServiceError
          ? err.details
          : err instanceof ModelError
            ? publicDiagnostics(err.code, err.details)
            : undefined;
        const bounded = boundedErrorReceiptAndRecord(code, msg, details);
        await commitCallTerminal(entry, {
          status: 'failed',
          content: bounded.content,
          isError: true,
          error: bounded.error,
          prepared: rawParsed,
          dispatchStarted: true,
        });
      } finally {
        exitSuspend?.();
        releaseWait?.();
        resolve();
      }
    },
    cancelQueued: makeCancelQueued(entry, rawParsed, resolve),
  });
}

/** Execute built-in utility tools (`search_tools`, `search_skills`, `load_skill`, `read_artifact`, `recall_context`, `task_board`, `background_task`). */
export async function executeBuiltinTool(
  ctx: DriverExecutionContext,
  role: NonNullable<ToolDefinition['system']>,
  _entry: { callRef: string; name: string },
  rawParsed: unknown,
  capabilities: AssembledCapabilities,
  turnId: string,
  requestId: string,
  signal: AbortSignal,
  batchSize = 1,
): Promise<BuiltinToolOutcome> {
  const cid = ctx.host.conversationId;
  const surface = ctx.effectiveTurnSurface();
  const profile = ctx.activeProfile(surface);
  const resolveEffectiveOutputLimit = (): number => {
    const conv = ctx.host.getConversation(cid);
    const resolved = conv === undefined
      ? undefined
      : resolveBindingWithFallback({
          surface,
          policy: ctx.host.bindingFallback ?? DEFAULT_BINDING_FALLBACK,
          phase: 'execution',
          sessionId: ctx.host.sessionId,
          conversationId: cid,
          profileId: conv.profileKey,
          currentBinding: conv.activeBinding,
        });
    const contextTokens =
      resolved !== undefined && (resolved.kind === 'valid' || resolved.kind === 'fallback')
        ? resolved.catalogBinding.entry.contextTokens
        : surface.modelCatalog.get(conv?.activeBinding.model ?? profile.models.default)?.entry.contextTokens;
    return resolveToolOutputLimit(contextTokens, profile.context, batchSize);
  };

  if (role === 'search-tools') {
    const args = parseSearchToolsArguments(rawParsed);
    const conv = ctx.host.getConversation(cid);
    const liveResolved = conv === undefined
      ? undefined
      : resolveConversationToolStates({
          conversation: conv,
          profile,
          surface,
          overrides: ctx.host.getOverrides(),
          admittedOrdered: deriveAdmittedDeferredTools(ctx.host.records, cid, ctx.host.firstCommitSeq),
        });
    const liveDeferredPool = liveResolved === undefined
      ? []
      : [...liveResolved.activeAdmittedDeferred, ...liveResolved.deferredPool];
    const value = searchDeferredTools(args, liveDeferredPool);
    // The existing journal field carries admission only. Discovery hits never enter its candidates.
    return {
      content: JSON.stringify(value),
      evidence: { value },
      ...(value.admitted.length === 0 ? {} : {
        discovery: {
          requestRef: requestId,
          candidates: value.admitted.map(name => ({
            name,
            fingerprint: toolFingerprint(liveResolved!.byName.get(name)!.tool),
          })),
        },
      }),
    };
  }

  if (role === 'skill-search') {
    const { query, prefix, limit } = parseSearchSkillsArguments(rawParsed);
    const conv = ctx.host.getConversation(cid)!;
    const { entries } = onDemandSkillEntriesFor(profile, surface.skills, conv.activeBinding.loadedSkills);
    const { totalMatched, matches } = searchSkillCatalog(query, entries, { prefix, limit });
    const value = {
      query,
      ...(prefix === undefined ? {} : { prefix }),
      totalMatched,
      matches,
    };
    return {
      content: JSON.stringify(value),
      evidence: { value },
    };
  }

  if (role === 'skill-load') {
    const { id } = parseLoadSkillArguments(rawParsed);
    const allowedIds = new Set<string>(resolveProfileAllowedSkillIds(profile, surface.skills));
    const effectiveLimit = resolveEffectiveOutputLimit();
    const receipt = buildLoadSkillReceipt({
      id,
      allowedIds,
      serverSkills: surface.skills,
      artifactsDir: ctx.host.artifactsDir,
      sessionId: ctx.host.sessionId,
      callRef: _entry.callRef,
      effectiveLimit,
      batchSize,
    });
    return {
      content: receipt.content,
      evidence: receipt.evidence,
      ...(receipt.continuation === undefined ? {} : { continuation: receipt.continuation }),
    };
  }

  if (role === 'read-artifact') {
    if (!isJsonObject(rawParsed)) {
      throw new ServiceError('invalid-arguments');
    }
    onlyKeys(rawParsed, ['artifactRef', 'offset', 'limit'], 'invalid-arguments');
    if (typeof rawParsed.artifactRef !== 'string' || rawParsed.artifactRef.length === 0) {
      throw new ServiceError('invalid-arguments');
    }
    const offset = rawParsed.offset === undefined ? 0 : rawParsed.offset;
    if (typeof offset !== 'number' || !Number.isSafeInteger(offset) || offset < 0) {
      throw new ServiceError('invalid-arguments');
    }
    const effectiveLimit = resolveEffectiveOutputLimit();
    const rawLimit = rawParsed.limit === undefined ? effectiveLimit : rawParsed.limit;
    if (typeof rawLimit !== 'number' || !Number.isSafeInteger(rawLimit) || rawLimit < 1) {
      throw new ServiceError('invalid-arguments');
    }
    const limit = Math.min(effectiveLimit, rawLimit);
    const ref = rawParsed.artifactRef;
    const producerCallRef = resolveSessionArtifactProducer(ctx.host.records, ref, cid);
    const rawProducer = ctx.host.records.get(`call:${producerCallRef}`);
    const producerCall = isJsonObject(rawProducer) ? rawProducer as Record<string, unknown> : undefined;
    const continuation = CONTINUATION_REF.test(ref)
      && isJsonObject(producerCall?.continuation)
      && producerCall.continuation.p1 === ref
      ? producerCall.continuation as { p1: string; kind: 'evidence' | 'projection'; digest: string; bytes: number }
      : undefined;
    const encoded = readArtifactPage(ctx.host.artifactsDir, ref, offset, limit, continuation, effectiveLimit);
    return {
      content: encoded.content,
      evidence: { value: encoded.page },
      producerCallRef,
    };
  }

  if (role === 'recall') {
    const args = parseRecallArguments(rawParsed);
    const activeView = ctx.host.getActiveCompactionView(cid);
    const allViews = ctx.host.getAllCompactionViews(cid);
    const rawMessages = loadConversationMessages(ctx.host.records, cid);

    if (args.kind === 'read_units') {
      const res = readCompactedUnitRange({
        rawMessages,
        activeView,
        allViews,
        startUnitId: args.startUnitId,
        endUnitId: args.endUnitId,
        unitIds: args.unitIds,
      });
      return { content: res.content, evidence: { value: res.messages } };
    }

    const items = collectCompactedRecallItems(cid, rawMessages, activeView);
    if (args.kind === 'read_ref') {
      const item = items.find(i => i.ref === args.ref);
      if (item === undefined) throw new ServiceError('recall-not-found', 404);
      const page = recallPage(item, args.offset, args.limit);
      return { content: page.content, evidence: { value: page.page } };
    }

    const scope = `${cid}:${activeView?.viewId ?? 'none'}`;
    const found = searchCompactedRecall(items, args.query, scope, args.cursor);
    let synthesisStatus: 'off' | 'skipped' | 'answered' | 'ambiguous' | 'unavailable' =
      profile.context?.recall?.synthesis === true ? 'skipped' : 'off';
    let answer: string | null = null;
    let citations: string[] = [];
    let recallRequestRef: string | undefined;

    if (profile.context?.recall?.synthesis === true && found.selected.length > 0) {
      const baseFormatted = formatRecallEvidence(found.selected, found.phrase, undefined, found.next);
      const conv = ctx.host.getConversation(cid)!;
      const resolvedSynth = resolveExecutionBindingOrThrow({
        surface,
        policy: ctx.host.bindingFallback ?? DEFAULT_BINDING_FALLBACK,
        sessionId: ctx.host.sessionId,
        conversationId: cid,
        profileId: conv.profileKey,
        currentBinding: conv.activeBinding,
      });
      const binding = resolvedSynth.catalogBinding;
      const maxOut = Math.min(512, effectiveMaxOutputTokens(binding.entry, 512, binding.provider));
      const synthMessages = buildRecallSynthesisMessages(args.query, found.selected, found.phrase, {
        model: binding.model,
        maxOutputTokens: maxOut,
        contextTokens: binding.entry.contextTokens,
        protocol: binding.provider.type,
      });
      if (synthMessages !== null) {
        const bindingHash = modelBindingHash(binding.model, binding.provider, binding.entry);
        const { budget, rawEstimatedInputTokens } = computeBudgetWithRaw({
          entry: binding.entry,
          protocol: binding.provider.type,
          maxOutputTokens: maxOut,
          headroomOverride: profile.context?.headroomTokens,
          messages: synthMessages,
          activeModelKey: binding.model,
          activeModelBindingHash: bindingHash,
        });
        if (budget.remainingInputTokens >= 0) {
        const reqRef = newRef();
        const synthReq: FrozenRequest = {
          requestRef: reqRef,
          purpose: 'recall',
          owner: { conversationId: cid, branchId: conv.activeBranchId, turnId, submissionId: requestId },
          model: binding.model,
          wireModel: binding.entry.wireModelId ?? binding.entry.id,
          providerId: binding.provider.id,
          modelBindingHash: bindingHash,
          estimatedInputTokens: rawEstimatedInputTokens,
          maxOutputTokens: maxOut,
          messages: synthMessages,
          budget,
          createdAt: now(),
        };
        const retryPolicy = resolveModelRetryPolicy(profile.limits.modelRetry ?? ctx.host.modelRetry);
        const streamIdleTimeoutMs = profile.limits.streamIdleTimeoutMs;
        let attemptNumber = 1;
        while (true) {
          const pending = pendingAttempt(attemptNumber);
          let inFlightPending = false;
          try {
            await ctx.host.runWithCommitLock(async () => {
              const liveConv = ctx.host.getConversation(cid);
              if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
                throw new ServiceError('conversation-closed', 409, { conversationId: cid });
              }
              if (attemptNumber === 1) {
                ctx.host.commitChanges([
                  { id: `request:${reqRef}`, value: synthReq },
                  { id: `attempt:${reqRef}:1`, value: pending },
                ]);
              } else {
                ctx.host.commitChanges([
                  { id: `attempt:${reqRef}:${attemptNumber}`, value: pending },
                ]);
              }
            });
            inFlightPending = true;
            const secret = await ctx.host.resolveSecret(binding.provider);
            const res = await runAttempt(ctx.host.protocol, binding.provider, synthReq, secret, {
              signal,
              streamIdleTimeoutMs,
              outbound: providerRequest,
            });
            let closedBeforeCommit = false;
            await ctx.host.runWithCommitLock(async () => {
              const liveConv = ctx.host.getConversation(cid);
              if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
                closedBeforeCommit = true;
                return;
              }
              ctx.host.commitChanges([
                { id: `attempt:${reqRef}:${attemptNumber}`, value: succeededAttempt(res, pending.startedAt, attemptNumber) },
              ]);
            });
            inFlightPending = false;
            if (closedBeforeCommit) {
              synthesisStatus = 'unavailable';
              break;
            }
            recallRequestRef = reqRef;
            const allowedRefs = new Set(baseFormatted.result.evidence.map(e => e.ref));
            const validated = validateSynthesisResult(res, allowedRefs);
            if (validated !== null) {
              synthesisStatus = validated.status;
              answer = validated.answer;
              citations = [...validated.citations];
            } else {
              synthesisStatus = 'unavailable';
            }
            break;
          } catch (err) {
            let failedCommitSeq = 0;
            if (inFlightPending) {
              const code = err instanceof AttemptAborted
                ? (err.reason === 'deadline' ? 'deadline' : 'cancelled')
                : err instanceof ModelError || err instanceof ServiceError
                  ? err.code
                  : 'model-failed';
              let closedBeforeCommit = false;
              try {
                await ctx.host.runWithCommitLock(async () => {
                  const liveConv = ctx.host.getConversation(cid);
                  if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
                    closedBeforeCommit = true;
                    return;
                  }
                  failedCommitSeq = ctx.host.commitChanges([
                    {
                      id: `attempt:${reqRef}:${attemptNumber}`,
                      value: failedAttempt(code, pending.startedAt, err, attemptNumber),
                    },
                  ]);
                });
              } catch {
                // Best-effort failed attempt persistence when session is closing.
                synthesisStatus = 'unavailable';
                break;
              }
              inFlightPending = false;
              if (closedBeforeCommit) {
                synthesisStatus = 'unavailable';
                break;
              }
            }
            const liveConvBeforePolicy = ctx.host.getConversation(cid);
            if (
              err instanceof ModelError
              && !signal.aborted
              && !ctx.host.isClosing(cid)
              && liveConvBeforePolicy !== undefined
              && liveConvBeforePolicy.lifecycle !== 'closed'
            ) {
              // Evaluate `modelErrorPolicy` strictly OUTSIDE `commitMutex` (invalid policy degrades to `'unavailable'`).
              const policyOutcome = evaluateModelErrorPolicy({
                policy: ctx.host.modelErrorPolicy ?? DEFAULT_MODEL_ERROR_POLICY,
                sessionId: ctx.host.sessionId,
                conversationId: cid,
                // `turnId` MUST be omitted for `purpose === 'recall'` even though `synthReq.owner.turnId` is set.
                profileId: conv.profileKey,
                purpose: 'recall',
                requestRef: reqRef,
                model: binding.model,
                providerId: binding.provider.id,
                protocol: binding.provider.type ?? 'chat-completions',
                attemptNumber,
                retryPolicy,
                hadDelta: false,
                overflowCompacted: false,
                compactionConfigured: false,
                hasModelCallBudget: true,
                error: err,
              });
              const liveConvAfterPolicy = ctx.host.getConversation(cid);
              if (
                policyOutcome.action === 'retry'
                && !signal.aborted
                && !ctx.host.isClosing(cid)
                && liveConvAfterPolicy !== undefined
                && liveConvAfterPolicy.lifecycle !== 'closed'
              ) {
                const delayMs = policyOutcome.delayMs;
                ctx.host.onAttemptRetry?.(
                  buildAttemptRetryEvent({
                    commitSeq: failedCommitSeq,
                    conversationId: cid,
                    // `turnId` MUST be omitted for `purpose === 'recall'` even though `synthReq.owner.turnId` is set.
                    requestRef: reqRef,
                    purpose: 'recall',
                    model: binding.model,
                    failedAttempt: attemptNumber,
                    maxAttempts: retryPolicy.maxAttempts,
                    delayMs,
                    code: err.code,
                    hadDelta: false,
                    rawDetails: err.details,
                  }),
                );
                const sleepOutcome = await sleepRetryBackoff(delayMs, [signal]);
                if (sleepOutcome === 'aborted' || signal.aborted) {
                  synthesisStatus = 'unavailable';
                  break;
                }
                attemptNumber += 1;
                continue;
              }
            }
            synthesisStatus = 'unavailable';
            break;
          }
        }
        } else {
          synthesisStatus = 'unavailable';
        }
      }
    }

    const formatted = formatRecallEvidence(
      found.selected,
      found.phrase,
      undefined,
      found.next,
      synthesisStatus,
      answer,
      citations,
    );
    return {
      content: formatted.content,
      evidence: { value: formatted.result },
      recallRequestRef,
    };
  }

  if (role === 'task-board') {
    const args = parseTaskBoardArguments(rawParsed);
    if (args.action === 'update') {
      if (args.conversationId !== undefined && args.conversationId !== cid) {
        throw new ServiceError('board-access-denied', 403, { conversationId: args.conversationId });
      }
      const boardCfg = profile.taskBoard;
      if (boardCfg === undefined) {
        throw new ServiceError('invalid-arguments', 400, { reason: 'task-board-disabled' });
      }
      const updated = await ctx.host.runWithCommitLock(async () => {
        const conv = ctx.host.getConversation(cid);
        if (conv === undefined || conv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
          throw new ServiceError('conversation-closed', 409, { conversationId: cid });
        }
        const existing = loadTaskBoard(ctx.host.records, cid);
        const stamp = now();
        const msgIndex = Math.max(0, conv.messageCount - 1);
        const predictedSeq = ctx.host.currentSeq() + 1;
        const nextBoard = applyTaskBoardUpdate({
          conversationId: cid,
          existing,
          rawItems: args.items,
          maxItems: boardCfg.maxItems,
          step: ctx.quotaTracker.snapshot().steps,
          commitSeq: predictedSeq,
          msgIndex,
          updatedAt: stamp,
        });
        ctx.host.commitChanges([taskBoardChange(nextBoard)]);
        return nextBoard;
      });
      const value = {
        conversationId: cid,
        rev: updated.rev,
        activeHeadline: updated.activeHeadline,
        summary: updated.summary,
        items: updated.items,
      };
      return { content: JSON.stringify(value), evidence: { value } };
    }

    const targetId = args.conversationId ?? cid;
    const targetConv = ctx.host.getConversation(targetId);
    if (targetConv === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: targetId });
    }
    const allowed = canReadConversationTaskBoard({
      callerId: cid,
      targetId,
      callerProfile: profile,
      targetProfile: surface.profiles.get(targetConv.profileKey),
      isDescendant: (anc, tgt) => ctx.host.isDescendant(anc, tgt),
    });
    if (!allowed) {
      throw new ServiceError('board-access-denied', 403, { conversationId: targetId });
    }
    const board = loadTaskBoard(ctx.host.records, targetId);
    const value = board === null
      ? {
          conversationId: targetId,
          rev: 0,
          activeHeadline: null,
          summary: emptyTaskBoardSummary(0),
          items: [],
        }
      : {
          conversationId: targetId,
          rev: board.rev,
          activeHeadline: board.activeHeadline,
          summary: board.summary,
          items: board.items,
        };
    return { content: JSON.stringify(value), evidence: { value } };
  }

  if (role === 'background-task') {
    const tasks = ctx.host.backgroundTasks;
    const args = parseBackgroundArguments(rawParsed, Math.max(1, tasks.maxTasks()));
    if (args.action === 'list') {
      const list = tasks.list().filter(t => t.origin.conversationKey === cid || t.retention === 'session');
      const value = {
        tasks: list.map(t => ({
          taskId: t.origin.taskId,
          toolName: t.origin.toolName,
          status: t.status,
          retention: t.retention,
          ...(t.progress === undefined ? {} : { progress: t.progress }),
          ...(t.errorCode === undefined ? {} : { errorCode: t.errorCode }),
        })),
      };
      return { content: JSON.stringify(value), evidence: { value } };
    }
    if (args.action === 'cancel') {
      const view = tasks.get(args.taskId);
      if (view === undefined) throw new ServiceError('background-task-not-found', 404);
      tasks.cancel(args.taskId);
      const value = { taskId: args.taskId, status: tasks.get(args.taskId)?.status ?? 'cancelled' };
      return { content: JSON.stringify(value), evidence: { value } };
    }
    if (args.action === 'detach') {
      const view = tasks.get(args.taskId);
      if (view === undefined) throw new ServiceError('background-task-not-found', 404);
      if (!view.origin.allowDetach) throw new ServiceError('background-detach-not-allowed', 403);
      tasks.detach(args.taskId);
      const value = { taskId: args.taskId, retention: tasks.get(args.taskId)?.retention ?? 'session' };
      return { content: JSON.stringify(value), evidence: { value } };
    }
    if (args.action === 'status') {
      const view = tasks.get(args.taskId);
      if (view === undefined) throw new ServiceError('background-task-not-found', 404);
      const val = {
        taskId: args.taskId,
        status: view.status,
        ...(view.progress === undefined ? {} : { progress: view.progress }),
        ...(view.result === undefined ? {} : { result: view.result }),
        ...(view.errorCode === undefined ? {} : { errorCode: view.errorCode }),
      };
      if (view.result?.state === 'available') tasks.consume(args.taskId);
      tasks.markNotified(args.taskId);
      return { content: JSON.stringify(val), evidence: { value: val } };
    }
    const waitOutcome = await runBackgroundWait(args, {
      tasks,
      signal,
      resolveTargets: () => args.taskIds.map(taskId => {
        const view = tasks.get(taskId);
        if (view === undefined) throw new ServiceError('background-task-not-found', 404);
        return { taskId, target: { view, originRef: view.origin.taskId } };
      }),
      onBoundary: wake => ctx.onBoundary(wake),
      hasBoundary: () => ctx.hasInterruptiveBoundary(),
    });
    waitOutcome.commit?.();
    const content = waitOutcome.format ? waitOutcome.format(waitOutcome.value) : JSON.stringify(waitOutcome.value);
    return { content, evidence: { value: waitOutcome.value } };
  }

  throw new ServiceError('internal-error', 500);
}
