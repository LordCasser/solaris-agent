/** Tool batch execution: BatchAdmit, 5-lane scheduling, Point 1 & 2 atomic pre-dispatch re-checks, ApprovalGate slot release, and PairReceipts. */
import { DEFAULT_BINDING_FALLBACK, resolveBindingWithFallback } from '../../surface/bindingFallback.js';
import { DEFAULT_APPROVAL_TIMEOUT_MS, resolveToolOutputLimit } from '../../definitions/profile.js';
import {
  DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS,
  DEFAULT_TOOL_MAX_LIFETIME_MS,
  type ToolContext,
  type ToolDefinition,
} from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ContentBlock } from '../../llm/types.js';
import {
  conversationChange,
  messageChange,
  type ConversationRecord,
  type StoredMessage,
  type StoredToolCallEntry,
} from '../../records/conversation.js';
import {
  delegationChange,
  isOpenDelegationStatus,
  loadDelegationsForTurn,
} from '../../records/delegation.js';
import type { Change } from '../../storage/journal.js';
import { runDetachedFromCommitLock } from '../../surface/concurrency.js';
import { raceWithAbort } from '../../util/async.js';
import { clone, isJsonObject } from '../../util/json.js';
import { now } from '../../util/time.js';
import type { AssembledCapabilities } from '../context/selection.js';
import {
  ASK_USER_TOOL_NAME,
  approvalDeniedReceipt,
  approvalTimeoutReceipt,
  evaluateToolApproval,
  type InteractionChannelImpl,
} from '../interaction.js';
import { nextScheduleTerminalOrder, type SchedulingTurn } from '../scheduler/schedulingTurn.js';
import type { ScheduledCall } from '../scheduler/turnScheduler.js';
import {
  inspectRawArguments,
  oversizedPrepared,
  oversizedRaw,
  referenceArguments,
  referencePrepared,
  selectMessageToolArguments,
} from '../tools/arguments.js';
import { storeEvidence } from '../tools/evidence.js';
import { boundedErrorReceiptAndRecord, errorContent, projectedToolReceipt } from '../tools/projection.js';
import { callChange, callReplayForDefinition, newCallRef, parseCall, type CallRecord } from '../tools/records.js';
import { argumentViolation, type Schema } from '../tools/schema.js';
import { SUBMIT_TURN_OUTPUT_NAME } from '../tools/submitTurnOutput.js';
import { recheckDomainToolBeforeDispatch } from './boundary.js';
import {
  admitAskUser,
  admitConversationTool,
  admitSubmitTurnOutput,
  admitSystemBuiltin,
  type BuiltinAdmissionEnv,
} from './builtins.js';
import { createToolWatchdog } from './quotas.js';
import {
  type BatchEntry,
  type BatchTerminalEntry,
  type CallTerminalUpdate,
  type DriverExecutionContext,
} from './types.js';

/** BatchAdmit -> Coalescing / SuspendedWait -> PairReceipts across all 5 scheduling lanes. */
export async function executeToolBatch(
  ctx: DriverExecutionContext,
  params: {
    readonly turnId: string;
    readonly requestId: string;
    readonly responseRef: string;
    readonly assistantModel: string;
    readonly assistantModelBindingHash?: string;
    readonly assistantText: string;
    readonly assistantBlocks: ContentBlock[];
    readonly toolCalls: readonly { id: string; name: string; arguments: string }[];
    readonly capabilities: AssembledCapabilities;
    readonly toolFingerprints?: Readonly<Record<string, string>>;
    readonly schedulingTurn: SchedulingTurn;
    readonly schedulingEnabled: boolean;
    readonly signal: AbortSignal;
  },
): Promise<void> {
  const {
    turnId,
    requestId,
    responseRef,
    assistantModel,
    assistantModelBindingHash,
    assistantText,
    assistantBlocks,
    toolCalls,
    capabilities,
    toolFingerprints,
    schedulingTurn,
    schedulingEnabled,
    signal,
  } = params;
  const cid = ctx.host.conversationId;
  const batchSurface = ctx.effectiveTurnSurface();
  const batchProfile = ctx.activeProfile(batchSurface);
  const initialConv = ctx.host.getConversation(cid);
  const resolvedBatchBinding = initialConv === undefined
    ? undefined
    : resolveBindingWithFallback({
        surface: batchSurface,
        policy: ctx.host.bindingFallback ?? DEFAULT_BINDING_FALLBACK,
        phase: 'execution',
        sessionId: ctx.host.sessionId,
        conversationId: cid,
        profileId: initialConv.profileKey,
        currentBinding: initialConv.activeBinding,
      });
  const activeContextTokens =
    resolvedBatchBinding !== undefined && (resolvedBatchBinding.kind === 'valid' || resolvedBatchBinding.kind === 'fallback')
      ? resolvedBatchBinding.catalogBinding.entry.contextTokens
      : batchSurface.modelCatalog.get(initialConv?.activeBinding.model ?? batchProfile.models.default)?.entry.contextTokens;
  const effectiveOutputLimit = resolveToolOutputLimit(activeContextTokens, batchProfile.context, toolCalls.length);

  ctx.phaseValue = 'BatchAdmit';
  const batchAbort = new AbortController();
  ctx.batchToolsAbort = batchAbort;
  const effectiveBatchSignal = AbortSignal.any([signal, batchAbort.signal]);
  try {
    ctx.quotaTracker.recordToolCalls(toolCalls.length, batchProfile.limits);

    const batchEntries: BatchEntry[] = toolCalls.map(tc => {
      const isOversized = oversizedRaw(tc.arguments);
      const persistedRawArguments = isOversized
        ? JSON.stringify({ _oversizedBytes: Buffer.byteLength(tc.arguments, 'utf8') })
        : referenceArguments(tc.arguments, ctx.host.artifactsDir);
      const expectedFingerprint = toolFingerprints?.[tc.name];
      return {
        callRef: newCallRef(),
        callId: tc.id,
        name: tc.name,
        rawArguments: tc.arguments,
        persistedRawArguments,
        isOversized,
        def: capabilities.tools.get(tc.name),
        ...(expectedFingerprint === undefined ? {} : { expectedFingerprint }),
      };
    });

    let abortedBeforeAdmit = false;
    await ctx.host.runWithCommitLock(async () => {
      const conv = ctx.host.getConversation(cid);
      if (conv === undefined || conv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
        abortedBeforeAdmit = true;
        return;
      }
      const stamp = now();
      const nextConv: ConversationRecord = { ...conv, messageCount: conv.messageCount + 1 };
      const callChanges: Change[] = batchEntries.map(entry =>
        callChange({
          callRef: entry.callRef,
          callId: entry.callId,
          conversationId: cid,
          name: entry.name,
          rawArguments: entry.persistedRawArguments,
          prepared: null,
          status: 'running',
          dispatchStarted: false,
          replay: callReplayForDefinition(entry.def),
          ...(entry.expectedFingerprint === undefined ? {} : { toolFingerprint: entry.expectedFingerprint }),
          turnId,
          requestId,
          ...(schedulingEnabled
            ? { schedule: { batchRef: responseRef, callId: entry.callId } }
            : {}),
        }),
      );
      const shellCalls: StoredToolCallEntry[] = batchEntries.map(e => ({
        callRef: e.callRef,
        id: e.callId,
        name: e.name,
        arguments: '',
      }));
      // Measure actual physical Commit 1 / BatchAdmit row overhead (assistant `content`/`blocks` are stripped by `encodeResponses`).
      const physicalShellMsg = {
        index: conv.messageCount,
        role: 'assistant' as const,
        model: assistantModel,
        ...(assistantModelBindingHash === undefined ? {} : { modelBindingHash: assistantModelBindingHash }),
        responseRef,
        toolCalls: shellCalls,
        turnId,
        requestId,
        createdAt: stamp,
      };
      const fixedCommitOverhead =
        Buffer.byteLength(
          JSON.stringify({
            version: 1,
            seq: ctx.host.currentSeq() + 1,
            changes: [
              { id: `conv:${cid}:msg:${conv.messageCount}`, value: physicalShellMsg },
              conversationChange(nextConv),
              ...callChanges,
            ],
          }),
          'utf8',
        ) + 1;
      const selectedArgs = selectMessageToolArguments(
        batchEntries.map(e => {
          const inspected = inspectRawArguments(e.persistedRawArguments);
          return {
            rawArguments: e.rawArguments,
            isOversized: e.isOversized,
            ...(inspected.kind === 'offloaded' ? { artifactRef: inspected.argumentsArtifactRef } : {}),
          };
        }),
        fixedCommitOverhead,
      );
      const storedCalls: StoredToolCallEntry[] = batchEntries.map((e, idx) => ({
        callRef: e.callRef,
        id: e.callId,
        name: e.name,
        arguments: selectedArgs[idx]!,
      }));
      const assistantMsg: StoredMessage = {
        index: conv.messageCount,
        role: 'assistant',
        content: assistantText,
        model: assistantModel,
        ...(assistantModelBindingHash === undefined ? {} : { modelBindingHash: assistantModelBindingHash }),
        blocks: assistantBlocks,
        responseRef,
        toolCalls: storedCalls,
        turnId,
        requestId,
        createdAt: stamp,
      };
      const changes: Change[] = [
        messageChange(cid, assistantMsg),
        conversationChange(nextConv),
        ...callChanges,
      ];
      ctx.host.commitChanges(changes);
      ctx.host.adoptConversation(nextConv);
    });
    if (abortedBeforeAdmit) return;

    const batchTerminal = new Map<string, BatchTerminalEntry>();
    const nonAckRefs = new Set<string>();
    const allCallPromises: Promise<void>[] = [];
    const scheduledBatch: ScheduledCall[] = [];
    const serialSet = new Set(capabilities.serialTools);

    const commitCallTerminal = async (entry: BatchEntry, update: CallTerminalUpdate): Promise<void> => {
      await ctx.host.runWithCommitLock(async () => {
        const liveConv = ctx.host.getConversation(cid);
        if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) return;
        const existingRaw = ctx.host.records.get(`call:${entry.callRef}`);
        const existing = isJsonObject(existingRaw) ? parseCall(entry.callRef, existingRaw) : undefined;
        const order = schedulingEnabled ? nextScheduleTerminalOrder(ctx.host.records, turnId) : undefined;
        const fp = existing?.toolFingerprint ?? entry.expectedFingerprint;
        const replay = existing?.replay ?? callReplayForDefinition(entry.def);
        const nextRecord: CallRecord = {
          callRef: entry.callRef,
          callId: existing?.callId ?? entry.callId,
          conversationId: cid,
          name: entry.name,
          rawArguments: entry.persistedRawArguments,
          prepared: update.prepared !== undefined
            ? referencePrepared(update.prepared, ctx.host.artifactsDir)
            : (existing?.prepared ?? null),
          status: update.status,
          dispatchStarted: update.dispatchStarted !== undefined ? update.dispatchStarted : existing?.dispatchStarted,
          replay,
          ...(update.effectUncertain === true ? { effectUncertain: true } : {}),
          ...(fp === undefined ? {} : { toolFingerprint: fp }),
          turnId,
          requestId,
          ...(update.evidence === undefined ? {} : { evidence: update.evidence }),
          ...(update.continuation === undefined ? {} : { continuation: update.continuation }),
          ...(update.error === undefined ? {} : { error: update.error }),
          ...(update.discovery === undefined ? {} : { discovery: update.discovery }),
          ...(update.producerCallRef === undefined ? {} : { producerCallRef: update.producerCallRef }),
          ...(update.interactionId === undefined
            ? (existing?.interactionId === undefined ? {} : { interactionId: existing.interactionId })
            : { interactionId: update.interactionId }),
          receiptContent: update.content,
          ...(update.parts === undefined ? {} : { receiptParts: update.parts }),
          receiptIsError: update.isError,
          ...(schedulingEnabled
            ? {
                schedule: {
                  ...(existing?.schedule ?? { batchRef: responseRef, callId: entry.callId }),
                  ...(order === undefined ? {} : { terminalOrder: order }),
                },
              }
            : {}),
        };
        ctx.host.commitChanges([callChange(nextRecord)]);
      });
      batchTerminal.set(entry.callRef, {
        content: update.content,
        isError: update.isError,
        ...(update.parts === undefined ? {} : { parts: update.parts }),
      });
      ctx.activeToolCallRefs.delete(entry.callRef);
      schedulingTurn.notify();
    };

    const failCallImmediately = (
      entry: BatchEntry,
      code: string,
      message: string,
      details?: Record<string, unknown>,
    ): void => {
      const bounded = boundedErrorReceiptAndRecord(code, message, details);
      const p = commitCallTerminal(entry, {
        status: 'failed',
        content: bounded.content,
        isError: true,
        error: bounded.error,
        dispatchStarted: false,
      });
      allCallPromises.push(p);
    };

    const makeCancelQueued = (
      entry: BatchEntry,
      prepared: unknown,
      resolve: () => void,
      cleanup?: () => void,
    ): (() => void) => () => {
      cleanup?.();
      void runDetachedFromCommitLock(() =>
        commitCallTerminal(entry, {
          status: 'not-executed',
          content: errorContent('cancelled', 'Queued tool call was cancelled.'),
          isError: true,
          error: { code: 'cancelled' },
          prepared,
          dispatchStarted: false,
        }),
      ).finally(() => {
        nonAckRefs.delete(entry.callRef);
        resolve();
      });
    };

    // Lane 5 (`submit_turn_output`) batch exclusivity rule.
    const hasSubmitOutput = batchEntries.some(e => e.name === SUBMIT_TURN_OUTPUT_NAME);
    if (hasSubmitOutput && batchEntries.length > 1) {
      for (const entry of batchEntries) {
        if (entry.name === SUBMIT_TURN_OUTPUT_NAME) {
          failCallImmediately(
            entry,
            'invalid-tool-batch',
            'submit_turn_output must be called alone in its own tool batch without sibling tool calls.',
          );
        } else {
          failCallImmediately(
            entry,
            'invalid-tool-batch',
            'Cannot mix sibling tool calls with submit_turn_output in the same batch.',
          );
        }
      }
      await Promise.all(allCallPromises);
      await commitBatchReceipts(ctx, cid, turnId, requestId, batchEntries, batchTerminal, schedulingEnabled);
      return;
    }

    const recallBatchCount = batchEntries.filter(e => e.def?.system === 'recall' || e.name === 'recall_context').length;
    const builtinEnv: BuiltinAdmissionEnv = {
      ctx,
      cid,
      turnId,
      requestId,
      responseRef,
      batchProfile,
      batchSize: batchEntries.length,
      recallBatchCount,
      capabilities,
      schedulingTurn,
      schedulingEnabled,
      batchAbort,
      nonAckRefs,
      allCallPromises,
      scheduledBatch,
      commitCallTerminal,
      failCallImmediately,
      makeCancelQueued,
    };

    // Build ScheduledCall entries for every call in the batch, performing synchronous BatchAdmit checks.
    for (const entry of batchEntries) {
      if (entry.isOversized) {
        failCallImmediately(entry, 'tool-arguments-too-large', 'Tool arguments exceed the 1 MiB byte bound.');
        continue;
      }
      if (entry.def === undefined) {
        failCallImmediately(entry, 'unknown-tool', `Tool "${entry.name}" is not available on this conversation.`);
        continue;
      }
      const def = entry.def;

      if (def.system === 'submit-output') {
        admitSubmitTurnOutput(builtinEnv, entry);
        continue;
      }

      let rawParsed: unknown;
      try {
        rawParsed = JSON.parse(entry.rawArguments);
      } catch {
        failCallImmediately(entry, 'invalid-arguments', 'Tool arguments must be valid JSON.');
        continue;
      }

      if (def.system === 'ask-user' || entry.name === ASK_USER_TOOL_NAME) {
        admitAskUser(builtinEnv, entry, rawParsed);
        continue;
      }
      if (def.system === 'conversation') {
        admitConversationTool(builtinEnv, entry, rawParsed);
        continue;
      }
      if (def.system !== undefined) {
        admitSystemBuiltin(builtinEnv, entry, def.system, rawParsed);
        continue;
      }

      // Domain tools (Lane 3 ConcurrentPool or Lane 4 ExclusiveSerial)
      const violation = argumentViolation(def.parameters as Schema, rawParsed, 'arguments', '$');
      if (violation !== null) {
        failCallImmediately(entry, 'invalid-arguments', `${violation.field}: ${violation.message}`);
        continue;
      }

      const mode: ScheduledCall['mode'] = serialSet.has(def.name) ? 'serial' : 'parallel';
      const effectiveApprovalPolicy = def.approvalPolicy ?? batchProfile.humanInteraction?.approvalPolicy;
      if (effectiveApprovalPolicy !== undefined && effectiveApprovalPolicy !== 'never') {
        nonAckRefs.add(entry.callRef);
      }
      const { promise, resolve } = Promise.withResolvers<void>();
      allCallPromises.push(promise);

      const runDomainBody = async (
        callSignal: AbortSignal,
        preparedArgs: unknown,
        persistedPrepared: unknown,
        releasePendingLease?: () => void,
      ): Promise<void> => {
        if (callSignal.aborted) {
          releasePendingLease?.();
          await commitCallTerminal(entry, {
            status: 'not-executed',
            content: errorContent('cancelled', 'Tool call cancelled before execution started.'),
            isError: true,
            error: { code: 'cancelled' },
            prepared: preparedArgs,
            dispatchStarted: false,
          });
          return;
        }

        // Point 2 atomic pre-dispatch re-check + lease acquisition INSIDE commitMutex right before writing `dispatchStarted: true`!
        let liveDef: ToolDefinition | undefined;
        let conv: ConversationRecord | undefined;
        const execLeaseBox: { release: (() => void) | null } = { release: null };
        let blockedResult: { code: 'tool-disabled' | 'tool-changed' | 'cancelled'; message: string } | null = null;

        await ctx.host.runWithCommitLock(async () => {
          conv = ctx.host.getConversation(cid);
          if (conv === undefined || conv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
            blockedResult = { code: 'cancelled', message: 'Conversation closed.' };
            return;
          }
          if (callSignal.aborted) {
            blockedResult = { code: 'cancelled', message: 'Tool call cancelled before execution started.' };
          } else {
            const checked = recheckDomainToolBeforeDispatch(ctx, conv, entry.name, entry.expectedFingerprint);
            if (!checked.ok) {
              blockedResult = { code: checked.code, message: checked.message };
            } else {
              liveDef = checked.def;
              execLeaseBox.release = ctx.host.acquireToolLease(liveDef);
            }
          }

          const existingRaw = ctx.host.records.get(`call:${entry.callRef}`);
          const existing = isJsonObject(existingRaw) ? parseCall(entry.callRef, existingRaw) : undefined;
          const fp = existing?.toolFingerprint ?? entry.expectedFingerprint;

          if (blockedResult !== null) {
            const content = errorContent(blockedResult.code, blockedResult.message);
            const order = schedulingEnabled ? nextScheduleTerminalOrder(ctx.host.records, turnId) : undefined;
            const blockedRecord: CallRecord = {
              ...(existing ?? {
                callRef: entry.callRef,
                callId: entry.callId,
                conversationId: cid,
                name: entry.name,
                rawArguments: entry.persistedRawArguments,
                prepared: persistedPrepared,
                status: 'running' as const,
                turnId,
                requestId,
              }),
              callId: existing?.callId ?? entry.callId,
              prepared: persistedPrepared,
              status: 'not-executed',
              dispatchStarted: false,
              replay: existing?.replay ?? callReplayForDefinition(entry.def),
              ...(fp === undefined ? {} : { toolFingerprint: fp }),
              error: { code: blockedResult.code, message: blockedResult.message },
              receiptContent: content,
              receiptIsError: true,
              ...(schedulingEnabled
                ? {
                    schedule: {
                      ...(existing?.schedule ?? { batchRef: responseRef, callId: entry.callId }),
                      ...(order === undefined ? {} : { terminalOrder: order }),
                    },
                  }
                : {}),
            };
            ctx.host.commitChanges([callChange(blockedRecord)]);
            batchTerminal.set(entry.callRef, { content, isError: true });
            return;
          }

          const startedReplay = callReplayForDefinition(liveDef);
          const started: CallRecord = {
            ...(existing ?? {
              callRef: entry.callRef,
              callId: entry.callId,
              conversationId: cid,
              name: entry.name,
              rawArguments: entry.persistedRawArguments,
              prepared: persistedPrepared,
              status: 'running' as const,
              turnId,
              requestId,
            }),
            callId: existing?.callId ?? entry.callId,
            prepared: persistedPrepared,
            dispatchStarted: true,
            replay: startedReplay,
            ...(fp === undefined ? {} : { toolFingerprint: fp }),
          };
          ctx.host.commitChanges([callChange(started)]);
        });

        releasePendingLease?.();

        if (blockedResult !== null || liveDef === undefined || conv === undefined) {
          ctx.activeToolCallRefs.delete(entry.callRef);
          schedulingTurn.notify();
          return;
        }

        const execDef = liveDef;
        const execReplay = callReplayForDefinition(execDef);
        const execConv = conv;
        ctx.activeToolCallRefs.add(entry.callRef);

        const convMeta = ctx.frozenConversationMetadata(execConv);
        if (execDef.background !== undefined) {
          const fgMs = execDef.background.foregroundTimeoutMs ?? DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS;
          const lifeMs = execDef.background.maxLifetimeMs ?? DEFAULT_TOOL_MAX_LIFETIME_MS;
          const startedBg = ctx.host.backgroundTasks.start(
            {
              taskId: entry.callRef,
              branchId: execConv.activeBranchId,
              conversationKey: cid,
              turnId,
              requestId,
              toolName: execDef.name,
              allowDetach: execDef.background.allowDetach === true && batchProfile.background?.allowDetach !== false,
            },
            {
              foregroundTimeoutMs: fgMs,
              maxLifetimeMs: lifeMs,
              toModel: execDef.toModel,
              ...(execDef.background.kind === undefined ? {} : { kind: execDef.background.kind }),
            },
            callSignal,
            bgCtx => {
              const toolCtx: ToolContext = {
                sessionId: ctx.host.sessionId,
                conversationId: cid,
                parentConversationId: execConv.parentId,
                depth: execConv.depth,
                profileKey: execConv.profileKey,
                turnId,
                callId: entry.callId,
                callRef: entry.callRef,
                name: execDef.name,
                signal: bgCtx.signal,
                ...(convMeta === undefined ? {} : { conversationMetadata: convMeta }),
                expiresAt: bgCtx.expiresAt,
                reportProgress: ctx.makeProgressReporter(turnId, entry.callRef, execDef.name, bgCtx.reportProgress),
                ...(bgCtx.ready === undefined ? {} : { ready: bgCtx.ready }),
              };
              return execDef.execute(clone(preparedArgs), toolCtx);
            },
          );
          if (startedBg === null) {
            execLeaseBox.release?.();
            await commitCallTerminal(entry, {
              status: 'failed',
              content: errorContent('background-capacity', 'Background task capacity reached.'),
              isError: true,
              error: { code: 'background-capacity' },
              prepared: preparedArgs,
              dispatchStarted: true,
            });
            return;
          }
          const releaseBgLease = execLeaseBox.release;
          void startedBg.exited.finally(() => {
            releaseBgLease?.();
          });
          const fg = await startedBg.foreground;
          if (fg.kind === 'finished') {
            if ('failure' in fg.outcome) {
              const err = fg.outcome.failure;
              const code = err instanceof ServiceError ? err.code : 'tool-error';
              const msg = err instanceof Error ? err.message : 'Tool execution failed';
              await commitCallTerminal(entry, {
                status: 'failed',
                content: errorContent(code, msg),
                isError: true,
                error: { code, message: msg },
                prepared: preparedArgs,
                dispatchStarted: true,
              });
            } else {
              const evidence = storeEvidence(fg.outcome.value, ctx.host.artifactsDir);
              const projected = projectedToolReceipt(execDef, evidence, fg.outcome.value, ctx.host.artifactsDir, {
                callRef: entry.callRef,
                sessionId: () => ctx.host.sessionId,
              }, effectiveOutputLimit);
              await commitCallTerminal(entry, {
                status: 'succeeded',
                content: projected.content,
                isError: false,
                parts: projected.parts,
                evidence,
                continuation: projected.continuation,
                prepared: preparedArgs,
                dispatchStarted: true,
              });
            }
            return;
          }
          if (fg.kind === 'handoff') {
            startedBg.publish();
            await commitCallTerminal(entry, {
              status: 'backgrounded',
              content: JSON.stringify({ status: 'backgrounded', taskId: entry.callRef }),
              isError: false,
              prepared: preparedArgs,
              dispatchStarted: true,
            });
            return;
          }
          if (fg.kind === 'ready') {
            startedBg.publish();
            const evidence = storeEvidence(fg.value, ctx.host.artifactsDir);
            const projected = projectedToolReceipt(execDef, evidence, fg.value, ctx.host.artifactsDir, {
              callRef: entry.callRef,
              sessionId: () => ctx.host.sessionId,
            }, effectiveOutputLimit);
            await commitCallTerminal(entry, {
              status: schedulingEnabled ? 'backgrounded' : 'succeeded',
              content: projected.content,
              isError: false,
              parts: projected.parts,
              evidence,
              continuation: projected.continuation,
              prepared: preparedArgs,
              dispatchStarted: true,
            });
            return;
          }
          const isUncertainCancel = fg.reason !== 'timed_out' && execReplay !== 'safe';
          const failCode = fg.reason === 'timed_out'
            ? 'tool-timeout'
            : isUncertainCancel
              ? 'result-unknown'
              : 'cancelled';
          const failMsg = fg.reason === 'timed_out'
            ? `Tool ${fg.reason}`
            : isUncertainCancel
              ? `Tool "${execDef.name}" was cancelled after dispatch started; external effect is uncertain.`
              : `Tool ${fg.reason}`;
          await commitCallTerminal(entry, {
            status: 'failed',
            content: errorContent(failCode, failMsg),
            isError: true,
            error: { code: failCode, message: failMsg, ...(isUncertainCancel ? { effectUncertain: true } : {}) },
            prepared: preparedArgs,
            dispatchStarted: true,
            ...(isUncertainCancel ? { effectUncertain: true } : {}),
          });
          return;
        }

        // Standard domain tool with Tier 2 isolated single-tool watchdog + `heartbeat()`.
        const watchdog = createToolWatchdog(batchProfile.limits.toolExecutionTimeoutMs, callSignal);
        try {
          const toolCtx: ToolContext = {
            sessionId: ctx.host.sessionId,
            conversationId: cid,
            parentConversationId: execConv.parentId,
            depth: execConv.depth,
            profileKey: execConv.profileKey,
            turnId,
            callId: entry.callId,
            callRef: entry.callRef,
            name: execDef.name,
            signal: watchdog.signal,
            ...(convMeta === undefined ? {} : { conversationMetadata: convMeta }),
            heartbeat: () => watchdog.heartbeat(),
            reportProgress: ctx.makeProgressReporter(turnId, entry.callRef, execDef.name),
          };
          const execPromise = Promise.resolve(execDef.execute(clone(preparedArgs), toolCtx));
          const abortedPromise = new Promise<never>((_, reject) => {
            if (watchdog.signal.aborted) {
              reject(watchdog.signal.reason ?? new ServiceError('cancelled'));
              return;
            }
            watchdog.signal.addEventListener('abort', () => {
              reject(watchdog.signal.reason ?? new ServiceError('cancelled'));
            }, { once: true });
          });
          const rawValue = await Promise.race([execPromise, abortedPromise]);
          const evidence = storeEvidence(rawValue, ctx.host.artifactsDir);
          const projected = projectedToolReceipt(execDef, evidence, rawValue, ctx.host.artifactsDir, {
            callRef: entry.callRef,
            sessionId: () => ctx.host.sessionId,
          }, effectiveOutputLimit);
          await commitCallTerminal(entry, {
            status: 'succeeded',
            content: projected.content,
            isError: false,
            parts: projected.parts,
            evidence,
            continuation: projected.continuation,
            prepared: preparedArgs,
            dispatchStarted: true,
          });
        } catch (err) {
          const isUncertainCancel = !watchdog.timedOut() && callSignal.aborted && execReplay !== 'safe';
          const code = watchdog.timedOut()
            ? 'tool-timeout'
            : callSignal.aborted
              ? (isUncertainCancel ? 'result-unknown' : 'cancelled')
              : err instanceof ServiceError
                ? err.code
                : 'tool-error';
          const msg = watchdog.timedOut()
            ? `Tool "${execDef.name}" exceeded toolExecutionTimeoutMs.`
            : isUncertainCancel
              ? `Tool "${execDef.name}" was cancelled after dispatch started; external effect is uncertain.`
              : err instanceof Error && err.message
                ? err.message
                : `Tool "${execDef.name}" failed.`;
          await commitCallTerminal(entry, {
            status: 'failed',
            content: errorContent(code, msg),
            isError: true,
            error: { code, message: msg, ...(isUncertainCancel ? { effectUncertain: true } : {}) },
            prepared: preparedArgs,
            dispatchStarted: true,
            ...(isUncertainCancel ? { effectUncertain: true } : {}),
          });
        } finally {
          watchdog.dispose();
          execLeaseBox.release?.();
        }
      };

      scheduledBatch.push({
        callRef: entry.callRef,
        mode,
        start: async callSignal => {
          const conv = ctx.host.getConversation(cid);
          if (conv === undefined || conv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
            nonAckRefs.delete(entry.callRef);
            resolve();
            return;
          }
          // Point 1 atomic pre-dispatch re-check BEFORE `parse` / `referencePrepared` / `evaluateToolApproval`
          const preApprovalCheck = recheckDomainToolBeforeDispatch(ctx, conv, entry.name, entry.expectedFingerprint);
          if (!preApprovalCheck.ok) {
            nonAckRefs.delete(entry.callRef);
            try {
              await commitCallTerminal(entry, {
                status: 'not-executed',
                content: errorContent(preApprovalCheck.code, preApprovalCheck.message),
                isError: true,
                error: { code: preApprovalCheck.code, message: preApprovalCheck.message },
                dispatchStarted: false,
              });
            } finally {
              resolve();
            }
            return;
          }
          const approvalDef = preApprovalCheck.def;
          let preparedArgs: unknown = rawParsed;
          if (approvalDef.parse !== undefined) {
            try {
              preparedArgs = approvalDef.parse(clone(rawParsed));
            } catch (err) {
              nonAckRefs.delete(entry.callRef);
              const msg = err instanceof Error ? err.message : 'Argument parse failed';
              try {
                await commitCallTerminal(entry, {
                  status: 'failed',
                  content: errorContent('invalid-arguments', msg),
                  isError: true,
                  error: { code: 'invalid-arguments', message: msg },
                  dispatchStarted: false,
                });
              } finally {
                resolve();
              }
              return;
            }
          }
          if (oversizedPrepared(preparedArgs)) {
            nonAckRefs.delete(entry.callRef);
            try {
              await commitCallTerminal(entry, {
                status: 'not-executed',
                content: errorContent('tool-arguments-too-large', 'Prepared tool arguments exceed the 1 MiB byte bound.'),
                isError: true,
                error: { code: 'tool-arguments-too-large' },
                dispatchStarted: false,
              });
            } finally {
              resolve();
            }
            return;
          }
          const persistedPrepared = referencePrepared(preparedArgs, ctx.host.artifactsDir);
          const approvalMeta = ctx.frozenConversationMetadata(conv);
          const approvalOrAborted = await raceWithAbort(
            evaluateToolApproval(
              approvalDef,
              preparedArgs,
              {
                sessionId: ctx.host.sessionId,
                conversationId: cid,
                parentConversationId: conv.parentId,
                depth: conv.depth,
                profileKey: conv.profileKey,
                turnId,
                callId: entry.callId,
                callRef: entry.callRef,
                name: approvalDef.name,
                ...(approvalMeta === undefined ? {} : { conversationMetadata: approvalMeta }),
              },
              batchProfile.humanInteraction?.approvalPolicy,
            ),
            AbortSignal.any([callSignal, effectiveBatchSignal]),
          );
          if (approvalOrAborted === 'aborted') {
            nonAckRefs.delete(entry.callRef);
            try {
              await commitCallTerminal(entry, {
                status: 'not-executed',
                content: errorContent('cancelled', 'Tool approval cancelled.'),
                isError: true,
                error: { code: 'cancelled' },
                prepared: preparedArgs,
                dispatchStarted: false,
              });
            } finally {
              resolve();
            }
            return;
          }
          const approval = approvalOrAborted;

          if (approval.action === 'deny') {
            nonAckRefs.delete(entry.callRef);
            try {
              await commitCallTerminal(entry, {
                status: 'failed',
                content: approvalDeniedReceipt(approval.reason),
                isError: true,
                error: { code: 'approval-denied', message: approval.reason },
                prepared: preparedArgs,
                dispatchStarted: false,
              });
            } finally {
              resolve();
            }
            return;
          }

          if (approval.action === 'require_approval') {
            const timeoutMs = batchProfile.humanInteraction?.approvalTimeoutMs ?? DEFAULT_APPROVAL_TIMEOUT_MS;
            const exitSuspend = ctx.enterSuspendPhase();
            const exitHitl = ctx.quotaTracker.enterHitlWait();
            let pendingCreated: Awaited<ReturnType<InteractionChannelImpl['createPending']>>;
            try {
              pendingCreated = await ctx.host.interactions.createPending({
                conversationId: cid,
                turnId,
                callRef: entry.callRef,
                kind: 'tool_approval',
                payload: {
                  toolName: approvalDef.name,
                  arguments: clone(preparedArgs),
                  summary: approval.summary,
                  ...(approval.metadata === undefined ? {} : { metadata: approval.metadata }),
                },
                timeoutMs,
                timeoutBehavior: 'deny_and_fail',
                buildExtraChanges: interactionId => {
                  const liveConv = ctx.host.getConversation(cid);
                  if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) {
                    throw new ServiceError('conversation-closed', 409, { conversationId: cid });
                  }
                  const rawCall = ctx.host.records.get(`call:${entry.callRef}`);
                  const base: CallRecord = isJsonObject(rawCall)
                    ? parseCall(entry.callRef, rawCall)
                    : {
                        callRef: entry.callRef,
                        callId: entry.callId,
                        conversationId: cid,
                        name: entry.name,
                        rawArguments: entry.persistedRawArguments,
                        prepared: persistedPrepared,
                        status: 'running' as const,
                        ...(entry.expectedFingerprint === undefined ? {} : { toolFingerprint: entry.expectedFingerprint }),
                        turnId,
                        requestId,
                        ...(schedulingEnabled ? { schedule: { batchRef: responseRef, callId: entry.callId } } : {}),
                      };
                  return [
                    callChange({
                      ...base,
                      callId: base.callId ?? entry.callId,
                      prepared: persistedPrepared,
                      interactionId,
                      dispatchStarted: false,
                      replay: base.replay ?? callReplayForDefinition(approvalDef),
                    }),
                  ];
                },
              });
            } catch (err) {
              exitHitl();
              exitSuspend();
              nonAckRefs.delete(entry.callRef);
              if (!(err instanceof ServiceError && (err.code === 'conversation-closed' || err.code === 'session-closed'))) {
                const code = err instanceof ServiceError ? err.code : 'tool-error';
                await commitCallTerminal(entry, {
                  status: 'failed',
                  content: errorContent(code, 'Failed to create tool approval request.'),
                  isError: true,
                  error: { code },
                  prepared: preparedArgs,
                  dispatchStarted: false,
                }).catch(() => undefined);
              }
              resolve();
              return;
            }
            const { record: interaction, settled } = pendingCreated;

            schedulingTurn.scheduler.suspendForApproval(entry.callRef);

            void (async () => {
              let releasePendingLease: (() => void) | null = null;
              const releasePending = (): void => {
                releasePendingLease?.();
                releasePendingLease = null;
              };
              try {
                const outcome = await raceWithAbort(settled, effectiveBatchSignal);
                exitHitl();
                exitSuspend();
                if (ctx.host.sessionSignal.aborted && ctx.pendingCancel === null) {
                  nonAckRefs.delete(entry.callRef);
                  schedulingTurn.scheduler.finishWithoutSlot(entry.callRef);
                  resolve();
                  return;
                }
                if (outcome === 'aborted' || outcome.status === 'cancelled') {
                  nonAckRefs.delete(entry.callRef);
                  await commitCallTerminal(entry, {
                    status: 'failed',
                    content: errorContent('cancelled', 'Tool approval was cancelled.'),
                    isError: true,
                    error: { code: 'cancelled' },
                    interactionId: interaction.interactionId,
                    prepared: preparedArgs,
                    dispatchStarted: false,
                  });
                  schedulingTurn.scheduler.finishWithoutSlot(entry.callRef);
                  resolve();
                  return;
                }
                if (outcome.status === 'expired') {
                  nonAckRefs.delete(entry.callRef);
                  await commitCallTerminal(entry, {
                    status: 'failed',
                    content: approvalTimeoutReceipt(),
                    isError: true,
                    error: { code: 'approval-timed-out' },
                    interactionId: interaction.interactionId,
                    prepared: preparedArgs,
                    dispatchStarted: false,
                  });
                  schedulingTurn.scheduler.finishWithoutSlot(entry.callRef);
                  resolve();
                  return;
                }
                const approved = outcome.resolution?.approved === true;
                if (!approved) {
                  nonAckRefs.delete(entry.callRef);
                  const reason = typeof outcome.resolution?.reason === 'string' ? outcome.resolution.reason : undefined;
                  await commitCallTerminal(entry, {
                    status: 'failed',
                    content: approvalDeniedReceipt(reason),
                    isError: true,
                    error: { code: 'approval-denied', ...(reason === undefined ? {} : { message: reason }) },
                    interactionId: interaction.interactionId,
                    prepared: preparedArgs,
                    dispatchStarted: false,
                  });
                  schedulingTurn.scheduler.finishWithoutSlot(entry.callRef);
                  resolve();
                  return;
                }

                const liveConvAfterApproval = ctx.host.getConversation(cid);
                if (
                  liveConvAfterApproval === undefined
                  || liveConvAfterApproval.lifecycle === 'closed'
                  || ctx.host.isClosing(cid)
                ) {
                  nonAckRefs.delete(entry.callRef);
                  schedulingTurn.scheduler.finishWithoutSlot(entry.callRef);
                  resolve();
                  return;
                }

                const currentLiveDef = ctx.effectiveTurnSurface().allTools.get(entry.name);
                if (currentLiveDef !== undefined) {
                  releasePendingLease = ctx.host.acquireToolLease(currentLiveDef);
                }
                nonAckRefs.delete(entry.callRef);
                schedulingTurn.notify();
                const resumed = schedulingTurn.scheduler.resumeApproved(entry.callRef, async approvedSignal => {
                  try {
                    await runDomainBody(approvedSignal, preparedArgs, persistedPrepared, releasePending);
                  } finally {
                    releasePending();
                    resolve();
                  }
                });
                if (!resumed) {
                  releasePending();
                  await commitCallTerminal(entry, {
                    status: 'failed',
                    content: errorContent('cancelled', 'Scheduler closed before approved tool could run.'),
                    isError: true,
                    error: { code: 'cancelled' },
                    interactionId: interaction.interactionId,
                    prepared: preparedArgs,
                    dispatchStarted: false,
                  });
                  resolve();
                }
              } catch (err) {
                releasePending();
                exitHitl();
                exitSuspend();
                nonAckRefs.delete(entry.callRef);
                const code = err instanceof ServiceError ? err.code : 'tool-error';
                await commitCallTerminal(entry, {
                  status: 'failed',
                  content: errorContent(code, 'Tool approval failed.'),
                  isError: true,
                  error: { code },
                  interactionId: interaction.interactionId,
                  prepared: preparedArgs,
                  dispatchStarted: false,
                }).catch(() => undefined);
                schedulingTurn.scheduler.finishWithoutSlot(entry.callRef);
                resolve();
              }
            })();
            return;
          }

          if (nonAckRefs.delete(entry.callRef)) {
            schedulingTurn.notify();
          }
          try {
            await runDomainBody(AbortSignal.any([callSignal, batchAbort.signal]), preparedArgs, persistedPrepared);
          } finally {
            resolve();
          }
        },
        cancelQueued: makeCancelQueued(entry, rawParsed, resolve),
      });
    }

    if (scheduledBatch.length > 0) {
      schedulingTurn.scheduler.admit(scheduledBatch);
    }

    // ==================== PHASE: Coalescing / Wait ====================
    ctx.phaseValue = ctx.activeSuspendCount > 0 ? 'SuspendedWait' : 'Coalescing';
    const batchRefs = batchEntries.map(e => e.callRef);
    if (schedulingEnabled) {
      await schedulingTurn.waitForRound(batchRefs, signal, undefined, nonAckRefs);
      if (batchAbort.signal.aborted && !signal.aborted) {
        await Promise.all(allCallPromises);
      }
    } else {
      await ctx.quotaTracker.raceWithTurnDuration(
        Promise.all(allCallPromises),
        () => ctx.host.getConversation(cid)?.activeBinding.turnDurationMs,
        signal,
      );
    }

    // ==================== PHASE: PairReceipts ====================
    ctx.phaseValue = 'PairReceipts';
    await commitBatchReceipts(ctx, cid, turnId, requestId, batchEntries, batchTerminal, schedulingEnabled);
  } finally {
    if (ctx.batchToolsAbort === batchAbort) ctx.batchToolsAbort = null;
  }
}

const PAIR_RECEIPTS_ROW_CAP_BYTES = 768 * 1024;
const PAIR_RECEIPTS_ACK_CHUNK_BYTES = 512 * 1024;

/** Commit all paired `role: 'tool'` receipts in exact original declaration order (chunking sibling ACK updates if > 768 KiB). */
export async function commitBatchReceipts(
  ctx: DriverExecutionContext,
  cid: string,
  turnId: string,
  requestId: string,
  batchEntries: readonly { callRef: string; callId: string; name: string }[],
  batchTerminal: ReadonlyMap<string, BatchTerminalEntry>,
  schedulingEnabled: boolean,
): Promise<void> {
  await ctx.host.runWithCommitLock(async () => {
    const conv = ctx.host.getConversation(cid);
    if (conv === undefined || conv.lifecycle === 'closed' || ctx.host.isClosing(cid)) return;
    const ackCallChanges: Change[] = [];
    const messageChanges: Change[] = [];
    let cursor = conv.messageCount;
    const stamp = now();

    for (const entry of batchEntries) {
      const terminal = batchTerminal.get(entry.callRef);
      if (terminal !== undefined) {
        messageChanges.push(
          messageChange(cid, {
            index: cursor,
            role: 'tool',
            content: terminal.content,
            ...(terminal.parts === undefined ? {} : { parts: terminal.parts }),
            callRef: entry.callRef,
            callId: entry.callId,
            name: entry.name,
            isError: terminal.isError,
            turnId,
            requestId,
            createdAt: stamp,
          }),
        );
        cursor += 1;
        continue;
      }
      const rawCall = ctx.host.records.get(`call:${entry.callRef}`);
      const callRec = isJsonObject(rawCall) ? parseCall(entry.callRef, rawCall) : undefined;
      const ack: 'running' | 'queued' = callRec?.dispatchStarted === true ? 'running' : 'queued';
      const content = JSON.stringify({ status: ack });
      if (schedulingEnabled && callRec?.schedule !== undefined) {
        ackCallChanges.push(
          callChange({
            ...callRec,
            schedule: { ...callRec.schedule, ack },
          }),
        );
      }
      messageChanges.push(
        messageChange(cid, {
          index: cursor,
          role: 'tool',
          content,
          callRef: entry.callRef,
          callId: entry.callId,
          name: entry.name,
          isError: false,
          turnId,
          requestId,
          createdAt: stamp,
        }),
      );
      cursor += 1;
    }

    // Strict `observedByDelegator` dedup at PairReceipts: ONLY when `conversation_observe` succeeded
    // (`reason !== 'timeout'`) and its returned `ObserveItem` matches `delegation.targetTurnId !== null &&
    // item.lastTurnId === delegation.targetTurnId && (item.lastTurnStatus !== 'running' || item.lifecycle === 'paused')`.
    const observedDelegationChanges: Change[] = [];
    const markedObservedRefs = new Set<string>();
    const observeEntries = batchEntries.filter(e => e.name === 'conversation_observe');
    if (observeEntries.length > 0) {
      const candidates = loadDelegationsForTurn(ctx.host.records, cid, turnId).filter(
        d => !isOpenDelegationStatus(d.status) && !d.deliveredToDelegator && !d.observedByDelegator && d.targetTurnId !== null,
      );
      if (candidates.length > 0) {
        for (const entry of observeEntries) {
          const terminal = batchTerminal.get(entry.callRef);
          if (terminal === undefined || terminal.isError) continue;
          let parsed: unknown;
          try {
            parsed = JSON.parse(terminal.content);
          } catch {
            continue;
          }
          if (!isJsonObject(parsed) || parsed.reason === 'timeout' || !Array.isArray(parsed.conversations)) continue;
          const itemsByCid = new Map<string, Record<string, unknown>>();
          for (const rawItem of parsed.conversations) {
            if (isJsonObject(rawItem) && typeof rawItem.conversationId === 'string') {
              itemsByCid.set(rawItem.conversationId, rawItem);
            }
          }
          for (const d of candidates) {
            if (markedObservedRefs.has(d.delegationRef)) continue;
            const item = itemsByCid.get(d.targetConversationId);
            if (item === undefined) continue;
            if (
              item.lastTurnId === d.targetTurnId
              && (item.lastTurnStatus !== 'running' || item.lifecycle === 'paused')
            ) {
              markedObservedRefs.add(d.delegationRef);
              observedDelegationChanges.push(delegationChange({ ...d, observedByDelegator: true }));
            }
          }
        }
      }
    }

    const updatedConv: ConversationRecord = { ...conv, messageCount: cursor };
    const finalChanges: Change[] = [...messageChanges, ...observedDelegationChanges, conversationChange(updatedConv)];
    const combined: Change[] = [...ackCallChanges, ...finalChanges];
    const combinedBytes =
      Buffer.byteLength(
        JSON.stringify({ version: 1, seq: ctx.host.currentSeq() + 1, changes: combined }),
        'utf8',
      ) + 1;

    if (ackCallChanges.length === 0 || combinedBytes <= PAIR_RECEIPTS_ROW_CAP_BYTES) {
      ctx.host.commitChanges(combined);
    } else {
      let chunk: Change[] = [];
      let chunkBytes = 64;
      for (const ackChange of ackCallChanges) {
        const itemBytes = Buffer.byteLength(JSON.stringify(ackChange), 'utf8') + 1;
        if (chunk.length > 0 && chunkBytes + itemBytes > PAIR_RECEIPTS_ACK_CHUNK_BYTES) {
          ctx.host.commitChanges(chunk);
          chunk = [];
          chunkBytes = 64;
        }
        chunk.push(ackChange);
        chunkBytes += itemBytes;
      }
      if (chunk.length > 0) {
        ctx.host.commitChanges(chunk);
      }
      ctx.host.commitChanges(finalChanges);
    }
    ctx.host.adoptConversation(updatedConv);
  });
}
