/** Cohesive Layer 3 non-intrusive sideband engine: `SidebandCommit`, `runConversationSideband`, and read-only `probe`. */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import {
  resolveModelRetryPolicy,
  type ModelRetryOptions,
  type SidebandToolsMode,
} from '../definitions/profile.js';
import { modelBindingHash, type Provider, type ProviderModel } from '../definitions/provider.js';
import { ModelError } from '../errors/modelError.js';
import { ServiceError } from '../errors/serviceError.js';
import {
  AttemptAborted,
  failedAttempt,
  pendingAttempt,
  runAttempt,
  succeededAttempt,
} from '../llm/attempt.js';
import type { ModelMessage, ModelResponseFormat, ModelResult, ModelTool, ProviderProtocol, Usage } from '../llm/types.js';
import type { Change } from '../records/change.js';
import {
  compactionViewChange,
  conversationChange,
  messageChange,
  sidebandChange,
  type CompactionViewRecord,
  type ConversationRecord,
  type SidebandRunRecord,
} from '../records/conversation.js';
import {
  buildRuntimeEventFromSpec,
  materializeRuntimeEvents,
  type RuntimeEventSpec,
  type StagedRuntimeEventRecord,
} from '../records/runtimeEvent.js';
import { newRef } from '../util/ids.js';
import { clone, isJsonObject } from '../util/json.js';
import { now } from '../util/time.js';
import { foldToolHistoryToPlainText } from './context/messages.js';
import { computeBudgetWithRaw, providerRequest, type FrozenRequest, type RequestPurpose } from './context/request.js';
import type { ContextUnit, SpineMessageSource } from './context/units.js';
import {
  DEFAULT_MODEL_ERROR_POLICY,
  evaluateModelErrorPolicy,
  type ModelErrorPolicy,
} from './modelErrorPolicy.js';
import {
  buildAttemptRetryEvent,
  sleepRetryBackoff,
  type AttemptRetryWatchEvent,
} from './modelRetry.js';
import { resolveModelMessagesModalities } from './tools/imageArtifact.js';
import { argumentViolation, type Schema } from './tools/schema.js';

export { foldToolHistoryToPlainText };

/** Build the wire `responseFormat` shared identically by sideband budget estimation, compaction prefix fitting, and dispatch. */
export function buildSidebandResponseFormat(
  kind: string,
  outputSchema: Record<string, unknown> | undefined,
): ModelResponseFormat | undefined {
  if (outputSchema === undefined) return undefined;
  return {
    type: 'json_schema',
    name: kind.replace(/[^A-Za-z0-9_-]/g, '_') || 'sideband_output',
    schema: clone(outputSchema),
  };
}

// ==================== Sealed Single-Use SidebandCommit ====================

/** Read-only point-in-time snapshot captured at Stage 1 of `conversation.sideband`. */
export type SidebandSnapshot = {
  readonly conversationId: string;
  readonly branchId: string;
  readonly snapshotSeq: number;
  readonly snapshotMsgIndex: number;
  readonly nextUnitOrdinal?: number;
  readonly nextSummaryOrdinal?: number;
  readonly units: readonly ContextUnit[];
  readonly activeCompactionView: CompactionViewRecord | null;
  readonly systemPrefix: string;
  readonly lockedTools: readonly ModelTool[];
  readonly messages: readonly ModelMessage[];
};

/** Single-use commit handle supplied only to `SidebandSpec.onComplete`. */
export type SidebandCommit = {
  readonly snapshot: SidebandSnapshot;
  recordEvent(spec: RuntimeEventSpec): void;
  commitCompactionView(view: CompactionViewRecord): boolean;
  setConversationMeta(namespace: string, value: Record<string, unknown>): void;
};

/** Internal controller backing one `SidebandCommit` instance. */
export class SidebandCommitController {
  private sealed = false;
  private readonly eventSpecs: RuntimeEventSpec[] = [];
  private stagedCompactionView: CompactionViewRecord | null = null;
  private readonly metaUpdates = new Map<string, Record<string, unknown>>();

  constructor(
    readonly snapshot: SidebandSnapshot,
    private readonly currentBranchId: () => string,
    private readonly currentCompactionView: () => CompactionViewRecord | null,
  ) {}

  get handle(): SidebandCommit {
    return {
      snapshot: this.snapshot,
      recordEvent: spec => this.recordEvent(spec),
      commitCompactionView: view => this.commitCompactionView(view),
      setConversationMeta: (namespace, value) => this.setConversationMeta(namespace, value),
    };
  }

  private assertOpen(): void {
    if (this.sealed) {
      throw new ServiceError('sideband-sealed', 409);
    }
  }

  seal(): void {
    this.sealed = true;
  }

  hasStagedChanges(): boolean {
    return this.eventSpecs.length > 0
      || this.stagedCompactionView !== null
      || this.metaUpdates.size > 0;
  }

  recordEvent(spec: RuntimeEventSpec): void {
    this.assertOpen();
    // Eagerly validate persistent 9-kind whitelist and persistability inside `onComplete`.
    buildRuntimeEventFromSpec(spec);
    this.eventSpecs.push(clone(spec));
  }

  commitCompactionView(view: CompactionViewRecord): boolean {
    this.assertOpen();
    if (view.conversationId !== this.snapshot.conversationId) {
      throw new ServiceError('invalid-change', 400, { reason: 'conversation-mismatch' });
    }
    if (this.currentBranchId() !== this.snapshot.branchId || view.branchId !== this.snapshot.branchId) {
      return false;
    }
    const existing = this.currentCompactionView();
    const existingCovered = existing?.coveredThroughSeq ?? 0;
    if (view.coveredThroughSeq <= existingCovered) {
      return false;
    }
    this.stagedCompactionView = clone(view);
    return true;
  }

  setConversationMeta(namespace: string, value: Record<string, unknown>): void {
    this.assertOpen();
    if (typeof namespace !== 'string' || namespace.trim().length === 0 || !isJsonObject(value)) {
      throw new ServiceError('invalid-input', 400, { reason: 'invalid-conversation-meta' });
    }
    this.metaUpdates.set(namespace.trim(), clone(value));
  }

  buildChanges(
    conversation: ConversationRecord | undefined,
    liveBranchId: string,
    liveCompactionView: CompactionViewRecord | null,
    isClosing = false,
  ): { changes: Change[]; updatedConversation: ConversationRecord | null; committedView: CompactionViewRecord | null } | null {
    if (!this.hasStagedChanges()) {
      return { changes: [], updatedConversation: null, committedView: null };
    }
    if (conversation === undefined || conversation.lifecycle === 'closed' || isClosing) {
      return null;
    }
    if (liveBranchId !== this.snapshot.branchId) {
      return null;
    }

    const changes: Change[] = [];
    let updated: ConversationRecord = conversation;
    let convDirty = false;
    let committedView: CompactionViewRecord | null = null;
    const stamp = now();

    if (this.stagedCompactionView !== null) {
      const liveCovered = liveCompactionView?.coveredThroughSeq ?? 0;
      if (this.stagedCompactionView.coveredThroughSeq > liveCovered) {
        changes.push(compactionViewChange(this.stagedCompactionView));
        committedView = this.stagedCompactionView;
      }
    }

    if (this.eventSpecs.length > 0) {
      const events: StagedRuntimeEventRecord[] = this.eventSpecs.map(spec => buildRuntimeEventFromSpec(spec, stamp));
      if (updated.lifecycle === 'active' || updated.lifecycle === 'paused') {
        updated = {
          ...updated,
          stagedEvents: [...updated.stagedEvents, ...events],
        };
        convDirty = true;
      } else {
        const materialized = materializeRuntimeEvents({
          events,
          startIndex: updated.messageCount,
        });
        for (const msg of materialized) {
          changes.push(messageChange(updated.conversationId, msg));
        }
        updated = {
          ...updated,
          messageCount: updated.messageCount + materialized.length,
        };
        convDirty = true;
      }
    }

    if (this.metaUpdates.size > 0) {
      const nextMeta: Record<string, Readonly<Record<string, unknown>>> = {
        ...(updated.meta ?? {}),
      };
      for (const [ns, val] of this.metaUpdates) {
        nextMeta[ns] = val;
      }
      updated = {
        ...updated,
        meta: nextMeta,
      };
      convDirty = true;
    }

    if (convDirty) {
      changes.push(conversationChange(updated));
    }

    return {
      changes,
      updatedConversation: convDirty ? updated : null,
      committedView,
    };
  }
}

// ==================== Three-Stage `conversation.sideband` Engine ====================

export type SidebandExplicitFlags = {
  readonly model?: boolean;
  readonly effort?: boolean;
  readonly maxOutputTokens?: boolean;
};

/** Internal-only execution options for `runConversationSideband` (NOT part of public `SidebandSpec`). */
export type InternalSidebandOptions = {
  readonly explicitFlags?: SidebandExplicitFlags;
  /** Pre-fitted snapshot override (used by compaction prefix budget fitting). */
  readonly snapshotOverride?: SidebandSnapshot;
};

export type SidebandSpec<TOutput = string> = {
  readonly kind: string;
  readonly directivePrompt: string | ((snapshot: SidebandSnapshot) => string);
  readonly outputSchema?: Record<string, unknown>;
  readonly model?: string;
  readonly effort?: ReasoningEffort;
  readonly maxOutputTokens?: number;
  readonly toolsMode?: SidebandToolsMode;
  readonly signal?: AbortSignal;
  readonly onComplete?: (output: TOutput, commit: SidebandCommit) => void | Promise<void>;
};

export type SidebandOutcome<TOutput = string> = {
  readonly runId: string;
  readonly requestRef: string;
  readonly snapshotSeq: number;
  readonly commitSeq: number;
  readonly output: TOutput;
  readonly rawText: string;
  readonly committed: boolean;
  readonly stopReason?: ModelResult['stop'];
  readonly usage?: Usage;
};

export type SidebandModelChoice = {
  readonly model: string;
  readonly wireModel: string;
  readonly provider: Provider;
  readonly entry: ProviderModel;
  readonly maxOutputTokens: number;
  readonly effort?: ReasoningEffort;
};

export type SidebandPort = {
  readonly sessionId?: string;
  readonly conversationId: string;
  readonly protocol: ProviderProtocol;
  readonly sessionSignal: AbortSignal;
  readonly artifactsDir?: string;
  readonly streamIdleTimeoutMs?: number;
  readonly modelRetry?: ModelRetryOptions;
  readonly modelErrorPolicy?: ModelErrorPolicy;
  readonly headroomTokens?: number;
  getSpineMaxBytes?(): number;
  getSpineSource?(): SpineMessageSource;
  captureSnapshot(includeDeferredToolCatalog?: boolean): SidebandSnapshot;
  resolveModel(
    overrideModel?: string,
    overrideMaxOutputTokens?: number,
    overrideEffort?: ReasoningEffort,
    kind?: string,
    explicitFlags?: SidebandExplicitFlags,
  ): SidebandModelChoice;
  resolveSecret(provider: Provider): Promise<string>;
  runWithCommitLock<T>(fn: () => Promise<T>): Promise<T>;
  currentConversation(): ConversationRecord | undefined;
  isClosing?(): boolean;
  isClosed?(): boolean;
  isSessionClosed?(): boolean;
  currentBranchId(): string;
  currentCompactionView(): CompactionViewRecord | null;
  commitChanges(changes: readonly Change[]): number;
  onSidebandStart(runId: string): void;
  onSidebandEnd(runId: string): void;
  onAttemptRetry?(event: AttemptRetryWatchEvent): void;
  onCommitted?(updatedConversation: ConversationRecord | null, committedView: CompactionViewRecord | null): void;
};

function combineSignals(a: AbortSignal, b?: AbortSignal): { signal: AbortSignal; cleanup: () => void } {
  if (b === undefined) return { signal: a, cleanup: () => {} };
  const controller = new AbortController();
  const abortFrom = (src: AbortSignal): void => {
    if (!controller.signal.aborted) controller.abort(src.reason);
  };
  if (a.aborted) {
    abortFrom(a);
    return { signal: controller.signal, cleanup: () => {} };
  }
  if (b.aborted) {
    abortFrom(b);
    return { signal: controller.signal, cleanup: () => {} };
  }
  const onA = (): void => abortFrom(a);
  const onB = (): void => abortFrom(b);
  a.addEventListener('abort', onA, { once: true });
  b.addEventListener('abort', onB, { once: true });
  return {
    signal: controller.signal,
    cleanup: () => {
      a.removeEventListener('abort', onA);
      b.removeEventListener('abort', onB);
    },
  };
}

function parseStructuredOutput(rawText: string, schema: Record<string, unknown>): unknown {
  let trimmed = rawText.trim();
  if (trimmed.startsWith('```')) {
    const firstNl = trimmed.indexOf('\n');
    const lastFence = trimmed.lastIndexOf('```');
    if (firstNl > 0 && lastFence > firstNl) {
      trimmed = trimmed.slice(firstNl + 1, lastFence).trim();
    }
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch {
    throw new ServiceError('invalid-output', 400, { reason: 'invalid-json' });
  }
  const violation = argumentViolation(schema as Schema, parsed, 'output', '$');
  if (violation !== null) {
    throw new ServiceError('invalid-output', 400, {
      field: violation.field,
      expected: violation.expected,
      message: violation.message,
    });
  }
  return clone(parsed);
}

/** Execute the 3-stage non-intrusive sideband sampling pipeline against one conversation. */
export async function runConversationSideband<TOutput = string>(
  port: SidebandPort,
  spec: SidebandSpec<TOutput>,
  internal?: InternalSidebandOptions,
): Promise<SidebandOutcome<TOutput>> {
  const toolsMode: SidebandToolsMode = spec.toolsMode ?? 'inherit';
  if (toolsMode !== 'inherit' && toolsMode !== 'disabled') {
    throw new ServiceError('invalid-input', 400, { field: 'toolsMode' });
  }
  const { signal, cleanup } = combineSignals(port.sessionSignal, spec.signal);
  const runId = newRef();
  const requestRef = newRef();
  const startedAt = now();

  const initialConv = port.currentConversation();
  if (initialConv === undefined) {
    cleanup();
    throw new ServiceError('conversation-not-found', 404, { conversationId: port.conversationId });
  }
  if (signal.aborted) {
    cleanup();
    throw new ServiceError('cancelled');
  }
  const targetClosedAtSnapshot = initialConv.lifecycle === 'closed' || port.isClosed?.() === true;

  port.onSidebandStart(runId);
  try {
    const snapshot = internal?.snapshotOverride ?? port.captureSnapshot(toolsMode !== 'disabled');
    const promptText = typeof spec.directivePrompt === 'function'
      ? spec.directivePrompt(snapshot)
      : spec.directivePrompt;
    if (typeof promptText !== 'string' || promptText.trim().length === 0) {
      throw new ServiceError('invalid-input', 400, { reason: 'empty-sideband-prompt' });
    }

    const modelChoice = port.resolveModel(
      spec.model,
      spec.maxOutputTokens,
      spec.effort,
      spec.kind,
      internal?.explicitFlags,
    );
    const historyMessages = toolsMode === 'disabled'
      ? foldToolHistoryToPlainText(snapshot.messages)
      : snapshot.messages;
    const messages: ModelMessage[] = [
      ...historyMessages,
      { role: 'user', content: promptText },
    ];
    const hasTools = toolsMode === 'inherit' && snapshot.lockedTools.length > 0;
    const purpose: RequestPurpose = spec.kind === 'compaction'
      ? 'compaction'
      : spec.kind === 'probe'
        ? 'probe'
        : 'sideband';
    const bindingHash = modelBindingHash(modelChoice.model, modelChoice.provider, modelChoice.entry);
    const responseFormat = buildSidebandResponseFormat(spec.kind, spec.outputSchema);
    const { budget, rawEstimatedInputTokens } = computeBudgetWithRaw({
      entry: modelChoice.entry,
      protocol: modelChoice.provider.type,
      maxOutputTokens: modelChoice.maxOutputTokens,
      headroomOverride: port.headroomTokens,
      messages,
      ...(hasTools ? { tools: snapshot.lockedTools, toolChoice: 'none' as const } : {}),
      ...(responseFormat === undefined ? {} : { responseFormat }),
      ...(modelChoice.effort === undefined ? {} : { effort: modelChoice.effort }),
      activeModelKey: modelChoice.model,
      activeModelBindingHash: bindingHash,
    });

    const requestRecord: FrozenRequest = {
      requestRef,
      purpose,
      owner: {
        conversationId: snapshot.conversationId,
        branchId: snapshot.branchId,
        sidebandRunId: runId,
      },
      model: modelChoice.model,
      wireModel: modelChoice.wireModel,
      providerId: modelChoice.provider.id,
      modelBindingHash: bindingHash,
      estimatedInputTokens: rawEstimatedInputTokens,
      maxOutputTokens: modelChoice.maxOutputTokens,
      ...(modelChoice.effort === undefined ? {} : { effort: modelChoice.effort }),
      messages,
      ...(hasTools ? { tools: snapshot.lockedTools, toolChoice: 'none' as const } : {}),
      ...(responseFormat === undefined ? {} : { responseFormat }),
      budget,
      compactionViewId: snapshot.activeCompactionView?.viewId ?? null,
      createdAt: startedAt,
    };

    const runningRun: SidebandRunRecord = {
      runId,
      conversationId: snapshot.conversationId,
      branchId: snapshot.branchId,
      kind: spec.kind,
      snapshotSeq: snapshot.snapshotSeq,
      requestRef,
      status: 'running',
      createdAt: startedAt,
    };

    const retryPolicy = resolveModelRetryPolicy(port.modelRetry);
    const supportsImage = (modelChoice.entry.inputModalities ?? ['text']).includes('image');
    const isConversationClosed = (): boolean => {
      if (port.isClosed?.() === true) return true;
      const liveConv = port.currentConversation();
      return liveConv === undefined || liveConv.lifecycle === 'closed';
    };
    const isConversationClosing = (): boolean => port.isClosing?.() === true;
    const isCompactionAlreadyClosed = (): boolean =>
      purpose === 'compaction' && isConversationClosed();
    const isCompactionDeferredToCloseBarrier = (): boolean =>
      purpose === 'compaction'
      && isConversationClosing()
      && !isCompactionAlreadyClosed();
    // Mirror cross-language close/closing policy guard for all sideband purposes (`sideband`, `probe`, `compaction`)
    // without breaking read-only `probe` started against an already-closed conversation.
    const isClosedForPolicy = (): boolean =>
      signal.aborted
      || port.sessionSignal.aborted
      || port.isSessionClosed?.() === true
      || (!targetClosedAtSnapshot && (isConversationClosing() || isConversationClosed()));
    let attemptNumber = 1;
    let lastPendingStartedAt = '';
    let result!: ModelResult;

    while (true) {
      const pending = pendingAttempt(attemptNumber);
      lastPendingStartedAt = pending.startedAt;
      let inFlightPending = false;
      await port.runWithCommitLock(async () => {
        if (isCompactionDeferredToCloseBarrier()) {
          throw new ServiceError('conversation-closed', 409, { conversationId: port.conversationId });
        }
        if (isCompactionAlreadyClosed()) {
          if (attemptNumber > 1) {
            port.commitChanges([
              sidebandChange({ ...runningRun, status: 'cancelled', finishedAt: now() }),
            ]);
          }
          throw new ServiceError('conversation-closed', 409, { conversationId: port.conversationId });
        }
        if (attemptNumber === 1) {
          port.commitChanges([
            sidebandChange(runningRun),
            { id: `request:${requestRef}`, value: requestRecord },
            { id: `attempt:${requestRef}:1`, value: pending },
          ]);
        } else {
          port.commitChanges([
            { id: `attempt:${requestRef}:${attemptNumber}`, value: pending },
          ]);
        }
      });
      inFlightPending = true;

      try {
        const secret = await port.resolveSecret(modelChoice.provider);
        result = await runAttempt(port.protocol, modelChoice.provider, requestRecord, secret, {
          signal,
          streamIdleTimeoutMs: port.streamIdleTimeoutMs,
          outbound: req => {
            const visible = providerRequest(req);
            return {
              ...visible,
              messages: resolveModelMessagesModalities(visible.messages, supportsImage, port.artifactsDir),
            };
          },
        });
        inFlightPending = false;
        break;
      } catch (error) {
        const code = error instanceof AttemptAborted
          ? (error.reason === 'deadline' ? 'deadline' : 'cancelled')
          : error instanceof ModelError || error instanceof ServiceError
            ? error.code
            : 'model-failed';

        const preemptedOrClosed = isClosedForPolicy()
          || isCompactionDeferredToCloseBarrier()
          || isCompactionAlreadyClosed();

        // Evaluate `modelErrorPolicy` strictly OUTSIDE `commitMutex` and AFTER preemption/close checks.
        const policyOutcome = !preemptedOrClosed && error instanceof ModelError
          ? evaluateModelErrorPolicy({
              policy: port.modelErrorPolicy ?? DEFAULT_MODEL_ERROR_POLICY,
              sessionId: port.sessionId ?? '',
              conversationId: snapshot.conversationId,
              // `turnId` MUST be omitted for non-turn purposes (`sideband` / `probe` / `compaction`).
              profileId: port.currentConversation()?.profileKey ?? initialConv.profileKey,
              purpose,
              requestRef,
              model: modelChoice.model,
              providerId: modelChoice.provider.id,
              protocol: modelChoice.provider.type ?? 'chat-completions',
              attemptNumber,
              retryPolicy,
              hadDelta: false,
              overflowCompacted: false,
              compactionConfigured: false,
              hasModelCallBudget: true,
              error,
            })
          : undefined;

        const shouldRetry = policyOutcome?.action === 'retry'
          && !isClosedForPolicy()
          && !isCompactionDeferredToCloseBarrier()
          && !isCompactionAlreadyClosed();

        if (!shouldRetry) {
          const failedRun: SidebandRunRecord = {
            ...runningRun,
            status: code === 'cancelled' ? 'cancelled' : 'failed',
            finishedAt: now(),
          };
          let deferredToCloseBarrier = false;
          let alreadyClosed = false;
          try {
            await port.runWithCommitLock(async () => {
              if (isCompactionDeferredToCloseBarrier()) {
                deferredToCloseBarrier = true;
                return;
              }
              alreadyClosed = isCompactionAlreadyClosed();
              const terminalChanges: Change[] = [
                sidebandChange(alreadyClosed ? { ...runningRun, status: 'cancelled', finishedAt: now() } : failedRun),
              ];
              if (inFlightPending) {
                terminalChanges.push({
                  id: `attempt:${requestRef}:${attemptNumber}`,
                  value: failedAttempt(alreadyClosed ? 'cancelled' : code, pending.startedAt, error, attemptNumber),
                });
              }
              port.commitChanges(terminalChanges);
            });
          } catch {
            // Best effort attempt persistence if session is closing.
          }
          inFlightPending = false;
          if (deferredToCloseBarrier || alreadyClosed) {
            throw new ServiceError('conversation-closed', 409, { conversationId: port.conversationId });
          }
          if (policyOutcome?.action === 'invalid-policy') {
            throw policyOutcome.error;
          }
          if (error instanceof AttemptAborted) {
            throw new ServiceError(error.reason === 'deadline' ? 'deadline' : 'cancelled');
          }
          throw error;
        }

        const delayMs = policyOutcome.delayMs;
        let failedCommitSeq = 0;
        let deferredToCloseBarrier = false;
        let alreadyClosed = false;
        let closedAfterPolicy = false;
        await port.runWithCommitLock(async () => {
          if (isCompactionDeferredToCloseBarrier()) {
            deferredToCloseBarrier = true;
            return;
          }
          alreadyClosed = isCompactionAlreadyClosed();
          closedAfterPolicy = !alreadyClosed && isClosedForPolicy();
          const retryChanges: Change[] = [
            {
              id: `attempt:${requestRef}:${attemptNumber}`,
              value: failedAttempt((error as ModelError).code, pending.startedAt, error, attemptNumber),
            },
          ];
          if (alreadyClosed) {
            retryChanges.unshift(sidebandChange({ ...runningRun, status: 'cancelled', finishedAt: now() }));
          } else if (closedAfterPolicy) {
            retryChanges.unshift(sidebandChange({ ...runningRun, status: 'failed', finishedAt: now() }));
          }
          failedCommitSeq = port.commitChanges(retryChanges);
        });
        if (deferredToCloseBarrier || alreadyClosed) {
          throw new ServiceError('conversation-closed', 409, { conversationId: port.conversationId });
        }
        // Attempt `:k` is now settled; cancellation during backoff sleep MUST NOT overwrite `:k` or write phantom `:(k+1)`.
        inFlightPending = false;
        if (closedAfterPolicy) {
          if (signal.aborted) {
            throw new ServiceError('cancelled');
          }
          throw error;
        }

        port.onAttemptRetry?.(
          buildAttemptRetryEvent({
            commitSeq: failedCommitSeq,
            conversationId: snapshot.conversationId,
            requestRef,
            purpose,
            model: modelChoice.model,
            failedAttempt: attemptNumber,
            maxAttempts: retryPolicy.maxAttempts,
            delayMs,
            code: (error as ModelError).code,
            hadDelta: false,
            rawDetails: (error as ModelError).details,
          }),
        );

        const sleepOutcome = await sleepRetryBackoff(delayMs, [signal]);
        if (sleepOutcome === 'aborted' || signal.aborted || isClosedForPolicy()) {
          const abortedBySignal = sleepOutcome === 'aborted' || signal.aborted;
          const settledRun: SidebandRunRecord = {
            ...runningRun,
            status: abortedBySignal || purpose === 'compaction' ? 'cancelled' : 'failed',
            finishedAt: now(),
          };
          let deferredToCloseBarrier = false;
          let alreadyClosed = false;
          try {
            await port.runWithCommitLock(async () => {
              if (isCompactionDeferredToCloseBarrier()) {
                deferredToCloseBarrier = true;
                return;
              }
              alreadyClosed = isCompactionAlreadyClosed();
              port.commitChanges([sidebandChange(settledRun)]);
            });
          } catch {
            // Best effort when session is closing.
          }
          if (deferredToCloseBarrier || alreadyClosed) {
            throw new ServiceError('conversation-closed', 409, { conversationId: port.conversationId });
          }
          if (abortedBySignal) {
            throw new ServiceError('cancelled');
          }
          throw error;
        }
        attemptNumber += 1;
      }
    }

    const completedRequest: FrozenRequest = {
      ...requestRecord,
      result: {
        text: result.text,
        blocks: result.blocks ?? (result.text === '' ? [] : [{ type: 'text', text: result.text }]),
        stop: result.stop,
      },
    };
    const succeeded = succeededAttempt(result, lastPendingStartedAt, attemptNumber);

    let parsedOutput: TOutput;
    try {
      parsedOutput = (
        spec.outputSchema === undefined
          ? result.text
          : parseStructuredOutput(result.text, spec.outputSchema)
      ) as TOutput;
    } catch (error) {
      let deferredToCloseBarrier = false;
      let alreadyClosed = false;
      await port.runWithCommitLock(async () => {
        if (isCompactionDeferredToCloseBarrier()) {
          deferredToCloseBarrier = true;
          return;
        }
        alreadyClosed = isCompactionAlreadyClosed();
        port.commitChanges([
          sidebandChange({ ...runningRun, status: alreadyClosed ? 'cancelled' : 'failed', finishedAt: now() }),
          { id: `request:${requestRef}`, value: completedRequest },
          { id: `attempt:${requestRef}:${attemptNumber}`, value: succeeded },
        ]);
      });
      if (deferredToCloseBarrier || alreadyClosed) {
        throw new ServiceError('conversation-closed', 409, { conversationId: port.conversationId });
      }
      if (error instanceof ServiceError && error.code === 'invalid-output') {
        const baseDetails = isJsonObject(error.details) ? error.details : {};
        throw new ServiceError('invalid-output', 400, {
          ...baseDetails,
          stopReason: result.stop,
        });
      }
      throw error;
    }

    let committed = false;
    let commitSeq = 0;

    if (spec.onComplete === undefined) {
      let closedBeforeStage3Commit = false;
      await port.runWithCommitLock(async () => {
        if (isCompactionDeferredToCloseBarrier()) {
          throw new ServiceError('conversation-closed', 409, { conversationId: port.conversationId });
        }
        if (isCompactionAlreadyClosed()) {
          commitSeq = port.commitChanges([
            sidebandChange({ ...runningRun, status: 'cancelled', finishedAt: now() }),
            { id: `request:${requestRef}`, value: completedRequest },
            { id: `attempt:${requestRef}:${attemptNumber}`, value: succeeded },
          ]);
          closedBeforeStage3Commit = true;
          return;
        }
        commitSeq = port.commitChanges([
          sidebandChange({ ...runningRun, status: 'completed', finishedAt: now() }),
          { id: `request:${requestRef}`, value: completedRequest },
          { id: `attempt:${requestRef}:${attemptNumber}`, value: succeeded },
        ]);
      });
      if (closedBeforeStage3Commit) {
        throw new ServiceError('conversation-closed', 409, { conversationId: port.conversationId });
      }
    } else {
      // Stage 3a: Atomically commit `request.result` + `attempt(status: 'succeeded')` (and publish `usage`)
      // BEFORE invoking host `onComplete`, so succeeded model cost/result is never lost if `onComplete` throws.
      let closedBeforeResultCommit = false;
      await port.runWithCommitLock(async () => {
        if (isCompactionDeferredToCloseBarrier()) {
          throw new ServiceError('conversation-closed', 409, { conversationId: port.conversationId });
        }
        if (isCompactionAlreadyClosed()) {
          commitSeq = port.commitChanges([
            sidebandChange({ ...runningRun, status: 'cancelled', finishedAt: now() }),
            { id: `request:${requestRef}`, value: completedRequest },
            { id: `attempt:${requestRef}:${attemptNumber}`, value: succeeded },
          ]);
          closedBeforeResultCommit = true;
          return;
        }
        commitSeq = port.commitChanges([
          { id: `request:${requestRef}`, value: completedRequest },
          { id: `attempt:${requestRef}:${attemptNumber}`, value: succeeded },
        ]);
      });
      if (closedBeforeResultCommit) {
        throw new ServiceError('conversation-closed', 409, { conversationId: port.conversationId });
      }

      // Stage 3b: Single-use sealed `onComplete` executed OUTSIDE commitMutex (prevents host reentrancy deadlocks).
      const controller = new SidebandCommitController(
        snapshot,
        () => port.currentBranchId(),
        () => port.currentCompactionView(),
      );
      let onCompleteError: unknown;
      let onCompleteFailed = false;
      try {
        await spec.onComplete(parsedOutput, controller.handle);
      } catch (err) {
        onCompleteFailed = true;
        onCompleteError = err;
      } finally {
        controller.seal();
      }

      if (onCompleteFailed) {
        // Settle `sideband:<runId>` to `status: 'failed'` (leaving already-committed `request` + `attempt(succeeded)`
        // untouched) so no `'running'` sideband residue ever poisons `pointReady()` / `rewind` / `rebind`.
        try {
          await port.runWithCommitLock(async () => {
            if (isCompactionDeferredToCloseBarrier()) return;
            const status = isCompactionAlreadyClosed() ? 'cancelled' : 'failed';
            port.commitChanges([
              sidebandChange({ ...runningRun, status, finishedAt: now() }),
            ]);
          });
        } catch {
          // Best-effort settlement if session is closing.
        }
        throw onCompleteError;
      }

      // Stage 3c: Commit `sideband(completed)` + staged writeback changes in one atomic batch.
      let closedBeforeStage3Commit = false;
      await port.runWithCommitLock(async () => {
        if (isCompactionDeferredToCloseBarrier()) {
          throw new ServiceError('conversation-closed', 409, { conversationId: port.conversationId });
        }
        if (isCompactionAlreadyClosed()) {
          commitSeq = port.commitChanges([
            sidebandChange({ ...runningRun, status: 'cancelled', finishedAt: now() }),
          ]);
          closedBeforeStage3Commit = true;
          return;
        }
        const liveConv = port.currentConversation();
        const liveBranch = port.currentBranchId();
        const liveView = port.currentCompactionView();
        const staged = controller.buildChanges(liveConv, liveBranch, liveView, port.isClosing?.() === true);

        const completedSideband = sidebandChange({ ...runningRun, status: 'completed', finishedAt: now() });
        if (staged !== null && staged.changes.length > 0) {
          commitSeq = port.commitChanges([completedSideband, ...staged.changes]);
          committed = true;
          port.onCommitted?.(staged.updatedConversation, staged.committedView);
        } else {
          commitSeq = port.commitChanges([completedSideband]);
        }
      });
      if (closedBeforeStage3Commit) {
        throw new ServiceError('conversation-closed', 409, { conversationId: port.conversationId });
      }
    }

    return {
      runId,
      requestRef,
      snapshotSeq: snapshot.snapshotSeq,
      commitSeq,
      output: parsedOutput,
      rawText: result.text,
      committed,
      stopReason: result.stop,
      ...(result.usage === undefined ? {} : { usage: result.usage }),
    };
  } finally {
    cleanup();
    port.onSidebandEnd(runId);
  }
}

// ==================== Read-Only `conversation.probe` Wrapper ====================

export type ProbeOptions = {
  readonly prompt: string;
  readonly outputSchema?: Record<string, unknown>;
  readonly model?: string;
  readonly effort?: ReasoningEffort;
  readonly maxOutputTokens?: number;
  readonly toolsMode?: SidebandToolsMode;
  readonly signal?: AbortSignal;
};

export type ProbeResult<TOutput = string> = {
  readonly output: TOutput;
  readonly rawText: string;
  readonly snapshotSeq: number;
  readonly requestRef: string;
  readonly usage?: SidebandOutcome<TOutput>['usage'];
};

/** Perform a read-only sideband inspection of a conversation without mutating conversation history. */
export async function runConversationProbe<TOutput = string>(
  port: SidebandPort,
  options: ProbeOptions,
): Promise<ProbeResult<TOutput>> {
  const outcome = await runConversationSideband<TOutput>(port, {
    kind: 'probe',
    directivePrompt: options.prompt,
    ...(options.outputSchema === undefined ? {} : { outputSchema: options.outputSchema }),
    ...(options.model === undefined ? {} : { model: options.model }),
    ...(options.effort === undefined ? {} : { effort: options.effort }),
    ...(options.maxOutputTokens === undefined ? {} : { maxOutputTokens: options.maxOutputTokens }),
    ...(options.toolsMode === undefined ? {} : { toolsMode: options.toolsMode }),
    ...(options.signal === undefined ? {} : { signal: options.signal }),
  });
  return {
    output: outcome.output,
    rawText: outcome.rawText,
    snapshotSeq: outcome.snapshotSeq,
    requestRef: outcome.requestRef,
    ...(outcome.usage === undefined ? {} : { usage: outcome.usage }),
  };
}
