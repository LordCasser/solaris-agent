/** Selective unit-level compaction built strictly as a `conversation.sideband` recipe (Layer 4).
 *
 *  - Dual-watermark scheduling:
 *    - Soft trigger (`backgroundTriggerRatio`, default 0.75): detached background compaction that
 *      NEVER interrupts foreground work and catches all errors internally.
 *    - Hard trigger (`blockingLimitRatio`, default 0.95 or `E > B` or `context-overflow`):
 *      single-flight upgrade that awaits any in-flight background compaction FIRST before deciding
 *      whether a fresh compaction pass is still needed.
 *    - Manual `compactNow({ focus })`: preempts an in-flight focus-less background soft-watermark
 *      compaction when a non-empty `focus` is supplied so explicit retention hints are never dropped.
 *  - Deterministic pure partition validation via `validateAndMaterializePlan` before CAS commit. */
import type { ReasoningEffort } from '../../definitions/configOptions.js';
import type { SidebandToolsMode } from '../../definitions/profile.js';
import { ModelError } from '../../errors/modelError.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { CompactionViewRecord } from '../../records/conversation.js';
import { isJsonObject, onlyKeys } from '../../util/json.js';
import {
  buildCompactionDirectivePrompt,
  COMPACTION_PLAN_SCHEMA,
  validateAndMaterializePlan,
} from '../context/compactionPlan.js';
import {
  runConversationSideband,
  type SidebandExplicitFlags,
  type SidebandPort,
} from '../sideband.js';
import { raceWithAbort } from './types.js';

export type CompactionTriggerKind = 'background' | 'blocking' | 'manual';

export type CompactionSettledStatus = 'committed' | 'noop' | 'cancelled' | 'failed';

export type CompactionOutcome = {
  readonly compacted: boolean;
  readonly commitSeq?: number;
  readonly viewId?: string;
  readonly coveredThroughSeq?: number;
  readonly beforeTokens?: number;
  readonly afterTokens?: number;
  readonly reason?: string;
  readonly stopReason?: string;
  readonly reusedInFlight?: boolean;
};

export type CompactionRunOptions = {
  readonly focus?: string;
  readonly prompt?: string;
  readonly model?: string;
  readonly toolsMode?: SidebandToolsMode;
  readonly maxOutputTokens?: number;
  readonly effort?: ReasoningEffort;
  readonly signal?: AbortSignal;
};

export type CompactionExplicitFlags = SidebandExplicitFlags;

export type CompactionLifecycleEvent =
  | {
      readonly type: 'compaction_started';
      readonly conversationId: string;
      readonly trigger: CompactionTriggerKind;
      readonly snapshotSeq: number;
      readonly focus?: string;
    }
  | {
      readonly type: 'compaction_settled';
      readonly conversationId: string;
      readonly trigger: CompactionTriggerKind;
      readonly compacted: boolean;
      readonly status: CompactionSettledStatus;
      readonly commitSeq?: number;
      readonly viewId?: string;
      readonly coveredThroughSeq?: number;
      readonly beforeTokens?: number;
      readonly afterTokens?: number;
      readonly reason?: string;
      readonly stopReason?: string;
    };

const COMPACTION_RUN_OPTION_KEYS = [
  'focus',
  'prompt',
  'model',
  'toolsMode',
  'maxOutputTokens',
  'effort',
  'signal',
] as const;

const NOOP_REASONS: ReadonlySet<string> = new Set([
  'no-units',
  'already-covered',
  'no-compact-span',
  'no-net-token-reduction',
  'cas-stale',
]);

type InFlightCompaction = {
  readonly promise: Promise<CompactionOutcome>;
  readonly trigger: CompactionTriggerKind;
  readonly configKey: string;
  readonly abortController?: AbortController;
};

function computeCompactionConfigKey(
  port: SidebandPort,
  options: CompactionRunOptions,
  explicitFlags?: CompactionExplicitFlags,
): string {
  let resolvedModel: string | null = options.model ?? null;
  let resolvedMaxOut: number | null = options.maxOutputTokens ?? null;
  let resolvedEffort: string | null = options.effort ?? null;
  try {
    const choice = port.resolveModel(
      options.model,
      options.maxOutputTokens,
      options.effort,
      'compaction',
      explicitFlags,
    );
    resolvedModel = choice.model;
    resolvedMaxOut = choice.maxOutputTokens;
    resolvedEffort = choice.effort ?? null;
  } catch {
    // Fallback to raw options if model resolution is unavailable in background trigger.
  }
  return JSON.stringify({
    focus: options.focus?.trim() ?? null,
    prompt: options.prompt?.trim() ?? null,
    model: resolvedModel,
    toolsMode: options.toolsMode ?? 'inherit',
    maxOutputTokens: resolvedMaxOut,
    effort: resolvedEffort,
  });
}

function validateManualCompactionOptions(
  port: SidebandPort,
  options: CompactionRunOptions,
  explicitFlags?: CompactionExplicitFlags,
): void {
  if (!isJsonObject(options)) {
    throw new ServiceError('invalid-arguments', 400, { field: 'options' });
  }
  onlyKeys(options, COMPACTION_RUN_OPTION_KEYS, 'invalid-arguments');
  if (options.focus !== undefined && (typeof options.focus !== 'string' || options.focus.trim().length === 0)) {
    throw new ServiceError('invalid-arguments', 400, { field: 'focus' });
  }
  if (options.prompt !== undefined && (typeof options.prompt !== 'string' || options.prompt.trim().length === 0)) {
    throw new ServiceError('invalid-arguments', 400, { field: 'prompt' });
  }
  if (options.toolsMode !== undefined && options.toolsMode !== 'inherit' && options.toolsMode !== 'disabled') {
    throw new ServiceError('invalid-arguments', 400, { field: 'toolsMode' });
  }
  if (options.model !== undefined && (typeof options.model !== 'string' || options.model.length === 0)) {
    throw new ServiceError('invalid-arguments', 400, { field: 'model' });
  }
  // Strictly pre-validate model/effort/maxOutputTokens before preemption or `compaction_started`.
  port.resolveModel(
    options.model,
    options.maxOutputTokens,
    options.effort,
    'compaction',
    explicitFlags,
  );
}

/** Per-conversation single-flight coordinator for async background, blocking, and manual compaction. */
export class CompactionCoordinator {
  private inFlight: InFlightCompaction | null = null;
  private activeCount = 0;

  constructor(private readonly onEvent?: (event: CompactionLifecycleEvent) => void) {}

  /** Whether a compaction sideband is currently running on this conversation. */
  isInFlight(): boolean {
    return this.inFlight !== null;
  }

  /** Wait for any currently running background compaction to settle (used by `whenIdle` / `safePoints`). */
  async waitForInFlight(): Promise<void> {
    const current = this.inFlight;
    if (current !== null) {
      try {
        await current.promise;
      } catch {
        // Background errors are already absorbed.
      }
    }
  }

  /** Abort and drain any in-flight compaction pass during `Session.close()` / `server.close()`. */
  async close(): Promise<void> {
    const current = this.inFlight;
    if (current === null) return;
    current.abortController?.abort(new ServiceError('session-closed', 503));
    try {
      await current.promise;
    } catch {
      // Drained on shutdown.
    }
  }

  /** Fire-and-forget soft-watermark background compaction (75% default).
   *  Single-flight: a duplicate trigger while one is already running is a no-op.
   *  Fault-isolated: swallows all errors so foreground work and the host event loop are untouched. */
  triggerBackground(port: SidebandPort, options: CompactionRunOptions = {}): boolean {
    if (this.inFlight !== null) return false;
    const bgAbort = new AbortController();
    const parentSignal = options.signal;
    const onParentAbort = (): void => {
      if (!bgAbort.signal.aborted) bgAbort.abort(parentSignal?.reason);
    };
    if (parentSignal?.aborted) {
      onParentAbort();
    } else if (parentSignal !== undefined) {
      parentSignal.addEventListener('abort', onParentAbort, { once: true });
    }

    const entryPromise = this.executeSingle(port, { ...options, signal: bgAbort.signal }, 'background')
      .catch((error: unknown): CompactionOutcome => ({
        compacted: false,
        reason: error instanceof Error ? error.message : 'model-error',
      }))
      .finally(() => {
        parentSignal?.removeEventListener('abort', onParentAbort);
        if (this.inFlight?.promise === entryPromise) this.inFlight = null;
      });
    this.inFlight = {
      promise: entryPromise,
      trigger: 'background',
      configKey: computeCompactionConfigKey(port, options),
      abortController: bgAbort,
    };
    void entryPromise.catch(() => undefined);
    return true;
  }

  /** Blocking hard-watermark compaction (95% default / overflow).
   *  Strict single-flight upgrade: loops while any compaction is in-flight so concurrent callers
   *  never launch duplicate compaction sidebands. */
  async runBlocking(
    port: SidebandPort,
    stillNeedsCompaction: () => boolean,
    options: CompactionRunOptions = {},
  ): Promise<CompactionOutcome> {
    const parentSignal = options.signal;
    while (this.inFlight !== null) {
      if (parentSignal?.aborted) {
        throw new ServiceError('cancelled');
      }
      const inFlightPromise = this.inFlight.promise;
      if (parentSignal !== undefined) {
        const raced = await raceWithAbort(inFlightPromise, parentSignal);
        if (raced === 'aborted') {
          // Exit blocking wait in 0ms without aborting an independent background compaction pass.
          throw new ServiceError('cancelled');
        }
        if (!stillNeedsCompaction()) {
          return { ...raced, reusedInFlight: true };
        }
      } else {
        const first = await inFlightPromise;
        if (!stillNeedsCompaction()) {
          return { ...first, reusedInFlight: true };
        }
      }
    }
    if (parentSignal?.aborted) {
      throw new ServiceError('cancelled');
    }
    const controller = new AbortController();
    const onParentAbort = (): void => {
      if (!controller.signal.aborted) controller.abort(parentSignal?.reason);
    };
    if (parentSignal !== undefined) parentSignal.addEventListener('abort', onParentAbort, { once: true });

    const promise = this.executeSingle(port, { ...options, signal: controller.signal }, 'blocking').finally(() => {
      parentSignal?.removeEventListener('abort', onParentAbort);
      if (this.inFlight?.promise === promise) this.inFlight = null;
    });
    this.inFlight = {
      promise,
      trigger: 'blocking',
      configKey: computeCompactionConfigKey(port, options),
      abortController: controller,
    };
    return await promise;
  }

  private assertNotClosingOrClosed(port: SidebandPort): void {
    if (
      port.isClosing?.() === true
      || port.isClosed?.() === true
      || port.currentConversation()?.lifecycle === 'closed'
    ) {
      throw new ServiceError('conversation-closed', 409, { conversationId: port.conversationId });
    }
  }

  /** Explicit manual `conversation.compact(...)`:
   *  - Strictly validates ALL explicit options BEFORE preempting any in-flight background compaction or emitting events.
   *  - When an in-flight background compaction exists and ANY effective option differs (`focus`, `prompt`, `model`,
   *    `toolsMode`, `maxOutputTokens`, `effort`), aborts that background pass and immediately re-runs with manual options.
   *  - Otherwise reuses any in-flight compaction or runs one now. */
  async compactNow(
    port: SidebandPort,
    options: CompactionRunOptions = {},
    explicitFlags?: CompactionExplicitFlags,
  ): Promise<CompactionOutcome> {
    this.assertNotClosingOrClosed(port);
    validateManualCompactionOptions(port, options, explicitFlags);
    const targetConfigKey = computeCompactionConfigKey(port, options, explicitFlags);

    while (this.inFlight !== null) {
      if (this.inFlight.trigger === 'background' && this.inFlight.configKey !== targetConfigKey) {
        const preempted = this.inFlight;
        preempted.abortController?.abort(new ServiceError('cancelled'));
        await preempted.promise.catch(() => undefined);
        continue;
      }
      const existing = await this.inFlight.promise;
      if (!existing.compacted) {
        this.assertNotClosingOrClosed(port);
      }
      return { ...existing, reusedInFlight: true };
    }

    this.assertNotClosingOrClosed(port);

    const controller = new AbortController();
    const parentSignal = options.signal;
    const onParentAbort = (): void => {
      if (!controller.signal.aborted) controller.abort(parentSignal?.reason);
    };
    if (parentSignal?.aborted) onParentAbort();
    else if (parentSignal !== undefined) parentSignal.addEventListener('abort', onParentAbort, { once: true });

    const promise = this.executeSingle(port, { ...options, signal: controller.signal }, 'manual', explicitFlags).finally(() => {
      parentSignal?.removeEventListener('abort', onParentAbort);
      if (this.inFlight?.promise === promise) this.inFlight = null;
    });
    this.inFlight = {
      promise,
      trigger: 'manual',
      configKey: targetConfigKey,
      abortController: controller,
    };
    return await promise;
  }

  private async executeSingle(
    port: SidebandPort,
    options: CompactionRunOptions,
    trigger: CompactionTriggerKind,
    explicitFlags?: CompactionExplicitFlags,
  ): Promise<CompactionOutcome> {
    this.activeCount += 1;
    let emittedStart = false;
    try {
      this.assertNotClosingOrClosed(port);
      const previewSnapshot = port.captureSnapshot();
      if (previewSnapshot.units.length === 0) {
        return { compacted: false, reason: 'no-units' };
      }
      const coveredSeq = previewSnapshot.activeCompactionView?.coveredThroughSeq ?? 0;
      if (previewSnapshot.snapshotSeq <= coveredSeq) {
        return { compacted: false, reason: 'already-covered' };
      }

      const trimmedFocus = options.focus?.trim();
      emittedStart = true;
      try {
        this.onEvent?.({
          type: 'compaction_started',
          conversationId: port.conversationId,
          trigger,
          snapshotSeq: previewSnapshot.snapshotSeq,
          ...(trimmedFocus !== undefined && trimmedFocus.length > 0 ? { focus: trimmedFocus } : {}),
        });
      } catch { /* isolate observer */ }

      let outcome: CompactionOutcome = { compacted: false, reason: 'invalid-spans' };
      try {
        const sidebandRes = await runConversationSideband<Record<string, unknown>>(port, {
          kind: 'compaction',
          directivePrompt: snapshot => buildCompactionDirectivePrompt(snapshot.units, options.prompt, options.focus),
          outputSchema: COMPACTION_PLAN_SCHEMA,
          ...(options.model === undefined ? {} : { model: options.model }),
          ...(options.effort === undefined ? {} : { effort: options.effort }),
          ...(options.maxOutputTokens === undefined ? {} : { maxOutputTokens: options.maxOutputTokens }),
          ...(explicitFlags === undefined ? {} : { explicitFlags }),
          ...(options.toolsMode === undefined ? {} : { toolsMode: options.toolsMode }),
          ...(options.signal === undefined ? {} : { signal: options.signal }),
          onComplete: (plan, commit) => {
            const validated = validateAndMaterializePlan({
              conversationId: commit.snapshot.conversationId,
              branchId: commit.snapshot.branchId,
              units: commit.snapshot.units,
              candidatePlan: plan,
              coveredThroughSeq: commit.snapshot.snapshotSeq,
              parentViewId: commit.snapshot.activeCompactionView?.viewId ?? null,
              nextUnitOrdinal: commit.snapshot.nextUnitOrdinal,
              nextSummaryOrdinal: commit.snapshot.nextSummaryOrdinal,
            });
            if (!validated.ok) {
              outcome = { compacted: false, reason: validated.reason };
              return;
            }
            const view: CompactionViewRecord = validated.view;
            const accepted = commit.commitCompactionView(view);
            if (!accepted) {
              outcome = { compacted: false, reason: 'cas-stale' };
              return;
            }
            outcome = {
              compacted: true,
              viewId: view.viewId,
              coveredThroughSeq: view.coveredThroughSeq,
              beforeTokens: view.beforeTokens,
              afterTokens: view.afterTokens,
            };
          },
        });
        const stopReason = sidebandRes.stopReason;
        if (outcome.compacted) {
          if (sidebandRes.committed) {
            outcome = {
              ...outcome,
              commitSeq: sidebandRes.commitSeq,
              ...(stopReason === undefined ? {} : { stopReason }),
            };
          } else {
            outcome = {
              compacted: false,
              reason: 'cas-stale',
              ...(stopReason === undefined ? {} : { stopReason }),
            };
          }
        } else {
          const effectiveReason = stopReason === 'length'
            && (outcome.reason === undefined || !NOOP_REASONS.has(outcome.reason))
            ? 'stop-length'
            : outcome.reason;
          outcome = {
            ...outcome,
            ...(effectiveReason === undefined ? {} : { reason: effectiveReason }),
            ...(stopReason === undefined ? {} : { stopReason }),
          };
        }
      } catch (error) {
        const isCancelled = options.signal?.aborted === true
          || (error instanceof ServiceError && (error.code === 'cancelled' || error.code === 'session-closed'));
        const stopReason = error instanceof ServiceError
          && isJsonObject(error.details)
          && typeof error.details.stopReason === 'string'
          ? error.details.stopReason
          : undefined;
        let reason: string;
        if (isCancelled) {
          reason = 'cancelled';
        } else if (stopReason === 'length') {
          reason = 'stop-length';
        } else if (error instanceof ModelError) {
          reason = error.code === 'context-overflow' ? 'context-overflow' : 'model-error';
        } else if (error instanceof ServiceError && error.code === 'invalid-sideband-output') {
          reason = isJsonObject(error.details) && typeof error.details.reason === 'string'
            ? error.details.reason
            : 'invalid-spans';
        } else if (error instanceof ServiceError) {
          reason = error.code;
        } else {
          reason = 'model-error';
        }
        if (emittedStart) {
          try {
            this.onEvent?.({
              type: 'compaction_settled',
              conversationId: port.conversationId,
              trigger,
              compacted: false,
              status: isCancelled ? 'cancelled' : 'failed',
              reason,
              ...(stopReason === undefined ? {} : { stopReason }),
            });
          } catch { /* isolate observer */ }
        }
        throw error;
      }

      const settledStatus: CompactionSettledStatus = outcome.compacted
        ? 'committed'
        : outcome.reason !== undefined && NOOP_REASONS.has(outcome.reason)
          ? 'noop'
          : 'failed';

      try {
        this.onEvent?.({
          type: 'compaction_settled',
          conversationId: port.conversationId,
          trigger,
          compacted: outcome.compacted,
          status: settledStatus,
          ...(outcome.commitSeq === undefined ? {} : { commitSeq: outcome.commitSeq }),
          ...(outcome.viewId === undefined ? {} : { viewId: outcome.viewId }),
          ...(outcome.coveredThroughSeq === undefined ? {} : { coveredThroughSeq: outcome.coveredThroughSeq }),
          ...(outcome.beforeTokens === undefined ? {} : { beforeTokens: outcome.beforeTokens }),
          ...(outcome.afterTokens === undefined ? {} : { afterTokens: outcome.afterTokens }),
          ...(outcome.reason === undefined ? {} : { reason: outcome.reason }),
          ...(outcome.stopReason === undefined ? {} : { stopReason: outcome.stopReason }),
        });
      } catch { /* isolate observer */ }

      return outcome;
    } finally {
      this.activeCount -= 1;
    }
  }
}
