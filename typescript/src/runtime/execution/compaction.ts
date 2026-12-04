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
import type { SidebandToolsMode } from '../../definitions/profile.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { CompactionViewRecord } from '../../records/conversation.js';
import {
  buildCompactionDirectivePrompt,
  COMPACTION_PLAN_SCHEMA,
  validateAndMaterializePlan,
} from '../context/compactionPlan.js';
import { runConversationSideband, type SidebandPort } from '../sideband.js';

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
  readonly reusedInFlight?: boolean;
};

export type CompactionRunOptions = {
  readonly focus?: string;
  readonly prompt?: string;
  readonly model?: string;
  readonly toolsMode?: SidebandToolsMode;
  readonly signal?: AbortSignal;
};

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
    };

type InFlightCompaction = {
  readonly promise: Promise<CompactionOutcome>;
  readonly trigger: CompactionTriggerKind;
  readonly hasFocus: boolean;
  readonly abortController?: AbortController;
};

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
        reason: error instanceof Error ? error.message : 'compaction-failed',
      }))
      .finally(() => {
        parentSignal?.removeEventListener('abort', onParentAbort);
        if (this.inFlight?.promise === entryPromise) this.inFlight = null;
      });
    this.inFlight = {
      promise: entryPromise,
      trigger: 'background',
      hasFocus: Boolean(options.focus?.trim()),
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
    while (this.inFlight !== null) {
      const first = await this.inFlight.promise;
      if (!stillNeedsCompaction()) {
        return { ...first, reusedInFlight: true };
      }
    }
    const controller = new AbortController();
    const parentSignal = options.signal;
    const onParentAbort = (): void => {
      if (!controller.signal.aborted) controller.abort(parentSignal?.reason);
    };
    if (parentSignal?.aborted) onParentAbort();
    else if (parentSignal !== undefined) parentSignal.addEventListener('abort', onParentAbort, { once: true });

    const promise = this.executeSingle(port, { ...options, signal: controller.signal }, 'blocking').finally(() => {
      parentSignal?.removeEventListener('abort', onParentAbort);
      if (this.inFlight?.promise === promise) this.inFlight = null;
    });
    this.inFlight = {
      promise,
      trigger: 'blocking',
      hasFocus: Boolean(options.focus?.trim()),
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
   *  - When `options.focus` is non-empty and a focus-less background soft-watermark compaction is in flight,
   *    aborts that background pass and immediately runs a new focused compaction.
   *  - Otherwise reuses any in-flight compaction or runs one now. */
  async compactNow(port: SidebandPort, options: CompactionRunOptions = {}): Promise<CompactionOutcome> {
    this.assertNotClosingOrClosed(port);
    const requestedFocus = options.focus?.trim();
    const hasRequestedFocus = requestedFocus !== undefined && requestedFocus.length > 0;

    while (this.inFlight !== null) {
      if (hasRequestedFocus && this.inFlight.trigger === 'background' && !this.inFlight.hasFocus) {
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

    const promise = this.executeSingle(port, { ...options, signal: controller.signal }, 'manual').finally(() => {
      parentSignal?.removeEventListener('abort', onParentAbort);
      if (this.inFlight?.promise === promise) this.inFlight = null;
    });
    this.inFlight = {
      promise,
      trigger: 'manual',
      hasFocus: hasRequestedFocus,
      abortController: controller,
    };
    return await promise;
  }

  private async executeSingle(
    port: SidebandPort,
    options: CompactionRunOptions,
    trigger: CompactionTriggerKind,
  ): Promise<CompactionOutcome> {
    this.activeCount += 1;
    let emittedStart = false;
    try {
      this.assertNotClosingOrClosed(port);
      const previewSnapshot = port.captureSnapshot();
      if (previewSnapshot.units.length === 0) {
        return { compacted: false, reason: 'no-closed-units' };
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

      let outcome: CompactionOutcome = { compacted: false, reason: 'not-committed' };
      try {
        const sidebandRes = await runConversationSideband<Record<string, unknown>>(port, {
          kind: 'compaction',
          directivePrompt: snapshot => buildCompactionDirectivePrompt(snapshot.units, options.prompt, options.focus),
          outputSchema: COMPACTION_PLAN_SCHEMA,
          ...(options.model === undefined ? {} : { model: options.model }),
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
        if (outcome.compacted) {
          if (sidebandRes.committed) {
            outcome = { ...outcome, commitSeq: sidebandRes.commitSeq };
          } else {
            outcome = { compacted: false, reason: 'cas-stale' };
          }
        }
      } catch (error) {
        const isCancelled = options.signal?.aborted === true
          || (error instanceof ServiceError && (error.code === 'cancelled' || error.code === 'session-closed'));
        const reason = isCancelled
          ? 'cancelled'
          : error instanceof ServiceError
            ? error.code
            : error instanceof Error && error.message
              ? error.message
              : 'compaction-failed';
        if (emittedStart) {
          try {
            this.onEvent?.({
              type: 'compaction_settled',
              conversationId: port.conversationId,
              trigger,
              compacted: false,
              status: isCancelled ? 'cancelled' : 'failed',
              reason,
            });
          } catch { /* isolate observer */ }
        }
        throw error;
      }

      const noopReasons = new Set([
        'no-units',
        'no-closed-units',
        'already-covered',
        'no-compact-span',
        'no-net-token-reduction',
        'cas-stale',
      ]);
      const settledStatus: CompactionSettledStatus = outcome.compacted
        ? 'committed'
        : outcome.reason !== undefined && noopReasons.has(outcome.reason)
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
        });
      } catch { /* isolate observer */ }

      return outcome;
    } finally {
      this.activeCount -= 1;
    }
  }
}
