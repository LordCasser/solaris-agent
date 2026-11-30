/** Three-tier decoupled execution quotas and liveness watchdogs (Layer 1).
 *
 *  - Tier 1 (Per-Turn Soft Autonomy Budgets): `maxTurnSteps`, `maxTurnModelCalls`,
 *    `maxTurnToolCalls`, `turnDurationMs`. Reset automatically to zero whenever a
 *    Conversation returns to `'idle'`. Synthetic exchanges and sideband/compaction
 *    calls never consume Tier 1 budgets; HITL pending wait pauses `turnDurationMs`.
 *  - Tier 2 (Step Liveness Watchdogs): `streamIdleTimeoutMs` (reset on every SSE chunk)
 *    and `toolExecutionTimeoutMs` (isolated per tool call, resettable via `heartbeat()`).
 *  - Tier 3 (Optional Session Cumulative Watermark): `maxSessionTokens` triggers
 *    recoverable `Paused(quota_paused)` at BoundaryCommit rather than destroying the session. */
import type { ProfileLimits } from '../../definitions/profile.js';
import { ServiceError } from '../../errors/serviceError.js';
import { callLater, epochMs, now, type Timer } from '../../util/time.js';

export type TurnQuotaSnapshot = {
  readonly steps: number;
  readonly modelCalls: number;
  readonly toolCalls: number;
  readonly activeComputeMs: number;
};

/** Per-conversation Tier 1 turn budget tracker that resets on returning to `'idle'`. */
export class TurnQuotaTracker {
  private steps = 0;
  private modelCalls = 0;
  private toolCalls = 0;
  private activeComputeMs = 0;
  private computeStartedAt: number | null = null;
  private hitlWaitDepth = 0;
  private readonly hitlListeners = new Set<() => void>();

  /** Subscribe to HITL pause/resume transitions so timers can re-arm accurately. */
  onHitlChange(listener: () => void): () => void {
    this.hitlListeners.add(listener);
    return () => {
      this.hitlListeners.delete(listener);
    };
  }

  private notifyHitlChange(): void {
    for (const listener of [...this.hitlListeners]) {
      if (!this.hitlListeners.has(listener)) continue;
      try { listener(); } catch { /* isolate */ }
    }
  }

  /** Reset all per-turn counters synchronously when entering or returning to `'idle'`. */
  reset(): void {
    this.steps = 0;
    this.modelCalls = 0;
    this.toolCalls = 0;
    this.activeComputeMs = 0;
    this.computeStartedAt = null;
    this.hitlWaitDepth = 0;
  }

  /** Begin accumulating active compute time for a newly started turn. */
  startTurn(): void {
    this.reset();
    this.computeStartedAt = epochMs(now());
  }

  /** Resume active compute clock without resetting Tier 1 turn counters (e.g. resuming from `Paused`). */
  resumeTurn(): void {
    if (this.hitlWaitDepth === 0 && this.computeStartedAt === null) {
      this.computeStartedAt = epochMs(now());
    }
  }

  /** Pause `turnDurationMs` accumulation while waiting on an unexpired HITL interaction. */
  enterHitlWait(): () => void {
    const wasActive = this.hitlWaitDepth === 0;
    if (wasActive && this.computeStartedAt !== null) {
      this.activeComputeMs += Math.max(0, epochMs(now()) - this.computeStartedAt);
      this.computeStartedAt = null;
    }
    this.hitlWaitDepth += 1;
    if (wasActive) this.notifyHitlChange();
    let exited = false;
    return () => {
      if (exited) return;
      exited = true;
      this.hitlWaitDepth = Math.max(0, this.hitlWaitDepth - 1);
      if (this.hitlWaitDepth === 0 && this.computeStartedAt === null) {
        this.computeStartedAt = epochMs(now());
        this.notifyHitlChange();
      }
    };
  }

  /** Race a promise against live pausable `turnDurationMs` active compute time. */
  async raceWithTurnDuration<T>(
    work: Promise<T>,
    getTurnDurationMs: () => number | undefined,
    signal: AbortSignal,
  ): Promise<T> {
    let settled = false;
    let timer: Timer | undefined;
    return await new Promise<T>((resolve, reject) => {
      const cleanup = (): void => {
        if (settled) return;
        settled = true;
        timer?.cancel();
        timer = undefined;
        offHitl();
        signal.removeEventListener('abort', onAbort);
      };
      const arm = (): void => {
        timer?.cancel();
        timer = undefined;
        if (settled || signal.aborted) return;
        const limit = getTurnDurationMs();
        const remaining = this.remainingTurnDurationMs(limit);
        if (remaining === undefined) return;
        if (remaining <= 0) {
          cleanup();
          reject(new ServiceError('turn-duration-exceeded', 408, { limit, actual: this.elapsedComputeMs() }));
          return;
        }
        timer = callLater(remaining, () => {
          if (settled) return;
          const nowRem = this.remainingTurnDurationMs(getTurnDurationMs());
          if (nowRem !== undefined && nowRem <= 0) {
            cleanup();
            reject(new ServiceError('turn-duration-exceeded', 408, { limit: getTurnDurationMs(), actual: this.elapsedComputeMs() }));
          } else {
            arm();
          }
        });
      };
      const onAbort = (): void => {
        cleanup();
        reject(signal.reason ?? new ServiceError('cancelled'));
      };
      const offHitl = this.onHitlChange(() => arm());
      if (signal.aborted) {
        onAbort();
        return;
      }
      signal.addEventListener('abort', onAbort, { once: true });
      arm();
      work.then(
        value => {
          cleanup();
          resolve(value);
        },
        err => {
          cleanup();
          reject(err);
        },
      );
    });
  }

  /** Current elapsed pure active compute time in milliseconds. */
  elapsedComputeMs(): number {
    if (this.computeStartedAt === null) return this.activeComputeMs;
    return this.activeComputeMs + Math.max(0, epochMs(now()) - this.computeStartedAt);
  }

  /** Record one foreground reasoning step (exempts synthetic exchanges and sidebands). */
  recordStep(limits: ProfileLimits): void {
    this.steps += 1;
    if (limits.maxTurnSteps !== undefined && this.steps > limits.maxTurnSteps) {
      throw new ServiceError('turn-step-limit', 429, { limit: limits.maxTurnSteps, actual: this.steps });
    }
  }

  /** Check and record one foreground model call (sideband/compaction calls bypass this). */
  checkAndRecordModelCall(limits: ProfileLimits): void {
    if (limits.maxTurnModelCalls !== undefined && this.modelCalls >= limits.maxTurnModelCalls) {
      throw new ServiceError('turn-model-limit', 429, { limit: limits.maxTurnModelCalls, actual: this.modelCalls + 1 });
    }
    this.modelCalls += 1;
  }

  /** Check whether a new foreground tool call fits within `maxTurnToolCalls` (synthetic calls exempt). */
  canAdmitToolCalls(count: number, limits: ProfileLimits): boolean {
    if (limits.maxTurnToolCalls === undefined) return true;
    return this.toolCalls + count <= limits.maxTurnToolCalls;
  }

  /** Record dispatched foreground tool calls (synthetic exchanges never call this). */
  recordToolCalls(count: number, limits: ProfileLimits): void {
    this.toolCalls += count;
    if (limits.maxTurnToolCalls !== undefined && this.toolCalls > limits.maxTurnToolCalls) {
      throw new ServiceError('turn-tool-limit', 429, { limit: limits.maxTurnToolCalls, actual: this.toolCalls });
    }
  }

  /** Check whether per-turn pure compute duration exceeded `turnDurationMs`. */
  checkTurnDuration(turnDurationMs: number | undefined): void {
    if (turnDurationMs === undefined) return;
    const elapsed = this.elapsedComputeMs();
    if (elapsed >= turnDurationMs) {
      throw new ServiceError('turn-duration-exceeded', 408, { limit: turnDurationMs, actual: elapsed });
    }
  }

  /** Whether `turnDurationMs` is currently paused on an active HITL interaction. */
  isPausedForHitl(): boolean {
    return this.hitlWaitDepth > 0;
  }

  /** Remaining milliseconds of `turnDurationMs` (undefined when unbounded or paused on HITL). */
  remainingTurnDurationMs(turnDurationMs: number | undefined): number | undefined {
    if (turnDurationMs === undefined || this.hitlWaitDepth > 0) return undefined;
    return Math.max(0, turnDurationMs - this.elapsedComputeMs());
  }

  snapshot(): TurnQuotaSnapshot {
    return {
      steps: this.steps,
      modelCalls: this.modelCalls,
      toolCalls: this.toolCalls,
      activeComputeMs: this.elapsedComputeMs(),
    };
  }
}

export type StreamIdleWatchdog = {
  readonly signal: AbortSignal;
  touch(): void;
  timedOut(): boolean;
  dispose(): void;
};

/** Tier 2 watchdog: aborts a streaming model attempt if no valid chunk arrives within `streamIdleTimeoutMs`. */
export function createStreamIdleWatchdog(timeoutMs: number | undefined, parentSignal: AbortSignal): StreamIdleWatchdog {
  const controller = new AbortController();
  let expired = false;
  let timer: Timer | undefined;
  let disposed = false;

  const onParentAbort = (): void => {
    if (!controller.signal.aborted) controller.abort(parentSignal.reason);
  };
  if (parentSignal.aborted) {
    controller.abort(parentSignal.reason);
  } else {
    parentSignal.addEventListener('abort', onParentAbort, { once: true });
  }

  const arm = (): void => {
    timer?.cancel();
    timer = undefined;
    if (disposed || timeoutMs === undefined || controller.signal.aborted) return;
    timer = callLater(timeoutMs, () => {
      if (disposed || controller.signal.aborted) return;
      expired = true;
      controller.abort(new ServiceError('stream-idle-timeout', 408, { limit: timeoutMs }));
    });
  };

  arm();

  return {
    signal: controller.signal,
    touch: () => arm(),
    timedOut: () => expired,
    dispose: () => {
      if (disposed) return;
      disposed = true;
      timer?.cancel();
      timer = undefined;
      parentSignal.removeEventListener('abort', onParentAbort);
    },
  };
}

export type ToolExecutionWatchdog = {
  readonly signal: AbortSignal;
  heartbeat(): void;
  timedOut(): boolean;
  dispose(): void;
};

/** Tier 2 watchdog: isolates single-tool execution timeout (`toolExecutionTimeoutMs`) with optional `heartbeat()`. */
export function createToolWatchdog(timeoutMs: number | undefined, parentSignal: AbortSignal): ToolExecutionWatchdog {
  const controller = new AbortController();
  let expired = false;
  let timer: Timer | undefined;
  let disposed = false;

  const onParentAbort = (): void => {
    if (!controller.signal.aborted) controller.abort(parentSignal.reason);
  };
  if (parentSignal.aborted) {
    controller.abort(parentSignal.reason);
  } else {
    parentSignal.addEventListener('abort', onParentAbort, { once: true });
  }

  const arm = (): void => {
    timer?.cancel();
    timer = undefined;
    if (disposed || timeoutMs === undefined || controller.signal.aborted) return;
    timer = callLater(timeoutMs, () => {
      if (disposed || controller.signal.aborted) return;
      expired = true;
      controller.abort(new ServiceError('tool-timeout', 408, { limit: timeoutMs }));
    });
  };

  arm();

  return {
    signal: controller.signal,
    heartbeat: () => arm(),
    timedOut: () => expired,
    dispose: () => {
      if (disposed) return;
      disposed = true;
      timer?.cancel();
      timer = undefined;
      parentSignal.removeEventListener('abort', onParentAbort);
    },
  };
}

/** Tier 3 check: whether cumulative session tokens have reached or exceeded optional `maxSessionTokens`. */
export function isSessionTokenWatermarkReached(totalTokens: number, maxSessionTokens: number | null | undefined): boolean {
  if (maxSessionTokens === null || maxSessionTokens === undefined) return false;
  return totalTokens >= maxSessionTokens;
}
