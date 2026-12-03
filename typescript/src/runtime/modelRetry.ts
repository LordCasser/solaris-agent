/** Shared in-step bounded backoff retry helpers and `attempt_retry` Watch event contract (L4). */
import type { NormalizedModelRetryPolicy } from '../definitions/profile.js';
import {
  ModelError,
  RETRYABLE_MODEL_CODES,
  type RetryableModelCode,
} from '../errors/modelError.js';
import { publicDiagnostics } from '../llm/attempt.js';
import { callLater, type Timer } from '../util/time.js';
import type { RequestPurpose } from './context/request.js';

/** 17th `WatchStream` event emitted after a failed attempt commits and immediately before backoff sleep. */
export type AttemptRetryWatchEvent = {
  readonly type: 'attempt_retry';
  readonly commitSeq: number;
  readonly conversationId: string;
  readonly turnId?: string;
  readonly requestRef: string;
  readonly purpose: RequestPurpose;
  readonly model: string;
  readonly failedAttempt: number;
  readonly nextAttempt: number;
  readonly maxAttempts: number;
  readonly delayMs: number;
  readonly code: RetryableModelCode;
  readonly hadDelta: boolean;
  readonly details?: Record<string, unknown>;
};

export type RetrySleepResult = 'elapsed' | 'aborted' | 'deadline';

/** Closed-set eligibility check: only retryable `ModelError` whose code is in `RETRYABLE_MODEL_CODES`. */
export function isRetryableModelError(
  error: unknown,
): error is ModelError & { readonly code: RetryableModelCode } {
  return error instanceof ModelError
    && error.retryable === true
    && RETRYABLE_MODEL_CODES.has(error.code);
}

/** Compute bounded exponential backoff with equal jitter `[0.5, 1.0)` honoring `Retry-After`. */
export function computeRetryDelayMs(
  policy: NormalizedModelRetryPolicy,
  failedAttempt: number,
  retryAfterMs = 0,
): number {
  const shift = Math.min(30, Math.max(0, failedAttempt - 1));
  const multiplier = 2 ** shift;
  const rawExp = policy.initialDelayMs === 0
    ? 0
    : policy.initialDelayMs >= policy.maxDelayMs / multiplier
      ? policy.maxDelayMs
      : policy.initialDelayMs * multiplier;
  const expBase = Math.min(policy.maxDelayMs, rawExp);
  const jittered = expBase === 0 ? 0 : Math.floor(expBase * (0.5 + 0.5 * Math.random()));
  const hint = typeof retryAfterMs === 'number' && Number.isSafeInteger(retryAfterMs) && retryAfterMs > 0
    ? retryAfterMs
    : 0;
  return Math.min(policy.maxDelayMs, Math.max(jittered, hint));
}

/** Sleep for `delayMs` with 0ms preemption on any `AbortSignal` or optional `deadlineMs` ceiling. */
export function sleepRetryBackoff(
  delayMs: number,
  signals: readonly AbortSignal[],
  deadlineMs?: number,
): Promise<RetrySleepResult> {
  for (const sig of signals) {
    if (sig.aborted) return Promise.resolve('aborted');
  }
  if (deadlineMs !== undefined && deadlineMs <= 0) {
    return Promise.resolve('deadline');
  }
  if (delayMs <= 0) {
    return Promise.resolve('elapsed');
  }

  return new Promise<RetrySleepResult>(resolve => {
    let settled = false;
    let sleepTimer: Timer | undefined;
    let deadlineTimer: Timer | undefined;

    const cleanup = (): void => {
      sleepTimer?.cancel();
      sleepTimer = undefined;
      deadlineTimer?.cancel();
      deadlineTimer = undefined;
      for (const sig of signals) {
        sig.removeEventListener('abort', onAbort);
      }
    };

    const finish = (outcome: RetrySleepResult): void => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve(outcome);
    };

    const onAbort = (): void => finish('aborted');
    for (const sig of signals) {
      sig.addEventListener('abort', onAbort, { once: true });
    }
    if (deadlineMs !== undefined) {
      deadlineTimer = callLater(deadlineMs, () => finish('deadline'));
    }
    sleepTimer = callLater(delayMs, () => finish('elapsed'));
  });
}

/** Construct a sanitized `attempt_retry` Watch event (`turnId` omitted for non-turn purposes, `details` omitted when empty). */
export function buildAttemptRetryEvent(params: {
  readonly commitSeq: number;
  readonly conversationId: string;
  readonly turnId?: string;
  readonly requestRef: string;
  readonly purpose: RequestPurpose;
  readonly model: string;
  readonly failedAttempt: number;
  readonly maxAttempts: number;
  readonly delayMs: number;
  readonly code: RetryableModelCode;
  readonly hadDelta: boolean;
  readonly rawDetails?: unknown;
}): AttemptRetryWatchEvent {
  const sanitized = publicDiagnostics(params.code, params.rawDetails);
  const includeTurnId = params.purpose === 'turn' && typeof params.turnId === 'string' && params.turnId.length > 0;
  return {
    type: 'attempt_retry',
    commitSeq: params.commitSeq,
    conversationId: params.conversationId,
    ...(includeTurnId ? { turnId: params.turnId } : {}),
    requestRef: params.requestRef,
    purpose: params.purpose,
    model: params.model,
    failedAttempt: params.failedAttempt,
    nextAttempt: params.failedAttempt + 1,
    maxAttempts: params.maxAttempts,
    delayMs: params.delayMs,
    code: params.code,
    hadDelta: params.purpose === 'turn' ? params.hadDelta : false,
    ...(sanitized === undefined ? {} : { details: sanitized as Record<string, unknown> }),
  };
}
