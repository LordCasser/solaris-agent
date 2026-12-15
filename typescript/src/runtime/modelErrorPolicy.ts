/** Unified runtime model error policy (`AgentServerOptions.modelErrorPolicy`), startup validation,
 *  immutable context snapshotting, `defaultDecision` computation, and fail-closed hard-guard enforcement (L4). */
import type { NormalizedModelRetryPolicy } from '../definitions/profile.js';
import type { ProviderType } from '../definitions/provider.js';
import {
  ModelError,
  type ModelErrorDetails,
  type UpstreamRawError,
} from '../errors/modelError.js';
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';
import type { RequestPurpose } from './context/request.js';
import { computeRetryDelayMs, isRetryableModelError } from './modelRetry.js';

/** Precomputed built-in SDK decision exposed on `ModelErrorContext.defaultDecision`. */
export type DefaultModelErrorDecision =
  | { readonly action: 'retry'; readonly delayMs: number }
  | { readonly action: 'compact_and_retry' }
  | { readonly action: 'fail' };

/** Closed 4-action decision returned by a synchronous `ResolveModelErrorPolicy` callback. */
export type ModelErrorDecision =
  | { readonly action: 'default' }
  | { readonly action: 'retry'; readonly delayMs?: number }
  | { readonly action: 'compact_and_retry' }
  | { readonly action: 'fail' };

/** Read-only, unstripped, deep-frozen error snapshot passed to `modelErrorPolicy`. */
export type ModelErrorSnapshot = {
  readonly code: string;
  readonly message: string;
  readonly retryable: boolean;
  readonly retryAfterMs: number;
  readonly details?: Readonly<ModelErrorDetails> & Readonly<Record<string, unknown>>;
  readonly raw?: Readonly<UpstreamRawError>;
};

/** Secret-free, deeply frozen context passed to `ResolveModelErrorPolicy` outside `commitMutex`. */
export type ModelErrorContext = {
  readonly sessionId: string;
  readonly conversationId: string;
  readonly turnId?: string;
  readonly profileId: string;
  readonly purpose: RequestPurpose;
  readonly requestRef: string;
  readonly model: string;
  readonly providerId: string;
  readonly protocol: ProviderType;
  readonly attemptNumber: number;
  readonly maxAttempts: number;
  readonly hadDelta: boolean;
  readonly retryOnMidStream: boolean;
  readonly overflowCompacted: boolean;
  readonly compactionAvailable: boolean;
  readonly error: ModelErrorSnapshot;
  readonly defaultDecision: DefaultModelErrorDecision;
};

/** Synchronous pure callback overriding default model error handling within SDK hard safety ceilings. */
export type ResolveModelErrorPolicy = (ctx: ModelErrorContext) => ModelErrorDecision;

/** Runtime-only model error policy configured on `AgentServerOptions.modelErrorPolicy`. */
export type ModelErrorPolicy = 'default' | ResolveModelErrorPolicy;

export const DEFAULT_MODEL_ERROR_POLICY = 'default' as const;

export type ModelErrorPolicyInvalidReason =
  | 'callback-threw'
  | 'async-callback'
  | 'invalid-decision';

export type EffectiveModelErrorOutcome =
  | { readonly action: 'retry'; readonly delayMs: number }
  | { readonly action: 'compact_and_retry' }
  | { readonly action: 'fail' }
  | { readonly action: 'turn-duration-exceeded' }
  | {
      readonly action: 'invalid-policy';
      readonly reason: ModelErrorPolicyInvalidReason;
      readonly error: ServiceError;
    };

export type EvaluateModelErrorPolicyParams = {
  readonly policy: ModelErrorPolicy;
  readonly sessionId: string;
  readonly conversationId: string;
  readonly turnId?: string;
  readonly profileId: string;
  readonly purpose: RequestPurpose;
  readonly requestRef: string;
  readonly model: string;
  readonly providerId: string;
  readonly protocol: ProviderType;
  readonly attemptNumber: number;
  readonly retryPolicy: NormalizedModelRetryPolicy;
  readonly hadDelta: boolean;
  readonly overflowCompacted: boolean;
  readonly compactionConfigured: boolean;
  readonly hasModelCallBudget: boolean;
  readonly getRemainingTurnMs?: () => number | undefined;
  readonly error: ModelError;
};

function isAsyncFunction(value: unknown): boolean {
  if (typeof value !== 'function') return false;
  const ctorName = (value as { constructor?: { name?: unknown } }).constructor?.name;
  if (ctorName === 'AsyncFunction' || ctorName === 'AsyncGeneratorFunction') return true;
  const tag = Object.prototype.toString.call(value);
  return tag === '[object AsyncFunction]' || tag === '[object AsyncGeneratorFunction]';
}

/** Synchronously validate `AgentServerOptions.modelErrorPolicy` before touching disk, locks, MCP, or `SkillLoader`. */
export function validateModelErrorPolicy(value: unknown): ModelErrorPolicy {
  if (value === undefined || value === DEFAULT_MODEL_ERROR_POLICY) {
    return DEFAULT_MODEL_ERROR_POLICY;
  }
  if (typeof value === 'function' && !isAsyncFunction(value)) {
    return value as ResolveModelErrorPolicy;
  }
  throw new ServiceError('invalid-server-config', 400, { field: 'modelErrorPolicy' });
}

function deepFreezeCloneValue(value: unknown, seen: Map<object, unknown>): unknown {
  if (value === null || typeof value !== 'object') {
    return value;
  }
  if (seen.has(value)) {
    return seen.get(value);
  }
  if (Array.isArray(value)) {
    const copy: unknown[] = [];
    seen.set(value, copy);
    for (let i = 0; i < value.length; i += 1) {
      copy.push(deepFreezeCloneValue(value[i], seen));
    }
    return Object.freeze(copy);
  }
  if (value instanceof Date) {
    return Object.freeze(new Date(value.getTime()));
  }
  const copy: Record<string, unknown> = {};
  seen.set(value, copy);
  for (const key of Object.keys(value as Record<string, unknown>)) {
    const prop = (value as Record<string, unknown>)[key];
    if (prop !== undefined) {
      copy[key] = deepFreezeCloneValue(prop, seen);
    }
  }
  return Object.freeze(copy);
}

function buildErrorSnapshot(error: ModelError): ModelErrorSnapshot {
  const clonedDetails = error.details !== undefined && isJsonObject(error.details)
    ? (deepFreezeCloneValue(error.details, new Map<object, unknown>()) as
        Readonly<ModelErrorDetails> & Readonly<Record<string, unknown>>)
    : undefined;
  const clonedRaw = error.raw !== undefined && isJsonObject(error.raw)
    ? (deepFreezeCloneValue(error.raw, new Map<object, unknown>()) as Readonly<UpstreamRawError>)
    : undefined;
  const retryAfterMs = typeof error.retryAfterMs === 'number'
    && Number.isSafeInteger(error.retryAfterMs)
    && error.retryAfterMs > 0
    ? error.retryAfterMs
    : 0;
  return Object.freeze({
    code: error.code,
    message: typeof error.message === 'string' ? error.message : error.code,
    retryable: isRetryableModelError(error),
    retryAfterMs,
    ...(clonedDetails === undefined ? {} : { details: clonedDetails }),
    ...(clonedRaw === undefined ? {} : { raw: clonedRaw }),
  });
}

/** Pure Step 2 computation of the SDK's built-in `defaultDecision` with zero side effects. */
export function computeDefaultModelErrorDecision(params: {
  readonly purpose: RequestPurpose;
  readonly error: ModelError;
  readonly retryPolicy: NormalizedModelRetryPolicy;
  readonly attemptNumber: number;
  readonly hadDelta: boolean;
  readonly overflowCompacted: boolean;
  readonly compactionConfigured: boolean;
  readonly hasModelCallBudget: boolean;
  readonly remainingTurnMs?: number;
}): DefaultModelErrorDecision {
  const {
    purpose,
    error,
    retryPolicy,
    attemptNumber,
    hadDelta,
    overflowCompacted,
    compactionConfigured,
    hasModelCallBudget,
    remainingTurnMs,
  } = params;
  const isTurn = purpose === 'turn';
  const effectiveHadDelta = isTurn ? hadDelta : false;
  const effectiveOverflowCompacted = isTurn ? overflowCompacted : false;
  const compactionAvailable = isTurn && !effectiveOverflowCompacted && compactionConfigured;

  if (
    isTurn
    && error.code === 'context-overflow'
    && compactionAvailable
    && hasModelCallBudget
    && (remainingTurnMs === undefined || remainingTurnMs > 0)
  ) {
    return Object.freeze({ action: 'compact_and_retry' as const });
  }

  if (
    isRetryableModelError(error)
    && attemptNumber < retryPolicy.maxAttempts
    && !(effectiveHadDelta && !retryPolicy.retryOnMidStream)
    && (!isTurn || hasModelCallBudget)
  ) {
    const delayMs = computeRetryDelayMs(retryPolicy, attemptNumber, error.retryAfterMs);
    if (!isTurn || remainingTurnMs === undefined || delayMs < remainingTurnMs) {
      return Object.freeze({ action: 'retry' as const, delayMs });
    }
    return Object.freeze({ action: 'fail' as const });
  }

  return Object.freeze({ action: 'fail' as const });
}

function invalidPolicyOutcome(reason: ModelErrorPolicyInvalidReason): EffectiveModelErrorOutcome {
  return {
    action: 'invalid-policy',
    reason,
    error: new ServiceError('invalid-model-error-policy', 400, { reason }),
  };
}

/** Evaluate `modelErrorPolicy` outside `commitMutex`, isolating callback faults fail-closed and enforcing all SDK hard safety invariants. */
export function evaluateModelErrorPolicy(params: EvaluateModelErrorPolicyParams): EffectiveModelErrorOutcome {
  const {
    policy,
    sessionId,
    conversationId,
    turnId,
    profileId,
    purpose,
    requestRef,
    model,
    providerId,
    protocol,
    attemptNumber,
    retryPolicy,
    hadDelta,
    overflowCompacted,
    compactionConfigured,
    hasModelCallBudget,
    getRemainingTurnMs,
    error,
  } = params;

  const isTurn = purpose === 'turn';
  const effectiveHadDelta = isTurn ? hadDelta : false;
  const effectiveOverflowCompacted = isTurn ? overflowCompacted : false;
  const compactionAvailable = isTurn && !effectiveOverflowCompacted && compactionConfigured;
  const initialRemainingMs = isTurn ? getRemainingTurnMs?.() : undefined;

  const defaultDecision = computeDefaultModelErrorDecision({
    purpose,
    error,
    retryPolicy,
    attemptNumber,
    hadDelta: effectiveHadDelta,
    overflowCompacted: effectiveOverflowCompacted,
    compactionConfigured,
    hasModelCallBudget,
    remainingTurnMs: initialRemainingMs,
  });

  // Zero-overhead fast path for default policy (no snapshot / context cloning or freezing).
  if (policy === DEFAULT_MODEL_ERROR_POLICY) {
    return defaultDecision;
  }

  const includeTurnId = isTurn && typeof turnId === 'string' && turnId.length > 0;
  const ctx: ModelErrorContext = Object.freeze({
    sessionId,
    conversationId,
    ...(includeTurnId ? { turnId } : {}),
    profileId,
    purpose,
    requestRef,
    model,
    providerId,
    protocol,
    attemptNumber,
    maxAttempts: retryPolicy.maxAttempts,
    hadDelta: effectiveHadDelta,
    retryOnMidStream: retryPolicy.retryOnMidStream,
    overflowCompacted: effectiveOverflowCompacted,
    compactionAvailable,
    error: buildErrorSnapshot(error),
    defaultDecision,
  });

  let effectiveAction: 'retry' | 'compact_and_retry' | 'fail';
  let hasCustomDelayMs = false;
  let customDelayMs = 0;

  // Wrap both callback invocation and return-value inspection so hostile getters or Proxy traps
  // on `.then` / `Object.keys` / `.action` / `.delayMs` fail closed as `callback-threw`.
  try {
    const rawDecision: unknown = policy(ctx);

    if ((typeof rawDecision === 'object' || typeof rawDecision === 'function') && rawDecision !== null) {
      const thenFn = (rawDecision as { then?: unknown }).then;
      if (typeof thenFn === 'function') {
        // Attach a no-op rejection handler so an accidental rejected Promise never causes an unhandledRejection crash.
        try {
          (thenFn as (onFulfilled: () => void, onRejected: () => void) => unknown).call(
            rawDecision,
            () => undefined,
            () => undefined,
          );
        } catch {
          // Ignore misbehaving custom thenables.
        }
        return invalidPolicyOutcome('async-callback');
      }
    }

    if (!isJsonObject(rawDecision)) {
      return invalidPolicyOutcome('invalid-decision');
    }

    const action = rawDecision.action;
    const keys = Object.keys(rawDecision);

    if (action === 'default') {
      if (keys.some(key => key !== 'action')) {
        return invalidPolicyOutcome('invalid-decision');
      }
      effectiveAction = defaultDecision.action;
      if (defaultDecision.action === 'retry') {
        hasCustomDelayMs = true;
        customDelayMs = defaultDecision.delayMs;
      }
    } else if (action === 'fail') {
      if (keys.some(key => key !== 'action')) {
        return invalidPolicyOutcome('invalid-decision');
      }
      effectiveAction = 'fail';
    } else if (action === 'compact_and_retry') {
      if (keys.some(key => key !== 'action')) {
        return invalidPolicyOutcome('invalid-decision');
      }
      effectiveAction = 'compact_and_retry';
    } else if (action === 'retry') {
      if (keys.some(key => key !== 'action' && key !== 'delayMs')) {
        return invalidPolicyOutcome('invalid-decision');
      }
      const hasDelayProp = Object.hasOwn(rawDecision, 'delayMs');
      const rawDelay = hasDelayProp ? rawDecision.delayMs : undefined;
      if (hasDelayProp && rawDelay !== undefined) {
        if (typeof rawDelay !== 'number' || !Number.isSafeInteger(rawDelay) || rawDelay < 0) {
          return invalidPolicyOutcome('invalid-decision');
        }
        hasCustomDelayMs = true;
        customDelayMs = Math.min(rawDelay === 0 ? 0 : rawDelay, retryPolicy.maxDelayMs);
      }
      effectiveAction = 'retry';
    } else {
      return invalidPolicyOutcome('invalid-decision');
    }
  } catch {
    return invalidPolicyOutcome('callback-threw');
  }

  const effectiveDelayMs = effectiveAction !== 'retry'
    ? 0
    : hasCustomDelayMs
      ? customDelayMs
      : defaultDecision.action === 'retry'
        ? defaultDecision.delayMs
        : computeRetryDelayMs(retryPolicy, attemptNumber, error.retryAfterMs);

  // Step 4: Enforce hard SDK safety invariants (CANNOT be bypassed by any custom policy).
  if (effectiveAction === 'retry') {
    if (attemptNumber >= retryPolicy.maxAttempts) {
      return { action: 'fail' };
    }
    if (effectiveHadDelta && !retryPolicy.retryOnMidStream) {
      return { action: 'fail' };
    }
    if (isTurn && !hasModelCallBudget) {
      return { action: 'fail' };
    }
    if (isTurn) {
      const remainingMs = getRemainingTurnMs?.();
      if (remainingMs !== undefined) {
        if (remainingMs <= 0) {
          return { action: 'turn-duration-exceeded' };
        }
        if (remainingMs <= effectiveDelayMs) {
          return { action: 'fail' };
        }
      }
    }
    return { action: 'retry', delayMs: effectiveDelayMs };
  }

  if (effectiveAction === 'compact_and_retry') {
    if (!compactionAvailable) {
      return { action: 'fail' };
    }
    if (!hasModelCallBudget) {
      return { action: 'fail' };
    }
    const remainingMs = getRemainingTurnMs?.();
    if (remainingMs !== undefined && remainingMs <= 0) {
      return { action: 'turn-duration-exceeded' };
    }
    return { action: 'compact_and_retry' };
  }

  return { action: 'fail' };
}
