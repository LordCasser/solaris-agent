/** Closed 7-value attribution enum for `transport` model failures. */
export const TRANSPORT_SOURCES = [
  'send-exception',
  'http-response-5xx',
  'sse-error-token',
  'sse-embedded-status',
  'non-sse-error-token',
  'non-sse-embedded-status',
  'stream-read-exception',
] as const;

export type TransportSource = (typeof TRANSPORT_SOURCES)[number];

/** Bounded prose-free attribution payload attached to `ModelError('transport').details.transport`. */
export type TransportDiagnostic = {
  source: TransportSource;
  /** Milliseconds since this `stream()` began (`0..=86_400_000`). */
  elapsedMs: number;
  /** Raw bytes the protocol had already counted (`0..=67_108_864`). Absent when it had no counter. */
  bytes?: number;
  /** Integer 500–599. Only the HTTP 5xx and embedded-status sources carry it. */
  status?: number;
};

/** Closed set of model error codes eligible for automatic in-step retry (`Profile.limits.modelRetry`). */
export const RETRYABLE_MODEL_CODE_LIST = [
  'transport',
  'rate-limit',
  'incomplete-stream',
  'stream-idle-timeout',
] as const;

export type RetryableModelCode = (typeof RETRYABLE_MODEL_CODE_LIST)[number];

export const RETRYABLE_MODEL_CODES: ReadonlySet<string> = new Set(RETRYABLE_MODEL_CODE_LIST);

/** Bounded structured upstream error attribution attached to `ModelError.details.upstream`. */
export type UpstreamDiagnostic = {
  /** Upstream error type token when it matches the safe ASCII token shape. */
  type?: string;
  /** Upstream error code token when it matches the safe ASCII token shape and differs from `type`. */
  code?: string;
  /** Trimmed upstream error message cut to 4096 UTF-8 bytes on a UTF-8 codepoint boundary (unredacted). */
  message?: string;
  /** Present on wire-level `ModelError` diagnostics only when the 4096-byte bound cut the message. */
  truncated?: true;
};

/** Closed 16-value prose-free attribution enum for `invalid-stream` model failures (v0.16.0). */
export const INVALID_STREAM_REASONS = [
  'malformed-json',
  'non-object-frame',
  'invalid-choices',
  'invalid-delta',
  'invalid-tool-call',
  'conflicting-tool-identity',
  'incomplete-tool-call',
  'duplicate-tool-id',
  'tool-call-limit',
  'disallowed-tool-call',
  'legacy-function-call',
  'invalid-content-block',
  'unexpected-post-terminal-output',
  'empty-tool-stop',
  'invalid-result-shape',
  'missing-response-body',
] as const;

export type InvalidStreamReason = (typeof INVALID_STREAM_REASONS)[number];

export const INVALID_STREAM_REASON_SET: ReadonlySet<string> = new Set(INVALID_STREAM_REASONS);

/** Wire-derived diagnostic of the failure `code` already names; bounded and never
    changes the classification or retryability. */
export type ModelErrorDetails = {
  upstream?: UpstreamDiagnostic;
  transport?: TransportDiagnostic;
  elapsedMs?: number;
  bytes?: number;
  limit?: number;
  status?: number;
  retryAfterMs?: number;
  code?: string;
  reason?: InvalidStreamReason;
};

/** Bounded, unredacted raw upstream error snapshot attached orthogonally to `ModelError.raw`.
 *  Passed directly in memory to `modelErrorPolicy` and direct `ModelError` catchers without
 *  altering persisted `publicDiagnostics(code, details)`. */
export type UpstreamRawError = {
  readonly httpStatus?: number;
  readonly contentType?: string;
  readonly retryAfter?: string;
  readonly requestId?: string;
  readonly body?: string;
  readonly truncated?: boolean;
  readonly json?: unknown;
  readonly cause?: string;
};

/** Model protocol failure classification; retry policy belongs to runtime/execution. */
export class ModelError extends Error {
  constructor(
    readonly code: string,
    readonly retryable = false,
    readonly retryAfterMs = 0,
    readonly details?: ModelErrorDetails,
    readonly raw?: UpstreamRawError,
  ) {
    super(code);
    this.name = 'ModelError';
  }
}
