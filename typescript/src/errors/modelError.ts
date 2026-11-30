/** What a frame no bucket placed still reports about the upstream failure. */
export type UpstreamDiagnostic = {
  /** `error.type`, only when it already looks like a code and not like prose. */
  type?: string;
  /** `error.message` cut to 512 UTF-8 bytes on a character boundary. */
  message?: string;
  /** Present only when the bound actually cut the message. */
  truncated?: true;
};

/** Wire-derived diagnostic of the failure `code` already names; it never
    carries the response body and never changes the classification. */
export type ModelErrorDetails = { upstream?: UpstreamDiagnostic };

/** Model protocol failure classification; retry policy belongs to runtime/execution. */
export class ModelError extends Error {
  constructor(readonly code: string, readonly retryable = false, readonly retryAfterMs = 0, readonly details?: ModelErrorDetails) {
    super(code);
    this.name = 'ModelError';
  }
}
