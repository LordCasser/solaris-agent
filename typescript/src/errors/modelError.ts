/** Model protocol failure classification; retry policy belongs to core/model. */
export class ModelError extends Error {
  constructor(readonly code: string, readonly retryable = false, readonly retryAfterMs = 0) {
    super(code);
    this.name = 'ModelError';
  }
}
