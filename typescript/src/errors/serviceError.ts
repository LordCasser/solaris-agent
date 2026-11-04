/** Stable public service error with an HTTP-neutral status hint. */
export class ServiceError extends Error {
  constructor(readonly code: string, readonly status = 400, readonly details?: Record<string, unknown>) {
    super(code);
    this.name = 'ServiceError';
  }
}
