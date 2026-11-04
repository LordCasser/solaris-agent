/** Business input admission: request id shape and the minimal content contract. */
import { ServiceError } from '../errors/serviceError.js';

const REQUEST_ID = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/;

/** Validate one external request id and its content before admission. */
export function validateInput(requestId: unknown, content: unknown): void {
  if (typeof requestId !== 'string' || requestId === '.' || requestId === '..') throw new ServiceError('invalid-request-id');
  if (!REQUEST_ID.test(requestId)) throw new ServiceError('invalid-request-id');
  if (typeof content !== 'string' || !content) throw new ServiceError('invalid-input');
}
