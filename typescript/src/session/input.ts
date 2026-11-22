/** Business input admission: request id shape and the minimal content contract. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';

/** Where an interactive input should enter the main conversation. */
export type SubmitMode = 'followUp' | 'steer' | 'interrupt';

/** Host-authenticated delivery identity. The session principal is a different fact. */
export type Submitter = Readonly<{ namespace: string; id: string }>;

/** New-input admission options; accepted request ids keep their original facts.

    An `interrupt` requires the original main `turnId`. Other modes omit it.
    `submitter` is accepted only on a new interactive `followUp`. It is not a
    body field: callers pass the identity they already authenticated. */
export type SubmitOptions = { branchId?: string; turnId?: string; mode?: SubmitMode; submitter?: Submitter };

/** Whether `value` is exactly two non-empty strings, with no other own keys. */
export function validSubmitter(value: unknown): value is Submitter {
  if (!isJsonObject(value)) return false;
  const keys = Object.keys(value);
  if (keys.length !== 2 || !keys.includes('namespace') || !keys.includes('id')) return false;
  return typeof value.namespace === 'string' && value.namespace !== ''
    && typeof value.id === 'string' && value.id !== '';
}

/** Copy one carried submitter. Absence stays absent; every other shape is invalid. */
function copySubmitter(value: unknown): Submitter {
  if (!validSubmitter(value)) throw new ServiceError('invalid-submitter');
  return { namespace: value.namespace, id: value.id };
}

/** The submitter carried by this attempt, if the caller supplied the field.

    A non-object options value and an omitted or undefined field carry nothing,
    so a replay can ignore them before any other option is judged. */
export function carriedSubmitter(options: unknown): Submitter | undefined {
  if (!isJsonObject(options) || !Object.hasOwn(options, 'submitter') || options.submitter === undefined) return undefined;
  return copySubmitter(options.submitter);
}

const REQUEST_ID = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/;

/** Validate one external request id and its content before admission. */
export function validateInput(requestId: unknown, content: unknown): void {
  validateRequestId(requestId);
  if (typeof content !== 'string' || !content) throw new ServiceError('invalid-input');
}

/** Validate one external request id alone, without any content contract.

    A read of an already admitted input addresses it by this same format, so
    the shape rule has exactly one home. */
export function validateRequestId(requestId: unknown): void {
  if (typeof requestId !== 'string' || requestId === '.' || requestId === '..') throw new ServiceError('invalid-request-id');
  if (!REQUEST_ID.test(requestId)) throw new ServiceError('invalid-request-id');
}
