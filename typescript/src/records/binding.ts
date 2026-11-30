/** Binding record: the session's implementation-binding snapshots.

    One journal key holds the whole binding history as append-only revisions:
    the initial batch records the hash the session was created under, and
    every accepted rebind appends the newly accepted deployment binding.
    `Journal` exposes the latest revision through `records` (what a cold
    replay reads) and keeps every earlier revision addressable through
    `versions()`, so the initial record survives each rebind. The hash values
    themselves are computed at server assembly ([surface/implementation](../surface/implementation.ts));
    this module owns only the record shape. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';

/** Journal id of the one implementation-binding record. */
export const BINDING_KEY = 'binding';

/** One binding snapshot: the accepted bound hash and what was deployed. */
export type BindingRecord = { boundHash: string; availableHash: string; boundAt: string };

const SNAPSHOT_FIELDS: readonly string[] = ['boundHash', 'availableHash', 'boundAt'];

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** One binding snapshot: the accepted bound hash and what was deployed. */
export function bindingRecord(availableHash: string, at: string): BindingRecord {
  return { boundHash: availableHash, availableHash, boundAt: at };
}

/** Validate one replayed binding record; deviations are corruption. */
export function checkedBinding(value: unknown): BindingRecord {
  if (!isJsonObject(value)) throw corrupt();
  for (const field of SNAPSHOT_FIELDS) {
    const item = value[field];
    if (typeof item !== 'string' || item === '') throw corrupt();
  }
  return value as unknown as BindingRecord;
}
