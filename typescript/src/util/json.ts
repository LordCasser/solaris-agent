/** JSON value helpers that carry no business rules of their own. */
import { ServiceError } from '../errors/serviceError.js';

/** Return an independent copy of a JSON-compatible value. */
export function clone<T>(value: T): T {
  return JSON.parse(JSON.stringify(value)) as T;
}

/** Narrow an untrusted value to a JSON object (arrays and null are not objects). */
export function isJsonObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** Reject unknown keys on a declaration; the caller supplies its stable error code. */
export function onlyKeys(value: Record<string, unknown>, allowed: readonly string[], code: string): void {
  if (Object.keys(value).some(key => !allowed.includes(key))) throw new ServiceError(code);
}
