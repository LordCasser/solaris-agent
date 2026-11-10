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

/** One JSON value's canonical form: sorted object keys, no whitespace.

    Declarations and journal values are validated JSON data (plain objects,
    arrays, strings, safe integers, booleans and null), so the serialization
    only has to fix key order and separators to make two spellings compare.
    A non-finite number is not JSON data: it refuses like `Journal.append`
    does instead of spelling a stand-in. */
export function canonicalJson(value: unknown): string {
  if (value === null) return 'null';
  if (value === undefined) return 'undefined';
  if (typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'number' || typeof value === 'boolean') {
    if (typeof value === 'number' && !Number.isFinite(value)) throw new TypeError('non-finite number');
    return String(value);
  }
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  const record = value as Record<string, unknown>;
  const keys = Object.keys(record).sort();
  return `{${keys.map(key => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(',')}}`;
}

/** Whether two JSON values agree, whatever order their object keys were written in.

    The journal can hold one logical value under two ids — a branch's sidecar
    selection and the node that carried it — as separate objects rebuilt from
    separate reads, so identity says nothing and only the content decides. */
export function sameJson(left: unknown, right: unknown): boolean {
  return canonicalJson(left) === canonicalJson(right);
}
