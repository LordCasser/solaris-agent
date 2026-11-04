/** UUID helpers: opaque record references and session-id shape. */
import { randomUUID } from 'node:crypto';

const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;

/** Return a fresh lowercase UUID string for a record reference. */
export function newRef(): string {
  return randomUUID();
}

/** Return true when the value is a lowercase UUID string. */
export function isUuid(value: unknown): value is string {
  return typeof value === 'string' && UUID.test(value);
}
