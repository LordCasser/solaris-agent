/** Attempt journal identity: key construction, parsing and mixed-key resolution.

    The journal stores one record per attempt under `attempt:<requestRef>:<number>`.
    The number is the attempt's own ordinal, so a retry writes a second record
    instead of replacing the first one. This module owns that key identity only:
    the attempt record's fields stay in [llm/attempt.ts](../llm/attempt.ts)
    and are validated by the surface read that consumes them.

    Older journals use `attempt:<requestRef>` with no ordinal. Those keys stay
    readable — the ordinal then comes from the record's own `number` and the id
    has nothing to check — because every writer has switched to the suffixed
    form and the bare form only survives in already-persisted volumes.
    A mixed journal can therefore hold both forms for one identity: the suffixed
    record wins, a superseded pending form is not a fact, and two settled forms
    that disagree are damage rather than a silent choice between them. */
import { isDeepStrictEqual } from 'node:util';
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';

/** Journal id prefix of one attempt record. */
export const ATTEMPT_PREFIX = 'attempt:';

/** One attempt identity read off its journal id; a legacy id has no ordinal. */
export type AttemptKey = { requestRef: string; number: number | null };

/** One journal form of an attempt; the reader validates the value it carries. */
type AttemptForm<T> = { id: string; value: T };

/** One attempt form together with the identity it resolved to. */
export type IdentifiedAttempt<T> = AttemptForm<T> & { requestRef: string; number: number };

/** Journal id of one attempt: its frozen request reference and its ordinal. */
export function attemptKey(requestRef: string, number: number): string {
  return `${ATTEMPT_PREFIX}${requestRef}:${number}`;
}

/** Parse one attempt journal id.

    Returns null when the id is not an attempt id or its ordinal is malformed.
    A legacy `attempt:<requestRef>` id has no ordinal of its own: `number` is
    then null and the caller reads it from the record instead. The ordinal is
    split at the last colon, so a request reference that itself contains a
    colon still separates from its trailing number. */
export function parseAttemptKey(id: string): AttemptKey | null {
  if (!id.startsWith(ATTEMPT_PREFIX)) return null;
  const rest = id.slice(ATTEMPT_PREFIX.length);
  const colon = rest.lastIndexOf(':');
  if (colon < 0) return rest === '' ? null : { requestRef: rest, number: null };
  const requestRef = rest.slice(0, colon);
  if (requestRef === '') return null;
  const ordinal = rest.slice(colon + 1);
  if (!/^[1-9][0-9]*$/.test(ordinal)) return null;
  const number = Number(ordinal);
  if (!Number.isSafeInteger(number)) return null;
  return { requestRef, number };
}

/** One form per attempt identity, resolving the two key shapes of a mixed journal.

    A code-version switch can leave the old unsuffixed key with a pending
    record while the same attempt's terminal lands under the new key. Grouping
    by (requestRef, number) keeps the attempt counted once; the suffixed form is
    authoritative. Two settled forms that differ are corrupt-session: picking
    one silently would change the totals a caller reads. */
export function uniqueAttemptForms<T extends { status?: unknown }, F extends IdentifiedAttempt<T>>(forms: readonly F[]): F[] {
  const groups = new Map<string, F[]>();
  for (const form of forms) {
    const id = JSON.stringify([form.requestRef, form.number]);
    const group = groups.get(id);
    if (group === undefined) groups.set(id, [form]);
    else group.push(form);
  }
  return [...groups.values()].map(group => authoritative(group));
}

/** Every authoritative attempt of one frozen request, oldest first.

    One frozen request can own several sends — a resume continues the same
    reference at the next ordinal — and the journal stores each under its own
    key. The ordinal, not the physical row order, is what orders them, and
    `uniqueAttemptForms` is what keeps an attempt recorded under both key
    shapes counted once. Readers asking what this request's last attempt
    decided start here instead of scanning rows again. */
export function requestAttempts(records: ReadonlyMap<string, unknown>, requestRef: string): IdentifiedAttempt<Record<string, unknown>>[] {
  const forms: IdentifiedAttempt<Record<string, unknown>>[] = [];
  for (const id of records.keys()) {
    const parsed = parseAttemptKey(id);
    if (parsed === null || parsed.requestRef !== requestRef) continue;
    const value = records.get(id);
    if (!isJsonObject(value)) continue;
    const number = parsed.number ?? (typeof value.number === 'number' ? value.number : 0);
    if (!Number.isSafeInteger(number) || number < 1) continue;
    forms.push({ id, value, requestRef, number });
  }
  return uniqueAttemptForms(forms).sort((left, right) => left.number - right.number);
}

/** The authoritative form of one attempt identity; a superseded pending form is dropped. */
function authoritative<T extends { status?: unknown }, F extends AttemptForm<T>>(forms: readonly F[]): F {
  const chosen = forms.find(form => suffixed(form.id)) ?? forms[0];
  if (chosen === undefined) throw corrupt();
  for (const form of forms) {
    if (form === chosen) continue;
    if (pending(chosen.value) || pending(form.value)) continue;
    if (!isDeepStrictEqual(chosen.value, form.value)) throw corrupt();
  }
  return chosen;
}

/** Whether one id carries an ordinal of its own (the new key shape). */
function suffixed(id: string): boolean {
  const key = parseAttemptKey(id);
  return key !== null && key.number !== null;
}

/** Whether one validated attempt record still awaits its outcome. */
function pending(value: { status?: unknown }): boolean {
  return value.status === 'pending';
}

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}
