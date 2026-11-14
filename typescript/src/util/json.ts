/** JSON value helpers that carry no business rules of their own. */
import { ServiceError } from '../errors/serviceError.js';

/** Return an independent copy of a JSON-compatible value. */
export function clone<T>(value: T): T {
  return JSON.parse(JSON.stringify(value)) as T;
}

/** Unpaired surrogates have no UTF-8 form. `JSON.stringify` would still escape them as `\uDXXX`. */
function unpairedSurrogate(text: string): boolean {
  for (let index = 0; index < text.length; index += 1) {
    const unit = text.charCodeAt(index);
    if (unit < 0xD800 || unit > 0xDFFF) continue;
    const next = text.charCodeAt(index + 1);
    if (unit <= 0xDBFF && next >= 0xDC00 && next <= 0xDFFF) {
      index += 1;
      continue;
    }
    return true;
  }
  return false;
}

/** Whether `value` carries a primitive internal slot.

    `valueOf` reads the slot and does not consult an own hook. A throw means
    `value` does not have that brand. */
function boxedKind(value: object): 'number' | 'string' | 'boolean' | undefined {
  try {
    if (typeof Number.prototype.valueOf.call(value) === 'number') return 'number';
  } catch { /* not a Number */ }
  try {
    if (typeof String.prototype.valueOf.call(value) === 'string') return 'string';
  } catch { /* not a String */ }
  try {
    if (typeof Boolean.prototype.valueOf.call(value) === 'boolean') return 'boolean';
  } catch { /* not a Boolean */ }
  return undefined;
}

/** One node `JSON.stringify` is about to spell.

    Only three results are refused: a non-finite number (including a boxed
    `Number` after one `ToNumber`), an unpaired surrogate (a string, a boxed
    `String` after one `ToString`, or an enumerable key of a plain object),
    and a `bigint`. A hook that still produces a finite number or a
    well-formed string is the native spelling, so it is not a reason.
    `spelled` is that one conversion. Arrays and boxes are leaves here: a
    box is written as `spelled`, and array indexes are visited by `ToLength`,
    ignoring any other own keys. `descend` means this walk still has to look
    at the object's own values; a box does not. */
function judge(key: string, value: unknown): { reason?: string; descend: boolean; spelled?: number | string } {
  if (unpairedSurrogate(key)) return { reason: 'unpaired surrogate', descend: false };
  if (typeof value === 'number') return { reason: Number.isFinite(value) ? undefined : 'non-finite number', descend: false };
  if (typeof value === 'string') return { reason: unpairedSurrogate(value) ? 'unpaired surrogate' : undefined, descend: false };
  if (typeof value === 'bigint') return { reason: 'bigint', descend: false };
  if (typeof value !== 'object' || value === null) return { descend: false };
  if (Array.isArray(value)) return { descend: true };
  const kind = boxedKind(value);
  if (kind === 'number') {
    const spelled = Number(value);
    return { reason: typeof spelled === 'number' && Number.isFinite(spelled) ? undefined : 'non-finite number', descend: false, spelled };
  }
  if (kind === 'string') {
    const spelled = String(value);
    return { reason: unpairedSurrogate(spelled) ? 'unpaired surrogate' : undefined, descend: false, spelled };
  }
  if (kind === 'boolean') return { descend: false };
  for (const child of Object.keys(value)) {
    if (unpairedSurrogate(child)) return { reason: 'unpaired surrogate', descend: false };
  }
  return { descend: true };
}

/** How many indexes `JSON.stringify` will visit, or `undefined` when it will throw.

    `ToLength(+∞)` is `2^53−1`. The engine then refuses the array with
    `RangeError` instead of writing `[]`. This walk cannot visit that many
    indexes, and it does not need to: the value is not persistable. A
    fractional length loses the indexes past the truncation, matching the
    write. A finite length, however large, is the engine's length. */
function elementCount(value: object): number | undefined {
  const raw = (value as { length?: unknown }).length;
  const numeric = typeof raw === 'number' ? raw : Number(raw);
  if (numeric === Number.POSITIVE_INFINITY) return undefined;
  if (!Number.isFinite(numeric) || numeric <= 0) return 0;
  const count = Math.trunc(numeric);
  return Number.isSafeInteger(count) ? count : undefined;
}

/** Whether `value` can be persisted as JSON without silent loss.

    Uses {@link judge}. Does not call `toJSON`: an object that itself has a
    callable `toJSON` is persistable, and the one stringify that writes it
    judges what that call returns. A cycle cannot be spelled. A length of
    `+∞` is not a length the engine can spell. A read that throws is not
    persistable. */
export function canPersist(value: unknown): boolean {
  const stack = new Set<object>();
  const visit = (key: string, item: unknown): boolean => {
    if (typeof item === 'object' && item !== null && typeof (item as { toJSON?: unknown }).toJSON === 'function') return true;
    const judgment = judge(key, item);
    if (judgment.reason !== undefined) return false;
    if (!judgment.descend || typeof item !== 'object' || item === null) return true;
    if (stack.has(item)) return false;
    stack.add(item);
    try {
      if (Array.isArray(item)) {
        const count = elementCount(item);
        if (count === undefined) return false;
        for (let index = 0; index < count; index += 1) {
          if (!visit(String(index), (item as unknown[])[index])) return false;
        }
        return true;
      }
      const record = item as Record<string, unknown>;
      for (const child of Object.keys(record)) {
        if (!visit(child, record[child])) return false;
      }
      return true;
    } finally {
      stack.delete(item);
    }
  };
  try {
    return visit('', value);
  } catch {
    return false;
  }
}

/** Replacer that refuses one node `JSON.stringify` would replace.

    Stringify calls `toJSON`, then this function. A boxed `Number` or
    `String` is converted once in {@link judge}. That primitive is what is
    judged and, when it passes, what this function returns, so the engine
    writes it and does not convert the box again. Any other value that
    passes is returned as itself, so key order, holes, and `length` stay
    with the engine. A non-finite number, an unpaired surrogate, or a
    `bigint` throws here; a length the engine cannot spell throws its
    `RangeError`. */
export function persistableReplacer(key: string, value: unknown): unknown {
  const judgment = judge(key, value);
  if (judgment.reason !== undefined) throw new TypeError(judgment.reason);
  return judgment.spelled !== undefined ? judgment.spelled : value;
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
