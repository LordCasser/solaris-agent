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

/** Why this node cannot be persisted, after `toJSON` and before unboxing.

    `undefined`, functions, and symbols are not reasons: `JSON.stringify` already
    drops them from objects and writes `null` for array holes. Refusing them
    would reject values that persist today, including an enumerable `toJSON`.
    `bigint` is not dropped — stringify throws — so it cannot be persisted.
    `-0` is finite and stays. */
function refusal(key: string, value: unknown): string | undefined {
  if (unpairedSurrogate(key)) return 'unpaired surrogate';
  const numeric = typeof value === 'number' ? value : value instanceof Number ? value.valueOf() : undefined;
  if (typeof numeric === 'number' && !Number.isFinite(numeric)) return 'non-finite number';
  const text = typeof value === 'string' ? value : value instanceof String ? value.valueOf() : undefined;
  if (text !== undefined && unpairedSurrogate(text)) return 'unpaired surrogate';
  if (typeof value === 'bigint') return 'bigint';
  return undefined;
}

/** An array or plain object. Boxed primitives are leaves: stringify unboxes them and ignores extra fields. */
function container(value: unknown): value is object {
  return typeof value === 'object' && value !== null
    && !(value instanceof Number) && !(value instanceof String) && !(value instanceof Boolean);
}

/** Whether `value` can be persisted as JSON without silent loss.

    Walks arrays and objects, including keys. Rejects non-finite numbers
    (`NaN`, `±Infinity`, boxed `Number`), lone surrogates (strings, boxed
    `String`, and keys), `bigint`, and cycles. Does not call `toJSON` and does
    not change `clone`. A value that becomes illegal only inside `toJSON` is
    judged by {@link persistableReplacer} during the one stringify that writes
    it, after `toJSON` and before `Number` / `String` unboxing. */
export function canPersist(value: unknown): boolean {
  const stack = new Set<object>();
  const visit = (item: unknown): boolean => {
    if (refusal('', item) !== undefined) return false;
    if (!container(item)) return true;
    if (stack.has(item)) return false;
    stack.add(item);
    try {
      if (Array.isArray(item)) return item.every(entry => visit(entry));
      const record = item as Record<string, unknown>;
      for (const key of Object.keys(record)) {
        if (unpairedSurrogate(key) || !visit(record[key])) return false;
      }
      return true;
    } finally {
      stack.delete(item);
    }
  };
  return visit(value);
}

/** Replacer that refuses one node `JSON.stringify` would otherwise corrupt.

    Stringify calls `toJSON`, then this function, then unboxes `Number` and
    `String` and spells non-finite numbers as `null`. Checking the node here
    sees the `toJSON` result, including a boxed number or string, without
    walking children that their own `toJSON` has not replaced yet. */
export function persistableReplacer(key: string, value: unknown): unknown {
  const reason = refusal(key, value);
  if (reason !== undefined) throw new TypeError(reason);
  return value;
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
