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

/** Replace any unpaired UTF-16 surrogates via UTF-8 round-trip (zero allocation when already well-formed). */
export function sanitizeUtf8String(text: string): string {
  return text.isWellFormed() ? text : Buffer.from(text, 'utf8').toString('utf8');
}

/** UTF-8 byte length of JSON-stringified `text` (with UTF-8 emitted directly), minus the 2 surrounding quote bytes. */
export function serializedInnerJsonBytes(text: string): number {
  const safe = sanitizeUtf8String(text);
  return Buffer.byteLength(JSON.stringify(safe), 'utf8') - 2;
}

/** Align byte offset downward to a UTF-8 code-point start boundary (or `buf.length` when at EOF). */
export function alignUtf8Down(buf: Buffer, offset: number): number {
  let end = Math.min(buf.length, Math.max(0, offset));
  while (end > 0 && end < buf.length && (buf[end]! & 0xc0) === 0x80) end -= 1;
  return end;
}

/** Advance past one complete UTF-8 code point starting at valid boundary `start`. */
export function nextUtf8CodepointEnd(buf: Buffer, start: number): number {
  if (start >= buf.length) return buf.length;
  let end = start + 1;
  while (end < buf.length && (buf[end]! & 0xc0) === 0x80) end += 1;
  return end;
}

/** Return the longest valid UTF-8 code-point prefix of sanitized `text` whose UTF-8 byte length is `<= maxBytes`. */
export function utf8CodepointPrefix(text: string, maxBytes: number): string {
  const safe = sanitizeUtf8String(text);
  if (maxBytes <= 0 || safe.length === 0) return '';
  const buf = Buffer.from(safe, 'utf8');
  if (buf.length <= maxBytes) return safe;
  const end = alignUtf8Down(buf, maxBytes);
  return buf.subarray(0, end).toString('utf8');
}

/** Return the longest valid UTF-8 code-point prefix of sanitized `text` whose `serializedInnerJsonBytes <= maxSerializedInnerBytes`. */
export function serializedPrefix(text: string, maxSerializedInnerBytes: number): string {
  const safe = sanitizeUtf8String(text);
  if (maxSerializedInnerBytes <= 0 || safe.length === 0) return '';
  if (serializedInnerJsonBytes(safe) <= maxSerializedInnerBytes) return safe;
  const buf = Buffer.from(safe, 'utf8');
  let lo = 0;
  let hi = alignUtf8Down(buf, Math.min(buf.length, maxSerializedInnerBytes));
  while (lo < hi) {
    const midRaw = Math.floor((lo + hi + 1) / 2);
    let mid = alignUtf8Down(buf, midRaw);
    if (mid <= lo) mid = nextUtf8CodepointEnd(buf, lo);
    const candidate = buf.subarray(0, mid).toString('utf8');
    if (serializedInnerJsonBytes(candidate) <= maxSerializedInnerBytes) {
      lo = mid;
    } else {
      hi = alignUtf8Down(buf, mid - 1);
    }
  }
  return buf.subarray(0, lo).toString('utf8');
}

/** Iteratively verify that every numeric leaf inside a parsed JSON tree is finite (rejects `NaN`, `±Infinity`, `1e999`). */
export function hasOnlyFiniteNumbers(value: unknown): boolean {
  const stack: unknown[] = [value];
  while (stack.length > 0) {
    const item = stack.pop();
    if (typeof item === 'number') {
      if (!Number.isFinite(item)) return false;
    } else if (Array.isArray(item)) {
      for (let i = 0; i < item.length; i += 1) stack.push(item[i]);
    } else if (typeof item === 'object' && item !== null) {
      for (const v of Object.values(item as Record<string, unknown>)) stack.push(v);
    }
  }
  return true;
}

/** Strict RFC 8259 finite JSON parse: rejects syntax errors AND non-finite numeric overflows (e.g. `1e999`). */
export function parseStrictFiniteJson(
  raw: string,
): { readonly ok: true; readonly value: unknown } | { readonly ok: false } {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { ok: false };
  }
  if (!hasOnlyFiniteNumbers(parsed)) return { ok: false };
  return { ok: true, value: parsed };
}
