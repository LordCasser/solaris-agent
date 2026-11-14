/** JSON value helpers that carry no business rules of their own. */
import { ServiceError } from '../errors/serviceError.js';

/** Return an independent copy of a JSON-compatible value. */
export function clone<T>(value: T): T {
  return JSON.parse(JSON.stringify(value)) as T;
}

/** Intrinsics captured at load. Later assignment to `Function.prototype.toString`
    or an own `.call` on these functions cannot retarget the slot read: the
    check calls the captured function via the captured `Reflect.apply`. */
const apply = Reflect.apply;
const hasOwn = Object.hasOwn;
const stringify = JSON.stringify;
const numberValueOf = Number.prototype.valueOf;
const stringValueOf = String.prototype.valueOf;
const booleanValueOf = Boolean.prototype.valueOf;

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

/** A boxed primitive, identified by its internal slot rather than `instanceof`. */
type Boxed = { brand: 'number'; value: number } | { brand: 'string'; value: string } | { brand: 'boolean'; value: boolean };

/** The boxed number, string, or boolean `value` is, across realms.

    The captured `valueOf` reads the internal slot and does not consult
    `Symbol.toStringTag`, an own `valueOf`, or `Symbol.toPrimitive`. A throw
    means `value` does not have that brand. */
function boxedValue(value: object): Boxed | undefined {
  try {
    const numeric = apply(numberValueOf, value, []);
    if (typeof numeric === 'number') return { brand: 'number', value: numeric };
  } catch { /* not a Number */ }
  try {
    const text = apply(stringValueOf, value, []);
    if (typeof text === 'string') return { brand: 'string', value: text };
  } catch { /* not a String */ }
  try {
    const flag = apply(booleanValueOf, value, []);
    if (typeof flag === 'boolean') return { brand: 'boolean', value: flag };
  } catch { /* not a Boolean */ }
  return undefined;
}

/** Whether this box carries its own primitive hook.

    `JSON.stringify` unboxes a `Number` or `String` through `ToPrimitive`, so an
    own `Symbol.toPrimitive`, `valueOf`, or `toString` is the conversion, not
    the slot. A getter is an own property too. A throw while asking is treated
    as a hook: the trap must not be persisted. Inherited hooks are not visible
    here; the engine's spelling decides those. */
function ownPrimitiveHook(value: object): boolean {
  try {
    return hasOwn(value, 'valueOf') || hasOwn(value, 'toString') || hasOwn(value, Symbol.toPrimitive);
  } catch {
    return true;
  }
}

/** `toJSON` if reading it succeeds. `'throw'` means the read itself failed. */
function callableToJSON(value: object): boolean | 'throw' {
  try {
    return typeof (value as { toJSON?: unknown }).toJSON === 'function';
  } catch {
    return 'throw';
  }
}

/** The primitive `JSON.stringify` would unbox this to, after `toJSON` has already run.

    Hint matches the engine: `ToNumber` asks for a number, `ToString` for a
    string. A trap that throws fails the conversion. This is only used when
    `toJSON` returned the box itself — a fresh `JSON.stringify` would call
    `toJSON` again and recurse. */
function toPrimitive(value: object, hint: 'number' | 'string'): unknown {
  const exotic = (value as { [Symbol.toPrimitive]?: unknown })[Symbol.toPrimitive];
  if (exotic !== undefined && exotic !== null) {
    if (typeof exotic !== 'function') throw new TypeError('unbox');
    const result = apply(exotic as (this: object, hint: string) => unknown, value, [hint]);
    if (result !== null && typeof result === 'object') throw new TypeError('unbox');
    return result;
  }
  const names = hint === 'string' ? ['toString', 'valueOf'] as const : ['valueOf', 'toString'] as const;
  for (const name of names) {
    const method = (value as Record<string, unknown>)[name];
    if (typeof method !== 'function') continue;
    const result = apply(method as (this: object) => unknown, value, []);
    if (result === null || typeof result !== 'object') return result;
  }
  throw new TypeError('unbox');
}

/** JSON text of one value, or `undefined` when the engine cannot spell it. */
function engineText(value: unknown): string | undefined {
  try {
    const text = stringify(value);
    return typeof text === 'string' ? text : undefined;
  } catch {
    return undefined;
  }
}

/** JSON text of the unbox `JSON.stringify` performs on a box `toJSON` handed back. */
function unboxedText(value: object, brand: 'number' | 'string'): string | undefined {
  try {
    return engineText(toPrimitive(value, brand === 'string' ? 'string' : 'number'));
  } catch {
    return undefined;
  }
}

/** Why this boxed number or string cannot be persisted.

    The slot is the value. `JSON.stringify` then unboxes through whatever
    `ToPrimitive` reads at that moment, and a non-finite result becomes the
    text `null`. Comparing that text with the slot's own JSON text is the
    decision: a prototype `get` trap that returns `NaN` or a lone surrogate
    spells something else and is refused. Descriptors and a sample call are
    not consulted, because they are not the read the engine performs.
    `canPersist` (`raw`) does not call `toJSON`; a box that has one is judged
    when the real stringify has already called it (`spelled`). */
function boxRefusal(value: object, boxed: Exclude<Boxed, { brand: 'boolean' }>, phase: 'raw' | 'spelled'): string | undefined {
  const reason = boxed.brand === 'string' ? 'unpaired surrogate' : 'non-finite number';
  if (ownPrimitiveHook(value)) return reason;
  if (boxed.brand === 'number' && !Number.isFinite(boxed.value)) return 'non-finite number';
  if (boxed.brand === 'string' && unpairedSurrogate(boxed.value)) return 'unpaired surrogate';
  const toJSON = callableToJSON(value);
  if (toJSON === 'throw') return reason;
  if (toJSON === true && phase === 'raw') return undefined;
  const text = toJSON === true ? unboxedText(value, boxed.brand) : engineText(value);
  return text === stringify(boxed.value) ? undefined : reason;
}

/** Why this node cannot be persisted.

    `undefined`, functions, and symbols are not reasons: `JSON.stringify` already
    drops them from objects and writes `null` for array holes. Refusing them
    would reject values that persist today, including an enumerable `toJSON`.
    `bigint` is not dropped — stringify throws — so it cannot be persisted.
    `-0` is finite and stays. `raw` does not call `toJSON`. A `Boolean` box is
    a leaf: stringify reads `[[BooleanData]]` and ignores primitive hooks.
    Reading `toJSON` is not calling it; a trap that throws while reading is a
    refusal, because the engine's `Get` would throw too. */
function refusal(key: string, value: unknown, phase: 'raw' | 'spelled' = 'raw'): string | undefined {
  if (unpairedSurrogate(key)) return 'unpaired surrogate';
  if (typeof value === 'number') return Number.isFinite(value) ? undefined : 'non-finite number';
  if (typeof value === 'string') return unpairedSurrogate(value) ? 'unpaired surrogate' : undefined;
  if (typeof value === 'bigint') return 'bigint';
  if (typeof value !== 'object' || value === null) return undefined;
  const boxed = boxedValue(value);
  if (boxed === undefined) return undefined;
  if (boxed.brand === 'boolean') return callableToJSON(value) === 'throw' ? 'non-finite number' : undefined;
  return boxRefusal(value, boxed, phase);
}

/** An array or plain object. Boxed primitives are leaves: stringify unboxes them and ignores extra fields. */
function container(value: unknown): value is object {
  return typeof value === 'object' && value !== null && boxedValue(value) === undefined;
}

/** Whether `value` can be persisted as JSON without silent loss.

    Walks arrays and objects, including keys. Rejects non-finite numbers
    (`NaN`, `±Infinity`, boxed `Number`), lone surrogates (strings, boxed
    `String`, and keys), `bigint`, and cycles. A boxed number or string is
    refused when its own primitive hook replaces the slot, or when a real
    `JSON.stringify` of that box does not spell the slot. Does not call
    `toJSON` and does not change `clone`. Arrays use the same truncated
    length as the conversion, so a fractional `length` does not judge an
    index the write will not visit. A value that becomes illegal only
    inside `toJSON` is judged by {@link persistableReplacer} during the one
    stringify that writes it. A trap that throws while reading is a refusal,
    not an exception for the caller to lose. */
export function canPersist(value: unknown): boolean {
  const stack = new Set<object>();
  const visit = (item: unknown): boolean => {
    if (refusal('', item) !== undefined) return false;
    if (!container(item)) return true;
    if (stack.has(item)) return false;
    stack.add(item);
    try {
      if (Array.isArray(item)) {
        const length = arrayLength(item);
        for (let index = 0; index < length; index += 1) {
          if (!visit(item[index])) return false;
        }
        return true;
      }
      const record = item as Record<string, unknown>;
      for (const key of Object.keys(record)) {
        if (unpairedSurrogate(key) || !visit(record[key])) return false;
      }
      return true;
    } catch {
      return false;
    } finally {
      stack.delete(item);
    }
  };
  try {
    return visit(value);
  } catch {
    return false;
  }
}

/** Re-throw a refusal or a cycle. Any other failure is a trap and is refused. */
function trap(error: unknown): never {
  if (error instanceof TypeError && (error.message === 'non-finite number' || error.message === 'unpaired surrogate' || error.message === 'bigint' || error.message.startsWith('Converting circular structure'))) {
    throw error;
  }
  throw new TypeError('non-finite number');
}

/** Read one property. A throwing `get` becomes the same refusal as a bad number. */
function readProperty<T>(get: () => T): T {
  try {
    return get();
  } catch (error) {
    trap(error);
  }
}

/** `toJSON(key)` when this child has one. The engine already called it for the node it handed the replacer. */
function applyToJSON(key: string, value: unknown): unknown {
  if (typeof value !== 'object' || value === null) return value;
  const method = readProperty(() => (value as { toJSON?: unknown }).toJSON);
  if (typeof method !== 'function') return value;
  return apply(method as (this: object, property: string) => unknown, value, [key]);
}

/** The length both the walk and the conversion visit.

    `JSON.stringify` applies `ToLength` before reading indexes. A fractional
    length therefore loses the indexes past the truncation, and judging the
    raw `length` would disagree with the bytes actually written. A throwing
    length is a refusal. */
function arrayLength(value: object): number {
  return readProperty(() => {
    const raw = (value as { length?: unknown }).length;
    const numeric = typeof raw === 'number' ? raw : Number(raw);
    if (!Number.isFinite(numeric) || numeric <= 0) return 0;
    return Math.min(Math.trunc(numeric), Number.MAX_SAFE_INTEGER);
  });
}

/** One node, after `toJSON`, as plain JSON.

    Property reads happen here and the returned value is plain data, so the
    surrounding `JSON.stringify` does not read the host object again. A trap
    that throws, or a boxed number or string whose own spelling is not the
    slot, refuses this conversion. `bigint` stays a leaf so the caller that
    already maps stringify's bigint error still sees it. Nested `toJSON` runs
    once, from this walk. The copy must not carry that callable `toJSON`:
    the engine later walks the copy and would call an enumerable one again. */
function convert(key: string, value: unknown, stack: Set<object>): unknown {
  const reason = refusal(key, value, 'spelled');
  if (reason !== undefined) throw new TypeError(reason);
  if (typeof value !== 'object' || value === null) return value;
  const boxed = boxedValue(value);
  if (boxed !== undefined) return boxed.value;
  if (stack.has(value)) throw new TypeError('Converting circular structure to JSON');
  stack.add(value);
  try {
    if (Array.isArray(value)) {
      // A fresh array has no `toJSON` of its own. Index reads still see holes
      // and getters inherited from the source's prototype.
      const copy: unknown[] = [];
      const length = arrayLength(value);
      for (let index = 0; index < length; index += 1) {
        const child = readProperty(() => (value as unknown[])[index]);
        copy.push(embed(String(index), child, stack));
      }
      return copy;
    }
    const keys = readProperty(() => Object.keys(value));
    const copy = Object.create(null) as Record<string, unknown>;
    for (const childKey of keys) {
      const child = readProperty(() => (value as Record<string, unknown>)[childKey]);
      const embedded = embed(childKey, child, stack);
      // Already applied. An enumerable function would run again when the
      // engine spells this copy as a property of its parent.
      if (childKey === 'toJSON' && typeof embedded === 'function') continue;
      copy[childKey] = embedded;
    }
    return copy;
  } finally {
    stack.delete(value);
  }
}

/** A child the engine has not converted yet: its `toJSON`, then {@link convert}. */
function embed(key: string, value: unknown, stack: Set<object>): unknown {
  const next = applyToJSON(key, value);
  if (typeof next === 'bigint') return next;
  return convert(key, next, stack);
}

/** Replacer that refuses one node `JSON.stringify` would otherwise corrupt.

    Stringify calls `toJSON`, then this function. The value returned is the
    plain JSON read during this call: a boxed number or string whose spelling
    matches its slot becomes that slot, and a container becomes the properties
    this call just read. The engine then spells that plain value and does not
    unbox or enumerate the host value again. */
export function persistableReplacer(key: string, value: unknown): unknown {
  return convert(key, value, new Set());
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
