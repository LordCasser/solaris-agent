/** JSON value helpers that carry no business rules of their own. */
import { isProxy } from 'node:util/types';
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

/** A boxed primitive, identified by its internal slot rather than `instanceof`. */
type Boxed = { brand: 'number'; value: number } | { brand: 'string'; value: string } | { brand: 'boolean'; value: boolean };

/** One step of a prototype walk: a data property, a missing name, or a hook we will not call. */
type Slot = { state: 'missing' } | { state: 'unusable' } | { state: 'data'; value: unknown };

/** Read one internal slot. A throw means `value` does not have that brand.

    `Number.prototype.valueOf` / `String.prototype.valueOf` /
    `Boolean.prototype.valueOf` check the slot. They do not call the object's
    own `valueOf`, `toString`, or `Symbol.toPrimitive`, and they do not consult
    `Symbol.toStringTag`, so a forged tag is not a number or a string. */
function readSlot(value: object, read: (this: object) => unknown): unknown {
  try {
    return read.call(value);
  } catch {
    return undefined;
  }
}

/** The boxed number, string, or boolean `value` is, across realms. */
function boxedValue(value: object): Boxed | undefined {
  const numeric = readSlot(value, Number.prototype.valueOf);
  if (typeof numeric === 'number') return { brand: 'number', value: numeric };
  const text = readSlot(value, String.prototype.valueOf);
  if (typeof text === 'string') return { brand: 'string', value: text };
  const flag = readSlot(value, Boolean.prototype.valueOf);
  if (typeof flag === 'boolean') return { brand: 'boolean', value: flag };
  return undefined;
}

/** The source `Function.prototype.toString` gives a real function, never a proxy or a fake `toString`. */
function nativeSource(fn: unknown): string | undefined {
  if (typeof fn !== 'function' || isProxy(fn)) return undefined;
  try {
    return Function.prototype.toString.call(fn);
  } catch {
    return undefined;
  }
}

/** `Function.prototype.toString` spelling of a real builtin, captured from this realm.

    The text is implementation-defined, so it is not hardcoded. It is also not
    proof on its own: `String.prototype.valueOf` and `Object.prototype.valueOf`
    share it. A later probe tells those apart. */
const VALUE_OF_SOURCE = nativeSource(Number.prototype.valueOf);
const TO_STRING_SOURCE = nativeSource(Number.prototype.toString);
const TO_PRIMITIVE_SOURCE = nativeSource(Date.prototype[Symbol.toPrimitive]);

/** The data property `key` resolves to, without invoking a getter. */
function slot(object: object, key: PropertyKey): Slot {
  const seen = new Set<object>();
  let current: object | null = object;
  while (current !== null) {
    if (seen.has(current)) return { state: 'unusable' };
    seen.add(current);
    let descriptor: PropertyDescriptor | undefined;
    try {
      descriptor = Object.getOwnPropertyDescriptor(current, key);
    } catch {
      return { state: 'unusable' };
    }
    if (descriptor !== undefined) {
      if ('value' in descriptor && descriptor.get === undefined && descriptor.set === undefined) {
        return { state: 'data', value: descriptor.value };
      }
      return { state: 'unusable' };
    }
    try {
      current = Object.getPrototypeOf(current);
    } catch {
      return { state: 'unusable' };
    }
  }
  return { state: 'missing' };
}

/** Whether `fn` is that builtin and returns `expected` for a fresh sample.

    The sample is ours, not the host value, and the function is only called
    after its source matches a builtin. A host `valueOf` / `toString` is never
    called. Cross-realm builtins match the source and still read the sample's
    slot; a different native (`Object.prototype.valueOf`, a bound function)
    does not return that primitive. `hint` is only for `Symbol.toPrimitive`.
    `Number.prototype.toString` treats a first argument as a radix, so `valueOf`
    and `toString` are called with no arguments. */
function builtinResult(fn: unknown, source: string | undefined, sample: object, expected: unknown, hint?: unknown): boolean {
  if (source === undefined || nativeSource(fn) !== source) return false;
  try {
    const read = fn as (this: object, hint?: unknown) => unknown;
    const result = hint === undefined ? read.call(sample) : read.call(sample, hint);
    return result === expected;
  } catch {
    return false;
  }
}

/** Whether stringify will unbox this number or string with the builtin hooks.

    `JSON.stringify` unboxes a `Number` or `String` through `ToPrimitive`.
    A host `Symbol.toPrimitive`, `valueOf`, or `toString` decides the spelling,
    and calling it would run that host code. Anything other than the builtin
    is therefore not persistable. A missing `Symbol.toPrimitive` is the
    builtin on engines that do not put one on `Number.prototype` /
    `String.prototype`. A `Boolean` is not checked here: stringify reads
    `[[BooleanData]]` and ignores these hooks. `toJSON` is not read. */
function builtinHooks(object: object, brand: 'number' | 'string'): boolean {
  const primitive = slot(object, Symbol.toPrimitive);
  const sample = brand === 'number' ? new Number(1) : new String('ok');
  const expected = brand === 'number' ? 1 : 'ok';
  if (primitive.state === 'unusable') return false;
  if (primitive.state === 'data' && !builtinResult(primitive.value, TO_PRIMITIVE_SOURCE, sample, expected, 'default')) return false;
  const valueOf = slot(object, 'valueOf');
  const toString = slot(object, 'toString');
  if (valueOf.state !== 'data' || toString.state !== 'data') return false;
  return builtinResult(valueOf.value, VALUE_OF_SOURCE, sample, expected)
    && builtinResult(toString.value, TO_STRING_SOURCE, sample, brand === 'number' ? '1' : 'ok');
}

/** Why this node cannot be persisted, after `toJSON` and before unboxing.

    `undefined`, functions, and symbols are not reasons: `JSON.stringify` already
    drops them from objects and writes `null` for array holes. Refusing them
    would reject values that persist today, including an enumerable `toJSON`.
    `bigint` is not dropped — stringify throws — so it cannot be persisted.
    `-0` is finite and stays. This does not call `toJSON` or a host hook. */
function refusal(key: string, value: unknown): string | undefined {
  if (unpairedSurrogate(key)) return 'unpaired surrogate';
  if (typeof value === 'number') return Number.isFinite(value) ? undefined : 'non-finite number';
  if (typeof value === 'string') return unpairedSurrogate(value) ? 'unpaired surrogate' : undefined;
  if (typeof value === 'bigint') return 'bigint';
  if (typeof value !== 'object' || value === null) return undefined;
  const boxed = boxedValue(value);
  if (boxed === undefined) return undefined;
  if (boxed.brand === 'boolean') return undefined;
  if (!builtinHooks(value, boxed.brand)) {
    return boxed.brand === 'string' ? 'unpaired surrogate' : 'non-finite number';
  }
  if (boxed.brand === 'number' && !Number.isFinite(boxed.value)) return 'non-finite number';
  if (boxed.brand === 'string' && unpairedSurrogate(boxed.value)) return 'unpaired surrogate';
  return undefined;
}

/** An array or plain object. Boxed primitives are leaves: stringify unboxes them and ignores extra fields. */
function container(value: unknown): value is object {
  return typeof value === 'object' && value !== null && boxedValue(value) === undefined;
}

/** Whether `value` can be persisted as JSON without silent loss.

    Walks arrays and objects, including keys. Rejects non-finite numbers
    (`NaN`, `±Infinity`, boxed `Number`), lone surrogates (strings, boxed
    `String`, and keys), `bigint`, and cycles. A boxed number or string whose
    `Symbol.toPrimitive`, `valueOf`, or `toString` is not the builtin is
    rejected too: stringify unboxes through those hooks. Does not call `toJSON`
    and does not change `clone`. A value that becomes illegal only inside
    `toJSON` is judged by {@link persistableReplacer} during the one stringify
    that writes it, after `toJSON` and before `Number` / `String` unboxing. */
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
