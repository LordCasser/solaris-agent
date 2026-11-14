/** `canPersist` and `persistableReplacer` agree with one native `JSON.stringify`. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { ServiceError } from '../src/errors/serviceError.js';
import { Journal } from '../src/storage/journal.js';
import { canPersist, persistableReplacer } from '../src/util/json.js';

function tempPath(t: TestContext): string {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-json-persist-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return join(directory, 'session.jsonl');
}

function nativeText(value: unknown): string {
  const text = JSON.stringify(value);
  assert.equal(typeof text, 'string');
  return text;
}

function persistedText(value: unknown): string {
  const text = JSON.stringify(value, persistableReplacer);
  assert.equal(typeof text, 'string');
  return text;
}

/** One fresh value per stringify, so a `toJSON` counter is not shared across the pair. */
function sameJson(make: () => unknown): void {
  const native = nativeText(make());
  const persisted = persistedText(make());
  assert.equal(persisted, native);
}

function fractional(length: number, items: readonly unknown[]): unknown[] {
  const target = items.slice();
  return new Proxy(target, {
    get(receiverTarget, prop, receiver) {
      if (prop === 'length') return length;
      return Reflect.get(receiverTarget, prop, receiver);
    },
  }) as unknown[];
}

test('a toJSON result keeps the native spelling on disk', t => {
  const value = {
    a: { toJSON() { return new Proxy({ b: 1, toJSON() { return null; } }, {}); } },
  };
  assert.equal(canPersist(value), true);
  assert.equal(nativeText(value), '{"a":{"b":1}}');
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());
  journal.append([{ id: 'value', value }]);
  const body = readFileSync(path, 'utf8');
  assert.equal(body, '{"version":1,"seq":1,"changes":[{"id":"value","value":{"a":{"b":1}}}]}\n');
  assert.equal(body.includes('{"a":null}'), false);
});

test('nested toJSON on a toJSON result matches JSON.stringify once', () => {
  let inner = 0;
  const make = () => ({
    a: {
      toJSON() {
        return {
          b: 1,
          toJSON() {
            inner += 1;
            return { c: 2, toJSON() { return null; } };
          },
        };
      },
    },
  });
  const native = nativeText(make());
  assert.equal(native, '{"a":{"b":1}}');
  assert.equal(inner, 0);
  inner = 0;
  assert.equal(persistedText(make()), native);
  assert.equal(inner, 0);
});

test('an element toJSON runs once when toJSON returns an array', () => {
  let inner = 0;
  const make = () => ({
    a: {
      toJSON() {
        return [{
          toJSON() {
            return {
              b: 1,
              toJSON() {
                inner += 1;
                return null;
              },
            };
          },
        }];
      },
    },
  });
  const native = nativeText(make());
  assert.equal(native, '{"a":[{"b":1}]}');
  assert.equal(inner, 0);
  inner = 0;
  assert.equal(persistedText(make()), native);
  assert.equal(inner, 0);
});

test('a fractional array length is judged and written with the same truncation', t => {
  const accepted = fractional(1.5, [1, Number.NaN]);
  assert.equal(canPersist(accepted), true);
  assert.equal(nativeText(accepted), '[1]');
  assert.equal(persistedText(accepted), '[1]');
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());
  journal.append([{ id: 'value', value: accepted }]);
  const acceptedBody = readFileSync(path, 'utf8');
  assert.equal(acceptedBody, '{"version":1,"seq":1,"changes":[{"id":"value","value":[1]}]}\n');

  let past = 0;
  const proto = Object.create(Array.prototype) as object;
  Object.defineProperty(proto, '1', {
    enumerable: true,
    configurable: true,
    get() {
      past += 1;
      return Number.NaN;
    },
  });
  const hidden = fractional(1.5, Object.setPrototypeOf([1], proto) as unknown[]);
  assert.equal(canPersist(hidden), true);
  assert.equal(past, 0);
  assert.equal(persistedText(hidden), '[1]');
  assert.equal(past, 0);

  const refused = fractional(2.5, [1, Number.NaN]);
  assert.equal(canPersist(refused), false);
  assert.throws(() => persistedText(refused), TypeError);
  const before = readFileSync(path);
  const seq = journal.seq;
  assert.throws(
    () => journal.append([{ id: 'bad', value: refused }]),
    (error: unknown) => error instanceof ServiceError && error.code === 'invalid-json',
  );
  assert.equal(journal.seq, seq);
  assert.deepEqual(readFileSync(path), before);
});

/** `ToLength(+∞)` is `2^53−1`. The walk refuses that instead of spelling `[]`. */
function infiniteLength(length: unknown, items: readonly unknown[] = [1]): unknown[] {
  return new Proxy(items.slice(), {
    get(target, prop, receiver) {
      if (prop === 'length') return length;
      return Reflect.get(target, prop, receiver);
    },
  }) as unknown[];
}

test('an infinite array length is refused instead of being written as an empty array', t => {
  const value = infiniteLength(Number.POSITIVE_INFINITY);
  assert.equal(canPersist(value), false);
  assert.throws(() => persistedText(value), RangeError);
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());
  journal.append([{ id: 'seed', value: { ok: 1 } }]);
  const before = readFileSync(path);
  const seq = journal.seq;
  assert.throws(
    () => journal.append([{ id: 'bad', value }]),
    (error: unknown) => error instanceof ServiceError && error.code === 'invalid-json',
  );
  assert.equal(journal.seq, seq);
  assert.deepEqual(readFileSync(path), before);
  assert.equal(before.includes(Buffer.from('[]')), false);
});

test('every spelling of an infinite array length is refused with no write', t => {
  const lengths = [
    'Infinity',
    '1e309',
    { valueOf() { return Number.POSITIVE_INFINITY; } },
    new Number(Number.POSITIVE_INFINITY),
  ];
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());
  journal.append([{ id: 'seed', value: { ok: 1 } }]);
  for (const length of lengths) {
    const value = infiniteLength(length);
    assert.equal(canPersist(value), false);
    assert.throws(() => persistedText(value), RangeError);
    const before = readFileSync(path);
    const seq = journal.seq;
    assert.throws(
      () => journal.append([{ id: 'bad', value }]),
      (error: unknown) => error instanceof ServiceError && error.code === 'invalid-json',
    );
    assert.equal(journal.seq, seq);
    assert.deepEqual(readFileSync(path), before);
  }
});

test('an infinite array length nested in an object is refused and not written as an empty array', t => {
  const value = { a: infiniteLength(Number.POSITIVE_INFINITY) };
  assert.equal(canPersist(value), false);
  assert.throws(() => persistedText(value), RangeError);
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());
  journal.append([{ id: 'seed', value: { ok: 1 } }]);
  const before = readFileSync(path);
  const seq = journal.seq;
  assert.throws(
    () => journal.append([{ id: 'bad', value }]),
    (error: unknown) => error instanceof ServiceError && error.code === 'invalid-json',
  );
  assert.equal(journal.seq, seq);
  assert.deepEqual(readFileSync(path), before);
  assert.equal(before.includes(Buffer.from('{"a":[]}')), false);
});

test('ordinary array lengths stay persistable, including a long array at the enumeration bound', t => {
  assert.equal(canPersist([1, 2, 3]), true);
  assert.equal(persistedText([1, 2, 3]), '[1,2,3]');
  const sparse: unknown[] = [1, , 3];
  assert.equal(canPersist(sparse), true);
  assert.equal(persistedText(sparse), nativeText(sparse));
  const empty = infiniteLength(0, [Number.NaN]);
  assert.equal(canPersist(empty), true);
  assert.equal(persistedText(empty), '[]');
  const fractional = infiniteLength(1.5, [1, Number.NaN]);
  assert.equal(canPersist(fractional), true);
  assert.equal(persistedText(fractional), '[1]');

  const long = Array.from({ length: 100_000 }, (_, index) => index % 2);
  assert.equal(canPersist(long), true);
  assert.equal(persistedText(long), nativeText(long));
  const bound = 2 ** 20;
  const atBound = infiniteLength(bound, [1]);
  assert.equal(canPersist(atBound), true);
  assert.equal(persistedText(atBound), nativeText(atBound));
  const pastBound = infiniteLength(bound + 1, [1]);
  assert.equal(canPersist(pastBound), true);
  assert.equal(persistedText(pastBound), nativeText(pastBound));
});

test('an inherited array index getter is still read inside the truncated length', () => {
  let reads = 0;
  const proto = Object.create(Array.prototype) as object;
  Object.defineProperty(proto, '1', {
    enumerable: true,
    configurable: true,
    get() {
      reads += 1;
      return {
        toJSON() {
          return { b: 1, toJSON() { return null; } };
        },
      };
    },
  });
  const make = () => Object.setPrototypeOf(['own', , 'tail'], proto);
  reads = 0;
  const native = nativeText(make());
  assert.equal(native, '["own",{"b":1},"tail"]');
  assert.equal(reads, 1);
  reads = 0;
  assert.equal(persistedText(make()), native);
  assert.equal(reads, 1);
  reads = 0;
  assert.equal(canPersist(make()), true);
  assert.equal(reads, 1);
});

test('legal values match JSON.stringify byte for byte and illegal values throw', () => {
  const legal: Array<{ name: string; make: () => unknown }> = [
    { name: 'review-proxy', make: () => ({ a: { toJSON() { return new Proxy({ b: 1, toJSON() { return null; } }, {}); } } }) },
    {
      name: 'nested-toJSON',
      make: () => ({
        a: {
          toJSON() {
            return {
              b: 1,
              toJSON() {
                return { c: 2, toJSON() { return null; } };
              },
            };
          },
        },
      }),
    },
    { name: 'toJSON-array-element', make: () => ({ a: { toJSON() { return [{ toJSON() { return { b: 1, toJSON() { return null; } } } }]; } } }) },
    { name: 'fractional-length', make: () => fractional(1.5, [1, Number.NaN]) },
    { name: 'fractional-length-zero', make: () => fractional(0.5, [Number.NaN]) },
    { name: 'fractional-keeps-prefix', make: () => fractional(2.9, [1, 2, Number.NaN]) },
    {
      name: 'prototype-index',
      make: () => {
        const proto = Object.create(Array.prototype) as object;
        Object.defineProperty(proto, '1', {
          enumerable: true,
          configurable: true,
          get() { return { via: 'proto' }; },
        });
        return Object.setPrototypeOf(['own', , 'tail'], proto);
      },
    },
    { name: 'sparse-holes', make: () => [1, , 3] },
    { name: 'explicit-undefined-element', make: () => [1, undefined, 3] },
    { name: 'plain-object', make: () => ({ a: 1, b: { c: true } }) },
    { name: 'plain-array', make: () => [1, 'x', false, null] },
    { name: 'emoji-key', make: () => ({ '😀': 'value', pair: '\uD800\uDC00' }) },
    { name: 'date', make: () => ({ when: new Date('2020-01-01T00:00:00.000Z') }) },
    { name: 'map', make: () => ({ map: new Map([['a', 1]]) }) },
    { name: 'set', make: () => ({ set: new Set([1]) }) },
    { name: 'boxed', make: () => ({ n: new Number(1.5), s: new String('😀'), flag: new Boolean(false) }) },
    { name: 'signed-zero', make: () => ({ z: -0, n: 1.5, nil: null, no: false, yes: true }) },
    { name: 'dropped-properties', make: () => ({ keep: 1, drop: undefined, fn() {}, sym: Symbol('s') }) },
    { name: 'toJSON-data-property', make: () => ({ a: { toJSON() { return { toJSON: 1, b: 2 }; } } }) },
    {
      name: 'toJSON-returns-this',
      make: () => {
        const self: { a?: unknown; b: number; toJSON?: () => unknown } = { b: 1 };
        self.toJSON = function toJSON(this: typeof self) { return this; };
        return { a: self };
      },
    },
    {
      name: 'shared-reference',
      make: () => {
        const shared = { emoji: '😀' };
        return { a: shared, b: shared };
      },
    },
    { name: 'toJSON-undefined', make: () => ({ a: 1, b: { toJSON() { return undefined; } } }) },
    { name: 'toJSON-sparse', make: () => ({ a: { toJSON() { return [1, , { toJSON() { return { b: 1, toJSON() { return null; } } } }]; } } }) },
    { name: 'nested-date-box', make: () => ({ a: { toJSON() { return { when: new Date('2020-01-01T00:00:00.000Z'), n: new Number(1.5) }; } } }) },
    { name: 'proxy-array-return', make: () => ({ a: { toJSON() { return new Proxy([1, { toJSON() { return { b: 1, toJSON() { return null; } } } }], {}); } } }) },
    { name: 'empty', make: () => ({ items: [], obj: {} }) },
    {
      name: 'own-valueOf-finite',
      make: () => {
        const boxed = new Number(5);
        boxed.valueOf = () => 5;
        return { n: boxed };
      },
    },
    {
      name: 'proto-toPrimitive-string',
      make: () => {
        const text = new String('x');
        Object.setPrototypeOf(text, new Proxy(String.prototype, {
          get(target, key, receiver) {
            if (key === Symbol.toPrimitive) return () => 'x';
            return Reflect.get(target, key, receiver);
          },
        }));
        return { s: text };
      },
    },
    { name: 'toJSON-hides-nan', make: () => ({ toJSON() { return { a: 1 }; }, hidden: Number.NaN }) },
    {
      name: 'proxy-ownKeys-order',
      make: () => new Proxy({ 0: 'a', 1: 'b' }, {
        ownKeys() { return ['1', '0']; },
        getOwnPropertyDescriptor(target, key) {
          if (key === '0' || key === '1') return { enumerable: true, configurable: true, value: target[key as '0' | '1'] };
          return undefined;
        },
      }),
    },
    {
      name: 'mixed',
      make: () => ({
        emoji: '😀',
        '😀': 'key',
        n: 1.5,
        z: -0,
        boxed: new Number(1.5),
        text: new String('ok'),
        flag: new Boolean(true),
        items: [1, , 3, undefined],
        when: new Date('2020-01-01T00:00:00.000Z'),
        map: new Map([['a', 1]]),
        set: new Set([1]),
        drop: undefined,
        fn() {},
        sym: Symbol('s'),
        pair: '\uD800\uDC00',
      }),
    },
  ];
  const diffs: string[] = [];
  for (const sample of legal) {
    const native = nativeText(sample.make());
    try {
      const persisted = persistedText(sample.make());
      if (persisted !== native) diffs.push(`${sample.name}: ${persisted} !== ${native}`);
    } catch (error) {
      diffs.push(`${sample.name}: threw ${(error as Error).message}; native ${native}`);
    }
  }
  assert.deepEqual(diffs, []);

  const illegal: Array<{ name: string; make: () => unknown }> = [
    { name: 'nan', make: () => Number.NaN },
    { name: 'infinity', make: () => Number.POSITIVE_INFINITY },
    { name: 'negative-infinity', make: () => ({ n: Number.NEGATIVE_INFINITY }) },
    { name: 'lone-surrogate', make: () => 'no\uD800' },
    { name: 'surrogate-key', make: () => ({ '\uD800': 1 }) },
    { name: 'bigint', make: () => ({ n: 1n }) },
    { name: 'boxed-nan', make: () => ({ n: new Number(Number.NaN) }) },
    { name: 'boxed-surrogate', make: () => ({ s: new String('\uDC00') }) },
    { name: 'cycle', make: () => { const cycle: { self?: unknown } = {}; cycle.self = cycle; return cycle; } },
    { name: 'toJSON-nan', make: () => ({ a: { toJSON() { return Number.NaN; } } }) },
    { name: 'fractional-includes-nan', make: () => fractional(2.5, [1, Number.NaN]) },
    {
      name: 'prototype-nan',
      make: () => {
        const proto = Object.create(Array.prototype) as object;
        Object.defineProperty(proto, '0', {
          enumerable: true,
          configurable: true,
          get() { return Number.NaN; },
        });
        const items: unknown[] = [];
        items.length = 1;
        return Object.setPrototypeOf(items, proto);
      },
    },
    { name: 'nested-infinity', make: () => ({ level: [{ n: Number.POSITIVE_INFINITY }] }) },
  ];
  const illegalDiffs: string[] = [];
  for (const sample of illegal) {
    const value = sample.make();
    let native: string | undefined;
    try {
      const text = JSON.stringify(value);
      native = typeof text === 'string' ? text : undefined;
    } catch {
      native = undefined;
    }
    try {
      const persisted = JSON.stringify(value, persistableReplacer);
      illegalDiffs.push(`${sample.name}: wrote ${persisted}; native ${native ?? 'threw'}`);
    } catch (error) {
      if (!(error instanceof TypeError)) illegalDiffs.push(`${sample.name}: ${String(error)}`);
    }
  }
  assert.deepEqual(illegalDiffs, []);
  assert.equal(legal.length, 31);
  assert.equal(illegal.length, 13);
});
