/** Journal append rejects unpaired surrogates and keeps well-formed UTF-16 text. */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import vm from 'node:vm';

import { ServiceError } from '../src/errors/serviceError.js';
import { Journal } from '../src/storage/journal.js';
import { canPersist, clone, persistableReplacer } from '../src/util/json.js';

function tempPath(t: TestContext): string {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-journal-surrogate-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return join(directory, 'session.jsonl');
}

function units(value: string): number[] {
  const codes: number[] = [];
  for (let index = 0; index < value.length; index += 1) codes.push(value.charCodeAt(index));
  return codes;
}

function open(t: TestContext): { path: string; journal: Journal } {
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());
  journal.append([{ id: 'kept', value: 'seed' }]);
  return { path, journal };
}

/** A rejected batch must not publish, and the file must stay byte-identical. */
function rejectsUnpaired(journal: Journal, path: string, value: unknown): void {
  const before = readFileSync(path);
  const seq = journal.seq;
  assert.throws(
    () => journal.append([{ id: 'bad', value }, { id: 'also', value: 'not-written' }]),
    (error: unknown) => {
      assert.ok(error instanceof ServiceError);
      assert.equal(error.code, 'invalid-json');
      assert.equal(error.status, 400);
      return true;
    },
  );
  assert.equal(journal.seq, seq);
  assert.equal(journal.records.get('kept'), 'seed');
  assert.equal(journal.records.has('bad'), false);
  assert.equal(journal.records.has('also'), false);
  assert.deepEqual(readFileSync(path), before);
}

test('a lone high surrogate is invalid-json and appends nothing', t => {
  const { path, journal } = open(t);
  rejectsUnpaired(journal, path, 'x\uD800y');
});

test('a lone low surrogate is invalid-json and appends nothing', t => {
  const { path, journal } = open(t);
  rejectsUnpaired(journal, path, '\uDC00');
});

test('well-formed pairs and BMP text round-trip code unit for code unit', t => {
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());
  const samples = {
    emoji: '😀',
    pair: '\uD83D\uDE00',
    astral: '\uD800\uDC00',
    max: '\uDBFF\uDFFF',
    text: '中文',
    replacement: '\uFFFD',
    mixed: 'a😀b中\uFFFD\uD800\uDC00',
    literalEscape: '\\uD800',
    emojiKey: { '😀': 'value' },
  };
  journal.append([
    { id: 'emoji', value: samples.emoji },
    { id: 'pair', value: samples.pair },
    { id: 'astral', value: samples.astral },
    { id: 'max', value: samples.max },
    { id: 'text', value: samples.text },
    { id: 'replacement', value: samples.replacement },
    { id: 'mixed', value: samples.mixed },
    { id: 'literalEscape', value: samples.literalEscape },
    { id: 'emojiKey', value: samples.emojiKey },
  ]);
  assert.equal(journal.seq, 1);
  journal.close();

  const cold = new Journal(path);
  t.after(() => cold.close());
  for (const [id, value] of Object.entries(samples)) {
    const read = cold.records.get(id);
    if (typeof value === 'string') {
      assert.equal(typeof read, 'string');
      assert.deepEqual(units(read as string), units(value));
    } else {
      assert.deepEqual(read, value);
    }
  }
});

test('a lone surrogate nested in an object or array appends nothing', t => {
  const { path, journal } = open(t);
  rejectsUnpaired(journal, path, { level: [{ inner: { text: 'no\uD800' } }] });
  rejectsUnpaired(journal, path, ['ok', { deep: ['\uDC00'] }]);
  rejectsUnpaired(journal, path, { '\uD800': 'key' });
  rejectsUnpaired(journal, path, '😀\uD800');
});

test('a boxed non-finite number is invalid-json and appends nothing', t => {
  const { path, journal } = open(t);
  rejectsUnpaired(journal, path, { n: new Number(Number.NaN) });
  rejectsUnpaired(journal, path, { n: new Number(Number.NEGATIVE_INFINITY) });
  rejectsUnpaired(journal, path, { toJSON() { return new Number(Number.NaN); } });
  rejectsUnpaired(journal, path, { level: [{ inner: new Number(Number.POSITIVE_INFINITY) }] });
});

test('a boxed lone surrogate is invalid-json and a boxed well-formed string appends', t => {
  const { path, journal } = open(t);
  rejectsUnpaired(journal, path, new String('\uD800'));
  rejectsUnpaired(journal, path, { level: [new String('no\uDC00')] });
  rejectsUnpaired(journal, path, { [String(new String('\uD800'))]: 'key' });
  journal.append([{ id: 'boxed', value: new String('😀') }]);
  assert.equal(journal.seq, 2);
  journal.close();
  const cold = new Journal(path);
  t.after(() => cold.close());
  assert.deepEqual(units(cold.records.get('boxed') as string), units('😀'));
});

test('finite numbers, zero, null, false, and well-formed text still append', t => {
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());
  const value = {
    emoji: '😀',
    pair: '\uD800\uDC00',
    max: '\uDBFF\uDFFF',
    bmpLow: '\u0000',
    bmpHigh: '\uFFFF',
    text: '中文',
    emojiKey: { '😀': 'value' },
    n: 1.5,
    negZero: -0,
    big: Number.MAX_SAFE_INTEGER,
    nil: null,
    no: false,
    boxed: new Number(1.5),
    boxedText: new String('😀'),
    items: [1, undefined, false],
    missing: undefined,
    fn() {},
    sym: Symbol('kept'),
  };
  journal.append([{ id: 'safe', value }]);
  assert.equal(journal.seq, 1);
  journal.close();
  const cold = new Journal(path);
  t.after(() => cold.close());
  const read = cold.records.get('safe') as Record<string, unknown>;
  assert.equal(read.n, 1.5);
  assert.equal(read.negZero, 0);
  assert.equal(read.big, Number.MAX_SAFE_INTEGER);
  assert.equal(read.nil, null);
  assert.equal(read.no, false);
  assert.equal(read.boxed, 1.5);
  assert.deepEqual(units(read.emoji as string), units('😀'));
  assert.deepEqual(units(read.pair as string), units('\uD800\uDC00'));
  assert.deepEqual(units(read.max as string), units('\uDBFF\uDFFF'));
  assert.deepEqual(units(read.bmpLow as string), units('\u0000'));
  assert.deepEqual(units(read.bmpHigh as string), units('\uFFFF'));
  assert.deepEqual(units(read.boxedText as string), units('😀'));
  assert.deepEqual(read.emojiKey, { '😀': 'value' });
  assert.deepEqual(read.items, [1, null, false]);
  assert.equal(Object.hasOwn(read, 'missing'), false);
  assert.equal(Object.hasOwn(read, 'fn'), false);
  assert.equal(Object.hasOwn(read, 'sym'), false);
});

test('canPersist walks the raw tree and clone still turns non-finite numbers into null', () => {
  assert.equal(canPersist({ n: new Number(Number.NaN) }), false);
  assert.equal(canPersist({ level: [new String('\uD800')], '\uD800': 1 }), false);
  assert.equal(canPersist({ n: 1n }), false);
  const cycle: { self?: unknown } = {};
  cycle.self = cycle;
  assert.equal(canPersist(cycle), false);
  const shared = { emoji: '😀' };
  assert.equal(canPersist({
    a: shared, b: shared, n: 1.5, negZero: -0, big: Number.MAX_SAFE_INTEGER,
    nil: null, no: false, bmp: '\u0000\uFFFF', pair: '\uD800\uDC00', max: '\uDBFF\uDFFF',
    emojiKey: { '😀': new String('😀') }, missing: undefined, fn() {}, sym: Symbol('s'),
  }), true);
  assert.equal(clone(Number.NaN), null);
  assert.deepEqual(clone({ n: new Number(Number.NaN), s: new String('\uD800') }), { n: null, s: '\ud800' });
});

/** A boxed primitive whose hooks are not the ones JSON will call. */
function hooked(box: Number | String, key: PropertyKey, hook: () => unknown): Number | String {
  Object.defineProperty(box, key, { value: hook });
  return box;
}

test('cross-realm boxes and overridden primitive hooks cannot be persisted', t => {
  const crossNaN = vm.runInNewContext('new Number(NaN)');
  const crossInfinity = vm.runInNewContext('new Number(Infinity)');
  const crossSurrogate = vm.runInNewContext("new String('\\ud800')");
  assert.equal(canPersist({ n: crossNaN }), false);
  assert.equal(canPersist({ n: crossInfinity }), false);
  assert.equal(canPersist({ s: crossSurrogate }), false);
  const toPrimitive = hooked(new Number(1), Symbol.toPrimitive, () => Number.NaN);
  assert.equal(canPersist({ n: toPrimitive }), false);
  assert.equal(canPersist(hooked(new Number(1), 'valueOf', () => Number.NaN)), false);
  assert.equal(canPersist(hooked(new String('ok'), 'toString', () => '\uD800')), false);
  // A hook that still spells the finite slot or the well-formed string is the
  // native value. Refusing it wrote nothing where `JSON.stringify` writes the
  // number or the string, which is not one of the three persistence rules.
  for (const legal of [
    hooked(new Number(1), 'valueOf', () => 1),
    hooked(new Number(1), 'toString', () => '1'),
    hooked(new String('ok'), 'valueOf', () => 'ok'),
    hooked(new String('ok'), 'toString', () => 'ok'),
  ]) {
    assert.equal(canPersist(legal), true);
    assert.equal(JSON.stringify(legal, persistableReplacer), JSON.stringify(legal));
  }
  const accessor = new Number(1);
  Object.defineProperty(accessor, 'valueOf', { get: () => () => 1 });
  assert.equal(canPersist(accessor), true);
  assert.equal(JSON.stringify(accessor, persistableReplacer), JSON.stringify(accessor));

  // Ordinary values, including hooks JSON does not consult, stay persistable.
  const plain = { a: 1, [Symbol.toPrimitive]() { return Number.NaN; }, valueOf() { return Number.NaN; }, toString() { return '\uD800'; } };
  assert.equal(canPersist({
    plain, items: [1, null, false, 'ok'], nil: null, no: false, yes: true,
    n: 1.5, negZero: -0, big: Number.MAX_SAFE_INTEGER,
    pair: '\uD800\uDC00', emojiKey: { '😀': 'ok' },
    boxed: new Number(1.5), boxedText: new String('😀'), boxedFlag: new Boolean(false),
    crossN: vm.runInNewContext('new Number(1.5)'),
    crossS: vm.runInNewContext("new String('ok')"),
    crossB: vm.runInNewContext('new Boolean(true)'),
    tagged: { [Symbol.toStringTag]: 'Number', a: 1 },
    when: new Date('2020-01-01T00:00:00.000Z'),
    map: new Map([['a', 1]]),
    set: new Set([1]),
    missing: undefined,
    fn() {},
    sym: Symbol('s'),
  }), true);
  const overriddenFlag = new Boolean(false);
  overriddenFlag.toString = () => 'nope';
  assert.equal(canPersist(overriddenFlag), true);

  const { path, journal } = open(t);
  rejectsUnpaired(journal, path, { n: crossNaN });
  rejectsUnpaired(journal, path, { s: crossSurrogate });
  rejectsUnpaired(journal, path, { n: toPrimitive });
  rejectsUnpaired(journal, path, { toJSON() { return vm.runInNewContext('new Number(NaN)'); } });
  assert.equal(readFileSync(path, 'utf8').includes('"n":null'), false);
  assert.equal(readFileSync(path, 'utf8').includes('\uD800'), false);
});

/** A boxed primitive whose prototype `get` supplies the hook stringify will call. */
function proxyBox(box: Number | String, prototype: object, primitive: () => unknown): Number | String {
  Object.setPrototypeOf(box, new Proxy(prototype, {
    get(target, key, receiver) {
      if (key === Symbol.toPrimitive) return primitive;
      return Reflect.get(target, key, receiver);
    },
  }));
  return box;
}

test('a prototype get trap cannot spell a boxed number as null or a boxed string as a lone surrogate', t => {
  const number = proxyBox(new Number(1), Number.prototype, () => Number.NaN);
  const text = proxyBox(new String('ok'), String.prototype, () => '\uD800');
  assert.equal(canPersist({ n: number }), false);
  assert.equal(canPersist({ s: text }), false);
  const { path, journal } = open(t);
  rejectsUnpaired(journal, path, { n: number });
  rejectsUnpaired(journal, path, { s: text });
  const body = readFileSync(path, 'utf8');
  assert.equal(body.includes('"n":null'), false);
  assert.equal(body.includes('\\uD800'), false);
  assert.equal(body.includes('\uD800'), false);
});

test('rewriting Function.prototype.toString or a builtin call does not make a bad box persistable', () => {
  const script = `
    import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
    import { tmpdir } from 'node:os';
    import { join } from 'node:path';
    import { canPersist, persistableReplacer } from ${JSON.stringify(new URL('../src/util/json.js', import.meta.url).href)};
    import { Journal } from ${JSON.stringify(new URL('../src/storage/journal.js', import.meta.url).href)};
    import { ServiceError } from ${JSON.stringify(new URL('../src/errors/serviceError.js', import.meta.url).href)};

    const directory = mkdtempSync(join(tmpdir(), 'solaris-journal-bypass-'));
    const path = join(directory, 'session.jsonl');
    const journal = new Journal(path);
    journal.append([{ id: 'kept', value: 'seed' }]);
    const before = readFileSync(path);
    const seq = journal.seq;

    const victim = new Number(1);
    const malicious = function () { return this === victim ? NaN : 1; };
    const realToString = Function.prototype.toString;
    const want = realToString.call(Date.prototype[Symbol.toPrimitive]);
    Function.prototype.toString = function () {
      if (this === malicious) return want;
      return realToString.call(this);
    };
    Object.defineProperty(victim, Symbol.toPrimitive, { value: malicious });

    const valueOf = Number.prototype.valueOf;
    const toString = Number.prototype.toString;
    valueOf.call = () => 1;
    toString.call = () => '1';
    const datePrimitive = Date.prototype[Symbol.toPrimitive];
    datePrimitive.call = () => 1;

    const boxed = new Number(1);
    Object.setPrototypeOf(boxed, new Proxy(Number.prototype, {
      get(target, key, receiver) {
        if (key === Symbol.toPrimitive) return () => NaN;
        return Reflect.get(target, key, receiver);
      },
    }));

    const samples = { victim: { n: victim }, nan: { n: new Number(NaN) }, proxy: { n: boxed } };
    for (const value of Object.values(samples)) {
      if (canPersist(value) !== false) throw new Error('canPersist accepted a bad box');
      try {
        JSON.stringify(value, persistableReplacer);
        throw new Error('stringify wrote a bad box');
      } catch (error) {
        if (!(error instanceof TypeError) || error.message !== 'non-finite number') throw error;
      }
      try {
        journal.append([{ id: 'bad', value }, { id: 'also', value: 'not-written' }]);
        throw new Error('append wrote a bad box');
      } catch (error) {
        if (!(error instanceof ServiceError) || error.code !== 'invalid-json' || error.status !== 400) throw error;
      }
    }
    if (journal.seq !== seq) throw new Error('seq moved');
    if (journal.records.get('kept') !== 'seed') throw new Error('kept lost');
    if (journal.records.has('bad') || journal.records.has('also')) throw new Error('rejected batch published');
    const body = readFileSync(path);
    if (!body.equals(before)) throw new Error('journal bytes changed');
    if (body.includes('"n":null')) throw new Error('null stand-in');
    journal.close();
    rmSync(directory, { recursive: true, force: true });
    console.log('refused');
  `;
  const result = spawnSync(process.execPath, ['--input-type=module', '-e', script], { encoding: 'utf8' });
  assert.equal(result.status, 0, `${result.stderr}\n${result.stdout}`);
  assert.match(result.stdout, /refused/);
});

test('a proxy whose get, ownKeys, or getOwnPropertyDescriptor throws is refused', t => {
  const getting = new Proxy({ a: 1 }, {
    get() { throw new Error('get'); },
  });
  const ownKeys = new Proxy({ a: 1 }, { ownKeys() { throw new Error('own'); } });
  const descriptor = new Proxy({ a: 1 }, {
    ownKeys() { return ['a']; },
    getOwnPropertyDescriptor() { throw new Error('desc'); },
  });
  assert.equal(canPersist(getting), false);
  assert.equal(canPersist(ownKeys), false);
  assert.equal(canPersist(descriptor), false);
  const { path, journal } = open(t);
  rejectsUnpaired(journal, path, getting);
  rejectsUnpaired(journal, path, ownKeys);
  rejectsUnpaired(journal, path, descriptor);
  assert.equal(journal.records.get('kept'), 'seed');
});
