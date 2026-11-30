/** F11 storage increment: real Journal canonical bodies, references and recovery. */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import fs, { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { ServiceError } from '../src/errors/serviceError.js';
import { Journal, MAX_RECORD_BYTES } from '../src/storage/journal.js';
import type { Change } from '../src/storage/journal.js';

type Block = { type: 'text' | 'reasoning'; text: string };
type Result = { text: string; blocks: Block[]; stop: 'stop' | 'tools' | 'length' };
type Row = { version: number; seq: number; changes: Change[] };

function space(t: TestContext): { path: string; journal: Journal; bodies: string } {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-response-codec-'));
  const path = join(directory, 'session.jsonl');
  const journal = new Journal(path);
  t.after(() => { journal.close(); rmSync(directory, { recursive: true, force: true }); });
  return { path, journal, bodies: join(directory, 'session.artifacts') };
}

function result(blocks: Block[], stop: Result['stop'] = 'stop'): Result {
  return { text: blocks.filter(block => block.type === 'text').map(block => block.text).join(''), blocks, stop };
}

function pair(ref: string, response: Result): Change[] {
  return [
    { id: `request:${ref}`, value: { requestRef: ref, model: 'prov/text', result: response } },
    { id: `attempt:${ref}:1`, value: { requestRef: ref, number: 1, status: 'succeeded', responseRef: ref, ...response,
      usage: { inputTokens: 2 }, finalFields: ['inputTokens'], toolCalls: [{ id: 'call', name: 'work', arguments: '{}' }] } },
  ];
}

function object(value: unknown): Record<string, unknown> {
  assert.ok(typeof value === 'object' && value !== null && !Array.isArray(value));
  return value as Record<string, unknown>;
}

function code(expected: string): (error: unknown) => boolean {
  return error => { assert.ok(error instanceof ServiceError); assert.equal(error.code, expected); return true; };
}

function rows(path: string): Row[] {
  return readFileSync(path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row);
}

function noFs<T>(t: TestContext, operation: () => T): T {
  for (const method of ['readFileSync', 'openSync', 'writeSync', 'fsyncSync', 'mkdirSync'] as const) {
    t.mock.method(fs, method, () => { throw new Error(`unexpected body I/O: ${method}`); });
  }
  syncBuiltinESMExports();
  try { return operation(); } finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
}

for (const reverse of [false, true]) {
  test(`same-batch request and attempt hydrate independently of order (reverse=${reverse})`, t => {
    const { path, journal } = space(t);
    const response = result([
      { type: 'reasoning', text: '先想🙂' }, { type: 'text', text: '' }, { type: 'text', text: '雪"\\\n' },
      { type: 'reasoning', text: 'again' }, { type: 'reasoning', text: '' }, { type: 'text', text: 'e\u0301終' },
    ], 'tools');
    const changes = pair('r', response);
    if (reverse) changes.reverse();
    const before = structuredClone(changes);
    assert.equal(journal.append(changes), 1);
    assert.deepEqual(changes, before);
    for (const change of changes) assert.equal(journal.records.get(change.id), change.value);
    assert.deepEqual([...journal.records.keys()], changes.map(change => change.id));
    const physical = rows(path)[0];
    const request = object(physical.changes.find(change => change.id === 'request:r')?.value);
    const attempt = object(physical.changes.find(change => change.id === 'attempt:r:1')?.value);
    assert.deepEqual(request.result, { blocks: response.blocks, stop: response.stop });
    assert.equal('text' in attempt, false); assert.equal('blocks' in attempt, false);
    assert.equal(attempt.stop, 'tools'); assert.deepEqual(attempt.usage, { inputTokens: 2 });
    assert.deepEqual(attempt.finalFields, ['inputTokens']);
    assert.deepEqual(attempt.toolCalls, object(changes.find(change => change.id.startsWith('attempt:'))?.value).toolCalls);
    const expected = new Map(changes.map(change => [change.id, structuredClone(change.value)]));
    assert.deepEqual(journal.snapshot(), expected);
    journal.close();
    const cold = new Journal(path);
    try {
      assert.deepEqual(cold.records, expected);
      assert.deepEqual([...cold.records.keys()], changes.map(change => change.id));
      assert.deepEqual(cold.snapshot(), expected);
    } finally { cold.close(); }
  });
}

test('later references, legacy keys, absent/null results and unrelated responseRef values retain their meaning', t => {
  const { path, journal } = space(t);
  const old = [
    { id: 'request:absent', value: { model: 'prov/text' } },
    { id: 'request:null', value: { result: null } },
    { id: 'attempt:old:1', value: { number: 1, status: 'succeeded', text: 'old', stop: 'stop' } },
    { id: 'conv:main:msg:1', value: { index: 1, role: 'assistant', content: 'same', blocks: [{ type: 'text', text: 'same' }] } },
    { id: 'business:opaque', value: { nested: { responseRef: 'no-codec', content: 'same' } } },
  ];
  journal.append(old);
  const before = readFileSync(path); const snapshot = journal.snapshot(); const seq = journal.seq;
  assert.throws(() => journal.append([
    { id: 'business:rejected', value: { accepted: false } },
    { id: 'conv:main:msg:1', value: { index: 1, role: 'assistant', content: 'same', blocks: [{ type: 'text', text: 'same' }], responseRef: 'no-codec' } },
  ]), error => {
    assert.ok(error instanceof ServiceError); assert.equal(error.code, 'corrupt-session');
    assert.equal(error.status, 503); return true;
  });
  assert.equal(journal.seq, seq); assert.deepEqual(journal.snapshot(), snapshot);
  assert.deepEqual(readFileSync(path), before);
  const response = result([], 'length');
  const changes = pair('r', response);
  journal.append([changes[0]]);
  const legacy = { ...changes[1], id: 'attempt:r' };
  journal.append([legacy]);
  const expected = journal.snapshot();
  assert.deepEqual(rows(path)[0].changes, old);
  assert.deepEqual(object(journal.records.get('attempt:r')).blocks, []);
  journal.close();
  const cold = new Journal(path);
  try { assert.deepEqual(cold.snapshot(), expected); assert.deepEqual(cold.versions('request:r', { untilSeq: 2 }), journal.versions('request:r', { untilSeq: 2 })); }
  finally { cold.close(); }
});

test('large mixed Unicode result stores one canonical body and full isolated logical versions without body I/O', t => {
  const { path, journal, bodies } = space(t);
  const text = '雪"\\🙂'.repeat(60_000);
  const response = result([{ type: 'text', text }, { type: 'reasoning', text: 'why\n"🙂'.repeat(3000) }, { type: 'text', text: 'tail' }]);
  const changes = pair('large', response);
  assert.ok(Buffer.byteLength(JSON.stringify({ version: 1, seq: 1, changes })) > MAX_RECORD_BYTES);
  const before = structuredClone(changes);
  journal.append(changes);
  const fixed = journal.snapshot();
  const versions = journal.versions('attempt:large:1');
  const canonical = Buffer.from(JSON.stringify({ blocks: response.blocks }));
  const digest = createHash('sha256').update(canonical).digest('hex');
  assert.deepEqual(readdirSync(bodies), [`${digest}.json`]);
  assert.deepEqual(readFileSync(join(bodies, `${digest}.json`)), canonical);
  const physical = rows(path)[0];
  const request = object(physical.changes[0].value);
  assert.deepEqual(request.resultBody, { artifactRef: digest, bytes: canonical.length });
  assert.deepEqual(request.result, { stop: 'stop' });
  assert.equal(readFileSync(path, 'utf8').includes('雪'), false);
  assert.ok(readFileSync(path).length < MAX_RECORD_BYTES);
  assert.deepEqual(changes, before);
  assert.equal(journal.records.get(changes[0].id), changes[0].value);
  assert.equal(journal.records.get(changes[1].id), changes[1].value);
  // The existing mirror identities may change; the single logical batch index must not.
  response.blocks[0].text = 'caller mutation';
  object(journal.records.get('attempt:large:1')).text = 'mirror mutation';
  object(fixed.get('request:large')).result = null;
  object(versions[0].value).blocks = [];
  noFs(t, () => {
    assert.deepEqual(journal.snapshot(), new Map(before.map(change => [change.id, change.value])));
    assert.deepEqual(journal.versions('attempt:large:1')[0].value, before[1].value);
  });
  journal.append(pair('later', result([{ type: 'text', text: 'later' }])));
  const expected = journal.snapshot({ untilSeq: 1 });
  journal.close();
  const cold = new Journal(path);
  try {
    noFs(t, () => {
      assert.deepEqual(cold.snapshot({ seqs: new Set([1]), untilSeq: 1 }), expected);
      assert.deepEqual(cold.versions('request:large', { untilSeq: 1 }), [{ commitSeq: 1, value: before[0].value }]);
      assert.deepEqual(cold.versions('attempt:large:1'), [{ commitSeq: 1, value: before[1].value }]);
    });
  } finally { cold.close(); }
});

test('fixed versions keep their original request context across later revisions and selected batches', t => {
  const { path, journal } = space(t);
  const first = result([{ type: 'text', text: 'first' }, { type: 'reasoning', text: 'why' }]);
  const second = result([{ type: 'reasoning', text: '' }, { type: 'text', text: 'second' }], 'length');
  const firstPair = pair('scope:r', first);
  journal.append(firstPair);
  const nextAttempt = { id: 'attempt:scope:r:9007199254740991', value: {
    number: Number.MAX_SAFE_INTEGER, status: 'succeeded', responseRef: 'scope:r', ...first,
  } };
  journal.append([nextAttempt]);
  journal.append(pair('scope:r', second));
  const expectedVersions = [{ commitSeq: 1, value: firstPair[0].value }, { commitSeq: 3, value: pair('scope:r', second)[0].value }];
  assert.deepEqual(journal.versions('request:scope:r'), expectedVersions);
  assert.deepEqual(journal.snapshot({ untilSeq: 1 }), new Map(firstPair.map(change => [change.id, change.value])));
  assert.deepEqual(journal.snapshot({ seqs: new Set([2]) }), new Map([[nextAttempt.id, nextAttempt.value]]));
  assert.deepEqual([...journal.records.keys()], ['request:scope:r', 'attempt:scope:r:1', nextAttempt.id]);
  journal.close();
  const cold = new Journal(path);
  try {
    noFs(t, () => {
      assert.deepEqual(cold.versions('request:scope:r'), expectedVersions);
      assert.deepEqual(cold.versions('request:scope:r', { untilSeq: 1 }), expectedVersions.slice(0, 1));
      assert.deepEqual(cold.snapshot({ seqs: new Set([2]) }), new Map([[nextAttempt.id, nextAttempt.value]]));
    });
  } finally { cold.close(); }
});

test('inline boundary counts compact UTF-8 body bytes at 8192 and 8193', t => {
  const { path, journal, bodies } = space(t);
  for (const bytes of [8192, 8193]) {
    const empty = result([{ type: 'text', text: '' }]);
    const overhead = Buffer.byteLength(JSON.stringify({ blocks: empty.blocks }));
    const text = '雪'.repeat(2700) + 'x'.repeat(bytes - overhead - 8100);
    const response = result([{ type: 'text', text }]);
    assert.equal(Buffer.byteLength(JSON.stringify({ blocks: response.blocks })), bytes);
    journal.append(pair(`r${bytes}`, response));
    const request = object(rows(path).at(-1)?.changes[0].value);
    assert.equal('resultBody' in request, bytes > 8192);
    assert.equal('blocks' in object(request.result), bytes <= 8192);
    if (bytes > 8192) assert.equal(object(request.resultBody).bytes, bytes);
  }
  assert.equal(readdirSync(bodies).length, 1);
});

const badInputs: [string, (changes: Change[]) => void][] = [
  ['private descriptor', changes => { object(changes[0].value).resultBody = null; }],
  ['request identity', changes => { object(changes[0].value).requestRef = 'other'; }],
  ['result fields', changes => { object(object(changes[0].value).result).extra = true; }],
  ['result text', changes => { object(object(changes[0].value).result).text = 'wrong'; }],
  ['result stop', changes => { object(object(changes[0].value).result).stop = 'other'; }],
  ['result null blocks', changes => { object(object(changes[0].value).result).blocks = null; }],
  ['block type', changes => { object(object(changes[0].value).result).blocks = [{ type: 'image', text: 'same' }]; }],
  ['block text', changes => { object(object(changes[0].value).result).blocks = [{ type: 'text', text: 1 }]; }],
  ['block extra', changes => { object(object(changes[0].value).result).blocks = [{ type: 'text', text: 'same', extra: true }]; }],
  ['same text wrong responseRef', changes => { object(changes[1].value).responseRef = 'other'; }],
  ['attempt request identity', changes => { object(changes[1].value).requestRef = 'other'; }],
  ['attempt number mismatch', changes => { object(changes[1].value).number = 2; }],
  ['attempt number zero', changes => { object(changes[1].value).number = 0; }],
  ['attempt number fractional', changes => { object(changes[1].value).number = 1.5; }],
  ['attempt number string', changes => { object(changes[1].value).number = '1'; }],
  ['attempt number unsafe', changes => { object(changes[1].value).number = Number.MAX_SAFE_INTEGER + 1; }],
  ['attempt malformed ordinal', changes => { changes[1].id = 'attempt:r:01'; }],
  ['attempt unsafe ordinal', changes => { changes[1].id = 'attempt:r:9007199254740992'; }],
  ['attempt failed', changes => { object(changes[1].value).status = 'failed'; }],
  ['attempt text', changes => { object(changes[1].value).text = 'wrong'; }],
  ['attempt blocks same visible text', changes => { object(changes[1].value).blocks = [{ type: 'text', text: 'same' }]; }],
  ['attempt stop', changes => { object(changes[1].value).stop = 'tools'; }],
  ['attempt missing text', changes => { delete object(changes[1].value).text; }],
  ['attempt missing blocks', changes => { delete object(changes[1].value).blocks; }],
  ['attempt missing stop', changes => { delete object(changes[1].value).stop; }],
  ['missing owner result', changes => { delete object(changes[0].value).result; }],
  ['null owner result', changes => { object(changes[0].value).result = null; }],
];

test('invalid logical candidates reject the whole batch without append or adoption', async t => {
  for (const [name, damage] of badInputs) await t.test(name, child => {
    const { path, journal } = space(child);
    journal.append(pair('other', result([{ type: 'reasoning', text: 'why' }, { type: 'text', text: 'same' }])));
    const before = readFileSync(path); const snapshot = journal.snapshot();
    const changes = pair('r', result([{ type: 'reasoning', text: 'why' }, { type: 'text', text: 'same' }]));
    damage(changes);
    assert.throws(() => journal.append(changes), code('corrupt-session'));
    assert.deepEqual(readFileSync(path), before); assert.equal(journal.seq, 1);
    assert.deepEqual(journal.snapshot(), snapshot); assert.deepEqual(journal.records, snapshot);
    assert.deepEqual(journal.versions('request:r'), []);
    journal.append([{ id: 'failure', value: { status: 'failed' } }]);
    assert.equal(journal.seq, 2);
  });
});

test('body file and directory fsyncs finish before the first Journal write', t => {
  const { path, journal, bodies } = space(t);
  const handle = (journal as unknown as { handle: number }).handle;
  const events: string[] = [];
  const paths = new Map<number, string>();
  const open = fs.openSync; const sync = fs.fsyncSync; const write = fs.writeSync; const rename = fs.renameSync;
  t.mock.method(fs, 'openSync', (...args: Parameters<typeof fs.openSync>) => {
    const fd = open(...args); paths.set(fd, String(args[0])); return fd;
  });
  t.mock.method(fs, 'fsyncSync', (fd: number) => { events.push(`sync:${paths.get(fd) ?? fd}`); return sync(fd); });
  t.mock.method(fs, 'writeSync', (fd: number, ...args: unknown[]) => {
    events.push(fd === handle ? 'journal-write' : 'body-write'); return Reflect.apply(write, fs, [fd, ...args]) as number;
  });
  t.mock.method(fs, 'renameSync', (...args: Parameters<typeof fs.renameSync>) => { events.push('rename'); return rename(...args); });
  syncBuiltinESMExports();
  try { journal.append(pair('r', result([{ type: 'text', text: 'x'.repeat(9000) }]))); }
  finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
  const commit = events.indexOf('journal-write');
  const parentSync = events.indexOf(`sync:${dirname(path)}`);
  const fileSync = events.findIndex(event => event.includes('.response-') && event.startsWith('sync:'));
  const renameAt = events.indexOf('rename');
  const directorySync = events.indexOf(`sync:${bodies}`);
  assert.ok(commit > 0);
  assert.ok(parentSync >= 0 && parentSync < commit);
  assert.ok(events.indexOf('body-write') >= 0 && events.indexOf('body-write') < fileSync);
  assert.ok(fileSync >= 0 && fileSync < renameAt);
  assert.ok(renameAt >= 0 && renameAt < directorySync);
  assert.ok(directorySync >= 0 && directorySync < commit);
  assert.ok(events.lastIndexOf(`sync:${handle}`) > commit);
});

for (const failure of ['write', 'file-sync', 'parent-sync', 'body-directory-sync'] as const) {
  test(`body ${failure} failure permits a later small failure batch on the same Journal`, t => {
    const { path, journal, bodies } = space(t);
    const handle = (journal as unknown as { handle: number }).handle;
    const paths = new Map<number, string>();
    const open = fs.openSync; const sync = fs.fsyncSync; const write = fs.writeSync;
    t.mock.method(fs, 'openSync', (...args: Parameters<typeof fs.openSync>) => {
      const fd = open(...args); paths.set(fd, String(args[0])); return fd;
    });
    t.mock.method(fs, 'fsyncSync', (fd: number) => {
      const target = paths.get(fd);
      if ((failure === 'file-sync' && target?.includes('.response-'))
        || (failure === 'parent-sync' && target === dirname(path))
        || (failure === 'body-directory-sync' && target === bodies)) throw new Error('disk failed');
      return sync(fd);
    });
    t.mock.method(fs, 'writeSync', (fd: number, ...args: unknown[]) => {
      if (failure === 'write' && fd !== handle) throw new Error('disk full');
      return Reflect.apply(write, fs, [fd, ...args]) as number;
    });
    syncBuiltinESMExports();
    try {
      assert.throws(() => journal.append(pair('r', result([{ type: 'text', text: 'x'.repeat(9000) }]))), code('storage-failed'));
    } finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
    assert.equal(readFileSync(path).length, 0); assert.equal(journal.seq, 0); assert.equal(journal.records.size, 0);
    assert.deepEqual(journal.snapshot(), new Map()); assert.deepEqual(journal.versions('request:r'), []);
    journal.append([{ id: 'attempt:r:1', value: { number: 1, status: 'failed', error: { code: 'storage-failed' } } }]);
    assert.equal(journal.seq, 1);
  });
}

test('an existing body address is checked and synced; damaged bytes cannot be trusted or adopted', t => {
  const { path, journal, bodies } = space(t);
  const response = result([{ type: 'text', text: 'x'.repeat(9000) }]);
  journal.append(pair('one', response));
  const body = join(bodies, readdirSync(bodies)[0]);
  journal.append(pair('two', response));
  assert.equal(readdirSync(bodies).length, 1);
  const original = readFileSync(body);
  original[0] ^= 1; writeFileSync(body, original);
  const before = readFileSync(path); const snapshot = journal.snapshot();
  assert.throws(() => journal.append(pair('three', response)), code('storage-failed'));
  assert.deepEqual(readFileSync(path), before); assert.deepEqual(journal.snapshot(), snapshot); assert.equal(journal.seq, 2);
  journal.append([{ id: 'failure', value: true }]);
  assert.equal(journal.seq, 3);
});

test('an unrelated field still exceeds the physical 1MiB cap and its orphan body is never adopted', t => {
  const { path, journal, bodies } = space(t);
  const changes = pair('r', result([{ type: 'text', text: 'x'.repeat(9000) }]));
  object(changes[0].value).other = 'x'.repeat(MAX_RECORD_BYTES);
  assert.throws(() => journal.append(changes), code('record-too-large'));
  assert.equal(readFileSync(path).length, 0); assert.equal(journal.seq, 0); assert.equal(journal.records.size, 0);
  assert.deepEqual(journal.snapshot(), new Map()); assert.deepEqual(journal.versions('request:r'), []);
  assert.equal(readdirSync(bodies).length, 1);
  journal.close();
  const cold = new Journal(path);
  try { assert.equal(cold.seq, 0); assert.equal(cold.records.size, 0); cold.append([{ id: 'failure', value: true }]); }
  finally { cold.close(); }
});

for (const failure of ['write', 'fsync'] as const) {
  test(`Journal ${failure} failure keeps the original faulted rule after body durability`, t => {
    const { path, journal } = space(t);
    const handle = (journal as unknown as { handle: number }).handle;
    const sync = fs.fsyncSync;
    const seam = journal as unknown as { writeAll: (handle: number, buffer: Buffer) => void };
    const write = seam.writeAll.bind(journal);
    if (failure === 'write') seam.writeAll = () => { throw new Error('write failed'); };
    else { t.mock.method(fs, 'fsyncSync', (fd: number) => { if (fd === handle) throw new Error('sync failed'); return sync(fd); }); syncBuiltinESMExports(); }
    try { assert.throws(() => journal.append(pair('r', result([{ type: 'text', text: 'x'.repeat(9000) }]))), code('storage-failed')); }
    finally { seam.writeAll = write; t.mock.restoreAll(); syncBuiltinESMExports(); }
    const before = readFileSync(path);
    assert.equal(journal.seq, 0); assert.equal(journal.records.size, 0); assert.deepEqual(journal.snapshot(), new Map());
    assert.throws(() => journal.append([{ id: 'failure', value: true }]), code('storage-failed'));
    assert.deepEqual(readFileSync(path), before);
  });
}

const damageKinds = ['missing', 'hash', 'length', 'utf8', 'json', 'shape', 'blocks', 'block-extra', 'descriptor-extra', 'descriptor-hash', 'descriptor-size', 'reference', 'ordinal', 'stop', 'physical-text'] as const;
for (const tail of [false, true]) {
  test(`mandatory body/reference damage rejects ${tail ? 'complete unterminated tail' : 'complete line'} unchanged`, async t => {
    for (const damage of damageKinds) await t.test(damage, child => {
      const { path, journal, bodies } = space(child);
      journal.append(pair('r', result([{ type: 'text', text: 'x'.repeat(9000) }])));
      journal.close();
      const row = rows(path)[0];
      const request = object(row.changes[0].value); const attempt = object(row.changes[1].value);
      const descriptor = object(request.resultBody);
      const target = join(bodies, `${String(descriptor.artifactRef)}.json`);
      if (damage === 'missing') fs.unlinkSync(target);
      else if (damage === 'hash') { const body = readFileSync(target); body[0] ^= 1; writeFileSync(target, body); }
      else if (damage === 'length') descriptor.bytes = Number(descriptor.bytes) + 1;
      else if (damage === 'descriptor-extra') descriptor.extra = true;
      else if (damage === 'descriptor-hash') descriptor.artifactRef = 'A'.repeat(64);
      else if (damage === 'descriptor-size') descriptor.bytes = Number.MAX_SAFE_INTEGER + 1;
      else if (damage === 'reference') attempt.responseRef = 'foreign';
      else if (damage === 'ordinal') attempt.number = 2;
      else if (damage === 'stop') attempt.stop = 'tools';
      else if (damage === 'physical-text') attempt.text = 'x'.repeat(9000);
      else {
        const body = damage === 'utf8' ? Buffer.from([0xff]) : Buffer.from(damage === 'json' ? '{'
          : damage === 'shape' ? '{"other":[]}' : damage === 'blocks' ? '{"blocks":[{"type":"image","text":"x"}]}'
            : '{"blocks":[{"type":"text","text":"x","extra":true}]}');
        descriptor.artifactRef = createHash('sha256').update(body).digest('hex'); descriptor.bytes = body.length;
        writeFileSync(join(bodies, `${String(descriptor.artifactRef)}.json`), body);
      }
      const bytes = Buffer.from(JSON.stringify(row) + (tail ? '' : '\n'));
      writeFileSync(path, bytes);
      // A failed tail hydration must release its newly opened append handle.
      const open = fs.openSync; const close = fs.closeSync; let writer: number | undefined; const closed: number[] = [];
      t.mock.method(fs, 'openSync', (...args: Parameters<typeof fs.openSync>) => {
        const fd = open(...args); if (String(args[0]) === path && args[1] === 'a') writer = fd; return fd;
      });
      t.mock.method(fs, 'closeSync', (fd: number) => {
        closed.push(fd); close(fd);
        if (tail && damage === 'missing' && fd === writer) throw new Error('cleanup must not mask corrupt-session');
      });
      syncBuiltinESMExports();
      try { assert.throws(() => new Journal(path), code('corrupt-session')); }
      finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
      if (tail) { assert.notEqual(writer, undefined); assert.ok(closed.includes(writer!)); }
      assert.deepEqual(readFileSync(path), bytes);
    });
  });
}

test('complete response tail is hydrated before newline repair; a torn outer batch still truncates', t => {
  const { path, journal } = space(t);
  const changes = pair('r', result([{ type: 'text', text: '雪🙂"'.repeat(4000) }]));
  changes.reverse(); journal.append(changes);
  const expected = journal.snapshot(); journal.close();
  const complete = readFileSync(path);
  writeFileSync(path, complete.subarray(0, -1));
  const repaired = new Journal(path);
  try { assert.deepEqual(repaired.snapshot(), expected); assert.equal(repaired.seq, 1); }
  finally { repaired.close(); }
  assert.deepEqual(readFileSync(path), complete);
  writeFileSync(path, Buffer.concat([complete, Buffer.from('{"version":1,"seq":2,"changes":[')]));
  const truncated = new Journal(path);
  try { assert.deepEqual(truncated.snapshot(), expected); assert.equal(truncated.seq, 1); }
  finally { truncated.close(); }
  assert.deepEqual(readFileSync(path), complete);
});
