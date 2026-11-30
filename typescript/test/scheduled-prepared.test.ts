/** Restore the same prepared JSON that a scheduled producer received. */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { originalPrepared, prepare, referencePrepared } from '../src/runtime/tools/arguments.js';
import { defineTool } from '../src/definitions/tool.js';

const corruptSession = { name: 'ServiceError', code: 'corrupt-session', status: 503 };

function temporaryArtifacts(t: TestContext): string {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-scheduled-prepared-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

function saveArtifactFixture(dir: string, data: Buffer): { preparedRef: string; bytes: number } {
  const preparedRef = createHash('sha256').update(data).digest('hex');
  writeFileSync(join(dir, `${preparedRef}.json`), data);
  return { preparedRef, bytes: data.byteLength };
}

test('scheduled producer reads restore host parse results materialized as any JSON shape', t => {
  const dir = temporaryArtifacts(t);
  for (const value of [0, false, '{"preparedRef":"literal","bytes":1}', ['first', 'second'], { resource: 'first' }, null]) {
    const tool = defineTool({
      name: 'work', description: 'Use the prepared value.', parameters: { type: 'object' },
      parse: () => ({ toJSON: () => value }), execute: args => args,
    });
    const prepared = referencePrepared(prepare(tool, '{}'), dir);
    assert.deepEqual(originalPrepared(prepared, dir), value);
  }
});

test('inline prepared reads copy nested values and only recognize the exact marker shape', t => {
  const dir = temporaryArtifacts(t);
  const nested = { preparedRef: 'literal', bytes: 1 };
  const inline = { ...nested, resources: [nested] };
  const restored = originalPrepared(inline, dir) as typeof inline;
  assert.deepEqual(restored, inline);
  assert.notStrictEqual(restored, inline);
  assert.notStrictEqual(restored.resources, inline.resources);
  assert.notStrictEqual(restored.resources[0], inline.resources[0]);
  for (const value of [{ preparedRef: 'literal' }, { argumentsRef: 'literal', bytes: 1 }, [nested]]) {
    assert.deepEqual(originalPrepared(value, dir), value);
  }
});

test('preparedRef round-trips large strings, arrays and objects with UTF-8 byte lengths', t => {
  const dir = temporaryArtifacts(t);
  const resource = '范围📦'.repeat(10_000);
  for (const value of [resource, [resource], { resource }]) {
    const data = Buffer.from(JSON.stringify(value), 'utf8');
    const marker = referencePrepared(value, dir);
    assert.deepEqual(marker, { preparedRef: createHash('sha256').update(data).digest('hex'), bytes: data.byteLength });
    assert.deepEqual(originalPrepared(marker, dir), value);
  }
});

test('exact prepared markers reject invalid fields, missing files and byte or digest mismatches', t => {
  const dir = temporaryArtifacts(t);
  const marker = saveArtifactFixture(dir, Buffer.from('"范围"'));
  for (const bytes of [-1, 0.5, String(marker.bytes), Number.MAX_SAFE_INTEGER + 1, marker.bytes - 1]) {
    assert.throws(() => originalPrepared({ ...marker, bytes }, dir), corruptSession);
  }
  for (const preparedRef of [23, 'malformed', '0'.repeat(64)]) {
    assert.throws(() => originalPrepared({ ...marker, preparedRef }, dir), corruptSession);
  }
  writeFileSync(join(dir, `${marker.preparedRef}.json`), '"封存"');
  assert.throws(() => originalPrepared(marker, dir), corruptSession);
});

test('matching artifact digests and lengths still require valid UTF-8 and JSON', t => {
  const dir = temporaryArtifacts(t);
  for (const [label, data] of [
    ['invalid UTF-8 inside a JSON string', Buffer.from([0x22, 0xff, 0x22])],
    ['invalid JSON syntax', Buffer.from('{"resource":}')],
    ['BOM before JSON text', Buffer.from('\uFEFFnull')],
  ] as const) {
    const marker = saveArtifactFixture(dir, data);
    assert.throws(() => originalPrepared(marker, dir), corruptSession, label);
  }
});
