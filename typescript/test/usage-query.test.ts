/** Exact usage query identities and optional TypeScript fields. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createAgentServer, defineGenerationChannel, ServiceError } from '../src/index.js';
import type { UsageQuery } from '../src/index.js';
import { usageQuery } from '../src/core/surface/usageScope.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

function error(code: string, status: number) {
  return (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;
}

test('optional undefined fields are omitted from the copied query', () => {
  assert.deepEqual(usageQuery({ requestId: undefined, investigationRef: undefined }), {});
  assert.deepEqual(usageQuery({ requestId: 'r1', investigationRef: undefined }), { requestId: 'r1' });
  assert.throws(() => usageQuery({ requestId: undefined, investigationRef: 'root' }), error('invalid-usage-scope', 400));
});

test('nonempty string identities retain all characters', () => {
  assert.deepEqual(usageQuery({ requestId: ' ', investigationRef: '\t' }), { requestId: ' ', investigationRef: '\t' });
  assert.deepEqual(usageQuery({ requestId: ' r1 ' }), { requestId: ' r1 ' });
});

test('invalid fields, unknown keys and custom prototypes remain rejected', () => {
  for (const key of ['requestId', 'investigationRef']) {
    for (const value of ['', null, 1]) {
      assert.throws(() => usageQuery({ requestId: 'r1', [key]: value }), error('invalid-usage-scope', 400));
    }
  }
  for (const value of [{ extra: undefined }, { [Symbol('query')]: undefined }, Object.create({ requestId: 'r1' })]) {
    assert.throws(() => usageQuery(value), error('invalid-usage-scope', 400));
  }
  assert.deepEqual(usageQuery(Object.assign(Object.create(null), { requestId: undefined })), {});
});

test('public usage omits undefined, resolves exact unknown references and copies before authorization reentry', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-usage-query-'));
  let mutate = false;
  const options: UsageQuery = { requestId: undefined, investigationRef: undefined };
  const server = createAgentServer({
    dataDir,
    channels: [defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.' })],
    providers: [PROVIDER], protocol: new FakeProtocol(), resolveCredential: () => 'secret',
    authorize: access => {
      if (access.action === 'read' && mutate) {
        options.requestId = 'missing';
        options.investigationRef = 'changed';
      }
      return true;
    },
  });
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const whole = session.usage();
  assert.deepEqual(session.usage(options), whole);
  for (const requestId of [' ', 'missing']) {
    assert.throws(() => session.usage({ requestId }), error('usage-scope-not-found', 404));
  }
  assert.throws(() => session.usage({ requestId: '' }), error('invalid-usage-scope', 400));
  mutate = true;
  assert.deepEqual(session.usage(options), whole);
  assert.deepEqual(options, { requestId: 'missing', investigationRef: 'changed' });
});
