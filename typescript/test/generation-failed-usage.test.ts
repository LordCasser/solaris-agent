/** Public generation failures retain the protocol's original attempt accounting. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { ModelError } from '../src/index.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import { FakeProtocol, makeServer, PRINCIPAL } from './fakes.js';

test('generation transport failure retains confirmed input usage through cold reopen', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-generation-failed-usage-'));
  let calls = 0;
  const protocol: ProviderProtocol = {
    async *stream(): AsyncGenerator<ModelEvent> {
      calls += 1;
      yield { type: 'usage', usage: { input: 100, cacheRead: 60 }, finalFields: ['input', 'cacheRead'] };
      throw new ModelError('transport');
    },
  };
  const server = makeServer(dataDir, protocol);
  const cold = new FakeProtocol();
  let reopened: ReturnType<typeof makeServer> | undefined;
  t.after(async () => {
    await server.close();
    await reopened?.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'transport', retryable: true });
  await session.whenIdle();
  const attempts = [...session.journal.records.entries()].filter(([id]) => id.startsWith('attempt:'));
  assert.equal(attempts.length, 1);
  const attempt = attempts[0][1] as Record<string, unknown>;
  assert.equal(attempt.status, 'failed');
  assert.deepEqual(attempt.error, { code: 'transport' });
  assert.deepEqual(attempt.usage, { input: 100, cacheRead: 60 });
  assert.deepEqual(attempt.finalFields, ['input', 'cacheRead']);
  const view = session.usage();
  assert.equal(view.totals.attempts, 1);
  assert.deepEqual(view.totals.tokens.input, { observed: 100, reportedAttempts: 1, finalAttempts: 1 });
  assert.deepEqual(view.totals.tokens.cacheRead, { observed: 60, reportedAttempts: 1, finalAttempts: 1 });
  assert.equal(view.totals.tokens.output.observed, null);
  assert.equal(view.totals.tokens.total, null);
  assert.equal(calls, 1);
  await server.close();
  reopened = makeServer(dataDir, cold);
  const restored = reopened.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.deepEqual(restored.usage(), view);
  assert.equal(cold.calls, 0);
});

test('generation denied before dispatch creates no attempt or measured usage', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-generation-denied-usage-'));
  const protocol = new FakeProtocol();
  const server = makeServer(dataDir, protocol, { authorize: access => access.action !== 'execute' });
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'forbidden' });
  assert.equal([...session.journal.records.keys()].some(id => id.startsWith('attempt:')), false);
  assert.equal(session.usage().totals.attempts, 0);
  assert.equal(protocol.calls, 0);
});
