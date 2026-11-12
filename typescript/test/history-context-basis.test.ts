/** Actual snapshot coordinates are an internal History delivery, not a grant. */
import { randomUUID } from 'node:crypto';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineLoopChannel, ServiceError } from '../src/index.js';
import { captureHistory, readContext } from '../src/session/history.js';
import { isJsonObject } from '../src/util/json.js';
import { PRINCIPAL, PROVIDER, ScriptProtocol, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

test('captured identity and messages survive authorization append/rewind, prefix selection and caller mutation', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-context-basis-'));
  let effect: (() => void) | undefined;
  let right: boolean | undefined = true;
  const protocol = new ScriptProtocol();
  const server = createAgentServer({
    dataDir, channels: [defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Parent.' })],
    providers: [PROVIDER], protocol, resolveCredential: () => 'secret',
    authorize: access => {
      if (access.action === 'read') {
        const callback = effect; effect = undefined; callback?.();
        return right;
      }
      return true;
    },
  }) as AgentServer;
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  for (const content of ['A1', 'A2']) {
    assert.equal((await (await session.submit(content, content)).wait()).status, 'completed');
    await session.whenIdle();
  }
  const snapshot = captureHistory(session);
  const before = readContext(session, snapshot);
  const original = structuredClone(before.original);
  const points = session.safePoints();
  assert.ok(points.branch !== null);
  const expected = {
    branchId: snapshot.branchId, head: snapshot.head, untilCommit: snapshot.untilCommit,
    conversationKey: 'conversation', conversationId: 'main',
  };
  effect = () => {
    session.appendBusiness([{ id: 'private:basis', value: { marker: true } }]);
    const current = session.safePoints().branch;
    assert.ok(current !== null);
    session.rewind({ operationId: 'basis-fork', pointId: points.items[1].pointId, expectedHead: current });
  };
  const prepared = readContext(session, snapshot);
  assert.deepEqual(prepared.historySource, expected);
  assert.deepEqual(prepared.original, original);
  assert.deepEqual(prepared.messages, before.messages);
  assert.notEqual(captureHistory(session).branchId, expected.branchId);
  const prefix = readContext(session, snapshot, 'conversation', 2);
  assert.deepEqual(prefix.historySource, expected);
  assert.deepEqual(prefix.original, original.filter(message => message.index <= 2));
  prepared.historySource.branchId = 'caller-mutation';
  prepared.historySource.conversationId = 'caller-mutation';
  assert.deepEqual(before.historySource, expected);
  assert.deepEqual(readContext(session, snapshot).historySource, expected);
  assert.equal(snapshot.branchId, expected.branchId);
  assert.equal((snapshot.records.get('conversation') as { conversationId: string }).conversationId, 'main');
  const seq = session.journal.seq;
  const bytes = readFileSync(session.journal.path);
  const calls = protocol.requests.length;
  for (const [permission, code] of [[false, 'forbidden'], [undefined, 'authorization-unavailable']] as const) {
    right = permission;
    assert.throws(() => prepared.recheck(), error => error instanceof ServiceError && error.code === code);
  }
  right = true;
  prepared.recheck();
  assert.equal(session.journal.seq, seq);
  assert.deepEqual(readFileSync(session.journal.path), bytes);
  assert.equal(protocol.requests.length, calls);
});

test('real loop investigation delivers its stored lifecycle with null branch and head', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-loop-context-basis-'));
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: 'end-1', name: 'end', arguments: '{"answer":"done"}' }] }]);
  const channel = defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 3_600_000,
    execute: { configurations: { probe: {
      model: 'prov/text', instructions: 'Probe.',
      end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] },
    } } },
    initial: content => content,
    advance: async (_progress, ctx) => { ctx.finish(await ctx.investigate('scan', 'probe', 'material')); },
  });
  const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], protocol, authorize: () => true, resolveCredential: () => 'secret' }) as AgentServer;
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'tick', sessionId: randomUUID(), principal: PRINCIPAL });
  await session.submit('job', 'job');
  await session.whenIdle();
  const snapshot = captureHistory(session);
  const entry = [...snapshot.records].find(([key, value]) => key.startsWith('conversation:investigation:') && isJsonObject(value));
  assert.ok(entry !== undefined && isJsonObject(entry[1]));
  const seq = session.journal.seq;
  const calls = protocol.requests.length;
  const bytes = readFileSync(session.journal.path);
  const context = readContext(session, snapshot, entry[0]);
  assert.deepEqual(context.historySource, {
    branchId: null, head: null, untilCommit: snapshot.untilCommit,
    conversationKey: entry[0], conversationId: entry[1].conversationId,
  });
  assert.ok(context.original.some(message => message.role === 'assistant'));
  context.recheck();
  assert.equal(session.journal.seq, seq);
  assert.deepEqual(readFileSync(session.journal.path), bytes);
  assert.equal(protocol.requests.length, calls);
});
