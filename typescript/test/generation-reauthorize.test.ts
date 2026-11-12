/** Execute is rechecked after a generation attempt is registered, before send. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineGenerationChannel } from '../src/index.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, ResolveCredential, Session } from '../src/session/session.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

type JournalChange = { id: string; value: Record<string, unknown> };

function attempts(dataDir: string, session: Session): JournalChange[] {
  const text = readFileSync(join(dataDir, 'gen', `${session.sessionId}.jsonl`), 'utf8');
  const lines = text.trimEnd().split('\n').map(line => JSON.parse(line) as { changes: JournalChange[] });
  return lines.flatMap(line => line.changes).filter(change => change.id.startsWith('attempt:'));
}

function open(t: TestContext, protocol: FakeProtocol, authorize: Authorize, resolveCredential: ResolveCredential): { dataDir: string; server: AgentServer } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-reauthorize-'));
  const server = createAgentServer({
    dataDir,
    channels: [defineGenerationChannel({
      name: 'gen',
      version: '1',
      model: 'prov/text',
      instructions: 'Answer briefly.',
      sampling: { maxOutputTokens: 256 },
    })],
    providers: [PROVIDER],
    authorize,
    resolveCredential,
    protocol,
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { dataDir, server };
}

test('revoke during credential resolution does not send', async t => {
  const protocol = new FakeProtocol({ text: 'answer' });
  const execute = { allow: true, checks: 0 };
  const authorize: Authorize = access => {
    if (access.action !== 'execute') return true;
    execute.checks += 1;
    return execute.allow;
  };
  const resolveCredential: ResolveCredential = () => {
    execute.allow = false;
    return 'secret';
  };
  const { dataDir, server } = open(t, protocol, authorize, resolveCredential);
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'forbidden' });
  assert.equal(protocol.calls, 0);
  assert.ok(execute.checks >= 2);
  const recorded = attempts(dataDir, session);
  assert.deepEqual(recorded.map(change => change.value.status), ['pending', 'failed']);
  const [pending, failed] = recorded;
  assert.equal(failed.id, pending.id);
  assert.equal(failed.value.number, pending.value.number);
  assert.equal(failed.value.startedAt, pending.value.startedAt);
  assert.deepEqual(failed.value.error, { code: 'forbidden' });
  assert.equal('usage' in failed.value, false);
});

test('unconfirmed execute after registration blocks', async t => {
  const protocol = new FakeProtocol({ text: 'answer' });
  const execute: { decision: boolean | null } = { decision: true };
  const authorize: Authorize = access => (access.action === 'execute' ? execute.decision : true);
  const resolveCredential: ResolveCredential = () => {
    execute.decision = null;
    return 'secret';
  };
  const { dataDir, server } = open(t, protocol, authorize, resolveCredential);
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(protocol.calls, 0);
  const recorded = attempts(dataDir, session);
  assert.deepEqual(recorded.map(change => change.value.status), ['pending', 'failed']);
  assert.deepEqual(recorded.at(-1)?.value.error, { code: 'authorization-unavailable' });
  assert.equal('usage' in (recorded.at(-1)?.value ?? {}), false);
  assert.notEqual(recorded.at(-1)?.value.status, 'pending');
});

test('stop before recheck stays cancelled', async t => {
  const protocol = new FakeProtocol({ text: 'answer' });
  const executeChecks: string[] = [];
  const authorize: Authorize = access => {
    if (access.action !== 'execute') return true;
    executeChecks.push(access.action);
    return executeChecks.length === 1;
  };
  let session: Session | undefined;
  let stopping: Promise<unknown> = Promise.resolve();
  const resolveCredential: ResolveCredential = () => {
    stopping = session!.cancel();
    return 'secret';
  };
  const { dataDir, server } = open(t, protocol, authorize, resolveCredential);
  session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.equal(await submission.join(1_000), true);
  assert.deepEqual(await submission.wait(), { status: 'cancelled' });
  await stopping;
  assert.equal(protocol.calls, 0);
  assert.deepEqual(executeChecks, ['execute']);
  assert.equal(session.view().status, 'cancelled');
  assert.equal(attempts(dataDir, session).some(change => change.value.status === 'pending'), false);
});

test('allowed recheck sends once', async t => {
  const protocol = new FakeProtocol({ text: 'answer' });
  const { server } = open(t, protocol, () => true, () => 'secret');
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.equal((await submission.wait()).status, 'completed');
  assert.equal(protocol.calls, 1);
});
