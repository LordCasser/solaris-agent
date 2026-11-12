/** S6 configuration: kind-specific declaration and persistent session snapshot. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import {
  createAgentServer,
  defineGenerationChannel,
  defineInteractiveChannel,
  defineLoopChannel,
  defineWorkflowChannel,
  ServiceError,
} from '../src/index.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { PRINCIPAL, PROVIDER, ScriptProtocol } from './fakes.js';

type LimitsInput = { maxConcurrentTools?: number };

function declaredLimits(value: unknown): LimitsInput {
  return { maxConcurrentTools: value as number };
}

function interactive(limit?: unknown) {
  return defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.',
    ...(limit === undefined ? {} : { limits: declaredLimits(limit) }),
  });
}

function workflow(limit?: unknown) {
  return defineWorkflowChannel({
    name: 'flow', version: '1',
    execute: { configurations: { main: { model: 'prov/text', instructions: 'Investigate.' } } },
    initial: content => content,
    advance: () => undefined,
    ...(limit === undefined ? {} : { limits: declaredLimits(limit) }),
  });
}

function loop(limit?: unknown) {
  return defineLoopChannel({
    name: 'loop', version: '1', intervalMs: 1000,
    execute: { configurations: { main: { model: 'prov/text', instructions: 'Investigate.' } } },
    initial: content => content,
    advance: () => undefined,
    ...(limit === undefined ? {} : { limits: declaredLimits(limit) }),
  });
}

function isCode(error: unknown, code: string): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  return true;
}

function serverForChannel(dataDir: string, channel: ReturnType<typeof interactive>, protocol: ProviderProtocol): AgentServer {
  return createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}

function server(dataDir: string, channelLimit: number | undefined, protocol: ProviderProtocol): AgentServer {
  return serverForChannel(dataDir, interactive(channelLimit), protocol);
}

test('interactive, workflow and loop declare only positive safe-integer concurrency limits', () => {
  const kinds = [interactive, workflow, loop];
  for (const makeChannel of kinds) {
    for (const limit of [1, 2, Number.MAX_SAFE_INTEGER]) {
      assert.equal(makeChannel(limit).limits.maxConcurrentTools, limit);
    }
    assert.equal(makeChannel().limits.maxConcurrentTools, undefined, 'omission remains absent for the consumer default');
    for (const invalid of [false, 1.5, null, 0, Number.MAX_SAFE_INTEGER + 1]) {
      assert.throws(() => makeChannel(invalid), error => isCode(error, 'invalid-limits'));
    }
  }
  assert.throws(() => defineGenerationChannel({
    name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.',
    limits: declaredLimits(1),
  }), error => isCode(error, 'invalid-limits'));
});

test('cold reopen keeps the concurrency limit captured by the original session', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-limit-'));
  const sessionId = randomUUID();
  const firstProtocol = new ScriptProtocol();
  const firstChannel = interactive(2);
  const firstServer = serverForChannel(dataDir, firstChannel, firstProtocol);
  let firstClosed = false;
  t.after(async () => {
    if (!firstClosed) await firstServer.close();
    rmSync(dataDir, { recursive: true, force: true });
  });

  const created = firstServer.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  firstChannel.limits.maxConcurrentTools = 7;
  assert.equal(created.channel.kind, 'interactive');
  if (created.channel.kind !== 'interactive') assert.fail('created channel kind changed');
  assert.equal(created.channel.limits.maxConcurrentTools, 2, 'session has a copied configuration snapshot');
  const journalPath = join(dataDir, 'chat', `${sessionId}.jsonl`);
  const initialLine = JSON.parse(readFileSync(journalPath, 'utf8').trim()) as {
    changes: { id: string; value: Record<string, unknown> }[];
  };
  assert.equal(initialLine.changes.find(change => change.id === 'session')?.value.maxConcurrentTools, 2);
  assert.equal(Object.hasOwn(created.view(), 'maxConcurrentTools'), false, 'snapshot stays out of the public view');
  await firstServer.close();
  firstClosed = true;

  const nextProtocol = new ScriptProtocol();
  const nextServer = server(dataDir, 9, nextProtocol);
  t.after(() => nextServer.close());
  const restored = nextServer.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(restored.channel.kind, 'interactive');
  if (restored.channel.kind !== 'interactive') assert.fail('restored channel kind changed');
  assert.equal(restored.channel.limits.maxConcurrentTools, 2);
  const newSession = nextServer.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal(newSession.channel.kind, 'interactive');
  if (newSession.channel.kind !== 'interactive') assert.fail('new session channel kind changed');
  assert.equal(newSession.channel.limits.maxConcurrentTools, 9, 'new sessions use the redeployed declaration');
  assert.equal(nextProtocol.requests.length, 0, 'session creation and restoration do not dispatch work');
});

test('an omitted declaration snapshots its consumer default as one', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-limit-default-'));
  const sessionId = randomUUID();
  const original = server(dataDir, undefined, new ScriptProtocol());
  let originalClosed = false;
  t.after(async () => {
    if (!originalClosed) await original.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  original.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  await original.close();
  originalClosed = true;

  const redeployed = server(dataDir, 4, new ScriptProtocol());
  t.after(() => redeployed.close());
  const restored = redeployed.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(restored.channel.kind, 'interactive');
  if (restored.channel.kind !== 'interactive') assert.fail('restored channel kind changed');
  assert.equal(restored.channel.limits.maxConcurrentTools, 1);
});
