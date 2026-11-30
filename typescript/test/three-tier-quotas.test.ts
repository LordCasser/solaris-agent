/** Layer 1: Three-tier decoupled quotas (Tier 1 auto-reset, Tier 2 watchdogs + heartbeat, Tier 3 quota_paused + resume). */
import assert from 'node:assert/strict';
import test from 'node:test';
import { defineTool, ServiceError } from '../src/index.js';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

const tickTool = defineTool({
  name: 'tick',
  description: 'Simple fast tool.',
  parameters: { type: 'object', properties: {} },
  execute: () => ({ ok: true }),
});

test('Tier 1 maxTurnSteps enforces per-turn cap and auto-resets when returning to idle', async t => {
  const dataDir = tempDataDir(t, 'solaris-l1-tier1-');
  const protocol = new MockProtocol([
    // Turn 1: 2 tool steps run, then step 3 is blocked BEFORE calling model by maxTurnSteps: 2
    { text: '', stop: 'tools', toolCalls: [{ id: 't1', name: 'tick', arguments: '{}' }] },
    { text: '', stop: 'tools', toolCalls: [{ id: 't2', name: 'tick', arguments: '{}' }] },
    // Turn 2: fresh budget allows 2 steps and completes!
    { text: '', stop: 'tools', toolCalls: [{ id: 't4', name: 'tick', arguments: '{}' }] },
    { text: 'turn 2 ok', stop: 'stop' },
  ]);

  const profile = makeProfile({
    id: 't1-p',
    tools: ['tick'],
    limits: { maxTurnSteps: 2 },
  });
  const server = await makeTestServer(dataDir, protocol, {
    profiles: [profile],
    registeredTools: [tickTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 't1-p' });
  await session.submit('turn 1');
  await session.whenIdle();

  let turns = session.turns('main');
  assert.equal(turns.length, 1);
  assert.equal(turns[0]!.status, 'failed');
  if (turns[0]!.status === 'failed') {
    assert.equal(turns[0]!.code, 'turn-step-limit');
  }
  assert.equal(session.conversations.get('main')!.record().lifecycle, 'idle');

  // Turn 2 gets a clean reset Tier 1 budget (steps = 0)
  await session.submit('turn 2');
  await session.whenIdle();
  turns = session.turns('main');
  assert.equal(turns.length, 2);
  assert.equal(turns[1]!.status, 'completed');
  if (turns[1]!.status === 'completed') {
    assert.equal(turns[1]!.output, 'turn 2 ok');
  }
  await session.close();
});

test('Tier 2 toolExecutionTimeoutMs isolates hung tool while heartbeat() keeps healthy slow tool alive', async t => {
  const dataDir = tempDataDir(t, 'solaris-l1-tier2-');
  let heartbeatsSent = 0;

  const slowHealthy = defineTool({
    name: 'slow_healthy',
    description: 'Beats heartbeat and succeeds.',
    parameters: { type: 'object', properties: {} },
    execute: async (_args, ctx) => {
      for (let i = 0; i < 4; i += 1) {
        await new Promise(r => setTimeout(r, 40));
        ctx.heartbeat?.();
        heartbeatsSent += 1;
      }
      return { alive: true };
    },
  });

  const hungTool = defineTool({
    name: 'hung',
    description: 'Never finishes.',
    parameters: { type: 'object', properties: {} },
    execute: async (_args, ctx) => {
      await new Promise((_r, reject) => {
        ctx.signal.addEventListener('abort', () => reject(new Error('aborted')), { once: true });
      });
      return { unreachable: true };
    },
  });

  const protocol = new MockProtocol([
    {
      text: '',
      stop: 'tools',
      toolCalls: [
        { id: 'h1', name: 'slow_healthy', arguments: '{}' },
        { id: 'h2', name: 'hung', arguments: '{}' },
      ],
    },
    { text: 'recovered from hung sibling', stop: 'stop' },
  ]);

  const profile = makeProfile({
    id: 't2-p',
    tools: ['slow_healthy', 'hung'],
    toolScheduling: { maxConcurrentTools: 2 },
    limits: { toolExecutionTimeoutMs: 110 },
  });
  const server = await makeTestServer(dataDir, protocol, {
    profiles: [profile],
    registeredTools: [slowHealthy, hungTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 't2-p' });
  await session.submit('run both');
  await session.whenIdle();

  assert.equal(heartbeatsSent, 4);
  const facts = session.toolFacts('main');
  const healthyFact = facts.find(f => f.name === 'slow_healthy');
  const hungFact = facts.find(f => f.name === 'hung');
  assert.equal(healthyFact?.status, 'succeeded');
  assert.equal(hungFact?.status, 'failed');
  assert.equal(hungFact?.error?.code, 'tool-timeout');

  // Turn itself stays alive and finishes cleanly!
  const turns = session.turns('main');
  assert.equal(turns[0]!.status, 'completed');
  await session.close();
});

test('Tier 3 maxSessionTokens parks in recoverable Paused(quota_paused) across restart, then resumes after updateLimits', async t => {
  const dataDir = tempDataDir(t, 'solaris-l1-tier3-');
  const protocol = new MockProtocol([
    // Step 1 consumes 80 + 40 = 120 tokens (>= watermark 100) and asks for a tool
    {
      text: '',
      stop: 'tools',
      toolCalls: [{ id: 'q1', name: 'tick', arguments: '{}' }],
      usage: { input: 80, output: 40 },
    },
    // Step 2 runs only AFTER updateLimits + resume
    {
      text: 'resumed and completed',
      stop: 'stop',
      usage: { input: 50, output: 20 },
    },
  ]);

  const profile = makeProfile({
    id: 't3-p',
    tools: ['tick'],
    limits: { maxSessionTokens: 100 },
  });
  const server = await makeTestServer(dataDir, protocol, {
    profiles: [profile],
    registeredTools: [tickTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'quota-1', profileId: 't3-p' });
  await session.submit('spend tokens');
  await session.whenIdle();

  // Conversation parked in Paused(quota_paused), NOT failed or destroyed!
  const mainRec = session.conversations.get('main')!.record();
  assert.equal(mainRec.lifecycle, 'paused');
  assert.equal(mainRec.pauseReason, 'quota_paused');
  assert.equal(protocol.calls, 1);

  // Resume before raising limit must reject with session-token-quota-reached
  await assert.rejects(
    session.resume('main'),
    (e: unknown) => e instanceof ServiceError && e.code === 'session-token-quota-reached',
  );

  // Survives cold reopen + recover()
  await session.close();
  const reopened = await server.openSession('quota-1');
  const report = await reopened.recover();
  assert.equal(report.compatible, true);
  assert.equal(reopened.conversations.get('main')!.record().lifecycle, 'paused');
  assert.equal(reopened.conversations.get('main')!.record().pauseReason, 'quota_paused');

  // Raise Tier 3 watermark and resume -> completes cleanly!
  await reopened.updateLimits({ maxSessionTokens: 500 });
  await reopened.resume('main');
  await reopened.whenIdle();

  assert.equal(reopened.conversations.get('main')!.record().lifecycle, 'idle');
  assert.equal(protocol.calls, 2);
  const turns = reopened.turns('main');
  assert.equal(turns[0]!.status, 'completed');
  if (turns[0]!.status === 'completed') {
    assert.equal(turns[0]!.output, 'resumed and completed');
  }
  await reopened.close();
});
