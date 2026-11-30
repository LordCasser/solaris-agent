/** Layer 5: tool_approval slot release under maxConcurrentTools=1, allow/deny/timeout, and zero pre-approval execution. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { defineTool, ServiceError } from '../src/index.js';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

test('tool_approval releases concurrency slot while pending, writes pending before dispatchStarted, and executes only after approve', async t => {
  const dataDir = tempDataDir(t, 'solaris-l5-appr-slot-');
  let dangerousExecutions = 0;
  let safeExecutions = 0;

  const dangerousTool = defineTool({
    name: 'delete_db',
    description: 'Dangerous operation requiring human approval.',
    parameters: { type: 'object', properties: { target: { type: 'string' } }, required: ['target'] },
    approvalPolicy: 'always',
    execute: (args: { target: string }) => {
      dangerousExecutions += 1;
      return { deleted: args.target };
    },
  });

  const safeTool = defineTool({
    name: 'read_status',
    description: 'Safe read tool.',
    parameters: { type: 'object', properties: {} },
    approvalPolicy: 'never',
    execute: () => {
      safeExecutions += 1;
      return { healthy: true };
    },
  });

  const protocol = new MockProtocol([
    {
      text: '',
      stop: 'tools',
      toolCalls: [
        { id: 'd1', name: 'delete_db', arguments: '{"target":"old-cache"}' },
        { id: 's1', name: 'read_status', arguments: '{}' },
      ],
    },
    { text: 'approved and completed', stop: 'stop' },
  ]);

  // maxConcurrentTools: 1 proves delete_db MUST release its slot on pending approval so read_status can run!
  const profile = makeProfile({
    id: 'appr-p',
    tools: ['delete_db', 'read_status'],
    toolScheduling: { maxConcurrentTools: 1 },
    humanInteraction: { approvalTimeoutMs: 10_000 },
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [profile],
    registeredTools: [dangerousTool, safeTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'appr-p' });
  await session.submit('delete old-cache and check status');

  let approvalId = '';
  for (let i = 0; i < 100; i += 1) {
    const pending = session.interactions.listPending({ kind: 'tool_approval' });
    if (pending.length === 1 && safeExecutions === 1) {
      approvalId = pending[0]!.interactionId;
      break;
    }
    await new Promise(r => setTimeout(r, 10));
  }
  assert.ok(approvalId !== '', 'tool_approval must be pending while safe sibling ran in released slot');
  assert.equal(safeExecutions, 1, 'safe sibling must finish while approval released concurrency slot');
  assert.equal(dangerousExecutions, 0, 'dangerous tool MUST NOT execute before approval');

  // Verify call record has dispatchStarted === false while awaiting approval
  const dangerousFact = session.toolFacts('main').find(f => f.name === 'delete_db');
  assert.equal(dangerousFact?.dispatchStarted, false);
  assert.equal(dangerousFact?.interactionId, approvalId);

  // Now approve -> reclaims slot and executes exactly once!
  await session.interactions.resolve(approvalId, { approved: true });
  await session.whenIdle();

  assert.equal(dangerousExecutions, 1);
  assert.equal(session.toolFacts('main').find(f => f.name === 'delete_db')?.status, 'succeeded');
  assert.equal(session.turns('main')[0]!.status, 'completed');
  await session.close();
});

test('tool_approval denial and timeout never execute the tool and reject late resolves with 409', async t => {
  const dataDir = tempDataDir(t, 'solaris-l5-appr-deny-');
  let execCount = 0;

  const gatedTool = defineTool({
    name: 'wire_transfer',
    description: 'Transfer money.',
    parameters: { type: 'object', properties: { amount: { type: 'integer' } }, required: ['amount'] },
    approvalPolicy: (args: { amount: number }) => {
      if (args.amount < 10) return { status: 'allow' };
      if (args.amount > 10000) return { status: 'deny', reason: 'exceeds policy cap' };
      return { status: 'require_approval', summary: `Approve $${args.amount} transfer` };
    },
    execute: (args: { amount: number }) => {
      execCount += 1;
      return { transferred: args.amount };
    },
  });

  const protocol = new MockProtocol([
    // Turn 1: policy auto-deny (>10000) + human deny (500)
    {
      text: '',
      stop: 'tools',
      toolCalls: [
        { id: 't1', name: 'wire_transfer', arguments: '{"amount":99999}' },
        { id: 't2', name: 'wire_transfer', arguments: '{"amount":500}' },
      ],
    },
    { text: 'handled denials', stop: 'stop' },
    // Turn 2: approval timeout (200)
    {
      text: '',
      stop: 'tools',
      toolCalls: [{ id: 't3', name: 'wire_transfer', arguments: '{"amount":200}' }],
    },
    { text: 'handled timeout', stop: 'stop' },
  ]);

  const profile = makeProfile({
    id: 'deny-p',
    tools: ['wire_transfer'],
    humanInteraction: { approvalTimeoutMs: 70 },
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [profile],
    registeredTools: [gatedTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'deny-p' });
  await session.submit('transfer money');

  let denyId = '';
  for (let i = 0; i < 100; i += 1) {
    const list = session.interactions.listPending({ kind: 'tool_approval' });
    if (list.length === 1) {
      denyId = list[0]!.interactionId;
      break;
    }
    await new Promise(r => setTimeout(r, 10));
  }
  assert.ok(denyId !== '');
  await session.interactions.resolve(denyId, { approved: false, reason: 'suspicious recipient' });
  await session.whenIdle();
  assert.equal(execCount, 0);

  // Turn 2: let approval time out naturally
  let timedOutId = '';
  const sub = session.interactions.subscribe({ replayPending: false });
  const capture = (async () => {
    for await (const ev of sub) {
      timedOutId = ev.interactionId;
      break;
    }
  })();
  await session.submit('transfer 200');
  await session.whenIdle();
  await capture;

  assert.equal(execCount, 0);
  assert.equal(session.interactions.get(timedOutId)?.status, 'expired');
  await assert.rejects(
    session.interactions.resolve(timedOutId, { approved: true }),
    (e: unknown) => e instanceof ServiceError && e.code === 'interaction-already-settled' && e.status === 409,
  );
  await session.close();
});
