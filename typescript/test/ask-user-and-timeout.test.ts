/** Layer 5: ask_user zero-slot SuspendWait, turnDurationMs pausing, and bounded timeout fallbacks. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { defineTool, ServiceError } from '../src/index.js';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

test('ask_user suspends zero-slot without blocking sibling tool under maxConcurrentTools=1 and pauses turnDurationMs', async t => {
  const dataDir = tempDataDir(t, 'solaris-l5-ask-slot-');
  let siblingRanWhileAskPending = false;
  let pendingId = '';

  const workTool = defineTool({
    name: 'work',
    description: 'Concurrent domain tool.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ worked: true }),
  });

  const protocol = new MockProtocol([
    {
      text: '',
      stop: 'tools',
      toolCalls: [
        { id: 'u1', name: 'ask_user', arguments: '{"question":"Confirm?"}' },
        { id: 'w1', name: 'work', arguments: '{}' },
      ],
    },
    { text: 'both ask and sibling done', stop: 'stop' },
  ]);

  const profile = makeProfile({
    id: 'ask-p',
    tools: ['work'],
    toolScheduling: { maxConcurrentTools: 1 },
    humanInteraction: { allowAskUser: true, askTimeoutMs: 5_000 },
    // Bounded turnDurationMs (800ms): waiting 950ms on ask_user MUST NOT trip turnDurationMs because HITL wait pauses it!
    limits: { turnDurationMs: 800 },
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [profile],
    registeredTools: [workTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'ask-p' });
  await session.submit('ask and work');

  // Wait for ask_user pending AND sibling `work` to already complete while ask_user is still pending!
  for (let i = 0; i < 100; i += 1) {
    const items = session.interactions.listPending({ kind: 'ask_user' });
    if (items.length === 1) pendingId = items[0]!.interactionId;
    const workFact = session.toolFacts('main').find(f => f.name === 'work');
    if (pendingId && workFact?.status === 'succeeded') {
      siblingRanWhileAskPending = true;
      break;
    }
    await new Promise(r => setTimeout(r, 10));
  }
  assert.equal(siblingRanWhileAskPending, true, 'sibling tool must finish while ask_user holds zero concurrency slots');

  // Wait 950ms (> turnDurationMs 800ms) before replying -> turnDurationMs must stay paused!
  await new Promise(r => setTimeout(r, 950));
  await session.interactions.resolve(pendingId, { answer: 'Yes, proceed' });
  await session.whenIdle();

  const turns = session.turns('main');
  assert.equal(turns[0]!.status, 'completed', JSON.stringify(turns[0]));
  await session.close();
});

test('ask_user default timeout returns graceful non-error notice and rejects late resolve with 409', async t => {
  const dataDir = tempDataDir(t, 'solaris-l5-ask-timeout-');
  let sawTimeoutReceipt = false;

  const protocol = new MockProtocol(async (request, _signal, callIndex) => {
    if (callIndex === 1) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'a1', name: 'ask_user', arguments: '{"question":"Are you there?"}' }],
      };
    }
    const last = request.payload.messages.at(-1)!;
    assert.equal(last.role, 'tool');
    const body = JSON.parse(last.content) as { status?: string; answered?: boolean };
    assert.equal(body.status, 'timed_out');
    assert.equal(body.answered, false);
    sawTimeoutReceipt = true;
    return { text: 'proceeded with default after timeout', stop: 'stop' };
  });

  const profile = makeProfile({
    id: 'timeout-p',
    humanInteraction: { allowAskUser: true, askTimeoutMs: 60, onAskTimeout: 'return_timeout_notice' },
  });

  const server = await makeTestServer(dataDir, protocol, { profiles: [profile] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'timeout-p' });
  let capturedId = '';
  const origPendingCheck = session.interactions.subscribe({ replayPending: true });
  const capturePromise = (async () => {
    for await (const ev of origPendingCheck) {
      capturedId = ev.interactionId;
      break;
    }
  })();

  await session.submit('ask with short timeout');
  await session.whenIdle();
  await capturePromise;

  assert.equal(sawTimeoutReceipt, true);
  assert.equal(session.turns('main')[0]!.status, 'completed');
  assert.equal(session.interactions.get(capturedId)?.status, 'expired');

  // Late resolve after expiry throws 409 interaction-already-settled
  await assert.rejects(
    session.interactions.resolve(capturedId, { answer: 'too late' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'interaction-already-settled' && e.status === 409,
  );
  await session.close();
});
