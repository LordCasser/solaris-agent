/** Layer 5: InteractionChannel non-destructive pending queue, subscribe replay, idempotency, validation, and hook fault isolation. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { ServiceError } from '../src/index.js';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

test('InteractionChannel supports non-destructive listPending, subscribe replay, fault-isolated hook, idempotent resolve, and 409 conflicts', async t => {
  const dataDir = tempDataDir(t, 'solaris-l5-queue-');
  let hookCalled = 0;

  const protocol = new MockProtocol([
    {
      text: '',
      stop: 'tools',
      toolCalls: [
        {
          id: 'ask1',
          name: 'ask_user',
          arguments: JSON.stringify({
            question: 'Choose deployment target',
            options: [
              { id: 'staging', label: 'Staging' },
              { id: 'prod', label: 'Production' },
            ],
            multiSelect: false,
          }),
        },
      ],
    },
    { text: 'deployed to staging', stop: 'stop' },
  ]);

  const profile = makeProfile({
    id: 'hitl-p',
    humanInteraction: { allowAskUser: true, askTimeoutMs: 10_000 },
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [profile],
    onInteraction: async () => {
      hookCalled += 1;
      // Intentionally throw inside host observer hook -> must NOT crash runtime!
      throw new Error('host webhook offline');
    },
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'hitl-p' });
  await session.submit('deploy app');

  // Wait until pending interaction appears in non-destructive queue
  let pendingId = '';
  for (let i = 0; i < 100; i += 1) {
    const items = session.interactions.listPending({ kind: 'ask_user' });
    if (items.length === 1) {
      pendingId = items[0]!.interactionId;
      break;
    }
    await new Promise(r => setTimeout(r, 10));
  }
  assert.ok(pendingId !== '');
  assert.equal(hookCalled, 1);

  // Repeated listPending & get are strictly non-destructive
  assert.equal(session.interactions.listPending().length, 1);
  assert.equal(session.interactions.get(pendingId)?.status, 'pending');

  // subscribe({ replayPending: true }) replays existing pending item without claiming it
  const ac = new AbortController();
  const replayedIds: string[] = [];
  for await (const item of session.interactions.subscribe({ replayPending: true, signal: ac.signal })) {
    replayedIds.push(item.interactionId);
    ac.abort();
  }
  assert.deepEqual(replayedIds, [pendingId]);
  assert.equal(session.interactions.listPending().length, 1);

  // Unknown interactionId -> 404 interaction-not-found
  await assert.rejects(
    session.interactions.resolve('nonexistent', { answer: 'hi' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'interaction-not-found' && e.status === 404,
  );

  // Invalid option id & multi-select violation -> 400 invalid-interaction-resolution
  await assert.rejects(
    session.interactions.resolve(pendingId, { selectedOptionIds: ['unknown-opt'] }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-interaction-resolution' && e.status === 400,
  );
  await assert.rejects(
    session.interactions.resolve(pendingId, { selectedOptionIds: ['staging', 'prod'] }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-interaction-resolution' && e.status === 400,
  );

  // Valid resolve commits & wakes conversation
  const settled1 = await session.interactions.resolve(pendingId, { selectedOptionIds: ['staging'] });
  assert.equal(settled1.status, 'resolved');
  assert.equal(session.interactions.listPending().length, 0);

  // Identical repeat resolve is idempotent!
  const settled2 = await session.interactions.resolve(pendingId, { selectedOptionIds: ['staging'] });
  assert.deepEqual(settled2, settled1);

  // Differing repeat resolve throws 409 interaction-already-settled!
  await assert.rejects(
    session.interactions.resolve(pendingId, { selectedOptionIds: ['prod'] }),
    (e: unknown) => e instanceof ServiceError && e.code === 'interaction-already-settled' && e.status === 409,
  );

  await session.whenIdle();
  assert.equal(session.turns('main')[0]!.status, 'completed');
  await session.close();
});
