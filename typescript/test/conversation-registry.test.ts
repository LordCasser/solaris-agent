/** Layer 1: ConversationRegistry tree topology, foreground pointer, reparent invariants, and retention. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { defineTool, ServiceError } from '../src/index.js';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

const echoTool = defineTool({
  name: 'echo',
  description: 'Echo input.',
  parameters: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'] },
  execute: (args: { text: string }) => ({ echoed: args.text }),
});

const pingTool = defineTool({
  name: 'ping',
  description: 'Ping.',
  parameters: { type: 'object', properties: {} },
  execute: () => ({ pong: true }),
});

test('ConversationRegistry initializes main root, creates/lists children, switches foreground, and persists across cold reopen', async t => {
  const dataDir = tempDataDir(t, 'solaris-l1-reg-');
  const protocol = new MockProtocol();
  const rootProfile = makeProfile({
    id: 'root',
    tools: ['echo', 'ping'],
    delegation: { allowedProfiles: ['worker'], maxDepth: 3, maxActiveChildren: 2 },
  });
  const workerProfile = makeProfile({
    id: 'worker',
    tools: ['echo'],
    retention: 'persistent',
    delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxActiveChildren: 2 },
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [rootProfile, workerProfile],
    registeredTools: [echoTool, pingTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'reg-1', profileId: 'root' });
  const initialView = session.view();
  assert.equal(initialView.rootConversationId, 'main');
  assert.equal(initialView.foregroundConversationId, 'main');
  assert.equal(session.conversations.list().length, 1);

  const childA = await session.conversations.create({
    conversationId: 'child-a',
    parentId: 'main',
    profileId: 'worker',
    tools: ['echo'],
  });
  const childB = await session.conversations.create({
    conversationId: 'child-b',
    parentId: 'main',
    profileId: 'worker',
  });
  assert.equal(childA.record().depth, 1);
  assert.deepEqual(childA.record().toolPool, { mode: 'locked', tools: ['echo'] });
  assert.equal(session.conversations.list({ parentId: 'main' }).length, 2);

  await session.conversations.setForeground('child-a');
  assert.equal(session.view().foregroundConversationId, 'child-a');
  assert.equal(session.conversations.foreground().id, 'child-a');

  // Foreground submit targets child-a
  await session.submit('hello child-a');
  await childA.whenIdle();
  assert.equal(childA.messages().items.length, 2);
  assert.equal(session.conversations.get('main')!.messages().items.length, 0);

  // Cold reopen preserves tree & foreground
  await session.close();
  const reopened = await server.openSession('reg-1');
  assert.equal(reopened.view().foregroundConversationId, 'child-a');
  assert.equal(reopened.conversations.list().length, 3);
  assert.equal(reopened.conversations.get('child-b')?.record().parentId, 'main');
  assert.equal(reopened.conversations.get('child-a')?.messages().items.length, 2);
  await reopened.close();
});

test('reparent enforces acyclicity, depth ceiling, non-root, non-closed, and never widens birthTools', async t => {
  const dataDir = tempDataDir(t, 'solaris-l1-reparent-');
  const protocol = new MockProtocol();
  const rootProfile = makeProfile({
    id: 'root',
    tools: ['echo', 'ping'],
    delegation: { allowedProfiles: ['mid', 'leaf'], maxDepth: 2, maxActiveChildren: 3 },
  });
  const midProfile = makeProfile({
    id: 'mid',
    tools: ['echo', 'ping'],
    delegation: { allowedProfiles: ['mid', 'leaf'], maxDepth: 2, maxActiveChildren: 2 },
  });
  const leafProfile = makeProfile({
    id: 'leaf',
    tools: ['echo'],
    delegation: { allowedProfiles: [], maxDepth: 0, maxActiveChildren: 0 },
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [rootProfile, midProfile, leafProfile],
    registeredTools: [echoTool, pingTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'reparent-1', profileId: 'root' });
  const a = await session.conversations.create({ conversationId: 'a', parentId: 'main', profileId: 'mid', tools: ['echo'] });
  const b = await session.conversations.create({ conversationId: 'b', parentId: 'main', profileId: 'mid', tools: ['echo', 'ping'] });
  const a1 = await session.conversations.create({ conversationId: 'a1', parentId: 'a', profileId: 'leaf' });

  // 1. Root cannot be reparented
  await assert.rejects(
    session.conversations.reparent('main', 'a'),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-reparent',
  );

  // 2. Self or descendant reparent rejected with reparent-cycle
  await assert.rejects(
    session.conversations.reparent('a', 'a'),
    (e: unknown) => e instanceof ServiceError && e.code === 'reparent-cycle',
  );
  await assert.rejects(
    session.conversations.reparent('a', 'a1'),
    (e: unknown) => e instanceof ServiceError && e.code === 'reparent-cycle',
  );

  // 3. Moving subtree a (height 1: a -> a1) under b (depth 1, maxDepthCeiling 2) exceeds depth 2 -> max-depth-exceeded
  await assert.rejects(
    session.conversations.reparent('a', 'b'),
    (e: unknown) => e instanceof ServiceError && e.code === 'max-depth-exceeded',
  );

  // 4. Moving leaf a1 directly under b (depth 1 -> a1 becomes depth 2 <= ceiling 2) succeeds & keeps toolPool untouched
  assert.deepEqual(a1.record().toolPool, { mode: 'locked', tools: ['echo'] });
  await session.conversations.reparent('a1', 'b');
  assert.equal(a1.record().parentId, 'b');
  assert.equal(a1.record().depth, 2);
  assert.deepEqual(a1.record().toolPool, { mode: 'locked', tools: ['echo'] });
  // Even though b has ['echo', 'ping'], a1 still cannot widen tools to 'ping'
  await assert.rejects(
    a1.directive('followUp', [{ type: 'tools', tools: ['ping'] }, { type: 'message', content: 'try' }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'tool-outside-pool',
  );

  // 5. Closed conversation cannot be reparented or setForeground
  await a.cancel({ closeConversation: true });
  assert.equal(a.record().lifecycle, 'closed');
  await assert.rejects(
    session.conversations.setForeground('a'),
    (e: unknown) => e instanceof ServiceError && e.code === 'conversation-closed',
  );
  await assert.rejects(
    session.conversations.reparent('b', 'a'),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'invalid-reparent'
      && e.status === 409
      && (e.details as Record<string, unknown> | undefined)?.reason === 'conversation-closed',
  );
  await session.close();
});

test('ephemeral conversation auto-closes after completing one turn, freeing parent capacity; persistent returns to idle', async t => {
  const dataDir = tempDataDir(t, 'solaris-l1-retention-');
  const protocol = new MockProtocol([
    { text: 'ephemeral done', stop: 'stop' },
    { text: 'persistent turn 1', stop: 'stop' },
    { text: 'persistent turn 2', stop: 'stop' },
  ]);
  const rootProfile = makeProfile({
    id: 'root',
    delegation: { allowedProfiles: ['eph', 'per'], maxDepth: 2, maxActiveChildren: 1 },
  });
  const ephProfile = makeProfile({ id: 'eph', retention: 'ephemeral' });
  const perProfile = makeProfile({ id: 'per', retention: 'persistent' });

  const server = await makeTestServer(dataDir, protocol, { profiles: [rootProfile, ephProfile, perProfile] });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'ret-1', profileId: 'root' });
  const eph = await session.conversations.create({ conversationId: 'e1', parentId: 'main', profileId: 'eph' });
  await eph.followUp('do once');
  await eph.whenIdle();
  assert.equal(eph.record().lifecycle, 'closed');
  assert.ok(eph.record().closedAt !== undefined);
  await assert.rejects(
    eph.followUp('second'),
    (e: unknown) => e instanceof ServiceError && e.code === 'conversation-closed',
  );

  const per = await session.conversations.create({ conversationId: 'p1', parentId: 'main', profileId: 'per' });
  await per.followUp('turn 1');
  await per.whenIdle();
  assert.equal(per.record().lifecycle, 'idle');
  await per.followUp('turn 2');
  await per.whenIdle();
  assert.equal(per.record().lifecycle, 'idle');
  assert.equal(per.turns().length, 2);
  await session.close();
});
