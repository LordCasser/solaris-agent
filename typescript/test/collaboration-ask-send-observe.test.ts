/** Layer 3: Cross-conversation spawn, ask (double-ended trace), send (4-state routing & auto-wake), observe + WaitGraph deadlock, cancel. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

test('conversation_spawn + conversation_ask leaves paired synthetic conversation_consulted trace without interrupting target', async t => {
  const dataDir = tempDataDir(t, 'solaris-l3-ask-');
  const protocol = new MockProtocol(async request => {
    const sys = request.payload.messages[0]!.content;
    const last = request.payload.messages.at(-1)!;

    if (sys.includes('WORKER_ROLE')) {
      if (last.content.includes('peer_consultation')) {
        return { text: 'I found 3 critical bugs.', stop: 'stop' };
      }
      return { text: 'worker initial report ready', stop: 'stop' };
    }

    // MAIN_ROLE
    if (last.role === 'user' && last.content === 'delegate and consult') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          {
            id: 'sp1',
            name: 'conversation_spawn',
            arguments: JSON.stringify({
              conversationId: 'worker-1',
              profileId: 'worker',
              prompt: 'inspect repo',
              retention: 'persistent',
            }),
          },
        ],
      };
    }
    if (last.role === 'tool' && last.content.includes('"worker-1"') && !last.content.includes('snapshotSeq')) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          {
            id: 'ask1',
            name: 'conversation_ask',
            arguments: JSON.stringify({ targetId: 'worker-1', question: 'How many bugs?' }),
          },
        ],
      };
    }
    assert.ok(last.content.includes('I found 3 critical bugs.'));
    return { text: 'consulted worker successfully', stop: 'stop' };
  });

  const mainProfile = makeProfile({
    id: 'main',
    instructions: 'MAIN_ROLE',
    delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxActiveChildren: 2, allowCommunication: true },
  });
  const workerProfile = makeProfile({
    id: 'worker',
    instructions: 'WORKER_ROLE',
    retention: 'persistent',
  });

  const server = await makeTestServer(dataDir, protocol, { profiles: [mainProfile, workerProfile] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  await session.submit('delegate and consult');
  await session.whenIdle();

  const worker = session.conversations.get('worker-1')!;
  assert.ok(worker !== undefined);
  // Target worker has paired synthetic conversation_consulted trace (assistant + tool, ZERO role=user)!
  const workerMsgs = worker.rawMessages();
  const synAssistant = workerMsgs.find(m => m.role === 'assistant' && m.synthetic === true && m.toolCalls?.some(c => c.name === 'conversation_consulted'));
  const synTool = workerMsgs.find(m => m.role === 'tool' && m.synthetic === true && m.name === 'conversation_consulted');
  assert.ok(synAssistant !== undefined, 'target must record synthetic conversation_consulted assistant call');
  assert.ok(synTool !== undefined, 'target must record synthetic conversation_consulted tool receipt');
  assert.ok(synTool.content.includes('I found 3 critical bugs.'));
  // Only the original spawn prompt is a `user` message on worker
  assert.equal(workerMsgs.filter(m => m.role === 'user').length, 1);

  await session.close();
});

test('conversation_send 4-state routing: auto-wakes idle persistent target, rejects closed target, drains via synthetic inbox delivery', async t => {
  const dataDir = tempDataDir(t, 'solaris-l3-send-');
  const protocol = new MockProtocol(async request => {
    const sys = request.payload.messages[0]!.content;
    const last = request.payload.messages.at(-1)!;

    if (sys.includes('RECEIVER_ROLE')) {
      if (last.role === 'tool' && last.content.includes('Wake up and analyze')) {
        return { text: 'inbox processed cleanly', stop: 'stop' };
      }
      return { text: 'receiver idle now', stop: 'stop' };
    }

    // SENDER_ROLE
    if (last.role === 'user' && last.content === 'send to receiver') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          {
            id: 'snd1',
            name: 'conversation_send',
            arguments: JSON.stringify({ targetId: 'recv', content: 'Wake up and analyze', autoWake: true }),
          },
          {
            id: 'snd2',
            name: 'conversation_send',
            arguments: JSON.stringify({ targetId: 'dead', content: 'should fail' }),
          },
        ],
      };
    }
    return { text: 'sender finished', stop: 'stop' };
  });

  const mainProfile = makeProfile({
    id: 'main',
    instructions: 'SENDER_ROLE',
    delegation: { allowedProfiles: ['recv'], maxDepth: 2, maxActiveChildren: 3, allowCommunication: true },
  });
  const recvProfile = makeProfile({ id: 'recv', instructions: 'RECEIVER_ROLE', retention: 'persistent' });

  const server = await makeTestServer(dataDir, protocol, { profiles: [mainProfile, recvProfile] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const recv = await session.conversations.create({ conversationId: 'recv', parentId: 'main', profileId: 'recv' });
  const dead = await session.conversations.create({ conversationId: 'dead', parentId: 'main', profileId: 'recv' });
  await dead.cancel({ closeConversation: true });
  assert.equal(recv.record().lifecycle, 'idle');
  assert.equal(dead.record().lifecycle, 'closed');

  await session.submit('send to receiver');
  await session.whenIdle();

  // Idle persistent receiver was auto-woken and drained inbox via `conversation_inbox_delivery` synthetic exchange
  const recvMsgs = recv.rawMessages();
  assert.ok(recvMsgs.some(m => m.role === 'tool' && m.synthetic === true && m.name === 'conversation_inbox_delivery'));
  assert.ok(recvMsgs.some(m => m.role === 'assistant' && m.content === 'inbox processed cleanly'));
  assert.equal(recvMsgs.some(m => m.role === 'user'), false, 'inbox delivery must NEVER inject role=user');

  // Closed target call failed with `target-closed`
  const failedSend = session.toolFacts('main').find(f => f.name === 'conversation_send' && f.status === 'failed');
  assert.equal(failedSend?.error?.code, 'target-closed');

  await session.close();
});

test('conversation_observe detects cyclic wait deadlocks synchronously (deadlock-detected) and conversation_cancel enforces strict descendant check', async t => {
  const dataDir = tempDataDir(t, 'solaris-l3-deadlock-');
  const aWaiting = Promise.withResolvers<void>();
  const bDone = Promise.withResolvers<void>();

  const protocol = new MockProtocol(async request => {
    const sys = request.payload.messages[0]!.content;
    const last = request.payload.messages.at(-1)!;

    if (sys.includes('PEER_A')) {
      if (last.role === 'user') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            { id: 'obsA', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['peer-b'], wait: true, timeoutMs: 5000 }) },
          ],
        };
      }
      return { text: 'peer-a observed peer-b', stop: 'stop' };
    }

    if (sys.includes('PEER_B')) {
      if (last.role === 'user') {
        await aWaiting.promise;
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            // B tries to wait on A while A is already waiting on B -> deadlock-detected!
            { id: 'obsB', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['peer-a'], wait: true, timeoutMs: 5000 }) },
            // B tries to cancel sibling peer-a (NOT a descendant!) -> not-descendant!
            { id: 'canB', name: 'conversation_cancel', arguments: JSON.stringify({ targetId: 'peer-a' }) },
          ],
        };
      }
      bDone.resolve();
      return { text: 'peer-b handled deadlock & non-descendant', stop: 'stop' };
    }

    return { text: 'main ok', stop: 'stop' };
  });

  const mainProfile = makeProfile({
    id: 'main',
    instructions: 'MAIN',
    delegation: { allowedProfiles: ['peerA', 'peerB'], maxDepth: 2, maxActiveChildren: 3, allowCommunication: true },
  });
  const peerAProfile = makeProfile({
    id: 'peerA',
    instructions: 'PEER_A',
    delegation: { allowedProfiles: [], maxDepth: 0, maxActiveChildren: 0, allowCommunication: true },
  });
  const peerBProfile = makeProfile({
    id: 'peerB',
    instructions: 'PEER_B',
    // v0.17.0: pure leaves no longer mount `conversation_cancel`/`conversation_close`; give peerB `canManageChildren` to test strict descendant enforcement while asserting peerA omits them.
    delegation: { allowedProfiles: ['peerA'], maxDepth: 1, maxActiveChildren: 1, allowCommunication: true },
  });

  const server = await makeTestServer(dataDir, protocol, { profiles: [mainProfile, peerAProfile, peerBProfile] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const peerA = await session.conversations.create({ conversationId: 'peer-a', parentId: 'main', profileId: 'peerA' });
  const peerB = await session.conversations.create({ conversationId: 'peer-b', parentId: 'main', profileId: 'peerB' });

  const peerAToolNames = peerA.listTools().map(t => t.name);
  assert.equal(peerAToolNames.includes('conversation_cancel'), false, 'pure leaf must not mount conversation_cancel');
  assert.equal(peerAToolNames.includes('conversation_close'), false, 'pure leaf must not mount conversation_close');
  assert.equal(peerAToolNames.includes('conversation_observe'), true, 'comm-only leaf must still mount conversation_observe');

  // Kick off both peers; once A enters SuspendedWait on B, let B try waiting on A
  await peerB.followUp('start B');
  await peerA.followUp('start A');
  // Give A a brief moment to register its wait edge A -> B
  await new Promise(r => setTimeout(r, 60));
  aWaiting.resolve();

  await session.whenIdle();

  const bFacts = session.toolFacts('peer-b');
  const deadlockFact = bFacts.find(f => f.name === 'conversation_observe');
  assert.equal(deadlockFact?.status, 'failed');
  assert.equal(deadlockFact?.error?.code, 'deadlock-detected');

  const cancelFact = bFacts.find(f => f.name === 'conversation_cancel');
  assert.equal(cancelFact?.status, 'failed');
  assert.equal(cancelFact?.error?.code, 'not-descendant');

  // Peer A woke up cleanly once Peer B settled!
  assert.equal(peerA.turns()[0]!.status, 'completed');
  await session.close();
});
