/** v0.17.0 Pillar 2: `conversation_terminate`, convergent subtree close, root invariant, 3-tier mounting, and bounded receipts. */
import assert from 'node:assert/strict';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import {
  COLLABORATION_TOOL_NAMES,
  createAgentServer,
  defineProfile,
  defineTool,
  ERROR_CONTENT_MAX_BYTES,
  RESERVED_TOOL_NAMES,
  ServiceError,
} from '../src/index.js';
import { boundedErrorReceiptAndRecord } from '../src/runtime/tools/projection.js';
import { decorateTimeline, pointReady } from '../src/session/timeline.js';
import { canPersist, serializedInnerJsonBytes } from '../src/util/json.js';
import { DEFAULT_PROVIDER, makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

test('v0.17.0 Pillar 2: reserved names, 4-segment order, non-delegation isolation, 3-tier Layer 4a prompts, and monotonic-sticky canManageChildren', async t => {
  assert.ok(RESERVED_TOOL_NAMES.includes('conversation_terminate'));
  const cancelIdx = COLLABORATION_TOOL_NAMES.indexOf('conversation_cancel');
  const closeIdx = COLLABORATION_TOOL_NAMES.indexOf('conversation_terminate');
  assert.equal(closeIdx, cancelIdx + 1, 'conversation_terminate must immediately follow conversation_cancel');
  assert.throws(
    () =>
      defineTool({
        name: 'conversation_terminate',
        description: 'shadow attempt',
        parameters: { type: 'object', properties: {} },
        execute: () => ({}),
      }),
    (err: unknown) => err instanceof ServiceError && err.code === 'reserved-tool-name',
  );

  const dataDir = tempDataDir(t, 'solaris-v017-mounting-');
  const seenByRole = new Map<string, { system: string; tools: string[] }[]>();

  const protocol = new MockProtocol(async req => {
    const sys = req.payload.messages[0]!.content;
    const tools = (req.payload.tools ?? []).map(tool => tool.name);
    const last = req.payload.messages.at(-1)!;
    const record = (key: string): void => {
      const list = seenByRole.get(key) ?? [];
      list.push({ system: sys, tools });
      seenByRole.set(key, list);
    };

    if (sys.includes('ROLE_NO_DELEG')) {
      record('no_deleg');
      return { text: 'no_deleg ok', stop: 'stop' };
    }
    if (sys.includes('ROLE_LEAF_COMM')) {
      record('leaf_comm');
      return { text: 'leaf ok', stop: 'stop' };
    }
    if (sys.includes('ROLE_STICKY_PARENT')) {
      record('sticky');
      if (last.role === 'user' && last.content === 'spawn child') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            {
              id: 'sp_b',
              name: 'conversation_spawn',
              arguments: JSON.stringify({
                conversationId: 'child-b',
                profileId: 'leafComm',
                prompt: 'work',
                retention: 'persistent',
              }),
            },
          ],
        };
      }
      if (last.role === 'user' && last.content === 'close child after demotion') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            {
              id: 'cl_b',
              name: 'conversation_terminate',
              arguments: JSON.stringify({ targetId: 'child-b' }),
            },
          ],
        };
      }
      return { text: 'sticky done', stop: 'stop' };
    }
    record('main');
    return { text: 'main ok', stop: 'stop' };
  });

  const mainProfile = makeProfile({
    id: 'main',
    instructions: 'ROLE_MAIN',
    delegation: { allowedProfiles: ['stickyParent', 'noDeleg', 'leafComm'], maxDepth: 3, maxOpenChildren: 4, allowCommunication: true },
  });
  const stickyParentProfile = makeProfile({
    id: 'stickyParent',
    instructions: 'ROLE_STICKY_PARENT',
    delegation: { allowedProfiles: ['leafComm'], maxDepth: 2, maxOpenChildren: 2, allowCommunication: true },
  });
  const noDelegProfile = makeProfile({
    id: 'noDeleg',
    instructions: 'ROLE_NO_DELEG',
  });
  const leafCommProfile = makeProfile({
    id: 'leafComm',
    instructions: 'ROLE_LEAF_COMM',
    delegation: { allowedProfiles: [], maxDepth: 0, maxOpenChildren: 0, allowCommunication: true },
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [mainProfile, stickyParentProfile, noDelegProfile, leafCommProfile],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });

  // 1) Non-delegation profile NEVER gets collaboration tools even when host creates a child under it!
  const noDeleg = await session.conversations.create({ conversationId: 'no-deleg', parentId: 'main', profileId: 'noDeleg' });
  await session.conversations.create({ conversationId: 'host-sub', parentId: 'no-deleg', profileId: 'leafComm' });
  await noDeleg.submit('hello');
  await session.whenIdle();
  const noDelegReq = seenByRole.get('no_deleg')![0]!;
  assert.equal(noDelegReq.tools.some(n => n.startsWith('conversation_')), false, 'non-delegation profile must have zero conversation_* tools');
  assert.equal(noDelegReq.system.includes('<conversation_collaboration>'), false);

  // 2) Pure comm-only leaf mounts ONLY observe/ask/send and Layer 4a NEVER mentions spawn/cancel/close!
  const leaf = await session.conversations.create({ conversationId: 'leaf-1', parentId: 'main', profileId: 'leafComm' });
  await leaf.submit('ping');
  await session.whenIdle();
  const leafReq = seenByRole.get('leaf_comm')![0]!;
  assert.deepEqual(
    leafReq.tools.filter(n => n.startsWith('conversation_')),
    ['conversation_observe', 'conversation_ask', 'conversation_delegate', 'conversation_send'],
  );
  assert.equal(leafReq.system.includes('conversation_spawn'), false, 'comm-only prompt must never mention conversation_spawn');
  assert.equal(leafReq.system.includes('conversation_cancel'), false, 'comm-only prompt must never mention conversation_cancel');
  assert.equal(leafReq.system.includes('conversation_terminate'), false, 'comm-only prompt must never mention conversation_terminate');

  // 3) Parent `sticky` spawns persistent `child-b` (Tier 1 full prompt + exact Segment 2 order),
  //    then `updateSurface` empties `allowedProfiles` -> Tier 2 manage+comm prompt (NO `conversation_spawn`!),
  //    closes `child-b` via `conversation_terminate`, and AFTER close STILL retains `cancel`/`close` (zero KV Cache bust)!
  const sticky = await session.conversations.create({ conversationId: 'sticky-a', parentId: 'main', profileId: 'stickyParent' });
  await sticky.submit('spawn child');
  await session.whenIdle();

  const stickyBefore = seenByRole.get('sticky')![0]!;
  const stickyBeforeCount = seenByRole.get('sticky')!.length;
  assert.deepEqual(
    stickyBefore.tools.filter(n => n.startsWith('conversation_')),
    ['conversation_spawn', 'conversation_cancel', 'conversation_terminate', 'conversation_observe', 'conversation_ask', 'conversation_delegate', 'conversation_send'],
  );
  assert.ok(stickyBefore.system.includes('conversation_spawn'));

  // Empty `stickyParent.delegation.allowedProfiles` -> canSpawn becomes false, hasAnyDescendants stays true!
  await server.updateSurface({
    profiles: [
      mainProfile,
      makeProfile({
        id: 'stickyParent',
        instructions: 'ROLE_STICKY_PARENT',
        delegation: { allowedProfiles: [], maxDepth: 2, maxOpenChildren: 2, allowCommunication: true },
      }),
      noDelegProfile,
      leafCommProfile,
    ],
  });
  await session.rebind();

  await sticky.submit('close child after demotion');
  await session.whenIdle();

  const stickyAfterReqs = seenByRole.get('sticky')!.slice(stickyBeforeCount);
  const demotedStep1 = stickyAfterReqs[0]!;
  const demotedStep2 = stickyAfterReqs[1]!;
  assert.deepEqual(
    demotedStep1.tools.filter(n => n.startsWith('conversation_')),
    ['conversation_cancel', 'conversation_terminate', 'conversation_observe', 'conversation_ask', 'conversation_delegate', 'conversation_send'],
  );
  assert.equal(demotedStep1.system.includes('conversation_spawn'), false, 'Tier 2 manage+comm prompt must NEVER mention conversation_spawn');
  assert.ok(demotedStep1.system.includes('conversation_terminate'));
  assert.equal(session.conversations.get('child-b')!.record().lifecycle, 'closed');
  // After closing child-b, `tools[]` stays IDENTICAL (monotonic stickiness -> zero KV Cache bust!)
  assert.deepEqual(demotedStep2.tools, demotedStep1.tools, 'closing child must not shrink tools[] or bust KV cache');
  assert.equal(demotedStep2.system, demotedStep1.system);

  await session.close();
});


test('v0.17.0 Pillar 2: root survival invariant (ephemeral root rejected, 409 cannot-close-root on all 3 paths, legacy v6 fallback, foreground reset on all 4 close paths)', async t => {
  const dataDir = tempDataDir(t, 'solaris-v017-root-');
  const protocol = new MockProtocol(async () => ({ text: 'done', stop: 'stop' }));

  const persistentRoot = makeProfile({
    id: 'root',
    instructions: 'ROOT',
    retention: 'persistent',
    delegation: { allowedProfiles: ['ephem', 'pers'], maxDepth: 2, maxOpenChildren: 5, allowCommunication: true },
  });
  const ephemeralProfile = makeProfile({ id: 'ephem', instructions: 'EPHEM', retention: 'ephemeral' });
  const persProfile = makeProfile({ id: 'pers', instructions: 'PERS', retention: 'persistent' });

  const server = await makeTestServer(dataDir, protocol, { profiles: [persistentRoot, ephemeralProfile, persProfile] });
  t.after(() => server.close());

  // 1) Ephemeral root rejected with 400 invalid-input { field: 'profile', reason: 'root-must-be-persistent' }
  await assert.rejects(
    () => server.createSession({ profileId: 'ephem' }),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'invalid-input'
      && err.status === 400
      && err.details?.field === 'profile'
      && err.details?.reason === 'root-must-be-persistent',
  );

  const session = await server.createSession({ profileId: 'root' });
  const main = session.conversations.get('main')!;

  // 2) Both root terminate paths rejected with 409 cannot-close-root, and removed closeConversation rejected with 400 invalid-input
  for (const attempt of [
    () => session.conversations.terminate('main'),
    () => main.terminate(),
  ]) {
    await assert.rejects(
      attempt,
      (err: unknown) =>
        err instanceof ServiceError
        && err.code === 'cannot-close-root'
        && err.status === 409
        && err.details?.conversationId === 'main',
    );
  }
  await assert.rejects(
    () => main.cancel({ closeConversation: true } as unknown as Record<string, unknown>),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-input' && err.status === 400,
  );
  assert.equal(main.record().lifecycle, 'idle');

  // 3) Foreground reset to rootConversationId across terminate & ephemeral auto-close paths
  // Path A: session.conversations.terminate(fg)
  const cA = await session.conversations.create({ conversationId: 'fg-a', parentId: 'main', profileId: 'pers' });
  await session.conversations.setForeground('fg-a');
  assert.equal(session.conversations.foreground().id, 'fg-a');
  const closedA = await session.conversations.terminate('fg-a');
  assert.equal(closedA.lifecycle, 'closed');
  assert.ok(typeof closedA.closedAt === 'string' && closedA.closedAt.length > 0);
  assert.equal(session.conversations.foreground().id, 'main');
  assert.equal(cA.record().lifecycle, 'closed');

  // Path B: handle.terminate()
  const cB = await session.conversations.create({ conversationId: 'fg-b', parentId: 'main', profileId: 'pers' });
  await session.conversations.setForeground('fg-b');
  await cB.terminate();
  assert.equal(session.conversations.foreground().id, 'main');

  // Path C: cancel({ closeConversation: true }) rejected with 400 invalid-input; handle.terminate() resets foreground
  const cC = await session.conversations.create({ conversationId: 'fg-c', parentId: 'main', profileId: 'pers' });
  await session.conversations.setForeground('fg-c');
  await assert.rejects(
    () => cC.cancel({ closeConversation: true } as unknown as Record<string, unknown>),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-input' && err.status === 400,
  );
  await cC.terminate();
  assert.equal(session.conversations.foreground().id, 'main');

  // Path D: ephemeral auto-close on completion
  const cD = await session.conversations.create({ conversationId: 'fg-d', parentId: 'main', profileId: 'ephem' });
  await session.conversations.setForeground('fg-d');
  await cD.submit('auto close me');
  await session.whenIdle();
  assert.equal(cD.record().lifecycle, 'closed');
  assert.equal(session.conversations.foreground().id, 'main');

  // 4) Legacy pre-v0.17.0 v6 journal missing `rootConversationId` reopens cleanly via `?? 'main'` fallback
  const sid = session.sessionId;
  await session.close();
  const journalPath = join(dataDir, 'sessions', sid, 'journal.jsonl');
  const lines = readFileSync(journalPath, 'utf8').trim().split('\n');
  const patched = lines.map(line => {
    const row = JSON.parse(line) as { changes?: Array<{ id: string; value?: Record<string, unknown> }> };
    for (const ch of row.changes ?? []) {
      if (ch.id === 'session:meta' && ch.value && 'rootConversationId' in ch.value) {
        delete ch.value.rootConversationId;
      }
    }
    return JSON.stringify(row);
  });
  writeFileSync(journalPath, patched.join('\n') + '\n', 'utf8');

  const reopened = await server.openSession(sid);
  assert.equal(reopened.conversations.foreground().id, 'main');
  await assert.rejects(
    () => reopened.conversations.terminate('main'),
    (err: unknown) => err instanceof ServiceError && err.code === 'cannot-close-root',
  );
  await reopened.close();
});

test('v0.17.0 Pillar 2: conversation_terminate strict args (NO trim), not-descendant, closed-intermediate traversal, idempotent alreadyClosed, and maxOpenChildren turnover', async t => {
  const dataDir = tempDataDir(t, 'solaris-v017-close-tool-');
  let mainStep = 0;

  const protocol = new MockProtocol(async req => {
    const sys = req.payload.messages[0]!.content;
    if (!sys.includes('ROOT_COORD')) {
      return { text: 'child done', stop: 'stop' };
    }
    mainStep += 1;
    if (mainStep === 1) {
      // Invalid args + whitespace non-trim + self/root non-descendant
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'bad_extra', name: 'conversation_terminate', arguments: JSON.stringify({ targetId: 'mid', extra: true }) },
          { id: 'bad_empty', name: 'conversation_terminate', arguments: JSON.stringify({ targetId: '' }) },
          { id: 'bad_pad', name: 'conversation_terminate', arguments: JSON.stringify({ targetId: ' mid ' }) },
          { id: 'bad_self', name: 'conversation_terminate', arguments: JSON.stringify({ targetId: 'main' }) },
        ],
      };
    }
    if (mainStep === 2) {
      // Close `mid` (already closed ephemeral intermediate!) -> must traverse and close `grand` (`closedSubtreeCount: 1, alreadyClosed: false`)
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'cl_mid_1', name: 'conversation_terminate', arguments: JSON.stringify({ targetId: 'mid' }) }],
      };
    }
    if (mainStep === 3) {
      // Idempotent second close of `mid` -> `closedSubtreeCount: 0, alreadyClosed: true`
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'cl_mid_2', name: 'conversation_terminate', arguments: JSON.stringify({ targetId: 'mid' }) }],
      };
    }
    if (mainStep === 4) {
      // `p1` currently occupies maxOpenChildren=1; close `p1` and immediately spawn `p2`
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'cl_p1', name: 'conversation_terminate', arguments: JSON.stringify({ targetId: 'p1' }) }],
      };
    }
    if (mainStep === 5) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          {
            id: 'sp_p2',
            name: 'conversation_spawn',
            arguments: JSON.stringify({ conversationId: 'p2', profileId: 'pers', prompt: 'slot reused', retention: 'persistent' }),
          },
        ],
      };
    }
    return { text: 'all close scenarios verified', stop: 'stop' };
  });

  const rootProfile = makeProfile({
    id: 'root',
    instructions: 'ROOT_COORD',
    delegation: { allowedProfiles: ['ephem', 'pers'], maxDepth: 3, maxOpenChildren: 1, allowCommunication: true },
  });
  const ephemProfile = makeProfile({
    id: 'ephem',
    instructions: 'EPHEM',
    retention: 'ephemeral',
    delegation: { allowedProfiles: ['pers'], maxDepth: 2, maxOpenChildren: 2, allowCommunication: true },
  });
  const persProfile = makeProfile({ id: 'pers', instructions: 'PERS', retention: 'persistent' });

  const server = await makeTestServer(dataDir, protocol, { profiles: [rootProfile, ephemProfile, persProfile] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'root' });
  // Create main -> mid (ephemeral) -> grand (persistent), then let mid auto-close while grand stays idle!
  const mid = await session.conversations.create({ conversationId: 'mid', parentId: 'main', profileId: 'ephem' });
  const grand = await session.conversations.create({ conversationId: 'grand', parentId: 'mid', profileId: 'pers' });
  await mid.submit('finish mid');
  await session.whenIdle();
  assert.equal(mid.record().lifecycle, 'closed');
  assert.equal(grand.record().lifecycle, 'idle');

  // Now create `p1` occupying main's single maxOpenChildren=1 slot
  await session.conversations.create({ conversationId: 'p1', parentId: 'main', profileId: 'pers' });

  await session.submit('run close checks');
  await session.whenIdle();

  const facts = session.toolFacts('main');
  const byCallId = (id: string) => facts.find(f => f.callId === id)!;

  assert.equal(byCallId('bad_extra').error?.code, 'invalid-arguments');
  assert.equal(byCallId('bad_empty').error?.code, 'invalid-arguments');
  assert.equal(byCallId('bad_pad').error?.code, 'conversation-not-found', 'must NOT silently trim targetId');
  assert.equal(byCallId('bad_self').error?.code, 'not-descendant');

  const firstMidClose = byCallId('cl_mid_1').value as Record<string, unknown>;
  assert.equal(firstMidClose.conversationId, 'mid');
  assert.equal(firstMidClose.lifecycle, 'closed');
  assert.equal(firstMidClose.closedSubtreeCount, 1);
  assert.equal(firstMidClose.alreadyClosed, false);
  assert.equal(grand.record().lifecycle, 'closed');

  const secondMidClose = byCallId('cl_mid_2').value as Record<string, unknown>;
  assert.equal(secondMidClose.closedSubtreeCount, 0);
  assert.equal(secondMidClose.alreadyClosed, true);

  const spawnedP2 = byCallId('sp_p2').value as Record<string, unknown>;
  assert.equal(spawnedP2.conversationId, 'p2');
  assert.equal(spawnedP2.acceptsSend, true);

  await session.close();
});


test('v0.17.0 Pillar 2: convergent subtree close under active work, HITL, detached bg task, overlapping barrier, sideband isolation, pure idle safePoint, and cold reopen', async t => {
  const dataDir = tempDataDir(t, 'solaris-v017-convergent-');
  const childToolEntered = Promise.withResolvers<void>();
  const childToolRelease = Promise.withResolvers<void>();
  const sidebandEntered = Promise.withResolvers<void>();
  const sidebandGate = Promise.withResolvers<void>();
  let detachedTaskAborted = false;

  const slowAbortTool = defineTool({
    name: 'slow_abort_work',
    description: 'Tool that waits for explicit release after abort so barrier is deterministically observable.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      childToolEntered.resolve();
      await childToolRelease.promise;
      return { done: true };
    },
  });

  const detachedBgTool = defineTool({
    name: 'start_bg_worker',
    description: 'Start a long-running detachable background worker.',
    parameters: { type: 'object', properties: {} },
    background: { foregroundTimeoutMs: 100, maxLifetimeMs: 60_000, allowDetach: true },
    execute: (_args, ctx) =>
      new Promise(resolve => {
        ctx.signal.addEventListener(
          'abort',
          () => {
            detachedTaskAborted = true;
            resolve({ aborted: true });
          },
          { once: true },
        );
      }),
  });

  let pStep = 0;
  const protocol = new MockProtocol(async (req, signal) => {
    const sys = req.payload.messages[0]!.content;
    const last = req.payload.messages.at(-1)!;
    if (last.content.includes('READONLY_ASK')) {
      sidebandEntered.resolve();
      await sidebandGate.promise;
      return { text: 'readonly answer ok', stop: 'stop' };
    }
    if (sys.includes('ROLE_P')) {
      pStep += 1;
      if (pStep === 1) {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'bg_1', name: 'start_bg_worker', arguments: '{}' }],
        };
      }
      if (pStep === 2) {
        // Detach the background task so it has `retention: 'session'`, then pause in ask_user HITL!
        const toolText = last.content;
        const match = /"taskId":"([^"]+)"/.exec(toolText);
        if (match) {
          return {
            text: '',
            stop: 'tools',
            toolCalls: [
              { id: 'det_1', name: 'background_task', arguments: JSON.stringify({ action: 'detach', taskId: match[1] }) },
              { id: 'ask_hitl', name: 'ask_user', arguments: JSON.stringify({ question: 'Need human approval' }) },
            ],
          };
        }
      }
      return { text: 'P finished', stop: 'stop' };
    }
    if (sys.includes('ROLE_G')) {
      if (last.role === 'user') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'slow_g', name: 'slow_abort_work', arguments: '{}' }],
        };
      }
      return { text: 'G finished', stop: 'stop' };
    }
    return { text: 'ok', stop: 'stop' };
  });

  const rootProfile = makeProfile({
    id: 'root',
    instructions: 'ROOT',
    tools: ['start_bg_worker', 'slow_abort_work'],
    delegation: { allowedProfiles: ['parentP', 'childG', 'idleLeaf'], maxDepth: 3, maxOpenChildren: 5, allowCommunication: true },
  });
  const parentPProfile = makeProfile({
    id: 'parentP',
    instructions: 'ROLE_P',
    tools: ['start_bg_worker', 'slow_abort_work'],
    retention: 'persistent',
    humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 },
    delegation: { allowedProfiles: ['childG'], maxDepth: 2, maxOpenChildren: 3, allowCommunication: true },
  });
  const childGProfile = makeProfile({ id: 'childG', instructions: 'ROLE_G', tools: ['slow_abort_work'], retention: 'persistent' });
  const idleLeafProfile = makeProfile({ id: 'idleLeaf', instructions: 'IDLE', retention: 'persistent' });

  const server = await createAgentServer({
    dataDir,
    profiles: [rootProfile, parentPProfile, childGProfile, idleLeafProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [detachedBgTool, slowAbortTool],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'root' });

  // 1) Pure idle close creates ZERO redundant timeline safe points
  const idleNode = await session.conversations.create({ conversationId: 'idle-only', parentId: 'main', profileId: 'idleLeaf' });
  const spCountBefore = session.safePoints().length;
  await idleNode.terminate();
  assert.equal(idleNode.record().lifecycle, 'closed');
  assert.equal(session.safePoints().length, spCountBefore, 'pure idle close must not add redundant safe point');

  // 2) Active subtree P -> G with detached bg task, pending HITL, queued followUp, queued inbox, and concurrent read-only sideband
  const P = await session.conversations.create({ conversationId: 'node-p', parentId: 'main', profileId: 'parentP', allowAskUser: true });
  const G = await session.conversations.create({ conversationId: 'node-g', parentId: 'node-p', profileId: 'childG' });
  const other = await session.conversations.create({ conversationId: 'other', parentId: 'main', profileId: 'idleLeaf' });

  await P.submit('start bg and ask');
  // Wait until P reaches pending ask_user HITL
  for (let i = 0; i < 60 && session.interactions.listPending({ conversationId: 'node-p' }).length === 0; i += 1) {
    await new Promise(r => setTimeout(r, 20));
  }
  assert.equal(session.interactions.listPending({ conversationId: 'node-p' }).length, 1);
  // Queue a durable followUp & durable postEvent on P
  await P.submit('queued while HITL');
  await P.postToInbox({ source: 'ci', content: 'queued inbox event', wake: 'always' });

  // Launch G and wait until G is executing `slow_abort_work` so closing barrier stays held until released
  await G.submit('run G');
  await childToolEntered.promise;

  // Launch concurrent read-only sideband on P that stages a runtime event on complete!
  const sidebandPromise = P.sideband({
    kind: 'peer_consultation',
    directivePrompt: 'READONLY_ASK: status?',
    onComplete: (_out, commit) => {
      commit.recordEvent({
        event: 'conversation_consulted',
        content: JSON.stringify({
          fromConversationId: 'main',
          question: 'status?',
          answer: 'readonly answer ok',
          snapshotSeq: 1,
        }),
      });
    },
  });
  await sidebandEntered.promise;

  // Fire overlapping close(P) AND close(G) concurrently, then queue barrier assertions immediately behind
  // Round 1 on `commitMutex` (zero timing flake: Round 1 populates `closingConversations` and yields on abortForClose)!
  const sp0 = session.safePoints()[0]!;
  const closePPromise = session.conversations.terminate('node-p');
  const closeGPromise = session.conversations.terminate('node-g');
  const rewindAttempt = session.rewind(sp0.pointId);
  const rebindAttempt = session.rebind();
  const followUpAttempt = P.submit('blocked while closing');
  const fgAttempt = session.conversations.setForeground('node-p');
  const reparentToAttempt = session.conversations.reparent('other', 'node-p');
  const reparentFromAttempt = session.conversations.reparent('node-p', 'other');
  const postEventAttempt = P.postToInbox({ source: 'late', content: 'nope' });

  await assert.rejects(
    () => rewindAttempt,
    (err: unknown) => err instanceof ServiceError && err.code === 'rewind-busy' && err.status === 409,
  );
  await assert.rejects(
    () => rebindAttempt,
    (err: unknown) => err instanceof ServiceError && err.code === 'session-busy' && err.status === 409,
  );
  await assert.rejects(
    () => followUpAttempt,
    (err: unknown) => err instanceof ServiceError && err.code === 'conversation-closed' && err.status === 409,
  );
  await assert.rejects(
    () => fgAttempt,
    (err: unknown) => err instanceof ServiceError && err.code === 'conversation-closed' && err.status === 409,
  );
  await assert.rejects(
    () => reparentToAttempt,
    (err: unknown) => err instanceof ServiceError && err.code === 'conversation-closed',
  );
  await assert.rejects(
    () => reparentFromAttempt,
    (err: unknown) => err instanceof ServiceError && err.code === 'conversation-closed',
  );
  await assert.rejects(
    () => postEventAttempt,
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'target-closed'
      && err.details?.conversationId === 'node-p'
      && !('canAsk' in (err.details ?? {})),
  );

  // Now release G's tool so both overlapping closes converge and complete!
  childToolRelease.resolve();
  const [closedP, closedG] = await Promise.all([closePPromise, closeGPromise]);
  assert.equal(closedP.lifecycle, 'closed');
  assert.equal(closedG.lifecycle, 'closed');
  assert.equal(closedP.stagedEvents.length, 0);
  assert.equal(session.interactions.listPending({ conversationId: 'node-p' }).length, 0);
  assert.equal(detachedTaskAborted, true, 'detached session-retention background task must be aborted on conversation close');

  // Now release concurrent read-only sideband -> MUST succeed without touching closed P's stagedEvents!
  sidebandGate.resolve();
  const sbOutcome = await sidebandPromise;
  assert.equal(sbOutcome.output, 'readonly answer ok');
  assert.equal(sbOutcome.committed, false, 'SidebandCommit must skip mutating closed/closing target');
  assert.equal(P.record().stagedEvents.length, 0, 'closed P must never receive orphan stagedEvents');

  // Verify business-settlement close WITHOUT concurrent sideband emits a new safe point
  await session.whenIdle();
  assert.equal(session.hasActiveWork(), false);
  const queuedNode = await session.conversations.create({ conversationId: 'queued-settle', parentId: 'main', profileId: 'idleLeaf' });
  await queuedNode.postToInbox({ source: 'ci', content: 'pending work', wake: 'never' });
  const spBeforeSettleClose = session.safePoints().length;
  await queuedNode.terminate();
  assert.equal(session.safePoints().length, spBeforeSettleClose + 1, 'close with business settlement must emit safe point when session becomes quiescent');

  // Rewind succeeds cleanly (no poisoned pointReady!)
  const firstPoint = session.safePoints()[0]!;
  const rewound = await session.rewind(firstPoint.pointId);
  assert.ok(rewound.branchId.length > 0);

  // Cold reopen verifies clean durable state
  const sid = session.sessionId;
  await session.close();
  const reopened = await server.openSession(sid);
  assert.equal(reopened.conversations.foreground().id, 'main');
  await reopened.close();
});

test('v0.17.0 Pillar 2: conversation_cancel & default cancel() NEVER close persistent targets/descendants; ephemeral auto-close cleans inbox & detached bg tasks', async t => {
  const dataDir = tempDataDir(t, 'solaris-v017-cancel-');
  const grandEntered = Promise.withResolvers<void>();
  let ephemBgAborted = false;

  const bgTool = defineTool({
    name: 'bg_ephem',
    description: 'Detachable background task.',
    parameters: { type: 'object', properties: {} },
    background: { foregroundTimeoutMs: 100, maxLifetimeMs: 60_000, allowDetach: true },
    execute: (_args, ctx) =>
      new Promise(resolve => {
        ctx.signal.addEventListener('abort', () => {
          ephemBgAborted = true;
          resolve({ aborted: true });
        }, { once: true });
      }),
  });

  let ephemStep = 0;
  const protocol = new MockProtocol(async (req, signal) => {
    const sys = req.payload.messages[0]!.content;
    const last = req.payload.messages.at(-1)!;
    if (sys.includes('ROLE_GRAND')) {
      grandEntered.resolve();
      await new Promise<void>(resolve => {
        if (signal.aborted) { resolve(); return; }
        signal.addEventListener('abort', () => resolve(), { once: true });
      });
      return { text: 'grand done', stop: 'stop' };
    }
    if (sys.includes('ROLE_EPHEM')) {
      ephemStep += 1;
      if (ephemStep === 1) {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'bg_e', name: 'bg_ephem', arguments: '{}' }] };
      }
      if (ephemStep === 2) {
        const match = /"taskId":"([^"]+)"/.exec(last.content);
        if (match) {
          return {
            text: '',
            stop: 'tools',
            toolCalls: [{ id: 'det_e', name: 'background_task', arguments: JSON.stringify({ action: 'detach', taskId: match[1] }) }],
          };
        }
      }
      return { text: 'ephem complete', stop: 'stop' };
    }
    if (sys.includes('ROLE_MAIN') && last.role === 'user' && last.content === 'cancel P via tool') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'tc_can', name: 'conversation_cancel', arguments: JSON.stringify({ targetId: 'pers-p' }) }],
      };
    }
    return { text: 'ok', stop: 'stop' };
  });

  const mainProfile = makeProfile({
    id: 'main',
    instructions: 'ROLE_MAIN',
    tools: ['bg_ephem'],
    delegation: { allowedProfiles: ['persP', 'persG', 'ephem'], maxDepth: 3, maxOpenChildren: 5, allowCommunication: true },
  });
  const persPProfile = makeProfile({
    id: 'persP',
    instructions: 'ROLE_P',
    retention: 'persistent',
    delegation: { allowedProfiles: ['persG'], maxDepth: 2, maxOpenChildren: 3, allowCommunication: true },
  });
  const persGProfile = makeProfile({ id: 'persG', instructions: 'ROLE_GRAND', retention: 'persistent' });
  const ephemProfile = makeProfile({ id: 'ephem', instructions: 'ROLE_EPHEM', retention: 'ephemeral', tools: ['bg_ephem'] });

  const server = await createAgentServer({
    dataDir,
    profiles: [mainProfile, persPProfile, persGProfile, ephemProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [bgTool],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const P = await session.conversations.create({ conversationId: 'pers-p', parentId: 'main', profileId: 'persP' });
  const G = await session.conversations.create({ conversationId: 'pers-g', parentId: 'pers-p', profileId: 'persG' });

  await G.submit('spin forever');
  await grandEntered.promise;

  // 1) Model `conversation_cancel` on P cancels G but keeps BOTH persistent P and persistent G `idle` (NEVER `closed`!)
  await session.submit('cancel P via tool');
  await session.whenIdle();
  assert.equal(P.record().lifecycle, 'idle', 'conversation_cancel must NEVER close persistent target');
  assert.equal(G.record().lifecycle, 'idle', 'conversation_cancel must NEVER close persistent descendant');

  // 2) Host default `P.cancel()` (cascadeChildren: true, closeConversation: false) ALSO keeps persistent P & G `idle`!
  await P.cancel();
  assert.equal(P.record().lifecycle, 'idle');
  assert.equal(G.record().lifecycle, 'idle');

  // 3) Ephemeral conversation auto-close cleans detached bg task + queued inbox + foreground reset
  const E = await session.conversations.create({ conversationId: 'ephem-e', parentId: 'main', profileId: 'ephem' });
  await session.conversations.setForeground('ephem-e');
  await E.submit('run bg then complete');
  // Post a wake:'never' event so it sits queued in E's inbox right as E finishes!
  await E.postToInbox({ source: 'late', content: 'queued before close', wake: 'never' });
  await session.whenIdle();

  assert.equal(E.record().lifecycle, 'closed');
  assert.equal(ephemBgAborted, true, 'ephemeral auto-close must stop detached session-retention background tasks');
  assert.equal(session.conversations.foreground().id, 'main', 'ephemeral auto-close must reset foreground to root');
  assert.equal(session.hasActiveWork(), false, 'queued inbox on auto-closed ephemeral must be cancelled so session is quiescent');

  await session.close();
});


test('v0.17.0 Pillar 2: observe acceptsSend/closedAt, pure structured target-closed details (NO hint), capability-aware receipts, and boundedErrorReceiptAndRecord truncation', async t => {
  const dataDir = tempDataDir(t, 'solaris-v017-receipts-');
  const protocol = new MockProtocol(async req => {
    const sys = req.payload.messages[0]!.content;
    const last = req.payload.messages.at(-1)!;
    if (sys.includes('ROLE_MAIN') && last.role === 'user') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'obs_all', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['alive', 'dead'] }) },
          { id: 'send_dead_parent', name: 'conversation_send', arguments: JSON.stringify({ targetId: 'dead', content: 'hi' }) },
          { id: 'spawn_full', name: 'conversation_spawn', arguments: JSON.stringify({ profileId: 'leaf', prompt: 'overflow' }) },
        ],
      };
    }
    if (sys.includes('ROLE_LEAF') && last.role === 'user') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'send_dead_leaf', name: 'conversation_send', arguments: JSON.stringify({ targetId: 'dead', content: 'hi from leaf' }) },
        ],
      };
    }
    return { text: 'done', stop: 'stop' };
  });

  const mainProfile = makeProfile({
    id: 'main',
    instructions: 'ROLE_MAIN',
    delegation: { allowedProfiles: ['leaf'], maxDepth: 2, maxOpenChildren: 1, allowCommunication: true },
  });
  const leafProfile = makeProfile({
    id: 'leaf',
    instructions: 'ROLE_LEAF',
    retention: 'persistent',
    delegation: { allowedProfiles: [], maxDepth: 0, maxOpenChildren: 0, allowCommunication: true },
  });
  const ephemProfile = makeProfile({ id: 'ephem', instructions: 'EPHEM', retention: 'ephemeral' });

  const server = await makeTestServer(dataDir, protocol, { profiles: [mainProfile, leafProfile, ephemProfile] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const dead = await session.conversations.create({ conversationId: 'dead', parentId: 'main', profileId: 'ephem' });
  await dead.terminate();
  // Create `alive` occupying main's single maxOpenChildren=1 slot
  const alive = await session.conversations.create({ conversationId: 'alive', parentId: 'main', profileId: 'leaf' });

  // Host `conversations.create()` hitting `max-open-children` MUST NOT leak model tool names!
  await assert.rejects(
    () => session.conversations.create({ conversationId: 'overflow-host', parentId: 'main', profileId: 'leaf' }),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'max-open-children'
      && err.status === 409
      && !err.message.includes('conversation_terminate')
      && err.details?.parentId === 'main'
      && err.details?.limit === 1
      && !('hint' in (err.details ?? {})),
  );

  await session.submit('test receipts');
  await alive.submit('test leaf receipt');
  await session.whenIdle();

  // 1) conversation_observe exposes acceptsSend & closedAt
  const obsFact = session.toolFacts('main').find(f => f.callId === 'obs_all')!;
  const obsVal = obsFact.value as { conversations: Array<Record<string, unknown>> };
  const aliveObs = obsVal.conversations.find(c => c.conversationId === 'alive')!;
  const deadObs = obsVal.conversations.find(c => c.conversationId === 'dead')!;
  assert.equal(aliveObs.acceptsSend, true);
  assert.equal('closedAt' in aliveObs, false);
  assert.equal(deadObs.acceptsSend, false);
  assert.equal(typeof deadObs.closedAt, 'string');

  // 2) Parent (canSpawn=true) target-closed receipt: pure structured details (NO hint!), message mentions ask & spawn
  const parentSendFact = session.toolFacts('main').find(f => f.callId === 'send_dead_parent')!;
  assert.equal(parentSendFact.error?.code, 'target-closed');
  assert.deepEqual(parentSendFact.error?.details, {
    conversationId: 'dead',
    retention: 'ephemeral',
    canAsk: true,
    closedAt: dead.record().closedAt,
  });
  assert.equal('hint' in (parentSendFact.error?.details ?? {}), false);
  assert.ok(parentSendFact.error?.message?.includes('conversation_ask'));
  assert.ok(parentSendFact.error?.message?.includes('conversation_spawn'));

  // 3) Leaf (canSpawn=false) target-closed receipt: pure structured details, message mentions ONLY conversation_ask (NEVER conversation_spawn!)
  const leafSendFact = session.toolFacts('alive').find(f => f.callId === 'send_dead_leaf')!;
  assert.equal(leafSendFact.error?.code, 'target-closed');
  assert.deepEqual(leafSendFact.error?.details, {
    conversationId: 'dead',
    retention: 'ephemeral',
    canAsk: true,
    closedAt: dead.record().closedAt,
  });
  assert.ok(leafSendFact.error?.message?.includes('conversation_ask'));
  assert.equal(leafSendFact.error?.message?.includes('conversation_spawn'), false, 'leaf receipt must NEVER recommend unmounted conversation_spawn');

  // 4) Model `conversation_spawn` max-open-children receipt mentions `conversation_terminate`, details stay pure
  const spawnFullFact = session.toolFacts('main').find(f => f.callId === 'spawn_full')!;
  assert.equal(spawnFullFact.error?.code, 'max-open-children');
  assert.deepEqual(spawnFullFact.error?.details, { parentId: 'main', limit: 1 });
  assert.ok(spawnFullFact.error?.message?.includes('conversation_terminate'));

  // 5) Direct boundedErrorReceiptAndRecord invariants: code <= 256 bytes even on fast path, truncate message BEFORE dropping details
  const longCode = 'E'.repeat(400);
  const clampedFast = boundedErrorReceiptAndRecord(longCode, 'short', { k: 1 });
  assert.ok(serializedInnerJsonBytes(clampedFast.error.code) <= 256);
  assert.deepEqual(clampedFast.error.details, { k: 1 });
  assert.equal(clampedFast.content, JSON.stringify({ error: clampedFast.error }));

  const hugeMsg = '🚀中文字符'.repeat(3000);
  const keepDetails = boundedErrorReceiptAndRecord('target-closed', hugeMsg, { conversationId: 'c1', canAsk: true });
  assert.ok(serializedInnerJsonBytes(keepDetails.content) <= ERROR_CONTENT_MAX_BYTES);
  assert.deepEqual(keepDetails.error.details, { conversationId: 'c1', canAsk: true }, 'details must be preserved when truncating huge message');
  assert.equal(keepDetails.content, JSON.stringify({ error: keepDetails.error }));
  assert.doesNotThrow(() => JSON.parse(keepDetails.content));

  const hugeDetails = boundedErrorReceiptAndRecord('big-err', 'msg', { blob: 'X'.repeat(12_000) });
  assert.ok(serializedInnerJsonBytes(hugeDetails.content) <= ERROR_CONTENT_MAX_BYTES);
  assert.equal(hugeDetails.error.details, undefined, 'oversized details alone must be dropped cleanly');
  assert.equal(hugeDetails.content, JSON.stringify({ error: hugeDetails.error }));

  await session.close();
});

test('v0.17.0 Pillar 2: reparent transfers conversation_terminate ownership atomically, and close settles orphan turn/compaction pending attempts without touching concurrent read-only sideband', async t => {
  const dataDir = tempDataDir(t, 'solaris-v017-reparent-attempts-');
  const sbEntered = Promise.withResolvers<void>();
  const sbRelease = Promise.withResolvers<void>();

  const protocol = new MockProtocol(async req => {
    const sys = req.payload.messages[0]!.content;
    const last = req.payload.messages.at(-1)!;
    if (last.content.includes('SIDEBAND_CHECK')) {
      sbEntered.resolve();
      await sbRelease.promise;
      return { text: 'sideband survived', stop: 'stop' };
    }
    if (sys.includes('ROLE_A') && last.role === 'user') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'a_close_c', name: 'conversation_terminate', arguments: JSON.stringify({ targetId: 'conv-c' }) }],
      };
    }
    if (sys.includes('ROLE_B') && last.role === 'user') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'b_close_c', name: 'conversation_terminate', arguments: JSON.stringify({ targetId: 'conv-c' }) }],
      };
    }
    return { text: 'done', stop: 'stop' };
  });

  const rootProfile = makeProfile({
    id: 'root',
    instructions: 'ROOT',
    delegation: { allowedProfiles: ['branchA', 'branchB', 'leafC'], maxDepth: 3, maxOpenChildren: 5, allowCommunication: true },
  });
  const branchA = makeProfile({
    id: 'branchA',
    instructions: 'ROLE_A',
    retention: 'persistent',
    delegation: { allowedProfiles: ['leafC'], maxDepth: 2, maxOpenChildren: 3, allowCommunication: true },
  });
  const branchB = makeProfile({
    id: 'branchB',
    instructions: 'ROLE_B',
    retention: 'persistent',
    delegation: { allowedProfiles: ['leafC'], maxDepth: 2, maxOpenChildren: 3, allowCommunication: true },
  });
  const leafC = makeProfile({ id: 'leafC', instructions: 'LEAF_C', retention: 'persistent' });

  const server = await makeTestServer(dataDir, protocol, { profiles: [rootProfile, branchA, branchB, leafC] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'root' });
  const A = await session.conversations.create({ conversationId: 'conv-a', parentId: 'main', profileId: 'branchA' });
  const B = await session.conversations.create({ conversationId: 'conv-b', parentId: 'main', profileId: 'branchB' });
  const C = await session.conversations.create({ conversationId: 'conv-c', parentId: 'conv-a', profileId: 'leafC' });

  // Reparent C from A -> B
  await session.conversations.reparent('conv-c', 'conv-b');

  // A tries to close C -> MUST fail with not-descendant
  await A.submit('close C');
  await session.whenIdle();
  assert.equal(session.toolFacts('conv-a').find(f => f.callId === 'a_close_c')?.error?.code, 'not-descendant');
  assert.equal(C.record().lifecycle, 'idle');

  // Inject orphan pending `turn` and `compaction` attempts for `conv-c` onto the active timeline branch
  // (simulating an abandoned in-flight turn/compaction attempt on disk), reopen WITHOUT recover(),
  // then run a legitimate read-only `sideband` (`purpose: 'sideband'`) concurrently on `conv-c`!
  const branchId = session.view().branch!.branchId;
  const decoratedOrphans = decorateTimeline(
    getSessionJournalForInternal(session).records,
    getSessionJournalForInternal(session).records,
    getSessionJournalForInternal(session).seq + 1,
    [
      {
        id: 'request:orphan_turn_req',
        value: {
          requestRef: 'orphan_turn_req',
          purpose: 'turn',
          owner: { conversationId: 'conv-c', branchId, turnId: 't_orphan', submissionId: 's_orphan' },
          model: 'prov/fast',
          wireModel: 'fast',
          providerId: 'prov',
          maxOutputTokens: 128,
          messages: [],
          createdAt: new Date().toISOString(),
        },
      },
      { id: 'attempt:orphan_turn_req:1', value: { number: 1, status: 'pending', startedAt: new Date().toISOString() } },
      {
        id: 'request:orphan_cmp_req',
        value: {
          requestRef: 'orphan_cmp_req',
          purpose: 'compaction',
          owner: { conversationId: 'conv-c', branchId, sidebandRunId: 'sb_cmp_orphan' },
          model: 'prov/fast',
          wireModel: 'fast',
          providerId: 'prov',
          maxOutputTokens: 128,
          messages: [],
          createdAt: new Date().toISOString(),
        },
      },
      { id: 'attempt:orphan_cmp_req:1', value: { number: 1, status: 'pending', startedAt: new Date().toISOString() } },
      {
        id: 'sideband:conv-c:sb_cmp_orphan',
        value: {
          runId: 'sb_cmp_orphan',
          conversationId: 'conv-c',
          branchId,
          kind: 'compaction',
          snapshotSeq: 1,
          requestRef: 'orphan_cmp_req',
          status: 'running',
          createdAt: new Date().toISOString(),
        },
      },
    ],
  );
  getSessionJournalForInternal(session).append(decoratedOrphans.changes);
  const sid = session.sessionId;
  await session.close();

  const reopened = await server.openSession(sid);
  const B2 = reopened.conversations.get('conv-b')!;
  const C2 = reopened.conversations.get('conv-c')!;

  const sbPromise = C2.sideband({ kind: 'ask', directivePrompt: 'SIDEBAND_CHECK' });
  await sbEntered.promise;

  // B closes C via `conversation_terminate` -> succeeds AND settles orphan turn/compaction attempts + compaction sideband!
  await B2.submit('close C now');
  await B2.whenIdle();

  const bCloseFact = reopened.toolFacts('conv-b').find(f => f.callId === 'b_close_c')!;
  assert.equal(bCloseFact.status, 'succeeded');
  assert.equal((bCloseFact.value as Record<string, unknown>).closedSubtreeCount, 1);
  assert.equal((bCloseFact.value as Record<string, unknown>).alreadyClosed, false);
  assert.equal(C2.record().lifecycle, 'closed');

  const settledTurnAttempt = getSessionJournalForInternal(reopened).records.get('attempt:orphan_turn_req:1') as Record<string, unknown>;
  assert.equal(settledTurnAttempt.status, 'failed');
  assert.deepEqual(settledTurnAttempt.error, { code: 'cancelled' });

  const settledCmpAttempt = getSessionJournalForInternal(reopened).records.get('attempt:orphan_cmp_req:1') as Record<string, unknown>;
  assert.equal(settledCmpAttempt.status, 'failed');
  assert.deepEqual(settledCmpAttempt.error, { code: 'cancelled' });

  const settledCmpSideband = getSessionJournalForInternal(reopened).records.get('sideband:conv-c:sb_cmp_orphan') as Record<string, unknown>;
  assert.equal(settledCmpSideband.status, 'cancelled');

  // Legitimate concurrent read-only sideband was NOT corrupted and finishes cleanly!
  sbRelease.resolve();
  const sbOutcome = await sbPromise;
  assert.equal(sbOutcome.output, 'sideband survived');
  const sbAttempt = getSessionJournalForInternal(reopened).records.get(`attempt:${sbOutcome.requestRef}:1`) as Record<string, unknown>;
  assert.equal(sbAttempt.status, 'succeeded');

  await reopened.close();
});

test('v0.17.0 Pillar 2 (P0-1): closing active streaming persistent conversation & pending-HITL conversation transitions directly active -> closed with conversation-closed cancelReason and +1 safePoint', async t => {
  const dataDir = tempDataDir(t, 'solaris-v017-p01-active-close-');
  const streamEntered = Promise.withResolvers<void>();
  let askSubmitted = false;

  const protocol = new MockProtocol(async (req, signal) => {
    const sys = req.payload.messages[0]!.content;
    if (sys.includes('ROLE_STREAM')) {
      streamEntered.resolve();
      await new Promise<void>(resolve => {
        if (signal.aborted) { resolve(); return; }
        signal.addEventListener('abort', () => resolve(), { once: true });
      });
      return { text: 'should not commit', stop: 'stop' };
    }
    if (sys.includes('ROLE_HITL') && !askSubmitted) {
      askSubmitted = true;
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'ask_1', name: 'ask_user', arguments: JSON.stringify({ question: 'proceed?' }) }],
      };
    }
    return { text: 'ok', stop: 'stop' };
  });

  const mainProfile = makeProfile({
    id: 'main',
    instructions: 'ROLE_MAIN',
    delegation: { allowedProfiles: ['streamChild', 'hitlChild'], maxDepth: 2, maxOpenChildren: 4, allowCommunication: true },
  });
  const streamChildProfile = makeProfile({
    id: 'streamChild',
    instructions: 'ROLE_STREAM',
    retention: 'persistent',
  });
  const hitlChildProfile = makeProfile({
    id: 'hitlChild',
    instructions: 'ROLE_HITL',
    retention: 'persistent',
    humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 },
  });

  const server = await makeTestServer(dataDir, protocol, { profiles: [mainProfile, streamChildProfile, hitlChildProfile] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const streamChild = await session.conversations.create({ conversationId: 'stream-child', parentId: 'main', profileId: 'streamChild' });
  const hitlChild = await session.conversations.create({ conversationId: 'hitl-child', parentId: 'main', profileId: 'hitlChild' });

  const watchAbort = new AbortController();
  const watchStream = session.watch({ signal: watchAbort.signal });
  const seenStates: Array<{ cid: string; lifecycle: string }> = [];
  const collector = (async () => {
    for await (const ev of watchStream) {
      if (ev.type === 'conversation_state') {
        seenStates.push({ cid: ev.conversationId, lifecycle: ev.lifecycle });
      }
    }
  })();

  // Part A: close active streaming persistent conversation
  await streamChild.submit('start streaming');
  await streamEntered.promise;
  const spBeforeStream = session.listSafePoints().items.length;
  const closedStream = await session.conversations.terminate('stream-child');
  assert.equal(closedStream.lifecycle, 'closed');
  assert.equal(session.listSafePoints().items.length, spBeforeStream + 1, 'closing active streaming child must add 1 safePoint');
  const streamTurns = streamChild.turns();
  assert.equal(streamTurns.length, 1);
  assert.equal(streamTurns[0]!.status, 'cancelled');

  // Part B: close persistent conversation blocked on pending `ask_user` HITL
  const pendingCreated = Promise.withResolvers<string>();
  const subAbort = new AbortController();
  t.after(() => subAbort.abort());
  const subTask = (async () => {
    for await (const item of session.interactions.subscribe({ replayPending: true, signal: subAbort.signal })) {
      if (item.status === 'pending' && item.conversationId === 'hitl-child') {
        pendingCreated.resolve(item.interactionId);
        subAbort.abort();
        break;
      }
    }
  })();

  await hitlChild.submit('ask human');
  const interactionId = await pendingCreated.promise;
  await subTask;
  const spBeforeHitl = session.listSafePoints().items.length;
  const closedHitl = await session.conversations.terminate('hitl-child');
  assert.equal(closedHitl.lifecycle, 'closed');
  assert.equal(session.listSafePoints().items.length, spBeforeHitl + 1, 'closing HITL-blocked child must add 1 safePoint');

  const settledInteraction = session.interactions.get(interactionId);
  assert.equal(settledInteraction?.status, 'cancelled');
  assert.equal(settledInteraction?.cancelReason, 'conversation-closed');
  assert.equal(session.interactions.listPending({ conversationId: 'hitl-child' }).length, 0);

  // Unpaired assistant(toolCalls) must be paired with a role:'tool' error receipt
  const hitlMsgs = hitlChild.rawMessages();
  assert.ok(hitlMsgs.some(m => m.role === 'tool' && m.callId === 'ask_1' && m.isError === true));
  assert.equal(session.hasActiveWork(), false);

  watchAbort.abort();
  await collector;

  const dedup = (seq: string[]): string[] => seq.filter((v, i) => i === 0 || seq[i - 1] !== v);
  const streamSeq = dedup(seenStates.filter(s => s.cid === 'stream-child').map(s => s.lifecycle));
  assert.deepEqual(streamSeq, ['active', 'closed'], 'streaming child must transition directly active -> closed (no transient idle)');
  const hitlSeq = dedup(seenStates.filter(s => s.cid === 'hitl-child').map(s => s.lifecycle));
  assert.deepEqual(hitlSeq, ['active', 'closed'], 'HITL-blocked child must transition directly active -> closed (no transient idle)');

  await session.close();
});

test('v0.17.0 Pillar 2 (P0-2 & P2-2): closing while async approvalPolicy is pending AND while domain tool is queued waiting on concurrency slot leaves zero pending HITL, zero running calls, and never executes queued/gated tools', async t => {
  const dataDir = tempDataDir(t, 'solaris-v017-p02-approval-queue-');
  const slowStarted = Promise.withResolvers<void>();
  const approvalEntered = Promise.withResolvers<void>();
  const approvalRelease = Promise.withResolvers<void>();
  let queuedExecuted = false;
  let gatedExecuted = false;

  const slowSlotTool = defineTool({
    name: 'slow_slot_tool',
    description: 'Occupies the only concurrent tool slot until aborted.',
    parameters: { type: 'object', properties: {} },
    execute: (_args, ctx) =>
      new Promise(resolve => {
        slowStarted.resolve();
        ctx.signal.addEventListener('abort', () => resolve({ aborted: true }), { once: true });
      }),
  });

  const queuedTool = defineTool({
    name: 'queued_tool',
    description: 'Waits in concurrency queue behind slow_slot_tool.',
    parameters: { type: 'object', properties: {} },
    execute: () => {
      queuedExecuted = true;
      return { executed: true };
    },
  });

  const gatedTool = defineTool({
    name: 'gated_tool',
    description: 'Requires async approvalPolicy evaluation.',
    parameters: { type: 'object', properties: {} },
    approvalPolicy: async () => {
      approvalEntered.resolve();
      await approvalRelease.promise;
      return { status: 'require_approval', summary: 'late approval request' };
    },
    execute: () => {
      gatedExecuted = true;
      return { executed: true };
    },
  });

  let c1Step = 0;
  let c2Step = 0;
  const protocol = new MockProtocol(async req => {
    const sys = req.payload.messages[0]!.content;
    if (sys.includes('ROLE_QUEUE') && c1Step === 0) {
      c1Step += 1;
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'slot_1', name: 'slow_slot_tool', arguments: '{}' },
          { id: 'queued_2', name: 'queued_tool', arguments: '{}' },
        ],
      };
    }
    if (sys.includes('ROLE_GATED') && c2Step === 0) {
      c2Step += 1;
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'gated_1', name: 'gated_tool', arguments: '{}' }],
      };
    }
    return { text: 'done', stop: 'stop' };
  });

  const mainProfile = makeProfile({
    id: 'main',
    instructions: 'ROLE_MAIN',
    tools: ['slow_slot_tool', 'queued_tool', 'gated_tool'],
    delegation: { allowedProfiles: ['queueChild', 'gatedChild'], maxDepth: 2, maxOpenChildren: 4, allowCommunication: true },
  });
  const queueChildProfile = makeProfile({
    id: 'queueChild',
    instructions: 'ROLE_QUEUE',
    retention: 'persistent',
    tools: ['slow_slot_tool', 'queued_tool'],
    toolScheduling: { maxConcurrentTools: 1 },
  });
  const gatedChildProfile = makeProfile({
    id: 'gatedChild',
    instructions: 'ROLE_GATED',
    retention: 'persistent',
    tools: ['gated_tool'],
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [mainProfile, queueChildProfile, gatedChildProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [slowSlotTool, queuedTool, gatedTool],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const c1 = await session.conversations.create({ conversationId: 'c-queue', parentId: 'main', profileId: 'queueChild' });
  const c2 = await session.conversations.create({ conversationId: 'c-gated', parentId: 'main', profileId: 'gatedChild' });

  // Part A: close while `queued_tool` is waiting on the concurrency slot
  await c1.submit('run two tools');
  await slowStarted.promise;
  await c1.terminate();
  assert.equal(c1.record().lifecycle, 'closed');
  assert.equal(queuedExecuted, false, 'queued domain tool must NEVER execute after close');
  const c1Facts = session.toolFacts('c-queue');
  assert.equal(c1Facts.length, 2);
  assert.equal(c1Facts.some(f => f.status === 'running'), false, 'zero running calls after close');

  // Part B: close while async `approvalPolicy` callback is still pending (must NOT hang on approvalRelease!)
  await c2.submit('run gated tool');
  await approvalEntered.promise;
  await c2.terminate();
  assert.equal(c2.record().lifecycle, 'closed');
  const c2CallAfterClose = session.toolFacts('c-gated');
  assert.equal(c2CallAfterClose.length, 1);
  assert.notEqual(c2CallAfterClose[0]!.status, 'running');
  const closedSnapshotSeq = getSessionJournalForInternal(session).seq;

  // Release the abandoned async approvalPolicy callback AFTER close completed -> MUST write ZERO interactions & NEVER overwrite closed call!
  approvalRelease.resolve();
  await new Promise(resolve => setTimeout(resolve, 30));

  assert.equal(gatedExecuted, false, 'gated domain tool must NEVER execute after close');
  assert.equal(session.interactions.listPending({ conversationId: 'c-gated' }).length, 0);
  const c2Interactions = [...getSessionJournalForInternal(session).records.entries()].filter(
    ([k, v]) => k.startsWith('interaction:') && (v as Record<string, unknown>).conversationId === 'c-gated',
  );
  assert.equal(c2Interactions.length, 0, 'zero interaction records persisted for closed conversation');
  assert.equal(getSessionJournalForInternal(session).seq, closedSnapshotSeq, 'closed call record must NOT be overwritten by late approvalPolicy resolution');

  // P2-2: boundedErrorReceiptAndRecord sanitizes unpaired surrogates in `code`
  const surrogateOutcome = boundedErrorReceiptAndRecord('bad\uD800code', 'msg');
  assert.equal(surrogateOutcome.error.code.isWellFormed(), true);
  assert.equal(canPersist(surrogateOutcome.error), true);
  assert.equal(surrogateOutcome.content, JSON.stringify({ error: surrogateOutcome.error }));

  await session.close();
});

test('v0.17.0 Pillar 2 (P1-1): ConversationHandle.whenIdle() waits until the closingConversations barrier clears', async t => {
  const dataDir = tempDataDir(t, 'solaris-v017-p11-handle-whenidle-');
  const gcCredEntered = Promise.withResolvers<void>();
  const gcCredRelease = Promise.withResolvers<void>();

  const protocol = new MockProtocol(async () => ({ text: 'ok', stop: 'stop' }));

  const rootProfile = makeProfile({
    id: 'root',
    instructions: 'ROOT',
    delegation: { allowedProfiles: ['mid', 'gc'], maxDepth: 3, maxOpenChildren: 4, allowCommunication: true },
  });
  const midProfile = makeProfile({
    id: 'mid',
    instructions: 'ROLE_MID',
    retention: 'persistent',
    delegation: { allowedProfiles: ['gc'], maxDepth: 2, maxOpenChildren: 4, allowCommunication: true },
  });
  const gcProfile = makeProfile({
    id: 'gc',
    instructions: 'ROLE_GC',
    retention: 'persistent',
  });

  let credCalls = 0;
  const server = await createAgentServer({
    dataDir,
    profiles: [rootProfile, midProfile, gcProfile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: async () => {
      credCalls += 1;
      if (credCalls === 1) {
        gcCredEntered.resolve();
        await gcCredRelease.promise;
      }
      return 'secret';
    },
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'root' });
  const mid = await session.conversations.create({ conversationId: 'mid-1', parentId: 'main', profileId: 'mid' });
  const gc = await session.conversations.create({ conversationId: 'gc-1', parentId: 'mid-1', profileId: 'gc' });

  // `mid-1` itself is IDLE while its child `gc-1` is paused in Sampling (`resolveSecret`) so `abortForClose()` waits deterministically.
  await gc.submit('stream in gc');
  await gcCredEntered.promise;
  assert.equal(mid.record().lifecycle, 'idle');

  // Start closing `mid-1`: Round 1 places BOTH `mid-1` and `gc-1` in `closingConversations`, then awaits `gc-1`'s driver quiesce.
  const closeP = mid.terminate();
  // Yield so Round 1 finishes and `closingConversations['mid-1'] === 1` is active while `gc-1` blocks quiesce.
  await new Promise(resolve => setTimeout(resolve, 15));

  // At this exact point `mid-1`'s own driver is idle, yet `closingConversations['mid-1'] === 1`.
  // `mid.whenIdle()` MUST NOT resolve prematurely before Round 2 clears the barrier!
  let midIdleResolved = false;
  const midIdleP = mid.whenIdle().then(() => {
    midIdleResolved = true;
  });

  await new Promise(resolve => setTimeout(resolve, 40));
  assert.equal(midIdleResolved, false, 'handle.whenIdle() must wait until closingConversations barrier clears');
  assert.equal(mid.record().lifecycle, 'idle');

  gcCredRelease.resolve();
  await closeP;
  await midIdleP;
  assert.equal(midIdleResolved, true);
  assert.equal(mid.record().lifecycle, 'closed');
  assert.equal(gc.record().lifecycle, 'closed');

  await session.close();
});

test('v0.17.0 Pillar 2 (P1-2): compactNow({ focus }) preempting background compaction while racing close() rejects with 409 conversation-closed and writes zero compaction sideband/attempt records', async t => {
  const dataDir = tempDataDir(t, 'solaris-v017-p12-compact-close-race-');
  const bgCredEntered = Promise.withResolvers<void>();
  const bgCredRelease = Promise.withResolvers<void>();
  let compactionCalls = 0;

  const smallCtxProvider = {
    ...DEFAULT_PROVIDER,
    models: DEFAULT_PROVIDER.models.map(m => ({ ...m, contextTokens: 4000, maxOutputTokens: 512 })),
  };
  const compactProvider = {
    ...smallCtxProvider,
    id: 'prov-compact',
    auth: { ...DEFAULT_PROVIDER.auth, credentialRef: 'compact-cred' },
  };

  const protocol = new MockProtocol(async req => {
    if (req.payload.responseFormat !== undefined) {
      compactionCalls += 1;
      return { text: JSON.stringify({ spans: [] }), stop: 'stop' };
    }
    return { text: 'reply '.repeat(40), stop: 'stop' };
  });

  const mainProfile = makeProfile({
    id: 'main',
    instructions: 'MAIN',
    delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 4, allowCommunication: true },
  });
  const workerProfile = makeProfile({
    id: 'worker',
    instructions: 'WORKER',
    retention: 'persistent',
    context: {
      headroomTokens: 200,
      compaction: {
        model: 'prov-compact/fast',
        backgroundTriggerRatio: 0.01,
        blockingLimitRatio: 0.99,
      },
    },
  });

  let bgHeldOnce = false;
  const server = await createAgentServer({
    dataDir,
    profiles: [mainProfile, workerProfile],
    providers: [smallCtxProvider, compactProvider],
    resolveCredential: async ref => {
      if (ref === 'compact-cred' && !bgHeldOnce) {
        bgHeldOnce = true;
        bgCredEntered.resolve();
        await bgCredRelease.promise;
      }
      return 'secret';
    },
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const worker = await session.conversations.create({ conversationId: 'w-compact', parentId: 'main', profileId: 'worker' });

  // Turn 1 crosses `backgroundTriggerRatio: 0.01` and launches detached background compaction on `prov-compact/fast`.
  await worker.submit('turn 1 seed ' + 'x'.repeat(200));
  await bgCredEntered.promise;
  // Wait for Turn 1 foreground reply to settle while background compaction stays deterministically suspended in `resolveCredential('compact-cred')`.
  while (worker.record().lifecycle === 'active') {
    await new Promise(resolve => setTimeout(resolve, 5));
  }

  const sidebandKeysBefore = [...getSessionJournalForInternal(session).records.keys()].filter(k => k.startsWith('sideband:w-compact:'));
  assert.equal(sidebandKeysBefore.length, 1, 'exactly 1 background compaction sideband should be in flight');

  // Race: manual `compact({ focus })` preempts the background compaction, then `close()` raises `closingConversations` before bg exits!
  const compactFocusP = worker.compact({ focus: 'preserve critical facts' });
  await new Promise(resolve => setTimeout(resolve, 5));

  const closeP = worker.terminate();
  // Yield so `close()` acquires Round 1 and sets `closingConversations['w-compact'] = 1` before bg exits `resolveCredential`.
  await new Promise(resolve => setTimeout(resolve, 15));
  bgCredRelease.resolve();

  await assert.rejects(
    () => compactFocusP,
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'conversation-closed'
      && err.status === 409,
    'preempting compactNow({ focus }) racing close() must reject with 409 conversation-closed',
  );
  await closeP;
  assert.equal(worker.record().lifecycle, 'closed');

  const sidebandKeysAfter = [...getSessionJournalForInternal(session).records.keys()].filter(k => k.startsWith('sideband:w-compact:'));
  assert.equal(
    sidebandKeysAfter.length,
    sidebandKeysBefore.length,
    'rejected compactNow({ focus }) must write ZERO new compaction sideband records',
  );
  assert.equal(compactionCalls, 0, 'rejected compactNow({ focus }) must NOT invoke model for a second compaction pass');

  // The original background compaction sideband & its attempt must be cleanly settled (not left running/pending).
  const bgRun = getSessionJournalForInternal(session).records.get(sidebandKeysBefore[0]!) as Record<string, unknown>;
  assert.equal(bgRun.status, 'cancelled');
  const bgAttempt = getSessionJournalForInternal(session).records.get(`attempt:${String(bgRun.requestRef)}:1`) as Record<string, unknown>;
  assert.equal(bgAttempt.status, 'failed');
  assert.deepEqual(bgAttempt.error, { code: 'cancelled' });

  await session.close();
});

test('v0.17.0 Pillar 2 (P1-R2-1): ephemeral auto-close while background compaction is in flight settles sideband & attempt with zero CompactionView and keeps pointReady/rewind healthy', async t => {
  const dataDir = tempDataDir(t, 'solaris-v017-p1r2-ephem-bg-compact-');
  const bgCredEntered = Promise.withResolvers<void>();
  const bgCredRelease = Promise.withResolvers<void>();

  const smallCtxProvider = {
    ...DEFAULT_PROVIDER,
    models: DEFAULT_PROVIDER.models.map(m => ({ ...m, contextTokens: 4000, maxOutputTokens: 512 })),
  };
  const compactProvider = {
    ...smallCtxProvider,
    id: 'prov-compact',
    auth: { ...DEFAULT_PROVIDER.auth, credentialRef: 'compact-cred' },
  };

  const protocol = new MockProtocol(async req => {
    if (req.payload.responseFormat !== undefined) {
      return {
        text: JSON.stringify({
          spans: [{ action: 'compact', startUnitId: 'u_1', endUnitId: 'u_1', summary: 'should not commit', preservedRefs: null }],
        }),
        stop: 'stop',
      };
    }
    return { text: 'ephemeral done ' + 'z'.repeat(200), stop: 'stop' };
  });

  const mainProfile = makeProfile({
    id: 'main',
    instructions: 'MAIN',
    delegation: { allowedProfiles: ['ephemWorker'], maxDepth: 2, maxOpenChildren: 4, allowCommunication: true },
  });
  const ephemWorkerProfile = makeProfile({
    id: 'ephemWorker',
    instructions: 'EPHEM_WORKER',
    retention: 'ephemeral',
    context: {
      headroomTokens: 200,
      compaction: {
        model: 'prov-compact/fast',
        backgroundTriggerRatio: 0.01,
        blockingLimitRatio: 0.99,
      },
    },
  });

  let heldOnce = false;
  const server = await createAgentServer({
    dataDir,
    profiles: [mainProfile, ephemWorkerProfile],
    providers: [smallCtxProvider, compactProvider],
    resolveCredential: async ref => {
      if (ref === 'compact-cred' && !heldOnce) {
        heldOnce = true;
        bgCredEntered.resolve();
        await bgCredRelease.promise;
      }
      return 'secret';
    },
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const sp0 = session.safePoints()[0]!;
  const ephem = await session.conversations.create({
    conversationId: 'e-bg-compact',
    parentId: 'main',
    profileId: 'ephemWorker',
  });

  // Trigger Turn 1 on the ephemeral child -> background compaction starts and suspends in `resolveCredential('compact-cred')`,
  // while Turn 1 finishes and auto-closes `e-bg-compact` (`lifecycle === 'closed'`).
  await ephem.submit('ephemeral turn ' + 'q'.repeat(200));
  await bgCredEntered.promise;
  while (ephem.record().lifecycle !== 'closed') {
    await new Promise(resolve => setTimeout(resolve, 5));
  }
  assert.equal(ephem.record().lifecycle, 'closed');

  // Release background compaction AFTER ephemeral auto-close -> must settle sideband & attempt without committing any CompactionView!
  bgCredRelease.resolve();
  await session.whenIdle();

  // (a) Zero CompactionView committed
  assert.equal(ephem.activeCompactionView(), null);
  const compactionViewKeys = [...getSessionJournalForInternal(session).records.keys()].filter(k => k.startsWith('conv:e-bg-compact:compaction:'));
  assert.equal(compactionViewKeys.length, 0, 'closed ephemeral must have zero CompactionView records');

  // (b) sideband:* settled (NOT orphaned as 'running')
  const sidebandKeys = [...getSessionJournalForInternal(session).records.keys()].filter(k => k.startsWith('sideband:e-bg-compact:'));
  assert.equal(sidebandKeys.length, 1);
  const run = getSessionJournalForInternal(session).records.get(sidebandKeys[0]!) as Record<string, unknown>;
  assert.notEqual(run.status, 'running', 'compaction sideband must be settled, not orphaned running');
  assert.equal(run.status, 'cancelled');

  // (c) attempt:* settled (NOT orphaned as 'pending')
  const attempt = getSessionJournalForInternal(session).records.get(`attempt:${String(run.requestRef)}:1`) as Record<string, unknown>;
  assert.notEqual(attempt.status, 'pending', 'compaction attempt must be settled, not orphaned pending');

  // (d) pointReady is true & session.rewind() works cleanly
  assert.equal(pointReady(getSessionJournalForInternal(session).records), true, 'session must be pointReady with zero orphaned running sidebands/pending attempts');
  assert.equal(session.hasActiveWork(), false);
  const rewound = await session.rewind(sp0.pointId);
  assert.ok(rewound.branchId.length > 0);

  await session.close();
});



