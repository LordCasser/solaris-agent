/** Comprehensive v1.0.0 architecture & public API review regression suite (Items #2, #3, #4, #5, #6, #8, #9, #10). */
import assert from 'node:assert/strict';
import { deflateSync } from 'node:zlib';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import {
  createAgentServer,
  defineProfile,
  defineTool,
  estimateInputTokens,
  ServiceError,
  type ModelRequest,
  type ProfileDefinition,
  type Provider,
  type ToolDefinition,
} from '../src/index.js';
import {
  subtreeCloseKey,
  subtreeReparentKey,
} from '../src/records/conversation.js';
import { pointReady } from '../src/records/timeline.js';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import { DEFAULT_PROVIDER, makeProfile, MockProtocol, tempDataDir } from './fakes.js';

/** Build a minimal valid PNG of exact `width × height` with optional `tEXt` padding chunk to cross the 8 KiB threshold. */
function makeSolidPng(width: number, height: number, extraCommentBytes = 0): Buffer {
  const crcTable = new Uint32Array(256);
  for (let n = 0; n < 256; n += 1) {
    let c = n;
    for (let k = 0; k < 8; k += 1) {
      c = (c & 1) !== 0 ? (0xedb88320 ^ (c >>> 1)) : (c >>> 1);
    }
    crcTable[n] = c >>> 0;
  }
  const crc32 = (buf: Buffer): number => {
    let c = 0xffffffff;
    for (let i = 0; i < buf.length; i += 1) {
      c = crcTable[(c ^ buf[i]!) & 0xff]! ^ (c >>> 8);
    }
    return (c ^ 0xffffffff) >>> 0;
  };
  const chunk = (type: string, data: Buffer): Buffer => {
    const len = Buffer.alloc(4);
    len.writeUInt32BE(data.length, 0);
    const typeBuf = Buffer.from(type, 'ascii');
    const crcBuf = Buffer.alloc(4);
    crcBuf.writeUInt32BE(crc32(Buffer.concat([typeBuf, data])), 0);
    return Buffer.concat([len, typeBuf, data, crcBuf]);
  };

  const sig = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(width, 0);
  ihdr.writeUInt32BE(height, 4);
  ihdr[8] = 8; // bit depth
  ihdr[9] = 0; // grayscale (1 byte/pixel -> compresses tightly!)
  ihdr[10] = 0;
  ihdr[11] = 0;
  ihdr[12] = 0;

  // Each scanline: filter byte 0 + `width` zero bytes -> highly compressible solid black image.
  const rawScanlines = Buffer.alloc(height * (1 + width), 0);
  const idat = deflateSync(rawScanlines, { level: 9 });
  const parts: Buffer[] = [sig, chunk('IHDR', ihdr)];
  if (extraCommentBytes > 0) {
    const payload = Buffer.concat([Buffer.from('Comment\0', 'ascii'), Buffer.alloc(extraCommentBytes, 0x41)]);
    parts.push(chunk('tEXt', payload));
  }
  parts.push(chunk('IDAT', idat), chunk('IEND', Buffer.alloc(0)));
  return Buffer.concat(parts);
}

// ============================================================================
// Item #2: Cascaded `cancel({ cascadeChildren: true, reclaimQueuedInputs: false })`
//          + Post-Cancel FollowUp Drain on active turns
// ============================================================================

test('Review #2: cancel({ reclaimQueuedInputs: false }) preserves and automatically drains queued followUps on BOTH target and cascaded children', async t => {
  const dataDir = tempDataDir(t, 'solaris-r2-cancel-');

  const mainStarted = Promise.withResolvers<void>();
  const mainGate = Promise.withResolvers<void>();
  const childStarted = Promise.withResolvers<void>();
  const childGate = Promise.withResolvers<void>();

  const seenByInput: string[] = [];
  const protocol = new MockProtocol((req) => {
    const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
    seenByInput.push(lastUser);
    if (lastUser === 'main-turn-1') {
      mainStarted.resolve();
      return { gate: mainGate.promise, text: 'should-be-cancelled-main', stop: 'stop' };
    }
    if (lastUser === 'child-turn-1') {
      childStarted.resolve();
      return { gate: childGate.promise, text: 'should-be-cancelled-child', stop: 'stop' };
    }
    return { text: `ok:${lastUser}`, stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    providers: [DEFAULT_PROVIDER],
    profiles: [
      makeProfile({
        id: 'root',
        retention: 'persistent',
        delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 4 },
      }),
      makeProfile({ id: 'worker', retention: 'persistent' }),
    ],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'root' });
  const main = session.conversations.get('main')!;
  const child = await session.conversations.create({
    conversationId: 'child-1',
    parentId: 'main',
    profileId: 'worker',
  });

  // Start active turns on BOTH main and child-1, wait until both are inside sampling.
  await main.submit('main-turn-1');
  await child.submit('child-turn-1');
  await Promise.all([mainStarted.promise, childStarted.promise]);

  // Queue followUp inputs on BOTH main and child-1 while active.
  await main.submit('main-followup-preserved');
  await child.submit('child-followup-preserved');

  // Cancel main with cascadeChildren: true & reclaimQueuedInputs: false.
  await main.cancel({ cascadeChildren: true, reclaimQueuedInputs: false });

  // Wait for both preserved followUp turns to drain and settle automatically!
  await session.whenIdle();

  const mainTurns = main.turns();
  const childTurns = child.turns();
  assert.equal(mainTurns.length, 2, 'main MUST run cancelled turn-1 plus drained preserved followUp turn-2');
  assert.equal(mainTurns[0]!.status, 'cancelled');
  assert.equal(mainTurns[1]!.status, 'completed');
  assert.equal(mainTurns[1]!.output, 'ok:main-followup-preserved');

  assert.equal(childTurns.length, 2, 'child-1 MUST run cancelled turn-1 plus drained preserved followUp turn-2');
  assert.equal(childTurns[0]!.status, 'cancelled');
  assert.equal(childTurns[1]!.status, 'completed');
  assert.equal(childTurns[1]!.output, 'ok:child-followup-preserved');

  assert.ok(seenByInput.includes('main-followup-preserved'));
  assert.ok(seenByInput.includes('child-followup-preserved'));

  // Control: default `reclaimQueuedInputs: true` reclaims queued followUps on both target and cascaded child.
  const main2Started = Promise.withResolvers<void>();
  const child2Started = Promise.withResolvers<void>();
  const neverGate = Promise.withResolvers<void>();
  const controlSeen: string[] = [];
  const protocol2 = new MockProtocol((req) => {
    const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
    controlSeen.push(lastUser);
    if (lastUser === 'main-active-2') {
      main2Started.resolve();
      return { gate: neverGate.promise, text: 'x', stop: 'stop' };
    }
    if (lastUser === 'child-active-2') {
      child2Started.resolve();
      return { gate: neverGate.promise, text: 'x', stop: 'stop' };
    }
    return { text: `unexpected:${lastUser}`, stop: 'stop' };
  });
  const srv2 = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-r2-control-'),
    providers: [DEFAULT_PROVIDER],
    profiles: [
      makeProfile({
        id: 'root',
        retention: 'persistent',
        delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 4 },
      }),
      makeProfile({ id: 'worker', retention: 'persistent' }),
    ],
    resolveCredential: () => 'k',
    protocol: protocol2,
  });
  t.after(() => srv2.close());
  const s2 = await srv2.createSession({ profileId: 'root' });
  const m2 = s2.conversations.get('main')!;
  const c2 = await s2.conversations.create({ conversationId: 'child-2', parentId: 'main', profileId: 'worker' });
  await m2.submit('main-active-2');
  await c2.submit('child-active-2');
  await Promise.all([main2Started.promise, child2Started.promise]);
  await m2.submit('main-should-reclaim');
  await c2.submit('child-should-reclaim');
  await m2.cancel({ cascadeChildren: true, reclaimQueuedInputs: true });
  await s2.whenIdle();
  assert.equal(controlSeen.includes('main-should-reclaim'), false);
  assert.equal(controlSeen.includes('child-should-reclaim'), false);
  assert.equal(m2.turns().length, 1);
  assert.equal(c2.turns().length, 1);
});

// ============================================================================
// Item #3: Block `Interaction.resolve` under persisted `subtree-close:*` BEFORE `recover()`
// ============================================================================

test('Review #3: Interaction.resolve rejects with 409 conversation-closed under persisted subtree-close:* before recover() while preserving exact replay of already-resolved interactions', async t => {
  const dirSrc = tempDataDir(t, 'solaris-r3-src-');
  const dirCrash = tempDataDir(t, 'solaris-r3-crash-');

  const makeProfiles = (): ProfileDefinition[] => [
    makeProfile({
      id: 'root',
      retention: 'persistent',
      delegation: { allowedProfiles: ['parent', 'worker'], maxDepth: 3, maxOpenChildren: 10 },
    }),
    makeProfile({
      id: 'parent',
      retention: 'persistent',
      delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 64 },
    }),
    makeProfile({
      id: 'worker',
      retention: 'persistent',
      humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 },
    }),
  ];

  const protocol = new MockProtocol((req) => {
    const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
    const hasToolReceipt = req.payload.messages.some(m => m.role === 'tool');
    if (lastUser === 'trigger-ask' && !hasToolReceipt) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'ask_c39', name: 'ask_user', arguments: JSON.stringify({ question: 'Confirm deploy?' }) }],
      };
    }
    return { text: 'done', stop: 'stop' };
  });

  const srvSrc = await createAgentServer({
    dataDir: dirSrc,
    providers: [DEFAULT_PROVIDER],
    profiles: makeProfiles(),
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => srvSrc.close());

  const session = await srvSrc.createSession({ sessionId: 's-r3', profileId: 'root' });
  const bigParent = await session.conversations.create({
    conversationId: 'big-parent',
    parentId: 'main',
    profileId: 'parent',
    metadata: { blob: 'P'.repeat(15_000) },
  });
  for (let i = 0; i < 40; i += 1) {
    await session.conversations.create({
      conversationId: `child-${i}`,
      parentId: bigParent.id,
      profileId: 'worker',
      metadata: { blob: 'C'.repeat(15_000), idx: i },
    });
  }

  // Trigger a real durable `ask_user` interaction on `child-39`.
  const child39 = session.conversations.get('child-39')!;
  await child39.submit('trigger-ask');
  let askId = '';
  for (let i = 0; i < 200; i += 1) {
    const pending = session.interactions.listPending({ conversationId: 'child-39', kind: 'ask_user' });
    if (pending.length === 1) {
      askId = pending[0]!.interactionId;
      break;
    }
    await new Promise(r => setTimeout(r, 10));
  }
  assert.ok(askId.length > 0, 'child-39 must have a pending ask_user interaction');

  // Execute real multi-chunk `terminate('big-parent')`.
  const srcJournalPath = getSessionJournalForInternal(session).path;
  await session.conversations.terminate('big-parent');
  await session.close();

  // Slice journal right after Batch 1 (`subtree-close:big-parent` with `status: 'closing'`, `child-39` still open & `askId` still pending!).
  const allLines = readFileSync(srcJournalPath, 'utf8').split('\n').filter(Boolean);
  const batch1Idx = allLines.findIndex(
    line => line.includes(`"id":"${subtreeCloseKey('big-parent')}"`) && line.includes('"status":"closing"'),
  );
  assert.ok(batch1Idx >= 0 && batch1Idx < allLines.length - 1, 'expected multi-chunk terminate with Batch 1 before completion');

  const crashSessionDir = join(dirCrash, 'sessions', 's-r3');
  mkdirSync(crashSessionDir, { recursive: true });
  writeFileSync(join(crashSessionDir, 'journal.jsonl'), `${allLines.slice(0, batch1Idx + 1).join('\n')}\n`, 'utf8');

  const srvCrash = await createAgentServer({
    dataDir: dirCrash,
    providers: [DEFAULT_PROVIDER],
    profiles: makeProfiles(),
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => srvCrash.close());

  const sCrash = await srvCrash.openSession('s-r3');
  assert.equal(sCrash.conversations.get('big-parent')!.record().lifecycle, 'closed');
  assert.notEqual(sCrash.conversations.get('child-39')!.record().lifecycle, 'closed');
  assert.equal(sCrash.interactions.get(askId)?.status, 'pending');

  // BEFORE recover(): resolving pending interaction under persisted `subtree-close:*` MUST fail with 409 conversation-closed!
  await assert.rejects(
    sCrash.interactions.resolve(askId, { answer: 'should-not-slip-in' }),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'conversation-closed'
      && err.status === 409
      && err.details?.conversationId === 'child-39'
      && err.details?.interactionId === askId,
  );
  assert.equal(sCrash.interactions.get(askId)?.status, 'pending', 'rejected resolve MUST leave interaction uncommitted');

  // After recover(): child-39 is closed, askId is cancelled, and resolve reports 409 interaction-already-settled.
  await sCrash.recover();
  assert.equal(sCrash.conversations.get('child-39')!.record().lifecycle, 'closed');
  assert.equal(sCrash.interactions.get(askId)?.status, 'cancelled');
  await assert.rejects(
    sCrash.interactions.resolve(askId, { answer: 'too-late' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'interaction-already-settled' && err.status === 409,
  );

  // Verify exact replay of an ALREADY-resolved interaction on a now-closed conversation still succeeds cleanly.
  const childReplay = await sCrash.conversations.create({
    conversationId: 'child-replay',
    parentId: 'main',
    profileId: 'worker',
  });
  await childReplay.submit('trigger-ask');
  let replayAskId = '';
  for (let i = 0; i < 200; i += 1) {
    const pending = sCrash.interactions.listPending({ conversationId: 'child-replay', kind: 'ask_user' });
    if (pending.length === 1) {
      replayAskId = pending[0]!.interactionId;
      break;
    }
    await new Promise(r => setTimeout(r, 10));
  }
  assert.ok(replayAskId.length > 0);
  const resolved = await sCrash.interactions.resolve(replayAskId, { answer: 'yes-once' });
  assert.equal(resolved.status, 'resolved');
  await childReplay.whenIdle();
  await childReplay.terminate();
  const replayed = await sCrash.interactions.resolve(replayAskId, { answer: 'yes-once' });
  assert.equal(replayed.status, 'resolved');
  assert.deepEqual(replayed.resolution, resolved.resolution);
});

// ============================================================================
// Item #4: Read Facade Mutation Isolation (`rawMessages`, `activeCompactionView`, `messages`, `context`)
// ============================================================================

test('Review #4: mutating rawMessages(), messages().toolCalls, activeCompactionView(), and context() NEVER corrupts live journal cache or next-turn prompts', async t => {
  const dataDir = tempDataDir(t, 'solaris-r4-isolation-');

  const capturedUserContents: string[][] = [];
  let turnPhase = 0;
  const protocol = new MockProtocol((req) => {
    if (req.payload.responseFormat?.name === 'compaction') {
      const prompt = req.payload.messages.at(-1)?.content ?? '';
      const units = [...prompt.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
      return {
        text: JSON.stringify({
          spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: 'Original compact summary.', preservedRefs: null }],
        }),
        stop: 'stop',
      };
    }
    capturedUserContents.push(req.payload.messages.filter(m => m.role === 'user').map(m => m.content));
    turnPhase += 1;
    if (turnPhase === 1) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'tc_1', name: 'ping', arguments: '{"k":"v"}' }],
      };
    }
    return { text: 'ok', stop: 'stop' };
  });

  const pingTool = defineTool({
    name: 'ping',
    description: 'Ping.',
    parameters: { type: 'object', properties: { k: { type: 'string' } } },
    execute: () => ({ pong: true }),
  });

  const server = await createAgentServer({
    dataDir,
    providers: [DEFAULT_PROVIDER],
    profiles: [makeProfile({ id: 'root', tools: ['ping'] })],
    registeredTools: [pingTool],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 's-r4', profileId: 'root' });
  const main = session.conversations.get('main')!;

  // Turn 1 with user message 'first' + tool call.
  await main.submit('first ' + 'X'.repeat(300));
  await main.whenIdle();

  // Mutate returned `rawMessages()` objects in-place (including nested `toolCalls`).
  const rawBefore = main.rawMessages();
  const originalFirst = rawBefore[0]!.content;
  (rawBefore[0] as { content: string }).content = 'edited-without-commit';
  const rawAsst = rawBefore.find(m => m.role === 'assistant' && (m.toolCalls?.length ?? 0) > 0)!;
  (rawAsst.toolCalls![0] as { arguments: string }).arguments = '{"mutated":true}';

  // Mutate projected `messages()` & `messagesPage()` `toolCalls`.
  const page = main.messages();
  const viewAsst = page.items.find(m => m.role === 'assistant' && (m.toolCalls?.length ?? 0) > 0)!;
  (viewAsst.toolCalls![0] as { arguments: string }).arguments = '{"mutated-view":true}';

  // Mutate `context()` closedUnits.
  const ctxView = main.context();
  (ctxView.closedUnits[0]!.messages[0] as { content: string }).content = 'mutated-context-unit';

  // Run Turn 2 -> outbound payload MUST still contain original `'first ...'`, NEVER `'edited-without-commit'`!
  await main.submit('second');
  await main.whenIdle();
  const turn2Users = capturedUserContents.at(-1)!;
  assert.deepEqual(turn2Users, [originalFirst, 'second']);
  assert.equal(main.rawMessages()[0]!.content, originalFirst);
  assert.equal(
    main.rawMessages().find(m => m.role === 'assistant' && (m.toolCalls?.length ?? 0) > 0)!.toolCalls![0]!.arguments,
    '{"k":"v"}',
  );

  // Compact & mutate `activeCompactionView()` -> internal cache MUST stay unchanged!
  const compacted = await main.compact();
  assert.equal(compacted.compacted, true);
  const compView = main.activeCompactionView()!;
  assert.ok(compView !== null);
  assert.equal(compView.entries[0]!.action, 'compact');
  (compView.entries[0] as { summary: string }).summary = 'tampered-summary';
  const freshEntry = main.activeCompactionView()!.entries[0]!;
  assert.equal(freshEntry.action, 'compact');
  assert.equal(freshEntry.summary, 'Original compact summary.');

  // Cold reopen verifies journal matches live view identically.
  await session.close();
  const reopened = await server.openSession('s-r4');
  assert.equal(reopened.conversations.get('main')!.rawMessages()[0]!.content, originalFirst);
  const reopenedEntry = reopened.conversations.get('main')!.activeCompactionView()!.entries[0]!;
  assert.equal(reopenedEntry.action, 'compact');
  assert.equal(reopenedEntry.summary, 'Original compact summary.');
});

// ============================================================================
// Item #5: Clone Mutable Input `ProfileDefinition` & `ToolDefinition` at Assembly Boundary
// ============================================================================

test('Review #5: mutating input ProfileDefinition or ToolDefinition after createAgentServer / updateSurface never alters generation, modelDefaults(), profiles(), or new sessions', async t => {
  const dataDir = tempDataDir(t, 'solaris-r5-surface-');
  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'm0', contextTokens: 32768, maxOutputTokens: 2048 },
      { id: 'm1', contextTokens: 32768, maxOutputTokens: 2048 },
    ],
  };

  let execCount = 0;
  let settleCount = 0;
  const toolParams: { type: 'object'; properties: { svc: { type: string } }; required: string[] } = {
    type: 'object',
    properties: { svc: { type: 'string' } },
    required: ['svc'],
  };
  const mutableTool: ToolDefinition = defineTool<{ svc: string }>({
    name: 'check_svc',
    description: 'Check service.',
    parameters: toolParams,
    execute: async ({ svc }) => {
      execCount += 1;
      return { svc, ok: true };
    },
  });

  const mutableModels = { default: 'prov/m0', allowed: ['prov/m0', 'prov/m1'] };
  const mutableProfile: ProfileDefinition = defineProfile({
    id: 'ops',
    instructions: 'Check services.',
    models: mutableModels,
    tools: ['check_svc'],
    completion: {
      mode: 'open',
      onBeforeSettle: () => {
        settleCount += 1;
        return { action: 'settle' };
      },
    },
  });

  const seenToolParams: unknown[] = [];
  let callNum = 0;
  const protocol = new MockProtocol((req) => {
    callNum += 1;
    seenToolParams.push(req.payload.tools?.find(x => x.name === 'check_svc')?.parameters);
    if (callNum === 1) {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'c1', name: 'check_svc', arguments: '{"svc":"auth"}' }] };
    }
    return { text: 'all-good', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    providers: [provider],
    profiles: [mutableProfile],
    registeredTools: [mutableTool],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  // Mutate caller's original objects AFTER createAgentServer!
  mutableModels.default = 'prov/m1';
  mutableModels.allowed.splice(0, 1);
  toolParams.properties.svc.type = 'number';
  (mutableTool as { description: string }).description = 'TAMPERED';

  // Live catalog, profiles(), and new conversation binding MUST stay 100% unchanged!
  assert.equal(server.modelDefaults().profiles.ops!.defaultModel, 'prov/m0');
  assert.equal(server.profiles()[0]!.models.default, 'prov/m0');
  assert.deepEqual(server.profiles()[0]!.models.allowed, ['prov/m0', 'prov/m1']);
  assert.equal(server.listTools().find(x => x.name === 'check_svc')?.description, 'Check service.');

  const session = await server.createSession({ profileId: 'ops' });
  const main = session.conversations.get('main')!;
  assert.equal(main.record().activeBinding.model, 'prov/m0');

  // Execute a turn -> tool schema MUST still have `type: 'string'`, and callbacks (`execute` & `onBeforeSettle`) MUST work!
  await main.submit('check auth');
  await main.whenIdle();
  assert.equal(execCount, 1);
  assert.equal(settleCount, 1);
  assert.deepEqual(seenToolParams[0], {
    type: 'object',
    properties: { svc: { type: 'string' } },
    required: ['svc'],
  });

  // Same isolation guarantee through `updateSurface(...)` (profiles & dynamic toolGroups)!
  const dynParams = { type: 'object', properties: { q: { type: 'string' } } };
  const dynTool = defineTool({
    name: 'dyn_lookup',
    kind: 'mcp',
    description: 'Dynamic lookup.',
    parameters: dynParams,
    execute: () => ({ ok: true }),
  });
  const nextModels = { default: 'prov/m1', allowed: ['prov/m0', 'prov/m1'] };
  const nextProfile = defineProfile({
    id: 'ops',
    instructions: 'Check services v2.',
    models: nextModels,
    tools: ['check_svc'],
  });
  const upd = await server.updateSurface({
    profiles: [nextProfile],
    toolGroups: { 'mcp:ops': { tools: [dynTool] } },
  });
  assert.equal(upd.generation, 2);
  await upd.retired;

  // Mutate inputs AFTER updateSurface!
  nextModels.default = 'prov/m0';
  dynParams.properties.q.type = 'boolean';
  assert.equal(server.modelDefaults().profiles.ops!.defaultModel, 'prov/m1');
  assert.equal(server.profiles()[0]!.models.default, 'prov/m1');
  const session2 = await server.createSession({ profileId: 'ops' });
  assert.equal(session2.conversations.get('main')!.record().activeBinding.model, 'prov/m1');
});

// ============================================================================
// Item #6: Offloaded Image `artifactRef` Token Estimation & Non-Vision Parity
// ============================================================================

test('Review #6: identical 1024x1024 PNGs (inline <= 8 KiB vs offloaded > 8 KiB) produce identical pre-flight token estimates and reject identically on context-overflow', async t => {
  const inlinePng = makeSolidPng(1024, 1024, 0);
  const offloadedPng = makeSolidPng(1024, 1024, 12_000);
  assert.ok(inlinePng.length <= 8192, `expected inline PNG <= 8192 B, got ${inlinePng.length}`);
  assert.ok(offloadedPng.length > 8192, `expected offloaded PNG > 8192 B, got ${offloadedPng.length}`);

  const runWithBudget = async (png: Buffer, contextTokens: number, headroomTokens: number) => {
    const dir = tempDataDir(t, 'solaris-r6-img-');
    const provider: Provider = {
      id: 'vis',
      type: 'chat-completions',
      baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer', credentialRef: 'k' },
      models: [{
        id: 'vision',
        contextTokens,
        maxOutputTokens: 100,
        inputModalities: ['text', 'image'],
      }],
    };
    const captured: ModelRequest[] = [];
    const protocol = new MockProtocol((req) => {
      captured.push(req);
      return { text: 'saw image', stop: 'stop' };
    });
    const server = await createAgentServer({
      dataDir: dir,
      providers: [provider],
      profiles: [
        defineProfile({
          id: 'v',
          instructions: 'Inspect images.',
          models: { default: 'vis/vision' },
          context: { headroomTokens },
        }),
      ],
      resolveCredential: () => 'k',
      protocol,
    });
    t.after(() => server.close());
    const session = await server.createSession({ profileId: 'v' });
    const main = session.conversations.get('main')!;
    await main.submit([
      { type: 'text', text: 'describe this image' },
      { type: 'image', mediaType: 'image/png', data: png.toString('base64') },
    ]);
    await main.whenIdle();

    const journal = getSessionJournalForInternal(session);
    let frozenEst: number | undefined;
    for (const [k, v] of journal.records.entries()) {
      if (k.startsWith('request:') && typeof v === 'object' && v !== null && 'estimatedInputTokens' in v) {
        frozenEst = (v as { estimatedInputTokens: number }).estimatedInputTokens;
      }
    }
    const turn = main.turns()[0]!;
    return {
      frozenEst,
      turn,
      calls: protocol.calls,
      outboundEst: captured[0] === undefined ? undefined : estimateInputTokens(captured[0].payload, 'chat-completions'),
    };
  };

  // Large window: BOTH inline and offloaded PNGs MUST produce the EXACT same raw estimate (matching outbound)!
  const inlineLargeWin = await runWithBudget(inlinePng, 32_768, 1024);
  const offloadedLargeWin = await runWithBudget(offloadedPng, 32_768, 1024);
  assert.equal(inlineLargeWin.calls, 1);
  assert.equal(offloadedLargeWin.calls, 1);
  assert.equal(inlineLargeWin.frozenEst, inlineLargeWin.outboundEst, 'inline pre-flight estimate must match outbound');
  assert.equal(offloadedLargeWin.frozenEst, offloadedLargeWin.outboundEst, 'offloaded pre-flight estimate must match outbound');
  assert.equal(
    offloadedLargeWin.frozenEst,
    inlineLargeWin.frozenEst,
    `offloaded (${offloadedLargeWin.frozenEst}) and inline (${inlineLargeWin.frozenEst}) 1024x1024 PNG estimates MUST match with 0 discrepancy`,
  );
  assert.ok((offloadedLargeWin.frozenEst ?? 0) > 765, 'must include 765 visual tile tokens for 1024x1024');

  // Tight budget strictly below `inlineLargeWin.frozenEst` (and strictly above text-only `frozenEst - 765`):
  // BOTH inline AND offloaded MUST reject locally with `context-overflow` and ZERO model calls!
  const tightAvailableBudget = inlineLargeWin.frozenEst! - 50;
  assert.ok(tightAvailableBudget > inlineLargeWin.frozenEst! - 765);
  const tightContext = tightAvailableBudget + 100 + 100; // maxOutputTokens=100, headroomTokens=100
  const inlineTight = await runWithBudget(inlinePng, tightContext, 100);
  const offloadedTight = await runWithBudget(offloadedPng, tightContext, 100);

  assert.equal(inlineTight.calls, 0, 'inline image over budget must fail locally with 0 model calls');
  assert.equal(inlineTight.turn.status, 'failed');
  assert.equal(inlineTight.turn.code, 'context-overflow');

  assert.equal(offloadedTight.calls, 0, 'offloaded >8 KiB image over budget must ALSO fail locally with 0 model calls');
  assert.equal(offloadedTight.turn.status, 'failed');
  assert.equal(offloadedTight.turn.code, 'context-overflow');

  // Non-vision model (`!supportsImage`): offloaded image degrades to omitted-image placeholder (NO +765 visual tokens)!
  const dirTextOnly = tempDataDir(t, 'solaris-r6-text-only-');
  const dualProv: Provider = {
    id: 'dual',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'vision', contextTokens: 32_768, maxOutputTokens: 100, inputModalities: ['text', 'image'] },
      { id: 'text-only', contextTokens: 32_768, maxOutputTokens: 100, inputModalities: ['text'] },
    ],
  };
  const dualReqs: ModelRequest[] = [];
  const dualProto = new MockProtocol((req) => {
    dualReqs.push(req);
    return { text: 'ok', stop: 'stop' };
  });
  const srvDual = await createAgentServer({
    dataDir: dirTextOnly,
    providers: [dualProv],
    profiles: [
      defineProfile({
        id: 'dual',
        instructions: 'Inspect.',
        models: { default: 'dual/vision', allowed: ['dual/vision', 'dual/text-only'] },
      }),
    ],
    resolveCredential: () => 'k',
    protocol: dualProto,
  });
  t.after(() => srvDual.close());
  const sDual = await srvDual.createSession({ profileId: 'dual' });
  const mDual = sDual.conversations.get('main')!;
  await mDual.submit([
    { type: 'text', text: 'first with offloaded image' },
    { type: 'image', mediaType: 'image/png', data: offloadedPng.toString('base64') },
  ]);
  await mDual.whenIdle();
  await mDual.configure({ model: 'dual/text-only' });
  await mDual.submit('follow up on text-only model');
  await mDual.whenIdle();

  const textOnlyOutboundEst = estimateInputTokens(dualReqs[1]!.payload, 'chat-completions');
  const jDual = getSessionJournalForInternal(sDual);
  const turn2Req = [...jDual.records.entries()]
    .filter(([k]) => k.startsWith('request:'))
    .map(([, v]) => v as { model: string; estimatedInputTokens: number })
    .find(r => r.model === 'dual/text-only');
  assert.ok(turn2Req !== undefined);
  assert.equal(
    turn2Req.estimatedInputTokens,
    textOnlyOutboundEst,
    'text-only pre-flight estimate MUST match omitted-image placeholder wire payload (no phantom +765 visual tokens)',
  );
});

// ============================================================================
// Item #8: Include `responseFormat` Schema in Compaction Prefix Fit & Sideband Budget
// ============================================================================

test('Review #8: Anthropic compaction prefix fit counts responseFormat schema (0 LLM calls when schema pushes u_1 over budget) and sideband probe records schema-inclusive budget', async t => {
  const dataDir = tempDataDir(t, 'solaris-r8-compaction-');

  const anthReqs: ModelRequest[] = [];
  const protocol = new MockProtocol((req) => {
    anthReqs.push(req);
    if (req.payload.responseFormat?.name === 'compaction') {
      return { text: '{"spans":[]}', stop: 'stop' };
    }
    if (req.payload.responseFormat !== undefined) {
      return { text: JSON.stringify({ status: 'ok' }), stop: 'stop' };
    }
    return { text: 'Initial assistant reply ' + 'R'.repeat(120), stop: 'stop' };
  });

  // Step 1: Measure exact Anthropic payload token counts WITH & WITHOUT responseFormat on a 1-unit vs multi-unit conversation!
  const measureProv: Provider = {
    id: 'anth',
    type: 'anthropic-messages',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'x-api-key', credentialRef: 'k' },
    models: [
      { id: 'main', contextTokens: 64_000, maxOutputTokens: 1024 },
      { id: 'big-compact', contextTokens: 64_000, maxOutputTokens: 100 },
    ],
  };
  const srvMeasure = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-r8-measure-'),
    providers: [measureProv],
    profiles: [
      defineProfile({
        id: 'p',
        instructions: 'Be concise.',
        models: { default: 'anth/main', allowed: ['anth/main', 'anth/big-compact'] },
      }),
    ],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => srvMeasure.close());
  const sMeasure = await srvMeasure.createSession({ profileId: 'p' });
  const mMeasure = sMeasure.conversations.get('main')!;
  await mMeasure.submit('Summarize this short turn.');
  await mMeasure.whenIdle();
  const unitCount = mMeasure.context().closedUnits.length;
  assert.ok(unitCount >= 1);
  await mMeasure.compact({ model: 'anth/big-compact', maxOutputTokens: 100, toolsMode: 'disabled' });
  const capturedCompactPayload = anthReqs.find(r => r.payload.responseFormat?.name === 'compaction')!.payload;
  const { responseFormat: _rf, ...payloadWithoutSchema } = capturedCompactPayload;
  const tokensWithoutSchema = estimateInputTokens(payloadWithoutSchema, 'anthropic-messages');
  const tokensWithSchema = estimateInputTokens(capturedCompactPayload, 'anthropic-messages');
  assert.ok(
    tokensWithSchema > tokensWithoutSchema + 100,
    `Anthropic schema injection must materially increase estimate (${tokensWithoutSchema} -> ${tokensWithSchema})`,
  );

  // Step 2: Set tight compaction budget strictly below `tokensWithSchema` AND below even 1-unit WITH schema,
  // while STILL strictly above 1-unit WITHOUT schema (so missing schema would wrongly dispatch an LLM call!).
  // For `u_1` alone, schema adds the exact same ~244 tokens, so `tokensWithoutSchema + 10` is guaranteed > u_1 without schema
  // and < u_1 with schema (since `u_2` here is only ~50 tokens while schema is ~244 tokens).
  const tightBudget = tokensWithoutSchema + 10;
  const tightHeadroom = 100;
  const tightMaxOut = 100;
  const tightContextTokens = tightBudget + tightMaxOut + tightHeadroom;

  let tightCompactCalls = 0;
  let shrinkCompactPayload: ModelRequest | undefined;
  let probePayload: ModelRequest | undefined;
  const tightProto = new MockProtocol((req) => {
    if (req.payload.responseFormat?.name === 'compaction') {
      if (req.payload.model === 'tight-compact') {
        tightCompactCalls += 1;
      } else {
        shrinkCompactPayload = req;
      }
      return { text: '{"spans":[]}', stop: 'stop' };
    }
    if (req.payload.responseFormat?.name === 'probe') {
      probePayload = req;
      return { text: JSON.stringify({ ok: true }), stop: 'stop' };
    }
    return { text: 'Initial assistant reply ' + 'R'.repeat(120), stop: 'stop' };
  });

  const tightProv: Provider = {
    id: 'anth',
    type: 'anthropic-messages',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'x-api-key', credentialRef: 'k' },
    models: [
      { id: 'main', contextTokens: 64_000, maxOutputTokens: 1024 },
      { id: 'tight-compact', contextTokens: tightContextTokens, maxOutputTokens: tightMaxOut },
      {
        id: 'shrink-compact',
        // Budget between full-prefix-with-schema and single-unit-with-schema: must shorten prefix so dispatched payload fits!
        contextTokens: (tokensWithSchema - 10) + tightMaxOut + tightHeadroom,
        maxOutputTokens: tightMaxOut,
      },
    ],
  };

  const server = await createAgentServer({
    dataDir,
    providers: [tightProv],
    profiles: [
      defineProfile({
        id: 'p',
        instructions: 'Be concise.',
        models: { default: 'anth/main', allowed: ['anth/main', 'anth/tight-compact', 'anth/shrink-compact'] },
        context: { headroomTokens: tightHeadroom },
      }),
    ],
    resolveCredential: () => 'k',
    protocol: tightProto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'p' });
  const main = session.conversations.get('main')!;
  await main.submit('Summarize this short turn.');
  await main.whenIdle();

  const compactRes = await main.compact({
    model: 'anth/tight-compact',
    maxOutputTokens: tightMaxOut,
    toolsMode: 'disabled',
  });
  assert.equal(compactRes.compacted, false);
  assert.equal(compactRes.reason, 'compaction-input-too-large');
  assert.equal(tightCompactCalls, 0, 'compaction MUST make 0 LLM calls when responseFormat schema pushes u_1 over budget');

  // If multiple units exist, budget just under full-prefix-with-schema shortens prefix so outbound payload fits!
  if (unitCount >= 2) {
    await main.compact({
      model: 'anth/shrink-compact',
      maxOutputTokens: tightMaxOut,
      toolsMode: 'disabled',
    });
    assert.ok(shrinkCompactPayload !== undefined);
    const shrinkEst = estimateInputTokens(shrinkCompactPayload.payload, 'anthropic-messages');
    assert.ok(
      shrinkEst <= tokensWithSchema - 10,
      `shortened compaction payload (${shrinkEst}) MUST fit within shrink budget (${tokensWithSchema - 10}) including responseFormat`,
    );
  }

  // Verify sideband `probe` with `outputSchema` records `estimatedInputTokens` INCLUDING `responseFormat`!
  const probeRes = await main.probe({
    prompt: 'Return {"ok":true}',
    toolsMode: 'disabled',
    outputSchema: {
      type: 'object',
      properties: {
        ok: { type: 'boolean', description: 'A sufficiently detailed schema description to add noticeable tokens.' },
      },
      required: ['ok'],
      additionalProperties: false,
    },
  });
  assert.deepEqual(probeRes.output, { ok: true });
  assert.ok(probePayload !== undefined);
  const expectedProbeEst = estimateInputTokens(probePayload.payload, 'anthropic-messages');
  const journal = getSessionJournalForInternal(session);
  const frozenProbeReq = [...journal.records.entries()]
    .filter(([k]) => k.startsWith('request:'))
    .map(([, v]) => v as { purpose: string; estimatedInputTokens: number })
    .find(r => r.purpose === 'probe');
  assert.ok(frozenProbeReq !== undefined);
  assert.equal(frozenProbeReq.estimatedInputTokens, expectedProbeEst);
});

// ============================================================================
// Item #9: `Reparent` Rejects Subtrees Containing Any Closed Descendant
// ============================================================================

test('Review #9: reparent rejects subtrees containing any closed descendant (including same-parent no-op and deep closed descendants) with 409 invalid-reparent and zero mutation', async t => {
  const dataDir = tempDataDir(t, 'solaris-r9-reparent-closed-');
  const server = await createAgentServer({
    dataDir,
    providers: [DEFAULT_PROVIDER],
    profiles: [
      makeProfile({
        id: 'root',
        retention: 'persistent',
        delegation: { allowedProfiles: ['node'], maxDepth: 5, maxOpenChildren: 10 },
      }),
      makeProfile({
        id: 'node',
        retention: 'persistent',
        delegation: { allowedProfiles: ['node'], maxDepth: 4, maxOpenChildren: 10 },
      }),
    ],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'root' });
  const p = await session.conversations.create({ conversationId: 'P', parentId: 'main', profileId: 'node' });
  const q = await session.conversations.create({ conversationId: 'Q', parentId: 'main', profileId: 'node' });
  const c = await session.conversations.create({ conversationId: 'C', parentId: p.id, profileId: 'node' });
  const g = await session.conversations.create({ conversationId: 'G', parentId: c.id, profileId: 'node' });

  // Terminate leaf `G` (`main -> P -> C -> G(closed)`).
  await g.terminate();
  assert.equal(p.record().lifecycle, 'idle');
  assert.equal(c.record().lifecycle, 'idle');
  assert.equal(g.record().lifecycle, 'closed');

  const seqBefore = getSessionJournalForInternal(session).seq;

  // Reparenting open `P` to `Q` MUST fail with `409 invalid-reparent` (`reason: 'subtree-contains-closed'`).
  await assert.rejects(
    session.conversations.reparent(p.id, q.id),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'invalid-reparent'
      && err.status === 409
      && err.details?.conversationId === 'P'
      && err.details?.closedDescendantId === 'G'
      && err.details?.reason === 'subtree-contains-closed',
  );

  // Same-parent reparent (`P -> main`) MUST ALSO reject BEFORE no-op short-circuit!
  await assert.rejects(
    session.conversations.reparent(p.id, 'main'),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'invalid-reparent'
      && err.status === 409
      && err.details?.conversationId === 'P'
      && err.details?.closedDescendantId === 'G'
      && err.details?.reason === 'subtree-contains-closed',
  );

  // Zero state mutation!
  assert.equal(getSessionJournalForInternal(session).seq, seqBefore);
  assert.equal(p.record().parentId, 'main');
  assert.equal(p.record().depth, 1);
  assert.equal(c.record().depth, 2);
  assert.equal(g.record().depth, 3);
});

// ============================================================================
// Item #10: Chunked Resumable `subtree-reparent:<targetId>` Barrier (> 512 KiB)
//           + Batch-1 Crash Recovery Convergence
// ============================================================================

test('Review #10: wide open subtree reparent (75 x 15 KiB > 1.1 MiB) commits via chunked subtree-reparent:<targetId> barrier and converges cleanly after Batch-1 crash', async t => {
  const dirSrc = tempDataDir(t, 'solaris-r10-src-');
  const dirCrash = tempDataDir(t, 'solaris-r10-crash-');

  const makeProfiles = (): ProfileDefinition[] => [
    makeProfile({
      id: 'root',
      retention: 'persistent',
      delegation: { allowedProfiles: ['hub', 'leaf'], maxDepth: 6, maxOpenChildren: 100 },
    }),
    makeProfile({
      id: 'hub',
      retention: 'persistent',
      delegation: { allowedProfiles: ['hub', 'leaf'], maxDepth: 5, maxOpenChildren: 100 },
    }),
    makeProfile({
      id: 'leaf',
      retention: 'persistent',
      delegation: { allowedProfiles: ['leaf'], maxDepth: 2, maxOpenChildren: 10 },
    }),
  ];

  const srvSrc = await createAgentServer({
    dataDir: dirSrc,
    providers: [DEFAULT_PROVIDER],
    profiles: makeProfiles(),
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srvSrc.close());

  const session = await srvSrc.createSession({ sessionId: 's-r10', profileId: 'root' });
  const newParent = await session.conversations.create({
    conversationId: 'new-parent',
    parentId: 'main',
    profileId: 'hub',
  });
  const targetHub = await session.conversations.create({
    conversationId: 'wide-hub',
    parentId: 'main',
    profileId: 'hub',
    metadata: { pad: 'H'.repeat(15_000) },
  });
  for (let i = 0; i < 75; i += 1) {
    await session.conversations.create({
      conversationId: `c-${i}`,
      parentId: targetHub.id,
      profileId: 'leaf',
      metadata: { pad: 'M'.repeat(15_000), idx: i },
    });
  }
  const grandChild = await session.conversations.create({
    conversationId: 'gc-0',
    parentId: 'c-0',
    profileId: 'leaf',
    metadata: { pad: 'G'.repeat(15_000) },
  });

  // Verify depths BEFORE reparent: new-parent=1, wide-hub=1, c-0..c-74=2, gc-0=3.
  assert.equal(newParent.record().depth, 1);
  assert.equal(targetHub.record().depth, 1);
  assert.equal(session.conversations.get('c-74')!.record().depth, 2);
  assert.equal(grandChild.record().depth, 3);

  const srcJournal = getSessionJournalForInternal(session);
  const srcJournalPath = srcJournal.path;

  // Reparent 75 x 15 KiB + hub + grandchild (~1.16 MiB > 512 KiB & > 1 MiB single row limit!)
  await session.conversations.reparent(targetHub.id, newParent.id);

  // Verify live tree converged completely and atomically!
  assert.equal(targetHub.record().parentId, 'new-parent');
  assert.equal(targetHub.record().depth, 2);
  assert.equal(targetHub.record().remainingDepth, 4);
  for (let i = 0; i < 75; i += 1) {
    const rec = session.conversations.get(`c-${i}`)!.record();
    assert.equal(rec.depth, 3, `c-${i} depth must be 3`);
    assert.equal(rec.remainingDepth, 2, `c-${i} remainingDepth`);
  }
  assert.equal(grandChild.record().depth, 4);
  assert.equal(grandChild.record().remainingDepth, 1);
  assert.equal(pointReady(srcJournal.records), true);
  assert.equal(session.hasActiveWork(), false);

  await session.close();

  // Inspect raw JSONL lines: EVERY line <= MAX_RECORD_BYTES, Batch 1 sets `subtree-reparent:wide-hub`, Final Batch tombstones it (`null`)!
  const allLines = readFileSync(srcJournalPath, 'utf8').split('\n').filter(Boolean);
  for (const line of allLines) {
    assert.ok(Buffer.byteLength(`${line}\n`, 'utf8') <= MAX_RECORD_BYTES, 'every journal line MUST be <= 1 MiB');
  }
  const repKey = subtreeReparentKey('wide-hub');
  const batch1Idx = allLines.findIndex(
    line => line.includes(`"id":"${repKey}"`) && line.includes('"status":"reparenting"'),
  );
  const tombstoneIdx = allLines.findIndex(
    line => line.includes(`"id":"${repKey}"`) && line.includes(`"id":"${repKey}","value":null`),
  );
  assert.ok(batch1Idx >= 0, 'Batch 1 MUST commit subtree-reparent:wide-hub(status: reparenting)');
  assert.ok(tombstoneIdx > batch1Idx, 'Final Batch MUST tombstone subtree-reparent:wide-hub with null AFTER Batch 1');
  const batch1Row = JSON.parse(allLines[batch1Idx]!) as { changes: Array<{ id: string; value: unknown }> };
  assert.ok(
    batch1Row.changes.some(c => c.id === 'conversation:wide-hub' && (c.value as { parentId?: string }).parentId === 'new-parent'),
    'Batch 1 MUST atomically commit updated conversation:wide-hub alongside subtree-reparent intent',
  );

  // Simulate crash right after Batch 1!
  const crashSessionDir = join(dirCrash, 'sessions', 's-r10');
  mkdirSync(crashSessionDir, { recursive: true });
  writeFileSync(join(crashSessionDir, 'journal.jsonl'), `${allLines.slice(0, batch1Idx + 1).join('\n')}\n`, 'utf8');

  const srvCrash = await createAgentServer({
    dataDir: dirCrash,
    providers: [DEFAULT_PROVIDER],
    profiles: makeProfiles(),
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srvCrash.close());

  const sCrash = await srvCrash.openSession('s-r10');
  const crashJ = getSessionJournalForInternal(sCrash);

  // Before recover(): `wide-hub` already points to `new-parent` (depth 2), while `c-74` still has stale depth 2 and `gc-0` stale depth 3!
  assert.equal(sCrash.conversations.get('wide-hub')!.record().parentId, 'new-parent');
  assert.equal(sCrash.conversations.get('wide-hub')!.record().depth, 2);
  assert.equal(sCrash.conversations.get('c-74')!.record().depth, 2);
  assert.equal(sCrash.conversations.get('gc-0')!.record().depth, 3);

  // Active `subtree-reparent:wide-hub` MUST block safePoint / rewind / rebind / delete / head fork / nested reparent!
  assert.equal(pointReady(crashJ.records), false, 'active subtree-reparent:* MUST make pointReady() === false');
  assert.equal(sCrash.hasActiveWork(), true, 'active subtree-reparent:* MUST make hasActiveWork() === true');

  const startPoint = sCrash.safePoints()[0]!.pointId;
  await assert.rejects(
    sCrash.rewind(startPoint),
    (err: unknown) => err instanceof ServiceError && err.code === 'rewind-busy' && err.status === 409,
  );
  await assert.rejects(
    sCrash.rebind(),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-busy' && err.status === 409,
  );
  await assert.rejects(
    srvCrash.deleteSession('s-r10'),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-busy' && err.status === 409,
  );
  await assert.rejects(
    srvCrash.forkSession('s-r10'),
    (err: unknown) => err instanceof ServiceError && err.status === 409,
  );
  await assert.rejects(
    sCrash.conversations.reparent('wide-hub', 'main'),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'invalid-reparent'
      && err.status === 409
      && err.details?.reason === 'reparent-recovery-pending',
  );

  // Run `recover()` -> MUST converge ALL 75 children + grandchild in <= 512 KiB chunks and tombstone `subtree-reparent:wide-hub`!
  const report = await sCrash.recover();
  assert.ok(report.recoveredConversations.includes('c-0'));
  assert.ok(report.recoveredConversations.includes('c-74'));
  assert.ok(report.recoveredConversations.includes('gc-0'));
  assert.equal(sCrash.conversations.get('wide-hub')!.record().depth, 2);
  for (let i = 0; i < 75; i += 1) {
    assert.equal(sCrash.conversations.get(`c-${i}`)!.record().depth, 3, `recovered c-${i} depth must be 3`);
    assert.equal(sCrash.conversations.get(`c-${i}`)!.record().remainingDepth, 2);
  }
  assert.equal(sCrash.conversations.get('gc-0')!.record().depth, 4);
  assert.equal(sCrash.conversations.get('gc-0')!.record().remainingDepth, 1);
  assert.equal(crashJ.records.get(repKey), null, 'subtree-reparent:wide-hub MUST be tombstoned after recovery');
  assert.equal(pointReady(crashJ.records), true, 'pointReady MUST be true after recovery convergence');
  assert.equal(sCrash.hasActiveWork(), false, 'hasActiveWork MUST be false after recovery convergence');

  // Verify all recovery JSONL rows stayed within 1 MiB.
  for (const line of readFileSync(crashJ.path, 'utf8').split('\n').filter(Boolean)) {
    assert.ok(Buffer.byteLength(`${line}\n`, 'utf8') <= MAX_RECORD_BYTES);
  }

  // Close & warm-index reopen to verify derived index v7 round-trips tombstoned `subtree-reparent:*` cleanly!
  await sCrash.close();
  const sReopened = await srvCrash.openSession('s-r10');
  assert.equal(pointReady(getSessionJournalForInternal(sReopened).records), true);
  assert.equal(sReopened.hasActiveWork(), false);
  assert.equal(sReopened.conversations.get('c-74')!.record().depth, 3);
  assert.equal(sReopened.conversations.get('gc-0')!.record().depth, 4);
});
