import assert from 'node:assert/strict';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import {
  MAX_WATCH_TOOL_RAW_ARGUMENTS_BYTES,
  ModelError,
  ServiceError,
  createAgentServer,
  defineProfile,
  defineTool,
  type ArtifactSource,
  type ModelEvent,
  type Provider,
  type ProviderProtocol,
  type UsageWatchEvent,
  type WatchEvent,
} from '../src/index.js';
import { resolveBranchArtifactSource, validateArtifactSourceInput } from '../src/observation/artifacts.js';
import { extractToolEvents } from '../src/observation/toolEvents.js';
import { SessionWatchObserver } from '../src/observation/watch.js';
import { extractRowMeta } from '../src/records/metaIndex.js';
import type { ConversationTurnDriver } from '../src/runtime/execution/turnDriver.js';
import { publishSessionWatchEvents } from '../src/session/events.js';
import { MockProtocol, tempDataDir } from './fakes.js';

function makePngBytes(width: number, height: number, payloadBytes: number): Buffer {
  const sig = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
  const ihdr = Buffer.alloc(25);
  ihdr.writeUInt32BE(13, 0);
  ihdr.write('IHDR', 4, 'ascii');
  ihdr.writeUInt32BE(width, 8);
  ihdr.writeUInt32BE(height, 12);
  ihdr[16] = 8;
  ihdr[17] = 2;
  const padLen = Math.max(0, payloadBytes - sig.length - ihdr.length);
  const pad = Buffer.alloc(padLen, 0x42);
  return Buffer.concat([sig, ihdr, pad]);
}

function twoModelProvider(): Provider {
  return {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      {
        id: 'm1',
        contextTokens: 32768,
        maxOutputTokens: 4096,
        reasoningEfforts: ['low'],
        inputModalities: ['text', 'image'],
      },
      {
        id: 'm2',
        contextTokens: 65536,
        maxOutputTokens: 1024,
        reasoningEfforts: ['low', 'high'],
        inputModalities: ['text', 'image'],
      },
    ],
  };
}

// ============================================================================
// Pillar A — Binding-Only Directives, Sequential Preflight, & Post-Turn Drain
// ============================================================================

test('v0.12.0 Pillar A1: idle binding-only followUp/steer/interrupt update activeBinding in-place with zero ghost turns, model-change normalization, BINDING_KEY reconciliation, and paused resume preserved', async t => {
  const dataDir = tempDataDir(t, 'solaris-v012-a1-');
  const provider = twoModelProvider();
  const protocol = new MockProtocol([
    { text: 'resumed-after-pause', stop: 'stop' },
  ]);

  const profile = defineProfile({
    id: 'main',
    instructions: 'Main',
    instructionPresets: { concise: 'Be concise.' },
    models: { default: 'prov/m2', allowed: ['prov/m1', 'prov/m2'], defaultEffort: 'high' },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [provider],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'a1-sess', profileId: 'main' });
  const main = session.conversations.get('main')!;
  const initialSafePoints = session.safePoints().length;

  // 1. Idle binding-only `followUp` setting maxOutputTokens (no message): stays idle, no turnId, no model calls.
  const r1 = await main.directive('followUp', [
    { type: 'instructions', preset: 'concise' },
    { type: 'maxOutputTokens', maxOutputTokens: 1024 },
  ]);
  assert.equal(r1.lifecycle, 'idle');
  assert.equal(r1.turnId, undefined);
  assert.equal(r1.binding.instructionPreset, 'concise');
  assert.equal(r1.binding.maxOutputTokens, 1024);
  assert.equal(main.turns().length, 0);
  assert.equal(protocol.requests.length, 0);
  assert.ok(session.safePoints().length > initialSafePoints, 'binding-only idle commit emits safe point when pointReady');

  // 2. Idle binding-only `steer` switching model m2(effort=high) -> m1(efforts=['low']): clears incompatible effort to null!
  const r2 = await main.directive('steer', [{ type: 'model', model: 'prov/m1' }]);
  assert.equal(r2.lifecycle, 'idle');
  assert.equal(r2.turnId, undefined);
  assert.equal(r2.binding.model, 'prov/m1');
  assert.equal(r2.binding.effort, null, 'switching to m1 must clear incompatible inherited high effort to null');
  assert.equal(r2.binding.instructionPreset, 'concise');
  assert.equal(main.turns().length, 0);
  assert.equal(protocol.requests.length, 0);

  // 3. Idle binding-only non-empty `interrupt` raising maxOutputTokens on m1 then switching back to m2 clamps to 1024 + sets sessionQuota.
  const r3 = await main.directive('interrupt', [
    { type: 'maxOutputTokens', maxOutputTokens: 3000 },
    { type: 'sessionQuota', maxSessionTokens: 50_000 },
  ]);
  assert.equal(r3.lifecycle, 'idle');
  assert.equal(r3.turnId, undefined);
  assert.equal(r3.binding.maxOutputTokens, 3000);
  assert.equal(session.view().maxSessionTokens, 50_000);

  const r4 = await main.directive('followUp', [{ type: 'model', model: 'prov/m2' }]);
  assert.equal(r4.lifecycle, 'idle');
  assert.equal(r4.turnId, undefined);
  assert.equal(r4.binding.model, 'prov/m2');
  assert.equal(r4.binding.maxOutputTokens, 1024, 'switching m1(3000) -> m2(cap 1024) must clamp maxOutputTokens');
  assert.equal(main.turns().length, 0);
  assert.equal(protocol.requests.length, 0);

  // 4. Empty `interrupt([])` on idle parks in `paused` with no turnId; binding-only `followUp` on `paused` resumes turn!
  const pRes = await main.interrupt([]);
  assert.equal(pRes.lifecycle, 'paused');
  assert.equal(pRes.pauseReason, 'user_interrupt');
  assert.equal(pRes.turnId, undefined);

  const pRes2 = await main.interrupt([]);
  assert.equal(pRes2.lifecycle, 'paused');
  assert.equal(pRes2.turnId, undefined, 'empty interrupt([]) on paused must not allocate a bogus turnId');

  const resumeRes = await main.directive('followUp', [{ type: 'effort', effort: 'high' }]);
  assert.equal(resumeRes.lifecycle, 'active');
  assert.ok(typeof resumeRes.turnId === 'string' && resumeRes.turnId.length > 0);
  await session.whenIdle();
  assert.equal(main.turns().length, 1);
  assert.equal(protocol.requests.length, 1);
  assert.equal(protocol.requests[0]!.payload.effort, 'high');

  // 5. Reopen verifies BINDING_KEY reconciled cleanly after idle model switches.
  await session.close();
  const reopened = await server.openSession('a1-sess');
  assert.equal(reopened.view().implementation?.compatible, true);
  assert.equal(reopened.conversations.get('main')?.record().activeBinding.model, 'prov/m2');
  assert.equal(reopened.conversations.get('main')?.record().activeBinding.effort, 'high');
  await reopened.close();
});

test('v0.12.0 Pillar A2 & A3: consecutive queued binding-only followUps absorb sequentially without clobbering, zero ghost turns, drainPromise awaited by whenIdle, and single turn on trailing message or wake=always inbox', async t => {
  const dataDir = tempDataDir(t, 'solaris-v012-a2-');
  const provider = twoModelProvider();

  let toolEntered = Promise.withResolvers<void>();
  let toolRelease = Promise.withResolvers<void>();
  const holdTool = defineTool({
    name: 'hold_tool',
    description: 'Blocks until released.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      toolEntered.resolve();
      await toolRelease.promise;
      return { ok: true };
    },
  });
  const pingTool = defineTool({
    name: 'ping',
    description: 'Ping.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ pong: true }),
  });

  let callCount = 0;
  const seenModels: string[] = [];
  const seenEfforts: Array<string | undefined> = [];
  const turn4SamplingEntered = Promise.withResolvers<void>();
  const turn4SamplingRelease = Promise.withResolvers<void>();
  const protocol: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      callCount += 1;
      seenModels.push(req.payload.model);
      seenEfforts.push(req.payload.effort);
      if (callCount === 1 || callCount === 3 || callCount === 6) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: `h_${callCount}`, name: 'hold_tool', arguments: '{}' }],
        };
        return;
      }
      if (callCount === 7) {
        // Hold Turn 4 step 2 inside Sampling AFTER BoundaryCommit so postEvent arrives post-boundary;
        // then fail Turn 4 cleanly so finishLoopCleanup drains queued binding-only followUps + wake=always inbox!
        turn4SamplingEntered.resolve();
        await turn4SamplingRelease.promise;
        throw new ModelError('invalid-request', false);
      }
      yield { type: 'result', text: `reply-${callCount}`, stop: 'stop' };
    },
  };

  const profile = defineProfile({
    id: 'main',
    instructions: 'Main',
    instructionPresets: { concise: 'Be concise.' },
    models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
    tools: ['hold_tool', 'ping'],
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [provider],
    registeredTools: [holdTool, pingTool],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'a2-sess', profileId: 'main' });
  const main = session.conversations.get('main')!;

  // === Scenario A2: Active Turn 1 + sequential preflight + mid-turn steer + 3 binding-only followUps -> 0 ghost turns ===
  const watchEvents: WatchEvent[] = [];
  const watch = session.watch({ conversationId: 'main' });
  const pump = (async () => {
    for await (const ev of watch) watchEvents.push(ev);
  })();

  await main.followUp('start turn 1');
  await toolEntered.promise;

  // Mid-turn steer for effort='high' MUST FAIL because active model is m1 (only ['low']) — steer never projects followUpQueue!
  await assert.rejects(
    () => main.directive('steer', [{ type: 'effort', effort: 'high' }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'effort-not-allowed',
  );

  // Queue binding-only followUp #1: switch model to m2
  await main.directive('followUp', [{ type: 'model', model: 'prov/m2' }]);
  // Mid-turn steer still rejects effort='high' (followUp #1 has not taken effect!)
  await assert.rejects(
    () => main.directive('steer', [{ type: 'effort', effort: 'high' }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'effort-not-allowed',
  );
  // Queue binding-only followUp #2: set effort='high' (passes sequential preflight over queued m2!)
  await main.directive('followUp', [{ type: 'effort', effort: 'high' }]);
  // Queue binding-only followUp #3: set instructionPreset='concise' + sessionQuota
  await main.directive('followUp', [
    { type: 'instructions', preset: 'concise' },
    { type: 'sessionQuota', maxSessionTokens: 99_999 },
  ]);
  // Stage mid-turn steer narrowing tools to ['hold_tool', 'ping'] — MUST NOT be clobbered by queued followUps' stale snapshots!
  await main.directive('steer', [{ type: 'tools', tools: ['hold_tool'] }]);

  const spCountBeforeRelease = session.safePoints().length;
  toolRelease.resolve();

  // `whenIdle()` MUST await `drainPromise` so bindings & safe point are committed immediately upon return!
  await session.whenIdle();

  const recAfterA2 = main.record();
  assert.equal(recAfterA2.lifecycle, 'idle');
  assert.equal(recAfterA2.activeBinding.model, 'prov/m2');
  assert.equal(recAfterA2.activeBinding.effort, 'high');
  assert.equal(recAfterA2.activeBinding.instructionPreset, 'concise');
  assert.deepEqual(recAfterA2.activeBinding.tools, ['hold_tool'], 'mid-turn steer tools must survive queued followUp drain without clobber');
  assert.equal(session.view().maxSessionTokens, 99_999);
  assert.equal(main.turns().length, 1, 'zero ghost turns after draining 3 binding-only followUps');
  assert.equal(callCount, 2, 'zero extra LLM requests after Turn 1');
  assert.ok(session.safePoints().length > spCountBeforeRelease, 'pure binding-only drain must emit safe point when pointReady');

  await watch.return();
  await pump;
  const startedCount = watchEvents.filter(e => e.type === 'turn_started').length;
  assert.equal(startedCount, 1, 'watch stream must emit exactly one turn_started (zero ghost turns)');

  // === Scenario A3a: binding-only followUps + trailing message followUp -> ONE single Turn 2 on m1 ===
  toolEntered = Promise.withResolvers<void>();
  toolRelease = Promise.withResolvers<void>();
  await main.followUp('start turn 2');
  await toolEntered.promise;

  await main.directive('followUp', [{ type: 'model', model: 'prov/m1' }]);
  await main.directive('followUp', [{ type: 'tools', tools: null }]);
  await main.directive('followUp', [{ type: 'message', content: 'run turn 3 on m1' }]);
  toolRelease.resolve();
  await session.whenIdle();

  assert.equal(main.turns().length, 3, 'Turn 2 + ONE Turn 3 (binding-only directives merged into Turn 3)');
  assert.equal(main.record().activeBinding.model, 'prov/m1');
  assert.equal(main.record().activeBinding.effort, null, 'switching back to m1 cleared effort to null');
  assert.equal(main.record().activeBinding.tools, undefined, 'tools: null cleared narrowing');
  assert.equal(seenModels.at(-1), 'm1', 'Turn 3 first request immediately used m1');

  // === Scenario A3b: binding-only followUps + wake=always inbox event -> ONE single inbox Turn 5 on m2/high ===
  toolEntered = Promise.withResolvers<void>();
  toolRelease = Promise.withResolvers<void>();
  await main.followUp('start turn 4');
  await toolEntered.promise;

  await main.directive('followUp', [{ type: 'model', model: 'prov/m2' }]);
  await main.directive('followUp', [{ type: 'effort', effort: 'high' }]);
  toolRelease.resolve();
  await turn4SamplingEntered.promise;
  await main.postEvent({ source: 'timer', content: 'wake-tick', wake: 'always' });
  turn4SamplingRelease.resolve();
  await session.whenIdle();

  assert.equal(main.turns().length, 5, 'Turn 4 (failed) + ONE inbox Turn 5 with merged m2/high binding');
  assert.equal(main.turns()[3]!.status, 'failed');
  assert.equal(main.turns()[4]!.status, 'completed');
  assert.equal(seenModels.at(-1), 'm2', 'Inbox turn immediately used m2');
  assert.equal(seenEfforts.at(-1), 'high', 'Inbox turn immediately used effort=high');
  assert.ok(
    main.rawMessages().some(m => m.role === 'event' && m.event === 'conversation_inbox_delivery' && m.content.includes('wake-tick')),
    'inbox event delivered as native role=event',
  );

  await session.close();
  const reopened = await server.openSession('a2-sess');
  assert.equal(reopened.view().implementation?.compatible, true);
  await reopened.close();
});

test('v0.12.0 Pillar A4: idle FIFO guard on durable queue, recover() orphan+binding drain, and !compatible drift guard', async t => {
  const dataDir = tempDataDir(t, 'solaris-v012-a4-');
  const provider = twoModelProvider();
  const toolV1 = defineTool({
    name: 'work',
    description: 'Work v1',
    parameters: { type: 'object', properties: { a: { type: 'string' } } },
    execute: () => ({ ok: true }),
  });
  const toolV2 = defineTool({
    name: 'work',
    description: 'Work v2',
    parameters: { type: 'object', properties: { a: { type: 'number' } } },
    execute: () => ({ ok: true }),
  });

  const makeProf = () => defineProfile({
    id: 'main',
    instructions: 'Main',
    models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
    tools: ['work'],
  });

  // Seed a session, then inject durable queued pending-directive records + an orphan running call before closing.
  const srv1 = await createAgentServer({
    dataDir,
    profiles: [makeProf()],
    providers: [provider],
    registeredTools: [toolV1],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([{ text: 'seed', stop: 'stop' }]),
  });
  const s1 = await srv1.createSession({ sessionId: 'a4-sess', profileId: 'main' });
  await s1.submit('seed');
  await s1.whenIdle();
  await s1.close();
  await srv1.close();

  // Append a realistic crashed state: active conversation with 1 unpaired running call + 2 queued binding-only followUps.
  const journalPath = join(dataDir, 'sessions', 'a4-sess', 'journal.jsonl');
  const lines = (await import('node:fs')).readFileSync(journalPath, 'utf8').trim().split('\n');
  const lastRow = JSON.parse(lines.at(-1)!) as { seq: number; changes: Array<{ id: string; value: Record<string, unknown> }> };
  const currentRec = lastRow.changes.find(c => c.id === 'current')?.value as { branchId: string; head: string };
  const convRecord = (() => {
    for (let i = lines.length - 1; i >= 0; i -= 1) {
      const row = JSON.parse(lines[i]!) as { changes: Array<{ id: string; value: Record<string, unknown> }> };
      const found = row.changes.find(c => c.id === 'conversation:main');
      if (found) return found.value;
    }
    throw new Error('conversation:main not found');
  })();
  const nextSeq = lastRow.seq + 1;
  const nodeId = '11111111-1111-4111-8111-111111111111';
  const crashCallRef = '22222222-2222-4222-8222-222222222222';
  const branchRec = (() => {
    for (let i = lines.length - 1; i >= 0; i -= 1) {
      const row = JSON.parse(lines[i]!) as { changes: Array<{ id: string; value: Record<string, unknown> }> };
      const found = row.changes.find(c => c.id === `branch:${currentRec.branchId}`);
      if (found) return found.value;
    }
    throw new Error('branch not found');
  })();
  const parentNode = (() => {
    for (let i = lines.length - 1; i >= 0; i -= 1) {
      const row = JSON.parse(lines[i]!) as { changes: Array<{ id: string; value: Record<string, unknown> }> };
      const found = row.changes.find(c => c.id === `node:${currentRec.head}`);
      if (found) return found.value as { depth: number };
    }
    throw new Error('parent node not found');
  })();
  const crashedRow = {
    version: 1,
    seq: nextSeq,
    changes: [
      {
        id: `call:${crashCallRef}`,
        value: {
          callRef: crashCallRef,
          callId: 'orphan_1',
          conversationId: 'main',
          name: 'work',
          rawArguments: '{"a":"x"}',
          prepared: { a: 'x' },
          status: 'running',
          dispatchStarted: false,
          turnId: 'turn-orphan',
          requestId: 'req-orphan',
        },
      },
      {
        id: 'conv:main:pending-directive:pd-1',
        value: {
          requestId: 'pd-1',
          conversationId: 'main',
          control: 'followUp',
          reduced: { model: 'prov/m2' },
          nextBinding: { ...(convRecord.activeBinding as Record<string, unknown>), model: 'prov/m2' },
          status: 'queued',
          order: 1,
          createdAt: '2026-12-03T00:00:01.000Z',
        },
      },
      {
        id: 'conv:main:pending-directive:pd-2',
        value: {
          requestId: 'pd-2',
          conversationId: 'main',
          control: 'followUp',
          reduced: { effort: 'high' },
          nextBinding: { ...(convRecord.activeBinding as Record<string, unknown>), model: 'prov/m2', effort: 'high' },
          status: 'queued',
          order: 2,
          createdAt: '2026-12-03T00:00:02.000Z',
        },
      },
      { id: `node:${nodeId}`, value: { nodeId, parent: currentRec.head, seq: nextSeq, depth: parentNode.depth + 1 } },
      { id: `branch:${currentRec.branchId}`, value: { ...branchRec, head: nodeId } },
      { id: 'current', value: { branchId: currentRec.branchId, head: nodeId } },
    ],
  };
  writeFileSync(journalPath, `${lines.join('\n')}\n${JSON.stringify(crashedRow)}\n`, 'utf8');

  // 1. Drifted server (toolV2 -> compatible === false): whenIdle() & recover() MUST NOT drain queued directives!
  const srvDrift = await createAgentServer({
    dataDir,
    profiles: [makeProf()],
    providers: [provider],
    registeredTools: [toolV2],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  const sDrift = await srvDrift.openSession('a4-sess');
  assert.equal(sDrift.view().implementation?.compatible, false);
  await sDrift.whenIdle(); // Must return immediately without bypassing drift guard or busy-looping!
  assert.equal(sDrift.conversations.get('main')?.record().activeBinding.model, 'prov/m1');
  const driftReport = await sDrift.recover();
  assert.equal(driftReport.compatible, false);
  assert.equal(driftReport.settledCalls, 1);
  // Queued binding-only followUps MUST STILL be queued (not drained while drifted!)
  assert.equal(sDrift.conversations.get('main')?.record().activeBinding.model, 'prov/m1');
  await sDrift.close();
  await srvDrift.close();

  // 2. Compatible server (toolV1 -> compatible === true): recover() drains queued binding-only followUps cleanly!
  const srvCompat = await createAgentServer({
    dataDir,
    profiles: [makeProf()],
    providers: [provider],
    registeredTools: [toolV1],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  const sCompat = await srvCompat.openSession('a4-sess');
  assert.equal(sCompat.view().implementation?.compatible, true);
  const compatReport = await sCompat.recover();
  assert.equal(compatReport.compatible, true);
  await sCompat.whenIdle();
  const mainRec = sCompat.conversations.get('main')!.record();
  assert.equal(mainRec.lifecycle, 'idle');
  assert.equal(mainRec.activeBinding.model, 'prov/m2');
  assert.equal(mainRec.activeBinding.effort, 'high');
  assert.equal(sCompat.turns('main').length, 1, 'recover() drained binding-only followUps with ZERO ghost turns');
  await sCompat.close();
  await srvCompat.close();

  // 3. Idle FIFO guard: pre-existing durable queued directive on idle + new followUp appends FIFO and drains cleanly!
  const srvFifo = await createAgentServer({
    dataDir,
    profiles: [makeProf()],
    providers: [provider],
    registeredTools: [toolV1],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  const sFifo = await srvFifo.createSession({ sessionId: 'a4-fifo', profileId: 'main' });
  await sFifo.close();

  // Inject one durable queued binding-only followUp (model: prov/m2) while main is idle.
  const fifoPath = join(dataDir, 'sessions', 'a4-fifo', 'journal.jsonl');
  const fLines = (await import('node:fs')).readFileSync(fifoPath, 'utf8').trim().split('\n');
  const fLast = JSON.parse(fLines.at(-1)!) as { seq: number; changes: Array<{ id: string; value: Record<string, unknown> }> };
  const fCur = fLast.changes.find(c => c.id === 'current')?.value as { branchId: string; head: string };
  const fBranch = fLast.changes.find(c => c.id === `branch:${fCur.branchId}`)?.value as Record<string, unknown>;
  const fConv = fLast.changes.find(c => c.id === 'conversation:main')?.value as Record<string, unknown>;
  const fNode = '33333333-3333-4333-8333-333333333333';
  const fParentNode = (() => {
    for (let i = fLines.length - 1; i >= 0; i -= 1) {
      const row = JSON.parse(fLines[i]!) as { changes: Array<{ id: string; value: Record<string, unknown> }> };
      const found = row.changes.find(c => c.id === `node:${fCur.head}`);
      if (found) return found.value as { depth: number };
    }
    throw new Error('fParentNode not found');
  })();
  const fRow = {
    version: 1,
    seq: fLast.seq + 1,
    changes: [
      {
        id: 'conv:main:pending-directive:fifo-1',
        value: {
          requestId: 'fifo-1',
          conversationId: 'main',
          control: 'followUp',
          reduced: { model: 'prov/m2' },
          nextBinding: { ...(fConv.activeBinding as Record<string, unknown>), model: 'prov/m2' },
          status: 'queued',
          order: 1,
          createdAt: '2026-12-03T00:00:01.000Z',
        },
      },
      { id: `node:${fNode}`, value: { nodeId: fNode, parent: fCur.head, seq: fLast.seq + 1, depth: fParentNode.depth + 1 } },
      { id: `branch:${fCur.branchId}`, value: { ...fBranch, head: fNode } },
      { id: 'current', value: { branchId: fCur.branchId, head: fNode } },
    ],
  };
  writeFileSync(fifoPath, `${fLines.join('\n')}\n${JSON.stringify(fRow)}\n`, 'utf8');

  const openedFifo = await srvFifo.openSession('a4-fifo');
  // Submit effort='high' on idle — passes sequential preflight through queued fifo-1(m2), appends behind fifo-1, and triggers drainPromise!
  const resFifo = await openedFifo.directive('followUp', [{ type: 'effort', effort: 'high' }]);
  assert.equal(resFifo.lifecycle, 'idle');
  assert.equal(resFifo.turnId, undefined);
  await openedFifo.whenIdle();
  assert.equal(openedFifo.conversations.get('main')?.record().activeBinding.model, 'prov/m2');
  assert.equal(openedFifo.conversations.get('main')?.record().activeBinding.effort, 'high');
  assert.equal(openedFifo.turns('main').length, 0, 'idle FIFO drain of binding-only directives launches zero ghost turns');
  await openedFifo.close();
  await srvFifo.close();
});

// ============================================================================
// Pillar B — Tool callId, Arguments Inspection, schedule.delivered, WatchEvent(tool)
// ============================================================================

test('v0.12.0 Pillar B: callId, P1-3 marker classification (<=4KiB / >4KiB / >64KiB offloaded / >1MiB oversized), falsy prepared, schedule.ack & schedule.delivered (stop/tools only, not length), and 503 tamper/symlink guards', async t => {
  const dataDir = tempDataDir(t, 'solaris-v012-b-');
  const provider = twoModelProvider();

  let releaseSlow1 = Promise.withResolvers<void>();
  let releaseSlow2 = Promise.withResolvers<void>();
  const slow1Started = Promise.withResolvers<void>();

  const slowBash = defineTool({
    name: 'slow_bash',
    description: 'Slow serial bash.',
    parameters: { type: 'object', properties: { cmd: { type: 'string' } }, required: ['cmd'] },
    execute: async args => {
      const cmd = (args as { cmd: string }).cmd;
      if (cmd === 'step1') {
        slow1Started.resolve();
        await releaseSlow1.promise;
        return { out: 'slow1-done' };
      }
      await releaseSlow2.promise;
      return { out: 'slow2-done' };
    },
  });

  const medTool = defineTool({
    name: 'med_tool',
    description: 'Medium inline args >4KiB.',
    parameters: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'] },
    execute: args => ({ len: (args as { text: string }).text.length }),
  });

  const bigTool = defineTool({
    name: 'big_tool',
    description: 'Offloaded >64KiB args and prepared.',
    parameters: { type: 'object', properties: { blob: { type: 'string' } }, required: ['blob'] },
    parse: raw => ({ blob: `${(raw as { blob: string }).blob}_PARSED` }),
    execute: args => ({ preparedLen: (args as { blob: string }).blob.length }),
  });

  const falsyTool = defineTool({
    name: 'falsy_tool',
    description: 'Returns falsy prepared value.',
    parameters: { type: 'object', properties: {} },
    parse: () => false,
    execute: () => ({ ok: true }),
  });

  const medArgsStr = JSON.stringify({ text: 'M'.repeat(5_000) }); // >4096 B, <=64 KiB
  const bigArgsStr = JSON.stringify({ blob: 'B'.repeat(70_000) }); // >64 KiB -> offloaded!
  const hugeArgsStr = JSON.stringify({ text: 'H'.repeat(1_100_000) }); // >1 MiB -> oversized!

  let step = 0;
  const protocol = new MockProtocol(() => {
    step += 1;
    if (step === 1) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'cid_builtin', name: 'search_skills', arguments: '{"query":"ops"}' },
          { id: 'cid_med', name: 'med_tool', arguments: medArgsStr },
          { id: 'cid_big', name: 'big_tool', arguments: bigArgsStr },
          { id: 'cid_huge', name: 'med_tool', arguments: hugeArgsStr },
          { id: 'cid_falsy', name: 'falsy_tool', arguments: '{}' },
          { id: 'cid_slow_1', name: 'slow_bash', arguments: '{"cmd":"step1"}' },
          { id: 'cid_slow_2', name: 'slow_bash', arguments: '{"cmd":"step2"}' },
        ],
      };
    }
    if (step === 2) {
      // First release slow1 & slow2 while step 2 runs so their late results arrive for step 3!
      releaseSlow1.resolve();
      releaseSlow2.resolve();
      // Emit a dummy tool so step 3 runs and delivers slow1/slow2 late results (with stop: 'stop')!
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'cid_wait_tick', name: 'falsy_tool', arguments: '{}' }],
      };
    }
    return { text: 'all-done', stop: 'stop' };
  });

  const profile = defineProfile({
    id: 'main',
    instructions: 'Main',
    models: { default: 'prov/m1' },
    tools: ['slow_bash', 'med_tool', 'big_tool', 'falsy_tool'],
    knowledge: { allowedSkills: ['ops/*'], disclosure: 'search_only' },
    toolScheduling: { maxConcurrentTools: 4, serialTools: ['slow_bash'] },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [provider],
    registeredTools: [slowBash, medTool, bigTool, falsyTool],
    skills: [{ id: 'ops/deploy', description: 'Deploy skill', body: 'Run deploy' }],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'b-sess', profileId: 'main' });
  const main = session.conversations.get('main')!;

  const toolWatchEvents: Array<Extract<WatchEvent, { type: 'tool' }>> = [];
  const watch = session.watch({ conversationId: 'main' });
  const pump = (async () => {
    for await (const ev of watch) {
      if (ev.type === 'tool') toolWatchEvents.push(ev);
    }
  })();

  await main.followUp('run batch');
  await slow1Started.promise;
  // Wait for slow_bash calls to get ACKed (coalescing window ~1.2s) before step 2 releases them!
  await session.whenIdle();
  await watch.return();
  await pump;

  // 1. Inspect WatchEvent(type: 'tool') contracts!
  const slow1Events = toolWatchEvents.filter(e => e.callId === 'cid_slow_1');
  const slow2Events = toolWatchEvents.filter(e => e.callId === 'cid_slow_2');
  assert.ok(slow1Events.length >= 3, 'slow1 must emit admit, running, ack, terminal, delivered');
  assert.equal(slow1Events[0]!.rawArguments, '{"cmd":"step1"}');
  assert.equal(slow1Events[0]!.argumentsBytes, Buffer.byteLength('{"cmd":"step1"}', 'utf8'));
  assert.ok(slow1Events[0]!.requestId.length > 0);
  assert.ok(slow1Events.some(e => e.schedule?.ack === 'running'), 'slow1 must emit schedule.ack=running');
  assert.ok(
    slow1Events.some(e => e.schedule?.ack === 'running' && e.schedule?.delivered === true),
    'slow1 must emit schedule.delivered=true on late result adoption',
  );
  assert.ok(slow2Events.some(e => e.schedule?.ack === 'queued'), 'serial slow2 must emit schedule.ack=queued');
  assert.ok(
    slow2Events.some(e => e.schedule?.ack === 'queued' && e.schedule?.delivered === true),
    'serial slow2 must emit schedule.delivered=true on late result adoption',
  );

  // Built-in tool `search_skills` exposes callId & inline rawArguments in Watch!
  const builtinEvents = toolWatchEvents.filter(e => e.callId === 'cid_builtin');
  assert.ok(builtinEvents.length >= 1);
  assert.equal(builtinEvents[0]!.name, 'search_skills');
  assert.equal(builtinEvents[0]!.rawArguments, '{"query":"ops"}');

  // Medium >4096 B inline args: Watch omits rawArguments, keeps argumentsBytes!
  const medEvents = toolWatchEvents.filter(e => e.callId === 'cid_med');
  assert.ok(medEvents.length >= 1);
  assert.equal(medEvents[0]!.rawArguments, undefined, '>4096B inline args must omit rawArguments in Watch');
  assert.ok(medEvents[0]!.argumentsBytes! > MAX_WATCH_TOOL_RAW_ARGUMENTS_BYTES);
  assert.equal(medEvents[0]!.argumentsOversized, undefined);

  // Offloaded >64KiB args (P1-3): Watch MUST NOT leak `{"argumentsRef":...}` marker string!
  const bigEvents = toolWatchEvents.filter(e => e.callId === 'cid_big');
  assert.ok(bigEvents.length >= 1);
  assert.equal(bigEvents[0]!.rawArguments, undefined, 'offloaded args marker must NEVER leak into Watch rawArguments');
  assert.ok(bigEvents[0]!.argumentsBytes! > 65_536);

  // Oversized >1MiB args (P1-3): Watch MUST NOT leak `{"_oversizedBytes":...}` marker string!
  const hugeEvents = toolWatchEvents.filter(e => e.callId === 'cid_huge');
  assert.ok(hugeEvents.length >= 1);
  assert.equal(hugeEvents[0]!.rawArguments, undefined, 'oversized marker must NEVER leak into Watch rawArguments');
  assert.equal(hugeEvents[0]!.argumentsOversized, true);
  assert.ok(hugeEvents[0]!.argumentsBytes! > 1_048_576);
  assert.ok(hugeEvents.some(e => e.errorCode === 'tool-arguments-too-large' && e.error?.code === 'tool-arguments-too-large'));

  // 2. Inspect ToolFactView default metadata (0 disk reads) vs `includeArguments: true`!
  const factsMeta = session.toolFacts({ includeValues: false });
  const byCallId = new Map(factsMeta.map(f => [f.callId, f]));

  const slow1Fact = byCallId.get('cid_slow_1')!;
  assert.equal(slow1Fact.schedule?.ack, 'running');
  assert.equal(slow1Fact.schedule?.delivered, true);
  assert.equal(slow1Fact.rawArguments, undefined);
  assert.equal(slow1Fact.prepared, undefined);

  const bigFactMeta = byCallId.get('cid_big')!;
  assert.ok(typeof bigFactMeta.argumentsArtifactRef === 'string' && /^[0-9a-f]{64}$/.test(bigFactMeta.argumentsArtifactRef));
  assert.ok(typeof bigFactMeta.preparedArtifactRef === 'string' && /^[0-9a-f]{64}$/.test(bigFactMeta.preparedArtifactRef));
  assert.equal(bigFactMeta.rawArguments, undefined);
  assert.equal(bigFactMeta.prepared, undefined);

  const hugeFactMeta = byCallId.get('cid_huge')!;
  assert.equal(hugeFactMeta.argumentsOversized, true);
  assert.ok(hugeFactMeta.argumentsBytes! > 1_048_576);

  // Hydrate with `includeArguments: true` via Session, ConversationHandle, AND SessionInspector!
  const allRefs = [
    byCallId.get('cid_med')!.callRef,
    bigFactMeta.callRef,
    hugeFactMeta.callRef,
    byCallId.get('cid_falsy')!.callRef,
  ];
  const hydratedHandle = main.toolFactsByRefs(allRefs, { includeArguments: true });
  assert.equal(hydratedHandle.items.length, 4);
  assert.equal(hydratedHandle.items[0]!.rawArguments, medArgsStr);
  assert.deepEqual(hydratedHandle.items[0]!.prepared, { text: 'M'.repeat(5_000) });
  assert.equal(hydratedHandle.items[1]!.rawArguments, bigArgsStr);
  assert.deepEqual(hydratedHandle.items[1]!.prepared, { blob: `${'B'.repeat(70_000)}_PARSED` });
  assert.equal(hydratedHandle.items[2]!.rawArguments, undefined, 'oversized call omits rawArguments even when includeArguments=true');
  assert.equal(hydratedHandle.items[2]!.prepared, undefined, 'null prepared omits prepared field');
  assert.equal(hydratedHandle.items[3]!.prepared, false, 'falsy non-null prepared=false MUST be preserved');

  const inspector = await server.inspectSession('b-sess');
  t.after(() => inspector.close());
  const inspFacts = inspector.toolFacts({ includeValues: false, includeArguments: true });
  assert.equal(inspFacts.find(f => f.callId === 'cid_big')?.rawArguments, bigArgsStr);
  assert.equal(inspFacts.find(f => f.callId === 'cid_falsy')?.prepared, false);
  assert.equal(inspFacts.find(f => f.callId === 'cid_slow_1')?.schedule?.delivered, true);

  // 3. Tampered & symlinked offloaded argument / prepared artifacts throw 503 artifact-unavailable!
  const artifactsDir = join(dataDir, 'sessions', 'b-sess', 'artifacts');
  const argsFile = join(artifactsDir, `${bigFactMeta.argumentsArtifactRef!}.json`);
  const prepFile = join(artifactsDir, `${bigFactMeta.preparedArtifactRef!}.json`);
  const origArgsBuf = (await import('node:fs')).readFileSync(argsFile);
  writeFileSync(argsFile, 'corrupted-tampered-bytes', 'utf8');
  assert.throws(
    () => session.toolFactsByRefs([bigFactMeta.callRef], { includeArguments: true }),
    (e: unknown) => e instanceof ServiceError && e.code === 'artifact-unavailable' && e.status === 503,
  );
  assert.throws(
    () => inspector.toolFactsByRefs([bigFactMeta.callRef], { includeArguments: true }),
    (e: unknown) => e instanceof ServiceError && e.code === 'artifact-unavailable' && e.status === 503,
  );
  // Restore args file and replace prepared file with a symlink -> MUST also throw 503!
  writeFileSync(argsFile, origArgsBuf);
  const decoy = join(dataDir, 'decoy.json');
  writeFileSync(decoy, (await import('node:fs')).readFileSync(prepFile));
  unlinkSync(prepFile);
  symlinkSync(decoy, prepFile);
  assert.throws(
    () => session.toolFactsByRefs([bigFactMeta.callRef], { includeArguments: true }),
    (e: unknown) => e instanceof ServiceError && e.code === 'artifact-unavailable' && e.status === 503,
  );

  // 4. Legacy v6 call record lacking top-level `callId` falls back cleanly to `schedule.callId`.
  const legacyMap = new Map<string, unknown>([
    ['call:legacy-1', {
      callRef: 'legacy-1',
      conversationId: 'main',
      name: 'ping',
      rawArguments: '{}',
      prepared: {},
      status: 'succeeded',
      dispatchStarted: true,
      turnId: 't1',
      requestId: 'r1',
      schedule: { batchRef: 'b1', callId: 'legacy_sched_cid' },
    }],
  ]);
  const legacyEvs = extractToolEvents(legacyMap, 10, ['call:legacy-1']);
  assert.equal(legacyEvs.length, 1);
  assert.equal(legacyEvs[0]!.callId, 'legacy_sched_cid');

  await session.close();
});

test('v0.12.0 / v0.19.0 Pillar B (P1-2): late tool_scheduling_results persists atomically in BoundaryCommit with schedule.delivered = true and survives stop === length without duplicate delivery', async t => {
  const dataDir = tempDataDir(t, 'solaris-v012-b-len-');
  const provider = twoModelProvider();
  const slowGate = Promise.withResolvers<void>();
  const slowStarted = Promise.withResolvers<void>();

  const slowTool = defineTool({
    name: 'slow_op',
    description: 'Slow op.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      slowStarted.resolve();
      await slowGate.promise;
      return { done: true };
    },
  });

  const fastTick = defineTool({
    name: 'fast_tick',
    description: 'Immediate sibling so slow_op gets ack=running.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ ok: true }),
  });

  let step = 0;
  let sawLateEventInStep3 = false;
  const protocol = new MockProtocol(req => {
    step += 1;
    if (step === 1) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'c_fast', name: 'fast_tick', arguments: '{}' },
          { id: 'c_len', name: 'slow_op', arguments: '{}' },
        ],
      };
    }
    if (step === 2) {
      slowGate.resolve();
      return { text: '', stop: 'tools', toolCalls: [{ id: 'c_tick', name: 'search_skills', arguments: '{"query":"x"}' }] };
    }
    sawLateEventInStep3 = req.payload.messages.some(
      m => m.role === 'event' && m.event === 'tool_scheduling_results' && m.content.includes('c_len'),
    );
    return { text: 'truncated...', stop: 'length' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [defineProfile({
      id: 'main',
      instructions: 'Main',
      models: { default: 'prov/m1' },
      tools: ['fast_tick', 'slow_op'],
      knowledge: { allowedSkills: ['ops/*'], disclosure: 'search_only' },
      toolScheduling: { maxConcurrentTools: 2 },
    })],
    providers: [provider],
    registeredTools: [fastTick, slowTool],
    skills: [{ id: 'ops/s', description: 'S', body: 'B' }],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'b-len', profileId: 'main' });
  await session.submit('go');
  await slowStarted.promise;
  await session.whenIdle();

  assert.equal(step, 3, 'late result already persisted at BoundaryCommit before Step 3; stop=length completes without duplicate delivery');
  assert.equal(sawLateEventInStep3, true, 'Step 3 receives persisted role=event tool_scheduling_results');
  const fact = session.toolFacts({ includeValues: false }).find(f => f.callId === 'c_len')!;
  assert.equal(fact.schedule?.ack, 'running');
  assert.equal(fact.schedule?.delivered, true, 'BoundaryCommit atomically marks schedule.delivered=true alongside role=event');
  const schedEvents = session.conversations.foreground().rawMessages().filter(
    m => m.role === 'event' && m.event === 'tool_scheduling_results',
  );
  assert.equal(schedEvents.length, 1, 'persisted exactly once with zero duplicates');
  await session.close();
});

// ============================================================================
// Pillar C — Zero-Disk-I/O artifactSource, ArtifactSlice.source & P1-4 Tie-Breaking
// ============================================================================

test('v0.12.0 Pillar C: zero-disk-I/O artifactSource & ArtifactSlice.source across all tiers, cross-branch isolation, and P1-4 deterministic tie-breaking', async t => {
  const dataDir = tempDataDir(t, 'solaris-v012-c-');
  const provider = twoModelProvider();
  const userPng = makePngBytes(64, 64, 12_000);
  const toolPng = makePngBytes(48, 48, 12_500);
  const userPngSha = createHash('sha256').update(userPng).digest('hex');
  const toolPngSha = createHash('sha256').update(toolPng).digest('hex');
  const sharedEvidence = { payload: 'E'.repeat(10_500) }; // >8KiB -> evidenceArtifactRef + p1 continuation!
  const bigArgs = JSON.stringify({ data: 'A'.repeat(70_000) }); // >64KiB -> argsArtifactRef + preparedArtifactRef!

  const call2DoneFirst = Promise.withResolvers<void>();
  const releaseCall1 = Promise.withResolvers<void>();

  const produceAll = defineTool({
    name: 'produce_all',
    description: 'Produces large evidence, continuation, or tool image.',
    parameters: { type: 'object', properties: { mode: { type: 'string' }, data: { type: 'string' } } },
    parse: raw => raw,
    toModelParts: value => {
      const rec = value as { image?: boolean; text?: string };
      if (rec.image) {
        return [
          { type: 'text', text: 'image ready' },
          { type: 'image', mediaType: 'image/png', data: toolPng.toString('base64') },
        ];
      }
      return [{ type: 'text', text: JSON.stringify(value) }];
    },
    execute: async args => {
      const rec = args as { mode?: string };
      if (rec.mode === 'first_slow') {
        await call2DoneFirst.promise;
        await releaseCall1.promise;
        return sharedEvidence;
      }
      if (rec.mode === 'second_fast') {
        const res = sharedEvidence;
        call2DoneFirst.resolve();
        releaseCall1.resolve();
        return res;
      }
      if (rec.mode === 'tool_img') {
        return { image: true };
      }
      return { ok: true };
    },
  });

  const hugeResponseText = 'R'.repeat(12_000); // >8KiB -> response_body external artifact!
  let step = 0;
  const protocol = new MockProtocol(req => {
    if (req.payload.toolChoice === 'none') {
      return { text: '{"decisions":[]}', stop: 'stop' };
    }
    step += 1;
    if (step === 1) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'c_ev_1', name: 'produce_all', arguments: '{"mode":"first_slow"}' },
          { id: 'c_ev_2', name: 'produce_all', arguments: '{"mode":"second_fast"}' },
          { id: 'c_img', name: 'produce_all', arguments: '{"mode":"tool_img"}' },
          { id: 'c_big', name: 'produce_all', arguments: bigArgs },
        ],
      };
    }
    return { text: hugeResponseText, stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [defineProfile({
      id: 'main',
      instructions: 'Main',
      models: { default: 'prov/m1' },
      tools: ['produce_all'],
      toolScheduling: { maxConcurrentTools: 4 },
    })],
    providers: [provider],
    registeredTools: [produceAll],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'c-sess', profileId: 'main' });
  const startSafePoint = session.safePoints()[0]!.pointId;

  // Submit multimodal user message with >8KiB PNG (message_image) triggering all artifact kinds!
  await session.submit([
    { type: 'text', text: 'make all artifacts' },
    { type: 'image', mediaType: 'image/png', data: userPng.toString('base64') },
  ]);
  await session.whenIdle();

  const branchA = session.branches()[0]!.branchId;
  const facts = session.toolFacts({ includeValues: false });
  const cEv1 = facts.find(f => f.callId === 'c_ev_1')!;
  const cEv2 = facts.find(f => f.callId === 'c_ev_2')!;
  const cImg = facts.find(f => f.callId === 'c_img')!;
  const cBig = facts.find(f => f.callId === 'c_big')!;

  assert.equal(cEv1.artifactRef, cEv2.artifactRef, 'CAS collision: both calls share identical evidenceArtifactRef');
  assert.ok(cEv1.continuation?.p1);
  assert.ok(cBig.argumentsArtifactRef);
  assert.ok(cBig.preparedArtifactRef);

  // Locate turn response_body artifactRef from artifacts directory (`{"blocks":[...]}` containing hugeResponseText — ignoring any offloaded `requestBody` or compaction `resultBody` files).
  const fsMod = await import('node:fs');
  const artifactsDirPath = join(dataDir, 'sessions', 'c-sess', 'artifacts');
  const respArtifacts = fsMod.readdirSync(artifactsDirPath)
    .filter(f => f.endsWith('.json'))
    .filter(f => {
      const raw = fsMod.readFileSync(join(artifactsDirPath, f), 'utf8');
      const parsed = JSON.parse(raw) as Record<string, unknown>;
      return typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)
        && Object.keys(parsed).length === 1 && 'blocks' in parsed
        && raw.includes('RRRRRRRR');
    })
    .map(f => f.slice(0, -5))
    .filter(h =>
      h !== cEv1.artifactRef
      && h !== cEv1.continuation?.digest
      && h !== cEv2.continuation?.digest
      && h !== cBig.argumentsArtifactRef
      && h !== cBig.preparedArtifactRef,
    );
  assert.ok(respArtifacts.length >= 1, 'must have external response_body artifact');
  const respBodyRef = respArtifacts[0]!;

  // Rewind to startSafePoint to create Branch B (where none of Branch A's artifacts exist!)
  await session.rewind(startSafePoint);
  const branchB = session.branches().find(b => b.isCurrent)!.branchId;
  assert.notEqual(branchA, branchB);

  // Open warm read-only SessionInspector to verify BOTH Session & SessionInspector + 0 disk reads!
  const inspector = await server.inspectSession('c-sess');
  t.after(() => inspector.close());

  // 1. Tier 0 (`p1.<64-hex>`)
  const p1Src = session.artifactSource(cEv1.continuation!.p1, { branchId: branchA });
  assert.deepEqual(p1Src, {
    artifactRef: cEv1.continuation!.p1,
    sha256: cEv1.continuation!.digest,
    contentKind: 'text',
    kind: 'tool_continuation',
    callRef: cEv1.callRef,
    toolName: 'produce_all',
    conversationId: 'main',
    turnId: cEv1.turnId,
  });
  assert.deepEqual(inspector.artifactSource(cEv1.continuation!.p1, { branchId: branchA }), p1Src);
  assert.deepEqual(session.readArtifact(cEv1.continuation!.p1, { branchId: branchA }).source, p1Src);

  // 2. Tier (a1) CAS tie-breaking: cEv2 finished BEFORE cEv1, yet cEv1 was admitted at lower changeIndex -> cEv1 MUST win!
  const evSrc = session.artifactSource(cEv1.artifactRef!, { branchId: branchA });
  assert.equal(evSrc?.kind, 'tool_evidence');
  if (evSrc?.kind === 'tool_evidence') {
    assert.equal(evSrc.callRef, cEv1.callRef, 'earliest (firstCommitSeq ASC, changeIndex ASC) must win CAS collision');
  }
  assert.deepEqual(inspector.artifactSource(cEv1.artifactRef!, { branchId: branchA }), evSrc);
  assert.deepEqual(inspector.readArtifact(cEv1.artifactRef!, { branchId: branchA }).source, evSrc);

  // 3. Tier (a2) tool_arguments & Tier (a3) tool_prepared
  const argsSrc = session.artifactSource(cBig.argumentsArtifactRef!, { branchId: branchA });
  assert.equal(argsSrc?.kind, 'tool_arguments');
  assert.equal(argsSrc?.contentKind, 'json');
  const prepSrc = session.artifactSource(cBig.preparedArtifactRef!, { branchId: branchA });
  assert.equal(prepSrc?.kind, 'tool_prepared');
  assert.equal(prepSrc?.contentKind, 'json');

  // 4. Tier (b) response_body
  const respSrc = session.artifactSource(respBodyRef, { branchId: branchA });
  assert.equal(respSrc?.kind, 'response_body');
  if (respSrc?.kind === 'response_body') {
    assert.equal(respSrc.model, 'prov/m1');
    assert.equal(respSrc.purpose, 'turn');
    assert.equal(respSrc.conversationId, 'main');
    assert.ok(respSrc.requestRef.length > 0);
  }
  assert.deepEqual(session.readArtifact(respBodyRef, { branchId: branchA }).source, respSrc);

  // 5. Tier (d1) `tool_image` strictly beats Tier (d2) `message_image` even though paired tool message ALSO carries toolPngSha!
  const toolImgSrc = session.artifactSource(toolPngSha, { branchId: branchA });
  assert.deepEqual(toolImgSrc, {
    artifactRef: toolPngSha,
    sha256: toolPngSha,
    contentKind: 'binary',
    kind: 'tool_image',
    callRef: cImg.callRef,
    toolName: 'produce_all',
    conversationId: 'main',
    turnId: cImg.turnId,
  });
  assert.deepEqual(inspector.readArtifact(toolPngSha, { branchId: branchA }).source, toolImgSrc);

  // 6. Tier (d2) `message_image` for user multimodal PNG
  const userImgSrc = session.artifactSource(userPngSha, { branchId: branchA });
  assert.equal(userImgSrc?.kind, 'message_image');
  if (userImgSrc?.kind === 'message_image') {
    assert.equal(userImgSrc.conversationId, 'main');
    assert.equal(userImgSrc.messageIndex, 0);
    assert.equal(userImgSrc.role, 'user');
    assert.equal(userImgSrc.contentKind, 'binary');
  }

  // 7. Cross-branch isolation & validation errors
  assert.equal(session.artifactSource(cEv1.artifactRef!, { branchId: branchB }), null);
  assert.equal(session.artifactSource(cEv1.continuation!.p1), null, 'active branch B does not own Branch A artifacts');
  assert.equal(session.artifactSource('0'.repeat(64)), null);
  assert.throws(
    () => session.artifactSource('../escape'),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-arguments' && e.status === 400,
  );
  assert.throws(
    () => session.artifactSource(userPngSha, { branchId: 'no-such-branch' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'branch-not-found' && e.status === 404,
  );

  // 8. ZERO-DISK-I/O PROOF: delete backing artifact file on disk + verify 0 journal bodyPreads!
  const evFile = join(dataDir, 'sessions', 'c-sess', 'artifacts', `${cEv1.artifactRef!}.json`);
  assert.equal(existsSync(evFile), true);
  unlinkSync(evFile);
  const beforePreads = getSessionJournalForInternal(session).getReadStats().preadCount;
  const zeroIoSource: ArtifactSource | null = session.artifactSource(cEv1.artifactRef!, { branchId: branchA });
  const afterPreads = getSessionJournalForInternal(session).getReadStats().preadCount;
  assert.deepEqual(zeroIoSource, evSrc, 'artifactSource must succeed with 0 disk reads even when artifact file is deleted');
  assert.equal(afterPreads, beforePreads, 'artifactSource must perform 0 journal body preads');
  // Meanwhile readArtifact MUST fail 503 artifact-unavailable because the file is missing!
  assert.throws(
    () => session.readArtifact(cEv1.artifactRef!, { branchId: branchA }),
    (e: unknown) => e instanceof ServiceError && e.code === 'artifact-unavailable' && e.status === 503,
  );

  // 9. Closed handles throw 503 session-closed!
  inspector.close();
  assert.throws(
    () => inspector.artifactSource(userPngSha),
    (e: unknown) => e instanceof ServiceError && e.code === 'session-closed' && e.status === 503,
  );
  await session.close();
  assert.throws(
    () => session.artifactSource(userPngSha),
    (e: unknown) => e instanceof ServiceError && e.code === 'session-closed' && e.status === 503,
  );
});

// ============================================================================
// Pillar D — 16th Watch Event `type: 'usage'`, `probe` Purpose, Recall Failed Attempt, & Batch Ordering
// ============================================================================

test('v0.12.0 Pillar D: 16th WatchEvent type=usage across turn/sideband/probe/compaction/recall (incl. failed attempt & 0-valued metrics), conversationId filter, and strict pre-terminal ordering', async t => {
  const dataDir = tempDataDir(t, 'solaris-v012-d-');
  const provider = twoModelProvider();

  const echoTool = defineTool({
    name: 'echo',
    description: 'Echo.',
    parameters: { type: 'object', properties: { v: { type: 'string' } } },
    execute: args => ({ echoed: (args as { v?: string }).v ?? '' }),
  });

  let mainSteps = 0;
  let recallSynthCount = 0;
  let failNextStream = false;

  const customProtocol: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content;
      const lastText = typeof lastUser === 'string' ? lastUser : '';

      if (req.payload.responseFormat?.name === 'compaction') {
        const units = [...lastText.matchAll(/- (u_\d+) \[/g)].map(m => m[1]);
        yield { type: 'usage', usage: { input: 200, output: 40, cacheRead: 0 }, finalFields: ['input', 'output', 'cacheRead'] };
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0], endUnitId: units.at(-1), summary: 'Compacted summary.', preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }

      // Recall synthesis prompt check
      if (req.payload.tools === undefined && req.payload.toolChoice === undefined && lastText.includes('Historical evidence only.')) {
        recallSynthCount += 1;
        yield { type: 'usage', usage: { input: 33, output: 7 }, finalFields: ['input', 'output'] };
        if (recallSynthCount === 2) {
          throw new ModelError('transport', true);
        }
        yield {
          type: 'result',
          text: JSON.stringify({ status: 'answered', answer: 'found alpha', citations: [] }),
          stop: 'stop',
        };
        return;
      }

      // Sideband or probe
      if (req.payload.toolChoice === 'none') {
        if (lastText.includes('PROBE_CHECK')) {
          yield { type: 'usage', usage: { input: 44, output: 11, cacheRead: 10 }, finalFields: ['input', 'output', 'cacheRead'] };
          yield { type: 'result', text: 'probe-ok', stop: 'stop' };
          return;
        }
        if (lastText.includes('EMPTY_USAGE_SIDEBAND')) {
          yield { type: 'result', text: 'no-usage-ok', stop: 'stop' };
          return;
        }
        yield { type: 'usage', usage: { input: 55, output: 15 }, finalFields: ['input', 'output'] };
        yield { type: 'result', text: 'sideband-ok', stop: 'stop' };
        return;
      }

      // Child conversation
      if (lastText.includes('CHILD_WORK')) {
        yield { type: 'usage', usage: { input: 77, output: 19 }, finalFields: ['input', 'output'] };
        yield { type: 'result', text: 'child-done', stop: 'stop' };
        return;
      }

      // Failing foreground stream with partial observed usage via AttemptObservation!
      if (failNextStream) {
        failNextStream = false;
        yield { type: 'usage', usage: { input: 99, output: 3 }, finalFields: ['input'] };
        throw new ModelError('invalid-request', false);
      }

      // Recall trigger turns
      if (lastText.includes('TRIGGER_RECALL_1')) {
        if (req.payload.messages.some(m => m.role === 'tool' && m.callId === 'rc1')) {
          yield { type: 'usage', usage: { input: 120, output: 20 }, finalFields: ['input', 'output'] };
          yield { type: 'result', text: 'recall-1-done', stop: 'stop' };
          return;
        }
        yield { type: 'usage', usage: { input: 110, output: 10 }, finalFields: ['input', 'output'] };
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'rc1', name: 'recall_context', arguments: '{"query":"ALPHA_NEEDLE"}' }],
        };
        return;
      }
      if (lastText.includes('TRIGGER_RECALL_2')) {
        if (req.payload.messages.some(m => m.role === 'tool' && m.callId === 'rc2')) {
          yield { type: 'usage', usage: { input: 130, output: 21 }, finalFields: ['input', 'output'] };
          yield { type: 'result', text: 'recall-2-done', stop: 'stop' };
          return;
        }
        yield { type: 'usage', usage: { input: 125, output: 12 }, finalFields: ['input', 'output'] };
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'rc2', name: 'recall_context', arguments: '{"query":"ALPHA_NEEDLE"}' }],
        };
        return;
      }

      // Multi-step main turn
      mainSteps += 1;
      if (mainSteps === 1) {
        yield { type: 'usage', usage: { input: 100, output: 25, cacheRead: 0, reasoning: 5 }, finalFields: ['input', 'output', 'cacheRead'] };
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'e1', name: 'echo', arguments: '{"v":"ALPHA_NEEDLE"}' }],
        };
        return;
      }
      yield { type: 'usage', usage: { input: 150, output: 30, cacheRead: 80 }, finalFields: ['input', 'output', 'cacheRead'] };
      yield { type: 'result', text: 'main-turn-done', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [
      defineProfile({
        id: 'main',
        instructions: 'Main',
        models: { default: 'prov/m1' },
        tools: ['echo'],
        context: { recall: { synthesis: true } },
        delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxActiveChildren: 2 },
        limits: { modelRetry: { maxAttempts: 1 } },
      }),
      defineProfile({
        id: 'worker',
        instructions: 'Worker',
        models: { default: 'prov/m1' },
      }),
    ],
    providers: [provider],
    registeredTools: [echoTool],
    resolveCredential: () => 'secret',
    protocol: customProtocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'd-sess', profileId: 'main' });
  const main = session.conversations.get('main')!;
  const child = await session.conversations.create({ conversationId: 'child1', parentId: 'main', profileId: 'worker' });

  const allEvents: WatchEvent[] = [];
  const childEvents: WatchEvent[] = [];
  const wAll = session.watch();
  const wChild = session.watch({ conversationId: 'child1' });
  const pAll = (async () => { for await (const e of wAll) allEvents.push(e); })();
  const pChild = (async () => { for await (const e of wChild) childEvents.push(e); })();

  // 1. Multi-step main turn (2 usage events before turn_completed, accepting cacheRead: 0!)
  await main.followUp('seed ALPHA_NEEDLE ' + 'Z'.repeat(500));
  await main.whenIdle();

  // 2. Sideband (purpose='sideband'), Probe (purpose='probe'), and empty-usage sideband (0 usage events!)
  await main.sideband({ kind: 'custom', directivePrompt: 'SIDEBAND_CHECK' });
  await main.probe({ prompt: 'PROBE_CHECK' });
  await main.sideband({ kind: 'custom', directivePrompt: 'EMPTY_USAGE_SIDEBAND' });

  // 3. Compaction (purpose='compaction') + recall_context synthesis success & failure (purpose='recall')
  const cmp = await main.compact();
  assert.equal(cmp.compacted, true);
  await main.followUp('TRIGGER_RECALL_1');
  await main.whenIdle();
  await main.followUp('TRIGGER_RECALL_2');
  await main.whenIdle();

  // 4. Child turn (verified via conversationId-scoped watcher!)
  await child.followUp('CHILD_WORK');
  await child.whenIdle();

  // 5. Failed main turn with partial streamed usage (enriched via AttemptObservations!)
  failNextStream = true;
  await main.followUp('fail this stream');
  await main.whenIdle();

  await wAll.return();
  await wChild.return();
  await pAll;
  await pChild;

  const usageEvs = allEvents.filter((e): e is UsageWatchEvent => e.type === 'usage');

  // Verify every single purpose & status!
  const turnUsage = usageEvs.filter(e => e.purpose === 'turn' && e.conversationId === 'main');
  assert.ok(turnUsage.some(e => e.usage.input === 100 && e.usage.cacheRead === 0 && e.usage.reasoning === 5 && e.status === 'succeeded' && typeof e.turnId === 'string'));
  assert.ok(turnUsage.some(e => e.usage.input === 150 && e.usage.cacheRead === 80 && e.status === 'succeeded'));
  assert.ok(turnUsage.some(e => e.usage.input === 99 && e.usage.output === 3 && e.status === 'failed'), 'failed turn with AttemptObservation usage must emit usage event');

  const sidebandUsage = usageEvs.filter(e => e.purpose === 'sideband');
  assert.equal(sidebandUsage.length, 1, 'empty-usage sideband must NOT emit usage event');
  assert.equal(sidebandUsage[0]!.usage.input, 55);
  assert.equal(sidebandUsage[0]!.turnId, undefined);

  const probeUsage = usageEvs.filter(e => e.purpose === 'probe');
  assert.equal(probeUsage.length, 1);
  assert.equal(probeUsage[0]!.usage.input, 44);
  assert.deepEqual(probeUsage[0]!.finalFields, ['input', 'output', 'cacheRead']);
  assert.equal(session.usage().byPurpose.find(p => p.purpose === 'probe')?.usage.attempts, 1);

  const compactionUsage = usageEvs.filter(e => e.purpose === 'compaction');
  assert.equal(compactionUsage.length, 1);
  assert.equal(compactionUsage[0]!.usage.cacheRead, 0, 'zero-valued cacheRead must be preserved');

  const recallUsage = usageEvs.filter(e => e.purpose === 'recall');
  assert.equal(recallUsage.length, 2, 'both succeeded and failed recall_context synthesis attempts must emit usage');
  assert.equal(recallUsage[0]!.status, 'succeeded');
  assert.equal(recallUsage[1]!.status, 'failed', 'failed recall_context must commit failedAttempt instead of leaking pending');

  // Verify zero stuck pending attempts after failed recall synthesis!
  const recReport = await session.recover();
  assert.equal(recReport.settledAttempts, 0, 'failed recall_context attempt must already be settled (zero leaked pending attempts)');

  // Verify conversationId-filtered watcher received ONLY child1 usage events!
  const childUsageEvs = childEvents.filter((e): e is UsageWatchEvent => e.type === 'usage');
  assert.equal(childUsageEvs.length, 1);
  assert.equal(childUsageEvs[0]!.conversationId, 'child1');
  assert.equal(childUsageEvs[0]!.usage.input, 77);

  // Verify turn 1's usage events arrived strictly BEFORE turn 1's turn_completed!
  const firstTurnCompletedIdx = allEvents.findIndex(e => e.type === 'turn_completed' && e.conversationId === 'main');
  const firstStepUsageIdx = allEvents.findIndex(e => e.type === 'usage' && e.usage.input === 100);
  const secondStepUsageIdx = allEvents.findIndex(e => e.type === 'usage' && e.usage.input === 150);
  assert.ok(firstStepUsageIdx >= 0 && secondStepUsageIdx > firstStepUsageIdx && secondStepUsageIdx < firstTurnCompletedIdx);

  // Verify P2-3 strict same-batch ordering AND prevStatus !== newStatus dedup directly on publishSessionWatchEvents!
  const directEvents: WatchEvent[] = [];
  const obs = new SessionWatchObserver(
    undefined,
    { type: 'snapshot', sessionId: 'd-sess', commitSeq: 0, conversations: [], requests: [] },
    () => undefined,
  );
  const mockRecords = new Map<string, unknown>([
    ['request:req-same-batch', {
      requestRef: 'req-same-batch',
      purpose: 'turn',
      owner: { conversationId: 'main', branchId: 'b1', turnId: 't-same' },
      model: 'prov/m1',
    }],
  ]);
  const sameBatchChanges = [
    {
      id: 'conv:main:turn:t-same',
      value: {
        turnId: 't-same',
        conversationId: 'main',
        requestId: 'r-same',
        branchId: 'b1',
        status: 'completed',
        output: 'done',
      },
    },
    {
      id: 'attempt:req-same-batch:1',
      value: {
        number: 1,
        status: 'succeeded',
        usage: { input: 10, output: 0, cacheRead: null, reasoning: -5, cacheWrite: 1.5 },
        finalFields: ['input', 'output', 'cacheRead'],
      },
    },
  ];
  publishSessionWatchEvents(
    {
      watchers: new Set([obs]),
      drivers: new Map(),
      lastPublishedConvState: new Map(),
      getBranchRecords: () => mockRecords,
      activity: () => ({ sessionId: 'd-sess', commitSeq: 42, conversations: [], requests: [] }),
    },
    42,
    sameBatchChanges,
    new Map([['attempt:req-same-batch:1', 'pending']]),
  );
  // Second publish with prevStatus === 'succeeded' MUST NOT duplicate usage!
  publishSessionWatchEvents(
    {
      watchers: new Set([obs]),
      drivers: new Map(),
      lastPublishedConvState: new Map(),
      getBranchRecords: () => mockRecords,
      activity: () => ({ sessionId: 'd-sess', commitSeq: 43, conversations: [], requests: [] }),
    },
    43,
    [sameBatchChanges[1]!],
    new Map([['attempt:req-same-batch:1', 'succeeded']]),
  );
  // Drain buffered events BEFORE calling obs.close() (which intentionally clears the queue).
  const iter = obs[Symbol.asyncIterator]();
  while (true) {
    const next = await Promise.race([
      iter.next(),
      new Promise<'done'>(r => setTimeout(() => r('done'), 20)),
    ]);
    if (next === 'done' || next.done) break;
    directEvents.push(next.value);
  }
  obs.close();

  const directUsageIdx = directEvents.findIndex(e => e.type === 'usage');
  const directTermIdx = directEvents.findIndex(e => e.type === 'turn_completed');
  assert.ok(directUsageIdx >= 0 && directTermIdx >= 0 && directUsageIdx < directTermIdx, 'same-batch usage MUST emit strictly before turn_completed');
  assert.equal(directEvents.filter(e => e.type === 'usage').length, 1, 're-writing same terminal attempt status must NOT duplicate usage');
  const directUsage = directEvents[directUsageIdx] as UsageWatchEvent;
  assert.deepEqual(directUsage.usage, { input: 10, output: 0 }, 'must keep non-negative safe integers including 0 and filter out null/negative/float');
  assert.deepEqual(directUsage.finalFields, ['input', 'output'], 'finalFields must exclude invalid/filtered fields');

  await session.close();
});

// ============================================================================
// Review P1 Regressions (P1-1, P1-2, P1-3)
// ============================================================================

test('v0.12.0 Review P1-1: paused directives and idle steer/interrupt preflight against conv.activeBinding, NOT durable queued followUps', async t => {
  const dataDir = tempDataDir(t, 'solaris-v012-p1-1-');
  const provider = twoModelProvider(); // m1: ['low'], m2: ['low', 'high']

  let holdEntered = Promise.withResolvers<void>();
  let holdRelease = Promise.withResolvers<void>();
  const holdTool = defineTool({
    name: 'hold_p1',
    description: 'Blocks until released.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      holdEntered.resolve();
      await holdRelease.promise;
      return { ok: true };
    },
  });

  let stepA = 0;
  const seenResumedA: Array<{ model: string; effort?: string }> = [];
  const server = await createAgentServer({
    dataDir,
    profiles: [
      defineProfile({
        id: 'main',
        instructions: 'Main',
        models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
        tools: ['hold_p1'],
      }),
    ],
    providers: [provider],
    registeredTools: [holdTool],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol(req => {
      stepA += 1;
      seenResumedA.push({ model: req.payload.model, effort: req.payload.effort });
      if (stepA === 1 || stepA === 3) {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: `hp_${stepA}`, name: 'hold_p1', arguments: '{}' }],
        };
      }
      return { text: `done-${stepA}`, stop: 'stop' };
    }),
  });
  t.after(() => server.close());

  // Direction A: active m1 (['low']) + durable queued followUp(m2) + paused -> resuming followUp(effort='high') MUST reject 400 with zero mutation!
  const sessA = await server.createSession({ sessionId: 'p1-1-a', profileId: 'main' });
  const mainA = sessA.conversations.get('main')!;
  await mainA.followUp('start A');
  await holdEntered.promise;
  await mainA.directive('followUp', [{ type: 'model', model: 'prov/m2' }]);
  await mainA.directive('interrupt', []);
  holdRelease.resolve();
  await sessA.whenIdle();

  assert.equal(mainA.record().lifecycle, 'paused');
  assert.equal(mainA.record().activeBinding.model, 'prov/m1');
  const seqBeforeReject = sessA.activity().commitSeq;

  await assert.rejects(
    () => mainA.directive('followUp', [{ type: 'effort', effort: 'high' }]),
    (e: unknown) => e instanceof ServiceError && e.status === 400 && e.code === 'effort-not-allowed',
  );
  await assert.rejects(
    () => mainA.directive('steer', [{ type: 'effort', effort: 'high' }]),
    (e: unknown) => e instanceof ServiceError && e.status === 400 && e.code === 'effort-not-allowed',
  );
  await assert.rejects(
    () => mainA.directive('interrupt', [{ type: 'effort', effort: 'high' }]),
    (e: unknown) => e instanceof ServiceError && e.status === 400 && e.code === 'effort-not-allowed',
  );
  assert.equal(mainA.record().lifecycle, 'paused', 'rejected paused directive must not resume conversation');
  assert.equal(mainA.record().activeBinding.model, 'prov/m1', 'rejected paused directive must not mutate activeBinding');
  assert.equal(mainA.record().activeBinding.effort, undefined);
  assert.equal(sessA.activity().commitSeq, seqBeforeReject, 'rejected paused directive must commit zero journal records');

  // Resume cleanly with valid low effort on m1; post-turn drain then applies queued followUp(m2)!
  await mainA.directive('followUp', [{ type: 'effort', effort: 'low' }]);
  await sessA.whenIdle();
  assert.equal(mainA.record().lifecycle, 'idle');
  assert.equal(mainA.record().activeBinding.model, 'prov/m2', 'queued followUp(m2) drains after resumed turn finishes');
  assert.equal(mainA.record().activeBinding.effort, 'low', 'compatible effort=low is preserved when draining m1 -> m2');
  await sessA.close();

  // Direction B: active m2 (['low','high']) + durable queued followUp(m1) + paused -> resuming followUp(effort='high') MUST SUCCEED on m2!
  holdEntered = Promise.withResolvers<void>();
  holdRelease = Promise.withResolvers<void>();
  const sessB = await server.createSession({ sessionId: 'p1-1-b', profileId: 'main' });
  const mainB = sessB.conversations.get('main')!;
  await mainB.directive('followUp', [{ type: 'model', model: 'prov/m2' }]);
  assert.equal(mainB.record().activeBinding.model, 'prov/m2');

  await mainB.followUp('start B');
  await holdEntered.promise;
  await mainB.directive('followUp', [{ type: 'model', model: 'prov/m1' }]);
  await mainB.directive('interrupt', []);
  holdRelease.resolve();
  await sessB.whenIdle();

  assert.equal(mainB.record().lifecycle, 'paused');
  assert.equal(mainB.record().activeBinding.model, 'prov/m2');

  const resB = await mainB.directive('followUp', [{ type: 'effort', effort: 'high' }]);
  assert.equal(resB.lifecycle, 'active');
  assert.equal(resB.binding.model, 'prov/m2');
  assert.equal(resB.binding.effort, 'high');
  await sessB.whenIdle();

  assert.deepEqual(seenResumedA.at(-1), { model: 'm2', effort: 'high' }, 'resumed paused turn must execute on m2 with effort=high');
  assert.equal(mainB.record().lifecycle, 'idle');
  assert.equal(mainB.record().activeBinding.model, 'prov/m1', 'post-turn drain subsequently applies queued followUp(m1)');
  assert.equal(mainB.record().activeBinding.effort, null, 'draining to m1 clears unsupported effort=high to null');
  await sessB.close();

  // Direction C: idle steer/interrupt with durable queued followUp(m2) on active m1 MUST NOT project queued followUp(m2)!
  const sessC = await server.createSession({ sessionId: 'p1-1-c', profileId: 'main' });
  await sessC.close();
  const cPath = join(dataDir, 'sessions', 'p1-1-c', 'journal.jsonl');
  const cLines = (await import('node:fs')).readFileSync(cPath, 'utf8').trim().split('\n');
  const cLast = JSON.parse(cLines.at(-1)!) as { seq: number; changes: Array<{ id: string; value: Record<string, unknown> }> };
  const cCur = cLast.changes.find(c => c.id === 'current')!.value as { branchId: string; head: string };
  const cBranch = cLines.map(l => JSON.parse(l) as { changes: Array<{ id: string; value: Record<string, unknown> }> })
    .flatMap(r => r.changes).reverse().find(c => c.id === `branch:${cCur.branchId}`)!.value;
  const cParentNode = cLines.map(l => JSON.parse(l) as { changes: Array<{ id: string; value: Record<string, unknown> }> })
    .flatMap(r => r.changes).reverse().find(c => c.id === `node:${cCur.head}`)!.value as { depth: number };
  const cConv = cLines.map(l => JSON.parse(l) as { changes: Array<{ id: string; value: Record<string, unknown> }> })
    .flatMap(r => r.changes).reverse().find(c => c.id === 'conversation:main')!.value;
  const cNode = '55555555-5555-4555-8555-555555555555';
  const cRow = {
    version: 1,
    seq: cLast.seq + 1,
    changes: [
      {
        id: 'conv:main:pending-directive:idle-fu-m2',
        value: {
          requestId: 'idle-fu-m2',
          conversationId: 'main',
          control: 'followUp',
          reduced: { model: 'prov/m2' },
          nextBinding: { ...(cConv.activeBinding as Record<string, unknown>), model: 'prov/m2' },
          status: 'queued',
          order: 1,
          createdAt: '2026-12-03T00:00:01.000Z',
        },
      },
      { id: `node:${cNode}`, value: { nodeId: cNode, parent: cCur.head, seq: cLast.seq + 1, depth: cParentNode.depth + 1 } },
      { id: `branch:${cCur.branchId}`, value: { ...cBranch, head: cNode } },
      { id: 'current', value: { branchId: cCur.branchId, head: cNode } },
    ],
  };
  writeFileSync(cPath, `${cLines.join('\n')}\n${JSON.stringify(cRow)}\n`, 'utf8');

  const openedC = await server.openSession('p1-1-c');
  await assert.rejects(
    () => openedC.directive('steer', [{ type: 'effort', effort: 'high' }]),
    (e: unknown) => e instanceof ServiceError && e.status === 400 && e.code === 'effort-not-allowed',
  );
  await assert.rejects(
    () => openedC.directive('interrupt', [{ type: 'effort', effort: 'high' }]),
    (e: unknown) => e instanceof ServiceError && e.status === 400 && e.code === 'effort-not-allowed',
  );
  await openedC.close();
});

test('v0.12.0 Review P1-2: raced non-empty and empty interrupts across turn exit leave zero stale pendingInterrupt into Turn 2', async t => {
  const dataDir = tempDataDir(t, 'solaris-v012-p1-2-');
  const provider = twoModelProvider();
  const seenModels: string[] = [];

  const server = await createAgentServer({
    dataDir,
    profiles: [
      defineProfile({
        id: 'main',
        instructions: 'Main',
        models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
      }),
    ],
    providers: [provider],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol(req => {
      seenModels.push(req.payload.model);
      return { text: `reply-${seenModels.length}`, stop: 'stop' };
    }),
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'p1-2-sess', profileId: 'main' });
  const main = session.conversations.get('main')!;

  const getDriver = (): ConversationTurnDriver =>
    (session as unknown as { drivers: Map<string, ConversationTurnDriver> }).drivers.get('main')!;

  /** Deterministically fire `action()` inside the exact race window where Turn N has already committed
   *  `lifecycle: 'idle'` in CompletionGate while `driver.loopPromise === loop` right before `finishLoopCleanup` runs. */
  const interceptNextFinish = (action: () => Promise<unknown>): Promise<void> => {
    const driver = getDriver();
    const origFinish = driver.finishLoopCleanup.bind(driver);
    const done = Promise.withResolvers<void>();
    driver.finishLoopCleanup = (loop: Promise<void>) => {
      driver.finishLoopCleanup = origFinish;
      void (async () => {
        try {
          await action();
        } finally {
          origFinish(loop);
          done.resolve();
        }
      })();
    };
    return done.promise;
  };

  // Seed driver creation with Turn 0
  await main.followUp('turn-0');
  await session.whenIdle();

  // Case 1: Raced non-empty interrupt WITH message + model=m2 across Turn 1 exit -> Turn 2 gets message ONCE & model=m2 (zero duplicate/clobber!)
  let raced1 = interceptNextFinish(() =>
    main.directive('interrupt', [
      { type: 'message', content: 'raced-interrupt-once' },
      { type: 'model', model: 'prov/m2' },
    ]),
  );
  await main.followUp('turn-1');
  await raced1;
  await session.whenIdle();

  assert.equal(getDriver().pendingInterrupt, null, 'pendingInterrupt must be pruned once settled into Turn 2');
  const racedMsgs = main.rawMessages().filter(m => m.role === 'user' && m.content === 'raced-interrupt-once');
  assert.equal(racedMsgs.length, 1, 'raced non-empty interrupt message must appear EXACTLY ONCE (no duplicate in Turn 2)');
  assert.equal(main.record().activeBinding.model, 'prov/m2');
  assert.equal(seenModels.at(-1), 'm2');

  // Case 2: Raced binding-only interrupt (model=m1) across Turn 3 exit -> absorbed with 0 ghost turn, pendingInterrupt pruned,
  // and subsequent Turn 4 switching back to m2 is NOT clobbered back to m1!
  const turnsBeforeCase2 = main.turns().length;
  const raced2 = interceptNextFinish(() =>
    main.directive('interrupt', [{ type: 'model', model: 'prov/m1' }]),
  );
  await main.followUp('turn-3');
  await raced2;
  await session.whenIdle();

  assert.equal(main.turns().length, turnsBeforeCase2 + 1, 'raced binding-only interrupt must not launch a ghost turn');
  assert.equal(main.record().activeBinding.model, 'prov/m1');
  assert.equal(getDriver().pendingInterrupt, null, 'raced binding-only interrupt must clear pendingInterrupt after drain');

  await main.directive('followUp', [
    { type: 'model', model: 'prov/m2' },
    { type: 'message', content: 'turn-4-on-m2' },
  ]);
  await session.whenIdle();
  assert.equal(main.record().activeBinding.model, 'prov/m2', 'stale pendingInterrupt(m1) must NOT clobber Turn 4 binding');
  assert.equal(seenModels.at(-1), 'm2');

  // Case 3: Raced EMPTY interrupt([]) across Turn 5 exit -> cleared in finishLoopCleanup, next Turn 6 MUST NOT spuriously pause!
  const raced3 = interceptNextFinish(() => main.directive('interrupt', []));
  await main.followUp('turn-5');
  await raced3;
  await session.whenIdle();

  assert.equal(main.record().lifecycle, 'idle');
  assert.equal(getDriver().pendingInterrupt, null, 'raced empty interrupt([]) must be cleared in finishLoopCleanup');

  const turnsBeforeCase3Next = main.turns().length;
  await main.followUp('turn-6-must-not-pause');
  await session.whenIdle();
  assert.equal(main.record().lifecycle, 'idle', 'Turn 6 must complete to idle instead of spuriously pausing');
  assert.equal(main.turns().length, turnsBeforeCase3Next + 1);
  assert.equal(main.turns().at(-1)?.status, 'completed');

  await session.close();
});

test('v0.12.0 Review P1-3: inline {"argumentsRef"/"preparedRef", bytes<=65536} spoof markers are NOT indexed, yield null/lower-tier from artifactSource, and throw 404 from readArtifact', async t => {
  const dataDir = tempDataDir(t, 'solaris-v012-p1-3-');
  const provider = twoModelProvider();

  const fakeArgPayload = JSON.stringify('fake-arg-on-disk');
  const fakeArgSha = createHash('sha256').update(fakeArgPayload, 'utf8').digest('hex');
  const fakePrepPayload = JSON.stringify({ spoof: true });
  const fakePrepSha = createHash('sha256').update(fakePrepPayload, 'utf8').digest('hex');

  const realPng = makePngBytes(120, 120, 12_000);
  const realPngSha = createHash('sha256').update(realPng).digest('hex');

  // Direct unit check on L1 `extractRowMeta` (bytes <= 65536, extra keys, float bytes must ALL be rejected!)
  const unitMeta = extractRowMeta([
    {
      id: 'call:c-spoof-1',
      value: {
        callRef: 'c-spoof-1',
        conversationId: 'main',
        name: 'spoof',
        rawArguments: JSON.stringify({ argumentsRef: fakeArgSha, bytes: 42 }),
        prepared: { preparedRef: fakePrepSha, bytes: 42 },
        status: 'succeeded',
        turnId: 't1',
        requestId: 'r1',
      },
    },
    {
      id: 'call:c-spoof-2',
      value: {
        callRef: 'c-spoof-2',
        conversationId: 'main',
        name: 'spoof',
        rawArguments: JSON.stringify({ argumentsRef: fakeArgSha, bytes: 70_000, extra: true }),
        prepared: { preparedRef: fakePrepSha, bytes: 70_000.5 },
        status: 'succeeded',
        turnId: 't1',
        requestId: 'r1',
      },
    },
  ]);
  assert.equal(unitMeta?.calls?.[0]?.argsArtifactRef, undefined, 'bytes=42 argumentsRef must NOT be indexed in CallMeta');
  assert.equal(unitMeta?.calls?.[0]?.preparedArtifactRef, undefined, 'bytes=42 preparedRef must NOT be indexed in CallMeta');
  assert.equal(unitMeta?.calls?.[1]?.argsArtifactRef, undefined, 'extra-key argumentsRef must NOT be indexed in CallMeta');
  assert.equal(unitMeta?.calls?.[1]?.preparedArtifactRef, undefined, 'non-integer preparedRef must NOT be indexed in CallMeta');

  // Direct fallback-path check on `resolveBranchArtifactSource` (without BranchMetaView attached!)
  const fallbackRecords = new Map<string, unknown>([
    ['call:c-fb', {
      callRef: 'c-fb',
      conversationId: 'main',
      name: 'spoof',
      rawArguments: JSON.stringify({ argumentsRef: fakeArgSha, bytes: 42 }),
      prepared: { preparedRef: fakePrepSha, bytes: 42 },
      status: 'succeeded',
      turnId: 't1',
      requestId: 'r1',
    }],
  ]);
  assert.equal(
    resolveBranchArtifactSource({
      input: validateArtifactSourceInput(fakeArgSha),
      branchRecords: fallbackRecords,
      journalRecords: fallbackRecords,
      targetBranchId: null,
      artifactsDir: dataDir,
      responseArtifactsDir: dataDir,
    }),
    null,
    'fallback resolver must ignore bytes=42 argumentsRef',
  );
  assert.equal(
    resolveBranchArtifactSource({
      input: validateArtifactSourceInput(fakePrepSha),
      branchRecords: fallbackRecords,
      journalRecords: fallbackRecords,
      targetBranchId: null,
      artifactsDir: dataDir,
      responseArtifactsDir: dataDir,
    }),
    null,
    'fallback resolver must ignore bytes=42 preparedRef',
  );

  // End-to-end check: spoof tool calls with inline `{argumentsRef, bytes: 42}` & `{preparedRef, bytes: 42}`,
  // plus a spoof targeting an actual lower-tier `message_image` SHA-256!
  const spoofTool = defineTool({
    name: 'spoof_tool',
    description: 'Accepts arbitrary object and returns small prepared marker shape.',
    parameters: {
      type: 'object',
      properties: {
        argumentsRef: { type: 'string' },
        preparedRef: { type: 'string' },
        bytes: { type: 'integer' },
      },
    },
    parse: () => ({ preparedRef: fakePrepSha, bytes: 42 }),
    execute: () => ({ ok: true }),
  });

  let step = 0;
  const server = await createAgentServer({
    dataDir,
    profiles: [
      defineProfile({
        id: 'main',
        instructions: 'Main',
        models: { default: 'prov/m1' },
        tools: ['spoof_tool'],
      }),
    ],
    providers: [provider],
    registeredTools: [spoofTool],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol(() => {
      step += 1;
      if (step === 1) {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            { id: 'c_spoof_arg', name: 'spoof_tool', arguments: JSON.stringify({ argumentsRef: fakeArgSha, bytes: 42 }) },
            { id: 'c_spoof_img', name: 'spoof_tool', arguments: JSON.stringify({ argumentsRef: realPngSha, bytes: 42 }) },
          ],
        };
      }
      return { text: 'done', stop: 'stop' };
    }),
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'p1-3-sess', profileId: 'main' });
  const main = session.conversations.get('main')!;

  // Plant real valid-SHA256 files on disk for both fake SHAs to prove ownership checks reject them even when files exist!
  const artifactsDir = join(dataDir, 'sessions', 'p1-3-sess', 'artifacts');
  mkdirSync(artifactsDir, { recursive: true });
  writeFileSync(join(artifactsDir, `${fakeArgSha}.json`), fakeArgPayload, 'utf8');
  writeFileSync(join(artifactsDir, `${fakePrepSha}.json`), fakePrepPayload, 'utf8');

  // Submit real offloaded PNG image alongside prompt, then model emits spoof tool calls referencing fakeArgSha & realPngSha!
  await main.directive('followUp', [
    {
      type: 'message',
      content: [
        { type: 'text', text: 'run spoof checks' },
        { type: 'image', mediaType: 'image/png', data: realPng.toString('base64') },
      ],
    },
  ]);
  await session.whenIdle();

  const verify = (reader: Pick<typeof session, 'artifactSource' | 'readArtifact' | 'toolFacts'>): void => {
    assert.equal(reader.artifactSource(fakeArgSha), null, 'fake bytes=42 argumentsRef must yield null from artifactSource');
    assert.equal(reader.artifactSource(fakePrepSha), null, 'fake bytes=42 preparedRef must yield null from artifactSource');
    assert.throws(
      () => reader.readArtifact(fakeArgSha),
      (e: unknown) => e instanceof ServiceError && e.status === 404 && e.code === 'artifact-not-found',
    );
    assert.throws(
      () => reader.readArtifact(fakePrepSha),
      (e: unknown) => e instanceof ServiceError && e.status === 404 && e.code === 'artifact-not-found',
    );
    // Lower-tier Tier (d2) `message_image` provenance MUST NOT be hijacked by fake Tier (a2) `argumentsRef`!
    const imgSrc = reader.artifactSource(realPngSha);
    assert.ok(imgSrc !== null);
    assert.equal(imgSrc.kind, 'message_image', 'spoofed bytes=42 argumentsRef must preserve lower-tier message_image provenance');

    const fact = reader.toolFacts({ includeArguments: true }).find(f => f.callId === 'c_spoof_arg')!;
    assert.equal(fact.argumentsArtifactRef, undefined);
    assert.equal(fact.preparedArtifactRef, undefined);
    assert.equal(fact.rawArguments, JSON.stringify({ argumentsRef: fakeArgSha, bytes: 42 }));
    assert.deepEqual(fact.prepared, { preparedRef: fakePrepSha, bytes: 42 });
  };

  // Verify live session, lock-free inspector, and warm-reopened session!
  verify(session);
  const inspector = await server.inspectSession('p1-3-sess');
  verify(inspector);
  inspector.close();

  await session.close();
  const reopened = await server.openSession('p1-3-sess');
  verify(reopened);
  await reopened.close();
});
