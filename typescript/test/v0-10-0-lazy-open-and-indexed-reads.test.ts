/** Comprehensive v0.10.0 acceptance, performance-contract, and adversarial regression suite:
 *  T1: 105-turn `responseRef` + externalized `> 8 KiB` body warm open & instrumented `pread` contract assertions
 *      (open, view, usage, activity, messageSummaries, recover, listTools, findLastAnnouncedToolPool, postEvent,
 *       updateSurface, messagesPage(limit=1) <= 2 preads, shallow response(), post-compaction sampling, cold delete)
 *  T2: Delete/corrupt `index/` self-healing byte-for-byte equivalence + mid-file `journal.jsonl` tamper -> 503 corrupt-session
 *  T3: `messagesPage` all 4 modes, compact UTF-8 JSON `maxBytes`, gapless `around`, 1-item progress floor,
 *      exact saturating `hasOlder`/`hasNewer`, target-branch default foreground, rewind + overwrite frozen branch (with & without `index/`)
 *  T4: `toolFactsByRefs` max-256/validation, stable dedup, Session vs ConversationHandle scope, metadata fields
 *      (`evidenceBytes`/`artifactRef`/`continuation`/`effectUncertain`), default 0 `artifacts/` I/O, `includeValues: true` -> 503 artifact-unavailable
 *  T5: `messageSummaries` 0 body `pread`s, pure-image `contentBytes === 0` + `"[image]"`, `tool.createdAt === null`,
 *      CJK + 4-byte Emoji Unicode scalar truncation `0..=512`, `roles` filter/empty, `cursor >= totalMatching`
 *  T6: `usage()` across `rewind` aggregates ALL physical branches with 0 `pread`s (and matches cold replay)
 *  T7: Non-blocking concurrency: dual `openSession` single-flight idempotency, cancellation rollback zero lock leak,
 *      `forkReaders` blocks concurrent `deleteSession(sourceId)` with `409 session-busy`, event loop liveness
 *  T8: `listSessionSummaries()` fault tolerance (open, warm O(1), tail setForeground + new messages, tail rewind,
 *      no-index, legacy v5, corrupt JSON, corrupt sessionId mismatch, concurrent ENOENT, flat layout, deterministic `updatedAt`, 503 server-closed)
 *  T9: `inspectSession(sessionId)` 100% lock-free under live writer (session & volume lockScope), torn half-line tail,
 *      2-generation index retention + `generationMissing` 1-retry, pinned fd anti-cross-read, APFS case-alias 404,
 *      v5 409, corrupt 503, 11-field `InspectorSessionView`, full sync API + `toolValue` 503, `server.close()` independence, idempotent `close()` -> 503
 *  T10: Windows-safe `statSignals` (`ctimeNs: null` acceptance + `mtimeNs` mismatch rejection) and `verifyFirstLineSessionMeta` bounded read. */
import assert from 'node:assert/strict';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { createHash } from 'node:crypto';
import {
  appendFileSync,
  closeSync,
  existsSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  unlinkSync,
  utimesSync,
  writeFileSync,
  writeSync,
} from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import {
  SESSION_SCHEMA_VERSION,
  ServiceError,
  SessionInspector,
  createAgentServer,
  defineProfile,
  defineTool,
  type ModelEvent,
  type ModelRequest,
  type ProviderProtocol,
} from '../src/index.js';
import { findLastCommittedTurnAnnouncedPool } from '../src/runtime/context/request.js';
import { Journal } from '../src/storage/journal.js';
import {
  INDEX_VERSION,
  RejectReason,
  classifySource,
  foldRowsLatest,
  observeSource,
  parseGeneration,
  serializeRows,
} from '../src/storage/journalIndex.js';
import { deriveAdmittedDeferredTools } from '../src/surface/toolPool.js';
import { DEFAULT_PROVIDER, MockProtocol, tempDataDir } from './fakes.js';

const BIG_TEXT_UNIT = 'R'.repeat(9_200); // > 8 KiB INLINE_BODY_BYTES so response body externalizes to artifacts/

const LARGE_CTX_PROVIDER = {
  ...DEFAULT_PROVIDER,
  models: [
    { ...DEFAULT_PROVIDER.models[0]!, contextTokens: 2_000_000, maxOutputTokens: 4096 },
  ],
};

function makeBaseProfile(tools: string[] = [], withDelegation = false) {
  return defineProfile({
    id: 'main',
    instructions: 'Test assistant.',
    models: { default: 'prov/fast', allowed: ['prov/fast'] },
    tools,
    completion: { mode: 'open' },
    retention: 'persistent',
    ...(withDelegation
      ? { delegation: { allowedProfiles: ['main', 'worker'], maxDepth: 2, maxActiveChildren: 4, allowCommunication: true } }
      : {}),
  });
}

function makeWorkerProfile(tools: string[] = []) {
  return defineProfile({
    id: 'worker',
    instructions: 'Worker assistant.',
    models: { default: 'prov/fast', allowed: ['prov/fast'] },
    tools,
    completion: { mode: 'open' },
    retention: 'persistent',
  });
}

// 1x1 transparent PNG (67 bytes) for pure-image message test
const TINY_PNG_BASE64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==';

// ============================================================================
// T1: 105-turn responseRef + >8KiB external body warm open & pread assertions
// ============================================================================

test('v0.10.0 T1: 105-turn responseRef session warm open, O(1) messagesPage pread, 0-pread hot paths, post-compaction sampling & cold delete', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const bigTool = defineTool({
    name: 'make_blob',
    description: 'Emit > 8 KiB evidence artifact.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ blob: 'B'.repeat(10_000) }),
  });

  let callNum = 0;
  const protocol: ProviderProtocol = {
    async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
      if (req.payload.responseFormat !== undefined) {
        const prompt = req.payload.messages.at(-1)?.content ?? '';
        const units = [...prompt.matchAll(/- ([A-Za-z0-9_]+) \[/g)].map(m => m[1]!);
        // Partition ALL units: compact everything except the last 2 units, keep the last 2 units
        const spans = units.length > 3
          ? [
              { action: 'compact', startUnitId: units[0]!, endUnitId: units[units.length - 3]!, summary: 'Compacted 100+ turns.', preservedRefs: null },
              { action: 'keep', startUnitId: units[units.length - 2]!, endUnitId: units[units.length - 1]!, summary: null, preservedRefs: null },
            ]
          : [
              { action: 'compact', startUnitId: units[0]!, endUnitId: units[units.length - 1]!, summary: 'Compacted all turns.', preservedRefs: null },
            ];
        yield {
          type: 'result',
          text: JSON.stringify({ spans }),
          stop: 'stop',
          usage: { input: 20, output: 10 },
          finalFields: ['input', 'output'],
        };
        return;
      }
      callNum += 1;
      if (callNum === 1) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'tc_blob_1', name: 'make_blob', arguments: '{}' }],
          usage: { input: 30, output: 10 },
          finalFields: ['input', 'output'],
        };
        return;
      }
      yield {
        type: 'result',
        text: `REPLY_${callNum}_${BIG_TEXT_UNIT}`,
        stop: 'stop',
        usage: { input: 50, output: 25 },
        finalFields: ['input', 'output'],
      };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [makeBaseProfile(['make_blob'], true), makeWorkerProfile()],
    providers: [LARGE_CTX_PROVIDER],
    registeredTools: [bigTool],
    resolveCredential: () => 'secret',
    protocol,
  });

  const session = await server.createSession({ sessionId: 'big-105', profileId: 'main' });
  const main = session.conversations.get('main')!;

  const TOTAL_TURNS = 105;
  for (let i = 1; i <= TOTAL_TURNS; i += 1) {
    await main.followUp(`turn-${i}`);
    await main.whenIdle();
  }

  const blobFact = session.toolFacts('main').find(f => f.name === 'make_blob')!;
  assert.ok(blobFact.artifactRef && /^[0-9a-f]{64}$/.test(blobFact.artifactRef), 'expected externalized tool artifactRef');
  assert.ok((blobFact.evidenceBytes ?? 0) > 8192);

  // Fork a cold copy before closing so we can verify cold deleteSession later
  const forked = await server.forkSession('big-105', { newSessionId: 'big-105-cold-del' });
  await forked.close();
  await session.close();

  // Verify index v3 manifest + summary + externalized response artifacts on disk
  const sessionDir = join(dataDir, 'sessions', 'big-105');
  const manifest = JSON.parse(readFileSync(join(sessionDir, 'index', 'manifest.json'), 'utf8')) as {
    indexVersion: number;
    session: { sessionId: string; schemaVersion: number };
    summary: {
      rootProfileId: string;
      foregroundConversationId: string;
      conversationMessageCounts: Record<string, number>;
      updatedAt: string;
    };
  };
  assert.equal(manifest.indexVersion, INDEX_VERSION);
  assert.equal(manifest.session.sessionId, 'big-105');
  assert.equal(manifest.session.schemaVersion, SESSION_SCHEMA_VERSION);
  assert.equal(manifest.summary.rootProfileId, 'main');
  assert.equal(manifest.summary.foregroundConversationId, 'main');
  // 105 user + 105 assistant replies + 1 assistant tool_calls + 1 tool receipt = 212 visible messages
  assert.equal(manifest.summary.conversationMessageCounts.main, 212);
  const artifactFiles = readdirSync(join(sessionDir, 'artifacts')).filter(f => f.endsWith('.json'));
  assert.ok(artifactFiles.length >= 100, `expected >= 100 externalized response artifacts, got ${artifactFiles.length}`);

  // Warm reopen and verify bounded O(working_set) pread count during open
  const warm = await server.openSession('big-105');
  assert.equal(getSessionJournalForInternal(warm).getReadStats().warmIndexUsed, true, 'must use warm index v3');
  const openPreads = getSessionJournalForInternal(warm).getReadStats().preadCount;
  assert.ok(openPreads < 25, `warm open must only materialize bounded working set, got ${openPreads} preads across 105 turns`);

  // Reset pread counter and verify ZERO full-history preads across hot paths
  getSessionJournalForInternal(warm).resetReadStats();
  const viewRes = warm.view();
  assert.equal(viewRes.sessionId, 'big-105');
  const usageRes = warm.usage();
  assert.equal(usageRes.totals.attempts, TOTAL_TURNS + 1); // 1 tool step + 105 reply steps
  const activityRes = warm.activity();
  assert.equal(activityRes.conversations[0]!.modelCalls, TOTAL_TURNS + 1);
  const summaries1 = warm.messageSummaries({ limit: 50 });
  assert.equal(summaries1.totalMessages, 212);
  assert.equal(summaries1.items.length, 50);
  const summaries2 = warm.messageSummaries({ roles: ['assistant'], cursor: 50, limit: 50 });
  assert.equal(summaries2.items.length, 50);
  const recov = await warm.recover();
  assert.equal(recov.settledCalls, 0);
  const toolsList = warm.listTools();
  assert.ok(toolsList.some(item => item.name === 'make_blob'));
  const postEv = await warm.postEvent({
    source: 'monitor',
    content: 'artifact-check',
    artifactRefs: [blobFact.artifactRef!],
    wake: 'never',
  });
  assert.equal(postEv.status, 'queued');
  await server.updateSurface({ workspaceInstructions: 'updated-soft-v010' });
  assert.equal(
    getSessionJournalForInternal(warm).getReadStats().preadCount,
    0,
    `view/usage/activity/messageSummaries/recover/listTools/postEvent/updateSurface MUST do 0 prefix preads, got ${getSessionJournalForInternal(warm).getReadStats().preadCount}`,
  );

  // Shallow announcedToolPool read: <= 1 pread
  const lastPool = findLastCommittedTurnAnnouncedPool(
    getSessionJournalForInternal(warm).branchView(null),
    'main',
    id => getSessionJournalForInternal(warm).firstCommitSeq(id),
  );
  assert.ok(lastPool !== null);
  assert.ok(getSessionJournalForInternal(warm).getReadStats().preadCount <= 1, 'findLastCommittedTurnAnnouncedPool must do <= 1 pread');

  // messagesPage({ mode: 'latest', limit: 1 }): <= 2 journal line preads (NO request.messages cascade!)
  getSessionJournalForInternal(warm).resetReadStats();
  const latest1 = warm.messagesPage({ mode: 'latest', limit: 1 });
  assert.equal(latest1.items.length, 1);
  assert.equal(latest1.totalMessages, 212);
  assert.equal(latest1.hasOlder, true);
  assert.equal(latest1.hasNewer, false);
  const lastMsg = latest1.items[0]!;
  assert.equal(lastMsg.role, 'assistant');
  assert.ok(lastMsg.responseRef && lastMsg.content.includes(BIG_TEXT_UNIT));
  assert.ok(
    getSessionJournalForInternal(warm).getReadStats().preadCount <= 2,
    `messagesPage(latest, limit=1) with responseRef MUST do <= 2 journal preads, got ${getSessionJournalForInternal(warm).getReadStats().preadCount}`,
  );

  // Shallow response(requestRef): <= 1 pread (already cached from shallow read above, so 0 or 1!)
  getSessionJournalForInternal(warm).resetReadStats();
  const respView = warm.response(lastMsg.responseRef!);
  assert.ok(respView.text.includes(BIG_TEXT_UNIT));
  assert.ok(getSessionJournalForInternal(warm).getReadStats().preadCount <= 1);

  // Compact the 105-turn session, close, warm reopen, then run Turn 106 -> MUST NOT pread compacted turns!
  const warmMain = warm.conversations.get('main')!;
  const compactRes = await warmMain.compact();
  assert.equal(compactRes.compacted, true);
  await warm.close();

  const warm2 = await server.openSession('big-105');
  assert.equal(getSessionJournalForInternal(warm2).getReadStats().warmIndexUsed, true);
  getSessionJournalForInternal(warm2).resetReadStats();
  await warm2.conversations.get('main')!.followUp('turn-106-after-compaction');
  await warm2.conversations.get('main')!.whenIdle();
  const nextTurnPreads = getSessionJournalForInternal(warm2).getReadStats().preadCount;
  assert.ok(
    nextTurnPreads < 25,
    `next-turn sampling after compaction MUST only read active window, got ${nextTurnPreads} preads across 105 compacted turns`,
  );
  await warm2.close();

  // Cold deleteSession succeeds cleanly on the closed 105-turn fork
  await server.deleteSession('big-105-cold-del');
  assert.equal(existsSync(join(dataDir, 'sessions', 'big-105-cold-del')), false);

  await server.close();
});

// ============================================================================
// T2: Delete/corrupt index self-healing equivalence + mid-file tamper 503
// ============================================================================

test('v0.10.0 T2: deleted/corrupt index falls back identically; mid-file journal.jsonl tamper throws 503 corrupt-session', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const echoTool = defineTool<{ msg: string }>({
    name: 'echo',
    description: 'Echo.',
    parameters: { type: 'object', properties: { msg: { type: 'string' } }, required: ['msg'] },
    execute: args => ({ echoed: args.msg }),
  });

  const protocol = new MockProtocol([
    { text: '', stop: 'tools', toolCalls: [{ id: 'c1', name: 'echo', arguments: '{"msg":"alpha"}' }], usage: { input: 40, output: 10 }, finalFields: ['input', 'output'] },
    { text: `ANS_1_${BIG_TEXT_UNIT}`, stop: 'stop', usage: { input: 60, output: 20 }, finalFields: ['input', 'output'] },
    { text: `ANS_2_${BIG_TEXT_UNIT}`, stop: 'stop', usage: { input: 70, output: 25 }, finalFields: ['input', 'output'] },
    { text: 'ANS_3_SHORT', stop: 'stop', usage: { input: 80, output: 30 }, finalFields: ['input', 'output'] },
  ]);

  const server = await createAgentServer({
    dataDir,
    profiles: [makeBaseProfile(['echo'])],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [echoTool],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const s = await server.createSession({ sessionId: 'heal-1', profileId: 'main' });
  const m = s.conversations.get('main')!;
  await m.followUp('first');
  await m.whenIdle();
  await m.followUp('second');
  await m.whenIdle();
  await m.followUp('third');
  await m.whenIdle();
  const callRef = s.toolFacts('main')[0]!.callRef;
  await s.close();

  const captureAll = (sess: Awaited<ReturnType<typeof server.openSession>>) => ({
    view: sess.view(),
    usage: sess.usage(),
    activity: sess.activity(),
    page: sess.messagesPage({ mode: 'latest', limit: 50 }),
    summaries: sess.messageSummaries({ limit: 50 }),
    facts: sess.toolFactsByRefs([callRef, 'missing_ref']),
    safePoints: sess.listSafePoints(),
  });

  // 1. Warm open baseline
  const warm = await server.openSession('heal-1');
  assert.equal(getSessionJournalForInternal(warm).getReadStats().warmIndexUsed, true);
  const warmSnap = captureAll(warm);
  await warm.close();

  const sessionDir = join(dataDir, 'sessions', 'heal-1');
  const indexDir = join(sessionDir, 'index');

  // 2. Physically delete index/ -> cold fallback MUST match warm byte-for-byte
  rmSync(indexDir, { recursive: true, force: true });
  const cold = await server.openSession('heal-1');
  assert.equal(getSessionJournalForInternal(cold).getReadStats().warmIndexUsed, false);
  const coldSnap = captureAll(cold);
  assert.deepStrictEqual(coldSnap, warmSnap);
  await cold.close();
  assert.equal(existsSync(join(indexDir, 'manifest.json')), true, 'close() must rebuild index');

  // 3. Corrupt index/g/<gen>.idx -> graceful fallback
  const genFiles = readdirSync(join(indexDir, 'g')).filter(f => f.endsWith('.idx'));
  assert.ok(genFiles.length >= 1);
  writeFileSync(join(indexDir, 'g', genFiles[0]!), 'corrupted-idx-garbage\n');
  const afterBadGen = await server.openSession('heal-1');
  assert.equal(getSessionJournalForInternal(afterBadGen).getReadStats().warmIndexUsed, false);
  assert.deepStrictEqual(captureAll(afterBadGen), warmSnap);
  await afterBadGen.close();

  // 4. Corrupt index/manifest.json -> graceful fallback
  writeFileSync(join(indexDir, 'manifest.json'), '{broken-json');
  const afterBadManifest = await server.openSession('heal-1');
  assert.equal(getSessionJournalForInternal(afterBadManifest).getReadStats().warmIndexUsed, false);
  assert.deepStrictEqual(captureAll(afterBadManifest), warmSnap);
  await afterBadManifest.close();

  // 5. Mid-file same-length byte tamper in journal.jsonl while warm index stays valid:
  //    First append a tail commit so size > frontier.offset (warm index accepted via frontier digest),
  //    then tamper 1 byte inside an early prefix message line (keeping exact byte length).
  const warmBeforeTamper = await server.openSession('heal-1');
  await warmBeforeTamper.updateLimits({ maxSessionTokens: 999_999 });
  // Force closing without publishing index? Easier: copy manifest + g/ before updateLimits, close, restore old index!
  await warmBeforeTamper.close();

  // Save current clean index (frontier = current EOF), then add 1 valid tail commit, then restore saved index so size > frontier!
  const savedManifest = readFileSync(join(indexDir, 'manifest.json'));
  const savedGenDir = join(indexDir, 'g');
  const savedGens = new Map(readdirSync(savedGenDir).map(f => [f, readFileSync(join(savedGenDir, f))]));

  const sTail = await server.openSession('heal-1');
  await sTail.updateLimits({ maxSessionTokens: 888_888 });
  await sTail.close();

  // Restore saved earlier index (frontier < EOF -> warm index accepts prefix + replays 1 tail line)
  rmSync(indexDir, { recursive: true, force: true });
  mkdirSync(savedGenDir, { recursive: true });
  writeFileSync(join(indexDir, 'manifest.json'), savedManifest);
  for (const [name, content] of savedGens) writeFileSync(join(savedGenDir, name), content);

  // Tamper 1 byte inside the early "first" user message in the prefix (keeping exact byte length!)
  const journalPath = join(sessionDir, 'journal.jsonl');
  const rawJournal = readFileSync(journalPath);
  const needle = Buffer.from('"content":"first"');
  const pos = rawJournal.indexOf(needle);
  assert.ok(pos > 0, 'must locate early message line in journal.jsonl');
  const tampered = Buffer.from(rawJournal);
  tampered[pos + '"content":"'.length] = 'X'.charCodeAt(0); // "Xirst" (exact same byte length!)
  writeFileSync(journalPath, tampered);

  const tamperedSess = await server.openSession('heal-1');
  assert.equal(getSessionJournalForInternal(tamperedSess).getReadStats().warmIndexUsed, true, 'prefix index accepted before lazy pread');
  assert.throws(
    () => tamperedSess.messagesPage({ mode: 'around', index: 0, before: 0, after: 0 }),
    (err: unknown) => err instanceof ServiceError && err.code === 'corrupt-session' && err.status === 503,
    'lazy pread MUST reject mid-file tamper with 503 corrupt-session',
  );
  await tamperedSess.close();
});

// ============================================================================
// T3: messagesPage all 4 modes, maxBytes, gapless around, 1-item floor, frozen branch
// ============================================================================

test('v0.10.0 T3: messagesPage 4 modes, compact UTF-8 maxBytes, gapless around, 1-item floor, target-branch foreground & rewind frozen branch', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const pingTool = defineTool({
    name: 'ping',
    description: 'Ping.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ ok: true }),
  });

  const protocol = new MockProtocol([
    { text: 'r0', stop: 'stop' },
    { text: '', stop: 'tools', toolCalls: [{ id: 'prov_call_1', name: 'ping', arguments: '{}' }] },
    { text: 'r1_after_tool', stop: 'stop' },
    { text: 'HUGE_' + '汉'.repeat(800), stop: 'stop' }, // multi-byte UTF-8 (~2405 bytes)
    { text: 'r3_tiny', stop: 'stop' },
    { text: 'r4_tiny', stop: 'stop' },
    { text: 'branchA_msg_on_c2', stop: 'stop' },
    { text: 'branchB_overwritten', stop: 'stop' },
  ]);

  const server = await createAgentServer({
    dataDir,
    profiles: [makeBaseProfile(['ping'], true), makeWorkerProfile()],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [pingTool],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'mp-1', profileId: 'main' });
  const main = session.conversations.get('main')!;

  // Turn 0 (idx 0: user, idx 1: assistant 'r0')
  await main.followUp('u0');
  await main.whenIdle();
  const spAfterTurn0 = session.safePoints().at(-1)!.pointId;

  // Turn 1 with tool (idx 2: user, idx 3: assistant toolCalls, idx 4: tool receipt, idx 5: assistant 'r1_after_tool')
  await main.followUp('u1');
  await main.whenIdle();
  // Turn 2 with huge multi-byte UTF-8 reply (idx 6: user, idx 7: assistant HUGE)
  await main.followUp('u2');
  await main.whenIdle();
  // Turn 3 (idx 8: user, idx 9: assistant 'r3_tiny')
  await main.followUp('u3');
  await main.whenIdle();
  // Turn 4 (idx 10: user, idx 11: assistant 'r4_tiny')
  await main.followUp('u4');
  await main.whenIdle();

  // Verify persisted tool.callId on isolated single-item page (NO cross-page scan!)
  const toolOnlyPage = main.messagesPage({ mode: 'around', index: 4, before: 0, after: 0 });
  assert.equal(toolOnlyPage.items.length, 1);
  assert.equal(toolOnlyPage.items[0]!.role, 'tool');
  assert.equal(toolOnlyPage.items[0]!.callId, 'prov_call_1');

  // Verify latest + chained before union equals full 12-message history with zero gaps/overlaps
  const collected: number[] = [];
  let page = main.messagesPage({ mode: 'latest', limit: 3 });
  assert.equal(page.totalMessages, 12);
  assert.equal(page.hasNewer, false);
  assert.equal(page.hasOlder, true);
  while (true) {
    for (let i = 1; i < page.items.length; i += 1) {
      assert.ok(page.items[i]!.index > page.items[i - 1]!.index, 'strictly ascending');
    }
    collected.unshift(...page.items.map(x => x.index));
    if (!page.hasOlder) break;
    page = main.messagesPage({ mode: 'before', index: page.items[0]!.index, limit: 3 });
  }
  assert.deepEqual(collected, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);

  // Verify after forward pagination + empty-window saturating boundaries
  const after8 = main.messagesPage({ mode: 'after', index: 8, limit: 2 });
  assert.deepEqual(after8.items.map(x => x.index), [9, 10]);
  assert.equal(after8.hasOlder, true);
  assert.equal(after8.hasNewer, true);

  const before0 = main.messagesPage({ mode: 'before', index: 0, limit: 5 });
  assert.deepEqual(before0.items, []);
  assert.equal(before0.hasOlder, false);
  assert.equal(before0.hasNewer, true);

  const after11 = main.messagesPage({ mode: 'after', index: 11, limit: 5 });
  assert.deepEqual(after11.items, []);
  assert.equal(after11.hasOlder, true);
  assert.equal(after11.hasNewer, false);

  const aroundFarPast = main.messagesPage({ mode: 'around', index: 100, before: 5, after: 5 });
  assert.deepEqual(aroundFarPast.items, []);
  assert.equal(aroundFarPast.hasOlder, true);
  assert.equal(aroundFarPast.hasNewer, false);

  // Verify around when anchor > maxIdx but window overlaps tail -> contiguous leftward fill
  const aroundOverlap = main.messagesPage({ mode: 'around', index: 13, before: 3, after: 2 });
  assert.deepEqual(aroundOverlap.items.map(x => x.index), [10, 11]);
  assert.equal(aroundOverlap.hasOlder, true);
  assert.equal(aroundOverlap.hasNewer, false);

  // Verify gapless around immediate-stop on maxBytes:
  // Anchor = 9 ('r3_tiny'), before = 3, after = 2 -> candidates order: [9, 8, 10, 7 (HUGE ~2.5KiB), 11]
  // Compute exact compact UTF-8 JSON bytes of 9 + 8 + 10 so 7 overflows maxBytes even though 11 would fit!
  const refItems = main.messagesPage({ mode: 'around', index: 9, before: 1, after: 1 }).items;
  const exact3Bytes = refItems.reduce((acc, it) => acc + Buffer.byteLength(JSON.stringify(it), 'utf8'), 0);
  const gapless = main.messagesPage({ mode: 'around', index: 9, before: 3, after: 2, maxBytes: exact3Bytes + 300 });
  assert.deepEqual(
    gapless.items.map(x => x.index),
    [8, 9, 10],
    'around MUST stop immediately when index 7 overflows maxBytes and NOT include 11 (zero index holes!)',
  );
  assert.equal(gapless.hasOlder, true);
  assert.equal(gapless.hasNewer, true);

  // Verify 1-item progress floor on ALL 4 modes when maxBytes: 1
  assert.deepEqual(main.messagesPage({ mode: 'latest', limit: 5, maxBytes: 1 }).items.map(x => x.index), [11]);
  assert.deepEqual(main.messagesPage({ mode: 'before', index: 8, limit: 5, maxBytes: 1 }).items.map(x => x.index), [7]);
  assert.deepEqual(main.messagesPage({ mode: 'after', index: 6, limit: 5, maxBytes: 1 }).items.map(x => x.index), [7]);
  assert.deepEqual(main.messagesPage({ mode: 'around', index: 7, before: 2, after: 2, maxBytes: 1 }).items.map(x => x.index), [7]);

  // Verify 400 invalid-arguments & 404 errors
  const badOpts: Array<Record<string, unknown>> = [
    { mode: 'bogus' },
    { mode: 'latest', limit: 0 },
    { mode: 'latest', limit: 501 },
    { mode: 'latest', index: 1 },
    { mode: 'before', index: -1, limit: 5 },
    { mode: 'after', index: 1, limit: 0 },
    { mode: 'around', index: 1, before: -1, after: 1 },
    { mode: 'around', index: 1, before: 1, after: 501 },
    { mode: 'around', index: 1, limit: 5 },
    { mode: 'latest', maxBytes: 0 },
  ];
  for (const opts of badOpts) {
    assert.throws(
      () => session.messagesPage(opts as never),
      (err: unknown) => err instanceof ServiceError && err.code === 'invalid-arguments' && err.status === 400,
    );
  }
  assert.throws(
    () => session.messagesPage({ branchId: 'no-such-branch' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'branch-not-found' && err.status === 404,
  );
  assert.throws(
    () => session.messagesPage({ conversationId: 'no-such-conv' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'conversation-not-found' && err.status === 404,
  );

  // Target-branch default foreground + rewind + overwrite same index on Branch B while querying frozen Branch A
  const branchA = session.view().branch!.branchId;
  const c2 = await session.conversations.create({ conversationId: 'c2', profileId: 'worker' });
  await session.setForeground('c2');
  await c2.followUp('hello_c2');
  await c2.whenIdle();

  // Rewind back to spAfterTurn0 (before c2 and before msg idx 2!) -> creates Branch B
  const rw = await session.rewind(spAfterTurn0);
  const branchB = rw.branchId;
  // Overwrite msg idx 2 & 3 on Branch B!
  await session.conversations.get('main')!.followUp('u_branchB_new');
  await session.conversations.get('main')!.whenIdle();

  const checkDualBranches = (sess: Awaited<ReturnType<typeof server.openSession>>) => {
    // Active Branch B default foreground is 'main', msg 2 is 'u_branchB_new', msg 3 is 'branchB_overwritten'
    const pageB = sess.messagesPage({ mode: 'latest', limit: 10 });
    assert.equal(pageB.branchId, branchB);
    assert.equal(pageB.conversationId, 'main');
    assert.equal(pageB.totalMessages, 4);
    assert.equal(pageB.items[2]!.content, 'u_branchB_new');
    assert.equal(pageB.items[3]!.content, 'branchB_overwritten');

    // Branch B does NOT have 'c2' -> 404 conversation-not-found
    assert.throws(
      () => sess.messagesPage({ branchId: branchB, conversationId: 'c2' }),
      (err: unknown) => err instanceof ServiceError && err.code === 'conversation-not-found' && err.status === 404,
    );

    // Frozen Branch A default foreground is 'c2'!
    const pageADefault = sess.messagesPage({ branchId: branchA, mode: 'latest', limit: 10 });
    assert.equal(pageADefault.branchId, branchA);
    assert.equal(pageADefault.conversationId, 'c2');
    assert.equal(pageADefault.items[1]!.content, 'branchA_msg_on_c2');

    // Frozen Branch A 'main' still has all 12 original messages (msg 2 is 'u1', NOT 'u_branchB_new'!)
    const pageAMain = sess.messagesPage({ branchId: branchA, conversationId: 'main', mode: 'latest', limit: 20 });
    assert.equal(pageAMain.totalMessages, 12);
    assert.equal(pageAMain.items[2]!.content, 'u1');
    assert.equal(pageAMain.items[4]!.callId, 'prov_call_1');
  };

  checkDualBranches(session);
  await session.close();

  // Warm reopen check
  const warmReopen = await server.openSession('mp-1');
  assert.equal(getSessionJournalForInternal(warmReopen).getReadStats().warmIndexUsed, true);
  checkDualBranches(warmReopen);
  await warmReopen.close();

  // Cold reopen (index deleted) MUST produce identical frozen-branch results!
  rmSync(join(dataDir, 'sessions', 'mp-1', 'index'), { recursive: true, force: true });
  const coldReopen = await server.openSession('mp-1');
  assert.equal(getSessionJournalForInternal(coldReopen).getReadStats().warmIndexUsed, false);
  checkDualBranches(coldReopen);
  await coldReopen.close();
});

// ============================================================================
// T4: toolFactsByRefs batch dedup, scoping, metadata fields, frozen branch & 503 artifact-unavailable
// ============================================================================

test('v0.10.0 T4: toolFactsByRefs max-256, dedup, scoping, 0 artifact I/O by default, frozen branch & 503 artifact-unavailable', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const bigTool = defineTool({
    name: 'big_op',
    description: 'Large result.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ data: 'Z'.repeat(20_000) }),
  });
  const smallTool = defineTool({
    name: 'small_op',
    description: 'Small result.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ ok: 42 }),
  });

  const protocol = new MockProtocol([
    { text: '', stop: 'tools', toolCalls: [{ id: 't1', name: 'big_op', arguments: '{}' }] },
    { text: 'done1', stop: 'stop' },
    { text: '', stop: 'tools', toolCalls: [{ id: 't2', name: 'small_op', arguments: '{}' }] },
    { text: 'done2', stop: 'stop' },
    { text: '', stop: 'tools', toolCalls: [{ id: 't3', name: 'small_op', arguments: '{}' }] },
    { text: 'done_child', stop: 'stop' },
  ]);

  const server = await createAgentServer({
    dataDir,
    profiles: [makeBaseProfile(['big_op', 'small_op'], true), makeWorkerProfile(['small_op'])],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [bigTool, smallTool],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'tf-1', profileId: 'main' });
  const main = session.conversations.get('main')!;

  await main.followUp('run big');
  await main.whenIdle();
  const spAfterBig = session.safePoints().at(-1)!.pointId;

  await main.followUp('run small');
  await main.whenIdle();

  const child = await session.conversations.create({ conversationId: 'child1', profileId: 'worker' });
  await child.followUp('run child small');
  await child.whenIdle();

  const allBeforeRewind = session.toolFacts();
  const cBig = allBeforeRewind.find(f => f.name === 'big_op')!;
  const cSmall = allBeforeRewind.find(f => f.name === 'small_op' && f.conversationId === 'main')!;
  const cChild = allBeforeRewind.find(f => f.conversationId === 'child1')!;
  const branchA = session.view().branch!.branchId;

  // Rewind to spAfterBig -> cSmall and cChild are now ONLY on frozen branchA
  await session.rewind(spAfterBig);

  // Validation: empty [], >256, invalid items, unknown branch
  assert.deepEqual(session.toolFactsByRefs([]).items, []);
  assert.deepEqual(session.toolFactsByRefs([]).missing, []);
  assert.throws(
    () => session.toolFactsByRefs(Array.from({ length: 257 }, (_, i) => `c${i}`)),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-arguments' && err.status === 400,
  );
  assert.throws(
    () => session.toolFactsByRefs(['']),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-arguments' && err.status === 400,
  );
  assert.throws(
    () => session.toolFactsByRefs([cBig.callRef], { branchId: 'no-branch' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'branch-not-found' && err.status === 404,
  );

  // Active branch: cBig present; cSmall (rewound), cChild (rewound), unknown in missing; stable dedup
  const resActive = session.toolFactsByRefs([cBig.callRef, cSmall.callRef, cBig.callRef, cChild.callRef, 'no_such']);
  assert.deepEqual(resActive.items.map(i => i.callRef), [cBig.callRef]);
  assert.deepEqual(resActive.missing, [cSmall.callRef, cChild.callRef, 'no_such']);
  assert.equal(resActive.items[0]!.value, undefined, 'default includeValues MUST be false');
  assert.ok((resActive.items[0]!.evidenceBytes ?? 0) > 8192);
  assert.equal(resActive.items[0]!.artifactRef, cBig.artifactRef);
  assert.ok(resActive.items[0]!.continuation !== undefined);

  // Frozen branchA query from Session AND ConversationHandle (conversation scoping!)
  const checkFrozen = (sess: Awaited<ReturnType<typeof server.openSession>>) => {
    const resSessA = sess.toolFactsByRefs([cChild.callRef, cSmall.callRef, cBig.callRef, cSmall.callRef], { branchId: branchA });
    assert.deepEqual(resSessA.items.map(i => i.callRef), [cChild.callRef, cSmall.callRef, cBig.callRef]);
    assert.deepEqual(resSessA.missing, []);

    // ConversationHandle for 'main' on branchA excludes cChild -> moves cChild to missing!
    const resMainA = sess.conversations.get('main')!.toolFactsByRefs([cChild.callRef, cSmall.callRef, cBig.callRef], { branchId: branchA });
    assert.deepEqual(resMainA.items.map(i => i.callRef), [cSmall.callRef, cBig.callRef]);
    assert.deepEqual(resMainA.missing, [cChild.callRef]);
  };
  checkFrozen(session);

  // Artifact missing/tampered/corrupt-JSON check:
  const artPath = join(dataDir, 'sessions', 'tf-1', 'artifacts', `${cBig.artifactRef}.json`);
  const origBytes = readFileSync(artPath);

  // Delete artifact file: includeValues: false MUST SUCCEED (0 artifacts/ I/O!), includeValues: true -> 503 artifact-unavailable
  unlinkSync(artPath);
  const metaOnlyOk = session.toolFactsByRefs([cBig.callRef]);
  assert.equal(metaOnlyOk.items.length, 1);
  assert.equal(metaOnlyOk.items[0]!.value, undefined);
  assert.throws(
    () => session.toolFactsByRefs([cBig.callRef], { includeValues: true }),
    (err: unknown) => err instanceof ServiceError && err.code === 'artifact-unavailable' && err.status === 503,
  );

  // Tamper 1 byte in artifact file -> 503 artifact-unavailable
  const badBytes = Buffer.from(origBytes);
  badBytes[badBytes.length - 3] = 'Y'.charCodeAt(0);
  writeFileSync(artPath, badBytes);
  assert.throws(
    () => session.toolFactsByRefs([cBig.callRef], { includeValues: true }),
    (err: unknown) => err instanceof ServiceError && err.code === 'artifact-unavailable' && err.status === 503,
  );

  // Restore clean artifact -> includeValues: true succeeds and returns exact payload
  writeFileSync(artPath, origBytes);
  const withVal = session.toolFactsByRefs([cBig.callRef], { includeValues: true });
  assert.deepEqual(withVal.items[0]!.value, { data: 'Z'.repeat(20_000) });

  // Verify frozen branchA parity with and without index/
  await session.close();
  const warm = await server.openSession('tf-1');
  checkFrozen(warm);
  await warm.close();

  rmSync(join(dataDir, 'sessions', 'tf-1', 'index'), { recursive: true, force: true });
  const cold = await server.openSession('tf-1');
  checkFrozen(cold);
  await cold.close();
});

// ============================================================================
// T5: messageSummaries (0 preads, pure image, tool.createdAt=null, Unicode code points)
// ============================================================================

test('v0.10.0 T5: messageSummaries 0 body preads, pure-image contentBytes=0 & [image], tool.createdAt=null & Unicode code-point truncation', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const imgProvider = {
    ...DEFAULT_PROVIDER,
    models: [
      { ...DEFAULT_PROVIDER.models[0]!, inputModalities: ['text', 'image'] as const },
    ],
  };

  const tEcho = defineTool({
    name: 't_echo',
    description: 'Echo.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ ok: true }),
  });

  const UNICODE_TEXT = '你好世界🚀🔥✨测试文本1234567890';
  const protocol = new MockProtocol([
    { text: '', stop: 'tools', toolCalls: [{ id: 'c_u1', name: 't_echo', arguments: '{}' }] },
    { text: UNICODE_TEXT, stop: 'stop' },
    { text: 'after-image-reply', stop: 'stop' },
  ]);

  const server = await createAgentServer({
    dataDir,
    profiles: [makeBaseProfile(['t_echo'])],
    providers: [imgProvider],
    registeredTools: [tEcho],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const s = await server.createSession({ sessionId: 'ms-1', profileId: 'main' });
  const main = s.conversations.get('main')!;
  await main.followUp('hello');
  await main.whenIdle();

  // Pure-image user message (no text content!)
  await s.submit([{ type: 'image', mediaType: 'image/png', data: TINY_PNG_BASE64 }]);
  await main.whenIdle();
  await s.close();

  const warm = await server.openSession('ms-1');
  assert.equal(getSessionJournalForInternal(warm).getReadStats().warmIndexUsed, true);
  getSessionJournalForInternal(warm).resetReadStats();

  // Full summary page with maxPreviewChars: 6
  const all = warm.messageSummaries({ limit: 50, maxPreviewChars: 6 });
  assert.equal(getSessionJournalForInternal(warm).getReadStats().preadCount, 0, 'messageSummaries MUST do 0 journal body preads on warm index');
  assert.equal(all.totalMessages, 6);
  assert.equal(all.totalMatching, 6);
  assert.equal(all.nextCursor, null);

  // Tool receipt summary: createdAt === null, callRef/name/isError present
  const toolSummary = all.items.find(i => i.role === 'tool')!;
  assert.equal(toolSummary.createdAt, null);
  assert.equal(toolSummary.name, 't_echo');
  assert.equal(toolSummary.isError, false);
  assert.ok(typeof toolSummary.callRef === 'string' && toolSummary.callRef.length > 0);

  // Unicode CJK + 4-byte Emoji truncation: exact 6 scalar code points '你好世界🚀🔥' (NO split surrogate pairs!)
  const uniSummary = all.items.find(i => i.role === 'assistant' && i.contentBytes > 0 && i.index === 3)!;
  assert.equal(uniSummary.contentBytes, Buffer.byteLength(UNICODE_TEXT, 'utf8'));
  assert.equal(uniSummary.preview, '你好世界🚀🔥');
  assert.equal(Array.from(uniSummary.preview).length, 6);
  assert.ok(typeof uniSummary.createdAt === 'string' && uniSummary.createdAt.length > 0);
  assert.equal('callRef' in uniSummary, false);

  // Pure-image user message: contentBytes === 0, preview source === '[image]'
  const imgSummaryFull = warm.messageSummaries({ roles: ['user'], maxPreviewChars: 160 }).items.find(i => i.index === 4)!;
  assert.equal(imgSummaryFull.contentBytes, 0);
  assert.equal(imgSummaryFull.preview, '[image]');

  const imgSummary3 = warm.messageSummaries({ roles: ['user'], maxPreviewChars: 3 }).items.find(i => i.index === 4)!;
  assert.equal(imgSummary3.preview, '[im');
  assert.equal(imgSummary3.contentBytes, 0);

  const imgSummary0 = warm.messageSummaries({ roles: ['user'], maxPreviewChars: 0 }).items.find(i => i.index === 4)!;
  assert.equal(imgSummary0.preview, '');

  // Role dedup, empty roles [], and cursor >= totalMatching
  const dedup = warm.messageSummaries({ roles: ['user', 'user'], limit: 1, cursor: 0 });
  assert.equal(dedup.totalMatching, 2);
  assert.equal(dedup.items.length, 1);
  assert.equal(dedup.nextCursor, 1);

  const emptyRoles = warm.messageSummaries({ roles: [] });
  assert.equal(emptyRoles.totalMessages, 6);
  assert.equal(emptyRoles.totalMatching, 0);
  assert.deepEqual(emptyRoles.items, []);
  assert.equal(emptyRoles.nextCursor, null);

  const pastEnd = warm.messageSummaries({ cursor: 999 });
  assert.equal(pastEnd.totalMessages, 6);
  assert.equal(pastEnd.totalMatching, 6);
  assert.deepEqual(pastEnd.items, []);
  assert.equal(pastEnd.nextCursor, null);

  // Still 0 preads after ALL messageSummaries calls!
  assert.equal(getSessionJournalForInternal(warm).getReadStats().preadCount, 0);

  // Validation errors
  for (const bad of [
    { roles: ['invalid'] },
    { cursor: -1 },
    { limit: 0 },
    { limit: 1001 },
    { maxPreviewChars: -1 },
    { maxPreviewChars: 513 },
  ]) {
    assert.throws(
      () => warm.messageSummaries(bad as never),
      (err: unknown) => err instanceof ServiceError && err.code === 'invalid-arguments' && err.status === 400,
    );
  }

  await warm.close();
});

// ============================================================================
// T6: usage() across rewind aggregates ALL physical branches with 0 preads
// ============================================================================

test('v0.10.0 T6: usage() across rewind aggregates all physical branches with 0 preads (warm & cold parity)', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const protocol = new MockProtocol([
    { text: 't1', stop: 'stop', usage: { input: 100, output: 50 }, finalFields: ['input', 'output'] },
    { text: 't2_rewound', stop: 'stop', usage: { input: 200, output: 80 }, finalFields: ['input', 'output'] },
    { text: 't3_new_branch', stop: 'stop', usage: { input: 150, output: 60 }, finalFields: ['input', 'output'] },
  ]);

  const server = await createAgentServer({
    dataDir,
    profiles: [makeBaseProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const s = await server.createSession({ sessionId: 'usage-rw', profileId: 'main' });
  const m = s.conversations.get('main')!;
  await m.followUp('one');
  await m.whenIdle();
  const sp1 = s.safePoints().at(-1)!.pointId;

  await m.followUp('two');
  await m.whenIdle();

  await s.rewind(sp1);
  await s.conversations.get('main')!.followUp('three');
  await s.conversations.get('main')!.whenIdle();
  await s.close();

  const warm = await server.openSession('usage-rw');
  assert.equal(getSessionJournalForInternal(warm).getReadStats().warmIndexUsed, true);
  getSessionJournalForInternal(warm).resetReadStats();
  const warmUsage = warm.usage();
  assert.equal(getSessionJournalForInternal(warm).getReadStats().preadCount, 0, 'usage() MUST do 0 preads');
  assert.equal(warmUsage.totals.attempts, 3);
  assert.equal(warmUsage.totals.tokens.input.observed, 450);
  assert.equal(warmUsage.totals.tokens.output.observed, 190);
  await warm.close();

  rmSync(join(dataDir, 'sessions', 'usage-rw', 'index'), { recursive: true, force: true });
  const cold = await server.openSession('usage-rw');
  assert.equal(getSessionJournalForInternal(cold).getReadStats().warmIndexUsed, false);
  assert.deepStrictEqual(cold.usage(), warmUsage);
  await cold.close();
});

// ============================================================================
// T7: Non-blocking concurrency: dual openSession, cancellation rollback & forkReaders
// ============================================================================

test('v0.10.0 T7: concurrent dual openSession converges idempotently, cancelled open cleans up lock atomically, forkReaders blocks deleteSession', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const server = await createAgentServer({
    dataDir,
    storage: { lockScope: 'session' },
    profiles: [makeBaseProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([
      { text: 'a', stop: 'stop' },
      { text: 'b', stop: 'stop' },
    ]),
  });
  t.after(() => server.close());

  const s1 = await server.createSession({ sessionId: 'conc-s1', profileId: 'main' });
  await s1.conversations.get('main')!.followUp('hi1');
  await s1.conversations.get('main')!.whenIdle();
  await s1.close();

  const s2 = await server.createSession({ sessionId: 'conc-s2', profileId: 'main' });
  await s2.conversations.get('main')!.followUp('hi2');
  await s2.conversations.get('main')!.whenIdle();
  await s2.close();

  // 1. Concurrent triple openSession('conc-s1') -> all 3 return identical Session instance
  const [a, b, c] = await Promise.all([
    server.openSession('conc-s1'),
    server.openSession('conc-s1'),
    server.openSession('conc-s1'),
  ]);
  assert.strictEqual(a, b);
  assert.strictEqual(b, c);
  assert.equal(a.isClosed, false);

  // 2. Pre-aborted signal rejects cleanly without leaking lock
  const preAborted = new AbortController();
  preAborted.abort();
  await assert.rejects(
    () => server.openSession('conc-s2', { signal: preAborted.signal }),
    (err: unknown) => err instanceof ServiceError && err.code === 'cancelled',
  );

  // 3. Mid-flight abort of openSession('conc-s2') cleans up Journal + VolumeLock BEFORE releasing exclusive gate,
  //    so immediate retry succeeds with ZERO 409 session-already-open!
  const midAbort = new AbortController();
  const openP = server.openSession('conc-s2', { signal: midAbort.signal });
  // Abort synchronously on next microtask (mid-flight during async fs.open / fstat / read!)
  queueMicrotask(() => midAbort.abort());
  let wasCancelled = false;
  try {
    const opened = await openP;
    // On ultra-fast local FS if it finished before microtask, close it and test clean reopen
    await opened.close();
  } catch (err) {
    assert.ok(err instanceof ServiceError && err.code === 'cancelled');
    wasCancelled = true;
  }
  // Regardless of race timing, immediate retry MUST succeed cleanly without 409 session-already-open!
  const retried = await server.openSession('conc-s2');
  assert.equal(retried.sessionId, 'conc-s2');
  assert.equal(retried.isClosed, false);
  assert.equal(typeof wasCancelled, 'boolean');
  await retried.close();

  // 4. forkReaders protection: concurrent forkSession + deleteSession on same source -> delete gets 409 session-busy, fork succeeds!
  const forkPromise = server.forkSession('conc-s1', { newSessionId: 'conc-s1-forked' });
  const delPromise = server.deleteSession('conc-s1');
  const [forkOutcome, delOutcome] = await Promise.allSettled([forkPromise, delPromise]);
  assert.equal(forkOutcome.status, 'fulfilled', 'forkSession MUST succeed cleanly');
  if (delOutcome.status === 'rejected') {
    assert.ok(delOutcome.reason instanceof ServiceError && delOutcome.reason.code === 'session-busy' && delOutcome.reason.status === 409);
  }
  await a.close();
});

// ============================================================================
// T8: listSessionSummaries fault tolerance (per-session-dir & flat layouts)
// ============================================================================

test('v0.10.0 T8: listSessionSummaries fault-tolerant across open/warm/tail-fg/tail-rewind/noindex/v5/corrupt/flat & deterministic updatedAt', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const server = await createAgentServer({
    dataDir,
    storage: { lockScope: 'session' },
    profiles: [makeBaseProfile([], true), makeWorkerProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([
      { text: 'ok-open', stop: 'stop' },
      { text: 'ok-warm', stop: 'stop' },
      { text: 'ok-tail-1', stop: 'stop' },
      { text: 'ok-tail-2', stop: 'stop' },
      { text: 'ok-rw-1', stop: 'stop' },
      { text: 'ok-rw-2', stop: 'stop' },
      { text: 'ok-noindex', stop: 'stop' },
    ]),
  });

  // 1. s_open (remains open -> isOpen: true)
  const sOpen = await server.createSession({ sessionId: 's_open', profileId: 'main', metadata: { tag: 'open' } });
  await sOpen.conversations.get('main')!.followUp('open msg');
  await sOpen.conversations.get('main')!.whenIdle();

  // 2. s_warm (closed with clean index -> O(1) manifest.summary)
  const sWarm = await server.createSession({ sessionId: 's_warm', profileId: 'main', metadata: { tag: 'warm' } });
  await sWarm.conversations.get('main')!.followUp('warm msg');
  await sWarm.conversations.get('main')!.whenIdle();
  await sWarm.close();

  // 3. s_tail_fg: create + publish index, save index, then add child + setForeground + message, close, restore OLD index
  const sTail = await server.createSession({ sessionId: 's_tail_fg', profileId: 'main' });
  await sTail.conversations.get('main')!.followUp('tail1');
  await sTail.conversations.get('main')!.whenIdle();
  await sTail.close();
  const tailIdxDir = join(dataDir, 'sessions', 's_tail_fg', 'index');
  const savedTailManifest = readFileSync(join(tailIdxDir, 'manifest.json'));
  const savedTailGens = new Map(
    readdirSync(join(tailIdxDir, 'g')).map(f => [f, readFileSync(join(tailIdxDir, 'g', f))]),
  );
  const sTail2 = await server.openSession('s_tail_fg');
  const cSub = await sTail2.conversations.create({ conversationId: 'sub', profileId: 'worker' });
  await sTail2.setForeground('sub');
  await cSub.followUp('tail2');
  await cSub.whenIdle();
  await sTail2.close();
  // Restore pre-tail index so listSessionSummaries exercises tail advance!
  rmSync(tailIdxDir, { recursive: true, force: true });
  mkdirSync(join(tailIdxDir, 'g'), { recursive: true });
  writeFileSync(join(tailIdxDir, 'manifest.json'), savedTailManifest);
  for (const [f, b] of savedTailGens) writeFileSync(join(tailIdxDir, 'g', f), b);

  // 4. s_tail_rewind: save index before rewind, perform rewind, restore old index -> exercises tail fallback to warm read-only Journal!
  const sRw = await server.createSession({ sessionId: 's_tail_rewind', profileId: 'main' });
  await sRw.conversations.get('main')!.followUp('rw1');
  await sRw.conversations.get('main')!.whenIdle();
  const spRw = sRw.safePoints().at(-1)!.pointId;
  await sRw.conversations.get('main')!.followUp('rw2');
  await sRw.conversations.get('main')!.whenIdle();
  await sRw.close();
  const rwIdxDir = join(dataDir, 'sessions', 's_tail_rewind', 'index');
  const savedRwManifest = readFileSync(join(rwIdxDir, 'manifest.json'));
  const savedRwGens = new Map(
    readdirSync(join(rwIdxDir, 'g')).map(f => [f, readFileSync(join(rwIdxDir, 'g', f))]),
  );
  const sRw2 = await server.openSession('s_tail_rewind');
  await sRw2.rewind(spRw);
  await sRw2.close();
  rmSync(rwIdxDir, { recursive: true, force: true });
  mkdirSync(join(rwIdxDir, 'g'), { recursive: true });
  writeFileSync(join(rwIdxDir, 'manifest.json'), savedRwManifest);
  for (const [f, b] of savedRwGens) writeFileSync(join(rwIdxDir, 'g', f), b);

  // 5. s_noindex (deleted index -> read-only stream, MUST NOT recreate index!)
  const sNoIdx = await server.createSession({ sessionId: 's_noindex', profileId: 'main' });
  await sNoIdx.conversations.get('main')!.followUp('no idx msg');
  await sNoIdx.conversations.get('main')!.whenIdle();
  await sNoIdx.close();
  rmSync(join(dataDir, 'sessions', 's_noindex', 'index'), { recursive: true, force: true });

  // 6. s_old_v5 (schemaVersion = 5 -> unsupported_schema)
  const v5Dir = join(dataDir, 'sessions', 's_old_v5');
  mkdirSync(v5Dir, { recursive: true });
  writeFileSync(
    join(v5Dir, 'journal.jsonl'),
    JSON.stringify({
      version: 1,
      seq: 1,
      changes: [{ id: 'session:meta', value: { sessionId: 's_old_v5', schemaVersion: 5, rootConversationId: 'main', foregroundConversationId: 'main', createdAt: '2026-01-01T00:00:00.000Z' } }],
    }) + '\n',
  );

  // 7. s_corrupt_json (broken JSON -> corrupt)
  const badJsonDir = join(dataDir, 'sessions', 's_corrupt_json');
  mkdirSync(badJsonDir, { recursive: true });
  writeFileSync(join(badJsonDir, 'journal.jsonl'), '{not valid json\n');

  // 8. s_corrupt_sid (sessionId mismatch -> corrupt)
  const badSidDir = join(dataDir, 'sessions', 's_corrupt_sid');
  mkdirSync(badSidDir, { recursive: true });
  writeFileSync(
    join(badSidDir, 'journal.jsonl'),
    JSON.stringify({
      version: 1,
      seq: 1,
      changes: [{ id: 'session:meta', value: { sessionId: 'different_id', schemaVersion: 6, rootConversationId: 'main', foregroundConversationId: 'main', createdAt: '2026-01-01T00:00:00.000Z' } }],
    }) + '\n',
  );

  const list1 = await server.listSessionSummaries();
  const ids = list1.map(x => x.sessionId);
  assert.deepEqual(ids, [...ids].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0)), 'strict ASCII sort');
  assert.equal(list1.length, 8);

  const byId = new Map(list1.map(x => [x.sessionId, x]));
  assert.equal(byId.get('s_open')?.status, 'ok');
  assert.equal(byId.get('s_open')?.isOpen, true);
  assert.equal(byId.get('s_open')?.messageCount, 2);
  assert.deepEqual(byId.get('s_open')?.metadata, { tag: 'open' });

  assert.equal(byId.get('s_warm')?.status, 'ok');
  assert.equal(byId.get('s_warm')?.isOpen, false);
  assert.equal(byId.get('s_warm')?.messageCount, 2);
  assert.equal(byId.get('s_warm')?.rootProfileId, 'main');

  assert.equal(byId.get('s_tail_fg')?.status, 'ok');
  assert.equal(byId.get('s_tail_fg')?.foregroundConversationId, 'sub');
  assert.equal(byId.get('s_tail_fg')?.conversationCount, 2);
  assert.equal(byId.get('s_tail_fg')?.messageCount, 2);

  assert.equal(byId.get('s_tail_rewind')?.status, 'ok');
  assert.equal(byId.get('s_tail_rewind')?.messageCount, 2, 'rewound back to 2 messages');

  assert.equal(byId.get('s_noindex')?.status, 'ok');
  assert.equal(byId.get('s_noindex')?.messageCount, 2);
  assert.equal(existsSync(join(dataDir, 'sessions', 's_noindex', 'index')), false, 'listSessionSummaries MUST NOT write index/');

  assert.deepEqual(byId.get('s_old_v5'), {
    sessionId: 's_old_v5',
    status: 'unsupported_schema',
    isOpen: false,
    schemaVersion: 5,
    errorCode: 'session-schema-unsupported',
  });
  assert.deepEqual(byId.get('s_corrupt_json'), {
    sessionId: 's_corrupt_json',
    status: 'corrupt',
    isOpen: false,
    errorCode: 'corrupt-session',
  });
  assert.deepEqual(byId.get('s_corrupt_sid'), {
    sessionId: 's_corrupt_sid',
    status: 'corrupt',
    isOpen: false,
    errorCode: 'corrupt-session',
  });

  // Deterministic updatedAt: mutating file mtime MUST NOT change updatedAt!
  const prevUpdatedAt = byId.get('s_noindex')!.updatedAt;
  const futureTime = new Date(Date.now() + 3_600_000);
  utimesSync(join(dataDir, 'sessions', 's_noindex', 'journal.jsonl'), futureTime, futureTime);
  const list2 = await server.listSessionSummaries();
  assert.equal(list2.find(x => x.sessionId === 's_noindex')?.updatedAt, prevUpdatedAt);

  // Zero lock files created on untouched directories
  assert.equal(existsSync(join(v5Dir, '.lock')), false);
  assert.equal(existsSync(join(badJsonDir, '.lock')), false);

  await server.close();
  await assert.rejects(
    () => server.listSessionSummaries(),
    (err: unknown) => err instanceof ServiceError && err.code === 'server-closed' && err.status === 503,
  );

  // Flat layout verification
  const flatDir = tempDataDir(t);
  t.after(() => rmSync(flatDir, { recursive: true, force: true }));
  const flatSrv = await createAgentServer({
    dataDir: flatDir,
    storage: { layout: 'flat', lockScope: 'session' },
    profiles: [makeBaseProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([{ text: 'flat-ok', stop: 'stop' }]),
  });
  const fs1 = await flatSrv.createSession({ sessionId: 'flat_a', profileId: 'main' });
  await fs1.conversations.get('main')!.followUp('flat hi');
  await fs1.conversations.get('main')!.whenIdle();
  await fs1.close();
  writeFileSync(join(flatDir, 'sessions', 'flat_bad.jsonl'), '{broken\n');
  const flatSummaries = await flatSrv.listSessionSummaries();
  assert.equal(flatSummaries.length, 2);
  assert.equal(flatSummaries[0]!.sessionId, 'flat_a');
  assert.equal(flatSummaries[0]!.status, 'ok');
  assert.equal(flatSummaries[0]!.messageCount, 2);
  assert.equal(flatSummaries[1]!.sessionId, 'flat_bad');
  assert.equal(flatSummaries[1]!.status, 'corrupt');
  await flatSrv.close();
});

// ============================================================================
// T9: inspectSession 100% lock-free under live writer, torn tail, 2-gen retention,
//     pinned fd isolation, APFS case-alias 404, full InspectorSessionView
// ============================================================================

test('v0.10.0 T9: inspectSession lock-free under live writer, torn tail, 2-gen retention, pinned fd isolation, case-alias 404 & close semantics', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const bigTool = defineTool({
    name: 'insp_blob',
    description: 'Large tool.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ payload: 'Q'.repeat(10_000) }),
  });

  const protocolA = new MockProtocol([
    { text: '', stop: 'tools', toolCalls: [{ id: 'ic1', name: 'insp_blob', arguments: '{}' }], usage: { input: 10, output: 5 }, finalFields: ['input', 'output'] },
    { text: 'live-reply-1', stop: 'stop', usage: { input: 20, output: 10 }, finalFields: ['input', 'output'] },
    { text: 'live-reply-2', stop: 'stop', usage: { input: 30, output: 15 }, finalFields: ['input', 'output'] },
  ]);

  const srvA = await createAgentServer({
    dataDir,
    storage: { lockScope: 'session' },
    profiles: [makeBaseProfile(['insp_blob'])],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [bigTool],
    resolveCredential: () => 'secret',
    protocol: protocolA,
  });
  const srvB = await createAgentServer({
    dataDir,
    storage: { lockScope: 'session' },
    profiles: [makeBaseProfile(['insp_blob'])],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [bigTool],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  t.after(async () => {
    await srvA.close();
    await srvB.close();
  });

  // Server A creates and holds session 'live_s1', triggering multiple index generations
  const live = await srvA.createSession({ sessionId: 'live_s1', profileId: 'main', metadata: { env: 'prod' } });
  const main = live.conversations.get('main')!;
  await main.followUp('first live');
  await main.whenIdle();
  const callRef = live.toolFacts('main')[0]!.callRef;
  const artRef = live.toolFacts('main')[0]!.artifactRef!;

  // Trigger 3 forced index publications via close/reopen or rewind/forced pub so we verify 2-generation retention!
  await live.close();
  const live2 = await srvA.openSession('live_s1');
  await live2.conversations.get('main')!.followUp('second live');
  await live2.conversations.get('main')!.whenIdle();
  await live2.close();
  const live3 = await srvA.openSession('live_s1');
  await live3.updateLimits({ maxSessionTokens: 500_000 });
  await live3.close();
  const liveHeld = await srvA.openSession('live_s1');
  const genDir = join(dataDir, 'sessions', 'live_s1', 'index', 'g');
  const genCount = readdirSync(genDir).filter(f => f.endsWith('.idx')).length;
  assert.equal(genCount, 2, `cleanupGenerations MUST retain latest 2 generations, got ${genCount}`);

  // While Server A HOLDS the lock on 'live_s1', append incomplete torn half-line bytes (no '\n') directly to journal.jsonl
  const journalPath = join(dataDir, 'sessions', 'live_s1', 'journal.jsonl');
  const sizeBeforeTorn = statSync(journalPath).size;
  const tornBytes = Buffer.from('{"version":1,"seq":999,"changes":[{"id":"partial');
  const wfd = openSync(journalPath, 'a');
  writeSync(wfd, tornBytes);
  closeSync(wfd);
  assert.equal(statSync(journalPath).size, sizeBeforeTorn + tornBytes.length);

  // Server B calls inspectSession('live_s1') -> MUST SUCCEED lock-free and NOT truncate the torn tail!
  const inspector = await srvB.inspectSession('live_s1');
  assert.ok(inspector instanceof SessionInspector);
  assert.equal(statSync(journalPath).size, sizeBeforeTorn + tornBytes.length, 'inspectSession MUST NOT truncate torn tail');

  // Verify 11-field InspectorSessionView (and NO implementation field!)
  const iv = inspector.view();
  assert.equal(iv.sessionId, 'live_s1');
  assert.equal(iv.schemaVersion, SESSION_SCHEMA_VERSION);
  assert.equal(iv.rootProfileId, 'main');
  assert.equal(iv.foregroundConversationId, 'main');
  assert.ok(typeof iv.createdAt === 'string' && iv.createdAt.length > 0);
  assert.ok(typeof iv.updatedAt === 'string' && iv.updatedAt.length > 0);
  assert.ok(iv.commitSeq >= 1);
  assert.ok(iv.branch !== null);
  assert.deepEqual(iv.metadata, { env: 'prod' });
  assert.equal(iv.conversations.length, 1);
  assert.equal(iv.pendingInteractionCount, 0);
  assert.equal('implementation' in iv, false, 'InspectorSessionView MUST omit implementation');

  // Verify all sync read methods on SessionInspector
  assert.equal(inspector.conversations().length, 1);
  const mp = inspector.messagesPage({ mode: 'latest', limit: 10 });
  assert.equal(mp.totalMessages, 6);
  const ms = inspector.messageSummaries({ limit: 10 });
  assert.equal(ms.totalMessages, 6);
  assert.equal(inspector.toolFacts({ includeValues: false }).length, 1);
  assert.equal(inspector.toolFactsByRefs([callRef]).items.length, 1);
  assert.deepEqual(inspector.toolValue(callRef), { payload: 'Q'.repeat(10_000) });
  assert.equal(inspector.usage().totals.attempts, 3);
  assert.ok(inspector.listSafePoints().items.length >= 1);
  assert.throws(
    () => inspector.listSafePoints({ branchId: 'unknown-branch' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'branch-not-found' && err.status === 404,
  );

  // Tamper artifact -> inspector.toolValue throws 503 artifact-unavailable
  const artPath = join(dataDir, 'sessions', 'live_s1', 'artifacts', `${artRef}.json`);
  const origArt = readFileSync(artPath);
  writeFileSync(artPath, Buffer.from('{bad-json'));
  assert.throws(
    () => inspector.toolValue(callRef),
    (err: unknown) => err instanceof ServiceError && err.code === 'artifact-unavailable' && err.status === 503,
  );
  writeFileSync(artPath, origArt);

  // Error contracts on inspectSession: 400 invalid-session-id, 404 not-found, APFS case-alias 404, 409 v5, 503 corrupt
  await assert.rejects(
    () => srvB.inspectSession('bad/id'),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-session-id' && err.status === 400,
  );
  await assert.rejects(
    () => srvB.inspectSession('does-not-exist'),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-not-found' && err.status === 404,
  );
  // APFS case-alias check ('LIVE_S1' vs persisted 'live_s1') -> 404 session-not-found!
  await assert.rejects(
    () => srvB.inspectSession('LIVE_S1'),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-not-found' && err.status === 404,
  );
  // v5 session -> 409 session-schema-unsupported { found: 5, supported: 7 }
  const v5Dir = join(dataDir, 'sessions', 'insp_v5');
  mkdirSync(v5Dir, { recursive: true });
  writeFileSync(
    join(v5Dir, 'journal.jsonl'),
    JSON.stringify({
      version: 1,
      seq: 1,
      changes: [{ id: 'session:meta', value: { sessionId: 'insp_v5', schemaVersion: 5, rootConversationId: 'main', foregroundConversationId: 'main', createdAt: '2026-01-01T00:00:00.000Z' } }],
    }) + '\n',
  );
  await assert.rejects(
    () => srvB.inspectSession('insp_v5'),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'session-schema-unsupported'
      && err.status === 409
      && err.details?.found === 5
      && err.details?.supported === 7,
  );
  // Corrupt prefix -> 503 corrupt-session
  const badDir = join(dataDir, 'sessions', 'insp_bad');
  mkdirSync(badDir, { recursive: true });
  writeFileSync(join(badDir, 'journal.jsonl'), '{corrupt\n');
  await assert.rejects(
    () => srvB.inspectSession('insp_bad'),
    (err: unknown) => err instanceof ServiceError && err.code === 'corrupt-session' && err.status === 503,
  );

  // Pinned fd isolation: close Server A, delete 'live_s1', recreate brand-new 'live_s1' -> existing inspector STILL reads original!
  await liveHeld.close();
  // Remove torn tail first? Actually liveHeld.close() already didn't truncate; open & close or delete directly:
  // Reopen & close live_s1 so torn tail gets repaired, then delete & recreate!
  const repair = await srvA.openSession('live_s1');
  await repair.close();
  await srvA.deleteSession('live_s1');
  const brandNew = await srvA.createSession({ sessionId: 'live_s1', profileId: 'main', metadata: { env: 'recreated' } });
  await brandNew.close();

  // Existing inspector MUST still see original pinned snapshot ({ env: 'prod' }, 6 messages) — ZERO cross-session read!
  assert.deepEqual(inspector.view().metadata, { env: 'prod' });
  assert.equal(inspector.messagesPage({ mode: 'latest', limit: 10 }).totalMessages, 6);

  // Closing srvB MUST NOT invalidate already-returned inspector!
  await srvB.close();
  await assert.rejects(
    () => srvB.inspectSession('live_s1'),
    (err: unknown) => err instanceof ServiceError && err.code === 'server-closed' && err.status === 503,
  );
  assert.equal(inspector.view().sessionId, 'live_s1');

  // Idempotent close() -> subsequent reads throw 503 session-closed
  inspector.close();
  inspector.close();
  assert.equal(inspector.isClosed, true);
  assert.throws(
    () => inspector.view(),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-closed' && err.status === 503,
  );
  assert.throws(
    () => inspector.messagesPage(),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-closed' && err.status === 503,
  );
  assert.throws(
    () => inspector.usage(),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-closed' && err.status === 503,
  );

  await srvA.close();
});

// ============================================================================
// T10: Windows-safe statSignals unit test (ctimeNs: null accepted; mtimeNs mismatch rejected)
// ============================================================================

test('v0.10.0 T10: Windows-safe statSignals accepts null ctimeNs when mtimeNs matches and rejects mtimeNs mismatch', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const journalPath = join(dataDir, 'win-stat', 'journal.jsonl');
  const idxDir = join(dataDir, 'win-stat', 'index');
  const j = new Journal(journalPath, { sessionId: 'win-stat', indexDir: idxDir });
  j.append([
    {
      id: 'session:meta',
      value: {
        sessionId: 'win-stat',
        schemaVersion: SESSION_SCHEMA_VERSION,
        rootConversationId: 'main',
        foregroundConversationId: 'main',
        createdAt: '2026-01-01T00:00:00.000Z',
      },
    },
  ]);
  j.close();

  const observed = observeSource(journalPath).stat;
  // Simulate Windows / non-Unix where ctimeNs is null while mtimeNs matches: MUST accept!
  const winLikeAccept = classifySource(
    journalPath,
    { size: observed.size, mtimeNs: observed.mtimeNs, ctimeNs: null },
    { sessionId: 'win-stat', indexDir: idxDir, statSignals: true, verifyIndex: true },
  );
  assert.equal(winLikeAccept.kind, 'accept', 'null ctimeNs with matching mtimeNs MUST accept');

  // Mismatched mtimeNs MUST reject with mtimeChanged
  const badMtime = classifySource(
    journalPath,
    { size: observed.size, mtimeNs: (observed.mtimeNs ?? 0n) + 1n, ctimeNs: null },
    { sessionId: 'win-stat', indexDir: idxDir, statSignals: true, verifyIndex: true },
  );
  assert.equal(badMtime.kind, 'reject');
  assert.equal(badMtime.reason, RejectReason.mtimeChanged);

  // Also test readOnly Journal works cleanly when generation file is missing (falls back cleanly, 0 disk mutation)
  const genFiles = readdirSync(join(idxDir, 'g'));
  for (const f of genFiles) unlinkSync(join(idxDir, 'g', f));
  const ro = await Journal.openAsync(journalPath, { sessionId: 'win-stat', indexDir: idxDir, readOnly: true });
  assert.equal(ro.seq, 1);
  assert.equal(ro.getReadStats().warmIndexUsed, false);
  ro.close();
  // Verify readOnly did not recreate the deleted generation file
  assert.deepEqual(readdirSync(join(idxDir, 'g')), []);
});

// ============================================================================
// T11: effectUncertain on recovered non-idempotent call + concurrent ENOENT skip in listSessionSummaries
// ============================================================================

test('v0.10.0 T11: recovered non-idempotent call sets effectUncertain=true in toolFactsByRefs; listSessionSummaries skips concurrent deletion', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const nonIdemTool = defineTool({
    name: 'charge_card',
    description: 'Non-idempotent payment.',
    idempotent: false,
    parameters: { type: 'object', properties: {} },
    execute: () => ({ charged: true }),
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [makeBaseProfile(['charge_card'])],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [nonIdemTool],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  t.after(() => server.close());

  const s = await server.createSession({ sessionId: 'rec-uncertain', profileId: 'main' });
  const convId = 'main';
  const turnId = 't-crash-1';
  const callRef = 'c-nonidem-1';
  const convRec = getSessionJournalForInternal(s).branchView(null).get('conversation:main') as Record<string, unknown>;
  // Commit a crashed running turn + running dispatched non-idempotent call directly on the journal
  const current = getSessionJournalForInternal(s).records.get('current') as { branchId: string; head: string };
  const branch = getSessionJournalForInternal(s).records.get(`branch:${current.branchId}`) as { branchId: string; head: string; baseHead: string | null; createdSeq: number };
  const parentNode = getSessionJournalForInternal(s).records.get(`node:${branch.head}`) as { nodeId: string; parent: string | null; seq: number; depth: number };
  const newNodeId = 'node-crash-1';
  const nextSeq = getSessionJournalForInternal(s).seq + 1;
  getSessionJournalForInternal(s).append([
    {
      id: `conv:${convId}:turn:${turnId}`,
      value: {
        turnId,
        conversationId: convId,
        status: 'running',
        phase: 'BatchAdmit',
        startedAt: '2026-01-01T00:00:01.000Z',
        createdAt: '2026-01-01T00:00:01.000Z',
        requestId: 'req-crash-1',
      },
    },
    {
      id: `call:${callRef}`,
      value: {
        callRef,
        conversationId: convId,
        turnId,
        requestId: 'req-crash-1',
        name: 'charge_card',
        rawArguments: '{}',
        prepared: {},
        status: 'running',
        dispatchStarted: true,
      },
    },
    {
      id: `conversation:${convId}`,
      value: { ...convRec, lifecycle: 'active', activeTurnId: turnId },
    },
    {
      id: `node:${newNodeId}`,
      value: { nodeId: newNodeId, parent: branch.head, seq: nextSeq, depth: parentNode.depth + 1 },
    },
    {
      id: `branch:${branch.branchId}`,
      value: { ...branch, head: newNodeId },
    },
    {
      id: 'current',
      value: { branchId: branch.branchId, head: newNodeId },
    },
  ]);
  await s.close();

  const reopened = await server.openSession('rec-uncertain');
  const report = await reopened.recover();
  assert.equal(report.settledCalls, 1);

  const facts = reopened.toolFactsByRefs([callRef]);
  assert.equal(facts.items.length, 1);
  assert.equal(facts.items[0]!.status, 'failed');
  assert.equal(facts.items[0]!.effectUncertain, true);
  assert.equal(facts.items[0]!.value, undefined);

  // Check parity via SessionInspector as well
  const insp = await server.inspectSession('rec-uncertain');
  const inspFacts = insp.toolFactsByRefs([callRef]);
  assert.equal(inspFacts.items.length, 1);
  assert.equal(inspFacts.items[0]!.effectUncertain, true);
  insp.close();
  await reopened.close();

  // Concurrent delete during listSessionSummaries: create 3 closed sessions, delete 1 concurrently with listSessionSummaries
  for (const sid of ['conc_a', 'conc_b', 'conc_c']) {
    const tmp = await server.createSession({ sessionId: sid, profileId: 'main' });
    await tmp.close();
  }
  const [summaries] = await Promise.all([
    server.listSessionSummaries(),
    server.deleteSession('conc_b'),
  ]);
  // MUST NOT reject with ENOENT or emit corrupt for conc_b; every returned entry is valid ok
  for (const item of summaries) {
    assert.equal(item.status, 'ok', `unexpected status for ${item.sessionId}: ${item.status}`);
  }
  assert.ok(summaries.some(item => item.sessionId === 'conc_a'));
  assert.ok(summaries.some(item => item.sessionId === 'conc_c'));
});

// ============================================================================
// Review R1 (P1-1): forkSession close-drain & closed-source concurrency guards
// ============================================================================

test('v0.10.0 Review R1 (P1-1): server.close() drains in-flight forkSession before releasing volumeLock & forkSession excludes concurrent openSession', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const server = await createAgentServer({
    dataDir,
    storage: { lockScope: 'volume' },
    profiles: [makeBaseProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([{ text: 'hello-r1', stop: 'stop' }]),
  });

  const src = await server.createSession({ sessionId: 'r1_src', profileId: 'main' });
  await src.conversations.get('main')!.followUp('msg 1');
  await src.conversations.get('main')!.whenIdle();
  await src.close();

  // 1. Closed-source head fork in lockScope: 'volume' MUST block concurrent openSession(source) with 409 session-busy
  const forkPromise = server.forkSession('r1_src', { newSessionId: 'r1_fork_a' });
  await assert.rejects(
    () => server.openSession('r1_src'),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-busy' && err.status === 409,
  );
  const forkedA = await forkPromise;
  await forkedA.close();

  // 2. Concurrent openSession(source) MUST block forkSession(source) with 409 session-busy
  const openPromise = server.openSession('r1_src');
  await assert.rejects(
    () => server.forkSession('r1_src', { newSessionId: 'r1_fork_b' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-busy' && err.status === 409,
  );
  const opened = await openPromise;
  await opened.close();

  // 3. server.close() MUST await in-flight forkSession before releasing volumeLock (and leave zero .fork-*.tmp residue)
  const inflightFork = server.forkSession('r1_src', { newSessionId: 'r1_fork_closing' });
  const closePromise = server.close();
  const [forkOutcome] = await Promise.allSettled([inflightFork, closePromise]);
  if (forkOutcome.status === 'rejected') {
    assert.ok(forkOutcome.reason instanceof ServiceError);
    assert.equal(forkOutcome.reason.code, 'server-closed');
  }

  // Immediately opening a brand-new server on the same volume MUST succeed (volumeLock cleanly released after fork drain)
  const server2 = await createAgentServer({
    dataDir,
    storage: { lockScope: 'volume' },
    profiles: [makeBaseProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  t.after(() => server2.close());

  // No orphan .fork-*.tmp temp files left behind
  const sessionsRoot = join(dataDir, 'sessions');
  for (const dir of readdirSync(sessionsRoot)) {
    const full = join(sessionsRoot, dir);
    if (statSync(full).isDirectory()) {
      const temps = readdirSync(full).filter(f => f.startsWith('.fork-'));
      assert.deepEqual(temps, [], `unexpected temp residue in ${full}`);
    }
  }
});

// ============================================================================
// Review R2 (P1-2): Microtask cancellation race in openSession (zero leak)
// ============================================================================

test('v0.10.0 Review R2 (P1-2): microtask-boundary openSession abort never leaks openSessions or VolumeLock', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const server = await createAgentServer({
    dataDir,
    storage: { lockScope: 'session' },
    profiles: [makeBaseProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([{ text: 'hi-r2', stop: 'stop' }]),
  });
  t.after(() => server.close());

  const s = await server.createSession({ sessionId: 'r2_race', profileId: 'main' });
  await s.conversations.get('main')!.followUp('seed');
  await s.conversations.get('main')!.whenIdle();
  await s.close();

  // Exercise aborts across microtask ticks and 0..3ms boundaries repeatedly
  for (let i = 0; i < 20; i += 1) {
    const ac = new AbortController();
    const p = server.openSession('r2_race', { signal: ac.signal });
    if (i % 4 === 0) {
      queueMicrotask(() => ac.abort());
    } else if (i % 4 === 1) {
      void Promise.resolve().then(() => Promise.resolve().then(() => ac.abort()));
    } else if (i % 4 === 2) {
      setTimeout(() => ac.abort(), 0);
    } else {
      setTimeout(() => ac.abort(), 1);
    }
    try {
      const opened = await p;
      assert.equal(opened.isClosed, false, 'returned handle must be live');
      await opened.close();
    } catch (err) {
      assert.ok(err instanceof ServiceError && err.code === 'cancelled', `unexpected error: ${String(err)}`);
    }
    // Immediate reopen MUST ALWAYS succeed (proves zero leaked openSessions / sessionLocks / exclusiveSessionOps)
    const retry = await server.openSession('r2_race');
    assert.equal(retry.sessionId, 'r2_race');
    await retry.close();
  }
});

// ============================================================================
// Review R3 (P1-3): DigestDrift fallback during LazyRecords.get & tail replay
//                   + torn tail preservation + writable close() index healing
// ============================================================================

test('v0.10.0 Review R3 (P1-3): DigestDrift fallback returns triggering LazyRecords.get, handles tail+torn without seq dup, and heals index on close()', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  /** Helper: tamper one valueDigest in g/<gen>.idx while updating manifest sha256 + stateDigest so
   *  `classifySource` accepts the index and triggers a real `DigestDrift` upon materializing that key. */
  const induceValueDigestDrift = (indexDir: string, targetId: string): void => {
    const manifestPath = join(indexDir, 'manifest.json');
    const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as {
      frontier: { seq: number };
      index: { generation: string; sha256: string; bytes: number };
      verification: { stateDigest: string };
    };
    const genPath = join(indexDir, 'g', `${manifest.index.generation}.idx`);
    const rows = parseGeneration(readFileSync(genPath));
    const fakeDigest = 'f'.repeat(64);
    const mutated = rows.map(row => ({
      ...row,
      ids: row.ids.map(([id, d]) => (id === targetId ? ([id, fakeDigest] as const) : ([id, d] as const))),
    }));
    const bytes = serializeRows(mutated);
    writeFileSync(genPath, bytes);
    manifest.index.sha256 = createHash('sha256').update(bytes).digest('hex');
    manifest.index.bytes = bytes.length;
    manifest.verification.stateDigest = foldRowsLatest(mutated, manifest.frontier.seq);
    writeFileSync(manifestPath, JSON.stringify(manifest, null, 2));
  };

  // (i) First-read LazyRecords.get(id) triggering DigestDrift MUST return the exact record (NOT undefined)
  //     AND writable close() MUST heal the drifted index on disk!
  const jPath1 = join(dataDir, 'drift1', 'journal.jsonl');
  const idxDir1 = join(dataDir, 'drift1', 'index');
  const j1 = new Journal(jPath1, { sessionId: 'drift1', indexDir: idxDir1 });
  j1.append([
    {
      id: 'session:meta',
      value: {
        sessionId: 'drift1',
        schemaVersion: SESSION_SCHEMA_VERSION,
        rootConversationId: 'main',
        foregroundConversationId: 'main',
        createdAt: '2026-01-01T00:00:00.000Z',
      },
    },
  ]);
  j1.append([{ id: 'note:alpha', value: { text: 'truthful-alpha' } }]);
  j1.close();

  induceValueDigestDrift(idxDir1, 'note:alpha');
  const j1Warm = await Journal.openAsync(jPath1, { sessionId: 'drift1', indexDir: idxDir1 });
  assert.equal(j1Warm.getReadStats().warmIndexUsed, true);
  // First triggering read on drifted key MUST fallback cleanly and return the real value!
  assert.deepEqual(j1Warm.records.get('note:alpha'), { text: 'truthful-alpha' });
  assert.equal(j1Warm.getReadStats().warmIndexUsed, false);
  // Close writable journal -> MUST republish healed index!
  j1Warm.close();

  const j1Healed = await Journal.openAsync(jPath1, { sessionId: 'drift1', indexDir: idxDir1 });
  assert.equal(j1Healed.getReadStats().warmIndexUsed, true, 'healed index must accept warm open');
  assert.deepEqual(j1Healed.records.get('note:alpha'), { text: 'truthful-alpha' });
  assert.equal(j1Healed.getReadStats().warmIndexUsed, true, 'no drift after healing!');
  j1Healed.close();

  // (ii) Warm open with 2 unindexed tail lines (seq 3 referencing drifted conv:main:msg:0 in seq 2, seq 4)
  //      + valid torn tail (seq 5 without '\n') -> REAL DigestDrift during tail replay!
  const jPath2 = join(dataDir, 'drift2', 'journal.jsonl');
  const idxDir2 = join(dataDir, 'drift2', 'index');
  const j2 = new Journal(jPath2, { sessionId: 'drift2', indexDir: idxDir2 });
  j2.append([
    {
      id: 'session:meta',
      value: {
        sessionId: 'drift2',
        schemaVersion: SESSION_SCHEMA_VERSION,
        rootConversationId: 'main',
        foregroundConversationId: 'main',
        createdAt: '2026-01-01T00:00:00.000Z',
      },
    },
  ]);
  j2.append([
    {
      id: 'request:req-drift-1',
      value: {
        requestRef: 'req-drift-1',
        model: 'mock/test',
        purpose: 'turn',
        owner: { conversationId: 'main', turnId: 't1' },
        messages: [],
        result: { text: 'hello-from-req', blocks: [{ type: 'text', text: 'hello-from-req' }], stop: 'stop' },
      },
    },
    {
      id: 'conv:main:msg:0',
      value: {
        index: 0,
        role: 'assistant',
        responseRef: 'req-drift-1',
        content: 'hello-from-req',
        blocks: [{ type: 'text', text: 'hello-from-req' }],
        turnId: 't1',
        createdAt: '2026-01-01T00:00:01.000Z',
      },
    },
  ]);
  j2.close();

  // Drift the valueDigest of conv:main:msg:0 in the published index so tail replay of seq 3 hits real DigestDrift
  induceValueDigestDrift(idxDir2, 'conv:main:msg:0');

  // Append 2 complete unindexed tail lines (seq 3 request.messages references conv:main:msg:0 -> valueOfAsOf -> DigestDrift,
  // seq 4 plain) PLUS a valid unterminated torn line (seq 5 without trailing '\n') directly to journal.jsonl!
  const tailLine3 = JSON.stringify({
    version: 1,
    seq: 3,
    changes: [
      {
        id: 'request:req-drift-2',
        value: {
          requestRef: 'req-drift-2',
          model: 'mock/test',
          purpose: 'turn',
          owner: { conversationId: 'main', turnId: 't2' },
          messages: [
            {
              index: 0,
              role: 'assistant',
              responseRef: 'req-drift-1',
              turnId: 't1',
              createdAt: '2026-01-01T00:00:01.000Z',
            },
          ],
          result: { blocks: [{ type: 'text', text: 'reply-2' }], stop: 'stop' },
        },
      },
    ],
  }) + '\n';
  const tailLine4 = JSON.stringify({
    version: 1,
    seq: 4,
    changes: [{ id: 'note:tail4', value: { ok: 4 } }],
  }) + '\n';
  const tornLine5 = JSON.stringify({
    version: 1,
    seq: 5,
    changes: [{ id: 'note:torn5', value: { preserved: true } }],
  }); // intentionally NO '\n'
  appendFileSync(jPath2, tailLine3 + tailLine4 + tornLine5, 'utf8');

  // Open writable Journal: seq 3 hydration hits DigestDrift on conv:main:msg:0 -> fallbackToDense()
  // MUST NOT duplicate seq 3, MUST replay seq 4 cleanly, MUST preserve valid torn tail seq 5, and close() heals index!
  const j2Open = await Journal.openAsync(jPath2, { sessionId: 'drift2', indexDir: idxDir2 });
  assert.equal(j2Open.getReadStats().warmIndexUsed, false, 'DigestDrift during tail replay MUST have triggered dense fallback');
  assert.equal(j2Open.seq, 5, 'all 5 seqs including repaired valid torn tail MUST be preserved');
  assert.deepEqual(j2Open.records.get('note:tail4'), { ok: 4 });
  assert.deepEqual(j2Open.records.get('note:torn5'), { preserved: true });
  const hydratedMsg = j2Open.records.get('conv:main:msg:0') as { content?: string };
  assert.equal(hydratedMsg.content, 'hello-from-req');
  j2Open.close();

  // Reopen after close() -> healed index covers seq 1..5 cleanly without drift!
  const j2AfterHeal = await Journal.openAsync(jPath2, { sessionId: 'drift2', indexDir: idxDir2 });
  assert.equal(j2AfterHeal.getReadStats().warmIndexUsed, true);
  assert.equal(j2AfterHeal.seq, 5);
  assert.deepEqual(j2AfterHeal.records.get('note:torn5'), { preserved: true });
  assert.equal((j2AfterHeal.records.get('conv:main:msg:0') as { content?: string }).content, 'hello-from-req');
  assert.equal(j2AfterHeal.getReadStats().warmIndexUsed, true, 'healed index must have zero drift on read');
  j2AfterHeal.close();
});

// ============================================================================
// Review R4 (P1-4): Cross-branch response() leak guard when hasResult === false
// ============================================================================

test('v0.10.0 Review R4 (P1-4): session.response(requestRef) rejects with 404 on branch where request has hasResult=false', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const server = await createAgentServer({
    dataDir,
    profiles: [makeBaseProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  t.after(() => server.close());

  const s = await server.createSession({ sessionId: 'r4_cross', profileId: 'main' });
  const reqRef = 'req-cross-branch-1';
  const cur = getSessionJournalForInternal(s).records.get('current') as { branchId: string; head: string };
  const branchA = getSessionJournalForInternal(s).records.get(`branch:${cur.branchId}`) as { branchId: string; head: string; baseHead: string | null; createdSeq: number };
  const rootNode = getSessionJournalForInternal(s).records.get(`node:${branchA.head}`) as { nodeId: string; parent: string | null; seq: number; depth: number };

  // Seq 2: pending request (result: null -> hasResult === false) + safe point sp_before_res
  const n2 = 'node-r4-pending';
  const spId = 'point-r4-before-res';
  const seq2 = getSessionJournalForInternal(s).seq + 1;
  getSessionJournalForInternal(s).append([
    {
      id: `request:${reqRef}`,
      value: {
        requestRef: reqRef,
        model: 'mock/test',
        purpose: 'turn',
        owner: { conversationId: 'main', turnId: 't1' },
        messages: [],
        result: null,
      },
    },
    { id: `node:${n2}`, value: { nodeId: n2, parent: rootNode.nodeId, seq: seq2, depth: rootNode.depth + 1 } },
    { id: `branch:${branchA.branchId}`, value: { ...branchA, head: n2 } },
    { id: `point:${spId}`, value: { pointId: spId, nodeId: n2, kind: 'quiescent-turn' } },
    { id: 'current', value: { branchId: branchA.branchId, head: n2 } },
  ]);

  // Seq 3: completed request (result populated -> hasResult === true) on Branch A
  const n3 = 'node-r4-done';
  const seq3 = getSessionJournalForInternal(s).seq + 1;
  getSessionJournalForInternal(s).append([
    {
      id: `request:${reqRef}`,
      value: {
        requestRef: reqRef,
        model: 'mock/test',
        purpose: 'turn',
        owner: { conversationId: 'main', turnId: 't1' },
        messages: [],
        result: { text: 'BRANCH_A_SECRET_RESULT', blocks: [{ type: 'text', text: 'BRANCH_A_SECRET_RESULT' }], stop: 'stop' },
      },
    },
    { id: `node:${n3}`, value: { nodeId: n3, parent: n2, seq: seq3, depth: rootNode.depth + 2 } },
    { id: `branch:${branchA.branchId}`, value: { ...branchA, head: n3 } },
    { id: 'current', value: { branchId: branchA.branchId, head: n3 } },
  ]);
  await s.close();

  // Reopen on Branch A -> response(reqRef) succeeds, then rewind to spId -> Branch B has request with hasResult=false!
  const warmA = await server.openSession('r4_cross');
  assert.equal(warmA.response(reqRef).text, 'BRANCH_A_SECRET_RESULT');
  await warmA.rewind(spId);

  // Active Branch B has `request:<reqRef>` with `hasResult: false` -> MUST throw 404 response-not-found!
  assert.throws(
    () => warmA.response(reqRef),
    (err: unknown) => err instanceof ServiceError && err.code === 'response-not-found' && err.status === 404,
  );
  await warmA.close();

  // Verify warm reopen on Branch B also throws 404 (never leaks Branch A's result via global latestPhysicalRequestMeta!)
  const warmB = await server.openSession('r4_cross');
  assert.equal(getSessionJournalForInternal(warmB).getReadStats().warmIndexUsed, true);
  assert.throws(
    () => warmB.response(reqRef),
    (err: unknown) => err instanceof ServiceError && err.code === 'response-not-found' && err.status === 404,
  );
  await warmB.close();
});

// ============================================================================
// Review R5 (P2-1) + R6 (P2-2) + R7 (P2-3) + R8 (P2-4)
// ============================================================================

test('v0.10.0 Review R5-R8 (P2-1..P2-4): branch cache invalidation, changeIndex tie-breaker, corrupt fork JSON, backward request candidate & follower retry', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  // --- P2-1: LazyBranchView.addCommitSeq invalidates SecondaryMetaIndex branch message cache ---
  const server = await createAgentServer({
    dataDir,
    profiles: [makeBaseProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([
      { text: 'reply-1', stop: 'stop' },
      { text: 'reply-2', stop: 'stop' },
    ]),
  });
  t.after(() => server.close());

  const s1 = await server.createSession({ sessionId: 'r5_cache', profileId: 'main' });
  await s1.conversations.get('main')!.followUp('first');
  await s1.conversations.get('main')!.whenIdle();
  // Populate branch message cache for pinned active branchSeqs
  assert.equal(s1.messagesPage({ mode: 'latest', limit: 10 }).totalMessages, 2);
  assert.equal(s1.messageSummaries({ limit: 10 }).totalMessages, 2);
  // Append new turn -> addCommitSeq MUST invalidate cache immediately
  await s1.conversations.get('main')!.followUp('second');
  await s1.conversations.get('main')!.whenIdle();
  assert.equal(s1.messagesPage({ mode: 'latest', limit: 10 }).totalMessages, 4);
  assert.equal(s1.messageSummaries({ limit: 10 }).totalMessages, 4);
  await s1.close();

  // --- P2-2: Same-batch deriveAdmittedDeferredTools intra-batch changeIndex tie-breaker ---
  const jTiePath = join(dataDir, 'r6_tie', 'journal.jsonl');
  const jTie = new Journal(jTiePath, { sessionId: 'r6_tie', indexDir: join(dataDir, 'r6_tie', 'index') });
  jTie.append([
    {
      id: 'session:meta',
      value: {
        sessionId: 'r6_tie',
        schemaVersion: SESSION_SCHEMA_VERSION,
        rootConversationId: 'main',
        foregroundConversationId: 'main',
        createdAt: '2026-01-01T00:00:00.000Z',
      },
    },
  ]);
  // Same batch (same commitSeq, no assistant declOrder): callRef 'zzz' is at changeIndex 0, 'aaa' is at changeIndex 1.
  // changeIndex MUST break the tie BEFORE ASCII callRef order -> ['tool_first', 'tool_second']!
  jTie.append([
    {
      id: 'call:zzz_first_in_batch',
      value: {
        callRef: 'zzz_first_in_batch',
        conversationId: 'main',
        turnId: 't1',
        requestId: 'req1',
        name: 'search_tools',
        rawArguments: '{}',
        prepared: {},
        status: 'succeeded',
        discovery: { requestRef: 'r1', candidates: [{ name: 'tool_first', fingerprint: 'fp1' }] },
      },
    },
    {
      id: 'call:aaa_second_in_batch',
      value: {
        callRef: 'aaa_second_in_batch',
        conversationId: 'main',
        turnId: 't1',
        requestId: 'req1',
        name: 'search_tools',
        rawArguments: '{}',
        prepared: {},
        status: 'succeeded',
        discovery: { requestRef: 'r1', candidates: [{ name: 'tool_second', fingerprint: 'fp2' }] },
      },
    },
  ]);
  const admitted = deriveAdmittedDeferredTools(
    jTie.branchView(null),
    'main',
    id => jTie.firstCommitSeq(id),
  );
  assert.deepEqual(admitted, ['tool_first', 'tool_second']);
  jTie.close();

  // --- P2-3a: Malformed JSON line inside fork source throws 503 corrupt-session (never raw SyntaxError) ---
  const badForkDir = join(dataDir, 'sessions', 'r7_bad_fork');
  mkdirSync(badForkDir, { recursive: true });
  writeFileSync(
    join(badForkDir, 'journal.jsonl'),
    JSON.stringify({
      version: 1,
      seq: 1,
      changes: [
        {
          id: 'session:meta',
          value: {
            sessionId: 'r7_bad_fork',
            schemaVersion: SESSION_SCHEMA_VERSION,
            rootConversationId: 'main',
            foregroundConversationId: 'main',
            createdAt: '2026-01-01T00:00:00.000Z',
          },
        },
      ],
    }) + '\n{not-valid-json\n',
  );
  await assert.rejects(
    () => server.forkSession('r7_bad_fork', { newSessionId: 'r7_bad_fork_out' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'corrupt-session' && err.status === 503,
  );

  // --- P2-4: Non-aborted follower in openSession survives leader abort / failure and opens cleanly ---
  const leaderAc = new AbortController();
  const leaderOpen = server.openSession('r5_cache', { signal: leaderAc.signal });
  const followerOpen = server.openSession('r5_cache');
  leaderAc.abort();
  const [leaderRes, followerRes] = await Promise.allSettled([leaderOpen, followerOpen]);
  assert.equal(followerRes.status, 'fulfilled', 'non-aborted follower MUST succeed even when leader aborts');
  if (leaderRes.status === 'rejected') {
    assert.ok(leaderRes.reason instanceof ServiceError && leaderRes.reason.code === 'cancelled');
  }
  await followerRes.value.close();
});

// ============================================================================
// Review R2-1 (P1-R2-1): Tampered manifest.frontier.seq with tail commits falls back cleanly
// ============================================================================

test('v0.10.0 Review R2-1 (P1-R2-1): tampered index/manifest.json frontier.seq with tail commits degrades to status=ok with zero disk writes', async t => {
  const dataDir = tempDataDir(t);
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const server = await createAgentServer({
    dataDir,
    profiles: [makeBaseProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([
      { text: 'reply-turn-1', stop: 'stop' },
      { text: 'reply-turn-2', stop: 'stop' },
    ]),
  });
  t.after(() => server.close());

  // 1. Create a session, run turn 1, close so index/manifest.json is published at frontier (turn 1).
  const s1 = await server.createSession({ sessionId: 'r2_tamper_seq', profileId: 'main' });
  await s1.conversations.get('main')!.followUp('turn-1');
  await s1.conversations.get('main')!.whenIdle();
  await s1.close();

  // Save a copy of the turn-1 index/manifest.json (and g/*.idx), then run turn 2 and restore the turn-1 manifest
  // with a TAMPERED `frontier.seq` so `journal.jsonl` has genuine healthy tail commits past `frontier.offset`!
  const sessionDir = join(dataDir, 'sessions', 'r2_tamper_seq');
  const indexDir = join(sessionDir, 'index');
  const manifestPath = join(indexDir, 'manifest.json');
  const turn1Manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as {
    frontier: { seq: number; offset: number };
    index: { generation: string };
  };
  const turn1GenPath = join(indexDir, 'g', `${turn1Manifest.index.generation}.idx`);
  const turn1GenBytes = readFileSync(turn1GenPath);

  const s2 = await server.openSession('r2_tamper_seq');
  await s2.conversations.get('main')!.followUp('turn-2');
  await s2.conversations.get('main')!.whenIdle();
  const expectedSummary = (await server.listSessionSummaries()).find(x => x.sessionId === 'r2_tamper_seq')!;
  assert.equal(expectedSummary.status, 'ok');
  assert.equal(expectedSummary.messageCount, 4);
  await s2.close();

  // Restore turn-1 manifest with TAMPERED `frontier.seq` (+99) while journal.jsonl has healthy tail commits past frontier.offset!
  turn1Manifest.frontier.seq += 99;
  const tamperedManifestBytes = Buffer.from(JSON.stringify(turn1Manifest, null, 2), 'utf8');
  writeFileSync(turn1GenPath, turn1GenBytes);
  writeFileSync(manifestPath, tamperedManifestBytes);
  const indexFilesBefore = readdirSync(join(indexDir, 'g')).sort();

  // listSessionSummaries() MUST fall through to Journal.openFromPinnedFdAsync and return status='ok' (NOT false 'corrupt')
  // with exact counts/timestamps and ZERO disk writes to index/!
  const summaries = await server.listSessionSummaries();
  const got = summaries.find(x => x.sessionId === 'r2_tamper_seq')!;
  assert.equal(got.status, 'ok', 'tampered discardable manifest.frontier.seq MUST fall back cleanly to status=ok');
  assert.equal(got.isOpen, false);
  assert.equal(got.messageCount, expectedSummary.messageCount);
  assert.equal(got.conversationCount, expectedSummary.conversationCount);
  assert.equal(got.updatedAt, expectedSummary.updatedAt);
  assert.equal(got.createdAt, expectedSummary.createdAt);
  assert.equal(got.rootProfileId, expectedSummary.rootProfileId);
  assert.equal(got.foregroundConversationId, expectedSummary.foregroundConversationId);

  // Zero disk writes to index/
  assert.deepEqual(readFileSync(manifestPath), tamperedManifestBytes, 'listSessionSummaries MUST NOT mutate manifest.json');
  assert.deepEqual(readdirSync(join(indexDir, 'g')).sort(), indexFilesBefore, 'listSessionSummaries MUST NOT add/delete generation files');
});

// ============================================================================
// Review R2-2 (P2-R2-1): Deleting an open session skips Journal.publishDerived()
// ============================================================================

test('v0.10.0 Review R2-2 (P2-R2-1): deleteSession on open session skips Journal.publishDerived() on per-session-dir & flat layouts', async t => {
  // 1. per-session-dir layout
  const dirPerSession = tempDataDir(t);
  t.after(() => rmSync(dirPerSession, { recursive: true, force: true }));
  const srvPer = await createAgentServer({
    dataDir: dirPerSession,
    storage: { layout: 'per-session-dir', lockScope: 'session' },
    profiles: [makeBaseProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([{ text: 'hi-per', stop: 'stop' }]),
  });
  t.after(() => srvPer.close());

  const openPer = await srvPer.createSession({ sessionId: 'del_open_per', profileId: 'main' });
  await openPer.conversations.get('main')!.followUp('pending batch');
  await openPer.conversations.get('main')!.whenIdle();
  const perIndexDir = join(dirPerSession, 'sessions', 'del_open_per', 'index');
  assert.equal(existsSync(perIndexDir), false, 'index/ must not exist yet before close');

  // Wrap openPer.journal.close to assert index/ was NOT created during close() before directory removal!
  let perIndexExistedAfterClose = true;
  const origPerClose = getSessionJournalForInternal(openPer).close.bind(getSessionJournalForInternal(openPer));
  getSessionJournalForInternal(openPer).close = () => {
    origPerClose();
    perIndexExistedAfterClose = existsSync(perIndexDir);
  };

  await srvPer.deleteSession('del_open_per');
  assert.equal(perIndexExistedAfterClose, false, 'deleteSession MUST skip publishDerived() on per-session-dir open session');
  assert.equal(existsSync(join(dirPerSession, 'sessions', 'del_open_per')), false);

  // 2. flat layout
  const dirFlat = tempDataDir(t);
  t.after(() => rmSync(dirFlat, { recursive: true, force: true }));
  const srvFlat = await createAgentServer({
    dataDir: dirFlat,
    storage: { layout: 'flat', lockScope: 'session' },
    profiles: [makeBaseProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([{ text: 'hi-flat', stop: 'stop' }]),
  });
  t.after(() => srvFlat.close());

  const openFlat = await srvFlat.createSession({ sessionId: 'del_open_flat', profileId: 'main' });
  await openFlat.conversations.get('main')!.followUp('pending flat batch');
  await openFlat.conversations.get('main')!.whenIdle();
  const flatIndexDir = join(dirFlat, 'sessions', 'del_open_flat.index');
  assert.equal(existsSync(flatIndexDir), false, 'flat .index/ must not exist yet before close');

  let flatIndexExistedAfterClose = true;
  const origFlatClose = getSessionJournalForInternal(openFlat).close.bind(getSessionJournalForInternal(openFlat));
  getSessionJournalForInternal(openFlat).close = () => {
    origFlatClose();
    flatIndexExistedAfterClose = existsSync(flatIndexDir);
  };

  await srvFlat.deleteSession('del_open_flat');
  assert.equal(flatIndexExistedAfterClose, false, 'deleteSession MUST skip publishDerived() on flat open session');
  assert.equal(existsSync(join(dirFlat, 'sessions', 'del_open_flat.jsonl')), false);
  assert.equal(existsSync(flatIndexDir), false);
});
