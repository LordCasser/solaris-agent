/** v1.2.0 (`session-service@1.2.0`) WatchStream decoupling, L5.0 WatchHub, type-bitmask filtering,
 *  lossless per-conversation-stream causal-barrier `delta` coalescing, and two-level bounded configuration tests. */
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  createAgentServer,
  createSkillLoader,
  DEFAULT_WATCH_QUEUE_BYTES,
  DEFAULT_WATCH_QUEUE_ITEMS,
  defineProfile,
  MAX_CONFIGURED_WATCH_QUEUE_BYTES,
  MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
  MIN_WATCH_QUEUE_BYTES,
  MIN_WATCH_QUEUE_ITEMS,
  ModelError,
  SESSION_SCHEMA_VERSION,
  ServiceError,
  WATCH_EVENT_TYPES,
  type AttemptRetryWatchEvent,
  type ConversationWatchOptions,
  type ModelEvent,
  type Provider,
  type ProviderProtocol,
  type WatchEvent,
  type WatchEventType,
  type WatchOptions,
  type WatchServerOptions,
} from '../src/index.js';
import {
  MAX_WATCH_QUEUE,
  MAX_WATCH_QUEUE_BYTES,
  WatchHub,
  resolveWatchServerOptions,
} from '../src/observation/watch.js';
import { emitDeltaWatchEvent, publishSessionWatchEvents } from '../src/session/events.js';
import { AttemptObservation } from '../src/llm/attempt.js';

function makeTempDir(prefix = 'solaris-v1-2-0-watch-'): string {
  return mkdtempSync(join(tmpdir(), prefix));
}

function makeProviders(): Provider[] {
  return [
    {
      id: 'prov',
      type: 'chat-completions',
      baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer', credentialRef: 'key' },
      models: [
        { id: 'fast', contextTokens: 64_000, maxOutputTokens: 4096, reasoningEfforts: ['low', 'medium'] },
      ],
    },
  ];
}

function makeProfiles(opts?: {
  readonly retryOnMidStream?: boolean;
  readonly maxAttempts?: number;
}) {
  const rootProfile = defineProfile({
    id: 'coordinator',
    instructions: 'Coordinate sub-agents.',
    models: { default: 'prov/fast', allowed: ['prov/fast'], defaultEffort: 'low' },
    retention: 'persistent',
    delegation: { allowedProfiles: ['worker', 'worker-no-midstream'], maxDepth: 2, maxOpenChildren: 8, allowCommunication: true },
    limits: {
      modelRetry: {
        maxAttempts: opts?.maxAttempts ?? 3,
        initialDelayMs: 0,
        maxDelayMs: 0,
        retryOnMidStream: opts?.retryOnMidStream ?? true,
      },
    },
  });
  const workerProfile = defineProfile({
    id: 'worker',
    instructions: 'Worker agent.',
    models: { default: 'prov/fast', allowed: ['prov/fast'] },
    retention: 'persistent',
    limits: {
      modelRetry: {
        maxAttempts: opts?.maxAttempts ?? 3,
        initialDelayMs: 0,
        maxDelayMs: 0,
        retryOnMidStream: opts?.retryOnMidStream ?? true,
      },
    },
  });
  const workerNoMidstream = defineProfile({
    id: 'worker-no-midstream',
    instructions: 'Worker without mid-stream retry.',
    models: { default: 'prov/fast', allowed: ['prov/fast'] },
    retention: 'persistent',
    limits: {
      modelRetry: {
        maxAttempts: 3,
        initialDelayMs: 0,
        maxDelayMs: 0,
        retryOnMidStream: false,
      },
    },
  });
  return [rootProfile, workerProfile, workerNoMidstream] as const;
}

async function drainAvailable(stream: AsyncIterableIterator<WatchEvent>, timeoutMs = 40): Promise<WatchEvent[]> {
  const out: WatchEvent[] = [];
  for (;;) {
    const res = await Promise.race([
      stream.next(),
      new Promise<'timeout'>(r => setTimeout(() => r('timeout'), timeoutMs)),
    ]);
    if (res === 'timeout' || res.done) break;
    out.push(res.value);
  }
  return out;
}

// ============================================================================
// Scenario 1: Public constants, canonical 19-tuple & L5.0 DAG boundary
// ============================================================================
test('v1.2.0 S1: WATCH_EVENT_TYPES 19-tuple, queue bound constants, and L5.0 WatchHub boundary', () => {
  assert.equal(Object.isFrozen(WATCH_EVENT_TYPES), true);
  assert.equal(WATCH_EVENT_TYPES.length, 19);
  assert.deepEqual(WATCH_EVENT_TYPES, [
    'snapshot',
    'activity',
    'delta',
    'turn_started',
    'turn_completed',
    'turn_failed',
    'turn_cancelled',
    'conversation_state',
    'conversation_binding',
    'tool',
    'usage',
    'attempt_retry',
    'tool_progress',
    'interaction',
    'task_board',
    'compaction_started',
    'compaction_settled',
    'tools_changed',
    'skills_changed',
  ]);

  assert.equal(DEFAULT_WATCH_QUEUE_ITEMS, 128);
  assert.equal(MIN_WATCH_QUEUE_ITEMS, 1);
  assert.equal(MAX_CONFIGURED_WATCH_QUEUE_ITEMS, 16_384);
  assert.equal(DEFAULT_WATCH_QUEUE_BYTES, 1_048_576);
  assert.equal(MIN_WATCH_QUEUE_BYTES, 1_024);
  assert.equal(MAX_CONFIGURED_WATCH_QUEUE_BYTES, 67_108_864);
  assert.equal(MAX_WATCH_QUEUE, 128);
  assert.equal(MAX_WATCH_QUEUE_BYTES, 1_048_576);

  // Verify L5.0 static boundary: `src/observation/watch.ts` has zero imports from `session/` or `server/`
  // and `src/index.ts` does NOT export `WatchHub` or `SessionWatchObserver`.
  const thisDir = dirname(fileURLToPath(import.meta.url));
  const pkgRoot = resolve(thisDir, thisDir.includes(join('dist', 'test')) ? '../..' : '..');
  const watchSrc = readFileSync(join(pkgRoot, 'src', 'observation', 'watch.ts'), 'utf8');
  const indexSrc = readFileSync(join(pkgRoot, 'src', 'index.ts'), 'utf8');
  assert.equal(/from\s+['"]\.\.\/(?:session|server)\//.test(watchSrc), false, 'watch.ts MUST NOT import from session/ or server/');
  assert.equal(/\bWatchHub\b/.test(indexSrc), false, 'src/index.ts MUST NOT export internal WatchHub');
  assert.equal(/\bSessionWatchObserver\b/.test(indexSrc), false, 'src/index.ts MUST NOT export internal SessionWatchObserver');
});

// ============================================================================
// Scenario 2: Multi-subagent concurrent `excludeTypes: ['delta']` + `attempt_retry.hadDelta: true`
//             + `retryOnMidStream: false` invariance under zero delta subscribers
// ============================================================================
test('v1.2.0 S2: excludeTypes:["delta"] survives multi-subagent delta storm while preserving hadDelta & retryOnMidStream invariants', async t => {
  const dir = makeTempDir();
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const retryAttemptsByTag = new Map<string, number>();
  const protocol: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      const userMsg = req.payload.messages.findLast(m => m.role === 'user')?.content ?? '';
      const tag = typeof userMsg === 'string' ? userMsg : '';
      const attempt = (retryAttemptsByTag.get(tag) ?? 0) + 1;
      retryAttemptsByTag.set(tag, attempt);

      if (tag === 'retry-midstream-ok' && attempt === 1) {
        for (let i = 0; i < 40; i += 1) {
          yield { type: 'delta', kind: 'text', text: `partial-${i}-` };
          await Promise.resolve();
        }
        yield { type: 'usage', usage: { input: 10, output: 5 }, finalFields: ['input'] };
        throw new ModelError('transport', true, 0, {
          transport: { source: 'stream-read-exception', elapsedMs: 12 },
        });
      }

      if (tag === 'retry-midstream-blocked' && attempt === 1) {
        yield { type: 'delta', kind: 'text', text: 'first-token' };
        throw new ModelError('transport', true, 0, {
          transport: { source: 'stream-read-exception', elapsedMs: 9 },
        });
      }

      const chunks = tag === 'retry-midstream-ok' ? 120 : 180;
      let full = '';
      for (let i = 0; i < chunks; i += 1) {
        const piece = `${tag}#${i} `;
        full += piece;
        yield { type: 'delta', kind: 'text', text: piece };
        if (i % 15 === 0) await Promise.resolve();
      }
      yield { type: 'usage', usage: { input: 20, output: chunks }, finalFields: ['input', 'output'] };
      yield { type: 'result', text: full, stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir: dir,
    providers: makeProviders(),
    profiles: [...makeProfiles({ retryOnMidStream: true, maxAttempts: 3 })],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'coordinator' });
  const c1 = await session.conversations.create({ conversationId: 'sub1', profileId: 'worker' });
  const c2 = await session.conversations.create({ conversationId: 'sub2', profileId: 'worker' });
  const c3 = await session.conversations.create({ conversationId: 'sub3', profileId: 'worker' });
  const cNoMid = await session.conversations.create({ conversationId: 'sub4', profileId: 'worker-no-midstream' });

  // Observer A: excludes delta, modest queue (64 items) — NOT consuming while >500 deltas flood in!
  const noDeltaStream = session.watch({ excludeTypes: ['delta'], maxQueueItems: 64 });
  // Discriminating control Observer B: default all-types with 64-item queue — MUST overflow under the same storm!
  const allEventsStream = session.watch({ maxQueueItems: 64 });

  // Launch root + 3 workers concurrently (>500 deltas + 1 mid-stream retry)
  await Promise.all([
    session.submit('root-stream'),
    c1.submit('retry-midstream-ok'),
    c2.submit('sub2-stream'),
    c3.submit('sub3-stream'),
  ]);
  await session.whenIdle();

  // Control observer B MUST have overflowed with 503 slow-observer
  await assert.rejects(
    async () => {
      for await (const _ev of allEventsStream) {
        // intentionally drain
      }
    },
    err => err instanceof ServiceError && err.code === 'slow-observer' && err.status === 503,
  );

  // Observer A MUST drain cleanly with ZERO delta events and ZERO slow-observer!
  const receivedA = await drainAvailable(noDeltaStream);
  await noDeltaStream.return();

  assert.equal(receivedA[0]?.type, 'snapshot');
  assert.equal(receivedA.filter(e => e.type === 'delta').length, 0, 'excludeTypes:["delta"] must deliver 0 deltas');

  const retries = receivedA.filter((e): e is AttemptRetryWatchEvent => e.type === 'attempt_retry');
  assert.equal(retries.length, 1);
  assert.equal(retries[0]!.conversationId, 'sub1');
  assert.equal(retries[0]!.failedAttempt, 1);
  assert.equal(retries[0]!.nextAttempt, 2);
  assert.equal(retries[0]!.hadDelta, true, 'hadDelta MUST remain true even when delta is excluded');

  const completedCids = new Set(
    receivedA.filter(e => e.type === 'turn_completed').map(e => (e as Extract<WatchEvent, { type: 'turn_completed' }>).conversationId),
  );
  assert.deepEqual([...completedCids].sort(), ['main', 'sub1', 'sub2', 'sub3']);
  assert.ok(receivedA.some(e => e.type === 'usage' && e.conversationId === 'sub1' && e.status === 'failed'));
  assert.ok(receivedA.some(e => e.type === 'usage' && e.conversationId === 'sub1' && e.status === 'succeeded'));

  // Now with ZERO observers subscribed to 'delta' at all, verify retryOnMidStream:false STILL blocks retry!
  const onlyRetryAndFailed = session.watch({ includeTypes: ['attempt_retry', 'turn_failed'] });
  await cNoMid.submit('retry-midstream-blocked');
  await session.whenIdle();
  const blockedEvents = await drainAvailable(onlyRetryAndFailed);
  await onlyRetryAndFailed.return();

  assert.equal(retryAttemptsByTag.get('retry-midstream-blocked'), 1, 'retryOnMidStream:false MUST NOT retry after delta even with 0 delta observers');
  assert.equal(blockedEvents.filter(e => e.type === 'attempt_retry').length, 0);
  assert.equal(blockedEvents.filter(e => e.type === 'turn_failed').length, 1);

  await session.close();
});

// ============================================================================
// Scenario 3: Uniform `snapshot` filtering, `404 conversation-not-found`, dedup, & `activity` skip
// ============================================================================
test('v1.2.0 S3: uniform snapshot filtering, 404 check when snapshot skipped, dedup, and activity projection skip', async t => {
  const dir = makeTempDir();
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const protocol: ProviderProtocol = {
    async *stream(): AsyncIterable<ModelEvent> {
      yield { type: 'delta', kind: 'text', text: 'hello' };
      yield { type: 'result', text: 'hello', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir: dir,
    providers: makeProviders(),
    profiles: [...makeProfiles()],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'coordinator' });

  // Omitting 'snapshot' from includeTypes still enforces 404 conversation-not-found for missing conversationId
  assert.throws(
    () => session.watch({ conversationId: 'does-not-exist', includeTypes: ['turn_completed'] }),
    err => err instanceof ServiceError && err.code === 'conversation-not-found' && err.status === 404,
  );
  // Excluding 'snapshot' via excludeTypes still enforces 404 conversation-not-found
  assert.throws(
    () => session.watch({ conversationId: 'does-not-exist', excludeTypes: ['snapshot'] }),
    err => err instanceof ServiceError && err.code === 'conversation-not-found' && err.status === 404,
  );

  // includeTypes without 'snapshot' (with duplicates) delivers ONLY turn_completed, ZERO snapshot
  const onlyCompleted = session.watch({ includeTypes: ['turn_completed', 'turn_completed'] });
  // excludeTypes: ['snapshot', 'snapshot', 'activity'] skips snapshot & activity
  const noSnapNoAct = session.watch({ excludeTypes: ['snapshot', 'snapshot', 'activity'] });
  // excludeTypes: [] accepts all 19 types including snapshot & activity
  const emptyExclude = session.watch({ excludeTypes: [] });
  // includeTypes: ['activity'] accepts only activity
  const onlyActivity = session.watch({ includeTypes: ['activity'] });

  await session.submit('ping');
  await session.whenIdle();

  const evsCompleted = await drainAvailable(onlyCompleted);
  const evsNoSnap = await drainAvailable(noSnapNoAct);
  const evsEmptyExcl = await drainAvailable(emptyExclude);
  const evsOnlyAct = await drainAvailable(onlyActivity);

  await onlyCompleted.return();
  await noSnapNoAct.return();
  await emptyExclude.return();
  await onlyActivity.return();

  assert.equal(evsCompleted.length, 1);
  assert.equal(evsCompleted[0]!.type, 'turn_completed');

  assert.equal(evsNoSnap.some(e => e.type === 'snapshot'), false);
  assert.equal(evsNoSnap.some(e => e.type === 'activity'), false);
  assert.ok(evsNoSnap.some(e => e.type === 'delta'));
  assert.ok(evsNoSnap.some(e => e.type === 'turn_completed'));

  assert.equal(evsEmptyExcl[0]?.type, 'snapshot');
  assert.ok(evsEmptyExcl.some(e => e.type === 'activity'));

  assert.ok(evsOnlyAct.length > 0);
  assert.ok(evsOnlyAct.every(e => e.type === 'activity'));

  // White-box proof that `ctx.activity()` is skipped completely when no subscriber accepts 'activity',
  // and computed only ONCE per scope when multiple 'activity' subscribers exist!
  const hub = new WatchHub();
  let activityCalls = 0;
  const subNoAct = hub.subscribe({
    options: { excludeTypes: ['activity', 'snapshot'] },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  publishSessionWatchEvents(
    {
      watchHub: hub,
      drivers: new Map(),
      lastPublishedConvState: new Map(),
      getBranchRecords: () => new Map(),
      activity: () => {
        activityCalls += 1;
        return { sessionId: 's', commitSeq: 1, conversations: [], requests: [] };
      },
    },
    1,
    [{ id: 'session:meta', value: {} }],
  );
  assert.equal(activityCalls, 0, 'ctx.activity() MUST NOT be called when no subscriber accepts activity');

  const subAct1 = hub.subscribe({
    options: { includeTypes: ['activity'] },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  const subAct2 = hub.subscribe({
    options: { includeTypes: ['activity'] },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  publishSessionWatchEvents(
    {
      watchHub: hub,
      drivers: new Map(),
      lastPublishedConvState: new Map(),
      getBranchRecords: () => new Map(),
      activity: () => {
        activityCalls += 1;
        return { sessionId: 's', commitSeq: 2, conversations: [], requests: [] };
      },
    },
    2,
    [{ id: 'session:meta', value: {} }],
  );
  assert.equal(activityCalls, 1, 'ctx.activity() MUST be projected at most once per scope across matching subscribers');
  assert.equal((await subAct1.next()).value?.type, 'activity');
  assert.equal((await subAct2.next()).value?.type, 'activity');
  await subNoAct.return();
  await subAct1.return();
  await subAct2.return();

  await session.close();
});

// ============================================================================
// Scenario 4: Interleaved 4-subagent `coalesceDeltas: true` lossless causal-barrier coalescing
// ============================================================================
test('v1.2.0 S4: interleaved 4-subagent coalesceDeltas:true is lossless, order-preserving, and enforces 6-tuple & causal barriers', async t => {
  const dir = makeTempDir();
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const attempts = new Map<string, number>();
  const expectedText = new Map<string, string>();
  const expectedReasoning = new Map<string, string>();

  const protocol: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      const userMsg = req.payload.messages.findLast(m => m.role === 'user')?.content ?? '';
      const tag = typeof userMsg === 'string' ? userMsg : '';
      const att = (attempts.get(tag) ?? 0) + 1;
      attempts.set(tag, att);

      if (tag === 'c1' && att === 1) {
        for (let i = 0; i < 20; i += 1) {
          yield { type: 'delta', kind: 'text', text: `bad1-${i};` };
          await Promise.resolve();
        }
        yield { type: 'usage', usage: { input: 5, output: 3 }, finalFields: ['input'] };
        throw new ModelError('transport', true, 0, {
          transport: { source: 'stream-read-exception', elapsedMs: 7 },
        });
      }

      let rFull = '';
      let tFull = '';
      for (let i = 0; i < 40; i += 1) {
        const piece = `[${tag}:R${i}]`;
        rFull += piece;
        yield { type: 'delta', kind: 'reasoning', text: piece };
        if (i % 4 === 0) await Promise.resolve();
      }
      for (let i = 0; i < 60; i += 1) {
        const piece = `<${tag}:T${i}>`;
        tFull += piece;
        yield { type: 'delta', kind: 'text', text: piece };
        if (i % 4 === 0) await Promise.resolve();
      }
      expectedReasoning.set(tag, rFull);
      expectedText.set(tag, tFull);
      yield { type: 'usage', usage: { input: 30, output: 60 }, finalFields: ['input', 'output'] };
      yield {
        type: 'result',
        text: tFull,
        blocks: [
          { type: 'reasoning', text: rFull },
          { type: 'text', text: tFull },
        ],
        stop: 'stop',
      };
    },
  };

  const server = await createAgentServer({
    dataDir: dir,
    providers: makeProviders(),
    profiles: [...makeProfiles({ retryOnMidStream: true, maxAttempts: 3 })],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'coordinator' });
  const c1 = await session.conversations.create({ conversationId: 'c1', profileId: 'worker' });
  const c2 = await session.conversations.create({ conversationId: 'c2', profileId: 'worker' });
  const c3 = await session.conversations.create({ conversationId: 'c3', profileId: 'worker' });

  // 1) Tight filtered stream (`maxQueueItems: 20, coalesceDeltas: true`): 4 concurrent conversations x (reasoning + text + usage + turn_completed) + c1 retry (delta + usage + attempt_retry) = 19 items out of 440+ raw events!
  const coalescedTight = session.watch({
    includeTypes: ['delta', 'usage', 'attempt_retry', 'turn_completed'],
    maxQueueItems: 20,
    coalesceDeltas: true,
  });
  // 2) Full-lifecycle stream excluding session-wide `activity` (`maxQueueItems: 48, coalesceDeltas: true`)
  const coalescedStream = session.watch({
    excludeTypes: ['activity'],
    maxQueueItems: 48,
    coalesceDeltas: true,
  });
  // 3) Default all-19-types stream at default `maxQueueItems: 128` WITH `coalesceDeltas: true` (survives 470+ events)
  //    vs discriminating control at `maxQueueItems: 128` WITH `coalesceDeltas: false` (MUST overflow!)
  const coalescedWithActivity = session.watch({
    maxQueueItems: 128,
    coalesceDeltas: true,
  });
  const uncoalescedControl = session.watch({
    maxQueueItems: 128,
    coalesceDeltas: false,
  });

  await Promise.all([
    session.submit('main'),
    c1.submit('c1'),
    c2.submit('c2'),
    c3.submit('c3'),
  ]);
  await session.whenIdle();

  await assert.rejects(
    async () => {
      for await (const _e of uncoalescedControl) { /* drain */ }
    },
    err => err instanceof ServiceError && err.code === 'slow-observer' && err.status === 503,
  );

  const tightEvents = await drainAvailable(coalescedTight);
  const events = await drainAvailable(coalescedStream);
  const eventsWithAct = await drainAvailable(coalescedWithActivity);
  await coalescedTight.return();
  await coalescedStream.return();
  await coalescedWithActivity.return();

  assert.equal(tightEvents.length <= 20, true, `expected <= 20 coalesced items, got ${tightEvents.length}`);
  assert.equal(events[0]?.type, 'snapshot');
  assert.equal(eventsWithAct[0]?.type, 'snapshot');
  assert.ok(eventsWithAct.length < 128, `expected coalesced+activity to stay < 128, got ${eventsWithAct.length}`);

  // Verify lossless concatenation per conversation and kind on final succeeded attempt,
  // plus strict causal ordering for c1: delta(att=1) -> usage(att=1, failed) -> attempt_retry -> delta(att=2) -> usage(att=2, succeeded) -> turn_completed
  const c1Events = events.filter(e => 'conversationId' in e && e.conversationId === 'c1');
  const idxAtt1Delta = c1Events.findIndex(e => e.type === 'delta' && e.attempt === 1);
  const idxAtt1Usage = c1Events.findIndex(e => e.type === 'usage' && e.attempt === 1 && e.status === 'failed');
  const idxRetry = c1Events.findIndex(e => e.type === 'attempt_retry' && e.failedAttempt === 1);
  const idxAtt2Reasoning = c1Events.findIndex(e => e.type === 'delta' && e.attempt === 2 && e.kind === 'reasoning');
  const idxAtt2Text = c1Events.findIndex(e => e.type === 'delta' && e.attempt === 2 && e.kind === 'text');
  const idxAtt2Usage = c1Events.findIndex(e => e.type === 'usage' && e.attempt === 2 && e.status === 'succeeded');
  const idxTurnDone = c1Events.findIndex(e => e.type === 'turn_completed');

  assert.ok(idxAtt1Delta >= 0 && idxAtt1Usage > idxAtt1Delta && idxRetry > idxAtt1Usage, 'attempt 1 causal order broken');
  assert.ok(idxAtt2Reasoning > idxRetry && idxAtt2Text > idxAtt2Reasoning && idxAtt2Usage > idxAtt2Text && idxTurnDone > idxAtt2Usage, 'attempt 2 causal order broken');

  // Verify coalescing actually collapsed chunks (much fewer delta frames than raw 420 chunks!)
  const totalDeltaFrames = events.filter(e => e.type === 'delta').length;
  assert.ok(totalDeltaFrames < 30, `expected strong coalescing (<30 frames for 420 chunks), got ${totalDeltaFrames}`);

  for (const streamSet of [tightEvents, events, eventsWithAct]) {
    for (const cid of ['main', 'c1', 'c2', 'c3']) {
      const finalAttempt = cid === 'c1' ? 2 : 1;
      const convDeltas = streamSet.filter(
        (e): e is Extract<WatchEvent, { type: 'delta' }> =>
          e.type === 'delta' && e.conversationId === cid && e.attempt === finalAttempt,
      );
      let prevSeq = 0;
      let rJoined = '';
      let tJoined = '';
      for (const d of convDeltas) {
        assert.ok(d.sequence > prevSeq, `non-monotonic sequence for ${cid}: ${d.sequence} <= ${prevSeq}`);
        prevSeq = d.sequence;
        if (d.kind === 'reasoning') rJoined += d.text;
        else if (d.kind === 'text') tJoined += d.text;
      }
      assert.equal(rJoined, expectedReasoning.get(cid), `lossy reasoning coalesce for ${cid}`);
      assert.equal(tJoined, expectedText.get(cid), `lossy text coalesce for ${cid}`);
    }
  }

  // White-box unit checks for ALL 6-tuple fields, barriers, pop immutability, maxQueueItems=1, and invalid delta
  const hub = new WatchHub();
  const obs = hub.subscribe({
    options: { excludeTypes: ['snapshot'], maxQueueItems: 1, coalesceDeltas: true },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });

  // Coalescing MUST happen BEFORE maxQueueItems=1 check!
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: null, requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'A', sequence: 1 });
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: null, requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'B', sequence: 2 });
  const popped = await obs.next();
  assert.equal(popped.done, false);
  assert.equal(popped.value.type, 'delta');
  assert.equal((popped.value as Extract<WatchEvent, { type: 'delta' }>).text, 'AB');
  assert.equal((popped.value as Extract<WatchEvent, { type: 'delta' }>).sequence, 2);

  // Popped event MUST NEVER be mutated by subsequent delta!
  const deliveredRef = popped.value as Extract<WatchEvent, { type: 'delta' }>;
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: null, requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'C', sequence: 3 });
  assert.equal(deliveredRef.text, 'AB', 'already-delivered event MUST NOT be mutated');
  assert.equal(deliveredRef.sequence, 2);
  const popped2 = await obs.next();
  assert.equal((popped2.value as Extract<WatchEvent, { type: 'delta' }>).text, 'C');
  await obs.return();

  // Check strict 6-tuple separation (turnId null vs 't1' vs 't2', requestRef, attempt, kind, blockIndex, commitSeq, session-wide barrier)
  const obs2 = hub.subscribe({
    options: { excludeTypes: ['snapshot'], maxQueueItems: 32, coalesceDeltas: true },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  // Same 6-tuple with turnId=null coalesces, then turnId='t1' does NOT coalesce with null
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: null, requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'n1', sequence: 1 });
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: null, requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'n2', sequence: 2 });
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 't1a', sequence: 3 });
  // Interleaved c2 does NOT break c1's barrier!
  hub.emit({ type: 'delta', conversationId: 'c2', turnId: 't9', requestRef: 'r9', attempt: 1, kind: 'text', blockIndex: 0, text: 'c2a', sequence: 1 });
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 't1b', sequence: 4 });
  // Different blockIndex creates new slot
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 1, text: 'b1', sequence: 5 });
  // Session-wide event (no conversationId) clears ALL barriers (both c1 and c2!)
  hub.emit({ type: 'activity', sessionId: 's', commitSeq: 10, conversations: [], requests: [] });
  hub.emit({ type: 'delta', conversationId: 'c2', turnId: 't9', requestRef: 'r9', attempt: 1, kind: 'text', blockIndex: 0, text: 'c2b', sequence: 2 });
  // Non-coalesced event for c1 (delta with commitSeq) clears c1 barrier
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 1, text: 'b2', sequence: 6 });
  hub.emit({
    type: 'delta',
    conversationId: 'c1',
    turnId: 't1',
    requestRef: 'r1',
    attempt: 1,
    kind: 'text',
    blockIndex: 1,
    text: 'with-seq',
    sequence: 7,
    commitSeq: 11,
  } as unknown as WatchEvent);
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 1, text: 'after', sequence: 8 });

  const drained2 = await drainAvailable(obs2);
  await obs2.return();
  assert.deepEqual(
    drained2.map(e => (e.type === 'delta' ? `${e.conversationId}:${String(e.turnId)}:${e.blockIndex}:${e.text}:${e.sequence}` : e.type)),
    [
      'c1:null:0:n1n2:2',
      'c1:t1:0:t1at1b:4',
      'c2:t9:0:c2a:1',
      'c1:t1:1:b1:5',
      'activity',
      'c2:t9:0:c2b:2',
      'c1:t1:1:b2:6',
      'c1:t1:1:with-seq:7',
      'c1:t1:1:after:8',
    ],
  );

  await session.close();
});

// ============================================================================
// Scenario 5: Exact UTF-8 JSON byte-cap accounting & overflow on coalescing with escapes/CJK/emoji
// ============================================================================
test('v1.2.0 S5: exact UTF-8 JSON byte accounting during coalescing (quotes, newlines, CJK, emoji, multi-digit seq) & pre-mutation overflow', async () => {
  const hub = new WatchHub();
  const obs = hub.subscribe({
    options: { excludeTypes: ['snapshot'], maxQueueItems: 4, maxQueueBytes: 1024, coalesceDeltas: true },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });

  // First deliver a committed event to advance lastCommitSeq to 7
  hub.emit({
    type: 'turn_started',
    commitSeq: 7,
    conversationId: 'c1',
    turnId: 't1',
    requestId: 'req1',
    branchId: 'b1',
  });
  const deliveredCommit = await obs.next();
  assert.equal(deliveredCommit.done, false);
  assert.equal(deliveredCommit.value.type, 'turn_started');

  // Seed delta 1 with sequence 9
  const d1: WatchEvent = {
    type: 'delta',
    conversationId: 'c1',
    turnId: 't1',
    requestRef: 'r1',
    attempt: 1,
    kind: 'text',
    blockIndex: 0,
    text: 'start',
    sequence: 9,
  };
  hub.emit(d1);

  // Coalesce chunk with quotes, backslash, newline, NUL, CJK, and astral emoji + seq 9 -> 10 (+1 digit)
  const complexChunk = '"\\\n\u0000中文🚀';
  hub.emit({
    type: 'delta',
    conversationId: 'c1',
    turnId: 't1',
    requestRef: 'r1',
    attempt: 1,
    kind: 'text',
    blockIndex: 0,
    text: complexChunk,
    sequence: 10,
  });

  // Compute exact JSON size so far and pad to EXACTLY 1024 bytes at sequence 100 (+1 more digit!)
  const expectedSoFar = {
    ...d1,
    text: 'start' + complexChunk,
    sequence: 100,
  };
  const bytesAtSeq100 = Buffer.byteLength(JSON.stringify(expectedSoFar), 'utf8');
  const exactRemaining = 1024 - bytesAtSeq100;
  assert.ok(exactRemaining > 0, `expected headroom in 1024 bytes, got ${exactRemaining}`);

  // Push exact ASCII pad to land on EXACTLY 1024 bytes (MUST NOT overflow!)
  hub.emit({
    type: 'delta',
    conversationId: 'c1',
    turnId: 't1',
    requestRef: 'r1',
    attempt: 1,
    kind: 'text',
    blockIndex: 0,
    text: 'x'.repeat(exactRemaining),
    sequence: 100,
  });

  // Verify the observer is STILL healthy by reading it on a separate sibling check first,
  // and on `obs` push 1 single byte more (1025 > 1024) which MUST overflow!
  const sibling = hub.subscribe({
    options: { excludeTypes: ['snapshot'], maxQueueItems: 4, maxQueueBytes: 1024, coalesceDeltas: true },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  hub.emit({
    type: 'delta',
    conversationId: 'c1',
    turnId: 't1',
    requestRef: 'r1',
    attempt: 1,
    kind: 'text',
    blockIndex: 0,
    text: 'Z',
    sequence: 101,
  });

  // `obs` hit 1025 > 1024 -> MUST throw 503 slow-observer with lastCommitSeq === 7!
  await assert.rejects(
    async () => {
      await obs.next();
    },
    err => {
      assert.ok(err instanceof ServiceError);
      assert.equal(err.code, 'slow-observer');
      assert.equal(err.status, 503);
      assert.deepEqual(err.details, { constraint: 'observation', lastCommitSeq: 7 });
      return true;
    },
  );

  // Confirm exact-1024 byte boundary delivers cleanly when not exceeded
  const exactObs = hub.subscribe({
    options: { excludeTypes: ['snapshot'], maxQueueItems: 4, maxQueueBytes: 1024, coalesceDeltas: true },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  hub.emit(d1);
  hub.emit({ ...d1, text: complexChunk, sequence: 10 });
  hub.emit({ ...d1, text: 'x'.repeat(exactRemaining), sequence: 100 });
  const exactFrame = await exactObs.next();
  assert.equal(exactFrame.done, false);
  assert.equal(Buffer.byteLength(JSON.stringify(exactFrame.value), 'utf8'), 1024);
  assert.equal((exactFrame.value as Extract<WatchEvent, { type: 'delta' }>).text, 'start' + complexChunk + 'x'.repeat(exactRemaining));
  assert.equal((exactFrame.value as Extract<WatchEvent, { type: 'delta' }>).sequence, 100);

  await sibling.return();
  await exactObs.return();
});

// ============================================================================
// Scenario 6: Unread oversized frame-0 `snapshot` & `lastCommitSeq` invariance
// ============================================================================
test('v1.2.0 S6: oversized frame-0 snapshot enqueues unconditionally; unread snapshot & filtered commits never advance lastCommitSeq', async t => {
  const dir = makeTempDir();
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const server = await createAgentServer({
    dataDir: dir,
    providers: makeProviders(),
    profiles: [...makeProfiles()],
    resolveCredential: () => 'secret',
  });
  t.after(() => server.close());

  const session = await server.createSession({
    profileId: 'coordinator',
    metadata: { pad: 'P'.repeat(1600) },
  });
  const snapSize = Buffer.byteLength(JSON.stringify({ ...session.activity(), type: 'snapshot' }), 'utf8');
  assert.ok(snapSize > MIN_WATCH_QUEUE_BYTES, `expected snapshot > 1024 bytes, got ${snapSize}`);

  // Sub-case A: consumer reads oversized snapshot immediately -> succeeds and advances lastCommitSeq
  const readerStream = session.watch({ maxQueueBytes: MIN_WATCH_QUEUE_BYTES });
  const snapFrame = await readerStream.next();
  assert.equal(snapFrame.done, false);
  assert.equal(snapFrame.value.type, 'snapshot');
  const snapCommitSeq = (snapFrame.value as Extract<WatchEvent, { type: 'snapshot' }>).commitSeq;
  assert.ok(snapCommitSeq >= 1);
  await readerStream.return();

  // Sub-case B: consumer does NOT read oversized snapshot; next event triggers 503 slow-observer with lastCommitSeq: 0
  const unreadStream = session.watch({ maxQueueBytes: MIN_WATCH_QUEUE_BYTES });
  await session.conversations.configure('main', { effort: 'medium' });
  await assert.rejects(
    async () => {
      await unreadStream.next();
    },
    err => {
      assert.ok(err instanceof ServiceError);
      assert.equal(err.code, 'slow-observer');
      assert.equal(err.status, 503);
      assert.deepEqual(err.details, { constraint: 'observation', lastCommitSeq: 0 });
      return true;
    },
  );

  // Sub-case C: filtered-out committed events MUST NOT advance lastCommitSeq!
  const filteredStream = session.watch({
    includeTypes: ['snapshot', 'delta'],
    maxQueueItems: 1,
  });
  const firstSnap = await filteredStream.next();
  assert.equal(firstSnap.done, false);
  const deliveredSeq = (firstSnap.value as Extract<WatchEvent, { type: 'snapshot' }>).commitSeq;
  // Commit a conversation_binding change (advances journal commitSeq, but filtered OUT of filteredStream)
  await session.conversations.configure('main', { effort: 'low' });
  assert.ok(session.activity().commitSeq > deliveredSeq);
  // Overflow via WatchHub/session not needed — use a white-box WatchHub to push 2 deltas after a filtered commit
  await filteredStream.return();

  const hub = new WatchHub();
  const fObs = hub.subscribe({
    options: { includeTypes: ['snapshot', 'delta'], maxQueueItems: 1 },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 5, conversations: [], requests: [] }),
  });
  const f0 = await fObs.next();
  assert.equal((f0.value as Extract<WatchEvent, { type: 'snapshot' }>).commitSeq, 5);
  // Emit a committed event that is filtered OUT (commitSeq: 99)
  hub.emit({
    type: 'conversation_binding',
    commitSeq: 99,
    conversationId: 'main',
    model: 'prov/fast',
    changedFields: ['model'],
  });
  // Now overflow with 2 deltas (maxQueueItems: 1)
  hub.emit({ type: 'delta', conversationId: 'main', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'a', sequence: 1 });
  hub.emit({ type: 'delta', conversationId: 'main', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'b', sequence: 2 });
  await assert.rejects(
    async () => {
      await fObs.next();
    },
    err => {
      assert.ok(err instanceof ServiceError);
      assert.equal(err.code, 'slow-observer');
      assert.equal(err.status, 503);
      assert.deepEqual(err.details, { constraint: 'observation', lastCommitSeq: 5 });
      return true;
    },
  );

  await session.close();
});

// ============================================================================
// Scenario 7: Two-level config precedence (`AgentServerOptions.watch` + per-sub overrides across create/open/fork)
// ============================================================================
test('v1.2.0 S7: server watch defaults apply across create/open/fork and per-subscription WatchOptions overrides precisely', async t => {
  const dir = makeTempDir();
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const protocol: ProviderProtocol = {
    async *stream(): AsyncIterable<ModelEvent> {
      let text = '';
      for (let i = 0; i < 60; i += 1) {
        const chunk = `tok${i}-`;
        text += chunk;
        yield { type: 'delta', kind: 'text', text: chunk };
      }
      yield { type: 'result', text, stop: 'stop' };
    },
  };

  const serverWatch: WatchServerOptions = {
    maxQueueItems: 10,
    maxQueueBytes: 2_097_152,
    coalesceDeltas: true,
  };
  const server = await createAgentServer({
    dataDir: dir,
    providers: makeProviders(),
    profiles: [...makeProfiles()],
    resolveCredential: () => 'secret',
    watch: serverWatch,
    protocol,
  });
  t.after(() => server.close());

  const runPrecedenceCheck = async (session: Awaited<ReturnType<typeof server.createSession>>) => {
    // Sub 1 inherits server defaults (`maxQueueItems: 10, coalesceDeltas: true`) -> survives 60 deltas cleanly!
    const inherited = session.watch({ excludeTypes: ['activity'] });
    // Sub 2 explicitly overrides `coalesceDeltas: false` (overrides server `true`!) -> overflows 10-item cap!
    const overrideFalse = session.watch({ excludeTypes: ['activity'], coalesceDeltas: false });
    // Sub 3 overrides `coalesceDeltas: false` AND raises `maxQueueItems: 200` -> receives all 60 raw delta frames!
    const overrideLarge = session.watch({ excludeTypes: ['activity'], coalesceDeltas: false, maxQueueItems: 200 });

    await session.submit('go');
    await session.whenIdle();

    const evInherited = await drainAvailable(inherited);
    const evLarge = await drainAvailable(overrideLarge);
    await inherited.return();
    await overrideLarge.return();

    // Sub 1 coalesced 60 chunks into 1 delta frame!
    const inheritedDeltas = evInherited.filter(e => e.type === 'delta');
    assert.equal(inheritedDeltas.length, 1);
    assert.equal((inheritedDeltas[0] as Extract<WatchEvent, { type: 'delta' }>).sequence, 60);

    // Sub 2 overflowed because explicit `false` beat server `true`
    await assert.rejects(
      async () => {
        for await (const _e of overrideFalse) { /* drain */ }
      },
      err => err instanceof ServiceError && err.code === 'slow-observer' && err.status === 503,
    );

    // Sub 3 got all 60 uncoalesced delta frames
    assert.equal(evLarge.filter(e => e.type === 'delta').length, 60);
  };

  // Verify on createSession
  const s1 = await server.createSession({ sessionId: 'sess-watch-prec', profileId: 'coordinator' });
  await runPrecedenceCheck(s1);
  await s1.close();

  // Verify on openSession
  const s1Reopened = await server.openSession('sess-watch-prec');
  await runPrecedenceCheck(s1Reopened);

  // Verify on forkSession
  const sForked = await server.forkSession('sess-watch-prec', { newSessionId: 'sess-watch-fork' });
  await runPrecedenceCheck(sForked);

  await s1Reopened.close();
  await sForked.close();
});

// ============================================================================
// Scenario 8: Exhaustive `AgentServerOptions.watch` validation (`400 invalid-server-config` + ZERO side effects)
// ============================================================================
test('v1.2.0 S8: AgentServerOptions.watch strict validation fails synchronously with zero disk/lock/MCP/SkillLoader side effects', async t => {
  const baseDir = makeTempDir();
  t.after(() => rmSync(baseDir, { recursive: true, force: true }));

  const skillLoader = createSkillLoader({
    roots: [],
    staticSkills: [{ id: 'ops/check', description: 'Check.', body: 'Body.' }],
  });
  let mcpConnectCalls = 0;
  const fakeMcp = {
    connect: async () => {
      mcpConnectCalls += 1;
      throw new Error('MCP should never connect when watch config is invalid');
    },
  };

  const cases: Array<{ readonly label: string; readonly watch: unknown; readonly expectedDetails: Record<string, unknown> }> = [
    { label: 'null', watch: null, expectedDetails: { field: 'watch' } },
    { label: 'array', watch: [], expectedDetails: { field: 'watch' } },
    { label: 'string', watch: 'bad', expectedDetails: { field: 'watch' } },
    { label: 'number', watch: 42, expectedDetails: { field: 'watch' } },
    { label: 'boolean', watch: true, expectedDetails: { field: 'watch' } },
    { label: 'unknown key', watch: { extra: 1 }, expectedDetails: { field: 'watch', unknownFields: ['extra'] } },
    { label: 'includeTypes rejected on server', watch: { includeTypes: ['delta'] }, expectedDetails: { field: 'watch', unknownFields: ['includeTypes'] } },
    { label: 'conversationId rejected on server', watch: { conversationId: 'main' }, expectedDetails: { field: 'watch', unknownFields: ['conversationId'] } },
    { label: 'maxQueueItems = 0', watch: { maxQueueItems: 0 }, expectedDetails: { field: 'watch.maxQueueItems', min: 1, max: 16_384 } },
    { label: 'maxQueueItems = -1', watch: { maxQueueItems: -1 }, expectedDetails: { field: 'watch.maxQueueItems', min: 1, max: 16_384 } },
    { label: 'maxQueueItems = 16385', watch: { maxQueueItems: 16_385 }, expectedDetails: { field: 'watch.maxQueueItems', min: 1, max: 16_384 } },
    { label: 'maxQueueItems float', watch: { maxQueueItems: 12.5 }, expectedDetails: { field: 'watch.maxQueueItems', min: 1, max: 16_384 } },
    { label: 'maxQueueItems NaN', watch: { maxQueueItems: Number.NaN }, expectedDetails: { field: 'watch.maxQueueItems', min: 1, max: 16_384 } },
    { label: 'maxQueueItems Infinity', watch: { maxQueueItems: Number.POSITIVE_INFINITY }, expectedDetails: { field: 'watch.maxQueueItems', min: 1, max: 16_384 } },
    { label: 'maxQueueItems string', watch: { maxQueueItems: '128' }, expectedDetails: { field: 'watch.maxQueueItems', min: 1, max: 16_384 } },
    { label: 'maxQueueBytes = 1023', watch: { maxQueueBytes: 1_023 }, expectedDetails: { field: 'watch.maxQueueBytes', min: 1_024, max: 67_108_864 } },
    { label: 'maxQueueBytes = 67108865', watch: { maxQueueBytes: 67_108_865 }, expectedDetails: { field: 'watch.maxQueueBytes', min: 1_024, max: 67_108_864 } },
    { label: 'maxQueueBytes float', watch: { maxQueueBytes: 2048.5 }, expectedDetails: { field: 'watch.maxQueueBytes', min: 1_024, max: 67_108_864 } },
    { label: 'maxQueueBytes NaN', watch: { maxQueueBytes: Number.NaN }, expectedDetails: { field: 'watch.maxQueueBytes', min: 1_024, max: 67_108_864 } },
    { label: 'maxQueueBytes Infinity', watch: { maxQueueBytes: Number.NEGATIVE_INFINITY }, expectedDetails: { field: 'watch.maxQueueBytes', min: 1_024, max: 67_108_864 } },
    { label: 'coalesceDeltas string', watch: { coalesceDeltas: 'true' }, expectedDetails: { field: 'watch.coalesceDeltas' } },
    { label: 'coalesceDeltas number', watch: { coalesceDeltas: 1 }, expectedDetails: { field: 'watch.coalesceDeltas' } },
    { label: 'coalesceDeltas null', watch: { coalesceDeltas: null }, expectedDetails: { field: 'watch.coalesceDeltas' } },
  ];

  for (let i = 0; i < cases.length; i += 1) {
    const tc = cases[i]!;
    const freshDataDir = join(baseDir, `case-${i}`);
    await assert.rejects(
      () =>
        createAgentServer({
          dataDir: freshDataDir,
          providers: makeProviders(),
          profiles: [...makeProfiles()],
          resolveCredential: () => 'secret',
          skillLoader,
          mcpSources: [fakeMcp as never],
          watch: tc.watch as WatchServerOptions,
        }),
      err => {
        assert.ok(err instanceof ServiceError, `expected ServiceError for ${tc.label}`);
        assert.equal(err.code, 'invalid-server-config', `wrong code for ${tc.label}`);
        assert.equal(err.status, 400, `wrong status for ${tc.label}`);
        assert.deepEqual(err.details, tc.expectedDetails, `wrong details for ${tc.label}`);
        return true;
      },
    );
    assert.equal(existsSync(freshDataDir), false, `dataDir MUST NOT be created for ${tc.label}`);
  }
  assert.equal(mcpConnectCalls, 0, 'MCP must never connect when watch config is invalid');

  // Boundary valid values + verify skillLoader is STILL bindable (was never tainted)
  assert.deepEqual(resolveWatchServerOptions(undefined), { maxQueueItems: 128, maxQueueBytes: 1_048_576, coalesceDeltas: false });
  assert.deepEqual(resolveWatchServerOptions({}), { maxQueueItems: 128, maxQueueBytes: 1_048_576, coalesceDeltas: false });
  assert.deepEqual(
    resolveWatchServerOptions({ maxQueueItems: 1, maxQueueBytes: 1_024, coalesceDeltas: true }),
    { maxQueueItems: 1, maxQueueBytes: 1_024, coalesceDeltas: true },
  );
  assert.deepEqual(
    resolveWatchServerOptions({ maxQueueItems: 16_384, maxQueueBytes: 67_108_864, coalesceDeltas: false }),
    { maxQueueItems: 16_384, maxQueueBytes: 67_108_864, coalesceDeltas: false },
  );

  const validDir = join(baseDir, 'valid');
  const validServer = await createAgentServer({
    dataDir: validDir,
    providers: makeProviders(),
    profiles: [...makeProfiles()],
    resolveCredential: () => 'secret',
    skillLoader,
    watch: { maxQueueItems: 16_384, maxQueueBytes: 67_108_864, coalesceDeltas: true },
  });
  await validServer.close();
  await skillLoader.close();
});

// ============================================================================
// Scenario 9: Exhaustive `WatchOptions` & `ConversationWatchOptions` validation + `503 session-closed` precedence
// ============================================================================
test('v1.2.0 S9: exhaustive WatchOptions validation (400 invalid-input) & 503 session-closed precedence', async t => {
  const dir = makeTempDir();
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const server = await createAgentServer({
    dataDir: dir,
    providers: makeProviders(),
    profiles: [...makeProfiles()],
    resolveCredential: () => 'secret',
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'coordinator' });
  const main = session.conversations.get('main')!;

  const badSessionCases: Array<{ readonly label: string; readonly opts: unknown; readonly expectedDetails: Record<string, unknown> }> = [
    { label: 'null options', opts: null, expectedDetails: { field: 'options' } },
    { label: 'array options', opts: [], expectedDetails: { field: 'options' } },
    { label: 'string options', opts: 'main', expectedDetails: { field: 'options' } },
    { label: 'unknown key', opts: { unknownKey: 1 }, expectedDetails: { unknownFields: ['unknownKey'] } },
    { label: 'non-string conversationId', opts: { conversationId: 123 }, expectedDetails: { field: 'conversationId' } },
    { label: 'null conversationId', opts: { conversationId: null }, expectedDetails: { field: 'conversationId' } },
    { label: 'null signal', opts: { signal: null }, expectedDetails: { field: 'signal' } },
    { label: 'plain obj signal', opts: { signal: {} }, expectedDetails: { field: 'signal' } },
    { label: 'signal missing addEventListener', opts: { signal: { aborted: false } }, expectedDetails: { field: 'signal' } },
    { label: 'signal non-boolean aborted', opts: { signal: { aborted: 'no', addEventListener() {} } }, expectedDetails: { field: 'signal' } },
    { label: 'maxQueueItems = 0', opts: { maxQueueItems: 0 }, expectedDetails: { field: 'maxQueueItems', min: 1, max: 16_384 } },
    { label: 'maxQueueItems = 16385', opts: { maxQueueItems: 16_385 }, expectedDetails: { field: 'maxQueueItems', min: 1, max: 16_384 } },
    { label: 'maxQueueItems float', opts: { maxQueueItems: 2.5 }, expectedDetails: { field: 'maxQueueItems', min: 1, max: 16_384 } },
    { label: 'maxQueueItems NaN', opts: { maxQueueItems: Number.NaN }, expectedDetails: { field: 'maxQueueItems', min: 1, max: 16_384 } },
    { label: 'maxQueueItems Infinity', opts: { maxQueueItems: Number.POSITIVE_INFINITY }, expectedDetails: { field: 'maxQueueItems', min: 1, max: 16_384 } },
    { label: 'maxQueueBytes = 1023', opts: { maxQueueBytes: 1_023 }, expectedDetails: { field: 'maxQueueBytes', min: 1_024, max: 67_108_864 } },
    { label: 'maxQueueBytes = 67108865', opts: { maxQueueBytes: 67_108_865 }, expectedDetails: { field: 'maxQueueBytes', min: 1_024, max: 67_108_864 } },
    { label: 'maxQueueBytes float', opts: { maxQueueBytes: 1024.1 }, expectedDetails: { field: 'maxQueueBytes', min: 1_024, max: 67_108_864 } },
    { label: 'coalesceDeltas non-boolean', opts: { coalesceDeltas: 1 }, expectedDetails: { field: 'coalesceDeltas' } },
    { label: 'both include & exclude', opts: { includeTypes: ['delta'], excludeTypes: ['usage'] }, expectedDetails: { field: 'includeTypes', reason: 'mutually-exclusive-with-excludeTypes' } },
    { label: 'include + empty exclude', opts: { includeTypes: ['delta'], excludeTypes: [] }, expectedDetails: { field: 'includeTypes', reason: 'mutually-exclusive-with-excludeTypes' } },
    { label: 'non-array includeTypes', opts: { includeTypes: 'delta' }, expectedDetails: { field: 'includeTypes' } },
    { label: 'non-array excludeTypes', opts: { excludeTypes: 'delta' }, expectedDetails: { field: 'excludeTypes' } },
    { label: 'non-string element in includeTypes', opts: { includeTypes: [123] }, expectedDetails: { field: 'includeTypes' } },
    { label: 'non-string element in excludeTypes', opts: { excludeTypes: [null] }, expectedDetails: { field: 'excludeTypes' } },
    { label: 'empty includeTypes', opts: { includeTypes: [] }, expectedDetails: { field: 'includeTypes', reason: 'empty' } },
    { label: 'unknown event in includeTypes', opts: { includeTypes: ['bogus'] }, expectedDetails: { field: 'includeTypes', eventType: 'bogus' } },
    { label: 'unknown event in excludeTypes', opts: { excludeTypes: ['bogus'] }, expectedDetails: { field: 'excludeTypes', eventType: 'bogus' } },
    { label: 'excludeTypes excludes all 19', opts: { excludeTypes: [...WATCH_EVENT_TYPES] }, expectedDetails: { field: 'excludeTypes', reason: 'excludes-all-types' } },
  ];

  for (const tc of badSessionCases) {
    assert.throws(
      () => session.watch(tc.opts as WatchOptions),
      err => {
        assert.ok(err instanceof ServiceError, `expected ServiceError for ${tc.label}`);
        assert.equal(err.code, 'invalid-input', `wrong code for ${tc.label}`);
        assert.equal(err.status, 400, `wrong status for ${tc.label}`);
        assert.deepEqual(err.details, tc.expectedDetails, `wrong details for ${tc.label}`);
        return true;
      },
    );
  }

  // After session.close(), requireOpen() (503 session-closed) runs BEFORE option validation!
  await session.close();
  assert.throws(
    () => session.watch({ bogus: 1 } as unknown as WatchOptions),
    err => err instanceof ServiceError && err.code === 'session-closed' && err.status === 503,
  );
  assert.throws(
    () => main.watch({ conversationId: 'main' } as unknown as ConversationWatchOptions),
    err => err instanceof ServiceError && err.code === 'session-closed' && err.status === 503,
  );
});

// ============================================================================
// Scenario 10: `ConversationHandle.watch(options?)` scoping, explicit `conversationId` rejection & rewind 404
// ============================================================================
test('v1.2.0 S10: ConversationHandle.watch binds handle.id, rejects explicit conversationId key, and handles stale handle after rewind', async t => {
  const dir = makeTempDir();
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const protocol: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      const msg = req.payload.messages.findLast(m => m.role === 'user')?.content ?? '';
      const tag = typeof msg === 'string' ? msg : '';
      yield { type: 'delta', kind: 'text', text: `${tag}-1` };
      yield { type: 'delta', kind: 'text', text: `${tag}-2` };
      yield { type: 'result', text: `${tag}-1${tag}-2`, stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir: dir,
    providers: makeProviders(),
    profiles: [...makeProfiles()],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'coordinator' });
  const startPointId = session.safePoints()[0]!.pointId;
  const child = await session.conversations.create({ conversationId: 'child-watch', profileId: 'worker' });

  // Reject explicit `conversationId` key (both defined value and explicit `undefined`)
  assert.throws(
    () => child.watch({ conversationId: 'main' } as unknown as ConversationWatchOptions),
    err => err instanceof ServiceError && err.code === 'invalid-input' && err.status === 400
      && Array.isArray(err.details?.unknownFields) && (err.details.unknownFields as string[]).includes('conversationId'),
  );
  assert.throws(
    () => child.watch({ conversationId: undefined } as unknown as ConversationWatchOptions),
    err => err instanceof ServiceError && err.code === 'invalid-input' && err.status === 400
      && Array.isArray(err.details?.unknownFields) && (err.details.unknownFields as string[]).includes('conversationId'),
  );

  const childStream = child.watch({ excludeTypes: ['activity'], coalesceDeltas: true });
  await Promise.all([
    session.submit('root-msg'),
    child.submit('child-msg'),
  ]);
  await session.whenIdle();

  const childEvs = await drainAvailable(childStream);
  await childStream.return();

  assert.equal(childEvs[0]?.type, 'snapshot');
  assert.deepEqual(
    (childEvs[0] as Extract<WatchEvent, { type: 'snapshot' }>).conversations.map(c => c.conversationId),
    ['child-watch'],
  );
  for (const ev of childEvs.slice(1)) {
    assert.equal('conversationId' in ev ? ev.conversationId : undefined, 'child-watch');
  }
  const childDeltas = childEvs.filter((e): e is Extract<WatchEvent, { type: 'delta' }> => e.type === 'delta');
  assert.equal(childDeltas.length, 1);
  assert.equal(childDeltas[0]!.text, 'child-msg-1child-msg-2');

  // Rewind to before `child-watch` existed: stale handle throws 404 even when snapshot is excluded!
  await session.rewind(startPointId);
  assert.throws(
    () => child.watch(),
    err => err instanceof ServiceError && err.code === 'conversation-not-found' && err.status === 404,
  );
  assert.throws(
    () => child.watch({ excludeTypes: ['snapshot'] }),
    err => err instanceof ServiceError && err.code === 'conversation-not-found' && err.status === 404,
  );

  await session.close();
});

// ============================================================================
// Scenario 11: `AbortSignal` pre-aborted & mid-stream + refcount / `activeTypeMask` hygiene
// ============================================================================
test('v1.2.0 S11: AbortSignal pre-aborted & mid-stream cleanly close stream and maintain exact WatchHub refcounts', async t => {
  const dir = makeTempDir();
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const server = await createAgentServer({
    dataDir: dir,
    providers: makeProviders(),
    profiles: [...makeProfiles()],
    resolveCredential: () => 'secret',
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'coordinator' });

  // Pre-aborted signal: still validates options & conversationId, returns immediately done stream
  const preAborted = AbortSignal.abort();
  assert.throws(
    () => session.watch({ signal: preAborted, includeTypes: [] }),
    err => err instanceof ServiceError && err.code === 'invalid-input' && err.status === 400,
  );
  assert.throws(
    () => session.watch({ signal: preAborted, conversationId: 'missing' }),
    err => err instanceof ServiceError && err.code === 'conversation-not-found' && err.status === 404,
  );
  const preStream = session.watch({ signal: preAborted });
  assert.deepEqual(await preStream.next(), { done: true, value: undefined });

  // Mid-stream abort wakes awaiting next() cleanly
  const ac = new AbortController();
  const midStream = session.watch({ excludeTypes: ['snapshot'], signal: ac.signal });
  const pendingNext = midStream.next();
  ac.abort();
  assert.deepEqual(await pendingNext, { done: true, value: undefined });

  // White-box WatchHub refcount / activeTypeMask exact transitions across subscribe, pre-aborted, abort, return, overflow, and close
  const hub = new WatchHub();
  assert.equal(hub.hasSubscribers(), false);
  assert.equal(hub.hasSubscribersFor('delta'), false);

  // Pre-aborted subscribe MUST NOT increment refcounts or register in hub
  const sPre = hub.subscribe({
    options: { signal: AbortSignal.abort(), includeTypes: ['delta'] },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  assert.equal(hub.hasSubscribers(), false);
  assert.equal(hub.hasSubscribersFor('delta'), false);
  assert.deepEqual(await sPre.next(), { done: true, value: undefined });

  const ac1 = new AbortController();
  const s1 = hub.subscribe({
    options: { includeTypes: ['delta', 'usage'], signal: ac1.signal },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  const s2 = hub.subscribe({
    options: { includeTypes: ['delta'], maxQueueItems: 1 },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  assert.equal(hub.hasSubscribers(), true);
  assert.equal(hub.hasSubscribersFor('delta'), true);
  assert.equal(hub.hasSubscribersFor('usage'), true);
  assert.equal(hub.hasSubscribersFor('tool'), false);

  // Mid-stream abort s1 -> 'usage' flips false, 'delta' remains true (s2 still active)
  ac1.abort();
  assert.equal(hub.hasSubscribersFor('usage'), false);
  assert.equal(hub.hasSubscribersFor('delta'), true);
  assert.deepEqual(await s1.next(), { done: true, value: undefined });

  // Overflow s2 -> 'delta' flips false and hasSubscribers() becomes false!
  hub.emit({ type: 'delta', conversationId: 'main', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: '1', sequence: 1 });
  hub.emit({ type: 'delta', conversationId: 'main', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: '2', sequence: 2 });
  assert.equal(hub.hasSubscribers(), false);
  assert.equal(hub.hasSubscribersFor('delta'), false);
  await assert.rejects(() => s2.next(), err => err instanceof ServiceError && err.code === 'slow-observer');

  await session.close();
});

// ============================================================================
// Scenario 12: `Session.close()` / `WatchHub.close()` MUST NOT overwrite already-latched `slow-observer`
// ============================================================================
test('v1.2.0 S12: Session.close() and WatchHub.close() preserve an already-latched 503 slow-observer error', async t => {
  const dir = makeTempDir();
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const protocol: ProviderProtocol = {
    async *stream(): AsyncIterable<ModelEvent> {
      for (let i = 0; i < 15; i += 1) {
        yield { type: 'delta', kind: 'text', text: `x${i}` };
      }
      yield { type: 'result', text: 'done', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir: dir,
    providers: makeProviders(),
    profiles: [...makeProfiles()],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'coordinator' });
  const slowStream = session.watch({ maxQueueItems: 2 });
  // Read snapshot first so lastCommitSeq is > 0
  const first = await slowStream.next();
  assert.equal(first.done, false);
  const expectedSeq = (first.value as Extract<WatchEvent, { type: 'snapshot' }>).commitSeq;

  // Flood without reading -> observer latches 503 slow-observer
  await session.submit('trigger-overflow');
  await session.whenIdle();

  // Now close session BEFORE consumer reads the latched error!
  await session.close();

  // Consumer MUST still receive 503 slow-observer (NOT { done: true })!
  await assert.rejects(
    () => slowStream.next(),
    err => {
      assert.ok(err instanceof ServiceError);
      assert.equal(err.code, 'slow-observer');
      assert.equal(err.status, 503);
      assert.deepEqual(err.details, { constraint: 'observation', lastCommitSeq: expectedSeq });
      return true;
    },
  );
  // Subsequent next() after error is consumed resolves cleanly to done
  assert.deepEqual(await slowStream.next(), { done: true, value: undefined });

  // Direct unit check on WatchHub.close() + observer.close()
  const hub = new WatchHub();
  const obs = hub.subscribe({
    options: { excludeTypes: ['snapshot'], maxQueueItems: 1 },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  hub.emit({ type: 'delta', conversationId: 'main', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'a', sequence: 1 });
  hub.emit({ type: 'delta', conversationId: 'main', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'b', sequence: 2 });
  obs.close();
  hub.close();
  await assert.rejects(
    () => obs.next(),
    err => err instanceof ServiceError && err.code === 'slow-observer' && err.status === 503,
  );
});

// ============================================================================
// Scenario 13: `implementationHash` v7 & `SESSION_SCHEMA_VERSION = 7` invariance across `watch` config changes
// ============================================================================
test('v1.2.0 S13: AgentServerOptions.watch is excluded from implementationHash v7 and updateSurface', async t => {
  const dir = makeTempDir();
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const protocol: ProviderProtocol = {
    async *stream(): AsyncIterable<ModelEvent> {
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };

  assert.equal(SESSION_SCHEMA_VERSION, 7);

  const server1 = await createAgentServer({
    dataDir: dir,
    providers: makeProviders(),
    profiles: [...makeProfiles()],
    resolveCredential: () => 'secret',
    protocol,
  });
  const s1 = await server1.createSession({ sessionId: 'hash-inv-sess', profileId: 'coordinator' });
  await s1.submit('hello');
  await s1.whenIdle();
  const impl1 = s1.view().implementation!;
  assert.equal(impl1.compatible, true);
  assert.equal(impl1.boundHash, impl1.availableHash);
  await s1.close();
  await server1.close();

  // Reopen with completely different `watch` config: hash MUST be bit-identical & compatible: true!
  const server2 = await createAgentServer({
    dataDir: dir,
    providers: makeProviders(),
    profiles: [...makeProfiles()],
    resolveCredential: () => 'secret',
    watch: { maxQueueItems: 4096, maxQueueBytes: 16_777_216, coalesceDeltas: true },
    protocol,
  });
  t.after(() => server2.close());

  const s2 = await server2.openSession('hash-inv-sess');
  const impl2 = s2.view().implementation!;
  assert.equal(impl2.compatible, true);
  assert.equal(impl2.boundHash, impl1.boundHash);
  assert.equal(impl2.availableHash, impl1.availableHash);

  // Continue running without rebind()
  await s2.submit('hello again');
  await s2.whenIdle();
  assert.equal(s2.turns().length, 2);

  // `updateSurface` rejects `watch` as unknown field (runtime-only server config)
  await assert.rejects(
    () => server2.updateSurface({ watch: { maxQueueItems: 10 } } as never),
    err => err instanceof ServiceError && err.status === 400,
  );
  await s2.close();
});

// ============================================================================
// Scenario 14: Zero-delta fast-path & single-JSON-encode fan-out verification
// ============================================================================
test('v1.2.0 S14: zero-delta fast-path preserves AttemptObservation tracking; WatchHub encodes JSON lazily at most once per event', async () => {
  const hub = new WatchHub();

  // Only a non-delta subscriber exists -> `hasSubscribersFor('delta') === false`
  const nonDeltaObs = hub.subscribe({
    options: { excludeTypes: ['delta', 'snapshot'] },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  assert.equal(hub.hasSubscribers(), true);
  assert.equal(hub.hasSubscribersFor('delta'), false);

  // AttemptObservation still runs deltaTracker and tracks `lastDelta` even when zero observers subscribe to 'delta'!
  let emitCalls = 0;
  const origEmit = hub.emit.bind(hub);
  hub.emit = (ev: WatchEvent) => {
    emitCalls += 1;
    origEmit(ev);
  };

  const obs = new AttemptObservation();
  obs.bindPreview('req-1', 1, () => {
    emitDeltaWatchEvent(hub, 'main', 't1', obs.lastDelta);
  });
  obs.observeDelta({ type: 'delta', kind: 'text', text: 'chunk1' });
  assert.equal(emitCalls, 0, 'emitDeltaWatchEvent MUST skip WatchHub.emit when !hasSubscribersFor("delta")');
  assert.notEqual(obs.lastDelta, null, 'AttemptObservation.lastDelta MUST still be populated');
  assert.equal(obs.lastDelta?.sequence, 1);
  assert.equal(obs.lastDelta?.blockIndex, 0);

  // Mid-stream delta subscriber joins -> next chunk immediately constructs & delivers with continuous sequence: 2!
  const midDeltaObs = hub.subscribe({
    options: { includeTypes: ['delta'] },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  assert.equal(hub.hasSubscribersFor('delta'), true);
  obs.observeDelta({ type: 'delta', kind: 'text', text: 'chunk2' });
  assert.equal(emitCalls, 1);
  const f = await midDeltaObs.next();
  assert.equal(f.done, false);
  assert.equal(f.value.type, 'delta');
  assert.equal((f.value as Extract<WatchEvent, { type: 'delta' }>).text, 'chunk2');
  assert.equal((f.value as Extract<WatchEvent, { type: 'delta' }>).sequence, 2);

  await nonDeltaObs.return();
  await midDeltaObs.return();

  // Verify lazy single-encode fan-out using a toJSON counter:
  // 1) Filtered-out event -> 0 JSON serializations!
  // 2) 3 matching non-coalescing observers -> 1 JSON serialization total!
  // 3) Coalescing observer receiving 2nd delta -> 0 full-event JSON serializations!
  const hub2 = new WatchHub();
  const sA = hub2.subscribe({
    options: { conversationId: 'c1', includeTypes: ['turn_started'] },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  const sB = hub2.subscribe({
    options: { includeTypes: ['turn_started'] },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  const sC = hub2.subscribe({
    options: { includeTypes: ['turn_started'] },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });

  let serializeCount = 0;
  const makeTrackedTurnStarted = (cid: string): WatchEvent => {
    const base = {
      type: 'turn_started' as const,
      commitSeq: 1,
      conversationId: cid,
      turnId: 't1',
      requestId: 'r1',
      branchId: 'b1',
    };
    return Object.assign(base, {
      toJSON() {
        serializeCount += 1;
        return {
          type: base.type,
          commitSeq: base.commitSeq,
          conversationId: base.conversationId,
          turnId: base.turnId,
          requestId: base.requestId,
          branchId: base.branchId,
        };
      },
    });
  };

  // Emit to c2 with only c1 + all-session subscribers:
  // Wait — sB and sC are all-session so they match c2; test 0-match with an unsubscribed type first!
  let skippedSerialize = 0;
  hub2.emit(
    Object.assign(
      {
        type: 'tool_progress' as const,
        conversationId: 'c1',
        turnId: 't1',
        callRef: 'call1',
        name: 'bash',
        summary: 'running',
      },
      {
        toJSON() {
          skippedSerialize += 1;
          return {};
        },
      },
    ),
  );
  assert.equal(skippedSerialize, 0, 'unsubscribed type MUST skip JSON serialization');

  // Test 0-match by conversationId (only c1 observer active on tool_progress)
  const sOnlyC1 = hub2.subscribe({
    options: { conversationId: 'c1', includeTypes: ['tool_progress'] },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  hub2.emit(
    Object.assign(
      {
        type: 'tool_progress' as const,
        conversationId: 'c2',
        turnId: 't1',
        callRef: 'call1',
        name: 'bash',
        summary: 'running',
      },
      {
        toJSON() {
          skippedSerialize += 1;
          return {};
        },
      },
    ),
  );
  assert.equal(skippedSerialize, 0, 'conversationId mismatch MUST filter BEFORE JSON serialization');
  await sOnlyC1.return();

  // Emit matching turn_started across 3 matching observers -> JSON.stringify called ONCE!
  hub2.emit(makeTrackedTurnStarted('c1'));
  assert.equal(serializeCount, 1, 'JSON.stringify MUST be computed lazily ONCE across 3 matching observers');
  assert.equal((await sA.next()).value?.type, 'turn_started');
  assert.equal((await sB.next()).value?.type, 'turn_started');
  assert.equal((await sC.next()).value?.type, 'turn_started');

  // Coalescing observer receiving 2nd delta -> 0 full-event JSON.stringify calls!
  const sCoal = hub2.subscribe({
    options: { includeTypes: ['delta'], coalesceDeltas: true },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });
  hub2.emit({
    type: 'delta',
    conversationId: 'c1',
    turnId: 't1',
    requestRef: 'r1',
    attempt: 1,
    kind: 'text',
    blockIndex: 0,
    text: 'first',
    sequence: 1,
  });
  let secondDeltaFullSerialize = 0;
  hub2.emit(
    Object.assign(
      {
        type: 'delta' as const,
        conversationId: 'c1',
        turnId: 't1',
        requestRef: 'r1',
        attempt: 1,
        kind: 'text' as const,
        blockIndex: 0,
        text: 'second',
        sequence: 2,
      },
      {
        toJSON() {
          secondDeltaFullSerialize += 1;
          return {};
        },
      },
    ),
  );
  assert.equal(secondDeltaFullSerialize, 0, 'coalesced delta MUST NOT serialize full event object');
  const coalesced = await sCoal.next();
  assert.equal((coalesced.value as Extract<WatchEvent, { type: 'delta' }>).text, 'firstsecond');

  await sA.return();
  await sB.return();
  await sC.return();
  await sCoal.return();
});

// ============================================================================
// Review Regressions: P1-1 (lastPublishedConvState), P1-2 (monotonic seq),
//                     P1-3 (3-state turnId & commitSeq:null), P2-2 (WatchHub.closed latch)
// ============================================================================
test('v1.2.0 Review P1-1: lastPublishedConvState clears when conversation_state has 0 subscribers (both 0-sub and delta-only paths)', async t => {
  const dir = makeTempDir();
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const armHold = () => {
    const arrivedD = Promise.withResolvers<void>();
    const releaseD = Promise.withResolvers<void>();
    return {
      arrived: arrivedD.promise,
      release: () => releaseD.resolve(),
      signalArrived: () => arrivedD.resolve(),
      waitRelease: () => releaseD.promise,
    };
  };

  let activeGate: ReturnType<typeof armHold> | null = null;
  const protocol: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      const msg = req.payload.messages.findLast(m => m.role === 'user')?.content ?? '';
      yield { type: 'delta', kind: 'text', text: `reply:${String(msg)}` };
      if (activeGate !== null) {
        const gate = activeGate;
        activeGate = null;
        gate.signalArrived();
        await gate.waitRelease();
      }
      yield { type: 'result', text: `reply:${String(msg)}`, stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir: dir,
    providers: makeProviders(),
    profiles: [...makeProfiles()],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const runSequence = async (mode: 'zero-subscribers' | 'delta-only') => {
    const session = await server.createSession({ profileId: 'coordinator' });

    // Step 1: Turn 1 runs with a conversation_state subscriber -> finishes `idle` (caches idle)
    const obs1 = session.watch({ includeTypes: ['conversation_state'] });
    await session.submit('turn-1');
    await session.whenIdle();
    const t1States = await drainAvailable(obs1);
    await obs1.return();
    assert.ok(
      t1States.some(e => e.type === 'conversation_state' && e.lifecycle === 'idle'),
      `${mode}: Turn 1 must emit conversation_state(idle)`,
    );

    // Step 2: Optionally attach a delta-only subscriber (so hasSubscribers() === true but hasSubscribersFor('conversation_state') === false)
    const deltaOnly = mode === 'delta-only'
      ? session.watch({ includeTypes: ['delta'] })
      : null;

    // Step 3: Start Turn 2 while conversation_state has 0 subscribers; hold Turn 2 mid-flight
    activeGate = armHold();
    const gate = activeGate;
    await session.submit('turn-2');
    await gate.arrived;

    // Step 4: Subscribe new observer mid-Turn-2 for conversation_state
    const obs2 = session.watch({ includeTypes: ['conversation_state'] });

    // Step 5: Release Turn 2 -> completes to `idle`; obs2 MUST receive conversation_state(lifecycle: 'idle')!
    gate.release();
    await session.whenIdle();
    const t2States = await drainAvailable(obs2);
    await obs2.return();
    if (deltaOnly !== null) await deltaOnly.return();

    assert.ok(
      t2States.some(e => e.type === 'conversation_state' && e.conversationId === 'main' && e.lifecycle === 'idle'),
      `${mode}: mid-Turn-2 subscriber MUST receive conversation_state(idle) when Turn 2 completes (got ${JSON.stringify(t2States)})`,
    );

    await session.close();
  };

  await runSequence('zero-subscribers');
  await runSequence('delta-only');
});

test('v1.2.0 Review P1-2, P1-3 & P2-2: monotonic sequence & non-negative int guard, 3-state turnId & commitSeq:null, and WatchHub.closed latch', async () => {
  // P1-2: reject negative / float sequence; preserve monotonic high-water sequence without negative byte delta
  const hub = new WatchHub();
  const obsSeq = hub.subscribe({
    options: { excludeTypes: ['snapshot'], maxQueueItems: 16, maxQueueBytes: 1024, coalesceDeltas: true },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });

  // Coalesce seq 100 then lower seq 5 -> sequence MUST stay monotonic 100 (never regresses to 5!)
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'hi', sequence: 100 });
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: '!', sequence: 5 });
  // Negative & float sequence MUST NOT coalesce and MUST clear barrier
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'neg', sequence: -1 });
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'flt', sequence: 1.5 });
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'after', sequence: 0 });
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: '0ok', sequence: 2 });

  const seqEvents = await drainAvailable(obsSeq);
  await obsSeq.return();
  assert.deepEqual(
    seqEvents.map(e => {
      const d = e as Extract<WatchEvent, { type: 'delta' }>;
      return `${d.text}:${d.sequence}`;
    }),
    ['hi!:100', 'neg:-1', 'flt:1.5', 'after0ok:2'],
  );

  // P1-3: 3-state turnId (`undefined`/absent vs `null` vs `""` vs `"t1"`) and `commitSeq: null` non-coalesceable
  const obsTurn = hub.subscribe({
    options: { excludeTypes: ['snapshot'], maxQueueItems: 32, coalesceDeltas: true },
    buildSnapshot: () => ({ sessionId: 's', commitSeq: 0, conversations: [], requests: [] }),
  });

  const makeAbsentTurnIdDelta = (text: string, sequence: number): WatchEvent =>
    ({
      type: 'delta',
      conversationId: 'c1',
      requestRef: 'r1',
      attempt: 1,
      kind: 'text',
      blockIndex: 0,
      text,
      sequence,
    }) as unknown as WatchEvent;

  // Same-state absent `turnId` coalesces
  hub.emit(makeAbsentTurnIdDelta('u1', 1));
  hub.emit(makeAbsentTurnIdDelta('u2', 2));
  // Transition to `turnId: null` does NOT coalesce with absent; same-state `null` coalesces
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: null, requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'n1', sequence: 3 });
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: null, requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'n2', sequence: 4 });
  // Transition to `turnId: ""` does NOT coalesce with `null`
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: '', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'e1', sequence: 5 });
  // Transition to `turnId: "t1"` does NOT coalesce with `""`
  hub.emit({ type: 'delta', conversationId: 'c1', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 's1', sequence: 6 });
  // Transition back to absent `turnId` does NOT coalesce with `"t1"`
  hub.emit(makeAbsentTurnIdDelta('u3', 7));
  // `commitSeq: null` MUST NOT coalesce and MUST clear barrier
  hub.emit({
    type: 'delta',
    conversationId: 'c1',
    turnId: null,
    requestRef: 'r1',
    attempt: 1,
    kind: 'text',
    blockIndex: 0,
    text: 'pre',
    sequence: 8,
  });
  hub.emit({
    type: 'delta',
    conversationId: 'c1',
    turnId: null,
    requestRef: 'r1',
    attempt: 1,
    kind: 'text',
    blockIndex: 0,
    text: 'null-cseq',
    sequence: 9,
    commitSeq: null,
  } as unknown as WatchEvent);
  hub.emit({
    type: 'delta',
    conversationId: 'c1',
    turnId: null,
    requestRef: 'r1',
    attempt: 1,
    kind: 'text',
    blockIndex: 0,
    text: 'post',
    sequence: 10,
  });

  const turnEvents = await drainAvailable(obsTurn);
  await obsTurn.return();
  assert.deepEqual(
    turnEvents.map(e => {
      const d = e as Extract<WatchEvent, { type: 'delta' }>;
      const tidLabel = d.turnId === undefined ? 'undef' : d.turnId === null ? 'null' : JSON.stringify(d.turnId);
      return `${tidLabel}:${d.text}:${d.sequence}`;
    }),
    [
      'undef:u1u2:2',
      'null:n1n2:4',
      '"":e1:5',
      '"t1":s1:6',
      'undef:u3:7',
      'null:pre:8',
      'null:null-cseq:9',
      'null:post:10',
    ],
  );

  // P2-2: WatchHub.closed latch short-circuits subscribe, emit, and emitActivity
  hub.close();
  let snapshotCalled = false;
  let activityCalled = false;
  const closedSub = hub.subscribe({
    options: { includeTypes: ['delta', 'snapshot', 'activity'] },
    buildSnapshot: () => {
      snapshotCalled = true;
      return { sessionId: 's', commitSeq: 0, conversations: [], requests: [] };
    },
  });
  assert.equal(snapshotCalled, false, 'closed WatchHub.subscribe MUST NOT call buildSnapshot');
  assert.equal(hub.hasSubscribers(), false, 'closed WatchHub.subscribe MUST NOT register observer');
  assert.equal(hub.hasSubscribersFor('delta'), false, 'closed WatchHub MUST keep activeTypeMask === 0');
  assert.deepEqual(await closedSub.next(), { done: true, value: undefined });

  hub.emit({ type: 'delta', conversationId: 'c1', turnId: 't1', requestRef: 'r1', attempt: 1, kind: 'text', blockIndex: 0, text: 'ignored', sequence: 1 });
  hub.emitActivity(true, new Set(['c1']), () => {
    activityCalled = true;
    return { sessionId: 's', commitSeq: 1, conversations: [], requests: [] };
  });
  assert.equal(activityCalled, false, 'closed WatchHub.emitActivity MUST short-circuit without projecting');
});

// Compile-time type check helper to ensure WatchEventType covers every WatchEvent discriminant
const _typeCheckSample: WatchEventType = 'conversation_binding';
void _typeCheckSample;
