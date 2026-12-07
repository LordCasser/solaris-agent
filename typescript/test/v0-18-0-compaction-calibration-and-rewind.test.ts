/** v0.18.0 Pillars 3 & 4: compaction config/defaults/pre-validation/stop-length, zero-prose isContextOverflow,
 *  upstream overflow single BlockingCompact retry, O(1) upward dynamic calibration (warm/cold/async-compact/rewind),
 *  and active-branch updateSurface narrowing + rewind() integrity/drift gates. */
import assert from 'node:assert/strict';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { rmSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { join } from 'node:path';
import test from 'node:test';
import {
  chatCompletions,
  createAgentServer,
  defineProfile,
  defineTool,
  ModelError,
  ServiceError,
  type ModelEvent,
  type ModelPayload,
  type Provider,
  type ProviderProtocol,
  type WatchEvent,
} from '../src/index.js';
import { nonSseError, streamError } from '../src/llm/wire.js';
import { resolveInputTokenCalibrationRatio } from '../src/runtime/context/request.js';
import { MockProtocol, tempDataDir } from './fakes.js';

function make1mProvider(): Provider {
  return {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'big-1m', contextTokens: 1_000_000, maxOutputTokens: 65_536, reasoningEfforts: ['low', 'medium', 'high'] },
      { id: 'compact-no-effort', contextTokens: 200_000, maxOutputTokens: 16_384 }, // omitted reasoningEfforts === []
      { id: 'small-allowed', contextTokens: 64_000, maxOutputTokens: 4_096, reasoningEfforts: ['low'] },
    ],
  };
}

test('v0.18.0 Pillar 3.1: compaction config validation, 32768 default cap, zero main-effort inheritance, pre-validation before preemption, no-units, and stop-length diagnostics', async t => {
  const provider = make1mProvider();

  // 1) `blockingLimitRatio === 1` and whitespace-only `prompt` rejected with `400 invalid-profile`
  assert.throws(
    () =>
      defineProfile({
        id: 'bad-ratio',
        instructions: 'x',
        models: { default: 'prov/big-1m' },
        context: { compaction: { backgroundTriggerRatio: 0.75, blockingLimitRatio: 1 } },
      }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile' && e.status === 400,
  );
  assert.throws(
    () =>
      defineProfile({
        id: 'bad-prompt',
        instructions: 'x',
        models: { default: 'prov/big-1m' },
        context: { compaction: { prompt: '   ' } },
      }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile' && e.status === 400,
  );

  // 2) `profile.models.maxOutputTokens` checked ONLY against `default` (NOT smaller `allowed` or `compaction.model`)!
  const validBigDefault = defineProfile({
    id: 'big-def',
    instructions: 'Main 1M.',
    models: {
      default: 'prov/big-1m',
      allowed: ['prov/big-1m', 'prov/small-allowed'],
      defaultEffort: 'high',
      maxOutputTokens: 32_000, // > small-allowed (4096) and > compact-no-effort (16384), valid for default!
    },
    context: {
      compaction: {
        model: 'prov/compact-no-effort',
        maxOutputTokens: 16_384,
      },
    },
  });

  // 3) Invalid `compaction.effort` against `compaction.model` (which has no reasoningEfforts) -> 400 invalid-profile at server build!
  const dataDir = tempDataDir(t, 'solaris-v018-cmp-cfg-');
  await assert.rejects(
    createAgentServer({
      dataDir: join(dataDir, 'bad-srv'),
      profiles: [
        defineProfile({
          id: 'bad-cmp-eff',
          instructions: 'x',
          models: { default: 'prov/big-1m' },
          context: { compaction: { model: 'prov/compact-no-effort', effort: 'low' } },
        }),
      ],
      providers: [provider],
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile' && e.status === 400,
  );

  // 4) Runtime compaction tests: default 32_768 cap (NO 4096 lock), NO main effort inheritance,
  //    pre-validation BEFORE preemption & compaction_started, preemption on differing maxOutputTokens/effort,
  //    empty conversation -> `no-units`, and `stop: 'length'` -> `failed / stop-length / stopReason: 'length'`.
  let bgStarted = Promise.withResolvers<void>();
  let bgAborted = Promise.withResolvers<void>();
  let holdFirstBg = false;
  let forceTruncatedCompaction = false;
  const seenCompactionReqs: Array<{ model: string; maxOutputTokens: number; effort?: string }> = [];

  const protocol: ProviderProtocol = {
    async *stream(req, signal): AsyncIterable<ModelEvent> {
      if (req.payload.responseFormat?.name === 'compaction') {
        seenCompactionReqs.push({
          model: req.payload.model,
          maxOutputTokens: req.payload.maxOutputTokens,
          effort: req.payload.effort,
        });
        if (holdFirstBg) {
          holdFirstBg = false;
          bgStarted.resolve();
          await new Promise<void>((_res, rej) => {
            signal.addEventListener('abort', () => {
              bgAborted.resolve();
              rej(new ServiceError('cancelled'));
            }, { once: true });
          });
        }
        if (forceTruncatedCompaction) {
          forceTruncatedCompaction = false;
          yield { type: 'result', text: '{"spans":[{"action":"compact","startUnitId":"u_1"', stop: 'length' };
          return;
        }
        const prompt = req.payload.messages.at(-1)!.content;
        const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0], endUnitId: units.at(-1), summary: 'Compact.', preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };

  // Profile with NO compaction.model/maxOutputTokens/effort -> tests default 32_768 cap & NO main effort inheritance!
  const defaultCmpProfile = defineProfile({
    id: 'def-cmp',
    instructions: 'Main',
    models: { default: 'prov/big-1m', allowed: ['prov/big-1m', 'prov/small-allowed'], defaultEffort: 'high' },
    context: { compaction: { backgroundTriggerRatio: 0.0005, blockingLimitRatio: 0.95 } },
  });

  const server = await createAgentServer({
    dataDir: join(dataDir, 'main-srv'),
    profiles: [defaultCmpProfile, validBigDefault],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  // Canonical descriptor: omitted compaction defaults vs explicit defaults -> `changed: false` & zero v6 drift!
  const noOp = await server.updateSurface({
    profiles: [
      defineProfile({
        id: 'def-cmp',
        instructions: 'Main',
        models: { default: 'prov/big-1m', allowed: ['prov/big-1m', 'prov/small-allowed'], defaultEffort: 'high' },
        context: { compaction: { backgroundTriggerRatio: 0.0005, blockingLimitRatio: 0.95, toolsMode: 'inherit' } },
      }),
      validBigDefault,
    ],
  });
  assert.equal(noOp.changed, false);

  const session = await server.createSession({ sessionId: 's-cmp', profileId: 'def-cmp' });
  const main = session.conversations.foreground();

  // Empty conversation manual compact -> `{ compacted: false, reason: 'no-units' }`!
  const emptyRes = await main.compact();
  assert.equal(emptyRes.compacted, false);
  assert.equal(emptyRes.reason, 'no-units');

  const watchEvents: WatchEvent[] = [];
  const watchStream = session.watch({ conversationId: 'main' });
  const watchPump = (async () => {
    for await (const ev of watchStream) watchEvents.push(ev);
  })();

  // Seed a large turn -> crosses 0.0005 background watermark; hold first background compaction in flight!
  await main.submit('Seed 1 ' + 'A'.repeat(2400));
  await main.whenIdle();
  // Drain first compaction (which ran on default settings: maxOutputTokens === 32768, effort === undefined!)
  assert.equal(seenCompactionReqs.length, 1);
  assert.equal(seenCompactionReqs[0]!.maxOutputTokens, 32_768, '1M model default compaction maxOutputTokens MUST be 32_768 (not 4096)');
  assert.equal(seenCompactionReqs[0]!.effort, undefined, 'default compaction MUST NOT inherit main effort=high');

  // Seed another turn -> triggers held background compaction #2!
  holdFirstBg = true;
  bgStarted = Promise.withResolvers<void>();
  bgAborted = Promise.withResolvers<void>();
  await main.submit('Seed 2 ' + 'B'.repeat(2400));
  await bgStarted.promise;

  // Invalid manual `compact({ maxOutputTokens: 999_999 })` MUST reject BEFORE preempting bg #2 & BEFORE emitting compaction_started!
  const startedBeforeInvalid = watchEvents.filter(e => e.type === 'compaction_started').length;
  await assert.rejects(
    main.compact({ maxOutputTokens: 999_999 }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-sampling' && e.status === 400,
  );
  await assert.rejects(
    main.compact({ model: 'prov/small-allowed', effort: 'high' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'effort-not-allowed' && e.status === 400,
  );
  assert.equal(watchEvents.filter(e => e.type === 'compaction_started').length, startedBeforeInvalid);

  // Valid manual `compact({ maxOutputTokens: 12_345, effort: 'low' })` preempts held bg #2 and runs with explicit params!
  const manualRes = await main.compact({ maxOutputTokens: 12_345, effort: 'low' });
  await bgAborted.promise;
  assert.equal(manualRes.compacted, true);
  assert.equal(seenCompactionReqs.at(-1)!.maxOutputTokens, 12_345);
  assert.equal(seenCompactionReqs.at(-1)!.effort, 'low');

  // Truncated compaction (`stop: 'length'`) emits `compaction_settled({ status: 'failed', reason: 'stop-length', stopReason: 'length' })`!
  await main.submit('Seed 3 ' + 'C'.repeat(2400));
  await main.whenIdle();
  forceTruncatedCompaction = true;
  await assert.rejects(
    main.compact({ maxOutputTokens: 2048 }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-output' && e.status === 400,
  );
  await new Promise(r => setTimeout(r, 20));
  const settledEvents = watchEvents.filter(e => e.type === 'compaction_settled');
  const stopLenEv = settledEvents.at(-1)!;
  assert.equal(stopLenEv.type, 'compaction_settled');
  assert.equal(stopLenEv.status, 'failed');
  assert.equal(stopLenEv.reason, 'stop-length');
  assert.equal(stopLenEv.stopReason, 'length');

  await watchStream.return();
  await watchPump;
});

test('v0.18.0 Pillar 3.2: tightened zero-prose isContextOverflow (HTTP 400/413 JSON & text, 2xx non-SSE, SSE, rate-limit/max_tokens exclusions)', async t => {
  // 1) 2xx non-SSE error envelope & SSE error frames
  const nonSseHit = nonSseError(
    200,
    Buffer.from(JSON.stringify({ error: { type: 'invalid_request_error', message: 'Prompt is too long: 210000 tokens > 200000 maximum' } })),
    false,
    Date.now(),
    100,
  );
  assert.equal(nonSseHit.code, 'context-overflow');
  assert.deepEqual(nonSseHit.details, {
    upstream: { type: 'invalid_request_error', message: 'Prompt is too long: 210000 tokens > 200000 maximum' },
  });

  // Exclusions: rate-limit / tpm / max_tokens / concrete non-generic code MUST NOT trigger context-overflow
  const rateLimitGuard = streamError(
    { type: 'invalid_request_error', message: 'Too many tokens per minute (TPM limit exceeded)' },
    Date.now(),
    50,
  );
  assert.notEqual(rateLimitGuard.code, 'context-overflow');

  const maxTokensGuard = streamError(
    { type: 'invalid_request_error', message: 'max_tokens: too many tokens requested for completion' },
    Date.now(),
    50,
  );
  assert.notEqual(maxTokensGuard.code, 'context-overflow');

  const explicitRateCode = streamError(
    { code: 'rate_limit_exceeded', message: 'prompt is too long' },
    Date.now(),
    50,
  );
  assert.equal(explicitRateCode.code, 'rate-limit');

  const sseHit = streamError(
    { type: 'api_error', message: 'Input is too long for this model' },
    Date.now(),
    50,
  );
  assert.equal(sseHit.code, 'context-overflow');
  assert.deepEqual(sseHit.details, {
    upstream: { type: 'api_error', message: 'Input is too long for this model' },
  });

  // 2) Real local HTTP server testing HTTP 400 JSON + HTTP 413 plain text + HTTP 400 max_tokens exclusion
  let mode: 'json-400' | 'text-413' | 'max-tokens-400' = 'json-400';
  const httpServer = createServer((_req: IncomingMessage, res: ServerResponse) => {
    if (mode === 'json-400') {
      res.writeHead(400, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { type: 'invalid_request_error', message: 'This model maximum context length is 128000 tokens. Secret: sk-live-999' } }));
    } else if (mode === 'text-413') {
      res.writeHead(413, { 'content-type': 'text/plain' });
      res.end('Request size exceeds limit; prompt echo SECRET_XYZ');
    } else {
      res.writeHead(400, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { type: 'invalid_request_error', message: 'max_tokens > 4096 maximum allowed' } }));
    }
  });
  await new Promise<void>(resolve => httpServer.listen(0, '127.0.0.1', () => resolve()));
  t.after(() => new Promise<void>(resolve => httpServer.close(() => resolve())));
  const addr = httpServer.address();
  assert.ok(addr && typeof addr === 'object');
  const provider: Provider = {
    id: 'local',
    type: 'chat-completions',
    baseUrl: `http://127.0.0.1:${addr.port}/v1`,
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'm', contextTokens: 128_000, maxOutputTokens: 4096 }],
  };
  const payload: ModelPayload = { model: 'm', maxOutputTokens: 1024, messages: [{ role: 'user', content: 'hi' }] };

  const callChat = async (): Promise<void> => {
    for await (const _ev of chatCompletions.stream({ provider, payload, secret: 'k' }, new AbortController().signal)) {
      // drain
    }
  };

  mode = 'json-400';
  await assert.rejects(
    callChat(),
    (e: unknown) =>
      e instanceof ModelError
      && e.code === 'context-overflow'
      && e.details?.status === 400
      && e.details?.upstream?.type === 'invalid_request_error'
      && e.details?.upstream?.message === 'This model maximum context length is 128000 tokens. Secret: sk-live-999',
  );
  mode = 'text-413';
  await assert.rejects(
    callChat(),
    (e: unknown) =>
      e instanceof ModelError
      && e.code === 'context-overflow'
      && e.details?.status === 413
      && e.details?.upstream?.message === 'Request size exceeds limit; prompt echo SECRET_XYZ',
  );
  mode = 'max-tokens-400';
  await assert.rejects(
    callChat(),
    (e: unknown) => e instanceof ModelError && e.code === 'invalid-request',
  );
});

test('v0.18.0 Pillar 3.3 & 3.4: upstream context-overflow single BlockingCompact retry (no double maxTurnSteps) & O(1) upward calibration (warm/cold/async-compact/rewind)', async t => {
  const dataDir = tempDataDir(t, 'solaris-v018-overflow-cal-');

  // Part A: Upstream context-overflow -> BlockingCompact -> fresh request:<newRef> retry with maxTurnSteps: 1!
  let mainCalls = 0;
  let compactCalls = 0;
  let failNextCompaction = false;
  let overflowOnTurn = false;
  const seenTurnRequestRefs = new Set<string>();

  const overflowProto: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      if (req.payload.responseFormat?.name === 'compaction') {
        compactCalls += 1;
        if (failNextCompaction) {
          throw new ModelError('model-error', false, 0);
        }
        const prompt = req.payload.messages.at(-1)!.content;
        const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0], endUnitId: units.at(-1), summary: 'Short.', preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      mainCalls += 1;
      if (overflowOnTurn) {
        overflowOnTurn = false;
        throw new ModelError('context-overflow', false, 0);
      }
      yield { type: 'result', text: `ok-${mainCalls}`, stop: 'stop' };
    },
  };

  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'm1', contextTokens: 100_000, maxOutputTokens: 4_096 },
      { id: 'm2', contextTokens: 100_000, maxOutputTokens: 4_096 },
    ],
  };

  const srvA = await createAgentServer({
    dataDir: join(dataDir, 'part-a'),
    profiles: [
      defineProfile({
        id: 'main',
        instructions: 'Main',
        models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
        context: { compaction: {} },
        limits: { maxTurnSteps: 1, maxTurnModelCalls: 2 },
      }),
    ],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol: overflowProto,
  });
  t.after(() => srvA.close());

  const sA = await srvA.createSession({ sessionId: 's-ov', profileId: 'main' });
  const mainA = sA.conversations.foreground();
  // Seed Turn 1 so there is a closed unit to compact
  await mainA.submit('Seed turn ' + 'X'.repeat(4000));
  await sA.whenIdle();

  // Turn 2 with `maxTurnSteps: 1`: first attempt throws upstream `context-overflow` -> triggers BlockingCompact ->
  // creates brand-new `request:<newRef>` -> retries and SUCCEEDS without hitting `turn-step-limit`!
  overflowOnTurn = true;
  await mainA.submit('Trigger overflow recovery');
  await sA.whenIdle();
  assert.equal(mainA.turns().at(-1)!.status, 'completed', 'overflow retry MUST NOT double-count maxTurnSteps');
  assert.equal(compactCalls, 1);
  // Check two distinct frozen turn requests exist for Turn 2 (failed original + fresh retried request)
  const turn2Id = mainA.turns().at(-1)!.turnId;
  for (const [k, v] of getSessionJournalForInternal(sA).records) {
    if (k.startsWith('request:') && typeof v === 'object' && v !== null) {
      const rec = v as { purpose?: string; owner?: { turnId?: string }; requestRef?: string };
      if (rec.purpose === 'turn' && rec.owner?.turnId === turn2Id && rec.requestRef) {
        seenTurnRequestRefs.add(rec.requestRef);
      }
    }
  }
  assert.equal(seenTurnRequestRefs.size, 2, 'overflow retry MUST create a brand-new FrozenRequest');

  // Turn 3: if BlockingCompact itself fails, original `context-overflow` MUST NOT be masked!
  await mainA.submit('Seed more ' + 'Y'.repeat(4000));
  await sA.whenIdle();
  overflowOnTurn = true;
  failNextCompaction = true;
  await mainA.submit('Overflow with failed compaction');
  await sA.whenIdle();
  const lastTurn3 = mainA.turns().at(-1)!;
  assert.equal(lastTurn3.status, 'failed');
  assert.equal(lastTurn3.code, 'context-overflow', 'compaction failure MUST NOT mask original context-overflow');

  // Part B: O(1) upward dynamic calibration (warm/cold equivalence, no recursive amplification, compaction reset, route switch reset, rewind isolation)
  let reportedActualInput = 10_000;
  let bgCompactionTriggered = false;
  const calProto: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      if (req.payload.responseFormat?.name === 'compaction') {
        bgCompactionTriggered = true;
        const prompt = req.payload.messages.at(-1)!.content;
        const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0], endUnitId: units.at(-1), summary: 'Compacted.', preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      yield { type: 'usage', usage: { input: reportedActualInput, output: 10 }, finalFields: ['input', 'output'] };
      yield { type: 'result', text: 'cal-ok', stop: 'stop' };
    },
  };

  const calProvider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'cal-m1', contextTokens: 20_000, maxOutputTokens: 2_000 }, // availableInput = 20000 - 2000 - 1024 = 16976
      { id: 'cal-m2', contextTokens: 20_000, maxOutputTokens: 2_000 },
    ],
  };

  const srvB = await createAgentServer({
    dataDir: join(dataDir, 'part-b'),
    profiles: [
      defineProfile({
        id: 'cal',
        instructions: 'Cal',
        models: { default: 'prov/cal-m1', allowed: ['prov/cal-m1', 'prov/cal-m2'] },
        context: { headroomTokens: 1024, compaction: { backgroundTriggerRatio: 0.75, blockingLimitRatio: 0.98 } },
      }),
    ],
    providers: [calProvider],
    resolveCredential: () => 'k',
    protocol: calProto,
  });
  t.after(() => srvB.close());

  const sB = await srvB.createSession({ sessionId: 's-cal', profileId: 'cal' });
  const mainB = sB.conversations.foreground();
  const spBeforeCal = sB.safePoints().at(-1)!.pointId;

  // Turn 1: rawEst ~ 6_000 (>= 4_096), upstream reports actualInput = 12_000 -> ratio = ~2.0!
  // Uncalibrated budget is ~6_000 / 16_976 (~0.35), calibrated is ~12_000 / 16_976 (~0.71)!
  reportedActualInput = 12_000;
  await mainB.submit('D'.repeat(18_000));
  await sB.whenIdle();

  const warmBudget = mainB.contextBudget();
  assert.ok(warmBudget.estimatedInputTokens >= 11_000, `calibrated estimate (${warmBudget.estimatedInputTokens}) must reflect ~2x upward ratio`);

  // Verify persisted FrozenRequest stored RAW uncalibrated estimate (~6_000), NOT calibrated 12_000!
  const persistedTurnReqs: Array<{ estimatedInputTokens?: number }> = [];
  for (const [k, v] of getSessionJournalForInternal(sB).records) {
    if (k.startsWith('request:') && typeof v === 'object' && v !== null) {
      const r = v as { purpose?: string; estimatedInputTokens?: number };
      if (r.purpose === 'turn') persistedTurnReqs.push(r);
    }
  }
  assert.equal(persistedTurnReqs.length, 1);
  assert.ok(
    persistedTurnReqs[0]!.estimatedInputTokens !== undefined && persistedTurnReqs[0]!.estimatedInputTokens < 8_000,
    'FrozenRequest.estimatedInputTokens MUST persist raw uncalibrated estimate',
  );

  // Warm open vs Cold open (deleted `index/` dir) MUST yield 100% identical calibrated budget,
  // and O(1) `resolveInputTokenCalibrationRatio` itself MUST do 0 journal body preads!
  await sB.close();
  const warmReopen = await srvB.openSession('s-cal');
  getSessionJournalForInternal(warmReopen).resetReadStats();
  const warmRatio = resolveInputTokenCalibrationRatio({
    records: getSessionJournalForInternal(warmReopen).records,
    conversationId: 'main',
    activeModel: 'prov/cal-m1',
    activeCompactionView: warmReopen.conversations.foreground().activeCompactionView(),
    compactionViewCommitSeq: 0,
  });
  assert.equal(getSessionJournalForInternal(warmReopen).getReadStats().preadCount, 0, 'warm O(1) calibration lookup must do 0 journal body preads');
  assert.ok(warmRatio > 1.5, `warm calibration ratio (${warmRatio}) must exceed 1.5`);
  const warmReopenBudget = warmReopen.conversations.foreground().contextBudget();
  assert.equal(warmReopenBudget.estimatedInputTokens, warmBudget.estimatedInputTokens);
  await warmReopen.close();

  rmSync(join(dataDir, 'part-b', 'sessions', 's-cal', 'index'), { recursive: true, force: true });
  const coldReopen = await srvB.openSession('s-cal');
  const coldBudget = coldReopen.conversations.foreground().contextBudget();
  assert.equal(coldBudget.estimatedInputTokens, warmBudget.estimatedInputTokens, 'cold open calibration MUST match warm open identically');

  // Switch model route (cal-m1 -> cal-m2) resets calibration ratio back to 1.0!
  await coldReopen.conversations.foreground().configure({ model: 'prov/cal-m2' });
  const switchedBudget = coldReopen.conversations.foreground().contextBudget();
  assert.ok(switchedBudget.estimatedInputTokens < 8_000, 'switching model route MUST reset calibration to 1.0');

  // Switch back to cal-m1 -> calibration resumes; next turn crosses calibrated 0.75 soft watermark -> triggers compaction -> resets to 1.0!
  await coldReopen.conversations.foreground().configure({ model: 'prov/cal-m1' });
  reportedActualInput = 14_000;
  await coldReopen.conversations.foreground().submit('E'.repeat(3_000));
  await coldReopen.whenIdle();
  assert.equal(bgCompactionTriggered, true, 'calibrated upward ratio MUST trigger background compaction earlier');
  const postCompactBudget = coldReopen.conversations.foreground().contextBudget();
  assert.ok(postCompactBudget.estimatedInputTokens < 4_000, 'compaction commit MUST reset calibration ratio');

  // Rewind to `spBeforeCal` isolates calibration across branches (zero leakage from rewound-away branch!)
  await coldReopen.rewind(spBeforeCal);
  const rewoundBudget = coldReopen.conversations.foreground().contextBudget();
  assert.ok(rewoundBudget.estimatedInputTokens < 1_000, 'rewind MUST isolate calibration to target branch');

  // Part C: Async background compaction commits at `compactionViewCommitSeq > attemptCommitSeq > snapshotSeq` ->
  // MUST immediately reset calibration to 1.0 even though attempt committed AFTER snapshotSeq!
  const asyncBgStarted = Promise.withResolvers<void>();
  const asyncBgRelease = Promise.withResolvers<void>();
  let holdAsyncBg = false;
  let failAsyncCompaction = false;
  let asyncReportedInput = 12_000;
  const asyncProto: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      if (req.payload.responseFormat?.name === 'compaction') {
        if (failAsyncCompaction) {
          throw new ModelError('context-overflow', false, 0);
        }
        if (holdAsyncBg) {
          holdAsyncBg = false;
          asyncBgStarted.resolve();
          await asyncBgRelease.promise;
        }
        const prompt = req.payload.messages.at(-1)!.content;
        const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0], endUnitId: units.at(-1), summary: 'Async compact.', preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      yield { type: 'usage', usage: { input: asyncReportedInput, output: 10 }, finalFields: ['input', 'output'] };
      yield { type: 'result', text: 'async-ok', stop: 'stop' };
    },
  };
  const srvC = await createAgentServer({
    dataDir: join(dataDir, 'part-c'),
    profiles: [
      defineProfile({
        id: 'async-cal',
        instructions: 'AsyncCal',
        models: { default: 'prov/cal-m1' },
        context: { headroomTokens: 1024, compaction: { backgroundTriggerRatio: 0.25, blockingLimitRatio: 0.98 } },
      }),
    ],
    providers: [calProvider],
    resolveCredential: () => 'k',
    protocol: asyncProto,
  });
  t.after(() => srvC.close());
  const sC = await srvC.createSession({ sessionId: 's-async-cal', profileId: 'async-cal' });
  const mainC = sC.conversations.foreground();
  // Turn 1 triggers held background compaction at snapshotSeq = S1 while foreground finishes at S2 > S1 with 2x actual input!
  holdAsyncBg = true;
  asyncReportedInput = 12_000;
  await mainC.submit('F'.repeat(18_000));
  await asyncBgStarted.promise;
  // Wait briefly for Turn 1 foreground reply to settle while background compaction is STILL held open
  for (let i = 0; i < 100; i += 1) {
    if (mainC.turns().at(-1)?.status === 'completed') break;
    await new Promise(r => setTimeout(r, 10));
  }
  assert.equal(mainC.turns().at(-1)?.status, 'completed');
  // Before async bg commits, ratio is calibrated (~2.0)
  assert.ok(mainC.contextBudget().estimatedInputTokens >= 11_000);
  // Now release async bg -> commits CompactionView(coveredThroughSeq=S1) at compactionViewCommitSeq=S3 > S2!
  asyncBgRelease.resolve();
  await sC.whenIdle();
  // Because `attemptCommitSeq (S2) <= compactionViewCommitSeq (S3)`, ratio MUST immediately reset to 1.0!
  const ratioAfterAsyncBg = resolveInputTokenCalibrationRatio({
    records: getSessionJournalForInternal(sC).records,
    conversationId: 'main',
    activeModel: 'prov/cal-m1',
    activeCompactionView: mainC.activeCompactionView(),
    compactionViewCommitSeq: mainC.activeCompactionView()
      ? (getSessionJournalForInternal(sC).firstCommitSeq(`conv:main:compaction:${mainC.activeCompactionView()!.viewId}`) ?? 0)
      : 0,
  });
  assert.equal(ratioAfterAsyncBg, 1.0, 'async background compaction commit MUST reset calibration for attempts committed before compactionViewCommitSeq');

  // Part D: Pre-send hard overflow after BlockingCompact fails/cannot shrink -> fails with `400 context-overflow`
  failAsyncCompaction = true;
  await mainC.submit('Z'.repeat(80_000));
  await sC.whenIdle();
  const overflowTurn = mainC.turns().at(-1)!;
  assert.equal(overflowTurn.status, 'failed');
  assert.equal(overflowTurn.code, 'context-overflow');
});

test('v0.18.0 Pillar 4: updateSurface active-branch narrowing + surfaceShrunk fast path + pendingSpawnModels + rewind() entry & target gates', async t => {
  const dataDir = tempDataDir(t, 'solaris-v018-p4-');
  const fullProvider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'm1', contextTokens: 64_000, maxOutputTokens: 4096 },
      { id: 'm2', contextTokens: 64_000, maxOutputTokens: 4096 },
      { id: 'm3', contextTokens: 64_000, maxOutputTokens: 4096 },
    ],
  };

  let spawnHookEntered = Promise.withResolvers<void>();
  let spawnHookRelease = Promise.withResolvers<void>();
  let holdSpawn = false;

  const makeRoot = (opts?: { dropOldPreset?: boolean; dropM2?: boolean }) => defineProfile({
    id: 'root',
    instructions: 'Root',
    models: {
      default: 'prov/m1',
      allowed: opts?.dropM2 ? ['prov/m1', 'prov/m3'] : ['prov/m1', 'prov/m2', 'prov/m3'],
    },
    instructionPresets: opts?.dropOldPreset ? { keep: 'Keep.' } : { keep: 'Keep.', old_preset: 'Old.' },
    delegation: { allowedProfiles: ['worker_old', 'worker_live'], maxDepth: 2, maxOpenChildren: 4 },
  });
  const workerOld = defineProfile({
    id: 'worker_old',
    instructions: 'Old worker',
    models: { default: 'prov/m2', allowed: ['prov/m2'] },
    retention: 'persistent',
  });
  const workerLive = defineProfile({
    id: 'worker_live',
    instructions: 'Live worker',
    models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m3'] },
    retention: 'persistent',
  });

  const protocol = new MockProtocol(req => {
    const last = req.payload.messages.at(-1)!;
    if (last.role === 'user' && last.content === 'spawn-pending-m3') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          {
            id: 'sp_m3',
            name: 'conversation_spawn',
            arguments: JSON.stringify({ conversationId: 'c-m3', profileId: 'worker_live', prompt: 'hi', model: 'prov/m3' }),
          },
        ],
      };
    }
    return { text: 'ok', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir: join(dataDir, 'srv'),
    profiles: [makeRoot(), workerOld, workerLive],
    providers: [fullProvider],
    resolveCredential: () => 'k',
    resolveSpawn: async () => {
      if (holdSpawn) {
        spawnHookEntered.resolve();
        await spawnHookRelease.promise;
      }
      return {};
    },
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 's-p4', profileId: 'root', instructionPreset: 'keep' });
  const main = session.conversations.foreground();
  const spClean = session.safePoints().at(-1)!.pointId;

  // Create a closed child using `worker_old` (model `prov/m2`) AND set `old_preset` on Branch A -> record `spBranchA`
  const oldChild = await session.conversations.create({ conversationId: 'c-old', parentId: 'main', profileId: 'worker_old' });
  await oldChild.terminate();
  await main.directive('followUp', [
    { type: 'instructions', preset: 'old_preset' },
    { type: 'message', content: 'branch-a-turn' },
  ]);
  await session.whenIdle();
  const spBranchA = session.safePoints().at(-1)!.pointId;

  // Rewind back to `spClean` -> active branch B has ONLY `root` (`m1`, `keep`), while Branch A is frozen!
  await session.rewind(spClean);

  // 1) Retiring `worker_old`, `prov/m2`, and `old_preset` (used ONLY on frozen Branch A) SUCCEEDS!
  const noM2Provider: Provider = {
    ...fullProvider,
    models: fullProvider.models.filter(m => m.id !== 'm2'),
  };
  await server.updateSurface({
    providers: [noM2Provider],
    profiles: [
      defineProfile({
        id: 'root',
        instructions: 'Root',
        models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m3'] },
        instructionPresets: { keep: 'Keep.' },
        delegation: { allowedProfiles: ['worker_live'], maxDepth: 2, maxOpenChildren: 4 },
      }),
      workerLive,
    ],
  });

  // 2) Rewinding back to `spBranchA` (which contains CLOSED `c-old` referencing retired `worker_old`/`prov/m2` & `old_preset`)
  //    MUST atomically reject BEFORE committing forkNode with `409 implementation-incompatible`!
  const headBefore = session.view().branch?.head;
  await assert.rejects(
    session.rewind(spBranchA),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'implementation-incompatible'
      && e.status === 409
      && Array.isArray((e.details as { missingProfiles?: string[] } | undefined)?.missingProfiles)
      && (e.details as { missingProfiles: string[] }).missingProfiles.includes('worker_old'),
  );
  assert.equal(session.view().branch?.head, headBefore);

  // 3) `pendingSpawnModels` blocks retiring `prov/m3` while `resolveSpawn` is in flight!
  holdSpawn = true;
  spawnHookEntered = Promise.withResolvers<void>();
  spawnHookRelease = Promise.withResolvers<void>();
  await main.submit('spawn-pending-m3');
  await spawnHookEntered.promise;
  await assert.rejects(
    server.updateSurface({
      providers: [{ ...noM2Provider, models: noM2Provider.models.filter(m => m.id !== 'm3') }],
      profiles: [
        defineProfile({
          id: 'root',
          instructions: 'Root',
          models: { default: 'prov/m1', allowed: ['prov/m1'] },
          instructionPresets: { keep: 'Keep.' },
          delegation: { allowedProfiles: ['worker_live'], maxDepth: 2, maxOpenChildren: 4 },
        }),
        defineProfile({
          id: 'worker_live',
          instructions: 'Live worker',
          models: { default: 'prov/m1', allowed: ['prov/m1'] },
          retention: 'persistent',
        }),
      ],
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'model-in-use' && e.status === 409,
  );
  spawnHookRelease.resolve();
  await session.whenIdle();

  // 4) Entry `ensureCompatible()` on `rewind()`: cold-open drifted session (`compatible: false`) -> `rewind()` rejects 409!
  await server.close();
  const driftedServer = await createAgentServer({
    dataDir: join(dataDir, 'srv'),
    profiles: [
      defineProfile({
        id: 'root',
        instructions: 'Root',
        models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m3'] },
        instructionPresets: { keep: 'Keep.' },
        delegation: { allowedProfiles: ['worker_live'], maxDepth: 5, maxOpenChildren: 4 }, // structural maxDepth drift!
      }),
      workerLive,
    ],
    providers: [noM2Provider],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => driftedServer.close());
  const driftedSession = await driftedServer.openSession('s-p4');
  assert.equal(driftedSession.view().implementation?.compatible, false);
  await assert.rejects(
    driftedSession.rewind(spClean),
    (e: unknown) => e instanceof ServiceError && e.code === 'implementation-incompatible' && e.status === 409,
  );
});

test('v0.18.0 Review P1-1: upstream context-overflow skips BlockingCompact when Profile omits context.compaction', async t => {
  const dataDir = tempDataDir(t, 'solaris-v018-p11-');
  let compactCalls = 0;
  let mainCalls = 0;

  const proto: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      if (req.payload.responseFormat?.name === 'compaction') {
        compactCalls += 1;
        yield { type: 'result', text: '{"spans":[]}', stop: 'stop' };
        return;
      }
      mainCalls += 1;
      if (mainCalls === 1) {
        yield { type: 'result', text: 'seed-ok', stop: 'stop' };
        return;
      }
      throw new ModelError('context-overflow', false, 0);
    },
  };

  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'm1', contextTokens: 100_000, maxOutputTokens: 4_096 }],
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [
      defineProfile({
        id: 'no-compact',
        instructions: 'No compaction configured.',
        models: { default: 'prov/m1' },
        // Deliberately omit `context.compaction`
      }),
    ],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 's-no-compact', profileId: 'no-compact' });
  const main = session.conversations.foreground();
  const compactionEvents: WatchEvent[] = [];
  const wsAbort = new AbortController();
  const ws = session.watch({ conversationId: 'main', signal: wsAbort.signal });
  const pump = (async () => {
    for await (const ev of ws) {
      if (ev.type === 'compaction_started' || ev.type === 'compaction_settled') compactionEvents.push(ev);
    }
  })();

  await main.submit('Seed turn ' + 'X'.repeat(2000));
  await session.whenIdle();
  assert.equal(main.turns().at(-1)!.status, 'completed');

  await main.submit('Trigger overflow without compaction');
  await session.whenIdle();

  wsAbort.abort();
  await pump;

  const lastTurn = main.turns().at(-1)!;
  assert.equal(lastTurn.status, 'failed');
  assert.equal(lastTurn.code, 'context-overflow');
  assert.equal(compactCalls, 0, 'MUST issue ZERO compaction model requests when Profile omits context.compaction');
  assert.equal(compactionEvents.length, 0, 'MUST emit ZERO compaction_started/settled events');

  // Verify the failed attempt was cleanly committed on disk for Turn 2
  const turn2Requests: string[] = [];
  for (const [k, v] of getSessionJournalForInternal(session).records) {
    if (k.startsWith('request:') && typeof v === 'object' && v !== null) {
      const rec = v as { purpose?: string; owner?: { turnId?: string }; requestRef?: string };
      if (rec.purpose === 'turn' && rec.owner?.turnId === lastTurn.turnId && rec.requestRef) {
        turn2Requests.push(rec.requestRef);
      }
    }
  }
  assert.equal(turn2Requests.length, 1);
  const att1 = getSessionJournalForInternal(session).records.get(`attempt:${turn2Requests[0]!}:1`) as
    | { status?: string; error?: { code?: string } }
    | undefined;
  assert.equal(att1?.status, 'failed');
  assert.equal(att1?.error?.code, 'context-overflow');
});

test('v0.18.0 Review P2-1: CompactionCoordinator.runBlocking races options.signal when joining in-flight background compaction (interrupt & turnDurationMs 0ms preemption)', async t => {
  const dataDir = tempDataDir(t, 'solaris-v018-p21-');
  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'm1', contextTokens: 16_000, maxOutputTokens: 2_048 }],
  };

  // ---- Sub-case (a): interrupt() preempts BlockingCompact joining held background compaction in 0ms without aborting bg ----
  {
    const bgStarted = Promise.withResolvers<void>();
    const bgRelease = Promise.withResolvers<void>();
    let bgAborted = false;
    let triggerOverflow = false;

    const protoA: ProviderProtocol = {
      async *stream(req, signal): AsyncIterable<ModelEvent> {
        if (req.payload.responseFormat?.name === 'compaction') {
          bgStarted.resolve();
          signal.addEventListener('abort', () => {
            bgAborted = true;
          }, { once: true });
          await bgRelease.promise;
          const prompt = req.payload.messages.at(-1)!.content;
          const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
          yield {
            type: 'result',
            text: JSON.stringify({
              spans: [{ action: 'compact', startUnitId: units[0], endUnitId: units.at(-1), summary: 'Bg done.', preservedRefs: null }],
            }),
            stop: 'stop',
          };
          return;
        }
        if (triggerOverflow) {
          triggerOverflow = false;
          throw new ModelError('context-overflow', false, 0);
        }
        const last = req.payload.messages.at(-1)!;
        yield { type: 'result', text: `reply:${last.content.slice(0, 20)}`, stop: 'stop' };
      },
    };

    const srvA = await createAgentServer({
      dataDir: join(dataDir, 'sub-a'),
      profiles: [
        defineProfile({
          id: 'p-int',
          instructions: 'Interrupt during BlockingCompact join.',
          models: { default: 'prov/m1' },
          context: { headroomTokens: 512, compaction: { backgroundTriggerRatio: 0.25, blockingLimitRatio: 0.95 } },
        }),
      ],
      providers: [provider],
      resolveCredential: () => 'k',
      protocol: protoA,
    });
    t.after(() => srvA.close());

    const sA = await srvA.createSession({ sessionId: 's-int', profileId: 'p-int' });
    const mainA = sA.conversations.foreground();

    // Turn 1: exceeds soft watermark (0.25) -> starts held background compaction, foreground finishes!
    await mainA.submit('A'.repeat(16_000));
    await bgStarted.promise;
    for (let i = 0; i < 100; i += 1) {
      if (mainA.turns().at(-1)?.status === 'completed') break;
      await new Promise(r => setTimeout(r, 10));
    }
    assert.equal(mainA.turns().at(-1)?.status, 'completed');

    // Turn 2: throws upstream context-overflow -> enters BlockingCompact joining held bg compaction!
    triggerOverflow = true;
    await mainA.submit('turn2-will-overflow');
    for (let i = 0; i < 100; i += 1) {
      if (sA.activity('main').conversations[0]?.phase === 'BlockingCompact') break;
      await new Promise(r => setTimeout(r, 10));
    }
    assert.equal(sA.activity('main').conversations[0]?.phase, 'BlockingCompact');

    // Send interrupt WHILE background compaction is STILL held -> MUST preempt immediately without waiting for bgRelease!
    const t0 = Date.now();
    await mainA.interrupt([{ type: 'message', content: 'urgent-interrupt' }]);
    for (let i = 0; i < 200; i += 1) {
      if (mainA.turns().at(-1)?.status === 'completed' && mainA.turns().length === 2) break;
      await new Promise(r => setTimeout(r, 10));
    }
    const elapsedMs = Date.now() - t0;
    assert.equal(mainA.turns().at(-1)?.status, 'completed');
    assert.ok(elapsedMs < 1500, `interrupt MUST preempt BlockingCompact immediately without hanging on bg (elapsed=${elapsedMs}ms)`);
    assert.equal(bgAborted, false, 'preempting BlockingCompact join MUST NOT abort independent background compaction');

    // Now release the independent background compaction and verify clean settlement
    bgRelease.resolve();
    await sA.whenIdle();
    assert.equal(bgAborted, false);
    assert.ok(mainA.activeCompactionView() !== null, 'independent background compaction MUST still commit cleanly');
  }

  // ---- Sub-case (b): turnDurationMs preempts BlockingCompact joining held background compaction promptly ----
  {
    const bgStarted = Promise.withResolvers<void>();
    const bgRelease = Promise.withResolvers<void>();
    let bgAborted = false;
    let triggerOverflow = false;

    const protoB: ProviderProtocol = {
      async *stream(req, signal): AsyncIterable<ModelEvent> {
        if (req.payload.responseFormat?.name === 'compaction') {
          bgStarted.resolve();
          signal.addEventListener('abort', () => {
            bgAborted = true;
          }, { once: true });
          await bgRelease.promise;
          const prompt = req.payload.messages.at(-1)!.content;
          const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
          yield {
            type: 'result',
            text: JSON.stringify({
              spans: [{ action: 'compact', startUnitId: units[0], endUnitId: units.at(-1), summary: 'Bg done.', preservedRefs: null }],
            }),
            stop: 'stop',
          };
          return;
        }
        if (triggerOverflow) {
          triggerOverflow = false;
          throw new ModelError('context-overflow', false, 0);
        }
        yield { type: 'result', text: 'seed-ok', stop: 'stop' };
      },
    };

    const srvB = await createAgentServer({
      dataDir: join(dataDir, 'sub-b'),
      profiles: [
        defineProfile({
          id: 'p-dur',
          instructions: 'turnDurationMs during BlockingCompact join.',
          models: { default: 'prov/m1' },
          context: { headroomTokens: 512, compaction: { backgroundTriggerRatio: 0.25, blockingLimitRatio: 0.95 } },
          limits: { turnDurationMs: 200 },
        }),
      ],
      providers: [provider],
      resolveCredential: () => 'k',
      protocol: protoB,
    });
    t.after(() => srvB.close());

    const sB = await srvB.createSession({ sessionId: 's-dur', profileId: 'p-dur' });
    const mainB = sB.conversations.foreground();

    await mainB.submit('B'.repeat(16_000));
    await bgStarted.promise;
    for (let i = 0; i < 200; i += 1) {
      if (mainB.turns().at(-1)?.status === 'completed') break;
      await new Promise(r => setTimeout(r, 10));
    }
    assert.equal(mainB.turns().at(-1)?.status, 'completed');

    // Turn 2 enters BlockingCompact joining held bg compaction -> turnDurationMs (200ms) MUST preempt promptly!
    triggerOverflow = true;
    const t0 = Date.now();
    await mainB.submit('turn2-duration-timeout');
    for (let i = 0; i < 500; i += 1) {
      if (mainB.turns().length === 2 && mainB.turns().at(-1)?.status === 'failed') break;
      await new Promise(r => setTimeout(r, 10));
    }
    const elapsedMs = Date.now() - t0;
    const t2 = mainB.turns().at(-1)!;
    assert.equal(t2.status, 'failed');
    assert.equal(t2.code, 'turn-duration-exceeded');
    assert.ok(elapsedMs < 5000, `turnDurationMs MUST preempt BlockingCompact join promptly (elapsed=${elapsedMs}ms)`);
    assert.equal(bgAborted, false, 'turnDurationMs preemption MUST NOT abort independent background compaction');

    bgRelease.resolve();
    await sB.whenIdle();
    assert.equal(bgAborted, false);
  }
});
