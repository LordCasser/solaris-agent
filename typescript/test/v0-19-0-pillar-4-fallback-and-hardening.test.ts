/** v0.19.0 Pillar 4 Adversarial Verification Suite:
 *  - `server.modelDefaults()`, 3-tier `fallbackEffort`, open `bindingFallback` (`'fallback'` | `'strict'` | callback)
 *  - In-flight `pendingSpawn` always-409, queued `pending-directive` fallback, read/aux consumers, closed-conv immutability
 *  - Compact cancel tombstones, `<= 512 KiB` 3-invariant recoverable chunked close, durable `subtree-close:<targetId>` intent, mid-close crash `recover()` convergence
 *  - `reparent` full-subtree closing barrier, `ephemeral` root guard
 *  - OpenAI `strict: true` `COMPACTION_PLAN_SCHEMA`, `schema.ts` `anyOf`/union/additionalProperties, compaction prefix budget fitting
 *  - Strict O(1) monotonic confirmed calibration (`finalFields` + late-arrival isolation), omit `compaction` disables auto-compaction
 *  - Tightened `isContextOverflow`, `recall_context` synthesis budget guard, and `sideband` Stage 3 commit order on `onComplete` throw. */
import assert from 'node:assert/strict';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import {
  createAgentServer,
  defineProfile,
  defineTool,
  isReservedToolName,
  ModelError,
  ServiceError,
  type BindingFallbackContext,
  type BindingFallbackPhase,
  type ModelEvent,
  type ModelPayload,
  type ModelRequest,
  type Provider,
  type ProviderProtocol,
  type WatchEvent,
} from '../src/index.js';
import { nonSseError, streamError } from '../src/llm/wire.js';
import { projectUsageView } from '../src/observation/usage.js';
import { subtreeCloseKey } from '../src/records/conversation.js';
import { pointReady } from '../src/records/timeline.js';
import { COMPACTION_PLAN_SCHEMA, validateAndMaterializePlan } from '../src/runtime/context/compactionPlan.js';
import { resolveInputTokenCalibrationRatio } from '../src/runtime/context/request.js';
import { resolveModelMessagesModalities } from '../src/runtime/tools/imageArtifact.js';
import { argumentViolation } from '../src/runtime/tools/schema.js';
import { useClock, type Clock } from '../src/util/time.js';
import { DEFAULT_PROVIDER, makeProfile, MockProtocol, tempDataDir } from './fakes.js';

// ============================================================================
// 1. server.modelDefaults(), 3-tier fallbackEffort, & config validation
// ============================================================================

test('Pillar 4.1: server.modelDefaults() O(1) cached live projection (zero secrets), 3-tier fallbackEffort, birth preservation, and invalid bindingFallback rejection', async t => {
  const dataDir = tempDataDir(t, 'solaris-p4-defaults-');

  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://secret-gateway.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'SUPER_SECRET_CRED_REF' },
    models: [
      { id: 'multi-tier', contextTokens: 128_000, maxOutputTokens: 8_192, reasoningEfforts: ['low', 'medium', 'high'], inputModalities: ['text', 'image'] },
      { id: 'sole-tier', contextTokens: 64_000, maxOutputTokens: 4_096, reasoningEfforts: ['medium'] },
      { id: 'no-tier', contextTokens: 32_000, maxOutputTokens: 2_048 },
    ],
  };

  const pTier1 = defineProfile({
    id: 'p_tier1',
    instructions: 'Tier 1 configured defaultEffort.',
    models: { default: 'prov/multi-tier', allowed: ['prov/multi-tier', 'prov/sole-tier'], defaultEffort: 'high', maxOutputTokens: 4000 },
  });
  const pTier2 = defineProfile({
    id: 'p_tier2',
    instructions: 'Tier 2 sole tier without defaultEffort.',
    models: { default: 'prov/sole-tier', allowed: ['prov/sole-tier', 'prov/multi-tier'] },
  });
  const pTier3 = defineProfile({
    id: 'p_tier3',
    instructions: 'Tier 3 multi-tier without defaultEffort -> null.',
    models: { default: 'prov/multi-tier', allowed: ['prov/multi-tier', 'prov/no-tier'] },
  });

  // Invalid bindingFallback values MUST fail fast in createAgentServer with 400 invalid-server-config
  for (const bad of ['bogus', 123, null, {}]) {
    await assert.rejects(
      createAgentServer({
        dataDir: join(dataDir, 'bad'),
        profiles: [pTier1],
        providers: [provider],
        resolveCredential: () => 'sk-live-secret',
        protocol: new MockProtocol(),
        bindingFallback: bad as unknown as 'fallback',
      }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-server-config' && e.status === 400,
    );
  }

  const seenEfforts: Array<string | undefined> = [];
  const server = await createAgentServer({
    dataDir: join(dataDir, 'srv'),
    profiles: [pTier1, pTier2, pTier3],
    providers: [provider],
    resolveCredential: () => 'sk-live-secret',
    protocol: {
      async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
        seenEfforts.push(req.payload.effort);
        yield { type: 'result', text: 'ok', stop: 'stop' };
      },
    },
  });
  t.after(() => server.close());

  const snap = server.modelDefaults();
  // O(1) cached deeply-frozen snapshot returns exact same reference across calls for the same surface generation
  assert.equal(server.modelDefaults(), snap, 'server.modelDefaults() MUST return cached O(1) snapshot for identical surface');
  assert.equal(Object.isFrozen(snap), true);
  assert.equal(Object.isFrozen(snap.profiles), true);
  assert.equal(Object.isFrozen(snap.profiles.p_tier1), true);
  assert.equal(Object.isFrozen(snap.models), true);
  assert.equal(snap.generation, 1);
  assert.equal(snap.defaultProfileId, 'p_tier1');
  assert.equal(snap.profiles.p_tier1!.defaultModel, 'prov/multi-tier');
  assert.equal(snap.profiles.p_tier1!.defaultEffort, 'high');
  assert.equal(snap.profiles.p_tier1!.fallbackEffort, 'high', 'Tier 1: valid defaultEffort wins');
  assert.equal(snap.profiles.p_tier1!.defaultMaxOutputTokens, 4000);
  assert.deepEqual(snap.profiles.p_tier1!.allowedModels, ['prov/multi-tier', 'prov/sole-tier']);

  assert.equal(snap.profiles.p_tier2!.defaultEffort, null);
  assert.equal(snap.profiles.p_tier2!.fallbackEffort, 'medium', 'Tier 2: sole reasoningEffort adopted');
  assert.equal('effectiveDefaultEffort' in snap.profiles.p_tier2!, false, 'legacy effectiveDefaultEffort alias MUST NOT exist');

  assert.equal(snap.profiles.p_tier3!.defaultEffort, null);
  assert.equal(snap.profiles.p_tier3!.fallbackEffort, null, 'Tier 3: multi-tier without defaultEffort -> null');

  assert.deepEqual(snap.models['prov/multi-tier'], {
    model: 'prov/multi-tier',
    providerId: 'prov',
    protocol: 'chat-completions',
    contextTokens: 128_000,
    maxOutputTokens: 8_192,
    reasoningEfforts: ['low', 'medium', 'high'],
    inputModalities: ['text', 'image'],
  });
  assert.deepEqual(snap.models['prov/no-tier']!.reasoningEfforts, []);
  assert.deepEqual(snap.models['prov/no-tier']!.inputModalities, ['text']);

  // Zero credentials / baseUrls leaked in serialized snapshot
  const json = JSON.stringify(snap);
  assert.equal(json.includes('SUPER_SECRET_CRED_REF'), false);
  assert.equal(json.includes('secret-gateway'), false);
  assert.equal(json.includes('sk-live-secret'), false);

  // Birth creation & explicit model switch MUST NOT auto-pick sole tier (preserving null semantics on disk AND wire!)
  const session = await server.createSession({ sessionId: 's-birth', profileId: 'p_tier2' });
  const main = session.conversations.foreground();
  assert.equal(main.record().activeBinding.model, 'prov/sole-tier');
  assert.equal(main.record().activeBinding.effort ?? null, null, 'birth on sole-tier MUST keep effort unset/null');
  await main.followUp('verify-no-effort-on-wire');
  await session.whenIdle();
  assert.deepEqual(seenEfforts, [undefined], 'birth on sole-tier without profile defaultEffort MUST NOT send effort on the wire');
  await main.configure({ model: 'prov/multi-tier' });
  await main.configure({ model: 'prov/sole-tier' });
  assert.equal(main.record().activeBinding.effort ?? null, null, 'explicit model switch omitting effort MUST stay null');

  // updateSurface updates modelDefaults() atomically with bumped generation & fresh cached object
  const upd = await server.updateSurface({
    profiles: [
      pTier1,
      defineProfile({
        id: 'p_tier2',
        instructions: 'Tier 2 updated default.',
        models: { default: 'prov/no-tier', allowed: ['prov/no-tier', 'prov/sole-tier', 'prov/multi-tier'] },
      }),
      pTier3,
    ],
  });
  const snap2 = server.modelDefaults();
  assert.notEqual(snap2, snap);
  assert.equal(server.modelDefaults(), snap2);
  assert.equal(snap2.generation, upd.generation);
  assert.equal(snap2.profiles.p_tier2!.defaultModel, 'prov/no-tier');
  assert.equal(snap2.profiles.p_tier2!.fallbackEffort, null);
});

// ============================================================================
// 2. Default 'fallback': updateSurface, restart idempotency, aux consumers,
//    write-boundary materialization, fallbackReason, route_handoff, explicit 400
// ============================================================================

test('Pillar 4.2: default fallback mode across updateSurface, cold restart, read/aux consumers, write-boundary materialization, route_handoff, and effort-unsupported', async t => {
  const dataDir = tempDataDir(t, 'solaris-p4-fallback-');
  const seenPayloads: Array<{ model: string; maxOutputTokens: number; effort?: string; purpose?: string; messages: ModelPayload['messages'] }> = [];

  const pingTool = defineTool({
    name: 'ping',
    description: 'Ping',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ pong: true }),
  });

  let holdToolStart = Promise.withResolvers<void>();
  let releaseTool = Promise.withResolvers<void>();
  let holdNextTool = false;

  const slowTool = defineTool({
    name: 'slow_ping',
    description: 'Slow ping',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      if (holdNextTool) {
        holdNextTool = false;
        holdToolStart.resolve();
        await releaseTool.promise;
      }
      return { ok: true };
    },
  });

  const protocol: ProviderProtocol = {
    async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
      const isCompact = req.payload.responseFormat?.name === 'compaction';
      seenPayloads.push({
        model: req.payload.model,
        maxOutputTokens: req.payload.maxOutputTokens,
        ...(req.payload.effort === undefined ? {} : { effort: req.payload.effort }),
        purpose: isCompact ? 'compaction' : 'other',
        messages: req.payload.messages,
      });
      if (isCompact) {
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
      const last = req.payload.messages.at(-1)!;
      if (last.role === 'user' && last.content === 'run-slow-tool') {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'tc_slow', name: 'slow_ping', arguments: '{}' }] };
        return;
      }
      if (last.role === 'user' && last.content === 'ask-main-now') {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'tc_ask', name: 'conversation_ask', arguments: JSON.stringify({ targetId: 'main', question: 'question from peer' }) }],
        };
        return;
      }
      yield { type: 'result', text: 'ok-' + req.payload.model, stop: 'stop' };
    },
  };

  const providerV1: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'old-m', contextTokens: 64_000, maxOutputTokens: 8_192, reasoningEfforts: ['low', 'high'] },
      { id: 'new-multi', contextTokens: 64_000, maxOutputTokens: 2_048, reasoningEfforts: ['low', 'medium'] },
      { id: 'sole-m', contextTokens: 64_000, maxOutputTokens: 2_048, reasoningEfforts: ['low', 'high'] },
    ],
  };

  const makeProfV1 = () => defineProfile({
    id: 'main',
    instructions: 'Main',
    models: { default: 'prov/old-m', allowed: ['prov/old-m', 'prov/new-multi', 'prov/sole-m'], defaultEffort: 'high', maxOutputTokens: 6_000 },
    tools: ['ping', 'slow_ping'],
    delegation: { allowedProfiles: ['main'], maxDepth: 2, maxActiveChildren: 4 },
    context: { recall: { synthesis: false } },
  });

  const server = await createAgentServer({
    dataDir: join(dataDir, 'srv'),
    profiles: [makeProfV1()],
    providers: [providerV1],
    registeredTools: [pingTool, slowTool],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 's-fb', profileId: 'main' });
  const main = session.conversations.foreground();
  assert.equal(main.record().activeBinding.model, 'prov/old-m');
  assert.equal(main.record().activeBinding.effort, 'high');
  assert.equal(main.record().activeBinding.maxOutputTokens, 6_000);

  await main.followUp('seed ' + 'A'.repeat(600));
  await session.whenIdle();

  // Retire `prov/old-m` via updateSurface -> default `bindingFallback: 'fallback'` succeeds & keeps compatible!
  const providerV2: Provider = {
    ...providerV1,
    models: [
      { id: 'new-multi', contextTokens: 64_000, maxOutputTokens: 2_048, reasoningEfforts: ['low', 'medium'] },
      { id: 'sole-m', contextTokens: 64_000, maxOutputTokens: 2_048, reasoningEfforts: ['low'] },
    ],
  };
  const profV2 = defineProfile({
    id: 'main',
    instructions: 'Main',
    // No defaultEffort + multi-tier ['low', 'medium'] -> Tier 3 -> effort: null!
    models: { default: 'prov/new-multi', allowed: ['prov/new-multi', 'prov/sole-m'] },
    tools: ['ping', 'slow_ping'],
    delegation: { allowedProfiles: ['main'], maxDepth: 2, maxActiveChildren: 4 },
  });
  await server.updateSurface({ providers: [providerV2], profiles: [profV2] });
  assert.equal(session.view().implementation?.compatible, true);

  // Close & cold reopen with V2 surface -> 100% restart idempotent (`compatible === true`)!
  await session.close();
  const reopened = await server.openSession('s-fb');
  assert.equal(reopened.view().implementation?.compatible, true);
  const mainR = reopened.conversations.foreground();
  // Pure observation still faithfully reflects persisted activeBinding before any write boundary
  assert.equal(mainR.record().activeBinding.model, 'prov/old-m');

  // ALL read/auxiliary consumers resolve in-memory with clamped maxOutputTokens & ZERO disk writes to activeBinding!
  const budgetBefore = mainR.contextBudget();
  assert.equal(budgetBefore.reservedOutputTokens, 2_048, 'inherited 6000 clamped to new-multi maxOutputTokens 2048');
  assert.equal(mainR.context().budget.reservedOutputTokens, 2_048);

  seenPayloads.length = 0;
  await mainR.probe({ prompt: 'inspect' });
  assert.equal(seenPayloads.at(-1)!.model, 'new-multi');
  assert.equal(seenPayloads.at(-1)!.maxOutputTokens, 2_048);
  assert.equal(seenPayloads.at(-1)!.effort, undefined, 'Tier 3 fallback omits effort');

  await mainR.sideband({ kind: 'audit', directivePrompt: 'audit' });
  assert.equal(seenPayloads.at(-1)!.model, 'new-multi');
  assert.equal(seenPayloads.at(-1)!.maxOutputTokens, 2_048);
  assert.equal(seenPayloads.at(-1)!.effort, undefined);

  const cmpRes = await mainR.compact();
  assert.equal(cmpRes.compacted, true);
  assert.equal(seenPayloads.at(-1)!.model, 'new-multi');
  assert.equal(mainR.record().activeBinding.model, 'prov/old-m', 'read/aux consumers MUST NOT mutate persisted activeBinding');

  // Verify `conversation_ask` tool on a conversation with retired persisted model resolves in-memory without mutating activeBinding!
  const asker = await reopened.conversations.create({ conversationId: 'asker', parentId: 'main', profileId: 'main' });
  const askProtoCallsBefore = seenPayloads.length;
  await asker.followUp('ask-main-now');
  await reopened.whenIdle();
  assert.ok(seenPayloads.length >= askProtoCallsBefore + 3, 'asker turn + main ask sideband + asker receipt follow-up');
  assert.equal(mainR.record().activeBinding.model, 'prov/old-m', 'conversation_ask MUST NOT mutate persisted activeBinding');
  await asker.close();

  // Explicit invalid overrides NEVER fall back!
  await assert.rejects(
    mainR.configure({ model: 'prov/old-m' }),
    (e: unknown) => e instanceof ServiceError && e.status === 400,
  );
  await assert.rejects(
    mainR.probe({ prompt: 'bad', model: 'prov/old-m' }),
    (e: unknown) => e instanceof ServiceError && e.status === 400,
  );

  // Watch events & write-boundary materialization via followUp -> persists new-multi + emits fallbackReason!
  const bindingEvents: WatchEvent[] = [];
  const wsAbort = new AbortController();
  const ws = reopened.watch({ conversationId: 'main', signal: wsAbort.signal });
  const pump = (async () => {
    for await (const ev of ws) {
      if (ev.type === 'conversation_binding') bindingEvents.push(ev);
    }
  })();

  await mainR.followUp('post-fallback-turn');
  await reopened.whenIdle();
  assert.equal(mainR.record().activeBinding.model, 'prov/new-multi');
  assert.equal(mainR.record().activeBinding.effort, null);
  assert.equal(mainR.record().activeBinding.maxOutputTokens, 2_048);
  assert.ok(
    bindingEvents.some(e => e.type === 'conversation_binding' && e.model === 'prov/new-multi' && e.fallbackReason === 'model-unavailable'),
    'write boundary MUST emit conversation_binding with fallbackReason: model-unavailable',
  );

  // Now test `effort-unsupported` + Tier 2 sole-tier fallback + mid-turn `route_handoff`!
  // Switch to prov/sole-m (currently supports ['low']) after restoring ['low','high'], then narrow to ['low']!
  await server.updateSurface({
    providers: [{
      ...providerV2,
      models: [
        { id: 'new-multi', contextTokens: 64_000, maxOutputTokens: 2_048, reasoningEfforts: ['low', 'medium'] },
        { id: 'sole-m', contextTokens: 64_000, maxOutputTokens: 2_048, reasoningEfforts: ['low', 'high'] },
      ],
    }],
  });
  await mainR.configure({ model: 'prov/sole-m', effort: 'high' });
  assert.equal(mainR.record().activeBinding.effort, 'high');

  // Narrow `sole-m` reasoningEfforts to `['low']` -> Tier 2 sole tier!
  await server.updateSurface({ providers: [providerV2] });
  bindingEvents.length = 0;
  await mainR.followUp('after-effort-narrow');
  await reopened.whenIdle();
  assert.equal(mainR.record().activeBinding.model, 'prov/sole-m');
  assert.equal(mainR.record().activeBinding.effort, 'low', 'Tier 2 sole tier MUST be materialized on effort-unsupported');
  assert.ok(
    bindingEvents.some(e => e.type === 'conversation_binding' && e.effort === 'low' && e.fallbackReason === 'effort-unsupported'),
  );

  // Active turn keeps Turn-Start pinnedCoreSurface (`prov/sole-m`) without crashing mid-turn,
  // then smoothly switches to `prov/new-multi` on the next turn!
  holdNextTool = true;
  holdToolStart = Promise.withResolvers<void>();
  releaseTool = Promise.withResolvers<void>();
  await mainR.followUp('run-slow-tool');
  await holdToolStart.promise;
  // Retire `prov/sole-m` while slow_ping is executing!
  await server.updateSurface({
    providers: [{
      ...providerV2,
      models: [{ id: 'new-multi', contextTokens: 64_000, maxOutputTokens: 2_048, reasoningEfforts: ['low', 'medium'] }],
    }],
    profiles: [
      defineProfile({
        id: 'main',
        instructions: 'Main',
        models: { default: 'prov/new-multi', allowed: ['prov/new-multi'] },
        tools: ['ping', 'slow_ping'],
      }),
    ],
  });
  releaseTool.resolve();
  await reopened.whenIdle();
  assert.equal(mainR.record().activeBinding.model, 'prov/sole-m', 'active turn pins Turn-Start surface cleanly');

  // Next turn smoothly materializes fallback onto `prov/new-multi`!
  await mainR.followUp('next-turn-after-retire');
  await reopened.whenIdle();
  assert.equal(mainR.record().activeBinding.model, 'prov/new-multi');
  assert.equal(mainR.record().activeBinding.effort, null);

  wsAbort.abort();
  await pump;
  await reopened.close();
});

// ============================================================================
// 3. 'strict' mode (409 effort-in-use), pendingSpawn always-409, queued directive fallback
// ============================================================================

test('Pillar 4.3: strict mode 409 effort-in-use, pendingSpawn always-409 under fallback, and queued pending-directive fallback', async t => {
  const dataDir = tempDataDir(t, 'solaris-p4-strict-');
  const prov: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'm1', contextTokens: 64_000, maxOutputTokens: 4_096, reasoningEfforts: ['low', 'high'] },
      { id: 'm2', contextTokens: 64_000, maxOutputTokens: 4_096, reasoningEfforts: ['low', 'high'] },
    ],
  };

  // Part A: bindingFallback: 'strict' rejects effort narrowing with 409 effort-in-use!
  const strictSrv = await createAgentServer({
    dataDir: join(dataDir, 'strict'),
    profiles: [
      defineProfile({
        id: 'p',
        instructions: 'P',
        models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'], defaultEffort: 'high' },
      }),
    ],
    providers: [prov],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
    bindingFallback: 'strict',
  });
  t.after(() => strictSrv.close());

  const strictSess = await strictSrv.createSession({ sessionId: 's-strict', profileId: 'p' });
  await assert.rejects(
    strictSrv.updateSurface({
      providers: [{
        ...prov,
        models: [
          { id: 'm1', contextTokens: 64_000, maxOutputTokens: 4_096, reasoningEfforts: ['low'] },
          { id: 'm2', contextTokens: 64_000, maxOutputTokens: 4_096, reasoningEfforts: ['low', 'high'] },
        ],
      }],
      profiles: [
        defineProfile({
          id: 'p',
          instructions: 'P',
          models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'], defaultEffort: 'low' },
        }),
      ],
    }),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'effort-in-use'
      && e.status === 409
      && (e.details as { effort?: string; model?: string; conversationId?: string } | undefined)?.effort === 'high'
      && (e.details as { model?: string } | undefined)?.model === 'prov/m1',
  );
  await strictSess.close();

  // Part B: default 'fallback' STILL rejects in-flight pendingSpawn model/effort contraction with 409,
  //         while allowing queued pending-directive model retirement to fall back cleanly!
  const spawnEntered = Promise.withResolvers<void>();
  const spawnRelease = Promise.withResolvers<void>();
  const proto = new MockProtocol(req => {
    const last = req.payload.messages.at(-1)!;
    if (last.role === 'user' && last.content === 'do-spawn') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{
          id: 'sp1',
          name: 'conversation_spawn',
          arguments: JSON.stringify({ conversationId: 'child1', profileId: 'w', prompt: 'work', model: 'prov/m2', effort: 'high' }),
        }],
      };
    }
    return { text: 'done:' + req.payload.model, stop: 'stop' };
  });

  const fbSrv = await createAgentServer({
    dataDir: join(dataDir, 'fb'),
    profiles: [
      defineProfile({
        id: 'root',
        instructions: 'Root',
        models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
        delegation: { allowedProfiles: ['w'], maxDepth: 2, maxActiveChildren: 4 },
      }),
      defineProfile({
        id: 'w',
        instructions: 'Worker',
        models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
      }),
    ],
    providers: [prov],
    resolveCredential: () => 'k',
    resolveSpawn: async () => {
      spawnEntered.resolve();
      await spawnRelease.promise;
      return {};
    },
    protocol: proto,
  });
  t.after(() => fbSrv.close());

  const fbSess = await fbSrv.createSession({ sessionId: 's-fb2', profileId: 'root' });
  const main = fbSess.conversations.foreground();
  await main.followUp('do-spawn');
  await spawnEntered.promise;

  // Queue a followUp referencing `prov/m2` while active
  await main.directive('followUp', [
    { type: 'model', model: 'prov/m2' },
    { type: 'message', content: 'queued-on-m2' },
  ]);

  // Narrowing `prov/m2`'s `high` effort while pendingSpawn holds `{ model: 'prov/m2', effort: 'high' }` -> ALWAYS 409 effort-in-use!
  await assert.rejects(
    fbSrv.updateSurface({
      providers: [{
        ...prov,
        models: [
          { id: 'm1', contextTokens: 64_000, maxOutputTokens: 4_096, reasoningEfforts: ['low', 'high'] },
          { id: 'm2', contextTokens: 64_000, maxOutputTokens: 4_096, reasoningEfforts: ['low'] },
        ],
      }],
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'effort-in-use' && e.status === 409,
  );
  // Removing `prov/m2` while pendingSpawn holds it -> ALWAYS 409 model-in-use!
  await assert.rejects(
    fbSrv.updateSurface({
      providers: [{ ...prov, models: [prov.models[0]!] }],
      profiles: [
        defineProfile({ id: 'root', instructions: 'Root', models: { default: 'prov/m1', allowed: ['prov/m1'] }, delegation: { allowedProfiles: ['w'], maxDepth: 2, maxActiveChildren: 4 } }),
        defineProfile({ id: 'w', instructions: 'Worker', models: { default: 'prov/m1', allowed: ['prov/m1'] } }),
      ],
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'model-in-use' && e.status === 409,
  );

  // Release spawn so child1 settles, then retire `prov/m2` while queued directive still references `prov/m2` ->
  // Actually let's test queued directive retirement cleanly on a fresh paused/active turn:
  spawnRelease.resolve();
  await fbSess.whenIdle();

  // Hold a turn so we can queue a followUp on `prov/m2` with NO pendingSpawn, then retire `prov/m2`!
  await main.configure({ model: 'prov/m1' });
  const slowGate = Promise.withResolvers<void>();
  const slowEntered = Promise.withResolvers<void>();
  const srvQueued = await createAgentServer({
    dataDir: join(dataDir, 'queued-fb'),
    profiles: [
      defineProfile({ id: 'root', instructions: 'Root', models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] } }),
    ],
    providers: [prov],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(async req => {
      const last = req.payload.messages.at(-1)!;
      if (last.role === 'user' && last.content === 'hold-me') {
        slowEntered.resolve();
        await slowGate.promise;
        return { text: 'held-done', stop: 'stop' };
      }
      return { text: 'ran-on:' + req.payload.model, stop: 'stop' };
    }),
  });
  t.after(() => srvQueued.close());
  const sq = await srvQueued.createSession({ sessionId: 's-q', profileId: 'root' });
  const mq = sq.conversations.foreground();
  await mq.followUp('hold-me');
  await slowEntered.promise;
  await mq.directive('followUp', [
    { type: 'model', model: 'prov/m2' },
    { type: 'message', content: 'queued-m2' },
  ]);
  // Retire `prov/m2` while followUp is durably queued!
  await srvQueued.updateSurface({
    providers: [{ ...prov, models: [prov.models[0]!] }],
    profiles: [
      defineProfile({ id: 'root', instructions: 'Root', models: { default: 'prov/m1', allowed: ['prov/m1'] } }),
    ],
  });
  slowGate.resolve();
  await sq.whenIdle();
  assert.equal(mq.record().activeBinding.model, 'prov/m1');
  const t2 = mq.turns().at(-1)!;
  assert.equal(t2.status, 'completed');
  if (t2.status === 'completed') assert.equal(t2.output, 'ran-on:m1');
});

// ============================================================================
// 4. Custom bindingFallback callback, invalid-fallback-binding, rewind & rebind,
//    and closed conversation immutability
// ============================================================================

test('Pillar 4.4: custom bindingFallback callback (candidate liveDefaults, reject, invalid-fallback-binding, cold-open safe degrade), rebind/rewind closed-conv immutability', async t => {
  const dataDir = tempDataDir(t, 'solaris-p4-callback-');
  const provV1: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'm1', contextTokens: 64_000, maxOutputTokens: 4_096, reasoningEfforts: ['low', 'high'] },
      { id: 'm2', contextTokens: 64_000, maxOutputTokens: 4_096, reasoningEfforts: ['low', 'high'] },
      { id: 'm3', contextTokens: 64_000, maxOutputTokens: 4_096, reasoningEfforts: ['low', 'high'] },
    ],
  };

  let mode: 'pick-m3' | 'reject' | 'throw' | 'bad-model' | 'async-promise' = 'pick-m3';
  const seenContexts: BindingFallbackContext[] = [];

  const server = await createAgentServer({
    dataDir: join(dataDir, 'cb'),
    profiles: [
      defineProfile({
        id: 'main',
        instructions: 'Main',
        models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2', 'prov/m3'], defaultEffort: 'high' },
        delegation: { allowedProfiles: ['child'], maxDepth: 2, maxActiveChildren: 4 },
      }),
      defineProfile({
        id: 'child',
        instructions: 'Child',
        models: { default: 'prov/m2', allowed: ['prov/m1', 'prov/m2', 'prov/m3'] },
      }),
    ],
    providers: [provV1],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
    bindingFallback: ctx => {
      seenContexts.push(ctx);
      if (mode === 'reject') return { action: 'reject' };
      if (mode === 'throw') throw new Error('callback exploded');
      if (mode === 'bad-model') return { action: 'fallback', model: 'prov/nonexistent' };
      if (mode === 'async-promise') return Promise.resolve({ action: 'fallback' }) as unknown as { action: 'fallback' };
      return { action: 'fallback', model: 'prov/m3', effort: null, maxOutputTokens: 1024 };
    },
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 's-cb', profileId: 'main' });
  const main = session.conversations.foreground();
  await main.configure({ model: 'prov/m2', effort: 'high' });
  const spOnM2 = session.safePoints().at(-1)!.pointId;

  // Create a closed child also bound to `prov/m2` to verify closed-conversation immutability!
  const closedChild = await session.conversations.create({
    conversationId: 'closed_c',
    parentId: 'main',
    profileId: 'child',
    model: 'prov/m2',
  });
  await closedChild.close();
  assert.equal(closedChild.record().activeBinding.model, 'prov/m2');

  const provNoM2: Provider = { ...provV1, models: provV1.models.filter(m => m.id !== 'm2') };
  const profsNoM2 = [
    defineProfile({
      id: 'main',
      instructions: 'Main',
      models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m3'], defaultEffort: 'high' },
      delegation: { allowedProfiles: ['child'], maxDepth: 2, maxActiveChildren: 4 },
    }),
    defineProfile({
      id: 'child',
      instructions: 'Child',
      models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m3'] },
    }),
  ];

  // 1) Callback rejects -> 409 model-in-use
  mode = 'reject';
  await assert.rejects(
    server.updateSurface({ providers: [provNoM2], profiles: profsNoM2 }),
    (e: unknown) => e instanceof ServiceError && e.code === 'model-in-use' && e.status === 409,
  );
  // Verify candidate liveDefaults in phase==='surface_update' ALREADY reflects provNoM2 (NOT pre-update m2)!
  const lastSurfaceCtx = seenContexts.at(-1)!;
  assert.equal(lastSurfaceCtx.phase, 'surface_update');
  assert.equal(lastSurfaceCtx.liveDefaults.models['prov/m2'], undefined);
  assert.ok(lastSurfaceCtx.liveDefaults.models['prov/m3'] !== undefined);

  // 2) Callback throws / returns bad model / returns Promise -> fail-closed 400 invalid-fallback-binding!
  for (const badMode of ['throw', 'bad-model', 'async-promise'] as const) {
    mode = badMode;
    await assert.rejects(
      server.updateSurface({ providers: [provNoM2], profiles: profsNoM2 }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-fallback-binding' && e.status === 400,
    );
  }

  // 3) Valid custom fallback picks `prov/m3` + `effort: null` + `maxOutputTokens: 1024`
  mode = 'pick-m3';
  await server.updateSurface({ providers: [provNoM2], profiles: profsNoM2 });
  assert.equal(session.view().implementation?.compatible, true);

  // Execute turn -> materializes custom callback choice on `main`, while `closed_c` stays untouched!
  await main.followUp('hello-m3');
  await session.whenIdle();
  assert.equal(main.record().activeBinding.model, 'prov/m3');
  assert.equal(main.record().activeBinding.effort, null);
  assert.equal(main.record().activeBinding.maxOutputTokens, 1024);
  assert.equal(closedChild.record().activeBinding.model, 'prov/m2', 'closed conversation MUST NEVER be mutated');

  // Rewind to `spOnM2` -> active branch already covers `prov/m3` (target of callback), so rewind succeeds and materializes `prov/m3`!
  await session.rewind(spOnM2);
  assert.equal(main.record().activeBinding.model, 'prov/m3');
  assert.equal(main.record().activeBinding.effort, null);

  // Cold open with a throwing callback MUST NOT crash openSession — marks compatible: false for read-only inspection & cancel!
  await session.close();
  // Create a session still persisted on `prov/m2` on disk, then reopen with throwing callback on provNoM2
  const srvSeed = await createAgentServer({
    dataDir: join(dataDir, 'cold-bad-cb'),
    profiles: [
      defineProfile({ id: 'main', instructions: 'Main', models: { default: 'prov/m2', allowed: ['prov/m1', 'prov/m2'] } }),
      defineProfile({ id: 'child', instructions: 'Child', models: { default: 'prov/m2', allowed: ['prov/m1', 'prov/m2'] } }),
    ],
    providers: [provV1],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  const sSeed = await srvSeed.createSession({ sessionId: 's-cold-cb', profileId: 'main' });
  const cClosed = await sSeed.conversations.create({ conversationId: 'c_dead', parentId: 'main', profileId: 'child', model: 'prov/m2' });
  await cClosed.close();
  await sSeed.close();
  await srvSeed.close();

  const srvBrokenCb = await createAgentServer({
    dataDir: join(dataDir, 'cold-bad-cb'),
    profiles: [
      defineProfile({ id: 'main', instructions: 'Main', models: { default: 'prov/m1', allowed: ['prov/m1'] } }),
      defineProfile({ id: 'child', instructions: 'Child', models: { default: 'prov/m1', allowed: ['prov/m1'] } }),
    ],
    providers: [provNoM2],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
    bindingFallback: () => { throw new Error('boom on open'); },
  });
  t.after(() => srvBrokenCb.close());
  const coldBroken = await srvBrokenCb.openSession('s-cold-cb');
  assert.equal(coldBroken.view().implementation?.compatible, false, 'throwing callback on open MUST mark compatible: false instead of crashing');
  assert.ok((coldBroken.view().implementation?.invalidFallbackBindings?.length ?? 0) >= 1);
  await coldBroken.close();
  await srvBrokenCb.close();

  // Reopen same drifted session with default `'fallback'` and call `rebind()` -> materializes `main` ONLY, `c_dead` stays immutable!
  const srvRebind = await createAgentServer({
    dataDir: join(dataDir, 'cold-bad-cb'),
    profiles: [
      defineProfile({ id: 'main', instructions: 'Main drifted', models: { default: 'prov/m1', allowed: ['prov/m1'] } }),
      defineProfile({ id: 'child', instructions: 'Child', models: { default: 'prov/m1', allowed: ['prov/m1'] } }),
    ],
    providers: [provNoM2],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srvRebind.close());
  const coldRebind = await srvRebind.openSession('s-cold-cb');
  await coldRebind.rebind();
  assert.equal(coldRebind.conversations.get('main')!.record().activeBinding.model, 'prov/m1');
  assert.equal(coldRebind.conversations.get('c_dead')!.record().activeBinding.model, 'prov/m2', 'rebind MUST NEVER rewrite closed conversation');
  await coldRebind.close();
});

// ============================================================================
// 5. Compact tombstones, >512 KiB recoverable chunked close, mid-close crash
//    recover() convergence, reparent full-subtree closing barrier
// ============================================================================

test('Pillar 4.5: compact cancel tombstones, >512 KiB recoverable chunked close + mid-close crash recover() convergence, and reparent full-subtree closing barrier', async t => {
  const dataDir = tempDataDir(t, 'solaris-p4-chunked-');
  const bigToolStarted = Promise.withResolvers<void>();
  let bigToolCount = 0;

  // Create 20 tools whose receipts / args will push close commit > 512 KiB
  const largeTools = Array.from({ length: 16 }, (_, idx) =>
    defineTool({
      name: `hold_tool_${idx}`,
      description: 'Holds until cancelled',
      parameters: { type: 'object', properties: { pad: { type: 'string' } }, required: ['pad'] },
      execute: async (_args, ctx) => {
        bigToolCount += 1;
        if (bigToolCount === 16) bigToolStarted.resolve();
        await new Promise<void>(resolve => {
          if (ctx.signal.aborted) { resolve(); return; }
          ctx.signal.addEventListener('abort', () => resolve(), { once: true });
        });
        return { done: idx };
      },
    }),
  );

  const hugePad = 'P'.repeat(42_000); // 16 * 42KB > 672 KiB > 512 KiB close chunk budget!
  const protocol = new MockProtocol(req => {
    const last = req.payload.messages.at(-1)!;
    if (last.role === 'user' && last.content === 'run-16-huge') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: largeTools.map((tool, i) => ({
          id: `tc_${i}`,
          name: tool.name,
          arguments: JSON.stringify({ pad: hugePad }),
        })),
      };
    }
    return { text: 'ok', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir: join(dataDir, 'srv'),
    profiles: [
      makeProfile({
        id: 'root',
        tools: largeTools.map(t => t.name),
        toolScheduling: { maxConcurrentTools: 20 },
        delegation: { allowedProfiles: ['worker'], maxDepth: 3, maxActiveChildren: 10 },
      }),
      makeProfile({
        id: 'worker',
        tools: largeTools.map(t => t.name),
        toolScheduling: { maxConcurrentTools: 20 },
        delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxActiveChildren: 10 },
      }),
    ],
    providers: [DEFAULT_PROVIDER],
    registeredTools: largeTools,
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 's-chunk', profileId: 'root' });
  const child = await session.conversations.create({ conversationId: 'c1', parentId: 'main', profileId: 'worker' });

  // Start 16 concurrent huge-arg calls on `c1`
  await child.followUp('run-16-huge');
  await bigToolStarted.promise;

  // Also queue large inbox event (50 KiB, wake:'never' so it stays queued until close!) & large followUp directive (50 KiB) on `c1`
  const bigInboxRes = await child.postEvent({ source: 'host', content: 'I'.repeat(50_000), requestId: 'ev-big-1', wake: 'never' });
  await child.directive('followUp', [{ type: 'message', content: 'D'.repeat(50_000) }], { requestId: 'dir-big-1' });

  // Close `c1` via `cancel({ closeConversation: true })` -> MUST split cleanly across multiple <= 512 KiB chunks without 413!
  const seqBeforeClose = getSessionJournalForInternal(session).seq;
  await child.cancel({ closeConversation: true, requestId: 'cancel-close-big-1' });
  const seqAfterClose = getSessionJournalForInternal(session).seq;
  assert.ok(seqAfterClose - seqBeforeClose >= 2, `expected multi-chunk close (>1 commits), got ${seqAfterClose - seqBeforeClose}`);
  assert.equal(child.record().lifecycle, 'closed');
  assert.equal(pointReady(getSessionJournalForInternal(session).records), true, 'after chunked close, pointReady MUST be true');

  // Inspect raw journal lines for compact tombstones & 3 chunking invariants
  const journalPath = join(dataDir, 'srv', 'sessions', 's-chunk', 'journal.jsonl');
  const rawLines = readFileSync(journalPath, 'utf8').trim().split('\n');
  const closeRows = rawLines
    .map(l => ({ bytes: Buffer.byteLength(l, 'utf8'), row: JSON.parse(l) as { seq: number; changes: Array<{ id: string; value: Record<string, unknown> }> } }))
    .filter(x => x.row.seq > seqBeforeClose);

  // Every journal row MUST stay strictly below 1 MiB
  for (const { bytes } of closeRows) {
    assert.ok(bytes <= 1024 * 1024, `journal row (${bytes}B) exceeded 1 MiB`);
  }
  // Invariant ①: First close chunk MUST already mark `conversation:c1` as `lifecycle: 'closed'`
  const firstCloseConv = closeRows[0]!.row.changes.find(c => c.id === 'conversation:c1');
  assert.equal(firstCloseConv?.value.lifecycle, 'closed', 'Chunk 1 MUST immediately seal lifecycle=closed');
  // Invariant ③: `directive:c1:cancel-close-big-1` and `point:*` safePoint MUST appear ONLY on the final chunk!
  for (let i = 0; i < closeRows.length - 1; i += 1) {
    assert.equal(
      closeRows[i]!.row.changes.some(c => c.id === 'directive:c1:cancel-close-big-1' || c.id.startsWith('point:')),
      false,
      `intermediate chunk #${i} MUST NOT commit directive idempotency or safePoint`,
    );
  }
  assert.ok(closeRows.at(-1)!.row.changes.some(c => c.id === 'directive:c1:cancel-close-big-1'));
  assert.ok(closeRows.at(-1)!.row.changes.some(c => c.id.startsWith('point:')));

  // Compact tombstones MUST strip bulky content/reduced/nextBinding while retaining identity keys!
  const allCloseChanges = closeRows.flatMap(r => r.row.changes);
  const cancelledInbox = allCloseChanges.find(c => c.id === `conv:c1:inbox:${bigInboxRes.messageId}`);
  assert.equal(cancelledInbox?.value.status, 'cancelled');
  assert.equal(cancelledInbox?.value.content, undefined, 'cancelled inbox tombstone MUST strip content');
  assert.equal(cancelledInbox?.value.source, 'host');
  const reclaimedDir = allCloseChanges.find(c => c.id === 'conv:c1:pending-directive:dir-big-1');
  assert.equal(reclaimedDir?.value.status, 'reclaimed');
  assert.equal(reclaimedDir?.value.reduced, undefined, 'reclaimed pending-directive tombstone MUST strip reduced');
  assert.equal(reclaimedDir?.value.nextBinding, undefined, 'reclaimed pending-directive tombstone MUST strip nextBinding');

  // Simulate mid-close crash: truncate journal right after Chunk 1 (so `c1` is ALREADY `closed`, while 16 calls,
  // running turn, queued inbox, and queued pending-directive remain open!), then cold reopen & `recover()`!
  await session.close();
  const crashPrefixLines = rawLines.filter(l => {
    const parsed = JSON.parse(l) as { seq: number };
    return parsed.seq <= closeRows[0]!.row.seq;
  });
  writeFileSync(journalPath, `${crashPrefixLines.join('\n')}\n`, 'utf8');
  rmSync(join(dataDir, 'srv', 'sessions', 's-chunk', 'index'), { recursive: true, force: true });

  const crashedSession = await server.openSession('s-chunk');
  assert.equal(crashedSession.conversations.get('c1')!.record().lifecycle, 'closed');
  assert.equal(pointReady(getSessionJournalForInternal(crashedSession).records), false, 'mid-close crashed journal has open work');
  const recReport = await crashedSession.recover();
  assert.ok(recReport.settledCalls >= 16);
  assert.equal(pointReady(getSessionJournalForInternal(crashedSession).records), true, 'recover() MUST converge crashed mid-close closed conversation to pointReady() === true');
  assert.equal(crashedSession.conversations.get('c1')!.record().lifecycle, 'closed');

  // Reparent full-subtree closing barrier: closing grandchild (`g_node`) blocks reparenting `p_node`!
  await crashedSession.close();
  const credEntered = Promise.withResolvers<void>();
  const releaseCred = Promise.withResolvers<void>();
  let holdCred = false;
  const srvRep = await createAgentServer({
    dataDir: join(dataDir, 'rep'),
    profiles: [
      makeProfile({ id: 'root', delegation: { allowedProfiles: ['worker'], maxDepth: 3, maxActiveChildren: 10 } }),
      makeProfile({ id: 'worker', delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxActiveChildren: 10 } }),
    ],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: async () => {
      if (holdCred) {
        holdCred = false;
        credEntered.resolve();
        await releaseCred.promise;
      }
      return 'k';
    },
    protocol: new MockProtocol(),
  });
  t.after(() => srvRep.close());
  const sRep = await srvRep.createSession({ sessionId: 's-rep', profileId: 'root' });
  await sRep.conversations.create({ conversationId: 'p_node', parentId: 'main', profileId: 'worker' });
  const gNode = await sRep.conversations.create({ conversationId: 'g_node', parentId: 'p_node', profileId: 'worker' });
  await sRep.conversations.create({ conversationId: 's_node', parentId: 'main', profileId: 'worker' });
  holdCred = true;
  await gNode.followUp('hold-in-cred');
  await credEntered.promise;

  // Begin closing `g_node`: enters `closingConversations` barrier and waits for `resolveCredential` to finish!
  const closingPromise = gNode.close();
  await new Promise(r => setTimeout(r, 25));

  // Attempting to reparent `p_node` (whose subtree contains closing `g_node`) MUST reject with 409 conversation-closed!
  await assert.rejects(
    sRep.conversations.reparent('p_node', 's_node'),
    (e: unknown) => e instanceof ServiceError && e.code === 'conversation-closed' && e.status === 409,
  );
  releaseCred.resolve();
  await closingPromise;
  await sRep.close();
});

// ============================================================================
// 6. OpenAI strict: true COMPACTION_PLAN_SCHEMA + prefix budget fitting
// ============================================================================

test('Pillar 4.6: OpenAI strict COMPACTION_PLAN_SCHEMA, schema.ts validator, compact preservedRefs:null, and compaction prefix budget fitting / compaction-input-too-large', async t => {
  const dataDir = tempDataDir(t, 'solaris-p4-compaction-');

  // 1) Schema shape strictly conforms to OpenAI `strict: true`
  assert.equal(COMPACTION_PLAN_SCHEMA.additionalProperties, false);
  const spansProp = (COMPACTION_PLAN_SCHEMA.properties as Record<string, Record<string, unknown>>).spans!;
  const spanItem = spansProp.items as Record<string, unknown>;
  assert.equal(spanItem.additionalProperties, false);
  assert.deepEqual(spanItem.required, ['action', 'startUnitId', 'endUnitId', 'summary', 'preservedRefs']);

  // `argumentViolation` supports `anyOf`, union `type: ['string', 'null']`, and `additionalProperties: false`
  assert.equal(
    argumentViolation(
      COMPACTION_PLAN_SCHEMA,
      {
        spans: [
          { action: 'compact', startUnitId: 'u_1', endUnitId: 'u_2', summary: 'Summary.', preservedRefs: null },
          { action: 'keep', startUnitId: 'u_3', endUnitId: 'u_3', summary: null, preservedRefs: [] },
        ],
      },
      'output',
      '$',
    ),
    null,
  );
  assert.notEqual(
    argumentViolation(
      COMPACTION_PLAN_SCHEMA,
      {
        spans: [
          { action: 'compact', startUnitId: 'u_1', endUnitId: 'u_1', summary: 'S', preservedRefs: null, extra: 1 },
        ],
      },
      'output',
      '$',
    ),
    null,
    'additionalProperties: false MUST reject unknown keys',
  );

  // `validateAndMaterializePlan` accepts `preservedRefs: null` and `[]` on BOTH `compact` and `keep`
  const fakeUnits = [
    { unitId: 'u_1', ordinal: 1, kind: 'user_input' as const, startMsgIndex: 0, endMsgIndex: 0, startCommitSeq: 2, endCommitSeq: 2, messages: [], estimatedTokens: 200, preview: 'u1' },
    { unitId: 'u_2', ordinal: 2, kind: 'assistant_reply' as const, startMsgIndex: 1, endMsgIndex: 1, startCommitSeq: 3, endCommitSeq: 3, messages: [], estimatedTokens: 200, preview: 'u2' },
  ];
  const matNull = validateAndMaterializePlan({
    conversationId: 'main',
    branchId: 'b1',
    units: fakeUnits,
    candidatePlan: {
      spans: [
        { action: 'compact', startUnitId: 'u_1', endUnitId: 'u_1', summary: 'Short.', preservedRefs: null },
        { action: 'keep', startUnitId: 'u_2', endUnitId: 'u_2', summary: null, preservedRefs: null },
      ],
    },
    coveredThroughSeq: 3,
    parentViewId: null,
  });
  assert.equal(matNull.ok, true);

  // 2) Compaction prefix budget fitting `[u_1..u_k]` vs zero-call `compaction-input-too-large`
  let compactCallCount = 0;
  const seenCompactUnits: string[][] = [];
  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'big-main', contextTokens: 64_000, maxOutputTokens: 4_096 },
      // Tiny compressor: contextTokens=2600, maxOutputTokens=650, headroom=200 -> availableInputBudget=1750 tokens (~5250 bytes)
      { id: 'tiny-cmp', contextTokens: 2_600, maxOutputTokens: 650 },
    ],
  };

  const proto: ProviderProtocol = {
    async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
      if (req.payload.responseFormat?.name === 'compaction') {
        compactCallCount += 1;
        const prompt = req.payload.messages.at(-1)!.content;
        const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
        seenCompactUnits.push(units);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: 'Compact prefix.', preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      yield { type: 'result', text: 'R:' + 'B'.repeat(2_000), stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir: join(dataDir, 'srv'),
    profiles: [
      defineProfile({
        id: 'p-fit',
        instructions: 'Fit test.',
        models: { default: 'prov/big-main', allowed: ['prov/big-main', 'prov/tiny-cmp'] },
        context: { headroomTokens: 200, compaction: { model: 'prov/tiny-cmp', maxOutputTokens: 400, toolsMode: 'disabled' } },
      }),
    ],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  // Case A: 4 turns (u_1..u_8, each ~670 tokens, total ~5400 tokens > 2000 availableInputBudget on tiny-cmp),
  //         while prefix `[u_1..u_k]` (k >= 1, k < 8) DOES fit -> compresses ONLY prefix and preserves tail!
  const sA = await server.createSession({ sessionId: 's-fit', profileId: 'p-fit' });
  const mainA = sA.conversations.foreground();
  await mainA.followUp('U1:' + 'A'.repeat(2_000));
  await mainA.followUp('U2:' + 'C'.repeat(2_000));
  await mainA.followUp('U3:' + 'D'.repeat(2_000));
  await mainA.followUp('U4:' + 'E'.repeat(2_000));
  await sA.whenIdle();

  const fitRes = await mainA.compact();
  assert.equal(fitRes.compacted, true);
  assert.equal(compactCallCount, 1);
  assert.ok(seenCompactUnits[0]!.length >= 1 && seenCompactUnits[0]!.length < 8, `expected strict prefix of 8 units, got ${seenCompactUnits[0]!.length}`);
  const activeView = mainA.activeCompactionView()!;
  assert.ok(activeView.coveredThroughMsgIndex < 7, 'tail units MUST remain uncovered for lock-free tail splicing');
  await sA.close();

  // Case B: Single oversized `u_1` (~9000 chars = ~3000 tokens > tiny-cmp availableInputBudget) -> ZERO LLM calls + `compaction-input-too-large`!
  const sB = await server.createSession({ sessionId: 's-too-large', profileId: 'p-fit' });
  const mainB = sB.conversations.foreground();
  const cmpEvents: WatchEvent[] = [];
  const wsAbort = new AbortController();
  const ws = sB.watch({ conversationId: 'main', signal: wsAbort.signal });
  const pump = (async () => {
    for await (const ev of ws) {
      if (ev.type === 'compaction_started' || ev.type === 'compaction_settled') cmpEvents.push(ev);
    }
  })();

  await mainB.followUp('GIANT:' + 'X'.repeat(9_000));
  await sB.whenIdle();
  const callsBefore = compactCallCount;
  const tooLargeRes = await mainB.compact();
  await new Promise(r => setTimeout(r, 20));
  wsAbort.abort();
  await pump;

  assert.equal(compactCallCount, callsBefore, 'MUST issue ZERO model calls when even [u_1] exceeds availableInputBudget');
  assert.equal(tooLargeRes.compacted, false);
  assert.equal(tooLargeRes.reason, 'compaction-input-too-large');
  assert.ok(cmpEvents.some(e => e.type === 'compaction_started'));
  assert.ok(
    cmpEvents.some(e => e.type === 'compaction_settled' && e.status === 'failed' && e.compacted === false && e.reason === 'compaction-input-too-large'),
  );
  await sB.close();
});

// ============================================================================
// 7. O(1) Monotonic Confirmed Calibration, Omit Compaction Disables Auto-Compaction,
//    Tightened isContextOverflow, Recall Budget Guard, & Sideband Stage 3 Order
// ============================================================================

test('Pillar 4.7: O(1) confirmed calibration (finalFields & late-arrival guard), omit compaction disables auto-compaction, tightened isContextOverflow, recall synthesis budget guard, and sideband onComplete throw', async t => {
  const dataDir = tempDataDir(t, 'solaris-p4-hardening-');

  // 1) Tightened `isContextOverflow`
  const byteSizeErr = streamError(
    { type: 'invalid_request_error', message: 'Request size exceeds 10MB byte limit' },
    Date.now(),
    10,
  );
  assert.notEqual(byteSizeErr.code, 'context-overflow', 'byte-size error without token/context/prompt MUST NOT be context-overflow');

  const maxSizeErr = nonSseError(
    413,
    Buffer.from(JSON.stringify({ error: { type: 'request_too_large', message: 'Request exceeds the maximum size of 32 MiB' } })),
    false,
    Date.now(),
    10,
  );
  assert.notEqual(maxSizeErr.code, 'context-overflow');

  const tokenSizeHit = streamError(
    { type: 'invalid_request_error', message: 'Request size exceeds maximum prompt token limit' },
    Date.now(),
    10,
  );
  assert.equal(tokenSizeHit.code, 'context-overflow');

  const globalExclusionHit1 = streamError(
    { type: 'invalid_request_error', message: 'Prompt is too long for your daily quota' },
    Date.now(),
    10,
  );
  assert.notEqual(globalExclusionHit1.code, 'context-overflow', 'global exclusion (daily/quota) MUST run BEFORE high-confidence phrases');

  const globalExclusionHit2 = streamError(
    { type: 'invalid_request_error', message: 'maximum context length exceeded because max_output_tokens is invalid' },
    Date.now(),
    10,
  );
  assert.notEqual(globalExclusionHit2.code, 'context-overflow', 'global exclusion (max_output_tokens) MUST run BEFORE high-confidence phrases');

  // 2) Omit `Profile.context.compaction` disables ALL auto-compaction (75% soft AND 95% hard)!
  let noCompactCalls = 0;
  const provSmall: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'sm', contextTokens: 3_000, maxOutputTokens: 300 }],
  };
  const srvNoCmp = await createAgentServer({
    dataDir: join(dataDir, 'no-cmp'),
    profiles: [
      defineProfile({
        id: 'plain',
        instructions: 'Plain without compaction.',
        models: { default: 'prov/sm' },
        context: { headroomTokens: 200 },
        // `compaction` intentionally omitted!
      }),
    ],
    providers: [provSmall],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(req => {
      if (req.payload.responseFormat?.name === 'compaction') {
        noCompactCalls += 1;
      }
      return { text: 'ok', stop: 'stop' };
    }),
  });
  t.after(() => srvNoCmp.close());
  const sNoCmp = await srvNoCmp.createSession({ sessionId: 's-nocmp', profileId: 'plain' });
  const mNoCmp = sNoCmp.conversations.foreground();
  // Cross >75% watermark (availableInput = 2500 -> 2000 tokens ~ 6000 chars)
  await mNoCmp.followUp('Q'.repeat(6_000));
  await sNoCmp.whenIdle();
  assert.equal(noCompactCalls, 0, 'omitting context.compaction MUST disable soft-watermark auto-compaction');
  // Cross >95% hard watermark (push over 2500 tokens) -> fails context-overflow with ZERO auto-compaction!
  await mNoCmp.followUp('R'.repeat(3_000));
  await sNoCmp.whenIdle();
  assert.equal(noCompactCalls, 0, 'omitting context.compaction MUST disable hard-watermark blocking auto-compaction');
  const lastNoCmpTurn = mNoCmp.turns().at(-1)!;
  assert.equal(lastNoCmpTurn.status, 'failed');
  if (lastNoCmpTurn.status === 'failed') {
    assert.equal(lastNoCmpTurn.code, 'context-overflow');
  }
  await sNoCmp.close();

  // 3) O(1) confirmed calibration (`finalFields` guard, downward reset to 1.0, late-arrival isolation)
  let nextUsage: { input: number; output: number } = { input: 15_000, output: 10 };
  let nextFinalFields: Array<'input' | 'output'> = ['output']; // unconfirmed input!
  const calProv: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'cal', contextTokens: 40_000, maxOutputTokens: 2_000 }],
  };
  const srvCal = await createAgentServer({
    dataDir: join(dataDir, 'cal'),
    profiles: [
      defineProfile({
        id: 'p-cal',
        instructions: 'Cal',
        models: { default: 'prov/cal' },
        context: { headroomTokens: 1_000, compaction: { backgroundTriggerRatio: 0.90, blockingLimitRatio: 0.98 } },
      }),
    ],
    providers: [calProv],
    resolveCredential: () => 'k',
    protocol: {
      async *stream(req): AsyncIterable<ModelEvent> {
        if (req.payload.responseFormat?.name === 'compaction') {
          const prompt = req.payload.messages.at(-1)!.content;
          const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
          yield {
            type: 'result',
            text: JSON.stringify({
              spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: 'Cmp.', preservedRefs: null }],
            }),
            stop: 'stop',
          };
          return;
        }
        yield { type: 'usage', usage: nextUsage, finalFields: nextFinalFields };
        yield { type: 'result', text: 'ok', stop: 'stop' };
      },
    },
  });
  t.after(() => srvCal.close());
  const sCal = await srvCal.createSession({ sessionId: 's-cal4', profileId: 'p-cal' });
  const mCal = sCal.conversations.foreground();

  // Turn 1: unconfirmed input (`finalFields: ['output']`) MUST be ignored -> ratio stays 1.0!
  nextUsage = { input: 15_000, output: 10 };
  nextFinalFields = ['output'];
  await mCal.followUp('A'.repeat(18_000)); // rawEst ~ 6_000
  await sCal.whenIdle();
  assert.equal(
    resolveInputTokenCalibrationRatio({
      records: getSessionJournalForInternal(sCal).records,
      conversationId: 'main',
      activeModel: 'prov/cal',
      activeCompactionView: null,
      compactionViewCommitSeq: 0,
    }),
    1.0,
    'unconfirmed input (missing from finalFields) MUST NOT qualify for calibration',
  );

  // Turn 2: confirmed input (`finalFields: ['input', 'output']`) -> ratio jumps to ~2.0 (with 0 preads)!
  nextUsage = { input: 16_000, output: 10 };
  nextFinalFields = ['input', 'output'];
  await mCal.followUp('small');
  await sCal.whenIdle();
  getSessionJournalForInternal(sCal).resetReadStats();
  const r2 = resolveInputTokenCalibrationRatio({
    records: getSessionJournalForInternal(sCal).records,
    conversationId: 'main',
    activeModel: 'prov/cal',
    activeCompactionView: null,
    compactionViewCommitSeq: 0,
  });
  assert.equal(getSessionJournalForInternal(sCal).getReadStats().preadCount, 0);
  assert.ok(r2 > 1.8, `confirmed input should raise ratio > 1.8, got ${r2}`);

  // Turn 3: unconfirmed input again MUST NOT overwrite the confirmed Turn 2 slot!
  nextUsage = { input: 100, output: 10 };
  nextFinalFields = ['output'];
  await mCal.followUp('tiny');
  await sCal.whenIdle();
  const r3 = resolveInputTokenCalibrationRatio({
    records: getSessionJournalForInternal(sCal).records,
    conversationId: 'main',
    activeModel: 'prov/cal',
    activeCompactionView: null,
    compactionViewCommitSeq: 0,
  });
  assert.equal(r3, r2, 'subsequent unconfirmed attempt MUST NOT overwrite prior confirmed calibration slot');

  // Turn 4: newer confirmed input <= rawEst DOES advance the slot monotonically -> ratio drops back to 1.0!
  nextUsage = { input: 5_000, output: 10 };
  nextFinalFields = ['input', 'output'];
  await mCal.followUp('tiny2');
  await sCal.whenIdle();
  const r4 = resolveInputTokenCalibrationRatio({
    records: getSessionJournalForInternal(sCal).records,
    conversationId: 'main',
    activeModel: 'prov/cal',
    activeCompactionView: null,
    compactionViewCommitSeq: 0,
  });
  assert.equal(r4, 1.0, 'newer confirmed attempt with actualInput <= rawEst MUST reset ratio to 1.0');

  // Late-arrival isolation: even when an attempt commits at seq > compactionViewCommitSeq, if its frozen
  // `request:<ref>` had `requestCommitSeq <= compactionViewCommitSeq`, it MUST be ignored (`ratio === 1.0`)!
  const lateMap = new Map<string, unknown>([
    ['request:r-old', { purpose: 'turn', model: 'prov/cal', owner: { conversationId: 'main' }, estimatedInputTokens: 6_000 }],
    ['attempt:r-old:1', { number: 1, status: 'succeeded', usage: { input: 15_000, output: 10 }, finalFields: ['input', 'output'] }],
  ]);
  const seqLookup = (id: string): number | undefined => (id === 'request:r-old' ? 5 : id === 'attempt:r-old:1' ? 12 : undefined);
  assert.equal(
    resolveInputTokenCalibrationRatio({
      records: lateMap,
      conversationId: 'main',
      activeModel: 'prov/cal',
      activeCompactionView: null,
      compactionViewCommitSeq: 10, // compaction committed AFTER request freeze (5) but BEFORE late attempt (12)!
      firstCommitSeq: seqLookup,
    }),
    1.0,
    'late-arriving attempt whose requestCommitSeq <= compactionViewCommitSeq MUST NOT pollute post-compaction calibration',
  );

  // 4) Sideband Stage 3 commit order when `onComplete` throws:
  //    `request.result` + `attempt(succeeded)` + `usage` event ARE persisted, `sideband:<runId>` is `failed`,
  //    and `pointReady() === true` (never poisoned)!
  const usageEvents: WatchEvent[] = [];
  const wsAbort = new AbortController();
  const ws = sCal.watch({ conversationId: 'main', signal: wsAbort.signal });
  const pump = (async () => {
    for await (const ev of ws) {
      if (ev.type === 'usage') usageEvents.push(ev);
    }
  })();

  await assert.rejects(
    mCal.sideband({
      kind: 'audit_boom',
      directivePrompt: 'audit me',
      onComplete: () => {
        throw new Error('host-onComplete-boom');
      },
    }),
    /host-onComplete-boom/,
  );
  await new Promise(r => setTimeout(r, 20));
  wsAbort.abort();
  await pump;

  assert.ok(usageEvents.length >= 1, 'usage event MUST be emitted before onComplete runs');
  let foundFailedSideband = false;
  let foundSucceededAttempt = false;
  let foundCompletedRequest = false;
  for (const [k, v] of getSessionJournalForInternal(sCal).records) {
    if (k.startsWith('sideband:main:') && typeof v === 'object' && v !== null) {
      const sb = v as { kind?: string; status?: string; requestRef?: string };
      if (sb.kind === 'audit_boom') {
        assert.equal(sb.status, 'failed', 'sideband:<runId> MUST settle to failed when onComplete throws');
        foundFailedSideband = true;
        const reqRec = getSessionJournalForInternal(sCal).records.get(`request:${sb.requestRef}`) as { result?: { text?: string } } | undefined;
        const attRec = getSessionJournalForInternal(sCal).records.get(`attempt:${sb.requestRef}:1`) as { status?: string } | undefined;
        foundCompletedRequest = reqRec?.result?.text === 'ok';
        foundSucceededAttempt = attRec?.status === 'succeeded';
      }
    }
  }
  assert.equal(foundFailedSideband, true);
  assert.equal(foundCompletedRequest, true, 'request.result MUST remain persisted even if onComplete throws');
  assert.equal(foundSucceededAttempt, true, 'attempt(succeeded) MUST remain persisted even if onComplete throws');
  assert.equal(pointReady(getSessionJournalForInternal(sCal).records), true, 'pointReady MUST stay true after onComplete throw');
  await sCal.close();

  // 5) `recall_context` synthesis pre-send `availableInputBudget` guard (zero synthesis model call when over budget!)
  let synthCalls = 0;
  const tinyRecallProv: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'big', contextTokens: 64_000, maxOutputTokens: 2_048 },
      // Tiny window: contextTokens=1500, maxOut=512, headroom=200 -> availableInputBudget=788 tokens!
      { id: 'tiny-recall', contextTokens: 1_500, maxOutputTokens: 512 },
    ],
  };
  const srvRecall = await createAgentServer({
    dataDir: join(dataDir, 'recall'),
    profiles: [
      defineProfile({
        id: 'p-rec',
        instructions: 'Recall guard',
        models: { default: 'prov/big', allowed: ['prov/big', 'prov/tiny-recall'] },
        context: { headroomTokens: 200, recall: { synthesis: true } },
      }),
    ],
    providers: [tinyRecallProv],
    resolveCredential: () => 'k',
    protocol: {
      async *stream(req): AsyncIterable<ModelEvent> {
        if (req.payload.responseFormat?.name === 'compaction') {
          const prompt = req.payload.messages.at(-1)!.content;
          const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
          yield {
            type: 'result',
            text: JSON.stringify({
              spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: 'Compact.', preservedRefs: null }],
            }),
            stop: 'stop',
          };
          return;
        }
        if (req.payload.messages[0]?.content.includes('synthesize concise answers')) {
          synthCalls += 1;
          yield { type: 'result', text: '{"status":"answered","answer":"x","citations":[]}', stop: 'stop' };
          return;
        }
        const last = req.payload.messages.at(-1)!;
        if (last.role === 'user' && last.content === 'do-recall') {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [{ id: 'rc_ov', name: 'recall_context', arguments: JSON.stringify({ query: 'NEEDLE_TOKEN' }) }],
          };
          return;
        }
        yield { type: 'result', text: 'done', stop: 'stop' };
      },
    },
  });
  t.after(() => srvRecall.close());
  const sRec = await srvRecall.createSession({ sessionId: 's-rec', profileId: 'p-rec' });
  const mRec = sRec.conversations.foreground();
  await mRec.followUp('NEEDLE_TOKEN ' + 'N'.repeat(4_500));
  await sRec.whenIdle();
  const cRes = await mRec.compact();
  assert.equal(cRes.compacted, true);

  // Switch to `tiny-recall` whose `availableInputBudget` (~788 tokens) fits the short compacted anchor + 'do-recall',
  // while `recall_context`'s synthesis prompt over the 4500-char matched evidence exceeds 788 tokens!
  await mRec.configure({ model: 'prov/tiny-recall' });
  await mRec.followUp('do-recall');
  await sRec.whenIdle();
  assert.equal(synthCalls, 0, 'recall_context synthesis MUST NOT call model when payload exceeds availableInputBudget');
  const recallToolMsg = mRec.rawMessages().find(m => m.role === 'tool' && m.name === 'recall_context');
  assert.ok(recallToolMsg !== undefined);
  assert.ok(recallToolMsg.content.includes('unavailable'), 'verbatim recall result MUST report synthesis unavailable');
  await sRec.close();
});

// ============================================================================
// 8. Independent Review Regressions: P1-1 (warm+cold waitGraph), P1-3 (steerQueue
//    reclaim), and P1-4 (multi-conv no-arg resume() atomic 429 preflight)
// ============================================================================

test('Pillar 4.8: P1-1 warm/cold waitGraph delegation sync on pause/resume, P1-3 interrupt reclaim clears steerQueue, and P1-4 atomic multi-conv resume 429', async t => {
  const dataDir = tempDataDir(t, 'solaris-p4-rev1-');

  // --- P1-1 Warm + Cold: waitGraph removes delegator outbound edges on pause & restores them on cold resume ---
  let holdWorkerStart = Promise.withResolvers<void>();
  let releaseWorker = Promise.withResolvers<void>();
  let workerStep = 0;

  const holdWorkerTool = defineTool({
    name: 'hold_worker',
    description: 'Hold worker deterministically',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      holdWorkerStart.resolve();
      await releaseWorker.promise;
      return { released: true };
    },
  });

  const proto1: ProviderProtocol = {
    async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
      const msgs = req.payload.messages;
      const last = msgs.at(-1)!;
      if (last.role === 'user' && last.content === 'delegate-warm') {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'del_warm', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'worker', prompt: 'warm-job' }) }],
        };
        return;
      }
      if (last.role === 'user' && last.content === 'delegate-cold') {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'del_cold', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'worker', prompt: 'cold-job' }) }],
        };
        return;
      }
      if (last.role === 'event' && last.event === 'delegation_assigned' && last.content.includes('warm-job')) {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'hw1', name: 'hold_worker', arguments: '{}' }] };
        return;
      }
      if (last.role === 'tool' && last.callId === 'hw1') {
        workerStep += 1;
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'obs_warm', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['main'], wait: true }) }],
        };
        return;
      }
      if (last.role === 'event' && last.event === 'delegation_assigned' && last.content.includes('cold-job')) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'ask_cold', name: 'ask_user', arguments: JSON.stringify({ question: 'continue?' }) }],
        };
        return;
      }
      if (last.role === 'tool' && last.callId === 'ask_cold') {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'obs_cold', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['main'], wait: true }) }],
        };
        return;
      }
      yield { type: 'result', text: 'done', stop: 'stop' };
    },
  };

  const makeProfiles1 = () => [
    defineProfile({
      id: 'main',
      instructions: 'Main',
      models: { default: 'prov/fast' },
      tools: ['hold_worker'],
      delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxActiveChildren: 4 },
    }),
    defineProfile({
      id: 'worker',
      instructions: 'Worker',
      models: { default: 'prov/fast' },
      tools: ['hold_worker'],
      delegation: { allowCommunication: true, maxDepth: 0, maxActiveChildren: 0 },
      humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 },
    }),
  ];

  const srv1 = await createAgentServer({
    dataDir: join(dataDir, 'p1-1'),
    profiles: makeProfiles1(),
    providers: [DEFAULT_PROVIDER],
    registeredTools: [holdWorkerTool],
    resolveCredential: () => 'k',
    protocol: proto1,
  });
  t.after(() => srv1.close());

  const s1 = await srv1.createSession({ sessionId: 's-wg', profileId: 'main' });
  const main1 = s1.conversations.foreground();
  const worker1 = await s1.conversations.create({ conversationId: 'worker', parentId: 'main', profileId: 'worker' });

  // Warm P1-1: main delegates -> worker holds -> main pauses (user_interrupt) -> worker observes main(wait=true) -> NO false deadlock!
  await main1.followUp('delegate-warm');
  await holdWorkerStart.promise;
  // Wait briefly for main to enter CompletionGate Step 2
  for (let i = 0; i < 40 && main1.phase() !== 'SuspendedWait' && main1.phase() !== 'CompletionGate'; i += 1) {
    await new Promise(r => setTimeout(r, 10));
  }
  await main1.interrupt([]);
  for (let i = 0; i < 50 && main1.record().lifecycle !== 'paused'; i += 1) {
    await new Promise(r => setTimeout(r, 10));
  }
  assert.equal(main1.record().lifecycle, 'paused');

  releaseWorker.resolve();
  await worker1.whenIdle();
  assert.equal(workerStep, 1);
  const obsWarmMsg = worker1.rawMessages().find(m => m.role === 'tool' && m.callId === 'obs_warm');
  assert.ok(obsWarmMsg !== undefined);
  assert.equal(obsWarmMsg.isError, false, 'paused delegator outbound edge MUST be removed so worker observe(main, wait=true) does NOT false-deadlock');
  assert.ok(obsWarmMsg.content.includes('"reason":"settled"'));

  // Finish main1's paused turn cleanly
  await main1.resume();
  await s1.whenIdle();

  // Cold P1-1: main delegates -> worker parks on pending ask_user -> main pauses -> close & cold reopen + recover + resume(main) -> worker observe(main, wait=true) MUST detect real deadlock!
  await main1.followUp('delegate-cold');
  for (let i = 0; i < 80 && s1.interactions.listPending({ conversationId: 'worker' }).length === 0; i += 1) {
    await new Promise(r => setTimeout(r, 10));
  }
  assert.equal(s1.interactions.listPending({ conversationId: 'worker' }).length, 1);
  for (let i = 0; i < 40 && main1.phase() !== 'SuspendedWait' && main1.phase() !== 'CompletionGate'; i += 1) {
    await new Promise(r => setTimeout(r, 10));
  }
  await main1.interrupt([]);
  for (let i = 0; i < 50 && main1.record().lifecycle !== 'paused'; i += 1) {
    await new Promise(r => setTimeout(r, 10));
  }
  assert.equal(main1.record().lifecycle, 'paused');
  await s1.close();

  const s1Reopened = await srv1.openSession('s-wg');
  await s1Reopened.recover();
  const main1R = s1Reopened.conversations.get('main')!;
  const worker1R = s1Reopened.conversations.get('worker')!;
  assert.equal(main1R.record().lifecycle, 'paused');
  assert.equal(worker1R.record().lifecycle, 'active');

  // Resume main -> startLoop(isResuming=true) MUST restore main -> worker mirror edge in waitGraph!
  await s1Reopened.resume('main');
  assert.equal(main1R.record().lifecycle, 'active');
  const pendingAsk = s1Reopened.interactions.listPending({ conversationId: 'worker' })[0]!;
  await s1Reopened.interactions.resolve(pendingAsk.interactionId, { answer: 'go' });
  await s1Reopened.whenIdle();

  const obsColdMsg = worker1R.rawMessages().find(m => m.role === 'tool' && m.callId === 'obs_cold');
  assert.ok(obsColdMsg !== undefined);
  assert.equal(obsColdMsg.isError, true, 'resumed delegator outbound edge MUST be restored so worker observe(main, wait=true) detects real cycle');
  assert.ok(obsColdMsg.content.includes('deadlock-detected'));
  await s1Reopened.close();

  // --- P1-3: interrupt({ reclaimQueuedInputs: true }) MUST clear in-memory steerQueue (no split-brain) ---
  let holdP13Start = Promise.withResolvers<void>();
  let releaseP13 = Promise.withResolvers<void>();
  const seenSteerPrompts: string[] = [];

  const holdP13Tool = defineTool({
    name: 'hold_p13',
    description: 'Hold',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      holdP13Start.resolve();
      await releaseP13.promise;
      return { ok: true };
    },
  });

  const srvP13 = await createAgentServer({
    dataDir: join(dataDir, 'p1-3'),
    profiles: [
      defineProfile({
        id: 'p13',
        instructions: 'P13',
        models: { default: 'prov/fast' },
        tools: ['hold_p13'],
      }),
    ],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [holdP13Tool],
    resolveCredential: () => 'k',
    protocol: {
      async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
        for (const m of req.payload.messages) {
          if (m.role === 'user') seenSteerPrompts.push(m.content);
        }
        const last = req.payload.messages.at(-1)!;
        if (last.role === 'user' && last.content === 'start-hold') {
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'hp13', name: 'hold_p13', arguments: '{}' }] };
          return;
        }
        yield { type: 'result', text: 'finished', stop: 'stop' };
      },
    },
  });
  t.after(() => srvP13.close());

  const sP13 = await srvP13.createSession({ sessionId: 's-p13', profileId: 'p13' });
  const cP13 = sP13.conversations.foreground();
  await cP13.followUp('start-hold');
  await holdP13Start.promise;

  // Queue a steer while tool is running, then reclaim via interrupt({ reclaimQueuedInputs: true })!
  await cP13.steer('GHOST_STEER_MUST_NOT_RUN');
  await cP13.interrupt([{ type: 'message', content: 'REPLACEMENT_INTERRUPT' }], { reclaimQueuedInputs: true });
  releaseP13.resolve();
  await sP13.whenIdle();

  assert.ok(seenSteerPrompts.includes('REPLACEMENT_INTERRUPT'));
  assert.ok(
    !seenSteerPrompts.includes('GHOST_STEER_MUST_NOT_RUN'),
    'interrupt({ reclaimQueuedInputs: true }) MUST clear in-memory steerQueue so reclaimed steer NEVER executes',
  );
  await sP13.close();

  // --- P1-4: Multi-conversation no-arg session.resume() 429 MUST be atomic (ZERO partial wake of earlier paused conv) ---
  const srvP14 = await createAgentServer({
    dataDir: join(dataDir, 'p1-4'),
    profiles: [
      defineProfile({
        id: 'p14',
        instructions: 'P14',
        models: { default: 'prov/fast' },
        delegation: { allowedProfiles: ['p14'], maxDepth: 2, maxActiveChildren: 4 },
        limits: { maxSessionTokens: 100 },
      }),
    ],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: {
      async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
        const last = req.payload.messages.at(-1)!;
        if (last.role === 'user' && last.content === 'trigger-quota-pause') {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [{ id: 'tc_q', name: 'conversation_observe', arguments: '{}' }],
            usage: { input: 60, output: 60 },
            finalFields: ['input', 'output'],
          };
          return;
        }
        yield { type: 'result', text: 'ok', stop: 'stop', usage: { input: 10, output: 10 }, finalFields: ['input', 'output'] };
      },
    },
  });
  t.after(() => srvP14.close());

  const sP14 = await srvP14.createSession({ sessionId: 's-p14', profileId: 'p14' });
  const cMain14 = sP14.conversations.foreground();
  const cChild14 = await sP14.conversations.create({ conversationId: 'z_child', parentId: 'main', profileId: 'p14' });

  // Park `main` (first in registry order) as `paused(user_interrupt)`
  await cMain14.interrupt([]);
  assert.equal(cMain14.record().lifecycle, 'paused');
  assert.equal(cMain14.record().pauseReason, 'user_interrupt');

  // Drive `z_child` (second in registry order) past `maxSessionTokens = 100` -> `paused(quota_paused)`!
  await cChild14.followUp('trigger-quota-pause');
  await sP14.whenIdle();
  assert.equal(cChild14.record().lifecycle, 'paused');
  assert.equal(cChild14.record().pauseReason, 'quota_paused');

  const seqBefore = sP14.activity().commitSeq;
  await assert.rejects(
    sP14.resume(),
    (e: unknown) => e instanceof ServiceError && e.code === 'session-token-quota-reached' && e.status === 429,
  );
  assert.equal(cMain14.record().lifecycle, 'paused', 'earlier paused conversation MUST NOT be partially woken when no-arg resume() fails 429');
  assert.equal(cChild14.record().lifecycle, 'paused');
  assert.equal(sP14.activity().commitSeq, seqBefore, 'no-arg resume() 429 MUST commit zero records');
  await sP14.close();
});

// ============================================================================
// 9. Independent Review Regressions: P1-2 (2x updateSurface shrink), P1-5
//    (paused delegator queued delegation), P1-6 (reparent closed 409),
//    P1-7 (isReservedToolName conversation_*), P1-8 (delegate error order)
// ============================================================================

test('Pillar 4.9: P1-2 consecutive 2x surface shrink, P1-5 paused delegator queued delegation survival, P1-6 reparent closed 409, P1-7 reserved conversation_* prefix, and P1-8 delegate error precedence', async t => {
  const dataDir = tempDataDir(t, 'solaris-p4-rev2-');

  // --- P1-7: Reserved `conversation_*` namespace prefix rejected across defineTool, snapshot, and defineProfile ---
  assert.equal(isReservedToolName('conversation_custom'), true);
  assert.equal(isReservedToolName('conversation_anything_123'), true);
  assert.equal(isReservedToolName('normal_tool'), false);
  assert.throws(
    () => defineTool({ name: 'conversation_custom', description: 'bad', parameters: { type: 'object', properties: {} }, execute: () => ({}) }),
    (e: unknown) => e instanceof ServiceError && e.code === 'reserved-tool-name' && e.status === 400,
  );
  await assert.rejects(
    createAgentServer({
      dataDir: join(dataDir, 'p1-7-raw'),
      profiles: [defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/fast' } })],
      providers: [DEFAULT_PROVIDER],
      registeredTools: [
        { name: 'conversation_custom', description: 'raw', parameters: { type: 'object', properties: {} }, execute: () => ({}) } as never,
      ],
      resolveCredential: () => 'k',
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'reserved-tool-name' && e.status === 400,
  );
  await assert.rejects(
    createAgentServer({
      dataDir: join(dataDir, 'p1-7-dyn'),
      profiles: [defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/fast' } })],
      providers: [DEFAULT_PROVIDER],
      toolGroups: {
        g1: {
          tools: [
            { name: 'conversation_custom', description: 'dyn', parameters: { type: 'object', properties: {} }, execute: () => ({}) } as never,
          ],
        },
      },
      resolveCredential: () => 'k',
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'reserved-tool-name' && e.status === 400,
  );
  assert.throws(
    () => defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/fast' }, tools: ['conversation_custom'] }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile',
  );
  assert.throws(
    () => defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/fast' }, deferredTools: ['conversation_custom'] }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile',
  );

  // --- P1-2: Consecutive 2x updateSurface shrink (1st fallback m1 -> m3 without write boundary; 2nd removes m3 -> MUST throw 409!) ---
  const prov3: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'm1', contextTokens: 64_000, maxOutputTokens: 4_096 },
      { id: 'm2', contextTokens: 64_000, maxOutputTokens: 4_096 },
      { id: 'm3', contextTokens: 64_000, maxOutputTokens: 4_096 },
    ],
  };
  const srvP12 = await createAgentServer({
    dataDir: join(dataDir, 'p1-2'),
    profiles: [
      defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2', 'prov/m3'] } }),
    ],
    providers: [prov3],
    bindingFallback: (ctx: BindingFallbackContext) => {
      if (ctx.liveDefaults.models['prov/m3'] !== undefined) {
        return { action: 'fallback', model: 'prov/m3' };
      }
      return { action: 'reject' };
    },
    resolveCredential: () => 'k',
    protocol: new MockProtocol([]),
  });
  t.after(() => srvP12.close());

  const sP12 = await srvP12.createSession({ sessionId: 's-p12', profileId: 'p' });
  assert.equal(sP12.conversations.foreground().record().activeBinding.model, 'prov/m1');

  // Shrink #1: remove m1 (leaving m2, m3) -> custom callback resolves m1 -> m3! Persisted binding is still m1!
  await srvP12.updateSurface({
    providers: [{ ...prov3, models: prov3.models.filter(m => m.id !== 'm1') }],
    profiles: [defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/m2', allowed: ['prov/m2', 'prov/m3'] } })],
  });
  assert.equal(sP12.view().implementation?.compatible, true);
  assert.equal(sP12.conversations.foreground().record().activeBinding.model, 'prov/m1');

  // Shrink #2: remove m3 (leaving only m2) -> callback returns 'reject' -> MUST NOT skip and MUST reject with 409 model-in-use!
  await assert.rejects(
    srvP12.updateSurface({
      providers: [{ ...prov3, models: prov3.models.filter(m => m.id === 'm2') }],
      profiles: [defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/m2', allowed: ['prov/m2'] } })],
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'model-in-use' && e.status === 409,
  );
  await sP12.close();

  // Cross-language edge case B: cold-drifted session on `prevSurface` MUST STILL fail-closed with `400 invalid-fallback-binding`
  // if the custom `bindingFallback` callback throws or returns an invalid binding on `candidate` during `updateSurface`!
  const driftDir = join(dataDir, 'p1-2-cold-bad-cb');
  const srvSeed = await createAgentServer({
    dataDir: driftDir,
    profiles: [
      defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] } }),
      defineProfile({ id: 'other', instructions: 'O', models: { default: 'prov/m2', allowed: ['prov/m2'] } }),
    ],
    providers: [prov3],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([]),
  });
  const sSeed = await srvSeed.createSession({ sessionId: 's-cold-cb', profileId: 'p' });
  await sSeed.close();
  await srvSeed.close();

  let throwOnCandidate = false;
  const srvColdCb = await createAgentServer({
    dataDir: driftDir,
    profiles: [
      defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/m2', allowed: ['prov/m2', 'prov/m3'] } }),
      defineProfile({ id: 'other', instructions: 'O', models: { default: 'prov/m2', allowed: ['prov/m2', 'prov/m3'] } }),
    ],
    providers: [{ ...prov3, models: prov3.models.filter(m => m.id !== 'm1') }],
    bindingFallback: (ctx: BindingFallbackContext) => {
      if (throwOnCandidate && ctx.phase === 'surface_update') {
        throw new Error('broken-fallback-on-candidate');
      }
      return { action: 'reject' };
    },
    resolveCredential: () => 'k',
    protocol: new MockProtocol([]),
  });
  t.after(() => srvColdCb.close());
  const sCold = await srvColdCb.openSession('s-cold-cb');
  assert.equal(sCold.view().implementation?.compatible, false, 'session starts cold-drifted on prevSurface');
  throwOnCandidate = true;
  await assert.rejects(
    srvColdCb.updateSurface({
      providers: [{ ...prov3, models: prov3.models.filter(m => m.id === 'm2') }],
      profiles: [
        defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/m2', allowed: ['prov/m2'] } }),
        defineProfile({ id: 'other', instructions: 'O', models: { default: 'prov/m2', allowed: ['prov/m2'] } }),
      ],
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-fallback-binding' && e.status === 400,
    'updateSurface MUST fail-closed 400 invalid-fallback-binding even when session was cold-drifted on prevSurface',
  );
  await sCold.close();

  // --- P1-5 (paused delegator queued delegation survival), P1-6 (reparent closed 409), & P1-8 (delegate error precedence) ---
  const holdBusyStart = Promise.withResolvers<void>();
  const releaseBusy = Promise.withResolvers<void>();
  const holdBusyTool = defineTool({
    name: 'hold_busy',
    description: 'Hold busy worker',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      holdBusyStart.resolve();
      await releaseBusy.promise;
      return { ok: true };
    },
  });

  const srvMisc = await createAgentServer({
    dataDir: join(dataDir, 'p1-568'),
    profiles: [
      defineProfile({
        id: 'p',
        instructions: 'P',
        models: { default: 'prov/fast' },
        tools: ['hold_busy'],
        delegation: { allowedProfiles: ['p'], maxDepth: 3, maxActiveChildren: 8 },
        humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 },
      }),
    ],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [holdBusyTool],
    resolveCredential: () => 'k',
    protocol: {
      async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
        const last = req.payload.messages.at(-1)!;
        if (last.role === 'user' && last.content === 'test-delegate-precedence') {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [
              { id: 'd_self', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'main', prompt: 'x', artifactRefs: ['NOT_VALID'] }) },
              { id: 'd_missing', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'ghost', prompt: 'x', artifactRefs: ['NOT_VALID'] }) },
              { id: 'd_closed', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'closed_c', prompt: 'x', artifactRefs: ['NOT_VALID'] }) },
              { id: 'd_paused', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'paused_c', prompt: 'x', artifactRefs: ['NOT_VALID'] }) },
              { id: 'd_badref', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'idle_c', prompt: 'x', artifactRefs: ['NOT_VALID'] }) },
            ],
          };
          return;
        }
        if (last.role === 'user' && last.content === 'hold-worker-hitl') {
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'w_ask', name: 'ask_user', arguments: JSON.stringify({ question: 'wait' }) }] };
          return;
        }
        if (last.role === 'user' && last.content === 'queue-del-to-busy') {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [{ id: 'd_queued', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'busy_w', prompt: 'queued-job' }) }],
          };
          return;
        }
        yield { type: 'result', text: 'ok', stop: 'stop' };
      },
    },
  });
  t.after(() => srvMisc.close());

  const sMisc = await srvMisc.createSession({ sessionId: 's-misc', profileId: 'p' });
  const mMisc = sMisc.conversations.foreground();
  const closedC = await sMisc.conversations.create({ conversationId: 'closed_c', parentId: 'main', profileId: 'p' });
  const pausedC = await sMisc.conversations.create({ conversationId: 'paused_c', parentId: 'main', profileId: 'p' });
  const idleC = await sMisc.conversations.create({ conversationId: 'idle_c', parentId: 'main', profileId: 'p' });
  const busyW = await sMisc.conversations.create({ conversationId: 'busy_w', parentId: 'main', profileId: 'p' });

  await closedC.close();
  await pausedC.interrupt([]);

  // P1-6: reparent with closed target OR closed newParent MUST throw 409 invalid-reparent (reason: conversation-closed)
  await assert.rejects(
    sMisc.conversations.reparent('closed_c', 'idle_c'),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'invalid-reparent'
      && e.status === 409
      && (e.details as Record<string, unknown> | undefined)?.reason === 'conversation-closed',
  );
  await assert.rejects(
    sMisc.conversations.reparent('idle_c', 'closed_c'),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'invalid-reparent'
      && e.status === 409
      && (e.details as Record<string, unknown> | undefined)?.reason === 'conversation-closed',
  );

  // P1-8: conversation_delegate target errors MUST precede artifactRefs regex validation!
  await mMisc.followUp('test-delegate-precedence');
  await sMisc.whenIdle();
  const msgs8 = mMisc.rawMessages();
  assert.ok(msgs8.find(m => m.role === 'tool' && m.callId === 'd_self')!.content.includes('self-target-forbidden'));
  assert.ok(msgs8.find(m => m.role === 'tool' && m.callId === 'd_missing')!.content.includes('conversation-not-found'));
  assert.ok(msgs8.find(m => m.role === 'tool' && m.callId === 'd_closed')!.content.includes('target-closed'));
  assert.ok(msgs8.find(m => m.role === 'tool' && m.callId === 'd_paused')!.content.includes('target-paused'));
  assert.ok(msgs8.find(m => m.role === 'tool' && m.callId === 'd_badref')!.content.includes('invalid-input'));

  // P1-5: paused delegator with non-terminal activeTurnId MUST preserve its queued delegation across recover()!
  await busyW.followUp('hold-worker-hitl');
  for (let i = 0; i < 60 && sMisc.interactions.listPending({ conversationId: 'busy_w' }).length === 0; i += 1) {
    await new Promise(r => setTimeout(r, 10));
  }
  await mMisc.followUp('queue-del-to-busy');
  for (let i = 0; i < 50 && mMisc.phase() !== 'SuspendedWait' && mMisc.phase() !== 'CompletionGate'; i += 1) {
    await new Promise(r => setTimeout(r, 10));
  }
  await mMisc.interrupt([]);
  for (let i = 0; i < 50 && mMisc.record().lifecycle !== 'paused'; i += 1) {
    await new Promise(r => setTimeout(r, 10));
  }
  assert.equal(mMisc.record().lifecycle, 'paused');
  assert.ok(mMisc.record().activeTurnId !== null);
  await sMisc.close();

  const sMiscR = await srvMisc.openSession('s-misc');
  await sMiscR.recover();
  // Read journal to confirm `delegation:*` for `queued-job` is STILL `status: 'queued'` (NOT cancelled)!
  const jRaw = readFileSync(join(dataDir, 'p1-568', 'sessions', 's-misc', 'journal.jsonl'), 'utf8');
  let latestDelStatus: string | undefined;
  for (const line of jRaw.split('\n').filter(Boolean)) {
    const row = JSON.parse(line) as { changes: Array<{ id: string; value: Record<string, unknown> }> };
    for (const ch of row.changes) {
      if (ch.id.startsWith('delegation:')) latestDelStatus = ch.value.status as string;
    }
  }
  assert.equal(latestDelStatus, 'queued', 'recover() MUST NOT cancel queued delegation when delegator is paused with live turn');
  // Resolve busy_w's ask_user & resume main to verify clean completion
  const pendingW = sMiscR.interactions.listPending({ conversationId: 'busy_w' })[0]!;
  await sMiscR.interactions.resolve(pendingW.interactionId, { answer: 'done' });
  await sMiscR.resume('main');
  await sMiscR.whenIdle();
  await sMiscR.close();
  releaseBusy.resolve();
});

// ============================================================================
// 10. Cross-Language Hardening Regressions: paused(implementation-drift) HITL
//     resume() & recover(), plain-text event image-only content preservation,
//     chunked close <= 512 KiB physical JSONL line, and double rewind calibration
// ============================================================================

test('Pillar 4.10: paused(implementation-drift) HITL resume() & recover(), plain-text event image-only content preservation, <=512 KiB physical close line, and double rewind calibration', async t => {
  const dataDir = tempDataDir(t, 'solaris-p4-xlang-');

  // --- CL-1A & CL-1B: paused(implementation-drift) with surviving pending HITL -> restore compatible surface -> resume() AND recover() ---
  for (const mode of ['resume', 'recover'] as const) {
    const dir = join(dataDir, `drift-hitl-${mode}`);
    let sawUnpairedToolCallsOnWire = false;
    const protoDrift: ProviderProtocol = {
      async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
        const msgs = req.payload.messages;
        // Detect if an assistant message with toolCalls was EVER sent to model without a paired tool receipt!
        for (let i = 0; i < msgs.length; i += 1) {
          const m = msgs[i]!;
          if (m.role === 'assistant' && (m.toolCalls?.length ?? 0) > 0) {
            for (const tc of m.toolCalls!) {
              const hasReceipt = msgs.slice(i + 1).some(r => r.role === 'tool' && r.callId === tc.id);
              if (!hasReceipt) sawUnpairedToolCallsOnWire = true;
            }
          }
        }
        const last = msgs.at(-1)!;
        if (last.role === 'user' && last.content === 'ask-before-drift') {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [{ id: 'tc_drift_ask', name: 'ask_user', arguments: JSON.stringify({ question: 'need input' }) }],
          };
          return;
        }
        yield { type: 'result', text: 'resumed-cleanly', stop: 'stop' };
      },
    };

    const provGood: Provider = {
      id: 'prov',
      type: 'chat-completions',
      baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer', credentialRef: 'k' },
      models: [{ id: 'm1', contextTokens: 64_000, maxOutputTokens: 4_096 }],
    };
    const provDrifted: Provider = {
      ...provGood,
      models: [{ id: 'm2', contextTokens: 64_000, maxOutputTokens: 4_096 }],
    };

    const srvGood1 = await createAgentServer({
      dataDir: dir,
      profiles: [
        defineProfile({
          id: 'p',
          instructions: 'P',
          models: { default: 'prov/m1', allowed: ['prov/m1'] },
          humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 },
        }),
      ],
      providers: [provGood],
      bindingFallback: 'strict',
      resolveCredential: () => 'k',
      protocol: protoDrift,
    });
    const s1 = await srvGood1.createSession({ sessionId: 's-dh', profileId: 'p' });
    await s1.conversations.foreground().followUp('ask-before-drift');
    for (let i = 0; i < 60 && s1.interactions.listPending().length === 0; i += 1) {
      await new Promise(r => setTimeout(r, 10));
    }
    assert.equal(s1.interactions.listPending().length, 1);
    await srvGood1.close();

    // Reopen under incompatible surface (`m1` retired under `'strict'`) -> recover() parks in `paused(implementation-drift)`!
    const srvDrifted = await createAgentServer({
      dataDir: dir,
      profiles: [
        defineProfile({
          id: 'p',
          instructions: 'P',
          models: { default: 'prov/m2', allowed: ['prov/m2'] },
          humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 },
        }),
      ],
      providers: [provDrifted],
      bindingFallback: 'strict',
      resolveCredential: () => 'k',
      protocol: protoDrift,
    });
    const sDrifted = await srvDrifted.openSession('s-dh');
    assert.equal(sDrifted.view().implementation?.compatible, false);
    await sDrifted.recover();
    assert.equal(sDrifted.conversations.foreground().record().lifecycle, 'paused');
    assert.equal(sDrifted.conversations.foreground().record().pauseReason, 'implementation-drift');
    assert.equal(sDrifted.interactions.listPending().length, 1);
    await srvDrifted.close();

    // Restore compatible surface and resume via `session.resume()` OR `session.recover()`!
    const srvGood2 = await createAgentServer({
      dataDir: dir,
      profiles: [
        defineProfile({
          id: 'p',
          instructions: 'P',
          models: { default: 'prov/m1', allowed: ['prov/m1'] },
          humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 },
        }),
      ],
      providers: [provGood],
      bindingFallback: 'strict',
      resolveCredential: () => 'k',
      protocol: protoDrift,
    });
    t.after(() => srvGood2.close());
    const sRestored = await srvGood2.openSession('s-dh');
    assert.equal(sRestored.view().implementation?.compatible, true);
    assert.equal(sRestored.conversations.foreground().record().lifecycle, 'paused');
    assert.equal(sRestored.conversations.foreground().record().pauseReason, 'implementation-drift');

    if (mode === 'resume') {
      await sRestored.resume();
    } else {
      await sRestored.recover();
    }
    assert.equal(sRestored.conversations.foreground().record().lifecycle, 'active', `${mode} MUST transition paused(implementation-drift) back to active`);
    assert.equal(sRestored.conversations.foreground().record().pauseReason, undefined, `${mode} MUST clear pauseReason`);
    assert.equal(sawUnpairedToolCallsOnWire, false, `${mode} MUST NEVER send unpaired assistant(toolCalls) to model before HITL settles`);

    const pending = sRestored.interactions.listPending()[0]!;
    await sRestored.interactions.resolve(pending.interactionId, { answer: 'human-reply' });
    await sRestored.whenIdle();

    assert.equal(sawUnpairedToolCallsOnWire, false);
    assert.equal(sRestored.conversations.foreground().record().lifecycle, 'idle');
    assert.equal(sRestored.conversations.foreground().rawMessages().at(-1)?.content, 'resumed-cleanly');
    await sRestored.close();
  }

  // --- CL-1C: directive() waking paused(implementation-drift) with unpaired ask_user (unexpired / offline-expired / cancelRunningTools) ---
  for (const directiveCase of ['unexpired-steer', 'offline-expired-followup', 'interrupt-cancel-hitl'] as const) {
    const dir = join(dataDir, `drift-dir-${directiveCase}`);
    let sawUnpairedOnWire = false;
    const protoCase: ProviderProtocol = {
      async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
        const msgs = req.payload.messages;
        for (let i = 0; i < msgs.length; i += 1) {
          const m = msgs[i]!;
          if (m.role === 'assistant' && (m.toolCalls?.length ?? 0) > 0) {
            for (const tc of m.toolCalls!) {
              const hasReceipt = msgs.slice(i + 1).some(r => r.role === 'tool' && r.callId === tc.id);
              if (!hasReceipt) sawUnpairedOnWire = true;
            }
          }
        }
        const last = msgs.at(-1)!;
        if (last.role === 'user' && last.content === 'ask-before-drift') {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [{ id: 'tc_dir_ask', name: 'ask_user', arguments: JSON.stringify({ question: 'need input' }) }],
          };
          return;
        }
        yield { type: 'result', text: `done-${directiveCase}`, stop: 'stop' };
      },
    };
    const provGood: Provider = {
      id: 'prov',
      type: 'chat-completions',
      baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer', credentialRef: 'k' },
      models: [{ id: 'm1', contextTokens: 64_000, maxOutputTokens: 4_096 }],
    };
    const provDrifted: Provider = {
      ...provGood,
      models: [{ id: 'm2', contextTokens: 64_000, maxOutputTokens: 4_096 }],
    };
    const askTimeoutMs = directiveCase === 'offline-expired-followup' ? 5_000 : 60_000;
    let fakeEpoch = Date.parse('2026-06-01T00:00:00.000Z');
    let prevClock: Clock | null = null;
    if (directiveCase === 'offline-expired-followup') {
      prevClock = useClock({
        now: () => new Date(fakeEpoch).toISOString(),
        callLater: (ms, cb) => {
          const h = setTimeout(cb, Math.max(0, ms));
          return { cancel: () => clearTimeout(h) };
        },
      });
    }
    try {
      const srv1 = await createAgentServer({
        dataDir: dir,
        profiles: [
          defineProfile({
            id: 'p',
            instructions: 'P',
            models: { default: 'prov/m1', allowed: ['prov/m1'] },
            humanInteraction: { allowAskUser: true, askTimeoutMs },
          }),
        ],
        providers: [provGood],
        bindingFallback: 'strict',
        resolveCredential: () => 'k',
        protocol: protoCase,
      });
      const s1 = await srv1.createSession({ sessionId: 's-dd', profileId: 'p' });
      await s1.conversations.foreground().followUp('ask-before-drift');
      for (let i = 0; i < 60 && s1.interactions.listPending().length === 0; i += 1) {
        await new Promise(r => setTimeout(r, 5));
      }
      assert.equal(s1.interactions.listPending().length, 1);
      await srv1.close();

      // Reopen drifted & park in `paused(implementation-drift)` while ask_user is still unexpired
      const srvDrift = await createAgentServer({
        dataDir: dir,
        profiles: [
          defineProfile({
            id: 'p',
            instructions: 'P',
            models: { default: 'prov/m2', allowed: ['prov/m2'] },
            humanInteraction: { allowAskUser: true, askTimeoutMs },
          }),
        ],
        providers: [provDrifted],
        bindingFallback: 'strict',
        resolveCredential: () => 'k',
        protocol: protoCase,
      });
      const sDrift = await srvDrift.openSession('s-dd');
      await sDrift.recover();
      assert.equal(sDrift.conversations.foreground().record().lifecycle, 'paused');
      assert.equal(sDrift.conversations.foreground().record().pauseReason, 'implementation-drift');
      assert.equal(sDrift.interactions.listPending().length, 1);
      await srvDrift.close();

      if (directiveCase === 'offline-expired-followup') {
        fakeEpoch += 10_000;
      }

      // Restore compatible surface and wake DIRECTLY with `directive()` (no `recover()` call first!)
      const srv2 = await createAgentServer({
        dataDir: dir,
        profiles: [
          defineProfile({
            id: 'p',
            instructions: 'P',
            models: { default: 'prov/m1', allowed: ['prov/m1'] },
            humanInteraction: { allowAskUser: true, askTimeoutMs },
          }),
        ],
        providers: [provGood],
        bindingFallback: 'strict',
        resolveCredential: () => 'k',
        protocol: protoCase,
      });
      t.after(() => srv2.close());
      const s2 = await srv2.openSession('s-dd');
      const c2 = s2.conversations.foreground();
      assert.equal(c2.record().lifecycle, 'paused');

      if (directiveCase === 'unexpired-steer') {
        await c2.steer('STEER_AFTER_HITL');
        assert.equal(c2.record().lifecycle, 'active');
        assert.equal(sawUnpairedOnWire, false, 'unexpired steer MUST NOT call model before HITL settles');
        // Verify `role: 'user'` ('STEER_AFTER_HITL') was NOT appended right after unpaired assistant(toolCalls)!
        assert.equal(
          c2.rawMessages().some(m => m.role === 'user' && m.content === 'STEER_AFTER_HITL'),
          false,
          'unexpired steer MUST stay queued until HITL emits paired role:tool receipt',
        );
        const pending = s2.interactions.listPending()[0]!;
        await s2.interactions.resolve(pending.interactionId, { answer: 'human-ok' });
        await s2.whenIdle();
      } else if (directiveCase === 'offline-expired-followup') {
        await c2.followUp('AFTER_OFFLINE_EXPIRE');
        await s2.whenIdle();
      } else {
        await c2.interrupt([{ type: 'message', content: 'INTERRUPT_CANCEL_HITL' }], { cancelRunningTools: true });
        await s2.whenIdle();
      }

      assert.equal(sawUnpairedOnWire, false, `${directiveCase} MUST NEVER send unpaired assistant(toolCalls) to model`);
      const raw = c2.rawMessages();
      const askCallIdx = raw.findIndex(m => m.role === 'assistant' && m.toolCalls?.some(tc => tc.id === 'tc_dir_ask'));
      const askReceiptIdx = raw.findIndex(m => m.role === 'tool' && m.callId === 'tc_dir_ask');
      const nextUserIdx = raw.findIndex(
        m => m.role === 'user' && (
          m.content === 'STEER_AFTER_HITL'
          || m.content === 'AFTER_OFFLINE_EXPIRE'
          || m.content === 'INTERRUPT_CANCEL_HITL'
        ),
      );
      assert.ok(askCallIdx >= 0 && askReceiptIdx === askCallIdx + 1, `${directiveCase}: tool receipt MUST immediately follow assistant(toolCalls)`);
      assert.ok(nextUserIdx > askReceiptIdx, `${directiveCase}: new user directive MUST appear strictly after paired tool receipt`);
      assert.equal(c2.record().lifecycle, 'idle');
      await s2.close();
    } finally {
      if (prevClock !== null) useClock(prevClock);
    }
  }

  // --- R2-P1-1: recover() MUST NOT resume a non-implementation-drift `paused(user_interrupt)` conversation carrying pending HITL ---
  {
    const dir = join(dataDir, 'r2-p1-1-paused-user-int-hitl');
    let modelCalls = 0;
    let sawUnpaired = false;
    const protoR2: ProviderProtocol = {
      async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
        modelCalls += 1;
        const msgs = req.payload.messages;
        for (let i = 0; i < msgs.length; i += 1) {
          const m = msgs[i]!;
          if (m.role === 'assistant' && (m.toolCalls?.length ?? 0) > 0) {
            for (const tc of m.toolCalls!) {
              if (!msgs.slice(i + 1).some(r => r.role === 'tool' && r.callId === tc.id)) {
                sawUnpaired = true;
              }
            }
          }
        }
        const last = msgs.at(-1)!;
        if (last.role === 'user' && last.content === 'ask-r2') {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [{ id: 'tc_r2_ask', name: 'ask_user', arguments: JSON.stringify({ question: 'q' }) }],
          };
          return;
        }
        yield { type: 'result', text: 'r2-done', stop: 'stop' };
      },
    };
    const provGood: Provider = {
      id: 'prov',
      type: 'chat-completions',
      baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer', credentialRef: 'k' },
      models: [{ id: 'm1', contextTokens: 64_000, maxOutputTokens: 4_096 }],
    };
    const provDrifted: Provider = {
      ...provGood,
      models: [{ id: 'm2', contextTokens: 64_000, maxOutputTokens: 4_096 }],
    };

    const srvSeed = await createAgentServer({
      dataDir: dir,
      profiles: [
        defineProfile({
          id: 'p',
          instructions: 'P',
          models: { default: 'prov/m1', allowed: ['prov/m1'] },
          humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 },
        }),
      ],
      providers: [provGood],
      bindingFallback: 'strict',
      resolveCredential: () => 'k',
      protocol: protoR2,
    });
    const sSeed = await srvSeed.createSession({ sessionId: 's-r2', profileId: 'p' });
    await sSeed.conversations.foreground().followUp('ask-r2');
    for (let i = 0; i < 60 && sSeed.interactions.listPending().length === 0; i += 1) {
      await new Promise(r => setTimeout(r, 5));
    }
    assert.equal(sSeed.interactions.listPending().length, 1);
    await srvSeed.close();

    // Park in `paused(implementation-drift)` via drifted recover()
    const srvDrift = await createAgentServer({
      dataDir: dir,
      profiles: [
        defineProfile({
          id: 'p',
          instructions: 'P',
          models: { default: 'prov/m2', allowed: ['prov/m2'] },
          humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 },
        }),
      ],
      providers: [provDrifted],
      bindingFallback: 'strict',
      resolveCredential: () => 'k',
      protocol: protoR2,
    });
    const sDrift = await srvDrift.openSession('s-r2');
    await sDrift.recover();
    assert.equal(sDrift.conversations.foreground().record().lifecycle, 'paused');
    assert.equal(sDrift.conversations.foreground().record().pauseReason, 'implementation-drift');
    await srvDrift.close();

    // Restore compatible surface -> empty interrupt([]) transitions to `paused(user_interrupt)`
    const srvRestored = await createAgentServer({
      dataDir: dir,
      profiles: [
        defineProfile({
          id: 'p',
          instructions: 'P',
          models: { default: 'prov/m1', allowed: ['prov/m1'] },
          humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 },
        }),
      ],
      providers: [provGood],
      bindingFallback: 'strict',
      resolveCredential: () => 'k',
      protocol: protoR2,
    });
    t.after(() => srvRestored.close());
    const sRestored = await srvRestored.openSession('s-r2');
    const cR = sRestored.conversations.foreground();
    await cR.interrupt([]);
    assert.equal(cR.record().lifecycle, 'paused');
    assert.equal(cR.record().pauseReason, 'user_interrupt');

    // recover() MUST NOT resume a `paused(user_interrupt)` conversation even with pending HITL!
    const callsBeforeRecover = modelCalls;
    await sRestored.recover();
    assert.equal(cR.record().lifecycle, 'paused', 'recover() MUST keep paused(user_interrupt) paused');
    assert.equal(cR.record().pauseReason, 'user_interrupt');

    // Resolving the interaction while still `paused(user_interrupt)` MUST NOT auto-advance sampling!
    const pending = sRestored.interactions.listPending()[0]!;
    await sRestored.interactions.resolve(pending.interactionId, { answer: 'answered-while-paused' });
    await new Promise(r => setTimeout(r, 80));
    assert.equal(modelCalls, callsBeforeRecover, 'resolving HITL while paused(user_interrupt) MUST NOT trigger auto sampling');
    assert.equal(cR.record().lifecycle, 'paused');

    // Only explicit `resume()` pairs the resolved receipt and completes the turn!
    await sRestored.resume();
    await sRestored.whenIdle();
    assert.equal(sawUnpaired, false, 'explicit resume() MUST pair resolved HITL receipt before sampling');
    assert.equal(cR.record().lifecycle, 'idle');
    assert.equal(cR.rawMessages().at(-1)?.content, 'r2-done');
    await sRestored.close();
  }

  // --- CL-2: Plain-text model projecting `role: 'event'` with image-only `parts` (or empty text + image) preserves `content` ---
  const tinyPngB64 = Buffer.from([
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d,
    0x49, 0x48, 0x44, 0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
    0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53, 0xde,
  ]).toString('base64');
  const downgraded = resolveModelMessagesModalities(
    [
      {
        role: 'event',
        event: 'tool_scheduling_results',
        content: 'KEEP_IMAGE_ONLY_BODY',
        parts: [{ type: 'image', mediaType: 'image/png', data: tinyPngB64 }],
      },
      {
        role: 'event',
        event: 'tool_scheduling_results',
        content: 'KEEP_EMPTY_TEXT_PART_BODY',
        parts: [{ type: 'text', text: '' }, { type: 'image', mediaType: 'image/png', data: tinyPngB64 }],
      },
    ],
    false,
  );
  assert.ok(downgraded[0]!.content.includes('KEEP_IMAGE_ONLY_BODY'));
  assert.ok(downgraded[0]!.content.includes('[Image omitted:'));
  assert.ok(downgraded[1]!.content.includes('KEEP_EMPTY_TEXT_PART_BODY'));
  assert.ok(downgraded[1]!.content.includes('[Image omitted:'));

  // --- CL-3: Every physical JSONL line written during >512 KiB chunked cancel({ closeConversation: true, requestId }) stays strictly <= 512 KiB ---
  const srvChunk = await createAgentServer({
    dataDir: join(dataDir, 'cl-chunk'),
    profiles: [
      defineProfile({
        id: 'p',
        instructions: 'P',
        models: { default: 'prov/fast' },
        delegation: { allowedProfiles: ['p'], maxDepth: 2, maxActiveChildren: 4 },
      }),
    ],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([]),
  });
  t.after(() => srvChunk.close());
  const sChunk = await srvChunk.createSession({ sessionId: 's-cl-chunk', profileId: 'p' });
  const cChunk = await sChunk.conversations.create({ conversationId: 'c_big', parentId: 'main', profileId: 'p' });
  // Queue 600 small directives (each ~950 B -> > 550 KiB total tombstones) so close MUST chunk
  await cChunk.interrupt([]);
  for (let i = 0; i < 600; i += 1) {
    await cChunk.postEvent({ source: `src_${i}`, content: 'X'.repeat(500), wake: 'never' });
  }
  const jPath = join(dataDir, 'cl-chunk', 'sessions', 's-cl-chunk', 'journal.jsonl');
  const linesBeforeClose = readFileSync(jPath, 'utf8').split('\n').filter(Boolean).length;
  const closeRes = await cChunk.cancel({ closeConversation: true, requestId: 'req-close-big' });
  assert.equal(closeRes.lifecycle, 'closed');
  const replayRes = await cChunk.cancel({ closeConversation: true, requestId: 'req-close-big' });
  assert.equal(replayRes.replayed, true);

  const linesAfterClose = readFileSync(jPath, 'utf8').split('\n').filter(Boolean);
  const closeLines = linesAfterClose.slice(linesBeforeClose);
  assert.ok(closeLines.length >= 1);
  for (const line of closeLines) {
    assert.ok(
      Buffer.byteLength(`${line}\n`, 'utf8') <= 512 * 1024,
      `physical chunked-close JSONL line MUST be strictly <= 512 KiB (got ${Buffer.byteLength(`${line}\n`, 'utf8')})`,
    );
  }
  await sChunk.close();

  // --- CL-4: Double rewind preserves valid calibration ratio on rewound branch ---
  let calTurn = 0;
  const srvRew = await createAgentServer({
    dataDir: join(dataDir, 'cl-rewind'),
    profiles: [
      defineProfile({
        id: 'p',
        instructions: 'P',
        models: { default: 'prov/fast' },
      }),
    ],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: {
      async *stream(): AsyncIterable<ModelEvent> {
        calTurn += 1;
        yield {
          type: 'result',
          text: `t-${calTurn}`,
          stop: 'stop',
          usage: { input: 24_000, output: 100 },
          finalFields: ['input', 'output'],
        };
      },
    },
  });
  t.after(() => srvRew.close());
  const sRew = await srvRew.createSession({ sessionId: 's-rew', profileId: 'p' });
  const mRew = sRew.conversations.foreground();
  // Build raw estimated input >= 4096 tokens (~18,000 ASCII chars) so calibration activates (> 1.0x)
  await mRew.followUp('C'.repeat(20_000));
  await sRew.whenIdle();
  const ratioBefore = mRew.contextBudget().estimatedInputTokens;
  assert.ok(ratioBefore > 10_000, `calibration MUST be genuinely active (>10,000), got ${ratioBefore}`);
  const sp1 = sRew.safePoints().at(-1)!;
  await mRew.followUp('extra-branch-1');
  await sRew.whenIdle();
  await sRew.rewind(sp1.pointId);
  const ratioAfterRewind1 = sRew.conversations.foreground().contextBudget().estimatedInputTokens;
  assert.equal(ratioAfterRewind1, ratioBefore, 'first rewind MUST preserve calibrated estimate');
  await sRew.conversations.foreground().followUp('extra-branch-2');
  await sRew.whenIdle();
  await sRew.rewind(sp1.pointId);
  const ratioAfterRewind2 = sRew.conversations.foreground().contextBudget().estimatedInputTokens;
  assert.equal(ratioAfterRewind2, ratioBefore, 'second rewind MUST preserve calibrated estimate without barrier pollution');
  await sRew.close();
});

// ============================================================================
// 11. Pre-release Tightening (P1-1, P1-2, P2-4..P2-8, Unicode Code-Point Sort)
// ============================================================================

test('Pillar 4.11: durable subtree-close:<targetId> mid-Phase-1 crash barrier & recover, bindingFallback phase fidelity, raw delegate targetId, Unicode code-point usage sort, and acceptsSend barrier', async t => {
  const dataDir = tempDataDir(t, 'solaris-p4-pre-release-');

  // --- [P1-1] Durable `subtree-close:<targetId>` intent across multi-chunk Phase 1 (> 512 KiB) ---
  {
    const dirSrc = join(dataDir, 'p1-1-src');
    const dirCrash = join(dataDir, 'p1-1-crash');
    let observedDuringCrash: Record<string, unknown> | null = null;
    let sendReceiptDuringCrash: Record<string, unknown> | null = null;
    const protoSubtree: ProviderProtocol = {
      async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
        const last = req.payload.messages.at(-1)!;
        if (last.role === 'user' && last.content === 'probe-subtree-barrier') {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [
              { id: 'tc_obs_crash', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['child-39'] }) },
              { id: 'tc_send_crash', name: 'conversation_send', arguments: JSON.stringify({ targetId: 'child-39', content: 'should-fail-closing' }) },
            ],
          };
          return;
        }
        if (last.role === 'tool') {
          for (const m of req.payload.messages) {
            if (m.role === 'tool' && m.callId === 'tc_obs_crash') {
              observedDuringCrash = JSON.parse(m.content) as Record<string, unknown>;
            }
            if (m.role === 'tool' && m.callId === 'tc_send_crash') {
              sendReceiptDuringCrash = JSON.parse(m.content) as Record<string, unknown>;
            }
          }
          yield { type: 'result', text: 'probed', stop: 'stop' };
          return;
        }
        yield { type: 'result', text: 'ok', stop: 'stop' };
      },
    };
    const makeSubtreeProfiles = () => [
      defineProfile({
        id: 'root',
        instructions: 'Root coordinator.',
        models: { default: 'prov/fast' },
        delegation: { maxDepth: 4, maxActiveChildren: 100 },
      }),
      defineProfile({
        id: 'worker',
        instructions: 'Persistent worker.',
        models: { default: 'prov/fast' },
        retention: 'persistent',
        delegation: { maxDepth: 4, maxActiveChildren: 100 },
      }),
      defineProfile({
        id: 'eph',
        instructions: 'Ephemeral worker.',
        models: { default: 'prov/fast' },
        retention: 'ephemeral',
        delegation: { maxDepth: 4, maxActiveChildren: 10 },
      }),
    ];
    const srvSrc = await createAgentServer({
      dataDir: dirSrc,
      profiles: makeSubtreeProfiles(),
      providers: [DEFAULT_PROVIDER],
      resolveCredential: () => 'k',
      protocol: protoSubtree,
    });
    t.after(() => srvSrc.close());
    const sSrc = await srvSrc.createSession({ sessionId: 's-wide', profileId: 'root' });
    await sSrc.conversations.create({
      conversationId: 'big-parent',
      parentId: 'main',
      profileId: 'worker',
      metadata: { pad: 'P'.repeat(12_000) },
    });
    // 40 persistent children × ~15 KiB metadata ≈ 600 KiB > 512 KiB -> forces Phase 1 itself across >= 2 commits!
    for (let i = 0; i < 40; i += 1) {
      await sSrc.conversations.create({
        conversationId: `child-${i}`,
        parentId: 'big-parent',
        profileId: 'worker',
        metadata: { pad: `C${i}_` + 'X'.repeat(15_000) },
      });
    }
    // Separate ephemeral parent with a persistent child (active ephemeral crash auto-close MUST NEVER close its persistent child!)
    await sSrc.conversations.create({
      conversationId: 'eph-parent',
      parentId: 'main',
      profileId: 'eph',
    });
    await sSrc.conversations.create({
      conversationId: 'eph-pers-child',
      parentId: 'eph-parent',
      profileId: 'worker',
    });
    // Park `eph-parent` as `active` in journal (simulating crash of an ephemeral parent without subtree-close intent)
    const ephJ = getSessionJournalForInternal(sSrc);
    const seqBeforeClose = ephJ.seq;
    await sSrc.conversations.close('big-parent');
    const seqAfterClose = ephJ.seq;
    assert.ok(seqAfterClose - seqBeforeClose >= 2, `wide subtree Phase 1 MUST span >= 2 commits (got ${seqAfterClose - seqBeforeClose})`);
    const finalIntent = ephJ.records.get(subtreeCloseKey('big-parent')) as { status?: string; targetConversationId?: string } | undefined;
    assert.equal(finalIntent?.status, 'completed');
    assert.equal(finalIntent?.targetConversationId, 'big-parent');
    assert.equal(pointReady(ephJ.records), true);
    const srcJournalPath = ephJ.path;
    await sSrc.close();

    // Slice real journal right after Batch 1 (where `subtree-close:big-parent` is `status: 'closing'`,
    // `big-parent` is `closed`, and `child-39` is STILL `idle`!) into a fresh volume.
    const allLines = readFileSync(srcJournalPath, 'utf8').split('\n').filter(Boolean);
    const batch1Idx = allLines.findIndex(line => line.includes(`"id":"${subtreeCloseKey('big-parent')}"`) && line.includes('"status":"closing"'));
    assert.ok(batch1Idx >= 0, 'Batch 1 MUST durably record subtree-close:big-parent(status: closing)');
    assert.ok(batch1Idx < allLines.length - 1, 'Batch 1 MUST precede final completion batch');
    const slicedLines = allLines.slice(0, batch1Idx + 1);
    const crashSessionDir = join(dirCrash, 'sessions', 's-wide');
    mkdirSync(crashSessionDir, { recursive: true });
    writeFileSync(join(crashSessionDir, 'journal.jsonl'), `${slicedLines.join('\n')}\n`, 'utf8');

    const srvCrash = await createAgentServer({
      dataDir: dirCrash,
      profiles: makeSubtreeProfiles(),
      providers: [DEFAULT_PROVIDER],
      resolveCredential: () => 'k',
      protocol: protoSubtree,
    });
    t.after(() => srvCrash.close());
    const sCrash = await srvCrash.openSession('s-wide');
    const crashJ = getSessionJournalForInternal(sCrash);
    assert.equal(sCrash.conversations.get('big-parent')!.record().lifecycle, 'closed', 'Batch 1 sealed target root');
    assert.equal(sCrash.conversations.get('child-39')!.record().lifecycle, 'idle', 'child-39 was NOT yet sealed when crash occurred after Batch 1');
    assert.equal(pointReady(crashJ.records), false, 'active subtree-close:big-parent MUST keep pointReady() === false');
    assert.equal(sCrash.hasActiveWork(), true, 'active subtree-close:big-parent MUST report hasActiveWork() === true');

    // ALL admission entry points MUST reject unsealed `child-39` BEFORE recover()!
    await assert.rejects(
      sCrash.conversations.get('child-39')!.followUp('nope'),
      (e: unknown) => e instanceof ServiceError && e.code === 'conversation-closed' && e.status === 409,
    );
    await assert.rejects(
      sCrash.conversations.configure('child-39', { model: 'prov/fast' }),
      (e: unknown) => e instanceof ServiceError && e.code === 'conversation-closed' && e.status === 409,
    );
    await assert.rejects(
      sCrash.conversations.create({ parentId: 'child-39', profileId: 'worker' }),
      (e: unknown) => e instanceof ServiceError && e.code === 'conversation-closed' && e.status === 409,
    );
    await assert.rejects(
      sCrash.conversations.setForeground('child-39'),
      (e: unknown) => e instanceof ServiceError && e.code === 'conversation-closed' && e.status === 409,
    );
    await assert.rejects(
      sCrash.conversations.reparent('child-39', 'main'),
      (e: unknown) => e instanceof ServiceError && e.code === 'conversation-closed' && e.status === 409,
    );
    await assert.rejects(
      sCrash.postEvent({ conversationId: 'child-39', source: 'host', content: 'ev' }),
      (e: unknown) => e instanceof ServiceError && e.code === 'target-closed' && e.status === 409,
    );
    await assert.rejects(
      sCrash.compact({ conversationId: 'child-39' }),
      (e: unknown) => e instanceof ServiceError && e.code === 'conversation-closed' && e.status === 409,
    );
    await assert.rejects(
      sCrash.rebind(),
      (e: unknown) => e instanceof ServiceError && e.code === 'session-busy' && e.status === 409,
    );

    // Probe `conversation_observe` (`acceptsSend: false`) & `conversation_send` (`target-closed`) from `main`
    await sCrash.conversations.foreground().followUp('probe-subtree-barrier');
    await sCrash.whenIdle();
    const obsItems = (observedDuringCrash as { conversations?: Array<{ conversationId: string; acceptsSend: boolean }> } | null)?.conversations ?? [];
    assert.equal(obsItems.find(x => x.conversationId === 'child-39')?.acceptsSend, false, 'observe MUST report acceptsSend: false under durable subtree-close barrier');
    assert.equal((sendReceiptDuringCrash as { error?: { code?: string } } | null)?.error?.code, 'target-closed', 'conversation_send MUST reject unsealed descendant with target-closed');

    // Run `recover()` -> MUST close ALL remaining descendants in <= 512 KiB chunks & complete intent!
    const linesBeforeRec = readFileSync(crashJ.path, 'utf8').split('\n').filter(Boolean).length;
    await sCrash.recover();
    const linesAfterRec = readFileSync(crashJ.path, 'utf8').split('\n').filter(Boolean);
    for (const line of linesAfterRec.slice(linesBeforeRec)) {
      assert.ok(Buffer.byteLength(`${line}\n`, 'utf8') <= 512 * 1024, 'recover() chunks MUST stay <= 512 KiB');
    }
    for (let i = 0; i < 40; i += 1) {
      assert.equal(sCrash.conversations.get(`child-${i}`)!.record().lifecycle, 'closed', `child-${i} MUST be closed after recover()`);
    }
    assert.equal((crashJ.records.get(subtreeCloseKey('big-parent')) as { status?: string } | undefined)?.status, 'completed');
    assert.equal(pointReady(crashJ.records), true, 'pointReady() MUST be true after recover()');
    assert.equal(sCrash.hasActiveWork(), false);
    assert.equal(sCrash.conversations.get('eph-pers-child')!.record().lifecycle, 'idle', 'unrelated persistent child MUST stay untouched');
    await assert.rejects(
      sCrash.conversations.get('child-39')!.followUp('still-closed'),
      (e: unknown) => e instanceof ServiceError && e.code === 'conversation-closed' && e.status === 409,
    );
    await sCrash.close();
  }

  // --- [P1-1b] Auto-closed `ephemeral` parent during `recover()` MUST NEVER close its `persistent` child ---
  {
    const dirEph = join(dataDir, 'p1-1-eph');
    let holdResolve: (() => void) | null = null;
    const toolStarted = new Promise<void>(r => {
      holdResolve = r;
    });
    const slowTool = defineTool({
      name: 'hold_eph',
      description: 'Hold',
      parameters: { type: 'object', properties: {} },
      execute: async (_args, ctx) => {
        holdResolve?.();
        await new Promise<void>(resolve => {
          if (ctx.signal.aborted) {
            resolve();
            return;
          }
          ctx.signal.addEventListener('abort', () => resolve(), { once: true });
        });
        return {};
      },
    });
    const srvEph = await createAgentServer({
      dataDir: dirEph,
      profiles: [
        defineProfile({ id: 'root', instructions: 'R', models: { default: 'prov/fast' }, tools: ['hold_eph'], delegation: { maxDepth: 3, maxActiveChildren: 10 } }),
        defineProfile({ id: 'eph', instructions: 'E', models: { default: 'prov/fast' }, retention: 'ephemeral', tools: ['hold_eph'], delegation: { maxDepth: 3, maxActiveChildren: 10 } }),
        defineProfile({ id: 'pers', instructions: 'P', models: { default: 'prov/fast' }, retention: 'persistent' }),
      ],
      providers: [DEFAULT_PROVIDER],
      registeredTools: [slowTool],
      resolveCredential: () => 'k',
      protocol: {
        async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
          if (req.payload.messages.at(-1)?.role === 'user') {
            yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'tc_e', name: 'hold_eph', arguments: '{}' }] };
            return;
          }
          yield { type: 'result', text: 'done', stop: 'stop' };
        },
      },
    });
    const sEph = await srvEph.createSession({ sessionId: 's-eph', profileId: 'root' });
    const ephConv = await sEph.conversations.create({ conversationId: 'eph-1', parentId: 'main', profileId: 'eph' });
    await sEph.conversations.create({ conversationId: 'pers-under-eph', parentId: 'eph-1', profileId: 'pers' });
    await ephConv.followUp('start-eph');
    await toolStarted;
    await srvEph.close();

    const srvEph2 = await createAgentServer({
      dataDir: dirEph,
      profiles: [
        defineProfile({ id: 'root', instructions: 'R', models: { default: 'prov/fast' }, tools: ['hold_eph'], delegation: { maxDepth: 3, maxActiveChildren: 10 } }),
        defineProfile({ id: 'eph', instructions: 'E', models: { default: 'prov/fast' }, retention: 'ephemeral', tools: ['hold_eph'], delegation: { maxDepth: 3, maxActiveChildren: 10 } }),
        defineProfile({ id: 'pers', instructions: 'P', models: { default: 'prov/fast' }, retention: 'persistent' }),
      ],
      providers: [DEFAULT_PROVIDER],
      registeredTools: [slowTool],
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    });
    t.after(() => srvEph2.close());
    const sEph2 = await srvEph2.openSession('s-eph');
    await sEph2.recover();
    assert.equal(sEph2.conversations.get('eph-1')!.record().lifecycle, 'closed', 'crashed active ephemeral parent auto-closes');
    assert.equal(sEph2.conversations.get('pers-under-eph')!.record().lifecycle, 'idle', 'persistent child of auto-closed ephemeral parent MUST remain idle');
    await sEph2.close();
  }

  // --- [P1-2] Live session online `updateSurface` ('surface_update'/'execution') vs true cold-open ('open') phase fidelity ---
  {
    const dirPhase = join(dataDir, 'p1-2-phase');
    const seenPhases: Array<{ sid: string; phase: BindingFallbackPhase }> = [];
    const seenModels: string[] = [];
    const provV1: Provider = {
      id: 'prov',
      type: 'chat-completions',
      baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer', credentialRef: 'k' },
      models: [
        { id: 'm-legacy', contextTokens: 64_000, maxOutputTokens: 4_096 },
        { id: 'm-next', contextTokens: 64_000, maxOutputTokens: 4_096 },
        { id: 'm-third', contextTokens: 64_000, maxOutputTokens: 4_096 },
      ],
    };
    const provV2: Provider = {
      ...provV1,
      models: [
        { id: 'm-next', contextTokens: 64_000, maxOutputTokens: 4_096 },
        { id: 'm-third', contextTokens: 64_000, maxOutputTokens: 4_096 },
      ],
    };
    const provV3: Provider = {
      ...provV1,
      models: [{ id: 'm-third', contextTokens: 64_000, maxOutputTokens: 4_096 }],
    };
    let rejectThirdInSurfaceUpdate = false;
    const phasePolicy = (ctx: BindingFallbackContext) => {
      seenPhases.push({ sid: ctx.sessionId, phase: ctx.phase });
      if (ctx.phase === 'open') return { action: 'reject' as const };
      if (rejectThirdInSurfaceUpdate && ctx.phase === 'surface_update' && ctx.liveDefaults.profiles[ctx.profileId]?.defaultModel === 'prov/m-third') {
        return { action: 'reject' as const };
      }
      return { action: 'fallback' as const };
    };
    const srvPhase = await createAgentServer({
      dataDir: dirPhase,
      profiles: [
        defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/m-legacy', allowed: ['prov/m-legacy', 'prov/m-next', 'prov/m-third'] } }),
      ],
      providers: [provV1],
      bindingFallback: phasePolicy,
      resolveCredential: () => 'k',
      protocol: {
        async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
          seenModels.push(req.payload.model);
          yield { type: 'result', text: `ran-${req.payload.model}`, stop: 'stop' };
        },
      },
    });
    t.after(() => srvPhase.close());

    // Create live session AND a separate cold session (closed before updateSurface)
    const sLive = await srvPhase.createSession({ sessionId: 's-live-phase', profileId: 'p', model: 'prov/m-legacy' });
    const sLiveUnmat = await srvPhase.createSession({ sessionId: 's-live-unmat', profileId: 'p', model: 'prov/m-legacy' });
    const sColdInit = await srvPhase.createSession({ sessionId: 's-cold-phase', profileId: 'p', model: 'prov/m-legacy' });
    await sColdInit.close();

    seenPhases.length = 0;
    await srvPhase.updateSurface({
      providers: [provV2],
      profiles: [
        defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/m-next', allowed: ['prov/m-next', 'prov/m-third'] } }),
      ],
    });
    assert.ok(
      seenPhases.some(e => e.sid === 's-live-phase' && e.phase === 'surface_update'),
      'live session MUST observe phase: surface_update during updateSurface',
    );
    assert.equal(
      seenPhases.some(e => e.sid === 's-live-phase' && e.phase === 'open'),
      false,
      'live compatible session MUST NEVER observe phase: open during updateSurface',
    );

    seenPhases.length = 0;
    assert.equal(sLive.view().implementation?.compatible, true, 'live session MUST remain compatible under execution phase');
    assert.ok(seenPhases.some(e => e.sid === 's-live-phase' && e.phase === 'execution'));
    assert.equal(seenPhases.some(e => e.sid === 's-live-phase' && e.phase === 'open'), false);

    await sLive.conversations.foreground().followUp('live-turn');
    await sLive.whenIdle();
    assert.deepEqual(seenModels, ['m-next']);
    assert.equal(sLive.conversations.foreground().record().activeBinding.model, 'prov/m-next');

    // Second updateSurface rejecting `s-live-unmat` (still unmaterialized `m-legacy` on disk, compatible via execution fallback):
    // prevSurface check MUST run with `execution` (NOT `open`), so this MUST throw 409 model-in-use!
    rejectThirdInSurfaceUpdate = true;
    await assert.rejects(
      srvPhase.updateSurface({
        providers: [provV3],
        profiles: [
          defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/m-third', allowed: ['prov/m-third'] } }),
        ],
      }),
      (e: unknown) => e instanceof ServiceError && e.code === 'model-in-use' && e.status === 409,
    );
    rejectThirdInSurfaceUpdate = false;

    // Forking live compatible unmaterialized handle `s-live-unmat` MUST inherit live phase fidelity (NEVER invoke `phase: 'open'`)!
    seenPhases.length = 0;
    const sLiveFork = await srvPhase.forkSession('s-live-unmat', { newSessionId: 's-live-unmat-fork' });
    assert.equal(
      seenPhases.some(e => e.sid === 's-live-unmat-fork' && e.phase === 'open'),
      false,
      'forkSession from live compatible session MUST NOT invoke bindingFallback with phase: open',
    );
    assert.equal(
      sLiveFork.view().implementation?.compatible,
      true,
      'forked live handle MUST remain compatible under execution phase',
    );
    assert.equal(
      seenPhases.some(e => e.sid === 's-live-unmat-fork' && e.phase === 'open'),
      false,
      'view() on forked live handle MUST use execution phase, never open',
    );
    await sLiveFork.conversations.foreground().followUp('fork-live-turn');
    await sLiveFork.whenIdle();
    assert.equal(sLiveFork.conversations.foreground().record().activeBinding.model, 'prov/m-next');
    await sLiveFork.close();

    // Cold-opening `s-cold-phase` MUST use `phase: 'open'` -> callback rejects -> `compatible === false`!
    seenPhases.length = 0;
    const sCold = await srvPhase.openSession('s-cold-phase');
    assert.equal(sCold.view().implementation?.compatible, false, 'cold-opened session rejected by open phase MUST be incompatible');
    assert.ok(seenPhases.some(e => e.sid === 's-cold-phase' && e.phase === 'open'));
    // Forking a cold-drifted open source MUST preserve cold-drifted `phase: 'open'` fidelity!
    seenPhases.length = 0;
    const sColdFork = await srvPhase.forkSession('s-cold-phase', { newSessionId: 's-cold-phase-fork' });
    assert.equal(sColdFork.view().implementation?.compatible, false, 'fork of cold-drifted open handle MUST stay incompatible under open phase');
    assert.ok(seenPhases.some(e => e.sid === 's-cold-phase-fork' && e.phase === 'open'));
    await sColdFork.close();
    await assert.rejects(
      sCold.conversations.foreground().followUp('blocked-cold'),
      (e: unknown) => e instanceof ServiceError && e.code === 'implementation-incompatible' && e.status === 409,
    );
    // Explicit `rebind()` passes `phase: 'rebind'` -> callback allows fallback -> clears coldOpenDrifted -> compatible === true!
    seenPhases.length = 0;
    const rebound = await sCold.rebind();
    assert.equal(rebound.compatible, true);
    assert.ok(seenPhases.some(e => e.sid === 's-cold-phase' && e.phase === 'rebind'));
    assert.equal(sCold.conversations.foreground().record().activeBinding.model, 'prov/m-next');

    await sLive.close();
    await sLiveUnmat.close();
    await sCold.close();
  }

  // --- [P2-4] `conversation_delegate.targetId` MUST NOT `.trim()` whitespace-padded IDs ---
  {
    const dirDel = join(dataDir, 'p2-4-delegate-raw');
    let delegateToolReceipt: Record<string, unknown> | null = null;
    const srvDel = await createAgentServer({
      dataDir: dirDel,
      profiles: [
        defineProfile({ id: 'p', instructions: 'P', models: { default: 'prov/fast' }, delegation: { maxDepth: 2, maxActiveChildren: 5 } }),
      ],
      providers: [DEFAULT_PROVIDER],
      resolveCredential: () => 'k',
      protocol: {
        async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
          const last = req.payload.messages.at(-1)!;
          if (last.role === 'user') {
            yield {
              type: 'result',
              text: '',
              stop: 'tools',
              toolCalls: [{ id: 'tc_del_raw', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: ' C ', prompt: 'do work' }) }],
            };
            return;
          }
          if (last.role === 'tool') {
            delegateToolReceipt = JSON.parse(last.content) as Record<string, unknown>;
          }
          yield { type: 'result', text: 'done', stop: 'stop' };
        },
      },
    });
    t.after(() => srvDel.close());
    const sDel = await srvDel.createSession({ sessionId: 's-del-raw', profileId: 'p' });
    await sDel.conversations.create({ conversationId: 'C', parentId: 'main', profileId: 'p' });
    await sDel.conversations.foreground().followUp('delegate-with-spaces');
    await sDel.whenIdle();
    assert.equal((delegateToolReceipt as { error?: { code?: string } } | null)?.error?.code, 'conversation-not-found');
    assert.equal(sDel.conversations.get('C')!.turns().length, 0, 'padded " C " MUST NOT delegate to "C"');
    await sDel.close();
  }

  // --- [P2-7] True Unicode scalar code-point sorting in `projectUsageView` (`U+E000 < U+10000`) ---
  {
    const bmpHigh = '\uE000'; // U+E000 (UTF-16: 0xE000)
    const astral = '\u{10000}'; // U+10000 (UTF-16 surrogate pair: 0xD800 0xDC00 -> sorts BEFORE 0xE000 under UTF-16 `<`!)
    const records = new Map<string, unknown>([
      [`request:r1`, { requestRef: 'r1', owner: { conversationId: astral, turnId: 't1' }, model: astral, purpose: 'turn' }],
      [`attempt:r1:1`, { status: 'succeeded', number: 1, usage: { input: 10, output: 5 }, finalFields: ['input', 'output'] }],
      [`request:r2`, { requestRef: 'r2', owner: { conversationId: bmpHigh, turnId: 't2' }, model: bmpHigh, purpose: 'turn' }],
      [`attempt:r2:1`, { status: 'succeeded', number: 1, usage: { input: 20, output: 7 }, finalFields: ['input', 'output'] }],
    ]);
    const usage = projectUsageView(records, 1);
    assert.deepEqual(
      usage.byConversation.map(entry => entry.conversationId),
      [bmpHigh, astral],
      'byConversation MUST sort by true Unicode scalar code point (U+E000 < U+10000)',
    );
    assert.deepEqual(
      usage.byModel.map(entry => entry.model),
      [bmpHigh, astral],
      'byModel MUST sort by true Unicode scalar code point (U+E000 < U+10000)',
    );
  }

  // --- [P2-8] `conversation_observe().acceptsSend === false` while target is inside in-memory `closingConversations` barrier ---
  {
    const dirObs = join(dataDir, 'p2-8-observe-closing');
    const childToolStarted = Promise.withResolvers<void>();
    const releaseChildAbort = Promise.withResolvers<void>();
    let observedWhileClosing: boolean | undefined;
    const slowCloseTool = defineTool({
      name: 'slow_close_tool',
      description: 'Slow tool that waits briefly after abort',
      parameters: { type: 'object', properties: {} },
      execute: async () => {
        childToolStarted.resolve();
        await releaseChildAbort.promise;
        return { ok: true };
      },
    });
    const srvObs = await createAgentServer({
      dataDir: dirObs,
      profiles: [
        defineProfile({ id: 'root', instructions: 'R', models: { default: 'prov/fast' }, tools: ['slow_close_tool'], delegation: { maxDepth: 2, maxActiveChildren: 5 } }),
        defineProfile({ id: 'child', instructions: 'C', models: { default: 'prov/fast' }, tools: ['slow_close_tool'] }),
      ],
      providers: [DEFAULT_PROVIDER],
      registeredTools: [slowCloseTool],
      resolveCredential: () => 'k',
      protocol: {
        async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
          const last = req.payload.messages.at(-1)!;
          if (last.role === 'user' && last.content === 'run-slow') {
            yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'tc_sc', name: 'slow_close_tool', arguments: '{}' }] };
            return;
          }
          if (last.role === 'user' && last.content === 'observe-closing-child') {
            yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'tc_ob', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['slow-child'] }) }] };
            return;
          }
          if (last.role === 'tool' && last.callId === 'tc_ob') {
            const parsed = JSON.parse(last.content) as { conversations?: Array<{ conversationId: string; acceptsSend: boolean }> };
            observedWhileClosing = parsed.conversations?.find(x => x.conversationId === 'slow-child')?.acceptsSend;
          }
          yield { type: 'result', text: 'ok', stop: 'stop' };
        },
      },
    });
    t.after(() => srvObs.close());
    const sObs = await srvObs.createSession({ sessionId: 's-obs-close', profileId: 'root' });
    const child = await sObs.conversations.create({ conversationId: 'slow-child', parentId: 'main', profileId: 'child' });
    await child.followUp('run-slow');
    await childToolStarted.promise;
    // Start close(slow-child) — enters `closingConversations` barrier and waits for `slow_close_tool` to finish aborting
    const closePromise = sObs.conversations.close('slow-child');
    await new Promise(r => setTimeout(r, 20));
    await sObs.conversations.foreground().followUp('observe-closing-child');
    await sObs.conversations.foreground().whenIdle();
    assert.equal(observedWhileClosing, false, 'observe MUST report acceptsSend: false while target is inside in-memory closingConversations barrier');
    releaseChildAbort.resolve();
    await closePromise;
    await sObs.close();
  }
});
