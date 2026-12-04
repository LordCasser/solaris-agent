/** v0.20.0 Pre-1.0 Public API Freeze, Cross-Language Boundary Closure & Structural Refactor Verification Suite.
 *
 *  Covers:
 *  - Golden Freeze Test G1: single-effort model without `defaultEffort` -> `fallbackEffort === 'medium'`, fresh birth omits `effort` on wire.
 *  - Golden Freeze Test G2: foreground-default `session.resume(id?)`, single-lock whole-batch atomic `session.resumeAll()`
 *    (quota + `bindingFallback` preflight, 0-target `[]`, drifted `409 implementation-incompatible`), and `maxSessionTokens`
 *    omission (inherit profile default) vs explicit `null` (clear profile default) across all 4 quota sites.
 *  - Golden Freeze Test G3: 4-verb lifecycle boundary (`cancel` vs `terminate` vs resource `close`), `maxOpenChildren` &
 *    `409 max-open-children { parentId, limit }` across create/spawn/reparent, `400 invalid-input` for removed `closeConversation`,
 *    raw profile `maxActiveChildren` rejection, v7 `implementationHash` backward compatibility, and legacy v7 `pending-directive` tolerance.
 *  - Pillar 2: Host `configure()` structured receipt & optional-field omission, strict persisted FIFO on `idle` across
 *    Joint Preflight / `configure()` folding / `drain`, zero-polling `whenIdle()` & per-`cid` `conv.whenIdle()` waiting on
 *    in-flight `probe()`/`sideband()`/`compaction` without sibling interference or unrecovered durable `subtree-close:*` hang,
 *    and `AgentServer.profiles()` `assertOpen()` + deep-frozen mutation isolation.
 *  - Pillar 3: Protocol-aware `estimateInputTokens` across all 3 wire protocols with uniform image stripping,
 *    O(turn delegations) `CompletionGate` index (`INDEX_VERSION = 7`, `journal-dense-v7`) with zero historical `pread` +
 *    `OverlayRecords.delegationsForTurn`, and static 6-layer DAG + 0-SCC verification over all `src/**\/*.ts`. */
import assert from 'node:assert/strict';
import { readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  COLLABORATION_TOOL_NAMES,
  RESERVED_TOOL_NAMES,
  ServiceError,
  createAgentServer,
  defineProfile,
  estimateInputTokens,
  isReservedToolName,
  type ModelEvent,
  type ModelPayload,
  type ModelRequest,
  type ProfileDefinition,
  type Provider,
  type ProviderProtocol,
} from '../src/index.js';
import { wireInput } from '../src/llm/protocol.js';
import { getBranchMetaView } from '../src/records/branchMetaView.js';
import {
  loadQueuedPendingDirectives,
  pendingDirectiveChange,
  subtreeCloseChange,
  type PendingDirectiveRecord,
} from '../src/records/conversation.js';
import { delegationChange, loadDelegationsForTurn, type DelegationRecord } from '../src/records/delegation.js';
import { OverlayRecords } from '../src/records/metaIndex.js';
import { collectActiveDelegationMirrorEdges } from '../src/runtime/collaboration/delegationLifecycle.js';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { decorateTimeline } from '../src/session/timeline.js';
import { INDEX_VERSION, VALIDATION_FAMILY } from '../src/storage/journalIndex.js';
import { sessionImplementationDescriptor } from '../src/surface/implementation.js';
import { now } from '../src/util/time.js';
import { DEFAULT_PROVIDER, MockProtocol, tempDataDir } from './fakes.js';

// ============================================================================
// 1. Golden Freeze Test G1 — single-effort model without defaultEffort
// ============================================================================

test('v0.20.0 G1: single-effort model without defaultEffort exposes fallbackEffort="medium" while fresh birth omits effort on wire', async t => {
  const dataDir = tempDataDir(t, 'solaris-v020-g1-');
  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'sole-medium', contextTokens: 64_000, maxOutputTokens: 4_096, reasoningEfforts: ['medium'] },
    ],
  };
  const profile = defineProfile({
    id: 'p_g1',
    instructions: 'Single effort profile.',
    models: { default: 'prov/sole-medium' },
  });

  const seenEfforts: Array<string | undefined> = [];
  const seenWireHasReasoningEffort: boolean[] = [];
  const protocol: ProviderProtocol = {
    async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
      seenEfforts.push(req.payload.effort);
      const wireBody = wireInput(req.payload);
      seenWireHasReasoningEffort.push(Object.hasOwn(wireBody, 'reasoning_effort'));
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const defaults = server.modelDefaults();
  assert.equal(defaults.profiles.p_g1?.fallbackEffort, 'medium');

  const session = await server.createSession({ sessionId: 's-g1', profileId: 'p_g1' });
  const main = session.conversations.foreground();
  assert.equal(Object.hasOwn(main.record().activeBinding, 'effort'), false, 'fresh birth must NOT synthesize effort override');

  await main.submit('hello g1 turn 1');
  await session.whenIdle();
  assert.deepEqual(seenEfforts, [undefined], 'Turn 1 ModelPayload.effort MUST be undefined');
  assert.deepEqual(seenWireHasReasoningEffort, [false], 'Turn 1 outbound wire body MUST omit reasoning_effort');

  // Cold reopen + Turn 2 MUST STILL omit effort on wire!
  await session.close();
  const reopened = await server.openSession('s-g1');
  const main2 = reopened.conversations.foreground();
  assert.equal(Object.hasOwn(main2.record().activeBinding, 'effort'), false);
  await main2.submit('hello g1 turn 2');
  await reopened.whenIdle();
  assert.deepEqual(seenEfforts, [undefined, undefined], 'Turn 2 after cold reopen MUST still omit ModelPayload.effort');
  assert.deepEqual(seenWireHasReasoningEffort, [false, false], 'Turn 2 outbound wire body MUST still omit reasoning_effort');
  await reopened.close();
});

// ============================================================================
// 2. Golden Freeze Test G2 — foreground-default resume(), atomic resumeAll(), & maxSessionTokens
// ============================================================================

test('v0.20.0 G2: session.resume(id?) targets foreground only, session.resumeAll() is single-lock atomic with profile-resolved maxSessionTokens', async t => {
  const dataDir = tempDataDir(t, 'solaris-v020-g2-');
  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'm1', contextTokens: 64_000, maxOutputTokens: 4_096 },
      { id: 'm2', contextTokens: 64_000, maxOutputTokens: 4_096 },
    ],
  };

  const rootProfile = defineProfile({
    id: 'root',
    instructions: 'Root profile.',
    models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
    delegation: { allowedProfiles: ['spec', 'quota_spec'], maxDepth: 2, maxOpenChildren: 8 },
  });
  const specProfile = defineProfile({
    id: 'spec',
    instructions: 'Specialist profile.',
    models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
    retention: 'persistent',
  });
  const quotaSpecProfile = defineProfile({
    id: 'quota_spec',
    instructions: 'Quota-capped specialist profile.',
    models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
    limits: { maxSessionTokens: 100 },
    retention: 'persistent',
  });

  const protocol: ProviderProtocol = {
    async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
      const last = req.payload.messages.at(-1);
      if (last?.role === 'user' && last.content === 'burn-quota') {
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
      yield {
        type: 'result',
        text: 'resumed-ok',
        stop: 'stop',
        usage: { input: 10, output: 10 },
        finalFields: ['input', 'output'],
      };
    },
  };

  const server = await createAgentServer({
    dataDir: join(dataDir, 'main'),
    profiles: [rootProfile, specProfile, quotaSpecProfile],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  // Omitting maxSessionTokens at createSession omits session:meta.maxSessionTokens (inherits per-profile default)
  const session = await server.createSession({ sessionId: 's-g2', profileId: 'root' });
  const rawMeta = getSessionJournalForInternal(session).records.get('session:meta') as Record<string, unknown>;
  assert.equal(Object.hasOwn(rawMeta, 'maxSessionTokens'), false, 'omitted maxSessionTokens MUST NOT persist null on session:meta');

  // 0 targets -> resumeAll() returns []
  assert.deepEqual(await session.resumeAll(), []);

  // Pause background specialist while foreground `main` remains idle
  const specA = await session.conversations.create({ conversationId: 'spec_a', parentId: 'main', profileId: 'spec' });
  await specA.interrupt([]);
  assert.equal(specA.record().lifecycle, 'paused');

  // No-arg session.resume() targets ONLY foreground (`main`, which is idle) -> 409 not-paused, NEVER wakes spec_a!
  await assert.rejects(
    () => session.resume(),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'not-paused'
      && e.status === 409
      && e.details?.conversationId === 'main'
      && e.details?.lifecycle === 'idle',
  );
  assert.equal(specA.record().lifecycle, 'paused', 'no-arg session.resume() MUST NOT wake background paused conversation');

  // Explicit session.resume('spec_a') returns ResumeResult receipt
  const resSingle = await session.resume('spec_a');
  assert.equal(resSingle.conversationId, 'spec_a');
  assert.equal(resSingle.status, 'resumed');
  assert.ok(typeof resSingle.turnId === 'string' && resSingle.turnId.length > 0);
  await session.whenIdle();
  assert.equal(specA.record().lifecycle, 'idle');

  // Quota test: `quota_spec` inherits its own profile.limits.maxSessionTokens = 100!
  // Park `main` as paused(user_interrupt) and drive `child_q` into paused(quota_paused).
  const childQ = await session.conversations.create({ conversationId: 'child_q', parentId: 'main', profileId: 'quota_spec' });
  const main = session.conversations.foreground();
  await main.interrupt([]);
  await childQ.submit('burn-quota');
  await session.whenIdle();
  assert.equal(main.record().lifecycle, 'paused');
  assert.equal(childQ.record().lifecycle, 'paused');
  assert.equal(childQ.record().pauseReason, 'quota_paused');

  // Direct waking directive on quota_paused child MUST ALSO use profile-resolved limit = 100
  await assert.rejects(
    () => childQ.submit('blocked-by-profile-quota'),
    (e: unknown) => e instanceof ServiceError && e.code === 'session-token-quota-reached' && e.status === 429 && e.details?.limit === 100,
  );

  // resumeAll() fails atomically with 429 (ZERO partial wake of `main`!)
  const seqBefore = session.activity().commitSeq;
  await assert.rejects(
    () => session.resumeAll(),
    (e: unknown) => e instanceof ServiceError && e.code === 'session-token-quota-reached' && e.status === 429 && e.details?.limit === 100,
  );
  assert.equal(main.record().lifecycle, 'paused');
  assert.equal(childQ.record().lifecycle, 'paused');
  assert.equal(session.activity().commitSeq, seqBefore, 'failed resumeAll() MUST commit zero records');

  // Explicitly clearing session quota via updateLimits({ maxSessionTokens: null }) overrides profile default to unlimited!
  await session.updateLimits({ maxSessionTokens: null });
  const allRes = await session.resumeAll();
  // Returned in strict ASCII ascending order: 'child_q' < 'main'
  assert.deepEqual(
    allRes.map(r => ({ conversationId: r.conversationId, status: r.status })),
    [
      { conversationId: 'child_q', status: 'resumed' },
      { conversationId: 'main', status: 'resumed' },
    ],
  );
  await session.whenIdle();
  assert.equal(childQ.record().lifecycle, 'idle');
  assert.equal(main.record().lifecycle, 'idle');

  // Subsequent turn on quota_spec still does NOT quota-pause because explicit `null` cleared profile default!
  await childQ.submit('burn-quota');
  await session.whenIdle();
  assert.equal(childQ.record().lifecycle, 'idle', 'explicit null maxSessionTokens MUST suppress profile default in BoundaryCommit too');

  // Idle drainable work (`wake: 'always'` inbox on idle conv) returns `{ conversationId, status: 'draining' }`
  const drainTarget = await session.conversations.create({ conversationId: 'drain_idle', parentId: 'main', profileId: 'spec' });
  await drainTarget.postToInbox({ source: 'host', content: 'queued-before-reopen', wake: 'never' });
  // Queue a durable binding-only pending-directive on `drain_idle` via decorated timeline, close & reopen, then test `resume` + `resumeAll`!
  const jG2 = getSessionJournalForInternal(session);
  const decDrain = decorateTimeline(jG2.records, jG2.records, jG2.seq + 1, [
    pendingDirectiveChange({
      requestId: 'drain-req-1',
      conversationId: 'drain_idle',
      control: 'followUp',
      reduced: { message: 'hello-from-drain' },
      nextBinding: drainTarget.record().activeBinding,
      status: 'queued',
      order: 1,
      createdAt: now(),
    }),
  ]);
  jG2.append(decDrain.changes);
  await session.close();

  const sDrain = await server.openSession('s-g2');
  const drainRes = await sDrain.resume('drain_idle');
  assert.deepEqual(drainRes, { conversationId: 'drain_idle', status: 'draining' });
  await sDrain.whenIdle();
  assert.equal(sDrain.conversations.get('drain_idle')!.turns().length, 1);

  await sDrain.close();
  await server.close();

  // Drifted session with 0 resumable targets MUST still reject resumeAll() with 409 implementation-incompatible!
  const srvDrift1 = await createAgentServer({
    dataDir: join(dataDir, 'drift'),
    profiles: [defineProfile({ id: 'p', instructions: 'v1', models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] }, delegation: { allowedProfiles: ['p'], maxDepth: 2, maxOpenChildren: 4 } })],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  const sSeed = await srvDrift1.createSession({ sessionId: 's-drift', profileId: 'p' });
  await sSeed.close();
  await srvDrift1.close();

  const srvDrift2 = await createAgentServer({
    dataDir: join(dataDir, 'drift'),
    profiles: [defineProfile({ id: 'p', instructions: 'v2-changed', models: { default: 'prov/m1' }, completion: { mode: 'strict', outputSchema: { type: 'object' } } })],
    providers: [{ ...provider, models: [provider.models[0]!] }],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srvDrift2.close());
  const sDrifted = await srvDrift2.openSession('s-drift');
  assert.equal(sDrifted.view().implementation?.compatible, false);
  await assert.rejects(
    () => sDrifted.resumeAll(),
    (e: unknown) => e instanceof ServiceError && e.code === 'implementation-incompatible' && e.status === 409,
  );
  await sDrifted.close();

  // Atomic bindingFallback: 'reject' preflight in resumeAll():
  // conv_a (valid model) + conv_z (retired model) -> whole-batch reject with ZERO partial wake of conv_a!
  let executionCallsForZ = 0;
  const srvFb = await createAgentServer({
    dataDir: join(dataDir, 'fb-atomic'),
    profiles: [
      defineProfile({
        id: 'p',
        instructions: 'P',
        models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
        delegation: { allowedProfiles: ['p'], maxDepth: 2, maxOpenChildren: 4 },
      }),
    ],
    providers: [provider],
    bindingFallback: ctx => {
      if (ctx.phase === 'execution' && ctx.conversationId === 'conv_z') {
        executionCallsForZ += 1;
        // First 2 calls come from requireCompatible() before/inside lock; 3rd call is resumeAll()'s own preflight for conv_z!
        if (executionCallsForZ >= 3) return { action: 'reject' };
      }
      return { action: 'fallback', model: 'prov/m1' };
    },
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srvFb.close());
  const sFb = await srvFb.createSession({ sessionId: 's-fb', profileId: 'p', model: 'prov/m1' });
  const cA = await sFb.conversations.create({ conversationId: 'conv_a', parentId: 'main', profileId: 'p', model: 'prov/m1' });
  const cZ = await sFb.conversations.create({ conversationId: 'conv_z', parentId: 'main', profileId: 'p', model: 'prov/m2' });
  await cA.interrupt([]);
  await cZ.interrupt([]);

  await srvFb.updateSurface({
    profiles: [
      defineProfile({
        id: 'p',
        instructions: 'P',
        models: { default: 'prov/m1', allowed: ['prov/m1'] },
        delegation: { allowedProfiles: ['p'], maxDepth: 2, maxOpenChildren: 4 },
      }),
    ],
    providers: [{ ...provider, models: [provider.models[0]!] }],
  });
  assert.equal(cZ.record().activeBinding.model, 'prov/m2');
  executionCallsForZ = 0;
  const seqBeforeFb = sFb.activity().commitSeq;
  await assert.rejects(
    () => sFb.resumeAll(),
    (e: unknown) => e instanceof ServiceError && e.status === 409,
  );
  assert.equal(sFb.conversations.get('conv_a')!.record().lifecycle, 'paused', 'conv_a MUST remain paused when conv_z fails bindingFallback preflight');
  assert.equal(sFb.conversations.get('conv_z')!.record().lifecycle, 'paused');
  assert.equal(sFb.activity().commitSeq, seqBeforeFb);
  await sFb.close();
});

// ============================================================================
// 3. Golden Freeze Test G3 — cancel vs terminate, maxOpenChildren, v7 compat
// ============================================================================

test('v0.20.0 G3: cancel keeps persistent child usable, terminate frees maxOpenChildren & blocks submit, removed fields fail 400, v7 hash & legacy records stay compatible', async t => {
  const dataDir = tempDataDir(t, 'solaris-v020-g3-');

  // Built-in tool naming & Segment 2 order
  assert.equal(RESERVED_TOOL_NAMES.includes('conversation_terminate'), true);
  assert.equal(RESERVED_TOOL_NAMES.includes('conversation_close'), false);
  assert.equal(isReservedToolName('conversation_close'), true, 'conversation_* prefix still reserves historical conversation_close');
  assert.equal(
    COLLABORATION_TOOL_NAMES.indexOf('conversation_terminate'),
    COLLABORATION_TOOL_NAMES.indexOf('conversation_cancel') + 1,
  );

  // Raw profile object bypassing defineProfile MUST still reject legacy `maxActiveChildren`!
  await assert.rejects(
    () =>
      createAgentServer({
        dataDir: join(dataDir, 'raw-bad'),
        profiles: [
          {
            id: 'raw_bad',
            instructions: 'Bad raw profile',
            models: { default: 'prov/fast' },
            tools: [],
            completion: { mode: 'open' },
            retention: 'persistent',
            limits: {},
            delegation: { allowedProfiles: [], maxDepth: 2, maxActiveChildren: 2 },
          } as unknown as ProfileDefinition,
        ],
        providers: [DEFAULT_PROVIDER],
        resolveCredential: () => 'k',
        protocol: new MockProtocol(),
      }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile' && e.status === 400,
  );

  const rootProfile = defineProfile({
    id: 'root',
    instructions: 'Root',
    models: { default: 'prov/fast' },
    delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 1 },
  });
  const workerProfile = defineProfile({
    id: 'worker',
    instructions: 'Worker',
    models: { default: 'prov/fast' },
    delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 1 },
    retention: 'persistent',
  });

  // v7 implementationHash internal descriptor encodes maxOpenChildren under "maxActiveChildren" for v0.19.0 compatibility!
  const desc = sessionImplementationDescriptor({
    rootProfileId: 'root',
    seedProfileIds: ['root'],
    boundModelKeys: ['prov/fast'],
    profiles: new Map([['root', rootProfile]]),
    modelCatalog: new Map([['prov/fast', { model: 'prov/fast', provider: DEFAULT_PROVIDER, entry: DEFAULT_PROVIDER.models[0]! }]]),
    coreTools: new Map(),
  });
  const rootDesc = (desc.profiles as Array<Record<string, unknown>>).find(p => p.id === 'root')!;
  assert.equal(
    (rootDesc.delegation as Record<string, unknown>).maxActiveChildren,
    1,
    'internal v7 hash descriptor MUST retain maxActiveChildren key to keep v0.19.0 v7 volumes 100% compatible',
  );

  let spawnAttempted = false;
  const protocol: ProviderProtocol = {
    async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
      const last = req.payload.messages.at(-1);
      if (!spawnAttempted && last?.role === 'user' && last.content === 'try-spawn-full') {
        spawnAttempted = true;
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'sp1', name: 'conversation_spawn', arguments: JSON.stringify({ profileId: 'worker' }) }],
        };
        return;
      }
      yield { type: 'result', text: 'done', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir: join(dataDir, 'main'),
    profiles: [rootProfile, workerProfile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 's-g3', profileId: 'root' });
  const c1 = await session.conversations.create({ conversationId: 'c1', parentId: 'main', profileId: 'worker' });
  assert.equal('close' in c1, false, 'ConversationHandle MUST NOT expose close()');
  assert.equal('followUp' in c1, false, 'ConversationHandle MUST NOT expose followUp()');

  // 1) cancel() keeps persistent c1 idle, still occupies maxOpenChildren=1, and c1.submit() still works!
  await c1.cancel();
  assert.equal(c1.record().lifecycle, 'idle');
  await assert.rejects(
    () => session.conversations.create({ conversationId: 'c2', parentId: 'main', profileId: 'worker' }),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'max-open-children'
      && e.status === 409
      && e.details?.parentId === 'main'
      && e.details?.limit === 1,
  );
  await c1.submit('still usable after cancel');
  await session.whenIdle();
  assert.equal(c1.turns().length, 1);

  // Model spawn hitting max-open-children returns error receipt citing conversation_terminate!
  await session.submit('try-spawn-full');
  await session.whenIdle();
  const spawnFact = session.toolFacts('main').find(f => f.name === 'conversation_spawn')!;
  assert.equal(spawnFact.error?.code, 'max-open-children');
  assert.ok(spawnFact.error?.message?.includes('conversation_terminate'));

  // 2) cancel({ closeConversation: true }) rejected with 400 invalid-input on BOTH ConversationHandle and Session.directive!
  await assert.rejects(
    () => c1.cancel({ closeConversation: true } as unknown as Record<string, unknown>),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-input' && e.status === 400,
  );
  await assert.rejects(
    () => session.directive('cancel', [], { conversationId: 'c1', closeConversation: true } as unknown as Record<string, unknown>),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-input' && e.status === 400,
  );

  // 3) reparent hitting target parent's maxOpenChildren returns 409 max-open-children { parentId, limit }!
  const g1 = await session.conversations.create({ conversationId: 'g1', parentId: 'c1', profileId: 'worker' });
  await assert.rejects(
    () => session.conversations.reparent('g1', 'main'),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'max-open-children'
      && e.status === 409
      && e.details?.parentId === 'main'
      && e.details?.limit === 1,
  );
  void g1;

  // 4) terminate() closes subtree, frees maxOpenChildren slot immediately, and blocks submit with 409 conversation-closed!
  const termRec = await c1.terminate();
  assert.equal(termRec.lifecycle, 'closed');
  await assert.rejects(
    () => c1.submit('after terminate'),
    (e: unknown) => e instanceof ServiceError && e.code === 'conversation-closed' && e.status === 409,
  );
  const c2 = await session.conversations.create({ conversationId: 'c2', parentId: 'main', profileId: 'worker' });
  assert.equal(c2.record().lifecycle, 'idle');

  // 5) Legacy v7 settled pending-directive record containing stale `closeConversation: true` is tolerated cleanly on reopen!
  const j = getSessionJournalForInternal(session);
  const legacyPending = {
    requestId: 'legacy-dir-1',
    conversationId: 'c2',
    control: 'cancel',
    reduced: {},
    nextBinding: c2.record().activeBinding,
    closeConversation: true,
    status: 'reclaimed',
    order: 99,
    createdAt: now(),
    settledAt: now(),
  } as unknown as PendingDirectiveRecord;
  j.append([pendingDirectiveChange(legacyPending)]);
  await session.close();

  const reopened = await server.openSession('s-g3');
  assert.equal(reopened.conversations.get('c2')?.record().lifecycle, 'idle');
  await reopened.recover();
  await reopened.close();
});

// ============================================================================
// 4. Pillar 2 — Host configure() receipt, idle pure-FIFO, zero-polling whenIdle(), profiles() isolation
// ============================================================================

test('v0.20.0 Pillar 2: configure() receipt omission rules, idle strict FIFO across Preflight/configure/drain, per-cid whenIdle() zero-polling, and server.profiles() isolation', async t => {
  const dataDir = tempDataDir(t, 'solaris-v020-p2-');
  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'm-full', contextTokens: 64_000, maxOutputTokens: 4_096, reasoningEfforts: ['low', 'medium', 'high'] },
      { id: 'm-low', contextTokens: 64_000, maxOutputTokens: 2_048, reasoningEfforts: ['low'] },
    ],
  };

  let holdProbeA = false;
  let probeAEntered = Promise.withResolvers<void>();
  let probeARelease = Promise.withResolvers<void>();
  let holdTurnB = false;
  let turnBEntered = Promise.withResolvers<void>();
  let turnBRelease = Promise.withResolvers<void>();
  let holdCompactionA = false;
  let compactAEntered = Promise.withResolvers<void>();
  let compactARelease = Promise.withResolvers<void>();
  const wireModelsSeen: string[] = [];

  const protocol: ProviderProtocol = {
    async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
      if (req.payload.responseFormat?.name === 'compaction') {
        if (holdCompactionA) {
          compactAEntered.resolve();
          await compactARelease.promise;
        }
        const prompt = req.payload.messages.at(-1)!.content;
        const units = [...prompt.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: 'Compact A.', preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      const last = req.payload.messages.at(-1)!;
      if (holdProbeA && last.content.includes('PROBE_A_HOLD')) {
        probeAEntered.resolve();
        await probeARelease.promise;
        yield { type: 'result', text: 'probe-a-done', stop: 'stop' };
        return;
      }
      if (holdTurnB && last.content === 'TURN_B_HOLD') {
        turnBEntered.resolve();
        await turnBRelease.promise;
        yield { type: 'result', text: 'turn-b-done', stop: 'stop' };
        return;
      }
      wireModelsSeen.push(req.payload.model);
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };

  const pNoCap = defineProfile({
    id: 'no_cap',
    instructions: 'No default maxOutputTokens.',
    models: { default: 'prov/m-full', allowed: ['prov/m-full', 'prov/m-low'], defaultEffort: 'high' },
    delegation: { allowedProfiles: ['with_cap', 'no_cap'], maxDepth: 2, maxOpenChildren: 8 },
    completion: { mode: 'open', onBeforeSettle: () => ({ action: 'settle' }) },
  });
  const pWithCap = defineProfile({
    id: 'with_cap',
    instructions: 'Has profile default maxOutputTokens=3000.',
    models: { default: 'prov/m-full', allowed: ['prov/m-full', 'prov/m-low'], maxOutputTokens: 3_000 },
    retention: 'persistent',
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [pNoCap, pWithCap],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  // 1) AgentServer.profiles() deep-frozen isolation & callback preservation
  const profs = server.profiles();
  assert.equal(Object.isFrozen(profs), true);
  assert.equal(Object.isFrozen(profs[0]!.models), true);
  assert.equal(Object.isFrozen(profs[0]!.delegation), true);
  assert.equal(typeof profs[0]!.completion.onBeforeSettle, 'function');
  assert.throws(() => {
    (profs[0]!.models as unknown as Record<string, unknown>).default = 'prov/hacked';
  }, TypeError);
  assert.throws(() => {
    (profs[0]!.delegation as unknown as Record<string, unknown>).maxOpenChildren = 999;
  }, TypeError);
  assert.equal(server.profiles()[0]!.models.default, 'prov/m-full');
  assert.equal(server.profiles()[0]!.delegation?.maxOpenChildren, 8);

  const session = await server.createSession({ sessionId: 's-p2', profileId: 'no_cap' });
  const main = session.conversations.foreground();
  const capped = await session.conversations.create({ conversationId: 'capped', parentId: 'main', profileId: 'with_cap' });

  // 2) Host configure() receipt optional-field omission rules
  const rClearEff = await main.configure({ effort: null, maxOutputTokens: 1_000 });
  assert.equal(rClearEff.applied, 'immediate');
  assert.equal(rClearEff.model, 'prov/m-full');
  assert.equal('effort' in rClearEff, false, 'cleared effort MUST be omitted (never null)');
  assert.equal(rClearEff.maxOutputTokens, 1_000);

  const rClearMaxNoCap = await main.configure({ maxOutputTokens: null });
  assert.equal('maxOutputTokens' in rClearMaxNoCap, false, 'cleared maxOutputTokens without profile cap MUST be omitted');

  const rClearMaxWithCap = await capped.configure({ model: 'prov/m-low', maxOutputTokens: null });
  assert.equal(rClearMaxWithCap.applied, 'immediate');
  assert.equal(rClearMaxWithCap.model, 'prov/m-low');
  assert.equal(rClearMaxWithCap.maxOutputTokens, 2_048, 'cleared maxOutputTokens with profile cap 3000 MUST clamp to model cap 2048');

  // 3) Strict persisted FIFO on `idle` across Joint Preflight, configure() folding, and drain!
  //    Start both conversations on `prov/m-low` (which forbids `effort: 'high'`), then persist on the active branch:
  //      order 1: `followUp` -> model: `prov/m-low`, effort: null
  //      order 2: `steer`    -> model: `prov/m-full`, effort: 'high'
  //    Pure persisted FIFO folds 1 -> 2 (`prov/m-full`), so `effort: 'high'` SUCCEEDS and wire sees `m-full`!
  //    (Old broken re-sort putting `steer` before `followUp` would fold 2 -> 1 onto `prov/m-low` and reject `effort: 'high'`!)
  await session.conversations.create({ conversationId: 'fifo_cfg', parentId: 'main', profileId: 'no_cap', model: 'prov/m-low', effort: null });
  await session.conversations.create({ conversationId: 'fifo_drain', parentId: 'main', profileId: 'no_cap', model: 'prov/m-low', effort: null });
  const j = getSessionJournalForInternal(session);
  const ts = now();
  const seedPair = (cid: string, withTrailingMessage: boolean): void => {
    const baseBinding = session.conversations.get(cid)!.record().activeBinding;
    const rawChanges = [
      pendingDirectiveChange({
        requestId: `${cid}-r1`,
        conversationId: cid,
        control: 'followUp',
        reduced: { model: 'prov/m-low', effort: null },
        nextBinding: { ...baseBinding, model: 'prov/m-low', effort: null },
        status: 'queued',
        order: 1,
        createdAt: ts,
      }),
      pendingDirectiveChange({
        requestId: `${cid}-r2`,
        conversationId: cid,
        control: 'steer',
        reduced: { model: 'prov/m-full', effort: 'high' },
        nextBinding: { ...baseBinding, model: 'prov/m-full', effort: 'high' },
        status: 'queued',
        order: 2,
        createdAt: ts,
      }),
    ];
    if (withTrailingMessage) {
      rawChanges.push(
        pendingDirectiveChange({
          requestId: `${cid}-r3`,
          conversationId: cid,
          control: 'followUp',
          reduced: { message: 'run-after-fifo' },
          nextBinding: { ...baseBinding, model: 'prov/m-full', effort: 'high' },
          status: 'queued',
          order: 3,
          createdAt: ts,
        }),
      );
    }
    const decorated = decorateTimeline(j.records, j.records, j.seq + 1, rawChanges);
    j.append(decorated.changes);
  };
  seedPair('fifo_cfg', false);
  seedPair('fifo_drain', true);
  await session.close();

  // Reopen cleanly so LazyBranchView hydrates the persisted queued directives from disk (real crash/idle state).
  const reopenedFifo = await server.openSession('s-p2');
  const fifoConv1R = reopenedFifo.conversations.get('fifo_cfg')!;
  const fifoConv2R = reopenedFifo.conversations.get('fifo_drain')!;
  const mainR = reopenedFifo.conversations.foreground();
  void mainR;

  // 3a) idle configure() folds strict FIFO (m-low -> m-full), so effort:'high' is accepted & applied immediately!
  const fifoCfgRes = await fifoConv1R.configure({ effort: 'high' });
  assert.equal(fifoCfgRes.applied, 'immediate');
  assert.equal(fifoCfgRes.model, 'prov/m-full');
  assert.equal(fifoCfgRes.effort, 'high');

  // 3b) idle Joint Preflight (`followUp` with `effort: 'high'`) sees m-low -> m-full (valid!) and triggers strict FIFO drain!
  wireModelsSeen.length = 0;
  const fifoFollow = await fifoConv2R.directive('followUp', [{ type: 'effort', effort: 'high' }]);
  assert.equal(fifoFollow.accepted, true);
  await fifoConv2R.whenIdle();
  assert.equal(wireModelsSeen[0], 'm-full', 'idle drain MUST apply queued directives in strict persisted FIFO order (m-low then m-full)');

  // 3c) Non-active (`idle` steer/interrupt & `paused` followUp/steer) Joint Preflight MUST NOT replay queued bindings!
  //     `conv_nonact` sits on `prov/m-low` (which forbids `effort: 'high'`) with a queued `steer` targeting `prov/m-full`.
  //     An `idle` `steer({ effort: 'high' })` or `paused` `steer({ effort: 'high' })` MUST preflight strictly against `activeBinding` (`prov/m-low`) and reject `400 effort-not-allowed`!
  const convNonAct = await reopenedFifo.conversations.create({
    conversationId: 'conv_nonact',
    parentId: 'main',
    profileId: 'no_cap',
    model: 'prov/m-low',
    effort: null,
  });
  const jNa = getSessionJournalForInternal(reopenedFifo);
  const decNa = decorateTimeline(jNa.records, jNa.records, jNa.seq + 1, [
    pendingDirectiveChange({
      requestId: 'na-q-steer',
      conversationId: 'conv_nonact',
      control: 'steer',
      reduced: { model: 'prov/m-full', effort: 'high' },
      nextBinding: { ...convNonAct.record().activeBinding, model: 'prov/m-full', effort: 'high' },
      status: 'queued',
      order: 1,
      createdAt: now(),
    }),
  ]);
  jNa.append(decNa.changes);
  // Idle `steer` must NOT replay queued `steer(m-full)` into preflight -> rejects `effort: 'high'` against `prov/m-low`!
  await assert.rejects(
    () => convNonAct.steer([{ type: 'effort', effort: 'high' }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'effort-not-allowed' && e.status === 400,
  );
  // Pause `conv_nonact` -> `paused` `followUp` / `steer` must NOT replay queued `steer(m-full)` either!
  await convNonAct.interrupt([]);
  assert.equal(convNonAct.record().lifecycle, 'paused');
  await assert.rejects(
    () => convNonAct.directive('followUp', [{ type: 'effort', effort: 'high' }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'effort-not-allowed' && e.status === 400,
  );
  await convNonAct.terminate();

  // 4) Zero-polling conv.whenIdle() & session.whenIdle() per-cid sideband/probe + compaction isolation
  const convA = await reopenedFifo.conversations.create({ conversationId: 'conv_a', parentId: 'main', profileId: 'no_cap' });
  const convB = await reopenedFifo.conversations.create({ conversationId: 'conv_b', parentId: 'main', profileId: 'no_cap' });
  await convA.submit('seed history for A ' + 'Z'.repeat(200));
  await convA.whenIdle();

  holdTurnB = true;
  holdProbeA = true;
  await convB.submit('TURN_B_HOLD');
  await turnBEntered.promise;

  const probePromise = convA.probe({ prompt: 'PROBE_A_HOLD' });
  await probeAEntered.promise;

  let aIdleResolved = false;
  const aIdlePromise = convA.whenIdle().then(() => {
    aIdleResolved = true;
  });
  let sessIdleResolved = false;
  const sessIdlePromise = reopenedFifo.whenIdle().then(() => {
    sessIdleResolved = true;
  });

  await new Promise(r => setTimeout(r, 30));
  assert.equal(aIdleResolved, false, 'convA.whenIdle() MUST wait for in-flight probe() targeting convA');
  assert.equal(sessIdleResolved, false);

  // Release convA's probe while convB's turn is STILL running -> convA.whenIdle() MUST resolve immediately!
  probeARelease.resolve();
  await probePromise;
  await aIdlePromise;
  assert.equal(aIdleResolved, true, 'convA.whenIdle() MUST resolve as soon as convA probe finishes even while sibling convB is busy');
  assert.equal(sessIdleResolved, false, 'session.whenIdle() MUST still wait for busy convB');

  // Also test convA.whenIdle() waiting on in-flight convA.compact() while convB is STILL running!
  holdCompactionA = true;
  const compactPromise = convA.compact();
  await compactAEntered.promise;
  let aCompactIdleResolved = false;
  const aCompactIdlePromise = convA.whenIdle().then(() => {
    aCompactIdleResolved = true;
  });
  await new Promise(r => setTimeout(r, 30));
  assert.equal(aCompactIdleResolved, false, 'convA.whenIdle() MUST wait for in-flight compaction on convA');
  compactARelease.resolve();
  await compactPromise;
  await aCompactIdlePromise;
  assert.equal(aCompactIdleResolved, true);

  // Release convB -> session.whenIdle() resolves!
  turnBRelease.resolve();
  await sessIdlePromise;
  assert.equal(sessIdleResolved, true);

  // Unrecovered durable subtree-close:<cid>(status:'closing') MUST NOT hang conv.whenIdle()!
  getSessionJournalForInternal(reopenedFifo).append([
    subtreeCloseChange({
      targetConversationId: 'conv_a',
      status: 'closing',
      startedAt: now(),
    }),
  ]);
  await convA.whenIdle(); // resolves immediately without hanging

  // P2-1: loadQueuedPendingDirectives sorts deterministically by ASCII (order, createdAt, requestId)
  const tieRecords = new Map<string, unknown>([
    ['conv:tie:pending-directive:b', { requestId: 'b', conversationId: 'tie', control: 'followUp', reduced: {}, nextBinding: convA.record().activeBinding, status: 'queued', order: 1, createdAt: '2026-01-01T00:00:00.000Z' }],
    ['conv:tie:pending-directive:B', { requestId: 'B', conversationId: 'tie', control: 'followUp', reduced: {}, nextBinding: convA.record().activeBinding, status: 'queued', order: 1, createdAt: '2026-01-01T00:00:00.000Z' }],
    ['conv:tie:pending-directive:a', { requestId: 'a', conversationId: 'tie', control: 'followUp', reduced: {}, nextBinding: convA.record().activeBinding, status: 'queued', order: 1, createdAt: '2026-01-01T00:00:00.000Z' }],
  ]);
  assert.deepEqual(
    loadQueuedPendingDirectives(tieRecords, 'tie').map(r => r.requestId),
    ['B', 'a', 'b'],
    'loadQueuedPendingDirectives MUST sort by deterministic ASCII code-point order including requestId tie-breaker',
  );

  // Concurrent Session.close() during parked session.whenIdle() & conv.whenIdle() MUST wake both cleanly without hanging!
  holdTurnB = true;
  turnBEntered = Promise.withResolvers<void>();
  turnBRelease = Promise.withResolvers<void>();
  await convB.submit('TURN_B_HOLD');
  await turnBEntered.promise;
  let closeWokeConvIdle = false;
  let closeWokeSessionIdle = false;
  const parkedConvIdle = convB.whenIdle().then(() => {
    closeWokeConvIdle = true;
  });
  const parkedSessionIdle = reopenedFifo.whenIdle().then(() => {
    closeWokeSessionIdle = true;
  });
  // Unblock mock stream on session close (since MockProtocol above doesn't inspect AbortSignal)
  const closeTask = reopenedFifo.close();
  turnBRelease.resolve();
  await Promise.all([closeTask, parkedConvIdle, parkedSessionIdle]);
  assert.equal(closeWokeConvIdle, true, 'conv.whenIdle() MUST wake cleanly when Session.close() runs concurrently');
  assert.equal(closeWokeSessionIdle, true, 'session.whenIdle() MUST wake cleanly when Session.close() runs concurrently');

  // P2-2: conv.probe() on a closed session MUST throw 503 session-closed (not 499 cancelled)
  await assert.rejects(
    () => convA.probe({ prompt: 'probe-after-session-close' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'session-closed' && e.status === 503,
  );
  await server.close();
  assert.throws(
    () => server.profiles(),
    (e: unknown) => e instanceof ServiceError && e.code === 'server-closed' && e.status === 503,
  );
});

// ============================================================================
// 5. Pillar 3 — Protocol-aware estimateInputTokens, O(turn delegations) zero historical pread, & 6-layer DAG / 0-SCC
// ============================================================================

test('v0.20.0 Pillar 3.1: protocol-aware estimateInputTokens reflects Responses reasoningSummary & Anthropic blocks while stripping live images uniformly', () => {
  const basePayload: ModelPayload = {
    model: 'm1',
    activeModelKey: 'prov/m1',
    maxOutputTokens: 1024,
    messages: [
      { role: 'system', content: 'Be helpful.' },
      { role: 'user', content: 'Analyze this.' },
      {
        role: 'assistant',
        model: 'prov/m1',
        content: 'Initial result.',
        blocks: [
          {
            type: 'reasoning',
            text: '',
            reasoningFormat: 'content',
            reasoningId: 'rs_1',
            encryptedContent: 'E'.repeat(1600),
            reasoningSummary: 'S'.repeat(2400),
          },
          { type: 'text', text: 'Initial result.' },
        ],
      },
    ],
  };

  const estChat = estimateInputTokens(basePayload, 'chat-completions');
  const estResponses = estimateInputTokens(basePayload, 'openai-responses');
  const estAnthropic = estimateInputTokens(basePayload, 'anthropic-messages');
  assert.ok(
    estResponses > estChat + 400,
    `openai-responses MUST include encryptedContent + reasoningSummary bytes in estimate (responses=${estResponses}, chat=${estChat})`,
  );
  assert.ok(estAnthropic > 0);

  // Live base64 image stripping: a 40 KiB base64 payload MUST NOT inflate JSON byte estimate (~10_000+ fake text tokens)
  const hugeB64 = 'A'.repeat(40_000);
  const payloadWithImg: ModelPayload = {
    model: 'm1',
    maxOutputTokens: 1024,
    messages: [
      {
        role: 'user',
        content: 'Look at image.',
        parts: [
          { type: 'text', text: 'Look at image.' },
          { type: 'image', mediaType: 'image/png', data: hugeB64, width: 512, height: 512 },
        ],
      },
    ],
  };
  for (const proto of ['chat-completions', 'openai-responses', 'anthropic-messages'] as const) {
    const est = estimateInputTokens(payloadWithImg, proto);
    assert.ok(
      est < 1_000,
      `${proto} MUST strip live base64 image data before byte estimation (got ${est} tokens for 40 KiB base64)`,
    );
  }
});

test('v0.20.0 Pillar 3.2: O(turn delegations) index v7 (journal-dense-v7) does 0 historical delegation preads & OverlayRecords.delegationsForTurn stays exact', async t => {
  assert.equal(INDEX_VERSION, 7);
  assert.equal(VALIDATION_FAMILY, 'journal-dense-v7');

  const dataDir = tempDataDir(t, 'solaris-v020-del-idx-');
  const server = await createAgentServer({
    dataDir,
    profiles: [
      defineProfile({
        id: 'main',
        instructions: 'Main',
        models: { default: 'prov/fast' },
        delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 8 },
      }),
      defineProfile({
        id: 'worker',
        instructions: 'Worker',
        models: { default: 'prov/fast' },
        retention: 'persistent',
      }),
    ],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => server.close());

  // Baseline warm openSession with 0 delegations (same sessionId length as 's-del-120') to measure exact baseline metadata preads
  const baselineSession = await server.createSession({ sessionId: 's-del-000', profileId: 'main' });
  getSessionJournalForInternal(baselineSession).requestForcedPublication();
  await baselineSession.close();
  const warmBaseline = await server.openSession('s-del-000');
  const baselineStats = getSessionJournalForInternal(warmBaseline).getReadStats();
  await warmBaseline.close();

  const session = await server.createSession({ sessionId: 's-del-120', profileId: 'main' });
  const j = getSessionJournalForInternal(session);
  const stamp = now();

  // Seed 120 historical settled delegations across separate commits so each sits on its own cold JSONL line
  for (let i = 0; i < 120; i += 1) {
    const rec: DelegationRecord = {
      delegationRef: `del_hist_${i}`,
      kind: 'delegate',
      delegatorConversationId: 'main',
      delegatorTurnId: 'turn_hist',
      targetConversationId: 'worker_1',
      targetTurnId: `wt_${i}`,
      status: 'completed',
      createdAt: stamp,
      settledAt: stamp,
      pauseReason: null,
      outcome: { status: 'completed', output: 'X'.repeat(512) },
      deliveredToDelegator: true,
      observedByDelegator: true,
    };
    j.append([delegationChange(rec)]);
  }
  j.requestForcedPublication();
  await session.close();

  // P1-2: Warm reopen + recover() with 120 historical settled delegations & 0 open delegations MUST perform ZERO delegation preads!
  const warmSettledOnly = await server.openSession('s-del-120');
  const settledJournal = getSessionJournalForInternal(warmSettledOnly);
  assert.equal(
    settledJournal.getReadStats().preadCount,
    baselineStats.preadCount,
    `warm openSession with 120 settled delegations MUST perform 0 extra delegation preads over baseline (${baselineStats.preadCount}), got ${settledJournal.getReadStats().preadCount}`,
  );
  assert.equal(
    settledJournal.getReadStats().preadBytes,
    baselineStats.preadBytes,
    `warm openSession with 120 settled delegations MUST read 0 extra delegation bytes over baseline (${baselineStats.preadBytes}), got ${settledJournal.getReadStats().preadBytes}`,
  );
  settledJournal.resetReadStats();
  await warmSettledOnly.recover();
  assert.equal(
    settledJournal.getReadStats().preadCount,
    0,
    `recover() with 120 settled delegations MUST do 0 preads (got ${settledJournal.getReadStats().preadCount})`,
  );
  assert.deepEqual(collectActiveDelegationMirrorEdges(settledJournal.branchView(null)), []);
  assert.equal(settledJournal.getReadStats().preadCount, 0);

  // Now append 1 active delegation on `turn_curr`, republish index v7, and warm-reopen!
  const currRec: DelegationRecord = {
    delegationRef: 'del_curr_1',
    kind: 'delegate',
    delegatorConversationId: 'main',
    delegatorTurnId: 'turn_curr',
    targetConversationId: 'worker_1',
    targetTurnId: 'wt_curr',
    status: 'running',
    createdAt: stamp,
    settledAt: null,
    pauseReason: null,
    outcome: null,
    deliveredToDelegator: false,
    observedByDelegator: false,
  };
  settledJournal.append([delegationChange(currRec)]);
  settledJournal.requestForcedPublication();
  await warmSettledOnly.close();

  // Warm reopen: index v7 is loaded, zero historical delegation records in RAM!
  const warm = await server.openSession('s-del-120');
  const warmJournal = getSessionJournalForInternal(warm);
  assert.ok(
    warmJournal.getReadStats().preadCount <= baselineStats.preadCount + 1,
    `warm openSession with 120 settled + 1 active delegation MUST read at most 1 delegation over baseline (${baselineStats.preadCount}), got ${warmJournal.getReadStats().preadCount}`,
  );
  warmJournal.resetReadStats();
  await warm.recover();
  assert.equal(
    warmJournal.getReadStats().preadCount,
    0,
    `recover() with 120 settled + 1 running (non-queued) delegation MUST do 0 delegation preads (got ${warmJournal.getReadStats().preadCount})`,
  );
  const branchView = warmJournal.branchView(null);

  // Querying `turn_empty` MUST do 0 preads (never touching any of the 120 historical delegations!)
  const emptyDels = loadDelegationsForTurn(branchView, 'main', 'turn_empty');
  assert.equal(emptyDels.length, 0);
  assert.equal(warmJournal.getReadStats().preadCount, 0, 'turn with 0 delegations MUST do 0 journal preads');

  // Querying `turn_curr` reads ONLY the 1 matching delegation (never the 120 historical ones!)
  const currDels = loadDelegationsForTurn(branchView, 'main', 'turn_curr');
  assert.equal(currDels.length, 1);
  assert.equal(currDels[0]!.delegationRef, 'del_curr_1');
  assert.ok(
    warmJournal.getReadStats().preadCount <= 1,
    `expected <= 1 pread for 1 matching delegation (120 historical closed ignored), got ${warmJournal.getReadStats().preadCount}`,
  );

  // OverlayRecords.delegationsForTurn reflects overlay additions & updates accurately!
  const overlayRec: DelegationRecord = {
    delegationRef: 'del_overlay_1',
    kind: 'delegate',
    delegatorConversationId: 'main',
    delegatorTurnId: 'turn_curr',
    targetConversationId: 'worker_1',
    targetTurnId: 'wt_ov',
    status: 'completed',
    createdAt: stamp,
    settledAt: stamp,
    pauseReason: null,
    outcome: { status: 'completed', output: 'done' },
    deliveredToDelegator: false,
    observedByDelegator: false,
  };
  const overlay = new OverlayRecords(branchView, [delegationChange(overlayRec)]);
  const ovView = getBranchMetaView(overlay);
  assert.ok(ovView?.delegationsForTurn !== undefined);
  const ovSlots = ovView.delegationsForTurn('main', 'turn_curr');
  assert.deepEqual(
    ovSlots.map(s => s.meta.id).sort(),
    ['delegation:del_curr_1', 'delegation:del_overlay_1'],
  );
  const unseenSettled = loadDelegationsForTurn(
    overlay,
    'main',
    'turn_curr',
    m => m.status !== 'queued' && m.status !== 'running' && m.deliveredToDelegator !== true && m.observedByDelegator !== true,
  );
  assert.deepEqual(unseenSettled.map(d => d.delegationRef), ['del_overlay_1']);

  await warm.close();
});

test('v0.20.0 Pillar 3.3: strict 6-layer acyclic DAG across all src/**/*.ts (0 upward deps, 0 SCC including type-only imports, strict L2 llm/ DAG)', () => {
  const thisDir = dirname(fileURLToPath(import.meta.url));
  // Works both when executed from `dist/test/` and directly from `test/`
  const pkgRoot = resolve(thisDir, thisDir.includes(`${join('dist', 'test')}`) ? '../..' : '..');
  const srcRoot = join(pkgRoot, 'src');

  const LAYER: Record<string, number> = {
    errors: 0,
    util: 0,
    definitions: 1,
    records: 1,
    storage: 2,
    llm: 2,
    surface: 3,
    runtime: 4,
    observation: 5,
    session: 5,
    server: 5,
  };

  const files: string[] = [];
  const walk = (dir: string): void => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const full = join(dir, entry.name);
      if (entry.isDirectory()) walk(full);
      else if (entry.name.endsWith('.ts')) files.push(full);
    }
  };
  walk(srcRoot);
  assert.ok(files.length >= 100, `expected >= 100 TypeScript source files, found ${files.length}`);

  const adj = new Map<string, string[]>();
  const upward: string[] = [];

  for (const file of files) {
    const rel = relative(srcRoot, file).replace(/\\/g, '/');
    const top = rel.split('/')[0]!;
    const fromLayer = rel === 'index.ts' ? 6 : LAYER[top];
    assert.notEqual(fromLayer, undefined, `unassigned layer for ${rel}`);

    const src = readFileSync(file, 'utf8');
    const edges = new Set<string>();
    const importRe = /(?:import|export)\s+(?:type\s+)?(?:[\s\S]*?\s+from\s+)?['"](\.[^'"]+)['"]/g;
    let m: RegExpExecArray | null;
    while ((m = importRe.exec(src)) !== null) {
      const targetTs = resolve(dirname(file), m[1]!.replace(/\.js$/, '.ts'));
      const trel = relative(srcRoot, targetTs).replace(/\\/g, '/');
      const ttop = trel.split('/')[0]!;
      const toLayer = trel === 'index.ts' ? 6 : LAYER[ttop];
      assert.notEqual(toLayer, undefined, `unassigned target layer for ${trel} imported by ${rel}`);
      edges.add(trel);
      if (fromLayer! < 6 && toLayer! > fromLayer!) {
        upward.push(`${rel} (L${fromLayer}) -> ${trel} (L${toLayer})`);
      }
    }
    adj.set(rel, [...edges]);
  }

  assert.deepEqual(upward, [], `found upward layer dependencies:\n${upward.join('\n')}`);

  // Tarjan SCC across ALL edges (including `import type` / `export type`)
  let idx = 0;
  const index = new Map<string, number>();
  const low = new Map<string, number>();
  const onStack = new Set<string>();
  const stack: string[] = [];
  const sccs: string[][] = [];

  const strongConnect = (v: string): void => {
    index.set(v, idx);
    low.set(v, idx);
    idx += 1;
    stack.push(v);
    onStack.add(v);
    for (const w of adj.get(v) ?? []) {
      if (!index.has(w)) {
        strongConnect(w);
        low.set(v, Math.min(low.get(v)!, low.get(w)!));
      } else if (onStack.has(w)) {
        low.set(v, Math.min(low.get(v)!, index.get(w)!));
      }
    }
    if (low.get(v) === index.get(v)) {
      const comp: string[] = [];
      for (;;) {
        const w = stack.pop()!;
        onStack.delete(w);
        comp.push(w);
        if (w === v) break;
      }
      if (comp.length > 1) sccs.push(comp);
    }
  };

  for (const v of adj.keys()) {
    if (!index.has(v)) strongConnect(v);
  }
  assert.deepEqual(sccs, [], `found strongly connected components (cycles):\n${JSON.stringify(sccs)}`);

  // Strict L2 llm/ intra-layer DAG check:
  // `projection -> {protocol, openaiResponses, anthropicMessages} -> estimate`, ZERO back-imports or peer imports!
  const protoEdges = adj.get('llm/protocol.ts') ?? [];
  const respEdges = adj.get('llm/openaiResponses.ts') ?? [];
  const anthEdges = adj.get('llm/anthropicMessages.ts') ?? [];
  assert.equal(protoEdges.includes('llm/estimate.ts'), false, 'llm/protocol.ts MUST NOT import or re-export llm/estimate.ts');
  assert.equal(protoEdges.includes('llm/openaiResponses.ts'), false);
  assert.equal(protoEdges.includes('llm/anthropicMessages.ts'), false);
  assert.equal(respEdges.includes('llm/protocol.ts'), false);
  assert.equal(respEdges.includes('llm/anthropicMessages.ts'), false);
  assert.equal(respEdges.includes('llm/estimate.ts'), false);
  assert.equal(anthEdges.includes('llm/protocol.ts'), false);
  assert.equal(anthEdges.includes('llm/openaiResponses.ts'), false);
  assert.equal(anthEdges.includes('llm/estimate.ts'), false);
});

// ============================================================================
// 6. P1-1 Adversarial Regression — immediate reaction to conversation_state(paused)
//    with resume(), resumeAll() (including paused-with-HITL), conv.submit(), and conv.configure()
// ============================================================================

test('v0.20.0 P1-1: reacting immediately to conversation_state(paused) with resume(), resumeAll() (incl. paused-with-HITL), submit(), and configure() quiesces unwinding drivers cleanly', async t => {
  const dataDir = tempDataDir(t, 'solaris-v020-p1-1-');
  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'm1', contextTokens: 64_000, maxOutputTokens: 4_096 },
      { id: 'm2', contextTokens: 64_000, maxOutputTokens: 4_096 },
    ],
  };

  const pausedOnce = new Set<string>();
  const pauseOnceProfile = defineProfile({
    id: 'pause_once',
    instructions: 'Pauses once on first settle via host_pause.',
    models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
    delegation: { allowedProfiles: ['pause_once', 'hitl_worker'], maxDepth: 2, maxOpenChildren: 8 },
    completion: {
      mode: 'open',
      onBeforeSettle: ctx => {
        if (!pausedOnce.has(ctx.conversationId)) {
          pausedOnce.add(ctx.conversationId);
          return { action: 'pause', note: 'immediate-reaction-test' };
        }
        return { action: 'settle' };
      },
    },
    retention: 'persistent',
  });

  const hitlProfileV1 = defineProfile({
    id: 'hitl_worker',
    instructions: 'HITL worker v1',
    models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
    humanInteraction: { allowAskUser: true },
    retention: 'persistent',
  });

  const protocol: ProviderProtocol = {
    async *stream(req: ModelRequest): AsyncIterable<ModelEvent> {
      const last = req.payload.messages.at(-1);
      if (last?.role === 'user' && last.content === 'ask-human') {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'ask_1', name: 'ask_user', arguments: JSON.stringify({ question: 'Need human input?' }) }],
        };
        return;
      }
      yield { type: 'result', text: `reply:${last?.content ?? 'resumed'}`, stop: 'stop' };
    },
  };

  // Part A: Immediate WatchStream microtask reactions to `conversation_state(paused)` for resume(), submit(), configure(), and resumeAll()
  const server = await createAgentServer({
    dataDir: join(dataDir, 'watch-race'),
    profiles: [pauseOnceProfile, hitlProfileV1],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 's-race', profileId: 'pause_once' });
  const cResume = await session.conversations.create({ conversationId: 'c_resume', parentId: 'main', profileId: 'pause_once' });
  const cSubmit = await session.conversations.create({ conversationId: 'c_submit', parentId: 'main', profileId: 'pause_once' });
  const cConfigure = await session.conversations.create({ conversationId: 'c_configure', parentId: 'main', profileId: 'pause_once' });
  const cAllA = await session.conversations.create({ conversationId: 'c_all_a', parentId: 'main', profileId: 'pause_once' });

  const reactions = new Map<string, Promise<unknown>>();
  const reactionDone = {
    c_resume: Promise.withResolvers<void>(),
    c_submit: Promise.withResolvers<void>(),
    c_configure: Promise.withResolvers<void>(),
    c_all_a: Promise.withResolvers<void>(),
  };

  const watchAc = new AbortController();
  const watchStream = session.watch({ signal: watchAc.signal });
  const watchPump = (async () => {
    try {
      for await (const ev of watchStream) {
        if (ev.type !== 'conversation_state' || ev.lifecycle !== 'paused') continue;
        if (ev.conversationId === 'c_resume' && !reactions.has('c_resume')) {
          // React in the exact microtask when `conversation_state(paused)` arrives while `driveTurn` is still unwinding!
          const p = session.resume('c_resume').then(res => {
            assert.equal(res.conversationId, 'c_resume');
            assert.equal(res.status, 'resumed');
            reactionDone.c_resume.resolve();
          });
          reactions.set('c_resume', p);
        } else if (ev.conversationId === 'c_submit' && !reactions.has('c_submit')) {
          const p = cSubmit.submit('after-pause-msg').then(res => {
            assert.equal(res.accepted, true);
            assert.equal(res.lifecycle, 'active');
            reactionDone.c_submit.resolve();
          });
          reactions.set('c_submit', p);
        } else if (ev.conversationId === 'c_configure' && !reactions.has('c_configure')) {
          const p = cConfigure.configure({ model: 'prov/m2' }).then(res => {
            assert.equal(res.applied, 'immediate', 'configure() on unwinding paused conv MUST wait & apply immediately rather than queueing on exiting loop');
            assert.equal(res.model, 'prov/m2');
            assert.equal(res.conversation.lifecycle, 'paused', 'configure() on paused conv MUST NOT wake it');
            reactionDone.c_configure.resolve();
          });
          reactions.set('c_configure', p);
        } else if (ev.conversationId === 'c_all_a' && !reactions.has('c_all_a')) {
          // Also ensure `c_configure` stays paused until this point, then resumeAll() wakes BOTH `c_all_a` and `c_configure`!
          const p = session.resumeAll().then(res => {
            const ids = res.map(r => r.conversationId);
            assert.ok(ids.includes('c_all_a'));
            assert.ok(ids.includes('c_configure'));
            reactionDone.c_all_a.resolve();
          });
          reactions.set('c_all_a', p);
        }
      }
    } catch {
      // Expected abort when test tears down watch stream
    }
  })();

  // 1) Immediate resume()
  await cResume.submit('trigger-resume');
  await reactionDone.c_resume.promise;
  await cResume.whenIdle();
  assert.equal(cResume.record().lifecycle, 'idle');
  assert.equal(cResume.phase(), 'Idle', 'unwinding loop MUST NOT clobber resumed driver phase back to Paused');
  assert.equal(cResume.turns().at(-1)?.status, 'completed');

  // 2) Immediate conv.submit()
  await cSubmit.submit('trigger-submit');
  await reactionDone.c_submit.promise;
  await cSubmit.whenIdle();
  assert.equal(cSubmit.record().lifecycle, 'idle');
  assert.ok(
    cSubmit.rawMessages().some(m => m.role === 'user' && m.content === 'after-pause-msg'),
    'submit() reacting to conversation_state(paused) MUST wake and deliver the message instead of stranding it in queued',
  );

  // 3) Immediate conv.configure()
  await cConfigure.submit('trigger-configure');
  await reactionDone.c_configure.promise;
  await cConfigure.whenIdle();
  assert.equal(cConfigure.record().lifecycle, 'paused');
  assert.equal(cConfigure.record().activeBinding.model, 'prov/m2');

  // 4) Immediate session.resumeAll() waking both unwinding `c_all_a` and already-paused `c_configure`
  await cAllA.submit('trigger-resume-all');
  await reactionDone.c_all_a.promise;
  await session.whenIdle();
  assert.equal(cAllA.record().lifecycle, 'idle');
  assert.equal(cConfigure.record().lifecycle, 'idle');
  assert.equal(cAllA.phase(), 'Idle');
  assert.equal(cConfigure.phase(), 'Idle');

  watchAc.abort();
  await watchPump;
  for (const p of reactions.values()) await p;
  await session.close();
  await server.close();

  // Part B: Paused-with-unpaired-HITL (`ask_user`) + unwinding `loopPromise` race (reproduces recoveryHitl.ts:312 wedge!)
  const hitlDir = join(dataDir, 'hitl-race');
  const srvHitl1 = await createAgentServer({
    dataDir: hitlDir,
    profiles: [pauseOnceProfile, hitlProfileV1],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol,
  });
  const sHitl1 = await srvHitl1.createSession({ sessionId: 's-hitl', profileId: 'pause_once' });
  const cHitl1 = await sHitl1.conversations.create({ conversationId: 'c_hitl', parentId: 'main', profileId: 'hitl_worker' });
  const hitlCreated = Promise.withResolvers<string>();
  const subAc = new AbortController();
  const subPump = (async () => {
    for await (const rec of sHitl1.interactions.subscribe({ conversationId: 'c_hitl', signal: subAc.signal })) {
      if (rec.status === 'pending') {
        hitlCreated.resolve(rec.interactionId);
        break;
      }
    }
  })();
  await cHitl1.submit('ask-human');
  const interactionId = await hitlCreated.promise;
  subAc.abort();
  await subPump.catch(() => undefined);
  await sHitl1.close();
  await srvHitl1.close();

  // Reopen with drifted hitl_worker profile (structural delegation change keeps open completion) so recover() parks `c_hitl` in `paused(implementation-drift)` with unexpired pending HITL
  const hitlProfileV2 = defineProfile({
    id: 'hitl_worker',
    instructions: 'HITL worker v2',
    models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
    delegation: { allowedProfiles: ['hitl_worker'], maxDepth: 1, maxOpenChildren: 2 },
    humanInteraction: { allowAskUser: true },
    retention: 'persistent',
  });
  const srvHitl2 = await createAgentServer({
    dataDir: hitlDir,
    profiles: [pauseOnceProfile, hitlProfileV2],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol,
  });

  const sHitlDrift = await srvHitl2.openSession('s-hitl');
  await sHitlDrift.recover();
  assert.equal(sHitlDrift.conversations.get('c_hitl')!.record().lifecycle, 'paused');
  assert.equal(sHitlDrift.conversations.get('c_hitl')!.record().pauseReason, 'implementation-drift');
  await sHitlDrift.close();
  await srvHitl2.close();

  // Reopen under restored compatible surface (`hitlProfileV1`): `c_hitl` stays `paused(implementation-drift)` with 1 unexpired pending `ask_user`!
  const srvHitl3 = await createAgentServer({
    dataDir: hitlDir,
    profiles: [pauseOnceProfile, hitlProfileV1],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => srvHitl3.close());

  const sHitl2 = await srvHitl3.openSession('s-hitl');
  const cHitl2 = sHitl2.conversations.get('c_hitl')!;
  assert.equal(cHitl2.record().lifecycle, 'paused');
  assert.equal(cHitl2.record().pauseReason, 'implementation-drift');
  assert.equal(sHitl2.interactions.listPending({ conversationId: 'c_hitl' }).length, 1);

  // Reproduce the exact unwinding-paused-driver window (`lifecycle === 'paused'` while `driver.loopPromise !== null`)
  // right before `resumeAll()` runs — without P1-1 quiescence wait, `recoveryHitl.ts:312` returns early and wedges `c_hitl` in `active`!
  const internalDrivers = (sHitl2 as unknown as { ensureDriver(cid: string): { loopPromise: Promise<void> | null; finishLoopCleanup(p: Promise<void>): void } }).ensureDriver('c_hitl');
  const unwindGate = Promise.withResolvers<void>();
  let simulatedOldLoop!: Promise<void>;
  simulatedOldLoop = unwindGate.promise.finally(() => {
    internalDrivers.finishLoopCleanup(simulatedOldLoop);
  });
  internalDrivers.loopPromise = simulatedOldLoop;

  // Release the unwinding loop asynchronously after resumeAll() observes it
  setTimeout(() => unwindGate.resolve(), 15);
  const resumeAllHitlRes = await sHitl2.resumeAll();
  assert.deepEqual(
    resumeAllHitlRes.map(r => ({ conversationId: r.conversationId, status: r.status })),
    [{ conversationId: 'c_hitl', status: 'resumed' }],
  );
  assert.equal(cHitl2.record().lifecycle, 'active');
  assert.notEqual(internalDrivers.loopPromise, null, 'resumed paused-with-HITL driver MUST have an active loopPromise (never wedged by recoveryHitl early return)');

  // Resolving the pending ask_user interaction now drives the resumed HITL loop all the way to idle!
  await sHitl2.interactions.resolve(interactionId, { kind: 'ask_user', answer: 'human-answer' });
  await cHitl2.whenIdle();
  assert.equal(cHitl2.record().lifecycle, 'idle');
  assert.equal(cHitl2.turns().at(-1)?.status, 'completed');
  await sHitl2.close();
});
