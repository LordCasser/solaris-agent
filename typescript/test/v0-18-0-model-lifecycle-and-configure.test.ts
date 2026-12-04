/** v0.18.0 Pillar 1: model/effort birth-time resolution, configure(), conversation_configure,
 *  non-interruptive waitForRound/observe(wait=true), dual-surface active validation, and 18th WatchEvent `conversation_binding`. */
import assert from 'node:assert/strict';
import { join } from 'node:path';
import test from 'node:test';
import {
  COLLABORATION_TOOL_NAMES,
  createAgentServer,
  defineProfile,
  defineTool,
  RESERVED_TOOL_NAMES,
  ServiceError,
  type ConversationBindingWatchEvent,
  type Provider,
  type SpawnResolveContext,
  type WatchEvent,
} from '../src/index.js';
import { CONVERSATION_SPAWN_TOOL } from '../src/runtime/context/registry.js';
import { MockProtocol, tempDataDir } from './fakes.js';

function makeModelsProvider(): Provider {
  return {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'm-full', contextTokens: 128_000, maxOutputTokens: 8192, reasoningEfforts: ['low', 'medium', 'high'] },
      { id: 'm-low', contextTokens: 64_000, maxOutputTokens: 2048, reasoningEfforts: ['low'] },
      { id: 'm-no-effort', contextTokens: 64_000, maxOutputTokens: 4096 }, // omitted reasoningEfforts === []
      { id: 'm-other', contextTokens: 32_000, maxOutputTokens: 1024, reasoningEfforts: ['low'] },
    ],
  };
}

test('v0.18.0 Pillar 1.1: birth-time resolveInitialBinding across createSession, conversations.create, conversation_spawn & resolveSpawn', async t => {
  const dataDir = tempDataDir(t, 'solaris-v018-birth-');
  const provider = makeModelsProvider();

  const rootProfile = defineProfile({
    id: 'root',
    instructions: 'Root orchestrator.',
    models: {
      default: 'prov/m-full',
      allowed: ['prov/m-full', 'prov/m-low', 'prov/m-no-effort'],
      defaultEffort: 'high',
      maxOutputTokens: 4096,
    },
    delegation: {
      allowedProfiles: ['worker'],
      maxDepth: 2,
      maxOpenChildren: 4,
      allowCommunication: true,
    },
  });

  const workerProfile = defineProfile({
    id: 'worker',
    instructions: 'Worker agent.',
    models: {
      default: 'prov/m-full',
      allowed: ['prov/m-full', 'prov/m-low', 'prov/m-no-effort'],
      defaultEffort: 'high',
      maxOutputTokens: 4096,
    },
    retention: 'persistent',
  });

  // `conversation_spawn` schema exposes `model` and `effort`, NOT `maxOutputTokens`.
  const spawnProps = CONVERSATION_SPAWN_TOOL.parameters.properties as Record<string, unknown>;
  assert.ok('model' in spawnProps);
  assert.ok('effort' in spawnProps);
  assert.equal('maxOutputTokens' in spawnProps, false);

  const seenSpawnCtxs: SpawnResolveContext[] = [];
  let spawnHookMode: 'override' | 'clear-effort' | 'null-model' = 'override';

  const protocol = new MockProtocol(req => {
    const last = req.payload.messages.at(-1)!;
    if (last.role === 'user' && last.content === 'spawn-requested') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          {
            id: 'sp1',
            name: 'conversation_spawn',
            arguments: JSON.stringify({
              conversationId: 'c-spawn',
              profileId: 'worker',
              prompt: 'do work',
              model: 'prov/m-low',
              effort: 'low',
            }),
          },
        ],
      };
    }
    if (last.role === 'user' && last.content === 'spawn-bad-space') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          {
            id: 'sp-bad',
            name: 'conversation_spawn',
            arguments: JSON.stringify({
              conversationId: 'c-bad',
              profileId: 'worker',
              prompt: 'do work',
              model: ' prov/m-low ',
            }),
          },
        ],
      };
    }
    if (last.role === 'user' && last.content === 'spawn-null-model') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          {
            id: 'sp-null',
            name: 'conversation_spawn',
            arguments: JSON.stringify({
              conversationId: 'c-null',
              profileId: 'worker',
              prompt: 'do work',
            }),
          },
        ],
      };
    }
    if (last.role === 'user' && last.content === 'observe-c-spawn') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          {
            id: 'obs1',
            name: 'conversation_observe',
            arguments: JSON.stringify({ conversationIds: ['c-spawn'] }),
          },
        ],
      };
    }
    return { text: 'ok', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [rootProfile, workerProfile],
    providers: [provider],
    resolveCredential: () => 'k',
    resolveSpawn: ctx => {
      seenSpawnCtxs.push(ctx);
      if (spawnHookMode === 'null-model') {
        return { model: null as unknown as string };
      }
      if (spawnHookMode === 'clear-effort') {
        return { model: 'prov/m-full', effort: null, maxOutputTokens: 1024 };
      }
      return { model: 'prov/m-low', effort: 'low', maxOutputTokens: 1500 };
    },
    protocol,
  });
  t.after(() => server.close());

  // 1) createSession rejects untrimmed model (`model-not-allowed` with `allowedModels`),
  //    unsupported effort on omitted `reasoningEfforts` (`effort-not-allowed` with `supportedEfforts: []`),
  //    and over-cap maxOutputTokens (`invalid-sampling` with `{ maxOutputTokens, limit }`).
  await assert.rejects(
    server.createSession({ profileId: 'root', model: ' prov/m-full ' }),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'model-not-allowed'
      && e.status === 400
      && Array.isArray((e.details as { allowedModels?: unknown } | undefined)?.allowedModels),
  );
  await assert.rejects(
    server.createSession({ profileId: 'root', model: 'prov/m-no-effort', effort: 'low' }),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'effort-not-allowed'
      && e.status === 400
      && Array.isArray((e.details as { supportedEfforts?: unknown[] } | undefined)?.supportedEfforts)
      && (e.details as { supportedEfforts: unknown[] }).supportedEfforts.length === 0,
  );
  await assert.rejects(
    server.createSession({ profileId: 'root', model: 'prov/m-low', maxOutputTokens: 4096 }),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'invalid-sampling'
      && e.status === 400
      && (e.details as { maxOutputTokens?: number; limit?: number } | undefined)?.limit === 2048,
  );

  // 2) createSession with `model: 'prov/m-no-effort'` and omitted `effort`: profile defaultEffort='high' is unsupported
  //    -> explicitly writes `effort: null` and clamps profile maxOutputTokens (4096) to entry.maxOutputTokens (4096).
  const sNoEff = await server.createSession({
    sessionId: 's-no-eff',
    profileId: 'root',
    model: 'prov/m-no-effort',
  });
  assert.equal(sNoEff.conversations.foreground().record().activeBinding.model, 'prov/m-no-effort');
  assert.equal(sNoEff.conversations.foreground().record().activeBinding.effort, null);
  assert.equal(sNoEff.conversations.foreground().record().activeBinding.maxOutputTokens, 4096);
  assert.equal(sNoEff.view().implementation?.compatible, true);
  await sNoEff.close();

  // 3) createSession with `model: 'prov/m-low'`, explicit `effort: null`, `maxOutputTokens: null`
  //    -> clamps inherited profile.models.maxOutputTokens (4096) to entry.maxOutputTokens (2048).
  const session = await server.createSession({
    sessionId: 's-birth',
    profileId: 'root',
    model: 'prov/m-full',
    effort: 'medium',
  });
  const main = session.conversations.foreground();
  assert.equal(main.record().activeBinding.model, 'prov/m-full');
  assert.equal(main.record().activeBinding.effort, 'medium');

  // 4) conversations.create with explicit model/effort:null/maxOutputTokens:null
  const hostChild = await session.conversations.create({
    conversationId: 'c-host',
    parentId: 'main',
    profileId: 'worker',
    model: 'prov/m-low',
    effort: null,
    maxOutputTokens: null,
  });
  assert.equal(hostChild.record().activeBinding.model, 'prov/m-low');
  assert.equal(hostChild.record().activeBinding.effort, null);
  assert.equal(hostChild.record().activeBinding.maxOutputTokens, 2048);

  // 5) conversation_spawn passes parentModel/parentEffort/requestedModel/requestedEffort to resolveSpawn
  //    and echoes `{ model, effort }` in receipt; conversation_observe also echoes `{ model, effort }`.
  await main.submit('spawn-requested');
  await session.whenIdle();
  assert.equal(seenSpawnCtxs.length, 1);
  assert.equal(seenSpawnCtxs[0]!.parentModel, 'prov/m-full');
  assert.equal(seenSpawnCtxs[0]!.parentEffort, 'medium');
  assert.equal(seenSpawnCtxs[0]!.requestedModel, 'prov/m-low');
  assert.equal(seenSpawnCtxs[0]!.requestedEffort, 'low');

  const spawned = session.conversations.get('c-spawn')!;
  assert.equal(spawned.record().activeBinding.model, 'prov/m-low');
  assert.equal(spawned.record().activeBinding.effort, 'low');
  assert.equal(spawned.record().activeBinding.maxOutputTokens, 1500);

  const spawnToolMsg = main.rawMessages().find(m => m.role === 'tool' && m.name === 'conversation_spawn');
  assert.ok(spawnToolMsg !== undefined);
  const spawnReceipt = JSON.parse(spawnToolMsg.content) as { model?: string; effort?: string };
  assert.equal(spawnReceipt.model, 'prov/m-low');
  assert.equal(spawnReceipt.effort, 'low');

  await main.submit('observe-c-spawn');
  await session.whenIdle();
  const obsMsg = main.rawMessages().find(m => m.role === 'tool' && m.name === 'conversation_observe');
  assert.ok(obsMsg !== undefined);
  const obsReceipt = JSON.parse(obsMsg.content) as { conversations: Array<{ conversationId: string; model?: string; effort?: string }> };
  assert.equal(obsReceipt.conversations[0]!.model, 'prov/m-low');
  assert.equal(obsReceipt.conversations[0]!.effort, 'low');

  // 6) Leading/trailing whitespace in conversation_spawn.model is NOT trimmed -> fails tool with model-not-allowed
  await main.submit('spawn-bad-space');
  await session.whenIdle();
  const badSpawnMsg = [...main.rawMessages()].reverse().find(m => m.role === 'tool' && m.name === 'conversation_spawn');
  assert.equal(badSpawnMsg?.isError, true);
  assert.ok(badSpawnMsg!.content.includes('model-not-allowed'));

  // 7) resolveSpawn returning `model: null` rejects with `invalid-spawn-resolution`
  spawnHookMode = 'null-model';
  await main.submit('spawn-null-model');
  await session.whenIdle();
  const nullModelMsg = [...main.rawMessages()].reverse().find(m => m.role === 'tool' && m.name === 'conversation_spawn');
  assert.equal(nullModelMsg?.isError, true);
  assert.ok(nullModelMsg!.content.includes('invalid-spawn-resolution'));
});

test('v0.18.0 Pillar 1.2: configure() across idle/paused/active/closed, non-interruptive waitForRound, active dual-surface guard, and 18th WatchEvent conversation_binding', async t => {
  const dataDir = tempDataDir(t, 'solaris-v018-configure-');
  const provider = makeModelsProvider();

  let toolEntered = Promise.withResolvers<void>();
  let toolRelease = Promise.withResolvers<void>();
  let slowMode = true;
  const workTool = defineTool({
    name: 'work_tool',
    description: 'Work.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      toolEntered.resolve();
      if (slowMode) {
        await new Promise(r => setTimeout(r, 80));
      } else {
        await toolRelease.promise;
      }
      return { done: true };
    },
  });

  const seenRequests: Array<{ model: string; effort?: string; maxOutputTokens: number; toolAckSeen: boolean }> = [];
  let turnStep = 0;
  const protocol = new MockProtocol(req => {
    turnStep += 1;
    const toolAckSeen = req.payload.messages.some(
      m => m.role === 'tool' && typeof m.content === 'string' && m.content.includes('"status":"running"'),
    );
    seenRequests.push({
      model: req.payload.model,
      effort: req.payload.effort,
      maxOutputTokens: req.payload.maxOutputTokens,
      toolAckSeen,
    });
    const last = req.payload.messages.at(-1)!;
    if (last.role === 'user' && (last.content === 'run-coalesce' || last.content === 'run-hold')) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: `wt_${turnStep}`, name: 'work_tool', arguments: '{}' }],
      };
    }
    return { text: `done-${turnStep}`, stop: 'stop' };
  });

  const makeMainProfile = (allowed: string[]) => defineProfile({
    id: 'main',
    instructions: 'Main',
    models: { default: 'prov/m-full', allowed, defaultEffort: 'high', maxOutputTokens: 4096 },
    tools: ['work_tool'],
    toolScheduling: { maxConcurrentTools: 2 },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [makeMainProfile(['prov/m-full', 'prov/m-low', 'prov/m-no-effort'])],
    providers: [provider],
    registeredTools: [workTool],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 's-cfg', profileId: 'main' });
  const main = session.conversations.foreground();

  // Watch stream captures snapshot with `model`/`effort` and 18th event `conversation_binding`
  const watchEvents: WatchEvent[] = [];
  const watchStream = session.watch({ conversationId: 'main' });
  const watchPump = (async () => {
    for await (const ev of watchStream) watchEvents.push(ev);
  })();
  await new Promise(r => setTimeout(r, 20));

  const snap = watchEvents.find(e => e.type === 'snapshot');
  assert.ok(snap && snap.type === 'snapshot');
  assert.equal(snap.conversations[0]!.model, 'prov/m-full');
  assert.equal(snap.conversations[0]!.effort, 'high');

  // Empty patch & unknown key rejected with 400 invalid-arguments
  await assert.rejects(
    main.configure({}),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-arguments' && e.status === 400,
  );
  await assert.rejects(
    main.configure({ bogus: 1 } as never),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-arguments' && e.status === 400,
  );

  // 1) Idle no-op configure emits ZERO conversation_binding events
  const beforeBindings = watchEvents.filter(e => e.type === 'conversation_binding').length;
  await main.configure({ model: 'prov/m-full', effort: 'high' });
  await new Promise(r => setTimeout(r, 20));
  assert.equal(watchEvents.filter(e => e.type === 'conversation_binding').length, beforeBindings);

  // 2) Idle configure changes model + clears incompatible effort + clamps maxOutputTokens -> ASCII changedFields!
  const cfgIdle = await session.conversations.configure('main', { model: 'prov/m-low', maxOutputTokens: 1500 });
  assert.equal(cfgIdle.applied, 'immediate');
  assert.equal(cfgIdle.model, 'prov/m-low');
  assert.equal('effort' in cfgIdle, false);
  assert.equal(cfgIdle.maxOutputTokens, 1500);
  assert.equal(cfgIdle.conversation.lifecycle, 'idle');
  assert.equal(cfgIdle.conversation.activeBinding.model, 'prov/m-low');
  assert.equal(cfgIdle.conversation.activeBinding.effort, null);
  assert.equal(cfgIdle.conversation.activeBinding.maxOutputTokens, 1500);
  assert.equal(main.turns().length, 0);
  await new Promise(r => setTimeout(r, 20));
  const bindingEv1 = watchEvents.filter((e): e is ConversationBindingWatchEvent => e.type === 'conversation_binding').at(-1)!;
  assert.ok(bindingEv1 !== undefined);
  assert.equal(bindingEv1.model, 'prov/m-low');
  assert.equal(bindingEv1.effort, undefined, 'null effort MUST be omitted on conversation_binding event');
  assert.equal(bindingEv1.maxOutputTokens, 1500);
  assert.deepEqual(bindingEv1.changedFields, ['effort', 'maxOutputTokens', 'model']);

  // 3) Paused silent in-place configure: NEVER wakes conversation!
  await main.interrupt([]);
  assert.equal(main.record().lifecycle, 'paused');
  const pausedCfg = await main.configure({ model: 'prov/m-full', effort: 'medium' });
  assert.equal(pausedCfg.applied, 'immediate');
  assert.equal(pausedCfg.model, 'prov/m-full');
  assert.equal(pausedCfg.effort, 'medium');
  assert.equal(pausedCfg.conversation.lifecycle, 'paused');
  assert.equal(pausedCfg.conversation.activeBinding.model, 'prov/m-full');
  assert.equal(pausedCfg.conversation.activeBinding.effort, 'medium');
  assert.equal(protocol.calls, 0, 'paused configure MUST NOT wake or trigger model call');
  // Resume via followUp uses the configured binding immediately!
  await main.submit('resume-after-paused-cfg');
  await session.whenIdle();
  assert.equal(seenRequests.at(-1)!.model, 'm-full');
  assert.equal(seenRequests.at(-1)!.effort, 'medium');

  // 4) Active toolScheduling coalesce window: configure() MUST NOT wake waitForRound prematurely or emit fake running ACK!
  slowMode = true;
  toolEntered = Promise.withResolvers<void>();
  await main.submit('run-coalesce');
  await toolEntered.promise;
  const activeCfgRet = await main.configure({ model: 'prov/m-low', effort: 'low' });
  // Active configure returns receipt with queued projected model/effort and committed conversation snapshot (still m-full until BoundaryCommit!)
  assert.equal(activeCfgRet.applied, 'queued');
  assert.equal(activeCfgRet.model, 'prov/m-low');
  assert.equal(activeCfgRet.effort, 'low');
  assert.equal(activeCfgRet.conversation.lifecycle, 'active');
  assert.equal(activeCfgRet.conversation.activeBinding.model, 'prov/m-full');
  await session.whenIdle();
  // Step 2 received the REAL completed tool result (NO fake `"status":"running"` ACK!) on the new model `m-low`!
  const step2Req = seenRequests.at(-1)!;
  assert.equal(step2Req.toolAckSeen, false, 'config-only steer MUST NOT interrupt tool coalesce window into fake running ACK');
  assert.equal(step2Req.model, 'm-low');
  assert.equal(step2Req.effort, 'low');

  // 5) Active turn dual-surface check (pinnedCoreSurface AND liveSurface):
  //    Retire `prov/m-no-effort` via `updateSurface` while Turn is active on `prov/m-low` ->
  //    BOTH `configure({ model: 'prov/m-no-effort' })` AND `directive('steer', [{ type: 'model', model: 'prov/m-no-effort' }])` MUST REJECT 400!
  slowMode = false;
  toolEntered = Promise.withResolvers<void>();
  toolRelease = Promise.withResolvers<void>();
  await main.submit('run-hold');
  await toolEntered.promise;

  // Retire `prov/m-no-effort` from `main.models.allowed` while turn is active (active branch only uses `prov/m-low`)
  await server.updateSurface({
    profiles: [makeMainProfile(['prov/m-full', 'prov/m-low'])],
  });
  await assert.rejects(
    main.configure({ model: 'prov/m-no-effort' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'model-not-allowed' && e.status === 400,
  );
  await assert.rejects(
    main.directive('steer', [{ type: 'model', model: 'prov/m-no-effort' }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'model-not-allowed' && e.status === 400,
  );
  toolRelease.resolve();
  await session.whenIdle();

  // 6) Closed child rejects configure() with `409 conversation-closed`
  const child = await session.conversations.create({
    conversationId: 'c-close',
    parentId: 'main',
    profileId: 'main',
  });
  await child.terminate();
  await assert.rejects(
    child.configure({ effort: 'low' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'conversation-closed' && e.status === 409,
  );

  await watchStream.return();
  await watchPump;
});

test('v0.18.0 Pillar 1.3: Profile.delegation.allowConfigure, 7th tool conversation_configure sticky mounting, Layer 4a guidance, and atomic descendant checks', async t => {
  assert.ok(RESERVED_TOOL_NAMES.includes('conversation_configure'));
  assert.ok(RESERVED_TOOL_NAMES.includes('route_handoff'));
  assert.equal(
    COLLABORATION_TOOL_NAMES.indexOf('conversation_configure'),
    COLLABORATION_TOOL_NAMES.indexOf('conversation_spawn') + 1,
    'conversation_configure MUST immediately follow conversation_spawn',
  );

  // Non-boolean / null allowConfigure rejected with 400 invalid-profile
  assert.throws(
    () =>
      defineProfile({
        id: 'bad-ac',
        instructions: 'x',
        models: { default: 'prov/m-full' },
        delegation: { allowedProfiles: ['w'], maxDepth: 1, maxOpenChildren: 1, allowConfigure: null as unknown as boolean },
      }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile' && e.status === 400,
  );

  const dataDir = tempDataDir(t, 'solaris-v018-conv-cfg-');
  const provider = makeModelsProvider();

  let childToolEntered = Promise.withResolvers<void>();
  let childToolRelease = Promise.withResolvers<void>();
  const childWaitTool = defineTool({
    name: 'child_wait',
    description: 'Blocks child.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      childToolEntered.resolve();
      await childToolRelease.promise;
      return { ok: true };
    },
  });

  const makeCoord = (allowConfigure?: boolean) => defineProfile({
    id: 'coord',
    instructions: 'Coordinator.',
    models: { default: 'prov/m-full', allowed: ['prov/m-full', 'prov/m-low'] },
    tools: ['child_wait'],
    delegation: {
      allowedProfiles: ['worker'],
      maxDepth: 2,
      maxOpenChildren: 4,
      allowCommunication: true,
      ...(allowConfigure === undefined ? {} : { allowConfigure }),
    },
  });

  const worker = defineProfile({
    id: 'worker',
    instructions: 'Worker.',
    models: { default: 'prov/m-full', allowed: ['prov/m-full', 'prov/m-low'] },
    tools: ['child_wait'],
    retention: 'persistent',
  });

  const seenMainTools: string[][] = [];
  const seenMainSystems: string[] = [];
  const protocol = new MockProtocol(req => {
    const sys = req.payload.messages[0]!.content;
    const tools = (req.payload.tools ?? []).map(tl => tl.name);
    const last = req.payload.messages.at(-1)!;
    if (sys.includes('Coordinator.')) {
      seenMainTools.push(tools);
      seenMainSystems.push(sys);
      if (last.role === 'user' && last.content === 'cfg-idle') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            {
              id: 'cc1',
              name: 'conversation_configure',
              arguments: JSON.stringify({ targetId: 'w1', model: 'prov/m-low', effort: 'low' }),
            },
            {
              id: 'cc-self',
              name: 'conversation_configure',
              arguments: JSON.stringify({ targetId: 'main', model: 'prov/m-low' }),
            },
          ],
        };
      }
      if (last.role === 'user' && last.content === 'cfg-active') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            {
              id: 'cc2',
              name: 'conversation_configure',
              arguments: JSON.stringify({ targetId: 'w1', model: 'prov/m-full', effort: 'high' }),
            },
          ],
        };
      }
      if (last.role === 'user' && last.content === 'cfg-closed') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            {
              id: 'cc3',
              name: 'conversation_configure',
              arguments: JSON.stringify({ targetId: 'w1', effort: 'low' }),
            },
          ],
        };
      }
    } else if (last.role === 'user' && last.content === 'hold-child') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'cw1', name: 'child_wait', arguments: '{}' }],
      };
    }
    return { text: 'done', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [makeCoord(undefined), worker],
    providers: [provider],
    registeredTools: [childWaitTool],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 's-cc', profileId: 'coord' });
  const main = session.conversations.foreground();

  // Default `allowConfigure` omitted === `false`: tool NOT mounted, prompt does NOT mention `conversation_configure`
  await main.submit('check-default');
  await session.whenIdle();
  assert.equal(seenMainTools.at(-1)!.includes('conversation_configure'), false);
  assert.equal(seenMainSystems.at(-1)!.includes('conversation_configure'), false);

  // Canonical descriptor: `allowConfigure: undefined` vs `allowConfigure: false` -> `changed: false`!
  const noOpUp = await server.updateSurface({ profiles: [makeCoord(false), worker] });
  assert.equal(noOpUp.changed, false, 'omitted allowConfigure and explicit false MUST normalize identically');

  // Enable `allowConfigure: true` via updateSurface -> `changed: true`, ZERO v6 implementationHash drift!
  const enableUp = await server.updateSurface({ profiles: [makeCoord(true), worker] });
  assert.equal(enableUp.changed, true);
  assert.equal(session.view().implementation?.compatible, true, 'allowConfigure MUST be excluded from v6 implementationHash');

  const w1 = await session.conversations.create({ conversationId: 'w1', parentId: 'main', profileId: 'worker' });

  // Call `conversation_configure` on idle child (`applied: 'immediate'`) & self (`403 not-descendant`)
  await main.submit('cfg-idle');
  await session.whenIdle();
  assert.equal(seenMainTools.at(-1)!.includes('conversation_configure'), true);
  assert.equal(seenMainSystems.at(-1)!.includes('conversation_configure'), true);

  const receipts1 = main.rawMessages().filter(m => m.role === 'tool' && m.name === 'conversation_configure');
  const rOk = receipts1.find(r => !r.isError)!;
  const rSelf = receipts1.find(r => r.isError)!;
  assert.deepEqual(JSON.parse(rOk.content), {
    conversationId: 'w1',
    lifecycle: 'idle',
    applied: 'immediate',
    model: 'prov/m-low',
    effort: 'low',
  });
  assert.ok(rSelf.content.includes('not-descendant'));
  assert.equal(w1.record().activeBinding.model, 'prov/m-low');

  // Call `conversation_configure` on ACTIVE child -> `applied: 'queued'` returning projected `{ model, effort }`!
  await w1.submit('hold-child');
  await childToolEntered.promise;
  await main.submit('cfg-active');
  // Wait for `conversation_configure` receipt to commit while `w1` is still active in `child_wait`, then release `w1`
  // so `main`'s CompletionGate drains `w1` and `w1` applies the queued binding at its next BoundaryCommit!
  for (let i = 0; i < 200; i += 1) {
    if (main.rawMessages().filter(m => m.role === 'tool' && m.name === 'conversation_configure').length >= 3) break;
    await new Promise(r => setTimeout(r, 10));
  }
  const rQueued = [...main.rawMessages()].reverse().find(m => m.role === 'tool' && m.name === 'conversation_configure')!;
  assert.equal(rQueued.isError, false);
  assert.deepEqual(JSON.parse(rQueued.content), {
    conversationId: 'w1',
    lifecycle: 'active',
    applied: 'queued',
    model: 'prov/m-full',
    effort: 'high',
  });
  childToolRelease.resolve();
  await session.whenIdle();
  assert.equal(w1.record().activeBinding.model, 'prov/m-full');
  assert.equal(w1.record().activeBinding.effort, 'high');

  // Call `conversation_configure` on CLOSED child -> `409 target-closed`!
  await w1.terminate();
  await main.submit('cfg-closed');
  await session.whenIdle();
  const rClosed = [...main.rawMessages()].reverse().find(m => m.role === 'tool' && m.name === 'conversation_configure')!;
  assert.equal(rClosed.isError, true);
  assert.ok(rClosed.content.includes('target-closed'));

  // Monotonic sticky mounting: a parent with `allowConfigure: true` whose `canSpawn` later becomes `false`
  // (`allowedProfiles: []`) MUST NOT mount `conversation_configure` when it has 0 descendants,
  // and MUST stickily KEEP `conversation_configure` mounted when it has any descendant (even closed)!
  const makeMid = (allowedProfiles: string[]) => defineProfile({
    id: 'mid',
    instructions: 'MidNode.',
    models: { default: 'prov/m-full', allowed: ['prov/m-full', 'prov/m-low'] },
    delegation: { allowedProfiles, maxDepth: 2, maxOpenChildren: 2, allowConfigure: true },
    retention: 'persistent',
  });
  await server.updateSurface({ profiles: [makeCoord(true), worker, makeMid([])] });
  const midNoChild = await session.conversations.create({
    conversationId: 'mid0',
    parentId: 'main',
    profileId: 'mid',
  });
  // canSpawn=false & hasAnyDescendants=false -> NOT mounted
  const reqIdx0 = protocol.requests.length;
  await midNoChild.submit('check-mid-no-child');
  await session.whenIdle();
  assert.equal((protocol.requests[reqIdx0]!.payload.tools ?? []).some(tl => tl.name === 'conversation_configure'), false);

  // Create child under `mid1` (canSpawn initially true -> then hot-disable allowedProfiles: [] so canSpawn=false)
  await server.updateSurface({ profiles: [makeCoord(true), worker, makeMid(['worker'])] });
  const midWithChild = await session.conversations.create({
    conversationId: 'mid1',
    parentId: 'main',
    profileId: 'mid',
  });
  const leaf = await session.conversations.create({ conversationId: 'leaf1', parentId: 'mid1', profileId: 'worker' });
  await leaf.terminate();
  await server.updateSurface({ profiles: [makeCoord(true), worker, makeMid([])] });
  const reqIdxAfter = protocol.requests.length;
  await midWithChild.submit('check-mid-with-closed-child');
  await session.whenIdle();
  const midToolsAfter = (protocol.requests[reqIdxAfter]!.payload.tools ?? []).map(tl => tl.name);
  assert.equal(midToolsAfter.includes('conversation_configure'), true, 'conversation_configure MUST stay monotonically mounted once descendants exist');
});

test('v0.18.0 Review P1-2: unified resolveEffectiveEffort across all 6 entry points under hot-updated defaultEffort and legacy v0.17.0 omitted-effort records', async t => {
  const dataDir = tempDataDir(t, 'solaris-v018-p12-');
  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'm1', contextTokens: 64_000, maxOutputTokens: 4096, reasoningEfforts: ['low', 'high'] },
      { id: 'm2', contextTokens: 64_000, maxOutputTokens: 4096 }, // omitted reasoningEfforts === []
    ],
  };

  const makeProfiles = (withDefaultEffort: boolean) => [
    defineProfile({
      id: 'root',
      instructions: 'Root node.',
      models: {
        default: 'prov/m1',
        allowed: ['prov/m1', 'prov/m2'],
        ...(withDefaultEffort ? { defaultEffort: 'high' as const } : {}),
      },
      delegation: { allowedProfiles: ['worker', 'leaf'], maxDepth: 3, maxOpenChildren: 8, allowConfigure: true },
    }),
    defineProfile({
      id: 'worker',
      instructions: 'Worker node.',
      models: {
        default: 'prov/m1',
        allowed: ['prov/m1', 'prov/m2'],
        ...(withDefaultEffort ? { defaultEffort: 'high' as const } : {}),
      },
      delegation: { allowedProfiles: ['leaf'], maxDepth: 2, maxOpenChildren: 4, allowConfigure: true },
      retention: 'persistent',
    }),
    defineProfile({
      id: 'leaf',
      instructions: 'Leaf node.',
      models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'] },
      retention: 'persistent',
    }),
  ];

  // ---- Part (a): created without defaultEffort -> updateSurface adds defaultEffort: 'high' -> configure({ model: 'prov/m2' }) ----
  const seenSpawnContexts: SpawnResolveContext[] = [];
  const seenEffortsByTag = new Map<string, Array<string | undefined>>();
  const protocolA = new MockProtocol(req => {
    const sys = req.payload.messages[0]!.content;
    const last = req.payload.messages.at(-1)!;
    if (last.role === 'user') {
      const list = seenEffortsByTag.get(last.content) ?? [];
      list.push(req.payload.effort);
      seenEffortsByTag.set(last.content, list);
    }
    if (sys.includes('Root node.') && last.role === 'user' && last.content === 'cfg-and-observe-w1') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'c1', name: 'conversation_configure', arguments: JSON.stringify({ targetId: 'w1', model: 'prov/m2' }) },
          { id: 'o1', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['w1'] }) },
        ],
      };
    }
    if (sys.includes('Worker node.') && last.role === 'user' && last.content === 'w1-spawn-leaf') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 's1', name: 'conversation_spawn', arguments: JSON.stringify({ profileId: 'leaf', prompt: 'hi-leaf' }) },
        ],
      };
    }
    return { text: 'ok', stop: 'stop' };
  });

  const srvA = await createAgentServer({
    dataDir: join(dataDir, 'part-a'),
    profiles: makeProfiles(false),
    providers: [provider],
    resolveCredential: () => 'k',
    resolveSpawn: ctx => {
      seenSpawnContexts.push(ctx);
      return {};
    },
    protocol: protocolA,
  });
  t.after(() => srvA.close());

  const sA = await srvA.createSession({ sessionId: 's-a', profileId: 'root' });
  const mainA = sA.conversations.foreground();
  const w1 = await sA.conversations.create({ conversationId: 'w1', parentId: 'main', profileId: 'worker' });
  const w2 = await sA.conversations.create({
    conversationId: 'w2',
    parentId: 'main',
    profileId: 'worker',
    effort: 'high',
  });
  assert.equal(Object.hasOwn(w1.record().activeBinding, 'effort'), false);
  assert.equal(w2.record().activeBinding.effort, 'high');

  // Hot-update profiles to add `defaultEffort: 'high'` (valid for default model `prov/m1`, NOT supported by `prov/m2`)
  await srvA.updateSurface({ profiles: makeProfiles(true) });

  const bindingEventsA: ConversationBindingWatchEvent[] = [];
  const snapshotsA: Array<Extract<WatchEvent, { type: 'snapshot' | 'activity' }>> = [];
  const wsAbortA = new AbortController();
  const wsA = sA.watch({ signal: wsAbortA.signal });
  const pumpA = (async () => {
    for await (const ev of wsA) {
      if (ev.type === 'snapshot') snapshotsA.push(ev);
      if (ev.type === 'conversation_binding') bindingEventsA.push(ev);
    }
  })();

  // Trigger `conversation_configure({ targetId: 'w1', model: 'prov/m2' })` + `conversation_observe(['w1'])`
  await mainA.submit('cfg-and-observe-w1');
  await sA.whenIdle();

  const cfgReceipt = mainA.rawMessages().find(m => m.role === 'tool' && m.name === 'conversation_configure')!;
  assert.equal(cfgReceipt.isError, false);
  assert.deepEqual(JSON.parse(cfgReceipt.content), {
    conversationId: 'w1',
    lifecycle: 'idle',
    applied: 'immediate',
    model: 'prov/m2',
  });

  const obsReceipt = mainA.rawMessages().find(m => m.role === 'tool' && m.name === 'conversation_observe')!;
  assert.equal(obsReceipt.isError, false);
  const obsW1 = (JSON.parse(obsReceipt.content) as { conversations: Array<Record<string, unknown>> }).conversations[0]!;
  assert.equal(obsW1.model, 'prov/m2');
  assert.equal('effort' in obsW1, false, 'conversation_observe MUST NOT leak hot-updated defaultEffort onto m2');

  // Have `w1` run a turn and spawn a child to check outbound `payload.effort` and `SpawnResolveContext.parentEffort`
  await w1.submit('w1-spawn-leaf');
  await sA.whenIdle();
  assert.deepEqual(seenEffortsByTag.get('w1-spawn-leaf'), [undefined]);
  const w1SpawnCtx = seenSpawnContexts.find(c => c.parentConversationId === 'w1')!;
  assert.equal(w1SpawnCtx.parentModel, 'prov/m2');
  assert.equal(w1SpawnCtx.parentEffort, null, 'SpawnResolveContext.parentEffort MUST be null (never leaked high)');

  // Check `activity()` / fresh `snapshot` and `conversation_binding` watch event
  const actW1 = sA.activity('w1').conversations[0]!;
  assert.equal(actW1.model, 'prov/m2');
  assert.equal(actW1.effort, undefined);

  // Switch `w2` (which had explicit `effort: 'high'`) to `prov/m2` without specifying `effort` -> MUST write explicit `effort: null`
  const w2After = await w2.configure({ model: 'prov/m2' });
  assert.equal(w2After.applied, 'immediate');
  assert.equal(w2After.model, 'prov/m2');
  assert.equal('effort' in w2After, false);
  assert.equal(w2After.conversation.activeBinding.model, 'prov/m2');
  assert.equal(w2After.conversation.activeBinding.effort, null, 'switching away from unsupported effort MUST explicitly write null');

  wsAbortA.abort();
  await pumpA;

  assert.equal(snapshotsA[0]!.conversations.find(c => c.conversationId === 'w1')?.effort, undefined);
  const w1BindEv = bindingEventsA.find(e => e.conversationId === 'w1')!;
  assert.equal(w1BindEv.model, 'prov/m2');
  assert.equal(w1BindEv.effort, undefined);
  assert.deepEqual(w1BindEv.changedFields, ['model']);

  const w2BindEv = bindingEventsA.find(e => e.conversationId === 'w2')!;
  assert.equal(w2BindEv.model, 'prov/m2');
  assert.equal(w2BindEv.effort, undefined);
  assert.deepEqual(w2BindEv.changedFields, ['effort', 'model']);

  // ---- Part (b): Legacy v0.17.0 `{ model: 'prov/m2' }` (omitted `effort`) reopened under `defaultEffort: 'high'` ----
  const legacyDir = join(dataDir, 'part-b');
  const srvB1 = await createAgentServer({
    dataDir: legacyDir,
    profiles: makeProfiles(false),
    providers: [provider],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  const sB1 = await srvB1.createSession({ sessionId: 's-legacy', profileId: 'root' });
  const wLegacy1 = await sB1.conversations.create({
    conversationId: 'wLegacy',
    parentId: 'main',
    profileId: 'worker',
    model: 'prov/m2',
  });
  // Exact v0.17.0 on-disk shape: `{ model: 'prov/m2' }` with `effort` key omitted!
  assert.equal(wLegacy1.record().activeBinding.model, 'prov/m2');
  assert.equal(Object.hasOwn(wLegacy1.record().activeBinding, 'effort'), false);
  await srvB1.close();

  // Reopen with a server whose `worker` profile now defines `defaultEffort: 'high'`
  const legacySpawnContexts: SpawnResolveContext[] = [];
  const legacyPayloadEfforts: Array<string | undefined> = [];
  const protocolB2 = new MockProtocol(req => {
    const sys = req.payload.messages[0]!.content;
    const last = req.payload.messages.at(-1)!;
    if (sys.includes('Root node.') && last.role === 'user' && last.content === 'check-legacy') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'lo1', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['wLegacy'] }) },
          { id: 'lc1', name: 'conversation_configure', arguments: JSON.stringify({ targetId: 'wLegacy', model: 'prov/m2' }) },
        ],
      };
    }
    if (sys.includes('Worker node.') && last.role === 'user' && last.content === 'legacy-spawn') {
      legacyPayloadEfforts.push(req.payload.effort);
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'ls1', name: 'conversation_spawn', arguments: JSON.stringify({ profileId: 'leaf', prompt: 'hi' }) },
        ],
      };
    }
    return { text: 'ok', stop: 'stop' };
  });

  const srvB2 = await createAgentServer({
    dataDir: legacyDir,
    profiles: makeProfiles(true),
    providers: [provider],
    resolveCredential: () => 'k',
    resolveSpawn: ctx => {
      legacySpawnContexts.push(ctx);
      return {};
    },
    protocol: protocolB2,
  });
  t.after(() => srvB2.close());

  const sB2 = await srvB2.openSession('s-legacy');
  const mainB2 = sB2.conversations.foreground();
  const wLegacy2 = sB2.conversations.get('wLegacy')!;

  const legacyBindings: ConversationBindingWatchEvent[] = [];
  const legacySnapshots: Array<Extract<WatchEvent, { type: 'snapshot' | 'activity' }>> = [];
  const wsAbortB2 = new AbortController();
  const wsB2 = sB2.watch({ signal: wsAbortB2.signal });
  const pumpB2 = (async () => {
    for await (const ev of wsB2) {
      if (ev.type === 'snapshot') legacySnapshots.push(ev);
      if (ev.type === 'conversation_binding') legacyBindings.push(ev);
    }
  })();

  await mainB2.submit('check-legacy');
  await sB2.whenIdle();

  const legacyObs = mainB2.rawMessages().find(m => m.role === 'tool' && m.name === 'conversation_observe')!;
  const legacyObsItem = (JSON.parse(legacyObs.content) as { conversations: Array<Record<string, unknown>> }).conversations[0]!;
  assert.equal(legacyObsItem.model, 'prov/m2');
  assert.equal('effort' in legacyObsItem, false, 'legacy omitted-effort observe MUST NOT leak defaultEffort');

  const legacyCfg = mainB2.rawMessages().find(m => m.role === 'tool' && m.name === 'conversation_configure')!;
  assert.equal(legacyCfg.isError, false);
  assert.deepEqual(JSON.parse(legacyCfg.content), {
    conversationId: 'wLegacy',
    lifecycle: 'idle',
    applied: 'immediate',
    model: 'prov/m2',
  });

  // Trigger a binding change on `maxOutputTokens` to verify `conversation_binding` does not leak `effort: 'high'`
  await wLegacy2.configure({ maxOutputTokens: 1024 });

  // Run a turn + spawn from `wLegacy2`
  await wLegacy2.submit('legacy-spawn');
  await sB2.whenIdle();

  wsAbortB2.abort();
  await pumpB2;

  assert.equal(legacySnapshots[0]!.conversations.find(c => c.conversationId === 'wLegacy')?.effort, undefined);
  assert.equal(sB2.activity('wLegacy').conversations[0]!.effort, undefined);
  assert.deepEqual(legacyPayloadEfforts, [undefined]);
  const legacySpawnCtx = legacySpawnContexts.find(c => c.parentConversationId === 'wLegacy')!;
  assert.equal(legacySpawnCtx.parentModel, 'prov/m2');
  assert.equal(legacySpawnCtx.parentEffort, null);

  const legacyBindEv = legacyBindings.find(e => e.conversationId === 'wLegacy')!;
  assert.equal(legacyBindEv.model, 'prov/m2');
  assert.equal(legacyBindEv.effort, undefined);
  assert.equal(legacyBindEv.maxOutputTokens, 1024);
  assert.deepEqual(legacyBindEv.changedFields, ['maxOutputTokens']);
});
