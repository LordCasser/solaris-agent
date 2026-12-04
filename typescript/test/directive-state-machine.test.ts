/** Layer 2: Orthogonal Directive = Control × BehaviorSet, Stage 1/2 atomicity, interrupt vs cancel, and Paused persistence. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { defineTool, ServiceError } from '../src/index.js';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

const toolA = defineTool({
  name: 'tool_a',
  description: 'Tool A.',
  parameters: { type: 'object', properties: {} },
  execute: () => ({ a: 1 }),
});

const toolB = defineTool({
  name: 'tool_b',
  description: 'Tool B.',
  parameters: { type: 'object', properties: {} },
  execute: () => ({ b: 2 }),
});

test('Stage 1 rejects duplicate behavior slots; Stage 2 joint preflight fails atomically with zero side effects', async t => {
  const dataDir = tempDataDir(t, 'solaris-l2-dir-preflight-');
  const protocol = new MockProtocol([{ text: 'ok', stop: 'stop' }]);
  const profile = makeProfile({
    id: 'dir-p',
    tools: ['tool_a', 'tool_b'],
    instructionPresets: { concise: 'Be very concise.' },
    models: { default: 'prov/fast', allowed: ['prov/fast', 'prov/smart'], defaultEffort: 'low' },
    humanInteraction: { allowAskUser: false },
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [profile],
    registeredTools: [toolA, toolB],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'dir-p' });
  const main = session.conversations.get('main')!;
  const beforeBinding = main.record().activeBinding;

  // Stage 1: duplicate slot -> conflicting-behaviors
  await assert.rejects(
    main.directive('followUp', [
      { type: 'model', model: 'prov/fast' },
      { type: 'model', model: 'prov/smart' },
      { type: 'message', content: 'hi' },
    ]),
    (e: unknown) => e instanceof ServiceError && e.code === 'conflicting-behaviors',
  );

  // Stage 2: prov/fast only supports ['low', 'medium'], NOT 'high' -> effort-not-allowed
  await assert.rejects(
    main.directive('followUp', [
      { type: 'model', model: 'prov/fast' },
      { type: 'effort', effort: 'high' },
      { type: 'message', content: 'hi' },
    ]),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'effort-not-allowed'
      && Array.isArray((e.details as { supportedEfforts?: unknown } | undefined)?.supportedEfforts),
  );

  // Stage 2: prov/tiny not in profile.models.allowed -> model-not-allowed
  await assert.rejects(
    main.directive('followUp', [
      { type: 'model', model: 'prov/tiny' },
      { type: 'message', content: 'hi' },
    ]),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'model-not-allowed'
      && Array.isArray((e.details as { allowedModels?: unknown } | undefined)?.allowedModels),
  );

  // Stage 2: allowAskUser: true forbidden by profile -> 400 invalid-directive
  await assert.rejects(
    main.directive('followUp', [
      { type: 'allowAskUser', allowAskUser: true },
      { type: 'message', content: 'hi' },
    ]),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-directive' && e.status === 400,
  );

  // Stage 2: unknown preset -> invalid-instruction-preset
  await assert.rejects(
    main.directive('followUp', [
      { type: 'instructions', preset: 'nonexistent' },
      { type: 'message', content: 'hi' },
    ]),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-instruction-preset',
  );

  // Stage 2: maxOutputTokens above model cap -> invalid-sampling
  await assert.rejects(
    main.directive('followUp', [
      { type: 'maxOutputTokens', maxOutputTokens: 999999 },
      { type: 'message', content: 'hi' },
    ]),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'invalid-sampling'
      && (e.details as { maxOutputTokens?: number; limit?: number } | undefined)?.maxOutputTokens === 999999,
  );

  // Verify ZERO side effects: binding unchanged, zero messages, zero model calls
  assert.deepEqual(main.record().activeBinding, beforeBinding);
  assert.equal(main.messages().items.length, 0);
  assert.equal(protocol.calls, 0);

  // Valid compound Directive (model + effort + tools narrowing + preset + message) succeeds atomically!
  const res = await main.directive(
    'followUp',
    [
      { type: 'effort', effort: 'high' },
      { type: 'model', model: 'prov/smart' },
      { type: 'tools', tools: ['tool_a'] },
      { type: 'instructions', preset: 'concise' },
      { type: 'message', content: 'hello compound' },
    ],
    { requestId: 'req-compound-1' },
  );
  assert.equal(res.accepted, true);
  assert.equal(res.binding.model, 'prov/smart');
  assert.equal(res.binding.effort, 'high');
  assert.deepEqual(res.binding.tools, ['tool_a']);
  await main.whenIdle();

  assert.equal(protocol.calls, 1);
  assert.equal(protocol.requests[0]!.payload.model, 'smart');
  assert.equal(protocol.requests[0]!.payload.effort, 'high');
  assert.ok(protocol.requests[0]!.payload.messages[0]!.content.includes('Be very concise.'));

  // Idempotent replay with identical requestId triggers zero additional calls
  const replayed = await main.directive(
    'followUp',
    [
      { type: 'message', content: 'hello compound' },
      { type: 'model', model: 'prov/smart' },
      { type: 'effort', effort: 'high' },
      { type: 'tools', tools: ['tool_a'] },
      { type: 'instructions', preset: 'concise' },
    ],
    { requestId: 'req-compound-1' },
  );
  assert.equal(replayed.replayed, true);
  assert.equal(protocol.calls, 1);

  // Conflicting payload under same requestId -> request-id-conflict
  await assert.rejects(
    main.directive('followUp', [{ type: 'message', content: 'different' }], { requestId: 'req-compound-1' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'request-id-conflict',
  );

  // Stale branchId -> stale-branch
  await assert.rejects(
    main.directive('followUp', [{ type: 'message', content: 'stale' }], { branchId: 'wrong-branch' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'stale-branch',
  );

  await session.close();
});

test('interrupt([]) aborts only target stream (not sibling conversations), parks in Paused(user_interrupt) across recover()', async t => {
  const dataDir = tempDataDir(t, 'solaris-l2-interrupt-');
  const mainStarted = Promise.withResolvers<void>();
  const mainGate = Promise.withResolvers<void>();
  const childStarted = Promise.withResolvers<void>();
  const childGate = Promise.withResolvers<void>();
  let mainAborted = false;
  let childAborted = false;

  const protocol = new MockProtocol(async (request, signal) => {
    const sys = request.payload.messages[0]!.content;
    if (sys.includes('CHILD_WORKER')) {
      childStarted.resolve();
      signal.addEventListener('abort', () => { childAborted = true; }, { once: true });
      return { text: 'child survived', stop: 'stop', gate: childGate.promise };
    }
    const last = request.payload.messages.at(-1)!.content;
    if (last === 'initial main') {
      mainStarted.resolve();
      signal.addEventListener('abort', () => { mainAborted = true; }, { once: true });
      return { text: 'should be aborted', stop: 'stop', gate: mainGate.promise };
    }
    return { text: `after-pause:${last}`, stop: 'stop' };
  });

  const mainProfile = makeProfile({
    id: 'main',
    instructions: 'MAIN_COORDINATOR',
    delegation: { allowedProfiles: ['child'], maxDepth: 2, maxActiveChildren: 2 },
  });
  const childProfile = makeProfile({ id: 'child', instructions: 'CHILD_WORKER', retention: 'persistent' });

  const server = await makeTestServer(dataDir, protocol, { profiles: [mainProfile, childProfile] });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'int-1', profileId: 'main' });
  const main = session.conversations.get('main')!;
  const child = await session.conversations.create({ conversationId: 'c1', parentId: 'main', profileId: 'child' });

  await main.followUp('initial main');
  await child.followUp('child task');
  await Promise.all([mainStarted.promise, childStarted.promise]);

  // Interrupt main with empty behaviors -> parks main in Paused(user_interrupt), leaves child untouched!
  await main.interrupt([]);
  await main.whenIdle();

  assert.equal(mainAborted, true);
  assert.equal(childAborted, false);
  assert.equal(main.record().lifecycle, 'paused');
  assert.equal(main.record().pauseReason, 'user_interrupt');

  // Let child complete normally
  childGate.resolve();
  await child.whenIdle();
  assert.equal(child.turns()[0]!.status, 'completed');

  // Cold reopen + recover() MUST preserve main's Paused(user_interrupt)
  await session.close();
  const reopened = await server.openSession('int-1');
  await reopened.recover();
  const reopenedMain = reopened.conversations.get('main')!;
  assert.equal(reopenedMain.record().lifecycle, 'paused');
  assert.equal(reopenedMain.record().pauseReason, 'user_interrupt');

  // Follow-up wakes paused main cleanly
  await reopenedMain.followUp('continue now');
  await reopenedMain.whenIdle();
  assert.equal(reopenedMain.record().lifecycle, 'idle');
  assert.ok(reopenedMain.messages().items.some(m => m.role === 'assistant' && m.content === 'after-pause:continue now'));
  await reopened.close();
});
