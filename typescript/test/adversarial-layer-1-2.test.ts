/** Adversarial regression suite for Layers 1–2 covering every Carbon review P0/P1 & Section 3 gap. */
import assert from 'node:assert/strict';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import {
  createAgentServer,
  defineProfile,
  defineTool,
  ServiceError,
  type ModelEvent,
  type ModelRequest,
  type Provider,
  type ProviderProtocol,
} from '../src/index.js';
import { DEFAULT_PROVIDER, MockProtocol, tempDataDir } from './fakes.js';

function commitSeqsOf(journalPath: string, predicate: (id: string) => boolean): number[] {
  const lines = readFileSync(journalPath, 'utf8').trim().split('\n').filter(Boolean);
  const out: number[] = [];
  for (const line of lines) {
    const row = JSON.parse(line) as { seq?: number; changes?: Array<{ id: string }> };
    if (typeof row.seq !== 'number' || !Array.isArray(row.changes)) continue;
    if (row.changes.some(c => predicate(c.id))) out.push(row.seq);
  }
  return out;
}

test('P0-1: child birthTools is strictly intersected with parent.birthTools on both spawn and host create', async t => {
  const dataDir = tempDataDir(t, 'solaris-p0-1-');
  const toolA = defineTool({ name: 'tool_a', description: 'A', parameters: { type: 'object', properties: {} }, execute: () => 'a' });
  const toolB = defineTool({ name: 'tool_b', description: 'B', parameters: { type: 'object', properties: {} }, execute: () => 'b' });

  const parentProfile = defineProfile({
    id: 'parent',
    instructions: 'Parent',
    models: { default: 'prov/fast' },
    tools: ['tool_a', 'tool_b'],
    delegation: { allowedProfiles: ['child'], maxDepth: 3, maxActiveChildren: 4 },
  });
  const childProfile = defineProfile({
    id: 'child',
    instructions: 'Child',
    models: { default: 'prov/fast' },
    tools: ['tool_a', 'tool_b'],
    delegation: { allowedProfiles: ['child'], maxDepth: 2, maxActiveChildren: 4 },
  });

  const protocol = new MockProtocol(req => {
    const hasToolReceipt = req.payload.messages.some(m => m.role === 'tool');
    if (!hasToolReceipt && req.payload.messages.some(m => m.role === 'user' && m.content === 'spawn-grandchild')) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'sp1', name: 'conversation_spawn', arguments: JSON.stringify({ profileId: 'child', prompt: 'hi', conversationId: 'gc-spawn' }) }],
      };
    }
    return { text: 'done', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [parentProfile, childProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [toolA, toolB],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'parent' });
  // Narrow intermediate child to ONLY ['tool_a']
  const mid = await session.conversations.create({
    conversationId: 'mid',
    parentId: 'main',
    profileId: 'child',
    tools: ['tool_a'],
  });
  assert.deepEqual(mid.record().toolPool, { mode: 'locked', tools: ['tool_a'] });

  // Host create under narrowed `mid` requesting wider profile `child` (`['tool_a', 'tool_b']`) MUST intersect to `['tool_a']`!
  const gcHost = await session.conversations.create({
    conversationId: 'gc-host',
    parentId: 'mid',
    profileId: 'child',
  });
  assert.deepEqual(gcHost.record().toolPool, { mode: 'locked', tools: ['tool_a'] });

  // Delegation spawn from narrowed `mid` MUST ALSO intersect to `['tool_a']`!
  await mid.followUp('spawn-grandchild');
  await session.whenIdle();
  assert.deepEqual(session.conversations.get('gc-spawn')?.record().toolPool, { mode: 'locked', tools: ['tool_a'] });

  // Explicitly requesting a tool outside parent's toolPool MUST throw 400!
  await assert.rejects(
    session.conversations.create({ parentId: 'mid', profileId: 'child', tools: ['tool_b'] }),
    (e: unknown) => e instanceof ServiceError && e.status === 400,
  );
  await session.close();
});

test('P0-2: idle persistent children occupy maxActiveChildren on both delegation and host create until closed', async t => {
  const dataDir = tempDataDir(t, 'solaris-p0-2-');
  const root = defineProfile({
    id: 'root',
    instructions: 'Root',
    models: { default: 'prov/fast' },
    delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxActiveChildren: 1 },
  });
  const worker = defineProfile({
    id: 'worker',
    instructions: 'Worker',
    models: { default: 'prov/fast' },
    retention: 'persistent',
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [root, worker],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([{ text: 'w1-done', stop: 'stop' }]),
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'root' });
  const c1 = await session.conversations.create({ conversationId: 'w1', parentId: 'main', profileId: 'worker' });
  await c1.followUp('do work');
  await c1.whenIdle();
  assert.equal(c1.record().lifecycle, 'idle');

  // Even though w1 is 'idle', it is NOT 'closed', so it still occupies maxActiveChildren=1!
  await assert.rejects(
    session.conversations.create({ conversationId: 'w2', parentId: 'main', profileId: 'worker' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'max-active-children' && e.status === 409,
  );

  // Explicitly closing w1 frees the slot!
  await c1.cancel({ closeConversation: true });
  assert.equal(c1.record().lifecycle, 'closed');
  const c2 = await session.conversations.create({ conversationId: 'w2', parentId: 'main', profileId: 'worker' });
  assert.equal(c2.record().lifecycle, 'idle');
  await session.close();
});

test('P0-3: strict completion mode uses synthetic reminder exchange with ZERO fake role: user messages', async t => {
  const dataDir = tempDataDir(t, 'solaris-p0-3-');
  const seenRequests: ModelRequest[] = [];
  let step = 0;
  const protocol = new MockProtocol(req => {
    seenRequests.push(req);
    step += 1;
    if (step === 1) {
      return { text: 'plain text without submit_turn_output', stop: 'stop' };
    }
    return {
      text: '',
      stop: 'tools',
      toolCalls: [{ id: 'sub1', name: 'submit_turn_output', arguments: JSON.stringify({ answer: 'structured-ok' }) }],
    };
  });

  const profile = defineProfile({
    id: 'strict',
    instructions: 'Strict agent.',
    models: { default: 'prov/fast' },
    completion: {
      mode: 'strict',
      outputSchema: {
        type: 'object',
        properties: { answer: { type: 'string' } },
        required: ['answer'],
      },
    },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'strict' });
  await session.submit('produce structured answer');
  await session.whenIdle();

  const lastTurn = session.turns('main').at(-1);
  assert.equal(lastTurn?.status, 'completed');
  if (lastTurn?.status === 'completed') {
    assert.deepEqual(lastTurn.output, { answer: 'structured-ok' });
  }

  // Only the ONE genuine user prompt may have role === 'user' on disk AND on wire!
  const rawUserMsgs = session.conversations.foreground().rawMessages().filter(m => m.role === 'user');
  assert.equal(rawUserMsgs.length, 1);
  assert.equal(rawUserMsgs[0]!.content, 'produce structured answer');

  const secondReqUserMsgs = seenRequests[1]!.payload.messages.filter(m => m.role === 'user');
  assert.equal(secondReqUserMsgs.length, 1);
  assert.ok(
    seenRequests[1]!.payload.messages.some(
      m => m.role === 'event' && m.event === 'strict_mode_nudge' && m.content.includes('submit_turn_output'),
    ),
  );
  await session.close();
});

test('P0-4: stop: length response persists cleanly and survives cold openSession() reopen', async t => {
  const dataDir = tempDataDir(t, 'solaris-p0-4-');
  const profile = defineProfile({
    id: 'main',
    instructions: 'Test.',
    models: { default: 'prov/fast' },
  });

  const server1 = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([{ text: 'truncated-output-due-to-max-tokens', stop: 'length' }]),
  });
  const s1 = await server1.createSession({ sessionId: 'len-1', profileId: 'main' });
  await s1.submit('write essay');
  await s1.whenIdle();
  const lastTurn = s1.turns('main').at(-1);
  assert.equal(lastTurn?.status, 'completed');
  if (lastTurn?.status === 'completed') {
    assert.equal(lastTurn.output, 'truncated-output-due-to-max-tokens');
  }
  const respRef = s1.conversations.foreground().rawMessages().find(m => m.role === 'assistant')?.responseRef;
  assert.ok(respRef !== undefined);
  await server1.close();

  // Cold reopen verifies journal integrity and response projection!
  const server2 = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => server2.close());
  const s2 = await server2.openSession('len-1');
  const view = s2.response(respRef);
  assert.equal(view.stop, 'length');
  assert.equal(view.text, 'truncated-output-due-to-max-tokens');
  await s2.close();
});

test('P1-1: reparent monotonically preserves remainingDepth=0 under a shallower parent', async t => {
  const dataDir = tempDataDir(t, 'solaris-p1-1-');
  const root = defineProfile({
    id: 'root',
    instructions: 'Root',
    models: { default: 'prov/fast' },
    delegation: { allowedProfiles: ['node'], maxDepth: 5, maxActiveChildren: 8 },
  });
  const node = defineProfile({
    id: 'node',
    instructions: 'Node',
    models: { default: 'prov/fast' },
    delegation: { allowedProfiles: ['node'], maxDepth: 3, maxActiveChildren: 8 },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [root, node],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'root' });
  const a = await session.conversations.create({ conversationId: 'a', parentId: 'main', profileId: 'node' });
  const x = await session.conversations.create({
    conversationId: 'x',
    parentId: a.id,
    profileId: 'node',
    remainingDepth: 0,
  });
  assert.equal(x.record().remainingDepth, 0);

  // Reparent x under shallower root (`main` has remainingDepth=5) -> MUST NOT widen x.remainingDepth!
  await session.conversations.reparent('x', 'main');
  assert.equal(session.conversations.get('x')?.record().parentId, 'main');
  assert.equal(session.conversations.get('x')?.record().remainingDepth, 0);

  // Attempting to create child under x MUST STILL fail with max-depth-exceeded!
  await assert.rejects(
    session.conversations.create({ parentId: 'x', profileId: 'node' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'max-depth-exceeded',
  );
  await session.close();
});

test('P1-2: per-session implementationHash ignores unrelated profiles, catches tool parameter drift, enforces rebind CAS, and deleteSession cleans disk', async t => {
  const dataDir = tempDataDir(t, 'solaris-p1-2-');
  const toolV1 = defineTool({
    name: 'calc',
    description: 'Calc',
    parameters: { type: 'object', properties: { x: { type: 'number' } }, required: ['x'] },
    execute: () => 42,
  });
  const toolV2 = defineTool({
    name: 'calc',
    description: 'Calc',
    parameters: { type: 'object', properties: { x: { type: 'string' } }, required: ['x'] },
    execute: () => 42,
  });
  const mainProfile = defineProfile({
    id: 'main',
    instructions: 'Main',
    models: { default: 'prov/fast' },
    tools: ['calc'],
  });
  const unrelatedProfile = defineProfile({
    id: 'unrelated',
    instructions: 'Other',
    models: { default: 'prov/smart' },
  });

  const s1Server = await createAgentServer({
    dataDir,
    profiles: [mainProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [toolV1],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([{ text: 'ok-1', stop: 'stop' }]),
  });
  const s1 = await s1Server.createSession({ sessionId: 'impl-sess', profileId: 'main' });
  await s1.submit('hello');
  await s1.whenIdle();
  await s1Server.close();

  // Adding an UNRELATED global profile MUST keep existing session compatible === true!
  const s2Server = await createAgentServer({
    dataDir,
    profiles: [mainProfile, unrelatedProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [toolV1],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  const s2 = await s2Server.openSession('impl-sess');
  assert.equal(s2.view().implementation?.compatible, true);
  await s2Server.close();

  // Modifying bound tool's `parameters` JSON schema MUST trigger compatible === false and block directive()!
  const s3Server = await createAgentServer({
    dataDir,
    profiles: [mainProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [toolV2],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([{ text: 'after-rebind', stop: 'stop' }]),
  });
  t.after(() => s3Server.close());

  const s3 = await s3Server.openSession('impl-sess');
  const impl = s3.view().implementation!;
  assert.equal(impl.compatible, false);

  await assert.rejects(
    s3.submit('blocked while drifted'),
    (e: unknown) => e instanceof ServiceError && e.code === 'implementation-incompatible' && e.status === 409,
  );

  // Stale CAS options fail
  await assert.rejects(
    s3.rebind({ expectedCommitSeq: 999999 }),
    (e: unknown) => e instanceof ServiceError && e.code === 'stale-branch' && e.status === 409,
  );
  await assert.rejects(
    s3.rebind({ expectedHash: 'wrong-hash' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'implementation-mismatch' && e.status === 409,
  );

  // Valid CAS rebind unlocks execution
  const rebound = await s3.rebind({ expectedCommitSeq: getSessionJournalForInternal(s3).seq, expectedHash: impl.availableHash });
  assert.equal(rebound.compatible, true);
  await s3.submit('now allowed');
  await s3.whenIdle();
  assert.equal(s3.turns('main').at(-1)?.status, 'completed');

  // deleteSession removes journal, artifacts, index, skills files
  const jsonlPath = join(dataDir, 'sessions', 'impl-sess', 'journal.jsonl');
  assert.equal(existsSync(jsonlPath), true);
  await s3Server.deleteSession('impl-sess');
  assert.equal(existsSync(jsonlPath), false);
  assert.equal(s3Server.listSessions().includes('impl-sess'), false);
});

test('P1-3: listSafePoints() pagination + rewind() expectedHead CAS & operationId idempotency', async t => {
  const dataDir = tempDataDir(t, 'solaris-p1-3-');
  const profile = defineProfile({ id: 'main', instructions: 'Main', models: { default: 'prov/fast' } });
  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([
      { text: 'turn-1', stop: 'stop' },
      { text: 'turn-2', stop: 'stop' },
    ]),
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  await session.submit('first');
  await session.whenIdle();
  await session.submit('second');
  await session.whenIdle();

  const page1 = session.listSafePoints({ limit: 2, cursor: 0 });
  assert.equal(page1.items.length, 2);
  assert.ok(page1.branch !== null);
  assert.ok(page1.untilCommit > 0);
  assert.equal(page1.nextCursor, 2);

  const page2 = session.listSafePoints({ limit: 2, cursor: page1.nextCursor });
  assert.ok(page2.items.length >= 1);

  const targetPoint = page1.items[1]!.pointId;
  const currentHead = session.view().branch!;

  // Stale expectedHead -> 409 stale-branch
  await assert.rejects(
    session.rewind({ pointId: targetPoint, expectedHead: { branchId: currentHead.branchId, head: 'stale-head' } }),
    (e: unknown) => e instanceof ServiceError && e.code === 'stale-branch' && e.status === 409,
  );

  // Valid expectedHead + operationId succeeds
  const rw1 = await session.rewind({ pointId: targetPoint, operationId: 'rw-op-1', expectedHead: currentHead });
  assert.notEqual(rw1.branchId, currentHead.branchId);
  assert.equal(rw1.replayed, undefined);

  // Replaying same operationId returns exact original result even though head moved!
  const rw2 = await session.rewind({ pointId: targetPoint, operationId: 'rw-op-1', expectedHead: currentHead });
  assert.equal(rw2.replayed, true);
  assert.equal(rw2.branchId, rw1.branchId);
  assert.equal(rw2.head, rw1.head);

  // Conflicting pointId with same operationId -> 409 request-id-conflict
  await assert.rejects(
    session.rewind({ pointId: page1.items[0]!.pointId, operationId: 'rw-op-1' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'request-id-conflict' && e.status === 409,
  );
  await session.close();
});

test('P1-4 & P1-5: Paused(quota_paused) preserves Tier 1 counters on resume, turnDurationMs works in default & approvalPolicy:never modes, streamIdleTimeoutMs fires, and usage().byConversation + turnId work', async t => {
  const dataDir = tempDataDir(t, 'solaris-p1-4-');
  let callNum = 0;
  const ping = defineTool({
    name: 'ping',
    description: 'Ping',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ ok: true }),
  });

  // 1) Paused(quota_paused) -> updateLimits -> resume() MUST NOT reset maxTurnModelCalls!
  const quotaProtocol = new MockProtocol(() => {
    callNum += 1;
    return {
      text: '',
      stop: 'tools',
      toolCalls: [{ id: `p${callNum}`, name: 'ping', arguments: '{}' }],
      usage: { input: 60, output: 40 },
    };
  });
  const quotaProfile = defineProfile({
    id: 'quota',
    instructions: 'Quota test',
    models: { default: 'prov/fast' },
    tools: ['ping'],
    limits: { maxTurnModelCalls: 2, maxSessionTokens: 90 },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [quotaProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [ping],
    resolveCredential: () => 'k',
    protocol: quotaProtocol,
  });
  t.after(() => server.close());

  const s = await server.createSession({ profileId: 'quota' });
  await s.submit('run loop');
  await s.whenIdle();
  // Step 1 consumed 100 tokens (> 90 watermark) -> paused at BoundaryCommit after 1 model call!
  assert.equal(s.conversations.foreground().record().lifecycle, 'paused');
  assert.equal(s.conversations.foreground().record().pauseReason, 'quota_paused');
  assert.equal(callNum, 1);

  // Raise session watermark and resume: Tier 1 counter MUST stay at 1 so only 1 more model call is allowed (total 2 -> hits maxTurnModelCalls on 3rd attempt)!
  await s.updateLimits({ maxSessionTokens: 10_000 });
  await s.resume();
  await s.whenIdle();
  assert.equal(callNum, 2, 'resuming from Paused(quota_paused) MUST preserve Tier 1 model call count!');
  const failedTurn = s.turns('main').at(-1);
  assert.equal(failedTurn?.status, 'failed');
  if (failedTurn?.status === 'failed') {
    assert.equal(failedTurn.code, 'turn-model-limit');
  }

  // P1-5: UsageView byConversation + turnId filter!
  const usageAll = s.usage();
  assert.equal(usageAll.byConversation.length, 1);
  assert.equal(usageAll.byConversation[0]!.conversationId, 'main');
  assert.equal(usageAll.byConversation[0]!.usage.tokens.total, usageAll.totals.tokens.total);
  const byTurn = s.usage({ turnId: failedTurn!.turnId });
  assert.equal(byTurn.totals.tokens.total, usageAll.totals.tokens.total);
  assert.equal(s.usage({ turnId: 'non-existent-turn' }).totals.attempts, 0);
  await s.close();

  // 2) Default mode (NO toolScheduling) slow tool MUST hit turnDurationMs!
  const slowTool = defineTool({
    name: 'slow',
    description: 'Slow',
    parameters: { type: 'object', properties: {} },
    approvalPolicy: 'never',
    execute: async (_a, ctx) => {
      await new Promise<void>(resolve => {
        const timer = setTimeout(resolve, 2_000);
        ctx.signal.addEventListener('abort', () => { clearTimeout(timer); resolve(); }, { once: true });
      });
      return 'late';
    },
  });
  const defaultProfile = defineProfile({
    id: 'def',
    instructions: 'Default',
    models: { default: 'prov/fast' },
    tools: ['slow'],
    limits: { turnDurationMs: 120 },
  });
  const schedNeverProfile = defineProfile({
    id: 'sched-never',
    instructions: 'Sched never',
    models: { default: 'prov/fast' },
    tools: ['slow'],
    toolScheduling: { maxConcurrentTools: 2 },
    limits: { turnDurationMs: 120 },
  });

  const server2 = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-p1-4b-'),
    profiles: [defaultProfile, schedNeverProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [slowTool],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([
      { text: '', stop: 'tools', toolCalls: [{ id: 's1', name: 'slow', arguments: '{}' }] },
      { text: '', stop: 'tools', toolCalls: [{ id: 's2', name: 'slow', arguments: '{}' }] },
    ]),
  });
  t.after(() => server2.close());

  const sDef = await server2.createSession({ profileId: 'def' });
  await sDef.submit('run slow default');
  await sDef.whenIdle();
  const tDef = sDef.turns('main').at(-1);
  assert.equal(tDef?.status, 'failed');
  if (tDef?.status === 'failed') assert.equal(tDef.code, 'turn-duration-exceeded');
  await sDef.close();

  // 3) toolScheduling + approvalPolicy: 'never' slow tool MUST ALSO hit turnDurationMs!
  const sSched = await server2.createSession({ profileId: 'sched-never' });
  await sSched.submit('run slow sched');
  await sSched.whenIdle();
  const tSched = sSched.turns('main').at(-1);
  assert.equal(tSched?.status, 'failed');
  if (tSched?.status === 'failed') assert.equal(tSched.code, 'turn-duration-exceeded');
  await sSched.close();

  // 4) streamIdleTimeoutMs aborts stalled model stream!
  const stalledProto: ProviderProtocol = {
    async *stream(_req, signal): AsyncGenerator<ModelEvent> {
      await new Promise<void>(resolve => {
        if (signal.aborted) { resolve(); return; }
        signal.addEventListener('abort', () => resolve(), { once: true });
      });
      throw new Error('stalled');
    },
  };
  const idleProfile = defineProfile({
    id: 'idle-test',
    instructions: 'Idle',
    models: { default: 'prov/fast' },
    limits: { streamIdleTimeoutMs: 80, modelRetry: { maxAttempts: 1 } },
  });
  const server3 = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-p1-4c-'),
    profiles: [idleProfile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: stalledProto,
  });
  t.after(() => server3.close());
  const sIdle = await server3.createSession({ profileId: 'idle-test' });
  await sIdle.submit('stall me');
  await sIdle.whenIdle();
  const tIdle = sIdle.turns('main').at(-1);
  assert.equal(tIdle?.status, 'failed');
  if (tIdle?.status === 'failed') {
    assert.equal(tIdle.code, 'stream-idle-timeout');
    assert.equal(tIdle.retryable, true);
    assert.equal((tIdle.details as Record<string, unknown> | undefined)?.limit, 80);
    assert.equal(typeof (tIdle.details as Record<string, unknown> | undefined)?.elapsedMs, 'number');
  }
  await sIdle.close();
});

test('P0-6: followUp queued during active tool Turn waits until Turn 1 completes before starting Turn 2', async t => {
  const dataDir = tempDataDir(t, 'solaris-p0-6-');
  let releaseTool!: () => void;
  let toolEntered!: () => void;
  const toolEnteredP = new Promise<void>(r => { toolEntered = r; });
  const toolGate = new Promise<void>(r => { releaseTool = r; });

  const blocker = defineTool({
    name: 'block_me',
    description: 'Blocks',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      toolEntered();
      await toolGate;
      return { done: true };
    },
  });

  const seenUserHistoryPerCall: string[][] = [];
  let step = 0;
  const protocol = new MockProtocol(req => {
    step += 1;
    seenUserHistoryPerCall.push(req.payload.messages.filter(m => m.role === 'user').map(m => m.content));
    if (step === 1) {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'b1', name: 'block_me', arguments: '{}' }] };
    }
    if (step === 2) {
      return { text: 'turn-1-finished', stop: 'stop' };
    }
    return { text: 'turn-2-finished', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [defineProfile({ id: 'main', instructions: 'Main', models: { default: 'prov/fast' }, tools: ['block_me'] })],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [blocker],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  await session.submit('turn-1-prompt');
  await toolEnteredP;

  // Enqueue followUp mid-Turn 1!
  await session.directive('followUp', [{ type: 'message', content: 'turn-2-followup' }]);
  releaseTool();
  await session.whenIdle();

  // Step 2 (still Turn 1!) MUST NOT see 'turn-2-followup'!
  assert.deepEqual(seenUserHistoryPerCall[0], ['turn-1-prompt']);
  assert.deepEqual(seenUserHistoryPerCall[1], ['turn-1-prompt']);
  assert.deepEqual(seenUserHistoryPerCall[2], ['turn-1-prompt', 'turn-2-followup']);
  const turns = session.turns('main');
  assert.equal(turns.length, 2);
  assert.equal(turns[0]!.status, 'completed');
  assert.equal(turns[1]!.status, 'completed');
  // P1-R3-1: Turn 1 finished while 'turn-2-followup' was still durably queued, so NO non-quiescent safePoint
  // may be emitted between Turn 1 and Turn 2 (only session-start + final quiescent point after Turn 2!).
  const points = session.safePoints();
  assert.equal(points.length, 2, 'must NOT emit a non-quiescent safePoint while pending-directive is queued');
  // Rewinding to the final safePoint must leave session strictly quiescent (`hasActiveWork() === false`)!
  await session.rewind(points[0]!.pointId);
  assert.equal(session.hasActiveWork(), false);
  await session.close();
});

test('P0-7: attachSchedulingHistory retains prior late tool_scheduling_results across multi-step turns', async t => {
  const dataDir = tempDataDir(t, 'solaris-p0-7-');
  let releaseSlow!: () => void;
  const slowGate = new Promise<void>(r => { releaseSlow = r; });

  const slowA = defineTool({
    name: 'slow_a',
    description: 'Slow A',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      await slowGate;
      return { secret: 'LATE_RESULT_A_999' };
    },
  });
  const fastB = defineTool({
    name: 'fast_b',
    description: 'Fast B',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ b: 'fast-ok' }),
  });

  const requests: ModelRequest[] = [];
  let step = 0;
  const protocol = new MockProtocol(req => {
    requests.push(req);
    step += 1;
    if (step === 1) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'sa1', name: 'slow_a', arguments: '{}' },
          { id: 'fb0', name: 'fast_b', arguments: '{}' },
        ],
      };
    }
    if (step === 2) {
      // fast_b completed while slow_a ACKed running; release slow_a now and invoke fast_b!
      releaseSlow();
      return { text: '', stop: 'tools', toolCalls: [{ id: 'fb1', name: 'fast_b', arguments: '{}' }] };
    }
    if (step === 3) {
      // Step 3 received slow_a's late tool_scheduling_results; invoke one more fast_b so Step 4 checks retention!
      return { text: '', stop: 'tools', toolCalls: [{ id: 'fb2', name: 'fast_b', arguments: '{}' }] };
    }
    return { text: 'all-done', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [defineProfile({
      id: 'main',
      instructions: 'Sched',
      models: { default: 'prov/fast' },
      tools: ['slow_a', 'fast_b'],
      toolScheduling: { maxConcurrentTools: 2 },
    })],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [slowA, fastB],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  await session.submit('go');
  await session.whenIdle();

  // Final request (step 4) MUST still retain 'LATE_RESULT_A_999' from the earlier step's scheduling results!
  const lastReq = requests.at(-1)!;
  const hasLateResult = lastReq.payload.messages.some(m => m.content.includes('LATE_RESULT_A_999'));
  assert.equal(hasLateResult, true, 'subsequent step MUST retain prior late tool_scheduling_results via attachSchedulingHistory');
  await session.close();
});

test('P0-8: concurrent identical directive requestIds single-flight atomically in one commitSeq', async t => {
  const dataDir = tempDataDir(t, 'solaris-p0-8-');
  const server = await createAgentServer({
    dataDir,
    profiles: [defineProfile({ id: 'main', instructions: 'Main', models: { default: 'prov/fast' } })],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([{ text: 'single-reply', stop: 'stop', delayMs: 40 }]),
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'idem-single', profileId: 'main' });
  const [r1, r2] = await Promise.all([
    session.directive('followUp', [{ type: 'message', content: 'same-msg' }], { requestId: 'dup-1' }),
    session.directive('followUp', [{ type: 'message', content: 'same-msg' }], { requestId: 'dup-1' }),
  ]);
  await session.whenIdle();

  assert.equal(r1.turnId, r2.turnId);
  assert.ok(r1.replayed === true || r2.replayed === true);
  assert.equal(session.turns('main').length, 1);

  // Idempotency key and Turn creation MUST share the exact same commitSeq!
  const journalPath = join(dataDir, 'sessions', 'idem-single', 'journal.jsonl');
  const idemSeqs = commitSeqsOf(journalPath, id => id === 'directive:main:dup-1');
  const turnSeqs = commitSeqsOf(journalPath, id => id === `conv:main:turn:${r1.turnId}`);
  assert.equal(idemSeqs[0], turnSeqs[0]);

  // Different payload with same requestId -> 409 request-id-conflict
  await assert.rejects(
    session.directive('followUp', [{ type: 'message', content: 'DIFFERENT' }], { requestId: 'dup-1' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'request-id-conflict' && e.status === 409,
  );
  await session.close();
});

test('P1-6 & P1-7: SuspendedWait phase, config-only steer does NOT wake observe(wait), oversized >1MiB & >64KiB args, empty steer 400, omitted reasoningEfforts, interrupt aborts BlockingCompact, cancel cascadeChildren:false', async t => {
  const dataDir = tempDataDir(t, 'solaris-p1-6-7-');

  // Provider whose model omits `reasoningEfforts` (v0.18.0: omitted reasoningEfforts means `[]`, no effort tiers supported!)
  const openEffortProvider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'fast', contextTokens: 32768, maxOutputTokens: 2048 },
      { id: 'smart', contextTokens: 65536, maxOutputTokens: 4096 },
    ],
  };

  let receivedPayloadBytes = 0;
  const echo = defineTool({
    name: 'echo_big',
    description: 'Echo',
    parameters: { type: 'object', properties: { data: { type: 'string' } }, required: ['data'] },
    execute: args => {
      const rec = args as { data?: string };
      receivedPayloadBytes = String(rec.data ?? '').length;
      return { bytes: receivedPayloadBytes };
    },
  });

  // 1) Empty steer([]) -> 400; omitted reasoningEfforts allows 'high'; oversized >1MiB args returns in-place tool error; >64KiB offloads!
  let step = 0;
  const bigStr = 'X'.repeat(70 * 1024); // >64 KiB (offloaded to artifact)
  const hugeRaw = JSON.stringify({ data: 'Y'.repeat(1_100_000) }); // >1 MiB (rejected in-place!)
  const protocol1 = new MockProtocol(req => {
    step += 1;
    if (step === 1) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'huge1', name: 'echo_big', arguments: hugeRaw },
          { id: 'big1', name: 'echo_big', arguments: JSON.stringify({ data: bigStr }) },
        ],
      };
    }
    const toolMsgs = req.payload.messages.filter(m => m.role === 'tool');
    assert.ok(toolMsgs.some(m => m.content.includes('tool-arguments-too-large')), '>1MiB call must fail in-place');
    assert.ok(toolMsgs.some(m => m.content.includes(String(bigStr.length))), '>64KiB call must execute normally');
    return { text: 'handled-sizes', stop: 'stop' };
  });

  const server1 = await createAgentServer({
    dataDir,
    profiles: [defineProfile({
      id: 'main',
      instructions: 'Main',
      models: { default: 'prov/fast', allowed: ['prov/fast', 'prov/smart'] },
      tools: ['echo_big'],
    })],
    providers: [openEffortProvider],
    registeredTools: [echo],
    resolveCredential: () => 'k',
    protocol: protocol1,
  });
  t.after(() => server1.close());

  const s1 = await server1.createSession({ profileId: 'main' });
  await assert.rejects(
    s1.directive('steer', []),
    (e: unknown) => e instanceof ServiceError && e.status === 400,
  );
  // Model omitting reasoningEfforts treats supported efforts as `[]` -> rejects effort: 'high' with 400 effort-not-allowed!
  await assert.rejects(
    s1.directive('steer', [{ type: 'effort', effort: 'high' }]),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'effort-not-allowed'
      && e.status === 400
      && Array.isArray((e.details as { supportedEfforts?: unknown } | undefined)?.supportedEfforts)
      && ((e.details as { supportedEfforts: unknown[] }).supportedEfforts.length === 0),
  );
  await s1.whenIdle();

  await s1.submit('test sizes');
  await s1.whenIdle();
  assert.equal(receivedPayloadBytes, bigStr.length);
  assert.equal(s1.turns('main').at(-1)?.status, 'completed');
  await s1.close();

  // 2) Config-only steer MUST NOT wake `conversation_observe(wait=true)`, phase === 'SuspendedWait', and cancel({ cascadeChildren: false }) keeps child alive!
  let childEntered!: () => void;
  const childEnteredP = new Promise<void>(r => { childEntered = r; });
  let releaseChild!: () => void;
  const childGate = new Promise<void>(r => { releaseChild = r; });

  const childBlocker = defineTool({
    name: 'wait_child',
    description: 'Child wait',
    parameters: { type: 'object', properties: {} },
    execute: async (_a, ctx) => {
      childEntered();
      await new Promise<void>(resolve => {
        void childGate.then(resolve);
        ctx.signal.addEventListener('abort', () => resolve(), { once: true });
      });
      return 'child-finished';
    },
  });

  let observeReturnedEarly = false;
  const proto2 = new MockProtocol(req => {
    const isChild = req.payload.messages.some(m => m.role === 'user' && m.content === 'run-child-blocker');
    if (isChild) {
      if (req.payload.messages.some(m => m.role === 'tool')) return { text: 'child-done', stop: 'stop' };
      return { text: '', stop: 'tools', toolCalls: [{ id: 'cb1', name: 'wait_child', arguments: '{}' }] };
    }
    const obsMsg = req.payload.messages.find(m => m.role === 'tool' && m.content.includes('"reason"'));
    if (obsMsg !== undefined) {
      if (obsMsg.content.includes('"reason":"boundary"')) observeReturnedEarly = true;
      return { text: 'observed-done', stop: 'stop' };
    }
    return {
      text: '',
      stop: 'tools',
      toolCalls: [{ id: 'obs1', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['c1'], wait: true, timeoutMs: 2_000 }) }],
    };
  });

  const server2 = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-p1-6b-'),
    profiles: [
      defineProfile({
        id: 'parent',
        instructions: 'Parent',
        models: { default: 'prov/fast', allowed: ['prov/fast', 'prov/smart'] },
        tools: ['wait_child'],
        delegation: { allowedProfiles: ['child'], maxDepth: 2, maxActiveChildren: 2, allowCommunication: true },
      }),
      defineProfile({
        id: 'child',
        instructions: 'Child',
        models: { default: 'prov/fast' },
        tools: ['wait_child'],
        retention: 'persistent',
      }),
    ],
    providers: [openEffortProvider],
    registeredTools: [childBlocker],
    resolveCredential: () => 'k',
    protocol: proto2,
  });
  t.after(() => server2.close());

  const s2 = await server2.createSession({ profileId: 'parent' });
  const c1 = await s2.conversations.create({ conversationId: 'c1', parentId: 'main', profileId: 'child' });
  await c1.followUp('run-child-blocker');
  await childEnteredP;

  await s2.submit('observe child');
  // Wait for parent to enter SuspendedWait
  for (let i = 0; i < 40 && s2.conversations.foreground().phase() !== 'SuspendedWait'; i++) {
    await new Promise(r => setTimeout(r, 15));
  }
  assert.equal(s2.conversations.foreground().phase(), 'SuspendedWait');

  // Config-only steer (no message!) MUST NOT prematurely wake observe(wait=true)!
  await s2.directive('steer', [{ type: 'model', model: 'prov/smart' }]);
  await new Promise(r => setTimeout(r, 80));
  assert.equal(s2.conversations.foreground().phase(), 'SuspendedWait', 'config-only steer MUST NOT wake SuspendedWait');

  // cancel with cascadeChildren: false cancels ONLY parent and leaves child running!
  await s2.directive('cancel', [], { cascadeChildren: false });
  assert.equal(observeReturnedEarly, false);
  assert.equal(s2.conversations.foreground().record().lifecycle, 'idle');
  assert.equal(c1.record().lifecycle, 'active', 'cascadeChildren: false MUST leave child active');

  releaseChild();
  await c1.whenIdle();
  assert.equal(c1.record().lifecycle, 'idle');
  await s2.close();

  // 3) interrupt MUST abort slow BlockingCompact within milliseconds and park in Paused(user_interrupt)!
  let compactStarted!: () => void;
  const compactStartedP = new Promise<void>(r => { compactStarted = r; });
  let compactAborted = false;
  const compactProto: ProviderProtocol = {
    async *stream(req, signal): AsyncGenerator<ModelEvent> {
      if (req.payload.responseFormat?.name === 'compaction') {
        compactStarted();
        await new Promise<void>(resolve => {
          if (signal.aborted) { compactAborted = true; resolve(); return; }
          signal.addEventListener('abort', () => { compactAborted = true; resolve(); }, { once: true });
        });
        throw new Error('compaction-aborted');
      }
      yield { type: 'result', text: 'A'.repeat(2000), stop: 'stop', usage: { input: 50, output: 50 } };
    },
  };
  const compactProfile = defineProfile({
    id: 'compact-int',
    instructions: 'Compact interrupt test',
    models: { default: 'prov/tiny' },
    context: {
      compaction: { backgroundTriggerRatio: 0.05, blockingLimitRatio: 0.1 },
    },
  });
  const server3 = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-p1-7-compact-'),
    profiles: [compactProfile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: compactProto,
  });
  t.after(() => server3.close());
  const s3 = await server3.createSession({ profileId: 'compact-int' });
  await s3.submit('seed '.repeat(400));
  await compactStartedP;
  const t0 = Date.now();
  await s3.directive('interrupt', []);
  await s3.whenIdle();
  const elapsed = Date.now() - t0;
  assert.equal(compactAborted, true, 'interrupt MUST abort in-flight BlockingCompact stream');
  assert.ok(elapsed < 1000, `interrupt should abort BlockingCompact immediately, took ${elapsed}ms`);
  assert.equal(s3.conversations.foreground().record().lifecycle, 'paused');
  assert.equal(s3.conversations.foreground().record().pauseReason, 'user_interrupt');
  await s3.close();
});

test('P1-A, P1-B, P2-2: interrupt({ cancelRunningTools: true }) preserves Turn & SchedulingTurn, Paused->cancel() marks Turn cancelled & restores safePoints, and drifted session still allows cancel + detects child profile drift', async t => {
  // 1) P1-A & P1-R3-2: interrupt([{ type: 'message', content: 'switch-to-plan-B' }], { cancelRunningTools: true })
  //    under toolScheduling(maxConcurrentTools: 1) with [slow_task (running), charge_card (queued non-idempotent)]:
  //    slow_task aborts, queued charge_card executes ZERO times with status 'not-executed', and Turn continues to plan B!
  let toolEntered!: () => void;
  const toolEnteredP = new Promise<void>(r => { toolEntered = r; });
  let slowAborted = false;
  let chargeExecs = 0;
  const slowTool = defineTool({
    name: 'slow_task',
    description: 'Slow cancellable task.',
    parameters: { type: 'object', properties: {} },
    execute: async (_a, ctx) => {
      toolEntered();
      await new Promise<void>(resolve => {
        if (ctx.signal.aborted) { slowAborted = true; resolve(); return; }
        ctx.signal.addEventListener('abort', () => { slowAborted = true; resolve(); }, { once: true });
      });
      throw new Error('aborted');
    },
  });
  const chargeCard = defineTool({
    name: 'charge_card',
    description: 'Non-idempotent queued payment.',
    parameters: { type: 'object', properties: {} },
    idempotent: false,
    execute: () => {
      chargeExecs += 1;
      return { charged: true };
    },
  });

  let sawPlanB = false;
  let step = 0;
  const protoA = new MockProtocol(req => {
    step += 1;
    if (step === 1) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'st1', name: 'slow_task', arguments: '{}' },
          { id: 'cc1', name: 'charge_card', arguments: '{}' },
        ],
      };
    }
    if (req.payload.messages.some(m => m.role === 'user' && m.content === 'switch-to-plan-B')) {
      sawPlanB = true;
      return { text: 'plan-B-completed', stop: 'stop' };
    }
    return { text: 'fallback', stop: 'stop' };
  });

  const serverA = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-p1-a-'),
    profiles: [defineProfile({
      id: 'main',
      instructions: 'Interrupt tools test',
      models: { default: 'prov/fast' },
      tools: ['slow_task', 'charge_card'],
      toolScheduling: { maxConcurrentTools: 1 },
    })],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [slowTool, chargeCard],
    resolveCredential: () => 'k',
    protocol: protoA,
  });
  t.after(() => serverA.close());

  const sA = await serverA.createSession({ profileId: 'main' });
  await sA.submit('start slow');
  await toolEnteredP;

  await sA.directive('interrupt', [{ type: 'message', content: 'switch-to-plan-B' }], { cancelRunningTools: true });
  await sA.whenIdle();

  assert.equal(slowAborted, true, 'cancelRunningTools: true MUST abort running tool');
  assert.equal(chargeExecs, 0, 'queued non-idempotent tool MUST NOT execute after interrupt({ cancelRunningTools: true })');
  const chargeFact = sA.toolFacts('main').find(f => f.name === 'charge_card');
  assert.equal(chargeFact?.status, 'not-executed', 'cancelled queued tool MUST settle as not-executed');
  assert.equal(sawPlanB, true, 'Turn MUST continue to plan B without killing SchedulingTurn');
  const turnA = sA.turns('main').at(-1);
  assert.equal(turnA?.status, 'completed');
  if (turnA?.status === 'completed') assert.equal(turnA.output, 'plan-B-completed');
  await sA.close();

  // 2) P1-A (empty behaviors + pending ask_user) + P1-B (Paused -> cancel() marks Turn cancelled & unlocks safePoints!)
  let askInterId = '';
  const serverB = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-p1-b-'),
    profiles: [defineProfile({
      id: 'main',
      instructions: 'Paused cancel test',
      models: { default: 'prov/fast' },
      humanInteraction: { allowAskUser: true, askTimeoutMs: 30_000 },
    })],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([
      { text: '', stop: 'tools', toolCalls: [{ id: 'ak1', name: 'ask_user', arguments: JSON.stringify({ question: 'q?' }) }] },
      { text: 'after-paused-cancel', stop: 'stop' },
    ]),
    onInteraction: inter => { askInterId = inter.interactionId; },
  });
  t.after(() => serverB.close());

  const sB = await serverB.createSession({ profileId: 'main' });
  await sB.submit('ask and pause');
  for (let i = 0; i < 40 && askInterId === ''; i++) await new Promise(r => setTimeout(r, 15));
  assert.ok(askInterId !== '');

  // Interrupt([]) with cancelRunningTools: true cancels ask_user atomically and parks in Paused(user_interrupt)!
  await sB.directive('interrupt', [], { cancelRunningTools: true });
  await sB.whenIdle();
  assert.equal(sB.interactions.get(askInterId)?.status, 'cancelled');
  assert.equal(sB.conversations.foreground().record().lifecycle, 'paused');
  assert.equal(sB.conversations.foreground().record().pauseReason, 'user_interrupt');

  // Now P1-B: cancel() on the Paused conversation MUST mark the active TurnRecord as 'cancelled' (NOT leave it 'running')!
  const safeBefore = sB.safePoints().length;
  await sB.conversations.foreground().cancel();
  assert.equal(sB.conversations.foreground().record().lifecycle, 'idle');
  assert.equal(sB.turns('main')[0]?.status, 'cancelled');

  // Subsequent turn MUST produce a new quiescent safePoint (proving no stale running turn blocks pointReady)!
  await sB.submit('fresh turn');
  await sB.whenIdle();
  assert.equal(sB.turns('main').at(-1)?.status, 'completed');
  assert.ok(sB.safePoints().length > safeBefore, 'safePoints() MUST advance after Paused -> cancel()');
  await sB.close();

  // 3) P2-2: Drifted session still allows universal cancel() AND detects host-created non-delegated child profile drift!
  const driftDir = tempDataDir(t, 'solaris-p2-2-');
  const rootNoDeleg = defineProfile({
    id: 'root',
    instructions: 'Root v1',
    models: { default: 'prov/fast' },
    humanInteraction: { allowAskUser: true, askTimeoutMs: 30_000 },
  });
  const childV1 = defineProfile({ id: 'extra', instructions: 'Extra v1', models: { default: 'prov/fast' }, retention: 'persistent' });
  const childV2 = defineProfile({ id: 'extra', instructions: 'Extra v2 CHANGED', models: { default: 'prov/fast' }, retention: 'ephemeral' });

  let driftAskId = '';
  const srv1 = await createAgentServer({
    dataDir: driftDir,
    profiles: [rootNoDeleg, childV1],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([
      { text: '', stop: 'tools', toolCalls: [{ id: 'da1', name: 'ask_user', arguments: JSON.stringify({ question: 'hold?' }) }] },
    ]),
    onInteraction: inter => { driftAskId = inter.interactionId; },
  });
  const sd1 = await srv1.createSession({ sessionId: 'drift-child', profileId: 'root' });
  // Host creates child on non-delegated profile 'extra'
  await sd1.conversations.create({ conversationId: 'c-extra', parentId: 'main', profileId: 'extra' });
  await sd1.submit('hold on ask');
  for (let i = 0; i < 40 && driftAskId === ''; i++) await new Promise(r => setTimeout(r, 15));
  await srv1.close();

  // Reopen with childV2 (extra profile changed!) -> MUST detect compatible === false!
  const srv2 = await createAgentServer({
    dataDir: driftDir,
    profiles: [rootNoDeleg, childV2],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srv2.close());
  const sd2 = await srv2.openSession('drift-child');
  assert.equal(sd2.view().implementation?.compatible, false, 'host-created non-delegated child profile drift MUST be detected');
  await sd2.recover();

  // Even while drifted with pending HITL, universal cancel() MUST succeed so host can clear work and rebind()!
  await sd2.conversations.foreground().cancel();
  assert.equal(sd2.interactions.get(driftAskId)?.status, 'cancelled');
  const rebound = await sd2.rebind();
  assert.equal(rebound.compatible, true);
  await sd2.close();
});

test('P1-R4-1: interrupt({ cancelRunningTools: true }) on queued serial built-in (read_artifact) settles not-executed without deadlock', async t => {
  let slowEntered!: () => void;
  const slowEnteredP = new Promise<void>(r => { slowEntered = r; });
  let slowAborted = false;
  const slowTask = defineTool({
    name: 'slow_task',
    description: 'Slow parallel tool',
    parameters: { type: 'object', properties: {} },
    execute: async (_a, ctx) => {
      slowEntered();
      await new Promise<void>(resolve => {
        const timer = setTimeout(resolve, 10_000);
        ctx.signal.addEventListener('abort', () => {
          slowAborted = true;
          clearTimeout(timer);
          resolve();
        }, { once: true });
      });
      return { ok: true };
    },
  });

  let step = 0;
  let sawPlanB = false;
  const proto = new MockProtocol(req => {
    step += 1;
    if (step === 1) {
      // slow_task (Lane 3 parallel) starts immediately; read_artifact (Lane 4 serial) is queued behind it!
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'p1', name: 'slow_task', arguments: '{}' },
          { id: 'ra1', name: 'read_artifact', arguments: JSON.stringify({ callRef: 'missing-ref' }) },
        ],
      };
    }
    if (req.payload.messages.some(m => m.role === 'user' && m.content === 'plan-B-after-serial')) {
      sawPlanB = true;
      return { text: 'plan-B-serial-done', stop: 'stop' };
    }
    return { text: 'unexpected', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-p1-r4-1-'),
    profiles: [defineProfile({
      id: 'main',
      instructions: 'Serial built-in interrupt test',
      models: { default: 'prov/fast' },
      tools: ['slow_task'],
      toolScheduling: { maxConcurrentTools: 4 },
    })],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [slowTask],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  await session.submit('run parallel plus serial builtin');
  await slowEnteredP;

  // Interrupt with cancelRunningTools: true while read_artifact is queued in TurnScheduler!
  await session.directive('interrupt', [{ type: 'message', content: 'plan-B-after-serial' }], { cancelRunningTools: true });
  await session.whenIdle();

  assert.equal(slowAborted, true, 'running slow_task MUST be aborted');
  const readFact = session.toolFacts('main').find(f => f.name === 'read_artifact');
  assert.equal(readFact?.status, 'not-executed', 'queued serial built-in read_artifact MUST settle as not-executed');
  assert.equal(sawPlanB, true, 'Turn MUST continue to plan B without deadlocking');
  const lastTurn = session.turns('main').at(-1);
  assert.equal(lastTurn?.status, 'completed');
  if (lastTurn?.status === 'completed') assert.equal(lastTurn.output, 'plan-B-serial-done');
  await session.close();
});
