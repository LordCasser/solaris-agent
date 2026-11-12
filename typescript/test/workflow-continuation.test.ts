/** S3 explicit workflow continuation through real session and Journal boundaries. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { WorkflowChannel, WorkflowChannelInput } from '../src/definitions/workflowChannel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import { checkedRecord } from '../src/records/checkpoint.js';
import { captureHistory } from '../src/session/history.js';
import { PendingProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

type Assembly = { protocol?: ProviderProtocol; tools?: readonly ToolDefinition[]; authorize?: Authorize };
type Row = { seq: number; changes: { id: string; value: Record<string, unknown> }[] };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };

function flow(advance: WorkflowChannelInput['advance'], extra: Partial<WorkflowChannelInput> = {}): WorkflowChannel {
  return defineWorkflowChannel({
    name: 'flow', version: '1', execute: { configurations: {
      ask: { model: 'prov/text', instructions: 'Ask.' },
      probe: { model: 'prov/text', instructions: 'Probe.', tools: ['fetch'], end: END },
    } },
    initial: content => ({ content }), advance, ...extra,
  });
}

function toolCall(name: string, args: unknown): ModelToolCall {
  return { id: randomUUID(), name, arguments: JSON.stringify(args) };
}

function fetchTool(execute: NonNullable<Parameters<typeof defineTool>[0]['execute']> = () => ({ data: 'value' })): ToolDefinition {
  return defineTool({
    name: 'fetch', description: 'Fetch.', parameters: { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] },
    sources: ['resource:reports'], execute,
  });
}

function isCode(error: unknown, code: string, status?: number): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  if (status !== undefined) assert.equal(error.status, status);
  return true;
}

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('continuation test exceeded 3 seconds')), 3000);
    })]);
  } finally { clearTimeout(timer); }
}

function rows(session: Session): Row[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row);
}

function workspace(t: TestContext, channel: Channel, assembly: Assembly = {}) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-workflow-continuation-'));
  const protocol = new ScriptedProtocol([]);
  const build = (options: Assembly): AgentServer => createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], protocol: options.protocol ?? protocol,
    registeredTools: options.tools ?? [fetchTool()],
    authorize: options.authorize ?? (() => true), resolveCredential: () => 'secret',
  }) as AgentServer;
  let server = build(assembly);
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { session, protocol, async reopen(options: Assembly = assembly, prefix?: readonly Row[]): Promise<Session> {
    await server.close();
    if (prefix !== undefined) writeFileSync(session.journal.path, prefix.map(row => JSON.stringify(row)).join('\n') + '\n');
    server = build(options);
    return server.createSession({ channel: channel.name, sessionId: session.sessionId, principal: PRINCIPAL });
  } };
}

function fork(session: Session, pointId: string) {
  const page = session.safePoints();
  assert.ok(page.branch !== null);
  return session.rewind({ operationId: randomUUID(), pointId, expectedHead: page.branch }).branch;
}

test('save A3 then finish A4; B continues the fixed checkpoint without initial or a new start point', async t => {
  let initials = 0;
  const seen: number[] = [];
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1', execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => { initials += 1; return { content }; },
    advance: (progress, ctx) => {
      seen.push(Object.keys(progress.saved).length);
      if (progress.saved['1'] === undefined) ctx.save('A3');
      else ctx.finish({ saved: progress.saved, state: progress.state });
    },
  });
  const { session, protocol } = workspace(t, channel);
  const old = await session.submit('A', 'original body');
  const oldResult = await old.wait();
  await session.whenIdle();
  assert.equal(oldResult.status, 'completed');
  const point = session.safePoints().items.find(item => item.kind === 'workflow-checkpoint');
  assert.ok(point !== undefined);
  const branch = fork(session, point.pointId);
  const inherited = captureHistory(session, { branchId: branch.branchId, head: branch.head }).records;
  const submission = await session.continueWorkflow('B', { branchId: branch.branchId });
  assert.deepEqual(await submission.wait(), oldResult);
  await session.whenIdle();
  assert.deepEqual(seen, [0, 1, 1]);
  assert.equal(initials, 1);
  assert.equal(protocol.calls, 0);
  assert.equal(await session.continueWorkflow('A', { branchId: '' }), old);
  assert.deepEqual(await old.wait(), oldResult);
  const record = session.inputs.get('B');
  assert.equal(record?.content, 'original body');
  assert.equal(record?.branchId, branch.branchId);
  assert.deepEqual(record?.continuation, { requestId: 'A', head: branch.head });
  const checkpoint = checkedRecord(session.journal.records.get('workflow'));
  assert.match(checkpoint.scope ?? '', /^[0-9a-f-]{36}$/);
  assert.equal(checkpoint.revision, checkedRecord(inherited.get('workflow')).revision);
  assert.equal(session.safePoints().items.filter(item => item.kind === 'workflow-start').length, 1);
  const admission = readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as { changes: { id: string; value: { status?: string } }[] }).find(line => line.changes.some(change => change.id === 'input:B' && change.value.status === 'accepted'));
  assert.ok(admission !== undefined);
  assert.ok(admission.changes.some(change => change.id === 'workflow'));
  assert.ok(admission.changes.some(change => change.id.startsWith('node:')));
  assert.equal(admission.changes.some(change => change.id.startsWith('point:')), false);
});

test('old ids require current read before validation; invalid and reentrant admissions publish no partial input', async t => {
  let readDecision: boolean | null | undefined = true;
  let executeDecision: boolean | null = true;
  let reenter: (() => void) | undefined;
  let reads = 0;
  const channel = flow((progress, ctx) => {
    if (progress.saved['1'] === undefined) ctx.save('ready');
    else ctx.finish('done');
  });
  const { session } = workspace(t, channel, { authorize: access => {
    if (access.action === 'read') {
      reads += 1;
      if (reenter !== undefined) {
        const callback = reenter;
        reenter = undefined;
        callback();
      }
      return readDecision;
    }
    return access.action === 'execute' ? executeDecision : true;
  } });
  const root = session.safePoints().branch;
  assert.ok(root !== null);
  await assert.rejects(() => session.continueWorkflow('root', { branchId: root.branchId }), error => isCode(error, 'invalid-input'));
  const old = await session.submit('A', '{}');
  assert.equal((await bounded(old.wait())).status, 'completed');
  await bounded(session.whenIdle());
  const point = session.safePoints().items.find(item => item.kind === 'workflow-checkpoint');
  assert.ok(point !== undefined);
  const branch = fork(session, point.pointId);
  const before = readFileSync(session.journal.path);
  for (const options of [null, [], 'bad']) {
    await assert.rejects(() => session.continueWorkflow('invalid', options as unknown as { branchId: string }), error => isCode(error, 'invalid-input'));
  }
  for (const branchId of ['', undefined, null, 7]) {
    await assert.rejects(() => session.continueWorkflow('invalid', { branchId } as { branchId: string }), error => isCode(error, 'invalid-branch-id'));
  }
  for (const branchId of [root.branchId, randomUUID()]) {
    await assert.rejects(() => session.continueWorkflow('invalid', { branchId }), error => isCode(error, 'stale-branch', 409));
  }
  await assert.rejects(() => session.continueWorkflow('', { branchId: branch.branchId }), error => isCode(error, 'invalid-request-id'));
  reads = 0;
  assert.equal(await session.continueWorkflow('A', null as unknown as { branchId: string }), old);
  assert.equal(reads, 1);
  for (const decision of [false, null, undefined]) {
    readDecision = decision;
    await assert.rejects(() => session.continueWorkflow('A', { branchId: '' }), error => isCode(error,
      decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
  }
  readDecision = true;
  assert.deepEqual(readFileSync(session.journal.path), before);
  assert.equal(session.submissions.has('invalid'), false);

  reenter = () => { fork(session, point.pointId); };
  await assert.rejects(() => session.continueWorkflow('switched', { branchId: branch.branchId }), error => isCode(error, 'stale-branch', 409));
  assert.equal(session.inputs.has('switched'), false);
  assert.equal(session.submissions.has('switched'), false);
  const current = session.safePoints().branch;
  assert.ok(current !== null);
  let winner: Promise<Submission> | undefined;
  reenter = () => { winner = session.continueWorkflow('winner', { branchId: current.branchId }); };
  await assert.rejects(() => session.continueWorkflow('loser', { branchId: current.branchId }), error => isCode(error, 'input-limit', 409));
  assert.ok(winner !== undefined);
  assert.equal((await bounded((await winner).wait())).status, 'completed');
  await bounded(session.whenIdle());
  assert.equal(session.submissions.has('loser'), false);
  assert.equal(rows(session).some(row => row.changes.some(change => change.id === 'input:loser')), false);
  const next = fork(session, point.pointId);
  let same: Promise<Submission> | undefined;
  reenter = () => { same = session.continueWorkflow('same', { branchId: next.branchId }); };
  const outer = await session.continueWorkflow('same', { branchId: next.branchId });
  assert.equal(outer, await same);
  assert.equal(rows(session).filter(row => row.changes.some(change => change.id === 'input:same' && change.value.status === 'accepted')).length, 1);
  await bounded(outer.wait());
  await bounded(session.whenIdle());
  await assert.rejects(() => session.continueWorkflow('repeat', { branchId: next.branchId }), error => isCode(error, 'input-limit', 409));
  for (const denied of [false, null] as const) {
    executeDecision = true;
    const target = fork(session, point.pointId);
    executeDecision = denied;
    const admitted = await session.continueWorkflow(`execute-${String(denied)}`, { branchId: target.branchId });
    assert.deepEqual(await bounded(admitted.wait()), denied === false
      ? { status: 'failed', code: 'forbidden' }
      : { status: 'blocked', code: 'authorization-unavailable' });
    assert.ok(rows(session).some(row => row.changes.some(change => change.id === `input:execute-${String(denied)}` && change.value.status === 'accepted')), 'execution refusal happens after persistent admission');
    await bounded(session.whenIdle());
    if (denied === null) await session.cancel();
  }
  executeDecision = true;

  const gen = workspace(t, defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.' }));
  await assert.rejects(() => gen.session.continueWorkflow('new', { branchId: next.branchId }), error => isCode(error, 'unsupported-capability'));
  const genOld = await gen.session.submit('old', 'hello');
  await bounded(genOld.wait());
  assert.equal(await gen.session.continueWorkflow('old', null as unknown as { branchId: string }), genOld);
});

test('continuation inherits adopted request/candidate identities and retries a failed key in a fresh UUID scope', async t => {
  let continuing = false;
  let initials = 0;
  const channel = flow(async (progress, ctx) => {
    if (progress.saved['1'] === undefined) {
      const text = await ctx.request('q', 'ask', 'direct material');
      const candidate = await ctx.investigate('kept', 'probe', 'original material');
      if ((progress.investigations.retry as { status?: string } | undefined)?.status === 'failed') ctx.save({ text, candidate });
      else await ctx.investigate('retry', 'probe', 'interrupted');
      return;
    }
    if (continuing) {
      assert.equal(await ctx.request('q', 'ask', 'ignored replacement'), 'cached text');
      assert.deepEqual(await ctx.investigate('kept', 'probe', 'ignored replacement'), { answer: 'kept' });
      const candidate = await ctx.investigate('retry', 'probe', 'new retry');
      if (progress.saved['2'] === undefined) ctx.save(candidate);
      else ctx.finish(candidate);
    } else ctx.finish('root result');
  }, { initial: content => { initials += 1; return { content }; } });
  const initial = new ScriptedProtocol([{ text: 'cached text' }, { toolCalls: [toolCall('end', { answer: 'kept' })] }]);
  const pending = new PendingProtocol();
  const protocol: ProviderProtocol = { async *stream(request, signal) {
    if (initial.calls < 2) yield* initial.stream(request);
    else yield* pending.stream(request, signal);
  } };
  const space = workspace(t, channel, { protocol });
  await space.session.submit('z-source', 'body');
  await bounded(pending.started.promise);
  const quiet = new ScriptedProtocol([{ toolCalls: [toolCall('end', { answer: 'retried' })] }]);
  const session = await space.reopen({ protocol: quiet });
  assert.equal(session.recover(), true);
  const old = await session.submit('z-source', 'ignored');
  assert.deepEqual(await bounded(old.wait()), { status: 'completed', output: 'root result' });
  await bounded(session.whenIdle());
  assert.equal(quiet.calls, 0, 'root recovery uses the adopted request and completed investigation');
  const point = session.safePoints().items.find(item => item.kind === 'workflow-checkpoint');
  assert.ok(point !== undefined);
  const branch = fork(session, point.pointId);
  const snapshot = captureHistory(session, { branchId: branch.branchId, head: branch.head });
  const ancestor = checkedRecord(snapshot.records.get('workflow'));
  assert.equal(ancestor.investigations.retry.status, 'failed');
  const oldConversation = structuredClone(snapshot.records.get(ancestor.investigations.retry.conversationKey));
  const oldKept = structuredClone(ancestor.investigations.kept);
  continuing = true;
  const longId = 'a' + 'x'.repeat(121);
  const continued = await session.continueWorkflow(longId, { branchId: branch.branchId });
  assert.deepEqual(await bounded(continued.wait()), { status: 'completed', output: { answer: 'retried' } });
  await bounded(session.whenIdle());
  const checkpoint = checkedRecord(session.journal.records.get('workflow'));
  assert.equal(initials, 1);
  assert.equal(initial.calls, 2);
  assert.equal(pending.calls, 1);
  assert.equal(quiet.calls, 1, 'only the failed key receives a new model answer');
  assert.match(checkpoint.scope ?? '', /^[0-9a-f-]{36}$/);
  assert.deepEqual(checkpoint.requests, ancestor.requests);
  assert.deepEqual(checkpoint.investigations.kept, oldKept);
  assert.equal(checkpoint.investigations.retry.conversationKey, `conversation:investigation:${checkpoint.scope}:retry`);
  assert.notEqual(checkpoint.investigations.retry.conversationKey, ancestor.investigations.retry.conversationKey);
  assert.deepEqual(session.journal.records.get(ancestor.investigations.retry.conversationKey), oldConversation);
  assert.deepEqual(await old.wait(), { status: 'completed', output: 'root result' });
  const bPoint = session.safePoints().items.at(-1);
  assert.ok(bPoint !== undefined && bPoint.kind === 'workflow-checkpoint');
  const next = fork(session, bPoint.pointId);
  const c = await session.continueWorkflow('C', { branchId: next.branchId });
  assert.deepEqual(await bounded(c.wait()), { status: 'completed', output: { answer: 'retried' } });
  await bounded(session.whenIdle());
  assert.deepEqual(session.inputs.get('C')?.continuation, { requestId: longId, head: next.head }, 'the physically newest source wins even though z-source sorts after it');
  const cCheckpoint = checkedRecord(session.journal.records.get('workflow'));
  assert.notEqual(cCheckpoint.scope, checkpoint.scope);
  assert.deepEqual(cCheckpoint.investigations, checkpoint.investigations);
  assert.equal(quiet.calls, 1, 'a second continuation inherits the original adopted conversations too');
});

test('inherited A3 facts use original 70KB prepared resources; A4 is unaddressable and cached deliveries reauthorize', async t => {
  const huge = 'p'.repeat(70_000);
  const refs = new Map<string, string>();
  let continuing = false;
  let cacheOnly = false;
  let decision: boolean | null = true;
  let resourceReads = 0;
  let delivered = 0;
  let parked = Promise.withResolvers<void>();
  let release = Promise.withResolvers<void>();
  const channel = flow(async (progress, ctx) => {
    if (progress.saved['1'] === undefined) {
      await ctx.investigate('prefix', 'probe', 'A3');
      ctx.save('A3');
    } else if (!continuing) {
      await ctx.investigate('suffix', 'probe', 'A4');
      ctx.finish('A result');
    } else if (cacheOnly) {
      parked.resolve();
      await release.promise;
      await ctx.investigate('prefix', 'probe', 'ignored material');
      delivered += 1;
      ctx.finish('cached candidate delivered');
    } else {
      const before = resourceReads;
      for (const read of [() => ctx.toolFacts(refs.get('A4')), () => ctx.readToolValue(refs.get('A4'))]) {
        assert.throws(read, error => isCode(error, 'invalid-workflow-call'));
      }
      assert.equal(resourceReads, before, 'sibling ownership refuses before any authorization');
      assert.deepEqual(ctx.toolFacts(refs.get(huge)).prepared, { q: huge });
      assert.deepEqual(ctx.readToolValue(refs.get(huge)), { source: 'prefix', value: 'v'.repeat(10_000) });
      assert.deepEqual(await ctx.investigate('prefix', 'probe'), { answer: 'prefix' });
      ctx.finish('B result');
    }
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('fetch', { q: huge })] }, { toolCalls: [toolCall('end', { answer: 'prefix' })] },
    { toolCalls: [toolCall('fetch', { q: 'A4' })] }, { toolCalls: [toolCall('end', { answer: 'suffix' })] },
  ]);
  const { session } = workspace(t, channel, { protocol, tools: [fetchTool((args, context) => {
    refs.set((args as { q: string }).q, context.callRef);
    return { source: 'prefix', value: 'v'.repeat(10_000) };
  })], authorize: access => {
    if (access.action !== 'read' || access.tool?.name !== 'fetch') return true;
    resourceReads += 1;
    assert.deepEqual(access.sources, ['resource:reports']);
    const args = access.tool.arguments as { q?: string; preparedRef?: string };
    assert.equal(args.preparedRef, undefined, 'authorization receives the original prepared value');
    if (continuing && args.q === 'A4') return false;
    return decision;
  } });
  const old = await session.submit('A', 'body');
  assert.deepEqual(await bounded(old.wait()), { status: 'completed', output: 'A result' });
  await bounded(session.whenIdle());
  const point = session.safePoints().items.find(item => item.kind === 'workflow-checkpoint');
  assert.ok(point !== undefined);
  const call = session.callRecord(refs.get(huge));
  assert.ok(typeof call?.prepared === 'object' && call.prepared !== null && 'preparedRef' in call.prepared);
  continuing = true;
  const branch = fork(session, point.pointId);
  const first = await session.continueWorkflow('B', { branchId: branch.branchId });
  assert.deepEqual(await bounded(first.wait()), { status: 'completed', output: 'B result' });
  await bounded(session.whenIdle());
  assert.equal(protocol.calls, 4);
  assert.deepEqual(await old.wait(), { status: 'completed', output: 'A result' });

  cacheOnly = true;
  for (const denied of [false, null] as const) {
    decision = true;
    const next = fork(session, point.pointId);
    parked = Promise.withResolvers<void>();
    release = Promise.withResolvers<void>();
    const candidate = await session.continueWorkflow(`denied-${String(denied)}`, { branchId: next.branchId });
    await bounded(parked.promise);
    const before = resourceReads;
    decision = denied;
    release.resolve();
    assert.deepEqual(await bounded(candidate.wait()), denied === false
      ? { status: 'failed', code: 'forbidden' }
      : { status: 'blocked', code: 'authorization-unavailable' });
    await bounded(session.whenIdle());
    assert.ok(resourceReads > before, 'cached investigate performs a new resource check after admission');
    assert.equal(delivered, 0);
    assert.equal(protocol.calls, 4);
    if (denied === null) await session.cancel();
  }
});

test('cold empty B dispatches nothing; accepted B restores only itself without refreshing time, scope or either budget', async t => {
  for (const [budget, crash] of [['model', 'pending'], ['model', 'stop-unknown'], ['tool', 'pending']] as const) {
    let continuing = false;
    let initials = 0;
    let fetched = 0;
    const channel = flow(async (progress, ctx) => {
      if (progress.saved['1'] === undefined) {
        await ctx.investigate('prefix', 'probe', 'ancestor');
        ctx.save('A3');
      } else if (!continuing) ctx.finish('A result');
      else {
        await ctx.request('direct-B', 'ask', 'direct request is not a work answer');
        await ctx.investigate('other', 'probe', 'other key has its own budget');
        ctx.finish(await ctx.investigate('work', 'probe', 'B work'));
      }
    }, {
      initial: content => { initials += 1; return { content }; },
      limits: { maxModelCalls: budget === 'model' ? 2 : 6, maxToolCalls: budget === 'tool' ? 1 : 4 },
    });
    const rootProtocol = new ScriptedProtocol([{ toolCalls: [toolCall('end', { answer: 'ancestor' })] }]);
    const tool = fetchTool(() => { fetched += 1; return { fetched: true }; });
    const space = workspace(t, channel, { protocol: rootProtocol, tools: [tool] });
    const old = await space.session.submit('A', 'root body');
    const oldResult = await bounded(old.wait());
    await bounded(space.session.whenIdle());
    const point = space.session.safePoints().items.find(item => item.kind === 'workflow-checkpoint');
    assert.ok(point !== undefined);
    const branch = fork(space.session, point.pointId);
    const idleProtocol = new ScriptedProtocol([]);
    let session = await space.reopen({ protocol: idleProtocol, tools: [tool] });
    const emptyBytes = readFileSync(session.journal.path);
    assert.equal((captureHistory(session).records.get('input:A') as { status: string }).status, 'accepted', 'B inherits an accepted ancestor at the save boundary');
    assert.equal(session.inputRecord, null, 'that inherited accepted record is not B admission');
    assert.equal(session.recover(), false);
    assert.equal(session.recover(), false);
    assert.equal(idleProtocol.calls, 0);
    assert.deepEqual(readFileSync(session.journal.path), emptyBytes);
    assert.deepEqual(await (await session.submit('A', 'ignored')).wait(), oldResult);

    continuing = true;
    const first = new ScriptedProtocol([
      { text: 'direct B' },
      { toolCalls: [toolCall('end', { answer: 'other' })] },
      { toolCalls: [toolCall('fetch', { q: 'B work' })] },
    ]);
    const pending = new PendingProtocol();
    const bProtocol: ProviderProtocol = { async *stream(request, signal) {
      if (first.calls < 3) yield* first.stream(request);
      else yield* pending.stream(request, signal);
    } };
    session = await space.reopen({ protocol: bProtocol, tools: [tool] });
    const b = await session.continueWorkflow(`B-${budget}`, { branchId: branch.branchId });
    await bounded(pending.started.promise);
    assert.equal(first.calls, 3, 'ancestor and other-key calls do not consume the work budget');
    assert.equal(fetched, 1, 'a real fetch succeeded before the interrupted answer');
    const accepted = structuredClone(session.inputs.get(`B-${budget}`));
    const checkpoint = checkedRecord(session.journal.records.get('workflow'));
    const scope = checkpoint.scope;
    const workKey = checkpoint.investigations.work.conversationKey;
    const oldWork = session.journal.records.get(workKey) as { turnId: string };
    const oldTurn = oldWork.turnId;
    const prefix = crash === 'pending' ? rows(session) : undefined;
    assert.ok(rows(session).some(row => row.changes.some(change => change.id.startsWith('attempt:') && change.value.status === 'pending')));
    // A crash prefix retains pending; graceful close instead records
    // stop-unknown. Both are already spent attempts of this same B/key.
    const after = new ScriptedProtocol([{ toolCalls: [toolCall('fetch', { q: 'must not execute' })] }]);
    session = await space.reopen({ protocol: after, tools: [tool] }, prefix);
    if (crash === 'stop-unknown') {
      assert.ok(rows(session).some(row => row.changes.some(change => change.id.startsWith('attempt:') && (change.value.error as { code?: string } | undefined)?.code === 'stop-unknown')));
    }
    assert.equal(after.calls, 0);
    assert.equal(session.inputs.get(`B-${budget}`)?.acceptedAt, accepted?.acceptedAt);
    assert.equal(checkedRecord(session.journal.records.get('workflow')).scope, scope);
    assert.equal(session.recover(), true);
    assert.equal(session.recover(), false);
    const restored = await session.continueWorkflow(`B-${budget}`, { branchId: '' });
    assert.deepEqual(await bounded(restored.wait()), { status: 'failed', code: `${budget}-limit` });
    await bounded(session.whenIdle());
    assert.equal(after.calls, budget === 'model' ? 0 : 1);
    assert.equal(fetched, 1, 'restoring a turn cannot refresh the accepted tool budget');
    assert.equal(initials, 1);
    const terminal = session.inputs.get(`B-${budget}`);
    assert.equal(terminal?.acceptedAt, accepted?.acceptedAt);
    assert.deepEqual(terminal?.continuation, accepted?.continuation);
    assert.equal(terminal?.branchId, branch.branchId);
    const recoveredCheckpoint = checkedRecord(session.journal.records.get('workflow'));
    assert.equal(recoveredCheckpoint.scope, scope);
    assert.equal(recoveredCheckpoint.investigations.work.conversationKey, workKey);
    assert.notEqual((session.journal.records.get(workKey) as { turnId: string }).turnId, oldTurn);
    assert.deepEqual(await (await session.continueWorkflow('A', { branchId: '' })).wait(), oldResult);
    assert.equal((await bounded(b.wait())).status, 'failed', 'the closed original in-memory handle remains released');
    const calls = [...session.journal.records.keys()].filter(id => id.startsWith('call:')).map(id => session.callRecord(id.slice('call:'.length)));
    assert.ok(calls.some(call => call?.requestId === `B-${budget}` && call.turnId === oldTurn && call.name === 'fetch'));
  }
});

test('a real Journal oversized continuation refusal publishes no handle, checkpoint metadata or timeline head', async t => {
  let initials = 0;
  let advances = 0;
  const channel = flow((progress, ctx) => {
    advances += 1;
    if (progress.saved['1'] === undefined) ctx.save('s'.repeat(540_000));
    else ctx.finish('A result');
  }, { initial: () => { initials += 1; return { parsed: true }; } });
  const space = workspace(t, channel);
  const session = space.session;
  const old = await session.submit('A', 'c'.repeat(540_000));
  const oldResult = await bounded(old.wait());
  assert.equal(oldResult.status, 'completed');
  await bounded(session.whenIdle());
  const point = session.safePoints().items.find(item => item.kind === 'workflow-checkpoint');
  assert.ok(point !== undefined);
  const branch = fork(session, point.pointId);
  const bytes = readFileSync(session.journal.path);
  const seq = session.journal.seq;
  const records = structuredClone([...session.journal.records]);
  const inputRecord = session.inputRecord;
  for (let retry = 0; retry < 2; retry += 1) {
    await assert.rejects(() => session.continueWorkflow('refused', { branchId: branch.branchId }), error => isCode(error, 'record-too-large', 413));
    assert.equal(session.submissions.has('refused'), false);
    assert.equal(session.inputs.has('refused'), false);
    assert.equal(session.inputRecord, inputRecord);
    assert.equal(session.journal.seq, seq);
    assert.deepEqual([...session.journal.records], records);
    assert.deepEqual(readFileSync(session.journal.path), bytes);
  }
  assert.equal(initials, 1);
  assert.equal(advances, 2);
  assert.equal(checkedRecord(session.journal.records.get('workflow')).scope, undefined);
  const reopened = await space.reopen();
  assert.equal(reopened.recover(), false);
  assert.equal(reopened.submissions.has('refused'), false);
  assert.deepEqual(await (await reopened.continueWorkflow('A', { branchId: '' })).wait(), oldResult);
  assert.deepEqual(readFileSync(reopened.journal.path), bytes);
});
