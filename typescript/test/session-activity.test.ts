/** F11 activity through the real public Session handle, without fabricated facts. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel,
  defineTool, defineWorkflowChannel, ModelError, ServiceError,
} from '../src/index.js';
import type { ActivityQuery, ActivityView } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import type { Authorize, Session } from '../src/session/session.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const PARAMETERS = { type: 'object', properties: {} };
const configurations = { probe: { model: 'prov/text', instructions: 'Root.', end: END } };
const gen = () => defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.' });
const chat = () => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.' });
const tool = (name: string, args: unknown): ModelEvent => ({ type: 'result', text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }] });
const end = () => tool('end', { answer: 'done' });
const result = (text = 'done'): ModelEvent => ({ type: 'result', text, stop: 'stop' });
async function* event(value: ModelEvent): AsyncGenerator<ModelEvent> { yield value; }
const error = (code: string, status = 503) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;

function workspace(t: TestContext, channel: Channel, protocol: ProviderProtocol, authorize: Authorize = () => true, tools: readonly ToolDefinition[] = [], contextTokens = 8192) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-session-activity-'));
  const servers: Server[] = [];
  const principal = { ...PRINCIPAL };
  const sessionId = randomUUID();
  const open = (next: ProviderProtocol = protocol, volume = dataDir) => {
    const server = createAgentServer({
      dataDir: volume, channels: [channel], providers: [{ ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens, maxOutputTokens: 200 }] }],
      registeredTools: tools, authorize, resolveCredential: () => 'secret', protocol: next,
    }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId, principal }) as Session };
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const opened = open();
  return { ...opened, principal, open, bytes: (session: Session) => readFileSync(session.journal.path),
    crash: (next: ProviderProtocol) => {
      // Copy only the real committed Journal as a process-loss image; never edit facts.
      const volume = mkdtempSync(join(tmpdir(), 'solaris-activity-crash-'));
      t.after(() => rmSync(volume, { recursive: true, force: true }));
      const path = join(volume, relative(dataDir, opened.session.journal.path));
      mkdirSync(dirname(path), { recursive: true });
      copyFileSync(opened.session.journal.path, path);
      return open(next, volume);
    },
  };
}

async function completed(session: Session, requestId = 'r1'): Promise<void> {
  assert.equal((await (await session.submit(requestId, 'go')).wait()).status, 'completed');
  await session.whenIdle();
}
async function until(predicate: () => boolean): Promise<void> {
  const deadline = Date.now() + 3000;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error('activity lifecycle not reached');
    await delay(2);
  }
}
function row(view: ActivityView, generation = 0) {
  const found = view.conversations.find(item => item.generation === generation);
  assert.ok(found !== undefined);
  return found;
}

test('idle main and direct generation activity are ordinary detached values and read without writes', async t => {
  const space = workspace(t, chat(), new FakeProtocol());
  const seq = space.session.journal.seq;
  const before = space.bytes(space.session);
  const idle: ActivityView = space.session.activity();
  assert.deepEqual(idle, { sessionId: space.session.sessionId, commitSeq: seq, conversations: [{
    conversationId: 'main', parentConversationId: null, turnId: null, generation: 0,
    status: 'idle', activity: 'idle', modelCalls: 0, toolCalls: 0, lastEventAt: null,
  }], requests: [] });
  idle.conversations[0].status = 'failed';
  assert.equal(row(space.session.activity()).status, 'idle');
  assert.deepEqual(space.bytes(space.session), before);
  const direct = workspace(t, gen(), new FakeProtocol());
  await completed(direct.session);
  const view = direct.session.activity();
  assert.deepEqual(view.conversations, []);
  assert.equal(view.requests.length, 1);
  assert.deepEqual({ ...view.requests[0], requestRef: 'opaque' }, { requestRef: 'opaque', origin: 'generation', purpose: 'answer', status: 'completed', conversationId: null });
  assert.equal('role' in view.requests[0], false);
  await direct.server.close();
  const coldProtocol = new FakeProtocol();
  const cold = direct.open(coldProtocol);
  assert.deepEqual(cold.session.activity(), view);
  assert.equal(coldProtocol.calls, 0);
});

test('held main model is running, cold opens unknown and blocked, and explicit cancellation stays cancelled', async t => {
  const pending = new PendingProtocol();
  const space = workspace(t, chat(), pending);
  const submission = await space.session.submit('r1', 'go');
  await pending.started.promise;
  const before = space.bytes(space.session);
  const active = space.session.activity();
  assert.equal(row(active).status, 'working');
  assert.equal(row(active).activity, 'model');
  assert.equal(row(active).modelCalls, 1);
  assert.equal(active.requests[0].status, 'running');
  assert.equal(active.partials, undefined);
  assert.deepEqual(space.bytes(space.session), before);
  const protocol = new FakeProtocol();
  const cold = space.crash(protocol);
  await space.server.close();
  const view = cold.session.activity();
  assert.equal(row(view).status, 'blocked');
  assert.equal(row(view).activity, 'waiting');
  assert.equal(view.requests[0].status, 'unknown');
  assert.equal(protocol.calls, 0);
  await cold.session.cancel();
  assert.equal(cold.session.activity().requests[0].status, 'cancelled');
  assert.equal(row(cold.session.activity()).status, 'cancelled');
  assert.equal((await submission.wait()).status, 'failed');
});

test('ordinary model failure remains failed, and unavailable execution is blocked without dispatch', async t => {
  const failed = workspace(t, chat(), new FakeProtocol({ error: new ModelError('transport', true) }));
  assert.equal((await (await failed.session.submit('r1', 'go')).wait()).status, 'failed');
  assert.equal(failed.session.activity().requests[0].status, 'failed');
  assert.equal(row(failed.session.activity()).status, 'failed');
  const protocol = new FakeProtocol();
  const blocked = workspace(t, chat(), protocol, access => access.action === 'execute' ? null : true);
  assert.equal((await (await blocked.session.submit('r1', 'go')).wait()).status, 'blocked');
  const view = blocked.session.activity();
  assert.equal(row(view).status, 'blocked');
  assert.equal(row(view).activity, 'waiting');
  assert.equal(protocol.calls, 0);
});

test('activity query accepts only copied own keys on plain objects and preserves history errors', async t => {
  const { session } = workspace(t, chat(), new FakeProtocol());
  for (const options of [null, [], new Date(), new Map(), Object.create({ conversationId: 'main' }),
    { conversationId: '' }, { conversationId: null }, { untilCommit: 1 }, { branch: 'x' }, { [Symbol('scope')]: 'x' }]) {
    assert.throws(() => session.activity(options as ActivityQuery), error('invalid-activity-scope', 400));
  }
  assert.deepEqual(session.activity(Object.assign(Object.create(null), { conversationId: 'main', branchId: undefined })), session.activity());
  assert.throws(() => session.activity({ branchId: '' }), error('invalid-branch-id', 400));
  assert.throws(() => session.activity({ branchId: 'missing' }), error('invalid-branch-id', 400));
  assert.throws(() => session.activity({ head: '' }), error('invalid-head', 400));
  assert.throws(() => session.activity({ head: 'missing' }), error('invalid-head', 400));
  assert.throws(() => session.activity({ conversationId: 'missing' }), error('conversation-not-found', 404));
  const generation = workspace(t, gen(), new FakeProtocol()).session;
  for (const options of [{ branchId: 'valid' }, { head: 'valid' }]) assert.throws(() => generation.activity(options), error('unsupported-capability', 400));
});

for (const action of ['complete', 'cancel', 'close'] as const) {
  test(`held ordinary tool uses actual liveness and remains truthful through ${action} and cold open`, { timeout: 5000 }, async t => {
    const gate = Promise.withResolvers<void>();
    t.after(() => gate.resolve());
    const started = Promise.withResolvers<void>();
    const work = defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, sources: ['private-material'], execute: () => {
      started.resolve();
      return gate.promise.then(() => ({ done: true }));
    } });
    const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['work'] });
    const space = workspace(t, channel, new ScriptedProtocol([{ toolCalls: [{ id: 'work', name: 'work', arguments: '{}' }] }, { text: 'done' }]), () => true, [work]);
    const submission = await space.session.submit('r1', 'go');
    await started.promise;
    const view = space.session.activity();
    assert.equal(row(view).activity, 'tool');
    assert.equal(row(view).status, 'working');
    assert.equal(row(view).toolCalls, 1);
    assert.equal(view.requests[0].status, 'completed');
    if (action === 'complete') {
      gate.resolve();
      assert.equal((await submission.wait()).status, 'completed');
      await space.session.whenIdle();
      assert.equal(row(space.session.activity()).activity, 'idle');
    } else if (action === 'cancel') {
      await space.session.cancel();
      const cancelled = space.session.activity();
      assert.equal(row(cancelled).status, 'cancelled');
      assert.equal(row(cancelled).activity, 'idle');
      assert.equal(cancelled.requests[0].status, 'completed', 'accepted model success survives owner cancellation');
    } else {
      await space.server.close();
      assert.throws(() => space.session.activity(), error('session-closed'));
    }
    await space.server.close();
    const protocol = new FakeProtocol();
    const cold = space.open(protocol);
    const reopened = row(cold.session.activity());
    assert.equal(reopened.status, action === 'close' ? 'blocked' : action === 'cancel' ? 'cancelled' : 'completed');
    assert.equal(reopened.activity, action === 'close' ? 'waiting' : 'idle');
    assert.equal(protocol.calls, 0);
    gate.resolve();
  });
}

for (const action of ['complete', 'cancel', 'close'] as const) {
  test(`actual observe wait is waiting while its child tool works through ${action}`, { timeout: 5000 }, async t => {
    const gate = Promise.withResolvers<void>();
    t.after(() => gate.resolve());
    const work = defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, execute: () => gate.promise.then(() => 'done') });
    const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['work'], delegation: {
      maxGeneration: 1, maxChildren: 4, targets: { worker: { model: 'prov/text', instructions: 'Child.', tools: ['work'], end: END } },
    } });
    let main = 0;
    let child = 0;
    const protocol: ProviderProtocol = { stream(request) {
      if (request.payload.messages[0].content.includes('Child.')) return event(child++ === 0 ? tool('work', {}) : end());
      return event([tool('conversation_create', { key: 'child', target: 'worker' }), tool('conversation_observe', { wait: true }), result()][main++]);
    } };
    const space = workspace(t, channel, protocol, () => true, [work]);
    const submission = await space.session.submit('r1', 'go');
    await until(() => { const view = space.session.activity(); return row(view).toolCalls === 2 && view.conversations.some(item => item.generation === 1 && item.activity === 'tool'); });
    const active = space.session.activity();
    assert.equal(row(active).activity, 'waiting');
    assert.equal(row(active).status, 'working');
    assert.equal(row(active, 1).activity, 'tool');
    assert.equal(row(active, 1).status, 'working');
    const childId = row(active, 1).conversationId;
    const scoped = space.session.activity({ conversationId: childId });
    assert.equal(scoped.conversations.length, 1);
    assert.ok(scoped.requests.every(request => request.conversationId === childId));
    assert.equal('investigationRef' in row(active, 1), false);
    if (action === 'complete') {
      gate.resolve();
      assert.equal((await submission.wait()).status, 'completed');
      await space.session.whenIdle();
      assert.ok(space.session.activity().conversations.every(item => item.status === 'completed' && item.activity === 'idle'));
    } else if (action === 'cancel') {
      await space.session.cancel();
      assert.ok(space.session.activity().conversations.every(item => item.status === 'cancelled' && item.activity === 'idle'));
    } else await space.server.close();
    await space.server.close();
    const coldProtocol = new FakeProtocol();
    const cold = space.open(coldProtocol);
    const view = cold.session.activity();
    assert.ok(view.conversations.every(item => item.status === (action === 'close' ? 'blocked' : action === 'cancel' ? 'cancelled' : 'completed')));
    assert.equal(coldProtocol.calls, 0);
    gate.resolve();
  });
}

test('activity metadata reads reject delivery denial, unknown, close and principal mutation with zero writes', async t => {
  let mode = 'idle';
  let reads = 0;
  let session: Session;
  let principal: { namespace: string; id: string };
  const space = workspace(t, gen(), new FakeProtocol(), access => {
    if (access.action !== 'read' || mode === 'idle') return true;
    reads += 1;
    assert.deepEqual(access.sources, []);
    assert.equal('tool' in access, false);
    assert.equal('model' in access, false);
    if (reads === 2) {
      if (mode === 'deny') return false;
      if (mode === 'unknown') return null;
      if (mode === 'mutate') principal.id = 'other';
      if (mode === 'close') void session.close();
    }
    return true;
  });
  ({ session, principal } = space);
  await completed(session);
  const before = space.bytes(session);
  const business = structuredClone(session.journal.records);
  principal.id = 'before-call';
  assert.throws(() => session.activity(), error('forbidden', 403));
  principal.id = PRINCIPAL.id;
  for (const [next, code, status] of [['deny', 'forbidden', 403], ['unknown', 'authorization-unavailable', 503], ['mutate', 'forbidden', 403]] as const) {
    mode = next; reads = 0;
    assert.throws(() => session.activity(), error(code, status));
    assert.equal(reads, 2);
    principal.id = PRINCIPAL.id;
    assert.deepEqual(space.bytes(session), before);
    assert.deepEqual(session.journal.records, business);
  }
  mode = 'close'; reads = 0;
  assert.throws(() => session.activity(), error('session-closed'));
  assert.deepEqual(space.bytes(session), before);
  assert.deepEqual(session.journal.records, business);
});

test('authorization can reenter view and submit while activity retains its original seq and copied scope', async t => {
  let session: Session;
  let enabled = false;
  let entered = false;
  let submitted: ReturnType<Session['submit']> | undefined;
  const options: ActivityQuery = {};
  const { session: opened } = workspace(t, chat(), new FakeProtocol(), access => {
    if (access.action === 'read' && enabled && !entered) {
      entered = true;
      session.view();
      options.conversationId = 'missing';
      submitted = session.submit('new', 'from callback');
    }
    return true;
  });
  session = opened;
  const seq = session.journal.seq;
  enabled = true;
  const view = session.activity(options);
  assert.equal(view.commitSeq, seq);
  assert.equal(row(view).status, 'idle');
  assert.deepEqual(view.requests, []);
  assert.ok(session.journal.seq > seq);
  assert.ok(submitted !== undefined);
  await (await submitted).wait();
});

test('rewind during read preserves branch A, and fixed scope never mixes sibling B', async t => {
  let callback: (() => void) | undefined;
  const { session } = workspace(t, chat(), new FakeProtocol(), access => {
    if (access.action === 'read' && callback !== undefined) { const run = callback; callback = undefined; run(); }
    return true;
  });
  await completed(session, 'a');
  const points = session.safePoints();
  assert.ok(points.branch !== null);
  const original = session.activity();
  const options: ActivityQuery = { branchId: points.branch.branchId, head: points.branch.head };
  callback = () => {
    session.rewind({ operationId: 'fork-b', pointId: points.items[0].pointId, expectedHead: points.branch! });
    options.branchId = 'missing'; options.head = 'missing';
  };
  assert.deepEqual(session.activity(options), original);
  await completed(session, 'b');
  const b = session.activity();
  assert.equal(b.requests.length, 1);
  assert.notEqual(b.requests[0].requestRef, original.requests[0].requestRef);
  const a = session.activity({ branchId: points.branch.branchId, head: points.branch.head });
  assert.equal(a.commitSeq, session.journal.seq);
  assert.deepEqual(a.requests, original.requests);
  assert.equal(row(a).turnId, row(original).turnId);
  assert.notEqual(row(b).turnId, row(a).turnId);
  assert.throws(() => session.activity({ branchId: points.branch!.branchId, head: 'missing' }), error('invalid-head', 400));
});

test('parallel workflow roots expose public refs and count real child and sender ask requests', { timeout: 5000 }, async t => {
  const bStarted = Promise.withResolvers<void>();
  const bGate = Promise.withResolvers<void>();
  const aDone = Promise.withResolvers<void>();
  t.after(() => bGate.resolve());
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1', execute: { configurations: {
      a: { ...configurations.probe, instructions: 'Root A.' }, b: { ...configurations.probe, instructions: 'Root B.' },
      direct: { model: 'prov/text', instructions: 'Direct.' },
    } }, initial: () => ({}),
    delegation: { maxGeneration: 1, maxChildren: 4, targets: { worker: { model: 'prov/text', instructions: 'Child.', end: END } } },
    advance: async (_progress, ctx) => {
      await ctx.request('direct', 'direct', 'go');
      const a = ctx.investigate('a', 'a', 'go').then(value => { aDone.resolve(); return value; });
      const b = ctx.investigate('b', 'b', 'go');
      ctx.finish(await Promise.all([a, b]));
    },
  });
  let aStep = 0;
  const protocol: ProviderProtocol = { async *stream(request) {
    const marker = request.payload.messages[0].content;
    if (marker.includes('Direct.')) { yield result(); return; }
    if (marker.includes('Root B.')) { bStarted.resolve(); await bGate.promise; yield end(); return; }
    if (marker.includes('Child.')) { yield request.payload.tools === undefined ? result('ask answer') : end(); return; }
    aStep += 1;
    if (aStep === 1) yield tool('conversation_create', { key: 'worker', target: 'worker' });
    else if (aStep === 2) yield tool('conversation_observe', { wait: true });
    else if (aStep === 3) {
      const receipt = request.payload.messages.filter(message => message.role === 'tool')
        .map(message => JSON.parse(message.content) as { conversationId?: string }).find(value => value.conversationId !== undefined);
      assert.ok(receipt?.conversationId !== undefined);
      yield tool('conversation_message', { mode: 'ask', conversationId: receipt.conversationId, content: 'answer?' });
    } else yield end();
  } };
  const space = workspace(t, channel, protocol);
  const submission = await space.session.submit('r1', 'go');
  await Promise.all([aDone.promise, bStarted.promise]);
  const before = space.bytes(space.session);
  const view = space.session.activity();
  const roots = view.conversations.filter(item => item.generation === 0);
  assert.equal(roots.length, 2);
  const a = roots.find(item => item.status === 'completed');
  const b = roots.find(item => item.status === 'working');
  assert.ok(a?.investigationRef !== undefined && b?.investigationRef !== undefined);
  assert.equal(a.modelCalls, 5, 'four answer dispatches plus the sender ask');
  assert.equal(a.toolCalls, 4);
  assert.equal(b.modelCalls, 1);
  assert.equal(b.activity, 'model');
  const child = row(view, 1);
  assert.equal(child.parentConversationId, a.conversationId);
  assert.equal(child.modelCalls, 1);
  assert.equal(child.toolCalls, 1);
  assert.equal('investigationRef' in child, false);
  const aUsage = space.session.usage({ requestId: 'r1', investigationRef: a.investigationRef });
  assert.equal(aUsage.totals.attempts, 6);
  assert.equal(aUsage.byPurpose.find(item => item.purpose === 'ask')?.usage.attempts, 1);
  assert.equal(space.session.usage({ requestId: 'r1', investigationRef: b.investigationRef }).totals.attempts, 1);
  assert.equal(space.session.usage().totals.attempts, 8, 'direct request is outside every conversation');
  assert.equal(view.requests.filter(item => item.conversationId === null).length, 1);
  const scoped = space.session.activity({ conversationId: b.conversationId });
  assert.equal(scoped.conversations.length, 1);
  assert.equal(scoped.requests.length, 1);
  assert.equal(scoped.requests[0].status, 'running');
  assert.deepEqual(space.bytes(space.session), before);
  bGate.resolve();
  assert.equal((await submission.wait()).status, 'completed');
  await space.session.whenIdle();
  await space.server.close();
  const coldProtocol = new FakeProtocol();
  const cold = space.open(coldProtocol);
  assert.ok(cold.session.activity().conversations.every(item => item.status === 'completed'));
  assert.equal(coldProtocol.calls, 0);
});

test('real investigation summary contributes its original identity and public root usage count', async t => {
  const fetch = defineTool({ name: 'fetch', description: 'Fetch.', parameters: PARAMETERS, execute: () => 'x'.repeat(6000), toModel: value => value });
  const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
  const channel = defineWorkflowChannel({ name: 'summary', version: '1', execute: { configurations: {
    probe: { ...configurations.probe, tools: ['fetch'] },
  } }, initial: () => ({}), advance: async (_progress, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'Preserve material.')) });
  const script = new ScriptedProtocol([
    ...Array.from({ length: 3 }, (_, at) => ({ toolCalls: [{ id: `fetch-${at}`, name: 'fetch', arguments: '{}' }] })),
    { text: summary }, { toolCalls: [{ id: 'end', name: 'end', arguments: '{"answer":"done"}' }] },
  ]);
  const space = workspace(t, channel, script, () => true, [fetch], 6000);
  await completed(space.session);
  const before = space.bytes(space.session);
  const view = space.session.activity();
  const root = row(view);
  assert.ok(root.investigationRef !== undefined);
  assert.equal(root.modelCalls, 5);
  assert.equal(root.toolCalls, 4);
  assert.equal(view.requests.filter(item => item.purpose === 'summary').length, 1);
  assert.ok(view.requests.every(item => item.conversationId === root.conversationId));
  const usage = space.session.usage({ requestId: 'r1', investigationRef: root.investigationRef });
  assert.equal(usage.totals.attempts, root.modelCalls);
  assert.equal(usage.byPurpose.find(item => item.purpose === 'summary')?.usage.attempts, 1);
  assert.deepEqual(space.bytes(space.session), before);
});

class ManualClock implements Clock {
  time = Date.parse('2026-01-01T00:00:00.000Z');
  timers: { at: number; callback: () => void; cancelled: boolean }[] = [];
  now(): string { return new Date(this.time).toISOString(); }
  callLater(ms: number, callback: () => void): Timer {
    const timer = { at: this.time + ms, callback, cancelled: false };
    this.timers.push(timer);
    return { cancel: () => { timer.cancelled = true; } };
  }
  advance(ms: number): void {
    this.time += ms;
    for (const timer of this.timers.filter(item => !item.cancelled && item.at <= this.time)) {
      timer.cancelled = true; timer.callback();
    }
  }
}

test('loop selects only its active round or latest admitted round while usage retains both', async t => {
  const clock = new ManualClock();
  const previous = useClock(clock);
  t.after(() => useClock(previous));
  const gate = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  t.after(() => gate.resolve());
  let calls = 0;
  const protocol: ProviderProtocol = { async *stream() {
    calls += 1;
    if (calls === 2) { started.resolve(); await gate.promise; }
    yield end();
  } };
  const channel = defineLoopChannel({ name: 'loop', version: '1', intervalMs: 1000,
    execute: { configurations }, initial: () => ({}), advance: async (_progress, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'go')),
  });
  const space = workspace(t, channel, protocol);
  await completed(space.session);
  const first = row(space.session.activity());
  assert.ok(first.investigationRef !== undefined);
  assert.equal(first.status, 'completed');
  assert.equal(first.modelCalls, 1);
  clock.advance(1000);
  await started.promise;
  const active = space.session.activity();
  const second = row(active);
  assert.equal(active.conversations.length, 1);
  assert.notEqual(second.conversationId, first.conversationId);
  assert.notEqual(second.investigationRef, first.investigationRef);
  assert.equal(second.status, 'working');
  assert.equal(second.activity, 'model');
  assert.equal(active.requests.length, 1);
  assert.equal(active.requests[0].conversationId, second.conversationId);
  assert.throws(() => space.session.activity({ conversationId: first.conversationId }), error('conversation-not-found', 404));
  assert.throws(() => space.session.activity({ branchId: 'valid' }), error('unsupported-capability', 400));
  gate.resolve();
  await space.session.whenIdle();
  const recent = space.session.activity();
  assert.equal(recent.conversations.length, 1);
  assert.equal(row(recent).conversationId, second.conversationId);
  assert.equal(row(recent).status, 'completed');
  assert.equal(space.session.usage().totals.attempts, 2);
  await space.server.close();
  const coldProtocol = new FakeProtocol();
  const cold = space.open(coldProtocol);
  assert.deepEqual(cold.session.activity(), recent);
  assert.equal(coldProtocol.calls, 0);
});

test('recovery replaces a root lifecycle while old requests retain their original conversation id', async t => {
  const waiting = Promise.withResolvers<void>();
  let calls = 0;
  const protocol: ProviderProtocol = { async *stream(request, signal) {
    if (request.payload.messages[0].content.includes('Child.')) { yield end(); return; }
    calls += 1;
    if (calls === 1) { yield tool('conversation_create', { key: 'worker', target: 'worker' }); return; }
    waiting.resolve();
    if (!signal.aborted) await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
  } };
  const channel = defineWorkflowChannel({ name: 'recover', version: '1', execute: { configurations }, initial: () => ({}),
    delegation: { maxGeneration: 1, maxChildren: 4, targets: { worker: { model: 'prov/text', instructions: 'Child.', end: END } } },
    advance: async (_progress, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'go')),
  });
  const space = workspace(t, channel, protocol);
  await space.session.submit('r1', 'go');
  await waiting.promise;
  const originalRoot = row(space.session.activity());
  await space.server.close();
  const coldProtocol: ProviderProtocol = { stream: () => event(end()) };
  const cold = space.open(coldProtocol);
  const before = cold.session.activity();
  assert.equal(row(before).status, 'blocked');
  assert.equal(row(before).conversationId, originalRoot.conversationId);
  cold.server.recover();
  const submission = await cold.session.submit('r1', 'ignored');
  assert.equal((await submission.wait()).status, 'completed');
  await cold.session.whenIdle();
  const recovered = cold.session.activity();
  const newRoot = recovered.conversations.find(item => item.generation === 0);
  assert.ok(newRoot !== undefined);
  assert.notEqual(newRoot.conversationId, originalRoot.conversationId);
  assert.notEqual(newRoot.turnId, originalRoot.turnId);
  assert.equal(newRoot.investigationRef, originalRoot.investigationRef);
  assert.ok(recovered.requests.some(item => item.conversationId === originalRoot.conversationId));
  assert.ok(recovered.requests.some(item => item.conversationId === newRoot.conversationId));
  assert.throws(() => cold.session.activity({ conversationId: originalRoot.conversationId }), error('conversation-not-found', 404));
  const child = recovered.conversations.find(item => item.generation === 1);
  assert.ok(child !== undefined);
  assert.equal(child.parentConversationId, originalRoot.conversationId);
});

test('same-boundary runtime is frozen before a metadata callback synchronously cancels the model', async t => {
  const protocol = new PendingProtocol();
  let callback: (() => void) | undefined;
  let cancelled: ReturnType<Session['cancel']> | undefined;
  const { session } = workspace(t, chat(), protocol, access => {
    if (access.action === 'read' && callback !== undefined) { const run = callback; callback = undefined; run(); }
    return true;
  });
  await session.submit('r1', 'go');
  await protocol.started.promise;
  const seq = session.journal.seq;
  callback = () => { cancelled = session.cancel(); };
  const fixed = session.activity();
  assert.equal(fixed.commitSeq, seq);
  assert.equal(fixed.requests[0].status, 'running');
  assert.equal(row(fixed).status, 'working');
  assert.equal(row(fixed).activity, 'model');
  assert.ok(cancelled !== undefined);
  await cancelled;
  assert.equal(row(session.activity()).status, 'cancelled');
});
