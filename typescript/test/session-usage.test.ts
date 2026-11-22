/** F11 usage through the public server/session handles, with controlled provider streams. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import {
  createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel,
  defineWorkflowChannel, ModelError, ServiceError,
} from '../src/index.js';
import { usageView } from '../src/core/surface/usage.js';
import type { UsageQuery, UsageView } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const configurations = {
  probe: { model: 'prov/text', instructions: 'Root probe.', end: END },
  direct: { model: 'prov/text', instructions: 'Direct sample.' },
};

function error(code: string, status = 503): (value: unknown) => boolean {
  return value => value instanceof ServiceError && value.code === code && value.status === status;
}

function tool(name: string, args: unknown): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }] };
}

function result(text = 'ok'): ModelEvent {
  return { type: 'result', text, stop: 'stop' };
}

/** Meter existing protocol doubles without changing the execution fixtures. */
class Metered implements ProviderProtocol {
  calls = 0;
  constructor(readonly base: ProviderProtocol, readonly input = 10) {}
  async *stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    for await (const event of this.base.stream(request, signal)) {
      yield event.type === 'result'
        ? { ...event, usage: { input: this.input, output: 0, cacheRead: 0 }, finalFields: ['input', 'output', 'cacheRead'] }
        : event;
    }
  }
}

function workspace(t: TestContext, channel: Channel, protocol: ProviderProtocol, authorize: Authorize = () => true) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-session-usage-'));
  const servers: Server[] = [];
  const principal = { ...PRINCIPAL };
  const sessionId = randomUUID();
  const open = (next: ProviderProtocol = protocol) => {
    const server = createAgentServer({
      dataDir, channels: [channel], providers: [{ ...PROVIDER, models: [...PROVIDER.models, { id: 'worker', contextTokens: 8192, maxOutputTokens: 512 }] }],
      authorize, resolveCredential: () => 'secret', protocol: next,
    }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId, principal }) as Session };
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { ...open(), principal, open, bytes: (session: Session) => readFileSync(session.journal.path) };
}

function generation() {
  return defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.' });
}

/** Every dimension must independently partition the selected attempt set. */
function partitions(view: UsageView): void {
  for (const groups of [view.byModel, view.byOrigin, view.byPurpose]) {
    assert.equal(groups.reduce((sum, group) => sum + group.usage.attempts, 0), view.totals.attempts);
    assert.equal(groups.reduce((sum, group) => sum + (group.usage.tokens.input.observed ?? 0), 0), view.totals.tokens.input.observed ?? 0);
  }
}

async function completed(session: Session, requestId = 'r1'): Promise<void> {
  assert.equal((await (await session.submit(requestId, 'task')).wait()).status, 'completed');
  await session.whenIdle();
}

test('generation usage is inferred from the root handle, reports known zero and cold opens without dispatch', async t => {
  const protocol = new Metered(new FakeProtocol(), 0);
  const space = workspace(t, generation(), protocol);
  const query: UsageQuery = { requestId: 'r1' };
  const empty: UsageView = space.session.usage();
  assert.equal(empty.totals.tokens.total, 0);
  assert.deepEqual([empty.byModel, empty.byOrigin, empty.byPurpose], [[], [], []]);
  await completed(space.session);
  const before = space.bytes(space.session);
  const view = space.session.usage(query);
  assert.equal(view.totals.attempts, 1);
  assert.deepEqual(view.totals.tokens.input, { observed: 0, reportedAttempts: 1, finalAttempts: 1 });
  assert.equal(view.totals.tokens.total, 0);
  assert.deepEqual(view.byOrigin.map(group => group.origin), ['generation']);
  assert.deepEqual(view.byModel.map(group => group.model), ['prov/text']);
  partitions(view);
  assert.deepEqual(space.bytes(space.session), before);
  await space.server.close();
  const cold = new FakeProtocol();
  const reopened = space.open(cold);
  assert.deepEqual(reopened.session.usage(query), view);
  assert.equal(cold.calls, 0);
});

test('failed provider usage remains measurable and missing metrics remain unknown', async t => {
  const protocol: ProviderProtocol = {
    async *stream() {
      yield { type: 'usage', usage: { input: 17, cacheRead: 4 }, finalFields: ['input', 'cacheRead'] };
      throw new ModelError('transport', true);
    },
  };
  const channel = defineInteractiveChannel({ name: 'failed-chat', version: '1', model: 'prov/text', instructions: 'Answer.' });
  const { session } = workspace(t, channel, protocol);
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'failed', code: 'transport', retryable: true });
  const before = structuredClone(session.journal.records);
  const view = session.usage({ requestId: 'r1' });
  assert.equal(view.totals.attempts, 1);
  assert.equal(view.totals.tokens.input.observed, 17);
  assert.equal(view.totals.tokens.output.observed, null);
  assert.equal(view.totals.tokens.total, null);
  assert.equal(view.totals.cache.hitRate, 4 / 17);
  assert.deepEqual(session.journal.records, before);
});

test('usage rejects unknown or empty scope fields and exact root aliases without widening', async t => {
  const { session } = workspace(t, generation(), new FakeProtocol());
  await completed(session);
  const seq = session.journal.seq;
  for (const options of [null, [], new Date(), new Map(), { requestId: '' }, { requestId: null }, { investigationRef: 'x' },
    { from: 1 }, { to: 2 }, { branch: 'x' }, { branchId: 'x' }, { head: 'x' }, { groupBy: 'model' }, { [Symbol('scope')]: 'x' }]) {
    assert.throws(() => session.usage(options as UsageQuery), error('invalid-usage-scope', 400));
  }
  assert.throws(() => session.usage({ requestId: 'missing' }), error('usage-scope-not-found', 404));
  assert.throws(() => session.usage({ requestId: 'r1', investigationRef: 'conversation:main' }), error('usage-scope-not-found', 404));
  assert.equal(session.journal.seq, seq);
});

test('usage uses empty sources, checks current owner and refuses deny, unknown, or close before delivery', async t => {
  let phase: 'idle' | 'deny' | 'unknown' | 'delivery-deny' | 'delivery-unknown' | 'mutate' | 'close' = 'idle';
  let reads = 0;
  let session: Session;
  let principal: { namespace: string; id: string };
  const accesses: Access[] = [];
  const space = workspace(t, generation(), new FakeProtocol(), access => {
    if (access.action !== 'read' || phase === 'idle') return true;
    accesses.push(access);
    assert.deepEqual(access.sources, []);
    assert.equal('model' in access, false);
    assert.equal('tool' in access, false);
    reads += 1;
    if (phase === 'deny' || (phase === 'delivery-deny' && reads === 2)) return false;
    if (phase === 'unknown' || (phase === 'delivery-unknown' && reads === 2)) return null;
    if (phase === 'mutate' && reads === 2) principal.id = 'someone-else';
    if (phase === 'close' && reads === 2) session.journal.close();
    return true;
  });
  ({ session, principal } = space);
  await completed(session);
  const before = space.bytes(session);
  const business = structuredClone(session.journal.records);
  principal.id = 'changed-before-call';
  assert.throws(() => session.usage(), error('forbidden', 403));
  principal.id = PRINCIPAL.id;
  for (const [next, code, status, expectedReads] of [
    ['deny', 'forbidden', 403, 1], ['unknown', 'authorization-unavailable', 503, 1],
    ['delivery-deny', 'forbidden', 403, 2], ['delivery-unknown', 'authorization-unavailable', 503, 2],
    ['mutate', 'forbidden', 403, 2],
  ] as const) {
    phase = next;
    reads = 0;
    assert.throws(() => session.usage(), error(code, status));
    assert.equal(reads, expectedReads);
    principal.id = PRINCIPAL.id;
    assert.deepEqual(space.bytes(session), before);
    assert.deepEqual(session.journal.records, business);
  }
  phase = 'idle';
  // The existing view read still has its original Access shape.
  session.view();
  phase = 'close';
  reads = 0;
  assert.throws(() => session.usage(), error('session-closed'));
  assert.equal(session.journal.closed, true);
  assert.throws(() => session.usage(), error('session-closed'));
  assert.deepEqual(space.bytes(session), before);
  assert.deepEqual(session.journal.records, business);
  assert.ok(accesses.length > 0);
});

test('the initial read callback can submit and change options while the response keeps its fixed input scope and seq', async t => {
  let session: Session;
  let triggered = false;
  let enabled = false;
  let submitted: ReturnType<Session['submit']> | undefined;
  const options: UsageQuery = {};
  const protocol = new FakeProtocol();
  const { session: opened } = workspace(t, generation(), protocol, access => {
    if (access.action === 'read' && enabled && !triggered) {
      triggered = true;
      options.requestId = 'new';
      submitted = session.submit('new', 'created in authorization');
    }
    return true;
  });
  session = opened;
  const seq = session.journal.seq;
  enabled = true;
  const view = session.usage(options);
  assert.deepEqual(view.scope, { channel: 'gen', sessionId: session.sessionId });
  assert.equal(view.snapshot.commitSeq, seq);
  assert.equal(view.totals.attempts, 0);
  assert.ok(session.journal.seq > seq);
  assert.ok(submitted !== undefined);
  await (await submitted).wait();
  assert.equal(session.usage({ requestId: 'new' }).totals.attempts, 1);
});

test('Session.close rejects usage from its first synchronous lifecycle boundary', async t => {
  const { session } = workspace(t, generation(), new FakeProtocol());
  const closing = session.close();
  assert.throws(() => session.usage(), error('session-closed'));
  await closing;
  assert.throws(() => session.usage(), error('session-closed'));
});

test('workflow scope selects direct requests and exact program roots, including sender ask, children and summary', async t => {
  const rootRef = 'conversation:investigation:scan';
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1', execute: { configurations }, initial: () => ({}),
    delegation: { maxGeneration: 2, maxChildren: 4, targets: { worker: { model: 'prov/worker', instructions: 'Child worker.', end: END } } },
    advance: async (_progress, ctx) => {
      await ctx.request('direct', 'direct', 'input');
      await ctx.investigate('scan', 'probe', 'material');
      ctx.finish({ done: true });
    },
  });
  const protocol = new Metered(treeProtocol());
  const space = workspace(t, channel, protocol);
  await completed(space.session);
  const { session } = space;
  const root = session.journal.records.get(rootRef) as { conversationId: string; turnId: string };
  // The summary fixture uses the original request's frozen owner. Existing
  // compaction tests exercise actual summary sampling; this checks scope only.
  const originalEntry = [...session.journal.records].find(([id, value]) => id.startsWith('request:') && (value as { owner: { conversationKey?: string } }).owner.conversationKey === rootRef);
  assert.ok(originalEntry !== undefined);
  const [originalKey, originalValue] = originalEntry;
  const original = originalValue as Record<string, unknown>;
  const rootCall = [...session.journal.records].find(([id, value]) => id.startsWith('call:') && (value as { turnId?: string; requestId?: string }).turnId === root.turnId && (value as { requestId?: string }).requestId === 'r1');
  assert.ok(rootCall !== undefined);
  const rootCallRef = rootCall[0].slice('call:'.length);
  const recallFor = {
    callRef: rootCallRef,
    answerRef: originalKey.slice('request:'.length),
    query: 'test query',
    status: 'matches',
    next: null,
    cap: 4096,
    candidates: [{ ref: 'cand-1', messageId: `message:${root.conversationId}:1`, role: 'tool', index: 1, callRef: rootCallRef }],
  };
  session.journal.append([
    { id: 'request:summary-fixture', value: { ...original, purpose: 'summary', summaryFor: originalKey.slice('request:'.length), messages: { missingBodyArtifact: true } } },
    { id: 'attempt:summary-fixture:1', value: { number: 1, status: 'succeeded', usage: { input: 3, output: 0 }, finalFields: ['input', 'output'] } },
    { id: 'request:recall-fixture', value: { ...original, purpose: 'recall', recallFor, messages: [] } },
    { id: 'attempt:recall-fixture:1', value: { number: 1, status: 'succeeded', usage: { input: 7, output: 2 }, finalFields: ['input', 'output'] } },
    // A frozen recall request without any attempt must not add an attempt to byPurpose.recall.
    { id: 'request:recall-unattempted', value: { ...original, purpose: 'recall', recallFor, messages: [] } },
  ]);
  const input = session.usage({ requestId: 'r1' });
  const investigation = session.usage({ requestId: 'r1', investigationRef: rootRef });
  assert.equal(input.totals.attempts - investigation.totals.attempts, 1, 'only direct request is outside the tree');
  assert.equal(investigation.byPurpose.find(group => group.purpose === 'summary')?.usage.attempts, 1);
  assert.equal(investigation.byPurpose.find(group => group.purpose === 'ask')?.usage.attempts, 1);
  assert.equal(investigation.byPurpose.find(group => group.purpose === 'recall')?.usage.attempts, 1);
  assert.equal(investigation.byPurpose.find(group => group.purpose === 'recall')?.usage.tokens.input.observed, 7);
  assert.equal(investigation.byModel.find(group => group.model === 'prov/worker')?.usage.attempts, 2, 'child answer plus sender ask at target model');
  assert.ok(investigation.byOrigin.some(group => group.origin === 'child-workflow'));
  assert.deepEqual(investigation.scope, { channel: 'flow', sessionId: session.sessionId, requestId: 'r1', investigationRef: rootRef });
  partitions(input);
  partitions(investigation);
  const child = [...session.journal.records.keys()].find(key => key.startsWith('conversation:child:'));
  assert.ok(child !== undefined);
  for (const alias of ['scan', 'conversation:main', child, root.conversationId]) {
    assert.throws(() => session.usage({ requestId: 'r1', investigationRef: alias }), error('usage-scope-not-found', 404));
  }
  const measured = session.journal.snapshot();
  const rejectReference = (key: string, value: unknown) => {
    const broken = structuredClone(measured);
    broken.set(key, value);
    assert.throws(() => usageView(broken, session.journal.seq), error('corrupt-session'));
    assert.throws(() => usageView(broken, session.journal.seq, { requestId: 'r1', investigationRef: rootRef }), error('corrupt-session'));
  };
  rejectReference(originalKey, { ...original, owner: { submissionId: 'missing-input' } });
  rejectReference(originalKey, { ...original, owner: { submissionId: 'r1', turnId: root.turnId, conversationKey: 'conversation:investigation:missing' } });
  rejectReference(originalKey, { ...original, owner: { submissionId: 'r1', turnId: 'wrong-turn', conversationKey: rootRef } });
  const childRecord = measured.get(child) as Record<string, unknown>;
  rejectReference(child, { ...childRecord, parent: { conversationKey: rootRef, conversationId: 'wrong-parent', turnId: root.turnId } });
  const summaryRecord = measured.get('request:summary-fixture') as Record<string, unknown>;
  rejectReference('request:summary-fixture', { ...summaryRecord, owner: { submissionId: 'r1' } });
  rejectReference('request:summary-fixture', { ...summaryRecord, summaryFor: 'missing-source' });
  rejectReference('request:summary-fixture', { ...summaryRecord, summaryFor: 'summary-fixture' });
  const recallRecord = measured.get('request:recall-fixture') as Record<string, unknown>;
  rejectReference('request:recall-fixture', { ...recallRecord, owner: { submissionId: 'r1' } });
  rejectReference('request:recall-fixture', { ...recallRecord, recallFor: { ...recallFor, answerRef: 'missing-answer' } });
  rejectReference('request:recall-fixture', { ...recallRecord, recallFor: { ...recallFor, callRef: 'missing-call' } });
  rejectReference('request:recall-fixture', { ...recallRecord, recallFor: { ...recallFor, candidates: [] } });
  rejectReference('request:recall-fixture', { ...recallRecord, purpose: 'answer' });
  const unrelated = structuredClone(measured);
  unrelated.set('request:unused', { owner: { submissionId: 'missing' } });
  assert.deepEqual(usageView(unrelated, session.journal.seq), session.usage(), 'no-attempt unrelated records are outside the metering read');
  const before = space.bytes(session);
  await space.server.close();
  const cold = new FakeProtocol();
  const reopened = space.open(cold);
  assert.deepEqual(reopened.session.usage({ requestId: 'r1', investigationRef: rootRef }), investigation);
  assert.equal(cold.calls, 0);
  assert.deepEqual(space.bytes(reopened.session), before);
});

/** Real delegation: root creates child, observes it, asks using its returned id, then ends. */
function treeProtocol(gate?: { started: () => void; wait: Promise<void> }): ProviderProtocol {
  let rootStep = 0;
  return {
    async *stream(request) {
      const system = request.payload.messages[0].content;
      if (system.includes('Direct sample.')) { yield result('direct'); return; }
      if (system.includes('Child worker.')) {
        yield request.payload.tools === undefined ? result('ask answer') : tool('end', { answer: 'child answer' });
        return;
      }
      rootStep += 1;
      if (rootStep === 1) {
        gate?.started();
        if (gate !== undefined) await gate.wait;
        yield tool('conversation_create', { key: 'worker', target: 'worker', material: 'help' });
      } else if (rootStep === 2) {
        yield tool('conversation_observe', { wait: true });
      } else if (rootStep === 3) {
        const receipt = request.payload.messages.filter(message => message.role === 'tool')
          .map(message => JSON.parse(message.content) as { conversationId?: string }).find(value => value.conversationId !== undefined);
        assert.ok(receipt?.conversationId !== undefined);
        yield tool('conversation_message', { mode: 'ask', conversationId: receipt.conversationId, content: 'answer?' });
      } else {
        yield system.includes('Root probe.') ? tool('end', { answer: 'root answer' }) : result('main answer');
      }
    },
  };
}

test('claimed steer shares the main turn and canonical children, queued and discarded inputs have empty scope', async t => {
  const started = Promise.withResolvers<void>();
  const gate = Promise.withResolvers<void>();
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Main chat.',
    delegation: { maxGeneration: 1, maxChildren: 4, targets: { worker: { model: 'prov/worker', instructions: 'Child worker.', end: END } } },
  });
  const protocol = new Metered(treeProtocol({ started: started.resolve, wait: gate.promise }));
  let onRead: (() => void) | undefined;
  const space = workspace(t, channel, protocol, access => {
    if (access.action === 'read' && onRead !== undefined) {
      const callback = onRead;
      onRead = undefined;
      callback();
    }
    return true;
  });
  const { session } = space;
  const first = await session.submit('first', 'go');
  await started.promise;
  const steer = await session.submit('steer', 'more', { mode: 'steer' });
  const queued = await session.submit('follow', 'later');
  for (const requestId of ['steer', 'follow']) assert.equal(session.usage({ requestId }).totals.attempts, 0);
  gate.resolve();
  await Promise.all([first.wait(), steer.wait(), queued.wait()]);
  await session.whenIdle();
  const owner = session.usage({ requestId: 'first' });
  const member = session.usage({ requestId: 'steer' });
  assert.equal(owner.totals.attempts, 6);
  assert.deepEqual(member.totals, owner.totals);
  assert.equal(session.usage({ requestId: 'follow' }).totals.attempts, 1);
  assert.equal(session.usage().totals.attempts, 7, 'overlapping input views are never added to the session');
  const childEntry = [...session.journal.records].find(([key]) => key.startsWith('conversation:child:'));
  assert.ok(childEntry !== undefined);
  const child = childEntry[1] as { turnId: string };
  const main = session.journal.records.get('input:first') as { turnId: string };
  assert.notEqual(child.turnId, main.turnId);
  assert.throws(() => session.usage({ requestId: 'first', investigationRef: 'conversation:main' }), error('usage-scope-not-found', 404));
  const old = structuredClone(owner);
  const point = session.safePoints().items[0];
  const branch = session.safePoints().branch;
  assert.ok(branch !== null);
  const capturedSeq = session.journal.seq;
  onRead = () => { session.rewind({ operationId: 'rewind-start', pointId: point.pointId, expectedHead: branch }); };
  const fixed = session.usage({ requestId: 'first' });
  assert.equal(fixed.snapshot.commitSeq, capturedSeq);
  assert.deepEqual(fixed.totals, old.totals);
  assert.ok(session.journal.seq > capturedSeq);
  await completed(session, 'after-rewind');
  assert.equal(session.usage().totals.attempts, 8);
  assert.deepEqual(session.usage({ requestId: 'first' }).totals, old.totals);

  // Existing pending protocol fixture proves that a truly discarded follow-up
  // does not accidentally inherit its predecessor's partial/unknown attempt.
  const pending = new PendingProtocol();
  const discardedSpace = workspace(t, defineInteractiveChannel({ name: 'discard', version: '1', model: 'prov/text', instructions: 'Answer.' }), pending);
  const active = await discardedSpace.session.submit('active', 'go');
  await pending.started.promise;
  const discarded = await discardedSpace.session.submit('discarded', 'never runs');
  await discardedSpace.session.cancel();
  assert.equal((await active.wait()).status, 'cancelled');
  assert.equal((await discarded.wait()).status, 'discarded');
  assert.equal(discardedSpace.session.usage({ requestId: 'discarded' }).totals.attempts, 0);
  assert.equal(discardedSpace.session.usage({ requestId: 'active' }).totals.tokens.input.observed, null);
});

test('recovering the same logical root keeps old root and child consumption after its id and turn change', async t => {
  const rootRef = 'conversation:investigation:scan';
  const waiting = Promise.withResolvers<void>();
  let rootCalls = 0;
  const firstProtocol = new Metered({
    async *stream(request, signal) {
      if (request.payload.messages[0].content.includes('Child worker.')) {
        yield tool('end', { answer: 'child' });
        return;
      }
      rootCalls += 1;
      if (rootCalls === 1) {
        yield tool('conversation_create', { key: 'worker', target: 'worker', material: 'help' });
        return;
      }
      waiting.resolve();
      if (!signal.aborted) await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
    },
  });
  const channel = defineWorkflowChannel({
    name: 'recover-flow', version: '1', execute: { configurations }, initial: () => ({}),
    delegation: { maxGeneration: 1, maxChildren: 4, targets: { worker: { model: 'prov/worker', instructions: 'Child worker.', end: END } } },
    advance: async (_progress, ctx) => ctx.finish(await ctx.investigate('scan', 'probe', 'go')),
  });
  const space = workspace(t, channel, firstProtocol);
  await space.session.submit('r1', 'go');
  await waiting.promise;
  const oldRoot = structuredClone(space.session.journal.records.get(rootRef)) as { conversationId: string; turnId: string };
  await space.server.close();
  const protocol = new Metered(new FakeProtocol({ stop: 'tools', toolCalls: [{ id: 'end', name: 'end', arguments: '{"answer":"new-root"}' }] }));
  const reopened = space.open(protocol);
  assert.equal(protocol.calls, 0, 'cold usage must not recover the root');
  const old = reopened.session.usage({ requestId: 'r1', investigationRef: rootRef });
  assert.ok(old.byOrigin.some(group => group.origin === 'child-workflow'));
  reopened.server.recover();
  const submission = reopened.session.submissions.get('r1');
  assert.ok(submission !== undefined);
  assert.equal((await submission.wait()).status, 'completed');
  await reopened.session.whenIdle();
  const newRoot = reopened.session.journal.records.get(rootRef) as { conversationId: string; turnId: string };
  assert.notEqual(newRoot.conversationId, oldRoot.conversationId);
  assert.notEqual(newRoot.turnId, oldRoot.turnId);
  const view = reopened.session.usage({ requestId: 'r1', investigationRef: rootRef });
  assert.equal(view.totals.attempts, old.totals.attempts + 1);
  assert.equal(view.byOrigin.find(group => group.origin === 'child-workflow')?.usage.attempts,
    old.byOrigin.find(group => group.origin === 'child-workflow')?.usage.attempts);
  assert.deepEqual(reopened.session.usage({ requestId: 'r1' }).totals, view.totals);
  const broken = reopened.session.journal.snapshot();
  const openingKey = `message:${oldRoot.conversationId}:1`;
  broken.set(openingKey, { ...(broken.get(openingKey) as Record<string, unknown>), turnId: 'wrong-original-turn' });
  assert.throws(() => usageView(broken, reopened.session.journal.seq), error('corrupt-session'));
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
    const due = this.timers.filter(timer => !timer.cancelled && timer.at <= this.time);
    for (const timer of due) { timer.cancelled = true; timer.callback(); }
  }
}

test('loop physical scopes retain two same-name investigations and cold reads dispatch nothing', async t => {
  const clock = new ManualClock();
  const previous = useClock(clock);
  t.after(() => useClock(previous));
  const channel = defineLoopChannel({
    name: 'loop', version: '1', intervalMs: 1000,
    execute: { configurations: { ...configurations, other: { ...configurations.probe, model: 'prov/worker' } } }, initial: () => ({}),
    advance: async (progress, ctx) => { ctx.finish(await ctx.investigate('scan', progress.round === 1 ? 'probe' : 'other', 'go')); },
  });
  const protocol = new Metered(new ScriptedProtocol([
    { toolCalls: [{ id: 'end1', name: 'end', arguments: '{"answer":"one"}' }] },
    { toolCalls: [{ id: 'end2', name: 'end', arguments: '{"answer":"two"}' }] },
  ]));
  const space = workspace(t, channel, protocol);
  const { session } = space;
  await completed(session);
  const first = session.usage({ requestId: 'r1', investigationRef: 'conversation:investigation:r1:scan' });
  clock.advance(1000);
  const nextId = `loop-${clock.time}`;
  const next = session.submissions.get(nextId);
  assert.ok(next !== undefined);
  await next.wait();
  await session.whenIdle();
  const second = session.usage({ requestId: nextId, investigationRef: 'conversation:investigation:r2:scan' });
  assert.equal(first.totals.attempts, 1);
  assert.equal(second.totals.attempts, 1);
  assert.deepEqual(first.byModel.map(group => group.model), ['prov/text']);
  assert.deepEqual(second.byModel.map(group => group.model), ['prov/worker']);
  assert.equal(session.usage().totals.attempts, 2);
  assert.deepEqual(session.usage().byOrigin.map(group => group.origin), ['loop-round']);
  assert.throws(() => session.usage({ requestId: nextId, investigationRef: 'conversation:investigation:r1:scan' }), error('usage-scope-not-found', 404));
  assert.throws(() => session.usage({ requestId: 'r1', investigationRef: 'scan' }), error('usage-scope-not-found', 404));
  await space.server.close();
  const cold = new FakeProtocol();
  const reopened = space.open(cold);
  assert.equal(reopened.session.usage().totals.attempts, 2);
  assert.equal(reopened.session.usage({ requestId: 'r1' }).totals.attempts, 1);
  assert.equal(cold.calls, 0);
});

test('a program root with no model dispatch is a real empty scope; pure workflows stay zero', async t => {
  let session: Session;
  let openingView: UsageView | undefined;
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1', execute: { configurations }, initial: () => ({}),
    advance: async (_progress, ctx) => { ctx.finish(await ctx.investigate('scan', 'probe', 'go')); },
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: 'end', name: 'end', arguments: '{"answer":"ok"}' }] }]);
  let capturing = false;
  const space = workspace(t, channel, protocol, access => {
    if (access.action === 'read' && !capturing && openingView === undefined && session?.journal.records.has('conversation:investigation:scan')) {
      capturing = true;
      openingView = session.usage({ requestId: 'r1', investigationRef: 'conversation:investigation:scan' });
      capturing = false;
    }
    return true;
  });
  session = space.session;
  await completed(session);
  assert.ok(openingView !== undefined);
  assert.equal(openingView.totals.attempts, 0);
  assert.equal(openingView.totals.tokens.total, 0);
  assert.equal(session.usage({ requestId: 'r1', investigationRef: 'conversation:investigation:scan' }).totals.attempts, 1);
  const pure = defineWorkflowChannel({ name: 'pure', version: '1', execute: { configurations }, initial: () => ({}), advance: (_progress, ctx) => ctx.finish({ done: true }) });
  const noModel = new FakeProtocol();
  const empty = workspace(t, pure, noModel).session;
  await completed(empty);
  assert.equal(empty.usage({ requestId: 'r1' }).totals.tokens.total, 0);
  assert.equal(noModel.calls, 0);
});

test('damaged attempts, frozen owners and overflow reject the read without changing the business terminal', async t => {
  const space = workspace(t, generation(), new Metered(new FakeProtocol()));
  const { session } = space;
  await completed(session);
  const [requestKey, request] = [...session.journal.records].find(([key]) => key.startsWith('request:')) as [string, Record<string, unknown>];
  const [attemptKey, attempt] = [...session.journal.records].find(([key]) => key.startsWith('attempt:')) as [string, Record<string, unknown>];
  const terminal = structuredClone(session.journal.records.get('input:r1'));
  const rejectRead = (code: string) => {
    const seq = session.journal.seq;
    const bytes = space.bytes(session);
    assert.throws(() => session.usage(), error(code));
    assert.equal(session.journal.seq, seq);
    assert.deepEqual(space.bytes(session), bytes);
    assert.deepEqual(session.journal.records.get('input:r1'), terminal);
  };
  // A standalone legacy body lets the reader validate the key/number mismatch.
  const { responseRef: _responseRef, ...standaloneAttempt } = attempt;
  for (const replacement of [
    { ...attempt, usage: { input: -1 } },
    { ...attempt, usage: { input: 1, cacheRead: 2 }, finalFields: ['input', 'cacheRead'] },
    { ...standaloneAttempt, number: 2 },
  ]) {
    session.journal.append([{ id: attemptKey, value: replacement }]);
    rejectRead('corrupt-session');
  }
  session.journal.append([{ id: attemptKey, value: attempt }, { id: requestKey, value: { ...request, owner: {} } }]);
  rejectRead('corrupt-session');
  session.journal.append([
    { id: requestKey, value: request },
    { id: attemptKey, value: { ...attempt, usage: { input: Number.MAX_SAFE_INTEGER, output: 1 }, finalFields: ['input', 'output'] } },
  ]);
  rejectRead('usage-overflow');
  session.journal.append([{ id: attemptKey, value: attempt }]);
  const identity = session.journal.snapshot().get('session') as Record<string, unknown>;
  for (const owner of [undefined, null, { id: 'alice' }, { namespace: 'test', id: 1 }]) {
    session.journal.append([{ id: 'session', value: { ...identity, owner } }]);
    rejectRead('corrupt-session');
  }
});
