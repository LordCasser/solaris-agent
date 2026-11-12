/** Public numeric context reads use original activity request refs and metadata rights. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import fs, { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineWorkflowChannel, defineLoopChannel, defineTool, ServiceError } from '../src/index.js';
import type { ContextBudgetView } from '../src/index.js';
import { contextBudgetView } from '../src/core/surface/context.js';
import type { Channel } from '../src/definitions/channel.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { ModelEvent, ModelRequest, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;
const error = (code: string, status = 503) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const root = { model: 'prov/text', instructions: 'Root.', end: END };
const gen = () => defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Main 界😀', sampling: { maxOutputTokens: 111 } });
const chat = () => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main 界😀' });
const text = (value = 'done'): ModelResult => ({ text: value, stop: 'stop' });
const call = (name: string, args: unknown = {}): ModelResult => ({ text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }] });
async function* event(value: ModelResult): AsyncGenerator<ModelEvent> { yield { type: 'result', ...value }; }
class Script implements ProviderProtocol {
  calls = 0;
  constructor(private readonly outcomes: ModelResult[]) {}
  async *stream() { this.calls++; const result = this.outcomes.shift(); assert.ok(result); yield { type: 'result' as const, ...result }; }
}
function workspace(t: TestContext, channel: Channel = gen(), protocol: ProviderProtocol = new FakeProtocol(), authorize: Authorize = () => true,
  tools: ReturnType<typeof defineTool>[] = [], credential = () => 'secret') {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-context-')); const servers: Server[] = []; const sessionId = randomUUID(); const principal = { ...PRINCIPAL };
  const open = (next = protocol, nextChannel = channel, window = 6000, nextTools = tools, modelId = 'text') => {
    const server = createAgentServer({ dataDir, channels: [nextChannel], registeredTools: nextTools,
      providers: [{ ...PROVIDER, models: [{ id: modelId, contextTokens: window, maxOutputTokens: 200 }] }], authorize, resolveCredential: credential, protocol: next }) as AgentServer;
    servers.push(server); return { server, session: server.createSession({ channel: nextChannel.name, sessionId, principal }) as Session };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { ...open(), open, principal, bytes: (session: Session) => readFileSync(session.journal.path) };
}
async function complete(session: Session, requestId = 'r1', content = '界😀 input') {
  assert.equal((await (await session.submit(requestId, content)).wait()).status, 'completed'); await session.whenIdle();
}
function refs(session: Session): string[] { return session.activity().requests.map(request => request.requestRef); }
function original(session: Session, ref: string): Record<string, unknown> { return structuredClone(session.journal.snapshot().get(`request:${ref}`)) as Record<string, unknown>; }
function replace(session: Session, ref: string, value: unknown) { session.journal.append([{ id: `request:${ref}`, value }]); }
function assertFrozen(session: Session, ref: string) {
  const view = session.context(ref); const request = original(session, ref);
  const budget = request.contextBudget as { contextTokens: number; estimatedInputTokens: number; reservedOutputTokens: number; headroomTokens: number };
  assert.deepEqual(view, { sessionId: session.sessionId, requestRef: ref, commitSeq: session.journal.seq, model: request.model,
    ...budget, remainingInputTokens: Math.max(0, budget.contextTokens - budget.estimatedInputTokens - budget.reservedOutputTokens - budget.headroomTokens) });
  return view;
}

for (const kind of ['generation', 'interactive', 'workflow', 'loop'] as const) {
  test(`public ${kind} activity requestRef reads its frozen numbers with metadata-only rights`, async t => {
    const channel = kind === 'generation' ? gen() : kind === 'interactive' ? chat()
      : kind === 'workflow' ? defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { direct: root } }, initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.request('direct', 'direct', 'go')) })
      : defineLoopChannel({ name: 'loop', version: '1', intervalMs: 3600000, execute: { configurations: { probe: root } }, initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'go')) });
    const protocol = new Script([kind === 'loop' ? call('end', { answer: 'done' }) : text()]); let reading = false; let checks = 0;
    const space = workspace(t, channel, protocol, access => {
      if (reading && access.action === 'read') {
        checks++; assert.deepEqual(access.sources, []); assert.equal('model' in access, false); assert.equal('tool' in access, false);
      } return true;
    });
    await complete(space.session); const ref = refs(space.session)[0]; const before = space.bytes(space.session); reading = true;
    const view = assertFrozen(space.session, ref); assert.equal(checks, 2); assert.equal(view.contextTokens, 6000);
    assert.deepEqual(space.bytes(space.session), before); assert.equal(protocol.calls, 1);
    view.estimatedInputTokens = 1; assert.notEqual(space.session.context(ref).estimatedInputTokens, 1);
  });
}

test('request refs are nonempty opaque strings, unknown is 404 after current base read', async t => {
  let decision: boolean | null = true; let count = 0;
  const { session } = workspace(t, gen(), new FakeProtocol(), access => { if (access.action === 'read') { count++; return decision; } return true; });
  for (const ref of ['', null, undefined, 1, {}, []]) assert.throws(() => session.context(ref as string), error('invalid-context-scope', 400));
  assert.equal(count, 0);
  for (const ref of ['opaque / reference', ' ', '字😀', 'input:abc']) assert.throws(() => session.context(ref), error('request-not-found', 404));
  await complete(session); const known = refs(session)[0];
  for (const next of [false, null]) {
    decision = next;
    for (const ref of [known, 'unknown']) assert.throws(() => session.context(ref), error(next === false ? 'forbidden' : 'authorization-unavailable', next === false ? 403 : 503));
  }
  decision = true; session.journal.close(); count = 0;
  for (const ref of ['', null, undefined, 1, {}, []]) assert.throws(() => session.context(ref as string), error('invalid-context-scope', 400));
  assert.equal(count, 0);
  for (const ref of [known, 'unknown']) assert.throws(() => session.context(ref), error('session-closed'));
  assert.equal(count, 0);
});

test('legacy absent/null/partial budget preserves unknowns and only original output may fill O', async t => {
  const { session } = workspace(t); await complete(session); const ref = refs(session)[0]; const source = original(session, ref);
  const cases: { budget?: unknown; output?: unknown; expected: (number | null)[] }[] = [
    { expected: [null, null, 111, null, null] }, { budget: null, expected: [null, null, 111, null, null] },
    { budget: {}, expected: [null, null, 111, null, null] },
    { budget: { contextTokens: 1000, estimatedInputTokens: 0, headroomTokens: 0 }, expected: [1000, 0, 111, 0, 889] },
    { budget: { contextTokens: null, estimatedInputTokens: null, reservedOutputTokens: null, headroomTokens: null }, output: null, expected: [null, null, null, null, null] },
    { budget: { contextTokens: 100, estimatedInputTokens: 500, reservedOutputTokens: 111, headroomTokens: 0 }, expected: [100, 500, 111, 0, 0] },
    { budget: { contextTokens: 1000, estimatedInputTokens: 10, reservedOutputTokens: 5, headroomTokens: 3 }, output: null, expected: [1000, 10, 5, 3, 982] },
  ];
  for (const entry of cases) {
    const request: Record<string, unknown> = { ...source, maxOutputTokens: Object.hasOwn(entry, 'output') ? entry.output : source.maxOutputTokens };
    if (Object.hasOwn(entry, 'budget')) request.contextBudget = entry.budget; else delete request.contextBudget;
    replace(session, ref, request); const view = session.context(ref);
    assert.deepEqual([view.contextTokens, view.estimatedInputTokens, view.reservedOutputTokens, view.headroomTokens, view.remainingInputTokens], entry.expected);
  }
});

test('malformed known budget numbers/objects and inconsistent output reservation are corrupt', async t => {
  const { session } = workspace(t); await complete(session); const ref = refs(session)[0]; const source = original(session, ref);
  for (const budget of [false, [], 'budget', 1]) {
    replace(session, ref, { ...source, contextBudget: budget }); assert.throws(() => session.context(ref), error('corrupt-session'));
  }
  for (const field of ['contextTokens', 'estimatedInputTokens', 'reservedOutputTokens', 'headroomTokens']) {
    for (const value of [true, false, 1.5, -1, Number.MAX_SAFE_INTEGER + 1, '2', {}, []]) {
      replace(session, ref, { ...source, contextBudget: { [field]: value } }); assert.throws(() => session.context(ref), error('corrupt-session'));
    }
  }
  for (const field of ['contextTokens', 'reservedOutputTokens']) {
    replace(session, ref, { ...source, contextBudget: { [field]: 0 } }); assert.throws(() => session.context(ref), error('corrupt-session'));
  }
  for (const value of [true, 0, -1, 0.5, Number.MAX_SAFE_INTEGER + 1, '111']) {
    replace(session, ref, { ...source, maxOutputTokens: value, contextBudget: null }); assert.throws(() => session.context(ref), error('corrupt-session'));
  }
  replace(session, ref, { ...source, contextBudget: { reservedOutputTokens: 112 } }); assert.throws(() => session.context(ref), error('corrupt-session'));
});

test('selected request identity/model/owner damage is rejected after base read and no attempt is required', async t => {
  let deny = false;
  const space = workspace(t, gen(), new FakeProtocol(), access => access.action !== 'read' || !deny);
  const { session } = space;
  await complete(session); const ref = refs(session)[0]; const source = original(session, ref);
  // Context reads only request metadata; omit the response body so its codec does not reject identity damage before the reader.
  delete source.result;
  const terminal = session.journal.snapshot().get('input:r1');
  const readWithoutWrites = (read: () => void) => {
    const seq = session.journal.seq; const before = space.bytes(session);
    read();
    assert.equal(session.journal.seq, seq); assert.deepEqual(space.bytes(session), before);
    assert.deepEqual(session.journal.snapshot().get('input:r1'), terminal);
  };
  for (const patch of [{ requestRef: 'different' }, { model: '' }, { model: false }, { owner: null }, { owner: {} }, { owner: { submissionId: 'unknown' } },
    { owner: { submissionId: 'r1', turnId: 'main' } }, { purpose: 'summary', summaryFor: ref }, { purpose: 'summary', summaryFor: 'missing' }]) {
    replace(session, ref, { ...source, ...patch });
    readWithoutWrites(() => {
      deny = true; assert.throws(() => session.context(ref), error('forbidden', 403));
      deny = false; assert.throws(() => session.context(ref), error('corrupt-session'));
    });
  }
  replace(session, ref, { ...source, requestRef: ref }); readWithoutWrites(() => { assertFrozen(session, ref); });
  const unattempted = 'opaque-unattempted'; replace(session, unattempted, source);
  readWithoutWrites(() => { assert.equal(session.context(unattempted).requestRef, unattempted); });
  // Unrelated damaged attempts must not turn context into a usage aggregation.
  session.journal.append([{ id: 'attempt:unrelated:1', value: false }]); readWithoutWrites(() => { assertFrozen(session, ref); });
});

for (const mode of ['revoke', 'unknown', 'principal', 'close'] as const) {
  test(`final metadata ${mode} refuses buffered budget with zero writes`, async t => {
    let enabled = false; let reads = 0;
    const space = workspace(t, gen(), new FakeProtocol(), access => {
      if (!enabled || access.action !== 'read') return true;
      if (++reads === 2) {
        if (mode === 'revoke') return false;
        if (mode === 'unknown') return null;
        if (mode === 'principal') space.principal.id = 'other';
        if (mode === 'close') space.session.journal.close();
      } return true;
    });
    await complete(space.session); const ref = refs(space.session)[0]; const before = space.bytes(space.session); enabled = true;
    const code = mode === 'unknown' ? 'authorization-unavailable' : mode === 'close' ? 'session-closed' : 'forbidden';
    assert.throws(() => space.session.context(ref), error(code, code === 'forbidden' ? 403 : 503));
    space.principal.id = PRINCIPAL.id; assert.deepEqual(space.bytes(space.session), before);
  });
}

test('metadata read reentry appends and rewinds while response keeps original physical seq and basis', async t => {
  let hook: (() => void) | undefined;
  const space = workspace(t, chat(), new FakeProtocol(), access => { if (access.action === 'read' && hook) { const action = hook; hook = undefined; action(); } return true; });
  await complete(space.session); const ref = refs(space.session)[0]; const originalView = space.session.context(ref);
  let submitted: ReturnType<Session['submit']> | undefined;
  hook = () => { submitted = space.session.submit('new', 'append'); };
  assert.deepEqual(space.session.context(ref), originalView); await (await submitted!).wait(); await space.session.whenIdle();
  const points = space.session.safePoints(); const beforeRewind = space.session.context(ref);
  hook = () => { space.session.rewind({ operationId: 'fork', pointId: points.items[0].pointId, expectedHead: points.branch! }); };
  assert.deepEqual(space.session.context(ref), beforeRewind);
  await complete(space.session, 'onB');
  assert.deepEqual({ ...space.session.context(ref), commitSeq: originalView.commitSeq }, originalView);
});

test('summary and replacement public refs preserve independent budget bases and observed usage never overwrites E', async t => {
  const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
  const protocol = new Script([text('a'.repeat(12000)), text(summary), text('done')]);
  const space = workspace(t, chat(), protocol); await complete(space.session, 'first', 'q1'); await complete(space.session, 'second', 'u'.repeat(6000));
  const activity = space.session.activity(); const views = activity.requests.map(request => assertFrozen(space.session, request.requestRef));
  const summaryRef = activity.requests.find(request => request.purpose === 'summary')!.requestRef;
  const summaryView = space.session.context(summaryRef); const sourceRef = original(space.session, summaryRef).summaryFor as string;
  const replacementRef = activity.requests.find(request => original(space.session, request.requestRef).replaces === sourceRef)!.requestRef;
  assert.ok(space.session.context(sourceRef).estimatedInputTokens! > space.session.context(replacementRef).estimatedInputTokens!);
  const attempt = space.session.journal.snapshot().get(`attempt:${replacementRef}:1`) as object;
  space.session.journal.append([{ id: `attempt:${replacementRef}:1`, value: { ...attempt, usage: { input: 999999, output: 1 }, finalFields: ['input', 'output'] } }]);
  assert.equal(space.session.context(summaryRef).estimatedInputTokens, summaryView.estimatedInputTokens);
  assert.equal(space.session.context(replacementRef).estimatedInputTokens, views.find(view => view.requestRef === replacementRef)!.estimatedInputTokens);
  const malformed = original(space.session, summaryRef); replace(space.session, summaryRef, { ...malformed, owner: { submissionId: 'missing' } });
  assert.throws(() => space.session.context(summaryRef), error('corrupt-session'));
});

test('shared steer, child and sender ask request ownership remains native and numerical', async t => {
  let main = 0; let child = 0;
  const held = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>(); t.after(() => release.resolve());
  const protocol: ProviderProtocol = { async *stream(request) {
    const messages = request.payload.messages;
    if (messages.at(-2)?.content.startsWith('Answer this inquiry only')) { yield { type: 'result', ...text('answer') }; return; }
    if (messages[0].content.includes('Child.')) { child++; yield { type: 'result', ...call('end', { answer: 'nested' }) }; return; }
    main++;
    if (main === 1) { yield { type: 'result', ...call('conversation_create', { key: 'child', target: 'worker' }) }; return; }
    if (main === 2) { yield { type: 'result', ...call('conversation_observe', { wait: true }) }; return; }
    if (main === 3) {
      const childId = /"conversationId":"([^"]+)"/.exec(messages.find(message => message.role === 'tool' && message.content.includes('conversationId'))!.content)![1];
      yield { type: 'result', ...call('conversation_message', { mode: 'ask', conversationId: childId, content: 'what?' }) }; return;
    }
    if (main === 4) { held.resolve(); await release.promise; }
    yield { type: 'result', ...text() };
  } };
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', delegation: {
    maxGeneration: 1, maxChildren: 2, targets: { worker: { model: 'prov/text', instructions: 'Child.', end: END } },
  } });
  const { session } = workspace(t, channel, protocol);
  const first = await session.submit('r1', 'go'); await held.promise; const steer = await session.submit('steer', 'same', { mode: 'steer' });
  release.resolve(); await Promise.all([first.wait(), steer.wait()]); await session.whenIdle();
  const requests = session.activity().requests;
  assert.ok(requests.some(request => request.origin === 'child-interactive')); assert.ok(requests.some(request => request.purpose === 'ask')); assert.ok(child);
  for (const request of requests) assertFrozen(session, request.requestRef);
});

class ManualClock implements Clock {
  time = Date.parse('2026-01-01T00:00:00Z'); timers: { at: number; callback: () => void; cancelled: boolean }[] = [];
  now() { return new Date(this.time).toISOString(); }
  callLater(ms: number, callback: () => void): Timer { const timer = { at: this.time + ms, callback, cancelled: false }; this.timers.push(timer); return { cancel: () => { timer.cancelled = true; } }; }
  advance(ms: number) { this.time += ms; for (const timer of this.timers.filter(item => !item.cancelled && item.at <= this.time)) { timer.cancelled = true; timer.callback(); } }
}

test('loop old round and recovered workflow requests retain original physical ownership', async t => {
  const clock = new ManualClock(); const prior = useClock(clock); t.after(() => useClock(prior));
  const channel = defineLoopChannel({ name: 'loop', version: '1', intervalMs: 1000, execute: { configurations: { probe: root } }, initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'go')) });
  const space = workspace(t, channel, { stream: () => event(call('end', { answer: 'done' })) });
  await complete(space.session); const oldRef = refs(space.session)[0]; const old = space.session.context(oldRef);
  clock.advance(1000); await space.session.whenIdle(); assert.notEqual(refs(space.session)[0], oldRef);
  assert.deepEqual({ ...space.session.context(oldRef), commitSeq: old.commitSeq }, old);
  const workflow = defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: root } }, initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'go')) });
  const pending = new PendingProtocol(); const flow = workspace(t, workflow, pending);
  await flow.session.submit('r1', 'go'); await pending.started.promise; const beforeRef = refs(flow.session)[0]; const before = flow.session.context(beforeRef);
  await flow.server.close(); const cold = flow.open({ stream: () => event(call('end', { answer: 'done' })) });
  cold.server.recover(); await (await cold.session.submit('r1', 'ignored')).wait(); await cold.session.whenIdle();
  assert.deepEqual({ ...cold.session.context(beforeRef), commitSeq: before.commitSeq }, before);
});

test('cold removed tools/new catalog need no artifacts, credential, protocol, callback, clock or recover', async t => {
  let sealed = false; let callbacks = 0;
  const guard = () => { callbacks++; if (sealed) throw new Error('unexpected callback'); };
  const work = defineTool({ name: 'work', description: 'Work.', parameters: { type: 'object' }, sources: ['private'], parse: args => { guard(); return args; }, execute: args => { guard(); return args; }, toModel: () => { guard(); return 'done'; } });
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['work'] });
  const protocol = new Script([call('work', { value: '界😀'.repeat(12000) }), text()]);
  let reading = false;
  const space = workspace(t, channel, protocol, access => !reading || access.action !== 'read' || access.tool === undefined && access.sources?.length === 0, [work], () => { guard(); return 'secret'; });
  await complete(space.session); const known = refs(space.session); const expected = known.map(ref => space.session.context(ref)); await space.server.close();
  sealed = true; const count = callbacks; const coldProtocol = new FakeProtocol();
  const newChannel = defineInteractiveChannel({ name: 'chat', version: '2', model: 'prov/replacement', instructions: 'New deployment.' });
  const cold = space.open(coldProtocol, newChannel, 9999, [], 'replacement'); const before = space.bytes(cold.session); reading = true;
  t.mock.method(cold.session, 'recover', () => { throw new Error('unexpected recovery'); });
  let artifactReads = 0; const originalRead = fs.readFileSync;
  t.mock.method(fs, 'readFileSync', (...args: Parameters<typeof fs.readFileSync>) => { if (String(args[0]).includes('/artifacts/')) artifactReads++; return originalRead(...args); }); syncBuiltinESMExports();
  const previous = useClock({ now() { throw new Error('unexpected clock'); }, callLater() { throw new Error('unexpected timer'); } });
  try { assert.deepEqual(known.map(ref => cold.session.context(ref)), expected); }
  finally { useClock(previous); t.mock.restoreAll(); syncBuiltinESMExports(); }
  assert.equal(artifactReads, 0); assert.equal(callbacks, count); assert.equal(coldProtocol.calls, 0); assert.deepEqual(space.bytes(cold.session), before);
});

test('pure projection never reads request body, materials, attempts or non-JSON basis objects', () => {
  const request: Record<string, unknown> = { model: 'model/original', owner: { submissionId: 'r' }, maxOutputTokens: 10, contextBudget: { contextTokens: 100, estimatedInputTokens: 5, headroomTokens: 0 } };
  for (const key of ['messages', 'tools', 'prepared', 'response', 'result']) Object.defineProperty(request, key, { get() { throw new Error(`unexpected ${key}`); } });
  const records = new Map<string, unknown>([['session', { sessionId: 's' }], ['input:r', { requestId: 'r', status: 'accepted' }], ['request:opaque', request], ['attempt:bad', false]]);
  assert.equal(contextBudgetView(records, 1, 'opaque').remainingInputTokens, 85);
  for (const value of [new Date(), new Map(), Object.create({ contextTokens: 100 })]) {
    request.contextBudget = value; assert.throws(() => contextBudgetView(records, 1, 'opaque'), error('corrupt-session'));
  }
  request.contextBudget = { contextTokens: undefined, estimatedInputTokens: undefined, reservedOutputTokens: undefined, headroomTokens: undefined };
  assert.deepEqual(contextBudgetView(records, 1, 'opaque'), { sessionId: 's', requestRef: 'opaque', commitSeq: 1, model: 'model/original', contextTokens: null, estimatedInputTokens: null, reservedOutputTokens: 10, headroomTokens: null, remainingInputTokens: null });
  request.contextBudget = { contextTokens: Number.MAX_SAFE_INTEGER, estimatedInputTokens: 0, headroomTokens: 0 }; request.maxOutputTokens = undefined;
  assert.equal(contextBudgetView(records, 1, 'opaque').remainingInputTokens, null);
  request.contextBudget = { contextTokens: Number.MAX_SAFE_INTEGER, estimatedInputTokens: 0, reservedOutputTokens: 1, headroomTokens: 0 };
  assert.equal(contextBudgetView(records, 1, 'opaque').remainingInputTokens, Number.MAX_SAFE_INTEGER - 1);
  for (const value of [NaN, Infinity, -Infinity]) {
    request.contextBudget = { estimatedInputTokens: value };
    assert.throws(() => contextBudgetView(records, 1, 'opaque'), error('corrupt-session'));
  }
});
