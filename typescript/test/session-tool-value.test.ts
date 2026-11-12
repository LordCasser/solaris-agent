/** Public saved-value slices: real Session admission, tools and fixed Journal paths. */
import assert from 'node:assert/strict';
import { randomUUID, createHash } from 'node:crypto';
import fs, { mkdtempSync, readFileSync, rmSync, writeFileSync, mkdirSync, unlinkSync } from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineGenerationChannel, defineWorkflowChannel, defineLoopChannel, defineTool, ServiceError } from '../src/index.js';
import type { ToolValueQuery, ToolValuePage, ToolFact, ToolFactsQuery } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import { artifactsDirOf, digestOf } from '../src/core/tool/evidence.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { FakeProtocol, ScriptedProtocol, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;
const PARAMETERS = { type: 'object', properties: { value: { type: 'string' } } };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const root = { model: 'prov/text', instructions: 'Root.', end: END };
const scope = { requestId: 'r1', conversationId: 'main' };
const error = (code: string, status = 503) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;
const chat = (tools: readonly string[] = ['work']) => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools });
const tool = (execute: (args: unknown) => unknown = args => args, sources: readonly string[] = ['original']) => defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, sources, execute });
const call = (name: string, args: unknown = {}): ModelEvent => ({ type: 'result', text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }] });
const end = () => call('end', { answer: 'done' });
const result = (): ModelEvent => ({ type: 'result', text: 'done', stop: 'stop' });
async function* event(value: ModelEvent): AsyncGenerator<ModelEvent> { yield value; }
const script = (args: unknown = {}) => new ScriptedProtocol([{ toolCalls: [{ id: 'work', name: 'work', arguments: JSON.stringify(args) }] }, { text: 'done' }]);

function workspace(t: TestContext, channel: Channel, protocol: ProviderProtocol, tools: readonly ToolDefinition[] = [tool()], authorize: Authorize = () => true,
  credential = () => 'secret') {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-value-'));
  const servers: Server[] = [];
  const principal = { ...PRINCIPAL };
  const sessionId = randomUUID();
  const open = (nextProtocol = protocol, nextChannel = channel, nextTools = tools) => {
    const server = createAgentServer({ dataDir, channels: [nextChannel], registeredTools: nextTools,
      providers: [{ ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens: 262144, maxOutputTokens: 200 }] }],
      authorize, protocol: nextProtocol, resolveCredential: credential }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: nextChannel.name, sessionId, principal }) as Session };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { ...open(), open, principal, bytes: (session: Session) => readFileSync(session.journal.path) };
}
async function complete(session: Session, requestId = 'r1') {
  assert.equal((await (await session.submit(requestId, 'go')).wait()).status, 'completed');
  await session.whenIdle();
}
function one(session: Session, query: ToolFactsQuery = scope, name = 'work'): ToolFact {
  const found = session.toolFacts(query).items.find(item => item.name === name);
  assert.ok(found !== undefined); return found;
}
function valueQuery(item: ToolFact, field: 'arguments' | 'evidence' = 'evidence', query: ToolFactsQuery = scope): ToolValueQuery {
  return { requestId: query.requestId, ...(query.conversationId !== undefined ? { conversationId: query.conversationId } : { investigationRef: query.investigationRef! }), callRef: item.callRef, field };
}
function collect(session: Session, query: ToolValueQuery, maxBytes = 701): string {
  const texts: string[] = [];
  let offset = 0;
  let address: { bytes: number; sha256: string } | undefined;
  for (;;) {
    const page: ToolValuePage = session.readToolValue({ ...query, offset, maxBytes });
    const current = { bytes: page.bytes, sha256: page.sha256 };
    address ??= current;
    assert.deepEqual(current, address);
    assert.ok(Buffer.byteLength(page.text) <= maxBytes);
    texts.push(page.text);
    if (page.done) {
      assert.equal(page.nextOffset, page.bytes);
      const text = texts.join('');
      assert.equal(Buffer.byteLength(text), page.bytes);
      assert.equal(digestOf(text), page.sha256);
      return text;
    }
    assert.ok(page.nextOffset > offset);
    offset = page.nextOffset;
  }
}

for (const saved of [null, false, 0, '', '界😀"\\\n\t', { z: '界😀', a: ['"\\\n', null, false] }]) {
  test(`inline evidence preserves JSON ${JSON.stringify(saved)}`, async t => {
    const space = workspace(t, chat(), script({ value: 'input' }), [tool(() => saved)]);
    await complete(space.session);
    const fact = one(space.session);
    const before = space.bytes(space.session);
    const query = valueQuery(fact);
    const page = space.session.readToolValue(query);
    const text = JSON.stringify(saved);
    assert.deepEqual(page, { text, nextOffset: Buffer.byteLength(text), done: true, bytes: Buffer.byteLength(text), sha256: digestOf(text) });
    assert.equal(page.bytes, fact.evidence!.ref.bytes);
    assert.equal(page.sha256, fact.evidence!.ref.sha256);
    assert.equal(collect(space.session, query, 5), text);
    assert.deepEqual(space.bytes(space.session), before);
  });
}

for (const length of [4000, 24000]) {
  test(`arguments and evidence continuous chunks match fact refs for ${length} Unicode pairs`, async t => {
    const args = { value: '界😀"\\\n'.repeat(length) };
    const space = workspace(t, chat(), script(args), [tool()]);
    await complete(space.session);
    const fact = one(space.session);
    assert.ok(fact.prepared !== undefined && 'ref' in fact.prepared);
    for (const field of ['arguments', 'evidence'] as const) {
      const query = valueQuery(fact, field);
      const ref: { bytes: number; sha256: string } = field === 'arguments' ? fact.prepared.ref : fact.evidence!.ref;
      const text = collect(space.session, query, 4093);
      assert.equal(text, JSON.stringify(args));
      const page = space.session.readToolValue(query);
      assert.equal(page.bytes, ref.bytes); assert.equal(page.sha256, ref.sha256);
    }
  });
}

test('strict byte offsets reject continuation bytes, round end backward, allow EOF and refuse stalled characters', async t => {
  const { session } = workspace(t, chat(), script(), [tool(() => '界😀x')]);
  await complete(session);
  const query = valueQuery(one(session));
  assert.equal(session.readToolValue({ ...query, maxBytes: 2 }).text, '"');
  assert.equal(session.readToolValue({ ...query, offset: 1, maxBytes: 3 }).text, '界');
  assert.equal(session.readToolValue({ ...query, offset: 4, maxBytes: 4 }).text, '😀');
  for (const offset of [2, 3, 5, 6, 7, 11]) assert.throws(() => session.readToolValue({ ...query, offset }), error('invalid-fact-range', 400));
  for (const [offset, maxBytes] of [[1, 1], [1, 2], [4, 3]]) assert.throws(() => session.readToolValue({ ...query, offset, maxBytes }), error('fact-page-too-small', 400));
  const page = session.readToolValue(query);
  assert.deepEqual(session.readToolValue({ ...query, offset: page.bytes, maxBytes: 1 }), { ...page, text: '', nextOffset: page.bytes, done: true });
  assert.throws(() => session.readToolValue({ ...query, offset: page.bytes + 1 }), error('invalid-fact-range', 400));
});

test('query shape, missing fields, cross-scope and generation retain exact error ordering', async t => {
  let deny = false;
  let materialReads = 0;
  const { session } = workspace(t, chat(), script(), [tool()], access => {
    if (access.action === 'read') { if (access.tool) materialReads++; return !deny; } return true;
  });
  await complete(session);
  const query = valueQuery(one(session));
  for (const input of [null, [], new Date(), {}, { ...query, callRef: '' }, { ...query, requestId: '' }, { ...query, investigationRef: 'x' }, { ...query, cursor: 'x' }]) {
    assert.throws(() => session.readToolValue(input as ToolValueQuery), error('invalid-fact-scope', 400));
  }
  for (const patch of [{ field: 'rawArguments' }, { field: undefined }, { offset: -1 }, { offset: 0.5 }, { offset: null }, { maxBytes: 0 }, { maxBytes: 65537 }, { maxBytes: false }]) {
    assert.throws(() => session.readToolValue({ ...query, ...patch } as ToolValueQuery), error('invalid-fact-range', 400));
  }
  for (const untilCommit of [0, null, 0.5, session.journal.seq + 1]) assert.throws(() => session.readToolValue({ ...query, untilCommit } as ToolValueQuery), error('invalid-commit', 400));
  materialReads = 0;
  for (const patch of [{ callRef: randomUUID() }, { conversationId: 'other' }, { requestId: 'other' }]) assert.throws(() => session.readToolValue({ ...query, ...patch } as ToolValueQuery), error('investigation-forbidden', 403));
  assert.equal(materialReads, 0);
  deny = true;
  assert.throws(() => session.readToolValue(query), error('forbidden', 403));
  assert.throws(() => session.readToolValue({ ...query, callRef: 'unknown' }), error('forbidden', 403));
  const generation = workspace(t, defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Main.' }), new FakeProtocol(), [], access => access.action !== 'read' || !deny).session;
  assert.throws(() => generation.readToolValue(query), error('forbidden', 403));
  deny = false;
  assert.throws(() => generation.readToolValue(query), error('unsupported-capability', 400));
});

test('saved failed/unknown values are readable, missing selected value never falls back to raw or orphan artifact', async t => {
  const space = workspace(t, chat(), script(), [tool(() => { throw new Error('expected failure'); })]);
  await complete(space.session);
  const fact = one(space.session);
  assert.equal(fact.status, 'failed');
  assert.equal(space.session.readToolValue(valueQuery(fact, 'arguments')).text, '{}');
  assert.throws(() => space.session.readToolValue(valueQuery(fact)), error('tool-value-not-found', 404));
  const saved = space.session.journal.records.get(`call:${fact.callRef}`) as object;
  space.session.appendBusiness([{ id: `call:${fact.callRef}`, value: { ...saved, status: 'failed', error: { code: 'result-unknown' }, evidence: { value: null } } }]);
  assert.equal(one(space.session).status, 'unknown');
  assert.equal(space.session.readToolValue(valueQuery(fact)).text, 'null');
  for (const patch of [{ prepared: null }, { prepared: undefined }]) {
    space.session.appendBusiness([{ id: `call:${fact.callRef}`, value: { ...saved, ...patch, evidence: undefined } }]);
    assert.throws(() => space.session.readToolValue(valueQuery(fact, 'arguments')), error('tool-value-not-found', 404));
  }
  const dir = artifactsDirOf(space.session.journal.path); mkdirSync(dir, { recursive: true });
  writeFileSync(join(dir, `${digestOf('"orphan"')}.json`), '"orphan"');
  assert.throws(() => space.session.readToolValue(valueQuery(fact)), error('tool-value-not-found', 404));
});

for (const mode of ['deny', 'unknown', 'map-missing', 'map-corrupt', 'undeclared', 'final-revoke', 'principal', 'close'] as const) {
  test(`current value read ${mode} denies delivery and preserves saved business facts`, async t => {
    let enabled = false;
    let reads = 0;
    let session: Session;
    let principal: { namespace: string; id: string };
    const space = workspace(t, chat(), script({ value: 'private' }), [tool()], access => {
      if (!enabled || access.action !== 'read' || !access.tool) return true;
      reads++;
      if (mode === 'deny' || (mode === 'final-revoke' && reads === 2)) return false;
      if (mode === 'unknown') return null;
      if (mode === 'principal') principal.id = 'changed';
      if (mode === 'close') void session.close();
      return true;
    });
    ({ session, principal } = space);
    await complete(session);
    const query = valueQuery(one(session));
    if (mode.startsWith('map') || mode === 'undeclared') {
      const saved = structuredClone(session.journal.records.get('session')) as Record<string, unknown>;
      if (mode === 'map-missing') delete saved.toolSources;
      else saved.toolSources = mode === 'map-corrupt' ? { work: ['same', 'same'] } : {};
      session.appendBusiness([{ id: 'session', value: saved }]);
    }
    const before = space.bytes(session);
    enabled = true;
    const code = mode === 'map-corrupt' ? 'corrupt-session' : mode === 'unknown' || mode === 'map-missing' || mode === 'undeclared' ? 'authorization-unavailable' : mode === 'close' ? 'session-closed' : 'forbidden';
    assert.throws(() => session.readToolValue(query), error(code, code === 'forbidden' ? 403 : 503));
    principal.id = PRINCIPAL.id;
    assert.deepEqual(space.bytes(session), before);
    if (mode === 'final-revoke') assert.equal(reads, 2);
  });
}

test('preparedRef source-only denial performs zero artifact I/O and actual original prepared is checked after approval', async t => {
  let enabled = false;
  let deny = true;
  const accesses: { tool: unknown; sources: readonly string[] | undefined }[] = [];
  const args = { value: '界😀'.repeat(11000) };
  const space = workspace(t, chat(), script(args), [tool()], access => {
    if (!enabled || access.action !== 'read') return true;
    accesses.push({ tool: access.tool, sources: access.sources });
    return !(deny && access.sources?.includes('original') && access.tool === undefined);
  });
  await complete(space.session);
  const query = valueQuery(one(space.session), 'arguments');
  let reads = 0;
  const original = fs.readFileSync;
  t.mock.method(fs, 'readFileSync', (...args: Parameters<typeof fs.readFileSync>) => { if (String(args[0]).includes('/artifacts/')) reads++; return original(...args); });
  syncBuiltinESMExports();
  try {
    enabled = true;
    assert.throws(() => space.session.readToolValue(query), error('forbidden', 403));
    assert.equal(reads, 0);
    deny = false; accesses.length = 0;
    const page = space.session.readToolValue({ ...query, maxBytes: 1024 });
    assert.equal(page.bytes, Buffer.byteLength(JSON.stringify(args)));
    assert.equal(reads, 1);
    assert.deepEqual(accesses.filter(access => access.tool !== undefined).map(access => access.tool), [{ name: 'work', arguments: args }, { name: 'work', arguments: args }]);
  } finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
});

for (const kind of ['missing', 'digest', 'size', 'utf8', 'json', 'shape'] as const) {
  test(`damaged artifact ${kind} is corrupt-session without writes`, async t => {
    const space = workspace(t, chat(), script({ value: 'x'.repeat(70000) }), [tool()]);
    await complete(space.session);
    const fact = one(space.session);
    const saved = structuredClone(space.session.journal.records.get(`call:${fact.callRef}`)) as { prepared: { preparedRef: string; bytes: number }; evidence: unknown };
    const dir = artifactsDirOf(space.session.journal.path);
    const file = join(dir, `${saved.prepared.preparedRef}.json`);
    if (kind === 'missing') unlinkSync(file);
    if (kind === 'digest') writeFileSync(file, 'changed');
    if (kind === 'size') saved.prepared.bytes--;
    if (kind === 'shape') (saved.prepared as unknown as Record<string, unknown>).extra = true;
    if (kind === 'utf8' || kind === 'json') {
      const bytes = kind === 'utf8' ? Buffer.from([0x22, 0xff, 0x22]) : Buffer.from('{bad}');
      const ref = createHash('sha256').update(bytes).digest('hex');
      writeFileSync(join(dir, `${ref}.json`), bytes);
      saved.prepared = { preparedRef: ref, bytes: bytes.length };
    }
    space.session.appendBusiness([{ id: `call:${fact.callRef}`, value: saved }]);
    const before = space.bytes(space.session);
    assert.throws(() => space.session.readToolValue(valueQuery(fact, 'arguments')), error('corrupt-session'));
    assert.deepEqual(space.bytes(space.session), before);
  });
}

test('reference reads preserve original JSON whitespace and escape bytes rather than re-encoding parsed values', async t => {
  const { session } = workspace(t, chat(), script(), [tool()]);
  await complete(session);
  const fact = one(session);
  const text = ' { "value" : "\\u754c😀" }\n';
  const ref = digestOf(text);
  const dir = artifactsDirOf(session.journal.path); mkdirSync(dir, { recursive: true });
  writeFileSync(join(dir, `${ref}.json`), text);
  const original = session.journal.records.get(`call:${fact.callRef}`) as object;
  session.appendBusiness([{ id: `call:${fact.callRef}`, value: { ...original, prepared: { preparedRef: ref, bytes: Buffer.byteLength(text) }, evidence: { artifactRef: ref, bytes: Buffer.byteLength(text) } } }]);
  for (const field of ['arguments', 'evidence'] as const) {
    assert.equal(collect(session, valueQuery(fact, field), 7), text);
    assert.equal(session.readToolValue(valueQuery(fact, field)).sha256, ref);
  }
});

test('original untilCommit and input branch stay fixed through reentrant append, rewind and cold removal of registry', async t => {
  let hook: (() => void) | undefined;
  const reads: string[][] = [];
  const space = workspace(t, chat(), new ScriptedProtocol([
    { toolCalls: [{ id: 'work', name: 'work', arguments: '{"value":"original"}' }] }, { text: 'done' }, { text: 'later' }, { text: 'branch' },
  ]), [tool()], access => {
    if (access.action === 'read') {
      if (access.tool) reads.push([...(access.sources ?? [])]);
      if (hook) { const callback = hook; hook = undefined; callback(); }
    }
    return true;
  });
  await complete(space.session);
  const fact = one(space.session);
  const query = { ...valueQuery(fact), untilCommit: space.session.journal.seq };
  const expected = space.session.readToolValue(query);
  const mutable = { ...query };
  let submitted: ReturnType<Session['submit']> | undefined;
  hook = () => { mutable.callRef = 'unknown'; submitted = space.session.submit('r2', 'later'); };
  assert.deepEqual(space.session.readToolValue(mutable), expected);
  await (await submitted!).wait(); await space.session.whenIdle();
  const points = space.session.safePoints();
  space.session.rewind({ operationId: 'fork', pointId: points.items[0].pointId, expectedHead: points.branch! });
  await complete(space.session, 'b');
  assert.deepEqual(space.session.readToolValue(query), expected);
  assert.throws(() => space.session.readToolValue({ ...query, requestId: 'b' }), error('investigation-forbidden', 403));
  await space.server.close();
  const coldProtocol = new FakeProtocol();
  const cold = space.open(coldProtocol, chat([]), []);
  reads.length = 0;
  assert.deepEqual(cold.session.readToolValue(query), expected);
  assert.deepEqual(reads, [['original'], ['original']]);
  assert.equal(coldProtocol.calls, 0);
  const beforeValue = cold.session.journal.versions(`call:${fact.callRef}`)[0];
  assert.ok(beforeValue !== undefined);
  assert.throws(() => cold.session.readToolValue({ ...query, untilCommit: beforeValue.commitSeq }), error('tool-value-not-found', 404));
});

test('continuation reads the exact inherited original value and rejects ancestor suffix calls', async t => {
  const channel = defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: { ...root, tools: ['work'] } } },
    initial: () => ({}), advance: async (progress, ctx) => {
      if (progress.saved['1'] === undefined) ctx.save(await ctx.investigate('prefix', 'probe', 'go'));
      else { await ctx.investigate('suffix', 'probe', 'go'); ctx.finish('done'); }
    },
  });
  let steps = 0;
  const protocol: ProviderProtocol = { stream() { return event(++steps % 2 === 1 ? call('work', { value: String(steps) }) : end()); } };
  const space = workspace(t, channel, protocol);
  await complete(space.session, 'A');
  const refs = space.session.activity().conversations.filter(item => item.generation === 0).map(item => item.investigationRef!);
  const prefix = refs.find(ref => ref.endsWith(':prefix'))!;
  const suffix = refs.find(ref => ref.endsWith(':suffix'))!;
  const prefixScope = { requestId: 'A', investigationRef: prefix };
  const prefixFact = one(space.session, prefixScope);
  const suffixFact = one(space.session, { requestId: 'A', investigationRef: suffix });
  const expected = space.session.readToolValue(valueQuery(prefixFact, 'arguments', prefixScope));
  const points = space.session.safePoints();
  const point = points.items.find(item => item.kind === 'workflow-checkpoint')!;
  const b = space.session.rewind({ operationId: 'B', pointId: point.pointId, expectedHead: points.branch! }).branch;
  await (await space.session.continueWorkflow('B', { branchId: b.branchId })).wait(); await space.session.whenIdle();
  const query = valueQuery(prefixFact, 'arguments', { requestId: 'B', investigationRef: prefix });
  assert.deepEqual(space.session.readToolValue(query), expected);
  assert.throws(() => space.session.readToolValue({ ...query, callRef: suffixFact.callRef }), error('investigation-forbidden', 403));
  assert.throws(() => space.session.readToolValue({ ...query, untilCommit: space.session.journal.seq }), error('invalid-commit', 400));
  await space.server.close();
  const cold = space.open(new FakeProtocol());
  assert.deepEqual(cold.session.readToolValue(query), expected);
});

class ManualClock implements Clock {
  time = Date.parse('2026-01-01T00:00:00Z');
  timers: { at: number; callback: () => void; cancelled: boolean }[] = [];
  now() { return new Date(this.time).toISOString(); }
  callLater(ms: number, callback: () => void): Timer {
    const timer = { at: this.time + ms, callback, cancelled: false }; this.timers.push(timer);
    return { cancel: () => { timer.cancelled = true; } };
  }
  advance(ms: number) { this.time += ms; for (const timer of this.timers.filter(item => !item.cancelled && item.at <= this.time)) { timer.cancelled = true; timer.callback(); } }
}

test('loop values remain readable in the original round scope after a later round', async t => {
  const clock = new ManualClock(); const previous = useClock(clock); t.after(() => useClock(previous));
  const channel = defineLoopChannel({ name: 'loop', version: '1', intervalMs: 1000, execute: { configurations: { probe: root } },
    initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'go')) });
  const { session } = workspace(t, channel, { stream: () => event(end()) }, []);
  await complete(session);
  const firstScope = { requestId: 'r1', investigationRef: session.activity().conversations[0].investigationRef! };
  const fact = one(session, firstScope, 'end');
  const query = valueQuery(fact, 'evidence', firstScope);
  const expected = session.readToolValue(query);
  clock.advance(1000); await session.whenIdle();
  const nextId = [...session.inputs.keys()].find(id => id !== 'r1')!;
  assert.deepEqual(session.readToolValue(query), expected);
  assert.throws(() => session.readToolValue({ ...query, requestId: nextId }), error('investigation-forbidden', 403));
});

test('artifact relay value checks its original producer and ignores a later unrelated source', async t => {
  const raw = '界😀'.repeat(3000);
  const ref = digestOf(JSON.stringify(raw));
  let enabled = false; let deny = false;
  const reads: string[] = [];
  const later = defineTool({ name: 'later', description: 'Later.', parameters: PARAMETERS, sources: ['later'], execute: () => 'later' });
  const space = workspace(t, chat(['work', 'later']), new ScriptedProtocol([
    { toolCalls: [{ id: 'source', name: 'work', arguments: '{}' }] },
    { toolCalls: [{ id: 'read', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: ref, offset: 0, limit: 30 }) }] },
    { toolCalls: [{ id: 'late', name: 'later', arguments: '{}' }] }, { text: 'done' },
  ]), [tool(() => raw), later], access => {
    if (!enabled || access.action !== 'read' || !access.tool) return true;
    reads.push(access.tool.name);
    return !access.sources?.includes('later') && !(deny && access.sources?.includes('original'));
  });
  await complete(space.session);
  const relay = one(space.session, scope, 'read_artifact');
  const query = valueQuery(relay);
  enabled = true;
  assert.equal(JSON.parse(space.session.readToolValue(query).text).artifactRef, ref);
  assert.deepEqual(reads, ['read_artifact', 'work', 'read_artifact', 'work']);
  deny = true;
  assert.throws(() => space.session.readToolValue(query), error('forbidden', 403));
});

for (const ask of [false, true]) {
  test(`${ask ? 'ask' : 'observe'} relay value authorizes original material closure before delivery`, { timeout: 5000 }, async t => {
    const parentReady = Promise.withResolvers<void>();
    const childReady = Promise.withResolvers<void>();
    const childRelease = Promise.withResolvers<void>();
    const relayDone = Promise.withResolvers<void>();
    const parentRelease = Promise.withResolvers<void>();
    const endRelease = Promise.withResolvers<void>();
    t.after(() => { childRelease.resolve(); parentRelease.resolve(); endRelease.resolve(); });
    let parent = 0; let child = 0;
    let enabled = false; let deny = false;
    const reads: string[] = [];
    const protocol: ProviderProtocol = { async *stream(request) {
      const messages = request.payload.messages;
      if (messages.at(-2)?.content.startsWith('Answer this inquiry only')) { yield result(); return; }
      if (messages[0].content.includes('Child.')) {
        if (++child === 1) {
          childReady.resolve(); await childRelease.promise;
          const match = /your parent conversation ID is ([^.;\s]+)/.exec(messages[0].content); assert.ok(match);
          yield ask ? call('conversation_message', { mode: 'ask', conversationId: match[1], content: 'what?' }) : call('conversation_observe', { conversationIds: [match[1]] });
        } else { relayDone.resolve(); await endRelease.promise; yield end(); }
        return;
      }
      if (++parent === 1) { yield call('work', { value: 'original' }); return; }
      if (parent === 2) { yield call('conversation_create', { key: 'reader', target: 'reader' }); return; }
      if (parent === 3) { parentReady.resolve(); await parentRelease.promise; yield call('later'); return; }
      yield end();
    } };
    const later = defineTool({ name: 'later', description: 'Later.', parameters: PARAMETERS, sources: ['later'], execute: () => 'late' });
    const channel = defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: { ...root, tools: ['work', 'later'] } } },
      delegation: { maxGeneration: 1, maxChildren: 2, targets: { reader: { model: 'prov/text', instructions: 'Child.', end: END } } },
      initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'go')) });
    const space = workspace(t, channel, protocol, [tool(), later], access => {
      if (!enabled || access.action !== 'read' || !access.tool) return true;
      reads.push(access.tool.name);
      return !access.sources?.includes('later') && !(deny && access.sources?.includes('original'));
    });
    const submission = await space.session.submit('r1', 'go');
    await Promise.all([parentReady.promise, childReady.promise]);
    childRelease.resolve(); await relayDone.promise;
    parentRelease.resolve(); endRelease.resolve();
    assert.equal((await submission.wait()).status, 'completed'); await space.session.whenIdle();
    const queryScope = { requestId: 'r1', investigationRef: space.session.activity().conversations.find(item => item.generation === 0)!.investigationRef! };
    const relay = one(space.session, queryScope, ask ? 'conversation_message' : 'conversation_observe');
    const query = valueQuery(relay, 'evidence', queryScope);
    const before = space.bytes(space.session);
    enabled = true;
    const page = space.session.readToolValue(query);
    assert.equal(reads[0], relay.name); assert.ok(reads.includes('work')); assert.equal(reads.includes('later'), false);
    deny = true;
    assert.throws(() => space.session.readToolValue(query), error('forbidden', 403));
    assert.deepEqual(space.bytes(space.session), before);
    await space.server.close();
    const coldProtocol = new FakeProtocol(); const cold = space.open(coldProtocol);
    assert.throws(() => cold.session.readToolValue(query), error('forbidden', 403));
    deny = false;
    assert.deepEqual(cold.session.readToolValue(query), page); assert.equal(coldProtocol.calls, 0);
  });
}

test('cold value read invokes no model, credential, parse, execute, projection, workflow or recovery callback', async t => {
  let sealed = false; let calls = 0;
  const guard = () => { calls++; if (sealed) throw new Error('unexpected callback in read'); };
  const definition = defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, sources: ['original'],
    parse: args => { guard(); return args; }, execute: args => { guard(); return args; }, toModel: () => { guard(); return 'done'; } });
  let steps = 0;
  const protocol: ProviderProtocol = { async *stream() { guard(); yield ++steps === 1 ? call('work', { value: '界😀'.repeat(13000) }) : end(); } };
  const channel = defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: { ...root, tools: ['work'] } } },
    initial: () => { guard(); return {}; }, advance: async (_p, ctx) => { guard(); ctx.finish(await ctx.investigate('probe', 'probe', 'go')); }, readOutput: value => { guard(); return value; } });
  const space = workspace(t, channel, protocol, [definition], () => true, () => { guard(); return 'secret'; });
  await complete(space.session);
  const queryScope = { requestId: 'r1', investigationRef: space.session.activity().conversations[0].investigationRef! };
  const fact = one(space.session, queryScope);
  const query = valueQuery(fact, 'arguments', queryScope);
  const expected = collect(space.session, query);
  await space.server.close();
  sealed = true;
  const count = calls;
  const cold = space.open();
  const before = space.bytes(cold.session);
  assert.equal(collect(cold.session, query), expected);
  assert.deepEqual(space.bytes(cold.session), before); assert.equal(calls, count);
});

test('false prepared value is present, declared empty sources remain valid, and top-level null evidence is missing', async t => {
  let enabled = false;
  const sources: (readonly string[] | undefined)[] = [];
  const definition = defineTool({ name: 'work', description: 'Any JSON.', parameters: { type: 'object' }, sources: [], execute: () => false });
  const space = workspace(t, chat(), new ScriptedProtocol([{ toolCalls: [{ id: 'w', name: 'work', arguments: '{}' }] }, { text: 'done' }]), [definition], access => {
    if (enabled && access.action === 'read' && access.tool) sources.push(access.sources); return true;
  });
  await complete(space.session);
  const fact = one(space.session);
  const saved = space.session.journal.records.get(`call:${fact.callRef}`) as object;
  // An object schema cannot admit JSON false, so the saved snapshot is the boolean the read must still treat as present.
  space.session.appendBusiness([{ id: `call:${fact.callRef}`, value: { ...saved, prepared: false } }]);
  enabled = true;
  assert.equal(space.session.readToolValue(valueQuery(fact, 'arguments')).text, 'false');
  assert.deepEqual(sources, [[], []]);
  space.session.appendBusiness([{ id: `call:${fact.callRef}`, value: { ...saved, evidence: null } }]);
  assert.throws(() => space.session.readToolValue(valueQuery(fact)), error('tool-value-not-found', 404));
});

test('value entry does not use public facts and preserves metadata-only initial and final denial', async t => {
  let enabled = false; let readCount = 0; let revokeAt = 2;
  const space = workspace(t, chat(), script({ value: 'private' }), [tool()], access => {
    if (enabled && access.action === 'read' && access.tool === undefined) return ++readCount !== revokeAt;
    return true;
  });
  await complete(space.session);
  const query = valueQuery(one(space.session));
  t.mock.method(space.session, 'toolFacts', () => { throw new Error('unexpected public fact recapture'); });
  const before = space.bytes(space.session);
  enabled = true;
  assert.throws(() => space.session.readToolValue(query), error('forbidden', 403));
  readCount = 0; revokeAt = 1;
  assert.throws(() => space.session.readToolValue({ ...query, callRef: 'missing' }), error('forbidden', 403));
  assert.deepEqual(space.bytes(space.session), before);
});
