/** F11 public fact pages use real Session admission, tools and Journal snapshots. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import fs, { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import {
  createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel,
  defineTool, defineWorkflowChannel, ServiceError,
} from '../src/index.js';
import type { ToolFactsQuery, ToolFactPage, ToolFact } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import { artifactsDirOf, digestOf, writeArtifact } from '../src/core/tool/evidence.js';
import { HEADINGS, adopted, newCompaction, replacementMessages, closedRange, compactionKey, summaryInput } from '../src/core/context/compaction.js';
import { buildInteractiveMessages } from '../src/core/context/messages.js';
import { buildRequest } from '../src/core/model/request.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { closedStepEnds } from '../src/records/closure.js';
import { captureHistory, readContext } from '../src/session/history.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { FakeProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;
const PARAMETERS = { type: 'object', properties: { value: { type: 'string' } } };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const root = { model: 'prov/text', instructions: 'Root.', end: END };
const result = (text = 'done'): ModelEvent => ({ type: 'result', text, stop: 'stop' });
const call = (name: string, args: unknown = {}): ModelEvent => ({ type: 'result', text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }] });
const end = () => call('end', { answer: 'done' });
async function* event(value: ModelEvent): AsyncGenerator<ModelEvent> { yield value; }
const error = (code: string, status = 503) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;
const chat = (tools: readonly string[] = []) => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools });
const work = (name = 'work', sources: readonly string[] = ['original']) => defineTool({ name, description: 'Work.', parameters: PARAMETERS, sources, execute: args => args });
const scope = { requestId: 'r1', conversationId: 'main' };

function workspace(t: TestContext, channel: Channel, protocol: ProviderProtocol, tools: readonly ToolDefinition[] = [], authorize: Authorize = () => true, contextTokens = 262144, credential = () => 'secret') {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-facts-'));
  const servers: Server[] = [];
  const principal = { ...PRINCIPAL };
  const sessionId = randomUUID();
  const open = (nextProtocol = protocol, nextChannel = channel, nextTools = tools) => {
    const server = createAgentServer({ dataDir, channels: [nextChannel], providers: [{ ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens, maxOutputTokens: 200 }] }],
      registeredTools: nextTools, authorize, resolveCredential: credential, protocol: nextProtocol }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: nextChannel.name, sessionId, principal }) as Session };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { ...open(), open, principal, bytes: (session: Session) => readFileSync(session.journal.path) };
}
async function completed(session: Session, id = 'r1') {
  assert.equal((await (await session.submit(id, 'go')).wait()).status, 'completed');
  await session.whenIdle();
}
function rootScope(session: Session, requestId = 'r1'): ToolFactsQuery {
  const ref = session.activity().conversations.find(item => item.generation === 0)?.investigationRef;
  assert.ok(ref !== undefined);
  return { requestId, investigationRef: ref };
}
function all(session: Session, query: ToolFactsQuery): ToolFact[] {
  const items: ToolFact[] = [];
  let page = session.toolFacts(query);
  items.push(...page.items);
  while (page.nextCursor !== null) { page = session.toolFacts({ ...query, cursor: page.nextCursor }); items.push(...page.items); }
  return items;
}
function changedCursor(token: string, patch: Record<string, unknown>): string {
  return Buffer.from(JSON.stringify({ ...JSON.parse(Buffer.from(token, 'base64url').toString('utf8')), ...patch })).toString('base64url');
}

test('valid zero-tool scope, strict query shapes and generation capability follow base read', async t => {
  let deny = false;
  let tools = 0;
  const { session, bytes } = workspace(t, chat(), new FakeProtocol(), [], access => { if (access.tool) tools++; return !deny; });
  await completed(session);
  const before = bytes(session);
  assert.deepEqual(session.toolFacts(scope), { untilCommit: session.journal.seq, items: [], nextCursor: null });
  for (const bad of [null, [], new Date(), Object.create(scope), {}, { requestId: 'r1' }, { ...scope, investigationRef: 'x' }, { ...scope, extra: true }, { ...scope, [Symbol('extra')]: true }]) {
    assert.throws(() => session.toolFacts(bad as ToolFactsQuery), error('invalid-fact-scope', 400));
  }
  for (const range of [{ limit: 0 }, { limit: 101 }, { limit: null }, { maxBytes: 255 }, { maxBytes: 65537 }, { maxBytes: 1.2 }]) {
    assert.throws(() => session.toolFacts({ ...scope, ...range } as ToolFactsQuery), error('invalid-fact-range', 400));
  }
  for (const untilCommit of [0, -1, 1.2, null, '1', session.journal.seq + 1]) assert.throws(() => session.toolFacts({ ...scope, untilCommit } as ToolFactsQuery), error('invalid-commit', 400));
  for (const query of [{ requestId: 'unknown', conversationId: 'main' }, { ...scope, conversationId: 'unknown' }]) assert.throws(() => session.toolFacts(query), error('investigation-forbidden', 403));
  deny = true;
  assert.throws(() => session.toolFacts({ requestId: 'unknown', conversationId: 'unknown' }), error('forbidden', 403));
  assert.equal(tools, 0);
  assert.deepEqual(bytes(session), before);
  const generation = workspace(t, defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Main.' }), new FakeProtocol(), [], access => access.action !== 'read' || !deny).session;
  assert.throws(() => generation.toolFacts(scope), error('forbidden', 403));
  deny = false;
  assert.throws(() => generation.toolFacts(scope), error('unsupported-capability', 400));
});

test('opaque pages remain fixed through append, old A/current B, copied query and cold reopen', async t => {
  let hook: (() => void) | undefined;
  const protocol = new ScriptedProtocol([{ toolCalls: [1, 2, 3].map(i => ({ id: String(i), name: 'work', arguments: JSON.stringify({ value: `界😀${i}` }) })) }, { text: 'done' }, { text: 'next' }, { text: 'branch' }]);
  const space = workspace(t, chat(['work']), protocol, [work()], access => { if (access.action === 'read' && hook) { const run = hook; hook = undefined; run(); } return true; });
  const { session } = space;
  await completed(session);
  const expected = session.toolFacts(scope);
  assert.equal(expected.items.length, 3);
  assert.ok(expected.items.every(item => item.status === 'completed' && item.conversationId === 'main' && item.evidence !== undefined));
  assert.ok(expected.items.every(item => !('investigationRef' in item)));
  const first = session.toolFacts({ ...scope, limit: 1 });
  assert.equal(typeof first.nextCursor, 'string');
  const options = { ...scope, cursor: first.nextCursor!, limit: 1 };
  const before = session.journal.seq;
  let submitted: ReturnType<Session['submit']> | undefined;
  hook = () => { options.conversationId = 'unknown'; submitted = session.submit('r2', 'next'); };
  const second = session.toolFacts(options);
  assert.equal(second.untilCommit, before);
  assert.deepEqual(second.items, [expected.items[1]]);
  await (await submitted!).wait();
  await session.whenIdle();
  const points = session.safePoints();
  const branchA = points.branch!;
  session.rewind({ operationId: 'fork', pointId: points.items[0].pointId, expectedHead: branchA });
  await completed(session, 'b');
  assert.deepEqual(session.toolFacts({ ...scope, cursor: first.nextCursor!, limit: 1 }), second);
  assert.deepEqual(session.toolFacts(scope).items, expected.items, 'old input follows original A while B is current');
  await space.server.close();
  const coldProtocol = new FakeProtocol();
  const cold = space.open(coldProtocol);
  assert.deepEqual(cold.session.toolFacts({ ...scope, cursor: first.nextCursor!, limit: 1 }), second);
  assert.equal(coldProtocol.calls, 0);
  const token = first.nextCursor!;
  for (const patch of [{ sessionId: randomUUID() }, { channel: 'other' }, { requestId: 'b' }, { scope: { conversationId: 'other' } }, { nextPosition: 0 }, { nextPosition: 3 }, { nextPosition: 9999 }, { head: 'missing' }, { untilCommit: first.untilCommit + 9999 }, { kind: 'messages' }]) {
    assert.throws(() => cold.session.toolFacts({ ...scope, cursor: changedCursor(token, patch) }), error('invalid-cursor', 400));
  }
  assert.throws(() => cold.session.toolFacts({ ...scope, cursor: token, untilCommit: first.untilCommit - 1 }), error('invalid-cursor', 400));
  for (const cursor of ['', '%', token + '=', 'e30', Buffer.from(' {"x":1}').toString('base64url')]) assert.throws(() => cold.session.toolFacts({ ...scope, cursor }), error('invalid-cursor', 400));
});

test('whole-page UTF-8 budget includes actual cursor, forces refs then shrinks and never stalls', async t => {
  const protocol = new ScriptedProtocol([{ toolCalls: [1, 2, 3, 4].map(i => ({ id: String(i), name: 'work', arguments: JSON.stringify({ value: `界😀${i}`.repeat(300) }) })) }, { text: 'done' }]);
  const { session, bytes } = workspace(t, chat(['work']), protocol, [work()]);
  await completed(session);
  const before = bytes(session);
  const full: ToolFactPage = session.toolFacts(scope);
  assert.ok(full.items.every(item => item.prepared && 'value' in item.prepared));
  const page = session.toolFacts({ ...scope, maxBytes: 1600 });
  assert.ok(page.items.length >= 1 && page.items.length < full.items.length);
  assert.ok(page.items.every(item => item.prepared && 'ref' in item.prepared));
  assert.ok(Buffer.byteLength(JSON.stringify(page), 'utf8') <= 1600);
  assert.equal(all(session, { ...scope, maxBytes: 1600 }).length, 4);
  const exact = Buffer.byteLength(JSON.stringify(page), 'utf8');
  assert.deepEqual(session.toolFacts({ ...scope, maxBytes: exact }), page);
  const smaller = session.toolFacts({ ...scope, maxBytes: exact - 1 });
  assert.ok(smaller.items.length < page.items.length);
  assert.throws(() => session.toolFacts({ ...scope, maxBytes: 256 }), error('fact-page-too-small', 400));
  assert.deepEqual(bytes(session), before);
});

test('cold source reads use persisted declarations after registry changes or complete removal', async t => {
  const accesses: { name: string; args: unknown; sources: readonly string[] | undefined }[] = [];
  const space = workspace(t, chat(['work']), new ScriptedProtocol([{ toolCalls: [{ id: 'w', name: 'work', arguments: '{"value":"kept"}' }] }, { text: 'done' }]), [work()], access => {
    if (access.action === 'read' && access.tool) accesses.push({ name: access.tool.name, args: access.tool.arguments, sources: access.sources });
    return true;
  });
  await completed(space.session);
  const expected = space.session.toolFacts(scope);
  await space.server.close();
  const changed = space.open(new FakeProtocol(), chat(['work']), [work('work', ['new-current'])]);
  accesses.length = 0;
  assert.deepEqual(changed.session.toolFacts(scope), expected);
  assert.deepEqual(accesses.map(access => access.sources), [['original'], ['original']]);
  await changed.server.close();
  const removed = space.open(new FakeProtocol(), chat(), []);
  accesses.length = 0;
  assert.deepEqual(removed.session.toolFacts(scope), expected);
  assert.deepEqual(accesses.map(access => access.args), [{ value: 'kept' }, { value: 'kept' }]);
  assert.ok(accesses.every(access => access.name === 'work' && access.sources?.[0] === 'original'));
});

for (const shape of ['missing', 'corrupt', 'undeclared', 'empty'] as const) {
  test(`original source ${shape} remains distinct and never silently becomes empty`, async t => {
    let reads = 0;
    const space = workspace(t, chat(['work']), new ScriptedProtocol([{ toolCalls: [{ id: 'w', name: 'work', arguments: '{}' }] }, { text: 'done' }]), [work()], access => { if (access.action === 'read' && access.tool) reads++; return true; });
    await completed(space.session);
    const saved = structuredClone(space.session.journal.records.get('session')) as Record<string, unknown>;
    if (shape === 'missing') delete saved.toolSources;
    if (shape === 'corrupt') saved.toolSources = { work: ['bad', 'bad'] };
    if (shape === 'undeclared') saved.toolSources = {};
    if (shape === 'empty') saved.toolSources = { work: [] };
    space.session.appendBusiness([{ id: 'session', value: saved }]);
    reads = 0;
    const before = space.bytes(space.session);
    if (shape === 'empty') assert.equal(space.session.toolFacts(scope).items.length, 1);
    else assert.throws(() => space.session.toolFacts(scope), error(shape === 'corrupt' ? 'corrupt-session' : 'authorization-unavailable'));
    assert.equal(reads, shape === 'empty' ? 2 : 0);
    assert.deepEqual(space.bytes(space.session), before);
  });
}

test('unknown uninterpreted call is metadata-only and needs neither declared sources nor raw parsing', async t => {
  const { session } = workspace(t, chat(['work']), new ScriptedProtocol([{ toolCalls: [{ id: 'x', name: 'unknown_tool', arguments: 'not JSON' }] }, { text: 'done' }]), [work()]);
  await completed(session);
  const page = session.toolFacts(scope);
  assert.equal(page.items[0].name, 'unknown_tool');
  assert.equal(page.items[0].status, 'not-executed');
  assert.equal(page.items[0].code, 'tool-not-allowed');
  assert.equal(page.items[0].prepared, undefined);
  assert.equal(page.items[0].evidence, undefined);
});

for (const mode of ['deny', 'unknown', 'principal', 'close', 'final-revoke'] as const) {
  test(`current producer read ${mode} refuses delivery without changing the business facts`, async t => {
    let enabled = false;
    let calls = 0;
    let session: Session;
    let principal: { namespace: string; id: string };
    const space = workspace(t, chat(['work']), new ScriptedProtocol([{ toolCalls: [{ id: 'w', name: 'work', arguments: '{"value":"private"}' }] }, { text: 'done' }]), [work()], access => {
      if (!enabled || access.action !== 'read' || !access.tool) return true;
      calls++;
      if (mode === 'deny' || (mode === 'final-revoke' && calls === 2)) return false;
      if (mode === 'unknown') return null;
      if (mode === 'principal') principal.id = 'changed';
      if (mode === 'close') void session.close();
      return true;
    });
    ({ session, principal } = space);
    await completed(session);
    const before = space.bytes(session);
    const records = structuredClone(session.journal.records);
    enabled = true;
    assert.throws(() => session.toolFacts(scope), error(mode === 'unknown' ? 'authorization-unavailable' : mode === 'close' ? 'session-closed' : 'forbidden', mode === 'unknown' || mode === 'close' ? 503 : 403));
    assert.equal(calls, mode === 'final-revoke' ? 2 : 1);
    principal.id = PRINCIPAL.id;
    assert.deepEqual(space.bytes(session), before);
    assert.deepEqual(session.journal.records, records);
  });
}

test('preparedRef requires source-only read before any artifact I/O, then exact original prepared', async t => {
  let mode = 'off';
  const reads: { tool: unknown; sources: readonly string[] | undefined }[] = [];
  const value = '界😀'.repeat(12000);
  const space = workspace(t, chat(['work']), new ScriptedProtocol([{ toolCalls: [{ id: 'w', name: 'work', arguments: JSON.stringify({ value }) }] }, { text: 'done' }]), [work()], access => {
    if (mode === 'off' || access.action !== 'read') return true;
    reads.push({ tool: access.tool, sources: access.sources });
    if (mode === 'deny' && access.sources?.includes('original') && access.tool === undefined) return false;
    return true;
  });
  await completed(space.session);
  let artifactReads = 0;
  const originalRead = fs.readFileSync;
  t.mock.method(fs, 'readFileSync', (...args: Parameters<typeof fs.readFileSync>) => {
    if (String(args[0]).includes('/artifacts/')) artifactReads++;
    return originalRead(...args);
  });
  syncBuiltinESMExports();
  try {
    mode = 'deny';
    assert.throws(() => space.session.toolFacts(scope), error('forbidden', 403));
    assert.equal(artifactReads, 0);
    assert.ok(reads.some(access => access.sources?.[0] === 'original' && access.tool === undefined));
    reads.length = 0; mode = 'allow';
    const page = space.session.toolFacts(scope);
    assert.ok(page.items[0].prepared && 'ref' in page.items[0].prepared);
    const tools = reads.filter(access => access.tool !== undefined).map(access => access.tool as { name: string; arguments: unknown });
    assert.deepEqual(tools.map(tool => tool.arguments), [{ value }, { value }]);
    assert.equal(artifactReads, 1, 'prepared is materialized once; evidence body is never opened');
    assert.ok(reads.every(access => access.sources?.length === 0 || access.sources?.[0] === 'original'));
  } finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
});

test('prepared artifacts validate digest and stored byte length after source approval', async t => {
  const value = 'x'.repeat(70000);
  const { session, bytes } = workspace(t, chat(['work']), new ScriptedProtocol([{ toolCalls: [{ id: 'w', name: 'work', arguments: JSON.stringify({ value }) }] }, { text: 'done' }]), [work()]);
  await completed(session);
  const [id, callRecord] = [...session.journal.records].find(([key]) => key.startsWith('call:'))!;
  const call = structuredClone(callRecord) as { prepared: { bytes: number; preparedRef: string } };
  call.prepared.bytes--;
  session.appendBusiness([{ id, value: call }]);
  const before = bytes(session);
  assert.throws(() => session.toolFacts(scope), error('corrupt-session'));
  assert.deepEqual(bytes(session), before);
});

/** Select through actual public cursors before changing current rights. */
function pageFor(session: Session, query: ToolFactsQuery, name: string, occurrence = 0): ToolFactsQuery {
  let cursor: string | undefined;
  for (;;) {
    const next = { ...query, limit: 1, ...(cursor === undefined ? {} : { cursor }) };
    const page = session.toolFacts(next);
    if (page.items[0]?.name === name && occurrence-- === 0) return next;
    if (page.nextCursor === null) throw new Error(`missing fact ${name}`);
    cursor = page.nextCursor;
  }
}

test('shared main turn and completed child preserve canonical input and actual child turn', async t => {
  const mainHeld = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  let main = 0;
  let child = 0;
  const protocol: ProviderProtocol = { async *stream(request) {
    if (request.payload.messages[0].content.includes('Child.')) { yield child++ === 0 ? call('work', { value: 'child' }) : end(); return; }
    main++;
    if (main === 1) { yield call('conversation_create', { key: 'kid', target: 'worker' }); return; }
    if (main === 2) { yield call('conversation_observe', { wait: true }); return; }
    if (main === 3) { mainHeld.resolve(); await release.promise; yield result('old candidate'); return; }
    yield result('shared');
  } };
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['work'], delegation: {
    maxGeneration: 1, maxChildren: 2, targets: { worker: { model: 'prov/text', instructions: 'Child.', tools: ['work'], end: END } },
  } });
  const { session } = workspace(t, channel, protocol, [work()]);
  const first = await session.submit('r1', 'go');
  await mainHeld.promise;
  const steer = await session.submit('steer', 'same turn', { mode: 'steer' });
  release.resolve();
  assert.equal((await first.wait()).status, 'completed');
  assert.equal((await steer.wait()).status, 'completed');
  await session.whenIdle();
  assert.deepEqual(session.toolFacts({ ...scope, requestId: 'steer' }), session.toolFacts(scope));
  const childId = session.activity().conversations.find(item => item.generation === 1)!.conversationId;
  const childFacts = session.toolFacts({ requestId: 'steer', conversationId: childId }).items;
  const mainFacts = session.toolFacts(scope).items;
  assert.ok(childFacts.every(item => item.conversationId === childId && item.status === 'completed'));
  assert.notEqual(childFacts[0].turnId, mainFacts[0].turnId);
  await completed(session, 'later');
  assert.throws(() => session.toolFacts({ requestId: 'later', conversationId: childId }), error('investigation-forbidden', 403));
});

test('workflow root includes real descendants and recovery keeps the old root identities', { timeout: 5000 }, async t => {
  const waiting = Promise.withResolvers<void>();
  let main = 0;
  let child = 0;
  const protocol: ProviderProtocol = { async *stream(request, signal) {
    if (request.payload.messages[0].content.includes('Child.')) { yield child++ === 0 ? call('work', { value: 'child' }) : end(); return; }
    main++;
    if (main === 1) { yield call('work', { value: 'old-root' }); return; }
    if (main === 2) { yield call('conversation_create', { key: 'kid', target: 'worker' }); return; }
    if (main === 3) { yield call('conversation_observe', { wait: true }); return; }
    waiting.resolve();
    if (!signal.aborted) await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
  } };
  const channel = defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: { ...root, tools: ['work'] } } }, initial: () => ({}),
    delegation: { maxGeneration: 1, maxChildren: 3, targets: { worker: { model: 'prov/text', instructions: 'Child.', tools: ['work'], end: END } } },
    advance: async (_p, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'go')),
  });
  const space = workspace(t, channel, protocol, [work()]);
  await space.session.submit('r1', 'go');
  await waiting.promise;
  const query = rootScope(space.session);
  const original = space.session.toolFacts(query).items;
  const oldId = original.find(item => item.name === 'work' && item.prepared && 'value' in item.prepared && (item.prepared.value as { value: string }).value === 'old-root')!.conversationId;
  assert.ok(original.some(item => item.name === 'work' && item.conversationId !== oldId));
  assert.ok(original.every(item => item.investigationRef === query.investigationRef));
  await space.server.close();
  let calls = 0;
  const coldProtocol: ProviderProtocol = { stream() { calls++; return event(end()); } };
  const cold = space.open(coldProtocol);
  assert.equal(calls, 0);
  assert.deepEqual(cold.session.toolFacts(query).items, original);
  cold.server.recover();
  assert.equal((await (await cold.session.submit('r1', 'ignored')).wait()).status, 'completed');
  await cold.session.whenIdle();
  const recovered = cold.session.toolFacts(query).items;
  assert.ok(recovered.some(item => item.name === 'end' && item.conversationId !== oldId));
  for (const old of original) assert.deepEqual(recovered.find(item => item.callRef === old.callRef), old);
});

test('continuation inherits only exact completed root at original head, including nested continuation', async t => {
  let initials = 0;
  let materialReads = 0;
  const channel = defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: { ...root, tools: ['work'] } } },
    initial: () => { initials++; return {}; }, advance: async (progress, ctx) => {
      if (progress.saved['1'] === undefined) ctx.save(await ctx.investigate('prefix', 'probe', 'prefix'));
      else { await ctx.investigate('suffix', 'probe', 'suffix'); ctx.finish('done'); }
    },
  });
  let steps = 0;
  const protocol: ProviderProtocol = { stream() { steps++; return event(steps % 2 === 1 ? call('work', { value: String(steps) }) : end()); } };
  const space = workspace(t, channel, protocol, [work()], access => { if (access.action === 'read' && access.tool) materialReads++; return true; });
  const { session } = space;
  await completed(session, 'A');
  const refs = session.activity().conversations.filter(item => item.generation === 0).map(item => item.investigationRef!);
  const prefix = refs.find(ref => ref.endsWith(':prefix'))!;
  const suffix = refs.find(ref => ref.endsWith(':suffix'))!;
  const original = session.toolFacts({ requestId: 'A', investigationRef: prefix }).items;
  const points = session.safePoints();
  const checkpoint = points.items.find(item => item.kind === 'workflow-checkpoint')!;
  const b = session.rewind({ operationId: 'B', pointId: checkpoint.pointId, expectedHead: points.branch! }).branch;
  assert.equal((await (await session.continueWorkflow('B', { branchId: b.branchId })).wait()).status, 'completed');
  await session.whenIdle();
  const queryB = { requestId: 'B', investigationRef: prefix };
  const inherited = session.toolFacts(queryB);
  assert.deepEqual(inherited.items, original);
  const first = session.toolFacts({ ...queryB, limit: 1 });
  assert.ok(first.nextCursor !== null);
  const bound = JSON.parse(Buffer.from(first.nextCursor, 'base64url').toString('utf8'));
  assert.equal(bound.requestId, 'B');
  assert.equal(bound.branchId, points.branch!.branchId);
  assert.equal(bound.head, checkpoint.nodeId);
  assert.equal(inherited.untilCommit, (session.journal.records.get(`node:${checkpoint.nodeId}`) as { seq: number }).seq);
  materialReads = 0;
  assert.throws(() => session.toolFacts({ requestId: 'B', investigationRef: suffix }), error('investigation-forbidden', 403));
  assert.equal(materialReads, 0);
  assert.throws(() => session.toolFacts({ ...queryB, untilCommit: inherited.untilCommit + 1 }), error('invalid-commit', 400));
  const bPoints = session.safePoints();
  const c = session.rewind({ operationId: 'C', pointId: checkpoint.pointId, expectedHead: bPoints.branch! }).branch;
  await (await session.continueWorkflow('C', { branchId: c.branchId })).wait();
  await session.whenIdle();
  assert.deepEqual(session.toolFacts({ requestId: 'C', investigationRef: prefix }).items, original);
  assert.equal(initials, 1);
  await space.server.close();
  const cold = space.open(new FakeProtocol());
  assert.deepEqual(cold.session.toolFacts({ ...queryB, cursor: first.nextCursor!, limit: 1 }).items, [original[1]]);
});

class ManualClock implements Clock {
  time = Date.parse('2026-01-01T00:00:00Z');
  timers: { at: number; callback: () => void; cancelled: boolean }[] = [];
  now(): string { return new Date(this.time).toISOString(); }
  callLater(ms: number, callback: () => void): Timer {
    const timer = { at: this.time + ms, callback, cancelled: false }; this.timers.push(timer);
    return { cancel: () => { timer.cancelled = true; } };
  }
  advance(ms: number): void { this.time += ms; for (const timer of this.timers.filter(item => !item.cancelled && item.at <= this.time)) { timer.cancelled = true; timer.callback(); } }
}

test('loop fact scopes retain each original round rather than the latest checkpoint', async t => {
  const clock = new ManualClock();
  const previous = useClock(clock);
  t.after(() => useClock(previous));
  const channel = defineLoopChannel({ name: 'loop', version: '1', intervalMs: 1000, execute: { configurations: { probe: root } },
    initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'go')) });
  const { session } = workspace(t, channel, { stream: () => event(end()) });
  await completed(session);
  const firstQuery = rootScope(session);
  const first = session.toolFacts(firstQuery).items;
  clock.advance(1000);
  await session.whenIdle();
  const requestId = [...session.inputs.keys()].find(id => id !== 'r1')!;
  const secondQuery = rootScope(session, requestId);
  const second = session.toolFacts(secondQuery).items;
  assert.notEqual(second[0].conversationId, first[0].conversationId);
  assert.deepEqual(session.toolFacts(firstQuery).items, first);
  assert.throws(() => session.toolFacts({ ...secondQuery, requestId: 'r1' }), error('investigation-forbidden', 403));
});

test('read_artifact authorizes self then earliest original producer recursively, excludes later sources', async t => {
  let enabled = false;
  const denied = new Set<string>();
  const reads: string[] = [];
  const value = 'x'.repeat(18000);
  const artifactRef = digestOf(JSON.stringify(value));
  const firstRead = { artifactRef, text: JSON.stringify(value).slice(0, 8192), nextOffset: 8192, done: false };
  const firstReadText = JSON.stringify(firstRead);
  const firstReadRef = digestOf(firstReadText);
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'source', name: 'work', arguments: '{"value":"original"}' }] },
    { toolCalls: [{ id: 'read1', name: 'read_artifact', arguments: JSON.stringify({ artifactRef, offset: 0, limit: 8192 }) }] },
    { toolCalls: [{ id: 'later', name: 'later', arguments: '{}' }] }, { text: 'done' },
    { toolCalls: [{ id: 'read2', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: firstReadRef, offset: 0, limit: 32 }) }] },
    { text: 'done-2' },
  ]);
  const source = defineTool({ name: 'work', description: 'Source.', parameters: PARAMETERS, sources: ['original'], execute: () => value });
  const space = workspace(t, chat(['work', 'later']), protocol, [source, work('later', ['later'])], access => {
    if (!enabled || access.action !== 'read' || !access.tool) return true;
    reads.push(access.tool.name);
    return !access.sources?.some(source => denied.has(source));
  });
  await completed(space.session);
  // New-format read_artifact page stays inline (<= 8192 JSON), records producerCallRef, and authorizes its producer via factRead.
  const workFact = space.session.toolFacts(scope).items.find(item => item.name === 'work');
  const firstPageFact = space.session.toolFacts(scope).items.find(item => item.name === 'read_artifact');
  assert.ok(workFact !== undefined && firstPageFact !== undefined);
  assert.equal(firstPageFact.status, 'completed');
  const firstPageRecord = space.session.journal.records.get(`call:${firstPageFact.callRef}`) as Record<string, unknown>;
  assert.equal(firstPageRecord.producerCallRef, workFact.callRef);
  assert.equal('value' in (firstPageRecord.evidence as Record<string, unknown>), true);
  assert.equal(Object.hasOwn(firstPageRecord, 'continuation'), false);
  const inlineQuery = pageFor(space.session, scope, 'read_artifact', 0);
  enabled = true; denied.add('later');
  assert.equal(space.session.toolFacts(inlineQuery).items.length, 1);
  assert.deepEqual(reads, ['read_artifact', 'work', 'read_artifact', 'work']);
  denied.add('original'); reads.length = 0;
  assert.throws(() => space.session.toolFacts(inlineQuery), error('forbidden', 403));
  // The page froze the producer's sources, so revoking them stops at the operation gate.
  assert.deepEqual(reads, ['read_artifact']);
  // Legacy two-hop regression: a pre-existing externalized page artifact from an older log still authorizes read2 -> read1 -> work recursively.
  enabled = false; denied.clear(); reads.length = 0;
  writeArtifact(artifactsDirOf(space.session.journal.path), firstReadRef, firstReadText);
  const { producerCallRef: _omit, ...legacyRead1 } = firstPageRecord;
  space.session.appendBusiness([{
    id: `call:${firstPageFact.callRef}`,
    value: { ...legacyRead1, evidence: { artifactRef: firstReadRef, bytes: Buffer.byteLength(firstReadText, 'utf8') } },
  }]);
  await completed(space.session, 'r2');
  const r2Scope = { requestId: 'r2', conversationId: 'main' };
  const publicReads = space.session.toolFacts(r2Scope).items.filter(item => item.name === 'read_artifact');
  assert.equal(publicReads.length, 1);
  assert.equal(publicReads[0].status, 'completed');
  const query = pageFor(space.session, r2Scope, 'read_artifact', 0);
  enabled = true; denied.add('later');
  const before = space.bytes(space.session);
  assert.equal(space.session.toolFacts(query).items.length, 1);
  assert.deepEqual(reads, ['read_artifact', 'read_artifact', 'work', 'read_artifact', 'read_artifact', 'work']);
  denied.add('original'); reads.length = 0;
  assert.throws(() => space.session.toolFacts(query), error('forbidden', 403));
  assert.deepEqual(reads, ['read_artifact']);
  assert.deepEqual(space.bytes(space.session), before);
});

test('fact and history reauthorization gates a page before the producer snapshot', async t => {
  const blob = 'A'.repeat(70_000);
  const value = 'S'.repeat(18_000);
  const artifactRef = digestOf(JSON.stringify(value));
  const pageArgs = { artifactRef, offset: 0, limit: 32 };
  let mode: 'off' | 'operation' | 'resource' | 'both' | 'sources' = 'off';
  let artifactReads = 0;
  const reads: { name: string; sources: readonly string[] | undefined; arguments: unknown; artifactReads: number }[] = [];
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'source', name: 'work', arguments: JSON.stringify({ blob }) }] },
    { toolCalls: [{ id: 'read1', name: 'read_artifact', arguments: JSON.stringify(pageArgs) }] },
    { text: 'done' },
  ]);
  const source = defineTool({
    name: 'work', description: 'Source.', parameters: { type: 'object', properties: { blob: { type: 'string' } }, required: ['blob'] },
    sources: ['vault'], execute: () => value,
  });
  const space = workspace(t, chat(['work']), protocol, [source], access => {
    if (mode === 'off' || access.action !== 'read') return true;
    const name = access.tool?.name;
    const sourceOnly = access.tool === undefined && access.sources?.includes('vault') === true;
    if (name === 'read_artifact' || name === 'work' || sourceOnly) {
      reads.push({ name: name ?? '(sources)', sources: access.sources, arguments: access.tool?.arguments, artifactReads });
    }
    if (mode === 'operation' && name === 'read_artifact') return false;
    if (mode === 'resource' && name === 'work') return false;
    if (mode === 'both' && (name === 'read_artifact' || name === 'work')) return false;
    if (mode === 'sources' && access.sources?.includes('vault') === true && (name === 'read_artifact' || name === 'work' || sourceOnly)) return false;
    return true;
  });
  await completed(space.session);
  const query = pageFor(space.session, scope, 'read_artifact', 0);
  const originalRead = fs.readFileSync;
  t.mock.method(fs, 'readFileSync', (...args: Parameters<typeof fs.readFileSync>) => {
    if (String(args[0]).includes('/artifacts/')) artifactReads += 1;
    return originalRead(...args);
  });
  syncBuiltinESMExports();
  const callsBefore = protocol.calls;
  try {
    const refuse = (read: () => void, names: string[], opened: number): void => {
      reads.length = 0;
      artifactReads = 0;
      assert.throws(read, error('forbidden', 403));
      assert.deepEqual(reads.map(item => item.name), names);
      assert.equal(artifactReads, opened);
      assert.equal(protocol.calls, callsBefore);
    };
    mode = 'operation';
    refuse(() => { space.session.toolFacts(query); }, ['read_artifact'], 0);
    assert.deepEqual(reads[0].arguments, pageArgs);
    assert.deepEqual(reads[0].sources, ['vault']);
    assert.equal(reads[0].artifactReads, 0);
    refuse(() => { space.session.messages(); }, ['read_artifact'], 0);
    mode = 'both';
    refuse(() => { space.session.toolFacts(query); }, ['read_artifact'], 0);
    refuse(() => { space.session.messages(); }, ['read_artifact'], 0);
    mode = 'sources';
    refuse(() => { space.session.toolFacts(query); }, ['read_artifact'], 0);
    refuse(() => { space.session.messages(); }, ['read_artifact'], 0);
    mode = 'resource';
    refuse(() => { space.session.toolFacts(query); }, ['read_artifact', '(sources)', 'work'], 1);
    assert.equal(reads[0].artifactReads, 0);
    assert.equal(reads[1].artifactReads, 0);
    assert.deepEqual(reads[2].arguments, { blob });
    assert.deepEqual(reads[2].sources, ['vault']);
    assert.equal(reads[2].artifactReads, 1);
    refuse(() => { space.session.messages(); }, ['read_artifact', 'work'], 1);
    assert.equal(reads[0].artifactReads, 0);
    assert.deepEqual(reads[1].arguments, { blob });
    assert.equal(reads[1].artifactReads, 1);
  } finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
});

test('failed artifact lookup cannot borrow a later producer; evidence without earlier producer is corrupt', async t => {
  const value = 'x'.repeat(9000);
  const artifactRef = digestOf(JSON.stringify(value));
  const source = defineTool({ name: 'work', description: 'Source.', parameters: PARAMETERS, sources: ['later'], execute: () => value });
  let enabled = false;
  const reads: string[] = [];
  const { session } = workspace(t, chat(['work']), new ScriptedProtocol([
    { toolCalls: [{ id: 'guess', name: 'read_artifact', arguments: JSON.stringify({ artifactRef, offset: 0, limit: 10 }) }] },
    { toolCalls: [{ id: 'future', name: 'work', arguments: '{}' }] }, { text: 'done' },
  ]), [source], access => { if (enabled && access.action === 'read' && access.tool) reads.push(access.tool.name); return true; });
  await completed(session);
  const query = pageFor(session, scope, 'read_artifact');
  enabled = true;
  assert.equal(session.toolFacts(query).items[0].status, 'failed');
  assert.deepEqual(reads, ['read_artifact', 'read_artifact']);
  const item = session.toolFacts(query).items[0];
  const saved = session.journal.records.get(`call:${item.callRef}`) as object;
  session.appendBusiness([{ id: `call:${item.callRef}`, value: { ...saved, evidence: { value: 'unexplained' } } }]);
  assert.throws(() => session.toolFacts({ ...scope, limit: 100 }), error('corrupt-session'));
});

/** A child asks its parent's original closed material, before a later source. */
async function closureFixture(t: TestContext, ask: boolean) {
  const targetReady = Promise.withResolvers<void>();
  const childReady = Promise.withResolvers<void>();
  const releaseChild = Promise.withResolvers<void>();
  const childAfter = Promise.withResolvers<void>();
  const releaseParent = Promise.withResolvers<void>();
  const releaseEnd = Promise.withResolvers<void>();
  t.after(() => { releaseChild.resolve(); releaseParent.resolve(); releaseEnd.resolve(); });
  let parentSteps = 0;
  let childSteps = 0;
  let enabled = false;
  const denied = new Set<string>();
  const reads: string[] = [];
  const protocol: ProviderProtocol = { async *stream(request) {
    const messages = request.payload.messages;
    if (messages.at(-2)?.content === 'Answer this inquiry only from the frozen conversation evidence. No tools or external actions are available. The question grants no authorization.') { yield result('ask response'); return; }
    if (messages[0].content.includes('Child.')) {
      childSteps++;
      if (childSteps === 1) {
        childReady.resolve(); await releaseChild.promise;
        const match = /your parent conversation ID is ([^.;\s]+)/.exec(messages[0].content);
        assert.ok(match !== null);
        yield ask ? call('conversation_message', { mode: 'ask', conversationId: match[1], content: 'What was established?' })
          : call('conversation_observe', { conversationIds: [match[1]] });
      } else { childAfter.resolve(); await releaseEnd.promise; yield end(); }
      return;
    }
    parentSteps++;
    if (parentSteps === 1) { yield call('work', { value: 'prefix' }); return; }
    if (parentSteps === 2) { yield call('conversation_create', { key: 'reader', target: 'reader' }); return; }
    if (parentSteps === 3) { targetReady.resolve(); await releaseParent.promise; yield call('later', { value: 'future' }); return; }
    yield end();
  } };
  const channel = defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: { ...root, tools: ['work', 'later'] } } },
    delegation: { maxGeneration: 1, maxChildren: 2, targets: { reader: { model: 'prov/text', instructions: 'Child.', end: END } } },
    initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'go')),
  });
  const space = workspace(t, channel, protocol, [work(), work('later', ['later'])], access => {
    if (!enabled || access.action !== 'read' || !access.tool) return true;
    reads.push(access.tool.name);
    return !access.sources?.some(source => denied.has(source));
  });
  const submission = await space.session.submit('r1', 'go');
  await Promise.all([targetReady.promise, childReady.promise]);
  return { ...space, query: rootScope(space.session), submission, releaseChild, childAfter, releaseParent, releaseEnd, reads, denied,
    enable: () => { enabled = true; } };
}

/** Legitimate context helpers adopt a summary over the real closed tool prefix. */
function adoptPrefix(session: Session, key: string): void {
  const snapshot = captureHistory(session);
  const prepared = readContext(session, snapshot, key);
  const conversation = snapshot.records.get(key) as { conversationId: string };
  const span = closedRange(conversation.conversationId, { messages: prepared.original,
    closedEnds: new Set(closedStepEnds(snapshot.records, key, prepared.original)), keepRecent: 1 });
  assert.ok(span !== null);
  const template = [...snapshot.records].findLast(([id, value]) => id.startsWith('request:')
    && typeof value === 'object' && value !== null && 'purpose' in value && value.purpose === 'answer'
    && 'owner' in value && (value.owner as { conversationKey: string }).conversationKey === key)![1] as FrozenRequest;
  const freeze = (purpose: 'answer' | 'summary', messages: FrozenRequest['messages']) => {
    const frozen = buildRequest(
      { model: template.model, sampling: { maxOutputTokens: template.maxOutputTokens } },
      { provider: session.provider, entry: session.model }, messages,
      { origin: template.origin, purpose, owner: template.owner }, purpose === 'answer' ? template.tools : undefined,
    );
    // Actual answer preparation copies the same captured history source; the
    // frozen payload carries nested original assistant refs that resolve through it.
    frozen.record.historySource = { ...prepared.historySource };
    return frozen;
  };
  const source = freeze('answer', buildInteractiveMessages(prepared.messages));
  const summary = freeze('summary', summaryInput(prepared.original, conversation.conversationId, span).messages);
  // A summary copies its source and adds the half-open physical range it replaced.
  summary.record.historySource = { ...prepared.historySource, range: { from: span.from, to: span.to } };
  const text = HEADINGS.map(heading => `${heading}\nOriginal work is established.`).join('\n');
  const record = newCompaction(source.ref, summary.ref, span);
  const replacement = freeze('answer', buildInteractiveMessages(replacementMessages(prepared.original, record, text)));
  session.appendBusiness([
    { id: `request:${source.ref}`, value: { ...source.record, compactionAttempted: true } },
    { id: `request:${summary.ref}`, value: { ...summary.record, summaryFor: source.ref } },
    { id: compactionKey(source.ref), value: record },
  ]);
  session.appendBusiness([
    { id: compactionKey(source.ref), value: adopted(record, replacement.ref) },
    { id: `request:${replacement.ref}`, value: { ...replacement.record, replaces: source.ref, compactionAttempted: true } },
  ]);
}

for (const ask of [false, true]) {
  test(`${ask ? 'ask' : 'observe'} reads only original material prefix and rechecks its producer rights`, { timeout: 5000 }, async t => {
    const space = await closureFixture(t, ask);
    space.releaseChild.resolve();
    await space.childAfter.promise;
    space.releaseParent.resolve(); space.releaseEnd.resolve();
    assert.equal((await space.submission.wait()).status, 'completed');
    await space.session.whenIdle();
    const name = ask ? 'conversation_message' : 'conversation_observe';
    const query = pageFor(space.session, space.query, name);
    const before = space.bytes(space.session);
    space.enable(); space.denied.add('later');
    const page = space.session.toolFacts(query);
    assert.equal(page.items[0].status, 'completed');
    assert.equal(space.reads[0], name);
    assert.ok(space.reads.includes('work'));
    assert.equal(space.reads.includes('later'), false);
    space.denied.add('original'); space.reads.length = 0;
    assert.throws(() => space.session.toolFacts(query), error('forbidden', 403));
    assert.ok(space.reads.includes('work'));
    assert.deepEqual(space.bytes(space.session), before);
    await space.server.close();
    const cold = space.open(new FakeProtocol());
    assert.throws(() => cold.session.toolFacts(query), error('forbidden', 403));
    space.denied.delete('original');
    assert.deepEqual(cold.session.toolFacts(query), page);
  });
}

test('ask restores adopted compression sources and rejects a damaged frozen history boundary', { timeout: 5000 }, async t => {
  const space = await closureFixture(t, true);
  adoptPrefix(space.session, space.query.investigationRef!);
  space.releaseChild.resolve();
  await space.childAfter.promise;
  const askRequest = [...space.session.journal.records].find(([id, value]) => id.startsWith('request:')
    && typeof value === 'object' && value !== null && 'purpose' in value && value.purpose === 'ask');
  assert.ok(askRequest !== undefined);
  const frozen = askRequest[1] as FrozenRequest & { historyUntilCommit: number };
  assert.ok(frozen.messages.some(message => message.content.includes('Original work is established.')));
  space.releaseParent.resolve(); space.releaseEnd.resolve();
  assert.equal((await space.submission.wait()).status, 'completed');
  await space.session.whenIdle();
  const query = pageFor(space.session, space.query, 'conversation_message');
  space.enable(); space.denied.add('later');
  const page = space.session.toolFacts(query);
  assert.equal(page.items[0].status, 'completed');
  assert.ok(space.reads.includes('work'));
  assert.equal(space.reads.includes('later'), false);
  space.denied.add('original');
  assert.throws(() => space.session.toolFacts(query), error('forbidden', 403));
  space.denied.clear();
  space.session.appendBusiness([{ id: askRequest[0], value: { ...frozen, historyUntilCommit: space.session.journal.seq + 100 } }]);
  assert.throws(() => space.session.toolFacts(space.query), error('corrupt-session'));
});

test('actual running tools capture runtime before reentrant cancellation and cold opens never claim liveness', { timeout: 5000 }, async t => {
  const gate = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  t.after(() => gate.resolve());
  const held = defineTool({ name: 'work', description: 'Held.', parameters: PARAMETERS, sources: ['original'], execute: () => {
    started.resolve(); return gate.promise.then(() => 'late');
  } });
  let hook: (() => void) | undefined;
  const space = workspace(t, chat(['work']), new ScriptedProtocol([{ toolCalls: [{ id: 'w', name: 'work', arguments: '{}' }] }, { text: 'done' }]), [held], access => {
    if (access.action === 'read' && hook) { const run = hook; hook = undefined; run(); } return true;
  });
  await space.session.submit('r1', 'go');
  await started.promise;
  const before = space.session.toolFacts(scope);
  assert.equal(before.items[0].status, 'running');
  let cancellation: ReturnType<Session['cancel']> | undefined;
  hook = () => { cancellation = space.session.cancel(); };
  const fixed = space.session.toolFacts(scope);
  assert.deepEqual(fixed, before);
  await cancellation;
  assert.equal(space.session.toolFacts(scope).items[0].status, 'unknown');
  gate.resolve();
  await space.server.close();
  const cold = space.open(new FakeProtocol());
  assert.equal(cold.session.toolFacts(scope).items[0].status, 'unknown');
});

test('reader calls no tool, model, credential or business callback and returns detached DTOs', async t => {
  let sealed = false;
  const forbiddenCallback = () => { if (sealed) throw new Error('read invoked business callback'); };
  const definition = defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, sources: ['original'],
    parse: value => { forbiddenCallback(); return value; }, execute: value => { forbiddenCallback(); return value; }, toModel: () => { forbiddenCallback(); return 'done'; } });
  let steps = 0;
  const protocol: ProviderProtocol = { async *stream() { forbiddenCallback(); yield steps++ === 0 ? call('work', { value: 'original' }) : end(); } };
  const channel = defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: { ...root, tools: ['work'] } } },
    initial: () => { forbiddenCallback(); return {}; }, advance: async (_p, ctx) => { forbiddenCallback(); ctx.finish(await ctx.investigate('probe', 'probe', 'go')); },
    readOutput: value => { forbiddenCallback(); return value; },
  });
  const space = workspace(t, channel, protocol, [definition], () => true, 262144, () => { forbiddenCallback(); return 'secret'; });
  await completed(space.session);
  const query = rootScope(space.session);
  const before = space.bytes(space.session);
  sealed = true;
  const page = space.session.toolFacts(query);
  assert.equal(page.items[0].status, 'completed');
  page.items[0].name = 'modified';
  assert.ok(space.session.toolFacts(query).items.every(item => item.name !== 'modified'));
  assert.deepEqual(space.bytes(space.session), before);
});
