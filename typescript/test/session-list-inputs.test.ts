/** Fixed public input pages over real admission, native versions and current rights. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import fs, { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineGenerationChannel, defineLoopChannel, defineWorkflowChannel, defineTool, ServiceError } from '../src/index.js';
import type { InputQuery, InputPage } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;
const PARAMETERS = { type: 'object', properties: { value: { type: 'string' } } };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const root = { model: 'prov/text', instructions: 'Root.', tools: ['work', 'later'], end: END };
const error = (code: string, status = 503) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;
const chat = (tools: readonly string[] = []) => defineInteractiveChannel({ name: 'chat', version: 'birth-v1', model: 'prov/text', instructions: 'Main.', tools });
const tool = (name = 'work', sources: readonly string[] = ['original']) => defineTool({ name, description: 'Work.', parameters: PARAMETERS, sources, execute: args => args });
const call = (name: string, args: unknown = {}): ModelEvent => ({ type: 'result', text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }] });
const end = () => call('end', { answer: 'done' });
const result = (text = 'done'): ModelEvent => ({ type: 'result', text, stop: 'stop' });
async function* event(value: ModelEvent): AsyncGenerator<ModelEvent> { yield value; }

function workspace(t: TestContext, channel: Channel = chat(), protocol: ProviderProtocol = new FakeProtocol(), tools: readonly ToolDefinition[] = [], authorize: Authorize = () => true,
  credential = () => 'secret') {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-list-inputs-'));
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
  assert.equal((await (await session.submit(requestId, 'go')).wait()).status, 'completed'); await session.whenIdle();
}
function ids(page: InputPage): string[] { return page.items.map(item => item.requestId); }
function token(value: unknown): string { return Buffer.from(JSON.stringify(value)).toString('base64url'); }
function changed(cursor: string, patch: Record<string, unknown>): string { return token({ ...JSON.parse(Buffer.from(cursor, 'base64url').toString()), ...patch }); }
function all(session: Session, query?: InputQuery): InputPage {
  const first = session.listInputs(query); const items = [...first.items]; let cursor = first.nextCursor;
  while (cursor !== null) {
    const page = session.listInputs({ cursor, limit: query?.limit });
    assert.equal(page.untilCommit, first.untilCommit); items.push(...page.items); cursor = page.nextCursor;
  }
  return { untilCommit: first.untilCommit, items, nextCursor: null };
}

test('empty pages, omitted query fields and strict shapes/ranges retain exact errors', t => {
  let deny = false; let reads = 0;
  const { session } = workspace(t, chat(), new FakeProtocol(), [], access => { if (access.action === 'read') { reads++; return !deny; } return true; });
  const expected = { untilCommit: session.journal.seq, items: [], nextCursor: null };
  for (const query of [undefined, {}, { limit: undefined, cursor: undefined }, Object.create(null)]) assert.deepEqual(session.listInputs(query), expected);
  reads = 0;
  for (const query of [null, [], new Date(), new Map(), { branch: 'x' }, { branchId: 'x' }, { untilCommit: 1 }, { requestId: 'r1' }, { [Symbol('x')]: 1 },
    ...[0, -1, 201, 1.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1, null, true, '50'].map(limit => ({ limit }))]) {
    assert.throws(() => session.listInputs(query as InputQuery), error('invalid-input', 400));
  }
  assert.equal(reads, 0);
  assert.throws(() => session.listInputs({ cursor: null } as unknown as InputQuery), error('invalid-cursor', 400));
  deny = true;
  assert.throws(() => session.listInputs(), error('forbidden', 403));
  assert.throws(() => session.listInputs({ cursor: 'bad' }), error('forbidden', 403));
});

test('205 real inputs preserve reverse lexical admission order and default/1/200 page limits', { timeout: 60000 }, async t => {
  const { session } = workspace(t);
  const expected: string[] = [];
  for (let i = 204; i >= 0; i--) { const id = `r${String(i).padStart(3, '0')}`; expected.push(id); await complete(session, id); }
  const before = readFileSync(session.journal.path);
  const page = session.listInputs(); assert.equal(page.items.length, 50); assert.ok(page.nextCursor);
  assert.deepEqual(ids(all(session, { limit: 50 })), expected);
  const large = session.listInputs({ limit: 200 }); assert.equal(large.items.length, 200);
  const tail = session.listInputs({ cursor: large.nextCursor!, limit: 1 });
  assert.deepEqual(ids(tail), [expected[200]]); assert.equal(tail.untilCommit, large.untilCommit);
  assert.deepEqual(ids(all(session, { limit: 200 })), expected);
  assert.equal(session.listInputs({ cursor: large.nextCursor!, limit: 200 }).items.length, 5);
  assert.ok(large.items.every(item => item.commitSeq === large.untilCommit && item.status === 'completed'));
  assert.equal(new Set(large.items.map(item => item.historyHead)).size, 200);
  assert.deepEqual(readFileSync(session.journal.path), before);
});

test('same physical batch fixture preserves change insertion order and updates never reorder inputs', t => {
  const generation = defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Main.' });
  const { session } = workspace(t, generation);
  const order = ['z-last', 'a-first', 'middle'];
  const record = (requestId: string, output: unknown) => ({ requestId, status: 'completed', content: 'private', acceptedAt: '2026-01-01T00:00:00Z', output });
  session.journal.append(order.map(requestId => ({ id: `input:${requestId}`, value: record(requestId, false) })));
  session.journal.append([{ id: 'input:z-last', value: record('z-last', 'later revision') }]);
  assert.deepEqual(ids(all(session, { limit: 1 })), order);
  // The accepted reader uses the original first-terminal boundary.
  assert.equal(session.listInputs({ limit: 1 }).items[0].output, false);
});

test('canonical cursor rejects tampering, cross identity, future seq, invalid positions and duplicate/noncanonical JSON', async t => {
  const space = workspace(t); await complete(space.session, 'z'); await complete(space.session, 'a');
  const first = space.session.listInputs({ limit: 1 }); const cursor = first.nextCursor!;
  const binding = JSON.parse(Buffer.from(cursor, 'base64url').toString());
  const invalid: unknown[] = [null, '', 1, {}, [], '!', `${cursor}=`, 'a',
    ...[{ kind: 'other' }, { channel: 'else' }, { sessionId: randomUUID() }, { untilCommit: space.session.journal.seq + 1 }, { untilCommit: 0 }, { untilCommit: 1 },
      { nextPosition: 0 }, { nextPosition: -1 }, { nextPosition: 2 }, { nextPosition: 999 }, { nextPosition: 0.5 }, { nextPosition: null },
      { nextPosition: Number.MAX_SAFE_INTEGER + 1 }, { extra: true }, { position: 1 }].map(patch => changed(cursor, patch)),
    Buffer.from(JSON.stringify(binding, null, 2)).toString('base64url'),
    Buffer.from(`{"kind":"inputs",${JSON.stringify(binding).slice(1)}`).toString('base64url'),
    token({ nextPosition: binding.nextPosition, untilCommit: binding.untilCommit, sessionId: binding.sessionId, channel: binding.channel, kind: binding.kind }),
    Buffer.from(JSON.stringify(binding).replace('"inputs"', '"\\u0069nputs"')).toString('base64url'),
  ];
  for (const value of invalid) assert.throws(() => space.session.listInputs({ cursor: value } as InputQuery), error('invalid-cursor', 400));
  const another = workspace(t); await complete(another.session, 'z'); await complete(another.session, 'a');
  assert.throws(() => another.session.listInputs({ cursor }), error('invalid-cursor', 400));
  assert.deepEqual(ids(space.session.listInputs({ cursor })), ['a']);
});

test('tokens keep all original branches and input heads through append/rewind and cold reopen', async t => {
  const space = workspace(t); await complete(space.session, 'zA'); await complete(space.session, 'aA');
  const original = space.session.listInputs();
  const first = space.session.listInputs({ limit: 1 });
  const points = space.session.safePoints();
  space.session.rewind({ operationId: 'B', pointId: points.items[0].pointId, expectedHead: points.branch! });
  await complete(space.session, 'B');
  assert.deepEqual(space.session.listInputs({ cursor: first.nextCursor! }), { ...original, items: original.items.slice(1) });
  const branches = space.session.listInputs(); assert.deepEqual(ids(branches), ['zA', 'aA', 'B']);
  assert.equal(branches.items[0].branchId, branches.items[1].branchId); assert.notEqual(branches.items[0].branchId, branches.items[2].branchId);
  for (const item of branches.items) assert.ok(space.session.messages({ branchId: item.branchId, head: item.historyHead }).messages.length > 0);
  const before = space.bytes(space.session); await space.server.close();
  const coldProtocol = new FakeProtocol(); const cold = space.open(coldProtocol);
  assert.deepEqual(cold.session.listInputs({ cursor: first.nextCursor! }), { ...original, items: original.items.slice(1) });
  assert.deepEqual(space.bytes(cold.session), before); assert.equal(coldProtocol.calls, 0);
});

test('fixed committed versions retain queued/shared steer/terminal/discarded heads and refresh local runtime on each page', async t => {
  const held = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>(); t.after(() => release.resolve());
  let steps = 0;
  const protocol: ProviderProtocol = { async *stream() { if (++steps === 1) { held.resolve(); await release.promise; yield result('candidate'); } else yield result('shared'); } };
  const space = workspace(t, chat(), protocol);
  const main = await space.session.submit('z', 'go'); await held.promise;
  const steer = await space.session.submit('a', 'shared', { mode: 'steer' });
  const queued = space.session.listInputs({ limit: 1 });
  assert.equal(queued.items[0].status, 'working');
  const frozenSteer = space.session.listInputs({ cursor: queued.nextCursor! });
  assert.deepEqual([frozenSteer.items[0].delivery, frozenSteer.items[0].progress.phase], ['queued', 'queued']);
  release.resolve(); await Promise.all([main.wait(), steer.wait()]); await space.session.whenIdle();
  const completed = space.session.listInputs();
  assert.equal(completed.items[0].turnId, completed.items[1].turnId);
  assert.equal(completed.items[0].historyHead, completed.items[1].historyHead);
  assert.ok(completed.items.every(item => item.output === 'shared' && item.status === 'completed'));
  assert.deepEqual(space.session.listInputs({ cursor: queued.nextCursor! }), frozenSteer);
  const pending = new PendingProtocol(); await space.server.close(); const reopened = space.open(pending);
  await reopened.session.submit('pending', 'go'); await pending.started.promise;
  await reopened.session.submit('discard', 'later');
  const workingPage = reopened.session.listInputs({ limit: 2 });
  const current = reopened.session.listInputs({ cursor: workingPage.nextCursor!, limit: 1 });
  assert.deepEqual([current.items[0].requestId, current.items[0].status], ['pending', 'working']);
  await reopened.session.cancel(); await reopened.session.whenIdle();
  const noDriver = reopened.session.listInputs({ cursor: workingPage.nextCursor!, limit: 1 });
  assert.deepEqual([noDriver.items[0].status, noDriver.items[0].progress.phase], ['blocked', 'blocked']);
  assert.equal(noDriver.untilCommit, workingPage.untilCommit); assert.equal(noDriver.items[0].historyHead, current.items[0].historyHead);
  const dropped = reopened.session.listInputs().items.at(-1)!;
  assert.deepEqual([dropped.requestId, dropped.delivery, dropped.status], ['discard', 'discarded', 'discarded']); assert.ok(dropped.historyHead);
  const before = space.bytes(reopened.session); await reopened.server.close(); const cold = space.open(new FakeProtocol());
  assert.deepEqual(cold.session.listInputs({ cursor: workingPage.nextCursor!, limit: 1 }), noDriver);
  assert.deepEqual(space.bytes(cold.session), before);
});

test('continuation pages keep own input/branch and qualify inherited roots only at the explicit prefix', async t => {
  let enabled = false; let denyLater = false; let denyOriginal = false; let steps = 0;
  const protocol: ProviderProtocol = { stream() { steps++; return event(steps === 1 ? call('work') : steps === 3 ? call('later') : end()); } };
  const channel = defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: root } }, initial: () => ({}),
    advance: async (progress, ctx) => {
      if (progress.saved['1'] === undefined) ctx.save(await ctx.investigate('prefix', 'probe', 'go'));
      else { await ctx.investigate('suffix', 'probe', 'go'); ctx.finish(false); }
    } });
  const space = workspace(t, channel, protocol, [tool(), tool('later', ['later'])], access => !(enabled && access.action === 'read'
    && access.sources?.some(source => source === 'later' && denyLater || source === 'original' && denyOriginal)));
  await complete(space.session, 'zA');
  const points = space.session.safePoints(); const point = points.items.find(item => item.kind === 'workflow-checkpoint')!;
  const branch = space.session.rewind({ operationId: 'fork', pointId: point.pointId, expectedHead: points.branch! }).branch;
  await (await space.session.continueWorkflow('aB', { branchId: branch.branchId })).wait(); await space.session.whenIdle();
  const first = space.session.listInputs({ limit: 1 }); const second = space.session.listInputs({ cursor: first.nextCursor! });
  assert.deepEqual(ids(first), ['zA']); assert.deepEqual(ids(second), ['aB']);
  assert.equal(second.items[0].branchId, branch.branchId); assert.notEqual(second.items[0].branchId, first.items[0].branchId);
  assert.equal(second.items[0].output, false); assert.equal(Object.hasOwn(second.items[0].progress, 'details'), false);
  enabled = true; denyLater = true;
  assert.throws(() => space.session.listInputs({ limit: 1 }), error('forbidden', 403));
  assert.deepEqual(space.session.listInputs({ cursor: first.nextCursor! }), second);
  denyOriginal = true;
  assert.throws(() => space.session.listInputs({ cursor: first.nextCursor! }), error('forbidden', 403));
  denyLater = false; denyOriginal = false;
  await space.server.close(); const cold = space.open(new FakeProtocol());
  assert.deepEqual(cold.session.listInputs({ cursor: first.nextCursor! }), second);
});

class ManualClock implements Clock {
  time = Date.parse('2026-01-01T00:00:00Z'); timers: { at: number; callback: () => void; cancelled: boolean }[] = [];
  now() { return new Date(this.time).toISOString(); }
  callLater(ms: number, callback: () => void): Timer { const timer = { at: this.time + ms, callback, cancelled: false }; this.timers.push(timer); return { cancel: () => { timer.cancelled = true; } }; }
  advance(ms: number) { this.time += ms; for (const timer of this.timers.filter(item => !item.cancelled && item.at <= this.time)) { timer.cancelled = true; timer.callback(); } }
}

async function rounds(t: TestContext, authorize: Authorize = () => true, firstMaterial = true) {
  const clock = new ManualClock(); const previous = useClock(clock); t.after(() => useClock(previous));
  let session: Session; let steps = 0;
  const protocol: ProviderProtocol = { stream() { return event(++steps % 2 === 0 ? end() : call(steps === 1 && firstMaterial ? 'work' : 'later')); } };
  const channel = defineLoopChannel({ name: 'loop', version: 'birth-v1', intervalMs: 1000, execute: { configurations: { probe: root } }, initial: () => ({}),
    advance: async (progress, ctx) => {
      if (firstMaterial || progress.round !== 1) await ctx.investigate('probe', 'probe', 'go');
      const checkpoint = session.journal.records.get('workflow') as object;
      // Legal committed reader fixture; no progress writer is implied.
      session.appendBusiness([{ id: 'workflow', value: { ...checkpoint, progress: progress.round === 1 ? null : false } }]);
      ctx.finish(progress.round);
    } });
  const space = workspace(t, channel, protocol, [tool(), tool('later', ['later'])], authorize); session = space.session;
  await complete(session, 'z'); clock.advance(1000); await session.whenIdle();
  return { ...space, clock };
}

test('loop pages select old round projections and authorize only material present on this page', async t => {
  let enabled = false; const denied = new Set<string>(); const asked: string[] = [];
  const space = await rounds(t, access => {
    if (!enabled || access.action !== 'read' || !access.tool) return true;
    asked.push(...(access.sources ?? [])); return !access.sources?.some(source => denied.has(source));
  });
  enabled = true; denied.add('later');
  const first = space.session.listInputs({ limit: 1 });
  assert.deepEqual([first.items[0].requestId, first.items[0].output, first.items[0].progress.details], ['z', 1, null]);
  assert.equal(asked.includes('later'), false); assert.ok(asked.includes('original'));
  assert.throws(() => space.session.listInputs({ cursor: first.nextCursor! }), error('forbidden', 403));
  assert.throws(() => space.session.listInputs({ limit: 200 }), error('forbidden', 403));
  denied.clear(); asked.length = 0;
  const second = space.session.listInputs({ cursor: first.nextCursor! });
  assert.deepEqual([second.items[0].output, second.items[0].progress.details], [2, false]);
  assert.equal(asked.includes('original'), false); assert.ok(asked.includes('later'));
  second.items[0].progress.details = 'mutated';
  assert.equal(space.session.listInputs({ cursor: first.nextCursor! }).items[0].progress.details, false);
  space.clock.advance(1000); await space.session.whenIdle();
  assert.deepEqual(ids(space.session.listInputs({ cursor: first.nextCursor! })), [second.items[0].requestId]);
  const before = space.bytes(space.session); await space.server.close(); const cold = space.open(new FakeProtocol());
  assert.equal(cold.session.listInputs({ cursor: first.nextCursor! }).items[0].progress.details, false);
  assert.deepEqual(space.bytes(cold.session), before);
});

for (const mode of ['unknown', 'final-revoke', 'principal', 'close'] as const) {
  test(`page ${mode} rechecks authority and returns no partial result`, async t => {
    let enabled = false; let reads = 0;
    let session: Session;
    const space = await rounds(t, access => {
      if (!enabled || access.action !== 'read' || !access.tool || !access.sources?.includes('later')) return true;
      reads++;
      if (mode === 'unknown') return null;
      if (reads === 2) {
        if (mode === 'final-revoke') return false;
        if (mode === 'principal') space.principal.id = 'other';
        if (mode === 'close') session.journal.close();
      }
      return true;
    }); session = space.session;
    const first = session.listInputs({ limit: 1 }); const before = space.bytes(session); enabled = true;
    const code = mode === 'unknown' ? 'authorization-unavailable' : mode === 'close' ? 'session-closed' : 'forbidden';
    assert.throws(() => session.listInputs({ cursor: first.nextCursor! }), error(code, code === 'forbidden' ? 403 : 503));
    space.principal.id = PRINCIPAL.id; assert.deepEqual(space.bytes(session), before);
  });
}

test('missing original source map is irrelevant until the page reaches material with a tool lineage', async t => {
  const space = await rounds(t, () => true, false);
  const file = space.session.journal.path; await space.server.close();
  const rows = readFileSync(file, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line));
  for (const row of rows) for (const change of row.changes) if (change.id === 'session') delete change.value.toolSources;
  writeFileSync(file, rows.map(row => JSON.stringify(row)).join('\n') + '\n');
  const cold = space.open(new FakeProtocol()); const before = space.bytes(cold.session);
  const first = cold.session.listInputs({ limit: 1 }); assert.equal(first.items[0].output, 1);
  assert.throws(() => cold.session.listInputs({ cursor: first.nextCursor! }), error('authorization-unavailable'));
  assert.deepEqual(space.bytes(cold.session), before);
});

test('reentry append/rewind/query mutation happens after every selected item is fixed and never expands the page', async t => {
  let hook: (() => void) | undefined;
  const space = workspace(t, chat(), new FakeProtocol(), [], access => { if (access.action === 'read' && hook) { const callback = hook; hook = undefined; callback(); } return true; });
  await complete(space.session, 'z'); await complete(space.session, 'a');
  const query: InputQuery = { limit: 1 }; const expected = space.session.listInputs(query);
  let submitted: ReturnType<Session['submit']> | undefined;
  hook = () => { query.limit = 200; submitted = space.session.submit('new', 'new'); };
  assert.deepEqual(space.session.listInputs(query), expected);
  await (await submitted!).wait(); await space.session.whenIdle();
  assert.deepEqual(ids(space.session.listInputs({ cursor: expected.nextCursor! })), ['a']);
  const full = space.session.listInputs(); const points = space.session.safePoints();
  hook = () => { space.session.rewind({ operationId: 'B', pointId: points.items[0].pointId, expectedHead: points.branch! }); };
  assert.deepEqual(space.session.listInputs(), full);
  const onB = space.session.listInputs(); assert.deepEqual(onB.items.map(item => item.historyHead), full.items.map(item => item.historyHead));
});

for (const mode of ['unknown', 'principal', 'server-close'] as const) {
  test(`final metadata ${mode} aborts a fully prepared page without writes or deadlock`, async t => {
    let enabled = false; let reads = 0; let closing: Promise<void> | undefined;
    const space = workspace(t, chat(), new FakeProtocol(), [], access => {
      if (!enabled || access.action !== 'read' || access.tool !== undefined) return true;
      if (++reads === 2) {
        if (mode === 'unknown') return null;
        if (mode === 'principal') space.principal.id = 'other';
        if (mode === 'server-close') closing = space.server.close();
      }
      return true;
    });
    await complete(space.session, 'z'); await complete(space.session, 'a'); const before = space.bytes(space.session); enabled = true;
    const code = mode === 'unknown' ? 'authorization-unavailable' : mode === 'principal' ? 'forbidden' : 'session-closed';
    assert.throws(() => space.session.listInputs(), error(code, code === 'forbidden' ? 403 : 503));
    if (closing) await closing;
    space.principal.id = PRINCIPAL.id; assert.deepEqual(space.bytes(space.session), before);
  });
}

test('cold pages with preparedRef call no business/protocol/credential/recover and source-only deny performs zero artifact I/O', async t => {
  let sealed = false; let calls = 0; let deny = false;
  const guard = () => { calls++; if (sealed) throw new Error('unexpected business callback'); };
  const definition = defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, sources: ['original'], parse: args => { guard(); return args; }, execute: args => { guard(); return args; }, toModel: () => { guard(); return 'done'; } });
  const protocol: ProviderProtocol = { async *stream() { guard(); yield calls < 5 ? call('work', { value: '界😀'.repeat(12000) }) : result(); } };
  const space = workspace(t, chat(['work']), protocol, [definition], access => !(deny && access.action === 'read' && access.tool === undefined && access.sources?.includes('original')), () => { guard(); return 'secret'; });
  await complete(space.session, 'z'); await complete(space.session, 'a');
  const expected = all(space.session, { limit: 1 }); await space.server.close(); sealed = true;
  const count = calls; const cold = space.open(new FakeProtocol(), chat(), []); const before = space.bytes(cold.session);
  t.mock.method(cold.session, 'findInput', () => { throw new Error('unexpected public find recapture'); });
  t.mock.method(cold.session, 'recover', () => { throw new Error('unexpected recover'); });
  assert.deepEqual(all(cold.session, { limit: 1 }), expected); assert.equal(calls, count);
  const original = fs.readFileSync; let artifactReads = 0;
  t.mock.method(fs, 'readFileSync', (...args: Parameters<typeof fs.readFileSync>) => { if (String(args[0]).includes('/artifacts/')) artifactReads++; return original(...args); });
  syncBuiltinESMExports();
  try { deny = true; assert.throws(() => cold.session.listInputs({ limit: 1 }), error('forbidden', 403)); assert.equal(artifactReads, 0); }
  finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
  assert.deepEqual(space.bytes(cold.session), before);
});
