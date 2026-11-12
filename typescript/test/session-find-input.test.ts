/** Public input reads over actual native Session/Journal admission and history. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import fs, { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineGenerationChannel, defineWorkflowChannel, defineLoopChannel, defineTool, ServiceError } from '../src/index.js';
import type { InputView } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { FakeProtocol, PendingProtocol, ScriptedProtocol, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;
const PARAMETERS = { type: 'object', properties: { value: { type: 'string' } } };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const root = { model: 'prov/text', instructions: 'Root.', tools: ['work'], end: END };
const error = (code: string, status = 503) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;
const chat = (tools: readonly string[] = ['work']) => defineInteractiveChannel({ name: 'chat', version: 'birth-v1', model: 'prov/text', instructions: 'Main.', tools });
const work = (sources: readonly string[] = ['original']) => defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, sources, execute: args => args });
const call = (name: string, args: unknown = {}): ModelEvent => ({ type: 'result', text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }] });
const end = () => call('end', { answer: 'done' });
const result = (text = 'done'): ModelEvent => ({ type: 'result', text, stop: 'stop' });
async function* event(value: ModelEvent): AsyncGenerator<ModelEvent> { yield value; }
const script = (args: unknown = {}) => new ScriptedProtocol([{ toolCalls: [{ id: 'work', name: 'work', arguments: JSON.stringify(args) }] }, { text: 'done' }]);

function workspace(t: TestContext, channel: Channel, protocol: ProviderProtocol, tools: readonly ToolDefinition[] = [], authorize: Authorize = () => true,
  credential = () => 'secret') {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-find-input-'));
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
function found(session: Session, requestId = 'r1'): InputView { const view = session.findInput(requestId); assert.ok(view); return view; }

for (const failed of [false, true]) {
  test(`generation generating/validating and protocol-success business-${failed ? 'failed' : 'completed'} are distinct`, async t => {
    const ready = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>();
    t.after(() => release.resolve());
    let session: Session;
    let validating: InputView | undefined;
    const protocol: ProviderProtocol = { async *stream() { ready.resolve(); await release.promise; yield result('raw'); } };
    const channel = defineGenerationChannel({ name: 'gen', version: 'birth-v1', model: 'prov/text', instructions: 'Main.', readOutput: () => {
      validating = found(session);
      if (failed) throw new ServiceError('business-invalid'); return null;
    } });
    const space = workspace(t, channel, protocol); session = space.session;
    assert.equal(session.findInput('r1'), null);
    const submission = await session.submit('r1', 'go'); await ready.promise;
    const during = found(session);
    assert.deepEqual([during.status, during.progress.phase], ['working', 'generating']);
    assert.equal('delivery' in during, false); assert.equal('historyHead' in during, false);
    release.resolve(); await submission.wait(); await session.whenIdle();
    assert.deepEqual([validating!.status, validating!.progress.phase], ['working', 'validating']);
    const finished = found(session);
    assert.equal(finished.status, failed ? 'failed' : 'completed');
    assert.equal(finished.contentVersion, 'birth-v1');
    if (failed) assert.deepEqual(finished.error, { code: 'business-invalid', message: 'business-invalid' });
    else assert.equal(finished.output, null);
    assert.equal(finished.cancelRequested, false);
    const before = space.bytes(session);
    await space.server.close();
    const cold = space.open(new FakeProtocol(), defineGenerationChannel({ name: 'gen', version: 'new-v9', model: 'prov/text', instructions: 'Changed.' }));
    assert.deepEqual(cold.session.findInput('r1'), finished); assert.deepEqual(space.bytes(cold.session), before);
  });
}

test('invalid IDs, unknown authorization ordering and closed lifecycle are exact', async t => {
  let deny = false; let reads = 0;
  const space = workspace(t, chat([]), new FakeProtocol(), [], access => { if (access.action === 'read') { reads++; return !deny; } return true; });
  for (const id of ['', '.', '..', 'a b', '/bad', 'x'.repeat(129), null, 42]) assert.throws(() => space.session.findInput(id as string), error('invalid-request-id', 400));
  assert.equal(reads, 0);
  assert.equal(space.session.findInput('unknown'), null); assert.equal(reads, 2);
  deny = true;
  assert.throws(() => space.session.findInput('unknown'), error('forbidden', 403));
  await space.server.close(); assert.throws(() => space.session.findInput('unknown'), error('session-closed'));
});

for (const kind of ['generation', 'interactive', 'workflow'] as const) {
  test(`cold ${kind} accepted input is blocked and find never resumes a driver`, async t => {
    const pending = new PendingProtocol();
    const channel = kind === 'generation' ? defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Main.' })
      : kind === 'interactive' ? chat([]) : defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: { ...root, tools: [] } } }, initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'go')) });
    const space = workspace(t, channel, pending);
    await space.session.submit('r1', 'go'); await pending.started.promise;
    assert.equal(found(space.session).status, 'working');
    await space.server.close(); const coldProtocol = new FakeProtocol(); const cold = space.open(coldProtocol);
    const before = space.bytes(cold.session);
    const view = found(cold.session);
    assert.deepEqual([view.status, view.progress.phase], ['blocked', 'blocked']);
    assert.equal(coldProtocol.calls, 0); assert.deepEqual(space.bytes(cold.session), before);
  });
}

test('interactive queued steer claims the canonical main turn, retains its ID and shares the original result/head', async t => {
  const held = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  let steps = 0;
  const protocol: ProviderProtocol = { async *stream() { if (++steps === 1) { held.resolve(); await release.promise; yield result('candidate'); } else yield result('shared'); } };
  const { session } = workspace(t, chat([]), protocol);
  const first = await session.submit('r1', 'go'); await held.promise;
  const steer = await session.submit('steer', 'include me', { mode: 'steer' });
  const queued = found(session, 'steer');
  assert.deepEqual([queued.status, queued.progress.phase, queued.delivery], ['accepted', 'queued', 'queued']);
  assert.equal('turnId' in queued, false);
  const birth = session.journal.versions('input:steer')[0].commitSeq;
  assert.equal([...session.journal.records.values()].some(value => typeof value === 'object' && value !== null && (value as { nodeId?: string }).nodeId === queued.historyHead && (value as { seq?: number }).seq === birth), true);
  release.resolve(); await Promise.all([first.wait(), steer.wait()]); await session.whenIdle();
  const a = found(session); const b = found(session, 'steer');
  assert.deepEqual([b.requestId, b.delivery, b.status, b.output], ['steer', 'included', 'completed', 'shared']);
  assert.equal(a.turnId, b.turnId); assert.equal(a.historyHead, b.historyHead);
  assert.deepEqual(session.messages({ branchId: a.branchId, head: a.historyHead }).messages.map(message => message.role), ['user', 'user', 'assistant']);
  await complete(session, 'later'); assert.equal(found(session).historyHead, a.historyHead);
});

test('cancelled canonical turn and discarded queue retain distinct original boundaries and later stop does not relabel old completed', async t => {
  const protocol = new PendingProtocol(); const { session } = workspace(t, chat([]), protocol);
  await session.submit('r1', 'go'); await protocol.started.promise;
  await session.submit('queued', 'later');
  await session.cancel(); await session.whenIdle();
  const cancelled = found(session); const dropped = found(session, 'queued');
  assert.deepEqual([cancelled.status, cancelled.cancelRequested], ['cancelled', true]);
  assert.deepEqual([dropped.status, dropped.delivery, dropped.progress.phase], ['discarded', 'discarded', 'discarded']);
  assert.ok(dropped.error?.code); assert.equal(dropped.turnId, undefined);
  assert.ok(dropped.historyHead); assert.ok(cancelled.historyHead);
});

for (const version of [undefined, '', null, 1, {}]) {
  test(`known input with invalid birth contentVersion ${JSON.stringify(version)} is corrupt, unknown is null`, async t => {
    const space = workspace(t, chat([]), new FakeProtocol()); await complete(space.session);
    const file = space.session.journal.path; await space.server.close();
    const rows = readFileSync(file, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line));
    const first = rows[0].changes.find((change: { id: string }) => change.id === 'session').value;
    if (version === undefined) delete first.contentVersion; else first.contentVersion = version;
    writeFileSync(file, rows.map(row => JSON.stringify(row)).join('\n') + '\n');
    const cold = space.open(new FakeProtocol()); const before = space.bytes(cold.session);
    assert.equal(cold.session.findInput('unknown'), null);
    assert.throws(() => cold.session.findInput('r1'), error('corrupt-session'));
    assert.deepEqual(space.bytes(cold.session), before);
  });
}

for (const mode of ['deny', 'unknown', 'map-missing', 'map-corrupt', 'undeclared', 'final-revoke', 'principal', 'close'] as const) {
  test(`output delivery ${mode} uses current original material qualification`, async t => {
    let enabled = false; let reads = 0;
    let session: Session; let principal: { namespace: string; id: string };
    const space = workspace(t, chat(), script(), [work()], access => {
      if (!enabled || access.action !== 'read' || !access.tool) return true;
      reads++;
      if (mode === 'deny' || mode === 'final-revoke' && reads === 2) return false;
      if (mode === 'unknown') return null;
      if (mode === 'principal') principal.id = 'other';
      if (mode === 'close') session.journal.close();
      return true;
    });
    ({ session, principal } = space); await complete(session);
    if (mode.startsWith('map') || mode === 'undeclared') {
      const saved = structuredClone(session.journal.records.get('session')) as Record<string, unknown>;
      if (mode === 'map-missing') delete saved.toolSources;
      else saved.toolSources = mode === 'map-corrupt' ? { work: ['same', 'same'] } : {};
      // Sources are immutable initialization facts; put this corruption at its
      // original version in a cold journal rather than borrowing a later node.
      await space.server.close();
      const file = session.journal.path;
      const rows = readFileSync(file, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line));
      rows[0].changes.find((entry: { id: string }) => entry.id === 'session').value = saved;
      writeFileSync(file, rows.map(row => JSON.stringify(row)).join('\n') + '\n');
      session = space.open().session;
    }
    const before = space.bytes(session); enabled = true;
    const code = mode === 'map-corrupt' ? 'corrupt-session' : ['unknown', 'map-missing', 'undeclared'].includes(mode) ? 'authorization-unavailable' : mode === 'close' ? 'session-closed' : 'forbidden';
    assert.throws(() => session.findInput('r1'), error(code, code === 'forbidden' ? 403 : 503));
    principal.id = PRINCIPAL.id; assert.deepEqual(space.bytes(session), before);
    if (mode === 'final-revoke') assert.equal(reads, 2);
  });
}

test('preparedRef source-only denial is before artifact I/O and cold registry changes keep original sources', async t => {
  let enabled = false; let deny = true; const reads: string[][] = [];
  const args = { value: '界😀'.repeat(12000) };
  const space = workspace(t, chat(), script(args), [work()], access => {
    if (!enabled || access.action !== 'read') return true;
    if (access.tool) reads.push([...(access.sources ?? [])]);
    return !(deny && access.tool === undefined && access.sources?.includes('original'));
  });
  await complete(space.session); await space.server.close();
  const coldProtocol = new FakeProtocol(); const cold = space.open(coldProtocol, chat([]), []);
  let artifactReads = 0; const original = fs.readFileSync;
  t.mock.method(fs, 'readFileSync', (...args: Parameters<typeof fs.readFileSync>) => { if (String(args[0]).includes('/artifacts/')) artifactReads++; return original(...args); });
  syncBuiltinESMExports();
  try {
    enabled = true; assert.throws(() => cold.session.findInput('r1'), error('forbidden', 403)); assert.equal(artifactReads, 0);
    deny = false; assert.equal(found(cold.session).status, 'completed'); assert.equal(artifactReads, 1);
    assert.deepEqual(reads, [['original'], ['original']]); assert.equal(coldProtocol.calls, 0);
  } finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
});

test('metadata-only open and queued reads do not ask for tool material', async t => {
  let enabled = false; const pending = new PendingProtocol();
  const space = workspace(t, chat(), pending, [work()], access => !(enabled && access.action === 'read' && access.tool !== undefined));
  await space.session.submit('r1', 'go'); await pending.started.promise;
  await space.session.submit('queued', 'go'); enabled = true;
  assert.equal(found(space.session).status, 'working'); assert.equal(found(space.session, 'queued').progress.phase, 'queued');
});

class ManualClock implements Clock {
  time = Date.parse('2026-01-01T00:00:00Z'); timers: { at: number; callback: () => void; cancelled: boolean }[] = [];
  now() { return new Date(this.time).toISOString(); }
  callLater(ms: number, callback: () => void): Timer { const timer = { at: this.time + ms, callback, cancelled: false }; this.timers.push(timer); return { cancel: () => { timer.cancelled = true; } }; }
  advance(ms: number) { this.time += ms; for (const timer of this.timers.filter(item => !item.cancelled && item.at <= this.time)) { timer.cancelled = true; timer.callback(); } }
}

test('loop chooses the original round checkpoint projection including null/false and returns detached DTOs', async t => {
  const clock = new ManualClock(); const previous = useClock(clock); t.after(() => useClock(previous));
  let session: Session;
  const channel = defineLoopChannel({ name: 'loop', version: '1', intervalMs: 1000, execute: { configurations: { probe: { ...root, tools: [] } } }, initial: () => ({}), advance: async (progress, ctx) => {
    const saved = session.journal.records.get('workflow') as object;
    session.appendBusiness([{ id: 'workflow', value: { ...saved, progress: progress.round === 1 ? null : false } }]);
    ctx.finish(progress.round);
  } });
  const space = workspace(t, channel, new FakeProtocol()); session = space.session;
  await complete(session);
  const first = found(session); assert.equal(first.progress.details, null); assert.equal(first.output, 1);
  clock.advance(1000); await session.whenIdle();
  const nextId = [...session.inputs.keys()].find(id => id !== 'r1')!;
  assert.equal(found(session, nextId).progress.details, false); assert.equal(found(session).progress.details, null);
  first.progress.details = 'mutated'; assert.equal(found(session).progress.details, null);
  await space.server.close(); const cold = space.open(new FakeProtocol());
  assert.equal(found(cold.session).progress.details, null); assert.equal(found(cold.session, nextId).progress.details, false);
});

test('terminal original historyHead survives later turns/current B and read callbacks cannot slide captured data', async t => {
  let hook: (() => void) | undefined;
  const space = workspace(t, chat([]), new FakeProtocol(), [], access => { if (access.action === 'read' && hook) { const callback = hook; hook = undefined; callback(); } return true; });
  await complete(space.session);
  const first = found(space.session); const originalMessages = space.session.messages({ branchId: first.branchId, head: first.historyHead }).messages;
  await complete(space.session, 'r2');
  const points = space.session.safePoints();
  hook = () => { space.session.rewind({ operationId: 'fork', pointId: points.items[0].pointId, expectedHead: points.branch! }); };
  const upper = space.session.journal.seq;
  const fixed = found(space.session);
  assert.equal(fixed.commitSeq, upper); assert.equal(fixed.historyHead, first.historyHead); assert.equal(fixed.branchId, first.branchId);
  assert.deepEqual(space.session.messages({ branchId: fixed.branchId, head: fixed.historyHead }).messages, originalMessages);
  await complete(space.session, 'b');
  assert.equal(found(space.session).historyHead, first.historyHead);
  let submitted: ReturnType<Session['submit']> | undefined;
  hook = () => { submitted = space.session.submit('after-read', 'go'); };
  const prior = space.session.journal.seq; assert.equal(found(space.session).commitSeq, prior);
  await (await submitted!).wait(); await space.session.whenIdle();
});

test('generation execute reentry before attach has no registered driver and never persists a blocked rewrite', async t => {
  let session: Session; let observed: InputView | undefined;
  const channel = defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Main.' });
  const space = workspace(t, channel, new FakeProtocol(), [], access => {
    if (access.action === 'execute') {
      const before = space.bytes(session); observed = found(session);
      assert.deepEqual(space.bytes(session), before);
    }
    return true;
  }); session = space.session;
  await complete(session);
  assert.deepEqual([observed!.status, observed!.progress.phase], ['blocked', 'blocked']);
  assert.equal((session.journal.versions('input:r1')[0].value as { status: string }).status, 'accepted');
  assert.equal(found(session).status, 'completed');
});

test('completed old input ignores later unrelated stop and later source; consumed earlier history still requires its source', async t => {
  let enabled = false; const denied = new Set<string>();
  const later = defineTool({ name: 'later', description: 'Later.', parameters: PARAMETERS, sources: ['later'], execute: () => 'later' });
  const space = workspace(t, chat(['work', 'later']), new ScriptedProtocol([
    { toolCalls: [{ id: 'w', name: 'work', arguments: '{}' }] }, { text: 'first' },
    { toolCalls: [{ id: 'l', name: 'later', arguments: '{}' }] }, { text: 'second' },
  ]), [work(), later], access => !(enabled && access.action === 'read' && access.sources?.some(source => denied.has(source))));
  await complete(space.session); await complete(space.session, 'r2');
  denied.add('later'); enabled = true;
  assert.equal(found(space.session).output, 'first');
  assert.throws(() => space.session.findInput('r2'), error('forbidden', 403));
  denied.clear(); denied.add('original');
  assert.throws(() => space.session.findInput('r2'), error('forbidden', 403));
  denied.clear();
  space.session.appendBusiness([{ id: 'stop', value: { status: 'cancelled', requestId: 'r2', requestedAt: '2026-01-01T00:00:00Z' } }]);
  assert.equal(found(space.session).cancelRequested, false);
});

test('workflow continuation keeps own branch/checkpoint projection while inherited producer authority stays at exact original head', async t => {
  let session: Session; let enabled = false; const denied = new Set<string>();
  const later = defineTool({ name: 'later', description: 'Later.', parameters: PARAMETERS, sources: ['later'], execute: () => 'later' });
  let steps = 0;
  const protocol: ProviderProtocol = { stream() { steps++; return event(steps === 1 ? call('work') : steps === 3 ? call('later') : end()); } };
  const channel = defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: { ...root, tools: ['work', 'later'] } } },
    initial: () => ({}), advance: async (progress, ctx) => {
      if (progress.saved['1'] === undefined) ctx.save(await ctx.investigate('prefix', 'probe', 'go'));
      else { await ctx.investigate('suffix', 'probe', 'go'); ctx.finish(false); }
    } });
  const space = workspace(t, channel, protocol, [work(), later], access => !(enabled && access.action === 'read' && access.sources?.some(source => denied.has(source)))); session = space.session;
  await complete(session, 'A');
  const original = found(session, 'A'); assert.equal(Object.hasOwn(original.progress, 'details'), false);
  // The progress writer is a later increment. Seed legal original checkpoint
  // versions, cold-restore its mirror, then run real continuation admission and
  // later investigation revisions to verify the actual cloning path.
  const file = session.journal.path; await space.server.close();
  const rows = readFileSync(file, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line));
  for (const row of rows) for (const change of row.changes) if (change.id === 'workflow') change.value.progress = { original: false };
  writeFileSync(file, rows.map(row => JSON.stringify(row)).join('\n') + '\n');
  const reopened = space.open(); session = reopened.session;
  const points = session.safePoints(); const point = points.items.find(item => item.kind === 'workflow-checkpoint')!;
  const fork = session.rewind({ operationId: 'fork', pointId: point.pointId, expectedHead: points.branch! }).branch;
  const continuation = await session.continueWorkflow('B', { branchId: fork.branchId });
  await continuation.wait(); await session.whenIdle();
  const birthB = session.journal.versions('input:B')[0].commitSeq;
  const birthCheckpoint = session.journal.versions('workflow').find(version => version.commitSeq === birthB)!;
  assert.deepEqual((birthCheckpoint.value as { progress: unknown }).progress, { original: false });
  const b = found(session, 'B');
  assert.equal(b.branchId, fork.branchId); assert.equal(b.output, false); assert.deepEqual(b.progress.details, { original: false });
  assert.notEqual(b.branchId, original.branchId);
  // A's suffix used later; B only inherits the earlier completed prefix.
  enabled = true; denied.add('later');
  assert.deepEqual(found(session, 'B'), b);
  assert.throws(() => session.findInput('A'), error('forbidden', 403));
  denied.clear(); denied.add('original');
  assert.throws(() => session.findInput('B'), error('forbidden', 403));
  denied.clear();
  const before = space.bytes(session); await reopened.server.close(); const cold = space.open(new FakeProtocol());
  assert.deepEqual(found(cold.session, 'B'), b); assert.deepEqual(space.bytes(cold.session), before);
});

for (const projection of [null, false, { safe: [null, false] }]) {
  test(`committed workflow progress ${JSON.stringify(projection)} triggers material authority and is detached`, async t => {
    let session: Session; let enabled = false;
    const pause = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>(); t.after(() => release.resolve());
    let projected = false;
    const channel = defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: root } }, initial: () => ({}),
      advance: async (_p, ctx) => {
        await ctx.investigate('probe', 'probe', 'go');
        const checkpoint = session.journal.records.get('workflow') as object;
        session.appendBusiness([{ id: 'workflow', value: { ...checkpoint, progress: projection } }]);
        projected = true; pause.resolve(); await release.promise; ctx.finish(null);
      } });
    let steps = 0;
    const space = workspace(t, channel, { stream: () => event(++steps === 1 ? call('work') : end()) }, [work()], access => !(enabled && access.action === 'read' && access.sources?.includes('original')));
    session = space.session; const submission = await session.submit('r1', 'go'); await pause.promise;
    assert.ok(projected); const view = found(session); assert.deepEqual(view.progress.details, projection);
    if (view.progress.details && typeof view.progress.details === 'object') (view.progress.details as { safe: unknown[] }).safe.push('mutation');
    assert.deepEqual(found(session).progress.details, projection);
    enabled = true; assert.throws(() => session.findInput('r1'), error('forbidden', 403));
    enabled = false; release.resolve(); await submission.wait(); await session.whenIdle();
    assert.deepEqual(found(session).progress.details, projection); assert.equal(found(session).output, null);
  });
}

for (const details of [null, false]) {
  test(`error.details ${JSON.stringify(details)} is material even when falsey`, async t => {
    let enabled = false;
    const space = workspace(t, chat(), script(), [work()], access => !(enabled && access.action === 'read' && access.sources?.includes('original')));
    await complete(space.session);
    const view = found(space.session); const key = `turn:${view.turnId}`;
    // Prepare a legal native terminal fixture at its original terminal batch.
    // A turn keeps a responseRef only while it is completed, so the rewritten
    // failed terminal drops both the hydrated output and that reference: the
    // fixture models the original failed-writer shape, not a lost reference.
    const file = space.session.journal.path; await space.server.close();
    const rows = readFileSync(file, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line));
    for (const row of rows) for (const change of row.changes) if (change.id === key && change.value.status === 'completed') {
      const { output: _output, responseRef: _responseRef, ...terminal } = change.value;
      change.value = { ...terminal, status: 'failed', code: 'business-failed', details };
    }
    writeFileSync(file, rows.map(row => JSON.stringify(row)).join('\n') + '\n');
    const cold = space.open(new FakeProtocol());
    assert.equal(found(cold.session).error!.details, details);
    enabled = true; assert.throws(() => cold.session.findInput('r1'), error('forbidden', 403));
  });
}

test('final metadata reentry identity/close refuses buffered output and unknown denial has no presence leak', async t => {
  let mode = ''; let reads = 0; let session: Session;
  const space = workspace(t, chat([]), new FakeProtocol(), [], access => {
    if (!mode || access.action !== 'read') return true;
    if (++reads === 2) {
      if (mode === 'principal') space.principal.id = 'other';
      if (mode === 'close') session.journal.close();
      if (mode === 'unknown') return null;
    }
    return true;
  }); session = space.session; await complete(session);
  const before = space.bytes(session);
  for (const next of ['unknown', 'principal', 'close']) {
    mode = next; reads = 0;
    assert.throws(() => session.findInput('r1'), error(next === 'principal' ? 'forbidden' : next === 'close' ? 'session-closed' : 'authorization-unavailable', next === 'principal' ? 403 : 503));
    space.principal.id = PRINCIPAL.id;
  }
  assert.deepEqual(space.bytes(session), before);
});

test('cold find performs no parse, execute, toModel, credential, workflow callback, clock or recover and writes no bytes', async t => {
  let sealed = false; let calls = 0;
  const guard = () => { calls++; if (sealed) throw new Error('unexpected callback'); };
  const definition = defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, sources: ['original'], parse: args => { guard(); return args; }, execute: args => { guard(); return args; }, toModel: () => { guard(); return 'done'; } });
  const channel = defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: root } }, initial: () => { guard(); return {}; },
    advance: async (_p, ctx) => { guard(); ctx.finish(await ctx.investigate('probe', 'probe', 'go')); }, readOutput: value => { guard(); return value; } });
  let steps = 0;
  const protocol: ProviderProtocol = { stream() { guard(); return event(++steps === 1 ? call('work', { value: '界😀'.repeat(12000) }) : end()); } };
  const space = workspace(t, channel, protocol, [definition], () => true, () => { guard(); return 'secret'; });
  await complete(space.session); const expected = found(space.session); await space.server.close();
  sealed = true; const count = calls; const cold = space.open(); const before = space.bytes(cold.session);
  t.mock.method(cold.session, 'recover', () => { throw new Error('unexpected recover'); });
  t.mock.method(cold.session, 'toolFacts', () => { throw new Error('unexpected public facts recapture'); });
  const prior = useClock({ now() { throw new Error('unexpected clock'); }, callLater() { throw new Error('unexpected timer'); } });
  try { assert.deepEqual(found(cold.session), expected); } finally { useClock(prior); }
  assert.equal(calls, count); assert.deepEqual(space.bytes(cold.session), before);
});

test('interactive output qualifies observed child material through the original system relay closure', async t => {
  let main = 0; let child = 0; let enabled = false; let denied = false; const reads: string[] = [];
  const protocol: ProviderProtocol = { async *stream(request) {
    if (request.payload.messages[0].content.includes('Child.')) { yield ++child === 1 ? call('work', { value: 'private child' }) : end(); return; }
    yield ++main === 1 ? call('conversation_create', { key: 'kid', target: 'worker' }) : main === 2 ? call('conversation_observe', { wait: true }) : result('shared child result');
  } };
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['work'], delegation: {
    maxGeneration: 1, maxChildren: 2, targets: { worker: { model: 'prov/text', instructions: 'Child.', tools: ['work'], end: END } },
  } });
  const space = workspace(t, channel, protocol, [work()], access => {
    if (!enabled || access.action !== 'read' || !access.tool) return true;
    reads.push(access.tool.name); return !(denied && access.sources?.includes('original'));
  });
  await complete(space.session); enabled = true;
  const view = found(space.session); assert.equal(view.output, 'shared child result');
  assert.ok(reads.includes('conversation_observe')); assert.ok(reads.includes('work'));
  denied = true; assert.throws(() => space.session.findInput('r1'), error('forbidden', 403));
  await space.server.close(); const cold = space.open(new FakeProtocol());
  assert.throws(() => cold.session.findInput('r1'), error('forbidden', 403));
  denied = false; assert.deepEqual(found(cold.session), view);
});
