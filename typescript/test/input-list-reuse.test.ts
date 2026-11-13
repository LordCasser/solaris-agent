/** Hot listInputs reuses a fixed capture and does not walk unrelated journal history. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, ServiceError } from '../src/index.js';
import type { Authorize, Session } from '../src/session/session.js';
import { admittedRequestIds, clearInputCaptures, INPUT_LIST_CAPACITY, INPUT_PROJECTION_BOUND_CAPACITY, INPUT_PROJECTION_CAPACITY, INPUT_SNAPSHOT_CAPACITY, inputIndexScans, inputProjectionRetained } from '../src/session/inputs.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const chat = defineInteractiveChannel({ name: 'chat', version: 'birth-v1', model: 'prov/text', instructions: 'Main.' });
const linear = defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Main.' });
const error = (code: string, status = 503) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;

function workspace(t: TestContext, authorize: Authorize = () => true, channel: 'linear' | 'chat' = 'linear') {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-list-reuse-'));
  const servers: AgentServer[] = [];
  const sessionId = randomUUID();
  const selected = channel === 'linear' ? linear : chat;
  const open = (protocol: ProviderProtocol = new FakeProtocol()) => {
    const server = createAgentServer({
      dataDir, channels: [selected], registeredTools: [], providers: [PROVIDER], authorize, protocol,
      resolveCredential: () => 'secret',
    }) as AgentServer;
    servers.push(server);
    return server.createSession({ channel: selected.name, sessionId, principal: { ...PRINCIPAL } }) as Session;
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { open, session: open(), server: servers[0] };
}

function accepted(requestId: string) {
  return { requestId, status: 'accepted', content: 'x', acceptedAt: '2026-01-01T00:00:00.000Z' };
}

/** Identical prefix, then `batches` unrelated records. Inputs stay non-terminal so one page shares one prefix. */
function grow(session: Session, inputs: number, batches: number): void {
  for (let index = 0; index < inputs; index += 1) {
    session.journal.append([{ id: `input:n${index}`, value: accepted(`n${index}`) }]);
  }
  const body = 'x'.repeat(128);
  for (let index = 0; index < batches; index += 1) {
    session.journal.append([{ id: `note:${index}`, value: { index, body } }]);
  }
}

function traceOf(session: Session, read: () => void) {
  session.journal.traceReads();
  read();
  const trace = session.journal.takeTracedReads();
  session.journal.stopTrace();
  return trace;
}

function quantile(samples: number[], ratio: number): number {
  const ordered = [...samples].sort((left, right) => left - right);
  const index = Math.min(ordered.length - 1, Math.max(0, Math.ceil(ordered.length * ratio) - 1));
  return ordered[index] ?? 0;
}

function measure(read: () => void, repeats = 21): { median: number; p95: number } {
  const samples: number[] = [];
  for (let index = 0; index < repeats; index += 1) {
    const started = performance.now();
    read();
    samples.push(performance.now() - started);
  }
  return { median: quantile(samples, 0.5), p95: quantile(samples, 0.95) };
}

test('a hot page and the next page do not walk batches, unrelated ids, or the whole admission list', t => {
  const space = workspace(t);
  const session = space.session;
  const inputs = 24;
  const batches = 40;
  grow(session, inputs, batches);
  const cold = traceOf(session, () => { session.listInputs({ limit: 1 }); });
  assert.equal(cold.batches, session.journal.seq, 'cold build walks the prefix once, not once per input');
  assert.equal(cold.births.length, inputs, 'the admission index is built once, apart from the page');
  assert.deepEqual(cold.versions.filter(id => id.startsWith('input:')), ['input:n0']);
  assert.equal(cold.versions.some(id => id.startsWith('note:')), false);
  assert.equal(inputIndexScans(session.journal), 1);

  const first = session.listInputs({ limit: 1 });
  const hot = traceOf(session, () => { session.listInputs({ limit: 1 }); });
  assert.equal(hot.batches, 0);
  assert.equal(hot.clones, 0);
  assert.deepEqual(hot.births, []);
  assert.deepEqual(hot.versions, []);
  assert.equal(inputIndexScans(session.journal), 1);
  const reread = session.listInputs({ limit: 1 });
  reread.items[0].progress.phase = 'mutated';
  assert.equal(session.listInputs({ limit: 1 }).items[0].progress.phase, 'blocked');
  assert.deepEqual(session.listInputs({ limit: 1 }).items[0], first.items[0]);

  const continued = traceOf(session, () => { session.listInputs({ cursor: first.nextCursor!, limit: 1 }); });
  assert.equal(continued.batches, 0, 'the next page reuses the prefix selection');
  assert.deepEqual(continued.births, []);
  assert.deepEqual(continued.versions.filter(id => id.startsWith('input:')), ['input:n1']);
  assert.equal(continued.versions.some(id => id.startsWith('note:') || id.startsWith('input:n0')), false);
  assert.ok(continued.clones < 8, `continuation clones ${continued.clones} must stay on this item, not the prefix`);

  const saved = session.listInputs({ cursor: first.nextCursor!, limit: 1 });
  const scans = inputIndexScans(session.journal);
  for (let index = 0; index < 12; index += 1) session.journal.append([{ id: `extra:${index}`, value: { index } }]);
  session.journal.append([{ id: 'input:tail', value: accepted('tail') }]);
  const oldCursor = traceOf(session, () => { session.listInputs({ cursor: first.nextCursor!, limit: 1 }); });
  assert.equal(oldCursor.batches, 0);
  assert.deepEqual(oldCursor.births, []);
  assert.equal(oldCursor.versions.some(id => id.startsWith('extra:') || id.startsWith('note:') || id.startsWith('input:')), false);
  assert.equal(inputIndexScans(session.journal), scans, 'new unrelated records must not rescan keys');
  assert.deepEqual(session.listInputs({ cursor: first.nextCursor!, limit: 1 }), saved);
  const latest = session.listInputs({ limit: 200 });
  assert.equal(latest.untilCommit, session.journal.seq);
  assert.equal(latest.untilCommit > saved.untilCommit, true);
  assert.equal(latest.items.at(-1)?.requestId, 'tail');
  assert.equal(latest.items.some(item => item.requestId.startsWith('extra:') || item.requestId.startsWith('note:')), false);

  // A later revision of a terminal input stays outside the first-terminal selection.
  session.journal.append([{ id: 'input:done', value: { ...accepted('done'), status: 'completed', output: { n: 1 } } }]);
  session.journal.append([{ id: 'input:done', value: { ...accepted('done'), status: 'completed', output: { n: 2 } } }]);
  const terminal = session.listInputs({ limit: 200 }).items.find(item => item.requestId === 'done');
  assert.deepEqual(terminal?.output, { n: 1 });
  assert.ok(terminal);
  (terminal.output as { n: number }).n = 9;
  assert.deepEqual(session.listInputs({ limit: 200 }).items.find(item => item.requestId === 'done')?.output, { n: 1 });
});

test('hot reads at each journal\'s own end stay flat as batches, inputs, and unrelated ids grow', t => {
  const ends: { label: string; inputs: number; batches: number; coldBatches: number; hot: ReturnType<typeof measure> }[] = [];
  for (const [label, inputs, batches] of [['B', 16, 30], ['2B', 16, 60], ['N', 16, 20], ['2N', 32, 20], ['notes', 16, 20]] as const) {
    const { session } = workspace(t);
    grow(session, inputs, batches);
    if (label === 'notes') {
      for (let index = 0; index < 25; index += 1) session.journal.append([{ id: `other:${index}`, value: { index } }]);
    }
    const cold = traceOf(session, () => { session.listInputs({ limit: 1 }); });
    assert.equal(cold.batches, session.journal.seq);
    assert.equal(cold.births.length, inputs);
    assert.equal(cold.versions.filter(id => id.startsWith('input:')).length, 1);
    const hotTrace = traceOf(session, () => { session.listInputs({ limit: 1 }); });
    assert.equal(hotTrace.batches, 0);
    assert.equal(hotTrace.clones, 0);
    assert.deepEqual(hotTrace.versions, []);
    assert.deepEqual(hotTrace.births, []);
    assert.equal(inputIndexScans(session.journal), 1);
    const hot = measure(() => { session.listInputs({ limit: 1 }); });
    ends.push({ label, inputs, batches, coldBatches: cold.batches, hot });
  }
  const byLabel = Object.fromEntries(ends.map(row => [row.label, row]));
  assert.equal(byLabel['2B'].coldBatches > byLabel.B.coldBatches, true);
  assert.equal(byLabel['2N'].coldBatches > 0 && byLabel.N.coldBatches > 0, true);
  assert.equal(byLabel.notes.hot.median >= 0, true);
  console.log(`LIST_REUSE ${ends.map(row => `${row.label} coldBatches=${row.coldBatches} hotMedian=${row.hot.median.toFixed(3)}ms hotP95=${row.hot.p95.toFixed(3)}ms`).join(' ')}`);
});

test('evicting a bounded cache only recomputes; an old cursor stays on its fixed capture', async t => {
  const { session } = workspace(t);
  grow(session, 40, 0);
  const firstCutoff = session.journal.seq;
  const middle = session.journal.firstCommitSeq('input:n10');
  assert.ok(middle !== undefined && middle < firstCutoff);
  const middleIds = admittedRequestIds(session.journal, middle);
  for (let seq = 1; seq <= session.journal.seq; seq += 1) admittedRequestIds(session.journal, seq);
  assert.equal(inputProjectionRetained(session.journal).lists, INPUT_LIST_CAPACITY);
  assert.deepEqual(admittedRequestIds(session.journal, middle), middleIds);
  assert.deepEqual(admittedRequestIds(session.journal, firstCutoff), admittedRequestIds(session.journal, firstCutoff));

  const saved = session.listInputs({ limit: 1 });
  for (let index = 0; index < INPUT_PROJECTION_BOUND_CAPACITY + 3; index += 1) {
    session.journal.append([{ id: `pad:${index}`, value: { index } }]);
    session.listInputs({ limit: 1 });
    // Each miss still rebuilds synchronously. Yield so concurrent timers still fire.
    await new Promise<void>(resolve => setImmediate(resolve));
  }
  const retained = inputProjectionRetained(session.journal);
  assert.equal(retained.bounds, INPUT_PROJECTION_BOUND_CAPACITY);
  assert.equal(retained.projections, INPUT_PROJECTION_BOUND_CAPACITY);
  assert.ok(retained.snapshots <= INPUT_SNAPSHOT_CAPACITY);
  assert.equal(inputIndexScans(session.journal), 1);
  assert.deepEqual(session.listInputs({ limit: 1 }).items[0].requestId, saved.items[0].requestId);
  const restored = session.listInputs({ cursor: saved.nextCursor! });
  assert.equal(restored.untilCommit, saved.untilCommit);
  assert.deepEqual(restored.items.map(item => item.requestId), admittedRequestIds(session.journal, saved.untilCommit).slice(1));
});

test('a cache hit still applies this call\'s authority and driver, and a bad capture is not stored', async t => {
  let decision: boolean | null = true;
  let hook: (() => void) | undefined;
  const authed = workspace(t, access => {
    if (access.action !== 'read') return true;
    if (hook) { const callback = hook; hook = undefined; callback(); }
    return decision;
  });
  grow(authed.session, 2, 1);
  const page = authed.session.listInputs({ limit: 1 });
  decision = false;
  assert.throws(() => authed.session.listInputs({ limit: 1 }), error('forbidden', 403));
  decision = null;
  assert.throws(() => authed.session.listInputs({ limit: 1 }), error('authorization-unavailable'));
  decision = true;
  assert.deepEqual(authed.session.listInputs({ limit: 1 }).items[0], page.items[0]);
  hook = () => { authed.session.journal.append([{ id: 'input:late', value: accepted('late') }]); };
  assert.deepEqual(authed.session.listInputs({ limit: 1 }), page);
  assert.deepEqual(authed.session.listInputs({ cursor: page.nextCursor! }).items.map(item => item.requestId), ['n1']);
  hook = () => { authed.session.journal.close(); };
  assert.throws(() => authed.session.listInputs({ limit: 1 }), error('session-closed'));

  const broken = workspace(t);
  broken.session.journal.append([{ id: 'input:bad', value: { requestId: 'bad', status: 'nope', content: 'x', acceptedAt: '2026-01-01T00:00:00.000Z' } }]);
  assert.throws(() => broken.session.listInputs(), error('corrupt-session'));
  assert.throws(() => broken.session.listInputs(), error('corrupt-session'));
  assert.equal(inputProjectionRetained(broken.session.journal).projections, 0);

  const pending = new PendingProtocol();
  t.after(() => pending.release());
  const talked = workspace(t, () => true, 'chat');
  assert.equal((await (await talked.session.submit('older', 'go')).wait()).status, 'completed');
  await talked.session.whenIdle();
  await talked.server.close();
  const running = talked.open(pending);
  const submission = await running.submit('live', 'go');
  await pending.started.promise;
  const older = running.listInputs({ limit: 1 });
  assert.equal(older.items[0].requestId, 'older');
  const working = running.listInputs({ cursor: older.nextCursor!, limit: 1 });
  assert.deepEqual([working.items[0].requestId, working.items[0].status], ['live', 'working']);
  await running.cancel();
  await running.whenIdle();
  const blocked = running.listInputs({ cursor: older.nextCursor!, limit: 1 });
  assert.equal(blocked.untilCommit, working.untilCommit);
  assert.deepEqual([blocked.items[0].requestId, blocked.items[0].status, blocked.items[0].progress.phase], ['live', 'blocked', 'blocked']);
  assert.equal(submission.requestId, 'live');
});

test('one upper bound keeps a full page hot and drops projections past its own cap', t => {
  const { session } = workspace(t);
  grow(session, INPUT_PROJECTION_CAPACITY + 5, 0);
  const first = session.listInputs({ limit: 200 });
  const second = session.listInputs({ cursor: first.nextCursor!, limit: 200 });
  const retained = inputProjectionRetained(session.journal);
  assert.equal(retained.bounds, 1);
  assert.equal(retained.projections, INPUT_PROJECTION_CAPACITY);
  const hot = traceOf(session, () => { session.listInputs({ cursor: first.nextCursor!, limit: 200 }); });
  assert.equal(hot.batches, 0);
  assert.equal(hot.clones, 0);
  assert.deepEqual(hot.versions, []);
  assert.deepEqual(session.listInputs({ cursor: first.nextCursor!, limit: 200 }).items.map(item => item.requestId), second.items.map(item => item.requestId));
});

test('an unfiltered prefix shares published values; a branch selection still isolates', async t => {
  const linear = workspace(t);
  grow(linear.session, 3, 2);
  const journal = linear.session.journal;
  let shared = 0;
  let filtered = 0;
  let bare = 0;
  const sharedSnapshot = journal.sharedSnapshot.bind(journal);
  const snapshot = journal.snapshot.bind(journal);
  journal.sharedSnapshot = options => { shared += 1; return sharedSnapshot(options); };
  journal.snapshot = options => {
    if (options?.seqs === undefined) bare += 1;
    else filtered += 1;
    return snapshot(options);
  };
  const page = JSON.stringify(linear.session.listInputs({ limit: 10 }));
  journal.sharedSnapshot = sharedSnapshot;
  journal.snapshot = snapshot;
  assert.ok(shared >= 1);
  assert.equal(filtered, 0);
  assert.equal(bare, 0);
  assert.equal(JSON.stringify(linear.session.listInputs({ limit: 10 })), page);

  const chat = workspace(t, () => true, 'chat');
  assert.equal((await (await chat.session.submit('one', 'go')).wait()).status, 'completed');
  await chat.session.whenIdle();
  shared = 0;
  filtered = 0;
  bare = 0;
  const branched = chat.session.journal;
  const branchShared = branched.sharedSnapshot.bind(branched);
  const branchSnapshot = branched.snapshot.bind(branched);
  branched.sharedSnapshot = options => { shared += 1; return branchShared(options); };
  branched.snapshot = options => {
    if (options?.seqs === undefined) bare += 1;
    else filtered += 1;
    return branchSnapshot(options);
  };
  const chatPage = JSON.stringify(chat.session.listInputs({ limit: 10 }));
  branched.sharedSnapshot = branchShared;
  branched.snapshot = branchSnapshot;
  assert.ok(shared >= 1);
  assert.ok(filtered >= 1);
  assert.equal(bare, 0);
  assert.equal(JSON.stringify(chat.session.listInputs({ limit: 10 })), chatPage);
});

test('clearing the capture and reading again returns the same page bytes', t => {
  const { session } = workspace(t);
  grow(session, 4, 2);
  const page = session.listInputs({ limit: 4 });
  assert.deepEqual(session.listInputs({ limit: 4 }), page);
  clearInputCaptures(session.journal);
  assert.equal(inputProjectionRetained(session.journal).projections, 0);
  assert.deepEqual(session.listInputs({ limit: 4 }), page);
});
