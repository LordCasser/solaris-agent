/** Loop listInputs materializes one fact-path snapshot per input, not per investigation root. */
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineLoopChannel, defineTool, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import { selectFactCalls } from '../src/core/surface/factScope.js';
import type { ScopedFactCall } from '../src/core/surface/factScope.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { captureFactScope, captureInvestigation, materializeRequestPath } from '../src/session/facts.js';
import type { Origin, SharedFactPath } from '../src/session/facts.js';
import { clearInputCaptures, fixedPrefix } from '../src/session/inputs.js';
import type { Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import { isJsonObject } from '../src/util/json.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { PendingProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const ROUNDS = 26;
const START = '2026-01-01T10:00:00.000Z';
const HOUR_MS = 3_600_000;
const PAYLOAD = 'x'.repeat(7000);
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const forbidden = (error: unknown): boolean => error instanceof ServiceError && error.code === 'investigation-forbidden' && error.status === 403;
const corrupt = (error: unknown): boolean => error instanceof ServiceError && error.code === 'corrupt-session' && error.status === 503;

class FakeTimer implements Timer {
  cancelled = false;
  constructor(readonly at: string, readonly callback: () => void) {}
  cancel(): void { this.cancelled = true; }
}

class FakeClock implements Clock {
  readonly armed: FakeTimer[] = [];
  private current = Date.parse(START);
  now(): string { return new Date(this.current).toISOString(); }
  callLater(milliseconds: number, callback: () => void): Timer {
    const timer = new FakeTimer(new Date(this.current + milliseconds).toISOString(), callback);
    this.armed.push(timer);
    return timer;
  }
  at(instant: string): void { this.current = Date.parse(instant); }
  fireDue(): number {
    const due = this.armed.filter(timer => !timer.cancelled && Date.parse(timer.at) <= this.current);
    for (const timer of due) this.armed.splice(this.armed.indexOf(timer), 1);
    for (const timer of due) timer.callback();
    return due.length;
  }
}

type ReadCost = { maps: number; batches: number; clones: number; ms: number };

function quantile(samples: number[], ratio: number): number {
  const ordered = [...samples].sort((left, right) => left - right);
  const index = Math.min(ordered.length - 1, Math.max(0, Math.ceil(ordered.length * ratio) - 1));
  return ordered[index] ?? 0;
}

/** Count journal snapshot maps, batch walks and record clones around one read. */
function measure(session: Session, read: () => void): ReadCost {
  const journal = session.journal;
  const original = journal.snapshot.bind(journal);
  let maps = 0;
  journal.snapshot = options => {
    maps += 1;
    return original(options);
  };
  journal.traceReads();
  const started = performance.now();
  try {
    read();
  } finally {
    journal.snapshot = original;
  }
  const ms = performance.now() - started;
  const trace = journal.takeTracedReads();
  journal.stopTrace();
  return { maps, batches: trace.batches, clones: trace.clones, ms };
}

function digestProducers(session: Session, physical: ReadonlyMap<string, unknown>, requestId: string, refs: readonly string[], shared?: SharedFactPath): string {
  const producers = new Map<string, unknown>();
  const seq = session.journal.seq;
  for (const investigationRef of refs) {
    let origin: Origin;
    try {
      origin = shared === undefined
        ? captureFactScope(session, physical, seq, { requestId, investigationRef })
        : captureInvestigation(session, physical, seq, { requestId, investigationRef }, shared);
    } catch (error) {
      if (!forbidden(error)) throw error;
      continue;
    }
    for (const entry of selectFactCalls(origin.snapshot.records, origin.scope)) {
      producers.set(entry.call.callRef, canon(origin, entry));
    }
  }
  return createHash('sha256').update(JSON.stringify([...producers.values()])).digest('hex');
}

function canon(origin: Origin, entry: ScopedFactCall): unknown {
  return {
    scope: origin.scope,
    branchId: origin.snapshot.branchId,
    head: origin.snapshot.head,
    untilCommit: origin.snapshot.untilCommit,
    seqs: origin.snapshot.seqs === null ? null : [...origin.snapshot.seqs],
    conversationId: entry.conversationId,
    call: entry.call,
    records: [...origin.snapshot.records],
  };
}

function workspace(t: TestContext, protocol: ProviderProtocol) {
  const clock = new FakeClock();
  const previous = useClock(clock);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-fact-path-'));
  const servers: AgentServer[] = [];
  const sessionId = randomUUID();
  const channel = defineLoopChannel({
    name: 'tick', version: '1', intervalMs: HOUR_MS,
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', tools: ['work'], end: END } } },
    initial: () => ({}),
    advance: async (_progress, ctx: WorkflowContext) => { ctx.finish(await ctx.investigate('probe', 'probe', 'go')); },
  });
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER],
    registeredTools: [defineTool({ name: 'work', description: 'Work.', parameters: { type: 'object', properties: { value: { type: 'string' } }, required: ['value'] }, execute: args => args })],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'tick', sessionId, principal: PRINCIPAL }) as Session;
  t.after(async () => {
    useClock(previous);
    for (const open of servers) await open.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { session, clock };
}

async function fireDue(session: Session, clock: FakeClock): Promise<Submission[]> {
  const known = new Set(session.submissions.keys());
  clock.fireDue();
  await new Promise(resolve => setImmediate(resolve));
  return [...session.submissions].filter(([id]) => !known.has(id)).map(([, submission]) => submission);
}

function publishedBatches(session: Session): { id: string; value: unknown }[][] {
  return (session.journal as unknown as { batches: { id: string; value: unknown }[][] }).batches;
}

/** Freeze every published value. A later write to a message field throws. */
function freezePublished(batches: readonly { value: unknown }[][]): void {
  const seen = new Set<object>();
  const freeze = (value: unknown): void => {
    if (value === null || typeof value !== 'object' || seen.has(value)) return;
    seen.add(value);
    for (const child of Object.values(value as Record<string, unknown>)) freeze(child);
    Object.freeze(value);
  };
  for (const batch of batches) for (const change of batch) freeze(change.value);
}

test('listInputs does not write the published values a shared prefix aliases', async t => {
  const steps = [
    { toolCalls: [{ id: 'w1', name: 'work', arguments: JSON.stringify({ value: PAYLOAD }) }] },
    { toolCalls: [{ id: 'e1', name: 'end', arguments: '{"answer":"ok"}' }] },
  ];
  const { session } = workspace(t, new ScriptedProtocol(steps));
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  await session.whenIdle();
  const page = JSON.stringify(session.listInputs({ limit: 200 }));
  const batches = publishedBatches(session);
  const latest = new Map<string, unknown>();
  for (const batch of batches) for (const change of batch) latest.set(change.id, change.value);
  const shared = session.journal.sharedSnapshot();
  assert.equal(shared.size, latest.size);
  for (const [id, value] of latest) assert.equal(Object.is(shared.get(id), value), true);
  const message = [...latest].find(([id]) => id.startsWith('message:'));
  assert.ok(message);
  const before = JSON.stringify(message[1]);
  // The parsed message is the batch value. Assigning message.content here, or
  // from any listInputs path, throws and fails this test.
  freezePublished(batches);
  clearInputCaptures(session.journal);
  assert.equal(JSON.stringify(session.listInputs({ limit: 200 })), page);
  assert.equal(JSON.stringify(message[1]), before);
});

test('a 26-round loop cold list materializes one fact path per input, not per root', async t => {
  const steps = [];
  for (let round = 1; round <= ROUNDS; round += 1) {
    steps.push({ toolCalls: [{ id: `w${round}`, name: 'work', arguments: JSON.stringify({ value: PAYLOAD }) }] });
    steps.push({ toolCalls: [{ id: `e${round}`, name: 'end', arguments: '{"answer":"ok"}' }] });
  }
  const { session, clock } = workspace(t, new ScriptedProtocol(steps));
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  for (let round = 2; round <= ROUNDS; round += 1) {
    clock.at(new Date(Date.parse(START) + (round - 1) * HOUR_MS).toISOString());
    const admitted = await fireDue(session, clock);
    assert.equal(admitted.length, 1);
    assert.equal((await admitted[0].wait()).status, 'completed');
  }
  await session.whenIdle();
  const roots = [...session.journal.records.keys()].filter(id => {
    const root = session.journal.records.get(id);
    return id.startsWith('conversation:investigation:') && isJsonObject(root) && root.parent == null;
  });
  assert.equal(roots.length, ROUNDS);
  assert.ok(statSync(session.journal.path).size > ROUNDS * PAYLOAD.length);

  const colds: ReadCost[] = [];
  for (let sample = 0; sample < 7; sample += 1) {
    if (sample > 0) clearInputCaptures(session.journal);
    colds.push(measure(session, () => { session.listInputs({ limit: 200 }); }));
  }
  const cold = colds[0];
  const median = quantile(colds.map(sample => sample.ms), 0.5);
  console.log(`FACT_PATH_COLD seq=${session.journal.seq} bytes=${statSync(session.journal.path).size} roots=${roots.length} coldMaps=${cold.maps} coldBatches=${cold.batches} coldClones=${cold.clones} coldMs=${cold.ms.toFixed(1)} median=${median.toFixed(1)} samples=${colds.map(sample => sample.ms.toFixed(1)).join(',')}`);
  const page = session.listInputs({ limit: 200 });
  assert.equal(page.items.length, ROUNDS);
  assert.deepEqual(page.items.map(item => item.status), Array(ROUNDS).fill('completed'));
  assert.deepEqual(page.items.map(item => item.output), Array(ROUNDS).fill({ answer: 'ok' }));
  const hot = measure(session, () => { session.listInputs({ limit: 200 }); });

  const physical = fixedPrefix(session.journal, session.journal.seq);
  const requestId = page.items[page.items.length - 1].requestId;
  const refs = [...physical.keys()].filter(id => {
    const root = physical.get(id);
    return id.startsWith('conversation:investigation:') && isJsonObject(root) && root.parent == null;
  });
  const shared = materializeRequestPath(session, physical, session.journal.seq, requestId);
  const perRoot = digestProducers(session, physical, requestId, refs);
  const reused = digestProducers(session, physical, requestId, refs, shared);
  assert.equal(reused, perRoot);

  const foreign = refs.find(id => id !== `conversation:investigation:r${ROUNDS}:probe`);
  assert.ok(foreign);
  assert.throws(() => captureInvestigation(session, physical, session.journal.seq, { requestId, investigationRef: foreign }, shared), forbidden);
  assert.throws(() => captureFactScope(session, physical, session.journal.seq, { requestId, investigationRef: foreign }), forbidden);

  session.journal.append([{ id: 'note:unrelated', value: { n: 1 } }]);
  const again = measure(session, () => { session.listInputs({ limit: 200 }); });
  const prefixSeq = session.journal.seq - 1;
  const rootVisits = (ROUNDS * (ROUNDS + 1)) / 2;
  console.log(`FACT_PATH seq=${session.journal.seq} bytes=${statSync(session.journal.path).size} roots=${roots.length} visits>=${rootVisits} coldMaps=${cold.maps} coldBatches=${cold.batches} coldClones=${cold.clones} coldMs=${cold.ms.toFixed(1)} median=${median.toFixed(1)} hotMaps=${hot.maps} hotBatches=${hot.batches} hotClones=${hot.clones} hotMs=${hot.ms.toFixed(3)} againMaps=${again.maps} againBatches=${again.batches} againClones=${again.clones} againMs=${again.ms.toFixed(1)}`);
  // Fact paths still isolate one snapshot per input. Unfiltered prefixes go
  // through sharedSnapshot, so they are absent from `maps` and clone nothing.
  // The first read walks the current prefix; clearing the session LRU leaves
  // the journal base, and the same upper walks that many fewer batches.
  assert.equal(cold.maps, ROUNDS);
  assert.equal(cold.batches, 8476);
  assert.equal(cold.clones, 6124);
  for (const sample of colds.slice(1)) {
    assert.equal(sample.maps, ROUNDS);
    assert.equal(sample.batches, cold.batches - prefixSeq);
    assert.equal(sample.clones, cold.clones);
  }
  assert.ok(cold.maps * 3 < rootVisits);
  assert.ok(median < 1500, `cold median ${median.toFixed(1)}ms`);
  assert.equal(hot.maps, 0);
  assert.equal(hot.batches, 0);
  assert.equal(hot.clones, 0);
  assert.ok(hot.ms < 1, `hot read took ${hot.ms.toFixed(3)}ms`);
  // The new batch extends the retained prefix by one walk. It does not clone
  // that prefix or rebuild a snapshot per root.
  assert.equal(again.maps, ROUNDS);
  assert.equal(again.batches, cold.batches + 1);
  assert.equal(again.clones, cold.clones);
  assert.ok(again.ms < 1500, `reread after an unrelated record took ${again.ms.toFixed(1)}ms`);
});

test('a root the request does not own stays investigation-forbidden, and a broken root stays corrupt-session', async t => {
  const pending = new PendingProtocol();
  t.after(() => pending.release());
  const { session } = workspace(t, pending);
  const submission = await session.submit('r1', 'go');
  await pending.started.promise;
  const physical = fixedPrefix(session.journal, session.journal.seq);
  const shared = materializeRequestPath(session, physical, session.journal.seq, 'r1');
  const refs = [...physical.keys()].filter(id => id.startsWith('conversation:investigation:') && isJsonObject(physical.get(id)) && (physical.get(id) as { parent?: unknown }).parent == null);
  assert.ok(refs.length >= 1);
  const owned = captureInvestigation(session, physical, session.journal.seq, { requestId: 'r1', investigationRef: refs[0] }, shared);
  assert.equal(owned.scope.requestId, 'r1');
  const workflow = session.journal.records.get('workflow');
  assert.ok(isJsonObject(workflow));
  session.journal.append([{ id: 'workflow', value: { ...structuredClone(workflow), progress: 'marked' } }]);
  session.journal.append([{ id: 'conversation:investigation:r9:bad', value: { key: 'other', parent: null } }]);
  assert.throws(() => session.findInput('r1'), corrupt);
  assert.throws(() => session.findInput('r1'), corrupt);
  const brokenPhysical = fixedPrefix(session.journal, session.journal.seq);
  const brokenPath = materializeRequestPath(session, brokenPhysical, session.journal.seq, 'r1');
  assert.throws(() => captureInvestigation(session, brokenPhysical, session.journal.seq, { requestId: 'r1', investigationRef: 'conversation:investigation:r9:bad' }, brokenPath), corrupt);
  assert.equal(submission.requestId, 'r1');
});
