/** Input-birth seq lists keep the two most recently used upper bounds. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineLoopChannel, defineTool } from '../src/index.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import { admittedRequestIds, clearInputCaptures, INPUT_BIRTH_CAPACITY, inputBirthRetained } from '../src/session/inputs.js';
import type { Authorize, Session } from '../src/session/session.js';
import { isJsonObject } from '../src/util/json.js';
import { PendingProtocol, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const PARAMETERS = { type: 'object', properties: { value: { type: 'string' } } };
const root = { model: 'prov/text', instructions: 'Root.', tools: ['work'], end: END };
const INPUTS = 26;
const BOUNDS = 21;

function workspace(t: TestContext, protocol: ProviderProtocol) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-birth-bound-'));
  const servers: AgentServer[] = [];
  const sessionId = randomUUID();
  const channel = defineLoopChannel({
    name: 'loop', version: 'birth-v1', intervalMs: 3_600_000,
    execute: { configurations: { probe: root } }, initial: () => ({}),
    advance: async (_progress, ctx) => { await ctx.investigate('probe', 'probe', 'go'); ctx.finish('done'); },
  });
  const authorize: Authorize = () => true;
  const open = () => {
    const server = createAgentServer({
      dataDir, channels: [channel], registeredTools: [defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, sources: ['original'], execute: args => args })],
      providers: [PROVIDER], authorize, protocol, resolveCredential: () => 'secret',
    }) as AgentServer;
    servers.push(server);
    return server.createSession({ channel: channel.name, sessionId, principal: { ...PRINCIPAL } }) as Session;
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return open();
}

function roundCheckpoint(session: Session, round: number, progress: string): Record<string, unknown> {
  const born = session.journal.versions('workflow')[0]?.value;
  assert.ok(isJsonObject(born));
  return { ...structuredClone(born), round, progress };
}

function admitted(requestId: string, round: number) {
  return {
    requestId, content: 'go', status: 'accepted' as const, acceptedAt: '2026-01-01T00:00:00.000Z',
    scheduledAt: '2026-01-01T00:00:00.000Z', source: 'schedule', round,
  };
}

function admit(session: Session, requestId: string, round: number, progress: string): void {
  session.journal.append([
    { id: `input:${requestId}`, value: admitted(requestId, round) },
    { id: 'workflow', value: roundCheckpoint(session, round, progress) },
  ]);
}

async function parked(t: TestContext): Promise<Session> {
  const pending = new PendingProtocol();
  t.after(() => pending.release());
  const session = workspace(t, pending);
  await session.submit('r1', 'go');
  await pending.started.promise;
  session.journal.append([{ id: 'workflow', value: roundCheckpoint(session, 1, 'round-1') }]);
  return session;
}

function traceOf(session: Session, read: () => void) {
  session.journal.traceReads();
  read();
  const traced = session.journal.takeTracedReads();
  session.journal.stopTrace();
  return traced;
}

test('twenty-one birth bounds keep two lists, and an evicted bound recomputes the same page', async t => {
  const session = await parked(t);
  for (let index = 0; index < INPUTS - 1; index += 1) admit(session, `n${index}`, index + 2, `round-${index + 2}`);
  assert.equal(admittedRequestIds(session.journal, session.journal.seq).length, INPUTS);

  const pages: { seq: number; cursor: string; head: string; tail: string }[] = [];
  for (let index = 0; index < BOUNDS; index += 1) {
    session.journal.append([{ id: `note:${index}`, value: { n: index } }]);
    const head = session.listInputs({ limit: 1 });
    assert.equal(head.untilCommit, session.journal.seq);
    assert.ok(head.nextCursor);
    const tail = JSON.stringify(session.listInputs({ cursor: head.nextCursor, limit: 200 }));
    pages.push({ seq: head.untilCommit, cursor: head.nextCursor, head: JSON.stringify(head), tail });
  }
  const retained = inputBirthRetained(session.journal);
  assert.equal(
    retained.bounds, INPUT_BIRTH_CAPACITY,
    `retained ${retained.bounds} bounds / ${retained.scalars} scalars uppers=${retained.uppers.join(',')}`,
  );
  assert.equal(retained.scalars, INPUT_BIRTH_CAPACITY * INPUTS, `scalars ${retained.scalars}`);
  assert.deepEqual(retained.uppers, pages.slice(-INPUT_BIRTH_CAPACITY).map(page => page.seq));

  const previous = pages[BOUNDS - 2];
  clearInputCaptures(session.journal);
  const cached = traceOf(session, () => {
    assert.equal(JSON.stringify(session.listInputs({ cursor: previous.cursor, limit: 200 })), previous.tail);
  });
  assert.equal(cached.births.length, 0, `cached births ${cached.births.length} batches ${cached.batches} ids ${cached.ids}`);

  // The hit above promoted `previous`. Touch the current page, then one new
  // bound, so `previous` is the least recently used and gets dropped.
  clearInputCaptures(session.journal);
  assert.equal(JSON.stringify(session.listInputs({ limit: 1 })), pages[BOUNDS - 1].head);
  session.journal.append([{ id: 'note:extra', value: { n: 'extra' } }]);
  session.listInputs({ limit: 1 });
  assert.equal(inputBirthRetained(session.journal).uppers.includes(previous.seq), false);

  clearInputCaptures(session.journal);
  const recomputed = traceOf(session, () => {
    assert.equal(JSON.stringify(session.listInputs({ cursor: previous.cursor, limit: 200 })), previous.tail);
  });
  assert.equal(recomputed.births.length, INPUTS, `recomputed births ${recomputed.births.length}`);
  assert.equal(recomputed.batches, cached.batches, `batches cached ${cached.batches} recomputed ${recomputed.batches}`);
  assert.equal(recomputed.ids, cached.ids + INPUTS, `ids cached ${cached.ids} recomputed ${recomputed.ids}`);
  assert.equal(recomputed.slots, cached.slots + INPUTS, `slots cached ${cached.slots} recomputed ${recomputed.slots}`);

  for (const page of pages) {
    assert.equal(JSON.stringify(session.listInputs({ cursor: page.cursor, limit: 200 })), page.tail);
  }
});

test('rereading the previous cursor promotes it, so the next new bound evicts the other one', async t => {
  const session = await parked(t);
  admit(session, 'n0', 2, 'round-2');
  admittedRequestIds(session.journal, session.journal.seq);

  const steps: { label: string; seq: number; births: number; batches: number; ids: number; slots: number; uppers: readonly number[]; head: string; tail: string; cursor: string | null }[] = [];
  const readAt = (label: string, cursor?: string) => {
    clearInputCaptures(session.journal);
    let head = '';
    let tail = '';
    let saved: string | null = null;
    const traced = traceOf(session, () => {
      if (cursor === undefined) {
        const page = session.listInputs({ limit: 1 });
        head = JSON.stringify(page);
        saved = page.nextCursor;
        assert.ok(page.nextCursor);
        tail = JSON.stringify(session.listInputs({ cursor: page.nextCursor, limit: 200 }));
      } else {
        tail = JSON.stringify(session.listInputs({ cursor, limit: 200 }));
      }
    });
    const retained = inputBirthRetained(session.journal);
    const step = {
      label, seq: session.journal.seq, births: traced.births.length, batches: traced.batches,
      ids: traced.ids, slots: traced.slots, uppers: retained.uppers, head, tail, cursor: saved,
    };
    steps.push(step);
    return step;
  };

  session.journal.append([{ id: 'note:stale', value: { n: 'stale' } }]);
  const stale = readAt('stale');
  session.journal.append([{ id: 'note:cursor', value: { n: 'cursor' } }]);
  const cursor = readAt('previous-cursor-bound');
  session.journal.append([{ id: 'note:fresh', value: { n: 'fresh' } }]);
  const fresh = readAt('new-bound');
  const current = readAt('reread-current');
  const promoted = readAt('previous-cursor', cursor.cursor!);
  session.journal.append([{ id: 'note:third', value: { n: 'third' } }]);
  const third = readAt('third-bound');
  const cursorHit = readAt('previous-cursor-after-third', cursor.cursor!);
  const evicted = readAt('evicted-current', fresh.cursor!);

  assert.equal(stale.births, 2, `stale was a miss, births ${stale.births}`);
  assert.equal(cursor.births, 2, `cursor was a miss, births ${cursor.births}`);
  assert.deepEqual(fresh.uppers, [cursor.seq, fresh.seq], `new bound evicted stale, left ${fresh.uppers.join(',')}`);
  assert.equal(fresh.births, 2, `new bound was a miss, births ${fresh.births}`);
  assert.equal(current.births, 0, `rereading the current bound recomputed, births ${current.births}`);
  assert.equal(current.head, fresh.head);
  assert.equal(promoted.births, 0, `previous cursor recomputed, births ${promoted.births} batches ${promoted.batches}`);
  assert.equal(promoted.tail, cursor.tail);
  assert.deepEqual(promoted.uppers, [fresh.seq, cursor.seq], `promotion order ${promoted.uppers.join(',')}`);
  assert.equal(third.births, 2, `third bound was a hit, births ${third.births}`);
  assert.deepEqual(third.uppers, [cursor.seq, third.seq], `least recently used was not evicted, left ${third.uppers.join(',')}`);
  assert.equal(cursorHit.births, 0, `promoted cursor was evicted, births ${cursorHit.births}`);
  assert.equal(cursorHit.tail, cursor.tail);
  assert.equal(evicted.births, 2, `evicted bound did not recompute, births ${evicted.births} batches ${evicted.batches} ids ${evicted.ids}`);
  assert.equal(evicted.tail, fresh.tail);
  assert.equal(evicted.births, cursorHit.births + 2, `cursorHit births ${cursorHit.births} batches ${cursorHit.batches} ids ${cursorHit.ids}; evicted births ${evicted.births} batches ${evicted.batches} ids ${evicted.ids} slots ${evicted.slots}`);
  assert.deepEqual(steps.map(step => ({ label: step.label, hit: step.births === 0, uppers: [...step.uppers] })), [
    { label: 'stale', hit: false, uppers: [stale.seq] },
    { label: 'previous-cursor-bound', hit: false, uppers: [stale.seq, cursor.seq] },
    { label: 'new-bound', hit: false, uppers: [cursor.seq, fresh.seq] },
    { label: 'reread-current', hit: true, uppers: [cursor.seq, fresh.seq] },
    { label: 'previous-cursor', hit: true, uppers: [fresh.seq, cursor.seq] },
    { label: 'third-bound', hit: false, uppers: [cursor.seq, third.seq] },
    { label: 'previous-cursor-after-third', hit: true, uppers: [third.seq, cursor.seq] },
    { label: 'evicted-current', hit: false, uppers: [cursor.seq, fresh.seq] },
  ]);
});
