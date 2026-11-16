/** Location-cache audit: captured maps are frozen, and the cold messages() page stays linear.

    The first test pins the audited invariant on the production path: the only
    map the journal rewrites in place is `journal.records` (excluded by
    identity in `mapKey`), every captured map is built once and never written
    again, and each new commit hands out a new bound map — so the
    "same-size rewrite keeps the cache name" hazard has no caller. The second
    measures one cold `messages({limit: 50})` page at B and 2×B journal
    lengths; the wall-clock caps are loose regression guards, not acceptance
    gates, and the scaling ratio is reported, not asserted. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { clearHistoryLocations, takeHistoryLocationWork } from '../src/session/factRead.js';
import { fixedPrefix } from '../src/session/inputs.js';
import type { Session } from '../src/session/session.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { FakeProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const AT = '2026-01-01T00:00:00.000Z';
const BODY = 88;
const work: ToolDefinition = defineTool({
  name: 'work', description: 'Work.', parameters: { type: 'object', properties: { value: { type: 'string' } }, required: ['value'] },
  sources: ['docs'], execute: args => args,
});
const channel = defineInteractiveChannel({ name: 'chat', version: 'locate-cache-v1', model: 'prov/text', instructions: 'Main.', tools: ['work'] });

/** One volume: each open owns the lock; a cold open replays the same journal. */
class Space {
  readonly dataDir = mkdtempSync(join(tmpdir(), 'solaris-fact-location-'));
  readonly sessionId = randomUUID();
  private server: AgentServer | null = null;

  constructor(t: TestContext) {
    t.after(async () => { await this.close(); rmSync(this.dataDir, { recursive: true, force: true }); });
  }

  /** The volume allows one owner at a time, so the previous server closes first. */
  async open(protocol: FakeProtocol | ScriptedProtocol = new FakeProtocol()): Promise<Session> {
    await this.close();
    const server = createAgentServer({
      dataDir: this.dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [work],
      authorize: () => true, resolveCredential: () => 'secret', protocol,
    }) as AgentServer;
    this.server = server;
    return server.createSession({ channel: channel.name, sessionId: this.sessionId, principal: { ...PRINCIPAL } }) as Session;
  }

  async close(): Promise<void> {
    const server = this.server;
    this.server = null;
    if (server !== null) await server.close();
  }
}

/** One completed turn that declares a tool call, so deliveries carry producers. */
async function complete(session: Session, id: string): Promise<void> {
  assert.equal((await (await session.submit(id, `say ${id}`)).wait()).status, 'completed');
}

/** Next free main-history index; synthetic growth must stay dense from 0. */
function nextIndex(session: Session): number {
  let next = 0;
  for (const key of session.journal.records.keys()) {
    const found = /^message:(\d+)$/.exec(key);
    if (found !== null) next = Math.max(next, Number(found[1]) + 1);
  }
  return next;
}

/** Grow by exactly `target - seq` decorated business batches, alternating messages and pads.

    `appendBusiness` is the session's own decorated commit path: each batch
    carries its timeline node, so the branch's ancestor set covers the growth
    and the history page sees every synthetic message. */
function growTo(session: Session, target: number): void {
  let index = nextIndex(session);
  for (let step = 0; session.journal.seq < target; step += 1) {
    if ((step & 1) === 0) {
      session.appendBusiness([{ id: `message:${index}`, value: {
        index, role: index % 2 === 0 ? 'user' : 'assistant',
        content: `m${index}:${'x'.repeat(BODY)}`, createdAt: AT,
      } }]);
      index += 1;
    } else {
      session.appendBusiness([{ id: `note:${session.journal.seq}`, value: { at: session.journal.seq, body: 'n'.repeat(BODY) } }]);
    }
  }
}

function quantile(samples: number[], ratio: number): number {
  const ordered = [...samples].sort((left, right) => left - right);
  const index = Math.min(ordered.length - 1, Math.max(0, Math.ceil(ordered.length * ratio) - 1));
  return ordered[index] ?? 0;
}

test('a reused bound map stays correct across reads: growth swaps the map, it never rewrites one', async t => {
  const space = new Space(t);
  const session = await space.open(new ScriptedProtocol([
    { toolCalls: [{ id: 'w1', name: 'work', arguments: JSON.stringify({ value: 'one' }) }] }, { text: 'done' },
    { toolCalls: [{ id: 'w2', name: 'work', arguments: JSON.stringify({ value: 'two' }) }] }, { text: 'done' },
  ]));
  await complete(session, 'r1');
  await complete(session, 'r2');
  await session.whenIdle();
  const bound = session.journal.seq;

  // The audited sharing itself: one bound, one records map object, reused by
  // every read at that bound and named by mapKey as identity plus size.
  const captured = fixedPrefix(session.journal, bound);
  assert.equal(Object.is(captured, fixedPrefix(session.journal, bound)), true);

  clearHistoryLocations(session.journal);
  takeHistoryLocationWork(session.journal);
  const first = session.listInputs({ limit: 1 });
  const located = takeHistoryLocationWork(session.journal);
  assert.ok(located.misses >= 1, 'the first delivery locates the main conversation');
  const full = session.listInputs({ limit: 5 });
  const hot = takeHistoryLocationWork(session.journal);
  assert.ok(hot.hits >= 1, 'an unchanged bound is served from the location cache');
  assert.deepEqual(full.items.map(item => item.requestId), ['r1', 'r2']);

  // Growth commits new facts through the session's own decorated path: the
  // live map is rewritten in place, but the reader at the new bound receives
  // a new map object and the captured map at the old bound keeps exactly the
  // rows it had — no rewrite, no size change.
  const grownIndex = nextIndex(session);
  session.appendBusiness([{ id: `message:${grownIndex}`, value: {
    index: grownIndex, role: 'user', content: `grown:${'x'.repeat(BODY)}`, createdAt: AT,
  } }]);
  const grown = fixedPrefix(session.journal, session.journal.seq);
  assert.equal(Object.is(grown, captured), false, 'a new bound is a new map object');
  assert.equal(captured.has(`message:${grownIndex}`), false, 'the captured map keeps its own rows');
  assert.equal(grown.has(`message:${grownIndex}`), true);

  // A cursor still bound to the old upper reuses the old capture; its delivery
  // re-locates against the new bound's map (a miss, not a stale hit) and the
  // delivered rows are exactly the ones fixed at that bound.
  takeHistoryLocationWork(session.journal);
  const old = session.listInputs({ cursor: first.nextCursor!, limit: 1 });
  const relocated = takeHistoryLocationWork(session.journal);
  assert.ok(relocated.misses >= 1, 'the delivery physical is the new bound map, so it re-locates');
  assert.deepEqual(old.items[0], full.items[1]);
  assert.deepEqual(session.listInputs({ limit: 5 }).items.map(item => item.requestId), ['r1', 'r2']);
});

test('one cold messages page stays flat as the journal doubles (B vs 2B)', async t => {
  const space = new Space(t);
  const build = await space.open();
  await complete(build, 'r1');
  await build.whenIdle();
  growTo(build, 1351);
  assert.equal(build.journal.seq, 1351);
  await space.close();

  // The doubled journal extends the same volume, so its first B batches are
  // byte-identical to the base and only the length differs.
  const rows: { label: string; seq: number; pageMedian: number }[] = [];
  for (const [label, target] of [['B', 1351], ['2B', 2702]] as const) {
    if (target !== 1351) {
      const extending = await space.open();
      growTo(extending, target);
      assert.equal(extending.journal.seq, target);
      await space.close();
    }

    const pages: number[] = [];
    const opens: number[] = [];
    for (let sample = 0; sample < 7; sample += 1) {
      const openedAt = performance.now();
      const session = await space.open();
      opens.push(performance.now() - openedAt);
      const started = performance.now();
      const page = session.messages({ limit: 50 });
      pages.push(performance.now() - started);
      assert.equal(page.messages.length, 50);
      assert.equal(page.messages[0].index, 1, 'the private prefix stays off the public page');
      assert.ok(page.nextCursor !== null, 'a doubled history still pages');
      assert.equal(page.untilCommit, session.journal.seq);
      await space.close();
    }

    // One instrumented cold read: the share of the page spent inside
    // journal.snapshot — the captureHistory selection clone on this branched
    // journal — plus the batches and clones that walk touches.
    const session = await space.open();
    const journal = session.journal;
    const snapshot = journal.snapshot.bind(journal);
    let snapshotMs = 0;
    journal.snapshot = options => {
      const started = performance.now();
      const result = snapshot(options);
      snapshotMs += performance.now() - started;
      return result;
    };
    journal.traceReads();
    const started = performance.now();
    assert.equal(session.messages({ limit: 50 }).messages.length, 50);
    const pageMs = performance.now() - started;
    const trace = journal.takeTracedReads();
    journal.stopTrace();
    journal.snapshot = snapshot;
    assert.equal(trace.batches, journal.seq, 'the single selection walks each batch once');
    assert.equal(trace.clones, journal.records.size, 'the selection clones each record once');
    rows.push({ label, seq: journal.seq, pageMedian: quantile(pages, 0.5) });
    console.log(`FACT_LOCATION_N2 ${label} seq=${journal.seq} bytes=${statSync(journal.path).size} messages=${nextIndex(session)} openMedian=${quantile(opens, 0.5).toFixed(1)}ms pageMedian=${quantile(pages, 0.5).toFixed(2)}ms snapshotMs=${snapshotMs.toFixed(2)} snapshotShare=${(100 * snapshotMs / pageMs).toFixed(0)}% batches=${trace.batches} clones=${trace.clones}`);
    await space.close();
  }
  const [base, doubled] = rows;
  console.log(`FACT_LOCATION_N2 ratio 2B/B=${(doubled.pageMedian / base.pageMedian).toFixed(2)} (linear ≈ 2; report-only)`);
  // Loose regression guards only: a single cold page must stay well inside
  // these caps; the ratio itself is reported, not asserted.
  assert.ok(base.pageMedian < 250, `B page median ${base.pageMedian.toFixed(2)}ms`);
  assert.ok(doubled.pageMedian < 250, `2B page median ${doubled.pageMedian.toFixed(2)}ms`);
  assert.equal(doubled.seq, 2 * base.seq);
});
