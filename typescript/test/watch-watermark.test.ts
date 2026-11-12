/** F11 watch bounds: an ended observation names the commit it actually delivered.

    `slow-observer` and `observation-failed` are the observation's own endings,
    so both carry `details:{constraint:"observation", lastCommitSeq}`. The
    watermark advances only when the advancer hands an item over — a queued
    notice that was never delivered is not a boundary — and an observation that
    never delivered one reports the registration snapshot's commit. Every case
    drives the real public Session handle over a real server: the 32-notice
    budget, the projection failure of a host callback, an ordinary watch and
    the unchanged close reason.
*/
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, ServiceError } from '../src/index.js';
import type { WatchEvent } from '../src/index.js';
import type { Authorize, Session } from '../src/session/session.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const chat = () => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.' });

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('watch watermark test exceeded 3s')), 3000);
    })]);
  } finally { clearTimeout(timer); }
}

/** One observation ending: the code, the status and exactly these details. */
function ending(code: string, lastCommitSeq: number) {
  return (error: unknown): boolean => {
    assert.ok(error instanceof ServiceError);
    assert.deepEqual([error.code, error.status, error.details],
      [code, 503, { constraint: 'observation', lastCommitSeq }]);
    return true;
  };
}

/** One real server and session; `authorize` sees every host decision. */
function space(t: TestContext, authorize: Authorize = () => true): Session {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-watch-watermark-'));
  const server = createAgentServer({
    dataDir,
    channels: [chat()],
    providers: [PROVIDER],
    authorize,
    resolveCredential: () => 'secret',
    protocol: new FakeProtocol(),
  }) as AgentServer;
  t.after(async () => {
    await bounded(server.close());
    rmSync(dataDir, { recursive: true, force: true });
  });
  return server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: { ...PRINCIPAL } });
}

/** Read one delivered item; the caller knows what it owes. */
async function next(watch: AsyncIterableIterator<WatchEvent>): Promise<WatchEvent> {
  return (await bounded(watch.next())).value as WatchEvent;
}

test('the 33rd queued notice reports the last delivered commit', async t => {
  const session = space(t);
  const watch = session.watch();
  const initial = await next(watch);
  assert.equal(initial.type, 'snapshot');
  // The initial item was handed over: it is the boundary this observation has.
  const delivered = initial.commitSeq;
  for (let index = 0; index < 32; index += 1) session.commitBatch([{ id: `probe:${String(index)}`, value: { at: index } }]);
  assert.equal(session.watchers.size, 1);
  session.commitBatch([{ id: 'probe:overflow', value: { at: 'last' } }]);
  // The writer is not on the observation's path: every commit still succeeded.
  assert.equal(session.journal.seq, delivered + 33);
  assert.equal(session.watchers.size, 0);
  await assert.rejects(bounded(watch.next()), ending('slow-observer', delivered));
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
});

test('an observation that never delivered reports the registration commit', async t => {
  const session = space(t);
  // The initial notice is the registration snapshot: nothing was handed over.
  const registered = session.journal.seq;
  const watch = session.watch();
  for (let index = 0; index < 31; index += 1) session.commitBatch([{ id: `probe:${String(index)}`, value: { at: index } }]);
  assert.equal(session.watchers.size, 1);
  session.commitBatch([{ id: 'probe:overflow', value: { at: 'last' } }]);
  assert.equal(session.journal.seq, registered + 32);
  await assert.rejects(bounded(watch.next()), ending('slow-observer', registered));
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
  assert.equal(session.watchers.size, 0);
});

test('a projection failure carries the delivered boundary, never a queued one', async t => {
  let failing = false;
  const session = space(t, () => {
    if (failing) throw new Error('host blew up');
    return true;
  });
  const watch = session.watch();
  const initial = await next(watch);
  assert.equal(initial.type, 'snapshot');
  const delivered = initial.commitSeq;
  // A queued notice advances nothing until the advancer hands it over.
  session.commitBatch([{ id: 'probe:queued', value: { at: 1 } }]);
  failing = true;
  await assert.rejects(bounded(watch.next()), ending('observation-failed', delivered));
  assert.equal(session.watchers.size, 0);
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });

  // A failure before the first delivery reports the opening snapshot instead.
  const fresh = space(t, (access) => {
    if (access.action === 'read') throw new Error('host blew up early');
    return true;
  });
  const opening = fresh.journal.seq;
  const other = fresh.watch();
  await assert.rejects(bounded(other.next()), ending('observation-failed', opening));
  assert.equal(fresh.watchers.size, 0);
  assert.deepEqual(await bounded(other.next()), { done: true, value: undefined });
});

test('a delivered activity item advances the watermark', async t => {
  const session = space(t);
  const watch = session.watch();
  const initial = await next(watch);
  session.commitBatch([{ id: 'probe:delivered', value: { at: 1 } }]);
  const activity = await next(watch);
  assert.equal(activity.type, 'activity');
  assert.equal(activity.commitSeq, initial.commitSeq + 1);
  for (let index = 0; index < 32; index += 1) session.commitBatch([{ id: `probe:${String(index)}`, value: { at: index } }]);
  assert.equal(session.watchers.size, 1);
  session.commitBatch([{ id: 'probe:overflow', value: { at: 'last' } }]);
  // Only the handed-over boundary counts: the 32 dropped notices are not it.
  assert.ok(session.journal.seq > activity.commitSeq);
  await assert.rejects(bounded(watch.next()), ending('slow-observer', activity.commitSeq));
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
});

test('an ordinary watch and the close reason are unaffected', async t => {
  const session = space(t);
  const watch = session.watch();
  const initial = await next(watch);
  assert.equal(initial.type, 'snapshot');
  session.commitBatch([{ id: 'probe:one', value: { at: 1 } }]);
  const event = await next(watch);
  assert.equal(event.type, 'activity');
  assert.equal(event.commitSeq, session.journal.seq);
  assert.deepEqual(await bounded(watch.return()), { done: true, value: undefined });
  assert.equal(session.watchers.size, 0);
  // A released observation does not affect later writes.
  session.commitBatch([{ id: 'probe:after', value: { at: 2 } }]);
  assert.equal(session.journal.seq, event.commitSeq + 1);

  // Close keeps its own reason: only this observation's own endings are bounded.
  const pendingWatch = session.watch();
  await next(pendingWatch);
  const pending = pendingWatch.next();
  await bounded(session.close());
  await assert.rejects(bounded(pending), (error: unknown): boolean => {
    assert.ok(error instanceof ServiceError);
    assert.deepEqual([error.code, error.status, error.details], ['session-closed', 503, undefined]);
    return true;
  });
  assert.equal(session.watchers.size, 0);
});
