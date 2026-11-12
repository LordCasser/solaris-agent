/** F11 watch errors: one delivered failure ends the observation, then "done".

    A failure a `next()` actually throws is spent by that call: it unregisters,
    drops the buffer and never comes back to a later `next()`. Only a reason
    queued for an item that was never delivered (close, overflow) stays
    readable exactly once.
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
import type { ProviderProtocol } from '../src/llm/types.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;

const chat = () => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.' });

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('watch error test exceeded 3s')), 3000);
    })]);
  } finally { clearTimeout(timer); }
}

function code(expected: string, status = 400) {
  return (error: unknown): boolean => {
    assert.ok(error instanceof ServiceError);
    assert.deepEqual([error.code, error.status], [expected, status]);
    return true;
  };
}

/** One real server and session; `accesses` records every host decision asked for. */
function space(t: TestContext, authorize: (access: Access, accesses: Access[]) => boolean | null, protocol: ProviderProtocol = new FakeProtocol()) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-session-watch-errors-'));
  const accesses: Access[] = [];
  const server = createAgentServer({
    dataDir,
    channels: [chat()],
    providers: [PROVIDER],
    authorize: (access) => {
      accesses.push(access);
      return authorize(access, accesses);
    },
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  t.after(async () => {
    await bounded(server.close());
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session: Session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: { ...PRINCIPAL } });
  return { server, session, accesses, reads: () => accesses.filter(access => access.action === 'read').length };
}

test('a raw host throw in the initial delivery is delivered once and the next call is done', async t => {
  const area = space(t, (access) => {
    if (access.action === 'read') throw new Error('host blew up');
    return true;
  });
  const session = area.session;
  const watch = session.watch();
  await assert.rejects(bounded(watch.next()), code('observation-failed', 503));
  assert.equal(session.watchers.size, 0);
  assert.equal(area.reads(), 1);
  // The second call is "done", not the same failure again, and it reads nothing.
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
  assert.equal(area.reads(), 1);
});

test('a raw throw in a later activity delivery also ends the stream after one error', async t => {
  let failing = false;
  const area = space(t, (access) => {
    if (access.action === 'read' && failing) throw new Error('host blew up later');
    return true;
  });
  const session = area.session;
  const watch = session.watch();
  const initial = (await bounded(watch.next())).value as WatchEvent;
  assert.equal(initial.type, 'snapshot');
  const afterInitial = area.reads();
  session.commitBatch([{ id: 'probe:one', value: { at: 1 } }]);
  failing = true;
  await assert.rejects(bounded(watch.next()), code('observation-failed', 503));
  assert.equal(session.watchers.size, 0);
  // The failing item asked its host read once; nothing is retried afterwards.
  assert.equal(area.reads(), afterInitial + 1);
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
  assert.equal(area.reads(), afterInitial + 1);
});

test('a queued close reason is still consumed exactly once by the pending next', async t => {
  const area = space(t, () => true);
  const session = area.session;
  const watch = session.watch();
  await bounded(watch.next());
  const pending = watch.next();
  assert.equal(session.watchers.size, 1);
  await bounded(session.close());
  // The close happened while the item was still undelivered, so its own reason
  // is what the waiting call receives — once.
  await assert.rejects(bounded(pending), code('session-closed', 503));
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
});

test('a return inside the read callback wins over the same callback throwing raw', async t => {
  let watch: { return(): Promise<unknown> } | null = null;
  const area = space(t, (access) => {
    if (access.action === 'read') {
      // Release the observation first, then fail: the guard keeps the release.
      void watch?.return();
      throw new Error('host blew up after return');
    }
    return true;
  });
  const session = area.session;
  const stream = session.watch();
  watch = stream;
  assert.deepEqual(await bounded(stream.next()), { done: true, value: undefined });
  assert.equal(session.watchers.size, 0);
  const reads = area.reads();
  assert.deepEqual(await bounded(stream.next()), { done: true, value: undefined });
  assert.equal(area.reads(), reads);
});

test('an extra next while a delivery is in flight is refused and leaves the stream intact', async t => {
  const area = space(t, () => true);
  const session = area.session;
  const watch = session.watch();
  await bounded(watch.next());
  const pending = watch.next();
  await assert.rejects(bounded(watch.next()), code('invalid-watch-call', 409));
  assert.equal(session.watchers.size, 1);
  session.commitBatch([{ id: 'probe:two', value: { at: 2 } }]);
  const event = (await bounded(pending)).value as WatchEvent;
  assert.equal(event.type, 'activity');
  assert.equal(event.commitSeq, session.journal.seq);
  assert.equal(session.watchers.size, 1);
  await watch.return();
});
