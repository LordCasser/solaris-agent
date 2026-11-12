/** F11 watch registration: scope normalization happens before the registry.

    Reading a declared own field can run a getter or Proxy trap that synchronously
    reenters the same session. Those side effects belong before registration, so
    the initial item still reports the boundary the caller sees once `watch()`
    returned and no later notice can precede it.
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
import type { WatchActivityEvent } from '../src/session/watch.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;

const chat = () => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.' });

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('watch registration test exceeded 3s')), 3000);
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

/** One real server, one real session over a fresh volume. */
function space(t: TestContext, protocol: ProviderProtocol = new FakeProtocol(), authorize: Authorize = () => true) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-session-watch-registration-'));
  const server = createAgentServer({
    dataDir,
    channels: [chat()],
    providers: [PROVIDER],
    authorize,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  t.after(async () => {
    await bounded(server.close());
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session: Session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: { ...PRINCIPAL } });
  return { server, session };
}

/** Options whose declared own field runs `reenter` once when it is read. */
function reenteringOptions(reenter: () => void): { conversationId?: string } {
  let fired = false;
  const options = {};
  Object.defineProperty(options, 'conversationId', {
    enumerable: true,
    configurable: true,
    get() {
      if (!fired) {
        fired = true;
        reenter();
      }
      return 'main';
    },
  });
  return options as { conversationId?: string };
}

/** Deliver until the session's current commit, keeping every activity in order.

    A tool item of the same notice is delivered but not kept, and a local
    preview chunk is skipped: this file asserts the activity boundary, not the
    tool metadata that follows it or the drafts that stream beside it. */
async function drain(watch: AsyncIterableIterator<WatchEvent>, session: Session): Promise<WatchActivityEvent[]> {
  const events: WatchActivityEvent[] = [];
  for (;;) {
    const event = (await bounded(watch.next())).value as WatchEvent;
    if (event.type === 'tool' || event.type === 'delta') continue;
    events.push(event);
    if (event.commitSeq === session.journal.seq) return events;
  }
}

test('a getter that admits an input while the scope is read still starts at the post-normalization seq', async t => {
  const area = space(t);
  const session = area.session;
  const before = session.journal.seq;
  let admission: Promise<Submission> | null = null;
  const watch = session.watch(reenteringOptions(() => {
    // The real reentry: a public submit commits its admission synchronously.
    admission = session.submit('r-getter', 'hello');
  }));
  assert.ok(admission !== null);
  const submitted: Promise<Submission> = admission;
  // The getter's own commits happened before registration, so `watch()` has
  // already returned over the boundary the caller now sees.
  const admitted = session.journal.seq;
  assert.ok(admitted > before);
  assert.equal(session.watchers.size, 1);
  const first = (await bounded(watch.next())).value as WatchActivityEvent;
  // The initial item reports the boundary the caller observes after watch()
  // returned, never the seq from before the getter ran.
  assert.equal(first.type, 'snapshot');
  assert.equal(first.commitSeq, admitted);
  assert.deepEqual(first.partials, []);
  assert.deepEqual(first.conversations.map(row => row.conversationId), ['main']);
  assert.equal(first.requests.length, 1);
  assert.equal((await bounded((await submitted).wait())).status, 'completed');
  await bounded(session.whenIdle());
  const events = await drain(watch, session);
  const seqs = [admitted, ...events.map(event => event.commitSeq)];
  // Every later notice advances strictly past the initial one, with no repeat.
  assert.deepEqual(seqs, [...new Set(seqs)]);
  assert.deepEqual([...seqs].sort((left, right) => left - right), seqs);
  assert.ok(events.every(event => event.type === 'activity' && event.partials.length === 0));
  assert.equal(events.at(-1)?.requests[0]?.status, 'completed');
  await watch.return();
});

test('a getter that starts closing wins over the stream and leaves no registration', async t => {
  const area = space(t);
  const session = area.session;
  let closing: Promise<void> | null = null;
  assert.throws(() => session.watch(reenteringOptions(() => {
    closing = session.close();
  })), code('session-closed', 503));
  assert.ok(closing !== null);
  await bounded(closing);
  // Nothing registered, and the stream is gone with the session that closed.
  assert.equal(session.watchers.size, 0);
  assert.throws(() => session.watch(), code('session-closed', 503));
});

test('a Proxy scope whose trap commits a batch keeps its notice behind the initial item', async t => {
  const area = space(t);
  const session = area.session;
  const before = session.journal.seq;
  const target = { conversationId: 'main' };
  const options = new Proxy(target, {
    ownKeys(keys) {
      session.commitBatch([{ id: 'probe:proxy', value: { at: 'trap' } }]);
      return Reflect.ownKeys(keys);
    },
  });
  const watch = session.watch(options);
  const boundary = session.journal.seq;
  assert.ok(boundary > before);
  assert.equal(session.watchers.size, 1);
  const first = (await bounded(watch.next())).value as WatchEvent;
  assert.equal(first.type, 'snapshot');
  assert.equal(first.commitSeq, boundary);
  assert.deepEqual(first.conversations.map(row => row.conversationId), ['main']);
  // The next event is a later commit, never the trap's one replayed.
  session.commitBatch([{ id: 'probe:after', value: { at: 'later' } }]);
  const next = (await bounded(watch.next())).value as WatchEvent;
  assert.equal(next.type, 'activity');
  assert.equal(next.commitSeq, boundary + 1);
  await watch.return();
  assert.equal(session.watchers.size, 0);
});
