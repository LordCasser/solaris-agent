/** F11 watch: committed activity of one session or conversation, through Session.

    Every case uses the real public Session handle over a real server: the
    initial snapshot, the notice of each successful commit, the scope binding,
    the per-item authorization and the ways an observation ends. Nothing here
    fabricates journal records or calls an internal delivery helper directly.
*/
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { copyFileSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import {
  createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, ServiceError,
} from '../src/index.js';
import type { WatchEvent } from '../src/index.js';
import type { WatchActivityEvent } from '../src/session/watch.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { FakeProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const HOUR_MS = 3600000;
const START = '2026-01-01T10:00:00.000Z';
const chat = () => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.' });
const gen = () => defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.' });

/** One armed wake-up; the test fires it once its point arrived. */
class FakeTimer implements Timer {
  cancelled = false;

  constructor(readonly at: string, readonly callback: () => void) {}

  cancel(): void {
    this.cancelled = true;
  }
}

/** Injectable clock: a settable instant plus the timers armed on it. */
class FakeClock implements Clock {
  readonly armed: FakeTimer[] = [];
  private current = Date.parse(START);

  now(): string {
    return new Date(this.current).toISOString();
  }

  callLater(milliseconds: number, callback: () => void): Timer {
    const timer = new FakeTimer(new Date(this.current + milliseconds).toISOString(), callback);
    this.armed.push(timer);
    return timer;
  }

  at(instant: string): void {
    this.current = Date.parse(instant);
  }

  /** Fire every armed timer whose point arrived; returns how many fired. */
  fireDue(): number {
    const due = this.armed.filter(timer => !timer.cancelled && Date.parse(timer.at) <= this.current);
    for (const timer of due) this.armed.splice(this.armed.indexOf(timer), 1);
    for (const timer of due) timer.callback();
    return due.length;
  }
}

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('watch test exceeded 3s')), 3000);
    })]);
  } finally { clearTimeout(timer); }
}

function code(expected: string) {
  return (error: unknown): boolean => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, expected);
    return true;
  };
}

/** One real server, one real session, and an optional copy of its journal. */
function space(t: TestContext, channel: Channel, protocol: ProviderProtocol, authorize: Authorize = () => true) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-session-watch-'));
  const servers: Server[] = [];
  const sessionId = randomUUID();
  // The installed principal stays the same object, so a test can rewrite it.
  const principal: { namespace: string; id: string } = { ...PRINCIPAL };
  const open = (next: ProviderProtocol = protocol, volume = dataDir) => {
    const server = createAgentServer({
      dataDir: volume,
      channels: [channel],
      providers: [{ ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens: 8192, maxOutputTokens: 200 }] }],
      authorize,
      resolveCredential: () => 'secret',
      protocol: next,
    }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId, principal }) };
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const opened = open();
  return {
    ...opened,
    principal,
    crash: (next: ProviderProtocol) => {
      // Copy only the real committed Journal as a process-loss image.
      const volume = mkdtempSync(join(tmpdir(), 'solaris-session-watch-crash-'));
      t.after(() => rmSync(volume, { recursive: true, force: true }));
      const path = join(volume, relative(dataDir, opened.session.journal.path));
      mkdirSync(dirname(path), { recursive: true });
      copyFileSync(opened.session.journal.path, path);
      return open(next, volume);
    },
  };
}

async function completed(session: Session, content: string, requestId = content): Promise<void> {
  assert.equal((await bounded((await session.submit(requestId, content)).wait())).status, 'completed');
  await bounded(session.whenIdle());
}

/** Count only the metadata base reads one authorize callback was asked for. */
function reads(accesses: readonly Access[]): Access[] {
  return accesses.filter(access => access.action === 'read');
}

/** Deliver until the activity event that carries the session's current commit.

    This surface has no tool or preview items here; a tool item of that notice
    and a local preview chunk are skipped rather than mistaken for the activity
    they follow. */
async function untilCurrent(watch: AsyncIterableIterator<WatchEvent>, session: Session): Promise<WatchActivityEvent> {
  for (;;) {
    const event = (await bounded(watch.next())).value as WatchEvent;
    if (event.type === 'tool' || event.type === 'delta') continue;
    if (event.commitSeq === session.journal.seq) return event;
  }
}

test('registration fixes the initial snapshot and reads no authority before the first next', async t => {
  const accesses: Access[] = [];
  const area = space(t, chat(), new FakeProtocol(), access => { accesses.push(access); return true; });
  const session = area.session;
  const seq = session.journal.seq;
  const watch = session.watch();
  // Registration itself asked nothing: the caller's first read is its own.
  assert.deepEqual(reads(accesses), []);
  assert.equal(session.watchers.size, 1);
  const first = await bounded(watch.next());
  assert.equal(first.done, false);
  const event = first.value as WatchEvent;
  assert.equal(event.type, 'snapshot');
  assert.equal(event.commitSeq, seq);
  assert.equal(event.sessionId, session.sessionId);
  assert.deepEqual(event.partials, []);
  assert.deepEqual(event.conversations.map(row => row.conversationId), ['main']);
  assert.equal(event.conversations[0].status, 'idle');
  assert.deepEqual(event.requests, []);
  const asked = reads(accesses);
  assert.equal(asked.length, 2);
  assert.ok(asked.every(access => access.tool === undefined && access.model === undefined && access.sources?.length === 0));
  assert.equal(session.watchers.size, 1);
  assert.deepEqual(await bounded(watch.return()), { done: true, value: undefined });
  assert.equal(session.watchers.size, 0);
});

test('a commit after registration arrives as one activity event at its own seq', async t => {
  const area = space(t, chat(), new FakeProtocol());
  const session = area.session;
  const watch = session.watch();
  const initial = (await bounded(watch.next())).value as WatchEvent;
  await completed(session, 'go');
  const events: WatchEvent[] = [];
  for (;;) {
    events.push((await bounded(watch.next())).value as WatchEvent);
    if (events.at(-1)?.commitSeq === session.journal.seq) break;
  }
  const seqs = events.map(event => event.commitSeq);
  assert.deepEqual([...seqs].sort((left, right) => left - right), seqs);
  assert.equal(seqs[0], initial.commitSeq + 1);
  assert.ok(events.every(event => event.type === 'activity' && event.partials.length === 0));
  const final = events.at(-1) as WatchActivityEvent;
  assert.equal(final.requests.length, 1);
  assert.equal(final.requests[0].status, 'completed');
  assert.deepEqual(final.conversations.map(row => [row.conversationId, row.status]), [['main', 'completed']]);
  await watch.return();
});

test('the declared scope is copied at registration and never read from the caller again', async t => {
  let watchOptions: { conversationId?: string } = {};
  const area = space(t, chat(), new FakeProtocol(), access => {
    if (access.action === 'read') watchOptions.conversationId = 'conversation:elsewhere';
    return true;
  });
  const session = area.session;
  watchOptions = { conversationId: 'main' };
  const watch = session.watch(watchOptions);
  // Mutated after registration and again inside the first read callback: the
  // frozen scope keeps both from re-addressing the stream.
  watchOptions.conversationId = 'conversation:elsewhere';
  const event = (await bounded(watch.next())).value as WatchActivityEvent;
  assert.equal(event.type, 'snapshot');
  assert.deepEqual(event.conversations.map(row => row.conversationId), ['main']);
  await completed(session, 'go');
  const later = await untilCurrent(watch, session);
  assert.deepEqual(later.conversations.map(row => row.conversationId), ['main']);
  await watch.return();
});

test('an invalid or unknown scope is refused only after the first base read', async t => {
  const accesses: Access[] = [];
  const area = space(t, chat(), new FakeProtocol(), access => { accesses.push(access); return true; });
  const session = area.session;
  const extra = session.watch({ conversationId: 'main', head: 'head-1' } as never);
  await assert.rejects(bounded(extra.next()), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.deepEqual([error.code, error.status], ['invalid-activity-scope', 400]);
    return true;
  });
  assert.equal(reads(accesses).length, 1);
  assert.equal(session.watchers.size, 0);
  const empty = session.watch({ conversationId: '' });
  await assert.rejects(bounded(empty.next()), code('invalid-activity-scope'));
  assert.equal(reads(accesses).length, 2);
  const unknown = session.watch({ conversationId: 'conversation:absent' });
  await assert.rejects(bounded(unknown.next()), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.deepEqual([error.code, error.status], ['conversation-not-found', 404]);
    return true;
  });
  assert.equal(reads(accesses).length, 3);
  assert.deepEqual(await bounded(unknown.next()), { done: true, value: undefined });
});

test('a commit made by the first read callback queues behind the initial snapshot', async t => {
  let session!: Session;
  let committed = false;
  const area = space(t, chat(), new FakeProtocol(), access => {
    if (access.action === 'read' && !committed) {
      committed = true;
      // A host callback that writes through the same session: this commit is a
      // real append, and it must not be spliced into the item being built.
      session.commitBatch([{ id: 'probe:reentrant', value: { at: 'callback' } }]);
    }
    return true;
  });
  session = area.session;
  const seq = session.journal.seq;
  const watch = session.watch();
  const initial = (await bounded(watch.next())).value as WatchEvent;
  assert.equal(committed, true);
  assert.equal(initial.type, 'snapshot');
  assert.equal(initial.commitSeq, seq);
  const reentrant = session.journal.seq;
  assert.equal(reentrant, seq + 1);
  const next = (await bounded(watch.next())).value as WatchEvent;
  assert.equal(next.type, 'activity');
  assert.equal(next.commitSeq, reentrant);
  await watch.return();
});

test('an extra next while a delivery is in flight is refused without releasing the watch', async t => {
  const area = space(t, chat(), new FakeProtocol());
  const session = area.session;
  const watch = session.watch();
  await bounded(watch.next());
  const pending = watch.next();
  await assert.rejects(bounded(watch.next()), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.deepEqual([error.code, error.status], ['invalid-watch-call', 409]);
    return true;
  });
  assert.equal(session.watchers.size, 1);
  session.commitBatch([{ id: 'probe:one', value: { at: 1 } }]);
  const event = (await bounded(pending)).value as WatchEvent;
  assert.equal(event.type, 'activity');
  assert.equal(event.commitSeq, session.journal.seq);
  await watch.return();
});

test('return wakes the pending next and releases only its own observation', async t => {
  const area = space(t, chat(), new FakeProtocol());
  const session = area.session;
  const watch = session.watch();
  await bounded(watch.next());
  const pending = watch.next();
  assert.deepEqual(await bounded(watch.return()), { done: true, value: undefined });
  assert.deepEqual(await bounded(pending), { done: true, value: undefined });
  assert.equal(session.watchers.size, 0);
  const seq = session.journal.seq;
  // The business commit still succeeds with no observer left.
  session.commitBatch([{ id: 'probe:after', value: { at: 2 } }]);
  assert.equal(session.journal.seq, seq + 1);
  const later = session.watch();
  const initial = (await bounded(later.next())).value as WatchEvent;
  assert.equal(initial.type, 'snapshot');
  assert.equal(initial.commitSeq, session.journal.seq);
  await later.return();
});

test('for-await break calls return and stops the observation', async t => {
  const area = space(t, chat(), new FakeProtocol());
  const session = area.session;
  const seen: WatchEvent[] = [];
  for await (const event of session.watch()) {
    seen.push(event);
    break;
  }
  assert.equal(seen.length, 1);
  assert.equal(seen[0].type, 'snapshot');
  assert.equal(session.watchers.size, 0);
  const seq = session.journal.seq;
  session.commitBatch([{ id: 'probe:plain', value: { at: 3 } }]);
  assert.equal(session.journal.seq, seq + 1);
});

test('each event asks the host twice and a denial on the second read ends the watch', async t => {
  let asked = 0;
  const area = space(t, chat(), new FakeProtocol(), access => {
    if (access.action !== 'read') return true;
    asked += 1;
    return asked !== 2;
  });
  const session = area.session;
  const watch = session.watch();
  await assert.rejects(bounded(watch.next()), code('forbidden'));
  // The item was read once, revoked, and therefore never delivered.
  assert.equal(asked, 2);
  assert.equal(session.watchers.size, 0);
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
});

test('an unavailable read decision ends the watch without publishing the item', async t => {
  const area = space(t, chat(), new FakeProtocol(), access => (access.action === 'read' ? null : true));
  const session = area.session;
  const watch = session.watch();
  await assert.rejects(bounded(watch.next()), code('authorization-unavailable'));
  assert.equal(session.watchers.size, 0);
});

test('a rewritten principal ends the watch instead of delivering its item', async t => {
  const area = space(t, chat(), new FakeProtocol());
  const session = area.session;
  const watch = session.watch();
  area.principal.id = 'mallory';
  await assert.rejects(bounded(watch.next()), code('forbidden'));
  assert.equal(session.watchers.size, 0);
});

test('a refused write publishes no notice and leaves the sequence unchanged', async t => {
  const area = space(t, gen(), new FakeProtocol());
  const session = area.session;
  const watch = session.watch();
  await bounded(watch.next());
  const seq = session.journal.seq;
  await assert.rejects(bounded(session.submit('big', 'x'.repeat(1024 * 1024 + 64))), code('record-too-large'));
  assert.equal(session.journal.seq, seq);
  session.commitBatch([{ id: 'probe:plain', value: { at: 4 } }]);
  const event = (await bounded(watch.next())).value as WatchEvent;
  assert.equal(event.type, 'activity');
  assert.equal(event.commitSeq, seq + 1);
  await watch.return();
});

test('a cold open observes its committed state without executing anything', async t => {
  const area = space(t, gen(), new FakeProtocol());
  await completed(area.session, 'go', 'r1');
  const view = area.session.activity();
  await area.server.close();
  const protocol = new FakeProtocol();
  const cold = area.crash(protocol);
  const watch = cold.session.watch();
  const event = (await bounded(watch.next())).value as WatchActivityEvent;
  const { type, partials, ...rest } = event;
  assert.equal(type, 'snapshot');
  assert.deepEqual(partials, []);
  assert.deepEqual(rest, view);
  assert.equal(protocol.calls, 0);
  await watch.return();
});

test('a session without observers captures nothing and never replays old commits', async t => {
  const area = space(t, chat(), new FakeProtocol());
  const session = area.session;
  assert.equal(session.watchers.size, 0);
  await completed(session, 'first');
  const seq = session.journal.seq;
  const watch = session.watch();
  const initial = (await bounded(watch.next())).value as WatchEvent;
  assert.equal(initial.type, 'snapshot');
  assert.equal(initial.commitSeq, seq);
  assert.deepEqual(initial.conversations.map(row => [row.conversationId, row.status]), [['main', 'completed']]);
  const pending = watch.next();
  session.commitBatch([{ id: 'probe:later', value: { at: 5 } }]);
  const event = (await bounded(pending)).value as WatchEvent;
  assert.equal(event.type, 'activity');
  assert.equal(event.commitSeq, seq + 1);
  await watch.return();
});

test('the 33rd queued notice ends a slow observer without failing its commits', async t => {
  const area = space(t, chat(), new FakeProtocol());
  const session = area.session;
  const watch = session.watch();
  const registered = session.journal.seq;
  // The initial item and 31 queued ones fill the budget of 32.
  for (let index = 0; index < 31; index += 1) session.commitBatch([{ id: `probe:${String(index)}`, value: { at: index } }]);
  assert.equal(session.journal.seq, registered + 31);
  assert.equal(session.watchers.size, 1);
  // The next notice drops every undelivered item, ends this observer and the
  // committing business write still succeeds.
  session.commitBatch([{ id: 'probe:overflow', value: { at: 'last' } }]);
  assert.equal(session.journal.seq, registered + 32);
  assert.equal(session.watchers.size, 0);
  await assert.rejects(bounded(watch.next()), code('slow-observer'));
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
});

test('a rewind selects a new branch without re-binding the observed path', async t => {
  const area = space(t, chat(), new FakeProtocol());
  const session = area.session;
  await completed(session, 'first');
  const watch = session.watch();
  const initial = (await bounded(watch.next())).value as WatchActivityEvent;
  assert.deepEqual(initial.conversations.map(row => [row.conversationId, row.status]), [['main', 'completed']]);
  const page = session.safePoints();
  assert.ok(page.branch !== null);
  const point = page.items.at(-1);
  assert.ok(point !== undefined);
  const receipt = session.rewind({ operationId: 'rewind-1', pointId: point.pointId, expectedHead: page.branch });
  assert.notEqual(receipt.branch.branchId, page.branch.branchId);
  await completed(session, 'second');
  // The stream keeps projecting the branch it registered over: the new
  // branch's input, turn and messages never appear, and the old turn stays.
  for (;;) {
    const event = (await bounded(watch.next())).value as WatchActivityEvent;
    assert.equal(event.type, 'activity');
    assert.deepEqual(event.conversations.map(row => [row.conversationId, row.status]), [['main', 'completed']]);
    assert.equal(event.requests.length, 1);
    if (event.commitSeq === session.journal.seq) break;
  }
  await watch.return();
});

test('a loop watch keeps only the current round visible and refuses an old round scope', async t => {
  const clock = new FakeClock();
  const previous = useClock(clock);
  t.after(() => useClock(previous));
  const channel = defineLoopChannel({
    name: 'tick',
    version: '1',
    intervalMs: HOUR_MS,
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', end: END } } },
    initial: content => ({ question: content }),
    advance: async (progress, context) => {
      context.finish(await context.investigate('k', 'probe', `material ${String(progress.round)}`));
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'end', arguments: '{"answer": "first round"}' }] },
    { toolCalls: [{ id: 'c2', name: 'end', arguments: '{"answer": "second round"}' }] },
  ]);
  const area = space(t, channel, protocol);
  const session = area.session;
  await completed(session, 'daily', 'r1');
  const watch = session.watch();
  const initial = (await bounded(watch.next())).value as WatchActivityEvent;
  assert.equal(initial.conversations.length, 1);
  const firstRound = initial.conversations[0].conversationId;
  assert.equal(firstRound.length > 0, true);
  clock.at('2026-01-01T11:00:00.000Z');
  const known = new Set(session.submissions.keys());
  assert.equal(clock.fireDue(), 1);
  await new Promise(resolve => setImmediate(resolve));
  const admitted: Submission[] = [...session.submissions].filter(([requestId]) => !known.has(requestId)).map(([, submission]) => submission);
  assert.equal(admitted.length, 1);
  assert.equal((await bounded(admitted[0].wait())).status, 'completed');
  await bounded(session.whenIdle());
  const later = await untilCurrent(watch, session);
  assert.equal(later.conversations.length, 1);
  assert.notEqual(later.conversations[0].conversationId, firstRound);
  // The old round's conversation id no longer addresses this stream.
  const stale = session.watch({ conversationId: firstRound });
  await assert.rejects(bounded(stale.next()), code('conversation-not-found'));
  assert.equal(session.watchers.size, 1);
  await watch.return();
});
