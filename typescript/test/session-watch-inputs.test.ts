/** F11 input observation: one original input's committed state over real commits.

    Every case drives the real public entry (`Session.watch({requestId})`) over a
    real server and Journal: registration fixes the physical boundary, the
    committed owner and that commit's actual drivers; each notice re-prepares
    the input at its own seq, so a new physical seq inside the same business
    stage is not progress, and a rewind, a steer claim or a loop round cannot
    re-bind an earlier notice. Terminal states deliver one final state item and
    the same-seq result before the stream closes; blocked stays recoverable.

    Two cases append writer-shaped batches through the session's own business
    boundary (`appendBusiness`). Journal versions are the only way to commit a
    workflow checkpoint revision outside a real `save`; each such append is
    marked in place.
*/
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import {
  createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineTool, defineWorkflowChannel, ServiceError,
} from '../src/index.js';
import type { WatchInputEvent, WatchInputStream } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;
type Space = ReturnType<typeof space>;

const PARAMETERS = { type: 'object', properties: { value: { type: 'string' } } };
const HOUR_MS = 3600000;
const START = '2026-01-01T10:00:00.000Z';
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };

const chat = (tools: readonly string[] = []) => defineInteractiveChannel({ name: 'chat', version: 'birth-v1', model: 'prov/text', instructions: 'Main.', tools });
const gen = () => defineGenerationChannel({ name: 'gen', version: 'birth-v1', model: 'prov/text', instructions: 'Main.' });
const work = (sources: readonly string[] = ['original']) => defineTool({
  name: 'work', description: 'Work.', parameters: PARAMETERS, sources, execute: args => args,
});
const result = (text = 'done'): ModelEvent => ({ type: 'result', text, stop: 'stop' });
const call = (name: string, args: unknown = {}): ModelEvent => ({
  type: 'result', text: '', stop: 'tools',
  toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }],
});

/** One armed wake-up; the test fires it once its point arrived. */
class FakeTimer implements Timer {
  cancelled = false;
  constructor(readonly at: string, readonly callback: () => void) {}
  cancel(): void { this.cancelled = true; }
}

/** Injectable clock: a settable instant plus the timers armed on it. */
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

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('watch input test exceeded 3s')), 3000);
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

/** One real server, one real session, a mutable principal and every host decision. */
function space(t: TestContext, channel: Channel, protocol: ProviderProtocol, options: {
  tools?: readonly ToolDefinition[];
  authorize?: (access: Access, accesses: Access[]) => boolean | null;
} = {}) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-session-watch-inputs-'));
  const servers: Server[] = [];
  const sessionId = randomUUID();
  const principal: { namespace: string; id: string } = { ...PRINCIPAL };
  const accesses: Access[] = [];
  const open = (next: ProviderProtocol = protocol, volume = dataDir) => {
    const server = createAgentServer({
      dataDir: volume,
      channels: [channel],
      providers: [PROVIDER],
      registeredTools: options.tools ?? [],
      authorize: access => {
        accesses.push(access);
        return options.authorize === undefined ? true : options.authorize(access, accesses);
      },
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
    accesses,
    reads: () => accesses.filter(access => access.action === 'read').length,
    bytes: (session: Session) => readFileSync(session.journal.path),
    /** Copy only the real committed Journal as a process-loss image. */
    cold: (next: ProviderProtocol) => {
      const volume = mkdtempSync(join(tmpdir(), 'solaris-session-watch-inputs-cold-'));
      t.after(() => rmSync(volume, { recursive: true, force: true }));
      const path = join(volume, relative(dataDir, opened.session.journal.path));
      mkdirSync(dirname(path), { recursive: true });
      copyFileSync(opened.session.journal.path, path);
      return open(next, volume);
    },
  };
}

/** Deliver one item of an input observation. */
async function eventOf(watch: AsyncIterableIterator<WatchInputEvent>): Promise<WatchInputEvent> {
  return (await bounded(watch.next())).value as WatchInputEvent;
}

/** Drain up to and including the terminal result. */
async function drain(watch: AsyncIterableIterator<WatchInputEvent>, limit = 40): Promise<WatchInputEvent[]> {
  const events: WatchInputEvent[] = [];
  for (let index = 0; index < limit; index += 1) {
    events.push(await eventOf(watch));
    if (events.at(-1)?.type === 'result') break;
  }
  return events;
}

async function exhausted(watch: AsyncIterableIterator<WatchInputEvent>): Promise<void> {
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
}

async function completed(session: Session, requestId = 'r1'): Promise<void> {
  assert.equal((await bounded((await session.submit(requestId, 'go')).wait())).status, 'completed');
  await bounded(session.whenIdle());
}

/** Poll a committed-record condition; bounded by the caller. */
async function until(predicate: () => boolean): Promise<void> {
  for (let at = 0; at < 1000; at += 1) {
    if (predicate()) return;
    await new Promise(resolve => setImmediate(resolve));
  }
  throw new Error('condition was not reached');
}

/** The next message, progress or result item, skipping view-only snapshots.

    An interactive input's head moves with every committed batch, so batches
    that change no business state still report the moved head as a snapshot. */
async function nextItem(watch: AsyncIterableIterator<WatchInputEvent>): Promise<WatchInputEvent> {
  let event = await eventOf(watch);
  while (event.type === 'snapshot') event = await eventOf(watch);
  return event;
}

/** This input's committed revision with one field replaced, as a writer batch. */
function revision(session: Session, patch: Record<string, unknown>): Record<string, unknown> {
  const workflow = session.workflow;
  assert.ok(workflow !== null);
  return { ...(workflow.record() as unknown as Record<string, unknown>), ...patch };
}

test('conflicting, unknown and malformed scopes are refused after the first base read', async t => {
  const area = space(t, chat([]), new FakeProtocol());
  const session = area.session;
  // Both scopes at once: a registration shape error, never a silent choice.
  const both = session.watch({ requestId: 'r1', conversationId: 'main' } as never);
  assert.equal(session.watchers.size, 1);
  await assert.rejects(bounded(both.next()), code('invalid-activity-scope', 400));
  assert.equal(session.watchers.size, 0);
  await exhausted(both);
  // An undeclared own field is not ignored either.
  const extra = session.watch({ requestId: 'r1', head: 'head-1' } as never);
  await assert.rejects(bounded(extra.next()), code('invalid-activity-scope', 400));
  assert.equal(session.watchers.size, 0);
  // An empty or malformed request id uses find's original format rule.
  for (const value of ['', '.', '..', 'bad/id', 'a b', 'x'.repeat(129), 3, null, []]) {
    const malformed = session.watch({ requestId: value } as never);
    await assert.rejects(bounded(malformed.next()), code('invalid-request-id', 400));
    assert.equal(session.watchers.size, 0);
  }
  // A declared field set to undefined is the same request as omitting it.
  const omitted = session.watch({ requestId: 'r1', conversationId: undefined } as never);
  await assert.rejects(bounded(omitted.next()), code('input-not-found', 404));
  assert.equal(session.watchers.size, 0);
});

test('an unknown input answers only after one base read, and never registers', async t => {
  const outcomes = [[false, 'forbidden', 403], [null, 'authorization-unavailable', 503], [true, 'input-not-found', 404]] as const;
  for (const [allowed, expected, status] of outcomes) {
    const area = space(t, chat([]), new FakeProtocol(), { authorize: access => (access.action === 'read' ? allowed : true) });
    const before = area.reads();
    const watch = area.session.watch({ requestId: 'missing' });
    // Registration itself asks nothing.
    assert.equal(area.reads(), before);
    assert.equal(area.session.watchers.size, 1);
    await assert.rejects(bounded(watch.next()), code(expected, status));
    assert.equal(area.reads(), before + 1);
    assert.equal(area.session.watchers.size, 0);
    await exhausted(watch);
  }
});

test('generation reports committed stages, not every physical seq, then one terminal result', async t => {
  const protocol = new PendingProtocol();
  const area = space(t, gen(), protocol);
  const session = area.session;
  const submission = await session.submit('r1', 'private input');
  await bounded(protocol.started.promise);
  const fixed = session.journal.seq;
  const watch = session.watch({ requestId: 'r1' });
  // Registration runs no host callback.
  const snapshot = await eventOf(watch);
  assert.deepEqual(Object.keys(snapshot).sort(), ['input', 'type']);
  assert.equal(snapshot.type, 'snapshot');
  assert.equal('partial' in snapshot, false);
  assert.equal(snapshot.input.requestId, 'r1');
  assert.deepEqual([snapshot.input.status, snapshot.input.progress], ['working', { phase: 'generating' }]);
  assert.equal(snapshot.input.commitSeq, fixed);
  assert.equal(snapshot.input.contentVersion, 'birth-v1');
  // An unrelated committed seq inside the same stage is not a business stage.
  session.commitBatch([{ id: 'probe:marker', value: { at: 'later' } }]);
  const marker = session.journal.seq;
  assert.ok(marker > fixed);
  protocol.release();
  const events = await drain(watch);
  assert.deepEqual(events.map(event => event.type), ['progress', 'progress', 'result']);
  assert.notEqual(events[0].input.commitSeq, marker);
  assert.deepEqual(events[0].input.progress, { phase: 'validating' });
  const finished = await submission.wait();
  assert.equal(finished.status, 'completed');
  assert.equal(events[1].input.status, 'completed');
  assert.deepEqual(events[1].input.output, (finished as { output: unknown }).output);
  // The result is the same committed group as the state item it follows.
  assert.deepEqual(events[2].input, events[1].input);
  assert.equal('partial' in events[1], false);
  assert.equal('partial' in events[2], false);
  await exhausted(watch);
  assert.equal(session.watchers.size, 0);
  // Observation added no record of its own.
  assert.equal(session.journal.seq, events[2].input.commitSeq);
  assert.deepEqual(session.findInput('r1')?.output, events[1].input.output);
});

test('a workflow input reports committed details and ignores cache and candidate revisions', async t => {
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.' } } },
    initial: content => ({ content }),
    progress: checkpoint => checkpoint.saved,
    advance: async (checkpoint, context) => {
      if (checkpoint.saved['1'] === undefined) {
        entered.resolve();
        await release.promise;
        // A cache hit commits nothing; a stage save commits one revision.
        await context.request('direct', 'probe', 'go');
        context.save({ phase: 1 });
        return;
      }
      context.finish('done');
    },
  });
  const area = space(t, channel, new FakeProtocol());
  const session = area.session;
  const submission = await session.submit('r1', 'go');
  await bounded(entered.promise);
  const watch = session.watch({ requestId: 'r1' });
  const initial = await eventOf(watch);
  assert.equal(initial.type, 'snapshot');
  // The declared projection of the first checkpoint: no phase saved yet.
  assert.deepEqual([initial.input.status, initial.input.progress], ['working', { phase: 'workflow', details: {} }]);
  // Writer-shaped revisions of the same checkpoint interval, each committed
  // through the session's own business boundary: neither a cached request nor
  // an investigation candidate may fabricate a business stage.
  session.appendBusiness([{ id: 'workflow', value: revision(session, { requests: { direct: { status: 'completed', text: 'cached' } } }) }]);
  session.appendBusiness([{ id: 'workflow', value: revision(session, { investigations: {
    scan: { conversationKey: 'conversation:investigation:scan', status: 'completed', candidate: { answer: 'x' } },
  } }) }]);
  release.resolve();
  const events = await drain(watch);
  // Exactly the save revision, the terminal stage and its result: the two
  // writer batches above produced no item at all.
  assert.deepEqual(events.map(event => event.type), ['progress', 'progress', 'result']);
  assert.deepEqual(events[0].input.progress, { phase: 'workflow', details: { 1: { phase: 1 } } });
  assert.deepEqual([events[1].input.status, events[1].input.output], ['completed', 'done']);
  // Finish keeps the last committed details and the terminal phase reports it.
  assert.deepEqual(events[1].input.progress, { phase: 'completed', details: { 1: { phase: 1 } } });
  assert.deepEqual(events[2].input, events[1].input);
  await exhausted(watch);
  assert.equal((await bounded(submission.wait())).status, 'completed');
});

test('progress details keep the F11 JSON identity: false is not 0 and 1.0 is 1', async t => {
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.' } } },
    initial: () => ({}),
    advance: async (_checkpoint, context) => {
      entered.resolve();
      await release.promise;
      context.finish('done');
    },
  });
  const area = space(t, channel, new FakeProtocol());
  const session = area.session;
  const submission = await session.submit('r1', 'go');
  await bounded(entered.promise);
  const watch = session.watch({ requestId: 'r1' });
  await eventOf(watch);
  // A saved false and a saved 0 are different public values ...
  session.appendBusiness([{ id: 'workflow', value: revision(session, { progress: false }) }]);
  const no = await eventOf(watch);
  assert.equal(no.type, 'progress');
  assert.equal(no.input.progress.details, false);
  session.appendBusiness([{ id: 'workflow', value: revision(session, { progress: 0 }) }]);
  const zero = await eventOf(watch);
  assert.equal(zero.type, 'progress');
  assert.equal(zero.input.progress.details, 0);
  assert.equal(typeof zero.input.progress.details, 'number');
  // ... while 1 and 1.0 are the same JSON number, so the second is not a stage.
  session.appendBusiness([{ id: 'workflow', value: revision(session, { progress: 1 }) }]);
  const one = await eventOf(watch);
  assert.equal(one.input.progress.details, 1);
  session.appendBusiness([{ id: 'workflow', value: revision(session, { progress: 1.0 }) }]);
  release.resolve();
  const events = await drain(watch);
  assert.deepEqual(events.map(event => event.type), ['progress', 'result']);
  assert.equal(events[0].input.status, 'completed');
  await exhausted(watch);
  await bounded(submission.wait());
});

test('an interactive input reports queued then included with an explicit null partial', async t => {
  const held = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  let steps = 0;
  const protocol: ProviderProtocol = { async *stream() {
    if (++steps === 1) { held.resolve(); await release.promise; yield result('candidate'); }
    else yield result('shared');
  } };
  const area = space(t, chat([]), protocol);
  const session = area.session;
  const owner = await session.submit('r1', 'go');
  await bounded(held.promise);
  const steer = await session.submit('steer', 'focus', { mode: 'steer' });
  const watch = session.watch({ requestId: 'steer' });
  const queued = await eventOf(watch);
  assert.deepEqual([queued.type, queued.input.requestId, queued.input.delivery, queued.input.status, queued.input.progress],
    ['snapshot', 'steer', 'queued', 'accepted', { phase: 'queued' }]);
  assert.equal('partial' in queued, true);
  assert.equal(queued.partial, null);
  assert.equal('turnId' in queued.input, false);
  release.resolve();
  const claimedMessage = await eventOf(watch);
  // The claim batch delivers its own user message first; the owner's earlier
  // turn message is this watcher's pre-claim history and is never replayed.
  assert.equal(claimedMessage.type, 'message');
  assert.deepEqual([claimedMessage.message?.role, claimedMessage.message?.content, claimedMessage.message?.requestId],
    ['user', 'focus', 'steer']);
  assert.equal('partial' in claimedMessage, false);
  const claimed = await eventOf(watch);
  // The claim's state snapshot moves the input to included and gives it the turn.
  assert.deepEqual([claimed.type, claimed.input.delivery, claimed.input.status], ['snapshot', 'included', 'working']);
  assert.equal(typeof claimed.input.turnId, 'string');
  assert.equal(claimed.partial, null);
  // The steer keeps its own identity while sharing the canonical turn result.
  await Promise.all([bounded(owner.wait()), bounded(steer.wait())]);
  await bounded(session.whenIdle());
  const shared = await drain(watch);
  // View-only commits report the moved head; the settle group ends the stream.
  assert.deepEqual(shared.slice(-3).map(event => event.type), ['message', 'snapshot', 'result']);
  assert.ok(shared.slice(0, -3).every(event => event.type === 'snapshot'));
  const finalMessage = shared.at(-3);
  assert.deepEqual([finalMessage?.message?.role, finalMessage?.message?.content], ['assistant', 'shared']);
  assert.ok(shared.every(event => event.input.requestId === 'steer'));
  assert.deepEqual([shared.at(-1)?.input.status, shared.at(-1)?.input.output], ['completed', 'shared']);
  assert.deepEqual(shared.at(-2)?.input, shared.at(-1)?.input);
  await exhausted(watch);
});

test('each input notice keeps the drivers of its own commit', async t => {
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.' } } },
    initial: () => ({}),
    // One declared stage projection, so a committed save is observable.
    progress: checkpoint => ({ saved: checkpoint.saved }),
    advance: async (checkpoint, context) => {
      if (checkpoint.saved['1'] === undefined) {
        entered.resolve();
        await release.promise;
        context.save('phase');
        return;
      }
      context.finish('done');
    },
  });
  const area = space(t, channel, new FakeProtocol());
  const session = area.session;
  const submission = await session.submit('r1', 'go');
  await bounded(entered.promise);
  const watch = session.watch({ requestId: 'r1' });
  const initial = await eventOf(watch);
  assert.deepEqual([initial.type, initial.input.status], ['snapshot', 'working']);
  release.resolve();
  await bounded(submission.wait());
  await bounded(session.whenIdle());
  // Every remaining notice is delivered only now, when nothing drives the
  // input any more: a delivery that sampled the latest drivers would report
  // the stage item as blocked instead of the working stage its commit had.
  const events = await drain(watch);
  assert.deepEqual(events.map(event => event.type), ['progress', 'progress', 'result']);
  assert.deepEqual([events[0].input.status, events[0].input.progress],
    ['working', { phase: 'workflow', details: { saved: { 1: 'phase' } } }]);
  assert.equal(events[1].input.status, 'completed');
  assert.deepEqual(events[2].input, events[1].input);
  await exhausted(watch);
  assert.equal(session.watchers.size, 0);
});

test('an already finished input delivers its snapshot and then the same-seq result', async t => {
  const area = space(t, gen(), new FakeProtocol({ text: 'answer' }));
  const session = area.session;
  await completed(session);
  const fixed = session.journal.seq;
  const watch = session.watch({ requestId: 'r1' });
  const snapshot = await eventOf(watch);
  assert.deepEqual([snapshot.type, snapshot.input.status, snapshot.input.commitSeq], ['snapshot', 'completed', fixed]);
  assert.equal(snapshot.input.output, 'answer');
  const terminal = await eventOf(watch);
  assert.deepEqual([terminal.type, terminal.input], ['result', snapshot.input]);
  await exhausted(watch);
  assert.equal(session.watchers.size, 0);
  // Reading a finished input neither appends nor re-runs anything.
  assert.equal(session.journal.seq, fixed);
});

test('a blocked input stays open as a checkpoint until its terminal result', async t => {
  let unknown = true;
  const area = space(t, gen(), new FakeProtocol(), { authorize: access => (access.action === 'execute' && unknown ? null : true) });
  const session = area.session;
  assert.equal((await bounded((await session.submit('r1', 'go')).wait())).status, 'blocked');
  const watch = session.watch({ requestId: 'r1' });
  const blocked = await eventOf(watch);
  assert.deepEqual([blocked.type, blocked.input.status, blocked.input.error?.code], ['snapshot', 'blocked', 'authorization-unavailable']);
  // Blocked is a recoverable checkpoint, not a result: the stream stays open.
  const waiting = watch.next();
  let settled = false;
  void waiting.then(() => { settled = true; }, () => { settled = true; });
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(settled, false);
  unknown = false;
  await bounded(session.cancel());
  const resumed = await bounded(waiting);
  const cancelled = resumed.value as WatchInputEvent;
  assert.deepEqual([cancelled.type, cancelled.input.status], ['progress', 'cancelled']);
  const terminal = await eventOf(watch);
  assert.deepEqual([terminal.type, terminal.input.status], ['result', 'cancelled']);
  await exhausted(watch);
  assert.equal(session.watchers.size, 0);
});

test('old branch A keeps its own input after a rewind while current B runs', async t => {
  const area = space(t, chat([]), new FakeProtocol());
  const session = area.session;
  const start = session.safePoints().items[0];
  await completed(session);
  const branch = session.view().branch;
  assert.ok(branch !== null && branch !== undefined && start !== undefined);
  const watch = session.watch({ requestId: 'r1' });
  session.rewind({ operationId: 'fork', pointId: start.pointId, expectedHead: branch });
  await completed(session, 'other');
  const events = await drain(watch);
  assert.deepEqual(events.map(event => event.type), ['snapshot', 'result']);
  assert.equal(events[0].input.branchId, branch.branchId);
  assert.equal(events[0].input.output, 'answer');
  assert.ok(events.every(event => event.input.requestId === 'r1'));
  await exhausted(watch);
  // The new branch's own input is a different observation, never folded in.
  const other = session.watch({ requestId: 'other' });
  const later = await drain(other);
  assert.equal(later[0].input.branchId !== branch.branchId, true);
  await exhausted(other);
});

test('a loop input keeps its original round after the schedule admits the next', async t => {
  const clock = new FakeClock();
  const previous = useClock(clock);
  t.after(() => useClock(previous));
  const channel = defineLoopChannel({
    name: 'tick',
    version: '1',
    intervalMs: HOUR_MS,
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.' } } },
    initial: content => ({ question: content }),
    progress: checkpoint => ({ round: checkpoint.round }),
    advance: async (checkpoint, context) => context.finish({ round: checkpoint.round }),
  });
  const area = space(t, channel, new FakeProtocol({ text: 'answer' }));
  const session = area.session;
  await completed(session);
  clock.at('2026-01-01T11:00:00.000Z');
  assert.equal(clock.fireDue(), 1);
  await new Promise(resolve => setImmediate(resolve));
  const nextId = [...session.inputs.keys()].find(id => id !== 'r1');
  assert.ok(nextId !== undefined);
  await bounded(session.whenIdle());
  assert.equal(session.findInput(nextId)?.source, 'schedule');
  // The first round's observation reports only its own round, after the
  // schedule has already admitted and finished the next one.
  const watch = session.watch({ requestId: 'r1' });
  const events = await drain(watch);
  assert.deepEqual(events.map(event => event.type), ['snapshot', 'result']);
  assert.deepEqual(events[0].input.progress.details, { round: 1 });
  assert.equal(events[0].input.source, 'external');
  assert.equal(events[0].input.status, 'completed');
  await exhausted(watch);
  assert.deepEqual(session.findInput(nextId)?.progress.details, { round: 2 });
});

test('output material revocation on a delivered item ends only the observation', async t => {
  let denySource: string | null = null;
  const area = space(t, chat(['work']), new ScriptedProtocol([
    { toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"a"}' }] },
    { text: 'output' },
  ]), {
    tools: [work()],
    authorize: access => !(denySource !== null && access.action === 'read' && access.sources?.includes(denySource)),
  });
  const session = area.session;
  await completed(session);
  const watch = session.watch({ requestId: 'r1' });
  const snapshot = await eventOf(watch);
  assert.equal(snapshot.input.output, 'output');
  const before = area.bytes(session);
  denySource = 'original';
  // The result item still needs this input's own prepared material.
  await assert.rejects(bounded(watch.next()), code('forbidden', 403));
  assert.deepEqual(area.bytes(session), before);
  await exhausted(watch);
  assert.equal(session.watchers.size, 0);
});

test('each delivered item re-reads the base authority and a refusal delivers nothing', async t => {
  const outcomes = [[false, 'forbidden', 403], [null, 'authorization-unavailable', 503], ['principal', 'forbidden', 403], ['close', 'session-closed', 503]] as const;
  for (const [outcome, expected, status] of outcomes) {
    // The initial snapshot, the snapshot's own delivery read and the result's
    // delivery read are three separate current-authority checks.
    for (const stage of [1, 2, 3]) {
      const reads: Access[] = [];
      let armed = false;
      let session!: Session;
      let principal!: { namespace: string; id: string };
      const area = space(t, gen(), new FakeProtocol({ text: 'answer' }), {
        authorize: access => {
          if (!armed || access.action !== 'read') return true;
          reads.push(access);
          if (reads.length !== stage) return true;
          if (outcome === 'principal') principal.id = 'mallory';
          else if (outcome === 'close') void session.close();
          else return outcome;
          return true;
        },
      });
      session = area.session;
      principal = area.principal;
      await completed(session);
      const watch = session.watch({ requestId: 'r1' });
      const before = area.bytes(session);
      armed = true;
      const seen: WatchInputEvent[] = [];
      let failure: ServiceError | undefined;
      try {
        for (;;) seen.push(await eventOf(watch));
      } catch (error) {
        assert.ok(error instanceof ServiceError);
        failure = error;
      }
      assert.ok(failure !== undefined);
      assert.deepEqual([failure.code, failure.status], [expected, status]);
      assert.equal(reads.length, stage);
      // Only the items before the failing one were delivered: the register
      // read and the snapshot's own delivery read both precede the snapshot,
      // and the result's own delivery read precedes the result.
      assert.deepEqual(seen.map(event => event.type), stage === 3 ? ['snapshot'] : []);
      assert.equal(session.watchers.size, 0);
      if (outcome !== 'close' && outcome !== 'principal') assert.deepEqual(area.bytes(session), before);
      await exhausted(watch);
    }
  }
});

test('a refusal after the initial snapshot still withholds the owed result', async t => {
  const reads: Access[] = [];
  let armed = false;
  const area = space(t, gen(), new FakeProtocol({ text: 'answer' }), {
    authorize: access => {
      if (!armed || access.action !== 'read') return true;
      reads.push(access);
      // The snapshot's own two reads pass; the result item's first one does not.
      return reads.length !== 3;
    },
  });
  const session = area.session;
  await completed(session);
  const watch = session.watch({ requestId: 'r1' });
  armed = true;
  const snapshot = await eventOf(watch);
  assert.deepEqual([snapshot.type, snapshot.input.status], ['snapshot', 'completed']);
  const before = area.bytes(session);
  await assert.rejects(bounded(watch.next()), code('forbidden', 403));
  assert.equal(reads.length, 3);
  assert.deepEqual(area.bytes(session), before);
  assert.equal(session.watchers.size, 0);
  await exhausted(watch);
});

test('the 33rd notice ends the observation as slow-observer without blocking the write', async t => {
  const protocol = new PendingProtocol();
  const area = space(t, gen(), protocol);
  const session = area.session;
  const submission = await session.submit('r1', 'go');
  await bounded(protocol.started.promise);
  const watch = session.watch({ requestId: 'r1' });
  // The initial notice is still owed, so 31 more fit exactly and the 32nd
  // queued notice overflows the 32-notice budget.
  for (let index = 0; index < 31; index += 1) session.commitBatch([{ id: `probe:${String(index)}`, value: { at: index } }]);
  assert.equal(session.watchers.size, 1);
  const seq = session.journal.seq;
  session.commitBatch([{ id: 'probe:overflow', value: { at: 'last' } }]);
  // The commit itself succeeded; only the observation ended.
  assert.equal(session.journal.seq, seq + 1);
  assert.equal(session.watchers.size, 0);
  await assert.rejects(bounded(watch.next()), code('slow-observer', 503));
  await exhausted(watch);
  protocol.release();
  assert.equal((await bounded(submission.wait())).status, 'completed');
  assert.equal(session.findInput('r1')?.status, 'completed');
});

test('one advancer at a time, and return wakes and releases exactly once', async t => {
  const protocol = new PendingProtocol();
  const area = space(t, gen(), protocol);
  const session = area.session;
  const submission = await session.submit('r1', 'go');
  await bounded(protocol.started.promise);
  const watch = session.watch({ requestId: 'r1' });
  await eventOf(watch);
  const pending = watch.next();
  await assert.rejects(bounded(watch.next()), code('invalid-watch-call', 409));
  // The refusal does not release the original observation.
  assert.equal(session.watchers.size, 1);
  const seq = session.journal.seq;
  session.commitBatch([{ id: 'probe:after-refusal', value: { at: 1 } }]);
  assert.equal(session.journal.seq, seq + 1);
  // return() releases the observation and wakes the pending call as done.
  assert.deepEqual(await bounded(watch.return()), { done: true, value: undefined });
  assert.equal(session.watchers.size, 0);
  const woken = await bounded(pending);
  assert.equal(woken.done === true || woken.value !== undefined, true);
  // A second return is idempotent and asks nothing.
  const reads = area.reads();
  assert.deepEqual(await bounded(watch.return()), { done: true, value: undefined });
  assert.equal(area.reads(), reads);
  await exhausted(watch);
  protocol.release();
  assert.equal((await bounded(submission.wait())).status, 'completed');
});

test('a return inside a delivery callback releases the observation and withholds the result', async t => {
  let watch: WatchInputStream | null = null;
  let asked = 0;
  const closeAt = 2;
  const area = space(t, gen(), new FakeProtocol({ text: 'answer' }), {
    authorize: access => {
      if (access.action === 'read' && (asked += 1) === closeAt) void watch?.return();
      return true;
    },
  });
  const session = area.session;
  await completed(session);
  const stream = session.watch({ requestId: 'r1' });
  watch = stream;
  await exhausted(stream);
  assert.equal(session.watchers.size, 0);
  assert.equal(asked, closeAt);
  const reads = area.reads();
  assert.deepEqual(await bounded(stream.next()), { done: true, value: undefined });
  assert.equal(area.reads(), reads);
});

test('a commit made by a delivery callback queues behind the current item', async t => {
  let session!: Session;
  let armed = false;
  const protocol = new PendingProtocol();
  const area = space(t, gen(), protocol, {
    authorize: access => {
      if (armed && access.action === 'read') {
        armed = false;
        // A real append while this item is being built: it must become its own
        // later notice instead of being spliced into the item being delivered.
        session.commitBatch([{ id: 'probe:reentrant', value: { at: 'callback' } }]);
      }
      return true;
    },
  });
  session = area.session;
  const submission = await session.submit('r1', 'go');
  await bounded(protocol.started.promise);
  const fixed = session.journal.seq;
  const watch = session.watch({ requestId: 'r1' });
  armed = true;
  const initial = await eventOf(watch);
  assert.deepEqual([initial.type, initial.input.commitSeq], ['snapshot', fixed]);
  assert.equal(session.journal.seq, fixed + 1);
  // The reentrant commit is inside the same business stage, so it owes nothing.
  protocol.release();
  const events = await drain(watch);
  assert.deepEqual(events.map(event => event.type), ['progress', 'progress', 'result']);
  assert.ok(events.every(event => event.input.commitSeq !== fixed + 1));
  assert.equal(events.at(-1)?.input.status, 'completed');
  await exhausted(watch);
  await bounded(submission.wait());
});

test('the material body budget counts the temporary copies one delivery retains', async t => {
  // Each prepared snapshot is saved by reference, so a delivery retains its raw
  // artifact bytes and one decoded value. Half the budget plus that value still
  // fits; two independent bodies no longer do.
  const size = 300 * 1024;
  const padded = defineTool({
    name: 'work', description: 'Work.', parameters: PARAMETERS, sources: ['original'],
    parse: value => ({ ...(value as Record<string, unknown>), pad: 'x'.repeat(size) }),
    execute: args => args,
  });
  const scripted = (argumentsOf: () => string[]) => new ScriptedProtocol([
    { toolCalls: argumentsOf().map((args, index) => ({ id: `c${String(index)}`, name: 'work', arguments: args })) },
    { text: 'output' },
  ]);
  for (const [label, argumentsOf, expected] of [
    ['one body', () => ['{"value":"0"}'], null],
    ['two bodies', () => ['{"value":"0"}', '{"value":"1"}'], 'slow-observer'],
    // Content-addressed arguments let several callRefs share one saved body:
    // that body is one raw artifact and one decoded value for the delivery.
    ['one shared body', () => ['{"value":"same"}', '{"value":"same"}'], null],
  ] as const) {
    const area = space(t, chat(['work']), scripted(argumentsOf), { tools: [padded] });
    const session = area.session;
    await completed(session);
    const prepared = [...session.journal.records.entries()]
      .filter(([id]) => id.startsWith('call:'))
      .map(([, value]) => (value as { prepared: unknown }).prepared);
    assert.equal(prepared.length, argumentsOf().length);
    assert.ok(prepared.every(value => Object.hasOwn(value as object, 'preparedRef')));
    assert.equal(new Set(prepared.map(value => (value as { preparedRef: string }).preparedRef)).size,
      label === 'one shared body' ? 1 : argumentsOf().length);
    const watch = session.watch({ requestId: 'r1' });
    if (expected === null) {
      const events = await drain(watch);
      assert.deepEqual(events.map(event => event.type), ['snapshot', 'result'], label);
      assert.equal(events[0].input.output, 'output');
      await exhausted(watch);
    } else {
      // Over budget drops the whole undelivered item and ends this observation;
      // the committed business result is untouched and still readable.
      await assert.rejects(bounded(watch.next()), code(expected, 503));
      await exhausted(watch);
      assert.equal(session.findInput('r1')?.output, 'output');
    }
    assert.equal(session.watchers.size, 0);
  }
});

test('a cold open reports the persisted input state and executes nothing', async t => {
  const area = space(t, chat(['work']), new ScriptedProtocol([
    { toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"cold"}' }] },
    { text: 'output' },
  ]), { tools: [work()] });
  await completed(area.session);
  const before = area.bytes(area.session);
  await bounded(area.server.close());
  const reopened = new FakeProtocol();
  const cold = area.cold(reopened);
  const watch = cold.session.watch({ requestId: 'r1' });
  const events = await drain(watch);
  assert.deepEqual(events.map(event => event.type), ['snapshot', 'result']);
  assert.deepEqual([events[0].input.status, events[0].input.output], ['completed', 'output']);
  assert.deepEqual(events[1].input, events[0].input);
  await exhausted(watch);
  // No provider call, no Journal byte and no driver behind this read.
  assert.equal(reopened.calls, 0);
  assert.deepEqual(area.bytes(cold.session), before);
  assert.equal(cold.session.watchers.size, 0);
});

test('a rejected append publishes no notice and leaves the observation intact', async t => {
  const area = space(t, gen(), new FakeProtocol({ text: 'answer' }));
  const session = area.session;
  await completed(session);
  const watch = session.watch({ requestId: 'r1' });
  await eventOf(watch);
  const seq = session.journal.seq;
  const before = area.bytes(session);
  // A write the Journal refuses before it commits anything: the batch never
  // becomes a fact, so no success notice exists for it to publish.
  assert.throws(() => session.commitBatch([{ id: 'not a valid id', value: { at: 1 } }]), code('invalid-change', 400));
  assert.equal(session.journal.seq, seq);
  assert.deepEqual(area.bytes(session), before);
  assert.equal(session.watchers.size, 1);
  // The observation is untouched: it still owes the result of its own input.
  const terminal = await eventOf(watch);
  assert.deepEqual([terminal.type, terminal.input.status], ['result', 'completed']);
  await exhausted(watch);
  assert.equal(session.watchers.size, 0);
});

test('a main turn delivers its messages in physical order, then the clearing snapshot, then the result', async t => {
  const held = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  const protocol: ProviderProtocol = { async *stream() {
    held.resolve();
    await release.promise;
    yield result('answer');
  } };
  const area = space(t, chat([]), protocol);
  const session = area.session;
  const submission = await session.submit('r1', 'go');
  await bounded(held.promise);
  // Registered after the admission batch: its user message is history.
  const watch = session.watch({ requestId: 'r1' });
  const initial = await eventOf(watch);
  assert.deepEqual([initial.type, initial.input.status, initial.input.delivery], ['snapshot', 'working', 'included']);
  assert.equal(typeof initial.input.turnId, 'string');
  assert.equal(initial.partial, null);
  release.resolve();
  const events = await drain(watch);
  // View-only commits (the attempt records) still report the moved head; the
  // settle batch itself is one group: the message, the partial-clearing
  // snapshot and the result all carry the same commit seq.
  const tail = events.slice(-3);
  assert.deepEqual(tail.map(event => event.type), ['message', 'snapshot', 'result']);
  assert.ok(events.slice(0, -3).every(event => event.type === 'snapshot'));
  const seq = tail[0].input.commitSeq;
  assert.ok(tail.every(event => event.input.commitSeq === seq));
  const message = tail[0].message;
  assert.ok(message !== undefined);
  assert.deepEqual([message.role, message.content], ['assistant', 'answer']);
  // The admission user message is this watcher's history, never replayed.
  assert.ok(events.filter(event => event.type === 'message').every(event => event.message?.role === 'assistant'));
  assert.deepEqual([tail[1].partial, 'partial' in tail[2]], [null, false]);
  // The DTO is exactly the public history projection of that physical index.
  assert.deepEqual(message, session.messages().messages.find(item => item.index === message.index));
  await exhausted(watch);
  assert.equal(session.watchers.size, 0);
  assert.equal((await bounded(submission.wait())).status, 'completed');
});

test('one claim batch delivers its messages in physical order, and each steer keeps its own view', async t => {
  const held = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  let steps = 0;
  const protocol: ProviderProtocol = { async *stream() {
    if (++steps === 1) { held.resolve(); await release.promise; yield result('candidate'); }
    else yield result('shared');
  } };
  const area = space(t, chat([]), protocol);
  const session = area.session;
  const owner = await session.submit('r1', 'go');
  await bounded(held.promise);
  const first = await session.submit('s1', 'first', { mode: 'steer' });
  const second = await session.submit('s2', 'second', { mode: 'steer' });
  const watchers = [session.watch({ requestId: 's1' }), session.watch({ requestId: 's2' })];
  for (const watch of watchers) {
    const queued = await eventOf(watch);
    assert.deepEqual([queued.input.delivery, queued.input.progress], ['queued', { phase: 'queued' }]);
  }
  release.resolve();
  // Each steer watcher receives the whole claim batch's turn messages in
  // physical order, but always under its own input view.
  const own = async (watch: AsyncIterableIterator<WatchInputEvent>, requestId: string): Promise<void> => {
    const one = await eventOf(watch);
    const two = await eventOf(watch);
    assert.deepEqual([one.type, two.type], ['message', 'message']);
    assert.deepEqual([one.message?.content, two.message?.content], ['first', 'second']);
    assert.ok(one.message!.index < two.message!.index);
    assert.deepEqual([one.message?.requestId, two.message?.requestId], ['s1', 's2']);
    const snapshot = await eventOf(watch);
    assert.deepEqual([snapshot.type, snapshot.input.requestId, snapshot.input.delivery], ['snapshot', requestId, 'included']);
    assert.equal(one.input.commitSeq, two.input.commitSeq);
    assert.equal(one.input.commitSeq, snapshot.input.commitSeq);
  };
  await own(watchers[0], 's1');
  await own(watchers[1], 's2');
  await Promise.all([bounded(owner.wait()), bounded(first.wait()), bounded(second.wait())]);
  await bounded(session.whenIdle());
  for (const watch of watchers) {
    const shared = await drain(watch);
    assert.deepEqual(shared.slice(-3).map(event => event.type), ['message', 'snapshot', 'result']);
    assert.ok(shared.slice(0, -3).every(event => event.type === 'snapshot'));
    await exhausted(watch);
  }
  assert.equal(session.watchers.size, 0);
});

test('each message authorizes its own prefix closure, and a revoked source withholds the rest', async t => {
  let denySource: string | null = null;
  const held = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  let steps = 0;
  const protocol: ProviderProtocol = { async *stream() {
    if (++steps === 1) { held.resolve(); await release.promise; yield call('work', { value: 'a' }); return; }
    yield result('done');
  } };
  const area = space(t, chat(['work']), protocol, {
    tools: [work()],
    authorize: access => !(denySource !== null && access.action === 'read' && access.sources?.includes(denySource)),
  });
  const session = area.session;
  const submission = await session.submit('r1', 'go');
  await bounded(held.promise);
  const watch = session.watch({ requestId: 'r1' });
  await eventOf(watch);
  release.resolve();
  // The declaration message's prefix closure authorizes the call's prepared
  // material through its original source; the view-only attempt batches in
  // between deliver as plain snapshots.
  const decl = await nextItem(watch);
  assert.deepEqual([decl.type, decl.message?.role], ['message', 'assistant']);
  assert.equal((await eventOf(watch)).type, 'snapshot');
  assert.ok(area.accesses.some(access => access.action === 'read' && access.sources?.includes('original')));
  assert.deepEqual(decl.message, session.messages().messages.find(item => item.index === decl.message!.index));
  const receipt = await nextItem(watch);
  assert.deepEqual([receipt.type, receipt.message?.role, receipt.message?.name], ['message', 'tool', 'work']);
  assert.equal(typeof receipt.message?.callRef, 'string');
  assert.equal((await eventOf(watch)).type, 'snapshot');
  assert.deepEqual(receipt.message, session.messages().messages.find(item => item.index === receipt.message!.index));
  // The drive finishes before the revocation: afterwards only deliveries and
  // view-only notices remain, so any byte movement would be the observer's.
  await bounded(submission.wait());
  // Revoking the original source withholds the final message and its result;
  // the view-only snapshots in between still deliver.
  denySource = 'original';
  const before = area.bytes(session);
  await assert.rejects((async () => { for (;;) await eventOf(watch); })(), code('forbidden', 403));
  assert.deepEqual(area.bytes(session), before);
  await exhausted(watch);
  assert.equal(session.watchers.size, 0);
  // The observation's refusal changed no committed fact; a normal read with
  // the source restored still delivers the completed output.
  denySource = null;
  assert.equal(session.findInput('r1')?.status, 'completed');
});

test('a child conversation message never reaches the input watcher', async t => {
  const childRelease = Promise.withResolvers<void>();
  t.after(() => childRelease.resolve());
  let main = 0;
  let kid = 0;
  const protocol: ProviderProtocol = { async *stream(request) {
    if (request.payload.messages[0].content.includes('Child.')) {
      kid += 1;
      if (kid === 1) { yield call('work', { value: 'child secret' }); return; }
      await childRelease.promise;
      yield call('end', { answer: 'done' });
      return;
    }
    main += 1;
    if (main === 1) { yield call('conversation_create', { key: 'kid', target: 'worker' }); return; }
    if (main === 2) { yield call('conversation_observe', { wait: true }); return; }
    yield result('shared');
  } };
  const channel = defineInteractiveChannel({
    name: 'chat', version: 'birth-v1', model: 'prov/text', instructions: 'Main.', tools: ['work'],
    delegation: { maxGeneration: 1, maxChildren: 2, targets: { worker: { model: 'prov/text', instructions: 'Child.', tools: ['work'], end: END } } },
  });
  const area = space(t, channel, protocol, { tools: [work()] });
  const session = area.session;
  const submission = await session.submit('r1', 'go');
  // The main turn is parked on the observe(wait) while the child's own
  // message is already committed.
  await bounded(until(() => [...session.journal.records.values()].some(value => {
    const content = (value as { content?: unknown })?.content;
    return typeof content === 'string' && content.includes('child secret');
  })));
  const watch = session.watch({ requestId: 'r1' });
  assert.equal((await eventOf(watch)).type, 'snapshot');
  childRelease.resolve();
  const events = await drain(watch);
  const messages = events.filter(event => event.type === 'message').map(event => event.message!);
  assert.ok(messages.length > 0);
  // Nothing from the child conversation, and every message is exactly the
  // public main-history projection of its physical index.
  const page = session.messages().messages;
  assert.ok(messages.every(message => message.content !== 'child secret'));
  assert.ok(messages.every(message => {
    const expected = page.find(item => item.index === message.index);
    return expected !== undefined && message.role === expected.role && message.content === expected.content;
  }));
  assert.equal(events.at(-1)?.type, 'result');
  await exhausted(watch);
  assert.equal(session.watchers.size, 0);
  assert.equal((await bounded(submission.wait())).status, 'completed');
});

test('the notice budget counts the whole message group and overflow drops it', async t => {
  let session!: Session;
  let armed = false;
  const held = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  const protocol: ProviderProtocol = { async *stream() {
    held.resolve();
    await release.promise;
    yield result('answer');
  } };
  const area = space(t, chat([]), protocol, { authorize: access => {
    if (armed && access.action === 'read') {
      armed = false;
      // Thirty-two real commits while the message item is being delivered:
      // the whole group is dropped, the writes all succeed.
      for (let index = 0; index < 32; index += 1) {
        session.commitBatch([{ id: `probe:${String(index)}`, value: { at: index } }]);
      }
    }
    return true;
  } });
  session = area.session;
  const submission = await session.submit('r1', 'go');
  await bounded(held.promise);
  const watch = session.watch({ requestId: 'r1' });
  await eventOf(watch);
  armed = true;
  release.resolve();
  await assert.rejects(bounded(watch.next()), code('slow-observer', 503));
  assert.equal(session.watchers.size, 0);
  await exhausted(watch);
  assert.equal((await bounded(submission.wait())).status, 'completed');
  assert.equal(session.findInput('r1')?.output, 'answer');
});

test('the body budget counts a message prefix closure materialization', async t => {
  const size = 300 * 1024;
  const padded = defineTool({
    name: 'work', description: 'Work.', parameters: PARAMETERS, sources: ['original'],
    parse: value => ({ ...(value as Record<string, unknown>), pad: 'x'.repeat(size) }),
    execute: args => args,
  });
  for (const [calls, expected] of [[1, null], [2, 'slow-observer']] as const) {
    const held = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    t.after(() => release.resolve());
    let steps = 0;
    const protocol: ProviderProtocol = { async *stream() {
      steps += 1;
      if (steps === 1) {
        held.resolve();
        await release.promise;
        yield { type: 'result', text: '', stop: 'tools', toolCalls: Array.from({ length: calls }, (_, at) => (
          { id: `c${String(at)}`, name: 'work', arguments: JSON.stringify({ value: String(at) }) }
        )) };
        return;
      }
      yield result('output');
    } };
    const area = space(t, chat(['work']), protocol, { tools: [padded] });
    const session = area.session;
    const submission = await session.submit('r1', 'go');
    await bounded(held.promise);
    const watch = session.watch({ requestId: 'r1' });
    await eventOf(watch);
    release.resolve();
    if (expected === null) {
      // One body: its raw artifact and decoded value stay under the budget.
      const decl = await nextItem(watch);
      assert.deepEqual([decl.type, decl.message?.role], ['message', 'assistant']);
      const rest = await drain(watch);
      const types = rest.map(event => event.type);
      assert.deepEqual(types.filter(kind => kind !== 'snapshot'), ['message', 'message', 'result']);
      assert.deepEqual(rest.slice(-3).map(event => event.type), ['message', 'snapshot', 'result']);
      assert.equal(rest.at(-1)?.input.output, 'output');
      await exhausted(watch);
    } else {
      // View-only snapshots deliver; the declaration message materializes
      // both bodies and pushes the retained copies over 1 MiB.
      await assert.rejects((async () => { for (;;) await eventOf(watch); })(), code(expected, 503));
      await exhausted(watch);
      assert.equal(session.watchers.size, 0);
    }
    assert.equal((await bounded(submission.wait())).status, 'completed');
    assert.equal(session.findInput('r1')?.output, 'output');
  }
});

test('a commit during a message delivery queues behind the whole group', async t => {
  let session!: Session;
  let armed = false;
  const held = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  const protocol: ProviderProtocol = { async *stream() {
    held.resolve();
    await release.promise;
    yield result('answer');
  } };
  const area = space(t, chat([]), protocol, { authorize: access => {
    if (armed && access.action === 'read') {
      armed = false;
      // A real append while the message item is being delivered: it must not
      // split the settle group.
      session.commitBatch([{ id: 'probe:reentrant', value: { at: 'callback' } }]);
    }
    return true;
  } });
  session = area.session;
  const submission = await session.submit('r1', 'go');
  await bounded(held.promise);
  const watch = session.watch({ requestId: 'r1' });
  await eventOf(watch);
  armed = true;
  release.resolve();
  const events = await drain(watch);
  const tail = events.slice(-3);
  assert.deepEqual(tail.map(event => event.type), ['message', 'snapshot', 'result']);
  assert.ok(events.slice(0, -3).every(event => event.type === 'snapshot'));
  const seq = tail[0].input.commitSeq;
  assert.ok(tail.every(event => event.input.commitSeq === seq));
  await exhausted(watch);
  assert.equal(session.watchers.size, 0);
  assert.equal((await bounded(submission.wait())).status, 'completed');
});

for (const outcome of ['return', 'close'] as const) {
  test(`a ${outcome} inside a message delivery releases the observation and withholds the item`, async t => {
    let watch: WatchInputStream | null = null;
    let armed = false;
    const held = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    t.after(() => release.resolve());
    const protocol: ProviderProtocol = { async *stream() {
      held.resolve();
      await release.promise;
      yield result('answer');
    } };
    let session!: Session;
    const area = space(t, chat([]), protocol, { authorize: access => {
      if (armed && access.action === 'read') {
        armed = false;
        if (outcome === 'return') void watch?.return();
        else void session.close();
      }
      return true;
    } });
    session = area.session;
    const submission = await session.submit('r1', 'go');
    await bounded(held.promise);
    const stream = session.watch({ requestId: 'r1' });
    watch = stream;
    assert.equal((await eventOf(stream)).type, 'snapshot');
    armed = true;
    release.resolve();
    if (outcome === 'return') {
      await exhausted(stream);
      assert.equal(session.watchers.size, 0);
      assert.equal((await bounded(submission.wait())).status, 'completed');
    } else {
      await assert.rejects(bounded(stream.next()), code('session-closed', 503));
      await exhausted(stream);
    }
  });
}