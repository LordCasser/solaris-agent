/** F11 watch tool metadata: one notice delivers its activity, then its tools.

    Every case drives the real public Session handle over a real server: the
    initial snapshot and the tools of the fixed path, the changed call ids of
    each later notice, the group ordering, the per-item authorization and the
    ways a group is released or dropped. Tool items never repeat the activity
    view, never let a later notice split a group and never read a tool body.

    Two cases append a writer-shaped call batch through the session's own
    business boundary (`appendBusiness`). That is the only way to observe a
    legal same-batch original order of call records; each such append is marked
    in place.
*/
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { copyFileSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import {
  createAgentServer, defineInteractiveChannel, defineLoopChannel, defineTool, defineWorkflowChannel, ServiceError,
} from '../src/index.js';
import type { WatchEvent } from '../src/index.js';
import type { ToolEvent } from '../src/core/surface/toolEvents.js';
import { digestOf } from '../src/core/tool/evidence.js';
import type { WatchActivityEvent, WatchStream } from '../src/session/watch.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { FakeProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;

const PARAMETERS = { type: 'object', properties: { value: { type: 'string' } } };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const HOUR_MS = 3600000;
const START = '2026-01-01T10:00:00.000Z';
const MARKER = `{"argumentsRef":"${'a'.repeat(64)}","bytes":3}`;

const chat = (tools: readonly string[] = []) => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools });
const work = (name = 'work'): ToolDefinition => defineTool({
  name, description: 'Work.', parameters: PARAMETERS, execute: args => args,
});

const result = (text = 'done'): ModelEvent => ({ type: 'result', text, stop: 'stop' });
const call = (name: string, args: unknown = {}): ModelEvent => ({
  type: 'result', text: '', stop: 'tools',
  toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }],
});
const end = (): ModelEvent => call('end', { answer: 'done' });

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

async function bounded<T>(workPromise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([workPromise, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('watch tools test exceeded 3s')), 3000);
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

/** One real server, one real session, and an optional committed-image copy. */
function space(t: TestContext, channel: Channel, protocol: ProviderProtocol, options: {
  tools?: readonly ToolDefinition[];
  authorize?: Authorize;
} = {}) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-session-watch-tools-'));
  const servers: Server[] = [];
  const sessionId = randomUUID();
  // The installed principal stays the same object, so a test can rewrite it.
  const principal: { namespace: string; id: string } = { ...PRINCIPAL };
  const accesses: Access[] = [];
  const open = (next: ProviderProtocol = protocol, volume = dataDir) => {
    const server = createAgentServer({
      dataDir: volume,
      channels: [channel],
      providers: [{ ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens: 8192, maxOutputTokens: 200 }] }],
      registeredTools: options.tools ?? [],
      authorize: (access) => {
        accesses.push(access);
        return options.authorize === undefined ? true : options.authorize(access);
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
    crash: (next: ProviderProtocol) => {
      // Copy only the real committed Journal as a process-loss image.
      const volume = mkdtempSync(join(tmpdir(), 'solaris-session-watch-tools-crash-'));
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

/** Read one item; the caller knows which kind the group owes next. */
async function next(watch: AsyncIterableIterator<WatchEvent>): Promise<WatchEvent> {
  return (await bounded(watch.next())).value as WatchEvent;
}

async function activityOf(watch: AsyncIterableIterator<WatchEvent>): Promise<WatchActivityEvent> {
  const event = await next(watch);
  assert.notEqual(event.type, 'tool');
  return event as WatchActivityEvent;
}

async function toolOf(watch: AsyncIterableIterator<WatchEvent>): Promise<ToolEvent> {
  const event = await next(watch);
  assert.equal(event.type, 'tool');
  return event as ToolEvent;
}

/** One delivered notice: its activity item and the tool items it owed. */
type Group = { activity: WatchActivityEvent; tools: ToolEvent[] };

/** The activity item of one notice, then exactly its own `count` tool items. */
async function groupOf(watch: AsyncIterableIterator<WatchEvent>, count: number): Promise<Group> {
  const activity = await activityOf(watch);
  const tools: ToolEvent[] = [];
  for (let index = 0; index < count; index += 1) {
    const tool = await toolOf(watch);
    // A later notice can never insert its own tool between this group's items.
    assert.equal(tool.commitSeq, activity.commitSeq);
    tools.push(tool);
  }
  return { activity, tools };
}

/** Deliver every item through the current commit, grouping tools by notice.

    A completed turn's last notice changes no call record, so its activity item
    ends the drain and no owed tool item is left behind. */
async function drain(watch: AsyncIterableIterator<WatchEvent>, session: Session): Promise<Group[]> {
  const groups: Group[] = [];
  for (;;) {
    const event = await next(watch);
    if (event.type !== 'tool') {
      groups.push({ activity: event as WatchActivityEvent, tools: [] });
      if (event.commitSeq === session.journal.seq) return groups;
      continue;
    }
    const group = groups.at(-1);
    assert.ok(group !== undefined);
    assert.equal(event.commitSeq, group.activity.commitSeq);
    group.tools.push(event);
  }
}

/** The fixed path's committed call refs in first-insertion order. */
function callRefs(session: Session): string[] {
  return [...session.journal.records.keys()].filter(key => key.startsWith('call:')).map(key => key.slice('call:'.length));
}

/** The first commit that published a call record: the notice owed tool items. */
function firstCallSeq(session: Session): number {
  for (let seq = 1; seq <= session.journal.seq; seq += 1) {
    if ([...session.journal.snapshot({ untilSeq: seq }).keys()].some(key => key.startsWith('call:'))) return seq;
  }
  throw new Error('no call was ever committed');
}

/** The writer's own call record shape, for one controlled legal batch. */
function callRecord(ref: string, turnId: string, requestId: string, extra: object = {}): { id: string; value: object } {
  return { id: `call:${ref}`, value: { callRef: ref, name: 'probe', status: 'running', turnId, requestId, rawArguments: '{"q":"x"}', prepared: null, ...extra } };
}

test('the initial snapshot is followed by the fixed path calls in first-insertion order', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [
      { id: '1', name: 'work', arguments: JSON.stringify({ value: 'a' }) },
      { id: '2', name: 'work', arguments: JSON.stringify({ value: 'b' }) },
    ] },
    { text: 'done' },
  ]);
  const area = space(t, chat(['work']), protocol, { tools: [work()] });
  const session = area.session;
  await completed(session, 'go', 'r1');
  const ordered = callRefs(session);
  assert.equal(ordered.length, 2);
  const watch = session.watch();
  const { activity, tools } = await groupOf(watch, ordered.length);
  assert.equal(activity.type, 'snapshot');
  assert.equal(activity.commitSeq, session.journal.seq);
  assert.deepEqual(activity.partials, []);
  const turnId = activity.conversations[0].turnId;
  assert.equal(typeof turnId, 'string');
  // Original identity, exactly the eleven metadata fields and no body.
  assert.deepEqual(Object.keys(tools[0]).sort(), ['argsDigest', 'callRef', 'commitSeq', 'conversationId',
    'finishedAt', 'name', 'sessionId', 'startedAt', 'status', 'turnId', 'type']);
  assert.deepEqual(tools.map(tool => tool.callRef), ordered);
  assert.deepEqual(tools.map(tool => [tool.type, tool.sessionId, tool.commitSeq, tool.conversationId, tool.turnId]),
    tools.map(() => ['tool', session.sessionId, session.journal.seq, 'main', turnId]));
  assert.deepEqual(tools.map(tool => [tool.name, tool.status]), [['work', 'completed'], ['work', 'completed']]);
  // The digest addresses the saved raw text; nothing here parses it.
  assert.deepEqual(tools.map(tool => tool.argsDigest),
    [digestOf(JSON.stringify({ value: 'a' })), digestOf(JSON.stringify({ value: 'b' }))]);
  // The writer saved no call instants: the projection never invents a clock.
  assert.deepEqual(tools.map(tool => [tool.startedAt, tool.finishedAt]), [[null, null], [null, null]]);
  await watch.return();
});

test('a later notice hands over only its own call records, in the batch order', async t => {
  const area = space(t, chat(), new FakeProtocol());
  const session = area.session;
  await completed(session, 'go', 'r1');
  const watch = session.watch();
  const initial = await activityOf(watch);
  assert.deepEqual(initial.conversations.map(row => row.conversationId), ['main']);
  const turnId = initial.conversations[0].turnId as string;
  // One writer-shaped business batch: the batch's own original order is what
  // the notice repeats, and the marker text stays an address, not a digest
  // input. This append is the only internal write in this file.
  session.appendBusiness([
    callRecord('probe-a', turnId, 'r1', { rawArguments: '{"q":"a"}' }),
    callRecord('probe-b', turnId, 'r1', { rawArguments: '{"q":"b"}' }),
    callRecord('probe-marker', turnId, 'r1', { rawArguments: MARKER }),
  ]);
  const added = session.journal.seq;
  const group = await groupOf(watch, 3);
  assert.equal(group.activity.type, 'activity');
  assert.equal(group.activity.commitSeq, added);
  assert.deepEqual(group.tools.map(tool => tool.callRef), ['probe-a', 'probe-b', 'probe-marker']);
  assert.deepEqual(group.tools.map(tool => tool.status), ['unknown', 'unknown', 'unknown']);
  assert.deepEqual(group.tools.map(tool => tool.argsDigest), [digestOf('{"q":"a"}'), digestOf('{"q":"b"}'), null]);
  assert.deepEqual(group.tools.map(tool => [tool.startedAt, tool.finishedAt]), [[null, null], [null, null], [null, null]]);
  await watch.return();
});

test('a commit made by an activity read callback queues behind the whole group', async t => {
  let session!: Session;
  let armed = false;
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"a"}' }] }, { text: 'done' }]);
  const area = space(t, chat(['work']), protocol, {
    tools: [work()],
    authorize: access => {
      // This real append happens while the notice that carries the call is
      // being read: it must queue behind that notice's own tool item.
      if (armed && access.action === 'read') {
        armed = false;
        session.commitBatch([{ id: 'probe:reentrant', value: { at: 'callback' } }]);
      }
      return true;
    },
  });
  session = area.session;
  const watch = session.watch();
  const initial = await activityOf(watch);
  assert.equal(initial.type, 'snapshot');
  await completed(session, 'go', 'r1');
  const callSeq = firstCallSeq(session);
  // Arm exactly one notice early: the next activity item is the one that
  // published the call record.
  let seen = initial.commitSeq;
  for (;;) {
    if (seen + 1 === callSeq) armed = true;
    const event = await next(watch);
    seen = event.commitSeq;
    if (seen === callSeq) {
      assert.notEqual(event.type, 'tool');
      break;
    }
  }
  const tool = await toolOf(watch);
  assert.equal(tool.commitSeq, callSeq);
  // Everything queued behind that notice still arrives as its own later
  // group: the callback's own batch is the last one, never inside the group.
  const later = await drain(watch, session);
  assert.ok(later.length > 0);
  assert.ok(later.every(group => group.activity.commitSeq > callSeq));
  assert.equal(later.at(-1)?.activity.commitSeq, session.journal.seq);
  assert.equal(session.watchers.size, 1);
  await watch.return();
});

test('every activity and tool item asks the host twice with no tool, model or source', async t => {
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"a"}' }] }, { text: 'done' }]);
  const area = space(t, chat(['work']), protocol, { tools: [work()] });
  await completed(area.session, 'go', 'r1');
  const watch = area.session.watch();
  const baseline = area.reads();
  const mark = area.accesses.length;
  await activityOf(watch);
  assert.equal(area.reads(), baseline + 2);
  await toolOf(watch);
  assert.equal(area.reads(), baseline + 4);
  assert.ok(area.accesses.slice(mark).every(access => access.action !== 'read'
    || (access.tool === undefined && access.model === undefined && access.sources?.length === 0)));
  await watch.return();
});

test('a denial on the second read of a tool item publishes no tool and ends only the watch', async t => {
  let asked = 0;
  let denyAt = 0;
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"a"}' }] }, { text: 'done' }]);
  const area = space(t, chat(['work']), protocol, {
    tools: [work()],
    authorize: access => (access.action !== 'read' ? true : (asked += 1) !== denyAt),
  });
  const session = area.session;
  await completed(session, 'go', 'r1');
  denyAt = area.reads() + 4;
  const watch = session.watch();
  await activityOf(watch);
  await assert.rejects(bounded(watch.next()), code('forbidden', 403));
  assert.equal(asked, denyAt);
  assert.equal(session.watchers.size, 0);
  // Only the observer ended: the session's own writes keep succeeding.
  const seq = session.journal.seq;
  session.commitBatch([{ id: 'probe:after', value: { at: 1 } }]);
  assert.equal(session.journal.seq, seq + 1);
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
});

test('an unavailable decision on a tool read ends the watch without publishing it', async t => {
  let asked = 0;
  let unknownAt = 0;
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"a"}' }] }, { text: 'done' }]);
  const area = space(t, chat(['work']), protocol, {
    tools: [work()],
    authorize: access => {
      if (access.action !== 'read') return true;
      asked += 1;
      return asked === unknownAt ? null : true;
    },
  });
  const session = area.session;
  await completed(session, 'go', 'r1');
  unknownAt = area.reads() + 4;
  const watch = session.watch();
  await activityOf(watch);
  await assert.rejects(bounded(watch.next()), code('authorization-unavailable', 503));
  assert.equal(asked, unknownAt);
  assert.equal(session.watchers.size, 0);
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
});

test('a rewritten principal between the activity item and its tool ends the watch', async t => {
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"a"}' }] }, { text: 'done' }]);
  const area = space(t, chat(['work']), protocol, { tools: [work()] });
  await completed(area.session, 'go', 'r1');
  const watch = area.session.watch();
  await activityOf(watch);
  area.principal.id = 'mallory';
  await assert.rejects(bounded(watch.next()), code('forbidden', 403));
  assert.equal(area.session.watchers.size, 0);
});

test('a close inside a tool read wins over the same callback throwing', async t => {
  let asked = 0;
  let closeAt = 0;
  let closing: Promise<void> | null = null;
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"a"}' }] }, { text: 'done' }]);
  const area = space(t, chat(['work']), protocol, {
    tools: [work()],
    authorize: access => {
      if (access.action === 'read' && (asked += 1) === closeAt) {
        // The release happens first; its reason must win over this failure.
        closing = area.session.close();
        throw new Error('host blew up after close');
      }
      return true;
    },
  });
  const session = area.session;
  await completed(session, 'go', 'r1');
  closeAt = area.reads() + 3;
  const watch = session.watch();
  await activityOf(watch);
  await assert.rejects(bounded(watch.next()), code('session-closed', 503));
  assert.ok(closing !== null);
  await bounded(closing);
  assert.equal(session.watchers.size, 0);
  assert.equal(asked, closeAt);
});

test('a return inside a tool read wakes as done and never publishes the tool', async t => {
  let asked = 0;
  let returnAt = 0;
  let watch: WatchStream | null = null;
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"a"}' }] }, { text: 'done' }]);
  const area = space(t, chat(['work']), protocol, {
    tools: [work()],
    authorize: access => {
      if (access.action === 'read' && (asked += 1) === returnAt) void watch?.return();
      return true;
    },
  });
  const session = area.session;
  await completed(session, 'go', 'r1');
  returnAt = area.reads() + 3;
  const stream = session.watch();
  watch = stream;
  await activityOf(stream);
  assert.deepEqual(await bounded(stream.next()), { done: true, value: undefined });
  assert.equal(session.watchers.size, 0);
  assert.equal(asked, returnAt);
  const reads = area.reads();
  assert.deepEqual(await bounded(stream.next()), { done: true, value: undefined });
  assert.equal(area.reads(), reads);
});

test('an extra next while the group waits for its next notice is refused and keeps the group', async t => {
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"a"}' }] }, { text: 'done' }]);
  const area = space(t, chat(['work']), protocol, { tools: [work()] });
  const session = area.session;
  await completed(session, 'go', 'r1');
  const watch = session.watch();
  const group = await groupOf(watch, 1);
  assert.equal(group.tools[0].commitSeq, group.activity.commitSeq);
  const pending = watch.next();
  await assert.rejects(bounded(watch.next()), code('invalid-watch-call', 409));
  assert.equal(session.watchers.size, 1);
  session.commitBatch([{ id: 'probe:one', value: { at: 1 } }]);
  assert.equal((await bounded(pending)).value?.commitSeq, session.journal.seq);
  await watch.return();
});

test('for-await break inside a tool group releases the observation', async t => {
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"a"}' }] }, { text: 'done' }]);
  const area = space(t, chat(['work']), protocol, { tools: [work()] });
  const session = area.session;
  await completed(session, 'go', 'r1');
  const seen: WatchEvent[] = [];
  for await (const event of session.watch()) {
    seen.push(event);
    // Stop inside the initial group: its activity item then its first tool.
    if (seen.length === 2) break;
  }
  assert.deepEqual(seen.map(event => event.type), ['snapshot', 'tool']);
  assert.equal(session.watchers.size, 0);
  const seq = session.journal.seq;
  session.commitBatch([{ id: 'probe:plain', value: { at: 2 } }]);
  assert.equal(session.journal.seq, seq + 1);
});

test('the 33rd notice overflows in the middle of a current tool group', async t => {
  let session!: Session;
  let armed = false;
  const protocol = new ScriptedProtocol([
    { toolCalls: [
      { id: '1', name: 'work', arguments: '{"value":"a"}' },
      { id: '2', name: 'work', arguments: '{"value":"b"}' },
    ] },
    { text: 'done' },
  ]);
  const area = space(t, chat(['work']), protocol, {
    tools: [work()],
    authorize: access => {
      if (armed && access.action === 'read') {
        armed = false;
        session.commitBatch([{ id: 'probe:overflow', value: { at: 'callback' } }]);
      }
      return true;
    },
  });
  session = area.session;
  await completed(session, 'go', 'r1');
  const watch = session.watch();
  // The initial group keeps its own notice until its last tool is delivered.
  const initial = await activityOf(watch);
  assert.equal(initial.type, 'snapshot');
  const start = session.journal.seq;
  for (let index = 0; index < 31; index += 1) session.commitBatch([{ id: `probe:${String(index)}`, value: { at: index } }]);
  assert.equal(session.watchers.size, 1);
  // The first tool's own read callback commits the 33rd notice: the whole
  // group is dropped, nothing of it is published and the write still succeeds.
  armed = true;
  await assert.rejects(bounded(watch.next()), code('slow-observer', 503));
  assert.equal(session.watchers.size, 0);
  assert.equal(session.journal.seq, start + 32);
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
});

test('a notice with no tool item releases its budget with its activity delivery', async t => {
  const area = space(t, chat(), new FakeProtocol());
  const session = area.session;
  const watch = session.watch();
  await activityOf(watch);
  // Released at the initial item: 32 queued notices fit, the 33rd overflows.
  for (let index = 0; index < 32; index += 1) session.commitBatch([{ id: `probe:${String(index)}`, value: { at: index } }]);
  assert.equal(session.watchers.size, 1);
  session.commitBatch([{ id: 'probe:overflow', value: { at: 'last' } }]);
  assert.equal(session.watchers.size, 0);
  await assert.rejects(bounded(watch.next()), code('slow-observer', 503));
});

test('the last tool item releases its notice at once, without another next', async t => {
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"a"}' }] }, { text: 'done' }]);
  const area = space(t, chat(['work']), protocol, { tools: [work()] });
  const session = area.session;
  await completed(session, 'go', 'r1');
  const watch = session.watch();
  const group = await groupOf(watch, 1);
  assert.equal(group.tools[0].commitSeq, group.activity.commitSeq);
  // The group's budget is already back: 32 further notices fit exactly.
  for (let index = 0; index < 32; index += 1) session.commitBatch([{ id: `probe:${String(index)}`, value: { at: index } }]);
  assert.equal(session.watchers.size, 1);
  session.commitBatch([{ id: 'probe:overflow', value: { at: 'last' } }]);
  assert.equal(session.watchers.size, 0);
  await assert.rejects(bounded(watch.next()), code('slow-observer', 503));
});

test('a real child tool keeps its own frozen conversation and turn identity', async t => {
  let main = 0;
  let kid = 0;
  const protocol: ProviderProtocol = { async *stream(request) {
    if (request.payload.messages[0].content.includes('Child.')) {
      yield kid++ === 0 ? call('work', { value: 'child' }) : end();
      return;
    }
    main += 1;
    if (main === 1) { yield call('conversation_create', { key: 'kid', target: 'worker' }); return; }
    if (main === 2) { yield call('conversation_observe', { wait: true }); return; }
    yield result('shared');
  } };
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['work'], delegation: {
    maxGeneration: 1, maxChildren: 2, targets: { worker: { model: 'prov/text', instructions: 'Child.', tools: ['work'], end: END } },
  } });
  const area = space(t, channel, protocol, { tools: [work()] });
  const session = area.session;
  await completed(session, 'go', 'r1');
  const watch = session.watch();
  const { activity, tools } = await groupOf(watch, callRefs(session).length);
  assert.equal(activity.type, 'snapshot');
  const child = activity.conversations.find(row => row.generation === 1);
  assert.ok(child !== undefined);
  const childWork = tools.filter(tool => tool.name === 'work');
  assert.equal(childWork.length, 1);
  assert.equal(childWork[0].conversationId, child.conversationId);
  assert.equal(childWork[0].turnId, child.turnId);
  assert.equal(childWork[0].status, 'completed');
  assert.equal(childWork[0].argsDigest, digestOf('{"value":"child"}'));
  // The child's own end call stays with the child, never the main conversation.
  const childEnd = tools.filter(tool => tool.turnId === child.turnId && tool.name === 'end');
  assert.equal(childEnd.length, 1);
  assert.equal(childEnd[0].conversationId, child.conversationId);
  assert.ok(tools.filter(tool => tool.name === 'work').every(tool => tool.conversationId === child.conversationId));
  await watch.return();
});

test('a real workflow root delivers its own investigation tool metadata', async t => {
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', end: END, tools: ['work'] } } },
    initial: () => ({}),
    advance: async (_progress, context) => {
      context.finish(await context.investigate('probe', 'probe', 'go'));
    },
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"root"}' }] }, { toolCalls: [{ id: '2', name: 'end', arguments: '{"answer":"done"}' }] }]);
  const area = space(t, channel, protocol, { tools: [work()] });
  const session = area.session;
  assert.equal((await bounded((await session.submit('r1', 'go')).wait())).status, 'completed');
  await bounded(session.whenIdle());
  const watch = session.watch();
  const { activity, tools } = await groupOf(watch, callRefs(session).length);
  assert.equal(activity.type, 'snapshot');
  const root = activity.conversations.find(row => row.generation === 0);
  assert.ok(root !== undefined);
  const rootWork = tools.filter(tool => tool.name === 'work');
  assert.equal(rootWork.length, 1);
  assert.equal(rootWork[0].conversationId, root.conversationId);
  assert.equal(rootWork[0].turnId, root.turnId);
  assert.equal(rootWork[0].status, 'completed');
  assert.equal(rootWork[0].argsDigest, digestOf('{"value":"root"}'));
  await watch.return();
});

test('a loop watch delivers only the visible round calls, never an old round', async t => {
  const clock = new FakeClock();
  const previous = useClock(clock);
  t.after(() => useClock(previous));
  const channel = defineLoopChannel({
    name: 'tick',
    version: '1',
    intervalMs: HOUR_MS,
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', end: END, tools: ['work'] } } },
    initial: content => ({ question: content }),
    advance: async (_progress, context) => {
      context.finish(await context.investigate('probe', 'probe', 'go'));
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"first"}' }] },
    { toolCalls: [{ id: '2', name: 'end', arguments: '{"answer":"first"}' }] },
    { toolCalls: [{ id: '3', name: 'work', arguments: '{"value":"second"}' }] },
    { toolCalls: [{ id: '4', name: 'end', arguments: '{"answer":"second"}' }] },
  ]);
  const area = space(t, channel, protocol, { tools: [work()] });
  const session = area.session;
  await completed(session, 'daily', 'r1');
  const watch = session.watch();
  // The first round's own two calls are this notice's whole tool group.
  const firstRound = await groupOf(watch, callRefs(session).length);
  const firstId = firstRound.activity.conversations[0].conversationId;
  assert.equal(firstRound.tools.filter(tool => tool.name === 'work').length, 1);
  assert.equal(firstRound.tools.find(tool => tool.name === 'work')?.conversationId, firstId);
  clock.at('2026-01-01T11:00:00.000Z');
  const known = new Set(session.submissions.keys());
  assert.equal(clock.fireDue(), 1);
  await new Promise(resolve => setImmediate(resolve));
  const admitted = [...session.submissions].filter(([requestId]) => !known.has(requestId)).map(([, submission]) => submission);
  assert.equal(admitted.length, 1);
  assert.equal((await bounded(admitted[0].wait())).status, 'completed');
  await bounded(session.whenIdle());
  const later = await drain(watch, session);
  const nextId = later.at(-1)!.activity.conversations[0].conversationId;
  assert.notEqual(nextId, firstId);
  // A call record that changes twice in one round is handed over twice: each
  // notice repeats its own change and no previous status is compared.
  const tools = later.flatMap(group => group.tools);
  assert.ok(tools.length > 0);
  assert.ok(tools.every(tool => tool.conversationId === nextId));
  assert.ok(tools.every(tool => tool.conversationId !== firstId));
  assert.ok(tools.some(tool => tool.name === 'work' && tool.argsDigest === digestOf('{"value":"second"}')));
  await watch.return();
});

test('a cold open delivers persisted tool metadata and executes nothing', async t => {
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"cold"}' }] }, { text: 'done' }]);
  const area = space(t, chat(['work']), protocol, { tools: [work()] });
  await completed(area.session, 'go', 'r1');
  await bounded(area.server.close());
  const reopened = new FakeProtocol();
  const cold = area.crash(reopened);
  const watch = cold.session.watch();
  const { activity, tools } = await groupOf(watch, callRefs(cold.session).length);
  assert.equal(activity.type, 'snapshot');
  assert.equal(tools[0].status, 'completed');
  assert.equal(tools[0].argsDigest, digestOf('{"value":"cold"}'));
  assert.equal(reopened.calls, 0);
  await watch.return();
});

test('a damaged later call field ends only the observer that reaches it', async t => {
  let main = 0;
  let kid = 0;
  const protocol: ProviderProtocol = { async *stream(request) {
    if (request.payload.messages[0].content.includes('Child.')) {
      yield kid++ === 0 ? call('work', { value: 'child' }) : end();
      return;
    }
    main += 1;
    if (main === 1) { yield call('conversation_create', { key: 'kid', target: 'worker' }); return; }
    if (main === 2) { yield call('conversation_observe', { wait: true }); return; }
    yield result('shared');
  } };
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', delegation: {
    maxGeneration: 1, maxChildren: 2, targets: { worker: { model: 'prov/text', instructions: 'Child.', tools: ['work'], end: END } },
  } });
  const area = space(t, channel, protocol, { tools: [work()] });
  const session = area.session;
  await completed(session, 'go', 'r1');
  const activity = session.activity();
  const child = activity.conversations.find(row => row.generation === 1);
  assert.ok(child !== undefined);
  const mainTurn = activity.conversations.find(row => row.generation === 0)?.turnId;
  assert.equal(typeof mainTurn, 'string');
  const all = session.watch();
  const narrowed = session.watch({ conversationId: child.conversationId });
  assert.equal(session.watchers.size, 2);
  // One writer-shaped call with a scalar the cursor interprets only on delivery.
  session.appendBusiness([callRecord('probe-bad', mainTurn as string, 'r1', { startedAt: 'the day before' })]);
  const damaged = session.journal.seq;
  // The unscoped observer reaches that item and ends; the child-scoped one is
  // not addressed by the main call, so it keeps observing the same session.
  for (;;) {
    const event = await next(all);
    if (event.type !== 'tool' && event.commitSeq === damaged) break;
  }
  await assert.rejects(bounded(all.next()), code('corrupt-session', 503));
  assert.equal(session.watchers.size, 1);
  session.commitBatch([{ id: 'probe:after', value: { at: 'after' } }]);
  const seen = await drain(narrowed, session);
  assert.ok(seen.length >= 2);
  assert.equal(seen.at(-1)!.activity.commitSeq, session.journal.seq);
  assert.ok(seen.every(group => group.tools.every(tool => tool.conversationId === child.conversationId)));
  await narrowed.return();
});
