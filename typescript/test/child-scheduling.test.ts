/** Delegation children under the async tool-scheduling experiment (project 2).

    A child of an interactive channel that declared `toolScheduling` runs its
    own Turn scheduler: one instance per child, bound to the child's own
    conversation, turn and locked face, with the channel's queue limit and
    serial names. Its ordinary calls overlap inside fixed queues exactly as
    the main conversation's do, its frozen requests carry a `<tasks>` notice
    only when work is in flight, a late result is due, or the tasks last shown
    have all settled, its completion gate waits — without sampling — for the work its
    turn still owns, and the terminal that closes the child also stops that
    scheduler. A channel without the declaration keeps the original contract.
    Each scenario drives the public surface (`submit`/`wait`) through a routed
    protocol double with real host tools, then reads the committed journal. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { ToolContext, ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL } from './fakes.js';

const CHANNEL = 'chat';
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const DELEGATION: DelegationInput = {
  maxGeneration: 2,
  maxChildren: 4,
  targets: { probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END_SCHEMA } },
};
/** How long one state is polled for before the scenario is a failure, never a hang. */
const LIMIT_MS = 10_000;
/** How long a held candidate is watched for a model request that must not be issued. */
const QUIET_WINDOW_MS = 300;
const SCHEMA = { type: 'object', properties: { label: { type: 'string' } }, required: ['label'], additionalProperties: false };

type Recorded = Record<string, unknown>;
type JournalLine = { version: number; seq: number; changes: { id: string; value: Recorded }[] };

function isRecord(value: unknown): value is Recorded {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function tool(id: string, name: string, args: unknown): ModelToolCall {
  return { id, name, arguments: JSON.stringify(args) };
}

function toolReply(...toolCalls: ModelToolCall[]): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls };
}

function endReply(answer: string): ModelEvent {
  return toolReply(tool('call_end', 'end', { answer }));
}

function createCall(): ModelEvent {
  return toolReply(tool('call_create', 'conversation_create', { key: 'worker', target: 'probe', material: 'find it' }));
}

function observeChild(): (request: ModelRequest) => ModelEvent {
  return request => toolReply(tool('call_observe', 'conversation_observe', { conversationIds: [createdId(request)], wait: true }));
}

function cancelChild(): (request: ModelRequest) => ModelEvent {
  return request => toolReply(tool('call_cancel', 'conversation_cancel', { conversationId: createdId(request) }));
}

/** The newest child id from the caller's own committed create receipts. */
function createdId(request: ModelRequest): string {
  let found: string | undefined;
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    const content = message.content;
    try {
      const parsed: unknown = JSON.parse(content);
      if (isRecord(parsed) && typeof parsed.conversationId === 'string') found = parsed.conversationId;
    } catch { /* not a receipt */ }
  }
  assert.ok(found !== undefined, 'no create receipt in the caller history');
  return found;
}

/** Whether one frozen request carries the `<tasks>` snapshot of a scheduled turn. */
function hasTasks(request: ModelRequest): boolean {
  return request.payload.messages.some(message => message.role === 'system' && message.content.startsWith('<tasks '));
}

/** One conversation's scripted stream lane; every step is consumed in order. */
type Step = ModelEvent | ((request: ModelRequest) => ModelEvent | Promise<ModelEvent>);

class Lane {
  streams = 0;
  readonly requests: ModelRequest[] = [];
  private readonly steps: Step[];

  constructor(steps: readonly Step[]) {
    this.steps = [...steps];
  }

  stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.streams += 1;
    this.requests.push(request);
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected model request on a spent lane');
    return play(step, request);
  }
}

async function *play(step: Step, request: ModelRequest): AsyncGenerator<ModelEvent> {
  yield typeof step === 'function' ? await step(request) : step;
}

/** Protocol double routing each stream to a lane by its system-prefix marker. */
class Router implements ProviderProtocol {
  constructor(private readonly lanes: ReadonlyMap<string, ProviderProtocol>) {}

  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
    const marker = request.payload.messages[0]?.content ?? '';
    for (const [key, lane] of this.lanes) {
      if (marker.includes(key)) return lane.stream(request, signal);
    }
    throw new Error(`unknown conversation lane: ${marker.slice(0, 40)}`);
  }
}

/** A host tool whose executions record their order and end when the test opens a gate. */
class Work {
  readonly entered: string[] = [];
  readonly settled: string[] = [];
  /** The argument object each execution actually received. */
  readonly observed: unknown[] = [];
  /** Gates by label; an execution with no gate settles at once. */
  readonly gates = new Map<string, ReturnType<typeof Promise.withResolvers<void>>>();
  readonly aborted: string[] = [];

  gate(label: string): ReturnType<typeof Promise.withResolvers<void>> {
    let gate = this.gates.get(label);
    if (gate === undefined) {
      gate = Promise.withResolvers<void>();
      this.gates.set(label, gate);
    }
    return gate;
  }

  tool(): ToolDefinition {
    const work = this;
    return defineTool({
      name: 'work',
      description: 'A controllable job.',
      parameters: SCHEMA,
      async execute(args: { label: string }, context: ToolContext): Promise<{ result: string }> {
        const { label } = args;
        work.observed.push(structuredClone(args));
        work.entered.push(label);
        const gate = work.gates.get(label);
        if (gate !== undefined) {
          await new Promise<void>((resolve, reject) => {
            const stop = (): void => {
              work.aborted.push(label);
              reject(new Error('the execution was stopped'));
            };
            if (context.signal?.aborted) { stop(); return; }
            context.signal?.addEventListener('abort', stop, { once: true });
            void gate.promise.then(() => {
              context.signal?.removeEventListener('abort', stop);
              resolve();
            }, reject);
          });
        }
        work.settled.push(label);
        return { result: label };
      },
    });
  }

  /** Release every open gate so a closing server does not wait on stopped work. */
  releaseAll(): void {
    for (const gate of this.gates.values()) gate.resolve();
  }
}

/** One test's data directory plus every server it opened. */
class Workspace {
  readonly dataDir: string;
  private readonly servers: AgentServer[] = [];

  constructor(t: TestContext, private readonly work: Work) {
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-child-scheduling-'));
    t.after(async () => {
      work.releaseAll();
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  /** Assemble one server over the delegation channel and open its session. */
  open(protocol: ProviderProtocol, scheduling: { toolScheduling?: { mode?: 'overlap' | 'control'; serialTools?: readonly string[] }; maxConcurrentTools?: number }): Session {
    const channel = defineInteractiveChannel({
      name: CHANNEL,
      version: '1',
      model: 'prov/text',
      instructions: PARENT_MARKER,
      sampling: { maxOutputTokens: 256 },
      tools: ['work'],
      delegation: DELEGATION,
      ...(scheduling.maxConcurrentTools === undefined ? {} : { limits: { maxConcurrentTools: scheduling.maxConcurrentTools } }),
      ...(scheduling.toolScheduling === undefined ? {} : { toolScheduling: scheduling.toolScheduling }),
    });
    const server = createAgentServer({
      dataDir: this.dataDir,
      channels: [channel],
      providers: [PROVIDER],
      authorize: () => true,
      resolveCredential: () => 'secret',
      protocol,
      registeredTools: [this.work.tool()],
    }) as AgentServer;
    this.servers.push(server);
    return server.createSession({ channel: CHANNEL, sessionId: randomUUID(), principal: PRINCIPAL });
  }

  /** The latest record values under one journal id prefix. */
  records(session: Session, prefix: string): Map<string, Recorded> {
    const latest = new Map<string, Recorded>();
    const text = readFileSync(join(this.dataDir, CHANNEL, `${session.sessionId}.jsonl`), 'utf8');
    for (const row of text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine)) {
      for (const change of row.changes) {
        if (change.id.startsWith(prefix)) latest.set(change.id, change.value);
      }
    }
    return latest;
  }
}

async function until(label: string, ready: () => boolean): Promise<void> {
  const deadline = Date.now() + LIMIT_MS;
  while (!ready()) {
    if (Date.now() >= deadline) throw new Error(`${label} was not reached within ${LIMIT_MS} ms`);
    await delay(5);
  }
}

async function bounded<T>(work: Promise<T>): Promise<T> {
  const result = Promise.withResolvers<T>();
  const timer = setTimeout(() => result.reject(new Error(`the input did not settle within ${LIMIT_MS} ms`)), LIMIT_MS);
  void work.then(result.resolve, result.reject);
  return result.promise.finally(() => clearTimeout(timer));
}

/** The single child record of one session. */
function onlyChild(space: Workspace, session: Session): Recorded {
  const records = [...space.records(session, 'conversation:child:').values()];
  assert.equal(records.length, 1, 'exactly one child was created');
  return records[0] as Recorded;
}

/** The child's call records by their provider id, newest last. */
function childCalls(space: Workspace, session: Session, callId: string): Recorded[] {
  return [...space.records(session, 'call:').values()].filter(call => call.name === 'work' && isRecord(call.schedule) && call.schedule.callId === callId);
}

test('a child inherits the Turn scheduler only from a channel that declared toolScheduling', { timeout: 20_000 }, async t => {
  const enabledWork = new Work();
  const enabledSpace = new Workspace(t, enabledWork);
  const enabledChild = new Lane([
    request => {
      const control = request.payload.tools?.find(spec => spec.name === 'background_task');
      assert.ok(control !== undefined && JSON.stringify(control.parameters).includes('"list"'));
      return toolReply(tool('mixed_end', 'end', { answer: 'must reject' }), tool('mixed_work', 'work', { label: 'mixed' }));
    },
    toolReply(tool('c1', 'work', { label: 'first', queue_id: 1 })),
    toolReply(tool('c2', 'work', { label: 'second', queue_id: 2 })),
    endReply('ok'),
  ]);
  const enabled = enabledSpace.open(new Router(new Map([[PARENT_MARKER, new Lane([createCall(), observeChild(), { type: 'result', text: 'done', stop: 'stop' }])], [CHILD_MARKER, enabledChild]])), { toolScheduling: {}, maxConcurrentTools: 2 });
  assert.deepEqual(await bounded((await enabled.submit('r1', 'go')).wait()), { status: 'completed', output: 'done' });
  assert.equal(onlyChild(enabledSpace, enabled).status, 'completed');
  assert.ok(enabledChild.requests[0] !== undefined && !hasTasks(enabledChild.requests[0]), 'a clean first child request carries no tasks notice');
  assert.deepEqual(enabledWork.entered, ['first', 'second'], 'mixed end batch does not dispatch its ordinary call');
  for (const id of ['mixed_end', 'mixed_work']) {
    assert.ok(enabledChild.requests[1].payload.messages.some(message => message.role === 'tool'
      && message.callId === id && message.content.includes('invalid-batch')));
  }
  // The child's own calls are scheduled calls of the child's turn: a fixed
  // queue number each, and a terminal with the original receipt.
  const first = childCalls(enabledSpace, enabled, 'c1');
  const second = childCalls(enabledSpace, enabled, 'c2');
  assert.equal(first.length, 1);
  assert.equal(second.length, 1);
  assert.equal((first[0]!.schedule as Recorded).queueId, 1);
  assert.equal((second[0]!.schedule as Recorded).queueId, 2);
  assert.deepEqual(first[0]!.status, 'succeeded');

  const plainWork = new Work();
  const plainSpace = new Workspace(t, plainWork);
  const plainChild = new Lane([endReply('ok')]);
  const plain = plainSpace.open(new Router(new Map([[PARENT_MARKER, new Lane([createCall(), observeChild(), { type: 'result', text: 'done', stop: 'stop' }])], [CHILD_MARKER, plainChild]])), {});
  assert.deepEqual(await bounded((await plain.submit('r1', 'go')).wait()), { status: 'completed', output: 'done' });
  assert.equal(onlyChild(plainSpace, plain).status, 'completed');
  assert.ok(plainChild.requests[0] !== undefined && !hasTasks(plainChild.requests[0]), 'an undeclared channel keeps the child on the original contract');
});

test('a child overlaps its own queued work inside its own turn while the parent waits', { timeout: 20_000 }, async t => {
  const work = new Work();
  work.gate('a');
  work.gate('b');
  const space = new Workspace(t, work);
  const child = new Lane([
    toolReply(tool('a', 'work', { label: 'a', queue_id: 1 }), tool('b', 'work', { label: 'b', queue_id: 2 })),
    toolReply(tool('early_end', 'end', { answer: 'early' })),
    endReply('ok'),
  ]);
  const parent = new Lane([createCall(), observeChild(), { type: 'result', text: 'done', stop: 'stop' }]);
  const session = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]])), { toolScheduling: {}, maxConcurrentTools: 2 });
  const submission = await session.submit('r1', 'go');
  await until('both child executions entered', () => work.entered.length === 2);
  assert.deepEqual(new Set(work.entered), new Set(['a', 'b']));
  // Both are inside the host at once: neither gate is open yet, and the
  // child has sampled exactly once.
  assert.equal(work.settled.length, 0);
  assert.equal(child.streams, 1, 'the child samples once while both calls run');
  work.gates.get('a')!.resolve();
  await until('a settled', () => work.settled.includes('a'));
  await until('the first terminal woke the child', () => child.streams === 2);
  assert.ok(!work.settled.includes('b'), 'b still runs while the child samples a\'s result');
  const messages = child.requests[1].payload.messages;
  assert.ok(messages.some(message => message.role === 'tool' && message.callId === 'a' && message.content.includes('"result":"a"')));
  const snapshot = messages.filter(message => message.role === 'system' && message.content.startsWith('<tasks ')).at(-1)?.content;
  assert.match(snapshot ?? '', /<running call_id="b"/);
  work.gates.get('b')!.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  assert.equal(onlyChild(space, session).status, 'completed');
  const a = childCalls(space, session, 'a');
  const b = childCalls(space, session, 'b');
  assert.deepEqual([a[0]?.status, b[0]?.status], ['succeeded', 'succeeded']);
});

test('a serial tool of the channel never overlaps inside a child', { timeout: 20_000 }, async t => {
  const work = new Work();
  work.gate('a');
  const space = new Workspace(t, work);
  // Both calls name free queues, so only the channel's serial policy can keep
  // the second out of the host until the first has settled.
  const child = new Lane([
    toolReply(tool('a', 'work', { label: 'a', queue_id: 1 }), tool('b', 'work', { label: 'b', queue_id: 2 })),
    endReply('ok'),
  ]);
  const session = space.open(new Router(new Map([[PARENT_MARKER, new Lane([createCall(), observeChild(), { type: 'result', text: 'done', stop: 'stop' }])], [CHILD_MARKER, child]])), { toolScheduling: { serialTools: ['work'] }, maxConcurrentTools: 2 });
  const submission = await session.submit('r1', 'go');
  await until('the first execution entered', () => work.entered.length === 1);
  await delay(QUIET_WINDOW_MS);
  assert.deepEqual(work.entered, ['a'], 'the serial sibling waits outside the host');
  assert.equal(work.settled.length, 0);
  work.gates.get('a')!.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  assert.deepEqual(work.settled, ['a', 'b']);
  assert.equal(onlyChild(space, session).status, 'completed');
});

test('an overlap child keeps a host queue_id and still refuses to overlap its serial tool', { timeout: 20_000 }, async t => {
  const work = new Work();
  work.gate('a');
  const space = new Workspace(t, work);
  const child = new Lane([
    request => {
      assert.equal(request.payload.tools?.some(spec => spec.name === 'background_task') ?? false, false);
      const published = request.payload.tools?.find(spec => spec.name === 'work');
      assert.ok(published !== undefined);
      const properties = ((published.parameters as { properties?: object }).properties ?? {}) as Record<string, unknown>;
      assert.equal('queue_id' in properties, false);
      assert.equal('force_serial' in properties, false);
      return toolReply(tool('a', 'work', { label: 'a', queue_id: 3 }), tool('b', 'work', { label: 'b', queue_id: 3 }));
    },
    endReply('ok'),
  ]);
  const session = space.open(new Router(new Map([[PARENT_MARKER, new Lane([createCall(), observeChild(), { type: 'result', text: 'done', stop: 'stop' }])], [CHILD_MARKER, child]])), { toolScheduling: { mode: 'overlap', serialTools: ['work'] }, maxConcurrentTools: 2 });
  const submission = await session.submit('r1', 'go');
  await until('the first execution entered', () => work.entered.length === 1);
  assert.deepEqual(work.observed, [{ label: 'a', queue_id: 3 }]);
  await delay(QUIET_WINDOW_MS);
  assert.deepEqual(work.entered, ['a'], 'the declared serial tool does not overlap inside the child');
  work.gates.get('a')!.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  assert.deepEqual(work.observed, [{ label: 'a', queue_id: 3 }, { label: 'b', queue_id: 3 }]);
  assert.deepEqual(work.settled, ['a', 'b']);
  assert.equal(onlyChild(space, session).status, 'completed');
});

test('a child end waits for the work its turn owns without sampling, then yields to the unseen terminal before completing alone', { timeout: 20_000 }, async t => {
  const work = new Work();
  work.gate('slow');
  const space = new Workspace(t, work);
  // Round 1 declares a fast and a slow call on two queues. The fast
  // terminal wakes round 2, whose reply is the child's own end while the
  // slow call still runs: the end is an exclusive batch and its gate must
  // not wait for the end itself, nor sample while nothing new can be shown.
  // Once the slow call ends, its unseen terminal defers the candidate and
  // round 3 carries the result; only then does a fresh end complete.
  const child = new Lane([
    toolReply(tool('fast', 'work', { label: 'fast', queue_id: 2 }), tool('slow', 'work', { label: 'slow', queue_id: 1 })),
    toolReply(tool('end_first', 'end', { answer: 'premature' })),
    request => {
      const settled = request.payload.messages.filter(message => message.role === 'system' && message.content.startsWith('<tasks view="settled"')).at(-1)?.content;
      assert.ok(settled !== undefined, `the slow call has settled before the second end: ${settled}`);
      assert.ok(request.payload.messages.some(message => message.role === 'user' && message.content.includes('"call_id":"slow"')), 'the slow result is delivered before the second end');
      return toolReply(tool('end_second', 'end', { answer: 'done' }));
    },
  ]);
  const session = space.open(new Router(new Map([[PARENT_MARKER, new Lane([createCall(), observeChild(), { type: 'result', text: 'done', stop: 'stop' }])], [CHILD_MARKER, child]])), { toolScheduling: {}, maxConcurrentTools: 2 });
  const submission = await session.submit('r1', 'go');
  await until('the first end is paired while the slow call runs', () => child.streams === 2
    && [...space.records(session, 'message:').values()].some(message => message.role === 'tool' && message.name === 'end' && String(message.content).includes('premature')));
  assert.deepEqual(work.settled, ['fast'], 'only the fast call settled before the first end');
  await delay(QUIET_WINDOW_MS);
  assert.equal(onlyChild(space, session).status, 'working', 'the first end does not close the child while its slow call still runs');
  assert.equal(child.streams, 2, 'the held end issues no further request while the slow call runs');
  assert.ok(child.requests[1] !== undefined && !child.requests[1].payload.messages.some(message => message.role === 'user' && message.content.includes('"call_id":"slow"')), 'the first end never saw the slow result');
  work.gates.get('slow')!.resolve();
  await until('the unseen slow terminal woke the child', () => child.streams === 3);
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  const record = onlyChild(space, session);
  assert.equal(record.status, 'completed');
  assert.deepEqual(record.candidate, { answer: 'done' }, 'the second end, not the premature one, is the candidate');
  assert.equal(child.streams, 3);
  const ends = [...space.records(session, 'call:').values()].filter(call => call.name === 'end');
  assert.equal(ends.length, 2);
  assert.deepEqual(ends.map(call => call.status), ['succeeded', 'succeeded']);
});

test('cancelling the child stops the scheduler of its turn', { timeout: 20_000 }, async t => {
  const work = new Work();
  work.gate('slow');
  const space = new Workspace(t, work);
  const child = new Lane([
    toolReply(tool('slow', 'work', { label: 'slow', queue_id: 1 }), tool('queued', 'work', { label: 'queued', queue_id: 1 })),
  ]);
  const parent = new Lane([createCall(), async request => {
    await until('the slow execution entered', () => work.entered.includes('slow'));
    return cancelChild()(request);
  }, { type: 'result', text: 'done', stop: 'stop' }]);
  const session = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]])), { toolScheduling: {}, maxConcurrentTools: 2 });
  const submission = await session.submit('r1', 'go');
  await until('the slow execution entered', () => work.entered.length === 1);
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  const record = onlyChild(space, session);
  assert.equal(record.status, 'cancelled');
  const slow = childCalls(space, session, 'slow');
  assert.equal(slow.length, 1);
  // The cancelled child's still-running call is closed by its terminal, and
  // the scheduler of that turn no longer runs.
  assert.notEqual(slow[0]?.status, 'running');
  assert.equal(childCalls(space, session, 'queued')[0]?.status, 'not-executed');
  assert.deepEqual(work.entered, ['slow']);
  assert.deepEqual(work.aborted, ['slow']);
  assert.deepEqual(work.settled, []);
});
