/** Public entry: toolScheduling {} fills eight queues from ten auto calls, then
 *  runs the two unassigned calls when queues 6 and 2 become empty.
 *
 *  Queue numbers are the public 1..N slots, observed by which occupying call
 *  was released and by provider-visible receipts. The test does not read
 *  scheduler fields. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const DECLARED = 10;
const LIMIT = 8;
/** Declaration order fills public queues 1..8. Releasing ticket 5 frees queue 6. */
const QUEUE_6 = 5;
/** Releasing ticket 1 frees queue 2. */
const QUEUE_2 = 1;
const FIRST_WAITING = 8;
const SECOND_WAITING = 9;
const LIMIT_MS = 10_000;
const ARGUMENTS = {
  type: 'object',
  properties: { ticket: { type: 'integer' } },
  required: ['ticket'],
  additionalProperties: false,
};

type Gate = ReturnType<typeof Promise.withResolvers<void>>;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function call(ticket: number): ModelToolCall {
  return { id: `call_${ticket}`, name: 'work', arguments: JSON.stringify({ ticket }) };
}

/** Later model requests stay parked so the test can read the frozen payload
 *  while the released queues' successors are still inside the host. */
class HeldProtocol implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  private readonly gate = Promise.withResolvers<void>();

  release(): void {
    this.gate.resolve();
  }

  async *stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    if (this.calls === 1) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: Array.from({ length: DECLARED }, (_, ticket) => call(ticket)) };
      return;
    }
    await park(this.gate.promise, signal);
    yield { type: 'result', text: 'done', stop: 'stop' };
  }
}

function park(gate: Promise<void>, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.reject(aborted());
  return new Promise((resolve, reject) => {
    const stop = (): void => {
      signal.removeEventListener('abort', stop);
      reject(aborted());
    };
    signal.addEventListener('abort', stop, { once: true });
    void gate.then(() => {
      signal.removeEventListener('abort', stop);
      resolve();
    }, reject);
  });
}

function aborted(): Error {
  const error = new Error('aborted');
  error.name = 'AbortError';
  return error;
}

class Workspace {
  readonly dataDir = mkdtempSync(join(tmpdir(), 'solaris-schedule-'));
  readonly servers: AgentServer[] = [];
  /** Runs before `close`, so a failed assertion does not leave host calls in the stop-unconfirmed wait. */
  private readonly release: Array<() => void> = [];

  constructor(t: TestContext) {
    t.after(async () => {
      for (const open of this.release) open();
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  /** Registered first, so it runs before this workspace closes the server. */
  onFinish(open: () => void): void {
    this.release.push(open);
  }

  open(protocol: ProviderProtocol, tools: readonly ToolDefinition[], sessionId: string): { server: AgentServer; session: Session } {
    const channel = defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tools.', tools: ['work'],
      limits: { maxConcurrentTools: LIMIT },
      toolScheduling: {},
    });
    const server = createAgentServer({
      dataDir: this.dataDir, channels: [channel], providers: [PROVIDER], registeredTools: tools,
      authorize: () => true, resolveCredential: () => 'secret', protocol,
    }) as AgentServer;
    this.servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL }) };
  }
}

function journalPath(dataDir: string, sessionId: string): string {
  return join(dataDir, 'chat', `${sessionId}.jsonl`);
}

/** Latest durable call records. `dispatchStarted` is the existing dispatch mark. */
function durableCalls(path: string): Map<number, Record<string, unknown>> {
  const text = readFileSync(path, 'utf8');
  const byTicket = new Map<number, Record<string, unknown>>();
  for (const line of text.split('\n')) {
    if (line === '') continue;
    const row = JSON.parse(line) as { changes?: { id?: string; value?: unknown }[] };
    for (const change of row.changes ?? []) {
      if (typeof change.id !== 'string' || !change.id.startsWith('call:') || !isRecord(change.value)) continue;
      const raw = change.value.rawArguments;
      if (typeof raw !== 'string') continue;
      const parsed = JSON.parse(raw) as { ticket?: unknown };
      if (typeof parsed.ticket !== 'number') continue;
      byTicket.set(parsed.ticket, change.value);
    }
  }
  return byTicket;
}

function assertMarked(path: string, ticket: number, entered: boolean): void {
  const record = durableCalls(path).get(ticket);
  assert.ok(record, `call ${ticket} is durable before the host ${entered ? 'enters' : 'is still waiting'}`);
  assert.equal(record.dispatchStarted, entered ? true : false);
}

async function bounded<T>(work: Promise<T>, label: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      work,
      new Promise<never>((_resolve, reject) => {
        timer = setTimeout(() => reject(new Error(`${label} exceeded ${LIMIT_MS} ms`)), LIMIT_MS);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

async function until(label: string, ready: () => boolean): Promise<void> {
  const deadline = Date.now() + LIMIT_MS;
  while (!ready()) {
    if (Date.now() >= deadline) throw new Error(`${label} was not reached within ${LIMIT_MS} ms`);
    await delay(2);
  }
}

function toolMessages(request: ModelRequest): { callId: string; content: string }[] {
  return request.payload.messages.flatMap(message => message.role === 'tool' ? [{ callId: message.callId, content: message.content }] : []);
}

test('N=8 auto-fills ten calls and runs the last two when queues 6 and 2 are released', { timeout: 20_000 }, async t => {
  const gates: Gate[] = Array.from({ length: DECLARED }, () => Promise.withResolvers<void>());
  const entries: number[] = [];
  const finished: number[] = [];
  const callsAtEntry = new Map<number, number>();
  const protocol = new HeldProtocol();
  const sessionId = randomUUID();
  let path = '';
  const tool = defineTool({
    name: 'work',
    description: 'Independent work.',
    parameters: ARGUMENTS,
    execute: async (args: { ticket: number }) => {
      const { ticket } = args;
      assert.deepEqual(args, { ticket });
      assertMarked(path, ticket, true);
      callsAtEntry.set(ticket, protocol.calls);
      entries.push(ticket);
      await gates[ticket].promise;
      finished.push(ticket);
      return { ticket };
    },
  });
  const workspace = new Workspace(t);
  workspace.onFinish(() => {
    for (const gate of gates) gate.resolve();
    protocol.release();
  });
  path = journalPath(workspace.dataDir, sessionId);
  const { session } = workspace.open(protocol, [tool], sessionId);
  const submission = await session.submit('r1', 'run the ten calls');

  await until('eight auto calls enter', () => entries.length === LIMIT);
  assert.deepEqual(entries, [0, 1, 2, 3, 4, 5, 6, 7]);
  assert.equal(protocol.calls, 1);
  assert.equal(finished.length, 0);
  for (const ticket of [FIRST_WAITING, SECOND_WAITING]) assertMarked(path, ticket, false);
  const declared = session.messages().messages.flatMap(message => message.toolCalls ?? []);
  assert.deepEqual(declared.map(item => item.id), Array.from({ length: DECLARED }, (_, ticket) => `call_${ticket}`));
  const facts = session.toolFacts({ requestId: 'r1', conversationId: 'main', limit: 50 }).items;
  assert.equal(facts.length, DECLARED);
  const factByRef = new Map(facts.map(fact => [fact.callRef, fact]));
  for (const item of declared) {
    const fact = factByRef.get(item.callRef);
    assert.ok(fact, `${item.id} is addressable`);
    const ticket = (JSON.parse(item.arguments) as { ticket: number }).ticket;
    assert.equal(fact.status, ticket < LIMIT ? 'running' : 'not-executed');
  }
  const offered = protocol.requests[0]?.payload.tools?.find(spec => spec.name === 'work');
  const parameters = offered?.parameters;
  assert.ok(isRecord(parameters) && isRecord(parameters.properties));
  assert.ok(parameters.properties.queue_id !== undefined && parameters.properties.force_serial !== undefined);
  assert.ok(!Array.isArray(parameters.required) || !parameters.required.includes('queue_id'));

  const baseline = protocol.calls;
  gates[QUEUE_6].resolve();
  await until('the earliest unassigned call enters on the released queue', () => entries.includes(FIRST_WAITING));
  assert.equal(callsAtEntry.get(FIRST_WAITING), baseline, 'the released call entered before another sample started');
  assert.deepEqual(entries, [0, 1, 2, 3, 4, 5, 6, 7, FIRST_WAITING]);
  assert.deepEqual(finished, [QUEUE_6]);
  assert.equal(entries.filter(ticket => ticket === SECOND_WAITING).length, 0);

  await until('the batch pairs before the next sample', () => session.messages().messages.some(message => message.role === 'tool') || protocol.calls > baseline);
  const paired = session.messages().messages.filter(message => message.role === 'tool');
  assert.deepEqual(paired.map(message => message.callId), Array.from({ length: DECLARED }, (_, ticket) => `call_${ticket}`));
  const receipt = (id: string): Record<string, unknown> => {
    const message = paired.find(item => item.callId === id);
    assert.ok(message);
    const value: unknown = JSON.parse(message.content);
    assert.ok(isRecord(value));
    return value;
  };
  const first = receipt(`call_${FIRST_WAITING}`);
  const second = receipt(`call_${SECOND_WAITING}`);
  assert.equal(first.status, 'running');
  assert.equal(first.queue_id, 6);
  assert.equal(second.status, 'queued');
  assert.equal(second.queue_id, undefined);
  assert.deepEqual(receipt(`call_${QUEUE_6}`), { ticket: QUEUE_6 });
  if (protocol.calls > baseline) {
    const snapshot = protocol.requests.at(-1)?.payload.messages.map(message => message.content).join('\n') ?? '';
    assert.match(snapshot, /<tasks\b[^>]*\bconcurrency_limit="8"/);
    assert.match(snapshot, /<queue id="6"[^>]*>[\s\S]*<running\b[^>]*\bcall_id="call_8"/);
    assert.match(snapshot, /unassigned_count="1"/);
    assert.equal(new Set(toolMessages(protocol.requests[protocol.requests.length - 1]).map(message => message.callId)).size, DECLARED);
  }

  const beforeSecond = protocol.calls;
  gates[QUEUE_2].resolve();
  await until('the second unassigned call enters when queue 2 is released', () => entries.includes(SECOND_WAITING));
  assert.equal(callsAtEntry.get(SECOND_WAITING), beforeSecond, 'queue 2 was taken before another sample started');
  assert.deepEqual(entries, [0, 1, 2, 3, 4, 5, 6, 7, FIRST_WAITING, SECOND_WAITING]);
  assert.deepEqual(finished, [QUEUE_6, QUEUE_2]);
  assert.equal(entries.length, DECLARED);
  for (const ticket of entries) assert.equal(entries.filter(item => item === ticket).length, 1);

  for (const gate of gates) gate.resolve();
  protocol.release();
  assert.equal((await bounded(submission.wait(), 'turn')).status, 'completed');
  assert.equal(entries.length, DECLARED, 'a later sample does not dispatch again');
  const finalReceipts = session.messages().messages.filter(message => message.role === 'tool');
  assert.deepEqual(finalReceipts.map(message => message.callId), Array.from({ length: DECLARED }, (_, ticket) => `call_${ticket}`));
});
