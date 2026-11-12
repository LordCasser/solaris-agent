/** Shared input-tree quotas for one external submission (D7).

    Declared configuration.limits maxModelCalls / maxToolCalls count root
    samples, investigations, children, asks and summaries together. The same
    fields left undeclared keep the per-conversation ceilings.
    Baseline: python/tests/test_tree_limits.py. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { createAgentServer, defineTool, defineWorkflowChannel, ModelError } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { Provider } from '../src/definitions/provider.js';
import type { WorkflowContext } from '../src/core/execution/workflow/context.js';
import { admitToolBatch, logicalToolCalls } from '../src/core/execution/treeQuota.js';
import type { TreeLedger } from '../src/core/execution/treeQuota.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const HOST = 8;
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const FETCH_SCHEMA = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const TOOL_TEXT = 'x'.repeat(6000);
const MATERIAL = 'Keep this original investigation constraint verbatim.';
const SHORT_SUMMARY = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
const TIGHT: Provider = {
  id: 'prov', type: 'chat-completions', baseUrl: 'https://example.invalid/v1', auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }],
};
const RANGES = {
  maxModelCalls: { min: 1, max: HOST },
  maxToolCalls: { min: 1, max: HOST },
};

type Advance = (_progress: unknown, ctx: WorkflowContext) => Promise<void>;
type Yield = ModelEvent | ((request: ModelRequest) => ModelEvent);
type Step = Yield | { gate?: Promise<void>; result: Yield };
type Recorded = Record<string, unknown>;

function isRecord(value: unknown): value is Recorded {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function textResult(text: string): ModelEvent {
  return { type: 'result', text, stop: 'stop' };
}

function toolResult(...calls: [string, string][]): ModelEvent {
  return {
    type: 'result', text: '', stop: 'tools',
    toolCalls: calls.map(([name, args], index) => ({ id: `call_${index}`, name, arguments: args })),
  };
}

function endCall(answer = 'found'): ModelEvent {
  return toolResult(['end', JSON.stringify({ answer })]);
}

function createCall(key: string, target = 'probe', material = 'find it'): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target, material })]);
}

function safeParse(text: string): Recorded | undefined {
  try {
    const value: unknown = JSON.parse(text);
    return isRecord(value) ? value : undefined;
  } catch {
    return undefined;
  }
}

function lastCreatedId(request: ModelRequest): string {
  let found: string | undefined;
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    const parsed = safeParse(message.content);
    if (parsed !== undefined && typeof parsed.conversationId === 'string') found = parsed.conversationId;
  }
  assert.ok(found !== undefined, 'no create receipt in the caller history');
  return found;
}

function observeChild(): (request: ModelRequest) => ModelEvent {
  return request => toolResult(['conversation_observe', JSON.stringify({ conversationIds: [lastCreatedId(request)], wait: true })]);
}

function messageCall(mode: 'ask' | 'send', content: string): (request: ModelRequest) => ModelEvent {
  return request => toolResult(['conversation_message', JSON.stringify({ mode, conversationId: lastCreatedId(request), content })]);
}

function cancelChild(): (request: ModelRequest) => ModelEvent {
  return request => toolResult(['conversation_cancel', JSON.stringify({ conversationId: lastCreatedId(request) })]);
}

function isGated(step: Step): step is { gate?: Promise<void>; result: Yield } {
  return typeof step !== 'function' && 'result' in step;
}

class Lane implements ProviderProtocol {
  streams = 0;
  entered?: () => void;
  private readonly steps: Step[];

  constructor(steps: readonly Step[]) {
    this.steps = [...steps];
  }

  stream(request: ModelRequest, _signal?: AbortSignal): AsyncGenerator<ModelEvent> {
    this.streams += 1;
    this.entered?.();
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected model request on a spent lane');
    const gate = isGated(step) ? step.gate : undefined;
    const result = isGated(step) ? step.result : step;
    return play(gate, result, request);
  }
}

async function *play(gate: Promise<void> | undefined, result: Yield, request: ModelRequest): AsyncGenerator<ModelEvent> {
  if (gate !== undefined) await gate;
  yield typeof result === 'function' ? result(request) : result;
}

class Router implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];

  constructor(private readonly lanes: ReadonlyMap<string, Lane>) {}

  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    const marker = request.payload.messages[0]?.content ?? '';
    for (const [key, lane] of this.lanes) {
      if (marker.includes(key)) return lane.stream(request, signal);
    }
    throw new Error(`unknown conversation lane: ${marker.slice(0, 80)}`);
  }
}

class Script implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  private readonly steps: (ModelEvent | ModelError)[];

  constructor(steps: readonly (ModelEvent | ModelError)[]) {
    this.steps = [...steps];
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected extra dispatch');
    if (step instanceof ModelError) throw step;
    yield step;
  }
}

class HoldFirst implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  readonly entered = Promise.withResolvers<void>();
  private readonly release = Promise.withResolvers<void>();

  go(): void {
    this.release.resolve();
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    this.entered.resolve();
    await this.release.promise;
    yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'call_0', name: 'end', arguments: JSON.stringify({ answer: 'late' }) }] };
  }
}

function delegation(instructions: string, tools = false): DelegationInput {
  return {
    maxGeneration: 2,
    maxChildren: 4,
    targets: {
      probe: {
        model: 'prov/text', instructions, end: END_SCHEMA,
        ...(tools ? { tools: ['fetch'] } : {}),
      },
    },
  };
}

type OpenOptions = {
  advance: Advance;
  protocol: ProviderProtocol;
  provider?: Provider;
  limits?: { maxModelCalls?: number; maxToolCalls?: number };
  configuration?: boolean;
  limitNames?: readonly ('maxModelCalls' | 'maxToolCalls')[];
  delegation?: DelegationInput;
  instructions?: string;
  tools?: boolean;
  onFetch?: (callRef: string) => void;
  fetchBody?: unknown;
};

function open(t: TestContext, options: OpenOptions): Session {
  const names = options.limitNames ?? ['maxModelCalls', 'maxToolCalls'];
  const limits = Object.fromEntries(names.map(name => [name, RANGES[name]]));
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: {
      configurations: {
        probe: {
          model: 'prov/text',
          instructions: options.instructions ?? 'Probe.',
          end: END_SCHEMA,
          ...(options.tools === false ? {} : { tools: ['fetch'] }),
        },
        plain: { model: 'prov/text', instructions: 'Answer.' },
      },
    },
    initial: (content: string) => ({ question: content }),
    advance: options.advance,
    ...(options.limits === undefined ? {} : { limits: options.limits }),
    ...(options.delegation === undefined ? {} : { delegation: options.delegation }),
    ...(options.configuration === false ? {} : { configuration: { limits } }),
  });
  const fetch = defineTool({
    name: 'fetch', description: 'Fetch.', parameters: FETCH_SCHEMA,
    execute: (_args, context: { callRef: string }) => {
      options.onFetch?.(context.callRef);
      return options.fetchBody ?? { data: 'D' };
    },
    toModel: value => typeof value === 'string' ? value : JSON.stringify(value),
  });
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tree-'));
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [options.provider ?? PROVIDER],
    ...(options.tools === false ? {} : { registeredTools: [fetch] }),
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: options.protocol,
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
}

function configure(session: Session, limits: Record<string, number>): void {
  const branchId = session.configuration().branchId;
  assert.equal(typeof branchId, 'string');
  session.configure({ limits }, { branchId });
}

function requests(session: Session): FrozenRequest[] {
  return [...session.journal.records].filter(([id, value]) => id.startsWith('request:') && isRecord(value)).map(([, value]) => value as FrozenRequest);
}

function requestEntries(session: Session): [string, FrozenRequest][] {
  return [...session.journal.records].flatMap(([id, value]) => id.startsWith('request:') && isRecord(value) ? [[id.slice('request:'.length), value as FrozenRequest] as [string, FrozenRequest]] : []);
}

function logicalRequests(session: Session, submissionId = 'r1'): FrozenRequest[] {
  return requests(session).filter(request => request.replaces === undefined && request.owner.submissionId === submissionId);
}

function callRecords(session: Session): Recorded[] {
  return [...session.journal.records].filter(([id, value]) => id.startsWith('call:') && isRecord(value)).map(([, value]) => value as Recorded);
}

async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => reject(new Error('operation timed out')), 3000);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

async function until(predicate: () => boolean): Promise<void> {
  const end = Date.now() + 3000;
  while (!predicate()) {
    if (Date.now() >= end) throw new Error('expected committed state was not reached');
    await delay(2);
  }
}

test('root, investigation and child share one model quota', async t => {
  const protocol = new Script([textResult('rooted'), createCall('a'), textResult('child must not run')]);
  const session = open(t, {
    protocol,
    advance: async (_progress, ctx) => {
      await ctx.request('root', 'plain', 'question');
      ctx.finish(await ctx.investigate('lookup', 'probe', 'material'));
    },
    delegation: delegation(CHILD_MARKER),
    limits: { maxModelCalls: HOST, maxToolCalls: HOST },
  });
  configure(session, { maxModelCalls: 2 });
  assert.deepEqual(await bounded((await session.submit('r1', 'go')).wait()), { status: 'failed', code: 'model-call-limit' });
  assert.equal(protocol.calls, 2);
  assert.ok(!requests(session).some(request => request.origin === 'child-workflow'));
  assert.equal(logicalRequests(session).length, 2);
  assert.ok(requests(session).every(request => request.replaces === undefined));
});

test('tool batch over the shared quota does not execute', async t => {
  const executed: string[] = [];
  const protocol = new Script([toolResult(['fetch', '{"q":"a"}'], ['fetch', '{"q":"b"}'])]);
  const session = open(t, {
    protocol,
    advance: async (_progress, ctx) => { ctx.finish(await ctx.investigate('lookup', 'probe', 'material')); },
    onFetch: callRef => { executed.push(callRef); },
    limits: { maxModelCalls: HOST, maxToolCalls: HOST },
  });
  configure(session, { maxToolCalls: 1 });
  assert.deepEqual(await bounded((await session.submit('r1', 'go')).wait()), { status: 'failed', code: 'tool-call-limit' });
  assert.deepEqual(executed, []);
  assert.equal(protocol.calls, 1);
  const saved = callRecords(session);
  assert.equal(saved.length, 2);
  assert.ok(saved.every(call => call.status === 'not-executed' && isRecord(call.error) && call.error.code === 'tool-call-limit'));
  assert.equal(new Set(saved.map(call => call.callRef)).size, 2);
});

test('child tool spend counts toward the same input', async t => {
  const executed: string[] = [];
  const hold = Promise.withResolvers<void>();
  const parent = new Lane([createCall('a'), { gate: hold.promise, result: endCall('parent') }]);
  const child = new Lane([toolResult(['fetch', '{"q":"child"}'])]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const session = open(t, {
    protocol,
    advance: async (_progress, ctx) => { ctx.finish(await ctx.investigate('lookup', 'probe', 'material')); },
    delegation: delegation(CHILD_MARKER, true),
    instructions: PARENT_MARKER,
    onFetch: callRef => { executed.push(callRef); },
    limits: { maxModelCalls: HOST, maxToolCalls: HOST },
  });
  configure(session, { maxToolCalls: 1 });
  const submission = await session.submit('r1', 'go');
  try {
    assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'tool-call-limit' });
  } finally {
    hold.resolve();
  }
  assert.deepEqual(executed, []);
  const saved = callRecords(session);
  assert.ok(saved.some(call => call.name === 'conversation_create'));
  const fetch = saved.find(call => call.name === 'fetch');
  assert.ok(fetch !== undefined);
  assert.equal(fetch.status, 'not-executed');
  assert.equal(isRecord(fetch.error) ? fetch.error.code : undefined, 'tool-call-limit');
});

test('ask consumes the shared model quota', async t => {
  const childFrozen = Promise.withResolvers<void>();
  const hold = Promise.withResolvers<void>();
  const parent = new Lane([createCall('a'), { gate: childFrozen.promise, result: messageCall('ask', 'ping') }]);
  const child = new Lane([{ gate: hold.promise, result: endCall('held') }]);
  child.entered = () => childFrozen.resolve();
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const session = open(t, {
    protocol,
    advance: async (_progress, ctx) => { ctx.finish(await ctx.investigate('lookup', 'probe', 'material')); },
    delegation: delegation(CHILD_MARKER),
    instructions: PARENT_MARKER,
    tools: false,
    limits: { maxModelCalls: HOST },
    limitNames: ['maxModelCalls'],
  });
  configure(session, { maxModelCalls: 3 });
  const submission = await session.submit('r1', 'go');
  try {
    assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'model-call-limit' });
  } finally {
    hold.resolve();
  }
  const purposes = logicalRequests(session).map(request => request.purpose);
  assert.ok(!purposes.includes('ask'));
  assert.equal(purposes.length, 3);
  assert.equal(protocol.calls, 3);
});

test('same call ref is not a second logical tool call', () => {
  const records = new Map<string, unknown>([['call:c1', { callRef: 'c1', requestId: 'r1', name: 'fetch', status: 'running' }]]);
  assert.equal(logicalToolCalls(records, 'r1'), 1);
  records.set('call:c1', { ...(records.get('call:c1') as Recorded), status: 'succeeded' });
  assert.equal(logicalToolCalls(records, 'r1'), 1);
  const ledger: TreeLedger = {
    records,
    settled: () => false,
    input: () => ({ selection: { limits: { maxToolCalls: 1 } } }),
    hasSubmission: () => true,
    append: () => undefined,
    fail: () => undefined,
  };
  assert.equal(admitToolBatch(ledger, 'r1', [{ callRef: 'c1' }]), 'execute');
  assert.equal(admitToolBatch(ledger, 'r1', [{ callRef: 'c2' }]), 'over');
  assert.equal(logicalToolCalls(records, 'r1'), 1);
});

test('undeclared limits stay per conversation', async t => {
  const parent = new Lane([createCall('a'), observeChild(), endCall('parent')]);
  const child = new Lane([endCall('child')]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const session = open(t, {
    protocol,
    advance: async (_progress, ctx) => { ctx.finish(await ctx.investigate('lookup', 'probe', 'material')); },
    delegation: delegation(CHILD_MARKER),
    instructions: PARENT_MARKER,
    tools: false,
    limits: { maxModelCalls: 2 },
    configuration: false,
  });
  assert.deepEqual(await bounded((await session.submit('r1', 'go')).wait()), { status: 'failed', code: 'model-limit' });
  assert.ok(requests(session).some(request => request.origin === 'child-workflow'));
  assert.ok(protocol.calls >= 3);
  const input = session.journal.records.get('input:r1');
  assert.ok(isRecord(input));
  assert.notEqual(input.code, 'model-call-limit');
});

test('cancelled child does not refund model spend', async t => {
  const childStarted = Promise.withResolvers<void>();
  const parent = new Lane([
    createCall('a'),
    { gate: childStarted.promise, result: cancelChild() },
    createCall('b'),
    endCall('parent'),
  ]);
  const child = new Lane([endCall('spent')]);
  child.entered = () => childStarted.resolve();
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const session = open(t, {
    protocol,
    advance: async (_progress, ctx) => { ctx.finish(await ctx.investigate('lookup', 'probe', 'material')); },
    delegation: delegation(CHILD_MARKER),
    instructions: PARENT_MARKER,
    tools: false,
    limits: { maxModelCalls: HOST, maxToolCalls: HOST },
    limitNames: ['maxModelCalls'],
  });
  configure(session, { maxModelCalls: 3 });
  assert.deepEqual(await bounded((await session.submit('r1', 'go')).wait()), { status: 'failed', code: 'model-call-limit' });
  assert.equal(requests(session).filter(request => request.origin === 'child-workflow').length, 1);
  assert.equal(logicalRequests(session).length, 3);
  assert.ok(protocol.calls < 5);
});

test('summary consumes the shared quota and stops before freeze', async t => {
  const executed: string[] = [];
  const protocol = new Script([
    toolResult(['fetch', '{"q":"0"}']),
    toolResult(['fetch', '{"q":"1"}']),
    toolResult(['fetch', '{"q":"2"}']),
    textResult(SHORT_SUMMARY),
    endCall('found'),
  ]);
  const session = open(t, {
    protocol, provider: TIGHT,
    advance: async (_progress, ctx) => { ctx.finish(await ctx.investigate('lookup', 'probe', MATERIAL)); },
    onFetch: callRef => { executed.push(callRef); },
    fetchBody: TOOL_TEXT,
    limits: { maxModelCalls: HOST, maxToolCalls: HOST },
  });
  configure(session, { maxModelCalls: 4 });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: 'model-call-limit' });
  assert.equal(protocol.calls, 3);
  assert.equal(executed.length, 3);
  assert.ok(!requests(session).some(request => request.purpose === 'summary'));
  assert.equal(logicalRequests(session).length, 4);
});

test('summary retry and replacement are not a second logical call', async t => {
  const protocol = new Script([
    toolResult(['fetch', '{"q":"0"}']),
    toolResult(['fetch', '{"q":"1"}']),
    toolResult(['fetch', '{"q":"2"}']),
    new ModelError('transport', true),
    textResult(SHORT_SUMMARY),
    endCall('found'),
  ]);
  const session = open(t, {
    protocol, provider: TIGHT,
    advance: async (_progress, ctx) => { ctx.finish(await ctx.investigate('lookup', 'probe', MATERIAL)); },
    fetchBody: TOOL_TEXT,
    limits: { maxModelCalls: HOST, maxToolCalls: HOST },
  });
  configure(session, { maxModelCalls: 5 });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { answer: 'found' } });
  const logical = logicalRequests(session);
  assert.equal(logical.length, 5);
  assert.equal(logical.filter(request => request.purpose === 'summary').length, 1);
  assert.equal(requests(session).filter(request => request.replaces !== undefined).length, 1);
  const summary = logical.find(request => request.purpose === 'summary');
  assert.ok(summary !== undefined);
  const summaryRef = requestEntries(session).find(([, value]) => value === summary)?.[0];
  assert.equal(typeof summaryRef, 'string');
  const attempts = [...session.journal.records].filter(([id]) => id.startsWith(`attempt:${summaryRef}`));
  assert.equal(attempts.length, 2);
  assert.equal(protocol.requests.length, 6);
});

test('parallel children cannot both take the last model call', async t => {
  const protocol = new HoldFirst();
  t.after(() => protocol.go());
  const session = open(t, {
    protocol, tools: false,
    advance: async (_progress, ctx) => {
      await Promise.all([
        ctx.investigate('K1', 'probe', 'one'),
        ctx.investigate('K2', 'probe', 'two'),
      ]);
    },
    limits: { maxModelCalls: HOST },
    limitNames: ['maxModelCalls'],
  });
  configure(session, { maxModelCalls: 1 });
  const submission = await session.submit('r1', 'go');
  try {
    await bounded(protocol.entered.promise);
    await until(() => {
      const input = session.journal.records.get('input:r1');
      return isRecord(input) && input.code === 'model-call-limit';
    });
    assert.equal(protocol.calls, 1);
    assert.equal(logicalRequests(session).length, 1);
  } finally {
    protocol.go();
  }
  assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'model-call-limit' });
  assert.equal(protocol.calls, 1);
  assert.equal(logicalRequests(session).length, 1);
});
