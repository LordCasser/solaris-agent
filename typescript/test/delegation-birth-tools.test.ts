/** Delegation birth tool ceiling (D8): a child's face is fixed at creation.

    Baseline: python/tests/test_delegation_birth_tools.py. The birth face is
    the channel's user-tool upper bound ∩ the target configuration's tools ∩
    the original input's frozen selection ∩ the authorization in force at
    creation. It is saved on the child record, so a later widened declaration,
    configuration or authorization cannot extend an existing child, and a cold
    reopen rebuilds the same face from the record. Current read/execute
    authorization keeps governing every dispatch. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { isJsonObject } from '../src/util/json.js';
import { PROVIDER, PRINCIPAL } from './fakes.js';

const CHANNEL = 'chat';
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const DEEP_MARKER = 'Deeper still.';
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const TOOL_SCHEMA = { type: 'object', properties: { note: { type: 'string' } } };
const SYSTEM_TOOLS = ['conversation_create', 'conversation_observe', 'conversation_cancel', 'conversation_message', 'read_artifact', 'end'];

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };
type Recorded = Record<string, unknown>;
type Step = { gate?: Promise<void>; result: ModelEvent | ((request: ModelRequest) => ModelEvent) };

function textResult(text: string): ModelEvent {
  return { type: 'result', text, stop: 'stop' };
}

function toolResult(...calls: [string, string][]): ModelEvent {
  return {
    type: 'result',
    text: '',
    stop: 'tools',
    toolCalls: calls.map(([name, args], index) => ({ id: `call_${index}`, name, arguments: args })),
  };
}

function createCall(key: string, target = 'probe', material = 'find it'): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target, material })]);
}

function safeParse(text: string): Recorded | undefined {
  try {
    const value: unknown = JSON.parse(text);
    return typeof value === 'object' && value !== null ? (value as Recorded) : undefined;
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

class Lane {
  streams = 0;
  private readonly steps: Step[];

  constructor(steps: readonly (ModelEvent | ((request: ModelRequest) => ModelEvent) | Step)[]) {
    this.steps = steps.map(step => ('result' in step ? (step as Step) : { result: step as ModelEvent }));
  }

  stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.streams += 1;
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected model request on a spent lane');
    return play(step, request);
  }
}

async function *play(step: Step, request: ModelRequest): AsyncGenerator<ModelEvent> {
  if (step.gate !== undefined) await step.gate;
  yield typeof step.result === 'function' ? step.result(request) : step.result;
}

class Router implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];

  constructor(private readonly lanes: ReadonlyMap<string, Lane>) {}

  stream(request: ModelRequest): AsyncIterable<ModelEvent> {
    this.requests.push(request);
    const marker = request.payload.messages[0]?.content ?? '';
    for (const [key, lane] of this.lanes) {
      if (marker.includes(key)) return lane.stream(request);
    }
    throw new Error(`unknown conversation lane: ${marker.slice(0, 40)}`);
  }
}

class Workspace {
  readonly dataDir: string;
  readonly servers: AgentServer[] = [];

  constructor(t: TestContext) {
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-birth-tools-'));
    t.after(async () => {
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  open(protocol: ProviderProtocol, tools: readonly ToolDefinition[], sessionId: string, channelTools: readonly string[], targets: DelegationInput['targets'], authorize: Authorize = () => true): Session {
    const channel = defineInteractiveChannel({
      name: CHANNEL,
      version: '1',
      model: 'prov/text',
      instructions: PARENT_MARKER,
      tools: channelTools,
      delegation: { maxGeneration: 2, maxChildren: 4, targets },
    });
    const server = createAgentServer({
      dataDir: this.dataDir,
      channels: [channel],
      providers: [PROVIDER],
      authorize,
      resolveCredential: () => 'secret',
      protocol,
      registeredTools: tools,
    }) as AgentServer;
    this.servers.push(server);
    return server.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
  }

  records(session: Session, prefix: string): Map<string, Recorded> {
    const text = readFileSync(join(this.dataDir, CHANNEL, `${session.sessionId}.jsonl`), 'utf8');
    const rows = text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
    const latest = new Map<string, Recorded>();
    for (const row of rows) {
      for (const change of row.changes) {
        if (change.id.startsWith(prefix)) latest.set(change.id, change.value);
      }
    }
    return latest;
  }
}

function target(tools: readonly string[], instructions = CHILD_MARKER): Record<string, unknown> {
  return { model: 'prov/text', instructions, tools, end: END_SCHEMA };
}

function userTools(request: ModelRequest): string[] {
  return (request.payload.tools ?? []).map(spec => spec.name).filter(name => !SYSTEM_TOOLS.includes(name));
}

function toolNames(request: ModelRequest): string[] {
  return (request.payload.tools ?? []).map(spec => spec.name);
}

function childRequests(protocol: Router): ModelRequest[] {
  return protocol.requests.filter(request => (request.payload.messages[0]?.content ?? '').includes(CHILD_MARKER));
}

/** Commit one input's frozen selection the way admission does (D3). */
function freezeSelection(session: Session, requestId: string, selection: unknown): void {
  const current = session.journal.records.get(`input:${requestId}`);
  assert.ok(isJsonObject(current));
  session.journal.append([{ id: `input:${requestId}`, value: { ...current, selection } }]);
}

async function started(lane: Lane, count = 1): Promise<void> {
  for (let attempt = 0; attempt < 200; attempt += 1) {
    if (lane.streams >= count) return;
    await delay(10);
  }
  throw new Error('the scripted conversation never reached its request');
}

async function until(check: () => boolean): Promise<void> {
  const deadline = Date.now() + 2000;
  while (!check()) {
    if (Date.now() > deadline) throw new Error('condition not reached in time');
    await delay(5);
  }
}

test('birth face is the declared intersection', async t => {
  // 父 channel [a,b] ∩ 目标配置 [b,c] ∩ 输入冻结选择 [b] → 出生面 [b]
  const space = new Workspace(t);
  const held = Promise.withResolvers<void>();
  const parent = new Lane([{ gate: held.promise, result: createCall('child') }, textResult('done')]);
  const child = new Lane([toolResult(['end', '{"answer": "found"}'])]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const tools = ['a', 'b', 'c'].map(name => defineTool({
    name, description: `Tool ${name}.`, parameters: TOOL_SCHEMA, execute: () => ({ note: name }),
  }));
  const session = space.open(protocol, tools, crypto.randomUUID(), ['a', 'b'], { probe: target(['b', 'c']) });
  const submission = await session.submit('r1', 'go');
  freezeSelection(session, 'r1', { conversations: { 'delegate:probe': { tools: ['b'] } } });
  held.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  assert.deepEqual(userTools(childRequests(protocol)[0]), ['b']);
  const record = [...space.records(session, 'conversation:child:').values()][0];
  assert.deepEqual(record.birthTools, ['b']);
});

test('frozen selection narrows a wider intersection', async t => {
  // channel 与目标配置都是 [a,b,c] 时,冻结选择仍是决定性的一侧
  const space = new Workspace(t);
  const held = Promise.withResolvers<void>();
  const parent = new Lane([{ gate: held.promise, result: createCall('child') }, textResult('done')]);
  const child = new Lane([toolResult(['end', '{"answer": "found"}'])]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const tools = ['a', 'b', 'c'].map(name => defineTool({
    name, description: `Tool ${name}.`, parameters: TOOL_SCHEMA, execute: () => ({ note: name }),
  }));
  const session = space.open(protocol, tools, crypto.randomUUID(), ['a', 'b', 'c'], { probe: target(['a', 'b', 'c']) });
  const submission = await session.submit('r1', 'go');
  freezeSelection(session, 'r1', { conversations: { 'delegate:probe': { tools: ['b'] } } });
  held.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  assert.deepEqual(userTools(childRequests(protocol)[0]), ['b']);
  const record = [...space.records(session, 'conversation:child:').values()][0];
  assert.deepEqual(record.birthTools, ['b']);
});

test('widening after creation does not reach an existing child', async t => {
  // 创建时 c 未获当前授权 → 出生面 [b];之后授权、channel 上限与目标面全部扩宽,
  // 已在的 child 仍是 [b],新 child 才取得新面。
  const space = new Workspace(t);
  const gate = Promise.withResolvers<void>();
  let widened = false;
  const parent = new Lane([
    createCall('child'),
    toolResult(['conversation_observe', '{"wait": true}']),
    createCall('later'),
    toolResult(['conversation_observe', '{"wait": true}']),
    textResult('done'),
  ]);
  const child = new Lane([
    { gate: gate.promise, result: textResult('thinking') },
    toolResult(['end', '{"answer": "first"}']),
    toolResult(['end', '{"answer": "later"}']),
  ]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const defined = new Map(['a', 'b', 'c', 'd'].map(name => [name, defineTool({
    name, description: `Tool ${name}.`, parameters: TOOL_SCHEMA, execute: () => ({ note: name }),
  })]));
  const authorize: Authorize = access => {
    if (access.action !== 'execute') return true;
    if (access.tool?.name === 'c' && !widened) return false;
    return true;
  };
  const session = space.open(protocol, [...defined.values()], crypto.randomUUID(), ['a', 'b', 'c'], { probe: target(['b', 'c']) }, authorize);
  const submission = await session.submit('r1', 'go');
  await started(child);
  const state = session.delegation;
  assert.ok(state !== null);
  const current = state.targets.get('probe');
  assert.ok(current !== undefined);
  widened = true;
  if (session.channel.kind !== 'interactive') throw new Error('interactive channel required');
  (session.channel as { tools: readonly string[] }).tools = ['a', 'b', 'c', 'd'];
  const targets = new Map(state.targets);
  const added = defined.get('d');
  assert.ok(added !== undefined);
  targets.set('probe', {
    ...current,
    configuration: { ...current.configuration, tools: ['b', 'c', 'd'] },
    tools: [...current.tools, added],
  });
  state.replaceFace(targets, new Map([...session.tools, ['d', added]]));
  gate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  const requests = childRequests(protocol);
  assert.deepEqual(userTools(requests[0]), ['b']);
  assert.deepEqual(userTools(requests[1]), ['b']);
  assert.deepEqual(userTools(requests[2]), ['b', 'c', 'd']);
});

test('cold reopen restores the recorded face', async t => {
  // 中断后重开:子项载体按记录重建,同样 [b];恢复的请求不因当前授权放宽而取得 c。
  const space = new Workspace(t);
  const sessionId = crypto.randomUUID();
  const gate = Promise.withResolvers<void>();
  const parent = new Lane([createCall('child'), toolResult(['conversation_observe', '{"wait": true}'])]);
  const child = new Lane([
    toolResult(['conversation_create', '{"key": "g", "target": "deep"}']),
    observeChild(),
    { gate: gate.promise, result: textResult('never') },
  ]);
  const grandchild = new Lane([{ gate: gate.promise, result: textResult('never') }]);
  const targets = { probe: target(['b', 'c']), deep: target(['b'], DEEP_MARKER) };
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child], [DEEP_MARKER, grandchild]]));
  const tools = ['a', 'b', 'c'].map(name => defineTool({
    name, description: `Tool ${name}.`, parameters: TOOL_SCHEMA, execute: () => ({ note: name }),
  }));
  const denying: Authorize = access => {
    if (access.action !== 'execute') return true;
    return access.tool?.name !== 'c';
  };
  const session = space.open(protocol, tools, sessionId, ['a', 'b', 'c'], targets, denying);
  await session.submit('r1', 'go');
  await until(() => [...space.records(session, 'call:').values()]
    .filter(call => call.name === 'conversation_observe' && call.status === 'running').length === 2);
  const before = space.records(session, 'conversation:child:');
  assert.equal(before.size, 2);
  await space.servers[0].close();
  const resumedParent = new Lane([textResult('resumed')]);
  const resumedChild = new Lane([toolResult(['end', '{"answer": "late"}'])]);
  const reopenedProtocol = new Router(new Map([
    [PARENT_MARKER, resumedParent],
    [CHILD_MARKER, resumedChild],
    [DEEP_MARKER, new Lane([textResult('never')])],
  ]));
  const reopened = space.open(reopenedProtocol, tools, sessionId, ['a', 'b', 'c'], targets);
  const probe = [...(reopened.delegation?.children.values() ?? [])].find(carrier => carrier.record.target === 'probe');
  assert.ok(probe !== undefined);
  assert.deepEqual([...probe.definitions.keys()].filter(name => !SYSTEM_TOOLS.includes(name)), ['b']);
  assert.equal(reopened.recover(), true);
  const replayed = await reopened.submit('r1', 'go');
  assert.deepEqual(await replayed.wait(), { status: 'completed', output: 'resumed' });
  assert.deepEqual(userTools(childRequests(reopenedProtocol).at(-1) as ModelRequest), ['b']);
});

test('empty birth face keeps system tools', async t => {
  // channel [a] ∩ 目标配置 [c] = ∅ → 无用户工具,系统工具照常
  const space = new Workspace(t);
  const parent = new Lane([createCall('child'), textResult('done')]);
  const child = new Lane([toolResult(['end', '{"answer": "found"}'])]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const tools = ['a', 'c'].map(name => defineTool({
    name, description: `Tool ${name}.`, parameters: TOOL_SCHEMA, execute: () => ({ note: name }),
  }));
  const session = space.open(protocol, tools, crypto.randomUUID(), ['a'], { probe: target(['c']) });
  const submission = await session.submit('r1', 'go');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  const request = childRequests(protocol)[0];
  assert.deepEqual(userTools(request), []);
  assert.deepEqual(toolNames(request), [
    'end', 'read_artifact', 'conversation_create', 'conversation_observe', 'conversation_cancel', 'conversation_message',
  ]);
  const record = [...space.records(session, 'conversation:child:').values()][0];
  assert.deepEqual(record.birthTools, []);
  assert.equal(record.status, 'completed');
});

test('birth ceiling does not replace current authorization', async t => {
  // 出生面含 b 不等于获得许可:创建后撤销 execute,b 的派发被拒绝且零执行。
  const space = new Workspace(t);
  const gate = Promise.withResolvers<void>();
  let revoked = false;
  const executed: string[] = [];
  const parent = new Lane([
    createCall('child'),
    toolResult(['conversation_observe', '{"wait": true}']),
    textResult('done'),
  ]);
  const child = new Lane([
    { gate: gate.promise, result: toolResult(['b', '{"note": "x"}']) },
    toolResult(['end', '{"answer": "ok"}']),
  ]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const tools = ['a', 'b'].map(name => defineTool({
    name, description: `Tool ${name}.`, parameters: TOOL_SCHEMA,
    execute: () => { executed.push(name); return { note: name }; },
  }));
  const authorize: Authorize = access => {
    if (access.action !== 'execute') return true;
    if (access.tool?.name === 'b' && revoked) return false;
    return true;
  };
  const session = space.open(protocol, tools, crypto.randomUUID(), ['a', 'b'], { probe: target(['b']) }, authorize);
  const submission = await session.submit('r1', 'go');
  await started(child);
  revoked = true;
  gate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  assert.deepEqual(executed, []);
  const rejected = [...space.records(session, 'call:').values()].find(call => call.name === 'b');
  assert.ok(rejected !== undefined);
  assert.equal(rejected.status, 'not-executed');
  assert.equal((rejected.error as Recorded).code, 'forbidden');
});
