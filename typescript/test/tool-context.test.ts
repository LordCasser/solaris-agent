/** Tool execution context: configurationKey, generation, parentConversationId.

    The three facts come from the conversation record that owns the call.
    They do not enter the authorization access, and the original identity
    keys stay. Mirrors python/tests/test_tool_context.py. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineInteractiveChannel, defineTool, defineWorkflowChannel } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { ToolContext, ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { makeToolsServer, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const ECHO_SCHEMA = { type: 'object', properties: { word: { type: 'string' } }, required: ['word'] };
const FETCH_SCHEMA = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const ROOT_PROBE = 'Root probe.';
const CHILD_WORKER = 'Child worker.';
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const IDENTITY = ['callRef', 'name', 'requestId', 'turnId'] as const;
const KEYS = [...IDENTITY, 'configurationKey', 'generation', 'parentConversationId'];

type Facts = {
  callRef: string;
  name: string;
  requestId: string;
  turnId: string;
  configurationKey: string | null;
  generation: number;
  parentConversationId: string | null;
};

type Recorded = Record<string, unknown>;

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

function createCall(key: string, target: string, material = 'find'): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target, material })]);
}

function observeChild(): ModelEvent {
  return toolResult(['conversation_observe', '{"wait": true}']);
}

class Lane implements ProviderProtocol {
  streams = 0;
  constructor(private readonly steps: ModelEvent[]) {}

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.streams += 1;
    const step = this.steps.shift();
    assert.ok(step !== undefined, `unexpected model request: ${request.payload.messages[0]?.content.slice(0, 40)}`);
    yield step;
  }
}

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

function recordOf(value: unknown): Recorded {
  assert.equal(typeof value, 'object');
  assert.ok(value !== null);
  return value as Recorded;
}

function succeededCall(session: Session, callRef: string): Recorded {
  const call = [...session.journal.records.values()].map(recordOf).find(value => value.callRef === callRef && value.status === 'succeeded');
  assert.ok(call !== undefined, `succeeded call ${callRef} must be committed`);
  return call;
}

function conversation(session: Session, id: string): Recorded {
  const found = [...session.journal.records.entries()].find(([key, value]) => {
    if (key !== 'conversation' && !key.startsWith('conversation:')) return false;
    return recordOf(value).conversationId !== undefined && key.endsWith(id) || recordOf(value).conversationId === id || key === id || key.endsWith(`:${id}`);
  });
  assert.ok(found !== undefined, `conversation ${id} must be committed`);
  return recordOf(found[1]);
}

/** Original identity keys still match the committed call; the key set does not grow past the three facts. */
function assertIdentity(context: Facts, session: Session, name: string): void {
  const call = succeededCall(session, context.callRef);
  assert.deepEqual(Object.keys(context).sort(), [...KEYS].sort());
  assert.equal(context.name, name);
  assert.equal(context.callRef, call.callRef);
  assert.equal(context.turnId, call.turnId);
  assert.equal(context.requestId, call.requestId);
  for (const key of IDENTITY) assert.equal(typeof context[key], 'string');
}

function assertAuthorizationUnchanged(accesses: readonly string[][]): void {
  assert.ok(accesses.length > 0);
  const extra = ['configurationKey', 'generation', 'parentConversationId'];
  assert.ok(accesses.every(keys => extra.every(key => !keys.includes(key))));
}

/** Public ToolContext must already carry the three conversation facts. */
function recordedContext(context: ToolContext): Facts {
  return context;
}

function tool(name: string, schema: Record<string, unknown>, contexts: Facts[]): ToolDefinition {
  return defineTool({
    name,
    description: `Record one ${name} dispatch.`,
    parameters: schema,
    execute: (_args, context) => {
      contexts.push(recordedContext(context));
      return { ok: true };
    },
  });
}

function cleanup(t: TestContext): { dataDir: string; servers: AgentServer[] } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-context-'));
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { dataDir, servers };
}

test('interactive root tool call has no configuration or parent', async t => {
  const contexts: Facts[] = [];
  const accesses: string[][] = [];
  const authorize: Authorize = access => {
    accesses.push(Object.keys(access));
    return true;
  };
  const { dataDir, servers } = cleanup(t);
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'echo', arguments: '{"word":"hi"}' }] },
    { text: 'done' },
  ]);
  const server = makeToolsServer(dataDir, protocol, { tools: [tool('echo', ECHO_SCHEMA, contexts)], authorize });
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'q')).wait(), { status: 'completed', output: 'done' });
  const context = contexts[0];
  assert.ok(context !== undefined);
  assertIdentity(context, session, 'echo');
  assert.equal(context.generation, 0);
  assert.equal(context.parentConversationId, null);
  assert.equal(context.configurationKey, null);
  const main = conversation(session, 'conversation');
  assert.equal(main.parent, undefined);
  assert.equal(main.configuration, undefined);
  assertAuthorizationUnchanged(accesses);
});

test('workflow investigation tool call reports the configuration name', async t => {
  const contexts: Facts[] = [];
  const accesses: string[][] = [];
  const authorize: Authorize = access => {
    accesses.push(Object.keys(access));
    return true;
  };
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    initial: content => JSON.parse(content) as unknown,
    advance: async (_state, ctx) => { ctx.finish(await ctx.investigate('lookup', 'probe', 'find')); },
    execute: { configurations: { probe: { model: 'prov/text', instructions: ROOT_PROBE, tools: ['fetch'], end: END_SCHEMA } } },
  });
  const { dataDir, servers } = cleanup(t);
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([
      { toolCalls: [{ id: 'c1', name: 'fetch', arguments: '{"q":"x"}' }] },
      { toolCalls: [{ id: 'c2', name: 'end', arguments: '{"answer":"found"}' }] },
    ]),
    registeredTools: [tool('fetch', FETCH_SCHEMA, contexts)],
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  const view = await (await session.submit('r1', '{}')).wait();
  assert.equal(view.status, 'completed');
  const context = contexts[0];
  assert.ok(context !== undefined);
  assertIdentity(context, session, 'fetch');
  const investigated = conversation(session, 'conversation:investigation:lookup');
  assert.equal(investigated.configuration, 'probe');
  assert.equal(context.configurationKey, 'probe');
  assert.equal(context.generation, 0);
  assert.equal(context.parentConversationId, null);
  assertAuthorizationUnchanged(accesses);
});

test('workflow investigation child reports its target, generation and parent', async t => {
  const contexts: Facts[] = [];
  const accesses: string[][] = [];
  const authorize: Authorize = access => {
    accesses.push(Object.keys(access));
    return true;
  };
  const delegation: DelegationInput = {
    maxGeneration: 2,
    maxChildren: 4,
    targets: { worker: { model: 'prov/text', instructions: CHILD_WORKER, tools: ['fetch'], end: END_SCHEMA } },
  };
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    initial: () => ({}),
    advance: async (_state, ctx) => { ctx.finish(await ctx.investigate('lookup', 'probe', 'find')); },
    execute: { configurations: { probe: { model: 'prov/text', instructions: ROOT_PROBE, end: END_SCHEMA } } },
    delegation,
  });
  const protocol = new Router(new Map<string, ProviderProtocol>([
    [ROOT_PROBE, new Lane([createCall('kid', 'worker'), observeChild(), toolResult(['end', '{"answer":"done"}'])])],
    [CHILD_WORKER, new Lane([toolResult(['fetch', '{"q":"x"}']), toolResult(['end', '{"answer":"ok"}'])])],
  ]));
  const { dataDir, servers } = cleanup(t);
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize,
    resolveCredential: () => 'secret',
    protocol,
    registeredTools: [tool('fetch', FETCH_SCHEMA, contexts)],
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  const view = await (await session.submit('r1', '{}')).wait();
  assert.equal(view.status, 'completed');
  const parent = conversation(session, 'conversation:investigation:lookup');
  const child = [...session.journal.records.entries()].find(([key]) => key.startsWith('conversation:child:'));
  assert.ok(child !== undefined);
  const record = recordOf(child[1]);
  const context = contexts[0];
  assert.ok(context !== undefined);
  assertIdentity(context, session, 'fetch');
  assert.ok(typeof record.generation === 'number' && record.generation >= 1);
  assert.equal(context.generation, record.generation);
  assert.equal(context.parentConversationId, parent.conversationId);
  assert.equal(context.parentConversationId, recordOf(record.parent).conversationId);
  assert.equal(record.configuration, undefined);
  assert.equal(context.configurationKey, record.target);
  assert.equal(context.configurationKey, 'worker');
  assertAuthorizationUnchanged(accesses);
});

test('delegated child tool call reports its target as configurationKey', async t => {
  const contexts: Facts[] = [];
  const accesses: string[][] = [];
  const authorize: Authorize = access => {
    accesses.push(Object.keys(access));
    return true;
  };
  const delegation: DelegationInput = {
    maxGeneration: 2,
    maxChildren: 4,
    targets: { probe: { model: 'prov/text', instructions: CHILD_MARKER, tools: ['echo'], end: END_SCHEMA } },
  };
  const channel = defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: PARENT_MARKER,
    // 委派 target 的可继承面是 channel 已解析工具,故这里声明上限。
    tools: ['echo'],
    delegation,
  });
  const protocol = new Router(new Map<string, ProviderProtocol>([
    [PARENT_MARKER, new Lane([createCall('kid', 'probe'), observeChild(), textResult('done')])],
    [CHILD_MARKER, new Lane([toolResult(['echo', '{"word":"hi"}']), toolResult(['end', '{"answer":"found"}'])])],
  ]));
  const { dataDir, servers } = cleanup(t);
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize,
    resolveCredential: () => 'secret',
    protocol,
    registeredTools: [tool('echo', ECHO_SCHEMA, contexts)],
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  const parent = conversation(session, 'conversation');
  const child = [...session.journal.records.entries()].find(([key]) => key.startsWith('conversation:child:'));
  assert.ok(child !== undefined);
  const record = recordOf(child[1]);
  const context = contexts[0];
  assert.ok(context !== undefined);
  assertIdentity(context, session, 'echo');
  assert.ok(context.generation >= 1);
  assert.equal(context.generation, record.generation);
  assert.equal(context.parentConversationId, parent.conversationId);
  assert.equal(context.parentConversationId, recordOf(record.parent).conversationId);
  assert.equal(context.configurationKey, record.target);
  assert.equal(context.configurationKey, 'probe');
  assertAuthorizationUnchanged(accesses);
});
