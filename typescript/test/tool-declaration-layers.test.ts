/** Conversation tool declarations: omitted, explicit empty, and explicit names.

    `channel.tools` stays the interactive ceiling; that declaration normalises
    its own omission and explicit `[]`. A workflow/loop configuration and every
    delegation target keep the three-state `tools` declaration: omitted (or
    null) inherits the inheritable face — the whole registration for a
    channel with no ceiling, the channel's resolved tools for an interactive
    target — `[]` selects no user tools, and an explicit list intersects that
    face. An unregistered name refuses assembly with `invalid-channel`; a
    refresh drops a departed name instead of refusing the refresh. The
    implementation hash stays on the declared names, so a different resolved
    face never moves it; an omitted declaration, an explicit `[]` and a named
    list are three deployment statements, so the hash keeps them apart. A
    public `tools` option is projected from the same face: a position that
    declared its own names checks them here, and an omitted one defers the
    option to assembly (see `configuration-tool-intersection.test.ts`). */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import type { Transport } from '@modelcontextprotocol/sdk/shared/transport.js';
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';

import {
  createAgentServer, defineInteractiveChannel, defineLoopChannel, defineMcpTools, defineTool, defineWorkflowChannel, ServiceError,
} from '../src/index.js';
import type { McpToolSource, WorkflowContext } from '../src/index.js';
import { mcpRuntime } from '../src/core/tool/mcp.js';
import type { McpDeclaredSource } from '../src/core/tool/mcp.js';
import type { Channel } from '../src/definitions/channel.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { WorkflowBinding, WorkflowChannel, WorkflowChannelInput, WorkflowConfiguration, WorkflowConfigurationInput, WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { ModelEvent, ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { implementationDescriptor } from '../src/server/implementation.js';
import type { Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';
import type { ToolStep } from './fakes.js';

const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const SCHEMA = { type: 'object', properties: {} };
const INVESTIGATE = 'Investigate.';
const CHILD = 'Help the child.';
const COMMAND = ['python', '-m', 'mcp_demo'] as const;
const SYSTEM = new Set(['end', 'read_artifact']);

/** One registered local tool with no behavior of its own. */
function tool(name: string): ToolDefinition {
  return defineTool({ name, description: name, parameters: SCHEMA, execute: () => ({}) });
}

function names(tools: readonly ToolDefinition[]): string[] {
  return tools.map(definition => definition.name);
}

function textResult(text: string): ToolStep {
  return { text };
}

function toolResult(...calls: readonly [string, string][]): ToolStep {
  const toolCalls: ModelToolCall[] = calls.map(([name, args], index) => ({ id: `call_${index}`, name, arguments: args }));
  return { toolCalls };
}

/** Ordinary user-tool names of one frozen request, in face order. */
function userTools(request: ModelRequest): string[] {
  return (request.payload.tools ?? [])
    .map(spec => spec.name)
    .filter(name => !SYSTEM.has(name) && !name.startsWith('conversation_'));
}

/** The workflow's one investigation of `main`, finished by its candidate. */
async function investigateMain(_progress: WorkflowProgress, context: WorkflowContext): Promise<void> {
  context.finish(await context.investigate('k', 'main', 'go'));
}

type ConfigurationExtra = { tools?: readonly string[] };

/** One workflow channel whose configurations all investigate `main`. */
function flowChannel(configurations: Readonly<Record<string, ConfigurationExtra>> = { main: {} }, assembly: Partial<WorkflowChannelInput> = {}): WorkflowChannel {
  const declared: Record<string, WorkflowConfigurationInput> = {};
  for (const [name, extra] of Object.entries(configurations)) {
    declared[name] = { model: 'prov/text', instructions: INVESTIGATE, end: END_SCHEMA, ...extra };
  }
  return defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: declared },
    initial: () => ({}),
    advance: investigateMain,
    ...assembly,
  });
}

/** One workflow channel with a single `helper` target. */
function delegatingChannel(target: ConfigurationExtra = {}, assembly: Partial<WorkflowChannelInput> = {}): WorkflowChannel {
  const delegation: DelegationInput = {
    maxGeneration: 2,
    maxChildren: 2,
    targets: { helper: { model: 'prov/text', instructions: CHILD, end: END_SCHEMA, ...target } },
  };
  return flowChannel({ main: {} }, { delegation, ...assembly });
}

type Assembly = { tools?: readonly ToolDefinition[]; mcpSources?: readonly McpToolSource[] };

/** One fresh volume directory and a server that closes with this test. */
function assemble(t: TestContext, channel: Channel, protocol: ProviderProtocol, extra: Assembly = {}): AgentServer {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-layers-'));
  let server: AgentServer;
  try {
    server = createAgentServer({
      dataDir,
      channels: [channel],
      providers: [PROVIDER],
      ...(extra.tools === undefined ? {} : { registeredTools: extra.tools }),
      ...(extra.mcpSources === undefined ? {} : { mcpSources: extra.mcpSources }),
      authorize: () => true,
      resolveCredential: () => 'secret',
      protocol,
    }) as AgentServer;
  } catch (error) {
    rmSync(dataDir, { recursive: true, force: true });
    throw error;
  }
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return server;
}

/** Open a workflow session and run its investigation to completion. */
async function investigate(t: TestContext, channel: WorkflowChannel, registered: readonly string[]): Promise<{ session: Session; protocol: ScriptedProtocol }> {
  const protocol = new ScriptedProtocol([toolResult(['end', '{"answer": "ok"}'])]);
  const server = assemble(t, channel, protocol, { tools: registered.map(tool) });
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'ok' } });
  return { session, protocol };
}

/** Protocol double routing each stream to the lane named by its system prefix. */
class Router implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];

  constructor(private readonly lanes: ReadonlyMap<string, ScriptedProtocol>) {}

  stream(request: ModelRequest): AsyncIterable<ModelEvent> {
    this.requests.push(request);
    const prefix = request.payload.messages[0]?.content ?? '';
    for (const [marker, lane] of this.lanes) {
      if (prefix.includes(marker)) return lane.stream(request);
    }
    throw new Error(`unknown conversation lane: ${prefix.slice(0, 40)}`);
  }
}

/** The frozen request of the conversation whose prefix carries `marker`. */
function requestOf(protocol: Router, marker: string): ModelRequest {
  const found = protocol.requests.find(request => (request.payload.messages[0]?.content ?? '').includes(marker));
  assert.ok(found !== undefined, `no frozen request for ${marker}`);
  return found;
}

/** Run one investigation that creates its `helper` child; return the child's face. */
async function childTools(t: TestContext, channel: WorkflowChannel, registered: readonly string[]): Promise<string[]> {
  const parent = new ScriptedProtocol([
    toolResult(['conversation_create', JSON.stringify({ key: 'c', target: 'helper', material: 'm' })]),
    toolResult(['end', '{"answer": "ok"}']),
  ]);
  const child = new ScriptedProtocol([toolResult(['end', '{"answer": "ok"}'])]);
  const protocol = new Router(new Map([[INVESTIGATE, parent], [CHILD, child]]));
  const server = assemble(t, channel, protocol, { tools: registered.map(tool) });
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'ok' } });
  return userTools(requestOf(protocol, CHILD));
}

/** Run one interactive turn that creates its `helper` child; return the child's face. */
async function interactiveChildTools(t: TestContext, targetTools: readonly string[] | undefined, channelTools: readonly string[]): Promise<string[]> {
  const parent = new ScriptedProtocol([
    toolResult(['conversation_create', JSON.stringify({ key: 'c', target: 'helper', material: 'm' })]),
    textResult('done'),
  ]);
  const child = new ScriptedProtocol([toolResult(['end', '{"answer": "ok"}'])]);
  const protocol = new Router(new Map([['Chat.', parent], [CHILD, child]]));
  const target = { model: 'prov/text', instructions: CHILD, end: END_SCHEMA, ...(targetTools === undefined ? {} : { tools: targetTools }) };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: channelTools,
    delegation: { maxGeneration: 2, maxChildren: 2, targets: { helper: target } },
  });
  const server = assemble(t, channel, protocol, { tools: ['alpha', 'beta', 'gamma'].map(tool) });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  return userTools(requestOf(protocol, CHILD));
}

test('the declaration keeps omission, null, an empty list and a copied list apart', () => {
  const omitted = flowChannel({ main: {} });
  const nulled = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { main: { model: 'prov/text', instructions: INVESTIGATE, end: END_SCHEMA, tools: null as unknown as readonly string[] } } },
    initial: () => ({}),
    advance: investigateMain,
  });
  const empty = flowChannel({ main: { tools: [] } });
  const chosen = flowChannel({ main: { tools: ['beta'] } });
  assert.equal(omitted.execute.configurations.main?.tools, undefined);
  assert.equal(nulled.execute.configurations.main?.tools, undefined);
  assert.deepEqual(empty.execute.configurations.main?.tools, []);
  assert.deepEqual(chosen.execute.configurations.main?.tools, ['beta']);
  // 冻结名单与调用方列表分离。
  const declared = ['beta'];
  const frozen = flowChannel({ main: { tools: declared } });
  declared.push('alpha');
  declared[0] = 'replaced';
  assert.deepEqual(frozen.execute.configurations.main?.tools, ['beta']);
});

test('an omitted configuration inherits every registered user tool', async t => {
  const { session, protocol } = await investigate(t, flowChannel({ main: {} }), ['alpha', 'beta']);
  assert.deepEqual(userTools(protocol.requests[0]), ['alpha', 'beta']);
  assert.equal(session.configurations.get('main')?.configuration.tools, undefined);
  assert.deepEqual(names(session.configurations.get('main')?.tools ?? []), ['alpha', 'beta']);
});

test('a loop configuration resolves the same three states', async t => {
  const channel = defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 3_600_000,
    execute: { configurations: {
      main: { model: 'prov/text', instructions: INVESTIGATE, end: END_SCHEMA },
      pinned: { model: 'prov/text', instructions: INVESTIGATE, end: END_SCHEMA, tools: ['beta'] },
      bare: { model: 'prov/text', instructions: INVESTIGATE, end: END_SCHEMA, tools: [] },
    } },
    initial: () => ({}),
    advance: () => undefined,
  });
  const server = assemble(t, channel, new ScriptedProtocol([]), { tools: ['alpha', 'beta'].map(tool) });
  const session = server.createSession({ channel: 'tick', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(names(session.configurations.get('main')?.tools ?? []), ['alpha', 'beta']);
  assert.deepEqual(names(session.configurations.get('pinned')?.tools ?? []), ['beta']);
  assert.deepEqual(names(session.configurations.get('bare')?.tools ?? []), []);
});

test('an explicit empty list selects no user tools and keeps the system tools', async t => {
  const { protocol } = await investigate(t, flowChannel({ main: { tools: [] } }), ['alpha', 'beta']);
  assert.deepEqual(userTools(protocol.requests[0]), []);
  assert.deepEqual(protocol.requests[0].payload.tools?.map(spec => spec.name), ['end', 'read_artifact']);
});

test('an explicit list intersects the inheritable face', async t => {
  const { protocol } = await investigate(t, flowChannel({ main: { tools: ['beta'] } }), ['alpha', 'beta']);
  assert.deepEqual(userTools(protocol.requests[0]), ['beta']);
});

test('an unregistered explicit name refuses assembly', async t => {
  const channel = flowChannel({ main: { tools: ['beta', 'missing'] } });
  assert.deepEqual(channel.execute.configurations.main?.tools, ['beta', 'missing']);
  assert.throws(() => assemble(t, channel, new ScriptedProtocol([]), { tools: ['alpha', 'beta'].map(tool) }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-channel');
    return true;
  });
});

test('a delegation target uses the same three states', async t => {
  assert.deepEqual(await childTools(t, delegatingChannel(), ['alpha', 'beta']), ['alpha', 'beta']);
  assert.deepEqual(await childTools(t, delegatingChannel({ tools: [] }), ['alpha', 'beta']), []);
  assert.deepEqual(await childTools(t, delegatingChannel({ tools: ['beta'] }), ['alpha', 'beta']), ['beta']);
  assert.throws(() => assemble(t, delegatingChannel({ tools: ['beta', 'missing'] }), new ScriptedProtocol([]), { tools: ['alpha', 'beta'].map(tool) }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-channel');
    return true;
  });
});

test('an interactive delegation target inherits the channel ceiling', async t => {
  // channel 允许 alpha/beta,注册面另有 gamma:省略继承上限;显式 [beta, gamma]
  // 只留 beta,不因 gamma 已注册而拒绝。
  assert.deepEqual(await interactiveChildTools(t, undefined, ['alpha', 'beta']), ['alpha', 'beta']);
  assert.deepEqual(await interactiveChildTools(t, ['beta', 'gamma'], ['alpha', 'beta']), ['beta']);
  assert.deepEqual(await interactiveChildTools(t, [], ['alpha', 'beta']), []);
});

test('the interactive channel keeps its own omission and empty normalization', async t => {
  const omitted = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.' });
  const empty = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: [] });
  assert.deepEqual(omitted.tools, []);
  assert.deepEqual(empty.tools, []);
  for (const channel of [omitted, empty]) {
    const protocol = new ScriptedProtocol([textResult('done')]);
    const server = assemble(t, channel, protocol, { tools: [tool('alpha')] });
    const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
    assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
    assert.equal(protocol.requests[0].payload.tools, undefined);
  }
});

/** One deployment's canonical descriptor, built from its declared configurations.

    The resolved face each configuration's tools intersect stays empty here: the
    descriptor must not read it, and this test only asserts the declaration. */
function described(channel: WorkflowChannel): Record<string, unknown> {
  const resolved = (configuration: WorkflowConfiguration): WorkflowBinding =>
    ({ configuration, provider: PROVIDER, model: PROVIDER.models[0], tools: [] });
  const configurations = new Map<string, WorkflowBinding>();
  for (const [name, configuration] of Object.entries(channel.execute.configurations)) configurations.set(name, resolved(configuration));
  const { delegation } = channel;
  const resolvedDelegation = delegation === undefined ? undefined : {
    maxGeneration: delegation.maxGeneration,
    maxChildren: delegation.maxChildren,
    targets: new Map(Object.entries(delegation.targets).map(([name, configuration]): [string, WorkflowBinding] => [name, resolved(configuration)])),
  };
  return implementationDescriptor(channel, PROVIDER, PROVIDER.models[0], configurations, resolvedDelegation);
}

/** The descriptor's declared `tools` state for one workflow configuration. */
function describedTools(channel: WorkflowChannel, name: string): unknown {
  return (described(channel).configurations as Record<string, { tools: unknown }>)[name].tools;
}

/** The descriptor's declared `tools` state for one delegation target. */
function describedTargetTools(channel: WorkflowChannel, name: string): unknown {
  return (described(channel).delegation as { targets: Record<string, { tools: unknown }> }).targets[name].tools;
}

/** The availableHash one deployment binds at createSession, without running it. */
function deployedHash(t: TestContext, channel: WorkflowChannel, registered: readonly string[]): string {
  const server = assemble(t, channel, new ScriptedProtocol([]), { tools: registered.map(tool) });
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  return session.view().implementation!.availableHash;
}

test('the descriptor keeps the omitted, the empty and the canonical name states', () => {
  // conversation 配置与 delegation target 共用同一声明形状:省略 → null(继承),
  // 显式 [] → [],名单 → 排序去重。interactive channel 的 tools 由 channel 自身
  // 归一,不走这三态。
  const channel = flowChannel({ main: {}, bare: { tools: [] }, pinned: { tools: ['b', 'a'] } });
  assert.equal(describedTools(channel, 'main'), null);
  assert.deepEqual(describedTools(channel, 'bare'), []);
  assert.deepEqual(describedTools(channel, 'pinned'), ['a', 'b']);
  assert.equal(describedTargetTools(delegatingChannel(), 'helper'), null);
  assert.deepEqual(describedTargetTools(delegatingChannel({ tools: [] }), 'helper'), []);
  assert.deepEqual(describedTargetTools(delegatingChannel({ tools: ['b', 'a'] }), 'helper'), ['a', 'b']);
});

test('the deployment hash keeps an omitted, an empty and a named declaration apart', async t => {
  // 同一注册面(alpha/beta)下的三种声明:省略继承、显式 [] 无用户工具、
  // 显式 [beta] 只声明 beta。
  const registered = ['alpha', 'beta'];
  const inherited = deployedHash(t, flowChannel({ main: {} }), registered);
  const empty = deployedHash(t, flowChannel({ main: { tools: [] } }), registered);
  const named = deployedHash(t, flowChannel({ main: { tools: ['beta'] } }), registered);
  assert.notEqual(inherited, empty);
  assert.notEqual(inherited, named);
  assert.notEqual(empty, named);
});

test('the implementation hash stays on the declared names when the face moves', async t => {
  const channel = flowChannel({ main: {}, pinned: { tools: ['beta'] } });
  const first = assemble(t, channel, new ScriptedProtocol([]), { tools: ['alpha', 'beta'].map(tool) });
  const second = assemble(t, channel, new ScriptedProtocol([]), { tools: ['beta', 'gamma', 'alpha'].map(tool) });
  const narrow = first.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  const wide = second.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  // 解析面确实不同:省略继承注册面,显式名单仍按声明。
  assert.deepEqual(names(narrow.configurations.get('main')?.tools ?? []), ['alpha', 'beta']);
  assert.deepEqual(names(wide.configurations.get('main')?.tools ?? []), ['beta', 'gamma', 'alpha']);
  assert.deepEqual(names(narrow.configurations.get('pinned')?.tools ?? []), ['beta']);
  const hashed = narrow.view().implementation?.availableHash;
  assert.equal(wide.view().implementation?.availableHash, hashed);
  // 省略与显式空名单是两种部署声明,继承面相同也各有一个哈希。
  const empty = flowChannel({ main: { tools: [] }, pinned: { tools: ['beta'] } });
  const other = assemble(t, empty, new ScriptedProtocol([]), { tools: ['alpha', 'beta'].map(tool) });
  const emptyHash = other.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL }).view().implementation?.availableHash;
  assert.notEqual(emptyHash, hashed);
  // 显式声明在注册面加减下也保持:空名单仍是空名单。
  const widerEmpty = assemble(t, empty, new ScriptedProtocol([]), { tools: ['beta', 'gamma'].map(tool) });
  assert.equal(widerEmpty.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL }).view().implementation?.availableHash, emptyHash);
  // 声明名不同的部署另有一个哈希。
  const named = flowChannel({ main: { tools: ['alpha'] }, pinned: { tools: ['beta'] } });
  const third = assemble(t, named, new ScriptedProtocol([]), { tools: ['alpha', 'beta'].map(tool) });
  assert.notEqual(third.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL }).view().implementation?.availableHash, hashed);
});

/** One in-process MCP server with a mutable tool table. */
class MemoryMcp {
  tools: Record<string, { description: string; schema: Record<string, unknown> }> = {};
  private readonly tasks: Promise<void>[] = [];

  serve(transport: Transport): void {
    const server = new Server({ name: 'in-process', version: '0.0.0' }, { capabilities: { tools: {} } });
    server.setRequestHandler(ListToolsRequestSchema, () => ({
      tools: Object.entries(this.tools).map(([name, entry]) => ({ name, description: entry.description, inputSchema: entry.schema })),
    }));
    server.setRequestHandler(CallToolRequestSchema, () => ({ content: [{ type: 'text' as const, text: 'ok' }] }));
    this.tasks.push(server.connect(transport));
  }

  async stop(): Promise<void> {
    await Promise.allSettled(this.tasks);
  }
}

/** Route the optional MCP client to this in-process server for one test. */
function installTransport(t: TestContext, memory: MemoryMcp): void {
  const original = mcpRuntime.stdioTransport;
  mcpRuntime.stdioTransport = async (_source: McpDeclaredSource) => {
    const [client, remote] = InMemoryTransport.createLinkedPair();
    memory.serve(remote);
    return client;
  };
  t.after(() => {
    mcpRuntime.stdioTransport = original;
  });
}

test('a refresh drops departed names and enters new ones without moving the hash', async t => {
  const memory = new MemoryMcp();
  t.after(() => memory.stop());
  memory.tools.greet = { description: 'Greet.', schema: structuredClone(SCHEMA) };
  installTransport(t, memory);
  const source = defineMcpTools({ command: COMMAND });
  await source.connect();
  const channel = flowChannel({ main: {}, bare: { tools: [] }, pinned: { tools: ['mcp_greet'] } });
  const server = assemble(t, channel, new ScriptedProtocol([]), { tools: [tool('alpha')], mcpSources: [source] });
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  const hashed = session.view().implementation?.availableHash;
  assert.deepEqual(names(session.configurations.get('main')?.tools ?? []), ['alpha', 'mcp_greet']);
  assert.deepEqual(names(session.configurations.get('bare')?.tools ?? []), []);
  assert.deepEqual(names(session.configurations.get('pinned')?.tools ?? []), ['mcp_greet']);

  delete memory.tools.greet;
  memory.tools.farewell = { description: 'Say goodbye.', schema: structuredClone(SCHEMA) };
  assert.deepEqual(await server.refreshMcpTools(source), { added: ['mcp_farewell'], removed: ['mcp_greet'] });
  // 显式名单里的名字消失只是退出面,不拒绝刷新;继承面自动接纳新名字。
  assert.deepEqual(names(session.configurations.get('main')?.tools ?? []), ['alpha', 'mcp_farewell']);
  assert.deepEqual(names(session.configurations.get('bare')?.tools ?? []), []);
  assert.deepEqual(names(session.configurations.get('pinned')?.tools ?? []), []);
  // 声明未被刷新改写:省略仍是省略,显式空名单仍是空名单。
  assert.equal(session.configurations.get('main')?.configuration.tools, undefined);
  assert.deepEqual(session.configurations.get('bare')?.configuration.tools, []);
  assert.equal(session.view().implementation?.availableHash, hashed);
  assert.ok(session.view().implementation?.compatible);
});

test('an omitted conversation defers its tools selector to assembly', t => {
  // 声明期看不到继承面:打开 `tools` 不再报错,只是此刻不投影该选项。
  const deferred = flowChannel({ main: {} }, { configuration: { conversations: { main: { tools: ['alpha'] } } } });
  assert.deepEqual(deferred.configuration?.options, {});
  assert.deepEqual(deferred.configuration?.values, {});
  const target = delegatingChannel({}, { configuration: { conversations: { 'delegate:helper': { tools: [] } } } });
  assert.deepEqual(target.configuration?.options, {});
  assert.deepEqual(target.configuration?.values, {});
  // 显式空名单的位置仍可打开:选择器只能收窄到无用户工具。
  const open = flowChannel({ main: { tools: [] } }, { configuration: { conversations: { main: { tools: [] } } } });
  assert.deepEqual(open.configuration?.options.conversations?.main?.tools, []);
  assert.deepEqual(open.configuration?.values.conversations?.main?.tools, []);
  // 装配后省略位置才得到该面:选项只留声明过的名字,默认就是整个面。
  const server = assemble(t, deferred, new ScriptedProtocol([]), { tools: ['alpha', 'beta'].map(tool) });
  const view = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL }).configuration();
  assert.deepEqual(view.options.conversations?.main?.tools, ['alpha']);
  assert.deepEqual(view.values.conversations?.main?.tools, ['alpha', 'beta']);
});
