/** Public configuration `tools` options follow the assembled effective face.

    Declaration time can only name the tools a declaration fixes: a
    conversation that omitted `tools` inherits a face only assembly resolves,
    and an explicit list is narrowed by the server registry and, for an
    interactive channel, by its declared ceiling. `createAgentServer`
    therefore freezes each adopted channel's surface again over those faces:
    the `tools` option stays within the face, its host default becomes the
    face, and a PUT outside the option stays `invalid-configuration`. The
    host's declaration, its defaults and the implementation hash keep the
    declared names, and a session keeps the snapshot it was created with
    across an MCP refresh. Mirrors
    python/tests/test_configuration_tool_intersection.py. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import type { Transport } from '@modelcontextprotocol/sdk/shared/transport.js';
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';

import {
  createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineMcpTools, defineTool, defineWorkflowChannel, ServiceError,
} from '../src/index.js';
import type { McpToolSource } from '../src/index.js';
import { mcpRuntime } from '../src/core/tool/mcp.js';
import type { McpDeclaredSource } from '../src/core/tool/mcp.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ConfigurationDeclaration, ConfigurationValues, ConfigurationView } from '../src/definitions/configuration.js';
import type { InteractiveChannel } from '../src/definitions/interactiveChannel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { WorkflowChannel } from '../src/definitions/workflowChannel.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { ToolStep } from './fakes.js';

const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const SCHEMA = { type: 'object', properties: {} };
const CHAT = 'Chat briefly.';
const CHILD = 'Help the child.';
const INVESTIGATE = 'Investigate.';
const COMMAND = ['python', '-m', 'mcp_demo'] as const;
const SYSTEM = new Set(['end', 'read_artifact']);

/** One registered local tool with no behavior of its own. */
function tool(name: string): ToolDefinition {
  return defineTool({ name, description: name, parameters: SCHEMA, execute: () => ({}) });
}

function toolResult(...calls: readonly [string, string][]): ToolStep {
  return { toolCalls: calls.map(([name, args], index) => ({ id: `call_${index}`, name, arguments: args })) };
}

function textResult(text: string): ToolStep {
  return { text };
}

/** Ordinary user-tool names of one frozen request, in face order. */
function userTools(request: ModelRequest): string[] {
  return (request.payload.tools ?? [])
    .map(spec => spec.name)
    .filter(name => !SYSTEM.has(name) && !name.startsWith('conversation_'));
}

function optionTools(view: ConfigurationView, selector: string): readonly string[] | undefined {
  return view.options.conversations?.[selector]?.tools;
}

function valueTools(view: ConfigurationView, selector: string): readonly string[] | undefined {
  return view.values.conversations?.[selector]?.tools;
}

/** The selection one admitted input froze, read back from its committed record. */
function selectionOf(session: Session, requestId: string): ConfigurationValues {
  const record = session.journal.records.get(`input:${requestId}`) as { selection?: ConfigurationValues } | undefined;
  assert.ok(record?.selection !== undefined, `input:${requestId} fixed a selection`);
  return record.selection;
}

/** The effective user-tool names one assembled session's selector really has.

    `main` is the interactive channel's declared tools narrowed by the
    registry, each workflow/loop configuration is its binding's face, and
    `delegate:<target>` is the target binding's face. */
function faceOf(session: Session, selector: string): string[] {
  if (selector.startsWith('delegate:')) {
    const target = session.delegation?.targets.get(selector.slice('delegate:'.length));
    assert.ok(target !== undefined, `no assembled target for ${selector}`);
    return target.tools.map(definition => definition.name);
  }
  if (selector === 'main' && session.channel.kind === 'interactive') {
    const declared = new Set(session.channel.tools);
    return [...session.tools.keys()].filter(name => declared.has(name));
  }
  const binding = session.configurations.get(selector);
  assert.ok(binding !== undefined, `no assembled binding for ${selector}`);
  return binding.tools.map(definition => definition.name);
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

type ChatOptions = { tools?: readonly string[]; targetTools?: readonly string[]; configuration?: ConfigurationDeclaration };

/** One interactive channel whose single `helper` target is a delegated child. */
function chatChannel(options: ChatOptions = {}): InteractiveChannel {
  const target = {
    model: 'prov/text',
    instructions: CHILD,
    end: END_SCHEMA,
    ...(options.targetTools === undefined ? {} : { tools: options.targetTools }),
  };
  return defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: CHAT,
    tools: options.tools ?? ['alpha', 'beta'],
    delegation: { maxGeneration: 2, maxChildren: 2, targets: { helper: target } },
    ...(options.configuration === undefined ? {} : { configuration: options.configuration }),
  });
}

type FlowOptions = { tools?: readonly string[]; configuration?: ConfigurationDeclaration };

/** One workflow channel whose `main` configuration runs one investigation. */
function flowChannel(options: FlowOptions = {}): WorkflowChannel {
  return defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: {
      main: {
        model: 'prov/text',
        instructions: INVESTIGATE,
        end: END_SCHEMA,
        ...(options.tools === undefined ? {} : { tools: options.tools }),
      },
    } },
    initial: () => ({ stage: 0 }),
    advance: (_progress, context) => {
      context.finish('done');
    },
    ...(options.configuration === undefined ? {} : { configuration: options.configuration }),
  });
}

type Assembly = { tools?: readonly string[]; mcpSources?: readonly McpToolSource[]; protocol?: ProviderProtocol };

type Assembled = { server: AgentServer; dataDir: string };

/** One fresh volume directory and a server that closes with this test. */
function assemble(t: TestContext, channels: readonly Channel[], extra: Assembly = {}): Assembled {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-config-tools-'));
  let server: AgentServer;
  try {
    server = createAgentServer({
      dataDir,
      channels,
      providers: [PROVIDER],
      ...(extra.tools === undefined ? {} : { registeredTools: extra.tools.map(tool) }),
      ...(extra.mcpSources === undefined ? {} : { mcpSources: extra.mcpSources }),
      authorize: () => true,
      resolveCredential: () => 'secret',
      protocol: extra.protocol ?? new ScriptedProtocol([]),
    }) as AgentServer;
  } catch (error) {
    rmSync(dataDir, { recursive: true, force: true });
    throw error;
  }
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { server, dataDir };
}

function create(server: AgentServer, channel: string): Session {
  return server.createSession({ channel, sessionId: randomUUID(), principal: PRINCIPAL });
}

test('an omitted target declaration opens the face it inherits', async t => {
  const channel = chatChannel({
    tools: ['alpha', 'beta'],
    configuration: { conversations: { 'delegate:helper': { tools: ['alpha', 'beta'] } } },
  });
  const parent = new ScriptedProtocol([
    toolResult(['conversation_create', JSON.stringify({ key: 'c', target: 'helper', material: 'm' })]),
    textResult('done'),
  ]);
  const child = new ScriptedProtocol([toolResult(['end', '{"answer": "ok"}'])]);
  const protocol = new Router(new Map([[CHAT, parent], [CHILD, child]]));
  const { server } = assemble(t, [channel], { tools: ['alpha', 'beta'], protocol });
  const session = create(server, 'chat');
  const view = session.configuration();
  assert.deepEqual(optionTools(view, 'delegate:helper'), ['alpha', 'beta']);
  assert.deepEqual(valueTools(view, 'delegate:helper'), ['alpha', 'beta']);
  assert.deepEqual(faceOf(session, 'delegate:helper'), ['alpha', 'beta']);

  const chosen = session.configure({ conversations: { 'delegate:helper': { tools: ['beta'] } } }, { branchId: view.branchId });
  assert.deepEqual(chosen.options, view.options);
  assert.deepEqual(valueTools(chosen, 'delegate:helper'), ['beta']);
  const submission = await session.submit('r1', 'go');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  assert.deepEqual(selectionOf(session, 'r1').conversations?.['delegate:helper']?.tools, ['beta']);
  assert.deepEqual(userTools(requestOf(protocol, CHILD)), ['beta']);
});

test('a target declaration is narrowed to the channel ceiling', async t => {
  // target 声明 beta/gamma,channel 上限 alpha/beta:有效面只有 beta。
  const channel = chatChannel({
    tools: ['alpha', 'beta'],
    targetTools: ['beta', 'gamma'],
    configuration: { conversations: { 'delegate:helper': { tools: ['beta', 'gamma'] } } },
  });
  const parent = new ScriptedProtocol([
    toolResult(['conversation_create', JSON.stringify({ key: 'c', target: 'helper', material: 'm' })]),
    textResult('done'),
  ]);
  const child = new ScriptedProtocol([toolResult(['end', '{"answer": "ok"}'])]);
  const protocol = new Router(new Map([[CHAT, parent], [CHILD, child]]));
  const { server } = assemble(t, [channel], { tools: ['alpha', 'beta', 'gamma'], protocol });
  const session = create(server, 'chat');
  const view = session.configuration();
  const branchId = view.branchId;
  assert.deepEqual(optionTools(view, 'delegate:helper'), ['beta']);
  assert.deepEqual(valueTools(view, 'delegate:helper'), ['beta']);
  assert.deepEqual(faceOf(session, 'delegate:helper'), ['beta']);

  const accepted = session.configure({ conversations: { 'delegate:helper': { tools: ['beta'] } } }, { branchId });
  assert.deepEqual(valueTools(accepted, 'delegate:helper'), ['beta']);
  for (const rejected of [['gamma'], ['alpha']]) {
    assert.throws(
      () => session.configure({ conversations: { 'delegate:helper': { tools: rejected } } }, { branchId }),
      (error: unknown) => error instanceof ServiceError && error.code === 'invalid-configuration' && error.status === 400,
      JSON.stringify(rejected),
    );
  }
  // 省略选择时固定的是有效面,不是声明的 gamma。
  const fresh = create(server, 'chat');
  const submission = await fresh.submit('r1', 'go');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  assert.deepEqual(selectionOf(fresh, 'r1').conversations?.['delegate:helper']?.tools, ['beta']);
  assert.deepEqual(userTools(requestOf(protocol, CHILD)), ['beta']);
});

test('a workflow configuration that omitted tools opens the registered face', async t => {
  const channel = flowChannel({ configuration: { conversations: { main: { tools: ['alpha', 'beta'] } } } });
  const { server } = assemble(t, [channel], { tools: ['alpha', 'beta'] });
  const session = create(server, 'flow');
  const view = session.configuration();
  assert.deepEqual(optionTools(view, 'main'), ['alpha', 'beta']);
  assert.deepEqual(valueTools(view, 'main'), ['alpha', 'beta']);
  assert.deepEqual(faceOf(session, 'main'), ['alpha', 'beta']);
  const chosen = session.configure({ conversations: { main: { tools: ['beta'] } } }, { branchId: view.branchId });
  assert.deepEqual(valueTools(chosen, 'main'), ['beta']);
});

test('a loop configuration opens the face it inherits', t => {
  const channel = defineLoopChannel({
    name: 'tick',
    version: '1',
    intervalMs: 3_600_000,
    execute: { configurations: { main: { model: 'prov/text', instructions: INVESTIGATE, end: END_SCHEMA } } },
    initial: () => ({ stage: 0 }),
    advance: () => undefined,
    configuration: { conversations: { main: { tools: ['alpha', 'beta'] } } },
  });
  const { server } = assemble(t, [channel], { tools: ['alpha', 'beta'] });
  const session = create(server, 'tick');
  const view = session.configuration();
  assert.deepEqual(optionTools(view, 'main'), ['alpha', 'beta']);
  assert.deepEqual(valueTools(view, 'main'), ['alpha', 'beta']);
  assert.deepEqual(faceOf(session, 'main'), ['alpha', 'beta']);
  const chosen = session.configure({ conversations: { main: { tools: ['beta'] } } });
  assert.deepEqual(valueTools(chosen, 'main'), ['beta']);
});

test('an explicit position still checks its names against its own ceiling', () => {
  // 声明给出了上界的位置在声明期就拒绝面外名字;省略的位置才留到装配投影。
  assert.throws(
    () => defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: CHAT, tools: ['alpha'],
      configuration: { conversations: { main: { tools: ['beta'] } } },
    }),
    (error: unknown) => error instanceof ServiceError && error.code === 'invalid-configuration' && error.status === 400,
  );
});

test('an explicit empty list opens no user tools', async t => {
  const channel = flowChannel({ tools: [], configuration: { conversations: { main: { tools: [] } } } });
  const { server, dataDir } = assemble(t, [channel], { tools: ['alpha', 'beta'] });
  const session = create(server, 'flow');
  const view = session.configuration();
  assert.deepEqual(optionTools(view, 'main'), []);
  assert.deepEqual(valueTools(view, 'main'), []);
  assert.deepEqual(faceOf(session, 'main'), []);
  const path = join(dataDir, 'flow', `${session.sessionId}.jsonl`);
  const before = readFileSync(path);
  assert.throws(
    () => session.configure({ conversations: { main: { tools: ['alpha'] } } }, { branchId: view.branchId }),
    (error: unknown) => error instanceof ServiceError && error.code === 'invalid-configuration' && error.status === 400,
  );
  assert.deepEqual(readFileSync(path), before);
});

test('every public option and PUT stays inside the binding face', t => {
  const channel = chatChannel({
    tools: ['alpha', 'beta'],
    targetTools: ['beta', 'gamma'],
    configuration: { conversations: {
      main: { tools: ['alpha'] },
      'delegate:helper': { tools: ['beta', 'gamma'] },
    } },
  });
  const { server } = assemble(t, [channel], { tools: ['alpha', 'beta', 'gamma'] });
  const session = create(server, 'chat');
  const view = session.configuration();
  const branchId = view.branchId;
  for (const selector of ['main', 'delegate:helper']) {
    const face = faceOf(session, selector);
    const options = optionTools(view, selector) ?? [];
    assert.ok(options.every(name => face.includes(name)), `${selector}: options ${options} ⊆ ${face}`);
    assert.deepEqual(valueTools(view, selector), face);
    for (const name of options) {
      const chosen = session.configure({ conversations: { [selector]: { tools: [name] } } }, { branchId });
      assert.deepEqual(valueTools(chosen, selector), [name]);
    }
    for (const name of face.filter(item => !options.includes(item))) {
      assert.throws(
        () => session.configure({ conversations: { [selector]: { tools: [name] } } }, { branchId }),
        (error: unknown) => error instanceof ServiceError && error.code === 'invalid-configuration',
        `${selector}: ${name} is closed`,
      );
    }
  }
  // main 的宿主默认仍是 channel 上限,而配置声明只开放 alpha。
  assert.deepEqual(optionTools(view, 'main'), ['alpha']);
  assert.deepEqual(valueTools(view, 'main'), ['alpha', 'beta']);
});

test('the public surface does not move the implementation hash', t => {
  const surface: ConfigurationDeclaration = { conversations: { 'delegate:helper': { tools: ['alpha', 'beta'] } } };
  const opened = assemble(t, [chatChannel({ configuration: surface })], { tools: ['alpha', 'beta'] });
  const withSurface = create(opened.server, 'chat').view().implementation?.availableHash;
  const plain = assemble(t, [chatChannel()], { tools: ['alpha', 'beta'] });
  const withoutSurface = create(plain.server, 'chat').view().implementation?.availableHash;
  assert.equal(withoutSurface, withSurface);
});

test('assembly rebuilds from the frozen declaration, not the host object', t => {
  const surface: ConfigurationDeclaration = { conversations: { 'delegate:helper': { tools: ['alpha', 'beta'] } } };
  const channel = chatChannel({ configuration: surface });
  const declared = channel.configuration;
  // 声明期看不到继承面:该选择器只有装配后才出现 tools 选项。
  assert.deepEqual(declared?.options, {});
  assert.deepEqual(declared?.values, {});
  assert.notEqual(channel.configurationDeclaration, surface);
  surface.conversations!['delegate:helper']!.tools = [];
  const { server } = assemble(t, [channel], { tools: ['alpha', 'beta'] });
  const view = create(server, 'chat').configuration();
  assert.deepEqual(optionTools(view, 'delegate:helper'), ['alpha', 'beta']);
  assert.deepEqual(channel.configuration, declared);
});

test('generation keeps no tool selector', t => {
  assert.throws(
    () => defineGenerationChannel({
      name: 'gen', version: '1', model: 'prov/text', instructions: 'A.',
      configuration: { conversations: { generate: { tools: ['alpha'] } } },
    }),
    (error: unknown) => error instanceof ServiceError && error.code === 'invalid-configuration',
  );
  const channel = defineGenerationChannel({
    name: 'gen', version: '1', model: 'prov/text', instructions: 'A.',
    configuration: { conversations: { generate: { model: ['prov/text'] } } },
  });
  const { server } = assemble(t, [channel], { tools: ['alpha'] });
  const view = create(server, 'gen').configuration();
  assert.deepEqual(view.options.conversations?.generate, { model: ['prov/text'] });
  assert.deepEqual(view.values.conversations?.generate, { model: 'prov/text' });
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

function installTransport(t: TestContext, factory: (source: McpDeclaredSource) => Promise<unknown>): void {
  const original = mcpRuntime.stdioTransport;
  mcpRuntime.stdioTransport = factory;
  t.after(() => {
    mcpRuntime.stdioTransport = original;
  });
}

function memoryFactory(memory: MemoryMcp): (source: McpDeclaredSource) => Promise<unknown> {
  return async () => {
    const [client, remote] = InMemoryTransport.createLinkedPair();
    memory.serve(remote);
    return client;
  };
}

/** A transport that refuses the handshake, so a refresh cannot build a face. */
function brokenFactory(): (source: McpDeclaredSource) => Promise<unknown> {
  return async () => ({
    async start(): Promise<void> {
      throw new Error('no server process');
    },
    async close(): Promise<void> {},
    async send(): Promise<void> {},
  });
}

/** One assembly over both a workflow and an interactive channel. */
function mcpChannels(): Channel[] {
  const declared: ConfigurationDeclaration = { conversations: { main: { tools: ['mcp_greet', 'mcp_farewell'] } } };
  return [flowChannel({ configuration: declared }), chatChannel({ tools: ['mcp_greet', 'mcp_farewell'], configuration: declared })];
}

/** Open one server over the in-process MCP source. */
async function openMcp(t: TestContext, memory: MemoryMcp): Promise<{ server: AgentServer; source: McpToolSource }> {
  memory.tools.greet = { description: 'Greet.', schema: structuredClone(SCHEMA) };
  memory.tools.farewell = { description: 'Say goodbye.', schema: structuredClone(SCHEMA) };
  installTransport(t, memoryFactory(memory));
  const source = defineMcpTools({ command: COMMAND });
  await source.connect();
  t.after(async () => {
    await source.connection?.close();
    await memory.stop();
  });
  const { server } = assemble(t, mcpChannels(), { mcpSources: [source] });
  return { server, source };
}

test('a refresh rebuilds the surface of new sessions only', async t => {
  const memory = new MemoryMcp();
  const { server, source } = await openMcp(t, memory);
  const oldFlow = create(server, 'flow');
  const oldChat = create(server, 'chat');
  const before = oldFlow.configuration();
  const chatBefore = oldChat.configuration();
  assert.deepEqual(optionTools(before, 'main'), ['mcp_greet', 'mcp_farewell']);
  assert.deepEqual(valueTools(before, 'main'), ['mcp_greet', 'mcp_farewell']);
  const hashed = oldFlow.view().implementation?.availableHash;

  delete memory.tools.farewell;
  memory.tools.notify = { description: 'Notify.', schema: structuredClone(SCHEMA) };
  assert.deepEqual(await server.refreshMcpTools(source), { added: ['mcp_notify'], removed: ['mcp_farewell'] });
  // 新 session 按刷新后的面重建:默认就是当前注册面,选项只留仍在面内且宿主
  // 声明过的名字。
  const newFlow = create(server, 'flow');
  const after = newFlow.configuration();
  assert.deepEqual(valueTools(after, 'main'), ['mcp_greet', 'mcp_notify']);
  assert.deepEqual(optionTools(after, 'main'), ['mcp_greet']);
  assert.deepEqual(faceOf(newFlow, 'main'), ['mcp_greet', 'mcp_notify']);
  // interactive 的 main 以 channel 声明为上界,刷掉的 farewell 退出。
  const newChat = create(server, 'chat');
  const chatAfter = newChat.configuration();
  assert.deepEqual(valueTools(chatAfter, 'main'), ['mcp_greet']);
  assert.deepEqual(optionTools(chatAfter, 'main'), ['mcp_greet']);
  assert.deepEqual(faceOf(newChat, 'main'), ['mcp_greet']);
  // 已有 session 保持创建时的快照,不随刷新追溯;声明哈希不动。
  assert.deepEqual(oldFlow.configuration(), before);
  assert.deepEqual(oldChat.configuration(), chatBefore);
  assert.equal(newFlow.view().implementation?.availableHash, hashed);
  assert.equal(newChat.view().implementation?.availableHash, oldChat.view().implementation?.availableHash);
});

test('a failed refresh keeps the committed surface and face', async t => {
  const memory = new MemoryMcp();
  const { server, source } = await openMcp(t, memory);
  delete memory.tools.farewell;
  memory.tools.notify = { description: 'Notify.', schema: structuredClone(SCHEMA) };
  await server.refreshMcpTools(source);
  const committed = create(server, 'flow').configuration();
  assert.deepEqual(valueTools(committed, 'main'), ['mcp_greet', 'mcp_notify']);
  const face = faceOf(create(server, 'flow'), 'main');
  const connection = source.connection;
  installTransport(t, brokenFactory());
  await assert.rejects(server.refreshMcpTools(source), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-channel');
    return true;
  });
  const unchanged = create(server, 'flow');
  assert.deepEqual(faceOf(unchanged, 'main'), face);
  assert.deepEqual(unchanged.configuration().options, committed.options);
  assert.deepEqual(unchanged.configuration().values, committed.values);
  assert.equal(source.connection, connection);
});

test('a PUT and an admitted default follow the refreshed face', async t => {
  const memory = new MemoryMcp();
  const { server, source } = await openMcp(t, memory);
  delete memory.tools.farewell;
  memory.tools.notify = { description: 'Notify.', schema: structuredClone(SCHEMA) };
  await server.refreshMcpTools(source);
  const session = create(server, 'flow');
  const view = session.configuration();
  const branchId = view.branchId;
  assert.deepEqual(valueTools(view, 'main'), ['mcp_greet', 'mcp_notify']);
  const chosen = session.configure({ conversations: { main: { tools: ['mcp_greet'] } } }, { branchId });
  assert.deepEqual(valueTools(chosen, 'main'), ['mcp_greet']);
  for (const closed of ['mcp_farewell', 'mcp_notify']) {
    assert.throws(
      () => session.configure({ conversations: { main: { tools: [closed] } } }, { branchId }),
      (error: unknown) => error instanceof ServiceError && error.code === 'invalid-configuration' && error.status === 400,
      closed,
    );
  }
  // 默认面在接纳时固定:输入选中当前面并冻结。
  const fresh = create(server, 'flow');
  const submission = await fresh.submit('r1', '{}');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  assert.deepEqual(selectionOf(fresh, 'r1').conversations?.main?.tools, ['mcp_greet', 'mcp_notify']);
});
