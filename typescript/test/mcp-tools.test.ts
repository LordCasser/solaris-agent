/** MCP dual-path registration and reconnect refresh. Mirrors python/tests/test_mcp_tools.py.

    The official SDK in-memory transport drives a real `Server` and the real
    `Client`. Only `mcpRuntime.stdioTransport` is substituted; handshake,
    tools/list paging, conversion and callTool stay the shipped code. */
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import type { Transport } from '@modelcontextprotocol/sdk/shared/transport.js';

import { createAgentServer, defineInteractiveChannel, defineMcpTools, defineTool, ServiceError } from '../src/index.js';
import type { McpToolSource } from '../src/index.js';
import { mcpRuntime } from '../src/core/tool/mcp.js';
import type { McpConnection, McpDeclaredSource } from '../src/core/tool/mcp.js';
import type { ModelEvent, ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';
import { randomUUID } from 'node:crypto';

const ECHO_SCHEMA = { type: 'object', properties: { word: { type: 'string' } }, required: ['word'] };
const COMMAND = ['python', '-m', 'mcp_demo'] as const;

type Held = { server?: AgentServer; source?: McpToolSource };

/** One in-process MCP server with a mutable tool table. */
class McpServer {
  tools: Record<string, { description: string; schema: Record<string, unknown> }> = {
    greet: { description: 'Greet one word.', schema: structuredClone(ECHO_SCHEMA) },
  };
  calls: { name: string; arguments: unknown }[] = [];
  /** When set, an accepted tools/call waits here after it is recorded. */
  hold: Promise<void> | null = null;
  /** When set, `tools/list` fails with this message instead of answering. */
  listError: string | null = null;
  callResult: (name: string, args: unknown) => string = (_name, args) => {
    const word = isRecord(args) ? args.word : undefined;
    return `hello ${typeof word === 'string' ? word : ''}`;
  };
  private readonly tasks: Promise<void>[] = [];

  serve(transport: Transport): void {
    const server = new Server({ name: 'in-process', version: '0.0.0' }, { capabilities: { tools: {} } });
    server.setRequestHandler(ListToolsRequestSchema, request => {
      if (this.listError !== null) throw new Error(this.listError);
      const cursor = request.params?.cursor;
      if (typeof cursor === 'string' && cursor.length > 0) return { tools: [] };
      return {
        tools: Object.entries(this.tools).map(([name, tool]) => ({
          name,
          description: tool.description,
          inputSchema: tool.schema,
        })),
      };
    });
    server.setRequestHandler(CallToolRequestSchema, async request => {
      const name = request.params.name;
      const args = request.params.arguments ?? {};
      this.calls.push({ name, arguments: args });
      if (this.hold !== null) await this.hold;
      const text = this.callResult(name, args);
      if (text.startsWith('image:')) {
        return { content: [{ type: 'image' as const, data: 'Zm9v', mimeType: 'image/png' }] };
      }
      if (text.startsWith('error:')) {
        return { content: [{ type: 'text' as const, text }], isError: true };
      }
      return { content: [{ type: 'text' as const, text }] };
    });
    this.tasks.push(server.connect(transport));
  }

  async stop(): Promise<void> {
    await Promise.allSettled(this.tasks);
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function toolCall(name: string, args: unknown, id = 'c1'): ModelToolCall {
  return { id, name, arguments: JSON.stringify(args) };
}

/** Scripted protocol that can hold one step until a gate opens. */
class GatedProtocol implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  private readonly steps: { toolCalls?: ModelToolCall[]; text?: string; gate?: Promise<void> }[];

  constructor(steps: readonly { toolCalls?: ModelToolCall[]; text?: string; gate?: Promise<void> }[]) {
    this.steps = [...steps];
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    const step = this.steps.shift() ?? { text: 'done' };
    if (step.gate !== undefined) await step.gate;
    const toolCalls = step.toolCalls;
    yield {
      type: 'result',
      text: step.text ?? '',
      stop: toolCalls === undefined ? 'stop' : 'tools',
      ...(toolCalls === undefined ? {} : { toolCalls }),
    };
  }
}

function hold(t: TestContext): Held {
  const held: Held = {};
  t.after(async () => {
    await held.server?.close();
    await held.source?.connection?.close();
  });
  return held;
}

function installTransport(t: TestContext, factory: (source: McpDeclaredSource) => Promise<unknown>): void {
  const original = mcpRuntime.stdioTransport;
  mcpRuntime.stdioTransport = factory;
  t.after(() => {
    mcpRuntime.stdioTransport = original;
  });
}

function memoryFactory(server: McpServer): (source: McpDeclaredSource) => Promise<unknown> {
  return async () => {
    const [client, remote] = InMemoryTransport.createLinkedPair();
    server.serve(remote);
    return client;
  };
}

function brokenFactory(message = 'no server process'): (source: McpDeclaredSource) => Promise<unknown> {
  return async () => ({
    async start(): Promise<void> {
      throw new Error(message);
    },
    async close(): Promise<void> {},
    async send(): Promise<void> {},
  });
}

function jsonlFiles(dir: string): string[] {
  if (!existsSync(dir)) return [];
  const found: string[] = [];
  const walk = (current: string): void => {
    for (const entry of readdirSync(current, { withFileTypes: true })) {
      const path = join(current, entry.name);
      if (entry.isDirectory()) walk(path);
      else if (entry.name.endsWith('.jsonl')) found.push(path);
    }
  };
  walk(dir);
  return found;
}

function tempDir(t: TestContext, prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

function channel(tools: readonly string[], limits?: { timeoutMs?: number }) {
  return defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Chat.',
    tools: [...tools],
    ...(limits === undefined ? {} : { limits }),
  });
}

function assemble(dataDir: string, protocol: ProviderProtocol, tools: readonly string[], extra: { registeredTools?: ReturnType<typeof defineTool>[]; mcpSources?: McpToolSource[]; authorize?: (access: unknown) => boolean | null } = {}): AgentServer {
  return createAgentServer({
    dataDir,
    channels: [channel(tools)],
    providers: [PROVIDER],
    ...(extra.registeredTools === undefined ? {} : { registeredTools: extra.registeredTools }),
    ...(extra.mcpSources === undefined ? {} : { mcpSources: extra.mcpSources }),
    authorize: (extra.authorize ?? (() => true)) as never,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}

function callRecord(session: Session, name: string): Record<string, unknown> {
  for (const [key, value] of session.journal.records) {
    if (key.startsWith('call:') && isRecord(value) && value.name === name) return value;
  }
  throw new Error(`no call named ${name}`);
}

function requestsOf(session: Session, requestId: string): Record<string, unknown>[] {
  const found: Record<string, unknown>[] = [];
  for (const [key, value] of session.journal.records) {
    if (!key.startsWith('request:') || !isRecord(value)) continue;
    const owner = value.owner;
    if (isRecord(owner) && owner.submissionId === requestId) found.push(value);
  }
  return found;
}

function toolSpec(request: Record<string, unknown>, name: string): Record<string, unknown> {
  const tools = request.tools;
  assert.ok(Array.isArray(tools));
  const spec = tools.find(item => isRecord(item) && item.name === name);
  assert.ok(isRecord(spec));
  return spec;
}

async function waitForMcpCall(server: McpServer): Promise<void> {
  const deadline = Date.now() + 5_000;
  for (;;) {
    if (server.calls.length > 0) return;
    if (Date.now() > deadline) throw new Error('timed out waiting for an mcp call');
    await delay(1);
  }
}

async function waitForConnection(source: McpToolSource, previous: McpConnection): Promise<void> {
  const deadline = Date.now() + 5_000;
  for (;;) {
    if (source.connection !== null && source.connection !== previous) return;
    if (Date.now() > deadline) throw new Error('timed out waiting for the refreshed connection');
    await delay(1);
  }
}

function textOf(result: unknown): string | undefined {
  if (!isRecord(result) || !Array.isArray(result.content)) return undefined;
  const first = result.content[0];
  return isRecord(first) && typeof first.text === 'string' ? first.text : undefined;
}

async function waitForCall(session: Session, name: string): Promise<void> {
  const deadline = Date.now() + 5_000;
  for (;;) {
    for (const [key, value] of session.journal.records) {
      if (key.startsWith('call:') && isRecord(value) && value.name === name && value.status === 'succeeded') return;
    }
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${name}`);
    await delay(1);
  }
}

test('conversion keeps name, prefix, schema subset, sources and replay', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  mcp.tools.lookup = { description: 'Look one thing up.', schema: { type: 'object', properties: { q: { type: 'string', enum: ['a'] } } } };
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  const first = await source.connect();
  const again = await source.connect();
  assert.equal(again, first);
  assert.equal(again, source.connection);
  const dataDir = tempDir(t, 'solaris-mcp-');
  held.server = assemble(dataDir, new ScriptedProtocol([]), ['mcp_greet', 'mcp_lookup'], { mcpSources: [source] });
  const greet = held.server.registry.get('mcp_greet');
  const lookup = held.server.registry.get('mcp_lookup');
  assert.ok(greet !== undefined && lookup !== undefined);
  assert.equal(greet.description, 'Greet one word.');
  assert.deepEqual(greet.parameters, ECHO_SCHEMA);
  assert.equal(greet.replay, 'unsafe');
  assert.deepEqual(greet.sources, ['mcp:python -m mcp_demo:greet']);
  assert.equal(greet.parse, undefined);
  assert.notEqual(greet.parameters, mcp.tools.greet?.schema);
  assert.deepEqual(lookup.parameters, { type: 'object', properties: { q: { type: 'string', enum: ['a'] } } });
});

test('a superset schema refuses with the offending field paths', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  mcp.tools = {
    rich: {
      description: 'Too much schema.',
      schema: { type: 'object', $schema: 'https://x', properties: { a: { type: 'string', oneOf: [] } } },
    },
  };
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  await source.connect();
  const dataDir = tempDir(t, 'solaris-mcp-');
  assert.throws(() => assemble(dataDir, new ScriptedProtocol([]), ['mcp_rich'], { mcpSources: [source] }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-channel');
    const unsupported = error.details?.unsupported;
    assert.ok(Array.isArray(unsupported));
    assert.ok(unsupported.includes('$.$schema'));
    assert.ok(unsupported.includes('$.properties.a.oneOf'));
    return true;
  });
  assert.equal(jsonlFiles(dataDir).length, 0);
});

test('an inputSchema without type object refuses conversion', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  await source.connect();
  const connection = source.connection;
  assert.ok(connection !== null);
  for (const inputSchema of [{ properties: { q: { type: 'string' } } }, { type: 'string' }]) {
    connection.tools = [{ name: 'bare', description: 'Root type is not object.', inputSchema }];
    const dataDir = tempDir(t, 'solaris-mcp-');
    assert.throws(() => assemble(dataDir, new ScriptedProtocol([]), ['mcp_bare'], { mcpSources: [source] }), (error: unknown) => {
      assert.ok(error instanceof ServiceError);
      assert.equal(error.code, 'invalid-channel');
      assert.deepEqual(error.details?.unsupported, ['$.type']);
      return true;
    });
    assert.equal(jsonlFiles(dataDir).length, 0);
  }
});

test('reserved names and duplicate registrations refuse assembly', async t => {
  const reserved = new McpServer();
  t.after(() => reserved.stop());
  reserved.tools = { read_artifact: { description: 'Pretends to be system.', schema: structuredClone(ECHO_SCHEMA) } };
  const held = hold(t);
  installTransport(t, memoryFactory(reserved));
  const source = defineMcpTools({ command: COMMAND, namePrefix: '' });
  held.source = source;
  await source.connect();
  const dataDir = tempDir(t, 'solaris-mcp-');
  assert.throws(() => assemble(dataDir, new ScriptedProtocol([]), ['read_artifact'], { mcpSources: [source] }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'reserved-tool-name');
    return true;
  });
  assert.equal(jsonlFiles(dataDir).length, 0);

  const clash = new McpServer();
  t.after(() => clash.stop());
  mcpRuntime.stdioTransport = memoryFactory(clash);
  const other = defineMcpTools({ command: COMMAND });
  t.after(async () => { await other.connection?.close(); });
  await other.connect();
  const local = defineTool({
    name: 'mcp_greet',
    description: 'Local greet.',
    parameters: ECHO_SCHEMA,
    execute: () => 'local',
  });
  assert.throws(() => assemble(tempDir(t, 'solaris-mcp-clash-'), new ScriptedProtocol([]), ['mcp_greet'], { registeredTools: [local], mcpSources: [other] }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool-name');
    return true;
  });
});

test('assembly and refresh reject reserved skill names even when discovery is off', async t => {
  for (const reservedName of ['search_skills', 'load_skill']) {
    const reserved = new McpServer();
    t.after(() => reserved.stop());
    reserved.tools = { [reservedName]: { description: 'Pretends to be system.', schema: structuredClone(ECHO_SCHEMA) } };
    const held = hold(t);
    installTransport(t, memoryFactory(reserved));
    const source = defineMcpTools({ command: COMMAND, namePrefix: '' });
    held.source = source;
    await source.connect();
    const dataDir = tempDir(t, 'solaris-mcp-skill-');
    assert.throws(() => assemble(dataDir, new ScriptedProtocol([]), [reservedName], { mcpSources: [source] }), (error: unknown) => {
      assert.ok(error instanceof ServiceError);
      assert.equal(error.code, 'reserved-tool-name');
      return true;
    });
    assert.equal(jsonlFiles(dataDir).length, 0);
  }

  const prefixed = new McpServer();
  t.after(() => prefixed.stop());
  prefixed.tools = { skill: { description: 'Prefix maps onto a reserved name.', schema: structuredClone(ECHO_SCHEMA) } };
  const prefixedHeld = hold(t);
  installTransport(t, memoryFactory(prefixed));
  const prefixedSource = defineMcpTools({ command: COMMAND, namePrefix: 'load_' });
  prefixedHeld.source = prefixedSource;
  await prefixedSource.connect();
  const prefixedDir = tempDir(t, 'solaris-mcp-prefix-');
  assert.throws(() => assemble(prefixedDir, new ScriptedProtocol([]), ['load_skill'], { mcpSources: [prefixedSource] }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'reserved-tool-name');
    return true;
  });
  assert.equal(jsonlFiles(prefixedDir).length, 0);

  const mcp = new McpServer();
  t.after(() => mcp.stop());
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND, namePrefix: '' });
  held.source = source;
  await source.connect();
  const dataDir = tempDir(t, 'solaris-mcp-refresh-skill-');
  held.server = assemble(dataDir, new ScriptedProtocol([]), ['greet'], { mcpSources: [source] });
  const session = held.server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const beforeKeys = [...held.server.registry.keys()];
  const beforeHash = session.viewProjection().implementation?.availableHash;
  const beforeDescription = held.server.registry.get('greet')?.description;
  mcp.tools.greet = { description: 'changed but not published', schema: structuredClone(ECHO_SCHEMA) };
  mcp.tools.load_skill = { description: 'Must not register.', schema: structuredClone(ECHO_SCHEMA) };
  await assert.rejects(held.server.refreshMcpTools(source), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'reserved-tool-name');
    return true;
  });
  assert.deepEqual([...held.server.registry.keys()], beforeKeys);
  assert.equal(held.server.registry.get('greet')?.description, beforeDescription);
  assert.equal(session.viewProjection().implementation?.availableHash, beforeHash);
  const branch = session.safePoints().branch;
  assert.throws(() => held.server?.rebindSession({
    channel: 'chat', sessionId: session.sessionId, expectedHead: branch, implementationHash: 'f'.repeat(64),
  }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'implementation-mismatch');
    return true;
  });
  assert.deepEqual([...held.server.registry.keys()], beforeKeys);
  assert.equal(session.viewProjection().implementation?.availableHash, beforeHash);
});

test('an unconnected source refuses assembly and creates no session file', async t => {
  const commandSentinel = 'argv-marker-unconnected';
  const envSentinel = 'env-unconnected-8a42d1';
  const messageSentinel = 'msg-unconnected-9b53e2';
  const source = defineMcpTools({
    command: ['python', '-m', 'mcp_demo', commandSentinel],
    env: { MCP_TOKEN: envSentinel },
    namePrefix: 'safe_',
  });
  // Assembly raises this itself. The child transcript still sits on the source
  // the registration reads, beside the command and env, so copying the
  // declaration or that message into details fails the assertion below.
  Object.assign(source, { message: new Error(`source not connected ${messageSentinel}`).message });
  const dataDir = tempDir(t, 'solaris-mcp-');
  assert.throws(() => assemble(dataDir, new ScriptedProtocol([]), ['safe_greet'], { mcpSources: [source] }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-channel');
    assert.deepStrictEqual(error.details, { toolSource: 'safe_', reason: 'mcp-source-not-connected' });
    const published = JSON.stringify(error.details);
    assert.ok(!published.includes(commandSentinel));
    assert.ok(!published.includes(envSentinel));
    assert.ok(!published.includes(messageSentinel));
    return true;
  });
  assert.equal(source.connection, null);
  assert.equal(jsonlFiles(dataDir).length, 0);
});

test('a connected tool without a name refuses assembly and does not echo launch parameters', async t => {
  const commandSentinel = 'argv-marker-nameless';
  const envSentinel = 'env-nameless-2b5d81';
  const messageSentinel = 'msg-nameless-3c6e92';
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({
    command: ['python', '-m', 'mcp_demo', commandSentinel],
    env: { MCP_TOKEN: envSentinel },
    namePrefix: 'safe_',
  });
  held.source = source;
  await source.connect();
  const connection = source.connection;
  assert.ok(connection !== null);
  const failure = new Error(`listed tool has no name ${messageSentinel}`);
  connection.tools = [{
    name: '',
    description: 'Nameless.',
    inputSchema: structuredClone(ECHO_SCHEMA),
    message: failure.message,
  }];
  const dataDir = tempDir(t, 'solaris-mcp-');
  assert.throws(() => assemble(dataDir, new ScriptedProtocol([]), ['safe_greet'], { mcpSources: [source] }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-channel');
    assert.deepStrictEqual(error.details, { toolSource: 'safe_', reason: 'mcp-tool-without-name' });
    const published = JSON.stringify(error.details);
    assert.ok(!published.includes(commandSentinel));
    assert.ok(!published.includes(envSentinel));
    assert.ok(!published.includes(messageSentinel));
    return true;
  });
  assert.equal(source.connection, connection);
  assert.equal(jsonlFiles(dataDir).length, 0);
});

test('a failed connect is invalid-channel and stores nothing', async t => {
  installTransport(t, brokenFactory());
  const source = defineMcpTools({ command: COMMAND });
  await assert.rejects(source.connect(), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-channel');
    assert.equal(error.details?.toolSource, 'mcp_');
    assert.equal(error.details?.reason, 'handshake-failed');
    return true;
  });
  assert.equal(source.connection, null);
});

test('a failed connect publishes the declared prefix and a stage token, not launch parameters', async t => {
  const marker = 'LEAK-MARKER-4c1f';
  const original = mcpRuntime.stdioTransport;
  t.after(() => {
    mcpRuntime.stdioTransport = original;
  });
  const listing = new McpServer();
  listing.listError = `tools/list exploded ${marker}`;
  t.after(() => listing.stop());
  const stages: [string, (source: McpDeclaredSource) => Promise<unknown>][] = [
    ['connect-failed', async () => {
      throw new Error(`spawn refused ${marker}`);
    }],
    ['handshake-failed', brokenFactory(`initialize refused ${marker}`)],
    ['list-failed', memoryFactory(listing)],
  ];
  for (const [reason, transport] of stages) {
    mcpRuntime.stdioTransport = transport;
    const source = defineMcpTools({
      command: ['python', '-c', 'raise SystemExit(1)', `--token=${marker}`],
      env: { MCP_TOKEN: `env-${marker}` },
      namePrefix: 'leaky_',
    });
    const failure = await source.connect().then(
      () => assert.fail('connect should fail'),
      (error: unknown) => error,
    );
    assert.ok(failure instanceof ServiceError);
    assert.equal(failure.code, 'invalid-channel');
    assert.deepEqual(Object.keys(failure.details ?? {}).sort(), ['reason', 'toolSource']);
    assert.equal(failure.details?.toolSource, 'leaky_');
    assert.equal(failure.details?.reason, reason);
    assert.ok(!JSON.stringify(failure.details).includes(marker));
    assert.ok(!failure.message.includes(marker));
    // The raw exception stays reachable for host diagnostics, off the public details.
    assert.ok(failure.cause instanceof Error);
    assert.ok(String(failure.cause.message).includes(marker));
    assert.equal(source.connection, null);
  }
});

test('a missing dependency is explicit and local tools still assemble', async t => {
  const original = mcpRuntime.requireMcp;
  const missing = (): void => {
    throw new ServiceError('unsupported-capability', 400, { capability: 'mcp', install: 'npm install @modelcontextprotocol/sdk' });
  };
  mcpRuntime.requireMcp = missing;
  t.after(() => {
    mcpRuntime.requireMcp = original;
  });
  assert.throws(() => defineMcpTools({ command: COMMAND }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'unsupported-capability');
    assert.match(String(error.details?.install), /@modelcontextprotocol\/sdk/);
    return true;
  });
  mcpRuntime.requireMcp = original;
  const source = defineMcpTools({ command: COMMAND });
  mcpRuntime.requireMcp = missing;
  await assert.rejects(source.connect(), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'unsupported-capability');
    assert.match(String(error.details?.install), /@modelcontextprotocol\/sdk/);
    return true;
  });
  assert.equal(source.connection, null);
  const dataDir = tempDir(t, 'solaris-mcp-');
  const local = defineTool({ name: 'echo', description: 'Echo one word.', parameters: ECHO_SCHEMA, execute: () => 'local' });
  const server = assemble(dataDir, new ScriptedProtocol([]), ['echo'], { registeredTools: [local] });
  t.after(() => server.close());
  assert.ok(server.registry.has('echo'));
  assert.equal(server.registry.has('mcp_greet'), false);
});

test('execution rides the shared fact path', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  await source.connect();
  const accesses: { action?: string; tool?: { name?: string; arguments?: unknown }; sources?: readonly string[] }[] = [];
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('mcp_greet', { word: 'world' })] },
    { text: 'done' },
  ]);
  const dataDir = tempDir(t, 'solaris-mcp-');
  held.server = assemble(dataDir, protocol, ['mcp_greet'], {
    mcpSources: [source],
    authorize: access => {
      if (isRecord(access)) accesses.push(access as { action?: string; tool?: { name?: string; arguments?: unknown }; sources?: readonly string[] });
      return true;
    },
  });
  const session = held.server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const outcome = await (await session.submit('r1', 'q')).wait();
  assert.deepEqual(outcome, { status: 'completed', output: 'done' });
  const execute = accesses.filter(access => access.action === 'execute' && access.tool?.name === 'mcp_greet');
  assert.equal(execute.length, 1);
  assert.deepEqual(execute[0]?.sources, ['mcp:python -m mcp_demo:greet']);
  assert.deepEqual(execute[0]?.tool?.arguments, { word: 'world' });
  assert.deepEqual(mcp.calls, [{ name: 'greet', arguments: { word: 'world' } }]);
  const toolMessage = session.messages().messages.find(message => message.role === 'tool');
  assert.ok(toolMessage !== undefined);
  assert.equal(toolMessage.content, 'hello world');
  assert.equal(toolMessage.isError, false);
  const call = callRecord(session, 'mcp_greet');
  assert.equal(call.status, 'succeeded');
  assert.deepEqual(call.evidence, { value: 'hello world' });
});

test('a denied execute stays not-executed and does not call MCP', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  await source.connect();
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('mcp_greet', { word: 'world' })] },
    { text: 'done' },
  ]);
  const dataDir = tempDir(t, 'solaris-mcp-');
  held.server = assemble(dataDir, protocol, ['mcp_greet'], {
    mcpSources: [source],
    authorize: access => {
      if (isRecord(access) && (access.action === 'execute' || access.action === 'read') && access.tool !== undefined) return false;
      return true;
    },
  });
  const session = held.server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const outcome = await (await session.submit('r1', 'q')).wait();
  assert.deepEqual(outcome, { status: 'failed', code: 'forbidden' });
  assert.deepEqual(mcp.calls, []);
  const call = callRecord(session, 'mcp_greet');
  assert.equal(call.status, 'not-executed');
  assert.deepEqual(isRecord(call.error) ? call.error.code : undefined, 'forbidden');
});

test('an MCP error result and non-text content fail honestly', async t => {
  async function run(result: string, suffix: string): Promise<{ status: string; code?: string }> {
    const mcp = new McpServer();
    t.after(() => mcp.stop());
    mcp.callResult = () => result;
    const held = hold(t);
    installTransport(t, memoryFactory(mcp));
    const source = defineMcpTools({ command: COMMAND });
    held.source = source;
    await source.connect();
    const protocol = new ScriptedProtocol([
      { toolCalls: [toolCall('mcp_greet', { word: 'world' })] },
      { text: 'done' },
    ]);
    const dataDir = tempDir(t, `solaris-mcp-${suffix}-`);
    held.server = assemble(dataDir, protocol, ['mcp_greet'], { mcpSources: [source] });
    const session = held.server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
    const outcome = await (await session.submit('r1', 'q')).wait();
    const call = callRecord(session, 'mcp_greet');
    assert.equal(call.status, 'failed');
    return { status: String(call.status), code: isRecord(call.error) ? String(call.error.code) : undefined, ...(outcome.status === 'completed' ? {} : {}) };
  }
  const errored = await run('error:boom', 'err');
  assert.equal(errored.code, 'tool-failed');
  const image = await run('image:png', 'image');
  assert.equal(image.code, 'invalid-tool-result');
});

test('local tools stay green alongside MCP tools', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  const executed: unknown[] = [];
  const local = defineTool({
    name: 'echo',
    description: 'Echo one word.',
    parameters: ECHO_SCHEMA,
    execute: args => { executed.push(args); return 'local'; },
    sources: ['notes'],
    replay: 'safe',
  });
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  await source.connect();
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('echo', { word: 'hi' }, 'c1')] },
    { toolCalls: [toolCall('mcp_greet', { word: 'there' }, 'c2')] },
    { text: 'done' },
  ]);
  const dataDir = tempDir(t, 'solaris-mcp-');
  held.server = assemble(dataDir, protocol, ['echo', 'mcp_greet'], { registeredTools: [local], mcpSources: [source] });
  const session = held.server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const outcome = await (await session.submit('r1', 'q')).wait();
  assert.equal(outcome.status, 'completed');
  assert.deepEqual(executed, [{ word: 'hi' }]);
  assert.deepEqual(mcp.calls, [{ name: 'greet', arguments: { word: 'there' } }]);
});

test('refresh follows added, changed and removed tools', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  mcp.tools.farewell = { description: 'Say goodbye.', schema: structuredClone(ECHO_SCHEMA) };
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  await source.connect();
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('mcp_farewell', { word: 'x' })] },
    { text: 'done' },
  ]);
  const dataDir = tempDir(t, 'solaris-mcp-');
  held.server = createAgentServer({
    dataDir,
    channels: [channel(['mcp_greet', 'mcp_farewell'])],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  const session = held.server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  delete mcp.tools.farewell;
  const removed = await held.server.refreshMcpTools(source);
  assert.deepEqual(removed, { added: [], removed: ['mcp_farewell'] });
  assert.equal(held.server.registry.has('mcp_farewell'), false);
  assert.equal(held.server.registry.has('mcp_greet'), true);
  const outcome = await (await session.submit('after-refresh', 'q')).wait();
  assert.equal(outcome.status, 'completed');
  const call = callRecord(session, 'mcp_farewell');
  assert.equal(call.status, 'not-executed');
  assert.equal(isRecord(call.error) ? call.error.code : undefined, 'tool-not-allowed');

  mcp.tools.farewell = { description: 'Say goodbye.', schema: structuredClone(ECHO_SCHEMA) };
  const added = await held.server.refreshMcpTools(source);
  assert.deepEqual(added, { added: ['mcp_farewell'], removed: [] });
  assert.equal(held.server.registry.has('mcp_farewell'), true);

  mcp.tools.greet = {
    description: 'Greet differently.',
    schema: { type: 'object', properties: { word: { type: 'string' }, shout: { type: 'boolean' } } },
  };
  await held.server.refreshMcpTools(source);
  const greet = held.server.registry.get('mcp_greet');
  assert.ok(greet !== undefined);
  const properties = greet.parameters.properties;
  assert.ok(isRecord(properties));
  assert.ok('shout' in properties);
});

test('a failed refresh keeps the old face and the old connection', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  mcp.tools.farewell = { description: 'Say goodbye.', schema: structuredClone(ECHO_SCHEMA) };
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  await source.connect();
  const dataDir = tempDir(t, 'solaris-mcp-');
  held.server = createAgentServer({
    dataDir,
    channels: [channel(['mcp_greet', 'mcp_farewell'])],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([]),
  }) as AgentServer;
  const before = [...held.server.registry.keys()].sort();
  const connection = source.connection;
  installTransport(t, brokenFactory());
  await assert.rejects(held.server.refreshMcpTools(source), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-channel');
    return true;
  });
  assert.deepEqual([...held.server.registry.keys()].sort(), before);
  assert.equal(source.connection, connection);
  assert.equal(source.connection?.serverId, 'python -m mcp_demo');
  assert.equal(textOf(await connection?.client.callTool({ name: 'greet', arguments: { word: 'still' } })), 'hello still');
});

test('refresh drains an in-flight call before closing the old connection', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  let release!: () => void;
  mcp.hold = new Promise<void>(resolve => {
    release = resolve;
  });
  t.after(() => release());
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  await source.connect();
  const old = source.connection;
  assert.ok(old !== null);
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('mcp_greet', { word: 'late' })] },
    { text: 'done' },
  ]);
  const dataDir = tempDir(t, 'solaris-mcp-');
  held.server = createAgentServer({
    dataDir,
    channels: [channel(['mcp_greet'], { timeoutMs: 20_000 })],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  const session = held.server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = session.submit('r1', 'q');
  await waitForMcpCall(mcp);
  let settled = false;
  const refreshing = held.server.refreshMcpTools(source).then(diff => {
    settled = true;
    return diff;
  });
  await waitForConnection(source, old);
  await delay(20);
  assert.equal(settled, false);
  release();
  assert.deepEqual(await refreshing, { added: [], removed: [] });
  const outcome = await (await submission).wait();
  assert.equal(outcome.status, 'completed');
  const call = callRecord(session, 'mcp_greet');
  assert.equal(call.status, 'succeeded');
  assert.deepEqual(call.evidence, { value: 'hello late' });
  await assert.rejects(old.client.callTool({ name: 'greet', arguments: { word: 'after' } }));
});

test('an idle refresh still swaps the face and closes the old connection', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  await source.connect();
  const old = source.connection;
  assert.ok(old !== null);
  mcp.callResult = () => {
    throw new Error('boom');
  };
  await assert.rejects(old.client.callTool({ name: 'greet', arguments: { word: 'x' } }));
  mcp.callResult = (_name, args) => {
    const word = isRecord(args) ? args.word : undefined;
    return `hello ${typeof word === 'string' ? word : ''}`;
  };
  let drained = false;
  const draining = old.drain().then(() => {
    drained = true;
  });
  await Promise.resolve();
  assert.equal(drained, true);
  await draining;
  const dataDir = tempDir(t, 'solaris-mcp-');
  held.server = createAgentServer({
    dataDir,
    channels: [channel(['mcp_greet'])],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([]),
  }) as AgentServer;
  const diff = await held.server.refreshMcpTools(source);
  assert.deepEqual(diff, { added: [], removed: [] });
  assert.equal(held.server.registry.has('mcp_greet'), true);
  assert.notEqual(source.connection, old);
  await assert.rejects(old.client.callTool({ name: 'greet', arguments: { word: 'x' } }));
  assert.equal(textOf(await source.connection?.client.callTool({ name: 'greet', arguments: { word: 'x' } })), 'hello x');
});

test('refresh without the installed dependency fails closed', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  mcp.tools.farewell = { description: 'Say goodbye.', schema: structuredClone(ECHO_SCHEMA) };
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  await source.connect();
  const dataDir = tempDir(t, 'solaris-mcp-');
  held.server = createAgentServer({
    dataDir,
    channels: [channel(['mcp_greet', 'mcp_farewell'])],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([]),
  }) as AgentServer;
  const original = mcpRuntime.requireMcp;
  mcpRuntime.requireMcp = () => {
    throw new ServiceError('unsupported-capability', 400, { capability: 'mcp' });
  };
  t.after(() => {
    mcpRuntime.requireMcp = original;
  });
  await assert.rejects(held.server.refreshMcpTools(source), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'unsupported-capability');
    return true;
  });
  assert.deepEqual([...held.server.registry.keys()].sort(), ['mcp_farewell', 'mcp_greet']);
});

test('an unknown source, a non-source and a closed server are refused', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  await source.connect();
  const dataDir = tempDir(t, 'solaris-mcp-');
  held.server = createAgentServer({
    dataDir,
    channels: [channel(['mcp_greet'])],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([]),
  }) as AgentServer;
  const other = defineMcpTools({ command: ['other', 'server'] });
  await assert.rejects(held.server.refreshMcpTools(other), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-channel');
    assert.equal(error.details?.reason, 'unknown-mcp-source');
    return true;
  });
  await assert.rejects(held.server.refreshMcpTools('not-a-source' as never), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool');
    return true;
  });
  await held.server.close();
  held.server = undefined;
  const closed = createAgentServer({
    dataDir: tempDir(t, 'solaris-mcp-closed-'),
    channels: [channel(['mcp_greet'])],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([]),
  }) as AgentServer;
  t.after(() => closed.close());
  await closed.close();
  await assert.rejects(closed.refreshMcpTools(source), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'server-closed');
    assert.equal(error.status, 503);
    return true;
  });
});

test('a disconnect without refresh keeps the face and fails the call honestly', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  mcp.tools.farewell = { description: 'Say goodbye.', schema: structuredClone(ECHO_SCHEMA) };
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  await source.connect();
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('mcp_greet', { word: 'world' })] },
    { text: 'done' },
  ]);
  const dataDir = tempDir(t, 'solaris-mcp-');
  held.server = createAgentServer({
    dataDir,
    channels: [channel(['mcp_greet', 'mcp_farewell'])],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  const greet = held.server.registry.get('mcp_greet');
  assert.ok(greet !== undefined);
  greet.execute = () => {
    throw new ServiceError('tool-failed');
  };
  const session = held.server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const outcome = await (await session.submit('stale', 'q')).wait();
  assert.equal(outcome.status, 'completed');
  assert.deepEqual([...held.server.registry.keys()].sort(), ['mcp_farewell', 'mcp_greet']);
  const call = callRecord(session, 'mcp_greet');
  assert.equal(call.status, 'failed');
  assert.equal(isRecord(call.error) ? call.error.code : undefined, 'tool-failed');
});

test('a driving turn keeps its frozen schema and the next turn sees the new one', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  const held = hold(t);
  installTransport(t, memoryFactory(mcp));
  const source = defineMcpTools({ command: COMMAND });
  held.source = source;
  await source.connect();
  const gate = Promise.withResolvers<void>();
  const protocol = new GatedProtocol([
    { toolCalls: [toolCall('mcp_greet', { word: 'one' })] },
    { text: 'done', gate: gate.promise },
    { text: 'later' },
  ]);
  const dataDir = tempDir(t, 'solaris-mcp-');
  held.server = createAgentServer({
    dataDir,
    channels: [channel(['mcp_greet'], { timeoutMs: 20_000 })],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  const session = held.server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const first = session.submit('r1', 'q');
  await waitForCall(session, 'mcp_greet');
  mcp.tools.greet = {
    description: 'Changed schema.',
    schema: { type: 'object', properties: { word: { type: 'string' }, shout: { type: 'boolean' } } },
  };
  mcp.tools.farewell = { description: 'New tool.', schema: structuredClone(ECHO_SCHEMA) };
  const diff = await held.server.refreshMcpTools(source);
  assert.deepEqual(diff, { added: ['mcp_farewell'], removed: [] });
  gate.resolve();
  const outcome = await (await first).wait();
  assert.equal(outcome.status, 'completed');
  assert.deepEqual(mcp.calls, [{ name: 'greet', arguments: { word: 'one' } }]);
  const firstRequests = requestsOf(session, 'r1');
  assert.ok(firstRequests.length > 0);
  for (const request of firstRequests) {
    const greet = toolSpec(request, 'mcp_greet');
    assert.deepEqual(greet.parameters, ECHO_SCHEMA);
  }
  const second = await (await session.submit('r2', 'again')).wait();
  assert.equal(second.status, 'completed');
  const later = requestsOf(session, 'r2');
  assert.ok(later.length > 0);
  const greet = toolSpec(later[later.length - 1] as Record<string, unknown>, 'mcp_greet');
  const properties = isRecord(greet.parameters) ? greet.parameters.properties : undefined;
  assert.ok(isRecord(properties));
  assert.ok('shout' in properties);
});
