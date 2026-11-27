/** Tool-scheduling declaration (project 2): channel gate, serial tools, reserved fields, binding fingerprint.

    The experiment is a channel-level declaration. This file covers what the
    host declares, what assembly refuses over the channel's reachable tools,
    how the policy enters the implementation hash, and how a refreshed MCP
    face is held to the same contract. The scheduler itself is not driven
    here: a session under this declaration still runs the original batch
    contract until the scheduling runtime lands. */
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

import { createAgentServer, defineInteractiveChannel, defineMcpTools, defineTool, ServiceError } from '../src/index.js';
import type { McpToolSource } from '../src/index.js';
import { mcpRuntime } from '../src/core/tool/mcp.js';
import type { McpDeclaredSource } from '../src/core/tool/mcp.js';
import type { Channel } from '../src/definitions/channel.js';
import type { InteractiveChannel, InteractiveChannelInput, ToolScheduling } from '../src/definitions/interactiveChannel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { implementationDescriptor, implementationHash } from '../src/server/implementation.js';

const SCHEMA = { type: 'object', properties: {} };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function serviceError(error: unknown, code: string, reason?: string): boolean {
  if (!(error instanceof ServiceError) || error.code !== code) return false;
  return reason === undefined || (isRecord(error.details) && error.details.reason === reason);
}

/** The interactive channel one live session runs under. */
function channelOf(session: Session): InteractiveChannel {
  assert.equal(session.channel.kind, 'interactive');
  return session.channel as InteractiveChannel;
}

function tool(name: string, parameters: Record<string, unknown> = SCHEMA, background?: ToolDefinition['background']): ToolDefinition {
  const definition = defineTool({ name, description: name, parameters, execute: () => 1, ...(background === undefined ? {} : { background }) });
  return definition;
}

/** A project 2 service: the background declaration with `kind: 'service'`. */
function service(name: string): ToolDefinition {
  return defineTool({ name, description: name, parameters: SCHEMA, execute: () => 1, background: { allowDetach: true, kind: 'service' } });
}

/** Declare one interactive channel with a `toolScheduling` value the caller controls. */
function declareChannel(toolScheduling: unknown, tools: readonly string[] = ['clock']): InteractiveChannel {
  return defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools, toolScheduling } as unknown as InteractiveChannelInput);
}

function assemble(dataDir: string, channel: Channel, tools: readonly ToolDefinition[], protocol: ProviderProtocol = new ScriptedProtocol([]), extra: { mcpSources?: readonly McpToolSource[] } = {}): AgentServer {
  return createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], registeredTools: tools, authorize: () => true, resolveCredential: () => 'secret', protocol, ...extra }) as AgentServer;
}

/** Assemble on a fresh volume, assert the refusal, and leave nothing behind.

    Nothing is created here, so the volume lock is the only thing to release. */
async function refusesAssembly(channel: Channel, tools: readonly ToolDefinition[], code: string, reason?: string): Promise<void> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-scheduling-refusal-'));
  try {
    assert.throws(() => assemble(dataDir, channel, tools), (error: unknown) => serviceError(error, code, reason));
  } finally {
    rmSync(dataDir, { recursive: true, force: true });
  }
}

function hashOf(t: TestContext, channel: Channel, tools: readonly ToolDefinition[]): string {
  return serverFor(t, channel, tools).createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL }).view().implementation?.availableHash ?? '';
}

/** One assembled server on a fresh volume, closed and removed when the test ends. */
function serverFor(t: TestContext, channel: Channel, tools: readonly ToolDefinition[], extra: { mcpSources?: readonly McpToolSource[]; protocol?: ProviderProtocol } = {}): AgentServer {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-scheduling-server-'));
  try {
    const server = assemble(dataDir, channel, tools, extra.protocol ?? new ScriptedProtocol([]), extra.mcpSources === undefined ? {} : { mcpSources: extra.mcpSources });
    t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
    return server;
  } catch (error) {
    rmSync(dataDir, { recursive: true, force: true });
    throw error;
  }
}

/** The descriptor an assembly of this channel hashes, recomputed through the exported function.

    The background policies are selected by the rule assembly uses: every
    definition with a `background` on the main face and the delegation faces,
    one entry per name. */
function descriptorOf(t: TestContext, channel: Channel, tools: readonly ToolDefinition[]): Record<string, unknown> {
  const session = serverFor(t, channel, tools).createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  const state = session.delegation;
  const delegation = state === null ? undefined : { maxGeneration: state.maxGeneration, maxChildren: state.maxChildren, targets: state.targets };
  const interactive = channelOf(session);
  const selected = new Map<string, ToolDefinition>();
  // Assembly selects these only for a channel that enabled either experiment.
  if (interactive.background !== undefined || interactive.toolScheduling !== undefined) {
    const add = (name: string): void => {
      const definition = session.tools.get(name);
      if (definition !== undefined && definition.background !== undefined) selected.set(name, definition);
    };
    for (const name of interactive.tools) add(name);
    for (const target of delegation?.targets.values() ?? []) for (const tool of target.tools) add(tool.name);
  }
  const descriptor = implementationDescriptor(session.channel, PROVIDER, PROVIDER.models[0]!, new Map(), delegation, undefined, selected.size === 0 ? undefined : [...selected.values()]);
  assert.equal(implementationHash(descriptor), session.view().implementation?.availableHash);
  return descriptor;
}

test('omission keeps the experiment closed and an empty declaration enables it', () => {
  assert.equal(declareChannel(undefined).toolScheduling, undefined);
  assert.deepEqual(declareChannel({}).toolScheduling, {});
  // An empty list narrows nothing and is the same declaration as `{}`.
  assert.deepEqual(declareChannel({ serialTools: [] }).toolScheduling, {});
  assert.deepEqual(declareChannel({ serialTools: ['clock'] }).toolScheduling, { serialTools: ['clock'] });
  assert.deepEqual(declareChannel({ serialTools: undefined }).toolScheduling, {});
  assert.equal('serialTools' in (declareChannel({ serialTools: undefined }).toolScheduling ?? {}), false);
});

test('load_skill may be listed; every other system name is already a serial barrier', () => {
  assert.deepEqual(declareChannel({ serialTools: ['clock', 'load_skill'] }).toolScheduling, { serialTools: ['clock', 'load_skill'] });
  for (const name of ['end', 'read_artifact', 'recall', 'search_tools', 'search_skills', 'conversation_create', 'conversation_observe', 'conversation_cancel', 'conversation_message', 'background_task']) {
    assert.throws(() => declareChannel({ serialTools: [name] }), (error: unknown) => serviceError(error, 'invalid-channel'), `expected invalid-channel for ${name}`);
  }
});

test('malformed scheduling declarations are invalid-channel', () => {
  for (const toolScheduling of [5, 'serial', null, [], { unknown: true }, { serialTools: 'clock' }, { serialTools: [5] }, { serialTools: [''] }, { serialTools: ['clock lookup'] }, { serialTools: ['clock', 'clock'] }]) {
    assert.throws(() => declareChannel(toolScheduling), (error: unknown) => serviceError(error, 'invalid-channel'), `expected invalid-channel for ${JSON.stringify(toolScheduling)}`);
  }
});

test('the frozen serial list is independent of the host object', () => {
  const declared = ['clock'];
  const frozen: ToolScheduling = { serialTools: declared };
  const channel = declareChannel(frozen);
  declared.push('other');
  assert.deepEqual(channel.toolScheduling, { serialTools: ['clock'] });
});

test('assembly refuses an unregistered, differently cased, or out-of-scope serial name', async t => {
  const registered = [tool('clock'), tool('orders_lookup')];
  for (const channel of [declareChannel({ serialTools: ['missing'] }), declareChannel({ serialTools: ['Clock'] }), declareChannel({ serialTools: ['load_skill'] })]) {
    await refusesAssembly(channel, registered, 'invalid-channel');
  }
  const scoped: InteractiveChannel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'orders_lookup'], deferredTools: ['orders_lookup'],
    toolScheduling: { serialTools: ['clock', 'orders_lookup'] },
  });
  const session = serverFor(t, scoped, registered).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(channelOf(session).toolScheduling, { serialTools: ['clock', 'orders_lookup'] });
});

test('an undeclared channel keeps its historical descriptor; the declaration enters the hash', async t => {
  const registered = [tool('clock'), tool('orders_lookup')];
  const channel = (toolScheduling?: ToolScheduling) => defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'orders_lookup'],
    ...(toolScheduling === undefined ? {} : { toolScheduling }),
  });
  const historical = hashOf(t, channel(), registered);
  const descriptor = descriptorOf(t, channel(), registered);
  assert.equal('toolScheduling' in descriptor, false);
  assert.equal('backgroundTools' in descriptor, false);
  assert.equal('background' in descriptor, false);

  const empty = hashOf(t, channel({}), registered);
  assert.notEqual(empty, historical);
  assert.equal(hashOf(t, channel({ serialTools: [] }), registered), empty);
  assert.deepEqual(descriptorOf(t, channel({}), registered).toolScheduling, {});
  const named = hashOf(t, channel({ serialTools: ['clock', 'orders_lookup'] }), registered);
  assert.notEqual(named, historical);
  assert.notEqual(named, empty);
  assert.equal(hashOf(t, channel({ serialTools: ['orders_lookup', 'clock'] }), registered), named);
  assert.deepEqual(descriptorOf(t, channel({ serialTools: ['orders_lookup', 'clock'] }), registered).toolScheduling, { serialTools: ['clock', 'orders_lookup'] });
});

test('the adopted channel copies the policy; later host mutation does not retarget the server', async t => {
  const registered = [tool('clock')];
  const names = ['clock'];
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock'], toolScheduling: { serialTools: names } });
  const server = serverFor(t, channel, registered);
  names.push('other');
  assert.deepEqual(channelOf(server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL })).toolScheduling, { serialTools: ['clock'] });
});

test('an enabled channel refuses a reachable definition that occupies a reserved scheduling field', async t => {
  const queueProperty = { type: 'object', properties: { queue_id: { type: 'integer' } } };
  const forceRequired = { type: 'object', properties: { force_serial: { type: 'boolean' } }, required: ['force_serial'] };
  const nested = { type: 'object', properties: { options: { type: 'object', properties: { queue_id: { type: 'integer' } } } } };
  const registered = [tool('clock'), tool('bad_queue', queueProperty), tool('bad_force', forceRequired), tool('nested_ok', nested)];
  // Main face.
  await refusesAssembly(defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'bad_queue'], toolScheduling: {} }), registered, 'invalid-channel', 'reserved-scheduling-field');
  await refusesAssembly(defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'bad_force'], toolScheduling: {} }), registered, 'invalid-channel', 'reserved-scheduling-field');
  // A deferred name is reachable too.
  await refusesAssembly(defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'bad_queue'], deferredTools: ['bad_queue'], toolScheduling: {} }), registered, 'invalid-channel', 'reserved-scheduling-field');
  // A delegation target's face is reachable, and so is its `end` schema.
  // The target's face is capped by the channel's `tools`, so the name is
  // declared there while only the child uses it.
  const configuration = { model: 'prov/text', instructions: 'Investigate.', end: END, tools: ['bad_queue'] as const };
  await refusesAssembly(defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'bad_queue'], toolScheduling: {},
    delegation: { maxGeneration: 1, maxChildren: 1, targets: { helper: configuration } },
  }), registered, 'invalid-channel', 'reserved-scheduling-field');
  const endConflict = { ...END, properties: { ...END.properties, force_serial: { type: 'boolean' } } };
  await refusesAssembly(defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock'], toolScheduling: {},
    delegation: { maxGeneration: 1, maxChildren: 1, targets: { helper: { ...configuration, tools: ['clock'] as const, end: endConflict } } },
  }), registered, 'invalid-channel', 'reserved-scheduling-field');
  // Only the root counts: a nested object property of the same name is the host's own.
  const nestedSession = serverFor(t, defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'nested_ok'], toolScheduling: {} }), registered).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(channelOf(nestedSession).toolScheduling, {});
  // A tool that is registered but unreachable from this channel does not bind it.
  const unreachableSession = serverFor(t, defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock'], toolScheduling: {} }), registered).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(channelOf(unreachableSession).toolScheduling, {});
});

test('an undeclared channel keeps the project 1 contract for the same definitions', async t => {
  const queueProperty = { type: 'object', properties: { queue_id: { type: 'integer' } } };
  const registered = [tool('clock'), tool('bad_queue', queueProperty), tool('detachable', SCHEMA, { allowDetach: true })];
  for (const tools of [['clock', 'bad_queue'], ['clock', 'detachable']]) {
    const session = serverFor(t, defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools, background: {} }), registered).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
    assert.equal(channelOf(session).toolScheduling, undefined);
    assert.deepEqual(channelOf(session).background, {});
  }
});

test('a service requires the scheduling experiment; with it enabled, only a service may detach', async t => {
  const registered = [tool('clock'), service('dev_server'), tool('detachable', SCHEMA, { allowDetach: true })];
  const helper = { model: 'prov/text', instructions: 'Investigate.', end: END, tools: ['dev_server'] as const };
  // Undeclared channel: a reachable service is refused, on the main face and on a delegation face.
  await refusesAssembly(defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'dev_server'] }), registered, 'invalid-channel', 'service-requires-tool-scheduling');
  await refusesAssembly(defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'dev_server'], delegation: { maxGeneration: 1, maxChildren: 1, targets: { helper } } }), registered, 'invalid-channel', 'service-requires-tool-scheduling');
  // Enabled channel: an ordinary tool that keeps allowDetach is refused, even
  // when the channel's own background policy allows detach; a service is admitted.
  await refusesAssembly(defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'detachable'], toolScheduling: {} }), registered, 'invalid-channel', 'detach-requires-service');
  await refusesAssembly(defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'detachable'], toolScheduling: {}, background: { allowDetach: true } }), registered, 'invalid-channel', 'detach-requires-service');
  for (const channel of [
    defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'dev_server'], toolScheduling: {} }),
    defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'dev_server'], toolScheduling: {}, delegation: { maxGeneration: 1, maxChildren: 1, targets: { helper } } }),
    defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'dev_server'], toolScheduling: {}, background: { allowDetach: true } }),
  ]) {
    const session = serverFor(t, channel, registered).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
    assert.deepEqual(channelOf(session).toolScheduling, {});
  }
});

test('an enabled channel binds reachable background policies without a background declaration', async t => {
  const registered = [tool('clock'), tool('slow', SCHEMA, { foregroundTimeoutMs: 20000 }), service('dev_server')];
  const channel = (toolScheduling?: ToolScheduling, background?: { maxTasks?: number }) => defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'slow'],
    ...(toolScheduling === undefined ? {} : { toolScheduling }), ...(background === undefined ? {} : { background }),
  });
  const closed = hashOf(t, channel(), registered);
  assert.equal('backgroundTools' in descriptorOf(t, channel(), registered), false);
  // The project 1 declaration keeps its own shape: the opt-in enters under `background`.
  const p1 = descriptorOf(t, channel(undefined, { maxTasks: 4 }), registered);
  assert.deepEqual(p1.backgroundTools, { slow: { foregroundTimeoutMs: 20000 } });
  // The scheduling experiment binds the same opt-in without a `background` key.
  const enabled = descriptorOf(t, channel({}), registered);
  assert.equal('background' in enabled, false);
  assert.deepEqual(enabled.backgroundTools, { slow: { foregroundTimeoutMs: 20000 } });
  assert.notEqual(hashOf(t, channel({}), registered), closed);
  // A reachable service on a delegation face enters the same map with its
  // declared policy, `kind` included, through the function the tool
  // definition fingerprint also uses.
  const helper = { model: 'prov/text', instructions: 'Investigate.', end: END, tools: ['dev_server'] as const };
  const delegated = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'dev_server'], toolScheduling: {},
    delegation: { maxGeneration: 1, maxChildren: 1, targets: { helper } },
  });
  assert.deepEqual(descriptorOf(t, delegated, registered).backgroundTools, { dev_server: { allowDetach: true, kind: 'service' } });
});

class MemoryMcp {
  tools: Record<string, { description: string; schema: Record<string, unknown> }> = {};
  private readonly tasks: Promise<void>[] = [];

  serve(transport: Transport): void {
    const server = new Server({ name: 'in-process', version: '0.0.0' }, { capabilities: { tools: {} } });
    server.setRequestHandler(ListToolsRequestSchema, () => ({
      tools: Object.entries(this.tools).map(([name, entry]) => ({ name, description: entry.description, inputSchema: entry.schema })),
    }));
    server.setRequestHandler(CallToolRequestSchema, () => ({ content: [{ type: 'text' as const, text: 'called' }] }));
    this.tasks.push(server.connect(transport));
  }

  async stop(): Promise<void> {
    await Promise.allSettled(this.tasks);
  }
}

/** The descriptor of one scheduling declaration, including shapes declaration itself canonicalizes away. */
function schedulingDescriptor(toolScheduling: ToolScheduling | undefined): Record<string, unknown> {
  const declared = declareChannel({});
  const channel = toolScheduling === undefined ? declareChannel(undefined) : { ...declared, toolScheduling };
  return implementationDescriptor(channel, PROVIDER, PROVIDER.models[0]!, new Map(), undefined);
}

test('control canonicalizes to the empty declaration and overlap keeps its tier', () => {
  assert.deepEqual(declareChannel({}).toolScheduling, declareChannel({ mode: 'control' }).toolScheduling);
  assert.deepEqual(declareChannel({ mode: 'control', serialTools: ['clock'] }).toolScheduling, { serialTools: ['clock'] });
  assert.deepEqual(declareChannel({ mode: 'overlap' }).toolScheduling, { mode: 'overlap' });
  assert.deepEqual(declareChannel({ mode: 'overlap', serialTools: [] }).toolScheduling, { mode: 'overlap' });
  assert.throws(() => declareChannel({ mode: 'parallel' }), (error: unknown) => serviceError(error, 'invalid-channel'));
});

test('the descriptor writes only the overlap tier and canonical serial names', () => {
  assert.equal('toolScheduling' in schedulingDescriptor(undefined), false);
  assert.deepEqual(schedulingDescriptor({}).toolScheduling, {});
  assert.deepEqual(schedulingDescriptor({ mode: 'control' }).toolScheduling, {});
  assert.deepEqual(schedulingDescriptor({ mode: 'control', serialTools: [] }).toolScheduling, {});
  assert.deepEqual(schedulingDescriptor({ mode: 'overlap', serialTools: ['b', 'a', 'a'] }).toolScheduling, { mode: 'overlap', serialTools: ['a', 'b'] });
  assert.deepEqual(schedulingDescriptor({ serialTools: ['b', 'a'] }).toolScheduling, { serialTools: ['a', 'b'] });
});

test('control shares the empty declaration hash and overlap is a different deployment', () => {
  const empty = implementationHash(schedulingDescriptor({}));
  assert.equal(implementationHash(schedulingDescriptor({ mode: 'control' })), empty);
  assert.equal(implementationHash(schedulingDescriptor({ mode: 'control', serialTools: [] })), empty);
  assert.notEqual(implementationHash(schedulingDescriptor({ mode: 'overlap' })), empty);
  assert.equal('toolScheduling' in schedulingDescriptor(undefined), false);
});

test('overlap accepts a business root that owns queue_id; control refuses it', async t => {
  const queueProperty = { type: 'object', properties: { queue_id: { type: 'integer' } } };
  const registered = [tool('clock'), tool('owns_queue', queueProperty)];
  const overlap = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'owns_queue'],
    toolScheduling: { mode: 'overlap' },
  });
  const session = serverFor(t, overlap, registered).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(channelOf(session).toolScheduling, { mode: 'overlap' });
  await refusesAssembly(defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'owns_queue'],
    toolScheduling: { mode: 'control' },
  }), registered, 'invalid-channel', 'reserved-scheduling-field');
});

test('overlap refuses a reachable service and control accepts it', async t => {
  const registered = [tool('clock'), service('dev_server')];
  await refusesAssembly(defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'dev_server'],
    toolScheduling: { mode: 'overlap' },
  }), registered, 'invalid-channel', 'service-requires-control-mode');
  const session = serverFor(t, defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'dev_server'],
    toolScheduling: { mode: 'control' },
  }), registered).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(channelOf(session).toolScheduling, {});
});

test('overlap accepts a delegation end schema that declares force_serial; control refuses it', async t => {
  const endConflict = { ...END, properties: { ...END.properties, force_serial: { type: 'boolean' } } };
  const helper = { model: 'prov/text', instructions: 'Investigate.', end: endConflict, tools: ['clock'] as const };
  const registered = [tool('clock')];
  const overlap = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock'],
    toolScheduling: { mode: 'overlap' },
    delegation: { maxGeneration: 1, maxChildren: 1, targets: { helper } },
  });
  const session = serverFor(t, overlap, registered).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(channelOf(session).toolScheduling, { mode: 'overlap' });
  await refusesAssembly(defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock'],
    toolScheduling: { mode: 'control' },
    delegation: { maxGeneration: 1, maxChildren: 1, targets: { helper } },
  }), registered, 'invalid-channel', 'reserved-scheduling-field');
});

test('overlap still refuses allowDetach on a non-service', async () => {
  const registered = [tool('clock'), tool('detachable', SCHEMA, { allowDetach: true })];
  await refusesAssembly(defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'detachable'],
    toolScheduling: { mode: 'overlap' },
  }), registered, 'invalid-channel', 'detach-requires-service');
});

test('overlap still refuses a serial name outside the channel tools or unregistered', async () => {
  const registered = [tool('clock'), tool('orders_lookup')];
  await refusesAssembly(declareChannel({ mode: 'overlap', serialTools: ['orders_lookup'] }, ['clock']), registered, 'invalid-channel');
  await refusesAssembly(declareChannel({ mode: 'overlap', serialTools: ['missing'] }, ['clock', 'missing']), registered, 'invalid-channel');
});

test('a refresh that would break the scheduling contract refuses and keeps the previous face', async t => {
  const memory = new MemoryMcp();
  memory.tools.lookup = { description: 'Look up one order.', schema: structuredClone(SCHEMA) };
  const command = ['python', '-m', 'scheduling'];
  const original = mcpRuntime.stdioTransport;
  mcpRuntime.stdioTransport = async (source: McpDeclaredSource) => {
    const [client, remote] = InMemoryTransport.createLinkedPair();
    memory.serve(remote);
    return client;
  };
  t.after(() => { mcpRuntime.stdioTransport = original; });
  const source = defineMcpTools({ command, namePrefix: 'remote_' });
  await source.connect();
  t.after(async () => { await source.connection?.close(); await memory.stop(); });

  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['remote_lookup', 'clock'], toolScheduling: { serialTools: ['remote_lookup'] } });
  const server = serverFor(t, channel, [tool('clock')], { mcpSources: [source] });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const before = session.view().implementation?.availableHash;

  // The refreshed face carries a reserved scheduling field: refused before the swap.
  memory.tools.lookup = { description: 'Look up one order.', schema: { type: 'object', properties: { queue_id: { type: 'integer' } } } };
  await assert.rejects(server.refreshMcpTools(source), (error: unknown) => serviceError(error, 'invalid-channel', 'reserved-scheduling-field'));
  assert.equal(session.view().implementation?.availableHash, before);
  assert.ok(server.registry.get('remote_lookup') !== undefined);

  // A refreshed face that drops the serial name does not refuse: the name
  // stays declared, and a call to it lands on the existing not-allowed path.
  memory.tools.other = { description: 'Something else.', schema: structuredClone(SCHEMA) };
  delete memory.tools.lookup;
  const diff = await server.refreshMcpTools(source);
  assert.deepEqual(diff, { added: ['remote_other'], removed: ['remote_lookup'] });
  assert.equal(session.view().implementation?.availableHash, before);
  assert.equal(server.registry.has('remote_lookup'), false);
  assert.deepEqual(channelOf(session).toolScheduling, { serialTools: ['remote_lookup'] });
});
