/** Adopted definitions stay put when the host mutates the original containers. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import {
  createAgentServer,
  defineGenerationChannel,
  defineInteractiveChannel,
  defineLoopChannel,
  defineTool,
  defineWorkflowChannel,
  ServiceError,
} from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { ModelTool } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const END = {
  type: 'object',
  properties: { answer: { type: 'string' } },
  required: ['answer'],
};
const FETCH = {
  type: 'object',
  properties: { q: { type: 'string', enum: ['a'] } },
  required: ['q'],
};

function workspace(t: TestContext): { dataDir: string; servers: AgentServer[] } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-freeze-'));
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { dataDir, servers };
}

function toolNamed(tools: readonly ModelTool[] | undefined, name: string): ModelTool {
  const found = tools?.find(tool => tool.name === name);
  assert.ok(found, name);
  return found;
}

test('declared json is independent of the input containers', () => {
  const limits: Record<string, number> = {
    timeoutMs: 1000, maxToolCalls: 2, maxQueuedInputs: 3, maxConcurrentTools: 4,
  };
  const tools = ['fetch'];
  const sampling = { maxOutputTokens: 16 };
  const answer: { type: string } = { type: 'string' };
  const properties: Record<string, { type: string }> = { answer };
  const end = { type: 'object', properties, required: ['answer'] };
  const configSampling = { maxOutputTokens: 11 };
  const configTools = ['fetch'];
  const configurations: Record<string, {
    model: string; instructions: string; sampling?: { maxOutputTokens: number }; tools?: string[]; end?: typeof end;
  }> = {
    main: { model: 'prov/text', instructions: 'Keep.', sampling: configSampling, tools: configTools, end },
  };
  const delegation = {
    maxGeneration: 1,
    maxChildren: 1,
    targets: {
      child: { model: 'prov/text', instructions: 'Child.', end, sampling: configSampling, tools: configTools },
    },
  };
  const initial = (content: string) => content;
  const advance = () => undefined;
  const generation = defineGenerationChannel({
    name: 'gen', version: '1', model: 'prov/text', instructions: 'G',
    sampling, limits: { timeoutMs: limits.timeoutMs },
  });
  const interactive = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.',
    sampling, limits, tools, delegation,
  });
  const workflow = defineWorkflowChannel({
    name: 'flow', version: '1', execute: { configurations }, initial, advance,
    delegation, limits: { maxModelCalls: 3, maxToolCalls: 2 },
  });
  const loop = defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 1000, execute: { configurations }, initial, advance,
    limits: { timeoutMs: 1000, maxModelCalls: 3 },
  });

  for (const key of Object.keys(limits)) delete limits[key];
  limits.timeoutMs = 1;
  tools.push('other');
  tools[0] = 'replaced';
  sampling.maxOutputTokens = 1;
  configurations.main.instructions = 'Changed.';
  configurations.extra = { model: 'prov/text', instructions: 'No.' };
  answer.type = 'number';
  properties.extra = { type: 'boolean' };
  configSampling.maxOutputTokens = 1;
  configTools.push('other');

  assert.deepEqual(generation.limits, { timeoutMs: 1000 });
  assert.deepEqual(generation.sampling, { maxOutputTokens: 16 });
  assert.notEqual(generation.sampling, sampling);
  assert.deepEqual(interactive.limits, {
    timeoutMs: 1000, maxToolCalls: 2, maxQueuedInputs: 3, maxConcurrentTools: 4,
  });
  assert.notEqual(interactive.limits, limits);
  assert.deepEqual(interactive.tools, ['fetch']);
  assert.notEqual(interactive.tools, tools);
  assert.deepEqual(interactive.sampling, { maxOutputTokens: 16 });
  const child = interactive.delegation?.targets.child;
  assert.ok(child);
  assert.equal(child.instructions, 'Child.');
  assert.deepEqual(child.end, END);
  assert.notEqual(child.end, end);
  assert.deepEqual(child.tools, ['fetch']);
  assert.notEqual(child.tools, configTools);
  assert.deepEqual(child.sampling, { maxOutputTokens: 11 });
  assert.notEqual(child.sampling, configSampling);
  assert.equal(workflow.initial, initial);
  assert.equal(workflow.advance, advance);
  for (const channel of [workflow, loop]) {
    const adopted = channel.execute.configurations;
    assert.deepEqual(Object.keys(adopted), ['main']);
    assert.equal(adopted.main.instructions, 'Keep.');
    assert.deepEqual(adopted.main.end, END);
    assert.notEqual(adopted.main.end, end);
    assert.deepEqual(adopted.main.tools, ['fetch']);
    assert.notEqual(adopted.main.tools, configTools);
    assert.deepEqual(adopted.main.sampling, { maxOutputTokens: 11 });
  }
  assert.deepEqual(workflow.limits, { maxModelCalls: 3, maxToolCalls: 2 });
  assert.deepEqual(loop.limits, { timeoutMs: 1000, maxModelCalls: 3 });
});

test('tool parameters are independent of the input schema', () => {
  const nested: { type: string; enum: string[] } = { type: 'string', enum: ['a'] };
  const properties: Record<string, unknown> = { q: nested };
  const required = ['q'];
  const parameters = { type: 'object', properties, required };
  const sources = ['docs'];
  const execute = () => undefined;
  const tool = defineTool({
    name: 'fetch', description: 'Fetch.', parameters, execute, sources,
  });
  nested.enum.push('b');
  nested.type = 'number';
  properties.extra = { type: 'boolean' };
  required.push('extra');
  sources.push('other');
  assert.deepEqual(tool.parameters, FETCH);
  assert.notEqual(tool.parameters, parameters);
  assert.deepEqual(tool.sources, ['docs']);
  assert.notEqual(tool.sources, sources);
  assert.equal(tool.execute, execute);
});

test('assembly containers do not retarget the server', async (t) => {
  const limits = { maxToolCalls: 2 };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.',
    tools: ['fetch'], limits,
  });
  const extra = defineInteractiveChannel({
    name: 'extra', version: '1', model: 'prov/text', instructions: 'Other.',
  });
  const channels = [channel];
  const providers = [structuredClone(PROVIDER)];
  const fetch = defineTool({
    name: 'fetch', description: 'Fetch.', parameters: structuredClone(FETCH),
    execute: () => ({ ok: true }),
  });
  const registered = [fetch];
  const protocol = new ScriptedProtocol([{ text: 'done' }]);
  const { dataDir, servers } = workspace(t);
  const server = createAgentServer({
    dataDir, channels, providers, authorize: () => true, resolveCredential: () => 'secret',
    protocol, registeredTools: registered,
  }) as AgentServer;
  servers.push(server);
  channels.push(extra);
  providers.length = 0;
  registered.length = 0;
  registered.push(defineTool({
    name: 'other', description: 'Other.', parameters: { type: 'object' }, execute: () => undefined,
  }));
  limits.maxToolCalls = 9;

  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal(session.view().channel, 'chat');
  assert.throws(
    () => server.createSession({ channel: 'extra', sessionId: randomUUID(), principal: PRINCIPAL }),
    (error: unknown) => error instanceof ServiceError && error.code === 'unknown-channel',
  );
  const submission = await session.submit('r1', 'go');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  const names = protocol.requests[0].payload.tools?.map(tool => tool.name) ?? [];
  assert.ok(names.includes('fetch'));
  assert.equal(names.includes('other'), false);
  assert.deepEqual(toolNamed(protocol.requests[0].payload.tools, 'fetch').parameters, FETCH);
  assert.equal(channel.limits.maxToolCalls, 2);
});

test('a workflow request keeps the adopted instructions', async (t) => {
  const answer: { type: string } = { type: 'string' };
  const properties: Record<string, { type: string }> = { answer };
  const end = { type: 'object', properties, required: ['answer'] };
  const configurations: Record<string, { model: string; instructions: string; tools: string[]; end: typeof end }> = {
    main: { model: 'prov/text', instructions: 'Original instruction.', tools: ['fetch'], end },
  };
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1', execute: { configurations }, initial: () => ({}),
    advance: async (_progress, ctx) => {
      ctx.finish(await ctx.investigate('lookup', 'main', 'material'));
    },
  });
  const fetch = defineTool({
    name: 'fetch', description: 'Fetch.', parameters: { type: 'object' },
    execute: () => ({ data: 'D' }),
  });
  const protocol = new ScriptedProtocol([{
    toolCalls: [{ id: 'call_0', name: 'end', arguments: '{"answer":"kept"}' }],
  }]);
  const { dataDir, servers } = workspace(t);
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [structuredClone(PROVIDER)],
    authorize: () => true, resolveCredential: () => 'secret', protocol, registeredTools: [fetch],
  }) as AgentServer;
  servers.push(server);
  configurations.main.instructions = 'Replaced instruction.';
  answer.type = 'number';
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', '{}');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { answer: 'kept' } });
  const system = protocol.requests[0].payload.messages[0];
  assert.equal(system.role, 'system');
  assert.equal(system.role === 'system' && system.content.includes('Original instruction.'), true);
  assert.equal(system.role === 'system' && system.content.includes('Replaced instruction.'), false);
  assert.deepEqual(toolNamed(protocol.requests[0].payload.tools, 'end').parameters, END);
});

test('an adopted channel object stays independent of later field writes', async (t) => {
  let advanced = false;
  const advance = async (_progress: unknown, ctx: WorkflowContext) => {
    advanced = true;
    ctx.finish(await ctx.investigate('lookup', 'main', 'material'));
  };
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1', limits: { maxModelCalls: 2 },
    execute: { configurations: { main: { model: 'prov/text', instructions: 'Keep.', tools: ['fetch'], end: structuredClone(END) } } },
    initial: () => ({}), advance,
  });
  const protocol = new ScriptedProtocol([
    { text: 'not done yet' },
    { toolCalls: [{ id: 'call_0', name: 'end', arguments: '{"answer":"kept"}' }] },
  ]);
  const { dataDir, servers } = workspace(t);
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [structuredClone(PROVIDER)],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
    registeredTools: [defineTool({
      name: 'fetch', description: 'Fetch.', parameters: { type: 'object' }, execute: () => ({ data: 'D' }),
    })],
  }) as AgentServer;
  servers.push(server);
  channel.limits.maxModelCalls = 1;
  const declaredTools = channel.execute.configurations.main.tools as string[];
  declaredTools.push('other');
  declaredTools[0] = 'replaced';
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', '{}');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { answer: 'kept' } });
  assert.equal(protocol.requests.length, 2);
  const names = protocol.requests[0].payload.tools?.map(tool => tool.name) ?? [];
  assert.ok(names.includes('fetch'));
  assert.equal(names.includes('other'), false);
  assert.equal(names.includes('replaced'), false);
  assert.equal(channel.advance, advance);
  assert.equal(advanced, true);
});

test('an adopted tool definition stays independent of later parameter writes', async (t) => {
  const nested: { type: string; enum: string[] } = { type: 'string', enum: ['a'] };
  const parameters = { type: 'object', properties: { q: nested }, required: ['q'] };
  let executed = 0;
  const execute = () => {
    executed += 1;
    return { ok: true };
  };
  const tool = defineTool({ name: 'fetch', description: 'Fetch.', parameters, execute });
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['fetch'],
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'fetch', arguments: '{"q":"a"}' }] },
    { text: 'done' },
  ]);
  const { dataDir, servers } = workspace(t);
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [structuredClone(PROVIDER)],
    authorize: () => true, resolveCredential: () => 'secret', protocol, registeredTools: [tool],
  }) as AgentServer;
  servers.push(server);
  const adopted = tool.parameters as { properties: { q: { type: string; enum: string[] } }; required: string[] };
  adopted.properties.q.enum.push('b');
  adopted.properties.q.type = 'number';
  (adopted.properties as Record<string, unknown>).extra = { type: 'boolean' };
  adopted.required.push('extra');
  const declaredTools = channel.tools as string[];
  declaredTools.push('other');
  declaredTools[0] = 'replaced';
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'go');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  const names = protocol.requests[0].payload.tools?.map(item => item.name) ?? [];
  assert.ok(names.includes('fetch'));
  assert.equal(names.includes('other'), false);
  assert.equal(names.includes('replaced'), false);
  assert.deepEqual(toolNamed(protocol.requests[0].payload.tools, 'fetch').parameters, FETCH);
  assert.equal(tool.execute, execute);
  assert.equal(executed, 1);
});

test('the authorize callback stays live', async (t) => {
  const allowed = { ok: true };
  const authorize = () => allowed.ok;
  const channel = defineGenerationChannel({
    name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.',
  });
  const { dataDir, servers } = workspace(t);
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [structuredClone(PROVIDER)], authorize,
    resolveCredential: () => 'secret', protocol: new ScriptedProtocol([{ text: 'done' }]),
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal(session.view().channel, 'gen');
  allowed.ok = false;
  assert.throws(
    () => session.view(),
    (error: unknown) => error instanceof ServiceError && error.code === 'forbidden',
  );
  allowed.ok = true;
  assert.equal(session.view().status, 'open');
});
