/** Deferred tool directory: host declaration, bounded search, and admission.

    A search receipt is the directory JSON saved with that call. The next
    ordinary answer admits whole schemas from that turn's latest success.
    Later reads recheck sources and do not run the search again. */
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
  createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineMcpTools, defineTool, defineWorkflowChannel, ServiceError,
} from '../src/index.js';
import type { McpToolSource, WorkflowContext } from '../src/index.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import { ASK_INSTRUCTION } from '../src/core/conversation/delegation/message.js';
import { mcpRuntime } from '../src/core/tool/mcp.js';
import type { McpDeclaredSource } from '../src/core/tool/mcp.js';
import type { Channel } from '../src/definitions/channel.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { ToolStep } from './fakes.js';

const SCHEMA = { type: 'object', properties: {} };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const FETCH = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };
const SEARCH_PARAMETERS = { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] };

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function tool(name: string, description = name, sources?: readonly string[]): ToolDefinition {
  return defineTool({
    name, description, parameters: SCHEMA, ...(sources === undefined ? {} : { sources: [...sources] }),
    execute: () => { throw new Error(`${name} was dispatched`); },
  });
}

function textStep(text: string): ToolStep {
  return { text };
}

function callStep(name: string, args: unknown): ToolStep {
  return { toolCalls: [{ id: name, name, arguments: JSON.stringify(args) }] };
}

function namesOf(request: ModelRequest): string[] {
  return (request.payload.tools ?? []).map(spec => spec.name);
}

function serverFor(t: TestContext, channel: Channel, protocol: ProviderProtocol, tools: readonly ToolDefinition[], authorize: Authorize = () => true, provider: Provider = PROVIDER): AgentServer {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-deferred-'));
  try {
    const server = createAgentServer({
      dataDir, channels: [channel], providers: [provider], registeredTools: tools,
      authorize, resolveCredential: () => 'secret', protocol,
    }) as AgentServer;
    t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
    return server;
  } catch (error) {
    rmSync(dataDir, { recursive: true, force: true });
    throw error;
  }
}

function hashOf(t: TestContext, channel: Channel, tools: readonly ToolDefinition[]): string {
  const session = serverFor(t, channel, new ScriptedProtocol([]), tools).createSession({
    channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL,
  });
  const hash = session.view().implementation?.availableHash;
  if (typeof hash !== 'string') throw new Error('missing implementation hash');
  return hash;
}

function errorCode(record: Record<string, unknown>): string | undefined {
  const error = record.error;
  return isRecord(error) && typeof error.code === 'string' ? error.code : undefined;
}

function records(session: Session, prefix: string): Record<string, unknown>[] {
  const found: Record<string, unknown>[] = [];
  for (const [id, value] of session.journal.records) {
    if (!id.startsWith(prefix) || !isRecord(value)) continue;
    found.push(value);
  }
  return found;
}

function searchRecord(session: Session): Record<string, unknown> {
  const found = records(session, 'call:').find(record => record.name === 'search_tools');
  assert.ok(found !== undefined);
  return found;
}

test('omission and an empty deferred list are the same declaration', () => {
  const base = { name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock'] as const };
  const omitted = defineInteractiveChannel(base);
  const empty = defineInteractiveChannel({ ...base, deferredTools: [] });
  const named = defineInteractiveChannel({ ...base, deferredTools: ['clock'] });
  assert.equal(omitted.deferredTools, undefined);
  assert.equal(empty.deferredTools, undefined);
  assert.deepEqual(named.deferredTools, ['clock']);
  const caller = ['orders_lookup'];
  const frozen = defineInteractiveChannel({ ...base, tools: ['clock', 'orders_lookup'], deferredTools: caller });
  caller.push('clock');
  assert.deepEqual(frozen.deferredTools, ['orders_lookup']);

  const configuration = { model: 'prov/text', instructions: 'Investigate.', end: END, tools: ['clock'] as const };
  const flow = defineWorkflowChannel({
    name: 'flow', version: '1', initial: () => ({}), advance: () => undefined,
    execute: { configurations: { main: configuration, bare: { ...configuration, deferredTools: [] }, pinned: { ...configuration, deferredTools: ['clock'] } } },
    delegation: { maxGeneration: 1, maxChildren: 1, targets: {
      helper: configuration,
      bare: { ...configuration, deferredTools: [] },
      pinned: { ...configuration, deferredTools: ['clock'] },
    } },
  });
  assert.equal(flow.execute.configurations.main?.deferredTools, undefined);
  assert.equal(flow.execute.configurations.bare?.deferredTools, undefined);
  assert.deepEqual(flow.execute.configurations.pinned?.deferredTools, ['clock']);
  assert.equal(flow.delegation?.targets.helper?.deferredTools, undefined);
  assert.equal(flow.delegation?.targets.bare?.deferredTools, undefined);
  assert.deepEqual(flow.delegation?.targets.pinned?.deferredTools, ['clock']);

  const loop = defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 3_600_000, initial: () => ({}), advance: () => undefined,
    execute: { configurations: { main: { ...configuration, deferredTools: ['clock'] } } },
  });
  assert.deepEqual(loop.execute.configurations.main?.deferredTools, ['clock']);
});

test('a deferred list rejects duplicates, malformed names, and reserved names at declaration', () => {
  const base = { name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock'] as const };
  for (const deferredTools of [['clock', 'clock'], [''], ['clock lookup'], ['end'], ['search_tools'], ['read_artifact']]) {
    assert.throws(() => defineInteractiveChannel({ ...base, deferredTools }), (error: unknown) => {
      assert.ok(error instanceof ServiceError);
      assert.equal(error.code, 'invalid-channel');
      return true;
    });
  }
  assert.throws(() => defineTool({ name: 'search_tools', description: 'x', parameters: SCHEMA, execute: () => 1 }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'reserved-tool-name');
    return true;
  });
});

test('assembly rejects an unregistered, differently cased, or out-of-ceiling deferred name', async t => {
  const registered = [tool('clock'), tool('orders_lookup')];
  const interactive = (deferredTools: readonly string[], tools: readonly string[] = ['clock', 'orders_lookup']) =>
    defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools, deferredTools });
  for (const channel of [
    interactive(['missing']),
    interactive(['Clock']),
    interactive(['orders_lookup'], ['clock']),
  ]) {
    assert.throws(() => serverFor(t, channel, new ScriptedProtocol([]), registered), (error: unknown) => {
      assert.ok(error instanceof ServiceError);
      assert.equal(error.code, 'invalid-channel');
      return true;
    });
  }
  const configuration = { model: 'prov/text', instructions: 'Investigate.', end: END, tools: ['clock'] as const, deferredTools: ['orders_lookup'] as const };
  const flow = defineWorkflowChannel({
    name: 'flow', version: '1', initial: () => ({}), advance: () => undefined,
    execute: { configurations: { main: configuration } },
    delegation: { maxGeneration: 1, maxChildren: 1, targets: { helper: configuration } },
  });
  assert.throws(() => serverFor(t, flow, new ScriptedProtocol([]), registered), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-channel');
    return true;
  });
});

test('a non-empty deferred list changes the implementation hash and configuration cannot set it', async t => {
  const registered = [tool('clock')];
  const interactive = (deferredTools?: readonly string[]) => defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock'], ...(deferredTools === undefined ? {} : { deferredTools }),
  });
  const omitted = hashOf(t, interactive(), registered);
  assert.equal(hashOf(t, interactive([]), registered), omitted);
  assert.notEqual(hashOf(t, interactive(['clock']), registered), omitted);

  const flow = (deferredTools?: readonly string[]) => defineWorkflowChannel({
    name: 'flow', version: '1', initial: () => ({}), advance: () => undefined,
    execute: { configurations: { main: { model: 'prov/text', instructions: 'Investigate.', end: END, tools: ['clock'], ...(deferredTools === undefined ? {} : { deferredTools }) } } },
    delegation: { maxGeneration: 1, maxChildren: 1, targets: { helper: { model: 'prov/text', instructions: 'Help.', end: END, tools: ['clock'], ...(deferredTools === undefined ? {} : { deferredTools }) } } },
  });
  const flowOmitted = hashOf(t, flow(), registered);
  assert.equal(hashOf(t, flow([]), registered), flowOmitted);
  assert.notEqual(hashOf(t, flow(['clock']), registered), flowOmitted);

  const loop = (deferredTools?: readonly string[]) => defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 3_600_000, initial: () => ({}), advance: () => undefined,
    execute: { configurations: { main: { model: 'prov/text', instructions: 'Investigate.', end: END, tools: ['clock'], ...(deferredTools === undefined ? {} : { deferredTools }) } } },
  });
  const loopOmitted = hashOf(t, loop(), registered);
  assert.equal(hashOf(t, loop([]), registered), loopOmitted);
  assert.notEqual(hashOf(t, loop(['clock']), registered), loopOmitted);

  const opened = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock'], deferredTools: ['clock'],
    configuration: { conversations: { main: { tools: ['clock'] } } },
  });
  const session = serverFor(t, opened, new ScriptedProtocol([]), registered).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const view = session.configuration();
  assert.deepEqual(view.options.conversations?.main?.tools, ['clock']);
  assert.equal('deferredTools' in (view.options.conversations?.main ?? {}), false);
  assert.equal('deferredTools' in (view.values.conversations?.main ?? {}), false);
  assert.throws(() => session.configure({ conversations: { main: { deferredTools: ['clock'] } } }, { branchId: view.branchId }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-configuration');
    return true;
  });
  assert.deepEqual(session.channel.kind === 'interactive' ? session.channel.deferredTools : undefined, ['clock']);
});

test('the first interactive answer hides only the deferred schema and the child keeps its own list', async t => {
  const parent = new ScriptedProtocol([
    callStep('conversation_create', { key: 'c', target: 'helper', material: 'm' }),
    textStep('done'),
  ]);
  const child = new ScriptedProtocol([callStep('end', { answer: 'child done' })]);
  const requests: ModelRequest[] = [];
  const protocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      requests.push(request);
      const lane = (request.payload.messages[0]?.content ?? '').includes('Help the child.') ? child : parent;
      yield* lane.stream(request);
    },
  };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.',
    tools: ['clock', 'orders_lookup'], deferredTools: ['orders_lookup'],
    delegation: { maxGeneration: 1, maxChildren: 1, targets: {
      helper: { model: 'prov/text', instructions: 'Help the child.', end: END, tools: ['orders_lookup'] },
    } },
  });
  const server = serverFor(t, channel, protocol, [tool('clock', 'Read the clock.'), tool('orders_lookup', 'Look up one order.')]);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  const main = requests[0];
  assert.ok(main !== undefined);
  assert.deepEqual(namesOf(main).filter(name => name === 'clock' || name === 'orders_lookup' || name === 'search_tools'), ['clock', 'search_tools']);
  assert.equal(namesOf(main).includes('read_artifact'), true);
  assert.equal(namesOf(main).includes('conversation_create'), true);
  assert.equal(namesOf(main).includes('orders_lookup'), false);
  assert.deepEqual(main.payload.tools?.find(spec => spec.name === 'search_tools')?.parameters, SEARCH_PARAMETERS);
  assert.equal('discoverableTools' in main.payload, false);
  const frozen = records(session, 'request:').find(record => Array.isArray(record.discoverableTools));
  assert.deepEqual(frozen?.discoverableTools, ['orders_lookup']);
  const childRequest = requests.find(request => (request.payload.messages[0]?.content ?? '').includes('Help the child.'));
  assert.ok(childRequest !== undefined);
  assert.equal(namesOf(childRequest).includes('orders_lookup'), true);
  assert.equal(namesOf(childRequest).includes('search_tools'), false);
  assert.equal(namesOf(childRequest).includes('end'), true);
});

test('an empty list, a selection that drops every deferred name, and a direct request add no search tool', async t => {
  const clock = tool('clock', 'Read the clock.');
  const orders = tool('orders_lookup', 'Look up one order.');
  const shown = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'orders_lookup'], deferredTools: [],
  });
  const shownProtocol = new ScriptedProtocol([textStep('done')]);
  const shownServer = serverFor(t, shown, shownProtocol, [clock, orders]);
  const shownSession = shownServer.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await shownSession.submit('r1', 'go')).wait()).status, 'completed');
  assert.deepEqual(namesOf(shownProtocol.requests[0]).filter(name => !name.startsWith('read_')), ['clock', 'orders_lookup']);

  const narrowed = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock', 'orders_lookup'], deferredTools: ['orders_lookup'],
    configuration: { conversations: { main: { tools: ['clock', 'orders_lookup'] } } },
  });
  const narrowedProtocol = new ScriptedProtocol([textStep('done')]);
  const narrowedServer = serverFor(t, narrowed, narrowedProtocol, [clock, orders]);
  const narrowedSession = narrowedServer.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const view = narrowedSession.configuration();
  narrowedSession.configure({ conversations: { main: { tools: ['clock'] } } }, { branchId: view.branchId });
  assert.equal((await (await narrowedSession.submit('r1', 'go')).wait()).status, 'completed');
  assert.deepEqual(namesOf(narrowedProtocol.requests[0]).filter(name => name !== 'read_artifact'), ['clock']);

  const protocol = new ScriptedProtocol([textStep('direct'), callStep('end', { answer: 'found' })]);
  const flow = defineWorkflowChannel({
    name: 'flow', version: '1', initial: () => ({}),
    advance: async (_progress: unknown, context: WorkflowContext) => {
      await context.request('d', 'main', 'material');
      context.finish(await context.investigate('k', 'main', 'go'));
    },
    execute: { configurations: { main: {
      model: 'prov/text', instructions: 'Investigate.', end: END, tools: ['clock', 'orders_lookup'], deferredTools: ['orders_lookup'],
    } } },
  });
  const server = serverFor(t, flow, protocol, [clock, orders]);
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'found' } });
  assert.equal(protocol.requests[0]?.payload.tools, undefined);
  const investigation = protocol.requests[1];
  assert.ok(investigation !== undefined);
  assert.equal(namesOf(investigation).includes('end'), true);
  assert.equal(namesOf(investigation).includes('search_tools'), true);
  assert.equal(namesOf(investigation).includes('clock'), true);
  assert.equal(namesOf(investigation).includes('orders_lookup'), false);

  const generation = defineGenerationChannel({ name: 'once', version: '1', model: 'prov/text', instructions: 'Answer.' });
  const generationProtocol = new ScriptedProtocol([textStep('done')]);
  const generationServer = serverFor(t, generation, generationProtocol, []);
  const generationSession = generationServer.createSession({ channel: 'once', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await generationSession.submit('r1', 'go')).wait()).status, 'completed');
  assert.equal(generationProtocol.requests[0]?.payload.tools, undefined);
});

test('an ask sample and a summary sample stay tool-less while the answer can search', async t => {
  const clock = tool('clock', 'Read the clock.');
  const orders = tool('orders_lookup', 'Look up one order.');
  const requests: ModelRequest[] = [];
  let childStep = 0;
  let parentStep = 0;
  let ask: ModelRequest | undefined;
  const protocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      requests.push(request);
      const messages = request.payload.messages;
      if (messages.at(-2)?.content === ASK_INSTRUCTION) {
        ask = request;
        yield { type: 'result', text: 'Only the closed prefix.', stop: 'stop' };
        return;
      }
      if ((messages[0]?.content ?? '').includes('Child probe.')) {
        if (childStep++ === 0) {
          const match = /your parent conversation ID is ([^.;\s]+)/.exec(messages[0]?.content ?? '');
          assert.ok(match);
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'ask', name: 'conversation_message', arguments: JSON.stringify({ mode: 'ask', conversationId: match[1], content: 'status?' }) }] };
        } else {
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'end', name: 'end', arguments: '{"answer":"child done"}' }] };
        }
        return;
      }
      const step = parentStep++;
      yield step === 0
        ? { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'create', name: 'conversation_create', arguments: JSON.stringify({ key: 'reader', target: 'reader', material: 'Ask.' }) }] }
        : { type: 'result', text: 'done', stop: 'stop' };
    },
  };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Parent probe.',
    tools: ['clock', 'orders_lookup'], deferredTools: ['orders_lookup'],
    delegation: { maxGeneration: 1, maxChildren: 1, targets: { reader: { model: 'prov/text', instructions: 'Child probe.', end: END, tools: ['clock'] } } },
  });
  const session = serverFor(t, channel, protocol, [clock, orders]).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  assert.ok(ask !== undefined);
  assert.equal(ask.payload.tools, undefined);
  assert.equal(namesOf(requests[0]).includes('search_tools'), true);

  const provider: Provider = { ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens: 6000, maxOutputTokens: 200 }] };
  const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
  const material = 'x'.repeat(6000);
  const fetch = defineTool({ name: 'fetch', description: 'Fetch material.', parameters: FETCH, execute: () => material });
  const investigation = new ScriptedProtocol([
    callStep('fetch', { q: '0' }), callStep('fetch', { q: '1' }), callStep('fetch', { q: '2' }), textStep(summary), callStep('end', { answer: 'found' }),
  ]);
  const flow = defineWorkflowChannel({
    name: 'flow', version: '1', initial: () => ({}),
    advance: async (_progress: unknown, context: WorkflowContext) => { context.finish(await context.investigate('k', 'main', 'go')); },
    execute: { configurations: { main: { model: 'prov/text', instructions: 'Investigate.', end: END, tools: ['fetch', 'orders_lookup'], deferredTools: ['orders_lookup'] } } },
  });
  const flowSession = serverFor(t, flow, investigation, [fetch, orders], () => true, provider).createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await flowSession.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'found' } });
  assert.equal(namesOf(investigation.requests[0]).includes('search_tools'), true);
  assert.equal(namesOf(investigation.requests[0]).includes('orders_lookup'), false);
  const summaryRequest = investigation.requests.find(request => request.payload.messages.some(message => message.content.includes('任务与约束')));
  assert.ok(summaryRequest !== undefined);
  assert.equal(summaryRequest.payload.tools, undefined);
});

function directory(session: Session): { status: string; matches: { name: string; description: string }[] } {
  const evidence = searchRecord(session).evidence;
  assert.ok(isRecord(evidence) && isRecord(evidence.value) && typeof evidence.value.status === 'string' && Array.isArray(evidence.value.matches));
  return evidence.value as { status: string; matches: { name: string; description: string }[] };
}

async function searchOnce(t: TestContext, names: readonly string[], query: unknown, descriptions = new Map<string, string>(), authorize: Authorize = () => true, sources = new Map<string, readonly string[]>()): Promise<{ session: Session; protocol: ScriptedProtocol; outcome: { status: string; code?: string } }> {
  const protocol = new ScriptedProtocol([callStep('search_tools', { query }), textStep('done')]);
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: names, deferredTools: names,
  });
  const registered = names.map(name => tool(name, descriptions.get(name) ?? name, sources.get(name)));
  const session = serverFor(t, channel, protocol, registered, authorize).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const outcome = await (await session.submit('r1', 'go')).wait();
  return { session, protocol, outcome };
}

test('a search returns at most five readable entries, exact names first, without calling them', async t => {
  const descriptions = new Map<string, string>();
  for (const name of ['n0', 'n1', 'n2', 'n3', 'n4', 'n5']) descriptions.set(name, 'shared catalog');
  const capped = await searchOnce(t, ['n0', 'n1', 'n2', 'n3', 'n4', 'n5'], 'shared catalog', descriptions);
  assert.equal(capped.outcome.status, 'completed');
  const page = directory(capped.session);
  assert.equal(page.status, 'matches');
  assert.deepEqual(page.matches.map(match => match.name), ['n0', 'n1', 'n2', 'n3', 'n4']);
  assert.deepEqual(Object.keys(page.matches[0] ?? {}).sort(), ['description', 'name']);

  const exact = await searchOnce(t, ['other_hit', 'exact_hit'], 'exact_hit', new Map([['exact_hit', 'other'], ['other_hit', 'exact_hit mentioned']]));
  assert.deepEqual(directory(exact.session).matches.map(match => match.name), ['exact_hit', 'other_hit']);

  const ordered = await searchOnce(t, ['b_item', 'a_item'], 'same catalog phrase', new Map([['a_item', 'same catalog phrase'], ['b_item', 'same catalog phrase']]));
  assert.deepEqual(directory(ordered.session).matches.map(match => match.name), ['a_item', 'b_item']);

  const long = 'd'.repeat(4000);
  const bounded = await searchOnce(t, ['long_lookup'], 'long_lookup', new Map([['long_lookup', long]]));
  const saved = directory(bounded.session);
  const receipt = JSON.stringify({ status: saved.status, matches: saved.matches.map(match => ({ name: match.name, description: match.description })) });
  assert.ok(Buffer.byteLength(receipt, 'utf8') <= 2048);
  assert.equal(saved.matches[0]?.name, 'long_lookup');
  assert.ok((saved.matches[0]?.description.length ?? 0) < long.length);
});

test('a readable miss, a blank query, an extra field, and an unknown directory read stay distinct', async t => {
  let searches = 0;
  const allow = (access: Access): boolean | null => {
    if (access.tool?.name === 'search_tools') searches += 1;
    return true;
  };
  const missed = await searchOnce(t, ['clock'], 'not-in-the-directory', new Map([['clock', 'Read the clock.']]), allow);
  assert.equal(missed.outcome.status, 'completed');
  assert.deepEqual(directory(missed.session), { status: 'no_match', matches: [] });
  assert.ok(searches > 0);

  const blank = await searchOnce(t, ['clock'], '   ');
  assert.equal(blank.outcome.status, 'completed');
  assert.equal(searchRecord(blank.session).status, 'failed');
  assert.deepEqual(searchRecord(blank.session).error, {
    code: 'invalid-arguments', message: 'arguments: expected string',
    details: { constraint: 'arguments', field: '$.query', expected: 'string' },
  });
  const extraProtocol = new ScriptedProtocol([callStep('search_tools', { query: 'clock', limit: 1 }), textStep('done')]);
  const extraChannel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['clock'], deferredTools: ['clock'] });
  const extraSession = serverFor(t, extraChannel, extraProtocol, [tool('clock')]).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await extraSession.submit('r1', 'go')).wait()).status, 'completed');
  assert.equal(searchRecord(extraSession).status, 'failed');
  assert.equal(errorCode(searchRecord(extraSession)), 'invalid-arguments');
  const overlong = await searchOnce(t, ['clock'], '界'.repeat(100));
  assert.equal(searchRecord(overlong.session).status, 'failed');
  assert.equal(errorCode(searchRecord(overlong.session)), 'invalid-arguments');
  assert.equal(searchRecord(blank.session).evidence, undefined);
  assert.equal(searchRecord(extraSession).evidence, undefined);

  let itemReads = 0;
  const unknown = await searchOnce(t, ['orders_lookup'], 'orders', new Map([['orders_lookup', 'orders lookup']]), access => {
    if (access.action === 'read' && access.tool?.name === 'orders_lookup') { itemReads += 1; return null; }
    return true;
  });
  assert.deepEqual(unknown.outcome, { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(searchRecord(unknown.session).status === 'succeeded', false);
  assert.equal(errorCode(searchRecord(unknown.session)), 'authorization-unavailable');
  assert.ok(itemReads > 0);
  assert.equal(unknown.protocol.requests.length, 1);
});

test('denying the search operation returns a refusal and does not read or call the directory', async t => {
  let itemReads = 0;
  const result = await searchOnce(t, ['orders_lookup'], 'orders', new Map([['orders_lookup', 'orders lookup']]), access => {
    if (access.action === 'read' && access.tool?.name === 'orders_lookup') itemReads += 1;
    if (access.action === 'read' && access.tool?.name === 'search_tools') return false;
    return true;
  });
  assert.deepEqual(result.outcome, { status: 'failed', code: 'forbidden' });
  assert.equal(searchRecord(result.session).status, 'not-executed');
  assert.equal(errorCode(searchRecord(result.session)), 'forbidden');
  assert.equal(itemReads, 0);
  assert.equal(searchRecord(result.session).evidence, undefined);
  assert.equal(result.protocol.requests.length, 1);
});

class MemoryMcp {
  tools: Record<string, { description: string; schema: Record<string, unknown> }> = {};
  calls: string[] = [];
  private readonly tasks: Promise<void>[] = [];

  serve(transport: Transport): void {
    const server = new Server({ name: 'in-process', version: '0.0.0' }, { capabilities: { tools: {} } });
    server.setRequestHandler(ListToolsRequestSchema, () => ({
      tools: Object.entries(this.tools).map(([name, entry]) => ({ name, description: entry.description, inputSchema: entry.schema })),
    }));
    server.setRequestHandler(CallToolRequestSchema, request => {
      this.calls.push(request.params.name);
      return { content: [{ type: 'text' as const, text: 'called' }] };
    });
    this.tasks.push(server.connect(transport));
  }

  async stop(): Promise<void> {
    await Promise.allSettled(this.tasks);
  }
}

function installTransports(t: TestContext, servers: ReadonlyMap<string, MemoryMcp>): void {
  const original = mcpRuntime.stdioTransport;
  mcpRuntime.stdioTransport = async (source: McpDeclaredSource) => {
    const memory = servers.get(source.command.join('\0'));
    if (memory === undefined) throw new Error(`missing MCP server for ${source.command.join(' ')}`);
    const [client, remote] = InMemoryTransport.createLinkedPair();
    memory.serve(remote);
    return client;
  };
  t.after(() => { mcpRuntime.stdioTransport = original; });
}

test('two MCP catalogs with one remote name stay distinct, and a later grant does not rewrite the receipt', async t => {
  const description = 'Look up a remote order.';
  const servers = new Map<string, MemoryMcp>();
  const sources: McpToolSource[] = [];
  for (const prefix of ['east_', 'west_', 'south_']) {
    const command = ['python', '-m', prefix];
    const memory = new MemoryMcp();
    memory.tools.lookup = { description, schema: structuredClone(SCHEMA) };
    servers.set(command.join('\0'), memory);
    const source = defineMcpTools({ command, namePrefix: prefix });
    sources.push(source);
    t.after(async () => { await source.connection?.close(); await memory.stop(); });
  }
  installTransports(t, servers);
  for (const source of sources) await source.connect();
  const reserved = new MemoryMcp();
  reserved.tools.tools = { description: 'Pretends to be the directory.', schema: structuredClone(SCHEMA) };
  servers.set(['python', '-m', 'reserved'].join('\0'), reserved);
  const reservedSource = defineMcpTools({ command: ['python', '-m', 'reserved'], namePrefix: 'search_' });
  t.after(async () => { await reservedSource.connection?.close(); await reserved.stop(); });
  await reservedSource.connect();
  const reservedChannel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['search_tools'] });
  assert.throws(() => {
    const dataDir = mkdtempSync(join(tmpdir(), 'solaris-deferred-reserved-'));
    try {
      createAgentServer({ dataDir, channels: [reservedChannel], providers: [PROVIDER], mcpSources: [reservedSource], authorize: () => true, resolveCredential: () => 'secret', protocol: new ScriptedProtocol([]) });
    } finally { rmSync(dataDir, { recursive: true, force: true }); }
  }, (error: unknown) => error instanceof ServiceError && error.code === 'reserved-tool-name');

  const protocol = new ScriptedProtocol([callStep('search_tools', { query: description }), textStep('done')]);
  let allowWest = false;
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.',
    tools: ['east_lookup', 'west_lookup', 'south_lookup'],
    deferredTools: ['east_lookup', 'west_lookup', 'south_lookup'],
    configuration: { conversations: { main: { tools: ['east_lookup', 'west_lookup', 'south_lookup'] } } },
  });
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-deferred-mcp-'));
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], mcpSources: sources, authorize: access => {
      if (!allowWest && access.action === 'read' && access.sources?.some(source => source.startsWith('tool-definition:west_'))) return false;
      return true;
    }, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const before = session.view().implementation?.availableHash;
  const view = session.configuration();
  session.configure({ conversations: { main: { tools: ['east_lookup', 'west_lookup'] } } }, { branchId: view.branchId });
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  assert.equal(namesOf(protocol.requests[0]).includes('east_lookup'), false);
  assert.equal(namesOf(protocol.requests[0]).includes('search_tools'), true);
  const frozen = records(session, 'request:').find(record => Array.isArray(record.discoverableTools));
  assert.deepEqual(frozen?.discoverableTools, ['east_lookup', 'west_lookup']);
  const page = directory(session);
  assert.deepEqual(page.matches, [{ name: 'east_lookup', description }]);
  const receipt = protocol.requests[1]?.payload.messages.find(message => message.role === 'tool')?.content;
  assert.equal(receipt, JSON.stringify({ status: 'matches', matches: [{ name: 'east_lookup', description }] }));
  for (const memory of servers.values()) assert.deepEqual(memory.calls, []);
  const saved = JSON.stringify({ status: 'matches', matches: [{ name: 'east_lookup', description }] });
  const east = servers.get(['python', '-m', 'east_'].join('\0'));
  assert.ok(east !== undefined);
  east.tools.lookup = { description: 'Changed after the receipt.', schema: structuredClone(SCHEMA) };
  allowWest = true;
  const eastSource = sources[0];
  assert.ok(eastSource !== undefined);
  await server.refreshMcpTools(eastSource);
  assert.equal(session.view().implementation?.availableHash, before);
  const reread = session.readToolValue({ requestId: 'r1', conversationId: 'main', callRef: String(searchRecord(session).callRef), field: 'evidence' });
  assert.equal(reread.text, saved);
  assert.equal(protocol.requests[1]?.payload.messages.find(message => message.role === 'tool')?.content, saved);
});

test('revoking a delivered directory source refuses the saved receipt without rewriting it', async t => {
  let reads = 0;
  const protocol = new ScriptedProtocol([callStep('search_tools', { query: 'orders' }), textStep('done')]);
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.',
    tools: ['clock', 'orders_lookup'], deferredTools: ['orders_lookup'],
  });
  const orders = tool('orders_lookup', 'orders lookup', ['orders-catalog']);
  const session = serverFor(t, channel, protocol, [tool('clock', 'Read the clock.'), orders], access => {
    if (access.action === 'read' && access.sources?.includes('tool-definition:orders_lookup')) {
      reads += 1;
      if (reads > 2) return false;
    }
    return true;
  }).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'failed', code: 'forbidden' });
  assert.equal(protocol.requests.length, 1);
  const saved = searchRecord(session);
  assert.equal(saved.status, 'succeeded');
  assert.deepEqual(directory(session).matches, [{ name: 'orders_lookup', description: 'orders lookup' }]);
  const sources = saved.sources;
  assert.ok(Array.isArray(sources));
  assert.deepEqual(sources, ['tool-definition:orders_lookup', 'orders-catalog']);
  assert.throws(() => session.messages(), (error: unknown) => error instanceof ServiceError && error.code === 'forbidden');
  assert.throws(() => session.readToolValue({ requestId: 'r1', conversationId: 'main', callRef: String(saved.callRef), field: 'evidence' }), (error: unknown) => error instanceof ServiceError && error.code === 'forbidden');
  assert.deepEqual(directory(session).matches, [{ name: 'orders_lookup', description: 'orders lookup' }]);
  assert.deepEqual(await (await session.submit('r2', 'again')).wait(), { status: 'failed', code: 'forbidden' });
  assert.equal(protocol.requests.length, 1);
  assert.deepEqual(directory(session).matches, [{ name: 'orders_lookup', description: 'orders lookup' }]);
});
