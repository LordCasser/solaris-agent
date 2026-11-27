/** Candidate replacement, frozen admission, original-name dispatch, and cold recovery.

    The scenarios are the last two added requirements of discover-deferred-tools.
    Search receipts stay the directory JSON; admission is what the next ordinary
    answer of that same turn actually sends. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { copyFileSync, cpSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import type { Transport } from '@modelcontextprotocol/sdk/shared/transport.js';
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';

import {
  createAgentServer, defineInteractiveChannel, defineLoopChannel, defineMcpTools, defineTool, defineWorkflowChannel, ModelError, ServiceError,
} from '../src/index.js';
import type { McpSubmitterAttestation, WorkflowContext } from '../src/index.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import { committedDiscovery } from '../src/core/tool/discovery.js';
import { mcpRuntime } from '../src/core/tool/mcp.js';
import type { McpDeclaredSource } from '../src/core/tool/mcp.js';
import type { Channel } from '../src/definitions/channel.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const SCHEMA = { type: 'object', properties: {} };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const TIGHT: Provider = {
  ...PROVIDER,
  models: [{ id: 'text', contextTokens: 3000, maxOutputTokens: 256 }],
};

type Step = { text?: string; toolCalls?: ModelToolCall[]; error?: ModelError };

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function tool(name: string, description: string, execute: () => unknown = () => 'ok', parameters: Record<string, unknown> = SCHEMA): ToolDefinition {
  return defineTool({ name, description, parameters, execute });
}

function call(id: string, name: string, args: unknown): ModelToolCall {
  return { id, name, arguments: JSON.stringify(args) };
}

class Script implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  constructor(private readonly steps: Step[]) {}
  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.requests.push(structuredClone(request));
    const step = this.steps.shift() ?? { text: 'done' };
    if (step.error !== undefined) throw step.error;
    const toolCalls = step.toolCalls;
    yield { type: 'result', text: step.text ?? '', stop: toolCalls === undefined ? 'stop' : 'tools', ...(toolCalls === undefined ? {} : { toolCalls }) };
  }
}

/** Hold the first answer until a same-turn steer is queued, then continue. */
function heldScript(t: TestContext, steps: Step[]): ProviderProtocol & { requests: ModelRequest[]; started: Promise<void>; release: () => void } {
  const started = Promise.withResolvers<void>();
  const gate = Promise.withResolvers<void>();
  t.after(() => gate.resolve());
  const script = new Script(steps);
  const protocol = {
    requests: script.requests,
    started: started.promise,
    release: () => gate.resolve(),
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      if (script.requests.length === 0) {
        started.resolve();
        await gate.promise;
      }
      yield* script.stream(request);
    },
  };
  return protocol;
}

function namesOf(request: ModelRequest | undefined): string[] {
  return (request?.payload.tools ?? []).map(spec => spec.name);
}

function schemaOf(request: ModelRequest | undefined, name: string): unknown {
  return request?.payload.tools?.find(spec => spec.name === name)?.parameters;
}

function noteOf(request: ModelRequest | undefined): string | undefined {
  return request?.payload.messages.find(message => message.role === 'system' && message.content.startsWith('Deferred tools:'))?.content;
}

function records(session: Session, prefix: string): Record<string, unknown>[] {
  const found: Record<string, unknown>[] = [];
  for (const [id, value] of session.journal.records) {
    if (id.startsWith(prefix) && isRecord(value)) found.push(value);
  }
  return found;
}

function callsNamed(session: Session, name: string): Record<string, unknown>[] {
  return records(session, 'call:').filter(record => record.name === name);
}

function codeOf(record: Record<string, unknown> | undefined): string | undefined {
  const error = record?.error;
  return isRecord(error) && typeof error.code === 'string' ? error.code : undefined;
}

function serverFor(t: TestContext, channel: Channel, protocol: ProviderProtocol, tools: readonly ToolDefinition[], authorize: Authorize = () => true, provider: Provider = PROVIDER): AgentServer {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-admission-'));
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [provider], registeredTools: tools,
    authorize, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return server;
}

function chat(deferred: readonly string[], tools: readonly string[], extra: Record<string, unknown> = {}) {
  return defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools, deferredTools: deferred, ...extra,
  });
}

function frozenVolume(source: Session): string {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-admission-cold-'));
  const target = join(dir, basename(dirname(source.journal.path)), basename(source.journal.path));
  mkdirSync(dirname(target), { recursive: true });
  copyFileSync(source.journal.path, target);
  const artifacts = source.journal.path.replace(/\.jsonl$/, '.artifacts');
  if (existsSync(artifacts)) cpSync(artifacts, target.replace(/\.jsonl$/, '.artifacts'), { recursive: true });
  return dir;
}

test('same-batch searches, a guessed name, and steer admit only the later hit', async t => {
  const executed: string[] = [];
  const alpha = tool('alpha', 'alpha orders', () => { executed.push('alpha'); });
  const beta = tool('beta', 'beta orders', () => { executed.push('beta'); });
  const clock = tool('clock', 'Read the clock.', () => { executed.push('clock'); });
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  const steps: Step[] = [
    { toolCalls: [call('s1', 'search_tools', { query: 'alpha' }), call('guess', 'alpha', {}), call('s2', 'search_tools', { query: 'beta' })] },
    { text: 'done' },
  ];
  const requests: ModelRequest[] = [];
  const protocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      requests.push(structuredClone(request));
      if (requests.length === 1) {
        started.resolve();
        await release.promise;
      }
      const step = steps.shift() ?? { text: 'done' };
      const toolCalls = step.toolCalls;
      yield { type: 'result', text: step.text ?? '', stop: toolCalls === undefined ? 'stop' : 'tools', ...(toolCalls === undefined ? {} : { toolCalls }) };
    },
  };
  const session = serverFor(t, chat(['alpha', 'beta'], ['clock', 'alpha', 'beta']), protocol, [clock, alpha, beta])
    .createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const original = await session.submit('r1', 'go');
  await started.promise;
  const steer = await session.submit('r2', 'direction', { mode: 'steer' });
  release.resolve();
  assert.equal((await original.wait()).status, 'completed');
  assert.equal((await steer.wait()).status, 'completed');
  assert.deepEqual(executed, []);
  assert.equal(namesOf(requests[0]).includes('alpha'), false);
  assert.equal(namesOf(requests[0]).includes('beta'), false);
  assert.equal(namesOf(requests[0]).includes('clock'), true);
  assert.equal(namesOf(requests[0]).includes('search_tools'), true);
  assert.equal(namesOf(requests[1]).includes('clock'), true);
  assert.equal(namesOf(requests[1]).includes('search_tools'), true);
  assert.equal(namesOf(requests[1]).includes('alpha'), false);
  assert.deepEqual(schemaOf(requests[1], 'beta'), SCHEMA);
  assert.match(noteOf(requests[1]) ?? '', /admitted beta/);
  assert.ok(requests[1].payload.messages.some(message => message.content === 'direction'));
  const guessed = callsNamed(session, 'alpha');
  assert.equal(guessed.length, 1);
  assert.equal(guessed[0]?.status, 'not-executed');
  assert.equal(codeOf(guessed[0]), 'tool-not-allowed');
  assert.deepEqual(callsNamed(session, 'search_tools').map(record => record.status), ['succeeded', 'succeeded']);
});

test('a steer that misses the open turn starts the next turn with no candidates', async t => {
  const protocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'alpha' })] },
    { text: 'first' },
    { text: 'second' },
  ]);
  const session = serverFor(t, chat(['alpha'], ['clock', 'alpha']), protocol, [tool('clock', 'Read the clock.'), tool('alpha', 'alpha orders')])
    .createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  assert.equal(namesOf(protocol.requests[1]).includes('alpha'), true);
  await session.whenIdle();
  assert.equal((await (await session.submit('r2', 'later', { mode: 'steer' })).wait()).status, 'completed');
  assert.equal(namesOf(protocol.requests[2]).includes('alpha'), false);
  assert.equal(namesOf(protocol.requests[2]).includes('search_tools'), true);
  assert.equal(noteOf(protocol.requests[2]), undefined);
});

test('a second empty search clears the candidate and a new investigation does not inherit it', async t => {
  const executed: string[] = [];
  const alpha = tool('alpha', 'alpha orders', () => { executed.push('alpha'); return 'found'; });
  const protocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'alpha' })] },
    { toolCalls: [call('use', 'alpha', {}), call('s2', 'search_tools', { query: 'zzzz-absent' })] },
    { text: 'done' },
  ]);
  const session = serverFor(t, chat(['alpha'], ['clock', 'alpha']), protocol, [tool('clock', 'Read the clock.'), alpha])
    .createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  assert.deepEqual(executed, ['alpha']);
  assert.equal(namesOf(protocol.requests[1]).includes('alpha'), true);
  assert.equal(namesOf(protocol.requests[2]).includes('alpha'), false);
  assert.match(noteOf(protocol.requests[2]) ?? '', /admitted none/);
  const used = callsNamed(session, 'alpha')[0];
  assert.equal(used?.status, 'succeeded');

  const flowProtocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'alpha' })] },
    { toolCalls: [call('end-a', 'end', { answer: 'one' })] },
    { toolCalls: [call('end-b', 'end', { answer: 'two' })] },
  ]);
  const flow = defineWorkflowChannel({
    name: 'flow', version: '1', initial: () => ({}),
    advance: async (_progress: unknown, context: WorkflowContext) => {
      await context.investigate('first', 'main', 'one');
      context.finish(await context.investigate('second', 'main', 'two'));
    },
    execute: { configurations: { main: { model: 'prov/text', instructions: 'Investigate.', end: END, tools: ['alpha'], deferredTools: ['alpha'] } } },
  });
  const flowSession = serverFor(t, flow, flowProtocol, [alpha]).createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await flowSession.submit('w1', '{}')).wait(), { status: 'completed', output: { answer: 'two' } });
  assert.equal(namesOf(flowProtocol.requests[1]).includes('alpha'), true);
  assert.equal(namesOf(flowProtocol.requests[2]).includes('alpha'), false);
  assert.equal(namesOf(flowProtocol.requests[2]).includes('search_tools'), true);
});

test('an invalid search does not replace a committed candidate', async t => {
  const protocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'alpha' })] },
    { toolCalls: [call('s2', 'search_tools', { query: ' ' })] },
    { text: 'still' },
  ]);
  const session = serverFor(t, chat(['alpha'], ['alpha']), protocol, [tool('alpha', 'alpha orders')])
    .createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  assert.equal(namesOf(protocol.requests[1]).includes('alpha'), true);
  assert.equal(namesOf(protocol.requests[2]).includes('alpha'), true);
  const second = callsNamed(session, 'search_tools')[1];
  assert.equal(second?.status, 'failed');
  assert.equal(codeOf(second), 'invalid-arguments');
  assert.equal(second?.discovery, undefined);
});

test('an oversized schema is skipped and a sole oversized hit leaves an explicit empty set', async t => {
  const fat = { type: 'object', properties: { blob: { type: 'string', description: 'x'.repeat(20_000) } } };
  const alpha = tool('alpha', 'alpha orders', () => 'no', fat);
  const beta = tool('beta', 'beta orders');
  const both = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'orders' })] },
    { toolCalls: [call('use', 'beta', {})] },
    { text: 'done' },
  ]);
  const session = serverFor(t, chat(['alpha', 'beta'], ['clock', 'alpha', 'beta']), both, [tool('clock', 'Read the clock.'), alpha, beta], () => true, TIGHT)
    .createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  assert.equal(namesOf(both.requests[1]).includes('alpha'), false);
  assert.deepEqual(schemaOf(both.requests[1], 'beta'), SCHEMA);
  assert.equal(namesOf(both.requests[1]).includes('clock'), true);
  const partial = noteOf(both.requests[1]) ?? '';
  assert.match(partial, /admitted beta/);
  assert.match(partial, /budget omitted alpha/);
  assert.equal(callsNamed(session, 'beta')[0]?.status, 'succeeded');

  const only = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'alpha' })] },
    { text: 'baseline' },
  ]);
  const alone = serverFor(t, chat(['alpha'], ['clock', 'alpha']), only, [tool('clock', 'Read the clock.'), alpha], () => true, TIGHT)
    .createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await alone.submit('r1', 'go')).wait()).status, 'completed');
  assert.equal(namesOf(only.requests[1]).includes('alpha'), false);
  assert.equal(namesOf(only.requests[1]).includes('clock'), true);
  assert.match(noteOf(only.requests[1]) ?? '', /admitted none/);
  assert.match(noteOf(only.requests[1]) ?? '', /budget omitted alpha/);
  assert.equal(only.requests[1].payload.tools?.some(spec => JSON.stringify(spec.parameters).includes('x'.repeat(100))), false);
});

test('definition drift drops the changed tool, and the frozen request keeps the original handler', async t => {
  const seen: string[] = [];
  const alpha = tool('alpha', 'alpha orders', () => 'alpha');
  const beta = tool('beta', 'beta orders', () => { seen.push('original'); return 'beta'; });
  const clock = tool('clock', 'Read the clock.');
  let session: Session | undefined;
  const protocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'orders' }), call('touch', 'touch', {})] },
    { toolCalls: [call('use', 'beta', {})] },
    { text: 'done' },
  ]);
  const touch = tool('touch', 'Mark the drift.', () => {
    const registered = session?.tools.get('alpha');
    if (registered === undefined) throw new Error('registered alpha missing');
    registered.description = 'alpha changed after the search';
    return 'marked';
  });
  const channel = chat(['alpha', 'beta'], ['clock', 'touch', 'alpha', 'beta']);
  const hosted = serverFor(t, channel, {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      if (protocol.requests.length === 1 && session !== undefined) {
        const replacement = tool('beta', 'beta orders', () => { seen.push('replacement'); return 'other'; });
        const registry = new Map(session.tools);
        registry.set('beta', replacement);
        session.adoptRegistration(registry, session.configurations, session.availableHash, undefined);
      }
      yield* protocol.stream(request);
    },
  }, [clock, touch, alpha, beta]);
  session = hosted.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  assert.equal(namesOf(protocol.requests[1]).includes('alpha'), false);
  assert.deepEqual(schemaOf(protocol.requests[1], 'beta'), SCHEMA);
  assert.match(noteOf(protocol.requests[1]) ?? '', /definition changed, search again for alpha/);
  assert.match(noteOf(protocol.requests[1]) ?? '', /admitted beta/);
  assert.deepEqual(seen, ['original']);
});

test('a changed background policy is definition drift: the old search does not admit under the new policy', async t => {
  // 搜索提交后 alpha 的后台策略改变:下一次 answer 不把那次搜索的授权静默用于新策略,
  // 按 definition changed 退出;beta 的策略未变,仍被准入。
  const alpha: ToolDefinition = { ...tool('alpha', 'alpha orders', () => 'alpha'), background: { maxLifetimeMs: 30_000 } };
  const beta: ToolDefinition = { ...tool('beta', 'beta orders', () => 'beta'), background: { allowDetach: true } };
  const clock = tool('clock', 'Read the clock.');
  let session: Session | undefined;
  const protocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'orders' }), call('touch', 'touch', {})] },
    { toolCalls: [call('use', 'beta', {})] },
    { text: 'done' },
  ]);
  const touch = tool('touch', 'Mark the drift.', () => {
    const registered = session?.tools.get('alpha');
    if (registered === undefined) throw new Error('registered alpha missing');
    registered.background = { maxLifetimeMs: 60_000 };
    return 'marked';
  });
  session = serverFor(t, chat(['alpha', 'beta'], ['clock', 'touch', 'alpha', 'beta']), protocol, [clock, touch, alpha, beta])
    .createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  assert.equal(namesOf(protocol.requests[1]).includes('alpha'), false);
  assert.equal(namesOf(protocol.requests[1]).includes('beta'), true);
  assert.match(noteOf(protocol.requests[1]) ?? '', /definition changed, search again for alpha/);
  assert.match(noteOf(protocol.requests[1]) ?? '', /admitted beta/);
});

test('a summary replacement keeps the admitted tool and does not restore the drifted one', async t => {
  let session: Session | undefined;
  const short = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
  const protocol = heldScript(t, [
    { toolCalls: [call('s1', 'search_tools', { query: 'orders' }), call('touch', 'touch', {})] },
    { error: new ModelError('context-overflow') },
    { text: short },
    { text: 'done' },
  ]);
  const touch = tool('touch', 'Mark the drift.', () => {
    const registered = session?.tools.get('alpha');
    if (registered === undefined) throw new Error('registered alpha missing');
    registered.description = 'changed before the next answer';
    return 'marked';
  });
  session = serverFor(t, chat(['alpha', 'beta'], ['clock', 'touch', 'alpha', 'beta']), protocol, [tool('clock', 'Read the clock.'), touch, tool('alpha', 'alpha orders'), tool('beta', 'beta orders')])
    .createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const original = await session.submit('r1', 'go');
  await protocol.started;
  const steer = await session.submit('r2', 'x'.repeat(8_000), { mode: 'steer' });
  protocol.release();
  const kept = await original.wait();
  assert.equal(kept.status, 'completed', JSON.stringify({ kept, steps: protocol.requests.length, notes: protocol.requests.map(noteOf) }));
  assert.equal((await steer.wait()).status, 'completed');
  const carrying = protocol.requests.filter(request => (noteOf(request) ?? '').includes('definition changed'));
  assert.ok(carrying.length >= 2);
  for (const request of carrying) {
    assert.equal(namesOf(request).includes('alpha'), false);
    assert.deepEqual(schemaOf(request, 'beta'), SCHEMA);
    assert.equal(namesOf(request).includes('clock'), true);
    assert.match(noteOf(request) ?? '', /admitted beta/);
  }
  const summaries = protocol.requests.filter(request => request.payload.messages.some(message => message.content.includes('<summary_task>')));
  assert.equal(summaries.length, 1);
  assert.equal(summaries[0]?.payload.tools, undefined);
  assert.equal(callsNamed(session, 'search_tools').length, 1);
});

test('a summary that no longer fits is rejected and does not start a second summary', async t => {
  let session: Session | undefined;
  const huge = HEADINGS.map(heading => `${heading}\n${'x'.repeat(4_000)}`).join('\n');
  const protocol = heldScript(t, [
    { toolCalls: [call('s1', 'search_tools', { query: 'orders' }), call('touch', 'touch', {})] },
    { error: new ModelError('context-overflow') },
    { text: huge },
    { text: 'second summary must not run' },
  ]);
  const touch = tool('touch', 'Mark the drift.', () => {
    const registered = session?.tools.get('alpha');
    if (registered === undefined) throw new Error('registered alpha missing');
    registered.description = 'changed before the next answer';
    return 'marked';
  });
  session = serverFor(t, chat(['alpha', 'beta'], ['clock', 'touch', 'alpha', 'beta']), protocol, [tool('clock', 'Read the clock.'), touch, tool('alpha', 'alpha orders'), tool('beta', 'beta orders')])
    .createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const original = await session.submit('r1', 'go');
  await protocol.started;
  await session.submit('r2', 'x'.repeat(8_000), { mode: 'steer' });
  protocol.release();
  assert.deepEqual(await original.wait(), { status: 'failed', code: 'context-budget', retryable: false });
  assert.equal(namesOf(protocol.requests[1]).includes('beta'), true);
  assert.equal(namesOf(protocol.requests[1]).includes('alpha'), false);
  assert.match(noteOf(protocol.requests[1]) ?? '', /definition changed, search again for alpha/);
  const summaries = protocol.requests.filter(request => request.payload.messages.some(message => message.content.includes('<summary_task>')));
  assert.equal(summaries.length, 1);
  assert.equal(summaries[0]?.payload.tools, undefined);
  assert.equal(records(session, 'request:').filter(record => typeof record.replaces === 'string').length, 0);
  assert.equal(callsNamed(session, 'search_tools').length, 1);
  assert.equal(protocol.requests.some(request => request.payload.messages.some(message => message.content === 'second summary must not run')), false);
});

class MemoryMcp {
  calls: string[] = [];
  private readonly tasks: Promise<void>[] = [];
  constructor(private readonly description: string) {}
  serve(transport: Transport): void {
    const server = new Server({ name: 'in-process', version: '0.0.0' }, { capabilities: { tools: {} } });
    server.setRequestHandler(ListToolsRequestSchema, () => ({
      tools: [{ name: 'lookup', description: this.description, inputSchema: structuredClone(SCHEMA) }],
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

function installMcp(t: TestContext, memory: MemoryMcp): void {
  const original = mcpRuntime.stdioTransport;
  mcpRuntime.stdioTransport = async (_source: McpDeclaredSource) => {
    const [client, remote] = InMemoryTransport.createLinkedPair();
    memory.serve(remote);
    return client;
  };
  t.after(() => { mcpRuntime.stdioTransport = original; });
}

test('execute denial, cancellation, and a steer-split submitter do not call the remote tool', async t => {
  const description = 'Look up a remote order.';
  const memory = new MemoryMcp(description);
  t.after(() => memory.stop());
  installMcp(t, memory);
  const source = defineMcpTools({ command: ['python', '-m', 'orders'], namePrefix: 'orders_' });
  t.after(() => source.connection?.close());
  await source.connect();
  const deniedProtocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'orders_lookup' })] },
    { toolCalls: [call('use', 'orders_lookup', {})] },
    { text: 'done' },
  ]);
  const deniedDir = mkdtempSync(join(tmpdir(), 'solaris-admission-deny-'));
  const deniedServer = createAgentServer({
    dataDir: deniedDir, channels: [chat(['orders_lookup'], ['clock', 'orders_lookup'])], providers: [PROVIDER],
    registeredTools: [tool('clock', 'Read the clock.')], mcpSources: [source],
    authorize: access => !(access.action === 'execute' && isRecord(access.tool) && access.tool.name === 'orders_lookup'),
    resolveCredential: () => 'secret', protocol: deniedProtocol,
  }) as AgentServer;
  t.after(async () => { await deniedServer.close(); rmSync(deniedDir, { recursive: true, force: true }); });
  const denied = deniedServer.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await denied.submit('r1', 'go')).wait()).status, 'completed');
  assert.deepEqual(memory.calls, []);
  const deniedCall = callsNamed(denied, 'orders_lookup')[0];
  assert.equal(deniedCall?.status, 'not-executed');
  assert.equal(codeOf(deniedCall), 'forbidden');

  const entered = Promise.withResolvers<void>();
  const releasePause = Promise.withResolvers<void>();
  t.after(() => releasePause.resolve());
  const pause = tool('pause', 'Wait.', () => { entered.resolve(); return releasePause.promise.then(() => 'late'); });
  const cancelProtocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'orders_lookup' })] },
    { toolCalls: [call('hold', 'pause', {}), call('use', 'orders_lookup', {})] },
  ]);
  const cancelDir = mkdtempSync(join(tmpdir(), 'solaris-admission-cancel-'));
  const cancelServer = createAgentServer({
    dataDir: cancelDir, channels: [chat(['orders_lookup'], ['pause', 'orders_lookup'])], providers: [PROVIDER],
    registeredTools: [pause], mcpSources: [source], authorize: () => true, resolveCredential: () => 'secret', protocol: cancelProtocol,
  }) as AgentServer;
  t.after(async () => { await cancelServer.close(); rmSync(cancelDir, { recursive: true, force: true }); });
  const cancelling = cancelServer.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const pending = cancelling.submit('c1', 'go');
  await entered.promise;
  await cancelling.cancel();
  releasePause.resolve();
  assert.equal((await (await pending).wait()).status, 'cancelled');
  assert.deepEqual(memory.calls, []);
  const cancelled = callsNamed(cancelling, 'orders_lookup')[0];
  assert.equal(cancelled?.status, 'not-executed');
  assert.equal(codeOf(cancelled), 'cancelled');

  let signed = 0;
  const attested = defineMcpTools({
    command: ['python', '-m', 'attested'], namePrefix: 'orders_',
    submitterAttestations: { lookup: { audience: 'svc.example', sign: () => { signed += 1; return 'proof'; }, projectResult: text => text } satisfies McpSubmitterAttestation },
  });
  t.after(() => attested.connection?.close());
  await attested.connect();
  const steerStarted = Promise.withResolvers<void>();
  const steerRelease = Promise.withResolvers<void>();
  t.after(() => steerRelease.resolve());
  const steerProtocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'orders_lookup' })] },
    { toolCalls: [call('use', 'orders_lookup', {})] },
    { text: 'done' },
  ]);
  const requests: ModelRequest[] = [];
  const steerDir = mkdtempSync(join(tmpdir(), 'solaris-admission-submitter-'));
  const steerServer = createAgentServer({
    dataDir: steerDir, channels: [chat(['orders_lookup'], ['orders_lookup'])], providers: [PROVIDER],
    mcpSources: [attested], authorize: () => true, resolveCredential: () => 'secret',
    protocol: {
      async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
        requests.push(request);
        if (requests.length === 1) { steerStarted.resolve(); await steerRelease.promise; }
        yield* steerProtocol.stream(request);
      },
    },
  }) as AgentServer;
  t.after(async () => { await steerServer.close(); rmSync(steerDir, { recursive: true, force: true }); });
  const steered = steerServer.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const first = await steered.submit('s1', 'go', { submitter: { namespace: 'person', id: 'ada' } });
  await steerStarted.promise;
  await steered.submit('s2', 'direction', { mode: 'steer' });
  steerRelease.resolve();
  assert.equal((await first.wait()).status, 'completed');
  assert.equal(signed, 0);
  assert.deepEqual(memory.calls, []);
  const protectedCall = callsNamed(steered, 'orders_lookup')[0];
  assert.equal(protectedCall?.status, 'failed');
  assert.equal(codeOf(protectedCall), 'submitter-required');
});

test('an over-quota batch writes nothing executable, and the last sample does not dispatch the hit', async t => {
  const executed: string[] = [];
  const tools = [tool('clock', 'Read the clock.', () => { executed.push('clock'); }), tool('alpha', 'alpha orders', () => { executed.push('alpha'); })];
  const mixed = new Script([{ toolCalls: [call('s1', 'search_tools', { query: 'alpha' }), call('use', 'clock', {})] }]);
  const mixedSession = serverFor(t, quotaFlow(), mixed, tools).createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  mixedSession.configure({ limits: { maxToolCalls: 1 } }, { branchId: mixedSession.configuration().branchId });
  assert.deepEqual(await (await mixedSession.submit('r1', '{}')).wait(), { status: 'failed', code: 'tool-call-limit' });
  assert.deepEqual(executed, []);
  assert.equal(mixed.requests.length, 1);
  const saved = records(mixedSession, 'call:');
  assert.equal(saved.length, 2);
  assert.ok(saved.every(record => record.status === 'not-executed' && codeOf(record) === 'tool-call-limit'));

  const last = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'alpha' })] },
    { text: 'should-not-run' },
  ]);
  const lastSession = serverFor(t, quotaFlow(), last, tools).createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  lastSession.configure({ limits: { maxModelCalls: 1 } }, { branchId: lastSession.configuration().branchId });
  assert.deepEqual(await (await lastSession.submit('r2', '{}')).wait(), { status: 'failed', code: 'model-call-limit' });
  assert.equal(last.requests.length, 1);
  assert.equal(callsNamed(lastSession, 'search_tools')[0]?.status, 'succeeded');
  assert.deepEqual(executed, []);
});

function quotaFlow(): Channel {
  return defineWorkflowChannel({
    name: 'flow', version: '1', initial: () => ({}),
    advance: async (_progress: unknown, context: WorkflowContext) => {
      context.finish(await context.investigate('lookup', 'main', 'material'));
    },
    limits: { maxModelCalls: 8, maxToolCalls: 8 },
    configuration: { limits: { maxModelCalls: { min: 1, max: 8 }, maxToolCalls: { min: 1, max: 8 } } },
    execute: { configurations: { main: {
      model: 'prov/text', instructions: 'Investigate.', end: END, tools: ['clock', 'alpha'], deferredTools: ['alpha'],
    } } },
  });
}

test('a child, a loop round, a follow-up, and a rewound input do not inherit candidates', async t => {
  const alpha = tool('alpha', 'alpha orders');
  const childRequests: ModelRequest[] = [];
  let parentStep = 0;
  const protocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      childRequests.push(structuredClone(request));
      if ((request.payload.messages[0]?.content ?? '').includes('Help the child.')) {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [call('end', 'end', { answer: 'child' })] };
        return;
      }
      const step = parentStep++;
      yield step === 0
        ? { type: 'result', text: '', stop: 'tools', toolCalls: [call('s1', 'search_tools', { query: 'alpha' })] }
        : step === 1
          ? { type: 'result', text: '', stop: 'tools', toolCalls: [call('create', 'conversation_create', { key: 'c', target: 'helper', material: 'm' })] }
          : { type: 'result', text: 'done', stop: 'stop' };
    },
  };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.',
    tools: ['alpha'], deferredTools: ['alpha'],
    delegation: { maxGeneration: 1, maxChildren: 1, targets: {
      helper: { model: 'prov/text', instructions: 'Help the child.', end: END, tools: ['alpha'], deferredTools: ['alpha'] },
    } },
  });
  const session = serverFor(t, channel, protocol, [alpha]).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  const child = childRequests.find(request => (request.payload.messages[0]?.content ?? '').includes('Help the child.'));
  assert.ok(child !== undefined);
  assert.equal(namesOf(child).includes('alpha'), false);
  assert.equal(namesOf(child).includes('search_tools'), true);
  const parentAdmitted = childRequests.filter(request => !(request.payload.messages[0]?.content ?? '').includes('Help the child.'))[1];
  assert.equal(namesOf(parentAdmitted).includes('alpha'), true);

  const loopProtocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'alpha' })] },
    { toolCalls: [call('end-a', 'end', { answer: 'one' })] },
    { toolCalls: [call('end-b', 'end', { answer: 'two' })] },
  ]);
  const loop = defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 3_600_000, initial: () => ({}),
    advance: async (_progress: unknown, context: WorkflowContext) => {
      await context.investigate('first', 'main', 'one');
      context.finish(await context.investigate('second', 'main', 'two'));
    },
    execute: { configurations: { main: { model: 'prov/text', instructions: 'Investigate.', end: END, tools: ['alpha'], deferredTools: ['alpha'] } } },
  });
  const loopSession = serverFor(t, loop, loopProtocol, [alpha]).createSession({ channel: 'tick', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await loopSession.submit('loop', '{}')).wait(), { status: 'completed', output: { answer: 'two' } });
  assert.equal(namesOf(loopProtocol.requests[2]).includes('alpha'), false);

  const again = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'alpha' })] },
    { text: 'first' },
    { text: 'follow' },
  ]);
  const followed = serverFor(t, chat(['alpha'], ['alpha']), again, [alpha]).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await followed.submit('a', 'go')).wait()).status, 'completed');
  assert.equal(namesOf(again.requests[1]).includes('alpha'), true);
  assert.equal((await (await followed.submit('b', 'next')).wait()).status, 'completed');
  assert.equal(namesOf(again.requests[2]).includes('alpha'), false);

  const rewindProtocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'alpha' })] },
    { text: 'kept' },
    { text: 'fork' },
  ]);
  const rewindSession = serverFor(t, chat(['alpha'], ['alpha']), rewindProtocol, [alpha]).createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await rewindSession.submit('w', 'go')).wait()).status, 'completed');
  await rewindSession.whenIdle();
  const points = rewindSession.safePoints();
  const point = points.items.find(item => item.kind === 'interactive-turn');
  assert.ok(point !== undefined && points.branch !== null);
  const fork = rewindSession.rewind({ operationId: 'fork-admission', pointId: point.pointId, expectedHead: points.branch });
  assert.equal((await (await rewindSession.submit('fork', 'fresh', { branchId: fork.branch.branchId })).wait()).status, 'completed');
  assert.equal(namesOf(rewindProtocol.requests.at(-1)).includes('alpha'), false);
  assert.equal(noteOf(rewindProtocol.requests.at(-1)), undefined);
});

test('a historical business search_tools receipt cannot become a discovery candidate', async t => {
  const businessTools = [{ name: 'search_tools', description: 'Business lookup.', parameters: SCHEMA }];
  const recordsMap = new Map<string, unknown>([
    ['request:old', { tools: businessTools, owner: { turnId: 'turn-old', submissionId: 'input-old' } }],
    ['call:old', {
      callRef: 'old', name: 'search_tools', status: 'succeeded', turnId: 'turn-old', requestId: 'input-old',
      discovery: { requestRef: 'old', candidates: [{ name: 'alpha', fingerprint: 'a'.repeat(64) }] },
    }],
  ]);
  const history = [{ index: 1, role: 'tool', callRef: 'old', isError: false }];
  assert.deepEqual(committedDiscovery(recordsMap, history, { turnId: 'turn-old', requestId: 'input-old' }), { searched: false, candidates: [] });

  const protocol = new Script([{ text: 'done' }, { text: 'next' }]);
  const session = serverFor(t, chat(['alpha'], ['alpha']), protocol, [tool('alpha', 'alpha orders')])
    .createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  const coldDir = frozenVolume(session);
  t.after(() => rmSync(coldDir, { recursive: true, force: true }));
  const lines = readFileSync(join(coldDir, 'chat', `${session.sessionId}.jsonl`), 'utf8').trimEnd().split('\n');
  const last = JSON.parse(lines.at(-1) ?? '{}') as { seq?: number };
  lines.push(JSON.stringify({
    version: 1, seq: (last.seq ?? lines.length) + 1,
    changes: [
      { id: 'request:planted-business', value: { purpose: 'answer', tools: businessTools, owner: { turnId: 'turn-planted', submissionId: 'input-planted' } } },
      { id: 'call:planted-business', value: {
        callRef: 'planted-business', name: 'search_tools', rawArguments: '{"query":"alpha"}', prepared: { query: 'alpha' },
        status: 'succeeded', turnId: 'turn-planted', requestId: 'input-planted',
        discovery: { requestRef: 'planted-business', candidates: [{ name: 'alpha', fingerprint: 'b'.repeat(64) }] },
      } },
    ],
  }));
  writeFileSync(join(coldDir, 'chat', `${session.sessionId}.jsonl`), `${lines.join('\n')}\n`);
  const reopenedProtocol = new Script([{ text: 'cold' }]);
  const reopenedServer = createAgentServer({
    dataDir: coldDir, channels: [chat(['alpha'], ['alpha'])], providers: [PROVIDER],
    registeredTools: [tool('alpha', 'alpha orders')], authorize: () => true, resolveCredential: () => 'secret', protocol: reopenedProtocol,
  }) as AgentServer;
  t.after(() => reopenedServer.close());
  const reopened = reopenedServer.createSession({ channel: 'chat', sessionId: session.sessionId, principal: PRINCIPAL });
  assert.equal(reopenedProtocol.requests.length, 0);
  reopened.messages();
  assert.equal(reopenedProtocol.requests.length, 0);
  assert.equal((await (await reopened.submit('r2', 'continue')).wait()).status, 'completed');
  assert.equal(namesOf(reopenedProtocol.requests[0]).includes('alpha'), false);
  assert.equal(namesOf(reopenedProtocol.requests[0]).includes('search_tools'), true);
  assert.equal(noteOf(reopenedProtocol.requests[0]), undefined);
});

test('cold open does not dispatch, and recovery completes a saved search without resending an unsafe call', async t => {
  const executed: string[] = [];
  const alpha = tool('alpha', 'alpha orders', () => { executed.push('alpha'); });
  let copied: string | undefined;
  const liveProtocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'alpha' })] },
    { text: 'done' },
  ]);
  const sessionId = randomUUID();
  const live = serverFor(t, chat(['alpha'], ['alpha']), liveProtocol, [alpha], access => {
    if (copied === undefined && access.action === 'read' && access.sources?.includes('tool-definition:alpha')) copied = frozenVolume(liveSession);
    return true;
  }).createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  const liveSession: Session = live;
  assert.equal((await (await live.submit('r1', 'go')).wait()).status, 'completed');
  assert.ok(copied !== undefined);
  const snapshot = copied;
  t.after(() => rmSync(snapshot, { recursive: true, force: true }));
  const deadlineCopy = frozenVolume({ journal: { path: join(snapshot, 'chat', `${sessionId}.jsonl`) } } as Session);
  t.after(() => rmSync(deadlineCopy, { recursive: true, force: true }));
  patchCalls(snapshot, value => {
    if (value.name === 'search_tools' && value.status === 'running') {
      value.evidence = { value: { status: 'matches', matches: [{ name: 'alpha', description: 'alpha orders' }] } };
    }
  });
  patchCalls(deadlineCopy, value => {
    if (value.name === 'search_tools' && value.status === 'running') {
      value.evidence = { value: { status: 'no_match', matches: [] } };
    }
    if (value.name === undefined && value.status === 'running' && value.requestId === 'r1') value.deadlineAt = '2000-01-01T00:00:00.000Z';
  });

  const coldProtocol = new Script([{ text: 'should-not-run' }]);
  const cold = openCopy(t, copied, sessionId, coldProtocol, [alpha]);
  assert.equal(coldProtocol.requests.length, 0);
  cold.messages();
  assert.equal(coldProtocol.requests.length, 0);
  cold.recover();
  assert.equal(coldProtocol.requests.length, 0);
  assert.deepEqual(executed, []);
  const recovered = callsNamed(cold, 'search_tools')[0];
  assert.equal(recovered?.status, 'succeeded');
  assert.equal(recovered?.discovery, undefined);
  const receipt = cold.messages().messages.find(message => message.role === 'tool');
  assert.equal(receipt?.content, JSON.stringify({ status: 'matches', matches: [{ name: 'alpha', description: 'alpha orders' }] }));
  assert.equal((await (await cold.submit('r2', 'next')).wait()).status, 'completed');
  assert.equal(namesOf(coldProtocol.requests[0]).includes('alpha'), false);

  const expiredProtocol = new Script([{ text: 'no' }]);
  const expired = openCopy(t, deadlineCopy, sessionId, expiredProtocol, [alpha]);
  expired.recover();
  assert.equal(expiredProtocol.requests.length, 0);
  const closed = callsNamed(expired, 'search_tools')[0];
  assert.equal(closed?.status, 'failed');
  assert.equal(codeOf(closed), 'deadline');
});

test('recovery closes a started unsafe target as result-unknown and does not resend it', async t => {
  const retried: string[] = [];
  let copied: string | undefined;
  let live: Session | undefined;
  const alpha = tool('alpha', 'alpha orders', () => {
    if (copied === undefined && live !== undefined) copied = frozenVolume(live);
    return 'ran';
  });
  const protocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'alpha' })] },
    { toolCalls: [call('use', 'alpha', {})] },
    { text: 'done' },
  ]);
  const sessionId = randomUUID();
  live = serverFor(t, chat(['alpha'], ['alpha']), protocol, [alpha])
    .createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal((await (await live.submit('r1', 'go')).wait()).status, 'completed');
  assert.ok(copied !== undefined);
  const snapshot = copied;
  t.after(() => rmSync(snapshot, { recursive: true, force: true }));
  const coldProtocol = new Script([{ text: 'must-not-run' }]);
  const cold = openCopy(t, snapshot, sessionId, coldProtocol, [tool('alpha', 'alpha orders', () => { retried.push('alpha'); return 'again'; })]);
  assert.equal(coldProtocol.requests.length, 0);
  cold.recover();
  assert.equal(coldProtocol.requests.length, 0);
  assert.deepEqual(retried, []);
  const target = callsNamed(cold, 'alpha')[0];
  assert.equal(target?.status, 'failed');
  assert.equal(codeOf(target), 'result-unknown');
});

function patchCalls(dir: string, visit: (value: Record<string, unknown>) => void): void {
  const path = join(dir, 'chat');
  const file = existsSync(path) ? join(path, readdirName(path)) : '';
  const lines = readFileSync(file, 'utf8').split('\n').filter(line => line.length > 0);
  const rewritten = lines.map(line => {
    const row = JSON.parse(line) as { changes?: { id?: string; value?: unknown }[] };
    for (const change of row.changes ?? []) {
      if (isRecord(change.value)) visit(change.value);
    }
    return JSON.stringify(row);
  });
  writeFileSync(file, `${rewritten.join('\n')}\n`);
}

function readdirName(dir: string): string {
  const name = readdirSync(dir).find(entry => entry.endsWith('.jsonl'));
  if (name === undefined) throw new Error('missing journal');
  return name;
}

function openCopy(t: TestContext, dataDir: string, sessionId: string, protocol: ProviderProtocol, tools: readonly ToolDefinition[]): Session {
  const server = createAgentServer({
    dataDir, channels: [chat(['alpha'], ['alpha'])], providers: [PROVIDER], registeredTools: tools,
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(() => server.close());
  return server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
}

test('milestone main chain: deferred MCP + local discovery, drift refresh, revoke, cold reopen, and recovery', async t => {
  const invoiceSchema = { type: 'object', properties: { invoiceId: { type: 'string' } }, required: ['invoiceId'] };
  const invoiceSchemaV2 = { type: 'object', properties: { invoiceId: { type: 'string' }, region: { type: 'string' } }, required: ['invoiceId'] };
  const orderSchema = { type: 'object', properties: { orderId: { type: 'string' } }, required: ['orderId'] };

  // Dynamic in-memory MCP server whose tool definition drifts on refresh.
  let remoteDescription = 'Fetch remote invoice status.';
  let remoteSchema: Record<string, unknown> = structuredClone(invoiceSchema);
  const remoteCalls: { name: string; args: unknown }[] = [];
  const mcpTasks: Promise<void>[] = [];
  const originalTransport = mcpRuntime.stdioTransport;
  mcpRuntime.stdioTransport = async (_source: McpDeclaredSource) => {
    const [client, remote] = InMemoryTransport.createLinkedPair();
    const mcp = new Server({ name: 'milestone-mcp', version: '0.0.0' }, { capabilities: { tools: {} } });
    mcp.setRequestHandler(ListToolsRequestSchema, () => ({
      tools: [{ name: 'invoice', description: remoteDescription, inputSchema: structuredClone(remoteSchema) }],
    }));
    mcp.setRequestHandler(CallToolRequestSchema, request => {
      remoteCalls.push({ name: request.params.name, args: request.params.arguments });
      return { content: [{ type: 'text' as const, text: 'invoice-paid' }] };
    });
    mcpTasks.push(mcp.connect(remote));
    return client;
  };
  t.after(async () => {
    mcpRuntime.stdioTransport = originalTransport;
    await Promise.allSettled(mcpTasks);
  });

  const remoteSource = defineMcpTools({ command: ['python', '-m', 'remote_inv'], namePrefix: 'remote_' });
  t.after(() => remoteSource.connection?.close());
  await remoteSource.connect();

  const localOrderCalls: unknown[] = [];
  const ordersTool = defineTool({
    name: 'orders_lookup',
    description: 'Look up local orders.',
    parameters: orderSchema,
    sources: ['orders-catalog'],
    execute: args => { localOrderCalls.push(args); return { status: 'shipped' }; },
  });
  const clockTool = tool('clock', 'Read the clock.', () => '12:00');
  let hostedServer: AgentServer | undefined;
  const syncTool = tool('sync_catalog', 'Refresh remote catalog.', async () => {
    remoteDescription = 'Fetch remote invoice status (v2).';
    remoteSchema = structuredClone(invoiceSchemaV2);
    await hostedServer!.refreshMcpTools(remoteSource);
    return 'refreshed';
  });

  const channel = chat(
    ['orders_lookup', 'remote_invoice'],
    ['clock', 'sync_catalog', 'orders_lookup', 'remote_invoice'],
  );
  const protocol = new Script([
    { toolCalls: [call('s1', 'search_tools', { query: 'invoice' }), call('g1', 'orders_lookup', { orderId: 'guess-1' })] },
    { toolCalls: [call('u1', 'remote_invoice', { invoiceId: 'inv-42' }), call('g2', 'orders_lookup', { orderId: 'guess-2' }), call('rf', 'sync_catalog', {})] },
    { toolCalls: [call('s2', 'search_tools', { query: 'orders' })] },
    { toolCalls: [call('u2', 'orders_lookup', { orderId: 'ord-99' })] },
    { text: 'milestone-done' },
  ]);

  let revokeOrdersDir = false;
  let midSearchSnapshot: string | undefined;
  let liveSession: Session | undefined;
  const liveDir = mkdtempSync(join(tmpdir(), 'solaris-deferred-milestone-'));
  hostedServer = createAgentServer({
    dataDir: liveDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [clockTool, syncTool, ordersTool],
    mcpSources: [remoteSource],
    authorize: access => {
      if (revokeOrdersDir && access.action === 'read' && (
        access.sources?.includes('tool-definition:orders_lookup') || access.sources?.includes('orders-catalog')
      )) return false;
      if (midSearchSnapshot === undefined && liveSession !== undefined
        && access.action === 'read' && access.sources?.includes('tool-definition:orders_lookup')) {
        midSearchSnapshot = frozenVolume(liveSession);
      }
      return true;
    },
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  t.after(async () => { await hostedServer!.close(); rmSync(liveDir, { recursive: true, force: true }); });

  const sessionId = randomUUID();
  liveSession = hostedServer.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  const outcome = await (await liveSession.submit('r1', 'go')).wait();
  assert.deepEqual(outcome, { status: 'completed', output: 'milestone-done' });

  // 1) First answer sees only direct tools + search_tools + read_artifact (no deferred schemas).
  assert.equal(namesOf(protocol.requests[0]).includes('clock'), true);
  assert.equal(namesOf(protocol.requests[0]).includes('search_tools'), true);
  assert.equal(namesOf(protocol.requests[0]).includes('remote_invoice'), false);
  assert.equal(namesOf(protocol.requests[0]).includes('orders_lookup'), false);

  // 2) Second answer freezes real schema of remote_invoice; orders_lookup still hidden.
  assert.deepEqual(schemaOf(protocol.requests[1], 'remote_invoice'), invoiceSchema);
  assert.equal(namesOf(protocol.requests[1]).includes('orders_lookup'), false);

  // 3) Third answer drops drifted remote_invoice and tells model to search again.
  assert.equal(namesOf(protocol.requests[2]).includes('remote_invoice'), false);
  assert.match(noteOf(protocol.requests[2]) ?? '', /definition changed, search again for remote_invoice/);

  // 4) Fourth answer freezes real schema of orders_lookup.
  assert.deepEqual(schemaOf(protocol.requests[3], 'orders_lookup'), orderSchema);
  assert.equal(namesOf(protocol.requests[3]).includes('remote_invoice'), false);

  // 5) Each real target executed exactly once; both guessed calls refused with tool-not-allowed.
  assert.deepEqual(remoteCalls, [{ name: 'invoice', args: { invoiceId: 'inv-42' } }]);
  assert.deepEqual(localOrderCalls, [{ orderId: 'ord-99' }]);
  const orderCalls = callsNamed(liveSession, 'orders_lookup');
  const refusedGuesses = orderCalls.filter(c => c.status === 'not-executed');
  assert.equal(refusedGuesses.length, 2);
  assert.deepEqual(refusedGuesses.map(codeOf), ['tool-not-allowed', 'tool-not-allowed']);

  // 6) Revoking directory source refuses re-reading saved receipt without rewriting it.
  const searchCalls = callsNamed(liveSession, 'search_tools');
  const ordersSearch = searchCalls.find(c => Array.isArray(c.sources) && c.sources.includes('tool-definition:orders_lookup'));
  assert.ok(ordersSearch !== undefined);
  const originalEvidence = liveSession.readToolValue({
    requestId: 'r1', conversationId: 'main', callRef: String(ordersSearch.callRef), field: 'evidence',
  }).text;
  assert.equal(originalEvidence, JSON.stringify({ status: 'matches', matches: [{ name: 'orders_lookup', description: 'Look up local orders.' }] }));
  revokeOrdersDir = true;
  assert.throws(() => liveSession!.messages(), (err: unknown) => err instanceof ServiceError && err.code === 'forbidden');
  assert.throws(() => liveSession!.readToolValue({
    requestId: 'r1', conversationId: 'main', callRef: String(ordersSearch.callRef), field: 'evidence',
  }), (err: unknown) => err instanceof ServiceError && err.code === 'forbidden');
  assert.deepEqual(await (await liveSession.submit('r2', 'after-revoke')).wait(), { status: 'failed', code: 'forbidden' });
  assert.equal(protocol.requests.length, 5);
  revokeOrdersDir = false;
  assert.equal(liveSession.readToolValue({
    requestId: 'r1', conversationId: 'main', callRef: String(ordersSearch.callRef), field: 'evidence',
  }).text, originalEvidence);

  // 7) Cold reopen reads idempotently with zero model or tool dispatches.
  const completedCopy = frozenVolume(liveSession);
  t.after(() => rmSync(completedCopy, { recursive: true, force: true }));
  const coldProtocol = new Script([{ text: 'must-not-run' }]);
  let coldExecs = 0;
  const coldServer = createAgentServer({
    dataDir: completedCopy,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [
      tool('clock', 'Read the clock.', () => { coldExecs += 1; return 'no'; }),
      tool('sync_catalog', 'Refresh remote catalog.', () => { coldExecs += 1; return 'no'; }),
      defineTool({ name: 'orders_lookup', description: 'Look up local orders.', parameters: orderSchema, sources: ['orders-catalog'], execute: () => { coldExecs += 1; return 'no'; } }),
    ],
    mcpSources: [remoteSource],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: coldProtocol,
  }) as AgentServer;
  t.after(() => coldServer.close());
  const cold = coldServer.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.ok(cold.messages().messages.length > 0);
  assert.deepEqual(await (await cold.submit('r1', 'go')).wait(), { status: 'completed', output: 'milestone-done' });
  assert.equal(coldProtocol.requests.length, 0);
  assert.equal(coldExecs, 0);
  assert.equal(remoteCalls.length, 1);

  // 8) Explicit recovery completes saved search evidence without re-searching or dispatching.
  assert.ok(midSearchSnapshot !== undefined);
  const recoverDir = midSearchSnapshot;
  t.after(() => rmSync(recoverDir, { recursive: true, force: true }));
  const savedMatch = { status: 'matches', matches: [{ name: 'orders_lookup', description: 'Look up local orders.' }] };
  patchCalls(recoverDir, value => {
    if (value.name === 'search_tools' && value.status === 'running') {
      value.evidence = { value: savedMatch };
    }
  });
  let recoverDirReads = 0;
  const recoverProtocol = new Script([{ text: 'must-not-run' }]);
  const recoverServer = createAgentServer({
    dataDir: recoverDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [clockTool, syncTool, ordersTool],
    mcpSources: [remoteSource],
    authorize: access => {
      if (access.action === 'read' && access.sources?.some(s => s.startsWith('tool-definition:'))) recoverDirReads += 1;
      return true;
    },
    resolveCredential: () => 'secret',
    protocol: recoverProtocol,
  }) as AgentServer;
  t.after(() => recoverServer.close());
  const recovered = recoverServer.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(recoverProtocol.requests.length, 0);
  assert.equal(recoverDirReads, 0);
  recovered.recover();
  assert.equal(recoverProtocol.requests.length, 0);
  assert.equal(recoverDirReads, 0);
  assert.equal(localOrderCalls.length, 1);
  assert.equal(remoteCalls.length, 1);
  const pairedSearch = callsNamed(recovered, 'search_tools').find(c => c.status === 'succeeded');
  assert.equal(pairedSearch?.status, 'succeeded');
  const receiptMsgs = recovered.messages().messages.filter(m => m.role === 'tool');
  assert.ok(receiptMsgs.some(m => m.content === JSON.stringify(savedMatch)));
});
