/** F6 workflow channel: checkpoints, investigations, direct requests, recovery. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { createAgentServer, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { WorkflowChannel, WorkflowChannelInput, WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';
import type { ToolStep } from './fakes.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

type Recorded = Record<string, unknown>;

type Harness = { server: AgentServer; dataDir: string; session: Session };

const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const FETCH_SCHEMA = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };

/** Offsets of every key a phase saw, for asserting the checkpoint progression. */
function call(name: string, args: string): ModelToolCall {
  return { id: `c_${name}_${args}`, name, arguments: args };
}

/** The standard fetch tool: records each dispatch and returns fixed data. */
function fetchTool(executed: unknown[][] = []): ToolDefinition {
  return defineTool({
    name: 'fetch',
    description: 'Fetch material.',
    parameters: FETCH_SCHEMA,
    execute: args => {
      executed.push([args]);
      return { data: 'D' };
    },
  });
}

function cleanup(t: TestContext, dataDir: string): AgentServer[] {
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return servers;
}

/** Build the standard two-configuration workflow channel. */
function workflowChannel(assembly: Partial<WorkflowChannelInput> = {}): WorkflowChannel {
  return defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: {
      probe: { model: 'prov/text', instructions: 'Probe.', tools: ['fetch'], end: END_SCHEMA },
      ask: { model: 'prov/text', instructions: 'Ask.' },
    } },
    initial: content => JSON.parse(content) as unknown,
    advance: () => undefined,
    ...assembly,
  });
}

function start(t: TestContext, protocol: ProviderProtocol, assembly: { channel?: WorkflowChannel; tools?: readonly ToolDefinition[]; authorize?: () => boolean } = {}): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-workflow-'));
  const servers = cleanup(t, dataDir);
  const server = createAgentServer({
    dataDir,
    channels: [assembly.channel ?? workflowChannel()],
    providers: [PROVIDER],
    registeredTools: assembly.tools ?? [fetchTool()],
    authorize: assembly.authorize ?? (() => true),
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  return { server, dataDir, session };
}

function reopen(t: TestContext, dataDir: string, servers: AgentServer[], protocol: ProviderProtocol, sessionId: string, tools: readonly ToolDefinition[] = []): AgentServer {
  const server = createAgentServer({
    dataDir,
    channels: [workflowChannel()],
    providers: [PROVIDER],
    registeredTools: tools,
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  servers.push(server);
  return server;
}

function journalLines(dataDir: string, session: Session): JournalLine[] {
  const text = readFileSync(join(dataDir, 'flow', `${session.sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

function values(lines: JournalLine[], id: string): Record<string, unknown>[] {
  return lines.flatMap(line => line.changes).filter(change => change.id === id).map(change => change.value);
}

function entries(lines: JournalLine[], prefix: string): { id: string; value: Record<string, unknown> }[] {
  return lines.flatMap(line => line.changes).filter(change => change.id.startsWith(prefix));
}

/** Assert the complete ordered key set of one node-only business commit. */
function assertTimelineBatch(line: JournalLine, businessIds: readonly string[]): void {
  const ids = line.changes.map(change => change.id);
  const node = ids.find(id => id.startsWith('node:'));
  const branch = ids.find(id => id.startsWith('branch:'));
  assert.ok(node !== undefined && branch !== undefined);
  assert.deepEqual(ids, [...businessIds, node, branch, 'current']);
}

function isCode(error: unknown, code: string): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  return true;
}

test('two phases each save a checkpoint revision and finish validates the output', async t => {
  const seen: Record<string, unknown>[] = [];
  const channel = workflowChannel({
    advance: (progress: WorkflowProgress, ctx) => {
      seen.push(JSON.parse(JSON.stringify(progress.saved)) as Record<string, unknown>);
      if (progress.saved['2'] === undefined) ctx.save({ phase: Object.keys(progress.saved).length + 1 });
      else ctx.finish({ done: true });
    },
    readOutput: (output, state) => ({ output, question: (state as { question: string }).question }),
  });
  const { dataDir, session } = start(t, new ScriptedProtocol([]), { channel });
  const submission = await session.submit('r1', '{"question":"q"}');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { output: { done: true }, question: 'q' } });
  assert.deepEqual(seen, [{}, { 1: { phase: 1 } }, { 1: { phase: 1 }, 2: { phase: 2 } }]);
  const revisions = values(journalLines(dataDir, session), 'workflow');
  assert.equal(revisions.length, 3);
  assert.deepEqual(revisions[0].state, { question: 'q' });
  assert.deepEqual(revisions.at(-1)?.saved, { 1: { phase: 1 }, 2: { phase: 2 } });
  assert.deepEqual(revisions.map(revision => revision.revision), [0, 1, 2]);
  assert.equal(session.view().kind, 'workflow');
  assert.equal(session.view().status, 'completed');
});

test('investigate runs the full tool chain to a validated end candidate', async t => {
  const executed: unknown[][] = [];
  const callRefs: string[] = [];
  const candidates: unknown[] = [];
  const tool = defineTool({
    name: 'fetch',
    description: 'Fetch material.',
    parameters: FETCH_SCHEMA,
    execute: (args, context) => {
      executed.push([args]);
      callRefs.push(context.callRef);
      return { data: 'D' };
    },
  });
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      const candidate = await ctx.investigate('lookup', 'probe', 'find the answer');
      candidates.push(candidate);
      const facts = ctx.toolFacts(callRefs[0]);
      assert.equal(facts.name, 'fetch');
      assert.equal(facts.status, 'succeeded');
      assert.deepEqual(facts.prepared, { q: 'x' });
      assert.deepEqual(ctx.readToolValue(callRefs[0]), { data: 'D' });
      ctx.finish(candidate);
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [call('fetch', '{"q":"x"}')] },
    { toolCalls: [call('end', '{"answer":"found"}')] },
  ]);
  const { dataDir, session } = start(t, protocol, { channel, tools: [tool] });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'found' } });
  assert.deepEqual(candidates, [{ answer: 'found' }]);
  const conversations = values(journalLines(dataDir, session), 'conversation:investigation:lookup');
  assert.equal(conversations[0].configuration, 'probe');
  const opening = protocol.requests[0].payload.messages;
  assert.deepEqual(opening.map(message => message.role), ['system', 'user']);
  assert.ok(opening[0].content.includes('must call end'));
  assert.equal(opening[1].content, 'find the answer');
  assert.deepEqual(protocol.requests[0].payload.tools?.map(spec => spec.name), ['fetch', 'end', 'read_artifact']);
  const endSpec = protocol.requests[0].payload.tools?.find(spec => spec.name === 'end');
  assert.deepEqual(endSpec?.parameters, END_SCHEMA);
  assert.deepEqual(executed, [[{ q: 'x' }]]);
  // D1 分档:unsafe 工具在其主派发前先落一条 running 标记行,终态行随后
  // 同 id 覆盖;断言读 call:<id> 的最新值(插入序即首次提交序)。
  const calls = [...latest(journalLines(dataDir, session), 'call:').values()];
  assert.deepEqual(calls.map(record => [record.name, record.status]), [['fetch', 'succeeded'], ['end', 'succeeded']]);
  const final = values(journalLines(dataDir, session), 'workflow').at(-1) as Record<string, unknown>;
  assert.deepEqual(final.investigations, {
    lookup: { conversationKey: 'conversation:investigation:lookup', status: 'completed', candidate: { answer: 'found' } },
  });
  assert.throws(() => session.messages(), (error: unknown) => isCode(error, 'unsupported-capability'));
});

/** One investigation whose host tool returns a fixed value, then ends. */
async function investigated(t: TestContext, returned: unknown): Promise<{ record: Recorded; text: string }> {
  const tool = defineTool({
    name: 'fetch',
    description: 'Fetch material.',
    parameters: FETCH_SCHEMA,
    execute: () => returned,
  });
  const channel = workflowChannel({
    advance: async (_progress, ctx) => {
      ctx.finish(await ctx.investigate('lookup', 'probe', 'find the answer'));
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [call('fetch', '{"q":"x"}')] },
    { toolCalls: [call('end', '{"answer":"found"}')] },
  ]);
  const { dataDir, session } = start(t, protocol, { channel, tools: [tool] });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'found' } });
  const text = readFileSync(join(dataDir, 'flow', `${session.sessionId}.jsonl`), 'utf8');
  const lines = text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  const record = [...latest(lines, 'call:').values()].find(item => item.name === 'fetch');
  assert.ok(record !== undefined);
  return { record, text };
}

test('a prototype get trap on a boxed investigation result is invalid-tool-result', async t => {
  const n = new Number(1);
  Object.setPrototypeOf(n, new Proxy(Number.prototype, {
    get(target, key, receiver) {
      if (key === Symbol.toPrimitive) return () => Number.NaN;
      return Reflect.get(target, key, receiver);
    },
  }));
  const seen = await investigated(t, { n });
  assert.equal(seen.record.status, 'failed');
  assert.equal('evidence' in seen.record, false);
  assert.deepEqual(seen.record.error, { code: 'invalid-tool-result', message: 'invalid-tool-result' });
  assert.equal(seen.text.includes('"n":null'), false);
  assert.equal(seen.text.includes('\uD800'), false);
});

test('a non-finite investigation result fails before qualify materializes it as null', async t => {
  const small = await investigated(t, { n: Number.NaN });
  assert.equal(small.record.status, 'failed');
  assert.equal('evidence' in small.record, false);
  assert.deepEqual(small.record.error, { code: 'invalid-tool-result', message: 'invalid-tool-result' });
  assert.equal(small.text.includes('"n":null'), false);
  assert.equal(small.text.includes('NaN'), false);

  const nested = await investigated(t, { a: { b: [1, Number.POSITIVE_INFINITY] } });
  assert.equal(nested.record.status, 'failed');
  assert.equal('evidence' in nested.record, false);
  assert.deepEqual(nested.record.error, { code: 'invalid-tool-result', message: 'invalid-tool-result' });
  assert.equal(nested.text.includes('[1,null]'), false);
  assert.equal(nested.text.includes('"n":null'), false);
});

test('finite investigation results still persist through qualify materialization', async t => {
  const returned = {
    n: 1.5,
    nil: null,
    negZero: -0,
    big: Number.MAX_SAFE_INTEGER,
    deep: { a: { b: [1, null, false, 'ok'] } },
  };
  const { record } = await investigated(t, returned);
  assert.equal(record.status, 'succeeded');
  assert.deepEqual(record.evidence, {
    value: { n: 1.5, nil: null, negZero: 0, big: Number.MAX_SAFE_INTEGER, deep: { a: { b: [1, null, false, 'ok'] } } },
  });
});

test('a stable key reuses the same investigation instead of re-creating it', async t => {
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      const first = await ctx.investigate('k', 'probe', 'material');
      const second = await ctx.investigate('k', 'probe', 'different material');
      assert.deepEqual(first, second);
      ctx.finish(first);
    },
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [call('end', '{"answer":"same"}')] }]);
  const { dataDir, session } = start(t, protocol, { channel, tools: [fetchTool()] });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'same' } });
  assert.equal(protocol.calls, 1);
  const ids = new Set(entries(journalLines(dataDir, session), 'conversation:investigation:').map(change => change.id));
  assert.deepEqual(ids, new Set(['conversation:investigation:k']));
  const final = values(journalLines(dataDir, session), 'workflow').at(-1) as Record<string, unknown>;
  assert.deepEqual(Object.keys(final.investigations as Record<string, unknown>), ['k']);
});

test('a direct request samples once without tools and caches its text', async t => {
  const texts: string[] = [];
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      const text = await ctx.request('q1', 'ask', 'material');
      texts.push(text);
      assert.equal(await ctx.request('q1', 'ask', 'material'), text);
      ctx.finish(text);
    },
  });
  const protocol = new ScriptedProtocol([{ text: 'direct' }]);
  const { dataDir, session } = start(t, protocol, { channel });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: 'direct' });
  assert.deepEqual(texts, ['direct']);
  assert.equal(protocol.calls, 1);
  const payload = protocol.requests[0].payload;
  assert.equal(payload.tools, undefined);
  assert.deepEqual(payload.messages.map(message => message.role), ['system', 'user']);
  assert.equal(payload.messages[1].content, 'material');
  // F11:缓存条目改携本次实际采样的引用,正文不再随缓存落到物理行上看。
  const lines = journalLines(dataDir, session);
  const final = values(lines, 'workflow').at(-1) as Record<string, unknown>;
  const batch = lines.find(line => line.changes.some(change => change.id === 'workflow')
    && line.changes.some(change => change.id.startsWith('request:')));
  assert.ok(batch !== undefined);
  const adopted = batch.changes.find(change => change.id.startsWith('request:'));
  assert.ok(adopted !== undefined);
  const actualRef = adopted.id.slice('request:'.length);
  assert.deepEqual(final.requests, { q1: { status: 'completed', responseRef: actualRef } });
  // 这个引用就是唯一一次真实采样:原 request 的 result、显式 succeeded attempt 与
  // 稳定 key 缓存在同一 JSONL 行内提交。
  assertTimelineBatch(batch, [`request:${actualRef}`, `attempt:${actualRef}:1`, 'workflow']);
  assert.deepEqual([...new Set(entries(lines, 'request:').map(change => change.id))], [`request:${actualRef}`]);
  assert.deepEqual(adopted.value.result, { blocks: [{ type: 'text', text: 'direct' }], stop: 'stop' });
  const attempt = batch.changes[1]?.value as Record<string, unknown>;
  assert.deepEqual([attempt.status, attempt.responseRef], ['succeeded', actualRef]);
  // 逻辑检查点与公开读取还原同一份正文。
  const logical = session.journal.records.get('workflow') as Record<string, unknown>;
  assert.deepEqual(logical.requests, { q1: { status: 'completed', text: 'direct', responseRef: actualRef } });
  assert.equal(session.response(actualRef).text, 'direct');
});

test('a rejected finish output fails the input and keeps the saved phases', async t => {
  const channel = workflowChannel({
    advance: (progress: WorkflowProgress, ctx) => {
      ctx.save({ phase: 1 });
      ctx.finish({ answer: 'nope' });
    },
    readOutput: () => {
      throw new Error('bad candidate');
    },
  });
  const { dataDir, session } = start(t, new ScriptedProtocol([]), { channel });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'failed', code: 'invalid-output' });
  const final = values(journalLines(dataDir, session), 'workflow').at(-1) as Record<string, unknown>;
  assert.deepEqual(final.saved, { 1: { phase: 1 } });
});

test('recovery closes interrupted investigations and resumes advance from the checkpoint', async t => {
  const blocker = Promise.withResolvers<void>();
  const firstDispatch = Promise.withResolvers<void>();
  const seen: Record<string, unknown>[] = [];
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      seen.push(JSON.parse(JSON.stringify(progress.saved)) as Record<string, unknown>);
      const candidate = await ctx.investigate('k', 'probe', 'material');
      ctx.finish(candidate);
    },
  });
  let executed = 0;
  const tool = defineTool({
    name: 'fetch',
    description: 'Fetch material.',
    parameters: FETCH_SCHEMA,
    execute: async () => {
      executed += 1;
      if (executed > 1) return { data: 'D' };
      firstDispatch.resolve();
      await blocker.promise;
      return { data: 'D' };
    },
  });
  const first = new ScriptedProtocol([{ toolCalls: [call('fetch', '{"q":"x"}')] }]);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-workflow-'));
  const servers = cleanup(t, dataDir);
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [tool],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: first,
  }) as AgentServer;
  servers.push(server);
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
  await session.submit('r1', '{}');
  await firstDispatch.promise;
  await server.close();
  const second = new ScriptedProtocol([
    { toolCalls: [call('fetch', '{"q":"x"}')] },
    { toolCalls: [call('end', '{"answer":"late"}')] },
  ]);
  const reopened = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [tool],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: second,
  }) as AgentServer;
  servers.push(reopened);
  const restored = reopened.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
  assert.equal(restored.view().status, 'accepted');
  assert.equal(restored.recover(), true);
  const resumed = await restored.submit('r1', '{}');
  assert.deepEqual(await resumed.wait(), { status: 'completed', output: { answer: 'late' } });
  assert.deepEqual(seen, [{}, {}]);
  // P0-1:被打断的 fetch 已派发(execute 已运行),其外部结果不可确认,先落
  // failed/result-unknown 记录再收尾,不表现为"从未发生";恢复把该调查以
  // result-unknown 收尾并重建,新的 fetch 成功后才交付候选。D1 分档:被每次
  // unsafe 派发的 running 标记行先于终态行落盘,断言读每条 record id 的最新值。
  const calls = [...latest(journalLines(dataDir, restored), 'call:').values()].filter(record => record.name === 'fetch');
  assert.deepEqual(calls.map(record => record.status), ['failed', 'succeeded']);
  assert.deepEqual((calls[0].error as Record<string, unknown>).code, 'result-unknown');
  const revisions = values(journalLines(dataDir, restored), 'workflow');
  assert.deepEqual((revisions.find(revision => isFailedInvestigation(revision))?.investigations as Record<string, Record<string, unknown>>).k, {
    conversationKey: 'conversation:investigation:k',
    status: 'failed',
    code: 'result-unknown',
  });
  const investigation = (revisions.at(-1)?.investigations as Record<string, Record<string, unknown>>).k;
  assert.equal(investigation.status, 'completed');
  assert.deepEqual(investigation.candidate, { answer: 'late' });
});

/** Whether one checkpoint revision records an interrupted investigation. */
function isFailedInvestigation(revision: Record<string, unknown>): boolean {
  const investigations = revision.investigations as Record<string, Record<string, unknown>> | undefined;
  return investigations?.k?.status === 'failed';
}

test('recovery resumes from the last saved phase without re-running it', async t => {
  const gate = Promise.withResolvers<void>();
  const saved = Promise.withResolvers<void>();
  const seen: Record<string, unknown>[] = [];
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      seen.push(JSON.parse(JSON.stringify(progress.saved)) as Record<string, unknown>);
      if (progress.saved['1'] === undefined) {
        ctx.save({ phase: 1 });
        saved.resolve();
        await gate.promise;
      }
      ctx.finish({ resumed: true });
    },
  });
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-workflow-'));
  const servers = cleanup(t, dataDir);
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [fetchTool()],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([]),
  }) as AgentServer;
  servers.push(server);
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
  const submission = await session.submit('r1', '{}');
  await saved.promise;
  await server.close();
  const reopened = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [fetchTool()],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([]),
  }) as AgentServer;
  servers.push(reopened);
  const restored = reopened.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
  assert.equal(restored.view().status, 'accepted');
  assert.equal(restored.recover(), true);
  const resumed = await restored.submit('r1', '{}');
  assert.deepEqual(await resumed.wait(), { status: 'completed', output: { resumed: true } });
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'stop-unknown' });
  assert.deepEqual(seen, [{}, { 1: { phase: 1 } }]);
});

test('an advance error fails the input and keeps the saved phases', async t => {
  const channel = workflowChannel({
    advance: (progress: WorkflowProgress, ctx) => {
      ctx.save({ phase: 1 });
      throw new Error('host bug');
    },
  });
  const { dataDir, session } = start(t, new ScriptedProtocol([]), { channel });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'failed', code: 'internal-error' });
  const final = values(journalLines(dataDir, session), 'workflow').at(-1) as Record<string, unknown>;
  assert.deepEqual(final.saved, { 1: { phase: 1 } });
});

test('an advance that persists nothing fails instead of looping forever', async t => {
  const { session } = start(t, new ScriptedProtocol([]), { channel: workflowChannel({ advance: () => undefined }) });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'failed', code: 'workflow-no-progress' });
});

test('investigating without an end schema is rejected at the model call boundary', async t => {
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      await ctx.investigate('k', 'ask', 'material');
    },
  });
  const { session } = start(t, new ScriptedProtocol([]), { channel });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'failed', code: 'missing-end-schema' });
});

test('a plain text stop feeds the completion feedback back until end arrives', async t => {
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      ctx.finish(await ctx.investigate('k', 'probe', 'material'));
    },
  });
  const protocol = new ScriptedProtocol([{ text: 'not done yet' }, { toolCalls: [call('end', '{"answer":"ok"}')] }]);
  const { dataDir, session } = start(t, protocol, { channel, tools: [fetchTool()] });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'ok' } });
  assert.equal(protocol.calls, 2);
  const second = protocol.requests[1].payload.messages;
  assert.deepEqual(second.map(message => message.role), ['system', 'user', 'assistant', 'user']);
  assert.equal(second[2].content, 'not done yet');
  assert.ok(second[3].content.includes('end was not called'));
});

test('a mixed end batch is refused, then a lone end completes the investigation', async t => {
  const executed: unknown[][] = [];
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      ctx.finish(await ctx.investigate('k', 'probe', 'material'));
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [call('fetch', '{"q":"x"}'), call('end', '{"answer":"early"}')] },
    { toolCalls: [call('end', '{"answer":"late"}')] },
  ]);
  const { dataDir, session } = start(t, protocol, { channel, tools: [fetchTool(executed)] });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'late' } });
  assert.deepEqual(executed, []);
  const calls = entries(journalLines(dataDir, session), 'call:').map(change => change.value);
  assert.deepEqual(calls.map(record => [record.name, record.status, (record.error as { code?: string } | undefined)?.code]), [
    ['fetch', 'not-executed', 'invalid-batch'],
    ['end', 'not-executed', 'invalid-batch'],
    ['end', 'succeeded', undefined],
  ]);
});

test('workflow declarations and the public surface are validated', () => {
  const advance = (): void => undefined;
  assert.throws(() => defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: {} }, initial: content => content, advance }), (error: unknown) => isCode(error, 'invalid-channel'));
  assert.throws(() => defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'x', end: { type: 'string' } } } },
    initial: content => content,
    advance,
  }), (error: unknown) => isCode(error, 'invalid-channel'));
  assert.throws(() => defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'x' } } },
    initial: content => content,
    advance: 'nope' as unknown as () => void,
  }), (error: unknown) => isCode(error, 'invalid-channel'));
  assert.throws(() => defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'x' } } },
    initial: content => content,
    advance,
    readOutput: 'nope' as unknown as () => unknown,
  }), (error: unknown) => isCode(error, 'invalid-read-output'));
  assert.throws(() => defineWorkflowChannel({
    name: 'bad name',
    version: '1',
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'x' } } },
    initial: content => content,
    advance,
  }), (error: unknown) => isCode(error, 'invalid-channel-id'));
  const channel = workflowChannel();
  assert.equal(channel.kind, 'workflow');
  assert.deepEqual(Object.keys(channel.execute.configurations).sort(), ['ask', 'probe']);
  assert.deepEqual(channel.execute.configurations.probe.tools, ['fetch']);
  assert.equal(channel.execute.configurations.ask.end, undefined);
});

test('an unknown configuration name or tool is rejected before any model call', async t => {
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      await ctx.request('q', 'missing');
    },
  });
  const { session } = start(t, new ScriptedProtocol([]), { channel });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'failed', code: 'invalid-workflow-call' });
  const withUnknown = workflowChannel({
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'x', tools: ['nope'] } } },
  });
  assert.throws(() => createAgentServer({
    dataDir: '.',
    channels: [withUnknown],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
  }) as AgentServer, (error: unknown) => isCode(error, 'invalid-channel'));
});

test('a stale context handle cannot persist a later phase', async t => {
  const handles: WorkflowContext[] = [];
  const channel = workflowChannel({
    advance: (progress: WorkflowProgress, ctx: WorkflowContext) => {
      handles.push(ctx);
      if (progress.saved['1'] === undefined) ctx.save({ phase: 1 });
      else ctx.finish({ done: true });
    },
  });
  const { session } = start(t, new ScriptedProtocol([]), { channel });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { done: true } });
  assert.equal(handles.length, 2);
  assert.throws(() => handles[0].save({ phase: 'stale' }), (error: unknown) => isCode(error, 'invalid-workflow-call'));
  assert.throws(() => handles[0].finish({ done: false }), (error: unknown) => isCode(error, 'invalid-workflow-call'));
});

test('tool facts and values are bounded to committed calls of this workflow', async t => {
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      const candidate = await ctx.investigate('k', 'probe', 'material');
      assert.throws(() => ctx.toolFacts('not-a-call'), (error: unknown) => isCode(error, 'invalid-workflow-call'));
      assert.throws(() => ctx.readToolValue('not-a-call'), (error: unknown) => isCode(error, 'invalid-workflow-call'));
      ctx.finish(candidate);
    },
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [call('end', '{"answer":"ok"}')] }]);
  const { session } = start(t, protocol, { channel, tools: [fetchTool()] });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'ok' } });
});

test('an undecidable authorization during an investigation keeps the input blocked', async t => {
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      ctx.finish(await ctx.investigate('k', 'probe', 'material'));
    },
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [call('end', '{"answer":"ok"}')] }]);
  let blocked = false;
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-workflow-'));
  const servers = cleanup(t, dataDir);
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [fetchTool()],
    authorize: access => {
      // Admission stays decidable; only the execution decisions go dark once
      // the run started, so the undecidable hits the investigation itself.
      if (blocked && access.action === 'execute') return undefined;
      return true;
    },
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  blocked = true;
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'blocked', code: 'authorization-unavailable' });
  blocked = false;
  assert.equal(session.view().status, 'blocked');
});
test('a cancel during an investigation keeps the checkpoint and never publishes the phase', async t => {
  const dispatched = Promise.withResolvers<void>();
  const blocker = Promise.withResolvers<void>();
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      ctx.finish(await ctx.investigate('k', 'probe', 'material'));
    },
  });
  const tool = defineTool({
    name: 'fetch',
    description: 'Fetch material.',
    parameters: FETCH_SCHEMA,
    execute: async () => {
      dispatched.resolve();
      await blocker.promise;
      return { data: 'D' };
    },
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [call('fetch', '{"q":"x"}')] }]);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-workflow-'));
  const servers = cleanup(t, dataDir);
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [tool],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', '{}');
  await dispatched.promise;
  assert.deepEqual(await session.cancel(), { status: 'cancelled' });
  assert.deepEqual(await submission.wait(), { status: 'cancelled' });
  // 取消后没有任何阶段结论被交付:saved 仍为空,调查收尾为 cancelled。
  const lines = journalLines(dataDir, session);
  const revisions = values(lines, 'workflow');
  assert.deepEqual(revisions.map(revision => revision.revision), [0, 1, 2]);
  assert.deepEqual(revisions.map(revision => revision.saved), [{}, {}, {}]);
  assert.deepEqual((revisions.at(-1)?.investigations as Record<string, Record<string, unknown>>).k, {
    conversationKey: 'conversation:investigation:k',
    status: 'failed',
    code: 'cancelled',
  });
  assert.deepEqual((values(lines, 'input:r1').at(-1) as Record<string, unknown>).status, 'cancelled');
  // 停止决定、cancelled 终态与调查收尾在同一批次提交(spec:取消与完成竞争)。
  const cancelBatch = lines.find(line => line.changes.some(change => change.id === 'stop')) as JournalLine;
  assertTimelineBatch(cancelBatch, ['stop', 'input:r1', 'workflow']);
  // P0-1:批内已派发的调用其外部动作已发生,记录与回执在停止后仍落盘
  // (echo 已成功、被打断的 fetch 以 result-unknown 收尾),不表现为"从未发生"。
  // D1 分档:unsafe 派发的 running 标记行先落,断言读 record id 的最新值。
  const calls = [...latest(lines, 'call:').values()];
  assert.deepEqual(calls.map(record => [record.name, record.status]), [['fetch', 'failed']]);
  assert.deepEqual((calls[0].error as Record<string, unknown>).code, 'result-unknown');
});

test('a second request id on the same branch is refused while the first is unfinished', async t => {
  const gate = Promise.withResolvers<void>();
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      if (progress.saved['1'] === undefined) {
        ctx.save({ phase: 1 });
        await gate.promise;
      }
      ctx.finish({ done: true });
    },
  });
  const { session } = start(t, new ScriptedProtocol([]), { channel });
  const first = await session.submit('r1', '{}');
  await assert.rejects(session.submit('r2', '{}'), (error: unknown) => isCode(error, 'input-limit'));
  gate.resolve();
  assert.deepEqual(await first.wait(), { status: 'completed', output: { done: true } });
});

test('a replayed investigation with a broken record is corrupt, never a bare error', async t => {
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      ctx.finish(await ctx.investigate('k', 'probe', 'material'));
    },
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [call('end', '{"answer":"ok"}')] }]);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-workflow-'));
  const servers = cleanup(t, dataDir);
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [fetchTool()],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  servers.push(server);
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
  await session.submit('r1', '{}');
  await server.close();
  // 把已提交的调查 conversation 记录改成缺 turnId 的坏形状
  const path = join(dataDir, 'flow', `${sessionId}.jsonl`);
  const lines = readFileSync(path, 'utf8').trimEnd().split('\n');
  const broken = lines.map(line => {
    const row = JSON.parse(line) as JournalLine;
    for (const change of row.changes) {
      if (change.id === 'conversation:investigation:k') {
        change.value = { ...change.value, turnId: undefined } as unknown as Record<string, unknown>;
      }
    }
    return JSON.stringify(row);
  });
  writeFileSync(path, `${broken.join('\n')}\n`, 'utf8');
  const reopened = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [fetchTool()],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([]),
  }) as AgentServer;
  servers.push(reopened);
  assert.throws(() => reopened.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL }), (error: unknown) => isCode(error, 'corrupt-session'));
});

test('a blocked investigation closes in the same batch as the blocked terminal', async t => {
  const channel = workflowChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      ctx.finish(await ctx.investigate('k', 'probe', 'material'));
    },
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [call('fetch', '{"q":"x"}')] }]);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-workflow-'));
  const servers = cleanup(t, dataDir);
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [fetchTool()],
    authorize: access => (access.tool?.name === 'fetch' ? undefined : true),
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'blocked', code: 'authorization-unavailable' });
  const lines = journalLines(dataDir, session);
  const blocked = lines.find(line => line.changes.some(change => change.id === 'input:r1' && change.value.status === 'blocked')) as JournalLine;
  // blocked 终态与调查收尾同批提交,不留悬空的 active 调查。
  assertTimelineBatch(blocked, ['input:r1', 'workflow']);
  const final = values(lines, 'workflow').at(-1) as Record<string, unknown>;
  assert.deepEqual((final.investigations as Record<string, Record<string, unknown>>).k, {
    conversationKey: 'conversation:investigation:k',
    status: 'failed',
    code: 'authorization-unavailable',
  });
});

/** F7:调查作为委派父级(基准 python/tests/test_delegation.py 的 workflow 语义)。

    每个 scenario 用按系统前缀标记路由的协议替身同时驱动调查与 child,
    再读 journal 断言已提交事实。 */

const SCOUT_MARKER = 'Scout broadly.';
const DIG_MARKER = 'Dig narrowly.';
const PARENT_ID = /your parent conversation ID is ([^.;\s]+)/;

/** The standard delegation fixture: one child target with no user tools.

    The target declares an explicit empty `tools`: an omitted declaration
    would inherit the whole registered face. */
const F7_DELEGATION: DelegationInput = {
  maxGeneration: 1,
  maxChildren: 2,
  targets: { dig: { model: 'prov/text', instructions: DIG_MARKER, tools: [], end: END_SCHEMA } },
};

/** One tool-call result event; each call is a (name, raw-arguments) pair. */
function toolEvent(...calls: [string, string][]): ModelEvent {
  return {
    type: 'result',
    text: '',
    stop: 'tools',
    toolCalls: calls.map(([name, args], at) => ({ id: `c_${at}`, name, arguments: args })),
  };
}

function createCall(key: string, target = 'dig', material = 'find it'): ModelEvent {
  return toolEvent(['conversation_create', JSON.stringify({ key, target, material })]);
}

/** The parent conversation id one child prefix declares. */
function parentIdOf(request: ModelRequest): string {
  const id = PARENT_ID.exec(request.payload.messages[0]?.content ?? '')?.[1];
  assert.ok(id !== undefined, 'the child prefix must name its parent');
  return id;
}

/** One immediate result stream. */
async function *one(event: ModelEvent): AsyncGenerator<ModelEvent> {
  yield event;
}

/** One result stream parked until its gate opens. */
async function *after(gate: Promise<unknown>, event: ModelEvent): AsyncGenerator<ModelEvent> {
  await gate;
  yield event;
}

/** One conversation's scripted lane; every dispatch consumes the next step. */
class Lane {
  private readonly steps: ((request: ModelRequest) => AsyncIterable<ModelEvent>)[];
  constructor(...steps: ((request: ModelRequest) => AsyncIterable<ModelEvent>)[]) {
    this.steps = steps;
  }
  play = (request: ModelRequest): AsyncIterable<ModelEvent> => {
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected model request on a spent lane');
    return step(request);
  };
}

/** Protocol double routing each stream to a lane by its system-prefix marker. */
class Routed implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  constructor(private readonly lanes: ReadonlyMap<string, Lane>) {}
  stream(request: ModelRequest, _signal: AbortSignal): AsyncIterable<ModelEvent> {
    this.requests.push(request);
    const marker = request.payload.messages[0]?.content ?? '';
    for (const [key, lane] of this.lanes) {
      if (marker.includes(key)) return lane.play(request);
    }
    throw new Error(`unknown conversation lane: ${marker.slice(0, 40)}`);
  }
}

/** The standard delegating workflow channel: one investigation configuration.

    The fixture declares an explicit empty `tools`: an omitted declaration
    would inherit the whole registered face, and these scenarios need the
    investigation to sample with only its system and coordination tools. */
function delegatingChannel(advance: (progress: WorkflowProgress, ctx: WorkflowContext) => Promise<void>): WorkflowChannel {
  return defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { scout: { model: 'prov/text', instructions: SCOUT_MARKER, tools: [], end: END_SCHEMA } } },
    initial: content => JSON.parse(content) as unknown,
    advance,
    delegation: F7_DELEGATION,
  });
}

function scoutAdvance(): (progress: WorkflowProgress, ctx: WorkflowContext) => Promise<void> {
  return async (_progress, ctx) => {
    ctx.finish(await ctx.investigate('k', 'scout', 'material'));
  };
}

/** The latest record values under one journal id prefix. */
function latest(lines: JournalLine[], prefix: string): Map<string, Recorded> {
  const latest = new Map<string, Recorded>();
  for (const change of lines.flatMap(row => row.changes)) {
    if (change.id.startsWith(prefix)) latest.set(change.id, change.value as Recorded);
  }
  return latest;
}

/** The messages of one scoped conversation, newest commits last. */
function scopedMessages(lines: JournalLine[], conversationId: string): Recorded[] {
  return lines.flatMap(row => row.changes)
    .filter(change => change.id.startsWith(`message:${conversationId}:`))
    .map(change => change.value as Recorded);
}

/** The journal seq of the row committing one record's given status. */
function seqOf(lines: JournalLine[], id: string, status: string): number {
  for (const row of lines) {
    if (row.changes.some(change => change.id === id && change.value.status === status)) return row.seq;
  }
  throw new Error(`no ${status} commit for ${id}`);
}

/** Poll one committed-state condition; a timeout is a failure, never a hang. */
async function until(check: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) throw new Error('condition not reached in time');
    await delay(5);
  }
}

test('an investigation creates a child and waits on it with the shared tools', async t => {
  const gate = Promise.withResolvers<void>();
  const investigation = new Lane(
    () => one(createCall('c')),
    () => one(toolEvent(['conversation_observe', '{"wait": true}'])),
    () => one(toolEvent(['end', '{"answer": "found"}'])),
  );
  const child = new Lane(() => after(gate.promise, toolEvent(['end', '{"answer": "dug"}'])));
  const protocol = new Routed(new Map([[SCOUT_MARKER, investigation], [DIG_MARKER, child]]));
  const { dataDir, session } = start(t, protocol, { channel: delegatingChannel(scoutAdvance()) });
  const submission = await session.submit('r1', '{}');
  await until(() => [...latest(journalLines(dataDir, session), 'call:').values()]
    .some(call => call.name === 'conversation_observe' && call.status === 'running'));
  gate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { answer: 'found' } });
  const lines = journalLines(dataDir, session);
  // 调查是第 0 代父级:请求注入四个协调工具,child 记录父级指向调查 conversation。
  const tools = protocol.requests.find(request => request.payload.messages[0].content.includes(SCOUT_MARKER))
    ?.payload.tools?.map(spec => spec.name);
  assert.deepEqual(tools, ['end', 'read_artifact', 'conversation_create', 'conversation_observe', 'conversation_cancel', 'conversation_message']);
  const investigationId = (latest(lines, 'conversation:investigation:').get('conversation:investigation:k') as Recorded).conversationId as string;
  const childRecords = [...latest(lines, 'conversation:child:').entries()];
  const [childKey] = childRecords[0];
  const record = childRecords[0][1] as Recorded;
  assert.equal(record.generation, 1);
  assert.equal(record.status, 'completed');
  assert.deepEqual(record.candidate, { answer: 'dug' });
  assert.equal((record.parent as Recorded).conversationKey, 'conversation:investigation:k');
  assert.ok(childKey.startsWith(`conversation:child:${(record.parent as Recorded).turnId}:c`));
  // 挂起的 observe 在 child 收尾后被唤醒,回执为 completed 原因的有界摘要。
  const observed = [...scopedMessages(lines, investigationId)]
    .filter(message => message.role === 'tool' && message.name === 'conversation_observe').at(-1) as Recorded;
  const receipt = JSON.parse(observed.content as string) as Recorded;
  assert.equal(receipt.reason, 'completed');
  assert.deepEqual((receipt.items as Recorded[])[0], {
    conversationId: record.conversationId,
    generation: 1,
    status: 'completed',
    activity: 'completed',
    modelCalls: 1,
    toolCalls: 1,
  });
  // 第 1 代的 child 不再暴露 create,但保留 observe/cancel/message。
  const childTools = protocol.requests.find(request => request.payload.messages[0].content.includes(DIG_MARKER))
    ?.payload.tools?.map(spec => spec.name);
  assert.deepEqual(childTools, ['end', 'read_artifact', 'conversation_observe', 'conversation_cancel', 'conversation_message']);
});

test('an investigation completion waits for its created children', async t => {
  const gate = Promise.withResolvers<void>();
  const investigation = new Lane(
    () => one(createCall('c')),
    () => one(toolEvent(['end', '{"answer": "found"}'])),
  );
  const child = new Lane(() => after(gate.promise, toolEvent(['end', '{"answer": "dug"}'])));
  const protocol = new Routed(new Map([[SCOUT_MARKER, investigation], [DIG_MARKER, child]]));
  const { dataDir, session } = start(t, protocol, { channel: delegatingChannel(scoutAdvance()) });
  const submission = await session.submit('r1', '{}');
  await until(() => latest(journalLines(dataDir, session), 'conversation:child:').size === 1);
  // end 候选不得先于 child 收尾提交:join 在完成闸门处挂起原候选。
  const early = await Promise.race([submission.wait().then(() => 'settled'), delay(150).then(() => 'waiting')]);
  assert.equal(early, 'waiting');
  gate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { answer: 'found' } });
  const lines = journalLines(dataDir, session);
  const [childKey] = [...latest(lines, 'conversation:child:').keys()];
  assert.ok(seqOf(lines, childKey, 'completed') < seqOf(lines, 'input:r1', 'completed'));
});

test('a child created by an investigation observes its parent conversation', async t => {
  const investigation = new Lane(
    () => one(createCall('c')),
    () => one(toolEvent(['end', '{"answer": "found"}'])),
  );
  const child = new Lane(
    request => one(toolEvent(['conversation_observe', JSON.stringify({ conversationIds: [parentIdOf(request)] })])),
    () => one(toolEvent(['end', '{"answer": "dug"}'])),
  );
  const protocol = new Routed(new Map([[SCOUT_MARKER, investigation], [DIG_MARKER, child]]));
  const { dataDir, session } = start(t, protocol, { channel: delegatingChannel(scoutAdvance()) });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'found' } });
  const lines = journalLines(dataDir, session);
  const investigationId = (latest(lines, 'conversation:investigation:').get('conversation:investigation:k') as Recorded).conversationId as string;
  const childEntries = [...latest(lines, 'conversation:child:').entries()];
  const [childKey] = childEntries[0];
  const record = childEntries[0][1] as Recorded;
  void childKey;
  // child 以显式 id 观察同树的父级调查:第 0 代、仍在推进的有界摘要。
  assert.equal((record.parent as Recorded).conversationId, investigationId);
  const observed = [...scopedMessages(lines, record.conversationId as string)]
    .filter(message => message.role === 'tool' && message.name === 'conversation_observe').at(-1) as Recorded;
  const receipt = JSON.parse(observed.content as string) as Recorded;
  assert.equal(receipt.reason, 'snapshot');
  const [item] = receipt.items as Recorded[];
  assert.equal(item.conversationId, investigationId);
  assert.equal(item.generation, 0);
  assert.equal(item.status, 'working');
  void childKey;
});

test('a workflow cancel cascades over the investigation child subtree', async t => {
  const gate = Promise.withResolvers<void>();
  const investigation = new Lane(
    () => one(createCall('c')),
    () => after(gate.promise, toolEvent(['end', '{"answer": "never"}'])),
  );
  const child = new Lane(() => after(gate.promise, toolEvent(['end', '{"answer": "never"}'])));
  const protocol = new Routed(new Map([[SCOUT_MARKER, investigation], [DIG_MARKER, child]]));
  const { dataDir, session } = start(t, protocol, { channel: delegatingChannel(scoutAdvance()) });
  const submission = await session.submit('r1', '{}');
  await until(() => latest(journalLines(dataDir, session), 'conversation:child:').size === 1);
  assert.deepEqual(await session.cancel(), { status: 'cancelled' });
  assert.deepEqual(await submission.wait(), { status: 'cancelled' });
  gate.resolve();
  const lines = journalLines(dataDir, session);
  // 取消批次原子携带停止决定、cancelled 终态、child 子树级联与调查收尾。
  const cancelBatch = lines.find(row => row.changes.some(change => change.id === 'stop')) as JournalLine;
  const [childKey] = [...latest(lines, 'conversation:child:').keys()];
  assertTimelineBatch(cancelBatch, ['stop', 'input:r1', childKey, 'workflow']);
  const record = latest(lines, 'conversation:child:').get(childKey) as Recorded;
  assert.deepEqual([record.status, record.code], ['cancelled', 'cancelled']);
  const final = values(lines, 'workflow').at(-1) as Record<string, unknown>;
  assert.deepEqual(final.investigations, {
    k: { conversationKey: 'conversation:investigation:k', status: 'failed', code: 'cancelled' },
  });
});

test('recovery closes the interrupted investigation and its delegation subtree', async t => {
  const gate = Promise.withResolvers<void>();
  const channel = delegatingChannel(scoutAdvance());
  const investigation = new Lane(
    () => one(createCall('c')),
    () => after(gate.promise, toolEvent(['end', '{"answer": "never"}'])),
  );
  const child = new Lane(() => after(gate.promise, toolEvent(['end', '{"answer": "never"}'])));
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-workflow-'));
  const servers = cleanup(t, dataDir);
  const first = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [fetchTool()],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new Routed(new Map([[SCOUT_MARKER, investigation], [DIG_MARKER, child]])),
  }) as AgentServer;
  servers.push(first);
  const sessionId = randomUUID();
  const session = first.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
  await session.submit('r1', '{}');
  await until(() => latest(journalLines(dataDir, session), 'conversation:child:').size === 1);
  await first.close();
  const resumed = new Routed(new Map([[SCOUT_MARKER, new Lane(() => one(toolEvent(['end', '{"answer": "late"}'])))]]));
  const reopened = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [fetchTool()],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: resumed,
  }) as AgentServer;
  servers.push(reopened);
  const restored = reopened.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
  assert.equal(restored.recover(), true);
  assert.deepEqual(await (await restored.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'late' } });
  const lines = journalLines(dataDir, restored);
  // 打断的调查以 result-unknown 收尾,其 child 子树随同一批次级联收束。
  const [oldChildKey, oldChild] = [...latest(lines, 'conversation:child:').entries()][0];
  assert.deepEqual([(oldChild as Recorded).status, (oldChild as Recorded).code], ['cancelled', 'result-unknown']);
  const interrupted = values(lines, 'workflow').find(revision =>
    ((revision.investigations as Record<string, Record<string, unknown>>).k as Recorded | undefined)?.code === 'result-unknown') as Record<string, unknown>;
  assert.ok(interrupted !== undefined);
  const final = values(lines, 'workflow').at(-1) as Record<string, unknown>;
  assert.deepEqual(final.investigations, {
    k: { conversationKey: 'conversation:investigation:k', status: 'completed', candidate: { answer: 'late' } },
  });
  // 重建的调查不复用旧 child:新 turn 没有未收尾子项,完成不再被 join 阻塞。
  assert.ok(seqOf(lines, oldChildKey, 'cancelled') < seqOf(lines, 'input:r1', 'completed'));
});

test('recovery pairs an admitted investigation wait and closes its subtree', async t => {
  const gate = Promise.withResolvers<void>();
  const channel = delegatingChannel(scoutAdvance());
  const investigation = new Lane(
    () => one(createCall('c')),
    () => one(toolEvent(['conversation_observe', '{"wait": true}'])),
  );
  const child = new Lane(() => after(gate.promise, toolEvent(['end', '{"answer": "never"}'])));
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-workflow-'));
  const servers = cleanup(t, dataDir);
  const first = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [fetchTool()],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new Routed(new Map([[SCOUT_MARKER, investigation], [DIG_MARKER, child]])),
  }) as AgentServer;
  servers.push(first);
  const sessionId = randomUUID();
  const session = first.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
  await session.submit('r1', '{}');
  await until(() => [...latest(journalLines(dataDir, session), 'call:').values()]
    .some(call => call.name === 'conversation_observe' && call.status === 'running'));
  await first.close();
  const resumed = new Routed(new Map([[SCOUT_MARKER, new Lane(() => one(toolEvent(['end', '{"answer": "late"}'])))]]));
  const reopened = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [fetchTool()],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: resumed,
  }) as AgentServer;
  servers.push(reopened);
  // 挂起等待的调查带未配对的协调调用重放:重建必须容忍已接纳的等待。
  const restored = reopened.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
  assert.equal(restored.view().status, 'accepted');
  assert.equal(restored.recover(), true);
  assert.deepEqual(await (await restored.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'late' } });
  const lines = journalLines(dataDir, restored);
  const observe = [...latest(lines, 'call:').values()].find(call => call.name === 'conversation_observe') as Recorded;
  assert.deepEqual([observe.status, (observe.error as Recorded).code], ['failed', 'result-unknown']);
  const [, childRecord] = [...latest(lines, 'conversation:child:').entries()][0];
  assert.deepEqual([(childRecord as Recorded).status, (childRecord as Recorded).code], ['cancelled', 'result-unknown']);
  const final = values(lines, 'workflow').at(-1) as Record<string, unknown>;
  assert.deepEqual(final.investigations, {
    k: { conversationKey: 'conversation:investigation:k', status: 'completed', candidate: { answer: 'late' } },
  });
});

test('workflow delegation declarations share the interactive validation', () => {
  const advance = (): void => undefined;
  const initial = (content: string): unknown => content;
  const execute = { configurations: { scout: { model: 'prov/text', instructions: 'x' } } };
  const delegated = defineWorkflowChannel({ name: 'flow', version: '1', execute, initial, advance, delegation: F7_DELEGATION });
  assert.equal(delegated.delegation?.maxGeneration, 1);
  assert.equal(delegated.delegation?.maxChildren, 2);
  assert.ok(delegated.delegation?.targets.dig.end !== undefined);
  assert.equal(defineWorkflowChannel({ name: 'flow', version: '1', execute, initial, advance }).delegation, undefined);
  const bad: unknown[] = [
    { maxGeneration: 1, targets: {} },
    { maxGeneration: 1, maxChildren: 0, targets: {} },
    { maxGeneration: 1, maxChildren: 1, targets: { dig: { model: 'prov/text', instructions: 'x' } } },
  ];
  for (const delegation of bad) {
    assert.throws(
      () => defineWorkflowChannel({ name: 'flow', version: '1', execute, initial, advance, delegation: delegation as DelegationInput }),
      (error: unknown) => error instanceof ServiceError && error.code === 'invalid-delegation',
    );
  }
  // 装配同样解析声明:未注册的 target 工具名拒绝整个 channel。
  const unknownTool = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute,
    initial,
    advance,
    delegation: { maxGeneration: 1, maxChildren: 1, targets: { dig: { model: 'prov/text', instructions: 'x', end: END_SCHEMA, tools: ['nope'] } } },
  });
  assert.throws(() => createAgentServer({
    dataDir: '.',
    channels: [unknownTool],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
  }) as AgentServer, (error: unknown) => isCode(error, 'invalid-channel'));
});
