/** Original request budget bases, persisted with actual native request batches. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineWorkflowChannel, defineLoopChannel, defineTool, ModelError } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ProviderModel } from '../src/definitions/provider.js';
import type { ModelMessage, ModelTool, ModelRequest, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import { buildRequest } from '../src/core/model/request.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { runAttempt } from '../src/core/model/attempt.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import type { CompactionRecord } from '../src/core/context/compaction.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';

type Server = ReturnType<typeof createAgentServer>;
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const model: ProviderModel = { id: 'text', wireModelId: 'wire-text', contextTokens: 6000, maxOutputTokens: 200 };
const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
const result = (text: string): ModelResult => ({ text, stop: 'stop' });
const call = (name: string, args = '{}'): ModelResult => ({ text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: args }] });
class Script implements ProviderProtocol {
  readonly sent: ModelRequest[] = [];
  inspect?: (request: ModelRequest) => void;
  constructor(private readonly outcomes: (ModelResult | ModelError)[]) {}
  async *stream(request: ModelRequest) {
    this.sent.push(structuredClone(request)); this.inspect?.(request);
    assert.equal(Object.hasOwn(request.payload, 'contextBudget'), false);
    const outcome = this.outcomes.shift(); assert.ok(outcome, 'unexpected dispatch');
    if (outcome instanceof ModelError) throw outcome;
    yield { type: 'result' as const, ...outcome };
  }
}
function workspace(t: TestContext, channel: Channel, protocol: ProviderProtocol, contextTokens = 6000, tools: ReturnType<typeof defineTool>[] = []) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-request-budget-')); const servers: Server[] = [];
  const sessionId = randomUUID();
  const open = (next = protocol, window = contextTokens) => {
    const server = createAgentServer({ dataDir, channels: [channel], registeredTools: tools,
      providers: [{ ...PROVIDER, models: [{ ...model, contextTokens: window }] }], authorize: () => true,
      resolveCredential: () => 'secret-must-not-persist', protocol: next }) as AgentServer;
    servers.push(server); return { server, session: server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL }) as Session };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { ...open(), open };
}
function requests(session: Session): Map<string, FrozenRequest> {
  // 片 4 hydrate：先翻转恢复窗口（一次公开读），再取与 dense 一致的逻辑记录。
  session.journal.snapshot();
  return new Map([...session.journal.records].filter(([id]) => id.startsWith('request:')).map(([id, value]) => [id.slice(8), value as FrozenRequest]));
}
function assertBasis(record: FrozenRequest, window = 6000) {
  assert.deepEqual(record.contextBudget, { contextTokens: window, estimatedInputTokens: estimateInputTokens(record), reservedOutputTokens: record.maxOutputTokens, headroomTokens: 0 });
}
async function complete(session: Session, id = 'r1', content = '界😀 material') {
  assert.equal((await (await session.submit(id, content)).wait()).status, 'completed'); await session.whenIdle();
}
function assertFirstBatches(session: Session) {
  for (const [ref, record] of requests(session)) {
    const first = session.journal.versions(`request:${ref}`)[0].value as FrozenRequest;
    assertBasis(first); assert.deepEqual(first.contextBudget, record.contextBudget);
  }
  assert.equal(readFileSync(session.journal.path, 'utf8').includes('secret-must-not-persist'), false);
}

for (const declared of [undefined, 99, 999]) {
  test(`buildRequest freezes effective O=${declared ?? 'model'} and actual Unicode/tool wire estimate`, () => {
    const binding = { ...model };
    const source = { model: 'prov/text', sampling: declared === undefined ? {} : { maxOutputTokens: declared } };
    const messages: ModelMessage[] = [{ role: 'system', content: '界😀"\\\n' },
      { role: 'assistant', content: 'answer', blocks: [{ type: 'reasoning', text: '理由界' }], toolCalls: [{ id: 'w', name: 'fetch', arguments: '{"字":"😀"}' }] },
      { role: 'tool', content: '结果😀', callId: 'w' }];
    const tools: ModelTool[] = [{ name: 'fetch', description: '读取😀', parameters: { type: 'object', properties: { 字: { type: 'string' } } } }];
    const frozen = buildRequest(source, { provider: PROVIDER, entry: binding }, messages, { origin: 'interactive-turn', purpose: 'answer', owner: { submissionId: 'r1' } }, tools).record;
    const original = structuredClone(frozen); assertBasis(frozen);
    const wireInput = { messages: [
      { role: 'system', content: '界😀"\\\n' },
      { role: 'assistant', content: 'answer', reasoning_content: '理由界', tool_calls: [{ id: 'w', type: 'function', function: { name: 'fetch', arguments: '{"字":"😀"}' } }] },
      { role: 'tool', tool_call_id: 'w', content: '结果😀' },
    ], tools: [{ type: 'function', function: { name: tools[0].name, description: tools[0].description, parameters: tools[0].parameters } }] };
    assert.equal(frozen.contextBudget!.estimatedInputTokens, Math.ceil(Buffer.byteLength(JSON.stringify(wireInput), 'utf8') / 3));
    assert.equal(frozen.contextBudget!.reservedOutputTokens, Math.min(declared ?? 200, 200));
    const noTools = buildRequest(source, { provider: PROVIDER, entry: binding }, messages, { origin: 'generation', purpose: 'answer', owner: { submissionId: 'r1' } }).record;
    assert.ok(frozen.contextBudget!.estimatedInputTokens > noTools.contextBudget!.estimatedInputTokens);
    messages[0].content = 'changed'; tools[0].description = 'changed'; binding.contextTokens = 1; binding.maxOutputTokens = 1; source.sampling.maxOutputTokens = 1;
    assert.deepEqual(frozen, original);
  });
}

test('retrying one frozen request retains its exact basis and sends no private metadata', async () => {
  const record = buildRequest({ model: 'prov/text', sampling: {} }, { provider: PROVIDER, entry: model }, [{ role: 'user', content: '原😀' }], { origin: 'generation', purpose: 'answer', owner: { submissionId: 'r1' } }).record;
  const before = structuredClone(record);
  const protocol = new Script([new ModelError('transport', true), result('done')]);
  const bounds = { signal: new AbortController().signal };
  await assert.rejects(runAttempt(protocol, PROVIDER, record, 'secret', bounds), ModelError);
  await runAttempt(protocol, PROVIDER, record, 'secret', bounds);
  assert.deepEqual(record, before); assert.deepEqual(protocol.sent[0].payload, protocol.sent[1].payload);
});

for (const kind of ['generation', 'interactive', 'workflow', 'loop'] as const) {
  test(`real ${kind} request first batch carries its basis and wire payload excludes it`, async t => {
    const config = { model: 'prov/text', instructions: 'Original 界😀', sampling: { maxOutputTokens: 91 }, tools: [], end: END };
    const channel = kind === 'generation' ? defineGenerationChannel({ name: kind, version: '1', model: config.model, instructions: config.instructions, sampling: config.sampling })
      : kind === 'interactive' ? defineInteractiveChannel({ name: kind, version: '1', model: config.model, instructions: config.instructions, sampling: config.sampling })
      : kind === 'workflow' ? defineWorkflowChannel({ name: kind, version: '1', execute: { configurations: { direct: { model: config.model, instructions: config.instructions, sampling: config.sampling } } }, initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.request('direct', 'direct', '界😀')) })
      : defineLoopChannel({ name: kind, version: '1', intervalMs: 3600000, execute: { configurations: { probe: config } }, initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', '界😀')) });
    const protocol = new Script([kind === 'loop' ? call('end', '{"answer":"done"}') : result('done')]);
    const space = workspace(t, channel, protocol);
    protocol.inspect = request => {
      const committed = [...requests(space.session).values()].find(record => record.messages[0].content === request.payload.messages[0].content)!;
      assert.ok(committed); assertBasis(committed); assert.equal(committed.contextBudget!.reservedOutputTokens, 91);
      assert.deepEqual(space.session.journal.versions(`request:${[...requests(space.session)].find(([, record]) => record === committed)![0]}`)[0].value, committed);
    };
    await complete(space.session); assertFirstBatches(space.session); assert.equal(protocol.sent.length, 1);
    const original = requests(space.session); const before = readFileSync(space.session.journal.path);
    await space.server.close(); const coldProtocol = new FakeProtocol(); const cold = space.open(coldProtocol, 9000);
    assert.deepEqual(requests(cold.session), original); assert.deepEqual(readFileSync(cold.session.journal.path), before); assert.equal(coldProtocol.calls, 0);
  });
}

for (const kind of ['interactive', 'workflow', 'loop'] as const) {
  test(`real ${kind} compaction independently freezes source, summary and replacement including summary retry`, async t => {
    const fetch = defineTool({ name: 'fetch', description: 'Fetch 界😀', parameters: { type: 'object' }, execute: () => 'x'.repeat(6000), toModel: value => value });
    const common = { name: kind, version: '1', execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe briefly.', tools: ['fetch'], end: END } } }, initial: () => ({}), advance: async (_p: unknown, ctx: import('../src/index.js').WorkflowContext) => ctx.finish(await ctx.investigate('probe', 'probe', 'Original material.')) };
    const channel = kind === 'interactive' ? defineInteractiveChannel({ name: kind, version: '1', model: 'prov/text', instructions: 'Chat briefly.' })
      : kind === 'workflow' ? defineWorkflowChannel(common) : defineLoopChannel({ ...common, intervalMs: 3600000 });
    const outcomes = kind === 'interactive' ? [result('a'.repeat(12000)), new ModelError('transport', true), result(summary), result('done')]
      : [call('fetch'), call('fetch'), call('fetch'), new ModelError('transport', true), result(summary), call('end', '{"answer":"done"}')];
    const protocol = new Script(outcomes); const space = workspace(t, channel, protocol, 6000, [fetch]);
    if (kind === 'interactive') { await complete(space.session, 'first', 'q1'); await complete(space.session, 'second', 'u'.repeat(6000)); }
    else await complete(space.session);
    const fact = [...space.session.journal.records].find(([id]) => id.startsWith('compaction:'))![1] as CompactionRecord;
    assert.ok(fact.replacement); const saved = requests(space.session);
    const source = saved.get(fact.source)!; const summarizing = saved.get(fact.summary)!; const replacement = saved.get(fact.replacement)!;
    for (const record of [source, summarizing, replacement]) assertBasis(record);
    assert.ok(source.modelBindingHash);
    assert.equal(summarizing.modelBindingHash, source.modelBindingHash);
    assert.equal(replacement.modelBindingHash, source.modelBindingHash);
    assert.notEqual(source.contextBudget!.estimatedInputTokens, replacement.contextBudget!.estimatedInputTokens);
    assert.ok(replacement.contextBudget!.estimatedInputTokens < source.contextBudget!.estimatedInputTokens);
    assert.deepEqual({ ...replacement.contextBudget, estimatedInputTokens: 0 }, { ...source.contextBudget, estimatedInputTokens: 0 });
    const sourceVersions = space.session.journal.versions(`request:${fact.source}`);
    assert.deepEqual((sourceVersions[0].value as FrozenRequest).contextBudget, source.contextBudget);
    assert.equal(source.compactionAttempted, true);
    const summarySends = protocol.sent.filter(request => request.payload.messages[0].content === summarizing.messages[0].content && request.payload.tools === undefined);
    assert.equal(summarySends.length, 2); assert.deepEqual(summarySends[0].payload, summarySends[1].payload);
    assertFirstBatches(space.session);
  });
}

test('old legal request without basis remains absent after cold open under a new model catalog', async t => {
  const channel = defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Main.' });
  const space = workspace(t, channel, new FakeProtocol()); await complete(space.session);
  const file = space.session.journal.path; await space.server.close();
  const rows = readFileSync(file, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line));
  for (const row of rows) for (const change of row.changes) if (change.id.startsWith('request:')) delete change.value.contextBudget;
  writeFileSync(file, rows.map(row => JSON.stringify(row)).join('\n') + '\n'); const before = readFileSync(file);
  const protocol = new FakeProtocol(); const cold = space.open(protocol, 12000);
  assert.ok([...requests(cold.session).values()].every(record => !Object.hasOwn(record, 'contextBudget')));
  assert.deepEqual(readFileSync(file), before); assert.equal(protocol.calls, 0);
});

test('real oversized request append publishes no request basis or model dispatch', async t => {
  const channel = defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'x'.repeat(1100000) });
  const protocol = new FakeProtocol(); const { session } = workspace(t, channel, protocol, 1000000);
  const submission = await session.submit('r1', 'go'); assert.deepEqual(await submission.wait(), { status: 'failed', code: 'record-too-large' });
  await session.whenIdle(); assert.equal(requests(session).size, 0); assert.equal(protocol.calls, 0);
  assert.equal(readFileSync(session.journal.path, 'utf8').includes('contextBudget'), false);
});
