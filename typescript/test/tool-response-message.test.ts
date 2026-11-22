/** Adopted dispatch bodies travel through the original shared tool declaration. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineLoopChannel, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ContentBlock, ModelEvent, ModelRequest, ModelResult, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import { chatCompletions, estimateInputTokens } from '../src/llm/protocol.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import { checkPairing } from '../src/core/conversation/conversation.js';
import { dispatchAttempt } from '../src/core/execution/dispatch.js';
import type { FailurePolicy } from '../src/core/execution/dispatch.js';
import { buildRequest } from '../src/core/model/request.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { runToolBatch } from '../src/core/tool/batch.js';
import type { ToolChain, ToolCleanup } from '../src/core/tool/batch.js';
import { assistantToolCallsMessage } from '../src/core/tool/records.js';
import type { ToolBatchResponse } from '../src/core/tool/records.js';
import { effectiveTools } from '../src/core/tool/registry.js';
import type { Change } from '../src/storage/journal.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
// This fixture declares its actual model window up front; existing budget thresholds are unchanged.
const provider = { ...PROVIDER, models: [{ id: 'text', contextTokens: 1_000_000, maxOutputTokens: 200_000 }] };
const call = (name = 'work', args = '{ "q": "雪\\n" }', id = 'wire-call'): ModelToolCall => ({ id, name, arguments: args });
function response(calls = [call()], large = false): ModelResult {
  const blocks: ContentBlock[] = [
    { type: 'reasoning', text: 'why🙂\\\n"' }, { type: 'reasoning', text: '' },
    { type: 'text', text: '' }, { type: 'text', text: large ? '雪🙂"\\\n'.repeat(32_000) : '雪🙂"\\\n' },
    { type: 'text', text: 'e\u0301終' }, { type: 'reasoning', text: 'after' },
  ];
  return { text: blocks.filter(block => block.type === 'text').map(block => block.text).join(''), blocks, stop: 'tools', toolCalls: calls };
}
function object(value: unknown): Record<string, unknown> {
  assert.ok(value !== null && typeof value === 'object' && !Array.isArray(value)); return value as Record<string, unknown>;
}
function entries(session: Session, prefix: string): [string, Record<string, unknown>][] {
  return [...session.journal.records].filter(([key]) => key.startsWith(prefix)).map(([key, value]) => [key, object(value)]);
}
function declarations(session: Session): [string, ConversationMessage][] {
  return entries(session, 'message:').filter(([, value]) => Array.isArray(value.toolCalls)) as [string, ConversationMessage][];
}
function rows(session: Session): { seq: number; changes: Change[] }[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => {
    assert.ok(Buffer.byteLength(line + '\n') < MAX_RECORD_BYTES); return JSON.parse(line);
  });
}
function workspace(t: TestContext, channel: Channel, protocol: ProviderProtocol, tools: ToolDefinition[] = [], authorize: Authorize = () => true) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-response-'));
  const servers: ReturnType<typeof createAgentServer>[] = []; const sessionId = randomUUID();
  const open = () => {
    const server = createAgentServer({ dataDir, channels: [channel], providers: [provider], registeredTools: tools,
      authorize, resolveCredential: () => 'secret', protocol }) as AgentServer; servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL }) };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { ...open(), open };
}
function tool(replay: 'safe' | 'unsafe' = 'safe', execute: () => unknown = () => ({ ok: true })) {
  return defineTool({ name: 'work', description: 'Work.', parameters: { type: 'object' }, sources: ['original'], replay, execute });
}
const chat = (limits = {}) => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['work'], limits });
async function complete(session: Session) {
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed'); await session.whenIdle();
}
function assertBody(message: ConversationMessage, result: ModelResult, ref: string) {
  assert.equal(message.content, result.text); assert.deepEqual(message.blocks, result.blocks); assert.equal(message.responseRef, ref);
}
function assertDeclaration(session: Session, key: string, message: ConversationMessage, result: ModelResult) {
  const ref = message.responseRef; assert.equal(typeof ref, 'string');
  const request = object(session.journal.records.get(`request:${ref}`));
  assert.deepEqual(request.result, { text: result.text, blocks: result.blocks, stop: result.stop });
  assertBody(message, result, ref!);
  const owner = object(request.owner); assert.equal(message.turnId, owner.turnId); assert.equal(message.requestId, owner.submissionId);
  const source = object(request.historySource);
  assert.equal(key, source.conversationKey === 'conversation' ? `message:${message.index}` : `message:${source.conversationId}:${message.index}`);
  assert.equal(message.toolCalls?.length, result.toolCalls?.length);
  for (const [at, entry] of message.toolCalls!.entries()) {
    assert.deepEqual({ id: entry.id, name: entry.name, arguments: entry.arguments }, result.toolCalls![at]);
    const record = object(session.journal.records.get(`call:${entry.callRef}`));
    assert.equal(record.rawArguments, entry.arguments);
    const receipts = entries(session, 'message:').filter(([, value]) => value.role === 'tool' && value.callRef === entry.callRef);
    assert.equal(receipts.length, 1); assert.equal(receipts[0][1].name, entry.name);
  }
  const physical = rows(session).flatMap(row => row.changes).filter(change => change.id === key);
  assert.equal(physical.length, 1); assert.equal(Object.hasOwn(object(physical[0].value), 'content'), false);
  assert.equal(Object.hasOwn(object(physical[0].value), 'blocks'), false);
}

function memoryChain(t: TestContext, definitions = effectiveTools(['work'], new Map([['work', tool()]]))) {
  const artifactsDir = mkdtempSync(join(tmpdir(), 'solaris-tool-chain-'));
  t.after(() => rmSync(artifactsDir, { recursive: true, force: true }));
  const records = new Map<string, unknown>(); const messages: ConversationMessage[] = []; const batches: Change[][] = [];
  const chain: ToolChain = { definitions, registry: definitions, artifactsDir, records, turnId: 'turn', requestId: 'input',
    trackTool: () => () => {}, messages: () => messages, artifactMessages: () => messages, authorize: () => true, settle: () => {},
    commit: changes => { batches.push([...changes]); for (const change of changes) { records.set(change.id, change.value); if (change.id.startsWith('message:')) messages.push(change.value as ConversationMessage); } },
  };
  return { chain, messages, records, batches };
}

test('pure declaration clones every ordered block and only explicit references carry a body', () => {
  const original = { ...response(), responseRef: 'actual' }; const before = structuredClone(original);
  const calls = [{ ...call(), callRef: 'local-call' }];
  const message = assistantToolCallsMessage(2, calls, 'time', 'input', 'turn', original);
  assertBody(message, original, 'actual'); assert.deepEqual(message.toolCalls, calls);
  assert.notEqual(message.blocks, original.blocks); assert.notEqual(message.blocks![0], original.blocks![0]);
  message.blocks![0].text = 'changed'; assert.deepEqual(original, before);
  for (const result of [undefined, response()]) {
    const legacy = assistantToolCallsMessage(2, calls, 'time', 'input', 'turn', result);
    assert.equal(legacy.content, ''); assert.equal(Object.hasOwn(legacy, 'blocks'), false); assert.equal(Object.hasOwn(legacy, 'responseRef'), false);
  }
});

test('controlled record refusal through real dispatch preserves late pairing without body or forged reference', async t => {
  const source = { type: 'result', ...response(), responseRef: 'provider-forgery' } satisfies ModelEvent & { responseRef: string };
  const before = structuredClone(source);
  const request = buildRequest({ model: 'prov/text', sampling: {} }, { provider, entry: provider.models[0] }, [{ role: 'user', content: 'go' }], {
    origin: 'interactive-turn', purpose: 'answer', owner: { submissionId: 'input', turnId: 'turn', conversationKey: 'conversation' },
  });
  const statuses: string[] = [];
  const policy: FailurePolicy = { recordsUnsent: true, keepsCause: true, deadlineFirst: false, settlesUnknown: false,
    fail: code => assert.fail(code), cancel: () => assert.fail('unexpected cancel') };
  const result = await dispatchAttempt({ requestRef: request.ref, request: request.record, provider, protocol: { async *stream() { yield source; } },
    signal: new AbortController().signal, deadlineAt: undefined, secret: () => 'secret', authorizeSources: () => {},
    record: attempt => { statuses.push(attempt.status); return attempt.status === 'pending'; } }, policy);
  assert.ok(result); assert.equal(Object.hasOwn(result, 'responseRef'), false);
  const h = memoryChain(t); await runToolBatch(h.chain, new AbortController().signal, result.toolCalls!, 0, result);
  assert.deepEqual(statuses, ['pending', 'succeeded']); assert.equal(h.messages[0].content, '');
  assert.equal(Object.hasOwn(h.messages[0], 'blocks'), false); assert.equal(Object.hasOwn(h.messages[0], 'responseRef'), false);
  checkPairing(h.messages); assert.deepEqual(source, before);
});

for (const large of [false, true]) test(`${large ? '300KB' : 'mixed empty/adjacent'} public interactive declaration freezes exact identity/body and actual adapter wire`, async t => {
  const first = response(undefined, large); const original = structuredClone(first);
  if (large) assert.ok(Buffer.byteLength(first.text) >= 300_000);
  const sent: ModelRequest[] = []; const wires: Record<string, unknown>[] = []; const accesses: Access[] = [];
  let decision: boolean | null = true; let materialDecision: boolean | null = true; let reads = false;
  t.mock.method(globalThis, 'fetch', async (_url: unknown, init: RequestInit) => {
    wires.push(JSON.parse(String(init.body)) as Record<string, unknown>);
    return new Response('data: {"choices":[{"index":0,"delta":{"content":"done"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n', { headers: { 'content-type': 'text/event-stream' } });
  });
  const protocol: ProviderProtocol = { async *stream(request, signal) {
    sent.push(structuredClone(request));
    if (sent.length === 1) yield { type: 'result', ...first, responseRef: 'provider-forgery' } as ModelEvent;
    else yield* chatCompletions.stream(request, signal);
  } };
  const h = workspace(t, chat(), protocol, [tool()], access => {
    if (reads) accesses.push(structuredClone(access));
    return access.model ? decision : access.action === 'read' && access.tool ? materialDecision : true;
  });
  await complete(h.session); assert.equal(sent.length, 2); assert.equal(wires.length, 1);
  const [[key, message]] = declarations(h.session); assertDeclaration(h.session, key, message, original);
  assert.notEqual(message.responseRef, 'provider-forgery');
  const frozen = entries(h.session, 'request:').find(([, value]) => (value.messages as unknown[]).some(item => object(item).responseRef === message.responseRef));
  assert.ok(frozen); const record = frozen[1] as unknown as FrozenRequest;
  assert.deepEqual(record.messages.find(item => object(item).responseRef === message.responseRef), message);
  assert.deepEqual(sent[1].payload.messages.find(item => object(item).responseRef === message.responseRef), message);
  const physical = rows(h.session).flatMap(row => row.changes).find(change => change.id === frozen[0]); assert.ok(physical);
  const nested = (object(physical.value).messages as unknown[]).find(item => object(item).responseRef === message.responseRef);
  assert.ok(nested); assert.equal(Object.hasOwn(object(nested), 'content'), false); assert.equal(Object.hasOwn(object(nested), 'blocks'), false);
  const wire = wires[0]; const wireAssistant = (wire.messages as Record<string, unknown>[]).find(item => item.role === 'assistant')!;
  assert.deepEqual(wireAssistant, { role: 'assistant', content: original.text,
    reasoning_content: original.blocks!.filter(block => block.type === 'reasoning').map(block => block.text).join(''),
    tool_calls: [{ id: 'wire-call', type: 'function', function: { name: 'work', arguments: call().arguments } }],
  });
  const actualInput = { messages: wire.messages, tools: wire.tools };
  const estimate = Math.ceil(Buffer.byteLength(JSON.stringify(actualInput)) / 3);
  assert.equal(estimateInputTokens(sent[1].payload), estimate); assert.equal(record.contextBudget!.estimatedInputTokens, estimate);
  assert.ok(estimate < record.contextBudget!.contextTokens - record.contextBudget!.reservedOutputTokens);
  if (large) {
    const artifacts = readdirSync(h.session.journal.path.replace(/\.jsonl$/, '.artifacts'));
    assert.equal(artifacts.length, 1, 'only the canonical response blocks need an artifact');
    const physicalRequests = rows(h.session).flatMap(row => row.changes).filter(change => change.id.startsWith('request:'));
    assert.equal(physicalRequests.filter(change => object(change.value).resultBody !== undefined).length, 1);
  }
  const snapshot = h.session.journal.snapshot(); const seq = h.session.journal.seq; const bytes = readFileSync(h.session.journal.path);
  const ref = message.responseRef!; reads = true;
  assert.deepEqual(h.session.response(ref).blocks, original.blocks); assert.ok(accesses.some(access => access.model === 'prov/text'));
  decision = false; assert.throws(() => h.session.response(ref), error => error instanceof ServiceError && error.code === 'forbidden');
  decision = null; assert.throws(() => h.session.response(ref), error => error instanceof ServiceError && error.code === 'authorization-unavailable');
  decision = true;
  const nextRef = frozen[0].slice('request:'.length);
  assert.equal(h.session.response(nextRef).text, 'done');
  assert.ok(accesses.some(access => access.tool?.name === 'work' && access.action === 'read'));
  materialDecision = false; assert.throws(() => h.session.response(nextRef), error => error instanceof ServiceError && error.code === 'forbidden');
  materialDecision = null; assert.throws(() => h.session.response(nextRef), error => error instanceof ServiceError && error.code === 'authorization-unavailable');
  materialDecision = true;
  assert.equal(h.session.journal.seq, seq); assert.deepEqual(readFileSync(h.session.journal.path), bytes);
  await h.server.close(); const cold = h.open();
  assert.deepEqual(cold.session.journal.snapshot(), snapshot); assertBody(declarations(cold.session)[0][1], original, ref);
  assert.deepEqual(cold.session.response(ref).blocks, original.blocks);
  decision = false; assert.throws(() => cold.session.response(ref), error => error instanceof ServiceError && error.code === 'forbidden');
  decision = null; assert.throws(() => cold.session.response(ref), error => error instanceof ServiceError && error.code === 'authorization-unavailable');
  decision = true; assert.equal(cold.session.response(nextRef).text, 'done');
  materialDecision = false; assert.throws(() => cold.session.response(nextRef), error => error instanceof ServiceError && error.code === 'forbidden');
  materialDecision = null; assert.throws(() => cold.session.response(nextRef), error => error instanceof ServiceError && error.code === 'authorization-unavailable');
  assert.equal(sent.length, 2); assert.deepEqual(readFileSync(cold.session.journal.path), bytes); assert.deepEqual(first, original);
});

test('safe/unsafe/parallel/end public paths retain original declaration commit boundaries and pairing', async t => {
  for (const mode of ['safe', 'unsafe', 'parallel', 'end'] as const) await t.test(mode, async child => {
    const calls = mode === 'end' ? [call('end', '{"answer":"done"}')] : [call(), call('work', '{}', 'wire-second')];
    const result = response(calls); let count = 0; let session: Session;
    const protocol: ProviderProtocol = { async *stream() { yield ++count === 1 ? { type: 'result', ...result } : { type: 'result', text: 'done', stop: 'stop' }; } };
    let entered = 0;
    const h = workspace(child, chat(mode === 'parallel' ? { maxConcurrentTools: 2 } : {}), protocol, [tool(mode === 'unsafe' ? 'unsafe' : 'safe', () => {
      entered++; const declared = declarations(session);
      assert.equal(declared.length, 1, 'the declaration commits before the host callback');
      if (mode === 'parallel') {
        for (const entry of declared[0][1].toolCalls!) { const facts = object(session.journal.records.get(`call:${entry.callRef}`)); assert.equal(facts.status, 'running'); assert.equal(facts.dispatchStarted, true); }
      }
      if (mode === 'safe') {
        const entries = declared[0][1].toolCalls!;
        const first = object(session.journal.records.get(`call:${entries[0].callRef}`));
        const second = object(session.journal.records.get(`call:${entries[1].callRef}`));
        assert.equal(first.status, 'running');
        assert.equal(first.dispatchStarted, undefined);
        assert.equal(second.dispatchStarted, false);
      }
      return { ok: true };
    })]); session = h.session;
    await complete(session); const [[key, message]] = declarations(session); assertDeclaration(session, key, message, result);
    assert.equal(entered, mode === 'end' ? 0 : 2);
    const declarationBatch = rows(session).find(row => row.changes.some(change => change.id === key))!;
    const facts = declarationBatch.changes.filter(change => change.id.startsWith('call:')).map(change => object(change.value));
    assert.equal(facts.length, calls.length);
    if (mode === 'safe') {
      assert.equal(facts[0].status, 'running');
      assert.equal(facts[1].dispatchStarted, false);
      assert.equal(declarationBatch.changes.filter(change => change.id.startsWith('message:')).length, 1, 'receipts follow the entry commit');
    } else if (mode === 'end') {
      const terminal = object([...session.journal.records.values()].find(value => object(value).name === 'end'));
      assert.equal(terminal.status, 'not-executed');
      assert.equal(object(terminal.error).code, 'tool-not-allowed');
      const receipt = entries(session, 'message:').filter(([, value]) => value.role === 'tool' && value.callRef === terminal.callRef);
      assert.equal(receipt.length, 1);
      assert.ok(message.index < Number(receipt[0][1].index));
    } else {
      assert.ok(facts.every(fact => fact.status === 'running'));
      if (mode === 'parallel') assert.ok(facts.every(fact => fact.dispatchStarted === false));
    }
  });
});

test('real workflow and loop investigations pass their actual response reference to the shared producer', async t => {
  for (const kind of ['workflow', 'loop'] as const) await t.test(kind, async child => {
    const outcomes = [response(), response([call('end', '{"answer":"done"}', 'end-call')])]; const sent: ModelRequest[] = [];
    const protocol: ProviderProtocol = { async *stream(request) { sent.push(structuredClone(request)); const result = outcomes[sent.length - 1]; assert.ok(result); yield { type: 'result', ...result }; } };
    const configuration = { model: 'prov/text', instructions: 'Investigate.', tools: ['work'], end: END };
    const common = { name: 'flow', version: '1', execute: { configurations: { probe: configuration } }, initial: (content: string) => content,
      advance: async (_progress: unknown, ctx: import('../src/index.js').WorkflowContext) => { ctx.finish(await ctx.investigate('k', 'probe', 'go')); } };
    const channel = kind === 'loop' ? defineLoopChannel({ ...common, intervalMs: 3_600_000 }) : defineWorkflowChannel(common);
    const h = workspace(child, channel, protocol, [tool()]); await complete(h.session);
    const all = declarations(h.session); assert.equal(all.length, 2);
    all.forEach(([key, message], at) => assertDeclaration(h.session, key, message, outcomes[at]));
    assert.deepEqual(sent[1].payload.messages.find(message => object(message).responseRef === all[0][1].responseRef), all[0][1]);
    assert.ok(entries(h.session, 'request:').every(([, value]) => value.origin === (kind === 'loop' ? 'loop-round' : 'investigation')));
    const snapshot = h.session.journal.snapshot(); await h.server.close(); assert.deepEqual(h.open().session.journal.snapshot(), snapshot); assert.equal(sent.length, 2);
  });
});

test('real coordination and child paths preserve each own adopted body and freeze the child original identity', async t => {
  const parent = response([call('conversation_create', '{"key":"child","target":"probe","material":"go"}')]);
  const childResults = [response(), response([call('end', '{"answer":"done"}', 'end-child')])];
  let parentCalls = 0; let childCalls = 0; const childSent: ModelRequest[] = [];
  const protocol: ProviderProtocol = { async *stream(request) {
    if (request.payload.messages[0].content.includes('Child marker.')) { childSent.push(structuredClone(request)); yield { type: 'result', ...childResults[childCalls++] }; }
    else yield ++parentCalls === 1 ? { type: 'result', ...parent } : { type: 'result', text: 'done', stop: 'stop' };
  } };
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['work'],
    delegation: { maxGeneration: 1, maxChildren: 1, targets: { probe: { model: 'prov/text', instructions: 'Child marker.', tools: ['work'], end: END } } } });
  const h = workspace(t, channel, protocol, [tool()]); await complete(h.session);
  const all = declarations(h.session); assert.equal(all.length, 3); assert.equal(parentCalls, 2); assert.equal(childCalls, 2);
  const main = all.find(([key]) => /^message:\d+$/.test(key))!; assertDeclaration(h.session, ...main, parent);
  const descendants = all.filter(([key]) => key !== main[0]); descendants.forEach(([key, message], at) => assertDeclaration(h.session, key, message, childResults[at]));
  assert.deepEqual(childSent[1].payload.messages.find(message => object(message).responseRef === descendants[0][1].responseRef), descendants[0][1]);
  const declarationRow = rows(h.session).find(row => row.changes.some(change => change.id === main[0]))!;
  assert.ok(declarationRow.changes.some(change => change.id.startsWith('call:') && object(change.value).status === 'running'));
  const snapshot = h.session.journal.snapshot(); await h.server.close(); assert.deepEqual(h.open().session.journal.snapshot(), snapshot);
});

test('controlled rejected dispatch commit has zero mirror/handler and revoked cleanup retains the fixed declaration', async t => {
  const result: ToolBatchResponse = { ...response([call(), call('work', '{}', 'later')]), responseRef: 'actual' };
  let executed = 0; const definitions = effectiveTools(['work'], new Map([['work', tool('unsafe', () => { executed++; return 1; })]]));
  const h = memoryChain(t, definitions); h.chain.commit = () => { throw new ServiceError('storage-failed', 503); };
  await assert.rejects(runToolBatch(h.chain, new AbortController().signal, result.toolCalls!, 0, result), error => error instanceof ServiceError && error.code === 'storage-failed');
  assert.equal(executed, 0); assert.equal(h.records.size, 0); assert.equal(h.messages.length, 0);
  const gate = new AbortController(); let cleanup: ToolCleanup | undefined; let open = true;
  const safe = tool('safe', () => { executed++; open = false; gate.abort(); return 1; });
  const second = memoryChain(t, effectiveTools(['work'], new Map([['work', safe]])));
  second.chain.dispatchOpen = () => open; second.chain.qualify = () => {}; second.chain.cleanup = batch => { cleanup = batch; };
  await runToolBatch(second.chain, gate.signal, result.toolCalls!, 0, result);
  assert.equal(executed, 1); assert.ok(cleanup); assert.equal(cleanup.entered.size, 1);
  assertBody(cleanup.declaration.value as ConversationMessage, result, 'actual');
  assert.equal(second.batches.filter(batch => batch.some(change => change.id.startsWith('message:') && object(change.value).toolCalls !== undefined)).length, 1);
  checkPairing(second.messages); assert.equal(second.messages[0], cleanup.declaration.value);
});
