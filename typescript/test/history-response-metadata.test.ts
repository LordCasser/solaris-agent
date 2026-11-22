/** Frozen assistant references retain source identity while the endpoint sees only wire fields. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { buildInteractiveMessages } from '../src/core/context/messages.js';
import { sourceMessages } from '../src/core/context/compaction.js';
import { buildRequest } from '../src/core/model/request.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import { chatCompletions, estimateInputTokens } from '../src/llm/protocol.js';
import type { ContentBlock, ModelPayload, ModelRequest, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import { captureHistory, readContext } from '../src/session/history.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const CONTENT = '汉🙂"\\\nanswer';
/** Code points, matching Python `text[:n]`. A UTF-16 `slice` would split 🙂. */
function codePointSlice(text: string, start: number, end?: number): string {
  return Array.from(text).slice(start, end).join('');
}
function blocks(text = CONTENT): ContentBlock[] {
  return [{ type: 'reasoning', text: 'why🙂' }, { type: 'text', text: '' }, { type: 'text', text: codePointSlice(text, 0, 2) },
    { type: 'reasoning', text: '' }, { type: 'reasoning', text: 'then' }, { type: 'text', text: codePointSlice(text, 2) }];
}
function assistant() {
  return { index: 7, role: 'assistant' as const, content: CONTENT, blocks: blocks(), turnId: 'old-turn', requestId: 'old-input',
    createdAt: 'original-time', responseRef: 'old-response', conversationId: 'saved:cid', source: { path: 'message:saved:cid:7' },
    toolCalls: [{ callRef: 'internal-call', id: 'provider-id', name: 'fetch', arguments: '{"q":"雪\\n"}', custom: { keep: true } }],
    unknown: { null: null, false: false, number: 1.5, array: [null, true, 'opaque', { role: 'assistant', responseRef: 'business-ref', blocks: 'business JSON' }] } };
}
const model = { id: 'text', contextTokens: 10000, maxOutputTokens: 200 };
function freeze(messages: ModelPayload['messages']) {
  return buildRequest({ model: 'prov/text', sampling: {} }, { provider: PROVIDER, entry: model }, messages,
    { origin: 'interactive-turn', purpose: 'answer', owner: { submissionId: 'new-input', turnId: 'new-turn', conversationKey: 'conversation' } }).record;
}
function sse(text = 'next answer'): Response {
  const frame = { choices: [{ index: 0, delta: { content: text }, finish_reason: 'stop' }] };
  return new Response(`data: ${JSON.stringify(frame)}\n\ndata: [DONE]\n\n`, { headers: { 'content-type': 'text/event-stream' } });
}

test('explicit assistant reference preserves the complete old JSON identity, body and tool metadata', () => {
  const source = assistant(); const before = structuredClone(source);
  const projected = buildInteractiveMessages([source]);
  assert.deepEqual(projected, [before]); assert.deepEqual(source, before);
  const frozen = freeze(projected);
  assert.deepEqual(frozen.messages, [before]);
  assert.equal(frozen.owner.turnId, 'new-turn');
  assert.equal((frozen.messages[0] as typeof source).turnId, 'old-turn');
  projected[0].content = 'projection changed'; source.content = 'source changed';
  assert.deepEqual(frozen.messages, [before]);
  for (const optional of ['requestId', 'toolCalls'] as const) {
    const without = { ...assistant() }; delete without[optional];
    assert.deepEqual(buildInteractiveMessages([without]), [without]);
  }
});

test('referenced metadata, ordered blocks and tool pairs are deep clones in both directions and between builds', () => {
  const source = assistant(); const before = structuredClone(source);
  const first = buildInteractiveMessages([source])[0] as typeof source;
  const second = buildInteractiveMessages([source])[0] as typeof source;
  first.blocks[0].text = 'changed'; first.toolCalls[0].callRef = 'changed'; first.toolCalls[0].custom.keep = false;
  first.source.path = 'changed'; first.unknown.array.push('changed');
  const nested = first.unknown.array[3]; assert.ok(nested && typeof nested === 'object'); nested.responseRef = 'changed';
  assert.deepEqual(source, before); assert.deepEqual(second, before);
  source.blocks.at(-1)!.text = 'source changed'; source.toolCalls[0].id = 'source changed';
  source.unknown.array.push('source changed'); source.source.path = 'source changed';
  const originalNested = source.unknown.array[3]; assert.ok(originalNested && typeof originalNested === 'object'); originalNested.blocks = 'source changed';
  assert.deepEqual(second, before);
});

test('unreferenced assistants keep the existing projection plus independent explicit ordered or empty blocks', () => {
  const { responseRef: _responseRef, ...source } = assistant();
  const expectedCalls = [{ id: 'provider-id', name: 'fetch', arguments: source.toolCalls[0].arguments }];
  const projected = buildInteractiveMessages([source]);
  assert.deepEqual(projected, [{ role: 'assistant', content: CONTENT, blocks: blocks(), toolCalls: expectedCalls }]);
  const message = projected[0]; assert.equal(message.role, 'assistant');
  message.blocks![0].text = 'changed'; assert.deepEqual(source.blocks, blocks());
  source.blocks[1].text = 'source changed'; assert.equal(message.blocks![1].text, '');
  for (const body of [[], [{ type: 'reasoning' as const, text: '' }], [{ type: 'reasoning' as const, text: 'only reasoning' }]]) {
    const message = { role: 'assistant' as const, content: '', blocks: body };
    assert.deepEqual(buildInteractiveMessages([message]), [{ role: 'assistant', content: '', blocks: body }]);
  }
});

test('legacy messages have the exact old shape and other roles keep ordered provider pairing', () => {
  const source = assistant(); const { responseRef: _responseRef, blocks: _blocks, ...legacy } = source;
  const prefix = { role: 'system' as const, content: 'prefix', index: 0, createdAt: 'saved' };
  const user = { role: 'user' as const, content: 'question', index: 1, responseRef: 'opaque' };
  const receipt = { role: 'tool' as const, content: 'receipt', callRef: 'internal-call', index: 8, createdAt: 'saved' };
  const projected = buildInteractiveMessages([
    prefix, user, legacy, receipt,
    { role: 'tool', content: 'fallback', callRef: 'unmapped' },
    { role: 'tool', content: 'missing' },
    { role: 'assistant', content: CONTENT },
    { role: 'assistant', content: '', toolCalls: [] },
  ]);
  assert.deepEqual(projected, [{ role: 'system', content: 'prefix' }, { role: 'user', content: 'question' },
    { role: 'assistant', content: CONTENT, toolCalls: [{ id: 'provider-id', name: 'fetch', arguments: source.toolCalls[0].arguments }] },
    { role: 'tool', content: 'receipt', callId: 'provider-id' }, { role: 'tool', content: 'fallback', callId: 'unmapped' },
    { role: 'tool', content: 'missing', callId: '' }, { role: 'assistant', content: CONTENT }, { role: 'assistant', content: '', toolCalls: [] }]);
  const referenced = buildInteractiveMessages([source, { role: 'tool', content: 'receipt', callRef: 'internal-call' }]);
  assert.deepEqual(referenced[1], { role: 'tool', content: 'receipt', callId: 'provider-id' });
});

test('actual Chat Completions wire excludes all private metadata and its exact projection determines E', async t => {
  const source = assistant();
  const record = freeze(buildInteractiveMessages([source, { role: 'tool', content: 'receipt', callRef: 'internal-call' }]));
  const sent: Record<string, unknown>[] = [];
  t.mock.method(globalThis, 'fetch', async (_input: unknown, init?: RequestInit) => { sent.push(JSON.parse(String(init?.body))); return sse(); });
  const send = async (payload: FrozenRequest) => {
    for await (const _event of chatCompletions.stream({ provider: PROVIDER, payload, secret: 'secret' }, new AbortController().signal)) { /* consume the real adapter */ }
  };
  await send(record);
  const expected = { messages: [{ role: 'assistant', content: CONTENT, reasoning_content: 'why🙂then',
    tool_calls: [{ id: 'provider-id', type: 'function', function: { name: 'fetch', arguments: source.toolCalls[0].arguments } }] },
    { role: 'tool', tool_call_id: 'provider-id', content: 'receipt' }] };
  assert.deepEqual(sent[0], { model: 'prov/text', ...expected, stream: true, stream_options: { include_usage: true }, max_completion_tokens: 200 });
  assert.equal(record.contextBudget!.estimatedInputTokens, Math.ceil(Buffer.byteLength(JSON.stringify(expected), 'utf8') / 3));
  const changed = structuredClone(record); const message = changed.messages[0] as typeof source;
  message.index = 999; message.turnId = 'different'; message.requestId = 'different'; message.createdAt = 'different'; message.responseRef = 'different';
  message.conversationId = 'different'; message.source.path = 'different'; message.unknown.array.push('x'.repeat(10000));
  message.toolCalls[0].callRef = 'different'; message.toolCalls[0].custom.keep = false;
  assert.equal(estimateInputTokens(changed), estimateInputTokens(record));
  await send(changed); assert.deepEqual(sent[1], sent[0]);
});

test('real Session freezes controlled original referenced history for a later turn and strict warm/cold response reads', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-history-response-')); const sessionId = randomUUID();
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['fetch'] });
  const outcomes: ModelResult[] = [
    { text: CONTENT, blocks: blocks(), stop: 'tools', toolCalls: [{ id: 'provider-id', name: 'fetch', arguments: '{"q":"original"}' }] },
    { text: 'old answer', blocks: blocks('old answer'), stop: 'stop' },
  ];
  const sent: ModelRequest[] = []; const endpoint: Record<string, unknown>[] = [];
  t.mock.method(globalThis, 'fetch', async (_input: unknown, init?: RequestInit) => { endpoint.push(JSON.parse(String(init?.body))); return sse(); });
  const protocol: ProviderProtocol = { async *stream(request, signal) {
    sent.push(structuredClone(request)); const outcome = outcomes.shift();
    if (outcome) yield { type: 'result', ...outcome }; else yield* chatCompletions.stream(request, signal);
  } };
  let executions = 0; let reading = false; let allowed: boolean | null = true; const seen: string[] = [];
  const tool = defineTool({ name: 'fetch', description: 'Fetch.', parameters: { type: 'object' }, sources: ['original-source'], execute: () => { executions++; return 'receipt'; } });
  const servers: ReturnType<typeof createAgentServer>[] = [];
  const open = (next: ProviderProtocol) => {
    const server = createAgentServer({ dataDir: directory, channels: [channel], registeredTools: [tool], providers: [{ ...PROVIDER, models: [model] }],
      protocol: next, resolveCredential: () => 'secret', authorize: access => {
        if (reading && access.tool) { seen.push(access.tool.name); return allowed; } return true;
      } }) as AgentServer;
    servers.push(server); return { server, session: server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL }) };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(directory, { recursive: true, force: true }); });
  const { server, session } = open(protocol);
  assert.deepEqual(await (await session.submit('first', 'question')).wait(), { status: 'completed', output: 'old answer' }); await session.whenIdle();
  const originals = [...session.journal.snapshot()].filter(([key]) => key.startsWith('request:'));
  // Controlled historical representation through the real Journal: this does not
  // stand in for the independently owned assistant reference producer wiring.
  const changes = [2, 4].map((index, ordinal) => {
    const [key, value] = originals[ordinal]; const request = value as FrozenRequest & { result: ModelResult };
    const message = session.journal.snapshot().get(`message:${index}`) as ConversationMessage;
    assert.equal(message.turnId, request.owner.turnId);
    return { id: `message:${index}`, value: { ...message, content: request.result.text, blocks: request.result.blocks!, responseRef: key.slice(8),
      sourceMetadata: { cid: request.historySource!.conversationId, path: `message:${index}`, opaque: [false, null, { preserve: 'all' }] } } };
  });
  session.appendBusiness(changes); const savedMessages = structuredClone(changes);
  assert.deepEqual(await (await session.submit('second', 'follow up')).wait(), { status: 'completed', output: 'next answer' }); await session.whenIdle();
  const [key, value] = [...session.journal.snapshot()].filter(([key]) => key.startsWith('request:')).at(-1)!;
  const request = value as FrozenRequest;
  assert.equal(request.owner.submissionId, 'second'); assert.notEqual(request.owner.turnId, changes[0].value.turnId);
  for (const change of savedMessages) {
    assert.deepEqual(request.messages.find(message => (message as { index?: number }).index === change.value.index), change.value);
    assert.deepEqual(session.journal.snapshot().get(change.id), change.value);
  }
  assert.deepEqual(sent.at(-1)!.payload.messages, request.messages);
  const basis = request.historySource!;
  const prepared = readContext(session, captureHistory(session, { branchId: basis.branchId!, head: basis.head!, untilCommit: basis.untilCommit }), basis.conversationKey);
  assert.deepEqual(prepared.historySource, basis);
  assert.deepEqual(sourceMessages(prepared.records, prepared.original, request.messages, basis.conversationId), prepared.original);
  const corrupt = (value: unknown) => value instanceof ServiceError && value.code === 'corrupt-session' && value.status === 503;
  for (const field of ['turnId', 'createdAt', 'responseRef', 'sourceMetadata'] as const) {
    const damaged = structuredClone(request.messages); const item = damaged.find(message => (message as { index?: number }).index === 2)!;
    Object.assign(item, { [field]: 'changed' });
    assert.throws(() => sourceMessages(prepared.records, prepared.original, damaged, basis.conversationId), corrupt);
  }
  const wire = endpoint[0]; assert.equal(endpoint.length, 1);
  const wireMessages = wire.messages as Record<string, unknown>[];
  assert.deepEqual(wireMessages[2], { role: 'assistant', content: CONTENT, reasoning_content: 'why🙂then',
    tool_calls: [{ id: 'provider-id', type: 'function', function: { name: 'fetch', arguments: '{"q":"original"}' } }] });
  assert.deepEqual(wireMessages[3], { role: 'tool', content: '"receipt"', tool_call_id: 'provider-id' });
  assert.deepEqual(wireMessages[4], { role: 'assistant', content: 'old answer', reasoning_content: 'why🙂then' });
  for (const item of wireMessages) assert.ok(Object.keys(item).every(key => ['role', 'content', 'reasoning_content', 'tool_calls', 'tool_call_id'].includes(key)));
  assert.equal(JSON.stringify(wire).includes('callRef'), false);
  assert.equal(request.contextBudget!.estimatedInputTokens, Math.ceil(Buffer.byteLength(JSON.stringify({ messages: wire.messages, tools: wire.tools }), 'utf8') / 3));
  const ref = key.slice(8); reading = true; const expected = session.response(ref); assert.deepEqual(seen, ['fetch', 'fetch']);
  for (const decision of [false, null] as const) {
    allowed = decision;
    assert.throws(() => session.response(ref), (value: unknown) => value instanceof ServiceError && value.code === (decision === false ? 'forbidden' : 'authorization-unavailable'));
  }
  allowed = true; reading = false; await server.close(); let coldCalls = 0;
  const cold = open({ async *stream() { coldCalls++; throw new Error('unexpected model'); } }).session;
  const before = readFileSync(cold.journal.path); const snapshot = cold.journal.snapshot(); const seq = cold.journal.seq;
  assert.deepEqual(snapshot.get(key), request);
  for (const change of savedMessages) assert.deepEqual(snapshot.get(change.id), change.value);
  reading = true; seen.length = 0; assert.deepEqual(cold.response(ref), expected); assert.deepEqual(seen, ['fetch', 'fetch']);
  // The reader must reject a private identity mismatch even when actual endpoint
  // content and the budget estimate remain exactly the same.
  const originalSnapshot = cold.journal.snapshot.bind(cold.journal);
  const mock = t.mock.method(cold.journal, 'snapshot', (options?: Parameters<typeof originalSnapshot>[0]) => {
    const records = originalSnapshot(options);
    if (options?.untilSeq === seq && options.seqs === undefined) {
      const damaged = structuredClone(request); const item = damaged.messages.find(message => (message as { index?: number }).index === 2)!;
      Object.assign(item, { turnId: 'new-owner-is-wrong' }); records.set(key, damaged);
    }
    return records;
  });
  assert.throws(() => cold.response(ref), corrupt); mock.mock.restore();
  assert.equal(coldCalls, 0); assert.equal(executions, 1); assert.equal(cold.journal.seq, seq);
  assert.deepEqual(cold.journal.snapshot(), snapshot); assert.deepEqual(readFileSync(cold.journal.path), before);
});
