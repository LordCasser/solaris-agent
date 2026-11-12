/** Child correction messages consume only this round's adopted dispatch body. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import type { AttemptRecord } from '../src/core/model/attempt.js';
import { END_FEEDBACK } from '../src/core/tool/end.js';
import type { ContentBlock, ModelEvent, ModelRequest, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import { chatCompletions, estimateInputTokens } from '../src/llm/protocol.js';
import type { Session } from '../src/session/session.js';
import type { Change } from '../src/storage/journal.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { WorkflowInvocation } from '../src/core/execution/workflow/context.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const provider = { ...PROVIDER, models: [{ id: 'text', contextTokens: 2_000_000, maxOutputTokens: 200_000 }] };
const end: ModelResult = { text: '', stop: 'tools', toolCalls: [{ id: 'end', name: 'end', arguments: '{"answer":"done"}' }] };
function body(large = false): ModelResult {
  const blocks: ContentBlock[] = [
    { type: 'reasoning', text: 'why雪🙂"\\\n' }, { type: 'reasoning', text: '' }, { type: 'text', text: '' },
    { type: 'text', text: '雪🙂"\\\n'.repeat(large ? 32_000 : 1) }, { type: 'text', text: 'e\u0301終' }, { type: 'reasoning', text: 'after' },
  ];
  return { text: blocks.filter(block => block.type === 'text').map(block => block.text).join(''), blocks, stop: 'stop' };
}
function object(value: unknown): Record<string, unknown> {
  assert.ok(value !== null && typeof value === 'object' && !Array.isArray(value)); return value as Record<string, unknown>;
}
function entries(session: Session, prefix: string): [string, Record<string, unknown>][] {
  return [...session.journal.records].filter(([id]) => id.startsWith(prefix)).map(([id, value]) => [id, object(value)]);
}
function childOf(session: Session) { const child = [...session.delegation!.children.values()][0]; assert.ok(child); return child; }
function corrections(session: Session): [string, ConversationMessage][] {
  const cid = childOf(session).record.conversationId;
  return entries(session, `message:${cid}:`).filter(([, value]) => value.role === 'assistant' && value.toolCalls === undefined) as [string, ConversationMessage][];
}
function rows(session: Session): { seq: number; changes: Change[] }[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => {
    assert.ok(Buffer.byteLength(line + '\n') <= MAX_RECORD_BYTES); return JSON.parse(line);
  });
}
function bounded<T>(work: PromiseLike<T>): Promise<T> {
  const timer = Promise.withResolvers<T>(); const timeout = setTimeout(() => timer.reject(new Error('child correction exceeded 3 seconds')), 3000);
  return Promise.race([work, timer.promise]).finally(() => clearTimeout(timeout));
}
function workspace(t: TestContext, kind: 'interactive' | 'workflow', childProtocol: ProviderProtocol) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-correction-child-')); const sessionId = randomUUID();
  const servers: ReturnType<typeof createAgentServer>[] = []; let context: WorkflowContext | undefined; let parentCalls = 0;
  const sent: ModelRequest[] = []; const reads: string[] = [];
  const protocol: ProviderProtocol = { async *stream(request, signal) {
    if (request.payload.messages[0].content.includes('CHILD.')) {
      sent.push(structuredClone(request)); yield* childProtocol.stream(request, signal);
    } else if (parentCalls++ === 0) yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'create', name: 'conversation_create', arguments: '{"key":"probe","target":"probe","material":"go"}' }] };
    else if (kind === 'interactive') yield { type: 'result', text: 'parent done', stop: 'stop' };
    else yield { type: 'result', ...end };
  } };
  const delegation = { maxGeneration: 1, maxChildren: 1, targets: { probe: { model: 'prov/text', instructions: 'CHILD.', end: END } } };
  const channel = kind === 'interactive' ? defineInteractiveChannel({ name: 'flow', version: '1', model: 'prov/text', instructions: 'PARENT.', delegation })
    : defineWorkflowChannel({ name: 'flow', version: '1', delegation, initial: content => content,
      execute: { configurations: { probe: { model: 'prov/text', instructions: 'PARENT.', end: END } } },
      advance: async (_p, ctx) => { context = ctx; ctx.finish(await ctx.investigate('k', 'probe', 'go')); } });
  const open = (driver = protocol) => {
    const server = createAgentServer({ dataDir, channels: [channel], providers: [provider], protocol: driver,
      authorize: access => { if (access.model) reads.push(access.model); return true; }, resolveCredential: () => 'secret' }) as AgentServer; servers.push(server);
    return { server, session: server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL }) };
  };
  t.after(async () => { try { for (const server of servers) await bounded(server.close()); } finally { rmSync(dataDir, { recursive: true, force: true }); } });
  return { ...open(), open, sent, reads, revoke: () => { assert.ok(context); (context as WorkflowInvocation).close(); } };
}
async function complete(h: ReturnType<typeof workspace>, kind: 'interactive' | 'workflow') {
  assert.deepEqual(await bounded((await h.session.submit('r1', 'go')).wait()), { status: 'completed', output: kind === 'interactive' ? 'parent done' : { answer: 'done' } });
  await bounded(h.session.whenIdle());
}
function checkCorrection(h: ReturnType<typeof workspace>, original: ModelResult, at = 0) {
  const child = childOf(h.session); const [key, message] = corrections(h.session)[at]; assert.ok(message);
  const ref = message.responseRef; assert.equal(typeof ref, 'string'); assert.notEqual(ref, 'provider-forged');
  const blocks = original.blocks ?? (original.text === '' ? [] : [{ type: 'text', text: original.text }]);
  assert.equal(message.content, original.text); assert.deepEqual(message.blocks, blocks);
  const request = object(h.session.journal.records.get(`request:${ref}`)); const owner = object(request.owner);
  assert.deepEqual(request.result, { text: original.text, blocks, stop: original.stop }); assert.equal(request.purpose, 'answer');
  assert.equal(object(request.historySource).conversationId, child.record.conversationId);
  assert.equal(object(request.historySource).conversationKey, child.record.key); assert.equal(owner.conversationKey, child.record.key);
  assert.equal(owner.turnId, child.record.turnId); assert.equal(owner.submissionId, 'r1');
  const index = 2 + at * 2; assert.equal(key, `message:${child.record.conversationId}:${index}`);
  assert.deepEqual(message, { index, role: 'assistant', content: original.text, createdAt: message.createdAt, requestId: 'r1', turnId: child.record.turnId, blocks, responseRef: ref });
  assert.equal(typeof message.createdAt, 'string');
  const feedbackKey = `message:${child.record.conversationId}:${index + 1}`;
  const feedback = object(h.session.journal.records.get(feedbackKey));
  assert.deepEqual(feedback, { index: index + 1, role: 'user', content: END_FEEDBACK, createdAt: message.createdAt, requestId: 'r1', turnId: child.record.turnId });
  const seq = h.session.journal.versions(key)[0].commitSeq;
  assert.equal(h.session.journal.versions(feedbackKey)[0].commitSeq, seq);
  const batch = rows(h.session).find(row => row.seq === seq)!;
  assert.deepEqual(batch.changes.filter(change => change.id.startsWith('message:')).map(change => change.id), [key, feedbackKey]);
  const physical = object(batch.changes.find(change => change.id === key)!.value);
  assert.equal(Object.hasOwn(physical, 'content'), false); assert.equal(Object.hasOwn(physical, 'blocks'), false);
  const next = entries(h.session, 'request:').find(([, value]) => object(value.owner).conversationKey === child.record.key && (value.messages as unknown[]).some(item => object(item).responseRef === ref)); assert.ok(next);
  assert.deepEqual((next[1].messages as unknown[])[index], message); assert.deepEqual(h.sent[at + 1].payload.messages[index], message);
  assert.deepEqual(h.sent[at + 1].payload.messages[index + 1], { role: 'user', content: END_FEEDBACK });
  const nested = rows(h.session).flatMap(row => row.changes).find(change => change.id === next[0])!;
  assert.equal(Object.hasOwn(object((object(nested.value).messages as unknown[])[index]), 'content'), false);
  assert.equal(Object.hasOwn(object((object(nested.value).messages as unknown[])[index]), 'blocks'), false);
  assert.ok(rows(h.session).filter(row => row.seq === seq).every(row => row.changes.every(change => change.id !== child.record.key)), 'correction does not complete the child');
  assert.equal(Object.hasOwn(child.record, 'responseRef'), false);
  return { ref: ref!, message, next: next[1] };
}

for (const kind of ['interactive', 'workflow'] as const) test(`${kind} parent child corrections preserve adopted Unicode, mixed and empty blocks with trusted identity`, async t => {
  const cases: ModelResult[] = [body(), { text: '雪🙂', stop: 'stop' }, { text: '', blocks: [], stop: 'stop' },
    { text: '', blocks: [{ type: 'reasoning', text: 'why' }, { type: 'text', text: '' }], stop: 'stop' }];
  for (const [at, original] of cases.entries()) await t.test(`body ${at}`, async sub => {
    const before = structuredClone(original); let calls = 0;
    const h = workspace(sub, kind, { async *stream() { yield { type: 'result', ...(calls++ === 0 ? original : end), responseRef: 'provider-forged', index: 999, createdAt: 'forged', requestId: 'forged', turnId: 'forged' } as ModelEvent; } });
    await complete(h, kind); assert.equal(calls, 2); assert.equal(corrections(h.session).length, 1);
    const checked = checkCorrection(h, before); const snapshot = h.session.journal.snapshot();
    if (checked.message.blocks!.length) checked.message.blocks![0].text = 'caller changed';
    const next = h.sent[1].payload.messages[2]; assert.ok(next.role === 'assistant');
    if (next.blocks!.length) next.blocks![0].text = 'payload changed';
    assert.deepEqual(h.session.journal.snapshot(), snapshot); assert.deepEqual(original, before);
    assert.deepEqual(h.session.response(checked.ref).blocks, before.blocks ?? [{ type: 'text', text: before.text }]);
    assert.ok(h.reads.includes('prov/text'), 'real response path performs current model Allow');
  });
});

for (const kind of ['interactive', 'workflow'] as const) test(`${kind} 300KB repeated child rounds share one artifact with complete next wire, estimate and cold reads`, async t => {
  const original = body(true); const before = structuredClone(original); assert.ok(Buffer.byteLength(original.text) >= 300_000);
  const wires: Record<string, unknown>[] = []; let calls = 0;
  t.mock.method(globalThis, 'fetch', async (_url: unknown, init: RequestInit) => {
    wires.push(JSON.parse(String(init.body)));
    return new Response('data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"end","type":"function","function":{"name":"end","arguments":"{\\"answer\\":\\"done\\"}"}}]},"finish_reason":"tool_calls"}]}\n\ndata: [DONE]\n\n', { headers: { 'content-type': 'text/event-stream' } });
  });
  const h = workspace(t, kind, { async *stream(request, signal) { if (++calls <= 2) yield { type: 'result', ...original }; else yield* chatCompletions.stream(request, signal); } });
  await complete(h, kind); assert.equal(calls, 3); assert.equal(corrections(h.session).length, 2);
  const a = checkCorrection(h, before); const b = checkCorrection(h, before, 1); assert.notEqual(a.ref, b.ref);
  assert.equal(wires.length, 1); const wire = wires[0]; const messages = wire.messages as Record<string, unknown>[];
  for (const index of [2, 4]) assert.deepEqual(messages[index], { role: 'assistant', content: original.text,
    reasoning_content: original.blocks!.filter(block => block.type === 'reasoning').map(block => block.text).join('') });
  assert.ok(messages.every(item => !['index', 'turnId', 'requestId', 'responseRef', 'createdAt', 'callRef'].some(key => Object.hasOwn(item, key))));
  const estimate = Math.ceil(Buffer.byteLength(JSON.stringify({ messages: wire.messages, tools: wire.tools })) / 3);
  assert.equal(estimateInputTokens(h.sent[2].payload), estimate); assert.equal(object(b.next.contextBudget).estimatedInputTokens, estimate);
  const stripped = structuredClone(h.sent[2].payload);
  for (const message of stripped.messages) for (const key of ['index', 'turnId', 'requestId', 'responseRef', 'createdAt']) delete (message as unknown as Record<string, unknown>)[key];
  assert.equal(estimateInputTokens(stripped), estimate);
  assert.equal(readdirSync(h.session.journal.path.replace(/\.jsonl$/, '.artifacts')).length, 1);
  assert.equal(rows(h.session).flatMap(row => row.changes).filter(change => object(change.value).resultBody !== undefined).length, 2);
  const snapshot = h.session.journal.snapshot(); const bytes = readFileSync(h.session.journal.path); await h.server.close();
  let sampled = 0; const cold = h.open({ async *stream() { sampled++; throw new Error('cold sample'); } });
  assert.deepEqual(cold.session.journal.snapshot(), snapshot); assert.deepEqual(corrections(cold.session).map(([, value]) => value), corrections(h.session).map(([, value]) => value));
  for (const ref of [a.ref, b.ref]) assert.deepEqual(cold.session.response(ref).blocks, before.blocks);
  assert.ok(h.reads.includes('prov/text')); assert.equal(sampled, 0); assert.deepEqual(readFileSync(cold.session.journal.path), bytes); assert.deepEqual(original, before);
});

test('child stop:length preserves its correction loop and original attempt accounting', async t => {
  const first: ModelResult = { ...body(), stop: 'length', usage: { input: 11, output: 7 } }; let calls = 0;
  const h = workspace(t, 'interactive', { async *stream() { yield { type: 'result', ...(calls++ === 0 ? first : end) }; } });
  await complete(h, 'interactive'); const { ref } = checkCorrection(h, first);
  const attempt = object(h.session.journal.records.get(`attempt:${ref}:1`)); assert.equal(attempt.status, 'succeeded'); assert.equal(attempt.stop, 'length');
  assert.deepEqual(attempt.usage, first.usage); assert.equal(childOf(h.session).record.status, 'completed'); assert.equal(calls, 2);
});

for (const capped of [false, true]) test(`controlled refused child adoption ${capped ? 'rejects the real oversized two-message batch atomically' : 'retains exact text-only correction shape'}`, async t => {
  const first = body(); const before = structuredClone(first); let calls = 0;
  const h = workspace(t, 'interactive', { async *stream() { yield { type: 'result', ...(calls++ === 0 ? first : end), responseRef: 'provider-forged' } as ModelEvent; } });
  const port = h.session.delegation!.port; const record = port.recordAttempt.bind(port); let refused = false;
  t.mock.method(port, 'recordAttempt', (id: string, ref: string, attempt: AttemptRecord) => {
    const request = object(h.session.journal.records.get(`request:${ref}`));
    if (!refused && String(object(request.owner).conversationKey).startsWith('conversation:child:') && attempt.status === 'succeeded') { refused = true; return false; }
    return record(id, ref, attempt);
  });
  const append = h.session.journal.append.bind(h.session.journal); let rejected = false;
  if (capped) t.mock.method(h.session.journal, 'append', (changes: readonly Change[]) => {
    if (!changes.some(change => object(change.value).content === END_FEEDBACK)) return append(changes);
    const pair = changes.filter(change => change.id.startsWith('message:')); assert.equal(pair.length, 2);
    assert.deepEqual(pair.map(change => object(change.value).role), ['assistant', 'user']);
    const snapshot = h.session.journal.snapshot(); const seq = h.session.journal.seq; const bytes = readFileSync(h.session.journal.path);
    try { return append([...changes, { id: 'cap-probe', value: { padding: 'x'.repeat(MAX_RECORD_BYTES) } }]); }
    catch (error) {
      assert.ok(error instanceof ServiceError && error.code === 'record-too-large'); rejected = true;
      assert.equal(h.session.journal.seq, seq); assert.deepEqual(h.session.journal.snapshot(), snapshot); assert.deepEqual(readFileSync(h.session.journal.path), bytes); throw error;
    }
  });
  await complete(h, 'interactive'); assert.equal(refused, true);
  if (capped) {
    assert.equal(rejected, true); assert.equal(corrections(h.session).length, 0); assert.equal(calls, 1);
    assert.equal(childOf(h.session).record.code, 'record-too-large'); assert.equal(h.session.journal.records.has('cap-probe'), false);
    assert.equal(entries(h.session, `message:${childOf(h.session).record.conversationId}:`).filter(([, value]) => value.content === END_FEEDBACK).length, 0);
  } else {
    const [key, message] = corrections(h.session)[0];
    assert.deepEqual(message, { index: 2, role: 'assistant', content: before.text, createdAt: message.createdAt, requestId: 'r1', turnId: childOf(h.session).record.turnId });
    const batch = rows(h.session).find(row => row.changes.some(change => change.id === key))!;
    assert.equal(batch.changes.filter(change => change.id.startsWith('message:')).length, 2); assert.equal(calls, 2);
  }
  assert.deepEqual(first, before);
});

for (const action of ['cancel', 'close', 'revoke'] as const) test(`original ${action} while child result is pending prevents late correction and redispatch`, async t => {
  const entered = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>(); t.after(() => release.resolve()); let calls = 0;
  const h = workspace(t, action === 'revoke' ? 'workflow' : 'interactive', { async *stream() {
    calls++; entered.resolve(); await release.promise; yield { type: 'result', ...body() };
  } });
  const submission = await h.session.submit('r1', 'go'); await bounded(entered.promise);
  if (action === 'cancel') await bounded(h.session.cancel()); else if (action === 'close') await bounded(h.session.close()); else h.revoke();
  release.resolve(); await bounded(submission.wait()); await bounded(submission.join()); await bounded(h.session.whenIdle());
  assert.equal(corrections(h.session).length, 0); assert.equal(calls, 1);
  assert.equal(entries(h.session, `message:${childOf(h.session).record.conversationId}:`).filter(([, value]) => value.content === END_FEEDBACK).length, 0);
  assert.equal(entries(h.session, 'request:').filter(([, value]) => object(value.owner).conversationKey === childOf(h.session).record.key && value.result !== undefined).length, 0);
});
