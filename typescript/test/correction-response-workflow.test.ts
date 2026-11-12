/** Investigation correction bodies use the adopted dispatch result in the original message batch. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ContentBlock, ModelRequest, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import { chatCompletions, estimateInputTokens } from '../src/llm/protocol.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import type { AttemptRecord } from '../src/core/model/attempt.js';
import { END_FEEDBACK } from '../src/core/tool/end.js';
import { appendChange } from '../src/core/execution/workflow/investigation.js';
import type { AppendedMessage } from '../src/core/execution/workflow/investigation.js';
import type { Change } from '../src/storage/journal.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
// This new fixture declares enough actual wire budget for the large body.
const provider = { ...PROVIDER, models: [{ id: 'text', contextTokens: 1_000_000, maxOutputTokens: 200_000 }] };
const end: ModelResult = { text: '', stop: 'tools', toolCalls: [{ id: 'end-call', name: 'end', arguments: '{"answer":"done"}' }] };
function result(empty = false, large = false): ModelResult {
  const blocks: ContentBlock[] = [
    { type: 'reasoning', text: 'why雪🙂"\\\n' }, { type: 'reasoning', text: '' },
    { type: 'text', text: '' }, { type: 'text', text: empty ? '' : '雪🙂"\\\n'.repeat(large ? 32_000 : 1) },
    { type: 'text', text: empty ? '' : 'e\u0301終' }, { type: 'reasoning', text: 'after' },
  ];
  return { text: blocks.filter(block => block.type === 'text').map(block => block.text).join(''), blocks, stop: 'stop' };
}
function object(value: unknown): Record<string, unknown> {
  assert.ok(value !== null && typeof value === 'object' && !Array.isArray(value)); return value as Record<string, unknown>;
}
function entries(session: Session, prefix: string): [string, Record<string, unknown>][] {
  return [...session.journal.records].filter(([key]) => key.startsWith(prefix)).map(([key, value]) => [key, object(value)]);
}
function corrections(session: Session): [string, ConversationMessage][] {
  return entries(session, 'message:').filter(([, value]) => value.role === 'assistant' && value.toolCalls === undefined) as [string, ConversationMessage][];
}
function rows(session: Session): { seq: number; changes: Change[] }[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => {
    assert.ok(Buffer.byteLength(line + '\n') < MAX_RECORD_BYTES); return JSON.parse(line);
  });
}
function channel(kind: 'workflow' | 'loop'): Channel {
  const common = { name: 'flow', version: '1', execute: { configurations: { probe: { model: 'prov/text', instructions: 'Investigate.', end: END } } },
    initial: (content: string) => content,
    advance: async (_progress: unknown, ctx: WorkflowContext) => { ctx.finish(await ctx.investigate('k', 'probe', 'go')); } };
  return kind === 'loop' ? defineLoopChannel({ ...common, intervalMs: 3_600_000 }) : defineWorkflowChannel(common);
}
function workspace(t: TestContext, kind: 'workflow' | 'loop', protocol: ProviderProtocol) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-correction-workflow-')); const sessionId = randomUUID();
  const servers: ReturnType<typeof createAgentServer>[] = []; let modelRead: boolean | null = true;
  const reads: string[] = [];
  const open = () => {
    const server = createAgentServer({ dataDir, channels: [channel(kind)], providers: [provider],
      authorize: access => { if (access.model) { reads.push(access.model); return modelRead; } return true; },
      resolveCredential: () => 'secret', protocol }) as AgentServer; servers.push(server);
    return { server, session: server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL }) };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { ...open(), open, reads, decide: (decision: boolean | null) => { modelRead = decision; } };
}
async function complete(session: Session) {
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: { answer: 'done' } });
  await session.whenIdle();
}
function assertCorrection(session: Session, sent: ModelRequest[], original: ModelResult) {
  const [[key, message]] = corrections(session); assert.ok(message); assert.equal(corrections(session).length, 1);
  const ref = message.responseRef; assert.equal(typeof ref, 'string');
  assert.equal(message.content, original.text); assert.deepEqual(message.blocks, original.blocks);
  const request = object(session.journal.records.get(`request:${ref}`)); const owner = object(request.owner); const source = object(request.historySource);
  assert.deepEqual(request.result, { text: original.text, blocks: original.blocks, stop: original.stop });
  assert.equal(request.purpose, 'answer'); assert.equal(message.index, 2);
  assert.equal(key, `message:${source.conversationId}:2`); assert.equal(message.turnId, owner.turnId); assert.equal(message.requestId, 'r1');
  assert.equal(owner.submissionId, 'r1'); assert.equal(owner.conversationKey, source.conversationKey);
  assert.equal(typeof message.createdAt, 'string');
  const feedback = object(session.journal.records.get(key.replace(/:2$/, ':3')));
  assert.deepEqual(feedback, { index: 3, role: 'user', content: END_FEEDBACK, createdAt: feedback.createdAt, requestId: 'r1', turnId: message.turnId });
  const batch = rows(session).find(row => row.changes.some(change => change.id === key))!;
  assert.deepEqual(batch.changes.filter(change => change.id.startsWith('message:')).map(change => change.id), [key, key.replace(/:2$/, ':3')]);
  const physical = object(batch.changes.find(change => change.id === key)!.value);
  assert.equal(Object.hasOwn(physical, 'content'), false); assert.equal(Object.hasOwn(physical, 'blocks'), false);
  const next = entries(session, 'request:').find(([, value]) => (value.messages as unknown[]).some(item => object(item).responseRef === ref));
  assert.ok(next); assert.deepEqual((next[1].messages as unknown[])[2], message); assert.deepEqual(sent[1].payload.messages[2], message);
  const nextPhysical = rows(session).flatMap(row => row.changes).find(change => change.id === next[0])!;
  const nested = object((object(nextPhysical.value).messages as unknown[])[2]);
  assert.equal(Object.hasOwn(nested, 'content'), false); assert.equal(Object.hasOwn(nested, 'blocks'), false);
  assert.equal(Object.hasOwn(sent[1].payload.messages[3], 'responseRef'), false); assert.equal(Object.hasOwn(sent[1].payload.messages[3], 'blocks'), false);
  return { ref: ref!, message, next: next[1] };
}

for (const kind of ['workflow', 'loop'] as const) {
  test(`${kind} ordered mixed and empty-text reasoning correction reaches the next frozen request`, async t => {
    for (const empty of [false, true]) await t.test(empty ? 'empty-text reasoning' : 'ordered mixed', async child => {
      const first = result(empty); const before = structuredClone(first); const sent: ModelRequest[] = [];
      const protocol: ProviderProtocol = { async *stream(request) { sent.push(structuredClone(request)); yield { type: 'result', ...(sent.length === 1 ? first : end) }; } };
      const h = workspace(child, kind, protocol); await complete(h.session);
      assert.equal(sent.length, 2); const checked = assertCorrection(h.session, sent, before);
      assert.ok(entries(h.session, 'request:').every(([, value]) => value.origin === (kind === 'loop' ? 'loop-round' : 'investigation')));
      const nextAssistant = sent[1].payload.messages[2]; assert.equal(nextAssistant.role, 'assistant');
      assert.ok(nextAssistant.role === 'assistant'); assert.notEqual(checked.message.blocks, first.blocks); nextAssistant.blocks![0].text = 'local copy';
      assert.deepEqual(first, before); assert.deepEqual(checked.message.blocks, before.blocks); assert.deepEqual(h.session.response(checked.ref).blocks, before.blocks);
    });
  });
}

test('300KB correction has one canonical artifact, exact actual wire/estimate and cold reads without sampling', async t => {
  const first = result(false, true); const before = structuredClone(first); assert.ok(Buffer.byteLength(first.text) >= 300_000);
  const sent: ModelRequest[] = []; const wires: Record<string, unknown>[] = [];
  t.mock.method(globalThis, 'fetch', async (_url: unknown, init: RequestInit) => {
    wires.push(JSON.parse(String(init.body)) as Record<string, unknown>);
    return new Response('data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"end-call","type":"function","function":{"name":"end","arguments":"{\\"answer\\":\\"done\\"}"}}]},"finish_reason":"tool_calls"}]}\n\ndata: [DONE]\n\n', { headers: { 'content-type': 'text/event-stream' } });
  });
  const protocol: ProviderProtocol = { async *stream(request, signal) {
    sent.push(structuredClone(request)); if (sent.length === 1) yield { type: 'result', ...first }; else yield* chatCompletions.stream(request, signal);
  } };
  const h = workspace(t, 'workflow', protocol); await complete(h.session);
  const { ref, message, next } = assertCorrection(h.session, sent, before);
  assert.equal(wires.length, 1); const wire = wires[0];
  assert.deepEqual((wire.messages as Record<string, unknown>[])[2], { role: 'assistant', content: before.text,
    reasoning_content: before.blocks!.filter(block => block.type === 'reasoning').map(block => block.text).join('') });
  assert.deepEqual((wire.messages as Record<string, unknown>[])[3], { role: 'user', content: END_FEEDBACK });
  const estimate = Math.ceil(Buffer.byteLength(JSON.stringify({ messages: wire.messages, tools: wire.tools })) / 3);
  assert.equal(estimateInputTokens(sent[1].payload), estimate); assert.equal(object(next.contextBudget).estimatedInputTokens, estimate);
  assert.equal(readdirSync(h.session.journal.path.replace(/\.jsonl$/, '.artifacts')).length, 1);
  assert.equal(rows(h.session).flatMap(row => row.changes).filter(change => change.id.startsWith('request:') && object(change.value).resultBody !== undefined).length, 1);
  const snapshot = h.session.journal.snapshot(); const bytes = readFileSync(h.session.journal.path); const seq = h.session.journal.seq;
  assert.deepEqual(h.session.response(ref).blocks, before.blocks); assert.ok(h.reads.includes('prov/text'));
  // There is no tool producer before this correction: the actual material is host input.
  for (const decision of [false, null] as const) {
    h.decide(decision); assert.throws(() => h.session.response(ref), error => error instanceof ServiceError && error.code === (decision === false ? 'forbidden' : 'authorization-unavailable'));
  }
  h.decide(true); assert.equal(h.session.journal.seq, seq); assert.deepEqual(readFileSync(h.session.journal.path), bytes);
  await h.server.close(); const cold = h.open(); assert.deepEqual(cold.session.journal.snapshot(), snapshot);
  assert.deepEqual(corrections(cold.session)[0][1], message); assert.deepEqual(cold.session.response(ref).blocks, before.blocks);
  assert.equal(sent.length, 2); assert.deepEqual(readFileSync(cold.session.journal.path), bytes); assert.deepEqual(first, before);
});

test('appendChange carries only optional body fields and trusted identity wins', () => {
  const body = result(); const input = { role: 'assistant', content: body.text, blocks: body.blocks, responseRef: 'actual',
    index: 999, createdAt: 'forged', requestId: 'forged', turnId: 'forged', unknown: 'forged' } satisfies AppendedMessage & Record<string, unknown>;
  const change = appendChange({ conversationId: 'cid', key: 'key', turnId: 'turn', configuration: 'probe' }, 2, input, 'input', 'turn');
  const value = object(change.value); assert.deepEqual(value.blocks, body.blocks); assert.equal(value.responseRef, 'actual');
  assert.equal(value.index, 2); assert.notEqual(value.createdAt, 'forged'); assert.equal(value.requestId, 'input'); assert.equal(value.turnId, 'turn');
  assert.equal(Object.hasOwn(value, 'unknown'), false);
});

for (const oversized of [false, true]) test(`controlled unadopted result ${oversized ? 'hits real Journal row cap atomically' : 'preserves original text without blocks/ref'}`, async t => {
  const first = oversized ? { text: 'x'.repeat(MAX_RECORD_BYTES), stop: 'stop' as const } : result(); const before = structuredClone(first);
  let calls = 0; const protocol: ProviderProtocol = { async *stream() { calls++; yield { type: 'result', ...(calls === 1 ? first : end) }; } };
  const h = workspace(t, 'workflow', protocol); const original = h.session.workflow!.recordAttempt.bind(h.session.workflow!);
  let rejectedBatch = false;
  if (oversized) {
    const append = h.session.journal.append.bind(h.session.journal);
    t.mock.method(h.session.journal, 'append', (changes: readonly Change[]) => {
      if (!changes.some(change => object(change.value).content === END_FEEDBACK)) return append(changes);
      const staged = changes.filter(change => change.id.startsWith('message:'));
      assert.equal(staged.length, 2); assert.deepEqual(staged.map(change => object(change.value).role), ['assistant', 'user']);
      const snapshot = h.session.journal.snapshot(); const seq = h.session.journal.seq; const bytes = readFileSync(h.session.journal.path);
      try { return append(changes); }
      catch (error) {
        assert.ok(error instanceof ServiceError && error.code === 'record-too-large'); rejectedBatch = true;
        assert.equal(h.session.journal.seq, seq); assert.deepEqual(h.session.journal.snapshot(), snapshot);
        assert.deepEqual(readFileSync(h.session.journal.path), bytes); throw error;
      }
    });
  }
  let refused = false; t.mock.method(h.session.workflow!, 'recordAttempt', (ref: string, attempt: AttemptRecord) => {
    if (!refused && attempt.status === 'succeeded') { refused = true; return false; }
    return original(ref, attempt);
  });
  const outcome = await (await h.session.submit('r1', 'go')).wait(); await h.session.whenIdle();
  assert.equal(refused, true);
  if (oversized) {
    assert.equal(rejectedBatch, true); assert.deepEqual(outcome, { status: 'failed', code: 'record-too-large' });
    assert.equal(corrections(h.session).length, 0);
    assert.equal(entries(h.session, 'message:').filter(([, value]) => value.content === END_FEEDBACK).length, 0);
    assert.equal(rows(h.session).flatMap(row => row.changes).filter(change => change.id.startsWith('message:')).length, 2);
    assert.equal(calls, 1);
  } else {
    assert.deepEqual(outcome, { status: 'completed', output: { answer: 'done' } });
    const message = corrections(h.session)[0][1]; assert.equal(message.content, before.text);
    assert.equal(Object.hasOwn(message, 'blocks'), false); assert.equal(Object.hasOwn(message, 'responseRef'), false);
    const batch = rows(h.session).find(row => row.changes.some(change => object(change.value).content === END_FEEDBACK))!;
    assert.equal(batch.changes.filter(change => change.id.startsWith('message:')).length, 2); assert.equal(calls, 2);
  }
  assert.deepEqual(first, before);
});
