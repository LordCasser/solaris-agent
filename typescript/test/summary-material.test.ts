/** Summary material keeps one complete body without changing source authorization. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { HEADINGS, NOTE, summaryInput, summaryMaterial } from '../src/core/context/compaction.js';
import type { CompactionRecord, Span } from '../src/core/context/compaction.js';
import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import type { ContentBlock, ModelRequest, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { useClock } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import type { AgentServer } from '../src/server/agentServer.js';

const BODY = '汉🙂"\\\nbody';
const BODY_POINTS = Array.from(BODY);
function assistant(index = 2) {
  return { index, role: 'assistant' as const, content: BODY, createdAt: 'saved', turnId: 'turn', requestId: 'input', responseRef: 'response',
    blocks: [{ type: 'reasoning', text: 'why🙂' }, { type: 'text', text: '' }, { type: 'text', text: BODY_POINTS.slice(0, 2).join('') },
      { type: 'reasoning', text: '' }, { type: 'reasoning', text: 'then' }, { type: 'text', text: BODY_POINTS.slice(2).join('') }] satisfies ContentBlock[],
    toolCalls: [{ id: 'provider-id', callRef: 'call-ref', name: 'fetch', arguments: '{"q":"x"}' }],
    unknown: { nested: [{ role: 'assistant', content: 'opaque', blocks: 'business data' }] } };
}
const span: Span = { historyId: 'main', from: 1, to: 3, fromMessage: 'message:1', toMessage: 'message:2' };
function history(): ConversationMessage[] {
  return [{ index: 0, role: 'system', content: 'prefix', createdAt: 'saved' },
    { index: 1, role: 'user', content: 'question', createdAt: 'saved' }, assistant(),
    { index: 4, role: 'user', content: 'outside', createdAt: 'saved' }];
}
function body(request: { messages: { content: string }[] }): { references: string[]; messages: Record<string, unknown>[] } {
  const content = request.messages[1].content;
  return JSON.parse(content.slice(content.indexOf('\n') + 1));
}

test('summary writer keeps exact ordered blocks and all identities with a single body', () => {
  const source = history(); const before = structuredClone(source);
  const material = body(summaryInput(source, 'main', span));
  const { content: _content, ...expected } = assistant();
  assert.deepEqual(material.messages, [source[1], expected]);
  assert.deepEqual(material.references, ['call-ref', 'input', 'main', 'message:1', 'message:2', 'provider-id']);
  assert.deepEqual(source, before);
});

test('material is independent in both directions including blocks, tool pairs and opaque metadata', () => {
  const source = [assistant()]; const before = structuredClone(source);
  const projected = summaryMaterial(source);
  (projected[0].blocks as { text: string }[])[0].text = 'changed';
  (projected[0].toolCalls as { callRef: string }[])[0].callRef = 'changed';
  (projected[0].unknown as { nested: { content: string }[] }).nested[0].content = 'changed';
  assert.deepEqual(source, before);
  source[0].blocks.at(-1)!.text = 'source changed';
  assert.equal((projected[0].blocks as { text: string }[]).at(-1)!.text, before[0].blocks.at(-1)!.text);
});

test('legacy assistant and other roles retain opaque nested business JSON', () => {
  const source = [{ role: 'assistant' as const, content: 'legacy' },
    ...(['system', 'user', 'tool'] as const).map(role => ({ role, content: '{"role":"assistant","blocks":null}', blocks: { business: true } })),
    { role: 'user' as const, content: NOTE + '\n\nsummary' }];
  const before = structuredClone(source); const result = summaryMaterial(source);
  const opaque = result[1].blocks as Record<string, unknown>;
  assert.deepEqual(result, before);
  opaque.business = false;
  assert.deepEqual(source, before);
  for (const blocks of [[], [{ type: 'reasoning', text: 'only reasoning' }]]) {
    const message = { role: 'assistant' as const, content: '', blocks };
    assert.deepEqual(summaryMaterial([message]), [{ role: 'assistant', blocks }]);
  }
});

const corrupt = (value: unknown) => value instanceof ServiceError && value.code === 'corrupt-session' && value.status === 503;
test('explicit bad assistant blocks or contradictory content fail with corrupt-session 503', () => {
  const blocks: unknown[] = [undefined, null, {}, 'text', [null], [{ type: 'image', text: 'x' }], [{ type: 'text' }], [{ text: 'x' }],
    [{ type: 'text', text: 1 }], [{ type: 'text', text: 'x', extra: true }], [{ type: 'text', text: 'mismatch' }]];
  for (const value of blocks) {
    const message = { ...assistant(), blocks: value }; const before = structuredClone(message);
    assert.throws(() => summaryMaterial([message]), corrupt); assert.deepEqual(message, before);
  }
  for (const content of [undefined, null, 1]) {
    // A controlled malformed persisted value reaches this boundary with the same runtime shape.
    const message = { ...assistant(), content } as unknown as ConversationMessage;
    assert.throws(() => summaryMaterial([message]), corrupt);
  }
});

test('rolling uses real physical endpoints and visible slice before material projection', () => {
  const source = history(); source.splice(3, 0, { index: 3, role: 'tool', content: 'receipt', callRef: 'call-ref', createdAt: 'saved' });
  const synthetic = { role: 'user' as const, content: NOTE + '\n\nprior summary' };
  const projected = [source[0], synthetic, assistant(), source[3], { ...assistant(4), blocks: null }];
  const before = structuredClone({ source, projected });
  const material = body(summaryInput(source, 'main', { ...span, to: 4, toMessage: 'message:3' }, projected));
  const { content: _content, ...expected } = assistant();
  assert.deepEqual(material.messages, [synthetic, expected, source[3]]);
  assert.deepEqual(material.references, ['call-ref', 'input', 'main', 'message:1', 'message:2', 'message:3', 'provider-id']);
  assert.deepEqual({ source, projected }, before);
});

test('real compaction freezes one-body wire and reads original producers on warm/cold snapshots without IO', async t => {
  const reply = 'a'.repeat(12000); const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
  const text = (value: string): ModelResult => ({ text: value, stop: 'stop', blocks: [
    { type: 'reasoning', text: 'why🙂' }, { type: 'text', text: '' }, { type: 'text', text: value }, { type: 'reasoning', text: '' }] });
  const outcomes: ModelResult[] = [{ ...text('decision'), stop: 'tools', toolCalls: [{ id: 'provider-id', name: 'fetch', arguments: '{"q":"original"}' }] }, text(reply), text(summary), text('done')];
  const sent: ModelRequest[] = [];
  const protocol: ProviderProtocol = { async *stream(request) { sent.push(structuredClone(request)); const next = outcomes.shift(); assert.ok(next); yield { type: 'result', ...next }; } };
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-summary-material-')); const sessionId = randomUUID();
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['fetch'] });
  let reading = false; let decision: boolean | null = true; const seen: unknown[] = []; let executions = 0;
  const fetch = defineTool({ name: 'fetch', description: 'Fetch.', sources: ['original-source'], parameters: { type: 'object' }, execute: () => { executions++; return 'original receipt'; } });
  const servers: ReturnType<typeof createAgentServer>[] = [];
  const open = (next: ProviderProtocol) => {
    const server = createAgentServer({ dataDir, channels: [channel], registeredTools: [fetch], providers: [{ ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] }],
      protocol: next, resolveCredential: () => 'secret', authorize: access => {
        if (reading && access.tool) { seen.push(structuredClone({ tool: access.tool, sources: access.sources })); return decision; } return true;
      } }) as AgentServer;
    servers.push(server); return { server, session: server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL }) };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const { server, session } = open(protocol);
  assert.equal((await (await session.submit('first', 'q')).wait()).status, 'completed'); await session.whenIdle();
  const originals = [...session.journal.records].filter(([key]) => key.startsWith('request:')).map(([key, value]) => [key.slice(8), value] as const);
  // Producers do not yet save full blocks: this real Journal fixture explicitly
  // supplies the historical representation and does not claim producer coverage.
  const changes = [2, 4].map((index, ordinal) => {
    const [responseRef, saved] = originals[ordinal]; const request = saved as FrozenRequest & { result: ModelResult };
    const value = session.journal.records.get(`message:${index}`) as ConversationMessage;
    assert.equal(value.turnId, request.owner.turnId);
    return { id: `message:${index}`, value: { ...value, content: request.result.text, responseRef, blocks: request.result.blocks } };
  });
  session.appendBusiness(changes); const raw = structuredClone(changes);
  assert.deepEqual(await (await session.submit('second', 'u'.repeat(6000))).wait(), { status: 'completed', output: 'done' }); await session.whenIdle();
  const fact = [...session.journal.records].find(([key]) => key.startsWith('compaction:'))![1] as CompactionRecord;
  assert.ok(fact.replacement);
  const saved = (ref: string) => session.journal.records.get(`request:${ref}`) as FrozenRequest & { result: ModelResult; historySource: Record<string, unknown> };
  const frozen = saved(fact.summary); const source = saved(fact.source); const replacement = saved(fact.replacement);
  const wire = sent.find(request => request.payload.messages[1]?.content.startsWith('Historical source only;'))!;
  assert.ok(wire); assert.deepEqual(wire.payload.messages, frozen.messages);
  assert.deepEqual([fact.from, fact.to], [1, 5]);
  const selected = body(frozen).messages;
  assert.deepEqual(selected.map(message => message.index), [1, 2, 3, 4]);
  for (const change of raw) {
    const { content: _content, ...expected } = change.value;
    assert.deepEqual(selected.find(message => message.index === change.value.index), expected);
    assert.deepEqual(session.journal.records.get(change.id), change.value);
  }
  for (const request of [source, frozen, replacement]) {
    assert.equal(request.contextBudget!.estimatedInputTokens, estimateInputTokens(request));
    assert.deepEqual([request.contextBudget!.contextTokens, request.maxOutputTokens, request.contextBudget!.headroomTokens], [6000, 200, 0]);
  }
  const actualWire = { messages: wire.payload.messages.map(({ role, content }) => ({ role, content })) };
  assert.equal(frozen.contextBudget!.estimatedInputTokens, Math.ceil(Buffer.byteLength(JSON.stringify(actualWire), 'utf8') / 3));
  assert.ok(frozen.contextBudget!.estimatedInputTokens < 5800);
  const duplicate = structuredClone(frozen); const duplicateBody = body(duplicate);
  for (const item of duplicateBody.messages) if (item.role === 'assistant' && Array.isArray(item.blocks)) item.content = item.blocks.filter(block => block.type === 'text').map(block => block.text).join('');
  const header = frozen.messages[1].content.slice(0, frozen.messages[1].content.indexOf('\n') + 1);
  duplicate.messages[1].content = header + JSON.stringify(duplicateBody);
  assert.ok(estimateInputTokens(duplicate) >= 5800, 'the old repeated body cannot fit the unchanged budget');
  assert.deepEqual(replacement.historySource, source.historySource); assert.deepEqual(sent.at(-1)!.payload.messages, replacement.messages);
  const expected = [frozen.result, replacement.result];
  reading = true;
  for (const [index, ref] of [fact.summary, fact.replacement].entries()) assert.deepEqual(session.response(ref).blocks, expected[index].blocks);
  assert.equal(seen.length, 4);
  assert.ok(seen.every(value => JSON.stringify(value) === JSON.stringify({ tool: { name: 'fetch', arguments: { q: 'original' } }, sources: ['original-source'] })));
  for (const denied of [false, null] as const) {
    decision = denied;
    for (const ref of [fact.summary, fact.replacement]) assert.throws(() => session.response(ref), (value: unknown) => value instanceof ServiceError
      && value.code === (denied === false ? 'forbidden' : 'authorization-unavailable') && value.status === (denied === false ? 403 : 503));
  }
  decision = true; reading = false; await server.close();
  let coldCalls = 0; const cold = open({ async *stream() { coldCalls++; throw new Error('unexpected model'); } }).session;
  const before = readFileSync(cold.journal.path); const seq = cold.journal.seq; const records = structuredClone(cold.journal.snapshot());
  const snapshot = cold.journal.snapshot.bind(cold.journal);
  const captured = t.mock.method(cold.journal, 'snapshot', (options?: Parameters<typeof snapshot>[0]) => {
    const result = snapshot(options); if (options?.untilSeq === seq && options.seqs === undefined) result.set(`request:${fact.summary}`, duplicate); return result;
  });
  assert.throws(() => cold.response(fact.summary), corrupt); captured.mock.restore();
  t.mock.method(cold, 'recover', () => { throw new Error('unexpected recovery'); });
  t.mock.method(cold, 'secretFor', () => { throw new Error('unexpected credentials'); });
  t.mock.method(cold.journal, 'append', () => { throw new Error('unexpected append'); });
  t.mock.method(fs, 'readFileSync', () => { throw new Error('unexpected file IO'); }); syncBuiltinESMExports();
  const prior = useClock({ now() { throw new Error('unexpected clock'); }, callLater() { throw new Error('unexpected timer'); } });
  reading = true; seen.length = 0;
  try {
    for (const [index, ref] of [fact.summary, fact.replacement].entries()) {
      const delivered = cold.response(ref); assert.deepEqual({ text: delivered.text, blocks: delivered.blocks, stop: delivered.stop }, expected[index]);
    }
  } finally { useClock(prior); t.mock.restoreAll(); syncBuiltinESMExports(); }
  assert.equal(seen.length, 4); assert.equal(coldCalls, 0); assert.equal(executions, 1);
  assert.equal(cold.journal.seq, seq); assert.deepEqual(cold.journal.snapshot(), records); assert.deepEqual(readFileSync(cold.journal.path), before);
});
