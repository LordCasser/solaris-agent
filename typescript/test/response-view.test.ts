import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineWorkflowChannel, defineLoopChannel, ServiceError } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ModelResult, ProviderProtocol } from '../src/llm/types.js';
import { responseView } from '../src/core/surface/response.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const ordered = [{ type: 'reasoning' as const, text: '' }, { type: 'text' as const, text: '' }, { type: 'text' as const, text: '雪🙂' }, { type: 'text' as const, text: 'e\u0301' }];
const result: ModelResult = { text: '雪🙂e\u0301', blocks: ordered, stop: 'stop' };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const error = (code: string, status = 503) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;
function object(value: unknown): Record<string, unknown> { assert.ok(typeof value === 'object' && value !== null && !Array.isArray(value)); return value as Record<string, unknown>; }
function workspace(t: TestContext, channel: Channel, protocol: ProviderProtocol, window = 8192) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-response-view-')); let auth = 0; let samples = 0;
  const server = createAgentServer({ dataDir, channels: [channel], providers: [{ ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens: window }] }],
    authorize: () => { auth++; return true; }, resolveCredential: () => 'secret', protocol: { async *stream(request, signal) { samples++; yield* protocol.stream(request, signal); } } }) as AgentServer;
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { session, counts: () => [auth, samples] };
}
async function complete(session: ReturnType<typeof workspace>['session'], id = 'r1', content = 'hello') {
  assert.equal((await (await session.submit(id, content)).wait()).status, 'completed'); await session.whenIdle();
}
function checkAll(session: ReturnType<typeof workspace>['session']) {
  const records = session.journal.snapshot(); const seq = session.journal.seq;
  for (const [key, raw] of records) if (key.startsWith('request:')) {
    const request = object(raw); if (request.result == null) continue;
    const ref = key.slice(8); const saved = object(request.result); const view = responseView(records, seq, ref);
    assert.deepEqual(view, { sessionId: session.sessionId, requestRef: ref, commitSeq: seq, model: request.model, ...saved });
    assert.notEqual(view.blocks, saved.blocks);
    for (let i = 0; i < view.blocks.length; i++) assert.notEqual(view.blocks[i], (saved.blocks as unknown[])[i]);
  }
  return records;
}
for (const kind of ['generation', 'main', 'direct', 'workflow', 'loop'] as const) {
  test(`real ${kind} frozen canonical response is independent and has no side effects`, async t => {
    const program = { name: kind, version: '1', initial: (content: string) => content,
      execute: { configurations: { sample: { model: 'prov/text', instructions: 'Answer.', ...(kind === 'direct' ? {} : { end: END }) } } },
      advance: async (_p: unknown, ctx: import('../src/index.js').WorkflowContext) => ctx.finish(kind === 'direct' ? await ctx.request('stable', 'sample') : await ctx.investigate('probe', 'sample')) };
    const channel = kind === 'generation' ? defineGenerationChannel({ name: kind, version: '1', model: 'prov/text', instructions: 'Answer.' })
      : kind === 'main' ? defineInteractiveChannel({ name: kind, version: '1', model: 'prov/text', instructions: 'Answer.' })
      : kind === 'loop' ? defineLoopChannel({ ...program, intervalMs: 3600000 }) : defineWorkflowChannel(program);
    const h = workspace(t, channel, { async *stream() { yield { type: 'result', ...result, ...(kind === 'workflow' || kind === 'loop' ? { stop: 'tools', toolCalls: [{ id: 'end', name: 'end', arguments: '{"answer":"done"}' }] } : {}) }; } });
    await complete(h.session); const bytes = readFileSync(h.session.journal.path); const counts = h.counts();
    const records = checkAll(h.session); const seq = h.session.journal.seq; const ref = [...records.keys()].find(key => key.startsWith('request:'))!.slice(8);
    const before = structuredClone(records); const expected = responseView(records, seq, ref);
    assert.deepEqual(expected.blocks, ordered); expected.blocks[0].text = 'mutated';
    assert.deepEqual(records, before); assert.deepEqual(h.counts(), counts); assert.deepEqual(readFileSync(h.session.journal.path), bytes);
    if (kind === 'main') await complete(h.session, 'later');
    assert.deepEqual(responseView(records, seq, ref), { ...expected, blocks: ordered });
  });
}

test('selected metadata and canonical result errors preserve priority and never fall back to attempts', async t => {
  const h = workspace(t, defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.' }), { async *stream() { yield { type: 'result', ...result }; } });
  await complete(h.session); const records = checkAll(h.session); const seq = h.session.journal.seq;
  const key = [...records.keys()].find(key => key.startsWith('request:'))!; const ref = key.slice(8); const source = object(records.get(key));
  for (const bad of ['', null, undefined, 1, {}, []]) assert.throws(() => responseView(new Map(), seq, bad as string), error('response-not-found', 404));
  for (const ref of [' ', 'opaque / 字🙂']) assert.throws(() => responseView(records, seq, ref), error('response-not-found', 404));
  for (const absent of [undefined, null]) { records.set(key, { ...source, result: absent }); assert.throws(() => responseView(records, seq, ref), error('response-not-found', 404)); }
  for (const patch of [{ owner: null }, { owner: { submissionId: 'missing' } }, { model: '' }, { model: false }, { requestRef: 'wrong' }, { purpose: 'summary', summaryFor: ref }]) {
    records.set(key, { ...source, ...patch, result: null }); assert.throws(() => responseView(records, seq, ref), error('corrupt-session'));
  }
  const malformed = [false, [], {}, { ...result, extra: true }, { ...result, text: 1 }, { ...result, stop: 'unknown' }, { ...result, blocks: null },
    { ...result, blocks: [{ type: 'image', text: result.text }] }, { ...result, blocks: [{ type: 'text', text: 1 }] },
    { ...result, blocks: [{ type: 'text', text: result.text, extra: true }] }, { ...result, text: 'mismatch' },
    { ...result, [Symbol('extra')]: true }, { ...result, blocks: [{ type: 'text', text: result.text, [Symbol('extra')]: true }] }];
  for (const value of malformed) { records.set(key, { ...source, result: value }); assert.throws(() => responseView(records, seq, ref), error('corrupt-session')); }
  records.set(key, { ...source, contextBudget: false, maxOutputTokens: -1, historySource: false });
  for (const id of records.keys()) if (id.startsWith('attempt:')) records.delete(id);
  assert.deepEqual(responseView(records, seq, ref).blocks, ordered);
  for (const stop of ['stop', 'tools', 'length']) { records.set(key, { ...source, result: { text: '', stop, blocks: [] } }); assert.deepEqual(responseView(records, seq, ref).blocks, []); }
});

test('real shared steer, child and sender ask owners project without material qualification', async t => {
  let main = 0; let children = 0;
  const held = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>(); t.after(() => release.resolve());
  const call = (name: string, args: unknown = {}): ModelResult => ({ text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }] });
  const protocol: ProviderProtocol = { async *stream(request) {
    const messages = request.payload.messages;
    if (messages.at(-2)?.content.startsWith('Answer this inquiry only')) { yield { type: 'result', ...result }; return; }
    if (messages[0].content.includes('Child.')) { children++; yield { type: 'result', ...call('end', { answer: 'nested' }) }; return; }
    main++;
    if (main === 1) { yield { type: 'result', ...call('conversation_create', { key: 'child', target: 'worker' }) }; return; }
    if (main === 2) { yield { type: 'result', ...call('conversation_observe', { wait: true }) }; return; }
    if (main === 3) {
      const childId = /"conversationId":"([^"]+)"/.exec(messages.find(message => message.role === 'tool' && message.content.includes('conversationId'))!.content)![1];
      yield { type: 'result', ...call('conversation_message', { mode: 'ask', conversationId: childId, content: 'what?' }) }; return;
    }
    if (main === 4) { held.resolve(); await release.promise; }
    yield { type: 'result', ...result };
  } };
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', delegation: {
    maxGeneration: 1, maxChildren: 2, targets: { worker: { model: 'prov/text', instructions: 'Child.', end: END } },
  } });
  const { session } = workspace(t, channel, protocol);
  const first = await session.submit('r1', 'go'); await held.promise; const steer = await session.submit('steer', 'same', { mode: 'steer' });
  release.resolve(); await Promise.all([first.wait(), steer.wait()]); await session.whenIdle();
  const records = checkAll(session); const requests = [...records].filter(([key]) => key.startsWith('request:')).map(([, value]) => object(value));
  assert.ok(children); assert.ok(requests.some(request => request.origin === 'child-interactive')); assert.ok(requests.some(request => request.purpose === 'ask'));
});

test('real summary and replacement owners retain their canonical results', async t => {
  const outcomes: ModelResult[] = [{ text: 'a'.repeat(12000), stop: 'stop' }, { text: HEADINGS.map(h => `${h}\n无记录`).join('\n'), stop: 'stop' }, result];
  const h = workspace(t, defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.' }), { async *stream() { const next = outcomes.shift(); assert.ok(next); yield { type: 'result', ...next }; } }, 6000);
  await complete(h.session, 'first', 'q1'); await complete(h.session, 'second', 'u'.repeat(6000));
  const records = checkAll(h.session); assert.ok([...records.values()].some(value => object(value).purpose === 'summary'));
  const summary = [...records.entries()].find(([key, value]) => key.startsWith('request:') && object(value).purpose === 'summary')!;
  const source = object(summary[1]).summaryFor;
  assert.ok([...records.values()].some(value => object(value).replaces === source));
});
