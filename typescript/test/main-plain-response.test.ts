/** Actual main plain responses cross the original completion and Journal boundaries. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineTool, defineWorkflowChannel } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import { terminalTurn } from '../src/core/conversation/turn.js';
import type { TurnOutcome, TurnRecord } from '../src/core/conversation/turn.js';
import { runTurn } from '../src/core/execution/interactive/turn.js';
import type { TurnContext } from '../src/core/execution/interactive/turn.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { chatCompletions, estimateInputTokens } from '../src/llm/protocol.js';
import type { ContentBlock, ModelEvent, ModelRequest, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import type { Session } from '../src/session/session.js';
import type { Change } from '../src/storage/journal.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import { clock, useClock } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const declaration = { name: 'chat', version: '1', model: 'prov/text', instructions: 'MAIN.' };
const chat = () => defineInteractiveChannel(declaration);
const largeProvider = { ...PROVIDER, models: [{ id: 'text', contextTokens: 1_000_000, maxOutputTokens: 200_000 }] };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
function mixed(large = false): ModelResult {
  const blocks: ContentBlock[] = [
    { type: 'reasoning', text: '考🙂"\\\n' }, { type: 'reasoning', text: '' },
    { type: 'text', text: '' }, { type: 'text', text: large ? '雪🙂"\\\n'.repeat(32_000) : '雪🙂"\\\n' },
    { type: 'text', text: 'e\u0301終' }, { type: 'reasoning', text: 'after' },
  ];
  return { text: blocks.filter(block => block.type === 'text').map(block => block.text).join(''), blocks, stop: 'stop' };
}
function object(value: unknown): Record<string, unknown> {
  assert.ok(value !== null && typeof value === 'object' && !Array.isArray(value)); return value as Record<string, unknown>;
}
function entries(session: Session, prefix: string): [string, Record<string, unknown>][] {
  return [...session.journal.records].filter(([id]) => id.startsWith(prefix)).map(([id, value]) => [id, object(value)]);
}
function input(session: Session, id = 'r1') { return object(session.journal.records.get(`input:${id}`)); }
function turn(session: Session, id = 'r1') { return object(session.journal.records.get(`turn:${input(session, id).turnId}`)); }
function assistants(session: Session): ConversationMessage[] {
  return entries(session, 'message:').filter(([id, value]) => /^message:\d+$/.test(id) && value.role === 'assistant').map(([, value]) => value as ConversationMessage);
}
function rows(session: Session): { seq: number; changes: Change[] }[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => {
    assert.ok(Buffer.byteLength(line + '\n') <= MAX_RECORD_BYTES); return JSON.parse(line);
  });
}
function space(t: TestContext, protocol: ProviderProtocol, channel: Channel = chat(), provider: Provider = largeProvider, tools: ToolDefinition[] = []) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-main-plain-')); const sessionId = randomUUID();
  const servers: ReturnType<typeof createAgentServer>[] = [];
  const open = (driver = protocol) => {
    const server = createAgentServer({ dataDir, channels: [channel], providers: [provider], registeredTools: tools,
      authorize: () => true, resolveCredential: () => 'secret', protocol: driver }) as AgentServer; servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL }) };
  };
  t.after(async () => { try { for (const server of servers) await server.close(); } finally { rmSync(dataDir, { recursive: true, force: true }); } });
  return { ...open(), open };
}
function bounded<T>(work: Promise<T>): Promise<T> {
  const result = Promise.withResolvers<T>();
  const timer = setTimeout(() => result.reject(new Error('main plain test exceeded 3 seconds')), 3000);
  void work.then(result.resolve, result.reject);
  return result.promise.finally(() => clearTimeout(timer));
}
async function until(ready: () => boolean) {
  await bounded((async () => { while (!ready()) await new Promise<void>(resolve => setImmediate(resolve)); })());
}
function assertPlain(session: Session, id: string, result: ModelResult) {
  const terminal = turn(session, id); const ref = terminal.responseRef; assert.equal(typeof ref, 'string');
  const requestId = `request:${ref}`; const request = object(session.journal.records.get(requestId));
  const owner = object(request.owner); const body = object(request.result);
  const expectedBlocks = result.blocks ?? (result.text === '' ? [] : [{ type: 'text', text: result.text }]);
  assert.deepEqual(body, { text: result.text, blocks: expectedBlocks, stop: 'stop' });
  assert.equal(owner.submissionId, terminal.requestId); assert.equal(owner.turnId, terminal.turnId); assert.equal(owner.conversationKey, 'conversation');
  assert.equal(object(request.historySource).conversationId, 'main'); assert.equal(terminal.output, result.text);
  assert.equal(Object.hasOwn(terminal, 'blocks'), false);
  const message = assistants(session).find(message => message.turnId === terminal.turnId && !message.toolCalls); assert.ok(message);
  assert.equal(message.responseRef, ref); assert.equal(message.content, result.text); assert.deepEqual(message.blocks, expectedBlocks);
  assert.equal(message.requestId, terminal.requestId); assert.equal(typeof message.createdAt, 'string');
  const adoption = session.journal.versions(requestId).at(-1)!;
  const attempt = session.journal.versions(`attempt:${ref}:1`).at(-1)!;
  assert.equal(adoption.commitSeq, attempt.commitSeq); assert.equal(object(attempt.value).responseRef, ref);
  const completion = session.journal.versions(`turn:${terminal.turnId}`).at(-1)!;
  assert.ok(adoption.commitSeq < completion.commitSeq, 'the original result is adopted before completion');
  assert.equal(session.journal.versions(`message:${message.index}`)[0].commitSeq, completion.commitSeq);
  const physical = rows(session).find(row => row.seq === completion.commitSeq)!;
  const storedMessage = object(physical.changes.find(change => change.id === `message:${message.index}`)!.value);
  const storedTurn = object(physical.changes.find(change => change.id === `turn:${terminal.turnId}`)!.value);
  assert.equal(Object.hasOwn(storedMessage, 'content'), false); assert.equal(Object.hasOwn(storedMessage, 'blocks'), false);
  assert.equal(Object.hasOwn(storedTurn, 'output'), false); assert.equal(storedTurn.responseRef, ref);
  return { message, ref: ref as string, request, completion, physical };
}

for (const [name, result] of [
  ['Unicode without blocks', { text: '雪🙂e\u0301', stop: 'stop' }], ['ordered mixed/empty blocks', mixed()],
  ['empty result', { text: '', stop: 'stop' }],
  ['reasoning with empty text', { text: '', blocks: [{ type: 'reasoning', text: 'why' }, { type: 'text', text: '' }], stop: 'stop' }],
] as [string, ModelResult][]) test(`public main ${name} saves the actual adopted reference and complete body`, async t => {
  const original = structuredClone(result); let calls = 0;
  const h = space(t, { async *stream() { calls++; yield { type: 'result', ...result, responseRef: 'provider-forgery' } as ModelEvent; } });
  assert.deepEqual(await (await h.session.submit('r1', 'go')).wait(), { status: 'completed', output: result.text });
  const saved = assertPlain(h.session, 'r1', original); assert.notEqual(saved.ref, 'provider-forgery');
  const response = h.session.response(saved.ref); const snapshot = h.session.journal.snapshot();
  if (response.blocks.length) response.blocks[0].text = 'reader changed';
  const page = h.session.messages(); assert.equal(page.messages.at(-1)?.content, original.text);
  if (saved.message.blocks!.length) saved.message.blocks![0].text = 'mirror changed';
  assert.deepEqual(h.session.journal.snapshot(), snapshot); assert.deepEqual(result, original);
  assert.equal(calls, 1);
});

test('300KB main answer remains one canonical artifact across turns, frozen payload, actual wire and cold reads', async t => {
  const first = mixed(true); assert.ok(Buffer.byteLength(first.text) >= 300_000);
  const original = structuredClone(first); const sent: ModelRequest[] = []; const wires: Record<string, unknown>[] = [];
  t.mock.method(globalThis, 'fetch', async (_url: unknown, init: RequestInit) => {
    wires.push(JSON.parse(String(init.body)));
    return new Response('data: {"choices":[{"index":0,"delta":{"content":"done"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n', { headers: { 'content-type': 'text/event-stream' } });
  });
  const protocol: ProviderProtocol = { async *stream(request, signal) {
    sent.push(structuredClone(request));
    if (sent.length === 1) yield { type: 'result', ...first };
    else yield* chatCompletions.stream(request, signal);
  } };
  const h = space(t, protocol);
  assert.deepEqual(await (await h.session.submit('r1', 'first')).wait(), { status: 'completed', output: original.text });
  const saved = assertPlain(h.session, 'r1', original);
  for (const id of ['r2', 'r3']) assert.deepEqual(await (await h.session.submit(id, id)).wait(), { status: 'completed', output: 'done' });
  assert.equal(sent.length, 3); assert.equal(wires.length, 2);
  for (const [at, request] of sent.slice(1).entries()) {
    assert.deepEqual(request.payload.messages.find(item => object(item).responseRef === saved.ref), saved.message);
    const wireMessages = wires[at].messages as Record<string, unknown>[];
    assert.deepEqual(wireMessages.find(item => item.role === 'assistant'), { role: 'assistant', content: original.text,
      reasoning_content: original.blocks!.filter(block => block.type === 'reasoning').map(block => block.text).join('') });
    assert.ok(wireMessages.every(item => !['index', 'turnId', 'requestId', 'responseRef', 'createdAt', 'callRef'].some(key => Object.hasOwn(item, key))));
    const frozen = entries(h.session, 'request:').find(([, value]) => (value.messages as unknown[]).some(item => object(item).responseRef === saved.ref)
      && object(value.owner).submissionId === `r${at + 2}`)!;
    const record = frozen[1] as unknown as FrozenRequest;
    assert.equal(record.contextBudget!.estimatedInputTokens, estimateInputTokens(request.payload));
    assert.equal(estimateInputTokens(request.payload), Math.ceil(Buffer.byteLength(JSON.stringify({ messages: wireMessages })) / 3));
    const stripped = structuredClone(request.payload);
    for (const message of stripped.messages) for (const key of ['index', 'turnId', 'requestId', 'responseRef', 'createdAt']) delete (message as unknown as Record<string, unknown>)[key];
    assert.equal(estimateInputTokens(stripped), estimateInputTokens(request.payload), 'private identity does not change E');
    for (const change of rows(h.session).flatMap(row => row.changes).filter(change => change.id === frozen[0])) {
      const nested = (object(change.value).messages as unknown[]).find(item => object(item).responseRef === saved.ref)!;
      assert.equal(Object.hasOwn(object(nested), 'content'), false); assert.equal(Object.hasOwn(object(nested), 'blocks'), false);
    }
  }
  assert.equal(readdirSync(h.session.journal.path.replace(/\.jsonl$/, '.artifacts')).length, 1);
  assert.equal(rows(h.session).flatMap(row => row.changes).filter(change => object(change.value).resultBody !== undefined).length, 1);
  assert.equal(h.session.messages().messages[1].content, original.text);
  const snapshot = h.session.journal.snapshot(); const bytes = readFileSync(h.session.journal.path);
  await h.server.close(); let coldCalls = 0;
  const cold = h.open({ async *stream() { coldCalls++; throw new Error('cold sample'); } });
  assert.deepEqual(cold.session.journal.snapshot(), snapshot); assertPlain(cold.session, 'r1', original);
  assert.deepEqual(cold.session.response(saved.ref).blocks, original.blocks);
  assert.deepEqual(await (await cold.session.submit('r1', 'ignored')).wait(), { status: 'completed', output: original.text });
  assert.equal(cold.session.messages().messages[1].content, original.text);
  assert.equal(coldCalls, 0); assert.equal(sent.length, 3); assert.deepEqual(readFileSync(cold.session.journal.path), bytes); assert.deepEqual(first, original);
});

test('final completion clocks drop the old reference, preserve steer members and promote the queue in the same terminal batch', async t => {
  for (const timing of [1, 2, 3]) await t.test(`completion clock ${timing}`, async child => {
    const entered = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>(); child.after(() => release.resolve());
    let calls = 0; const results = [{ text: 'old', stop: 'stop' }, mixed(), { text: 'queued answer', stop: 'stop' }] satisfies ModelResult[];
    const h = space(child, { async *stream() { const at = calls++; if (at === 0) { entered.resolve(); await release.promise; } yield { type: 'result', ...results[at] }; } });
    const original = await h.session.submit('r1', 'question'); await bounded(entered.promise);
    const queued = await h.session.submit('queued', 'next turn');
    const previous = clock(); let ticks = 0; let steer: ReturnType<Session['submit']> | undefined;
    useClock({ now: () => {
      if (!steer && entries(h.session, 'attempt:').some(([, value]) => value.status === 'succeeded') && ++ticks === timing) {
        if (timing === 1) queueMicrotask(() => { steer = h.session.submit('steer', 'direction', { mode: 'steer' }); });
        else steer = h.session.submit('steer', 'direction', { mode: 'steer' });
      }
      return previous.now();
    }, callLater: (ms, callback) => previous.callLater(ms, callback) });
    try {
      release.resolve(); assert.deepEqual(await bounded(original.wait()), { status: 'completed', output: results[1].text });
      assert.ok(steer); assert.deepEqual(await bounded((await steer).wait()), await original.wait());
      assert.deepEqual(await bounded(queued.wait()), { status: 'completed', output: 'queued answer' });
      const saved = assertPlain(h.session, 'r1', results[1]); const old = entries(h.session, 'request:').find(([, value]) => object(value.result).text === 'old')!;
      assert.notEqual(saved.ref, old[0].slice(8)); assert.ok(assistants(h.session).every(message => message.responseRef !== old[0].slice(8)));
      assert.equal(input(h.session, 'steer').turnId, turn(h.session).turnId); assert.equal(input(h.session, 'steer').delivery, 'claimed');
      assert.ok(saved.physical.changes.some(change => change.id === 'input:queued' && object(change.value).status === 'included'));
      assert.ok(saved.physical.changes.some(change => change.id === `turn:${input(h.session, 'queued').turnId}` && object(change.value).status === 'running'));
      assert.ok(saved.physical.changes.some(change => change.id.startsWith('message:') && object(change.value).role === 'user' && object(change.value).requestId === 'queued'));
      assert.equal(calls, 3);
    } finally { useClock(previous); }
  });
});

test('adopted candidates cannot mark a turn or assistant after completion-clock cancel, close or deadline', async t => {
  for (const action of ['cancel', 'close', 'deadline'] as const) await t.test(action, async child => {
    const previous = clock(); const base = Date.parse('2026-11-05T12:00:00Z'); let instant = base; let ticks = 0; let armed = true;
    const h = space(child, { async *stream() { yield { type: 'result', ...mixed() }; } }, defineInteractiveChannel({ ...declaration, limits: { timeoutMs: 60000 } }));
    let control: Promise<unknown> | undefined;
    useClock({ now: () => {
      if (armed && entries(h.session, 'attempt:').some(([, value]) => value.status === 'succeeded') && ++ticks === 3) {
        armed = false;
        if (action === 'cancel') control = h.session.cancel(); else if (action === 'close') control = h.session.close(); else instant = base + 60000;
      }
      return new Date(instant).toISOString();
    }, callLater: (ms, callback) => previous.callLater(ms, callback) });
    try {
      const submission = await h.session.submit('r1', 'question');
      assert.deepEqual(await bounded(submission.wait()), action === 'cancel' ? { status: 'cancelled' } : { status: 'failed', code: action === 'close' ? 'stop-unknown' : 'deadline' });
      if (control) await bounded(control);
      assert.equal(armed, false); assert.equal(assistants(h.session).length, 0); assert.equal(Object.hasOwn(turn(h.session), 'responseRef'), false);
      assert.equal(entries(h.session, 'request:').filter(([, value]) => value.result !== undefined).length, 1);
      assert.equal(entries(h.session, 'attempt:').filter(([, value]) => value.status === 'succeeded').length, 1);
      assert.ok(rows(h.session).flatMap(row => row.changes).every(change => !change.id.startsWith('turn:') || !Object.hasOwn(object(change.value), 'responseRef')));
    } finally { useClock(previous); }
  });
});

test('child completion join drops a candidate on steer and only the next real answer owns the main terminal reference', async t => {
  const childGate = Promise.withResolvers<void>(); const finalGate = Promise.withResolvers<void>(); const third = Promise.withResolvers<void>();
  t.after(() => { childGate.resolve(); finalGate.resolve(); }); let mainCalls = 0;
  const h = space(t, { async *stream(request) {
    if (request.payload.messages[0].content.includes('CHILD.')) { await childGate.promise; yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'child-end', name: 'end', arguments: '{"answer":"child done"}' }] }; }
    else if (++mainCalls === 1) yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'create', name: 'conversation_create', arguments: '{"key":"probe","target":"probe","material":"go"}' }] };
    else if (mainCalls === 2) yield { type: 'result', text: 'discarded candidate', stop: 'stop' };
    else { third.resolve(); await finalGate.promise; yield { type: 'result', ...mixed() }; }
  } }, defineInteractiveChannel({ ...declaration, delegation: { maxGeneration: 1, maxChildren: 1, targets: { probe: { model: 'prov/text', instructions: 'CHILD.', end: END } } } }));
  const original = await h.session.submit('r1', 'question');
  await until(() => h.session.delegation?.waiters.length === 1 && mainCalls === 2);
  const old = entries(h.session, 'request:').find(([, value]) => value.result && object(value.result).text === 'discarded candidate')!;
  assert.equal(Object.hasOwn(turn(h.session), 'responseRef'), false); assert.ok(assistants(h.session).every(message => message.responseRef !== old[0].slice(8)));
  const steer = await h.session.submit('steer', 'direction', { mode: 'steer' }); await bounded(third.promise); finalGate.resolve();
  await until(() => h.session.delegation?.waiters.length === 1); assert.equal(original.published(), false);
  childGate.resolve(); assert.deepEqual(await bounded(original.wait()), { status: 'completed', output: mixed().text });
  assert.deepEqual(await bounded(steer.wait()), await original.wait()); const saved = assertPlain(h.session, 'r1', mixed());
  assert.notEqual(saved.ref, old[0].slice(8)); assert.equal(mainCalls, 3);
});

test('original Journal non-body limit refuses the final batch without a ghost assistant, turn reference or queue promotion', async t => {
  const entered = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>(); t.after(() => release.resolve());
  const h = space(t, { async *stream() { entered.resolve(); await release.promise; yield { type: 'result', ...mixed() }; } });
  const original = await h.session.submit('r1', 'question'); await bounded(entered.promise);
  const queued = await h.session.submit('queued', 'later'); const beforeQueued = structuredClone(input(h.session, 'queued'));
  const append = h.session.journal.append.bind(h.session.journal); let rejected = 0;
  t.mock.method(h.session.journal, 'append', (changes: readonly Change[]) => {
    // Preserve the actual Journal size check while controlling a non-body batch field.
    if (changes.some(change => change.id.startsWith('turn:') && object(change.value).status !== 'running')) {
      rejected++; return append([...changes, { id: 'unrelated-cap-probe', value: { padding: 'x'.repeat(MAX_RECORD_BYTES) } }]);
    }
    return append(changes);
  });
  release.resolve(); assert.deepEqual(await bounded(original.wait()), { status: 'failed', code: 'record-too-large' }); await bounded(original.join());
  assert.ok(rejected > 0); assert.equal(turn(h.session).status, 'running'); assert.equal(Object.hasOwn(turn(h.session), 'responseRef'), false);
  assert.equal(assistants(h.session).length, 0); assert.deepEqual(input(h.session, 'queued'), beforeQueued); assert.equal(queued.published(), false);
  assert.equal(h.session.journal.records.has('unrelated-cap-probe'), false);
  const adoption = entries(h.session, 'request:').find(([, value]) => value.result)!; const ref = adoption[0].slice(8);
  const acceptedSeq = h.session.journal.versions(adoption[0]).at(-1)!.commitSeq;
  assert.equal(h.session.journal.seq, acceptedSeq); assert.equal(h.session.journal.versions(`attempt:${ref}:1`).at(-1)!.commitSeq, acceptedSeq);
  const snapshot = h.session.journal.snapshot(); t.mock.restoreAll(); await h.server.close();
  const cold = h.open({ async *stream() { throw new Error('cold sample'); } }); assert.deepEqual(cold.session.journal.snapshot(), snapshot);
});

test('investigation end, generation readOutput and host finish never acquire a plain terminal reference', async t => {
  const work = defineTool({ name: 'work', description: 'Work.', parameters: { type: 'object' }, execute: () => null });
  const endSchema = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
  for (const kind of ['end', 'generation', 'finish'] as const) await t.test(kind, async child => {
    const result: ModelResult = { text: 'same', stop: kind === 'end' ? 'tools' : 'stop', ...(kind === 'end' ? { toolCalls: [{ id: 'end', name: 'end', arguments: '{"answer":"same"}' }] } : {}) };
    let calls = 0;
    const channel = kind === 'end' ? defineWorkflowChannel({
      name: 'chat', version: '1', initial: content => content,
      execute: { configurations: { probe: { model: 'prov/text', instructions: 'Answer.', tools: ['work'], end: endSchema } } },
      advance: async (_progress, ctx) => { ctx.finish(await ctx.investigate('k', 'probe', 'go')); },
    })
      : kind === 'generation' ? defineGenerationChannel({ ...declaration, readOutput: text => text })
      : defineWorkflowChannel({ name: 'chat', version: '1', initial: content => content,
        execute: { configurations: { probe: { model: 'prov/text', instructions: 'Answer.' } } },
        advance: async (_progress, ctx) => { const text = await ctx.request('k', 'probe'); ctx.finish(text); } });
    const h = space(child, { async *stream() { calls++; yield { type: 'result', ...result }; } }, channel, largeProvider, kind === 'end' ? [work] : []);
    const expected = kind === 'end' ? { answer: 'same' } : 'same';
    assert.deepEqual(await (await h.session.submit('r1', 'go')).wait(), { status: 'completed', output: expected });
    const terminal = input(h.session);
    assert.equal(Object.hasOwn(terminal, 'responseRef'), false); assert.deepEqual(terminal.output, expected); assert.equal(calls, 1);
  });
});

test('controlled TurnContext without adoption keeps the original outcome shape; adopted handoff blocks and terminal are independent', async () => {
  for (const adopted of [false, true]) {
    const source = mixed(); let outcome: TurnOutcome | undefined; let canonical: unknown;
    const context: TurnContext = {
      channel: chat(), model: largeProvider.models[0], provider: largeProvider,
      protocol: { async *stream() { yield { type: 'result', ...source, responseRef: 'forged' } as ModelEvent; } },
      requestId: 'r1', turnId: 'turn', deadlineAt: undefined, tools: [], toolChain: null,
      selection: { record: {}, host: {
        bindingFor: key => key === 'prov/text' ? { provider: largeProvider, entry: largeProvider.models[0] } : undefined,
        presetFor: () => undefined,
      } },
      readContext: () => ({ historySource: { branchId: null, head: null, untilCommit: 0, conversationKey: 'conversation', conversationId: 'main' },
        messages: [{ index: 0, role: 'user', content: 'go', createdAt: 'time' }], original: [], records: new Map(), compaction: null, untilCommit: 0, recheck() {} }),
      settled: () => false, appendContext: () => true, recordSummaryAttempt: () => true,
      authorizeSources: () => {},
      readSources: () => true,
      skillCatalog: { entries: [], catalogBudgetTokens: 0 },
      executeDecision: () => true, resolveSecret: () => 'secret', stopUnknown: () => assert.fail('stop'), persistRequest() {},
      recordAttempt: (_ref, attempt) => { if (attempt.status === 'succeeded') canonical = structuredClone(attempt); return attempt.status === 'pending' || adopted; },
      settle: result => { outcome = result; },
    };
    await runTurn(context, new AbortController().signal); assert.ok(outcome); assert.equal(outcome.status, 'completed');
    if (outcome.status !== 'completed') assert.fail('completed');
    const running: TurnRecord = { turnId: 'turn', requestId: 'r1', status: 'running', startedAt: 'time' };
    const terminal = terminalTurn(running, outcome, 'finished');
    if (!adopted) {
      assert.deepEqual(outcome, { status: 'completed', output: source.text, answer: source.text });
      assert.deepEqual(terminal, { turnId: 'turn', requestId: 'r1', startedAt: 'time', finishedAt: 'finished', status: 'completed', output: source.text });
    } else {
      assert.ok(outcome.response); assert.notEqual(outcome.response.responseRef, 'forged');
      assert.equal(terminal.responseRef, outcome.response.responseRef); assert.equal(Object.hasOwn(terminal, 'blocks'), false);
      const before = structuredClone(canonical); outcome.response.blocks[0].text = 'caller changed'; assert.deepEqual(canonical, before); assert.deepEqual(source, mixed());
    }
  }
});

test('actual compaction completion references the replacement dispatch rather than the unsent source or summary', async t => {
  const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n'); const outcomes: ModelResult[] = [
    { text: 'a'.repeat(12000), stop: 'stop' }, { text: summary, stop: 'stop' }, mixed(),
  ]; let calls = 0;
  const provider = { ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] };
  const h = space(t, { async *stream() { const result = outcomes[calls++]; assert.ok(result); yield { type: 'result', ...result }; } }, chat(), provider);
  assert.equal((await (await h.session.submit('r1', 'q1')).wait()).status, 'completed');
  assert.deepEqual(await (await h.session.submit('r2', 'u'.repeat(6000))).wait(), { status: 'completed', output: mixed().text });
  const saved = assertPlain(h.session, 'r2', mixed()); const span = entries(h.session, 'compaction:')[0][1];
  assert.equal(saved.ref, span.replacement); assert.notEqual(saved.ref, span.source); assert.notEqual(saved.ref, span.summary);
  assert.equal(saved.request.replaces, span.source); assert.equal(calls, 3);
});
