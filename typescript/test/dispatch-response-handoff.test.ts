/** Internal dispatch handoff; message/terminal/cache producers are tested separately. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineWorkflowChannel } from '../src/index.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import { buildInteractiveMessages } from '../src/core/context/messages.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import { compactBeforeDispatch } from '../src/core/execution/compaction.js';
import type { FrozenAnswer } from '../src/core/execution/compaction.js';
import { dispatchAttempt } from '../src/core/execution/dispatch.js';
import type { AttemptDispatch, FailurePolicy } from '../src/core/execution/dispatch.js';
import { invocationPort } from '../src/core/execution/workflow/invocation.js';
import { succeededAttempt } from '../src/core/model/attempt.js';
import type { AttemptRecord } from '../src/core/model/attempt.js';
import { buildRequest } from '../src/core/model/request.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const provider = { ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens: 6000, maxOutputTokens: 200 }] };
const model = provider.models[0];
const policy: FailurePolicy = {
  recordsUnsent: true, keepsCause: true, deadlineFirst: false, settlesUnknown: false,
  fail: code => assert.fail(`unexpected failure: ${code}`),
  cancel: () => assert.fail('unexpected cancellation'),
};
function event() {
  // This extra field enters through the actual protocol stream at runtime.
  return { type: 'result', text: '雪🙂', blocks: [{ type: 'reasoning', text: 'why' }, { type: 'text', text: '雪🙂' }],
    stop: 'tools', toolCalls: [{ id: 'call', name: 'probe', arguments: '{}' }],
    usage: { input: 7, output: 2 }, finalFields: ['input', 'output'], responseRef: 'provider-forgery' } satisfies ModelEvent & { responseRef: string };
}
function frozen(): FrozenAnswer {
  const request = buildRequest({ model: 'prov/text', sampling: {} }, { provider, entry: model }, [{ role: 'user', content: 'hello' }], {
    origin: 'investigation', purpose: 'answer', owner: { submissionId: 'r1' },
  });
  return { requestRef: request.ref, record: request.record };
}
function dispatch(request: FrozenAnswer, protocol: ProviderProtocol, record: AttemptDispatch['record']): AttemptDispatch {
  return { requestRef: request.requestRef, request: request.record, provider, protocol, record,
    signal: new AbortController().signal, deadlineAt: undefined, secret: () => 'secret', authorizeSources: () => {} };
}
function object(value: unknown): Record<string, unknown> {
  assert.ok(typeof value === 'object' && value !== null && !Array.isArray(value));
  return value as Record<string, unknown>;
}

for (const adopted of [true, false]) {
  test(`record ${adopted} returns independent complete fields with only an adopted dispatch reference`, async () => {
    const source = event(); const original = structuredClone(source); const request = frozen();
    const attempts: AttemptRecord[] = [];
    let calls = 0;
    const result = await dispatchAttempt(dispatch(request, { async *stream() { calls += 1; yield source; } }, attempt => {
      attempts.push(attempt); return attempt.status === 'pending' || adopted;
    }), policy);
    assert.ok(result !== null);
    assert.equal(object(result).responseRef, adopted ? request.requestRef : undefined);
    assert.equal(Object.hasOwn(result, 'responseRef'), adopted);
    const { responseRef: _forgery, ...fields } = original;
    assert.deepEqual(result, { ...fields, ...(adopted ? { responseRef: request.requestRef } : {}) });
    assert.equal(calls, 1);
    assert.deepEqual(attempts.map(attempt => attempt.status), ['pending', 'succeeded']);
    const terminal = attempts[1];
    assert.ok(terminal.status === 'succeeded');
    assert.equal(Object.hasOwn(terminal, 'responseRef'), false);
    assert.notEqual(result, source);
    assert.notEqual(result.blocks, source.blocks);
    assert.notEqual(result.blocks, terminal.blocks);
    result.text = 'caller changed';
    result.blocks![0].text = 'caller changed';
    assert.deepEqual(source, original);
    assert.deepEqual(terminal.blocks, original.blocks);
    assert.equal(terminal.text, original.text);
  });
}

test('a refused pending attempt still returns null without sampling', async () => {
  let calls = 0;
  assert.equal(await dispatchAttempt(dispatch(frozen(), { async *stream() { calls += 1; yield event(); } }, () => false), policy), null);
  assert.equal(calls, 0);
});

/** Keep one real workflow input active without sampling or writing a producer. */
async function activeSession(t: TestContext) {
  const entered = Promise.withResolvers<void>(); const finish = Promise.withResolvers<void>();
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-dispatch-handoff-'));
  const channel = defineWorkflowChannel({ name: 'handoff', version: '1', initial: content => content,
    execute: { configurations: { sample: { model: 'prov/text', instructions: 'Answer.' } } },
    advance: async (_progress, ctx) => { entered.resolve(); await finish.promise; ctx.finish('done'); },
  });
  const server = createAgentServer({ dataDir, channels: [channel], providers: [provider], authorize: () => true,
    resolveCredential: () => 'secret', protocol: { async *stream() { assert.fail('unexpected workflow sampling'); } },
  }) as AgentServer;
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  await entered.promise;
  t.after(async () => {
    finish.resolve();
    try { await session.whenIdle(); await server.close(); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });
  return { session, finish, submission };
}
function persist(session: Session, request: FrozenAnswer): void {
  session.appendBusiness([{ id: `request:${request.requestRef}`, value: request.record }]);
}
function assertAdopted(session: Session, ref: string): void {
  const revisions = session.journal.versions(`request:${ref}`);
  const terminal = session.journal.versions(`attempt:${ref}:1`).at(-1)!;
  assert.equal(revisions.length, 2);
  assert.equal(revisions.at(-1)!.commitSeq, terminal.commitSeq);
  const attempt = object(terminal.value);
  assert.equal(attempt.responseRef, ref);
  assert.deepEqual(object(revisions.at(-1)!.value).result, { text: attempt.text, blocks: attempt.blocks, stop: attempt.stop });
}

test('real Session adoption hands off its exact reference with result and attempt in the original batch', async t => {
  const { session } = await activeSession(t); const request = frozen(); persist(session, request);
  const before = session.journal.seq;
  const result = await dispatchAttempt({ ...dispatch(request, { async *stream() { yield event(); } }, attempt => session.recordAttempt(request.requestRef, attempt)),
    attemptObservation: (ref, number) => session.attemptObservation(ref, number),
  }, policy);
  assert.ok(result !== null);
  assert.equal(object(result).responseRef, request.requestRef);
  assert.equal(session.journal.seq, before + 2, 'only pending and original successful adoption batches');
  assertAdopted(session, request.requestRef);
  const snapshot = session.journal.snapshot();
  result.blocks![0].text = 'caller changed';
  assert.deepEqual(session.journal.snapshot(), snapshot);
});

test('an already adopted result cannot lend its reference to a refused late result', async t => {
  const { session } = await activeSession(t); const request = frozen(); persist(session, request);
  let snapshot: Map<string, unknown> | undefined; let seq = 0;
  const protocol: ProviderProtocol = { async *stream() {
    assert.equal(session.recordAttempt(request.requestRef, succeededAttempt({ text: 'earlier canonical', stop: 'stop' })), true);
    snapshot = session.journal.snapshot(); seq = session.journal.seq;
    yield event();
  } };
  const result = await dispatchAttempt(dispatch(request, protocol, attempt => session.recordAttempt(request.requestRef, attempt)), policy);
  assert.ok(result !== null);
  assert.equal(result.text, '雪🙂');
  assert.equal(Object.hasOwn(result, 'responseRef'), false);
  assert.equal(result.stop, 'tools');
  assert.deepEqual(result.toolCalls, event().toolCalls);
  assert.equal(session.journal.seq, seq);
  assert.deepEqual(session.journal.snapshot(), snapshot);
  assert.equal(object(object(session.journal.records.get(`request:${request.requestRef}`)).result).text, 'earlier canonical');
});

for (const refusal of ['cancel', 'close', 'invocation'] as const) {
  test(`real ${refusal} refusal preserves a received result for late pairing without a reference or new batch`, async t => {
    const h = await activeSession(t); const request = frozen(); persist(h.session, request);
    const revoked = new AbortController();
    const bound = invocationPort(h.session.workflow!, revoked.signal, () => {}, () => {});
    let snapshot: Map<string, unknown> | undefined; let seq = 0;
    const protocol: ProviderProtocol = { async *stream() {
      if (refusal === 'invocation') revoked.abort();
      else {
        const stopping = refusal === 'cancel' ? h.session.cancel() : h.session.close();
        h.finish.resolve();
        await stopping;
      }
      snapshot = h.session.journal.snapshot(); seq = h.session.journal.seq;
      yield event();
    } };
    // Deliberately leave the local wait un-aborted to reach the received-result
    // refusal branch, after the real owner has stopped or revoked its invocation.
    const result = await dispatchAttempt(dispatch(request, protocol, attempt => refusal === 'invocation'
      ? bound.recordAttempt(request.requestRef, attempt) : h.session.recordAttempt(request.requestRef, attempt)), policy);
    assert.ok(result !== null);
    assert.equal(result.text, '雪🙂');
    assert.deepEqual(result.blocks, event().blocks);
    assert.equal(result.stop, 'tools');
    assert.deepEqual(result.toolCalls, event().toolCalls);
    assert.equal(Object.hasOwn(result, 'responseRef'), false);
    assert.equal(h.session.journal.seq, seq);
    assert.deepEqual(h.session.journal.snapshot(), snapshot);
    assert.equal(object(h.session.journal.records.get(`request:${request.requestRef}`)).result, undefined);
  });
}

test('actual compaction returns a final FrozenAnswer whose replacement reference is handed off', async t => {
  const { session } = await activeSession(t);
  const createdAt = '2026-01-01T00:00:00.000Z';
  const original: ConversationMessage[] = [
    { index: 0, role: 'system', content: 'Answer briefly.', createdAt },
    { index: 1, role: 'user', content: 'q1', createdAt, requestId: 'r1', turnId: 'previous' },
    { index: 2, role: 'assistant', content: 'a'.repeat(12000), createdAt, requestId: 'r1', turnId: 'previous' },
    { index: 3, role: 'user', content: 'u'.repeat(6000), createdAt, requestId: 'r1', turnId: 'current' },
  ];
  const previous = buildRequest({ model: 'prov/text', sampling: {} }, { provider, entry: model }, [{ role: 'user', content: 'q1' }], {
    origin: 'interactive-turn', purpose: 'answer', owner: { submissionId: 'r1', conversationKey: 'conversation', turnId: 'previous' },
  });
  session.appendBusiness([
    { id: 'conversation', value: { conversationId: 'main', kind: 'interactive', createdAt } },
    { id: 'message:0', value: original[0] }, { id: 'message:1', value: original[1] },
    { id: `request:${previous.ref}`, value: previous.record },
  ]);
  assert.equal(session.recordAttempt(previous.ref, succeededAttempt({ text: original[2].content, stop: 'stop' })), true);
  session.appendBusiness([{ id: 'message:2', value: original[2] }, { id: 'message:3', value: original[3] }]);
  const history = session.workflow!.readContext('conversation');
  const source = buildRequest({ model: 'prov/text', sampling: {} }, { provider, entry: model }, buildInteractiveMessages(history.messages), {
    origin: 'interactive-turn', purpose: 'answer', owner: { submissionId: 'r1', conversationKey: 'conversation', turnId: 'current' },
  });
  source.record.historySource = structuredClone(history.historySource);
  const initial = { requestRef: source.ref, record: source.record }; persist(session, initial);
  const sent: ModelRequest[] = [];
  const protocol: ProviderProtocol = { async *stream(request) {
    sent.push(structuredClone(request));
    if (sent.length === 1) yield { type: 'result', text: HEADINGS.map(heading => `${heading}\n无记录`).join('\n'), stop: 'stop' };
    else yield event();
  } };
  const final = await compactBeforeDispatch({ provider, model, protocol, signal: new AbortController().signal, deadlineAt: undefined,
    settled: () => false, check: () => {}, secret: () => 'secret',
    recordAttempt: (ref, attempt) => session.recordAttempt(ref, attempt),
    append: changes => { session.appendBusiness(changes); return true; },
    authorizeSources: () => {},
  }, history, initial);
  assert.ok(final !== null);
  const fact = object(session.journal.records.get(`compaction:${source.ref}`));
  assert.equal(fact.source, source.ref);
  assert.equal(fact.replacement, final.requestRef);
  assert.equal(new Set([source.ref, fact.summary, final.requestRef]).size, 3);
  assert.equal(final.record.replaces, source.ref);
  assertAdopted(session, String(fact.summary));
  const before = session.journal.seq;
  const result = await dispatchAttempt(dispatch(final, protocol, attempt => session.recordAttempt(final.requestRef, attempt)), policy);
  assert.ok(result !== null);
  assert.equal(object(result).responseRef, final.requestRef);
  assert.equal(session.journal.seq, before + 2);
  assert.equal(sent.length, 2, 'one real summary and one replacement dispatch');
  assert.deepEqual(sent[1].payload.messages, final.record.messages);
  assertAdopted(session, final.requestRef);
  assert.equal(object(session.journal.records.get(`request:${source.ref}`)).result, undefined);
});
