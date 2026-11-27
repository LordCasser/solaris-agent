import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import { HEADINGS, NOTE } from '../src/core/context/compaction.js';
import { assistantToolCallsMessage, loadCalls, toolReceiptMessage, type CallRecord } from '../src/core/tool/records.js';
import { backgroundOrigins } from '../src/core/tool/backgroundMaterial.js';
import { producerRef } from '../src/core/tool/evidence.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { ModelEvent, ModelRequest, ModelToolCall } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { FactRead } from '../src/session/factRead.js';
import { captureHistory, checkedMessages } from '../src/session/history.js';
import { requestProducers } from '../src/session/requestMaterial.js';
import type { Authorize, Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const TOOL = 'background_report';
const CONTROL = 'background_task';
const RESOURCE = { id: 'R1', filter: 'x'.repeat(70_000) };
const REPORT = { text: 'Private report about R1. '.repeat(720) };
const SUMMARY = HEADINGS.map(heading => `${heading}\nA concise summary.`).join('\n');
const error = (code: string) => (value: unknown) => value instanceof ServiceError && value.code === code;
const done = (text: string): ModelEvent => ({ type: 'result', stop: 'stop', text });
const toolCall = (id: string, name: string, args: unknown): ModelToolCall => ({ id, name, arguments: JSON.stringify(args) });
const calls = (...toolCalls: ModelToolCall[]): ModelEvent => ({ type: 'result', text: '', stop: 'tools', toolCalls });
const control = (id: string, args: unknown) => calls(toolCall(id, CONTROL, args));
const begin = () => calls(toolCall('job', TOOL, { id: 'raw', filter: '' }));
const finish = (taskId: string) => control('collect', { action: 'wait', taskIds: [taskId] });
const last = (request: ModelRequest) => request.payload.messages.findLast(message => message.role !== 'system')!;

function continuation(content: string): string {
  const ref = /p1\.[0-9a-f]{64}/.exec(content)?.[0];
  assert.ok(ref, 'the collecting receipt publishes its own continuation');
  return ref;
}

function fixture(t: TestContext, stream: (request: ModelRequest) => AsyncGenerator<ModelEvent>, authorize: Authorize, delegation = false) {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-background-material-'));
  const result = Promise.withResolvers<typeof REPORT>();
  const requests: ModelRequest[] = [];
  const identity = { channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL };
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'PARENT',
    tools: [TOOL], background: { allowDetach: true },
    ...(delegation ? { delegation: { maxGeneration: 2, maxChildren: 2, targets: {
      leaf: { model: 'prov/text', instructions: 'LEAF', tools: [TOOL], end: { type: 'object' } },
    } } } : {}),
  });
  const job = defineTool({ name: TOOL, description: 'Load the report for one resource.', sources: ['reports'],
    parameters: { type: 'object', properties: { id: { type: 'string' }, filter: { type: 'string' } }, required: ['id', 'filter'] },
    parse: () => RESOURCE, background: { foregroundTimeoutMs: 100, maxLifetimeMs: 8000, allowDetach: true },
    execute: (_args, context) => {
      context.signal!.addEventListener('abort', () => result.resolve(REPORT), { once: true });
      return result.promise;
    },
  });
  const open = () => createAgentServer({ dataDir: dir, channels: [channel], registeredTools: [job],
    providers: [{ ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens: 24_000 }] }],
    authorize, resolveCredential: () => 'secret', protocol: { stream(request) { requests.push(request); return stream(request); } },
  }) as AgentServer;
  let server = open();
  const session = server.createSession(identity);
  t.after(async () => { result.resolve(REPORT); await server.close(); rmSync(dir, { recursive: true, force: true }); });
  return { session, result, requests, reopen: async () => { await server.close(); server = open(); return server.openSession(identity); } };
}

async function turn(session: Session, id: string) {
  return (await session.submit(id, id)).wait();
}

test('background dependencies require the committed targets and earlier pairs on the selected conversation path', () => {
  const when = '2025-01-01T00:00:00.000Z';
  const scope = { requestId: 'input', turnId: 'turn' };
  const first: CallRecord = { ...scope, callRef: randomUUID(), name: TOOL, status: 'backgrounded', rawArguments: '{}', prepared: { id: 'first' }, sources: ['first'] };
  const second: CallRecord = { ...first, callRef: randomUUID(), prepared: { id: 'second' }, sources: ['second'] };
  const targets = [second.callRef, first.callRef];
  const wait: CallRecord = { ...scope, callRef: randomUUID(), name: CONTROL, rawArguments: '{}', status: 'succeeded',
    prepared: { action: 'wait', taskIds: targets, mode: 'all', until: 'terminal', timeoutMs: 30000 }, backgroundOriginRefs: targets,
  };
  const entry = (call: CallRecord) => ({ callRef: call.callRef, id: call.callRef, name: call.name, arguments: call.rawArguments });
  const receipt = (index: number, call: CallRecord) => toolReceiptMessage(index, call.callRef, call.name, '{}', false, when, call.requestId, call.turnId);
  const declaration = assistantToolCallsMessage(1, [first, second, wait].map(entry), when, scope.requestId, scope.turnId);
  const messages = [declaration, receipt(2, first), receipt(3, second), receipt(4, wait)];
  const records = new Map<string, unknown>([first, second, wait].map(call => [`call:${call.callRef}`, call]));
  records.set(`input:${scope.requestId}`, { ...scope, branchId: 'A' });

  assert.deepEqual(backgroundOrigins(records, messages, wait), [second, first]);
  assert.throws(() => backgroundOrigins(records, messages, { ...wait, backgroundOriginRefs: [...targets].reverse() }), error('corrupt-session'));
  assert.throws(() => backgroundOrigins(records, messages, { ...wait, backgroundOriginRefs: [second.callRef] }), error('corrupt-session'));
  assert.throws(() => backgroundOrigins(new Map(records).set(`call:${second.callRef}`, { ...second, status: 'succeeded' }), messages, wait), error('corrupt-session'));
  const differentConversation = [{ ...declaration, toolCalls: [first, wait].map(entry) }, receipt(2, first), receipt(4, wait)];
  assert.throws(() => backgroundOrigins(records, differentConversation, wait), error('corrupt-session'));
  assert.throws(() => backgroundOrigins(records, [declaration, receipt(2, first), receipt(3, wait), receipt(4, second)], wait), error('corrupt-session'));
  const futureSibling = { ...declaration, toolCalls: [first, wait, second].map(entry) };
  assert.throws(() => backgroundOrigins(records, [futureSibling, ...messages.slice(1)], wait), error('corrupt-session'));
  const siblingOnly = new Map(records);
  siblingOnly.delete(`call:${second.callRef}`);
  assert.throws(() => backgroundOrigins(siblingOnly, messages, wait), error('corrupt-session'));

  const forkWait: CallRecord = { ...wait, requestId: 'fork-input', turnId: 'fork-turn' };
  const forkRecords = new Map(records).set(`call:${wait.callRef}`, forkWait);
  forkRecords.set('input:fork-input', { requestId: 'fork-input', turnId: 'fork-turn', branchId: 'B' });
  const forkMessages = [{ ...declaration, toolCalls: [first, second].map(entry) }, ...messages.slice(1, 3),
    assistantToolCallsMessage(4, [entry(forkWait)], when, forkWait.requestId, forkWait.turnId), receipt(5, forkWait)];
  assert.throws(() => backgroundOrigins(forkRecords, forkMessages, forkWait), error('corrupt-session'));
});

test('a later Turn collects one original resource and preserves its read permission through pages, compaction and cold open', { timeout: 12000 }, async t => {
  let taskId = '';
  let policy: boolean | null = true;
  let pageAuthorizationAt: number | undefined;
  let deniedPage = false;
  const checkedPage: string[] = [];
  const env = fixture(t, async function* (request) {
    if (request.payload.messages.some(message => message.content.startsWith('Historical source only;'))) { yield done(SUMMARY); return; }
    const message = last(request);
    if (message.role === 'user') {
      if (message.content === 'start') { yield begin(); return; }
      if (message.content === 'collect') { env.result.resolve(REPORT); yield finish(taskId); return; }
      if (message.content === 'with-summary') {
        yield calls(toolCall('precise', 'recall', { ref: 'collect', limit: 256 }),
          toolCall('lexical', 'recall', { query: 'Private report about R1' }),
          toolCall('no-match', 'recall', { query: 'zzznonsuchwordzzz' }));
        return;
      }
      yield done(message.content === 'tail' ? 'This is the recent tail. '.repeat(1000) : 'verified'); return;
    }
    if (message.role === 'tool' && message.callId === 'job') {
      ({ taskId } = JSON.parse(message.content));
      assert.match(taskId, /^[a-f0-9-]+$/);
      yield control('detach', { action: 'detach', taskId }); return;
    }
    if (message.role === 'tool' && message.callId === 'detach') { yield done('detached'); return; }
    if (message.role === 'tool' && message.callId === 'collect') {
      const artifactRef = continuation(message.content);
      yield calls(toolCall('page-ok', 'read_artifact', { artifactRef, offset: 0, limit: 42 }),
        toolCall('page-denied', 'read_artifact', { artifactRef, offset: 0, limit: 13 }));
      return;
    }
    yield done('collected');
  }, access => {
    if (access.action !== 'read' || access.tool === undefined) return true;
    const { name, arguments: args } = access.tool;
    if (name === 'read_artifact' && (args as { limit?: number }).limit === 13 && pageAuthorizationAt === undefined) {
      pageAuthorizationAt = env.session.journal.seq;
    }
    const pageCheck = pageAuthorizationAt !== undefined && !deniedPage && env.session.journal.seq === pageAuthorizationAt;
    if (pageCheck) checkedPage.push(name);
    if (name !== TOOL) return true;
    assert.deepEqual(access.sources, ['reports']);
    assert.deepEqual(args, RESOURCE);
    if (!pageCheck) return policy;
    deniedPage = true;
    return false;
  });
  const { session } = env;
  assert.deepEqual(await turn(session, 'start'), { status: 'completed', output: 'detached' });
  const beforeCollection = session.journal.seq;
  const physical = session.journal.snapshot({ untilSeq: beforeCollection });
  const frozenNote = [...physical].find(([id, value]) => id.startsWith('request:')
    && (value as FrozenRequest).backgroundNotes?.some(note => note.taskId === taskId));
  assert.ok(frozenNote, 'the active task is saved in the request note');
  const [noteKey, noteValue] = frozenNote;
  const noteRequest = noteValue as FrozenRequest;
  // Exercise the note dependency independently of a copy of the tool receipt in the payload.
  physical.set(noteKey, { ...noteRequest, messages: noteRequest.messages.slice(0, 1) });
  const reader = new FactRead(session, physical);
  const noteProducers = requestProducers(session, physical, beforeCollection, noteKey.slice('request:'.length), reader);
  assert.deepEqual(noteProducers.map(({ call }) => call.callRef), [taskId]);
  policy = false;
  assert.throws(() => reader.authorize(noteProducers), error('forbidden'));
  policy = true;

  assert.deepEqual(await turn(session, 'collect'), { status: 'completed', output: 'collected' });

  const saved = [...loadCalls(session.journal.records).values()];
  const origin = saved.find(call => call.name === TOOL)!;
  const collection = saved.find(call => call.name === CONTROL && call.requestId === 'collect')!;
  const page = saved.find(call => call.name === 'read_artifact' && call.status === 'succeeded')!;
  const refused = saved.find(call => call.name === 'read_artifact' && call.error?.code === 'forbidden');
  assert.equal(origin.status, 'backgrounded');
  assert.equal(origin.callRef, taskId);
  assert.deepEqual(collection.backgroundOriginRefs, [origin.callRef]);
  assert.notEqual(collection.turnId, origin.turnId);
  assert.equal(origin.continuation, undefined);
  assert.ok(collection.continuation);
  assert.equal(collection.continuation.p1, producerRef(session.sessionId, collection.callRef, collection.continuation.kind));
  assert.equal(page.producerCallRef, collection.callRef);
  assert.equal(session.messages({ untilCommit: beforeCollection }).messages.some(message => message.callRef === collection.callRef), false);

  const scope = { requestId: 'collect', conversationId: 'main' };
  const evidence = { ...scope, callRef: collection.callRef, field: 'evidence' as const };
  const pageEvidence = { ...evidence, callRef: page.callRef };
  assert.match(session.readToolValue(evidence).text, /Private report about R1/);
  assert.ok(JSON.parse(session.readToolValue(pageEvidence).text).text.length > 0);
  assert.ok(session.toolFacts(scope).items.some(item => item.callRef === collection.callRef));
  policy = null;
  assert.throws(() => session.toolFacts(scope), error('authorization-unavailable'));
  assert.throws(() => session.readToolValue(pageEvidence), error('authorization-unavailable'));
  policy = true;

  assert.equal((await turn(session, 'tail')).status, 'completed');
  await session.whenIdle();
  const receipt = checkedMessages(session, captureHistory(session), 'conversation').find(message => message.callRef === collection.callRef)!;
  const compact = await session.compact({ operationId: 'compact-data', expectedHead: session.safePoints().branch! });
  assert.equal(compact.status, 'adopted');
  assert.ok(compact.coveredRange && compact.coveredRange.from <= receipt.index && compact.coveredRange.to > receipt.index);
  assert.equal((await turn(session, 'with-summary')).status, 'completed');
  assert.ok(env.requests.at(-1)!.payload.messages.some(message => message.content.includes(NOTE)));
  const frozen = [...session.journal.records].findLast(([id, record]) => id.startsWith('request:')
    && (record as FrozenRequest).owner.submissionId === 'with-summary')![0].slice('request:'.length);
  assert.ok(session.response(frozen));
  const recalled = [...loadCalls(session.journal.records).values()].filter(call => call.name === 'recall' && call.requestId === 'with-summary');
  assert.equal(recalled.length, 3);
  const recallValues = recalled.map(call => {
    assert.equal(call.status, 'succeeded');
    assert.equal(call.recallRequestRef, undefined);
    return { requestId: 'with-summary', conversationId: 'main', field: 'evidence' as const, callRef: call.callRef };
  });
  const values = recallValues.map(query => session.readToolValue(query).text);
  assert.equal(values.filter(value => value.includes('Private report about R1')).length, 2);
  assert.ok(values.some(value => value.includes('no-match')));
  for (const decision of [false, null] as const) {
    policy = decision;
    for (const query of recallValues) assert.throws(() => session.readToolValue(query), error(decision === false ? 'forbidden' : 'authorization-unavailable'));
  }
  policy = true;
  const reopened = await env.reopen();
  assert.match(reopened.readToolValue(evidence).text, /Private report about R1/);

  policy = false;
  assert.throws(() => reopened.messages(), error('forbidden'));
  assert.throws(() => reopened.toolFacts(scope), error('forbidden'));
  assert.throws(() => reopened.readToolValue(evidence), error('forbidden'));
  assert.throws(() => reopened.readToolValue(pageEvidence), error('forbidden'));
  for (const query of recallValues) assert.throws(() => reopened.readToolValue(query), error('forbidden'));
  assert.throws(() => reopened.response(frozen), error('forbidden'));
  const dispatched = env.requests.length;
  assert.deepEqual(await turn(reopened, 'no-retransmit'), { status: 'failed', code: 'forbidden' });
  assert.equal(env.requests.length, dispatched);
  policy = true;
  assert.match(reopened.readToolValue(evidence).text, /Private report about R1/);
  assert.deepEqual(checkedPage, ['read_artifact', CONTROL, TOOL]);
  assert.ok(refused);
  assert.equal(refused.evidence, undefined);
});

for (const revokeAt of ['page', 'consume'] as const) test(`a child handoff rechecks the original prepared resource at ${revokeAt}`, { timeout: 12000 }, async t => {
  const sent = Promise.withResolvers<void>();
  t.after(() => sent.resolve());
  let reference = '';
  let revoked = false;
  let pageCheck = false;
  let deniedPage = false;
  const questions: string[] = [];
  const env = fixture(t, async function* (request) {
    const message = last(request);
    if (request.payload.messages[0].content.includes('LEAF')) {
      if (message.role === 'user') { yield begin(); return; }
      if (message.role === 'tool' && message.callId === 'job') {
        const { taskId } = JSON.parse(message.content);
        env.result.resolve(REPORT);
        yield finish(taskId);
        return;
      }
      if (message.role === 'tool' && message.callId === 'collect') {
        reference = continuation(message.content);
        yield calls(toolCall('send', 'conversation_message', { mode: 'send', conversationId: 'main', content: 'Child report', artifactRef: reference }));
        return;
      }
      if (revokeAt === 'consume') revoked = true;
      sent.resolve();
      yield calls(toolCall('end', 'end', {}));
      return;
    }
    if (message.role === 'user' && message.content === 'start-parent') {
      yield calls(toolCall('child', 'conversation_create', { key: 'leaf', target: 'leaf', material: 'Load the report.' }));
      return;
    }
    if (message.role === 'tool' && message.callId === 'child') { await sent.promise; yield done('candidate'); return; }
    if (message.role === 'user' && message.content.includes('Child report')) {
      yield calls(toolCall('page-ok', 'read_artifact', { artifactRef: reference, offset: 0, limit: 37 }),
        toolCall('page-denied', 'read_artifact', { artifactRef: reference, offset: 0, limit: 19 }));
      return;
    }
    yield done('parent read');
  }, access => {
    if (access.action !== 'read' || !access.tool) return true;
    const { name, arguments: args } = access.tool;
    if (name === 'read_artifact' && (args as { limit?: number }).limit === 19 && !deniedPage) pageCheck = true;
    if (pageCheck) questions.push(name);
    if (name !== TOOL) return true;
    assert.deepEqual(args, RESOURCE);
    assert.deepEqual(access.sources, ['reports']);
    if (!pageCheck) return !revoked;
    pageCheck = false;
    deniedPage = true;
    return false;
  }, true);
  const { session } = env;
  const result = await turn(session, 'start-parent');
  const snapshot = captureHistory(session);
  const history = checkedMessages(session, snapshot, 'conversation');
  const collected = [...loadCalls(snapshot.records).values()].find(call => call.name === CONTROL && call.status === 'succeeded');
  assert.ok(collected?.continuation);
  assert.equal(collected.continuation.p1, reference);
  if (revokeAt === 'consume') {
    assert.deepEqual(result, { status: 'failed', code: 'conversation-forbidden' });
    assert.equal(history.some(message => message.inboxId !== undefined), false);
    assert.equal(env.requests.some(request => !request.payload.messages[0].content.includes('LEAF')
      && request.payload.messages.some(message => message.content.includes('Child report'))), false);
    return;
  }
  assert.deepEqual(result, { status: 'completed', output: 'parent read' });
  assert.deepEqual(questions, ['read_artifact', CONTROL, TOOL]);
  const handedOff = history.find(message => message.handoff !== undefined)?.handoff;
  assert.equal(handedOff?.producerCallRef, collected.callRef);
  const page = [...loadCalls(snapshot.records).values()].find(call => call.name === 'read_artifact' && call.status === 'succeeded')!;
  assert.equal(page.producerCallRef, collected.callRef);
  const value = { requestId: 'start-parent', conversationId: 'main', callRef: page.callRef, field: 'evidence' as const };
  assert.ok(JSON.parse(session.readToolValue(value).text).text.length > 0);
  revoked = true;
  assert.throws(() => session.readToolValue(value), error('forbidden'));
});
