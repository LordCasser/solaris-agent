/** A scheduled ACK and its later result keep their own preparation and read scope. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import { HEADINGS, checkedCompactions, sourceMessages } from '../src/core/context/compaction.js';
import { ASK_INSTRUCTION } from '../src/core/conversation/delegation/message.js';
import { dispatchAttempt } from '../src/core/execution/dispatch.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { providerRequest } from '../src/core/model/request.js';
import { recallUnits } from '../src/core/recall/recall.js';
import { parseCall } from '../src/core/tool/records.js';
import type { ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { captureHistory, checkedMessages } from '../src/session/history.js';
import { authorizeRecallItem, instanceOf } from '../src/session/recall.js';
import { authorizeSchedulingSources } from '../src/session/requestMaterial.js';
import type { Access, Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const SECRET = 'late origin evidence';
const LATE_FAILURE = 'report-unavailable';
const FAILURE_TEXT = `${LATE_FAILURE}: ${LATE_FAILURE}`;
const REQUEST = 'schedule-material';
const SCOPE = { requestId: REQUEST, conversationId: 'main' };
const error = (code: string) => (value: unknown) => value instanceof ServiceError && value.code === code;
type SchedulingMode = 'control' | 'overlap';

function call(id: string, queue: number, mode: SchedulingMode = 'control'): ModelToolCall {
  const args = mode === 'overlap' ? { resource: id } : { resource: id, queue_id: queue };
  return { id, name: 'work', arguments: JSON.stringify(args) };
}

function hasSchedulingNotice(scheduling: FrozenRequest['scheduling']): boolean {
  return scheduling !== undefined && (scheduling.version !== 5 || scheduling.xml !== undefined
    || scheduling.results.length > 0 || scheduling.allSettled === true);
}

/** A refusal must not carry the frozen notice, tool name, call id, or result text. */
function refused(code: string, hidden: readonly string[]) {
  return (value: unknown): boolean => {
    if (!(value instanceof ServiceError) || value.code !== code) return false;
    const rendered = JSON.stringify({ code: value.code, message: value.message, details: value.details ?? null });
    return hidden.every(item => item === '' || !rendered.includes(item));
  };
}

async function blockedSend(session: Session, record: FrozenRequest, ref: string): Promise<void> {
  const seen: ModelRequest['payload'][] = [];
  const protocol: ProviderProtocol = { async *stream({ payload }) {
    seen.push(structuredClone(payload));
    yield { type: 'result', text: 'should-not-send', stop: 'stop' };
  } };
  let failure: string | undefined;
  const outcome = await dispatchAttempt({
    request: record, requestRef: ref, attemptNumber: 2,
    provider: PROVIDER, protocol, signal: new AbortController().signal, deadlineAt: undefined,
    secret: () => 'secret', record: () => true, authorizeSources: request => session.authorizeAnswerSources(request),
  }, {
    recordsUnsent: false, keepsCause: true, deadlineFirst: true, settlesUnknown: false,
    fail: code => { failure = code; }, cancel: () => assert.fail('unexpected cancel'),
  });
  assert.equal(outcome, null);
  assert.equal(failure, 'forbidden');
  assert.equal(seen.length, 0);
}

function markerArguments(text: string): { artifactRef?: unknown } | undefined {
  for (const match of text.matchAll(/read_artifact\((\{.*?\})\)/g)) {
    try {
      const parsed = JSON.parse(match[1]) as { artifactRef?: unknown };
      if (typeof parsed.artifactRef === 'string' && parsed.artifactRef.startsWith('p1.')) return parsed;
    } catch { /* a later marker may be the saved continuation */ }
  }
  return undefined;
}

function artifactCall(request: ModelRequest): ModelToolCall {
  const texts = request.payload.messages.map(message => typeof message.content === 'string' ? message.content : '');
  const parsed = texts.flatMap(text => {
    const found = markerArguments(text);
    if (found !== undefined) return [found];
    try {
      const body = JSON.parse(text) as { results?: { content?: unknown }[] };
      return Array.isArray(body.results)
        ? body.results.flatMap(result => typeof result?.content === 'string' ? [markerArguments(result.content)] : [])
        : [];
    } catch {
      return [];
    }
  }).find(value => value !== undefined);
  assert.ok(parsed, `no saved projection marker in the delivery request: ${texts.join('\n').slice(-400)}`);
  return { id: 'page', name: 'read_artifact', arguments: JSON.stringify(parsed) };
}

function requests(session: Session) {
  return [...session.journal.records].flatMap(([key, value]) => key.startsWith('request:')
    && (value as FrozenRequest).owner.submissionId === REQUEST ? [{ ref: key.slice('request:'.length), record: value as FrozenRequest }] : []);
}

async function scenario(t: TestContext, { withSummary = false, fork = false, lateFailure = false, page = false, frozenOnly = false, mode = 'control' as SchedulingMode } = {}) {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-scheduling-material-'));
  const release = Promise.withResolvers<void>();
  const frozenAck = Promise.withResolvers<void>();
  const issued: ModelRequest[] = [];
  const observed: Access[] = [];
  let denial: boolean | null = true;
  let queuedAllowed = true;
  const revoked = new Map<string, boolean | null>();
  let recallRef: string | undefined;
  let discardedPath = fork;
  let oldStep = 0;
  const pending = Promise.withResolvers<void>();
  const protocol: ProviderProtocol = { async *stream(request) {
      if (discardedPath) {
        if (oldStep++ === 0) yield { type: 'result', text: '', stop: 'tools', toolCalls: [call('other-branch', 1, mode)] };
        else yield { type: 'result', text: 'off-path answer', stop: 'stop' };
        return;
      }
      issued.push({ ...request, payload: structuredClone(request.payload) });
      switch (issued.length) {
        case 1:
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [call('hold', 1, mode), call('late', 1, mode), call('fast', 2, mode)] };
          break;
        case 2:
          frozenAck.resolve();
          await pending.promise;
          yield { type: 'result', text: 'first candidate', stop: 'stop' };
          break;
        case 3:
          yield { type: 'result', text: SECRET, stop: 'tools', toolCalls: [page ? artifactCall(request) : call('derived', 2, mode)] };
          break;
        case 4:
          yield { type: 'result', text: `final ${SECRET}`, stop: 'stop' };
          break;
        case 5:
          yield { type: 'result', text: 'tail', stop: 'stop' };
          break;
        case 6:
          yield { type: 'result', text: HEADINGS.map(heading => `${heading}\nAlready recorded.`).join('\n'), stop: 'stop' };
          break;
        case 7:
          assert.ok(recallRef);
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'precise-recall', name: 'recall', arguments: JSON.stringify({ ref: recallRef }) }] };
          break;
        case 8:
          assert.ok(recallRef);
          yield { type: 'result', text: 'recalled', stop: 'stop' };
          break;
        default: assert.fail('unexpected provider request');
      }
  } };
  const work = defineTool({ name: 'work', description: 'Read one resource.', sources: ['work-scope'],
    parameters: { type: 'object', properties: { resource: { type: 'string' } }, required: ['resource'], additionalProperties: false },
    async execute(prepared) {
      const { resource } = prepared as { resource: string };
      if (resource === 'hold') {
        await release.promise;
        if (lateFailure) return FAILURE_TEXT;
      }
      if (resource === 'late' && lateFailure) throw new ServiceError(LATE_FAILURE);
      return resource === 'late' ? SECRET : resource;
    },
    ...(lateFailure || page ? { toModel: (value: unknown) => page && value === SECRET ? `${SECRET}\n${'LATEPAGE'.repeat(1024)}` : String(value) } : {}),
  });
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Read the named resources.', tools: ['work'],
    limits: { maxConcurrentTools: 2, timeoutMs: 20_000 }, toolScheduling: mode === 'overlap' ? { mode: 'overlap' } : {},
  });
  const provider = page ? { ...PROVIDER, models: [{ id: 'text', contextTokens: 16_384, maxOutputTokens: 512 }] } : PROVIDER;
  const server = createAgentServer({ dataDir: directory, channels: [channel], providers: [provider], registeredTools: [work], protocol,
    resolveCredential: () => 'secret', authorize: access => {
      if (access.action !== 'read' || access.tool?.name !== 'work') return true;
      observed.push(structuredClone(access));
      if (access.tool.arguments === null) return queuedAllowed;
      const resource = (access.tool.arguments as { resource?: string } | null)?.resource;
      if (resource !== undefined && revoked.has(resource)) return revoked.get(resource) ?? null;
      return resource === 'late' ? denial : true;
    },
  }) as AgentServer;
  t.after(async () => {
    release.resolve();
    pending.resolve();
    try { await server.close(); } finally { rmSync(directory, { recursive: true, force: true }); }
  });
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  let otherBranchCall: string | undefined;
  if (fork) {
    const { pointId } = session.safePoints().items[0];
    assert.equal((await (await session.submit('off-path', 'off-path input')).wait()).status, 'completed');
    await session.whenIdle();
    const expectedHead = session.safePoints().branch;
    assert.ok(expectedHead);
    const { items } = session.toolFacts({ ...SCOPE, requestId: 'off-path' });
    assert.equal(items.length, 1);
    otherBranchCall = items[0].callRef;
    session.rewind({ operationId: 'fork-scheduling', pointId, expectedHead });
    discardedPath = false;
  }
  const submission = await session.submit(REQUEST, withSummary ? 'source go. '.repeat(260) : 'go');
  await Promise.race([frozenAck.promise, submission.wait().then(result => {
    const checkpoint = [...session.journal.records].filter(([key]) => /^(?:attempt|call):/.test(key));
    assert.fail(`turn ended before ACK after ${issued.length} sends: ${JSON.stringify(result)} ${JSON.stringify(checkpoint)}`);
  })]);
  const early = requests(session)[1];
  const cut = early.record.historySource!.untilCommit;
  const snapshot = captureHistory(session, { untilCommit: cut });
  const oldMessages = checkedMessages(session, snapshot, 'conversation');
  const entry = oldMessages.flatMap(message => message.toolCalls ?? []).find(candidate => candidate.id === 'late');
  assert.ok(entry);
  const lateRef = entry.callRef;
  const oldCall = parseCall(lateRef, snapshot.records.get(`call:${lateRef}`));
  const receipt = oldMessages.find(message => message.callRef === lateRef);
  if (mode === 'control') {
    assert.equal(oldCall.schedule?.ack, 'queued');
    assert.equal(oldCall.dispatchStarted, false);
    assert.equal(oldCall.prepared, null);
    assert.equal(early.record.scheduling?.results.some(item => item.callRef === lateRef), false);
  }
  assert.ok(receipt);
  assert.equal(receipt.isError, false);
  assert.deepEqual(sourceMessages(snapshot.records, oldMessages, early.record.messages, 'main'), oldMessages);
  if (mode === 'control') assert.ok(early.record.scheduling?.origins.includes(lateRef));
  else {
    assert.equal(early.record.scheduling?.mode, 'overlap');
    assert.match(early.record.scheduling?.xml ?? '', /^<tasks view="active"/);
    assert.ok((early.record.scheduling?.origins.length ?? 0) > 0);
  }
  if (frozenOnly) {
    return {
      session, early, delivered: early, final: early, observed, issued, lateRef, cut, receipt, otherBranchCall,
      deny: (value: boolean | null) => { denial = value; },
      denyQueued: () => { queuedAllowed = false; },
      revoke: (resource: string, decision: boolean | null = false) => { revoked.set(resource, decision); },
      find: (ref: string) => { recallRef = ref; return session.submit('recall', 'retrieve the original response'); },
    };
  }
  const terminal = Promise.withResolvers<void>();
  if (parseCall(lateRef, session.journal.records.get(`call:${lateRef}`)).status !== 'running') terminal.resolve();
  const append = session.journal.append.bind(session.journal);
  const observer = t.mock.method(session.journal, 'append', (changes: Parameters<Session['journal']['append']>[0]) => {
    const seq = append(changes);
    if (changes.some(({ id }) => id === `call:${lateRef}`)
      && parseCall(lateRef, session.journal.records.get(`call:${lateRef}`)).status !== 'running') terminal.resolve();
    return seq;
  });
  try {
    release.resolve();
    await Promise.race([terminal.promise, submission.wait().then(result => assert.fail(`turn ended before the late result: ${JSON.stringify(result)}`))]);
  } finally { observer.mock.restore(); }
  pending.resolve();
  const result = await submission.wait();
  assert.equal(result.status, 'completed', JSON.stringify(result));
  assert.equal(issued.length, 4);
  const [, , delivered, final] = requests(session);
  const actual = parseCall(lateRef, session.journal.records.get(`call:${lateRef}`));
  assert.equal(actual.status, lateFailure ? 'failed' : 'succeeded');
  assert.equal(actual.schedule?.ack, mode === 'control' ? 'queued' : 'running');
  assert.deepEqual(actual.prepared, { resource: 'late' });
  assert.equal(delivered.record.scheduling?.results.find(item => item.callRef === lateRef)?.content, actual.schedule?.content);
  assert.ok(final.record.schedulingHistory?.some(item => item.responseRef === delivered.ref));
  return {
    session, early, delivered, final, observed, issued, lateRef, cut, receipt, otherBranchCall,
    deny: (value: boolean | null) => { denial = value; },
    denyQueued: () => { queuedAllowed = false; },
    revoke: (resource: string, decision: boolean | null = false) => { revoked.set(resource, decision); },
    find: (ref: string) => { recallRef = ref; return session.submit('recall', 'retrieve the original response'); },
  };
}

test('late result, replay, derived facts, context and recall require the original prepared read', { timeout: 10_000 }, async t => {
  const { session, early, delivered, final, observed, issued, lateRef, cut, receipt, deny, denyQueued, find } = await scenario(t, { withSummary: true });
  assert.equal((await (await session.submit('tail', 'keep recent. '.repeat(700))).wait()).status, 'completed');
  await session.whenIdle();
  const expectedHead = session.safePoints().branch;
  assert.ok(expectedHead);
  deny(false);
  const refused = await session.compact({ operationId: 'refused-summary', expectedHead });
  assert.equal(refused.status, 'failed');
  assert.equal(refused.reason, 'forbidden');
  assert.equal(issued.length, 5, 'revoked origins never reach the summary model');
  deny(true);
  const adopted = await session.compact({ operationId: 'adopted-summary', expectedHead });
  assert.equal(adopted.status, 'adopted', JSON.stringify(adopted));
  assert.equal(issued.length, 6);
  const snapshot = captureHistory(session);
  const all = checkedMessages(session, snapshot, 'conversation');
  assert.deepEqual(all.filter(message => message.callRef === lateRef), [receipt]);
  assert.equal(session.response(early.ref).text, 'first candidate');
  assert.equal(session.response(final.ref).text, `final ${SECRET}`);
  assert.deepEqual(issued[2].payload.messages, providerRequest(delivered.record).messages);
  assert.ok(JSON.stringify(issued[3].payload.messages).includes(SECRET));
  const derived = session.toolFacts(SCOPE).items.find(item => item.prepared !== undefined && 'value' in item.prepared
    && (item.prepared.value as { resource?: string } | null)?.resource === 'derived');
  assert.ok(derived);
  assert.ok(session.readToolValue({ ...SCOPE, callRef: derived.callRef, field: 'evidence' }).text.includes('derived'));
  const span = checkedCompactions(snapshot.records).get(adopted.compactionRef!);
  assert.ok(span);
  const corpus = recallUnits(all, span, { instance: instanceOf(session), branch: snapshot.branchId!, conversation: 'main', adoption: span.source }, snapshot.records);
  const candidate = corpus.flatMap(unit => unit.items).find(item => item.message.responseRef === delivered.ref);
  assert.ok(candidate);
  const recall = () => authorizeRecallItem(session, { snapshot, span, records: snapshot.records, messages: all, branch: snapshot.branchId! }, candidate);
  recall();
  assert.equal((await (await find(candidate.ref)).wait()).status, 'completed');
  const recallScope = { requestId: 'recall', conversationId: 'main' };
  const savedRecall = session.toolFacts(recallScope).items.find(item => item.name === 'recall');
  assert.ok(savedRecall);
  const recalledValue = () => session.readToolValue({ ...recallScope, callRef: savedRecall.callRef, field: 'evidence' });
  assert.ok(recalledValue().text.includes(SECRET));
  deny(false);
  observed.length = 0;
  assert.equal(session.response(early.ref).text, 'first candidate');
  assert.ok(observed.some(access => access.tool?.arguments === null && access.sources?.includes('work-scope')));
  assert.equal(observed.some(access => (access.tool?.arguments as { resource?: string } | null)?.resource === 'late'), false);
  const oldFact = session.toolFacts({ ...SCOPE, untilCommit: cut }).items.find(item => item.callRef === lateRef);
  assert.equal(oldFact?.status, 'not-executed');
  assert.equal(oldFact?.evidence, undefined);
  assert.throws(() => session.authorizeAnswerSources(delivered.record), error('forbidden'));
  assert.throws(() => session.response(final.ref), error('forbidden'));
  assert.throws(() => session.response(span.summary), error('forbidden'));
  assert.throws(() => session.toolFacts(SCOPE), error('forbidden'));
  assert.throws(() => session.readToolValue({ ...SCOPE, callRef: derived.callRef, field: 'evidence' }), error('forbidden'));
  assert.throws(() => session.messages(), error('forbidden'));
  assert.throws(recall, error('forbidden'));
  assert.throws(recalledValue, error('forbidden'));
  deny(null);
  assert.throws(() => session.response(delivered.ref), error('authorization-unavailable'));
  deny(true);
  denyQueued();
  assert.throws(() => session.response(early.ref), error('forbidden'));
});

test('a frozen late failure retries the same bytes only while the original read is authorized', { timeout: 10_000 }, async t => {
  const { session, early, delivered, final, issued, lateRef, receipt, deny } = await scenario(t, { lateFailure: true });
  const failureFact = parseCall(lateRef, session.journal.records.get(`call:${lateRef}`));
  assert.deepEqual(failureFact.error, { code: LATE_FAILURE, message: LATE_FAILURE });
  assert.equal(failureFact.schedule?.content, FAILURE_TEXT);
  assert.equal(receipt.isError, false);
  assert.equal(JSON.parse(receipt.content).status, 'queued');
  assert.deepEqual(session.messages().messages.filter(message => message.callRef === lateRef).map(message => message.content), [receipt.content]);
  assert.equal(early.record.scheduling?.results.some(result => result.callRef === lateRef), false);
  assert.equal(delivered.record.scheduling?.version, 5);
  assert.equal(delivered.record.scheduling?.results.find(result => result.callRef === lateRef)?.isError, true);
  const data = issued[2].payload.messages.at(-1);
  assert.equal(data?.role, 'user');
  const late = JSON.parse(data!.content);
  assert.equal(late.type, 'tool_scheduling_results');
  assert.deepEqual(late.results.filter((result: { content: string }) => result.content === FAILURE_TEXT).map((result: Record<string, unknown>) => [result.call_id, result.is_error]),
    [['hold', undefined], ['late', true]]);
  assert.ok(issued[3].payload.messages.some(message => message.role === 'user' && message.content === data!.content));
  assert.equal(final.record.schedulingHistory?.find(item => item.responseRef === delivered.ref)?.scheduling.version, 5);

  const retransmitted: ModelRequest['payload'][] = [];
  let failure: string | undefined;
  const protocol: ProviderProtocol = { async *stream({ payload }) {
    retransmitted.push(structuredClone(payload));
    yield { type: 'result', text: 'retry', stop: 'stop' };
  } };
  const resend = () => dispatchAttempt({
    request: delivered.record, requestRef: delivered.ref, attemptNumber: 2,
    provider: PROVIDER, protocol, signal: new AbortController().signal, deadlineAt: undefined,
    secret: () => 'secret', record: () => true, authorizeSources: request => session.authorizeAnswerSources(request),
  }, {
    recordsUnsent: false, keepsCause: true, deadlineFirst: true, settlesUnknown: false,
    fail: code => { failure = code; }, cancel: () => assert.fail('unexpected cancel'),
  });
  deny(false);
  assert.equal(await resend(), null);
  assert.equal(failure, 'forbidden');
  assert.equal(retransmitted.length, 0);
  deny(null);
  assert.equal(await resend(), null);
  assert.equal(failure, 'authorization-unavailable');
  assert.equal(retransmitted.length, 0);
  deny(true);
  assert.equal((await resend())?.text, 'retry');
  assert.equal(retransmitted.length, 1);
  assert.equal(JSON.stringify(retransmitted[0]), JSON.stringify(issued[2].payload));
});

test('fixed branch and turn reject a real off-path call and fabricated projection material', { timeout: 10_000 }, async t => {
  const { session, early, delivered, final, otherBranchCall } = await scenario(t, { fork: true });
  assert.ok(otherBranchCall);
  assert.ok(session.journal.records.has(`call:${otherBranchCall}`));
  assert.equal(captureHistory(session).records.has(`call:${otherBranchCall}`), false);
  assert.equal(session.response(final.ref).text, `final ${SECRET}`);
  const scheduling = delivered.record.scheduling!;
  assert.ok(scheduling.results.length > 0);
  const [first, ...rest] = scheduling.results;
  const invalidResult = { ...scheduling, results: [{ ...first, content: 'fabricated' }, ...rest] };
  assert.throws(() => authorizeSchedulingSources(session, { ...delivered.record, scheduling: invalidResult }), error('corrupt-session'));
  const xml = early.record.scheduling!;
  const snapshot = xml.xml;
  assert.ok(snapshot !== undefined);
  assert.match(snapshot, /tool="work"/);
  assert.throws(() => authorizeSchedulingSources(session, { ...early.record, scheduling: { ...xml, xml: snapshot.replace('tool="work"', 'tool="fake"') } }), error('corrupt-session'));
  assert.throws(() => authorizeSchedulingSources(session, { ...early.record, scheduling: { ...xml, results: scheduling.results } }), error('corrupt-session'));
  for (const offPath of [otherBranchCall, randomUUID()]) {
    assert.throws(() => authorizeSchedulingSources(session, { ...delivered.record,
      scheduling: { ...scheduling, origins: [...scheduling.origins, offPath].sort() },
    }), error('corrupt-session'));
  }
  assert.throws(() => authorizeSchedulingSources(session, { ...final.record,
    schedulingHistory: [{ responseRef: delivered.ref, scheduling: invalidResult }],
  }), error('corrupt-session'));
  assert.throws(() => authorizeSchedulingSources(session, { ...final.record,
    schedulingHistory: [{ responseRef: early.ref, scheduling: xml }],
  }), error('corrupt-session'));
  const { scheduling: _scheduling, schedulingHistory: _history, ...withoutScheduling } = delivered.record;
  session.appendBusiness([{ id: `request:${delivered.ref}`, value: withoutScheduling }]);
  assert.throws(() => session.response(delivered.ref), error('corrupt-session'));
  session.appendBusiness([{ id: `request:${delivered.ref}`, value: { ...delivered.record, scheduling: invalidResult } }]);
  assert.throws(() => session.response(delivered.ref), error('corrupt-session'));
});

test('two scheduled asks that paired queued ACKs keep their separate adopted requests', { timeout: 10_000 }, async t => {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-scheduled-ask-material-'));
  const release = Promise.withResolvers<void>();
  const child = Promise.withResolvers<void>();
  const response = Promise.withResolvers<void>();
  const paired = Promise.withResolvers<void>();
  const saved = Promise.withResolvers<void>();
  const questions = ['first question', 'second question'];
  const asks = new Set<string>();
  let parentStep = 0;
  const emit = (id: string, name: string, argumentsValue: Record<string, unknown>): ModelToolCall =>
    ({ id, name, arguments: JSON.stringify(argumentsValue) });
  const protocol: ProviderProtocol = { async *stream({ payload }) {
    const { messages } = payload;
    if (messages.at(-2)?.content === ASK_INSTRUCTION) {
      yield { type: 'result', text: `adopted: ${messages.at(-1)?.content}`, stop: 'stop' };
      return;
    }
    if (messages[0].content.includes('Hold the child.')) {
      await child.promise;
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [emit('end-child', 'end', { answer: 'child done' })] };
      return;
    }
    switch (++parentStep) {
      case 1:
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [emit('create', 'conversation_create', { key: 'child', target: 'reader', material: 'stay available' })] };
        break;
      case 2: {
        const create = messages.find(message => message.role === 'tool' && message.callId === 'create');
        assert.ok(create);
        const { conversationId } = JSON.parse(create.content) as { conversationId: string };
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [call('hold', 1), call('fast', 2), ...questions.map((content, i) =>
          emit(`ask-${i}`, 'conversation_message', { mode: 'ask', conversationId, content }))] };
        break;
      }
      case 3:
        paired.resolve();
        await response.promise;
        yield { type: 'result', text: 'candidate', stop: 'stop' };
        break;
      default:
        yield { type: 'result', text: 'parent done', stop: 'stop' };
    }
  } };
  const work = defineTool({ name: 'work', description: 'Wait for the test.', parameters: { type: 'object', properties: { resource: { type: 'string' } } },
    async execute(value) { if ((value as { resource: string }).resource === 'hold') await release.promise; return 'work finished'; },
  });
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Drive the parent.', tools: ['work'],
    limits: { maxConcurrentTools: 2, timeoutMs: 20_000 }, toolScheduling: {}, delegation: { maxGeneration: 1, maxChildren: 1, targets: {
      reader: { model: 'prov/text', instructions: 'Hold the child.', end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] } },
    } },
  });
  const server = createAgentServer({ dataDir: directory, channels: [channel], providers: [PROVIDER], registeredTools: [work], protocol,
    resolveCredential: () => 'secret', authorize: () => true,
  }) as AgentServer;
  t.after(async () => {
    release.resolve(); child.resolve(); response.resolve();
    try { await server.close(); } finally { rmSync(directory, { recursive: true, force: true }); }
  });
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  const append = session.journal.append.bind(session.journal);
  const observer = t.mock.method(session.journal, 'append', (changes: Parameters<Session['journal']['append']>[0]) => {
    const seq = append(changes);
    for (const { id } of changes) {
      if (!id.startsWith('call:')) continue;
      const ref = id.slice('call:'.length);
      if (parseCall(ref, session.journal.records.get(id)).schedule?.askRequestRef !== undefined) asks.add(ref);
    }
    if (asks.size === questions.length) saved.resolve();
    return seq;
  });
  const submission = await session.submit(REQUEST, 'ask twice');
  const failed = submission.wait().then(result => assert.fail(`parent ended before both asks passed: ${JSON.stringify(result)}`));
  await Promise.race([paired.promise, failed]);
  const early = captureHistory(session);
  const declarations = checkedMessages(session, early, 'conversation').flatMap(message => message.toolCalls ?? [])
    .filter(entry => entry.name === 'conversation_message');
  assert.equal(declarations.length, 2);
  for (const { callRef } of declarations) {
    const original = parseCall(callRef, early.records.get(`call:${callRef}`));
    assert.equal(original.schedule?.ack, 'queued');
    assert.equal(original.schedule?.askRequestRef, undefined);
  }
  release.resolve();
  await Promise.race([saved.promise, failed]);
  observer.mock.restore();
  child.resolve(); response.resolve();
  const result = await submission.wait();
  assert.equal(result.status, 'completed', JSON.stringify(result));
  const refs = declarations.map(({ callRef }, i) => {
    const terminal = parseCall(callRef, session.journal.records.get(`call:${callRef}`));
    const ref = terminal.schedule?.askRequestRef;
    assert.ok(ref);
    assert.equal(session.response(ref).text, `adopted: ${questions[i]}`);
    assert.deepEqual(JSON.parse(session.readToolValue({ ...SCOPE, callRef, field: 'evidence' }).text), { answer: `adopted: ${questions[i]}` });
    return ref;
  });
  assert.equal(new Set(refs).size, 2);
});

test('delta-only active notice suppression omits duplicate xml while revocation still blocks via earlier schedulingHistory anchor', { timeout: 10_000 }, async t => {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-delta-notice-auth-'));
  const release = Promise.withResolvers<void>();
  let allowHoldRead = true;
  let step = 0;
  const issued: ModelRequest['payload'][] = [];
  const protocol: ProviderProtocol = { async *stream(request) {
    issued.push(structuredClone(request.payload));
    switch (++step) {
      case 1:
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [
          { id: 'hold', name: 'work', arguments: JSON.stringify({ resource: 'hold' }) },
          { id: 'fast1', name: 'work', arguments: JSON.stringify({ resource: 'fast1' }) },
        ] };
        break;
      case 2:
        // Round 2 saw <tasks view="active"> with hold; issue fast2 while hold is still running.
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [
          { id: 'fast2', name: 'work', arguments: JSON.stringify({ resource: 'fast2' }) },
        ] };
        break;
      case 3:
        // Round 3 has unchanged active set {hold}: release hold and wait for late result.
        release.resolve();
        yield { type: 'result', text: 'early candidate', stop: 'stop' };
        break;
      default:
        yield { type: 'result', text: 'all done', stop: 'stop' };
    }
  } };
  const work = defineTool({
    name: 'work', description: 'Work item.', parameters: { type: 'object', properties: { resource: { type: 'string' } }, required: ['resource'] },
    sources: ['work-scope'],
    async execute(value) {
      const resource = (value as { resource: string }).resource;
      if (resource === 'hold') await release.promise;
      return { resource };
    },
  });
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Drive overlap turn.', tools: ['work'],
    limits: { maxConcurrentTools: 2, timeoutMs: 20_000 }, toolScheduling: { mode: 'overlap' },
  });
  const server = createAgentServer({
    dataDir: directory, channels: [channel], providers: [PROVIDER], registeredTools: [work], protocol,
    resolveCredential: () => 'secret',
    authorize: access => {
      if (access.action === 'read' && (access.tool?.arguments as { resource?: string } | null)?.resource === 'hold') {
        return allowHoldRead;
      }
      return true;
    },
  }) as AgentServer;
  t.after(async () => {
    release.resolve();
    try { await server.close(); } finally { rmSync(directory, { recursive: true, force: true }); }
  });
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit(REQUEST, 'check delta notice');
  const outcome = await submission.wait();
  assert.equal(outcome.status, 'completed', JSON.stringify(outcome));

  const answers = [...session.journal.records.entries()]
    .filter((entry): entry is [string, Record<string, unknown>] => entry[0].startsWith('request:')
      && typeof entry[1] === 'object' && entry[1] !== null && (entry[1] as { purpose?: unknown }).purpose === 'answer')
    .map(([id, v]) => ({ ref: id.slice('request:'.length), record: v as unknown as FrozenRequest }));
  assert.equal(answers.length, 4);
  const [, round2, round3, round4] = answers;
  assert.match(round2.record.scheduling?.xml ?? '', /^<tasks view="active"/);
  assert.equal(round3.record.scheduling?.xml, undefined, 'unchanged active set suppresses duplicate xml on round 3');
  assert.deepEqual(round3.record.scheduling?.origins, []);
  assert.equal(round3.record.schedulingHistory?.some(item => item.responseRef === round2.ref), true, 'round 3 retains round 2 anchor in schedulingHistory');
  assert.equal(round4.record.scheduling?.allSettled, true, 'allSettled still fires once after suppressed round drains');

  // Verify outbound wire payloads: round 2 had active notice, round 3 did NOT append a second active notice.
  const countActiveTags = (payload: ModelRequest['payload']) => payload.messages
    .filter(m => m.role === 'system' && m.content.startsWith('<tasks view="active"')).length;
  assert.equal(countActiveTags(issued[1]), 1);
  assert.equal(countActiveTags(issued[2]), 1, 'round 3 only carries the historical round 2 notice, not a duplicate');

  // Revoking read authorization on the running task STILL blocks round 3 via round 2's anchor in schedulingHistory!
  allowHoldRead = false;
  assert.throws(() => authorizeSchedulingSources(session, round3.record), error('forbidden'));
  assert.throws(() => session.response(round3.ref), error('forbidden'));
  allowHoldRead = true;
  authorizeSchedulingSources(session, round3.record);
});

function responseRefOf(message: { role: string }): string | undefined {
  if (!('responseRef' in message) || typeof message.responseRef !== 'string') return undefined;
  return message.responseRef;
}

function providerCall(session: Session, id: string) {
  const entry = checkedMessages(session, captureHistory(session), 'conversation').flatMap(message => message.toolCalls ?? []).find(candidate => candidate.id === id);
  assert.ok(entry, id);
  return entry;
}

test('a v5 active notice keeps the running producer behind the current read', { timeout: 15_000 }, async t => {
  const { session, early, revoke } = await scenario(t);
  const scheduling = early.record.scheduling!;
  assert.equal(scheduling.version, 5);
  assert.equal(scheduling.mode, 'control');
  const xml = scheduling.xml;
  assert.ok(xml !== undefined);
  assert.match(xml, /^<tasks view="snapshot"/);
  assert.match(xml, /running_count="[1-9]/);
  assert.match(xml, /<running [^>]*tool="work"\/>/);
  const hold = providerCall(session, 'hold');
  const atFreeze = parseCall(hold.callRef, captureHistory(session, { untilCommit: early.record.historySource!.untilCommit }).records.get(`call:${hold.callRef}`));
  assert.equal(atFreeze.status, 'running');
  assert.equal(atFreeze.dispatchStarted, true);
  assert.ok(scheduling.origins.includes(hold.callRef));
  assert.equal(scheduling.results.some(result => result.callRef === hold.callRef), false);
  authorizeSchedulingSources(session, early.record);
  assert.equal(session.response(early.ref).text, 'first candidate');

  const hidden = [xml, 'tool="work"', 'call_id="hold"', 'running_count=', hold.callRef];
  revoke('hold');
  assert.throws(() => authorizeSchedulingSources(session, early.record), refused('forbidden', hidden));
  await blockedSend(session, early.record, early.ref);
  assert.throws(() => session.response(early.ref), refused('forbidden', hidden));
  const persisted = session.journal.records.get(`request:${early.ref}`) as FrozenRequest;
  assert.deepEqual(persisted.scheduling, early.record.scheduling);
});

test('a v5 late result refuses scheduling, response, compact, recall and read_artifact', { timeout: 20_000 }, async t => {
  const { session, delivered, final, issued, lateRef, deny, find } = await scenario(t, { page: true });
  const scheduling = delivered.record.scheduling!;
  assert.equal(scheduling.version, 5);
  assert.equal(scheduling.results.some(result => result.callRef === lateRef), true);
  assert.ok(final.record.schedulingHistory?.some(item => item.responseRef === delivered.ref && item.scheduling.results.some(result => result.callRef === lateRef)));
  const fast = providerCall(session, 'fast');
  const page = providerCall(session, 'page');
  const pageCall = parseCall(page.callRef, session.journal.records.get(`call:${page.callRef}`));
  const lateContent = scheduling.results.find(result => result.callRef === lateRef)?.content ?? '';
  assert.match(lateContent, /read_artifact\(\{"artifactRef":"p1\./);
  assert.ok(lateContent.includes(SECRET));
  assert.equal(pageCall.name, 'read_artifact');
  assert.equal(pageCall.producerCallRef, lateRef);
  assert.notEqual(pageCall.producerCallRef, fast.callRef);
  const pageValue = () => session.readToolValue({ ...SCOPE, callRef: page.callRef, field: 'evidence' });
  assert.match(pageValue().text, /LATEPAGE/);
  authorizeSchedulingSources(session, delivered.record);
  const tail = await (await session.submit('tail', 'keep recent. '.repeat(1_100))).wait();
  assert.equal(tail.status, 'completed', JSON.stringify(tail));
  await session.whenIdle();
  const expectedHead = session.safePoints().branch;
  assert.ok(expectedHead);

  const hidden = [SECRET, lateRef, 'tool="work"', 'LATEPAGE'];
  deny(false);
  const sent = issued.length;
  assert.throws(() => authorizeSchedulingSources(session, delivered.record), refused('forbidden', hidden));
  assert.throws(() => authorizeSchedulingSources(session, final.record), refused('forbidden', hidden));
  assert.throws(() => session.response(delivered.ref), refused('forbidden', hidden));
  assert.throws(() => session.response(final.ref), refused('forbidden', hidden));
  await blockedSend(session, delivered.record, delivered.ref);
  const refusedCompact = await session.compact({ operationId: 'refused-v5-summary', expectedHead });
  assert.equal(refusedCompact.status, 'failed');
  assert.equal(refusedCompact.reason, 'forbidden');
  assert.equal(issued.length, sent, 'a revoked late origin never reaches the summary model');
  assert.throws(pageValue, refused('forbidden', hidden));

  deny(true);
  const adopted = await session.compact({ operationId: 'adopted-v5-summary', expectedHead });
  assert.equal(adopted.status, 'adopted', JSON.stringify(adopted));
  const snapshot = captureHistory(session);
  const all = checkedMessages(session, snapshot, 'conversation');
  const span = checkedCompactions(snapshot.records).get(adopted.compactionRef!);
  assert.ok(span);
  const corpus = recallUnits(all, span, { instance: instanceOf(session), branch: snapshot.branchId!, conversation: 'main', adoption: span.source }, snapshot.records);
  const candidate = corpus.flatMap(unit => unit.items).find(item => item.message.responseRef === delivered.ref);
  assert.ok(candidate);
  const recall = () => authorizeRecallItem(session, { snapshot, span, records: snapshot.records, messages: all, branch: snapshot.branchId! }, candidate);
  recall();
  assert.equal((await (await find(candidate.ref)).wait()).status, 'completed');
  deny(false);
  assert.throws(recall, refused('forbidden', hidden));
  assert.throws(pageValue, refused('forbidden', hidden));
  assert.throws(() => session.response(delivered.ref), refused('forbidden', hidden));
  assert.throws(() => session.response(final.ref), refused('forbidden', hidden));
});

test('a v5 settled notice discloses no tool name or call id and adds no origin', { timeout: 15_000 }, async t => {
  const { session, revoke } = await scenario(t);
  const rounds = requests(session);
  const settled = rounds.find(item => item.record.scheduling?.allSettled === true);
  assert.ok(settled, JSON.stringify(rounds.map(item => ({
    ref: item.ref,
    mode: item.record.scheduling?.mode,
    allSettled: item.record.scheduling?.allSettled ?? false,
    origins: item.record.scheduling?.origins,
    results: item.record.scheduling?.results.map(result => result.callRef),
    xml: item.record.scheduling?.xml !== undefined,
  }))));
  const scheduling = settled.record.scheduling!;
  assert.equal(scheduling.version, 5);
  assert.equal(scheduling.xml, undefined);
  assert.deepEqual([...scheduling.origins].sort(), [...scheduling.results.map(result => result.callRef)].sort());
  const settledText = providerRequest(settled.record).messages.filter(message => message.role === 'system' && message.content.startsWith('<tasks view="settled"'));
  assert.deepEqual(settledText.map(message => message.content), [`<tasks view="settled" concurrency_limit="${scheduling.limit}"/>`]);
  assert.equal(settledText.some(message => /tool=|call_id=|call_ref=|work/.test(message.content)), false);
  authorizeSchedulingSources(session, settled.record);

  const hidden = ['tool="work"', 'call_id=', 'call_ref=', SECRET, ...scheduling.origins];
  if (scheduling.origins.length === 0) {
    for (const resource of ['hold', 'late', 'fast']) revoke(resource);
    authorizeSchedulingSources(session, settled.record);
    assert.equal(session.response(settled.ref).text.length > 0, true);
    const outbound = settledText.map(message => message.content).join('\n');
    for (const item of ['tool=', 'call_id=', 'call_ref=', SECRET, ...rounds.flatMap(item => item.record.scheduling?.origins ?? [])]) {
      assert.equal(outbound.includes(item), false, item);
    }
  } else {
    for (const resource of ['hold', 'late', 'fast']) revoke(resource);
    assert.throws(() => authorizeSchedulingSources(session, settled.record), refused('forbidden', hidden));
    await blockedSend(session, settled.record, settled.ref);
    assert.throws(() => session.response(settled.ref), refused('forbidden', hidden));
  }
});

test('a v5 result round is replayed before its assistant and a clean round is not anchored', { timeout: 15_000 }, async t => {
  const { session, delivered, final, lateRef, deny } = await scenario(t);
  const rounds = requests(session);
  const clean = rounds.filter(item => !hasSchedulingNotice(item.record.scheduling));
  assert.ok(clean.length > 0);
  for (const round of clean) {
    assert.equal(round.record.scheduling?.version, 5);
    assert.deepEqual(round.record.scheduling?.origins, []);
    assert.equal(round.record.schedulingHistory?.some(item => clean.some(candidate => candidate.ref === item.responseRef)) ?? false, false);
  }
  assert.equal(final.record.schedulingHistory?.some(item => clean.some(round => round.ref === item.responseRef)), false);
  const anchored = final.record.schedulingHistory?.find(item => item.responseRef === delivered.ref);
  assert.ok(anchored);
  assert.equal(anchored.scheduling.results.some(result => result.callRef === lateRef), true);
  const replayed = providerRequest(final.record).messages;
  const notice = (content: string) => content.startsWith('<tasks ') || content.includes('"type":"tool_scheduling_results"');
  for (const round of clean) {
    const index = replayed.findIndex(message => message.role === 'assistant' && responseRefOf(message) === round.ref);
    if (index === -1) continue;
    assert.equal(notice(replayed[index - 1]?.content ?? ''), false, round.ref);
  }
  const resultIndex = replayed.findIndex(message => message.role === 'assistant' && responseRefOf(message) === delivered.ref);
  assert.ok(resultIndex > 0);
  const carried = replayed[resultIndex - 1];
  assert.ok(carried);
  assert.equal(carried.role, 'user');
  if (carried.role !== 'user') return;
  assert.equal(JSON.parse(carried.content).type, 'tool_scheduling_results');
  assert.equal(carried.content.includes(SECRET), true);

  const hidden = [SECRET, lateRef];
  deny(false);
  assert.throws(() => authorizeSchedulingSources(session, final.record), refused('forbidden', hidden));
  await blockedSend(session, final.record, final.ref);
  assert.throws(() => session.response(final.ref), refused('forbidden', hidden));
  for (const round of clean) {
    if ((round.record.schedulingHistory?.length ?? 0) > 0) continue;
    authorizeSchedulingSources(session, round.record);
  }
});

test('v5 scheduling tamper is corrupt-session and does not repair the frozen request', { timeout: 15_000 }, async t => {
  const { session, early, delivered, final, otherBranchCall } = await scenario(t, { fork: true });
  assert.ok(otherBranchCall);
  const saved = (ref: string) => JSON.stringify(session.journal.records.get(`request:${ref}`));
  const intact = new Map([early, delivered, final].map(item => [item.ref, saved(item.ref)]));
  const refuse = (record: FrozenRequest) => {
    assert.throws(() => authorizeSchedulingSources(session, record), error('corrupt-session'));
  };
  const active = early.record.scheduling!;
  const deliveredScheduling = delivered.record.scheduling!;
  assert.equal(active.version, 5);
  assert.equal(deliveredScheduling.version, 5);
  const withXml = active.xml ?? '<tasks view="snapshot" concurrency_limit="2" running_count="0" queued_count="0"/>';
  refuse({ ...delivered.record, scheduling: { ...deliveredScheduling, xml: withXml, allSettled: true } });
  refuse({ ...early.record, scheduling: { ...active, mode: 'overlap', barrier: active.origins[0] } });
  const missing = deliveredScheduling.results[0]?.callRef;
  assert.ok(missing);
  refuse({ ...delivered.record, scheduling: { ...deliveredScheduling, origins: deliveredScheduling.origins.filter(ref => ref !== missing) } });
  const extra = randomUUID();
  refuse({ ...delivered.record, scheduling: { ...deliveredScheduling, origins: [...deliveredScheduling.origins, extra].sort() } });
  const [first, ...rest] = deliveredScheduling.results;
  const tamperedResult = { ...deliveredScheduling, results: [{ ...first, content: `${first.content} tampered` }, ...rest] };
  refuse({ ...delivered.record, scheduling: tamperedResult });
  const earlyCut = captureHistory(session, { untilCommit: early.record.historySource!.untilCommit });
  const inactive = [...earlyCut.records].flatMap(([key, value]) => {
    if (!key.startsWith('call:')) return [];
    const parsed = parseCall(key.slice('call:'.length), value);
    if (parsed.schedule === undefined || parsed.status === 'running' || parsed.schedule.awaitingSend === true) return [];
    return [parsed.schedule.callId];
  });
  const foreign = [...inactive, 'settled-away'].find(id => !active.xml!.includes(`"${id}"`));
  assert.ok(foreign);
  const rewritten = active.xml!.includes('call_id="')
    ? active.xml!.replace(/call_id="[^"]+"/, `call_id="${foreign}"`)
    : active.xml!.replace(/call_ref="[^"]+"/, `call_ref="${foreign}"`);
  assert.notEqual(rewritten, active.xml);
  refuse({ ...early.record, scheduling: { ...active, xml: rewritten } });
  const changedHistory = final.record.schedulingHistory!.map(entry => entry.responseRef === delivered.ref
    ? { ...entry, scheduling: tamperedResult } : entry);
  refuse({ ...final.record, schedulingHistory: changedHistory });
  for (const [ref, body] of intact) assert.equal(saved(ref), body, ref);
});

test('swapping a v5 mode without rebuilding its XML is corrupt-session', { timeout: 30_000 }, async t => {
  const control = await scenario(t, { frozenOnly: true });
  const overlap = await scenario(t, { mode: 'overlap', frozenOnly: true });
  const swap = (session: Session, record: FrozenRequest, mode: SchedulingMode) => {
    const scheduling = record.scheduling!;
    assert.equal(scheduling.version, 5);
    assert.ok(scheduling.xml !== undefined);
    assert.notEqual(scheduling.mode, mode);
    const seq = session.journal.seq;
    assert.throws(() => authorizeSchedulingSources(session, { ...record, scheduling: { ...scheduling, mode } }), error('corrupt-session'));
    assert.equal(session.journal.seq, seq);
  };
  swap(control.session, control.early.record, 'overlap');
  assert.match(control.early.record.scheduling!.xml!, /^<tasks view="snapshot"/);
  swap(overlap.session, overlap.early.record, 'control');
  assert.match(overlap.early.record.scheduling!.xml!, /^<tasks view="active"/);
  authorizeSchedulingSources(control.session, control.early.record);
  authorizeSchedulingSources(overlap.session, overlap.early.record);
});
