/** Scheduled work facts and original receipts across stop and explicit recovery. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ToolSchedulingMode } from '../src/definitions/interactiveChannel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { ServiceError } from '../src/errors/serviceError.js';
import { parseMessage } from '../src/core/conversation/conversation.js';
import { artifactsDirOf } from '../src/core/tool/evidence.js';
import { isCallResultProducer, loadCalls, parseCall } from '../src/core/tool/records.js';
import type { CallRecord } from '../src/core/tool/records.js';
import { markScheduledDispatchBatch } from '../src/core/tool/scheduledBatch.js';
import type { ToolChain } from '../src/core/tool/batch.js';
import type { ModelEvent, ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { unfinishedRecalls } from '../src/session/recallResume.js';
import type { Authorize, Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const SCHEMA = { type: 'object', properties: { label: { type: 'string' } }, required: ['label'], additionalProperties: false };
const SOURCES = ['original-work-source'];
const WORKER = 'Worker instructions for the recovery fixture.';
const SOURCE = { channel: 'chat', requestId: 'question' };
const JOB = 'job';

function tool(id: string, name: string, args: unknown): ModelToolCall {
  return { id, name, arguments: JSON.stringify(args) };
}

function toolReply(...toolCalls: ModelToolCall[]): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls };
}

function findCall(records: ReadonlyMap<string, unknown>, callId: string): CallRecord {
  const calls = [...loadCalls(records).values()].filter(call => call.schedule?.callId === callId);
  assert.equal(calls.length, 1, `one scheduled call for ${callId}`);
  return calls[0];
}

function receipts(records: ReadonlyMap<string, unknown>, callRef: string) {
  return [...records].flatMap(([key, value]) => {
    if (!key.startsWith('message:')) return [];
    const message = parseMessage(value);
    return message.role === 'tool' && message.callRef === callRef ? [message] : [];
  });
}

/** Fold the physical log at a real commit, including any referenced immutable artifacts. */
function copyCheckpoint(source: Session, directory: string, until: number): void {
  const path = join(directory, SOURCE.channel, `${source.sessionId}.jsonl`);
  mkdirSync(dirname(path), { recursive: true });
  const rows = readFileSync(source.journal.path, 'utf8').trimEnd().split('\n');
  const prefix = rows.filter(row => (JSON.parse(row) as { seq: number }).seq <= until);
  assert.equal((JSON.parse(prefix.at(-1)!) as { seq: number }).seq, until);
  writeFileSync(path, `${prefix.join('\n')}\n`);
  const artifacts = artifactsDirOf(source.journal.path);
  if (existsSync(artifacts)) cpSync(artifacts, artifactsDirOf(path), { recursive: true });
}

function fixture(t: TestContext, job: ToolDefinition, options: {
  supervised?: boolean;
  authorize?: Authorize;
  release?: () => void;
  extraTools?: readonly ToolDefinition[];
  mode?: ToolSchedulingMode;
  maxConcurrentTools?: number;
} = {}) {
  const root = mkdtempSync(join(tmpdir(), 'solaris-scheduled-recovery-'));
  const servers: AgentServer[] = [];
  const identity = { channel: SOURCE.channel, sessionId: randomUUID(), principal: PRINCIPAL };
  const extraNames = (options.extraTools ?? []).map(item => item.name);
  const channel = defineInteractiveChannel({
    name: identity.channel, version: '1', model: 'prov/text', instructions: 'Main conversation.', tools: [JOB, ...extraNames],
    toolScheduling: options.mode === undefined ? {} : { mode: options.mode },
    limits: { maxConcurrentTools: options.maxConcurrentTools ?? 2, timeoutMs: 20_000 },
    ...(options.supervised === true ? { delegation: { maxGeneration: 1, maxChildren: 1, targets: {
      worker: { model: 'prov/text', instructions: WORKER, tools: [JOB, ...extraNames], end: SCHEMA },
    } } } : {}),
  });
  t.after(async () => {
    options.release?.();
    try { for (const server of servers) await server.close(); }
    finally { rmSync(root, { recursive: true, force: true }); }
  });
  const server = (dataDir: string, protocol: ProviderProtocol): AgentServer => {
    const instance = createAgentServer({
      dataDir, protocol, channels: [channel], registeredTools: [job, ...(options.extraTools ?? [])], providers: [PROVIDER],
      authorize: options.authorize ?? (() => true), resolveCredential: () => 'secret',
    }) as AgentServer;
    servers.push(instance);
    return instance;
  };
  let reopenCount = 0;
  return {
    start: (protocol: ProviderProtocol) => server(join(root, 'live'), protocol).createSession(identity),
    reopen: (source: Session, until: number, protocol: ProviderProtocol) => {
      const directory = join(root, `cold-${++reopenCount}`);
      copyCheckpoint(source, directory, until);
      return server(directory, protocol).openSession(identity);
    },
  };
}

function untilAbort(signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
}

for (const supervised of [false, true]) {
  const conversation = supervised ? 'a supervised child' : 'the main conversation';
  test(`stop and cold recovery close early queued and running ACKs in ${conversation}`, { timeout: 15_000 }, async t => {
    const release = Promise.withResolvers<void>();
    const returned = Promise.withResolvers<void>();
    const nextSample = Promise.withResolvers<ModelRequest>();
    const executions: string[] = [];
    const job = defineTool({
      name: JOB, description: 'A controllable job.', parameters: SCHEMA, sources: SOURCES,
      execute: async ({ label }: { label: string }) => {
        executions.push(label);
        if (label === 'slow') {
          await release.promise;
          returned.resolve();
        }
        return { result: label };
      },
    });
    const { start, reopen } = fixture(t, job, { supervised, release: release.resolve });
    const torn = toolReply(tool('slow', JOB, { label: 'slow', queue_id: 1 }),
      tool('queued', JOB, { label: 'queued', queue_id: 1 }), tool('fast', JOB, { label: 'fast', queue_id: 2 }));
    let parentRequests = 0;
    let workerRequests = 0;
    const session = start({
      async *stream(request, signal): AsyncGenerator<ModelEvent> {
        if (!supervised || request.payload.messages[0]?.content.includes(WORKER)) {
          if (++workerRequests === 1) { yield torn; return; }
          nextSample.resolve(request);
        } else if (++parentRequests === 1) {
          yield toolReply(tool('create', 'conversation_create', { key: 'worker', target: 'worker' }));
          return;
        }
        await untilAbort(signal);
      },
    });
    const submission = await session.submit(SOURCE.requestId, 'run the jobs');
    const outbound = await nextSample.promise;
    const committed = session.journal.seq;
    const current = session.journal.snapshot({ untilSeq: committed });
    const slow = findCall(current, 'slow');
    const queued = findCall(current, 'queued');
    assert.equal(slow.status, 'running');
    assert.equal(slow.dispatchStarted, true);
    assert.equal(slow.schedule?.ack, 'running');
    assert.equal(queued.status, 'running');
    assert.equal(queued.dispatchStarted, false);
    assert.equal(queued.schedule?.ack, 'queued');
    assert.deepEqual(executions.sort(), ['fast', 'slow']);
    for (const call of [slow, queued]) {
      const paired = receipts(current, call.callRef);
      assert.equal(paired.length, 1);
      const sent = outbound.payload.messages.filter(message => message.role === 'tool' && message.callId === call.schedule?.callId);
      assert.deepEqual(sent, [{ role: 'tool', callId: call.schedule?.callId, content: paired[0].content }]);
    }

    let resumed = 0;
    const restored = reopen(session, committed, { async *stream(): AsyncGenerator<ModelEvent> {
      resumed += 1;
      yield { type: 'result', stop: 'stop', text: 'unexpected' };
    } });
    assert.equal(restored.journal.seq, committed);
    assert.equal(findCall(restored.journal.records, 'slow').status, 'running');
    const recovered = await restored.submit(SOURCE.requestId, 'idempotent replay');
    assert.equal(restored.recover(), true);
    assert.deepEqual(await recovered.wait(), { status: 'failed', code: 'result-unknown' });
    assert.equal(resumed, 0);
    const restoredSeq = restored.journal.seq;
    restored.recover();
    assert.equal(restored.journal.seq, restoredSeq);

    const stopping = session.cancel();
    release.resolve();
    assert.deepEqual(await stopping, { status: 'cancelled' });
    assert.deepEqual(await submission.wait(), { status: 'cancelled' });
    await returned.promise;
    await setImmediate();
    for (const [owner, code] of [[restored, 'result-unknown'], [session, 'cancelled']] as const) {
      for (const [previous, status] of [[slow, 'failed'], [queued, 'not-executed']] as const) {
        const call = parseCall(previous.callRef, owner.journal.records.get(`call:${previous.callRef}`));
        assert.equal(call.status, status);
        assert.equal(call.error?.code, code);
        assert.equal(call.schedule?.ack, previous.schedule?.ack);
        assert.ok(call.schedule?.content?.startsWith(`${code}:`));
        assert.deepEqual(call.sources, previous.sources);
        assert.deepEqual(call.prepared, previous.prepared);
        assert.deepEqual(receipts(owner.journal.records, call.callRef), receipts(current, call.callRef));
        assert.equal(call.evidence, undefined);
      }
    }
    assert.deepEqual(executions.sort(), ['fast', 'slow']);
  });
}

test('cold recovery pairs a saved projection once and preserves the original evidence, p1 and read gate', { timeout: 15_000 }, async t => {
  let executeCount = 0;
  let projectionCount = 0;
  let allowRead = true;
  let liveSession: Session | undefined;
  const prepared = { label: 'normalized' };
  const evidence = { result: 'the persisted value' };
  const projection = '模型可见结果 💡\n'.repeat(1000);
  const job = defineTool({
    name: JOB, description: 'A long model projection over short evidence.', parameters: SCHEMA, sources: SOURCES,
    parse: () => prepared,
    execute: () => { executeCount += 1; return evidence; },
    toModel: () => { projectionCount += 1; return projection; },
  });
  // Keep a second sibling running until `real` commits its terminal so `real`
  // produces a genuine pre-pairing saved terminal checkpoint under atomic final-batch pairing.
  const hold = defineTool({
    name: 'hold', description: 'Wait until sibling terminal commits.', parameters: SCHEMA,
    execute: async () => {
      while (liveSession !== undefined && ![...loadCalls(liveSession.journal.records).values()]
        .some(call => call.schedule?.callId === 'real' && call.status === 'succeeded')) {
        await setImmediate();
      }
      return { ok: true };
    },
  });
  const { start, reopen } = fixture(t, job, { extraTools: [hold], authorize: access => {
    if (access.action === 'read' && access.tool?.name === JOB) {
      assert.deepEqual(access.tool.arguments, prepared);
      assert.deepEqual(access.sources, SOURCES);
      return allowRead;
    }
    return true;
  } });
  let runs = 0;
  const session = start({ async *stream(): AsyncGenerator<ModelEvent> {
    if (++runs === 1) yield toolReply(tool('real', JOB, { label: 'raw' }), tool('sibling', 'hold', { label: 'hold' }));
    else yield { type: 'result', stop: 'stop', text: 'done' };
  } });
  liveSession = session;
  const submission = await session.submit(SOURCE.requestId, 'persist work');
  assert.equal((await submission.wait()).status, 'completed');
  const completed = findCall(session.journal.records, 'real');
  const key = `call:${completed.callRef}`;
  const finished = session.journal.versions(key).find(version => parseCall(completed.callRef, version.value).status === 'succeeded');
  assert.ok(finished, 'the real terminal precedes pairing');
  const saved = parseCall(completed.callRef, finished.value);
  assert.equal(saved.schedule?.ack, undefined);
  const p1 = saved.continuation?.p1;
  assert.ok(p1?.startsWith('p1.'));
  assert.equal(receipts(session.journal.snapshot({ untilSeq: finished.commitSeq }), saved.callRef).length, 0);
  assert.deepEqual(saved.evidence, { value: evidence });

  let coldRequests = 0;
  const restored = reopen(session, finished.commitSeq, { async *stream(): AsyncGenerator<ModelEvent> {
    if (++coldRequests === 1) yield toolReply(tool('page', 'read_artifact', { artifactRef: p1, offset: 0, limit: 120 }));
    else yield { type: 'result', stop: 'stop', text: 'read the saved projection' };
  } });
  const scope = { requestId: SOURCE.requestId, conversationId: 'main' };
  const factOf = (items: readonly { callRef: string; status: string }[]) => items.find(item => item.callRef === saved.callRef);
  assert.equal(restored.journal.seq, finished.commitSeq);
  assert.equal(restored.messages().messages.filter(message => message.role === 'tool').length, 0);
  assert.equal(factOf(restored.toolFacts(scope).items)?.status, 'unknown');
  assert.equal(restored.recover(), true);
  const [receipt] = receipts(restored.journal.records, saved.callRef);
  assert.ok(receipt);
  assert.equal(receipt.content, saved.schedule?.content);
  assert.equal(receipt.isError, false);
  assert.deepEqual(restored.journal.records.get(key), saved);
  assert.equal(factOf(restored.toolFacts(scope).items)?.status, 'completed');
  assert.equal(factOf(restored.toolFacts({ ...scope, untilCommit: finished.commitSeq }).items)?.status, 'unknown');
  assert.equal(restored.readToolValue({ ...scope, callRef: saved.callRef, field: 'evidence' }).text, JSON.stringify(evidence));
  const after = restored.journal.seq;
  restored.recover();
  assert.equal(restored.journal.seq, after);
  assert.equal(receipts(restored.journal.records, saved.callRef).length, 1);
  assert.deepEqual([executeCount, projectionCount, coldRequests], [1, 1, 0]);

  const reading = await restored.submit('read-result', 'page the saved model projection');
  assert.equal((await reading.wait()).status, 'completed');
  const page = findCall(restored.journal.records, 'page');
  assert.equal(page.status, 'succeeded');
  assert.equal(page.producerCallRef, saved.callRef);
  const [read] = receipts(restored.journal.records, page.callRef);
  const returned = JSON.parse(read.content) as { artifactRef: string; text: string; nextOffset: number };
  assert.equal(returned.artifactRef, p1);
  assert.equal(returned.text, Buffer.from(projection, 'utf8').subarray(0, returned.nextOffset).toString('utf8'));
  assert.ok(returned.nextOffset > 0 && returned.nextOffset <= 120);
  assert.deepEqual([executeCount, projectionCount, coldRequests], [1, 1, 2]);

  allowRead = false;
  const denied = (error: unknown): boolean => error instanceof ServiceError && error.code === 'forbidden';
  assert.throws(() => restored.readToolValue({ ...scope, callRef: saved.callRef, field: 'evidence' }), denied);
  assert.throws(() => restored.messages(), denied);
});

test('explicit recovery closes a cold blocked turn before its first new model request', { timeout: 15_000 }, async t => {
  const release = Promise.withResolvers<void>();
  const executions: string[] = [];
  let blockSlowRead = true;
  let allowExecute = true;
  const job = defineTool({
    name: JOB, description: 'A job whose read decision can park the turn.', parameters: SCHEMA, sources: SOURCES,
    execute: async ({ label }: { label: string }) => {
      executions.push(label);
      if (label === 'slow') await release.promise;
      return { label };
    },
    toModel: ({ label }) => label === 'fast' ? 'original fast result\n'.repeat(1200) : label,
  });
  const { start, reopen } = fixture(t, job, { release: release.resolve, authorize: access => {
    if (access.action === 'execute' && !allowExecute) return false;
    if (access.action === 'read' && access.tool?.name === JOB && blockSlowRead
      && (access.tool.arguments as { label?: string } | null)?.label === 'slow') return null;
    return true;
  } });
  let liveRequests = 0;
  const session = start({ async *stream(): AsyncGenerator<ModelEvent> {
    liveRequests += 1;
    yield toolReply(tool('slow', JOB, { label: 'slow', queue_id: 1 }),
      tool('queued', JOB, { label: 'queued', queue_id: 1 }), tool('fast', JOB, { label: 'fast', queue_id: 2 }));
  } });
  const submission = await session.submit(SOURCE.requestId, 'pause on undecided material');
  assert.deepEqual(await submission.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(liveRequests, 1);
  assert.deepEqual(executions.sort(), ['fast', 'slow']);
  const slow = findCall(session.journal.records, 'slow');
  const blocked = session.journal.versions(`turn:${slow.turnId}`).find(version => (version.value as { status?: string }).status === 'blocked');
  assert.ok(blocked);
  const torn = session.journal.snapshot({ untilSeq: blocked.commitSeq });
  assert.equal(findCall(torn, 'slow').status, 'running');
  assert.equal(findCall(torn, 'slow').schedule?.ack, 'running');
  assert.equal(findCall(torn, 'queued').dispatchStarted, false);
  assert.equal(findCall(torn, 'queued').schedule?.ack, 'queued');
  const fast = findCall(torn, 'fast');
  assert.equal(fast.status, 'succeeded');
  assert.ok(fast.continuation?.p1);

  blockSlowRead = false;
  allowExecute = false;
  let coldRequests = 0;
  const first = Promise.withResolvers<ReadonlyMap<string, unknown>>();
  const restored: Session = reopen(session, blocked.commitSeq, { async *stream(): AsyncGenerator<ModelEvent> {
    if (++coldRequests === 1) first.resolve(restored.journal.snapshot());
    yield { type: 'result', stop: 'stop', text: 'recovered' };
  } });
  assert.equal(restored.view().status, 'blocked');
  assert.equal(restored.journal.seq, blocked.commitSeq);
  assert.equal(coldRequests, 0);
  assert.throws(() => restored.recover(), { code: 'forbidden' });
  assert.equal(restored.journal.seq, blocked.commitSeq);
  assert.equal(coldRequests, 0);
  allowExecute = true;
  const resumed = await restored.submit(SOURCE.requestId, 'idempotent replay');
  assert.equal(restored.recover(), true);
  const atSend = await first.promise;
  assert.equal(findCall(atSend, 'slow').status, 'failed');
  assert.equal(findCall(atSend, 'slow').error?.code, 'result-unknown');
  assert.equal(findCall(atSend, 'queued').status, 'not-executed');
  assert.deepEqual(findCall(atSend, 'fast'), fast);
  for (const call of [findCall(torn, 'slow'), findCall(torn, 'queued'), fast]) {
    const paired = receipts(atSend, call.callRef);
    assert.equal(paired.length, 1);
    assert.deepEqual(paired, receipts(torn, call.callRef));
  }
  assert.deepEqual(executions.sort(), ['fast', 'slow']);
  assert.equal((await resumed.wait()).status, 'completed');
  const ended = restored.journal.seq;
  restored.recover();
  assert.equal(restored.journal.seq, ended);
  assert.equal(coldRequests, 1);
});

test('only legacy recall can resume a frozen auxiliary request with zero attempts', () => {
  const callRef = randomUUID();
  const legacy: CallRecord = {
    callRef, name: 'recall', rawArguments: '{}', prepared: { query: 'original material' },
    turnId: 'turn', requestId: SOURCE.requestId, status: 'running', dispatchStarted: true,
  };
  const recallFor = {
    callRef, answerRef: 'answer', query: 'original material', status: 'matches', next: null, cap: 4096,
    candidates: [{ ref: 'candidate', messageId: 'old-message', role: 'assistant', index: 1 }],
  };
  const id = `call:${callRef}`;
  const records = new Map<string, unknown>([
    ['conversation', { conversationId: 'main' }],
    ['request:answer', { purpose: 'answer' }],
    ['request:aux', { purpose: 'recall', owner: { submissionId: SOURCE.requestId, conversationKey: 'conversation' }, recallFor }],
    [id, legacy],
  ]);
  assert.deepEqual(unfinishedRecalls(records, SOURCE.requestId).map(position => position.stage), ['frozen']);
  records.set(id, { ...legacy, schedule: { batchRef: 'answer', callId: 'provider-call' } });
  assert.deepEqual(unfinishedRecalls(records, SOURCE.requestId), []);
});

test('codec keeps scheduled ready evidence addressable while a P1 handoff owns no result', () => {
  const callRef = randomUUID();
  const ready: CallRecord = {
    callRef, name: JOB, rawArguments: '{}', prepared: {}, turnId: 'turn', requestId: SOURCE.requestId,
    status: 'backgrounded', dispatchStarted: true, sources: SOURCES,
    schedule: { batchRef: 'answer', callId: 'service', content: 'ready', terminalOrder: 1 },
    evidence: { value: { port: 9012 } }, continuation: {
      p1: `p1.${'a'.repeat(64)}`, kind: 'projection', bytes: 9000, digest: 'b'.repeat(64),
    },
  };
  assert.deepEqual(parseCall(callRef, ready), ready);
  assert.equal(isCallResultProducer(ready), true);
  const { evidence: _evidence, continuation: _continuation, schedule: _schedule, ...handoff } = ready;
  assert.deepEqual(parseCall(callRef, handoff), handoff);
  assert.equal(isCallResultProducer(handoff), false);
  assert.throws(() => parseCall(callRef, { ...ready, schedule: undefined }), { code: 'corrupt-session' });
});

test('atomic wave dispatch commits parallel batch in one append and piggybacks final-batch pairing', { timeout: 15_000 }, async t => {
  const gate = Promise.withResolvers<void>();
  let started = 0;
  const job = defineTool({
    name: JOB, description: 'Parallel job.', parameters: SCHEMA, sources: SOURCES,
    execute: async ({ label }: { label: string }) => {
      started += 1;
      if (label === 'c') await gate.promise;
      return { label };
    },
  });
  const { start, reopen } = fixture(t, job, { maxConcurrentTools: 3, release: gate.resolve });
  let runs = 0;
  const session = start({ async *stream(): AsyncGenerator<ModelEvent> {
    if (++runs === 1) {
      yield toolReply(
        tool('a', JOB, { label: 'a' }),
        tool('b', JOB, { label: 'b' }),
        tool('c', JOB, { label: 'c' }),
      );
    } else {
      yield { type: 'result', stop: 'stop', text: 'all done' };
    }
  } });
  const submission = await session.submit(SOURCE.requestId, 'run wave');
  while (started < 3) await setImmediate();
  // Wait for a & b to commit terminals while c stays running.
  while (!['a', 'b'].every(id => [...loadCalls(session.journal.records).values()]
    .some(call => call.schedule?.callId === id && call.status === 'succeeded'))) {
    await setImmediate();
  }
  gate.resolve();
  assert.equal((await submission.wait()).status, 'completed');

  const callA = findCall(session.journal.records, 'a');
  const callB = findCall(session.journal.records, 'b');
  const callC = findCall(session.journal.records, 'c');
  const dispatchSeq = (call: CallRecord) => session.journal.versions(`call:${call.callRef}`)
    .find(v => parseCall(call.callRef, v.value).dispatchStarted === true)?.commitSeq;
  const seqA = dispatchSeq(callA);
  const seqB = dispatchSeq(callB);
  const seqC = dispatchSeq(callC);
  assert.ok(seqA !== undefined);
  assert.equal(seqB, seqA, 'all three initial wave calls commit dispatchStarted in one atomic journal append');
  assert.equal(seqC, seqA, 'all three initial wave calls commit dispatchStarted in one atomic journal append');

  const finalTerminal = session.journal.versions(`call:${callC.callRef}`)
    .find(v => parseCall(callC.callRef, v.value).status === 'succeeded');
  assert.ok(finalTerminal !== undefined);
  const atFinal = session.journal.snapshot({ untilSeq: finalTerminal.commitSeq });
  for (const call of [callA, callB, callC]) {
    const paired = receipts(atFinal, call.callRef);
    assert.equal(paired.length, 1, `final-batch terminal commit piggybacks receipt for ${call.schedule?.callId}`);
    assert.equal(paired[0].content, call.schedule?.content);
    assert.equal(paired[0].isError, false);
    assert.notEqual(paired[0].createdAt, '9999-12-31T23:59:59.999Z');
  }
  const ordered = [callA, callB, callC].map(call => receipts(atFinal, call.callRef)[0].index);
  assert.ok(ordered[0] < ordered[1] && ordered[1] < ordered[2], 'piggybacked receipts stay in declaration order');

  // Verify cold replay via factRead.
  const restored = reopen(session, session.journal.seq, { async *stream(): AsyncGenerator<ModelEvent> {
    yield { type: 'result', stop: 'stop', text: 'unused' };
  } });
  const scope = { requestId: SOURCE.requestId, conversationId: 'main' };
  assert.equal(restored.toolFacts(scope).items.length, 3);
  assert.ok(restored.toolFacts(scope).items.every(item => item.status === 'completed'));
  assert.equal(restored.messages().messages.filter(m => m.role === 'tool').length, 3);
});

test('authorize block during wave admission aborts the entire wave with zero dispatches', { timeout: 15_000 }, async t => {
  let executed = 0;
  const job = defineTool({
    name: JOB, description: 'Should never execute when sibling blocks.', parameters: SCHEMA, sources: SOURCES,
    execute: () => { executed += 1; return { ok: true }; },
  });
  const { start } = fixture(t, job, {
    maxConcurrentTools: 3,
    authorize: access => {
      if (access.action === 'execute' && (access.tool?.arguments as { label?: string } | null)?.label === 'block') return null;
      return true;
    },
  });
  const session = start({ async *stream(): AsyncGenerator<ModelEvent> {
    yield toolReply(
      tool('a', JOB, { label: 'ok1' }),
      tool('b', JOB, { label: 'ok2' }),
      tool('c', JOB, { label: 'block' }),
    );
  } });
  const submission = await session.submit(SOURCE.requestId, 'wave block');
  assert.deepEqual(await submission.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(executed, 0, 'zero host execute() calls may enter before durable wave commit');
  for (const id of ['a', 'b', 'c']) {
    const call = findCall(session.journal.records, id);
    const everDispatched = session.journal.versions(`call:${call.callRef}`)
      .some(v => parseCall(call.callRef, v.value).dispatchStarted === true);
    assert.equal(everDispatched, false, `${id} never committed dispatchStarted: true`);
    assert.equal(call.status, 'not-executed');
  }
});

test('markScheduledDispatchBatch falls back cleanly to per-entry commit when aggregate wave exceeds budget', async () => {
  const records = new Map<string, unknown>();
  const commits: readonly { id: string; value: unknown }[][] = [];
  const makeEntry = (id: string) => {
    const callRef = `ref-${id}`;
    records.set(`call:${callRef}`, {
      callRef, name: JOB, rawArguments: '{}', prepared: null, sources: SOURCES,
      turnId: 'turn-1', requestId: 'req-1', status: 'running', dispatchStarted: false,
      schedule: { batchRef: 'batch-1', callId: id },
    });
    return { id, callRef, name: JOB, arguments: '{}' };
  };
  const entries = [makeEntry('w1'), makeEntry('w2'), makeEntry('w3')];
  const chain = {
    records,
    artifactsDir: undefined,
    commit(changes: readonly { id: string; value: unknown }[]) {
      (commits as { id: string; value: unknown }[][]).push([...changes]);
      for (const change of changes) records.set(change.id, structuredClone(change.value));
    },
  } as unknown as ToolChain;

  const resolvers = entries.map(() => Promise.withResolvers<'entered' | 'closed' | 'too-large'>());
  markScheduledDispatchBatch(
    chain,
    entries.map((entry, idx) => ({
      entry, queueId: idx + 1, prepared: { label: entry.id }, sources: SOURCES,
      open: () => true, resolve: resolvers[idx].resolve, reject: resolvers[idx].reject,
    })),
    {
      // Aggregate (>1 change) exceeds budget; single-entry commits fit.
      fits: changes => changes.length <= 1,
      pair: () => false,
    },
  );
  const marks = await Promise.all(resolvers.map(r => r.promise));
  assert.deepEqual(marks, ['entered', 'entered', 'entered']);
  assert.equal(commits.length, 3, 'fell back to 3 individual per-entry commits');
  for (const entry of entries) {
    assert.equal(parseCall(entry.callRef, records.get(`call:${entry.callRef}`)).dispatchStarted, true);
  }
});

test('compact overlap ACK omits taskId and queue_id and passes factRead cold replay while control ACK stays unchanged', { timeout: 15_000 }, async t => {
  const release = Promise.withResolvers<void>();
  const nextSample = Promise.withResolvers<ModelRequest>();
  const job = defineTool({
    name: JOB, description: 'Overlap ACK test job.', parameters: SCHEMA, sources: SOURCES,
    execute: async ({ label }: { label: string }) => {
      if (label !== 'fast') await release.promise;
      return { result: label };
    },
  });
  const { start, reopen } = fixture(t, job, { mode: 'overlap', maxConcurrentTools: 2, release: release.resolve });
  let runs = 0;
  const session = start({ async *stream(request): AsyncGenerator<ModelEvent> {
    if (++runs === 1) {
      // 4 calls with concurrency 2: fast finishes -> slow2 backfills -> slow3 remains queued while slow1+slow2 run.
      yield toolReply(
        tool('fast', JOB, { label: 'fast' }),
        tool('slow1', JOB, { label: 'slow1' }),
        tool('slow2', JOB, { label: 'slow2' }),
        tool('slow3', JOB, { label: 'slow3' }),
      );
      return;
    }
    if (runs === 2) {
      nextSample.resolve(request);
      release.resolve();
      yield { type: 'result', stop: 'stop', text: 'waiting for slow' };
      return;
    }
    yield { type: 'result', stop: 'stop', text: 'final answer' };
  } });

  const submission = await session.submit(SOURCE.requestId, 'overlap ack check');
  const secondReq = await nextSample.promise;
  assert.equal((await submission.wait()).status, 'completed');

  const slow1 = findCall(session.journal.records, 'slow1');
  const slow3 = findCall(session.journal.records, 'slow3');
  assert.equal(slow1.schedule?.ack, 'running');
  assert.equal(slow3.schedule?.ack, 'queued');
  const [slow1Receipt] = receipts(session.journal.records, slow1.callRef);
  const [slow3Receipt] = receipts(session.journal.records, slow3.callRef);
  assert.equal(slow1Receipt.content, '{"status":"running"}');
  assert.equal(slow3Receipt.content, '{"status":"queued"}');

  const sentSlow1 = secondReq.payload.messages.find(m => m.role === 'tool' && m.callId === 'slow1');
  const sentSlow3 = secondReq.payload.messages.find(m => m.role === 'tool' && m.callId === 'slow3');
  assert.equal(sentSlow1?.content, '{"status":"running"}');
  assert.equal(sentSlow3?.content, '{"status":"queued"}');

  // Verify cold replay through factRead validates compact overlap ACKs cleanly.
  const restored = reopen(session, session.journal.seq, { async *stream(): AsyncGenerator<ModelEvent> {
    yield { type: 'result', stop: 'stop', text: 'unused' };
  } });
  const scope = { requestId: SOURCE.requestId, conversationId: 'main' };
  assert.equal(restored.messages().messages.filter(m => m.role === 'tool').length, 4);
  assert.equal(restored.toolFacts(scope).items.length, 4);
  assert.equal(restored.readToolValue({ ...scope, callRef: slow1.callRef, field: 'evidence' }).text, JSON.stringify({ result: 'slow1' }));
  assert.equal(restored.readToolValue({ ...scope, callRef: slow3.callRef, field: 'evidence' }).text, JSON.stringify({ result: 'slow3' }));
});
