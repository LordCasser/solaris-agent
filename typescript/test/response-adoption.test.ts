/** F11: real Session sampling adopts complete responses in the original attempt batch. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import fs, { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ContentBlock, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import type { AttemptRecord } from '../src/core/model/attempt.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import type { Session } from '../src/session/session.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import { clock, useClock } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const blocks: ContentBlock[] = [{ type: 'reasoning', text: '先想🙂' }, { type: 'text', text: '' }, { type: 'text', text: '雪"\\\n' }, { type: 'reasoning', text: '' }, { type: 'text', text: 'e\u0301終' }];
const response = { text: '雪"\\\ne\u0301終', blocks, stop: 'stop' } satisfies ModelResult;
const metrics = { usage: { input: 7, output: 2 }, finalFields: ['input', 'output'] } satisfies Pick<ModelResult, 'usage' | 'finalFields'>;
function object(value: unknown): Record<string, unknown> { assert.ok(typeof value === 'object' && value !== null && !Array.isArray(value)); return value as Record<string, unknown>; }
function space(t: TestContext, channel: Channel, protocol: ProviderProtocol, contextTokens = 8192) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-response-adoption-'));
  const servers: ReturnType<typeof createAgentServer>[] = [];
  const sessionId = randomUUID();
  const open = (next = protocol) => {
    const providers = [{ ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens }] }];
    const server = createAgentServer({ dataDir, channels: [channel], providers, authorize: () => true, resolveCredential: () => 'secret', protocol: next }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL }) };
  };
  t.after(async () => {
    t.mock.restoreAll(); syncBuiltinESMExports();
    try { for (const server of servers) await server.close(); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });
  return { ...open(), open };
}
function assertAdopted(session: Session, expected = 1): void {
  const attempts = [...session.journal.records].filter(([id, value]) => id.startsWith('attempt:') && object(value).status === 'succeeded');
  assert.equal(attempts.length, expected);
  for (const [id, value] of attempts) {
    const attempt = object(value);
    const ref = id.slice(8, id.lastIndexOf(':'));
    assert.equal(attempt.responseRef, ref);
    const revisions = session.journal.versions(`request:${ref}`);
    const original = object(revisions[0].value);
    const latest = object(revisions.at(-1)!.value);
    const { result, ...metadata } = latest;
    assert.deepEqual(metadata, original);
    assert.deepEqual(result, { text: attempt.text, blocks: attempt.blocks, stop: attempt.stop });
    assert.notEqual(object(result).blocks, attempt.blocks);
    const terminal = session.journal.versions(id).at(-1)!;
    assert.equal(revisions.at(-1)!.commitSeq, terminal.commitSeq);
    assert.equal(revisions.length, 2);
    assert.deepEqual(attempt.usage, metrics.usage);
    assert.deepEqual(attempt.finalFields, metrics.finalFields);
  }
}

for (const carrier of ['generation', 'main', 'direct', 'investigation', 'loop'] as const) {
  test(`${carrier} adopts original metadata, full ordered blocks and attempt reference in one batch`, async t => {
    let calls = 0;
    const protocol: ProviderProtocol = { async *stream() {
      calls += 1;
      yield { type: 'result', ...response, ...metrics, ...(carrier === 'investigation' || carrier === 'loop' ? { stop: 'tools', toolCalls: [{ id: 'end', name: 'end', arguments: '{"answer":"done"}' }] } : {}) };
    } };
    const program = { name: carrier, version: '1', initial: (content: string) => content,
      execute: { configurations: { sample: { model: 'prov/text', instructions: 'Answer.', ...(carrier === 'direct' ? {} : { end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] } }) } } },
      advance: async (_progress: unknown, ctx: import('../src/index.js').WorkflowContext) => { ctx.finish(carrier === 'direct' ? await ctx.request('stable', 'sample') : await ctx.investigate('probe', 'sample')); },
    };
    const channel = carrier === 'generation' ? defineGenerationChannel({ name: carrier, version: '1', model: 'prov/text', instructions: 'Answer.' })
      : carrier === 'main' ? defineInteractiveChannel({ name: carrier, version: '1', model: 'prov/text', instructions: 'Answer.' })
      : carrier === 'loop' ? defineLoopChannel({ ...program, intervalMs: 3600000 }) : defineWorkflowChannel(program);
    const h = space(t, channel, protocol);
    assert.equal((await (await h.session.submit('r1', 'hello')).wait()).status, 'completed');
    await h.session.whenIdle();
    assertAdopted(h.session);
    if (carrier === 'direct') {
      const attemptId = [...h.session.journal.records.keys()].find(id => id.startsWith('attempt:'))!;
      const seq = h.session.journal.versions(attemptId).at(-1)!.commitSeq;
      assert.ok(h.session.journal.versions('workflow').some(version => version.commitSeq === seq && object(object(version.value).requests).stable !== undefined));
    }
    const snapshot = h.session.journal.snapshot();
    await h.server.close();
    let coldCalls = 0;
    const cold = h.open({ async *stream() { coldCalls += 1; throw new Error('unexpected cold sample'); } });
    assert.deepEqual(cold.session.journal.snapshot(), snapshot);
    assert.equal((await (await cold.session.submit('r1', 'ignored')).wait()).status, 'completed');
    assert.equal(coldCalls, 0);
    assert.equal(calls, 1);
  });
}

function generation(readOutput?: (text: string) => unknown) {
  return defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.', ...(readOutput === undefined ? {} : { readOutput }) });
}
function direct() {
  return defineWorkflowChannel({ name: 'direct', version: '1', initial: content => content,
    execute: { configurations: { sample: { model: 'prov/text', instructions: 'Answer.' } } },
    advance: async (_progress, ctx) => { ctx.finish(await ctx.request('stable', 'sample')); },
  });
}

// These are actual fs failures after the model has supplied a final result.
function failFs(t: TestContext, session: Session, failure: 'body-write' | 'body-fsync' | 'journal-write' | 'journal-fsync'): () => number {
  const handle = (session.journal as unknown as { handle: number }).handle;
  const paths = new Map<number, string>();
  const open = fs.openSync; const write = fs.writeSync; const sync = fs.fsyncSync;
  let failures = 0;
  t.mock.method(fs, 'openSync', (...args: Parameters<typeof fs.openSync>) => {
    const fd = open(...args); paths.set(fd, String(args[0])); return fd;
  });
  t.mock.method(fs, 'writeSync', (fd: number, ...args: unknown[]) => {
    if ((failure === 'body-write' && paths.get(fd)?.includes('.response-')) || (failure === 'journal-write' && fd === handle)) {
      failures += 1; throw new Error('disk full');
    }
    return Reflect.apply(write, fs, [fd, ...args]) as number;
  });
  t.mock.method(fs, 'fsyncSync', (fd: number) => {
    if ((failure === 'body-fsync' && paths.get(fd)?.includes('.response-')) || (failure === 'journal-fsync' && fd === handle)) {
      failures += 1; throw new Error('sync failed');
    }
    return sync(fd);
  });
  syncBuiltinESMExports();
  t.after(() => { t.mock.restoreAll(); syncBuiltinESMExports(); });
  return () => failures;
}

for (const carrier of ['generation', 'main', 'direct'] as const) {
  for (const failure of ['body-write', 'body-fsync'] as const) {
    test(`${carrier} ${failure} closes the original attempt once with captured metrics and timestamps`, async t => {
      let calls = 0;
      let h: ReturnType<typeof space>;
      let candidate: AttemptRecord | undefined;
      let failures: (() => number) | undefined;
      const text = 'x'.repeat(9000);
      const protocol: ProviderProtocol = { async *stream() {
        calls += 1;
        yield { type: 'usage', ...metrics };
        failures = failFs(t, h.session, failure);
        yield { type: 'result', text, stop: 'stop' };
      } };
      h = space(t, carrier === 'generation' ? generation() : carrier === 'main'
        ? defineInteractiveChannel({ name: 'main', version: '1', model: 'prov/text', instructions: 'Answer.' }) : direct(), protocol);
      const commit = h.session.commitAttempt.bind(h.session);
      t.mock.method(h.session, 'commitAttempt', (...args: Parameters<Session['commitAttempt']>) => {
        if (args[2].status === 'succeeded') candidate = structuredClone(args[2]);
        return commit(...args);
      });
      assert.deepEqual(await (await h.session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'storage-failed' });
      await h.session.whenIdle();
      assert.ok(candidate !== undefined && candidate.status === 'succeeded');
      const [id, value] = [...h.session.journal.records].find(([id]) => id.startsWith('attempt:'))!;
      const failed = object(value);
      assert.deepEqual(failed, { number: candidate.number, status: 'failed', startedAt: candidate.startedAt, finishedAt: candidate.finishedAt, error: { code: 'storage-failed' }, ...metrics });
      assert.equal(h.session.journal.versions(id).length, 2);
      assert.ok([...h.session.journal.records].filter(([id]) => id.startsWith('request:')).every(([, request]) => object(request).result === undefined));
      assert.equal(h.session.workflow?.record().requests.stable, undefined);
      assert.equal(calls, 1);
      assert.equal(failures!(), 1);
    });
  }
}

for (const carrier of ['generation', 'main', 'direct'] as const) for (const failure of ['journal-write', 'journal-fsync'] as const) {
  test(`${carrier} ${failure} publishes no seq, response or observation seal after the original pending registration`, async t => {
    let h: ReturnType<typeof space>;
    let originalSeq = 0;
    let observation: ReturnType<Session['attemptObservation']> | undefined;
    let requestRef = '';
    let snapshot: Map<string, unknown> | undefined;
    const protocol: ProviderProtocol = { async *stream() {
      const id = [...h.session.journal.records.keys()].find(id => id.startsWith('request:'))!;
      requestRef = id.slice(8);
      observation = h.session.attemptObservation(requestRef, 1);
      yield { type: 'usage', ...metrics };
      originalSeq = h.session.journal.seq;
      snapshot = h.session.journal.snapshot();
      failFs(t, h.session, failure);
      yield { type: 'result', text: 'x'.repeat(9000), stop: 'stop' };
    } };
    h = space(t, carrier === 'generation' ? generation() : carrier === 'main'
      ? defineInteractiveChannel({ name: 'main', version: '1', model: 'prov/text', instructions: 'Answer.' }) : direct(), protocol);
    assert.deepEqual(await (await h.session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'storage-failed' });
    assert.equal(h.session.journal.seq, originalSeq);
    assert.deepEqual(h.session.journal.snapshot(), snapshot);
    assert.equal(object(h.session.journal.records.get(`attempt:${requestRef}:1`)).status, 'pending');
    assert.equal(object(h.session.journal.records.get(`request:${requestRef}`)).result, undefined);
    assert.equal(h.session.attemptObservation(requestRef, 1), observation);
    assert.deepEqual(observation!.snapshot(), { usage: metrics.usage, finalFields: new Set(metrics.finalFields) });
    const bytes = readFileSync(h.session.journal.path);
    assert.throws(() => h.session.journal.append([{ id: `attempt:${requestRef}:1`, value: { number: 1, status: 'failed', error: { code: 'storage-failed' }, finishedAt: 'original' } }]), (error: unknown) => error instanceof ServiceError && error.code === 'storage-failed');
    assert.deepEqual(readFileSync(h.session.journal.path), bytes);
    t.mock.restoreAll(); syncBuiltinESMExports();
    await assert.rejects(h.server.close(), (error: unknown) => error instanceof ServiceError && error.code === 'storage-failed');
  });
}

test('300000 escaped characters in generation remain canonical while readOutput stores its small business object', async t => {
  const text = '"\\\n'.repeat(100000);
  let calls = 0;
  const h = space(t, generation(value => { assert.equal(value, text); return { accepted: true }; }), { async *stream() { calls += 1; yield { type: 'result', text, stop: 'stop', ...metrics }; } });
  assert.deepEqual(await (await h.session.submit('r1', 'hello')).wait(), { status: 'completed', output: { accepted: true } });
  assertAdopted(h.session);
  const input = object(h.session.journal.records.get('input:r1'));
  assert.deepEqual(input.output, { accepted: true });
  assert.equal(input.responseRef, undefined);
  const lines = readFileSync(h.session.journal.path, 'utf8').trimEnd().split('\n');
  assert.ok(lines.every(line => Buffer.byteLength(line + '\n') <= MAX_RECORD_BYTES));
  assert.ok(!lines.some(line => line.includes(text)));
  const snapshot = h.session.journal.snapshot();
  const requestId = [...h.session.journal.records.keys()].find(id => id.startsWith('request:'))!;
  const attemptId = [...h.session.journal.records.keys()].find(id => id.startsWith('attempt:'))!;
  const request = object(h.session.journal.records.get(requestId));
  const attempt = object(h.session.journal.records.get(attemptId));
  (object(request.result).blocks as ContentBlock[])[0].text = 'mutated request mirror';
  assert.equal((attempt.blocks as ContentBlock[])[0].text, text);
  assert.deepEqual(h.session.journal.snapshot(), snapshot);
  await h.server.close();
  const cold = h.open({ async *stream() { throw new Error('cold sample'); } });
  assert.deepEqual(cold.session.journal.snapshot(), snapshot);
  assert.deepEqual(await (await cold.session.submit('r1', 'ignored')).wait(), { status: 'completed', output: { accepted: true } });
  assert.equal(calls, 1);
});

test('a real oversized non-body field preserves the original pending and observations for a qualified smaller append', async t => {
  const entered = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  let calls = 0;
  const h = space(t, generation(), { async *stream() { calls += 1; yield { type: 'usage', ...metrics }; entered.resolve(); await release.promise; yield { type: 'result', ...response }; } });
  const submission = await h.session.submit('r1', 'hello');
  await entered.promise;
  const ref = [...h.session.journal.records.keys()].find(id => id.startsWith('request:'))!.slice(8);
  const pending = object(h.session.journal.records.get(`attempt:${ref}:1`));
  const observation = h.session.attemptObservation(ref, 1);
  const candidate: AttemptRecord = { number: 1, status: 'succeeded', startedAt: String(pending.startedAt), finishedAt: '2026-01-01T00:00:00.000Z', text: response.text, blocks: blocks.map(block => ({ ...block })), stop: 'stop' };
  const snapshot = h.session.journal.snapshot(); const seq = h.session.journal.seq;
  assert.throws(() => h.session.recordAttempt(ref, { ...candidate, unrelated: 'x'.repeat(MAX_RECORD_BYTES) } as AttemptRecord), (error: unknown) => error instanceof ServiceError && error.code === 'record-too-large');
  assert.equal(h.session.journal.seq, seq);
  assert.deepEqual(h.session.journal.snapshot(), snapshot);
  assert.equal(h.session.attemptObservation(ref, 1), observation);
  assert.deepEqual(observation.snapshot(), { usage: metrics.usage, finalFields: new Set(metrics.finalFields) });
  assert.equal(h.session.recordAttempt(ref, candidate), true);
  assertAdopted(h.session);
  assert.notEqual(h.session.attemptObservation(ref, 1), observation);
  const accepted = h.session.journal.snapshot();
  // Neither another success nor dispatch failure cleanup can replace this terminal.
  assert.equal(h.session.recordAttempt(ref, { ...candidate, text: 'late', blocks: [{ type: 'text', text: 'late' }] }), false);
  assert.deepEqual(h.session.journal.snapshot(), accepted);
  release.resolve();
  assert.equal((await submission.wait()).status, 'completed');
  assert.equal(calls, 1);
});

test('child and ask use their original sampling owner while retaining all ordered blocks', async t => {
  let mainCalls = 0; let childCalls = 0; let askCalls = 0;
  const channel = defineInteractiveChannel({ name: 'delegation', version: '1', model: 'prov/text', instructions: 'PARENT.',
    delegation: { maxGeneration: 2, maxChildren: 4, targets: { probe: { model: 'prov/text', instructions: 'CHILD.', end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] } } } },
  });
  const protocol: ProviderProtocol = { async *stream(request) {
    const isChild = request.payload.messages[0].content.includes('CHILD.');
    let toolCalls: ModelResult['toolCalls'];
    if (request.payload.tools === undefined) { askCalls += 1; }
    else if (isChild) { childCalls += 1; toolCalls = [{ id: 'end', name: 'end', arguments: '{"answer":"nested"}' }]; }
    else {
      mainCalls += 1;
      if (mainCalls === 1) toolCalls = [{ id: 'create', name: 'conversation_create', arguments: '{"key":"a","target":"probe","material":"source"}' }];
      else if (mainCalls === 2) toolCalls = [{ id: 'observe', name: 'conversation_observe', arguments: '{"wait":true}' }];
      else if (mainCalls === 3) {
        const receipt = request.payload.messages.filter(message => message.role === 'tool').map(message => JSON.parse(message.content) as Record<string, unknown>).find(value => typeof value.conversationId === 'string')!;
        toolCalls = [{ id: 'ask', name: 'conversation_message', arguments: JSON.stringify({ mode: 'ask', conversationId: receipt.conversationId, content: 'what did you find' }) }];
      }
    }
    yield { type: 'result', ...response, ...metrics, ...(toolCalls === undefined ? {} : { stop: 'tools', toolCalls }) };
  } };
  const h = space(t, channel, protocol);
  assert.deepEqual(await (await h.session.submit('r1', 'hello')).wait(), { status: 'completed', output: response.text });
  assert.deepEqual([mainCalls, childCalls, askCalls], [4, 1, 1]);
  assertAdopted(h.session, 6);
  const requests = [...h.session.journal.records].filter(([id]) => id.startsWith('request:')).map(([, value]) => object(value));
  assert.ok(requests.some(request => request.origin === 'child-interactive'));
  assert.ok(requests.some(request => request.purpose === 'ask'));
  assert.ok(requests.every(request => object(request.owner).submissionId === 'r1'));
});

for (const failure of [undefined, 'body-write', 'body-fsync'] as const) {
  test(`summary ${failure ?? 'success'} uses the original attempt batch without a storage retry`, async t => {
    let h: ReturnType<typeof space>;
    let calls = 0;
    let candidate: AttemptRecord | undefined;
    const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
    const summaryBlocks: ContentBlock[] = [{ type: 'reasoning', text: 'summary rationale' }, { type: 'text', text: summary }, { type: 'reasoning', text: '' }];
    const protocol: ProviderProtocol = { async *stream(request) {
      calls += 1;
      const isSummary = request.payload.messages[0].content.includes('summary') || calls === 2;
      if (isSummary && failure !== undefined) failFs(t, h.session, failure);
      yield { type: 'result', text: calls === 1 ? 'a'.repeat(12000) : isSummary ? (failure === undefined ? summary : 'x'.repeat(9000)) : response.text,
        ...(isSummary && failure === undefined ? { blocks: summaryBlocks } : {}), stop: 'stop', ...metrics };
    } };
    const channel = defineInteractiveChannel({ name: 'summary', version: '1', model: 'prov/text', instructions: 'Chat briefly.' });
    h = space(t, channel, protocol, 6000);
    const commit = h.session.commitAttempt.bind(h.session);
    t.mock.method(h.session, 'commitAttempt', (...args: Parameters<Session['commitAttempt']>) => {
      if (object(h.session.journal.records.get(`request:${args[1]}`)).purpose === 'summary' && args[2].status === 'succeeded') candidate = structuredClone(args[2]);
      return commit(...args);
    });
    assert.equal((await (await h.session.submit('r1', 'q1')).wait()).status, 'completed');
    const result = await (await h.session.submit('r2', 'u'.repeat(6000))).wait();
    assert.deepEqual(result, failure === undefined ? { status: 'completed', output: response.text } : { status: 'failed', code: 'storage-failed' });
    const [id, value] = [...h.session.journal.records].find(([id, request]) => id.startsWith('request:') && object(request).purpose === 'summary')!;
    const ref = id.slice(8);
    if (failure === undefined) {
      assert.equal(calls, 3);
      assertAdopted(h.session, 3);
      assert.deepEqual(object(object(value).result).blocks, summaryBlocks);
    } else {
      assert.equal(calls, 2);
      assert.equal(object(value).result, undefined);
      const attempt = object(h.session.journal.records.get(`attempt:${ref}:1`));
      assert.ok(candidate !== undefined && candidate.status === 'succeeded');
      assert.deepEqual(attempt, { number: 1, status: 'failed', startedAt: candidate.startedAt, finishedAt: candidate.finishedAt, error: { code: 'storage-failed' }, ...metrics });
      assert.equal(h.session.journal.records.has(`attempt:${ref}:2`), false);
      assert.equal(h.session.journal.versions(`attempt:${ref}:1`).length, 2);
    }
  });
}

for (const carrier of ['generation', 'main', 'direct'] as const) {
  for (const stop of ['cancel', 'close'] as const) {
    test(`${carrier} ${stop} rejects a late protocol response`, async t => {
      const entered = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>();
      t.after(() => release.resolve());
      const channel = carrier === 'generation' ? generation() : carrier === 'main'
        ? defineInteractiveChannel({ name: 'main', version: '1', model: 'prov/text', instructions: 'Answer.' }) : direct();
      const h = space(t, channel, { async *stream() { yield { type: 'usage', ...metrics }; entered.resolve(); await release.promise; yield { type: 'result', ...response }; } });
      const submission = await h.session.submit('r1', 'hello');
      await entered.promise;
      if (stop === 'cancel') await h.session.cancel(); else await h.session.close();
      release.resolve();
      await new Promise<void>(resolve => setImmediate(resolve));
      assert.deepEqual(await submission.wait(), stop === 'cancel' ? { status: 'cancelled' } : { status: 'failed', code: 'stop-unknown' });
      assert.ok([...h.session.journal.records].filter(([id]) => id.startsWith('request:')).every(([, value]) => object(value).result === undefined));
      assert.ok([...h.session.journal.records].filter(([id]) => id.startsWith('attempt:')).every(([, value]) => object(value).status !== 'succeeded' && object(value).responseRef === undefined));
      assert.equal(h.session.workflow?.record().requests.stable, undefined);
    });
  }
}

test('shared steer retains canonical turn request ownership for each adopted response', async t => {
  const entered = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  let calls = 0;
  const channel = defineInteractiveChannel({ name: 'steer', version: '1', model: 'prov/text', instructions: 'Answer.' });
  const h = space(t, channel, { async *stream() { calls += 1; if (calls === 1) { entered.resolve(); await release.promise; } yield { type: 'result', ...response, ...metrics }; } });
  const original = await h.session.submit('r1', 'hello');
  await entered.promise;
  const steer = await h.session.submit('r2', 'adjust', { mode: 'steer' });
  release.resolve();
  assert.deepEqual(await original.wait(), { status: 'completed', output: response.text });
  assert.deepEqual(await steer.wait(), { status: 'completed', output: response.text });
  assertAdopted(h.session, 2);
  const requests = [...h.session.journal.records].filter(([id]) => id.startsWith('request:'));
  assert.ok(requests.every(([, value]) => object(object(value).owner).submissionId === 'r1'));
});

for (const failure of ['body-write', 'body-fsync'] as const) {
  test(`child ${failure} retains its original failed attempt and does not sample again`, async t => {
    let h: ReturnType<typeof space>;
    let mainCalls = 0; let childCalls = 0;
    let candidate: AttemptRecord | undefined;
    const channel = defineInteractiveChannel({ name: 'child-failure', version: '1', model: 'prov/text', instructions: 'PARENT.',
      delegation: { maxGeneration: 2, maxChildren: 4, targets: { probe: { model: 'prov/text', instructions: 'CHILD.', end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] } } } },
    });
    const protocol: ProviderProtocol = { async *stream(request) {
      if (request.payload.messages[0].content.includes('CHILD.')) {
        childCalls += 1;
        failFs(t, h.session, failure);
        yield { type: 'result', text: 'x'.repeat(9000), stop: 'stop', ...metrics };
      } else {
        mainCalls += 1;
        const toolCalls = mainCalls === 1 ? [{ id: 'create', name: 'conversation_create', arguments: '{"key":"a","target":"probe","material":"source"}' }]
          : mainCalls === 2 ? [{ id: 'observe', name: 'conversation_observe', arguments: '{"wait":true}' }] : undefined;
        yield { type: 'result', ...response, ...metrics, ...(toolCalls === undefined ? {} : { stop: 'tools', toolCalls }) };
      }
    } };
    h = space(t, channel, protocol);
    const commit = h.session.commitAttempt.bind(h.session);
    t.mock.method(h.session, 'commitAttempt', (...args: Parameters<Session['commitAttempt']>) => {
      if (object(h.session.journal.records.get(`request:${args[1]}`)).origin === 'child-interactive' && args[2].status === 'succeeded') candidate = structuredClone(args[2]);
      return commit(...args);
    });
    assert.equal((await (await h.session.submit('r1', 'hello')).wait()).status, 'completed');
    assert.equal(childCalls, 1);
    const [id, value] = [...h.session.journal.records].find(([id, request]) => id.startsWith('request:') && object(request).origin === 'child-interactive')!;
    const attempt = object(h.session.journal.records.get(`attempt:${id.slice(8)}:1`));
    assert.ok(candidate !== undefined && candidate.status === 'succeeded');
    assert.deepEqual(attempt, { number: 1, status: 'failed', startedAt: candidate.startedAt, finishedAt: candidate.finishedAt, error: { code: 'storage-failed' }, ...metrics });
    assert.equal(object(value).result, undefined);
    const child = [...h.session.journal.records].find(([id]) => id.startsWith('conversation:child:'))!;
    assert.partialDeepStrictEqual(child[1], { status: 'failed', code: 'storage-failed' });
  });
}

test('body failure without protocol measurements does not invent zero usage or final fields', async t => {
  let h: ReturnType<typeof space>;
  h = space(t, generation(), { async *stream() { failFs(t, h.session, 'body-write'); yield { type: 'result', text: 'x'.repeat(9000), stop: 'stop' }; } });
  assert.deepEqual(await (await h.session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'storage-failed' });
  const attempt = object([...h.session.journal.records].find(([id]) => id.startsWith('attempt:'))![1]);
  assert.equal('usage' in attempt, false);
  assert.equal('finalFields' in attempt, false);
});

test('only an explicitly qualified exact request owner can adopt; generic success batches never infer a response', async t => {
  const entered = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  const h = space(t, generation(), { async *stream() { yield { type: 'usage', ...metrics }; entered.resolve(); await release.promise; yield { type: 'result', ...response }; } });
  const submission = await h.session.submit('r1', 'hello');
  await entered.promise;
  const originalId = [...h.session.journal.records.keys()].find(id => id.startsWith('request:'))!;
  const request = object(h.session.journal.records.get(originalId));
  const pending = object([...h.session.journal.records].find(([id]) => id.startsWith('attempt:'))![1]);
  const candidate: AttemptRecord = { number: 1, status: 'succeeded', startedAt: String(pending.startedAt), finishedAt: '2026-01-01T00:00:00.000Z', ...response, blocks: structuredClone(blocks) };
  for (const [ref, metadata] of [
    ['wrong-owner', { ...request, owner: { ...object(request.owner), submissionId: 'other' } }],
    ['wrong-ref', { ...request, requestRef: 'different' }],
  ] as const) {
    h.session.appendBusiness([{ id: `request:${ref}`, value: metadata }]);
    h.session.recordAttempt(ref, { number: 1, status: 'pending', startedAt: String(pending.startedAt) });
    const before = h.session.journal.snapshot();
    assert.throws(() => h.session.recordAttempt(ref, candidate), (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session');
    assert.deepEqual(h.session.journal.snapshot(), before);
    assert.equal(object(h.session.journal.records.get(`request:${ref}`)).result, undefined);
  }
  h.session.appendBusiness([{ id: 'request:unclaimed', value: { ...request } }, { id: 'attempt:unclaimed:1', value: candidate }]);
  assert.equal(object(h.session.journal.records.get('request:unclaimed')).result, undefined);
  assert.equal(object(h.session.journal.records.get('attempt:unclaimed:1')).responseRef, undefined);
  h.session.appendBusiness([{ id: 'request:old-terminal', value: { ...request } }, { id: 'attempt:old-terminal', value: { number: 1, status: 'failed', error: { code: 'stop-unknown' }, finishedAt: 'original' } }]);
  const before = h.session.journal.snapshot();
  assert.equal(h.session.recordAttempt('old-terminal', candidate), false);
  assert.deepEqual(h.session.journal.snapshot(), before);
  release.resolve();
  assert.equal((await submission.wait()).status, 'completed');
});

test('readOutput rejection keeps the protocol response adopted before the business failure', async t => {
  const h = space(t, generation(() => { throw new Error('business rejection'); }), { async *stream() { yield { type: 'result', ...response, ...metrics }; } });
  assert.deepEqual(await (await h.session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'invalid-output' });
  assertAdopted(h.session);
});

test('revoked direct phase cannot adopt a late response or stable cache even while the same input is active', async t => {
  const entered = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>();
  const phaseTwo = Promise.withResolvers<void>(); const finish = Promise.withResolvers<void>();
  t.after(() => { release.resolve(); finish.resolve(); });
  let oldSample: Promise<string> | undefined;
  const channel = defineWorkflowChannel({ name: 'revoked', version: '1', initial: content => content,
    execute: { configurations: { sample: { model: 'prov/text', instructions: 'Answer.' } } },
    advance: async (progress, ctx) => {
      if (progress.saved['1'] === undefined) {
        oldSample = ctx.request('stable', 'sample'); void oldSample.catch(() => undefined);
        await entered.promise; ctx.save({ phase: 1 });
      } else { phaseTwo.resolve(); await finish.promise; ctx.finish('done'); }
    },
  });
  const h = space(t, channel, { async *stream() { yield { type: 'usage', ...metrics }; entered.resolve(); await release.promise; yield { type: 'result', ...response }; } });
  const submission = await h.session.submit('r1', 'hello');
  await phaseTwo.promise;
  const before = h.session.journal.snapshot(); const seq = h.session.journal.seq;
  release.resolve(); await Promise.allSettled([oldSample!]);
  assert.equal(h.session.journal.seq, seq);
  assert.deepEqual(h.session.journal.snapshot(), before);
  assert.equal(h.session.workflow!.record().requests.stable, undefined);
  assert.ok([...h.session.journal.records].filter(([id]) => id.startsWith('request:')).every(([, value]) => object(value).result === undefined));
  finish.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
});

for (const carrier of ['generation', 'main'] as const) {
  test(`${carrier} close reentered by the success timestamp prevents response adoption`, async t => {
    let h: ReturnType<typeof space>;
    let closing: Promise<void> | undefined;
    let entered = false;
    const original = clock();
    t.after(() => { useClock(original); });
    const channel = carrier === 'generation' ? generation() : defineInteractiveChannel({ name: 'main', version: '1', model: 'prov/text', instructions: 'Answer.' });
    h = space(t, channel, { async *stream() {
      useClock({ ...original, now: () => {
        if (!entered) { entered = true; closing = h.session.close(); }
        return original.now();
      } });
      yield { type: 'result', ...response, ...metrics };
    } });
    const submission = await h.session.submit('r1', 'hello');
    await submission.wait();
    await closing;
    assert.equal(entered, true);
    assert.ok([...h.session.journal.records].filter(([id]) => id.startsWith('request:')).every(([, value]) => object(value).result === undefined));
    const attempt = object([...h.session.journal.records].find(([id]) => id.startsWith('attempt:'))![1]);
    assert.equal(attempt.status, 'failed');
    assert.deepEqual(attempt.error, { code: 'stop-unknown' });
    assert.deepEqual(attempt.usage, metrics.usage);
    assert.deepEqual(attempt.finalFields, metrics.finalFields);
    assert.equal(attempt.responseRef, undefined);
  });
}
