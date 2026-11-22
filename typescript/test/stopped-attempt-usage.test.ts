/** Stopped real dispatches preserve their exact attempt observation in the original batch. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineWorkflowChannel, ModelError, ServiceError } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { Session } from '../src/session/session.js';
import type { AttemptRecord } from '../src/core/model/attempt.js';
import { runAttempt, stoppedUnknownAttempt } from '../src/core/model/attempt.js';
import { AttemptObservation } from '../src/core/model/observation.js';
import { buildRequest } from '../src/core/model/request.js';
import { parseAttemptKey } from '../src/records/attempt.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('test timeout')), 4000); })]);
  } finally { clearTimeout(timer); }
}

function workspace(t: TestContext, channel: Channel, protocol: ProviderProtocol, smallModel = false) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-stopped-usage-'));
  const sessionId = randomUUID();
  const servers: ReturnType<typeof createAgentServer>[] = [];
  const open = (injected: ProviderProtocol) => {
    const provider = smallModel ? { ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens: 6000, maxOutputTokens: 200 }] } : PROVIDER;
    const server = createAgentServer({ dataDir, channels: [channel], providers: [provider], authorize: () => true, resolveCredential: () => 'secret', protocol: injected }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL }) };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { ...open(protocol), open };
}

function attempts(session: Session) {
  return [...session.journal.records].flatMap(([id, value]) => {
    const key = parseAttemptKey(id);
    return key === null ? [] : [{ id, ref: key.requestRef, value: value as AttemptRecord }];
  });
}

const confirmed = { usage: { input: 100, cacheRead: 60 }, finalFields: ['input', 'cacheRead'] } satisfies Pick<Extract<ModelEvent, { type: 'usage' }>, 'usage' | 'finalFields'>;

/** Usage is consumed before the parked notification; a second gate emits late events. */
class MeteredPark implements ProviderProtocol {
  calls = 0;
  readonly parked = Promise.withResolvers<void>();
  readonly release = Promise.withResolvers<void>();
  readonly done = Promise.withResolvers<void>();
  readonly late = Promise.withResolvers<void>();
  readonly finishLate = Promise.withResolvers<void>();
  constructor(private readonly cooperative: boolean, private readonly pauseAfterLate = false) {}
  async *stream(_request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    const abort = Promise.withResolvers<void>();
    signal.addEventListener('abort', () => abort.resolve(), { once: true });
    try {
      yield { type: 'usage', ...confirmed };
      yield { type: 'usage', usage: { output: 12 } };
      yield { type: 'usage', usage: { output: 10 } };
      this.parked.resolve();
      if (this.cooperative) await Promise.race([abort.promise, this.release.promise]);
      else await this.release.promise;
      if (this.cooperative && signal.aborted) throw new Error('cooperative abort');
      yield this.pauseAfterLate
        ? { type: 'usage', usage: { output: 9 }, finalFields: ['output'] }
        : { type: 'usage', usage: { input: 999, output: 999 }, finalFields: ['input', 'output'] };
      this.late.resolve();
      if (this.pauseAfterLate) await this.finishLate.promise;
      yield { type: 'result', text: 'late success', stop: 'stop' };
    } finally { this.done.resolve(); }
  }
}

for (const kind of ['generation', 'interactive'] as const) {
  for (const operation of ['cancel', 'close', 'deadline'] as const) {
    for (const cooperative of [true, false]) {
      test(`${kind} ${operation} keeps pre-stop observations (${cooperative ? 'cooperates' : 'ignores abort'}) and cold reads dispatch zero`, async t => {
        const protocol = new MeteredPark(cooperative);
        t.after(() => protocol.release.resolve());
        const declaration = { name: kind, version: '1', model: 'prov/text', instructions: 'Answer.', ...(operation === 'deadline' ? { limits: { timeoutMs: 100 } } : {}) };
        const channel = kind === 'generation' ? defineGenerationChannel(declaration) : defineInteractiveChannel(declaration);
        const space = workspace(t, channel, protocol);
        const submission = await space.session.submit('owner', 'question');
        await bounded(protocol.parked.promise);
        assert.equal(attempts(space.session)[0].value.status, 'pending');
        if (operation === 'cancel') assert.deepEqual(await bounded(space.session.cancel()), { status: 'cancelled' });
        else if (operation === 'close') await bounded(space.server.close());
        const outcome = await bounded(submission.wait());
        assert.deepEqual(outcome, operation === 'cancel' ? { status: 'cancelled' } : { status: 'failed', code: operation === 'deadline' ? 'deadline' : 'stop-unknown' });
        const [attempt] = attempts(space.session);
        assert.partialDeepStrictEqual(attempt.value, { number: 1, status: 'failed', error: { code: operation === 'deadline' ? 'deadline' : 'stop-unknown' }, usage: { input: 100, cacheRead: 60, output: 10 }, finalFields: ['input', 'cacheRead'] });
        const bytes = readFileSync(space.session.journal.path);
        protocol.release.resolve();
        await bounded(protocol.done.promise);
        await new Promise<void>(resolve => setImmediate(resolve));
        assert.deepEqual(readFileSync(space.session.journal.path), bytes);
        assert.equal(protocol.calls, 1);
        if (operation === 'close') {
          assert.equal(space.session.journal.records.has('stop'), false);
          if (kind === 'generation') assert.equal((space.session.journal.records.get('input:owner') as { status: string }).status, 'accepted');
        }
        const live = operation === 'close' ? undefined : space.session.usage({ requestId: 'owner' });
        await space.server.close();
        let coldCalls = 0;
        const cold = space.open({ async *stream(): AsyncGenerator<ModelEvent> { coldCalls += 1; throw new Error('cold dispatch'); } });
        const usage = cold.session.usage({ requestId: 'owner' });
        if (live !== undefined) assert.deepEqual(usage, live);
        assert.equal(usage.totals.attempts, 1);
        assert.deepEqual(usage.totals.tokens.input, { observed: 100, reportedAttempts: 1, finalAttempts: 1 });
        assert.deepEqual(usage.totals.tokens.output, { observed: 10, reportedAttempts: 1, finalAttempts: 0 });
        assert.equal(usage.totals.tokens.total, null);
        assert.equal(usage.totals.cache.hitRate, 0.6);
        assert.equal(coldCalls, 0);
      });
    }
  }
}

for (const operation of ['cancel', 'close'] as const) {
  test(`concurrent workflow siblings retain isolated observations on ${operation}`, async t => {
    const both = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const done = Promise.withResolvers<void>();
    let calls = 0;
    let finished = 0;
    t.after(() => release.resolve());
    const protocol: ProviderProtocol = { async *stream(request) {
      calls += 1;
      const count = request.payload.messages.at(-1)?.content === 'A' ? 11 : 22;
      yield { type: 'usage', usage: { input: count }, finalFields: ['input'] };
      if (calls === 2) both.resolve();
      await release.promise;
      yield { type: 'usage', usage: { input: 999 } };
      yield { type: 'result', text: 'late', stop: 'stop' };
      finished += 1;
      if (finished === 2) done.resolve();
    } };
    const channel = defineWorkflowChannel({ name: 'siblings', version: '1', initial: content => content,
      advance: async (_progress, ctx) => { ctx.finish(await Promise.all(['A', 'B'].map(key => ctx.investigate(key, 'probe', key)))); },
      execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', end: { type: 'object' } } } },
    });
    const space = workspace(t, channel, protocol);
    const submission = await space.session.submit('owner', 'question');
    await bounded(both.promise);
    if (operation === 'cancel') await bounded(space.session.cancel());
    else await bounded(space.server.close());
    assert.deepEqual(await bounded(submission.wait()), operation === 'cancel' ? { status: 'cancelled' } : { status: 'failed', code: 'stop-unknown' });
    const facts = attempts(space.session);
    assert.equal(facts.length, 2);
    assert.equal(new Set(facts.map(row => row.ref)).size, 2);
    for (const row of facts) {
      const request = space.session.journal.records.get(`request:${row.ref}`) as { messages: { content: string }[] };
      assert.partialDeepStrictEqual(row.value, { status: 'failed', usage: { input: request.messages.at(-1)?.content === 'A' ? 11 : 22 }, finalFields: ['input'] });
    }
    const bytes = readFileSync(space.session.journal.path);
    release.resolve();
    await bounded(done.promise);
    await new Promise<void>(resolve => setImmediate(resolve));
    assert.deepEqual(readFileSync(space.session.journal.path), bytes);
    assert.equal(calls, 2);
    await space.server.close();
    let coldCalls = 0;
    const cold = space.open({ async *stream(): AsyncGenerator<ModelEvent> { coldCalls += 1; throw new Error('cold dispatch'); } });
    assert.equal(cold.session.usage({ requestId: 'owner' }).totals.tokens.input.observed, 33);
    assert.equal(cold.session.usage().totals.tokens.input.finalAttempts, 2);
    assert.equal(coldCalls, 0);
  });
}

test('old phase direct sample retains observed spend while its late success and cache remain revoked', async t => {
  const protocol = new MeteredPark(false);
  const phaseTwo = Promise.withResolvers<void>();
  const finish = Promise.withResolvers<void>();
  let oldSample: Promise<string> | undefined;
  t.after(() => { protocol.release.resolve(); finish.resolve(); });
  const channel = defineWorkflowChannel({ name: 'phase', version: '1', initial: content => content,
    advance: async (progress, ctx) => {
      if (progress.saved['1'] === undefined) {
        oldSample = ctx.request('old', 'probe');
        void oldSample.catch(() => undefined);
        await protocol.parked.promise;
        ctx.save({ phase: 1 });
      } else { phaseTwo.resolve(); await finish.promise; ctx.finish('done'); }
    }, execute: { configurations: { probe: { model: 'prov/text', instructions: 'Sample.' } } },
  });
  const space = workspace(t, channel, protocol);
  const submission = await space.session.submit('owner', 'question');
  await bounded(phaseTwo.promise);
  assert.partialDeepStrictEqual(attempts(space.session)[0].value, { status: 'failed', usage: { input: 100, cacheRead: 60, output: 10 }, finalFields: ['input', 'cacheRead'] });
  const before = readFileSync(space.session.journal.path);
  protocol.release.resolve();
  await bounded(Promise.allSettled([oldSample!]));
  await bounded(protocol.done.promise);
  assert.deepEqual(readFileSync(space.session.journal.path), before);
  assert.equal(space.session.workflow!.record().requests.old, undefined);
  assert.equal(space.session.usage().totals.tokens.input.observed, 100);
  finish.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  assert.equal(protocol.calls, 1);
});

test('real summary retry binds observation to attempt two and cancellation never dispatches replacement answer', async t => {
  const held = new MeteredPark(false);
  let calls = 0;
  const protocol: ProviderProtocol = { async *stream(request, signal) {
    calls += 1;
    if (calls === 1) { yield { type: 'result', text: 'a'.repeat(12000), stop: 'stop' }; return; }
    if (calls === 2) { yield { type: 'usage', usage: { input: 7 }, finalFields: ['input'] }; throw new ModelError('transport'); }
    yield* held.stream(request, signal);
  } };
  t.after(() => held.release.resolve());
  const channel = defineInteractiveChannel({ name: 'summary', version: '1', model: 'prov/text', instructions: 'Chat.' });
  const space = workspace(t, channel, protocol, true);
  await bounded((await space.session.submit('first', 'question')).wait());
  const second = await space.session.submit('second', 'u'.repeat(6000));
  await bounded(held.parked.promise);
  await bounded(space.session.cancel());
  assert.deepEqual(await bounded(second.wait()), { status: 'cancelled' });
  const summary = [...space.session.journal.records].find(([id, value]) => id.startsWith('request:') && (value as { purpose: string }).purpose === 'summary');
  assert.ok(summary);
  const rows = attempts(space.session).filter(row => row.ref === summary[0].slice(8));
  assert.equal(rows.length, 2);
  assert.partialDeepStrictEqual(rows[0].value, { number: 1, status: 'failed', usage: { input: 7 }, finalFields: ['input'] });
  assert.partialDeepStrictEqual(rows[1].value, { number: 2, status: 'failed', error: { code: 'stop-unknown' }, usage: { input: 100, cacheRead: 60, output: 10 }, finalFields: ['input', 'cacheRead'] });
  assert.equal(space.session.usage({ requestId: 'second' }).totals.tokens.input.observed, 107);
  const bytes = readFileSync(space.session.journal.path);
  held.release.resolve();
  await bounded(held.done.promise);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.deepEqual(readFileSync(space.session.journal.path), bytes);
  assert.equal(calls, 3);
});

test('same exact handle cannot dispatch twice and a rejected second wait does not end the first observation', async t => {
  const parked = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const done = Promise.withResolvers<void>();
  const abort = new AbortController();
  const handle = new AttemptObservation();
  let calls = 0;
  const protocol: ProviderProtocol = { async *stream() {
    calls += 1;
    try {
      yield { type: 'result', text: 'not finished', stop: 'stop', usage: { input: 5 }, finalFields: ['input'] };
      parked.resolve();
      await release.promise;
      yield { type: 'usage', usage: { output: 2 }, finalFields: ['output'] };
    } finally { done.resolve(); }
  } };
  t.after(() => release.resolve());
  const frozen = buildRequest({ model: 'prov/text', sampling: {} }, { provider: PROVIDER, entry: PROVIDER.models[0] }, [{ role: 'user', content: 'question' }], { origin: 'generation', purpose: 'answer', owner: { submissionId: 'owner' } });
  const first = runAttempt(protocol, PROVIDER, frozen.record, 'secret', { signal: abort.signal }, handle);
  await bounded(parked.promise);
  await assert.rejects(runAttempt(protocol, PROVIDER, frozen.record, 'secret', { signal: abort.signal }, handle), (error: unknown) => error instanceof ModelError && error.code === 'invalid-stream');
  release.resolve();
  const result = await bounded(first);
  assert.deepEqual(result.usage, { input: 5, output: 2 });
  assert.deepEqual(result.finalFields, ['input', 'output']);
  await bounded(done.promise);
  await assert.rejects(runAttempt(protocol, PROVIDER, frozen.record, 'secret', { signal: abort.signal }, handle), (error: unknown) => error instanceof ModelError && error.code === 'invalid-stream');
  assert.equal(calls, 1);
  handle.observe({ usage: { output: 99 } });
  assert.deepEqual(handle.snapshot().usage, { input: 5, output: 2 });
});

test('real Journal rejects entire terminal batch, retains live observation, then retry seals its later correction once', async t => {
  const protocol = new MeteredPark(false, true);
  t.after(() => { protocol.release.resolve(); protocol.finishLate.resolve(); });
  const channel = defineGenerationChannel({ name: 'retry', version: '1', model: 'prov/text', instructions: 'Answer.' });
  const space = workspace(t, channel, protocol);
  await space.session.submit('owner', 'question');
  await bounded(protocol.parked.promise);
  const original = attempts(space.session)[0];
  const handle = space.session.attemptObservation(original.ref, original.value.number);
  const seq = space.session.journal.seq;
  const before = readFileSync(space.session.journal.path);
  const oversized = [{ id: original.id, value: stoppedUnknownAttempt(original.value) }, { id: 'oversized', value: 'x'.repeat(MAX_RECORD_BYTES) }];
  for (let retry = 0; retry < 2; retry += 1) {
    assert.throws(() => space.session.appendBusiness(oversized), (error: unknown) => error instanceof ServiceError && error.code === 'record-too-large');
    assert.equal(space.session.journal.seq, seq);
    assert.deepEqual(readFileSync(space.session.journal.path), before);
    assert.equal(space.session.journal.records.has('oversized'), false);
    assert.equal(attempts(space.session)[0].value.status, 'pending');
    assert.equal(space.session.attemptObservation(original.ref, original.value.number), handle);
  }
  // The real provider emits another report while the original wait is still
  // active, after two rejected appends and before its permitted stop retry.
  protocol.release.resolve();
  await bounded(protocol.late.promise);
  assert.deepEqual(handle.snapshot().usage, { input: 100, cacheRead: 60, output: 9 });
  assert.deepEqual([...handle.snapshot().finalFields], ['input', 'cacheRead', 'output']);
  await bounded(space.session.cancel());
  assert.partialDeepStrictEqual(attempts(space.session)[0].value, { status: 'failed', usage: { input: 100, cacheRead: 60, output: 9 }, finalFields: ['input', 'cacheRead', 'output'] });
  const rows = readFileSync(space.session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as { changes: { id: string; value: { status?: string } }[] });
  assert.equal(rows.filter(row => row.changes.some(change => change.id === original.id && change.value.status === 'failed')).length, 1);
  assert.notEqual(space.session.attemptObservation(original.ref, original.value.number), handle);
  const bytes = readFileSync(space.session.journal.path);
  protocol.finishLate.resolve();
  await bounded(protocol.done.promise);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.deepEqual(readFileSync(space.session.journal.path), bytes);
});
