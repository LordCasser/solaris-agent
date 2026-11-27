import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { dispatchAttempt } from '../src/core/execution/dispatch.js';
import type { AttemptDispatch, FailurePolicy } from '../src/core/execution/dispatch.js';
import type { AttemptRecord } from '../src/core/model/attempt.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { buildScheduleProjection } from '../src/core/model/scheduleProjection.js';
import { ServiceError } from '../src/errors/serviceError.js';
import { createAgentServer, defineInteractiveChannel, defineTool, ModelError } from '../src/index.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { parseAttemptKey, requestAttempts } from '../src/records/attempt.js';
import { isJsonObject } from '../src/util/json.js';
import { useClock } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const TIMEOUT = { timeout: 10_000 };
const FORCE_BODY = 'the protected force result';
const TAIL_BODY = 'the late tail result';
const OBJECT = { type: 'object', additionalProperties: false };
const DONE = { type: 'result', text: 'final answer', stop: 'stop' } as const;
const TOOL_BATCH = { type: 'result', text: '', stop: 'tools', toolCalls: [
  { id: 'F', name: 'force_tool', arguments: '{"force_serial":true}' },
  { id: 'C', name: 'tail_tool', arguments: '{}' },
] } satisfies ModelEvent;

type RetryScript = (request: ModelRequest, send: number, facts: { tailFinished: Promise<void>; starts: readonly string[] }) => AsyncIterable<ModelEvent>;

function openTurn(t: TestContext, script: RetryScript, options: { p2?: boolean; timeoutMs?: number } = {}) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-transport-retry-'));
  const starts: string[] = [];
  const payloads: string[] = [];
  const tailFinished = Promise.withResolvers<void>();
  const revokedReads: unknown[] = [];
  let allowForceRead = true;
  const tools = [
    defineTool({ name: 'force_tool', description: 'Produce the force result.', parameters: OBJECT, execute: () => {
      starts.push('F');
      return FORCE_BODY;
    } }),
    defineTool({ name: 'tail_tool', description: 'Produce a late result.', parameters: OBJECT, execute: () => {
      starts.push('C');
      return TAIL_BODY;
    }, toModel: () => { tailFinished.resolve(); return TAIL_BODY; } }),
  ];
  const protocol: ProviderProtocol = {
    stream(request) {
      const send = payloads.push(JSON.stringify(request.payload));
      return script(request, send, { tailFinished: tailFinished.promise, starts });
    },
  };
  const server = createAgentServer({
    dataDir, providers: [PROVIDER], registeredTools: tools, protocol,
    channels: [defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tool results.',
      tools: tools.map(tool => tool.name),
      limits: { maxConcurrentTools: 1, ...(options.timeoutMs === undefined ? {} : { timeoutMs: options.timeoutMs }) },
      ...(options.p2 === false ? { background: {} } : { toolScheduling: {} }),
    })],
    authorize: access => {
      if (access.action === 'read' && access.tool?.name === 'force_tool' && !allowForceRead) {
        revokedReads.push(access.tool.arguments);
        return false;
      }
      return true;
    },
    resolveCredential: () => 'secret',
  }) as AgentServer;
  t.after(async () => {
    try { await server.close(); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  return { session, starts, payloads, revokedReads, revokeForceRead: () => { allowForceRead = false; } };
}

function forceRequest(session: Session): [string, FrozenRequest] {
  const row = [...session.journal.records].find(([id, value]) => id.startsWith('request:')
    && (value as FrozenRequest).scheduling?.barrier !== undefined);
  assert.ok(row, 'a durable answer contains the force barrier');
  return [row[0].slice('request:'.length), row[1] as FrozenRequest];
}

function assertRelease(session: Session, ref: string, request: FrozenRequest, attempt: number): void {
  const callRef = request.scheduling?.barrier;
  assert.ok(callRef);
  const key = `schedule-release:${callRef}`;
  const releases = [...session.journal.records].filter(([id]) => id.startsWith('schedule-release:'));
  assert.deepEqual(releases, [[key, { callRef, requestRef: ref, turnId: request.owner.turnId, attempt }]]);
  assert.equal(session.journal.versions(key).length, 1);
}

for (const firstConfirmed of [false, true]) {
  const step = firstConfirmed ? 'after confirmation' : 'before any transport evidence';
  test(`a failure ${step} retries the exact frozen answer and enters the tail once`, TIMEOUT, async t => {
    let oldConfirmation: (() => void) | undefined;
    const turn = openTurn(t, async function* (request, send, { tailFinished, starts }) {
      switch (send) {
        case 1:
          yield TOOL_BATCH;
          break;
        case 2:
          assert.deepEqual(starts, ['F']);
          oldConfirmation = request.onTransportConfirmed;
          assert.ok(oldConfirmation);
          if (firstConfirmed) {
            // This custom protocol does not use the header hook. Usage itself is response evidence.
            yield { type: 'usage', usage: { input: 11 }, finalFields: ['input'] };
            await tailFinished;
          }
          const prompt = request.payload.messages.find(message => message.role === 'user' && message.content === 'Use the two tools.');
          assert.ok(prompt);
          prompt.content = 'custom adapter modified its own copy';
          throw new ModelError('transport', true);
        case 3:
          oldConfirmation?.();
          assert.deepEqual(starts, firstConfirmed ? ['F', 'C'] : ['F']);
          assert.ok(request.onTransportConfirmed);
          request.onTransportConfirmed();
          await tailFinished;
          yield { type: 'usage', usage: { output: 5 }, finalFields: ['output'] };
          yield { ...DONE, text: 'candidate without the late result' };
          break;
        case 4:
          yield DONE;
          break;
        default:
          assert.fail(`unexpected provider send ${send}`);
      }
    }, { timeoutMs: 5_000 });
    const input = await turn.session.submit('input', 'Use the two tools.');
    assert.deepEqual(await input.wait(), { status: 'completed', output: DONE.text });
    assert.deepEqual(turn.starts, ['F', 'C']);
    assert.equal(turn.payloads.length, 4);
    assert.equal(turn.payloads[1], turn.payloads[2], 'the provider payload is byte-identical on retry');
    assert.match(turn.payloads[2], new RegExp(FORCE_BODY));
    assert.doesNotMatch(turn.payloads[2], new RegExp(TAIL_BODY));
    assert.match(turn.payloads[3], new RegExp(TAIL_BODY));

    const [ref, frozen] = forceRequest(turn.session);
    assertRelease(turn.session, ref, frozen, firstConfirmed ? 1 : 2);
    const versions = turn.session.journal.versions(`request:${ref}`);
    assert.equal(versions.length, 2, 'freeze and adoption use one request record');
    const { result, ...adoptedRequest } = versions[1].value as FrozenRequest & { result?: unknown };
    assert.ok(result);
    assert.deepEqual(adoptedRequest, versions[0].value);
    const attempts = requestAttempts(turn.session.journal.records, ref);
    assert.deepEqual(attempts.map(({ number, value }) => [number, value.status]), [[1, 'failed'], [2, 'succeeded']]);
    assert.deepEqual(attempts[0].value.error, { code: 'transport' });
    assert.deepEqual(attempts[0].value.usage, firstConfirmed ? { input: 11 } : undefined);
    assert.deepEqual(attempts[0].value.finalFields, firstConfirmed ? ['input'] : undefined);
    assert.deepEqual(attempts[1].value.usage, { output: 5 });
    assert.equal(attempts[1].value.error, undefined);
    const journal = turn.session.journal;
    assert.deepEqual(journal.versions(attempts[1].id).map(({ value }) => (value as AttemptRecord).status), ['pending', 'succeeded']);
    const tail = [...journal.records].find(([id, value]) => id.startsWith('call:') && isJsonObject(value) && value.name === 'tail_tool');
    assert.ok(tail);
    const tailTerminal = journal.versions(tail[0]).find(({ value }) => isJsonObject(value) && value.status === 'succeeded');
    const firstFailure = journal.versions(attempts[0].id).at(-1);
    assert.ok(tailTerminal && firstFailure);
    assert.equal(tailTerminal.commitSeq < firstFailure.commitSeq, firstConfirmed);
    assert.equal(turn.session.usage({ requestId: 'input' }).totals.attempts, 4);
    if (firstConfirmed) assert.equal(turn.session.usage({ requestId: 'input' }).totals.tokens.input.observed, 11);
    const receipts = turn.session.messages().messages.filter(message => message.role === 'tool');
    assert.equal(receipts.length, 2, 'F and C each retain one original tool receipt');
  });
}

test('revoking the original force producer read between attempts prevents the second send', TIMEOUT, async t => {
  const turn = openTurn(t, async function* (_request, send) {
    if (send === 1) yield TOOL_BATCH;
    else if (send === 2) {
      turn.revokeForceRead();
      throw new ModelError('transport', true);
    } else assert.fail(`unexpected provider send ${send}`);
  }, { timeoutMs: 5_000 });
  const input = await turn.session.submit('input', 'Use the two tools.');
  assert.deepEqual(await input.wait(), { status: 'failed', code: 'forbidden' });
  assert.equal(turn.payloads.length, 2);
  assert.match(turn.payloads[1], new RegExp(FORCE_BODY));
  assert.deepEqual(turn.starts, ['F']);
  assert.ok(turn.revokedReads.some(args => JSON.stringify(args) === '{}'));
  const [ref] = forceRequest(turn.session);
  const attempts = requestAttempts(turn.session.journal.records, ref);
  assert.equal(attempts.length, 1);
  assert.deepEqual(attempts[0].value.error, { code: 'transport' });
  assert.equal([...turn.session.journal.records.keys()].some(key => key.startsWith('schedule-release:')), false);
});

test('revoking the force producer at pending registration prevents provider entry and tail release', TIMEOUT, async t => {
  const turn = openTurn(t, async function* (_request, send) {
    yield send === 1 ? TOOL_BATCH : DONE;
  }, { timeoutMs: 5_000 });
  const { journal } = turn.session;
  const append = journal.append.bind(journal);
  let revokedFor: string | undefined;
  t.mock.method(journal, 'append', (changes: Parameters<typeof append>[0]) => {
    const seq = append(changes);
    for (const { id, value } of changes) {
      const identity = parseAttemptKey(id);
      if (identity === null || !isJsonObject(value) || value.status !== 'pending') continue;
      const frozen = journal.records.get(`request:${identity.requestRef}`) as FrozenRequest | undefined;
      if (frozen?.scheduling?.barrier === undefined) continue;
      revokedFor = identity.requestRef;
      turn.revokeForceRead();
    }
    return seq;
  });

  const input = await turn.session.submit('input', 'Use the two tools.');
  const outcome = await input.wait();
  assert.ok(revokedFor, 'revocation ran after committing the pending force answer');
  assert.equal(turn.payloads.length, 1, 'only the initial answer entered the provider');
  assert.deepEqual(turn.starts, ['F']);
  assert.equal([...journal.records.keys()].some(key => key.startsWith('schedule-release:')), false);
  assert.deepEqual(outcome, { status: 'failed', code: 'forbidden' });
  assert.ok(turn.revokedReads.some(args => JSON.stringify(args) === '{}'), 'rechecked the original prepared arguments');
  const attempts = requestAttempts(journal.records, revokedFor);
  assert.deepEqual(attempts.map(({ number, value }) => [number, value.status, value.error]), [[1, 'failed', { code: 'forbidden' }]]);
});

test('an expired confirmation window blocks retry before its timer callback is delivered', TIMEOUT, async t => {
  let time = Date.parse('2026-07-01T00:00:00.000Z');
  const prior = useClock({ now: () => new Date(time).toISOString(), callLater: () => ({ cancel() {} }) });
  try {
    const turn = openTurn(t, async function* (_request, send) {
      if (send === 1) yield TOOL_BATCH;
      else if (send === 2) {
        time += 60_000;
        throw new ModelError('transport', true);
      } else assert.fail(`unexpected provider send ${send}`);
    });
    const input = await turn.session.submit('input', 'Use the two tools.');
    assert.deepEqual(await input.wait(), { status: 'failed', code: 'deadline' });
    assert.equal(turn.payloads.length, 2);
    assert.deepEqual(turn.starts, ['F']);
    const [ref] = forceRequest(turn.session);
    const attempts = requestAttempts(turn.session.journal.records, ref);
    assert.equal(attempts.length, 1);
    assert.equal(attempts[0].number, 1);
    assert.deepEqual(attempts[0].value.error, { code: 'transport' });
  } finally {
    useClock(prior);
  }
});

test('a P1-only answer receives no automatic transport retry', TIMEOUT, async t => {
  const turn = openTurn(t, async function* () {
    throw new ModelError('transport', true);
  }, { p2: false });
  const input = await turn.session.submit('input', 'Answer.');
  assert.deepEqual(await input.wait(), { status: 'failed', code: 'transport', retryable: true });
  assert.equal(turn.payloads.length, 1);
});

function dispatchFixture(stream: ProviderProtocol['stream'], options: Partial<AttemptDispatch> = {}) {
  const request: FrozenRequest = {
    model: 'prov/text', wireModel: 'text', maxOutputTokens: 256,
    origin: 'interactive-turn', purpose: 'answer', owner: { submissionId: 'input', turnId: 'turn', conversationKey: 'conversation' },
    messages: [{ role: 'user', content: 'initial question' }], frozenAt: '2026-07-01T00:00:00.000Z',
    scheduling: buildScheduleProjection(1, [{
      callRef: 'force', callId: 'F', batchRef: 'batch', name: 'force_tool', state: 'awaiting-send', content: FORCE_BODY,
    }], new Set(), 'force'),
  };
  const attempts: AttemptRecord[] = [];
  const failures: string[] = [];
  const source: AttemptDispatch = {
    request, requestRef: 'r1', protocol: { stream }, provider: PROVIDER, contextTokens: 8192, deadlineAt: undefined,
    signal: new AbortController().signal, secret: () => 'secret', authorizeSources: () => {},
    record: attempt => { attempts.push(attempt); return true; },
    ...options,
  };
  const policy: FailurePolicy = {
    recordsUnsent: false, keepsCause: true, deadlineFirst: true, settlesUnknown: false,
    fail: code => { failures.push(code); }, cancel: () => {},
  };
  return { source, attempts, failures, run: () => dispatchAttempt(source, policy) };
}

test('the retry and overflow replacement keep independent one-use limits', async () => {
  for (const codes of [['transport', 'context-overflow', 'transport'], ['context-overflow', 'transport', 'context-overflow']]) {
    const payloads: string[] = [];
    let replacements = 0;
    const facts = dispatchFixture(async function* (request) {
      const code = codes[payloads.push(JSON.stringify(request.payload)) - 1];
      assert.ok(code, 'dispatch must finish by the third send');
      throw new ModelError(code, true);
    }, { recoverOverflow: () => {
      replacements++;
      return { requestRef: 'replacement', record: {
        ...facts.source.request, messages: [{ role: 'user', content: 'compacted question' }], compactionAttempted: true,
      } };
    } });
    assert.equal(await facts.run(), null);
    assert.equal(replacements, 1);
    assert.equal(payloads.length, 3);
    const retriedFirst = codes[0] === 'transport';
    assert.equal(payloads[retriedFirst ? 0 : 1], payloads[retriedFirst ? 1 : 2]);
    assert.notEqual(payloads[0], payloads[2]);
    assert.deepEqual(facts.attempts.filter(attempt => attempt.status === 'failed').map(attempt => [attempt.number, attempt.error.code]),
      codes.map((code, index) => [index === (retriedFirst ? 1 : 2) ? 2 : 1, code]));
    assert.deepEqual(facts.failures, [retriedFirst ? 'transport' : 'context-budget']);
  }
});

test('a retry traverses the same spend and execute reauthorization gates', async () => {
  for (const deniedBy of ['charge', 'reauthorize'] as const) {
    let charges = 0;
    let rechecks = 0;
    let sends = 0;
    const facts = dispatchFixture(async function* () {
      sends++;
      throw new ModelError('transport', true);
    }, {
      charge: () => { if (++charges === 2 && deniedBy === 'charge') throw new ServiceError('model-limit'); },
      reauthorize: () => { if (++rechecks === 2 && deniedBy === 'reauthorize') throw new ServiceError('forbidden'); },
    });
    if (deniedBy === 'charge') await assert.rejects(facts.run(), { code: 'model-limit' });
    else assert.equal(await facts.run(), null);
    assert.equal(sends, 1);
    assert.equal(charges, 2);
    assert.equal(rechecks, deniedBy === 'charge' ? 1 : 2);
    assert.deepEqual(facts.attempts.map(({ status, number }) => [status, number]), deniedBy === 'charge'
      ? [['pending', 1], ['failed', 1]] : [['pending', 1], ['failed', 1], ['pending', 2], ['failed', 2]]);
    const first = facts.attempts[1];
    assert.equal(first.status, 'failed');
    assert.deepEqual(first.error, { code: 'transport' });
    if (deniedBy === 'reauthorize') assert.deepEqual(facts.failures, ['forbidden']);
  }
});

test('confirmation expiry during send preparation blocks provider entry', async () => {
  for (const sendBeforeExpiry of [0, 1]) {
    let sends = 0;
    let deadlineReached = false;
    const scheduling = new AbortController();
    const facts = dispatchFixture(async function* () {
      sends++;
      throw new ModelError('transport', true);
    }, {
      schedulingSignal: scheduling.signal,
      reauthorize: () => { deadlineReached = sends === sendBeforeExpiry; },
      checkSchedulingWindow: () => {
        if (!deadlineReached) return;
        scheduling.abort(new ServiceError('deadline'));
        scheduling.signal.throwIfAborted();
      },
    });
    assert.equal(await facts.run(), null);
    assert.equal(sends, sendBeforeExpiry);
    assert.deepEqual(facts.failures, ['deadline']);
    assert.deepEqual(facts.attempts.filter(attempt => attempt.status === 'failed').map(attempt => [attempt.number, attempt.error.code]),
      sendBeforeExpiry === 0 ? [[1, 'deadline']] : [[1, 'transport'], [2, 'deadline']]);
  }
});

test('a stop, interrupt or refused write at the failed attempt commit prevents a resend', async () => {
  for (const decision of ['stop', 'interrupt', 'refused'] as const) {
    const owner = new AbortController();
    const records: AttemptRecord[] = [];
    let interrupted = false;
    let sends = 0;
    const facts = dispatchFixture(async function* () {
      sends++;
      throw new ModelError('transport', true);
    }, {
      signal: owner.signal,
      interrupted: (_ref, number) => number === 1 && interrupted,
      record: attempt => {
        if (attempt.status === 'failed') {
          if (decision === 'refused') return false;
          if (decision === 'stop') owner.abort();
          else interrupted = true;
        }
        records.push(attempt);
        return true;
      },
    });
    assert.equal(await facts.run(), null);
    assert.equal(sends, 1);
    assert.ok(records.every(attempt => attempt.number === 1));
    assert.deepEqual(facts.failures, []);
  }
});

test('noneligible transport errors keep their original failure path', async () => {
  for (const source of ['outbound', 'confirmation', 'qualify', 'nonretryable', 'other-code', 'resumed', 'without-barrier'] as const) {
    let sends = 0;
    let outbound = 0;
    const transport = new ModelError('transport', true);
    const facts = dispatchFixture(async function* () {
      sends++;
      if (source === 'qualify' || source === 'confirmation') yield DONE;
      else if (source === 'nonretryable') throw new ModelError('transport');
      else if (source === 'other-code') throw new ModelError('rate-limit', true);
      else throw transport;
    }, {
      ...(source === 'outbound' ? { outbound: request => { if (++outbound === 2) throw transport; return request; } } : {}),
      ...(source === 'confirmation' ? { onTransportConfirmed: () => { throw transport; } } : {}),
      ...(source === 'qualify' ? { qualifyResult: () => { throw transport; } } : {}),
      ...(source === 'resumed' ? { attemptNumber: 2 } : {}),
    });
    if (source === 'without-barrier') facts.source.request.scheduling = buildScheduleProjection(1, [], new Set());
    assert.equal(await facts.run(), null, source);
    assert.equal(sends, source === 'outbound' ? 0 : 1, source);
    assert.deepEqual(facts.failures, [source === 'other-code' ? 'rate-limit' : 'transport'], source);
  }
});
