/** Frozen main-turn submitter: snapshot identity, dispatch clones, and provider omission. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import type { ToolContext } from '../src/definitions/tool.js';
import type { Submitter } from '../src/session/input.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { runAttempt } from '../src/core/model/attempt.js';
import { buildRequest, providerRequest } from '../src/core/model/request.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { attachSubmitterInput, confirmedSubmitter, frozenSubmitter } from '../src/core/execution/interactive/submitter.js';
import { runToolBatch } from '../src/core/tool/batch.js';
import type { ToolAction, ToolChain } from '../src/core/tool/batch.js';
import { recheckMcpDispatch } from '../src/core/tool/mcp.js';
import { useClock } from '../src/util/time.js';
import type { Access } from '../src/session/session.js';
import type { Session } from '../src/session/session.js';
import { PROVIDER } from './fakes.js';

const submitter = { namespace: 'group', id: 'A' };
const input = (requestId: string, status: string, turnId: string, body?: Submitter): Record<string, unknown> => ({
  requestId, content: requestId, status, turnId, acceptedAt: 't', ...(body === undefined ? {} : { submitter: body }),
});

test('a trusted main input is the only submitter, and the default path does not require a second delivery', () => {
  const alone = new Map<string, unknown>([['input:a', input('a', 'included', 'turn', submitter)]]);
  assert.deepEqual(frozenSubmitter(alone, 'turn', 'a'), submitter);
  const record: { submitterInputId?: string } = {};
  attachSubmitterInput(record, alone, 'turn', 'a');
  assert.equal(record.submitterInputId, 'a');
  assert.equal(confirmedSubmitter(alone, 'turn', 'a', 'a')?.id, 'A');
  assert.equal(confirmedSubmitter(alone, 'turn', 'a', 'other'), undefined);

  const quiet = new Map<string, unknown>([
    ['input:a', input('a', 'included', 'turn')],
    ['input:b', input('b', 'included', 'turn', { namespace: 'group', id: 'B' })],
  ]);
  assert.equal(frozenSubmitter(quiet, 'turn', 'a'), undefined);
  const untouched: { submitterInputId?: string } = {};
  attachSubmitterInput(untouched, quiet, 'turn', 'a');
  assert.equal(Object.hasOwn(untouched, 'submitterInputId'), false);

  const mixed = new Map<string, unknown>([
    ['input:a', input('a', 'included', 'turn', submitter)],
    ['input:b', input('b', 'included', 'turn')],
    ['input:c', input('c', 'queued', 'turn', { namespace: 'group', id: 'C' })],
    ['input:d', input('d', 'included', 'other', { namespace: 'group', id: 'D' })],
    ['message:0', { role: 'user', requestId: 'inner', turnId: 'turn' }],
  ]);
  assert.equal(frozenSubmitter(mixed, 'turn', 'a'), undefined);
  mixed.delete('input:b');
  assert.deepEqual(frozenSubmitter(mixed, 'turn', 'a'), submitter);

  for (const body of [undefined, { namespace: '', id: 'A' }, { namespace: 'group', id: 'A', extra: true }, 'A']) {
    const records = new Map<string, unknown>([['input:a', { ...input('a', 'included', 'turn'), submitter: body }]]);
    assert.equal(frozenSubmitter(records, 'turn', 'a'), undefined);
  }
  assert.equal(frozenSubmitter(alone, 'turn', 'missing'), undefined);
  assert.equal(frozenSubmitter(new Map([['input:a', input('a', 'queued', 'turn', submitter)]]), 'turn', 'a'), undefined);
});

test('provider outbound omits the internal input id and leaves the frozen record', async () => {
  const built = buildRequest({ model: 'prov/text', sampling: {} }, { provider: PROVIDER, entry: PROVIDER.models[0] }, [{ role: 'user', content: 'go' }], {
    origin: 'interactive-turn', purpose: 'answer', owner: { submissionId: 'a', turnId: 'turn', conversationKey: 'conversation' },
  });
  const fingerprint = built.record.modelBindingHash;
  assert.ok(fingerprint);
  assert.equal(Object.hasOwn(providerRequest(built.record), 'modelBindingHash'), false);
  built.record.submitterInputId = 'a';
  const visible = providerRequest(built.record);
  assert.equal(Object.hasOwn(visible, 'submitterInputId'), false);
  assert.equal(built.record.submitterInputId, 'a');
  let seen: FrozenRequest | undefined;
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest) {
    assert.equal(Object.hasOwn(request.payload, 'submitterInputId'), false);
    yield { type: 'result', text: 'ok', stop: 'stop' } satisfies ModelEvent;
  } };
  await runAttempt(protocol, PROVIDER, built.record, 'secret', {
    signal: new AbortController().signal,
    outbound: request => { seen = request; return request; },
  });
  assert.ok(seen);
  assert.equal(Object.hasOwn(seen, 'submitterInputId'), false);
  assert.equal(Object.hasOwn(seen, 'modelBindingHash'), false);
  assert.equal(built.record.modelBindingHash, fingerprint);
  assert.equal(seen.messages, built.record.messages);
});

function callRecords(records: ReadonlyMap<string, unknown>): { status: string; error?: { code?: string } }[] {
  return [...records.values()].flatMap(value => {
    if (typeof value !== 'object' || value === null || !('callRef' in value) || !('status' in value)) return [];
    const status = (value as { status: unknown }).status;
    const error = (value as { error?: unknown }).error;
    if (typeof status !== 'string') return [];
    const code = typeof error === 'object' && error !== null && 'code' in error && typeof (error as { code: unknown }).code === 'string'
      ? { code: (error as { code: string }).code }
      : undefined;
    return [{ status, ...(code === undefined ? {} : { error: code }) }];
  });
}

function chain(t: TestContext, execute: (args: unknown, context: ToolContext) => unknown, authorize: (action: ToolAction) => boolean | null): ToolChain {
  const artifactsDir = mkdtempSync(join(tmpdir(), 'solaris-submitter-'));
  t.after(() => rmSync(artifactsDir, { recursive: true, force: true }));
  const records = new Map<string, unknown>();
  const messages: unknown[] = [];
  const definition = defineTool({
    name: 'work', description: 'Work.', parameters: { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] }, execute,
  });
  return {
    trackTool: () => () => {},
    definitions: new Map([['work', definition]]),
    registry: new Map([['work', definition]]),
    artifactsDir,
    records,
    turnId: 'turn',
    requestId: 'a',
    messages: () => messages as never,
    artifactMessages: () => messages as never,
    authorize,
    commit: changes => { for (const change of changes) records.set(change.id, change.value); },
    settle: () => {},
  };
}

test('ordinary execute receives an independent submitter snapshot and the default call omits it', async t => {
  const prepared = { q: 'a' };
  let ran: { args: unknown; context: ToolContext } | undefined;
  const actions: ToolAction[] = [];
  const bound = chain(t, (args, context) => { ran = { args, context }; return { ok: true }; }, action => { actions.push(action); return true; });
  await runToolBatch(bound, new AbortController().signal, [{ id: 'c', name: 'work', arguments: JSON.stringify(prepared) }], 0, undefined, undefined, {
    submitter: { namespace: 'group', id: 'A' }, sessionId: 'sess',
  });
  assert.ok(ran);
  assert.deepEqual(ran.args, prepared);
  assert.deepEqual(ran.context.submitter, submitter);
  assert.equal(ran.context.sessionId, 'sess');
  assert.ok(actions.length >= 1);
  for (const action of actions) {
    assert.equal(action.action, 'execute');
    assert.deepEqual(action.submitter, submitter);
    assert.equal(action.sessionId, 'sess');
    assert.notEqual(action.submitter, ran.context.submitter);
    assert.notEqual(action.tool.arguments, ran.args);
    (action.submitter as { id: string }).id = 'mutated';
    (action.tool.arguments as { q: string }).q = 'changed';
  }
  assert.equal(ran.context.submitter?.id, 'A');
  assert.equal((ran.args as { q: string }).q, 'a');

  let plain: ToolContext | undefined;
  const absent: ToolAction[] = [];
  const open = chain(t, (_args, context) => { plain = context; return { ok: true }; }, action => { absent.push(action); return true; });
  await runToolBatch(open, new AbortController().signal, [{ id: 'c', name: 'work', arguments: '{"q":"a"}' }], 0);
  assert.ok(plain);
  assert.equal(Object.hasOwn(plain, 'submitter'), false);
  assert.equal(Object.hasOwn(plain, 'sessionId'), false);
  assert.equal(absent.every(action => !Object.hasOwn(action, 'submitter') && !Object.hasOwn(action, 'sessionId')), true);
  assert.equal(Object.getOwnPropertySymbols(plain).includes(recheckMcpDispatch), false);
});

test('the dispatch recheck blocks the send after a synchronous sign without authorizing again', async t => {
  const prepared = { q: 'a' };
  const attribution = { submitter: { namespace: 'group', id: 'A' }, sessionId: 'sess' };
  type Gate = () => boolean;
  async function run(options: {
    signal?: AbortSignal;
    deadlineAt?: string;
    dispatchOpen?: () => boolean;
    beforeGate?: () => void;
    duringQualify?: () => void;
  }): Promise<{ sent: boolean; auths: number; gateQualify: number }> {
    let sent = false;
    let auths = 0;
    let gateQualify = 0;
    let arm = false;
    let args: unknown;
    const host = chain(t, (value, context) => {
      args = value;
      const before = auths;
      const gate = (context as ToolContext & Record<symbol, Gate>)[recheckMcpDispatch];
      assert.equal(typeof gate, 'function');
      assert.equal(Object.keys(context).includes('recheckMcpDispatch'), false);
      assert.equal(Object.getOwnPropertyDescriptor(context, recheckMcpDispatch)?.enumerable, false);
      options.beforeGate?.();
      arm = true;
      try {
        if (gate() === true) sent = true;
      } finally {
        arm = false;
      }
      assert.equal(auths, before);
      assert.equal(args, value);
      return { ok: true };
    }, action => {
      auths += 1;
      assert.equal(action.action, 'execute');
      assert.notEqual(action.tool.arguments, args);
      return true;
    });
    if (options.deadlineAt !== undefined) (host as { deadlineAt?: string }).deadlineAt = options.deadlineAt;
    if (options.dispatchOpen !== undefined) host.dispatchOpen = options.dispatchOpen;
    host.qualify = () => {
      if (!arm) return;
      gateQualify += 1;
      options.duringQualify?.();
    };
    await runToolBatch(host, options.signal ?? new AbortController().signal, [{ id: 'c', name: 'work', arguments: JSON.stringify(prepared) }], 0, undefined, undefined, attribution);
    assert.deepEqual(args, prepared);
    return { sent, auths, gateQualify };
  }

  const open = await run({});
  assert.equal(open.sent, true);
  assert.equal(open.auths, 1);

  const stopped = new AbortController();
  const closedSignal = await run({ signal: stopped.signal, beforeGate: () => { stopped.abort(); } });
  assert.equal(closedSignal.sent, false);
  assert.equal(closedSignal.auths, 1);

  let dispatchOpen = true;
  const closedDispatch = await run({
    dispatchOpen: () => dispatchOpen,
    beforeGate: () => { dispatchOpen = false; },
  });
  assert.equal(closedDispatch.sent, false);

  const deadlineAt = '2099-01-01T00:00:00.000Z';
  let nowMs = Date.parse('2098-01-01T00:00:00.000Z');
  const previous = useClock({
    now: () => new Date(nowMs).toISOString(),
    callLater: (milliseconds, callback) => {
      const handle = setTimeout(callback, Math.max(0, milliseconds));
      return { cancel: () => clearTimeout(handle) };
    },
  });
  const calls = [
    { id: 'c', name: 'work', arguments: JSON.stringify(prepared) },
    { id: 'd', name: 'work', arguments: JSON.stringify(prepared) },
  ];
  let pastSent = 0;
  let pastRuns = 0;
  const pastSettled: { status: string; code?: string }[] = [];
  const pastHost = chain(t, (value, context) => {
    pastRuns += 1;
    const gate = (context as ToolContext & Record<symbol, Gate>)[recheckMcpDispatch];
    nowMs = Date.parse(deadlineAt);
    // The real signer returns, then the adapter asks the boolean gate.
    if (gate() === true) pastSent += 1;
    else throw new ServiceError('submitter-attestation-failed');
    return value;
  }, () => true);
  (pastHost as { deadlineAt?: string }).deadlineAt = deadlineAt;
  pastHost.settle = outcome => { pastSettled.push(outcome); };
  let pastDone = false;
  const stopAfterClock = new AbortController();
  let stoppedRuns = 0;
  const stopSettled: { status: string; code?: string }[] = [];
  try {
    pastDone = (await runToolBatch(pastHost, new AbortController().signal, calls, 0, undefined, undefined, attribution)).done;
    const stopHost = chain(t, (_value, context) => {
      stoppedRuns += 1;
      nowMs = Date.parse(deadlineAt);
      stopAfterClock.abort();
      const gate = (context as ToolContext & Record<symbol, Gate>)[recheckMcpDispatch];
      if (gate() === true) throw new Error('stop must win after the original deadline');
      throw new ServiceError('submitter-attestation-failed');
    }, () => true);
    (stopHost as { deadlineAt?: string }).deadlineAt = deadlineAt;
    stopHost.settle = outcome => { stopSettled.push(outcome); };
    await runToolBatch(stopHost, stopAfterClock.signal, calls, 0, undefined, undefined, attribution);
    assert.equal(stoppedRuns, 1);
    assert.deepEqual(stopSettled, []);
    const stoppedCalls = callRecords(stopHost.records);
    assert.equal(stoppedCalls.some(value => value.error?.code === 'deadline'), false);
    assert.equal(stoppedCalls.filter(value => value.status === 'not-executed').length, 1);
  } finally {
    useClock(previous);
  }
  assert.equal(pastDone, true);
  assert.equal(pastRuns, 1);
  assert.equal(pastSent, 0);
  assert.deepEqual(pastSettled, [{ status: 'failed', code: 'deadline' }]);
  const pastCalls = callRecords(pastHost.records);
  assert.equal(pastCalls.length, 2);
  assert.equal(pastCalls.filter(value => value.status === 'failed' && value.error?.code === 'deadline').length, 1);
  assert.equal(pastCalls.filter(value => value.status === 'not-executed').length, 1);
  assert.equal([...pastHost.records.values()].filter(value => typeof value === 'object' && value !== null && (value as { role?: unknown }).role === 'tool').length, 2);
  assert.equal(pastCalls.some(value => value.error?.code === 'submitter-attestation-failed'), false);

  let hostRuns = 0;
  const hostSettled: { status: string; code?: string }[] = [];
  const hostThrown = chain(t, () => {
    hostRuns += 1;
    if (hostRuns === 1) throw new ServiceError('deadline');
    return { ok: true };
  }, () => true);
  hostThrown.settle = outcome => { hostSettled.push(outcome); };
  const hostOutcome = await runToolBatch(hostThrown, new AbortController().signal, calls, 0, undefined, undefined, attribution);
  assert.equal(hostOutcome.done, false);
  assert.equal(hostRuns, 2);
  assert.deepEqual(hostSettled, []);
  const hostCalls = callRecords(hostThrown.records);
  assert.equal(hostCalls.filter(value => value.status === 'failed' && value.error?.code === 'deadline').length, 1);
  assert.equal(hostCalls.filter(value => value.status === 'succeeded').length, 1);

  const unqualified = await run({ duringQualify: () => { throw new Error('closed'); } });
  assert.equal(unqualified.sent, false);

  let stillOpen = true;
  const reentered = await run({
    dispatchOpen: () => stillOpen,
    duringQualify: () => { stillOpen = false; },
  });
  assert.equal(reentered.sent, false);
  assert.equal(reentered.gateQualify, 1);
});

test('an in-flight steer keeps the frozen submitter and a claimed second delivery has none', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-submitter-session-'));
  const seen: { submitter?: Submitter; sessionId?: string; args: unknown }[] = [];
  const auths: Access[] = [];
  let session: Session | undefined;
  const calls: ModelRequest[] = [];
  let n = 0;
  const protocol: ProviderProtocol = { async *stream(request) {
    calls.push(request);
    n += 1;
    if (n < 3) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: `c${n}`, name: 'work', arguments: JSON.stringify({ q: String(n) }) }] } satisfies ModelEvent;
    } else {
      yield { type: 'result', text: 'done', stop: 'stop' } satisfies ModelEvent;
    }
  } };
  const tool = defineTool({
    name: 'work', description: 'Work.', parameters: { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] },
    execute: async (args, context) => {
      seen.push({
        submitter: context.submitter === undefined ? undefined : { namespace: context.submitter.namespace, id: context.submitter.id },
        sessionId: context.sessionId,
        args,
      });
      if (seen.length === 1) await session!.submit('b', 'later', { mode: 'steer' });
      return { ok: true };
    },
  });
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['work'],
    limits: { maxToolCalls: 8, maxQueuedInputs: 8 },
  });
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [tool], protocol,
    authorize: (access: Access) => {
      if (access.action === 'execute' && access.tool?.name === 'work') {
        auths.push(access);
        if (access.submitter !== undefined) (access.submitter as { id: string }).id = 'mutated';
        if (access.tool.arguments !== null && typeof access.tool.arguments === 'object') (access.tool.arguments as { q: string }).q = 'changed';
      }
      return true;
    },
    resolveCredential: () => 'secret',
  });
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: { namespace: 'test', id: 'alice' } }) as Session;
  assert.equal((await (await session.submit('a', 'go', { submitter })).wait()).status, 'completed');
  assert.equal(seen.length, 2);
  assert.deepEqual(seen[0].submitter, submitter);
  assert.equal(seen[0].sessionId, session.sessionId);
  assert.deepEqual(seen[0].args, { q: '1' });
  assert.equal(seen[1].submitter, undefined);
  assert.equal(seen[1].sessionId, undefined);
  // No submitter keeps the original shared arguments object, so the callback can still change it.
  assert.deepEqual(seen[1].args, { q: 'changed' });
  const toolAuths = auths.filter(access => access.tool?.name === 'work');
  assert.ok(toolAuths.some(access => access.submitter?.id === 'mutated'));
  assert.ok(toolAuths.some(access => access.submitter === undefined));
  assert.equal(toolAuths.some(access => access.submitter !== undefined && (access.tool?.arguments as { q?: string } | undefined)?.q === '2'), false);
  const requests = [...session.journal.records].filter(([key]) => key.startsWith('request:')).map(([, value]) => value as FrozenRequest);
  const answers = requests.filter(request => request.purpose === 'answer' && request.origin === 'interactive-turn');
  assert.ok(answers.some(request => request.submitterInputId === 'a'));
  assert.ok(answers.some(request => request.submitterInputId === undefined));
  assert.equal(calls.every(request => !Object.hasOwn(request.payload, 'submitterInputId')), true);
  const changes = session.journal.records;
  assert.equal((changes.get('input:b') as { status: string }).status, 'included');
});
