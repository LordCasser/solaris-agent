/** G-wave in-turn interrupt through the public session surface and a real journal.

    Groups follow openspec/changes/interrupt-in-turn: linearization (A), claim
    (B), durable observation (C), child and control priority (D), and the six
    recovery checkpoints (E). Every scenario drives `submit`/`cancel`/`recover`
    and reads committed records. Protocol doubles live in this file so a
    provider can ignore cancellation, hold a result, or yield usage before it.
    Nothing here weakens an assertion when the implementation has not landed. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import {
  createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel,
  defineTool, defineWorkflowChannel, ServiceError,
} from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ConfigurationDeclaration } from '../src/definitions/configuration.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ModelToolCall, ProviderProtocol, Usage } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import type { SubmitOptions } from '../src/session/input.js';
import { clock, useClock } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const CHAT = 'chat';
const PARENT = 'Chat briefly.';
const CHILD = 'Probe deeply.';
const NOTICE = '本轮回答采样已被打断。';
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const DELEGATION: DelegationInput = {
  maxGeneration: 1,
  maxChildren: 2,
  targets: { probe: { model: 'prov/text', instructions: CHILD, end: END_SCHEMA } },
};

type Recorded = Record<string, unknown>;
type Line = { seq: number; changes: { id: string; value: Recorded }[] };
type Gate = { readonly promise: Promise<void>; resolve(): void };

function gate(): Gate {
  return Promise.withResolvers<void>();
}

function isCode(error: unknown, code: string, status = 409): boolean {
  assert.ok(error instanceof ServiceError, error instanceof Error ? error.message : String(error));
  assert.equal(error.code, code);
  assert.equal(error.status, status);
  return true;
}

function bounded<T>(work: Promise<T>, label = 'interrupt scenario'): Promise<T> {
  const result = Promise.withResolvers<T>();
  const timer = setTimeout(() => result.reject(new Error(`${label} exceeded 4 seconds`)), 4_000);
  void work.then(result.resolve, result.reject);
  return result.promise.finally(() => clearTimeout(timer));
}

async function until(check: () => boolean, label: string): Promise<void> {
  const end = Date.now() + 4_000;
  while (!check()) {
    if (Date.now() >= end) throw new Error(`${label} exceeded 4 seconds`);
    await delay(5);
  }
}

function record(session: Session, id: string): Recorded | undefined {
  const value = session.journal.records.get(id);
  return typeof value === 'object' && value !== null ? value as Recorded : undefined;
}

function inputOf(session: Session, requestId: string): Recorded {
  const value = record(session, `input:${requestId}`);
  assert.ok(value !== undefined, `missing input:${requestId}`);
  return value;
}

function turnIdOf(session: Session, requestId = 'original'): string {
  const turnId = inputOf(session, requestId).turnId;
  assert.equal(typeof turnId, 'string');
  return turnId as string;
}

function lines(session: Session): Line[] {
  const text = readFileSync(session.journal.path, 'utf8');
  if (text.trim() === '') return [];
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as Line);
}

function attempts(session: Session): { id: string; value: Recorded }[] {
  return [...session.journal.records].flatMap(([id, value]) => (
    id.startsWith('attempt:') && typeof value === 'object' && value !== null ? [{ id, value: value as Recorded }] : []
  ));
}

function callsOf(session: Session): { id: string; value: Recorded }[] {
  return [...session.journal.records].flatMap(([id, value]) => (
    id.startsWith('call:') && typeof value === 'object' && value !== null ? [{ id, value: value as Recorded }] : []
  ));
}

function stepsOf(session: Session): number {
  return [...session.journal.records.keys()].filter(id => id.startsWith('step:')).length;
}

function notices(session: Session): Recorded[] {
  return [...session.journal.records].flatMap(([id, value]) => {
    if (!id.startsWith('message:') || typeof value !== 'object' || value === null) return [];
    const message = value as Recorded;
    return message.kind === 'interrupt' ? [message] : [];
  });
}

function userContents(session: Session): string[] {
  return [...session.journal.records].flatMap(([id, value]) => {
    if (!/^message:\d+$/.test(id) || typeof value !== 'object' || value === null) return [];
    const message = value as Recorded;
    return message.role === 'user' && typeof message.content === 'string' ? [message.content] : [];
  });
}

function messageIndexes(session: Session): number[] {
  return [...session.journal.records.keys()]
    .filter(id => /^message:\d+$/.test(id))
    .map(id => Number(id.slice('message:'.length)))
    .sort((left, right) => left - right);
}

/** Bytes of the first `count` complete journal lines. */
function prefixLines(bytes: Buffer, count: number): Buffer {
  let end = 0;
  for (let index = 0; index < count; index += 1) {
    const next = bytes.indexOf(0x0a, end);
    assert.ok(next >= 0, `journal is missing line ${index + 1}`);
    end = next + 1;
  }
  return bytes.subarray(0, end);
}

/** Complete lines before `index`, then an unfinished fragment of that line. */
function tornLine(bytes: Buffer, index: number): Buffer {
  const head = prefixLines(bytes, index);
  const rest = bytes.subarray(head.length);
  const newline = rest.indexOf(0x0a);
  assert.ok(newline > 8, 'the torn batch needs a real line to cut');
  return Buffer.concat([head, rest.subarray(0, Math.floor(newline / 2))]);
}

type SpaceOptions = {
  protocol: ProviderProtocol;
  limits?: { timeoutMs?: number; maxModelCalls?: number; maxQueuedInputs?: number };
  tools?: readonly ToolDefinition[];
  delegation?: DelegationInput;
  authorize?: Authorize;
  configuration?: ConfigurationDeclaration;
  channels?: readonly Channel[];
  channelName?: string;
};

function workspace(t: TestContext, options: SpaceOptions) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-interrupt-'));
  const sessionId = randomUUID();
  const channelName = options.channelName ?? CHAT;
  const channel = defineInteractiveChannel({
    name: CHAT, version: '1', model: 'prov/text', instructions: PARENT,
    ...(options.limits === undefined ? {} : { limits: options.limits }),
    ...(options.tools === undefined ? {} : { tools: options.tools.map(tool => tool.name) }),
    ...(options.delegation === undefined ? {} : { delegation: options.delegation }),
    ...(options.configuration === undefined ? {} : { configuration: options.configuration }),
  });
  const build = (dir: string, driver: ProviderProtocol, authorize = options.authorize ?? (() => true)) => createAgentServer({
    dataDir: dir,
    channels: options.channels ?? [channel],
    providers: [PROVIDER],
    protocol: driver,
    authorize,
    resolveCredential: () => 'secret',
    ...(options.tools === undefined ? {} : { registeredTools: options.tools }),
  }) as AgentServer;
  let server = build(dataDir, options.protocol);
  const session = server.createSession({ channel: channelName, sessionId, principal: PRINCIPAL });
  t.after(async () => {
    try { await bounded(server.close(), 'close'); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });
  return {
    session, dataDir, sessionId,
    async reopen(driver: ProviderProtocol, name = channelName): Promise<Session> {
      await bounded(server.close(), 'reopen close');
      server = build(dataDir, driver);
      return server.createSession({ channel: name, sessionId, principal: PRINCIPAL });
    },
    /** Cold-open one independent copy whose journal is exactly `bytes`. */
    openPrefix(bytes: Buffer, driver: ProviderProtocol, authorize?: Authorize): Session {
      const copyDir = mkdtempSync(join(tmpdir(), 'solaris-interrupt-prefix-'));
      cpSync(dataDir, copyDir, { recursive: true, filter: source => !source.endsWith('.solaris-agent.lock') });
      const journal = join(copyDir, channelName, `${sessionId}.jsonl`);
      writeFileSync(journal, bytes);
      rmSync(`${journal.slice(0, -'.jsonl'.length)}.index`, { recursive: true, force: true });
      const opened = build(copyDir, driver, authorize ?? options.authorize ?? (() => true));
      const restored = opened.openSession({ channel: channelName, sessionId, principal: PRINCIPAL });
      t.after(async () => {
        try { await bounded(opened.close(), 'prefix close'); }
        finally { rmSync(copyDir, { recursive: true, force: true }); }
      });
      return restored;
    },
  };
}

/** One held answer: started is true before the result, and cancellation can be ignored. */
class Held implements ProviderProtocol {
  calls = 0;
  cancelled = 0;
  readonly requests: ModelRequest[] = [];
  readonly started = gate();
  private readonly release = gate();

  constructor(
    private readonly outcome: ModelEvent | ((request: ModelRequest) => ModelEvent) = { type: 'result', text: 'late', stop: 'stop' },
    readonly swallowCancel = false,
    private readonly prelude: readonly ModelEvent[] = [],
  ) {}

  releaseNow(): void {
    this.release.resolve();
  }

  async *stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    if (this.calls === 1) this.started.resolve();
    for (const event of this.prelude) yield event;
    const aborted = gate();
    const stop = (): void => {
      this.cancelled += 1;
      aborted.resolve();
    };
    if (signal.aborted) stop();
    else signal.addEventListener('abort', stop, { once: true });
    const first = await Promise.race([
      this.release.promise.then(() => 'released' as const),
      aborted.promise.then(() => 'aborted' as const),
    ]);
    signal.removeEventListener('abort', stop);
    if (first === 'aborted') {
      if (!this.swallowCancel) throw new Error('aborted');
      await this.release.promise;
    }
    yield typeof this.outcome === 'function' ? this.outcome(request) : this.outcome;
  }
}

/** Scripted answers. The first stream can park after `started` until `release`. */
class Script implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  readonly started = gate();
  private readonly release = gate();
  private readonly steps: (ModelEvent | ((request: ModelRequest) => ModelEvent))[];

  constructor(steps: readonly (ModelEvent | ((request: ModelRequest) => ModelEvent))[], readonly holdFirst = false) {
    this.steps = [...steps];
  }

  releaseNow(): void {
    this.release.resolve();
  }

  async *stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    if (this.calls === 1) {
      this.started.resolve();
      if (this.holdFirst) {
        const aborted = gate();
        const stop = (): void => aborted.resolve();
        signal.addEventListener('abort', stop, { once: true });
        const first = await Promise.race([
          this.release.promise.then(() => 'released' as const),
          aborted.promise.then(() => 'aborted' as const),
        ]);
        signal.removeEventListener('abort', stop);
        if (first === 'aborted') throw new Error('aborted');
      }
    }
    const step = this.steps.shift() ?? { type: 'result' as const, text: 'done', stop: 'stop' as const };
    yield typeof step === 'function' ? step(request) : step;
  }
}

function text(content: string, usage?: Usage): ModelEvent {
  return { type: 'result', text: content, stop: 'stop', ...(usage === undefined ? {} : { usage, finalFields: ['input', 'output'] }) };
}

function tools(calls: ModelToolCall[], usage?: Usage): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: calls, ...(usage === undefined ? {} : { usage }) };
}

function call(name: string, args: unknown, id = 'provider-1'): ModelToolCall {
  return { id, name, arguments: JSON.stringify(args) };
}

function echoTool(runs: { count: number }): ToolDefinition {
  return defineTool({
    name: 'echo',
    description: 'Echo one mark.',
    parameters: { type: 'object', properties: { mark: { type: 'string' } }, required: ['mark'] },
    execute: () => {
      runs.count += 1;
      return { ok: true };
    },
    toModel: () => 'echoed',
  });
}

async function startTurn(session: Session, protocol: { started: Gate }, content = 'question'): Promise<Submission> {
  const submission = await session.submit('original', content);
  await bounded(protocol.started.promise, 'first sample');
  return submission;
}

async function interrupt(session: Session, requestId: string, content: string, turnId?: string): Promise<Submission> {
  return session.submit(requestId, content, { mode: 'interrupt', turnId: turnId ?? turnIdOf(session) });
}

test('A: an in-flight answer accepts one interrupt, cancels the old attempt, and drops its partial', async t => {
  const protocol = new Held(text('late'), false, [{ type: 'delta', kind: 'reasoning', text: 'draft' }]);
  t.after(() => protocol.releaseNow());
  const { session } = workspace(t, { protocol });
  const original = await startTurn(session, protocol);
  await until(() => (session.activity().partials?.length ?? 0) > 0, 'preview');
  const before = session.journal.seq;
  const admitted = await interrupt(session, 'fix', 'correct it');
  assert.equal(admitted.requestId, 'fix');
  assert.equal(inputOf(session, 'fix').status, 'pending');
  assert.equal(inputOf(session, 'fix').turnId, turnIdOf(session));
  assert.deepEqual(session.activity().partials ?? [], []);
  assert.equal(session.activity().requests[0]?.status, 'cancelled');
  assert.equal(session.messages().messages.some(message => message.content === NOTICE), true);
  const batch = lines(session).find(line => line.seq === before + 1);
  assert.ok(batch !== undefined);
  assert.equal(batch.changes.some(change => change.id === 'input:fix' && change.value.status === 'pending'), true);
  assert.equal(batch.changes.some(change => change.id.startsWith('interrupt:')), true);
  assert.equal(batch.changes.some(change => change.id.startsWith('message:') && change.value.kind === 'interrupt'), true);
  await until(() => protocol.cancelled === 1, 'cancel signal');
  await until(() => attempts(session).some(attempt => attempt.value.status === 'cancelled'), 'cancelled settlement');
  assert.equal(attempts(session).filter(attempt => attempt.value.status === 'cancelled').length, 1);
  assert.equal(original.signal.aborted, false);
  protocol.releaseNow();
  await bounded(session.whenIdle(), 'idle');
  assert.equal(userContents(session).includes('late'), false);
});

test('A: a provider that ignores cancellation contributes no late text, tool call, step, or dispatch', async t => {
  const runs = { count: 0 };
  const late = tools([call('echo', { mark: 'stale' })], { input: 4, output: 1 });
  const protocol = new Held(late, true, [
    { type: 'delta', kind: 'text', text: 'old body' },
    { type: 'usage', usage: { input: 10, output: 2 }, finalFields: ['input'] },
  ]);
  const next = new Script([text('fresh', { input: 15, output: 3 })]);
  const routed: ProviderProtocol = {
    stream(request, signal) {
      return (protocol.calls === 0 ? protocol : next).stream(request, signal);
    },
  };
  const { session } = workspace(t, { protocol: routed, tools: [echoTool(runs)] });
  await startTurn(session, protocol);
  const steps = stepsOf(session);
  const calls = callsOf(session).length;
  await interrupt(session, 'fix', 'correct it');
  protocol.releaseNow();
  await until(() => next.calls === 1, 'replacement sample');
  await bounded(session.whenIdle(), 'idle');
  assert.equal(runs.count, 0);
  assert.equal(callsOf(session).length, calls);
  assert.equal(stepsOf(session), steps);
  assert.equal(userContents(session).includes('old body'), false);
  assert.equal(session.messages().messages.some(message => message.content.includes('stale')), false);
  const cancelled = attempts(session).filter(attempt => attempt.value.status === 'cancelled');
  assert.equal(cancelled.length, 1);
  assert.equal((cancelled[0]?.value.usage as Usage | undefined)?.input, 10);
});

test('A: a failed effect-batch append emits no cancellation and the original attempt continues', async t => {
  const protocol = new Held();
  t.after(() => protocol.releaseNow());
  const { session } = workspace(t, { protocol });
  await startTurn(session, protocol);
  const signals = protocol.cancelled;
  const original = session.journal.append.bind(session.journal);
  session.journal.append = changes => {
    if (changes.some(change => change.id.startsWith('interrupt:'))) throw new ServiceError('storage-failed', 503);
    return original(changes);
  };
  await assert.rejects(interrupt(session, 'fix', 'correct it'), error => isCode(error, 'storage-failed', 503));
  assert.equal(protocol.cancelled, signals);
  assert.equal(session.journal.records.has('input:fix'), false);
  assert.equal(session.findInput('fix'), null);
  assert.equal(attempts(session).some(attempt => attempt.value.status === 'cancelled'), false);
  protocol.releaseNow();
  await bounded(session.whenIdle(), 'original continues');
  assert.equal(session.messages().messages.some(message => message.role === 'assistant' && message.content === 'late'), true);
  assert.equal(attempts(session).some(attempt => attempt.value.status === 'succeeded'), true);
});

test('A: two new ids race one attempt and at most one is accepted', async t => {
  const protocol = new Held();
  t.after(() => protocol.releaseNow());
  const { session } = workspace(t, { protocol });
  await startTurn(session, protocol);
  const turnId = turnIdOf(session);
  const [first, second] = await Promise.allSettled([
    session.submit('one', 'first correction', { mode: 'interrupt', turnId }),
    session.submit('two', 'second correction', { mode: 'interrupt', turnId }),
  ]);
  const accepted = [first, second].filter(item => item.status === 'fulfilled');
  const rejected = [first, second].filter(item => item.status === 'rejected');
  assert.equal(accepted.length, 1);
  assert.equal(rejected.length, 1);
  assert.equal((rejected[0] as PromiseRejectedResult).reason.code, 'no-interruptible-answer');
  const pending = ['one', 'two'].filter(id => session.journal.records.has(`input:${id}`));
  assert.deepEqual(pending, accepted.length === 1 ? [first.status === 'fulfilled' ? 'one' : 'two'] : []);
  assert.equal([...session.journal.records.keys()].filter(id => id.startsWith('interrupt:')).length, 1);
});

test('A: a fully assembled response that is not committed yet is still interruptible, and one already committed is not', async t => {
  const assembled = gate();
  const commit = gate();
  let releaseCommit = false;
  const protocol = new Held();
  const windowed: ProviderProtocol = {
    async *stream(request, signal) {
      if (protocol.calls > 0) {
        yield text('next');
        return;
      }
      yield* protocol.stream(request, signal);
      assembled.resolve();
      if (!releaseCommit) await commit.promise;
    },
  };
  const { session } = workspace(t, { protocol: windowed });
  await startTurn(session, protocol);
  protocol.releaseNow();
  await bounded(assembled.promise, 'assembled');
  const admitted = await interrupt(session, 'gap', 'still open');
  assert.equal(admitted.requestId, 'gap');
  assert.equal(inputOf(session, 'gap').status, 'pending');
  commit.resolve();
  await until(() => attempts(session).some(attempt => attempt.value.status === 'cancelled'), 'gap settlement');

  const closed = new Script([text('committed'), text('after')]);
  const finished = workspace(t, { protocol: closed });
  await bounded((await finished.session.submit('original', 'question')).wait(), 'committed answer');
  await bounded(finished.session.whenIdle(), 'committed idle');
  await assert.rejects(
    finished.session.submit('late', 'too late', { mode: 'interrupt', turnId: turnIdOf(finished.session) }),
    error => isCode(error, 'turn-finished'),
  );
  assert.equal(finished.session.journal.records.has('input:late'), false);
});

test('B: steer, interrupt, and a later steer claim in physical order while followUp waits', async t => {
  const protocol = new Held(text('stale'), true);
  const next = new Script([text('continued'), text('after followUp')], true);
  const routed: ProviderProtocol = {
    stream(request, signal) {
      return (protocol.calls === 0 ? protocol : next).stream(request, signal);
    },
  };
  const { session } = workspace(t, { protocol: routed, limits: { maxQueuedInputs: 3 } });
  await startTurn(session, protocol);
  await session.submit('s1', 'steer one', { mode: 'steer' });
  await interrupt(session, 'fix', 'interrupt one');
  await session.submit('s2', 'steer two', { mode: 'steer' });
  const follow = await session.submit('later', 'next turn');
  await assert.rejects(session.submit('full', 'no room', { mode: 'steer' }), error => isCode(error, 'queue-full', 429));
  protocol.releaseNow();
  await bounded(next.started.promise, 'continued turn');
  assert.deepEqual(userContents(session).slice(0, 4), ['question', 'steer one', 'interrupt one', 'steer two']);
  for (const id of ['s1', 'fix', 's2']) assert.equal(inputOf(session, id).status, 'included');
  assert.equal(inputOf(session, 'later').status, 'queued');
  assert.equal(follow.requestId, 'later');
  const claim = lines(session).find(line => line.changes.some(change => change.id === 'input:fix' && change.value.status === 'included'));
  assert.ok(claim !== undefined);
  const claimedIds = claim.changes.filter(change => change.id.startsWith('input:') && change.value.status === 'included').map(change => change.id);
  assert.deepEqual(claimedIds, ['input:s1', 'input:fix', 'input:s2']);
  assert.deepEqual(next.requests[0]?.payload.messages.filter(m => m.role === 'user').map(m => m.content), ['question', 'steer one', 'interrupt one', 'steer two']);
  next.releaseNow();
  assert.deepEqual(await follow.wait(), { status: 'completed', output: 'after followUp' });
  assert.notEqual(inputOf(session, 'later').turnId, turnIdOf(session));
});

test('B: an expired interrupt still continues the turn and adds no user message', async t => {
  let nowMs = Date.parse('2026-01-01T00:00:00.000Z');
  const previous = clock();
  useClock({
    now: () => new Date(nowMs).toISOString(),
    callLater: (milliseconds, callback) => previous.callLater(milliseconds, callback),
  });
  t.after(() => useClock(previous));
  const protocol = new Held();
  const next = new Script([text('continued')]);
  const routed: ProviderProtocol = {
    stream(request, signal) {
      return (protocol.calls === 0 ? protocol : next).stream(request, signal);
    },
  };
  const { session } = workspace(t, {
    protocol: routed,
    limits: { timeoutMs: 60_000 },
    configuration: { limits: { timeoutMs: { min: 1_000, max: 60_000 } } },
  });
  await startTurn(session, protocol);
  session.configure({ limits: { timeoutMs: 1_000 } }, { branchId: session.safePoints().branch!.branchId });
  await interrupt(session, 'fix', 'expire me');
  nowMs += 2_000;
  protocol.releaseNow();
  await bounded(session.whenIdle(), 'expired idle');
  assert.equal(inputOf(session, 'fix').status, 'discarded');
  assert.equal(inputOf(session, 'fix').reason, 'deadline');
  assert.equal(inputOf(session, 'fix').turnId, turnIdOf(session));
  assert.equal(userContents(session).includes('expire me'), false);
  assert.equal(next.calls, 1);
  assert.equal(attempts(session).some(attempt => attempt.value.status === 'cancelled'), true);
});

test('B: the continued deadline is the earliest actually included input', async t => {
  let nowMs = Date.parse('2026-01-01T00:00:00.000Z');
  const previous = clock();
  useClock({
    now: () => new Date(nowMs).toISOString(),
    callLater: (milliseconds, callback) => previous.callLater(milliseconds, callback),
  });
  t.after(() => useClock(previous));
  const protocol = new Held();
  const seen: string[] = [];
  const next = new Script([request => {
    seen.push(request.payload.messages.map(message => message.content).join('|'));
    return text('continued');
  }]);
  const routed: ProviderProtocol = {
    stream(request, signal) {
      return (protocol.calls === 0 ? protocol : next).stream(request, signal);
    },
  };
  const { session } = workspace(t, {
    protocol: routed,
    limits: { timeoutMs: 60_000 },
    configuration: { limits: { timeoutMs: { min: 1_000, max: 60_000 } } },
  });
  await startTurn(session, protocol);
  session.configure({ limits: { timeoutMs: 5_000 } }, { branchId: session.safePoints().branch!.branchId });
  await session.submit('s1', 'kept steer', { mode: 'steer' });
  await interrupt(session, 'fix', 'short interrupt');
  const short = inputOf(session, 'fix').deadlineAt;
  const long = inputOf(session, 'original').deadlineAt;
  assert.equal(typeof short, 'string');
  assert.ok(Date.parse(short as string) < Date.parse(long as string));
  nowMs += 1_000;
  protocol.releaseNow();
  await bounded(session.whenIdle(), 'deadline idle');
  const turn = record(session, `turn:${turnIdOf(session)}`);
  const included = ['original', 's1', 'fix'].filter(id => inputOf(session, id).status === 'included');
  const earliest = included
    .map(id => inputOf(session, id).deadlineAt)
    .filter((deadline): deadline is string => typeof deadline === 'string')
    .sort()[0];
  assert.equal(typeof earliest, 'string');
  assert.equal(turn?.deadlineAt, earliest);
  assert.notEqual(turn?.deadlineAt, long);
  assert.equal(seen.some(body => body.includes('short interrupt')), true);
  assert.equal(inputOf(session, 's1').status, 'included');
});

function requestIds(session: Session): string[] {
  return [...session.journal.records.keys()].filter(id => id.startsWith('request:')).sort();
}

test('B: a shared model-call ceiling discards before claim and freezes exactly one continuation after claim', async t => {
  const before = new Held();
  const { session } = workspace(t, { protocol: before, limits: { maxModelCalls: 2 }, configuration: { limits: { maxModelCalls: { min: 1, max: 2 } } } });
  session.configure({ limits: { maxModelCalls: 1 } }, { branchId: session.configuration().branchId });
  await startTurn(session, before);
  await interrupt(session, 'fix', 'no quota');
  before.releaseNow();
  await bounded(session.whenIdle(), 'quota idle');
  assert.equal(inputOf(session, 'fix').status, 'discarded');
  assert.equal(inputOf(session, 'fix').reason, 'model-call-limit');
  assert.equal(inputOf(session, 'fix').turnId, turnIdOf(session));
  assert.equal(record(session, `turn:${turnIdOf(session)}`)?.status, 'failed');
  assert.equal(record(session, `turn:${turnIdOf(session)}`)?.code, 'model-call-limit');
  assert.equal(before.calls, 1);
  assert.equal(requestIds(session).length, 1);

  const first = new Held();
  const next = new Script([text('continued')]);
  const routed: ProviderProtocol = {
    stream(request, signal) {
      return (first.calls === 0 ? first : next).stream(request, signal);
    },
  };
  const second = workspace(t, { protocol: routed, limits: { maxModelCalls: 2 }, configuration: { limits: { maxModelCalls: { min: 1, max: 2 } } } });
  await startTurn(second.session, first);
  const frozenBefore = requestIds(second.session).length;
  await interrupt(second.session, 'fix', 'use the last call');
  first.releaseNow();
  await bounded(second.session.whenIdle(), 'ceiling idle');
  assert.equal(inputOf(second.session, 'fix').status, 'included');
  assert.equal(requestIds(second.session).length, frozenBefore + 1);
  assert.equal(first.calls, 1);
  assert.equal(next.calls, 1);
  assert.equal(record(second.session, `turn:${turnIdOf(second.session)}`)?.status, 'completed');
  assert.equal(record(second.session, `turn:${turnIdOf(second.session)}`)?.code, undefined);
});

test('B: two included inputs clear the submitter passed to a guarded tool', async t => {
  const runs = { count: 0 };
  const signed: unknown[] = [];
  const tool = defineTool({
    name: 'guarded',
    description: 'Requires the frozen submitter.',
    parameters: { type: 'object', properties: {}, required: [] },
    execute: (_args, context) => {
      signed.push(context.submitter ?? null);
      if (context.submitter === undefined) throw new ServiceError('submitter-required');
      runs.count += 1;
      return { ok: true };
    },
    toModel: () => 'guarded',
  });
  const protocol = new Held();
  const next = new Script([tools([call('guarded', {})]), text('after guard')]);
  const routed: ProviderProtocol = {
    stream(request, signal) {
      return (protocol.calls === 0 ? protocol : next).stream(request, signal);
    },
  };
  const { session } = workspace(t, { protocol: routed, tools: [tool] });
  await session.submit('original', 'question', { submitter: { namespace: 'person', id: 'owner' } });
  await bounded(protocol.started.promise, 'submitter sample');
  await interrupt(session, 'fix', 'second included input');
  protocol.releaseNow();
  await bounded(session.whenIdle(), 'guard idle');
  const continued = next.requests[0];
  assert.ok(continued !== undefined);
  assert.equal(continued.payload.messages.filter(message => message.role === 'user').length >= 2, true);
  assert.equal(runs.count, 0);
  assert.deepEqual(signed, [null]);
  assert.equal(callsOf(session).some(callRecord => callRecord.value.name === 'guarded' && callRecord.value.status === 'failed'), true);
});

test('B: a second interrupt id in the same unclaimed window is no-interruptible-answer', async t => {
  const protocol = new Held(text('stale'), true);
  const next = new Script([text('stale too'), text('continued')], true);
  const routed: ProviderProtocol = {
    stream(request, signal) {
      return (protocol.calls === 0 ? protocol : next).stream(request, signal);
    },
  };
  const { session } = workspace(t, { protocol: routed });
  await startTurn(session, protocol);
  await interrupt(session, 'fix', 'first');
  const bytes = readFileSync(session.journal.path);
  await assert.rejects(interrupt(session, 'other', 'second'), error => isCode(error, 'no-interruptible-answer'));
  assert.deepEqual(readFileSync(session.journal.path), bytes);
  assert.equal(protocol.cancelled, 1);
  protocol.releaseNow();
  await until(() => next.calls === 1, 'replacement started');
  await interrupt(session, 'during', 'new sample is interruptible');
  assert.equal([...session.journal.records.keys()].filter(key => key.startsWith('interrupt:')).length, 2);
  await bounded(session.whenIdle());
  assert.equal(inputOf(session, 'during').status, 'included');
});

test('C: the notice occupies one dense physical slot and one stable cursor index', async t => {
  const protocol = new Held();
  const next = new Script([text('continued')]);
  const routed: ProviderProtocol = {
    stream(request, signal) {
      return (protocol.calls === 0 ? protocol : next).stream(request, signal);
    },
  };
  const space = workspace(t, { protocol: routed });
  await startTurn(space.session, protocol);
  await interrupt(space.session, 'fix', 'correct it');
  const notice = notices(space.session);
  assert.equal(notice.length, 1);
  assert.equal(notice[0]?.content, NOTICE);
  assert.equal(notice[0]?.role, 'system');
  assert.equal(notice[0]?.requestId, 'fix');
  const index = notice[0]?.index as number;
  const indexes = messageIndexes(space.session);
  assert.deepEqual(indexes, [...Array(indexes.length).keys()]);
  const firstPage = space.session.messages({ limit: 1, cursor: undefined });
  const cursor = firstPage.nextCursor;
  assert.equal(typeof cursor, 'string');
  const page = space.session.messages({ limit: 1, cursor: cursor ?? undefined });
  assert.deepEqual(page.messages.map(message => [message.index, message.content]), [[index, NOTICE]]);
  protocol.releaseNow();
  await bounded(space.session.whenIdle(), 'notice idle');
  const cold = await space.reopen(new Script([]));
  const again = notices(cold);
  assert.equal(again.length, 1);
  assert.equal(again[0]?.index, index);
  const publicHits = cold.messages({ limit: 50 }).messages.filter(message => message.content === NOTICE);
  assert.equal(publicHits.length, 1);
  assert.equal(publicHits[0]?.index, index);
  const payload = next.requests.map(request => request.payload.messages.map(message => message.content).join('\n')).join('\n');
  assert.equal(payload.includes(NOTICE), false);
  const forkHead = cold.safePoints().branch;
  assert.ok(forkHead !== null && forkHead !== undefined);
  const fork = cold.rewind({ operationId: 'fork-notice', pointId: cold.safePoints().items.at(-1)?.pointId ?? '', expectedHead: forkHead });
  const forked = cold.messages({ branchId: fork.branch.branchId, head: fork.branch.head, limit: 50 });
  assert.deepEqual(forked.messages.filter(m => m.content === NOTICE).map(m => m.index), [index]);
  assert.deepEqual(cold.messages({ limit: 1, cursor: cursor! }).messages, page.messages);
  cold.rewind({ operationId: 'before-notice', pointId: cold.safePoints().items[0].pointId, expectedHead: cold.safePoints().branch! });
  assert.ok(!cold.messages().messages.some(m => m.kind === 'interrupt'));
  assert.deepEqual(cold.messages({ limit: 1, cursor: cursor! }).messages, page.messages);
});

test('C: pending blocks rewind with no safe point, and queue preserve does not promote it', async t => {
  const protocol = new Held(text('stale'), true);
  t.after(() => protocol.releaseNow());
  let enter: (() => void) | undefined;
  const { session } = workspace(t, { protocol, authorize: access => {
    if (access.action === 'rewind') enter?.();
    return true;
  } });
  await startTurn(session, protocol);
  const points = session.safePoints().items.map(item => item.pointId);
  let accepted: Promise<Submission> | undefined;
  enter = () => { enter = undefined; accepted = interrupt(session, 'fix', 'pending during rewind'); };
  const head = session.safePoints().branch;
  assert.ok(head !== null && head !== undefined);
  const pointId = session.safePoints().items[0]?.pointId ?? '';
  assert.throws(() => session.rewind({ operationId: 'busy', pointId, expectedHead: head }), error => isCode(error, 'rewind-busy'));
  assert.ok(accepted);
  await accepted;
  assert.deepEqual(session.safePoints().items.map(item => item.pointId), points);
  assert.equal(inputOf(session, 'fix').status, 'pending');
  assert.equal(userContents(session).includes('pending during rewind'), false);
  protocol.releaseNow();
  await session.cancel(turnIdOf(session), { queue: 'preserve' });
  await bounded(session.whenIdle(), 'preserve idle');
  assert.equal(inputOf(session, 'fix').status, 'discarded');
  assert.equal(inputOf(session, 'fix').turnId, turnIdOf(session));
  assert.notEqual(inputOf(session, 'fix').status, 'queued');
});

test('C: inputs project pending, usage keeps the old attempt, and a discarded interrupt has an empty range', async t => {
  const protocol = new Held(text('late', { input: 10, output: 2 }), true, [
    { type: 'usage', usage: { input: 10 }, finalFields: ['input'] },
  ]);
  const { session } = workspace(t, { protocol });
  await startTurn(session, protocol);
  await interrupt(session, 'fix', 'measure me');
  const pending = session.findInput('fix');
  assert.equal(pending?.status, 'accepted');
  assert.equal(pending?.progress.phase, 'pending');
  assert.equal(pending?.turnId, turnIdOf(session));
  assert.equal(pending?.cancelRequested, false);
  assert.equal(pending?.output, undefined);
  assert.equal(session.usage({ requestId: 'fix' }).totals.attempts, 0);
  protocol.releaseNow();
  await session.cancel(turnIdOf(session), { queue: 'preserve' });
  await bounded(session.whenIdle(), 'usage idle');
  const usage = session.usage();
  assert.equal(usage.totals.attempts >= 1, true);
  assert.equal(usage.totals.tokens.input.observed, 10);
  assert.equal(session.usage({ requestId: 'fix' }).totals.attempts, 0);
  assert.equal(session.usage({ requestId: 'original' }).totals.attempts >= 1, true);
  assert.equal(session.findInput('fix')?.status, 'discarded');
});

test('C: a complete pending input without its effect decision is corrupt on cold open', async t => {
  const protocol = new Held();
  t.after(() => protocol.releaseNow());
  const space = workspace(t, { protocol });
  await startTurn(space.session, protocol);
  await interrupt(space.session, 'fix', 'orphan');
  const path = space.session.journal.path;
  const kept = lines(space.session).map(line => JSON.stringify({ ...line,
    changes: line.changes.filter(change => !change.id.startsWith('interrupt:')) }));
  protocol.releaseNow();
  await bounded(space.session.close(), 'orphan close');
  const { writeFileSync } = await import('node:fs');
  writeFileSync(path, `${kept.join('\n')}\n`);
  await assert.rejects(space.reopen(new Script([])), error => isCode(error, 'corrupt-session', 503));
});

test('D: interrupting a slow parent keeps the live child and consumes its send before continuing', async t => {
  const childRelease = gate();
  t.after(() => childRelease.resolve());
  const parentHeld = new Held();
  const sent = gate();
  const continued = gate();
  let childSignal: AbortSignal | undefined;
  let resourceRuns = 0;
  let ref = '';
  const document = defineTool({ name: 'document', description: 'Read the report', parameters: { type: 'object' },
    execute: () => { resourceRuns++; return { id: 'report' }; }, toModel: () => 'report '.repeat(2000) });
  const protocol: ProviderProtocol = {
    async *stream(request, signal) {
      const history = request.payload.messages;
      const tail = history.at(-1)!;
      if (history[0].content.includes(CHILD)) {
        if (tail.role === 'user') { yield tools([call('document', {}, 'doc')]); return; }
        if (tail.role === 'tool' && tail.callId === 'doc') {
          ref = /p1\.[0-9a-f]{64}/.exec(tail.content)![0];
          await parentHeld.started.promise;
          yield tools([call('conversation_message', { mode: 'send', conversationId: 'main', content: 'child finding', artifactRef: ref }, 'send')]);
          return;
        }
        childSignal = signal;
        sent.resolve();
        await childRelease.promise;
        yield tools([call('end', { answer: 'child complete' })]);
        return;
      }
      if (tail.content === 'question') { yield tools([call('conversation_create', { key: 'a', target: 'probe' })]); return; }
      if (parentHeld.calls === 0) { yield* parentHeld.stream(request, signal); return; }
      const handoff = history.findIndex(m => m.content.includes('child finding') && m.content.includes(ref));
      assert.ok(handoff >= 0 && handoff < history.findIndex(m => m.content === 'while child lives'));
      continued.resolve();
      yield text('used finding');
    },
  };
  const delegation = { ...DELEGATION, targets: { probe: { model: 'prov/text', instructions: CHILD, end: END_SCHEMA, tools: ['document'] } } };
  const { session } = workspace(t, { protocol, delegation, tools: [document] });
  const opening = await session.submit('original', 'question');
  await bounded(sent.promise, 'live child with committed handoff');
  await interrupt(session, 'fix', 'while child lives');
  await bounded(continued.promise, 'parent used finding');
  assert.equal(childSignal?.aborted, false);
  assert.equal(resourceRuns, 1);
  assert.equal(record(session, `turn:${turnIdOf(session)}`)?.status, 'running');
  childRelease.resolve();
  assert.deepEqual(await bounded(opening.wait(), 'parent result'), { status: 'completed', output: 'used finding' });
  await bounded(session.whenIdle(), 'child idle');
  assert.equal(inputOf(session, 'fix').status, 'included');
});

test('a claimed shorter deadline re-arms the already sampling child', async t => {
  const parent = new Held();
  const childStarted = gate();
  const childEnded = Promise.withResolvers<unknown>();
  const previous = clock();
  const start = Date.parse('2026-01-01T00:00:00Z');
  let time = start;
  useClock({ ...previous, now: () => new Date(time).toISOString() });
  t.after(() => useClock(previous));
  const protocol: ProviderProtocol = { async *stream(request, signal) {
    if (request.payload.messages[0].content.includes(CHILD)) {
      childStarted.resolve();
      await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
      childEnded.resolve(signal.reason);
      return;
    }
    if (request.payload.messages.at(-1)!.content === 'question') {
      yield tools([call('conversation_create', { key: 'child', target: 'probe' })]);
    } else if (parent.calls === 0) yield* parent.stream(request, signal);
    else yield text('fresh');
  } };
  const { session } = workspace(t, { protocol, delegation: DELEGATION, limits: { timeoutMs: 60_000 },
    configuration: { limits: { timeoutMs: { min: 100, max: 60_000 } } } });
  const root = await session.submit('original', 'question');
  await bounded(Promise.all([parent.started.promise, childStarted.promise]));
  session.configure({ limits: { timeoutMs: 200 } }, { branchId: session.safePoints().branch!.branchId });
  await interrupt(session, 'fix', 'earlier deadline');
  await until(() => inputOf(session, 'fix').status === 'included', 'deadline claimed');
  time += 201;
  assert.equal(await bounded(childEnded.promise, 'original child timer tightened'), 'deadline');
  await bounded(root.wait());
  assert.equal(record(session, `turn:${turnIdOf(session)}`)?.code, 'deadline');
});

test('D: a parent blocked in observe(wait) has no interruptible answer', async t => {
  const childHold = gate();
  t.after(() => childHold.resolve());
  const protocol: ProviderProtocol = {
    async *stream(request) {
      const marker = request.payload.messages[0]?.content ?? '';
      if (marker.includes(CHILD)) {
        await childHold.promise;
        yield tools([call('end', { answer: 'child done' })]);
        return;
      }
      const last = request.payload.messages.at(-1)!;
      if (last.role === 'tool' && last.callId === 'create-1') {
        yield tools([call('conversation_observe', { conversationIds: [JSON.parse(last.content).conversationId], wait: true }, 'observe-1')]);
        return;
      }
      if (last.role === 'tool') { yield text('parent done'); return; }
      yield tools([call('conversation_create', { key: 'a', target: 'probe', material: 'look' }, 'create-1')]);
    },
  };
  const { session } = workspace(t, { protocol, delegation: DELEGATION });
  const submission = await session.submit('original', 'question');
  await until(() => callsOf(session).some(item => item.value.name === 'conversation_observe'), 'observe declared');
  await assert.rejects(interrupt(session, 'fix', 'during observe'), error => isCode(error, 'no-interruptible-answer'));
  assert.equal(session.journal.records.has('input:fix'), false);
  childHold.resolve();
  await bounded(submission.wait(), 'observe result');
});

test('D: interrupt shape and authorization precede manual compaction, which precedes target selection', async t => {
  const summaries = new Held();
  const answers = new Script([text('long '.repeat(1700)), text('tail '.repeat(1700))]);
  const protocol: ProviderProtocol = { stream(request, signal) {
    return (request.payload.messages[1]?.content.startsWith('Historical source only;') ? summaries : answers).stream(request, signal);
  } };
  t.after(() => summaries.releaseNow());
  let decision: boolean | null = true;
  const { session } = workspace(t, {
    protocol,
    authorize: access => (access.action === 'submit' ? decision : true),
  });
  await bounded((await session.submit('original', 'question')).wait(), 'compact source');
  await bounded((await session.submit('tail', 'keep tail')).wait());
  await bounded(session.whenIdle(), 'before compact');
  const head = session.safePoints().branch;
  assert.ok(head !== null && head !== undefined);
  const compact = session.compact({ operationId: 'manual', expectedHead: head });
  await bounded(summaries.started.promise, 'manual summary in flight');
  decision = false;
  await assert.rejects(session.submit('denied', 'no', { mode: 'interrupt', turnId: 'missing' }), error => isCode(error, 'forbidden', 403));
  decision = null;
  await assert.rejects(session.submit('unknown', 'no', { mode: 'interrupt', turnId: 'missing' }), error => isCode(error, 'authorization-unavailable', 503));
  decision = true;
  await assert.rejects(session.submit('bare', 'no', { mode: 'interrupt' } as SubmitOptions), error => isCode(error, 'invalid-input', 400));
  await assert.rejects(session.submit('legal', 'no', { mode: 'interrupt', turnId: turnIdOf(session) }), error => isCode(error, 'compaction-busy'));
  assert.equal(session.journal.records.has('input:legal'), false);
  summaries.releaseNow();
  await bounded(compact, 'compact done');
});

test('D: cancel and interruptAndSend win as discarded before claim and included after it', async t => {
  const before = new Held();
  t.after(() => before.releaseNow());
  const first = workspace(t, { protocol: before });
  await startTurn(first.session, before);
  await interrupt(first.session, 'fix', 'before claim');
  await first.session.cancel(turnIdOf(first.session), { queue: 'preserve' });
  before.releaseNow();
  await bounded(first.session.whenIdle(), 'before-claim idle');
  assert.equal(inputOf(first.session, 'fix').status, 'discarded');
  assert.equal(inputOf(first.session, 'fix').turnId, turnIdOf(first.session));

  const held = new Held();
  const next = new Script([text('claimed')], true);
  const routed: ProviderProtocol = {
    stream(request, signal) {
      return (held.calls === 0 ? held : next).stream(request, signal);
    },
  };
  const second = workspace(t, { protocol: routed });
  await startTurn(second.session, held);
  await interrupt(second.session, 'fix', 'after claim');
  held.releaseNow();
  await until(() => inputOf(second.session, 'fix').status === 'included', 'claimed');
  const sent = await second.session.interruptAndSend('follow', 'replacement', { turnId: turnIdOf(second.session), queue: 'preserve' });
  await bounded(second.session.whenIdle(), 'after-claim idle');
  assert.equal(inputOf(second.session, 'fix').status, 'included');
  assert.equal(sent.requestId, 'follow');
  assert.equal(record(second.session, `turn:${turnIdOf(second.session)}`)?.status, 'cancelled');
});

function lineNumber(parsed: Line[], ready: (line: Line) => boolean): number {
  const index = parsed.findIndex(ready);
  assert.ok(index >= 0, 'the completed journal is missing a recovery batch');
  return index;
}

function hasResultUnknown(session: Session): boolean {
  return [...session.journal.records.values()].some(value => (
    typeof value === 'object' && value !== null && (value as Recorded).code === 'result-unknown'
  ));
}

test('E: six prefixes of one completed journal recover only the work each prefix proves', async t => {
  const runs = { count: 0 };
  const first = new Held();
  const continued = new Script([
    tools([call('echo', { mark: 'a' }, 'provider-a'), call('echo', { mark: 'b' }, 'provider-b')]),
    text('after tools'),
  ]);
  const golden: ProviderProtocol = {
    stream(request, signal) {
      return (first.calls === 0 ? first : continued).stream(request, signal);
    },
  };
  const space = workspace(t, { protocol: golden, tools: [echoTool(runs)] });
  await startTurn(space.session, first);
  await interrupt(space.session, 'fix', 'recover me');
  first.releaseNow();
  await bounded(space.session.whenIdle(), 'golden idle');
  const bytes = readFileSync(space.session.journal.path);
  const parsed = lines(space.session);
  const effectAt = lineNumber(parsed, line => line.changes.some(change => change.id.startsWith('interrupt:'))
    && line.changes.some(change => change.id === 'input:fix' && change.value.status === 'pending'));
  const claimAt = lineNumber(parsed, line => line.changes.some(change => change.id === 'input:fix' && change.value.status === 'included'));
  const seen = new Set<string>();
  let continuation = '';
  for (const line of parsed) {
    for (const change of line.changes) {
      if (!change.id.startsWith('request:') || seen.has(change.id)) continue;
      if (seen.size === 1) continuation = change.id.slice('request:'.length);
      seen.add(change.id);
    }
  }
  assert.notEqual(continuation, '');
  const frozenAt = lineNumber(parsed, line => line.changes.some(change => change.id === `request:${continuation}`)
    && !line.changes.some(change => change.id.startsWith('attempt:')));
  const registeredAt = lineNumber(parsed, line => line.changes.some(change => (
    change.id === `attempt:${continuation}:1` && change.value.status === 'pending'
  )));
  const candidatesAt = lineNumber(parsed, line => line.changes.some(change => (
    change.id === `attempt:${continuation}:1` && Array.isArray(change.value.candidates)
  )) && !line.changes.some(change => change.id.startsWith('call:')));
  assert.ok(claimAt > effectAt && frozenAt > claimAt && registeredAt > frozenAt && candidatesAt > registeredAt);
  const candidates = parsed[candidatesAt]?.changes.find(change => change.id === `attempt:${continuation}:1`)?.value.candidates;
  assert.deepEqual(
    (candidates as { id: string; name: string }[] | undefined)?.map(item => [item.id, item.name]),
    [['provider-a', 'echo'], ['provider-b', 'echo']],
  );

  const quiet = () => new Script([text('recovered')]);
  const open = (body: Buffer, authorize?: Authorize) => {
    const driver = quiet();
    return { driver, session: space.openPrefix(body, driver, authorize) };
  };
  const untouched = async (session: Session, driver: Script) => {
    assert.equal(driver.calls, 0);
    const before = session.journal.seq;
    const view = session.findInput('fix');
    assert.ok(view);
    await session.submit('fix', 'ignored');
    assert.equal(driver.calls, 0);
    assert.equal(session.journal.seq, before);
    assert.equal(session.usage({ requestId: 'fix' }).totals.attempts,
      view.delivery === 'included' ? session.usage({ requestId: 'original' }).totals.attempts : 0);
  };

  const unclaimed = open(prefixLines(bytes, effectAt + 1));
  await untouched(unclaimed.session, unclaimed.driver);
  assert.equal(unclaimed.session.findInput('fix')?.progress.phase, 'pending');
  const beforeRewind = unclaimed.session.safePoints();
  const beforeSeq = unclaimed.session.journal.seq;
  assert.throws(() => unclaimed.session.rewind({ operationId: 'cold-busy', expectedHead: beforeRewind.branch!, pointId: beforeRewind.items[0].pointId }),
    error => isCode(error, 'rewind-busy'));
  assert.deepEqual(unclaimed.session.safePoints(), beforeRewind);
  assert.equal(unclaimed.session.journal.seq, beforeSeq);
  assert.equal(unclaimed.driver.calls, 0);
  assert.equal(unclaimed.session.recover(), true);
  unclaimed.session.recover();
  await bounded(unclaimed.session.whenIdle(), 'unclaimed recover');
  assert.equal(attempts(unclaimed.session).filter(attempt => attempt.value.status === 'cancelled').length, 1);
  assert.equal(lines(unclaimed.session).filter(line => line.changes.some(change => change.id === 'input:fix' && change.value.status === 'included')).length, 1);
  assert.equal(unclaimed.driver.calls, 1);
  assert.equal(requestIds(unclaimed.session).length, 2);

  const half = open(tornLine(bytes, claimAt));
  await untouched(half.session, half.driver);
  assert.equal(half.session.findInput('fix')?.progress.phase, 'pending');
  assert.equal(half.session.journal.records.has(`request:${continuation}`), false);
  assert.equal(half.session.recover(), true);
  await bounded(half.session.whenIdle(), 'half recover');
  assert.equal(lines(half.session).filter(line => line.changes.some(change => change.id === 'input:fix' && change.value.status === 'included')).length, 1);
  assert.equal(half.driver.calls, 1);

  const claimed = open(prefixLines(bytes, claimAt + 1));
  await untouched(claimed.session, claimed.driver);
  assert.equal(claimed.session.findInput('fix')?.delivery, 'included');
  assert.equal(userContents(claimed.session).filter(content => content === 'recover me').length, 1);
  const claimedRequests = requestIds(claimed.session).length;
  assert.equal(claimed.session.recover(), true);
  claimed.session.recover();
  await bounded(claimed.session.whenIdle(), 'claimed recover');
  assert.equal(userContents(claimed.session).filter(content => content === 'recover me').length, 1);
  assert.equal(lines(claimed.session).filter(line => line.changes.some(change => change.id === 'input:fix' && change.value.status === 'included')).length, 1);
  assert.equal(requestIds(claimed.session).length, claimedRequests + 1);
  assert.equal(claimed.driver.calls, 1);

  const afterCut = open(prefixLines(bytes, claimAt + 1));
  const lateSteer = await afterCut.session.submit('late-steer', 'after claim', { mode: 'steer' });
  assert.equal(afterCut.session.recover(), true);
  await bounded(lateSteer.wait(), 'post-claim steer');
  assert.equal(afterCut.driver.calls, 2);
  assert.ok(!afterCut.driver.requests[0].payload.messages.some(m => m.content === 'after claim'));
  assert.ok(afterCut.driver.requests[1].payload.messages.some(m => m.content === 'after claim'));

  const frozen = open(prefixLines(bytes, frozenAt + 1));
  await untouched(frozen.session, frozen.driver);
  assert.equal(frozen.session.journal.records.has(`request:${continuation}`), true);
  assert.equal(frozen.session.journal.records.has(`attempt:${continuation}:1`), false);
  const frozenRequests = requestIds(frozen.session);
  assert.equal(frozen.session.recover(), true);
  await bounded(frozen.session.whenIdle(), 'frozen recover');
  assert.deepEqual(requestIds(frozen.session), frozenRequests);
  assert.equal(frozen.session.journal.records.has(`attempt:${continuation}:1`), true);
  assert.equal(frozen.driver.calls, 1);
  assert.equal(frozen.driver.requests[0]?.payload.messages.some(message => message.content === 'recover me'), true);

  let allowExecute = false;
  const registered = open(prefixLines(bytes, registeredAt + 1), access => access.action !== 'execute' || allowExecute);
  await untouched(registered.session, registered.driver);
  assert.equal(registered.session.journal.records.get(`attempt:${continuation}:1`) && (registered.session.journal.records.get(`attempt:${continuation}:1`) as Recorded).status, 'pending');
  assert.throws(() => registered.session.recover(), error => isCode(error, 'forbidden', 403));
  assert.equal(hasResultUnknown(registered.session), false);
  assert.equal(registered.driver.calls, 0);
  allowExecute = true;
  assert.equal(registered.session.recover(), true);
  await bounded(registered.session.whenIdle(), 'registered recover');
  assert.equal(hasResultUnknown(registered.session), true);
  assert.equal(registered.driver.calls, 0);

  const storedDriver = new Script([text('after restored tools')]);
  const stored = space.openPrefix(prefixLines(bytes, candidatesAt + 1), storedDriver);
  const executed = runs.count;
  const storedRequests = requestIds(stored);
  assert.equal(storedDriver.calls, 0);
  await stored.submit('fix', 'ignored');
  assert.equal(storedDriver.calls, 0);
  assert.equal(callsOf(stored).length, 0);
  assert.equal(stored.recover(), true);
  await bounded(stored.whenIdle(), 'candidates recover');
  assert.equal(runs.count, executed + 2);
  assert.equal(storedDriver.calls, 1);
  assert.equal(requestIds(stored).length, storedRequests.length + 1);
  assert.equal(stored.journal.records.has(`request:${continuation}`), true);
  assert.deepEqual(callsOf(stored).map(item => [item.value.name, item.value.rawArguments]), [
    ['echo', JSON.stringify({ mark: 'a' })],
    ['echo', JSON.stringify({ mark: 'b' })],
  ]);
  const decision = stored.messages().messages.find(message => message.toolCalls !== undefined);
  assert.deepEqual(decision?.toolCalls?.map(item => [item.id, item.name]), [['provider-a', 'echo'], ['provider-b', 'echo']]);
});

test('capabilities: interactive exposes interruptInTurn and other channels reject the mode', async t => {
  const protocol = new Script([text('idle')]);
  const generation = defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.' });
  const workflow = defineWorkflowChannel({
    name: 'flow', version: '1',
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => ({ content }),
    advance: (_progress, ctx) => ctx.finish('done'),
  });
  const loop = defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 3_600_000,
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => ({ content }),
    advance: (_progress, ctx) => ctx.finish('done'),
  });
  const chat = workspace(t, { protocol, channels: [defineInteractiveChannel({ name: CHAT, version: '1', model: 'prov/text', instructions: PARENT }), generation, workflow, loop] });
  assert.equal(chat.session.view().capabilities.interruptInTurn, true);
  const gen = await chat.reopen(protocol, 'gen');
  assert.equal(gen.view().capabilities.interruptInTurn, false);
  await assert.rejects(gen.submit('x', 'body', { mode: 'interrupt', turnId: 'turn' }), error => isCode(error, 'unsupported-capability', 400));
  const flow = workspace(t, { protocol, channels: [workflow], channelName: 'flow' });
  assert.equal(flow.session.view().capabilities.interruptInTurn, false);
  const tick = workspace(t, { protocol, channels: [loop], channelName: 'tick' });
  assert.equal(tick.session.view().capabilities.interruptInTurn, false);
  await assert.rejects(
    chat.session.submit('who', 'body', { mode: 'interrupt', turnId: 'turn', submitter: { namespace: 'person', id: 'owner' } }),
    error => isCode(error, 'unsupported-capability', 400),
  );
});
