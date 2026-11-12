/** Model failure diagnostics: what a failure keeps and how it is published.

    A model failure has always kept its stable `code`; what the provider
    itself said about the failure used to be dropped at the dispatch
    boundary. The attempt record and the terminal that follows it now carry
    the one diagnostic a cause is allowed to expose — `{"upstream": {"type":
    "…"}}` — through `publicDiagnostics`, and nothing else: upstream prose is
    not reliably redactable, takes no part in the classification and is
    rejected whole. These cases drive the real dispatch entry points, so the
    shape is read back from the committed journal records instead of from an
    intermediate object.

    The public half is `Submission.wait()` and the input view: a failed
    terminal publishes the record's `details` and the retry classification
    derived from its code — never stored, so a vocabulary change cannot leave
    old records disagreeing with current classification.

    The other half is authority: the retained token cannot carry material, so
    a details block of exactly that shape asks no `read` question; prose
    beside it does, which is the shape a provider's `error.message` would
    have produced.

    Recovery is the last half: when the process dies between the attempt's
    own failure and the input terminal, the terminal is rebuilt from the
    attempt record, not from the exception that is gone. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineInteractiveChannel, defineTool, defineWorkflowChannel, ModelError } from '../src/index.js';
import type { Provider } from '../src/definitions/provider.js';
import type { WorkflowContext } from '../src/core/execution/workflow/context.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { publicDiagnostics } from '../src/core/model/attempt.js';
import { continuationState } from '../src/core/execution/compaction.js';
import { modelRetryable, submissionView } from '../src/core/surface/views.js';
import { runFrozenRound } from '../src/core/execution/workflow/round.js';
import type { WorkflowPort } from '../src/core/execution/workflow/port.js';
import type { Investigation } from '../src/core/execution/workflow/investigation.js';
import type { ToolChain } from '../src/core/tool/batch.js';
import type { Access, Session } from '../src/session/session.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { isJsonObject } from '../src/util/json.js';
import { makeInteractiveServer, makeServer, makeToolsServer, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const UPSTREAM = { upstream: { type: 'api_error' } };
/** The same block with the offending request body copied into `message`. */
const LEAKING = { upstream: { type: 'api_error', message: 'secret' } };
/** The transport's own probe of one response: private protocol state. */
const PRIVATE = { status: 200, code: 'x' };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const FETCH = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };
const REF = 'reference-1';

type Recorded = Record<string, unknown>;

/** One model error carrying the diagnostic this layer has to persist. */
function modelError(code: string, details?: unknown): ModelError {
  return new ModelError(code, false, 0, details as ModelError['details']);
}

/** One prepared dispatch failure per stream, without any protocol event. */
class Failing implements ProviderProtocol {
  calls = 0;
  private readonly failures: ModelError[];

  constructor(...failures: ModelError[]) {
    this.failures = failures;
  }

  async *stream(): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    const failure = this.failures.shift();
    assert.ok(failure !== undefined, 'unexpected extra dispatch');
    throw failure;
    yield { type: 'result', text: '', stop: 'stop' };
  }
}

/** A stream that ends without ever producing a result event. */
class Truncated implements ProviderProtocol {
  calls = 0;

  async *stream(): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    yield { type: 'delta', kind: 'text', text: 'partial' };
  }
}

/** A stream that reports nothing and waits for its deadline. */
class Hanging implements ProviderProtocol {
  calls = 0;

  async *stream(_request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    await new Promise<void>(resolve => {
      if (signal.aborted) resolve();
      else signal.addEventListener('abort', () => resolve(), { once: true });
    });
    yield { type: 'result', text: 'late', stop: 'stop' };
  }
}

type Space = { dataDir: string; servers: AgentServer[]; track(server: AgentServer): AgentServer };

function volume(t: TestContext): Space {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-diagnostics-'));
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { dataDir, servers, track: server => { servers.push(server); return server; } };
}

/** One workflow channel whose whole advance is a direct sample under one key. */
function workflowServer(space: Space, protocol: ProviderProtocol): AgentServer {
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => JSON.parse(content) as unknown,
    advance: async (_progress, context: WorkflowContext) => { await context.request('probe', 'ask', 'material'); },
  });
  return space.track(createAgentServer({
    dataDir: space.dataDir, channels: [channel], providers: [PROVIDER],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer);
}

function interactiveSession(server: AgentServer): Session {
  return server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
}

function generationSession(server: AgentServer): Session {
  return server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
}

function failedAttemptOf(records: ReadonlyMap<string, unknown>): Recorded {
  const found = [...records].filter(([id, value]) => id.startsWith('attempt:') && isJsonObject(value) && value.status === 'failed');
  assert.equal(found.length, 1, 'exactly one failed attempt belongs to this input');
  return found[0][1] as Recorded;
}

function terminal(session: Session, requestId: string): Recorded {
  const value = session.journal.records.get(`input:${requestId}`);
  assert.ok(isJsonObject(value), `input:${requestId}`);
  return value as Recorded;
}

function turnOf(session: Session, requestId: string): Recorded {
  const input = terminal(session, requestId);
  const value = session.journal.records.get(`turn:${String(input.turnId)}`);
  assert.ok(isJsonObject(value), 'the input has a turn');
  return value as Recorded;
}

test('publicDiagnostics accepts exactly one upstream token and nothing else', () => {
  assert.deepEqual(publicDiagnostics(UPSTREAM), UPSTREAM);
  assert.deepEqual(publicDiagnostics(publicDiagnostics(UPSTREAM)), UPSTREAM);
  // Every other shape is rejected whole: prose, extra fields, an empty block,
  // a token that is not a code, and the transport's private observation.
  for (const rejected of [
    LEAKING,
    { upstream: { type: 'api_error', truncated: true } },
    { upstream: { message: 'secret' } },
    { upstream: {} },
    { upstream: 'api_error' },
    { upstream: { type: '' } },
    { upstream: { type: 'has space' } },
    { upstream: { type: 'x'.repeat(65) } },
    { upstream: { type: 42 } },
    { upstream: { type: 'api_error' }, constraint: 'material-read' },
    PRIVATE,
    {},
    null,
    undefined,
    'api_error',
  ]) {
    assert.equal(publicDiagnostics(rejected), undefined, JSON.stringify(rejected));
  }
});

test('modelRetryable answers for every model code and no other failure', () => {
  for (const code of ['transport', 'rate-limit', 'incomplete-stream']) {
    assert.equal(modelRetryable(code), true, code);
  }
  for (const code of ['context-overflow', 'context-budget', 'model-auth', 'invalid-request',
    'invalid-stream', 'invalid-usage', 'unsupported-finish-reason', 'protocol-closed',
    'model-error', 'model-output-too-large', 'model-stream-too-large']) {
    assert.equal(modelRetryable(code), false, code);
  }
  // Not a verdict on the model request: no classification at all.
  for (const code of ['deadline', 'model-limit', 'model-call-limit', 'tool-limit', 'tool-call-limit',
    'result-unknown', 'stop-unknown', 'unexpected-tool-call', 'invalid-arguments', 'tool-error',
    'forbidden', 'authorization-unavailable', 'conversation-forbidden', 'target-finished',
    'wait-deadlock', 'delegation-capacity', 'corrupt-session', 'storage-failed', 'internal-error']) {
    assert.equal(modelRetryable(code), undefined, code);
  }
});

test('the public table answers every code the protocol layer raises', () => {
  // Derived from the protocol layer's own `(code, retryable)` mapping instead
  // of restating it: a literal `ModelError('…')` or a token-table row is a
  // code this SDK can reach, and none may be left without a public verdict.
  const source = join(import.meta.dirname, '../../src/llm');
  const files = readdirSync(source).filter(name => name.endsWith('.ts'));
  assert.ok(files.length > 0, source);
  const verdicts = new Map<string, boolean>();
  const place = (code: string, retryable: boolean): void => {
    const seen = verdicts.get(code);
    assert.ok(seen === undefined || seen === retryable, `${code} classified both ${seen} and ${retryable}`);
    verdicts.set(code, retryable);
  };
  for (const name of files) {
    const text = readFileSync(join(source, name), 'utf8');
    for (const match of text.matchAll(/new ModelError\(\s*'([a-z-]+)'\s*(?:,\s*(true|false))?\s*[,)]/g)) {
      place(match[1], match[2] === 'true');
    }
    for (const match of text.matchAll(/\[\s*\[[^\]]*\]\s*,\s*'([a-z-]+)'\s*,\s*(true|false)\s*\]/g)) {
      place(match[1], match[2] === 'true');
    }
  }
  // A scan that stopped seeing the package must fail here rather than report
  // "no drift"; `incomplete-stream` is a literal-only code, `rate-limit` a row.
  assert.ok(verdicts.has('incomplete-stream') && verdicts.has('rate-limit'), [...verdicts.keys()].join(','));
  for (const [code, retryable] of verdicts) {
    assert.equal(modelRetryable(code), retryable, code);
  }
});

test('a diagnosed generation failure keeps one diagnostic on both records', async t => {
  for (const [code, retryable] of [['model-error', false], ['transport', true], ['rate-limit', true]] as const) {
    const space = volume(t);
    const protocol = new Failing(modelError(code, UPSTREAM));
    const session = generationSession(space.track(makeServer(space.dataDir, protocol)));
    const submission = await session.submit('r1', 'hi');

    assert.deepEqual(await submission.wait(), { status: 'failed', code, details: UPSTREAM, retryable });
    const records = session.journal.records;
    assert.deepEqual(failedAttemptOf(records).error, { code, details: UPSTREAM });
    assert.deepEqual(terminal(session, 'r1').details, UPSTREAM);
    assert.deepEqual(session.findInput('r1')?.error, { code, message: code, details: UPSTREAM });
    assert.equal(protocol.calls, 1);
  }
});

test('an interactive failure keeps the diagnostic on the turn and its view', async t => {
  const space = volume(t);
  const protocol = new Failing(modelError('model-error', UPSTREAM));
  const session = interactiveSession(space.track(makeInteractiveServer(space.dataDir, protocol)));
  const submission = await session.submit('r1', 'hello');

  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'model-error', details: UPSTREAM, retryable: false });
  const records = session.journal.records;
  const attempt = failedAttemptOf(records);
  assert.deepEqual(attempt.error, { code: 'model-error', details: UPSTREAM });
  const turn = turnOf(session, 'r1');
  assert.equal(turn.status, 'failed');
  assert.deepEqual(turn.details, (attempt.error as Recorded).details);
  assert.deepEqual(session.findInput('r1')?.error, { code: 'model-error', message: 'model-error', details: UPSTREAM });
  assert.equal(protocol.calls, 1);
});

test('a failed workflow sample carries its diagnostic across the layer change', async t => {
  const space = volume(t);
  const protocol = new Failing(modelError('model-error', UPSTREAM));
  const server = workflowServer(space, protocol);
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', '{"q":"q"}');

  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'model-error', details: UPSTREAM, retryable: false });
  const records = session.journal.records;
  assert.deepEqual(failedAttemptOf(records).error, { code: 'model-error', details: UPSTREAM });
  assert.deepEqual(terminal(session, 'r1').details, UPSTREAM);
  assert.deepEqual(session.findInput('r1')?.error, { code: 'model-error', message: 'model-error', details: UPSTREAM });
  assert.equal(protocol.calls, 1);
});

test('a failure without a diagnostic still names its retry class', async t => {
  const cases: { code: string; retryable: boolean; protocol: ProviderProtocol }[] = [
    { code: 'model-output-too-large', retryable: false, protocol: new Failing(modelError('model-output-too-large')) },
    { code: 'invalid-stream', retryable: false, protocol: new Truncated() },
    { code: 'incomplete-stream', retryable: true, protocol: new Failing(modelError('incomplete-stream')) },
  ];
  for (const { code, retryable, protocol } of cases) {
    const space = volume(t);
    const session = generationSession(space.track(makeServer(space.dataDir, protocol)));
    const result = await (await session.submit('r1', 'hi')).wait();

    assert.deepEqual(result, { status: 'failed', code, retryable }, code);
    assert.equal('details' in (failedAttemptOf(session.journal.records) as { error: Recorded }).error, false, code);
    assert.equal('details' in terminal(session, 'r1'), false, code);
  }
});

test('a non-model failure names neither a diagnostic nor a retry class', async t => {
  const deadlineSpace = volume(t);
  const deadline = generationSession(deadlineSpace.track(makeServer(deadlineSpace.dataDir, new Hanging(), { limits: { timeoutMs: 20 } })));
  assert.deepEqual(await (await deadline.submit('r1', 'hi')).wait(), { status: 'failed', code: 'deadline' });

  const deniedSpace = volume(t);
  const denied = generationSession(deniedSpace.track(makeServer(deniedSpace.dataDir, new Failing(modelError('model-error', UPSTREAM)), {
    authorize: access => access.action !== 'execute',
  })));
  assert.deepEqual(await (await denied.submit('r1', 'hi')).wait(), { status: 'failed', code: 'forbidden' });

  // A replay of a non-model terminal keeps its old shape at both surfaces.
  for (const code of ['storage-failed', 'corrupt-session', 'authorization-unavailable']) {
    assert.deepEqual(submissionView({ requestId: 'r1', status: 'failed', code }), { status: 'failed', code }, code);
  }
});

test('private transport details never reach a record', async t => {
  for (const details of [PRIVATE, LEAKING]) {
    const space = volume(t);
    const session = generationSession(space.track(makeServer(space.dataDir, new Failing(modelError('model-error', details)))));
    const result = await (await session.submit('r1', 'hi')).wait();

    assert.deepEqual(result, { status: 'failed', code: 'model-error', retryable: false });
    assert.equal('details' in terminal(session, 'r1'), false);
    assert.equal(JSON.stringify([...session.journal.records]).includes('secret'), false);
  }
});

test('continuationState replays the diagnostic the attempt record kept', () => {
  const records = new Map<string, unknown>([
    [`attempt:${REF}:1`, { number: 1, status: 'failed', error: { code: 'model-error', details: UPSTREAM }, finishedAt: 't' }],
  ]);
  assert.deepEqual(continuationState(records, REF).cause, { code: 'model-error', details: UPSTREAM });
  // The same gate that let it in lets it out: prose is not replayed either.
  records.set(`attempt:${REF}:1`, { number: 1, status: 'failed', error: { code: 'model-error', details: LEAKING }, finishedAt: 't' });
  assert.deepEqual(continuationState(records, REF).cause, { code: 'model-error' });
  // A crash's own stop-unknown is not a verdict: the send is repeated.
  records.set(`attempt:${REF}:1`, { number: 1, status: 'failed', error: { code: 'stop-unknown' }, finishedAt: 't' });
  assert.equal(continuationState(records, REF).cause, null);
});

test('recovery settles from the attempt record without sending again', async () => {
  const records = new Map<string, unknown>([
    [`request:${REF}`, {
      owner: { submissionId: 'r1', conversationKey: 'conversation', turnId: 't1' },
      origin: 'investigation', purpose: 'answer', frozenAt: 't', model: 'prov/text', wireModel: 'text',
      maxOutputTokens: 256, messages: [],
    }],
    [`attempt:${REF}:1`, { number: 1, status: 'failed', error: { code: 'model-error', details: UPSTREAM }, finishedAt: 't' }],
  ]);
  const protocol = new Failing();
  const settled: [string, unknown][] = [];
  const port = {
    requestId: 'r1',
    signal: new AbortController().signal,
    records,
    channel: { kind: 'workflow', limits: {} },
    deadline: () => undefined,
    settled: () => false,
    readContext: () => ({
      historySource: { branchId: 'b', head: 'h', untilCommit: 1, conversationKey: 'conversation', conversationId: 'main' },
      records, original: [], messages: [], compaction: null, untilCommit: 1, recheck: () => undefined,
    }),
    fail: (code: string, details?: unknown) => { settled.push([code, details]); },
    block: (code: string) => { settled.push([code, undefined]); },
    protocol,
  } as unknown as WorkflowPort;
  const carrier = { conversation: { key: 'conversation', conversationId: 'main', turnId: 't1' }, messages: [] } as unknown as Investigation;
  const position = { requestRef: REF, record: records.get(`request:${REF}`) as FrozenRequest };

  assert.equal(await runFrozenRound(port, carrier, {} as ToolChain, position), false);
  assert.deepEqual(settled, [['model-error', UPSTREAM]]);
  assert.equal(protocol.calls, 0);
});

test('a cold open replays the failed terminal without sending again', async t => {
  const space = volume(t);
  const protocol = new Failing(modelError('model-error', UPSTREAM));
  const server = space.track(makeServer(space.dataDir, protocol));
  const session = generationSession(server);
  const sessionId = session.sessionId;
  const hot = await (await session.submit('r1', 'hi')).wait();
  const hotInput = session.findInput('r1');
  assert.equal(protocol.calls, 1);
  // The data volume is owned by the service for its lifetime, so a second
  // assembly may only take it after this one closed.
  await server.close();

  const resent = new Failing();
  const restored = space.track(makeServer(space.dataDir, resent)).openSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.deepEqual(await (await restored.submit('r1', 'hi')).wait(), hot);
  assert.deepEqual(restored.findInput('r1'), hotInput);
  assert.equal(resent.calls, 0);
});

/** One tool-using turn, held before its second round so a record can be written. */
class Gated implements ProviderProtocol {
  calls = 0;
  readonly second = Promise.withResolvers<void>();
  readonly release = Promise.withResolvers<void>();

  async *stream(): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    if (this.calls === 1) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'call-1', name: 'fetch', arguments: '{"q":"work"}' }] };
      return;
    }
    this.second.resolve();
    await this.release.promise;
    yield { type: 'result', text: 'answer', stop: 'stop' };
  }
}

/** One open interactive turn whose committed history already produced material. */
async function openTurn(t: TestContext, authorize: (access: Access) => boolean): Promise<{ session: Session; protocol: Gated }> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-diagnostics-'));
  const protocol = new Gated();
  const servers: AgentServer[] = [];
  t.after(async () => {
    // A failed assertion must not leave the held round to a close that waits
    // for its stop bound, so the release runs before the close does.
    protocol.release.resolve();
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const tool = defineTool({
    name: 'fetch', description: 'Material.', parameters: FETCH, sources: ['original-source'],
    execute: () => ({ secret: true }),
  });
  const server = makeToolsServer(dataDir, protocol, { tools: [tool], channelTools: ['fetch'], authorize });
  servers.push(server);
  const session = interactiveSession(server);
  await session.submit('r1', 'go');
  await protocol.second.promise;
  return { session, protocol };
}

/** Commit this diagnostic on the input's own still-running turn. */
function failTurn(session: Session, details: Recorded): void {
  const turn = turnOf(session, 'r1');
  session.appendBusiness([{ id: `turn:${String(turn.turnId)}`, value: { ...turn, status: 'failed', code: 'model-error', details } }]);
}

test('a token-only diagnostic asks no material question', async t => {
  const reads: Access[] = [];
  const guard = { denyMaterial: false };
  const { session, protocol } = await openTurn(t, access => {
    reads.push(access);
    return !(guard.denyMaterial && access.action === 'read' && access.sources?.includes('original-source') === true);
  });
  failTurn(session, UPSTREAM);
  reads.length = 0;
  // From here a material question can only come from this read.
  guard.denyMaterial = true;

  const view = session.findInput('r1');

  assert.deepEqual(view?.error, { code: 'model-error', message: 'model-error', details: UPSTREAM });
  assert.ok(reads.length > 0, 'the metadata read still happened');
  assert.ok(reads.every(access => (access.sources ?? []).length === 0), JSON.stringify(reads));
  protocol.release.resolve();
  await session.whenIdle();
});

test('prose or another detail key still asks the material question', async t => {
  for (const details of [
    LEAKING,
    { upstream: { type: 'api_error' }, constraint: 'material-read' },
  ]) {
    const reads: Access[] = [];
    const guard = { denyMaterial: false };
    const { session, protocol } = await openTurn(t, access => {
      reads.push(access);
      // The turn's own producer reads stay allowed; only the question this
      // test is about — the input view's material closure — is refused, so
      // the denial is the one under test and not a broken tool batch.
      return !(guard.denyMaterial && access.action === 'read' && access.sources?.includes('original-source') === true);
    });
    failTurn(session, details);
    reads.length = 0;
    guard.denyMaterial = true;

    assert.throws(() => session.findInput('r1'), (error: unknown) => (error as { code?: string }).code === 'forbidden');
    assert.ok(reads.some(access => access.action === 'read' && access.sources?.includes('original-source')), JSON.stringify(reads));
    protocol.release.resolve();
    await session.whenIdle();
  }
});

test('a successful terminal has neither field', async t => {
  const space = volume(t);
  const session = interactiveSession(space.track(makeInteractiveServer(space.dataDir, new ScriptedProtocol([{ text: 'answer' }]))));
  const result = await (await session.submit('r1', 'hello')).wait();

  assert.deepEqual(result, { status: 'completed', output: 'answer' });
});
