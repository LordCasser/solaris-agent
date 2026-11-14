/** S7 invocation revocation: original work cannot advance a later phase/input. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineLoopChannel, defineTool, defineWorkflowChannel, ModelError, ServiceError } from '../src/index.js';
import { clock, useClock } from '../src/util/time.js';
import { isJsonObject } from '../src/util/json.js';
import { artifactsDirOf } from '../src/core/tool/evidence.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import type { WorkflowContext } from '../src/index.js';
import type { Session, Authorize } from '../src/session/session.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { WorkflowInvocation } from '../src/core/execution/workflow/context.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
type Advance = (progress: { saved: Record<string, unknown> }, ctx: WorkflowContext) => void | Promise<void>;

function event(name: string, args: unknown): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: `provider_${name}`, name, arguments: JSON.stringify(args) }] };
}
function start(t: TestContext, protocol: ProviderProtocol, advance: Advance, options: { kind?: 'workflow' | 'loop'; tools?: ToolDefinition[]; authorize?: Authorize; timeoutMs?: number; delegation?: boolean; compact?: boolean } = {}) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-invocation-'));
  const declaration = {
    name: 'flow', version: '1', initial: (content: string) => content, advance,
    ...(options.delegation ? { delegation: { maxGeneration: 2, maxChildren: 2, targets: { child: { model: 'prov/text', instructions: 'Child.', end: END } } } } : {}),
    execute: { configurations: {
      probe: { model: 'prov/text', instructions: 'Probe.', end: END, tools: (options.tools ?? []).map(tool => tool.name) },
      ask: { model: 'prov/text', instructions: 'Ask.' },
    } },
  };
  const channel = options.kind === 'loop' ? defineLoopChannel({ ...declaration, intervalMs: 3_600_000, limits: { timeoutMs: options.timeoutMs ?? 60_000 } }) : defineWorkflowChannel(declaration);
  const server = createAgentServer({ dataDir, channels: [channel], providers: [options.compact ? { ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] } : PROVIDER], registeredTools: options.tools, authorize: options.authorize ?? (() => true), resolveCredential: () => 'secret', protocol }) as AgentServer;
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { server, session: server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL }) };
}
/** Hang watchdog only: rejects a stuck wait. It is not a product latency bound;
    terminal-status assertions stay unchanged. The deadline variant polls with
    setImmediate while two investigations start, which a saturated machine can
    stretch past any short bound, so this stays deliberately generous. */
const HANG_WATCHDOG_MS = 60_000;

async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try { return await Promise.race([promise, new Promise<never>((_resolve, reject) => { timer = setTimeout(() => reject(new Error('operation timed out')), HANG_WATCHDOG_MS); })]); }
  finally { clearTimeout(timer); }
}
async function until(predicate: () => boolean): Promise<void> {
  await bounded((async () => { while (!predicate()) await new Promise<void>(resolve => setImmediate(resolve)); })());
}
function bytes(session: Session): string { return readFileSync(session.journal.path, 'utf8'); }

for (const kind of ['workflow', 'loop'] as const) {
  test(`${kind} advance returning after save with a detached investigation fails before any next phase`, async t => {
    const gate = Promise.withResolvers<void>();
    t.after(() => gate.resolve());
    let phases = 0;
    let detached: Promise<unknown> | undefined;
    const protocol: ProviderProtocol = { async *stream() { await gate.promise; yield event('end', { answer: 'late' }); } };
    const { session } = start(t, protocol, (_progress, ctx) => {
      phases += 1;
      if (phases === 1) {
        ctx.save({ phase: 1 });
        detached = ctx.investigate('K2', 'probe', 'K2');
        void detached.catch(() => undefined);
      } else ctx.finish({ wronglyAdvanced: true });
    }, { kind });
    const result = await bounded((await session.submit('r1', 'question')).wait());
    gate.resolve();
    if (detached !== undefined) await bounded(Promise.allSettled([detached]));
    assert.deepEqual(result, { status: 'failed', code: 'invalid-workflow-call' });
    assert.equal(phases, 1);
    assert.deepEqual(session.workflow?.record().saved, { 1: { phase: 1 } });
    assert.notEqual(session.workflow?.record().investigations.K2.status, 'completed');
  });
}

for (const kind of ['workflow', 'loop'] as const) {
  for (const count of [2, 4]) {
    test(`${kind} ${count} investigations all enter before reverse release and retain ordered results`, async t => {
      const gates = Array.from({ length: count }, () => Promise.withResolvers<void>());
      t.after(() => gates.forEach(gate => gate.resolve()));
      const entered: number[] = [];
      const finished: number[] = [];
      const protocol: ProviderProtocol = { async *stream(request) {
        const at = Number(request.payload.messages[1].content);
        entered.push(at);
        await gates[at].promise;
        yield event('end', { answer: String(at) });
      } };
      const { session } = start(t, protocol, async (_progress, ctx) => {
        const results = await Promise.all(gates.map(async (_gate, at) => { const value = await ctx.investigate(`k${at}`, 'probe', String(at)); finished.push(at); return value; }));
        ctx.finish(results);
      }, { kind });
      const submission = await session.submit('r1', 'question');
      await until(() => entered.length === count);
      assert.deepEqual(entered, gates.map((_gate, at) => at));
      assert.equal(finished.length, 0);
      for (let at = count - 1; at >= 0; at -= 1) { gates[at].resolve(); await until(() => finished.includes(at)); }
      assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: gates.map((_gate, at) => ({ answer: String(at) })) });
      assert.deepEqual(finished, gates.map((_gate, at) => count - at - 1));
      assert.equal(new Set(Object.values(session.workflow!.record().investigations).map(entry => entry.conversationKey)).size, count);
      assert.ok(Object.values(session.workflow!.record().investigations).every(entry => entry.status === 'completed'));
    });
  }
}

for (const failure of ['failed', 'unknown'] as const) {
  test(`Promise.all ${failure} revokes a held sibling and consumes its late provider result`, async t => {
    const gate = Promise.withResolvers<void>();
    const entered = Promise.withResolvers<void>();
    t.after(() => gate.resolve());
    const signals: AbortSignal[] = [];
    let calls = 0;
    const protocol: ProviderProtocol = { async *stream(request, signal) {
      calls += 1;
      const key = request.payload.messages[1].content;
      if (key === 'held') { signals.push(signal); entered.resolve(); await gate.promise; yield event('end', { answer: 'late' }); }
      else { await entered.promise; if (failure === 'failed') throw new ModelError('transport'); yield event('end', { answer: 'unknown' }); }
    } };
    const { session } = start(t, protocol, async (_progress, ctx) => {
      await Promise.all([ctx.investigate('held', 'probe', 'held'), ctx.investigate('failed', 'probe', 'failed')]);
      ctx.finish({ wrong: true });
    }, { authorize: access => access.tool?.name === 'end' && isJsonObject(access.tool.arguments) && access.tool.arguments.answer === 'unknown' ? undefined : true });
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), failure === 'failed' ? { status: 'failed', code: 'transport', retryable: true } : { status: 'blocked', code: 'authorization-unavailable' });
    assert.equal(signals[0].aborted, true);
    const before = bytes(session);
    gate.resolve();
    await new Promise<void>(resolve => setImmediate(resolve));
    assert.equal(bytes(session), before);
    assert.equal(calls, 2);
    assert.ok(!Object.values(session.workflow!.record().investigations).some(entry => entry.status === 'completed'));
    assert.ok(![...session.journal.records].some(([id, value]) => id.startsWith('attempt:') && isJsonObject(value) && value.status === 'pending'));
  });
}

for (const kind of ['workflow', 'loop'] as const) {
  test(`${kind} a detached direct sample and old context cannot revive in the next phase`, async t => {
    const gate = Promise.withResolvers<void>();
    const entered = Promise.withResolvers<void>();
    const phaseTwo = Promise.withResolvers<void>();
    const done = Promise.withResolvers<void>();
    t.after(() => { gate.resolve(); done.resolve(); });
    let first: WorkflowContext;
    let oldSample: Promise<unknown>;
    let oldSignal: AbortSignal;
    let calls = 0;
    const protocol: ProviderProtocol = { async *stream(_request, signal) { calls += 1; oldSignal = signal; entered.resolve(); await gate.promise; yield { type: 'result', text: 'late', stop: 'stop' }; } };
    const { session } = start(t, protocol, async (progress, ctx) => {
      if (progress.saved['1'] === undefined) {
        first = ctx;
        oldSample = ctx.request('old', 'ask', 'material');
        await entered.promise;
        ctx.save({ phase: 1 });
      } else {
        phaseTwo.resolve();
        await done.promise;
        ctx.finish({ current: true });
      }
    }, { kind });
    const submission = await session.submit('r1', 'question');
    await bounded(phaseTwo.promise);
    assert.equal(oldSignal!.aborted, true);
    assert.equal((first! as WorkflowInvocation).changed, true);
    await assert.rejects(first!.request('new', 'ask'), { code: 'invalid-workflow-call' });
    await assert.rejects(first!.investigate('new', 'probe'), { code: 'invalid-workflow-call' });
    const before = bytes(session);
    gate.resolve();
    await bounded(Promise.allSettled([oldSample!]));
    await new Promise<void>(resolve => setImmediate(resolve));
    assert.equal(bytes(session), before);
    assert.equal(session.workflow!.record().requests.old, undefined);
    assert.equal(calls, 1);
    done.resolve();
    assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: { current: true } });
  });
}

for (const stop of ['cancel', 'close', 'deadline'] as const) {
  test(`host own await ends finitely on ${stop} and aborts every held invocation attempt`, async t => {
    const host = Promise.withResolvers<void>();
    const provider = Promise.withResolvers<void>();
    t.after(() => { host.resolve(); provider.resolve(); });
    const signals: AbortSignal[] = [];
    let context: WorkflowContext;
    let detached: Promise<unknown>[] = [];
    const protocol: ProviderProtocol = { async *stream(_request, signal) { signals.push(signal); await provider.promise; yield event('end', { answer: 'late' }); } };
    const { session, server } = start(t, protocol, async (_progress, ctx) => {
      context = ctx;
      detached = [ctx.investigate('a', 'probe'), ctx.investigate('b', 'probe')];
      await host.promise;
      ctx.save({ late: true });
    // The deadline variant must reach its deadline *after* both investigations
    // have started, otherwise `until(signals.length === 2)` races the deadline
    // and can never finish on a loaded machine. What this asserts is the
    // terminal status, not that the deadline fires at 150ms.
    }, { kind: stop === 'deadline' ? 'loop' : 'workflow', timeoutMs: 1_500 });
    const submission = await session.submit('r1', 'question');
    await until(() => signals.length === 2);
    if (stop === 'cancel') await bounded(session.cancel());
    else if (stop === 'close') await bounded(server.close());
    assert.deepEqual(await bounded(submission.wait()), stop === 'cancel' ? { status: 'cancelled' } : { status: 'failed', code: stop === 'close' ? 'stop-unknown' : 'deadline' });
    assert.ok(signals.every(signal => signal.aborted));
    const before = bytes(session);
    host.resolve(); provider.resolve();
    await bounded(Promise.allSettled(detached));
    await new Promise<void>(resolve => setImmediate(resolve));
    assert.equal(bytes(session), before);
    assert.deepEqual(session.workflow!.record().saved, {});
    assert.equal((context! as WorkflowInvocation).changed, false);
  });
}

test('safe stopped batch keeps large raw and independently amplified prepared metadata by their original references', async t => {
  const gate = Promise.withResolvers<void>();
  const entered = Promise.withResolvers<void>();
  const returned = Promise.withResolvers<void>();
  t.after(() => gate.resolve());
  const rawValue = { blob: 'raw-input-'.repeat(36_000) };
  const preparedValue = { blob: 'prepared-input-'.repeat(37_000) };
  const raw = JSON.stringify(rawValue);
  let executions = 0;
  let parses = 0;
  const tool = defineTool({ name: 'work', description: 'Work.', replay: 'safe', parameters: { type: 'object', properties: { blob: { type: 'string' } } }, parse: () => { parses += 1; return preparedValue; }, execute: async args => {
    executions += 1;
    assert.deepEqual(args, preparedValue);
    (args as { blob: string }).blob = 'mutated-after-dispatch'.repeat(20_000);
    entered.resolve();
    await gate.promise;
    returned.resolve();
    return { lateResult: 'result-evidence-'.repeat(2000) };
  } });
  let requests = 0;
  const protocol: ProviderProtocol = { async *stream() { requests += 1; yield { type: 'result', text: '', stop: 'tools', toolCalls: [0, 1].map(at => ({ id: `work_${at}`, name: 'work', arguments: raw })) }; } };
  const { session, server } = start(t, protocol, async (_progress, ctx) => {
    void ctx.investigate('k', 'probe');
    await entered.promise;
    const marked = [...session.journal.records].filter(([id]) => id.startsWith('call:')).map(([, value]) => value as { status: string; prepared: unknown; dispatchStarted?: boolean });
    assert.equal(marked.length, 2, 'entering execute persists the safe dispatch and its unentered sibling');
    assert.equal(marked[0].status, 'running');
    assert.ok(isJsonObject(marked[0].prepared) && typeof marked[0].prepared.preparedRef === 'string');
    assert.equal(marked[1].dispatchStarted, false);
    assert.equal(marked[1].prepared, null);
    // Normal return closes this invocation while execute deliberately ignores abort.
  }, { tools: [tool] });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: 'invalid-workflow-call' });
  assert.equal(executions, 1);
  assert.equal(parses, 1, 'cleanup never prepares the undispatched sibling');
  const calls = [...session.journal.records].filter(([id]) => id.startsWith('call:')).map(([, value]) => value as { callRef: string; rawArguments: string; prepared: unknown; status: string; error?: { code: string }; evidence?: unknown });
  assert.equal(calls.length, 2, 'legal large metadata must not turn cleanup into a rejected Journal row');
  assert.deepEqual(calls.map(call => [call.status, call.error?.code]), [['failed', 'result-unknown'], ['not-executed', 'cancelled']]);
  assert.ok(calls.every(call => call.evidence === undefined));
  const rawMarker = JSON.parse(calls[0].rawArguments) as { argumentsRef: string; bytes: number };
  assert.match(rawMarker.argumentsRef, /^[a-f0-9]{64}$/);
  assert.equal(calls[1].rawArguments, calls[0].rawArguments);
  assert.ok(isJsonObject(calls[0].prepared) && typeof calls[0].prepared.preparedRef === 'string');
  assert.equal(calls[1].prepared, null);
  const history = [...session.journal.records].filter(([id]) => id.startsWith('message:')).map(([, value]) => value as { role: string; index: number; toolCalls?: { arguments: string }[] });
  assert.deepEqual(history.map(message => [message.index, message.role]), [[0, 'system'], [1, 'user'], [2, 'assistant'], [3, 'tool'], [4, 'tool']]);
  assert.ok(history[2].toolCalls!.every(call => call.arguments === calls[0].rawArguments));
  const rows = bytes(session).trimEnd().split('\n').map(line => JSON.parse(line) as { changes: { id: string; value?: { role?: string } }[] });
  const touched = rows.filter(row => row.changes.some(change => change.id === `call:${calls[0].callRef}`));
  assert.equal(touched.length, 2, 'entry commits the running mark; revocation commits the terminal');
  assert.equal(touched[0].changes.filter(change => change.id.startsWith('message:') && change.value?.role === 'assistant').length, 1);
  assert.equal(touched[1].changes.filter(change => change.id.startsWith('message:') && change.value?.role === 'tool').length, 2, 'revocation pairs both receipts without rewriting the declaration');
  const artifactsDir = artifactsDirOf(session.journal.path);
  const artifacts = readdirSync(artifactsDir);
  const values = artifacts.map(file => JSON.parse(readFileSync(join(artifactsDir, file), 'utf8')) as unknown);
  assert.equal(artifacts.length, 2, 'only original raw and prepared metadata artifacts exist');
  assert.equal(values.filter(value => value === raw).length, 1);
  assert.equal(values.filter(value => isJsonObject(value) && value.blob === preparedValue.blob).length, 1);
  const before = bytes(session);
  assert.equal(before.includes(rawValue.blob), false);
  assert.equal(before.includes(preparedValue.blob), false);
  gate.resolve();
  await bounded(returned.promise);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal(bytes(session), before);
  assert.deepEqual(readdirSync(artifactsDir), artifacts);
  assert.equal(requests, 1);
  await server.close();
  const cold = createAgentServer({ dataDir: dirname(dirname(session.journal.path)), channels: [session.channel], providers: [PROVIDER], registeredTools: [tool], authorize: () => true, resolveCredential: () => 'secret', protocol }) as AgentServer;
  t.after(() => cold.close());
  assert.equal(cold.createSession({ channel: 'flow', sessionId: session.sessionId, principal: PRINCIPAL }).view().status, 'failed');
  assert.equal(requests, 1);
});

test('cleanup metadata snapshot failure never marks a safe call as entered', async t => {
  let context: WorkflowContext;
  let executions = 0;
  const tool = defineTool({ name: 'work', description: 'Work.', replay: 'safe', parameters: { type: 'object' }, execute: () => { executions += 1; return 'wrong'; } });
  const protocol: ProviderProtocol = { async *stream() { yield event('work', {}); } };
  const { session } = start(t, protocol, async (_progress, ctx) => { context = ctx; await ctx.investigate('k', 'probe'); }, { tools: [tool], authorize: access => {
    if (access.action === 'execute' && access.tool?.name === 'work' && isJsonObject(access.tool.arguments)) Object.defineProperty(access.tool.arguments, 'toJSON', { value: () => { (context as WorkflowInvocation).close(); throw new Error('input snapshot failed'); } });
    return true;
  } });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: 'invalid-workflow-call' });
  assert.equal(executions, 0);
  assert.ok(![...session.journal.records.keys()].some(id => id.startsWith('call:')));
  const messages = [...session.journal.records].filter(([id]) => id.startsWith('message:')).map(([, value]) => value as { role: string });
  assert.deepEqual(messages.map(message => message.role), ['system', 'user']);
});

test('cleanup reuses an unsafe call original persisted preparedRef without rematerializing mutated arguments', async t => {
  const gate = Promise.withResolvers<void>();
  const entered = Promise.withResolvers<void>();
  t.after(() => gate.resolve());
  const input = { blob: 'original-prepared-'.repeat(20_000) };
  let snapshot: unknown;
  const tool = defineTool({ name: 'work', description: 'Work.', replay: 'unsafe', parameters: { type: 'object', properties: { blob: { type: 'string' } } }, execute: async args => {
    const record = [...session.journal.records].find(([id]) => id.startsWith('call:'))![1] as { prepared: unknown };
    snapshot = structuredClone(record.prepared);
    (args as { blob: string }).blob = 'mutated-after-dispatch'.repeat(20_000);
    entered.resolve();
    await gate.promise;
    return 'late';
  } });
  const protocol: ProviderProtocol = { async *stream() { yield event('work', input); } };
  const { session } = start(t, protocol, async (_progress, ctx) => { void ctx.investigate('k', 'probe'); await entered.promise; }, { tools: [tool] });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: 'invalid-workflow-call' });
  const record = [...session.journal.records].find(([id]) => id.startsWith('call:'))![1] as { prepared: unknown; rawArguments: string; status: string };
  assert.equal(record.status, 'failed');
  assert.deepEqual(record.prepared, snapshot);
  assert.ok(isJsonObject(snapshot) && typeof snapshot.preparedRef === 'string');
  assert.match(record.rawArguments, /argumentsRef/);
  assert.equal(readdirSync(artifactsDirOf(session.journal.path)).length, 2, 'raw/prepared each remain one original artifact');
  gate.resolve();
});

for (const rejectCleanup of [false, true]) {
  test(`safe execute already entered is finitely paired after invocation failure${rejectCleanup ? ' unless the dispatch mark itself is rejected' : ', with undeclared sibling unexecuted and cold replay intact'}`, async t => {
    const gate = Promise.withResolvers<void>();
    const entered = Promise.withResolvers<void>();
    t.after(() => gate.resolve());
    let executions = 0;
    const tool = defineTool({ name: 'work', description: 'Work.', replay: 'safe', parameters: { type: 'object', properties: { blob: { type: 'string' } } }, execute: async () => { executions += 1; entered.resolve(); await gate.promise; return { data: 'x'.repeat(20_000) }; } });
    let requests = 0;
    let cleanupError: unknown;
    const protocol: ProviderProtocol = { async *stream() { requests += 1; yield { type: 'result', text: '', stop: 'tools', toolCalls: Array.from({ length: rejectCleanup ? 20 : 2 }, (_value, at) => ({ id: `work_${at}`, name: 'work', arguments: JSON.stringify({ blob: rejectCleanup ? 'b'.repeat(60_000) : 'small' }) })) }; } };
    const { session, server } = start(t, protocol, async (_progress, ctx) => {
      const investigation = ctx.investigate('k', 'probe');
      if (rejectCleanup) {
        // The dispatch mark cannot fit in one journal batch, so execute is
        // never entered. Waiting for it would hang this advance.
        investigation.catch(error => { cleanupError = error; });
        await investigation;
        return;
      }
      void investigation.catch(error => { cleanupError = error; });
      await entered.promise;
      assert.equal([...session.journal.records.keys()].some(id => id.startsWith('call:')), true, 'entering execute persists the safe dispatch');
      throw new Error('host failed');
    }, { tools: [tool] });
    const submission = await session.submit('r1', 'question');
    assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: rejectCleanup ? 'record-too-large' : 'internal-error' });
    assert.equal(executions, rejectCleanup ? 0 : 1);
    const calls = [...session.journal.records].filter(([id]) => id.startsWith('call:')).map(([, value]) => value as { status: string; evidence?: unknown; error?: { code: string } });
    if (rejectCleanup) {
      assert.ok(cleanupError instanceof ServiceError);
      assert.equal(cleanupError.code, 'record-too-large');
      assert.deepEqual(calls, []);
      const messages = [...session.journal.records].filter(([id]) => id.startsWith('message:')).map(([, value]) => value as { role: string });
      assert.deepEqual(messages.map(message => message.role), ['system', 'user'], 'rejected cleanup publishes neither original declaration nor partial receipts');
    } else {
      assert.deepEqual(calls.map(call => [call.status, call.error?.code]), [['failed', 'result-unknown'], ['not-executed', 'cancelled']]);
      assert.ok(calls.every(call => call.evidence === undefined));
      const messages = [...session.journal.records].filter(([id]) => id.startsWith('message:')).map(([, value]) => value as { role: string; index: number; callRef?: string });
      assert.deepEqual(messages.map(message => message.index), [0, 1, 2, 3, 4]);
      assert.deepEqual(messages.map(message => message.role), ['system', 'user', 'assistant', 'tool', 'tool']);
    }
    const before = bytes(session);
    const artifactsDir = artifactsDirOf(session.journal.path);
    const artifacts = existsSync(artifactsDir) ? readdirSync(artifactsDir, { recursive: true }) : [];
    gate.resolve();
    await new Promise<void>(resolve => setImmediate(resolve));
    assert.equal(bytes(session), before);
    assert.deepEqual(existsSync(artifactsDir) ? readdirSync(artifactsDir, { recursive: true }) : [], artifacts);
    assert.equal(requests, 1);
    await server.close();
    const cold = createAgentServer({ dataDir: dirname(dirname(session.journal.path)), channels: [session.channel], providers: [PROVIDER], registeredTools: [tool], authorize: () => true, resolveCredential: () => 'secret', protocol }) as AgentServer;
    t.after(() => cold.close());
    assert.equal(cold.createSession({ channel: 'flow', sessionId: session.sessionId, principal: PRINCIPAL }).view().status, 'failed');
    assert.equal(requests, 1);
  });
}

for (const boundary of ['authorize', 'receipt clock', 'projection'] as const) {
  test(`synchronous ${boundary} closes the original invocation before new dispatch or success`, async t => {
    let context: WorkflowContext;
    let dispatches = 0;
    const previous = clock();
    let onClock: (() => void) | undefined;
    useClock({ now: () => { const callback = onClock; onClock = undefined; callback?.(); return previous.now(); }, callLater: (ms, callback) => previous.callLater(ms, callback) });
    t.after(() => useClock(previous));
    const tool = defineTool({ name: 'work', description: 'Work.', parameters: { type: 'object' }, execute: () => { dispatches += 1; return { data: 'valid' }; }, toModel: () => { if (boundary === 'projection') (context as WorkflowInvocation).close(); return 'projected'.repeat(4000); } });
    const protocol: ProviderProtocol = { async *stream() { yield event('work', {}); } };
    const { session } = start(t, protocol, async (_progress, ctx) => { context = ctx; await ctx.investigate('k', 'probe'); ctx.finish({ wrong: true }); }, {
      tools: [tool],
      authorize: access => {
        if (access.tool?.name === 'work' && access.action === 'execute') {
          if (boundary === 'authorize') (context as WorkflowInvocation).close();
          if (boundary === 'receipt clock') onClock = () => (context as WorkflowInvocation).close();
        }
        return true;
      },
    });
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: 'invalid-workflow-call' });
    assert.equal(dispatches, boundary === 'authorize' ? 0 : 1, 'receipt/projection callbacks run after the original execute entered');
    assert.ok(![...session.journal.records].some(([id, value]) => id.startsWith('call:') && isJsonObject(value) && value.status === 'succeeded'));
    assert.notEqual(session.workflow!.record().investigations.k.status, 'completed');
    if (boundary === 'projection') {
      const artifactsDir = artifactsDirOf(session.journal.path);
      assert.deepEqual(existsSync(artifactsDir) ? readdirSync(artifactsDir) : [], [], 'oversized projection cannot materialize evidence after its callback revoked eligibility');
    }
  });
}

test('model pending timestamp revocation refuses dispatch after credential/authorization preparation', async t => {
  let context: WorkflowContext;
  let calls = 0;
  let armed = false;
  const previous = clock();
  useClock({ now: () => { if (armed) { armed = false; (context as WorkflowInvocation).close(); } return previous.now(); }, callLater: (ms, callback) => previous.callLater(ms, callback) });
  t.after(() => useClock(previous));
  const protocol: ProviderProtocol = { async *stream() { calls += 1; yield event('end', { answer: 'wrong' }); } };
  const { session } = start(t, protocol, async (_progress, ctx) => { context = ctx; await ctx.investigate('k', 'probe'); }, { authorize: access => { if (access.action === 'execute') armed = true; return true; } });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: 'invalid-workflow-call' });
  assert.equal(calls, 0);
});

for (const kind of ['workflow', 'loop'] as const) {
  for (const boundary of ['held summary', 'summary adoption read'] as const) {
    test(`${kind} ${boundary} consumes the captured invocation and cannot adopt after revoke`, async t => {
      const gate = Promise.withResolvers<void>();
      const entered = Promise.withResolvers<void>();
      t.after(() => gate.resolve());
      let context: WorkflowContext;
      let summaryReturned = false;
      let signal: AbortSignal;
      let calls = 0;
      const tool = defineTool({ name: 'fetch', description: 'Fetch.', parameters: { type: 'object' }, execute: () => 'x'.repeat(6000), toModel: value => value });
      const protocol: ProviderProtocol = { async *stream(request, summarySignal) {
        calls += 1;
        if (request.payload.tools !== undefined) { yield event('fetch', {}); return; }
        signal = summarySignal;
        entered.resolve();
        if (boundary === 'held summary') await gate.promise;
        summaryReturned = true;
        yield { type: 'result', text: HEADINGS.map(heading => `${heading}\n无记录`).join('\n'), stop: 'stop' };
      } };
      const { session } = start(t, protocol, async (_progress, ctx) => {
        context = ctx;
        if (boundary === 'held summary') {
          void ctx.investigate('k', 'probe', 'Keep the original constraint.');
          await entered.promise;
          throw new Error('host failed while summary waits');
        }
        await ctx.investigate('k', 'probe', 'Keep the original constraint.');
      }, { kind, compact: true, tools: [tool], authorize: access => { if (boundary === 'summary adoption read' && summaryReturned && access.action === 'read') (context as WorkflowInvocation).close(); return true; } });
      assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: boundary === 'held summary' ? 'internal-error' : 'invalid-workflow-call' });
      assert.equal(calls, 4);
      assert.equal(signal!.aborted, boundary === 'held summary');
      const compactions = [...session.journal.records].filter(([id]) => id.startsWith('compaction:'));
      assert.equal(compactions.length, 1);
      assert.ok(compactions.every(([, value]) => isJsonObject(value) && value.replacement === undefined));
      assert.ok(![...session.journal.records].some(([id, value]) => id.startsWith('attempt:') && isJsonObject(value) && value.status === 'pending'));
      const before = bytes(session);
      gate.resolve();
      await new Promise<void>(resolve => setImmediate(resolve));
      assert.equal(bytes(session), before);
      assert.equal(calls, 4);
    });
  }
}

for (const valueOf of ['end candidate', 'tool result'] as const) {
  test(`${valueOf} JSON callback revocation precedes new evidence materialization`, async t => {
    let context: WorkflowContext;
    const tool = defineTool({ name: 'work', description: 'Work.', replay: 'safe', parameters: { type: 'object' }, execute: () => ({ toJSON: () => { (context as WorkflowInvocation).close(); return { data: 'x'.repeat(20_000) }; } }) });
    const protocol: ProviderProtocol = { async *stream() { yield valueOf === 'end candidate' ? event('end', { answer: 'candidate' }) : event('work', {}); } };
    const { session } = start(t, protocol, async (_progress, ctx) => { context = ctx; await ctx.investigate('k', 'probe'); }, { tools: valueOf === 'tool result' ? [tool] : [], authorize: access => {
      if (valueOf === 'end candidate' && access.tool?.name === 'end' && isJsonObject(access.tool.arguments)) Object.defineProperty(access.tool.arguments, 'toJSON', { value: () => { (context as WorkflowInvocation).close(); return { answer: 'x'.repeat(20_000) }; } });
      return true;
    } });
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: 'invalid-workflow-call' });
    const artifactsDir = artifactsDirOf(session.journal.path);
    assert.deepEqual(existsSync(artifactsDir) ? readdirSync(artifactsDir) : [], []);
    assert.ok(![...session.journal.records].some(([id, value]) => id.startsWith('call:') && isJsonObject(value) && (value.evidence !== undefined || value.status === 'succeeded')));
  });
}

for (const stamp of ['opening', 'creation receipt'] as const) {
  test(`${stamp} timestamp revocation leaves no child registration or driver before the rejected creation append`, async t => {
    let context: WorkflowContext;
    let countdown = 0;
    let calls = 0;
    const previous = clock();
    useClock({ now: () => { if (countdown > 0 && --countdown === 0) (context as WorkflowInvocation).close(); return previous.now(); }, callLater: (ms, callback) => previous.callLater(ms, callback) });
    t.after(() => useClock(previous));
    const protocol: ProviderProtocol = { async *stream() { calls += 1; yield event('conversation_create', { key: 'child', target: 'child', material: 'find' }); } };
    const { session } = start(t, protocol, async (_progress, ctx) => { context = ctx; await ctx.investigate('k', 'probe'); }, { delegation: true, authorize: access => { if (access.tool?.name === 'conversation_create' && access.action === 'execute') countdown = stamp === 'opening' ? 1 : 2; return true; } });
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: 'invalid-workflow-call' });
    assert.equal(calls, 1);
    assert.equal(session.delegation!.children.size, 0);
    assert.ok(![...session.journal.records.keys()].some(id => id.startsWith('conversation:child:')));
    const callsMade = [...session.journal.records].filter(([id]) => id.startsWith('call:'));
    assert.equal(callsMade.length, 1);
    assert.ok(callsMade.every(([, value]) => isJsonObject(value) && value.status === 'failed' && value.evidence === undefined));
  });
}

test('a held delegated ask settles its original pending attempt after invocation failure without late answer evidence', async t => {
  const gate = Promise.withResolvers<void>();
  const entered = Promise.withResolvers<void>();
  t.after(() => gate.resolve());
  let calls = 0;
  let rootCalls = 0;
  let signal: AbortSignal;
  const protocol: ProviderProtocol = { async *stream(request, askSignal) {
    calls += 1;
    if (request.payload.tools === undefined) { signal = askSignal; entered.resolve(); await gate.promise; yield { type: 'result', text: 'late answer', stop: 'stop' }; }
    else if (request.payload.messages[0].content.includes('Child.')) yield event('end', { answer: 'child' });
    else if (++rootCalls === 1) yield event('conversation_create', { key: 'child', target: 'child', material: 'find' });
    else {
      const child = [...session.delegation!.children.values()][0];
      yield event('conversation_message', { conversationId: child.record.conversationId, mode: 'ask', content: 'What did you find?' });
    }
  } };
  const { session } = start(t, protocol, async (_progress, ctx) => { void ctx.investigate('k', 'probe'); await entered.promise; throw new Error('host failed during ask'); }, { delegation: true });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: 'internal-error' });
  assert.equal(signal!.aborted, true);
  assert.ok(![...session.journal.records].some(([id, value]) => id.startsWith('attempt:') && isJsonObject(value) && value.status === 'pending'));
  const before = bytes(session);
  const count = calls;
  gate.resolve();
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal(bytes(session), before);
  assert.equal(calls, count);
});

for (const generations of [1, 2]) {
  test(`workflow descendant generation ${generations} inherits original invocation cancellation and closes its held attempt`, async t => {
    const gate = Promise.withResolvers<void>();
    const entered = Promise.withResolvers<void>();
    t.after(() => gate.resolve());
    let childCalls = 0;
    let calls = 0;
    let signal: AbortSignal;
    const protocol: ProviderProtocol = { async *stream(request, childSignal) {
      calls += 1;
      if (request.payload.messages[0].content.includes('Child.')) {
        childCalls += 1;
        if (generations === 2 && request.payload.messages[0].content.includes('generation 1;') && childCalls === 1) yield event('conversation_create', { key: 'grandchild', target: 'child', material: 'find' });
        else {
          signal = childSignal;
          entered.resolve();
          await gate.promise;
          yield event('end', { answer: 'late child' });
        }
      } else if (calls === 1) yield event('conversation_create', { key: 'child', target: 'child', material: 'find' });
      else yield event('end', { answer: 'parent' });
    } };
    const { session, server } = start(t, protocol, async (_progress, ctx) => {
      void ctx.investigate('k', 'probe');
      await entered.promise;
      throw new Error('host failed with descendant pending');
    }, { delegation: true });
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: 'internal-error' });
    await until(() => ![...session.journal.records].some(([id, value]) => id.startsWith('attempt:') && isJsonObject(value) && value.status === 'pending'));
    assert.equal(signal!.aborted, true);
    const before = bytes(session);
    const requests = calls;
    gate.resolve();
    await new Promise<void>(resolve => setImmediate(resolve));
    assert.equal(bytes(session), before);
    assert.equal(calls, requests);
    assert.ok([...session.journal.records].filter(([id]) => id.startsWith('conversation:child:')).every(([, value]) => isJsonObject(value) && value.status !== 'working' && value.status !== 'completed'));
    await server.close();
    const cold = createAgentServer({ dataDir: dirname(dirname(session.journal.path)), channels: [session.channel], providers: [PROVIDER], authorize: () => true, resolveCredential: () => 'secret', protocol }) as AgentServer;
    t.after(() => cold.close());
    assert.equal(cold.createSession({ channel: 'flow', sessionId: session.sessionId, principal: PRINCIPAL }).view().status, 'failed');
    assert.equal(calls, requests);
  });
}
