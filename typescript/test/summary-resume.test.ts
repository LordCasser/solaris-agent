/** D9 后半: an interrupted summary is resumed, adopted, or ends as its own failure.

    Every case freezes the on-disk journal while a dispatch is still open and
    then opens a second server over a byte copy of it, which is what a killed
    process leaves behind: the copy carries the committed compaction, the frozen
    summary request and the attempt whose outcome never arrived. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { copyFileSync, cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineTool, defineWorkflowChannel, ModelError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import { HEADINGS, NOTE } from '../src/core/context/compaction.js';
import type { CompactionRecord } from '../src/core/context/compaction.js';
import { logicalModelCalls } from '../src/core/execution/treeQuota.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { loadCalls, parseCall } from '../src/core/tool/records.js';
import { scheduleBarrierAt } from '../src/core/tool/schedulingTurn.js';
import type { InteractiveChannelInput } from '../src/definitions/interactiveChannel.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { ServiceError } from '../src/errors/serviceError.js';
import type { ModelEvent, ModelRequest, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { clock, useClock } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER as SCHEDULING_PROVIDER } from './fakes.js';

const PROVIDER: Provider = {
  id: 'prov', type: 'chat-completions', baseUrl: 'https://example.invalid/v1', auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }],
};
const MOVED_PROVIDER: Provider = { ...PROVIDER, baseUrl: 'https://moved.invalid/v1' };
const REPLY = 'a'.repeat(12000);
const QUESTION = 'u'.repeat(6000);
const SHORT_SUMMARY = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
const MATERIAL = 'Keep this original investigation constraint verbatim.';
const TOOL_TEXT = 'x'.repeat(6000);
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const FETCH = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };

type Outcome = ModelResult | ModelError;
type Fact = Record<string, unknown>;

function text(value: string): ModelResult { return { text: value, stop: 'stop' }; }
function tool(name: string, args: string): ModelResult {
  return { text: '', stop: 'tools', toolCalls: [{ id: 'provider-reused', name, arguments: args }] };
}

/** One scripted protocol that can hold a chosen dispatch open, as a crash would. */
class Script implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  readonly started = Promise.withResolvers<void>();
  readonly released = Promise.withResolvers<void>();
  /** Dispatch ordinal (0-based) whose stream waits until it is released. */
  hold: number | null = null;
  onResult?: (result: ModelResult) => void;

  constructor(private readonly outcomes: Outcome[]) {}

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.requests.push(structuredClone(request));
    const at = this.requests.length - 1;
    const outcome = this.outcomes.shift();
    assert.ok(outcome !== undefined, 'unexpected extra dispatch');
    if (outcome instanceof ModelError) throw outcome;
    if (this.hold === at) {
      // The crash image is taken while this send is still in flight.
      this.started.resolve();
      await this.released.promise;
    }
    this.onResult?.(outcome);
    yield { type: 'result', ...outcome };
  }
}

async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('test timeout')), 5000); })]);
  } finally { clearTimeout(timer); }
}

function compactions(records: ReadonlyMap<string, unknown>): CompactionRecord[] {
  return [...records].filter(([id]) => id.startsWith('compaction:')).map(([, value]) => value as CompactionRecord);
}

function spanOf(records: ReadonlyMap<string, unknown>): CompactionRecord {
  const [span] = compactions(records);
  assert.ok(span !== undefined, 'no compaction was committed');
  return span;
}

function summaries(records: ReadonlyMap<string, unknown>): string[] {
  return [...records].filter(([id, value]) => id.startsWith('request:') && (value as Fact).purpose === 'summary').map(([id]) => id);
}

function attempts(records: ReadonlyMap<string, unknown>, summary: string): (Fact | undefined)[] {
  return [1, 2, 3].map(number => records.get(`attempt:${summary}:${number}`) as Fact | undefined);
}

function artifactDir(journalPath: string): string {
  return journalPath.replace(/\.jsonl$/, '.artifacts');
}

/** Freeze one open session's committed journal into a volume of its own.

    The copy carries the response artifacts too, so a body stored beside the log
    is readable there; opening a server over it is exactly what a killed
    process leaves for the next one. */
function frozenVolume(source: Session): string {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-summary-cold-'));
  const target = join(dir, basename(dirname(source.journal.path)), basename(source.journal.path));
  mkdirSync(dirname(target), { recursive: true });
  copyFileSync(source.journal.path, target);
  const artifacts = artifactDir(source.journal.path);
  if (existsSync(artifacts)) cpSync(artifacts, artifactDir(target), { recursive: true });
  return dir;
}

type Cold = { server: AgentServer; session: Session; protocol: ProviderProtocol };
type ColdOptions = { authorize?: Authorize; provider?: Provider; resolveCredential?: () => string; throughSeq?: number };
type Harness<Protocol extends ProviderProtocol = Script> = {
  readonly server: AgentServer;
  readonly session: Session;
  readonly protocol: Protocol;
  setAuthorize(next: Authorize): void;
  /** Freeze the committed journal into a volume of its own, as a killed process would. */
  cold(protocol: ProviderProtocol, options?: ColdOptions): Cold;
};

function harness<Protocol extends ProviderProtocol>(t: TestContext, protocol: Protocol, assembly: {
  channel?: Pick<InteractiveChannelInput, 'limits' | 'toolScheduling' | 'tools' | 'delegation'>;
  registeredTools?: readonly ToolDefinition[];
  provider?: Provider;
} = {}): Harness<Protocol> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-summary-resume-'));
  const servers: AgentServer[] = [];
  const volumes: string[] = [];
  const sessionId = randomUUID();
  let authorize: Authorize = () => true;
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat briefly.', ...assembly.channel });
  const open = (dir: string, next: ProviderProtocol, options?: ColdOptions): Cold => {
    const server = createAgentServer({
      dataDir: dir, channels: [channel], providers: [options?.provider ?? assembly.provider ?? PROVIDER], registeredTools: assembly.registeredTools,
      authorize: options?.authorize ?? (access => authorize(access)),
      resolveCredential: options?.resolveCredential ?? (() => 'secret'), protocol: next,
    }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL }), protocol: next };
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
    for (const dir of volumes) rmSync(dir, { recursive: true, force: true });
  });
  const opened = open(dataDir, protocol);
  return {
    ...opened, protocol,
    setAuthorize: next => { authorize = next; },
    cold: (next, options) => {
      const dir = frozenVolume(opened.session);
      volumes.push(dir);
      if (options?.throughSeq !== undefined) {
        const path = join(dir, basename(dirname(opened.session.journal.path)), basename(opened.session.journal.path));
        const lines = readFileSync(path, 'utf8').trimEnd().split('\n');
        const cut = options.throughSeq;
        const partial = lines[cut]?.slice(0, 17) ?? '{"version":1';
        writeFileSync(path, lines.slice(0, cut).join('\n') + '\n' + partial);
      }
      return open(dir, next, options);
    },
  };
}

type InvestigationHarness = {
  readonly server: AgentServer;
  readonly session: Session;
  readonly protocol: Script;
  readonly executed: string[];
  /** Freeze the committed journal into a volume of its own, as a killed process would. */
  cold(protocol: ProviderProtocol): Cold;
};

/** One workflow session whose single investigation is meant to compact. */
function investigationHarness(t: TestContext, protocol: Script): InvestigationHarness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-summary-workflow-'));
  const servers: AgentServer[] = [];
  const volumes: string[] = [];
  const sessionId = randomUUID();
  const executed: string[] = [];
  const fetch = defineTool({
    name: 'fetch', description: 'Fetch material.', parameters: FETCH,
    execute: (_args, context) => { executed.push(context.callRef); return TOOL_TEXT; }, toModel: value => value,
  });
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe briefly.', tools: ['fetch'], end: END } } },
    initial: (content: string): { question: string } => ({ question: content }),
    advance: async (_progress: unknown, ctx: WorkflowContext): Promise<void> => { ctx.finish(await ctx.investigate('lookup', 'probe', MATERIAL)); },
  });
  const open = (dir: string, next: ProviderProtocol): Cold => {
    const server = createAgentServer({
      dataDir: dir, channels: [channel], providers: [PROVIDER], registeredTools: [fetch],
      authorize: () => true, resolveCredential: () => 'secret', protocol: next,
    }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL }), protocol: next };
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
    for (const dir of volumes) rmSync(dir, { recursive: true, force: true });
  });
  const opened = open(dataDir, protocol);
  return {
    ...opened, protocol, executed,
    cold: next => {
      const dir = frozenVolume(opened.session);
      volumes.push(dir);
      return open(dir, next);
    },
  };
}

/** Close one turn and leave the next input over budget, with its summary held open. */
async function heldSummary(h: Harness): Promise<{ span: CompactionRecord; submission: Awaited<ReturnType<Session['submit']>> }> {
  assert.deepEqual(await bounded((await h.session.submit('r1', 'q1')).wait()), { status: 'completed', output: REPLY });
  const submission = await h.session.submit('r2', QUESTION);
  await bounded(h.protocol.started.promise);
  return { span: spanOf(h.session.journal.records), submission };
}

test('manual recovery at each journal boundary repairs a partial line and preserves one attempt family', async t => {
  const protocol = new Script([text('a'.repeat(6200)), text('b'.repeat(6200)), text(SHORT_SUMMARY)]);
  const h = harness(t, protocol);
  for (const id of ['old', 'recent']) {
    assert.equal((await (await h.session.submit(id, id)).wait()).status, 'completed');
    await h.session.whenIdle();
  }
  const op = { operationId: 'maintenance', expectedHead: h.session.safePoints().branch! };
  const admission = h.session.journal.seq + 1;
  const adopted = await h.session.compact(op);
  assert.equal(adopted.status, 'adopted');
  const summaryRef = spanOf(h.session.journal.records).summary;
  const [frozen, saved] = h.session.journal.versions(`request:${summaryRef}`);
  const [pending] = h.session.journal.versions(`attempt:${summaryRef}:1`);
  for (const [name, cut, sends, expectedAttempts] of [
    ['op', admission, 1, 1], ['frozen', frozen.commitSeq, 1, 1], ['attempt', pending.commitSeq, 1, 2],
    ['candidate', saved.commitSeq, 0, 1], ['receipt', adopted.commitSeq, 0, 1],
  ] as const) {
    const next = new Script(sends === 0 ? [] : [text(SHORT_SUMMARY)]);
    const cold = h.cold(next, { throughSeq: cut });
    assert.equal(cold.session.journal.seq, cut, name);
    cold.session.messages(); cold.session.view(); cold.session.usage(); cold.session.activity();
    const replay = await cold.session.compact(op);
    assert.equal(replay.created, false); assert.equal(replay.status, name === 'receipt' ? 'adopted' : 'pending');
    await assert.rejects(cold.session.compact({ ...op, expectedHead: { ...op.expectedHead, head: 'other' } }), { code: 'compaction-id-conflict', status: 409 });
    assert.equal(next.requests.length, 0); assert.equal(cold.session.journal.seq, cut);
    if (name !== 'receipt') {
      assert.equal(cold.session.recover(), true); assert.equal(cold.session.recover(), false);
      await bounded(cold.session.whenIdle());
    }
    assert.equal((await cold.session.compact(op)).status, 'adopted', name);
    assert.equal(next.requests.length, sends, name);
    assert.equal(summaries(cold.session.journal.records).length, 1);
    const actual = spanOf(cold.session.journal.records).summary;
    if (name !== 'op') assert.equal(actual, summaryRef);
    const [one, two, three] = attempts(cold.session.journal.records, actual);
    assert.equal(one!.status, name === 'attempt' ? 'failed' : 'succeeded');
    if (name === 'attempt') assert.deepEqual(one!.error, { code: 'stop-unknown' });
    assert.equal(two?.status, expectedAttempts === 2 ? 'succeeded' : undefined); assert.equal(three, undefined);
  }
  for (const [stage, throughSeq] of [['frozen', frozen.commitSeq], ['candidate', saved.commitSeq]] as const) {
    let decision: boolean | null = null;
    const next = new Script(stage === 'candidate' ? [] : [text(SHORT_SUMMARY)]);
    const cold = h.cold(next, { throughSeq, authorize: access => access.action === 'execute' ? decision : true });
    for (let retry = 0; retry < 2; retry++) {
      assert.equal(cold.session.recover(), true); await cold.session.whenIdle();
      const seq = cold.session.journal.seq;
      assert.equal((await cold.session.compact(op)).status, 'blocked');
      await assert.rejects(cold.session.compact({ ...op, expectedHead: { ...op.expectedHead, head: 'other' } }), { code: 'compaction-id-conflict' });
      assert.equal(next.requests.length, 0); assert.equal(cold.session.journal.seq, seq);
    }
    decision = true; assert.equal(cold.session.recover(), true); await cold.session.whenIdle();
    assert.equal((await cold.session.compact(op)).status, 'adopted');
    assert.equal(next.requests.length, stage === 'candidate' ? 0 : 1);
    assert.equal(attempts(cold.session.journal.records, summaryRef).filter(Boolean).length, 1);
  }
  const denied = h.cold(new Script([]), { throughSeq: frozen.commitSeq, authorize: access => access.action !== 'execute' });
  denied.session.recover(); await denied.session.whenIdle();
  assert.deepEqual((await denied.session.compact(op)).reason, 'forbidden');
  assert.ok(attempts(denied.session.journal.records, summaryRef).every(value => value === undefined));
});

test('a saved manual candidate with a tool call stays rejected across a crash', async t => {
  const bad: ModelResult = { text: SHORT_SUMMARY, stop: 'stop', toolCalls: [{ id: 'bad', name: 'lookup', arguments: '{}' }] };
  const h = harness(t, new Script([text('a'.repeat(6200)), text('b'.repeat(6200)), bad]));
  for (const id of ['old', 'recent']) {
    assert.equal((await (await h.session.submit(id, id)).wait()).status, 'completed'); await h.session.whenIdle();
  }
  const op = { operationId: 'invalid-candidate', expectedHead: h.session.safePoints().branch! };
  const live = await h.session.compact(op);
  assert.equal(live.reason, 'compaction-rejected');
  const summary = spanOf(h.session.journal.records).summary;
  const throughSeq = h.session.journal.versions(`request:${summary}`).at(-1)!.commitSeq;
  const next = new Script([]); const cold = h.cold(next, { throughSeq });
  cold.session.recover(); await cold.session.whenIdle();
  const replay = await cold.session.compact(op);
  assert.equal(replay.status, 'failed'); assert.equal(replay.reason, live.reason);
  assert.equal(next.requests.length, 0); assert.equal(attempts(cold.session.journal.records, summary)[1], undefined);
});

test('a manual crash before admission or in the second attempt never creates an extra send', async t => {
  const h = harness(t, new Script([text('a'.repeat(6200)), text('b'.repeat(6200)), new ModelError('transport', true), text(SHORT_SUMMARY)]));
  for (const id of ['old', 'recent']) {
    assert.equal((await (await h.session.submit(id, id)).wait()).status, 'completed');
    await h.session.whenIdle();
  }
  const op = { operationId: 'retry', expectedHead: h.session.safePoints().branch! };
  const idleSeq = h.session.journal.seq;
  assert.equal((await h.session.compact(op)).status, 'adopted');
  const ref = spanOf(h.session.journal.records).summary;
  const pending = h.session.journal.versions(`attempt:${ref}:2`)[0].commitSeq;
  const next = new Script([]);
  const idle = h.cold(next, { throughSeq: idleSeq });
  assert.equal(idle.session.journal.seq, idleSeq); assert.equal(idle.session.journal.records.has('compaction-op:retry'), false);
  await idle.session.whenIdle(); assert.equal(next.requests.length, 0);
  const spent = h.cold(next, { throughSeq: pending });
  assert.equal(spent.session.recover(), true); await spent.session.whenIdle();
  const failed = await spent.session.compact(op);
  assert.equal(failed.status, 'failed'); assert.equal(failed.reason, 'compaction-rejected');
  const [, second, third] = attempts(spent.session.journal.records, ref);
  assert.deepEqual(second!.error, { code: 'stop-unknown' }); assert.equal(third, undefined); assert.equal(next.requests.length, 0);
});

test('an in-flight summary resumes its own request and adopts its second attempt', async t => {
  const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text('done')]);
  protocol.hold = 1;
  const h = harness(t, protocol);
  const { span } = await heldSummary(h);
  const source = span.source, summary = span.summary;
  assert.equal((h.session.journal.records.get(`attempt:${summary}:1`) as Fact).status, 'pending');

  const coldProtocol = new Script([text(SHORT_SUMMARY), text('done')]);
  const cold = h.cold(coldProtocol);
  assert.equal((cold.session.journal.records.get(`attempt:${summary}:1`) as Fact).status, 'pending');
  const submission = await cold.session.submit('r2', 'ignored on replay');
  assert.equal(cold.session.recover(), true);
  // 同一次续做不会被重复启动:第二次调用既不采样也不改写输入。
  assert.equal(cold.session.recover(), false);
  protocol.released.resolve();
  // 采用不是输入的答案:替代在原 turn 上继续并完成它。
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });

  // 同一条 summary 请求的第 2 次 attempt,然后是采用后替代的派发。
  assert.equal(coldProtocol.requests.length, 2);
  const frozen = cold.session.journal.records.get(`request:${summary}`) as FrozenRequest;
  assert.equal(coldProtocol.requests[0]!.payload.messages[1]!.content, frozen.messages[1]!.content);
  const records = cold.session.journal.records;
  const [first, second, third] = attempts(records, summary);
  assert.equal(first!.status, 'failed');
  assert.equal((first!.error as { code: string }).code, 'stop-unknown');
  assert.deepEqual([second!.number, second!.status], [2, 'succeeded']);
  assert.equal(second!.text, SHORT_SUMMARY);
  assert.equal(third, undefined);
  assert.deepEqual(summaries(records), [`request:${summary}`]);
  assert.equal(compactions(records).length, 1);
  const [adopted] = compactions(records);
  assert.notEqual(adopted!.replacement, source);
  const replacement = records.get(`request:${adopted!.replacement}`) as FrozenRequest;
  assert.equal(replacement.replaces, source);
  assert.equal(replacement.compactionAttempted, true);
  assert.ok(replacement.messages.some(message => message.content.startsWith(NOTE)), 'the adopted block carries its source note');
});

/** Capture a real send with a terminal force-serial call and its original queued successor. */
async function scheduledSummary(t: TestContext, scope: 'main' | 'child') {
  const workerInstructions = 'Work on the delegated problem.';
  const enteringSummary = Promise.withResolvers<ModelRequest>();
  const executions: string[] = [];
  const work = defineTool({
    name: 'work', description: 'Return material for the conversation.', parameters: FETCH,
    execute: ({ q }: { q: string }) => {
      executions.push(q);
      if (q === 'history') return 'h'.repeat(8_000);
      if (q === 'force' && scope === 'child') return 'f'.repeat(6_200);
      return q;
    },
    toModel: value => value,
  });
  let parentRounds = 0;
  let ownerRounds = 0;
  const protocol: ProviderProtocol = {
    async *stream(request, signal) {
      if (request.payload.tools === undefined) {
        enteringSummary.resolve(request);
      } else if (scope === 'child' && !request.payload.messages[0]?.content.includes(workerInstructions)) {
        if (++parentRounds === 1) {
          yield { type: 'result', ...tool('conversation_create', '{"key":"worker","target":"worker"}') };
          return;
        }
      } else {
        switch (++ownerRounds) {
          case 1:
            yield { type: 'result', ...(scope === 'main' ? text('a'.repeat(8_000)) : tool('work', '{"q":"history"}')) };
            return;
          case 2:
            yield { type: 'result', stop: 'tools', text: '', toolCalls: [
              { id: 'force', name: 'work', arguments: '{"q":"force","force_serial":true}' },
              { id: 'tail', name: 'work', arguments: '{"q":"tail"}' },
            ] };
            return;
          case 3:
            throw new ModelError('context-overflow');
        }
      }
      if (!signal.aborted) await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
    },
  };
  const h = harness(t, protocol, {
    channel: {
      toolScheduling: {}, tools: ['work'],
      ...(scope === 'child' ? { delegation: { maxGeneration: 1, maxChildren: 1, targets: {
        worker: { model: 'prov/text', instructions: workerInstructions, tools: ['work'], end: END },
      } } } : {}),
    },
    provider: SCHEDULING_PROVIDER,
    registeredTools: [work],
  });
  if (scope === 'main') {
    const prior = await h.session.submit('r1', 'Establish history.');
    assert.equal((await bounded(prior.wait())).status, 'completed');
  }
  const submission = await h.session.submit('r2', QUESTION);
  const outbound = await bounded(Promise.race([enteringSummary.promise, submission.wait().then(result => {
    throw new Error(`Turn ended before the summary breakpoint: ${JSON.stringify(result)}`);
  })]));
  const records = h.session.journal.records;
  const calls = [...loadCalls(records).values()];
  const force = calls.find(call => call.schedule?.callId === 'force');
  const tail = calls.find(call => call.schedule?.callId === 'tail');
  assert.ok(force && tail);
  assert.equal(scheduleBarrierAt(records, force.turnId), force.callRef);
  assert.deepEqual([tail.status, tail.dispatchStarted, tail.schedule?.ack], ['running', false, 'queued']);
  return { h, outbound, force, tail, span: spanOf(records), executions };
}

for (const scope of ['main', 'child'] as const) {
  test(`a cold ${scope} summary closes the original scheduled calls before sending`, async t => {
    const { h, outbound, force, tail, span, executions } = await scheduledSummary(t, scope);
    let firstSend: { request: ModelRequest; records: ReadonlyMap<string, unknown> } | undefined;
    const cold = h.cold({
      async *stream(request) {
        firstSend ??= { request, records: new Map(cold.session.journal.records) };
        request.onTransportConfirmed?.();
        const result = request.payload.tools === undefined ? text(SHORT_SUMMARY)
          : scope === 'main' ? text('done') : tool('end', '{"answer":"done"}');
        yield { type: 'result', ...result };
      },
    });
    const submission = await cold.session.submit('r2', 'ignored on replay');
    assert.equal(cold.session.recover(), true);
    const result = await bounded(submission.wait());

    const after = cold.session.journal.records;
    const summaryAttempts = attempts(after, span.summary).map(attempt => [attempt?.status, attempt?.error]);
    assert.ok(firstSend, `Expected summary send after recovery. ${JSON.stringify({ result, summaryAttempts })}`);
    assert.deepEqual(firstSend.request.payload, outbound.payload);
    assert.equal(firstSend.request.onTransportConfirmed, undefined);
    const { records } = firstSend;
    const closed = parseCall(tail.callRef, records.get(`call:${tail.callRef}`));
    assert.deepEqual([closed.status, closed.schedule?.ack, closed.error?.code], ['not-executed', 'queued', 'result-unknown']);
    assert.equal([...records].filter(([id, value]) => id.startsWith('message:')
      && (value as Fact).role === 'tool' && (value as Fact).callRef === tail.callRef).length, 1);
    const terminal = parseCall(force.callRef, records.get(`call:${force.callRef}`));
    assert.equal(terminal.status, 'succeeded');
    assert.deepEqual(terminal.evidence, force.evidence);
    assert.equal(scheduleBarrierAt(records, force.turnId), undefined);
    assert.equal(attempts(records, span.summary)[1]?.status, 'pending');
    assert.equal(cold.session.journal.records.has(`schedule-release:${force.callRef}`), false);
    assert.deepEqual(executions, scope === 'main' ? ['force'] : ['history', 'force']);
  });
}

for (const failure of ['denied execute', 'refused owner', 'rejected commit'] as const) {
  test(`a cold scheduled summary sends nothing after ${failure}`, async t => {
    const { h, tail, span } = await scheduledSummary(t, 'main');
    const protocol = new Script([text(SHORT_SUMMARY), text('unexpected answer')]);
    const credentials = t.mock.fn(() => 'secret');
    const cold = h.cold(protocol, {
      authorize: ({ action, model }) => failure !== 'denied execute' || action !== 'execute' || model === undefined,
      resolveCredential: credentials,
    });
    const owner = cold.session.interactive;
    assert.ok(owner);
    const close = t.mock.method(owner, 'closeRestoredSchedulingWork');
    if (failure === 'refused owner') close.mock.mockImplementation(() => false);
    let rejected = false;
    if (failure === 'rejected commit') {
      const append = cold.session.journal.append.bind(cold.session.journal);
      t.mock.method(cold.session.journal, 'append', (changes: Parameters<Session['journal']['append']>[0]) => {
        if (!rejected && changes.some(change => change.id === `call:${tail.callRef}`)) {
          rejected = true;
          throw new ServiceError('storage-failed', 503);
        }
        return append(changes);
      });
    }
    const submission = await cold.session.submit('r2', 'ignored on replay');
    assert.equal(cold.session.recover(), true);
    await bounded(submission.wait());

    assert.equal(close.mock.callCount(), failure === 'denied execute' ? 0 : 1);
    assert.equal(rejected, failure === 'rejected commit');
    assert.equal(credentials.mock.callCount(), 0);
    assert.equal(protocol.requests.length, 0);
    const [abandoned, next] = attempts(cold.session.journal.records, span.summary);
    assert.equal(abandoned?.status, 'pending');
    assert.equal(next, undefined);
  });
}

/** Freeze a crash image after the candidate was saved and before adoption. */
async function savedSummary(t: TestContext, coldProtocol: Script, options?: ColdOptions): Promise<Cold> {
  const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text('done')]);
  const h = harness(t, protocol);
  let summaryReturned = false;
  protocol.onResult = result => { if (result.text === SHORT_SUMMARY) summaryReturned = true; };
  // The adoption recheck is the first host callback after the save.
  let cold: Cold | undefined;
  h.setAuthorize(() => {
    if (summaryReturned && cold === undefined) cold = h.cold(coldProtocol, { authorize: () => true, ...options });
    return true;
  });
  assert.deepEqual(await bounded((await h.session.submit('r1', 'q1')).wait()), { status: 'completed', output: REPLY });
  await bounded((await h.session.submit('r2', QUESTION)).wait());
  assert.ok(cold !== undefined, 'the crash window was captured');
  const image = cold.session.journal.records;
  const span = spanOf(image);
  assert.equal((image.get(`attempt:${span.summary}:1`) as Fact).status, 'succeeded');
  assert.equal(span.replacement, undefined);
  return cold;
}

test('a saved candidate is adopted without sampling it again', async t => {
  const coldProtocol = new Script([text('done')]);
  const cold = await savedSummary(t, coldProtocol);
  const { summary } = spanOf(cold.session.journal.records);
  const submission = await cold.session.submit('r2', 'ignored on replay');
  assert.equal(cold.session.recover(), true);
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });

  // 已保存正文:校验后直接采用,零重采样、零新 attempt;只有替代被派发一次。
  assert.equal(coldProtocol.requests.length, 1);
  const records = cold.session.journal.records;
  const [first, second] = attempts(records, summary);
  assert.equal(first!.text, SHORT_SUMMARY);
  assert.equal(second, undefined);
  assert.ok(compactions(records)[0]!.replacement !== undefined);
  assert.deepEqual(summaries(records), [`request:${summary}`]);
});

test('a saved candidate is adopted under its frozen budget even when the route drifted', async t => {
  const coldProtocol = new Script([]);
  const credentials = t.mock.fn(() => 'secret');
  const cold = await savedSummary(t, coldProtocol, { provider: MOVED_PROVIDER, resolveCredential: credentials });
  const records = cold.session.journal.records;
  const { source, summary } = spanOf(records);
  const original = records.get(`request:${source}`) as FrozenRequest;

  const submission = await cold.session.submit('r2', 'ignored on replay');
  assert.equal(cold.session.recover(), true);
  const outcome = await bounded(submission.wait());

  const { replacement: ref } = spanOf(records);
  assert.ok(ref, 'the saved candidate was adopted before checking the replacement route');
  const replacement = records.get(`request:${ref}`) as FrozenRequest;
  assert.equal(replacement.modelBindingHash, original.modelBindingHash);
  assert.equal(replacement.contextBudget?.contextTokens, original.contextBudget?.contextTokens);
  assert.equal(replacement.contextBudget?.reservedOutputTokens, original.contextBudget?.reservedOutputTokens);
  assert.ok(replacement.messages.some(message => message.content.startsWith(NOTE)));
  assert.equal(attempts(records, summary)[1], undefined);
  assert.deepEqual(outcome, { status: 'failed', code: 'implementation-incompatible' });
  assert.equal(credentials.mock.callCount(), 0);
  assert.equal(coldProtocol.requests.length, 0);
});

test('an already adopted position is not compacted again', async t => {
  const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text('done')]);
  protocol.hold = 2;
  const h = harness(t, protocol);
  const { span } = await heldSummary(h);
  assert.ok(span.replacement !== undefined);

  const coldProtocol = new Script([text('done')]);
  const cold = h.cold(coldProtocol);
  const submission = await cold.session.submit('r2', 'ignored on replay');
  assert.equal(cold.session.recover(), true);
  protocol.released.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });

  // 已采用:不再压缩,也不再调用摘要模型;只有原 turn 上的替代被派发一次。
  assert.equal(coldProtocol.requests.length, 1);
  const records = cold.session.journal.records;
  assert.equal(compactions(records).length, 1);
  assert.deepEqual(summaries(records), [`request:${span.summary}`]);
  assert.equal((records.get(`attempt:${span.summary}:1`) as Fact).status, 'succeeded');
  assert.equal(compactions(records)[0]!.replacement, span.replacement);
  // 崩溃遗留的替代 attempt 按原身份收尾,重发用下一序号。
  const [abandoned, resent] = attempts(records, span.replacement!);
  assert.deepEqual([abandoned!.status, (abandoned!.error as Fact).code], ['failed', 'stop-unknown']);
  assert.equal(resent!.status, 'succeeded');
});

test('a spent second attempt settles the input as context-budget', async t => {
  const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text('done')]);
  protocol.hold = 1;
  const h = harness(t, protocol);
  const { span } = await heldSummary(h);

  const coldProtocol = new Script([new ModelError('transport', true)]);
  const cold = h.cold(coldProtocol);
  const submission = await cold.session.submit('r2', 'ignored on replay');
  assert.equal(cold.session.recover(), true);
  protocol.released.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'context-budget', retryable: false });

  // 两次 attempt 用尽:不再发起第 3 次,也不采用任何候选。
  assert.equal(coldProtocol.requests.length, 1);
  const records = cold.session.journal.records;
  const [first, second, third] = attempts(records, span.summary);
  assert.equal((first!.error as { code: string }).code, 'stop-unknown');
  assert.equal((second!.error as { code: string }).code, 'transport');
  assert.equal(third, undefined);
  assert.equal(compactions(records)[0]!.replacement, undefined);
  assert.deepEqual(summaries(records), [`request:${span.summary}`]);
});

test('an exhausted summary keeps its budget failure when the route drifted', async t => {
  const protocol = new Script([text(REPLY), new ModelError('transport', true), text(SHORT_SUMMARY), text('done')]);
  protocol.hold = 2;
  const h = harness(t, protocol);
  const { span } = await heldSummary(h);
  const coldProtocol = new Script([]);
  const credentials = t.mock.fn(() => 'secret');
  const cold = h.cold(coldProtocol, { provider: MOVED_PROVIDER, resolveCredential: credentials });
  const records = cold.session.journal.records;
  assert.equal(attempts(records, span.summary)[1]!.status, 'pending');

  const submission = await cold.session.submit('r2', 'ignored on replay');
  assert.equal(cold.session.recover(), true);
  protocol.released.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'context-budget', retryable: false });

  const [, second, third] = attempts(records, span.summary);
  assert.equal(second!.status, 'failed');
  assert.equal((second!.error as Fact).code, 'stop-unknown');
  assert.equal(third, undefined);
  assert.equal(spanOf(records).replacement, undefined);
  assert.equal(credentials.mock.callCount(), 0);
  assert.equal(coldProtocol.requests.length, 0);
});

test('a reached deadline keeps its settlement without sampling even when the route drifted', async t => {
  const previous = clock();
  let at = '2026-01-01T00:00:00.000Z';
  useClock({ now: () => at, callLater: (milliseconds, callback) => { const handle = setTimeout(callback, Math.max(0, milliseconds)); return { cancel: () => clearTimeout(handle) }; } });
  try {
    const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text('done')]);
    protocol.hold = 1;
    const h = harness(t, protocol, { channel: { limits: { timeoutMs: 60000 } } });
    const { span } = await heldSummary(h);
    const record = h.session.journal.records.get('input:r2') as { turnId: string; deadlineAt: string };
    const coldProtocol = new Script([]);
    const credentials = t.mock.fn(() => 'secret');
    const cold = h.cold(coldProtocol, { provider: MOVED_PROVIDER, resolveCredential: credentials });
    at = record.deadlineAt;

    const submission = await cold.session.submit('r2', 'ignored on replay');
    assert.equal(cold.session.recover(), true);
    protocol.released.resolve();
    assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'deadline' });

    const records = cold.session.journal.records;
    const turn = records.get(`turn:${record.turnId}`) as Fact;
    assert.deepEqual([turn.status, turn.code], ['failed', 'deadline']);
    assert.equal(credentials.mock.callCount(), 0);
    assert.equal(coldProtocol.requests.length, 0);
    // 已提交事实不被改写:第 1 次 attempt 保持 pending,没有第 2 次。
    const [first, second] = attempts(records, span.summary);
    assert.equal(first!.status, 'pending');
    assert.equal(second, undefined);
    assert.equal(compactions(records)[0]!.replacement, undefined);
  } finally {
    useClock(previous);
  }
});

test('a refused resume writes nothing and keeps the interruption for a later call', async t => {
  const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text('done')]);
  protocol.hold = 1;
  const h = harness(t, protocol);
  const { span } = await heldSummary(h);

  let allowed = false;
  const coldProtocol = new Script([text(SHORT_SUMMARY), text('done')]);
  const cold = h.cold(coldProtocol, { authorize: access => (access.action === 'execute' ? allowed : true) });
  const submission = await cold.session.submit('r2', 'ignored on replay');
  const before = cold.session.journal.seq;
  assert.throws(() => cold.session.recover(), (error: unknown) => (error as { code?: string }).code === 'forbidden');
  // 拒绝:除既有收尾外零写入,输入保持中断等待下一次获准恢复。
  assert.equal(cold.session.journal.seq, before);
  assert.equal(coldProtocol.requests.length, 0);
  assert.equal((cold.session.journal.records.get(`attempt:${span.summary}:1`) as Fact).status, 'pending');

  allowed = true;
  assert.equal(cold.session.recover(), true);
  protocol.released.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  // 获准后重发一次摘要,再派发采用后的替代。
  assert.equal(coldProtocol.requests.length, 2);
  assert.equal((cold.session.journal.records.get(`attempt:${span.summary}:2`) as Fact).status, 'succeeded');
});

test('an interrupted investigation summary resumes before its checkpoint continues', async t => {
  const protocol = new Script([tool('fetch', '{"q":"0"}'), tool('fetch', '{"q":"1"}'), tool('fetch', '{"q":"2"}'), text(SHORT_SUMMARY), tool('end', '{"answer":"resumed"}')]);
  protocol.hold = 3;
  const h = investigationHarness(t, protocol);
  const submission = await h.session.submit('r1', 'question');
  await bounded(protocol.started.promise);
  const span = spanOf(h.session.journal.records);
  assert.equal((h.session.journal.records.get(`attempt:${span.summary}:1`) as Fact).status, 'pending');
  assert.deepEqual(h.executed.length, 3);

  const coldProtocol = new Script([text(SHORT_SUMMARY), tool('end', '{"answer":"resumed"}')]);
  const cold = h.cold(coldProtocol);
  const resumed = await cold.session.submit('r1', 'ignored on replay');
  assert.equal(cold.session.recover(), true);
  protocol.released.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: { answer: 'resumed' } });
  assert.deepEqual(await bounded(resumed.wait()), { status: 'completed', output: { answer: 'resumed' } });

  // 同一个摘要请求的第 2 次 attempt,然后才是检查点续行的原 answer。
  assert.equal(coldProtocol.requests.length, 2);
  const records = cold.session.journal.records;
  assert.equal((records.get(`attempt:${span.summary}:1`) as Fact).status, 'failed');
  assert.equal((records.get(`attempt:${span.summary}:1`) as Fact & { error: { code: string } }).error.code, 'stop-unknown');
  assert.equal((records.get(`attempt:${span.summary}:2`) as Fact).status, 'succeeded');
  assert.ok(compactions(records)[0]!.replacement !== undefined);
  assert.deepEqual(summaries(records), [`request:${span.summary}`]);
  // 续做不重放工具:只有原有三次 fetch 执行过,续行拿到的是已提交回执。
  assert.equal(h.executed.length, 3);
});

test('generation recovery keeps its synchronous finalize', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-summary-generation-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const sessionId = randomUUID();
  const channel = defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer briefly.' });
  const lines = [
    { version: 1, seq: 1, changes: [{ id: 'session', value: { sessionId, channel: 'gen', kind: 'generation', createdAt: '2026-01-01T00:00:00Z' } }] },
    { version: 1, seq: 2, changes: [{ id: 'input:r1', value: { requestId: 'r1', content: 'hello', status: 'accepted', acceptedAt: '2026-01-01T00:00:01Z' } }] },
  ];
  mkdirSync(join(dataDir, 'gen'), { recursive: true });
  writeFileSync(join(dataDir, 'gen', `${sessionId}.jsonl`), lines.map(line => `${JSON.stringify(line)}\n`).join(''), 'utf8');
  const protocol = new Script([]);
  const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], authorize: () => true, resolveCredential: () => 'secret', protocol }) as AgentServer;
  t.after(async () => { await server.close(); });
  const session = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.equal(session.recover(), true);
  // 无 conversation 的直接请求不进摘要续做:recover 同步收尾。
  assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'result-unknown' });
  assert.equal(protocol.requests.length, 0);
});

test('recovery spends no second logical model call', async t => {
  const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text('done')]);
  protocol.hold = 1;
  const h = harness(t, protocol);
  const { span } = await heldSummary(h);

  const coldProtocol = new Script([text(SHORT_SUMMARY), text('done')]);
  const cold = h.cold(coldProtocol);
  const before = logicalModelCalls(cold.session.journal.records, 'r2');
  assert.equal(before, 2);
  const submission = await cold.session.submit('r2', 'ignored on replay');
  assert.equal(cold.session.recover(), true);
  protocol.released.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });

  // 摘要重发沿用原请求、替换请求带 replaces:都不是新的逻辑模型调用。
  assert.equal(coldProtocol.requests.length, 2);
  const records = cold.session.journal.records;
  assert.ok(compactions(records)[0]!.replacement !== undefined);
  assert.equal(logicalModelCalls(records, 'r2'), before);
  // 恢复没有冻结新的 answer 请求:同一个源请求加一个 replaces 替换。
  const answers = [...records].filter(([id, value]) => id.startsWith('request:')
    && (value as Fact).purpose === 'answer' && (value as Fact).replaces === undefined
    && ((value as Fact).owner as Fact).submissionId === 'r2').map(([id]) => id);
  assert.deepEqual(answers, [`request:${span.source}`]);
  const replacement = records.get(`request:${compactions(records)[0]!.replacement}`) as FrozenRequest;
  assert.equal(replacement.replaces, span.source);
  assert.deepEqual(summaries(records), [`request:${span.summary}`]);
});
