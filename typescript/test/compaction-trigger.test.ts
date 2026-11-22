/** S4: real conversation dispatch blocks for one closed-step compaction. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineLoopChannel, defineTool, defineWorkflowChannel, ModelError, ServiceError } from '../src/index.js';
import type { ModelEvent, ModelRequest, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import type { Provider } from '../src/definitions/provider.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { CompactionRecord } from '../src/core/context/compaction.js';
import { HEADINGS, NOTE } from '../src/core/context/compaction.js';
import { buildInteractiveMessages } from '../src/core/context/messages.js';
import { parseMessage } from '../src/core/conversation/conversation.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import { PRINCIPAL } from './fakes.js';

const PROVIDER: Provider = {
  id: 'prov', type: 'chat-completions', baseUrl: 'https://example.invalid/v1', auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }],
};
const BUDGET = 5800;
const MATERIAL = 'Keep this original investigation constraint verbatim.';
const TOOL_TEXT = 'x'.repeat(6000);
const REPLY = 'a'.repeat(12000);
const QUESTION = 'u'.repeat(6000);
const SHORT_SUMMARY = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const FETCH = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };

type Outcome = ModelResult | ModelError;
type Line = { seq: number; changes: { id: string; value: Record<string, unknown> }[] };

function text(value: string): ModelResult { return { text: value, stop: 'stop' }; }
function tool(name: string, args: string): ModelResult {
  return { text: '', stop: 'tools', toolCalls: [{ id: 'provider-reused', name, arguments: args }] };
}
function investigationScript(): Outcome[] {
  return [tool('fetch', '{"q":"0"}'), tool('fetch', '{"q":"1"}'), tool('fetch', '{"q":"2"}'), text(SHORT_SUMMARY), tool('end', '{"answer":"found"}')];
}

class Script implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  readonly started = Promise.withResolvers<void>();
  readonly aborted = Promise.withResolvers<void>();
  readonly released = Promise.withResolvers<void>();
  readonly returned = Promise.withResolvers<void>();
  onRequest?: (request: ModelRequest) => void;
  onResult?: (request: ModelRequest, result: ModelResult) => void;
  holdSummary = false;
  constructor(private readonly outcomes: Outcome[]) {}
  async *stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.requests.push(structuredClone(request));
    this.onRequest?.(request);
    const outcome = this.outcomes.shift();
    assert.ok(outcome !== undefined, 'unexpected extra dispatch');
    if (outcome instanceof ModelError) throw outcome;
    if (this.holdSummary && outcome.text === SHORT_SUMMARY) {
      signal.addEventListener('abort', () => this.aborted.resolve(), { once: true });
      this.started.resolve();
      // Deliberately swallow abort and produce a result only when released.
      await this.released.promise;
      this.returned.resolve();
    }
    this.onResult?.(request, outcome);
    yield { type: 'result', ...outcome };
  }
}

async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('test timeout')), 3000); })]);
  } finally { clearTimeout(timer); }
}

type Harness = { server: AgentServer; session: Session; path: string; executed: string[]; reopen: (protocol: ProviderProtocol) => Session };
function harness(t: TestContext, protocol: ProviderProtocol, kind: 'interactive' | 'workflow' | 'loop', authorize: Authorize = () => true, contextTokens = 6000, options: { toolText?: string; sources?: readonly string[]; onFormat?: () => void } = {}): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-compaction-trigger-'));
  const servers: AgentServer[] = [];
  const executed: string[] = [];
  const fetchInput = {
    name: 'fetch', description: 'Fetch material.', parameters: FETCH,
    ...(options.sources === undefined ? {} : { sources: options.sources }),
    execute: (_args: unknown, context: { callRef: string }) => { executed.push(context.callRef); return options.toolText ?? TOOL_TEXT; },
  };
  const fetch = options.onFormat === undefined
    ? defineTool({ ...fetchInput, toModel: value => value })
    : defineTool({ ...fetchInput, toModel: value => { options.onFormat?.(); return value; } });
  const common = {
    name: kind, version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe briefly.', tools: ['fetch'], end: END } } },
    initial: (content: string) => ({ question: content }),
    advance: async (_progress: unknown, ctx: import('../src/index.js').WorkflowContext) => { ctx.finish(await ctx.investigate('lookup', 'probe', MATERIAL)); },
  };
  const channel = kind === 'interactive'
    ? defineInteractiveChannel({
      name: kind, version: '1', model: 'prov/text', instructions: 'Chat briefly.',
      ...(options.toolText === undefined ? {} : { tools: ['fetch'] as const }),
    })
    : kind === 'loop' ? defineLoopChannel({ ...common, intervalMs: 3600000 }) : defineWorkflowChannel(common);
  const open = (injected: ProviderProtocol) => {
    const provider = { ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens }] };
    const server = createAgentServer({ dataDir, channels: [channel], providers: [provider], registeredTools: [fetch], authorize, resolveCredential: () => 'secret', protocol: injected }) as AgentServer;
    servers.push(server);
    return server;
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const server = open(protocol);
  const sessionId = randomUUID();
  const session = server.createSession({ channel: kind, sessionId, principal: PRINCIPAL });
  return {
    server, session, executed, path: join(dataDir, kind, `${sessionId}.jsonl`),
    reopen: injected => open(injected).createSession({ channel: kind, sessionId, principal: PRINCIPAL }),
  };
}
function lines(path: string): Line[] { return readFileSync(path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Line); }
function business(line: Line): string[] { return line.changes.map(change => change.id).filter(id => id !== 'current' && !id.startsWith('node:') && !id.startsWith('branch:')); }
function requests(session: Session): Map<string, FrozenRequest> {
  return new Map([...session.journal.records].filter(([id]) => id.startsWith('request:')).map(([id, value]) => [id.slice(8), value as FrozenRequest]));
}
function compactions(session: Session): CompactionRecord[] {
  return [...session.journal.records].filter(([id]) => id.startsWith('compaction:')).map(([, value]) => value as CompactionRecord);
}
function original(session: Session, conversationId: string): ConversationMessage[] {
  const prefix = conversationId === 'main' ? 'message:' : `message:${conversationId}:`;
  return [...session.journal.records].filter(([id]) => id.startsWith(prefix) && /^\d+$/.test(id.slice(prefix.length)))
    .map(([, value]) => parseMessage(value)).sort((left, right) => left.index - right.index);
}

for (const kind of ['workflow', 'loop'] as const) {
  test(`${kind} running investigation compacts three paired steps before the fourth answer`, async t => {
    const protocol = new Script(investigationScript());
    const h = harness(t, protocol, kind);
    let observed: { originals: ConversationMessage[]; frozen: Map<string, FrozenRequest>; summary: FrozenRequest; active: unknown; input: unknown; turnId: string } | undefined;
    protocol.onRequest = request => {
      if (request.payload.tools !== undefined) return;
      const summary = [...requests(h.session).values()].find(record => record.purpose === 'summary');
      assert.ok(summary !== undefined);
      const conversation = h.session.journal.records.get(summary.owner.conversationKey!) as { conversationId: string; turnId: string };
      const checkpoint = h.session.journal.records.get('workflow') as { investigations: { lookup: unknown } };
      observed = {
        originals: structuredClone(original(h.session, conversation.conversationId)), frozen: structuredClone(requests(h.session)), summary: structuredClone(summary),
        active: structuredClone(checkpoint.investigations.lookup), input: structuredClone(h.session.journal.records.get(`input:${summary.owner.submissionId}`)), turnId: conversation.turnId,
      };
    };
    const submission = await h.session.submit('r1', 'question');
    assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: { answer: 'found' } });
    await bounded(h.session.whenIdle());
    assert.ok(observed !== undefined);
    // TS investigations keep the turn id in their conversation and the active
    // checkpoint entry, rather than adding a main-conversation TurnRecord.
    assert.equal((observed.active as { status: string }).status, 'active');
    assert.equal((observed.input as { status: string }).status, 'accepted');
    assert.equal(observed.turnId, observed.summary.owner.turnId);
    assert.equal(h.executed.length, 3);
    assert.equal(new Set(h.executed).size, 3);
    assert.equal(protocol.requests.length, 5);
    assert.deepEqual(protocol.requests.map(request => request.payload.tools !== undefined), [true, true, true, false, true]);
    const [span] = compactions(h.session);
    assert.ok(span !== undefined && span.replacement !== undefined);
    const persisted = requests(h.session);
    const source = persisted.get(span.source)!;
    const summary = persisted.get(span.summary)!;
    const replacement = persisted.get(span.replacement)!;
    assert.equal(source.compactionAttempted, true);
    assert.equal(summary.purpose, 'summary');
    assert.equal(summary.origin, kind === 'workflow' ? 'investigation' : 'loop-round');
    assert.equal(summary.summaryFor, span.source);
    assert.deepEqual(summary.owner, source.owner);
    assert.equal(summary.tools, undefined);
    assert.equal(summary.model, source.model);
    assert.equal(summary.wireModel, source.wireModel);
    assert.equal(summary.maxOutputTokens, source.maxOutputTokens);
    assert.equal(replacement.replaces, span.source);
    assert.equal(replacement.compactionAttempted, true);
    assert.deepEqual(replacement.owner, source.owner);
    assert.deepEqual(source.messages, buildInteractiveMessages(observed.originals));
    assert.ok(estimateInputTokens(source) >= BUDGET);
    assert.ok(estimateInputTokens(summary) < BUDGET);
    assert.ok(estimateInputTokens(replacement) < BUDGET);
    assert.deepEqual([span.from, span.to], [1, 6]);
    const receipts = observed.originals.filter(message => message.role === 'tool');
    assert.deepEqual(receipts.map(message => message.callRef), h.executed);
    assert.ok(receipts.every(message => message.content === TOOL_TEXT && !('callId' in message)));
    const declarations = observed.originals.flatMap(message => message.toolCalls ?? []);
    assert.deepEqual(declarations.map(call => call.callRef), h.executed);
    assert.deepEqual(new Set(declarations.map(call => call.id)), new Set(['provider-reused']));
    const body = JSON.parse(protocol.requests[3].payload.messages[1].content.split('\n').slice(1).join('\n')) as { references: string[]; messages: ConversationMessage[] };
    const expected = observed.originals.slice(1, 6).map(message => {
      if (message.role !== 'assistant' || !Object.hasOwn(message, 'blocks')) return structuredClone(message);
      const { content: _content, ...structured } = structuredClone(message);
      return structured;
    });
    assert.deepEqual(body.messages, expected);
    assert.ok(h.executed.slice(0, 2).every(ref => body.references.includes(ref)));
    assert.ok(!body.references.includes(h.executed[2]));
    const payload = protocol.requests[4].payload.messages;
    assert.equal(payload[1].content.split(MATERIAL).length - 1, 1);
    assert.ok(payload[1].content.startsWith(NOTE));
    assert.deepEqual(payload.slice(2), buildInteractiveMessages(observed.originals).slice(6));
    for (const [ref, record] of observed.frozen) {
      const current = persisted.get(ref)! as FrozenRequest & { result?: unknown };
      if (ref !== span.summary) { assert.deepEqual(current, record); continue; }
      const { result, ...metadata } = current;
      assert.deepEqual(metadata, record);
      const attemptId = `attempt:${ref}:1`;
      const terminal = h.session.journal.versions(attemptId).at(-1)!;
      const attempt = terminal.value as { text: string; blocks: unknown; stop: string; responseRef: string };
      assert.deepEqual(result, { text: attempt.text, blocks: attempt.blocks, stop: attempt.stop });
      assert.equal(attempt.responseRef, ref);
      assert.equal(h.session.journal.versions(`request:${ref}`).at(-1)!.commitSeq, terminal.commitSeq);
    }
    assert.deepEqual(original(h.session, span.historyId).slice(0, observed.originals.length), observed.originals);
    const log = lines(h.path);
    const start = log.find(line => line.changes.some(change => change.id === `compaction:${span.source}` && change.value.replacement === undefined))!;
    const adoption = log.find(line => line.changes.some(change => change.id === `compaction:${span.source}` && change.value.replacement !== undefined))!;
    assert.deepEqual(business(start), [`request:${span.source}`, `compaction:${span.source}`, `request:${span.summary}`]);
    assert.deepEqual(business(adoption), [`compaction:${span.source}`, `request:${span.replacement}`]);
    assert.ok(start.seq < adoption.seq);
    const attempts = log.flatMap(line => line.changes).filter(change => change.id === `attempt:${span.summary}:1`);
    assert.deepEqual(attempts.map(change => change.value.status), ['pending', 'succeeded']);
  });
}

test('interactive cross-turn compaction preserves public originals and cold idempotency dispatches nothing', async t => {
  const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text('done')]);
  const h = harness(t, protocol, 'interactive');
  const first = await h.session.submit('r1', 'q1');
  assert.deepEqual(await bounded(first.wait()), { status: 'completed', output: REPLY });
  const before = structuredClone(requests(h.session));
  const second = await h.session.submit('r2', QUESTION);
  assert.deepEqual(await bounded(second.wait()), { status: 'completed', output: 'done' });
  await bounded(h.session.whenIdle());
  assert.equal(protocol.requests.length, 3);
  const [span] = compactions(h.session);
  assert.equal(span.historyId, 'main');
  assert.ok(span.replacement !== undefined);
  const all = requests(h.session);
  const source = all.get(span.source)!;
  assert.equal(all.get(span.summary)!.origin, 'interactive-turn');
  assert.deepEqual(all.get(span.summary)!.owner, source.owner);
  assert.equal(all.get(span.replacement)!.replaces, span.source);
  assert.equal(protocol.requests[2].payload.messages.at(-1)!.content, QUESTION);
  for (const [ref, record] of before) assert.deepEqual(all.get(ref), record);
  const page = h.session.messages().messages;
  assert.deepEqual(page.map(message => message.content), ['q1', REPLY, QUESTION, 'done']);
  assert.ok(page.every(message => !message.content.startsWith(NOTE)));
  const bytes = readFileSync(h.path);
  await h.server.close();
  const coldProtocol = new Script([]);
  const cold = h.reopen(coldProtocol);
  assert.deepEqual(await bounded((await cold.submit('r2', 'ignored')).wait()), { status: 'completed', output: 'done' });
  assert.deepEqual(cold.messages().messages, page);
  assert.equal(coldProtocol.requests.length, 0);
  assert.deepEqual(readFileSync(h.path), bytes);
});

test('over-budget first interactive input has no closed prefix and dispatches nothing', async t => {
  const protocol = new Script([]);
  const h = harness(t, protocol, 'interactive');
  assert.deepEqual(await bounded((await h.session.submit('r1', 'x'.repeat(18000))).wait()), { status: 'failed', code: 'context-budget', retryable: false });
  assert.equal(protocol.requests.length, 0);
  assert.deepEqual(compactions(h.session), []);
});

for (const scenario of ['invalid', 'two-failures', 'replacement-too-large'] as const) {
  test(`summary ${scenario} keeps the original context-budget failure without adoption`, async t => {
    const outcomes: Outcome[] = scenario === 'two-failures'
      ? [new ModelError('transport', true), new ModelError('transport', true)]
      : [text(scenario === 'invalid' ? '任务与约束\n无记录' : HEADINGS.map((heading, at) => `${heading}\n${at === 0 ? 'c'.repeat(20000) : '无记录'}`).join('\n'))];
    const protocol = new Script([text(REPLY), ...outcomes]);
    const h = harness(t, protocol, 'interactive');
    assert.deepEqual(await bounded((await h.session.submit('r1', 'q1')).wait()), { status: 'completed', output: REPLY });
    assert.deepEqual(await bounded((await h.session.submit('r2', QUESTION)).wait()), { status: 'failed', code: 'context-budget', retryable: false });
    const [span] = compactions(h.session);
    assert.ok(span !== undefined);
    assert.equal(span.replacement, undefined);
    assert.ok([...requests(h.session).values()].every(request => request.replaces === undefined));
    assert.equal(protocol.requests.length, scenario === 'two-failures' ? 3 : 2);
    const summaryAttempts = [...h.session.journal.records].filter(([id]) => id.startsWith(`attempt:${span.summary}:`)).map(([, value]) => value as { number: number; status: string; error?: { code: string } });
    if (scenario === 'two-failures') {
      assert.deepEqual(summaryAttempts.map(attempt => [attempt.number, attempt.status, attempt.error?.code]), [[1, 'failed', 'transport'], [2, 'failed', 'transport']]);
      const log = lines(h.path).flatMap(line => line.changes).filter(change => change.id.startsWith(`attempt:${span.summary}:`));
      assert.deepEqual(log.map(change => [change.value.number, change.value.status]), [[1, 'pending'], [1, 'failed'], [2, 'pending'], [2, 'failed']]);
    } else assert.deepEqual(summaryAttempts.map(attempt => attempt.status), ['succeeded']);
    assert.equal(original(h.session, 'main').filter(message => message.content === REPLY).length, 1);
  });
}

test('one failed summary attempt retries the same frozen request and can adopt the second result', async t => {
  const protocol = new Script([text(REPLY), new ModelError('transport', true), text(SHORT_SUMMARY), text('done')]);
  const h = harness(t, protocol, 'interactive');
  await bounded((await h.session.submit('r1', 'q1')).wait());
  assert.deepEqual(await bounded((await h.session.submit('r2', QUESTION)).wait()), { status: 'completed', output: 'done' });
  assert.deepEqual(protocol.requests[1], protocol.requests[2]);
  const [span] = compactions(h.session);
  assert.ok(span.replacement !== undefined);
  const attempts = [...h.session.journal.records].filter(([id]) => id.startsWith(`attempt:${span.summary}:`)).map(([, value]) => value as { number: number; status: string });
  assert.deepEqual(attempts.map(attempt => [attempt.number, attempt.status]), [[1, 'failed'], [2, 'succeeded']]);
});

test('cancelling a held summary drops its late result and closes its original pending attempt', async t => {
  const protocol = new Script(investigationScript());
  protocol.holdSummary = true;
  const h = harness(t, protocol, 'workflow');
  const submission = await h.session.submit('r1', 'question');
  await bounded(protocol.started.promise);
  const cancellation = h.session.cancel();
  await bounded(protocol.aborted.promise);
  assert.deepEqual(await bounded(cancellation), { status: 'cancelled' });
  assert.deepEqual(await bounded(submission.wait()), { status: 'cancelled' });
  protocol.released.resolve();
  await bounded(protocol.returned.promise);
  await bounded(h.session.whenIdle());
  assert.equal(protocol.requests.length, 4);
  assert.equal(h.executed.length, 3);
  const [span] = compactions(h.session);
  assert.equal(span.replacement, undefined);
  assert.ok([...requests(h.session).values()].every(record => record.replaces === undefined));
  const attempt = h.session.journal.records.get(`attempt:${span.summary}:1`) as { status: string; error: { code: string } };
  assert.equal(attempt.status, 'failed');
  assert.equal(attempt.error.code, 'stop-unknown');
  assert.ok(original(h.session, span.historyId).every(message => !message.content.startsWith(NOTE)));
});

test('rolling compaction summarizes the previous block and new raw steps with original references', async t => {
  const protocol = new Script([
    ...investigationScript().slice(0, 4), tool('fetch', '{"q":"3"}'), tool('fetch', '{"q":"4"}'), text(SHORT_SUMMARY), tool('end', '{"answer":"found"}'),
  ]);
  const h = harness(t, protocol, 'workflow');
  assert.deepEqual(await bounded((await h.session.submit('r1', 'question')).wait()), { status: 'completed', output: { answer: 'found' } });
  assert.equal(protocol.requests.length, 8);
  assert.equal(h.executed.length, 5);
  const [first, second] = compactions(h.session);
  assert.ok(first.replacement !== undefined && second.replacement !== undefined);
  assert.equal(second.previous, first.source);
  assert.equal(second.from, first.from);
  assert.ok(second.to > first.to);
  const all = requests(h.session);
  const summary = all.get(second.summary)!;
  const body = JSON.parse(summary.messages[1].content.split('\n').slice(1).join('\n')) as { messages: { role: string; content: string }[]; references: string[] };
  assert.ok(body.messages[0].content.startsWith(NOTE));
  assert.equal(body.messages[0].content.split(MATERIAL).length - 1, 1);
  assert.equal(body.messages.filter(message => message.role === 'tool').length, 2);
  assert.ok(h.executed.slice(0, 4).every(ref => body.references.includes(ref)));
  assert.ok(!body.references.includes(h.executed[4]));
  assert.ok(estimateInputTokens(summary) < BUDGET);
  const replacement = all.get(second.replacement)!;
  assert.ok(estimateInputTokens(replacement) < BUDGET);
  assert.equal(replacement.messages.filter(message => message.content.startsWith(NOTE)).length, 1);
  assert.equal(replacement.messages[1].content.split(MATERIAL).length - 1, 1);
});

test('a summary input that cannot fit is never dispatched or committed as a compaction', async t => {
  const protocol = new Script([text('a'.repeat(20000))]);
  const h = harness(t, protocol, 'interactive');
  assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
  assert.deepEqual(await bounded((await h.session.submit('r2', QUESTION)).wait()), { status: 'failed', code: 'context-budget', retryable: false });
  assert.equal(protocol.requests.length, 1);
  assert.deepEqual(compactions(h.session), []);
  assert.ok([...requests(h.session).values()].every(request => request.purpose !== 'summary'));
});

test('real Journal batch size rejection publishes no start facts or adopted projection', async t => {
  const reply = 'a'.repeat(500000);
  const question = 'u'.repeat(300000);
  const protocol = new Script([text(reply)]);
  const h = harness(t, protocol, 'interactive', () => true, 250000);
  assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
  const { MAX_RECORD_BYTES } = await import('../src/storage/journal.js');
  const journal = h.session.journal;
  const append = journal.append.bind(journal);
  let rejectedBatches = 0;
  let rejectedSeq: number | undefined;
  t.mock.method(journal, 'append', (changes: Parameters<typeof append>[0]) => {
    const start = changes.find(change => change.id.startsWith('compaction:'));
    if (start === undefined) return append(changes);
    const fact = start.value as CompactionRecord;
    const summary = changes.find(change => change.id === `request:${fact.summary}`
      && (change.value as FrozenRequest).purpose === 'summary'
      && (change.value as FrozenRequest).summaryFor === fact.source);
    if (start.id !== `compaction:${fact.source}` || fact.replacement !== undefined || summary === undefined) return append(changes);
    const source = changes.find(change => change.id === `request:${fact.source}`);
    assert.ok(source !== undefined && (source.value as FrozenRequest).compactionAttempted === true);
    assert.equal(fact.historyId, 'main');
    assert.equal((journal.records.get('input:r2') as { status: string }).status, 'included');
    assert.deepEqual(h.session.messages().messages.map(message => message.content), ['q1', reply, question]);
    const before = {
      seq: journal.seq, records: structuredClone([...journal.records]),
      snapshot: [...journal.snapshot()], bytes: readFileSync(h.path),
    };
    // Controlled candidate metadata exercises the real Journal line cap after
    // body encoding; these legal conversation bodies need not exceed that cap.
    const candidate = changes.map(change => change === summary
      ? { ...change, value: { ...(change.value as FrozenRequest), limitProbe: 'x'.repeat(MAX_RECORD_BYTES) } }
      : change);
    try {
      return append(candidate);
    } catch (error) {
      assert.ok(error instanceof Error);
      assert.equal(error.message, 'record-too-large');
      rejectedBatches += 1;
      rejectedSeq = before.seq;
      // Check at the rejection boundary, before independent terminal cleanup
      // can legitimately publish its own input/turn and timeline records.
      assert.equal(journal.seq, before.seq);
      assert.deepEqual([...journal.records], before.records);
      assert.deepEqual([...journal.snapshot()], before.snapshot);
      assert.deepEqual(readFileSync(h.path), before.bytes);
      throw error;
    }
  });
  assert.deepEqual(await bounded((await h.session.submit('r2', question)).wait()), { status: 'failed', code: 'record-too-large' });
  await bounded(h.session.whenIdle());
  assert.equal(rejectedBatches, 1);
  assert.ok(rejectedSeq !== undefined);
  assert.equal(protocol.requests.length, 1);
  assert.deepEqual(compactions(h.session), []);
  assert.ok([...requests(h.session).values()].every(request => request.purpose === 'answer' && request.replaces === undefined && request.compactionAttempted === undefined));
  assert.deepEqual(h.session.messages().messages.map(message => message.content), ['q1', reply, question]);
  const log = lines(h.path);
  const boundarySeq = rejectedSeq;
  assert.ok(log.some(line => line.seq > boundarySeq && line.changes.some(change => change.id.startsWith('turn:')
    && change.value.requestId === 'r2' && change.value.status === 'failed' && change.value.code === 'record-too-large')));
  assert.ok(!readFileSync(h.path, 'utf8').includes('limitProbe'));
  assert.ok([...journal.records.values()].every(value => typeof value !== 'object' || value === null || !Object.hasOwn(value, 'limitProbe')));
  assert.ok(log.every(line => line.changes.every(change => !change.id.startsWith('compaction:'))));
  // The rejected three-fact batch did not reserve or publish a timeline node.
  assert.deepEqual(log.map(line => line.seq), Array.from({ length: log.length }, (_, at) => at + 1));
});

test('real Journal close at the adoption boundary rejects append without publishing a replacement', async t => {
  const protocol = new Script(investigationScript());
  let summaryReturned = false;
  let beforeRejectedAppend: Buffer | undefined;
  const h = harness(t, protocol, 'workflow', access => {
    if (summaryReturned && beforeRejectedAppend === undefined && access.action === 'read') {
      // Exercise the actual Journal closed-handle rejection after the summary
      // terminal committed; no append method is replaced or made to throw.
      beforeRejectedAppend = readFileSync(h.path);
      h.session.journal.close();
    }
    return true;
  });
  protocol.onResult = (_request, result) => { if (result.text === SHORT_SUMMARY) summaryReturned = true; };
  assert.deepEqual(await bounded((await h.session.submit('r1', 'question')).wait()), { status: 'failed', code: 'session-closed' });
  await bounded(h.session.whenIdle());
  assert.ok(beforeRejectedAppend !== undefined);
  assert.deepEqual(readFileSync(h.path), beforeRejectedAppend);
  assert.equal(protocol.requests.length, 4);
  const [span] = compactions(h.session);
  assert.equal(span.replacement, undefined);
  assert.ok([...requests(h.session).values()].every(record => record.replaces === undefined));
  const attempt = h.session.journal.records.get(`attempt:${span.summary}:1`) as { status: string };
  assert.equal(attempt.status, 'succeeded');
  assert.ok(original(h.session, span.historyId).every(message => !message.content.startsWith(NOTE)));
  await h.server.close();
  const cold = h.reopen(new Script([]));
  const restored = compactions(cold);
  assert.equal(restored.length, 1);
  assert.equal(restored[0].replacement, undefined);
  assert.deepEqual(original(cold, span.historyId), original(h.session, span.historyId));
});

for (const kind of ['interactive', 'workflow'] as const) {
  for (const decision of [false, null] as const) {
    test(`${kind} adoption rechecks execute ${decision === false ? 'denial' : 'unknown'} after a held summary`, async t => {
      const measuredSummary: ModelResult = { ...text(SHORT_SUMMARY), usage: { input: 31, output: 9 }, finalFields: ['input', 'output'] };
      const protocol = new Script(kind === 'interactive'
        ? [text(REPLY), measuredSummary, text('done')]
        : [...investigationScript().slice(0, 3), measuredSummary, tool('end', '{"answer":"found"}')]);
      protocol.holdSummary = true;
      let execute: boolean | null = true;
      const decisions: (boolean | null)[] = [];
      const h = harness(t, protocol, kind, access => {
        if (access.action === 'execute' && access.tool === undefined) { decisions.push(execute); return execute; }
        return true;
      });
      if (kind === 'interactive') assert.deepEqual(await bounded((await h.session.submit('r1', 'q1')).wait()), { status: 'completed', output: REPLY });
      const submission = await h.session.submit(kind === 'interactive' ? 'r2' : 'r1', kind === 'interactive' ? QUESTION : 'question');
      await bounded(protocol.started.promise);
      const [span] = compactions(h.session);
      const before = structuredClone(original(h.session, span.historyId));
      execute = decision;
      protocol.released.resolve();
      assert.deepEqual(await bounded(submission.wait()), decision === false
        ? { status: 'failed', code: 'forbidden' }
        : { status: 'blocked', code: 'authorization-unavailable' });
      await bounded(h.session.whenIdle());
      assert.ok(decisions.includes(decision));
      assert.equal(protocol.requests.length, kind === 'interactive' ? 2 : 4, 'no answer is dispatched after the summary');
      assert.equal(compactions(h.session)[0].replacement, undefined, 'revoked execution never adopts the candidate');
      assert.ok([...requests(h.session).values()].every(record => record.replaces === undefined));
      assert.deepEqual(original(h.session, span.historyId), before);
      assert.equal(h.session.journal.records.has(`attempt:${span.source}:1`), false);
      const attempt = h.session.journal.records.get(`attempt:${span.summary}:1`) as { status: string; usage: unknown; finalFields: string[] };
      assert.equal(attempt.status, 'succeeded');
      assert.deepEqual(attempt.usage, measuredSummary.usage, 'the sampled summary remains spend even though it cannot be adopted');
      assert.deepEqual(attempt.finalFields, ['input', 'output']);
      assert.ok(lines(h.path).every(line => line.changes.every(change => change.id !== `compaction:${span.source}` || change.value.replacement === undefined)));
    });
  }
}

for (const response of [true, false]) {
  test(`a cancellation reentered by adoption execute takes priority over its ${response ? 'allow' : 'deny'} result`, async t => {
    const protocol = new Script(investigationScript());
    protocol.holdSummary = true;
    let summaryReturned = false;
    let cancellation: ReturnType<Session['cancel']> | undefined;
    const h = harness(t, protocol, 'workflow', access => {
      if (summaryReturned && cancellation === undefined && access.action === 'execute' && access.tool === undefined) {
        cancellation = h.session.cancel();
        return response;
      }
      return true;
    });
    protocol.onResult = (_request, result) => { if (result.text === SHORT_SUMMARY) summaryReturned = true; };
    const submission = await h.session.submit('r1', 'question');
    await bounded(protocol.started.promise);
    protocol.released.resolve();
    assert.deepEqual(await bounded(submission.wait()), { status: 'cancelled' });
    assert.ok(cancellation !== undefined);
    assert.deepEqual(await bounded(cancellation), { status: 'cancelled' });
    await bounded(h.session.whenIdle());
    assert.equal(protocol.requests.length, 4);
    const [span] = compactions(h.session);
    assert.equal(span.replacement, undefined);
    assert.ok([...requests(h.session).values()].every(record => record.replaces === undefined));
    assert.equal((h.session.journal.records.get(`attempt:${span.summary}:1`) as { status: string }).status, 'succeeded');
  });
}

test('summary completion rechecks original tool resources before adopting or dispatching an answer', async t => {
  let allowed = true;
  const reads: boolean[] = [];
  const protocol = new Script(investigationScript());
  const h = harness(t, protocol, 'workflow', access => {
    if (access.action === 'read' && access.tool?.name === 'fetch') { reads.push(allowed); return allowed; }
    return true;
  });
  protocol.onResult = (_request, result) => { if (result.text === SHORT_SUMMARY) allowed = false; };
  assert.deepEqual(await bounded((await h.session.submit('r1', 'question')).wait()), { status: 'failed', code: 'forbidden' });
  await bounded(h.session.whenIdle());
  assert.ok(reads.includes(false));
  assert.equal(protocol.requests.length, 4);
  const [span] = compactions(h.session);
  assert.equal(span.replacement, undefined);
  assert.ok([...requests(h.session).values()].every(record => record.replaces === undefined));
});

test('adopted compaction and cold reopen recheck a p1 page through its original producer', async t => {
  const body = 'Q'.repeat(20_000);
  let formats = 0;
  let allow = true;
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest) {
    if (request.payload.tools === undefined) {
      yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop' };
      return;
    }
    const lastUser = [...request.payload.messages].reverse().find(message => message.role === 'user');
    if (lastUser?.content.startsWith('u'.repeat(8))) {
      yield { type: 'result', text: 'done', stop: 'stop' };
      return;
    }
    const paged = [...request.payload.messages].reverse().find(message => message.role === 'tool' && message.content.includes('"nextOffset"'));
    if (paged) {
      yield { type: 'result', text: 'paged', stop: 'stop' };
      return;
    }
    const produced = [...request.payload.messages].reverse().find(message => message.role === 'tool' && message.content.includes('[truncated model text'));
    if (produced) {
      const marker = /read_artifact\((\{.*\})\)$/.exec(produced.content);
      assert.ok(marker);
      const args = JSON.parse(marker[1]) as { artifactRef: string };
      yield {
        type: 'result', text: '', stop: 'tools',
        toolCalls: [
          { id: 'side', name: 'fetch', arguments: '{"q":"side"}' },
          { id: 'page', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: args.artifactRef, offset: 0, limit: 64 }) },
        ],
      };
      return;
    }
    yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'first', name: 'fetch', arguments: '{"q":"0"}' }] };
  } };
  const h = harness(t, protocol, 'interactive', access => {
    if (!allow && access.action === 'read' && access.sources?.includes('vault')) return false;
    return true;
  }, 16_000, { toolText: body, sources: ['vault'], onFormat: () => { formats += 1; } });
  assert.deepEqual(await bounded((await h.session.submit('r1', 'q1')).wait()), { status: 'completed', output: 'paged' });
  const question = 'u'.repeat(36_000);
  assert.deepEqual(await bounded((await h.session.submit('r2', question)).wait()), { status: 'completed', output: 'done' });
  await bounded(h.session.whenIdle());
  const [span] = compactions(h.session);
  assert.ok(span?.replacement !== undefined);
  const stored = original(h.session, 'main');
  const mixed = stored.find(message => message.toolCalls?.some(call => call.name === 'fetch') && message.toolCalls.some(call => call.name === 'read_artifact'));
  assert.ok(mixed, 'the ordinary tool and read_artifact stay paired in one declaration');
  const receipts = stored.filter(message => message.role === 'tool');
  assert.equal(receipts.filter(message => message.name === 'fetch').length, 2);
  assert.equal(receipts.filter(message => message.name === 'read_artifact' && message.isError !== true).length, 1);
  assert.equal(h.executed.length, 2);
  assert.equal(formats, 2);
  assert.ok(h.session.toolFacts({ requestId: 'r1', conversationId: 'main' }).items.some(item => item.name === 'read_artifact' && item.status === 'completed'));
  assert.equal(h.session.messages().messages.at(-1)?.content, 'done');
  await h.server.close();
  const coldProtocol = new Script([]);
  const cold = h.reopen(coldProtocol);
  assert.equal(cold.messages().messages.at(-1)?.content, 'done');
  assert.ok(cold.toolFacts({ requestId: 'r1', conversationId: 'main' }).items.some(item => item.name === 'read_artifact' && item.status === 'completed'));
  assert.equal(h.executed.length, 2);
  assert.equal(formats, 2);
  assert.equal(coldProtocol.requests.length, 0);
  allow = false;
  assert.throws(() => cold.messages(), (error: unknown) => error instanceof ServiceError && error.code === 'forbidden');
  assert.throws(() => cold.toolFacts({ requestId: 'r1', conversationId: 'main' }), (error: unknown) => error instanceof ServiceError && error.code === 'forbidden');
  assert.deepEqual(await bounded((await cold.submit('r3', 'again')).wait()), { status: 'failed', code: 'forbidden' });
  assert.equal(coldProtocol.requests.length, 0);
  assert.equal(h.executed.length, 2);
  assert.equal(formats, 2);
});
