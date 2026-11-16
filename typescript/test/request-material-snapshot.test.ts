/** Conversation requests retain the actual History preparation through compaction. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineWorkflowChannel, defineLoopChannel, defineTool, ModelError } from '../src/index.js';
import type { ModelRequest, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { CompactionRecord } from '../src/core/context/compaction.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import { buildInteractiveMessages } from '../src/core/context/messages.js';
import { captureHistory, readContext } from '../src/session/history.js';
import type { HistorySnapshot } from '../src/session/history.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';

type Source = { branchId: string | null; head: string | null; untilCommit: number; conversationKey: string; conversationId: string; range?: { from: number; to: number } };
type Request = FrozenRequest & { historySource?: Source };
type Server = ReturnType<typeof createAgentServer>;
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
const text = (value: string): ModelResult => ({ text: value, stop: 'stop' });
const call = (name: string): ModelResult => ({ text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: name === 'end' ? '{"answer":"done"}' : '{}' }] });
class Script implements ProviderProtocol {
  readonly sent: ModelRequest[] = [];
  inspect?: () => void;
  constructor(private readonly results: (ModelResult | ModelError)[]) {}
  async *stream(request: ModelRequest) {
    this.sent.push(structuredClone(request)); this.inspect?.();
    assert.equal(Object.hasOwn(request.payload, 'historySource'), false);
    const result = this.results.shift(); assert.ok(result, 'unexpected dispatch');
    if (result instanceof ModelError) throw result;
    yield { type: 'result' as const, ...result };
  }
}
function requests(session: Session): Map<string, Request> {
  // 片 4 hydrate：先翻转恢复窗口（一次公开读），再取与 dense 一致的逻辑记录。
  session.journal.snapshot();
  return new Map([...session.journal.records].filter(([id]) => id.startsWith('request:')).map(([id, value]) => [id.slice(8), value as Request]));
}
function harness(t: TestContext, kind: 'interactive' | 'workflow' | 'loop', protocol: Script) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-request-material-'));
  const servers: Server[] = []; const snapshots: HistorySnapshot[] = [];
  let effect: (() => void) | undefined;
  let session: Session;
  const fetch = defineTool({ name: 'fetch', description: 'Fetch.', parameters: { type: 'object' }, execute: () => 'x'.repeat(6000), toModel: value => value });
  const common = { name: kind, version: '1', execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', tools: ['fetch'], end: END } } }, initial: () => ({}), advance: async (_p: unknown, ctx: import('../src/index.js').WorkflowContext) => ctx.finish(await ctx.investigate('probe', 'probe', 'material')) };
  const channel = kind === 'interactive' ? defineInteractiveChannel({ name: kind, version: '1', model: 'prov/text', instructions: 'Chat.' }) : kind === 'workflow' ? defineWorkflowChannel(common) : defineLoopChannel({ ...common, intervalMs: 3600000 });
  const sessionId = randomUUID();
  const open = (next: Script) => {
    const server = createAgentServer({ dataDir, channels: [channel], registeredTools: [fetch], providers: [{ ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] }], protocol: next, resolveCredential: () => 'secret', authorize: access => {
      if (access.action === 'read' && access.tool === undefined && session !== undefined) {
        snapshots.push(captureHistory(session));
        const callback = effect; effect = undefined; callback?.();
      }
      return true;
    } }) as AgentServer;
    servers.push(server); session = server.createSession({ channel: kind, sessionId, principal: PRINCIPAL }) as Session;
    return { server, session };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { ...open(protocol), snapshots, open, onRead: (callback: () => void) => { effect = callback; } };
}
async function complete(session: Session, id = 'job', content = 'question') {
  assert.equal((await (await session.submit(id, content)).wait()).status, 'completed'); await session.whenIdle();
}
function assertPrepared(session: Session, snapshots: HistorySnapshot[], ref: string, record: Request) {
  assert.ok(record.historySource, 'answer must persist its actual History source');
  const source = record.historySource;
  const snapshot = snapshots.find(item => item.untilCommit === source.untilCommit && item.branchId === source.branchId && item.head === source.head);
  assert.ok(snapshot, 'source must be an actual read preparation snapshot');
  assert.deepEqual(Object.keys(source).sort(), ['branchId', 'head', 'untilCommit', 'conversationKey', 'conversationId'].sort());
  assert.equal((snapshot.records.get(source.conversationKey) as { conversationId: string }).conversationId, source.conversationId);
  const prepared = readContext(session, snapshot, source.conversationKey);
  assert.deepEqual(record.messages, buildInteractiveMessages(prepared.messages));
  assert.deepEqual((session.journal.versions(`request:${ref}`)[0].value as Request).historySource, source);
  assert.equal(record.contextBudget!.estimatedInputTokens, estimateInputTokens(record));
  if (record.origin === 'loop-round') assert.deepEqual([source.branchId, source.head], [null, null]);
}
for (const kind of ['interactive', 'workflow', 'loop'] as const) {
  test(`real ${kind} freezes the read snapshot before reentrant append and keeps it on warm/cold replay`, async t => {
    const protocol = new Script([kind === 'interactive' ? text('done') : call('end')]);
    const h = harness(t, kind, protocol);
    let basis: HistorySnapshot | undefined;
    h.onRead(() => {
      basis = captureHistory(h.session);
      h.session.appendBusiness([{ id: 'private:reentry', value: { appended: true } }]);
      // Reentrant reads do not replace the execution's preparation window.
      h.session.view();
    });
    await complete(h.session);
    const [ref, record] = [...requests(h.session)][0];
    assert.ok(basis); assertPrepared(h.session, h.snapshots, ref, record);
    assert.equal(record.historySource!.untilCommit, basis.untilCommit);
    assert.notEqual(record.historySource!.untilCommit, h.session.journal.versions(`request:${ref}`)[0].commitSeq - 1);
    const original = structuredClone(requests(h.session)); const bytes = readFileSync(h.session.journal.path);
    await complete(h.session); assert.equal(protocol.sent.length, 1);
    await h.server.close(); const coldProtocol = new Script([]); const cold = h.open(coldProtocol);
    assert.deepEqual(requests(cold.session), original); assert.deepEqual(readFileSync(cold.session.journal.path), bytes); assert.equal(coldProtocol.sent.length, 0);
  });
  test(`real ${kind} summary retries preserve source and exact physical range without extra batches`, async t => {
    const protocol = new Script(kind === 'interactive' ? [text('a'.repeat(12000)), new ModelError('transport', true), text(summary), text('done')] : [call('fetch'), call('fetch'), call('fetch'), new ModelError('transport', true), text(summary), call('end')]);
    const h = harness(t, kind, protocol);
    if (kind === 'interactive') { await complete(h.session, 'first', 'q1'); await complete(h.session, 'second', 'u'.repeat(6000)); } else await complete(h.session);
    const fact = [...h.session.journal.records].find(([id]) => id.startsWith('compaction:'))![1] as CompactionRecord;
    assert.ok(fact.replacement);
    const saved = requests(h.session); const source = saved.get(fact.source)!; const summarizing = saved.get(fact.summary)!; const replacement = saved.get(fact.replacement)!;
    assertPrepared(h.session, h.snapshots, fact.source, source);
    assert.deepEqual(summarizing.historySource, { ...source.historySource, range: { from: fact.from, to: fact.to } });
    assert.deepEqual(replacement.historySource, source.historySource);
    assert.notEqual(summarizing.historySource, source.historySource); assert.notEqual(replacement.historySource, source.historySource);
    const versions = h.session.journal.versions(`request:${fact.source}`);
    assert.deepEqual((versions[0].value as Request).historySource, source.historySource); assert.equal(source.compactionAttempted, true);
    const summaryVersions = h.session.journal.versions(`request:${fact.summary}`);
    assert.ok(summaryVersions.every(version => JSON.stringify((version.value as Request).historySource) === JSON.stringify(summarizing.historySource)));
    const attempts = [...h.session.journal.records].filter(([id]) => id.startsWith(`attempt:${fact.summary}:`)).map(([, value]) => value as { number: number; status: string });
    assert.deepEqual(attempts.map(value => [value.number, value.status]), [[1, 'failed'], [2, 'succeeded']]);
    const summaryAt = kind === 'interactive' ? 1 : 3;
    assert.deepEqual(protocol.sent[summaryAt], protocol.sent[summaryAt + 1]);
    const rows = readFileSync(h.session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as { changes: { id: string; value: unknown }[] });
    const ids = (row: typeof rows[number]) => row.changes.map(change => change.id).filter(id => id !== 'current' && !id.startsWith('node:') && !id.startsWith('branch:'));
    assert.deepEqual(ids(rows.find(row => row.changes.some(change => change.id === `request:${fact.summary}`))!), [`request:${fact.source}`, `compaction:${fact.source}`, `request:${fact.summary}`]);
    assert.deepEqual(ids(rows.find(row => row.changes.some(change => change.id === `request:${fact.replacement}`))!), [`compaction:${fact.source}`, `request:${fact.replacement}`]);
    for (const record of [source, summarizing, replacement]) assert.equal(record.contextBudget!.estimatedInputTokens, estimateInputTokens(record));
    const original = structuredClone(saved); const bytes = readFileSync(h.session.journal.path);
    await h.server.close(); const coldProtocol = new Script([]); const cold = h.open(coldProtocol);
    assert.deepEqual(requests(cold.session), original); assert.deepEqual(readFileSync(cold.session.journal.path), bytes); assert.equal(coldProtocol.sent.length, 0);
  });
}

test('original answer basis survives an authorized rewind before a new branch answer', async t => {
  const protocol = new Script([text('first'), text('second')]);
  const h = harness(t, 'interactive', protocol); await complete(h.session, 'first');
  const [oldRef, oldRequest] = [...requests(h.session)][0];
  const original = structuredClone(oldRequest.historySource);
  const points = h.session.safePoints(); assert.ok(points.branch);
  h.onRead(() => {
    h.session.rewind({ operationId: 'source-fork', pointId: points.items.at(-1)!.pointId, expectedHead: points.branch! });
  });
  h.session.messages();
  assert.notEqual(captureHistory(h.session).branchId, original!.branchId);
  assert.deepEqual(requests(h.session).get(oldRef)!.historySource, original);
  await complete(h.session, 'second');
  const [ref, request] = [...requests(h.session)].at(-1)!;
  assertPrepared(h.session, h.snapshots, ref, request);
  assert.notEqual(request.historySource!.branchId, original!.branchId);
  assert.deepEqual(requests(h.session).get(oldRef)!.historySource, original);
});

test('cold recovery under the same investigation key keeps the old lifecycle source', async t => {
  const h = harness(t, 'workflow', new Script([call('end')])); await complete(h.session);
  const [oldRef, oldRequest] = [...requests(h.session)][0];
  const original = structuredClone(oldRequest.historySource); assert.ok(original);
  const path = h.session.journal.path; await h.server.close();
  // A real committed prefix ending at pending is the crash point; no records are invented.
  const lines = readFileSync(path, 'utf8').trimEnd().split('\n');
  const pending = lines.findIndex(line => (JSON.parse(line) as { changes: { id: string; value: { status?: string } }[] }).changes.some(change => change.id === `attempt:${oldRef}:1` && change.value.status === 'pending'));
  assert.ok(pending >= 0); writeFileSync(path, lines.slice(0, pending + 1).join('\n') + '\n');
  const protocol = new Script([call('end')]); const cold = h.open(protocol);
  const before = readFileSync(path); assert.equal(protocol.sent.length, 0); assert.deepEqual(readFileSync(path), before);
  assert.deepEqual(requests(cold.session).get(oldRef)!.historySource, original);
  assert.equal(cold.session.recover(), true); await cold.session.whenIdle();
  assert.equal((await (await cold.session.submit('job', 'ignored')).wait()).status, 'completed');
  assert.equal(protocol.sent.length, 1);
  const [ref, request] = [...requests(cold.session)].at(-1)!;
  assertPrepared(cold.session, h.snapshots, ref, request);
  assert.equal(request.historySource!.conversationKey, original.conversationKey);
  assert.notEqual(request.historySource!.conversationId, original.conversationId);
  assert.deepEqual(requests(cold.session).get(oldRef)!.historySource, original);
});

test('old conversation requests without source remain absent on cold open', async t => {
  const h = harness(t, 'interactive', new Script([text('done')])); await complete(h.session);
  const [ref, record] = [...requests(h.session)][0];
  // A request committed before the private source existed. Commit that legacy
  // shape as one real revision instead of rewriting every earlier row: messages
  // naming this answer still resolve against the source saved at their own
  // physical commit, exactly as they did before the field was introduced.
  const { historySource: _source, ...legacy } = record;
  h.session.journal.append([{ id: `request:${ref}`, value: legacy }]);
  const path = h.session.journal.path; await h.server.close();
  const bytes = readFileSync(path);
  const protocol = new Script([]); const cold = h.open(protocol);
  assert.ok([...requests(cold.session).values()].every(record => !Object.hasOwn(record, 'historySource')));
  assert.deepEqual(readFileSync(path), bytes); assert.equal(protocol.sent.length, 0);
});
