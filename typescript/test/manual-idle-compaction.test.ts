import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, ServiceError } from '../src/index.js';
import type { CompactRequest } from '../src/index.js';
import { HEADINGS, NOTE, type CompactionRecord } from '../src/core/context/compaction.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { executeRecall } from '../src/session/recall.js';
import { logicalModelCalls, remainingSharedModelCalls } from '../src/core/execution/treeQuota.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { captureHistory, readContext } from '../src/session/history.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const summary = HEADINGS.map(heading => `${heading}\n简`).join('\n');
class Protocol implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  readonly entered = Promise.withResolvers<void>();
  readonly release = Promise.withResolvers<void>();
  hold = false;
  answer = 'original'.repeat(1000);
  candidate = summary;
  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.requests.push(request);
    const maintenance = request.payload.messages[1]?.content.startsWith('Historical source only;');
    if (maintenance && this.hold) { this.entered.resolve(); await this.release.promise; }
    yield { type: 'result', stop: 'stop', text: maintenance ? this.candidate : this.answer, usage: { input: 31, output: 7 } };
  }
}
function fixture(t: TestContext) {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-manual-'));
  const protocol = new Protocol();
  let authorize: Authorize = () => true;
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.',
    configuration: { conversations: { main: { model: ['prov/text', 'prov/small'] } } } });
  const provider = { ...PROVIDER, models: [...PROVIDER.models, { id: 'small', contextTokens: 1800, maxOutputTokens: 512 }] };
  const server = createAgentServer({ dataDir: dir, channels: [channel], providers: [provider], protocol,
    resolveCredential: () => 'key', authorize: access => authorize(access) }) as AgentServer;
  const session = server.createSession({ channel: 'chat', sessionId: crypto.randomUUID(), principal: PRINCIPAL });
  t.after(async () => { protocol.release.resolve(); await server.close(); rmSync(dir, { recursive: true, force: true }); });
  return { session, protocol, setAuthority(next: Authorize) { authorize = next; } };
}
function request(session: Session, operationId: string): CompactRequest {
  return { operationId, expectedHead: session.safePoints().branch! };
}
async function turn(session: Session, id: string) {
  assert.equal((await (await session.submit(id, id)).wait()).status, 'completed');
  await session.whenIdle();
}
function error(code: string, status = 409) {
  return (e: unknown) => e instanceof ServiceError && e.code === code && e.status === status;
}

test('manual admission validates, checks current authority, and records empty/retained-prefix noops', async t => {
  const { session, protocol, setAuthority } = fixture(t);
  const op = request(session, 'a');
  const before = session.journal.seq;
  await assert.rejects(session.compact({ ...op, extra: true } as CompactRequest), error('invalid-input', 400));
  await assert.rejects(session.compact({ ...op, operationId: '/' }), error('invalid-request-id', 400));
  await assert.rejects(session.compact({ ...op, expectedHead: { ...op.expectedHead, head: '' } }), error('invalid-head', 400));
  await assert.rejects(session.compact({ ...op, expectedHead: { ...op.expectedHead, head: 'stale' } }), error('stale-branch'));
  session.availableHash += 'drift';
  await assert.rejects(session.compact(op), error('implementation-incompatible'));
  session.availableHash = session.boundHash!;
  for (const action of ['configure', 'execute']) {
    for (const decision of [false, null]) {
      setAuthority(access => access.action === action ? decision : true);
      await assert.rejects(session.compact(op), decision === false ? error('forbidden', 403) : error('authorization-unavailable', 503));
    }
  }
  assert.equal(session.journal.seq, before);
  setAuthority(access => access.action !== 'read');
  const created = await session.compact(op);
  assert.equal(created.created, true); assert.equal(created.status, 'noop'); assert.equal(created.reason, 'nothing-to-compact');
  await assert.rejects(session.compact(op), error('forbidden', 403));
  await assert.rejects(session.compact({ ...op, expectedHead: { ...op.expectedHead, branchId: 'other' } }), error('compaction-id-conflict'));
  assert.equal(session.journal.seq, before + 1);
  setAuthority(access => access.action === 'read');
  assert.deepEqual(await session.compact(op), { ...created, created: false });
  setAuthority(() => true); protocol.answer = 'short'; await turn(session, 'short');
  assert.equal((await session.compact(request(session, 'tail'))).status, 'noop');
  assert.equal(protocol.requests.length, 1);
});

test('manual adoption keeps timeline, charges session only, feeds recall, rolls and inherits at the next point', async t => {
  const { session, protocol } = fixture(t);
  await turn(session, 'same'); await turn(session, 'two');
  const points = session.safePoints(); const original = session.messages().messages;
  const same = request(session, 'same');
  const first = await session.compact(same);
  assert.equal(first.status, 'adopted', JSON.stringify(first));
  assert.deepEqual(session.safePoints().items, points.items); assert.deepEqual(session.safePoints().branch, points.branch);
  assert.deepEqual(session.messages().messages, original);
  assert.equal((await session.compact(request(session, 'covered'))).status, 'noop');
  assert.equal(protocol.requests.length, 3);
  const usage = session.usage();
  assert.equal(usage.totals.attempts, 3); assert.equal(usage.byModel[0].usage.attempts, 3);
  assert.equal(usage.byOrigin.find(row => row.origin === 'manual-compaction')?.usage.attempts, 1);
  assert.equal(usage.byPurpose.find(row => row.purpose === 'summary')?.usage.tokens.input.observed, 31);
  for (const requestId of ['same', 'two']) {
    assert.equal(session.usage({ requestId }).totals.attempts, 1); assert.equal(logicalModelCalls(session.journal.records, requestId), 1);
  }
  const fact = session.journal.records.get('compaction:manual:same') as CompactionRecord;
  assert.equal(fact.replacement, undefined); assert.equal(fact.adoptedOp, 'same');
  assert.equal(session.activity().requests.find(r => r.requestRef === fact.summary)?.origin, 'manual-compaction');
  assert.ok(session.response(fact.summary)); assert.ok(session.context(fact.summary));
  await turn(session, 'next');
  const answer = protocol.requests.at(-1)!.payload;
  assert.ok(answer.messages.some(m => m.content.includes(NOTE) && m.content.includes(summary)));
  for (const name of ['recall', 'read_artifact']) assert.ok(answer.tools?.some(tool => tool.name === name));
  const recall = (args: unknown) => {
    const [key, value] = [...session.journal.records].findLast(([id, value]) => id.startsWith('request:') && (value as FrozenRequest).purpose === 'answer')!;
    return JSON.parse(executeRecall(session, args, key.slice(8), value as FrozenRequest));
  };
  const priorRef = recall({ query: 'original' }).evidence[0].ref;
  assert.equal(recall({ ref: priorRef, offset: 0, limit: 8 }).text, 'original');
  const pNext = session.safePoints().items.at(-1)!;
  const second = await session.compact(request(session, 'rolling'));
  assert.equal(second.status, 'adopted', JSON.stringify(second));
  const rolled = session.journal.records.get('compaction:manual:rolling') as CompactionRecord;
  assert.equal(rolled.previous, fact.source); assert.equal(rolled.from, fact.from); assert.ok(rolled.to > fact.to);
  assert.ok(protocol.requests.at(-1)!.payload.messages[1].content.includes(NOTE));
  protocol.answer = 'done';
  await turn(session, 'after-roll');
  assert.throws(() => recall({ ref: priorRef }), error('recall-not-found', 404));
  assert.equal(remainingSharedModelCalls(session.journal.records, { selection: { limits: { maxModelCalls: 2 } } }, 'same'), 1);
  session.rewind({ ...request(session, 'inherit'), pointId: pNext.pointId });
  assert.equal(readContext(session, captureHistory(session)).compaction?.source, fact.source);
  session.rewind({ ...request(session, 'earlier'), pointId: points.items.at(-1)!.pointId });
  assert.equal(readContext(session, captureHistory(session)).compaction, null);
});

test('a configuration change during an in-flight manual summary is effective for the next admission', async t => {
  const { session, protocol } = fixture(t);
  await turn(session, 'one'); await turn(session, 'two'); protocol.hold = true;
  const op = request(session, 'freeze'); const running = session.compact(op);
  await protocol.entered.promise;
  session.configure({ conversations: { main: { model: 'prov/small' } } }, { branchId: op.expectedHead.branchId });
  protocol.release.resolve(); assert.equal((await running).status, 'adopted');
  const record = session.journal.records.get('compaction:manual:freeze') as CompactionRecord;
  assert.equal((session.journal.records.get(`request:${record.summary}`) as FrozenRequest).model, 'prov/text');
  await session.compact(request(session, 'new-default'));
  assert.equal((session.journal.records.get('compaction-op:new-default') as { model: string }).model, 'prov/small');
});

test('nonempty oversize source fails without a send; invalid and non-shortening candidates spend one attempt each', async t => {
  const { session, protocol } = fixture(t);
  await turn(session, 'one'); await turn(session, 'two');
  const branchId = session.safePoints().branch!.branchId;
  session.configure({ conversations: { main: { model: 'prov/small' } } }, { branchId });
  const failed = await session.compact(request(session, 'oversize'));
  assert.equal(failed.status, 'failed'); assert.equal(failed.reason, 'context-budget'); assert.equal(protocol.requests.length, 2);
  session.configure({}, { branchId });
  for (const [id, candidate] of [['invalid', 'plain'], ['reference', summary + '\n[ref:absent]'], ['long', summary + 'x'.repeat(9000)]]) {
    protocol.candidate = candidate;
    const calls: number = protocol.requests.length;
    const result = await session.compact(request(session, id));
    assert.equal(result.status, 'failed'); assert.equal(result.reason, 'compaction-rejected');
    assert.equal(protocol.requests.length, calls + 1); assert.equal(readContext(session, captureHistory(session)).compaction, null);
  }
});

test('pending maintenance excludes all writes, joins idle, and scoped cancellation isolates the next input', async t => {
  const { session, protocol } = fixture(t);
  await turn(session, 'one'); await turn(session, 'two'); protocol.hold = true;
  const op = request(session, 'later'); const pointId = session.safePoints().items.at(-1)!.pointId;
  const running = session.compact(op); await protocol.entered.promise;
  const seq = session.journal.seq;
  const replay = await session.compact(op); assert.equal(replay.created, false); assert.equal(replay.status, 'pending');
  await assert.rejects(session.compact({ ...op, expectedHead: { ...op.expectedHead, head: 'other' } }), error('compaction-id-conflict'));
  await assert.rejects(session.compact({ ...op, operationId: 'other' }), error('compaction-busy'));
  for (const mode of ['followUp', 'steer'] as const) await assert.rejects(session.submit('new', 'q', { mode }), error('compaction-busy'));
  await assert.rejects(session.interruptAndSend('new', 'q'), error('compaction-busy'));
  assert.throws(() => session.rewind({ ...op, pointId }), error('rewind-busy'));
  assert.throws(() => session.rebind({ expectedHead: op.expectedHead, implementationHash: session.availableHash }), error('session-busy'));
  await assert.rejects(session.cancel('unknown-turn'), error('nothing-to-cancel'));
  assert.equal(session.journal.seq, seq);
  let idle = false; const waiting = session.whenIdle().then(() => { idle = true; });
  await Promise.resolve(); assert.equal(idle, false);
  await session.cancel(); protocol.release.resolve(); await waiting;
  assert.equal((await running).status, 'cancelled'); assert.equal(readContext(session, captureHistory(session)).compaction, null);
  assert.equal(session.stopAddresses('later'), false); protocol.hold = false; protocol.answer = 'after';
  await turn(session, 'later');
});

test('an active or queued business turn refuses a fresh compaction without a journal revision', async t => {
  const { session } = fixture(t);
  const first = session.submit('running', 'first');
  const queued = session.submit('queued', 'second');
  const op = request(session, 'busy'); const seq = session.journal.seq;
  const rejected = session.compact(op);
  assert.equal(session.journal.seq, seq);
  await assert.rejects(rejected, error('compaction-busy'));
  assert.equal(session.journal.records.has('compaction-op:busy'), false);
  assert.equal((await (await first).wait()).status, 'completed');
  assert.equal((await (await queued).wait()).status, 'completed');
});

test('synchronous authorization callbacks serialize compact with competing compact and submit', async t => {
  const { session, setAuthority } = fixture(t);
  const op = request(session, 'winner'); let entered: Promise<unknown> | undefined;
  setAuthority(access => {
    if (access.action === 'configure') { setAuthority(() => true); entered = session.compact(op); }
    return true;
  });
  const replay = await session.compact(op); await entered;
  assert.equal(replay.created, false); assert.equal(session.journal.versions('compaction-op:winner').length, 1);
  const outer = request(session, 'loser');
  setAuthority(access => {
    if (access.action === 'execute') { setAuthority(() => true); entered = session.submit('input', 'q'); }
    return true;
  });
  await assert.rejects(session.compact(outer), error('stale-branch')); await entered;
  assert.equal(session.journal.records.has('compaction-op:loser'), false);
  await session.whenIdle();
  await turn(session, 'two'); const inner = request(session, 'inner');
  setAuthority(access => {
    if (access.action === 'submit') { setAuthority(() => true); entered = session.compact(inner); }
    return true;
  });
  await assert.rejects(session.submit('outer', 'q'), error('compaction-busy')); await entered;
  assert.equal(session.journal.records.has('input:outer'), false);
});
