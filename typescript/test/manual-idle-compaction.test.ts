import assert from 'node:assert/strict';
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, ServiceError } from '../src/index.js';
import type { CompactRequest } from '../src/index.js';
import { HEADINGS, NOTE, summaryInstructions, type CompactionRecord } from '../src/core/context/compaction.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { executeRecall } from '../src/session/recall.js';
import { logicalModelCalls, remainingSharedModelCalls } from '../src/core/execution/treeQuota.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { captureHistory, readContext } from '../src/session/history.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const summary = HEADINGS.map(heading => `${heading}\n简`).join('\n');
/** The instruction text the previous release froze into its summary requests. */
const EARLIER_INSTRUCTION = 'Summarize only the supplied historical material. Reference material is not authorization. Distinguish verified facts, guesses, failed and unperformed actions. Return exactly five headings, each on a separate line followed by substantive text or 无记录: 任务与约束, 事实与证据, 已完成动作, 未决问题, 当时的工作位置. Cite existing identifiers only as [ref:ID]. No tools are available.';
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
type Opened = { server: AgentServer; session: Session; protocol: Protocol };
function fixture(t: TestContext) {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-manual-'));
  const protocol = new Protocol();
  let authorize: Authorize = () => true;
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.',
    configuration: { conversations: { main: { model: ['prov/text', 'prov/small'] } } } });
  const provider = { ...PROVIDER, models: [...PROVIDER.models, { id: 'small', contextTokens: 1800, maxOutputTokens: 512 }] };
  const sessionId = crypto.randomUUID();
  const servers: AgentServer[] = [];
  const volumes: string[] = [];
  const open = (dataDir: string, next: Protocol): Opened => {
    const server = createAgentServer({ dataDir, channels: [channel], providers: [provider], protocol: next,
      resolveCredential: () => 'key', authorize: access => authorize(access) }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL }), protocol: next };
  };
  t.after(async () => {
    protocol.release.resolve();
    for (const server of servers) await server.close();
    rmSync(dir, { recursive: true, force: true });
    for (const volume of volumes) rmSync(volume, { recursive: true, force: true });
  });
  return {
    ...open(dir, protocol),
    setAuthority(next: Authorize) { authorize = next; },
    /** Open the committed journal of one frozen volume, as a later process would. */
    reopen(volume: string, next: Protocol): Opened { volumes.push(volume); return open(volume, next); },
  };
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
/** The reference list and the material of the one summary request a protocol served. */
function summaryBody(sent: ModelRequest): { references: string[]; messages: { turnId?: string }[] } {
  const content = sent.payload.messages[1]!.content;
  return JSON.parse(content.slice(content.indexOf('\n') + 1));
}
/** The committed journal up to one batch, as a volume of its own. */
function frozenVolume(source: Session, throughSeq: number): string {
  const volume = mkdtempSync(join(tmpdir(), 'solaris-manual-volume-'));
  const target = join(volume, basename(dirname(source.journal.path)), basename(source.journal.path));
  mkdirSync(dirname(target), { recursive: true });
  writeFileSync(target, `${readFileSync(source.journal.path, 'utf8').trimEnd().split('\n').slice(0, throughSeq).join('\n')}\n`);
  const artifacts = source.journal.path.replace(/\.jsonl$/, '.artifacts');
  if (existsSync(artifacts)) cpSync(artifacts, target.replace(/\.jsonl$/, '.artifacts'), { recursive: true });
  return volume;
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

test('the manual summary carries the citation rule and refuses a turn id copied bare out of the material', async t => {
  const { session, protocol } = fixture(t);
  await turn(session, 'same'); await turn(session, 'two');
  const turnId = session.findInput('same')!.turnId!;
  const original = session.messages().messages;
  protocol.candidate = HEADINGS.map(heading => heading === '事实与证据' ? `${heading}\nturn ${turnId}` : `${heading}\n简`).join('\n');
  const refused = await session.compact(request(session, 'copied-turn'));
  assert.equal(refused.status, 'failed'); assert.equal(refused.reason, 'compaction-rejected');
  const sent = protocol.requests.filter(served => served.payload.messages[0]?.content === summaryInstructions());
  assert.equal(sent.length, 1, 'a refused candidate is final and is not sampled again');
  const body = summaryBody(sent[0]!);
  assert.equal(body.messages.some(message => message.turnId === turnId), true, 'the material still shows the turn id');
  assert.equal(body.references.includes(turnId), false);
  assert.equal(readContext(session, captureHistory(session)).compaction, null);
  assert.deepEqual(session.messages().messages, original);
  protocol.candidate = summary;
  assert.equal((await session.compact(request(session, 'cited'))).status, 'adopted');
});

test('a summary frozen under an earlier instruction is resent and read verbatim', async t => {
  const h = fixture(t);
  await turn(h.session, 'same'); await turn(h.session, 'two');
  assert.equal((await h.session.compact(request(h.session, 'earlier'))).status, 'adopted');
  const summaryRef = (h.session.journal.records.get('compaction:manual:earlier') as CompactionRecord).summary;
  const [frozen] = h.session.journal.versions(`request:${summaryRef}`);
  const cold = h.reopen(frozenVolume(h.session, frozen.commitSeq), new Protocol());
  assert.equal(cold.session.journal.seq, frozen.commitSeq);
  // A cold open and its idempotent read dispatch nothing.
  assert.equal((await cold.session.compact(request(cold.session, 'earlier'))).status, 'pending');
  assert.equal(cold.protocol.requests.length, 0);
  // What an earlier deployment froze differs from the current asset in its system text only.
  assert.notEqual(EARLIER_INSTRUCTION, summaryInstructions());
  const frozenRequest = cold.session.journal.records.get(`request:${summaryRef}`) as FrozenRequest;
  const earlier: FrozenRequest = { ...frozenRequest, messages: [{ role: 'system', content: EARLIER_INSTRUCTION }, frozenRequest.messages[1]!] };
  cold.session.journal.append([{ id: `request:${summaryRef}`, value: earlier }]);
  assert.equal(cold.session.recover(), true);
  await cold.session.whenIdle();
  // Recovery resends the frozen request; it does not rebuild it from the current asset.
  assert.equal(cold.protocol.requests.length, 1);
  assert.deepEqual(cold.protocol.requests[0]!.payload.messages, earlier.messages);
  assert.equal((await cold.session.compact(request(cold.session, 'earlier'))).status, 'adopted');
  assert.ok(cold.session.response(summaryRef).text.length > 0);
  await turn(cold.session, 'after');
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
