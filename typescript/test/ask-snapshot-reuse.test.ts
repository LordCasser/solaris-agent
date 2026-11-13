/** Ask target history is materialized once per journal selection, not once per ask. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, ServiceError } from '../src/index.js';
import { ASK_INSTRUCTION } from '../src/core/conversation/delegation/message.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import type { CallRecord } from '../src/core/tool/records.js';
import type { HistorySnapshot } from '../src/session/history.js';
import { ASK_SNAPSHOT_CAPACITY, FactRead, askSnapshotRetained, clearAskSnapshots } from '../src/session/factRead.js';
import type { FactProducer } from '../src/session/factRead.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

const channel = defineGenerationChannel({ name: 'gen', version: 'ask-snapshot-v1', model: 'prov/text', instructions: 'Main.' });
const AT = '2026-01-01T00:00:00.000Z';
const error = (code: string, status = 503) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;

const CAPACITY = ASK_SNAPSHOT_CAPACITY;

function workspace(t: TestContext, authorize: Authorize = () => true) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-ask-snapshot-'));
  const server = createAgentServer({
    dataDir, channels: [channel], registeredTools: [], providers: [PROVIDER], authorize, protocol: new FakeProtocol(),
    resolveCredential: () => 'secret',
  }) as AgentServer;
  const open = () => server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: { ...PRINCIPAL } }) as Session;
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { open, session: open() };
}

function message(index: number, role: ConversationMessage['role'], content: string, extra: Partial<ConversationMessage> = {}): ConversationMessage {
  return { index, role, content, createdAt: AT, ...extra };
}

function quantile(samples: number[], ratio: number): number {
  const ordered = [...samples].sort((left, right) => left - right);
  const index = Math.min(ordered.length - 1, Math.max(0, Math.ceil(ordered.length * ratio) - 1));
  return ordered[index] ?? 0;
}

function valueJsonBytes(records: ReadonlyMap<string, unknown>): number {
  let bytes = 0;
  for (const value of records.values()) {
    if (value !== null && typeof value === 'object') bytes += Buffer.byteLength(JSON.stringify(value), 'utf8');
  }
  return bytes;
}

function sessionRecord(session: Session): Record<string, unknown> {
  const saved = session.journal.records.get('session');
  assert.ok(saved !== undefined && typeof saved === 'object' && saved !== null && !Array.isArray(saved));
  const record = saved as Record<string, unknown>;
  const existing = record.toolSources;
  const toolSources = existing !== null && typeof existing === 'object' && !Array.isArray(existing) ? { ...existing } : {};
  return { ...record, toolSources: { ...toolSources, conversation_message: ['docs'] } };
}

type Target = { cid: string; content: string };
type AskPlan = {
  callRef: string;
  question: string;
  requestId: string;
  conversationKey: string;
  target: string;
  historyUntilCommit: number;
  prefix: { role: 'user'; content: string }[];
};

function plan(index: number, historyUntilCommit: number, target: Target, conversationKey = 'sender-key'): AskPlan {
  return {
    callRef: `ask-${target.cid}-${historyUntilCommit}-${index}`,
    question: `q-${index}`,
    requestId: `req-${conversationKey}`,
    conversationKey,
    target: target.cid,
    historyUntilCommit,
    prefix: [{ role: 'user', content: target.content }],
  };
}

/** One sender page. Targets are already committed; physical carries the same bodies the selected snapshot will. */
function pageOf(saved: Record<string, unknown>, targets: readonly Target[], plans: readonly AskPlan[], untilCommit: number, seqs: ReadonlySet<number> | null = null, branchId: string | null = null, head: string | null = null): { physical: Map<string, unknown>; producers: FactProducer[] } {
  const sender = 'sender';
  const records: [string, unknown][] = [['session', saved]];
  const answers = new Set<string>();
  plans.forEach((item, index) => {
    const declared = index * 2;
    const received = declared + 1;
    const turnId = `turn-${item.requestId}`;
    records.push([`message:${sender}:${declared}`, message(declared, 'assistant', '', {
      turnId, requestId: item.requestId, toolCalls: [{ callRef: item.callRef, id: item.callRef, name: 'conversation_message', arguments: '{}' }],
    })]);
    if (!answers.has(item.requestId)) {
      answers.add(item.requestId);
      records.push([`request:answer:${item.requestId}`, {
        purpose: 'answer', owner: { turnId, submissionId: item.requestId, conversationKey: item.conversationKey },
      }]);
    }
    records.push([`request:ask:${item.callRef}`, {
      purpose: 'ask',
      owner: { turnId, submissionId: item.requestId, conversationKey: item.conversationKey },
      historyUntilCommit: item.historyUntilCommit,
      messages: [...item.prefix, { role: 'system', content: ASK_INSTRUCTION }, { role: 'user', content: item.question }],
    }]);
    records.push([`message:${sender}:${received}`, message(received, 'tool', 'answered', {
      turnId, requestId: item.requestId, callRef: item.callRef, name: 'conversation_message', isError: false,
    })]);
  });
  for (const target of targets) records.push([`message:${target.cid}:0`, message(0, 'user', target.content)]);
  const snapshot: HistorySnapshot = { branchId, head, untilCommit, seqs, records: new Map(records) };
  const producers: FactProducer[] = plans.map(item => {
    const call: CallRecord = {
      callRef: item.callRef, name: 'conversation_message', rawArguments: '{}', status: 'succeeded',
      prepared: { mode: 'ask', content: item.question, conversationId: item.target },
      evidence: { value: 'ok' }, turnId: `turn-${item.requestId}`, requestId: item.requestId,
    };
    return { snapshot, call, conversationId: sender };
  });
  return { physical: new Map(records), producers };
}

function countSnapshots(session: Session, body: () => void, tallyBytes = true): { maps: number; bytes: number } {
  const journal = session.journal as { snapshot: Session['journal']['snapshot'] };
  const original = journal.snapshot.bind(session.journal);
  let maps = 0;
  let bytes = 0;
  journal.snapshot = options => {
    maps += 1;
    const records = original(options);
    if (tallyBytes) bytes += valueJsonBytes(records);
    return records;
  };
  try {
    body();
    return { maps, bytes };
  } finally {
    journal.snapshot = original;
  }
}

function publishTarget(session: Session, target: Target): number {
  return session.journal.append([{ id: `message:${target.cid}:0`, value: message(0, 'user', target.content) }]);
}

test('one target selection is snapshotted once for many asks, including a new reader', { timeout: 180000 }, t => {
  const counted = { hosts: 0 };
  const { session } = workspace(t, access => {
    if (access.action === 'read' && access.tool?.name === 'conversation_message') counted.hosts += 1;
    return true;
  });
  const saved = sessionRecord(session);
  const target: Target = { cid: 'target', content: 'evidence' };
  publishTarget(session, target);
  const body = 'x'.repeat(4200);
  const perBatch = 220;
  const batches = 23;
  for (let batch = 0; batch < batches; batch += 1) {
    const changes = [];
    for (let row = 0; row < perBatch; row += 1) {
      const index = batch * perBatch + row;
      changes.push({ id: `pad:${index}`, value: { index, body } });
    }
    session.journal.append(changes);
  }
  const until = session.journal.seq;
  const one = session.journal.snapshot({ untilSeq: until });
  const oneBytes = valueJsonBytes(one);
  const plans = Array.from({ length: 52 }, (_, index) => plan(index, until, target));
  const built = pageOf(saved, [target], plans, until);
  assert.ok(oneBytes > 20_000_000, `fixture value JSON ${oneBytes} is below the audited prefix`);

  const before = [13, 26, 52].map(count => {
    const samples: number[] = [];
    for (let sample = 0; sample < 5; sample += 1) {
      const started = performance.now();
      for (let ask = 0; ask < count; ask += 1) session.journal.snapshot({ untilSeq: until });
      samples.push(performance.now() - started);
    }
    return { count, median: quantile(samples, 0.5), bytes: oneBytes * count, maps: count };
  });

  const after = [13, 26, 52].map(count => {
    const page = built.producers.slice(0, count);
    const samples: number[] = [];
    let observed = { maps: -1, bytes: -1, hosts: -1, rereadMaps: -1, freshMaps: -1 };
    for (let sample = 0; sample < 5; sample += 1) {
      clearAskSnapshots(session.journal);
      const started = performance.now();
      const measured = countSnapshots(session, () => {
        counted.hosts = 0;
        const material = new FactRead(session, built.physical);
        material.authorize(page);
        material.authorize(page);
      }, false);
      assert.equal(measured.maps, 1);
      samples.push(performance.now() - started);
      if (sample === 0) {
        clearAskSnapshots(session.journal);
        const first = countSnapshots(session, () => {
          counted.hosts = 0;
          new FactRead(session, built.physical).authorize(page);
        });
        const reread = countSnapshots(session, () => {
          counted.hosts = 0;
          new FactRead(session, built.physical).authorize(page);
        });
        const same = new FactRead(session, built.physical);
        same.authorize(page);
        const again = countSnapshots(session, () => {
          counted.hosts = 0;
          same.authorize(page);
        });
        observed = { maps: first.maps, bytes: first.bytes, hosts: counted.hosts, rereadMaps: reread.maps, freshMaps: again.maps };
      }
    }
    return { count, median: quantile(samples, 0.5), ...observed };
  });

  console.log(`ASK_SNAPSHOT ${before.map((row, index) => `N=${row.count} beforeMaps=${row.maps} beforeBytes=${row.bytes} beforeMedian=${row.median.toFixed(3)}ms afterMaps=${after[index].maps} afterBytes=${after[index].bytes} afterMedian=${after[index].median.toFixed(3)}ms hosts=${after[index].hosts} newReaderMaps=${after[index].rereadMaps}`).join(' ')}`);
  for (let index = 0; index < after.length; index += 1) {
    const cold = before[index];
    const warm = after[index];
    assert.equal(warm.maps, 1, `N=${warm.count} still built ${warm.maps} target snapshots`);
    assert.equal(warm.bytes, oneBytes, `N=${warm.count} copied ${warm.bytes} value JSON bytes`);
    assert.equal(warm.hosts, warm.count, `N=${warm.count} did not authorize every ask`);
    assert.equal(warm.freshMaps, 0, `N=${warm.count} same reader rebuilt a snapshot`);
    assert.equal(warm.rereadMaps, 0, `N=${warm.count} new reader rebuilt a snapshot`);
    assert.ok(warm.median < cold.median, `N=${warm.count} median ${warm.median}ms did not beat ${cold.median}ms`);
  }
});

test('different until or seq sets materialize apart; conversation identity does not mix messages', t => {
  const { session, open } = workspace(t);
  const saved = sessionRecord(session);
  const early: Target = { cid: 'early', content: 'early-body' };
  const late: Target = { cid: 'late', content: 'late-body' };
  const shared: Target = { cid: 'shared', content: 'v1' };
  publishTarget(session, early);
  publishTarget(session, shared);
  const low = session.journal.seq;
  const updated = session.journal.append([{ id: 'message:shared:0', value: message(0, 'user', 'v2') }]);
  publishTarget(session, late);
  const high = session.journal.seq;
  const sharedV2: Target = { cid: 'shared', content: 'v2' };
  const withoutUpdate = new Set<number>();
  for (let seq = 1; seq <= high; seq += 1) if (seq !== updated) withoutUpdate.add(seq);

  const lowPage = pageOf(saved, [early, shared], [plan(0, low, shared, 'key-low')], high);
  const highPage = pageOf(saved, [early, sharedV2, late], [plan(1, high, sharedV2, 'key-high')], high);
  const split = countSnapshots(session, () => {
    new FactRead(session, lowPage.physical).authorize(lowPage.producers);
    new FactRead(session, highPage.physical).authorize(highPage.producers);
  });
  assert.equal(split.maps, 2);

  const excluded = pageOf(saved, [early, shared], [plan(2, high, shared, 'key-seq')], high, withoutUpdate);
  const included = pageOf(saved, [early, sharedV2, late], [plan(3, high, sharedV2, 'key-all')], high, null);
  clearAskSnapshots(session.journal);
  const bySeq = countSnapshots(session, () => {
    new FactRead(session, excluded.physical).authorize(excluded.producers);
    new FactRead(session, included.physical).authorize(included.producers);
  });
  assert.equal(bySeq.maps, 2);

  const left = plan(4, high, early, 'key-left');
  const right = plan(5, high, late, 'key-right');
  const full = new Set<number>();
  for (let seq = 1; seq <= high; seq += 1) full.add(seq);
  const reordered = new Set<number>();
  for (let seq = high; seq >= 1; seq -= 1) reordered.add(seq);
  const first = pageOf(saved, [early, sharedV2, late], [left, right], high, full, 'branch-a', 'head-a');
  const second = pageOf(saved, [early, sharedV2, late], [plan(6, high, late, 'key-right')], high, reordered, 'branch-b', 'head-b');
  clearAskSnapshots(session.journal);
  const sharedSelection = countSnapshots(session, () => {
    const material = new FactRead(session, first.physical);
    material.authorize(first.producers);
    new FactRead(session, second.physical).authorize(second.producers);
  });
  assert.equal(sharedSelection.maps, 1, 'same seq numbers and upper bound must share even when the Set, branch and conversation differ');
  assert.ok(askSnapshotRetained(session.journal) > 0);

  const other = open();
  const otherSaved = sessionRecord(other);
  const otherTarget: Target = { cid: 'target', content: 'evidence' };
  const otherUntil = publishTarget(other, otherTarget);
  const otherPage = pageOf(otherSaved, [otherTarget], [plan(0, otherUntil, otherTarget)], otherUntil);
  const isolated = countSnapshots(other, () => {
    new FactRead(other, otherPage.physical).authorize(otherPage.producers);
  });
  assert.equal(isolated.maps, 1, 'a second journal does not reuse the first journal cache');
  assert.ok(askSnapshotRetained(other.journal) > 0);
  clearAskSnapshots(session.journal);
  assert.equal(askSnapshotRetained(session.journal), 0);
  assert.ok(askSnapshotRetained(other.journal) > 0, 'clearing one journal dropped the other');
});

test('evicting target snapshots only recomputes, and one authorize still shares a selection', t => {
  const { session } = workspace(t);
  const saved = sessionRecord(session);
  const target: Target = { cid: 'target', content: 'stable' };
  publishTarget(session, target);
  const versions: number[] = [];
  for (let index = 0; index < CAPACITY + 3; index += 1) versions.push(session.journal.append([{ id: `pad:${index}`, value: { index } }]));
  const until = session.journal.seq;
  const wave = (start: number, seqs: readonly number[]) => seqs.map((historyUntilCommit, offset) => plan(start + offset, historyUntilCommit, target));
  const firstPlans = [...wave(0, versions), ...wave(100, versions)];
  const first = pageOf(saved, [target], firstPlans, until);
  clearAskSnapshots(session.journal);
  const batched = countSnapshots(session, () => {
    new FactRead(session, first.physical).authorize(first.producers);
  });
  assert.equal(batched.maps, versions.length, 'same-batch repeats must share even when the distinct selections exceed capacity');
  assert.equal(askSnapshotRetained(session.journal), CAPACITY);

  const extraSeqs: number[] = [];
  for (let index = 0; index < CAPACITY; index += 1) extraSeqs.push(session.journal.append([{ id: `extra:${index}`, value: { index } }]));
  const extraUntil = session.journal.seq;
  const extraPlans = wave(200, extraSeqs);
  const extra = pageOf(saved, [target], extraPlans, extraUntil);
  const evicting = countSnapshots(session, () => {
    new FactRead(session, extra.physical).authorize(extra.producers);
  });
  assert.equal(evicting.maps, extraPlans.length);
  assert.equal(askSnapshotRetained(session.journal), CAPACITY);

  const oldest = pageOf(saved, [target], [plan(300, versions[0], target), plan(301, versions[0], target)], extraUntil);
  const recomputed = countSnapshots(session, () => {
    new FactRead(session, oldest.physical).authorize(oldest.producers);
  });
  assert.equal(recomputed.maps, 1, 'an evicted selection recomputes once for the whole batch');
  const newest = pageOf(saved, [target], [plan(400, extraSeqs.at(-1)!, target)], extraUntil);
  const retained = countSnapshots(session, () => {
    new FactRead(session, newest.physical).authorize(newest.producers);
  });
  assert.equal(retained.maps, 0, 'a selection still inside capacity is not rebuilt');

  let decision: boolean | null = false;
  const authed = workspace(t, access => {
    if (access.action === 'read' && access.tool !== undefined) return decision;
    return true;
  });
  const tinySaved = sessionRecord(authed.session);
  const tinyTarget: Target = { cid: 'target', content: 'stable' };
  const tinyUntil = publishTarget(authed.session, tinyTarget);
  const tiny = pageOf(tinySaved, [tinyTarget], [plan(0, tinyUntil, tinyTarget), plan(1, tinyUntil, tinyTarget)], tinyUntil);
  assert.throws(() => new FactRead(authed.session, tiny.physical).authorize(tiny.producers), error('forbidden', 403));
  decision = null;
  assert.throws(() => new FactRead(authed.session, tiny.physical).authorize([tiny.producers[0]]), error('authorization-unavailable', 503));
  decision = true;
  const allowed = countSnapshots(authed.session, () => {
    const material = new FactRead(authed.session, tiny.physical);
    material.authorize(tiny.producers);
    material.authorize(tiny.producers);
  });
  assert.equal(allowed.maps, 1);
});
