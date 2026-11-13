/** Message location reuse: one fixed page is not scanned once per producer. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, ServiceError } from '../src/index.js';
import { parseMessage } from '../src/core/conversation/conversation.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import { serialize } from '../src/core/tool/evidence.js';
import type { CallRecord } from '../src/core/tool/records.js';
import type { HistorySnapshot } from '../src/session/history.js';
import { FactRead } from '../src/session/factRead.js';
import type { FactProducer } from '../src/session/factRead.js';
import { HISTORY_LOCATION_CAPACITY, clearHistoryLocations, historyLocationRetained, takeHistoryLocationWork } from '../src/session/factRead.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

const channel = defineGenerationChannel({ name: 'gen', version: 'locate-v1', model: 'prov/text', instructions: 'Main.' });
const error = (code: string, status = 503) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;
const AT = '2026-01-01T00:00:00.000Z';

function workspace(t: TestContext, authorize: Authorize = () => true) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-fact-locate-'));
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

function selection(records: ReadonlyMap<string, unknown>, untilCommit = 1, seqs: ReadonlySet<number> | null = null, branchId: string | null = null, head: string | null = null): HistorySnapshot {
  return { branchId, head, untilCommit, seqs, records };
}

function cloneMap(source: ReadonlyMap<string, unknown>): Map<string, unknown> {
  const copy = new Map<string, unknown>();
  for (const [id, value] of source) copy.set(id, JSON.parse(JSON.stringify(value)) as unknown);
  return copy;
}

function quantile(samples: number[], ratio: number): number {
  const ordered = [...samples].sort((left, right) => left - right);
  const index = Math.min(ordered.length - 1, Math.max(0, Math.ceil(ordered.length * ratio) - 1));
  return ordered[index] ?? 0;
}

test('one page scans each map once however many producers read it', t => {
  const { session } = workspace(t);
  const saved = session.journal.records.get('session');
  assert.ok(saved !== undefined);
  const sessionRecord = { ...(saved as Record<string, unknown>), toolSources: { echo: ['docs'] } };
  const conversations = 26;
  const kept = 40;
  const physical = new Map<string, unknown>([['session', sessionRecord]]);
  for (let index = 0; index < 2000; index += 1) physical.set(`pad:${index}`, { index, body: 'n'.repeat(32) });
  const producers: FactProducer[][] = [];
  for (let conversation = 0; conversation < conversations; conversation += 1) {
    const cid = `conv-${conversation}`;
    const turnId = `turn-${conversation}`;
    const requestId = `req-${conversation}`;
    physical.set(`message:${cid}:0`, message(0, 'system', 'prefix', { turnId, requestId }));
    const calls: FactProducer[] = [];
    for (let producer = 0; producer < kept; producer += 1) {
      const callRef = `call-${conversation}-${producer}`;
      const declared = 1 + producer * 2;
      const received = declared + 1;
      physical.set(`message:${cid}:${declared}`, message(declared, 'assistant', '', {
        turnId, requestId, toolCalls: [{ callRef, id: callRef, name: 'echo', arguments: '{}' }],
      }));
      physical.set(`message:${cid}:${received}`, message(received, 'tool', 'x'.repeat(7000), {
        turnId, requestId, callRef, name: 'echo', isError: false,
      }));
      const call: CallRecord = {
        callRef, name: 'echo', rawArguments: '{}', prepared: { n: producer }, status: 'succeeded', turnId, requestId,
      };
      calls.push({ snapshot: selection(new Map()), call, conversationId: cid });
    }
    producers.push(calls);
  }
  // A foreign conversation with a huge body and a broken record must not be parsed or serialized.
  physical.set('message:other:0', message(0, 'user', 'z'.repeat(100_000)));
  physical.set('message:broken:0', { broken: true });
  physical.set('message:main:0', message(0, 'user', 'not-main'));
  const records = cloneMap(physical);
  const snapshot = selection(records, 7, new Set([3, 1, 2]));
  for (const calls of producers) for (const producer of calls) producer.snapshot = snapshot;
  let expectedBytes = 0;
  for (const [id, value] of records) {
    if (!id.startsWith('message:conv-')) continue;
    expectedBytes += Buffer.byteLength(serialize(value), 'utf8') * 2;
  }

  const counter = { hosts: 0, on: false };
  const counting: Authorize = access => {
    if (counter.on && access.tool !== undefined) counter.hosts += 1;
    return true;
  };
  // The field is readonly to callers; the test replaces the host callback the reader actually invokes.
  (session as unknown as { authorize: Authorize }).authorize = counting;
  const read = (perConversation: number) => {
    clearHistoryLocations(session.journal);
    takeHistoryLocationWork(session.journal);
    counter.hosts = 0;
    counter.on = true;
    const material = new FactRead(session, physical);
    const page = producers.flatMap(calls => calls.slice(0, perConversation));
    try {
      material.authorize(page);
      material.authorize(page);
    } finally {
      counter.on = false;
    }
    return { ...takeHistoryLocationWork(session.journal), hosts: counter.hosts, retained: historyLocationRetained(session.journal) };
  };

  const tiers = [5, 20, 40].map(perConversation => ({ perConversation, ...read(perConversation) }));
  for (const tier of tiers) {
    assert.equal(tier.entries, physical.size + records.size, `C=${tier.perConversation} scanned a map more than once`);
    assert.equal(tier.bytes, expectedBytes, `C=${tier.perConversation} serialized more than the compared messages`);
    assert.equal(tier.misses, conversations);
    assert.equal(tier.hits, conversations * tier.perConversation * 2 - conversations);
    assert.equal(tier.hosts, conversations * tier.perConversation * 2);
    assert.equal(tier.retained.locations, conversations);
    assert.equal(tier.retained.indexes, 0);
  }
  assert.equal(tiers[0].entries, tiers[1].entries);
  assert.equal(tiers[1].entries, tiers[2].entries);
  assert.equal(tiers[0].bytes, tiers[1].bytes);
  assert.equal(tiers[1].bytes, tiers[2].bytes);
  const foreignBody = Buffer.byteLength(serialize(records.get('message:other:0')), 'utf8');
  assert.ok(foreignBody > 100_000);
  assert.equal(tiers[2].bytes, expectedBytes);

  // The previous historyMessages walked both maps once per producer per authorize round.
  const before = [5, 20, 40].map(perConversation => {
    const page = producers.flatMap(calls => calls.slice(0, perConversation));
    let bytes = 0;
    const bodyByConversation = new Map<string, number>();
    for (const [id, value] of records) {
      if (!id.startsWith('message:conv-')) continue;
      const cid = id.slice('message:'.length, id.lastIndexOf(':'));
      bodyByConversation.set(cid, (bodyByConversation.get(cid) ?? 0) + Buffer.byteLength(serialize(value), 'utf8'));
    }
    for (const producer of page) bytes += 2 * 2 * (bodyByConversation.get(producer.conversationId) ?? 0);
    return {
      perConversation,
      entries: page.length * 2 * (physical.size + records.size),
      bytes,
    };
  });
  for (let index = 0; index < tiers.length; index += 1) {
    assert.ok(tiers[index].entries * 20 < before[index].entries);
    assert.equal(tiers[index].bytes * before[index].perConversation * 2, before[index].bytes);
  }

  const medians = tiers.map(tier => {
    const samples: number[] = [];
    const page = producers.flatMap(calls => calls.slice(0, tier.perConversation));
    for (let sample = 0; sample < 11; sample += 1) {
      clearHistoryLocations(session.journal);
      const material = new FactRead(session, physical);
      const started = performance.now();
      material.authorize(page);
      material.authorize(page);
      samples.push(performance.now() - started);
    }
    return { perConversation: tier.perConversation, median: quantile(samples, 0.5) };
  });
  const legacyMedians = [5, 20, 40].map(perConversation => {
    const page = producers.flatMap(calls => calls.slice(0, perConversation));
    const samples: number[] = [];
    for (let sample = 0; sample < 5; sample += 1) {
      const started = performance.now();
      for (let round = 0; round < 2; round += 1) {
        for (const producer of page) {
          const prefix = `message:${producer.conversationId}:`;
          const located: ConversationMessage[] = [];
          for (const [id, value] of physical) {
            if (!id.startsWith(prefix) || !/^\d+$/.test(id.slice(prefix.length))) continue;
            located[parseMessage(value).index] = parseMessage(value);
          }
          for (const [id, value] of records) {
            if (!id.startsWith(prefix) || !/^\d+$/.test(id.slice(prefix.length))) continue;
            const parsed = parseMessage(value);
            serialize(parsed);
            serialize(located[parsed.index]);
          }
        }
      }
      samples.push(performance.now() - started);
    }
    return quantile(samples, 0.5);
  });
  console.log(`HISTORY_LOCATION ${tiers.map((tier, index) => `C=${tier.perConversation} beforeEntries=${before[index].entries} beforeBytes=${before[index].bytes} beforeMedian=${legacyMedians[index].toFixed(3)}ms afterEntries=${tier.entries} afterBytes=${tier.bytes} afterMedian=${medians[index].median.toFixed(3)}ms hosts=${tier.hosts}`).join(' ')}`);
});

test('a cache hit still asks the host, and true then false then unknown then true all run', t => {
  const seen: Array<boolean | null> = [];
  const decisions: Array<boolean | null> = [true, false, null, true];
  const { session } = workspace(t, access => {
    if (access.action !== 'read' || access.tool === undefined) return true;
    const decision = seen.length < decisions.length ? decisions[seen.length] : true;
    seen.push(decision);
    return decision;
  });
  const saved = session.journal.records.get('session') as Record<string, unknown>;
  const sessionRecord = { ...saved, toolSources: { echo: ['docs'] } };
  const physical = new Map<string, unknown>([
    ['session', sessionRecord],
    ['message:0', message(0, 'assistant', '', { turnId: 't', requestId: 'r', toolCalls: [{ callRef: 'c1', id: 'c1', name: 'echo', arguments: '{}' }] })],
    ['message:1', message(1, 'tool', 'done', { turnId: 't', requestId: 'r', callRef: 'c1', name: 'echo', isError: false })],
    ['message:main:0', message(0, 'user', 'not-a-main-message')],
  ]);
  const snapshot = selection(cloneMap(physical));
  const call: CallRecord = { callRef: 'c1', name: 'echo', rawArguments: '{}', prepared: { n: 1 }, status: 'succeeded', turnId: 't', requestId: 'r' };
  const material = new FactRead(session, physical);
  const producer: FactProducer = { snapshot, call, conversationId: 'main' };
  material.authorize([producer]);
  const warmed = takeHistoryLocationWork(session.journal);
  assert.equal(warmed.misses, 1);
  assert.equal(seen.length, 1);
  assert.throws(() => material.authorize([producer]), error('forbidden', 403));
  assert.throws(() => material.authorize([producer]), error('authorization-unavailable', 503));
  material.authorize([producer]);
  assert.deepEqual(seen, [true, false, null, true]);
  const after = takeHistoryLocationWork(session.journal);
  assert.equal(after.entries, 0);
  assert.equal(after.bytes, 0);
  assert.equal(after.hits, 3);
  assert.equal(after.misses, 0);
});

test('clearing the cache recomputes the same bytes, and a hit matches that result', t => {
  const { session } = workspace(t);
  const physical = new Map<string, unknown>([
    ['message:0', message(0, 'user', 'alpha')],
    ['message:1', message(1, 'assistant', 'beta')],
    ['note:1', { body: 'y'.repeat(5000) }],
  ]);
  const records = cloneMap(physical);
  const snapshot = selection(records, 4, new Set([2, 1]));
  const material = new FactRead(session, physical);
  const first = serialize(material.historyMessages(snapshot, 'main'));
  const cold = takeHistoryLocationWork(session.journal);
  assert.equal(cold.misses, 1);
  assert.ok(cold.bytes > 0);
  const again = serialize(material.historyMessages(snapshot, 'main'));
  assert.equal(again, first);
  const hit = takeHistoryLocationWork(session.journal);
  assert.equal(hit.hits, 1);
  assert.equal(hit.bytes, 0);
  clearHistoryLocations(session.journal);
  assert.deepEqual(historyLocationRetained(session.journal), { locations: 0, indexes: 0 });
  const rebuilt = serialize(material.historyMessages(snapshot, 'main'));
  assert.equal(rebuilt, first);
  const recomputed = takeHistoryLocationWork(session.journal);
  assert.equal(recomputed.misses, 1);
  assert.ok(recomputed.bytes > 0);
  assert.equal(recomputed.bytes, cold.bytes);
});

test('evicting the location cache only recomputes; a different boundary stays distinct', t => {
  const { session } = workspace(t);
  const saved = session.journal.records.get('session');
  const physical = new Map<string, unknown>([['session', saved]]);
  const expected: string[] = [];
  const snapshots: HistorySnapshot[] = [];
  const total = HISTORY_LOCATION_CAPACITY + 5;
  for (let index = 0; index < total; index += 1) {
    const cid = `c${index}`;
    const body = `body-${index}`;
    physical.set(`message:${cid}:0`, message(0, 'user', body));
    const records = new Map<string, unknown>([[`message:${cid}:0`, message(0, 'user', body)]]);
    snapshots.push(selection(records, index + 1, new Set([index + 1, 1])));
    expected.push(body);
  }
  const material = new FactRead(session, physical);
  for (let index = 0; index < total; index += 1) {
    assert.equal(material.historyMessages(snapshots[index], `c${index}`)[0].content, expected[index]);
  }
  assert.equal(historyLocationRetained(session.journal).locations, HISTORY_LOCATION_CAPACITY);
  assert.equal(historyLocationRetained(session.journal).indexes, 0);
  for (let index = 0; index < total; index += 1) {
    assert.equal(material.historyMessages(snapshots[index], `c${index}`)[0].content, expected[index]);
  }
  const shared = new Map<string, unknown>([['message:0', message(0, 'user', 'same-bytes')]]);
  const sharedRead = new FactRead(session, shared);
  const left = selection(shared, 3, new Set([1, 2]));
  const right = selection(shared, 3, new Set([2, 1]));
  const other = selection(shared, 3, new Set([1]));
  clearHistoryLocations(session.journal);
  takeHistoryLocationWork(session.journal);
  sharedRead.historyMessages(left, 'main');
  sharedRead.historyMessages(right, 'main');
  const sameSelection = takeHistoryLocationWork(session.journal);
  assert.equal(sameSelection.misses, 1);
  assert.equal(sameSelection.hits, 1);
  sharedRead.historyMessages(other, 'main');
  assert.equal(takeHistoryLocationWork(session.journal).misses, 1);
});

test('journals do not share locations, and a live revision is not served from the previous seq', t => {
  const space = workspace(t);
  const left = space.session;
  const right = space.open();
  const mapOf = (content: string) => new Map<string, unknown>([['message:0', message(0, 'user', content)]]);
  const leftMap = mapOf('left');
  const rightMap = mapOf('right');
  const leftRead = new FactRead(left, leftMap);
  const rightRead = new FactRead(right, rightMap);
  const leftSnapshot = selection(cloneMap(leftMap));
  const rightSnapshot = selection(cloneMap(rightMap));
  assert.equal(leftRead.historyMessages(leftSnapshot, 'main')[0].content, 'left');
  assert.equal(rightRead.historyMessages(rightSnapshot, 'main')[0].content, 'right');
  takeHistoryLocationWork(left.journal);
  takeHistoryLocationWork(right.journal);
  clearHistoryLocations(left.journal);
  assert.equal(rightRead.historyMessages(rightSnapshot, 'main')[0].content, 'right');
  assert.equal(takeHistoryLocationWork(right.journal).entries, 0);
  assert.ok(takeHistoryLocationWork(left.journal).entries >= 0);
  leftRead.historyMessages(leftSnapshot, 'main');
  assert.ok(takeHistoryLocationWork(left.journal).misses >= 1);

  left.journal.append([{ id: 'message:0', value: message(0, 'user', 'one') }]);
  const live = new FactRead(left, left.journal.records);
  const view = selection(left.journal.records, 1);
  assert.equal(live.historyMessages(view, 'main')[0].content, 'one');
  left.journal.append([{ id: 'message:0', value: message(0, 'user', 'two') }]);
  assert.equal(live.historyMessages(view, 'main')[0].content, 'two');
  assert.equal(live.historyMessages(view, 'main').length, 1);
});

test('corrupt selections are not cached, and a paired call is checked against the call in hand', t => {
  const { session } = workspace(t);
  const saved = session.journal.records.get('session') as Record<string, unknown>;
  const sessionRecord = { ...saved, toolSources: { echo: ['docs'] } };
  const dense = new Map<string, unknown>([
    ['session', sessionRecord],
    ['message:0', message(0, 'user', 'ok')],
    ['message:2', message(2, 'user', 'gap')],
  ]);
  const material = new FactRead(session, dense);
  assert.throws(() => material.historyMessages(selection(dense), 'main'), error('corrupt-session'));
  assert.deepEqual(historyLocationRetained(session.journal), { locations: 0, indexes: 0 });
  assert.throws(() => material.historyMessages(selection(dense), 'main'), error('corrupt-session'));

  const padded = new Map<string, unknown>([
    ['message:0', message(0, 'user', 'zero')],
    ['message:1', message(1, 'user', 'one')],
    ['message:01', message(1, 'user', 'padded')],
  ]);
  assert.throws(() => new FactRead(session, padded).historyMessages(selection(padded), 'main'), error('corrupt-session'));

  const physical = new Map<string, unknown>([
    ['session', sessionRecord],
    ['message:a:b:0', message(0, 'user', 'nested')],
    ['message:0', message(0, 'assistant', '', { turnId: 't', requestId: 'r', toolCalls: [
      { callRef: 'c', id: '1', name: 'echo', arguments: '{}' },
      { callRef: 'c', id: '2', name: 'echo', arguments: '{}' },
    ] })],
    ['message:1', message(1, 'tool', 'out', { turnId: 't', requestId: 'r', callRef: 'c', name: 'echo', isError: false })],
  ]);
  const nested = new FactRead(session, physical);
  assert.equal(nested.historyMessages(selection(cloneMap(physical)), 'a:b')[0].content, 'nested');
  const mainSnapshot = selection(cloneMap(physical));
  const duplicate: FactProducer = {
    snapshot: mainSnapshot,
    conversationId: 'main',
    call: { callRef: 'c', name: 'echo', rawArguments: '{}', prepared: { n: 1 }, status: 'succeeded', turnId: 't', requestId: 'r' },
  };
  assert.throws(() => nested.authorize([duplicate]), error('corrupt-session'));

  const ordered = new Map<string, unknown>([
    ['session', sessionRecord],
    ['message:1', message(1, 'assistant', '', { turnId: 't', requestId: 'r', toolCalls: [{ callRef: 'late', id: 'late', name: 'echo', arguments: '{}' }] })],
    ['message:0', message(0, 'tool', 'early', { turnId: 't', requestId: 'r', callRef: 'late', name: 'echo', isError: false })],
  ]);
  const backwards = new FactRead(session, ordered);
  const late: FactProducer = {
    snapshot: selection(cloneMap(ordered)),
    conversationId: 'main',
    call: { callRef: 'late', name: 'echo', rawArguments: '{}', prepared: {}, status: 'succeeded', turnId: 't', requestId: 'r' },
  };
  assert.throws(() => backwards.authorize([late]), error('corrupt-session'));

  const renamed = new Map<string, unknown>([
    ['session', sessionRecord],
    ['message::0', message(0, 'assistant', '', { turnId: 't', requestId: 'r', toolCalls: [{ callRef: 'e', id: 'e', name: 'echo', arguments: '{}' }] })],
    ['message::1', message(1, 'tool', 'tail', { turnId: 't', requestId: 'r', callRef: 'e', name: 'echo', isError: false })],
  ]);
  const emptyCid = new FactRead(session, renamed);
  const snapshot = selection(cloneMap(renamed));
  assert.equal(emptyCid.historyMessages(snapshot, '').map(item => item.index).join(','), '0,1');
  const wrongName: FactProducer = {
    snapshot,
    conversationId: '',
    call: { callRef: 'e', name: 'other', rawArguments: '{}', prepared: {}, status: 'succeeded', turnId: 't', requestId: 'r' },
  };
  assert.throws(() => emptyCid.authorize([wrongName]), error('corrupt-session'));
  const matched: FactProducer = { ...wrongName, call: { ...wrongName.call, name: 'echo' } };
  emptyCid.authorize([matched]);
  const bodies = cloneMap(physical);
  const changed = bodies.get('message:0') as ConversationMessage;
  changed.content = 'rewritten';
  assert.throws(() => nested.historyMessages(selection(bodies), 'main'), error('corrupt-session'));
});

test('a failed read does not keep the grouping, so repairing the same map succeeds', t => {
  const { session } = workspace(t);
  const records = new Map<string, unknown>([
    ['message:0', message(0, 'user', 'v2-appended')],
    ['message:1', { index: 99, role: 'user', content: 'broken', createdAt: AT }],
  ]);
  const material = new FactRead(session, records);
  assert.throws(() => material.historyMessages(selection(records), 'main'), error('corrupt-session'));
  const afterFailure = historyLocationRetained(session.journal);
  records.set('message:1', message(1, 'user', 'second'));
  assert.deepEqual(material.historyMessages(selection(records), 'main').map(item => item.content), ['v2-appended', 'second']);
  assert.deepEqual(afterFailure, { locations: 0, indexes: 0 });
});

test('a map that stays corrupt is rejected on every read', t => {
  const { session } = workspace(t);
  const records = new Map<string, unknown>([
    ['message:0', message(0, 'user', 'ok')],
    ['message:1', { index: 99, role: 'user', content: 'broken', createdAt: AT }],
  ]);
  const material = new FactRead(session, records);
  clearHistoryLocations(session.journal);
  takeHistoryLocationWork(session.journal);
  assert.throws(() => material.historyMessages(selection(records), 'main'), error('corrupt-session'));
  const first = takeHistoryLocationWork(session.journal);
  assert.throws(() => material.historyMessages(selection(records), 'main'), error('corrupt-session'));
  const second = takeHistoryLocationWork(session.journal);
  assert.equal(first.entries, records.size);
  assert.equal(second.entries, records.size);
  assert.equal(first.misses, 0);
  assert.equal(second.misses, 0);
  assert.deepEqual(historyLocationRetained(session.journal), { locations: 0, indexes: 0 });
});

test('a later read of another conversation scans again instead of reusing an id list', t => {
  const { session } = workspace(t);
  const records = new Map<string, unknown>([
    ['message:0', message(0, 'user', 'main-body')],
    ['message:other:0', message(0, 'user', 'other-body')],
    ['pad:0', { n: 1 }],
  ]);
  const material = new FactRead(session, records);
  const snapshot = selection(records);
  clearHistoryLocations(session.journal);
  takeHistoryLocationWork(session.journal);
  assert.deepEqual(material.historyMessages(snapshot, 'main').map(item => item.content), ['main-body']);
  const cold = takeHistoryLocationWork(session.journal);
  assert.equal(cold.entries, records.size);
  assert.equal(cold.misses, 1);
  assert.equal(historyLocationRetained(session.journal).indexes, 0);
  assert.deepEqual(material.historyMessages(snapshot, 'other').map(item => item.content), ['other-body']);
  const again = takeHistoryLocationWork(session.journal);
  assert.equal(again.entries, records.size);
  assert.equal(again.misses, 1);
  assert.equal(again.hits, 0);
  assert.equal(historyLocationRetained(session.journal).indexes, 0);
  assert.equal(historyLocationRetained(session.journal).locations, 2);
});

test('a same-size key swap after an earlier read is not a missing message', t => {
  const { session } = workspace(t);
  const records = new Map<string, unknown>([
    ['message:0', message(0, 'user', 'main-body')],
    ['message:other:0', message(0, 'user', 'keep')],
    ['pad:0', { n: 1 }],
  ]);
  const material = new FactRead(session, records);
  const snapshot = selection(records);
  clearHistoryLocations(session.journal);
  takeHistoryLocationWork(session.journal);
  assert.deepEqual(material.historyMessages(snapshot, 'main').map(item => item.content), ['main-body']);
  takeHistoryLocationWork(session.journal);
  records.delete('pad:0');
  records.set('message:other:1', message(1, 'user', 'newcomer'));
  assert.equal(records.size, 3);
  const read = material.historyMessages(snapshot, 'other');
  assert.deepEqual(read.map(item => item.content), ['keep', 'newcomer']);
  const scanned = takeHistoryLocationWork(session.journal);
  assert.equal(scanned.entries, records.size);
  assert.equal(scanned.hits, 0);
});

test('one authorize scans each captured map once across conversations', t => {
  const { session } = workspace(t);
  const saved = session.journal.records.get('session') as Record<string, unknown>;
  const sessionRecord = { ...saved, toolSources: { echo: ['docs'] } };
  const physical = new Map<string, unknown>([['session', sessionRecord]]);
  const producers: FactProducer[] = [];
  for (const cid of ['a', 'b']) {
    const turnId = `turn-${cid}`;
    const requestId = `req-${cid}`;
    physical.set(`message:${cid}:0`, message(0, 'system', 'prefix', { turnId, requestId }));
    physical.set(`message:${cid}:1`, message(1, 'assistant', '', {
      turnId, requestId, toolCalls: [{ callRef: cid, id: cid, name: 'echo', arguments: '{}' }],
    }));
    physical.set(`message:${cid}:2`, message(2, 'tool', 'x', {
      turnId, requestId, callRef: cid, name: 'echo', isError: false,
    }));
    producers.push({
      snapshot: selection(new Map()),
      conversationId: cid,
      call: { callRef: cid, name: 'echo', rawArguments: '{}', prepared: { n: 1 }, status: 'succeeded', turnId, requestId: requestId },
    });
  }
  const records = cloneMap(physical);
  const snapshot = selection(records);
  for (const producer of producers) producer.snapshot = snapshot;
  const material = new FactRead(session, physical);
  clearHistoryLocations(session.journal);
  takeHistoryLocationWork(session.journal);
  material.authorize(producers);
  material.authorize(producers);
  const work = takeHistoryLocationWork(session.journal);
  assert.equal(work.entries, physical.size + records.size);
  assert.equal(work.misses, producers.length);
  assert.equal(work.hits, producers.length);
  assert.equal(historyLocationRetained(session.journal).indexes, 0);
});

/** Read main first. The other conversation is not located yet. */
function publishedGrouping(t: TestContext, other: unknown) {
  const { session } = workspace(t);
  const records = new Map<string, unknown>([
    ['message:0', message(0, 'user', 'main-body')],
    ['message:other:0', other],
    ['pad:0', { n: 1 }],
  ]);
  const material = new FactRead(session, records);
  const snapshot = selection(records);
  clearHistoryLocations(session.journal);
  takeHistoryLocationWork(session.journal);
  assert.deepEqual(material.historyMessages(snapshot, 'main').map(item => item.content), ['main-body']);
  const cold = takeHistoryLocationWork(session.journal);
  assert.equal(cold.entries, records.size);
  assert.equal(historyLocationRetained(session.journal).indexes, 0);
  return { session, records, material, snapshot };
}

const corruptError = (value: unknown) => {
  assert.ok(value instanceof ServiceError);
  assert.equal(value.code, 'corrupt-session');
  assert.equal(value.status, 503);
  assert.equal(value.message, 'corrupt-session');
  return true;
};

test('repairing another conversation after a different one was read still reads the current value', t => {
  const { session, records, material, snapshot } = publishedGrouping(t, { broken: true });
  records.set('message:other:0', message(0, 'user', 'repaired'));
  assert.equal(records.size, 3);
  assert.deepEqual(material.historyMessages(snapshot, 'other').map(item => item.content), ['repaired']);
  assert.equal(takeHistoryLocationWork(session.journal).entries, records.size);
});

test('a value that becomes corrupt before that conversation is located is still rejected', t => {
  const { session, records, material, snapshot } = publishedGrouping(t, message(0, 'user', 'other-body'));
  records.set('message:other:0', { broken: true });
  assert.equal(records.size, 3);
  assert.throws(() => material.historyMessages(snapshot, 'other'), corruptError);
  const reuse = takeHistoryLocationWork(session.journal);
  assert.equal(reuse.entries, records.size);
  assert.equal(historyLocationRetained(session.journal).indexes, 0);
  assert.equal(historyLocationRetained(session.journal).locations, 1);
});

test('a same-size replacement is read from the current map, not the object captured at grouping', t => {
  const { session, records, material, snapshot } = publishedGrouping(t, message(0, 'user', 'before'));
  const replacement = message(0, 'user', 'after');
  records.set('message:other:0', replacement);
  assert.equal(records.size, 3);
  const read = material.historyMessages(snapshot, 'other');
  assert.equal(read.length, 1);
  assert.equal(read[0].content, 'after');
  assert.equal(read[0], replacement);
  assert.equal(takeHistoryLocationWork(session.journal).entries, records.size);
});
