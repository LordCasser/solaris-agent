/** Scheduled closure builders exercised at the Journal and coordination boundaries. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { admittedCalls, checkPairing, messageChange, parseMessage } from '../src/core/conversation/conversation.js';
import type { ConversationMessage, ToolCallEntry } from '../src/core/conversation/conversation.js';
import { admitCall, completeCall, overlayMessages, PREVIEW_STAMP, stageOpenClosures, stageRunningClosures, stageScheduledClosures } from '../src/core/conversation/delegation/receipts.js';
import { activeObserveCall, DelegationState, suspendedCall } from '../src/core/conversation/delegation/state.js';
import type { Caller, DelegationPort } from '../src/core/conversation/delegation/state.js';
import type { ToolChain } from '../src/core/tool/batch.js';
import { MODEL_OUTPUT_BYTES } from '../src/core/tool/projection.js';
import { assistantToolCallsMessage, callChange, parseCall, toolReceiptMessage } from '../src/core/tool/records.js';
import type { CallRecord } from '../src/core/tool/records.js';
import { commitScheduledTerminal, pairScheduledBatch } from '../src/core/tool/scheduledBatch.js';
import { scheduleBarrierAt, SchedulingTurn } from '../src/core/tool/schedulingTurn.js';
import { Journal, MAX_RECORD_BYTES } from '../src/storage/journal.js';
import type { Change } from '../src/storage/journal.js';

const OWNER = { requestId: 'input', turnId: 'turn' };
const BATCH = 'frozen-answer';
const SOURCES = ['original-authorization-source'];
const STAMP = PREVIEW_STAMP;

function toolEntry(id: string, name = 'work', args = '{}'): ToolCallEntry {
  return { id, callRef: randomUUID(), name, arguments: args };
}

function running(entry: ToolCallEntry, fields: Partial<CallRecord> = {}): CallRecord {
  return {
    ...OWNER, callRef: entry.callRef, name: entry.name, rawArguments: entry.arguments, prepared: null,
    status: 'running', dispatchStarted: false, sources: SOURCES,
    schedule: { batchRef: BATCH, callId: entry.id }, ...fields,
  };
}

function historyOf(records: ReadonlyMap<string, unknown>, scope?: string): ConversationMessage[] {
  return [...records].flatMap(([key, value]) => {
    const prefix = scope === undefined ? 'message:' : `message:${scope}:`;
    return key.startsWith(prefix) && /^\d+$/.test(key.slice(prefix.length)) ? [parseMessage(value)] : [];
  }).sort((left, right) => left.index - right.index);
}

function compose(records: ReadonlyMap<string, unknown>, changes: readonly Change[]) {
  const after = new Map(records);
  for (const change of changes) after.set(change.id, change.value);
  return after;
}

function lineBytes(seq: number, changes: readonly Change[]): number {
  return Buffer.byteLength(`${JSON.stringify({ version: 1, seq, changes })}\n`, 'utf8');
}

function fixture(t: TestContext, entries: readonly ToolCallEntry[], calls: readonly CallRecord[], scope?: string) {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-schedule-closure-'));
  const journal = new Journal(join(directory, 'live.jsonl'));
  const commit = (changes: readonly Change[]): void => { journal.append(changes); };
  const conversation = { ...OWNER, scope };
  const messages = () => historyOf(journal.records, scope);
  const historyChange = messageChange(assistantToolCallsMessage(0, entries, STAMP, OWNER.requestId, OWNER.turnId), scope);
  commit([historyChange, ...calls.map(callChange)]);
  const close = (records: ReadonlyMap<string, unknown>, history: readonly ConversationMessage[], code: string): Change[] => {
    const changes: Change[] = [{ id: 'turn:turn', value: { ...OWNER, status: 'failed', code } }];
    if (scope === undefined) {
      if (code === 'cancelled') stageScheduledClosures(changes, history, records, conversation, code, STAMP);
      else stageRunningClosures(changes, history, records, conversation, history.length, code, undefined, STAMP);
    } else {
      stageOpenClosures(changes, state, history, conversation, code, {}, { records }, STAMP);
    }
    return changes;
  };
  const recoveryBytes = (changes: readonly Change[]): number => lineBytes(journal.seq + 2,
    close(compose(journal.records, changes), overlayMessages(messages(), scope, changes), 'result-unknown'));
  const port: Pick<DelegationPort, 'records' | 'journalPath' | 'recoveryBytes'> = {
    records: journal.records, journalPath: journal.path, recoveryBytes,
  };
  const state = new DelegationState(port as DelegationPort, { maxGeneration: 1, maxChildren: 1, targets: {} }, new Map());
  state.bindBoundary(commit);
  const owner: ToolChain = {
    ...OWNER, records: journal.records, messages, commit, conversationId: scope,
    artifactMessages: messages, artifactsDir: directory, definitions: new Map(), registry: new Map(),
    authorize: () => true, settle: () => undefined, trackTool: () => () => {},
  };
  const caller: Caller = {
    ...conversation, conversationId: scope ?? 'main', journalKey: 'conversation', generation: 0,
    deadlineAt: undefined, history: messages, live: () => true,
  };
  t.after(() => { journal.close(); rmSync(directory, { recursive: true, force: true }); });
  return { directory, journal, state, owner, caller, messages, close, recoveryBytes, commit };
}

function result(record: CallRecord, at: number, scope?: string): { changes: Change[]; content: string } {
  const prefix = `result-${at}:`;
  const content = prefix + 'x'.repeat(MODEL_OUTPUT_BYTES - prefix.length);
  return {
    content,
    changes: [callChange({ ...record, status: 'succeeded', evidence: { value: at } }),
      messageChange(toolReceiptMessage(0, record.callRef, record.name, content, false, STAMP, OWNER.requestId, OWNER.turnId), scope)],
  };
}

for (const scope of [undefined, 'child']) {
  test(`129 maximum projections fit real stop and cold recovery lines for ${scope ?? 'main'}`, t => {
    const entries = Array.from({ length: 130 }, (_, at) => toolEntry(`call-${at}`));
    const storage = fixture(t, entries, entries.map((entry, at) => running(entry, at < 129 ? {
      dispatchStarted: true,
      prepared: { value: 'prepared'.repeat(at === 0 ? 5_000 : 200) },
      sources: [at === 0 ? 'source'.repeat(15_000) : SOURCES[0]],
    } : {})), scope);
    const { journal, owner, close, recoveryBytes, messages, commit } = storage;
    let nearLimit: number | undefined;
    const budget = {
      fits(pending: readonly Change[]): boolean {
        const bytes = recoveryBytes(pending);
        if (bytes > MAX_RECORD_BYTES) nearLimit ??= journal.seq;
        return bytes <= MAX_RECORD_BYTES;
      },
      pair: () => pairScheduledBatch(owner, entries, STAMP),
    };
    const scheduling = new SchedulingTurn(129, [], {
      turnId: OWNER.turnId, records: journal.records, read: () => true, commit, deadlineAt: undefined,
    });
    const projected = new Map<string, string>();
    for (const [at, entry] of entries.slice(0, 129).entries()) {
      const original = parseCall(entry.callRef, journal.records.get(`call:${entry.callRef}`));
      const terminal = result(original, at, scope);
      assert.equal(commitScheduledTerminal(owner, scheduling, entry, terminal.changes, true, budget), true);
      projected.set(entry.callRef, terminal.content);
    }
    assert.ok(nearLimit !== undefined, 'the batch must cross the would-be recovery line limit before pairing');
    const raw = readFileSync(journal.path, 'utf8').trimEnd().split('\n');
    for (const code of ['result-unknown', 'cancelled']) {
      const path = join(storage.directory, `${code}.jsonl`);
      writeFileSync(path, `${raw.slice(0, nearLimit).join('\n')}\n`);
      const replay = new Journal(path);
      try {
        const checkpoint = new Map(replay.records);
        const before = historyOf(checkpoint, scope);
        checkPairing(before, admittedCalls(checkpoint));
        const changes = close(checkpoint, before, code);
        assert.ok(lineBytes(replay.seq + 1, changes) <= MAX_RECORD_BYTES);
        replay.append(changes);
        const restored = historyOf(replay.records, scope);
        checkPairing(restored);
        const paired = restored.filter(message => message.role === 'tool');
        assert.deepEqual(paired.map(message => message.callRef), entries.map(entry => entry.callRef));
        for (const [at, entry] of entries.entries()) {
          const id = `call:${entry.callRef}`;
          const record = parseCall(entry.callRef, checkpoint.get(id));
          if (record.status === 'succeeded') assert.equal(paired[at].content, record.schedule?.content);
          else assert.equal(parseCall(entry.callRef, replay.records.get(id)).error?.code, code);
        }
      } finally {
        replay.close();
      }
    }

    const stopped = close(journal.records, messages(), 'cancelled');
    assert.ok(lineBytes(journal.seq + 1, stopped) <= MAX_RECORD_BYTES);
    commit(stopped);
    checkPairing(messages());
    assert.deepEqual(messages().filter(message => message.role === 'tool').map(message => message.callRef), entries.map(entry => entry.callRef));
    for (const [callRef, content] of projected) {
      const saved = parseCall(callRef, journal.records.get(`call:${callRef}`));
      assert.equal(saved.status, 'succeeded');
      assert.equal(saved.schedule?.content, content);
    }
    const first = parseCall(entries[0].callRef, journal.records.get(`call:${entries[0].callRef}`));
    assert.equal((first.prepared as { value: string }).value.length, 40_000);
    assert.equal(first.sources?.[0].length, 90_000);
    const tail = entries.at(-1)!;
    assert.equal(parseCall(tail.callRef, journal.records.get(`call:${tail.callRef}`)).status, 'not-executed');
  });
}

test('an externally released scheduled observe commits only the work terminal; its batch owns both receipts', t => {
  const observe = toolEntry('observe', 'conversation_observe', '{"wait":true,"queue_id":1}');
  const tail = toolEntry('sibling');
  const saved = running(observe, {
    dispatchStarted: true, prepared: { wait: true }, schedule: { batchRef: BATCH, callId: observe.id, queueId: 1 },
  });
  const pending = running(tail);
  const { journal, state, owner, caller, messages } = fixture(t, [observe, tail], [saved, pending]);
  admitCall(state, caller, observe, { wait: true });
  assert.deepEqual(journal.records.get(`call:${observe.callRef}`), saved);
  assert.equal(suspendedCall(state, caller), undefined, 'a scheduled observe is never implicitly resumed');
  state.activeScheduledObserves.add(observe.callRef);
  assert.deepEqual(activeObserveCall(state, caller), saved);
  const value = { items: [], reason: 'completed' };
  completeCall(state, caller, observe, { wait: true }, value);
  assert.equal(activeObserveCall(state, caller), undefined);
  assert.equal(messages().length, 1, 'the external completion has no authority over original receipts');
  assert.deepEqual(journal.records.get(`call:${tail.callRef}`), pending);
  const terminal = parseCall(observe.callRef, journal.records.get(`call:${observe.callRef}`));
  assert.equal(terminal.status, 'succeeded');
  assert.equal(terminal.rawArguments, saved.rawArguments);
  assert.deepEqual(terminal.prepared, saved.prepared);
  assert.deepEqual(terminal.sources, saved.sources);
  assert.deepEqual(terminal.evidence, { value });
  const seq = journal.seq;
  completeCall(state, caller, observe, { wait: true }, { items: [], reason: 'message' });
  assert.equal(journal.seq, seq);
  assert.equal(pairScheduledBatch(owner, [observe, tail], STAMP), true);
  assert.deepEqual(messages().slice(1).map(message => message.callRef), [observe.callRef, tail.callRef]);
  assert.equal(messages()[1]?.content, terminal.schedule?.content);
  assert.equal(parseCall(tail.callRef, journal.records.get(`call:${tail.callRef}`)).schedule?.ack, 'queued');
});

for (const ack of [undefined, 'running'] as const) {
  test(`closing a force serial terminal with ${ack === undefined ? 'a missing receipt' : 'an original ACK'} abandons only its unsent gate`, t => {
    const force = toolEntry('force');
    const tail = toolEntry('tail');
    const terminal = running(force, {
      dispatchStarted: true, status: 'succeeded', prepared: {}, evidence: { value: 'actual result' },
      schedule: { batchRef: BATCH, callId: force.id, forceSerial: true, content: 'actual result', terminalOrder: 1, awaitingSend: true,
        ...(ack === undefined ? {} : { ack }) },
    });
    const { commit, journal, messages, close } = fixture(t, [force, tail], [terminal, running(tail)]);
    if (ack !== undefined) commit([messageChange(toolReceiptMessage(1, force.callRef, force.name, 'running ACK', false, STAMP, OWNER.requestId, OWNER.turnId))]);
    assert.equal(scheduleBarrierAt(journal.records, OWNER.turnId), force.callRef);
    commit(close(journal.records, messages(), 'result-unknown'));
    assert.equal(scheduleBarrierAt(journal.records, OWNER.turnId), undefined);
    assert.equal(journal.records.has(`schedule-release:${force.callRef}`), false);
    const saved = parseCall(force.callRef, journal.records.get(`call:${force.callRef}`));
    assert.equal(saved.schedule?.terminalOrder, 1);
    assert.equal(saved.schedule?.content, terminal.schedule?.content);
    assert.equal(saved.schedule?.ack, ack);
    assert.deepEqual(saved.evidence, terminal.evidence);
    assert.deepEqual(messages().slice(1).map(message => message.callRef), [force.callRef, tail.callRef]);
    assert.equal(messages()[1]?.content, ack === undefined ? 'actual result' : 'running ACK');
    assert.equal(parseCall(tail.callRef, journal.records.get(`call:${tail.callRef}`)).status, 'not-executed');
  });
}
