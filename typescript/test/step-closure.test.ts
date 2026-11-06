/** S4: answer-step closure uses committed request ownership and physical messages. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import { messageChange, parseMessage } from '../src/core/conversation/conversation.js';
import { buildInteractiveMessages } from '../src/core/context/messages.js';
import { ServiceError } from '../src/errors/serviceError.js';
import { attemptKey } from '../src/records/attempt.js';
import { closedStepEnds } from '../src/records/closure.js';
import type { Change } from '../src/storage/journal.js';
import { Journal } from '../src/storage/journal.js';

const AT = '2026-11-03T12:00:00.000Z';
const TURN = 'turn-running';
const MAIN = 'conversation';

type RequestOptions = { purpose?: 'answer' | 'summary' | 'ask'; conversationKey?: string; turnId?: string; replaces?: string };

function request(ref: string, options: RequestOptions = {}) {
  return {
    id: `request:${ref}`,
    value: {
      model: 'provider/model', wireModel: 'model', maxOutputTokens: 100,
      origin: 'interactive-turn', purpose: options.purpose ?? 'answer',
      owner: { submissionId: 'input', turnId: options.turnId ?? TURN, conversationKey: options.conversationKey ?? MAIN },
      messages: [], frozenAt: AT,
      ...(options.replaces === undefined ? {} : { replaces: options.replaces }),
    },
  };
}

function attempt(ref: string, status: 'pending' | 'succeeded' | 'failed' = 'succeeded', number = 1): Change {
  const base = { number, status, startedAt: AT };
  const value = status === 'pending' ? base : status === 'failed'
    ? { ...base, finishedAt: AT, error: { code: 'stop-unknown' } }
    : { ...base, finishedAt: AT, text: 'answer', stop: 'stop' };
  return { id: attemptKey(ref, number), value };
}

function message(index: number, role: ConversationMessage['role'], turnId = TURN): ConversationMessage {
  return { index, role, content: `message-${index}`, createdAt: AT, ...(role === 'system' ? {} : { turnId, requestId: 'input' }) };
}

function assistant(index: number, refs: readonly string[] = [], turnId = TURN, providerId = 'provider-reused'): ConversationMessage {
  return {
    ...message(index, 'assistant', turnId),
    ...(refs.length === 0 ? {} : { toolCalls: refs.map(callRef => ({ callRef, id: providerId, name: 'fetch', arguments: '{}' })) }),
  };
}

function receipt(index: number, callRef: string, turnId = TURN): ConversationMessage {
  return { ...message(index, 'tool', turnId), callRef, name: 'fetch', isError: false };
}

function recordMap(changes: readonly Change[], conversationKey = MAIN, conversationId = 'main'): Map<string, unknown> {
  const records = new Map<string, unknown>([[conversationKey, { conversationId }]]);
  for (const change of changes) records.set(change.id, change.value);
  return records;
}

function corrupt(error: unknown): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, 'corrupt-session');
  assert.equal(error.status, 503);
  return true;
}

test('a running turn exposes multiple closed answer steps without changing its snapshot', () => {
  const messages = [message(0, 'system'), message(1, 'user'), assistant(2, ['ref-a']), receipt(3, 'ref-a'), assistant(4, ['ref-b']), receipt(5, 'ref-b'), assistant(6)];
  const records = recordMap([
    { id: `turn:${TURN}`, value: { turnId: TURN, status: 'running' } },
    messageChange(messages[0]), messageChange(messages[1]),
    request('z-first'), attempt('z-first'), messageChange(messages[2]), messageChange(messages[3]),
    request('a-second'), attempt('a-second'), messageChange(messages[4]), messageChange(messages[5]),
    request('m-third'), attempt('m-third'), messageChange(messages[6]),
    request('next-without-assistant'), attempt('next-without-assistant', 'pending'),
  ]);
  const beforeRecords = structuredClone(records);
  const beforeMessages = structuredClone(messages);
  for (const item of messages) {
    for (const call of item.toolCalls ?? []) Object.freeze(call);
    if (item.toolCalls !== undefined) Object.freeze(item.toolCalls);
    Object.freeze(item);
  }
  Object.freeze(messages);
  assert.deepEqual(closedStepEnds(records, MAIN, messages), [4, 6, 7]);
  assert.deepEqual(closedStepEnds(records, MAIN, messages), [4, 6, 7]);
  assert.deepEqual(records, beforeRecords);
  assert.deepEqual(messages, beforeMessages);
});

test('a tool batch closes at its last receipt, regardless of declaration order or outcome', () => {
  const messages = [assistant(2, ['ref-a', 'ref-b']), { ...receipt(5, 'ref-b'), isError: true }, receipt(9, 'ref-a')];
  const records = recordMap([request('answer'), attempt('answer'), ...messages.map(item => messageChange(item))]);
  const beforeLastReceipt = new Map(records);
  beforeLastReceipt.delete('message:9');
  assert.deepEqual(closedStepEnds(beforeLastReceipt, MAIN, messages.slice(0, 2)), []);
  assert.deepEqual(closedStepEnds(records, MAIN, messages), [10]);
});

test('an unmatched earlier call prevents cuts at later closed decisions', () => {
  const messages = [assistant(2), assistant(5, ['still-open']), assistant(8), assistant(12, ['later']), receipt(16, 'later')];
  const records = recordMap([
    request('first'), attempt('first'), messageChange(messages[0]),
    request('open'), attempt('open'), messageChange(messages[1]),
    request('later-plain'), attempt('later-plain'), messageChange(messages[2]),
    request('later-tool'), attempt('later-tool'), messageChange(messages[3]), messageChange(messages[4]),
  ]);
  assert.deepEqual(closedStepEnds(records, MAIN, messages), [3]);
});

test('provider id reuse cannot substitute a different callRef receipt and wire keeps the declared id', () => {
  const messages = [assistant(2, ['ref-a']), receipt(3, 'ref-a'), assistant(7, ['ref-b']), receipt(10, 'ref-b')];
  const records = recordMap([
    request('first'), attempt('first'), messageChange(messages[0]), messageChange(messages[1]),
    request('second'), attempt('second'), messageChange(messages[2]), messageChange(messages[3]),
  ]);
  assert.equal('callId' in messages[1], false);
  assert.equal('callId' in messages[3], false);
  const beforeSecondReceipt = new Map(records);
  beforeSecondReceipt.delete('message:10');
  assert.deepEqual(closedStepEnds(beforeSecondReceipt, MAIN, messages.slice(0, 3)), [4]);
  assert.deepEqual(closedStepEnds(records, MAIN, messages), [4, 11]);
  const wire = buildInteractiveMessages(messages);
  assert.deepEqual(wire.filter(item => item.role === 'tool').map(item => item.callId), ['provider-reused', 'provider-reused']);
});

test('receipts from a different turn, unknown ref, or duplicate receipt are corrupt-session', () => {
  const declaration = assistant(2, ['ref-a']);
  const variants = [
    [declaration, receipt(3, 'ref-a', 'other-turn')],
    [declaration, receipt(3, 'other-ref')],
    [declaration, receipt(3, 'ref-a'), receipt(4, 'ref-a')],
    [receipt(3, 'ref-a')],
    [declaration, { ...receipt(3, 'ref-a'), turnId: undefined }],
  ];
  for (const messages of variants) {
    const records = recordMap([request('answer'), attempt('answer'), ...messages.map(item => messageChange(item))]);
    assert.throws(() => closedStepEnds(records, MAIN, messages), corrupt);
  }
});

test('a later pending step does not reopen an earlier step and blocks all subsequent cuts', () => {
  const messages = [assistant(2), assistant(6), assistant(9)];
  const records = recordMap([
    request('closed'), attempt('closed'), messageChange(messages[0]),
    request('pending'), attempt('pending', 'pending'), messageChange(messages[1]),
    request('later'), attempt('later'), messageChange(messages[2]),
  ]);
  assert.deepEqual(closedStepEnds(records, MAIN, messages), [3]);
});

test('pending other turns, conversations, summary and ask requests do not reopen the answer', () => {
  const answer = assistant(7);
  const records = recordMap([
    request('answer'), attempt('answer'),
    request('other-turn', { turnId: 'other-turn' }), attempt('other-turn', 'pending'),
    request('sibling', { conversationKey: 'conversation:child:sibling' }), attempt('sibling', 'pending'),
    request('summary', { purpose: 'summary' }), attempt('summary', 'pending'),
    request('ask', { purpose: 'ask' }), attempt('ask', 'pending'),
    messageChange(answer),
  ]);
  assert.deepEqual(closedStepEnds(records, MAIN, [answer]), [8]);
});

test('summary, ask and source/replacement requests add no steps of their own', () => {
  const answer = assistant(11);
  const records = recordMap([
    request('source'),
    request('summary', { purpose: 'summary' }), attempt('summary', 'pending'),
    request('replacement', { replaces: 'source' }), attempt('replacement'),
    request('ask', { purpose: 'ask' }), attempt('ask', 'pending'),
    messageChange(answer),
  ]);
  const withoutAssistant = new Map(records);
  withoutAssistant.delete('message:11');
  assert.deepEqual(closedStepEnds(withoutAssistant, MAIN, []), []);
  assert.deepEqual(closedStepEnds(records, MAIN, [answer]), [12]);
});

test('pending attempts in either member keep a compression replacement family open', () => {
  for (const pendingRef of ['source', 'replacement']) {
    const first = assistant(2);
    const replaced = assistant(9);
    const records = recordMap([
      request('earlier'), attempt('earlier'), messageChange(first),
      request('source'), attempt('source', pendingRef === 'source' ? 'pending' : 'succeeded'),
      request('replacement', { replaces: 'source' }), attempt('replacement', pendingRef === 'replacement' ? 'pending' : 'succeeded'),
      messageChange(replaced),
    ]);
    assert.deepEqual(closedStepEnds(records, MAIN, [first, replaced]), [3]);
  }
});

test('any pending attempt in the same request family blocks it, while settled failures do not', () => {
  const answer = assistant(5);
  const records = recordMap([request('answer'), attempt('answer', 'failed'), attempt('answer', 'pending', 2), messageChange(answer)]);
  assert.deepEqual(closedStepEnds(records, MAIN, [answer]), []);
  const settled = attempt('answer', 'succeeded', 2);
  records.set(settled.id, settled.value);
  assert.deepEqual(closedStepEnds(records, MAIN, [answer]), [6]);
});

test('attempt mixed-key identity uses the existing authoritative form', () => {
  const answer = assistant(3);
  const records = recordMap([
    request('answer'),
    { ...attempt('answer', 'pending'), id: 'attempt:answer' },
    attempt('answer'), messageChange(answer),
  ]);
  assert.deepEqual(closedStepEnds(records, MAIN, [answer]), [4]);
  records.set('attempt:answer', attempt('answer', 'failed').value);
  assert.throws(() => closedStepEnds(records, MAIN, [answer]), corrupt);
});

test('an answer without an assistant creates no step and does not own a later answer', () => {
  const answer = assistant(8);
  const records = recordMap([
    request('waiting-for-child'), attempt('waiting-for-child', 'pending'),
    request('resumed-answer'), attempt('resumed-answer'), messageChange(answer),
  ]);
  const withoutAssistant = new Map(records);
  withoutAssistant.delete('message:8');
  assert.deepEqual(closedStepEnds(withoutAssistant, MAIN, []), []);
  assert.deepEqual(closedStepEnds(records, MAIN, [answer]), [9]);
});

test('an assistant without a preceding answer owner keeps the prefix open', () => {
  const messages = [assistant(2), assistant(6)];
  const records = recordMap([
    request('summary', { purpose: 'summary' }), attempt('summary'), messageChange(messages[0]),
    request('answer'), attempt('answer'), messageChange(messages[1]),
  ]);
  assert.deepEqual(closedStepEnds(records, MAIN, messages), []);
});

test('each turn remembers its own most recent answer request', () => {
  const messages = [assistant(3, [], 'turn-one'), assistant(7, [], 'turn-two')];
  const records = recordMap([
    request('one', { turnId: 'turn-one' }), attempt('one'),
    request('two', { turnId: 'turn-two' }), attempt('two', 'pending'),
    messageChange(messages[0]), messageChange(messages[1]),
  ]);
  assert.deepEqual(closedStepEnds(records, MAIN, messages), [4]);
});

test('main, investigation and child ownership uses their real physical message keys', () => {
  const scopes = [
    { key: MAIN, id: 'main', scope: undefined },
    { key: 'conversation:investigation:stable', id: 'investigation-physical-id', scope: 'investigation-physical-id' },
    { key: 'conversation:child:parent:stable', id: 'child-physical-id', scope: 'child-physical-id' },
  ];
  for (const scope of scopes) {
    const answer = assistant(17, ['ref']);
    const tool = receipt(28, 'ref');
    const records = recordMap([
      request('answer', { conversationKey: scope.key }), attempt('answer'),
      messageChange(answer, scope.scope), messageChange(tool, scope.scope),
    ], scope.key, scope.id);
    assert.deepEqual(closedStepEnds(records, scope.key, [answer, tool]), [29]);
    const canonical = messageChange(answer, scope.scope);
    records.delete(canonical.id);
    records.set(`message:${scope.key}:17`, answer);
    assert.deepEqual(closedStepEnds(records, scope.key, [answer, tool]), []);
  }
});

test('sparse physical indices stay intact instead of becoming array positions', () => {
  const messages = [message(0, 'system'), message(1, 'user'), assistant(17, ['ref']), receipt(33, 'ref'), assistant(65)];
  const records = recordMap([
    messageChange(messages[0]), messageChange(messages[1]),
    request('first'), attempt('first'), messageChange(messages[2]), messageChange(messages[3]),
    request('second'), attempt('second'), messageChange(messages[4]),
  ]);
  assert.deepEqual(closedStepEnds(records, MAIN, messages), [34, 66]);
});

test('Map first-insertion order owns decisions even when ids sort differently and values are revised', () => {
  const messages = [assistant(2), assistant(4)];
  const records = recordMap([
    request('z-first'), attempt('z-first'), messageChange(messages[0]),
    request('a-later'), attempt('a-later', 'pending'), messageChange(messages[1]),
  ]);
  const revised = request('z-first');
  records.set(revised.id, { ...revised.value, compactionAttempted: true });
  assert.ok([...records.keys()].indexOf('request:z-first') < [...records.keys()].indexOf('request:a-later'));
  assert.deepEqual(closedStepEnds(records, MAIN, messages), [3]);
});

function originalMessages(records: ReadonlyMap<string, unknown>): ConversationMessage[] {
  return [...records].filter(([id]) => /^message:\d+$/.test(id)).map(([, value]) => parseMessage(value)).sort((left, right) => left.index - right.index);
}

test('real Journal fixed branch snapshots and cold replay derive identical ends without sibling facts', t => {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-step-closure-'));
  const path = join(directory, 'session.jsonl');
  const opened: Journal[] = [];
  t.after(() => {
    for (const journal of opened) journal.close();
    rmSync(directory, { recursive: true, force: true });
  });
  const journal = new Journal(path);
  opened.push(journal);
  journal.append([
    { id: MAIN, value: { conversationId: 'main', kind: 'interactive', createdAt: AT } },
    { id: `turn:${TURN}`, value: { turnId: TURN, status: 'running' } },
    messageChange(message(0, 'system')), messageChange(message(1, 'user')),
  ]);
  journal.append([request('z-first'), attempt('z-first', 'pending')]);
  journal.append([attempt('z-first'), messageChange(assistant(17, ['ref-a'])), messageChange(receipt(23, 'ref-a'))]);
  journal.append([attempt('z-first', 'pending', 2)]); // Excluded sibling pending must not reopen the prefix.
  journal.append([
    request('a-second'), attempt('a-second'), messageChange(assistant(40, ['ref-b'])),
    { id: 'call:ref-b', value: { callRef: 'ref-b', turnId: TURN, status: 'running' } },
  ]);
  journal.append([messageChange(receipt(41, 'ref-b'))]); // Excluded sibling receipt must not close the target.
  const selected = { seqs: new Set([1, 2, 3, 5, 7, 8]), untilSeq: 6 };
  const openSnapshot = journal.snapshot(selected);
  assert.deepEqual(closedStepEnds(openSnapshot, MAIN, originalMessages(openSnapshot)), [24]);
  journal.append([messageChange(receipt(70, 'ref-b'))]);
  journal.append([request('future'), attempt('future', 'pending'), messageChange(assistant(80))]);
  const closedSnapshot = journal.snapshot({ ...selected, untilSeq: 7 });
  const bytes = readFileSync(path);
  assert.deepEqual(closedStepEnds(openSnapshot, MAIN, originalMessages(openSnapshot)), [24]);
  assert.deepEqual(closedStepEnds(closedSnapshot, MAIN, originalMessages(closedSnapshot)), [24, 71]);
  assert.deepEqual(readFileSync(path), bytes);
  assert.equal(journal.seq, 8);
  journal.close();

  const cold = new Journal(path);
  opened.push(cold);
  const coldOpen = cold.snapshot(selected);
  const coldClosed = cold.snapshot({ ...selected, untilSeq: 7 });
  assert.deepEqual([...coldOpen], [...openSnapshot]);
  assert.deepEqual([...coldClosed], [...closedSnapshot]);
  assert.deepEqual(closedStepEnds(coldOpen, MAIN, originalMessages(coldOpen)), [24]);
  assert.deepEqual(closedStepEnds(coldClosed, MAIN, originalMessages(coldClosed)), [24, 71]);
  assert.deepEqual(readFileSync(path), bytes);
});
