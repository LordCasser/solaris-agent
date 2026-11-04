/** F10-1 compaction rules: selection, summary input, adoption checks, records.

    The scenarios mirror `python/tests/test_compaction_rules.py`. Every call is
    pure: the committed message snapshot, the closed request set and the
    replayed records are the only inputs, so a selection can run again after a
    restart and a read path can project an adopted range without recomputing
    it. Triggering compression, sampling the summary and committing adoption
    are F10-2 and are not exercised here. */
import assert from 'node:assert/strict';
import test from 'node:test';

import { ServiceError } from '../src/errors/serviceError.js';
import {
  COMPACTION_PREFIX,
  HEADINGS,
  adopted,
  checkedCompactions,
  checkSummary,
  closedRange,
  compactionKey,
  fits,
  inputBudget,
  newCompaction,
  summaryInput,
  summaryInstructions,
  summaryReferences,
} from '../src/core/context/compaction.js';
import { buildInteractiveMessages } from '../src/core/context/messages.js';
import type { CompactionRecord, RangeInput, Span } from '../src/core/context/compaction.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import type { ModelMessage } from '../src/llm/types.js';

const CONVERSATION = 'c1';
const AT = '2026-01-01T00:00:00.000Z';

/** Turns t1 and t2 are terminal; t3 is the input whose turn still runs. */
const SETTLED: ReadonlySet<string> = new Set(['t1', 't2']);

function isCode(error: unknown, code: string): boolean {
  return error instanceof ServiceError && error.code === code;
}

function corrupt(error: unknown): boolean {
  return error instanceof ServiceError && error.code === 'corrupt-session' && error.status === 503;
}

function user(requestId: string, content: string): ConversationMessage {
  return { index: 0, role: 'user', content, createdAt: AT, requestId };
}

/** One assistant message; `calls` are `[provider id, callRef]` pairs it declares. */
function assistant(requestId: string, calls: readonly (readonly [string, string])[] = []): ConversationMessage {
  const toolCalls = calls.map(([id, callRef]) => ({ callRef, id, name: 'look', arguments: '{}' }));
  const base = { index: 0, role: 'assistant' as const, createdAt: AT, requestId };
  return calls.length === 0 ? { ...base, content: 'done' } : { ...base, content: '', toolCalls };
}

function receipt(requestId: string, callRef: string): ConversationMessage {
  return { index: 0, role: 'tool', content: 'ok', createdAt: AT, requestId, callRef, name: 'look', isError: false };
}

/** A prefix plus three turns: t1 plain, t2 one paired call, t3 still open.

    t3's assistant message declares `r2` with no receipt yet, so a cut must
    stop before it even when its request is listed as closed. */
function history(): ConversationMessage[] {
  return [
    { index: 0, role: 'system' as const, content: 'prefix', createdAt: AT },
    user('t1', 'first task'),
    assistant('t1'),
    user('t2', 'second task'),
    assistant('t2', [['p1', 'r1']]),
    receipt('t2', 'r1'),
    user('t3', 'current input'),
    assistant('t3', [['p2', 'r2']]),
  ].map((message, index) => ({ ...message, index }));
}

/** The same history with t3's open call paired, so its whole turn may close. */
function pairedHistory(): ConversationMessage[] {
  const messages = history();
  return [...messages, { ...receipt('t3', 'r2'), index: messages.length }];
}

function select(overrides: Partial<RangeInput> = {}): Span | null {
  return closedRange(CONVERSATION, { messages: history(), closedRequests: SETTLED, keepRecent: 1, ...overrides });
}

function span(overrides: Partial<RangeInput> = {}): Span {
  const found = select(overrides);
  assert.ok(found !== null, 'a legal cut was expected');
  return found;
}

/** One estimate made exactly as the rule layer makes it: the projected messages. */
function estimate(messages: readonly ConversationMessage[]): number {
  return estimateInputTokens({ model: '', maxOutputTokens: 0, messages: buildInteractiveMessages(messages) });
}

/** One structurally valid candidate body over the five fixed headings. */
function summaryText(bodies: readonly string[] = ['task', 'facts', 'actions', 'open', 'position'], extra = ''): string {
  return HEADINGS.map((heading, index) => `${heading}\n${bodies[index]}`).join('\n') + extra;
}

function references(): ReadonlySet<string> {
  return new Set(summaryReferences(history(), CONVERSATION, span()));
}

function candidate(text: string = summaryText(), stop: 'stop' | 'tools' | 'length' = 'stop'): { stop: 'stop' | 'tools' | 'length'; text: string; toolCalls: [] } {
  return { stop, text, toolCalls: [] };
}

function records(): Map<string, unknown> {
  return new Map<string, unknown>([
    ['compaction:r0', newCompaction('r0', 's0', span())],
    ['message:c1:1', history()[1]],
    ['conversation:main', { conversationId: CONVERSATION, messageCount: 8 }],
  ]);
}

/** The same records with one compaction record replaced by a variant. */
function withRecord(value: unknown, key = 'compaction:r0'): Map<string, unknown> {
  const copy = records();
  copy.set(key, value);
  return copy;
}

/** Drop one field of the replayed record under `compaction:r0`. */
function withoutField(field: string): Record<string, unknown> {
  const value = records().get('compaction:r0') as Record<string, unknown>;
  return Object.fromEntries(Object.entries(value).filter(([name]) => name !== field));
}

test('the budget subtracts the output reservation and the headroom', () => {
  assert.equal(inputBudget(200_000, 8_192, 10_000), 181_808);
});

test('a window with no room left for input is refused', () => {
  for (const [window, output, headroom] of [[100, 100, 0], [100, 1, 99], [100, 1, 100]]) {
    assert.throws(() => inputBudget(window, output, headroom), (error: unknown) => isCode(error, 'invalid-limits'));
  }
});

test('declared limit shapes that are not positive integers are refused', () => {
  const cases: readonly (readonly [number, number, number])[] = [
    [0, 1, 0], [-1, 1, 0], [10, 0, 0], [10, 1, -1], [10, 1, 1.5], [10.5, 1, 0],
    [10, Number.NaN, 0], [Number.POSITIVE_INFINITY, 1, 0],
  ];
  for (const [window, output, headroom] of cases) {
    assert.throws(() => inputBudget(window, output, headroom), (error: unknown) => isCode(error, 'invalid-limits'));
  }
});

test('an estimate equal to the budget is not dispatchable', () => {
  const budget = inputBudget(1_000, 100, 100);
  assert.equal(fits(budget, budget), false);
  assert.equal(fits(budget - 1, budget), true);
  assert.equal(fits(budget + 1, budget), false);
});

test('a range covers only terminal turns', () => {
  const found = span();
  assert.deepEqual([found.from, found.to], [1, 6]);
  const covered = new Set(history().slice(found.from, found.to).map(message => message.requestId));
  assert.deepEqual([...covered], ['t1', 't2']);
  assert.equal(covered.has('t3'), false);
});

test('a range stops before a turn that is not terminal', () => {
  const messages = [
    { index: 0, role: 'system' as const, content: 'prefix', createdAt: AT },
    user('t1', 'first task'),
    assistant('t1'),
    user('t2', 'second task'),
    assistant('t2'),
    user('t3', 'third task'),
    assistant('t3'),
  ].map((message, index) => ({ ...message, index }));
  const found = span({ messages, closedRequests: new Set(['t1', 't3']) });
  assert.deepEqual([found.from, found.to], [1, 3]);
});

test('a range never splits an open call from its receipt', () => {
  const messages = history();
  const found = span({ closedRequests: new Set(['t1', 't2', 't3']) });
  assert.deepEqual([found.from, found.to], [1, 6]);
  assert.equal(pendingCalls(messages.slice(found.from, found.to)), 0);
});

test('a range extends once the open call is paired', () => {
  const found = span({ messages: pairedHistory(), closedRequests: new Set(['t1', 't2', 't3']) });
  assert.deepEqual([found.from, found.to], [1, 9]);
});

/** Calls declared inside one window that no receipt of that window answered. */
function pendingCalls(messages: readonly ConversationMessage[]): number {
  const pending = new Set(messages.flatMap(message => (message.toolCalls ?? []).map(call => call.callRef)));
  for (const message of messages) if (message.callRef !== undefined) pending.delete(message.callRef);
  return pending.size;
}

test('a receipt that pairs with no declaration is corruption', () => {
  const messages = [...history(), { ...receipt('t3', 'r9'), index: history().length }];
  assert.throws(() => select({ messages, closedRequests: new Set(['t1', 't2', 't3']) }), corrupt);
});

test('the kept tail budget falls back to a shorter range', () => {
  const messages = history();
  const keep = estimate(messages.slice(6));
  assert.equal(select({ messages, keepRecent: keep })?.to, 6);
  assert.equal(select({ messages, keepRecent: keep + 1 })?.to, 3);
});

test('no legal cut reports nothing instead of an empty range', () => {
  const messages = history();
  assert.equal(select({ messages, keepRecent: estimate(messages.slice(1)) }), null);
});

test('a range names existing identities and creates no record', () => {
  const found = span();
  assert.deepEqual(Object.keys(found).sort(), ['from', 'fromMessage', 'historyId', 'to', 'toMessage']);
  assert.equal(found.historyId, CONVERSATION);
  assert.equal(found.fromMessage, 'message:c1:1');
  assert.equal(found.toMessage, 'message:c1:5');
});

test('a rolling range keeps its origin and only grows', () => {
  const found = span({ messages: pairedHistory(), closedRequests: new Set(['t1', 't2', 't3']), previous: { from: 2, to: 6 } });
  assert.deepEqual([found.from, found.to], [2, 9]);
});

test('a rolling origin outside the history is refused', () => {
  const cases: readonly unknown[] = [
    { from: 0, to: 99 }, { from: 5, to: 5 }, { from: '1', to: 3 }, { from: -1, to: 3 }, { from: 1 },
  ];
  for (const previous of cases) {
    assert.throws(() => select({ previous: previous as RangeInput['previous'] }), (error: unknown) => isCode(error, 'invalid-change'));
  }
});

test('the selection declarations are checked', () => {
  assert.throws(() => select({ keepRecent: 0 }), (error: unknown) => isCode(error, 'invalid-limits'));
  assert.throws(() => select({ fixedEnd: 99 }), (error: unknown) => isCode(error, 'invalid-change'));
  assert.throws(() => select({ fixedEnd: -1 }), (error: unknown) => isCode(error, 'invalid-change'));
});

test('selection and summary input write nothing', () => {
  const messages = history();
  const replay = records();
  const before = [structuredClone(messages), structuredClone([...replay]), [...SETTLED]];
  const found = span({ messages });
  summaryInput(messages, CONVERSATION, found);
  summaryReferences(messages, CONVERSATION, found);
  assert.deepEqual([messages, [...replay], [...SETTLED]], before);
  assert.equal('replacement' in found, false);
});

test('the instruction asset carries the five headings and the citation form', () => {
  const asset = summaryInstructions();
  for (const heading of HEADINGS) assert.ok(asset.includes(heading), heading);
  assert.ok(asset.includes('[ref:ID]'));
});

test('references name only objects inside the range', () => {
  const refs = references();
  for (const inside of [CONVERSATION, 'message:c1:1', 'message:c1:5', 't1', 't2', 'r1', 'p1']) {
    assert.ok(refs.has(inside), inside);
  }
  for (const outside of ['t3', 'r2', 'p2', 'message:c1:6']) assert.equal(refs.has(outside), false, outside);
});

test('references are stable across calls', () => {
  const messages = history();
  const found = span();
  const first = summaryReferences(messages, CONVERSATION, found);
  assert.deepEqual(first, [...first].sort());
  assert.deepEqual(first, summaryReferences(messages, CONVERSATION, found));
});

test('summary input holds the range and its references', () => {
  const messages = history();
  const found = span();
  const payload = summaryInput(messages, CONVERSATION, found);
  const [system, body] = payload.messages as [ModelMessage, ModelMessage];
  assert.deepEqual(system, { role: 'system', content: summaryInstructions() });
  assert.ok(body.content.includes('1..5 of c1'));
  assert.deepEqual(payload.references, summaryReferences(messages, CONVERSATION, found));
  assert.equal(payload.messages.length, 2);
});

test('summary input excludes the current turn', () => {
  const payload = summaryInput(history(), CONVERSATION, span());
  const body = payload.messages[1].content;
  assert.ok(body.includes('second task'));
  assert.equal(body.includes('current input'), false);
});

test('a valid candidate is accepted', () => {
  const text = summaryText(undefined, '\nSee [ref:r1] and [ref:t2].');
  assert.deepEqual(checkSummary(candidate(text), references()), { accepted: true, text, reason: null });
  // The array `summaryInput` carries is accepted directly, without re-indexing.
  const payload = summaryInput(history(), CONVERSATION, span());
  assert.deepEqual(checkSummary(candidate(text), payload.references), { accepted: true, text, reason: null });
});

test('a candidate that did not end normally is refused', () => {
  for (const stop of ['length', 'tools'] as const) {
    assert.deepEqual(checkSummary(candidate(summaryText(), stop), references()), { accepted: false, text: null, reason: 'not-stopped' });
  }
  assert.deepEqual(checkSummary(null, references()), { accepted: false, text: null, reason: 'not-stopped' });
});

test('a candidate carrying tool calls is refused', () => {
  const withCall = { ...candidate(), toolCalls: [{ id: 'x', name: 'look', arguments: '{}' }] };
  assert.deepEqual(checkSummary(withCall, references()), { accepted: false, text: null, reason: 'tool-calls' });
});

test('missing or misordered headings are refused', () => {
  const texts = [
    'only prose',
    summaryText().replace('未决问题', '待办事项'),
    `preamble\n${summaryText()}`,
    [...HEADINGS].reverse().join('\n'),
  ];
  for (const text of texts) {
    assert.deepEqual(checkSummary(candidate(text), references()), { accepted: false, text: null, reason: 'structure' });
  }
});

test('an empty section body is refused', () => {
  const text = summaryText(['task', '  ', 'actions', 'open', 'position']);
  assert.deepEqual(checkSummary(candidate(text), references()), { accepted: false, text: null, reason: 'empty-section' });
});

test('a citation outside the range is refused', () => {
  const cites = ['[ref:r2]', '[ref:t3]', '[ref:0b6f9c2e-1f5f-4d1f-9c83-2cbf4c1f9a11]'];
  for (const cite of cites) {
    const text = summaryText(undefined, `\n${cite}`);
    assert.deepEqual(checkSummary(candidate(text), references()), { accepted: false, text: null, reason: 'unknown-reference' }, cite);
  }
});

test('a record names the range and its origin', () => {
  const record = newCompaction('r0', 's0', span(), { historyRef: 'h0' });
  assert.deepEqual(record, {
    source: 'r0', summary: 's0', historyId: 'c1', fromMessage: 'message:c1:1', toMessage: 'message:c1:5',
    from: 1, to: 6, historyRef: 'h0',
  });
  assert.equal(compactionKey('r0'), `${COMPACTION_PREFIX}r0`);
});

test('replay indexes compaction records and ignores the other journals', () => {
  const found = checkedCompactions(records());
  assert.deepEqual([...found.keys()], ['r0']);
  assert.equal(found.get('r0')?.to, 6);
});

test('record deviations are corruption', () => {
  const value = records().get('compaction:r0') as CompactionRecord;
  const variants: readonly unknown[] = [
    withRecord(value, 'compaction:wrong'),
    withRecord({ ...value, from: 6, to: 6 }),
    withRecord({ ...value, source: 'r1' }),
    withRecord(withoutField('toMessage')),
    withRecord({ ...value, extra: 1 }),
    withRecord({ ...value, toMessage: 'message:c1:6' }),
    withRecord({ ...value, fromMessage: 'message:c2:1' }),
    withRecord({ ...value, historyId: '' }),
    withRecord({ ...value, summary: 'r0' }),
    withRecord({ ...value, previous: 'r0' }),
    withRecord({ ...value, replacement: 'r0' }),
    withRecord([value]),
    withRecord(null),
  ];
  for (const replayed of variants) {
    assert.throws(() => checkedCompactions(replayed as Map<string, unknown>), corrupt);
  }
});

test('a rolling replay keeps the origin and needs a strictly later end', () => {
  const extended = newCompaction('r1', 's1', span({ messages: pairedHistory(), closedRequests: new Set(['t1', 't2', 't3']) }), { previous: 'r0' });
  const good = withRecord(extended, 'compaction:r1');
  assert.deepEqual([...checkedCompactions(good).keys()], ['r0', 'r1']);
  const shorter: Span = { historyId: CONVERSATION, from: 1, to: 5, fromMessage: 'message:c1:1', toMessage: 'message:c1:4' };
  const moved: Span = { ...extended, from: 2, fromMessage: 'message:c1:2' };
  for (const changed of [
    { ...extended, from: 2 },
    { ...extended, to: 6 },
    { ...extended, historyId: 'c2' },
    { ...extended, previous: 'r9' },
    newCompaction('r1', 's1', shorter, { previous: 'r0' }),
    newCompaction('r1', 's1', moved, { previous: 'r0' }),
  ]) {
    assert.throws(() => checkedCompactions(withRecord(changed, 'compaction:r1')), corrupt);
  }
});

test('adoption happens once and leaves the record it came from alone', () => {
  const record = newCompaction('r0', 's0', span());
  const accepted = adopted(record, 'r1');
  assert.equal(accepted.replacement, 'r1');
  assert.equal('replacement' in record, false);
  assert.throws(() => adopted(accepted, 'r2'), (error: unknown) => isCode(error, 'invalid-change'));
  assert.deepEqual([...checkedCompactions(withRecord(accepted)).keys()], ['r0']);
});
