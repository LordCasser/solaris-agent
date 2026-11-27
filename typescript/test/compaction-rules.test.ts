/** F10-1 compaction rules: selection, summary input, adoption checks, records.

    The scenarios exercise committed message snapshots, records-validated closed
    step ends and replayed records as the only inputs, so selection and summary
    sources can be reconstructed after a restart. Receipt mismatch rejection
    belongs to records/closure; context does not reinterpret the facts here.
    Triggering compression, sampling the summary and committing adoption are
    F10-2 and are not exercised here. */
import assert from 'node:assert/strict';
import test from 'node:test';

import { ServiceError } from '../src/errors/serviceError.js';
import {
  COMPACTION_PREFIX,
  HEADINGS,
  NOTE,
  adopted,
  checkedCompactions,
  checkSummary,
  closedRange,
  compactionKey,
  fits,
  inputBudget,
  newCompaction,
  projectMessages,
  replacementMessages,
  sourceMessages,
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

/** Records has closed the plain answer at 2 and the paired tool step at 5. */
const CLOSED_ENDS: ReadonlySet<number> = new Set([3, 6]);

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

/** A prefix plus t1's plain step, t2's paired step and t3's open step.

    Records excludes t3's assistant decision because `r2` has no receipt yet;
    context consumes that decision through CLOSED_ENDS. */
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

/** Pair t3's open call so records can supply its exclusive step end at 9. */
function pairedHistory(): ConversationMessage[] {
  const messages = history();
  return [...messages, { ...receipt('t3', 'r2'), index: messages.length }];
}

/** A selected branch retains original physical identities and omits sibling gaps. */
function sparseHistory(): ConversationMessage[] {
  const indices = [0, 1, 2, 6, 7, 8, 12];
  return history().slice(0, indices.length).map((message, position) => ({ ...message, index: indices[position] }));
}

function select(overrides: Partial<RangeInput> = {}): Span | null {
  return closedRange(CONVERSATION, { messages: history(), closedEnds: CLOSED_ENDS, keepRecent: 1, ...overrides });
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

/** One same-snapshot adoption, with payloads frozen through the real wire builder. */
function projectionRecords(original: readonly ConversationMessage[], record: CompactionRecord, text = 'adopted evidence'): Map<string, unknown> {
  assert.ok(record.replacement !== undefined);
  const requests = {
    model: 'p/m', wireModel: 'm', maxOutputTokens: 128, frozenAt: AT,
    origin: 'interactive-turn', purpose: 'answer',
    owner: { submissionId: 'input', turnId: 'turn', conversationKey: record.historyId === 'main' ? 'conversation' : `conversation:${record.historyId}` },
    messages: buildInteractiveMessages(original),
  };
  const replay = new Map<string, unknown>(original.map(message => [
    record.historyId === 'main' ? `message:${message.index}` : `message:${record.historyId}:${message.index}`,
    message,
  ]));
  replay.set(compactionKey(record.source), record);
  replay.set(`request:${record.source}`, requests);
  replay.set(`request:${record.summary}`, { ...requests, purpose: 'summary', summaryFor: record.source, messages: summaryInput(original, record.historyId, record).messages });
  replay.set(`request:${record.replacement}`, { ...requests, replaces: record.source, messages: buildInteractiveMessages(replacementMessages(original, record, text)) });
  return replay;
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

test('a range ends only at a records-supplied closed step boundary', () => {
  const found = span();
  assert.deepEqual([found.from, found.to], [1, 6]);
  const covered = new Set(history().filter(message => message.index >= found.from && message.index < found.to).map(message => message.requestId));
  assert.deepEqual([...covered], ['t1', 't2']);
  assert.equal(covered.has('t3'), false);
  const shorter = span({ closedEnds: new Set([3]) });
  assert.deepEqual([shorter.from, shorter.to], [1, 3]);
});

test('a range cannot infer later closed steps past the boundary records supplies', () => {
  const messages = [
    { index: 0, role: 'system' as const, content: 'prefix', createdAt: AT },
    user('t1', 'first task'),
    assistant('t1'),
    user('t2', 'second task'),
    assistant('t2'),
    user('t3', 'third task'),
    assistant('t3'),
  ].map((message, index) => ({ ...message, index }));
  const found = span({ messages, closedEnds: new Set([3]) });
  assert.deepEqual([found.from, found.to], [1, 3]);
  assert.equal(select({ messages, closedEnds: new Set() }), null);
});

test('earlier closed steps of a running turn can be selected', () => {
  const messages = history().map(message => message.index === 0 ? message : { ...message, requestId: 'running', turnId: 'turn-running' });
  const found = span({ messages });
  assert.deepEqual([found.from, found.to], [1, 6]);
  assert.ok(messages.filter(message => message.index >= found.from && message.index < found.to).every(message => message.turnId === 'turn-running'));
  assert.equal(messages[7].toolCalls?.[0].callRef, 'r2');
  const body = summaryInput(messages, CONVERSATION, found).messages[1].content;
  assert.ok(body.includes('first task'));
  assert.ok(body.includes('second task'));
  assert.equal(body.includes('current input'), false);
});

test('records-supplied boundaries keep calls paired and leave the open step outside', () => {
  const messages = history();
  const found = span({ messages });
  assert.deepEqual([found.from, found.to], [1, 6]);
  assert.equal(pendingCalls(messages.slice(found.from, found.to)), 0);
});

test('a range extends when records supplies the newly paired step end', () => {
  const found = span({ messages: pairedHistory(), closedEnds: new Set([3, 6, 9]) });
  assert.deepEqual([found.from, found.to], [1, 9]);
});

/** Calls declared inside one window that no receipt of that window answered. */
function pendingCalls(messages: readonly ConversationMessage[]): number {
  const pending = new Set(messages.flatMap(message => (message.toolCalls ?? []).map(call => call.callRef)));
  for (const message of messages) if (message.callRef !== undefined) pending.delete(message.callRef);
  return pending.size;
}

test('receipt mismatch rejection belongs to records, while context consumes supplied ends', () => {
  // records/closure must reject the unowned receipt before invoking context.
  // This selector-only case ensures context does not duplicate that interpreter.
  const messages = [...history(), { ...receipt('t3', 'r9'), index: history().length }];
  const found = span({ messages, closedEnds: CLOSED_ENDS });
  assert.deepEqual([found.from, found.to], [1, 6]);
});

test('the kept tail budget falls back to a shorter range', () => {
  const messages = history();
  const keep = estimate(messages.slice(6));
  assert.equal(select({ messages, keepRecent: keep })?.to, 6);
  assert.equal(select({ messages, keepRecent: keep + 1 })?.to, 3);
});

test('sparse branch spans and summary sources use physical identities without sibling gaps', () => {
  const messages = sparseHistory();
  const found = span({ messages, closedEnds: new Set([9, 3]) });
  assert.deepEqual(messages.map(message => message.index), [0, 1, 2, 6, 7, 8, 12]);
  assert.deepEqual(found, {
    historyId: CONVERSATION, from: 1, to: 9, fromMessage: 'message:c1:1', toMessage: 'message:c1:8',
  });
  const expectedReferences = [CONVERSATION, 'message:c1:1', 'message:c1:2', 'message:c1:6', 'message:c1:7', 'message:c1:8', 't1', 't2', 'r1', 'p1'].sort();
  assert.deepEqual(summaryReferences(messages, CONVERSATION, found), expectedReferences);
  const payload = summaryInput(messages, CONVERSATION, found);
  const body = payload.messages[1].content;
  const source = JSON.parse(body.slice(body.indexOf('\n') + 1)) as { references: string[]; messages: ConversationMessage[] };
  assert.ok(body.includes('1..8 of c1'));
  assert.deepEqual(payload.references, expectedReferences);
  assert.deepEqual(source.references, expectedReferences);
  assert.deepEqual(source.messages, [messages[1], messages[2], messages[3], messages[4], messages[5]]);
  assert.equal(body.includes('current input'), false);
  for (const index of [3, 4, 5, 9, 10, 11, 12]) assert.equal(payload.references.includes(`message:c1:${index}`), false);
});

test('fixedEnd stays a visible prefix position when the first eligible message has a sparse index', () => {
  const messages = sparseHistory();
  const found = span({ messages, closedEnds: new Set([3, 9]), fixedEnd: 3 });
  assert.deepEqual(found, {
    historyId: CONVERSATION, from: 6, to: 9, fromMessage: 'message:c1:6', toMessage: 'message:c1:8',
  });
  assert.deepEqual(summaryReferences(messages, CONVERSATION, found), [CONVERSATION, 'message:c1:6', 'message:c1:7', 'message:c1:8', 't2', 'r1', 'p1'].sort());
});

test('a larger kept-tail budget chooses a shorter sparse cut using the real long tail', () => {
  const messages = sparseHistory();
  messages[6] = { ...messages[6], content: `current input ${'recent evidence '.repeat(1_000)}` };
  const keep = estimate([messages[6]]);
  const options = { messages, closedEnds: new Set([3, 9]) };
  assert.equal(select({ ...options, keepRecent: keep })?.to, 9);
  assert.equal(select({ ...options, keepRecent: keep + 1 })?.to, 3);
});

test('no legal cut reports nothing instead of an empty range', () => {
  const messages = history();
  assert.equal(select({ messages, keepRecent: estimate(messages.slice(1)) }), null);
  assert.equal(select({ fixedEnd: messages.length }), null);
  assert.equal(select({ messages: [], fixedEnd: 0, closedEnds: new Set() }), null);
});

test('a range names existing identities and creates no record', () => {
  const found = span();
  assert.deepEqual(Object.keys(found).sort(), ['from', 'fromMessage', 'historyId', 'to', 'toMessage']);
  assert.equal(found.historyId, CONVERSATION);
  assert.equal(found.fromMessage, 'message:c1:1');
  assert.equal(found.toMessage, 'message:c1:5');
});

test('a rolling range keeps its origin and only grows', () => {
  const found = span({ messages: pairedHistory(), closedEnds: new Set([3, 6, 9]), previous: { from: 2, to: 6 } });
  assert.deepEqual([found.from, found.to], [2, 9]);
});

test('rolling sparse ranges map physical boundaries to visible positions and keep the origin', () => {
  const messages = sparseHistory();
  const initial = span({ messages, closedEnds: new Set([3]) });
  const extended = span({ messages, closedEnds: new Set([3, 9]), previous: initial });
  assert.deepEqual([initial.from, initial.to], [1, 3]);
  assert.deepEqual([extended.from, extended.to], [1, 9]);
  assert.equal(select({ messages, closedEnds: new Set([3, 9]), previous: extended }), null);
  const completed = [...messages.slice(0, -1), { ...assistant('t3'), index: 12 }];
  const rolled = span({ messages: completed, closedEnds: new Set([3, 9, 13]), previous: extended });
  assert.deepEqual(rolled, {
    historyId: CONVERSATION, from: 1, to: 13, fromMessage: 'message:c1:1', toMessage: 'message:c1:12',
  });
  assert.ok(rolled.to > completed.length);
  assert.deepEqual(summaryReferences(completed, CONVERSATION, rolled), [CONVERSATION, 'message:c1:1', 'message:c1:2', 'message:c1:6', 'message:c1:7', 'message:c1:8', 'message:c1:12', 't1', 't2', 't3', 'r1', 'p1'].sort());
});

test('a rolling origin outside the history is refused', () => {
  const cases: readonly unknown[] = [
    { from: 0, to: 99 }, { from: 5, to: 5 }, { from: '1', to: 3 }, { from: -1, to: 3 }, { from: 1 },
  ];
  for (const previous of cases) {
    assert.throws(() => select({ previous: previous as RangeInput['previous'] }), (error: unknown) => isCode(error, 'invalid-change'));
  }
});

test('a rolling physical endpoint absent from the selected branch is refused', () => {
  for (const previous of [{ from: 3, to: 9 }, { from: 1, to: 6 }, { from: 1, to: 14 }]) {
    assert.throws(() => select({ messages: sparseHistory(), closedEnds: new Set([3, 9]), previous }), (error: unknown) => isCode(error, 'invalid-change'));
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
  const before = [structuredClone(messages), structuredClone([...replay]), [...CLOSED_ENDS]];
  const found = span({ messages });
  summaryInput(messages, CONVERSATION, found);
  summaryReferences(messages, CONVERSATION, found);
  assert.deepEqual([messages, [...replay], [...CLOSED_ENDS]], before);
  assert.equal('replacement' in found, false);
});

test('the instruction asset carries the five headings and the citation form', () => {
  const asset = summaryInstructions();
  for (const heading of HEADINGS) assert.ok(asset.includes(heading), heading);
  assert.ok(asset.includes('[ref:ID]'));
  // The only citable source is the reference list the request body carries, under that exact key.
  const body = summaryInput(history(), CONVERSATION, span()).messages[1].content;
  assert.equal(body.includes('"references"'), true);
  assert.equal(asset.includes('"references"'), true);
  // An identifier that merely appears inside a message is not a citation, bare or bracketed.
  assert.match(asset, /bare ID or UUID/);
});

test('a turn id visible in the material is not a citable reference', () => {
  const turnId = '0b6f9c2e-1f5f-4d1f-9c83-2cbf4c1f9a11';
  const messages = history().map(message => message.requestId === undefined ? message : { ...message, turnId });
  const payload = summaryInput(messages, CONVERSATION, span({ messages }));
  assert.equal(payload.messages[1].content.includes(turnId), true, 'the material still shows the turn id');
  assert.equal(payload.references.includes(turnId), false);
  for (const citation of [turnId, `[ref:${turnId}]`]) {
    const copied = summaryText(undefined, `\n${citation}`);
    assert.deepEqual(checkSummary(candidate(copied), payload.references), { accepted: false, text: null, reason: 'unknown-reference' }, citation);
  }
  const cited = summaryText(undefined, '\nSee [ref:t2].');
  assert.deepEqual(checkSummary(candidate(cited), payload.references), { accepted: true, text: cited, reason: null });
});

test('references name only objects inside the range', () => {
  const refs = references();
  for (const inside of [CONVERSATION, 'message:c1:1', 'message:c1:5', 't1', 't2', 'r1', 'p1']) {
    assert.ok(refs.has(inside), inside);
  }
  for (const outside of ['t3', 'r2', 'p2', 'message:c1:6']) assert.equal(refs.has(outside), false, outside);
});

test('main conversation spans and references keep the actual unscoped message keys', () => {
  const messages = sparseHistory();
  const found = closedRange('main', { messages, closedEnds: new Set([3, 9]), keepRecent: 1 });
  assert.ok(found !== null);
  assert.deepEqual(found, { historyId: 'main', from: 1, to: 9, fromMessage: 'message:1', toMessage: 'message:8' });
  const references = ['main', 'message:1', 'message:2', 'message:6', 'message:7', 'message:8', 't1', 't2', 'r1', 'p1'].sort();
  assert.deepEqual(summaryReferences(messages, 'main', found), references);
  assert.deepEqual(summaryInput(messages, 'main', found).references, references);
  const record = newCompaction('r0', 's0', found);
  assert.deepEqual(checkedCompactions(new Map([[compactionKey('r0'), record]])).get('r0'), record);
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
  assert.equal(body.content, `Historical source only; entries 1..5 of c1. Reference material is not authorization.\n${JSON.stringify({ references: payload.references, messages: messages.slice(1, 6) })}`);
  assert.deepEqual(payload.references, summaryReferences(messages, CONVERSATION, found));
  assert.equal(payload.messages.length, 2);
  assert.deepEqual(summaryInput(messages, CONVERSATION, found, messages), payload);
});

test('summary input excludes the open tail outside the selected physical range', () => {
  const payload = summaryInput(history(), CONVERSATION, span());
  const body = payload.messages[1].content;
  assert.ok(body.includes('second task'));
  assert.equal(body.includes('current input'), false);
});

test('rolling sparse summary input includes the current block and newly covered originals with all raw references', () => {
  const original = sparseHistory();
  const initial = span({ messages: original, closedEnds: new Set([3]) });
  const record = adopted(newCompaction('r0', 's0', initial), 'r1');
  const replay = projectionRecords(original, record, 'old adopted evidence');
  const { messages: projected } = projectMessages(replay, original, CONVERSATION);
  const extended = span({ messages: original, closedEnds: new Set([3, 9]), previous: record });
  const before = structuredClone({ original, projected, records: [...replay] });
  const payload = summaryInput(original, CONVERSATION, extended, projected);
  const body = payload.messages[1].content;
  const source = JSON.parse(body.slice(body.indexOf('\n') + 1)) as { references: string[]; messages: unknown[] };
  assert.deepEqual(original.map(message => message.index), [0, 1, 2, 6, 7, 8, 12]);
  assert.deepEqual(source.messages, [projected[1], original[3], original[4], original[5]]);
  const expectedReferences = [CONVERSATION, 'message:c1:1', 'message:c1:2', 'message:c1:6', 'message:c1:7', 'message:c1:8', 't1', 't2', 'r1', 'p1'].sort();
  assert.deepEqual(source.references, expectedReferences);
  assert.deepEqual(payload.references, expectedReferences);
  assert.ok(body.includes('old adopted evidence'));
  assert.ok(body.includes('second task'));
  assert.equal(body.includes('prefix'), false);
  assert.equal(body.includes('current input'), false);
  assert.deepEqual({ original, projected, records: [...replay] }, before);
});

test('a rolling summary fits its budget without resending the large already summarized raw range', () => {
  const original = sparseHistory();
  original[2] = { ...original[2], content: 'large old evidence '.repeat(4_000) };
  const initial = span({ messages: original, closedEnds: new Set([3]) });
  const replay = projectionRecords(original, adopted(newCompaction('r0', 's0', initial), 'r1'), 'concise adopted evidence');
  const { messages: projected } = projectMessages(replay, original, CONVERSATION);
  const extended = span({ messages: original, closedEnds: new Set([3, 9]), previous: initial });
  const raw = summaryInput(original, CONVERSATION, extended);
  const rolling = summaryInput(original, CONVERSATION, extended, projected);
  const budget = inputBudget(4_096, 512, 0);
  const estimateSummary = (messages: ModelMessage[]) => estimateInputTokens({ model: '', maxOutputTokens: 512, messages });
  assert.equal(fits(estimateSummary(raw.messages), budget), false);
  assert.equal(fits(estimateSummary(rolling.messages), budget), true);
  assert.deepEqual(rolling.references, raw.references);
  assert.ok(raw.messages[1].content.includes('large old evidence'));
  assert.equal(rolling.messages[1].content.includes('large old evidence'), false);
});

test('replacement blocks retain verbatim inputs and real provenance without changing raw prefix or tail', () => {
  const original = history().map(message => message.requestId === undefined ? message : { ...message, turnId: `turn-${message.requestId}` });
  original[1] = { ...original[1], content: 'first task\n\n保留空白与原文。' };
  const before = structuredClone(original);
  const projected = replacementMessages(original, span(), 'historical answer');
  assert.deepEqual(projected[0], original[0]);
  assert.deepEqual(projected.slice(2), original.slice(6));
  assert.deepEqual(projected[1], {
    role: 'user',
    content: `${NOTE}\n\nhistorical answer\n\n原始输入(按原顺序):\n\n[ref:message:c1:1] (request t1, turn turn-t1)\nfirst task\n\n保留空白与原文。\n\n[ref:message:c1:3] (request t2, turn turn-t2)\nsecond task`,
  });
  assert.equal('index' in projected[1], false);
  assert.notStrictEqual(projected[0], original[0]);
  assert.notStrictEqual(projected[3].toolCalls, original[7].toolCalls);
  projected[3].toolCalls![0].id = 'local-only';
  assert.deepEqual(original, before);
});

test('sparse main-conversation replacement inputs use their actual unscoped message references', () => {
  const original = sparseHistory();
  const found = closedRange('main', { messages: original, closedEnds: new Set([3, 9]), keepRecent: 1 });
  assert.ok(found !== null);
  const record = adopted(newCompaction('r0', 's0', found), 'r1');
  const replay = projectionRecords(original, record);
  const projected = projectMessages(replay, original, 'main');
  assert.deepEqual(projected.compaction, record);
  assert.equal(projected.messages.length, 3);
  assert.ok(projected.messages[1].content.includes('[ref:message:1] (request t1)\nfirst task'));
  assert.ok(projected.messages[1].content.includes('[ref:message:6] (request t2)\nsecond task'));
  assert.equal(projected.messages[1].content.includes('message:main:'), false);
  assert.equal(projected.messages[1].content.includes('[ref:message:3]'), false);
  assert.deepEqual(projected.messages[2], original[6]);
  assert.deepEqual(sourceMessages(replay, original, buildInteractiveMessages(projected.messages), 'main'), original);
});

test('adoption projection uses its saved block and wire fields without changing inputs, records or old frozen requests', () => {
  const original = history();
  const record = adopted(newCompaction('r0', 's0', span({ closedEnds: new Set([3]) })), 'r1');
  const replay = projectionRecords(original, record);
  const replacement = replay.get('request:r1') as { messages: ModelMessage[] };
  const summary = replay.get('request:s0') as { messages: ModelMessage[] };
  summary.messages = [{ role: 'system', content: 'private summary prompt' }];
  const oldFrozen = buildInteractiveMessages(original);
  const before = structuredClone({ original, records: [...replay], oldFrozen });
  const projected = projectMessages(replay, original, CONVERSATION);
  assert.deepEqual(projected.compaction, record);
  assert.deepEqual(projected.messages[0], original[0]);
  assert.deepEqual(projected.messages.slice(2), original.slice(3));
  assert.deepEqual(projected.messages[1], replacement.messages[1]);
  assert.equal(JSON.stringify(projected.messages).includes('private summary prompt'), false);
  assert.equal(replacement.messages.some(message => 'index' in message || 'createdAt' in message), false);
  assert.deepEqual(buildInteractiveMessages(projected.messages), replacement.messages);
  assert.deepEqual(replacement.messages.find(message => message.role === 'tool'), { role: 'tool', content: 'ok', callId: 'p1' });
  assert.deepEqual({ original, records: [...replay], oldFrozen }, before);
  projected.messages[1].content = 'local projection edit';
  assert.deepEqual({ original, records: [...replay], oldFrozen }, before);
});

test('unadopted and other-conversation compactions leave an independent original clone', () => {
  const original = sparseHistory();
  const other: Span = { historyId: 'other', from: 50, to: 52, fromMessage: 'message:other:50', toMessage: 'message:other:51' };
  const replay = new Map<string, unknown>([
    [compactionKey('pending'), newCompaction('pending', 'summary-pending', span())],
    [compactionKey('foreign'), adopted(newCompaction('foreign', 'summary-foreign', other), 'replacement-foreign')],
  ]);
  const before = structuredClone([...replay]);
  const projected = projectMessages(replay, original, CONVERSATION);
  assert.deepEqual(projected, { messages: original, compaction: null });
  assert.notStrictEqual(projected.messages, original);
  assert.notStrictEqual(projected.messages[0], original[0]);
  assert.deepEqual([...replay], before);
});

test('rolling projection chooses the greatest physical end and emits exactly one saved block', () => {
  const original = sparseHistory();
  const first = adopted(newCompaction('r0', 's0', span({ messages: original, closedEnds: new Set([3]) })), 'r1');
  const latest = adopted(newCompaction('r2', 's2', span({ messages: original, closedEnds: new Set([3, 9]) }), { previous: 'r0' }), 'r3');
  const replay = new Map([...projectionRecords(original, latest, 'latest evidence'), ...projectionRecords(original, first, 'old evidence')]);
  const projected = projectMessages(replay, original, CONVERSATION);
  assert.deepEqual(projected.compaction, latest);
  assert.equal(projected.messages.filter(message => !('index' in message)).length, 1);
  assert.ok(projected.messages[1].content.includes('latest evidence'));
  assert.equal(projected.messages[1].content.includes('old evidence'), false);
  assert.deepEqual(projected.messages[2], original[6]);
  const equalEnd = adopted(newCompaction('r4', 's4', latest), 'r5');
  for (const [key, value] of projectionRecords(original, equalEnd, 'later committed evidence')) replay.set(key, value);
  assert.equal(projectMessages(replay, original, CONVERSATION).compaction?.source, 'r4');
});

test('adopted blocks require source, summary and replacement relationships from the same snapshot', () => {
  const original = history();
  const record = adopted(newCompaction('r0', 's0', span()), 'r1');
  const replay = projectionRecords(original, record);
  const summary = replay.get('request:s0') as Record<string, unknown>;
  const replacement = replay.get('request:r1') as Record<string, unknown>;
  const wrong: readonly (readonly [string, unknown])[] = [
    ['request:r0', null], ['request:s0', { ...summary, purpose: 'answer' }],
    ['request:s0', { ...summary, summaryFor: 'foreign' }], ['request:r1', { ...replacement, replaces: 'foreign' }],
  ];
  for (const key of ['request:r0', 'request:s0', 'request:r1']) {
    const missing = new Map(replay);
    missing.delete(key);
    assert.throws(() => projectMessages(missing, original, CONVERSATION), corrupt, key);
  }
  for (const [key, value] of wrong) {
    assert.throws(() => projectMessages(new Map(replay).set(key, value), original, CONVERSATION), corrupt, key);
  }
});

test('saved replacement payloads must contain the same wire prefix, a historical block and an original tail prefix', () => {
  const original = history();
  const record = adopted(newCompaction('r0', 's0', span({ closedEnds: new Set([3]) })), 'r1');
  const replay = projectionRecords(original, record);
  const replacement = replay.get('request:r1') as { messages: ModelMessage[] };
  const saved = replacement.messages;
  const wrong: unknown[] = [
    undefined, {}, saved.slice(0, 1),
    [{ role: 'system', content: 'changed prefix' }, ...saved.slice(1)],
    [{ ...saved[0], index: 0 }, ...saved.slice(1)],
    [saved[0], { role: 'system', content: saved[1].content }, ...saved.slice(2)],
    [saved[0], { role: 'user', content: 'unmarked summary' }, ...saved.slice(2)],
    [saved[0], { ...saved[1], index: 1 }, ...saved.slice(2)],
    saved.map(message => message.role === 'tool' ? { ...message, callId: 'r1' } : message),
    [...saved, { role: 'assistant', content: 'extra tail' }],
  ];
  for (const messages of wrong) {
    const bad = new Map(replay).set('request:r1', { ...replacement, messages });
    assert.throws(() => projectMessages(bad, original, CONVERSATION), corrupt);
  }
  const shortened = new Map(replay).set('request:r1', { ...replacement, messages: saved.slice(0, 3) });
  assert.deepEqual(buildInteractiveMessages(projectMessages(shortened, original, CONVERSATION).messages), saved);
});

test('a projected range must have real endpoints in this snapshot and all adopted ranges keep one origin', () => {
  const original = sparseHistory();
  const record = adopted(newCompaction('r0', 's0', span({ messages: original, closedEnds: new Set([3, 9]) })), 'r1');
  const replay = projectionRecords(original, record);
  for (const [from, to] of [[3, 9], [1, 12], [1, 14]]) {
    const missing = { ...record, from, to, fromMessage: `message:c1:${from}`, toMessage: `message:c1:${to - 1}` };
    assert.throws(() => projectMessages(new Map(replay).set(compactionKey('r0'), missing), original, CONVERSATION), corrupt);
  }
  assert.throws(() => projectMessages(replay, original.filter(message => message.index !== 1), CONVERSATION), corrupt);
  const moved = adopted(newCompaction('r2', 's2', { ...record, from: 6, fromMessage: 'message:c1:6' }), 'r3');
  const conflicting = new Map([...replay, ...projectionRecords(original, moved)]);
  assert.throws(() => projectMessages(conflicting, original, CONVERSATION), corrupt);
});

test('source restoration maps every frozen wire prefix through the actual sparse adopted span', () => {
  const original = sparseHistory();
  const record = adopted(newCompaction('r0', 's0', span({ messages: original, closedEnds: new Set([3, 9]) })), 'r1');
  const replay = projectionRecords(original, record);
  const projected = buildInteractiveMessages(projectMessages(replay, original, CONVERSATION).messages);
  const expectedEnds = [0, 1, 6, 7];
  for (let length = 0; length <= projected.length; length += 1) {
    const frozen = structuredClone(projected.slice(0, length));
    const before = structuredClone(frozen);
    const sources = sourceMessages(replay, original, frozen, CONVERSATION);
    assert.deepEqual(sources, original.slice(0, expectedEnds[length]));
    assert.deepEqual(frozen, before);
    if (sources.length > 0) assert.notStrictEqual(sources[0], original[0]);
  }
  assert.throws(() => sourceMessages(replay, original, [{ role: 'system', content: 'wrong prefix' }], CONVERSATION), corrupt);
  assert.throws(() => sourceMessages(replay, original, [...projected, { role: 'user', content: 'later input' }], CONVERSATION), corrupt);
});

test('old frozen wire prefixes restore original sources from their own preparation records', () => {
  const original = history();
  const prepared = new Map<string, unknown>();
  const oldFrozen = buildInteractiveMessages(original).slice(0, 6);
  const later = projectionRecords(original, adopted(newCompaction('r0', 's0', span()), 'r1'));
  assert.deepEqual(sourceMessages(prepared, original, oldFrozen, CONVERSATION), original.slice(0, 6));
  assert.throws(() => sourceMessages(later, original, oldFrozen, CONVERSATION), corrupt);
  assert.deepEqual(oldFrozen, buildInteractiveMessages(original).slice(0, 6));
  const wrongProvider = oldFrozen.map(message => message.role === 'tool' ? { ...message, callId: 'r1' } : message);
  assert.throws(() => sourceMessages(prepared, original, wrongProvider, CONVERSATION), corrupt);
});

test('identical summary text does not choose the adoption version used for original sources', () => {
  const original = history().filter(message => message.index !== 3).map((message, index) => ({ ...message, index }));
  const firstSpan: Span = { historyId: CONVERSATION, from: 1, to: 3, fromMessage: 'message:c1:1', toMessage: 'message:c1:2' };
  const latestSpan: Span = { ...firstSpan, to: 5, toMessage: 'message:c1:4' };
  const first = adopted(newCompaction('r0', 's0', firstSpan), 'r1');
  const latest = adopted(newCompaction('r2', 's2', latestSpan, { previous: 'r0' }), 'r3');
  const prepared = projectionRecords(original, first, 'same saved evidence');
  const later = new Map([...prepared, ...projectionRecords(original, latest, 'same saved evidence')]);
  const frozen = buildInteractiveMessages(projectMessages(prepared, original, CONVERSATION).messages).slice(0, 2);
  assert.deepEqual(frozen, buildInteractiveMessages(projectMessages(later, original, CONVERSATION).messages).slice(0, 2));
  assert.deepEqual(sourceMessages(prepared, original, frozen, CONVERSATION), original.slice(0, 3));
  assert.deepEqual(sourceMessages(later, original, frozen, CONVERSATION), original.slice(0, 5));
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
  const extended = newCompaction('r1', 's1', span({ messages: pairedHistory(), closedEnds: new Set([3, 6, 9]) }), { previous: 'r0' });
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
