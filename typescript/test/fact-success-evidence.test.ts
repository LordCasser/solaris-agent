/** Completion requires saved evidence, a successful receipt pair and a succeeded call. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { toolFacts } from '../src/core/surface/facts.js';
import { ServiceError } from '../src/errors/serviceError.js';

const scope = { requestId: 'r1', conversationId: 'main' };
function snapshot(extra: Record<string, unknown> = {}): Map<string, unknown> {
  return new Map<string, unknown>([
    ['session', { kind: 'interactive' }],
    ['conversation', { conversationId: 'main' }],
    ['input:r1', { requestId: 'r1', status: 'included', turnId: 't1' }],
    ['turn:t1', { turnId: 't1', requestId: 'r1', status: 'running' }],
    ['request:q1', { purpose: 'answer', owner: { submissionId: 'r1', turnId: 't1', conversationKey: 'conversation' } }],
    ['call:c1', { callRef: 'c1', name: 'look', rawArguments: '{}', status: 'succeeded', turnId: 't1', requestId: 'r1', ...extra }],
    ['message:1', { index: 1, role: 'assistant', turnId: 't1', toolCalls: [{ callRef: 'c1', name: 'look' }] }],
    ['message:2', { index: 2, role: 'tool', turnId: 't1', callRef: 'c1', name: 'look', isError: false }],
  ]);
}
function fact(records: Map<string, unknown>) {
  return toolFacts(records, 1, { scope }).items[0];
}

test('a succeeded call with a successful receipt pair but no saved evidence is unknown', () => {
  for (const extra of [{}, { evidence: null }]) {
    const item = fact(snapshot(extra));
    assert.equal(item.status, 'unknown');
    assert.equal(item.evidence, undefined);
  }
});

test('saved inline JSON values and valid artifact markers complete a succeeded paired call', () => {
  for (const evidence of [
    ...[null, false, 0, '', [], {}].map(value => ({ value })),
    { artifactRef: 'a'.repeat(64), bytes: 0 },
  ]) {
    const item = fact(snapshot({ evidence }));
    assert.equal(item.status, 'completed');
    assert.equal(item.evidence?.ref.field, 'evidence');
  }
});

test('evidence alone, an unpaired receipt or an unfinished call cannot prove completion', () => {
  for (const removed of [['message:1', 'message:2'], ['message:1'], ['message:2']]) {
    const records = snapshot({ evidence: { value: false } });
    for (const id of removed) records.delete(id);
    assert.equal(fact(records).status, 'unknown');
  }
  assert.equal(fact(snapshot({ status: 'running', evidence: { value: null } })).status, 'unknown');
  const records = snapshot({ evidence: { value: 0 } });
  records.set('message:2', { ...records.get('message:2') as object, isError: true });
  assert.equal(fact(records).status, 'unknown');
});

test('malformed saved evidence still rejects the read even without a success pair', () => {
  for (const evidence of [false, [], {}, { value: undefined }, { value: 1, extra: true },
    { artifactRef: 'bad', bytes: 0 }, { artifactRef: 'a'.repeat(64), bytes: -1 }]) {
    for (const paired of [true, false]) {
      const records = snapshot({ evidence });
      if (!paired) { records.delete('message:1'); records.delete('message:2'); }
      assert.throws(() => fact(records), (error: unknown) =>
        error instanceof ServiceError && error.code === 'corrupt-session' && error.status === 503);
    }
  }
});

test('receipt body markers cannot substitute for saved evidence and receipt content is never read', () => {
  const records = snapshot();
  const receipt = { ...records.get('message:2') as object,
    content: JSON.stringify({ artifactRef: 'a'.repeat(64), bytes: 9 }) };
  records.set('message:2', receipt);
  assert.equal(fact(records).status, 'unknown');
  Object.defineProperty(receipt, 'content', { get() { throw new Error('receipt content must not be read'); } });
  assert.equal(fact(records).status, 'unknown');
});
