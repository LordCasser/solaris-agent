/** Query syntax precedes damage checks; valid scopes cannot hide damaged attempts. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { ServiceError } from '../src/errors/serviceError.js';
import { usageView } from '../src/core/surface/usage.js';

function records(damaged: boolean): Map<string, unknown> {
  return new Map<string, unknown>([
    ['session', { channel: 'flow', sessionId: 'session', kind: 'workflow' }],
    ['input:known', { requestId: 'known', status: 'completed' }],
    ['request:sample', { model: 'prov/text', origin: 'generation', purpose: 'answer', owner: { submissionId: 'known' } }],
    ['attempt:sample:1', { number: 1, status: 'succeeded', usage: { input: damaged ? -1 : 2, output: 1 }, finalFields: ['input', 'output'] }],
  ]);
}

function error(code: string, status: number) {
  return (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;
}

for (const query of [
  { requestId: 'missing' },
  { requestId: 'known', investigationRef: 'conversation:investigation:missing' },
]) {
  test(`valid unknown scope validates all attempts first: ${JSON.stringify(query)}`, () => {
    assert.throws(() => usageView(records(true), 1, query), error('corrupt-session', 503));
    assert.throws(() => usageView(records(false), 1, query), error('usage-scope-not-found', 404));
  });
}

test('invalid query keeps 400 precedence over damaged attempts', () => {
  for (const query of [{ requestId: '' }, { investigationRef: 'missing' }]) {
    assert.throws(() => usageView(records(true), 1, query), error('invalid-usage-scope', 400));
  }
});

test('valid selected scope also rejects damage outside its attempt set', () => {
  const snapshot = records(true);
  snapshot.set('input:empty', { requestId: 'empty', status: 'completed' });
  assert.throws(() => usageView(snapshot, 1, { requestId: 'empty' }), error('corrupt-session', 503));
  const good = records(false);
  good.set('input:empty', { requestId: 'empty', status: 'completed' });
  assert.equal(usageView(good, 1, { requestId: 'empty' }).totals.attempts, 0);
});
