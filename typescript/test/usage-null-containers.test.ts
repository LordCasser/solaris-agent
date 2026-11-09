/** Missing and null attempt containers preserve unknown usage, never zero metrics. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { ServiceError } from '../src/errors/serviceError.js';
import { usageView } from '../src/core/surface/usage.js';

function view(fields: Record<string, unknown>) {
  return usageView(new Map<string, unknown>([
    ['session', { channel: 'gen', sessionId: 'session', kind: 'generation' }],
    ['input:known', { requestId: 'known', status: 'completed' }],
    ['request:sample', { model: 'prov/text', origin: 'generation', purpose: 'answer', owner: { submissionId: 'known' } }],
    ['attempt:sample:1', { number: 1, status: 'succeeded', ...fields }],
  ]), 1);
}

function corrupt(value: unknown) {
  return value instanceof ServiceError && value.code === 'corrupt-session' && value.status === 503;
}

for (const fields of [
  { usage: null },
  { finalFields: null },
  { usage: null, finalFields: null },
  { usage: null, finalFields: [] },
]) {
  test(`null containers equal missing containers: ${JSON.stringify(fields)}`, () => {
    const result = view(fields);
    assert.deepEqual(result, view({}));
    assert.equal(result.totals.attempts, 1);
    assert.equal(result.totals.incompleteAttempts, 1);
    assert.equal(result.totals.tokens.total, null);
    for (const field of ['input', 'output', 'cacheRead', 'cacheWrite', 'reasoning'] as const) {
      assert.deepEqual(result.totals.tokens[field], { observed: null, reportedAttempts: 0, finalAttempts: 0 });
    }
  });
}

test('reported usage without confirmations stays observed and incomplete for missing or null finalFields', () => {
  const usage = { input: 2, output: 0 };
  const result = view({ usage });
  assert.deepEqual(view({ usage, finalFields: null }), result);
  assert.deepEqual(result.totals.tokens.input, { observed: 2, reportedAttempts: 1, finalAttempts: 0 });
  assert.deepEqual(result.totals.tokens.output, { observed: 0, reportedAttempts: 1, finalAttempts: 0 });
  assert.equal(result.totals.incompleteAttempts, 1);
  assert.equal(result.totals.tokens.total, null);
});

test('null metric values remain corrupt with absent or null confirmations', () => {
  for (const field of ['input', 'output', 'cacheRead', 'cacheWrite', 'reasoning']) {
    assert.throws(() => view({ usage: { [field]: null } }), corrupt);
    assert.throws(() => view({ usage: { [field]: null }, finalFields: null }), corrupt);
  }
});

test('confirmed fields still require reported values with missing or null usage', () => {
  for (const fields of [{}, { usage: null }, { usage: {} }, { usage: { output: 1 } }]) {
    assert.throws(() => view({ ...fields, finalFields: ['input'] }), corrupt);
  }
});
