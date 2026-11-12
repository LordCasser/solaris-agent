/** Complete protocol blocks belong to one attempt, independently of previews. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { AttemptAborted, failedAttempt, runAttempt, succeededAttempt } from '../src/core/model/attempt.js';
import { AttemptObservation } from '../src/core/model/observation.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { ModelError } from '../src/errors/modelError.js';
import type { ContentBlock, ModelEvent, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import { makeServer, PRINCIPAL, PROVIDER } from './fakes.js';

const START = '2026-01-01T00:00:00Z';
const REQUEST: FrozenRequest = {
  model: 'prov/text', wireModel: 'text', maxOutputTokens: 256,
  origin: 'generation', purpose: 'answer', owner: { submissionId: 'r1' },
  messages: [{ role: 'user', content: 'hello' }], frozenAt: START,
};
const MIXED: ContentBlock[] = [
  { type: 'reasoning', text: '先想 🧠\n"\\' },
  { type: 'text', text: '你好\n' },
  { type: 'text', text: '' },
  { type: 'text', text: '"\\🌍' },
  { type: 'reasoning', text: '' },
  { type: 'reasoning', text: '然后' },
];
const VALID: { name: string; result: ModelResult; blocks: ContentBlock[] }[] = [
  { name: 'mixed Unicode, escapes, empty and adjacent blocks', result: { text: '你好\n"\\🌍', stop: 'stop', blocks: MIXED }, blocks: MIXED },
  { name: 'reasoning only', result: { text: '', stop: 'stop', blocks: [{ type: 'reasoning', text: 'thinking' }] }, blocks: [{ type: 'reasoning', text: 'thinking' }] },
  { name: 'explicit empty blocks', result: { text: '', stop: 'stop', blocks: [] }, blocks: [] },
  { name: 'missing blocks with text', result: { text: 'answer', stop: 'stop' }, blocks: [{ type: 'text', text: 'answer' }] },
  { name: 'missing blocks with empty text', result: { text: '', stop: 'stop' }, blocks: [] },
  { name: 'undefined optional blocks', result: { text: 'answer', stop: 'stop', blocks: undefined }, blocks: [{ type: 'text', text: 'answer' }] },
];
const INVALID: { name: string; result: unknown }[] = [
  { name: 'null blocks', result: { text: '', stop: 'stop', blocks: null } },
  { name: 'object blocks', result: { text: '', stop: 'stop', blocks: {} } },
  { name: 'null entry', result: { text: '', stop: 'stop', blocks: [null] } },
  { name: 'array entry', result: { text: '', stop: 'stop', blocks: [[]] } },
  { name: 'extra entry key', result: { text: 'a', stop: 'stop', blocks: [{ type: 'text', text: 'a', extra: true }] } },
  { name: 'symbol entry key', result: { text: 'a', stop: 'stop', blocks: [{ type: 'text', text: 'a', [Symbol('extra')]: true }] } },
  { name: 'nonenumerable entry key', result: { text: 'a', stop: 'stop', blocks: [Object.defineProperty({ type: 'text', text: 'a' }, 'extra', { value: true })] } },
  { name: 'unknown type', result: { text: '', stop: 'stop', blocks: [{ type: 'image', text: '' }] } },
  { name: 'nonstring block text', result: { text: '', stop: 'stop', blocks: [{ type: 'reasoning', text: 1 }] } },
  { name: 'missing block text', result: { text: '', stop: 'stop', blocks: [{ type: 'text' }] } },
  { name: 'mismatched text', result: { text: 'wrong', stop: 'stop', blocks: [{ type: 'text', text: 'right' }] } },
  { name: 'reasoning included in text', result: { text: 'thinking', stop: 'stop', blocks: [{ type: 'reasoning', text: 'thinking' }] } },
  { name: 'nonstring result text', result: { text: 1, stop: 'stop' } },
  { name: 'unknown stop', result: { text: '', stop: 'unknown' } },
];

/** Invalid fixtures deliberately cross the typed custom-protocol boundary. */
function resultEvent(result: unknown): ModelEvent {
  return { type: 'result', ...(result as ModelResult) };
}
function scripted(result: unknown, onSend: () => void = () => {}): ProviderProtocol & { calls: number } {
  return {
    calls: 0,
    async *stream(): AsyncGenerator<ModelEvent> {
      this.calls += 1;
      onSend();
      yield { type: 'usage', usage: { input: 23 }, finalFields: ['input'] };
      yield { type: 'delta', kind: 'text', text: 'unaccepted preview' };
      yield resultEvent(result);
    },
  };
}
function invalidStream(error: unknown): boolean {
  return error instanceof ModelError && error.code === 'invalid-stream' && error.retryable === false;
}

for (const scenario of VALID) {
  test(`Session persists complete blocks: ${scenario.name}`, async t => {
    const dataDir = mkdtempSync(join(tmpdir(), 'solaris-attempt-blocks-'));
    const protocol = scripted(scenario.result, () => {
      const pending = [...session.journal.records.entries()].filter(([id]) => id.startsWith('attempt:'));
      assert.equal(pending.length, 1);
      assert.equal((pending[0][1] as { status: string }).status, 'pending');
    });
    const server = makeServer(dataDir, protocol);
    t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
    const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
    assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: scenario.result.text });
    await session.whenIdle();
    const attempts = [...session.journal.records.entries()].filter(([id]) => id.startsWith('attempt:'));
    assert.equal(attempts.length, 1);
    const saved = attempts[0][1] as Record<string, unknown>;
    assert.equal(saved.status, 'succeeded');
    assert.equal(saved.number, 1);
    assert.equal(typeof saved.startedAt, 'string');
    assert.equal(typeof saved.finishedAt, 'string');
    assert.equal(saved.text, scenario.result.text);
    assert.deepEqual(saved.blocks, scenario.blocks);
    assert.deepEqual(saved.usage, { input: 23 });
    assert.deepEqual(saved.finalFields, ['input']);
    assert.equal(protocol.calls, 1);
    const versions = session.journal.versions(attempts[0][0]);
    assert.ok(versions);
    assert.equal(versions.length, 2);
  });
}

for (const scenario of INVALID) {
  test(`Session rejects invalid result without success: ${scenario.name}`, async t => {
    const dataDir = mkdtempSync(join(tmpdir(), 'solaris-attempt-invalid-blocks-'));
    const protocol = scripted(scenario.result);
    const server = makeServer(dataDir, protocol);
    t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
    const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
    assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'invalid-stream', retryable: false });
    await session.whenIdle();
    const attempts = [...session.journal.records.values()].filter(value => (value as { status?: string }).status === 'failed' && 'number' in (value as object));
    assert.equal(attempts.length, 1);
    const saved = attempts[0] as Record<string, unknown>;
    assert.deepEqual(saved.error, { code: 'invalid-stream' });
    assert.deepEqual(saved.usage, { input: 23 });
    assert.deepEqual(saved.finalFields, ['input']);
    assert.equal('blocks' in saved, false);
    const attemptId = [...session.journal.records.keys()].find(id => id.startsWith('attempt:'));
    assert.ok(attemptId);
    assert.deepEqual(session.journal.versions(attemptId).map(version => (version.value as { status: string }).status), ['pending', 'failed']);
    assert.equal([...session.journal.records.values()].some(value => (value as { status?: string }).status === 'succeeded'), false);
    assert.equal(protocol.calls, 1);
    assert.equal(session.usage().totals.tokens.input.observed, 23);
    assert.throws(() => succeededAttempt(scenario.result as ModelResult), invalidStream);
    const observed = new AttemptObservation();
    await assert.rejects(runAttempt(scripted(scenario.result), PROVIDER, REQUEST, 'secret', { signal: new AbortController().signal }, observed), error => {
      assert.ok(invalidStream(error));
      const failed = failedAttempt('invalid-stream', START, error);
      assert.equal('usage' in failed && failed.usage?.input, 23);
      assert.deepEqual('finalFields' in failed && failed.finalFields, ['input']);
      return true;
    });
    assert.equal(observed.isActive, false);
  });
}

test('standalone result and successful records each own their complete blocks', async () => {
  const input = structuredClone(VALID[0].result);
  input.toolCalls = [{ id: 'c1', name: 'lookup', arguments: '{}' }];
  input.stop = 'tools';
  const expected = structuredClone(input.blocks);
  const observed = new AttemptObservation();
  const result = await runAttempt(scripted(input), PROVIDER, REQUEST, 'secret', { signal: new AbortController().signal }, observed);
  assert.equal(observed.isActive, false);
  assert.deepEqual(result.toolCalls, input.toolCalls);
  assert.notEqual(result.blocks, input.blocks);
  assert.notEqual(result.blocks?.[0], input.blocks?.[0]);
  const saved = succeededAttempt(result, START);
  assert.equal(saved.status, 'succeeded');
  assert.ok('blocks' in saved);
  assert.notEqual(saved.blocks, result.blocks);
  assert.deepEqual(saved.blocks, expected);
  input.blocks![0].text = 'changed input';
  assert.deepEqual(result.blocks, expected);
  result.blocks![1].text = 'changed return';
  result.blocks!.push({ type: 'text', text: 'more' });
  assert.deepEqual(saved.blocks, expected);
  const remembered = failedAttempt('business-rejected', START, result);
  assert.deepEqual('usage' in remembered && remembered.usage, { input: 23 });
  assert.deepEqual('finalFields' in remembered && remembered.finalFields, ['input']);
  for (const scenario of VALID) {
    const direct = succeededAttempt(scenario.result);
    assert.ok('blocks' in direct);
    assert.deepEqual(direct.blocks, scenario.blocks);
    if (scenario.result.blocks !== undefined) {
      assert.notEqual(direct.blocks, scenario.result.blocks);
      if (scenario.blocks.length > 0) assert.notEqual((direct.blocks as ContentBlock[])[0], scenario.result.blocks[0]);
    }
  }
});

test('cancellation wins over a late invalid result and retains earlier metrics', async () => {
  const controller = new AbortController();
  const observed = new AttemptObservation();
  const entered = Promise.withResolvers<void>();
  const gate = Promise.withResolvers<void>();
  const protocol: ProviderProtocol = {
    async *stream(): AsyncGenerator<ModelEvent> {
      yield { type: 'usage', usage: { input: 17 }, finalFields: ['input'] };
      entered.resolve();
      await gate.promise;
      yield resultEvent({ text: '', stop: 'stop', blocks: null });
      yield { type: 'usage', usage: { input: 999 }, finalFields: ['input'] };
    },
  };
  const pending = runAttempt(protocol, PROVIDER, REQUEST, 'secret', { signal: controller.signal }, observed);
  await entered.promise;
  controller.abort();
  await assert.rejects(pending, error => {
    assert.ok(error instanceof AttemptAborted);
    assert.equal(error.reason, 'cancelled');
    const record = failedAttempt('stop-unknown', START, error);
    assert.deepEqual('usage' in record && record.usage, { input: 17 });
    assert.deepEqual('finalFields' in record && record.finalFields, ['input']);
    return true;
  });
  assert.equal(observed.isActive, false);
  gate.resolve();
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal(observed.snapshot().usage.input, 17);
});
