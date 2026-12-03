/** A choice `delta` that is not an object fails the call.

    Python rejects `delta is not None and not isinstance(delta, dict)` before
    it reads tool or content fields. A string, number, boolean, or array used
    to look like an empty increment here, so a finished frame completed.
    Missing and null stay empty increments and still finish. */
import assert from 'node:assert/strict';
import http from 'node:http';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { failedAttempt, runAttempt, succeededAttempt } from '../src/llm/attempt.js';
import type { AttemptRecord } from '../src/llm/attempt.js';
import type { FrozenRequest } from '../src/runtime/context/request.js';
import type { Provider } from '../src/definitions/provider.js';
import { ModelError } from '../src/errors/modelError.js';
import { chatCompletions } from '../src/llm/protocol.js';
import type { ModelEvent, ModelRequest, ModelResult } from '../src/llm/types.js';

const FROZEN: FrozenRequest = {
  requestRef: 'req-ref-1',
  model: 'prov/text',
  wireModel: 'text',
  providerId: 'prov',
  maxOutputTokens: 128,
  purpose: 'turn',
  owner: { conversationId: 'main', branchId: 'b1', submissionId: 'req-1' },
  messages: [{ role: 'user', content: 'hello' }],
  budget: {
    contextTokens: 8192,
    estimatedInputTokens: 20,
    reservedOutputTokens: 128,
    headroomTokens: 1024,
    availableInputBudget: 7040,
    remainingInputTokens: 7020,
    ratio: 20 / 7040,
  },
  createdAt: '2026-01-01T00:00:00Z',
};

function sse(payload: unknown): string {
  return `data: ${JSON.stringify(payload)}\n\ndata: [DONE]\n\n`;
}

function choice(delta: unknown, finish = 'stop', includeDelta = true): string {
  const frame: Record<string, unknown> = { index: 0, finish_reason: finish };
  if (includeDelta) frame.delta = delta;
  return sse({ choices: [frame] });
}

function provider(baseUrl: string): Provider {
  return {
    id: 'prov',
    type: 'chat-completions',
    baseUrl,
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: [{ id: 'text', contextTokens: 8192, maxOutputTokens: 128 }],
  };
}

function request(baseUrl: string): ModelRequest {
  return {
    provider: provider(baseUrl),
    payload: { model: 'text', messages: [{ role: 'user', content: 'hello' }], maxOutputTokens: 128 },
    secret: 'sk-test',
  };
}

/** Serve one fixed SSE body on an ephemeral port and return the base URL. */
async function serve(t: TestContext, body: string): Promise<string> {
  const bytes = Buffer.from(body, 'utf8');
  const server = http.createServer((incoming, response) => {
    incoming.resume();
    response.writeHead(200, { 'content-type': 'text/event-stream', 'content-length': bytes.byteLength, connection: 'close' });
    response.on('error', () => undefined);
    response.end(bytes);
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => {
    server.closeAllConnections();
    return new Promise<void>(resolve => server.close(() => resolve()));
  });
  const address = server.address();
  assert.ok(address !== null && typeof address === 'object');
  return `http://127.0.0.1:${address.port}/v1`;
}

/** Run one real frame stream. A completion is a failure of the invalid cases. */
async function exchange(baseUrl: string): Promise<{ error: ModelError; events: ModelEvent[] }> {
  const events: ModelEvent[] = [];
  try {
    for await (const event of chatCompletions.stream(request(baseUrl), new AbortController().signal)) events.push(event);
  } catch (error) {
    assert.ok(error instanceof ModelError, `expected a ModelError, got ${String(error)}`);
    return { error, events };
  }
  assert.fail(`the stream completed: ${JSON.stringify(events)}`);
}

/** Run one real attempt. A returned result is a completion, not a protocol failure. */
async function attempt(baseUrl: string): Promise<{ error: ModelError; record: AttemptRecord } | { result: ModelResult; record: AttemptRecord }> {
  try {
    const result = await runAttempt(chatCompletions, provider(baseUrl), FROZEN, 'sk-test', { signal: new AbortController().signal });
    return { result, record: succeededAttempt(result) };
  } catch (error) {
    assert.ok(error instanceof ModelError, `expected a ModelError, got ${String(error)}`);
    return { error, record: failedAttempt(error.code, undefined, error) };
  }
}

function assertInvalid(seen: { error: ModelError; events: ModelEvent[] }, call: { error?: ModelError; record: AttemptRecord }): void {
  assert.equal(seen.error.code, 'invalid-stream');
  assert.equal(seen.error.message, 'invalid-stream');
  assert.equal(seen.error.retryable, false);
  assert.deepEqual(seen.error.details, { reason: 'invalid-delta' });
  assert.deepEqual(seen.events, []);
  assert.equal(call.error?.code, 'invalid-stream');
  assert.equal(call.record.status, 'failed');
  assert.deepEqual(call.record.error, { code: 'invalid-stream', details: { reason: 'invalid-delta' } });
}

test('a string delta with a stop finish fails the attempt instead of completing', async t => {
  const baseUrl = await serve(t, choice('x', 'stop'));
  const call = await attempt(baseUrl);
  if (!('error' in call)) assert.fail(`attempt completed: ${JSON.stringify(call.result)}`);
  assertInvalid(await exchange(baseUrl), call);
});

test('a number, boolean, or array delta is invalid-stream', async t => {
  for (const delta of [42, true, [] as unknown[]]) {
    const baseUrl = await serve(t, choice(delta, 'stop'));
    const seen = await exchange(baseUrl);
    const call = await attempt(baseUrl);
    assertInvalid(seen, call);
  }
});

test('a null delta and a missing delta still finish as an empty stop', async t => {
  const terminals: { label: string; events: ModelEvent[]; result: ModelResult; record: AttemptRecord }[] = [];
  for (const [label, body] of [['null', choice(null, 'stop')], ['missing', choice(undefined, 'stop', false)]] as const) {
    const baseUrl = await serve(t, body);
    const events: ModelEvent[] = [];
    for await (const event of chatCompletions.stream(request(baseUrl), new AbortController().signal)) events.push(event);
    const call = await attempt(baseUrl);
    assert.ok(!('error' in call), `${label} must complete`);
    terminals.push({ label, events, result: call.result, record: call.record });
  }
  const expectedEvents: ModelEvent[] = [{ type: 'result', text: '', stop: 'stop' }];
  const expectedResult: ModelResult = { text: '', blocks: [], stop: 'stop' };
  for (const terminal of terminals) {
    assert.deepEqual(terminal.events, expectedEvents, terminal.label);
    assert.equal(terminal.result.text, expectedResult.text, terminal.label);
    assert.deepEqual(terminal.result.blocks, expectedResult.blocks, terminal.label);
    assert.equal(terminal.result.stop, expectedResult.stop, terminal.label);
    assert.equal(terminal.result.toolCalls, undefined, terminal.label);
    assert.equal(terminal.record.status, 'succeeded', terminal.label);
    assert.equal(terminal.record.stop, 'stop', terminal.label);
    assert.equal(terminal.record.text, '', terminal.label);
    assert.deepEqual(terminal.record.blocks, [], terminal.label);
  }
});

test('object deltas still complete', async t => {
  const content = choice({ content: 'hello' }, 'stop');
  const empty = choice({}, 'stop');
  const tools = choice({
    tool_calls: [{ index: 0, id: 'call-1', type: 'function', function: { name: 'lookup', arguments: '{}' } }],
  }, 'tool_calls');
  const contentUrl = await serve(t, content);
  const contentEvents: ModelEvent[] = [];
  for await (const event of chatCompletions.stream(request(contentUrl), new AbortController().signal)) contentEvents.push(event);
  assert.deepEqual(contentEvents, [
    { type: 'delta', kind: 'text', text: 'hello' },
    { type: 'result', text: 'hello', blocks: [{ type: 'text', text: 'hello' }], stop: 'stop' },
  ]);
  const emptyUrl = await serve(t, empty);
  const emptyEvents: ModelEvent[] = [];
  for await (const event of chatCompletions.stream(request(emptyUrl), new AbortController().signal)) emptyEvents.push(event);
  assert.deepEqual(emptyEvents, [{ type: 'result', text: '', stop: 'stop' }]);
  const toolUrl = await serve(t, tools);
  const toolCall = await attempt(toolUrl);
  assert.ok(!('error' in toolCall));
  assert.equal(toolCall.record.status, 'succeeded');
  assert.equal(toolCall.result.stop, 'tools');
  assert.deepEqual(toolCall.result.toolCalls, [{ id: 'call-1', name: 'lookup', arguments: '{}' }]);
});
