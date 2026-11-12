/** A 2xx response that is not SSE is classified from a bounded error body.

    A gateway can answer `200` + `application/json` `{"error":{...}}` instead of
    an event stream. That is an upstream error, not a frame-shape failure: the
    stable code and `retryable` follow the same buckets as a non-2xx response,
    read from the closed token table a stream error frame reads too. A body that
    is not that shape stays `invalid-stream`, and an object no bucket places
    stays `invalid-request`. Only the first 64KiB is read, and neither the body
    nor its `message` is copied onto the error. */
import assert from 'node:assert/strict';
import http from 'node:http';
import test from 'node:test';
import type { TestContext } from 'node:test';

import type { Provider } from '../src/definitions/provider.js';
import { ModelError } from '../src/errors/modelError.js';
import { chatCompletions } from '../src/llm/protocol.js';
import type { ModelEvent, ModelRequest } from '../src/llm/types.js';

const LIMIT = 64 * 1024;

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

/** Serve the reply on an ephemeral port and return the base URL the protocol posts to. */
async function serve(t: TestContext, reply: (response: http.ServerResponse) => void): Promise<string> {
  const server = http.createServer((incoming, response) => {
    incoming.resume();
    reply(response);
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => {
    // A kept-alive socket would otherwise hold `close` open until its idle timeout.
    server.closeAllConnections();
    return new Promise<void>(resolve => server.close(() => resolve()));
  });
  const address = server.address();
  assert.ok(address !== null && typeof address === 'object');
  return `http://127.0.0.1:${address.port}/v1`;
}

/** Run one real wire call and return the events up to the point it settles. */
async function exchange(baseUrl: string, signal = new AbortController().signal): Promise<ModelEvent[]> {
  const events: ModelEvent[] = [];
  for await (const event of chatCompletions.stream(request(baseUrl), signal)) events.push(event);
  return events;
}

/** Run one real wire call to completion and return the failure it raised. */
async function failure(baseUrl: string, signal = new AbortController().signal): Promise<ModelError> {
  try {
    await exchange(baseUrl, signal);
  } catch (error) {
    assert.ok(error instanceof ModelError, `expected a ModelError, got ${String(error)}`);
    return error;
  }
  assert.fail('the protocol must report a failure');
}

/** One JSON reply with a status and content type; the body is not SSE unless asked. */
async function answer(t: TestContext, status: number, body: string, contentType = 'application/json'): Promise<ModelError> {
  const baseUrl = await serve(t, response => {
    response.writeHead(status, { 'content-type': contentType });
    response.end(body);
  });
  return failure(baseUrl);
}

test('a 200 rate-limit error object is retryable rate-limit', async t => {
  const error = await answer(t, 200, JSON.stringify({ error: { code: 'rate_limit_exceeded' } }));
  assert.equal(error.code, 'rate-limit');
  assert.equal(error.retryable, true);
});

test('a 200 invalid-request error type is not retryable', async t => {
  const error = await answer(t, 200, JSON.stringify({ error: { type: 'invalid_request_error', message: 'sk-LEAK' } }));
  assert.equal(error.code, 'invalid-request');
  assert.equal(error.retryable, false);
  // The provider's prose never reaches the error.
  assert.equal(error.message, 'invalid-request');
});

test('a 200 body that is not an error object stays invalid-stream', async t => {
  for (const body of [
    'not-json',
    JSON.stringify({ choices: [], note: 'sk-LEAK' }),
    JSON.stringify({ error: 'rate_limit_exceeded' }),
    JSON.stringify({ code: 'concurrency_exceeded' }),
    '{"error":{"code":"rate_limit_exceeded"',
  ]) {
    const error = await answer(t, 200, body);
    assert.equal(error.code, 'invalid-stream', body);
    assert.equal(error.retryable, false, body);
    assert.equal(error.message, 'invalid-stream', body);
  }
});

test('a leading space or newline keeps a 200 error body invalid-stream', async t => {
  // Python's `JSONDecoder().raw_decode(text)` and Rust's `first_json_value`
  // both require the JSON value at the first byte, so a body that starts with
  // JSON whitespace is not the error shape in any of the three SDKs.
  const body = '{"error":{"code":"rate_limit_exceeded"}}';
  for (const whitespace of [' ', '\n', '\r\n', '\t', '  ']) {
    const error = await answer(t, 200, whitespace + body);
    assert.equal(error.code, 'invalid-stream', JSON.stringify(whitespace));
    assert.equal(error.retryable, false, JSON.stringify(whitespace));
    assert.equal(error.message, 'invalid-stream', JSON.stringify(whitespace));
  }
});

test('a 200 body past 64KiB is read only up to the bound', async t => {
  const prefix = 'Z'.repeat(LIMIT + 1);
  const baseUrl = await serve(t, response => {
    response.writeHead(200, { 'content-type': 'application/json' });
    // Only the prefix is written: a client that keeps reading blocks here until
    // the timeout aborts it, and that abort is not a ModelError.
    response.write(prefix);
  });
  const error = await failure(baseUrl, AbortSignal.timeout(5000));
  assert.equal(error.code, 'invalid-stream');
  assert.equal(error.retryable, false);
});

test('an error object inside the bound is classified and the tail is dropped', async t => {
  const payload = JSON.stringify({ error: { code: 'rate_limit_exceeded' } });
  const baseUrl = await serve(t, response => {
    response.writeHead(200, { 'content-type': 'application/json' });
    response.write(payload + 'MARKER-SECRET-TAIL' + 'Z'.repeat(LIMIT + 1024));
  });
  const error = await failure(baseUrl, AbortSignal.timeout(5000));
  assert.equal(error.code, 'rate-limit');
  assert.equal(error.retryable, true);
  assert.equal(error.message, 'rate-limit');
});

test('an error stream is unchanged', async t => {
  const frame = (payload: unknown) => `data: ${JSON.stringify(payload)}\n\n`;
  const body = frame({ choices: [{ index: 0, delta: { content: 'ok' }, finish_reason: null }] })
    + frame({ choices: [{ index: 0, delta: {}, finish_reason: 'stop' }] })
    + 'data: [DONE]\n\n';
  for (const contentType of ['text/event-stream', 'text/event-stream; charset=utf-8']) {
    const baseUrl = await serve(t, response => {
      response.writeHead(200, { 'content-type': contentType });
      response.end(body);
    });
    const events = await exchange(baseUrl);
    const result = events.at(-1);
    assert.ok(result?.type === 'result', contentType);
    assert.equal(result.text, 'ok', contentType);
    assert.equal(result.stop, 'stop', contentType);
  }
});

test('a non-2xx response keeps its status classification', async t => {
  const cases: readonly (readonly [number, unknown, string, boolean])[] = [
    [429, { error: { code: 'rate_limit_exceeded' } }, 'rate-limit', true],
    [429, { error: { type: 'invalid_request_error' } }, 'rate-limit', true],
    [401, { error: { code: 'rate_limit_exceeded' } }, 'model-auth', false],
    [429, { error: { code: 'context_length_exceeded' } }, 'context-overflow', false],
    [400, { error: { code: 'context_length_exceeded' } }, 'context-overflow', false],
    [500, 'nope', 'transport', true],
    [400, { error: { type: 'invalid_request_error' } }, 'invalid-request', false],
  ];
  for (const [status, payload, code, retryable] of cases) {
    const error = await answer(t, status, typeof payload === 'string' ? payload : JSON.stringify(payload));
    assert.equal(error.code, code, `status ${status}`);
    assert.equal(error.retryable, retryable, `status ${status}`);
  }
});

test('wire tokens and an embedded status follow the non-2xx table', async t => {
  const cases: readonly (readonly [unknown, string, boolean])[] = [
    [{ error: { code: 'context_overflow' } }, 'context-overflow', false],
    [{ error: { type: 'authentication_error' } }, 'model-auth', false],
    [{ error: { code: 'invalid_api_key' } }, 'model-auth', false],
    [{ error: { type: 'permission_denied' } }, 'model-auth', false],
    [{ error: { code: 'insufficient_quota' } }, 'rate-limit', true],
    [{ error: { code: 'concurrency_exceeded' } }, 'rate-limit', true],
    [{ error: { type: 'too_many_requests' } }, 'rate-limit', true],
    [{ error: { type: 'server_error' } }, 'transport', true],
    [{ error: { code: 'bad_gateway' } }, 'transport', true],
    [{ error: { code: 'engine_overloaded' } }, 'transport', true],
    // `api_error` also names a deterministic upstream failure, so the shared
    // table keeps it out of the retryable bucket here as well.
    [{ error: { type: 'api_error', message: 'spent on reasoning' } }, 'model-error', false],
    [{ error: { code: 429 } }, 'rate-limit', true],
    [{ error: { code: '503' } }, 'transport', true],
    [{ error: { code: 418 } }, 'invalid-request', false],
    [{ error: { code: 'unknown_parameter', message: 'sk-LEAK' } }, 'invalid-request', false],
    [{ error: {} }, 'invalid-request', false],
  ];
  for (const [payload, code, retryable] of cases) {
    const error = await answer(t, 200, JSON.stringify(payload));
    assert.equal(error.code, code, JSON.stringify(payload));
    assert.equal(error.retryable, retryable, JSON.stringify(payload));
  }
});
