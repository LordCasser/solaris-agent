/** A stream `error` frame is classified, and its diagnostic stays bounded.

    A gateway can start an SSE stream and then deliver `{"error":{...}}` as one
    frame. The token is read through the closed vocabulary the bounded non-SSE
    body uses — `error.code` before `error.type`, classes in `responseError`
    order — and a frame no bucket places is `model-error`, never the non-SSE
    shape failure `invalid-request`. `api_error` names both a transient server
    fault and a spent output budget upstream, so it leaves the transport bucket:
    a host that retried it would replay the same deterministic failure. What a
    frame still reports is its token and a message cut to 4096 UTF-8 bytes; the
    body itself is never copied. */
import assert from 'node:assert/strict';
import http from 'node:http';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { failedAttempt, runAttempt } from '../src/llm/attempt.js';
import type { AttemptRecord } from '../src/llm/attempt.js';
import type { FrozenRequest } from '../src/runtime/context/request.js';
import type { Provider } from '../src/definitions/provider.js';
import { ModelError } from '../src/errors/modelError.js';
import { chatCompletions, nonSseError } from '../src/llm/protocol.js';
import type { ModelEvent, ModelRequest } from '../src/llm/types.js';

/** The frame a gateway sent after spending the whole budget on reasoning. */
const SAMPLE_MESSAGE = 'OpenCode Go: an empty reply, budget spent on reasoning';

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
  return `data: ${JSON.stringify(payload)}\n\n`;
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
    // A frame that fails the stream leaves the server writing to a closed socket.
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

/** Run one real frame stream and return the events reported before the failure. */
async function exchange(baseUrl: string): Promise<{ error: ModelError; events: ModelEvent[] }> {
  const events: ModelEvent[] = [];
  try {
    for await (const event of chatCompletions.stream(request(baseUrl), new AbortController().signal)) events.push(event);
  } catch (error) {
    assert.ok(error instanceof ModelError, `expected a ModelError, got ${String(error)}`);
    return { error, events };
  }
  assert.fail('the stream must report a failure');
}

/** Serve one `error` frame and return the failure it raised. */
async function frameFailure(t: TestContext, frame: unknown): Promise<ModelError> {
  const { error } = await exchange(await serve(t, sse(frame)));
  return error;
}

/** Run one real attempt to its failure and build the record its caller writes. */
async function attemptFailure(baseUrl: string): Promise<AttemptRecord> {
  try {
    await runAttempt(chatCompletions, provider(baseUrl), FROZEN, 'sk-test', { signal: new AbortController().signal });
  } catch (error) {
    assert.ok(error instanceof ModelError, `expected a ModelError, got ${String(error)}`);
    return failedAttempt(error.code, undefined, error);
  }
  assert.fail('the stream was expected to fail');
}

test('details is a declared optional field, not a dynamic property', () => {
  assert.equal(new ModelError('model-error').details, undefined);
  const details = { upstream: { type: 'api_error' } };
  assert.equal(new ModelError('model-error', false, 0, details).details, details);
});

test('the gateway frame stays unretryable and keeps its token and message', async t => {
  const error = await frameFailure(t, { error: { message: SAMPLE_MESSAGE, type: 'api_error' } });
  assert.equal(error.code, 'model-error');
  assert.equal(error.retryable, false);
  assert.equal(error.message, 'model-error');
  assert.equal(error.details?.upstream?.type, 'api_error');
  assert.match(error.details?.upstream?.message ?? '', /spent on reasoning/);
  assert.equal(error.details?.upstream?.truncated, undefined);
});

test('prose never decides the classification', async t => {
  const cases: readonly (readonly [Record<string, unknown>, string, boolean])[] = [
    [{ type: 'api_error', message: 'do not retry' }, 'model-error', false],
    [{ type: 'api_error', message: 'try again shortly' }, 'model-error', false],
    [{ type: 'server_error', message: 'do not retry' }, 'transport', true],
    [{ type: 'weird_error', message: 'try again' }, 'model-error', false],
  ];
  for (const [errorObject, code, retryable] of cases) {
    const error = await frameFailure(t, { error: errorObject });
    assert.equal(error.code, code, JSON.stringify(errorObject));
    assert.equal(error.retryable, retryable, JSON.stringify(errorObject));
  }
});

test('a known bucket keeps its code and retryability', async t => {
  const cases: readonly (readonly [string, string, boolean])[] = [
    ['server_error', 'transport', true],
    ['rate_limit', 'rate-limit', true],
    ['rate_limit_exceeded', 'rate-limit', true],
    ['context_length_exceeded', 'context-overflow', false],
    ['context_overflow', 'context-overflow', false],
    ['authentication_error', 'model-auth', false],
  ];
  for (const [token, code, retryable] of cases) {
    const error = await frameFailure(t, { error: { type: token, message: 'nope' } });
    assert.equal(error.code, code, token);
    assert.equal(error.retryable, retryable, token);
    if (code === 'transport') {
      assert.equal(error.details?.transport?.source, 'sse-error-token', token);
      assert.equal(typeof error.details?.transport?.elapsedMs, 'number', token);
      assert.ok((error.details?.transport?.bytes ?? 0) > 0, token);
      assert.equal(error.details?.transport?.status, undefined, token);
      assert.deepEqual(error.details?.upstream, { type: token, message: 'nope' }, token);
    } else {
      assert.deepEqual(error.details, { upstream: { type: token, message: 'nope' } }, token);
    }
  }
});

test('a status carried in error.code follows the non-2xx table', async t => {
  const cases: readonly (readonly [number | string, string, boolean])[] = [
    [401, 'model-auth', false],
    ['429', 'rate-limit', true],
    [503, 'transport', true],
    ['529', 'transport', true],
  ];
  for (const [status, code, retryable] of cases) {
    const error = await frameFailure(t, { error: { code: status } });
    assert.equal(error.code, code, String(status));
    assert.equal(error.retryable, retryable, String(status));
    if (code === 'transport') {
      assert.equal(error.details?.transport?.source, 'sse-embedded-status', String(status));
      assert.equal(error.details?.transport?.status, Number(status), String(status));
      assert.equal(typeof error.details?.transport?.elapsedMs, 'number', String(status));
      assert.ok((error.details?.transport?.bytes ?? 0) > 0, String(status));
      assert.equal(error.details?.upstream, undefined, String(status));
    } else {
      assert.deepEqual(error.details, { status: Number(status) }, String(status));
    }
  }
  // A status the table does not place is unclassified, not a request error.
  for (const status of [400, 418, 200]) {
    const error = await frameFailure(t, { error: { code: status } });
    assert.equal(error.code, 'model-error', String(status));
    assert.equal(error.retryable, false, String(status));
    assert.equal(error.details, undefined, String(status));
  }
});

test('an unknown token stays model-error and keeps its token', async t => {
  const error = await frameFailure(t, { error: { type: 'weird_error', message: 'boom' } });
  assert.equal(error.code, 'model-error');
  assert.equal(error.retryable, false);
  assert.equal(error.details?.upstream?.type, 'weird_error');
  assert.equal(error.details?.upstream?.message, 'boom');
});

test('a token that is not a code shape is dropped from the diagnostic', async t => {
  for (const token of ['weird error', 'bad/token', 'x'.repeat(65), '', 'a\nb']) {
    const error = await frameFailure(t, { error: { type: token, message: 'boom' } });
    assert.equal(error.code, 'model-error', JSON.stringify(token));
    assert.equal(error.retryable, false, JSON.stringify(token));
    assert.equal(error.details?.upstream?.type, undefined, JSON.stringify(token));
    assert.equal(error.details?.upstream?.message, 'boom', JSON.stringify(token));
  }
});

test('an error value that is not an object has no diagnostic', async t => {
  for (const value of ['text', [], 42, true]) {
    const error = await frameFailure(t, { error: value });
    assert.equal(error.code, 'model-error', JSON.stringify(value));
    assert.equal(error.retryable, false, JSON.stringify(value));
    assert.equal(error.details, undefined, JSON.stringify(value));
  }
  const empty = await frameFailure(t, { error: {} });
  assert.equal(empty.code, 'model-error');
  assert.equal(empty.retryable, false);
  assert.equal(empty.details, undefined);
});

test('a message over 4096 bytes is cut on a character boundary', async t => {
  const cases: readonly (readonly [string, string])[] = [
    // 1 + 1025 emoji: the cut lands inside the 1024th surrogate pair (1 + 1023 * 4 = 4093 bytes <= 4096).
    ['a' + '😀'.repeat(1025), 'a' + '😀'.repeat(1023)],
    // 1400 CJK chars (4200 bytes): cut at 1365 chars (4095 bytes <= 4096).
    ['汉'.repeat(1400), '汉'.repeat(1365)],
  ];
  for (const [message, retained] of cases) {
    const error = await frameFailure(t, { error: { type: 'weird_error', message } });
    const upstream = error.details?.upstream;
    assert.equal(upstream?.truncated, true, message.slice(0, 4));
    assert.equal(upstream?.message, retained, message.slice(0, 4));
    // The retained text is valid UTF-8 within the byte bound, and the original was not.
    const text = upstream?.message ?? '';
    assert.equal(Buffer.from(text, 'utf8').toString('utf8'), text);
    assert.ok(Buffer.byteLength(text, 'utf8') <= 4096, `${Buffer.byteLength(text, 'utf8')} bytes`);
    assert.ok(Buffer.byteLength(message, 'utf8') > 4096);
  }
});

test('exactly 4096 bytes is not truncated', async t => {
  const message = '😀'.repeat(1024);
  assert.equal(Buffer.byteLength(message, 'utf8'), 4096);
  const error = await frameFailure(t, { error: { type: 'weird_error', message } });
  assert.equal(error.details?.upstream?.message, message);
  assert.equal(error.details?.upstream?.truncated, undefined);
});

test('an unpaired surrogate in the message keeps the retained text UTF-8', async t => {
  // A JSON escape can carry an unpaired surrogate, which has no UTF-8 form.
  const error = await frameFailure(t, { error: { type: 'weird_error', message: 'a\ud800b' } });
  assert.equal(error.code, 'model-error');
  assert.equal(error.retryable, false);
  const text = error.details?.upstream?.message ?? '';
  assert.equal(Buffer.from(text, 'utf8').toString('utf8'), text);
  assert.ok(text.startsWith('a') && text.endsWith('b'), text);
});

test('an error frame fails the whole frame and keeps earlier usage', async t => {
  const body = sse({ choices: [], usage: { prompt_tokens: 9, completion_tokens: 4 } })
    + sse({
      error: { type: 'api_error', message: 'budget spent' },
      choices: [{ index: 0, delta: { content: 'leaked' }, finish_reason: null }],
    });
  const baseUrl = await serve(t, body);
  const { error, events } = await exchange(baseUrl);
  assert.deepEqual(events.map(event => event.type), ['usage']);
  const reported = events[0];
  assert.ok(reported?.type === 'usage');
  assert.deepEqual(reported.usage, { input: 9, output: 4 });
  assert.equal(error.code, 'model-error');
  assert.equal(error.details?.upstream?.type, 'api_error');

  // The attempt keeps what the stream already reported, preserves bounded `upstream.{type, message}`,
  // and the frame's own delta never becomes a block.
  const record = await attemptFailure(baseUrl);
  assert.equal(record.status, 'failed');
  assert.deepEqual(record.error, { code: 'model-error', details: { upstream: { type: 'api_error', message: 'budget spent' } } });
  assert.deepEqual('usage' in record ? record.usage : undefined, { input: 9, output: 4 });
  const keys = Object.keys(record);
  assert.ok(!keys.includes('text'), keys.join(','));
  assert.ok(!keys.includes('blocks'), keys.join(','));
});

test('v1.4.0 Layer 1a: provider_protocol_error in SSE structured fields classifies as retryable transport (sse-error-token)', async t => {
  const cases: readonly (readonly [Record<string, unknown>, { readonly type?: string; readonly code?: string }])[] = [
    [
      { error: { type: 'provider_protocol_error', message: 'Provider returned an invalid or incomplete event stream.' } },
      { type: 'provider_protocol_error' },
    ],
    [
      { error: { error_type: 'provider_protocol_error', message: 'Incomplete event stream' } },
      { type: 'provider_protocol_error' },
    ],
    [
      { error: { code: 'provider_protocol_error', message: 'Stream protocol reset' } },
      { code: 'provider_protocol_error' },
    ],
    [
      { type: 'error', code: 'provider_protocol_error', message: 'Flat envelope code' },
      { type: 'provider_protocol_error' },
    ],
    [
      { type: 'error', error_type: 'provider_protocol_error', message: 'Flat envelope error_type' },
      { type: 'provider_protocol_error' },
    ],
  ];
  for (const [frame, expectedUpstream] of cases) {
    const error = await frameFailure(t, frame);
    assert.equal(error.code, 'transport', JSON.stringify(frame));
    assert.equal(error.retryable, true, JSON.stringify(frame));
    assert.equal(error.details?.transport?.source, 'sse-error-token', JSON.stringify(frame));
    assert.equal(typeof error.details?.transport?.elapsedMs, 'number', JSON.stringify(frame));
    assert.ok((error.details?.transport?.bytes ?? 0) > 0, JSON.stringify(frame));
    assert.equal(error.details?.transport?.status, undefined, JSON.stringify(frame));
    assert.equal(error.details?.upstream?.type, expectedUpstream.type, JSON.stringify(frame));
    assert.equal(error.details?.upstream?.code, expectedUpstream.code, JSON.stringify(frame));
    assert.equal(error.raw?.httpStatus, 200, JSON.stringify(frame));
    assert.equal(error.raw?.truncated, false, JSON.stringify(frame));
    assert.deepEqual(error.raw?.json, frame, JSON.stringify(frame));
  }
});

test('v1.4.0 Layer 1a: exclusions and priority conflicts never misclassify as provider_protocol_error', async t => {
  // 1. Prose-only mention in `message` or `detail` stays `model-error`
  for (const frame of [
    { error: { type: 'weird_error', message: 'provider_protocol_error in prose' } },
    { error: { detail: 'provider_protocol_error happened upstream' } },
    { type: 'error', message: 'provider_protocol_error' },
  ]) {
    const err = await frameFailure(t, frame);
    assert.equal(err.code, 'model-error', JSON.stringify(frame));
    assert.equal(err.retryable, false, JSON.stringify(frame));
  }

  // 2. Explicit `api_error` takes precedence over `code: 'provider_protocol_error'`
  const apiConflict = await frameFailure(t, {
    error: { type: 'api_error', code: 'provider_protocol_error', message: 'explicit api_error' },
  });
  assert.equal(apiConflict.code, 'model-error');
  assert.equal(apiConflict.retryable, false);

  // 3. Embedded status `401` takes precedence over `type: 'provider_protocol_error'`
  for (const codeVal of [401, '401'] as const) {
    const authConflict = await frameFailure(t, {
      error: { type: 'provider_protocol_error', code: codeVal, message: 'unauthorized' },
    });
    assert.equal(authConflict.code, 'model-auth', String(codeVal));
    assert.equal(authConflict.retryable, false, String(codeVal));
    assert.equal(authConflict.details?.status, 401, String(codeVal));
  }

  // 4. Malformed SSE JSON stays `invalid-stream` (`malformed-json`) and preserves raw frame body
  const malformedErr = (await exchange(await serve(t, 'data: <html>502</html>\n\n'))).error;
  assert.equal(malformedErr.code, 'invalid-stream');
  assert.equal(malformedErr.retryable, false);
  assert.deepEqual(malformedErr.details, { reason: 'malformed-json' });
  assert.equal(malformedErr.raw?.httpStatus, 200);
  assert.equal(malformedErr.raw?.contentType, 'text/event-stream');
  assert.equal(malformedErr.raw?.body, '<html>502</html>');
  assert.equal(malformedErr.raw?.truncated, false);
  assert.equal(malformedErr.raw?.json, undefined);

  // 5. Non-object SSE JSON frame stays `invalid-stream` (`non-object-frame`) with raw `json`
  const nonObjErr = (await exchange(await serve(t, 'data: [1,2,3]\n\n'))).error;
  assert.equal(nonObjErr.code, 'invalid-stream');
  assert.deepEqual(nonObjErr.details, { reason: 'non-object-frame' });
  assert.equal(nonObjErr.raw?.httpStatus, 200);
  assert.equal(nonObjErr.raw?.body, '[1,2,3]');
  assert.deepEqual(nonObjErr.raw?.json, [1, 2, 3]);

  // 6. Missing terminal event EOF stays `incomplete-stream`
  const eofBody = sse({ choices: [{ index: 0, delta: { content: 'partial' }, finish_reason: null }] });
  const eofErr = (await exchange(await serve(t, eofBody))).error;
  assert.equal(eofErr.code, 'incomplete-stream');
  assert.equal(eofErr.retryable, true);
  assert.equal(eofErr.raw?.httpStatus, 200);

  // 7. HTTP 200 non-SSE JSON returning `provider_protocol_error` stays `invalid-request` (NOT `transport`)
  const nonSsePayload = JSON.stringify({ error: { type: 'provider_protocol_error', message: 'non-sse' } });
  const nonSseErr = nonSseError(200, Buffer.from(nonSsePayload, 'utf8'), false, Date.now(), nonSsePayload.length);
  assert.equal(nonSseErr.code, 'invalid-request');
  assert.equal(nonSseErr.retryable, false);
  assert.equal(nonSseErr.raw?.httpStatus, 200);
  assert.equal(nonSseErr.raw?.body, nonSsePayload);
  assert.deepEqual(nonSseErr.raw?.json, { error: { type: 'provider_protocol_error', message: 'non-sse' } });
});

test('v1.4.0 Layer 1b: ModelError.raw preserves vendor metadata & bare string error frames without altering details', async t => {
  const openRouterFrame = {
    error: {
      type: 'gateway_reset',
      code: 502,
      message: 'upstream reset',
      metadata: { provider_name: 'Bedrock', raw: 'socket hang up' },
    },
  };
  const errMeta = await frameFailure(t, openRouterFrame);
  assert.equal(errMeta.code, 'transport');
  assert.equal(errMeta.details?.transport?.source, 'sse-embedded-status');
  assert.equal(errMeta.details?.transport?.status, 502);
  assert.deepEqual(errMeta.details?.upstream, { type: 'gateway_reset', message: 'upstream reset' });
  assert.equal(errMeta.raw?.httpStatus, 200);
  assert.equal(errMeta.raw?.contentType, 'text/event-stream');
  assert.equal(errMeta.raw?.truncated, false);
  assert.deepEqual(errMeta.raw?.json, openRouterFrame);

  // Bare string error keeps `details === undefined` while preserving full `raw`
  const bareFrame = { error: 'bare upstream string error' };
  const errBare = await frameFailure(t, bareFrame);
  assert.equal(errBare.code, 'model-error');
  assert.equal(errBare.retryable, false);
  assert.equal(errBare.details, undefined);
  assert.equal(errBare.raw?.httpStatus, 200);
  assert.equal(errBare.raw?.body, JSON.stringify(bareFrame));
  assert.deepEqual(errBare.raw?.json, bareFrame);
});
