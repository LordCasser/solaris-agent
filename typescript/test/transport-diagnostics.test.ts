/** In-process attribution of every `transport` merge.

    The default is one stderr line. Tests replace that writer through the
    module seam (not the package root). The line is a closed source plus
    numbers: no body, frame, message, stack, URL, header, credential, token,
    or `Error.name`. Cancels and deadlines share the abort signal and emit
    nothing. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { describe } from 'node:test';
import type { TestContext } from 'node:test';

import type { Provider } from '../src/definitions/provider.js';
import { ModelError } from '../src/errors/modelError.js';
import { chatCompletions } from '../src/llm/protocol.js';
import {
  emitTransportDiagnostic,
  installTransportDiagnostics,
  transportDiagnosticsBuilt,
  TRANSPORT_SOURCES,
  type TransportDiagnostic,
  type TransportSource,
} from '../src/llm/transportDiagnostics.js';
import type { ModelRequest } from '../src/llm/types.js';
import { makeServer, PRINCIPAL } from './fakes.js';

const LEAK = 'provider-key-fragment-not-real';
const BODY = 'LEAK-upstream-body';
const SECRET_NAME = ['Secret', 'Token', 'ABC', '123'].join('');
const STATUS_SOURCES = new Set<TransportSource>(['http-response-5xx', 'sse-embedded-status', 'non-sse-embedded-status']);

function provider(): Provider {
  return {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'http://127.0.0.1:9/v1',
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: [{ id: 'text', contextTokens: 8192, maxOutputTokens: 128 }],
  };
}

function request(content = 'hello'): ModelRequest {
  return {
    provider: provider(),
    payload: { model: 'text', messages: [{ role: 'user', content }], maxOutputTokens: 32 },
    secret: LEAK,
  };
}

function diagnosticLines(chunks: string[]): string[] {
  return chunks.join('').split('\n').map(line => line.trim()).filter(line => line.includes('"source"'));
}

/** Record stderr without hiding it from the runner. Diagnostic lines are the ones under test. */
function spyStderr(t: TestContext): string[] {
  const chunks: string[] = [];
  const original = process.stderr.write;
  process.stderr.write = ((chunk: string | Uint8Array, encoding?: BufferEncoding | ((error?: Error | null) => void), cb?: (error?: Error | null) => void) => {
    chunks.push(typeof chunk === 'string' ? chunk : Buffer.from(chunk).toString('utf8'));
    return original.call(process.stderr, chunk, encoding as BufferEncoding, cb);
  }) as typeof process.stderr.write;
  t.after(() => { process.stderr.write = original; });
  return chunks;
}

/** Replace stderr. The hook checks the replacement really wrote nothing. */
function capture(t: TestContext): TransportDiagnostic[] {
  const events: TransportDiagnostic[] = [];
  const stderr = spyStderr(t);
  installTransportDiagnostics(event => { events.push(event); });
  t.after(() => {
    installTransportDiagnostics(null);
    assert.deepEqual(diagnosticLines(stderr), [], 'a replaced sink must not also write stderr');
  });
  return events;
}

function stub(t: TestContext, impl: typeof fetch): void {
  const previous = globalThis.fetch;
  globalThis.fetch = impl;
  t.after(() => { globalThis.fetch = previous; });
}

async function pull(req: ModelRequest = request()): Promise<ModelError> {
  try {
    for await (const event of chatCompletions.stream(req, new AbortController().signal)) void event;
  } catch (error) {
    assert.ok(error instanceof ModelError, `expected a ModelError, got ${String(error)}`);
    return error;
  }
  assert.fail('the protocol must report a failure');
}

async function fail(t: TestContext, impl: typeof fetch, content?: string): Promise<ModelError> {
  stub(t, impl);
  return pull(content === undefined ? request() : request(content));
}

function assertClean(event: TransportDiagnostic, extra: readonly string[] = []): void {
  const keys = Object.keys(event);
  assert.deepEqual(keys, [
    'source', 'elapsedMs',
    ...('bytes' in event ? ['bytes'] : []),
    ...('status' in event ? ['status'] : []),
  ]);
  assert.ok((TRANSPORT_SOURCES as readonly string[]).includes(event.source), event.source);
  assert.equal(Number.isInteger(event.elapsedMs) && event.elapsedMs >= 0 && event.elapsedMs < 60_000, true);
  if ('status' in event) {
    assert.ok(STATUS_SOURCES.has(event.source), event.source);
    assert.equal(Number.isInteger(event.status) && event.status! >= 500 && event.status! <= 599, true);
  }
  if ('bytes' in event) assert.equal(Number.isInteger(event.bytes) && event.bytes! >= 0, true);
  const encoded = JSON.stringify(event);
  assert.equal(encoded.includes('\n'), false, encoded);
  const forbidden = [
    LEAK, BODY, SECRET_NAME, 'authorization', 'x-api-key', '127.0.0.1', 'chat/completions',
    'http://', 'https://', 'Bearer', 'server_error', 'overloaded_error', 'Error',
    ...extra,
  ];
  for (const item of forbidden) assert.equal(encoded.includes(item), false, `${item} in ${encoded}`);
}

/** One successful chunk, then a read error. The protocol counts only the chunk it received. */
function erroredAfter(chunk: Uint8Array, name: string, message: string): ReadableStream<Uint8Array> {
  let sent = false;
  return new ReadableStream<Uint8Array>({
    pull(controller) {
      if (!sent) {
        sent = true;
        controller.enqueue(chunk);
        return;
      }
      const error = new Error(message);
      error.name = name;
      error.stack = `${name}: ${message}\n    at read (/tmp/ori5-secret/id_rsa:1:1)`;
      controller.error(error);
    },
  });
}

function erroredImmediately(name: string, message: string): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>({
    pull(controller) {
      const error = new Error(message);
      error.name = name;
      error.stack = `${name}: ${message}\n    at read (/tmp/ori5-secret/id_rsa:1:1)`;
      controller.error(error);
    },
  });
}

function jsonResponse(status: number, body: string, contentType: string): Response {
  return new Response(body, {
    status,
    headers: { 'content-type': contentType, 'x-api-key': LEAK, authorization: `Bearer ${LEAK}` },
  });
}

describe('transport attribution', { concurrency: false }, () => {
  test('the default writer emits one stderr line and a replacement silences it', async (t) => {
    installTransportDiagnostics(null);
    t.after(() => installTransportDiagnostics(null));
    const stderr = spyStderr(t);
    const connect = async () => { throw new Error(`connect ${LEAK} http://127.0.0.1:9/v1?api_key=${LEAK}`); };
    const first = await fail(t, connect);
    assert.equal(first.code, 'transport');
    assert.equal(first.retryable, true);
    const lines = diagnosticLines(stderr);
    assert.equal(lines.length, 1);
    const parsed = JSON.parse(lines[0]) as TransportDiagnostic;
    assert.equal(parsed.source, 'send-exception');
    assert.equal('bytes' in parsed, false);
    assert.equal('status' in parsed, false);
    assertClean(parsed);
    assert.equal(lines[0], JSON.stringify(parsed));

    const seen: TransportDiagnostic[] = [];
    installTransportDiagnostics(event => { seen.push(event); });
    await fail(t, connect);
    assert.equal(seen.length, 1);
    assert.equal(seen[0].source, 'send-exception');
    assert.equal(diagnosticLines(stderr).length, 1);

    installTransportDiagnostics(null);
    await fail(t, connect);
    assert.equal(diagnosticLines(stderr).length, 2);
    assert.equal(JSON.parse(diagnosticLines(stderr)[1]).source, 'send-exception');
  });

  test('a send exception is send-exception and keeps no secret', async (t) => {
    const events = capture(t);
    const error = await fail(t, async () => { throw new Error(`connect ${LEAK} http://127.0.0.1:9/v1?api_key=${LEAK}`); });
    assert.equal(error.code, 'transport');
    assert.equal(error.retryable, true);
    assert.equal(error.details, undefined);
    assert.equal(events.length, 1);
    assert.equal(events[0].source, 'send-exception');
    assert.equal('bytes' in events[0], false);
    assert.equal('status' in events[0], false);
    assertClean(events[0]);
  });

  test('a real HTTP 503 is http-response-5xx and ignores the body', async (t) => {
    const events = capture(t);
    const body = JSON.stringify({ error: { code: 'server_error', message: `${BODY} ${LEAK}` } });
    const error = await fail(t, async () => jsonResponse(503, body, 'application/json'));
    assert.equal(error.code, 'transport');
    assert.equal(error.retryable, true);
    assert.equal(error.details, undefined);
    assert.equal(events.length, 1);
    assert.equal(events[0].source, 'http-response-5xx');
    assert.equal(events[0].status, 503);
    assert.equal('bytes' in events[0], false);
    assertClean(events[0]);
  });

  test('a stream frame in the transport bucket is sse-error-token', async (t) => {
    const events = capture(t);
    const frame = `data: ${JSON.stringify({ error: { type: 'overloaded_error', message: `${BODY} ${LEAK}` } })}\n\n`;
    const error = await fail(t, async () => jsonResponse(200, frame, 'text/event-stream'));
    assert.equal(error.code, 'transport');
    assert.equal(error.retryable, true);
    assert.equal(error.details, undefined);
    assert.equal(events.length, 1);
    assert.equal(events[0].source, 'sse-error-token');
    assert.equal('status' in events[0], false);
    assert.equal(events[0].bytes, Buffer.byteLength(frame));
    assertClean(events[0]);
  });

  test('a read exception does not carry Error.name', async (t) => {
    const events = capture(t);
    const chunk = new TextEncoder().encode('data: {"choices":[{"index":0,"delta":{"content":"x"}}]}\n\n');
    const message = `${BODY} ${LEAK} http://127.0.0.1/v1?q=${LEAK} /tmp/ori5-secret/id_rsa`;
    const impl: typeof fetch = async () => new Response(
      erroredAfter(chunk, SECRET_NAME, message),
      { status: 200, headers: { 'content-type': 'text/event-stream', authorization: `Bearer ${LEAK}` } },
    );
    const error = await fail(t, impl);
    assert.equal(error.code, 'transport');
    assert.equal(error.retryable, true);
    assert.equal(error.message, 'transport');
    assert.equal(events.length, 1);
    assert.equal(events[0].source, 'stream-read-exception');
    assert.equal('status' in events[0], false);
    assert.equal(events[0].bytes, chunk.byteLength);
    assertClean(events[0], [SECRET_NAME, '/tmp/ori5-secret/id_rsa', 'at read']);
  });

  test('an HTTP 200 non-SSE server_error is non-sse-error-token', async (t) => {
    const events = capture(t);
    const body = JSON.stringify({ error: { type: 'server_error', message: `${BODY} ${LEAK}` } });
    const error = await fail(t, async () => jsonResponse(200, body, 'application/json'));
    assert.equal(error.code, 'transport');
    assert.equal(error.retryable, true);
    assert.equal(error.details, undefined);
    assert.equal(events.length, 1);
    assert.equal(events[0].source, 'non-sse-error-token');
    assert.equal('status' in events[0], false);
    assert.equal(events[0].bytes, Buffer.byteLength(body));
    assertClean(events[0]);
  });

  test('an embedded SSE status is sse-embedded-status, not an HTTP status', async (t) => {
    const events = capture(t);
    const frame = `data: ${JSON.stringify({ error: { code: 503, message: `${BODY} ${LEAK}` } })}\n\n`;
    const error = await fail(t, async () => jsonResponse(200, frame, 'text/event-stream'));
    assert.equal(error.code, 'transport');
    assert.equal(error.details, undefined);
    assert.equal(events.length, 1);
    assert.equal(events[0].source, 'sse-embedded-status');
    assert.equal(events[0].status, 503);
    assert.equal(events[0].bytes, Buffer.byteLength(frame));
    assertClean(events[0]);
  });

  test('an embedded non-SSE status is non-sse-embedded-status, not an HTTP status', async (t) => {
    const events = capture(t);
    const body = JSON.stringify({ error: { code: 503, message: `${BODY} ${LEAK}` } });
    const error = await fail(t, async () => jsonResponse(200, body, 'application/json'));
    assert.equal(error.code, 'transport');
    assert.equal(error.details, undefined);
    assert.equal(events.length, 1);
    assert.equal(events[0].source, 'non-sse-embedded-status');
    assert.equal(events[0].status, 503);
    assert.equal(events[0].bytes, Buffer.byteLength(body));
    assertClean(events[0]);
  });

  test('an aborted send is not attributed', async (t) => {
    const events = capture(t);
    const before = transportDiagnosticsBuilt();
    const controller = new AbortController();
    controller.abort();
    stub(t, async (_input, init) => {
      if (init?.signal?.aborted) throw init.signal.reason ?? new Error('aborted');
      throw new Error(`connect ${LEAK}`);
    });
    await assert.rejects(
      async () => {
        for await (const event of chatCompletions.stream(request(), controller.signal)) void event;
      },
      (error: unknown) => !(error instanceof ModelError),
    );
    assert.equal(events.length, 0);
    assert.equal(transportDiagnosticsBuilt(), before);
  });

  test('a deadline abort is not a transport diagnostic', async (t) => {
    const events = capture(t);
    const before = transportDiagnosticsBuilt();
    let calls = 0;
    stub(t, async (_input, init) => {
      calls += 1;
      await new Promise<void>((_resolve, reject) => {
        const signal = init?.signal;
        if (signal == null) { reject(new Error('missing signal')); return; }
        if (signal.aborted) { reject(signal.reason ?? new Error('aborted')); return; }
        signal.addEventListener('abort', () => reject(signal.reason ?? new Error('aborted')), { once: true });
      });
      return new Response('');
    });
    const dataDir = mkdtempSync(join(tmpdir(), 'solaris-transport-deadline-'));
    const server = makeServer(dataDir, chatCompletions, { limits: { timeoutMs: 30 } });
    t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
    const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
    const result = await (await session.submit('r1', 'PROMPT-DO-NOT-LEAK-7f3a')).wait();
    assert.deepEqual(result, { status: 'failed', code: 'deadline' });
    // The deadline may win before the send starts (loaded host) or mid-flight;
    // both are deadline aborts, never a transport attribution.
    assert.ok(calls <= 1, `at most one send: ${calls}`);
    assert.equal(events.length, 0);
    assert.equal(transportDiagnosticsBuilt(), before);
    const dumped = JSON.stringify([...session.journal.records]);
    assert.equal(dumped.includes('send-exception'), false);
    assert.equal(dumped.includes(LEAK), false);
  });

  test('a context-overflow status and a non-transport frame emit nothing', async (t) => {
    const events = capture(t);
    const before = transportDiagnosticsBuilt();
    const overflow = JSON.stringify({ error: { code: 'context_length_exceeded', message: `${BODY} ${LEAK}` } });
    const rate = `data: ${JSON.stringify({ error: { type: 'rate_limit', message: BODY } })}\n\n`;
    const missed = `data: ${JSON.stringify({ error: { type: 'weird_error', message: `${BODY} ${LEAK}` } })}\n\n`;
    const api = JSON.stringify({ error: { type: 'api_error', message: `${BODY} ${LEAK}` } });
    const cases: Array<[typeof fetch, string, boolean]> = [
      [async () => jsonResponse(500, overflow, 'application/json'), 'context-overflow', false],
      [async () => jsonResponse(200, rate, 'text/event-stream'), 'rate-limit', true],
      [async () => jsonResponse(200, missed, 'text/event-stream'), 'model-error', false],
      [async () => jsonResponse(200, api, 'application/json'), 'model-error', false],
    ];
    for (const [impl, code, retryable] of cases) {
      const error = await fail(t, impl);
      assert.equal(error.code, code);
      assert.equal(error.retryable, retryable);
    }
    const missedError = await fail(t, async () => jsonResponse(200, missed, 'text/event-stream'));
    assert.equal(missedError.details?.upstream?.type, 'weird_error');
    assert.equal(events.length, 0);
    assert.equal(transportDiagnosticsBuilt(), before);
  });

  test('a throwing sink does not replace the model failure', async (t) => {
    installTransportDiagnostics(() => { throw new Error(`sink ${LEAK} http://127.0.0.1 ${SECRET_NAME}`); });
    t.after(() => installTransportDiagnostics(null));
    const error = await fail(t, async () => { throw new Error(`connect ${LEAK} http://127.0.0.1`); });
    assert.equal(error.code, 'transport');
    assert.equal(error.retryable, true);
    assert.equal(error.message, 'transport');
    assert.equal(error.details, undefined);
  });

  test('a stderr write failure does not replace the model failure', async (t) => {
    installTransportDiagnostics(null);
    t.after(() => installTransportDiagnostics(null));
    const original = process.stderr.write;
    process.stderr.write = (() => { throw new Error(`stderr ${LEAK} ${SECRET_NAME}`); }) as typeof process.stderr.write;
    t.after(() => { process.stderr.write = original; });
    const error = await fail(t, async () => { throw new Error(`connect ${LEAK}`); });
    assert.equal(error.code, 'transport');
    assert.equal(error.retryable, true);
    assert.equal(error.message, 'transport');
  });

  test('the package root does not export the seam, and a dirty source is dropped', async (t) => {
    const events = capture(t);
    const entry = await import('../src/index.js');
    assert.equal('installTransportDiagnostics' in entry, false);
    assert.equal('TransportDiagnostic' in entry, false);
    const before = transportDiagnosticsBuilt();
    emitTransportDiagnostic(`read-exception:${SECRET_NAME}` as TransportSource, Date.now());
    emitTransportDiagnostic('not-a-source' as TransportSource, Date.now(), { status: 503, bytes: 3 });
    emitTransportDiagnostic('send-exception', Date.now(), { status: 503, bytes: -4 });
    assert.equal(events.length, 1);
    assert.equal(events[0].source, 'send-exception');
    assert.equal('status' in events[0], false);
    assert.equal('bytes' in events[0], false);
    assert.equal(transportDiagnosticsBuilt(), before + 1);
    assertClean(events[0]);
  });

  test('a leaked read and a code-only journal stay the same failure shape', async (t) => {
    const events = capture(t);
    const prompt = 'PROMPT-DO-NOT-LEAK-7f3a';
    const marker = 'LONGMESSAGE-MARKER-9c2e';
    const path = '/tmp/ori5-secret/id_rsa';
    const cred = ['sk-live', 'SHOULD-NOT-APPEAR'].join('-');
    const message = `${marker} ${'M'.repeat(4000)} ${cred} ${path} ${prompt} ${LEAK} ${BODY}`;
    let calls = 0;
    stub(t, async () => {
      calls += 1;
      return new Response(erroredImmediately(SECRET_NAME, message), {
        status: 200,
        headers: { 'content-type': 'text/event-stream', authorization: `Bearer ${cred}` },
      });
    });
    const dataDir = mkdtempSync(join(tmpdir(), 'solaris-transport-diag-'));
    const server = makeServer(dataDir, chatCompletions);
    t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
    const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
    const result = await (await session.submit('r1', prompt)).wait();

    assert.deepEqual(result, { status: 'failed', code: 'transport', retryable: true });
    assert.equal(calls, 1);
    assert.equal(events.length, 1);
    assert.equal(events[0].source, 'stream-read-exception');
    assert.equal(events[0].bytes, 0);
    assert.equal('status' in events[0], false);
    assertClean(events[0], [prompt, marker, path, cred, 'Answer briefly.', 'M'.repeat(32), 'at read']);

    const records = [...session.journal.records];
    const attempts = records.filter(([id, value]) => id.startsWith('attempt:') && typeof value === 'object' && value !== null && (value as { status?: string }).status === 'failed');
    assert.equal(attempts.length, 1);
    const attempt = attempts[0][1] as { error: { code: string; details?: unknown }; usage?: unknown };
    assert.deepEqual(attempt.error, { code: 'transport' });
    assert.equal('details' in attempt.error, false);
    assert.equal(attempt.usage, undefined);
    assert.deepEqual(session.findInput('r1')?.error, { code: 'transport', message: 'transport' });
    const dumped = JSON.stringify(records);
    for (const forbidden of [SECRET_NAME, marker, path, cred, LEAK, BODY, 'stream-read-exception', 'at read']) {
      assert.equal(dumped.includes(forbidden), false, forbidden);
    }
    assert.equal(dumped.includes(prompt), true);
  });

  test('concurrent requests are phase-visible only; 仅阶段可见，无身份关联', async (t) => {
    const events = capture(t);
    stub(t, async (_input, init) => {
      const body = JSON.parse(String(init?.body)) as { messages?: { content?: string }[] };
      const content = body.messages?.at(-1)?.content;
      if (content === 'left-request') throw new Error(`connect ${LEAK} http://127.0.0.1/left?api_key=${LEAK}`);
      return jsonResponse(503, JSON.stringify({ error: { message: `${BODY} ${LEAK}`, code: 'server_error' } }), 'application/json');
    });
    const errors = await Promise.all([pull(request('left-request')), pull(request('right-request'))]);
    assert.deepEqual(errors.map(error => error.code), ['transport', 'transport']);
    assert.deepEqual(errors.map(error => error.retryable), [true, true]);
    assert.equal(events.length, 2);
    assert.deepEqual(events.map(event => event.source).sort(), ['http-response-5xx', 'send-exception']);
    const http = events.find(event => event.source === 'http-response-5xx');
    assert.equal(http?.status, 503);
    for (const event of events) assertClean(event, ['left-request', 'right-request']);
  });
});
