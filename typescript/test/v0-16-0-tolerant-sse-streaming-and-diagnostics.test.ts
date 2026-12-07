/** v0.16.0 comprehensive contract & adversarial tests:
 *  - Pure HTML SSE §9.2.6 incremental parser (`SseParser`: split-chunk byte-0 BOM, strict UTF-8, `\r\n`/`\n`/`\r`,
 *    UTF-8 byte frame limit incl. EOL, standalone vs open-frame comments, EOF trailing flush vs truncatedTail)
 *  - Tolerant five-dimension usage normalization (`optionalSafeCount`, `normalizeChatUsage` w/ `x_groq` & cache aliases,
 *    `normalizeResponsesUsage` w/ `cacheWrite`, `AnthropicUsageAccumulator` w/ `thinking_tokens` & overflow guard)
 *  - Shared wire layer (`extractErrorObject`, `TOKEN_CLASSES` w/ `model_context_window_exceeded`, zero Gemini/gRPC non-goals,
 *    HTTP 529 `Retry-After`, HTTP 407 fast-return, multi-chunk non-2xx body read, 2xx non-SSE strictness & Cloudflare envelope)
 *  - Pure decoders + live HTTP/SSE integration for Chat Completions, OpenAI Responses, and Anthropic Messages
 *  - Closed 16-enum `INVALID_STREAM_REASONS`, `publicDiagnostics` disjoint allowlist, L2 `attempt` reasons,
 *    end-to-end `Session.turns()` & `WatchStream` persistence, and decoupled L2 import hygiene. */
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import http from 'node:http';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { fileURLToPath } from 'node:url';

import {
  createAgentServer,
  createDefaultProtocol,
  defineProfile,
  INVALID_STREAM_REASONS,
  ModelError,
  type InvalidStreamReason,
  type ModelEvent,
  type ModelRequest,
  type Provider,
  type ProviderProtocol,
  type WatchEvent,
} from '../src/index.js';
import { AnthropicStreamDecoder, anthropicMessages } from '../src/llm/anthropicMessages.js';
import { AttemptObservation, failedAttempt, runAttempt } from '../src/llm/attempt.js';
import { ResponsesStreamDecoder, openaiResponses } from '../src/llm/openaiResponses.js';
import { ChatStreamDecoder, chatCompletions } from '../src/llm/protocol.js';
import { FRAME_LIMIT, SseError, SseParser, type SseEvent } from '../src/llm/sse.js';
import {
  invalidStreamError,
  publicDiagnostics,
} from '../src/llm/transportDiagnostics.js';
import {
  AnthropicUsageAccumulator,
  emptyUsageTally,
  foldUsage,
  normalizeChatUsage,
  normalizeResponsesUsage,
  optionalSafeCount,
} from '../src/llm/usage.js';
import {
  DecoderIncompleteStreamError,
  DecoderResponseFailedError,
  DecoderStreamError,
  extractErrorObject,
  httpResponseError,
  mergeToolIdentity,
  nonSseError,
  responseError,
  streamError,
} from '../src/llm/wire.js';
import type { FrozenRequest } from '../src/runtime/context/request.js';
import { tempDataDir } from './fakes.js';

const DUMMY_FROZEN: FrozenRequest = {
  requestRef: 'req-v016-1',
  model: 'prov/fast',
  wireModel: 'fast',
  providerId: 'prov',
  maxOutputTokens: 256,
  purpose: 'turn',
  owner: { conversationId: 'main', branchId: 'b1', submissionId: 'sub-1' },
  messages: [{ role: 'user', content: 'hello' }],
  budget: {
    contextTokens: 8192,
    estimatedInputTokens: 20,
    reservedOutputTokens: 256,
    headroomTokens: 1024,
    availableInputBudget: 6912,
    remainingInputTokens: 6892,
    ratio: 20 / 6912,
  },
  createdAt: '2026-06-01T00:00:00.000Z',
};

async function serveHttp(
  t: TestContext,
  handler: (req: http.IncomingMessage, res: http.ServerResponse) => void,
): Promise<string> {
  const server = http.createServer(handler);
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => {
    server.closeAllConnections();
    return new Promise<void>(resolve => server.close(() => resolve()));
  });
  const addr = server.address();
  assert.ok(addr !== null && typeof addr === 'object');
  return `http://127.0.0.1:${addr.port}/v1`;
}

function makeProvider(
  baseUrl: string,
  type: 'chat-completions' | 'openai-responses' | 'anthropic-messages' = 'chat-completions',
  streamByteLimit?: number,
): Provider {
  return {
    id: 'prov',
    type,
    baseUrl,
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: [{
      id: 'fast',
      contextTokens: 32768,
      maxOutputTokens: 1024,
      ...(streamByteLimit === undefined ? {} : { streamByteLimit }),
    }],
  };
}

function makeReq(
  baseUrl: string,
  type: 'chat-completions' | 'openai-responses' | 'anthropic-messages' = 'chat-completions',
  extra?: Partial<ModelRequest['payload']> & { streamByteLimit?: number },
): ModelRequest {
  const { streamByteLimit, ...payloadExtra } = extra ?? {};
  return {
    provider: makeProvider(baseUrl, type, streamByteLimit),
    payload: {
      model: 'fast',
      messages: [{ role: 'user', content: 'hi' }],
      maxOutputTokens: 1024,
      ...payloadExtra,
    },
    secret: 'sk-v016-test',
  };
}

async function collectStream(
  proto: ProviderProtocol,
  req: ModelRequest,
): Promise<ModelEvent[]> {
  const out: ModelEvent[] = [];
  for await (const ev of proto.stream(req, new AbortController().signal)) {
    out.push(ev);
  }
  return out;
}

async function expectModelError(
  proto: ProviderProtocol,
  req: ModelRequest,
): Promise<{ readonly error: ModelError; readonly events: ModelEvent[] }> {
  const events: ModelEvent[] = [];
  try {
    for await (const ev of proto.stream(req, new AbortController().signal)) {
      events.push(ev);
    }
  } catch (err) {
    assert.ok(err instanceof ModelError, `expected ModelError, got ${String(err)}`);
    return { error: err, events };
  }
  assert.fail(`expected ModelError, but stream completed with ${JSON.stringify(events)}`);
}

function feedDecoder(
  decoder: { push(sse: SseEvent): Generator<ModelEvent, void, void>; finish(): Extract<ModelEvent, { type: 'result' }> },
  frames: readonly SseEvent[],
): { readonly events: ModelEvent[]; readonly result: Extract<ModelEvent, { type: 'result' }> } {
  const events: ModelEvent[] = [];
  for (const frame of frames) {
    for (const ev of decoder.push(frame)) events.push(ev);
  }
  const result = decoder.finish();
  return { events, result };
}

// ==================== 1. Pure SseParser (HTML SSE 9.2.6) ====================

test('v0.16.0 S1: SseParser split-chunk byte-0 BOM, mid-stream U+FEFF preservation, strict UTF-8, and all EOL combinations', () => {
  const bom = Buffer.from([0xef, 0xbb, 0xbf]);
  const payload = Buffer.concat([
    bom,
    Buffer.from('data: \uFEFFkeep-mid-bom\r\r'),
    Buffer.from('event: custom\r\ndata: line1\rdata:  two-spaces\ndata:\ttab\ndata\r\n\n'),
    Buffer.from('id: 99\nretry: 1000\nignored: x\ndata: final\n'),
  ]);

  // Single chunk parse
  const pSingle = new SseParser(1024 * 1024);
  const evSingle = [...pSingle.push(payload)];
  const finSingle = pSingle.finish();
  assert.equal(finSingle.truncatedTail, false);
  if (finSingle.trailingEvent !== undefined) evSingle.push(finSingle.trailingEvent);

  assert.deepEqual(evSingle, [
    { data: '\uFEFFkeep-mid-bom' },
    { event: 'custom', data: 'line1\n two-spaces\n\ttab\n' },
    { data: 'final' },
  ]);

  // 1-byte split parse MUST yield bit-for-bit identical events!
  const pByte = new SseParser(1024 * 1024);
  const evByte: SseEvent[] = [];
  for (let i = 0; i < payload.length; i += 1) {
    evByte.push(...pByte.push(payload.subarray(i, i + 1)));
  }
  const finByte = pByte.finish();
  assert.equal(finByte.truncatedTail, false);
  if (finByte.trailingEvent !== undefined) evByte.push(finByte.trailingEvent);
  assert.deepEqual(evByte, evSingle);

  // Non-BOM 0xEF prefix valid UTF-8 characters (U+FE0F = EF B8 8F, U+FEC0 = EF BB 80) MUST NOT be stripped!
  for (const [bytes, expectedChar] of [
    [Buffer.from([0xef, 0xb8, 0x8f]), '\uFE0F'],
    [Buffer.from([0xef, 0xbb, 0x80]), '\uFEC0'],
  ] as const) {
    const raw = Buffer.concat([bytes, Buffer.from('\ndata: ok\n\n')]);
    const p = new SseParser(1024);
    const out: SseEvent[] = [];
    for (let i = 0; i < raw.length; i += 1) {
      out.push(...p.push(raw.subarray(i, i + 1)));
    }
    assert.deepEqual(out, [{ data: 'ok' }], `non-BOM prefix ${expectedChar}`);
  }

  // Multi-byte emoji split across 4 single-byte chunks
  const emojiBytes = Buffer.from('data: 😀\n\n', 'utf8');
  const pEmoji = new SseParser(1024);
  const evEmoji: SseEvent[] = [];
  for (let i = 0; i < emojiBytes.length; i += 1) {
    evEmoji.push(...pEmoji.push(emojiBytes.subarray(i, i + 1)));
  }
  assert.deepEqual(evEmoji, [{ data: '😀' }]);

  // Invalid UTF-8 & truncated BOM / truncated multi-byte at EOF -> SseError('invalid-utf8')
  for (const bad of [
    Buffer.from([0xff]),
    Buffer.from([0xef]),
    Buffer.from([0xef, 0xbb]),
    Buffer.from([0xf0, 0x9f]),
    Buffer.concat([Buffer.from('data: '), Buffer.from([0xc3, 0x28])]),
  ]) {
    assert.throws(
      () => {
        const p = new SseParser(1024);
        p.push(bad);
        p.finish();
      },
      (err: unknown) => err instanceof SseError && err.kind === 'invalid-utf8',
    );
  }
});

test('v0.16.0 S1: SseParser UTF-8 byte frameLimit (incl. EOL), standalone vs open-frame comments, streamLimit, and EOF truncation', () => {
  // Multi-byte UTF-8 frame exceeding frameLimit in UTF-8 bytes even when UTF-16 length < limit!
  const pUtf8 = new SseParser(100_000, 30);
  assert.throws(
    () => pUtf8.push(Buffer.from('data: ' + '汉'.repeat(10) + '\n\n', 'utf8')), // 6 + 30 = 36 > 30
    (err: unknown) => err instanceof SseError && err.kind === 'frame-too-large',
  );

  // Open-frame EOL accounting prevents many tiny `data:\n` lines from bypassing frameLimit
  const pManyData = new SseParser(100_000, 50);
  assert.throws(
    () => pManyData.push(Buffer.from('data:\n'.repeat(20), 'utf8')), // 120 bytes > 50
    (err: unknown) => err instanceof SseError && err.kind === 'frame-too-large',
  );

  // Standalone keepalive comments reset frameBytes = 0 when !hasData && eventType === undefined
  const pKeepalive = new SseParser(100_000, 64);
  const keepaliveEvents = pKeepalive.push(Buffer.from(': keepalive\n'.repeat(50) + 'data: ok\n\n', 'utf8'));
  assert.deepEqual(keepaliveEvents, [{ data: 'ok' }]);

  // Single comment line exceeding frameLimit STILL triggers frame-too-large
  const pHugeComment = new SseParser(100_000, 32);
  assert.throws(
    () => pHugeComment.push(Buffer.from(': ' + 'x'.repeat(40) + '\n', 'utf8')),
    (err: unknown) => err instanceof SseError && err.kind === 'frame-too-large',
  );

  // Comments INSIDE an open frame do NOT reset frameBytes
  const pCommentInFrame = new SseParser(100_000, 50);
  assert.throws(
    () => pCommentInFrame.push(Buffer.from('data: a\n' + ': keepalive\n'.repeat(10) + '\n', 'utf8')),
    (err: unknown) => err instanceof SseError && err.kind === 'frame-too-large',
  );

  // Stream total byte limit -> stream-too-large
  const pStream = new SseParser(16, FRAME_LIMIT);
  assert.throws(
    () => pStream.push(Buffer.from('data: 0123456789abcdef\n\n', 'utf8')),
    (err: unknown) => err instanceof SseError && err.kind === 'stream-too-large',
  );

  // EOF: mid-line data -> truncatedTail: true; trailing unterminated comment w/ no data -> truncatedTail: false
  const pMid = new SseParser(1024);
  pMid.push(Buffer.from('data: {"partial":1', 'utf8'));
  assert.deepEqual(pMid.finish(), { truncatedTail: true });

  const pCommentTail = new SseParser(1024);
  assert.deepEqual(pCommentTail.push(Buffer.from('data: ok\n\n: trailing', 'utf8')), [{ data: 'ok' }]);
  assert.deepEqual(pCommentTail.finish(), { truncatedTail: false });

  const pOpenThenCommentTail = new SseParser(1024);
  assert.deepEqual(pOpenThenCommentTail.push(Buffer.from('data: ok\n: trailing', 'utf8')), []);
  assert.deepEqual(pOpenThenCommentTail.finish(), { truncatedTail: true });
});

// ==================== 2. Tolerant Usage Normalization ====================

test('v0.16.0 S2: optionalSafeCount, normalizeChatUsage, normalizeResponsesUsage, AnthropicUsageAccumulator & foldUsage', () => {
  assert.equal(optionalSafeCount(undefined), undefined);
  assert.equal(optionalSafeCount(null), undefined);
  assert.equal(optionalSafeCount(0), 0);
  assert.equal(Object.is(optionalSafeCount(-0), 0), true);
  assert.equal(optionalSafeCount(12.0), 12);
  assert.equal(optionalSafeCount(Number.MAX_SAFE_INTEGER), Number.MAX_SAFE_INTEGER);
  for (const bad of [true, false, '12', -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, Number.MAX_SAFE_INTEGER + 1, {}]) {
    assert.throws(
      () => optionalSafeCount(bad),
      (err: unknown) => err instanceof ModelError && err.code === 'invalid-usage' && err.retryable === false,
      `expected invalid-usage for ${String(bad)}`,
    );
  }

  // normalizeChatUsage: x_groq fallback, DeepSeek/Anthropic cache aliases, nullable subfields, non-object *_details ignored
  assert.deepEqual(
    normalizeChatUsage({
      usage: null,
      x_groq: {
        usage: {
          prompt_tokens: 100.0,
          completion_tokens: 25,
          prompt_tokens_details: 'not-an-object',
          prompt_cache_hit_tokens: 60,
          cache_creation_input_tokens: 15,
          completion_tokens_details: { reasoning_tokens: 7 },
          extra_unknown: 'ignored',
        },
      },
    }),
    { input: 100, output: 25, cacheRead: 60, cacheWrite: 15, reasoning: 7 },
  );
  assert.deepEqual(
    normalizeChatUsage({
      usage: {
        prompt_tokens: null,
        completion_tokens: 10,
        prompt_tokens_details: { cached_tokens: null, cache_creation_tokens: 5 },
        cache_read_input_tokens: 30,
      },
    }),
    { output: 10, cacheRead: 30, cacheWrite: 5 },
  );
  assert.deepEqual(normalizeChatUsage({ usage: {} }), {});
  assert.throws(
    () => normalizeChatUsage({ usage: 'bad' }),
    (err: unknown) => err instanceof ModelError && err.code === 'invalid-usage',
  );

  // normalizeResponsesUsage: preserves cacheWrite (both aliases) & nullable subfields
  assert.deepEqual(
    normalizeResponsesUsage({
      input_tokens: 200,
      output_tokens: 40,
      input_tokens_details: { cached_tokens: 120, cache_creation_tokens: 30 },
      output_tokens_details: { reasoning_tokens: 12 },
    }),
    { input: 200, output: 40, cacheRead: 120, cacheWrite: 30, reasoning: 12 },
  );
  assert.deepEqual(
    normalizeResponsesUsage({
      input_tokens: 200,
      output_tokens: null,
      input_tokens_details: null,
      output_tokens_details: 'ignored',
    }),
    { input: 200 },
  );
  assert.deepEqual(normalizeResponsesUsage(null), {});
  assert.throws(
    () => normalizeResponsesUsage('bad'),
    (err: unknown) => err instanceof ModelError && err.code === 'invalid-usage',
  );

  // AnthropicUsageAccumulator: presence-monotonic (not max), thinking_tokens, overflow rejection
  const acc = new AnthropicUsageAccumulator();
  assert.deepEqual(
    acc.update({ input_tokens: 100, cache_read_input_tokens: 900, cache_creation_input_tokens: 50, output_tokens: 5 }),
    { input: 1050, output: 5, cacheRead: 900, cacheWrite: 50 },
  );
  // Newer null preserves prior cacheRead/cacheWrite; newer smaller rawInput overwrites (not max)
  assert.deepEqual(
    acc.update({ input_tokens: 80, cache_read_input_tokens: null, output_tokens: 40, output_tokens_details: { thinking_tokens: 14 } }),
    { input: 1030, output: 40, cacheRead: 900, cacheWrite: 50, reasoning: 14 },
  );
  // All-null update returns empty (no redundant usage event) while current() preserves state
  assert.deepEqual(acc.update({ output_tokens: null }), {});
  assert.deepEqual(acc.current(), { input: 1030, output: 40, cacheRead: 900, cacheWrite: 50, reasoning: 14 });

  // Safe integer overflow in totalInput -> invalid-usage!
  const overflowAcc = new AnthropicUsageAccumulator();
  assert.throws(
    () => overflowAcc.update({ input_tokens: Number.MAX_SAFE_INTEGER, cache_read_input_tokens: 1 }),
    (err: unknown) => err instanceof ModelError && err.code === 'invalid-usage',
  );

  // foldUsage preserves prior fields when later frame omits them
  const f1 = foldUsage(emptyUsageTally(), { input: 50, cacheRead: 20 }, false);
  const f2 = foldUsage(f1.tally, { output: 15 }, true);
  assert.deepEqual(f2.tally.usage, { input: 50, cacheRead: 20, output: 15 });
  assert.deepEqual([...f2.tally.final], ['output']);
});

// ==================== 3. Error Envelopes, HTTP 529/407, Non-SSE & Non-Goals ====================

test('v0.16.0 S3: unified error envelopes, HTTP 529 Retry-After, 407 fast-return, multi-chunk non-2xx, and zero Gemini/gRPC non-goals', async t => {
  // Unit checks on extractErrorObject & streamError
  assert.equal(extractErrorObject([{ error: { code: 'rate_limit_exceeded' } }], true), undefined); // Gemini array rejected!
  assert.deepEqual(
    extractErrorObject({ errors: [{ code: 'rate_limit_exceeded' }] }, false),
    { obj: { code: 'rate_limit_exceeded' }, isFlatEnvelope: false },
  );
  assert.deepEqual(
    extractErrorObject({ error: [{ type: 'overloaded_error' }] }, false),
    { obj: { type: 'overloaded_error' }, isFlatEnvelope: false },
  );
  assert.deepEqual(
    extractErrorObject({ type: 'error', error_type: 'custom_err' }, false),
    { obj: { type: 'error', error_type: 'custom_err' }, isFlatEnvelope: true },
  );

  const started = Date.now();
  // model_context_window_exceeded -> context-overflow
  const overflowErr = streamError({ code: 'model_context_window_exceeded' }, started, 50);
  assert.equal(overflowErr.code, 'context-overflow');
  assert.equal(overflowErr.retryable, false);

  // ZERO Google gRPC tokens: must stay unplaced model-error, NEVER rate-limit / transport / model-auth!
  for (const grpc of ['RESOURCE_EXHAUSTED', 'UNAVAILABLE', 'DEADLINE_EXCEEDED', 'UNAUTHENTICATED', 'PERMISSION_DENIED']) {
    const err = streamError({ type: grpc }, started, 50);
    assert.equal(err.code, 'model-error', grpc);
    assert.equal(err.retryable, false, grpc);
    assert.equal(err.details?.upstream?.type, grpc, grpc);
  }

  // Separated tokenClass vs upstream.type ordering
  assert.equal(streamError({ code: 400 }, started, 10).details, undefined);
  assert.equal(streamError({ type: 'api_error', code: 'other' }, started, 10).details?.upstream?.type, 'api_error');
  assert.equal(streamError({ error_type: 'vendor_err' }, started, 10).details?.upstream?.type, 'vendor_err');
  assert.equal(streamError({ type: 'error', error_type: 'flat_err', code: 'other' }, started, 10, true).details?.upstream?.type, 'flat_err');
  assert.equal(streamError({ type: 'error', code: 'flat_code' }, started, 10, true).details?.upstream?.type, 'flat_code');
  assert.equal(streamError({ type: 'error', code: '400' }, started, 10, true).details, undefined);
  assert.equal(streamError({ type: 'error' }, started, 10, true).details, undefined);

  // 2xx non-SSE: Cloudflare errors array -> rate-limit (with bounded upstream details); non-streaming JSON & Gemini array -> invalid-stream
  const cfErr = nonSseError(
    200,
    Buffer.from('{"errors":[{"code":"rate_limit_exceeded","message":"sk-LEAK"}]}'),
    false,
    started,
    62,
  );
  assert.equal(cfErr.code, 'rate-limit');
  assert.equal(cfErr.retryable, true);
  assert.deepEqual(cfErr.details, { upstream: { code: 'rate_limit_exceeded', message: 'sk-LEAK' } });

  for (const body of [
    '{"choices":[{"message":{"content":"hi"}}]}',
    '[{"error":{"code":"rate_limit_exceeded"}}]',
    '{"error":[]}',
    '{"errors":[]}',
    '{"error":"rate_limit_exceeded"}',
    ' {"errors":[{"code":"rate_limit_exceeded"}]}',
  ]) {
    const err = nonSseError(200, Buffer.from(body), false, started, body.length);
    assert.equal(err.code, 'invalid-stream', body);
    assert.equal(err.details?.status, 200, body);
  }

  // HTTP 407 fast-return unit checks (even with context_length_exceeded code!)
  assert.equal(responseError(407, 'context_length_exceeded').code, 'invalid-request');
  assert.equal(responseError(407, 'context_length_exceeded').details, undefined);
  assert.equal(httpResponseError(407, 'context_length_exceeded', started, '5').code, 'invalid-request');
  assert.equal(httpResponseError(407, 'context_length_exceeded', started, '5').details, undefined);

  // Live HTTP tests: 529 Retry-After, 529 context-overflow stripping, multi-chunk 400 body, and forward-proxy 407 fast-return
  let scenario = '';
  const baseUrl = await serveHttp(t, (req, res) => {
    req.resume();
    if (scenario === '529') {
      res.writeHead(529, { 'content-type': 'application/json', 'retry-after': '4' });
      res.end(JSON.stringify({ type: 'error', error: { type: 'overloaded_error', message: 'sk-LEAK' } }));
    } else if (scenario === '529-overflow') {
      res.writeHead(529, { 'content-type': 'application/json', 'retry-after': '4' });
      res.end(JSON.stringify({ errors: [{ code: 'model_context_window_exceeded' }] }));
    } else if (scenario === '400-split') {
      res.writeHead(400, { 'content-type': 'application/json' });
      const payload = JSON.stringify({ errors: [{ error_type: 'model_context_window_exceeded' }] });
      res.write(payload.slice(0, 12));
      setTimeout(() => {
        res.write(payload.slice(12, 28));
        setTimeout(() => res.end(payload.slice(28)), 5);
      }, 5);
    }
  });

  // Real HTTP forward proxy returning 407 WITH context_length_exceeded body (must fast-return invalid-request zero details!)
  const proxy407Base = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(407, { 'content-type': 'application/json', 'proxy-authenticate': 'Basic realm="test"' });
    res.end(JSON.stringify({ error: { code: 'context_length_exceeded' } }));
  });
  const proxy407Url = proxy407Base.replace(/\/v1$/, '');
  const proxiedProto = createDefaultProtocol({ proxy: { url: proxy407Url } });

  for (const [proto, type] of [
    [chatCompletions, 'chat-completions'],
    [openaiResponses, 'openai-responses'],
    [anthropicMessages, 'anthropic-messages'],
  ] as const) {
    scenario = '529';
    const { error: e529 } = await expectModelError(proto, makeReq(baseUrl, type));
    assert.equal(e529.code, 'transport', type);
    assert.equal(e529.retryable, true, type);
    assert.equal(e529.retryAfterMs, 4000, type);
    assert.equal(e529.details?.transport?.source, 'http-response-5xx', type);
    assert.equal(e529.details?.transport?.status, 529, type);

    scenario = '529-overflow';
    const { error: e529Ov } = await expectModelError(proto, makeReq(baseUrl, type));
    assert.equal(e529Ov.code, 'context-overflow', type);
    assert.equal(e529Ov.retryAfterMs, 0, type);
    assert.deepEqual(e529Ov.details, { upstream: { code: 'model_context_window_exceeded' } }, type);

    const { error: e407 } = await expectModelError(proxiedProto, makeReq('http://upstream.invalid/v1', type));
    assert.equal(e407.code, 'invalid-request', type);
    assert.equal(e407.details, undefined, type);

    scenario = '400-split';
    const { error: eSplit } = await expectModelError(proto, makeReq(baseUrl, type));
    assert.equal(eSplit.code, 'context-overflow', type);
  }
});

// ==================== 4. Chat Completions Decoder & Live Relay Integration ====================

test('v0.16.0 S4: Chat Completions relay quirks (BOM, CR, null fields, repeated tool identity, x_groq, no [DONE], Mistral array, choice.message) & strict guards', async t => {
  // Live HTTP relay integration with split-chunk BOM, mixed \r\r and \r\n\n, null optional fields, repeated tool id/name, x_groq usage, no [DONE]!
  const sseWire = Buffer.concat([
    Buffer.from([0xef, 0xbb, 0xbf]),
    Buffer.from(
      `data: ${JSON.stringify({
        choices: [
          { index: 1, delta: { content: 'ignored-alt-choice' }, finish_reason: null },
          {
            index: 0.0,
            delta: {
              reasoning_content: 'think1',
              reasoning: { structured: 'must-be-ignored-when-reasoning_content-present' },
              tool_calls: null,
              function_call: null,
            },
            finish_reason: '',
          },
        ],
        error: null,
      })}\r\r`
      + `data: ${JSON.stringify({
        choices: [{
          index: 0,
          delta: {
            reasoning_content: null,
            reasoning: 'think2',
            content: [
              { type: 'thinking', thinking: [{ type: 'text', text: 'think3' }] },
              { type: 'text', text: 'hello' },
              { type: 'unknown_part', foo: 1 },
            ],
            tool_calls: [
              { index: 0, id: 'call_1', type: null, function: { name: 'lookup', arguments: '{"q":' } },
            ],
          },
          finish_reason: null,
        }],
      })}\r\n\n`
      + `data: ${JSON.stringify({
        choices: [{
          index: 0,
          delta: {
            tool_calls: [
              // Repeated identical id & name (MUST NOT concatenate!), type: "", unindexed continuation
              { id: 'call_1', type: '', function: { name: 'lookup', arguments: '"ok"}' } },
              // Second tool without index (new id -> deterministic slot 1) with null arguments
              { id: 'call_2', function: { name: 'ping', arguments: null } },
            ],
          },
          finish_reason: 'tool_use',
        }],
      })}\n\n`
      // Post-terminal empty delta + idempotent finish_reason + x_groq usage (omitted choices & no [DONE])
      + `data: ${JSON.stringify({
        choices: [{ index: 0, delta: { content: '', tool_calls: [] }, finish_reason: 'tool_calls' }],
        usage: { prompt_tokens: 40, completion_tokens: null },
      })}\n\n`
      + `data: ${JSON.stringify({
        usage: null,
        x_groq: { usage: { prompt_tokens: null, completion_tokens: 15, prompt_cache_hit_tokens: 10 } },
      })}\n`,
      'utf8',
    ),
  ]);

  const baseUrl = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8' });
    // Split right through the BOM!
    res.write(sseWire.subarray(0, 1));
    setTimeout(() => {
      res.write(sseWire.subarray(1, 2));
      setTimeout(() => res.end(sseWire.subarray(2)), 5);
    }, 5);
  });

  const events = await collectStream(chatCompletions, makeReq(baseUrl, 'chat-completions'));
  const result = events.at(-1);
  assert.ok(result?.type === 'result');
  assert.equal(result.text, 'hello');
  assert.equal(result.stop, 'tools');
  assert.deepEqual(result.blocks, [
    { type: 'reasoning', text: 'think1think2think3' },
    { type: 'text', text: 'hello' },
  ]);
  assert.deepEqual(result.toolCalls, [
    { id: 'call_1', name: 'lookup', arguments: '{"q":"ok"}' },
    { id: 'call_2', name: 'ping', arguments: '{}' },
  ]);
  assert.deepEqual(result.usage, { input: 40, output: 15, cacheRead: 10 });
  assert.deepEqual(result.finalFields, ['output', 'cacheRead']);

  // Pure decoder checks: choice.message fallback preserves [reasoning, text] order
  const msgDec = new ChatStreamDecoder({ semanticLimit: 1024 * 1024 });
  const msgOut = feedDecoder(msgDec, [
    { data: JSON.stringify({ choices: [{ index: 0, delta: null, message: { content: 'ans', reasoning_content: 'why' }, finish_reason: 'end_turn' }] }) },
  ]);
  assert.deepEqual(msgOut.result.blocks, [
    { type: 'reasoning', text: 'why' },
    { type: 'text', text: 'ans' },
  ]);
  assert.equal(msgOut.result.stop, 'stop');

  // Strict failure reason coverage on ChatStreamDecoder
  const expectChatReason = (frames: SseEvent[], reason: InvalidStreamReason, toolChoice?: 'auto' | 'none') => {
    const dec = new ChatStreamDecoder({ semanticLimit: 1024 * 1024, toolChoice });
    assert.throws(
      () => feedDecoder(dec, frames),
      (err: unknown) =>
        err instanceof ModelError
        && err.code === 'invalid-stream'
        && err.message === 'invalid-stream'
        && err.details?.reason === reason,
      `expected reason=${reason}`,
    );
  };

  expectChatReason([{ data: '{broken' }], 'malformed-json');
  expectChatReason([{ data: '{"n":1e999}' }], 'malformed-json');
  expectChatReason([{ data: 'null' }], 'non-object-frame');
  expectChatReason([{ data: '[]' }], 'non-object-frame');
  expectChatReason([{ data: JSON.stringify({ choices: 'bad', usage: { prompt_tokens: 1 } }) }], 'invalid-choices');
  expectChatReason([{ data: JSON.stringify({ choices: [null] }) }], 'invalid-choices');
  expectChatReason([{ data: JSON.stringify({ choices: [{ index: -1, delta: {} }] }) }], 'invalid-choices');
  expectChatReason([{ data: JSON.stringify({ choices: [{ index: 0, delta: { reasoning: 123 } }] }) }], 'invalid-delta');
  expectChatReason([{ data: JSON.stringify({ choices: [{ index: 0, delta: { tool_calls: [{ index: 0, type: 'weird' }] } }] }) }], 'invalid-tool-call');
  expectChatReason([
    { data: JSON.stringify({ choices: [{ index: 0, delta: { tool_calls: [{ index: 0, id: 'c1', function: { name: 'a' } }] } }] }) },
    { data: JSON.stringify({ choices: [{ index: 0, delta: { tool_calls: [{ index: 0, id: 'c2' }] } }] }) },
  ], 'conflicting-tool-identity');
  expectChatReason([
    { data: JSON.stringify({ choices: [{ index: 0, delta: { tool_calls: [{ index: 0, id: 'c1' }] }, finish_reason: 'tool_calls' }] }) },
  ], 'incomplete-tool-call');
  expectChatReason([
    { data: JSON.stringify({ choices: [{ index: 0, delta: { tool_calls: [{ index: 0, id: 'dup', function: { name: 'a' } }, { index: 1, id: 'dup', function: { name: 'b' } }] }, finish_reason: 'tool_calls' }] }) },
  ], 'duplicate-tool-id');
  expectChatReason([
    {
      data: JSON.stringify({
        choices: [{
          index: 0,
          delta: {
            tool_calls: Array.from({ length: 65 }, (_, i) => ({ index: i, id: `c${i}`, function: { name: 't' } })),
          },
          finish_reason: 'tool_calls',
        }],
      }),
    },
  ], 'tool-call-limit');
  // toolChoice === 'none' MUST reject even on finish_reason === 'length'!
  expectChatReason([
    { data: JSON.stringify({ choices: [{ index: 0, delta: { tool_calls: [{ index: 0, id: 'c1', function: { name: 'a' } }] }, finish_reason: 'length' }] }) },
  ], 'disallowed-tool-call', 'none');
  expectChatReason([
    { data: JSON.stringify({ choices: [{ index: 0, delta: { function_call: { name: 'old' } }, finish_reason: 'stop' }] }) },
  ], 'legacy-function-call');
  expectChatReason([
    { data: JSON.stringify({ choices: [{ index: 0, delta: {}, finish_reason: 'tool_calls' }] }) },
  ], 'empty-tool-stop');
  expectChatReason([
    { data: JSON.stringify({ choices: [{ index: 0, delta: { content: 'a' }, finish_reason: 'stop' }] }) },
    { data: JSON.stringify({ choices: [{ index: 0, delta: { content: 'b' } }] }) },
  ], 'unexpected-post-terminal-output');
  expectChatReason([
    { data: JSON.stringify({ choices: [{ index: 0, delta: {}, finish_reason: 'stop' }] }) },
    { data: '[DONE]' },
    { data: '[DONE]' },
  ], 'unexpected-post-terminal-output');

  // Verify invalid choices with usage emits ZERO usage events before throwing!
  const leakDec = new ChatStreamDecoder({ semanticLimit: 1024 });
  const leakedEvents: ModelEvent[] = [];
  assert.throws(() => {
    for (const ev of leakDec.push({ data: JSON.stringify({ choices: [null], usage: { prompt_tokens: 99 } }) })) {
      leakedEvents.push(ev);
    }
  });
  assert.deepEqual(leakedEvents, []);

  // refusal -> model-error { upstream: { type: 'refusal' } }
  const refDec = new ChatStreamDecoder({ semanticLimit: 1024 });
  assert.throws(
    () => feedDecoder(refDec, [{ data: JSON.stringify({ choices: [{ index: 0, delta: {}, finish_reason: 'refusal' }] }) }]),
    (err: unknown) => err instanceof ModelError && err.code === 'model-error' && err.details?.upstream?.type === 'refusal',
  );

  // [DONE] without finish_reason -> DecoderIncompleteStreamError
  const incDec = new ChatStreamDecoder({ semanticLimit: 1024 });
  assert.throws(() => [...incDec.push({ data: '[DONE]' })], err => err instanceof DecoderIncompleteStreamError);

  // Pure DecoderStreamError on Cloudflare errors envelope in ChatStreamDecoder
  const cfDec = new ChatStreamDecoder({ semanticLimit: 1024 });
  assert.throws(
    () => [...cfDec.push({ data: JSON.stringify({ errors: [{ code: 'rate_limit_exceeded' }] }) })],
    err => err instanceof DecoderStreamError && err.error !== 'bare' && err.error.obj.code === 'rate_limit_exceeded',
  );

  // STREAM_CHUNK=8192 sub-chunking delivers early usage before trailing transportLimit overflow!
  const bigBody = `data: ${JSON.stringify({ choices: [], usage: { prompt_tokens: 77, completion_tokens: 3 } })}\n\n`
    + `: ${'x'.repeat(20_000)}\n\n`;
  const bigUrl = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end(bigBody);
  });
  const { error: bigErr, events: bigEvents } = await expectModelError(
    chatCompletions,
    makeReq(bigUrl, 'chat-completions', { streamByteLimit: 10_000 }),
  );
  assert.equal(bigErr.code, 'model-stream-too-large');
  assert.equal(bigEvents.length, 1);
  assert.equal(bigEvents[0]?.type, 'usage');
  assert.deepEqual(bigEvents[0]?.usage, { input: 77, output: 3 });
});

// ==================== 5. OpenAI Responses Decoder & Live Integration ====================

test('v0.16.0 S5: OpenAI Responses quirks (error:null, independent itemId/callId, 2-level text dedup, deferred \\n\\n summary, non-empty arg switch, status:failed, sparse incomplete)', async t => {
  // 1. Live HTTP: error:null, delta:null, item:null, multi-part text, deferred \n\n summary, non-empty arg delta preserving initial args, cacheWrite, [DONE]
  const sseBody = [
    `event: response.output_item.added\ndata: ${JSON.stringify({ type: 'response.output_item.added', output_index: 0, item: null, error: null })}\n\n`,
    `event: response.reasoning_summary_part.added\ndata: ${JSON.stringify({ type: 'response.reasoning_summary_part.added', output_index: 0, item_id: 'rs_1', part: { type: 'summary_text', text: '' } })}\n\n`,
    `event: response.reasoning_summary_text.delta\ndata: ${JSON.stringify({ type: 'response.reasoning_summary_text.delta', output_index: 0, item_id: 'rs_1', delta: 'Part A.' })}\n\n`,
    `event: response.reasoning_summary_part.added\ndata: ${JSON.stringify({ type: 'response.reasoning_summary_part.added', output_index: 0, item_id: 'rs_1', part: { type: 'summary_text', text: '' } })}\n\n`,
    // Second summary part delivered via .done fallback (gets "\n\nPart B.")
    `event: response.reasoning_summary_text.done\ndata: ${JSON.stringify({ type: 'response.reasoning_summary_text.done', output_index: 0, item_id: 'rs_1', text: 'Part B.' })}\n\n`,
    // Trailing extra summary_part.added with NO subsequent text MUST NOT append dangling "\n\n"!
    `event: response.reasoning_summary_part.added\ndata: ${JSON.stringify({ type: 'response.reasoning_summary_part.added', output_index: 0, item_id: 'rs_1', part: { type: 'summary_text', text: '' } })}\n\n`,
    // Empty text delta MUST NOT block output_text.done on (1, 0), and (1, 1) via content_part.added is distinct!
    `event: response.output_text.delta\ndata: ${JSON.stringify({ type: 'response.output_text.delta', output_index: 1, content_index: 0, delta: null, error: null })}\n\n`,
    `event: response.output_text.delta\ndata: ${JSON.stringify({ type: 'response.output_text.delta', output_index: 1, content_index: 0, delta: '' })}\n\n`,
    `event: response.output_text.done\ndata: ${JSON.stringify({ type: 'response.output_text.done', output_index: 1, content_index: 0, text: 'Hello ' })}\n\n`,
    `event: response.content_part.added\ndata: ${JSON.stringify({ type: 'response.content_part.added', output_index: 1, content_index: 1, part: { type: 'output_text', text: 'World' } })}\n\n`,
    // Duplicate content_part.done for (1, 1) MUST be deduped!
    `event: response.content_part.done\ndata: ${JSON.stringify({ type: 'response.content_part.done', output_index: 1, content_index: 1, part: { type: 'output_text', text: 'World' } })}\n\n`,
    // Function call with distinct item.id ('fc_1') & item.call_id ('call_1') and initial arguments, followed by empty delta ""!
    `event: response.output_item.added\ndata: ${JSON.stringify({ type: 'response.output_item.added', output_index: 2, item: { type: 'function_call', id: 'fc_1', call_id: 'call_1', name: 'search', arguments: '{"q":"keep"}' } })}\n\n`,
    `event: response.function_call_arguments.delta\ndata: ${JSON.stringify({ type: 'response.function_call_arguments.delta', output_index: 2, item_id: 'fc_1', delta: '' })}\n\n`,
    `event: response.output_item.done\ndata: ${JSON.stringify({ type: 'response.output_item.done', output_index: 2, item: { type: 'function_call', id: 'fc_1', call_id: 'call_1', name: 'search' } })}\n\n`,
    // Second function call whose arguments come solely from function_call_arguments.done
    `event: response.output_item.added\ndata: ${JSON.stringify({ type: 'response.output_item.added', output_index: 3, item: { type: 'function_call', id: 'fc_2', call_id: 'call_2', name: 'stat' } })}\n\n`,
    `event: response.function_call_arguments.done\ndata: ${JSON.stringify({ type: 'response.function_call_arguments.done', output_index: 3, item_id: 'fc_2', arguments: '{"k":1}' })}\n\n`,
    `event: response.completed\ndata: ${JSON.stringify({ type: 'response.completed', response: { status: 'completed', usage: { input_tokens: 50, output_tokens: 20, input_tokens_details: { cached_tokens: 10, cache_write_tokens: 5 } } } })}\n\n`,
    `data: [DONE]\n\n`,
  ].join('');

  const baseUrl = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end(sseBody);
  });

  const events = await collectStream(openaiResponses, makeReq(baseUrl, 'openai-responses'));
  const reasoningDeltas = events
    .filter((e): e is Extract<ModelEvent, { type: 'delta' }> => e.type === 'delta' && e.kind === 'reasoning')
    .map(e => e.text)
    .join('');
  assert.equal(reasoningDeltas, 'Part A.\n\nPart B.');
  const result = events.at(-1);
  assert.ok(result?.type === 'result');
  assert.equal(result.text, 'Hello World');
  assert.equal(result.stop, 'tools');
  assert.deepEqual(result.blocks, [
    { type: 'reasoning', text: 'Part A.\n\nPart B.', reasoningId: 'rs_1' },
    { type: 'text', text: 'Hello World' },
  ]);
  assert.deepEqual(result.toolCalls, [
    { id: 'call_1', name: 'search', arguments: '{"q":"keep"}' },
    { id: 'call_2', name: 'stat', arguments: '{"k":1}' },
  ]);
  assert.deepEqual(result.usage, { input: 50, output: 20, cacheRead: 10, cacheWrite: 5 });

  // 2. response.completed with status: 'failed' emits usage then fails; sparse response.failed -> upstream.type === 'response_failed'
  const failedCompDec = new ResponsesStreamDecoder({ semanticLimit: 1024 });
  const emittedBeforeFail: ModelEvent[] = [];
  assert.throws(
    () => {
      for (const ev of failedCompDec.push({
        event: 'response.completed',
        data: JSON.stringify({
          type: 'response.completed',
          response: { status: 'failed', usage: { input_tokens: 11 }, error: { code: 'rate_limit_exceeded' } },
        }),
      })) {
        emittedBeforeFail.push(ev);
      }
    },
    (err: unknown) => err instanceof DecoderResponseFailedError && err.error?.obj.code === 'rate_limit_exceeded',
  );
  assert.equal(emittedBeforeFail.length, 1);
  assert.deepEqual(emittedBeforeFail[0], { type: 'usage', usage: { input: 11 }, finalFields: ['input'] });

  const sparseFailUrl = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end(`event: response.failed\ndata: ${JSON.stringify({ type: 'response.failed', response: { status: 'failed' } })}\n\n`);
  });
  const { error: sparseFailErr } = await expectModelError(openaiResponses, makeReq(sparseFailUrl, 'openai-responses'));
  assert.equal(sparseFailErr.code, 'model-error');
  assert.equal(sparseFailErr.details?.upstream?.type, 'response_failed');

  // 3. response.incomplete missing incomplete_details -> stop: 'length'; content_filter -> unsupported-finish-reason
  const incLenDec = new ResponsesStreamDecoder({ semanticLimit: 1024 });
  const incLenRes = feedDecoder(incLenDec, [
    { event: 'response.incomplete', data: JSON.stringify({ type: 'response.incomplete', response: { status: 'incomplete' } }) },
  ]);
  assert.equal(incLenRes.result.stop, 'length');

  const incFilterDec = new ResponsesStreamDecoder({ semanticLimit: 1024 });
  assert.throws(
    () => feedDecoder(incFilterDec, [
      { event: 'response.incomplete', data: JSON.stringify({ type: 'response.incomplete', response: { status: 'incomplete', incomplete_details: { reason: 'content_filter' } } }) },
    ]),
    (err: unknown) => err instanceof ModelError && err.code === 'unsupported-finish-reason',
  );

  // 4. Conflicting call_id & post-terminal output & truncated tail after completed (NO leaked result!)
  const conflictDec = new ResponsesStreamDecoder({ semanticLimit: 1024 });
  assert.throws(
    () => feedDecoder(conflictDec, [
      { data: JSON.stringify({ type: 'response.output_item.added', output_index: 0, item: { type: 'function_call', id: 'fc_1', call_id: 'call_1', name: 'a' } }) },
      { data: JSON.stringify({ type: 'response.output_item.done', output_index: 0, item: { type: 'function_call', id: 'fc_1', call_id: 'call_2', name: 'a' } }) },
    ]),
    (err: unknown) => err instanceof ModelError && err.details?.reason === 'conflicting-tool-identity',
  );

  const postUrl = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end(
      `event: response.completed\ndata: ${JSON.stringify({ type: 'response.completed', response: { status: 'completed' } })}\n\n`
      + `event: response.output_text.delta\ndata: ${JSON.stringify({ type: 'response.output_text.delta', delta: 'late' })}\n\n`,
    );
  });
  const { error: postErr, events: postEvs } = await expectModelError(openaiResponses, makeReq(postUrl, 'openai-responses'));
  assert.equal(postErr.code, 'invalid-stream');
  assert.equal(postErr.details?.reason, 'unexpected-post-terminal-output');
  assert.equal(postEvs.some(e => e.type === 'result'), false, 'must NOT leak result before post-terminal error');

  // Truncated mid-line tail after response.completed -> retryable incomplete-stream, zero leaked result!
  const truncUrl = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end(
      `event: response.completed\ndata: ${JSON.stringify({ type: 'response.completed', response: { status: 'completed' } })}\n\n`
      + `data: {"truncated`,
    );
  });
  const { error: truncErr, events: truncEvs } = await expectModelError(openaiResponses, makeReq(truncUrl, 'openai-responses'));
  assert.equal(truncErr.code, 'incomplete-stream');
  assert.equal(truncErr.retryable, true);
  assert.equal(truncEvs.some(e => e.type === 'result'), false, 'must NOT leak result before truncated tail error');

  // Non-empty function_call_arguments.delta supersedes initial arguments
  const replaceArgsDec = new ResponsesStreamDecoder({ semanticLimit: 1024 });
  const replaceArgsRes = feedDecoder(replaceArgsDec, [
    { data: JSON.stringify({ type: 'response.output_item.added', output_index: 0, item: { type: 'function_call', id: 'fc_1', call_id: 'call_1', name: 'f', arguments: '{"stale":true}' } }) },
    { data: JSON.stringify({ type: 'response.function_call_arguments.delta', output_index: 0, item_id: 'fc_1', delta: '{"fresh":1}' }) },
    { data: JSON.stringify({ type: 'response.completed', response: { status: 'completed' } }) },
  ]);
  assert.deepEqual(replaceArgsRes.result.toolCalls, [{ id: 'call_1', name: 'f', arguments: '{"fresh":1}' }]);

  // P2-2 regression: reasoning at output_index 0 + unindexed output_text.done ("Hello") + completed.output [reasoning, message("Hello")] -> ZERO duplication!
  const unindexedDoneDec = new ResponsesStreamDecoder({ semanticLimit: 1024 });
  const unindexedDoneRes = feedDecoder(unindexedDoneDec, [
    { data: JSON.stringify({ type: 'response.reasoning_summary_text.delta', output_index: 0, item_id: 'rs_1', delta: 'think' }) },
    { data: JSON.stringify({ type: 'response.output_text.done', text: 'Hello' }) },
    {
      data: JSON.stringify({
        type: 'response.completed',
        response: {
          status: 'completed',
          output: [
            { type: 'reasoning', id: 'rs_1', summary: [{ type: 'summary_text', text: 'think' }] },
            { type: 'message', role: 'assistant', content: [{ type: 'output_text', text: 'Hello' }] },
          ],
        },
      }),
    },
  ]);
  assert.equal(unindexedDoneRes.result.text, 'Hello');
  assert.deepEqual(unindexedDoneRes.result.blocks, [
    { type: 'reasoning', text: 'think', reasoningId: 'rs_1' },
    { type: 'text', text: 'Hello' },
  ]);

  // P1-1 regression: duplicate function_call items inside response.completed.output MUST reject with duplicate-tool-id (all 4 cases)!
  const dupCompletedCases: ReadonlyArray<readonly [string, readonly SseEvent[]]> = [
    [
      'two identical (id, call_id) in response.completed.output',
      [{
        data: JSON.stringify({
          type: 'response.completed',
          response: {
            status: 'completed',
            output: [
              { type: 'function_call', id: 'fc_1', call_id: 'call_1', name: 'f', arguments: '{}' },
              { type: 'function_call', id: 'fc_1', call_id: 'call_1', name: 'f', arguments: '{}' },
            ],
          },
        }),
      }],
    ],
    [
      'distinct item ids (fc_1, fc_2) with duplicate call_id in response.completed.output',
      [{
        data: JSON.stringify({
          type: 'response.completed',
          response: {
            status: 'completed',
            output: [
              { type: 'function_call', id: 'fc_1', call_id: 'call_1', name: 'f', arguments: '{}' },
              { type: 'function_call', id: 'fc_2', call_id: 'call_1', name: 'f', arguments: '{}' },
            ],
          },
        }),
      }],
    ],
    [
      'omitted call_id with duplicate id in response.completed.output',
      [{
        data: JSON.stringify({
          type: 'response.completed',
          response: {
            status: 'completed',
            output: [
              { type: 'function_call', id: 'fc_1', name: 'f', arguments: '{}' },
              { type: 'function_call', id: 'fc_1', name: 'f', arguments: '{}' },
            ],
          },
        }),
      }],
    ],
    [
      'streamed output_item.added (call_1) followed by two call_1 entries in response.completed.output',
      [
        {
          data: JSON.stringify({
            type: 'response.output_item.added',
            output_index: 0,
            item: { type: 'function_call', id: 'fc_1', call_id: 'call_1', name: 'f', arguments: '{}' },
          }),
        },
        {
          data: JSON.stringify({
            type: 'response.completed',
            response: {
              status: 'completed',
              output: [
                { type: 'function_call', id: 'fc_1', call_id: 'call_1', name: 'f', arguments: '{}' },
                { type: 'function_call', id: 'fc_1', call_id: 'call_1', name: 'f', arguments: '{}' },
              ],
            },
          }),
        },
      ],
    ],
  ];
  for (const [label, frames] of dupCompletedCases) {
    const dupDec = new ResponsesStreamDecoder({ semanticLimit: 1024 });
    assert.throws(
      () => feedDecoder(dupDec, frames),
      (err: unknown) =>
        err instanceof ModelError
        && err.code === 'invalid-stream'
        && err.details?.reason === 'duplicate-tool-id',
      `expected duplicate-tool-id for: ${label}`,
    );
  }
});

// ==================== 6. Anthropic Messages Decoder & Live Integration ====================

test('v0.16.0 S6: Anthropic Messages quirks (unknown blocks, empty partial_json, unclosed ascending flush, redacted empty guard, refusal, overflow, 64 tool_use-only cap)', async t => {
  // 1. Live HTTP: error:null, unknown content_block.type + delta, unknown delta.type, tool_use initial input + empty partial_json,
  //    empty redacted_thinking skipped, omitted content_block_stop flushed in ascending order, thinking_tokens usage, ping after message_stop, data: [DONE]!
  const sseBody = [
    `event: message_start\ndata: ${JSON.stringify({ type: 'message_start', error: null, message: { id: 'm1', usage: { input_tokens: 100, cache_read_input_tokens: 50 } } })}\n\n`,
    `event: content_block_start\ndata: ${JSON.stringify({ type: 'content_block_start', index: 0, content_block: { type: 'server_tool_use', id: 'srv_1', name: 'web_search' } })}\n\n`,
    `event: content_block_delta\ndata: ${JSON.stringify({ type: 'content_block_delta', index: 0, delta: { type: 'input_json_delta', partial_json: '{"q":"ignored"}' } })}\n\n`,
    `event: content_block_stop\ndata: ${JSON.stringify({ type: 'content_block_stop', index: 0 })}\n\n`,
    `event: content_block_start\ndata: ${JSON.stringify({ type: 'content_block_start', index: 1, content_block: { type: 'redacted_thinking', data: '' } })}\n\n`,
    `event: content_block_start\ndata: ${JSON.stringify({ type: 'content_block_start', index: 2, content_block: { type: 'text', text: '' } })}\n\n`,
    `event: content_block_delta\ndata: ${JSON.stringify({ type: 'content_block_delta', index: 2, delta: { type: 'citations_delta', citation: {} } })}\n\n`,
    // Block 2 text stays empty and unstopped -> MUST be stripped on message_stop!
    `event: content_block_start\ndata: ${JSON.stringify({ type: 'content_block_start', index: 5, content_block: { type: 'tool_use', id: 'tu_5', name: 'second', input: { b: 2 } } })}\n\n`,
    // Empty partial_json MUST preserve initial input { b: 2 }!
    `event: content_block_delta\ndata: ${JSON.stringify({ type: 'content_block_delta', index: 5, delta: { type: 'input_json_delta', partial_json: '' } })}\n\n`,
    `event: content_block_start\ndata: ${JSON.stringify({ type: 'content_block_start', index: 3, content_block: { type: 'tool_use', id: 'tu_3', name: 'first', input: {} } })}\n\n`,
    `event: content_block_delta\ndata: ${JSON.stringify({ type: 'content_block_delta', index: 3, delta: { type: 'input_json_delta', partial_json: '{"a":1}' } })}\n\n`,
    `event: content_block_start\ndata: ${JSON.stringify({ type: 'content_block_start', index: 4, content_block: { type: 'thinking', thinking: 'hmm' } })}\n\n`,
    `event: content_block_delta\ndata: ${JSON.stringify({ type: 'content_block_delta', index: 4, delta: { type: 'signature_delta', signature: 'sig_abc' } })}\n\n`,
    // Omit content_block_stop for blocks 2, 3, 4, 5 AND omit stop_reason!
    `event: message_delta\ndata: ${JSON.stringify({ type: 'message_delta', delta: {}, usage: { output_tokens: 30, output_tokens_details: { thinking_tokens: 12 } } })}\n\n`,
    `event: message_stop\ndata: ${JSON.stringify({ type: 'message_stop' })}\n\n`,
    `event: ping\ndata: ${JSON.stringify({ type: 'ping' })}\n\n`,
    `data: [DONE]\n\n`,
  ].join('');

  const baseUrl = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end(sseBody);
  });

  const events = await collectStream(anthropicMessages, makeReq(baseUrl, 'anthropic-messages'));
  const result = events.at(-1);
  assert.ok(result?.type === 'result');
  assert.equal(result.stop, 'tools');
  assert.equal(result.text, '');
  assert.deepEqual(result.blocks, [{ type: 'reasoning', text: 'hmm', signature: 'sig_abc' }]);
  // Ascending block index order (3 before 5), empty text & empty redacted_thinking cleanly omitted!
  assert.deepEqual(result.toolCalls, [
    { id: 'tu_3', name: 'first', arguments: '{"a":1}' },
    { id: 'tu_5', name: 'second', arguments: '{"b":2}' },
  ]);
  assert.deepEqual(result.usage, { input: 150, output: 30, cacheRead: 50, reasoning: 12 });

  // 2. 64 limit applies ONLY to tool_use blocks (70 text/ignored blocks + 1 tool_use succeeds; 65 tool_use fails!)
  const okManyBlocks = new AnthropicStreamDecoder({ semanticLimit: 1024 * 1024 });
  const frames70: SseEvent[] = [];
  for (let i = 0; i < 70; i += 1) {
    frames70.push({ data: JSON.stringify({ type: 'content_block_start', index: i, content_block: { type: 'server_tool_use' } }) });
    frames70.push({ data: JSON.stringify({ type: 'content_block_stop', index: i }) });
  }
  frames70.push({ data: JSON.stringify({ type: 'content_block_start', index: 70, content_block: { type: 'tool_use', id: 'tu_ok', name: 'ok' } }) });
  frames70.push({ data: JSON.stringify({ type: 'message_stop' }) });
  const res70 = feedDecoder(okManyBlocks, frames70);
  assert.equal(res70.result.toolCalls?.length, 1);

  const tooManyTools = new AnthropicStreamDecoder({ semanticLimit: 1024 * 1024 });
  assert.throws(
    () => {
      for (let i = 0; i < 65; i += 1) {
        [...tooManyTools.push({ data: JSON.stringify({ type: 'content_block_start', index: i, content_block: { type: 'tool_use', id: `t${i}`, name: 'f' } }) })];
      }
    },
    (err: unknown) => err instanceof ModelError && err.details?.reason === 'tool-call-limit',
  );

  // 3. Unstarted / already-closed content_block_delta -> invalid-content-block
  const unstarted = new AnthropicStreamDecoder({ semanticLimit: 1024 });
  assert.throws(
    () => [...unstarted.push({ data: JSON.stringify({ type: 'content_block_delta', index: 9, delta: { type: 'text_delta', text: 'x' } }) })],
    (err: unknown) => err instanceof ModelError && err.details?.reason === 'invalid-content-block',
  );
  const closedSlot = new AnthropicStreamDecoder({ semanticLimit: 1024 });
  [...closedSlot.push({ data: JSON.stringify({ type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } }) })];
  [...closedSlot.push({ data: JSON.stringify({ type: 'content_block_stop', index: 0 }) })];
  assert.throws(
    () => [...closedSlot.push({ data: JSON.stringify({ type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'late' } }) })],
    (err: unknown) => err instanceof ModelError && err.details?.reason === 'invalid-content-block',
  );

  // 4. stop_reason mappings: model_context_window_exceeded -> context-overflow; refusal -> model-error(refusal); length clears toolCalls; toolChoice:none rejects before length
  const ovDec = new AnthropicStreamDecoder({ semanticLimit: 1024 });
  assert.throws(
    () => [...ovDec.push({ data: JSON.stringify({ type: 'message_delta', delta: { stop_reason: 'model_context_window_exceeded' } }) })],
    (err: unknown) => err instanceof ModelError && err.code === 'context-overflow',
  );
  const refDec = new AnthropicStreamDecoder({ semanticLimit: 1024 });
  assert.throws(
    () => [...refDec.push({ data: JSON.stringify({ type: 'message_delta', delta: { stop_reason: 'refusal' } }) })],
    (err: unknown) => err instanceof ModelError && err.code === 'model-error' && err.details?.upstream?.type === 'refusal',
  );
  const lenDec = new AnthropicStreamDecoder({ semanticLimit: 1024 });
  const lenRes = feedDecoder(lenDec, [
    { data: JSON.stringify({ type: 'content_block_start', index: 0, content_block: { type: 'tool_use', id: 't1', name: 'f' } }) },
    { data: JSON.stringify({ type: 'message_delta', delta: { stop_reason: 'max_tokens' } }) },
    { data: JSON.stringify({ type: 'message_stop' }) },
  ]);
  assert.equal(lenRes.result.stop, 'length');
  assert.equal(lenRes.result.toolCalls, undefined);

  const noneDec = new AnthropicStreamDecoder({ semanticLimit: 1024, toolChoice: 'none' });
  assert.throws(
    () => feedDecoder(noneDec, [
      { data: JSON.stringify({ type: 'content_block_start', index: 0, content_block: { type: 'tool_use', id: 't1', name: 'f' } }) },
      { data: JSON.stringify({ type: 'message_delta', delta: { stop_reason: 'max_tokens' } }) },
      { data: JSON.stringify({ type: 'message_stop' }) },
    ]),
    (err: unknown) => err instanceof ModelError && err.details?.reason === 'disallowed-tool-call',
  );

  // 5. signature & redacted_thinking accounted against semanticLimit
  const sigLimitDec = new AnthropicStreamDecoder({ semanticLimit: 16 });
  assert.throws(
    () => [...sigLimitDec.push({ data: JSON.stringify({ type: 'content_block_start', index: 0, content_block: { type: 'redacted_thinking', data: 'X'.repeat(32) } }) })],
    (err: unknown) => err instanceof ModelError && err.code === 'model-output-too-large',
  );

  // 6. Non-ping JSON frame after message_stop -> unexpected-post-terminal-output
  const postStopDec = new AnthropicStreamDecoder({ semanticLimit: 1024 });
  [...postStopDec.push({ data: JSON.stringify({ type: 'message_stop' }) })];
  assert.throws(
    () => [...postStopDec.push({ data: JSON.stringify({ type: 'message_delta', delta: {} }) })],
    (err: unknown) => err instanceof ModelError && err.details?.reason === 'unexpected-post-terminal-output',
  );

  // 7. P2-1 regression: overlapping empty text blocks (index 0 thinking, index 1 empty text, index 2 empty text,
  //    stop 1, delta 2 "answer", message_stop) MUST keep blocks aligned with text and pass L2 runAttempt!
  const overlapSse = [
    `event: content_block_start\ndata: ${JSON.stringify({ type: 'content_block_start', index: 0, content_block: { type: 'thinking', thinking: 'hmm' } })}\n\n`,
    `event: content_block_stop\ndata: ${JSON.stringify({ type: 'content_block_stop', index: 0 })}\n\n`,
    `event: content_block_start\ndata: ${JSON.stringify({ type: 'content_block_start', index: 1, content_block: { type: 'text', text: '' } })}\n\n`,
    `event: content_block_start\ndata: ${JSON.stringify({ type: 'content_block_start', index: 2, content_block: { type: 'text', text: '' } })}\n\n`,
    `event: content_block_stop\ndata: ${JSON.stringify({ type: 'content_block_stop', index: 1 })}\n\n`,
    `event: content_block_delta\ndata: ${JSON.stringify({ type: 'content_block_delta', index: 2, delta: { type: 'text_delta', text: 'answer' } })}\n\n`,
    `event: content_block_stop\ndata: ${JSON.stringify({ type: 'content_block_stop', index: 2 })}\n\n`,
    `event: message_delta\ndata: ${JSON.stringify({ type: 'message_delta', delta: { stop_reason: 'end_turn' } })}\n\n`,
    `event: message_stop\ndata: ${JSON.stringify({ type: 'message_stop' })}\n\n`,
  ].join('');
  const overlapUrl = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end(overlapSse);
  });
  const overlapResult = await runAttempt(
    anthropicMessages,
    makeProvider(overlapUrl, 'anthropic-messages'),
    DUMMY_FROZEN,
    'sk-test',
    { signal: new AbortController().signal },
  );
  assert.equal(overlapResult.text, 'answer');
  assert.equal(overlapResult.stop, 'stop');
  assert.deepEqual(overlapResult.blocks, [
    { type: 'reasoning', text: 'hmm' },
    { type: 'text', text: 'answer' },
  ]);
});

// ==================== 7. Diagnostics, Attempt Reasons, End-to-End Persistence & Module Hygiene ====================

test('v0.16.0 S7: 16-enum publicDiagnostics, mergeToolIdentity, L2 attempt reasons, Session turns() persistence, and L2 decoupling hygiene', async t => {
  // 1. All 16 closed reasons pass publicDiagnostics and keep message === 'invalid-stream'
  assert.equal(INVALID_STREAM_REASONS.length, 16);
  for (const reason of INVALID_STREAM_REASONS) {
    const err = invalidStreamError(reason);
    assert.equal(err.code, 'invalid-stream');
    assert.equal(err.message, 'invalid-stream');
    assert.equal(err.retryable, false);
    assert.deepEqual(publicDiagnostics('invalid-stream', { reason, secret: 'LEAK' }), { reason });
    // Disjoint with 2xx status
    assert.deepEqual(publicDiagnostics('invalid-stream', { status: 200, reason }), { status: 200 });
  }
  assert.equal(publicDiagnostics('invalid-stream', { reason: 'not-in-enum' }), undefined);

  // 2. mergeToolIdentity unit checks
  assert.equal(mergeToolIdentity('', 'id_1'), 'id_1');
  assert.equal(mergeToolIdentity('id_1', 'id_1'), 'id_1');
  assert.equal(mergeToolIdentity('id_1', ''), 'id_1');
  assert.equal(mergeToolIdentity('id_1', null), 'id_1');
  assert.throws(
    () => mergeToolIdentity('id_1', 'id_2'),
    (err: unknown) => err instanceof ModelError && err.details?.reason === 'conflicting-tool-identity',
  );

  // 3. L2 runAttempt reasons: non-object event, empty-tool-stop, invalid-content-block, duplicate start
  const dummyProvider = makeProvider('http://127.0.0.1:1/v1');
  await assert.rejects(
    () => runAttempt({ async *stream() { yield null as never; } }, dummyProvider, DUMMY_FROZEN, 'k', { signal: new AbortController().signal }),
    (err: unknown) => err instanceof ModelError && err.details?.reason === 'invalid-result-shape',
  );
  await assert.rejects(
    () => runAttempt({ async *stream() { yield { type: 'result', text: '', stop: 'tools' }; } }, dummyProvider, DUMMY_FROZEN, 'k', { signal: new AbortController().signal }),
    (err: unknown) => err instanceof ModelError && err.details?.reason === 'empty-tool-stop',
  );
  await assert.rejects(
    () => runAttempt({ async *stream() { yield { type: 'result', text: 'hi', blocks: [{ type: 'text', text: 'mismatch' }], stop: 'stop' }; } }, dummyProvider, DUMMY_FROZEN, 'k', { signal: new AbortController().signal }),
    (err: unknown) => err instanceof ModelError && err.details?.reason === 'invalid-content-block',
  );
  const usedObs = new AttemptObservation();
  assert.equal(usedObs.start(), true);
  await assert.rejects(
    () => runAttempt({ async *stream() { yield { type: 'result', text: 'ok', stop: 'stop' }; } }, dummyProvider, DUMMY_FROZEN, 'k', { signal: new AbortController().signal }, usedObs),
    (err: unknown) => err instanceof ModelError && err.details?.reason === 'invalid-result-shape',
  );
  const failRec = failedAttempt('invalid-stream', undefined, invalidStreamError('empty-tool-stop'));
  assert.equal(failRec.status, 'failed');
  assert.deepEqual(failRec.error, { code: 'invalid-stream', details: { reason: 'empty-tool-stop' } });

  // 4. End-to-end Session turns() + WatchStream persistence of invalid-stream details.reason
  const badDeltaUrl = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.end(`data: ${JSON.stringify({ choices: [{ index: 0, delta: 'bad-prose-secret-sk-LEAK', finish_reason: 'stop' }] })}\n\ndata: [DONE]\n\n`);
  });

  const dataDir = tempDataDir(t, 'solaris-v016-turns-');
  const srv = await createAgentServer({
    dataDir,
    profiles: [defineProfile({ id: 'p', instructions: 'test', models: { default: 'prov/fast' } })],
    providers: [makeProvider(badDeltaUrl, 'chat-completions')],
    resolveCredential: () => 'sk-secret',
  });
  t.after(() => srv.close());

  const session = await srv.createSession({ sessionId: 'v016-diag', profileId: 'p' });
  const watchEvents: WatchEvent[] = [];
  const ws = session.watch({ conversationId: 'main' });
  const pump = (async () => {
    for await (const ev of ws) watchEvents.push(ev);
  })();

  await session.submit('trigger invalid delta');
  await session.whenIdle();
  await ws.return();
  await pump;

  const turns = session.turns();
  assert.equal(turns.length, 1);
  const failedTurn = turns[0];
  assert.ok(failedTurn !== undefined && failedTurn.status === 'failed');
  assert.equal(failedTurn.code, 'invalid-stream');
  assert.deepEqual(failedTurn.details, { reason: 'invalid-delta' });
  assert.equal(failedTurn.retryable, false);
  assert.equal(JSON.stringify(failedTurn).includes('sk-LEAK'), false);

  const turnFailed = watchEvents.find(e => e.type === 'turn_failed');
  assert.ok(turnFailed !== undefined && turnFailed.type === 'turn_failed');
  assert.equal(turnFailed.code, 'invalid-stream');
  assert.deepEqual(turnFailed.details, { reason: 'invalid-delta' });

  // Verify raw journal record persists details.reason WITHOUT retryable!
  const rawJournal = readFileSync(`${dataDir}/sessions/v016-diag/journal.jsonl`, 'utf8');
  assert.equal(rawJournal.includes('"reason":"invalid-delta"'), true);
  assert.equal(rawJournal.includes('"retryable"'), false);
  assert.equal(rawJournal.includes('sk-LEAK'), false);
  await session.close();

  // 5. Structural L2 architecture hygiene: zero protocol.ts imports in openaiResponses/anthropicMessages; zero imports in sse.ts
  const llmDir = fileURLToPath(new URL('../../src/llm/', import.meta.url));
  const responsesSrc = readFileSync(`${llmDir}openaiResponses.ts`, 'utf8');
  const anthropicSrc = readFileSync(`${llmDir}anthropicMessages.ts`, 'utf8');
  const sseSrc = readFileSync(`${llmDir}sse.ts`, 'utf8');
  assert.equal(/from\s+['"]\.\/protocol(?:\.js)?['"]/.test(responsesSrc), false, 'openaiResponses.ts must not import protocol.ts');
  assert.equal(/from\s+['"]\.\/protocol(?:\.js)?['"]/.test(anthropicSrc), false, 'anthropicMessages.ts must not import protocol.ts');
  assert.equal(/^\s*import\s/m.test(sseSrc), false, 'sse.ts must have zero imports');
});
