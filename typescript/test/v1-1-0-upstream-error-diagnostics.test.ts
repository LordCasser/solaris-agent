/** v1.1.0 Upstream Error Diagnostics & Overflow Parity acceptance suite.
 *
 *  Covers:
 *  - `MAX_UPSTREAM_MESSAGE_BYTES = 4096` and `truncateUtf8Bytes` (UTF-8 codepoint boundary, zero SDK redaction,
 *    512..4096 byte messages preserved intact, >4096 byte CJK/emoji safely truncated).
 *  - End-to-end HTTP 400 `invalid-request` with `{ status: 400, upstream: { type, code, message } }` persisted in
 *    `attempt`/`turn`, exposed identically in live `WatchStream` (`turn_failed`), `Session.turns()`, cold reopened
 *    `openSession().turns()`, and lock-free `SessionInspector.turns()`.
 *  - HTTP 401/403 `model-auth`, HTTP 429 `rate-limit` (+ `Retry-After`), HTTP 502 `transport` (`http-response-5xx` +
 *    `upstream` + `attempt_retry`), HTTP 407 fast-return (zero body read, zero details), plain-text non-2xx vs raw
 *    HTML skip, and invalid UTF-8 prefix handling.
 *  - 2xx non-SSE & SSE error frames with `upstream.{type, code, message}`, `detail` fallback, embedded `401`/`403`/`429`
 *    status, and >4096 byte multi-byte truncation.
 *  - `GENERIC_OVERFLOW_ERROR_TOKENS` parity (`invalid_request` & uppercase `INVALID_REQUEST`), automatic blocking
 *    compaction retry on HTTP 400 `invalid_request` overflow, and strict rejection of numeric `code` values other than
 *    `400`/`413` (including `404`, `422`, and non-integer `400.5`).
 *  - Complete `publicDiagnostics` per-code allowlist, `invalid-stream` mutual exclusion (`status` vs `reason`), and
 *    stripping of unknown keys, out-of-range numbers, and mismatched-code fields. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import {
  createAgentServer,
  createDefaultProtocol,
  defineProfile,
  ModelError,
  type Provider,
  type WatchEvent,
} from '../src/index.js';
import { chatCompletions } from '../src/llm/protocol.js';
import {
  MAX_UPSTREAM_MESSAGE_BYTES,
  publicDiagnostics,
  truncateUtf8Bytes,
} from '../src/llm/transportDiagnostics.js';
import type { ModelRequest } from '../src/llm/types.js';
import { nonSseError, streamError } from '../src/llm/wire.js';

function tempDataDir(t: TestContext, prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

async function serveHttp(
  t: TestContext,
  handler: (req: IncomingMessage, res: ServerResponse) => void,
): Promise<{ readonly baseUrl: string; readonly port: number }> {
  const server = createServer(handler);
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => {
    server.closeAllConnections();
    return new Promise<void>(resolve => server.close(() => resolve()));
  });
  const addr = server.address();
  assert.ok(addr !== null && typeof addr === 'object');
  return { baseUrl: `http://127.0.0.1:${addr.port}/v1`, port: addr.port };
}

function makeChatProvider(baseUrl: string, contextTokens = 16_384, maxOutputTokens = 1024): Provider {
  return {
    id: 'prov',
    type: 'chat-completions',
    baseUrl,
    auth: { scheme: 'bearer', credentialRef: 'API_KEY' },
    models: [{ id: 'fast', contextTokens, maxOutputTokens }],
  };
}

function makeChatReq(baseUrl: string): ModelRequest {
  return {
    provider: makeChatProvider(baseUrl),
    payload: { model: 'fast', messages: [{ role: 'user', content: 'hello' }], maxOutputTokens: 128 },
    secret: 'sk-test',
  };
}

async function expectChatModelError(req: ModelRequest): Promise<ModelError> {
  try {
    for await (const _ of chatCompletions.stream(req, new AbortController().signal)) {
      // drain
    }
  } catch (err) {
    assert.ok(err instanceof ModelError, `expected ModelError, got ${String(err)}`);
    return err;
  }
  assert.fail('expected stream to throw ModelError');
}

function chatSseReply(text: string): string {
  return (
    `data: ${JSON.stringify({ choices: [{ index: 0, delta: { content: text }, finish_reason: null }] })}\n\n`
    + `data: ${JSON.stringify({ choices: [{ index: 0, delta: {}, finish_reason: 'stop' }], usage: { prompt_tokens: 40, completion_tokens: 8 } })}\n\n`
    + 'data: [DONE]\n\n'
  );
}

test('v1.1.0: HTTP 400 invalid-request persists status & unredacted upstream.{type, code, message} across journal, WatchStream, cold reopen, and SessionInspector', async t => {
  const dataDir = tempDataDir(t, 'solaris-v110-http400-');
  const rawUpstreamMessage = 'Invalid schema for function foo: Bearer sk-live-secret-999 https://internal.example.invalid/v1?token=abc';

  const { baseUrl } = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(400, { 'content-type': 'application/json' });
    res.end(JSON.stringify({
      error: {
        type: 'invalid_request_error',
        code: 'invalid_schema',
        message: `  ${rawUpstreamMessage}  \n`,
      },
    }));
  });

  const profile = defineProfile({
    id: 'assistant',
    instructions: 'Be concise.',
    models: { default: 'prov/fast' },
    limits: { modelRetry: { maxAttempts: 2, initialDelayMs: 0, maxDelayMs: 0 } },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [makeChatProvider(baseUrl)],
    resolveCredential: () => 'sk-test',
  });

  const session = await server.createSession({ sessionId: 'sess-400', profileId: 'assistant' });
  const watchEvents: WatchEvent[] = [];
  const ws = session.watch({ conversationId: 'main' });
  const pump = (async () => {
    for await (const ev of ws) watchEvents.push(ev);
  })();

  await session.submit('trigger invalid schema');
  await session.whenIdle();

  await ws.return();
  await pump;

  const expectedDetails = {
    status: 400,
    upstream: {
      type: 'invalid_request_error',
      code: 'invalid_schema',
      message: rawUpstreamMessage,
    },
  };

  // 1. Live Session.turns()
  const liveTurns = session.turns('main');
  assert.equal(liveTurns.length, 1);
  const t0 = liveTurns[0]!;
  assert.equal(t0.status, 'failed');
  if (t0.status === 'failed') {
    assert.equal(t0.code, 'invalid-request');
    assert.equal(t0.retryable, false);
    assert.deepEqual(t0.details, expectedDetails);
  }

  // 2. Live WatchStream turn_failed
  const turnFailed = watchEvents.find(
    (e): e is Extract<WatchEvent, { type: 'turn_failed' }> => e.type === 'turn_failed',
  );
  assert.ok(turnFailed, 'expected turn_failed watch event');
  assert.equal(turnFailed.code, 'invalid-request');
  assert.deepEqual(turnFailed.details, expectedDetails);

  // 3. Journal records: both attempt.error.details and turn.error.details match, and `retryable` is NOT persisted
  const rawJournal = readFileSync(join(dataDir, 'sessions', 'sess-400', 'journal.jsonl'), 'utf8');
  assert.equal(rawJournal.includes('"retryable"'), false, 'retryable must never be persisted');
  const lines = rawJournal.trim().split('\n').map(l => JSON.parse(l) as { changes?: Array<{ id: string; value: Record<string, unknown> }> });
  const allChanges = lines.flatMap(l => l.changes ?? []);
  const failedAttemptChange = allChanges.find(c => c.id.startsWith('attempt:') && c.value.status === 'failed');
  const failedTurnChange = allChanges.find(c => c.id.startsWith('conv:main:turn:') && c.value.status === 'failed');
  assert.ok(failedAttemptChange, 'expected persisted failed attempt');
  assert.ok(failedTurnChange, 'expected persisted failed turn');
  assert.deepEqual((failedAttemptChange.value.error as { details?: unknown }).details, expectedDetails);
  assert.deepEqual((failedTurnChange.value.error as { details?: unknown }).details, expectedDetails);

  // 4. Lock-free SessionInspector.turns()
  const inspector = await server.inspectSession('sess-400');
  const inspTurns = inspector.turns('main');
  assert.equal(inspTurns.length, 1);
  assert.equal(inspTurns[0]!.status, 'failed');
  if (inspTurns[0]!.status === 'failed') {
    assert.equal(inspTurns[0]!.code, 'invalid-request');
    assert.equal(inspTurns[0]!.retryable, false);
    assert.deepEqual(inspTurns[0]!.details, expectedDetails);
  }
  inspector.close();

  await session.close();
  await server.close();

  // 5. Cold reopened Session.turns()
  const server2 = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [makeChatProvider(baseUrl)],
    resolveCredential: () => 'sk-test',
  });
  t.after(() => server2.close());
  const reopened = await server2.openSession('sess-400');
  const coldTurns = reopened.turns('main');
  assert.equal(coldTurns.length, 1);
  assert.equal(coldTurns[0]!.status, 'failed');
  if (coldTurns[0]!.status === 'failed') {
    assert.equal(coldTurns[0]!.code, 'invalid-request');
    assert.equal(coldTurns[0]!.retryable, false);
    assert.deepEqual(coldTurns[0]!.details, expectedDetails);
  }
  await reopened.close();
});

test('v1.1.0: HTTP 401/403 model-auth, 429 rate-limit, 502 transport + attempt_retry, 407 fast-return, plain-text vs HTML & detail fallback', async t => {
  const dataDir = tempDataDir(t, 'solaris-v110-http-statuses-');
  let mode = '';
  let attemptCount = 0;

  const { baseUrl } = await serveHttp(t, (req, res) => {
    req.resume();
    if (mode === '401') {
      res.writeHead(401, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { type: 'authentication_error', code: 'invalid_api_key', message: 'Invalid key sk-bad-123' } }));
    } else if (mode === '403-detail') {
      res.writeHead(403, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ detail: '  Forbidden workspace access  ' }));
    } else if (mode === '429') {
      res.writeHead(429, { 'content-type': 'application/json', 'retry-after': '2' });
      res.end(JSON.stringify({ error: { type: 'rate_limit_error', code: 'rate_limit_error', message: 'slow down' } }));
    } else if (mode === '502-retry-then-ok') {
      attemptCount += 1;
      if (attemptCount === 1) {
        res.writeHead(502, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { type: 'bad_gateway', message: 'upstream overloaded' } }));
      } else {
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        res.end(chatSseReply('recovered after 502'));
      }
    } else if (mode === '502-text') {
      res.writeHead(502, { 'content-type': 'text/plain' });
      res.end('  Bad Gateway: Bearer tok-raw-42  \r\n');
    } else if (mode === '502-doctype') {
      res.writeHead(502, { 'content-type': 'text/html' });
      res.end('  <!DOCTYPE HTML><html><body>502 Bad Gateway</body></html>');
    } else if (mode === '502-html') {
      res.writeHead(502, { 'content-type': 'text/html' });
      res.end('\n <HTML lang="en"><body>502</body></HTML>');
    } else if (mode === '502-invalid-utf8') {
      res.writeHead(502, { 'content-type': 'application/octet-stream' });
      res.end(Buffer.concat([Buffer.from('valid prefix'), Buffer.from([0xff, 0xfe, 0x41])]));
    }
  });

  // HTTP 401 model-auth
  mode = '401';
  const e401 = await expectChatModelError(makeChatReq(baseUrl));
  assert.equal(e401.code, 'model-auth');
  assert.equal(e401.retryable, false);
  assert.deepEqual(e401.details, {
    status: 401,
    upstream: { type: 'authentication_error', code: 'invalid_api_key', message: 'Invalid key sk-bad-123' },
  });

  // HTTP 403 model-auth with `detail` fallback
  mode = '403-detail';
  const e403 = await expectChatModelError(makeChatReq(baseUrl));
  assert.equal(e403.code, 'model-auth');
  assert.deepEqual(e403.details, {
    status: 403,
    upstream: { message: 'Forbidden workspace access' },
  });

  // HTTP 429 rate-limit + Retry-After (duplicate code === type omitted!)
  mode = '429';
  const e429 = await expectChatModelError(makeChatReq(baseUrl));
  assert.equal(e429.code, 'rate-limit');
  assert.equal(e429.retryable, true);
  assert.equal(e429.retryAfterMs, 2000);
  assert.deepEqual(e429.details, {
    status: 429,
    retryAfterMs: 2000,
    upstream: { type: 'rate_limit_error', message: 'slow down' },
  });

  // Plain-text HTTP 502 vs HTML skip vs invalid UTF-8 prefix
  mode = '502-text';
  const e502Text = await expectChatModelError(makeChatReq(baseUrl));
  assert.equal(e502Text.code, 'transport');
  assert.equal(e502Text.details?.transport?.source, 'http-response-5xx');
  assert.equal(e502Text.details?.transport?.status, 502);
  assert.deepEqual(e502Text.details?.upstream, { message: 'Bad Gateway: Bearer tok-raw-42' });

  for (const htmlMode of ['502-doctype', '502-html']) {
    mode = htmlMode;
    const eHtml = await expectChatModelError(makeChatReq(baseUrl));
    assert.equal(eHtml.code, 'transport', htmlMode);
    assert.equal(eHtml.details?.transport?.source, 'http-response-5xx', htmlMode);
    assert.equal(eHtml.details?.transport?.status, 502, htmlMode);
    assert.equal(eHtml.details?.upstream, undefined, htmlMode);
  }

  mode = '502-invalid-utf8';
  const eBin = await expectChatModelError(makeChatReq(baseUrl));
  assert.equal(eBin.code, 'transport');
  assert.deepEqual(eBin.details?.upstream, { message: 'valid prefix' });

  // HTTP 407 proxy fast-return: ZERO body read, ZERO details!
  const { port: proxy407Port } = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(407, { 'content-type': 'application/json', 'proxy-authenticate': 'Basic realm="proxy"' });
    res.end(JSON.stringify({ error: { type: 'proxy_auth_required', message: 'proxy creds required' } }));
  });
  const proxied = createDefaultProtocol({ proxy: { url: `http://127.0.0.1:${proxy407Port}` } });
  let err407: unknown;
  try {
    for await (const _ of proxied.stream(makeChatReq('http://upstream.invalid/v1'), new AbortController().signal)) {
      // drain
    }
  } catch (err) {
    err407 = err;
  }
  assert.ok(err407 instanceof ModelError);
  assert.equal(err407.code, 'invalid-request');
  assert.equal(err407.retryable, false);
  assert.equal(err407.details, undefined);

  // HTTP 502 -> WatchStream `attempt_retry` carries BOTH `transport` and `upstream`, then succeeds on attempt 2!
  mode = '502-retry-then-ok';
  attemptCount = 0;
  const profile = defineProfile({
    id: 'retrier',
    instructions: 'Reply concisely.',
    models: { default: 'prov/fast' },
    limits: { modelRetry: { maxAttempts: 3, initialDelayMs: 0, maxDelayMs: 0 } },
  });
  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [makeChatProvider(baseUrl)],
    resolveCredential: () => 'sk-test',
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'sess-502', profileId: 'retrier' });
  const events: WatchEvent[] = [];
  const ws = session.watch({ conversationId: 'main' });
  const pump = (async () => {
    for await (const ev of ws) events.push(ev);
  })();

  await session.submit('hello retry');
  await session.whenIdle();
  await ws.return();
  await pump;

  assert.equal(attemptCount, 2);
  const retryEv = events.find(
    (e): e is Extract<WatchEvent, { type: 'attempt_retry' }> => e.type === 'attempt_retry',
  );
  assert.ok(retryEv, 'expected attempt_retry event');
  assert.equal(retryEv.code, 'transport');
  assert.equal(retryEv.failedAttempt, 1);
  assert.equal(retryEv.nextAttempt, 2);
  const retryDetails = retryEv.details as {
    transport?: { source?: string; status?: number; elapsedMs?: number };
    upstream?: { type?: string; message?: string };
  } | undefined;
  assert.equal(retryDetails?.transport?.source, 'http-response-5xx');
  assert.equal(retryDetails?.transport?.status, 502);
  assert.equal(typeof retryDetails?.transport?.elapsedMs, 'number');
  assert.deepEqual(retryDetails?.upstream, { type: 'bad_gateway', message: 'upstream overloaded' });

  const turns = session.turns('main');
  assert.equal(turns[0]?.status, 'completed');
  await session.close();
});

test('v1.1.0: 2xx non-SSE & SSE error frames preserve 512..4096 B intact, truncate >4096 B multi-byte safely at UTF-8 codepoint boundary, and carry embedded status', () => {
  const started = Date.now();

  // 1. Message between 512 and 4096 bytes (~1500 bytes, with CJK, emoji, Bearer/sk- secrets) preserved intact!
  const midRangeMsg = `Bearer sk-live-secret-999 https://api.internal/v1 ${'中文😀'.repeat(180)}`;
  const midRangeBytes = Buffer.byteLength(midRangeMsg, 'utf8');
  assert.ok(midRangeBytes > 512 && midRangeBytes < MAX_UPSTREAM_MESSAGE_BYTES, `midRangeBytes=${midRangeBytes}`);

  const nonSseMid = nonSseError(
    200,
    Buffer.from(JSON.stringify({ error: { type: 'api_error', code: 'budget_exhausted', message: midRangeMsg } })),
    false,
    started,
    midRangeBytes + 64,
  );
  assert.equal(nonSseMid.code, 'model-error');
  assert.deepEqual(nonSseMid.details, {
    upstream: { type: 'api_error', code: 'budget_exhausted', message: midRangeMsg },
  });
  assert.deepEqual(publicDiagnostics('model-error', nonSseMid.details), {
    upstream: { type: 'api_error', code: 'budget_exhausted', message: midRangeMsg },
  });

  const sseMid = streamError({ type: 'api_error', message: midRangeMsg }, started, 2048);
  assert.equal(sseMid.code, 'model-error');
  assert.equal(sseMid.details?.upstream?.message, midRangeMsg);
  assert.equal(sseMid.details?.upstream?.truncated, undefined);

  // 2. > 4096 UTF-8 bytes CJK & emoji truncated safely at UTF-8 codepoint boundary (<= 4096 B, valid UTF-8, unredacted)
  const overEmoji = 'Bearer sk-raw-1 ' + '😀'.repeat(1030);
  assert.ok(Buffer.byteLength(overEmoji, 'utf8') > MAX_UPSTREAM_MESSAGE_BYTES);
  const sseOverEmoji = streamError({ type: 'api_error', message: overEmoji }, started, 5000);
  assert.equal(sseOverEmoji.code, 'model-error');
  assert.equal(sseOverEmoji.details?.upstream?.truncated, true);
  const cutEmoji = sseOverEmoji.details?.upstream?.message ?? '';
  assert.ok(cutEmoji.startsWith('Bearer sk-raw-1 '), 'must NOT redact Bearer/sk- prefix');
  assert.ok(Buffer.byteLength(cutEmoji, 'utf8') <= MAX_UPSTREAM_MESSAGE_BYTES);
  assert.ok(Buffer.byteLength(cutEmoji, 'utf8') >= MAX_UPSTREAM_MESSAGE_BYTES - 3);
  assert.equal(Buffer.from(cutEmoji, 'utf8').toString('utf8'), cutEmoji, 'must be valid UTF-8 with no broken surrogate');

  const overCjk = '汉'.repeat(1400); // 4200 bytes
  const nonSseOverCjk = nonSseError(
    200,
    Buffer.from(JSON.stringify({ error: { type: 'invalid_request_error', detail: overCjk } })),
    false,
    started,
    4300,
  );
  assert.equal(nonSseOverCjk.code, 'invalid-request');
  assert.equal(nonSseOverCjk.details?.upstream?.truncated, true);
  assert.equal(nonSseOverCjk.details?.upstream?.message, '汉'.repeat(1365)); // 4095 bytes
  assert.equal(Buffer.byteLength(nonSseOverCjk.details?.upstream?.message ?? '', 'utf8'), 4095);

  // publicDiagnostics strips wire-only `truncated` and retains bounded message
  const pubOver = publicDiagnostics('invalid-request', nonSseOverCjk.details);
  assert.deepEqual(pubOver, {
    upstream: { type: 'invalid_request_error', message: '汉'.repeat(1365) },
  });

  // 3. Embedded 401/403/429 status on 2xx non-SSE & SSE error frames attaches `status: embedded` + `upstream`
  for (const [embeddedCode, expectedErrCode] of [
    [401, 'model-auth'],
    [403, 'model-auth'],
    [429, 'rate-limit'],
  ] as const) {
    const nonSseEmb = nonSseError(
      200,
      Buffer.from(JSON.stringify({ error: { code: embeddedCode, message: `embedded ${embeddedCode}` } })),
      false,
      started,
      100,
    );
    assert.equal(nonSseEmb.code, expectedErrCode);
    assert.deepEqual(nonSseEmb.details, {
      status: embeddedCode,
      upstream: { message: `embedded ${embeddedCode}` },
    });

    const sseEmb = streamError({ code: String(embeddedCode), detail: `sse ${embeddedCode}` }, started, 100);
    assert.equal(sseEmb.code, expectedErrCode);
    assert.deepEqual(sseEmb.details, {
      status: embeddedCode,
      upstream: { message: `sse ${embeddedCode}` },
    });
  }
});

test('v1.1.0: GENERIC_OVERFLOW_ERROR_TOKENS parity (invalid_request / INVALID_REQUEST), numeric code rejection, and automatic blocking compaction retry', async t => {
  const dataDir = tempDataDir(t, 'solaris-v110-overflow-');
  const started = Date.now();

  // 1. Unit checks: lowercase & uppercase `invalid_request` match; numeric 404 / 422 / 400.5 rejected; numeric 400 / 413 accepted
  for (const token of ['invalid_request', 'INVALID_REQUEST', 'Invalid_Request']) {
    const sseHit = streamError(
      { type: token, message: 'prompt is too long: 150000 tokens > 128000 maximum' },
      started,
      100,
    );
    assert.equal(sseHit.code, 'context-overflow', token);
    assert.deepEqual(sseHit.details, {
      upstream: { type: token, message: 'prompt is too long: 150000 tokens > 128000 maximum' },
    }, token);
  }

  for (const okNumeric of [400, 413]) {
    const okErr = streamError(
      { code: okNumeric, type: 'invalid_request', message: 'prompt is too long: 150000 tokens > 128000 maximum' },
      started,
      100,
    );
    assert.equal(okErr.code, 'context-overflow', `numeric ${okNumeric} must be accepted`);
  }

  for (const badNumeric of [404, 422, 400.5]) {
    const rejSse = streamError(
      { code: badNumeric, type: 'invalid_request', message: 'prompt is too long: 150000 tokens > 128000 maximum' },
      started,
      100,
    );
    assert.notEqual(rejSse.code, 'context-overflow', `numeric ${badNumeric} must be rejected`);
    assert.equal(rejSse.code, 'model-error', `numeric ${badNumeric} falls back to model-error on SSE`);
  }

  // 2. Real HTTP 400 with `type: 'invalid_request'` triggers automatic blocking compaction and recovers!
  let turn2OverflowInjected = false;
  let compactionHandled = false;
  let mainCalls = 0;

  const { baseUrl } = await serveHttp(t, (req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', c => chunks.push(Buffer.from(c)));
    req.on('end', () => {
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as {
        messages: Array<{ role: string; content: string }>;
        response_format?: { json_schema?: { name?: string } };
      };
      const isCompaction = body.response_format?.json_schema?.name === 'compaction';
      if (isCompaction) {
        compactionHandled = true;
        const prompt = body.messages.at(-1)?.content ?? '';
        const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
        const reply = JSON.stringify({
          spans: [{
            action: 'compact',
            startUnitId: units[0] ?? 'u_1',
            endUnitId: units.at(-1) ?? 'u_1',
            summary: 'Compacted prior context.',
            preservedRefs: null,
          }],
        });
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        res.end(chatSseReply(reply));
        return;
      }

      mainCalls += 1;
      if (mainCalls === 1) {
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        res.end(chatSseReply('first turn ok'));
        return;
      }
      if (mainCalls === 2 && !turn2OverflowInjected) {
        turn2OverflowInjected = true;
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          error: {
            type: 'INVALID_REQUEST',
            message: 'prompt is too long: 150000 tokens > 128000 maximum',
          },
        }));
        return;
      }
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end(chatSseReply('second turn succeeded after blocking compaction'));
    });
  });

  // Also check HTTP 400 with `code: 404` & `code: 422` directly against HTTP server
  const { baseUrl: rejectBaseUrl } = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(400, { 'content-type': 'application/json' });
    res.end(JSON.stringify({
      error: {
        code: 422,
        type: 'invalid_request',
        message: 'prompt is too long: 150000 tokens > 128000 maximum',
      },
    }));
  });
  const e422 = await expectChatModelError(makeChatReq(rejectBaseUrl));
  assert.equal(e422.code, 'invalid-request');
  assert.deepEqual(e422.details, {
    status: 400,
    upstream: { type: 'invalid_request', message: 'prompt is too long: 150000 tokens > 128000 maximum' },
  });

  const profile = defineProfile({
    id: 'compactor',
    instructions: 'Be concise.',
    models: { default: 'prov/fast' },
    context: {
      compaction: {
        backgroundTriggerRatio: 0.95,
        blockingLimitRatio: 0.99,
      },
    },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [makeChatProvider(baseUrl, 128_000, 1024)],
    resolveCredential: () => 'sk-test',
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'sess-overflow', profileId: 'compactor' });
  const watchEvents: WatchEvent[] = [];
  const ws = session.watch({ conversationId: 'main' });
  const pump = (async () => {
    for await (const ev of ws) watchEvents.push(ev);
  })();

  await session.submit('seed history ' + 'X'.repeat(500));
  await session.whenIdle();
  assert.equal(compactionHandled, false);

  await session.submit('trigger upstream INVALID_REQUEST overflow');
  await session.whenIdle();

  await ws.return();
  await pump;

  assert.equal(turn2OverflowInjected, true);
  assert.equal(compactionHandled, true, 'HTTP 400 INVALID_REQUEST overflow must trigger automatic blocking compaction');
  assert.ok(
    watchEvents.some(e => e.type === 'compaction_started' && e.trigger === 'blocking'),
    'expected blocking compaction_started event',
  );
  assert.ok(
    watchEvents.some(e => e.type === 'compaction_settled' && e.trigger === 'blocking' && e.status === 'committed'),
    'expected blocking compaction_settled committed event',
  );
  const turns = session.turns('main');
  assert.equal(turns.length, 2);
  assert.equal(turns[1]?.status, 'completed');
  if (turns[1]?.status === 'completed') {
    assert.equal(turns[1].output, 'second turn succeeded after blocking compaction');
  }

  // Verify the overflow attempt persisted `{ status: 400, upstream: { type: 'INVALID_REQUEST', message: ... } }`
  const rawJournal = readFileSync(join(dataDir, 'sessions', 'sess-overflow', 'journal.jsonl'), 'utf8');
  const allChanges = rawJournal
    .trim()
    .split('\n')
    .flatMap(l => (JSON.parse(l) as { changes?: Array<{ id: string; value: Record<string, unknown> }> }).changes ?? []);
  const overflowAttempt = allChanges.find(
    c => c.id.startsWith('attempt:')
      && c.value.status === 'failed'
      && (c.value.error as { code?: string })?.code === 'context-overflow',
  );
  assert.ok(overflowAttempt, 'expected failed context-overflow attempt recorded before blocking compaction');
  assert.deepEqual((overflowAttempt.value.error as { details?: unknown }).details, {
    status: 400,
    upstream: {
      type: 'INVALID_REQUEST',
      message: 'prompt is too long: 150000 tokens > 128000 maximum',
    },
  });

  await session.close();
});

test('v1.1.0: truncateUtf8Bytes & publicDiagnostics allowlist, mutual exclusion, and stripping invariants', () => {
  assert.equal(MAX_UPSTREAM_MESSAGE_BYTES, 4096);

  // truncateUtf8Bytes direct checks
  assert.equal(truncateUtf8Bytes('   \t\r\n  ', 4096), undefined);
  assert.equal(truncateUtf8Bytes('  Bearer sk-123  ', 4096), 'Bearer sk-123');
  const exact4096 = '😀'.repeat(1024);
  assert.equal(truncateUtf8Bytes(exact4096, 4096), exact4096);
  const over4096 = 'x' + '😀'.repeat(1024); // 4097 bytes
  const cut = truncateUtf8Bytes(over4096, 4096);
  assert.equal(cut, 'x' + '😀'.repeat(1023));
  assert.equal(Buffer.byteLength(cut!, 'utf8'), 4093);
  assert.equal(truncateUtf8Bytes('😀', 2), undefined);

  // transport: requires valid transport object; optionally attaches upstream; rejects upstream-only
  assert.equal(
    publicDiagnostics('transport', { upstream: { type: 'bad_gateway', message: 'oops' } }),
    undefined,
  );
  assert.deepEqual(
    publicDiagnostics('transport', {
      transport: { source: 'http-response-5xx', elapsedMs: 50, status: 502 },
      upstream: { type: 'bad_gateway', code: 'gw_502', message: '  upstream down  ', truncated: true, extra: 1 },
      unknown: 'drop',
    }),
    {
      transport: { source: 'http-response-5xx', elapsedMs: 50, status: 502 },
      upstream: { type: 'bad_gateway', code: 'gw_502', message: 'upstream down' },
    },
  );

  // rate-limit
  assert.deepEqual(
    publicDiagnostics('rate-limit', {
      status: 429,
      retryAfterMs: 1500,
      upstream: { type: 'rate_limit_error', message: 'slow down' },
      bogus: true,
    }),
    { status: 429, retryAfterMs: 1500, upstream: { type: 'rate_limit_error', message: 'slow down' } },
  );
  assert.deepEqual(
    publicDiagnostics('rate-limit', { status: 400, retryAfterMs: 300_001, upstream: { message: 'only msg' } }),
    { upstream: { message: 'only msg' } },
  );

  // model-error: status 200..=599 + upstream
  assert.deepEqual(
    publicDiagnostics('model-error', { status: 500, upstream: { type: 'api_error', message: 'err' }, extra: 1 }),
    { status: 500, upstream: { type: 'api_error', message: 'err' } },
  );
  assert.equal(publicDiagnostics('model-error', { status: 199 }), undefined);
  assert.equal(publicDiagnostics('model-error', { status: 600 }), undefined);

  // invalid-request: status 400..=499 + upstream
  assert.deepEqual(
    publicDiagnostics('invalid-request', { status: 422, upstream: { code: 'bad_param', message: 'bad' }, extra: 'no' }),
    { status: 422, upstream: { code: 'bad_param', message: 'bad' } },
  );
  assert.equal(publicDiagnostics('invalid-request', { status: 500 }), undefined);
  assert.equal(publicDiagnostics('invalid-request', { status: 399 }), undefined);

  // model-auth: status 401 | 403 + upstream
  assert.deepEqual(
    publicDiagnostics('model-auth', { status: 401, upstream: { type: 'authentication_error', message: 'bad key' } }),
    { status: 401, upstream: { type: 'authentication_error', message: 'bad key' } },
  );
  assert.deepEqual(publicDiagnostics('model-auth', { status: 403 }), { status: 403 });
  assert.equal(publicDiagnostics('model-auth', { status: 400 }), undefined);
  assert.equal(publicDiagnostics('model-auth', { status: 404 }), undefined);

  // context-overflow: status 400 | 413 + upstream
  assert.deepEqual(
    publicDiagnostics('context-overflow', { status: 413, upstream: { message: 'too big' }, retryAfterMs: 1000 }),
    { status: 413, upstream: { message: 'too big' } },
  );
  assert.equal(publicDiagnostics('context-overflow', { status: 429 }), undefined);
  assert.equal(publicDiagnostics('context-overflow', { status: 503 }), undefined);

  // invalid-stream: strict mutual exclusion (`status` 200..=299 + optional `code`/`upstream` strips `reason`; `reason` strips `status`/`code`/`upstream`)
  assert.deepEqual(
    publicDiagnostics('invalid-stream', {
      status: 200,
      code: 'BAD_GW',
      upstream: { type: 'gw_err', message: 'unexpected json' },
      reason: 'invalid-delta',
      extra: 'drop',
    }),
    {
      status: 200,
      code: 'BAD_GW',
      upstream: { type: 'gw_err', message: 'unexpected json' },
    },
  );
  assert.deepEqual(
    publicDiagnostics('invalid-stream', {
      status: 500, // out of 200..=299 -> falls through to reason branch and strips status/code/upstream!
      code: 'IGNORED',
      upstream: { message: 'IGNORED' },
      reason: 'invalid-delta',
    }),
    { reason: 'invalid-delta' },
  );
  assert.equal(
    publicDiagnostics('invalid-stream', { reason: 'arbitrary-prose', upstream: { message: 'ignored' } }),
    undefined,
  );
});
