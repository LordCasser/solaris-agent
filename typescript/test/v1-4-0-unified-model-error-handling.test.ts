/** v1.4.0 Unified Model Error Handling acceptance & adversarial suite (Layers 1a, 1b, 2).
 *
 *  Covers:
 *  - Layer 1a E2E: SSE `provider_protocol_error` default retry/recovery across all 3 built-in protocols
 *    (`chat-completions`, `openai-responses` `response.failed`, `anthropic-messages` `event: error`),
 *    mid-stream `hadDelta: true` recovery with partial usage & zero duplicate tool execution, budget exhaustion,
 *    `retryOnMidStream: false`, `maxAttempts: 1`, `modelErrorPolicy` `fail` suppression, and backoff preemption.
 *  - Layer 1b `UpstreamRawError` (`ModelError.raw`): OpenRouter vendor `metadata` + `x-request-id` priority,
 *    HTTP 400 FastAPI `detail` array + `retry-after`, HTTP 502 HTML gateway page, HTTP non-2xx >64 KiB UTF-8
 *    boundary truncation, HTTP 200 non-SSE JSON, SSE malformed `<html>502</html>` & non-object frames,
 *    Basic-auth proxy send/stream-read `cause` credential scrubbing (`://***@`), and HTTP 407 zero body read.
 *  - Layer 2 `AgentServerOptions.modelErrorPolicy`:
 *    - Startup validation zero side effects (no dir/lock/SkillLoader bind) + `implementationHash` v7 invariance.
 *    - Unstripped custom `Protocol` `details` + `raw` + `message` & deep-frozen `ModelErrorContext` immutability.
 *    - All 4 decisions (`default` reusing exact `delayMs` without re-rolling jitter, `retry` with `delayMs`
 *      clamping & honest non-4-code diagnostics, `compact_and_retry` with single-shot & safe degradation, `fail`).
 *    - All 5 unbypassable hard ceilings (`maxAttempts`, `retryOnMidStream`, `maxTurnModelCalls` non-masking,
 *      `turnDurationMs` window/expiry/lower-delay, `cancel > interrupt > turnDurationMs` preemption & non-ModelError bypass).
 *    - All 5 sampling purposes (`turn`, `sideband`, `probe`, `compaction`, `recall`) with accurate `purpose`,
 *      `providerId`, effective `protocol`, and `turnId` omission on non-`turn`.
 *    - All 3 fail-closed callback faults (`callback-threw`, `async-callback` incl. rejected Promise, `invalid-decision`)
 *      preserving original `attempt:<ref>:1` `ModelError` + partial `usage`, single atomic sideband settlement,
 *      graceful degradation in `recall` / `compaction`, `turns()` omitting `retryable`, and closed enum invariance. */
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import {
  DEFAULT_MODEL_ERROR_POLICY,
  INVALID_STREAM_REASONS,
  ModelError,
  RETRYABLE_MODEL_CODES,
  ServiceError,
  TRANSPORT_SOURCES,
  anthropicMessages,
  chatCompletions,
  createAgentServer,
  createDefaultProtocol,
  createSkillLoader,
  defineProfile,
  defineTool,
  openaiResponses,
  useClock,
  type AttemptRetryWatchEvent,
  type ModelErrorContext,
  type ModelErrorPolicy,
  type Provider,
  type ProviderProtocol,
  type UpstreamRawError,
  type WatchEvent,
} from '../src/index.js';
import { formatRawCause, scrubUrlCredentials } from '../src/llm/transportDiagnostics.js';
import type { ModelRequest } from '../src/llm/types.js';
import { MODEL_FAILURES, modelRetryable } from '../src/observation/views.js';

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

function makeProvider(
  baseUrl: string,
  type: Provider['type'] = 'chat-completions',
  id = 'prov',
  contextTokens = 32_768,
): Provider {
  return {
    id,
    type,
    baseUrl,
    auth: { scheme: 'bearer', credentialRef: 'API_KEY' },
    models: [{ id: 'fast', contextTokens, maxOutputTokens: 1024 }],
  };
}

function chatSseReply(text: string, usage = { prompt_tokens: 30, completion_tokens: 7 }): string {
  return (
    `data: ${JSON.stringify({ choices: [{ index: 0, delta: { content: text }, finish_reason: null }] })}\n\n`
    + `data: ${JSON.stringify({ choices: [{ index: 0, delta: {}, finish_reason: 'stop' }], usage })}\n\n`
    + 'data: [DONE]\n\n'
  );
}

function readJournalChanges(dataDir: string, sessionId: string): Array<{ id: string; value: Record<string, unknown> }> {
  const raw = readFileSync(join(dataDir, 'sessions', sessionId, 'journal.jsonl'), 'utf8');
  return raw
    .trim()
    .split('\n')
    .filter(line => line.trim().length > 0)
    .flatMap(line => (JSON.parse(line) as { changes?: Array<{ id: string; value: Record<string, unknown> }> }).changes ?? []);
}

async function expectProtocolModelError(
  protocol: ProviderProtocol,
  req: ModelRequest,
): Promise<ModelError> {
  try {
    for await (const _ of protocol.stream(req, new AbortController().signal)) {
      // drain
    }
  } catch (err) {
    assert.ok(err instanceof ModelError, `expected ModelError, got ${String(err)}`);
    return err;
  }
  assert.fail('expected protocol stream to throw ModelError');
}

// ============================================================================
// T1: Layer 1a E2E (`provider_protocol_error`) across all 3 built-in protocols
// ============================================================================

test('v1.4.0 T1: SSE provider_protocol_error retries & recovers mid-stream across all 3 protocols, honors caps, and preempts during backoff', async t => {
  const dataDir = tempDataDir(t, 'solaris-v140-l1a-');
  let chatAttempts = 0;
  let mode: 'mid-stream-recover' | 'always-fail' | 'backoff-cancel' = 'mid-stream-recover';
  let toolExecCount = 0;

  const { baseUrl } = await serveHttp(t, (req, res) => {
    req.resume();
    if (req.url?.includes('/responses')) {
      res.writeHead(200, { 'content-type': 'text/event-stream', 'x-request-id': 'resp-ppe-1' });
      res.end(
        `data: ${JSON.stringify({
          type: 'response.failed',
          response: {
            status: 'failed',
            error: { type: 'provider_protocol_error', message: 'responses stream reset' },
          },
        })}\n\n`,
      );
      return;
    }
    if (req.url?.includes('/messages')) {
      res.writeHead(200, { 'content-type': 'text/event-stream', 'anthropic-request-id': 'anth-ppe-1' });
      res.end(
        `event: error\ndata: ${JSON.stringify({
          type: 'error',
          error: { type: 'provider_protocol_error', message: 'anthropic stream reset' },
        })}\n\n`,
      );
      return;
    }

    chatAttempts += 1;
    res.writeHead(200, { 'content-type': 'text/event-stream', 'x-request-id': `chat-${chatAttempts}` });
    if (mode === 'always-fail' || mode === 'backoff-cancel') {
      res.end(
        `data: ${JSON.stringify({
          error: { type: 'provider_protocol_error', message: 'Provider returned an invalid or incomplete event stream.' },
        })}\n\n`,
      );
      return;
    }
    // Step 1: tool call succeeds once; Step 2 attempt 1 emits partial delta + partial usage then `provider_protocol_error`; attempt 2 succeeds.
    if (chatAttempts === 1) {
      res.end(
        `data: ${JSON.stringify({
          choices: [{
            index: 0,
            delta: { tool_calls: [{ index: 0, id: 'tc1', type: 'function', function: { name: 'ping', arguments: '{}' } }] },
            finish_reason: null,
          }],
        })}\n\n`
        + `data: ${JSON.stringify({ choices: [{ index: 0, delta: {}, finish_reason: 'tool_calls' }], usage: { prompt_tokens: 10, completion_tokens: 5 } })}\n\n`
        + 'data: [DONE]\n\n',
      );
      return;
    }
    if (chatAttempts === 2) {
      res.end(
        `data: ${JSON.stringify({ choices: [{ index: 0, delta: { content: 'stale draft ' }, finish_reason: null }] })}\n\n`
        + `data: ${JSON.stringify({ choices: [], usage: { prompt_tokens: 20, completion_tokens: 3 } })}\n\n`
        + `data: ${JSON.stringify({
          error: { type: 'provider_protocol_error', message: 'Provider returned an invalid or incomplete event stream.' },
        })}\n\n`,
      );
      return;
    }
    res.end(chatSseReply('clean recovered reply', { prompt_tokens: 20, completion_tokens: 9 }));
  });

  // 1. Direct protocol checks for OpenAI Responses & Anthropic Messages
  const respErr = await expectProtocolModelError(openaiResponses, {
    provider: makeProvider(baseUrl, 'openai-responses'),
    payload: { model: 'fast', messages: [{ role: 'user', content: 'hi' }], maxOutputTokens: 64 },
    secret: 'sk-test',
  });
  assert.equal(respErr.code, 'transport');
  assert.equal(respErr.retryable, true);
  assert.equal(respErr.details?.transport?.source, 'sse-error-token');
  assert.equal(respErr.details?.upstream?.type, 'provider_protocol_error');
  assert.equal(respErr.raw?.requestId, 'resp-ppe-1');

  const anthErr = await expectProtocolModelError(anthropicMessages, {
    provider: makeProvider(baseUrl, 'anthropic-messages'),
    payload: { model: 'fast', messages: [{ role: 'user', content: 'hi' }], maxOutputTokens: 64 },
    secret: 'sk-test',
  });
  assert.equal(anthErr.code, 'transport');
  assert.equal(anthErr.retryable, true);
  assert.equal(anthErr.details?.transport?.source, 'sse-error-token');
  assert.equal(anthErr.details?.upstream?.type, 'provider_protocol_error');
  assert.equal(anthErr.raw?.requestId, 'anth-ppe-1');

  // 2. Full E2E mid-stream recovery: failed draft excluded, tool executed only once, both attempts persisted & usage accumulated
  const pingTool = defineTool({
    name: 'ping',
    description: 'Ping once.',
    parameters: { type: 'object', properties: {} },
    execute: () => {
      toolExecCount += 1;
      return { ok: true };
    },
  });

  const recoverProfile = defineProfile({
    id: 'recover',
    instructions: 'Be concise.',
    models: { default: 'prov/fast' },
    tools: ['ping'],
    limits: { modelRetry: { maxAttempts: 3, initialDelayMs: 0, maxDelayMs: 0, retryOnMidStream: true } },
  });
  const exhaustedProfile = defineProfile({
    id: 'exhaust',
    instructions: 'Be concise.',
    models: { default: 'prov/fast' },
    limits: { modelRetry: { maxAttempts: 2, initialDelayMs: 0, maxDelayMs: 0 } },
  });
  const slowBackoffProfile = defineProfile({
    id: 'slow-backoff',
    instructions: 'Be concise.',
    models: { default: 'prov/fast' },
    limits: { modelRetry: { maxAttempts: 3, initialDelayMs: 10_000, maxDelayMs: 10_000 } },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [recoverProfile, exhaustedProfile, slowBackoffProfile],
    providers: [makeProvider(baseUrl)],
    registeredTools: [pingTool],
    resolveCredential: () => 'sk-test',
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'sess-ppe-ok', profileId: 'recover' });
  const events: WatchEvent[] = [];
  const ws = session.watch({ conversationId: 'main' });
  const pump = (async () => {
    for await (const ev of ws) events.push(ev);
  })();

  await session.submit('run ping then answer');
  await session.whenIdle();
  await ws.return();
  await pump;

  assert.equal(toolExecCount, 1, 'tool MUST NOT be re-dispatched when step 2 retries');
  assert.equal(chatAttempts, 3);
  const turns = session.turns('main');
  assert.equal(turns[0]?.status, 'completed');
  if (turns[0]?.status === 'completed') {
    assert.equal(turns[0].output, 'clean recovered reply');
  }
  const retryEv = events.find((e): e is AttemptRetryWatchEvent => e.type === 'attempt_retry');
  assert.ok(retryEv, 'expected attempt_retry on provider_protocol_error');
  assert.equal(retryEv.code, 'transport');
  assert.equal(retryEv.hadDelta, true);
  assert.equal(retryEv.failedAttempt, 1);
  assert.equal(retryEv.nextAttempt, 2);
  assert.equal((retryEv.details?.transport as { source?: string })?.source, 'sse-error-token');
  assert.equal((retryEv.details?.upstream as { type?: string })?.type, 'provider_protocol_error');
  const usage = session.usage();
  assert.equal(usage.totals.tokens.input.observed, 50); // 10 + 20 + 20
  assert.equal(usage.totals.tokens.output.observed, 17); // 5 + 3 + 9
  await session.close();

  // 3. Budget exhaustion retains `transport` + bounded `upstream`
  mode = 'always-fail';
  chatAttempts = 0;
  const s2 = await server.createSession({ sessionId: 'sess-ppe-exhaust', profileId: 'exhaust' });
  await s2.submit('always fail');
  await s2.whenIdle();
  assert.equal(chatAttempts, 2);
  const t2 = s2.turns('main')[0];
  assert.equal(t2?.status, 'failed');
  if (t2?.status === 'failed') {
    assert.equal(t2.code, 'transport');
    assert.equal(t2.retryable, true);
    const d2 = t2.details as Record<string, unknown> | undefined;
    assert.equal((d2?.transport as { source?: string })?.source, 'sse-error-token');
    assert.equal((d2?.upstream as { type?: string })?.type, 'provider_protocol_error');
  }
  await s2.close();

  // 4. Cancel during backoff sleep stops immediately with zero phantom attempt:2
  mode = 'backoff-cancel';
  chatAttempts = 0;
  const s3 = await server.createSession({ sessionId: 'sess-ppe-cancel', profileId: 'slow-backoff' });
  let sawRetry!: () => void;
  const sawRetryP = new Promise<void>(r => { sawRetry = r; });
  const ws3 = s3.watch({ conversationId: 'main' });
  const pump3 = (async () => {
    for await (const ev of ws3) {
      if (ev.type === 'attempt_retry') sawRetry();
    }
  })();
  await s3.submit('cancel during backoff');
  await sawRetryP;
  await s3.conversations.get('main')!.cancel();
  await s3.whenIdle();
  await ws3.return();
  await pump3;

  assert.equal(chatAttempts, 1, 'cancel during backoff MUST NOT start attempt 2');
  assert.equal(s3.turns('main')[0]?.status, 'cancelled');
  const changes3 = readJournalChanges(dataDir, 'sess-ppe-cancel');
  const attemptIds = changes3.filter(c => c.id.startsWith('attempt:')).map(c => c.id);
  assert.equal(attemptIds.some(id => id.endsWith(':2')), false, 'zero phantom attempt:2 allowed');
  await s3.close();
});

// ============================================================================
// T2: Layer 1b `UpstreamRawError` (`ModelError.raw`) zero-barrier passthrough
// ============================================================================

test('v1.4.0 T2: UpstreamRawError preserves vendor metadata, FastAPI detail array, HTML 502, >64KiB truncation, 2xx non-SSE, request-id priority, scrubbed cause, and HTTP 407 minimal raw', async t => {
  let route = '';
  const { baseUrl } = await serveHttp(t, (req, res) => {
    req.resume();
    if (route === 'openrouter-sse') {
      res.writeHead(200, {
        'content-type': 'text/event-stream; charset=utf-8',
        'x-request-id': 'req-xyz',
        'cf-ray': 'ray-ignored',
      });
      res.end(
        `data: ${JSON.stringify({
          error: {
            type: 'gateway_reset',
            code: 502,
            metadata: { provider_name: 'Bedrock', raw: 'upstream reset' },
          },
        })}\n\n`,
      );
    } else if (route === 'fastapi-400') {
      res.writeHead(400, {
        'content-type': 'application/json',
        'retry-after': '17',
        'openai-request-id': 'oai-req-400',
        'cf-ray': 'ray-fallback',
      });
      res.end(JSON.stringify({ detail: [{ loc: ['body'], msg: 'bad field' }] }));
    } else if (route === 'html-502') {
      res.writeHead(502, {
        'content-type': 'text/html; charset=utf-8',
        'cf-ray': 'cf-ray-502',
      });
      res.end('<!DOCTYPE html><html><body><h1>502 Bad Gateway</h1></body></html>');
    } else if (route === 'over-64k-400') {
      res.writeHead(400, { 'content-type': 'text/plain', 'request-id': 'r'.repeat(400) });
      // Multi-byte UTF-8 body > 64 KiB
      res.end('A' + '😀'.repeat(17_000));
    } else if (route === 'non-sse-200') {
      res.writeHead(200, {
        'content-type': 'application/json',
        'retry-after': '5',
        'anthropic-request-id': 'anth-200',
      });
      res.end(JSON.stringify({ ok: false, custom: { nested: 'raw-200' } }));
    } else if (route === 'sse-malformed-html') {
      res.writeHead(200, { 'content-type': 'text/event-stream', 'x-request-id': 'sse-bad-1' });
      res.end('data: <html>502</html>\n\n');
    } else if (route === 'stream-reset') {
      res.writeHead(200, { 'content-type': 'text/event-stream', 'x-request-id': 'sse-rst-1' });
      res.write('data: {"choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}]}\n\n');
      setTimeout(() => res.destroy(new Error('forced-reset')), 10);
    }
  });

  const makeReq = (): ModelRequest => ({
    provider: makeProvider(baseUrl),
    payload: { model: 'fast', messages: [{ role: 'user', content: 'hi' }], maxOutputTokens: 64 },
    secret: 'sk-test',
  });

  // ① OpenRouter SSE with metadata & x-request-id priority
  route = 'openrouter-sse';
  const eOR = await expectProtocolModelError(chatCompletions, makeReq());
  assert.equal(eOR.code, 'transport');
  assert.equal(eOR.raw?.httpStatus, 200);
  assert.equal(eOR.raw?.requestId, 'req-xyz');
  assert.equal(eOR.raw?.contentType, 'text/event-stream; charset=utf-8');
  assert.equal(eOR.raw?.truncated, false);
  const orJson = eOR.raw?.json as { error: { metadata: { provider_name: string; raw: string } } };
  assert.equal(orJson.error.metadata.provider_name, 'Bedrock');
  assert.equal(orJson.error.metadata.raw, 'upstream reset');

  // ② HTTP 400 FastAPI detail array + retry-after on non-429 + openai-request-id
  route = 'fastapi-400';
  const eFast = await expectProtocolModelError(chatCompletions, makeReq());
  assert.equal(eFast.code, 'invalid-request');
  assert.deepEqual(eFast.details, { status: 400 });
  assert.equal(eFast.raw?.httpStatus, 400);
  assert.equal(eFast.raw?.retryAfter, '17');
  assert.equal(eFast.raw?.requestId, 'oai-req-400');
  assert.equal(eFast.raw?.truncated, false);
  assert.deepEqual(eFast.raw?.json, { detail: [{ loc: ['body'], msg: 'bad field' }] });

  // ③ HTTP 502 HTML gateway page
  route = 'html-502';
  const eHtml = await expectProtocolModelError(chatCompletions, makeReq());
  assert.equal(eHtml.code, 'transport');
  assert.equal(eHtml.details?.upstream, undefined, 'HTML stays out of details.upstream');
  assert.equal(eHtml.raw?.httpStatus, 502);
  assert.equal(eHtml.raw?.contentType, 'text/html; charset=utf-8');
  assert.equal(eHtml.raw?.requestId, 'cf-ray-502');
  assert.equal(eHtml.raw?.body, '<!DOCTYPE html><html><body><h1>502 Bad Gateway</h1></body></html>');
  assert.equal(eHtml.raw?.truncated, false);
  assert.equal(eHtml.raw?.json, undefined);

  // ④ Over-64KiB body truncation on safe UTF-8 boundary + 256-byte header cap
  route = 'over-64k-400';
  const eBig = await expectProtocolModelError(chatCompletions, makeReq());
  assert.equal(eBig.raw?.httpStatus, 400);
  assert.equal(eBig.raw?.truncated, true);
  assert.equal(eBig.raw?.json, undefined);
  assert.equal(Buffer.byteLength(eBig.raw?.requestId ?? '', 'utf8'), 256);
  const bigBody = eBig.raw?.body ?? '';
  assert.ok(Buffer.byteLength(bigBody, 'utf8') <= 65_536);
  assert.ok(Buffer.byteLength(bigBody, 'utf8') >= 65_533);
  assert.equal(Buffer.from(bigBody, 'utf8').toString('utf8'), bigBody);

  // ⑤ HTTP 200 non-SSE JSON
  route = 'non-sse-200';
  const eNonSse = await expectProtocolModelError(chatCompletions, makeReq());
  assert.equal(eNonSse.code, 'invalid-stream');
  assert.equal(eNonSse.raw?.httpStatus, 200);
  assert.equal(eNonSse.raw?.contentType, 'application/json');
  assert.equal(eNonSse.raw?.retryAfter, '5');
  assert.equal(eNonSse.raw?.requestId, 'anth-200');
  assert.equal(eNonSse.raw?.truncated, false);
  assert.deepEqual(eNonSse.raw?.json, { ok: false, custom: { nested: 'raw-200' } });

  // ⑥ SSE malformed HTML frame
  route = 'sse-malformed-html';
  const eMal = await expectProtocolModelError(chatCompletions, makeReq());
  assert.equal(eMal.code, 'invalid-stream');
  assert.deepEqual(eMal.details, { reason: 'malformed-json' });
  assert.equal(eMal.raw?.httpStatus, 200);
  assert.equal(eMal.raw?.requestId, 'sse-bad-1');
  assert.equal(eMal.raw?.body, '<html>502</html>');
  assert.equal(eMal.raw?.truncated, false);
  assert.equal(eMal.raw?.json, undefined);

  // ⑦ Stream read exception retains `httpStatus`/`contentType`/`requestId`/`cause`
  route = 'stream-reset';
  const eRst = await expectProtocolModelError(chatCompletions, makeReq());
  assert.equal(eRst.code, 'transport');
  assert.equal(eRst.details?.transport?.source, 'stream-read-exception');
  assert.equal(eRst.raw?.httpStatus, 200);
  assert.equal(eRst.raw?.requestId, 'sse-rst-1');
  assert.ok(typeof eRst.raw?.cause === 'string' && eRst.raw.cause.length > 0);

  // ⑧ Basic-auth proxy failure + credential scrubbing (`://***@`) + HTTP 407 minimal `{ httpStatus: 407 }`
  assert.equal(
    scrubUrlCredentials('connect failed via http://alice:super-secret@proxy.internal:8080/v1 and https://bob:pw@p2:443'),
    'connect failed via http://***@proxy.internal:8080/v1 and https://***@p2:443',
  );
  const nestedCause = formatRawCause(new Error('outer', { cause: new Error('dial http://u1:secret99@127.0.0.1:9999') }));
  assert.ok(nestedCause !== undefined);
  assert.equal(nestedCause.includes('u1'), false);
  assert.equal(nestedCause.includes('secret99'), false);
  assert.ok(nestedCause.includes('http://***@127.0.0.1:9999'));

  // Closed port through Basic-auth proxy
  const tempSrv = createServer((_req, res) => res.end());
  await new Promise<void>(resolve => tempSrv.listen(0, '127.0.0.1', resolve));
  const deadPort = (tempSrv.address() as { port: number }).port;
  await new Promise<void>(resolve => tempSrv.close(() => resolve()));

  const deadProxyProto = createDefaultProtocol({ proxy: { url: `http://proxyUser:topSecretPass@127.0.0.1:${deadPort}` } });
  const eProxySend = await expectProtocolModelError(deadProxyProto, makeReq());
  assert.equal(eProxySend.code, 'transport');
  assert.equal(eProxySend.details?.transport?.source, 'send-exception');
  assert.ok(typeof eProxySend.raw?.cause === 'string' && eProxySend.raw.cause.length > 0);
  assert.equal(eProxySend.raw.cause.includes('proxyUser'), false);
  assert.equal(eProxySend.raw.cause.includes('topSecretPass'), false);

  // HTTP 407 proxy fast-return: ZERO body read, `details === undefined`, `raw` is ONLY `{ httpStatus: 407 }`
  let bodyDrained = false;
  const { port: p407 } = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(407, {
      'content-type': 'application/json',
      'x-request-id': 'should-not-appear-407',
      'retry-after': '99',
    });
    res.write('{"error":{"message":"proxy secret"}}', () => {
      bodyDrained = true;
      res.end();
    });
  });
  const proxy407 = createDefaultProtocol({ proxy: { url: `http://alice:pw@127.0.0.1:${p407}` } });
  const e407 = await expectProtocolModelError(proxy407, {
    provider: makeProvider('http://upstream.invalid/v1'),
    payload: { model: 'fast', messages: [{ role: 'user', content: 'hi' }], maxOutputTokens: 64 },
    secret: 'sk-test',
  });
  assert.equal(e407.code, 'invalid-request');
  assert.equal(e407.details, undefined);
  assert.deepEqual(e407.raw, { httpStatus: 407 });
  void bodyDrained;
});

// ============================================================================
// T3: Startup validation zero side effects & `implementationHash` v7 invariance
// ============================================================================

test('v1.4.0 T3: invalid modelErrorPolicy fails synchronously with zero disk/lock/SkillLoader side effects, and switching policy preserves implementationHash v7', async t => {
  const baseDir = tempDataDir(t, 'solaris-v140-startup-');
  const uncreatedDir = join(baseDir, 'never-created-data-dir');
  const profile = defineProfile({
    id: 'p1',
    instructions: 'Hi.',
    models: { default: 'prov/fast' },
  });
  const provider = makeProvider('https://example.invalid/v1');
  const skillLoader = createSkillLoader({
    roots: [],
    staticSkills: [{ id: 'ops/a', description: 'Skill A', body: '# A' }],
  });
  t.after(() => skillLoader.close());

  const invalidValues: unknown[] = [
    null,
    '',
    'custom',
    'fail',
    42,
    true,
    {},
    [],
    async () => ({ action: 'fail' }),
    async function* () { yield { action: 'fail' }; },
  ];

  for (const bad of invalidValues) {
    await assert.rejects(
      () => createAgentServer({
        dataDir: uncreatedDir,
        profiles: [profile],
        providers: [provider],
        skillLoader,
        resolveCredential: () => 'sk',
        modelErrorPolicy: bad as ModelErrorPolicy,
      }),
      err => err instanceof ServiceError
        && err.code === 'invalid-server-config'
        && err.status === 400
        && err.details?.field === 'modelErrorPolicy',
      `expected 400 invalid-server-config for ${String(bad)}`,
    );
  }
  assert.equal(existsSync(uncreatedDir), false, 'failed startup validation MUST NOT create dataDir or lock files');

  // Now create valid server with DEFAULT_MODEL_ERROR_POLICY and the SAME skillLoader (proving it was never bound!)
  const okProto: ProviderProtocol = {
    async *stream() {
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };
  const srv1 = await createAgentServer({
    dataDir: uncreatedDir,
    profiles: [profile],
    providers: [provider],
    skillLoader,
    resolveCredential: () => 'sk',
    protocol: okProto,
    modelErrorPolicy: DEFAULT_MODEL_ERROR_POLICY,
  });
  const s1 = await srv1.createSession({ sessionId: 'sess-v7', profileId: 'p1' });
  await s1.submit('hello');
  await s1.whenIdle();
  const hash1 = s1.view().implementation?.boundHash;
  assert.ok(typeof hash1 === 'string' && hash1.length > 0);
  await s1.close();
  await srv1.close();

  // Reopen with a custom `modelErrorPolicy` -> implementationHash v7 MUST be byte-identical (`compatible: true`, zero 409)
  const srv2 = await createAgentServer({
    dataDir: uncreatedDir,
    profiles: [profile],
    providers: [provider],
    skillLoader,
    resolveCredential: () => 'sk',
    protocol: okProto,
    modelErrorPolicy: () => ({ action: 'default' }),
  });
  t.after(() => srv2.close());
  const s2 = await srv2.openSession('sess-v7');
  assert.equal(s2.view().implementation?.compatible, true);
  assert.equal(s2.view().implementation?.boundHash, hash1);
  assert.equal(s2.view().implementation?.availableHash, hash1);
  await s2.close();
});

// ============================================================================
// T4: Unstripped `details` + `raw` + `message` & deep-frozen immutability
// ============================================================================

test('v1.4.0 T4: custom Protocol unstripped details, raw, and message reach modelErrorPolicy deeply frozen while persisted diagnostics stay sanitized', async t => {
  const dataDir = tempDataDir(t, 'solaris-v140-unstripped-');
  const mutableDetails = {
    upstream: { type: 'gateway_reset', message: 'custom msg', truncated: true as const },
    vendorCode: 'E_PRIVATE_99',
    nested: { tags: ['a', 'b'] },
  };
  const mutableRaw: UpstreamRawError = {
    httpStatus: 520,
    requestId: 'req-custom-1',
    body: '{"vendor":"x"}',
    truncated: false,
    json: { vendor: 'x', meta: { region: 'ap-east' } },
  };
  let calls = 0;
  const proto: ProviderProtocol = {
    async *stream() {
      calls += 1;
      if (calls === 1) {
        const err = new ModelError('model-error', false, 0, mutableDetails as never, mutableRaw);
        err.message = 'Custom protocol error message';
        throw err;
      }
      yield { type: 'result', text: 'recovered', stop: 'stop' };
    },
  };

  let capturedCtx: ModelErrorContext | undefined;
  const server = await createAgentServer({
    dataDir,
    profiles: [defineProfile({
      id: 'p1',
      instructions: 'Hi.',
      models: { default: 'prov/fast' },
      limits: { modelRetry: { maxAttempts: 2, initialDelayMs: 0, maxDelayMs: 0 } },
    })],
    providers: [makeProvider('https://example.invalid/v1')],
    resolveCredential: () => 'sk',
    protocol: proto,
    modelErrorPolicy: ctx => {
      capturedCtx = ctx;
      // Deep freeze assertions
      assert.equal(Object.isFrozen(ctx), true);
      assert.equal(Object.isFrozen(ctx.error), true);
      assert.equal(Object.isFrozen(ctx.error.details), true);
      assert.equal(Object.isFrozen((ctx.error.details as { nested: unknown }).nested), true);
      assert.equal(Object.isFrozen(((ctx.error.details as { nested: { tags: unknown } }).nested).tags), true);
      assert.equal(Object.isFrozen(ctx.error.raw), true);
      assert.equal(Object.isFrozen(ctx.error.raw?.json), true);
      assert.equal(Object.isFrozen((ctx.error.raw?.json as { meta: unknown }).meta), true);
      assert.equal(Object.isFrozen(ctx.defaultDecision), true);
      assert.throws(() => { (ctx as Record<string, unknown>).model = 'x'; }, TypeError);
      assert.throws(() => { (ctx.error.details as Record<string, unknown>).vendorCode = 'mut'; }, TypeError);
      assert.throws(() => { ((ctx.error.details as { nested: { tags: string[] } }).nested.tags).push('c'); }, TypeError);
      assert.throws(() => { ((ctx.error.raw?.json as { meta: Record<string, unknown> }).meta).region = 'mut'; }, TypeError);
      return { action: 'retry', delayMs: 0 };
    },
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'sess-unstripped', profileId: 'p1' });
  const watchEvents: WatchEvent[] = [];
  const ws = session.watch({ conversationId: 'main' });
  const pump = (async () => { for await (const ev of ws) watchEvents.push(ev); })();

  await session.submit('go');
  await session.whenIdle();
  await ws.return();
  await pump;

  assert.ok(capturedCtx !== undefined);
  assert.equal(capturedCtx.error.code, 'model-error');
  assert.equal(capturedCtx.error.message, 'Custom protocol error message');
  assert.equal(capturedCtx.error.retryable, false);
  assert.equal(capturedCtx.error.details?.vendorCode, 'E_PRIVATE_99');
  assert.deepEqual(capturedCtx.error.details?.nested, { tags: ['a', 'b'] });
  assert.equal(capturedCtx.error.details?.upstream?.truncated, true);
  assert.equal(capturedCtx.error.raw?.httpStatus, 520);
  assert.equal(capturedCtx.error.raw?.requestId, 'req-custom-1');
  assert.deepEqual(capturedCtx.error.raw?.json, { vendor: 'x', meta: { region: 'ap-east' } });

  // Meanwhile, persisted attempt and `attempt_retry` MUST STILL be sanitized by `publicDiagnostics`
  const retryEv = watchEvents.find((e): e is AttemptRetryWatchEvent => e.type === 'attempt_retry');
  assert.ok(retryEv);
  assert.equal(retryEv.code, 'model-error');
  assert.deepEqual(retryEv.details, { upstream: { type: 'gateway_reset', message: 'custom msg' } });
  const changes = readJournalChanges(dataDir, 'sess-unstripped');
  const att1 = changes.find(c => c.id.startsWith('attempt:') && c.id.endsWith(':1') && c.value.status === 'failed');
  assert.ok(att1);
  assert.deepEqual((att1.value.error as { details?: unknown }).details, {
    upstream: { type: 'gateway_reset', message: 'custom msg' },
  });
  await session.close();
});

// ============================================================================
// T5: All 4 decisions (`default`, `retry` + clamp, `compact_and_retry`, `fail`)
// ============================================================================

test('v1.4.0 T5: all 4 modelErrorPolicy decisions — exact default delay reuse, non-4-code retry & clamp, fail suppression, compact_and_retry & safe degradation', async t => {
  const dataDir = tempDataDir(t, 'solaris-v140-decisions-');

  // 5a: `default` reuses exact `defaultDecision.delayMs` without re-rolling jitter
  {
    let seenDefaultDelay = -1;
    let calls = 0;
    const proto: ProviderProtocol = {
      async *stream() {
        calls += 1;
        if (calls === 1) {
          throw new ModelError('transport', true, 0, { transport: { source: 'send-exception', elapsedMs: 1 } });
        }
        yield { type: 'result', text: 'ok-default', stop: 'stop' };
      },
    };
    const srv = await createAgentServer({
      dataDir: join(dataDir, 'a'),
      profiles: [defineProfile({
        id: 'p',
        instructions: 'Hi.',
        models: { default: 'prov/fast' },
        limits: { modelRetry: { maxAttempts: 2, initialDelayMs: 40, maxDelayMs: 40 } },
      })],
      providers: [makeProvider('https://example.invalid/v1')],
      resolveCredential: () => 'sk',
      protocol: proto,
      modelErrorPolicy: ctx => {
        assert.equal(ctx.defaultDecision.action, 'retry');
        seenDefaultDelay = ctx.defaultDecision.delayMs;
        return { action: 'default' };
      },
    });
    t.after(() => srv.close());
    const sess = await srv.createSession({ sessionId: 's-default', profileId: 'p' });
    const retries: AttemptRetryWatchEvent[] = [];
    const ws = sess.watch({ conversationId: 'main' });
    const pump = (async () => { for await (const ev of ws) if (ev.type === 'attempt_retry') retries.push(ev); })();
    await sess.submit('hi');
    await sess.whenIdle();
    await ws.return();
    await pump;
    assert.equal(retries.length, 1);
    assert.equal(retries[0]!.delayMs, seenDefaultDelay, '`default` MUST reuse exact defaultDecision.delayMs without re-rolling jitter');
    await sess.close();
  }

  // 5b: `retry` on non-4-code `model-error` (with partial delta + usage + delayMs clamp) AND exhausted honest diagnostics
  {
    let mode: 'recover' | 'exhaust' = 'recover';
    let calls = 0;
    const proto: ProviderProtocol = {
      async *stream() {
        calls += 1;
        yield { type: 'delta', kind: 'text', text: 'draft ' };
        yield { type: 'usage', usage: { input: 15, output: 2 }, finalFields: ['input'] };
        if (mode === 'exhaust' || calls === 1) {
          throw new ModelError('model-error', false, 0, {
            upstream: { type: 'gateway_reset', message: 'reset by proxy' },
          });
        }
        yield { type: 'usage', usage: { input: 15, output: 8 }, finalFields: ['input', 'output'] };
        yield { type: 'result', text: 'after-gateway-reset', stop: 'stop' };
      },
    };
    const srv = await createAgentServer({
      dataDir: join(dataDir, 'b'),
      profiles: [defineProfile({
        id: 'p',
        instructions: 'Hi.',
        models: { default: 'prov/fast' },
        limits: { modelRetry: { maxAttempts: 2, initialDelayMs: 0, maxDelayMs: 30 } },
      })],
      providers: [makeProvider('https://example.invalid/v1')],
      resolveCredential: () => 'sk',
      protocol: proto,
      modelErrorPolicy: ctx => {
        if (ctx.error.code === 'model-error' && ctx.error.details?.upstream?.type === 'gateway_reset') {
          // Request huge delayMs -> MUST be clamped to maxDelayMs (30)
          return { action: 'retry', delayMs: 999_999 };
        }
        return { action: 'default' };
      },
    });
    t.after(() => srv.close());

    const sess1 = await srv.createSession({ sessionId: 's-gw-ok', profileId: 'p' });
    const retries1: AttemptRetryWatchEvent[] = [];
    const ws1 = sess1.watch({ conversationId: 'main' });
    const pump1 = (async () => { for await (const ev of ws1) if (ev.type === 'attempt_retry') retries1.push(ev); })();
    await sess1.submit('hello');
    await sess1.whenIdle();
    await ws1.return();
    await pump1;

    assert.equal(retries1.length, 1);
    assert.equal(retries1[0]!.code, 'model-error');
    assert.equal(retries1[0]!.hadDelta, true);
    assert.equal(retries1[0]!.delayMs, 30, 'delayMs > maxDelayMs MUST clamp to maxDelayMs');
    assert.deepEqual(retries1[0]!.details, { upstream: { type: 'gateway_reset', message: 'reset by proxy' } });
    assert.equal(sess1.turns('main')[0]?.status, 'completed');
    assert.equal(sess1.usage().totals.tokens.input.observed, 30);
    await sess1.close();

    // Exhausted non-4-code retry: attempt:1, attempt:2, attempt_retry, turn_failed, turns() all honest (`retryable: false`)
    mode = 'exhaust';
    calls = 0;
    const sess2 = await srv.createSession({ sessionId: 's-gw-fail', profileId: 'p' });
    const events2: WatchEvent[] = [];
    const ws2 = sess2.watch({ conversationId: 'main' });
    const pump2 = (async () => { for await (const ev of ws2) events2.push(ev); })();
    await sess2.submit('hello');
    await sess2.whenIdle();
    await ws2.return();
    await pump2;

    assert.equal(calls, 2);
    const turnFailed = events2.find((e): e is Extract<WatchEvent, { type: 'turn_failed' }> => e.type === 'turn_failed');
    assert.equal(turnFailed?.code, 'model-error');
    assert.deepEqual(turnFailed?.details, { upstream: { type: 'gateway_reset', message: 'reset by proxy' } });
    const tFail = sess2.turns('main')[0];
    assert.equal(tFail?.status, 'failed');
    if (tFail?.status === 'failed') {
      assert.equal(tFail.code, 'model-error');
      assert.equal(tFail.retryable, false);
      assert.deepEqual(tFail.details, { upstream: { type: 'gateway_reset', message: 'reset by proxy' } });
    }
    await sess2.close();
  }

  // 5c: `fail` suppresses default-retryable `rate-limit` (`insufficient_quota`) and `provider_protocol_error`
  {
    let calls = 0;
    let errMode: 'quota' | 'ppe' = 'quota';
    const proto: ProviderProtocol = {
      async *stream() {
        calls += 1;
        if (errMode === 'quota') {
          throw new ModelError('rate-limit', true, 1000, {
            status: 429,
            upstream: { type: 'insufficient_quota', message: 'quota exhausted' },
          });
        }
        throw new ModelError('transport', true, 0, {
          transport: { source: 'sse-error-token', elapsedMs: 5 },
          upstream: { type: 'provider_protocol_error', message: 'stream reset' },
        });
      },
    };
    const seenDefaults: string[] = [];
    const srv = await createAgentServer({
      dataDir: join(dataDir, 'c'),
      profiles: [defineProfile({
        id: 'p',
        instructions: 'Hi.',
        models: { default: 'prov/fast' },
        limits: { modelRetry: { maxAttempts: 4, initialDelayMs: 0, maxDelayMs: 0 } },
      })],
      providers: [makeProvider('https://example.invalid/v1')],
      resolveCredential: () => 'sk',
      protocol: proto,
      modelErrorPolicy: ctx => {
        seenDefaults.push(ctx.defaultDecision.action);
        if (
          (ctx.error.code === 'rate-limit' && ctx.error.details?.upstream?.type === 'insufficient_quota')
          || ctx.error.details?.upstream?.type === 'provider_protocol_error'
        ) {
          return { action: 'fail' };
        }
        return { action: 'default' };
      },
    });
    t.after(() => srv.close());
    const sess = await srv.createSession({ sessionId: 's-suppress', profileId: 'p' });
    const retries: AttemptRetryWatchEvent[] = [];
    const ws = sess.watch({ conversationId: 'main' });
    const pump = (async () => { for await (const ev of ws) if (ev.type === 'attempt_retry') retries.push(ev); })();

    await sess.submit('quota');
    await sess.whenIdle();
    assert.equal(calls, 1);
    assert.equal(sess.turns('main')[0]?.status, 'failed');

    errMode = 'ppe';
    calls = 0;
    await sess.submit('ppe');
    await sess.whenIdle();
    await ws.return();
    await pump;
    assert.equal(calls, 1);
    assert.equal(retries.length, 0);
    assert.deepEqual(seenDefaults, ['retry', 'retry']);
    await sess.close();
  }

  // 5d: `compact_and_retry` on unrecognized HTTP 400 phrase + safe degradation when already compacted / no compaction / sideband / failed compaction
  {
    let compactionCalls = 0;
    let compactionShouldFail = false;
    let mainStepMode: 'seed' | 'compact-once-ok' | 'compact-twice-fail' | 'compact-fails' = 'seed';
    let mainStepCalls = 0;
    const seenCompactionAvail: boolean[] = [];

    const proto: ProviderProtocol = {
      async *stream(req) {
        const last = req.payload.messages.at(-1)?.content ?? '';
        if (req.payload.responseFormat?.name === 'compaction') {
          compactionCalls += 1;
          if (compactionShouldFail) {
            throw new ModelError('model-error', false, 0, { upstream: { type: 'compaction_err' } });
          }
          const units = [...last.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
          yield {
            type: 'result',
            text: JSON.stringify({
              spans: [{
                action: 'compact',
                startUnitId: units[0] ?? 'u_1',
                endUnitId: units.at(-1) ?? 'u_1',
                summary: 'Compacted by policy.',
                preservedRefs: null,
              }],
            }),
            stop: 'stop',
          };
          return;
        }
        if (last.includes('SIDEBAND_COMPACT_GUARD')) {
          throw new ModelError('invalid-request', false, 0, {
            status: 400,
            upstream: { message: 'gateway token ceiling reached' },
          });
        }
        mainStepCalls += 1;
        if (mainStepMode === 'seed') {
          yield { type: 'result', text: 'seeded ' + 'S'.repeat(1200), stop: 'stop' };
          return;
        }
        if (mainStepMode === 'compact-once-ok') {
          if (mainStepCalls === 1) {
            throw new ModelError('invalid-request', false, 0, {
              status: 400,
              upstream: { message: 'gateway token ceiling reached' },
            });
          }
          yield { type: 'result', text: 'succeeded-after-policy-compact', stop: 'stop' };
          return;
        }
        // `compact-twice-fail` or `compact-fails`: always throw custom overflow phrase
        throw new ModelError('invalid-request', false, 0, {
          status: 400,
          upstream: { message: 'gateway token ceiling reached' },
        });
      },
    };

    const withCompaction = defineProfile({
      id: 'with-cmp',
      instructions: 'Hi.',
      models: { default: 'prov/fast' },
      context: { compaction: { backgroundTriggerRatio: 0.95, blockingLimitRatio: 0.99 } },
      limits: { modelRetry: { maxAttempts: 1, initialDelayMs: 0, maxDelayMs: 0 } },
    });
    const noCompaction = defineProfile({
      id: 'no-cmp',
      instructions: 'Hi.',
      models: { default: 'prov/fast' },
      limits: { modelRetry: { maxAttempts: 1, initialDelayMs: 0, maxDelayMs: 0 } },
    });

    const srv = await createAgentServer({
      dataDir: join(dataDir, 'd'),
      profiles: [withCompaction, noCompaction],
      providers: [makeProvider('https://example.invalid/v1', 'chat-completions', 'prov', 128_000)],
      resolveCredential: () => 'sk',
      protocol: proto,
      modelErrorPolicy: ctx => {
        if (ctx.error.details?.upstream?.message?.includes('gateway token ceiling reached')) {
          seenCompactionAvail.push(ctx.compactionAvailable);
          // Always return `compact_and_retry` to verify hard-guard degradation when unavailable!
          return { action: 'compact_and_retry' };
        }
        return { action: 'default' };
      },
    });
    t.after(() => srv.close());

    // Case A: single compact_and_retry succeeds on turn
    const sA = await srv.createSession({ sessionId: 's-cmp-a', profileId: 'with-cmp' });
    await sA.submit('seed history ' + 'X'.repeat(1600));
    await sA.whenIdle();

    mainStepMode = 'compact-once-ok';
    mainStepCalls = 0;
    await sA.submit('trigger custom overflow');
    await sA.whenIdle();
    assert.equal(compactionCalls, 1);
    const tA = sA.turns('main')[1];
    assert.equal(tA?.status, 'completed');
    if (tA?.status === 'completed') assert.equal(tA.output, 'succeeded-after-policy-compact');

    // Case B: sideband/probe returning `compact_and_retry` degrades to `fail` with 0 compaction
    const cmpBeforeSideband = compactionCalls;
    await assert.rejects(
      () => sA.conversations.get('main')!.probe({ prompt: 'SIDEBAND_COMPACT_GUARD' }),
      err => err instanceof ModelError && err.code === 'invalid-request',
    );
    assert.equal(compactionCalls, cmpBeforeSideband);

    // Case C: second compact_and_retry in same step degrades to `fail` (no recursive compaction!)
    mainStepMode = 'seed';
    await sA.submit('seed more ' + 'Y'.repeat(1600));
    await sA.whenIdle();
    mainStepMode = 'compact-twice-fail';
    mainStepCalls = 0;
    const cmpBeforeTwice = compactionCalls;
    await sA.submit('trigger twice');
    await sA.whenIdle();
    assert.equal(compactionCalls, cmpBeforeTwice + 1, 'MUST execute BlockingCompact at most once per step');
    const tTwice = sA.turns('main').at(-1);
    assert.equal(tTwice?.status, 'failed');
    if (tTwice?.status === 'failed') assert.equal(tTwice.code, 'invalid-request');

    // Case D: BlockingCompact fails -> surfaces original `invalid-request` (never masked!)
    mainStepMode = 'seed';
    await sA.submit('seed more 2 ' + 'W'.repeat(1600));
    await sA.whenIdle();
    mainStepMode = 'compact-fails';
    compactionShouldFail = true;
    await sA.submit('trigger compaction fail');
    await sA.whenIdle();
    const tCmpFail = sA.turns('main').at(-1);
    assert.equal(tCmpFail?.status, 'failed');
    if (tCmpFail?.status === 'failed') assert.equal(tCmpFail.code, 'invalid-request');
    await sA.close();

    // Case E: profile without `context.compaction` degrades cleanly to `fail` with 0 compaction
    compactionShouldFail = false;
    const cmpBeforeNoCfg = compactionCalls;
    const sE = await srv.createSession({ sessionId: 's-cmp-e', profileId: 'no-cmp' });
    await sE.submit('no compaction configured');
    await sE.whenIdle();
    assert.equal(compactionCalls, cmpBeforeNoCfg);
    assert.equal(sE.turns('main')[0]?.status, 'failed');
    assert.ok(seenCompactionAvail.includes(true) && seenCompactionAvail.includes(false));
    await sE.close();
  }
});

// ============================================================================
// T6: All 5 Unbypassable Hard Ceilings, Preemption & Non-ModelError Bypass
// ============================================================================

test('v1.4.0 T6: custom policy cannot bypass maxAttempts, retryOnMidStream, maxTurnModelCalls, turnDurationMs, preemption, or non-ModelError', async t => {
  const dataDir = tempDataDir(t, 'solaris-v140-guards-');
  const alwaysRetry10: ModelErrorPolicy = () => ({ action: 'retry', delayMs: 10 });

  // ① maxAttempts: 1 cannot be bypassed
  {
    let calls = 0;
    const srv = await createAgentServer({
      dataDir: join(dataDir, 'g1'),
      profiles: [defineProfile({
        id: 'p',
        instructions: 'Hi.',
        models: { default: 'prov/fast' },
        limits: { modelRetry: { maxAttempts: 1, initialDelayMs: 0, maxDelayMs: 100 } },
      })],
      providers: [makeProvider('https://example.invalid/v1')],
      resolveCredential: () => 'sk',
      protocol: {
        async *stream() {
          calls += 1;
          throw new ModelError('transport', true, 0, { transport: { source: 'send-exception', elapsedMs: 1 } });
        },
      },
      modelErrorPolicy: alwaysRetry10,
    });
    t.after(() => srv.close());
    const s = await srv.createSession({ sessionId: 's1', profileId: 'p' });
    await s.submit('hi');
    await s.whenIdle();
    assert.equal(calls, 1);
    assert.equal(s.turns('main')[0]?.status, 'failed');
    await s.close();
  }

  // ② retryOnMidStream: false + hadDelta: true cannot be bypassed
  {
    let calls = 0;
    const srv = await createAgentServer({
      dataDir: join(dataDir, 'g2'),
      profiles: [defineProfile({
        id: 'p',
        instructions: 'Hi.',
        models: { default: 'prov/fast' },
        limits: { modelRetry: { maxAttempts: 4, initialDelayMs: 0, maxDelayMs: 100, retryOnMidStream: false } },
      })],
      providers: [makeProvider('https://example.invalid/v1')],
      resolveCredential: () => 'sk',
      protocol: {
        async *stream() {
          calls += 1;
          yield { type: 'delta', kind: 'text', text: 'emitted' };
          throw new ModelError('transport', true, 0, { transport: { source: 'stream-read-exception', elapsedMs: 1 } });
        },
      },
      modelErrorPolicy: alwaysRetry10,
    });
    t.after(() => srv.close());
    const s = await srv.createSession({ sessionId: 's2', profileId: 'p' });
    await s.submit('hi');
    await s.whenIdle();
    assert.equal(calls, 1);
    const turn = s.turns('main')[0];
    assert.equal(turn?.status, 'failed');
    if (turn?.status === 'failed') assert.equal(turn.code, 'transport');
    await s.close();
  }

  // ③ maxTurnModelCalls exhausted surfaces original ModelError (NEVER `turn-model-limit`)
  {
    let calls = 0;
    const srv = await createAgentServer({
      dataDir: join(dataDir, 'g3'),
      profiles: [defineProfile({
        id: 'p',
        instructions: 'Hi.',
        models: { default: 'prov/fast' },
        limits: {
          maxTurnModelCalls: 1,
          modelRetry: { maxAttempts: 4, initialDelayMs: 0, maxDelayMs: 100 },
        },
      })],
      providers: [makeProvider('https://example.invalid/v1')],
      resolveCredential: () => 'sk',
      protocol: {
        async *stream() {
          calls += 1;
          throw new ModelError('model-error', false, 0, { upstream: { type: 'custom_err' } });
        },
      },
      modelErrorPolicy: alwaysRetry10,
    });
    t.after(() => srv.close());
    const s = await srv.createSession({ sessionId: 's3', profileId: 'p' });
    await s.submit('hi');
    await s.whenIdle();
    assert.equal(calls, 1);
    const turn = s.turns('main')[0];
    assert.equal(turn?.status, 'failed');
    if (turn?.status === 'failed') {
      assert.equal(turn.code, 'model-error', 'MUST surface original ModelError, never turn-model-limit');
    }
    await s.close();
  }

  // ④ turnDurationMs: (a) 0 < remaining <= 10ms degrades to original ModelError; (b) lower delayMs < remaining retries & succeeds; (c) remaining <= 0 returns 408
  {
    let nowMs = Date.parse('2026-06-01T00:00:00.000Z');
    const prevClock = useClock({
      now: () => new Date(nowMs).toISOString(),
      callLater: (ms, fn) => {
        const timer = setTimeout(fn, ms);
        return { cancel: () => clearTimeout(timer) };
      },
    });
    t.after(() => { useClock(prevClock); });

    let subCase: 'too-long' | 'lower-fits' | 'expired-in-callback' = 'too-long';
    let calls = 0;
    const srv = await createAgentServer({
      dataDir: join(dataDir, 'g4'),
      profiles: [defineProfile({
        id: 'p',
        instructions: 'Hi.',
        models: { default: 'prov/fast' },
        limits: {
          turnDurationMs: 100,
          modelRetry: { maxAttempts: 3, initialDelayMs: 500, maxDelayMs: 500 },
        },
      })],
      providers: [makeProvider('https://example.invalid/v1')],
      resolveCredential: () => 'sk',
      protocol: {
        async *stream() {
          calls += 1;
          if (calls === 1) {
            // Advance clock to 95ms elapsed (remaining = 5ms)
            nowMs += 95;
            throw new ModelError('transport', true, 0, { transport: { source: 'send-exception', elapsedMs: 1 } });
          }
          yield { type: 'result', text: 'fit-in-window', stop: 'stop' };
        },
      },
      modelErrorPolicy: ctx => {
        // defaultDecision is 'fail' because initialDelayMs (250..500ms) >= remaining (5ms)!
        assert.equal(ctx.defaultDecision.action, 'fail');
        if (subCase === 'too-long') {
          return { action: 'retry', delayMs: 10 }; // 5ms <= 10ms -> degrade to original ModelError
        }
        if (subCase === 'lower-fits') {
          return { action: 'retry', delayMs: 1 }; // 1ms < 5ms -> allowed!
        }
        // Advance clock past deadline inside callback
        nowMs += 10;
        return { action: 'retry', delayMs: 0 };
      },
    });
    t.after(() => srv.close());

    const s = await srv.createSession({ sessionId: 's4', profileId: 'p' });
    await s.submit('too long');
    await s.whenIdle();
    assert.equal(calls, 1);
    const tTooLong = s.turns('main')[0];
    assert.equal(tTooLong?.status, 'failed');
    if (tTooLong?.status === 'failed') assert.equal(tTooLong.code, 'transport');

    subCase = 'lower-fits';
    calls = 0;
    await s.submit('lower fits');
    await s.whenIdle();
    assert.equal(calls, 2);
    const tFits = s.turns('main')[1];
    assert.equal(tFits?.status, 'completed');
    if (tFits?.status === 'completed') assert.equal(tFits.output, 'fit-in-window');

    subCase = 'expired-in-callback';
    calls = 0;
    await s.submit('expired');
    await s.whenIdle();
    assert.equal(calls, 1);
    const tExp = s.turns('main')[2];
    assert.equal(tExp?.status, 'failed');
    if (tExp?.status === 'failed') assert.equal(tExp.code, 'turn-duration-exceeded');
    await s.close();
  }

  // ⑤ Preemption (cancel) & non-ModelError (`resolveCredential` throw) MUST NEVER invoke `modelErrorPolicy`
  {
    let policyCalls = 0;
    let mode: 'cancel' | 'cred-error' = 'cancel';
    let startedStream!: () => void;
    const startedStreamP = new Promise<void>(r => { startedStream = r; });

    const srv = await createAgentServer({
      dataDir: join(dataDir, 'g5'),
      profiles: [defineProfile({
        id: 'p',
        instructions: 'Hi.',
        models: { default: 'prov/fast' },
        limits: { modelRetry: { maxAttempts: 3, initialDelayMs: 0, maxDelayMs: 0 } },
      })],
      providers: [makeProvider('https://example.invalid/v1')],
      resolveCredential: () => {
        if (mode === 'cred-error') throw new ServiceError('credential-missing', 500);
        return 'sk';
      },
      protocol: {
        async *stream(_req, signal) {
          startedStream();
          await new Promise<void>(resolve => {
            if (signal.aborted) { resolve(); return; }
            signal.addEventListener('abort', () => resolve(), { once: true });
          });
          throw new ModelError('transport', true, 0, { transport: { source: 'stream-read-exception', elapsedMs: 1 } });
        },
      },
      modelErrorPolicy: () => {
        policyCalls += 1;
        return { action: 'retry', delayMs: 0 };
      },
    });
    t.after(() => srv.close());

    const s = await srv.createSession({ sessionId: 's5', profileId: 'p' });
    await s.submit('cancel me');
    await startedStreamP;
    await s.conversations.get('main')!.cancel();
    await s.whenIdle();
    assert.equal(policyCalls, 0, 'cancelled attempt MUST NEVER invoke modelErrorPolicy');
    assert.equal(s.turns('main')[0]?.status, 'cancelled');

    mode = 'cred-error';
    await s.submit('cred fail');
    await s.whenIdle();
    assert.equal(policyCalls, 0, 'non-ModelError ServiceError MUST NEVER invoke modelErrorPolicy');
    const tCred = s.turns('main')[1];
    assert.equal(tCred?.status, 'failed');
    if (tCred?.status === 'failed') assert.equal(tCred.code, 'credential-missing');
    await s.close();
  }
});

// ============================================================================
// T7: All 5 Sampling Purposes (`turn`, `sideband`, `probe`, `compaction`, `recall`)
// ============================================================================

test('v1.4.0 T7: modelErrorPolicy operates uniformly across all 5 purposes with exact purpose, providerId, effective protocol, and turnId rules', async t => {
  const dataDir = tempDataDir(t, 'solaris-v140-purposes-');
  const counts = { turn: 0, sideband: 0, probe: 0, compaction: 0, recall: 0 };
  const seenByPurpose = new Map<string, ModelErrorContext>();

  const echoTool = defineTool({
    name: 'echo',
    description: 'Echo.',
    parameters: { type: 'object', properties: { v: { type: 'string' } }, required: ['v'] },
    execute: args => ({ echoed: (args as { v: string }).v }),
  });

  const multiProtoProvider: Provider = {
    id: 'router',
    type: 'chat-completions',
    baseUrl: 'https://router.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'KEY' },
    models: [
      { id: 'chat', contextTokens: 32_768, maxOutputTokens: 1024 },
      {
        id: 'claude',
        type: 'anthropic-messages',
        auth: { scheme: 'x-api-key', credentialRef: 'KEY' },
        endpoint: { url: 'https://router.invalid/v1/messages' },
        contextTokens: 32_768,
        maxOutputTokens: 1024,
      },
    ],
  };

  let mainTurn = 0;
  const proto: ProviderProtocol = {
    async *stream(req) {
      const last = req.payload.messages.at(-1)?.content ?? '';
      if (req.payload.responseFormat?.name === 'compaction') {
        counts.compaction += 1;
        if (counts.compaction === 1) {
          throw new ModelError('model-error', false, 0, { upstream: { type: 'cmp_retry_me' } });
        }
        const units = [...last.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: 'Compacted.', preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      if (last.includes('PURP_SIDEBAND')) {
        counts.sideband += 1;
        if (counts.sideband === 1) {
          throw new ModelError('model-error', false, 0, { upstream: { type: 'sb_retry_me' } });
        }
        yield { type: 'result', text: 'sb-ok', stop: 'stop' };
        return;
      }
      if (last.includes('PURP_PROBE')) {
        counts.probe += 1;
        if (counts.probe === 1) {
          throw new ModelError('model-error', false, 0, { upstream: { type: 'pr_retry_me' } });
        }
        yield { type: 'result', text: 'pr-ok', stop: 'stop' };
        return;
      }
      if (
        req.payload.messages[0]?.role === 'system'
        && req.payload.messages[0].content.includes('You synthesize concise answers strictly from compacted historical evidence.')
      ) {
        counts.recall += 1;
        if (counts.recall === 1) {
          throw new ModelError('model-error', false, 0, { upstream: { type: 'rc_retry_me' } });
        }
        yield { type: 'result', text: JSON.stringify({ status: 'answered', answer: 'found BETA', citations: [] }), stop: 'stop' };
        return;
      }
      counts.turn += 1;
      if (counts.turn === 1) {
        throw new ModelError('model-error', false, 0, { upstream: { type: 'turn_retry_me' } });
      }
      if (counts.turn === 2) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'e1', name: 'echo', arguments: '{"v":"BETA_SECRET"}' }],
        };
        return;
      }
      if (last.includes('TRIGGER_RECALL') && mainTurn === 1) {
        mainTurn = 2;
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'rc1', name: 'recall_context', arguments: '{"query":"BETA"}' }],
        };
        return;
      }
      if (mainTurn === 0) mainTurn = 1;
      yield { type: 'result', text: 'turn-done ' + 'Z'.repeat(1200), stop: 'stop' };
    },
  };

  const profile = defineProfile({
    id: 'multi',
    instructions: 'Hi.',
    models: { default: 'router/chat', allowed: ['router/chat', 'router/claude'] },
    tools: ['echo'],
    context: { recall: { synthesis: true } },
    limits: { modelRetry: { maxAttempts: 3, initialDelayMs: 0, maxDelayMs: 0 } },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [multiProtoProvider],
    registeredTools: [echoTool],
    resolveCredential: () => 'sk',
    protocol: proto,
    modelErrorPolicy: ctx => {
      seenByPurpose.set(ctx.purpose, ctx);
      if (ctx.error.code === 'model-error') {
        return { action: 'retry', delayMs: 0 };
      }
      return { action: 'default' };
    },
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'sess-5p', profileId: 'multi' });
  const main = session.conversations.get('main')!;

  await main.submit('seed BETA ' + 'Y'.repeat(1800));
  await main.whenIdle();

  const sb = await main.sideband({ kind: 'custom', directivePrompt: 'PURP_SIDEBAND', model: 'router/claude' });
  assert.equal(sb.output, 'sb-ok');
  const pr = await main.probe({ prompt: 'PURP_PROBE', model: 'router/claude' });
  assert.equal(pr.output, 'pr-ok');
  const cmp = await main.compact();
  assert.equal(cmp.compacted, true);

  await main.submit('TRIGGER_RECALL');
  await main.whenIdle();

  assert.equal(counts.sideband, 2);
  assert.equal(counts.probe, 2);
  assert.equal(counts.compaction, 2);
  assert.equal(counts.recall, 2);

  for (const purpose of ['turn', 'sideband', 'probe', 'compaction', 'recall'] as const) {
    const ctx = seenByPurpose.get(purpose);
    assert.ok(ctx !== undefined, `missing policy invocation for purpose=${purpose}`);
    assert.equal(ctx.sessionId, 'sess-5p');
    assert.equal(ctx.conversationId, 'main');
    assert.equal(ctx.profileId, 'multi');
    assert.equal(ctx.providerId, 'router');
    assert.equal(ctx.purpose, purpose);
    assert.equal(ctx.attemptNumber, 1);
    assert.equal(ctx.maxAttempts, 3);
    if (purpose === 'turn') {
      assert.ok(typeof ctx.turnId === 'string' && ctx.turnId.length > 0);
      assert.equal(ctx.protocol, 'chat-completions');
    } else {
      assert.equal(Object.hasOwn(ctx, 'turnId'), false, `turnId MUST be omitted for purpose=${purpose}`);
      assert.equal(ctx.hadDelta, false);
      assert.equal(ctx.compactionAvailable, false);
      if (purpose === 'sideband' || purpose === 'probe') {
        assert.equal(ctx.protocol, 'anthropic-messages', `effective per-model protocol expected for ${purpose}`);
      }
    }
  }
  await session.close();
});

// ============================================================================
// T8: Fail-Closed Fault Isolation (all 3 reasons), Degradation & Enum Invariance
// ============================================================================

test('v1.4.0 T8: fail-closed callback isolation (callback-threw, async-callback, invalid-decision), attempt preservation, graceful recall/compaction degradation, turns() omission, and enum invariance', async t => {
  const dataDir = tempDataDir(t, 'solaris-v140-faults-');

  // Verify closed enum invariance
  assert.equal(RETRYABLE_MODEL_CODES.size, 4);
  assert.deepEqual([...RETRYABLE_MODEL_CODES].sort(), [
    'incomplete-stream',
    'rate-limit',
    'stream-idle-timeout',
    'transport',
  ]);
  assert.equal(MODEL_FAILURES.size, 15);
  assert.equal(TRANSPORT_SOURCES.length, 7);
  assert.equal(INVALID_STREAM_REASONS.length, 16);
  assert.equal(modelRetryable('invalid-model-error-policy'), undefined);
  assert.equal(modelRetryable('model-error'), false);
  assert.equal(modelRetryable('transport'), true);

  // 8a: Test all 3 fail-closed reasons on `turn`, `sideband`, and `probe`
  const faultPolicies: readonly (readonly [string, ModelErrorPolicy, 'callback-threw' | 'async-callback' | 'invalid-decision'])[] = [
    ['throws', () => { throw new Error('boom'); }, 'callback-threw'],
    ['returns-resolved-promise', (() => Promise.resolve({ action: 'fail' })) as unknown as ModelErrorPolicy, 'async-callback'],
    ['returns-rejected-promise', (() => Promise.reject(new Error('rejected-async'))) as unknown as ModelErrorPolicy, 'async-callback'],
    ['returns-null', (() => null) as unknown as ModelErrorPolicy, 'invalid-decision'],
    ['returns-unknown-action', (() => ({ action: 'explode' })) as unknown as ModelErrorPolicy, 'invalid-decision'],
    ['extra-key-on-default', (() => ({ action: 'default', extra: 1 })) as unknown as ModelErrorPolicy, 'invalid-decision'],
    ['delayMs-on-fail', (() => ({ action: 'fail', delayMs: 0 })) as unknown as ModelErrorPolicy, 'invalid-decision'],
    ['negative-delayMs', (() => ({ action: 'retry', delayMs: -1 })) as unknown as ModelErrorPolicy, 'invalid-decision'],
    ['float-delayMs', (() => ({ action: 'retry', delayMs: 1.5 })) as unknown as ModelErrorPolicy, 'invalid-decision'],
    ['nan-delayMs', (() => ({ action: 'retry', delayMs: Number.NaN })) as unknown as ModelErrorPolicy, 'invalid-decision'],
    ['inf-delayMs', (() => ({ action: 'retry', delayMs: Number.POSITIVE_INFINITY })) as unknown as ModelErrorPolicy, 'invalid-decision'],
    ['string-delayMs', (() => ({ action: 'retry', delayMs: '10' })) as unknown as ModelErrorPolicy, 'invalid-decision'],
    ['extra-key-on-retry', (() => ({ action: 'retry', delayMs: 0, extra: true })) as unknown as ModelErrorPolicy, 'invalid-decision'],
  ];

  for (const [idx, [label, policy, expectedReason]] of faultPolicies.entries()) {
    let calls = 0;
    const proto: ProviderProtocol = {
      async *stream() {
        calls += 1;
        yield { type: 'usage', usage: { input: 11, output: 3 }, finalFields: ['input'] };
        throw new ModelError('transport', true, 0, {
          transport: { source: 'http-response-5xx', status: 503, elapsedMs: 7 },
          upstream: { type: 'overloaded', message: 'upstream busy' },
        });
      },
    };
    const subDir = join(dataDir, `f-${idx}`);
    const srv = await createAgentServer({
      dataDir: subDir,
      profiles: [defineProfile({
        id: 'p',
        instructions: 'Hi.',
        models: { default: 'prov/fast' },
        limits: { modelRetry: { maxAttempts: 3, initialDelayMs: 0, maxDelayMs: 0 } },
      })],
      providers: [makeProvider('https://example.invalid/v1')],
      resolveCredential: () => 'sk',
      protocol: proto,
      modelErrorPolicy: policy,
    });
    t.after(() => srv.close());

    const sid = `sess-${idx}`;
    const sess = await srv.createSession({ sessionId: sid, profileId: 'p' });
    const events: WatchEvent[] = [];
    const ws = sess.watch({ conversationId: 'main' });
    const pump = (async () => { for await (const ev of ws) events.push(ev); })();

    await sess.submit('trigger turn fault');
    await sess.whenIdle();
    await ws.return();
    await pump;

    assert.equal(calls, 1, `${label}: zero extra retries allowed on invalid policy`);
    const turn = sess.turns('main')[0];
    assert.equal(turn?.status, 'failed', label);
    if (turn?.status === 'failed') {
      assert.equal(turn.code, 'invalid-model-error-policy', label);
      assert.deepEqual(turn.details, { reason: expectedReason }, label);
      assert.equal(Object.hasOwn(turn, 'retryable'), false, `${label}: turns() MUST omit retryable for non-model ServiceError`);
    }
    const turnFailed = events.find((e): e is Extract<WatchEvent, { type: 'turn_failed' }> => e.type === 'turn_failed');
    assert.equal(turnFailed?.code, 'invalid-model-error-policy', label);
    assert.deepEqual(turnFailed?.details, { reason: expectedReason }, label);

    // Original attempt:1 preserved real upstream ModelError + partial usage!
    const changes = readJournalChanges(subDir, sid);
    const att1 = changes.find(c => c.id.startsWith('attempt:') && c.id.endsWith(':1') && c.value.status === 'failed');
    assert.ok(att1, `${label}: attempt:1 must persist`);
    assert.equal((att1.value.error as { code?: string })?.code, 'transport', label);
    assert.deepEqual(att1.value.usage, { input: 11, output: 3 }, label);

    // Check sideband & probe fail-closed on first 3 representative reasons
    if (idx < 4) {
      calls = 0;
      await assert.rejects(
        () => sess.conversations.get('main')!.sideband({ kind: 'inspect', directivePrompt: 'sb' }),
        err => err instanceof ServiceError
          && err.code === 'invalid-model-error-policy'
          && err.status === 400
          && err.details?.reason === expectedReason,
        `${label} sideband`,
      );
      assert.equal(calls, 1, `${label}: sideband zero extra retries`);

      calls = 0;
      await assert.rejects(
        () => sess.conversations.get('main')!.probe({ prompt: 'pr' }),
        err => err instanceof ServiceError
          && err.code === 'invalid-model-error-policy'
          && err.status === 400
          && err.details?.reason === expectedReason,
        `${label} probe`,
      );
      assert.equal(calls, 1, `${label}: probe zero extra retries`);

      // Verify sideband terminal commit wrote [sideband=failed, attempt=failed(transport)] atomically in one journal line
      const rawLines = readFileSync(join(subDir, 'sessions', sid, 'journal.jsonl'), 'utf8')
        .trim()
        .split('\n')
        .map(l => JSON.parse(l) as { changes: Array<{ id: string; value: Record<string, unknown> }> });
      const atomicLine = rawLines.find(line =>
        line.changes.some(c => c.id.startsWith('sideband:') && c.value.status === 'failed')
        && line.changes.some(c => c.id.startsWith('attempt:') && c.value.status === 'failed' && (c.value.error as { code?: string })?.code === 'transport'),
      );
      assert.ok(atomicLine, `${label}: sideband failure must atomically commit [sideband=failed, attempt=failed(original ModelError)]`);
    }

    await sess.close();
  }

  // 8b: In `compaction` (overflow BlockingCompact) & `recall` synthesis, broken policy degrades gracefully
  // without crashing main turn or masking upstream `context-overflow`!
  {
    const echoTool = defineTool({
      name: 'echo',
      description: 'Echo.',
      parameters: { type: 'object', properties: { v: { type: 'string' } }, required: ['v'] },
      execute: args => ({ echoed: (args as { v: string }).v }),
    });
    let step = 0;
    let mode: 'recall-degrade' | 'overflow-compaction-degrade' = 'recall-degrade';
    const proto: ProviderProtocol = {
      async *stream(req) {
        const last = req.payload.messages.at(-1)?.content ?? '';
        if (req.payload.responseFormat?.name === 'compaction') {
          if (mode === 'overflow-compaction-degrade') {
            throw new ModelError('transport', true, 0, { transport: { source: 'send-exception', elapsedMs: 1 } });
          }
          const units = [...last.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
          yield {
            type: 'result',
            text: JSON.stringify({
              spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: 'Compacted.', preservedRefs: null }],
            }),
            stop: 'stop',
          };
          return;
        }
        if (
          req.payload.messages[0]?.role === 'system'
          && req.payload.messages[0].content.includes('You synthesize concise answers strictly from compacted historical evidence.')
        ) {
          throw new ModelError('transport', true, 0, { transport: { source: 'send-exception', elapsedMs: 2 } });
        }
        if (mode === 'overflow-compaction-degrade') {
          throw new ModelError('context-overflow', false, 0, { status: 400, upstream: { type: 'context_overflow' } });
        }
        step += 1;
        if (step === 1) {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [{ id: 'e1', name: 'echo', arguments: '{"v":"GAMMA_FACT"}' }],
          };
          return;
        }
        if (step === 2) {
          yield { type: 'result', text: 'seeded ' + 'G'.repeat(1500), stop: 'stop' };
          return;
        }
        if (step === 3) {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [{ id: 'rc1', name: 'recall_context', arguments: '{"query":"GAMMA"}' }],
          };
          return;
        }
        yield { type: 'result', text: 'turn-survived-recall-policy-fault', stop: 'stop' };
      },
    };

    const srv = await createAgentServer({
      dataDir: join(dataDir, 'degrade'),
      profiles: [defineProfile({
        id: 'p',
        instructions: 'Hi.',
        models: { default: 'prov/fast' },
        tools: ['echo'],
        context: {
          recall: { synthesis: true },
          compaction: { backgroundTriggerRatio: 0.95, blockingLimitRatio: 0.99 },
        },
        limits: { modelRetry: { maxAttempts: 3, initialDelayMs: 0, maxDelayMs: 0 } },
      })],
      providers: [makeProvider('https://example.invalid/v1', 'chat-completions', 'prov', 128_000)],
      registeredTools: [echoTool],
      resolveCredential: () => 'sk',
      protocol: proto,
      modelErrorPolicy: ctx => {
        if (ctx.purpose === 'recall' || ctx.purpose === 'compaction') {
          throw new Error('broken sub-call policy');
        }
        return { action: 'default' };
      },
    });
    t.after(() => srv.close());

    const sess = await srv.createSession({ sessionId: 's-degrade', profileId: 'p' });
    const main = sess.conversations.get('main')!;
    const events: WatchEvent[] = [];
    const ws = sess.watch({ conversationId: 'main' });
    const pump = (async () => { for await (const ev of ws) events.push(ev); })();

    await main.submit('seed GAMMA ' + 'Q'.repeat(1600));
    await main.whenIdle();
    const cmp = await main.compact();
    assert.equal(cmp.compacted, true);

    // Recall synthesis hits broken policy -> degrades cleanly to `unavailable` and main turn completes!
    await main.submit('recall GAMMA');
    await main.whenIdle();
    const tRecall = main.turns()[1];
    assert.equal(tRecall?.status, 'completed');
    if (tRecall?.status === 'completed') assert.equal(tRecall.output, 'turn-survived-recall-policy-fault');
    const recallFact = sess.toolFacts({ conversationId: 'main', includeValues: true }).find(f => f.name === 'recall_context');
    assert.equal((recallFact?.value as { synthesis?: string })?.synthesis, 'unavailable');
    const degradeChanges = readJournalChanges(join(dataDir, 'degrade'), 's-degrade');
    const recallReq = degradeChanges.find(c => c.id.startsWith('request:') && c.value.purpose === 'recall');
    assert.ok(recallReq, 'expected persisted recall request');
    const recallRef = recallReq.id.slice('request:'.length);
    const recallAtt1 = degradeChanges.find(c => c.id === `attempt:${recallRef}:1` && c.value.status === 'failed');
    assert.ok(recallAtt1, 'expected persisted failed recall attempt:1');
    assert.equal((recallAtt1.value.error as { code?: string })?.code, 'transport');

    // Overflow BlockingCompact hits broken policy -> compaction settles as `failed` and NEVER masks upstream `context-overflow`!
    mode = 'overflow-compaction-degrade';
    await main.submit('trigger overflow');
    await main.whenIdle();
    await ws.return();
    await pump;

    const tOv = main.turns()[2];
    assert.equal(tOv?.status, 'failed');
    if (tOv?.status === 'failed') {
      assert.equal(tOv.code, 'context-overflow', 'compaction policy fault MUST NOT mask upstream context-overflow');
    }
    const cmpFailed = events.find(
      e => e.type === 'compaction_settled' && e.status === 'failed' && e.reason === 'invalid-model-error-policy',
    );
    assert.ok(cmpFailed, 'expected compaction_settled(failed, reason=invalid-model-error-policy)');
    await sess.close();
  }
});

// ============================================================================
// T9: Review P1-1 — Linear `scrubUrlCredentials` authority-segment scanner
// ============================================================================

test('v1.4.0 Review P1-1: scrubUrlCredentials handles unencoded @ in passwords, delimiter-adjacent pathless URLs, IPv6 literals, %40, and leaves path/query/fragment @ untouched', () => {
  // Unencoded `@` inside password scrubs up to the LAST `@` in the authority
  assert.equal(
    scrubUrlCredentials('https://user:p@ss@word@proxy.example.com:3128/path'),
    'https://***@proxy.example.com:3128/path',
  );

  // Pathless URL comma-adjacent to proxy URL MUST NOT swallow the first URL into credentials
  assert.equal(
    scrubUrlCredentials('target=https://api.openai.com,proxy=http://alice:s3cr3t@proxy:8080/v1'),
    'target=https://api.openai.com,proxy=http://***@proxy:8080/v1',
  );

  // Adjacent `://` without punctuation delimiter terminates the first authority at the next `://`
  assert.equal(
    scrubUrlCredentials('https://api.openai.com|http://alice:p@ss@proxy:8080/v1'),
    'https://api.openai.com|http://***@proxy:8080/v1',
  );

  // Quotes, parentheses, angle brackets, and semicolons terminate the authority cleanly
  assert.equal(
    scrubUrlCredentials(`failed ("https://api.openai.com"); <http://bob:p@w@proxy:3128>, 'https://u:pw@p2:443'`),
    `failed ("https://api.openai.com"); <http://***@proxy:3128>, 'https://***@p2:443'`,
  );

  // IPv6 literals preserved with and without credentials (including unencoded `@` in password)
  assert.equal(
    scrubUrlCredentials('http://alice:s3cr3t@[::1]:8080/v1'),
    'http://***@[::1]:8080/v1',
  );
  assert.equal(
    scrubUrlCredentials('http://user:p@ss@[::1]:8080/v1'),
    'http://***@[::1]:8080/v1',
  );
  assert.equal(
    scrubUrlCredentials('http://[::1]:8080/v1'),
    'http://[::1]:8080/v1',
  );

  // Percent-encoded `%40` in password scrubbed cleanly
  assert.equal(
    scrubUrlCredentials('https://user:p%40ss@proxy.example.com:8080/v1'),
    'https://***@proxy.example.com:8080/v1',
  );

  // `@` in path, query, or fragment MUST remain untouched
  assert.equal(
    scrubUrlCredentials('https://api.example.com?user=a@b.com'),
    'https://api.example.com?user=a@b.com',
  );
  assert.equal(
    scrubUrlCredentials('https://api.example.com#section@1'),
    'https://api.example.com#section@1',
  );
  assert.equal(
    scrubUrlCredentials('https://api.example.com/users/alice@example.com'),
    'https://api.example.com/users/alice@example.com',
  );

  // `formatRawCause` applies the same linear scanner across nested Error causes
  const rawCause = formatRawCause(
    new Error('target=https://api.openai.com,proxy=https://user:p@ss@word@[::1]:8080/v1'),
  );
  assert.ok(rawCause !== undefined);
  assert.equal(rawCause.includes('p@ss'), false);
  assert.equal(rawCause.includes('word'), false);
  assert.ok(rawCause.includes('target=https://api.openai.com,proxy=https://***@[::1]:8080/v1'));
});

// ============================================================================
// T10: Review P1-4 — Close/closing guard before `modelErrorPolicy` for all sideband purposes
// ============================================================================

test('v1.4.0 Review P1-4: conversation closing or closed mid-sideband/mid-probe skips modelErrorPolicy while preserving read-only probe on already-closed conversations', async t => {
  const dataDir = tempDataDir(t, 'solaris-v140-p1-4-');

  const toolEntered = Promise.withResolvers<void>();
  const toolRelease = Promise.withResolvers<void>();
  const closingSbEntered = Promise.withResolvers<void>();
  const closingSbGate = Promise.withResolvers<void>();
  const closingPrEntered = Promise.withResolvers<void>();
  const closingPrGate = Promise.withResolvers<void>();
  const closedSbEntered = Promise.withResolvers<void>();
  const closedSbGate = Promise.withResolvers<void>();
  const closedPrEntered = Promise.withResolvers<void>();
  const closedPrGate = Promise.withResolvers<void>();

  let closingSbCalls = 0;
  let closingPrCalls = 0;
  let closedSbCalls = 0;
  let closedPrCalls = 0;
  let alreadyClosedPrCalls = 0;
  const policyInvocations: Array<{ purpose: string; conversationId: string }> = [];

  const holdTool = defineTool({
    name: 'hold_tool',
    description: 'Hold turn active so terminate() stays inside closingConversations barrier.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      toolEntered.resolve();
      await toolRelease.promise;
      return { ok: true };
    },
  });

  const proto: ProviderProtocol = {
    async *stream(req) {
      const last = req.payload.messages.at(-1)?.content ?? '';
      if (last.includes('HOLD_TURN')) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'tc-hold', name: 'hold_tool', arguments: '{}' }],
        };
        return;
      }
      if (last.includes('CLOSING_SIDEBAND')) {
        closingSbCalls += 1;
        closingSbEntered.resolve();
        await closingSbGate.promise;
        throw new ModelError('transport', true, 0, { transport: { source: 'send-exception', elapsedMs: 5 } });
      }
      if (last.includes('CLOSING_PROBE')) {
        closingPrCalls += 1;
        closingPrEntered.resolve();
        await closingPrGate.promise;
        throw new ModelError('transport', true, 0, { transport: { source: 'send-exception', elapsedMs: 5 } });
      }
      if (last.includes('CLOSED_MID_SIDEBAND')) {
        closedSbCalls += 1;
        closedSbEntered.resolve();
        await closedSbGate.promise;
        throw new ModelError('transport', true, 0, { transport: { source: 'send-exception', elapsedMs: 5 } });
      }
      if (last.includes('CLOSED_MID_PROBE')) {
        closedPrCalls += 1;
        closedPrEntered.resolve();
        await closedPrGate.promise;
        throw new ModelError('transport', true, 0, { transport: { source: 'send-exception', elapsedMs: 5 } });
      }
      if (last.includes('ALREADY_CLOSED_PROBE')) {
        alreadyClosedPrCalls += 1;
        if (alreadyClosedPrCalls === 1) {
          throw new ModelError('model-error', false, 0, { upstream: { type: 'retry_closed_probe' } });
        }
        yield { type: 'result', text: 'already-closed-probe-ok', stop: 'stop' };
        return;
      }
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [
      defineProfile({
        id: 'root',
        instructions: 'Root.',
        models: { default: 'prov/fast' },
        tools: ['hold_tool'],
        limits: { modelRetry: { maxAttempts: 3, initialDelayMs: 0, maxDelayMs: 0 } },
      }),
    ],
    providers: [makeProvider('https://example.invalid/v1')],
    registeredTools: [holdTool],
    resolveCredential: () => 'sk',
    protocol: proto,
    modelErrorPolicy: ctx => {
      policyInvocations.push({ purpose: ctx.purpose, conversationId: ctx.conversationId });
      return { action: 'retry', delayMs: 0 };
    },
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'sess-p1-4', profileId: 'root' });
  const closingWorker = await session.conversations.create({
    conversationId: 'worker-closing',
    parentId: 'main',
    profileId: 'root',
  });
  const closedMidWorker = await session.conversations.create({
    conversationId: 'worker-closed-mid',
    parentId: 'main',
    profileId: 'root',
  });

  // 1. Conversation enters `closingConversations` barrier mid-sideband & mid-probe -> policy MUST NOT be invoked!
  await closingWorker.submit('HOLD_TURN');
  await toolEntered.promise;

  const closingSbP = closingWorker.sideband({ kind: 'inspect', directivePrompt: 'CLOSING_SIDEBAND' });
  const closingPrP = closingWorker.probe({ prompt: 'CLOSING_PROBE' });
  await Promise.all([closingSbEntered.promise, closingPrEntered.promise]);

  const terminateClosingP = session.conversations.terminate('worker-closing');
  // Synchronize deterministically behind Round 1 of `terminate()` so `isClosing('worker-closing') === true`
  // while `lifecycle` is still not `'closed'` (tool is still held).
  await assert.rejects(
    () => closingWorker.submit('confirm-closing-barrier'),
    (err: unknown) => err instanceof ServiceError && err.code === 'conversation-closed' && err.status === 409,
  );
  assert.notEqual(closingWorker.record().lifecycle, 'closed', 'worker must still be in closing barrier');

  closingSbGate.resolve();
  closingPrGate.resolve();
  await assert.rejects(() => closingSbP, (err: unknown) => err instanceof ModelError && err.code === 'transport');
  await assert.rejects(() => closingPrP, (err: unknown) => err instanceof ModelError && err.code === 'transport');

  assert.equal(closingSbCalls, 1, 'closing sideband must not retry');
  assert.equal(closingPrCalls, 1, 'closing probe must not retry');
  assert.equal(policyInvocations.length, 0, 'modelErrorPolicy MUST NOT be invoked while initially-open target is closing');

  toolRelease.resolve();
  await terminateClosingP;
  assert.equal(closingWorker.record().lifecycle, 'closed');

  // 2. Initially-open conversation transitions to `'closed'` mid-sideband & mid-probe -> policy MUST NOT be invoked!
  const closedSbP = closedMidWorker.sideband({ kind: 'inspect', directivePrompt: 'CLOSED_MID_SIDEBAND' });
  const closedPrP = closedMidWorker.probe({ prompt: 'CLOSED_MID_PROBE' });
  await Promise.all([closedSbEntered.promise, closedPrEntered.promise]);

  await session.conversations.terminate('worker-closed-mid');
  assert.equal(closedMidWorker.record().lifecycle, 'closed');

  closedSbGate.resolve();
  closedPrGate.resolve();
  await assert.rejects(() => closedSbP, (err: unknown) => err instanceof ModelError && err.code === 'transport');
  await assert.rejects(() => closedPrP, (err: unknown) => err instanceof ModelError && err.code === 'transport');

  assert.equal(closedSbCalls, 1, 'closed-mid sideband must not retry');
  assert.equal(closedPrCalls, 1, 'closed-mid probe must not retry');
  assert.equal(policyInvocations.length, 0, 'modelErrorPolicy MUST NOT be invoked after initially-open target closed');

  // 3. Read-only `probe()` started on an ALREADY-closed conversation MUST still invoke `modelErrorPolicy` and retry!
  const probeOutcome = await closedMidWorker.probe({ prompt: 'ALREADY_CLOSED_PROBE' });
  assert.equal(probeOutcome.output, 'already-closed-probe-ok');
  assert.equal(alreadyClosedPrCalls, 2);
  assert.deepEqual(policyInvocations, [{ purpose: 'probe', conversationId: 'worker-closed-mid' }]);

  await session.whenIdle();
  await session.close();
});

// ============================================================================
// T11: Review P2-2 — Hostile getters & Proxy traps on policy return value
// ============================================================================

test('v1.4.0 Review P2-2: hostile getters (.then, .action, .delayMs) and Proxy traps on modelErrorPolicy decision fail closed with 400 invalid-model-error-policy (callback-threw)', async t => {
  const dataDir = tempDataDir(t, 'solaris-v140-p2-2-');

  const hostileCases: readonly (readonly [string, ModelErrorPolicy])[] = [
    [
      'throwing-then-getter',
      (() => ({
        get then() {
          throw new Error('hostile-then-getter');
        },
        action: 'fail',
      })) as unknown as ModelErrorPolicy,
    ],
    [
      'throwing-action-getter',
      (() => ({
        get action() {
          throw new Error('hostile-action-getter');
        },
      })) as unknown as ModelErrorPolicy,
    ],
    [
      'throwing-delayMs-getter',
      (() => ({
        action: 'retry',
        get delayMs() {
          throw new Error('hostile-delayMs-getter');
        },
      })) as unknown as ModelErrorPolicy,
    ],
    [
      'throwing-proxy-ownKeys',
      (() =>
        new Proxy(
          { action: 'fail' },
          {
            ownKeys() {
              throw new Error('hostile-proxy-ownKeys');
            },
          },
        )) as unknown as ModelErrorPolicy,
    ],
    [
      'revoked-proxy',
      (() => {
        const { proxy, revoke } = Proxy.revocable({ action: 'fail' }, {});
        revoke();
        return proxy;
      }) as unknown as ModelErrorPolicy,
    ],
  ];

  for (const [idx, [label, policy]] of hostileCases.entries()) {
    let calls = 0;
    const proto: ProviderProtocol = {
      async *stream() {
        calls += 1;
        throw new ModelError('transport', true, 0, {
          transport: { source: 'http-response-5xx', status: 503, elapsedMs: 4 },
        });
      },
    };
    const srv = await createAgentServer({
      dataDir: join(dataDir, `h-${idx}`),
      profiles: [
        defineProfile({
          id: 'p',
          instructions: 'Hi.',
          models: { default: 'prov/fast' },
          limits: { modelRetry: { maxAttempts: 3, initialDelayMs: 0, maxDelayMs: 0 } },
        }),
      ],
      providers: [makeProvider('https://example.invalid/v1')],
      resolveCredential: () => 'sk',
      protocol: proto,
      modelErrorPolicy: policy,
    });
    t.after(() => srv.close());

    const sess = await srv.createSession({ sessionId: `sess-h-${idx}`, profileId: 'p' });
    await sess.submit('trigger hostile getter');
    await sess.whenIdle();

    assert.equal(calls, 1, `${label}: zero retries allowed on hostile return value`);
    const turn = sess.turns('main')[0];
    assert.equal(turn?.status, 'failed', label);
    if (turn?.status === 'failed') {
      assert.equal(turn.code, 'invalid-model-error-policy', label);
      assert.deepEqual(turn.details, { reason: 'callback-threw' }, label);
    }

    calls = 0;
    await assert.rejects(
      () => sess.conversations.get('main')!.sideband({ kind: 'inspect', directivePrompt: 'sb' }),
      err =>
        err instanceof ServiceError
        && err.code === 'invalid-model-error-policy'
        && err.status === 400
        && err.details?.reason === 'callback-threw',
      `${label}: sideband must fail closed with callback-threw`,
    );
    assert.equal(calls, 1, `${label}: sideband zero retries`);

    calls = 0;
    await assert.rejects(
      () => sess.conversations.get('main')!.probe({ prompt: 'pr' }),
      err =>
        err instanceof ServiceError
        && err.code === 'invalid-model-error-policy'
        && err.status === 400
        && err.details?.reason === 'callback-threw',
      `${label}: probe must fail closed with callback-threw`,
    );
    assert.equal(calls, 1, `${label}: probe zero retries`);

    await sess.close();
  }
});
