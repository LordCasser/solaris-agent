/** v0.13.0 comprehensive contract & adversarial tests:
 *  - Profile.limits.modelRetry validation (defineProfile + surface snapshot), canonical updateSurface, zero v6 409, updateLimits strictness
 *  - Zero-dep HTTP Retry-After parsing (delta-seconds, overflow saturation, duplicate headers, strict RFC 7231 IMF-fixdate)
 *  - Bounded prose-free ModelError.details across all 3 protocols (transport, incomplete-stream, stream-idle-timeout, rate-limit, model-error, 2xx non-SSE invalid-stream)
 *  - Zero default stderr emission (real child process fd 2 proof) + installTransportDiagnostics test sink
 *  - Code-keyed publicDiagnostics(code, details) & L2 runAttempt empty-stream + strict preemption precedence
 *  - Multi-attempt in-step retry loop across turn/sideband/probe/compaction/recall, 17th Watch event attempt_retry, mid-stream hadDelta & retryOnMidStream, credential rotation, 0ms sleep preemption, maxTurnModelCalls non-masking/non-leak, turnDurationMs bounds, sideband sleep-cancel guard, multi-attempt recovery, and 15-code protocol-vs-table parity. */
import assert from 'node:assert/strict';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { execFileSync, spawn } from 'node:child_process';
import http from 'node:http';
import { readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { fileURLToPath } from 'node:url';

import {
  createAgentServer,
  createDefaultProtocol,
  defaultProtocol,
  defineProfile,
  defineTool,
  ModelError,
  ServiceError,
  useClock,
  type AttemptRetryWatchEvent,
  type Clock,
  type CustomProxyConfig,
  type DefaultProtocolOptions,
  type ModelEvent,
  type ModelRequest,
  type ProfileDefinition,
  type Provider,
  type ProviderProtocol,
  type ProxyConfig,
  type Timer,
  type UsageWatchEvent,
  type WatchEvent,
} from '../src/index.js';
import { decorateTimeline } from '../src/session/timeline.js';
import { AttemptAborted,
  createStreamIdleWatchdog,
  failedAttempt,
  pendingAttempt,
  publicDiagnostics,
  runAttempt,
  succeededAttempt,
} from '../src/llm/attempt.js';
import { anthropicMessages } from '../src/llm/anthropicMessages.js';
import { postSseRequest } from '../src/llm/httpTransport.js';
import { openaiResponses } from '../src/llm/openaiResponses.js';
import {
  chatCompletions,
  countSemantic,
  httpResponseError,
  incompleteStreamError,
  nonSseError,
  parseRetryAfterMs,
  responseError,
  streamError,
} from '../src/llm/protocol.js';
import {
  matchesNoProxy,
  normalizeProxyConfig,
  parseNoProxyRule,
  resolveProxyForRequest,
} from '../src/llm/proxy.js';
import {
  INVALID_STREAM_REASON_SET,
  installTransportDiagnostics,
  type TransportDiagnostic,
} from '../src/llm/transportDiagnostics.js';
import { MODEL_FAILURES, modelRetryable, RETRYABLE_FAILURES } from '../src/observation/views.js';
import type { FrozenRequest } from '../src/runtime/context/request.js';
import { buildHostSurfaceSnapshot } from '../src/surface/snapshot.js';
import { DEFAULT_PROVIDER, makeProfile, tempDataDir } from './fakes.js';

function makeManualClock(initialIso = '2026-06-01T00:00:00.000Z'): {
  readonly clock: Clock;
  advance(ms: number): void;
  nowMs(): number;
} {
  let currentMs = Date.parse(initialIso);
  let nextId = 1;
  const timers = new Map<number, { fireAt: number; callback: () => void }>();

  return {
    clock: {
      now: () => new Date(currentMs).toISOString(),
      callLater: (ms: number, callback: () => void): Timer => {
        const id = nextId++;
        timers.set(id, { fireAt: currentMs + Math.max(0, ms), callback });
        return { cancel: () => { timers.delete(id); } };
      },
    },
    advance(ms: number): void {
      currentMs += ms;
      while (true) {
        let ready: [number, { fireAt: number; callback: () => void }] | undefined;
        for (const entry of timers.entries()) {
          if (entry[1].fireAt <= currentMs) {
            if (ready === undefined || entry[1].fireAt < ready[1].fireAt) {
              ready = entry;
            }
          }
        }
        if (ready === undefined) break;
        timers.delete(ready[0]);
        ready[1].callback();
      }
    },
    nowMs: () => currentMs,
  };
}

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

function makeWireProvider(baseUrl: string, type: Provider['type'] = 'chat-completions'): Provider {
  return {
    id: 'prov',
    type,
    baseUrl,
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: [{ id: 'fast', contextTokens: 16384, maxOutputTokens: 1024 }],
  };
}

function makeWireRequest(baseUrl: string, type: Provider['type'] = 'chat-completions'): ModelRequest {
  return {
    provider: makeWireProvider(baseUrl, type),
    payload: {
      model: 'fast',
      messages: [{ role: 'user', content: 'hello' }],
      maxOutputTokens: 128,
    },
    secret: 'sk-wire-secret',
  };
}

const DUMMY_FROZEN: FrozenRequest = {
  requestRef: 'req-v013',
  model: 'prov/fast',
  wireModel: 'fast',
  providerId: 'prov',
  maxOutputTokens: 128,
  purpose: 'turn',
  owner: { conversationId: 'main', branchId: 'b1', submissionId: 'sub-1' },
  messages: [{ role: 'user', content: 'hi' }],
  budget: {
    contextTokens: 8192,
    estimatedInputTokens: 10,
    reservedOutputTokens: 128,
    headroomTokens: 1024,
    availableInputBudget: 7040,
    remainingInputTokens: 7030,
    ratio: 10 / 7040,
  },
  createdAt: '2026-06-01T00:00:00.000Z',
};

// ==================== 1. Profile.limits.modelRetry & Surface Canonicalization ====================

test('v0.13.0 P1: Profile.limits.modelRetry validation (defineProfile + buildHostSurfaceSnapshot), canonical updateSurface, zero v6 409, and updateLimits strictness', async t => {
  const invalidCases: unknown[] = [
    'bad',
    [],
    null,
    { unknownKey: 1 },
    { max_attempts: 2 },
    { maxAttempts: 0 },
    { maxAttempts: 11 },
    { maxAttempts: 1.5 },
    { maxAttempts: Number.NaN },
    { maxAttempts: true },
    { initialDelayMs: -1 },
    { initialDelayMs: 60_001 },
    { initialDelayMs: 1.2 },
    { maxDelayMs: -1 },
    { maxDelayMs: 300_001 },
    { retryOnMidStream: 'true' },
    { retryOnMidStream: 1 },
    // Effective delay ordering violations (even when maxAttempts === 1!)
    { initialDelayMs: 40_000 }, // > default maxDelayMs (30_000)
    { maxDelayMs: 100 }, // < default initialDelayMs (500)
    { maxAttempts: 1, initialDelayMs: 1000, maxDelayMs: 500 },
    { maxAttempts: 1, maxDelayMs: 100 },
  ];

  for (const bad of invalidCases) {
    assert.throws(
      () => defineProfile({
        id: 'p-bad',
        instructions: 'bad',
        models: { default: 'prov/fast' },
        limits: { modelRetry: bad as never },
      }),
      (err: unknown) => err instanceof ServiceError && err.code === 'invalid-profile' && err.status === 400,
      `defineProfile must reject ${JSON.stringify(bad)}`,
    );

    // Direct raw ProfileDefinition passed to buildHostSurfaceSnapshot (bypassing defineProfile) MUST also reject!
    const rawProfile = {
      id: 'p-raw',
      instructions: 'raw',
      models: { default: 'prov/fast' },
      tools: [],
      completion: { mode: 'open' as const },
      retention: 'persistent' as const,
      limits: { modelRetry: bad as never },
    } as unknown as ProfileDefinition;

    assert.throws(
      () => buildHostSurfaceSnapshot({
        generation: 1,
        providers: [DEFAULT_PROVIDER],
        profiles: [rawProfile],
        startupMcpTools: [],
        staticRegisteredTools: [],
      }),
      (err: unknown) => err instanceof ServiceError && err.code === 'invalid-profile' && err.status === 400,
      `buildHostSurfaceSnapshot must reject ${JSON.stringify(bad)}`,
    );
  }

  // Valid boundary cases
  const pZero = defineProfile({
    id: 'p-zero',
    instructions: 'ok',
    models: { default: 'prov/fast' },
    limits: { modelRetry: { maxAttempts: 1, initialDelayMs: 0, maxDelayMs: 0, retryOnMidStream: false } },
  });
  assert.deepEqual(pZero.limits.modelRetry, {
    maxAttempts: 1,
    initialDelayMs: 0,
    maxDelayMs: 0,
    retryOnMidStream: false,
  });

  const pMax = defineProfile({
    id: 'p-max',
    instructions: 'ok',
    models: { default: 'prov/fast' },
    limits: { modelRetry: { maxAttempts: 10, initialDelayMs: 60_000, maxDelayMs: 300_000, retryOnMidStream: true } },
  });
  assert.equal(pMax.limits.modelRetry?.maxAttempts, 10);

  // Canonical descriptor equivalence in updateSurface + zero implementationHash v6 drift
  const dataDir = tempDataDir(t, 'solaris-v013-profile-');
  const proto: ProviderProtocol = {
    async *stream() {
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };

  const pOmitted = makeProfile({ id: 'main' });
  const pEmptyObj = makeProfile({ id: 'main', limits: { modelRetry: {} } });
  const pExplicitDefaults = makeProfile({
    id: 'main',
    limits: {
      modelRetry: {
        maxAttempts: 4,
        initialDelayMs: 500,
        maxDelayMs: 30_000,
        retryOnMidStream: true,
      },
    },
  });
  const pTuned = makeProfile({
    id: 'main',
    limits: { modelRetry: { maxAttempts: 2, initialDelayMs: 100 } },
  });

  const server1 = await createAgentServer({
    dataDir,
    profiles: [pOmitted],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: proto,
  });

  const s1 = await server1.createSession({ sessionId: 'v6-compat-sess', profileId: 'main' });
  await s1.submit('hello');
  await s1.whenIdle();

  // updateLimits MUST reject unknown / non-scalar keys (including modelRetry) with 400 invalid-limits!
  await assert.rejects(
    () => s1.updateLimits({ modelRetry: { maxAttempts: 2 } } as never),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-limits' && err.status === 400,
  );
  await assert.rejects(
    () => s1.updateLimits({ maxSessionTokens: 5000, modelRetry: {} } as never),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-limits' && err.status === 400,
  );
  await assert.rejects(
    () => s1.updateLimits({ maxSessionTokens: 0 }),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-limits' && err.status === 400,
  );

  // Omitted <-> {} <-> explicit defaults MUST produce changed: false!
  const up1 = await server1.updateSurface({ profiles: [pEmptyObj] });
  assert.equal(up1.changed, false);
  const up2 = await server1.updateSurface({ profiles: [pExplicitDefaults] });
  assert.equal(up2.changed, false);

  // Actual change -> changed: true!
  const up3 = await server1.updateSurface({ profiles: [pTuned] });
  assert.equal(up3.changed, true);

  // Invalid modelRetry in updateSurface -> 400 invalid-profile!
  await assert.rejects(
    () => server1.updateSurface({
      profiles: [{ ...pOmitted, limits: { modelRetry: { maxAttempts: 0 } } }],
    }),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-profile' && err.status === 400,
  );

  await s1.close();
  await server1.close();

  // Cold reopen with tuned limits.modelRetry -> ZERO 409 implementation-incompatible!
  const server2 = await createAgentServer({
    dataDir,
    profiles: [pTuned],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server2.close());
  const reopened = await server2.openSession('v6-compat-sess');
  assert.equal(reopened.view().implementation?.compatible, true);
  await reopened.submit('second turn');
  await reopened.whenIdle();
  assert.equal(reopened.turns('main').length, 2);
  await reopened.close();
});

// ==================== 2. Zero-Dep Retry-After Parsing & Bounded Protocol Diagnostics ====================

test('v0.13.0 P2: parseRetryAfterMs handles delta-seconds, overflow saturation, duplicates, and strict RFC 7231 IMF-fixdate', () => {
  const fixedNow = Date.UTC(2026, 5, 1, 12, 0, 0); // Mon, 01 Jun 2026 12:00:00 GMT

  // Delta-seconds
  assert.equal(parseRetryAfterMs('0', fixedNow), 0);
  assert.equal(parseRetryAfterMs('2', fixedNow), 2000);
  assert.equal(parseRetryAfterMs(' \t 15 \t ', fixedNow), 15_000);
  assert.equal(parseRetryAfterMs('300', fixedNow), 300_000);
  assert.equal(parseRetryAfterMs('999', fixedNow), 300_000);
  assert.equal(parseRetryAfterMs('999999999999999999999999999999', fixedNow), 300_000);
  assert.equal(parseRetryAfterMs('00000000000000000003', fixedNow), 3000);
  // JS Headers.get comma-joined duplicate headers -> parse FIRST value
  assert.equal(parseRetryAfterMs('4, 90', fixedNow), 4000);
  assert.equal(parseRetryAfterMs('0 , 60', fixedNow), 0);

  // Strict RFC 7231 IMF-fixdate
  assert.equal(parseRetryAfterMs('Mon, 01 Jun 2026 12:00:10 GMT', fixedNow), 10_000);
  assert.equal(parseRetryAfterMs('Mon, 01 Jun 2026 13:00:00 GMT', fixedNow), 300_000); // clamped
  assert.equal(parseRetryAfterMs('Mon, 01 Jun 2026 11:59:59 GMT', fixedNow), 0); // valid past date -> 0
  assert.equal(parseRetryAfterMs('Thu, 29 Feb 2024 12:00:00 GMT', fixedNow), 0); // leap year valid!
  assert.equal(parseRetryAfterMs('Mon, 01 Jun 2026 12:00:07 GMT, 99', fixedNow), 7000); // duplicate header first value

  // Strict rejections -> undefined
  const invalidHeaders = [
    null,
    undefined,
    '',
    '   \t  ',
    '-5',
    '1.5',
    '120s',
    '120 abc',
    'Sat, 29 Feb 2025 12:00:00 GMT', // non-leap year!
    'Sun, 31 Feb 2026 12:00:00 GMT', // invalid calendar day!
    'Mon, 00 Jun 2026 12:00:00 GMT',
    'Mon, 31 Jun 2026 12:00:00 GMT', // June has 30 days!
    'Mon, 01 Jun 2026 24:00:00 GMT', // HH > 23
    'Mon, 01 Jun 2026 12:60:00 GMT', // MM > 59
    'Mon, 01 Jun 2026 12:00:60 GMT', // SS > 59
    'Mon, 01 Jun 2026 12:00:10 UTC', // non-GMT!
    'Mon, 01 Jun 2026 12:00:10 PST',
    'mon, 01 Jun 2026 12:00:10 GMT', // lowercase weekday
    'Mon, 01 jun 2026 12:00:10 GMT', // lowercase month
    'Monday, 01-Jun-26 12:00:10 GMT', // RFC 850 rejected
    'Mon Jun  1 12:00:10 2026', // asctime rejected
    '2026-06-01T12:00:10Z', // ISO rejected
  ];
  for (const h of invalidHeaders) {
    assert.equal(parseRetryAfterMs(h, fixedNow), undefined, `must reject ${JSON.stringify(h)}`);
  }
});

test('v0.13.0 P2: all 3 built-in protocols attach bounded prose-free details, parse Retry-After on 429/503, and never override context-overflow', async t => {
  const protocols: ReadonlyArray<{ readonly type: Provider['type']; readonly proto: ProviderProtocol }> = [
    { type: 'chat-completions', proto: chatCompletions },
    { type: 'openai-responses', proto: openaiResponses },
    { type: 'anthropic-messages', proto: anthropicMessages },
  ];

  const runStreamErr = async (proto: ProviderProtocol, req: ModelRequest): Promise<ModelError> => {
    try {
      for await (const _ of proto.stream(req, new AbortController().signal)) {
        // consume
      }
    } catch (err) {
      assert.ok(err instanceof ModelError, `expected ModelError, got ${String(err)}`);
      return err;
    }
    assert.fail('expected stream to throw ModelError');
  };

  for (const { type, proto } of protocols) {
    // 1. HTTP 429 with Retry-After: 2 + message body (v1.1.0 retains bounded unredacted upstream.message)
    const url429Ra = await serveHttp(t, (req, res) => {
      req.resume();
      res.writeHead(429, { 'content-type': 'application/json', 'retry-after': '2' });
      res.end(JSON.stringify({ error: { message: 'SECRET_RATE_PROSE sk-999' } }));
    });
    const e429Ra = await runStreamErr(proto, makeWireRequest(url429Ra, type));
    assert.equal(e429Ra.code, 'rate-limit', type);
    assert.equal(e429Ra.retryable, true, type);
    assert.equal(e429Ra.retryAfterMs, 2000, type);
    assert.deepEqual(
      e429Ra.details,
      { status: 429, retryAfterMs: 2000, upstream: { message: 'SECRET_RATE_PROSE sk-999' } },
      type,
    );

    // 2. HTTP 429 WITHOUT Retry-After -> omit retryAfterMs while preserving upstream.message
    const url429NoRa = await serveHttp(t, (req, res) => {
      req.resume();
      res.writeHead(429, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { message: 'slow down' } }));
    });
    const e429NoRa = await runStreamErr(proto, makeWireRequest(url429NoRa, type));
    assert.equal(e429NoRa.code, 'rate-limit', type);
    assert.equal(e429NoRa.retryAfterMs, 0, type);
    assert.deepEqual(e429NoRa.details, { status: 429, upstream: { message: 'slow down' } }, type);
    assert.equal(Object.hasOwn(e429NoRa.details ?? {}, 'retryAfterMs'), false, type);

    // 3. HTTP 429 with Retry-After: 0 -> explicit 0 preserved in details!
    const url429Zero = await serveHttp(t, (req, res) => {
      req.resume();
      res.writeHead(429, { 'content-type': 'application/json', 'retry-after': '0' });
      res.end('{}');
    });
    const e429Zero = await runStreamErr(proto, makeWireRequest(url429Zero, type));
    assert.equal(e429Zero.retryAfterMs, 0, type);
    assert.deepEqual(e429Zero.details, { status: 429, retryAfterMs: 0 }, type);

    // 4. HTTP 503 with Retry-After: 3 -> transport + retryAfterMs=3000 + details.transport + details.upstream
    const url503 = await serveHttp(t, (req, res) => {
      req.resume();
      res.writeHead(503, { 'content-type': 'application/json', 'retry-after': '3' });
      res.end(JSON.stringify({ error: { message: 'SECRET_503_BODY' } }));
    });
    const e503 = await runStreamErr(proto, makeWireRequest(url503, type));
    assert.equal(e503.code, 'transport', type);
    assert.equal(e503.retryable, true, type);
    assert.equal(e503.retryAfterMs, 3000, type);
    assert.equal(e503.details?.transport?.source, 'http-response-5xx', type);
    assert.equal(e503.details?.transport?.status, 503, type);
    assert.equal(typeof e503.details?.transport?.elapsedMs, 'number', type);
    assert.deepEqual(e503.details?.upstream, { message: 'SECRET_503_BODY' }, type);

    // 5. HTTP 503 whose body overrides to context-overflow -> MUST NOT carry retryAfterMs or details.transport!
    const url503Overflow = await serveHttp(t, (req, res) => {
      req.resume();
      res.writeHead(503, { 'content-type': 'application/json', 'retry-after': '5' });
      res.end(JSON.stringify({ error: { code: 'context_overflow', message: 'too many tokens' } }));
    });
    const e503Ov = await runStreamErr(proto, makeWireRequest(url503Overflow, type));
    assert.equal(e503Ov.code, 'context-overflow', type);
    assert.equal(e503Ov.retryable, false, type);
    assert.equal(e503Ov.retryAfterMs, 0, type);
    assert.equal(e503Ov.details?.transport, undefined, type);
    assert.equal(e503Ov.details?.status, undefined, type);
    assert.deepEqual(e503Ov.details, { upstream: { code: 'context_overflow', message: 'too many tokens' } }, type);

    // 6. 2xx non-SSE non-error JSON -> invalid-stream with { status: 200, code }
    const url2xxNonSse = await serveHttp(t, (req, res) => {
      req.resume();
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ code: 'UPSTREAM_GATEWAY_ERR', secret: 'sk-LEAK' }));
    });
    const eNonSse = await runStreamErr(proto, makeWireRequest(url2xxNonSse, type));
    assert.equal(eNonSse.code, 'invalid-stream', type);
    assert.equal(eNonSse.retryable, false, type);
    assert.deepEqual(eNonSse.details, { status: 200, code: 'UPSTREAM_GATEWAY_ERR' }, type);

    // 7. Truncated SSE stream -> incomplete-stream with { elapsedMs, bytes }
    const urlTrunc = await serveHttp(t, (req, res) => {
      req.resume();
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end('data: {"choices":[]}\n\n');
    });
    const eTrunc = await runStreamErr(proto, makeWireRequest(urlTrunc, type));
    assert.equal(eTrunc.code, 'incomplete-stream', type);
    assert.equal(eTrunc.retryable, true, type);
    assert.equal(typeof eTrunc.details?.elapsedMs, 'number', type);
    assert.ok((eTrunc.details?.bytes ?? 0) > 0, type);
  }
});

test('v0.13.0 P2: default transport diagnostics write ZERO bytes to stderr in a real child process, while test sink remains hookable', async t => {
  // 1. Test sink hookability + null restores no-op
  const captured: TransportDiagnostic[] = [];
  installTransportDiagnostics(ev => captured.push(ev));
  t.after(() => installTransportDiagnostics(null));

  const url502 = await serveHttp(t, (req, res) => {
    req.resume();
    res.writeHead(502, { 'content-type': 'text/plain' });
    res.end('bad gateway prose');
  });
  let caught: unknown;
  try {
    for await (const _ of chatCompletions.stream(makeWireRequest(url502), new AbortController().signal)) {
      // consume
    }
  } catch (err) {
    caught = err;
  }
  assert.ok(caught instanceof ModelError && caught.code === 'transport');
  assert.equal(captured.length, 1);
  assert.equal(captured[0]!.source, 'http-response-5xx');
  assert.equal(captured[0]!.status, 502);
  assert.deepEqual(caught.details?.transport, captured[0]);

  installTransportDiagnostics(null);

  // 2. Real subprocess test proving ZERO bytes written to fd 2 (stderr) on default transport failures!
  const protocolModuleUrl = new URL('../src/llm/protocol.js', import.meta.url).href;
  const script = `
    import assert from 'node:assert/strict';
    import { chatCompletions } from ${JSON.stringify(protocolModuleUrl)};
    const req = {
      provider: {
        id: 'prov',
        type: 'chat-completions',
        baseUrl: ${JSON.stringify(url502)},
        auth: { scheme: 'bearer', credentialRef: 'key' },
        models: [{ id: 'fast', contextTokens: 8192, maxOutputTokens: 256 }],
      },
      payload: { model: 'fast', messages: [{ role: 'user', content: 'hi' }], maxOutputTokens: 64 },
      secret: 'sk-test',
    };
    let err;
    try {
      for await (const _ of chatCompletions.stream(req, new AbortController().signal)) {}
    } catch (e) { err = e; }
    assert.equal(err?.code, 'transport');
    assert.equal(err?.details?.transport?.source, 'http-response-5xx');
    assert.equal(err?.details?.transport?.status, 502);

    // Also trigger send-exception on an unreachable closed port
    const badReq = { ...req, provider: { ...req.provider, baseUrl: 'http://127.0.0.1:1/v1' } };
    let err2;
    try {
      for await (const _ of chatCompletions.stream(badReq, new AbortController().signal)) {}
    } catch (e) { err2 = e; }
    assert.equal(err2?.code, 'transport');
    assert.equal(err2?.details?.transport?.source, 'send-exception');
    console.log('ZERO_STDERR_OK');
  `;
  const proc = await new Promise<{ status: number | null; stdout: string; stderr: string }>((resolve, reject) => {
    const child = spawn(process.execPath, ['--input-type=module', '-e', script], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stdout.on('data', chunk => { stdout += chunk; });
    child.stderr.on('data', chunk => { stderr += chunk; });
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
      reject(new Error(`subprocess timed out; stdout=${stdout} stderr=${stderr}`));
    }, 15_000);
    child.on('error', err => { clearTimeout(timer); reject(err); });
    child.on('close', code => { clearTimeout(timer); resolve({ status: code, stdout, stderr }); });
  });
  assert.equal(proc.status, 0, `subprocess failed: stdout=${proc.stdout} stderr=${proc.stderr}`);
  assert.ok(proc.stdout.includes('ZERO_STDERR_OK'));
  assert.equal(proc.stderr, '', `expected 0 bytes on stderr, got: ${JSON.stringify(proc.stderr)}`);
});

// ==================== 3. publicDiagnostics & L2 runAttempt Preemption / Empty-Stream ====================

test('v0.13.0 P3: code-keyed publicDiagnostics allowlist strips prose, unknown keys, and mismatched-code fields', () => {
  // transport
  assert.deepEqual(
    publicDiagnostics('transport', {
      transport: { source: 'http-response-5xx', elapsedMs: 120, bytes: 512, status: 503, message: 'SECRET' },
      extra: 'drop',
    }),
    { transport: { source: 'http-response-5xx', elapsedMs: 120, bytes: 512, status: 503 } },
  );
  // status stripped when source is not one of the 3 status sources!
  assert.deepEqual(
    publicDiagnostics('transport', {
      transport: { source: 'send-exception', elapsedMs: 15, status: 503 },
    }),
    { transport: { source: 'send-exception', elapsedMs: 15 } },
  );
  // out-of-range status stripped, unknown source rejected
  assert.equal(publicDiagnostics('transport', { transport: { source: 'bogus', elapsedMs: 10 } }), undefined);
  assert.deepEqual(
    publicDiagnostics('transport', { transport: { source: 'http-response-5xx', elapsedMs: 10, status: 400 } }),
    { transport: { source: 'http-response-5xx', elapsedMs: 10 } },
  );

  // incomplete-stream
  assert.deepEqual(
    publicDiagnostics('incomplete-stream', { elapsedMs: 400, bytes: 1024, body: 'LEAK' }),
    { elapsedMs: 400, bytes: 1024 },
  );
  assert.deepEqual(publicDiagnostics('incomplete-stream', { elapsedMs: 0 }), { elapsedMs: 0 });
  assert.equal(publicDiagnostics('incomplete-stream', { bytes: 10 }), undefined);

  // stream-idle-timeout
  assert.deepEqual(
    publicDiagnostics('stream-idle-timeout', { limit: 5000, elapsedMs: 5012, extra: 'no' }),
    { limit: 5000, elapsedMs: 5012 },
  );
  assert.equal(publicDiagnostics('stream-idle-timeout', { limit: 5000 }), undefined); // elapsedMs mandatory!
  assert.equal(publicDiagnostics('stream-idle-timeout', { limit: 0, elapsedMs: 10 }), undefined);

  // rate-limit
  assert.deepEqual(publicDiagnostics('rate-limit', { status: 429, retryAfterMs: 2000, body: 'LEAK' }), {
    status: 429,
    retryAfterMs: 2000,
  });
  assert.deepEqual(publicDiagnostics('rate-limit', { status: 429 }), { status: 429 });
  assert.deepEqual(publicDiagnostics('rate-limit', { retryAfterMs: 0 }), { retryAfterMs: 0 });
  assert.equal(publicDiagnostics('rate-limit', { status: 200 }), undefined);
  assert.equal(publicDiagnostics('rate-limit', { retryAfterMs: 300_001 }), undefined);
  assert.equal(publicDiagnostics('rate-limit', {}), undefined);

  // model-error: preserves bounded upstream.{type, message}, strips truncated & unknown keys!
  assert.deepEqual(
    publicDiagnostics('model-error', {
      upstream: { type: 'provider/api_error:v1', message: 'SECRET PROMPT ECHO', truncated: true },
      extra: 'ignored',
    }),
    { upstream: { type: 'provider/api_error:v1', message: 'SECRET PROMPT ECHO' } },
  );
  assert.deepEqual(
    publicDiagnostics('model-error', { upstream: { type: 'has spaces', message: 'prose' } }),
    { upstream: { message: 'prose' } },
  );
  assert.equal(
    publicDiagnostics('model-error', { upstream: { type: 'has spaces', message: '   ' } }),
    undefined,
  );

  // invalid-stream (disjoint 2xx non-SSE `{ status, code? }` vs closed 16-enum `{ reason }`)
  assert.deepEqual(
    publicDiagnostics('invalid-stream', { status: 200, code: 'BAD_PAYLOAD', rawBody: 'LEAK' }),
    { status: 200, code: 'BAD_PAYLOAD' },
  );
  assert.deepEqual(publicDiagnostics('invalid-stream', { status: 201, code: 'prose with space' }), { status: 201 });
  assert.equal(publicDiagnostics('invalid-stream', { status: 500 }), undefined);
  assert.deepEqual(
    publicDiagnostics('invalid-stream', { reason: 'invalid-delta', rawBody: 'LEAK', code: 'IGNORED' }),
    { reason: 'invalid-delta' },
  );
  assert.equal(
    publicDiagnostics('invalid-stream', { reason: 'some arbitrary prose reason' }),
    undefined,
  );
  // Disjointness: when both `status: 200` and `reason` are supplied, keep `{ status }` only and never mix `reason`!
  assert.deepEqual(
    publicDiagnostics('invalid-stream', { status: 200, reason: 'invalid-delta', code: 'GATEWAY' }),
    { status: 200, code: 'GATEWAY' },
  );

  // cross-code mismatch & non-allowlisted codes -> undefined
  assert.equal(
    publicDiagnostics('invalid-request', { transport: { source: 'send-exception', elapsedMs: 1 } }),
    undefined,
  );
  assert.equal(
    publicDiagnostics('rate-limit', { transport: { source: 'send-exception', elapsedMs: 1 } }),
    undefined,
  );
  assert.equal(
    publicDiagnostics('context-overflow', { status: 429, retryAfterMs: 1000 }),
    undefined,
  );
});

test('v0.13.0 P3: L2 runAttempt empty-stream -> retryable incomplete-stream, malformed -> invalid-stream, and strict cancel > deadline > stream-idle-timeout precedence', async () => {
  // 1. Empty stream (no result event yielded) -> retryable ModelError('incomplete-stream', true, 0, { elapsedMs })
  const emptyProto: ProviderProtocol = {
    async *stream() {
      yield { type: 'delta', kind: 'text', text: 'partial' };
      // terminates without yielding `result`!
    },
  };
  await assert.rejects(
    () => runAttempt(emptyProto, DEFAULT_PROVIDER, DUMMY_FROZEN, 'k', { signal: new AbortController().signal }),
    (err: unknown) =>
      err instanceof ModelError
      && err.code === 'incomplete-stream'
      && err.retryable === true
      && typeof err.details?.elapsedMs === 'number',
  );

  // 2. Non-null malformed result -> non-retryable invalid-stream
  const badResultProto: ProviderProtocol = {
    async *stream() {
      yield { type: 'result', text: 'ok', stop: 'bogus' as never };
    },
  };
  await assert.rejects(
    () => runAttempt(badResultProto, DEFAULT_PROVIDER, DUMMY_FROZEN, 'k', { signal: new AbortController().signal }),
    (err: unknown) => err instanceof ModelError && err.code === 'invalid-stream' && err.retryable === false,
  );

  // 3. streamIdleTimeoutMs alone -> retryable ModelError('stream-idle-timeout', true, 0, { limit, elapsedMs }) (NOT AttemptAborted!)
  const hungProto: ProviderProtocol = {
    async *stream(_req, signal): AsyncGenerator<ModelEvent> {
      await new Promise<void>(resolve => {
        if (signal.aborted) { resolve(); return; }
        signal.addEventListener('abort', () => resolve(), { once: true });
      });
      throw new Error('stream aborted');
    },
  };
  await assert.rejects(
    () => runAttempt(hungProto, DEFAULT_PROVIDER, DUMMY_FROZEN, 'k', {
      signal: new AbortController().signal,
      streamIdleTimeoutMs: 40,
    }),
    (err: unknown) =>
      err instanceof ModelError
      && err.code === 'stream-idle-timeout'
      && err.retryable === true
      && err.details?.limit === 40
      && typeof err.details?.elapsedMs === 'number',
  );

  // 3b. [P2-3] Protocol re-throwing `signal.reason` (`idleWatchdog.abortReason`) directly MUST still get mandatory `elapsedMs`!
  const rethrowReasonProto: ProviderProtocol = {
    async *stream(_req, signal): AsyncGenerator<ModelEvent> {
      await new Promise<void>(resolve => {
        if (signal.aborted) { resolve(); return; }
        signal.addEventListener('abort', () => resolve(), { once: true });
      });
      throw signal.reason;
    },
  };
  await assert.rejects(
    () => runAttempt(rethrowReasonProto, DEFAULT_PROVIDER, DUMMY_FROZEN, 'k', {
      signal: new AbortController().signal,
      streamIdleTimeoutMs: 40,
    }),
    (err: unknown) =>
      err instanceof ModelError
      && err.code === 'stream-idle-timeout'
      && err.retryable === true
      && err.details?.limit === 40
      && typeof err.details?.elapsedMs === 'number'
      && Number.isSafeInteger(err.details.elapsedMs)
      && err.details.elapsedMs >= 0,
  );

  // 4. Concurrent external cancel + expired deadline + idle timeout -> external cancel wins!
  const manual = makeManualClock();
  const prevClock = useClock(manual.clock);
  try {
    const extAbort = new AbortController();
    const pendingPromise = runAttempt(hungProto, DEFAULT_PROVIDER, DUMMY_FROZEN, 'k', {
      signal: extAbort.signal,
      deadlineAt: new Date(manual.nowMs() + 50).toISOString(),
      streamIdleTimeoutMs: 50,
    });
    // Abort external signal AND advance clock past both deadline and idle timeout on the same tick
    extAbort.abort('user-cancel');
    manual.advance(100);
    await assert.rejects(
      () => pendingPromise,
      (err: unknown) => err instanceof AttemptAborted && err.reason === 'cancelled',
    );

    // 5. Concurrent deadline + idle timeout (without external cancel) -> deadline wins over stream-idle-timeout!
    const pendingDeadline = runAttempt(hungProto, DEFAULT_PROVIDER, DUMMY_FROZEN, 'k', {
      signal: new AbortController().signal,
      deadlineAt: new Date(manual.nowMs() + 50).toISOString(),
      streamIdleTimeoutMs: 50,
    });
    manual.advance(100);
    await assert.rejects(
      () => pendingDeadline,
      (err: unknown) => err instanceof AttemptAborted && err.reason === 'deadline',
    );
  } finally {
    useClock(prevClock);
  }
});

// ==================== 4. Multi-Attempt Retry E2E, Mid-Stream hadDelta, Watch Ordering & Credential Rotation ====================

test('v0.13.0 P4: mid-stream transport failure retries on attempt 2, rotates credentials, preserves both attempts usage, emits usage before attempt_retry(hadDelta=true), and counts 1 step', async t => {
  const dataDir = tempDataDir(t, 'solaris-v013-e2e-');
  const seenSecrets: string[] = [];
  let credCall = 0;
  let streamCall = 0;

  const proto: ProviderProtocol = {
    async *stream(req) {
      streamCall += 1;
      seenSecrets.push(req.secret);
      if (streamCall === 1) {
        yield { type: 'delta', kind: 'text', text: 'draft-chunk-1' };
        yield { type: 'usage', usage: { input: 30, output: 5 }, finalFields: ['input'] };
        throw new ModelError('transport', true, 0, {
          transport: { source: 'stream-read-exception', elapsedMs: 42, bytes: 128 },
        });
      }
      yield { type: 'delta', kind: 'text', text: 'clean-final-reply' };
      yield { type: 'usage', usage: { input: 30, output: 12 }, finalFields: ['input', 'output'] };
      yield { type: 'result', text: 'clean-final-reply', stop: 'stop' };
    },
  };

  const profile = defineProfile({
    id: 'retry-p',
    instructions: 'Retry cleanly.',
    models: { default: 'prov/fast' },
    limits: {
      maxTurnSteps: 1, // Retry MUST NOT deduct extra maxTurnSteps!
      modelRetry: { maxAttempts: 4, initialDelayMs: 0, maxDelayMs: 0, retryOnMidStream: true },
    },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => {
      credCall += 1;
      return `secret-v${credCall}`;
    },
    protocol: proto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'retry-e2e', profileId: 'retry-p' });
  const events: WatchEvent[] = [];
  const ws = session.watch({ conversationId: 'main' });
  const pump = (async () => { for await (const ev of ws) events.push(ev); })();

  await session.submit('run step');
  await session.whenIdle();

  await ws.return();
  await pump;

  // Completed cleanly despite maxTurnSteps: 1!
  const turns = session.turns('main');
  assert.equal(turns.length, 1);
  assert.equal(turns[0]!.status, 'completed');
  if (turns[0]!.status === 'completed') assert.equal(turns[0]!.output, 'clean-final-reply');

  // Credential rotated across attempts!
  assert.deepEqual(seenSecrets, ['secret-v1', 'secret-v2']);

  // Exact Watch ordering: delta(attempt=1) -> usage(attempt=1, failed) -> attempt_retry(hadDelta=true) -> delta(attempt=2) -> usage(attempt=2, succeeded) -> turn_completed
  const idxDelta1 = events.findIndex(e => e.type === 'delta' && e.attempt === 1);
  const idxUsage1 = events.findIndex(e => e.type === 'usage' && e.attempt === 1 && e.status === 'failed');
  const idxRetry = events.findIndex(e => e.type === 'attempt_retry');
  const idxDelta2 = events.findIndex(e => e.type === 'delta' && e.attempt === 2);
  const idxUsage2 = events.findIndex(e => e.type === 'usage' && e.attempt === 2 && e.status === 'succeeded');
  const idxDone = events.findIndex(e => e.type === 'turn_completed');

  assert.ok(idxDelta1 >= 0 && idxUsage1 > idxDelta1 && idxRetry > idxUsage1 && idxDelta2 > idxRetry && idxUsage2 > idxDelta2 && idxDone > idxUsage2,
    `unexpected watch event ordering: ${JSON.stringify(events.map(e => e.type))}`);

  const delta1 = events[idxDelta1] as Extract<WatchEvent, { type: 'delta' }>;
  const delta2 = events[idxDelta2] as Extract<WatchEvent, { type: 'delta' }>;
  const usage1 = events[idxUsage1] as UsageWatchEvent;
  const retryEv = events[idxRetry] as AttemptRetryWatchEvent;

  assert.equal(delta1.requestRef, delta2.requestRef);
  assert.equal(delta1.sequence, 1);
  assert.equal(delta2.sequence, 1);
  assert.equal(delta1.blockIndex, 0);
  assert.equal(delta2.blockIndex, 0);

  assert.equal(retryEv.commitSeq, usage1.commitSeq);
  assert.equal(retryEv.conversationId, 'main');
  assert.equal(retryEv.turnId, turns[0]!.turnId);
  assert.equal(retryEv.requestRef, delta1.requestRef);
  assert.equal(retryEv.purpose, 'turn');
  assert.equal(retryEv.model, 'prov/fast');
  assert.equal(retryEv.failedAttempt, 1);
  assert.equal(retryEv.nextAttempt, 2);
  assert.equal(retryEv.maxAttempts, 4);
  assert.equal(retryEv.delayMs, 0);
  assert.equal(retryEv.code, 'transport');
  assert.equal(retryEv.hadDelta, true);
  assert.deepEqual(retryEv.details, {
    transport: { source: 'stream-read-exception', elapsedMs: 42, bytes: 128 },
  });

  // Usage aggregates BOTH attempts!
  const usageView = session.usage();
  assert.equal(usageView.totals.attempts, 2);
  assert.equal(usageView.totals.tokens.input.observed, 60);
  assert.equal(usageView.totals.tokens.output.observed, 17);

  // Journal check: request:<ref> written once initially (and once with result on success), NEVER rewritten as pending on retry!
  const journalLines = readFileSync(join(dataDir, 'sessions', 'retry-e2e', 'journal.jsonl'), 'utf8')
    .trim()
    .split('\n')
    .map(l => JSON.parse(l) as { changes: Array<{ id: string; value: Record<string, unknown> }> });
  const attempt2PendingBatch = journalLines.find(line =>
    line.changes.some(c => c.id === `attempt:${delta1.requestRef}:2` && c.value.status === 'pending'),
  );
  assert.ok(attempt2PendingBatch !== undefined);
  assert.equal(
    attempt2PendingBatch!.changes.some(c => c.id === `request:${delta1.requestRef}`),
    false,
    'attempt:2 pending commit must NOT rewrite request:<ref>',
  );

  await session.close();
});

test('v0.13.0 P4: retryOnMidStream=false stops after partial delta, still retries pre-delta failure, and preserves sanitized turn_failed.details without persisting retryable', async t => {
  const dataDir = tempDataDir(t, 'solaris-v013-midstream-');
  let mode: 'mid-stream' | 'pre-delta' | 'rogue-model-error' = 'mid-stream';
  let calls = 0;

  const proto: ProviderProtocol = {
    async *stream() {
      calls += 1;
      if (mode === 'mid-stream') {
        yield { type: 'delta', kind: 'text', text: 'already-streamed' };
        throw new ModelError('transport', true, 0, {
          transport: { source: 'stream-read-exception', elapsedMs: 11, bytes: 64 },
        });
      }
      if (mode === 'pre-delta') {
        if (calls === 1) {
          throw new ModelError('transport', true, 0, {
            transport: { source: 'http-response-5xx', elapsedMs: 9, status: 503 },
          });
        }
        yield { type: 'result', text: 'pre-delta-recovered', stop: 'stop' };
        return;
      }
      // Rogue custom protocol sets retryable=true on non-retryable `model-error` + leaks prose in upstream.message!
      throw new ModelError('model-error', true, 0, {
        upstream: { type: 'api_error', message: 'SECRET_LEAK_NEVER_PERSIST', truncated: true },
      });
    },
  };

  const profile = defineProfile({
    id: 'no-mid',
    instructions: 'Strict mid-stream.',
    models: { default: 'prov/fast' },
    limits: { modelRetry: { maxAttempts: 3, initialDelayMs: 0, maxDelayMs: 0, retryOnMidStream: false } },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'mid-sess', profileId: 'no-mid' });
  const events: WatchEvent[] = [];
  const ws = session.watch({ conversationId: 'main' });
  const pump = (async () => { for await (const ev of ws) events.push(ev); })();

  // 1. Mid-stream failure with retryOnMidStream=false -> ZERO retries!
  await session.submit('turn 1');
  await session.whenIdle();
  assert.equal(calls, 1);
  const t1 = session.turns('main')[0]!;
  assert.equal(t1.status, 'failed');
  if (t1.status === 'failed') {
    assert.equal(t1.code, 'transport');
    assert.equal(t1.retryable, true);
    assert.deepEqual(t1.details, { transport: { source: 'stream-read-exception', elapsedMs: 11, bytes: 64 } });
  }
  const tf1 = events.find((e): e is Extract<WatchEvent, { type: 'turn_failed' }> => e.type === 'turn_failed' && e.turnId === t1.turnId);
  assert.deepEqual(tf1?.details, { transport: { source: 'stream-read-exception', elapsedMs: 11, bytes: 64 } });
  assert.equal(events.filter(e => e.type === 'attempt_retry').length, 0);

  // 2. Pre-delta failure with retryOnMidStream=false -> DOES retry (hadDelta: false)!
  mode = 'pre-delta';
  calls = 0;
  await session.submit('turn 2');
  await session.whenIdle();
  assert.equal(calls, 2);
  const t2 = session.turns('main')[1]!;
  assert.equal(t2.status, 'completed');
  const retryEvs = events.filter((e): e is AttemptRetryWatchEvent => e.type === 'attempt_retry');
  assert.equal(retryEvs.length, 1);
  assert.equal(retryEvs[0]!.hadDelta, false);

  // 3. Closed retryable set rejects rogue ModelError('model-error', retryable=true) and sanitizes details (strips `truncated`)!
  mode = 'rogue-model-error';
  calls = 0;
  await session.submit('turn 3');
  await session.whenIdle();
  assert.equal(calls, 1, 'model-error must NEVER retry even when retryable=true');
  const t3 = session.turns('main')[2]!;
  assert.equal(t3.status, 'failed');
  if (t3.status === 'failed') {
    assert.equal(t3.code, 'model-error');
    assert.equal(t3.retryable, false);
    assert.deepEqual(t3.details, { upstream: { type: 'api_error', message: 'SECRET_LEAK_NEVER_PERSIST' } });
  }

  await ws.return();
  await pump;

  // Verify journal NEVER persists `retryable` and strips unknown/wire-only `truncated` key!
  const rawJournal = readFileSync(join(dataDir, 'sessions', 'mid-sess', 'journal.jsonl'), 'utf8');
  assert.equal(rawJournal.includes('"retryable"'), false, 'retryable must be derived at read time, never persisted');
  assert.equal(rawJournal.includes('"truncated"'), false, 'wire-only truncated flag must not persist');

  await session.close();
});

// ==================== 5. 0ms Sleep Preemption (interrupt/cancel/turnDurationMs) & maxTurnModelCalls ====================

test('v0.13.0 P5: 0ms backoff sleep preemption on interrupt & cancel (zero phantom attempt:2, zero leaked maxTurnModelCalls)', async t => {
  const dataDir = tempDataDir(t, 'solaris-v013-preempt-');
  let calls = 0;
  let retryEmitted!: () => void;
  let retryWait = new Promise<void>(r => { retryEmitted = r; });

  const proto: ProviderProtocol = {
    async *stream() {
      calls += 1;
      if (calls === 1 || calls === 3) {
        throw new ModelError('transport', true, 0, {
          transport: { source: 'send-exception', elapsedMs: 5 },
        });
      }
      yield { type: 'result', text: `ok-call-${calls}`, stop: 'stop' };
    },
  };

  const profile = defineProfile({
    id: 'preempt-p',
    instructions: 'Preempt test.',
    models: { default: 'prov/fast' },
    limits: {
      maxTurnModelCalls: 2,
      modelRetry: { maxAttempts: 4, initialDelayMs: 10_000, maxDelayMs: 10_000 },
    },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'preempt-sess', profileId: 'preempt-p' });
  const ws = session.watch({ conversationId: 'main' });
  const retryEvents: AttemptRetryWatchEvent[] = [];
  const pump = (async () => {
    for await (const ev of ws) {
      if (ev.type === 'attempt_retry') {
        retryEvents.push(ev);
        retryEmitted();
      }
    }
  })();

  // A. Interrupt during 10,000ms backoff sleep -> wakes immediately (< 500ms), re-enters BoundaryCommit,
  //    does NOT create attempt:2, and does NOT leak the 2nd maxTurnModelCalls slot!
  await session.submit('turn-interrupt');
  await retryWait;
  const t0 = Date.now();
  await session.directive('interrupt', [{ type: 'message', content: 'redirected' }]);
  await session.whenIdle();
  const elapsedInterrupt = Date.now() - t0;
  assert.ok(elapsedInterrupt < 2000, `interrupt preemption took ${elapsedInterrupt}ms (should be ~0ms, not 10s sleep)`);
  assert.equal(calls, 2);
  const turn1 = session.turns('main')[0]!;
  assert.equal(turn1.status, 'completed');
  if (turn1.status === 'completed') assert.equal(turn1.output, 'ok-call-2');

  // Verify NO phantom attempt:2 on the interrupted request!
  const req1Ref = retryEvents[0]!.requestRef;
  const journalText1 = readFileSync(join(dataDir, 'sessions', 'preempt-sess', 'journal.jsonl'), 'utf8');
  assert.equal(journalText1.includes(`"attempt:${req1Ref}:2"`), false, 'must NOT create phantom attempt:2 on sleep interrupt');

  // B. Cancel during 10,000ms backoff sleep -> wakes immediately (< 500ms) and cancels cleanly!
  retryWait = new Promise<void>(r => { retryEmitted = r; });
  await session.submit('turn-cancel');
  await retryWait;
  const t1 = Date.now();
  await session.directive('cancel', []);
  await session.whenIdle();
  const elapsedCancel = Date.now() - t1;
  assert.ok(elapsedCancel < 2000, `cancel preemption took ${elapsedCancel}ms`);
  assert.equal(calls, 3);
  const turn2 = session.turns('main')[1]!;
  assert.equal(turn2.status, 'cancelled');

  const req2Ref = retryEvents[1]!.requestRef;
  const journalText2 = readFileSync(join(dataDir, 'sessions', 'preempt-sess', 'journal.jsonl'), 'utf8');
  assert.equal(journalText2.includes(`"attempt:${req2Ref}:2"`), false, 'must NOT create phantom attempt:2 on sleep cancel');

  await ws.return();
  await pump;
  await session.close();
});

test('v0.13.0 P5: maxTurnModelCalls exhaustion surfaces actual model error (never masks as turn-model-limit) and turnDurationMs respects delayMs & sleep-expiry', async t => {
  const dataDir = tempDataDir(t, 'solaris-v013-budgets-');
  let calls = 0;
  let retryAfterHint = 0;

  const proto: ProviderProtocol = {
    async *stream() {
      calls += 1;
      if (retryAfterHint > 0) {
        throw new ModelError('rate-limit', true, retryAfterHint, { status: 429, retryAfterMs: retryAfterHint });
      }
      throw new ModelError('transport', true, 0, {
        transport: { source: 'http-response-5xx', status: 502, elapsedMs: 12 },
      });
    },
  };

  // 1. maxTurnModelCalls=2 with maxAttempts=5 -> stops after 2 calls, surfaces 'transport' (NOT 'turn-model-limit')!
  const pModelCap = defineProfile({
    id: 'cap-model',
    instructions: 'cap',
    models: { default: 'prov/fast' },
    limits: {
      maxTurnModelCalls: 2,
      modelRetry: { maxAttempts: 5, initialDelayMs: 0, maxDelayMs: 0 },
    },
  });

  // 2. turnDurationMs=250 with Retry-After=5000 (0 < remainingMs <= delayMs) -> stops immediately, surfaces 'rate-limit'!
  const pShortTurn = defineProfile({
    id: 'short-turn',
    instructions: 'short',
    models: { default: 'prov/fast' },
    limits: {
      turnDurationMs: 250,
      modelRetry: { maxAttempts: 4, initialDelayMs: 0, maxDelayMs: 10_000 },
    },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [pModelCap, pShortTurn],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const s1 = await server.createSession({ profileId: 'cap-model' });
  await s1.submit('hit model cap');
  await s1.whenIdle();
  assert.equal(calls, 2);
  const tCap = s1.turns('main')[0]!;
  assert.equal(tCap.status, 'failed');
  if (tCap.status === 'failed') {
    assert.equal(tCap.code, 'transport', 'must NOT mask actual model error as turn-model-limit');
    assert.equal(tCap.retryable, true);
    assert.deepEqual(tCap.details, { transport: { source: 'http-response-5xx', status: 502, elapsedMs: 12 } });
  }
  await s1.close();

  // Test 0 < remainingMs <= delayMs: does NOT burn clock or mask as turn-duration-exceeded!
  calls = 0;
  retryAfterHint = 5000;
  const s2 = await server.createSession({ profileId: 'short-turn' });
  const start = Date.now();
  await s2.submit('hit retry-after > remaining');
  await s2.whenIdle();
  const elapsed = Date.now() - start;
  assert.equal(calls, 1);
  assert.ok(elapsed < 1000, `must stop immediately without sleeping 5000ms (took ${elapsed}ms)`);
  const tShort = s2.turns('main')[0]!;
  assert.equal(tShort.status, 'failed');
  if (tShort.status === 'failed') {
    assert.equal(tShort.code, 'rate-limit');
    assert.equal(tShort.retryable, true);
    assert.deepEqual(tShort.details, { status: 429, retryAfterMs: 5000 });
  }
  await s2.close();

  // Test turnDurationMs expiring DURING backoff sleep -> fails with turn-duration-exceeded WITHOUT creating phantom attempt:2!
  const manual = makeManualClock();
  const prevClock = useClock(manual.clock);
  try {
    calls = 0;
    retryAfterHint = 500; // delayMs = 500, turnDurationMs = 1000 (passes pre-sleep remainingMs=1000 > 500!)
    const pSleepExpire = defineProfile({
      id: 'sleep-expire',
      instructions: 'expire',
      models: { default: 'prov/fast' },
      limits: {
        turnDurationMs: 1000,
        modelRetry: { maxAttempts: 4, initialDelayMs: 0, maxDelayMs: 10_000 },
      },
    });
    const srv3 = await createAgentServer({
      dataDir: tempDataDir(t, 'solaris-v013-sleep-exp-'),
      profiles: [pSleepExpire],
      providers: [DEFAULT_PROVIDER],
      resolveCredential: () => 'k',
      protocol: proto,
    });
    t.after(() => srv3.close());
    const s3 = await srv3.createSession({ sessionId: 'sleep-exp', profileId: 'sleep-expire' });
    let sawRetry!: () => void;
    const retryP = new Promise<void>(r => { sawRetry = r; });
    const ws3 = s3.watch({ conversationId: 'main' });
    let retryReqRef = '';
    const pump3 = (async () => {
      for await (const ev of ws3) {
        if (ev.type === 'attempt_retry') {
          retryReqRef = ev.requestRef;
          sawRetry();
        }
      }
    })();

    await s3.submit('expire during sleep');
    await retryP;
    // Simulate OS jitter advancing clock past turnDurationMs (1200ms > 1000ms) while sleeping!
    manual.advance(1200);
    await s3.whenIdle();
    await ws3.return();
    await pump3;

    assert.equal(calls, 1, 'must NOT issue attempt:2 after turnDurationMs expires during sleep');
    const tExp = s3.turns('main')[0]!;
    assert.equal(tExp.status, 'failed');
    if (tExp.status === 'failed') {
      assert.equal(tExp.code, 'turn-duration-exceeded');
    }
    assert.ok(retryReqRef.length > 0);
    // Verify no phantom attempt:2!
    const act = s3.activity('main');
    assert.equal(act.conversations[0]!.modelCalls, 1);
    await s3.close();
  } finally {
    useClock(prevClock);
  }
});

// ==================== 6. stream-idle-timeout Retry, context-overflow on attempt 2, Auxiliary Retry & Sleep-Cancel ====================

test('v0.13.0 P6: stream-idle-timeout retries and recovers, and context-overflow on attempt 2 commits attempt:2 before BlockingCompact', async t => {
  const dataDir = tempDataDir(t, 'solaris-v013-idle-overflow-');
  let idleCalls = 0;

  const proto: ProviderProtocol = {
    async *stream(req, signal) {
      if (req.payload.responseFormat?.name === 'compaction') {
        const prompt = req.payload.messages.at(-1)!.content;
        const units = [...prompt.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: 'Compacted after overflow.', preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      idleCalls += 1;
      if (idleCalls === 1) {
        // Stall until streamIdleTimeoutMs aborts!
        await new Promise<void>(resolve => {
          if (signal.aborted) { resolve(); return; }
          signal.addEventListener('abort', () => resolve(), { once: true });
        });
        throw new Error('stalled');
      }
      if (idleCalls === 2) {
        yield { type: 'result', text: 'recovered-from-idle ' + 'A'.repeat(400), stop: 'stop' };
        return;
      }
      if (idleCalls === 3) {
        // Turn 2 attempt 1 -> transport retryable
        throw new ModelError('transport', true, 0, { transport: { source: 'send-exception', elapsedMs: 3 } });
      }
      if (idleCalls === 4) {
        // Turn 2 attempt 2 -> context-overflow -> triggers BlockingCompact!
        throw new ModelError('context-overflow', false);
      }
      yield { type: 'result', text: 'after-blocking-compact', stop: 'stop' };
    },
  };

  const profile = defineProfile({
    id: 'idle-ov',
    instructions: 'Idle and overflow test.',
    models: { default: 'prov/fast' },
    context: { compaction: {} },
    limits: {
      streamIdleTimeoutMs: 50,
      modelRetry: { maxAttempts: 3, initialDelayMs: 0, maxDelayMs: 0 },
    },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'idle-ov-sess', profileId: 'idle-ov' });
  const retries: AttemptRetryWatchEvent[] = [];
  const ws = session.watch({ conversationId: 'main' });
  const pump = (async () => {
    for await (const ev of ws) {
      if (ev.type === 'attempt_retry') retries.push(ev);
    }
  })();

  // Turn 1: stream-idle-timeout retries and recovers!
  await session.submit('turn-1 ' + 'X'.repeat(400));
  await session.whenIdle();
  assert.equal(session.turns('main')[0]!.status, 'completed');
  assert.equal(retries.length, 1);
  assert.equal(retries[0]!.code, 'stream-idle-timeout');
  assert.equal(retries[0]!.details?.limit, 50);
  assert.equal(typeof retries[0]!.details?.elapsedMs, 'number');

  // Turn 2: attempt 1 fails with transport -> attempt 2 fails with context-overflow -> BlockingCompact -> completes!
  await session.submit('turn-2');
  await session.whenIdle();
  const t2 = session.turns('main')[1]!;
  assert.equal(t2.status, 'completed');
  if (t2.status === 'completed') assert.equal(t2.output, 'after-blocking-compact');

  // Verify attempt:2 was committed as failed('context-overflow'), NOT overwritten onto :1!
  const turn2RetryReq = retries[1]!.requestRef;
  const journalLines = readFileSync(join(dataDir, 'sessions', 'idle-ov-sess', 'journal.jsonl'), 'utf8')
    .trim()
    .split('\n')
    .map(l => JSON.parse(l) as { changes: Array<{ id: string; value: Record<string, unknown> }> });
  const allChanges = journalLines.flatMap(l => l.changes);
  const att1 = allChanges.filter(c => c.id === `attempt:${turn2RetryReq}:1`).at(-1);
  const att2 = allChanges.filter(c => c.id === `attempt:${turn2RetryReq}:2`).at(-1);
  assert.equal(att1?.value.status, 'failed');
  assert.equal((att1?.value.error as Record<string, unknown>)?.code, 'transport');
  assert.equal(att2?.value.status, 'failed');
  assert.equal(att2?.value.number, 2);
  assert.equal((att2?.value.error as Record<string, unknown>)?.code, 'context-overflow');

  await ws.return();
  await pump;
  await session.close();
});

test('v0.13.0 P6: sideband, probe, compaction, and recall_context all retry (with turnId omitted & hadDelta=false), honor streamIdleTimeoutMs, and guard sideband cancel during backoff sleep', async t => {
  const dataDir = tempDataDir(t, 'solaris-v013-aux-');
  const counts = { sideband: 0, probe: 0, compaction: 0, recall: 0, main: 0 };
  let sidebandSleepCancel = false;
  let sawSidebandCancelRetry!: () => void;
  const sidebandCancelRetryP = new Promise<void>(r => { sawSidebandCancelRetry = r; });

  const echoTool = defineTool({
    name: 'echo',
    description: 'Echo.',
    parameters: { type: 'object', properties: { v: { type: 'string' } }, required: ['v'] },
    execute: args => ({ echoed: (args as { v: string }).v }),
  });

  const proto: ProviderProtocol = {
    async *stream(req, signal) {
      const lastContent = req.payload.messages.at(-1)?.content ?? '';
      if (req.payload.responseFormat?.name === 'compaction') {
        counts.compaction += 1;
        if (counts.compaction === 1) {
          throw new ModelError('transport', true, 0, { transport: { source: 'http-response-5xx', status: 503, elapsedMs: 4 } });
        }
        const units = [...lastContent.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: 'Aux compacted.', preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      if (lastContent.includes('AUX_SIDEBAND_CANCEL_SLEEP')) {
        sidebandSleepCancel = true;
        throw new ModelError('transport', true, 0, { transport: { source: 'send-exception', elapsedMs: 2 } });
      }
      if (lastContent.includes('AUX_SIDEBAND')) {
        counts.sideband += 1;
        if (counts.sideband === 1) {
          throw new ModelError('transport', true, 0, { transport: { source: 'send-exception', elapsedMs: 3 } });
        }
        yield { type: 'result', text: 'sideband-ok', stop: 'stop' };
        return;
      }
      if (lastContent.includes('AUX_PROBE')) {
        counts.probe += 1;
        if (counts.probe === 1) {
          throw new ModelError('rate-limit', true, 0, { status: 429 });
        }
        yield { type: 'result', text: 'probe-ok', stop: 'stop' };
        return;
      }
      if (
        req.payload.messages[0]?.role === 'system'
        && req.payload.messages[0].content.includes('You synthesize concise answers strictly from compacted historical evidence.')
      ) {
        counts.recall += 1;
        if (counts.recall === 1) {
          // Stall to prove recall_context now honors streamIdleTimeoutMs AND retries!
          await new Promise<void>(resolve => {
            if (signal.aborted) { resolve(); return; }
            signal.addEventListener('abort', () => resolve(), { once: true });
          });
          throw new Error('recall-stalled');
        }
        yield { type: 'result', text: JSON.stringify({ status: 'answered', answer: 'found ALPHA', citations: [] }), stop: 'stop' };
        return;
      }
      counts.main += 1;
      if (lastContent.includes('RUN_RECALL') && counts.main === 3) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'rc1', name: 'recall_context', arguments: '{"query":"ALPHA"}' }],
        };
        return;
      }
      if (counts.main === 1) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'e1', name: 'echo', arguments: '{"v":"ALPHA_PAYLOAD"}' }],
        };
        return;
      }
      yield { type: 'result', text: 'main-done ' + 'Z'.repeat(1200), stop: 'stop' };
    },
  };

  const profile = defineProfile({
    id: 'aux-p',
    instructions: 'Aux retry.',
    models: { default: 'prov/fast' },
    tools: ['echo'],
    context: { recall: { synthesis: true } },
    limits: {
      streamIdleTimeoutMs: 60,
      modelRetry: { maxAttempts: 3, initialDelayMs: 0, maxDelayMs: 0 },
    },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [echoTool],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'aux-sess', profileId: 'aux-p' });
  const main = session.conversations.get('main')!;
  const retryEvents: AttemptRetryWatchEvent[] = [];
  const ws = session.watch({ conversationId: 'main' });
  const pump = (async () => {
    for await (const ev of ws) {
      if (ev.type === 'attempt_retry') {
        retryEvents.push(ev);
        if (sidebandSleepCancel) sawSidebandCancelRetry();
      }
    }
  })();

  // Seed history for compaction + recall (large enough to guarantee net token reduction)
  await main.submit('seed ALPHA ' + 'Y'.repeat(2000));
  await main.whenIdle();

  const sbRes = await main.sideband({ kind: 'custom', directivePrompt: 'AUX_SIDEBAND' });
  assert.equal(sbRes.output, 'sideband-ok');
  const prRes = await main.probe({ prompt: 'AUX_PROBE' });
  assert.equal(prRes.output, 'probe-ok');
  const cmpRes = await main.compact();
  assert.equal(cmpRes.compacted, true, `expected compaction to succeed, got reason=${cmpRes.reason}`);

  await main.submit('RUN_RECALL');
  await main.whenIdle();

  assert.equal(counts.sideband, 2);
  assert.equal(counts.probe, 2);
  assert.equal(counts.compaction, 2);
  assert.equal(counts.recall, 2);

  // Verify ALL 4 non-turn purposes emitted attempt_retry with turnId OMITTED and hadDelta === false!
  for (const purpose of ['sideband', 'probe', 'compaction', 'recall'] as const) {
    const ev = retryEvents.find(e => e.purpose === purpose);
    assert.ok(ev !== undefined, `missing attempt_retry for purpose=${purpose}`);
    assert.equal(Object.hasOwn(ev, 'turnId'), false, `turnId MUST be omitted for purpose=${purpose}`);
    assert.equal(ev.hadDelta, false, `hadDelta MUST be false for purpose=${purpose}`);
    assert.equal(ev.failedAttempt, 1);
    assert.equal(ev.nextAttempt, 2);
  }
  const recallRetryEv = retryEvents.find(e => e.purpose === 'recall')!;
  assert.equal(recallRetryEv.code, 'stream-idle-timeout');
  assert.equal(recallRetryEv.details?.limit, 60);

  // Sideband cancellation DURING backoff sleep (updateSurface to 10_000ms backoff first!):
  await server.updateSurface({
    profiles: [
      defineProfile({
        id: 'aux-p',
        instructions: 'Aux retry.',
        models: { default: 'prov/fast' },
        tools: ['echo'],
        context: { recall: { synthesis: true } },
        limits: {
          streamIdleTimeoutMs: 60,
          modelRetry: { maxAttempts: 3, initialDelayMs: 10_000, maxDelayMs: 10_000 },
        },
      }),
    ],
  });

  const abortCtrl = new AbortController();
  const sbCancelPromise = main.sideband({
    kind: 'custom',
    directivePrompt: 'AUX_SIDEBAND_CANCEL_SLEEP',
    signal: abortCtrl.signal,
  });
  await sidebandCancelRetryP;
  const tCancel = Date.now();
  abortCtrl.abort('caller-cancel');
  await assert.rejects(
    () => sbCancelPromise,
    (err: unknown) => err instanceof ServiceError && err.code === 'cancelled',
  );
  assert.ok(Date.now() - tCancel < 2000, 'sideband sleep cancel must preempt in ~0ms');

  const cancelRetryEv = retryEvents.at(-1)!;
  const journalLines = readFileSync(join(dataDir, 'sessions', 'aux-sess', 'journal.jsonl'), 'utf8')
    .trim()
    .split('\n')
    .map(l => JSON.parse(l) as { changes: Array<{ id: string; value: Record<string, unknown> }> });
  const allChanges = journalLines.flatMap(l => l.changes);
  const att1Entries = allChanges.filter(c => c.id === `attempt:${cancelRetryEv.requestRef}:1`);
  const att2Entries = allChanges.filter(c => c.id === `attempt:${cancelRetryEv.requestRef}:2`);
  assert.equal((att1Entries.at(-1)?.value.error as Record<string, unknown>)?.code, 'transport',
    'attempt:1 committed terminal MUST NOT be overwritten as cancelled during backoff sleep');
  assert.equal(att2Entries.length, 0, 'must NOT create phantom attempt:2 on sideband sleep cancel');

  // Verify zero stuck pending attempts on recover()!
  const rec = await session.recover();
  assert.equal(rec.settledAttempts, 0);

  await ws.return();
  await pump;
  await session.close();
});

// ==================== 7. Multi-Attempt Crash Recovery & 15-Code Protocol-vs-Table Parity ====================

test('v0.13.0 P7: recover() settles orphaned pending attempt:2 without touching settled attempt:1, and 15-code modelRetryable matches all protocol emissions', async t => {
  // 1. Multi-attempt pending recovery
  const dataDir = tempDataDir(t, 'solaris-v013-rec-');
  const proto: ProviderProtocol = {
    async *stream() {
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };
  const srv = await createAgentServer({
    dataDir,
    profiles: [makeProfile({ id: 'main' })],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  const s = await srv.createSession({ sessionId: 'rec-multi', profileId: 'main' });
  await s.submit('seed');
  await s.whenIdle();
  // Simulate crash leaving attempt:<ref>:1 failed and attempt:<ref>:2 pending on the active branch!
  const orphanReqRef = 'req-orphan-multi';
  const decorated = decorateTimeline(
    getSessionJournalForInternal(s).records,
    getSessionJournalForInternal(s).records,
    getSessionJournalForInternal(s).seq + 1,
    [
      {
        id: `request:${orphanReqRef}`,
        value: {
          ...DUMMY_FROZEN,
          requestRef: orphanReqRef,
          owner: { conversationId: 'main', branchId: s.view().branch!.branchId },
        },
      },
      {
        id: `attempt:${orphanReqRef}:1`,
        value: failedAttempt('transport', '2026-06-01T00:00:00.000Z', new ModelError('transport', true, 0, {
          transport: { source: 'send-exception', elapsedMs: 10 },
        }), 1),
      },
      {
        id: `attempt:${orphanReqRef}:2`,
        value: pendingAttempt(2),
      },
    ],
  );
  getSessionJournalForInternal(s).append(decorated.changes);
  await s.close();

  const reopened = await srv.openSession('rec-multi');
  const report = await reopened.recover();
  assert.equal(report.settledAttempts, 1);
  const att1 = getSessionJournalForInternal(reopened).records.get(`attempt:${orphanReqRef}:1`) as Record<string, unknown>;
  const att2 = getSessionJournalForInternal(reopened).records.get(`attempt:${orphanReqRef}:2`) as Record<string, unknown>;
  assert.equal((att1.error as Record<string, unknown>).code, 'transport');
  assert.equal(att1.number, 1);
  assert.equal(att2.status, 'failed');
  assert.equal(att2.number, 2);
  assert.equal((att2.error as Record<string, unknown>).code, 'interrupted-by-crash');
  await reopened.close();
  await srv.close();

  // 2. 15-code modelRetryable table completeness & protocol-vs-table parity
  assert.equal(MODEL_FAILURES.size, 15);
  assert.equal(RETRYABLE_FAILURES.size, 4);
  for (const code of ['transport', 'rate-limit', 'incomplete-stream', 'stream-idle-timeout']) {
    assert.equal(modelRetryable(code), true, code);
  }
  for (const code of [
    'context-overflow',
    'context-budget',
    'model-auth',
    'invalid-request',
    'invalid-stream',
    'invalid-usage',
    'unsupported-finish-reason',
    'protocol-closed',
    'model-error',
    'model-output-too-large',
    'model-stream-too-large',
  ]) {
    assert.equal(modelRetryable(code), false, code);
  }
  for (const nonModel of [
    'turn-step-limit',
    'turn-model-limit',
    'turn-tool-limit',
    'turn-duration-exceeded',
    'cancelled',
    'storage-failed',
    'corrupt-session',
    'stop-unknown',
    'recovered-interrupted',
  ]) {
    assert.equal(modelRetryable(nonModel), undefined, nonModel);
  }

  // Protocol-vs-table REAL producer parity check across protocol & attempt layer (NOT tautological!)
  const started = Date.now() - 25;
  const producedErrors: Array<{ readonly label: string; readonly err: ModelError }> = [
    // responseError & httpResponseError across every branch
    { label: 'responseError(400)', err: responseError(400, undefined) },
    { label: 'responseError(401)', err: responseError(401, undefined) },
    { label: 'responseError(403)', err: responseError(403, undefined) },
    { label: 'responseError(407)', err: responseError(407, undefined) },
    { label: 'responseError(429)', err: responseError(429, undefined) },
    { label: 'responseError(500)', err: responseError(500, undefined) },
    { label: 'responseError(context_overflow)', err: responseError(400, 'context_overflow') },
    { label: 'httpResponseError(400)', err: httpResponseError(400, undefined, started, null) },
    { label: 'httpResponseError(401)', err: httpResponseError(401, undefined, started, null) },
    { label: 'httpResponseError(407)', err: httpResponseError(407, undefined, started, null) },
    { label: 'httpResponseError(429)', err: httpResponseError(429, undefined, started, '2') },
    { label: 'httpResponseError(502)', err: httpResponseError(502, undefined, started, null) },
    { label: 'httpResponseError(503)', err: httpResponseError(503, undefined, started, '3') },
    { label: 'httpResponseError(503, context_overflow)', err: httpResponseError(503, 'context_overflow', started, '3') },
    // streamError across every token bucket & embedded status
    { label: 'streamError(context_length_exceeded)', err: streamError({ code: 'context_length_exceeded' }, started, 10) },
    { label: 'streamError(authentication_error)', err: streamError({ type: 'authentication_error' }, started, 10) },
    { label: 'streamError(rate_limit_exceeded)', err: streamError({ code: 'rate_limit_exceeded' }, started, 10) },
    { label: 'streamError(server_error)', err: streamError({ code: 'server_error' }, started, 10) },
    { label: 'streamError(api_error)', err: streamError({ type: 'api_error', message: 'boom' }, started, 10) },
    { label: 'streamError(embedded 503)', err: streamError({ code: 503 }, started, 10) },
    { label: 'streamError(embedded 429)', err: streamError({ code: 429 }, started, 10) },
    { label: 'streamError(unknown)', err: streamError({ type: 'weird_custom' }, started, 10) },
    // nonSseError across transport token, embedded 503, and 2xx invalid-stream
    { label: 'nonSseError(server_error)', err: nonSseError(200, Buffer.from('{"error":{"code":"server_error"}}'), false, started, 33) },
    { label: 'nonSseError(embedded 503)', err: nonSseError(200, Buffer.from('{"error":{"code":503}}'), false, started, 22) },
    { label: 'nonSseError(plain 200)', err: nonSseError(200, Buffer.from('{"code":"GATEWAY"}'), false, started, 18) },
    // incompleteStreamError & createStreamIdleWatchdog
    { label: 'incompleteStreamError', err: incompleteStreamError(started, 42) },
  ];
  const sampleWatchdog = createStreamIdleWatchdog(10, new AbortController().signal);
  sampleWatchdog.dispose();
  assert.ok(sampleWatchdog.abortReason instanceof ModelError);
  producedErrors.push({ label: 'createStreamIdleWatchdog', err: sampleWatchdog.abortReason });

  // Also capture real runtime errors from `runAttempt` & live `chatCompletions` streams
  const captureModelErr = async (label: string, fn: () => Promise<unknown>): Promise<void> => {
    try {
      await fn();
      assert.fail(`expected ModelError for ${label}`);
    } catch (err) {
      assert.ok(err instanceof ModelError, `expected ModelError for ${label}, got ${String(err)}`);
      producedErrors.push({ label, err });
    }
  };

  await captureModelErr('runAttempt(empty)', () =>
    runAttempt({ async *stream() {} }, DEFAULT_PROVIDER, DUMMY_FROZEN, 'k', { signal: new AbortController().signal }),
  );
  await captureModelErr('runAttempt(bad-stop)', () =>
    runAttempt(
      { async *stream() { yield { type: 'result', text: 'x', stop: 'bogus' as never }; } },
      DEFAULT_PROVIDER,
      DUMMY_FROZEN,
      'k',
      { signal: new AbortController().signal },
    ),
  );
  await captureModelErr('runAttempt(idle-timeout)', () =>
    runAttempt(
      {
        async *stream(_r, sig) {
          await new Promise<void>(r => { sig.addEventListener('abort', () => r(), { once: true }); });
          throw sig.reason;
        },
      },
      DEFAULT_PROVIDER,
      DUMMY_FROZEN,
      'k',
      { signal: new AbortController().signal, streamIdleTimeoutMs: 20 },
    ),
  );
  await captureModelErr('chatCompletions(invalid-usage)', async () => {
    const u = await serveHttp(t, (req, res) => {
      req.resume();
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end('data: {"choices":[],"usage":"bad"}\n\n');
    });
    for await (const _ of chatCompletions.stream(makeWireRequest(u), new AbortController().signal)) { /* drain */ }
  });
  await captureModelErr('chatCompletions(unsupported-finish-reason)', async () => {
    const u = await serveHttp(t, (req, res) => {
      req.resume();
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end('data: {"choices":[{"index":0,"delta":{},"finish_reason":"content_filter"}]}\n\ndata: [DONE]\n\n');
    });
    for await (const _ of chatCompletions.stream(makeWireRequest(u), new AbortController().signal)) { /* drain */ }
  });
  await captureModelErr('countSemantic(model-output-too-large)', async () => {
    countSemantic(0, 'A'.repeat(200), 64);
  });
  await captureModelErr('chatCompletions(model-stream-too-large)', async () => {
    const u = await serveHttp(t, (req, res) => {
      req.resume();
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end(': ' + 'x'.repeat(2000) + '\n\n');
    });
    const smallReq = makeWireRequest(u);
    smallReq.provider.models[0] = { id: 'fast', contextTokens: 8192, maxOutputTokens: 256, streamByteLimit: 128 };
    for await (const _ of chatCompletions.stream(smallReq, new AbortController().signal)) { /* drain */ }
  });

  for (const { label, err } of producedErrors) {
    assert.equal(MODEL_FAILURES.has(err.code), true, `${label}: ${err.code} missing from MODEL_FAILURES`);
    assert.equal(modelRetryable(err.code), err.retryable, `${label}: table parity mismatch for ${err.code}`);
  }

  // Static source scan across ALL `src/llm/*.ts` `new ModelError('<literal>', ...)` and `invalidStreamError('<literal>')` sites!
  const llmSrcDir = fileURLToPath(new URL('../../src/llm/', import.meta.url));
  const llmFiles = readdirSync(llmSrcDir).filter(f => f.endsWith('.ts'));
  assert.ok(llmFiles.length >= 6);
  let staticSitesChecked = 0;
  let invalidStreamReasonSitesChecked = 0;
  const siteRe = /new\s+ModelError\(\s*'([^']+)'(?:\s*,\s*(true|false))?/g;
  const invalidReasonRe = /invalidStreamError\(\s*'([^']+)'\s*\)/g;
  for (const file of llmFiles) {
    const src = readFileSync(join(llmSrcDir, file), 'utf8');
    for (const match of src.matchAll(siteRe)) {
      staticSitesChecked += 1;
      const code = match[1]!;
      const retryable = match[2] === 'true'; // `ModelError` defaults `retryable = false` when omitted
      assert.equal(MODEL_FAILURES.has(code), true, `${file}: static ModelError('${code}') missing from MODEL_FAILURES`);
      assert.equal(modelRetryable(code), retryable, `${file}: static ModelError('${code}', ${retryable}) disagrees with modelRetryable`);
    }
    for (const match of src.matchAll(invalidReasonRe)) {
      invalidStreamReasonSitesChecked += 1;
      const reason = match[1]!;
      assert.equal(
        INVALID_STREAM_REASON_SET.has(reason),
        true,
        `${file}: invalidStreamError('${reason}') not in closed INVALID_STREAM_REASONS`,
      );
    }
  }
  assert.ok(staticSitesChecked >= 20, `expected >= 20 static ModelError sites in src/llm, found ${staticSitesChecked}`);
  assert.ok(
    invalidStreamReasonSitesChecked >= 20,
    `expected >= 20 invalidStreamError('<reason>') sites in src/llm, found ${invalidStreamReasonSitesChecked}`,
  );

  // Verify attempt number parameterization on builders
  assert.equal(pendingAttempt(3).number, 3);
  assert.equal(succeededAttempt({ text: 'ok', stop: 'stop' }, undefined, 3).number, 3);
  assert.equal(failedAttempt('transport', undefined, new ModelError('transport', true), 3).number, 3);
});

// ==================== 8. Pillar 5: Optional DefaultProtocol Proxy Support ====================

function sseReplyBody(
  type: 'chat-completions' | 'openai-responses' | 'anthropic-messages',
  text: string,
): string {
  if (type === 'chat-completions') {
    return (
      `data: ${JSON.stringify({ choices: [{ index: 0, delta: { content: text }, finish_reason: null }] })}\n\n`
      + `data: ${JSON.stringify({ choices: [{ index: 0, delta: {}, finish_reason: 'stop' }] })}\n\n`
      + `data: [DONE]\n\n`
    );
  }
  if (type === 'openai-responses') {
    return (
      `event: response.output_text.delta\ndata: ${JSON.stringify({ type: 'response.output_text.delta', output_index: 0, content_index: 0, delta: text })}\n\n`
      + `event: response.completed\ndata: ${JSON.stringify({ type: 'response.completed', response: { id: 'resp_1', status: 'completed', output: [{ type: 'message', role: 'assistant', content: [{ type: 'output_text', text }] }], usage: { input_tokens: 5, output_tokens: 3 } } })}\n\n`
    );
  }
  return (
    `event: message_start\ndata: ${JSON.stringify({ type: 'message_start', message: { id: 'msg_1', usage: { input_tokens: 5, output_tokens: 0 } } })}\n\n`
    + `event: content_block_start\ndata: ${JSON.stringify({ type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } })}\n\n`
    + `event: content_block_delta\ndata: ${JSON.stringify({ type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text } })}\n\n`
    + `event: content_block_stop\ndata: ${JSON.stringify({ type: 'content_block_stop', index: 0 })}\n\n`
    + `event: message_delta\ndata: ${JSON.stringify({ type: 'message_delta', delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 3 } })}\n\n`
    + `event: message_stop\ndata: ${JSON.stringify({ type: 'message_stop' })}\n\n`
  );
}

async function consumeText(protocol: ProviderProtocol, req: ModelRequest, signal = new AbortController().signal): Promise<string> {
  let resultText = '';
  for await (const ev of protocol.stream(req, signal)) {
    if (ev.type === 'result') resultText = ev.text;
  }
  return resultText;
}

async function expectStreamModelErr(
  protocol: ProviderProtocol,
  req: ModelRequest,
  signal = new AbortController().signal,
): Promise<ModelError> {
  try {
    for await (const _ of protocol.stream(req, signal)) {
      // drain
    }
  } catch (err) {
    assert.ok(err instanceof ModelError, `expected ModelError, got ${String(err)}`);
    return err;
  }
  assert.fail('expected stream to throw ModelError');
}

test('v0.13.0 P8: createDefaultProtocol fail-fast 400 invalid-proxy validation & unified noProxy/env matcher', () => {
  // Valid shapes compile and construct cleanly
  const validConfigs: DefaultProtocolOptions[] = [
    {},
    { proxy: undefined },
    { proxy: 'none' },
    { proxy: 'env' },
    { proxy: { mode: 'none' } },
    { proxy: { mode: 'env' } },
    { proxy: 'http://127.0.0.1:8080' },
    { proxy: 'https://user@proxy.corp:8443/' },
    { proxy: 'http://alice:p%C3%A4ssw%C3%B6rd@127.0.0.1:8080' },
    { proxy: 'http://alice:pässwörd@[::1]:8080' },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['*', 'localhost', '.example.com', 'example.com:8443', '127.0.0.0/8', '::1', '[::1]', '[::1]:8443', 'fc00::/7'] } },
    { proxy: { mode: 'custom', http: 'http://127.0.0.1:8080', https: 'https://127.0.0.1:8443' } },
  ];
  for (const opts of validConfigs) {
    assert.ok(createDefaultProtocol(opts) !== undefined);
  }

  // Invalid configurations MUST fail fast at construction time with 400 invalid-proxy
  const invalidInputs: unknown[] = [
    'not-options',
    { proxy: 'none', extra: true },
    { proxy: '' },
    { proxy: 'custom' },
    { proxy: 'socks5://127.0.0.1:1080' },
    { proxy: 'ftp://127.0.0.1:21' },
    { proxy: '127.0.0.1:8080' }, // custom mode requires explicit http:// or https://
    { proxy: 'http://127.0.0.1:8080/path' },
    { proxy: 'http://127.0.0.1:8080//' },
    { proxy: 'http://127.0.0.1:8080?foo=bar' },
    { proxy: 'http://127.0.0.1:8080?' },
    { proxy: 'http://127.0.0.1:8080#frag' },
    { proxy: 'http://127.0.0.1:8080#' },
    { proxy: ' http://127.0.0.1:8080' },
    { proxy: 'http://127.0.0.1:8080 ' },
    { proxy: 'http://127.0.0.1:8080\n' },
    { proxy: 'http://user%ZZ:pass@127.0.0.1:8080' },
    { proxy: 'http://user%2:pass@127.0.0.1:8080' },
    { proxy: 'http://user%FF@127.0.0.1:8080' },
    { proxy: 'http://127.0.0.1:0' },
    { proxy: 'http://127.0.0.1:65536' },
    { proxy: 'http://127.0.0.1:' },
    { proxy: 'http://:8080' },
    { proxy: { mode: 'unknown' } },
    { proxy: { mode: 'none', url: 'http://127.0.0.1:8080' } },
    { proxy: { mode: 'env', noProxy: ['localhost'] } },
    { proxy: { mode: 'custom' } }, // missing url/http/https
    { proxy: { url: 'http://127.0.0.1:8080', http: 'http://127.0.0.1:8081' } }, // mutually exclusive
    { proxy: { url: 'http://127.0.0.1:8080', https: 'http://127.0.0.1:8081' } }, // mutually exclusive
    { proxy: { url: 'http://127.0.0.1:8080', unknownKey: 1 } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: 'localhost' } }, // must be array, not bare string
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: [''] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['a,b'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: [' local'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['foo\tbar'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['.'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['..'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['example.com.'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['..example.com'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['*example.com'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['*.example.com'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['*:8080'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['10.0.0.0/33'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['10.0.0.0/99'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['::1/129'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['::1/200'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['host:0'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['host:99999'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['host:abc'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['host:'] } },
    { proxy: { url: 'http://127.0.0.1:8080', noProxy: ['[::1]:0'] } },
  ];
  for (const bad of invalidInputs) {
    assert.throws(
      () => createDefaultProtocol(bad as DefaultProtocolOptions),
      (err: unknown) =>
        err instanceof ServiceError
        && err.code === 'invalid-proxy'
        && err.status === 400
        && !err.message.includes('pass')
        && !err.message.includes('user'),
      `expected 400 invalid-proxy for ${JSON.stringify(bad)}`,
    );
  }

  // Unified noProxy matcher precision checks
  const rule = (s: string) => {
    const r = parseNoProxyRule(s);
    assert.ok(r !== null, `expected valid noProxy rule: ${s}`);
    return [r];
  };
  // Wildcard matches domains, IPv4, AND IPv6 literals!
  assert.equal(matchesNoProxy(new URL('https://api.openai.com/v1'), rule('*')), true);
  assert.equal(matchesNoProxy(new URL('http://127.0.0.1:8080/v1'), rule('*')), true);
  assert.equal(matchesNoProxy(new URL('https://[::1]:8443/v1'), rule('*')), true);

  // Domain suffix (both `.example.com` and `example.com`)
  for (const r of ['.example.com', 'example.com']) {
    assert.equal(matchesNoProxy(new URL('https://example.com/v1'), rule(r)), true, r);
    assert.equal(matchesNoProxy(new URL('https://API.EXAMPLE.COM/v1'), rule(r)), true, r);
    assert.equal(matchesNoProxy(new URL('https://a.b.example.com/v1'), rule(r)), true, r);
    assert.equal(matchesNoProxy(new URL('https://notexample.com/v1'), rule(r)), false, r);
  }

  // Optional `:port` (with default 80/443 port resolution)
  assert.equal(matchesNoProxy(new URL('http://example.com/v1'), rule('example.com:80')), true);
  assert.equal(matchesNoProxy(new URL('https://example.com/v1'), rule('example.com:80')), false);
  assert.equal(matchesNoProxy(new URL('https://example.com/v1'), rule('example.com:443')), true);
  assert.equal(matchesNoProxy(new URL('https://api.example.com:8443/v1'), rule('.example.com:8443')), true);
  assert.equal(matchesNoProxy(new URL('https://api.example.com:9443/v1'), rule('.example.com:8443')), false);

  // IPv6 bracketed, unbracketed (NEVER misparsed as host:port!), and IPv6 + port
  assert.equal(matchesNoProxy(new URL('http://[::1]:8080/v1'), rule('::1')), true);
  assert.equal(matchesNoProxy(new URL('http://[0:0::1]:8080/v1'), rule('::1')), true);
  assert.equal(matchesNoProxy(new URL('http://[::1]:8080/v1'), rule('[::1]')), true);
  assert.equal(matchesNoProxy(new URL('https://[::1]:8443/v1'), rule('[::1]:8443')), true);
  assert.equal(matchesNoProxy(new URL('https://[::1]:9443/v1'), rule('[::1]:8443')), false);
  assert.equal(matchesNoProxy(new URL('http://[::2]:8080/v1'), rule('::1')), false);

  // IPv4 & IPv6 CIDRs
  assert.equal(matchesNoProxy(new URL('http://127.0.5.9:8080/v1'), rule('127.0.0.0/8')), true);
  assert.equal(matchesNoProxy(new URL('http://10.2.3.4/v1'), rule('127.0.0.0/8')), false);
  assert.equal(matchesNoProxy(new URL('https://[::1]/v1'), rule('::1/128')), true);
  assert.equal(matchesNoProxy(new URL('https://[fd12:3456::1]/v1'), rule('fc00::/7')), true);
  assert.equal(matchesNoProxy(new URL('https://[2001:db8::1]/v1'), rule('fc00::/7')), false);

  // Basic auth header UTF-8 & username-only `user@`
  const userOnly = normalizeProxyConfig('http://solo@127.0.0.1:8080');
  assert.equal(userOnly.mode, 'custom');
  assert.equal(userOnly.http?.authHeader, `Basic ${Buffer.from('solo:', 'utf8').toString('base64')}`);
  const utf8Auth = normalizeProxyConfig('http://alice:p%C3%A4ssw%C3%B6rd@127.0.0.1:8080');
  assert.equal(utf8Auth.mode, 'custom');
  assert.equal(utf8Auth.http?.authHeader, `Basic ${Buffer.from('alice:pässwörd', 'utf8').toString('base64')}`);

  // Per-request env precedence, scheme-less normalization, and fail-closed on socks5/malformed
  const envCfg = normalizeProxyConfig('env');
  const httpTarget = new URL('http://api.example.com/v1');
  const httpsTarget = new URL('https://api.example.com/v1');

  // Lowercase overrides uppercase; empty/whitespace treated as unset
  const r1 = resolveProxyForRequest(envCfg, httpTarget, { http_proxy: '  ', HTTP_PROXY: '127.0.0.1:8080' });
  assert.equal(r1.kind, 'proxy');
  assert.equal(r1.proxy.protocol, 'http:');
  assert.equal(r1.proxy.port, 8080);

  const r2 = resolveProxyForRequest(envCfg, httpTarget, { http_proxy: 'http://127.0.0.1:8081', HTTP_PROXY: 'http://127.0.0.1:8080' });
  assert.equal(r2.kind, 'proxy');
  assert.equal(r2.proxy.port, 8081);

  // Valid HTTPS_PROXY overrides invalid ALL_PROXY=socks5://
  const r3 = resolveProxyForRequest(envCfg, httpsTarget, {
    HTTPS_PROXY: 'http://127.0.0.1:8443',
    ALL_PROXY: 'socks5://127.0.0.1:1080',
  });
  assert.equal(r3.kind, 'proxy');
  assert.equal(r3.proxy.port, 8443);

  // Selected socks5:// or malformed env var MUST fail closed without leaking env value!
  assert.throws(
    () => resolveProxyForRequest(envCfg, httpTarget, { HTTP_PROXY: 'socks5://secret-user:secret-pass@127.0.0.1:1080' }),
    (err: unknown) => err instanceof Error && !err.message.includes('secret') && !err.message.includes('socks5'),
  );
  // no_proxy ignores unparseable env segments cleanly and still matches valid ones
  const r4 = resolveProxyForRequest(envCfg, httpTarget, {
    HTTP_PROXY: 'http://127.0.0.1:8080',
    no_proxy: ' , *.invalid-wildcard.com , .example.com ',
  });
  assert.equal(r4.kind, 'direct');

  // Type assertions verifying public exported type aliases
  const customCfg: CustomProxyConfig = { url: 'http://127.0.0.1:8080', noProxy: ['localhost'] };
  const proxyUnion: ProxyConfig = customCfg;
  assert.ok(createDefaultProtocol({ proxy: proxyUnion }) !== undefined);
});

test('v0.13.0 P8: live HTTP forward proxy across all 3 protocols, Basic auth redaction, noProxy bypass, 407 zero-details, 3xx no-redirect, 204 null-body, duplicate Retry-After, env dynamic & fail-closed, WeakMap selected-entry dispatch, and AbortSignal cleanup', async t => {
  const upstreamHits: Array<{ path: string; auth: string | undefined; xKey: string | undefined }> = [];
  let upstreamMode: 'sse-chat' | 'sse-responses' | 'sse-anthropic' | 'redirect' | '429-dup-ra' | '204' | 'stall' = 'sse-chat';
  let stallRes: http.ServerResponse | null = null;
  let stallClosed!: () => void;
  const stallClosedP = new Promise<void>(r => { stallClosed = r; });

  const upstreamUrl = await serveHttp(t, (req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', c => chunks.push(c as Buffer));
    req.on('end', () => {
      upstreamHits.push({
        path: req.url ?? '',
        auth: req.headers.authorization,
        xKey: typeof req.headers['x-api-key'] === 'string' ? req.headers['x-api-key'] : undefined,
      });
      if (upstreamMode === 'redirect') {
        res.writeHead(302, { location: 'http://127.0.0.1:1/redirected' });
        res.end();
        return;
      }
      if (upstreamMode === '429-dup-ra') {
        res.writeHead(429, [
          ['content-type', 'application/json'],
          ['retry-after', '7'],
          ['retry-after', '99'],
        ]);
        res.end('{"error":{"message":"UPSTREAM_429_SECRET"}}');
        return;
      }
      if (upstreamMode === '204') {
        res.writeHead(204, { 'x-empty': 'yes' });
        res.end();
        return;
      }
      if (upstreamMode === 'stall') {
        stallRes = res;
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        res.write(': keepalive\n\n');
        res.on('close', () => stallClosed());
        return;
      }
      const kind = upstreamMode === 'sse-chat'
        ? 'chat-completions'
        : upstreamMode === 'sse-responses'
          ? 'openai-responses'
          : 'anthropic-messages';
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end(sseReplyBody(kind, `via-${kind}`));
    });
  });

  // Live HTTP forward proxy that inspects Proxy-Authorization and forwards absolute-URL POSTs to upstream
  const proxyLog: Array<{ url: string; proxyAuth: string | undefined }> = [];
  let proxyForce407 = false;
  const proxyServer = http.createServer((req, res) => {
    proxyLog.push({
      url: req.url ?? '',
      proxyAuth: typeof req.headers['proxy-authorization'] === 'string' ? req.headers['proxy-authorization'] : undefined,
    });
    if (proxyForce407) {
      req.resume();
      res.writeHead(407, { 'content-type': 'application/json', 'proxy-authenticate': 'Basic realm="corp"' });
      res.end('{"error":{"message":"PROXY_407_SECRET_CRED"}}');
      return;
    }
    const target = new URL(req.url!);
    const fwdHeaders: http.OutgoingHttpHeaders = { ...req.headers };
    delete fwdHeaders['proxy-authorization'];
    const upstreamReq = http.request(
      {
        host: target.hostname,
        port: Number(target.port || 80),
        method: req.method,
        path: `${target.pathname}${target.search}`,
        headers: fwdHeaders,
      },
      upstreamRes => {
        res.writeHead(upstreamRes.statusCode ?? 502, upstreamRes.rawHeaders);
        upstreamRes.pipe(res);
      },
    );
    upstreamReq.on('error', () => {
      res.writeHead(502);
      res.end();
    });
    res.on('close', () => {
      if (!res.writableEnded) upstreamReq.destroy();
    });
    req.pipe(upstreamReq);
  });
  await new Promise<void>(resolve => proxyServer.listen(0, '127.0.0.1', () => resolve()));
  t.after(() => new Promise<void>(resolve => proxyServer.close(() => resolve())));
  const proxyPort = (proxyServer.address() as { port: number }).port;

  // 1. Default `defaultProtocol` MUST ignore HTTP_PROXY and connect directly!
  const prevHttpProxy = process.env.HTTP_PROXY;
  const prevLowerProxy = process.env.http_proxy;
  const prevNoProxy = process.env.NO_PROXY;
  const prevLowerNoProxy = process.env.no_proxy;
  t.after(() => {
    if (prevHttpProxy === undefined) delete process.env.HTTP_PROXY; else process.env.HTTP_PROXY = prevHttpProxy;
    if (prevLowerProxy === undefined) delete process.env.http_proxy; else process.env.http_proxy = prevLowerProxy;
    if (prevNoProxy === undefined) delete process.env.NO_PROXY; else process.env.NO_PROXY = prevNoProxy;
    if (prevLowerNoProxy === undefined) delete process.env.no_proxy; else process.env.no_proxy = prevLowerNoProxy;
  });
  process.env.HTTP_PROXY = `http://127.0.0.1:${proxyPort}`;
  delete process.env.http_proxy;
  delete process.env.NO_PROXY;
  delete process.env.no_proxy;

  upstreamMode = 'sse-chat';
  assert.equal(await consumeText(defaultProtocol, makeWireRequest(upstreamUrl, 'chat-completions')), 'via-chat-completions');
  assert.equal(proxyLog.length, 0, 'defaultProtocol MUST ignore HTTP_PROXY and connect directly');
  assert.equal(upstreamHits.length, 1);

  // 2. Explicit custom proxy with UTF-8 Basic auth across ALL 3 built-in protocols
  const authProxyProto = createDefaultProtocol({
    proxy: `http://alice:p%C3%A4ssw%C3%B6rd@127.0.0.1:${proxyPort}`,
  });
  const expectedBasic = `Basic ${Buffer.from('alice:pässwörd', 'utf8').toString('base64')}`;

  for (const [mode, type] of [
    ['sse-chat', 'chat-completions'],
    ['sse-responses', 'openai-responses'],
    ['sse-anthropic', 'anthropic-messages'],
  ] as const) {
    upstreamMode = mode;
    const text = await consumeText(authProxyProto, makeWireRequest(upstreamUrl, type));
    assert.equal(text, `via-${type}`);
  }
  assert.equal(proxyLog.length, 3);
  for (const entry of proxyLog) {
    assert.equal(entry.proxyAuth, expectedBasic);
    assert.ok(entry.url.startsWith(upstreamUrl));
  }

  // 3. Username-only Basic auth (`solo@`)
  const userOnlyProto = createDefaultProtocol({ proxy: `http://solo@127.0.0.1:${proxyPort}` });
  upstreamMode = 'sse-chat';
  assert.equal(await consumeText(userOnlyProto, makeWireRequest(upstreamUrl, 'chat-completions')), 'via-chat-completions');
  assert.equal(proxyLog.at(-1)?.proxyAuth, `Basic ${Buffer.from('solo:', 'utf8').toString('base64')}`);

  // 4. `noProxy` CIDR bypass routes directly without hitting proxy
  const bypassedProto = createDefaultProtocol({
    proxy: { url: `http://127.0.0.1:${proxyPort}`, noProxy: ['127.0.0.0/8'] },
  });
  const proxyCountBeforeBypass = proxyLog.length;
  assert.equal(await consumeText(bypassedProto, makeWireRequest(upstreamUrl, 'chat-completions')), 'via-chat-completions');
  assert.equal(proxyLog.length, proxyCountBeforeBypass, 'CIDR noProxy must bypass proxy completely');

  // 5. HTTP 407 from proxy maps to non-retryable `invalid-request` with `details === undefined` across ALL 3 protocols
  proxyForce407 = true;
  for (const type of ['chat-completions', 'openai-responses', 'anthropic-messages'] as const) {
    const err407 = await expectStreamModelErr(authProxyProto, makeWireRequest(upstreamUrl, type));
    assert.equal(err407.code, 'invalid-request', type);
    assert.equal(err407.retryable, false, type);
    assert.equal(err407.details, undefined, type);
    assert.equal(err407.message.includes('SECRET'), false, type);
    assert.equal(err407.message.includes('alice'), false, type);
  }
  proxyForce407 = false;

  // 6. 3xx redirect via proxy MUST NOT be followed (`invalid-request`)
  upstreamMode = 'redirect';
  const err302 = await expectStreamModelErr(authProxyProto, makeWireRequest(upstreamUrl, 'chat-completions'));
  assert.equal(err302.code, 'invalid-request');
  assert.equal(err302.retryable, false);

  // 7. Duplicate `Retry-After` headers preserved via `rawHeaders` through proxy!
  upstreamMode = '429-dup-ra';
  const err429 = await expectStreamModelErr(authProxyProto, makeWireRequest(upstreamUrl, 'chat-completions'));
  assert.equal(err429.code, 'rate-limit');
  assert.equal(err429.retryAfterMs, 7000);
  assert.deepEqual(err429.details, { status: 429, retryAfterMs: 7000, upstream: { message: 'UPSTREAM_429_SECRET' } });

  // 8. Null-body `204` status synthesizes Web `Response(null, { status: 204 })` without TypeError
  upstreamMode = '204';
  const res204 = await postSseRequest(
    new URL(`${upstreamUrl}/v1/chat/completions`),
    { headers: [['content-type', 'application/json']], body: '{}', signal: new AbortController().signal },
    normalizeProxyConfig(`http://127.0.0.1:${proxyPort}`),
  );
  assert.equal(res204.status, 204);
  assert.equal(res204.body, null);

  // 9. Per-request `env` mode: dynamic update + fail-closed `socks5://` with ZERO credential leak
  const envProto = createDefaultProtocol({ proxy: 'env' });
  upstreamMode = 'sse-chat';
  process.env.HTTP_PROXY = `127.0.0.1:${proxyPort}`; // scheme-less normalized to http://
  const proxyCountBeforeEnv = proxyLog.length;
  assert.equal(await consumeText(envProto, makeWireRequest(upstreamUrl, 'chat-completions')), 'via-chat-completions');
  assert.equal(proxyLog.length, proxyCountBeforeEnv + 1);

  // Dynamic env change to unsupported socks5:// -> fail-closed transport/send-exception (zero env/cred leak!)
  process.env.HTTP_PROXY = 'socks5://env-user:env-secret-pw@127.0.0.1:1080';
  const errSocks = await expectStreamModelErr(envProto, makeWireRequest(upstreamUrl, 'chat-completions'));
  assert.equal(errSocks.code, 'transport');
  assert.equal(errSocks.retryable, true);
  assert.equal(errSocks.details?.transport?.source, 'send-exception');
  assert.equal(JSON.stringify(errSocks.details).includes('env-secret'), false);
  assert.equal(errSocks.message.includes('env-secret'), false);

  // Unreachable proxy with credentials -> zero credential leak in error, journal, or WatchStream!
  const deadProxyProto = createDefaultProtocol({
    proxy: 'http://leak-user:SUPER_SECRET_PROXY_PASS@127.0.0.1:1',
  });
  const dataDir = tempDataDir(t, 'solaris-v013-proxy-');
  const leakServer = await createAgentServer({
    dataDir,
    profiles: [makeProfile({ id: 'p-leak', models: { default: 'prov/fast', allowed: ['prov/fast', 'prov/alt'] }, limits: { modelRetry: { maxAttempts: 2, initialDelayMs: 0, maxDelayMs: 0 } } })],
    providers: [{
      id: 'prov',
      type: 'chat-completions',
      baseUrl: upstreamUrl,
      auth: { scheme: 'bearer', credentialRef: 'key' },
      models: [
        // TWO catalog models sharing the SAME wireModelId!
        { id: 'fast', wireModelId: 'shared-wire', contextTokens: 8192, maxOutputTokens: 256 },
        { id: 'alt', wireModelId: 'shared-wire', contextTokens: 16384, maxOutputTokens: 512 },
      ],
    }],
    resolveCredential: () => 'sk-upstream',
    protocol: deadProxyProto,
  });
  t.after(() => leakServer.close());

  const leakSess = await leakServer.createSession({ sessionId: 'proxy-leak', profileId: 'p-leak' });
  const leakWatch: WatchEvent[] = [];
  const ws = leakSess.watch();
  const wp = (async () => { for await (const ev of ws) leakWatch.push(ev); })();
  await leakSess.submit('trigger proxy fail');
  await leakSess.whenIdle();
  await ws.return();
  await wp;
  await leakSess.close();

  const journalRaw = readFileSync(join(dataDir, 'sessions', 'proxy-leak', 'journal.jsonl'), 'utf8');
  assert.equal(journalRaw.includes('SUPER_SECRET_PROXY_PASS'), false, 'proxy password MUST NEVER appear in journal');
  assert.equal(journalRaw.includes('leak-user'), false, 'proxy user MUST NEVER appear in journal');
  assert.equal(JSON.stringify(leakWatch).includes('SUPER_SECRET_PROXY_PASS'), false, 'proxy password MUST NEVER appear in WatchStream');
  assert.ok(leakWatch.some(e => e.type === 'attempt_retry' && e.code === 'transport'));

  // 10. WeakMap selected-entry dispatch: `createDefaultProtocol({ proxy })` with shared wireModelId succeeds!
  upstreamMode = 'sse-chat';
  const liveProxyProto = createDefaultProtocol({ proxy: `http://127.0.0.1:${proxyPort}` });
  const sharedServer = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-v013-proxy-shared-'),
    profiles: [makeProfile({ id: 'p-shared', models: { default: 'prov/fast', allowed: ['prov/fast', 'prov/alt'] } })],
    providers: [{
      id: 'prov',
      type: 'chat-completions',
      baseUrl: upstreamUrl,
      auth: { scheme: 'bearer', credentialRef: 'key' },
      models: [
        { id: 'fast', wireModelId: 'shared-wire', contextTokens: 8192, maxOutputTokens: 256 },
        { id: 'alt', wireModelId: 'shared-wire', contextTokens: 16384, maxOutputTokens: 512 },
      ],
    }],
    resolveCredential: () => 'sk-upstream',
    protocol: liveProxyProto,
  });
  t.after(() => sharedServer.close());
  const sharedSess = await sharedServer.createSession({ sessionId: 'shared-wire-ok', profileId: 'p-shared' });
  await sharedSess.submit('hello via proxy');
  await sharedSess.whenIdle();
  assert.equal(sharedSess.turns().at(-1)?.status, 'completed');
  await sharedSess.close();

  // 11. AbortSignal during proxied streaming tears down upstream stream cleanly & preserves cancel precedence!
  upstreamMode = 'stall';
  const abortCtrl = new AbortController();
  const capturedDiag: TransportDiagnostic[] = [];
  installTransportDiagnostics(d => capturedDiag.push(d));
  t.after(() => installTransportDiagnostics(null));

  const stalledStreamPromise = (async () => {
    for await (const _ of liveProxyProto.stream(makeWireRequest(upstreamUrl, 'chat-completions'), abortCtrl.signal)) {
      // wait until abort
    }
  })();
  // Give proxy + upstream a moment to open the stream, then abort
  await new Promise(r => setTimeout(r, 40));
  abortCtrl.abort('caller-cancel');
  await assert.rejects(() => stalledStreamPromise, err => err === 'caller-cancel');
  assert.equal(capturedDiag.length, 0, 'aborted proxied request must NOT emit spurious send-exception diagnostic');
  await Promise.race([stallClosedP, new Promise(r => setTimeout(r, 500))]);
  (stallRes as http.ServerResponse | null)?.destroy();
});

test('v0.13.0 P8: real HTTPS CONNECT tunnel (unlistening proxy-only target, single-conn proof, IPv4+IPv6 IP-only certs, DNS-only cert rejection on IP, IP-only https:// proxy SNI isolation for forward & TLS-in-TLS, piggybacked head unshift, zero upstream headers on CONNECT, and non-200 CONNECT)', async t => {
  const certDir = tempDataDir(t, 'solaris-v013-tls-');
  const genCert = (name: string, subj: string, san: string): { keyPath: string; certPath: string } => {
    const keyPath = join(certDir, `${name}-key.pem`);
    const certPath = join(certDir, `${name}-cert.pem`);
    execFileSync('openssl', [
      'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
      '-keyout', keyPath, '-out', certPath, '-days', '1',
      '-subj', subj,
      '-addext', `subjectAltName=${san}`,
    ], { stdio: 'ignore' });
    return { keyPath, certPath };
  };

  // Three STRICTLY separated certs with distinct Subject DNs (so OpenSSL X509_STORE never collides):
  // 1) IP-only upstream cert (IP:127.0.0.1, IP:::1 — NO DNS:localhost!)
  const ipOnly = genCert('ip-only', '/CN=solaris-test-upstream-ip', 'IP:127.0.0.1,IP:::1');
  // 2) DNS-only upstream cert (DNS:localhost — NO IP SANs!)
  const dnsOnly = genCert('dns-only', '/CN=solaris-test-upstream-dns', 'DNS:localhost');
  // 3) IP-only HTTPS proxy cert (IP:127.0.0.1 — NO DNS:localhost!)
  const proxyIpOnly = genCert('proxy-ip-only', '/CN=solaris-test-proxy-ip', 'IP:127.0.0.1');

  // Combined trust bundle for NODE_EXTRA_CA_CERTS inside the isolated child process
  const caBundlePath = join(certDir, 'ca-bundle.pem');
  writeFileSync(
    caBundlePath,
    [ipOnly.certPath, dnsOnly.certPath, proxyIpOnly.certPath].map(p => readFileSync(p, 'utf8')).join('\n'),
  );

  const defaultProtoUrl = new URL('../src/llm/defaultProtocol.js', import.meta.url).href;
  const script = `
    import assert from 'node:assert/strict';
    import { readFileSync } from 'node:fs';
    import http from 'node:http';
    import https from 'node:https';
    import net from 'node:net';
    import { createDefaultProtocol } from ${JSON.stringify(defaultProtoUrl)};

    const ipOnlyKey = readFileSync(${JSON.stringify(ipOnly.keyPath)});
    const ipOnlyCert = readFileSync(${JSON.stringify(ipOnly.certPath)});
    const dnsOnlyKey = readFileSync(${JSON.stringify(dnsOnly.keyPath)});
    const dnsOnlyCert = readFileSync(${JSON.stringify(dnsOnly.certPath)});
    const proxyIpOnlyKey = readFileSync(${JSON.stringify(proxyIpOnly.keyPath)});
    const proxyIpOnlyCert = readFileSync(${JSON.stringify(proxyIpOnly.certPath)});

    const SSE_OK =
      'data: {"choices":[{"index":0,"delta":{"content":"tls-tunnel-ok"},"finish_reason":null}]}\\n\\n'
      + 'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\\n\\n'
      + 'data: [DONE]\\n\\n';

    // Upstream 1: IP-only TLS server on IPv4 127.0.0.1
    let ipV4ConnCount = 0;
    let ipV4Sni = 'UNSET';
    let ipV4Headers = null;
    const ipV4Upstream = https.createServer({ key: ipOnlyKey, cert: ipOnlyCert }, (req, res) => {
      ipV4Sni = req.socket.servername ?? false;
      ipV4Headers = { ...req.headers };
      req.resume();
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end(SSE_OK);
    });
    ipV4Upstream.on('connection', () => { ipV4ConnCount += 1; });
    await new Promise(r => ipV4Upstream.listen(0, '127.0.0.1', () => r()));
    const ipV4Port = ipV4Upstream.address().port;

    // Upstream 2: IP-only TLS server on IPv6 ::1
    let ipV6ConnCount = 0;
    let ipV6Sni = 'UNSET';
    const ipV6Upstream = https.createServer({ key: ipOnlyKey, cert: ipOnlyCert }, (req, res) => {
      ipV6Sni = req.socket.servername ?? false;
      req.resume();
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end(SSE_OK);
    });
    ipV6Upstream.on('connection', () => { ipV6ConnCount += 1; });
    await new Promise(r => ipV6Upstream.listen(0, '::1', () => r()));
    const ipV6Port = ipV6Upstream.address().port;

    // Upstream 3: DNS-only (DNS:localhost) TLS server on 127.0.0.1 (exposed ONLY via proxy alias localhost:19999!)
    let dnsConnCount = 0;
    let dnsSni = 'UNSET';
    let dnsHeaders = null;
    const dnsUpstream = https.createServer({ key: dnsOnlyKey, cert: dnsOnlyCert }, (req, res) => {
      dnsSni = req.socket.servername ?? false;
      dnsHeaders = { ...req.headers };
      req.resume();
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end(SSE_OK);
    });
    dnsUpstream.on('connection', () => { dnsConnCount += 1; });
    await new Promise(r => dnsUpstream.listen(0, '127.0.0.1', () => r()));
    const dnsPort = dnsUpstream.address().port;

    // Upstream 4: Plain HTTP server on 127.0.0.1 (exposed ONLY via https:// proxy alias http://localhost:19998!)
    let plainConnCount = 0;
    const plainUpstream = http.createServer((req, res) => {
      req.resume();
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end(SSE_OK);
    });
    plainUpstream.on('connection', () => { plainConnCount += 1; });
    await new Promise(r => plainUpstream.listen(0, '127.0.0.1', () => r()));
    const plainPort = plainUpstream.address().port;

    const connectObservations = [];
    const httpsProxySniLog = [];
    let rejectConnect = false;

    function attachConnectHandler(server, recordProxySni) {
      server.on('connect', (req, clientSocket, head) => {
        if (recordProxySni) {
          httpsProxySniLog.push({ kind: 'CONNECT', sni: clientSocket.servername ?? false });
        }
        connectObservations.push({
          authority: req.url,
          headers: { ...req.headers },
        });
        if (rejectConnect) {
          clientSocket.write('HTTP/1.1 407 Proxy Authentication Required\\r\\n\\r\\n');
          clientSocket.destroy();
          return;
        }
        // Unlistening proxy-only alias: localhost:19999 -> dnsUpstream (proves direct bypass is IMPOSSIBLE!)
        let host;
        let port;
        if (req.url === 'localhost:19999') {
          host = '127.0.0.1';
          port = dnsPort;
        } else {
          const m = /^(?:\\[([^\\]]+)\\]|([^:]+)):(\\d+)$/.exec(req.url);
          assert.ok(m, 'valid CONNECT authority: ' + req.url);
          host = m[1] || m[2];
          port = Number(m[3]);
        }
        const targetSocket = net.connect(port, host, () => {
          clientSocket.write('HTTP/1.1 200 Connection Established\\r\\n\\r\\n');
          if (head.length > 0) targetSocket.write(head);
          targetSocket.pipe(clientSocket);
          clientSocket.pipe(targetSocket);
        });
        targetSocket.on('error', () => clientSocket.destroy());
        clientSocket.on('error', () => targetSocket.destroy());
        targetSocket.on('close', () => clientSocket.destroy());
        clientSocket.on('close', () => targetSocket.destroy());
      });
    }

    // Proxy 1: Cleartext HTTP CONNECT proxy on 127.0.0.1
    const httpProxy = http.createServer();
    attachConnectHandler(httpProxy, false);
    await new Promise(r => httpProxy.listen(0, '127.0.0.1', () => r()));
    const httpProxyPort = httpProxy.address().port;

    // Proxy 2: HTTPS proxy with IP-ONLY cert (SAN=IP:127.0.0.1, NO DNS:localhost!) supporting BOTH forward HTTP & CONNECT!
    const httpsProxy = https.createServer({ key: proxyIpOnlyKey, cert: proxyIpOnlyCert }, (req, res) => {
      httpsProxySniLog.push({ kind: 'FORWARD', sni: req.socket.servername ?? false });
      const target = new URL(req.url);
      // Forward unlistening proxy-only alias http://localhost:19998 -> plainUpstream!
      const fwdHost = target.hostname === 'localhost' && target.port === '19998' ? '127.0.0.1' : target.hostname;
      const fwdPort = target.hostname === 'localhost' && target.port === '19998' ? plainPort : Number(target.port || 80);
      const fwdHeaders = { ...req.headers };
      delete fwdHeaders['proxy-authorization'];
      const upReq = http.request({
        host: fwdHost,
        port: fwdPort,
        method: req.method,
        path: target.pathname + target.search,
        headers: fwdHeaders,
      }, upRes => {
        res.writeHead(upRes.statusCode ?? 502, upRes.rawHeaders);
        upRes.pipe(res);
      });
      upReq.on('error', () => { res.writeHead(502); res.end(); });
      res.on('close', () => { if (!res.writableEnded) upReq.destroy(); });
      req.pipe(upReq);
    });
    attachConnectHandler(httpsProxy, true);
    await new Promise(r => httpsProxy.listen(0, '127.0.0.1', () => r()));
    const httpsProxyPort = httpsProxy.address().port;

    const makeReq = (baseUrl) => ({
      provider: {
        id: 'prov',
        type: 'chat-completions',
        baseUrl,
        endpoint: { headers: { 'x-custom-upstream': 'UPSTREAM_ONLY_HEADER' } },
        auth: { scheme: 'bearer', credentialRef: 'key' },
        models: [{ id: 'fast', contextTokens: 8192, maxOutputTokens: 256 }],
      },
      payload: { model: 'fast', messages: [{ role: 'user', content: 'hi' }], maxOutputTokens: 64 },
      secret: 'sk-SUPER-SECRET-UPSTREAM',
    });

    async function run(proto, baseUrl) {
      let text = '';
      for await (const ev of proto.stream(makeReq(baseUrl), new AbortController().signal)) {
        if (ev.type === 'result') text = ev.text;
      }
      return text;
    }

    const p1 = createDefaultProtocol({ proxy: 'http://tunnelUser:tunnelPass@127.0.0.1:' + httpProxyPort });

    // [P0-1] A. Unlistening target authority (https://localhost:19999/v1) reachable ONLY through proxy CONNECT!
    // Also proves upstreamConnCount === 1 (ZERO second direct connection bypassing the tunnel!).
    assert.equal(await run(p1, 'https://localhost:19999/v1'), 'tls-tunnel-ok');
    assert.equal(dnsConnCount, 1, 'MUST open exactly 1 upstream TCP connection through the CONNECT tunnel');
    assert.equal(dnsSni, 'localhost', 'SNI MUST be set for DNS hostname');
    assert.equal(dnsHeaders.authorization, 'Bearer sk-SUPER-SECRET-UPSTREAM');
    assert.equal(dnsHeaders['x-custom-upstream'], 'UPSTREAM_ONLY_HEADER');
    assert.equal(dnsHeaders['proxy-authorization'], undefined, 'upstream MUST NOT receive Proxy-Authorization');
    const cAlias = connectObservations[0];
    assert.equal(cAlias.authority, 'localhost:19999');
    assert.equal(cAlias.headers.host, 'localhost:19999');
    assert.equal(cAlias.headers['proxy-authorization'], 'Basic ' + Buffer.from('tunnelUser:tunnelPass').toString('base64'));
    assert.equal(cAlias.headers.authorization, undefined, 'CONNECT MUST NEVER send upstream Authorization');
    assert.equal(cAlias.headers['x-api-key'], undefined, 'CONNECT MUST NEVER send upstream x-api-key');
    assert.equal(cAlias.headers['x-custom-upstream'], undefined, 'CONNECT MUST NEVER send provider.endpoint.headers');

    // [P0-2] B. IPv4 IP-only cert (SAN=IP:127.0.0.1,IP:::1 — NO DNS:localhost!) succeeds with omitted SNI & 1 conn!
    assert.equal(await run(p1, 'https://127.0.0.1:' + ipV4Port + '/v1'), 'tls-tunnel-ok');
    assert.equal(ipV4ConnCount, 1, 'IPv4 tunnel MUST open exactly 1 upstream connection');
    assert.equal(Boolean(ipV4Sni), false, 'SNI MUST be omitted for IPv4 literal per RFC 6066');
    assert.equal(ipV4Headers.authorization, 'Bearer sk-SUPER-SECRET-UPSTREAM');

    // [P0-1 + P0-2] C. Live IPv6 https://[::1]:<port> end-to-end through CONNECT [::1]:<port> against IP-only cert!
    assert.equal(await run(p1, 'https://[::1]:' + ipV6Port + '/v1'), 'tls-tunnel-ok');
    assert.equal(ipV6ConnCount, 1, 'IPv6 tunnel MUST open exactly 1 upstream connection');
    assert.equal(Boolean(ipV6Sni), false, 'SNI MUST be omitted for IPv6 literal per RFC 6066');
    const cIpv6 = connectObservations[2];
    assert.equal(cIpv6.authority, '[::1]:' + ipV6Port);
    assert.equal(cIpv6.headers.host, '[::1]:' + ipV6Port);
    assert.equal(cIpv6.headers.authorization, undefined);

    // [P0-2 negative] D. DNS:localhost-only cert MUST be REJECTED when connecting to IP literal https://127.0.0.1:<dnsPort>!
    let errMismatch;
    try {
      await run(p1, 'https://127.0.0.1:' + dnsPort + '/v1');
    } catch (e) { errMismatch = e; }
    assert.equal(errMismatch?.code, 'transport', 'DNS-only cert must fail identity check for IP 127.0.0.1');
    assert.equal(errMismatch?.details?.transport?.source, 'send-exception');

    // [P1-1] E. IP-only https://127.0.0.1:<httpsProxyPort> proxy (SAN=IP:127.0.0.1, NO DNS:localhost):
    // BOTH forward http://localhost:19998 AND CONNECT localhost:19999 TLS-in-TLS MUST succeed with proxy SNI omitted!
    const pHttps = createDefaultProtocol({ proxy: 'https://tlsUser@127.0.0.1:' + httpsProxyPort });
    assert.equal(await run(pHttps, 'http://localhost:19998/v1'), 'tls-tunnel-ok');
    assert.equal(plainConnCount, 1);
    assert.equal(httpsProxySniLog[0].kind, 'FORWARD');
    assert.equal(Boolean(httpsProxySniLog[0].sni), false, 'https:// IP proxy MUST NOT send upstream host in SNI on forward HTTP');

    dnsConnCount = 0;
    dnsSni = 'UNSET';
    assert.equal(await run(pHttps, 'https://localhost:19999/v1'), 'tls-tunnel-ok');
    assert.equal(dnsConnCount, 1, 'TLS-in-TLS CONNECT MUST open exactly 1 upstream connection');
    assert.equal(httpsProxySniLog[1].kind, 'CONNECT');
    assert.equal(Boolean(httpsProxySniLog[1].sni), false, 'https:// IP proxy MUST NOT send upstream host in SNI on CONNECT');
    assert.equal(dnsSni, 'localhost', 'inner TLS inside TLS-in-TLS MUST still send upstream SNI=localhost');
    const cTlsInTls = connectObservations.at(-1);
    assert.equal(cTlsInTls.authority, 'localhost:19999');
    assert.equal(cTlsInTls.headers['proxy-authorization'], 'Basic ' + Buffer.from('tlsUser:').toString('base64'));
    assert.equal(cTlsInTls.headers.authorization, undefined);

    // F. Non-200 CONNECT (407) -> transport/send-exception without cred leak!
    rejectConnect = true;
    let errConnect;
    try {
      await run(p1, 'https://[::1]:8443/v1');
    } catch (e) { errConnect = e; }
    assert.equal(errConnect?.code, 'transport');
    assert.equal(errConnect?.retryable, true);
    assert.equal(errConnect?.details?.transport?.source, 'send-exception');
    assert.equal(errConnect?.message.includes('tunnelPass'), false);
    assert.equal(connectObservations.at(-1).authority, '[::1]:8443');

    // G. Piggybacked bytes (head.length > 0) on CONNECT 200 -> verifies socket.unshift(head) works!
    const rawHeadProxy = net.createServer(sock => {
      sock.once('data', () => {
        sock.end(Buffer.concat([
          Buffer.from('HTTP/1.1 200 Connection Established\\r\\n\\r\\n'),
          Buffer.from([0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x28]),
        ]));
      });
    });
    await new Promise(r => rawHeadProxy.listen(0, '127.0.0.1', () => r()));
    const rawHeadPort = rawHeadProxy.address().port;
    const pHead = createDefaultProtocol({ proxy: 'http://127.0.0.1:' + rawHeadPort });
    let errHead;
    try {
      await run(pHead, 'https://127.0.0.1:' + ipV4Port + '/v1');
    } catch (e) { errHead = e; }
    assert.equal(errHead?.code, 'transport');
    assert.equal(errHead?.details?.transport?.source, 'send-exception');

    const closeAll = [ipV4Upstream, ipV6Upstream, dnsUpstream, plainUpstream, httpProxy, httpsProxy, rawHeadProxy].map(
      s => new Promise(r => {
        s.close(() => r());
        if (typeof s.closeAllConnections === 'function') s.closeAllConnections();
      }),
    );
    await Promise.all(closeAll);
    console.log('HTTPS_CONNECT_TUNNEL_OK');
  `;

  const proc = await new Promise<{ status: number | null; stdout: string; stderr: string }>((resolve, reject) => {
    const child = spawn(process.execPath, ['--input-type=module', '-e', script], {
      env: { ...process.env, NODE_EXTRA_CA_CERTS: caBundlePath },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stdout.on('data', c => { stdout += c; });
    child.stderr.on('data', c => { stderr += c; });
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
      reject(new Error(`HTTPS CONNECT child timed out; stdout=${stdout} stderr=${stderr}`));
    }, 15_000);
    child.on('error', err => { clearTimeout(timer); reject(err); });
    child.on('close', code => { clearTimeout(timer); resolve({ status: code, stdout, stderr }); });
  });
  assert.equal(proc.status, 0, `HTTPS CONNECT test failed: stdout=${proc.stdout} stderr=${proc.stderr}`);
  assert.ok(proc.stdout.includes('HTTPS_CONNECT_TUNNEL_OK'));
});
