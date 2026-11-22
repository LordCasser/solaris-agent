/** Semantic output and the transport stream are bounded independently.

    The root contract sizes the semantic ceiling from the model declaration
    (`min(maxOutputTokens, contextTokens) * 4`, clamped to 1–8 MiB) and the
    transport ceiling from `max(4 MiB, semantic * 8)` clamped to 64 MiB, unless
    the model declares `streamByteLimit`. These tests drive the real Chat
    Completions parser over a real HTTP response: a frame-heavy stream under
    both ceilings must finish, and each ceiling reports its own code while the
    failed attempt keeps the usage it already observed. A shared wire name
    follows the selected catalog id through public generation, not array order. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { failedAttempt, runAttempt } from '../src/core/model/attempt.js';
import type { AttemptRecord } from '../src/core/model/attempt.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { Provider } from '../src/definitions/provider.js';
import { validateProvider } from '../src/definitions/provider.js';
import { ModelError } from '../src/errors/modelError.js';
import { ServiceError } from '../src/errors/serviceError.js';
import { createAgentServer, defineGenerationChannel } from '../src/index.js';
import { chatCompletions, streamLimits } from '../src/llm/protocol.js';
import type { ModelEvent, ModelRequest, Usage } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';

const MIB = 1024 * 1024;
const SEMANTIC_FLOOR = MIB;
const SEMANTIC_CAP = 8 * MIB;
const TRANSPORT_FLOOR = 4 * MIB;
const TRANSPORT_CAP = 64 * MIB;

/** The root formula, written out so the assertion is not the implementation. */
function expectedLimits(maxOutput: number, context: number, override?: number): { semantic: number; transport: number } {
  const semantic = Math.min(SEMANTIC_CAP, Math.max(SEMANTIC_FLOOR, Math.min(maxOutput, context) * 4));
  const transport = override ?? Math.min(TRANSPORT_CAP, Math.max(TRANSPORT_FLOOR, semantic * 8));
  return { semantic, transport };
}

/** One `data:` frame carrying `payload`. */
function sse(payload: unknown): string {
  return `data: ${JSON.stringify(payload)}\n\n`;
}

function content(text: string, finish: string | null = null): string {
  return sse({ choices: [{ index: 0, delta: { content: text }, finish_reason: finish }] });
}

function reasoning(text: string): string {
  return sse({ choices: [{ index: 0, delta: { reasoning_content: text }, finish_reason: null }] });
}

function toolArguments(text: string, finish: string | null = null): string {
  return sse({
    choices: [{
      index: 0,
      delta: { tool_calls: [{ index: 0, id: 'call-1', type: 'function', function: { name: 'lookup', arguments: text } }] },
      finish_reason: finish,
    }],
  });
}

/** Split one long body into content frames, optionally finishing on the last. */
function contents(text: string, finishLast = false): string {
  const parts: string[] = [];
  for (let at = 0; at < text.length; at += 200_000) parts.push(text.slice(at, at + 200_000));
  return parts.map((part, index) => content(part, finishLast && index === parts.length - 1 ? 'stop' : null)).join('');
}

function usageFrame(): string {
  return sse({ choices: [], usage: { prompt_tokens: 9, completion_tokens: 4 } });
}

function finishFrame(reason = 'stop'): string {
  return sse({ choices: [{ index: 0, delta: {}, finish_reason: reason }] });
}

function doneFrame(): string {
  return 'data: [DONE]\n\n';
}

/** One SSE comment frame whose body is exactly `bytes` (delimiter extra). */
function padding(bytes: number): string {
  return ':' + 'x'.repeat(bytes - 1) + '\n\n';
}

/** A model entry as the host declares it; values stay untyped so refusals are testable. */
type DeclaredModel = { id: string; wireModelId?: unknown; contextTokens?: unknown; maxOutputTokens?: unknown; streamByteLimit?: unknown };

/** One host-authored provider declaration, independent of the parser under test. */
function declaration(baseUrl: string, models: readonly DeclaredModel[] = [{ id: 'text' }]): Record<string, unknown> {
  return {
    id: 'prov',
    type: 'chat-completions',
    baseUrl,
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: models.map(entry => ({ contextTokens: 1_000_000, maxOutputTokens: 8192, ...entry })),
  };
}

/** The provider the assembly path actually hands the protocol. */
function provider(baseUrl: string, models: readonly DeclaredModel[] = [{ id: 'text' }]): Provider {
  return validateProvider(declaration(baseUrl, models));
}

/** Serve one fixed SSE body on an ephemeral port and return the base URL.

    `wires` records each request body's `model`, which is the wire name. */
async function serve(t: TestContext, body: string, wires?: string[]): Promise<string> {
  const bytes = Buffer.from(body, 'utf8');
  const server = http.createServer((incoming, response) => {
    const chunks: Buffer[] = [];
    incoming.on('data', chunk => chunks.push(chunk));
    incoming.on('end', () => {
      if (wires !== undefined) {
        const parsed: unknown = JSON.parse(Buffer.concat(chunks).toString('utf8'));
        assert.ok(parsed !== null && typeof parsed === 'object' && 'model' in parsed && typeof parsed.model === 'string');
        wires.push(parsed.model);
      }
      response.writeHead(200, { 'content-type': 'text/event-stream', 'content-length': bytes.byteLength, connection: 'close' });
      // A stream cut at a ceiling leaves the server writing to a closed socket.
      response.on('error', () => undefined);
      response.end(bytes);
    });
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

type StreamOptions = { wire?: string; models?: readonly DeclaredModel[]; maxOutputTokens?: number };

function payload(options: StreamOptions) {
  return {
    model: options.wire ?? 'text',
    messages: [{ role: 'user' as const, content: 'hello' }],
    maxOutputTokens: options.maxOutputTokens ?? 8192,
  };
}

/** Consume one stream to its end and return every event it reported. */
async function events(baseUrl: string, options: StreamOptions = {}): Promise<ModelEvent[]> {
  const request: ModelRequest = { provider: provider(baseUrl, options.models), payload: payload(options), secret: 'secret' };
  const collected: ModelEvent[] = [];
  for await (const event of chatCompletions.stream(request, new AbortController().signal)) collected.push(event);
  return collected;
}

/** The result event a completed stream ends with. */
function resultOf(reported: readonly ModelEvent[]): Extract<ModelEvent, { type: 'result' }> {
  const last = reported.at(-1);
  if (last?.type !== 'result') assert.fail('the stream must end with a result');
  return last;
}

/** The usage one failed attempt stored; absent when it stored no key. */
function storedUsage(record: AttemptRecord): Usage | undefined {
  return 'usage' in record ? record.usage : undefined;
}

/** Run one real attempt to its failure and build the record its caller writes. */
async function failure(baseUrl: string, options: StreamOptions = {}): Promise<{ error: ModelError; record: AttemptRecord }> {
  const request: FrozenRequest = {
    model: 'prov/text',
    wireModel: options.wire ?? 'text',
    maxOutputTokens: options.maxOutputTokens ?? 8192,
    origin: 'generation',
    purpose: 'answer',
    owner: { submissionId: 'req-1' },
    messages: [{ role: 'user', content: 'hello' }],
    frozenAt: '2026-01-01T00:00:00Z',
  };
  try {
    await runAttempt(chatCompletions, provider(baseUrl, options.models), request, 'secret', { signal: new AbortController().signal });
  } catch (error) {
    assert.ok(error instanceof ModelError, `expected a ModelError, got ${String(error)}`);
    return { error, record: failedAttempt(error.code, undefined, error) };
  }
  assert.fail('the stream was expected to hit a limit');
}

test('the two ceilings are the root formula, and streamByteLimit replaces only the transport', () => {
  const cases: readonly (readonly [number, number, number | undefined])[] = [
    [8192, 1_000_000, undefined],
    [300_000, 1_000_000, undefined],
    [3_000_000, 3_000_000, undefined],
    [1, 1, undefined],
    [300_000, 1_000_000, 5_000_000],
    [8192, 1_000_000, 12 * MIB],
  ];
  for (const [maxOutput, context, override] of cases) {
    const models: DeclaredModel[] = [{ id: 'text', maxOutputTokens: maxOutput, contextTokens: context, ...(override === undefined ? {} : { streamByteLimit: override }) }];
    const limits = streamLimits(provider('https://api.example.test/v1', models), payload({ maxOutputTokens: maxOutput }));
    assert.deepEqual(limits, expectedLimits(maxOutput, context, override), `maxOutput ${maxOutput} context ${context} override ${String(override)}`);
  }
});

test('a frame-heavy stream under both ceilings completes', async t => {
  // ① A 1M-context / 8192-output model: ~2.5MB of frames carrying ~20KB of text.
  const text = 'a'.repeat(20_000);
  const head = usageFrame() + contents(text) + finishFrame() + doneFrame();
  const pad = padding(8192);
  const body = head + pad.repeat(Math.floor((2_500_000 - Buffer.byteLength(head, 'utf8')) / Buffer.byteLength(pad, 'utf8')));
  assert.ok(Buffer.byteLength(body, 'utf8') > 512 * 1024);
  assert.ok(Buffer.byteLength(body, 'utf8') < 8 * MIB);

  const result = resultOf(await events(await serve(t, body)));
  assert.equal(result.text, text);
  assert.equal(result.stop, 'stop');
  assert.deepEqual(result.usage, { input: 9, output: 4 });
});

test('a 300,000-byte body and an exact 1 MiB body stay inside the semantic floor', async t => {
  // ⑥ The historical 300,000-byte body is unchanged; the floor itself is admitted.
  const text = 'x'.repeat(300_000);
  assert.equal(resultOf(await events(await serve(t, contents(text, true) + doneFrame()))).text, text);

  const exact = 'y'.repeat(SEMANTIC_FLOOR);
  const result = resultOf(await events(await serve(t, usageFrame() + contents(exact, true) + doneFrame())));
  assert.equal(Buffer.byteLength(result.text, 'utf8'), SEMANTIC_FLOOR);
});

test('a semantic overflow is model-output-too-large and keeps the observed usage', async t => {
  // ② / ⑤ Just past the 1 MiB floor, far under the 8 MiB transport ceiling.
  const { error, record } = await failure(await serve(t, usageFrame() + contents('a'.repeat(SEMANTIC_FLOOR + 1))));
  assert.equal(error.code, 'model-output-too-large');
  assert.equal(error.retryable, false);
  assert.equal(record.status, 'failed');
  assert.deepEqual('error' in record ? record.error : undefined, { code: 'model-output-too-large' });
  assert.deepEqual(storedUsage(record), { input: 9, output: 4 });
});

test('the semantic budget counts UTF-8 bytes', async t => {
  const under = '汉'.repeat(349_525);
  const over = '汉'.repeat(349_526);
  assert.equal(Buffer.byteLength(under, 'utf8'), SEMANTIC_FLOOR - 1);
  assert.ok(Buffer.byteLength(over, 'utf8') > SEMANTIC_FLOOR);
  assert.equal(resultOf(await events(await serve(t, contents(under, true) + doneFrame()))).text, under);
  assert.equal((await failure(await serve(t, contents(over)))).error.code, 'model-output-too-large');
});

test('a transport overflow is model-stream-too-large and keeps the observed usage', async t => {
  // ③ Nine 1 MiB comment frames: the text stays tiny, the transport passes 8 MiB.
  const body = usageFrame() + content('ok') + padding(MIB).repeat(9);
  assert.ok(Buffer.byteLength(body, 'utf8') > 8 * MIB);
  const { error, record } = await failure(await serve(t, body));
  assert.equal(error.code, 'model-stream-too-large');
  assert.notEqual(error.code, 'model-output-too-large');
  assert.equal(error.retryable, false);
  assert.deepEqual(storedUsage(record), { input: 9, output: 4 });
});

test('the ceilings scale with the declared token window', async t => {
  // min(300000, 1M) * 4 = 1_200_000 semantic; transport = 9_600_000.
  const models: DeclaredModel[] = [{ id: 'text', maxOutputTokens: 300_000, contextTokens: 1_000_000 }];
  const options: StreamOptions = { models, maxOutputTokens: 300_000 };
  const exact = 'a'.repeat(1_200_000);
  assert.equal(Buffer.byteLength(resultOf(await events(await serve(t, usageFrame() + contents(exact, true) + doneFrame()), options)).text, 'utf8'), 1_200_000);
  const over = await failure(await serve(t, contents('a'.repeat(1_200_001))), options);
  assert.equal(over.error.code, 'model-output-too-large');

  // Nine 1 MiB frames now pass: the formula widened the transport to 9.6 MB.
  const wide = usageFrame() + content('ok') + padding(MIB).repeat(9) + finishFrame() + doneFrame();
  assert.equal(resultOf(await events(await serve(t, wide), options)).text, 'ok');

  const huge = usageFrame() + content('ok') + padding(MIB).repeat(10) + finishFrame() + doneFrame();
  assert.equal((await failure(await serve(t, huge), options)).error.code, 'model-stream-too-large');
});

test('a declared streamByteLimit replaces the transport ceiling and nothing else', async t => {
  // ④ 5,000,000 bytes of transport: the formula's 9.6 MB would accept it.
  const tight = usageFrame() + content('ok') + padding(MIB).repeat(6);
  const models: DeclaredModel[] = [{ id: 'text', maxOutputTokens: 300_000, contextTokens: 1_000_000, streamByteLimit: 5_000_000 }];
  const tightFailure = await failure(await serve(t, tight), { models, maxOutputTokens: 300_000 });
  assert.equal(tightFailure.error.code, 'model-stream-too-large');
  assert.deepEqual(storedUsage(tightFailure.record), { input: 9, output: 4 });

  // The same body under the formula's ceiling completes, so the override is what refused it.
  const held = tight + finishFrame() + doneFrame();
  assert.ok(Buffer.byteLength(held, 'utf8') < 9_600_000);
  const formula: DeclaredModel[] = [{ id: 'text', maxOutputTokens: 300_000, contextTokens: 1_000_000 }];
  assert.equal(resultOf(await events(await serve(t, held), { models: formula, maxOutputTokens: 300_000 })).text, 'ok');

  // A looser declaration accepts a stream the formula refuses.
  const huge = usageFrame() + content('ok') + padding(MIB).repeat(10) + finishFrame() + doneFrame();
  assert.equal((await failure(await serve(t, huge), { models: formula, maxOutputTokens: 300_000 })).error.code, 'model-stream-too-large');
  const loose: DeclaredModel[] = [{ id: 'text', maxOutputTokens: 300_000, contextTokens: 1_000_000, streamByteLimit: 12 * MIB }];
  assert.equal(resultOf(await events(await serve(t, huge), { models: loose, maxOutputTokens: 300_000 })).text, 'ok');
});

test('a single frame over 1 MiB is model-stream-too-large', async t => {
  assert.equal(resultOf(await events(await serve(t, padding(MIB) + content('ok', 'stop') + doneFrame()))).text, 'ok');
  const over = await failure(await serve(t, padding(MIB + 1) + content('ok', 'stop') + doneFrame()));
  assert.equal(over.error.code, 'model-stream-too-large');
});

test('reasoning and tool arguments share the semantic budget', async t => {
  const under = resultOf(await events(await serve(t, contents('a'.repeat(400_000)) + reasoning('b'.repeat(400_000)) + finishFrame() + doneFrame())));
  assert.equal(under.text, 'a'.repeat(400_000));
  assert.equal((under.blocks ?? []).filter(block => block.type === 'reasoning').map(block => block.text).join(''), 'b'.repeat(400_000));

  const over = await failure(await serve(t, contents('a'.repeat(600_000)) + reasoning('b'.repeat(500_000))));
  assert.equal(over.error.code, 'model-output-too-large');

  const calls = resultOf(await events(await serve(t, contents('a'.repeat(400_000)) + toolArguments('c'.repeat(100), 'tool_calls') + doneFrame())));
  assert.deepEqual(calls.toolCalls, [{ id: 'call-1', name: 'lookup', arguments: 'c'.repeat(100) }]);

  const overCalls = await failure(await serve(t, contents('a'.repeat(600_000)) + toolArguments('c'.repeat(500_000))));
  assert.equal(overCalls.error.code, 'model-output-too-large');
});

test('the ceilings follow the one model whose wire name the request sends', async t => {
  // Each wire names one entry. A direct call may use that unique match.
  // Two entries sharing one wire are not selected by that name; see below.
  const models: DeclaredModel[] = [
    { id: 'text', wireModelId: 'other', contextTokens: 1_000_000, maxOutputTokens: 8192, streamByteLimit: 1024 },
    { id: 'wire-a', contextTokens: 1_000_000, maxOutputTokens: 8192 },
  ];
  const baseUrl = await serve(t, padding(2048) + content('ok', 'stop') + doneFrame());
  // Just over the first model's 1,024-byte override, far under the default formula.
  assert.equal(resultOf(await events(baseUrl, { wire: 'wire-a', models })).text, 'ok');
  assert.equal((await failure(baseUrl, { wire: 'other', models })).error.code, 'model-stream-too-large');
});

test('a declared streamByteLimit is a positive integer no larger than 64 MiB', () => {
  for (const value of [1, TRANSPORT_CAP]) {
    const declared = validateProvider(declaration('https://api.example.test/v1', [{ id: 'text', streamByteLimit: value }]));
    assert.equal(declared.models[0].streamByteLimit, value);
  }
  const omitted = validateProvider(declaration('https://api.example.test/v1'));
  assert.equal('streamByteLimit' in omitted.models[0], false);

  for (const value of [0, -1, true, 1.5, '1024', TRANSPORT_CAP + 1]) {
    try {
      validateProvider(declaration('https://api.example.test/v1', [{ id: 'text', streamByteLimit: value }]));
    } catch (error) {
      assert.ok(error instanceof ServiceError, `expected a ServiceError for ${String(value)}`);
      assert.equal(error.code, 'invalid-model', String(value));
      assert.equal(error.status, 400, String(value));
      continue;
    }
    assert.fail(`the declaration must be refused for ${String(value)}`);
  }
});

test('a shared wire without a catalog entry is invalid-model before any request', async t => {
  const low: DeclaredModel = { id: 'low', wireModelId: 'shared', streamByteLimit: 1024 };
  const mid: DeclaredModel = { id: 'mid', wireModelId: 'shared', streamByteLimit: 2048 };
  const wires: string[] = [];
  const baseUrl = await serve(t, usageFrame() + content('ok', 'stop') + doneFrame(), wires);
  for (const models of [[low, mid], [mid, low]] as const) {
    assert.throws(
      () => streamLimits(provider('https://api.example.test/v1', models), payload({ wire: 'shared' })),
      (error: unknown) => error instanceof ServiceError && error.code === 'invalid-model' && error.status === 400,
    );
    await assert.rejects(
      events(baseUrl, { wire: 'shared', models }),
      (error: unknown) => error instanceof ServiceError && error.code === 'invalid-model' && error.status === 400,
    );
  }
  assert.deepEqual(wires, []);
});

test('a built-in attempt without its catalog entry does not send', async t => {
  const wires: string[] = [];
  const baseUrl = await serve(t, content('ok', 'stop') + doneFrame(), wires);
  const models: DeclaredModel[] = [
    { id: 'wide', wireModelId: 'shared', streamByteLimit: 12 * MIB },
    { id: 'tight', wireModelId: 'shared', streamByteLimit: 1024 },
  ];
  const request: FrozenRequest = {
    model: 'prov/missing',
    wireModel: 'shared',
    maxOutputTokens: 8192,
    origin: 'generation',
    purpose: 'answer',
    owner: { submissionId: 'req-1' },
    messages: [{ role: 'user', content: 'hello' }],
    frozenAt: '2026-01-01T00:00:00Z',
  };
  await assert.rejects(
    runAttempt(chatCompletions, provider(baseUrl, models), request, 'secret', { signal: new AbortController().signal }),
    (error: unknown) => error instanceof ServiceError && error.code === 'invalid-model' && error.status === 400,
  );
  request.model = 'other/wide';
  await assert.rejects(
    runAttempt(chatCompletions, provider(baseUrl, models), request, 'secret', { signal: new AbortController().signal }),
    (error: unknown) => error instanceof ServiceError && error.code === 'invalid-model' && error.status === 400,
  );
  assert.deepEqual(wires, []);
});

/** One public generation of `key` against one provider whose models share a wire name. */
async function generation(t: TestContext, baseUrl: string, models: readonly DeclaredModel[], key: string): Promise<{
  result: { status: string; code?: string; output?: unknown; retryable?: boolean };
  request: { model: string; wireModel: string };
  attempt: Record<string, unknown> | undefined;
}> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-stream-entry-'));
  const server = createAgentServer({
    dataDir,
    channels: [defineGenerationChannel({
      name: 'gen',
      version: '1',
      model: 'prov/wide',
      instructions: 'Answer.',
      configuration: { conversations: { generate: { model: ['prov/wide', 'prov/tight'] } } },
    })],
    providers: [provider(baseUrl, models)],
    authorize: () => true,
    resolveCredential: () => 'secret',
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: { namespace: 'test', id: 'alice' } });
  session.configure({ conversations: { generate: { model: key } } });
  const result = await (await session.submit('r1', 'hello')).wait();
  await session.whenIdle();
  const requests = [...session.journal.records.values()].filter((value): value is { model: string; wireModel: string } => {
    return value !== null && typeof value === 'object' && 'wireModel' in value && 'origin' in value;
  });
  assert.equal(requests.length, 1);
  const attempts = [...session.journal.records.entries()].filter(([id]) => id.startsWith('attempt:')).map(([, value]) => value as Record<string, unknown>);
  assert.ok(attempts.length <= 1);
  return { result, request: requests[0], attempt: attempts[0] };
}

test('public generation uses the selected entry when two ids share a wire name', async t => {
  // The success text stays small: a body past the 1 MiB semantic floor cannot
  // be journaled (`record-too-large` is 1 MiB). The token window is checked below.
  const wide: DeclaredModel = {
    id: 'wide', wireModelId: 'shared', contextTokens: 1_000_000, maxOutputTokens: 300_000, streamByteLimit: 12 * MIB,
  };
  const tight: DeclaredModel = {
    id: 'tight', wireModelId: 'shared', contextTokens: 1_000_000, maxOutputTokens: 8192, streamByteLimit: 5_000_000,
  };
  const transport = usageFrame() + content('ok') + padding(MIB).repeat(6) + finishFrame() + doneFrame();
  assert.ok(Buffer.byteLength(transport, 'utf8') > 5_000_000);
  assert.ok(Buffer.byteLength(transport, 'utf8') < 12 * MIB);
  const wires: string[] = [];
  const baseUrl = await serve(t, transport, wires);

  for (const models of [[wide, tight], [tight, wide]] as const) {
    const before = wires.length;
    const loose = await generation(t, baseUrl, models, 'prov/wide');
    assert.deepEqual(loose.result, { status: 'completed', output: 'ok' });
    assert.equal(loose.request.model, 'prov/wide');
    assert.equal(loose.request.wireModel, 'shared');

    const refused = await generation(t, baseUrl, models, 'prov/tight');
    assert.deepEqual(refused.result, { status: 'failed', code: 'model-stream-too-large', retryable: false });
    assert.equal(refused.request.model, 'prov/tight');
    assert.equal(refused.request.wireModel, 'shared');
    assert.equal(refused.attempt?.status, 'failed');
    assert.deepEqual(refused.attempt?.error, { code: 'model-stream-too-large' });
    assert.deepEqual(refused.attempt?.usage, { input: 9, output: 4 });
    assert.deepEqual(wires.slice(before), ['shared', 'shared']);
  }
});

test('the selected catalog entry contributes its own token window', async t => {
  const wide: DeclaredModel = {
    id: 'wide', wireModelId: 'shared', contextTokens: 1_000_000, maxOutputTokens: 300_000, streamByteLimit: 12 * MIB,
  };
  const tight: DeclaredModel = {
    id: 'tight', wireModelId: 'shared', contextTokens: 1_000_000, maxOutputTokens: 8192, streamByteLimit: 12 * MIB,
  };
  const text = 'a'.repeat(1_100_000);
  const body = usageFrame() + contents(text, true) + doneFrame();
  assert.ok(Buffer.byteLength(text, 'utf8') > SEMANTIC_FLOOR && Buffer.byteLength(text, 'utf8') < 1_200_000);
  assert.ok(Buffer.byteLength(body, 'utf8') < 12 * MIB);
  const baseUrl = await serve(t, body);

  for (const models of [[wide, tight], [tight, wide]] as const) {
    for (const [key, output] of [['prov/wide', 300_000], ['prov/tight', 8192]] as const) {
      const request: FrozenRequest = {
        model: key,
        wireModel: 'shared',
        maxOutputTokens: output,
        origin: 'generation',
        purpose: 'answer',
        owner: { submissionId: 'req-1' },
        messages: [{ role: 'user', content: 'hello' }],
        frozenAt: '2026-01-01T00:00:00Z',
      };
      try {
        const result = await runAttempt(chatCompletions, provider(baseUrl, models), request, 'secret', { signal: new AbortController().signal });
        assert.equal(key, 'prov/wide');
        assert.equal(Buffer.byteLength(result.text, 'utf8'), 1_100_000);
        assert.equal(result.stop, 'stop');
      } catch (error) {
        assert.equal(key, 'prov/tight');
        assert.ok(error instanceof ModelError);
        assert.equal(error.code, 'model-output-too-large');
        assert.equal(error.retryable, false);
        const record = failedAttempt(error.code, undefined, error);
        assert.equal(record.status, 'failed');
        assert.deepEqual('error' in record ? record.error : undefined, { code: 'model-output-too-large' });
        assert.deepEqual(storedUsage(record), { input: 9, output: 4 });
      }
    }
  }
});
