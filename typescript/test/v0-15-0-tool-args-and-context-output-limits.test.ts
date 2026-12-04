/** v0.15.0 verification suite:
 *  - T1: Context-aware output limit formula (IEEE-754), Profile.context dual-gate validation, canonical updateSurface, zero v6 409
 *  - T2: Pillar 1 unit & adversarial bounds (summarizeToolArguments, selectMessageToolArguments, Anthropic parseToolUseInput)
 *  - T3: Pillar 1 live HTTP 3-protocol replay (16 KiB & 200 KiB verbatim, 350 KiB & >1 MiB summaries, 10x55 KiB batch, legacy v0.14.0 4096-char healing)
 *  - T4: Pillar 2 dynamic scaling, toModelParts halving, binary-search \u0000, read_artifact, load_skill, errorContent, [artifact:] crossing
 *  - T5: Scheduler (no redundant schedule.content, background service-ready metaIndex warm read_artifact, late >64KiB results, recovery double-delivery guard)
 *        & L2 requestBody offloading (10x120 KiB multi-turn, attempt-1, warm/cold reopen, SessionInspector, forkSession + _artifactRef safety). */
import assert from 'node:assert/strict';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer as createHttpServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
  createAgentServer,
  DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
  DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO,
  defineProfile,
  defineTool,
  ERROR_CONTENT_MAX_BYTES,
  MAX_TOOL_OUTPUT_BYTES,
  MAX_TOOL_OUTPUT_CONTEXT_RATIO,
  MIN_BATCH_PER_CALL_OUTPUT_BYTES,
  MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES,
  MIN_TOOL_OUTPUT_BYTES,
  resolveSingleToolOutputLimit,
  resolveToolOutputLimit,
  ServiceError,
  TOOL_OUTPUT_BYTES_PER_TOKEN,
  type ModelRequest,
  type Provider,
  type ProviderProtocol,
} from '../src/index.js';
import { parseToolUseInput, wireAnthropicMessagesInput } from '../src/llm/anthropicMessages.js';
import { buildLoadSkillReceipt } from '../src/runtime/context/discovery.js';
import {
  ARG_SUMMARY_MAX_TOTAL_BYTES,
  BATCH_ADMIT_ROW_CAP_BYTES,
  inspectRawArguments,
  minimalArgumentSummary,
  selectMessageToolArguments,
  serializedInnerJsonBytes,
  summarizeToolArguments,
} from '../src/runtime/tools/arguments.js';
import { encodeArtifactPage, storeEvidence } from '../src/runtime/tools/evidence.js';
import { errorContent, projectedContent } from '../src/runtime/tools/projection.js';
import { Journal, MAX_RECORD_BYTES } from '../src/storage/journal.js';
import { decodeResponses, encodeResponses, INLINE_REQUEST_PAYLOAD_BYTES, readRequestBody } from '../src/storage/response.js';
import { MockProtocol } from './fakes.js';

function tempDir(t: test.TestContext, prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

function makeProvider(contextTokens: number, id = 'prov', modelId = 'm1'): Provider {
  return {
    id,
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: modelId, contextTokens, maxOutputTokens: 8192, inputModalities: ['text', 'image'] }],
  };
}

function writeSse(res: ServerResponse, frames: readonly { event?: string; data: unknown }[]): void {
  res.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8' });
  for (const frame of frames) {
    if (frame.event !== undefined) res.write(`event: ${frame.event}\n`);
    const text = typeof frame.data === 'string' ? frame.data : JSON.stringify(frame.data);
    res.write(`data: ${text}\n\n`);
  }
  res.end();
}

async function readBody(req: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  return Buffer.concat(chunks).toString('utf8');
}

// ============================================================================
// T1: IEEE-754 Formula, Profile.context Dual-Gate Validation, Canonical Surface, Zero v6 409
// ============================================================================

test('v0.15.0 T1: IEEE-754 output limit table, dual-gate Profile.context validation, canonical updateSurface & zero v6 409', async t => {
  // 1) Constants & exact IEEE-754 design.md §4.2 table
  assert.equal(TOOL_OUTPUT_BYTES_PER_TOKEN, 4);
  assert.equal(DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO, 0.10);
  assert.equal(MAX_TOOL_OUTPUT_CONTEXT_RATIO, 0.50);
  assert.equal(MIN_TOOL_OUTPUT_BYTES, 8_192);
  assert.equal(MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES, 4_096);
  assert.equal(MAX_TOOL_OUTPUT_BYTES, 262_144);
  assert.equal(DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES, 65_536);
  assert.equal(BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES, 393_216);
  assert.equal(MIN_BATCH_PER_CALL_OUTPUT_BYTES, 1_024);
  assert.equal(ERROR_CONTENT_MAX_BYTES, 8_192);

  const table: Array<[number | undefined, number, number, number, number]> = [
    [100, 1_024, 1_024, 1_024, 1_024],
    [1_024, 4_096, 2_048, 1_024, 1_024],
    [8_192, 8_192, 8_192, 4_096, 2_048],
    [32_768, 13_107, 13_107, 6_553, 3_276],
    [65_536, 26_214, 26_214, 13_107, 6_553],
    [128_000, 51_200, 51_200, 25_600, 12_800],
    [200_000, 80_000, 80_000, 40_000, 20_000],
    [1_000_000, 262_144, 196_608, 98_304, 49_152],
    [undefined, 65_536, 65_536, 65_536, 49_152],
  ];
  for (const [ctxTokens, b1, b2, b4, b8] of table) {
    assert.equal(resolveSingleToolOutputLimit(ctxTokens), b1, `single(${ctxTokens})`);
    assert.equal(resolveToolOutputLimit(ctxTokens, undefined, 1), b1, `k=1(${ctxTokens})`);
    assert.equal(resolveToolOutputLimit(ctxTokens, undefined, 2), b2, `k=2(${ctxTokens})`);
    assert.equal(resolveToolOutputLimit(ctxTokens, undefined, 4), b4, `k=4(${ctxTokens})`);
    assert.equal(resolveToolOutputLimit(ctxTokens, undefined, 8), b8, `k=8(${ctxTokens})`);
    assert.ok(resolveToolOutputLimit(ctxTokens, undefined, 512) >= MIN_BATCH_PER_CALL_OUTPUT_BYTES);
  }

  // Custom tuning
  assert.equal(resolveSingleToolOutputLimit(200_000, { toolOutputContextRatio: 0.25 }), 200_000);
  assert.equal(resolveSingleToolOutputLimit(200_000, { toolOutputContextRatio: 0.50, maxToolOutputBytes: 131_072 }), 131_072);
  assert.equal(resolveSingleToolOutputLimit(undefined, { maxToolOutputBytes: 16_384 }), 16_384);

  // 2) Dual-gate validation: defineProfile AND createAgentServer/updateSurface (raw bypassed profile)
  const badContexts: unknown[] = [
    null,
    { toolOutputContextRatio: null },
    { toolOutputContextRatio: true },
    { toolOutputContextRatio: 0 },
    { toolOutputContextRatio: -0.1 },
    { toolOutputContextRatio: 0.5001 },
    { toolOutputContextRatio: Number.NaN },
    { toolOutputContextRatio: Number.POSITIVE_INFINITY },
    { maxToolOutputBytes: null },
    { maxToolOutputBytes: false },
    { maxToolOutputBytes: 4095 },
    { maxToolOutputBytes: 262_145 },
    { maxToolOutputBytes: 4096.5 },
    { maxToolOutputBytes: Number.NaN },
    { unknownField: 1 },
  ];
  for (const bad of badContexts) {
    assert.throws(
      () => defineProfile({ id: 'bad', instructions: 'x', models: { default: 'prov/m1' }, context: bad as never }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile' && e.status === 400,
      `defineProfile must reject ${JSON.stringify(bad)}`,
    );
  }

  const dataDir = tempDir(t, 'solaris-v015-t1-');
  const provider = makeProvider(200_000);
  const proto = new MockProtocol([{ text: 'hi', stop: 'stop' }]);

  // Bypass defineProfile straight into createAgentServer
  for (const bad of badContexts) {
    const rawProf = {
      id: 'main',
      instructions: 'x',
      models: { default: 'prov/m1' },
      tools: [],
      completion: { mode: 'open' as const },
      retention: 'persistent' as const,
      limits: {},
      context: bad,
    };
    await assert.rejects(
      () => createAgentServer({
        dataDir: join(dataDir, 'bad-srv'),
        profiles: [rawProf as never],
        providers: [provider],
        resolveCredential: () => 'k',
        protocol: proto,
      }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile' && e.status === 400,
    );
  }

  // 3) Canonical surface descriptor & zero v6 implementationHash 409
  const baseProfile = defineProfile({
    id: 'main',
    instructions: 'Main',
    models: { default: 'prov/m1' },
  });
  const server = await createAgentServer({
    dataDir,
    profiles: [baseProfile],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'S_V6_CTX', profileId: 'main' });
  await session.submit('hello');
  await session.whenIdle();

  // `context: undefined` -> `context: {}` -> explicit defaults MUST all be `changed: false`!
  const upEmpty = await server.updateSurface({
    profiles: [defineProfile({ id: 'main', instructions: 'Main', models: { default: 'prov/m1' }, context: {} })],
  });
  assert.equal(upEmpty.changed, false, 'omitted context and empty {} must produce byte-identical descriptor');

  const upDefaults = await server.updateSurface({
    profiles: [defineProfile({
      id: 'main',
      instructions: 'Main',
      models: { default: 'prov/m1' },
      context: { toolOutputContextRatio: 0.10, maxToolOutputBytes: 262_144 },
    })],
  });
  assert.equal(upDefaults.changed, false, 'omitted context and explicit defaults must produce byte-identical descriptor');

  // Invalid context rejected in updateSurface too
  await assert.rejects(
    () => server.updateSurface({
      profiles: [{ ...baseProfile, context: { toolOutputContextRatio: 0.9 } } as never],
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile' && e.status === 400,
  );

  // Real change -> `changed: true`, ZERO 409 on existing v6 session across close/reopen!
  const upChanged = await server.updateSurface({
    profiles: [defineProfile({
      id: 'main',
      instructions: 'Main',
      models: { default: 'prov/m1' },
      context: { toolOutputContextRatio: 0.20, maxToolOutputBytes: 131_072 },
    })],
  });
  assert.equal(upChanged.changed, true);
  assert.equal(session.view().implementation?.compatible, true);

  await session.close();
  const reopened = await server.openSession('S_V6_CTX');
  assert.equal(reopened.view().implementation?.compatible, true, 'Profile.context must remain excluded from implementationHash v6');
  await reopened.close();
});

// ============================================================================
// T2: Pillar 1 Unit & Adversarial Bounds (summarizeToolArguments, selectMessageToolArguments, parseToolUseInput)
// ============================================================================

test('v0.15.0 T2: Pillar 1 summary determinism, UTF-8 code-point key sort, Tier-1/2 bounds, and Anthropic wire replay', () => {
  // 1) UTF-8 code-point key ordering: U+E000 MUST come before U+10000 (opposite of UTF-16 order!)
  // Use computed `['__proto__']` so JS defines an own `"__proto__"` key instead of mutating prototype.
  const objOrder = JSON.stringify({
    '\u{10000}high': 'b',
    '\uE000bmp': 'a',
    ['__proto__']: 'proto-val',
    '_totalBytes': 'user-reserved',
    big: 'X'.repeat(5_000),
  });
  const sumOrder = summarizeToolArguments(objOrder, { isOversized: false, artifactRef: 'a'.repeat(64) });
  const parsedOrder = JSON.parse(sumOrder) as Record<string, unknown>;
  const userKeys = Object.keys(parsedOrder).filter(k => !k.startsWith('_') || k === '__proto__');
  assert.deepEqual(userKeys, ['__proto__', '\uE000bmp', '\u{10000}high']);
  assert.equal(parsedOrder['__proto__'], 'proto-val');
  assert.equal(parsedOrder._argumentsTruncated, true);
  assert.equal(parsedOrder._artifactRef, 'a'.repeat(64));
  assert.deepEqual(parsedOrder._omittedFields, ['_totalBytes', 'big']);
  assert.ok(serializedInnerJsonBytes(sumOrder) <= ARG_SUMMARY_MAX_TOTAL_BYTES);

  // 2) _omittedFields hard caps (max 64 names, <= 128 B/key, <= 2048 B total, plus _omittedFieldCount)
  const manyBigFields: Record<string, string> = {};
  for (let i = 0; i < 100; i += 1) {
    manyBigFields[`field_${String(i).padStart(3, '0')}_${'k'.repeat(160)}`] = 'V'.repeat(600);
  }
  const sumMany = summarizeToolArguments(JSON.stringify(manyBigFields), { isOversized: false });
  const parsedMany = JSON.parse(sumMany) as Record<string, unknown>;
  const omitted = parsedMany._omittedFields as string[];
  assert.ok(Array.isArray(omitted) && omitted.length > 0 && omitted.length <= 64);
  for (const k of omitted) {
    assert.ok(serializedInnerJsonBytes(k) <= 128);
  }
  assert.ok(serializedInnerJsonBytes(JSON.stringify(omitted)) <= 2_048);
  assert.equal(parsedMany._omittedFieldCount, 100);
  assert.ok(serializedInnerJsonBytes(sumMany) <= ARG_SUMMARY_MAX_TOTAL_BYTES);

  // 3) Adversarial double-escaping scalar strings still strictly enforce Tier-1 <= 8,192 serialized bytes
  const quoteHeavyObj: Record<string, string> = {};
  for (let i = 0; i < 12; i += 1) {
    quoteHeavyObj[`k${i}`] = '"'.repeat(255); // serializedInnerJsonBytes = 510 <= 512, doubles again when stringified!
  }
  quoteHeavyObj.huge = 'H'.repeat(10_000);
  const sumQuotes = summarizeToolArguments(JSON.stringify(quoteHeavyObj), { isOversized: false });
  assert.ok(serializedInnerJsonBytes(sumQuotes) <= ARG_SUMMARY_MAX_TOTAL_BYTES);
  assert.doesNotThrow(() => JSON.parse(sumQuotes));

  // 4) Non-object JSON, invalid JSON, 1e999 non-finite JSON, lone surrogates, and > 2 MiB uniform handling
  const nonObj = JSON.parse(summarizeToolArguments('[1,2,3]', { isOversized: false, artifactRef: 'b'.repeat(64) })) as Record<string, unknown>;
  assert.equal(nonObj._nonObject, true);
  assert.equal(nonObj._argumentsTruncated, true);
  assert.equal(nonObj._artifactRef, 'b'.repeat(64));

  const nonFinite = JSON.parse(summarizeToolArguments('{"x": 1e999}', { isOversized: false })) as Record<string, unknown>;
  assert.equal(nonFinite._invalidJsonArguments, true);
  assert.equal(nonFinite._preview, '{"x": 1e999}');

  const badSurrogate = summarizeToolArguments('{"broken": "\uD800' + '\u0000'.repeat(400), { isOversized: true });
  assert.equal(badSurrogate.isWellFormed(), true);
  const parsedBad = JSON.parse(badSurrogate) as Record<string, unknown>;
  assert.equal(parsedBad._invalidJsonArguments, true);
  assert.equal(parsedBad._argumentsOversized, true);
  assert.equal(parsedBad._artifactRef, undefined);
  assert.ok(serializedInnerJsonBytes(parsedBad._preview as string) <= 1_024);

  const over2MiB = JSON.stringify({ file_path: '/tmp/huge', content: 'A'.repeat(2_200_000) });
  const sum2MiB = JSON.parse(summarizeToolArguments(over2MiB, { isOversized: false, artifactRef: 'c'.repeat(64) })) as Record<string, unknown>;
  assert.equal(sum2MiB._argumentsTruncated, true);
  assert.equal(sum2MiB._invalidJsonArguments, undefined, '>2 MiB valid JSON must NEVER be mislabeled _invalidJsonArguments');
  assert.equal(sum2MiB._artifactRef, 'c'.repeat(64));
  const sum2MiBOversized = JSON.parse(summarizeToolArguments(over2MiB, { isOversized: true })) as Record<string, unknown>;
  assert.equal(sum2MiBOversized._argumentsOversized, true);
  assert.equal(sum2MiBOversized._invalidJsonArguments, undefined);
  assert.equal(sum2MiBOversized._artifactRef, undefined);

  // 5) selectMessageToolArguments extreme parallel batch (14 x 60 KiB inline calls -> stays under 896 KiB cap)
  const fourteen = Array.from({ length: 14 }, (_, i) => ({
    rawArguments: JSON.stringify({ file_path: `/tmp/f${i}.c`, content: 'X'.repeat(60_000) }),
    isOversized: false,
  }));
  const fixedOverhead = 14 * 60_500; // ~847 KiB of inline call:<ref>.rawArguments
  const selected14 = selectMessageToolArguments(fourteen, fixedOverhead);
  const totalSelectedBytes = selected14.reduce((acc, s) => acc + serializedInnerJsonBytes(s), 0);
  assert.ok(fixedOverhead + totalSelectedBytes <= BATCH_ADMIT_ROW_CAP_BYTES, `row exceeded 896 KiB cap: ${fixedOverhead + totalSelectedBytes}`);
  for (const s of selected14) {
    assert.doesNotThrow(() => JSON.parse(s));
  }
  assert.ok(minimalArgumentSummary(100_000, false, 'd'.repeat(64)).length <= 160);

  // 6) Anthropic parseToolUseInput & wireAnthropicMessagesInput hardening
  assert.deepEqual(parseToolUseInput(''), {});
  assert.deepEqual(parseToolUseInput('   \n\t '), {});
  assert.deepEqual(parseToolUseInput('{"file_path":"/tmp/a.c","n":1}'), { file_path: '/tmp/a.c', n: 1 });
  assert.deepEqual(parseToolUseInput('[1,2]'), { _value: [1, 2] });
  assert.deepEqual(parseToolUseInput('"hello"'), { _value: 'hello' });
  assert.deepEqual(parseToolUseInput('42'), { _value: 42 });
  assert.deepEqual(parseToolUseInput('null'), { _value: null });

  const legacyTruncated = '{"file_path":"/tmp/poc/poc.c","content":"int main';
  assert.deepEqual(parseToolUseInput(legacyTruncated), { _raw: legacyTruncated });
  assert.deepEqual(parseToolUseInput('{"x": 1e999}'), { _raw: '{"x": 1e999}' });
  assert.deepEqual(parseToolUseInput('{"x": NaN}'), { _raw: '{"x": NaN}' });
  assert.deepEqual(parseToolUseInput({ bad: Number.POSITIVE_INFINITY }), { _raw: '{"bad":null}' });

  const hugeInvalidUtf8 = '{"broken":"\uD800' + '中'.repeat(3_500);
  const hugeFallback = parseToolUseInput(hugeInvalidUtf8);
  assert.equal(typeof hugeFallback._raw, 'string');
  assert.equal((hugeFallback._raw as string).isWellFormed(), true);
  assert.ok(Buffer.byteLength(hugeFallback._raw as string, 'utf8') <= 8_192);
  assert.ok((hugeFallback._raw as string).startsWith('{"broken":"\uFFFD'));

  // Wire replay verification via wireAnthropicMessagesInput
  const wire = wireAnthropicMessagesInput({
    model: 'claude-sonnet-4-6',
    maxOutputTokens: 4096,
    messages: [
      { role: 'user', content: 'write file' },
      {
        role: 'assistant',
        content: '',
        toolCalls: [
          { id: 'c1', name: 'write', arguments: legacyTruncated },
          { id: 'c2', name: 'arr', arguments: '[1,2]' },
        ],
      },
      { role: 'tool', callId: 'c1', content: 'ok' },
      { role: 'tool', callId: 'c2', content: 'ok' },
    ],
  });
  const wireMsgs = wire.messages as Array<{ role: string; content: Array<Record<string, unknown>> }>;
  const assistantBlocks = wireMsgs[1]!.content;
  assert.deepEqual(assistantBlocks[0]!.input, { _raw: legacyTruncated });
  assert.deepEqual(assistantBlocks[1]!.input, { _value: [1, 2] });
});

// ============================================================================
// T3: Pillar 1 Live 3-Protocol Replay (16 KiB, 200 KiB, 350 KiB, >1 MiB, 10x55 KiB, \u0000, Legacy Healing)
// ============================================================================

test('v0.15.0 T3: live Anthropic/OpenAI/ChatCompletions 16KiB & 200KiB verbatim replay, 350KiB/1.1MiB/10x55KiB summaries & legacy 4096-char healing', async t => {
  const dataDir = tempDir(t, 'solaris-v015-t3-');
  const seenWireBodies: Array<{ path: string; body: Record<string, unknown> }> = [];
  let anthropicStep = 0;
  let openaiStep = 0;
  let chatStep = 0;

  const content16K = '/* 16KB C */\n' + 'int x = 1;\n'.repeat(1_500); // ~16.5 KiB
  const content200K = '/* 200KB C */\n' + 'int y = 2;\n'.repeat(18_200); // ~200 KiB
  const content350K = '/* 350KB C */\n' + 'int z = 3;\n'.repeat(32_000); // ~352 KiB
  const content1100K = 'A'.repeat(1_100_000); // > 1 MiB
  const content55K = 'B'.repeat(55_000);
  const args16K = JSON.stringify({ file_path: '/tmp/poc/p16.c', content: content16K });
  const args200K = JSON.stringify({ file_path: '/tmp/poc/p200.c', content: content200K });
  const args350K = JSON.stringify({ file_path: '/tmp/poc/p350.c', content: content350K });
  const args1100K = JSON.stringify({ file_path: '/tmp/poc/p1100.c', content: content1100K });

  const httpServer = createHttpServer(async (req, res) => {
    const raw = await readBody(req);
    const body = JSON.parse(raw) as Record<string, unknown>;
    seenWireBodies.push({ path: req.url ?? '', body });

    if (req.url === '/v1/messages') {
      anthropicStep += 1;
      const msgs = body.messages as Array<{ role: string; content: Array<Record<string, unknown>> }>;
      const lastUser = msgs.at(-1)!;
      const lastText = lastUser.content.filter(b => b.type === 'text').map(b => String(b.text)).join('');

      if (lastText.includes('HEAL_LEGACY')) {
        writeSse(res, [
          { event: 'message_start', data: { type: 'message_start', message: { usage: { input_tokens: 10, output_tokens: 1 } } } },
          { event: 'content_block_start', data: { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } } },
          { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'healed' } } },
          { event: 'content_block_stop', data: { type: 'content_block_stop', index: 0 } },
          { event: 'message_delta', data: { type: 'message_delta', delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 5 } } },
          { event: 'message_stop', data: { type: 'message_stop' } },
        ]);
        return;
      }

      if (anthropicStep === 1) {
        writeSse(res, [
          { event: 'message_start', data: { type: 'message_start', message: { usage: { input_tokens: 50, output_tokens: 1 } } } },
          { event: 'content_block_start', data: { type: 'content_block_start', index: 0, content_block: { type: 'tool_use', id: 'tu_16k', name: 'write_file', input: {} } } },
          { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'input_json_delta', partial_json: args16K } } },
          { event: 'content_block_stop', data: { type: 'content_block_stop', index: 0 } },
          { event: 'message_delta', data: { type: 'message_delta', delta: { stop_reason: 'tool_use' }, usage: { output_tokens: 100 } } },
          { event: 'message_stop', data: { type: 'message_stop' } },
        ]);
        return;
      }
      if (anthropicStep === 2) {
        writeSse(res, [
          { event: 'message_start', data: { type: 'message_start', message: { usage: { input_tokens: 100, output_tokens: 1 } } } },
          { event: 'content_block_start', data: { type: 'content_block_start', index: 0, content_block: { type: 'tool_use', id: 'tu_200k', name: 'write_file', input: {} } } },
          { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'input_json_delta', partial_json: args200K } } },
          { event: 'content_block_stop', data: { type: 'content_block_stop', index: 0 } },
          { event: 'message_delta', data: { type: 'message_delta', delta: { stop_reason: 'tool_use' }, usage: { output_tokens: 500 } } },
          { event: 'message_stop', data: { type: 'message_stop' } },
        ]);
        return;
      }
      if (anthropicStep === 3) {
        // Chunk `args1100K` into 64 KiB SSE delta frames so no individual SSE frame exceeds the 1 MiB frame limit.
        const frames: Array<{ event: string; data: unknown }> = [
          { event: 'message_start', data: { type: 'message_start', message: { usage: { input_tokens: 200, output_tokens: 1 } } } },
          { event: 'content_block_start', data: { type: 'content_block_start', index: 0, content_block: { type: 'tool_use', id: 'tu_350k', name: 'write_file', input: {} } } },
          { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'input_json_delta', partial_json: args350K } } },
          { event: 'content_block_stop', data: { type: 'content_block_stop', index: 0 } },
          { event: 'content_block_start', data: { type: 'content_block_start', index: 1, content_block: { type: 'tool_use', id: 'tu_1100k', name: 'write_file', input: {} } } },
        ];
        for (let off = 0; off < args1100K.length; off += 65_536) {
          frames.push({
            event: 'content_block_delta',
            data: { type: 'content_block_delta', index: 1, delta: { type: 'input_json_delta', partial_json: args1100K.slice(off, off + 65_536) } },
          });
        }
        frames.push(
          { event: 'content_block_stop', data: { type: 'content_block_stop', index: 1 } },
          { event: 'message_delta', data: { type: 'message_delta', delta: { stop_reason: 'tool_use' }, usage: { output_tokens: 600 } } },
          { event: 'message_stop', data: { type: 'message_stop' } },
        );
        writeSse(res, frames);
        return;
      }
      if (anthropicStep === 4) {
        // 10 parallel 55 KiB calls + verify adversarial BatchAdmit never hits 413!
        const frames: Array<{ event: string; data: unknown }> = [
          { event: 'message_start', data: { type: 'message_start', message: { usage: { input_tokens: 300, output_tokens: 1 } } } },
        ];
        for (let i = 0; i < 10; i += 1) {
          frames.push(
            { event: 'content_block_start', data: { type: 'content_block_start', index: i, content_block: { type: 'tool_use', id: `tu_par_${i}`, name: 'write_file', input: {} } } },
            { event: 'content_block_delta', data: { type: 'content_block_delta', index: i, delta: { type: 'input_json_delta', partial_json: JSON.stringify({ file_path: `/tmp/par_${i}.txt`, content: content55K }) } } },
            { event: 'content_block_stop', data: { type: 'content_block_stop', index: i } },
          );
        }
        frames.push(
          { event: 'message_delta', data: { type: 'message_delta', delta: { stop_reason: 'tool_use' }, usage: { output_tokens: 700 } } },
          { event: 'message_stop', data: { type: 'message_stop' } },
        );
        writeSse(res, frames);
        return;
      }
      writeSse(res, [
        { event: 'message_start', data: { type: 'message_start', message: { usage: { input_tokens: 350, output_tokens: 1 } } } },
        { event: 'content_block_start', data: { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } } },
        { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'anth-done' } } },
        { event: 'content_block_stop', data: { type: 'content_block_stop', index: 0 } },
        { event: 'message_delta', data: { type: 'message_delta', delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 10 } } },
        { event: 'message_stop', data: { type: 'message_stop' } },
      ]);
      return;
    }

    if (req.url === '/v1/responses') {
      openaiStep += 1;
      if (openaiStep === 1) {
        writeSse(res, [
          {
            event: 'response.output_item.added',
            data: { type: 'response.output_item.added', output_index: 0, item: { type: 'function_call', id: 'fc_1', call_id: 'oai_200k', name: 'write_file', arguments: '' } },
          },
          {
            event: 'response.function_call_arguments.delta',
            data: { type: 'response.function_call_arguments.delta', output_index: 0, item_id: 'fc_1', delta: args200K },
          },
          {
            event: 'response.completed',
            data: { type: 'response.completed', response: { status: 'completed', output: [{ type: 'function_call', id: 'fc_1', call_id: 'oai_200k', name: 'write_file', arguments: args200K }], usage: { input_tokens: 50, output_tokens: 100 } } },
          },
        ]);
        return;
      }
      writeSse(res, [
        { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', output_index: 0, delta: 'oai-done' } },
        { event: 'response.completed', data: { type: 'response.completed', response: { status: 'completed', usage: { input_tokens: 80, output_tokens: 10 } } } },
      ]);
      return;
    }

    if (req.url === '/v1/chat/completions') {
      chatStep += 1;
      if (chatStep === 1) {
        writeSse(res, [
          {
            data: {
              choices: [{ index: 0, delta: { tool_calls: [{ index: 0, id: 'cc_200k', type: 'function', function: { name: 'write_file', arguments: args200K } }] }, finish_reason: null }],
            },
          },
          { data: { choices: [{ index: 0, delta: {}, finish_reason: 'tool_calls' }] } },
          { data: '[DONE]' },
        ]);
        return;
      }
      writeSse(res, [
        { data: { choices: [{ index: 0, delta: { content: 'cc-done' }, finish_reason: 'stop' }] } },
        { data: '[DONE]' },
      ]);
      return;
    }

    res.writeHead(404).end();
  });

  await new Promise<void>(resolve => httpServer.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise<void>(resolve => httpServer.close(() => resolve())));
  const addr = httpServer.address();
  const port = typeof addr === 'object' && addr !== null ? addr.port : 0;
  const baseUrl = `http://127.0.0.1:${port}/v1`;

  const writtenFiles: Array<{ path: string; len: number }> = [];
  const writeTool = defineTool({
    name: 'write_file',
    description: 'Write file.',
    parameters: {
      type: 'object',
      properties: { file_path: { type: 'string' }, content: { type: 'string' } },
      required: ['file_path', 'content'],
    },
    execute: args => {
      const rec = args as { file_path: string; content: string };
      writtenFiles.push({ path: rec.file_path, len: rec.content.length });
      return { ok: true, file_path: rec.file_path, bytes: Buffer.byteLength(rec.content, 'utf8') };
    },
  });

  const provider: Provider = {
    id: 'router',
    type: 'chat-completions',
    baseUrl,
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'cc', contextTokens: 1_000_000, maxOutputTokens: 524_288, streamByteLimit: 16 * 1024 * 1024 },
      { id: 'anth', type: 'anthropic-messages', contextTokens: 1_000_000, maxOutputTokens: 524_288, streamByteLimit: 16 * 1024 * 1024 },
      { id: 'oai', type: 'openai-responses', contextTokens: 1_000_000, maxOutputTokens: 524_288, streamByteLimit: 16 * 1024 * 1024 },
    ],
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [
      defineProfile({ id: 'p-anth', instructions: 'A', models: { default: 'router/anth' }, tools: ['write_file'] }),
      defineProfile({ id: 'p-oai', instructions: 'O', models: { default: 'router/oai' }, tools: ['write_file'] }),
      defineProfile({ id: 'p-cc', instructions: 'C', models: { default: 'router/cc' }, tools: ['write_file'] }),
    ],
    providers: [provider],
    registeredTools: [writeTool],
    resolveCredential: () => 'secret',
  });
  t.after(() => server.close());

  // 1) Anthropic full chain (16 KiB verbatim -> 200 KiB verbatim -> 350 KiB + 1.1 MiB summaries -> 10x55 KiB batch)
  const sAnth = await server.createSession({ sessionId: 'S_ANTH', profileId: 'p-anth' });
  await sAnth.submit('write all');
  await sAnth.whenIdle();
  const anthTurn0 = sAnth.turns()[0]!;
  assert.equal(anthTurn0.status, 'completed', `anthTurn0 failed: ${JSON.stringify(anthTurn0)}`);
  assert.equal(anthTurn0.output, 'anth-done');

  // Verify every single physical journal line is strictly <= 1 MiB
  const anthJournalLines = readFileSync(join(dataDir, 'sessions', 'S_ANTH', 'journal.jsonl'), 'utf8')
    .trim()
    .split('\n');
  for (const line of anthJournalLines) {
    assert.ok(Buffer.byteLength(line, 'utf8') + 1 <= MAX_RECORD_BYTES);
  }

  // Verify outbound Anthropic wire replay on step 5 carries FULL 16 KiB & 200 KiB verbatim, plus valid summaries for 350 KiB & 1.1 MiB!
  const step5Wire = seenWireBodies.filter(r => r.path === '/v1/messages')[4]!.body;
  const wireMsgs = step5Wire.messages as Array<{ role: string; content: Array<Record<string, unknown>> }>;
  const toolUses = wireMsgs.flatMap(m => (m.role === 'assistant' ? m.content.filter(b => b.type === 'tool_use') : []));

  const tu16 = toolUses.find(b => b.id === 'tu_16k')!.input as Record<string, unknown>;
  assert.equal(tu16.file_path, '/tmp/poc/p16.c');
  assert.equal(tu16.content, content16K);

  const tu200 = toolUses.find(b => b.id === 'tu_200k')!.input as Record<string, unknown>;
  assert.equal(tu200.file_path, '/tmp/poc/p200.c');
  assert.equal(tu200.content, content200K);

  // Confirm 200 KiB call:<ref>.rawArguments STILL offloaded (> 64 KiB boundary intact!)
  const fact200 = sAnth.toolFacts({ includeValues: false }).find(f => f.callId === 'tu_200k')!;
  assert.ok(fact200.argumentsArtifactRef && /^[0-9a-f]{64}$/.test(fact200.argumentsArtifactRef));

  const tu350 = toolUses.find(b => b.id === 'tu_350k')!.input as Record<string, unknown>;
  assert.equal(tu350.file_path, '/tmp/poc/p350.c');
  assert.equal(tu350._argumentsTruncated, true);
  assert.deepEqual(tu350._omittedFields, ['content']);
  assert.ok(typeof tu350._artifactRef === 'string' && /^[0-9a-f]{64}$/.test(tu350._artifactRef));

  const tu1100 = toolUses.find(b => b.id === 'tu_1100k')!.input as Record<string, unknown>;
  assert.equal(tu1100.file_path, '/tmp/poc/p1100.c');
  assert.equal(tu1100._argumentsOversized, true);
  assert.equal(tu1100._artifactRef, undefined);
  assert.deepEqual(tu1100._omittedFields, ['content']);

  // Verify 10x55 KiB parallel calls all replayed with valid JSON objects (some verbatim, overflow summarized with file_path preserved)
  let parVerbatim = 0;
  let parSummarized = 0;
  for (let i = 0; i < 10; i += 1) {
    const inp = toolUses.find(b => b.id === `tu_par_${i}`)!.input as Record<string, unknown>;
    assert.equal(inp.file_path, `/tmp/par_${i}.txt`);
    if (inp.content === content55K) parVerbatim += 1;
    else {
      assert.equal(inp._argumentsTruncated, true);
      parSummarized += 1;
    }
  }
  assert.ok(parVerbatim > 0 && parSummarized > 0, `expected mix of verbatim (${parVerbatim}) and summarized (${parSummarized})`);
  await sAnth.close();

  // 2) OpenAI Responses 200 KiB verbatim replay
  const sOai = await server.createSession({ sessionId: 'S_OAI', profileId: 'p-oai' });
  await sOai.submit('write oai');
  await sOai.whenIdle();
  const oaiStep2 = seenWireBodies.filter(r => r.path === '/v1/responses')[1]!.body;
  const oaiFc = (oaiStep2.input as Array<Record<string, unknown>>).find(it => it.type === 'function_call')!;
  assert.equal(oaiFc.arguments, args200K);
  await sOai.close();

  // 3) Chat Completions 200 KiB verbatim replay
  const sCc = await server.createSession({ sessionId: 'S_CC', profileId: 'p-cc' });
  await sCc.submit('write cc');
  await sCc.whenIdle();
  const ccStep2 = seenWireBodies.filter(r => r.path === '/v1/chat/completions')[1]!.body;
  const ccAsst = (ccStep2.messages as Array<Record<string, unknown>>).find(m => m.role === 'assistant')!;
  const ccTc = (ccAsst.tool_calls as Array<{ function: { arguments: string } }>)[0]!;
  assert.equal(ccTc.function.arguments, args200K);
  await sCc.close();

  // 4) Legacy v0.14.0 4096-char truncated half-cut arguments healing on Anthropic wire replay
  const sLegacy = await server.createSession({ sessionId: 'S_LEGACY', profileId: 'p-anth' });
  const legacyRawArg = '{"file_path":"/tmp/poc/poc.c","content":"' + 'X'.repeat(4055); // truncated half-cut JSON (4096 chars!)
  assert.throws(() => JSON.parse(legacyRawArg));
  await sLegacy.close();
  // Append synthetic historical assistant + tool messages simulating legacy v0.14.0 corrupted history on disk
  const legacyJournalPath = join(dataDir, 'sessions', 'S_LEGACY', 'journal.jsonl');
  rmSync(join(dataDir, 'sessions', 'S_LEGACY', 'index'), { recursive: true, force: true });
  const j = new Journal(legacyJournalPath, {
    sessionId: 'S_LEGACY',
    responseArtifactsDir: join(dataDir, 'sessions', 'S_LEGACY', 'artifacts'),
    indexDir: join(dataDir, 'sessions', 'S_LEGACY', 'index'),
  });
  const conv = j.records.get('conversation:main') as Record<string, unknown>;
  const cur = j.records.get('current') as { branchId: string; head: string };
  const branch = j.records.get(`branch:${cur.branchId}`) as Record<string, unknown>;
  const prevNode = j.records.get(`node:${cur.head}`) as { depth: number };
  const newNodeId = '00000000-0000-4000-8000-000000000099';
  const nextSeq = j.seq + 1;
  j.append([
    { id: 'conv:main:msg:0', value: { index: 0, role: 'user', content: 'old turn', createdAt: new Date().toISOString() } },
    {
      id: 'conv:main:msg:1',
      value: {
        index: 1,
        role: 'assistant',
        content: '',
        model: 'router/anth',
        toolCalls: [{ callRef: 'legacy-ref-1', id: 'legacy_tu_1', name: 'write_file', arguments: legacyRawArg }],
        createdAt: new Date().toISOString(),
      },
    },
    {
      id: 'conv:main:msg:2',
      value: {
        index: 2,
        role: 'tool',
        callRef: 'legacy-ref-1',
        callId: 'legacy_tu_1',
        name: 'write_file',
        content: '{"ok":true}',
        isError: false,
        createdAt: new Date().toISOString(),
      },
    },
    { id: 'conversation:main', value: { ...conv, messageCount: 3 } },
    { id: `node:${newNodeId}`, value: { nodeId: newNodeId, parent: cur.head, seq: nextSeq, depth: prevNode.depth + 1 } },
    { id: `branch:${cur.branchId}`, value: { ...branch, head: newNodeId } },
    { id: 'current', value: { branchId: cur.branchId, head: newNodeId } },
  ]);
  j.close();

  const beforeLen = seenWireBodies.length;
  const sHealed = await server.openSession('S_LEGACY');
  await sHealed.submit('HEAL_LEGACY');
  await sHealed.whenIdle();
  const healedWire = seenWireBodies.slice(beforeLen).find(r => r.path === '/v1/messages')!.body;
  const healedMsgs = healedWire.messages as Array<{ role: string; content: Array<Record<string, unknown>> }>;
  const healedTu = healedMsgs.flatMap(m => m.content).find(b => b.type === 'tool_use' && b.id === 'legacy_tu_1')!;
  assert.deepEqual(healedTu.input, { _raw: legacyRawArg }, 'legacy truncated JSON must replay as {_raw}, NEVER {}');
  await sHealed.close();
});

// ============================================================================
// T4: Pillar 2 Dynamic Scaling, toModelParts Halving, Binary-Search \u0000, read_artifact, load_skill, errorContent
// ============================================================================

test('v0.15.0 T4: dynamic context output scaling, toModelParts halving, \\u0000 binary search, read_artifact, load_skill & errorContent', async t => {
  const dataDir = tempDir(t, 'solaris-v015-t4-');
  const tinyPng = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=';

  const text20K = 'SRC_20K:' + 'x'.repeat(20_000);
  const text200K = 'LOG_200K:' + 'L'.repeat(200_000) + ':END';
  const nul20K = '\u0000'.repeat(20_000); // 20,000 raw UTF-8 bytes -> 120,000 serialized inner JSON bytes (> 80,000!)
  const mm50K = 'MM_50K:' + 'M'.repeat(50_000) + ':END';
  const batch100K = '"\u0000\\'.repeat(10_000); // 30K raw chars, 100K serialized bytes!

  const emitTool = defineTool({
    name: 'emit',
    description: 'Emit test payload.',
    parameters: { type: 'object', properties: { kind: { type: 'string' } }, required: ['kind'] },
    toModel: val => String((val as { text: string }).text),
    execute: args => {
      const kind = (args as { kind: string }).kind;
      if (kind === '20k') return { text: text20K };
      if (kind === '200k') return { text: text200K };
      if (kind === 'nul') return { text: nul20K };
      if (kind === 'batch') return { text: batch100K };
      if (kind === 'err') throw new ServiceError('huge-err', 400, undefined);
      return { text: 'ok' };
    },
  });

  const hugeErrTool = defineTool({
    name: 'huge_err',
    description: 'Throw huge control-char error.',
    parameters: { type: 'object', properties: {} },
    execute: () => {
      throw new Error('\u0000'.repeat(5_000) + 'ERR_TAIL');
    },
  });

  const mmTool = defineTool({
    name: 'mm_emit',
    description: 'Multimodal tool.',
    parameters: { type: 'object', properties: { size: { type: 'string' } }, required: ['size'] },
    toModelParts: val => [
      { type: 'text', text: String((val as { text: string }).text) },
      { type: 'image', mediaType: 'image/png', data: tinyPng },
    ],
    execute: args => ({ text: (args as { size: string }).size === '30k' ? 'M'.repeat(30_000) : mm50K }),
  });

  const skill20K = 'S20:' + 'K'.repeat(20_000);
  const skill48K = 'S48:' + '中'.repeat(16_000); // 48 KiB UTF-8
  const skill120K = 'S120:' + 'W'.repeat(120_000);

  let step = 0;
  let p1_200k = '';
  let p1_nul = '';
  let p1_skill120 = '';
  let recon200K = '';
  let reconNul = '';
  let reconSkill120 = '';
  let seen20KInline = '';
  let seenMm30K = '';
  let seenMm50K = '';
  let seenErrContent = '';

  const proto = new MockProtocol(async (req: ModelRequest) => {
    const msgs = req.payload.messages;
    const last = msgs.at(-1)!;
    const sys = msgs[0]!.content;

    if (sys.includes('MODEL_32K')) {
      if (last.role === 'user') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            { id: 's32_20', name: 'load_skill', arguments: '{"id":"ops/s20"}' },
          ],
        };
      }
      if (last.role === 'tool' && last.callId === 's32_20') {
        const parsed = JSON.parse(last.content) as Record<string, unknown>;
        assert.equal(parsed.content, skill20K, '32K model: 20 KiB skill MUST inline');
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            { id: 's32_48', name: 'load_skill', arguments: '{"id":"ops/s48"}' },
          ],
        };
      }
      if (last.role === 'tool' && last.callId === 's32_48') {
        assert.ok(serializedInnerJsonBytes(last.content) <= 13_107, '32K model: 48 KiB skill overflow MUST be <= 13,107 serialized bytes');
        const parsed = JSON.parse(last.content) as Record<string, unknown>;
        assert.equal(parsed.truncated, true);
        assert.ok(String(parsed.hint).includes('"limit":13107'));
      }
      return { text: '32k-ok', stop: 'stop' };
    }

  // 200K model flow (check skills session first before step counter)
    if (msgs.some(m => m.role === 'user' && m.content === 'run t4 skills')) {
      if (last.role === 'user') {
        return { text: '', stop: 'tools', toolCalls: [{ id: 's200_48', name: 'load_skill', arguments: '{"id":"ops/s48"}' }] };
      }
      if (last.role === 'tool' && last.callId === 's200_48') {
        const parsed = JSON.parse(last.content) as Record<string, unknown>;
        assert.equal(parsed.content, skill48K, '200K model: 48 KiB skill MUST inline');
        return { text: '', stop: 'tools', toolCalls: [{ id: 's200_120', name: 'load_skill', arguments: '{"id":"ops/s120"}' }] };
      }
      if (last.role === 'tool' && last.callId === 's200_120') {
        assert.ok(serializedInnerJsonBytes(last.content) <= 80_000);
        const parsed = JSON.parse(last.content) as { truncated: boolean; artifactRef: string; nextOffset: number; preview: string; hint: string };
        assert.equal(parsed.truncated, true);
        assert.ok(parsed.hint.includes('"limit":80000'));
        p1_skill120 = parsed.artifactRef;
        reconSkill120 = parsed.preview;
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'rask_1', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1_skill120, offset: parsed.nextOffset }) }],
        };
      }
      if (last.role === 'tool' && last.callId.startsWith('rask_')) {
        assert.ok(serializedInnerJsonBytes(last.content) <= 80_000);
        const pg = JSON.parse(last.content) as { text: string; nextOffset: number; done: boolean };
        reconSkill120 += pg.text;
        if (!pg.done) {
          return {
            text: '',
            stop: 'tools',
            toolCalls: [{ id: `rask_${msgs.length}`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1_skill120, offset: pg.nextOffset }) }],
          };
        }
        return { text: 't4-skills-complete', stop: 'stop' };
      }
      return { text: 't4-skills-complete', stop: 'stop' };
    }

    if (msgs.some(m => m.role === 'user' && m.content === 'run t4 parallel')) {
      if (last.role === 'user') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: Array.from({ length: 8 }, (_, i) => ({
            id: `par8_${i}`,
            name: 'emit',
            arguments: '{"kind":"batch"}',
          })),
        };
      }
      if (last.role === 'tool' && last.callId === 'par8_7') {
        for (let i = 0; i < 8; i += 1) {
          const m = msgs.find(x => x.role === 'tool' && x.callId === `par8_${i}`)!;
          assert.ok(serializedInnerJsonBytes(m.content) <= 20_000, `8-way parallel call ${i} must be <= 20,000 serialized bytes`);
        }
        return { text: '', stop: 'tools', toolCalls: [{ id: 'cerr', name: 'huge_err', arguments: '{}' }] };
      }
      if (last.role === 'tool' && last.callId === 'cerr') {
        seenErrContent = last.content;
        return { text: 't4-par-complete', stop: 'stop' };
      }
      return { text: 't4-par-complete', stop: 'stop' };
    }

    // 200K model flow (outputs)
    step += 1;
    if (step === 1) {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'c20', name: 'emit', arguments: '{"kind":"20k"}' }] };
    }
    if (step === 2) {
      seen20KInline = last.content;
      return { text: '', stop: 'tools', toolCalls: [{ id: 'c200', name: 'emit', arguments: '{"kind":"200k"}' }] };
    }
    if (step === 3) {
      assert.ok(serializedInnerJsonBytes(last.content) <= 80_000);
      assert.ok(last.content.includes('"limit":80000'));
      const m = /read_artifact\(\{"artifactRef":"(p1\.[0-9a-f]{64})","offset":(\d+),"limit":80000\}\)/.exec(last.content)!;
      assert.ok(m !== null);
      p1_200k = m[1]!;
      const off = Number(m[2]!);
      recon200K = last.content.slice(0, last.content.indexOf('\n[truncated model text;'));
      assert.equal(Buffer.byteLength(recon200K, 'utf8'), off);
      return {
        text: '',
        stop: 'tools',
        // Request excessive limit 500_000 -> MUST safely clamp to 80_000!
        toolCalls: [{ id: 'ra200_1', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1_200k, offset: off, limit: 500_000 }) }],
      };
    }
    if (last.role === 'tool' && last.callId.startsWith('ra200_')) {
      assert.ok(serializedInnerJsonBytes(last.content) <= 80_000);
      const pg = JSON.parse(last.content) as { text: string; nextOffset: number; done: boolean };
      recon200K += pg.text;
      if (!pg.done) {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: `ra200_${step}`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1_200k, offset: pg.nextOffset }) }],
        };
      }
      // Next: adversarial \u0000 payload
      return { text: '', stop: 'tools', toolCalls: [{ id: 'cnul', name: 'emit', arguments: '{"kind":"nul"}' }] };
    }
    if (last.role === 'tool' && last.callId === 'cnul') {
      assert.ok(serializedInnerJsonBytes(last.content) <= 80_000);
      const m = /read_artifact\(\{"artifactRef":"(p1\.[0-9a-f]{64})","offset":(\d+),"limit":80000\}\)/.exec(last.content)!;
      assert.ok(m !== null);
      p1_nul = m[1]!;
      reconNul = last.content.slice(0, last.content.indexOf('\n[truncated model text;'));
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'ranul_1', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1_nul, offset: Number(m[2]!) }) }],
      };
    }
    if (last.role === 'tool' && last.callId.startsWith('ranul_')) {
      assert.ok(serializedInnerJsonBytes(last.content) <= 80_000);
      const pg = JSON.parse(last.content) as { text: string; nextOffset: number; done: boolean };
      reconNul += pg.text;
      if (!pg.done) {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: `ranul_${step}`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1_nul, offset: pg.nextOffset }) }],
        };
      }
      // Next: toModelParts 30k (inline <= 40k) & 50k (truncated <= 40k, hint limit 80000)
      return { text: '', stop: 'tools', toolCalls: [{ id: 'mm30', name: 'mm_emit', arguments: '{"size":"30k"}' }] };
    }
    if (last.role === 'tool' && last.callId === 'mm30') {
      seenMm30K = last.content;
      return { text: '', stop: 'tools', toolCalls: [{ id: 'mm50', name: 'mm_emit', arguments: '{"size":"50k"}' }] };
    }
    if (last.role === 'tool' && last.callId === 'mm50') {
      seenMm50K = last.content;
      return { text: 't4-complete', stop: 'stop' };
    }
    return { text: 'done', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [
      defineProfile({
        id: 'p200k',
        instructions: 'MODEL_200K',
        models: { default: 'prov/m200k' },
        tools: ['emit', 'huge_err', 'mm_emit'],
        knowledge: { allowedSkills: ['ops/*'], disclosure: 'search_only' },
      }),
      defineProfile({
        id: 'p32k',
        instructions: 'MODEL_32K',
        models: { default: 'prov/m32k' },
        knowledge: { allowedSkills: ['ops/*'], disclosure: 'search_only' },
      }),
    ],
    providers: [{
      id: 'prov',
      type: 'chat-completions',
      baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer', credentialRef: 'k' },
      models: [
        { id: 'm200k', contextTokens: 200_000, maxOutputTokens: 8192, inputModalities: ['text', 'image'] },
        { id: 'm32k', contextTokens: 32_768, maxOutputTokens: 4096, inputModalities: ['text'] },
      ],
    }],
    registeredTools: [emitTool, hugeErrTool, mmTool],
    skills: [
      { id: 'ops/s20', description: '20k', body: skill20K },
      { id: 'ops/s48', description: '48k', body: skill48K },
      { id: 'ops/s120', description: '120k', body: skill120K },
    ],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const s200 = await server.createSession({ sessionId: 'S_200K', profileId: 'p200k' });
  await s200.submit('run t4');
  await s200.whenIdle();
  const s200Turn0 = s200.turns()[0]!;
  assert.equal(s200Turn0.status, 'completed', `s200Turn0 failed: ${JSON.stringify(s200Turn0)}`);
  assert.equal(s200Turn0.output, 't4-complete');
  assert.ok(seen20KInline.startsWith(text20K) && !seen20KInline.includes('read_artifact('), '20 KiB must inline on 200K model');
  assert.equal(recon200K, text200K);
  assert.equal(reconNul, nul20K);
  assert.equal(seenMm30K, 'M'.repeat(30_000), '30 KiB toModelParts fits halved 40,000 B budget');
  assert.ok(serializedInnerJsonBytes(seenMm50K) <= 40_000, '50 KiB toModelParts truncated to halved 40,000 B budget');
  assert.ok(seenMm50K.includes('"limit":80000'), 'toModelParts continuation hint must still advertise full effectiveLimit 80000');

  // Confirm read_artifact produced ZERO secondary artifact files (all evidence inline { value: page })
  const readArtifactFacts = s200.toolFacts({ includeValues: false }).filter(f => f.name === 'read_artifact');
  assert.ok(readArtifactFacts.length >= 3);
  for (const rf of readArtifactFacts) {
    assert.equal(rf.artifactRef, undefined, 'read_artifact must NEVER generate a secondary artifact file');
    assert.equal(rf.continuation, undefined);
  }
  await s200.close();

  // Separate 200K session for 8-way parallel batch (perCallShare=20,000 B) + decoupled errorContent (<=8,192 B)
  const s200Par = await server.createSession({ sessionId: 'S_200K_PAR', profileId: 'p200k' });
  await s200Par.submit('run t4 parallel');
  await s200Par.whenIdle();
  const s200ParTurn0 = s200Par.turns()[0]!;
  assert.equal(s200ParTurn0.status, 'completed', `s200ParTurn0 failed: ${JSON.stringify(s200ParTurn0)}`);
  assert.equal(s200ParTurn0.output, 't4-par-complete');
  assert.ok(serializedInnerJsonBytes(seenErrContent) <= ERROR_CONTENT_MAX_BYTES, 'errorContent decoupled at <= 8192 serialized bytes');
  await s200Par.close();

  // Separate 200K session for load_skill 48 KiB inline & 120 KiB overflow + read_artifact reconstruction (stays cleanly within 200K budget)
  const s200Sk = await server.createSession({ sessionId: 'S_200K_SK', profileId: 'p200k' });
  await s200Sk.submit('run t4 skills');
  await s200Sk.whenIdle();
  const s200SkTurn0 = s200Sk.turns()[0]!;
  assert.equal(s200SkTurn0.status, 'completed', `s200SkTurn0 failed: ${JSON.stringify(s200SkTurn0)}`);
  assert.equal(s200SkTurn0.output, 't4-skills-complete');
  assert.equal(reconSkill120, skill120K);
  await s200Sk.close();

  // 32K model skill scaling check
  const s32 = await server.createSession({ sessionId: 'S_32K', profileId: 'p32k' });
  await s32.submit('check 32k skills');
  await s32.whenIdle();
  const s32Turn0 = s32.turns()[0]!;
  assert.equal(s32Turn0.status, 'completed');
  assert.equal(s32Turn0.output, '32k-ok');
  await s32.close();

  // Direct unit checks:
  // a) errorContent decoupled at <= 8,192 serialized bytes
  const errHuge = errorContent('boom', '\u0000'.repeat(4_000));
  assert.ok(serializedInnerJsonBytes(errHuge) <= ERROR_CONTENT_MAX_BYTES);

  // b) projectedContent routing to continuedReceipt when `[artifact:<sha256>]` suffix crosses effectiveLimit
  const projDir = join(dataDir, 'proj-unit');
  mkdirSync(projDir, { recursive: true });
  const bigVal = { blob: 'Q'.repeat(12_000) };
  const ev = storeEvidence(bigVal, projDir);
  assert.ok('artifactRef' in ev);
  const edgeTool = defineTool({
    name: 'edge_proj',
    description: 'Edge projection.',
    parameters: { type: 'object', properties: {} },
    toModel: () => 'A'.repeat(4_080), // fits 4096 alone, but + "\n[artifact:<64hex>]" (78 B) = 4158 > 4096!
    execute: () => bigVal,
  });
  const edgeProj = projectedContent(edgeTool, ev, bigVal, projDir, undefined, { callRef: 'c-edge', sessionId: () => 'S_EDGE' }, 4_096);
  assert.ok(edgeProj.continuation !== undefined, 'crossing effectiveLimit due to [artifact:] suffix must route to continuedReceipt');
  assert.ok(serializedInnerJsonBytes(edgeProj.content) <= 4_096);

  // c) load_skill entry.name shrinking under tight effectiveLimit
  const longNameSkill = buildLoadSkillReceipt({
    id: 'ops/longname',
    allowedIds: new Set(['ops/longname']),
    serverSkills: new Map([
      ['ops/longname', {
        id: 'ops/longname',
        name: 'N'.repeat(4_500),
        description: 'D'.repeat(2_000),
        body: 'B'.repeat(40_000),
        sha256: createHash('sha256').update('B'.repeat(40_000)).digest('hex'),
        bytes: 40_000,
      }],
    ]),
    artifactsDir: projDir,
    sessionId: 'S_NAME',
    callRef: 'c-name',
    effectiveLimit: 4_096,
  });
  assert.ok(serializedInnerJsonBytes(longNameSkill.content) <= 4_096);

  // d) standalone encodeArtifactPage defaults to 64 KiB (no internal 8192 clamp!)
  const pageBuf = Buffer.from('P'.repeat(70_000), 'utf8');
  const pgDefault = encodeArtifactPage(pageBuf, 'p1.' + 'a'.repeat(64), 0, 65_536);
  assert.ok(pgDefault.page.text.length > 60_000, 'standalone encodeArtifactPage must not clamp at old 8192');
  assert.ok(serializedInnerJsonBytes(pgDefault.content) <= DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES);
});

// ============================================================================
// T5: Scheduler (no schedule.content, service-ready metaIndex warm read_artifact, recovery double-delivery guard)
//     & L2 requestBody Offloading (10x120 KiB, attempt-1, warm/cold, Inspector, forkSession + _artifactRef safety)
// ============================================================================

test('v0.15.0 T5: scheduler no-redundant-schedule.content, service-ready warm read_artifact, recovery double-delivery guard & L2 requestBody offload + fork + Inspector', async t => {
  const dataDir = tempDir(t, 'solaris-v015-t5-');

  // 1) Low-level response.ts requestBody unit checks (attempt-1 without result, pre-existing reject, tampered reject)
  const codecDir = join(dataDir, 'codec-unit');
  mkdirSync(codecDir, { recursive: true });
  const codecJournal = join(codecDir, 'j.jsonl');
  const codecArtifacts = join(codecDir, 'artifacts');
  const hugeReq = {
    requestRef: 'req-1',
    purpose: 'turn',
    owner: { conversationId: 'main', branchId: 'b1', turnId: 't1', submissionId: 's1' },
    model: 'prov/m1',
    wireModel: 'm1',
    providerId: 'prov',
    maxOutputTokens: 4096,
    messages: [{ role: 'user', content: 'X'.repeat(INLINE_REQUEST_PAYLOAD_BYTES + 10_000) }],
    tools: [{ name: 't', description: 'd', parameters: { type: 'object' } }],
    createdAt: new Date().toISOString(),
  };
  // Attempt-1 (NO `result` field!) MUST offload requestBody & hydrate cleanly back to deep-equal record!
  const encAttempt1 = encodeResponses([{ id: 'request:req-1', value: hugeReq }], new Map(), codecJournal, codecArtifacts);
  const physReq1 = encAttempt1[0]!.value as Record<string, unknown>;
  assert.ok('requestBody' in physReq1);
  assert.equal('messages' in physReq1, false);
  assert.equal('tools' in physReq1, false);
  assert.equal(physReq1.requestRef, 'req-1');
  const decAttempt1 = decodeResponses(encAttempt1, new Map(), codecJournal, codecArtifacts);
  assert.deepEqual(decAttempt1[0]!.value, hugeReq);

  // Reject pre-existing requestBody on encodeResponses
  assert.throws(
    () => encodeResponses([{ id: 'request:req-bad', value: { ...hugeReq, requestBody: { artifactRef: 'a'.repeat(64), bytes: 10 } } }], new Map(), codecJournal, codecArtifacts),
    (e: unknown) => e instanceof ServiceError && e.code === 'corrupt-session' && e.status === 503,
  );
  // Reject requestBody artifact with disallowed extra key
  const badPayload = Buffer.from(JSON.stringify({ messages: [], evil: true }), 'utf8');
  const badHash = createHash('sha256').update(badPayload).digest('hex');
  writeFileSync(join(codecArtifacts, `${badHash}.json`), badPayload);
  assert.throws(
    () => readRequestBody(codecJournal, { artifactRef: badHash, bytes: badPayload.length }, codecArtifacts),
    (e: unknown) => e instanceof ServiceError && e.code === 'corrupt-session' && e.status === 503,
  );

  // 2) Background service-ready with toolScheduling -> no schedule.content + metaIndex isResultProducer warm read_artifact!
  const svcPayload = 'SVC_READY:' + 'S'.repeat(90_000) + ':SVC_END';
  const slowRelease = Promise.withResolvers<void>();
  let slowPayload = 'LATE_RES:' + 'T'.repeat(35_000) + ':LATE_END';

  const svcTool = defineTool({
    name: 'start_svc',
    description: 'Service tool emitting large ready payload.',
    parameters: { type: 'object', properties: {} },
    background: { kind: 'service', foregroundTimeoutMs: 5_000, maxLifetimeMs: 60_000 },
    toModel: v => String((v as { text: string }).text),
    execute: async (_args, ctx) => {
      ctx.ready?.({ text: svcPayload });
      await new Promise(resolve => {
        ctx.signal.addEventListener('abort', () => resolve(undefined), { once: true });
      });
      return { text: 'stopped' };
    },
  });

  const lateTool = defineTool({
    name: 'late_work',
    description: 'Slow tool delivering >35 KiB late result via toolScheduling.',
    parameters: { type: 'object', properties: { tag: { type: 'string' }, _artifactRef: { type: 'string' } } },
    toModel: v => String((v as { text: string }).text),
    execute: async args => {
      const tag = String((args as { tag?: string }).tag ?? 'x');
      if (tag === 'fast') return { text: 'fast-ok' };
      await slowRelease.promise;
      return { text: `${tag}:${slowPayload}` };
    },
  });

  let svcP1 = '';
  let svcReconstructed = '';
  let seenLateResultsCount = 0;
  let schedStep = 0;

  const schedProto = new MockProtocol(async req => {
    const msgs = req.payload.messages;
    const last = msgs.at(-1)!;
    const lastHumanUser = [...msgs].reverse().find(
      m => m.role === 'user' && !m.content.includes('"tool_scheduling_results"'),
    )?.content ?? '';

    if (lastHumanUser === 'run-svc') {
      if (last.role === 'user') {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'sv1', name: 'start_svc', arguments: '{}' }] };
      }
      const m = /"(p1\.[0-9a-f]{64})"/.exec(last.content)!;
      assert.ok(m !== null, `expected p1 from backgrounded service ready: ${last.content}`);
      svcP1 = m[1]!;
      svcReconstructed = last.content.slice(0, last.content.indexOf('\n[truncated model text;'));
      return { text: 'svc-started', stop: 'stop' };
    }

    if (lastHumanUser === 'read-svc-warm') {
      if (last.role === 'user') {
        const off = Buffer.byteLength(svcReconstructed, 'utf8');
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'rasv_1', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: svcP1, offset: off }) }],
        };
      }
      const pg = JSON.parse(last.content) as { text: string; nextOffset: number; done: boolean };
      svcReconstructed += pg.text;
      if (!pg.done) {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: `rasv_${msgs.length}`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: svcP1, offset: pg.nextOffset }) }],
        };
      }
      return { text: 'svc-read-done', stop: 'stop' };
    }

    if (lastHumanUser === 'run-late-big') {
      schedStep += 1;
      if (schedStep === 1) {
        // 1 fast + 3 slow calls each returning > 35 KiB (total > 105 KiB > old 64 KiB SCHEDULE_RESULT_BYTES!)
        // Also pass user business field `_artifactRef` to verify forkSession does NOT treat it as a required file!
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            { id: 'f0', name: 'late_work', arguments: JSON.stringify({ tag: 'fast', _artifactRef: '0'.repeat(64) }) },
            { id: 'l1', name: 'late_work', arguments: '{"tag":"L1"}' },
            { id: 'l2', name: 'late_work', arguments: '{"tag":"L2"}' },
            { id: 'l3', name: 'late_work', arguments: '{"tag":"L3"}' },
          ],
        };
      }
      if (schedStep === 2) {
        // Release all 3 slow calls so they arrive as late scheduling results!
        slowRelease.resolve();
        // Return a candidate reply which SchedulingTurn waits until all late results settle & re-enters model with tool_scheduling_results!
        return { text: 'waiting-for-late', stop: 'stop' };
      }
      const resMsg = [...msgs].reverse().find(m => m.role === 'event' && m.event === 'tool_scheduling_results' && m.content.includes('"tool_scheduling_results"'));
      if (resMsg !== undefined) {
        const parsed = JSON.parse(resMsg.content) as { results: Array<{ content: string }> };
        seenLateResultsCount = parsed.results.length;
      }
      return { text: 'late-all-delivered', stop: 'stop' };
    }

    return { text: 'ok', stop: 'stop' };
  });

  const schedServer = await createAgentServer({
    dataDir: join(dataDir, 'sched-vol'),
    profiles: [defineProfile({
      id: 'sched',
      instructions: 'Sched',
      models: { default: 'prov/m200k' },
      tools: ['start_svc', 'late_work'],
      toolScheduling: { maxConcurrentTools: 4 },
    })],
    providers: [makeProvider(200_000, 'prov', 'm200k')],
    registeredTools: [svcTool, lateTool],
    resolveCredential: () => 'k',
    protocol: schedProto,
  });
  t.after(() => schedServer.close());

  const sSvc = await schedServer.createSession({ sessionId: 'S_SVC', profileId: 'sched' });
  await sSvc.submit('run-svc');
  await sSvc.whenIdle();

  // Verify newly committed call:<ref> does NOT write redundant schedule.content!
  for (const [k, v] of getSessionJournalForInternal(sSvc).records.entries()) {
    if (k.startsWith('call:') && typeof v === 'object' && v !== null) {
      const sched = (v as Record<string, unknown>).schedule as Record<string, unknown> | undefined;
      assert.equal(sched?.content, undefined, `new call ${k} must NOT write redundant schedule.content`);
    }
  }

  // Close & warm-reopen -> read_artifact over backgrounded service-ready p1. MUST work via warm metaIndex!
  await sSvc.close();
  const sSvcWarm = await schedServer.openSession('S_SVC');
  assert.equal(getSessionJournalForInternal(sSvcWarm).getReadStats().warmIndexUsed, true);
  assert.equal(sSvcWarm.artifactSource(svcP1)?.kind, 'tool_continuation');
  await sSvcWarm.submit('read-svc-warm');
  await sSvcWarm.whenIdle();
  const sSvcWarmTurn = sSvcWarm.turns().at(-1)!;
  assert.equal(sSvcWarmTurn.status, 'completed');
  assert.equal(sSvcWarmTurn.output, 'svc-read-done');
  assert.equal(svcReconstructed, svcPayload);

  // Late >64 KiB combined scheduling results (3 x 35 KiB = 105 KiB) deliver in one step without 503/413!
  await sSvcWarm.submit('run-late-big');
  await sSvcWarm.whenIdle();
  assert.equal(seenLateResultsCount, 3, 'all 3 x 35 KiB late results (> old 64 KiB cap) must deliver cleanly');
  await sSvcWarm.close();

  // 3) Recovery double-delivery guard: unpaired call with schedule.ack + surviving pending ask_user
  const recDir = join(dataDir, 'rec-vol');
  let recStep = 0;
  let resumedSawDuplicateLate = false;
  const recProto = new MockProtocol(async req => {
    recStep += 1;
    const msgs = req.payload.messages;
    if (recStep === 1) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'c_ack', name: 'echo_t', arguments: '{}' },
          { id: 'c_ask', name: 'ask_user', arguments: '{"question":"Proceed?"}' },
        ],
      };
    }
    // Resumed step after recovery: c_ack was synchronously paired by recover() -> MUST NOT be re-delivered as late scheduling result!
    if (msgs.some(m => m.role === 'event' && m.event === 'tool_scheduling_results' && m.content.includes('c_ack'))) {
      resumedSawDuplicateLate = true;
    }
    return { text: 'recovered-clean', stop: 'stop' };
  });
  const echoTool = defineTool({
    name: 'echo_t',
    description: 'Echo.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ ok: 'ack-val' }),
  });
  const recServer = await createAgentServer({
    dataDir: recDir,
    profiles: [defineProfile({
      id: 'rec',
      instructions: 'Rec',
      models: { default: 'prov/m200k' },
      tools: ['echo_t'],
      toolScheduling: { maxConcurrentTools: 2 },
      humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 },
    })],
    providers: [makeProvider(200_000, 'prov', 'm200k')],
    registeredTools: [echoTool],
    resolveCredential: () => 'k',
    protocol: recProto,
  });
  t.after(() => recServer.close());

  const sRec = await recServer.createSession({ sessionId: 'S_REC', profileId: 'rec' });
  await sRec.submit('start');
  // Wait for ask_user pending interaction to be committed (c_ack already completed, neither paired yet!)
  let askId = '';
  for (let i = 0; i < 100; i += 1) {
    const pend = sRec.interactions.listPending({ kind: 'ask_user' });
    if (pend.length === 1) {
      askId = pend[0]!.interactionId;
      break;
    }
    await new Promise(r => setTimeout(r, 10));
  }
  assert.ok(askId !== '');
  await sRec.close();

  // Simulate SIGKILL right after an ACK chunk committed `schedule.ack = 'running'` on c_ack on the active branch BEFORE PairReceipts!
  const recJournalPath = join(recDir, 'sessions', 'S_REC', 'journal.jsonl');
  rmSync(join(recDir, 'sessions', 'S_REC', 'index'), { recursive: true, force: true });
  const rj = new Journal(recJournalPath, {
    sessionId: 'S_REC',
    responseArtifactsDir: join(recDir, 'sessions', 'S_REC', 'artifacts'),
    indexDir: join(recDir, 'sessions', 'S_REC', 'index'),
  });
  const cAckEntry = [...rj.records.entries()].find(([k, v]) => k.startsWith('call:') && (v as Record<string, unknown>).callId === 'c_ack')!;
  const cAckRec = cAckEntry[1] as Record<string, unknown>;
  const curMarker = rj.records.get('current') as { branchId: string; head: string };
  const curBranch = rj.records.get(`branch:${curMarker.branchId}`) as Record<string, unknown>;
  const curHeadNode = rj.records.get(`node:${curMarker.head}`) as { depth: number };
  const ackNodeId = 'ack-chunk-node-1';
  rj.append([
    {
      id: cAckEntry[0],
      value: {
        ...cAckRec,
        schedule: { ...(cAckRec.schedule as Record<string, unknown>), ack: 'running' },
      },
    },
    {
      id: `node:${ackNodeId}`,
      value: { nodeId: ackNodeId, parent: curMarker.head, seq: rj.seq + 1, depth: curHeadNode.depth + 1 },
    },
    {
      id: `branch:${curMarker.branchId}`,
      value: { ...curBranch, head: ackNodeId },
    },
    {
      id: 'current',
      value: { branchId: curMarker.branchId, head: ackNodeId },
    },
  ]);
  rj.close();

  const sRec2 = await recServer.openSession('S_REC');
  const rep = await sRec2.recover();
  assert.equal(rep.pendingInteractions, 1);
  // Verify recovery marked c_ack.schedule.delivered = true!
  const cAckAfterRec = getSessionJournalForInternal(sRec2).records.get(cAckEntry[0]) as { schedule?: { ack?: string; delivered?: boolean } };
  assert.equal(cAckAfterRec.schedule?.ack, 'running');
  assert.equal(cAckAfterRec.schedule?.delivered, true, 'recovery MUST mark schedule.delivered=true on synchronously paired ACKed call');

  await sRec2.interactions.resolve(askId, { answer: 'go' });
  await sRec2.whenIdle();
  assert.equal(resumedSawDuplicateLate, false, 'resumed turn MUST NOT re-deliver already-paired call as late scheduling result');
  await sRec2.close();

  // 4) Multi-turn 10 x 120 KiB requestBody offloading + warm/cold reopen + SessionInspector + forkSession!
  const bigDir = join(dataDir, 'big-req-vol');
  const bigPayload120K = 'H'.repeat(120_000);
  const bigOutTool = defineTool({
    name: 'big_out',
    description: 'Emit 120 KiB inline text on 1M model.',
    parameters: { type: 'object', properties: { n: { type: 'integer' }, _artifactRef: { type: 'string' } }, required: ['n'] },
    toModel: v => String((v as { text: string }).text),
    execute: args => ({ text: `TURN_${(args as { n: number }).n}:${bigPayload120K}` }),
  });

  let bigTurnNum = 0;
  const bigProto = new MockProtocol(async req => {
    const last = req.payload.messages.at(-1)!;
    if (last.role === 'user') {
      bigTurnNum += 1;
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: `big_${bigTurnNum}`, name: 'big_out', arguments: JSON.stringify({ n: bigTurnNum, _artifactRef: '0'.repeat(64) }) }],
      };
    }
    return { text: `ok-${bigTurnNum}`, stop: 'stop' };
  });

  const bigServer = await createAgentServer({
    dataDir: bigDir,
    profiles: [defineProfile({
      id: 'big',
      instructions: 'Big history',
      models: { default: 'prov/m1m' },
      tools: ['big_out'],
    })],
    providers: [makeProvider(1_000_000, 'prov', 'm1m')],
    registeredTools: [bigOutTool],
    resolveCredential: () => 'k',
    protocol: bigProto,
  });
  t.after(() => bigServer.close());

  const sBig = await bigServer.createSession({ sessionId: 'S_BIG', profileId: 'big' });
  for (let i = 1; i <= 10; i += 1) {
    await sBig.submit(`turn ${i}`);
    await sBig.whenIdle();
  }
  assert.equal(sBig.turns().length, 10);

  // Verify physical journal lines are ALL < 1 MiB and offloaded request:<ref> rows carry `requestBody`!
  const bigJournalPath = join(bigDir, 'sessions', 'S_BIG', 'journal.jsonl');
  const bigLines = readFileSync(bigJournalPath, 'utf8').trim().split('\n');
  let offloadedReqCount = 0;
  const requestBodyHashes = new Set<string>();
  for (const line of bigLines) {
    assert.ok(Buffer.byteLength(line, 'utf8') + 1 <= MAX_RECORD_BYTES, 'every journal line MUST stay <= 1 MiB');
    const parsed = JSON.parse(line) as { changes: Array<{ id: string; value: Record<string, unknown> }> };
    for (const ch of parsed.changes) {
      if (ch.id.startsWith('request:') && 'requestBody' in ch.value) {
        offloadedReqCount += 1;
        assert.equal('messages' in ch.value, false);
        const rb = ch.value.requestBody as { artifactRef: string; bytes: number };
        requestBodyHashes.add(rb.artifactRef);
      }
    }
  }
  assert.ok(offloadedReqCount >= 10, `expected offloaded requestBody rows, got ${offloadedReqCount}`);

  // Verify requestBody hashes do NOT pollute artifactSource!
  for (const h of requestBodyHashes) {
    assert.equal(sBig.artifactSource(h), null, 'private requestBody artifact MUST NOT appear in artifactSource');
  }

  // Close & warm reopen -> verify warm index, request materialization, SessionInspector & forkSession!
  await sBig.close();
  const sBigWarm = await bigServer.openSession('S_BIG');
  assert.equal(getSessionJournalForInternal(sBigWarm).getReadStats().warmIndexUsed, true);
  // Explicitly materialize an offloaded request:<ref> on warm index (tests collectCodecRefs + candidateFor!)
  const reqKeys = [...getSessionJournalForInternal(sBigWarm).records.keys()].filter(k => k.startsWith('request:'));
  const lastReqVal = getSessionJournalForInternal(sBigWarm).records.get(reqKeys.at(-1)!) as Record<string, unknown>;
  assert.ok(Array.isArray(lastReqVal.messages) && lastReqVal.messages.length >= 20, 'warm materialize must hydrate requestBody.messages');
  assert.equal('requestBody' in lastReqVal, false);

  // SessionInspector lock-free warm read
  const insp = await bigServer.inspectSession('S_BIG');
  assert.equal(insp.turns().length, 10);
  assert.ok(insp.messagesPage({ mode: 'latest', limit: 5 }).items.length === 5);
  insp.close();

  // forkSession MUST copy requestBody artifacts and MUST NOT choke on business `_artifactRef: '000...'` inside tool arguments!
  const sForked = await bigServer.forkSession('S_BIG', { newSessionId: 'S_BIG_FORK' });
  const forkArtifacts = new Set(readdirSync(join(bigDir, 'sessions', 'S_BIG_FORK', 'artifacts')));
  for (const h of requestBodyHashes) {
    assert.equal(forkArtifacts.has(`${h}.json`), true, `forked session must copy requestBody artifact ${h}.json`);
  }
  await sForked.submit('turn 11 on fork');
  await sForked.whenIdle();
  assert.equal(sForked.turns().length, 11);
  await sForked.close();

  // Cold reopen (index deleted!) of BOTH S_BIG and S_BIG_FORK!
  await sBigWarm.close();
  rmSync(join(bigDir, 'sessions', 'S_BIG', 'index'), { recursive: true, force: true });
  rmSync(join(bigDir, 'sessions', 'S_BIG_FORK', 'index'), { recursive: true, force: true });
  const sBigCold = await bigServer.openSession('S_BIG');
  assert.equal(getSessionJournalForInternal(sBigCold).getReadStats().warmIndexUsed, false);
  assert.equal(sBigCold.turns().length, 10);
  const coldLastReq = getSessionJournalForInternal(sBigCold).records.get(reqKeys.at(-1)!) as Record<string, unknown>;
  assert.ok(Array.isArray(coldLastReq.messages) && coldLastReq.messages.length >= 20);
  await sBigCold.close();

  const sForkCold = await bigServer.openSession('S_BIG_FORK');
  assert.equal(sForkCold.turns().length, 11);
  await sForkCold.close();
});

test('v0.15.0 Review P1-1: Pass 4b already-ACK-paired running call keeps schedule.delivered unset across crash recovery so resumed HITL turn receives interrupted-unknown late result', async t => {
  const liveDir = tempDir(t, 'solaris-v015-p1-1-live-');
  const crashDir = tempDir(t, 'solaris-v015-p1-1-crash-');

  const slowHold = Promise.withResolvers<void>();
  const slowTool = defineTool({
    name: 'slow_bg',
    description: 'Slow scheduled tool that outlives coalesce window.',
    parameters: { type: 'object', properties: {} },
    execute: async (_args, ctx) => {
      await Promise.race([
        slowHold.promise,
        new Promise<void>(resolve => {
          if (ctx.signal.aborted) resolve();
          else ctx.signal.addEventListener('abort', () => resolve(), { once: true });
        }),
      ]);
      return { ok: 'slow-done' };
    },
  });
  const fastTool = defineTool({
    name: 'fast_ok',
    description: 'Fast sibling tool.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ ok: 'fast-done' }),
  });

  const makeProfile = () => defineProfile({
    id: 'p4b',
    instructions: 'Pass 4b recovery test',
    models: { default: 'prov/m200k' },
    tools: ['slow_bg', 'fast_ok'],
    toolScheduling: { maxConcurrentTools: 2 },
    humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 },
  });

  // Live phase: Step 1 launches slow_bg + fast_ok -> slow_bg gets paired with interim {"status":"running"} ACK;
  // Step 2 (same turnId!) calls ask_user while slow_bg is still running!
  let liveStep = 0;
  const liveProto = new MockProtocol(async () => {
    liveStep += 1;
    if (liveStep === 1) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'c_slow', name: 'slow_bg', arguments: '{}' },
          { id: 'c_fast', name: 'fast_ok', arguments: '{}' },
        ],
      };
    }
    if (liveStep === 2) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'c_ask', name: 'ask_user', arguments: '{"question":"Proceed while slow_bg runs?"}' }],
      };
    }
    return { text: 'live-done', stop: 'stop' };
  });

  const liveServer = await createAgentServer({
    dataDir: liveDir,
    profiles: [makeProfile()],
    providers: [makeProvider(200_000, 'prov', 'm200k')],
    registeredTools: [slowTool, fastTool],
    resolveCredential: () => 'k',
    protocol: liveProto,
  });
  t.after(() => liveServer.close());

  const sLive = await liveServer.createSession({ sessionId: 'S_P4B', profileId: 'p4b' });
  await sLive.submit('start two-step turn');

  // Wait until Step 2's ask_user interaction is durably pending while Step 1's c_slow is STILL running & ACK-paired!
  let askId = '';
  for (let i = 0; i < 200; i += 1) {
    const pend = sLive.interactions.listPending({ kind: 'ask_user' });
    if (pend.length === 1) {
      askId = pend[0]!.interactionId;
      break;
    }
    await new Promise(r => setTimeout(r, 15));
  }
  assert.ok(askId !== '', 'ask_user must be pending in Step 2');

  const slowEntry = [...getSessionJournalForInternal(sLive).records.entries()].find(
    ([k, v]) => k.startsWith('call:') && (v as Record<string, unknown>).callId === 'c_slow',
  )!;
  const slowRecBeforeCrash = slowEntry[1] as { status: string; schedule?: { ack?: string; delivered?: boolean } };
  assert.equal(slowRecBeforeCrash.status, 'running', 'c_slow must still be running at crash instant');
  assert.equal(slowRecBeforeCrash.schedule?.ack, 'running', 'c_slow must already have interim running ACK');

  // Snapshot the live session directory on disk BEFORE close() to faithfully reproduce SIGKILL crash state!
  const { cpSync } = await import('node:fs');
  cpSync(join(liveDir, 'sessions', 'S_P4B'), join(crashDir, 'sessions', 'S_P4B'), { recursive: true });
  rmSync(join(crashDir, 'sessions', 'S_P4B', 'index'), { recursive: true, force: true });

  // Clean up live session
  slowHold.resolve();
  await sLive.close();

  // Recovery phase: reopen crash snapshot on a fresh server and resolve ask_user
  let deliveredLateSlowResult: { callId?: string; content: string; isError?: boolean } | undefined;
  const recProto = new MockProtocol(async req => {
    const resMsg = [...req.payload.messages].reverse().find(
      m => m.role === 'event' && m.event === 'tool_scheduling_results' && m.content.includes('"tool_scheduling_results"'),
    );
    if (resMsg !== undefined) {
      const parsed = JSON.parse(resMsg.content) as {
        results: Array<{ call_id?: string; content: string; is_error?: boolean }>;
      };
      const hit = parsed.results.find(r => r.call_id === 'c_slow');
      if (hit !== undefined) {
        deliveredLateSlowResult = { callId: hit.call_id, content: hit.content, isError: hit.is_error };
      }
    }
    return { text: 'resumed-after-p4b', stop: 'stop' };
  });

  const crashServer = await createAgentServer({
    dataDir: crashDir,
    profiles: [makeProfile()],
    providers: [makeProvider(200_000, 'prov', 'm200k')],
    registeredTools: [slowTool, fastTool],
    resolveCredential: () => 'k',
    protocol: recProto,
  });
  t.after(() => crashServer.close());

  const sCrashed = await crashServer.openSession('S_P4B');
  const rep = await sCrashed.recover();
  assert.equal(rep.pendingInteractions, 1);

  // Pass 4b MUST settle c_slow as failed (interrupted-unknown) WITHOUT setting schedule.delivered = true!
  const slowRecAfterRec = getSessionJournalForInternal(sCrashed).records.get(slowEntry[0]) as {
    status: string;
    error?: { code: string };
    schedule?: { ack?: string; delivered?: boolean };
  };
  assert.equal(slowRecAfterRec.status, 'failed');
  assert.equal(slowRecAfterRec.error?.code, 'interrupted-unknown');
  assert.equal(slowRecAfterRec.schedule?.ack, 'running');
  assert.notEqual(
    slowRecAfterRec.schedule?.delivered,
    true,
    'Pass 4b already-ACK-paired call MUST NOT set schedule.delivered = true during recovery',
  );

  // Resolving Step 2's ask_user resumes the turn -> SchedulingTurn MUST deliver c_slow's interrupted-unknown late failure!
  await sCrashed.interactions.resolve(askId, { answer: 'go' });
  await sCrashed.whenIdle();

  assert.ok(deliveredLateSlowResult !== undefined, 'resumed turn MUST deliver Pass 4b c_slow error via tool_scheduling_results');
  assert.equal(deliveredLateSlowResult!.isError, true);
  assert.ok(deliveredLateSlowResult!.content.includes('interrupted-unknown'));
  const finalTurn = sCrashed.turns()[0]!;
  assert.equal(finalTurn.status, 'completed');
  assert.equal(finalTurn.output, 'resumed-after-p4b');
  await sCrashed.close();
});
