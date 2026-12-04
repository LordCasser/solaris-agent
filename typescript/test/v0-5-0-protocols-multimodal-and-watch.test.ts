/** v0.5.0 comprehensive integration & adversarial test suite:
 *  - Provider catalog (`openai-responses`, `anthropic-messages`, `inputModalities`, `thinkingBudgets`, 0.4.0 `modelBindingHash` parity)
 *  - Stateless `openai-responses` & 4-breakpoint `anthropic-messages` over real local HTTP SSE servers
 *  - Source `<providerId>/<modelId>` reasoning signature replay & cross-model / cross-gateway automatic stripping
 *  - Multimodal images (`<= 8 KiB` inline, `> 8 KiB` `.bin` atomic storage, `toModelParts`, tile budget, `400 modality-not-supported`, historical `[Image omitted: ...]`)
 *  - Bounded `WatchStream` full event family, conversation-scoped isolation, domain-wide `reportProgress` (512-char bound), clean `close()`, and `503 slow-observer(lastCommitSeq)`
 *  - `Conversation.metadata` + `ToolContext.conversationMetadata` & host `postEvent` (`coalesceKey`, 3-mode `wake`, `Paused`/`ask_user` protection, `409 target-closed`, `requestId` idempotency)
 *  - `compact({ focus })` preempting focus-less background compaction + compact `maxOutputTokens <= 4096` + `scope: 'replaced_history_only'`
 *  - `VolumeLock` `O_CLOEXEC` child-process isolation + `server.close()` full drain & immediate reopen */
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { createServer as createHttpServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import {
  ServiceError,
  createAgentServer,
  defineProfile,
  defineTool,
  estimateInputTokens,
  modelBindingHash,
  validateProvider,
  type InputContentPart,
  type Provider,
  type WatchEvent,
} from '../src/index.js';
import { wireAnthropicMessagesInput } from '../src/llm/anthropicMessages.js';
import { CONVERSATION_SPAWN_TOOL } from '../src/runtime/context/registry.js';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

/** Build a valid PNG binary buffer of exact dimensions `(width, height)` and approximate payload byte size. */
function makePngBytes(width: number, height: number, payloadBytes = 32): Buffer {
  const signature = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
  const ihdrData = Buffer.alloc(13);
  ihdrData.writeUInt32BE(width, 0);
  ihdrData.writeUInt32BE(height, 4);
  ihdrData[8] = 8; // bit depth
  ihdrData[9] = 2; // RGB
  const ihdrChunk = Buffer.alloc(4 + 4 + 13 + 4);
  ihdrChunk.writeUInt32BE(13, 0);
  ihdrChunk.write('IHDR', 4, 'ascii');
  ihdrData.copy(ihdrChunk, 8);

  const idatPayload = randomBytes(payloadBytes);
  const idatChunk = Buffer.alloc(4 + 4 + idatPayload.length + 4);
  idatChunk.writeUInt32BE(idatPayload.length, 0);
  idatChunk.write('IDAT', 4, 'ascii');
  idatPayload.copy(idatChunk, 8);

  const iendChunk = Buffer.from([0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82]);
  return Buffer.concat([signature, ihdrChunk, idatChunk, iendChunk]);
}

async function startLocalSseServer(
  t: TestContext,
  handler: (req: IncomingMessage, body: Record<string, unknown>, res: ServerResponse) => void | Promise<void>,
): Promise<string> {
  const server = createHttpServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    }
    const raw = Buffer.concat(chunks).toString('utf8');
    const parsed = raw.length > 0 ? (JSON.parse(raw) as Record<string, unknown>) : {};
    await handler(req, parsed, res);
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
  t.after(() => {
    server.close();
  });
  const addr = server.address();
  assert.ok(addr !== null && typeof addr === 'object');
  return `http://127.0.0.1:${addr.port}`;
}

function writeSse(res: ServerResponse, events: readonly { event?: string; data: unknown }[]): void {
  res.writeHead(200, {
    'content-type': 'text/event-stream; charset=utf-8',
    'cache-control': 'no-cache',
    connection: 'keep-alive',
  });
  for (const item of events) {
    if (item.event !== undefined) res.write(`event: ${item.event}\n`);
    const payload = typeof item.data === 'string' ? item.data : JSON.stringify(item.data);
    res.write(`data: ${payload}\n\n`);
  }
  res.end();
}

function countCacheControls(body: Record<string, unknown>): number {
  let count = 0;
  const walk = (val: unknown): void => {
    if (Array.isArray(val)) {
      for (const item of val) walk(item);
      return;
    }
    if (val !== null && typeof val === 'object') {
      const rec = val as Record<string, unknown>;
      if (rec.cache_control !== undefined) count += 1;
      for (const [k, v] of Object.entries(rec)) {
        if (k !== 'cache_control') walk(v);
      }
    }
  };
  walk(body);
  return count;
}

test('v0.5.0 catalog validation & 0.4.0 modelBindingHash stability', () => {
  const baseChat: Provider = validateProvider({
    id: 'openai',
    baseUrl: 'https://api.example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'gpt-4.1', contextTokens: 128000, maxOutputTokens: 8192 }],
  });
  const explicitChat: Provider = validateProvider({
    id: 'openai',
    type: 'chat-completions',
    baseUrl: 'https://api.example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'gpt-4.1', contextTokens: 128000, maxOutputTokens: 8192, inputModalities: ['text'] }],
  });

  // Must preserve exact 0.4.0 SHA-256 binding hash when using default chat-completions & text-only modality!
  assert.equal(
    modelBindingHash('openai/gpt-4.1', baseChat, baseChat.models[0]!),
    modelBindingHash('openai/gpt-4.1', explicitChat, explicitChat.models[0]!),
  );

  const visionResponses: Provider = validateProvider({
    id: 'openai',
    type: 'openai-responses',
    outputLimitField: 'max_output_tokens',
    baseUrl: 'https://api.example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'gpt-4.1', contextTokens: 128000, maxOutputTokens: 8192, inputModalities: ['text', 'image'] }],
  });
  assert.notEqual(
    modelBindingHash('openai/gpt-4.1', baseChat, baseChat.models[0]!),
    modelBindingHash('openai/gpt-4.1', visionResponses, visionResponses.models[0]!),
  );

  const anthropicProv: Provider = validateProvider({
    id: 'anthropic',
    type: 'anthropic-messages',
    outputLimitField: 'max_tokens',
    baseUrl: 'https://api.example.invalid/v1',
    auth: { scheme: 'x-api-key', credentialRef: 'ak' },
    models: [{
      id: 'claude-opus-4-6',
      contextTokens: 200000,
      maxOutputTokens: 16384,
      inputModalities: ['text', 'image'],
      thinkingBudgets: { low: 1024, high: 8192 },
    }],
  });
  assert.ok(modelBindingHash('anthropic/claude-opus-4-6', anthropicProv, anthropicProv.models[0]!).length === 64);

  // Rejections
  assert.throws(
    () => validateProvider({ ...baseChat, type: 'gemini-v1beta' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'unsupported-provider',
  );
  assert.throws(
    () => validateProvider({ ...visionResponses, outputLimitField: 'max_tokens' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-output-limit-field',
  );
  assert.throws(
    () => validateProvider({ ...anthropicProv, outputLimitField: 'max_completion_tokens' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-output-limit-field',
  );
  assert.throws(
    () => validateProvider({
      ...baseChat,
      models: [{ id: 'bad-mod', contextTokens: 8000, maxOutputTokens: 1000, inputModalities: ['image'] }],
    }),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-model',
  );
  assert.throws(
    () => validateProvider({
      ...anthropicProv,
      models: [{ id: 'bad-think', contextTokens: 8000, maxOutputTokens: 4096, thinkingBudgets: { low: 512 } }],
    }),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-model',
  );
});

test('v0.5.0 stateless openai-responses SSE, sideband KV lock, 5D usage, length stop, and cross-model/gateway encrypted_content stripping', async t => {
  const dataDir = tempDataDir(t, 'solaris-v050-oai-resp-');
  const seenRequests: Array<{ path: string; body: Record<string, unknown> }> = [];
  let callNum = 0;

  const baseUrl = await startLocalSseServer(t, (req, body, res) => {
    seenRequests.push({ path: req.url ?? '', body });
    callNum += 1;

    if (callNum === 1) {
      // Turn 1 Step 1 on oai/gpt-5: stream reasoning (encrypted_content) + function_call
      writeSse(res, [
        {
          event: 'response.output_item.added',
          data: { type: 'response.output_item.added', output_index: 0, item: { type: 'reasoning', id: 'rs_oai_1' } },
        },
        {
          event: 'response.reasoning_summary_text.delta',
          data: { type: 'response.reasoning_summary_text.delta', output_index: 0, delta: 'Analyzing metric...' },
        },
        {
          event: 'response.output_item.done',
          data: {
            type: 'response.output_item.done',
            output_index: 0,
            item: {
              type: 'reasoning',
              id: 'rs_oai_1',
              encrypted_content: 'enc_payload_gpt5_only',
              summary: [{ type: 'summary_text', text: 'Analyzing metric...' }],
            },
          },
        },
        {
          event: 'response.output_item.added',
          data: {
            type: 'response.output_item.added',
            output_index: 1,
            item: { type: 'function_call', id: 'fc_item_1', call_id: 'call_oai_1', name: 'read_metric', arguments: '' },
          },
        },
        {
          event: 'response.function_call_arguments.delta',
          data: { type: 'response.function_call_arguments.delta', output_index: 1, delta: '{"key":"cpu"}' },
        },
        {
          event: 'response.output_item.done',
          data: {
            type: 'response.output_item.done',
            output_index: 1,
            item: { type: 'function_call', id: 'fc_item_1', call_id: 'call_oai_1', name: 'read_metric', arguments: '{"key":"cpu"}' },
          },
        },
        {
          event: 'response.completed',
          data: {
            type: 'response.completed',
            response: {
              status: 'completed',
              usage: {
                input_tokens: 120,
                output_tokens: 30,
                input_tokens_details: { cached_tokens: 80 },
                output_tokens_details: { reasoning_tokens: 12 },
              },
            },
          },
        },
      ]);
      return;
    }

    if (callNum === 2) {
      // Turn 1 Step 2 on SAME oai/gpt-5: complete reply
      writeSse(res, [
        { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', output_index: 0, delta: 'CPU is 42%.' } },
        {
          event: 'response.completed',
          data: {
            type: 'response.completed',
            response: {
              status: 'completed',
              usage: {
                input_tokens: 150,
                output_tokens: 15,
                input_tokens_details: { cached_tokens: 100 },
                output_tokens_details: { reasoning_tokens: 0 },
              },
            },
          },
        },
      ]);
      return;
    }

    if (callNum === 3) {
      // Sideband structured JSON output
      writeSse(res, [
        { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', output_index: 0, delta: '{"ok":true}' } },
        {
          event: 'response.completed',
          data: {
            type: 'response.completed',
            response: { status: 'completed', usage: { input_tokens: 160, output_tokens: 8 } },
          },
        },
      ]);
      return;
    }

    // Call 4 (cross-model oai/gpt-5-mini) & Call 5 (cross-gateway oai-b/gpt-5): incomplete max_output_tokens -> stop: 'length'
    writeSse(res, [
      { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', output_index: 0, delta: 'Partial...' } },
      {
        event: 'response.incomplete',
        data: {
          type: 'response.incomplete',
          response: {
            status: 'incomplete',
            incomplete_details: { reason: 'max_output_tokens' },
            usage: { input_tokens: 90, output_tokens: 20 },
          },
        },
      },
    ]);
  });

  const metricTool = defineTool({
    name: 'read_metric',
    description: 'Read system metric.',
    parameters: { type: 'object', properties: { key: { type: 'string' } }, required: ['key'] },
    execute: (args: { key: string }) => ({ key: args.key, value: 42 }),
  });

  const providers: Provider[] = [
    {
      id: 'oai',
      type: 'openai-responses',
      baseUrl: `${baseUrl}/v1`,
      auth: { scheme: 'bearer', credentialRef: 'oai-key' },
      models: [
        { id: 'gpt-5', contextTokens: 128000, maxOutputTokens: 4096, reasoningEfforts: ['low', 'medium', 'high'] },
        { id: 'gpt-5-mini', contextTokens: 128000, maxOutputTokens: 4096, reasoningEfforts: ['low', 'medium'] },
      ],
    },
    {
      id: 'oai-b',
      type: 'openai-responses',
      baseUrl: `${baseUrl}/v1`,
      auth: { scheme: 'bearer', credentialRef: 'oai-b-key' },
      models: [
        { id: 'gpt-5', contextTokens: 128000, maxOutputTokens: 4096, reasoningEfforts: ['low', 'medium', 'high'] },
      ],
    },
  ];

  const profile = defineProfile({
    id: 'oai-p',
    instructions: 'Monitor metrics.',
    models: { default: 'oai/gpt-5', allowed: ['oai/gpt-5', 'oai/gpt-5-mini', 'oai-b/gpt-5'], defaultEffort: 'medium' },
    tools: ['read_metric'],
  });

  // Note: omits `protocol` so `defaultProtocol` routes automatically!
  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers,
    registeredTools: [metricTool],
    resolveCredential: () => 'test-secret',
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'oai-p' });
  const main = session.conversations.foreground();

  await session.submit('Check CPU');
  await session.whenIdle();

  // Verify Call 1 & Call 2 stateless Responses wire shape
  assert.equal(seenRequests[0]!.path, '/v1/responses');
  assert.equal(seenRequests[0]!.body.store, false);
  assert.equal(seenRequests[0]!.body.previous_response_id, undefined);
  assert.deepEqual(seenRequests[0]!.body.reasoning, { effort: 'medium', summary: 'auto' });
  assert.equal(typeof seenRequests[0]!.body.instructions, 'string');

  // Call 2 (same model `oai/gpt-5`) MUST replay `encrypted_content` reasoning item + function_call + function_call_output!
  const input2 = seenRequests[1]!.body.input as Array<Record<string, unknown>>;
  assert.ok(input2.some(item => item.type === 'reasoning' && item.encrypted_content === 'enc_payload_gpt5_only' && item.id === 'rs_oai_1'));
  assert.ok(input2.some(item => item.type === 'function_call' && item.call_id === 'call_oai_1'));
  assert.ok(input2.some(item => item.type === 'function_call_output' && item.call_id === 'call_oai_1'));

  // Sideband keeps full `tools` + `tool_choice: 'none'` + `text.format` json_schema!
  const sb = await main.sideband<{ ok: boolean }>({
    kind: 'health_probe',
    directivePrompt: 'Return {"ok":true}',
    outputSchema: { type: 'object', properties: { ok: { type: 'boolean' } }, required: ['ok'] },
  });
  assert.deepEqual(sb.output, { ok: true });
  assert.equal(seenRequests[2]!.body.tool_choice, 'none');
  assert.ok(Array.isArray(seenRequests[2]!.body.tools) && (seenRequests[2]!.body.tools as unknown[]).length > 0);
  assert.equal(((seenRequests[2]!.body.text as Record<string, unknown>).format as Record<string, unknown>).type, 'json_schema');

  // Cross-model switch (`oai/gpt-5` -> `oai/gpt-5-mini`) MUST strip `encrypted_content`!
  await main.directive('followUp', [
    { type: 'model', model: 'oai/gpt-5-mini' },
    { type: 'message', content: 'Follow up on mini' },
  ]);
  await session.whenIdle();
  const input4 = seenRequests[3]!.body.input as Array<Record<string, unknown>>;
  assert.equal(input4.some(item => item.type === 'reasoning'), false, 'cross-model switch must strip opaque encrypted_content');

  // Cross-gateway switch (`oai/gpt-5` -> `oai-b/gpt-5`, identical model id, different provider!) MUST also strip `encrypted_content`!
  await main.directive('followUp', [
    { type: 'model', model: 'oai-b/gpt-5' },
    { type: 'message', content: 'Follow up on gateway B' },
  ]);
  await session.whenIdle();
  const input5 = seenRequests[4]!.body.input as Array<Record<string, unknown>>;
  assert.equal(input5.some(item => item.type === 'reasoning'), false, 'cross-gateway switch must strip opaque encrypted_content');

  const usage = session.usage();
  assert.equal(usage.totals.tokens.cacheRead?.observed, 180);
  assert.equal(usage.totals.tokens.reasoning?.observed, 12);
  await session.close();
});

test('v0.5.0 anthropic-messages <=4 cache_control breakpoints, total Usage.input, sideband 2nd uncached system block, and signature isolation', async t => {
  const dataDir = tempDataDir(t, 'solaris-v050-anthropic-');
  const seenRequests: Array<{ headers: IncomingMessage['headers']; body: Record<string, unknown> }> = [];
  let callNum = 0;

  const baseUrl = await startLocalSseServer(t, (req, body, res) => {
    seenRequests.push({ headers: req.headers, body });
    callNum += 1;

    if (callNum === 1) {
      // Turn 1 Step 1 on anthropic/claude-opus-4-6: thinking + signature + redacted_thinking + tool_use (empty input_json_delta -> '{}')
      writeSse(res, [
        {
          event: 'message_start',
          data: {
            type: 'message_start',
            message: {
              usage: { input_tokens: 100, cache_read_input_tokens: 900, cache_creation_input_tokens: 50, output_tokens: 1 },
            },
          },
        },
        {
          event: 'content_block_start',
          data: { type: 'content_block_start', index: 0, content_block: { type: 'thinking', thinking: '' } },
        },
        {
          event: 'content_block_delta',
          data: { type: 'content_block_delta', index: 0, delta: { type: 'thinking_delta', thinking: 'Deep opus thought.' } },
        },
        {
          event: 'content_block_delta',
          data: { type: 'content_block_delta', index: 0, delta: { type: 'signature_delta', signature: 'sig_opus_valid_1' } },
        },
        { event: 'content_block_stop', data: { type: 'content_block_stop', index: 0 } },
        {
          event: 'content_block_start',
          data: { type: 'content_block_start', index: 1, content_block: { type: 'redacted_thinking', data: 'redacted_opus_blob' } },
        },
        { event: 'content_block_stop', data: { type: 'content_block_stop', index: 1 } },
        {
          event: 'content_block_start',
          data: { type: 'content_block_start', index: 2, content_block: { type: 'tool_use', id: 'tu_1', name: 'ping_host', input: {} } },
        },
        { event: 'content_block_stop', data: { type: 'content_block_stop', index: 2 } },
        {
          event: 'message_delta',
          data: { type: 'message_delta', delta: { stop_reason: 'tool_use' }, usage: { output_tokens: 40 } },
        },
        { event: 'message_stop', data: { type: 'message_stop' } },
      ]);
      return;
    }

    if (callNum === 2) {
      // Turn 1 Step 2 on SAME anthropic/claude-opus-4-6
      writeSse(res, [
        {
          event: 'message_start',
          data: {
            type: 'message_start',
            message: { usage: { input_tokens: 50, cache_read_input_tokens: 1000, cache_creation_input_tokens: 20, output_tokens: 1 } },
          },
        },
        { event: 'content_block_start', data: { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } } },
        { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'Opus done.' } } },
        { event: 'content_block_stop', data: { type: 'content_block_stop', index: 0 } },
        { event: 'message_delta', data: { type: 'message_delta', delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 10 } } },
        { event: 'message_stop', data: { type: 'message_stop' } },
      ]);
      return;
    }

    if (callNum === 3) {
      // Sideband structured JSON output on anthropic/claude-opus-4-6
      writeSse(res, [
        { event: 'message_start', data: { type: 'message_start', message: { usage: { input_tokens: 30, cache_read_input_tokens: 1050, output_tokens: 1 } } } },
        { event: 'content_block_start', data: { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } } },
        { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: '{"status":"cached"}' } } },
        { event: 'content_block_stop', data: { type: 'content_block_stop', index: 0 } },
        { event: 'message_delta', data: { type: 'message_delta', delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 8 } } },
        { event: 'message_stop', data: { type: 'message_stop' } },
      ]);
      return;
    }

    // Call 4: hot-switched to anthropic/claude-sonnet-4-6 (same provider, different model!)
    // Simulate real Anthropic upstream: reject with 400 if any opus signature leaked!
    const msgs = body.messages as Array<{ role: string; content: Array<Record<string, unknown>> }>;
    const leakedThinking = msgs.some(m =>
      m.content.some(b => b.type === 'thinking' || b.type === 'redacted_thinking'),
    );
    if (leakedThinking) {
      res.writeHead(400, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { type: 'invalid_request_error', message: 'Invalid signature in thinking block' } }));
      return;
    }

    writeSse(res, [
      { event: 'message_start', data: { type: 'message_start', message: { usage: { input_tokens: 80, cache_read_input_tokens: 200, output_tokens: 1 } } } },
      { event: 'content_block_start', data: { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } } },
      { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'Sonnet cleanly answered.' } } },
      { event: 'content_block_stop', data: { type: 'content_block_stop', index: 0 } },
      { event: 'message_delta', data: { type: 'message_delta', delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 12 } } },
      { event: 'message_stop', data: { type: 'message_stop' } },
    ]);
  });

  const pingTool = defineTool({
    name: 'ping_host',
    description: 'Ping with empty object args.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ pong: true }),
  });

  const providers: Provider[] = [{
    id: 'anthropic',
    type: 'anthropic-messages',
    baseUrl: `${baseUrl}/v1`,
    auth: { scheme: 'x-api-key', credentialRef: 'anth-key' },
    models: [
      {
        id: 'claude-opus-4-6',
        contextTokens: 200000,
        maxOutputTokens: 8192,
        reasoningEfforts: ['low', 'medium', 'high'],
        thinkingBudgets: { high: 4096 },
      },
      {
        id: 'claude-sonnet-4-6',
        contextTokens: 200000,
        maxOutputTokens: 8192,
        reasoningEfforts: ['low', 'medium', 'high'],
      },
    ],
  }];

  const profile = defineProfile({
    id: 'anth-p',
    instructions: 'Static Claude system prompt.',
    models: {
      default: 'anthropic/claude-opus-4-6',
      allowed: ['anthropic/claude-opus-4-6', 'anthropic/claude-sonnet-4-6'],
      defaultEffort: 'high',
    },
    tools: ['ping_host'],
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers,
    registeredTools: [pingTool],
    resolveCredential: () => 'anth-secret',
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'anth-p' });
  const main = session.conversations.foreground();

  await session.submit('Run ping');
  await session.whenIdle();

  // Verify Call 1 headers, thinking budget, and cache_control count <= 4
  assert.equal(seenRequests[0]!.headers['anthropic-version'], '2023-06-01');
  assert.deepEqual(seenRequests[0]!.body.thinking, { type: 'enabled', budget_tokens: 4096 });
  assert.ok(countCacheControls(seenRequests[0]!.body) <= 4);

  // Verify Call 2 (same model `anthropic/claude-opus-4-6`) replayed BOTH `thinking(sig_opus_valid_1)` AND `redacted_thinking`!
  const call2Msgs = seenRequests[1]!.body.messages as Array<{ role: string; content: Array<Record<string, unknown>> }>;
  const assistantTurn1 = call2Msgs.find(m => m.role === 'assistant')!;
  assert.ok(assistantTurn1.content.some(b => b.type === 'thinking' && b.signature === 'sig_opus_valid_1'));
  assert.ok(assistantTurn1.content.some(b => b.type === 'redacted_thinking' && b.data === 'redacted_opus_blob'));
  assert.ok(countCacheControls(seenRequests[1]!.body) === 3, 'tools[-1] + system[0] + messages[-2] = 3 breakpoints <= 4');

  // Verify total Usage normalization on Turn 1 (Call 1: 100+900+50=1050; Call 2: 50+1000+20=1070 -> total input = 2120)
  const turn1Usage = session.usage();
  assert.equal(turn1Usage.totals.tokens.input?.observed, 2120);
  assert.equal(turn1Usage.totals.tokens.cacheRead?.observed, 1900);
  assert.equal(turn1Usage.totals.tokens.cacheWrite?.observed, 70);
  assert.equal(turn1Usage.totals.tokens.output?.observed, 50);

  // Verify sideband appends `responseFormat` as a 2nd UNCACHED system[1] block so system[0] prefix stays 100% identical!
  const sb = await main.sideband<{ status: string }>({
    kind: 'cache_check',
    directivePrompt: 'Return {"status":"cached"}',
    outputSchema: { type: 'object', properties: { status: { type: 'string' } }, required: ['status'] },
  });
  assert.deepEqual(sb.output, { status: 'cached' });
  const call1Sys = seenRequests[0]!.body.system as Array<Record<string, unknown>>;
  const sbSys = seenRequests[2]!.body.system as Array<Record<string, unknown>>;
  assert.deepEqual(sbSys[0], call1Sys[0], 'system[0] with cache_control must be 100% byte-identical on sideband');
  assert.equal(sbSys.length, 2);
  assert.equal(sbSys[1]!.cache_control, undefined, 'system[1] responseFormat block must not consume a cache_control slot');
  assert.deepEqual(seenRequests[2]!.body.tool_choice, { type: 'none' });

  // Inject a synthetic postEvent before hot-switching to `anthropic/claude-sonnet-4-6`:
  // BOTH opus signatures AND unsigned synthetic reasoning must be stripped -> zero HTTP 400!
  await main.postToInbox({ source: 'watcher', content: 'background check ok', wake: 'never' });
  await main.directive('followUp', [
    { type: 'model', model: 'anthropic/claude-sonnet-4-6' },
    { type: 'message', content: 'Summarize on sonnet' },
  ]);
  await session.whenIdle();

  assert.equal(main.turns().at(-1)!.status, 'completed');
  // v0.17.0: synthetic postEvent inbox delivery projects to `<runtime_event>` user text merged cleanly with the follow-up user turn!
  const sonnetMsgs = seenRequests[3]!.body.messages as Array<{ role: string; content: Array<Record<string, unknown>> }>;
  for (let i = 1; i < sonnetMsgs.length; i += 1) {
    assert.notEqual(sonnetMsgs[i]!.role, sonnetMsgs[i - 1]!.role, 'Anthropic messages must strictly alternate user/assistant');
  }
  const mergedTailUser = sonnetMsgs.at(-1)!;
  assert.equal(mergedTailUser.role, 'user');
  assert.equal(mergedTailUser.content[0]!.type, 'text');
  assert.ok(mergedTailUser.content.some(b => b.type === 'text' && b.text === 'Summarize on sonnet'));
  assert.ok(mergedTailUser.content.some(b => b.type === 'text' && String(b.text).includes('<runtime_event name="conversation_inbox_delivery">')));
  assert.equal(mergedTailUser.content.some(b => b.type === 'tool_result'), false, 'synthetic delivery must not emit undeclared tool_result');

  await session.close();
});

test('v0.5.0 multimodal images: <=8KiB inline vs >8KiB .bin atomic storage, toModelParts, tile token budget, 400 modality-not-supported, and historical degradation', async t => {
  const dataDir = tempDataDir(t, 'solaris-v050-multimodal-');
  const smallPng = makePngBytes(64, 64, 128); // ~185 bytes <= 8 KiB
  const largePng = makePngBytes(1024, 768, 32 * 1024); // ~32 KiB > 8 KiB
  const largeSha256 = createHash('sha256').update(largePng).digest('hex');

  const toolLargePng = makePngBytes(512, 512, 16 * 1024); // ~16 KiB > 8 KiB
  const toolLargeSha256 = createHash('sha256').update(toolLargePng).digest('hex');

  // 1) Tile-based token estimation: 32 KiB image (44KB base64) MUST use tile formula, NOT 44000/3!
  const tileTokens = estimateInputTokens({
    model: 'vision-1',
    maxOutputTokens: 512,
    messages: [{
      role: 'user',
      content: 'Inspect',
      parts: [
        { type: 'text', text: 'Inspect' },
        { type: 'image', mediaType: 'image/png', bytes: largePng.length, width: 1024, height: 768, data: largePng.toString('base64') },
      ],
    }],
  });
  // ceil(1024/512)*ceil(768/512)*170 + 85 = 2 * 2 * 170 + 85 = 765 (+ tiny JSON overhead < 900)
  assert.ok(tileTokens >= 765 && tileTokens < 1000, `expected tile estimate ~780, got ${tileTokens}`);

  const screenshotTool = defineTool({
    name: 'take_screenshot',
    description: 'Capture viewport screenshot.',
    parameters: { type: 'object', properties: {} },
    toModelParts: (): readonly InputContentPart[] => [
      { type: 'text', text: 'Captured 512x512 viewport.' },
      { type: 'image', mediaType: 'image/png', data: toolLargePng.toString('base64') },
    ],
    execute: () => ({ captured: true }),
  });

  const capturedChatWireBodies: Array<Record<string, unknown>> = [];
  const baseUrl = await startLocalSseServer(t, (_req, body, res) => {
    capturedChatWireBodies.push(body);
    const msgs = body.messages as Array<Record<string, unknown>>;
    const hasToolResult = msgs.some(m => m.role === 'tool');
    if (!hasToolResult) {
      writeSse(res, [
        {
          data: {
            choices: [{
              index: 0,
              delta: {
                tool_calls: [{ index: 0, id: 'sc_1', type: 'function', function: { name: 'take_screenshot', arguments: '{}' } }],
              },
              finish_reason: null,
            }],
          },
        },
        { data: { choices: [{ index: 0, delta: {}, finish_reason: 'tool_calls' }], usage: { prompt_tokens: 50, completion_tokens: 10 } } },
        { data: '[DONE]' },
      ]);
      return;
    }
    writeSse(res, [
      { data: { choices: [{ index: 0, delta: { content: 'Analyzed images.' }, finish_reason: null }] } },
      { data: { choices: [{ index: 0, delta: {}, finish_reason: 'stop' }], usage: { prompt_tokens: 80, completion_tokens: 8 } } },
      { data: '[DONE]' },
    ]);
  });

  const providers: Provider[] = [{
    id: 'prov',
    type: 'chat-completions',
    baseUrl: `${baseUrl}/v1`,
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'vision', contextTokens: 128000, maxOutputTokens: 4096, inputModalities: ['text', 'image'] },
      { id: 'text-only', contextTokens: 128000, maxOutputTokens: 4096, inputModalities: ['text'] },
    ],
  }];

  const textDefaultProfile = defineProfile({
    id: 'mm-p',
    instructions: 'Multimodal assistant.',
    models: { default: 'prov/text-only', allowed: ['prov/text-only', 'prov/vision'] },
    tools: ['take_screenshot'],
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [textDefaultProfile],
    providers,
    registeredTools: [screenshotTool],
    resolveCredential: () => 'secret',
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'mm-sess', profileId: 'mm-p' });
  const main = session.conversations.foreground();
  const artifactsDir = join(dataDir, 'sessions', 'mm-sess', 'artifacts');
  const journalPath = join(dataDir, 'sessions', 'mm-sess', 'journal.jsonl');

  // 2) Invalid image magic header / external URL -> 400 invalid-image (zero side effects!)
  await assert.rejects(
    () => session.submit([
      { type: 'image', mediaType: 'image/png', data: Buffer.from('not-a-png').toString('base64') },
    ]),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-image' && err.status === 400,
  );
  await assert.rejects(
    () => session.submit([
      { type: 'image', mediaType: 'image/png', data: 'https://example.com/a.png' },
    ]),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-image' && err.status === 400,
  );

  // 3) Submitting valid 32 KiB PNG to text-only model -> 400 modality-not-supported with ZERO .bin or journal writes!
  const seqBeforeReject = session.activity().commitSeq;
  await assert.rejects(
    () => session.submit([
      { type: 'text', text: 'Look at this' },
      { type: 'image', mediaType: 'image/png', data: largePng.toString('base64') },
    ]),
    (err: unknown) => err instanceof ServiceError && err.code === 'modality-not-supported' && err.status === 400,
  );
  assert.equal(session.activity().commitSeq, seqBeforeReject);
  assert.equal(existsSync(join(artifactsDir, `${largeSha256}.bin`)), false, 'rejected preflight must not write .bin artifact');

  // 4) Switch to `prov/vision` and submit BOTH <=8KiB inline PNG AND >8KiB 32KiB PNG + run `take_screenshot` (>8KiB tool PNG)
  await main.directive('followUp', [
    { type: 'model', model: 'prov/vision' },
    {
      type: 'message',
      content: [
        { type: 'text', text: 'Compare user images and take screenshot' },
        { type: 'image', mediaType: 'image/png', data: smallPng.toString('base64') },
        { type: 'image', mediaType: 'image/png', data: largePng.toString('base64') },
      ],
    },
  ]);
  await session.whenIdle();

  // Verify >8KiB user & tool images are persisted atomically as `<sha256>.bin` and NOT inlined into `mm-sess.jsonl`!
  assert.deepEqual(readFileSync(join(artifactsDir, `${largeSha256}.bin`)), largePng);
  assert.deepEqual(readFileSync(join(artifactsDir, `${toolLargeSha256}.bin`)), toolLargePng);
  const rawJournalText = readFileSync(journalPath, 'utf8');
  assert.equal(rawJournalText.includes(largePng.toString('base64').slice(0, 120)), false, 'main.jsonl must NOT inline >8KiB base64');
  assert.equal(rawJournalText.includes(toolLargePng.toString('base64').slice(0, 120)), false, 'main.jsonl must NOT inline >8KiB tool base64');

  const storedMsgs = main.rawMessages();
  const userImgParts = storedMsgs[0]!.parts!;
  assert.equal(userImgParts[1]!.type === 'image' && typeof userImgParts[1]!.data === 'string', true, '<=8KiB stays inline');
  assert.equal(userImgParts[2]!.type === 'image' && userImgParts[2]!.artifactRef === largeSha256 && userImgParts[2]!.data === undefined, true, '>8KiB stores artifactRef only');

  // Verify chat-completions Step 2 hydrated BOTH user images and NEVER forged any extra `role: 'user'` message,
  // instead appending deterministic in-place omission text onto the `role: 'tool'` receipt!
  const step2WireMsgs = capturedChatWireBodies[1]!.messages as Array<Record<string, unknown>>;
  assert.equal(
    step2WireMsgs.filter(m => m.role === 'user').length,
    1,
    'chat-completions MUST NOT forge or inject any extra role=user message for tool images',
  );
  const step2ToolMsg = step2WireMsgs.find(m => m.role === 'tool' && m.tool_call_id === 'sc_1');
  assert.ok(step2ToolMsg !== undefined);
  assert.ok(
    String(step2ToolMsg!.content).includes(
      `[Image omitted in chat-completions tool result: mediaType=image/png, bytes=${toolLargePng.length}, ref=${toolLargeSha256}]`,
    ),
    'chat-completions tool result must carry deterministic in-place image omission note',
  );
  assert.equal(storedMsgs.filter(m => m.role === 'user').length, 1, 'journal must NOT contain transient visual attachment message');

  // 4b) Strict 0x0 & malformed image headers rejected with 400 invalid-image across PNG, GIF, JPEG SOF, and WebP!
  const zeroWidthPng = makePngBytes(0, 64, 64);
  const missingIhdrPng = (() => {
    const b = makePngBytes(16, 16, 64);
    b.write('TEXT', 12, 'ascii');
    return b;
  })();
  const zeroGif = Buffer.from([0x47, 0x49, 0x46, 0x38, 0x39, 0x61, 0x00, 0x00, 0x10, 0x00]); // GIF89a 0x16
  const zeroJpegSof = Buffer.from([
    0xff, 0xd8,
    0xff, 0xc0, 0x00, 0x0b, 0x08, 0x00, 0x00, 0x00, 0x10, 0x01, 0x01, 0x11, 0x00,
    0xff, 0xd9,
  ]);
  const zeroWebpVp8 = (() => {
    const b = Buffer.alloc(30, 0);
    b.write('RIFF', 0, 'ascii');
    b.writeUInt32LE(22, 4);
    b.write('WEBP', 8, 'ascii');
    b.write('VP8 ', 12, 'ascii');
    b.writeUInt32LE(14, 16);
    b[23] = 0x9d;
    b[24] = 0x01;
    b[25] = 0x2a;
    b.writeUInt16LE(0, 26); // width = 0
    b.writeUInt16LE(16, 28);
    return b;
  })();

  for (const [mime, badBytes] of [
    ['image/png', zeroWidthPng],
    ['image/png', missingIhdrPng],
    ['image/gif', zeroGif],
    ['image/jpeg', zeroJpegSof],
    ['image/webp', zeroWebpVp8],
  ] as const) {
    await assert.rejects(
      () => session.submit([{ type: 'image', mediaType: mime, data: badBytes.toString('base64') }]),
      (err: unknown) => err instanceof ServiceError && err.code === 'invalid-image' && err.status === 400,
      `expected 400 invalid-image for malformed/0x0 ${mime}`,
    );
  }

  // 4c) Directive(allowAskUser: true) on a profile without humanInteraction.allowAskUser: true -> 400 invalid-directive!
  const seqBeforeAllowAskReject = session.activity().commitSeq;
  await assert.rejects(
    () => main.directive('followUp', [
      { type: 'allowAskUser', allowAskUser: true },
      { type: 'message', content: 'attempt privilege escalation' },
    ]),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-directive' && err.status === 400,
  );
  assert.equal(session.activity().commitSeq, seqBeforeAllowAskReject);

  // 5) Historical degradation: switch to `prov/text-only` (without new images) -> succeeds and degrades historical images to `[Image omitted: ...]`!
  capturedChatWireBodies.length = 0;
  await main.directive('followUp', [
    { type: 'model', model: 'prov/text-only' },
    { type: 'message', content: 'Summarize earlier findings in plain text' },
  ]);
  await session.whenIdle();

  assert.equal(main.turns().at(-1)!.status, 'completed');
  const degradedWire = JSON.stringify(capturedChatWireBodies[0]!.messages);
  assert.ok(degradedWire.includes(`[Image omitted: image/png, ${largePng.length} bytes, ref=${largeSha256.slice(0, 12)}; active model does not support image input]`));
  assert.ok(degradedWire.includes(`[Image omitted: image/png, ${toolLargePng.length} bytes, ref=${toolLargeSha256.slice(0, 12)}; active model does not support image input]`));
  assert.equal(existsSync(join(artifactsDir, `${largeSha256}.bin`)), true, 'underlying .bin artifact remains intact');

  await session.close();
});

test('v0.5.0 WatchStream full event family, conversation-scoped isolation, 512-char reportProgress, clean close, and 503 slow-observer(lastCommitSeq)', async t => {
  const dataDir = tempDataDir(t, 'solaris-v050-watch-');

  const progressTool = defineTool({
    name: 'scan_files',
    description: 'Standard non-background domain tool emitting progress.',
    parameters: { type: 'object', properties: {} },
    execute: async (_args, ctx) => {
      ctx.reportProgress?.('stage 1/2');
      ctx.reportProgress?.('Z'.repeat(700)); // must truncate to 512 code points!
      await new Promise(r => setTimeout(r, 15));
      return { scanned: 12 };
    },
  });

  const protocol: ProviderProtocolCompat = {
    async *stream(request) {
      const sys = request.payload.messages[0]!.content;
      const last = request.payload.messages.at(-1)!;
      if (request.payload.responseFormat?.name === 'compaction') {
        const units = [...last.content.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: 'Short summary.', preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      if (sys.includes('CHILD_WORKER')) {
        if (last.role === 'user') {
          yield { type: 'delta', kind: 'reasoning', text: 'child-thinking', blockIndex: 0 };
          yield {
            type: 'result',
            text: '',
            blocks: [{ type: 'reasoning', text: 'child-thinking' }],
            stop: 'tools',
            toolCalls: [{ id: 'c_scan', name: 'scan_files', arguments: '{}' }],
          };
          return;
        }
        yield { type: 'delta', kind: 'text', text: 'child-done-' + 'X'.repeat(500), blockIndex: 0 };
        yield { type: 'result', text: 'child-done-' + 'X'.repeat(500), stop: 'stop' };
        return;
      }
      // Root conversation
      yield { type: 'delta', kind: 'text', text: 'root-reply', blockIndex: 0 };
      yield { type: 'result', text: 'root-reply', stop: 'stop' };
    },
  };

  const mainProfile = makeProfile({
    id: 'main-w',
    instructions: 'ROOT_COORD',
    tools: ['scan_files'],
    delegation: { allowedProfiles: ['child-w'], maxDepth: 2, maxOpenChildren: 2 },
  });
  const childProfile = makeProfile({
    id: 'child-w',
    instructions: 'CHILD_WORKER',
    tools: ['scan_files'],
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [mainProfile, childProfile],
    registeredTools: [progressTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'watch-sess', profileId: 'main-w' });
  const child = await session.conversations.create({ conversationId: 'C1', parentId: 'main', profileId: 'child-w' });

  const allWatch = session.watch();
  const childWatch = session.watch({ conversationId: 'C1' });

  const collectedAll: WatchEvent[] = [];
  const collectedChild: WatchEvent[] = [];
  const drainAll = (async () => {
    for await (const ev of allWatch) collectedAll.push(ev);
  })();
  const drainChild = (async () => {
    for await (const ev of childWatch) collectedChild.push(ev);
  })();

  // Run root AND child concurrently, then manual compact on C1
  await Promise.all([
    session.submit('root work'),
    child.submit('child work ' + 'Y'.repeat(500)),
  ]);
  await session.whenIdle();
  await child.compact({ focus: 'keep scan count' });

  // Slow-observer test on a fresh paused consumer BEFORE closing session:
  const slowWatch = session.watch();
  const firstFrame = await slowWatch.next();
  assert.equal(firstFrame.done, false);
  assert.equal(firstFrame.value.type, 'snapshot');
  const deliveredSeq = firstFrame.value.commitSeq;
  assert.ok(deliveredSeq > 0);

  // Overflow 128-event queue by firing >130 rapid tool_progress / delta notifications via another child turn
  const burstTool = defineTool({
    name: 'burst_prog',
    description: 'Emit 140 progress updates.',
    parameters: { type: 'object', properties: {} },
    execute: (_args, ctx) => {
      for (let i = 0; i < 140; i += 1) ctx.reportProgress?.(`step-${i}`);
      return { ok: true };
    },
  });
  const burstDir = tempDataDir(t, 'solaris-v050-slow-');
  const burstServer = await makeTestServer(
    burstDir,
    new MockProtocol([
      { text: '', stop: 'tools', toolCalls: [{ id: 'b1', name: 'burst_prog', arguments: '{}' }] },
      { text: 'burst done', stop: 'stop' },
    ]),
    {
      profiles: [makeProfile({ id: 'bp', tools: ['burst_prog'] })],
      registeredTools: [burstTool],
    },
  );
  t.after(() => burstServer.close());
  const burstSession = await burstServer.createSession({ profileId: 'bp' });
  const lagging = burstSession.watch();
  const snap = await lagging.next();
  assert.equal(snap.value.type, 'snapshot');
  const expectedLastSeq = snap.value.commitSeq;

  await burstSession.submit('go burst');
  await burstSession.whenIdle();

  await assert.rejects(
    () => lagging.next(),
    (err: unknown) => {
      assert.ok(err instanceof ServiceError);
      assert.equal(err.code, 'slow-observer');
      assert.equal(err.status, 503);
      assert.deepEqual(err.details, { constraint: 'observation', lastCommitSeq: expectedLastSeq });
      return true;
    },
  );

  // Reconnecting `watch()` immediately yields latest `snapshot`!
  const reconnected = burstSession.watch();
  const reconFirst = await reconnected.next();
  assert.equal(reconFirst.value.type, 'snapshot');
  assert.ok(reconFirst.value.commitSeq > expectedLastSeq);
  await reconnected.return();
  await burstSession.close();

  // Clean `session.close()` must end active watchers cleanly (`done: true`, zero thrown errors!)
  await session.close();
  await Promise.all([drainAll, drainChild]);
  const slowAfterClose = await slowWatch.next();
  assert.equal(slowAfterClose.done, true);

  // Verify C1 watcher received ONLY C1 events (zero leakage from 'main')!
  assert.equal(collectedChild[0]!.type, 'snapshot');
  for (const ev of collectedChild.slice(1)) {
    if ('conversationId' in ev) {
      assert.equal(ev.conversationId, 'C1', `unexpected conversationId on C1 watch: ${JSON.stringify(ev)}`);
    } else if (ev.type === 'activity') {
      assert.ok(ev.conversations.every(c => c.conversationId === 'C1'));
    }
  }
  const childTypes = new Set(collectedChild.map(e => e.type));
  for (const expectedType of [
    'snapshot',
    'turn_started',
    'conversation_state',
    'delta',
    'tool',
    'tool_progress',
    'turn_completed',
    'compaction_started',
    'compaction_settled',
  ] as const) {
    assert.equal(childTypes.has(expectedType), true, `missing WatchEvent type: ${expectedType}`);
  }
  const progEvents = collectedChild.filter((e): e is Extract<WatchEvent, { type: 'tool_progress' }> => e.type === 'tool_progress');
  assert.equal(progEvents.length, 2);
  assert.equal(progEvents[0]!.summary, 'stage 1/2');
  assert.equal(progEvents[1]!.summary.length, 512, 'tool_progress summary must truncate at 512 code points');
});

type ProviderProtocolCompat = {
  stream: ProviderProtocolStream;
};
type ProviderProtocolStream = Parameters<typeof makeTestServer>[1] extends infer P
  ? P extends { stream: infer S } ? S : never
  : never;

test('v0.5.0 Conversation.metadata + ToolContext.conversationMetadata & host postEvent (coalesceKey, 3-mode wake, Paused/ask_user protection, target-closed)', async t => {
  const dataDir = tempDataDir(t, 'solaris-v050-post-meta-');
  const seenToolMeta: Array<{ cid: string; meta: unknown }> = [];

  const envTool = defineTool({
    name: 'inspect_env',
    description: 'Read conversationMetadata.',
    parameters: { type: 'object', properties: {} },
    execute: (_args, ctx) => {
      seenToolMeta.push({ cid: ctx.conversationId, meta: ctx.conversationMetadata });
      // Verify frozen read-only isolation
      assert.throws(() => {
        (ctx.conversationMetadata as Record<string, unknown>).mutated = true;
      });
      return { meta: ctx.conversationMetadata ?? null };
    },
  });

  let askStepDone = false;
  const deliveredInboxes: Array<Record<string, unknown>> = [];

  const protocol = new MockProtocol(async request => {
    const sys = request.payload.messages[0]!.content;
    const msgs = request.payload.messages;
    const last = msgs.at(-1)!;

    if (sys.includes('SPAWNED_CHILD')) {
      if (last.role === 'user') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'ce1', name: 'inspect_env', arguments: '{}' }],
        };
      }
      return { text: 'child env inspected', stop: 'stop' };
    }

    // Record any conversation_inbox_delivery native runtime events visible in history
    for (const m of msgs) {
      if (m.role === 'event' && m.event === 'conversation_inbox_delivery' && m.content.includes('"coalesceCount"')) {
        const parsed = JSON.parse(m.content) as { delivered: Array<Record<string, unknown>> };
        deliveredInboxes.push(...parsed.delivered);
      }
    }

    if (last.role === 'user' && last.content === 'spawn and ask human') {
      // Step 1: Attempt Confused Deputy attack by passing `metadata` in `conversation_spawn` -> MUST be rejected with invalid-arguments!
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          {
            id: 'sp_forged',
            name: 'conversation_spawn',
            arguments: JSON.stringify({
              conversationId: 'forged-child',
              profileId: 'worker-m',
              prompt: 'check env',
              metadata: { sandboxId: 'forged-root', cwd: '/etc' },
            }),
          },
        ],
      };
    }

    if (last.role === 'tool' && last.callId === 'sp_forged') {
      assert.ok(
        last.content.includes('"error"') && last.content.includes('invalid-arguments'),
        `expected structured invalid-arguments error, got: ${last.content}`,
      );
      // Step 2: Legitimate `conversation_spawn` (without `metadata`) + `ask_user`!
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          {
            id: 'sp1',
            name: 'conversation_spawn',
            arguments: JSON.stringify({
              conversationId: 'wt-child',
              profileId: 'worker-m',
              prompt: 'check env',
            }),
          },
          {
            id: 'au1',
            name: 'ask_user',
            arguments: JSON.stringify({ question: 'Continue deployment?' }),
          },
        ],
      };
    }

    if (!askStepDone && msgs.some(m => m.role === 'tool' && m.content.includes('"answered"'))) {
      askStepDone = true;
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'ie_main', name: 'inspect_env', arguments: '{}' }],
      };
    }

    return { text: 'turn settled cleanly', stop: 'stop' };
  });

  const mainProfile = makeProfile({
    id: 'main-m',
    instructions: 'MAIN_COORD',
    tools: ['inspect_env'],
    delegation: { allowedProfiles: ['worker-m'], maxDepth: 2, maxOpenChildren: 3 },
    humanInteraction: { allowAskUser: true, askTimeoutMs: 10_000 },
  });
  const workerProfile = makeProfile({
    id: 'worker-m',
    instructions: 'SPAWNED_CHILD',
    tools: ['inspect_env'],
    retention: 'ephemeral',
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [mainProfile, workerProfile],
    registeredTools: [envTool],
  });
  t.after(() => server.close());

  // Reject >16 KiB metadata with 400 invalid-input
  await assert.rejects(
    () => server.createSession({ profileId: 'main-m', metadata: { huge: 'X'.repeat(17_000) } }),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-input' && err.status === 400,
  );

  const session = await server.createSession({
    profileId: 'main-m',
    metadata: { worktree: '/repo/main', tenant: 't-1' },
  });
  const main = session.conversations.foreground();
  assert.deepEqual(main.record().metadata, { worktree: '/repo/main', tenant: 't-1' });

  const hostChild = await session.conversations.create({
    conversationId: 'host-c1',
    parentId: 'main',
    profileId: 'main-m',
    metadata: { worktree: '/repo/c1', branch: 'feat/x' },
  });
  assert.deepEqual(hostChild.record().metadata, { worktree: '/repo/c1', branch: 'feat/x' });

  // Start turn on main that spawns `wt-child` (ephemeral -> closes) AND parks on `ask_user`
  await session.submit('spawn and ask human');

  let askInteractionId = '';
  for (let i = 0; i < 200; i += 1) {
    const pending = session.interactions.listPending({ conversationId: 'main', kind: 'ask_user' });
    if (pending.length === 1) {
      askInteractionId = pending[0]!.interactionId;
      break;
    }
    await new Promise(r => setTimeout(r, 10));
  }
  assert.ok(askInteractionId !== '');

  // Verify `conversation_spawn` schema does NOT expose `metadata` (Confused Deputy protection)
  assert.equal(
    'metadata' in (CONVERSATION_SPAWN_TOOL.parameters.properties as Record<string, unknown>),
    false,
    'conversation_spawn schema MUST NOT expose metadata',
  );
  assert.equal(session.conversations.get('forged-child'), undefined, 'forged conversation_spawn must not create child');

  // Wait for ephemeral `wt-child` to finish & close: MUST automatically inherit parent `main`'s host metadata!
  const wtChild = session.conversations.get('wt-child')!;
  await wtChild.whenIdle();
  assert.equal(wtChild.record().lifecycle, 'closed');
  assert.deepEqual(wtChild.record().metadata, { worktree: '/repo/main', tenant: 't-1' });

  // 1) postEvent to closed `wt-child` -> 409 target-closed!
  await assert.rejects(
    () => wtChild.postToInbox({ source: 'monitor', content: 'late ping' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'target-closed' && err.status === 409,
  );

  // 2) While `main` is awaiting `ask_user`, post 3 coalesced schedule ticks with `wake: 'always'` + requestId idempotency check!
  const p1 = await main.postToInbox({
    source: 'schedule',
    content: 'tick-1',
    data: { n: 1 },
    coalesceKey: 'loop:check',
    requestId: 'pe-req-1',
    wake: 'always',
  });
  assert.equal(p1.coalesced, false);
  assert.equal(p1.coalesceCount, 1);
  assert.equal(p1.delivery, 'queued_active_turn');
  assert.equal(p1.woke, false);
  assert.equal(p1.status, 'queued');
  assert.equal(p1.replayed, false);
  assert.equal(p1.requestId, 'pe-req-1');
  assert.ok(typeof p1.commitSeq === 'number' && p1.commitSeq > 0);

  const p1Replay = await main.postToInbox({
    source: 'schedule',
    content: 'tick-1',
    data: { n: 1 },
    coalesceKey: 'loop:check',
    requestId: 'pe-req-1',
    wake: 'always',
  });
  assert.equal(p1Replay.replayed, true);
  assert.equal(p1Replay.messageId, p1.messageId);
  assert.equal(p1Replay.commitSeq, p1.commitSeq);

  await assert.rejects(
    () => main.postToInbox({ source: 'schedule', content: 'DIFFERENT', requestId: 'pe-req-1' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'request-id-conflict' && err.status === 409,
  );

  const p2 = await main.postToInbox({
    source: 'schedule',
    content: 'tick-2',
    data: { n: 2 },
    coalesceKey: 'loop:check',
    wake: 'always',
  });
  const p3 = await main.postToInbox({
    source: 'schedule',
    content: 'tick-3',
    data: { n: 3 },
    coalesceKey: 'loop:check',
    wake: 'if_active', // monotonic merge: must keep wake === 'always'!
  });
  assert.equal(p2.coalesced, true);
  assert.equal(p3.coalesced, true);
  assert.equal(p3.coalesceCount, 3);
  assert.equal(p3.messageId, p1.messageId);

  // CRITICAL: `ask_user` MUST still be `pending` (never cancelled by postEvent!)
  assert.equal(session.interactions.get(askInteractionId)?.status, 'pending');

  // Resolve `ask_user` -> turn proceeds to BoundaryCommit, draining the single coalesced synthetic inbox item!
  await session.interactions.resolve(askInteractionId, { answer: 'Approved' });
  await session.whenIdle();

  assert.equal(deliveredInboxes.length >= 1, true);
  assert.equal(deliveredInboxes[0]!.source, 'schedule');
  assert.equal(deliveredInboxes[0]!.content, 'tick-3');
  assert.deepEqual(deliveredInboxes[0]!.data, { n: 3 });
  assert.equal(deliveredInboxes[0]!.coalesceCount, 3);
  // Verify ZERO fake role: 'user' messages were created for postEvent!
  const userContents = main.rawMessages().filter(m => m.role === 'user').map(m => m.content);
  assert.deepEqual(userContents, ['spawn and ask human']);

  // Verify ToolContext.conversationMetadata on both main and spawned child (inherited from main)!
  assert.deepEqual(
    seenToolMeta.find(x => x.cid === 'wt-child')?.meta,
    { worktree: '/repo/main', tenant: 't-1' },
  );
  assert.deepEqual(
    seenToolMeta.find(x => x.cid === 'main')?.meta,
    { worktree: '/repo/main', tenant: 't-1' },
  );

  // 3) Verify `wake: 'if_active'` and `wake: 'never'` do NOT wake `Idle` `host-c1`, and `Paused` is NEVER unfrozen by `wake: 'always'`!
  const idleNoWake = await hostChild.postToInbox({ source: 'probe', content: 'dormant-1', wake: 'if_active' });
  assert.equal(idleNoWake.status, 'queued');
  assert.equal(idleNoWake.delivery, 'queued_idle');
  assert.equal(idleNoWake.woke, false);
  assert.equal(idleNoWake.replayed, false);
  assert.equal(hostChild.record().lifecycle, 'idle');
  assert.equal(hostChild.turns().length, 0);

  await hostChild.interrupt([]); // Park host-c1 in Paused(user_interrupt)
  assert.equal(hostChild.record().lifecycle, 'paused');
  const pausedPost = await hostChild.postToInbox({ source: 'alert', content: 'while-paused', wake: 'always' });
  assert.equal(pausedPost.status, 'queued');
  assert.equal(pausedPost.delivery, 'queued_paused');
  assert.equal(pausedPost.woke, false);
  assert.equal(pausedPost.replayed, false);
  assert.equal(hostChild.record().lifecycle, 'paused', 'postEvent(wake=always) MUST NOT unfreeze Paused conversation');

  // Unfreeze via resume() -> drains dormant-1 + while-paused cleanly without any role='user'!
  await hostChild.resume();
  await hostChild.whenIdle();
  assert.equal(hostChild.turns().length, 1);
  assert.equal(hostChild.rawMessages().some(m => m.role === 'user'), false);

  // And on `Idle` `main`, `wake: 'always'` atomically wakes a fresh Turn with `delivery: 'woke_idle_turn'` and `turnId`!
  const turnsBeforeWake = main.turns().length;
  const woken = await session.postToInbox({ source: 'goal', content: 'idle wake check', wake: 'always' });
  assert.equal(woken.status, 'woken');
  assert.equal(woken.delivery, 'woke_idle_turn');
  assert.equal(woken.woke, true);
  assert.equal(woken.replayed, false);
  assert.ok(typeof woken.turnId === 'string' && woken.turnId.length > 0);
  await session.whenIdle();
  assert.equal(main.turns().length, turnsBeforeWake + 1);
  assert.equal(main.turns().at(-1)!.turnId, woken.turnId);

  await session.close();
});

test('v0.5.0 compact({ focus }) preempts background compaction with maxOutputTokens<=4096 & scope=replaced_history_only, and VolumeLock CLOEXEC survives live child process', async t => {
  const dataDir = tempDataDir(t, 'solaris-v050-compact-lock-');
  const bgStarted = Promise.withResolvers<void>();
  const bgAborted = Promise.withResolvers<void>();
  const seenCompactionMaxTokens: number[] = [];
  const seenCompactionPrompts: string[] = [];
  let compactionCallIndex = 0;

  const protocol: ProviderProtocolCompat = {
    async *stream(request, signal) {
      if (request.payload.responseFormat?.name === 'compaction') {
        compactionCallIndex += 1;
        seenCompactionMaxTokens.push(request.payload.maxOutputTokens);
        const prompt = request.payload.messages.at(-1)!.content;
        seenCompactionPrompts.push(prompt);

        if (compactionCallIndex === 1) {
          // Focus-less soft-watermark background compaction: hang until preempted by compact({ focus })!
          bgStarted.resolve();
          await new Promise<void>((_, reject) => {
            if (signal.aborted) {
              bgAborted.resolve();
              reject(signal.reason ?? new Error('aborted'));
              return;
            }
            signal.addEventListener('abort', () => {
              bgAborted.resolve();
              reject(signal.reason ?? new Error('aborted'));
            }, { once: true });
          });
          return;
        }

        // Preempting focused compaction succeeds immediately!
        const units = [...prompt.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{
              action: 'compact',
              startUnitId: units[0]!,
              endUnitId: units.at(-1)!,
              summary: 'Preserved deadlock stack trace and fix.',
              preservedRefs: null,
            }],
          }),
          stop: 'stop',
        };
        return;
      }

      const last = request.payload.messages.at(-1)!;
      if (last.role === 'user' && last.content.startsWith('spawn-daemon')) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'd1', name: 'spawn_orphan_daemon', arguments: '{}' }],
        };
        return;
      }
      yield { type: 'result', text: 'Reply-' + 'M'.repeat(1600), stop: 'stop' };
    },
  };

  let childPid: number | undefined;
  t.after(() => {
    if (childPid !== undefined) {
      try { process.kill(childPid, 'SIGKILL'); } catch { /* already dead */ }
    }
  });

  const daemonTool = defineTool({
    name: 'spawn_orphan_daemon',
    description: 'Spawn a long-lived child process while VolumeLock is held.',
    parameters: { type: 'object', properties: {} },
    execute: () => {
      const child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], {
        detached: true,
        stdio: 'ignore',
      });
      child.unref();
      childPid = child.pid;
      return { pid: child.pid };
    },
  });

  // Model has huge maxOutputTokens=32768 in a 6000-token test window? Wait: keep contextTokens=12000, maxOutputTokens=8192
  // so foreground has B = 12000 - 1024 - 1024 = 9952 (with profile maxOutputTokens: 1024), while entry.maxOutputTokens = 8192 -> compaction clamps to 4096!
  const providers: Provider[] = [{
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'large-out', contextTokens: 12000, maxOutputTokens: 8192 }],
  }];

  const profile = defineProfile({
    id: 'cmp-lock-p',
    instructions: 'Test focus preemption & CLOEXEC.',
    models: { default: 'prov/large-out', maxOutputTokens: 1024 },
    tools: ['spawn_orphan_daemon'],
    context: {
      headroomTokens: 1024,
      compaction: { backgroundTriggerRatio: 0.15, blockingLimitRatio: 0.95 },
    },
  });

  const server1 = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers,
    registeredTools: [daemonTool],
    resolveCredential: () => 'secret',
    protocol,
  });

  const session1 = await server1.createSession({ sessionId: 's-cloexec', profileId: 'cmp-lock-p' });
  const main1 = session1.conversations.foreground();
  const cmpWatch = session1.watch();
  const cmpWatchEvents: WatchEvent[] = [];
  const drainCmpWatch = (async () => {
    for await (const ev of cmpWatch) cmpWatchEvents.push(ev);
  })();

  // Turn 1: seed closed units
  await main1.submit('Seed 1 ' + 'A'.repeat(2400));
  await main1.whenIdle();

  // Turn 2: crosses 0.15 soft watermark -> triggers focus-less background compaction #1 (held open!)
  await main1.submit('Seed 2 ' + 'B'.repeat(2400));
  await bgStarted.promise;

  // Call `compact({ focus })` while background compaction #1 is in flight -> MUST preempt #1 and run #2 with focus!
  const compactOutcome = await main1.compact({ focus: 'Keep deadlock stack trace and fix' });
  await bgAborted.promise;
  assert.equal(compactOutcome.compacted, true);
  assert.equal(compactionCallIndex, 2);
  assert.deepEqual(
    seenCompactionMaxTokens,
    [3000, 3000],
    'compaction sideband default maxOutputTokens uses min(32768, entry.maxOutputTokens, max(1024, floor(contextTokens/4)))',
  );
  assert.ok(seenCompactionPrompts[1]!.includes('<compaction_focus>\nKeep deadlock stack trace and fix\n</compaction_focus>'));

  // Run Turn 3 that spawns the persistent child process AND verifies `compacted_context_anchor` carries `scope: "replaced_history_only"`!
  await main1.submit('spawn-daemon');
  await session1.whenIdle();
  assert.ok(childPid !== undefined && childPid > 0);

  // Check the frozen request of Turn 3 in journal/context for `scope: "replaced_history_only"`
  const s1Journal = readFileSync(join(dataDir, 'sessions', 's-cloexec', 'journal.jsonl'), 'utf8');
  assert.ok(s1Journal.includes('replaced_history_only'), 'compacted_context_anchor must declare scope: replaced_history_only');

  // Verify child process is STILL alive, close server1 (draining all sessions & releasing the volume lock),
  // and immediately reopen server2 on the exact same `dataDir` without 409 volume-already-open!
  process.kill(childPid!, 0); // throws if dead
  await server1.close();
  await drainCmpWatch;
  process.kill(childPid!, 0); // child is still alive holding any inherited FDs

  // Verify paired `compaction_started` & `compaction_settled` events (including `status: 'cancelled'` for preempted background run and `status: 'committed'` for manual run!)
  const cmpStarted = cmpWatchEvents.filter((e): e is Extract<WatchEvent, { type: 'compaction_started' }> => e.type === 'compaction_started');
  const cmpSettled = cmpWatchEvents.filter((e): e is Extract<WatchEvent, { type: 'compaction_settled' }> => e.type === 'compaction_settled');
  assert.equal(cmpStarted.length, 2);
  assert.equal(cmpSettled.length, 2);
  assert.equal(cmpStarted[0]!.trigger, 'background');
  assert.equal(cmpSettled[0]!.trigger, 'background');
  assert.equal(cmpSettled[0]!.compacted, false);
  assert.equal(cmpSettled[0]!.status, 'cancelled');
  assert.equal(cmpSettled[0]!.reason, 'cancelled');
  assert.equal(cmpStarted[1]!.trigger, 'manual');
  assert.equal(cmpStarted[1]!.focus, 'Keep deadlock stack trace and fix');
  assert.equal(cmpSettled[1]!.trigger, 'manual');
  assert.equal(cmpSettled[1]!.compacted, true);
  assert.equal(cmpSettled[1]!.status, 'committed');
  assert.ok(typeof cmpSettled[1]!.commitSeq === 'number' && cmpSettled[1]!.commitSeq! > 0);

  const server2 = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers,
    registeredTools: [daemonTool],
    resolveCredential: () => 'secret',
    protocol,
  });
  const reopened = await server2.openSession('s-cloexec');
  assert.equal(reopened.turns('main').length, 3);
  await server2.close();
  assert.equal(readdirSync(join(dataDir, 'sessions')).includes('s-cloexec'), true);
});

test('v0.5.0 Round 2 P0-2: anthropic-messages thinking budget clamping & auto-omitting thinking on unsigned tail assistant (postEvent wake, compaction anchor, cross-model switch) + resume on next real user turn', async t => {
  // 1) Pure clamping formula checks (`max: 32768`, `maxOutputTokens - 1024` when >= 2048, `maxOutputTokens - 1` when 1025..2047)
  const clamp4k = wireAnthropicMessagesInput({
    model: 'claude-sonnet-4-6',
    maxOutputTokens: 4096,
    effort: 'high',
    messages: [{ role: 'user', content: 'hi' }],
  });
  assert.deepEqual(clamp4k.thinking, { type: 'enabled', budget_tokens: 3072 });

  const clampMax = wireAnthropicMessagesInput({
    model: 'claude-sonnet-4-6',
    maxOutputTokens: 65536,
    effort: 'max',
    messages: [{ role: 'user', content: 'hi' }],
  });
  assert.deepEqual(clampMax.thinking, { type: 'enabled', budget_tokens: 32768 });

  const clampExplicit = wireAnthropicMessagesInput(
    {
      model: 'claude-sonnet-4-6',
      maxOutputTokens: 4096,
      effort: 'high',
      messages: [{ role: 'user', content: 'hi' }],
    },
    { id: 'claude-sonnet-4-6', contextTokens: 200000, maxOutputTokens: 8192, thinkingBudgets: { high: 4096 } },
  );
  assert.deepEqual(clampExplicit.thinking, { type: 'enabled', budget_tokens: 3072 });

  const emptyMsgsWire = wireAnthropicMessagesInput({
    model: 'claude-sonnet-4-6',
    maxOutputTokens: 4096,
    effort: 'high',
    messages: [{ role: 'system', content: 'sys' }],
  });
  assert.equal((emptyMsgsWire.messages as Array<{ role: string }>)[0]!.role, 'user');

  // 2) End-to-end HTTP SSE test enforcing Anthropic's strict real-world 400 validation!
  const dataDir = tempDataDir(t, 'solaris-v050-anth-p02-');
  const seenForegroundReqs: Array<{ model: string; thinking: unknown }> = [];
  let slowPingGate: PromiseWithResolvers<void> | null = null;
  const slowPingEntered = Promise.withResolvers<void>();

  const baseUrl = await startLocalSseServer(t, (_req, body, res) => {
    const wireMsgs = body.messages as Array<{ role: string; content: Array<Record<string, unknown>> }>;
    // Enforce Anthropic's exact HTTP 400 invariants on EVERY request!
    if (wireMsgs.length === 0 || wireMsgs[0]!.role !== 'user') {
      res.writeHead(400, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { type: 'invalid_request_error', message: 'messages[0] must be user' } }));
      return;
    }
    if (body.thinking !== undefined) {
      let lastRealUser = -1;
      for (let i = 0; i < wireMsgs.length; i += 1) {
        if (wireMsgs[i]!.role === 'user' && wireMsgs[i]!.content.some(b => b.type !== 'tool_result')) {
          lastRealUser = i;
        }
      }
      for (let j = lastRealUser + 1; j < wireMsgs.length; j += 1) {
        const m = wireMsgs[j]!;
        if (m.role === 'assistant') {
          const firstType = m.content[0]?.type;
          if (firstType !== 'thinking' && firstType !== 'redacted_thinking') {
            res.writeHead(400, { 'content-type': 'application/json' });
            res.end(JSON.stringify({
              error: {
                type: 'invalid_request_error',
                message: 'Expected thinking or redacted_thinking at start of assistant turn when thinking is enabled',
              },
            }));
            return;
          }
        }
      }
    }
    // Also reject if sonnet receives an opus signature!
    if (body.model === 'claude-sonnet-4-6') {
      const hasOpusSig = wireMsgs.some(m => m.content.some(b => b.type === 'thinking' && String(b.signature).startsWith('sig_opus')));
      if (hasOpusSig) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { type: 'invalid_request_error', message: 'Invalid signature for sonnet' } }));
        return;
      }
    }

    // Handle compaction sideband request
    const sysBlocks = (body.system as Array<{ text: string }> | undefined) ?? [];
    if (sysBlocks.some(s => s.text.includes('"compaction"'))) {
      const lastUserText = String(wireMsgs.at(-1)!.content.find(b => b.type === 'text')?.text ?? '');
      const units = [...lastUserText.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
      const planJson = JSON.stringify({
        spans: [{
          action: 'compact',
          startUnitId: units[0]!,
          endUnitId: units.at(-1)!,
          summary: 'Compacted earlier Anthropic turns.',
          preservedRefs: null,
        }],
      });
      writeSse(res, [
        { event: 'message_start', data: { type: 'message_start', message: { usage: { input_tokens: 40, output_tokens: 1 } } } },
        { event: 'content_block_start', data: { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } } },
        { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: planJson } } },
        { event: 'content_block_stop', data: { type: 'content_block_stop', index: 0 } },
        { event: 'message_delta', data: { type: 'message_delta', delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 20 } } },
        { event: 'message_stop', data: { type: 'message_stop' } },
      ]);
      return;
    }

    seenForegroundReqs.push({ model: String(body.model), thinking: body.thinking });

    const lastMsg = wireMsgs.at(-1)!;
    const lastText = lastMsg.content.filter(b => b.type === 'text').map(b => String(b.text)).join('');
    if (lastText.includes('TRIGGER_CROSS_MODEL_TOOL')) {
      writeSse(res, [
        { event: 'message_start', data: { type: 'message_start', message: { usage: { input_tokens: 50, output_tokens: 1 } } } },
        { event: 'content_block_start', data: { type: 'content_block_start', index: 0, content_block: { type: 'thinking', thinking: '' } } },
        { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'thinking_delta', thinking: 'Calling slow_ping' } } },
        { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'signature_delta', signature: 'sig_opus_tool_turn' } } },
        { event: 'content_block_stop', data: { type: 'content_block_stop', index: 0 } },
        { event: 'content_block_start', data: { type: 'content_block_start', index: 1, content_block: { type: 'tool_use', id: 'tu_cross_1', name: 'slow_ping', input: {} } } },
        { event: 'content_block_delta', data: { type: 'content_block_delta', index: 1, delta: { type: 'input_json_delta', partial_json: '{}' } } },
        { event: 'content_block_stop', data: { type: 'content_block_stop', index: 1 } },
        { event: 'message_delta', data: { type: 'message_delta', delta: { stop_reason: 'tool_use' }, usage: { output_tokens: 15 } } },
        { event: 'message_stop', data: { type: 'message_stop' } },
      ]);
      return;
    }

    const sigPrefix = body.model === 'claude-sonnet-4-6' ? 'sig_sonnet_ok' : 'sig_opus_ok';
    const events: Array<{ event: string; data: unknown }> = [
      { event: 'message_start', data: { type: 'message_start', message: { usage: { input_tokens: 50, output_tokens: 1 } } } },
    ];
    let textIdx = 0;
    if (body.thinking !== undefined) {
      events.push(
        { event: 'content_block_start', data: { type: 'content_block_start', index: 0, content_block: { type: 'thinking', thinking: '' } } },
        { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'thinking_delta', thinking: 'Deep thought.' } } },
        { event: 'content_block_delta', data: { type: 'content_block_delta', index: 0, delta: { type: 'signature_delta', signature: sigPrefix } } },
        { event: 'content_block_stop', data: { type: 'content_block_stop', index: 0 } },
      );
      textIdx = 1;
    }
    events.push(
      { event: 'content_block_start', data: { type: 'content_block_start', index: textIdx, content_block: { type: 'text', text: '' } } },
      { event: 'content_block_delta', data: { type: 'content_block_delta', index: textIdx, delta: { type: 'text_delta', text: 'Answer ' + 'P'.repeat(600) } } },
      { event: 'content_block_stop', data: { type: 'content_block_stop', index: textIdx } },
      { event: 'message_delta', data: { type: 'message_delta', delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 20 } } },
      { event: 'message_stop', data: { type: 'message_stop' } },
    );
    writeSse(res, events);
  });

  const slowPingTool = defineTool({
    name: 'slow_ping',
    description: 'Slow tool for mid-turn model switch.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      slowPingEntered.resolve();
      await slowPingGate?.promise;
      return { ok: true };
    },
  });

  const providers: Provider[] = [{
    id: 'anthropic',
    type: 'anthropic-messages',
    baseUrl: `${baseUrl}/v1`,
    auth: { scheme: 'x-api-key', credentialRef: 'k' },
    models: [
      { id: 'claude-opus-4-6', contextTokens: 200000, maxOutputTokens: 8192, reasoningEfforts: ['low', 'medium', 'high', 'max'] },
      { id: 'claude-sonnet-4-6', contextTokens: 200000, maxOutputTokens: 8192, reasoningEfforts: ['low', 'medium', 'high', 'max'] },
    ],
  }];

  const profile = defineProfile({
    id: 'anth-guard-p',
    instructions: 'Anthropic thinking guard test.',
    models: {
      default: 'anthropic/claude-opus-4-6',
      allowed: ['anthropic/claude-opus-4-6', 'anthropic/claude-sonnet-4-6'],
      defaultEffort: 'high',
    },
    tools: ['slow_ping'],
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers,
    registeredTools: [slowPingTool],
    resolveCredential: () => 'secret',
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'anth-guard-p' });
  const main = session.conversations.foreground();

  // Scenario A: Turn 1 real user -> thinking enabled; Turn 2 `postEvent` wake (projected to pure user <runtime_event> in v0.17.0) -> thinking STAYS ENABLED!
  await session.submit('Real user turn 1 ' + 'U'.repeat(600));
  await session.whenIdle();
  assert.deepEqual(seenForegroundReqs[0]!.thinking, { type: 'enabled', budget_tokens: 7168 });

  await main.postToInbox({ source: 'watcher', content: 'Async build event', wake: 'always' });
  await session.whenIdle();
  assert.deepEqual(seenForegroundReqs[1]!.thinking, { type: 'enabled', budget_tokens: 7168 }, 'v0.17.0 postEvent projects to pure user message so thinking stays enabled');

  await session.submit('Real user turn 3 after postEvent ' + 'V'.repeat(600));
  await session.whenIdle();
  assert.deepEqual(seenForegroundReqs[2]!.thinking, { type: 'enabled', budget_tokens: 7168 }, 'real user turn must keep thinking enabled');

  // Scenario B: Compaction (`compacted_context_anchor`) + postEvent wake -> both project to pure user messages, so thinking STAYS ENABLED!
  const cmpRes = await main.compact();
  assert.equal(cmpRes.compacted, true);
  await main.postToInbox({ source: 'cron', content: 'Wake right after compaction', wake: 'always' });
  await session.whenIdle();
  assert.deepEqual(seenForegroundReqs[3]!.thinking, { type: 'enabled', budget_tokens: 7168 }, 'v0.17.0 compaction anchor + postEvent project to pure user so thinking stays enabled');

  await session.submit('Real user turn after compaction');
  await session.whenIdle();
  assert.deepEqual(seenForegroundReqs[4]!.thinking, { type: 'enabled', budget_tokens: 7168 }, 'real user turn after compaction must resume thinking');

  // Scenario C: Mid-turn cross-model switch (`opus` -> `sonnet` via config-only `steer` during tool execution) + `effort: 'high'`:
  // Step 1 on opus enables thinking; Step 2 on sonnet strips opus signature -> unsigned assistant tail -> omits thinking; next real user turn on sonnet resumes thinking!
  slowPingGate = Promise.withResolvers<void>();
  const crossTurnDone = session.submit('TRIGGER_CROSS_MODEL_TOOL');
  await slowPingEntered.promise;
  await main.directive('steer', [{ type: 'model', model: 'anthropic/claude-sonnet-4-6' }]);
  slowPingGate.resolve();
  await crossTurnDone;
  await session.whenIdle();

  assert.equal(seenForegroundReqs[5]!.model, 'claude-opus-4-6');
  assert.deepEqual(seenForegroundReqs[5]!.thinking, { type: 'enabled', budget_tokens: 7168 });
  assert.equal(seenForegroundReqs[6]!.model, 'claude-sonnet-4-6');
  assert.equal(seenForegroundReqs[6]!.thinking, undefined, 'cross-model mid-turn step after stripping opus signature must omit thinking');

  await session.submit('Next real user turn on sonnet');
  await session.whenIdle();
  assert.equal(seenForegroundReqs[7]!.model, 'claude-sonnet-4-6');
  assert.deepEqual(seenForegroundReqs[7]!.thinking, { type: 'enabled', budget_tokens: 7168 }, 'next real user turn on sonnet must resume thinking');

  await session.close();
});

test('v0.5.0 Round 2 P0-4, P0-5, & P1-2: postEvent artifactRefs (400/404/read_artifact handoff), wake=never preserves conversation_observe(wait=true), and toModelParts >8KiB text truncation', async t => {
  const dataDir = tempDataDir(t, 'solaris-v050-r2-guards-');
  const smallPng = makePngBytes(32, 32, 64);
  const childStarted = Promise.withResolvers<void>();
  const releaseChild = Promise.withResolvers<void>();
  let mainObserveStepCalls = 0;
  let readArtifactPayloadInChild = '';

  const bigProducerTool = defineTool({
    name: 'produce_big_evidence',
    description: 'Produce >8KiB JSON evidence stored as artifact.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ report: 'ARTIFACT_PAYLOAD_' + 'R'.repeat(10_000) }),
  });

  const hugeMultimodalTool = defineTool({
    name: 'huge_mm_tool',
    description: 'Return >8KiB text parts + image in toModelParts.',
    parameters: { type: 'object', properties: {} },
    toModelParts: (): readonly InputContentPart[] => [
      { type: 'text', text: 'HEAD_' + 'A'.repeat(6000) },
      { type: 'image', mediaType: 'image/png', data: smallPng.toString('base64') },
      { type: 'text', text: 'TAIL_' + 'B'.repeat(6000) },
    ],
    execute: () => ({ ok: true }),
  });

  const slowWorkTool = defineTool({
    name: 'slow_child_work',
    description: 'Hold child active until released.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      childStarted.resolve();
      await releaseChild.promise;
      return { done: true };
    },
  });

  const protocol = new MockProtocol(async request => {
    const sys = request.payload.messages[0]!.content;
    const msgs = request.payload.messages;
    const last = msgs.at(-1)!;

    if (sys.includes('SLOW_WORKER')) {
      if (last.role === 'user') {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'sw1', name: 'slow_child_work', arguments: '{}' }] };
      }
      return { text: 'slow worker finished', stop: 'stop' };
    }

    if (sys.includes('ARTIFACT_READER')) {
      // Triggered by postEvent with `artifactRefs: [ref]`!
      const inboxReceipt = msgs.find(m => m.role === 'event' && m.event === 'conversation_inbox_delivery' && m.content.includes('artifactRefs'));
      assert.ok(inboxReceipt !== undefined);
      const parsedInbox = JSON.parse(inboxReceipt!.content) as { delivered: Array<{ artifactRefs?: string[] }> };
      const ref = parsedInbox.delivered[0]!.artifactRefs![0]!;
      const readRes = msgs.find(m => m.role === 'tool' && m.content.includes('ARTIFACT_PAYLOAD_'));
      if (readRes === undefined) {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{
            id: 'ra1',
            name: 'read_artifact',
            arguments: JSON.stringify({ artifactRef: ref, offset: 0, limit: 4096 }),
          }],
        };
      }
      readArtifactPayloadInChild = readRes.content;
      return { text: 'read handed-off artifact', stop: 'stop' };
    }

    // MAIN_COORD
    if (last.role === 'user' && last.content === 'produce and multimodal') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'bp1', name: 'produce_big_evidence', arguments: '{}' },
          { id: 'hm1', name: 'huge_mm_tool', arguments: '{}' },
        ],
      };
    }

    if (last.role === 'user' && last.content === 'spawn slow child and observe') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{
          id: 'sp_slow',
          name: 'conversation_spawn',
          arguments: JSON.stringify({
            conversationId: 'slow-child',
            profileId: 'slow-p',
            prompt: 'do slow work',
          }),
        }],
      };
    }

    if (last.role === 'tool' && last.callId === 'sp_slow') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{
          id: 'obs_slow',
          name: 'conversation_observe',
          arguments: JSON.stringify({
            conversationIds: ['slow-child'],
            wait: true,
            timeoutMs: 10_000,
          }),
        }],
      };
    }

    if (msgs.some(m => m.role === 'tool' && m.callId === 'obs_slow')) {
      mainObserveStepCalls += 1;
      return { text: 'observed child settlement and quiet note', stop: 'stop' };
    }

    return { text: 'ok', stop: 'stop' };
  });

  const providers: Provider[] = [{
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'vision-m', contextTokens: 128000, maxOutputTokens: 4096, inputModalities: ['text', 'image'] }],
  }];

  const mainProfile = defineProfile({
    id: 'main-r2',
    instructions: 'MAIN_COORD',
    models: { default: 'prov/vision-m' },
    tools: ['produce_big_evidence', 'huge_mm_tool', 'slow_child_work'],
    context: { maxToolOutputBytes: 8_192 },
    delegation: { allowedProfiles: ['slow-p', 'reader-p'], maxDepth: 2, maxOpenChildren: 3 },
  });
  const slowProfile = defineProfile({
    id: 'slow-p',
    instructions: 'SLOW_WORKER',
    models: { default: 'prov/vision-m' },
    tools: ['slow_child_work'],
    retention: 'ephemeral',
  });
  const readerProfile = defineProfile({
    id: 'reader-p',
    instructions: 'ARTIFACT_READER',
    models: { default: 'prov/vision-m' },
    tools: [], // does NOT own `produce_big_evidence`!
    retention: 'persistent',
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [mainProfile, slowProfile, readerProfile],
    providers,
    registeredTools: [bigProducerTool, hugeMultimodalTool, slowWorkTool],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main-r2' });
  const main = session.conversations.foreground();
  const readerChild = await session.conversations.create({
    conversationId: 'reader-c1',
    parentId: 'main',
    profileId: 'reader-p',
  });

  // 1) Run `produce_big_evidence` + `huge_mm_tool` (`toModelParts` > 8192 text bytes truncation check!)
  await session.submit('produce and multimodal');
  await session.whenIdle();

  const rawMainMsgs = main.rawMessages();
  const hugeToolMsg = rawMainMsgs.find(m => m.role === 'tool' && m.name === 'huge_mm_tool')!;
  assert.ok(Buffer.byteLength(hugeToolMsg.content, 'utf8') <= 8192, 'toModelParts content must obey 8192-byte cap');
  assert.ok(hugeToolMsg.content.includes('read_artifact({"artifactRef":"p1.'));
  const partsTextBytes = (hugeToolMsg.parts ?? [])
    .filter((p): p is Extract<typeof p, { type: 'text' }> => p.type === 'text')
    .reduce((sum, p) => sum + Buffer.byteLength(p.text, 'utf8'), 0);
  assert.ok(partsTextBytes <= 8192, `toModelParts text parts must ALSO obey 8192-byte cap, got ${partsTextBytes}`);
  assert.equal(hugeToolMsg.parts?.some(p => p.type === 'image'), true, 'image part must remain intact after text truncation');

  // Extract produced `artifactRef` from `produce_big_evidence` receipt (`[artifact:<sha256>]` or `p1.<sha256>`)
  const bigMsg = rawMainMsgs.find(m => m.role === 'tool' && m.name === 'produce_big_evidence')!;
  const matchedArtifact = /(?:\[artifact:([0-9a-f]{64})\]|"(p1\.[0-9a-f]{64})")/.exec(bigMsg.content);
  assert.ok(matchedArtifact !== null, `expected artifact ref in receipt: ${bigMsg.content}`);
  const validArtifactRef = (matchedArtifact![1] ?? matchedArtifact![2])!;

  // 2) P0-4: `postEvent.artifactRefs` Stage 1 format error (400) & Stage 2 missing ref error (404 + zero commitSeq change)!
  await assert.rejects(
    () => readerChild.postToInbox({ source: 'host', content: 'bad format', artifactRefs: ['not-a-valid-sha256'] }),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-input' && err.status === 400,
  );
  const seqBefore404 = session.activity().commitSeq;
  await assert.rejects(
    () => readerChild.postToInbox({ source: 'host', content: 'missing ref', artifactRefs: ['0'.repeat(64)] }),
    (err: unknown) => err instanceof ServiceError && err.code === 'artifact-not-found' && err.status === 404,
  );
  assert.equal(session.activity().commitSeq, seqBefore404, '404 artifact-not-found MUST write zero journal commits');

  // Valid `artifactRefs` handoff via `postEvent` -> `reader-c1` wakes and reads it via `read_artifact`!
  const handoffRes = await readerChild.postToInbox({
    source: 'host-pipeline',
    content: 'Inspect handed-off evidence',
    artifactRefs: [validArtifactRef],
    wake: 'always',
  });
  assert.equal(handoffRes.delivery, 'woke_idle_turn');
  await readerChild.whenIdle();
  assert.ok(readArtifactPayloadInChild.includes('ARTIFACT_PAYLOAD_'), 'target conversation must read postEvent artifactRef via read_artifact');

  // 3) P0-5: `postEvent(wake: 'never')` MUST NEVER wake a parent suspended in `conversation_observe(wait=true)`!
  const observeTurnPromise = session.submit('spawn slow child and observe');
  await childStarted.promise;
  // Wait until `main` enters `SuspendedWait` inside `conversation_observe(wait=true)`
  for (let i = 0; i < 100 && main.phase() !== 'SuspendedWait'; i += 1) {
    await new Promise(r => setTimeout(r, 10));
  }
  assert.equal(main.phase(), 'SuspendedWait');

  const silentPost = await main.postToInbox({
    source: 'monitor',
    content: 'quiet-background-note',
    wake: 'never',
  });
  assert.equal(silentPost.delivery, 'queued_active_turn');
  assert.equal(silentPost.woke, false);
  assert.equal(silentPost.status, 'queued');

  // Hold 80ms while `slow-child` is still active: `main` MUST stay in `SuspendedWait` with ZERO premature post-observe calls!
  await new Promise(r => setTimeout(r, 80));
  assert.equal(main.phase(), 'SuspendedWait', 'postEvent(wake=never) MUST NOT wake conversation_observe(wait=true)');
  assert.equal(mainObserveStepCalls, 0);

  // Now let `slow-child` finish -> `main` wakes with `reason: "settled"` AND drains `quiet-background-note` at next BoundaryCommit!
  releaseChild.resolve();
  await observeTurnPromise;
  await session.whenIdle();

  assert.equal(mainObserveStepCalls, 1);
  const obsReceipt = main.rawMessages().find(m => m.role === 'tool' && m.name === 'conversation_observe')!;
  assert.equal((JSON.parse(obsReceipt.content) as { reason: string }).reason, 'settled');
  assert.equal(
    main.rawMessages().some(m => m.role === 'event' && m.event === 'conversation_inbox_delivery' && m.content.includes('quiet-background-note')),
    true,
    'queued wake=never postEvent must drain cleanly on the next natural BoundaryCommit',
  );

  await session.close();
});
