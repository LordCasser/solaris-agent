/** v0.11.1 comprehensive unit & real local HTTP SSE integration tests:
 *  - `ContentBlock(type: 'reasoning')` allowlist (`reasoningFormat`, `reasoningSummary`) in storage & attempt validation (`SESSION_SCHEMA_VERSION = 6`)
 *  - L4 (`providerRequest`) & L2 (`openaiResponses`, `anthropicMessages`) cross-model / cross-gateway origin stripping
 *  - Lossless `openai-responses` inbound/outbound `reasoning_text` (`content`) & mixed `summary`+`content` & `response.completed` fallback
 *  - Official OpenAI `summary_text` + `encrypted_content` round-trip unchanged + D2 (`include: ['reasoning.encrypted_content']` & `effort: 'none'`)
 *  - Layer 7 (`task_board_notice`, `tool_changes_notice`) stripping & folding onto trailing `user` message (both merge & append after `function_call_output`)
 *  - Non-Layer-7 `synthetic: true` tool pairs projected into structured `user` items (ZERO undeclared `function_call`, ZERO fake `reasoning`, journal intact)
 *  - D5 (`tools: []` omits `tool_choice`, `toolChoice: 'none'` rejects `function_call`) & D8 (`foldToolHistoryToPlainText` zero orphaned reasoning) */
import assert from 'node:assert/strict';
import { createServer as createHttpServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import {
  ModelError,
  SESSION_SCHEMA_VERSION,
  ServiceError,
  createAgentServer,
  defineProfile,
  defineTool,
  type ContentBlock,
  type Provider,
} from '../src/index.js';
import { wireAnthropicMessagesInput } from '../src/llm/anthropicMessages.js';
import { succeededAttempt } from '../src/llm/attempt.js';
import { openaiResponses, streamOpenaiResponses, wireOpenaiResponsesInput } from '../src/llm/openaiResponses.js';
import type { ModelPayload } from '../src/llm/types.js';
import { foldToolHistoryToPlainText } from '../src/runtime/context/messages.js';
import { providerRequest, type FrozenRequest } from '../src/runtime/context/request.js';
import { decodeResponses, decodeShallowRequestResult, encodeResponses } from '../src/storage/response.js';
import { tempDataDir } from './fakes.js';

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

test('v0.11.1 reasoning block allowlist in storage/response and llm/attempt (SESSION_SCHEMA_VERSION = 6 unchanged)', t => {
  assert.equal(SESSION_SCHEMA_VERSION, 6);
  const dir = tempDataDir(t, 'solaris-v0111-allowlist-');
  const journalPath = join(dir, 's1', 'journal.jsonl');
  const artifactsDir = join(dir, 's1', 'artifacts');

  const validBlocks: ContentBlock[] = [
    {
      type: 'reasoning',
      text: 'Detailed chain of thought.',
      reasoningFormat: 'content',
      reasoningSummary: 'Short summary',
      encryptedContent: 'enc_blob_1',
      reasoningId: 'rs_1',
    },
    {
      type: 'reasoning',
      text: 'Summary-only reasoning.',
      reasoningFormat: 'summary',
      encryptedContent: 'enc_blob_2',
      reasoningId: 'rs_2',
    },
    {
      type: 'reasoning',
      text: 'Anthropic thinking.',
      signature: 'sig_1',
    },
    { type: 'text', text: 'Final answer.' },
  ];

  // 1) Inline + external (>8 KiB) storage/response round-trip
  const reqChange = {
    id: 'request:r1',
    value: {
      requestRef: 'r1',
      purpose: 'turn',
      owner: { conversationId: 'main', branchId: 'b1', turnId: 't1' },
      model: 'ds/deepseek-reasoner',
      result: { text: 'Final answer.', blocks: validBlocks, stop: 'stop' },
    },
  };
  const encodedInline = encodeResponses([reqChange], new Map(), journalPath, artifactsDir);
  const decodedInline = decodeResponses(encodedInline, new Map(), journalPath, artifactsDir);
  assert.deepEqual((decodedInline[0]!.value as Record<string, unknown>).result, reqChange.value.result);
  const shallowInline = decodeShallowRequestResult('request:r1', encodedInline[0]!.value, journalPath, artifactsDir);
  assert.deepEqual(shallowInline.result.blocks, validBlocks);

  const largeText = 'T'.repeat(10_000);
  const largeBlocks: ContentBlock[] = [
    {
      type: 'reasoning',
      text: largeText,
      reasoningFormat: 'content',
      reasoningSummary: 'Large reasoning summary',
    },
    { type: 'text', text: 'OK' },
  ];
  const largeChange = {
    id: 'request:r2',
    value: {
      requestRef: 'r2',
      purpose: 'turn',
      owner: { conversationId: 'main', branchId: 'b1', turnId: 't2' },
      model: 'ds/deepseek-reasoner',
      result: { text: 'OK', blocks: largeBlocks, stop: 'stop' },
    },
  };
  const encodedExt = encodeResponses([largeChange], new Map(), journalPath, artifactsDir);
  assert.ok('resultBody' in (encodedExt[0]!.value as Record<string, unknown>));
  const decodedExt = decodeResponses(encodedExt, new Map(), journalPath, artifactsDir);
  assert.deepEqual((decodedExt[0]!.value as Record<string, unknown>).result, largeChange.value.result);

  // 2) Storage rejects invalid reasoningFormat & empty reasoningSummary
  for (const badBlock of [
    { type: 'reasoning', text: 'x', reasoningFormat: 'raw' },
    { type: 'reasoning', text: 'x', reasoningFormat: '' },
    { type: 'reasoning', text: 'x', reasoningSummary: '' },
    { type: 'reasoning', text: 'x', reasoningSummary: 123 },
    { type: 'reasoning', text: 'x', unknownField: 'bad' },
  ]) {
    assert.throws(
      () => encodeResponses([{
        id: 'request:bad',
        value: {
          requestRef: 'bad',
          owner: { conversationId: 'main' },
          result: { text: '', blocks: [badBlock], stop: 'stop' },
        },
      }], new Map(), journalPath, artifactsDir),
      (err: unknown) => err instanceof ServiceError && err.code === 'corrupt-session' && err.status === 503,
    );
  }

  // 3) llm/attempt accepts valid blocks and rejects invalid reasoningFormat / empty reasoningSummary
  const accepted = succeededAttempt({ text: 'Final answer.', blocks: validBlocks, stop: 'stop' });
  assert.equal(accepted.status, 'succeeded');
  assert.deepEqual(accepted.blocks, validBlocks);

  for (const badBlock of [
    { type: 'reasoning', text: 'x', reasoningFormat: 'invalid' },
    { type: 'reasoning', text: 'x', reasoningFormat: '' },
    { type: 'reasoning', text: 'x', reasoningSummary: '' },
  ]) {
    assert.throws(
      () => succeededAttempt({
        text: '',
        blocks: [badBlock as unknown as ContentBlock],
        stop: 'stop',
      }),
      (err: unknown) => err instanceof ModelError && err.code === 'invalid-stream',
    );
  }
});

test('v0.11.1 openai-responses DeepSeek reasoning_text (with/without encrypted_content, mixed summary+content) over real HTTP SSE', async t => {
  const dataDir = tempDataDir(t, 'solaris-v0111-deepseek-sse-');
  const seenRequests: Array<Record<string, unknown>> = [];
  let step = 0;

  const baseUrl = await startLocalSseServer(t, (_req, body, res) => {
    seenRequests.push(body);
    step += 1;

    if (step === 1) {
      // Turn 1 Step 1: DeepSeek-style reasoning_text WITHOUT encrypted_content (only id + reasoning_text deltas + redundant .done)
      writeSse(res, [
        {
          event: 'response.output_item.added',
          data: { type: 'response.output_item.added', output_index: 0, item: { type: 'reasoning', id: 'rs_ds_plain_1' } },
        },
        {
          event: 'response.reasoning_text.delta',
          data: { type: 'response.reasoning_text.delta', output_index: 0, delta: 'Step 1: inspect ' },
        },
        {
          event: 'response.reasoning_text.delta',
          data: { type: 'response.reasoning_text.delta', output_index: 0, delta: 'database.' },
        },
        {
          event: 'response.reasoning_text.done',
          data: { type: 'response.reasoning_text.done', output_index: 0, text: 'Step 1: inspect database.' },
        },
        {
          event: 'response.output_item.done',
          data: {
            type: 'response.output_item.done',
            output_index: 0,
            item: {
              type: 'reasoning',
              id: 'rs_ds_plain_1',
              summary: [],
              content: [{ type: 'reasoning_text', text: 'Step 1: inspect database.' }],
            },
          },
        },
        {
          event: 'response.output_item.added',
          data: {
            type: 'response.output_item.added',
            output_index: 1,
            item: { type: 'function_call', id: 'fc_1', call_id: 'call_db_1', name: 'query_db', arguments: '' },
          },
        },
        {
          event: 'response.function_call_arguments.delta',
          data: { type: 'response.function_call_arguments.delta', output_index: 1, delta: '{"table":"users"}' },
        },
        {
          event: 'response.output_item.done',
          data: {
            type: 'response.output_item.done',
            output_index: 1,
            item: { type: 'function_call', id: 'fc_1', call_id: 'call_db_1', name: 'query_db', arguments: '{"table":"users"}' },
          },
        },
        {
          event: 'response.completed',
          data: {
            type: 'response.completed',
            response: { status: 'completed', usage: { input_tokens: 100, output_tokens: 40 } },
          },
        },
      ]);
      return;
    }

    if (step === 2) {
      // Turn 1 Step 2: Mixed summary + content WITH encrypted_content & id -> triggers another tool call
      writeSse(res, [
        {
          event: 'response.output_item.added',
          data: { type: 'response.output_item.added', output_index: 0, item: { type: 'reasoning', id: 'rs_ds_mixed_2' } },
        },
        {
          event: 'response.reasoning_summary_text.delta',
          data: { type: 'response.reasoning_summary_text.delta', output_index: 0, delta: 'Brief plan' },
        },
        {
          event: 'response.reasoning_text.delta',
          data: { type: 'response.reasoning_text.delta', output_index: 0, delta: 'Full CoT for step 2' },
        },
        {
          event: 'response.output_item.done',
          data: {
            type: 'response.output_item.done',
            output_index: 0,
            item: {
              type: 'reasoning',
              id: 'rs_ds_mixed_2',
              encrypted_content: 'enc_ds_mixed_blob',
              summary: [{ type: 'summary_text', text: 'Brief plan' }],
              content: [{ type: 'reasoning_text', text: 'Full CoT for step 2' }],
            },
          },
        },
        {
          event: 'response.output_item.added',
          data: {
            type: 'response.output_item.added',
            output_index: 1,
            item: { type: 'function_call', id: 'fc_2', call_id: 'call_db_2', name: 'query_db', arguments: '{"table":"orders"}' },
          },
        },
        {
          event: 'response.completed',
          data: {
            type: 'response.completed',
            response: { status: 'completed', usage: { input_tokens: 180, output_tokens: 55 } },
          },
        },
      ]);
      return;
    }

    // Turn 1 Step 3: Non-delta `response.completed` fallback extraction for BOTH reasoning + message!
    writeSse(res, [
      {
        event: 'response.completed',
        data: {
          type: 'response.completed',
          response: {
            status: 'completed',
            output: [
              {
                type: 'reasoning',
                id: 'rs_fallback_3',
                summary: [{ type: 'summary_text', text: 'Fallback summary' }],
                content: [{ type: 'reasoning_text', text: 'Fallback final thought' }],
              },
              {
                type: 'message',
                id: 'msg_fallback_3',
                role: 'assistant',
                content: [{ type: 'output_text', text: 'All tables checked.' }],
              },
            ],
            usage: { input_tokens: 240, output_tokens: 30 },
          },
        },
      },
    ]);
  });

  const queryDb = defineTool({
    name: 'query_db',
    description: 'Query table.',
    parameters: { type: 'object', properties: { table: { type: 'string' } }, required: ['table'] },
    execute: (args: { table: string }) => ({ table: args.table, rows: 3 }),
  });

  const providers: Provider[] = [{
    id: 'ds',
    type: 'openai-responses',
    baseUrl: `${baseUrl}/v1`,
    auth: { scheme: 'bearer', credentialRef: 'ds-key' },
    models: [
      { id: 'deepseek-reasoner', contextTokens: 128000, maxOutputTokens: 4096, reasoningEfforts: ['none', 'low', 'medium', 'high'] },
      { id: 'deepseek-v3', contextTokens: 128000, maxOutputTokens: 4096, reasoningEfforts: ['none', 'low', 'medium'] },
    ],
  }, {
    id: 'ds-b',
    type: 'openai-responses',
    baseUrl: `${baseUrl}/v1`,
    auth: { scheme: 'bearer', credentialRef: 'ds-b-key' },
    models: [
      { id: 'deepseek-reasoner', contextTokens: 128000, maxOutputTokens: 4096, reasoningEfforts: ['low', 'medium', 'high'] },
    ],
  }];

  const profile = defineProfile({
    id: 'ds-prof',
    instructions: 'Inspect database.',
    models: {
      default: 'ds/deepseek-reasoner',
      allowed: ['ds/deepseek-reasoner', 'ds/deepseek-v3', 'ds-b/deepseek-reasoner'],
      defaultEffort: 'high',
    },
    tools: ['query_db'],
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers,
    registeredTools: [queryDb],
    resolveCredential: () => 'ds-secret',
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'ds-prof' });
  const main = session.conversations.foreground();
  await session.submit('Check users and orders');
  await session.whenIdle();

  assert.equal(seenRequests.length, 3);
  // D2: non-'none' effort sends summary: 'auto' + include: ['reasoning.encrypted_content']
  assert.deepEqual(seenRequests[0]!.reasoning, { effort: 'high', summary: 'auto' });
  assert.deepEqual(seenRequests[0]!.include, ['reasoning.encrypted_content']);

  // Step 2 MUST replay Step 1's `reasoning_text` (`content`) WITHOUT `id` or `encrypted_content`!
  const input2 = seenRequests[1]!.input as Array<Record<string, unknown>>;
  const replayed1 = input2.find(item => item.type === 'reasoning');
  assert.deepEqual(replayed1, {
    type: 'reasoning',
    summary: [],
    content: [{ type: 'reasoning_text', text: 'Step 1: inspect database.' }],
  });
  assert.equal('id' in replayed1!, false, 'must omit id when encrypted_content is absent under store=false');

  // Step 3 MUST replay BOTH Step 1 (content-only, no id) AND Step 2 (mixed summary+content WITH id & encrypted_content)!
  const input3 = seenRequests[2]!.input as Array<Record<string, unknown>>;
  const reasoningItems3 = input3.filter(item => item.type === 'reasoning');
  assert.equal(reasoningItems3.length, 2);
  assert.deepEqual(reasoningItems3[0], {
    type: 'reasoning',
    summary: [],
    content: [{ type: 'reasoning_text', text: 'Step 1: inspect database.' }],
  });
  assert.deepEqual(reasoningItems3[1], {
    type: 'reasoning',
    id: 'rs_ds_mixed_2',
    summary: [{ type: 'summary_text', text: 'Brief plan' }],
    content: [{ type: 'reasoning_text', text: 'Full CoT for step 2' }],
    encrypted_content: 'enc_ds_mixed_blob',
  });

  // Verify Step 3 non-delta fallback result persisted cleanly
  const lastTurn = main.turns().at(-1)!;
  assert.equal(lastTurn.status, 'completed');
  assert.equal(lastTurn.output, 'All tables checked.');
  const lastMsgs = main.messagesPage({ mode: 'latest', limit: 1 }).items;
  assert.deepEqual(lastMsgs[0]!.blocks, [
    {
      type: 'reasoning',
      text: 'Fallback final thought',
      reasoningFormat: 'content',
      reasoningSummary: 'Fallback summary',
      reasoningId: 'rs_fallback_3',
    },
    { type: 'text', text: 'All tables checked.' },
  ]);

  // Cross-model switch (`ds/deepseek-reasoner` -> `ds/deepseek-v3` with effort: 'none') MUST strip ALL reasoning items AND omit include/summary!
  await main.directive('followUp', [
    { type: 'model', model: 'ds/deepseek-v3' },
    { type: 'effort', effort: 'none' },
    { type: 'message', content: 'Switch to v3' },
  ]);
  await session.whenIdle();
  assert.equal(seenRequests.length, 4);
  assert.deepEqual(seenRequests[3]!.reasoning, { effort: 'none' });
  assert.equal(seenRequests[3]!.include, undefined);
  const input4 = seenRequests[3]!.input as Array<Record<string, unknown>>;
  assert.equal(input4.some(item => item.type === 'reasoning'), false, 'cross-model switch must strip reasoning items');

  // Cross-gateway switch (`ds/deepseek-reasoner` -> `ds-b/deepseek-reasoner`) MUST also strip ALL reasoning items!
  await main.directive('followUp', [
    { type: 'model', model: 'ds-b/deepseek-reasoner' },
    { type: 'effort', effort: 'low' },
    { type: 'message', content: 'Switch to gateway B' },
  ]);
  await session.whenIdle();
  assert.equal(seenRequests.length, 5);
  const input5 = seenRequests[4]!.input as Array<Record<string, unknown>>;
  assert.equal(input5.some(item => item.type === 'reasoning'), false, 'cross-gateway switch must strip reasoning items');

  await session.close();
});

test('v0.11.1 openai-responses official summary_text + encrypted_content unchanged, non-delta .done/.output fallback, and D5 checks', async t => {
  // 1) Official OpenAI summary_text + encrypted_content round-trip: NEVER emits `content`, omits unencrypted summary-only
  const officialPayload: ModelPayload = {
    model: 'gpt-5',
    maxOutputTokens: 2048,
    effort: 'medium',
    messages: [
      { role: 'system', content: 'Sys' },
      { role: 'user', content: 'Q1' },
      {
        role: 'assistant',
        model: 'oai/gpt-5',
        content: 'A1',
        blocks: [
          {
            type: 'reasoning',
            text: 'Encrypted summary',
            encryptedContent: 'enc_oai_1',
            reasoningId: 'rs_oai_1',
          },
          {
            type: 'reasoning',
            text: 'Unencrypted summary should be skipped on official summary format',
            reasoningId: 'rs_unencrypted',
          },
          { type: 'text', text: 'A1' },
        ],
      },
      { role: 'user', content: 'Q2' },
    ],
  };
  const officialWire = wireOpenaiResponsesInput(officialPayload, 'oai/gpt-5');
  assert.deepEqual(officialWire.reasoning, { effort: 'medium', summary: 'auto' });
  assert.deepEqual(officialWire.include, ['reasoning.encrypted_content']);
  const officialItems = officialWire.input as Array<Record<string, unknown>>;
  const oaiReasonings = officialItems.filter(item => item.type === 'reasoning');
  assert.equal(oaiReasonings.length, 1);
  assert.deepEqual(oaiReasonings[0], {
    type: 'reasoning',
    id: 'rs_oai_1',
    summary: [{ type: 'summary_text', text: 'Encrypted summary' }],
    encrypted_content: 'enc_oai_1',
  });
  assert.equal('content' in oaiReasonings[0]!, false, 'official OpenAI summary format must never leak content');

  // 2) D2 effort === 'none' & D5 tools: [] omits tool_choice
  const noneEffortEmptyTools = wireOpenaiResponsesInput({
    model: 'gpt-5',
    maxOutputTokens: 1024,
    effort: 'none',
    tools: [],
    toolChoice: 'none',
    messages: [{ role: 'user', content: 'Hello' }],
  });
  assert.deepEqual(noneEffortEmptyTools.reasoning, { effort: 'none' });
  assert.equal(noneEffortEmptyTools.include, undefined);
  assert.deepEqual(noneEffortEmptyTools.tools, []);
  assert.equal(noneEffortEmptyTools.tool_choice, undefined, 'D5: empty tools MUST omit tool_choice');

  const withToolChoice = wireOpenaiResponsesInput({
    model: 'gpt-5',
    maxOutputTokens: 1024,
    tools: [{ name: 'ping', description: 'Ping', parameters: { type: 'object', properties: {} } }],
    toolChoice: 'none',
    messages: [{ role: 'user', content: 'Hello' }],
  });
  assert.equal(withToolChoice.tool_choice, 'none');

  // 3) Real SSE: non-delta .done events, item.id index resolution without output_index, response.completed function_call fallback, AND toolChoice='none' rejection
  let mode = 0;
  const baseUrl = await startLocalSseServer(t, (_req, _body, res) => {
    mode += 1;
    if (mode === 1) {
      // Zero deltas: reasoning_summary_text.done + reasoning_text.done + output_item.done without output_index (resolved via item.id!)
      writeSse(res, [
        {
          event: 'response.output_item.added',
          data: { type: 'response.output_item.added', output_index: 1, item: { type: 'reasoning', id: 'rs_no_delta' } },
        },
        {
          event: 'response.reasoning_summary_text.done',
          data: { type: 'response.reasoning_summary_text.done', item_id: 'rs_no_delta', text: 'Summary via done' },
        },
        {
          event: 'response.reasoning_text.done',
          data: { type: 'response.reasoning_text.done', item_id: 'rs_no_delta', text: 'Content via done' },
        },
        {
          event: 'response.output_item.done',
          data: {
            type: 'response.output_item.done',
            item: {
              type: 'reasoning',
              id: 'rs_no_delta',
              encrypted_content: 'enc_done_only',
              summary: [{ type: 'summary_text', text: 'Summary via done' }],
              content: [{ type: 'reasoning_text', text: 'Content via done' }],
            },
          },
        },
        {
          event: 'response.completed',
          data: {
            type: 'response.completed',
            response: {
              status: 'completed',
              output: [
                {
                  type: 'function_call',
                  id: 'fc_fb',
                  call_id: 'call_fb_1',
                  name: 'ping',
                  arguments: '{"x":1}',
                },
              ],
            },
          },
        },
      ]);
      return;
    }

    // Mode 2: toolChoice === 'none' yet upstream returns a function_call -> MUST reject with ModelError('invalid-stream')!
    writeSse(res, [
      {
        event: 'response.completed',
        data: {
          type: 'response.completed',
          response: {
            status: 'completed',
            output: [
              { type: 'function_call', id: 'fc_bad', call_id: 'call_bad', name: 'ping', arguments: '{}' },
            ],
          },
        },
      },
    ]);
  });

  const prov: Provider = {
    id: 'oai',
    type: 'openai-responses',
    baseUrl: `${baseUrl}/v1`,
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'gpt-5', contextTokens: 128000, maxOutputTokens: 2048 }],
  };

  // Mode 1 assertions
  const reasoningDeltas: string[] = [];
  let result1: Record<string, unknown> | undefined;
  for await (const ev of streamOpenaiResponses(
    {
      provider: prov,
      secret: 's',
      payload: {
        model: 'gpt-5',
        maxOutputTokens: 1024,
        tools: [{ name: 'ping', description: 'Ping', parameters: { type: 'object', properties: {} } }],
        messages: [{ role: 'user', content: 'go' }],
      },
    },
    new AbortController().signal,
    prov.models[0],
  )) {
    if (ev.type === 'delta' && ev.kind === 'reasoning') reasoningDeltas.push(ev.text);
    if (ev.type === 'result') result1 = ev as unknown as Record<string, unknown>;
  }
  assert.deepEqual(reasoningDeltas, ['Summary via done', 'Content via done'], 'done fallback must emit delta once without duplication');
  assert.equal(result1!.stop, 'tools');
  assert.deepEqual(result1!.toolCalls, [{ id: 'call_fb_1', name: 'ping', arguments: '{"x":1}' }]);
  assert.deepEqual(result1!.blocks, [{
    type: 'reasoning',
    text: 'Content via done',
    reasoningFormat: 'content',
    reasoningSummary: 'Summary via done',
    reasoningId: 'rs_no_delta',
    encryptedContent: 'enc_done_only',
  }]);

  // Mode 2 assertions: D5 toolChoice === 'none' rejects function_call
  await assert.rejects(
    async () => {
      for await (const _ev of openaiResponses.stream(
        {
          provider: prov,
          secret: 's',
          payload: {
            model: 'gpt-5',
            maxOutputTokens: 1024,
            tools: [{ name: 'ping', description: 'Ping', parameters: { type: 'object', properties: {} } }],
            toolChoice: 'none',
            messages: [{ role: 'user', content: 'no tools' }],
          },
        },
        new AbortController().signal,
      )) {
        // consume
      }
    },
    (err: unknown) => err instanceof ModelError && err.code === 'invalid-stream',
  );
});

test('v0.11.1 Layer 7 & synthetic: true projection in wireOpenaiResponsesInput, L4 cross-model stripping, and D8 folded history', () => {
  // 1) Non-Layer-7 synthetic pairs + trailing Layer 7 notices merged cleanly onto user message
  const payloadMerged: ModelPayload = {
    model: 'deepseek-reasoner',
    maxOutputTokens: 2048,
    messages: [
      { role: 'system', content: 'System prefix' },
      // compacted_context_anchor -> direct input_text (no <runtime_event> wrapper)
      {
        role: 'assistant',
        synthetic: true,
        content: '',
        blocks: [{ type: 'reasoning', text: 'fake-syn-thought', reasoningFormat: 'content' }],
        toolCalls: [{ id: 'syn_anchor', name: 'compacted_context_anchor', arguments: '{"scope":"replaced_history_only"}' }],
      },
      {
        role: 'tool',
        synthetic: true,
        callId: 'syn_anchor',
        content: '[Compacted summary of turns 1-5]',
      },
      { role: 'user', content: 'Continue task' },
      // conversation_inbox_delivery (non-empty args)
      {
        role: 'assistant',
        synthetic: true,
        content: '',
        toolCalls: [{ id: 'syn_inbox', name: 'conversation_inbox_delivery', arguments: '{"source":"ci"}' }],
      },
      {
        role: 'tool',
        synthetic: true,
        callId: 'syn_inbox',
        content: '{"status":"green"}',
      },
      // completion_settle_feedback ({} args)
      {
        role: 'assistant',
        synthetic: true,
        content: '',
        toolCalls: [{ id: 'syn_settle', name: 'completion_settle_feedback', arguments: '{}' }],
      },
      {
        role: 'tool',
        synthetic: true,
        callId: 'syn_settle',
        content: 'Please verify edge cases.',
      },
      // tool_scheduling_results WITH image part
      {
        role: 'assistant',
        synthetic: true,
        content: '',
        toolCalls: [{ id: 'syn_sched', name: 'tool_scheduling_results', arguments: '{}' }],
      },
      {
        role: 'tool',
        synthetic: true,
        callId: 'syn_sched',
        content: '{"settled":[{"name":"snap"}]}',
        parts: [
          { type: 'text', text: '{"settled":[{"name":"snap"}]}' },
          { type: 'image', mediaType: 'image/png', data: 'iVBORw0KGgo=' },
        ],
      },
      // Trailing Layer 7 notices: task_board_notice + tool_changes_notice
      {
        role: 'assistant',
        synthetic: true,
        content: '',
        toolCalls: [{ id: 'syn_tb', name: 'task_board_notice', arguments: '{"rev":2}' }],
      },
      {
        role: 'tool',
        synthetic: true,
        callId: 'syn_tb',
        content: '<task_board>\n[pending] #1 Ship\n</task_board>',
      },
      {
        role: 'assistant',
        synthetic: true,
        content: '',
        toolCalls: [{ id: 'syn_tc', name: 'tool_changes_notice', arguments: '{}' }],
      },
      {
        role: 'tool',
        synthetic: true,
        callId: 'syn_tc',
        content: '<tool_changes>\nAdded groups: mcp:gh [mcp]\n</tool_changes>',
      },
    ],
  };

  const wire1 = wireOpenaiResponsesInput(payloadMerged, 'ds/deepseek-reasoner');
  const items1 = wire1.input as Array<Record<string, unknown>>;
  assert.equal(items1.some(i => i.type === 'function_call' || i.type === 'function_call_output'), false, 'zero undeclared function_calls');
  assert.equal(items1.some(i => i.type === 'reasoning'), false, 'zero fake reasoning items for synthetic assistants');

  // items1[0] is compacted_context_anchor user message; items1[1] is 'Continue task' with all synthetic events & Layer 7 notices merged!
  assert.equal(items1.length, 2);
  assert.deepEqual(items1[0], {
    type: 'message',
    role: 'user',
    content: [{ type: 'input_text', text: '[Compacted summary of turns 1-5]' }],
  });
  assert.deepEqual(items1[1], {
    type: 'message',
    role: 'user',
    content: [
      { type: 'input_text', text: 'Continue task' },
      {
        type: 'input_text',
        text: '<runtime_event name="conversation_inbox_delivery">\n<arguments>{"source":"ci"}</arguments>\n<result>{"status":"green"}</result>\n</runtime_event>',
      },
      {
        type: 'input_text',
        text: '<runtime_event name="completion_settle_feedback">Please verify edge cases.</runtime_event>',
      },
      {
        type: 'input_text',
        text: '<runtime_event name="tool_scheduling_results">{"settled":[{"name":"snap"}]}</runtime_event>',
      },
      {
        type: 'input_image',
        image_url: 'data:image/png;base64,iVBORw0KGgo=',
      },
      {
        type: 'input_text',
        text: '<task_board>\n[pending] #1 Ship\n</task_board>',
      },
      {
        type: 'input_text',
        text: '<tool_changes>\nAdded groups: mcp:gh [mcp]\n</tool_changes>',
      },
    ],
  });

  // 2) Layer 7 notice after a real function_call_output appends a NEW trailing user message
  const payloadAfterTool: ModelPayload = {
    model: 'deepseek-reasoner',
    maxOutputTokens: 2048,
    messages: [
      { role: 'user', content: 'Run tool' },
      {
        role: 'assistant',
        model: 'ds/deepseek-reasoner',
        content: '',
        blocks: [{ type: 'reasoning', text: 'think', reasoningFormat: 'content' }],
        toolCalls: [{ id: 'c_real', name: 'ping', arguments: '{}' }],
      },
      { role: 'tool', callId: 'c_real', content: '{"ok":true}' },
      {
        role: 'assistant',
        synthetic: true,
        content: '',
        toolCalls: [{ id: 'syn_tb2', name: 'task_board_notice', arguments: '{}' }],
      },
      {
        role: 'tool',
        synthetic: true,
        callId: 'syn_tb2',
        content: '<task_board>\n#1\n</task_board>',
      },
    ],
  };
  const wire2 = wireOpenaiResponsesInput(payloadAfterTool, 'ds/deepseek-reasoner');
  const items2 = wire2.input as Array<Record<string, unknown>>;
  assert.equal(items2.length, 5);
  assert.equal(items2[1]!.type, 'reasoning');
  assert.equal(items2[2]!.type, 'function_call');
  assert.equal(items2[3]!.type, 'function_call_output');
  assert.deepEqual(items2[4], {
    type: 'message',
    role: 'user',
    content: [{ type: 'input_text', text: '<task_board>\n#1\n</task_board>' }],
  });

  // 3) L4 `providerRequest` strips reasoningFormat, reasoningSummary, encryptedContent, reasoningId, signature, redactedData when !sameOriginModel
  const frozenCross: FrozenRequest = {
    requestRef: 'req_cross',
    purpose: 'turn',
    owner: { conversationId: 'main', branchId: 'b1', turnId: 't2' },
    model: 'oai/gpt-5',
    wireModel: 'gpt-5',
    providerId: 'oai',
    maxOutputTokens: 2048,
    messages: [
      { role: 'system', content: 'Sys' },
      { role: 'user', content: 'Hi' },
      {
        role: 'assistant',
        model: 'ds/deepseek-reasoner',
        content: 'From DS',
        blocks: [
          {
            type: 'reasoning',
            text: 'DS thought',
            reasoningFormat: 'content',
            reasoningSummary: 'DS summary',
            encryptedContent: 'enc_ds',
            reasoningId: 'rs_ds',
          },
          {
            type: 'reasoning',
            text: '',
            redactedData: 'redacted_only',
          },
          {
            type: 'reasoning',
            text: 'Anthropic thought',
            signature: 'sig_anth',
          },
          { type: 'text', text: 'From DS' },
        ],
      },
      {
        role: 'assistant',
        model: 'oai/gpt-5',
        content: 'From OAI',
        blocks: [
          {
            type: 'reasoning',
            text: 'OAI summary',
            encryptedContent: 'enc_oai',
            reasoningId: 'rs_oai',
          },
          { type: 'text', text: 'From OAI' },
        ],
      },
    ],
    budget: {
      contextTokens: 128000,
      estimatedInputTokens: 100,
      reservedOutputTokens: 2048,
      headroomTokens: 1024,
      availableInputBudget: 124928,
      remainingInputTokens: 124828,
      ratio: 0.001,
    },
    createdAt: new Date().toISOString(),
  };

  const projected = providerRequest(frozenCross);
  // Persisted frozen request MUST remain untouched
  const origDsBlocks = (frozenCross.messages[2] as Extract<ModelPayload['messages'][number], { role: 'assistant' }>).blocks!;
  assert.equal((origDsBlocks[0] as Extract<ContentBlock, { type: 'reasoning' }>).reasoningFormat, 'content');

  // Foreign DS message stripped of ALL origin-bound fields & empty redacted block dropped!
  const projDsMsg = projected.messages[2] as Extract<ModelPayload['messages'][number], { role: 'assistant' }>;
  assert.deepEqual(projDsMsg.blocks, [
    { type: 'reasoning', text: 'DS thought' },
    { type: 'reasoning', text: 'Anthropic thought' },
    { type: 'text', text: 'From DS' },
  ]);
  // Same-origin OAI message preserved intact!
  const projOaiMsg = projected.messages[3] as Extract<ModelPayload['messages'][number], { role: 'assistant' }>;
  assert.deepEqual(projOaiMsg.blocks, [
    { type: 'reasoning', text: 'OAI summary', encryptedContent: 'enc_oai', reasoningId: 'rs_oai' },
    { type: 'text', text: 'From OAI' },
  ]);

  // Anthropic adapter also safely ignores foreign/missing reasoningFormat & reasoningSummary
  const anthWire = wireAnthropicMessagesInput(
    { model: 'claude-sonnet', maxOutputTokens: 4096, effort: 'high', messages: frozenCross.messages },
    undefined,
    'anth/claude-sonnet',
  );
  assert.equal(anthWire.thinking, undefined);
  assert.equal(JSON.stringify(anthWire.messages).includes('reasoningFormat'), false);
  assert.equal(JSON.stringify(anthWire.messages).includes('sig_anth'), false);

  // 4) D8: foldToolHistoryToPlainText produces ZERO orphaned reasoning items on openai-responses
  const folded = foldToolHistoryToPlainText([
    { role: 'system', content: 'Sys' },
    { role: 'user', content: 'Run ping' },
    {
      role: 'assistant',
      model: 'ds/deepseek-reasoner',
      content: 'Calling ping',
      blocks: [
        { type: 'reasoning', text: 'Tool step thought', reasoningFormat: 'content', encryptedContent: 'ENC_1' },
        { type: 'text', text: 'Calling ping' },
      ],
      toolCalls: [{ id: 'c1', name: 'ping', arguments: '{"x":1}' }],
    },
    { role: 'tool', callId: 'c1', content: '{"ok":true}' },
    { role: 'user', content: 'Summarize' },
  ]);
  const foldedWire = wireOpenaiResponsesInput(
    { model: 'deepseek-reasoner', maxOutputTokens: 1024, messages: folded },
    'ds/deepseek-reasoner',
  );
  const foldedItems = foldedWire.input as Array<Record<string, unknown>>;
  assert.equal(foldedItems.some(item => item.type === 'reasoning'), false, 'D8: no orphaned reasoning items');
  assert.equal(foldedItems.some(item => item.type === 'function_call' || item.type === 'function_call_output'), false);
});

test('v0.11.1 E2E openai-responses with Layer 7 (task_board + dynamic MCP tool_changes), postEvent inbox, and settle feedback keeps journal intact', async t => {
  const dataDir = tempDataDir(t, 'solaris-v0111-e2e-syn-');
  const seenRequests: Array<Record<string, unknown>> = [];
  let reqNum = 0;

  const baseUrl = await startLocalSseServer(t, (_req, body, res) => {
    seenRequests.push(body);
    reqNum += 1;

    // Enforce strict Responses API rule: reject ANY undeclared function_call (synthetic tools are never declared in `tools`!)
    const declaredNames = new Set(
      ((body.tools as Array<{ name: string }> | undefined) ?? []).map(tDef => tDef.name),
    );
    const inputItems = body.input as Array<Record<string, unknown>>;
    for (const item of inputItems) {
      if (item.type === 'function_call' && !declaredNames.has(String(item.name))) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { type: 'invalid_request_error', message: `Undeclared tool: ${String(item.name)}` } }));
        return;
      }
    }

    if (reqNum === 1) {
      // Turn 1 Step 1: reply that will be bounced once by onBeforeSettle -> injects completion_settle_feedback!
      writeSse(res, [
        { event: 'response.reasoning_text.delta', data: { type: 'response.reasoning_text.delta', output_index: 0, delta: 'Initial draft thought' } },
        { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', output_index: 1, delta: 'Draft 1' } },
        { event: 'response.completed', data: { type: 'response.completed', response: { status: 'completed', usage: { input_tokens: 50, output_tokens: 15 } } } },
      ]);
      return;
    }

    // Turn 1 Step 2 (after settle feedback) & Turn 2 (after postEvent + updateSurface dynamic MCP group)
    writeSse(res, [
      { event: 'response.reasoning_text.delta', data: { type: 'response.reasoning_text.delta', output_index: 0, delta: `Thought ${reqNum}` } },
      { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', output_index: 1, delta: `Accepted ${reqNum}` } },
      { event: 'response.completed', data: { type: 'response.completed', response: { status: 'completed', usage: { input_tokens: 80, output_tokens: 20 } } } },
    ]);
  });

  const pingTool = defineTool({
    name: 'ping',
    description: 'Ping service.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ ok: true }),
  });

  const mcpTool = defineTool({
    name: 'gh_issue',
    kind: 'mcp',
    description: 'Read GitHub issue.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ issue: 1 }),
  });

  let settleCalls = 0;
  const profile = defineProfile({
    id: 'main',
    instructions: 'STATIC_SYSTEM_PREFIX',
    models: { default: 'ds/deepseek-reasoner', defaultEffort: 'medium' },
    tools: ['ping'],
    toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'deferred', discovery: 'always' },
    taskBoard: { requireCleanOnSettle: false },
    completion: {
      mode: 'open',
      onBeforeSettle: () => {
        settleCalls += 1;
        return settleCalls === 1
          ? { action: 'continue', feedback: 'Double-check metrics before settling.' }
          : { action: 'settle' };
      },
    },
  });

  const providers: Provider[] = [{
    id: 'ds',
    type: 'openai-responses',
    baseUrl: `${baseUrl}/v1`,
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'deepseek-reasoner', contextTokens: 128000, maxOutputTokens: 2048, reasoningEfforts: ['low', 'medium', 'high'] }],
  }];

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers,
    registeredTools: [pingTool],
    resolveCredential: () => 'sec',
  });
  t.after(() => server.close());

  const session = await server.createSession({
    profileId: 'main',
    initialTasks: [{ id: 't1', title: 'Audit Responses API', status: 'in_progress' }],
  });
  const main = session.conversations.foreground();

  // Turn 1: triggers initial `task_board_notice` on Step 1 + settle bounce (`completion_settle_feedback`) on Step 2
  await session.submit('Start audit');
  await session.whenIdle();
  assert.equal(seenRequests.length, 2);
  const input1 = seenRequests[0]!.input as Array<Record<string, unknown>>;
  assert.equal(input1.length, 1, 'Step 1 folds Layer 7 task_board_notice directly into the user message');
  assert.equal(input1[0]!.role, 'user');
  const input1Parts = input1[0]!.content as Array<{ type: string; text: string }>;
  assert.equal(input1Parts.length, 2);
  assert.equal(input1Parts[0]!.text, 'Start audit');
  assert.ok(input1Parts[1]!.text.includes('<task_board ') && input1Parts[1]!.text.includes('Audit Responses API'));
  const extractUserTexts = (items: Array<Record<string, unknown>>): string[] =>
    items
      .filter(i => i.type === 'message' && i.role === 'user' && Array.isArray(i.content))
      .flatMap(i => (i.content as Array<Record<string, unknown>>)
        .filter(p => p.type === 'input_text' && typeof p.text === 'string')
        .map(p => p.text as string));

  const input2 = seenRequests[1]!.input as Array<Record<string, unknown>>;
  const input2Texts = extractUserTexts(input2);
  assert.ok(
    input2Texts.some(t => t.includes('<runtime_event name="completion_settle_feedback">') && t.includes('Double-check metrics before settling.')),
    'Step 2 projects completion_settle_feedback as structured user <runtime_event>',
  );
  assert.ok(input2.some(i => i.type === 'reasoning'), 'same-origin Step 1 reasoning replayed alongside settle feedback');

  // Inject postEvent (`conversation_inbox_delivery`) + dynamic MCP tool group (`tool_changes_notice`) -> Turn 2!
  await main.postEvent({ source: 'ci', content: 'build passed', wake: 'never' });
  await server.updateSurface({ toolGroups: { 'mcp:gh': { tools: [mcpTool], kind: 'mcp', delivery: 'deferred' } } });
  await main.followUp('Finish audit');
  await session.whenIdle();
  assert.equal(seenRequests.length, 3);

  // Verify instructions prefix stayed byte-identical (KV cache preserved!)
  assert.equal(seenRequests[2]!.instructions, seenRequests[0]!.instructions);
  // Verify Turn 2 input contains inbox runtime_event + folded Layer 7 `<tool_changes>` with ZERO undeclared function_calls!
  const input3 = seenRequests[2]!.input as Array<Record<string, unknown>>;
  const input3Texts = extractUserTexts(input3);
  assert.ok(
    input3Texts.some(t => t.includes('<runtime_event name="conversation_inbox_delivery">') && t.includes('build passed')),
    'Turn 2 projects postEvent inbox delivery as structured user <runtime_event>',
  );
  assert.ok(
    input3Texts.some(t => t.includes('<tool_changes>') && t.includes('mcp:gh')),
    'Turn 2 folds Layer 7 <tool_changes> onto trailing user message',
  );
  assert.equal(input3.some(i => i.type === 'function_call'), false);

  // Verify persistent journal STILL stores the original synthetic tool pairs unchanged!
  const persistedMessages = main.messagesPage({ mode: 'latest', limit: 50 }).items;
  assert.ok(
    persistedMessages.some(m => m.role === 'assistant' && m.synthetic === true && m.toolCalls?.some(tc => tc.name === 'completion_settle_feedback')),
    'persistent journal must keep original completion_settle_feedback synthetic pair intact',
  );
  assert.ok(
    persistedMessages.some(m => m.role === 'assistant' && m.synthetic === true && m.toolCalls?.some(tc => tc.name === 'conversation_inbox_delivery')),
    'persistent journal must keep original conversation_inbox_delivery synthetic pair intact',
  );

  await session.close();
});

test('v0.11.1 Review regressions (P1-1 empty deltas, P1-2 unindexed & completed slot collisions, P2-1 unindexed output_item.done dedup, D5 incomplete toolChoice=none, interleaved encrypted reasoning order)', async t => {
  let scenario = 0;
  const baseUrl = await startLocalSseServer(t, (_req, _body, res) => {
    scenario += 1;

    if (scenario === 1) {
      // P1-1a: summary delta("Summary") + empty reasoning_text.delta("") -> stays summary-only (NO reasoningFormat/reasoningSummary)
      writeSse(res, [
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', output_index: 0, item: { type: 'reasoning', id: 'rs_empty_a' } } },
        { event: 'response.reasoning_summary_text.delta', data: { type: 'response.reasoning_summary_text.delta', output_index: 0, delta: 'Summary' } },
        { event: 'response.reasoning_text.delta', data: { type: 'response.reasoning_text.delta', output_index: 0, delta: '' } },
        { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', output_index: 1, delta: 'Done' } },
        { event: 'response.completed', data: { type: 'response.completed', response: { status: 'completed' } } },
      ]);
      return;
    }

    if (scenario === 2) {
      // P1-1b: empty reasoning_text.delta("") & empty reasoning_summary_text.delta("") MUST NOT suppress .done / output_item.done fallback!
      writeSse(res, [
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', output_index: 0, item: { type: 'reasoning', id: 'rs_empty_b' } } },
        { event: 'response.reasoning_summary_text.delta', data: { type: 'response.reasoning_summary_text.delta', output_index: 0, delta: '' } },
        { event: 'response.reasoning_text.delta', data: { type: 'response.reasoning_text.delta', output_index: 0, delta: '' } },
        { event: 'response.reasoning_text.done', data: { type: 'response.reasoning_text.done', output_index: 0, text: 'Recovered CoT' } },
        {
          event: 'response.output_item.done',
          data: {
            type: 'response.output_item.done',
            output_index: 0,
            item: {
              type: 'reasoning',
              id: 'rs_empty_b',
              summary: [{ type: 'summary_text', text: 'Recovered summary' }],
              content: [{ type: 'reasoning_text', text: 'Recovered CoT' }],
            },
          },
        },
        { event: 'response.completed', data: { type: 'response.completed', response: { status: 'completed' } } },
      ]);
      return;
    }

    if (scenario === 3) {
      // P1-2a: two reasoning items + two function_call items emitted with distinct item.id and NO output_index
      writeSse(res, [
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'reasoning', id: 'rs_u1' } } },
        { event: 'response.reasoning_text.delta', data: { type: 'response.reasoning_text.delta', item_id: 'rs_u1', delta: 'First thought' } },
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'reasoning', id: 'rs_u2' } } },
        { event: 'response.reasoning_text.delta', data: { type: 'response.reasoning_text.delta', item_id: 'rs_u2', delta: 'Second thought' } },
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'function_call', id: 'fc_u1', call_id: 'call_u1', name: 'tool_a', arguments: '' } } },
        { event: 'response.function_call_arguments.delta', data: { type: 'response.function_call_arguments.delta', item_id: 'fc_u1', delta: '{"a":1}' } },
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'function_call', id: 'fc_u2', call_id: 'call_u2', name: 'tool_b', arguments: '' } } },
        { event: 'response.function_call_arguments.delta', data: { type: 'response.function_call_arguments.delta', item_id: 'fc_u2', delta: '{"b":2}' } },
        { event: 'response.completed', data: { type: 'response.completed', response: { status: 'completed' } } },
      ]);
      return;
    }

    if (scenario === 4) {
      // P1-2b: response.completed.output carries unstreamed reasoning & function_call at array indices 0 & 1 colliding with streamed output_index 0 & 1!
      writeSse(res, [
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', output_index: 0, item: { type: 'reasoning', id: 'rs_streamed' } } },
        { event: 'response.reasoning_text.delta', data: { type: 'response.reasoning_text.delta', output_index: 0, delta: 'Streamed CoT' } },
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', output_index: 1, item: { type: 'function_call', id: 'fc_streamed', call_id: 'call_s1', name: 'tool_a', arguments: '{"a":1}' } } },
        {
          event: 'response.completed',
          data: {
            type: 'response.completed',
            response: {
              status: 'completed',
              output: [
                { type: 'reasoning', id: 'rs_unstreamed', content: [{ type: 'reasoning_text', text: 'Unstreamed CoT' }] },
                { type: 'function_call', id: 'fc_unstreamed', call_id: 'call_s2', name: 'tool_b', arguments: '{"b":2}' },
              ],
            },
          },
        },
      ]);
      return;
    }

    if (scenario === 5) {
      // P2-1: unindexed output_text.delta followed by output_item.done(message) at output_index: 1 -> NO duplicate text!
      writeSse(res, [
        { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', delta: 'Hello world' } },
        {
          event: 'response.output_item.done',
          data: {
            type: 'response.output_item.done',
            output_index: 1,
            item: { type: 'message', id: 'msg_1', role: 'assistant', content: [{ type: 'output_text', text: 'Hello world' }] },
          },
        },
        {
          event: 'response.completed',
          data: {
            type: 'response.completed',
            response: {
              status: 'completed',
              output: [
                { type: 'message', id: 'msg_1', role: 'assistant', content: [{ type: 'output_text', text: 'Hello world' }] },
              ],
            },
          },
        },
      ]);
      return;
    }

    if (scenario === 6) {
      // Parity 1 (D5 on response.incomplete / finish === 'length'): toolChoice='none' MUST reject function_call even on max_output_tokens!
      writeSse(res, [
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', output_index: 0, item: { type: 'function_call', id: 'fc_trunc', call_id: 'call_trunc', name: 'tool_a', arguments: '{"a":' } } },
        {
          event: 'response.incomplete',
          data: {
            type: 'response.incomplete',
            response: { status: 'incomplete', incomplete_details: { reason: 'max_output_tokens' } },
          },
        },
      ]);
      return;
    }

    // Scenario 7 — Parity 2: interleaved encrypted-only reasoning + message + summary reasoning in response.completed.output preserves exact [reasoning_0, text, reasoning_2] order!
    writeSse(res, [
      {
        event: 'response.completed',
        data: {
          type: 'response.completed',
          response: {
            status: 'completed',
            output: [
              { type: 'reasoning', id: 'rs_0', summary: [], encrypted_content: 'ENC_0' },
              { type: 'message', id: 'msg_1', role: 'assistant', content: [{ type: 'output_text', text: 'Answer' }] },
              { type: 'reasoning', id: 'rs_2', summary: [{ type: 'summary_text', text: 'Sum 2' }], encrypted_content: 'ENC_2' },
            ],
          },
        },
      },
    ]);
  });

  const prov: Provider = {
    id: 'oai',
    type: 'openai-responses',
    baseUrl: `${baseUrl}/v1`,
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'gpt-5', contextTokens: 128000, maxOutputTokens: 2048 }],
  };

  const runOnce = async (payloadOverride: Partial<ModelPayload> = {}) => {
    const textDeltas: string[] = [];
    const reasoningDeltas: string[] = [];
    let result: Record<string, unknown> | undefined;
    for await (const ev of streamOpenaiResponses(
      {
        provider: prov,
        secret: 's',
        payload: {
          model: 'gpt-5',
          maxOutputTokens: 1024,
          messages: [{ role: 'user', content: 'test' }],
          ...payloadOverride,
        },
      },
      new AbortController().signal,
      prov.models[0],
    )) {
      if (ev.type === 'delta' && ev.kind === 'text') textDeltas.push(ev.text);
      if (ev.type === 'delta' && ev.kind === 'reasoning') reasoningDeltas.push(ev.text);
      if (ev.type === 'result') result = ev as unknown as Record<string, unknown>;
    }
    return { textDeltas, reasoningDeltas, result: result! };
  };

  // Scenario 1 (P1-1a)
  const r1 = await runOnce();
  assert.deepEqual(r1.result.blocks, [
    { type: 'reasoning', text: 'Summary', reasoningId: 'rs_empty_a' },
    { type: 'text', text: 'Done' },
  ]);
  const r1Block0 = (r1.result.blocks as Array<Record<string, unknown>>)[0]!;
  assert.equal(r1Block0.reasoningFormat, undefined);
  assert.equal(r1Block0.reasoningSummary, undefined);

  // Scenario 2 (P1-1b)
  const r2 = await runOnce();
  assert.deepEqual(r2.reasoningDeltas, ['Recovered CoT', 'Recovered summary']);
  assert.deepEqual(r2.result.blocks, [{
    type: 'reasoning',
    text: 'Recovered CoT',
    reasoningFormat: 'content',
    reasoningSummary: 'Recovered summary',
    reasoningId: 'rs_empty_b',
  }]);

  // Scenario 3 (P1-2a)
  const r3 = await runOnce();
  assert.deepEqual(r3.result.blocks, [
    { type: 'reasoning', text: 'First thought', reasoningFormat: 'content', reasoningId: 'rs_u1' },
    { type: 'reasoning', text: 'Second thought', reasoningFormat: 'content', reasoningId: 'rs_u2' },
  ]);
  assert.deepEqual(r3.result.toolCalls, [
    { id: 'call_u1', name: 'tool_a', arguments: '{"a":1}' },
    { id: 'call_u2', name: 'tool_b', arguments: '{"b":2}' },
  ]);

  // Scenario 4 (P1-2b)
  const r4 = await runOnce();
  assert.deepEqual(r4.result.blocks, [
    { type: 'reasoning', text: 'Streamed CoT', reasoningFormat: 'content', reasoningId: 'rs_streamed' },
    { type: 'reasoning', text: 'Unstreamed CoT', reasoningFormat: 'content', reasoningId: 'rs_unstreamed' },
  ]);
  assert.deepEqual(r4.result.toolCalls, [
    { id: 'call_s1', name: 'tool_a', arguments: '{"a":1}' },
    { id: 'call_s2', name: 'tool_b', arguments: '{"b":2}' },
  ]);

  // Scenario 5 (P2-1)
  const r5 = await runOnce();
  assert.equal(r5.result.text, 'Hello world');
  assert.deepEqual(r5.textDeltas, ['Hello world']);
  assert.deepEqual(r5.result.blocks, [{ type: 'text', text: 'Hello world' }]);

  // Scenario 6 (Parity 1: D5 on response.incomplete / max_output_tokens)
  await assert.rejects(
    () => runOnce({
      tools: [{ name: 'tool_a', description: 'A', parameters: { type: 'object', properties: {} } }],
      toolChoice: 'none',
    }),
    (err: unknown) => err instanceof ModelError && err.code === 'invalid-stream',
  );

  // Scenario 7 (Parity 2: interleaved encrypted-only reasoning block order)
  const r7 = await runOnce();
  assert.equal(r7.result.text, 'Answer');
  assert.deepEqual(r7.result.blocks, [
    { type: 'reasoning', text: '', reasoningId: 'rs_0', encryptedContent: 'ENC_0' },
    { type: 'text', text: 'Answer' },
    { type: 'reasoning', text: 'Sum 2', reasoningId: 'rs_2', encryptedContent: 'ENC_2' },
  ]);
});
