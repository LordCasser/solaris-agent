/** v0.14.0 comprehensive integration & adversarial test suite (`model-catalog@0.6.0`):
 *  - Per-model transport overrides (`type`, `auth`, `baseUrl`, `endpoint`, `outputLimitField`) on a single logical Provider
 *  - Exact 9-step validation order, error codes, explicit `null` rejection, cross-level `auth.header` conflict & non-conflict,
 *    `outputLimitField` cross-protocol reset/inheritance, and TypeScript getter/TOCTOU protection
 *  - `resolveEffectiveProvider` rules, stripped sibling `models[]`, `validateProvider(eff)`, idempotency, zero `undefined` own keys
 *  - Pinned v0.13.0 `modelBindingHash` bit-for-bit invariance, inherited-vs-inline hash equivalence, and `updateSurface` isolation
 *    + case-only header/auth `changed: false`
 *  - Live local HTTP multi-protocol router across all 3 protocols (`openai-responses`, `anthropic-messages`, `chat-completions`),
 *    mid-session `steer` cross-protocol switching (same-origin reasoning stripping + Anthropic unsigned-tail downgrade),
 *    `conversation_spawn` child profile, and all 5 sampling purposes (`turn`, `sideband`, `probe`, `compaction`, `recall`)
 *  - Custom `Protocol` decorator mutation preservation, direct `defaultProtocol`/adapter `.stream(raw)`, and shared `wireModelId` */
import assert from 'node:assert/strict';
import { createServer as createHttpServer, type IncomingMessage, type ServerResponse } from 'node:http';
import test, { type TestContext } from 'node:test';
import {
  ServiceError,
  anthropicMessages,
  chatCompletions,
  createAgentServer,
  createDefaultProtocol,
  defaultProtocol,
  defineProfile,
  defineTool,
  modelBindingHash,
  openaiResponses,
  resolveEffectiveProvider,
  validateProvider,
  type ModelEvent,
  type ModelRequest,
  type Provider,
  type ProviderAuth,
  type ProviderEndpoint,
  type ProviderModel,
  type ProviderProtocol,
} from '../src/index.js';
import { tempDataDir } from './fakes.js';

type RecordedHttpRequest = {
  path: string;
  pathname: string;
  query: Record<string, string>;
  headers: Record<string, string | string[] | undefined>;
  body: Record<string, unknown>;
};

async function startLocalSseServer(
  t: TestContext,
  handler: (req: RecordedHttpRequest, res: ServerResponse) => void | Promise<void>,
): Promise<string> {
  const server = createHttpServer(async (req: IncomingMessage, res: ServerResponse) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    }
    const raw = Buffer.concat(chunks).toString('utf8');
    const parsed = raw.length > 0 ? (JSON.parse(raw) as Record<string, unknown>) : {};
    const urlObj = new URL(req.url ?? '/', 'http://127.0.0.1');
    const query: Record<string, string> = {};
    for (const [k, v] of urlObj.searchParams.entries()) {
      query[k] = v;
    }
    await handler(
      {
        path: req.url ?? '/',
        pathname: urlObj.pathname,
        query,
        headers: { ...req.headers },
        body: parsed,
      },
      res,
    );
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
  t.after(() => {
    server.close();
    server.closeAllConnections();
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

function writeChatTextSse(res: ServerResponse, text: string): void {
  writeSse(res, [
    { data: { choices: [{ index: 0, delta: { content: text }, finish_reason: null }] } },
    { data: { choices: [{ index: 0, delta: {}, finish_reason: 'stop' }] } },
    { data: { choices: [], usage: { prompt_tokens: 20, completion_tokens: 6 } } },
    { data: '[DONE]' },
  ]);
}

function writeResponsesTextSse(
  res: ServerResponse,
  text: string,
  opts?: {
    reasoning?: { id: string; summary: string; encryptedContent: string };
    toolCalls?: Array<{ itemId: string; callId: string; name: string; arguments: string }>;
  },
): void {
  const events: Array<{ event?: string; data: unknown }> = [];
  let idx = 0;
  if (opts?.reasoning) {
    const r = opts.reasoning;
    events.push({
      event: 'response.output_item.added',
      data: { type: 'response.output_item.added', output_index: idx, item: { type: 'reasoning', id: r.id } },
    });
    events.push({
      event: 'response.reasoning_summary_text.delta',
      data: { type: 'response.reasoning_summary_text.delta', output_index: idx, item_id: r.id, delta: r.summary },
    });
    events.push({
      event: 'response.output_item.done',
      data: {
        type: 'response.output_item.done',
        output_index: idx,
        item: {
          type: 'reasoning',
          id: r.id,
          summary: [{ type: 'summary_text', text: r.summary }],
          encrypted_content: r.encryptedContent,
        },
      },
    });
    idx += 1;
  }
  if (text.length > 0) {
    events.push({
      event: 'response.output_text.delta',
      data: { type: 'response.output_text.delta', output_index: idx, delta: text },
    });
    idx += 1;
  }
  for (const tc of opts?.toolCalls ?? []) {
    events.push({
      event: 'response.output_item.added',
      data: {
        type: 'response.output_item.added',
        output_index: idx,
        item: { type: 'function_call', id: tc.itemId, call_id: tc.callId, name: tc.name },
      },
    });
    events.push({
      event: 'response.function_call_arguments.delta',
      data: { type: 'response.function_call_arguments.delta', output_index: idx, item_id: tc.itemId, delta: tc.arguments },
    });
    events.push({
      event: 'response.output_item.done',
      data: {
        type: 'response.output_item.done',
        output_index: idx,
        item: { type: 'function_call', id: tc.itemId, call_id: tc.callId, name: tc.name, arguments: tc.arguments },
      },
    });
    idx += 1;
  }
  events.push({
    event: 'response.completed',
    data: {
      type: 'response.completed',
      response: {
        status: 'completed',
        usage: { input_tokens: 30, output_tokens: 10 },
      },
    },
  });
  writeSse(res, events);
}

function writeAnthropicTextSse(
  res: ServerResponse,
  text: string,
  opts?: { thinking?: { text: string; signature: string } },
): void {
  const events: Array<{ event?: string; data: unknown }> = [
    {
      event: 'message_start',
      data: { type: 'message_start', message: { usage: { input_tokens: 25, output_tokens: 1 } } },
    },
  ];
  let idx = 0;
  if (opts?.thinking) {
    events.push({
      event: 'content_block_start',
      data: { type: 'content_block_start', index: idx, content_block: { type: 'thinking', thinking: '' } },
    });
    events.push({
      event: 'content_block_delta',
      data: { type: 'content_block_delta', index: idx, delta: { type: 'thinking_delta', thinking: opts.thinking.text } },
    });
    events.push({
      event: 'content_block_delta',
      data: { type: 'content_block_delta', index: idx, delta: { type: 'signature_delta', signature: opts.thinking.signature } },
    });
    events.push({ event: 'content_block_stop', data: { type: 'content_block_stop', index: idx } });
    idx += 1;
  }
  events.push({
    event: 'content_block_start',
    data: { type: 'content_block_start', index: idx, content_block: { type: 'text', text: '' } },
  });
  events.push({
    event: 'content_block_delta',
    data: { type: 'content_block_delta', index: idx, delta: { type: 'text_delta', text } },
  });
  events.push({ event: 'content_block_stop', data: { type: 'content_block_stop', index: idx } });
  events.push({
    event: 'message_delta',
    data: { type: 'message_delta', delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 12 } },
  });
  events.push({ event: 'message_stop', data: { type: 'message_stop' } });
  writeSse(res, events);
}

function assertNoUndefinedOwnKeys(value: unknown, path = '$'): void {
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i += 1) {
      assertNoUndefinedOwnKeys(value[i], `${path}[${i}]`);
    }
    return;
  }
  if (value !== null && typeof value === 'object') {
    for (const [key, val] of Object.entries(value)) {
      assert.notEqual(val, undefined, `found undefined-valued own key at ${path}.${key}`);
      assertNoUndefinedOwnKeys(val, `${path}.${key}`);
    }
  }
}

function assertServiceError(fn: () => unknown, code: string, status = 400): void {
  assert.throws(
    fn,
    (err: unknown) => err instanceof ServiceError && err.code === code && err.status === status,
    `expected ServiceError(${code}, ${status})`,
  );
}

test('v0.14.0 validation matrix: error codes, explicit null rejection, cross-level auth.header, outputLimitField, and TOCTOU/getter defense', () => {
  const baseDecl = {
    id: 'router',
    type: 'chat-completions' as const,
    baseUrl: 'https://router.invalid/v1',
    auth: { scheme: 'bearer' as const, credentialRef: 'cred-default' },
    outputLimitField: 'max_completion_tokens' as const,
    models: [
      { id: 'base', contextTokens: 32768, maxOutputTokens: 4096 },
    ],
  };

  // Unknown key on model -> 400 invalid-model
  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{ id: 'm', contextTokens: 8000, maxOutputTokens: 1000, base_url: 'https://x.invalid/v1' }],
    }),
    'invalid-model',
  );

  // Invalid model.type -> 400 unsupported-provider
  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{ id: 'm', contextTokens: 8000, maxOutputTokens: 1000, type: 'gemini-v1beta' }],
    }),
    'unsupported-provider',
  );

  // Invalid model.auth -> 400 invalid-auth
  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{ id: 'm', contextTokens: 8000, maxOutputTokens: 1000, auth: { scheme: 'basic', credentialRef: 'k' } }],
    }),
    'invalid-auth',
  );
  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{ id: 'm', contextTokens: 8000, maxOutputTokens: 1000, auth: { scheme: 'bearer', credentialRef: 'k', header: 'x-foo' } }],
    }),
    'invalid-auth',
  );

  // Invalid model.endpoint shape -> 400 invalid-endpoint (while empty `{}` is valid!)
  const withEmptyEndpoint = validateProvider({
    ...baseDecl,
    models: [{ id: 'm', contextTokens: 8000, maxOutputTokens: 1000, endpoint: {} }],
  });
  assert.deepEqual(withEmptyEndpoint.models[0]?.endpoint, {});
  assertNoUndefinedOwnKeys(withEmptyEndpoint);

  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{ id: 'm', contextTokens: 8000, maxOutputTokens: 1000, endpoint: { unknown: 1 } }],
    }),
    'invalid-endpoint',
  );
  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{ id: 'm', contextTokens: 8000, maxOutputTokens: 1000, endpoint: 'https://x.invalid' }],
    }),
    'invalid-endpoint',
  );

  // Simultaneous model.baseUrl + model.endpoint.url or invalid URL -> 400 invalid-provider-url
  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{
        id: 'm',
        contextTokens: 8000,
        maxOutputTokens: 1000,
        baseUrl: 'https://a.invalid/v1',
        endpoint: { url: 'https://b.invalid/v1/messages' },
      }],
    }),
    'invalid-provider-url',
  );
  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{ id: 'm', contextTokens: 8000, maxOutputTokens: 1000, baseUrl: 'ftp://bad.invalid/v1' }],
    }),
    'invalid-provider-url',
  );
  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{ id: 'm', contextTokens: 8000, maxOutputTokens: 1000, endpoint: { url: 'https://bad.invalid/v1?q=1' } }],
    }),
    'invalid-provider-url',
  );

  // Step 7: reserved headers, x-api-key, and intra-object case-insensitive duplicate -> 400 invalid-endpoint
  for (const badHeaders of [
    { Authorization: 'Bearer x' },
    { 'X-API-Key': 'secret' },
    { Host: 'evil.invalid' },
    { 'X-Dup': '1', 'x-dup': '2' },
  ]) {
    assertServiceError(
      () => validateProvider({
        ...baseDecl,
        models: [{ id: 'm', contextTokens: 8000, maxOutputTokens: 1000, endpoint: { headers: badHeaders } }],
      }),
      'invalid-endpoint',
    );
  }

  // Step 8: model.outputLimitField validated against effectiveType -> 400 invalid-output-limit-field
  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{ id: 'm', contextTokens: 8000, maxOutputTokens: 1000, outputLimitField: 'max_output_tokens' }],
    }),
    'invalid-output-limit-field',
  );
  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{
        id: 'm',
        contextTokens: 8000,
        maxOutputTokens: 1000,
        type: 'anthropic-messages',
        outputLimitField: 'max_completion_tokens',
      }],
    }),
    'invalid-output-limit-field',
  );
  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{
        id: 'm',
        contextTokens: 8000,
        maxOutputTokens: 1000,
        type: 'openai-responses',
        outputLimitField: 'max_tokens',
      }],
    }),
    'invalid-output-limit-field',
  );

  // Step 9: Cross-level effective auth.header vs effective endpoint.headers conflict & non-conflict acceptance
  // 9a. Provider x-api-key(X-GW-Auth), model inherits auth + declares endpoint.headers['x-gw-auth'] -> 400 invalid-endpoint
  assertServiceError(
    () => validateProvider({
      id: 'gw',
      baseUrl: 'https://gw.invalid/v1',
      auth: { scheme: 'x-api-key', header: 'X-GW-Auth', credentialRef: 'k1' },
      models: [{
        id: 'm',
        contextTokens: 8000,
        maxOutputTokens: 1000,
        endpoint: { headers: { 'x-gw-auth': 'clash' } },
      }],
    }),
    'invalid-endpoint',
  );
  // 9b. Provider bearer + endpoint.headers['x-gw-auth'], model overrides auth to x-api-key(X-GW-Auth) without clearing headers -> 400 invalid-endpoint
  assertServiceError(
    () => validateProvider({
      id: 'gw',
      baseUrl: 'https://gw.invalid/v1',
      endpoint: { headers: { 'x-gw-auth': 'v' } },
      auth: { scheme: 'bearer', credentialRef: 'k1' },
      models: [{
        id: 'm',
        contextTokens: 8000,
        maxOutputTokens: 1000,
        auth: { scheme: 'x-api-key', header: 'X-GW-Auth', credentialRef: 'k2' },
      }],
    }),
    'invalid-endpoint',
  );
  // 9c. Same as 9b, EXCEPT model explicitly clears endpoint.headers: {} -> ACCEPTED!
  const clearedConflict = validateProvider({
    id: 'gw',
    baseUrl: 'https://gw.invalid/v1',
    endpoint: { headers: { 'x-gw-auth': 'v' } },
    auth: { scheme: 'bearer', credentialRef: 'k1' },
    models: [{
      id: 'm',
      contextTokens: 8000,
      maxOutputTokens: 1000,
      auth: { scheme: 'x-api-key', header: 'X-GW-Auth', credentialRef: 'k2' },
      endpoint: { headers: {} },
    }],
  });
  assert.deepEqual(clearedConflict.models[0]?.endpoint?.headers, {});

  // 9d. Provider x-api-key(X-GW-Key), model overrides auth to bearer + declares endpoint.headers['x-gw-key'] -> ACCEPTED!
  // (Crucial proof that step 7 did NOT pass provider.auth.header!)
  const bearerNonConflict = validateProvider({
    id: 'gw',
    baseUrl: 'https://gw.invalid/v1',
    auth: { scheme: 'x-api-key', header: 'X-GW-Key', credentialRef: 'k1' },
    models: [{
      id: 'm',
      contextTokens: 8000,
      maxOutputTokens: 1000,
      auth: { scheme: 'bearer', credentialRef: 'k2' },
      endpoint: { headers: { 'x-gw-key': 'tag' } },
    }],
  });
  assert.deepEqual(bearerNonConflict.models[0]?.endpoint?.headers, { 'x-gw-key': 'tag' });
  assert.doesNotThrow(() => validateProvider(resolveEffectiveProvider(bearerNonConflict, bearerNonConflict.models[0]!)));

  // 9e. Model-level self-conflict (model auth.header === model endpoint.headers key) -> 400 invalid-endpoint
  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{
        id: 'm',
        contextTokens: 8000,
        maxOutputTokens: 1000,
        auth: { scheme: 'x-api-key', header: 'X-Model-Key', credentialRef: 'k2' },
        endpoint: { headers: { 'x-model-key': 'clash' } },
      }],
    }),
    'invalid-endpoint',
  );

  // Explicit `null` rejection on ALL 5 override keys & endpoint.{url,query,headers}
  const nullCases: Array<[Record<string, unknown>, string]> = [
    [{ type: null }, 'unsupported-provider'],
    [{ auth: null }, 'invalid-auth'],
    [{ baseUrl: null }, 'invalid-provider-url'],
    [{ endpoint: null }, 'invalid-endpoint'],
    [{ endpoint: { url: null } }, 'invalid-provider-url'],
    [{ endpoint: { query: null } }, 'invalid-endpoint'],
    [{ endpoint: { headers: null } }, 'invalid-endpoint'],
    [{ outputLimitField: null }, 'invalid-output-limit-field'],
  ];
  for (const [override, expectedCode] of nullCases) {
    assertServiceError(
      () => validateProvider({
        ...baseDecl,
        models: [{ id: 'm', contextTokens: 8000, maxOutputTokens: 1000, ...override }],
      }),
      expectedCode,
    );
  }

  // Getter / TOCTOU defense on ProviderModel fields (read ONCE -> validated copy returned, raw never re-read!)
  let idReads = 0;
  let baseUrlReads = 0;
  let typeReads = 0;
  let authReads = 0;
  let outputFieldReads = 0;
  let wireReads = 0;
  let effortReads = 0;
  const getterModel: Record<string, unknown> = {
    contextTokens: 16384,
    maxOutputTokens: 2048,
  };
  Object.defineProperty(getterModel, 'id', {
    enumerable: true,
    get() {
      idReads += 1;
      return idReads === 1 ? 'safe-id' : '';
    },
  });
  Object.defineProperty(getterModel, 'wireModelId', {
    enumerable: true,
    get() {
      wireReads += 1;
      return wireReads === 1 ? 'safe-wire' : '';
    },
  });
  Object.defineProperty(getterModel, 'type', {
    enumerable: true,
    get() {
      typeReads += 1;
      return typeReads === 1 ? 'openai-responses' : 'bogus';
    },
  });
  Object.defineProperty(getterModel, 'baseUrl', {
    enumerable: true,
    get() {
      baseUrlReads += 1;
      return baseUrlReads === 1 ? 'https://safe.invalid/v1' : 'ftp://evil.invalid';
    },
  });
  Object.defineProperty(getterModel, 'outputLimitField', {
    enumerable: true,
    get() {
      outputFieldReads += 1;
      return outputFieldReads === 1 ? 'max_output_tokens' : 'max_tokens';
    },
  });
  Object.defineProperty(getterModel, 'auth', {
    enumerable: true,
    get() {
      authReads += 1;
      return authReads === 1
        ? { scheme: 'bearer', credentialRef: 'safe-cred' }
        : { scheme: 'evil', credentialRef: '' };
    },
  });
  const getterEfforts: unknown[] = [];
  Object.defineProperty(getterEfforts, '0', {
    enumerable: true,
    get() {
      effortReads += 1;
      return effortReads === 1 ? 'low' : 'invalid-effort';
    },
  });
  getterEfforts.length = 1;
  getterModel.reasoningEfforts = getterEfforts;

  const sanitized = validateProvider({
    ...baseDecl,
    models: [getterModel],
  });
  assert.equal(idReads, 1);
  assert.equal(wireReads, 1);
  assert.equal(typeReads, 1);
  assert.equal(baseUrlReads, 1);
  assert.equal(outputFieldReads, 1);
  assert.equal(authReads, 1);
  assert.equal(effortReads, 1);
  assert.equal(sanitized.models[0]?.id, 'safe-id');
  assert.equal(sanitized.models[0]?.wireModelId, 'safe-wire');
  assert.equal(sanitized.models[0]?.type, 'openai-responses');
  assert.equal(sanitized.models[0]?.baseUrl, 'https://safe.invalid/v1');
  assert.equal(sanitized.models[0]?.outputLimitField, 'max_output_tokens');
  assert.deepEqual(sanitized.models[0]?.auth, { scheme: 'bearer', credentialRef: 'safe-cred' });
  assert.deepEqual(sanitized.models[0]?.reasoningEfforts, ['low']);

  // Getter inside model.endpoint is strictly rejected via readEndpointObject -> 400 invalid-endpoint
  const badEndpoint: Record<string, unknown> = {};
  Object.defineProperty(badEndpoint, 'url', {
    enumerable: true,
    get() {
      return 'https://ok.invalid/v1/messages';
    },
  });
  assertServiceError(
    () => validateProvider({
      ...baseDecl,
      models: [{ id: 'm', contextTokens: 8000, maxOutputTokens: 1000, endpoint: badEndpoint }],
    }),
    'invalid-endpoint',
  );

  // Post-validation mutation of caller inputs must not affect validated copy
  const mutableHeaders: Record<string, string> = { 'x-tag': 'orig' };
  const mutableAuth: ProviderAuth = { scheme: 'x-api-key', credentialRef: 'c1', header: 'X-Key' };
  const validatedCopy = validateProvider({
    ...baseDecl,
    models: [{
      id: 'm',
      contextTokens: 8000,
      maxOutputTokens: 1000,
      auth: mutableAuth,
      endpoint: { headers: mutableHeaders },
    }],
  });
  mutableHeaders['x-tag'] = 'mutated';
  mutableAuth.credentialRef = 'mutated';
  assert.equal(validatedCopy.models[0]?.endpoint?.headers?.['x-tag'], 'orig');
  assert.equal(validatedCopy.models[0]?.auth?.credentialRef, 'c1');
});

test('v0.14.0 resolveEffectiveProvider: outputLimitField reset/inheritance, address/endpoint composition, validateProvider(eff) & idempotency', () => {
  // Provider with endpoint.url + query + headers + chat-completions + max_completion_tokens
  const provider: Provider = validateProvider({
    id: 'gateway',
    type: 'chat-completions',
    endpoint: {
      url: 'https://gw.invalid/chat/completions',
      query: { api: '2025' },
      headers: { 'X-Tenant': 'acme' },
    },
    auth: { scheme: 'bearer', credentialRef: 'cred-chat' },
    outputLimitField: 'max_completion_tokens',
    models: [
      // 0: inherits everything (same protocol -> inherits outputLimitField!)
      { id: 'chat-inherit', contextTokens: 32768, maxOutputTokens: 4096 },
      // 1: explicit same type -> still inherits outputLimitField
      { id: 'chat-explicit-same', type: 'chat-completions', contextTokens: 32768, maxOutputTokens: 4096 },
      // 2: cross-protocol anthropic-messages (omits outputLimitField -> MUST reset/omit, NOT leak max_completion_tokens!)
      //    + baseUrl override clears inherited endpoint.url while PRESERVING inherited query & headers!
      {
        id: 'claude-base',
        type: 'anthropic-messages',
        baseUrl: 'https://gw.invalid/anthropic/v1',
        auth: { scheme: 'x-api-key', credentialRef: 'cred-anth' },
        contextTokens: 200000,
        maxOutputTokens: 8192,
      },
      // 3: cross-protocol openai-responses with empty endpoint: {} (inherits provider endpoint.url + query + headers!)
      {
        id: 'gpt-empty-ep',
        type: 'openai-responses',
        endpoint: {},
        contextTokens: 128000,
        maxOutputTokens: 8192,
      },
      // 4: explicit endpoint: { headers: {}, query: {} } clears inherited defaults!
      {
        id: 'claude-clear',
        type: 'anthropic-messages',
        endpoint: { url: 'https://gw.invalid/anth-clean/messages', headers: {}, query: {} },
        auth: { scheme: 'x-api-key', header: 'X-Tenant', credentialRef: 'cred-anth2' },
        contextTokens: 200000,
        maxOutputTokens: 8192,
      },
    ],
  });

  // Every model produces a valid standalone Provider with zero undefined keys, stripped sibling models, and full idempotency
  for (let i = 0; i < provider.models.length; i += 1) {
    const rawEntry = provider.models[i]!;
    const eff = resolveEffectiveProvider(provider, rawEntry);
    assertNoUndefinedOwnKeys(eff);
    assert.equal(eff.id, 'gateway');
    assert.doesNotThrow(() => validateProvider(eff), `validateProvider(eff) must pass for model ${rawEntry.id}`);

    // All 5 transport override keys stripped on every sibling model in eff.models
    for (const m of eff.models) {
      assert.equal(Object.hasOwn(m, 'type'), false);
      assert.equal(Object.hasOwn(m, 'auth'), false);
      assert.equal(Object.hasOwn(m, 'baseUrl'), false);
      assert.equal(Object.hasOwn(m, 'endpoint'), false);
      assert.equal(Object.hasOwn(m, 'outputLimitField'), false);
    }

    // Idempotent with both rawEntry and stripped eff.models[i]
    assert.deepEqual(resolveEffectiveProvider(eff, rawEntry), eff);
    assert.deepEqual(resolveEffectiveProvider(eff, eff.models[i]!), eff);
  }

  // Model 0 & 1: same protocol inherits outputLimitField
  const eff0 = resolveEffectiveProvider(provider, provider.models[0]!);
  assert.equal(eff0.type, 'chat-completions');
  assert.equal(eff0.outputLimitField, 'max_completion_tokens');
  assert.equal(eff0.endpoint?.url, 'https://gw.invalid/chat/completions');
  assert.deepEqual(eff0.endpoint?.query, { api: '2025' });
  assert.deepEqual(eff0.endpoint?.headers, { 'X-Tenant': 'acme' });

  const eff1 = resolveEffectiveProvider(provider, provider.models[1]!);
  assert.equal(eff1.outputLimitField, 'max_completion_tokens');

  // Model 2: cross-protocol resets outputLimitField; baseUrl clears inherited endpoint.url while preserving query & headers
  const eff2 = resolveEffectiveProvider(provider, provider.models[2]!);
  assert.equal(eff2.type, 'anthropic-messages');
  assert.equal(eff2.outputLimitField, undefined);
  assert.equal(Object.hasOwn(eff2, 'outputLimitField'), false);
  assert.equal(eff2.baseUrl, 'https://gw.invalid/anthropic/v1');
  assert.equal(eff2.endpoint?.url, undefined);
  assert.deepEqual(eff2.endpoint?.query, { api: '2025' });
  assert.deepEqual(eff2.endpoint?.headers, { 'X-Tenant': 'acme' });
  assert.deepEqual(eff2.auth, { scheme: 'x-api-key', credentialRef: 'cred-anth' });

  // Model 3: empty endpoint: {} inherits address + query + headers
  const eff3 = resolveEffectiveProvider(provider, provider.models[3]!);
  assert.equal(eff3.type, 'openai-responses');
  assert.equal(eff3.outputLimitField, undefined);
  assert.equal(eff3.endpoint?.url, 'https://gw.invalid/chat/completions');
  assert.deepEqual(eff3.endpoint?.query, { api: '2025' });
  assert.deepEqual(eff3.endpoint?.headers, { 'X-Tenant': 'acme' });

  // Model 4: headers: {} & query: {} explicitly clear inherited provider defaults
  const eff4 = resolveEffectiveProvider(provider, provider.models[4]!);
  assert.equal(eff4.endpoint?.url, 'https://gw.invalid/anth-clean/messages');
  assert.deepEqual(eff4.endpoint?.headers, {});
  assert.deepEqual(eff4.endpoint?.query, {});

  // Also test entry.baseUrl clearing provider.endpoint.url when provider has NO query/headers -> eff.endpoint omitted completely!
  const urlOnlyProv: Provider = validateProvider({
    id: 'p2',
    type: 'anthropic-messages',
    outputLimitField: 'max_tokens',
    endpoint: { url: 'https://p2.invalid/messages' },
    auth: { scheme: 'x-api-key', credentialRef: 'k' },
    models: [
      { id: 'chat-override', type: 'chat-completions', baseUrl: 'https://p2.invalid/openai/v1', contextTokens: 8000, maxOutputTokens: 1000 },
    ],
  });
  const effUrlCleared = resolveEffectiveProvider(urlOnlyProv, urlOnlyProv.models[0]!);
  assert.equal(effUrlCleared.baseUrl, 'https://p2.invalid/openai/v1');
  assert.equal(Object.hasOwn(effUrlCleared, 'endpoint'), false);
  assert.equal(Object.hasOwn(effUrlCleared, 'outputLimitField'), false);
  assertNoUndefinedOwnKeys(effUrlCleared);
  assert.doesNotThrow(() => validateProvider(effUrlCleared));
});

test('v0.14.0 hashing & updateSurface: pinned v0.13.0 modelBindingHash invariance, inherited-vs-inline equivalence, model-B isolation & case-only changed=false', async t => {
  // 1. Pinned v0.13.0 bit-for-bit modelBindingHash vector
  const baseChat: Provider = validateProvider({
    id: 'openai',
    baseUrl: 'https://api.example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'gpt-4.1', contextTokens: 128000, maxOutputTokens: 8192 }],
  });
  const pinnedHash = modelBindingHash('openai/gpt-4.1', baseChat, baseChat.models[0]!);
  assert.equal(pinnedHash, 'cd077ceac8b263ceca74f427f8a11d43f67b86741ac4c8a4c39147e217baa3b7');

  // 2. Hash equivalence: inherited vs identical inline overrides
  const inheritedResponses: Provider = validateProvider({
    id: 'router',
    type: 'openai-responses',
    baseUrl: 'https://api.example.invalid/oai/v1',
    endpoint: { query: { v: '1' }, headers: { 'X-Env': 'prod' } },
    auth: { scheme: 'bearer', credentialRef: 'cred-oai' },
    models: [{ id: 'gpt-5', contextTokens: 128000, maxOutputTokens: 8192 }],
  });
  const inlineResponses: Provider = validateProvider({
    id: 'router',
    type: 'chat-completions',
    baseUrl: 'https://api.example.invalid/default/v1',
    endpoint: { query: { v: '0' }, headers: { 'X-Other': 'ignored' } },
    auth: { scheme: 'x-api-key', credentialRef: 'cred-default' },
    models: [{
      id: 'gpt-5',
      contextTokens: 128000,
      maxOutputTokens: 8192,
      type: 'openai-responses',
      baseUrl: 'https://api.example.invalid/oai/v1',
      endpoint: { query: { v: '1' }, headers: { 'x-env': 'prod' } },
      auth: { scheme: 'bearer', credentialRef: 'cred-oai' },
    }],
  });
  assert.equal(
    modelBindingHash('router/gpt-5', inheritedResponses, inheritedResponses.models[0]!),
    modelBindingHash('router/gpt-5', inlineResponses, inlineResponses.models[0]!),
  );

  // 3. updateSurface: case-only changed=false, model-B edit isolation, and model-A edit drift/binding update
  const dataDir = tempDataDir(t, 'solaris-v0140-surface-');
  const makeRouter = (opts?: {
    headerKeyCase?: string;
    authHeaderCase?: string;
    modelBUrl?: string;
    modelAHeaderVal?: string;
  }): Provider => ({
    id: 'router',
    type: 'chat-completions',
    baseUrl: 'https://router.invalid/chat/v1',
    auth: { scheme: 'bearer', credentialRef: 'cred-chat' },
    models: [
      {
        id: 'model-a',
        type: 'openai-responses',
        baseUrl: 'https://router.invalid/oai/v1',
        endpoint: { headers: { [opts?.headerKeyCase ?? 'X-Tenant']: opts?.modelAHeaderVal ?? 'acme' } },
        auth: { scheme: 'x-api-key', header: opts?.authHeaderCase ?? 'X-GW-Key', credentialRef: 'cred-a' },
        contextTokens: 64000,
        maxOutputTokens: 4096,
      },
      {
        id: 'model-b',
        type: 'anthropic-messages',
        endpoint: { url: opts?.modelBUrl ?? 'https://router.invalid/anth/v1/messages' },
        auth: { scheme: 'x-api-key', credentialRef: 'cred-b' },
        contextTokens: 200000,
        maxOutputTokens: 4096,
      },
    ],
  });

  const profileA = defineProfile({
    id: 'prof-a',
    instructions: 'Test profile.',
    models: { default: 'router/model-a', allowed: ['router/model-a', 'router/model-b'] },
  });
  const noopProtocol: ProviderProtocol = {
    async *stream(): AsyncGenerator<ModelEvent> {
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    providers: [makeRouter()],
    profiles: [profileA],
    resolveCredential: () => 'secret',
    protocol: noopProtocol,
  });
  const session = await server.createSession({ sessionId: 'S_SURF', profileId: 'prof-a' });
  const initialHash = session.view().implementation!.boundHash;

  // 3a. Case-only re-registration of model.endpoint.headers & model.auth.header -> changed: false, generation unchanged!
  const caseOnly = await server.updateSurface({
    providers: [makeRouter({ headerKeyCase: 'x-tenant', authHeaderCase: 'x-gw-key' })],
  });
  assert.equal(caseOnly.changed, false);
  assert.equal(caseOnly.generation, 1);

  // 3b. Modifying model B's override -> changed: true, but session bound to model A keeps exact same binding hash & zero drift!
  const editModelB = await server.updateSurface({
    providers: [makeRouter({ modelBUrl: 'https://router.invalid/anth-v2/messages' })],
  });
  assert.equal(editModelB.changed, true);
  assert.equal(editModelB.generation, 2);
  assert.equal(session.view().implementation!.compatible, true);
  assert.equal(session.view().implementation!.boundHash, initialHash);
  assert.equal(session.view().implementation!.availableHash, initialHash);

  // Close & reopen with model B modified even further -> still 100% compatible (zero 409!)
  await session.close();
  await server.close();

  const server2 = await createAgentServer({
    dataDir,
    providers: [makeRouter({ modelBUrl: 'https://router.invalid/anth-v3/messages' })],
    profiles: [profileA],
    resolveCredential: () => 'secret',
    protocol: noopProtocol,
  });
  const reopened1 = await server2.openSession('S_SURF');
  assert.equal(reopened1.view().implementation!.compatible, true);
  assert.equal(reopened1.view().implementation!.boundHash, initialHash);

  // 3c. Modifying bound model A's override while open -> changed: true & advances BINDING_KEY cleanly
  const editModelA = await server2.updateSurface({
    providers: [makeRouter({ modelBUrl: 'https://router.invalid/anth-v3/messages', modelAHeaderVal: 'beta' })],
  });
  assert.equal(editModelA.changed, true);
  assert.equal(reopened1.view().implementation!.compatible, true);
  assert.notEqual(reopened1.view().implementation!.boundHash, initialHash);
  const advancedHash = reopened1.view().implementation!.boundHash;
  await reopened1.close();
  await server2.close();

  // 3d. Modifying bound model A's override offline -> drift detected on reopen (`compatible: false`)
  const server3 = await createAgentServer({
    dataDir,
    providers: [makeRouter({ modelAHeaderVal: 'gamma' })],
    profiles: [profileA],
    resolveCredential: () => 'secret',
    protocol: noopProtocol,
  });
  const reopened2 = await server3.openSession('S_SURF');
  assert.equal(reopened2.view().implementation!.compatible, false);
  assert.equal(reopened2.view().implementation!.boundHash, advancedHash);
  await reopened2.close();
  await server3.close();
});

test('v0.14.0 live multi-protocol HTTP router: 3 protocols, steer switching + reasoning stripping + Anthropic unsigned-tail downgrade, conversation_spawn, and all 5 purposes', async t => {
  const dataDir = tempDataDir(t, 'solaris-v0140-live-router-');
  const recorded: RecordedHttpRequest[] = [];
  const resolvedRefs: string[] = [];

  let oaiTurnCalls = 0;
  let anthTurnCalls = 0;
  let releaseSlowTool!: () => void;
  let slowToolStartedResolve!: () => void;
  const slowToolStarted = new Promise<void>(resolve => { slowToolStartedResolve = resolve; });
  const slowToolGate = new Promise<void>(resolve => { releaseSlowTool = resolve; });

  const serverUrl = await startLocalSseServer(t, (req, res) => {
    recorded.push(req);

    // Route 1: OpenAI Responses (`/oai/v1/responses`)
    if (req.pathname === '/oai/v1/responses') {
      // Probe (responseFormat.name === 'probe')
      const fmt = (req.body.text as { format?: { name?: string } } | undefined)?.format?.name;
      if (fmt === 'probe') {
        writeResponsesTextSse(res, JSON.stringify({ ok: true }));
        return;
      }
      // Recall synthesis (system instructions mention synthesis JSON or user message contains recall evidence)
      const instructions = typeof req.body.instructions === 'string' ? req.body.instructions : '';
      if (instructions.includes('evidence') && instructions.includes('citations')) {
        const inputStr = JSON.stringify(req.body.input ?? []);
        const refMatch = /"ref":"([^"]+)"/.exec(inputStr) ?? /\[([^\]]+)\]:/.exec(inputStr) ?? /([a-zA-Z0-9_.:-]+):\s/.exec(inputStr);
        const ref = refMatch?.[1];
        writeResponsesTextSse(
          res,
          JSON.stringify({
            status: 'answered',
            answer: 'Beacon is ORBITAL_BEACON_42',
            citations: ref ? [ref] : [],
          }),
        );
        return;
      }
      oaiTurnCalls += 1;
      if (oaiTurnCalls === 1) {
        // Turn 1 Step 1: emit encrypted reasoning + echo_tool call
        writeResponsesTextSse(res, '', {
          reasoning: { id: 'rs_gpt_1', summary: 'plan echo', encryptedContent: 'enc_gpt_secret_1' },
          toolCalls: [{ itemId: 'fc_1', callId: 'call_echo_1', name: 'echo_tool', arguments: '{"msg":"ORBITAL_BEACON_42"}' }],
        });
        return;
      }
      if (oaiTurnCalls === 2) {
        // Turn 1 Step 2: finish with recallable text
        writeResponsesTextSse(res, 'Confirmed token ORBITAL_BEACON_42 in history.');
        return;
      }
      if (oaiTurnCalls === 3) {
        // Turn 2 Step 1: emit encrypted reasoning + slow_tool (host will steer to router/claude-msg while slow_tool runs!)
        writeResponsesTextSse(res, '', {
          reasoning: { id: 'rs_gpt_2', summary: 'start slow tool', encryptedContent: 'enc_gpt_secret_2' },
          toolCalls: [{ itemId: 'fc_2', callId: 'call_slow_1', name: 'slow_tool', arguments: '{}' }],
        });
        return;
      }
      if (oaiTurnCalls === 4) {
        // Turn 4: after switching back from router/claude-msg -> verify signed Anthropic thinking stripped
        writeResponsesTextSse(res, 'Back on OpenAI Responses cleanly.');
        return;
      }
      if (oaiTurnCalls === 5) {
        // Turn 6 Step 1: spawn child profile whose default model is 'router/claude-msg'
        writeResponsesTextSse(res, '', {
          toolCalls: [{
            itemId: 'fc_spawn',
            callId: 'call_spawn_1',
            name: 'conversation_spawn',
            arguments: JSON.stringify({ profileId: 'claude_worker', prompt: 'Report child protocol' }),
          }],
        });
        return;
      }
      if (oaiTurnCalls === 6) {
        // Turn 6 Step 2: observe child completion
        const inputJson = JSON.stringify(req.body.input ?? []);
        const cidMatch = /"conversationId"\s*:\s*"([^"]+)"/.exec(inputJson) ?? /\\"conversationId\\":\\"([^\\"]+)\\"/.exec(inputJson);
        assert.ok(cidMatch?.[1], `expected spawned conversationId in tool output: ${inputJson}`);
        writeResponsesTextSse(res, '', {
          toolCalls: [{
            itemId: 'fc_obs',
            callId: 'call_obs_1',
            name: 'conversation_observe',
            arguments: JSON.stringify({ conversationIds: [cidMatch[1]], wait: true }),
          }],
        });
        return;
      }
      if (oaiTurnCalls === 7) {
        // Turn 6 Step 3: conclude parent spawn turn
        writeResponsesTextSse(res, 'Child worker completed.');
        return;
      }
      if (oaiTurnCalls === 8) {
        // Turn 7 Step 1 (after compaction): call recall_context with query to trigger `purpose: 'recall'` synthesis!
        writeResponsesTextSse(res, '', {
          toolCalls: [{
            itemId: 'fc_recall',
            callId: 'call_recall_1',
            name: 'recall_context',
            arguments: JSON.stringify({ query: 'ORBITAL_BEACON_42' }),
          }],
        });
        return;
      }
      writeResponsesTextSse(res, 'Recall synthesis completed.');
      return;
    }

    // Route 2: Anthropic Messages (`/anth/v1/messages`)
    if (req.pathname === '/anth/v1/messages') {
      const sysStr = JSON.stringify(req.body.system ?? []);
      // Compaction sideband
      if (sysStr.includes('compaction') || sysStr.includes('"spans"')) {
        const msgStr = JSON.stringify(req.body.messages ?? []);
        const unitMatches = [...msgStr.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
        const first = unitMatches[0] ?? 'u_1';
        const last = unitMatches.at(-1) ?? first;
        writeAnthropicTextSse(
          res,
          JSON.stringify({
            spans: [{ action: 'compact', startUnitId: first, endUnitId: last, summary: 'Compacted earlier turns.', preservedRefs: null }],
          }),
        );
        return;
      }
      // Sideband inspect (`tool_choice: { type: 'none' }`)
      const tc = req.body.tool_choice as { type?: string } | undefined;
      if (tc?.type === 'none') {
        writeAnthropicTextSse(res, 'Sideband inspect via Anthropic OK');
        return;
      }
      anthTurnCalls += 1;
      if (anthTurnCalls === 1) {
        // Turn 2 Step 2 (steered mid-tool-loop from router/gpt-resp without user message -> unsigned tail!)
        writeAnthropicTextSse(res, 'Anthropic finished steered tool loop.');
        return;
      }
      if (anthTurnCalls === 2) {
        // Turn 3 (fresh user message on router/claude-msg -> thinking enabled & returns signed thinking!)
        writeAnthropicTextSse(res, 'Anthropic signed thinking turn.', {
          thinking: { text: 'deep claude reasoning', signature: 'sig_claude_opaque_1' },
        });
        return;
      }
      // Child worker conversation (`claude_worker` default model 'router/claude-msg')
      writeAnthropicTextSse(res, 'Child claude_worker reply OK');
      return;
    }

    // Route 3: Chat Completions (`/chat/v1/chat/completions`)
    if (req.pathname === '/chat/v1/chat/completions') {
      writeChatTextSse(res, 'Chat Completions inherited route OK.');
      return;
    }

    res.writeHead(404);
    res.end();
  });

  const routerProvider: Provider = {
    id: 'router',
    type: 'chat-completions',
    baseUrl: `${serverUrl}/chat/v1`,
    endpoint: {
      query: { gw: 'default' },
      headers: { 'X-Default': 'yes' },
    },
    auth: { scheme: 'bearer', credentialRef: 'cred-chat' },
    outputLimitField: 'max_completion_tokens',
    models: [
      {
        id: 'gpt-resp',
        wireModelId: 'gpt-5-wire',
        type: 'openai-responses',
        baseUrl: `${serverUrl}/oai/v1`,
        endpoint: {
          query: { mode: 'resp' },
          headers: { 'X-Route': 'openai' },
        },
        auth: { scheme: 'bearer', credentialRef: 'cred-openai' },
        contextTokens: 128000,
        maxOutputTokens: 4096,
        reasoningEfforts: ['low', 'high'],
      },
      {
        id: 'claude-msg',
        wireModelId: 'claude-4-wire',
        type: 'anthropic-messages',
        endpoint: {
          url: `${serverUrl}/anth/v1/messages`,
          query: {},
          headers: { 'X-Route': 'anthropic' },
        },
        auth: { scheme: 'x-api-key', credentialRef: 'cred-anthropic' },
        contextTokens: 200000,
        maxOutputTokens: 4096,
        reasoningEfforts: ['low', 'high'],
      },
      {
        id: 'chat-base',
        wireModelId: 'chat-wire',
        contextTokens: 64000,
        maxOutputTokens: 2048,
      },
    ],
  };

  const echoTool = defineTool({
    name: 'echo_tool',
    description: 'Echo a string.',
    parameters: { type: 'object', properties: { msg: { type: 'string' } }, required: ['msg'] },
    execute: args => ({ echoed: (args as { msg: string }).msg }),
  });
  const slowTool = defineTool({
    name: 'slow_tool',
    description: 'Wait until released.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      slowToolStartedResolve();
      await slowToolGate;
      return { done: true };
    },
  });

  const mainProfile = defineProfile({
    id: 'main_router',
    instructions: 'Multi-protocol router test.',
    models: {
      default: 'router/gpt-resp',
      allowed: ['router/gpt-resp', 'router/claude-msg', 'router/chat-base'],
      defaultEffort: 'low',
    },
    tools: ['echo_tool', 'slow_tool'],
    delegation: { allowedProfiles: ['claude_worker'], maxDepth: 2, maxOpenChildren: 2 },
    context: {
      compaction: { model: 'router/claude-msg' },
    },
  });

  const childProfile = defineProfile({
    id: 'claude_worker',
    instructions: 'Anthropic child worker.',
    models: { default: 'router/claude-msg', allowed: ['router/claude-msg'] },
    retention: 'persistent',
  });

  const secretTable: Record<string, string> = {
    'cred-chat': 'sec-chat',
    'cred-openai': 'sec-openai',
    'cred-anthropic': 'sec-anthropic',
  };

  const server = await createAgentServer({
    dataDir,
    providers: [routerProvider],
    profiles: [mainProfile, childProfile],
    registeredTools: [echoTool, slowTool],
    resolveCredential: ref => {
      resolvedRefs.push(ref);
      const val = secretTable[ref];
      if (!val) throw new Error(`unexpected credentialRef: ${ref}`);
      return val;
    },
  });
  t.after(async () => {
    await server.close().catch(() => {});
  });

  const session = await server.createSession({ sessionId: 'S_MULTI', profileId: 'main_router' });
  const main = session.conversations.get('main')!;

  // Turn 1: router/gpt-resp (OpenAI Responses)
  await main.submit('Start with ORBITAL_BEACON_42 ' + 'A'.repeat(400));
  await main.whenIdle();

  // Verify Turn 1 Step 1 & Step 2 hit /oai/v1/responses with cred-openai, mode=resp, x-route=openai, max_output_tokens (NO max_completion_tokens)
  assert.equal(recorded.length, 2);
  for (const r of recorded) {
    assert.equal(r.pathname, '/oai/v1/responses');
    assert.equal(r.query.mode, 'resp');
    assert.equal(r.query.gw, undefined);
    assert.equal(r.headers.authorization, 'Bearer sec-openai');
    assert.equal(r.headers['x-route'], 'openai');
    assert.equal(r.headers['x-default'], undefined);
    assert.equal(r.body.model, 'gpt-5-wire');
    assert.equal(r.body.max_output_tokens, 4096);
    assert.equal(r.body.max_completion_tokens, undefined);
  }
  // Turn 1 Step 2 replays same-origin reasoning from router/gpt-resp
  assert.ok(JSON.stringify(recorded[1]!.body.input).includes('enc_gpt_secret_1'));

  // Turn 2: start on router/gpt-resp, steer to router/claude-msg mid-tool-loop (NO user message -> unsigned tail!)
  await main.submit('Run slow tool then switch model.');
  await slowToolStarted;
  await main.directive('steer', [{ type: 'model', model: 'router/claude-msg' }]);
  releaseSlowTool();
  await main.whenIdle();

  // Request #3 (index 3) is Anthropic finishing Turn 2 after steer!
  const steeredAnthReq = recorded[3]!;
  assert.equal(steeredAnthReq.pathname, '/anth/v1/messages');
  assert.deepEqual(steeredAnthReq.query, {}); // cleared inherited gw=default!
  assert.equal(steeredAnthReq.headers['x-api-key'], 'sec-anthropic');
  assert.equal(steeredAnthReq.headers.authorization, undefined);
  assert.equal(steeredAnthReq.headers['x-route'], 'anthropic');
  assert.equal(steeredAnthReq.headers['x-default'], undefined);
  assert.equal(steeredAnthReq.body.model, 'claude-4-wire');
  assert.equal(steeredAnthReq.body.max_tokens, 4096);
  assert.equal(steeredAnthReq.body.max_completion_tokens, undefined);
  // Same-origin reasoning isolation within same logical provider `router`:
  // router/gpt-resp's encrypted_content & reasoningId MUST NOT appear in Anthropic payload!
  assert.equal(JSON.stringify(steeredAnthReq.body).includes('enc_gpt_secret'), false);
  assert.equal(JSON.stringify(steeredAnthReq.body).includes('rs_gpt_'), false);
  // Unsigned tail assistant from router/gpt-resp -> Anthropic thinking MUST be downgraded (omitted)!
  assert.equal(steeredAnthReq.body.thinking, undefined);

  // Turn 3: fresh user message on router/claude-msg -> thinking enabled & returns signed thinking block!
  await main.directive('followUp', [
    { type: 'effort', effort: 'low' },
    { type: 'message', content: 'Now think with Claude.' },
  ]);
  await main.whenIdle();
  const signedAnthReq = recorded[4]!;
  assert.equal(signedAnthReq.pathname, '/anth/v1/messages');
  assert.deepEqual(signedAnthReq.body.thinking, { type: 'enabled', budget_tokens: 2048 });

  // Turn 4: steer/followUp back to router/gpt-resp -> Claude's signed thinking MUST be stripped!
  await main.directive('followUp', [
    { type: 'model', model: 'router/gpt-resp' },
    { type: 'effort', effort: 'low' },
    { type: 'message', content: 'Switch back to OpenAI.' },
  ]);
  await main.whenIdle();
  const backToOaiReq = recorded[5]!;
  assert.equal(backToOaiReq.pathname, '/oai/v1/responses');
  assert.equal(JSON.stringify(backToOaiReq.body).includes('sig_claude_opaque_1'), false);
  assert.equal(JSON.stringify(backToOaiReq.body).includes('deep claude reasoning'), false);

  // Turn 5: switch to router/chat-base (inherited chat-completions defaults!)
  await main.directive('followUp', [
    { type: 'model', model: 'router/chat-base' },
    { type: 'message', content: 'Use inherited chat completions.' },
  ]);
  await main.whenIdle();
  const chatReq = recorded[6]!;
  assert.equal(chatReq.pathname, '/chat/v1/chat/completions');
  assert.equal(chatReq.query.gw, 'default');
  assert.equal(chatReq.headers.authorization, 'Bearer sec-chat');
  assert.equal(chatReq.headers['x-default'], 'yes');
  assert.equal(chatReq.body.model, 'chat-wire');
  assert.equal(chatReq.body.max_completion_tokens, 2048);

  // Turn 6: switch back to router/gpt-resp and spawn child profile `claude_worker` (default 'router/claude-msg')
  const countBeforeSpawn = recorded.length;
  await main.directive('followUp', [
    { type: 'model', model: 'router/gpt-resp' },
    { type: 'message', content: 'Spawn claude worker.' },
  ]);
  await main.whenIdle();
  const spawnReqs = recorded.slice(countBeforeSpawn);
  const childAnthReq = spawnReqs.find(r => r.pathname === '/anth/v1/messages');
  assert.ok(childAnthReq, 'spawned child profile claude_worker must call /anth/v1/messages');
  assert.equal(childAnthReq.headers['x-api-key'], 'sec-anthropic');
  const childConv = session.conversations.list().find(c => c.profileKey === 'claude_worker');
  assert.ok(childConv, 'child conversation must exist');
  assert.equal(childConv.activeBinding.model, 'router/claude-msg');

  // Purpose 2: sideband explicitly targeting router/claude-msg
  const countBeforeSideband = recorded.length;
  const sb = await main.sideband({
    kind: 'inspect',
    model: 'router/claude-msg',
    directivePrompt: 'Inspect via Anthropic sideband.',
  });
  assert.equal(sb.rawText, 'Sideband inspect via Anthropic OK');
  assert.equal(recorded[countBeforeSideband]!.pathname, '/anth/v1/messages');
  assert.equal(recorded[countBeforeSideband]!.headers['x-api-key'], 'sec-anthropic');

  // Purpose 3: probe explicitly targeting router/gpt-resp
  const countBeforeProbe = recorded.length;
  const probe = await main.probe<{ ok: boolean }>({
    prompt: 'Return {"ok":true}',
    model: 'router/gpt-resp',
    outputSchema: {
      type: 'object',
      properties: { ok: { type: 'boolean' } },
      required: ['ok'],
    },
  });
  assert.deepEqual(probe.output, { ok: true });
  assert.equal(recorded[countBeforeProbe]!.pathname, '/oai/v1/responses');
  assert.equal(recorded[countBeforeProbe]!.headers.authorization, 'Bearer sec-openai');

  // Purpose 4: compaction (configured on profile as model: 'router/claude-msg')
  const countBeforeCompact = recorded.length;
  const compacted = await main.compact();
  assert.equal(compacted.compacted, true);
  assert.equal(recorded[countBeforeCompact]!.pathname, '/anth/v1/messages');
  assert.equal(recorded[countBeforeCompact]!.headers['x-api-key'], 'sec-anthropic');

  // Pure local recall_context (`recall_context({ query })` while bound to `router/gpt-resp`, zero synthesis model calls)
  const countBeforeRecall = recorded.length;
  await main.submit('Recall the beacon code from compacted history.');
  await main.whenIdle();
  const recallReqs = recorded.slice(countBeforeRecall);
  // Step 1 (oai tool call recall_context) + Step 2 (oai final) = 2 requests (ZERO recall synthesis model call!)
  assert.equal(recallReqs.length, 2);
  for (const r of recallReqs) {
    assert.equal(r.pathname, '/oai/v1/responses');
    assert.equal(r.headers.authorization, 'Bearer sec-openai');
    assert.equal(r.headers['x-route'], 'openai');
  }

  // Verify ALL 4 model purposes recorded in session usage and all 3 distinct credentialRefs resolved!
  const usage = session.usage();
  const purposes = new Set(usage.byPurpose.map(p => p.purpose));
  for (const expected of ['turn', 'sideband', 'probe', 'compaction'] as const) {
    assert.equal(purposes.has(expected), true, `expected purpose ${expected} in session usage`);
  }
  assert.equal(purposes.has('recall' as never), false);
  assert.ok(resolvedRefs.includes('cred-chat'));
  assert.ok(resolvedRefs.includes('cred-openai'));
  assert.ok(resolvedRefs.includes('cred-anthropic'));

  await session.close();
  await server.close();
});

test('v0.14.0 custom Protocol decorator mutation preservation, direct defaultProtocol/adapter .stream(raw), and shared wireModelId routing', async t => {
  const dataDir = tempDataDir(t, 'solaris-v0140-decorator-wire-');
  const recorded: RecordedHttpRequest[] = [];

  const serverUrl = await startLocalSseServer(t, (req, res) => {
    recorded.push(req);
    if (req.pathname.endsWith('/messages')) {
      writeAnthropicTextSse(res, `anth:${req.pathname}`);
      return;
    }
    if (req.pathname.endsWith('/responses')) {
      writeResponsesTextSse(res, `oai:${req.pathname}`);
      return;
    }
    writeChatTextSse(res, `chat:${req.pathname}`);
  });

  // 1. Custom Protocol decorator wrapping defaultProtocol: observes effective provider AND mutations survive delegation!
  const observedInDecorator: Array<{
    id: string;
    type: string | undefined;
    credRef: string;
    urlOrBase: string | undefined;
    strippedModelOverrides: boolean;
  }> = [];

  const decoratorProtocol: ProviderProtocol = {
    stream(req: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
      const strippedModelOverrides = req.provider.models.every(
        m => !Object.hasOwn(m, 'type')
          && !Object.hasOwn(m, 'auth')
          && !Object.hasOwn(m, 'baseUrl')
          && !Object.hasOwn(m, 'endpoint')
          && !Object.hasOwn(m, 'outputLimitField'),
      );
      observedInDecorator.push({
        id: req.provider.id,
        type: req.provider.type,
        credRef: req.provider.auth.credentialRef,
        urlOrBase: req.provider.baseUrl ?? req.provider.endpoint?.url,
        strippedModelOverrides,
      });

      const mutatedProvider: Provider = req.provider.baseUrl !== undefined
        ? {
            ...req.provider,
            baseUrl: `${serverUrl}/canary-base/v1`,
            endpoint: {
              ...req.provider.endpoint,
              headers: {
                ...(req.provider.endpoint?.headers ?? {}),
                'x-trace-id': 'trace-base-ok',
              },
            },
          }
        : {
            ...req.provider,
            endpoint: {
              ...req.provider.endpoint,
              url: `${serverUrl}/canary-ep/messages`,
              headers: {
                ...(req.provider.endpoint?.headers ?? {}),
                'x-trace-id': 'trace-ep-ok',
              },
            },
          };

      return defaultProtocol.stream({ ...req, provider: mutatedProvider }, signal);
    },
  };

  const decProvider: Provider = {
    id: 'router',
    type: 'chat-completions',
    baseUrl: `${serverUrl}/orig-chat/v1`,
    auth: { scheme: 'bearer', credentialRef: 'cred-chat' },
    models: [
      {
        id: 'gpt-dec',
        type: 'openai-responses',
        baseUrl: `${serverUrl}/orig-oai/v1`,
        auth: { scheme: 'bearer', credentialRef: 'cred-oai' },
        contextTokens: 64000,
        maxOutputTokens: 2048,
      },
      {
        id: 'claude-dec',
        type: 'anthropic-messages',
        endpoint: { url: `${serverUrl}/orig-anth/messages`, headers: { 'x-orig': '1' } },
        auth: { scheme: 'x-api-key', credentialRef: 'cred-anth' },
        contextTokens: 200000,
        maxOutputTokens: 2048,
      },
    ],
  };

  const decProfile = defineProfile({
    id: 'dec_prof',
    instructions: 'Decorator check.',
    models: { default: 'router/claude-dec', allowed: ['router/claude-dec', 'router/gpt-dec'] },
  });

  const decServer = await createAgentServer({
    dataDir: `${dataDir}-dec`,
    providers: [decProvider],
    profiles: [decProfile],
    resolveCredential: ref => `sec-${ref}`,
    protocol: decoratorProtocol,
  });
  const decSession = await decServer.createSession({ sessionId: 'S_DEC', profileId: 'dec_prof' });
  const decMain = decSession.conversations.get('main')!;

  await decMain.submit('Hit Anthropic via decorator');
  await decMain.whenIdle();
  await decMain.directive('followUp', [
    { type: 'model', model: 'router/gpt-dec' },
    { type: 'message', content: 'Hit OpenAI Responses via decorator' },
  ]);
  await decMain.whenIdle();

  assert.equal(observedInDecorator.length, 2);
  assert.deepEqual(observedInDecorator[0], {
    id: 'router',
    type: 'anthropic-messages',
    credRef: 'cred-anth',
    urlOrBase: `${serverUrl}/orig-anth/messages`,
    strippedModelOverrides: true,
  });
  assert.deepEqual(observedInDecorator[1], {
    id: 'router',
    type: 'openai-responses',
    credRef: 'cred-oai',
    urlOrBase: `${serverUrl}/orig-oai/v1`,
    strippedModelOverrides: true,
  });

  // Verify decorator mutations reached the live HTTP server intact (NOT clobbered back to orig-anth / orig-oai!)
  assert.equal(recorded[0]!.pathname, '/canary-ep/messages');
  assert.equal(recorded[0]!.headers['x-trace-id'], 'trace-ep-ok');
  assert.equal(recorded[0]!.headers['x-orig'], '1');
  assert.equal(recorded[0]!.headers['x-api-key'], 'sec-cred-anth');

  assert.equal(recorded[1]!.pathname, '/canary-base/v1/responses');
  assert.equal(recorded[1]!.headers['x-trace-id'], 'trace-base-ok');
  assert.equal(recorded[1]!.headers.authorization, 'Bearer sec-cred-oai');

  await decSession.close();
  await decServer.close();

  // 2. Direct defaultProtocol.stream(rawMultiProtocolReq) & direct adapters on raw provider
  recorded.length = 0;
  const rawMulti: Provider = validateProvider({
    id: 'raw-router',
    type: 'chat-completions',
    outputLimitField: 'max_tokens',
    baseUrl: `${serverUrl}/raw-chat/v1`,
    auth: { scheme: 'bearer', credentialRef: 'c-chat' },
    models: [
      {
        id: 'anth-direct',
        wireModelId: 'anth-direct-wire',
        type: 'anthropic-messages',
        endpoint: { url: `${serverUrl}/raw-anth/messages`, headers: { 'x-direct': 'anth' } },
        auth: { scheme: 'x-api-key', credentialRef: 'c-anth' },
        contextTokens: 200000,
        maxOutputTokens: 1024,
      },
      {
        id: 'oai-direct',
        wireModelId: 'oai-direct-wire',
        type: 'openai-responses',
        baseUrl: `${serverUrl}/raw-oai/v1`,
        endpoint: { headers: { 'x-direct': 'oai' } },
        auth: { scheme: 'bearer', credentialRef: 'c-oai' },
        contextTokens: 128000,
        maxOutputTokens: 1024,
      },
      {
        id: 'chat-direct',
        wireModelId: 'chat-direct-wire',
        baseUrl: `${serverUrl}/raw-chat-override/v1`,
        outputLimitField: 'max_completion_tokens',
        contextTokens: 64000,
        maxOutputTokens: 1024,
      },
    ],
  });

  const drain = async (iter: AsyncIterable<ModelEvent>): Promise<string> => {
    let text = '';
    for await (const ev of iter) {
      if (ev.type === 'result') text = ev.text;
    }
    return text;
  };

  // Direct defaultProtocol.stream resolves uniqueWireEntry BEFORE reading type!
  const directAnthText = await drain(defaultProtocol.stream({
    provider: rawMulti,
    secret: 'direct-anth-key',
    payload: { model: 'anth-direct-wire', maxOutputTokens: 256, messages: [{ role: 'user', content: 'hi' }] },
  }, new AbortController().signal));
  assert.equal(directAnthText, 'anth:/raw-anth/messages');
  assert.equal(recorded[0]!.pathname, '/raw-anth/messages');
  assert.equal(recorded[0]!.headers['x-api-key'], 'direct-anth-key');
  assert.equal(recorded[0]!.headers['x-direct'], 'anth');

  // Direct createDefaultProtocol({ proxy: 'none' }).stream
  const directOaiText = await drain(createDefaultProtocol({ proxy: 'none' }).stream({
    provider: rawMulti,
    secret: 'direct-oai-key',
    payload: { model: 'oai-direct-wire', maxOutputTokens: 256, messages: [{ role: 'user', content: 'hi' }] },
  }, new AbortController().signal));
  assert.equal(directOaiText, 'oai:/raw-oai/v1/responses');
  assert.equal(recorded[1]!.pathname, '/raw-oai/v1/responses');
  assert.equal(recorded[1]!.headers['x-direct'], 'oai');

  // Direct chatCompletions / openaiResponses / anthropicMessages .stream on raw provider
  await drain(chatCompletions.stream({
    provider: rawMulti,
    secret: 'direct-chat-key',
    payload: { model: 'chat-direct-wire', maxOutputTokens: 256, messages: [{ role: 'user', content: 'hi' }] },
  }, new AbortController().signal));
  assert.equal(recorded[2]!.pathname, '/raw-chat-override/v1/chat/completions');
  assert.equal(recorded[2]!.body.max_completion_tokens, 256);

  await drain(openaiResponses.stream({
    provider: rawMulti,
    secret: 'direct-oai-key',
    payload: { model: 'oai-direct-wire', maxOutputTokens: 256, messages: [{ role: 'user', content: 'hi' }] },
  }, new AbortController().signal));
  assert.equal(recorded[3]!.pathname, '/raw-oai/v1/responses');

  await drain(anthropicMessages.stream({
    provider: rawMulti,
    secret: 'direct-anth-key',
    payload: { model: 'anth-direct-wire', maxOutputTokens: 256, messages: [{ role: 'user', content: 'hi' }] },
  }, new AbortController().signal));
  assert.equal(recorded[4]!.pathname, '/raw-anth/messages');

  // Wire-level cross-protocol outputLimitField reset:
  // provider is anthropic-messages + outputLimitField:'max_tokens', model overrides type:'chat-completions' (omitting outputLimitField)
  // -> wire chat request MUST send `max_completion_tokens` (NOT inherited `max_tokens`)!
  const anthDefaultWithChatChild: Provider = validateProvider({
    id: 'anth-gw',
    type: 'anthropic-messages',
    outputLimitField: 'max_tokens',
    endpoint: { url: `${serverUrl}/anth-gw/messages` },
    auth: { scheme: 'x-api-key', credentialRef: 'c-anth' },
    models: [
      {
        id: 'chat-child',
        type: 'chat-completions',
        baseUrl: `${serverUrl}/anth-gw-chat/v1`,
        auth: { scheme: 'bearer', credentialRef: 'c-chat' },
        contextTokens: 64000,
        maxOutputTokens: 1024,
      },
    ],
  });
  await drain(defaultProtocol.stream({
    provider: anthDefaultWithChatChild,
    secret: 'chat-child-key',
    payload: { model: 'chat-child', maxOutputTokens: 333, messages: [{ role: 'user', content: 'hi' }] },
  }, new AbortController().signal));
  assert.equal(recorded[5]!.pathname, '/anth-gw-chat/v1/chat/completions');
  assert.equal(recorded[5]!.body.max_completion_tokens, 333);
  assert.equal(recorded[5]!.body.max_tokens, undefined);
  assert.equal(recorded[5]!.headers.authorization, 'Bearer chat-child-key');

  // 3. Shared wireModelId across two protocols in ONE provider:
  //    unambiguous via AgentServer + defaultProtocol / createDefaultProtocol, rejected on direct .stream(raw)
  recorded.length = 0;
  const sharedWireProvider: Provider = validateProvider({
    id: 'shared',
    type: 'chat-completions',
    baseUrl: `${serverUrl}/shared-default/v1`,
    auth: { scheme: 'bearer', credentialRef: 'c-def' },
    models: [
      {
        id: 'via-oai',
        wireModelId: 'shared-wire',
        type: 'openai-responses',
        baseUrl: `${serverUrl}/shared-oai/v1`,
        auth: { scheme: 'bearer', credentialRef: 'c-oai' },
        contextTokens: 64000,
        maxOutputTokens: 1024,
      },
      {
        id: 'via-anth',
        wireModelId: 'shared-wire',
        type: 'anthropic-messages',
        endpoint: { url: `${serverUrl}/shared-anth/messages` },
        auth: { scheme: 'x-api-key', credentialRef: 'c-anth' },
        contextTokens: 64000,
        maxOutputTokens: 1024,
      },
    ],
  });

  // Direct defaultProtocol.stream(raw) rejects ambiguous shared wireModelId synchronously with 400 invalid-model
  assertServiceError(
    () => defaultProtocol.stream({
      provider: sharedWireProvider,
      secret: 'k',
      payload: { model: 'shared-wire', maxOutputTokens: 128, messages: [{ role: 'user', content: 'hi' }] },
    }, new AbortController().signal),
    'invalid-model',
  );

  // Via AgentServer + createDefaultProtocol({ proxy: 'none' }): 100% unambiguous!
  const sharedProfile = defineProfile({
    id: 'shared_prof',
    instructions: 'Shared wire test.',
    models: { default: 'shared/via-oai', allowed: ['shared/via-oai', 'shared/via-anth'] },
  });
  const sharedServer = await createAgentServer({
    dataDir: `${dataDir}-shared`,
    providers: [sharedWireProvider],
    profiles: [sharedProfile],
    resolveCredential: ref => `sec-${ref}`,
    protocol: createDefaultProtocol({ proxy: 'none' }),
  });
  const sharedSession = await sharedServer.createSession({ sessionId: 'S_SHARED', profileId: 'shared_prof' });
  const sharedMain = sharedSession.conversations.get('main')!;

  await sharedMain.submit('Call shared wire via OpenAI Responses');
  await sharedMain.whenIdle();
  await sharedMain.directive('followUp', [
    { type: 'model', model: 'shared/via-anth' },
    { type: 'message', content: 'Call shared wire via Anthropic Messages' },
  ]);
  await sharedMain.whenIdle();

  assert.equal(recorded.length, 2);
  assert.equal(recorded[0]!.pathname, '/shared-oai/v1/responses');
  assert.equal(recorded[0]!.body.model, 'shared-wire');
  assert.equal(recorded[0]!.headers.authorization, 'Bearer sec-c-oai');
  assert.equal(recorded[1]!.pathname, '/shared-anth/messages');
  assert.equal(recorded[1]!.body.model, 'shared-wire');
  assert.equal(recorded[1]!.headers['x-api-key'], 'sec-c-anth');

  await sharedSession.close();
  await sharedServer.close();
});
