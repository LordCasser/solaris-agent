import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { createServer } from 'node:http';
import type { IncomingMessage } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import type { Provider } from '../src/definitions/provider.js';
import { createAgentServer, defineGenerationChannel } from '../src/index.js';
import { PRINCIPAL } from './fakes.js';

type GatewayRequest = Pick<IncomingMessage, 'method' | 'url' | 'headersDistinct'> & { body: string };

async function generate(t: TestContext, declareProvider: (origin: string) => Provider): Promise<GatewayRequest> {
  const requests: GatewayRequest[] = [];
  const gateway = createServer((request, response) => {
    request.setEncoding('utf8');
    let body = '';
    request.on('data', (chunk: string) => { body += chunk; });
    request.on('end', () => {
      const { method, url, headersDistinct } = request;
      requests.push({ method, url, headersDistinct, body });
      response.writeHead(200, { 'content-type': 'text/event-stream' });
      response.end('data: {"choices":[{"index":0,"delta":{"content":"gateway answer"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n');
    });
  });
  gateway.listen(0, '127.0.0.1');
  await once(gateway, 'listening');
  t.after(() => {
    gateway.closeAllConnections();
    return new Promise<void>(resolve => gateway.close(() => resolve()));
  });
  const address = gateway.address();
  assert.ok(address && typeof address === 'object');
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-chat-gateway-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const server = createAgentServer({
    dataDir,
    channels: [defineGenerationChannel({
      name: 'gen', version: '1', model: 'gateway/text', instructions: 'Answer briefly.',
      sampling: { maxOutputTokens: 64 },
    })],
    providers: [declareProvider(`http://127.0.0.1:${address.port}`)],
    authorize: () => true,
    resolveCredential: () => 'gateway-secret',
  });
  try {
    const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
    const submission = await session.submit('r1', 'hello');
    assert.deepEqual(await submission.wait(), { status: 'completed', output: 'gateway answer' });
  } finally {
    await server.close();
  }
  assert.equal(requests.length, 1);
  const [request] = requests;
  assert.equal(request.method, 'POST');
  return request;
}

const model = { id: 'text', wireModelId: 'deployed/model', contextTokens: 8192, maxOutputTokens: 512 };

test('built-in Chat Completions posts to the exact gateway path with encoded query and custom auth', async t => {
  const path = '/gateway/deployments/blue/inference';
  const query = { 'api-version': '2025-01-01', 'route + 区': 'blue team & canary+北区' };
  const request = await generate(t, origin => ({
    id: 'gateway',
    type: 'chat-completions',
    endpoint: { url: `${origin}${path}`, query, headers: { 'X-Tenant': 'tenant-blue' } },
    auth: { scheme: 'x-api-key', credentialRef: 'key', header: 'Api-Key' },
    models: [model],
    outputLimitField: 'max_tokens',
  }));

  assert.ok(request.url);
  assert.equal(request.url.split('?')[0], path);
  const queryParams = new URL(request.url, 'http://127.0.0.1').searchParams;
  assert.equal(queryParams.size, Object.keys(query).length);
  assert.deepEqual(Object.fromEntries(queryParams), query);
  assert.deepEqual(request.headersDistinct['x-tenant'], ['tenant-blue']);
  assert.deepEqual(request.headersDistinct['api-key'], ['gateway-secret']);
  assert.equal(request.headersDistinct.authorization, undefined);
  assert.equal(request.headersDistinct['x-api-key'], undefined);
  assert.deepEqual(request.headersDistinct['content-type'], ['application/json']);
  assert.deepEqual(request.headersDistinct.accept, ['text/event-stream']);
  const payload = JSON.parse(request.body);
  assert.equal(payload.model, 'deployed/model');
  assert.equal(payload.max_tokens, 64);
  assert.equal(payload.stream, true);
});

test('built-in Chat Completions appends its suffix and uses bearer auth with a default base URL', async t => {
  const request = await generate(t, origin => ({
    id: 'gateway',
    type: 'chat-completions',
    baseUrl: `${origin}/v1`,
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: [model],
  }));

  assert.equal(request.url, '/v1/chat/completions');
  assert.deepEqual(request.headersDistinct.authorization, ['Bearer gateway-secret']);
  assert.equal(request.headersDistinct['x-api-key'], undefined);
});

test('a base URL can carry gateway options and the default raw-key header', async t => {
  const request = await generate(t, origin => ({
    id: 'gateway',
    baseUrl: `${origin}/v1/`,
    endpoint: { query: { 'api-version': '2025-01-01' }, headers: { 'X-Tenant': 'tenant-blue' } },
    auth: { scheme: 'x-api-key', credentialRef: 'key' },
    models: [model],
  }));

  assert.equal(request.url, '/v1/chat/completions?api-version=2025-01-01');
  assert.deepEqual(request.headersDistinct['x-tenant'], ['tenant-blue']);
  assert.deepEqual(request.headersDistinct['x-api-key'], ['gateway-secret']);
  assert.equal(request.headersDistinct.authorization, undefined);
});
