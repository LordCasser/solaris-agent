import assert from 'node:assert/strict';
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { once } from 'node:events';
import { test } from 'node:test';
import { defineMcpTool } from 'solaris-agent/mcp';
import { toolSpec, type ToolContext } from '../src/definitions/tools.js';
import type { Json, ModelTool } from '../src/types.js';
import { ServiceError } from '../src/util.js';

const parameters: ModelTool['parameters'] = {
  type: 'object',
  properties: { count: { type: 'integer', minimum: 1 } },
  required: ['count'],
  additionalProperties: false,
} as const;

type RequestBody = { id?: string | number; method: string; params?: Record<string, unknown> };
type ServerOptions = {
  schema?: Record<string, unknown>;
  missingTool?: boolean;
  result?: unknown;
  delayCallMs?: number;
  notifyListChanged?: boolean;
  status?: number;
};
type FakeServer = { url: string; close(): Promise<void>; calls: RequestBody[]; auth: string[]; paths: string[] };

async function readJson(request: IncomingMessage): Promise<RequestBody> {
  let text = '';
  for await (const part of request) text += part.toString();
  return JSON.parse(text) as RequestBody;
}

function jsonResponse(response: ServerResponse, id: string | number, result?: unknown, error?: unknown): void {
  response.writeHead(200, { 'content-type': 'application/json' });
  response.end(JSON.stringify({ jsonrpc: '2.0', id, ...(error !== undefined ? { error } : { result }) }));
}

async function serve(options: ServerOptions = {}): Promise<FakeServer> {
  const calls: RequestBody[] = [];
  const auth: string[] = [];
  const paths: string[] = [];
  const server: Server = createServer(async (request, response) => {
    paths.push(request.url ?? '');
    auth.push(String(request.headers.authorization ?? ''));
    if (request.method === 'DELETE') { response.writeHead(200).end(); return; }
    if (request.method === 'GET') { response.writeHead(405).end(); return; }
    const body = await readJson(request);
    calls.push(body);
    if (body.id === undefined) { response.writeHead(202).end(); return; }
    if (options.status && body.method === 'initialize') {
      response.writeHead(options.status, { 'content-type': 'text/plain' }).end('secret-bearing provider body');
      return;
    }
    if (body.method === 'initialize') {
      jsonResponse(response, body.id, {
        protocolVersion: '2025-11-25', capabilities: { tools: { listChanged: true } },
        serverInfo: { name: 'local-test', version: '1' },
      });
      return;
    }
    if (body.method === 'tools/list') {
      const result = { tools: options.missingTool ? [] : [{ name: 'remote_lookup', description: 'look up', inputSchema: options.schema ?? parameters }] };
      if (options.notifyListChanged) {
        response.writeHead(200, { 'content-type': 'text/event-stream' });
        response.write(`event: message\ndata: ${JSON.stringify({ jsonrpc: '2.0', method: 'notifications/tools/list_changed' })}\n\n`);
        response.end(`event: message\ndata: ${JSON.stringify({ jsonrpc: '2.0', id: body.id, result })}\n\n`);
      } else jsonResponse(response, body.id, result);
      return;
    }
    if (body.method === 'tools/call') {
      if (options.delayCallMs) await new Promise(resolve => setTimeout(resolve, options.delayCallMs));
      jsonResponse(response, body.id, options.result ?? { content: [{ type: 'text', text: 'ok' }], structuredContent: { answer: 42 } });
      return;
    }
    jsonResponse(response, body.id, {});
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  assert(address && typeof address !== 'string');
  return {
    url: `http://127.0.0.1:${address.port}/mcp`, calls, auth, paths,
    close: async () => {
      server.closeAllConnections();
      if (server.listening) await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
    },
  };
}

function context(signal = new AbortController().signal, deadlineMs = 5000): ToolContext {
  return {
    principal: { namespace: 'tenant', id: 'alice', scope: 'test' }, channel: 'workflow',
    sessionId: 'session', conversationId: 'conversation', turnId: 'turn', callRef: 'call',
    configurationKey: 'investigator', generation: 0, parentConversationId: null,
    deadlineAt: Date.now() + deadlineMs, signal,
  };
}

function tool(url: string, extra: Record<string, unknown> = {}) {
  return defineMcpTool({
    name: 'lookup', description: 'Query the local test service', parameters,
    mcp: { url, tool: 'remote_lookup', credentialRef: 'mcp-secret-ref' },
    resolveCredential: () => 'private-token',
    ...extra,
  });
}

test('bind initializes and lists a tool, then executes once with bearer auth and serializable output', async t => {
  const server = await serve();
  t.after(server.close);
  const definition = tool(server.url);
  const spec = toolSpec(definition);
  assert.deepEqual(spec.mcp, { url: server.url, tool: 'remote_lookup', credentialRef: 'mcp-secret-ref' });
  assert.equal(JSON.stringify(spec).includes('private-token'), false);
  const bound = await definition.bind!(context());
  try {
    assert.deepEqual(await bound.execute({ count: 2 } as Json), {
      data: { structuredContent: { answer: 42 }, content: [{ type: 'text', text: 'ok' }] },
    });
  } finally { await bound.close(); }

  assert.deepEqual(server.calls.map(call => call.method), ['initialize', 'notifications/initialized', 'tools/list', 'tools/call']);
  assert(server.auth.filter(Boolean).every(value => value === 'Bearer private-token'));
  assert.equal(server.paths.some(path => path.includes('.well-known') || path.includes('authorize')), false);
  const call = server.calls.find(item => item.method === 'tools/call');
  assert.deepEqual(call?.params, { name: 'remote_lookup', arguments: { count: 2 } });
});

test('checks the exact remote tool schema while ignoring object key order', async t => {
  const reordered = {
    additionalProperties: false,
    required: ['count'],
    properties: { count: { minimum: 1, type: 'integer' } },
    type: 'object',
  };
  const server = await serve({ schema: reordered });
  t.after(server.close);
  const bound = await tool(server.url).bind!(context());
  await bound.close();
});

test('rejects a missing or changed remote tool before tools/call', async t => {
  for (const options of [
    { schema: { ...parameters, properties: { count: { type: 'number' } } } },
    { missingTool: true },
  ]) {
    const server = await serve(options);
    t.after(server.close);
    const definition = tool(server.url);
    await assert.rejects(definition.bind!(context()), error => {
      assert(error instanceof ServiceError);
      assert.equal(error.code, 'mcp-tool-unavailable');
      return true;
    });
    assert.equal(server.calls.some(call => call.method === 'tools/call'), false);
  }
});

test('refuses execution after tools/list_changed and after close', async t => {
  const changedServer = await serve({ notifyListChanged: true });
  t.after(changedServer.close);
  const changedBound = await tool(changedServer.url).bind!(context());
  await assert.rejects(changedBound.execute({ count: 1 } as Json), error => error instanceof ServiceError && error.code === 'mcp-connection-changed');
  assert.equal(changedServer.calls.some(call => call.method === 'tools/call'), false);
  await changedBound.close();

  const server = await serve();
  t.after(server.close);
  const bound = await tool(server.url).bind!(context());
  await bound.close();
  await assert.rejects(bound.execute({ count: 1 } as Json), error => error instanceof ServiceError && error.code === 'mcp-connection-changed');
  assert.equal(server.calls.some(call => call.method === 'tools/call'), false);
});

test('aborted calls are sent once and late responses do not trigger a resend', async t => {
  const server = await serve({ delayCallMs: 100 });
  t.after(server.close);
  const controller = new AbortController();
  const bound = await tool(server.url).bind!(context(controller.signal));
  const pending = bound.execute({ count: 1 } as Json);
  const startedAt = Date.now();
  while (!server.calls.some(call => call.method === 'tools/call') && Date.now() - startedAt < 1000) await new Promise(resolve => setTimeout(resolve, 2));
  controller.abort(new ServiceError('cancelled', 503));
  await assert.rejects(pending, error => error instanceof ServiceError && error.code === 'cancelled');
  await new Promise(resolve => setTimeout(resolve, 150));
  assert.equal(server.calls.filter(call => call.method === 'tools/call').length, 1);
  await bound.close();
});

test('rejects non-text result blocks and redacts provider errors', async t => {
  const imageServer = await serve({ result: { content: [{ type: 'image', data: 'aGVsbG8=', mimeType: 'image/png' }] } });
  t.after(imageServer.close);
  const imageBound = await tool(imageServer.url).bind!(context());
  await assert.rejects(imageBound.execute({ count: 1 } as Json), error => error instanceof ServiceError && error.code === 'mcp-invalid-result');
  await imageBound.close();

  const errorServer = await serve({ status: 500 });
  t.after(errorServer.close);
  const errorTool = defineMcpTool({ name: 'lookup', description: 'Query', parameters, mcp: { url: errorServer.url, tool: 'remote_lookup' } });
  await assert.rejects(errorTool.bind!(context()), error => {
    assert(error instanceof ServiceError);
    assert.equal(error.code, 'mcp-failed');
    assert.equal(error.message.includes('secret-bearing'), false);
    return true;
  });
});

test('a bearer challenge fails without starting an OAuth flow', async t => {
  const server = await serve({ status: 401 });
  t.after(server.close);
  const definition = tool(server.url);
  await assert.rejects(definition.bind!(context()), error => error instanceof ServiceError && error.code === 'mcp-failed');
  assert.deepEqual(server.paths, ['/mcp']);
  assert.deepEqual(server.calls.map(call => call.method), ['initialize']);
});
