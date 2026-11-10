import assert from 'node:assert/strict';
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { createAgentServer, type ServerOptions } from '../src/core.js';
import { defineWorkflowChannel } from '../src/definitions/channels.js';
import { defineMcpTool } from 'solaris-agent/mcp';
import type { Provider, ProviderProtocol, Json, ModelRequest, ModelTool } from '../src/types.js';

const owner = { namespace: 'tenant', id: 'operator', scope: 'team' };
const implementationHash = 'b'.repeat(64);
const provider: Provider = {
  id: 'local-model', type: 'chat-completions', baseUrl: 'https://model.invalid/v1',
  auth: { scheme: 'bearer', credentialRef: 'unused' },
  models: [{ id: 'fake', contextTokens: 8192, maxOutputTokens: 1024 }],
};
const parameters: ModelTool['parameters'] = {
  type: 'object', properties: { query: { type: 'string' } }, required: ['query'], additionalProperties: false,
};

type RpcRequest = { jsonrpc: string; id?: number | string; method: string; params?: Record<string, unknown> };
type McpFixture = { url: string; calls: RpcRequest[]; close(): Promise<void> };

async function requestJson(request: IncomingMessage): Promise<RpcRequest> {
  let body = '';
  for await (const chunk of request) body += chunk.toString();
  return JSON.parse(body) as RpcRequest;
}

function reply(response: ServerResponse, id: number | string, result: unknown): void {
  response.writeHead(200, { 'content-type': 'application/json' });
  response.end(JSON.stringify({ jsonrpc: '2.0', id, result }));
}

async function mcpFixture(schema: ModelTool['parameters'] = parameters): Promise<McpFixture> {
  const calls: RpcRequest[] = [];
  const server: Server = createServer(async (request, response) => {
    if (request.method === 'GET') { response.writeHead(405).end(); return; }
    if (request.method === 'DELETE') { response.writeHead(200).end(); return; }
    const message = await requestJson(request);
    calls.push(message);
    if (message.id === undefined) { response.writeHead(202).end(); return; }
    if (message.method === 'initialize') {
      reply(response, message.id, {
        protocolVersion: '2025-11-25', capabilities: { tools: { listChanged: true } },
        serverInfo: { name: 'workflow-mcp-test', version: '1' },
      });
    } else if (message.method === 'tools/list') {
      reply(response, message.id, { tools: [{ name: 'remote_lookup', description: 'Look up a record', inputSchema: schema }] });
    } else if (message.method === 'tools/call') {
      reply(response, message.id, { content: [{ type: 'text', text: 'local MCP lookup succeeded' }], structuredContent: { fact: 'verified' } });
    } else reply(response, message.id, {});
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  assert(address && typeof address !== 'string');
  return {
    url: `http://127.0.0.1:${address.port}/mcp`, calls,
    close: async () => {
      server.closeAllConnections();
      if (server.listening) await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
    },
  };
}

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  const promise = new Promise<T>(accept => { resolve = accept; });
  return { promise, resolve };
}

function makeWorkflow(options: {
  afterInvestigation?: (text: string) => Promise<void>;
  readOutput?: (text: string) => Json;
}) {
  return defineWorkflowChannel({
    name: 'research', version: '1', tools: ['lookup'],
    limits: { timeoutMs: 5000, requestTimeoutMs: 2000, toolTimeoutMs: 2000, headroomTokens: 0 },
    execute: {
      configurations: {
        investigator: {
          model: (provider.id + '/' + 'fake'), instructions: 'Investigate the question.',
          end:{type:'object',properties:{text:{type:'string'}},required:['text']}, sampling: { maxOutputTokens: 256 }, tools: ['lookup'],
        },
        writer: {
          model: (provider.id + '/' + 'fake'), instructions: 'Write from the adopted evidence.',
          sampling: { maxOutputTokens: 256 },
        },
      },
      initial: () => ({ phase: 'investigate' }),
      progress: (checkpoint: Json) => ({ phase: (checkpoint as { phase: string }).phase }),
      advance: async (checkpoint: Json, context) => {
        const state = checkpoint as { phase: string; evidence?: string };
        if (state.phase === 'investigate') {
          const child = await context.investigate('investigation', 'investigator', 'Investigate the local record.');
          if (child.status === 'working') return;
          await options.afterInvestigation?.(('value' in child.candidate?(child.candidate.value as {text:string}).text:''));
          await context.save({ phase: 'adopted', evidence: ('value' in child.candidate?(child.candidate.value as {text:string}).text:'') });
          return;
        }
        const draft = await context.request('draft', 'writer', `Use the adopted investigation: ${state.evidence}`);
        if (draft.status === 'working') return;
        await context.finish(`Final answer: ${draft.text}`);
      },
    },
    readOutput: options.readOutput ?? (text => ({ answer: text })),
  });
}

function modelProtocol(options: { conclusion?: string; duringCall?: (request: ModelRequest) => Promise<void>; onRequest?: (request: ModelRequest) => void } = {}): ProviderProtocol {
  let investigatorCalls = 0;
  return {
    async *stream(request, signal) {
      options.onRequest?.(request);
      const last = request.payload.messages.at(-1)?.content ?? '';
      if (request.payload.tools?.length) {
        investigatorCalls++;
        if (investigatorCalls === 1) {
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'provider-call-1', name: 'lookup', arguments: '{"query":"local record"}' }] };
          return;
        }
        const toolMessage = request.payload.messages.find(message => message.role === 'tool');
        assert(toolMessage?.role === 'tool');
        if (options.duringCall) await options.duringCall(request);
        signal.throwIfAborted();
        yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'end',name:'end',arguments:JSON.stringify({text:options.conclusion ?? 'The record was verified by the investigation.'})}]};
        return;
      }
      assert.match(last, /adopted investigation|Draft/);
      yield { type: 'result', text: 'the adopted finding supports the requested answer', stop: 'stop' };
    },
  };
}

async function setup(t: test.TestContext, args: { schema?: ModelTool['parameters']; protocol: ProviderProtocol; workflow?: ReturnType<typeof makeWorkflow> }) {
  const mcp = await mcpFixture(args.schema);
  const dataDir = await mkdtemp(join(tmpdir(), 'solaris-workflow-mcp-'));
  const tool = defineMcpTool({
    name: 'lookup', description: 'Look up a record', parameters,
    mcp: { url: mcp.url, tool: 'remote_lookup' },
  });
  const options: ServerOptions = {
    dataDir, channels: [args.workflow ?? makeWorkflow({})], providers: [provider], implementationHashes:{research:implementationHash},
    authorize: () => true, resolveCredential: () => 'unused', protocol: args.protocol, registeredTools: [tool],
  };
  const core = await createAgentServer(options);
  t.after(async () => { await core.close(); await mcp.close(); await rm(dataDir, { recursive: true, force: true }); });
  return { core, mcp };
}

async function createSubmission(core: Awaited<ReturnType<typeof createAgentServer>>) {
  const session = await core.createSession({ channel: 'research', sessionId: randomUUID(), principal: owner });
  const submission = await session.submit({branchId:'main', requestId: 'research-1', content: 'What does the record show?' });
  return { session, submission };
}

test('fixed workflow investigates, adopts a checkpoint, requests a draft, and finishes after one MCP execution', async t => {
  const requests: ModelRequest[] = [];
  const { core, mcp } = await setup(t, { protocol: modelProtocol({ onRequest: request => requests.push(request) }) });
  const { session, submission } = await createSubmission(core);
  assert.deepEqual(await submission.wait(), {
    status: 'completed', output: { answer: 'Final answer: the adopted finding supports the requested answer' },
  });
  assert.equal(mcp.calls.filter(call => call.method === 'tools/call').length, 1);
  assert.deepEqual(requests.map(request => request.payload.tools?.map(tool => tool.name) ?? []), [['lookup','end'], ['lookup','end'], []]);
  assert(requests.at(-1)?.payload.messages.at(-1)?.content.includes('The record was verified by the investigation.'));
  assert.equal((await session.view()).latestInput?.status, 'completed');
  const facts=await session.toolFacts({requestId:'research-1',investigationRef:'conversation:investigation'});
  assert.deepEqual(facts.items.map(fact=>[fact.name,fact.outcome]),[['lookup','succeeded'],['end','succeeded']]);
  assert.deepEqual(facts.items[0].arguments,{value:{query:'local record'}});
});

test('remote schema mismatch prevents the MCP call during the fixed workflow', async t => {
  const changed: ModelTool['parameters'] = {
    type: 'object', properties: { query: { type: 'number' } }, required: ['query'], additionalProperties: false,
  };
  const { core, mcp } = await setup(t, { schema: changed, protocol: modelProtocol() });
  const { submission } = await createSubmission(core);
  assert.equal((await submission.wait()).status, 'completed');
  assert.equal(mcp.calls.filter(call => call.method === 'tools/call').length, 0);
  assert(mcp.calls.some(call => call.method === 'tools/list'));
});

test('cancellation after child conclusion never publishes the unadopted sub-conclusion', async t => {
  const childConcluded = deferred<string>();
  const allowAdoption = deferred();
  const secretConclusion = 'PRIVATE CHILD CONCLUSION 74a9';
  const workflow = makeWorkflow({
    afterInvestigation: async text => { childConcluded.resolve(text); await allowAdoption.promise; },
    readOutput: text => ({ answer: text }),
  });
  const { core } = await setup(t, {
    workflow,
    protocol: modelProtocol({ conclusion: secretConclusion }),
  });
  const { session, submission } = await createSubmission(core);
  assert.equal(await childConcluded.promise, secretConclusion);
  assert.equal((await session.cancel({branchId:'main'})).status, 'cancelled');
  allowAdoption.resolve();
  assert.deepEqual(await submission.wait(), { status: 'cancelled', code: 'cancelled' });
  const view = await session.view();
  assert.equal(view.latestInput?.status, 'cancelled');
  assert.equal('output' in (view.latestInput ?? {}), false);
  assert.equal(JSON.stringify(view).includes(secretConclusion), false);
});
