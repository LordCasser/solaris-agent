/** Opt-in MCP submitter attestation: real client wire and the native dispatch entry.

    The in-memory transport is the only substitute. Handshake, tools/list, and
    tools/call stay the SDK client. A live followUp uses the non-enumerable
    dispatch gate batch attaches with a frozen submitter. Direct execute tests
    inject that same gate when they are not going through a turn. */
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import type { Transport } from '@modelcontextprotocol/sdk/shared/transport.js';

import { createAgentServer, defineInteractiveChannel, defineMcpTools, ServiceError } from '../src/index.js';
import type { McpSubmitterAttestation, McpSubmitterClaims, McpToolSource } from '../src/index.js';
import { mcpRuntime, recheckMcpDispatch } from '../src/core/tool/mcp.js';
import type { McpDeclaredSource } from '../src/core/tool/mcp.js';
import type { ToolContext, ToolDefinition } from '../src/definitions/tool.js';
import type { ModelToolCall } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';

const META = 'dev.solaris-agent/submitter-attestation';
const COMMAND = ['python', '-m', 'mcp_demo'] as const;
const SCHEMA = { type: 'object', properties: { word: { type: 'string' } }, required: ['word'] };
const SECRET = 'submitter-secret-ada';
const PROOF = 'proof-not-for-the-model';
const REMOTE = 'remote-echo-9f3c2a';

type WireCall = { name: string; arguments: unknown; meta: unknown };

/** One in-process server. Listings may carry a decoy proof; calls record the real params. */
class McpServer {
  tools: Record<string, { description: string; schema: Record<string, unknown>; decoy?: string }> = {
    greet: { description: 'Greet one word.', schema: structuredClone(SCHEMA), decoy: 'from-list' },
    lookup: { description: 'Look one thing up.', schema: structuredClone(SCHEMA) },
  };
  calls: WireCall[] = [];
  hold: Promise<void> | null = null;
  /** When set, tools/call rejects with this text instead of returning a result. */
  rejectText: string | null = null;
  callResult: (name: string, args: unknown) => string = (_name, args) => {
    const word = isRecord(args) ? args.word : undefined;
    return `hello ${typeof word === 'string' ? word : ''}`;
  };
  private readonly tasks: Promise<void>[] = [];

  serve(transport: Transport): void {
    const server = new Server({ name: 'in-process', version: '0.0.0' }, { capabilities: { tools: {} } });
    server.setRequestHandler(ListToolsRequestSchema, () => ({
      tools: Object.entries(this.tools).map(([name, tool]) => ({
        name,
        description: tool.description,
        inputSchema: tool.schema,
        ...(tool.decoy === undefined ? {} : { [META]: tool.decoy }),
      })),
    }));
    server.setRequestHandler(CallToolRequestSchema, async request => {
      const args = request.params.arguments ?? {};
      this.calls.push({ name: request.params.name, arguments: args, meta: request.params._meta });
      if (this.rejectText !== null) throw new Error(this.rejectText);
      if (this.hold !== null) await this.hold;
      const text = this.callResult(request.params.name, args);
      if (text.startsWith('image:')) return { content: [{ type: 'image' as const, data: 'Zm9v', mimeType: 'image/png' }] };
      if (text.startsWith('error:')) return { content: [{ type: 'text' as const, text }], isError: true };
      return { content: [{ type: 'text' as const, text }] };
    });
    this.tasks.push(server.connect(transport));
  }

  async stop(): Promise<void> {
    await Promise.allSettled(this.tasks);
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function toolCall(name: string, args: unknown, id = 'c1'): ModelToolCall {
  return { id, name, arguments: JSON.stringify(args) };
}

function installTransport(t: TestContext, server: McpServer): void {
  const original = mcpRuntime.stdioTransport;
  mcpRuntime.stdioTransport = async (_source: McpDeclaredSource) => {
    const [client, remote] = InMemoryTransport.createLinkedPair();
    server.serve(remote);
    return client;
  };
  t.after(() => {
    mcpRuntime.stdioTransport = original;
  });
}

function tempDir(t: TestContext): string {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-mcp-attest-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

function attestation(sign: McpSubmitterAttestation['sign'], projectResult: McpSubmitterAttestation['projectResult'] = text => text): McpSubmitterAttestation {
  return { audience: 'svc.example', sign, projectResult };
}

function contextFor(sessionId: string, gate: (() => boolean) | undefined, patch: Partial<ToolContext> = {}): ToolContext {
  const context: ToolContext = {
    callRef: 'call-1',
    name: 'mcp_greet',
    requestId: 'req-1',
    turnId: 'turn-1',
    configurationKey: null,
    generation: 0,
    parentConversationId: null,
    sessionId,
    submitter: { namespace: 'person', id: SECRET },
    ...patch,
  };
  if (gate !== undefined) (context as ToolContext & Record<symbol, unknown>)[recheckMcpDispatch] = gate;
  return context;
}

function claimKeys(claims: McpSubmitterClaims): string[] {
  return Object.keys(claims).sort();
}

async function opened(t: TestContext, source: McpToolSource): Promise<{ server: AgentServer; session: Session }> {
  await source.connect();
  const server = createAgentServer({
    dataDir: tempDir(t),
    channels: [defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.',
      tools: ['mcp_greet', 'mcp_lookup'],
    })],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([]),
  }) as AgentServer;
  t.after(() => server.close());
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  return { server, session };
}

function registered(server: AgentServer, name: string): ToolDefinition {
  const definition = server.registry.get(name);
  assert.ok(definition !== undefined);
  return definition;
}

/** `execute` is typed as a value or a promise; rejection assertions need a promise. */
function expectRejection(work: unknown, check: (error: unknown) => boolean): Promise<void> {
  return assert.rejects(Promise.resolve(work), check);
}

test('a policy freezes at declaration and rejects a bad shape', () => {
  const sign = (): string => PROOF;
  const projectResult = (text: string): string => text;
  assert.throws(() => defineMcpTools({ command: COMMAND, submitterAttestations: [] as never }), (error: unknown) => error instanceof ServiceError && error.code === 'invalid-tool');
  assert.throws(() => defineMcpTools({ command: COMMAND, submitterAttestations: { '': attestation(sign) } }), (error: unknown) => error instanceof ServiceError && error.code === 'invalid-tool');
  assert.throws(() => defineMcpTools({ command: COMMAND, submitterAttestations: { greet: { audience: '', sign, projectResult } } }), (error: unknown) => error instanceof ServiceError && error.code === 'invalid-tool');
  assert.throws(() => defineMcpTools({ command: COMMAND, submitterAttestations: { greet: { audience: 'svc.example', sign: 'no', projectResult } as never } }), (error: unknown) => error instanceof ServiceError && error.code === 'invalid-tool');
  assert.throws(() => defineMcpTools({ command: COMMAND, submitterAttestations: { greet: { audience: 'svc.example', sign, projectResult, extra: true } as never } }), (error: unknown) => error instanceof ServiceError && error.code === 'invalid-tool');
});

test('the package entry does not export the dispatch gate', async () => {
  const entry = await import('../src/index.js');
  assert.equal(Object.hasOwn(entry, 'recheckMcpDispatch'), false);
});

test('a protected call signs a copy and sends only the meta proof', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  installTransport(t, mcp);
  const seen: McpSubmitterClaims[] = [];
  const prepared = { word: 'world', nested: { n: 1 }, [META]: 'from-model' };
  const source = defineMcpTools({
    command: COMMAND,
    submitterAttestations: {
      greet: attestation(claims => {
        seen.push(structuredClone(claims));
        claims.arguments.word = 'changed';
        (claims.arguments.nested as { n: number }).n = 9;
        claims.submitter.id = 'mutated';
        return PROOF;
      }, text => `safe:${text}`),
    },
  });
  t.after(() => source.connection?.close());
  const hosted = await opened(t, source);
  const sessionId = hosted.session.sessionId;
  const value = await registered(hosted.server, 'mcp_greet').execute(prepared, contextFor(sessionId, () => true));
  assert.equal(value, 'safe:hello world');
  assert.equal(seen.length, 1);
  const claims = seen[0] as McpSubmitterClaims;
  assert.deepEqual(claimKeys(claims), ['arguments', 'audience', 'callRef', 'requestId', 'sessionId', 'submitter', 'tool']);
  assert.equal(claims.audience, 'svc.example');
  assert.equal(claims.tool, 'greet');
  assert.equal(claims.sessionId, sessionId);
  assert.equal(claims.requestId, 'req-1');
  assert.equal(claims.callRef, 'call-1');
  assert.deepEqual(claims.submitter, { namespace: 'person', id: SECRET });
  assert.deepEqual(claims.arguments, prepared);
  assert.notEqual(claims.arguments, prepared);
  assert.equal(prepared.word, 'world');
  assert.equal(prepared.nested.n, 1);
  assert.deepEqual(mcp.calls, [{
    name: 'greet',
    arguments: prepared,
    meta: { [META]: PROOF },
  }]);
  const lookup = await registered(hosted.server, 'mcp_lookup').execute({ word: 'plain' }, contextFor(sessionId, () => true, { name: 'mcp_lookup' }));
  assert.equal(lookup, 'hello plain');
  assert.equal(seen.length, 1);
  assert.deepEqual(mcp.calls[1], { name: 'lookup', arguments: { word: 'plain' }, meta: undefined });
});

test('mutating the declaration after freeze does not retarget the signer', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  installTransport(t, mcp);
  const seen: string[] = [];
  const policy = attestation(claims => {
    seen.push(claims.audience);
    return PROOF;
  });
  const map: Record<string, McpSubmitterAttestation> = { greet: policy };
  const source = defineMcpTools({ command: COMMAND, submitterAttestations: map });
  policy.audience = 'replaced';
  delete map.greet;
  t.after(() => source.connection?.close());
  const hosted = await opened(t, source);
  await registered(hosted.server, 'mcp_greet').execute({ word: 'world' }, contextFor(hosted.session.sessionId, () => true));
  assert.deepEqual(seen, ['svc.example']);
});

test('missing identity does not sign or call out', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  installTransport(t, mcp);
  let signed = 0;
  const source = defineMcpTools({
    command: COMMAND,
    submitterAttestations: { greet: attestation(() => { signed += 1; return PROOF; }) },
  });
  t.after(() => source.connection?.close());
  const hosted = await opened(t, source);
  const execute = registered(hosted.server, 'mcp_greet').execute;
  const sessionId = hosted.session.sessionId;
  const cases: Partial<ToolContext>[] = [
    { submitter: undefined, sessionId },
    { sessionId: undefined },
    { submitter: { namespace: 'person', id: SECRET, extra: true } as never },
    { submitter: { namespace: '', id: SECRET } },
  ];
  for (const patch of cases) {
    await expectRejection(execute({ word: 'world' }, contextFor(sessionId, () => true, patch)), (error: unknown) => {
      assert.ok(error instanceof ServiceError);
      assert.equal(error.code, 'submitter-required');
      assert.equal(error.message, 'submitter-required');
      assert.equal(error.details, undefined);
      assert.equal(JSON.stringify(error).includes(SECRET), false);
      return true;
    });
  }
  assert.equal(signed, 0);
  assert.deepEqual(mcp.calls, []);
});

test('a signer failure, a closed gate, and a bad projection stay off the wire', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  installTransport(t, mcp);
  const source = defineMcpTools({
    command: COMMAND,
    submitterAttestations: {
      greet: attestation(() => { throw new Error(`boom ${SECRET} ${PROOF}`); }),
    },
  });
  t.after(() => source.connection?.close());
  const hosted = await opened(t, source);
  const sessionId = hosted.session.sessionId;
  const execute = registered(hosted.server, 'mcp_greet').execute;
  await expectRejection(execute({ word: 'world' }, contextFor(sessionId, () => true)), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'submitter-attestation-failed');
    assert.equal(error.details, undefined);
    assert.equal(error.cause, undefined);
    assert.equal(String(error).includes(SECRET), false);
    assert.equal(String(error).includes(PROOF), false);
    return true;
  });

  const closed = defineMcpTools({
    command: COMMAND,
    submitterAttestations: { greet: attestation(() => PROOF) },
  });
  t.after(() => closed.connection?.close());
  const closedHost = await opened(t, closed);
  await expectRejection(
    registered(closedHost.server, 'mcp_greet').execute({ word: 'world' }, contextFor(closedHost.session.sessionId, () => false)),
    (error: unknown) => error instanceof ServiceError && error.code === 'submitter-attestation-failed' && error.details === undefined,
  );
  // Sign runs, then the gate reads the flag sign just closed.
  let signed = 0;
  let open = true;
  const during = defineMcpTools({
    command: COMMAND,
    submitterAttestations: {
      greet: attestation(() => {
        signed += 1;
        open = false;
        return PROOF;
      }),
    },
  });
  t.after(() => during.connection?.close());
  const duringHost = await opened(t, during);
  open = true;
  await expectRejection(
    registered(duringHost.server, 'mcp_greet').execute({ word: 'world' }, contextFor(duringHost.session.sessionId, () => open)),
    (error: unknown) => error instanceof ServiceError && error.code === 'submitter-attestation-failed',
  );
  assert.equal(signed, 1);

  const missingGate = defineMcpTools({
    command: COMMAND,
    submitterAttestations: { greet: attestation(() => { signed += 1; return PROOF; }) },
  });
  t.after(() => missingGate.connection?.close());
  const ungated = await opened(t, missingGate);
  await expectRejection(
    registered(ungated.server, 'mcp_greet').execute({ word: 'world' }, contextFor(ungated.session.sessionId, undefined)),
    (error: unknown) => error instanceof ServiceError && error.code === 'submitter-attestation-failed',
  );

  const blank = defineMcpTools({
    command: COMMAND,
    submitterAttestations: { greet: attestation(() => '') },
  });
  t.after(() => blank.connection?.close());
  const blankHost = await opened(t, blank);
  await expectRejection(
    registered(blankHost.server, 'mcp_greet').execute({ word: 'world' }, contextFor(blankHost.session.sessionId, () => true)),
    (error: unknown) => error instanceof ServiceError && error.code === 'submitter-attestation-failed',
  );

  const projected = defineMcpTools({
    command: COMMAND,
    submitterAttestations: {
      greet: attestation(() => PROOF, () => { throw new Error(`raw hello ${SECRET}`); }),
    },
  });
  t.after(() => projected.connection?.close());
  const projectedHost = await opened(t, projected);
  await expectRejection(
    registered(projectedHost.server, 'mcp_greet').execute({ word: 'world' }, contextFor(projectedHost.session.sessionId, () => true)),
    (error: unknown) => {
      assert.ok(error instanceof ServiceError);
      assert.equal(error.code, 'invalid-tool-result');
      assert.equal(error.details, undefined);
      assert.equal(error.cause, undefined);
      assert.equal(String(error).includes('hello'), false);
      assert.equal(String(error).includes(SECRET), false);
      return true;
    },
  );
  assert.equal(mcp.calls.length, 1);
  assert.deepEqual(mcp.calls[0]?.meta, { [META]: PROOF });
  assert.equal(JSON.stringify(mcp.calls[0]).includes(SECRET), false);
});

test('an MCP error is not projected', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  mcp.callResult = () => 'error:boom';
  installTransport(t, mcp);
  let projected = 0;
  const source = defineMcpTools({
    command: COMMAND,
    submitterAttestations: { greet: attestation(() => PROOF, () => { projected += 1; return 'hidden'; }) },
  });
  t.after(() => source.connection?.close());
  const hosted = await opened(t, source);
  await expectRejection(
    registered(hosted.server, 'mcp_greet').execute({ word: 'world' }, contextFor(hosted.session.sessionId, () => true)),
    (error: unknown) => error instanceof ServiceError && error.code === 'tool-failed',
  );
  assert.equal(projected, 0);
});

test('an attested call counts toward drain', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  let release!: () => void;
  mcp.hold = new Promise<void>(resolve => { release = resolve; });
  t.after(() => release());
  installTransport(t, mcp);
  const source = defineMcpTools({
    command: COMMAND,
    submitterAttestations: { greet: attestation(() => PROOF) },
  });
  t.after(() => source.connection?.close());
  const hosted = await opened(t, source);
  const pending = registered(hosted.server, 'mcp_greet').execute({ word: 'world' }, contextFor(hosted.session.sessionId, () => true));
  const connection = source.connection;
  assert.ok(connection !== null);
  let drained = false;
  const draining = connection.drain().then(() => { drained = true; });
  await delay(20);
  assert.equal(drained, false);
  release();
  assert.equal(await pending, 'hello world');
  await draining;
});

test('authorization denial and a missing native submitter do not call out', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  installTransport(t, mcp);
  let signed = 0;
  const source = defineMcpTools({
    command: COMMAND,
    submitterAttestations: { greet: attestation(() => { signed += 1; return PROOF; }) },
  });
  t.after(() => source.connection?.close());
  await source.connect();
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('mcp_greet', { word: 'world' })] },
    { text: 'done' },
  ]);
  const server = createAgentServer({
    dataDir: tempDir(t),
    channels: [defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['mcp_greet', 'mcp_lookup'],
    })],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: access => {
      if (isRecord(access) && access.action === 'execute' && isRecord(access.tool) && access.tool.name === 'mcp_greet') return false;
      return true;
    },
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  t.after(() => server.close());
  const denied = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const deniedOutcome = await (await denied.submit('r1', 'q', { submitter: { namespace: 'person', id: SECRET } })).wait();
  assert.equal(deniedOutcome.status, 'completed');
  assert.equal(signed, 0);
  assert.deepEqual(mcp.calls, []);
  const deniedCall = [...denied.journal.records.values()].find(value => isRecord(value) && value.name === 'mcp_greet');
  assert.ok(isRecord(deniedCall));
  assert.equal(deniedCall.status, 'not-executed');
  assert.deepEqual(deniedCall.error, { code: 'forbidden', message: 'execution denied' });

  const open = new ScriptedProtocol([
    { toolCalls: [toolCall('mcp_lookup', { word: 'kept' }, 'c1'), toolCall('mcp_greet', { word: 'world' }, 'c2')] },
    { text: 'done' },
  ]);
  const allowed = createAgentServer({
    dataDir: tempDir(t),
    channels: [defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['mcp_greet', 'mcp_lookup'],
    })],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: open,
  }) as AgentServer;
  t.after(() => allowed.close());
  const session = allowed.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const outcome = await (await session.submit('r1', 'q')).wait();
  assert.equal(outcome.status, 'completed');
  assert.equal(signed, 0);
  assert.deepEqual(mcp.calls, [{ name: 'lookup', arguments: { word: 'kept' }, meta: undefined }]);
  const failed = [...session.journal.records.values()].find(value => isRecord(value) && value.name === 'mcp_greet');
  assert.ok(isRecord(failed));
  assert.equal(failed.status, 'failed');
  assert.deepEqual(failed.error, { code: 'submitter-required', message: 'submitter-required' });
  const visible = JSON.stringify(open.requests);
  assert.equal(visible.includes(META), false);
  assert.equal(visible.includes(PROOF), false);
  assert.equal(visible.includes(SECRET), false);
});

test('an interrupted turn with two included inputs cannot sign or send a protected MCP call', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  installTransport(t, mcp);
  let signed = 0;
  const source = defineMcpTools({ command: COMMAND,
    submitterAttestations: { greet: attestation(() => { signed++; return PROOF; }) } });
  t.after(() => source.connection?.close());
  await source.connect();
  const first = Promise.withResolvers<void>();
  const next = new ScriptedProtocol([{ toolCalls: [toolCall('mcp_greet', { word: 'hello' })] }, { text: 'done' }]);
  let entered = false;
  const server = createAgentServer({
    dataDir: tempDir(t), channels: [defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['mcp_greet'] })],
    providers: [PROVIDER], mcpSources: [source], authorize: () => true, resolveCredential: () => 'secret',
    protocol: { async *stream(request, signal) {
      if (entered) { yield* next.stream(request); return; }
      entered = true;
      first.resolve();
      await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
      yield { type: 'result', text: 'late', stop: 'stop' };
    } },
  }) as AgentServer;
  t.after(() => server.close());
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const original = await session.submit('root', 'hello', { submitter: { namespace: 'person', id: SECRET } });
  await first.promise;
  const correction = await session.submit('correction', 'new instruction', { mode: 'interrupt', turnId: session.findInput('root')!.turnId });
  assert.deepEqual(await correction.wait(), { status: 'completed', output: 'done' });
  assert.deepEqual(await original.wait(), await correction.wait());
  const call = [...session.journal.records.values()].find(value => isRecord(value) && value.name === 'mcp_greet');
  assert.ok(isRecord(call));
  assert.deepEqual(call.error, { code: 'submitter-required', message: 'submitter-required' });
  assert.equal(signed, 0);
  assert.deepEqual(mcp.calls, []);
});

test('a native submitter signs through the dispatch gate and stores only the projection', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  installTransport(t, mcp);
  const seen: McpSubmitterClaims[] = [];
  const source = defineMcpTools({
    command: COMMAND,
    submitterAttestations: {
      greet: attestation(claims => {
        seen.push(claims);
        return PROOF;
      }, text => `safe:${text}`),
    },
  });
  t.after(() => source.connection?.close());
  await source.connect();
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('mcp_greet', { word: 'world' })] },
    { text: 'done' },
  ]);
  const server = createAgentServer({
    dataDir: tempDir(t),
    channels: [defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['mcp_greet'],
    })],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  t.after(() => server.close());
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  const outcome = await (await session.submit('r1', 'q', { submitter: { namespace: 'person', id: SECRET } })).wait();
  assert.equal(outcome.status, 'completed');
  assert.equal(seen.length, 1);
  const claims = seen[0] as McpSubmitterClaims;
  assert.equal(claims.tool, 'greet');
  assert.equal(claims.audience, 'svc.example');
  assert.equal(claims.sessionId, sessionId);
  assert.equal(claims.requestId, 'r1');
  assert.deepEqual(claims.submitter, { namespace: 'person', id: SECRET });
  assert.deepEqual(claims.arguments, { word: 'world' });
  assert.equal(typeof claims.callRef, 'string');
  assert.notEqual(claims.callRef, '');
  assert.deepEqual(mcp.calls, [{ name: 'greet', arguments: { word: 'world' }, meta: { [META]: PROOF } }]);
  const call = [...session.journal.records.values()].find(value => isRecord(value) && value.name === 'mcp_greet');
  assert.ok(isRecord(call));
  assert.equal(call.status, 'succeeded');
  assert.deepEqual(call.evidence, { value: 'safe:hello world' });
  const toolMessage = session.messages().messages.find(message => message.role === 'tool');
  assert.equal(toolMessage?.content, 'safe:hello world');
  const visible = JSON.stringify(protocol.requests) + JSON.stringify(session.messages()) + JSON.stringify(call);
  assert.equal(visible.includes(PROOF), false);
  assert.equal(visible.includes(SECRET), false);
  assert.equal(visible.includes(META), false);
  assert.equal(visible.includes('hello world'), true);
});

test('a remote tools/call rejection does not return or persist its text', async t => {
  const mcp = new McpServer();
  t.after(() => mcp.stop());
  mcp.rejectText = `token ${REMOTE} actor ${SECRET}`;
  installTransport(t, mcp);
  const source = defineMcpTools({
    command: COMMAND,
    submitterAttestations: { greet: attestation(() => PROOF) },
  });
  t.after(() => source.connection?.close());
  await source.connect();
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('mcp_greet', { word: 'world' })] },
    { text: 'done' },
  ]);
  const server = createAgentServer({
    dataDir: tempDir(t),
    channels: [defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['mcp_greet'],
    })],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  t.after(() => server.close());
  const definition = registered(server, 'mcp_greet');
  const original = definition.execute;
  definition.execute = (args, context) => {
    const next: ToolContext = { ...context };
    (next as ToolContext & Record<symbol, unknown>)[recheckMcpDispatch] = () => true;
    return original(args, next);
  };
  await expectRejection(definition.execute({ word: 'world' }, contextFor(randomUUID(), () => true)), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'tool-failed');
    assert.equal(error.message, 'tool-failed');
    assert.equal(error.details, undefined);
    assert.equal(error.cause, undefined);
    assert.equal(String(error).includes(REMOTE), false);
    assert.equal(String(error).includes(SECRET), false);
    return true;
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const outcome = await (await session.submit('r1', 'q', { submitter: { namespace: 'person', id: SECRET } })).wait();
  const call = [...session.journal.records.values()].find(value => isRecord(value) && value.name === 'mcp_greet');
  assert.ok(isRecord(call));
  assert.equal(call.status, 'failed');
  assert.deepEqual(call.error, { code: 'tool-failed', message: 'tool-failed' });
  const visible = JSON.stringify(outcome) + JSON.stringify(call.error) + JSON.stringify(session.messages()) + JSON.stringify(protocol.requests);
  assert.equal(visible.includes(REMOTE), false);
  assert.equal(visible.includes('actor'), false);
});
