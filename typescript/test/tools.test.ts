/** F5 tool layer: declaration, registry, execution chain, evidence, receipts, end. */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import vm from 'node:vm';

import { prepare } from '../src/core/tool/arguments.js';
import { serialize } from '../src/core/tool/evidence.js';
import { projectedContent } from '../src/core/tool/projection.js';
import { clone } from '../src/util/json.js';
import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { Access } from '../src/session/session.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { makeToolsServer, PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

type Harness = { server: AgentServer; dataDir: string; session: Session };

const ECHO_SCHEMA = { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] };

/** The standard test tool; `calls` records every dispatch. */
function echoTool(calls: unknown[][] = []): ToolDefinition {
  return defineTool({
    name: 'echo',
    description: 'Echo the query back.',
    parameters: ECHO_SCHEMA,
    execute: args => {
      calls.push([args]);
      return { echoed: (args as { query: string }).query };
    },
  });
}

/** Register the shared cleanup: close every server opened by a test, then drop its volume. */
function cleanup(t: TestContext, dataDir: string): AgentServer[] {
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return servers;
}

function start(t: TestContext, protocol: ScriptedProtocol, assembly: { tools?: readonly ToolDefinition[]; authorize?: (access: Access) => boolean | null | undefined; limits?: { timeoutMs?: number; maxToolCalls?: number }; channelTools?: readonly string[] } = {}): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tools-'));
  const servers = cleanup(t, dataDir);
  const server = makeToolsServer(dataDir, protocol, assembly);
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  return { server, dataDir, session };
}

function journalLines(dataDir: string, session: Session): JournalLine[] {
  const text = readFileSync(join(dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

function values(lines: JournalLine[], id: string): Record<string, unknown>[] {
  return lines.flatMap(line => line.changes).filter(change => change.id === id).map(change => change.value);
}

function entries(lines: JournalLine[], prefix: string): { id: string; value: Record<string, unknown> }[] {
  return lines.flatMap(line => line.changes).filter(change => change.id.startsWith(prefix));
}

/** The latest record value of one turn, addressed by its own turn id.

    A turn is keyed `turn:<turnId>`; the input it opened names that id, so a
    lookup by requestId resolves through the input record. */
function turnOf(lines: JournalLine[], requestId: string): Record<string, unknown> {
  const input = values(lines, `input:${requestId}`).at(-1);
  assert.ok(input !== undefined, `input ${requestId} must be committed`);
  const turnId = input.turnId;
  assert.equal(typeof turnId, 'string', `input ${requestId} must be bound to a turn`);
  const turn = values(lines, `turn:${turnId as string}`).at(-1);
  assert.ok(turn !== undefined, `turn ${turnId as string} must be committed`);
  return turn;
}

/** The latest value per record id, in first-commit order.

    An unsafe tool commits a running dispatch row ahead of its dispatch and
    the terminal replaces it later, so reading rows directly would double
    the calls; the facts a row count used to pin are the per-id latest. */
function latest(lines: JournalLine[], prefix: string): Map<string, Record<string, unknown>> {
  const latest = new Map<string, Record<string, unknown>>();
  for (const change of lines.flatMap(line => line.changes)) {
    if (change.id.startsWith(prefix)) latest.set(change.id, change.value);
  }
  return latest;
}

function call(toolCall: { id: string; name: string; arguments: string }): { id: string; name: string; arguments: string } {
  return toolCall;
}

test('declarations reject reserved names, duplicates and unknown channel tools', () => {
  for (const name of ['end', 'read_artifact', 'search_tools', 'search_skills', 'load_skill']) {
    assert.throws(() => defineTool({ name, description: 'x', parameters: { type: 'object' }, execute: () => 1 }), (error: unknown) => {
      assert.ok(error instanceof ServiceError);
      assert.equal(error.code, 'reserved-tool-name');
      return true;
    });
  }
  assert.throws(() => defineTool({ name: 'bad name', description: 'x', parameters: { type: 'object' }, execute: () => 1 }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool');
    return true;
  });
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'x', tools: ['nope'] });
  assert.throws(() => createAgentServer({
    dataDir: '.',
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [echoTool()],
    authorize: () => true,
    resolveCredential: () => 'secret',
  }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-channel');
    return true;
  });
  assert.throws(() => createAgentServer({
    dataDir: '.',
    channels: [defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'x', tools: ['echo'] })],
    providers: [PROVIDER],
    registeredTools: [echoTool(), echoTool()],
    authorize: () => true,
    resolveCredential: () => 'secret',
  }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool-name');
    return true;
  });
});

test('parameters require a top-level type of object', () => {
  const execute = (): number => 1;
  for (const parameters of [{}, { type: 'string' }, { properties: { q: { type: 'string' } } }]) {
    assert.throws(() => defineTool({ name: 'echo', description: 'x', parameters, execute }), (error: unknown) => {
      assert.ok(error instanceof ServiceError);
      assert.equal(error.code, 'invalid-tool');
      return true;
    });
  }
  const defined = defineTool({
    name: 'echo',
    description: 'x',
    parameters: { type: 'object', properties: { q: { type: 'string' } } },
    execute,
  });
  assert.equal(defined.parameters.type, 'object');
  assert.deepEqual(defined.parameters.properties, { q: { type: 'string' } });
});

test('a tool-enabled channel freezes the tool schema into every model request', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [call({ id: 'c1', name: 'echo', arguments: '{"query":"hi"}' })] },
    { text: 'final' },
  ]);
  const { dataDir, session } = start(t, protocol, { tools: [echoTool()] });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'final' });
  const tools = protocol.requests[0].payload.tools;
  assert.deepEqual(tools?.map(tool => tool.name), ['echo', 'read_artifact']);
  assert.deepEqual(tools?.[0].parameters, ECHO_SCHEMA);
  assert.deepEqual(protocol.requests[1].payload.tools?.map(tool => tool.name), ['echo', 'read_artifact']);
  const lines = journalLines(dataDir, session);
  const requests = entries(lines, 'request:').map(change => change.value);
  assert.deepEqual((requests[0].tools as { name: string }[]).map(tool => tool.name), ['echo', 'read_artifact']);
});

test('a successful call pairs its receipt and the next request carries it', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [call({ id: 'c1', name: 'echo', arguments: '{"query":"hi"}' })] },
    { text: 'final' },
  ]);
  const { dataDir, session } = start(t, protocol, { tools: [echoTool()] });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'final' });
  const lines = journalLines(dataDir, session);
  const calls = [...latest(lines, 'call:').values()];
  assert.equal(calls.length, 1, 'one declared echo call records one fact pair');
  assert.equal(calls[0].name, 'echo');
  assert.equal(calls[0].rawArguments, '{"query":"hi"}');
  assert.deepEqual(calls[0].prepared, { query: 'hi' });
  assert.equal(calls[0].status, 'succeeded');
  assert.deepEqual(calls[0].evidence, { value: { echoed: 'hi' } });
  assert.equal(typeof calls[0].callRef, 'string');
  assert.equal(calls[0].requestId, 'r1');
  const tail = protocol.requests[1].payload.messages.slice(-2);
  const records = session.journal.snapshot();
  const declaration = [...records].find(([id, value]) => id.startsWith('message:') && (value as Record<string, unknown>).toolCalls !== undefined)?.[1] as Record<string, unknown>;
  assert.ok(declaration);
  assert.equal(typeof declaration.responseRef, 'string');
  const request = records.get(`request:${declaration.responseRef}`) as Record<string, unknown>;
  assert.deepEqual(request.result, { stop: 'tools', text: '', blocks: [] });
  assert.deepEqual(request.owner, { submissionId: 'r1', conversationKey: 'conversation', turnId: calls[0].turnId });
  assert.equal(typeof declaration.createdAt, 'string');
  assert.deepEqual(declaration, { index: 2, role: 'assistant', content: '', blocks: [], responseRef: declaration.responseRef,
    createdAt: declaration.createdAt, requestId: 'r1', turnId: calls[0].turnId,
    toolCalls: [{ callRef: calls[0].callRef, id: 'c1', name: 'echo', arguments: '{"query":"hi"}' }] });
  assert.deepEqual(tail[0], declaration);
  assert.deepEqual(tail[1], { role: 'tool', content: '{"echoed":"hi"}', callId: 'c1' });
  const surface = session.messages().messages;
  assert.deepEqual(surface.map(item => [item.role, item.content]), [
    ['user', 'hello'],
    ['assistant', ''],
    ['tool', '{"echoed":"hi"}'],
    ['assistant', 'final'],
  ]);
  assert.equal(surface[2].name, 'echo');
  assert.equal(surface[2].isError, false);
});

test('a restart replays tool history and the next turn carries the receipts', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tools-'));
  const servers = cleanup(t, dataDir);
  const first = new ScriptedProtocol([
    { toolCalls: [call({ id: 'c1', name: 'echo', arguments: '{"query":"hi"}' })] },
    { text: 'first' },
  ]);
  const server = makeToolsServer(dataDir, first, { tools: [echoTool()] });
  servers.push(server);
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'first' });
  await server.close();
  const second = new ScriptedProtocol([{ text: 'second' }]);
  const reopened = makeToolsServer(dataDir, second, { tools: [echoTool()] });
  servers.push(reopened);
  const restored = reopened.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.deepEqual(restored.messages().messages.map(item => item.role), ['user', 'assistant', 'tool', 'assistant']);
  assert.deepEqual(await (await restored.submit('r2', 'again')).wait(), { status: 'completed', output: 'second' });
  assert.deepEqual(second.requests[0].payload.messages.map(message => message.role), [
    'system', 'user', 'assistant', 'tool', 'assistant', 'user',
  ]);
  assert.deepEqual(second.requests[0].payload.messages[3], { role: 'tool', content: '{"echoed":"hi"}', callId: 'c1' });
});

test('a denied tool call is not executed and reports forbidden', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [call({ id: 'c1', name: 'echo', arguments: '{"query":"hi"}' })] },
    { text: 'gave up' },
  ]);
  const dispatches: unknown[][] = [];
  const { dataDir, session } = start(t, protocol, {
    tools: [echoTool(dispatches)],
    authorize: access => (access.action === 'execute' && access.tool?.name === 'echo' ? false : true),
  });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'gave up' });
  assert.deepEqual(dispatches, []);
  const record = entries(journalLines(dataDir, session), 'call:').map(change => change.value)[0];
  assert.equal(record.status, 'not-executed');
  assert.deepEqual(record.error, { code: 'forbidden', message: 'execution denied' });
  const receipt = session.messages().messages.find(item => item.role === 'tool');
  assert.equal(receipt?.isError, true);
  assert.ok(receipt?.content.includes('forbidden'));
});

test('an undecidable tool authorization blocks the whole turn', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [call({ id: 'c1', name: 'echo', arguments: '{"query":"hi"}' })] },
  ]);
  const dispatches: unknown[][] = [];
  const { dataDir, session } = start(t, protocol, {
    tools: [echoTool(dispatches)],
    authorize: access => (access.action === 'execute' && access.tool?.name === 'echo' ? undefined : true),
  });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.deepEqual(dispatches, []);
  assert.equal(session.view().status, 'blocked');
  const lines = journalLines(dataDir, session);
  assert.equal(turnOf(lines, 'r1').status, 'blocked');
  // The undecided call pairs as not-executed and keeps its parsed snapshot, so
  // the history stays pairable and the authorization fact is recorded — a block
  // is not a disappearance of what the model requested.
  const [record] = entries(lines, 'call:').map(change => change.value);
  assert.equal(record.status, 'not-executed');
  assert.deepEqual(record.error, { code: 'authorization-unavailable', message: 'execution undecided' });
  assert.deepEqual(record.prepared, { query: 'hi' });
  const receipt = session.messages().messages.find(item => item.role === 'tool');
  assert.equal(receipt?.callRef, record.callRef);
  assert.equal(receipt?.isError, true);
});

test('P0-1: an earlier executed call of a blocked batch keeps its record', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [
      call({ id: 'c1', name: 'echo', arguments: '{"query":"first"}' }),
      call({ id: 'c2', name: 'later', arguments: '{"query":"second"}' }),
    ] },
  ]);
  const dispatches: unknown[][] = [];
  const { dataDir, session } = start(t, protocol, {
    tools: [echoTool(dispatches), defineTool({
      name: 'later',
      description: 'A second tool.',
      parameters: ECHO_SCHEMA,
      execute: args => {
        dispatches.push([args]);
        return { echoed: (args as { query: string }).query };
      },
    })],
    channelTools: ['echo', 'later'],
    // The first call is authorized; the second is undecidable.
    authorize: access => (access.action === 'execute' && access.tool?.name === 'later' ? undefined : true),
  });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'blocked', code: 'authorization-unavailable' });
  // Only the first call ran; the second never dispatched.
  assert.deepEqual(dispatches, [[{ query: 'first' }]]);
  const lines = journalLines(dataDir, session);
  assert.equal(turnOf(lines, 'r1').status, 'blocked');
  // The executed call is not lost with the blocked batch: its record and
  // receipt persist, and the undecided one pairs as not-executed.
  const calls = [...latest(lines, 'call:').values()];
  assert.deepEqual(calls.map(record => [record.name, record.status]), [
    ['echo', 'succeeded'],
    ['later', 'not-executed'],
  ]);
  assert.deepEqual(calls[0].evidence, { value: { echoed: 'first' } });
  assert.deepEqual((calls[1].error as Record<string, unknown>).code, 'authorization-unavailable');
  assert.deepEqual(session.messages().messages.map(item => item.role), ['user', 'assistant', 'tool', 'tool']);
});

test('P0-1/M3: a stop during a tool execution closes the call and never delivers its result', async t => {
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const late: unknown[] = [];
  const slowTool = defineTool({
    name: 'slow',
    description: 'A tool that runs until the turn stops.',
    parameters: ECHO_SCHEMA,
    execute: async () => {
      entered.resolve();
      await release.promise;
      late.push('result');
      return { echoed: 'late' };
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [call({ id: 'c1', name: 'slow', arguments: '{"query":"hang"}' })] },
  ]);
  const { dataDir, session } = start(t, protocol, { tools: [slowTool], channelTools: ['slow'] });
  const submission = await session.submit('r1', 'hello');
  await entered.promise;
  const cancelling = session.cancel();
  await Promise.race([cancelling, delay(2_000)]);
  // Let the host callback run to completion after the stop: the tool still
  // finishes, but its result is never delivered as a success.
  release.resolve();
  await delay(50);
  assert.deepEqual(await submission.wait(), { status: 'cancelled' });
  const lines = journalLines(dataDir, session);
  assert.equal(turnOf(lines, 'r1').status, 'cancelled');
  // M3 negative control: removing the stop race would let the late value settle
  // the call as succeeded and the turn as completed, so this must stay failed.
  const calls = [...latest(lines, 'call:').values()];
  assert.deepEqual(calls.map(record => [record.name, record.status, (record.error as { code?: string } | undefined)?.code]), [
    ['slow', 'failed', 'result-unknown'],
  ]);
  assert.equal(calls[0].evidence, undefined);
  // The callback did run to completion, so this is a discarded result and not
  // an action that never happened.
  assert.deepEqual(late, ['result']);
  assert.equal(session.view().status, 'cancelled');
  assert.deepEqual(session.messages().messages.map(item => item.role), ['user', 'assistant', 'tool']);
});

test('an uninvited end is unknown and does not block a legal call or the plain reply', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [
      call({ id: 'c1', name: 'echo', arguments: '{"query":"hi"}' }),
      call({ id: 'c2', name: 'end', arguments: '{"summary":"done"}' }),
    ] },
    { text: 'done' },
  ]);
  const dispatches: unknown[][] = [];
  const { dataDir, session } = start(t, protocol, { tools: [echoTool(dispatches)] });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'done' });
  assert.deepEqual(dispatches, [[{ query: 'hi' }]]);
  const calls = [...latest(journalLines(dataDir, session), 'call:').values()];
  assert.deepEqual(calls.map(record => [record.name, record.status, (record.error as { code?: string } | undefined)?.code]), [
    ['echo', 'succeeded', undefined],
    ['end', 'not-executed', 'tool-not-allowed'],
  ]);
  const lines = journalLines(dataDir, session);
  const stored = turnOf(lines, 'r1');
  assert.equal(stored.status, 'completed');
  assert.equal(typeof stored.responseRef, 'string');
  assert.equal(Object.hasOwn(stored, 'output'), false);
  const hydrated = session.journal.records.get(`turn:${stored.turnId as string}`) as { output?: unknown; responseRef?: string };
  assert.equal(hydrated.output, 'done');
  assert.equal(hydrated.responseRef, stored.responseRef);
  const plain = session.messages().messages.find(item => item.role === 'assistant' && item.toolCalls === undefined);
  assert.equal(plain?.content, 'done');
  assert.equal(plain?.responseRef, stored.responseRef);
});

test('oversize evidence becomes an artifact the model pages with read_artifact', async t => {
  const big = 'x'.repeat(9000);
  const bigValue = { data: big, for: 'hi' };
  const artifactRef = createHash('sha256').update(JSON.stringify(bigValue), 'utf8').digest('hex');
  const protocol = new ScriptedProtocol([
    { toolCalls: [call({ id: 'c1', name: 'big', arguments: '{"query":"hi"}' })] },
    { toolCalls: [call({ id: 'c2', name: 'read_artifact', arguments: JSON.stringify({ artifactRef, offset: 0, limit: 32 }) })] },
    { text: 'read it' },
  ]);
  const bigTool = defineTool({
    name: 'big',
    description: 'Return a large value.',
    parameters: ECHO_SCHEMA,
    execute: args => ({ data: big, for: (args as { query: string }).query }),
  });
  const accesses: Access[] = [];
  const { dataDir, session } = start(t, protocol, {
    tools: [bigTool],
    channelTools: ['big'],
    authorize: access => {
      accesses.push(access);
      return true;
    },
  });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'read it' });
  const artifact = join(dataDir, 'chat', session.sessionId, 'artifacts', `${artifactRef}.json`);
  assert.equal(existsSync(artifact), true);
  assert.equal(readFileSync(artifact, 'utf8'), JSON.stringify(bigValue));
  const calls = [...latest(journalLines(dataDir, session), 'call:').values()];
  assert.deepEqual(calls[0].evidence, { artifactRef, bytes: Buffer.byteLength(JSON.stringify(bigValue), 'utf8') });
  assert.equal(calls[0].status, 'succeeded');
  const firstReceipt = session.messages().messages.find(item => item.role === 'tool' && item.name === 'big');
  assert.ok(firstReceipt !== undefined);
  const saved = calls[0].continuation as { p1: string; kind: string; bytes: number; digest: string };
  assert.equal(saved.kind, 'evidence');
  assert.equal(saved.digest, artifactRef);
  assert.equal(saved.bytes, Buffer.byteLength(JSON.stringify(bigValue), 'utf8'));
  const callRef = calls[0].callRef;
  assert.equal(typeof callRef, 'string');
  assert.equal(saved.p1, `p1.${createHash('sha256').update(`p1\0${session.sessionId}\0${callRef}\0evidence`, 'utf8').digest('hex')}`);
  const matched = /^(?<prefix>[\s\S]*)\n\[truncated model text; source=evidence]\nread_artifact\(\{"artifactRef":"(?<ref>p1\.[0-9a-f]{64})","offset":(?<offset>\d+),"limit":8192\}\)$/.exec(firstReceipt.content);
  assert.ok(matched?.groups);
  assert.equal(matched.groups.ref, saved.p1);
  assert.equal(Number(matched.groups.offset), Buffer.byteLength(matched.groups.prefix, 'utf8'));
  assert.ok(Buffer.byteLength(firstReceipt.content, 'utf8') <= 8192);
  const terminal = journalLines(dataDir, session).find(line => line.changes.some(change => change.id === `call:${callRef}` && change.value.status === 'succeeded'));
  assert.equal(terminal?.changes.some(change => change.value.role === 'tool' && change.value.content === firstReceipt.content), true);
  const readReceipt = session.messages().messages.find(item => item.name === 'read_artifact');
  assert.ok(readReceipt !== undefined);
  assert.ok(Buffer.byteLength(readReceipt.content, 'utf8') <= 8192);
  const page = JSON.parse(readReceipt.content) as { artifactRef: string; text: string; nextOffset: number; done: boolean };
  assert.equal(page.artifactRef, artifactRef);
  assert.ok(page.text.includes('xxxx'));
  assert.equal(page.nextOffset, 32);
  assert.equal(page.done, false);
  const readCall = calls.find(record => record.name === 'read_artifact');
  assert.ok(readCall !== undefined);
  assert.equal(readCall.producerCallRef, callRef);
  assert.deepEqual(readCall.evidence, { value: page });
  assert.equal(Object.hasOwn(readCall, 'continuation'), false);
  const read = accesses.find(access => access.action === 'read' && access.tool?.name === 'read_artifact');
  assert.deepEqual(read?.tool?.name, 'read_artifact');
  // sources 是 access 的兄弟字段:证据读取带产出工具声明的来源(big 未声明 → [])
  assert.deepEqual(read?.sources, []);
});

test('exceeding maxToolCalls fails the turn before any dispatch', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [
      call({ id: 'c1', name: 'echo', arguments: '{"query":"a"}' }),
      call({ id: 'c2', name: 'echo', arguments: '{"query":"b"}' }),
    ] },
  ]);
  const dispatches: unknown[][] = [];
  const { dataDir, session } = start(t, protocol, { tools: [echoTool(dispatches)], limits: { maxToolCalls: 1 } });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'tool-limit' });
  assert.deepEqual(dispatches, []);
  assert.equal(protocol.calls, 1);
  const lines = journalLines(dataDir, session);
  assert.equal(turnOf(lines, 'r1').code, 'tool-limit');
  assert.deepEqual(entries(lines, 'call:'), []);
});

test('invalid tool arguments are not executed and the error returns to the model', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [call({ id: 'c1', name: 'echo', arguments: '{}' })] },
    { text: 'corrected' },
  ]);
  const dispatches: unknown[][] = [];
  const { dataDir, session } = start(t, protocol, { tools: [echoTool(dispatches)] });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'corrected' });
  assert.deepEqual(dispatches, []);
  const record = entries(journalLines(dataDir, session), 'call:').map(change => change.value)[0];
  assert.equal(record.rawArguments, '{}');
  assert.equal(record.status, 'failed');
  assert.deepEqual(record.error, {
    code: 'invalid-arguments',
    message: 'arguments.query: required',
    details: { constraint: 'arguments', field: '$.query', expected: 'string' },
  });
  const receipt = session.messages().messages.find(item => item.role === 'tool');
  assert.equal(receipt?.isError, true);
  const carried = protocol.requests[1].payload.messages.at(-1);
  assert.deepEqual(carried, { role: 'tool', content: receipt?.content, callId: 'c1' });
});

/** One echo whose execute returns a fixed host value. Schema accepts `{}`. */
function returning(value: unknown): ToolDefinition {
  return defineTool({
    name: 'echo',
    description: 'Return one host value.',
    parameters: { type: 'object' },
    execute: () => value,
  });
}

/** The latest call record and the raw journal text of one finished submit. */
async function submitted(t: TestContext, tool: ToolDefinition, valueName = 'echo', rawArguments = '{}'): Promise<{ record: Record<string, unknown>; text: string; artifacts: string }> {
  const protocol = new ScriptedProtocol([
    { toolCalls: [call({ id: 'c1', name: valueName, arguments: rawArguments })] },
    { text: 'continued' },
  ]);
  const { dataDir, session } = start(t, protocol, { tools: [tool] });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'continued' });
  const text = readFileSync(join(dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8');
  const record = [...latest(text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine), 'call:').values()][0];
  assert.ok(record !== undefined);
  return { record, text, artifacts: join(dataDir, 'chat', session.sessionId, 'artifacts') };
}

test('a non-finite tool result fails as invalid-tool-result and is not stored as null', async t => {
  const small = await submitted(t, returning({ n: Number.NaN }));
  assert.equal(small.record.status, 'failed');
  assert.equal('evidence' in small.record, false);
  assert.deepEqual(small.record.error, { code: 'invalid-tool-result', message: 'invalid-tool-result' });
  assert.equal(small.text.includes('"n":null'), false);
  assert.equal(small.text.includes('NaN'), false);
  assert.equal(existsSync(small.artifacts), false);
  // Above the inline bound the old serializer wrote {"n":null} into the artifact and the call succeeded.
  const large = await submitted(t, returning({ n: Number.NaN, pad: 'x'.repeat(9000) }));
  assert.equal(large.record.status, 'failed');
  assert.equal('evidence' in large.record, false);
  assert.equal((large.record.error as { code: string }).code, 'invalid-tool-result');
  assert.equal(large.text.includes('"n":null'), false);
  assert.equal(existsSync(large.artifacts), false);
});

/** One tool whose `parse` replaces the model object and whose execute echoes it. */
function parsedEcho(parse: () => unknown, ran: { count: number }): ToolDefinition {
  return defineTool({
    name: 'echo',
    description: 'Return the prepared arguments.',
    parameters: { type: 'object' },
    parse: () => parse(),
    execute: args => {
      ran.count += 1;
      return { saw: args };
    },
  });
}

test('an unconstrained parse result with non-finite numbers is not stored as null', async t => {
  const ran = { count: 0 };
  const { record, text } = await submitted(t, parsedEcho(() => ({ n: Number.NaN, extra: Number.POSITIVE_INFINITY }), ran));
  assert.deepEqual({ status: record.status, evidence: record.evidence, journalNull: text.includes('"n":null'), ran: ran.count }, {
    status: 'failed',
    evidence: undefined,
    journalNull: false,
    ran: 0,
  });
  assert.equal(text.includes('"extra":null'), false);
  assert.deepEqual(record.error, {
    code: 'invalid-arguments',
    message: 'arguments: schema',
    details: { constraint: 'arguments', field: '$', expected: 'schema' },
  });
});

test('a boxed non-finite parse result is rejected the same way', async t => {
  const ran = { count: 0 };
  const { record, text } = await submitted(t, parsedEcho(() => ({ n: new Number(Number.NaN) }), ran));
  assert.equal(record.status, 'failed');
  assert.equal('evidence' in record, false);
  assert.equal(text.includes('"n":null'), false);
  assert.equal(ran.count, 0);
  assert.deepEqual(record.error, {
    code: 'invalid-arguments',
    message: 'arguments: schema',
    details: { constraint: 'arguments', field: '$', expected: 'schema' },
  });
});

test('a persistable parse result still succeeds, including nested null, zero and emoji keys', async t => {
  const ran = { count: 0 };
  const { record } = await submitted(t, parsedEcho(() => ({
    nested: { a: [1, null, false] },
    nil: null,
    negZero: -0,
    n: 1.5,
    big: Number.MAX_SAFE_INTEGER,
    '😀': 'ok',
  }), ran));
  assert.equal(ran.count, 1);
  assert.equal(record.status, 'succeeded');
  assert.deepEqual(record.evidence, {
    value: {
      saw: {
        nested: { a: [1, null, false] },
        nil: null,
        negZero: 0,
        n: 1.5,
        big: Number.MAX_SAFE_INTEGER,
        '😀': 'ok',
      },
    },
  });
});

test('an explicit number or integer schema still rejects a non-finite parse result as that field', async t => {
  const numberTool = defineTool({
    name: 'echo',
    description: 'Accept one number.',
    parameters: { type: 'object', properties: { n: { type: 'number' } }, required: ['n'] },
    parse: () => ({ n: Number.NaN }),
    execute: () => ({ ok: true }),
  });
  const numberCall = await submitted(t, numberTool, 'echo', '{"n":1}');
  assert.equal(numberCall.record.status, 'failed');
  assert.equal('evidence' in numberCall.record, false);
  assert.deepEqual(numberCall.record.error, {
    code: 'invalid-arguments',
    message: 'arguments.n: expected number',
    details: { constraint: 'arguments', field: '$.n', expected: 'number' },
  });
  const integerTool = defineTool({
    name: 'echo',
    description: 'Accept one integer.',
    parameters: { type: 'object', properties: { n: { type: 'integer' } }, required: ['n'] },
    parse: () => ({ n: Number.NaN }),
    execute: () => ({ ok: true }),
  });
  const integerCall = await submitted(t, integerTool, 'echo', '{"n":1}');
  assert.equal(integerCall.record.status, 'failed');
  assert.deepEqual(integerCall.record.error, {
    code: 'invalid-arguments',
    message: 'arguments.n: expected integer',
    details: { constraint: 'arguments', field: '$.n', expected: 'integer' },
  });
});

const SCHEMA_ERROR = {
  code: 'invalid-arguments',
  message: 'arguments: schema',
  details: { constraint: 'arguments', field: '$', expected: 'schema' },
};

test('a toJSON result of NaN is not stored as null', async t => {
  const ran = { count: 0 };
  const { record, text } = await submitted(t, parsedEcho(() => ({ toJSON: () => Number.NaN }), ran));
  assert.equal(ran.count, 0);
  assert.equal(record.status, 'failed');
  assert.equal('evidence' in record, false);
  assert.equal(text.includes('"saw":null'), false);
  assert.deepEqual(record.error, SCHEMA_ERROR);
});

test('a toJSON result of a boxed non-finite number is rejected the same way', async t => {
  const ran = { count: 0 };
  const { record, text } = await submitted(t, parsedEcho(() => ({ toJSON: () => ({ n: new Number(Number.NaN) }) }), ran));
  assert.equal(ran.count, 0);
  assert.equal(record.status, 'failed');
  assert.equal('evidence' in record, false);
  assert.equal(text.includes('"n":null'), false);
  assert.deepEqual(record.error, SCHEMA_ERROR);
});

test('a toJSON result of a lone surrogate is rejected the same way', async t => {
  const ran = { count: 0 };
  const { record, text } = await submitted(t, parsedEcho(() => ({ toJSON: () => '\uD800' }), ran));
  assert.equal(ran.count, 0);
  assert.equal(record.status, 'failed');
  assert.equal('evidence' in record, false);
  assert.equal(text.includes('\\uD800'), false);
  assert.deepEqual(record.error, SCHEMA_ERROR);
});

test('prepare materializes a persistable parse result identically to clone', () => {
  let toJsonCalls = 0;
  const samples: { name: string; value: () => unknown }[] = [
    { name: 'nested', value: () => ({ nested: { a: [1, null, false] }, nil: null, negZero: -0, n: 1.5, big: Number.MAX_SAFE_INTEGER, '😀': 'ok' }) },
    { name: 'undefined-deep', value: () => ({ a: 1, b: undefined, c: { d: undefined, e: 2 }, f: [undefined, 1] }) },
    { name: 'sparse', value: () => ({ sparse: [1, , 3] }) },
    { name: 'toJSON-legal', value: () => ({ toJSON: () => { toJsonCalls += 1; return { ok: true, n: 1.5, z: -0, '😀': '😀' }; } }) },
    { name: 'toJSON-boxed', value: () => ({ toJSON: () => ({ n: new Number(1.5), s: new String('😀'), pair: '\uD800\uDC00' }) }) },
    { name: 'toJSON-sparse', value: () => ({ toJSON: () => [1, , 3, undefined] }) },
    { name: 'date', value: () => ({ when: new Date('2020-01-01T00:00:00.000Z') }) },
    { name: 'order', value: () => ({ z: 1, a: { m: 1, b: 2 }, q: [3, 4] }) },
    { name: 'dropped', value: () => ({ a: 1, f() { return 1; }, s: Symbol('x'), b: 2 }) },
    { name: 'boxed-finite', value: () => ({ b: new Boolean(false), n: new Number(-0), s: new String('ok') }) },
  ];
  const compared: string[] = [];
  for (const sample of samples) {
    const value = sample.value();
    const tool = defineTool({
      name: 'echo',
      description: 'Return the prepared arguments.',
      parameters: { type: 'object' },
      parse: () => value,
      execute: () => 1,
    });
    const materialized = prepare(tool, '{}');
    if (sample.name === 'toJSON-legal') assert.equal(toJsonCalls, 1);
    assert.equal(JSON.stringify(materialized), JSON.stringify(clone(sample.value())), sample.name);
    assert.notEqual(materialized, value, sample.name);
    compared.push(sample.name);
  }
  const plain = { nested: { a: 1 } };
  const copy = prepare(defineTool({
    name: 'echo', description: 'Return the prepared arguments.', parameters: { type: 'object' },
    parse: () => plain, execute: () => 1,
  }), '{}') as { nested: { a: number } };
  copy.nested.a = 9;
  assert.equal(plain.nested.a, 1);
  assert.equal(compared.length, samples.length);
});

test('nested non-finite numbers and infinities fail the same way', async t => {
  const nested = await submitted(t, returning({ a: { b: [1, Number.NaN] } }));
  assert.equal(nested.record.status, 'failed');
  assert.deepEqual(nested.record.error, { code: 'invalid-tool-result', message: 'invalid-tool-result' });
  assert.equal(nested.text.includes('[1,null]'), false);
  const infinity = await submitted(t, returning({ hi: Number.POSITIVE_INFINITY, lo: Number.NEGATIVE_INFINITY }));
  assert.equal(infinity.record.status, 'failed');
  assert.equal((infinity.record.error as { code: string }).code, 'invalid-tool-result');
  assert.equal(infinity.text.includes('"hi":null'), false);
  assert.equal(infinity.text.includes('"lo":null'), false);
});

test('a lone surrogate tool result fails as invalid-tool-result and writes no artifact', async t => {
  const small = await submitted(t, returning('\uD800'));
  assert.equal(small.record.status, 'failed');
  assert.equal('evidence' in small.record, false);
  assert.deepEqual(small.record.error, { code: 'invalid-tool-result', message: 'invalid-tool-result' });
  assert.equal(small.text.includes('\\uD800'), false);
  assert.equal(existsSync(small.artifacts), false);
  const boxed = await submitted(t, returning(new String('\uD800')));
  assert.equal(boxed.record.status, 'failed');
  assert.equal('evidence' in boxed.record, false);
  assert.equal((boxed.record.error as { code: string }).code, 'invalid-tool-result');
  assert.equal(existsSync(boxed.artifacts), false);
  const large = await submitted(t, returning({ text: `\uD800${'x'.repeat(9000)}` }));
  assert.equal(large.record.status, 'failed');
  assert.equal('evidence' in large.record, false);
  assert.equal((large.record.error as { code: string }).code, 'invalid-tool-result');
  assert.equal(existsSync(large.artifacts), false);
});

test('a cross-realm boxed non-finite number is invalid-tool-result and is not stored as null', async t => {
  const seen = await submitted(t, returning({ n: vm.runInNewContext('new Number(NaN)') }));
  assert.equal(seen.record.status, 'failed');
  assert.equal('evidence' in seen.record, false);
  assert.deepEqual(seen.record.error, { code: 'invalid-tool-result', message: 'invalid-tool-result' });
  assert.equal(seen.text.includes('"n":null'), false);
  assert.equal(seen.text.includes('NaN'), false);
  assert.equal(existsSync(seen.artifacts), false);
});

test('a cross-realm boxed lone surrogate is invalid-tool-result and is not journaled', async t => {
  const seen = await submitted(t, returning({ s: vm.runInNewContext("new String('\\ud800')") }));
  assert.equal(seen.record.status, 'failed');
  assert.equal('evidence' in seen.record, false);
  assert.deepEqual(seen.record.error, { code: 'invalid-tool-result', message: 'invalid-tool-result' });
  assert.equal(seen.text.includes('\\uD800'), false);
  assert.equal(seen.text.includes('\uD800'), false);
  assert.equal(existsSync(seen.artifacts), false);
});

test('a boxed number behind a prototype get trap is rejected by execute and by parse', async t => {
  const boxed = (): { n: Number } => {
    const n = new Number(1);
    Object.setPrototypeOf(n, new Proxy(Number.prototype, {
      get(target, key, receiver) {
        if (key === Symbol.toPrimitive) return () => Number.NaN;
        return Reflect.get(target, key, receiver);
      },
    }));
    return { n };
  };
  const executed = await submitted(t, returning(boxed()));
  assert.equal(executed.record.status, 'failed');
  assert.equal('evidence' in executed.record, false);
  assert.deepEqual(executed.record.error, { code: 'invalid-tool-result', message: 'invalid-tool-result' });
  assert.equal(executed.text.includes('"n":null'), false);
  const ran = { count: 0 };
  const parsed = await submitted(t, parsedEcho(() => boxed(), ran));
  assert.equal(ran.count, 0);
  assert.equal(parsed.record.status, 'failed');
  assert.equal('evidence' in parsed.record, false);
  assert.equal(parsed.text.includes('"n":null'), false);
  assert.deepEqual(parsed.record.error, SCHEMA_ERROR);
});

test('a boxed string behind a prototype get trap is not journaled', async t => {
  const value = new String('ok');
  Object.setPrototypeOf(value, new Proxy(String.prototype, {
    get(target, key, receiver) {
      if (key === Symbol.toPrimitive) return () => '\uD800';
      return Reflect.get(target, key, receiver);
    },
  }));
  const seen = await submitted(t, returning({ s: value }));
  assert.equal(seen.record.status, 'failed');
  assert.equal('evidence' in seen.record, false);
  assert.deepEqual(seen.record.error, { code: 'invalid-tool-result', message: 'invalid-tool-result' });
  assert.equal(seen.text.includes('\\uD800'), false);
  assert.equal(seen.text.includes('\uD800'), false);
});

test('a boxed number whose Symbol.toPrimitive returns NaN is rejected by execute and by parse', async t => {
  const boxed = (): { n: Number } => {
    const n = new Number(1);
    Object.defineProperty(n, Symbol.toPrimitive, { value: () => Number.NaN });
    return { n };
  };
  const executed = await submitted(t, returning(boxed()));
  assert.equal(executed.record.status, 'failed');
  assert.equal('evidence' in executed.record, false);
  assert.deepEqual(executed.record.error, { code: 'invalid-tool-result', message: 'invalid-tool-result' });
  assert.equal(executed.text.includes('"n":null'), false);
  const ran = { count: 0 };
  const parsed = await submitted(t, parsedEcho(() => boxed(), ran));
  assert.equal(ran.count, 0);
  assert.equal(parsed.record.status, 'failed');
  assert.equal('evidence' in parsed.record, false);
  assert.equal(parsed.text.includes('"n":null'), false);
  assert.deepEqual(parsed.record.error, SCHEMA_ERROR);
});

test('cross-realm finite boxes and ordinary JSON values still succeed', async t => {
  const flag = new Boolean(false);
  flag.toString = () => 'nope';
  const seen = await submitted(t, returning({
    nested: { a: [1, null, false] },
    nil: null,
    no: false,
    n: 1.5,
    negZero: -0,
    big: Number.MAX_SAFE_INTEGER,
    pair: '\uD800\uDC00',
    '😀': 'ok',
    boxed: new Number(1.5),
    boxedText: new String('😀'),
    boxedFlag: flag,
    crossN: vm.runInNewContext('new Number(1.5)'),
    crossS: vm.runInNewContext("new String('ok')"),
    crossB: vm.runInNewContext('new Boolean(true)'),
    when: new Date('2020-01-01T00:00:00.000Z'),
    map: new Map([['a', 1]]),
    set: new Set([1]),
    missing: undefined,
    fn() {},
    sym: Symbol('s'),
  }));
  assert.equal(seen.record.status, 'succeeded');
  assert.deepEqual(seen.record.evidence, {
    value: {
      nested: { a: [1, null, false] },
      nil: null,
      no: false,
      n: 1.5,
      negZero: 0,
      big: Number.MAX_SAFE_INTEGER,
      pair: '\uD800\uDC00',
      '😀': 'ok',
      boxed: 1.5,
      boxedText: '😀',
      boxedFlag: false,
      crossN: 1.5,
      crossS: 'ok',
      crossB: true,
      when: '2020-01-01T00:00:00.000Z',
      map: {},
      set: {},
    },
  });
});

/** One echo whose `toModel` returns a fixed projection. Execute evidence stays legal. */
function projecting(project: () => unknown): ToolDefinition {
  return defineTool({
    name: 'echo',
    description: 'Project one host value.',
    parameters: { type: 'object' },
    execute: () => ({ ok: true }),
    toModel: project as (evidence: { ok: boolean }) => string,
  });
}

/** Submit one projecting tool and return the settled call, turn, journal and receipt. */
async function projected(t: TestContext, project: () => unknown): Promise<{
  outcome: { status: string; code?: string; output?: unknown };
  record: Record<string, unknown>;
  turn: Record<string, unknown>;
  text: string;
  receipt: { role: string; content: string; callRef?: string; isError?: boolean; name?: string } | undefined;
  session: Session;
  dataDir: string;
}> {
  const protocol = new ScriptedProtocol([
    { toolCalls: [call({ id: 'c1', name: 'echo', arguments: '{}' })] },
    { text: 'continued' },
  ]);
  const { dataDir, session } = start(t, protocol, { tools: [projecting(project)] });
  const outcome = await (await session.submit('r1', 'hello')).wait();
  const text = readFileSync(join(dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8');
  const lines = text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  const record = [...latest(lines, 'call:').values()][0];
  assert.ok(record !== undefined);
  const receipt = session.messages().messages.find(item => item.role === 'tool');
  return { outcome, record, turn: turnOf(lines, 'r1'), text, receipt, session, dataDir };
}

test('a lone surrogate from toModel fails the call instead of leaving it running', async t => {
  const seen = await projected(t, () => '\uD800');
  assert.deepEqual(seen.outcome, { status: 'completed', output: 'continued' });
  assert.equal(seen.record.status, 'failed');
  assert.deepEqual(seen.record.evidence, { value: { ok: true } });
  assert.deepEqual(seen.record.error, { code: 'invalid-tool-result', message: 'invalid-tool-result' });
  assert.equal(seen.turn.status, 'completed');
  assert.equal(seen.turn.code, undefined);
  assert.equal(seen.text.includes('\\uD800'), false);
  assert.equal(seen.text.includes('\uD800'), false);
  assert.equal(seen.receipt?.isError, true);
  assert.equal(seen.receipt?.content, 'invalid-tool-result: invalid-tool-result');
  assert.equal(seen.receipt?.callRef, seen.record.callRef);
  assert.equal(seen.receipt?.name, 'echo');
  const assistant = seen.session.messages().messages.find(item => item.toolCalls !== undefined);
  assert.equal(assistant?.toolCalls?.[0].callRef, seen.record.callRef);
  // A surrogate past the model byte bound is still the host text, not something truncation may drop.
  const tail = await projected(t, () => `${'x'.repeat(9000)}\uD800`);
  assert.equal(tail.record.status, 'failed');
  assert.deepEqual(tail.record.error, { code: 'invalid-tool-result', message: 'invalid-tool-result' });
  assert.equal(tail.turn.status, 'completed');
  assert.equal(tail.text.includes('\\uD800'), false);
  assert.equal(tail.text.includes('\uD800'), false);
});

test('a boxed surrogate and a toJSON surrogate from toModel still close as projection failures', async t => {
  for (const project of [() => new String('\uD800'), () => ({ toJSON: () => '\uDC00' })]) {
    const seen = await projected(t, project);
    assert.deepEqual(seen.outcome, { status: 'completed', output: 'continued' });
    assert.equal(seen.record.status, 'failed');
    assert.deepEqual(seen.record.error, { code: 'invalid-projection', message: 'toModel must return text' });
    assert.equal(seen.turn.status, 'completed');
    assert.equal(seen.receipt?.callRef, seen.record.callRef);
    assert.equal(seen.text.includes('\\uD800'), false);
    assert.equal(seen.text.includes('\\uDC00'), false);
    assert.equal(seen.text.includes('\uD800'), false);
    assert.equal(seen.text.includes('\uDC00'), false);
  }
});

test('NaN and a boxed NaN from toModel stay invalid projections', async t => {
  for (const project of [() => Number.NaN, () => new Number(Number.NaN)]) {
    const seen = await projected(t, project);
    assert.equal(seen.record.status, 'failed');
    assert.deepEqual(seen.record.error, { code: 'invalid-projection', message: 'toModel must return text' });
    assert.deepEqual(seen.record.evidence, { value: { ok: true } });
    assert.equal(seen.turn.status, 'completed');
    assert.equal(seen.text.includes('NaN'), false);
  }
});

/** A failed call must not stay `running` under an already failed turn. */
function assertSettledCall(seen: { record: Record<string, unknown>; turn: Record<string, unknown> }): void {
  assert.equal(seen.record.status === 'running' && seen.turn.status === 'failed', false);
  assert.notEqual(seen.record.status, 'running');
  assert.notEqual(seen.turn.code, 'invalid-json');
}

test('a thrown lone surrogate from toModel closes the call instead of invalid-json', async t => {
  const seen = await projected(t, () => { throw new Error('\uD800'); });
  assert.deepEqual(seen.outcome, { status: 'completed', output: 'continued' });
  assertSettledCall(seen);
  assert.equal(seen.record.status, 'failed');
  assert.deepEqual(seen.record.evidence, { value: { ok: true } });
  assert.deepEqual(seen.record.error, { code: 'invalid-projection' });
  assert.equal(seen.turn.status, 'completed');
  assert.equal(seen.turn.code, undefined);
  assert.equal(seen.text.includes('\\uD800'), false);
  assert.equal(seen.text.includes('\uD800'), false);
  assert.equal(seen.receipt?.isError, true);
  assert.equal(seen.receipt?.content, 'invalid-projection: invalid-projection');
  assert.equal(seen.receipt?.callRef, seen.record.callRef);
});

test('a ServiceError whose details hold a lone surrogate keeps the code and drops the details', async t => {
  const seen = await projected(t, () => { throw new ServiceError('upstream-invalid', 400, { text: '\uD800' }); });
  assert.deepEqual(seen.outcome, { status: 'completed', output: 'continued' });
  assertSettledCall(seen);
  assert.equal(seen.record.status, 'failed');
  assert.deepEqual(seen.record.error, { code: 'upstream-invalid', message: 'upstream-invalid' });
  assert.equal(seen.turn.status, 'completed');
  assert.equal(seen.turn.code, undefined);
  assert.equal(seen.text.includes('\\uD800'), false);
  assert.equal(seen.text.includes('\uD800'), false);
  assert.equal(seen.receipt?.content, 'upstream-invalid: upstream-invalid');
});

test('non-finite and bigint failure details close the call without a null stand-in', async t => {
  const details = [
    { n: Number.NaN },
    { n: new Number(Number.NaN) },
    { n: 1n },
  ];
  for (const body of details) {
    const seen = await projected(t, () => { throw new ServiceError('upstream-invalid', 400, body as Record<string, unknown>); });
    assert.deepEqual(seen.outcome, { status: 'completed', output: 'continued' });
    assertSettledCall(seen);
    assert.equal(seen.record.status, 'failed');
    assert.deepEqual(seen.record.error, { code: 'upstream-invalid', message: 'upstream-invalid' });
    assert.equal(seen.text.includes('"n":null'), false);
    assert.equal(seen.text.includes('NaN'), false);
    assert.equal(seen.turn.status, 'completed');
    assert.equal(seen.turn.code, undefined);
  }
});

test('a thrown ServiceError with persistable diagnostics keeps the receipt bytes', async t => {
  const seen = await projected(t, () => { throw new ServiceError('upstream-invalid', 400, { constraint: 'projection', note: 'kept' }); });
  const error = { code: 'upstream-invalid', message: 'upstream-invalid', details: { constraint: 'projection', note: 'kept' } };
  assert.deepEqual(seen.outcome, { status: 'completed', output: 'continued' });
  assert.equal(seen.record.status, 'failed');
  assert.deepEqual(seen.record.error, error);
  assert.equal(seen.receipt?.content, JSON.stringify({ error }));
  assert.equal(seen.turn.status, 'completed');
  const plain = await projected(t, () => { throw new Error('projection failed'); });
  assert.deepEqual(plain.record.error, { code: 'invalid-projection', message: 'projection failed' });
  assert.equal(plain.receipt?.content, 'invalid-projection: projection failed');
  assert.equal(plain.turn.status, 'completed');
});

/** One serial echo batch. The first dispatch throws; a second call, when asked, succeeds. */
async function runClosing(t: TestContext, execute: () => unknown, options: { replay?: 'safe'; sibling?: boolean } = {}): Promise<{
  outcome: { status: string; code?: string; output?: unknown };
  lines: JournalLine[];
  calls: Record<string, unknown>[];
  turn: Record<string, unknown>;
  text: string;
  session: Session;
  dataDir: string;
}> {
  let dispatched = 0;
  const tool = defineTool({
    name: 'echo',
    description: 'Echo the query back.',
    parameters: ECHO_SCHEMA,
    ...(options.replay === undefined ? {} : { replay: options.replay }),
    execute: () => {
      dispatched += 1;
      if (dispatched === 1) return execute();
      return { echoed: 'b' };
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [
      call({ id: 'c1', name: 'echo', arguments: '{"query":"a"}' }),
      ...(options.sibling === true ? [call({ id: 'c2', name: 'echo', arguments: '{"query":"b"}' })] : []),
    ] },
    { text: 'continued' },
  ]);
  const { dataDir, session } = start(t, protocol, { tools: [tool] });
  const outcome = await (await session.submit('r1', 'hello')).wait();
  const text = readFileSync(join(dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8');
  const lines = text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  return { outcome, lines, calls: [...latest(lines, 'call:').values()], turn: turnOf(lines, 'r1'), text, session, dataDir };
}

/** Every latest call is terminal and paired with exactly one receipt. */
function assertPaired(session: Session, calls: readonly Record<string, unknown>[]): void {
  for (const record of calls) {
    assert.notEqual(record.status, 'running');
    const callRef = record.callRef;
    assert.equal(typeof callRef, 'string');
    const receipts = session.messages().messages.filter(message => message.role === 'tool' && message.callRef === callRef);
    assert.equal(receipts.length, 1);
    assert.equal(receipts[0]?.isError, record.status !== 'succeeded');
  }
}

function assertClosedHistory(seen: { lines: JournalLine[]; calls: Record<string, unknown>[]; turn: Record<string, unknown>; session: Session; dataDir: string }): void {
  assert.equal(seen.turn.status, 'completed');
  assert.equal(seen.turn.code, undefined);
  assert.equal(seen.calls.some(record => record.status === 'running'), false);
  assertPaired(seen.session, seen.calls);
  // The history is already paired, so recover has nothing to close.
  assert.equal(seen.session.recover(), false);
  const after = [...latest(journalLines(seen.dataDir, seen.session), 'call:').values()];
  assert.equal(after.some(record => record.status === 'running'), false);
  assert.equal(after.some(record => record.status === 'running' && seen.turn.status !== 'running'), false);
}

test('a serial ServiceError whose code is a lone surrogate closes the call instead of invalid-json', async t => {
  for (const details of [undefined, { note: 'kept' }] as const) {
    for (const replay of [undefined, 'safe'] as const) {
      const seen = await runClosing(t, () => { throw new ServiceError('\uD800', 400, details); }, { replay });
      assert.deepEqual(seen.outcome, { status: 'completed', output: 'continued' });
      assert.equal(seen.calls.length, 1);
      assert.equal(seen.calls[0]?.status, 'failed');
      assert.deepEqual(seen.calls[0]?.error, { code: 'internal-error' });
      assert.equal(seen.text.includes('\\uD800'), false);
      assert.equal(seen.text.includes('\uD800'), false);
      assertClosedHistory(seen);
    }
  }
});

test('an oversized failure message or details closes the serial call instead of record-too-large', async t => {
  const huge = 'x'.repeat(1_200_000);
  const message = await runClosing(t, () => { throw new Error(huge); });
  assert.deepEqual(message.outcome, { status: 'completed', output: 'continued' });
  assert.equal(message.calls.length, 1);
  assert.equal(message.calls[0]?.status, 'failed');
  assert.deepEqual(message.calls[0]?.error, { code: 'tool-error' });
  assert.equal(message.text.includes(huge), false);
  assert.equal(message.turn.code, undefined);
  assertClosedHistory(message);
  const details = await runClosing(t, () => { throw new ServiceError('upstream-invalid', 400, { blob: huge }); });
  assert.deepEqual(details.outcome, { status: 'completed', output: 'continued' });
  assert.equal(details.calls[0]?.status, 'failed');
  assert.deepEqual(details.calls[0]?.error, { code: 'upstream-invalid' });
  assert.equal(details.text.includes(huge), false);
  assert.equal(details.text.includes('record-too-large'), false);
  assertClosedHistory(details);
});

test('a thrown value whose toString throws, or whose message is not JSON, still closes the serial call', async t => {
  const unreadable = await runClosing(t, () => {
    throw { toString() { throw new Error('nope'); } };
  });
  assert.deepEqual(unreadable.outcome, { status: 'completed', output: 'continued' });
  assert.equal(unreadable.calls[0]?.status, 'failed');
  assert.deepEqual(unreadable.calls[0]?.error, { code: 'tool-error', message: 'unreadable error' });
  assert.notEqual(unreadable.turn.code, 'internal-error');
  assertClosedHistory(unreadable);
  const poisoned = await runClosing(t, () => {
    const error = new Error('plain');
    Object.defineProperty(error, 'message', { configurable: true, value: { toJSON() { return Number.NaN; } } });
    throw error;
  });
  assert.deepEqual(poisoned.outcome, { status: 'completed', output: 'continued' });
  assert.equal(poisoned.calls[0]?.status, 'failed');
  assert.deepEqual(poisoned.calls[0]?.error, { code: 'tool-error', message: '[object Object]' });
  assert.equal(poisoned.text.includes('NaN'), false);
  assert.notEqual(poisoned.turn.code, 'invalid-json');
  assertClosedHistory(poisoned);
});

/** Call-bearing journal lines, in commit order, with the physical line size. */
function callBatches(text: string): { bytes: number; calls: { ref: string; status: unknown; error: unknown }[] }[] {
  return text.trimEnd().split('\n').flatMap(line => {
    const parsed = JSON.parse(line) as JournalLine;
    const calls = parsed.changes.filter(change => change.id.startsWith('call:')).map(change => ({
      ref: change.id,
      status: change.value.status,
      error: change.value.error ?? null,
    }));
    return calls.length === 0 ? [] : [{ bytes: Buffer.byteLength(`${line}\n`, 'utf8'), calls }];
  });
}

/** Two serial calls whose terminals share the draft until the next commit. */
async function runPair(t: TestContext, first: () => unknown, sibling: string, sources?: readonly string[]): Promise<{
  calls: Record<string, unknown>[];
  batches: { bytes: number; calls: { ref: string; status: unknown; error: unknown }[] }[];
  text: string;
  session: Session;
  lines: JournalLine[];
  turn: Record<string, unknown>;
  dataDir: string;
}> {
  let dispatched = 0;
  const tool = defineTool({
    name: 'echo',
    description: 'Echo the query back.',
    parameters: ECHO_SCHEMA,
    ...(sources === undefined ? {} : { sources }),
    execute: () => {
      dispatched += 1;
      if (dispatched === 1) return first();
      return { echoed: 'b' };
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [
      call({ id: 'c1', name: 'echo', arguments: '{"query":"a"}' }),
      call({ id: 'c2', name: 'echo', arguments: sibling }),
    ] },
    { text: 'continued' },
  ]);
  const { dataDir, session } = start(t, protocol, { tools: [tool] });
  const outcome = await (await session.submit('r1', 'hello')).wait();
  assert.deepEqual(outcome, { status: 'completed', output: 'continued' });
  const text = readFileSync(join(dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8');
  const lines = text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  const calls = [...latest(lines, 'call:').values()];
  return { calls, batches: callBatches(text), text, session, lines, turn: turnOf(lines, 'r1'), dataDir };
}

test('serial closing ladder: a combined line that still fits keeps the original failure', async t => {
  const seen = await runPair(t, () => { throw new Error('first-failed'); }, '{"query":"b"}', ['s'.repeat(522_000)]);
  assert.deepEqual(seen.calls.map(record => record.status), ['failed', 'succeeded']);
  assert.deepEqual(seen.calls[0]?.error, { code: 'tool-error', message: 'first-failed' });
  assert.deepEqual(seen.calls[1]?.evidence, { value: { echoed: 'b' } });
  const first = `call:${seen.calls[0]?.callRef as string}`;
  const second = `call:${seen.calls[1]?.callRef as string}`;
  const shared = seen.batches.find(batch => batch.calls.some(call => call.ref === first && call.status === 'failed'));
  assert.ok(shared !== undefined);
  assert.ok(shared.calls.some(call => call.ref === second && call.status === 'running'));
  assert.ok(shared.bytes <= 1024 * 1024, `shared line ${shared.bytes}`);
  assert.equal(seen.session.messages().messages.find(message => message.callRef === seen.calls[0]?.callRef)?.content, 'tool-error: first-failed');
  assertClosedHistory(seen);
});

test('serial closing ladder: a combined line that does not fit is split before the code is rewritten', async t => {
  const seen = await runPair(t, () => { throw new Error('first-failed'); }, '{"query":"b"}', ['s'.repeat(524_000)]);
  assert.deepEqual(seen.calls.map(record => record.status), ['failed', 'succeeded']);
  assert.deepEqual(seen.calls[0]?.error, { code: 'tool-error', message: 'first-failed' });
  assert.deepEqual(seen.calls[1]?.evidence, { value: { echoed: 'b' } });
  const first = `call:${seen.calls[0]?.callRef as string}`;
  const second = `call:${seen.calls[1]?.callRef as string}`;
  const failed = seen.batches.find(batch => batch.calls.some(call => call.ref === first && call.status === 'failed'));
  assert.ok(failed !== undefined);
  assert.deepEqual(failed.calls.map(call => call.ref), [first]);
  assert.deepEqual(failed.calls[0]?.error, { code: 'tool-error', message: 'first-failed' });
  assert.ok(failed.bytes <= 1024 * 1024, `split line ${failed.bytes}`);
  assert.equal(seen.batches.some(batch => batch.calls.some(call => call.ref === first && call.status === 'failed') && batch.calls.some(call => call.ref === second)), false);
  const marked = seen.batches.find(batch => batch.calls.length === 1 && batch.calls[0]?.ref === second && batch.calls[0]?.status === 'running');
  assert.ok(marked !== undefined && seen.batches.indexOf(failed) < seen.batches.indexOf(marked));
  assert.equal(seen.session.messages().messages.find(message => message.callRef === seen.calls[0]?.callRef)?.content, 'tool-error: first-failed');
  assert.equal(seen.session.messages().messages.filter(message => message.role === 'tool').length, 2);
  assertClosedHistory(seen);
});

test('serial closing ladder: only the call whose own message does not fit drops that diagnostic', async t => {
  const huge = 'x'.repeat(1_200_000);
  const seen = await runPair(t, () => { throw new Error(huge); }, '{}');
  assert.deepEqual(seen.calls.map(record => record.status), ['failed', 'failed']);
  assert.deepEqual(seen.calls[0]?.error, { code: 'tool-error' });
  assert.deepEqual(seen.calls[1]?.error, {
    code: 'invalid-arguments',
    message: 'arguments.query: required',
    details: { constraint: 'arguments', field: '$.query', expected: 'string' },
  });
  assert.equal(seen.text.includes(huge), false);
  const first = `call:${seen.calls[0]?.callRef as string}`;
  const second = `call:${seen.calls[1]?.callRef as string}`;
  const degraded = seen.batches.find(batch => batch.calls.some(call => call.ref === first && call.status === 'failed'));
  const kept = seen.batches.find(batch => batch.calls.some(call => call.ref === second && call.status === 'failed'));
  assert.ok(degraded !== undefined && kept !== undefined);
  assert.notEqual(degraded, kept);
  assert.deepEqual(degraded.calls.map(call => call.ref), [first]);
  assert.deepEqual(kept.calls.map(call => ({ ref: call.ref, error: call.error })), [{
    ref: second,
    error: seen.calls[1]?.error,
  }]);
  assert.equal(seen.session.messages().messages.find(message => message.callRef === seen.calls[1]?.callRef)?.content,
    JSON.stringify({ error: seen.calls[1]?.error }));
  assertClosedHistory(seen);
});

test('a sibling that has not been dispatched is not left running when the first close is hostile', async t => {
  const seen = await runClosing(t, () => { throw new ServiceError('\uD800'); }, { sibling: true });
  assert.deepEqual(seen.outcome, { status: 'completed', output: 'continued' });
  assert.deepEqual(seen.calls.map(record => record.status), ['failed', 'succeeded']);
  assert.deepEqual(seen.calls[0]?.error, { code: 'internal-error' });
  assert.deepEqual(seen.calls[1]?.evidence, { value: { echoed: 'b' } });
  assert.equal(seen.turn.status, 'completed');
  assert.equal(seen.text.includes('\\uD800'), false);
  assertClosedHistory(seen);
  const huge = 'y'.repeat(1_200_000);
  const sized = await runClosing(t, () => { throw new Error(huge); }, { sibling: true });
  assert.deepEqual(sized.calls.map(record => record.status), ['failed', 'succeeded']);
  assert.deepEqual(sized.calls[0]?.error, { code: 'tool-error' });
  assert.equal(sized.text.includes(huge), false);
  assert.equal(sized.turn.code, undefined);
  assertClosedHistory(sized);
});

test('a thrown lone surrogate from execute closes the call the same way', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [call({ id: 'c1', name: 'echo', arguments: '{"query":"a"}' })] },
    { text: 'continued' },
  ]);
  const tool = defineTool({
    name: 'echo',
    description: 'Echo the query back.',
    parameters: ECHO_SCHEMA,
    execute: () => { throw new Error('\uD800'); },
  });
  const { dataDir, session } = start(t, protocol, { tools: [tool] });
  const outcome = await (await session.submit('r1', 'hello')).wait();
  const text = readFileSync(join(dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8');
  const lines = text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  const record = [...latest(lines, 'call:').values()][0];
  assert.ok(record !== undefined);
  const turn = turnOf(lines, 'r1');
  assert.deepEqual(outcome, { status: 'completed', output: 'continued' });
  assertSettledCall({ record, turn });
  assert.equal(record.status, 'failed');
  assert.deepEqual(record.error, { code: 'tool-error' });
  assert.equal(turn.status, 'completed');
  assert.equal(turn.code, undefined);
  assert.equal(text.includes('\\uD800'), false);
  assert.equal(text.includes('\uD800'), false);
});

test('emoji, a surrogate pair and BMP extremes from toModel still succeed', async t => {
  const text = '😀\uD800\uDC00\u0000\uFFFF';
  const seen = await projected(t, () => text);
  assert.deepEqual(seen.outcome, { status: 'completed', output: 'continued' });
  assert.equal(seen.record.status, 'succeeded');
  assert.deepEqual(seen.record.evidence, { value: { ok: true } });
  assert.equal(seen.receipt?.isError, false);
  assert.equal(seen.receipt?.content, text);
  assert.equal(seen.receipt?.callRef, seen.record.callRef);
  assert.equal(seen.turn.status, 'completed');
});

test('finite numbers, null, negative zero and large integers still persist', async t => {
  const returned = {
    n: 1.5,
    nil: null,
    negZero: -0,
    big: Number.MAX_SAFE_INTEGER,
    deep: { a: { b: [1, null, false, 'ok'] } },
  };
  const { record } = await submitted(t, returning(returned));
  assert.equal(record.status, 'succeeded');
  assert.deepEqual(record.evidence, {
    value: { n: 1.5, nil: null, negZero: 0, big: Number.MAX_SAFE_INTEGER, deep: { a: { b: [1, null, false, 'ok'] } } },
  });
});

test('serialize and toModel reject non-finite numbers before they become null', () => {
  assert.throws(() => serialize({ n: Number.NaN }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool-result');
    assert.equal(error.status, 400);
    return true;
  });
  assert.throws(() => serialize({ a: { b: [1, Number.POSITIVE_INFINITY] } }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool-result');
    return true;
  });
  assert.throws(() => serialize({ n: new Number(Number.NaN) }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool-result');
    return true;
  });
  assert.equal(serialize(new Number(1)), JSON.stringify(new Number(1)));
  assert.throws(() => serialize('\uD800'), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool-result');
    assert.equal(error.status, 400);
    return true;
  });
  assert.throws(() => serialize(new String('\uD800')), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool-result');
    return true;
  });
  assert.throws(() => serialize({ level: [{ inner: new String('no\uDC00') }], '\uD800': 'key' }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool-result');
    return true;
  });
  assert.equal(serialize('😀'), JSON.stringify('😀'));
  assert.equal(serialize(new String('😀')), JSON.stringify(new String('😀')));
  assert.equal(serialize({ emojiKey: { '😀': '\uD800\uDC00' }, bmp: '\u0000\uFFFF', n: 1.5, negZero: -0, big: Number.MAX_SAFE_INTEGER, nil: null, no: false }),
    JSON.stringify({ emojiKey: { '😀': '\uD800\uDC00' }, bmp: '\u0000\uFFFF', n: 1.5, negZero: -0, big: Number.MAX_SAFE_INTEGER, nil: null, no: false }));
  const finite = { n: 1.5, nil: null, negZero: -0, big: Number.MAX_SAFE_INTEGER, deep: { a: { b: [1, null, false, 'ok'] } } };
  assert.equal(serialize(finite), JSON.stringify(finite));
  const seen: unknown[] = [];
  const tool = defineTool({
    name: 'echo',
    description: 'Project one value.',
    parameters: { type: 'object' },
    execute: () => 1,
    toModel: value => {
      seen.push(value);
      return 'projected';
    },
  });
  assert.throws(() => projectedContent(tool, { value: { n: Number.NaN } }, { n: Number.NaN }, '/tmp/unused'), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool-projection');
    assert.equal(error.status, 400);
    return true;
  });
  assert.throws(() => projectedContent(tool, { value: { a: { b: [1, Number.NaN] } } }, { a: { b: [1, Number.NaN] } }, '/tmp/unused'), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool-projection');
    return true;
  });
  const plain = defineTool({ name: 'echo', description: 'Project JSON.', parameters: { type: 'object' }, execute: () => 1 });
  assert.throws(() => projectedContent(plain, { value: { n: Number.NEGATIVE_INFINITY } }, { n: Number.NEGATIVE_INFINITY }, '/tmp/unused'), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool-projection');
    return true;
  });
  assert.deepEqual(seen, []);
  assert.equal(projectedContent(tool, { value: finite }, finite, '/tmp/unused'), 'projected');
  assert.deepEqual(seen, [JSON.parse(JSON.stringify(finite))]);
  const surrogate = defineTool({
    name: 'echo',
    description: 'Project one value.',
    parameters: { type: 'object' },
    execute: () => 1,
    toModel: () => '\uD800',
  });
  let qualified = false;
  assert.throws(() => projectedContent(surrogate, { value: { ok: true } }, { ok: true }, '/tmp/unused', () => { qualified = true; }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-tool-result');
    assert.equal(error.status, 400);
    return true;
  });
  assert.equal(qualified, false);
  assert.equal(projectedContent(tool, { value: { ok: true } }, { ok: true }, '/tmp/unused', () => { qualified = true; return undefined; }), 'projected');
  assert.equal(qualified, true);
});
