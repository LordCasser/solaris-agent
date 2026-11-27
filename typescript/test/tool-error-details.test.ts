/** Tool-call error details stay on the original call, receipt, and facts.

    Baseline: python/tests/test_tool_error_details.py. TypeScript keeps its
    existing codes and no-detail receipt (`code: message`); a call that has
    details uses `{error:{code,message,details}}` and the same object on the
    public fact. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { sourceMessages } from '../src/core/context/compaction.js';
import { withoutToolReceiptError } from '../src/core/context/messages.js';
import { providerRequest, type FrozenRequest } from '../src/core/model/request.js';
import { requireMaterialRead } from '../src/core/conversation/delegation/message.js';
import type { DelegationState } from '../src/core/conversation/delegation/state.js';
import { refFor } from '../src/core/tool/evidence.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { captureHistory, checkedMessages } from '../src/session/history.js';
import type { Authorize, Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol, makeToolsServer } from './fakes.js';

const SECRET = 'sekret-value';
const MATERIAL = 'private-material-body';
const ECHO = { type: 'object', properties: { word: { type: 'string' } }, required: ['word'] };
const SCOPE = { requestId: 'r1', conversationId: 'main' };
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const DELEGATION: DelegationInput = {
  maxGeneration: 2,
  maxChildren: 4,
  targets: { probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END_SCHEMA } },
};

type Recorded = Record<string, unknown>;

function isRecord(value: unknown): value is Recorded {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function echoTool(execute?: ToolDefinition['execute']): ToolDefinition {
  return defineTool({
    name: 'echo',
    description: 'Echo one word.',
    parameters: ECHO,
    sources: ['notes'],
    execute: execute ?? (args => ({ echo: (args as { word: string }).word })),
  });
}

function calls(session: Session, name?: string): Recorded[] {
  const found: Recorded[] = [];
  for (const [id, value] of session.journal.records) {
    if (id.startsWith('call:') && isRecord(value) && (name === undefined || value.name === name)) found.push(value);
  }
  return found;
}

function receipt(session: Session, call: Recorded): Recorded {
  for (const value of session.journal.records.values()) {
    if (isRecord(value) && value.role === 'tool' && value.callRef === call.callRef) return value;
  }
  throw new Error(`missing receipt for ${String(call.callRef)}`);
}

function facts(session: Session, conversationId = 'main'): Recorded[] {
  return session.toolFacts({ requestId: 'r1', conversationId }).items as unknown as Recorded[];
}

function errorOf(call: Recorded): Recorded {
  assert.ok(isRecord(call.error));
  return call.error;
}

function textResult(text: string): ModelEvent {
  return { type: 'result', text, stop: 'stop' };
}

function toolResult(...pairs: [string, string][]): ModelEvent {
  return {
    type: 'result', text: '', stop: 'tools',
    toolCalls: pairs.map(([name, args], index) => ({ id: `call_${index}`, name, arguments: args })),
  };
}

function createCall(key: string, target = 'probe', material = MATERIAL): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target, material })]);
}

class Lane implements ProviderProtocol {
  private readonly steps: (() => ModelEvent | Promise<ModelEvent>)[];

  constructor(steps: readonly (ModelEvent | (() => ModelEvent) | { gate: Promise<void>; result: ModelEvent })[]) {
    this.steps = steps.map(step => {
      if (typeof step === 'function') return step;
      if ('gate' in step) return async () => { await step.gate; return step.result; };
      return () => step;
    });
  }

  async *stream(): AsyncGenerator<ModelEvent> {
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected model request');
    yield await step();
  }
}

class Router implements ProviderProtocol {
  constructor(private readonly lanes: ReadonlyMap<string, ProviderProtocol>) {}

  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
    const marker = request.payload.messages[0]?.content ?? '';
    for (const [key, lane] of this.lanes) {
      if (marker.includes(key)) return lane.stream(request, signal);
    }
    throw new Error(`unknown conversation lane: ${marker.slice(0, 40)}`);
  }
}

function openDelegation(t: TestContext, protocol: ProviderProtocol, delegation: DelegationInput, authorize: Authorize = () => true): { server: AgentServer; session: Session } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-details-'));
  const servers: AgentServer[] = [];
  const server = createAgentServer({
    dataDir,
    channels: [defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: PARENT_MARKER, delegation,
    })],
    providers: [PROVIDER],
    authorize,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  servers.push(server);
  t.after(async () => {
    for (const item of servers) await item.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { server, session: server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL }) };
}

function failed(session: Session, code: string): Recorded {
  const call = calls(session).find(item => isRecord(item.error) && item.error.code === code);
  assert.ok(call !== undefined, code);
  return call;
}

test('argument failures name the field and use a json receipt', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-details-'));
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'echo', arguments: JSON.stringify({ word: 1, token: SECRET }) }] },
    { toolCalls: [{ id: 'c2', name: 'echo', arguments: '{}' }] },
    { text: 'done' },
  ]);
  const server = makeToolsServer(dataDir, protocol, { tools: [echoTool()] });
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'q')).wait(), { status: 'completed', output: 'done' });
  const [typed, missing] = calls(session, 'echo');
  assert.ok(typed !== undefined && missing !== undefined);
  assert.deepEqual([typed.status, missing.status], ['failed', 'failed']);
  assert.deepEqual(errorOf(typed).details, { constraint: 'arguments', field: '$.word', expected: 'string' });
  assert.deepEqual(errorOf(missing).details, { constraint: 'arguments', field: '$.word', expected: 'string' });
  assert.equal(errorOf(typed).message, 'arguments.word: expected string');
  for (const call of [typed, missing]) {
    const body = JSON.parse(String(receipt(session, call).content)) as Recorded;
    assert.deepEqual(body.error, call.error);
    assert.equal(String(receipt(session, call).content).includes(SECRET), false);
  }
  const echoed = protocol.requests[1]?.payload.messages.at(-1);
  assert.equal(echoed?.content, receipt(session, typed).content);
  assert.equal(protocol.requests[1]?.payload.messages[0].content, protocol.requests[0]?.payload.messages[0].content);
  assert.deepEqual(facts(session).map(item => item.details), [errorOf(typed).details, errorOf(missing).details]);
});

test('json and enum failures stop at the first field and omit the value', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-details-'));
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'echo', arguments: `{"word":"${SECRET}"` }] },
    { toolCalls: [{ id: 'c2', name: 'pick', arguments: JSON.stringify({ mode: SECRET }) }] },
    { text: 'done' },
  ]);
  const pick = defineTool({
    name: 'pick', description: 'Pick.', parameters: {
      type: 'object', properties: { mode: { type: 'string', enum: ['a', 'b'] } }, required: ['mode'],
    }, execute: () => ({ ok: true }),
  });
  const server = makeToolsServer(dataDir, protocol, { tools: [echoTool(), pick], channelTools: ['echo', 'pick'] });
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('r1', 'q')).wait()).status, 'completed');
  const parsed = calls(session, 'echo')[0];
  const enumerated = calls(session, 'pick')[0];
  assert.ok(parsed !== undefined && enumerated !== undefined);
  assert.deepEqual(errorOf(parsed).details, { constraint: 'arguments', field: '$', expected: 'json' });
  assert.equal(errorOf(parsed).message, 'arguments: expected json');
  assert.deepEqual(errorOf(enumerated).details, { constraint: 'arguments', field: '$.mode', expected: 'enum' });
  assert.equal(JSON.stringify(parsed.error).includes(SECRET), false);
  assert.equal(JSON.stringify(enumerated.error).includes(SECRET), false);
});

test('source read denial records material-read without the body', async t => {
  const evidence = { echo: SECRET };
  const reference = refFor(evidence);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-details-'));
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'echo', arguments: JSON.stringify({ word: SECRET }) }] },
    { toolCalls: [{ id: 'c2', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: reference, offset: 0, limit: 8 }) }] },
    { text: 'done' },
  ]);
  let previous = '';
  let resourceDenied = false;
  const server = makeToolsServer(dataDir, protocol, {
    tools: [echoTool()],
    authorize: access => {
      const key = `${access.action}:${access.tool?.name ?? ''}`;
      // History and fact reads recheck the producer on their own. The resource
      // question is the first echo read asked immediately after this call's
      // read_artifact operation; later reads stay allowed.
      const deny = !resourceDenied && previous === 'read:read_artifact' && key === 'read:echo';
      if (deny) resourceDenied = true;
      previous = key;
      return !deny;
    },
  });
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'q')).wait(), { status: 'completed', output: 'done' });
  const producer = calls(session, 'echo').at(-1);
  const denied = calls(session, 'read_artifact').at(-1);
  assert.ok(producer !== undefined && denied !== undefined);
  assert.equal(denied.status, 'not-executed');
  assert.equal(errorOf(denied).code, 'forbidden');
  assert.deepEqual(errorOf(denied).details, {
    constraint: 'material-read', sourceTool: 'echo', sourceCallRef: producer.callRef, conversationId: 'main',
  });
  const rendered = JSON.stringify(errorOf(denied).details);
  assert.equal(rendered.includes(SECRET), false);
  assert.equal(rendered.includes(reference), false);
  const body = JSON.parse(String(receipt(session, denied).content)) as Recorded;
  assert.deepEqual((body.error as Recorded).details, errorOf(denied).details);
  const fact = facts(session).find(item => item.callRef === denied.callRef);
  assert.deepEqual(fact?.details, errorOf(denied).details);
});

test('a failure without details keeps the legacy receipt', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-details-'));
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'echo', arguments: JSON.stringify({ word: 'hi' }) }] },
    { text: 'done' },
  ]);
  const server = makeToolsServer(dataDir, protocol, {
    tools: [echoTool(() => { throw new Error(`credential=${SECRET}`); })],
  });
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'q')).wait(), { status: 'completed', output: 'done' });
  const call = calls(session, 'echo').at(-1);
  assert.ok(call !== undefined);
  assert.deepEqual(call.error, { code: 'tool-error', message: `credential=${SECRET}` });
  assert.equal('details' in errorOf(call), false);
  assert.equal(receipt(session, call).content, `tool-error: credential=${SECRET}`);
  const fact = facts(session)[0];
  assert.equal(fact?.code, 'tool-error');
  assert.equal(fact !== undefined && 'details' in fact, false);
  assert.equal(JSON.stringify(fact).includes(SECRET), false);
});

test('model receipt errors distinguish identical bytes within each original batch', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-receipt-errors-'));
  const code = 'report-unavailable';
  const body = `${code}: ${code}`;
  const step = (words: readonly string[]) => ({ toolCalls: words.map((word, index) => ({
    id: `call_${index}`, name: 'echo', arguments: JSON.stringify({ word }),
  })) });
  const tool = defineTool({
    ...echoTool(args => {
      if ((args as { word: string }).word === 'throw') throw new ServiceError(code);
      return body;
    }),
    toModel: () => body,
  });
  const protocol = new ScriptedProtocol([step(['return', 'throw']), step(['throw', 'return']), { text: 'done' }]);
  const server = makeToolsServer(dataDir, protocol, { tools: [tool] });
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'q')).wait(), { status: 'completed', output: 'done' });

  const stored = calls(session, 'echo');
  assert.deepEqual(stored.map(call => call.status), ['succeeded', 'failed', 'failed', 'succeeded']);
  assert.deepEqual(stored.map(call => call.error), [undefined, { code, message: code }, { code, message: code }, undefined]);
  assert.deepEqual(stored.map(call => [receipt(session, call).content, receipt(session, call).isError]),
    [[body, false], [body, true], [body, true], [body, false]]);
  const sent = protocol.requests[2].payload;
  const firstBatch = sent.messages.findIndex(message => message.role === 'assistant');
  const expectedReceipts = [0, 1].map(index => ({ role: 'tool', callId: `call_${index}`, content: body }));
  assert.deepEqual(sent.messages.map(message => message.role), ['system', 'user', 'assistant', 'tool', 'tool', 'assistant', 'tool', 'tool']);
  assert.deepEqual(sent.messages.slice(firstBatch + 1, firstBatch + 3), expectedReceipts);
  assert.deepEqual(sent.messages.slice(firstBatch + 4), expectedReceipts);
  assert.match(sent.messages[0].content, /SDK tool receipt errors \(one-based \[batch, receipt\] pairs\) \[\[1,2\],\[2,1\]\]\./);

  const frozen = [...session.journal.records].filter(([id]) => id.startsWith('request:')).at(-1)?.[1] as FrozenRequest;
  assert.ok(frozen.historySource);
  assert.equal(frozen.contextBudget?.estimatedInputTokens, estimateInputTokens(sent));
  const snapshot = captureHistory(session, { untilCommit: frozen.historySource.untilCommit });
  const original = checkedMessages(session, snapshot, 'conversation');
  const legacy = { ...frozen, messages: frozen.messages.map(withoutToolReceiptError) };
  assert.deepEqual(providerRequest(legacy).messages, legacy.messages);
  assert.deepEqual(sourceMessages(snapshot.records, original, legacy.messages, 'main'), original);
  assert.deepEqual(sourceMessages(snapshot.records, original, frozen.messages, 'main'), original);
  const forged = frozen.messages.map((message, index) => index === firstBatch + 1 ? { ...message, isError: true } : message);
  assert.throws(() => sourceMessages(snapshot.records, original, forged, 'main'), { code: 'corrupt-session' });
});

test('details remain readable from facts after a cold reopen', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-details-'));
  const sessionId = randomUUID();
  const server = makeToolsServer(dataDir, new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'echo', arguments: '{"word": false}' }] },
    { text: 'done' },
  ]), { tools: [echoTool()] });
  t.after(async () => { rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  await (await session.submit('r1', 'q')).wait();
  const original = facts(session)[0]?.details;
  await server.close();
  const restoredServer = makeToolsServer(dataDir, new ScriptedProtocol([]), { tools: [echoTool()] });
  t.after(async () => { await restoredServer.close(); });
  const restored = restoredServer.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.deepEqual(facts(restored)[0]?.details, original);
  assert.deepEqual(original, { constraint: 'arguments', field: '$.word', expected: 'string' });
});

test('an unknown tool uses conversation-tools without the arguments', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-details-'));
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'nope', arguments: JSON.stringify({ password: SECRET }) }] },
    { text: 'done' },
  ]);
  const server = makeToolsServer(dataDir, protocol, { tools: [echoTool()] });
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  await (await session.submit('r1', 'q')).wait();
  const call = calls(session).find(item => item.name === 'nope');
  assert.ok(call !== undefined);
  assert.equal(errorOf(call).code, 'tool-not-allowed');
  assert.deepEqual(errorOf(call).details, {
    constraint: 'conversation-tools', tool: 'nope', callRef: call.callRef, conversationId: 'main',
  });
  assert.equal(JSON.stringify(call.error).includes(SECRET), false);
  const body = JSON.parse(String(receipt(session, call).content)) as Recorded;
  assert.equal((body.error as Recorded).details && (body.error as Recorded).details instanceof Object
    ? (body.error as { details: Recorded }).details.constraint : undefined, 'conversation-tools');
});

test('a parallel argument failure keeps the same details', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-details-'));
  const protocol = new ScriptedProtocol([
    { toolCalls: [
      { id: 'c1', name: 'echo', arguments: '{"missing": true}' },
      { id: 'c2', name: 'echo', arguments: '{"word": "ok"}' },
    ] },
    { text: 'done' },
  ]);
  const server = createAgentServer({
    dataDir,
    channels: [defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tools.',
      limits: { maxConcurrentTools: 2 }, tools: ['echo'],
    })],
    providers: [PROVIDER],
    registeredTools: [echoTool()],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('r1', 'q')).wait()).status, 'completed');
  const refused = calls(session, 'echo').find(call => isRecord(call.error) && call.error.code === 'invalid-arguments');
  assert.ok(refused !== undefined);
  assert.equal(refused.status, 'failed');
  assert.equal(errorOf(refused).details && (errorOf(refused).details as Recorded).constraint, 'arguments');
  assert.equal((errorOf(refused).details as Recorded).field, '$.word');
  const body = JSON.parse(String(receipt(session, refused).content)) as Recorded;
  assert.deepEqual(body.error, refused.error);
});

test('target, generation, and capacity use the spec vocabulary', async t => {
  const missing = new Router(new Map([
    [PARENT_MARKER, new Lane([createCall('a', 'missing'), textResult('done')])],
    [CHILD_MARKER, new Lane([])],
  ]));
  const first = openDelegation(t, missing, DELEGATION);
  assert.equal((await (await first.session.submit('r1', 'go')).wait()).status, 'completed');
  const denied = failed(first.session, 'delegation-target-not-allowed');
  assert.deepEqual(errorOf(denied).details, { constraint: 'target', target: 'missing', conversationId: 'main' });
  assert.equal(JSON.stringify(errorOf(denied).details).includes(MATERIAL), false);
  assert.deepEqual((JSON.parse(String(receipt(first.session, denied).content)) as Recorded).error, denied.error);
  await first.server.close();

  const gate = Promise.withResolvers<void>();
  t.after(() => gate.resolve());
  const bounded = new Router(new Map([
    [PARENT_MARKER, new Lane([
      createCall('a'),
      createCall('b'),
      () => { gate.resolve(); return textResult('done'); },
    ])],
    [CHILD_MARKER, new Lane([{ gate: gate.promise, result: toolResult(['end', '{"answer": "ok"}']) }])],
  ]));
  const second = openDelegation(t, bounded, { ...DELEGATION, maxChildren: 1 });
  assert.equal((await (await second.session.submit('r1', 'go')).wait()).status, 'completed');
  const capacity = failed(second.session, 'delegation-capacity');
  assert.deepEqual(errorOf(capacity).details, { constraint: 'capacity', limit: 1, actual: 1, conversationId: 'main' });
  assert.equal(JSON.stringify(capacity.error).includes(MATERIAL), false);
  await second.server.close();

  const shallow = new Router(new Map([
    [PARENT_MARKER, new Lane([
      createCall('a'),
      toolResult(['conversation_observe', JSON.stringify({ wait: true })]),
      textResult('done'),
    ])],
    [CHILD_MARKER, new Lane([
      toolResult(['conversation_create', JSON.stringify({ key: 'grand', target: 'probe', material: MATERIAL })]),
      toolResult(['end', '{"answer": "ok"}']),
    ])],
  ]));
  const third = openDelegation(t, shallow, { ...DELEGATION, maxGeneration: 1 });
  assert.equal((await (await third.session.submit('r1', 'go')).wait()).status, 'completed');
  const generation = failed(third.session, 'delegation-generation-limit');
  const child = [...third.session.journal.records.values()].find(value => isRecord(value) && value.target === 'probe' && typeof value.conversationId === 'string');
  assert.ok(isRecord(child));
  assert.deepEqual(errorOf(generation).details, {
    constraint: 'generation', limit: 1, actual: 2, conversationId: child.conversationId,
  });
  assert.equal(JSON.stringify(generation.error).includes(MATERIAL), false);
  const body = JSON.parse(String(receipt(third.session, generation).content)) as Recorded;
  assert.deepEqual((body.error as Recorded).details, errorOf(generation).details);
});

test('a decided delivery denial is saved on the coordination call', async t => {
  const gate = Promise.withResolvers<void>();
  t.after(() => gate.resolve());
  let denyNextRead = false;
  const parent = new RequestLane([
    createCall('refused'),
    request => {
      denyNextRead = true;
      const created = lastCreated(request);
      return toolResult(['conversation_message', JSON.stringify({ mode: 'send', conversationId: created, content: MATERIAL })]);
    },
    () => { gate.resolve(); return toolResult(['conversation_observe', JSON.stringify({ wait: true })]); },
    textResult('done'),
  ]);
  const { session } = openDelegation(t, new Router(new Map<string, ProviderProtocol>([
    [PARENT_MARKER, parent],
    [CHILD_MARKER, new Lane([{ gate: gate.promise, result: toolResult(['end', '{"answer": "closed"}']) }])],
  ])), DELEGATION, access => {
    if (access.action === 'read' && denyNextRead) {
      denyNextRead = false;
      return false;
    }
    return true;
  });
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  const send = calls(session).find(call => call.name === 'conversation_message' && errorOf(call).code === 'conversation-forbidden');
  assert.ok(send !== undefined);
  assert.deepEqual(errorOf(send).details, { constraint: 'material-read', conversationId: 'main' });
  assert.equal(JSON.stringify(errorOf(send).details).includes(MATERIAL), false);
  const body = JSON.parse(String(receipt(session, send).content)) as Recorded;
  assert.deepEqual((body.error as Recorded).details, errorOf(send).details);
  const fact = facts(session).find(item => item.callRef === send.callRef);
  assert.deepEqual(fact?.details, errorOf(send).details);
  assert.equal([...session.journal.records.keys()].some(id => id.startsWith('inbox:')), false);
});

test('an unknown delivery decision is not rewritten', () => {
  const state = { port: { check() { throw new ServiceError('authorization-unavailable', 503); } } } as unknown as DelegationState;
  assert.throws(() => requireMaterialRead(state, 'conv-1'), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'authorization-unavailable');
    assert.equal(error.details, undefined);
    return true;
  });
});

test('an empty details object is omitted and a non-object is corrupt', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-details-'));
  const server = makeToolsServer(dataDir, new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'echo', arguments: '{"word": false}' }] },
    { text: 'done' },
  ]), { tools: [echoTool()] });
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  await (await session.submit('r1', 'q')).wait();
  const [id, saved] = [...session.journal.records].find(([key]) => key.startsWith('call:')) ?? [];
  assert.ok(id !== undefined && isRecord(saved));
  session.appendBusiness([{ id, value: { ...saved, error: { ...errorOf(saved), details: {} } } }]);
  const cleared = facts(session)[0];
  assert.equal(cleared?.code, 'invalid-arguments');
  assert.equal(cleared !== undefined && 'details' in cleared, false);
  session.appendBusiness([{ id, value: { ...saved, error: { ...errorOf(saved), details: 'leak' } } }]);
  assert.throws(() => facts(session), (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session');
});

function lastCreated(request: ModelRequest): string {
  let found: string | undefined;
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    try {
      const value = JSON.parse(message.content) as unknown;
      if (isRecord(value) && typeof value.conversationId === 'string') found = value.conversationId;
    } catch {
      // A non-object receipt is not a creation.
    }
  }
  assert.ok(found !== undefined);
  return found;
}

class RequestLane implements ProviderProtocol {
  private readonly steps: ((request: ModelRequest) => ModelEvent | Promise<ModelEvent>)[];

  constructor(steps: readonly (ModelEvent | ((request: ModelRequest) => ModelEvent))[]) {
    this.steps = steps.map(step => typeof step === 'function' ? step : () => step);
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    const step = this.steps.shift();
    assert.ok(step !== undefined);
    yield await step(request);
  }
}
