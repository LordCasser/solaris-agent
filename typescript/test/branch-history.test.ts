/** S3 History: real forks, fixed pages, current material rights and child closure. */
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
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { refFor } from '../src/core/tool/evidence.js';
import { messageChange } from '../src/core/conversation/conversation.js';
import { assistantToolCallsMessage, toolReceiptMessage } from '../src/core/tool/records.js';
import { captureHistory, checkedMessages, decodeHistoryCursor, encodeHistoryCursor, readHistory } from '../src/session/history.js';
import type { MessageQuery } from '../src/session/history.js';
import { PRINCIPAL, PROVIDER, ScriptProtocol, ScriptedProtocol } from './fakes.js';

function bounded<T>(promise: PromiseLike<T>): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('history test exceeded 3s bound')), 3_000);
    void Promise.resolve(promise).then(value => { clearTimeout(timer); resolve(value); }, error => { clearTimeout(timer); reject(error); });
  });
}

class Workspace {
  readonly dataDir = mkdtempSync(join(tmpdir(), 'solaris-branch-history-'));
  readonly servers: AgentServer[] = [];

  constructor(t: TestContext) {
    t.after(async () => {
      for (const server of this.servers) await bounded(server.close());
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  open(protocol: ProviderProtocol, options: { sessionId?: string; authorize?: Authorize; tools?: readonly ToolDefinition[]; delegation?: DelegationInput } = {}): { server: AgentServer; session: Session } {
    const channel = defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Parent.',
      sampling: { maxOutputTokens: 256 }, tools: (options.tools ?? []).map(tool => tool.name),
      ...(options.delegation === undefined ? {} : { delegation: options.delegation }),
    });
    const server = createAgentServer({
      dataDir: this.dataDir, channels: [channel], providers: [PROVIDER], registeredTools: options.tools ?? [],
      protocol, authorize: options.authorize ?? (() => true), resolveCredential: () => 'secret',
    }) as AgentServer;
    this.servers.push(server);
    return { server, session: server.createSession({ channel: 'chat', sessionId: options.sessionId ?? randomUUID(), principal: PRINCIPAL }) };
  }
}

async function completed(session: Session, content: string): Promise<void> {
  assert.equal((await bounded((await session.submit(content, content)).wait())).status, 'completed');
  await bounded(session.whenIdle());
}

function code(expected: string): (error: unknown) => boolean {
  return error => { assert.ok(error instanceof ServiceError); assert.equal(error.code, expected); return true; };
}

function fork(session: Session, point: number) {
  const points = session.safePoints();
  assert.ok(points.branch !== null);
  return session.rewind({ operationId: `fork-${point}`, pointId: points.items[point].pointId, expectedHead: points.branch });
}

test('A1 A2 A3 A4 -> rewind A3 -> B4 fixes model and public history without reusing physical indices', async t => {
  const protocol = new ScriptProtocol({ answer: content => `answer:${content}` });
  const { session } = new Workspace(t).open(protocol);
  for (const content of ['A1', 'A2', 'A3', 'A4']) await completed(session, content);
  const original = session.messages();
  const frozenRequests = [...session.journal.records].filter(([key]) => key.startsWith('request:'));
  const frozenA = structuredClone(frozenRequests.at(-1)?.[1]);
  session.appendBusiness([
    { id: 'private:summary', value: { messages: [{ role: 'user', content: 'PRIVATE SUMMARY PROMPT' }] } },
    { id: 'private:checkpoint', value: { content: 'PRIVATE CHECKPOINT' } },
  ]);
  const receipt = fork(session, 3);
  assert.deepEqual(session.messages().messages.map(message => message.content), ['A1', 'answer:A1', 'A2', 'answer:A2', 'A3', 'answer:A3']);
  await completed(session, 'B4');
  const projected = session.messages();
  assert.deepEqual(Object.keys(projected).sort(), ['branchId', 'head', 'messages', 'nextCursor', 'untilCommit']);
  assert.equal(projected.branchId, receipt.branch.branchId);
  assert.deepEqual(projected.messages.map(message => message.index), [1, 2, 3, 4, 5, 6, 9, 10]);
  assert.deepEqual(projected.messages.map(message => message.content), ['A1', 'answer:A1', 'A2', 'answer:A2', 'A3', 'answer:A3', 'B4', 'answer:B4']);
  assert.deepEqual(protocol.requests.at(-1)?.payload.messages.slice(1).map(message => message.content), ['A1', 'answer:A1', 'A2', 'answer:A2', 'A3', 'answer:A3', 'B4']);
  assert.deepEqual(session.messages({ branchId: original.branchId ?? '' }).messages, original.messages);
  assert.deepEqual(session.journal.records.get(frozenRequests.at(-1)?.[0] ?? ''), frozenA, 'already frozen A request is unchanged');
  assert.equal(session.interactive?.history.length, 11, 'the physical history still includes A4');
  assert.equal(session.interactive?.history[7].content, 'A4');
});

test('message cursors keep their original path and upper bound through append, switch and cold reopen', async t => {
  const space = new Workspace(t);
  const protocol = new ScriptProtocol();
  const first = space.open(protocol);
  for (const content of ['A1', 'A2', 'A3', 'A4']) await completed(first.session, content);
  const page = first.session.messages({ limit: 3 });
  assert.ok(page.nextCursor !== null);
  const expected = first.session.messages({ cursor: page.nextCursor, limit: 3 });
  await completed(first.session, 'A5');
  fork(first.session, 3);
  await completed(first.session, 'B4');
  assert.deepEqual(first.session.messages({ cursor: page.nextCursor, limit: 3 }), expected);
  await bounded(first.server.close());
  const second = space.open(new ScriptProtocol(), { sessionId: first.session.sessionId });
  assert.deepEqual(second.session.messages({ cursor: page.nextCursor, limit: 3 }), expected);
  assert.ok(expected.nextCursor !== null);
  const tail = second.session.messages({ cursor: expected.nextCursor });
  assert.deepEqual(tail.messages.map(message => message.index), [7, 8]);
  assert.equal(tail.nextCursor, null);
  assert.equal(tail.branchId, page.branchId);
  assert.equal(tail.head, page.head);
  assert.equal(tail.untilCommit, page.untilCommit);
  const token = decodeHistoryCursor(page.nextCursor);
  assert.deepEqual(second.session.messages({ cursor: encodeHistoryCursor({ ...token, nextPosition: Number.MAX_SAFE_INTEGER }) }), { messages: [], nextCursor: null, branchId: page.branchId, head: page.head, untilCommit: page.untilCommit });
});

test('history validates bare input first and cursor bindings before branch lookup, preserving old-until prefixes', async t => {
  const { session } = new Workspace(t).open(new ScriptProtocol());
  await completed(session, 'A1');
  const old = session.messages();
  await completed(session, 'A2');
  assert.deepEqual(session.messages({ untilCommit: old.untilCommit }), old);
  const first = session.messages({ limit: 1 });
  assert.ok(first.nextCursor !== null);
  const token = decodeHistoryCursor(first.nextCursor);
  const beforeSeq = session.journal.seq;
  const invalid = (options: unknown, expected: string) => assert.throws(() => session.messages(options as MessageQuery), code(expected));
  for (const options of [null, { limit: 0 }, { limit: 201 }, { limit: 1.5 }, { limit: null }, { untilCommit: -1 }, { untilCommit: 1.5 }, { untilCommit: '1' }, { untilCommit: session.journal.seq + 1 }, { cursor: 'bad', limit: 0 }]) invalid(options, 'invalid-input');
  invalid({ branchId: 'unknown' }, 'invalid-branch-id');
  invalid({ head: 'unknown' }, 'invalid-head');
  invalid({ head: first.head, untilCommit: 1 }, 'invalid-input');
  for (const options of [{ cursor: '' }, { cursor: 1 }, { cursor: null }, { cursor: '%%%%' }, { cursor: first.nextCursor, branchId: 'unknown' }, { cursor: first.nextCursor, head: 'unknown' }, { cursor: first.nextCursor, untilCommit: 1 }]) invalid(options, 'invalid-cursor');
  for (const changed of [
    { sessionId: randomUUID() }, { channel: 'other' }, { kind: 'safe-points' as const }, { conversationId: 'child' },
    { branchId: 'unknown' }, { head: 'unknown' }, { untilCommit: session.journal.seq + 1 }, { untilCommit: -1 }, { nextPosition: 0 }, { nextPosition: 1.5 },
  ]) invalid({ cursor: encodeHistoryCursor({ ...token, ...changed }) }, 'invalid-cursor');
  const receipt = fork(session, 1);
  invalid({ branchId: receipt.branch.branchId, untilCommit: old.untilCommit }, 'invalid-input');
  invalid({ branchId: receipt.branch.branchId, head: first.head }, 'invalid-head');
  assert.equal(session.journal.seq, beforeSeq + 1, 'all invalid reads are write-free');
  const missing = [...session.journal.records].find(([key]) => key.startsWith('node:'));
  assert.ok(missing !== undefined);
  session.journal.records.delete(missing[0]);
  assert.throws(() => session.messages(), code('corrupt-session'));
  session.journal.records.set(...missing);
  const physical = session.journal.records.get('message:1');
  session.journal.records.delete('message:1');
  assert.throws(() => session.messages(), code('corrupt-session'));
  session.journal.records.set('message:1', physical);
});

test('current read rights cover failed prepared artifacts in the prefix while ignoring revoked sibling facts', async t => {
  const blob = 'x'.repeat(70_000);
  const tool = defineTool({
    name: 'lookup', description: 'Read a resource.', sources: ['records'],
    parameters: { type: 'object', properties: { resource: { type: 'string' }, blob: { type: 'string' } }, required: ['resource'] },
    parse: args => ({ ...(args as { resource: string; blob?: string }), resource: (args as { resource: string }).resource.trim() }),
    execute: args => { if ((args as { resource: string }).resource === 'prefix') throw new ServiceError('result-unknown'); return { result: 'sibling fact' }; },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'p', name: 'lookup', arguments: JSON.stringify({ resource: ' prefix ', blob }) }] }, { text: 'A1 result' },
    { text: 'A2 result' }, { text: 'A3 result' },
    { toolCalls: [{ id: 's', name: 'lookup', arguments: '{"resource":"sibling"}' }] }, { text: 'A4 result' },
    { text: 'B4 result' },
  ]);
  const rights = new Map<string, boolean | null>();
  const accesses: Access[] = [];
  const { session } = new Workspace(t).open(protocol, { tools: [tool], authorize: access => {
    accesses.push(access);
    if (access.action === 'read' && access.tool?.name === 'lookup') {
      const resource = (access.tool.arguments as { resource: string }).resource;
      return rights.has(resource) ? rights.get(resource) : true;
    }
    return true;
  } });
  for (const content of ['A1', 'A2', 'A3', 'A4']) await completed(session, content);
  const a = session.messages();
  const failed = [...session.journal.records].find(([key, value]) => key.startsWith('call:') && (value as { status?: string }).status === 'failed')?.[1] as { prepared: unknown; evidence?: unknown };
  assert.ok(typeof (failed.prepared as { preparedRef?: unknown }).preparedRef === 'string');
  assert.equal(failed.evidence, undefined, 'the source check cannot rely on successful evidence');
  fork(session, 3);
  rights.set('sibling', false);
  accesses.length = 0;
  assert.ok(session.messages().messages.every(message => !message.content.includes('sibling fact')));
  await completed(session, 'B4');
  const reads = accesses.filter(access => access.action === 'read' && access.tool?.name === 'lookup');
  assert.ok(reads.length > 0);
  assert.ok(reads.every(access => (access.tool?.arguments as { resource: string }).resource === 'prefix'));
  assert.deepEqual(reads[0].tool?.arguments, { resource: 'prefix', blob });
  assert.deepEqual(reads[0].sources, ['records']);
  assert.throws(() => session.messages({ branchId: a.branchId ?? '' }), code('forbidden'));
  rights.set('prefix', false);
  assert.throws(() => session.messages(), code('forbidden'));
  const calls = protocol.calls;
  rights.set('prefix', null);
  assert.throws(() => session.messages(), code('authorization-unavailable'));
  assert.deepEqual(await bounded((await session.submit('B5', 'B5')).wait()), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(protocol.calls, calls, 'revoked required context never reaches the model');
});

test('History refuses an artifact receipt whose producing call exists only on the sibling path', async t => {
  const value = { secret: 'sibling secret'.repeat(1000) };
  const artifactRef = refFor(value);
  const lookup = defineTool({ name: 'lookup', description: 'Read.', parameters: { type: 'object' }, execute: () => value });
  const protocol = new ScriptedProtocol([
    { text: 'A1 done' }, { text: 'A2 done' }, { text: 'A3 done' },
    { toolCalls: [{ id: 'sibling', name: 'lookup', arguments: '{}' }] }, { text: 'A4 done' },
    { toolCalls: [{ id: 'guess', name: 'read_artifact', arguments: JSON.stringify({ artifactRef, offset: 0, limit: 32 }) }] },
    { text: 'B4 done' },
  ]);
  const { session } = new Workspace(t).open(protocol, { tools: [lookup] });
  for (const content of ['A1', 'A2', 'A3', 'A4']) await completed(session, content);
  const a = session.messages();
  fork(session, 3);
  assert.equal((await bounded((await session.submit('B4', 'B4')).wait())).status, 'completed');
  assert.equal(protocol.calls, 7, 'the artifact error is paired and the same turn reaches its next model answer');
  const call = [...session.journal.records.values()].findLast(value => {
    if (value === null || typeof value !== 'object' || !('status' in value)) return false;
    const record = value as { requestId?: unknown; name?: unknown };
    return record.requestId === 'B4' && record.name === 'read_artifact';
  });
  assert.ok(call !== undefined);
  assert.equal((call as { status?: unknown }).status, 'failed');
  assert.equal((call as { error?: { code?: unknown } }).error?.code, 'artifact-not-found');
  assert.equal((call as { evidence?: unknown }).evidence, undefined);
  const projected = session.messages();
  const receipt = projected.messages.find(message => message.name === 'read_artifact');
  assert.equal(receipt?.isError, true);
  assert.ok(receipt?.content.includes('artifact-not-found'));
  assert.ok(projected.messages.every(message => !message.content.includes('sibling secret')));
  assert.deepEqual(session.messages({ branchId: a.branchId ?? '' }).messages, a.messages);
});

function tools(...calls: [string, unknown][]): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: calls.map(([name, args], index) => ({ id: `c${index}`, name, arguments: JSON.stringify(args) })) };
}

class ChildProtocol implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  siblingId = '';
  prefixId = '';
  private readonly rounds = new Map<string, number>();

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.requests.push(request);
    const messages = request.payload.messages;
    const child = messages[0].content.includes('Child.');
    if (messages.some(message => message.content.includes('Answer this inquiry only'))) {
      assert.ok(messages.every(message => !message.content.includes('sibling secret') && !message.content.includes('A4 child-only revision')));
      yield { type: 'result', text: 'prefix inquiry', stop: 'stop' };
      return;
    }
    const input = messages.findLast(message => message.role === 'user')?.content ?? '';
    const lane = `${child ? 'child' : 'parent'}:${input}`;
    const round = this.rounds.get(lane) ?? 0;
    this.rounds.set(lane, round + 1);
    if (child) {
      if (round === 0) yield tools(['lookup', { resource: input }]);
      else yield tools(['end', { answer: `${input} candidate` }]);
      return;
    }
    if (input === 'A1' || input === 'A4' || input === 'CreateOnly') {
      if (round === 0) { yield tools(['conversation_create', { key: input, target: 'probe', material: input === 'A1' ? 'prefix' : input === 'A4' ? 'sibling' : 'create-only' }]); return; }
      if (round === 1 && input !== 'CreateOnly') { yield tools(['conversation_observe', { wait: true }]); return; }
    }
    if (input === 'B4') {
      if (round === 0) { yield tools(['conversation_message', { mode: 'ask', conversationId: this.siblingId, content: 'guess sibling' }]); return; }
      if (round === 1) {
        const ask = { mode: 'ask', conversationId: this.prefixId, content: 'read inherited prefix' };
        yield tools(['conversation_message', ask], ['conversation_message', ask]);
        return;
      }
    }
    yield { type: 'result', text: `${input} done`, stop: 'stop' };
  }
}

test('child history stays inside the selected path and its actual source closure retains inherited identities', async t => {
  const protocol = new ChildProtocol();
  let revoked: string | undefined;
  const lookup = defineTool({ name: 'lookup', description: 'Lookup.', sources: ['child-records'], parameters: { type: 'object', properties: { resource: { type: 'string' } }, required: ['resource'] }, execute: args => ({ secret: `${(args as { resource: string }).resource} secret` }) });
  const { session, server } = new Workspace(t).open(protocol, {
    tools: [lookup],
    delegation: { maxGeneration: 1, maxChildren: 2, targets: { probe: { model: 'prov/text', instructions: 'Child.', tools: ['lookup'], end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] } } } },
    authorize: access => !(access.action === 'read' && access.tool?.name === 'lookup' && (access.tool.arguments as { resource: string }).resource === revoked),
  });
  for (const content of ['A1', 'A2', 'A3']) await completed(session, content);
  const prefixSnapshot = captureHistory(session);
  await completed(session, 'A4');
  const childRecords = [...session.journal.records].filter(([key]) => key.startsWith('conversation:child:'));
  const prefix = childRecords.find(([, value]) => (value as { material: string }).material === 'prefix');
  const sibling = childRecords.find(([, value]) => (value as { material: string }).material === 'sibling');
  assert.ok(prefix !== undefined && sibling !== undefined);
  protocol.prefixId = (prefix[1] as { conversationId: string }).conversationId;
  protocol.siblingId = (sibling[1] as { conversationId: string }).conversationId;
  // A controlled later child version makes the inherited snapshot assertion
  // distinguish version restoration from filtering the latest child carrier.
  const carrier = session.delegation?.children.get(prefix[0]);
  assert.ok(carrier !== undefined);
  session.delegation?.commit([
    { id: `message:${protocol.prefixId}:${carrier.messages.length}`, value: { index: carrier.messages.length, role: 'assistant', content: 'A4 child-only revision', createdAt: session.createdAt, requestId: carrier.record.requestId, turnId: carrier.record.turnId } },
    { id: prefix[0], value: { ...carrier.record, candidate: { answer: 'A4 child-only revision' } } },
  ]);
  const a = session.messages();
  fork(session, 3);
  revoked = 'sibling';
  await completed(session, 'B4');
  const page = session.messages();
  const asks = page.messages.filter(message => message.role === 'tool' && message.name === 'conversation_message');
  assert.ok(asks[0].content.includes('conversation-forbidden'));
  assert.equal(asks[0].isError, true);
  assert.ok(asks[1].content.includes('prefix inquiry'));
  assert.ok(asks[2].content.includes('prefix inquiry'), 'same-turn, same-question asks keep separate frozen requests');
  const inherited = readHistory(session, captureHistory(session), prefix[0]);
  assert.deepEqual(inherited, readHistory(session, prefixSnapshot, prefix[0]));
  assert.throws(() => readHistory(session, captureHistory(session), sibling[0]), code('conversation-forbidden'));
  assert.throws(() => session.messages({ branchId: a.branchId ?? '' }), code('forbidden'));
  assert.ok(page.messages.every(message => !message.content.includes('prefix secret') && !message.content.includes('sibling secret')));

  // Freeze an observe after a new assistant declaration, before its receipt.
  // Later prepared/result facts of that open call are not old summary sources.
  const turn = session.interactive?.currentTurn();
  assert.ok(turn !== null && turn !== undefined);
  const laterRef = randomUUID();
  const laterEntry = { callRef: laterRef, id: 'later', name: 'lookup', arguments: '{"resource":"later"}' };
  const childIndex = carrier.messages.length;
  const childBase = { callRef: laterRef, name: 'lookup', rawArguments: laterEntry.arguments, requestId: carrier.record.requestId, turnId: carrier.record.turnId };
  session.delegation?.commit([
    messageChange(assistantToolCallsMessage(childIndex, [laterEntry], session.createdAt, carrier.record.requestId, carrier.record.turnId), protocol.prefixId),
    { id: `call:${laterRef}`, value: { ...childBase, prepared: null, status: 'running' } },
  ]);
  const observeRef = randomUUID();
  const observeEntry = { callRef: observeRef, id: 'old-observe', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: [protocol.prefixId] }) };
  const observed = checkedMessages(session, captureHistory(session), prefix[0]);
  const evidence = { items: [{ conversationId: protocol.prefixId, modelCalls: observed.filter(message => message.role === 'assistant').length, toolCalls: observed.filter(message => message.role === 'tool').length }] };
  const parentIndex = session.interactive?.history.length ?? 0;
  session.delegation?.commit([
    messageChange(assistantToolCallsMessage(parentIndex, [observeEntry], session.createdAt, turn.requestId, turn.turnId)),
    { id: `call:${observeRef}`, value: { callRef: observeRef, name: observeEntry.name, rawArguments: observeEntry.arguments, prepared: { conversationIds: [protocol.prefixId] }, status: 'succeeded', evidence: { value: evidence }, requestId: turn.requestId, turnId: turn.turnId } },
    messageChange(toolReceiptMessage(parentIndex + 1, observeRef, observeEntry.name, JSON.stringify(evidence), false, session.createdAt, turn.requestId, turn.turnId)),
  ]);
  session.delegation?.commit([
    { id: `call:${laterRef}`, value: { ...childBase, prepared: { resource: 'later' }, status: 'succeeded', evidence: { value: { secret: 'later secret' } } } },
    messageChange(toolReceiptMessage(childIndex + 1, laterRef, 'lookup', '{"secret":"later secret"}', false, session.createdAt, carrier.record.requestId, carrier.record.turnId), protocol.prefixId),
  ]);
  revoked = 'later';
  const after = session.messages();
  assert.deepEqual(after.messages.slice(0, page.messages.length), page.messages, 'old ask and observe receipts do not acquire later child sources');
  assert.throws(() => readHistory(session, captureHistory(session), prefix[0]), code('forbidden'), 'direct child history still needs the later source');
  const snapshot = captureHistory(session);
  const missing = new Map(snapshot.records);
  const askRequests = [...missing].filter(([, value]) => (value as { purpose?: string }).purpose === 'ask');
  assert.equal(askRequests.length, 2);
  missing.delete(askRequests[0][0]);
  assert.throws(() => readHistory(session, { ...snapshot, records: missing }), code('corrupt-session'), 'a missing original ask must not borrow the repeated question request');

  const createOnly = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  revoked = undefined;
  await completed(createOnly, 'CreateOnly');
  revoked = 'create-only';
  assert.ok(createOnly.messages().messages.some(message => message.name === 'conversation_create'), 'create receipt does not import child body');
  revoked = 'prefix';
  assert.throws(() => session.messages(), code('forbidden'));
});
