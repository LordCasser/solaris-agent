/** Interactive channel tests: main-conversation history, FIFO queue, message pages, stop semantics. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { defineInteractiveChannel, ModelError, ServiceError } from '../src/index.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { lastContent, makeInteractiveServer, makeServer, PendingProtocol, PRINCIPAL, ScriptProtocol } from './fakes.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

type Harness = { server: AgentServer; dataDir: string; session: Session };

/** Register the shared cleanup: close every server opened by a test, then drop its volume. */
function cleanup(t: TestContext, dataDir: string): AgentServer[] {
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return servers;
}

function start(t: TestContext, protocol: ProviderProtocol): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-interactive-'));
  const servers = cleanup(t, dataDir);
  const server = makeInteractiveServer(dataDir, protocol);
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

    A turn is keyed `turn:<turnId>`, and the input that opened it names that id:
    the input's own id is not a turn key, so a lookup by requestId has to go
    through the input record the turn opened. */
function turnOf(lines: JournalLine[], requestId: string): Record<string, unknown> {
  const input = values(lines, `input:${requestId}`).at(-1);
  assert.ok(input !== undefined, `input ${requestId} must be committed`);
  const turnId = input.turnId;
  assert.equal(typeof turnId, 'string', `input ${requestId} must be bound to a turn`);
  const turn = values(lines, `turn:${turnId as string}`).at(-1);
  assert.ok(turn !== undefined, `turn ${turnId as string} must be committed`);
  return turn;
}

function isCode(error: unknown, code: string): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  return true;
}

test('a second turn reuses the committed main-conversation history', async t => {
  const protocol = new ScriptProtocol({ answer: content => `answer:${content}` });
  const { dataDir, session } = start(t, protocol);
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'answer:hello' });
  assert.deepEqual(await (await session.submit('r2', 'again')).wait(), { status: 'completed', output: 'answer:again' });
  const lines = journalLines(dataDir, session);
  const binding = values(lines, 'binding').at(-1) as { boundHash: string; availableHash: string };
  assert.deepEqual(session.view(), {
    sessionId: session.sessionId,
    channel: 'chat',
    kind: 'interactive',
    status: 'completed',
    createdAt: session.createdAt,
    capabilities: { rewind: true },
    branch: session.safePoints().branch,
    active: false,
    implementation: { boundHash: binding.availableHash, availableHash: binding.availableHash, compatible: true },
  });
  const history = protocol.requests[1].payload.messages;
  assert.deepEqual(history.map(message => message.role), ['system', 'user', 'assistant', 'user']);
  assert.deepEqual(history.slice(1).map(message => message.content), ['hello', 'answer:hello', 'again']);
  assert.ok(history[0].content.startsWith('<material_isolation>'));
  assert.ok(history[0].content.includes('Answer each question.'));
  const initialIds = lines[0].changes.map(change => change.id);
  const rootNode = initialIds.find(id => id.startsWith('node:'));
  const rootBranch = initialIds.find(id => id.startsWith('branch:'));
  const rootPoint = initialIds.find(id => id.startsWith('point:'));
  assert.ok(rootNode !== undefined && rootBranch !== undefined && rootPoint !== undefined);
  assert.deepEqual(initialIds, ['session', 'conversation', 'message:0', 'binding', rootNode, rootBranch, 'current', rootPoint]);
  assert.equal(lines[0].changes[0].value.kind, 'interactive');
  assert.deepEqual(entries(lines, 'message:').map(change => change.id), [
    'message:0',
    'message:1',
    'message:2',
    'message:3',
    'message:4',
  ]);
  const turn = turnOf(lines, 'r1');
  assert.equal(turn.status, 'completed');
  assert.equal(typeof turn.turnId, 'string');
  assert.equal(typeof turn.responseRef, 'string');
  assert.equal(Object.hasOwn(turn, 'output'), false);
  const logicalTurn = session.journal.records.get(`turn:${turn.turnId}`) as Record<string, unknown>;
  assert.equal(logicalTurn.output, 'answer:hello');
  assert.equal(session.response(turn.responseRef as string).text, logicalTurn.output);
  const requests = [...session.journal.records.keys()].filter(id => id.startsWith('request:'));
  assert.equal(requests.length, 2);
  assert.ok(requests.includes(`request:${turn.responseRef}`));
  assert.equal(entries(lines, 'request:').length, 4);
  for (const [index, id] of requests.entries()) {
    const ref = id.slice('request:'.length);
    const physical = values(lines, id);
    assert.equal(physical.length, 2);
    assert.deepEqual(physical.map(request => (request.messages as unknown[]).length), [2 + index * 2, 2 + index * 2]);
    assert.equal(Object.hasOwn(physical[0], 'result'), false);
    assert.ok(Object.hasOwn(physical[1], 'result'));
    const { result: physicalResult, ...physicalMetadata } = physical[1];
    assert.ok(physicalResult !== undefined);
    assert.deepEqual(physicalMetadata, physical[0]);
    const revisions = session.journal.versions(id);
    assert.equal(revisions.length, 2);
    const original = revisions[0].value as Record<string, unknown>;
    const { result, ...metadata } = revisions[1].value as Record<string, unknown>;
    assert.equal(Object.hasOwn(original, 'result'), false);
    assert.ok(result !== undefined);
    assert.deepEqual(metadata, original);
    assert.deepEqual(metadata.messages, original.messages);
    const batch = lines.find(line => line.changes.some(change => change.id === id && Object.hasOwn(change.value, 'result')));
    assert.ok(batch !== undefined);
    assert.equal(batch.seq, revisions[1].commitSeq);
    const succeeded = batch.changes.filter(change => change.id.startsWith('attempt:') && change.value.status === 'succeeded');
    assert.equal(succeeded.length, 1);
    assert.equal(succeeded[0].value.responseRef, ref);
    assert.ok(succeeded[0].id.startsWith(`attempt:${ref}:`));
  }
});

test('inputs arriving during a turn queue FIFO and start automatically after it', async t => {
  const protocol = new ScriptProtocol({ holdFirst: true, answer: content => `answer:${content}` });
  const { dataDir, session } = start(t, protocol);
  const first = await session.submit('r1', 'first');
  await protocol.started.promise;
  const second = await session.submit('r2', 'second');
  const third = await session.submit('r3', 'third');
  assert.equal(protocol.requests.length, 1);
  assert.equal(session.view().status, 'running');
  const queued = journalLines(dataDir, session);
  assert.equal((values(queued, 'input:r2').at(-1) as Record<string, unknown>).status, 'queued');
  assert.equal((values(queued, 'input:r3').at(-1) as Record<string, unknown>).status, 'queued');
  protocol.release();
  assert.deepEqual(await first.wait(), { status: 'completed', output: 'answer:first' });
  assert.deepEqual(await third.wait(), { status: 'completed', output: 'answer:third' });
  assert.deepEqual(await second.wait(), { status: 'completed', output: 'answer:second' });
  assert.deepEqual(protocol.requests.map(request => lastContent(request)), ['first', 'second', 'third']);
  assert.deepEqual(protocol.requests.map(request => request.payload.messages.length), [2, 4, 6]);
  assert.equal(session.view().status, 'completed');
});

test('messages paginate by physical index and never return the private prefix', async t => {
  const protocol = new ScriptProtocol({ answer: content => `answer:${content}` });
  const { session } = start(t, protocol);
  await (await session.submit('r1', 'hello')).wait();
  await (await session.submit('r2', 'again')).wait();
  const all = session.messages();
  assert.deepEqual(all.messages.map(item => [item.index, item.role, item.content]), [
    [1, 'user', 'hello'],
    [2, 'assistant', 'answer:hello'],
    [3, 'user', 'again'],
    [4, 'assistant', 'answer:again'],
  ]);
  assert.equal(all.nextCursor, null);
  assert.deepEqual(all.messages.map(item => item.requestId), ['r1', 'r1', 'r2', 'r2']);
  const head = session.messages({ limit: 3 });
  assert.deepEqual(head.messages.map(item => item.index), [1, 2, 3]);
  assert.equal(typeof head.nextCursor, 'string');
  const tail = session.messages({ limit: 3, cursor: head.nextCursor ?? '' });
  assert.deepEqual(tail.messages.map(item => item.index), [4]);
  assert.equal(tail.nextCursor, null);
  assert.throws(() => session.messages({ limit: 0 }), (error: unknown) => isCode(error, 'invalid-input'));
  assert.throws(() => session.messages({ cursor: '' }), (error: unknown) => isCode(error, 'invalid-cursor'));
  assert.throws(() => session.messages({ cursor: '9' }), (error: unknown) => isCode(error, 'invalid-cursor'));
});

test('cancel stops the active turn and discards the queued inputs in one batch', async t => {
  const protocol = new PendingProtocol({ swallowCancel: true });
  const { dataDir, session } = start(t, protocol);
  const first = await session.submit('r1', 'hello');
  await protocol.started.promise;
  const second = await session.submit('r2', 'again');
  assert.deepEqual(await session.cancel(), { status: 'cancelled' });
  assert.deepEqual(await first.wait(), { status: 'cancelled' });
  assert.deepEqual(await second.wait(), { status: 'discarded', code: 'cancelled' });
  assert.equal(protocol.calls, 1);
  assert.equal(session.view().status, 'cancelled');
  const lines = journalLines(dataDir, session);
  assert.equal(turnOf(lines, 'r1').status, 'cancelled');
  assert.equal((values(lines, 'input:r2').at(-1) as Record<string, unknown>).status, 'discarded');
  // The attempt was registered as pending before dispatch; the abandoned
  // stream that ignored cancellation ends as stop-unknown.
  const attempts = entries(lines, 'attempt:');
  assert.deepEqual(attempts.map(change => change.value.status), ['pending', 'failed']);
  assert.deepEqual(attempts.at(-1)?.value.error, { code: 'stop-unknown' });
  protocol.release();
  await new Promise(resolve => setTimeout(resolve, 25));
  assert.deepEqual(await first.wait(), { status: 'cancelled' });
  assert.equal(turnOf(journalLines(dataDir, session), 'r1').status, 'cancelled');
  const third = await session.submit('r3', 'next');
  assert.deepEqual(await third.wait(), { status: 'completed', output: 'late' });
  assert.deepEqual(session.messages().messages.map(item => item.content), ['hello', 'next', 'late']);
});

test('a failed turn discards the queued inputs instead of starting them', async t => {
  const protocol = new ScriptProtocol({ holdFirst: true, fail: new ModelError('model-auth') });
  const { dataDir, session } = start(t, protocol);
  const first = await session.submit('r1', 'hello');
  await protocol.started.promise;
  const second = await session.submit('r2', 'again');
  protocol.release();
  assert.deepEqual(await first.wait(), { status: 'failed', code: 'model-auth', retryable: false });
  assert.deepEqual(await second.wait(), { status: 'discarded', code: 'model-auth' });
  assert.equal(protocol.requests.length, 1);
  assert.equal(session.view().status, 'failed');
  const lines = journalLines(dataDir, session);
  assert.equal(turnOf(lines, 'r1').status, 'failed');
  const attempts = entries(lines, 'attempt:');
  assert.deepEqual(attempts.map(change => change.value.status), ['pending', 'failed']);
  assert.deepEqual(attempts.at(-1)?.value.error, { code: 'model-auth' });
  assert.equal((values(lines, 'input:r2').at(-1) as Record<string, unknown>).reason, 'model-auth');
});

test('restart keeps the conversation history for the next turn', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-interactive-'));
  const servers = cleanup(t, dataDir);
  const sessionId = randomUUID();
  const first = new ScriptProtocol({ answer: content => `answer:${content}` });
  const server = makeInteractiveServer(dataDir, first);
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'answer:hello' });
  await server.close();
  const second = new ScriptProtocol({ answer: content => `answer:${content}` });
  const reopened = makeInteractiveServer(dataDir, second);
  servers.push(reopened);
  const restored = reopened.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(restored.view().status, 'completed');
  assert.deepEqual(restored.messages().messages.map(item => item.content), ['hello', 'answer:hello']);
  assert.deepEqual(await (await restored.submit('r2', 'again')).wait(), { status: 'completed', output: 'answer:again' });
  const history = second.requests[0].payload.messages;
  assert.deepEqual(history.map(message => message.role), ['system', 'user', 'assistant', 'user']);
  assert.deepEqual(history.slice(1).map(message => message.content), ['hello', 'answer:hello', 'again']);
  assert.equal(first.requests.length, 1);
});

test('recover finalizes the restored turn and discards its queued inputs', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-interactive-'));
  const servers = cleanup(t, dataDir);
  const sessionId = randomUUID();
  const first = new PendingProtocol();
  const server = makeInteractiveServer(dataDir, first);
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  await session.submit('r1', 'hello');
  await first.started.promise;
  await session.submit('r2', 'again');
  await server.close();
  const second = new ScriptProtocol();
  const reopened = makeInteractiveServer(dataDir, second);
  servers.push(reopened);
  const restored = reopened.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(restored.view().status, 'running');
  const interrupted = await restored.submit('r1', 'hello');
  const queued = await restored.submit('r2', 'again');
  assert.equal(restored.recover(), true);
  assert.deepEqual(await interrupted.wait(), { status: 'failed', code: 'result-unknown' });
  assert.deepEqual(await queued.wait(), { status: 'discarded', code: 'result-unknown' });
  assert.equal(second.requests.length, 0);
  assert.equal(restored.recover(), false);
  assert.equal(restored.view().status, 'failed');
});

test('interactive channel validates its tools declaration and non-interactive history reads', async t => {
  const declaration = { name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.', tools: 'echo' } as unknown as Parameters<typeof defineInteractiveChannel>[0];
  assert.throws(() => defineInteractiveChannel(declaration), (error: unknown) => isCode(error, 'invalid-channel'));
  assert.deepEqual(defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.', tools: [] }).tools, []);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-interactive-'));
  const servers = cleanup(t, dataDir);
  const server = makeServer(dataDir, new ScriptProtocol());
  servers.push(server);
  const generation = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.throws(() => generation.messages(), (error: unknown) => isCode(error, 'unsupported-capability'));
});
