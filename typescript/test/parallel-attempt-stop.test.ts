import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { createAgentServer, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { Authorize, Session } from '../src/session/session.js';
import { attemptKey, parseAttemptKey } from '../src/records/attempt.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import { makeInteractiveServer, PendingProtocol, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Advance = (_progress: unknown, ctx: WorkflowContext) => Promise<void>;

const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };

class HeldWorkflowProtocol implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  finished = 0;
  readonly gates = new Map(['A', 'B'].map(key => [key, Promise.withResolvers<void>()]));

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.requests.push(request);
    const key = request.payload.messages.at(-1)?.content ?? '';
    await this.gates.get(key)?.promise;
    try {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: `end_${key}`, name: 'end', arguments: JSON.stringify({ answer: key }) }] };
    } finally { this.finished += 1; }
  }

  release(): void { for (const gate of this.gates.values()) gate.resolve(); }
}

function workflowChannel(advance: Advance) {
  return defineWorkflowChannel({
    name: 'flow', version: '1', initial: (content: string) => content, advance,
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', end: END_SCHEMA } } },
  });
}

function workflowServer(dataDir: string, protocol: ProviderProtocol, advance: Advance, authorize: Authorize = () => true) {
  return createAgentServer({ dataDir, channels: [workflowChannel(advance)], providers: [PROVIDER], authorize, resolveCredential: () => 'secret', protocol }) as AgentServer;
}

async function until(predicate: () => boolean): Promise<void> {
  const deadline = Date.now() + 3000;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error('workflow investigations did not reach the expected state');
    await new Promise(resolve => setTimeout(resolve, 2));
  }
}

async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_resolve, reject) => { timer = setTimeout(() => reject(new Error('operation timed out')), 3000); })]);
  } finally { clearTimeout(timer); }
}

function pendingOwnedAttempts(session: Session, submissionId: string): Array<{ id: string; value: Record<string, unknown> }> {
  const refs = new Set<string>();
  for (const [id, value] of session.journal.records) {
    if (!id.startsWith('request:') || typeof value !== 'object' || value === null || !('owner' in value)) continue;
    const owner = (value as { owner?: { submissionId?: unknown } }).owner;
    if (owner?.submissionId === submissionId) refs.add(id.slice('request:'.length));
  }
  return [...session.journal.records].flatMap(([id, value]) => {
    const key = parseAttemptKey(id);
    return key !== null && refs.has(key.requestRef) && typeof value === 'object' && value !== null && (value as { status?: unknown }).status === 'pending'
      ? [{ id, value: value as Record<string, unknown> }]
      : [];
  });
}

function assertUnknown(session: Session, originals: Array<{ id: string; value: Record<string, unknown> }>): void {
  for (const original of originals) {
    const current = session.journal.records.get(original.id) as Record<string, unknown>;
    assert.equal(current.number, original.value.number);
    assert.equal(current.startedAt, original.value.startedAt);
    assert.equal(current.status, 'failed');
    assert.deepEqual(current.error, { code: 'stop-unknown' });
    assert.equal(typeof current.finishedAt, 'string');
  }
}

for (const operation of ['cancel', 'close'] as const) {
  test(`public ${operation} settles both overlapping investigations under their original attempt identities and cold replay stays read-only`, async t => {
    const directory = mkdtempSync(join(tmpdir(), 'solaris-parallel-stop-'));
    const protocol = new HeldWorkflowProtocol();
    const advance: Advance = async (_progress, ctx) => {
      ctx.finish(await Promise.all(['A', 'B'].map(key => ctx.investigate(key, 'probe', key))));
    };
    const server = workflowServer(directory, protocol, advance);
    let reopened: ReturnType<typeof workflowServer> | undefined;
    t.after(async () => {
      protocol.release();
      await server.close();
      await reopened?.close();
      rmSync(directory, { recursive: true, force: true });
    });
    const sessionId = randomUUID();
    const session = server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
    const submission = await session.submit('owner', 'question');
    await until(() => protocol.requests.length === 2);
    assert.deepEqual(protocol.requests.map(request => request.payload.messages.at(-1)?.content).sort(), ['A', 'B']);
    const originals = pendingOwnedAttempts(session, 'owner');
    assert.equal(originals.length, 2);
    assert.equal(new Set(originals.map(original => parseAttemptKey(original.id)?.requestRef)).size, 2);
    assert.deepEqual(originals.map(original => parseAttemptKey(original.id)?.number), [1, 1]);

    if (operation === 'cancel') {
      assert.deepEqual(await bounded(session.cancel()), { status: 'cancelled' });
      assert.deepEqual(await bounded(submission.wait()), { status: 'cancelled' });
    } else {
      await bounded(server.close());
      assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'stop-unknown' });
      assert.equal(session.journal.records.has('stop'), false);
      assert.equal((session.journal.records.get('input:owner') as { status: string }).status, 'accepted');
    }
    assertUnknown(session, originals);
    assert.equal(pendingOwnedAttempts(session, 'owner').length, 0);
    const settled = structuredClone([...session.journal.records]);
    const bytes = readFileSync(session.journal.path, 'utf8');
    protocol.release(); // Both providers ignore abort and still produce successful end results.
    await until(() => protocol.finished === 2);
    await new Promise<void>(resolve => setImmediate(resolve));
    assert.deepEqual([...session.journal.records], settled);
    assert.equal(readFileSync(session.journal.path, 'utf8'), bytes);
    assert.equal(protocol.requests.length, 2);
    await bounded(server.close());

    const coldProtocol = new HeldWorkflowProtocol();
    const actions: string[] = [];
    reopened = workflowServer(directory, coldProtocol, advance, access => { actions.push(access.action); return true; });
    const cold = reopened.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
    const seq = cold.journal.seq;
    const coldBytes = readFileSync(cold.journal.path, 'utf8');
    assertUnknown(cold, originals);
    assert.equal(cold.view().active, operation === 'close');
    const beforeReplay = actions.length;
    const replay = await cold.submit('owner', 'ignored replacement');
    assert.equal(replay.requestId, 'owner');
    assert.deepEqual(actions.slice(beforeReplay), ['read']);
    if (operation === 'cancel') assert.deepEqual(await bounded(replay.wait()), { status: 'cancelled' });
    assert.equal(coldProtocol.requests.length, 0);
    assert.equal(cold.journal.seq, seq);
    assert.equal(readFileSync(cold.journal.path, 'utf8'), coldBytes);
  });
}

const STARTED = '2026-11-05T12:00:00.000Z';

function attempt(session: Session, requestRef: string, number: number, status: string, extra: Record<string, unknown> = {}): void {
  session.journal.append([{ id: attemptKey(requestRef, number), value: { number, status, startedAt: STARTED, ...extra } }]);
}

test('stop settlement writes off every pending attempt owned by the selected frozen input', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-parallel-stop-'));
  const protocol = new PendingProtocol({ swallowCancel: true });
  const server = makeInteractiveServer(directory, protocol);
  t.after(async () => {
    await server.close();
    rmSync(directory, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });

  session.journal.append([
    { id: 'request:owner-answer', value: { owner: { submissionId: 'owner' }, purpose: 'answer' } },
    { id: 'request:owner-summary', value: { owner: { submissionId: 'owner' }, purpose: 'summary' } },
    { id: 'request:other', value: { owner: { submissionId: 'other' }, purpose: 'answer' } },
  ]);
  attempt(session, 'owner-answer', 1, 'pending', { usage: { input: 17 }, finalFields: ['input'] });
  attempt(session, 'owner-summary', 1, 'pending');
  attempt(session, 'owner-answer', 2, 'succeeded', { text: 'done', stop: 'stop', finishedAt: STARTED });
  attempt(session, 'other', 1, 'pending');

  session.recordStopUnknown('owner');

  const records = session.journal.records;
  const answer = records.get(attemptKey('owner-answer', 1)) as Record<string, unknown>;
  const summary = records.get(attemptKey('owner-summary', 1)) as Record<string, unknown>;
  const settledBehind = records.get(attemptKey('owner-answer', 2)) as Record<string, unknown>;
  const other = records.get(attemptKey('other', 1)) as Record<string, unknown>;
  assert.equal(answer.number, 1);
  assert.equal(answer.status, 'failed');
  assert.equal(answer.startedAt, STARTED);
  assert.deepEqual(answer.error, { code: 'stop-unknown' });
  assert.deepEqual(answer.usage, { input: 17 });
  assert.deepEqual(answer.finalFields, ['input']);
  assert.equal(typeof answer.finishedAt, 'string');
  assert.equal(summary.status, 'failed');
  assert.deepEqual(settledBehind, { number: 2, status: 'succeeded', startedAt: STARTED, text: 'done', stop: 'stop', finishedAt: STARTED });
  assert.deepEqual(other, { number: 1, status: 'pending', startedAt: STARTED });
});

test('real Journal row-limit rejection leaves every original pending attempt and all other records unchanged', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-parallel-stop-rejected-'));
  const protocol = new PendingProtocol();
  const server = makeInteractiveServer(directory, protocol);
  t.after(async () => {
    await server.close();
    rmSync(directory, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  session.journal.append([
    { id: 'request:owner-answer', value: { owner: { submissionId: 'owner' }, purpose: 'answer' } },
    { id: 'request:owner-summary', value: { owner: { submissionId: 'owner' }, purpose: 'summary' } },
    { id: 'request:other', value: { owner: { submissionId: 'other' }, purpose: 'answer' } },
  ]);
  // Each admitted batch fits the real Journal limit. The combined stop batch
  // exceeds it because every replacement adds a terminal error and timestamp.
  for (let batch = 0; batch < 8; batch += 1) {
    session.journal.append(Array.from({ length: 1000 }, (_unused, index) => ({
      id: attemptKey(batch % 2 === 0 ? 'owner-answer' : 'owner-summary', batch * 1000 + index + 1),
      value: { number: batch * 1000 + index + 1, status: 'pending', startedAt: STARTED },
    })));
  }
  attempt(session, 'owner-answer', 8001, 'succeeded', { text: 'settled', stop: 'stop', finishedAt: STARTED });
  attempt(session, 'other', 1, 'pending');
  const before = structuredClone([...session.journal.records]);
  const seq = session.journal.seq;
  const bytes = readFileSync(session.journal.path, 'utf8');
  const rejectTooLarge = (error: unknown): boolean => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'record-too-large');
    assert.equal(error.status, 413);
    return true;
  };
  assert.equal(pendingOwnedAttempts(session, 'owner').length, 8000);
  for (const line of bytes.trimEnd().split('\n')) assert.ok(Buffer.byteLength(`${line}\n`) <= MAX_RECORD_BYTES);
  assert.throws(() => session.recordStopUnknown('owner'), rejectTooLarge);
  assert.equal(pendingOwnedAttempts(session, 'owner').length, 8000);
  assert.deepEqual([...session.journal.records], before);
  assert.equal(session.journal.seq, seq);
  assert.equal(readFileSync(session.journal.path, 'utf8'), bytes);
  assert.equal(protocol.calls, 0);

  // close uses the same real all-pending batch and must preserve the rejected
  // facts while still releasing its Journal and server ownership.
  await assert.rejects(server.close(), rejectTooLarge);
  assert.deepEqual([...session.journal.records], before);
  assert.equal(session.journal.seq, seq);
  assert.equal(readFileSync(session.journal.path, 'utf8'), bytes);
});
