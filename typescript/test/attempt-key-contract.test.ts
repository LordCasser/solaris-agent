/** Attempt journal-key contract: one record per (requestRef, number).

    The writer side proves every session writer — an interactive turn, a
    generation input, a workflow direct request and its checkpoint — commits the
    pending and terminal records of one attempt under the suffixed key. The
    reader side proves both attempts of one request stay visible, a key ordinal
    that disagrees with its record is damage, the legacy unsuffixed key remains
    readable, and a mixed journal counts one identity once instead of trusting
    whichever half was written last. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineWorkflowChannel } from '../src/index.js';
import { sessionActivity } from '../src/core/surface/activity.js';
import { usageView } from '../src/core/surface/usage.js';
import { ServiceError } from '../src/errors/serviceError.js';
import { attemptKey, parseAttemptKey } from '../src/records/attempt.js';
import type { Session } from '../src/session/session.js';
import { Journal } from '../src/storage/journal.js';
import { FakeProtocol, makeInteractiveServer, makeServer, PendingProtocol, PRINCIPAL, PROVIDER, ScriptProtocol, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const NOW = '2026-11-03T00:00:00.000Z';
type Entry = [string, unknown];

/** One fixed records snapshot: the session identity plus the entries under test. */
function snapshot(...entries: Entry[]): Map<string, unknown> {
  return new Map<string, unknown>([
    ['session', { sessionId: 's1', channel: 'ch' }],
    ['input:req-1', { requestId: 'req-1', status: 'accepted' }],
    ...entries,
  ]);
}

/** One frozen request the attempt is indexed by. */
function requestRecord(requestRef: string): Entry {
  return [`request:${requestRef}`, { model: 'a/m', wireModel: 'm', maxOutputTokens: 16, origin: 'generation', purpose: 'answer', owner: { submissionId: 'req-1' }, messages: [], frozenAt: NOW }];
}

/** One attempt under the new suffixed key; `extra` replaces the record's fields. */
function attemptRecord(requestRef: string, number: number, extra: Record<string, unknown> = {}): Entry {
  return [attemptKey(requestRef, number), { number, status: 'failed', error: { code: 'deadline' }, finishedAt: NOW, ...extra }];
}

function corrupt(error: unknown): boolean {
  return error instanceof ServiceError && error.code === 'corrupt-session' && error.status === 503;
}

/** Drop a private data directory and close the server that owns it. */
function cleanup(t: TestContext, server: { close(): Promise<void> }, dataDir: string): void {
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
}

/** One journal row as it landed on disk. */
type Row = { seq: number; changes: { id: string; value: Record<string, unknown> }[] };

/** The committed rows of one session's journal file. */
function rows(dataDir: string, channel: string, sessionId: string): Row[] {
  const text = readFileSync(join(dataDir, channel, `${sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as Row);
}

/** Every attempt change of the given rows, in commit order. */
function attemptChanges(committed: readonly Row[]): { id: string; value: Record<string, unknown> }[] {
  return committed.flatMap(row => row.changes).filter(change => change.id.startsWith('attempt:'));
}

/** The request reference one session froze for its own input. */
function frozenRef(session: Session): string {
  const key = [...session.journal.records.keys()].find(id => id.startsWith('request:'));
  assert.ok(key !== undefined, 'no frozen request in the journal');
  return key.slice('request:'.length);
}

test('the attempt key carries its reference and ordinal', () => {
  assert.equal(attemptKey('req-1', 1), 'attempt:req-1:1');
  assert.equal(attemptKey('req-1', 2), 'attempt:req-1:2');
  assert.deepEqual(parseAttemptKey('attempt:req-1:2'), { requestRef: 'req-1', number: 2 });
  // A legacy id has no ordinal of its own; the record supplies it.
  assert.deepEqual(parseAttemptKey('attempt:req-1'), { requestRef: 'req-1', number: null });
  assert.equal(parseAttemptKey('request:req-1'), null);
  for (const id of ['attempt:', 'attempt:req-1:', 'attempt:req-1:0', 'attempt:req-1:01', 'attempt:req-1:x', 'attempt:req-1:1.5']) {
    assert.equal(parseAttemptKey(id), null);
  }
});

test('an interactive turn writes and reads its attempt under the suffixed key', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-a13-key-'));
  const server = makeInteractiveServer(dataDir, new ScriptProtocol({ answer: () => 'answer' }));
  cleanup(t, server, dataDir);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'answer' });

  const attempts = [...session.journal.records.keys()].filter(id => id.startsWith('attempt:'));
  assert.equal(attempts.length, 1);
  const identity = parseAttemptKey(attempts[0]);
  assert.ok(identity !== null);
  assert.equal(identity.number, 1);
  assert.equal(attempts[0], attemptKey(identity.requestRef, 1));
  assert.ok(session.journal.records.has(`request:${identity.requestRef}`));

  const usage = usageView(session.journal.records, session.journal.seq);
  assert.equal(usage.totals.attempts, 1);
  assert.deepEqual(usage.byModel.map(group => group.model), ['prov/text']);
  const activity = sessionActivity(session.journal.records, session.journal.seq);
  assert.deepEqual(activity.requests.map(request => [request.requestRef, request.status]), [[identity.requestRef, 'completed']]);
});

test('a generation input keys its pending and terminal attempts by reference and ordinal', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-a13-gen-'));
  const server = makeServer(dataDir, new FakeProtocol({ text: 'answer' }), text => ({ text }));
  cleanup(t, server, dataDir);
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: { text: 'answer' } });

  const attempts = attemptChanges(rows(dataDir, 'gen', session.sessionId));
  const requestRef = frozenRef(session);
  // The pre-dispatch registration and its terminal are one identity, so an
  // attempt never leaves an old-keyed pending record beside a new-keyed one.
  assert.deepEqual(attempts.map(change => change.id), [`attempt:${requestRef}:1`, `attempt:${requestRef}:1`]);
  assert.deepEqual(attempts.map(change => change.value.status), ['pending', 'succeeded']);
  assert.deepEqual(attempts.map(change => change.value.number), [1, 1]);
});

test('a workflow direct request and its checkpoint commit one suffixed key', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-a13-flow-'));
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => JSON.parse(content) as unknown,
    advance: async (_progress, ctx) => {
      ctx.finish(await ctx.request('q1', 'ask', 'material'));
    },
  });
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([{ text: 'direct' }]),
  }) as AgentServer;
  cleanup(t, server, dataDir);
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: 'direct' });

  const committed = rows(dataDir, 'flow', session.sessionId);
  const attempts = attemptChanges(committed);
  const requestRef = frozenRef(session);
  assert.deepEqual(attempts.map(change => change.id), [`attempt:${requestRef}:1`, `attempt:${requestRef}:1`]);
  assert.deepEqual(attempts.map(change => change.value.status), ['pending', 'succeeded']);
  assert.deepEqual(attempts.map(change => change.value.number), [1, 1]);
  // The sampled attempt still lands in the same batch as the checkpoint it
  // answers: splitting them would let a crash re-sample an answered request.
  const sampled = committed.find(row =>
    row.changes.some(change => change.id === `attempt:${requestRef}:1` && change.value.status === 'succeeded'));
  assert.ok(sampled?.changes.some(change => change.id === 'workflow'), 'the sample commits with its checkpoint');
});

test('a reopened session reads its suffixed attempts and replays without a second key', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-a13-gen-replay-'));
  const sessionId = randomUUID();
  const first = makeServer(dataDir, new FakeProtocol({ text: 'answer' }), text => ({ text }));
  const session = first.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: { text: 'answer' } });
  await first.close();

  const replay = new FakeProtocol({ text: 'other' });
  const reopened = makeServer(dataDir, replay, text => ({ text }));
  cleanup(t, reopened, dataDir);
  const restored = reopened.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  const key = `attempt:${frozenRef(restored)}:1`;
  assert.deepEqual([...restored.journal.records.keys()].filter(id => id.startsWith('attempt:')), [key]);
  assert.equal((restored.journal.records.get(key) as { status: string }).status, 'succeeded');
  assert.equal(usageView(restored.journal.records, restored.journal.seq).totals.attempts, 1);

  // Re-submitting the settled input replays it: no dispatch, no second key.
  assert.deepEqual(await (await restored.submit('r1', 'hello')).wait(), { status: 'completed', output: { text: 'answer' } });
  assert.equal(replay.calls, 0);
  assert.deepEqual(attemptChanges(rows(dataDir, 'gen', sessionId)).map(change => change.id), [key, key]);
});

test('two attempts of one request stay visible and each contributes its own values', () => {
  const records = snapshot(
    requestRecord('req-1'),
    attemptRecord('req-1', 1, { usage: { input: 10 } }),
    attemptRecord('req-1', 2, { status: 'succeeded', text: 'ok', stop: 'stop', usage: { input: 20, output: 2 }, finalFields: ['input', 'output'] }),
  );
  const totals = usageView(records, 9).totals;
  assert.equal(totals.attempts, 2);
  assert.equal(totals.incompleteAttempts, 1);
  // Both values were reported; only the second attempt confirmed its fields.
  assert.deepEqual(totals.tokens.input, { observed: 30, reportedAttempts: 2, finalAttempts: 1 });
  assert.deepEqual(totals.tokens.output, { observed: 2, reportedAttempts: 1, finalAttempts: 1 });
  assert.equal(totals.tokens.total, null);
});

test('a key ordinal that disagrees with the record is damage', () => {
  const records = snapshot(requestRecord('req-1'), [attemptKey('req-1', 2), { number: 1, status: 'failed', error: { code: 'deadline' }, finishedAt: NOW }]);
  assert.throws(() => usageView(records, 1), corrupt);
  assert.throws(() => sessionActivity(records, 1), corrupt);
});

test('a legacy unsuffixed attempt takes its ordinal from the record', () => {
  const records = snapshot(requestRecord('req-1'), ['attempt:req-1', { number: 2, status: 'failed', error: { code: 'deadline' }, finishedAt: NOW }]);
  assert.equal(usageView(records, 1).totals.attempts, 1);
  assert.deepEqual(sessionActivity(records, 1).requests.map(request => request.status), ['failed']);
});

test('a settled new-key record supersedes the old pending form of one identity', () => {
  const records = snapshot(
    requestRecord('req-1'),
    ['attempt:req-1', { number: 1, status: 'pending', startedAt: NOW }],
    attemptRecord('req-1', 1, { status: 'succeeded', text: 'ok', stop: 'stop', usage: { input: 10, output: 2 }, finalFields: ['input', 'output'] }),
  );
  const totals = usageView(records, 1).totals;
  assert.equal(totals.attempts, 1);
  assert.equal(totals.tokens.input.observed, 10);
  assert.equal(totals.tokens.total, 12);
  assert.deepEqual(sessionActivity(records, 1).requests.map(request => request.status), ['completed']);
});

test('two settled forms of one identity that disagree are damage', () => {
  const records = snapshot(
    requestRecord('req-1'),
    ['attempt:req-1', { number: 1, status: 'failed', error: { code: 'deadline' }, finishedAt: NOW }],
    attemptRecord('req-1', 1, { error: { code: 'model-auth' } }),
  );
  assert.throws(() => usageView(records, 1), corrupt);
  assert.throws(() => sessionActivity(records, 1), corrupt);
});

test('activity binds a preview to the pending attempt number, not just the request', () => {
  const records = snapshot(
    requestRecord('req-1'),
    attemptRecord('req-1', 1),
    attemptRecord('req-1', 2, { status: 'pending', startedAt: NOW }),
  );
  const runtime = {
    activeRequests: ['req-1'],
    partials: [
      { requestRef: 'req-1', attempt: 1, blocks: [{ text: 'old' }] },
      { requestRef: 'req-1', attempt: 2, blocks: [{ text: 'new' }] },
      { requestRef: 'req-1', attempt: 3, blocks: [] },
    ],
  };
  const activity = sessionActivity(records, 1, runtime);
  assert.deepEqual(activity.requests, [{ requestRef: 'req-1', origin: 'generation', purpose: 'answer', status: 'running', conversationId: null }]);
  assert.ok(activity.partials !== undefined);
  assert.deepEqual(activity.partials.map(preview => [preview.requestRef, preview.attempt]), [['req-1', 2]]);
});

test('the pending-attempt scan closes a new-key record under the same id', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-a13-stop-'));
  const protocol = new PendingProtocol();
  const server = makeInteractiveServer(dataDir, protocol);
  cleanup(t, server, dataDir);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  await protocol.started.promise;

  session.recordStopUnknown();
  const attempts = [...session.journal.records.entries()].filter(([id]) => id.startsWith('attempt:'));
  assert.equal(attempts.length, 1);
  assert.equal((attempts[0][1] as { status: string }).status, 'failed');
  assert.deepEqual((attempts[0][1] as { error: { code: string } }).error, { code: 'stop-unknown' });

  await session.cancel();
  await submission.wait();
});

test('cold replay keeps both suffixed attempt keys and the surfaces read them', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-a13-replay-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const path = join(directory, 'session.jsonl');
  const writer = new Journal(path);
  writer.append([
    { id: 'session', value: { sessionId: 's1', channel: 'ch', createdAt: NOW } },
    { id: 'input:req-1', value: { requestId: 'req-1', status: 'accepted' } },
    { id: 'request:req-1', value: { model: 'a/m', wireModel: 'm', maxOutputTokens: 16, origin: 'generation', purpose: 'answer', owner: { submissionId: 'req-1' }, messages: [], frozenAt: NOW } },
    { id: attemptKey('req-1', 1), value: { number: 1, status: 'failed', error: { code: 'deadline' }, finishedAt: NOW, usage: { input: 10 } } },
    { id: attemptKey('req-1', 2), value: { number: 2, status: 'succeeded', text: 'ok', stop: 'stop', finishedAt: NOW, usage: { input: 20, output: 2 }, finalFields: ['input', 'output'] } },
  ]);
  writer.close();

  const reopened = new Journal(path);
  try {
    const attempts = [...reopened.records.keys()].filter(id => id.startsWith('attempt:'));
    assert.deepEqual(attempts, [attemptKey('req-1', 1), attemptKey('req-1', 2)]);
    assert.equal(usageView(reopened.records, reopened.seq).totals.attempts, 2);
    assert.deepEqual(sessionActivity(reopened.records, reopened.seq).requests.map(request => request.status), ['completed']);
  } finally {
    reopened.close();
  }
});
