/** Session management plane: metadata create, explicit open, list, quiescent delete.

    Mirrors python/tests/test_session_management.py scenario by scenario.
    Everything drives the real public entries of `AgentServer`: `createSession`
    carries an optional JSON object metadata saved atomically inside the first
    initialization batch; idempotent retries keep the first-saved value and an
    explicit non-object refuses before anything persists. `openSession` only
    opens an existing session — missing, uninitialized, torn or already-removed
    journals refuse with session-not-found/404 and nothing is created — and
    never schedules work. `listSessions` is an authorized read-only view of the
    currently readable sessions with their saved metadata; enumeration registers
    nothing and delivers no entry whose current read is refused or unavailable.
    `deleteSession` checks the `delete` decision, refuses busy work with
    session-busy/409 without implicit cancellation, removes the session from the
    visible set (tombstone commit) before clearing its journal and artifact
    files, so an interrupted cleanup cannot resurrect the removed session
    through list, open, recover or a same-id create. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import fs, { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, ServiceError } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

const BOB = { namespace: 'test', id: 'bob' };
const HOUR_MS = 3_600_000;

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

/** Host decision state shared by the authorize double and the assertions. */
type DecisionState = {
  decisions: Map<string, boolean | null>;
  deniedSessions: Set<string>;
  actions: string[];
};

function makeState(): DecisionState {
  return { decisions: new Map(), deniedSessions: new Set(), actions: [] };
}

function authorizeOf(state: DecisionState): Authorize {
  return access => {
    state.actions.push(access.action);
    if (access.sessionId !== null && state.deniedSessions.has(access.sessionId)) return false;
    // A stored null is an unavailable decision, not a missing one.
    const stored = state.decisions.get(access.action);
    return stored === undefined ? true : stored;
  };
}

function channelDefinition(name: 'gen' | 'chat' | 'tick'): Channel {
  if (name === 'gen') {
    return defineGenerationChannel({
      name: 'gen',
      version: '1',
      model: 'prov/text',
      instructions: 'Answer.',
      readOutput: text => ({ text: text.toUpperCase() }),
    });
  }
  if (name === 'chat') {
    return defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.' });
  }
  return defineLoopChannel({
    name: 'tick',
    version: '1',
    intervalMs: HOUR_MS,
    execute: { configurations: { unused: { model: 'prov/text', instructions: 'Idle.' } } },
    initial: content => ({ job: content }),
    advance: (_progress, ctx) => ctx.finish({ done: true }),
  });
}

function tempDir(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-session-mgmt-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

function makeServer(dataDir: string, protocol: ProviderProtocol, state: DecisionState, name: 'gen' | 'chat' | 'tick' = 'gen'): AgentServer {
  return createAgentServer({
    dataDir,
    channels: [channelDefinition(name)],
    providers: [PROVIDER],
    authorize: authorizeOf(state),
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}

function pathOf(dataDir: string, sessionId: string, channel = 'gen'): string {
  return join(dataDir, channel, `${sessionId}.jsonl`);
}

function line(record: unknown): string {
  return `${JSON.stringify(record)}\n`;
}

/** Hand-write one crash-left generation input: accepted, unsettled. */
function writeInterrupted(dataDir: string, sessionId: string): void {
  mkdirSync(join(dataDir, 'gen'), { recursive: true });
  const session = line({ version: 1, seq: 1, changes: [{ id: 'session', value: { sessionId, channel: 'gen', kind: 'generation', createdAt: '2026-01-01T00:00:00Z' } }] });
  const input = line({ version: 1, seq: 2, changes: [{ id: 'input:r1', value: { requestId: 'r1', content: 'hello', status: 'accepted', acceptedAt: '2026-01-01T00:00:01Z' } }] });
  writeFileSync(pathOf(dataDir, sessionId), session + input, 'utf8');
}

/** The persisted session record of one journal's first batch. */
function savedSessionRecord(dataDir: string, sessionId: string, channel = 'gen'): Record<string, unknown> {
  const first = JSON.parse(readFileSync(pathOf(dataDir, sessionId, channel), 'utf8').split('\n')[0]) as JournalLine;
  return first.changes.find(change => change.id === 'session')?.value as Record<string, unknown>;
}

function journalLines(dataDir: string, sessionId: string, channel = 'gen'): JournalLine[] {
  return readFileSync(pathOf(dataDir, sessionId, channel), 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

function serviceError(error: unknown, code: string, status?: number): boolean {
  return error instanceof ServiceError && error.code === code && (status === undefined || error.status === status);
}

function loopSection(session: Session): { status: string } {
  return session.view().loop as { status: string };
}

function inputStatus(session: Session, requestId: string): string {
  return (session.journal.records.get(`input:${requestId}`) as { status: string }).status;
}

test('create metadata: saved atomically, omitted stays absent, non-object refuses before persisting', t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state);
  const first = randomUUID();
  const session = server.createSession({ channel: 'gen', sessionId: first, principal: PRINCIPAL, metadata: { job: 'audit', n: 1 } });
  assert.deepEqual(session.view().metadata, { job: 'audit', n: 1 });
  // Atomic first save: session identity, owner and metadata are one batch.
  const saved = savedSessionRecord(dataDir, first);
  assert.deepEqual(saved.metadata, { job: 'audit', n: 1 });
  assert.equal(saved.sessionId, first);
  assert.deepEqual(saved.owner, PRINCIPAL);
  // Omission keeps the default: neither record nor view carries the key.
  const bare = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal('metadata' in bare.view(), false);
  assert.equal('metadata' in savedSessionRecord(dataDir, bare.sessionId), false);
  // Explicit undefined has the same shape as omission.
  const explicit = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL, metadata: undefined });
  assert.equal('metadata' in explicit.view(), false);
  // Explicit non-object: refused before anything persists — no file, no session.
  for (const bad of ['meta', [], 42, true]) {
    const missing = randomUUID();
    assert.throws(() => server.createSession({ channel: 'gen', sessionId: missing, principal: PRINCIPAL, metadata: bad }), error => serviceError(error, 'invalid-metadata', 400));
    assert.equal(existsSync(pathOf(dataDir, missing)), false);
  }
  // The same refusal on an existing session's idempotent retry appends nothing.
  const before = readFileSync(pathOf(dataDir, first));
  assert.throws(() => server.createSession({ channel: 'gen', sessionId: first, principal: PRINCIPAL, metadata: 'bad' }), error => serviceError(error, 'invalid-metadata'));
  assert.ok(readFileSync(pathOf(dataDir, first)).equals(before));
  return server.close();
});

test('idempotent create keeps the first-saved metadata, live and cold', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state);
  const sessionId = randomUUID();
  const first = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL, metadata: { v: 1 } });
  const before = readFileSync(pathOf(dataDir, sessionId));
  const again = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL, metadata: { v: 2 } });
  assert.equal(again, first);
  assert.deepEqual(again.view().metadata, { v: 1 });
  assert.ok(readFileSync(pathOf(dataDir, sessionId)).equals(before));
  // A cold reopen also returns the first-saved metadata; retries never overwrite.
  await server.close();
  const reopened = makeServer(dataDir, new FakeProtocol(), state);
  const cold = reopened.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL, metadata: { v: 3 } });
  assert.deepEqual(cold.view().metadata, { v: 1 });
  await reopened.close();
});

test('open refuses missing, torn and empty journals without creating anything', t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state);
  const sessionId = randomUUID();
  assert.throws(() => server.openSession({ channel: 'gen', sessionId, principal: PRINCIPAL }), error => serviceError(error, 'session-not-found', 404));
  assert.equal(existsSync(pathOf(dataDir, sessionId)), false);
  assert.equal(existsSync(join(dataDir, 'gen')), false);
  // A torn initial batch is not a session either; the tail repair leaves an
  // empty file and the half-written initialization record never surfaces.
  const torn = randomUUID();
  mkdirSync(join(dataDir, 'gen'), { recursive: true });
  const record = line({ version: 1, seq: 1, changes: [{ id: 'session', value: { sessionId: torn, channel: 'gen', kind: 'generation', createdAt: '2026-01-01T00:00:00Z' } }] });
  writeFileSync(pathOf(dataDir, torn), record.slice(0, Math.floor(record.length / 2)), 'utf8');
  assert.throws(() => server.openSession({ channel: 'gen', sessionId: torn, principal: PRINCIPAL }), error => serviceError(error, 'session-not-found'));
  assert.equal(readFileSync(pathOf(dataDir, torn), 'utf8'), '');
  // An existing but empty journal is no session, and nothing new is written.
  const empty = randomUUID();
  writeFileSync(pathOf(dataDir, empty), '', 'utf8');
  assert.throws(() => server.openSession({ channel: 'gen', sessionId: empty, principal: PRINCIPAL }), error => serviceError(error, 'session-not-found'));
  assert.equal(readFileSync(pathOf(dataDir, empty), 'utf8'), '');
  assert.throws(() => server.openSession({ channel: 'nope', sessionId: randomUUID(), principal: PRINCIPAL }), error => serviceError(error, 'unknown-channel'));
  assert.throws(() => server.openSession({ channel: 'gen', sessionId: 'not-a-uuid', principal: PRINCIPAL }), error => serviceError(error, 'invalid-session-id'));
  return server.close();
});

test('open never schedules: cold replay and pending recovery both stay idle', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const sessionId = randomUUID();
  const firstServer = makeServer(dataDir, new FakeProtocol({ text: 'answer' }), state);
  const session = firstServer.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { text: 'ANSWER' } });
  const seq = session.journal.seq;
  await firstServer.close();
  // Cold open replays the completed state without dispatching anything.
  const idleProtocol = new FakeProtocol({ text: 'must-not-run' });
  const reopened = makeServer(dataDir, idleProtocol, state);
  const opened = reopened.openSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.equal(opened.view().status, 'completed');
  assert.equal(idleProtocol.calls, 0);
  assert.equal(opened.journal.seq, seq);
  // A live handle repeated open returns the same object.
  assert.equal(reopened.openSession({ channel: 'gen', sessionId, principal: PRINCIPAL }), opened);
  await reopened.close();
  // A session holding unfinished work opens read-only; explicit recover settles.
  const interrupted = randomUUID();
  writeInterrupted(dataDir, interrupted);
  const pendingProtocol = new FakeProtocol({ text: 'must-not-run' });
  const pendingServer = makeServer(dataDir, pendingProtocol, state);
  const pending = pendingServer.openSession({ channel: 'gen', sessionId: interrupted, principal: PRINCIPAL });
  assert.equal(pending.view().status, 'accepted');
  assert.equal(pendingProtocol.calls, 0);
  assert.ok(pending.submissions.get('r1'));
  assert.equal(pending.recover(), true);
  assert.equal(pendingProtocol.calls, 0);
  assert.deepEqual(await pending.submissions.get('r1')?.wait(), { status: 'failed', code: 'result-unknown' });
  await pendingServer.close();
});

test('open authorization gates before existence, three states', t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state);
  const sessionId = randomUUID();
  server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  const missing = randomUUID();
  // Deny or unknown: known and unknown ids receive the same refusal.
  for (const [decision, code, status] of [[false, 'forbidden', 403], [null, 'authorization-unavailable', 503]] as const) {
    state.decisions.set('read', decision);
    try {
      for (const target of [sessionId, missing]) {
        assert.throws(() => server.openSession({ channel: 'gen', sessionId: target, principal: PRINCIPAL }), error => serviceError(error, code, status));
      }
    } finally {
      state.decisions.delete('read');
    }
  }
  assert.equal(existsSync(pathOf(dataDir, missing)), false);
  state.actions.length = 0;
  const opened = server.openSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.deepEqual(state.actions, ['read']);
  assert.equal(opened.sessionId, sessionId);
  return server.close();
});

test('list gates, sorts, projects metadata and stops revoked items', t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state);
  const a = randomUUID();
  const b = randomUUID();
  server.createSession({ channel: 'gen', sessionId: a, principal: PRINCIPAL, metadata: { name: 'a' } });
  server.createSession({ channel: 'gen', sessionId: b, principal: PRINCIPAL, metadata: { name: 'b' } });
  // The entry's three-state gate refuses before any listing.
  for (const [decision, code, status] of [[false, 'forbidden', 403], [null, 'authorization-unavailable', 503]] as const) {
    state.decisions.set('read', decision);
    try {
      assert.throws(() => server.listSessions({ channel: 'gen', principal: PRINCIPAL }), error => serviceError(error, code, status));
    } finally {
      state.decisions.delete('read');
    }
  }
  state.actions.length = 0;
  const listed = server.listSessions({ channel: 'gen', principal: PRINCIPAL });
  assert.deepEqual(listed.map(item => item.sessionId), [a, b].sort());
  const byId = new Map(listed.map(item => [item.sessionId, item]));
  assert.deepEqual(byId.get(a)?.metadata, { name: 'a' });
  assert.deepEqual(byId.get(b)?.metadata, { name: 'b' });
  assert.equal(byId.get(a)?.channel, 'gen');
  assert.equal(byId.get(a)?.kind, 'generation');
  assert.equal(byId.get(a)?.status, 'open');
  // One entry-level read, one recheck per delivered item.
  assert.deepEqual(state.actions, ['read', 'read', 'read']);
  // Revoked during enumeration: the restricted item stops being delivered,
  // the rest continue (the restricted item is still rechecked per item).
  state.deniedSessions.add(b);
  state.actions.length = 0;
  const restricted = server.listSessions({ channel: 'gen', principal: PRINCIPAL });
  assert.deepEqual(restricted.map(item => item.sessionId), [a]);
  assert.deepEqual(state.actions, ['read', 'read', 'read']);
  state.deniedSessions.delete(b);
  // Principal isolation: other principals' sessions stay unlisted.
  assert.deepEqual(server.listSessions({ channel: 'gen', principal: BOB }), []);
  const bobSession = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: BOB });
  assert.deepEqual(server.listSessions({ channel: 'gen', principal: BOB }).map(item => item.sessionId), [bobSession.sessionId]);
  assert.throws(() => server.listSessions({ channel: 'nope', principal: PRINCIPAL }), error => serviceError(error, 'unknown-channel'));
  return server.close();
});

test('list reads cold sessions without registering, scheduling or reviving', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const sessionId = randomUUID();
  const firstServer = makeServer(dataDir, new FakeProtocol({ text: 'answer' }), state);
  const session = firstServer.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL, metadata: { cold: true } });
  const submission = await session.submit('r1', 'hello');
  await submission.wait();
  await firstServer.close();
  const idleProtocol = new FakeProtocol({ text: 'must-not-run' });
  const server = makeServer(dataDir, idleProtocol, state);
  const listed = server.listSessions({ channel: 'gen', principal: PRINCIPAL });
  assert.equal(listed.length, 1);
  assert.equal(listed[0].sessionId, sessionId);
  assert.deepEqual(listed[0].metadata, { cold: true });
  assert.equal(listed[0].status, 'completed');
  assert.equal(idleProtocol.calls, 0);
  // Enumeration registers nothing: a pending cold session listed here is not
  // recovered by the server — its journal stays untouched.
  const interrupted = randomUUID();
  writeInterrupted(dataDir, interrupted);
  const afterPending = server.listSessions({ channel: 'gen', principal: PRINCIPAL });
  assert.deepEqual(afterPending.map(item => item.sessionId), [sessionId, interrupted].sort());
  assert.equal(journalLines(dataDir, interrupted).length, 2);
  server.recover();
  assert.equal(journalLines(dataDir, interrupted).length, 2);
  // An uninitialized orphan journal is not a session and is skipped.
  const orphan = randomUUID();
  mkdirSync(join(dataDir, 'gen'), { recursive: true });
  writeFileSync(pathOf(dataDir, orphan), line({ version: 1, seq: 1, changes: [{ id: 'input:x', value: { requestId: 'x', content: 'c', status: 'accepted' } }] }), 'utf8');
  const afterOrphan = server.listSessions({ channel: 'gen', principal: PRINCIPAL });
  assert.deepEqual(afterOrphan.map(item => item.sessionId), [sessionId, interrupted].sort());
  // A misplaced or corrupt journal is reported instead of silently hidden.
  const stray = randomUUID();
  writeFileSync(pathOf(dataDir, stray), 'not-json\n', 'utf8');
  assert.throws(() => server.listSessions({ channel: 'gen', principal: PRINCIPAL }), error => serviceError(error, 'corrupt-session'));
  return server.close();
});

test('delete permission: three states, then removal; missing objects cost no callback', t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state);
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  for (const [decision, code, status] of [[false, 'forbidden', 403], [null, 'authorization-unavailable', 503]] as const) {
    state.decisions.set('delete', decision);
    try {
      assert.throws(() => server.deleteSession({ channel: 'gen', sessionId }), error => serviceError(error, code, status));
    } finally {
      state.decisions.delete('delete');
    }
  }
  assert.equal(session.view().status, 'open');
  assert.ok(existsSync(pathOf(dataDir, sessionId)));
  state.actions.length = 0;
  server.deleteSession({ channel: 'gen', sessionId });
  assert.deepEqual(state.actions, ['delete']);
  assert.deepEqual(server.listSessions({ channel: 'gen', principal: PRINCIPAL }), []);
  assert.equal(existsSync(pathOf(dataDir, sessionId)), false);
  // A missing object is 404 with no delete callback at all: no bound principal
  // exists to check.
  state.actions.length = 0;
  assert.throws(() => server.deleteSession({ channel: 'gen', sessionId: randomUUID() }), error => serviceError(error, 'session-not-found', 404));
  assert.deepEqual(state.actions, []);
  assert.throws(() => server.deleteSession({ channel: 'nope', sessionId: randomUUID() }), error => serviceError(error, 'unknown-channel'));
  assert.throws(() => server.deleteSession({ channel: 'gen', sessionId: 'not-a-uuid' }), error => serviceError(error, 'invalid-session-id'));
  return server.close();
});

test('delete refuses busy work without implicit cancellation', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const protocol = new PendingProtocol();
  const server = makeServer(dataDir, protocol, state);
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  const handle = await session.submit('r1', 'hello');
  await protocol.started;
  assert.throws(() => server.deleteSession({ channel: 'gen', sessionId }), error => serviceError(error, 'session-busy', 409));
  // No implicit cancel: the in-flight call is undisturbed, no stop decision is
  // written, and the session stays visible.
  assert.equal(protocol.cancelled, false);
  assert.equal(session.journal.records.get('stop'), undefined);
  assert.deepEqual(server.listSessions({ channel: 'gen', principal: PRINCIPAL }).map(item => item.sessionId), [sessionId]);
  assert.equal(inputStatus(session, 'r1'), 'accepted');
  protocol.release();
  assert.deepEqual(await handle.wait(), { status: 'completed', output: { text: 'LATE' } });
  // The committed terminal is closed; the local driver still settles through
  // the same busy criterion delete reads.
  await session.whenIdle();
  server.deleteSession({ channel: 'gen', sessionId });
  assert.equal(existsSync(pathOf(dataDir, sessionId)), false);
  await server.close();
  // A queued input keeps the session busy just the same.
  const queuedDir = tempDir(t);
  const queuedState = makeState();
  const chatProtocol = new PendingProtocol();
  const chatServer = makeServer(queuedDir, chatProtocol, queuedState, 'chat');
  const chatId = randomUUID();
  const chat = chatServer.createSession({ channel: 'chat', sessionId: chatId, principal: PRINCIPAL });
  const owner = await chat.submit('o1', 'q');
  await chatProtocol.started;
  await chat.submit('q1', 'hint');
  assert.equal(inputStatus(chat, 'q1'), 'queued');
  assert.throws(() => chatServer.deleteSession({ channel: 'chat', sessionId: chatId }), error => serviceError(error, 'session-busy'));
  assert.equal(inputStatus(chat, 'q1'), 'queued');
  chatProtocol.release();
  assert.equal((await owner.wait()).status, 'completed');
  assert.equal((await chat.submissions.get('q1')?.wait())?.status, 'completed');
  await chat.whenIdle();
  chatServer.deleteSession({ channel: 'chat', sessionId: chatId });
  assert.equal(existsSync(pathOf(queuedDir, chatId, 'chat')), false);
  await chatServer.close();
});

test('a waiting loop schedule blocks delete until explicitly stopped', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state, 'tick');
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'tick', sessionId, principal: PRINCIPAL });
  const handle = await session.submit('r1', 'daily');
  assert.deepEqual(await handle.wait(), { status: 'completed', output: { done: true } });
  await session.whenIdle();
  // A loop waiting for its next point still holds future triggers: busy, and
  // the schedule is not implicitly stopped.
  assert.equal(loopSection(session).status, 'waiting');
  assert.throws(() => server.deleteSession({ channel: 'tick', sessionId }), error => serviceError(error, 'session-busy', 409));
  assert.ok(existsSync(pathOf(dataDir, sessionId, 'tick')));
  // An explicit cancel (session scope by default) stops the future triggers;
  // the quiescent stopped loop is then deletable.
  await session.cancel();
  assert.equal(loopSection(session).status, 'stopped');
  server.deleteSession({ channel: 'tick', sessionId });
  assert.equal(existsSync(pathOf(dataDir, sessionId, 'tick')), false);
  return server.close();
});

test('quiescent delete clears journal and artifacts; nothing revives; same-id rebuild is fresh', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol({ text: 'x'.repeat(20000) }), state);
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL, metadata: { keep: false } });
  const handle = await session.submit('r1', 'hello');
  assert.deepEqual(await handle.wait(), { status: 'completed', output: { text: 'X'.repeat(20000) } });
  await session.whenIdle();
  const artifacts = join(dataDir, 'gen', `${sessionId}.artifacts`);
  assert.ok(existsSync(artifacts));
  server.deleteSession({ channel: 'gen', sessionId });
  assert.equal(existsSync(pathOf(dataDir, sessionId)), false);
  assert.equal(existsSync(artifacts), false);
  assert.deepEqual(server.listSessions({ channel: 'gen', principal: PRINCIPAL }), []);
  assert.throws(() => server.openSession({ channel: 'gen', sessionId, principal: PRINCIPAL }), error => serviceError(error, 'session-not-found'));
  // recover does not revive: the registry has no such object, no file returns.
  server.recover();
  assert.equal(existsSync(pathOf(dataDir, sessionId)), false);
  assert.deepEqual(server.listSessions({ channel: 'gen', principal: PRINCIPAL }), []);
  // An explicit same-id create builds a genuinely new session object.
  const fresh = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL, metadata: { fresh: true } });
  assert.equal(fresh.journal.seq, 1);
  assert.deepEqual(fresh.view().metadata, { fresh: true });
  assert.equal(fresh.view().status, 'open');
  assert.equal(fresh.findInput('r1'), null);
  assert.ok(existsSync(pathOf(dataDir, sessionId)));
  return server.close();
});

test('interrupted cleanup does not revive; repeat delete finishes it and 404s', t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state);
  const sessionId = randomUUID();
  server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  // Interrupted file cleanup: the visible set already lost the session, the
  // tombstone is committed, and the leftover is no longer valid.
  const blockedUnlink = t.mock.method(fs, 'unlinkSync', () => {
    throw new Error('busy');
  });
  syncBuiltinESMExports();
  assert.throws(() => server.deleteSession({ channel: 'gen', sessionId }), error => serviceError(error, 'storage-failed', 503));
  const lines = journalLines(dataDir, sessionId);
  assert.ok(lines.at(-1)?.changes.some(change => change.id === 'deleted'));
  assert.throws(() => server.openSession({ channel: 'gen', sessionId, principal: PRINCIPAL }), error => serviceError(error, 'session-not-found'));
  assert.ok(existsSync(pathOf(dataDir, sessionId))); // open is read-only, it does not clean up
  assert.deepEqual(server.listSessions({ channel: 'gen', principal: PRINCIPAL }), []);
  server.recover();
  assert.ok(existsSync(pathOf(dataDir, sessionId)));
  // A repeated delete finishes the leftover's cleanup, then reports 404.
  blockedUnlink.mock.restore();
  syncBuiltinESMExports();
  assert.throws(() => server.deleteSession({ channel: 'gen', sessionId }), error => serviceError(error, 'session-not-found'));
  assert.equal(existsSync(pathOf(dataDir, sessionId)), false);
  // A same-id create finishes the cleanup first, then builds a fresh object
  // without the tombstone.
  const fresh = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.equal(fresh.journal.seq, 1);
  assert.equal(fresh.journal.records.has('deleted'), false);
  assert.equal(fresh.view().status, 'open');
  assert.deepEqual(server.listSessions({ channel: 'gen', principal: PRINCIPAL }).map(item => item.sessionId), [sessionId]);
  return server.close();
});
