/** D2-TS: turn records are keyed by their own turn id, and messages name that turn.

    Contract (05-conversations §5.1.1, D2 hybrid ruling): one turn may carry
    several submissions and one submission binds at most one turn, so the turn
    identity can never be the input's id. A turn is keyed `turn:<turnId>` —
    fixed when the turn is created — and keeps the input that opened it as a
    `requestId` field. Messages carry the same `turnId`, so every public page
    entry answers which turn produced it (session-service §messages).

    Every case drives the real entry point and reads committed journal facts or
    the public projection; nothing here inspects in-memory state. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { FakeProtocol, makeInteractiveServer, makeServer, PendingProtocol, PRINCIPAL, ScriptProtocol } from './fakes.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

type Harness = { server: AgentServer; dataDir: string; session: Session };

/** Register the shared cleanup: close every server, then drop its volume. */
function cleanup(t: TestContext, dataDir: string): AgentServer[] {
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return servers;
}

function start(t: TestContext, protocol: ScriptProtocol | PendingProtocol = new ScriptProtocol()): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-turn-keys-'));
  const servers = cleanup(t, dataDir);
  const server = makeInteractiveServer(dataDir, protocol);
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  return { server, dataDir, session };
}

function journalLines(dataDir: string, sessionId: string): JournalLine[] {
  const text = readFileSync(join(dataDir, 'chat', `${sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

/** Every committed change under one exact journal id, in commit order. */
function values(lines: JournalLine[], id: string): Record<string, unknown>[] {
  return lines.flatMap(line => line.changes).filter(change => change.id === id).map(change => change.value);
}

/** The distinct journal ids under one prefix, in first-commit order.

    A record is committed more than once (a turn is created and later settled
    under the same id), so a key list is a set of identities, not of changes. */
function ids(lines: JournalLine[], prefix: string): string[] {
  return [...new Set(lines.flatMap(line => line.changes).map(change => change.id).filter(id => id.startsWith(prefix)))];
}

/** The one turn id one input was bound to, read from its committed input record. */
function turnIdOf(lines: JournalLine[], requestId: string): string {
  const input = values(lines, `input:${requestId}`).at(-1);
  assert.ok(input !== undefined, `input ${requestId} must be committed`);
  const turnId = input.turnId;
  assert.equal(typeof turnId, 'string', `input ${requestId} must be bound to a turn`);
  return turnId as string;
}

test('a turn record is keyed by its own turn id and replays that way cold', async t => {
  const { dataDir, session, server } = start(t);
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'echo:hello' });

  const lines = journalLines(dataDir, session.sessionId);
  const turnId = turnIdOf(lines, 'r1');
  // The key is the turn's own identity, never the input that opened it: a
  // requestId-keyed turn would break the day two inputs share one turn.
  assert.deepEqual(ids(lines, 'turn:'), [`turn:${turnId}`]);
  assert.deepEqual(values(lines, `turn:r1`), []);
  const turn = values(lines, `turn:${turnId}`).at(-1) as Record<string, unknown>;
  assert.equal(turn.turnId, turnId, 'the record body repeats the id its key carries');
  assert.equal(turn.requestId, 'r1', 'the opening input stays a field of the turn');
  assert.equal(turn.status, 'completed');

  // A cold replay rebuilds the same turn under the same key: the record is the
  // fact, the key is its identity, and nothing is derived from a request id.
  await server.close();
  const reopened = makeInteractiveServer(dataDir, new ScriptProtocol());
  t.after(() => reopened.close());
  const restored = reopened.createSession({ channel: 'chat', sessionId: session.sessionId, principal: PRINCIPAL });
  assert.equal(restored.view().status, 'completed');
  assert.deepEqual(restored.messages().messages.map(item => item.turnId), [turnId, turnId]);
});

test('two turns of one conversation never collide on a key', async t => {
  const protocol = new ScriptProtocol({ answer: content => `answer:${content}` });
  const { dataDir, session } = start(t, protocol);
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'answer:hello' });
  assert.deepEqual(await (await session.submit('r2', 'again')).wait(), { status: 'completed', output: 'answer:again' });

  const lines = journalLines(dataDir, session.sessionId);
  const first = turnIdOf(lines, 'r1');
  const second = turnIdOf(lines, 'r2');
  assert.notEqual(first, second, 'each turn carries its own identity');
  assert.deepEqual(ids(lines, 'turn:').sort(), [`turn:${first}`, `turn:${second}`].sort());
  // Each record keeps the input that opened it, and the two keys stay distinct
  // even though both turns live in the same conversation history.
  assert.equal((values(lines, `turn:${first}`).at(-1) as Record<string, unknown>).requestId, 'r1');
  assert.equal((values(lines, `turn:${second}`).at(-1) as Record<string, unknown>).requestId, 'r2');
  // Two commits per turn: the creation and its terminal, both under the one
  // key that turn owns — never a second turn's record.
  assert.deepEqual(values(lines, `turn:${first}`).map(turn => turn.status), ['running', 'completed']);
  assert.deepEqual(values(lines, `turn:${second}`).map(turn => turn.status), ['running', 'completed']);
});

test('every public message page entry carries its index and its turn id', async t => {
  const protocol = new ScriptProtocol({ answer: content => `answer:${content}` });
  const { dataDir, session } = start(t, protocol);
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'answer:hello' });
  assert.deepEqual(await (await session.submit('r2', 'again')).wait(), { status: 'completed', output: 'answer:again' });

  const lines = journalLines(dataDir, session.sessionId);
  const first = turnIdOf(lines, 'r1');
  const second = turnIdOf(lines, 'r2');
  const page = session.messages();
  // session-service §messages: each entry carries a physical index and the
  // turn it belongs to, so a reader never has to infer ownership.
  assert.deepEqual(page.messages.map(item => [item.index, item.role, item.turnId]), [
    [1, 'user', first],
    [2, 'assistant', first],
    [3, 'user', second],
    [4, 'assistant', second],
  ]);
  for (const item of page.messages) {
    assert.equal(typeof item.index, 'number');
    assert.equal(typeof item.turnId, 'string');
  }
  // The private initialization prefix predates every turn, so it names none —
  // and it stays out of the public page either way.
  assert.deepEqual(values(lines, 'message:0').map(message => message.turnId), [undefined]);
  assert.equal(page.messages.some(item => item.index === 0), false);
});

test('a cancelled turn settles once, on the turn record only', async t => {
  const protocol = new PendingProtocol({ swallowCancel: true });
  const { dataDir, session } = start(t, protocol);
  const submission = await session.submit('r1', 'hello');
  await protocol.started.promise;
  await session.submit('r2', 'again');
  assert.deepEqual(await session.cancel(), { status: 'cancelled' });

  const lines = journalLines(dataDir, session.sessionId);
  const turnId = turnIdOf(lines, 'r1');
  // The terminal belongs to the turn: its record reaches `cancelled` exactly
  // once, and the input keeps only its delivery state plus the binding.
  assert.deepEqual(values(lines, `turn:${turnId}`).map(turn => turn.status), ['running', 'cancelled']);
  const included = values(lines, 'input:r1').at(-1) as Record<string, unknown>;
  assert.equal(included.status, 'included');
  assert.equal(included.turnId, turnId);
  assert.equal(included.code, undefined, 'the input does not restate the turn terminal');
  // The queued input never bound a turn and is discarded without a record.
  const queued = values(lines, 'input:r2').at(-1) as Record<string, unknown>;
  assert.equal(queued.status, 'discarded');
  assert.equal(queued.turnId, undefined, 'a discarded input never bound a turn');
  assert.deepEqual(ids(lines, 'turn:'), [`turn:${turnId}`]);

  protocol.release();
  await submission.join(1_000);
  // A late result cannot append a second terminal or a second turn key.
  const after = journalLines(dataDir, session.sessionId);
  assert.deepEqual(values(after, `turn:${turnId}`).map(turn => turn.status), ['running', 'cancelled']);
  assert.deepEqual(ids(after, 'turn:'), [`turn:${turnId}`]);
});

test('an interrupted turn is recovered once and stays keyed by its turn id', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-turn-keys-'));
  const servers = cleanup(t, dataDir);
  const sessionId = randomUUID();
  const pending = new PendingProtocol();
  const first = makeInteractiveServer(dataDir, pending);
  servers.push(first);
  const session = first.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  await session.submit('r1', 'hello');
  await pending.started.promise;
  await session.submit('r2', 'again');
  await first.close();

  const before = journalLines(dataDir, sessionId);
  const turnId = turnIdOf(before, 'r1');
  assert.deepEqual(values(before, `turn:${turnId}`).map(turn => turn.status), ['running']);
  const reopened = makeInteractiveServer(dataDir, new ScriptProtocol());
  servers.push(reopened);
  const restored = reopened.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(restored.view().status, 'running');
  // Recovery addresses the restored turn by its own id, not by the input that
  // opened it, and writes exactly one terminal under the same key.
  assert.equal(restored.recover(), true);
  const after = journalLines(dataDir, sessionId);
  assert.deepEqual(values(after, `turn:${turnId}`).map(turn => turn.status), ['running', 'failed']);
  assert.equal((values(after, `turn:${turnId}`).at(-1) as Record<string, unknown>).code, 'result-unknown');
  assert.deepEqual(ids(after, 'turn:'), [`turn:${turnId}`]);
  assert.equal(restored.recover(), false, 'a settled turn is never finalized twice');
});

test('a generation session has no turn and its messages page stays refused', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-turn-keys-'));
  const servers = cleanup(t, dataDir);
  const server = makeServer(dataDir, new FakeProtocol({ text: 'answer' }));
  servers.push(server);
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'answer' });
  // A generation input is its own checkpoint: it never opens a turn, so no
  // `turn:` record exists and no message page is published for it.
  const lines = (() => {
    const text = readFileSync(join(dataDir, 'gen', `${session.sessionId}.jsonl`), 'utf8');
    return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  })();
  assert.deepEqual(ids(lines, 'turn:'), []);
  assert.deepEqual((values(lines, 'input:r1').at(-1) as Record<string, unknown>).turnId, undefined);
  assert.throws(() => session.messages(), (error: unknown) => {
    assert.ok(error instanceof Error);
    assert.equal((error as { code?: string }).code, 'unsupported-capability');
    return true;
  });
});