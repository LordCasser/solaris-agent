/** Recovery tests: replay idempotency, interrupted finalize, corruption, volume lock. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { ServiceError } from '../src/index.js';
import { FakeProtocol, makeServer, PRINCIPAL } from './fakes.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

function tempDir(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-recovery-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

function journalPath(dataDir: string, sessionId: string): string {
  return join(dataDir, 'gen', `${sessionId}.jsonl`);
}

function line(record: unknown): string {
  return `${JSON.stringify(record)}\n`;
}

function sessionLine(sessionId: string): string {
  const value = { sessionId, channel: 'gen', kind: 'generation', createdAt: '2026-01-01T00:00:00Z' };
  return line({ version: 1, seq: 1, changes: [{ id: 'session', value }] });
}

function inputLine(seq: number, requestId: string, value: unknown): string {
  return line({ version: 1, seq, changes: [{ id: `input:${requestId}`, value }] });
}

function writeJournal(dataDir: string, sessionId: string, text: string): void {
  mkdirSync(join(dataDir, 'gen'), { recursive: true });
  writeFileSync(journalPath(dataDir, sessionId), text, 'utf8');
}

function journalRecords(dataDir: string, sessionId: string): JournalLine[] {
  const text = readFileSync(journalPath(dataDir, sessionId), 'utf8');
  return text.trimEnd().split('\n').map(record => JSON.parse(record) as JournalLine);
}

test('completed input survives restart without rerun', async t => {
  const dataDir = tempDir(t);
  const sessionId = randomUUID();
  const firstProtocol = new FakeProtocol({ text: 'answer' });
  const upper = (text: string) => ({ text: text.toUpperCase() });
  const first = makeServer(dataDir, firstProtocol, upper);
  const session = first.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { text: 'ANSWER' } });
  await first.close();
  const secondProtocol = new FakeProtocol({ text: 'other' });
  const reopened = makeServer(dataDir, secondProtocol, upper);
  const restored = reopened.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.equal(restored.view().status, 'completed');
  const again = await restored.submit('r1', 'hello');
  assert.deepEqual(await again.wait(), { status: 'completed', output: { text: 'ANSWER' } });
  assert.equal(firstProtocol.calls, 1);
  assert.equal(secondProtocol.calls, 0);
  await reopened.close();
});

test('interrupted input fails on recover', async t => {
  const dataDir = tempDir(t);
  const sessionId = randomUUID();
  const accepted = { requestId: 'r1', content: 'hello', status: 'accepted', acceptedAt: '2026-01-01T00:00:01Z' };
  writeJournal(dataDir, sessionId, sessionLine(sessionId) + inputLine(2, 'r1', accepted));
  const server = makeServer(dataDir, new FakeProtocol());
  const session = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.equal(session.view().status, 'accepted');
  const submission = await session.submit('r1', 'hello');
  server.recover();
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'result-unknown' });
  assert.equal(session.view().status, 'failed');
  const records = journalRecords(dataDir, sessionId);
  assert.deepEqual(records.map(record => record.seq), [1, 2, 3]);
  const terminal = records[2].changes[0].value;
  assert.equal(terminal.status, 'failed');
  assert.equal(terminal.code, 'result-unknown');
  server.recover();
  assert.equal(session.view().status, 'failed');
  await server.close();
});

test('incomplete tail line is truncated on reopen', async t => {
  const dataDir = tempDir(t);
  const sessionId = randomUUID();
  const completed = {
    requestId: 'r1',
    content: 'hello',
    status: 'completed',
    output: { text: 'ANSWER' },
    completedAt: '2026-01-01T00:00:02Z',
  };
  const complete = sessionLine(sessionId) + inputLine(2, 'r1', completed);
  const torn = '{"version":1,"seq":3,"chang';
  writeJournal(dataDir, sessionId, complete + torn);
  const server = makeServer(dataDir, new FakeProtocol());
  const session = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.equal(session.view().status, 'completed');
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { text: 'ANSWER' } });
  const repaired = readFileSync(journalPath(dataDir, sessionId), 'utf8');
  assert.ok(repaired.startsWith(complete));
  assert.equal(repaired.includes(torn), false);
  assert.equal(repaired.trimEnd().split('\n').length, 2);
  await server.close();
});

test('mid-file corruption is rejected without repair', async t => {
  const dataDir = tempDir(t);
  const sessionId = randomUUID();
  const completed = {
    requestId: 'r1',
    content: 'hello',
    status: 'completed',
    output: { text: 'ANSWER' },
    completedAt: '2026-01-01T00:00:02Z',
  };
  const complete = sessionLine(sessionId) + '{"broken":\n' + inputLine(3, 'r1', completed);
  writeJournal(dataDir, sessionId, complete);
  const server = makeServer(dataDir, new FakeProtocol());
  assert.throws(() => server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'corrupt-session');
    assert.equal(error.status, 503);
    return true;
  });
  assert.equal(readFileSync(journalPath(dataDir, sessionId), 'utf8'), complete);
  await server.close();
});

test('second server on same volume is rejected', async t => {
  const dataDir = tempDir(t);
  const first = makeServer(dataDir, new FakeProtocol());
  assert.throws(() => makeServer(dataDir, new FakeProtocol()), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'volume-already-open');
    assert.equal(error.status, 409);
    assert.deepEqual(error.details, { constraint: 'storage-owner' });
    return true;
  });
  await first.close();
  const third = makeServer(dataDir, new FakeProtocol());
  await third.close();
});
