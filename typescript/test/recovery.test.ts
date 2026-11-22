/** Recovery tests: replay idempotency, interrupted finalize, corruption, volume lock. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { ServiceError, defineTool } from '../src/index.js';
import type { ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { FakeProtocol, makeServer, makeToolsServer, PRINCIPAL } from './fakes.js';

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

test('cold reopen reauthorizes a committed p1 page without rerunning its producer', async t => {
  const dataDir = tempDir(t);
  const sessionId = randomUUID();
  const text = 'R'.repeat(20_000);
  let executions = 0;
  let formats = 0;
  let allow = true;
  const work = defineTool({
    name: 'work', description: 'Work.', parameters: { type: 'object' }, sources: ['vault'],
    execute: () => { executions += 1; return text; },
    toModel: () => { formats += 1; return text; },
  });
  let stage = 0;
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest) {
    const receipt = [...request.payload.messages].reverse().find(message => message.role === 'tool' && message.content.includes('[truncated model text'));
    if (stage === 0) {
      stage = 1;
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'w', name: 'work', arguments: '{}' }] };
      return;
    }
    if (stage === 1) {
      const marker = /read_artifact\((\{.*\})\)$/.exec(receipt?.content ?? '');
      assert.ok(marker);
      stage = 2;
      const args = JSON.parse(marker[1]) as { artifactRef: string };
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'p', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: args.artifactRef, offset: 0, limit: 64 }) }] };
      return;
    }
    yield { type: 'result', text: 'done', stop: 'stop' };
  } };
  const authorize = (access: { action: string; sources?: readonly string[] }): boolean => {
    if (!allow && access.action === 'read' && access.sources?.includes('vault')) return false;
    return true;
  };
  const first = makeToolsServer(dataDir, protocol, { tools: [work], channelTools: ['work'], authorize });
  const session = first.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  assert.equal(executions, 1);
  assert.equal(formats, 1);
  await first.close();
  let coldCalls = 0;
  const coldProtocol: ProviderProtocol = { async *stream() { coldCalls += 1; yield { type: 'result', text: 'nope', stop: 'stop' }; } };
  const second = makeToolsServer(dataDir, coldProtocol, { tools: [work], channelTools: ['work'], authorize });
  const restored = second.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  const page = restored.messages().messages.find(message => message.name === 'read_artifact' && message.isError !== true);
  assert.ok(page);
  const body = JSON.parse(page.content) as { artifactRef: string; text: string };
  assert.equal(body.artifactRef.startsWith('p1.'), true);
  assert.ok(body.text.includes('R'));
  assert.equal(executions, 1);
  assert.equal(formats, 1);
  assert.equal(coldCalls, 0);
  allow = false;
  assert.throws(() => restored.messages(), (error: unknown) => error instanceof ServiceError && error.code === 'forbidden');
  assert.throws(() => restored.toolFacts({ requestId: 'r1', conversationId: 'main' }), (error: unknown) => error instanceof ServiceError && error.code === 'forbidden');
  assert.deepEqual(await (await restored.submit('r2', 'again')).wait(), { status: 'failed', code: 'forbidden' });
  assert.equal(coldCalls, 0);
  assert.equal(executions, 1);
  assert.equal(formats, 1);
  await second.close();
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
