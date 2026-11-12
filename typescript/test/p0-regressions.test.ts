/** P0 persistence-invariant regressions: lock lifetime, faulted journal,
tail repair, and session registry ownership. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync, writeSync } from 'node:fs';
import { spawn } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { ServiceError, createAgentServer, defineGenerationChannel } from '../src/index.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { VolumeLock } from '../src/storage/lock.js';
import { FakeProtocol, PROVIDER, makeServer, PRINCIPAL } from './fakes.js';

const BOB = { namespace: 'test', id: 'bob' };

function tempDir(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-p0-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

function line(record: unknown): string {
  return `${JSON.stringify(record)}\n`;
}

function sessionLine(sessionId: string, channel = 'gen', owner: unknown = PRINCIPAL): string {
  const value = { sessionId, channel, kind: 'generation', owner, createdAt: '2026-01-01T00:00:00Z' };
  return line({ version: 1, seq: 1, changes: [{ id: 'session', value }] });
}

function inputLine(seq: number, requestId: string, value: unknown): string {
  return line({ version: 1, seq, changes: [{ id: `input:${requestId}`, value }] });
}

/** Assemble one server exposing two generation channels. */
function makeTwoChannelServer(dataDir: string): AgentServer {
  const readOutput = (text: string) => ({ text: text.toUpperCase() });
  const first = defineGenerationChannel({
    name: 'gen',
    version: '1',
    model: 'prov/text',
    instructions: 'Answer briefly.',
    sampling: { maxOutputTokens: 256 },
    readOutput,
  });
  const second = defineGenerationChannel({
    name: 'gen2',
    version: '1',
    model: 'prov/text',
    instructions: 'Answer again.',
    sampling: { maxOutputTokens: 256 },
    readOutput,
  });
  return createAgentServer({
    dataDir,
    channels: [first, second],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new FakeProtocol(),
  }) as AgentServer;
}

// The lock is one open SQLite BEGIN EXCLUSIVE transaction: the OS releases it
// when the owning process dies, so the invariants are mutual exclusion while
// the owner lives, refusal after close-based rejection, and re-acquisition
// after both a graceful close and a SIGKILL.
test('a: volume lock is exclusive until close, then re-acquirable', async t => {
  const dataDir = tempDir(t);
  const first = makeServer(dataDir, new FakeProtocol());
  assert.throws(() => new VolumeLock(dataDir), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'volume-already-open');
    assert.equal(error.status, 409);
    return true;
  });
  await first.close();
  assert.throws(() => first.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'server-closed');
    assert.equal(error.status, 503);
    return true;
  });
  const second = makeServer(dataDir, new FakeProtocol());
  await second.close();
});

test('a: a SIGKILLed owner releases the volume lock', async t => {
  const dataDir = tempDir(t);
  const child = spawn(process.execPath, [join('dist/test/fixtures/lock-child.js'), dataDir], {
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  t.after(() => child.kill('SIGKILL'));
  let output = '';
  const locked = new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('child never locked')), 10_000);
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (chunk: string) => {
      output += chunk;
      if (output.includes('locked')) {
        clearTimeout(timer);
        resolve();
      }
    });
    child.on('error', error => {
      clearTimeout(timer);
      reject(error);
    });
  });
  await locked;
  // While the owner lives, another process is refused on the same volume.
  assert.throws(() => new VolumeLock(dataDir), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'volume-already-open');
    return true;
  });
  child.kill('SIGKILL');
  const exited = new Promise<void>(resolve => child.on('exit', () => resolve()));
  await exited;
  assert.equal(child.exitCode, null);
  assert.equal(child.signalCode, 'SIGKILL');
  // The crashed owner's transaction ended with the process: re-acquiring the
  // same volume must succeed without removing any file by hand.
  const lock = new VolumeLock(dataDir);
  lock.close();
});

test('b: closed server rejects createSession', async t => {
  const dataDir = tempDir(t);
  const server = makeServer(dataDir, new FakeProtocol());
  await server.close();
  assert.throws(() => server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'server-closed');
    assert.equal(error.status, 503);
    return true;
  });
});

test('c: journal write failure poisons the journal', async t => {
  const dataDir = tempDir(t);
  const server = makeServer(dataDir, new FakeProtocol());
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const journal = session.journal;
  const sizeBefore = statSync(journal.path).size;
  // Fail the first write only; later writes delegate to the real handle, so a
  // journal without the faulted invariant would silently keep appending.
  const seam = journal as unknown as { handle: number; writeAll: (handle: number, buffer: Buffer) => void };
  const handle = seam.handle;
  let failures = 1;
  seam.writeAll = (_fd: number, buffer: Buffer) => {
    if (failures > 0) {
      failures -= 1;
      throw new Error('no space left on device');
    }
    let offset = 0;
    while (offset < buffer.length) offset += writeSync(handle, buffer, offset);
  };
  await assert.rejects(session.submit('r1', 'hello'), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'storage-failed');
    assert.equal(error.status, 503);
    return true;
  });
  assert.equal(journal.seq, 1);
  assert.throws(() => journal.append([{ id: 'attempt:r1', value: { note: 'later' } }]), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'storage-failed');
    return true;
  });
  assert.equal(statSync(journal.path).size, sizeBefore);
  await server.close();
});

test('d: completed tail without newline is repaired and kept', async t => {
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
  mkdirSync(join(dataDir, 'gen'), { recursive: true });
  writeFileSync(join(dataDir, 'gen', `${sessionId}.jsonl`), complete.slice(0, -1), 'utf8');
  const protocol = new FakeProtocol({ text: 'other' });
  const server = makeServer(dataDir, protocol);
  const session = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { text: 'ANSWER' } });
  assert.equal(protocol.calls, 0);
  const repaired = readFileSync(join(dataDir, 'gen', `${sessionId}.jsonl`), 'utf8');
  assert.equal(repaired, complete);
  assert.ok(repaired.endsWith('\n'));
  await server.close();
});

test('e: registry is channel scoped', async t => {
  const dataDir = tempDir(t);
  const server = makeTwoChannelServer(dataDir);
  const sessionId = randomUUID();
  const genSession = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  const other = server.createSession({ channel: 'gen2', sessionId, principal: PRINCIPAL });
  assert.notEqual(other, genSession);
  assert.equal(other.channel.name, 'gen2');
  assert.equal(existsSync(join(dataDir, 'gen2', `${sessionId}.jsonl`)), true);
  await server.close();
});

test('e: misplaced channel record is corrupt', async t => {
  const dataDir = tempDir(t);
  const sessionId = randomUUID();
  mkdirSync(join(dataDir, 'gen2'), { recursive: true });
  writeFileSync(join(dataDir, 'gen2', `${sessionId}.jsonl`), sessionLine(sessionId, 'gen'), 'utf8');
  const server = makeTwoChannelServer(dataDir);
  assert.throws(() => server.createSession({ channel: 'gen2', sessionId, principal: PRINCIPAL }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'corrupt-session');
    assert.equal(error.status, 503);
    return true;
  });
  await server.close();
});

test('e: other principal cannot reopen a session', async t => {
  const dataDir = tempDir(t);
  const sessionId = randomUUID();
  const server = makeServer(dataDir, new FakeProtocol());
  server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.throws(() => server.createSession({ channel: 'gen', sessionId, principal: BOB }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'forbidden');
    assert.equal(error.status, 403);
    return true;
  });
  await server.close();
  const reopened = makeServer(dataDir, new FakeProtocol());
  assert.throws(() => reopened.createSession({ channel: 'gen', sessionId, principal: BOB }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'forbidden');
    assert.equal(error.status, 403);
    return true;
  });
  const same = reopened.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.equal(same.view().status, 'open');
  await reopened.close();
});
