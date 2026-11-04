/** interruptAndSend admission rejection at the real Journal boundary.

    This deliberately uses the Journal's size limit rather than replacing an
    internal mirror with a throwing test seam: the observable guarantee here
    is that a refused append creates neither a durable fact nor a live handle. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { ServiceError } from '../src/index.js';
import type { Session } from '../src/session/session.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import { makeInteractiveServer, PRINCIPAL, ScriptProtocol } from './fakes.js';

type JournalLine = { changes: { id: string; value: Record<string, unknown> }[] };

/** Await one operation within a fixed bound, so a broken stop path cannot hang the suite. */
function bounded<T>(waiting: Promise<T>, label: string, timeoutMs = 2_000): Promise<T> {
  const result = Promise.withResolvers<T>();
  const handle = setTimeout(() => result.reject(new Error(`${label} did not settle in ${timeoutMs} ms`)), timeoutMs);
  void waiting.then(result.resolve, result.reject);
  return result.promise.finally(() => clearTimeout(handle));
}

function journalLines(path: string): JournalLine[] {
  return readFileSync(path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

function values(lines: readonly JournalLine[], id: string): Record<string, unknown>[] {
  return lines.flatMap(line => line.changes).filter(change => change.id === id).map(change => change.value);
}

function isCode(error: unknown, code: string): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  return true;
}

test('an oversized interruptAndSend batch registers no handle and stops no turn', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-interrupt-admission-'));
  const protocol = new ScriptProtocol({ holdFirst: true });
  const server = makeInteractiveServer(dataDir, protocol);
  t.after(async () => {
    protocol.release();
    try {
      await server.close();
    } finally {
      rmSync(dataDir, { recursive: true, force: true });
    }
  });

  const session: Session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const active = await session.submit('r1', 'question-1');
  await bounded(protocol.started.promise, 'first turn start');

  const path = join(dataDir, 'chat', `${session.sessionId}.jsonl`);
  const before = readFileSync(path);
  const handles = session.submissions.size;
  await assert.rejects(
    session.interruptAndSend('oversized', 'x'.repeat(MAX_RECORD_BYTES + 1)),
    (error: unknown) => isCode(error, 'record-too-large'),
  );

  assert.equal(session.submissions.size, handles, 'append refusal must not register a new handle');
  assert.equal(session.submissions.has('oversized'), false);
  assert.deepEqual(readFileSync(path), before, 'append refusal must leave the journal byte-identical');

  const lines = journalLines(path);
  assert.deepEqual(values(lines, 'input:oversized'), [], 'the refused input has no durable fact');
  assert.deepEqual(values(lines, 'stop'), [], 'the refused combined call has no stop decision');
  const turnId = values(lines, 'input:r1').at(-1)?.turnId;
  assert.equal(typeof turnId, 'string');
  assert.equal(values(lines, `turn:${turnId as string}`).at(-1)?.status, 'running', 'the old turn remains open');

  protocol.release();
  assert.deepEqual(await bounded(active.wait(), 'active turn'), { status: 'completed', output: 'echo:question-1' });
});
