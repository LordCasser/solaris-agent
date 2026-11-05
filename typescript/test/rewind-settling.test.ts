/** S3 rewind waits for an accepted turn's local driver to settle. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { defineTool, ServiceError } from '../src/index.js';
import { makeToolsServer, PRINCIPAL, ScriptedProtocol } from './fakes.js';

const HOLD_SCHEMA = { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] };
const WAIT_MS = 5_000;

type JournalLine = { changes: { id: string; value: Record<string, unknown> }[] };

/** Bound a gate wait so a broken stop cannot leave this test hanging. */
async function bounded<T>(promise: Promise<T>, label: string): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_resolve, reject) => {
        timer = setTimeout(() => reject(new Error(`timed out waiting for ${label}`)), WAIT_MS);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

function isCode(error: unknown, code: string, status: number): boolean {
  assert.ok(error instanceof ServiceError, `${String(error)} is a service error`);
  assert.equal(error.code, code);
  assert.equal(error.status, status);
  return true;
}

function persisted(dataDir: string, sessionId: string): { path: string; bytes: string; lines: JournalLine[] } {
  const path = join(dataDir, 'chat', `${sessionId}.jsonl`);
  const bytes = readFileSync(path, 'utf8');
  return { path, bytes, lines: bytes.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine) };
}

function latest(lines: JournalLine[], id: string): Record<string, unknown> | undefined {
  return lines.flatMap(line => line.changes).filter(change => change.id === id).at(-1)?.value;
}

test('rewind stays busy until a cancelled safe-tool driver finishes its late commit', async t => {
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const completed: string[] = [];
  const safeTool = defineTool({
    name: 'hold',
    description: 'Hold one safe tool result behind a test gate.',
    parameters: HOLD_SCHEMA,
    replay: 'safe',
    execute: async () => {
      started.resolve();
      await release.promise;
      completed.push('late-tool-returned');
      return { source: 'late-tool-result' };
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'hold-call', name: 'hold', arguments: '{"query":"wait"}' }] },
  ]);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-rewind-settling-'));
  const server = makeToolsServer(dataDir, protocol, { tools: [safeTool], channelTools: ['hold'] });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  t.after(async () => {
    release.resolve();
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });

  const submission = await session.submit('A', 'hold this tool result');
  await bounded(started.promise, 'safe tool start');
  const root = session.safePoints().items[0];
  assert.ok(root !== undefined, 'interactive create publishes its root point');
  const originalBranch = session.safePoints().branch;
  assert.ok(originalBranch !== null, 'interactive create selects the original branch');

  const cancellation = session.cancel();
  let cancellationSettled = false;
  void cancellation.then(() => { cancellationSettled = true; }, () => { cancellationSettled = true; });
  await Promise.resolve();

  const stopped = persisted(dataDir, session.sessionId);
  assert.deepEqual(latest(stopped.lines, 'turn:' + (latest(stopped.lines, 'input:A')?.turnId as string))?.status, 'cancelled');
  assert.equal(cancellationSettled, false, 'cancel has committed its stop but still joins the local driver');
  const oldPoints = session.safePoints();
  assert.ok(oldPoints.items.some(point => point.pointId === root.pointId), 'a busy session keeps its persisted root point visible');
  assert.ok(oldPoints.branch !== null, 'the stopped session still exposes its current branch snapshot');

  assert.throws(
    () => session.rewind({ operationId: 'before-safe-settle', pointId: root.pointId, expectedHead: oldPoints.branch! }),
    (error: unknown) => isCode(error, 'rewind-busy', 409),
  );
  assert.equal(persisted(dataDir, session.sessionId).bytes, stopped.bytes, 'busy refusal leaves every persisted byte unchanged');
  assert.deepEqual(session.safePoints().branch, oldPoints.branch, 'busy refusal leaves current unchanged');

  release.resolve();
  assert.deepEqual(await bounded(cancellation, 'cancel completion'), { status: 'cancelled' });
  await bounded(session.whenIdle(), 'whenIdle after cancel');
  assert.deepEqual(await bounded(submission.wait(), 'cancelled submission result'), { status: 'cancelled' });
  assert.deepEqual(completed, ['late-tool-returned'], 'the held safe tool actually finishes after cancellation');

  const settledA = session.safePoints();
  assert.ok(settledA.branch !== null);
  assert.equal(settledA.branch.branchId, originalBranch.branchId, 'late business facts remain on A before the switch');
  const receipt = session.rewind({ operationId: 'after-safe-settle', pointId: root.pointId, expectedHead: settledA.branch });
  assert.equal(receipt.created, true);
  const frozenA = session.journal.records.get(`branch:${originalBranch.branchId}`) as Record<string, unknown>;
  assert.equal(frozenA.frozen, true);
  const aMessages = session.messages({ branchId: originalBranch.branchId }).messages;
  const lateReceipt = aMessages.find(message => message.role === 'tool' && message.name === 'hold');
  assert.ok(lateReceipt !== undefined, 'frozen A retains the completed safe-tool receipt');
  assert.equal(lateReceipt.isError, true, 'cancellation preserves an unconfirmed tool outcome as a receipt');
  assert.match(lateReceipt.content, /^result-unknown:/);
  const call = [...session.journal.records].find(([id]) => id.startsWith('call:'))?.[1] as Record<string, unknown> | undefined;
  assert.equal(call?.status, 'failed', 'the attempted safe call remains a durable fact');
  assert.equal((call?.error as Record<string, unknown> | undefined)?.code, 'result-unknown');
  assert.deepEqual(aMessages.map(message => message.role), ['user', 'assistant', 'tool'], 'A keeps the user, declaration and receipt in order');
  const orderedIndexes = aMessages.map(message => message.index);
  assert.deepEqual(orderedIndexes, [...orderedIndexes].sort((left, right) => left - right), 'A keeps its original message write order');
  const bMessages = session.messages({ branchId: receipt.branch.branchId }).messages;
  assert.equal(bMessages.some(message => message.role === 'tool' && message.name === 'hold'), false, 'B excludes A\'s late tool receipt');
});
