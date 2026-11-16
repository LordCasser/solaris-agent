/** T6 片 5「rewind 同代发布」。

    `timeline.fork` 在四记录批次提交前请求强制发布。幂等 replay 不置位、不提交、不发布。
    发布失败不改变 rewind 成功。manifest 前沿只是物化边界，current/分支仍来自日志。

    interactive 与 workflow 的打开期仍走 dense：重开会读历史正文。本文件验收的是
    rewind 批次进入同一代前沿，冷开公开读与删掉索引后的 dense 逐值相同。闭合正文
    不进入生成文件；删掉它之后 workflow 冷开仍按 dense 失败，不改读路径资格。 */

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineInteractiveChannel, ServiceError } from '../src/index.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { checkedTimeline } from '../src/records/timeline.js';
import { Journal } from '../src/storage/journal.js';
import {
  classifySource, foldRowsLatest, indexDirectoryFor, observeSource, parseGeneration, stateDigestOfRecords,
} from '../src/storage/journalIndex.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import { CHANNEL, OPERATION_ID, rewindServer } from './fixtures/rewind-publication-child.js';

const BIG = 'Z'.repeat(9_000);
const fixtureEntry = join(dirname(fileURLToPath(import.meta.url)), 'fixtures', 'rewind-publication-child.js');

type FastPrefix = {
  frontierSeq: number;
  latest: Map<string, number>;
  lines: Map<number, unknown>;
  recordValues: Map<string, unknown>;
};
type JournalLine = { seq: number; changes: { id: string; value: Record<string, unknown> }[] };
type ManifestShape = { frontier: { seq: number }; verification: { stateDigest: string }; index: { generation: string } };

const fastOf = (session: Session): FastPrefix | null => (session.journal as unknown as { fast: FastPrefix | null }).fast;

class CutProtocol implements ProviderProtocol {
  calls = 0;
  async *stream(): AsyncGenerator<{ type: 'result'; text: string; stop: 'stop' }> {
    this.calls += 1;
    yield { type: 'result', text: this.calls === 1 ? 'small-cut' : `${BIG}-${this.calls}`, stop: 'stop' };
  }
}

function journalPath(dataDir: string, sessionId: string): string {
  return join(dataDir, CHANNEL, `${sessionId}.jsonl`);
}

function linesOf(path: string): JournalLine[] {
  return readFileSync(path, 'utf8').trimEnd().split('\n').filter(line => line !== '').map(line => JSON.parse(line) as JournalLine);
}

function manifestOf(path: string): ManifestShape {
  return JSON.parse(readFileSync(join(indexDirectoryFor(path), 'manifest.json'), 'utf8')) as ManifestShape;
}

function generationRows(path: string): ReturnType<typeof parseGeneration> {
  const manifest = manifestOf(path);
  return parseGeneration(readFileSync(join(indexDirectoryFor(path), 'g', `${manifest.index.generation}.idx`)));
}

function isCode(error: unknown, code: string, status: number): boolean {
  assert.ok(error instanceof ServiceError, `expected ServiceError, got ${String(error)}`);
  assert.equal(error.code, code);
  assert.equal(error.status, status);
  assert.equal(error.message, code);
  return true;
}

function corrupt(error: unknown): boolean {
  return error instanceof ServiceError && error.code === 'corrupt-session' && error.status === 503;
}

async function complete(session: Session): Promise<void> {
  assert.deepEqual(await (await session.submit('A', 'body')).wait(), { status: 'completed', output: 'done' });
  await session.whenIdle();
}

function volume(t: TestContext): { dataDir: string; sessionId: string; path: string; servers: AgentServer[] } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-rewind-publication-'));
  const sessionId = randomUUID();
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close().catch(() => undefined);
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { dataDir, sessionId, path: journalPath(dataDir, sessionId), servers };
}

function openNew(space: { dataDir: string; sessionId: string; servers: AgentServer[] }, protocol: ProviderProtocol = { stream(): AsyncIterable<never> { throw new Error('cold open must not stream'); } }): Session {
  const server = rewindServer(space.dataDir, protocol);
  space.servers.push(server);
  return server.openSession({ channel: CHANNEL, sessionId: space.sessionId, principal: PRINCIPAL }) as Session;
}

async function completed(space: { dataDir: string; sessionId: string; servers: AgentServer[] }): Promise<Session> {
  const server = rewindServer(space.dataDir, new CutProtocol());
  space.servers.push(server);
  const session = server.createSession({ channel: CHANNEL, sessionId: space.sessionId, principal: PRINCIPAL }) as Session;
  await complete(session);
  return session;
}

function checkpointRewind(session: Session, operationId: string) {
  const page = session.safePoints();
  assert.ok(page.branch !== null);
  const point = page.items.find(item => item.kind === 'workflow-checkpoint');
  assert.ok(point !== undefined, 'the cut checkpoint must exist');
  const receipt = session.rewind({ operationId, pointId: point.pointId, expectedHead: page.branch });
  return { page, point, receipt };
}

/** Branch, current and receipt records plus the two public pages the cold open must match. */
function capture(session: Session): string {
  const keys = [...session.journal.records.keys()].filter(id => id.startsWith('branch:') || id.startsWith('rewind:') || id === 'current').sort();
  return JSON.stringify({
    records: keys.map(id => [id, session.journal.records.get(id)]),
    safePoints: session.safePoints({ limit: 50 }),
    listInputs: session.listInputs({ limit: 50 }),
  });
}

function assertSameGeneration(path: string, session: Session, operationId: string, branchId: string): void {
  const manifest = manifestOf(path);
  const rows = generationRows(path);
  const rewindSeq = linesOf(path).find(line => line.changes.some(change => change.id === `rewind:${operationId}`))?.seq;
  assert.equal(typeof rewindSeq, 'number');
  assert.ok(manifest.frontier.seq >= rewindSeq!, 'the manifest frontier moves past the rewind batch');
  const row = rows.find(candidate => candidate.seq === rewindSeq);
  assert.ok(row !== undefined, 'the rewind batch is a generation row');
  for (const id of [`rewind:${operationId}`, `branch:${branchId}`, 'current']) {
    assert.equal(typeof row!.ids[id], 'string', `${id} is in the generation row`);
  }
  assert.equal(Object.keys(row!.ids).filter(id => id.startsWith('branch:')).length, 2, 'old and new branch share the row');
  assert.equal(rows.some(candidate => candidate.seq <= manifest.frontier.seq && Object.keys(candidate.ids).some(id => id.startsWith('node:')) && candidate.seq === rewindSeq), false);
  assert.equal(foldRowsLatest(rows, manifest.frontier.seq), manifest.verification.stateDigest);
  assert.equal(stateDigestOfRecords(session.journal.records), manifest.verification.stateDigest);
  assert.equal(fastOf(session), null, 'workflow reopen stays on the dense consumer path');
  assert.equal((session.journal.records.get('current') as { branchId: string }).branchId, branchId);
  assert.equal((session.journal.records.get(`rewind:${operationId}`) as { operationId: string }).operationId, operationId);
  assert.equal((session.journal.records.get(`branch:${branchId}`) as { branchId: string }).branchId, branchId);
}

test('a rewind batch is published into the same generation and a cold open matches dense', async t => {
  const space = volume(t);
  const live = await completed(space);
  const before = linesOf(space.path).length;
  const { receipt } = checkpointRewind(live, 'cut');
  const committed = linesOf(space.path);
  assert.equal(committed.length, before + 1, 'one persistent commit');
  assert.deepEqual(committed.at(-1)?.changes.map(change => change.id.split(':')[0]), ['branch', 'branch', 'current', 'rewind']);
  assert.equal(manifestOf(space.path).frontier.seq, live.journal.seq, 'the rewind batch itself crosses the frontier');
  const branch = live.journal.records.get(`branch:${receipt.branch.branchId}`) as { head: string; createdSeq: number };
  const node = live.journal.records.get(`node:${branch.head}`) as { seq: number };
  assert.ok(branch.createdSeq > node.seq, 'empty B keeps the cut node and is created later');
  await space.servers[0]!.close();

  const cold = openNew(space);
  assertSameGeneration(space.path, cold, 'cut', receipt.branch.branchId);
  const published = capture(cold);
  await space.servers.at(-1)!.close();
  rmSync(indexDirectoryFor(space.path), { recursive: true, force: true });
  const dense = openNew(space);
  assert.equal(fastOf(dense), null, 'deleting the sidecar is the dense oracle');
  assert.equal(capture(dense), published, 'safePoints and listInputs match the dense open');
});

test('empty branch B shares A\'s head and does not take ownership of A\'s points', async t => {
  const space = volume(t);
  const live = await completed(space);
  const current = checkedTimeline(live.journal.records).current;
  assert.ok(current !== null);
  live.journal.append([{ id: 'point:shared-head', value: { pointId: 'shared-head', nodeId: current.head, kind: 'workflow-checkpoint' } }]);
  const expected = live.safePoints().branch;
  assert.ok(expected !== null);
  const receipt = live.rewind({ operationId: 'share', pointId: 'shared-head', expectedHead: expected });
  assert.equal(receipt.branch.head, current.head, 'B starts at A\'s head');
  const stored = live.journal.records.get(`branch:${receipt.branch.branchId}`) as { head: string; baseHead: string; createdSeq: number; frozen?: boolean };
  const headNode = live.journal.records.get(`node:${current.head}`) as { seq: number };
  assert.equal(stored.head, current.head);
  assert.ok(stored.createdSeq > headNode.seq);
  assert.equal(stored.frozen, undefined, 'the new branch is live');
  const frozen = live.journal.records.get(`branch:${expected.branchId}`) as { frozen?: boolean; head: string };
  assert.equal(frozen.frozen, true);
  assert.equal(frozen.head, current.head, 'A keeps the shared head');
  for (const item of live.safePoints().items) {
    assert.notEqual(item.branchId, receipt.branch.branchId, 'empty B is not merged into point ownership');
  }
  await space.servers[0]!.close();
  const cold = openNew(space);
  assertSameGeneration(space.path, cold, 'share', receipt.branch.branchId);
  const published = capture(cold);
  await space.servers.at(-1)!.close();
  rmSync(indexDirectoryFor(space.path), { recursive: true, force: true });
  const dense = openNew(space);
  assert.equal(capture(dense), published);
});

test('cold-open replay returns the original receipt, writes nothing, and keeps the conflict codes', async t => {
  const space = volume(t);
  const live = await completed(space);
  const expected = live.safePoints().branch;
  assert.ok(expected !== null);
  const point = live.safePoints().items.find(item => item.kind === 'workflow-checkpoint');
  assert.ok(point !== undefined);
  const call = { operationId: 'op1', pointId: point.pointId, expectedHead: expected };
  const first = live.rewind(call);
  assert.equal(first.created, true);
  await space.servers[0]!.close();

  const cold = openNew(space);
  cold.journal.append([{ id: 'note:unpublished', value: { n: 1 } }]);
  const frontier = manifestOf(space.path).frontier.seq;
  const bytes = statSync(space.path).size;
  const replayed = cold.rewind(call);
  assert.equal(replayed.created, false);
  assert.deepEqual([replayed.branch, replayed.from, replayed.commitSeq, replayed.pointId], [first.branch, first.from, first.commitSeq, first.pointId]);
  assert.equal(statSync(space.path).size, bytes, 'replay does not append');
  assert.equal(manifestOf(space.path).frontier.seq, frontier, 'replay does not publish the unpublished tail');
  assert.throws(() => cold.rewind({ ...call, pointId: 'missing-point' }), (error: unknown) => isCode(error, 'rewind-id-conflict', 409));
  assert.throws(() => cold.rewind({ operationId: 'op2', pointId: point.pointId, expectedHead: expected }), (error: unknown) => isCode(error, 'stale-branch', 409));
  assert.equal(statSync(space.path).size, bytes, 'conflict and stale refusal write nothing');
  cold.journal.append([{ id: 'input:busy', value: { requestId: 'busy', status: 'accepted' } }]);
  const afterBusyAppend = statSync(space.path).size;
  assert.throws(
    () => cold.rewind({ operationId: 'op3', pointId: point.pointId, expectedHead: cold.safePoints().branch! }),
    (error: unknown) => isCode(error, 'rewind-busy', 409),
  );
  assert.equal(statSync(space.path).size, afterBusyAppend, 'rewind-busy writes nothing');
});

test('a publication failure leaves the committed rewind in place', async t => {
  const space = volume(t);
  const live = await completed(space);
  await space.servers[0]!.close();
  const cold = openNew(space);
  const before = readFileSync(join(indexDirectoryFor(space.path), 'manifest.json'));
  const rows = linesOf(space.path).length;
  const seam = Journal.prototype as unknown as Record<string, (this: Journal, ...args: never[]) => void>;
  const writeGeneration = seam.writeGenerationArtifact;
  seam.writeGenerationArtifact = function failIndex(): void {
    throw new Error('index write failed');
  };
  try {
    const { receipt } = checkpointRewind(cold, 'kept');
    assert.equal(receipt.created, true);
    assert.equal(linesOf(space.path).length, rows + 1);
    assert.deepEqual(readFileSync(join(indexDirectoryFor(space.path), 'manifest.json')), before, 'the failed publication keeps the old manifest');
    assert.equal(cold.journal.records.get(`rewind:${receipt.operationId}`) !== undefined, true);
  } finally {
    seam.writeGenerationArtifact = writeGeneration;
  }
});

test('the rewind generation does not store the discarded A4 body, and workflow open stays dense', async t => {
  const space = volume(t);
  const live = await completed(space);
  const { receipt } = checkpointRewind(live, 'cut');
  await space.servers[0]!.close();
  const body = linesOf(space.path).flatMap(line => line.changes.flatMap(change => {
    const descriptor = change.value.resultBody as { artifactRef?: string; bytes?: number } | undefined;
    return descriptor?.artifactRef !== undefined && (descriptor.bytes ?? 0) > 8192
      ? [{ seq: line.seq, name: `${descriptor.artifactRef}.json`, bytes: descriptor.bytes ?? 0 }]
      : [];
  }));
  assert.equal(body.length, 1, 'A4 externalized one body');
  const a4 = body[0]!;
  assert.ok(a4.seq < receipt.commitSeq, 'the skipped response is not the rewind batch');
  const generation = readFileSync(join(indexDirectoryFor(space.path), 'g', `${manifestOf(space.path).index.generation}.idx`));
  assert.equal(generation.includes(Buffer.from('Z'.repeat(64))), false, 'the generation file does not carry the A4 body');
  const cold = openNew(space);
  assertSameGeneration(space.path, cold, 'cut', receipt.branch.branchId);
  const listed = JSON.stringify(cold.listInputs({ limit: 50 }));
  assert.equal(listed.includes(a4.name.slice(0, 64)), false, 'B\'s input page does not cite the discarded artifact');
  await space.servers.at(-1)!.close();
  rmSync(join(dirname(space.path), `${space.sessionId}.artifacts`, a4.name));
  const server = rewindServer(space.dataDir);
  space.servers.push(server);
  assert.throws(
    () => server.openSession({ channel: CHANNEL, sessionId: space.sessionId, principal: PRINCIPAL }),
    corrupt,
    'workflow open still replays historical bodies; a missing closed artifact stays corrupt-session',
  );
  assert.ok(manifestOf(space.path).frontier.seq >= receipt.commitSeq, 'the frontier still covers the rewind batch');
});

test('interactive rewind publishes in-generation and cold open stays dense', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-rewind-publication-interactive-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const sessionId = randomUUID();
  const path = join(dataDir, 'talk', `${sessionId}.jsonl`);
  const protocol: ProviderProtocol = { async *stream() { yield { type: 'result' as const, text: 'ans', stop: 'stop' as const }; } };
  const build = (arm: ProviderProtocol): AgentServer => createAgentServer({
    dataDir,
    channels: [defineInteractiveChannel({ name: 'talk', version: '1', model: 'prov/text', instructions: 'Talk.', sampling: { maxOutputTokens: 64 }, tools: [] })],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: arm,
  }) as AgentServer;
  const first = build(protocol);
  try {
    const session = first.createSession({ channel: 'talk', sessionId, principal: PRINCIPAL }) as Session;
    assert.equal((await (await session.submit('r1', 'hello')).wait()).status, 'completed');
    await session.whenIdle();
    const page = session.safePoints();
    assert.ok(page.branch !== null);
    const point = page.items.at(-1);
    assert.ok(point !== undefined);
    const receipt = session.rewind({ operationId: 'op', pointId: point.pointId, expectedHead: page.branch });
    assert.equal(receipt.created, true);
    assert.equal(manifestOf(path).frontier.seq, session.journal.seq);
    const row = generationRows(path).find(candidate => candidate.seq === receipt.commitSeq);
    assert.equal(row?.ids[`rewind:${receipt.operationId}`] !== undefined, true);
  } finally {
    await first.close();
  }
  const second = build({ stream(): AsyncIterable<never> { throw new Error('cold open must not stream'); } });
  t.after(() => second.close());
  const cold = second.openSession({ channel: 'talk', sessionId, principal: PRINCIPAL }) as Session;
  assert.equal(fastOf(cold), null, 'interactive reopen stays dense');
  const stored = cold.journal.records.get('rewind:op') as { pointId: string; expectedHead: { branchId: string; head: string } };
  const replayed = cold.rewind({ operationId: 'op', pointId: stored.pointId, expectedHead: stored.expectedHead });
  assert.equal(replayed.created, false);
});

async function crashChild(t: TestContext, dataDir: string, sessionId: string, crashPoint: string): Promise<void> {
  const child = spawn(process.execPath, [fixtureEntry, dataDir, sessionId, crashPoint], {
    env: { ...process.env, SOLARIS_REWIND_PUBLICATION_CHILD: '1' },
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  t.after(() => { child.kill('SIGKILL'); });
  const exit = await new Promise<{ code: number | null; signal: string | null }>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('rewind publication child never crashed')), 30_000);
    child.on('exit', (code, signal) => { clearTimeout(timer); resolve({ code, signal }); });
    child.on('error', error => { clearTimeout(timer); reject(error); });
  });
  assert.equal(exit.signal, 'SIGKILL', `child must die by SIGKILL, got code=${String(exit.code)} signal=${String(exit.signal)}`);
}

test('kill after the rewind fsync and before the rename replays the receipt once from the tail', async t => {
  const space = volume(t);
  await completed(space);
  await space.servers[0]!.close();
  const oldManifest = readFileSync(join(indexDirectoryFor(space.path), 'manifest.json'));
  const base = linesOf(space.path).length;
  await crashChild(t, space.dataDir, space.sessionId, 'journal-fsynced');
  assert.deepEqual(readFileSync(join(indexDirectoryFor(space.path), 'manifest.json')), oldManifest);
  assert.equal(linesOf(space.path).length, base + 1);
  const verdict = classifySource(space.path, observeSource(space.path).stat, { verifyIndex: true, statSignals: true });
  assert.equal(verdict.kind, 'accept');
  assert.equal(verdict.kind === 'accept' && verdict.tailCandidate, true);
  const cold = openNew(space);
  assert.equal(fastOf(cold), null, 'the old manifest does not switch workflow open onto hydrate');
  const bytes = statSync(space.path).size;
  const point = cold.safePoints().items.find(item => item.kind === 'workflow-checkpoint');
  const expected = linesOf(space.path).flatMap(line => line.changes.filter(change => change.id === `rewind:${OPERATION_ID}`).map(change => change.value));
  assert.equal(expected.length, 1);
  const replayed = cold.rewind({ operationId: OPERATION_ID, pointId: point!.pointId, expectedHead: (expected[0] as { expectedHead: { branchId: string; head: string } }).expectedHead });
  assert.equal(replayed.created, false);
  assert.equal(statSync(space.path).size, bytes);
  assert.equal(linesOf(space.path).filter(line => line.changes.some(change => change.id === `rewind:${OPERATION_ID}`)).length, 1);
});

test('kill after the rewind manifest rename keeps the receipt on the new frontier', async t => {
  const space = volume(t);
  await completed(space);
  await space.servers[0]!.close();
  const oldManifest = readFileSync(join(indexDirectoryFor(space.path), 'manifest.json'));
  await crashChild(t, space.dataDir, space.sessionId, 'manifest-renamed');
  assert.notDeepEqual(readFileSync(join(indexDirectoryFor(space.path), 'manifest.json')), oldManifest);
  assert.equal(manifestOf(space.path).frontier.seq, linesOf(space.path).length);
  const cold = openNew(space);
  assertSameGeneration(space.path, cold, OPERATION_ID, (cold.journal.records.get('current') as { branchId: string }).branchId);
  const bytes = statSync(space.path).size;
  const stored = cold.journal.records.get(`rewind:${OPERATION_ID}`) as { pointId: string; expectedHead: { branchId: string; head: string } };
  const replayed = cold.rewind({ operationId: OPERATION_ID, pointId: stored.pointId, expectedHead: stored.expectedHead });
  assert.equal(replayed.created, false);
  assert.equal(statSync(space.path).size, bytes, 'the renamed frontier does not re-execute the rewind');
  assert.equal(linesOf(space.path).filter(line => line.changes.some(change => change.id === `rewind:${OPERATION_ID}`)).length, 1);
});
