/** T6 片 3「发布但不切读路径」：journal 写路径记录偏移、发布派生索引与 manifest，
    `open` 读取路径仍走现有 dense 重放，公开读逐字节相同。

    触发依据 docs/reviews/t6-cold-open-probe-results-2026-11-16.md（并列绝对门）。
    行为规范：grok 指南 §5.1/5.2/5.3（生成文件布局、manifest 绑四样、源状态判定表、
    发布协议）与 sol 指南 §6/§7；冲突处按 docs/reviews/t6-dual-review-synthesis-2026-11-14.md
    §2（D1 容器语言内自由——本实现取不可变生成文件 + 小 manifest；D3 不写 inode、
    stat 只作失配信号、命中必验前沿行 digest）。

    必验不变量：
    1. 有无索引公开读逐字节相同；
    2. canonical → index → manifest 顺序，rename 两侧崩溃语义（真实子进程 kill）；
    3. 源状态判定表每行有测试，废弃一律整体回退 dense；
    4. 尾部上界 ≤1MiB+1 批，片 5 钩子无视阈值；
    5. 一次 load 内索引源只观察一次（plain、尾修、同 server 二次 open、close/reopen）；
    6. append 使 manifest stateDigest 失配可检出，新发布重新对齐；
    7. 单批 1MiB、fsync/faulted/尾修规则零改动（由既有全套 journal 测试与本文件共同覆盖）。 */

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import {
  chmodSync, existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync,
  unlinkSync, utimesSync, writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { ServiceError } from '../src/errors/serviceError.js';
import type { Session } from '../src/session/session.js';
import { Journal } from '../src/storage/journal.js';
import type { Change } from '../src/storage/journal.js';
import {
  classifySource, indexDirectoryFor, observeSource, stateDigestOfRecords,
  PUBLISH_PENDING_BYTES,
} from '../src/storage/journalIndex.js';
import type { SourceVerdict } from '../src/storage/journalIndex.js';
import { PRINCIPAL, ScriptedProtocol } from './fakes.js';
import { CHANNEL, publicationServer, REQUEST_ID } from './fixtures/journal-publication-child.js';

const fixtureEntry = join(dirname(fileURLToPath(import.meta.url)), 'fixtures', 'journal-publication-child.js');

type ManifestShape = {
  indexVersion: number;
  session: Record<string, unknown>;
  frontier: Record<string, unknown>;
  index: Record<string, unknown>;
  verification: Record<string, unknown>;
};

function volume(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-journal-publication-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

/** A journal path with a channel-shaped parent directory: the manifest binds
    the parent directory name as the channel. */
function publishedPath(t: TestContext, batches: readonly Change[][]): string {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-journal-publication-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const path = join(directory, 'ch', 'sess.jsonl');
  const journal = new Journal(path);
  try {
    for (const batch of batches) journal.append(batch);
  } finally {
    journal.close();
  }
  return path;
}

const twoBatches: Change[][] = [
  [{ id: 'a', value: { n: 1 } }],
  [{ id: 'b', value: { ok: true, nested: { list: [1, 2, 'x'] } } }],
];

function manifestPathOf(journalPath: string): string {
  return join(indexDirectoryFor(journalPath), 'manifest.json');
}

function readManifest(journalPath: string): ManifestShape {
  return JSON.parse(readFileSync(manifestPathOf(journalPath), 'utf8')) as ManifestShape;
}

function writeManifest(journalPath: string, manifest: ManifestShape): void {
  writeFileSync(manifestPathOf(journalPath), JSON.stringify(manifest));
}

function classifyFull(journalPath: string, options: { loggedChannel?: string | null } = {}): SourceVerdict {
  return classifySource(journalPath, observeSource(journalPath).stat, { verifyIndex: true, statSignals: true, loggedChannel: options.loggedChannel });
}

function generationDirectory(journalPath: string): string {
  return join(indexDirectoryFor(journalPath), 'g');
}

function sha256Of(bytes: Buffer): string {
  return createHash('sha256').update(bytes).digest('hex');
}

function journalLines(journalPath: string): { seq: number; changes: { id: string }[] }[] {
  return readFileSync(journalPath, 'utf8').trimEnd().split('\n').filter(line => line !== '').map(line => JSON.parse(line) as { seq: number; changes: { id: string }[] });
}

function commitCountOf(journalPath: string, id: string): number {
  return journalLines(journalPath).filter(line => line.changes.some(change => change.id === id)).length;
}

/** Serialize every public read the invariant names. Same code, same bytes. */
function capture(journal: Journal, session: Session): string {
  return JSON.stringify({
    snapshot: [...journal.snapshot()],
    versions: journal.versions('input:r1'),
    listInputs: session.listInputs({ limit: 50 }),
    messages: session.messages({ limit: 50 }),
    safePoints: session.safePoints({ limit: 50 }),
    view: session.view(),
  });
}

/** The same-requestId retry may return the original receipt or refuse; either
    way the journal decides, and the assertions below read the journal. */
function retrySubmit(session: Session): void {
  try {
    void session.submit(REQUEST_ID, 'go').catch(() => undefined);
  } catch { /* the original input decides */ }
}

/** One crashed child run: assemble, arm the forced publication, submit, die. */
async function crashChild(t: TestContext, dataDir: string, sessionId: string, crashPoint: string): Promise<void> {
  const child = spawn(process.execPath, [fixtureEntry, dataDir, sessionId, crashPoint], {
    env: { ...process.env, SOLARIS_PUBLICATION_CHILD: '1' },
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  t.after(() => { child.kill('SIGKILL'); });
  const exit = await new Promise<{ code: number | null; signal: string | null }>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('publication child never crashed')), 30_000);
    child.on('exit', (code, signal) => { clearTimeout(timer); resolve({ code, signal }); });
    child.on('error', error => { clearTimeout(timer); reject(error); });
  });
  assert.equal(exit.signal, 'SIGKILL', `child must die by SIGKILL, got code=${String(exit.code)} signal=${String(exit.signal)}`);
}

/** Phase A of a crash test: a cleanly closed session whose manifest is on disk. */
async function publishBase(dataDir: string, sessionId: string): Promise<void> {
  const server = publicationServer(dataDir);
  const session = server.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
  for (let n = 1; n <= 3; n += 1) session.journal.append([{ id: `note:filler-${n}`, value: { n } }]);
  await server.close();
}

test('a publication covers canonical → index → manifest with one referenced generation', t => {
  const path = publishedPath(t, twoBatches);
  const manifest = readManifest(path);
  // The manifest binds the session identity derived from the location.
  assert.equal(manifest.session.channel, 'ch');
  assert.equal(manifest.session.sessionId, 'sess');
  assert.equal(typeof manifest.session.initializationCommitDigest, 'string');
  // The frontier is the published prefix; nothing transient is left behind.
  assert.equal(manifest.frontier.seq, 2);
  assert.equal(existsSync(join(indexDirectoryFor(path), 'manifest.json.tmp')), false);
  assert.deepEqual(readdirSync(generationDirectory(path)), [`${manifest.index.generation}.idx`]);
  // The generation is content-addressed and holds one row per batch through the frontier.
  const generationBytes = readFileSync(join(generationDirectory(path), `${manifest.index.generation}.idx`));
  assert.equal(manifest.index.sha256, sha256Of(generationBytes));
  assert.equal(manifest.index.bytes, generationBytes.length);
  const rows = generationBytes.toString('utf8').trimEnd().split('\n').map(line => JSON.parse(line) as { seq: number; ids: Record<string, string> });
  assert.deepEqual(rows.map(row => row.seq), [1, 2]);
  assert.deepEqual(Object.keys(rows[1]!.ids), ['b']);
  assert.equal(manifest.verification.family, 'journal-dense-v1');
  // The published fold equals the dense replay's own fold.
  const reopened = new Journal(path);
  try {
    assert.equal(stateDigestOfRecords(reopened.records), manifest.verification.stateDigest);
  } finally {
    reopened.close();
  }
  assert.equal(journalLines(path).length, 2);
});

test('public reads are byte-identical with, against a corrupt, and without a manifest', async t => {
  const dataDir = volume(t);
  const sessionId = randomUUID();
  const first = publicationServer(dataDir, new ScriptedProtocol([{ text: 'first answer' }, { text: 'second answer' }]));
  const writer = first.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
  assert.deepEqual(await (await writer.submit('r1', 'hello')).wait(), { status: 'completed', output: 'first answer' });
  assert.deepEqual(await (await writer.submit('r2', 'again')).wait(), { status: 'completed', output: 'second answer' });
  const journalPath = writer.journal.path;
  const canonicalBytes = readFileSync(journalPath);
  await first.close();

  // Every capture below is a cold open of the same canonical bytes. The first
  // one happens with the manifest the clean close published.
  const open = async (): Promise<string> => {
    const server = publicationServer(dataDir, new ScriptedProtocol([]));
    try {
      const session = server.openSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
      return capture(session.journal, session);
    } finally {
      await server.close();
    }
  };
  const withManifest = await open();

  // A corrupt manifest is discarded as a whole: dense, never partial authority.
  writeFileSync(manifestPathOf(journalPath), '}{ broken');
  const corrupt = await open();
  assert.equal(corrupt, withManifest);

  // Without any sidecar the reads are still unchanged.
  rmSync(indexDirectoryFor(journalPath), { recursive: true, force: true });
  const withoutIndex = await open();
  assert.equal(withoutIndex, withManifest);
  assert.deepEqual(readFileSync(journalPath), canonicalBytes);
});

test('normal advancement keeps the unpublished tail within 1MiB plus one batch', t => {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-journal-publication-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const path = join(directory, 'ch', 'sess.jsonl');
  const journal = new Journal(path);
  try {
    const padding = 'p'.repeat(3072);
    let batch129 = 0;
    let batch130 = 0;
    for (let n = 1; n <= 130; n += 1) {
      const line = JSON.stringify({ version: 1, seq: n, changes: [{ id: `note:f${n}`, value: { pad: padding } }] });
      if (n === 129) batch129 = Buffer.byteLength(line, 'utf8') + 1;
      if (n === 130) batch130 = Buffer.byteLength(line, 'utf8') + 1;
      journal.append([{ id: `note:f${n}`, value: { pad: padding } }]);
    }
    // 128 batches crossed the threshold inside append 128; two batches remain.
    const manifest = readManifest(path);
    assert.equal(journal.seq, 130);
    assert.equal(manifest.frontier.seq, 128);
    const pending = statSync(path).size - (manifest.frontier.offset as number);
    assert.equal(pending, batch129 + batch130);
    assert.ok(pending <= PUBLISH_PENDING_BYTES + batch130, 'unpublished tail must stay within the threshold plus one batch');
    assert.equal(existsSync(join(indexDirectoryFor(path), 'manifest.json.tmp')), false);
  } finally {
    journal.close();
  }
  assert.equal(readManifest(path).frontier.seq, 130);
});

test('the slice 5 hook publishes past the thresholds and stays a write-side only state', t => {
  const path = publishedPath(t, []);
  const journal = new Journal(path);
  t.after(() => journal.close());
  journal.append([{ id: 'x', value: { n: 1 } }]);
  journal.append([{ id: 'y', value: { n: 2 } }]);
  assert.equal(existsSync(manifestPathOf(path)), false, 'below every threshold nothing publishes');
  journal.requestForcedPublication();
  journal.append([{ id: 'z', value: { n: 3 } }]);
  assert.equal(readManifest(path).frontier.seq, 3);
  // The hook never touches the read path: the same reads as a plain journal.
  assert.deepEqual([...journal.snapshot()], [['x', { n: 1 }], ['y', { n: 2 }], ['z', { n: 3 }]]);
});

test('faulted journals never publish and append semantics stay unchanged', t => {
  const path = publishedPath(t, []);
  const journal = new Journal(path);
  journal.append([{ id: 'a', value: 1 }]);
  const before = readFileSync(path);
  const seam = journal as unknown as { writeAll: (handle: number, buffer: Buffer) => void };
  seam.writeAll = () => { throw new Error('disk full'); };
  journal.requestForcedPublication();
  assert.throws(() => journal.append([{ id: 'b', value: 2 }]), (error: unknown) => error instanceof ServiceError && error.code === 'storage-failed');
  assert.equal(existsSync(indexDirectoryFor(path)), false, 'a faulted writer must not leave a sidecar');
  assert.throws(() => journal.append([{ id: 'c', value: 3 }]), (error: unknown) => error instanceof ServiceError && error.code === 'storage-failed');
  journal.close();
  assert.equal(existsSync(indexDirectoryFor(path)), false);
  assert.deepEqual(readFileSync(path), before);
});

test('one load observes the index source exactly once', t => {
  const path = publishedPath(t, twoBatches);
  const seam = Journal.prototype as unknown as Record<string, (this: Journal, ...args: never[]) => void>;
  const observeIndex = seam.observeIndex;
  let observations = 0;
  seam.observeIndex = function counted(this: Journal, ...args: never[]) {
    observations += 1;
    return observeIndex.apply(this, args);
  };
  try {
    observations = 0;
    const cold = new Journal(path);
    assert.equal(observations, 1);
    cold.close();

    // A kept repaired tail is the same single load, not a second index pass.
    const bytes = readFileSync(path);
    writeFileSync(path, bytes.subarray(0, bytes.length - 1));
    observations = 0;
    const repaired = new Journal(path);
    assert.equal(observations, 1);
    assert.equal(repaired.seq, 2);
    repaired.close();

    observations = 0;
    const again = new Journal(path);
    assert.equal(observations, 1);
    again.close();
  } finally {
    seam.observeIndex = observeIndex;
  }
});

test('a second open on the same server reuses the registry handle without touching the index', async t => {
  const dataDir = volume(t);
  const sessionId = randomUUID();
  const first = publicationServer(dataDir, new ScriptedProtocol([{ text: 'answer' }]));
  const writer = first.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
  await (await writer.submit('r1', 'hi')).wait();
  await first.close();

  const seam = Journal.prototype as unknown as Record<string, (this: Journal, ...args: never[]) => void>;
  const observeIndex = seam.observeIndex;
  let observations = 0;
  seam.observeIndex = function counted(this: Journal, ...args: never[]) {
    observations += 1;
    return observeIndex.apply(this, args);
  };
  const server = publicationServer(dataDir, new ScriptedProtocol([]));
  try {
    server.openSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
    assert.equal(observations, 1);
    server.openSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
    assert.equal(observations, 1, 'a registry hit must not observe the index source again');
  } finally {
    seam.observeIndex = observeIndex;
    await server.close();
  }
});

test('append invalidation is detected and the next publication realigns stateDigest', t => {
  const path = publishedPath(t, twoBatches);
  const manifest = readManifest(path);
  const cold = new Journal(path);
  try {
    assert.equal(stateDigestOfRecords(cold.records), manifest.verification.stateDigest);
    cold.append([{ id: 'c', value: { n: 3 } }]);
    // The journal moved past the frontier: the manifest fold no longer matches.
    assert.notEqual(stateDigestOfRecords(cold.records), manifest.verification.stateDigest);
    // The sidecar still classifies as a tail candidate — divergence is tail
    // semantics, not corruption; the slice 3 open stays dense either way.
    const verdict = classifyFull(path);
    assert.equal(verdict.kind, 'accept');
    assert.equal(verdict.kind === 'accept' && verdict.tailCandidate, true);
    // A forced publication realigns the manifest with the live fold.
    cold.requestForcedPublication();
    cold.append([{ id: 'd', value: { n: 4 } }]);
    const republished = readManifest(path);
    assert.equal(republished.frontier.seq, 4);
    assert.equal(stateDigestOfRecords(cold.records), republished.verification.stateDigest);
  } finally {
    cold.close();
  }
});

test('source table: size == frontier with matching stamps accepts an empty tail', t => {
  const path = publishedPath(t, twoBatches);
  const verdict = classifyFull(path);
  assert.equal(verdict.kind, 'accept');
  assert.equal(verdict.kind === 'accept' && verdict.tailCandidate, false);
  assert.equal(verdict.kind === 'accept' ? verdict.frontierSeq : 0, 2);
  assert.equal(verdict.kind === 'accept' ? verdict.frontierOffset : 0, statSync(path).size);
});

test('source table: size > frontier with a matching frontier line accepts a tail candidate', t => {
  const path = publishedPath(t, twoBatches);
  const journal = new Journal(path);
  t.after(() => journal.close());
  journal.append([{ id: 'c', value: { n: 3 } }]);
  const verdict = classifyFull(path);
  assert.equal(verdict.kind, 'accept');
  assert.equal(verdict.kind === 'accept' && verdict.tailCandidate, true, 'an appended mtime must not reject the normal tail candidate');
});

test('source table: same length with a changed mtime rejects to dense', t => {
  const path = publishedPath(t, twoBatches);
  utimesSync(path, new Date(1_000_000_000_000), new Date(1_000_000_000_000));
  assert.deepEqual(classifyFull(path), { kind: 'reject', reason: 'mtime-changed' });
});

test('source table: same length with a changed ctime rejects to dense', t => {
  const path = publishedPath(t, twoBatches);
  // chmod touches ctime only, so the mtime stamp still matches and the ctime
  // signal is what fires.
  chmodSync(path, 0o666);
  const verdict = classifyFull(path);
  assert.equal(verdict.kind, 'reject');
  assert.equal(verdict.kind === 'reject' ? verdict.reason : '', 'ctime-changed');
});

test('source table: a shrunk journal or a broken frontier line discards the manifest', t => {
  const shrunk = publishedPath(t, twoBatches);
  const manifest = readManifest(shrunk);
  const bytes = readFileSync(shrunk);
  writeFileSync(shrunk, bytes.subarray(0, (manifest.frontier.offset as number) - 5));
  assert.deepEqual(classifyFull(shrunk), { kind: 'reject', reason: 'frontier-beyond-file' });

  const broken = publishedPath(t, twoBatches);
  const brokenBytes = readFileSync(broken);
  brokenBytes[brokenBytes.length - 2] ^= 0xff;
  writeFileSync(broken, brokenBytes);
  assert.deepEqual(classifyFull(broken), { kind: 'reject', reason: 'frontier-line-mismatch' });
  // The dense fallback is where the corruption becomes visible, never the index.
  assert.throws(() => new Journal(broken), (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session');

  // A mutated shared prefix with an intact frontier line is an identity mismatch.
  const prefix = publishedPath(t, twoBatches);
  const prefixBytes = readFileSync(prefix);
  prefixBytes[0] ^= 0xff;
  writeFileSync(prefix, prefixBytes);
  const prefixVerdict = classifyFull(prefix);
  assert.equal(prefixVerdict.kind, 'reject');
  assert.equal(prefixVerdict.kind === 'reject' ? prefixVerdict.reason : '', 'initialization-mismatch');
});

test('source table: a missing, digest-mismatched or malformed generation discards the manifest', t => {
  const missing = publishedPath(t, twoBatches);
  const manifest = readManifest(missing);
  unlinkSync(join(generationDirectory(missing), `${manifest.index.generation}.idx`));
  assert.deepEqual(classifyFull(missing), { kind: 'reject', reason: 'generation-missing' });
  // Dense still serves the whole journal; nothing is lost to the sidecar.
  const dense = new Journal(missing);
  try {
    assert.deepEqual([...dense.snapshot()], [['a', { n: 1 }], ['b', { ok: true, nested: { list: [1, 2, 'x'] } }]]);
  } finally {
    dense.close();
  }

  const mismatched = publishedPath(t, twoBatches);
  const mismatchedManifest = readManifest(mismatched);
  const generationPath = join(generationDirectory(mismatched), `${mismatchedManifest.index.generation}.idx`);
  writeFileSync(generationPath, Buffer.concat([readFileSync(generationPath), Buffer.from('trailing', 'utf8')]));
  assert.deepEqual(classifyFull(mismatched), { kind: 'reject', reason: 'generation-digest-mismatch' });

  const malformed = publishedPath(t, twoBatches);
  const malformedManifest = readManifest(malformed);
  // The bytes must match the manifest's index identity so the digest check
  // passes and the row parser is what rejects them.
  const broken = Buffer.from('not json\n', 'utf8');
  const brokenGeneration = sha256Of(broken);
  writeFileSync(join(generationDirectory(malformed), `${brokenGeneration}.idx`), broken);
  malformedManifest.index.generation = brokenGeneration;
  malformedManifest.index.sha256 = brokenGeneration;
  malformedManifest.index.bytes = broken.length;
  writeManifest(malformed, malformedManifest);
  assert.deepEqual(classifyFull(malformed), { kind: 'reject', reason: 'generation-malformed' });
});

test('source table: an unknown version, wrong family or tampered fold discards the manifest', t => {
  const versioned = publishedPath(t, twoBatches);
  const versionedManifest = readManifest(versioned);
  versionedManifest.indexVersion = 99;
  writeManifest(versioned, versionedManifest);
  assert.deepEqual(classifyFull(versioned), { kind: 'reject', reason: 'unsupported-version' });

  const foreign = publishedPath(t, twoBatches);
  const foreignManifest = readManifest(foreign);
  foreignManifest.verification.family = 'someone-else';
  writeManifest(foreign, foreignManifest);
  assert.deepEqual(classifyFull(foreign), { kind: 'reject', reason: 'unsupported-version' });

  const tampered = publishedPath(t, twoBatches);
  const tamperedManifest = readManifest(tampered);
  tamperedManifest.verification.stateDigest = '0'.repeat(64);
  writeManifest(tampered, tamperedManifest);
  assert.deepEqual(classifyFull(tampered), { kind: 'reject', reason: 'state-digest-mismatch' });
});

test('source table: identity mismatches discard the manifest', t => {
  const relocated = publishedPath(t, twoBatches);
  const relocatedManifest = readManifest(relocated);
  relocatedManifest.session.channel = 'elsewhere';
  writeManifest(relocated, relocatedManifest);
  assert.deepEqual(classifyFull(relocated), { kind: 'reject', reason: 'session-mismatch' });

  const crossChannel = publishedPath(t, twoBatches);
  assert.equal(classifyFull(crossChannel, { loggedChannel: 'ch' }).kind, 'accept');
  assert.deepEqual(classifyFull(crossChannel, { loggedChannel: 'zzz' }), { kind: 'reject', reason: 'channel-mismatch' });

  const unlogged = publishedPath(t, twoBatches);
  assert.equal(classifyFull(unlogged, { loggedChannel: null }).kind, 'accept', 'a journal without a session record only binds the location');
});

test('source table: no manifest, garbage manifest and a malformed one are rejected', t => {
  const absent = publishedPath(t, twoBatches);
  rmSync(indexDirectoryFor(absent), { recursive: true, force: true });
  assert.deepEqual(classifyFull(absent), { kind: 'reject', reason: 'no-manifest' });

  const garbage = publishedPath(t, twoBatches);
  writeFileSync(manifestPathOf(garbage), 'not json at all');
  assert.deepEqual(classifyFull(garbage), { kind: 'reject', reason: 'malformed-manifest' });

  const incomplete = publishedPath(t, twoBatches);
  writeFileSync(manifestPathOf(incomplete), JSON.stringify({ indexVersion: 1 }));
  assert.deepEqual(classifyFull(incomplete), { kind: 'reject', reason: 'malformed-manifest' });
});

test('index rows past the frontier cut never leak into the state fold', t => {
  const path = publishedPath(t, twoBatches);
  const manifest = readManifest(path);
  const generationPath = join(generationDirectory(path), `${manifest.index.generation}.idx`);
  const rows = readFileSync(generationPath, 'utf8').trimEnd().split('\n');
  const last = JSON.parse(rows[rows.length - 1]!) as { seq: number; offset: number; length: number };
  const ghost = JSON.stringify({ seq: last.seq + 1, offset: last.offset + last.length, length: 10, digest: 'f'.repeat(64), ids: { ghost: 'e'.repeat(64) } });
  const bytes = Buffer.from(`${rows.join('\n')}\n${ghost}\n`, 'utf8');
  const nextGeneration = sha256Of(bytes);
  writeFileSync(join(generationDirectory(path), `${nextGeneration}.idx`), bytes);
  manifest.index.generation = nextGeneration;
  manifest.index.sha256 = nextGeneration;
  manifest.index.bytes = bytes.length;
  writeManifest(path, manifest);
  // The fold through the cut ignores the ghost row, so the manifest still holds.
  const verdict = classifyFull(path);
  assert.equal(verdict.kind, 'accept');
  assert.equal(verdict.kind === 'accept' ? verdict.frontierSeq : 0, 2);
  const reopened = new Journal(path);
  try {
    assert.equal(reopened.records.has('ghost'), false, 'a past-cut row must not become authoritative');
  } finally {
    reopened.close();
  }
});

test('kill after the journal fsync and before the index write keeps the old manifest and replays the tail once', async t => {
  const dataDir = volume(t);
  const sessionId = randomUUID();
  const journalPath = join(dataDir, CHANNEL, `${sessionId}.jsonl`);
  await publishBase(dataDir, sessionId);
  const oldManifest = readFileSync(manifestPathOf(journalPath));
  const baseSeq = journalLines(journalPath).length;

  await crashChild(t, dataDir, sessionId, 'journal-fsynced');

  // The admission line is durable; the sidecar is untouched.
  assert.deepEqual(readFileSync(manifestPathOf(journalPath)), oldManifest);
  assert.equal(journalLines(journalPath).length, baseSeq + 1);
  const verdict = classifyFull(journalPath);
  assert.equal(verdict.kind, 'accept');
  assert.equal(verdict.kind === 'accept' && verdict.tailCandidate, true, 'the manifest plus the durable tail is the recovery shape');

  // Dense reopen admits the tail batch exactly once; recovery closes it.
  const protocol = new ScriptedProtocol([]);
  const server = publicationServer(dataDir, protocol);
  t.after(() => server.close());
  const session = server.openSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
  assert.ok(session.findInput(REQUEST_ID) !== null, 'the committed admission replays');
  assert.equal(protocol.calls, 0, 'a dead dispatch never re-runs');
  session.recover();
  assert.deepEqual(readFileSync(manifestPathOf(journalPath)), oldManifest, 'plain reads and recovery must not publish');
  retrySubmit(session);
  await session.whenIdle();
  assert.equal(protocol.calls, 0, 'the same requestId finds the original input, no second admission or dispatch');
  assert.equal(commitCountOf(journalPath, `input:${REQUEST_ID}`), 1);

  // The next publication self-heals over the old manifest and the whole tail.
  await server.close();
  const healed = classifyFull(journalPath);
  assert.equal(healed.kind, 'accept');
  assert.equal(healed.kind === 'accept' && healed.tailCandidate, false);
  assert.equal(healed.kind === 'accept' ? healed.frontierSeq : 0, journalLines(journalPath).length);
  const republished = readManifest(journalPath);
  const reopened = new Journal(journalPath);
  try {
    assert.equal(stateDigestOfRecords(reopened.records), republished.verification.stateDigest);
  } finally {
    reopened.close();
  }
});

test('kill after the generation write and before the rename keeps the old manifest and ignores the orphan', async t => {
  const dataDir = volume(t);
  const sessionId = randomUUID();
  const journalPath = join(dataDir, CHANNEL, `${sessionId}.jsonl`);
  await publishBase(dataDir, sessionId);
  const oldManifest = readFileSync(manifestPathOf(journalPath));

  await crashChild(t, dataDir, sessionId, 'generation-written');

  assert.deepEqual(readFileSync(manifestPathOf(journalPath)), oldManifest, 'the rename never happened');
  assert.equal(readdirSync(generationDirectory(journalPath)).length, 2, 'the referenced generation plus the unreferenced orphan');
  const verdict = classifyFull(journalPath);
  assert.equal(verdict.kind, 'accept', 'the old manifest verifies against its own generation');
  assert.equal(verdict.kind === 'accept' && verdict.tailCandidate, true);

  const server = publicationServer(dataDir, new ScriptedProtocol([]));
  t.after(() => server.close());
  const session = server.openSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
  assert.ok(session.findInput(REQUEST_ID) !== null);
  session.recover();
  retrySubmit(session);
  await session.whenIdle();
  assert.equal(commitCountOf(journalPath, `input:${REQUEST_ID}`), 1);
  await server.close();
  // The next publication retires the orphan.
  assert.equal(readdirSync(generationDirectory(journalPath)).length, 1);
});

test('kill after the manifest rename and before the return keeps the new frontier and never re-admits', async t => {
  const dataDir = volume(t);
  const sessionId = randomUUID();
  const journalPath = join(dataDir, CHANNEL, `${sessionId}.jsonl`);
  await publishBase(dataDir, sessionId);
  const oldManifest = readFileSync(manifestPathOf(journalPath));

  await crashChild(t, dataDir, sessionId, 'manifest-renamed');

  // The renamed manifest is the new frontier and covers the admitted batch.
  const published = readManifest(journalPath);
  assert.notDeepEqual(readFileSync(manifestPathOf(journalPath)), oldManifest);
  assert.equal(published.frontier.seq, journalLines(journalPath).length);
  const verdict = classifyFull(journalPath);
  assert.equal(verdict.kind, 'accept');
  assert.equal(verdict.kind === 'accept' && verdict.tailCandidate, false, 'the frontier equals the file: an empty tail');

  // Retry with the same requestId finds the original committed receipt.
  const protocol = new ScriptedProtocol([]);
  const server = publicationServer(dataDir, protocol);
  t.after(() => server.close());
  const session = server.openSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
  assert.ok(session.findInput(REQUEST_ID) !== null);
  assert.equal(protocol.calls, 0);
  session.recover();
  retrySubmit(session);
  await session.whenIdle();
  assert.equal(protocol.calls, 0, 'no second dispatch behind the original receipt');
  assert.equal(commitCountOf(journalPath, `input:${REQUEST_ID}`), 1, 'no second admission');
  await server.close();
  const healed = classifyFull(journalPath);
  assert.equal(healed.kind === 'accept' ? healed.frontierSeq : 0, journalLines(journalPath).length);
});

test('deleteSession clears the derived sidecar beside the journal and artifacts', async t => {
  const dataDir = volume(t);
  const sessionId = randomUUID();
  const journalPath = join(dataDir, CHANNEL, `${sessionId}.jsonl`);
  const server = publicationServer(dataDir, new ScriptedProtocol([{ text: 'answer' }]));
  const session = server.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
  await (await session.submit('r1', 'hello')).wait();
  await server.close();
  assert.equal(existsSync(indexDirectoryFor(journalPath)), true, 'the closed session published');

  const second = publicationServer(dataDir, new ScriptedProtocol([]));
  t.after(() => second.close());
  second.deleteSession({ channel: CHANNEL, sessionId });
  assert.equal(existsSync(journalPath), false);
  assert.equal(existsSync(indexDirectoryFor(journalPath)), false, 'a same-id recreate must not inherit the sidecar');
});
