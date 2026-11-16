/** Derived publication sidecar for one journal: immutable generation rows plus a small manifest.

    The JSONL journal stays the only authority. Everything under
    `<stem>.index/` is a rebuildable derivative: a generation file holds one
    row per committed batch (physical offset, length, line digest and the
    logical value digest of every change id), the generation file name is the
    sha256 of its own bytes, and `manifest.json` is the single replaced file
    that names one verified frontier. A missing, foreign or mismatched sidecar
    is discarded as a whole — the dense replay stays the fallback and no
    consumer may ever see partial authority.

    Publication order is canonical → index → manifest: the journal line is
    already fsynced when the writer calls in, the generation file is written
    and fsynced before `manifest.json.tmp` is renamed over `manifest.json`,
    and both directories are fsynced. A crash before the rename leaves the old
    manifest valid; after the rename the new frontier is authoritative.

    Slice 3 (publish without switching the read path): `open` never consumed
    this sidecar for reads; the light classification let the writer compute its
    unpublished tail without rescanning. Slice 4 (hydrate + tail): `open` now
    runs the full classification (`verifyIndex` + stat signals) once, and on an
    accepted manifest over a loop/generation session it materializes the
    published prefix on demand — per line, from digest-verified journal bytes,
    decoded through the existing codec and reconciled against the published
    per-id value digests — while the unpublished tail replays densely. Every
    reject reason still discards the candidate as a whole and replays dense.

    Not exported from the package root; storage-internal like the response
    codec. */
import { createHash } from 'node:crypto';
import {
  closeSync, mkdirSync, openSync, readFileSync, readSync, readdirSync, renameSync,
  statSync, unlinkSync, writeSync, fsyncSync,
} from 'node:fs';
import { basename, dirname, join } from 'node:path';
import { canonicalJson } from '../util/json.js';

/** Sidecar format identity. Internal to this language, never a schema release. */
export const INDEX_VERSION = 1;
/** 校验族名称：发布时写者已运行的校验族（物理行形状、seq 连续、响应 codec 还原）。 */
export const VALIDATION_FAMILY = 'journal-dense-v1';
/** 推进阈值：未发布字节 ≥1MiB 或未发布批数 ≥128，先到为准。 */
export const PUBLISH_PENDING_BYTES = 1024 * 1024;
export const PUBLISH_PENDING_BATCHES = 128;

const HEX64 = /^[0-9a-f]{64}$/;
/** Journal lines are at most 1MiB including the newline; one extra byte
    decides "longer than any legal line" without a second read. */
const MAX_LINE_WINDOW = 1024 * 1024 + 1;

export type IndexRow = {
  /** Physical commit seq, contiguous from 1. */
  seq: number;
  /** Byte offset of the line's first byte in the journal. */
  offset: number;
  /** Line byte length including the terminating newline. */
  length: number;
  /** sha256 hex of the line bytes including the newline. */
  digest: string;
  /** change id → sha256 hex of the canonical JSON of the committed logical value. */
  ids: Record<string, string>;
};

export type JournalManifest = {
  indexVersion: number;
  session: { channel: string; sessionId: string; initializationCommitDigest: string };
  frontier: {
    /** Last published seq; `offset` is the byte length of the published prefix. */
    seq: number;
    offset: number;
    lineDigest: string;
    sizeAtPublish: number;
    /** Quick mismatch signals only — decimal bigint stat spellings, never identity. */
    mtimeNs: string | null;
    ctimeNs: string | null;
  };
  index: { generation: string; sha256: string; bytes: number };
  verification: { family: string; stateDigest: string };
};

export type SourceObservation = {
  size: number;
  mtimeNs: bigint | null;
  ctimeNs: bigint | null;
};

export type ClassifyOptions = {
  /** Also read and verify the generation file and its state fold. */
  verifyIndex?: boolean;
  /** Compare mtime/ctime when the journal length equals the frontier. */
  statSignals?: boolean;
  /** The journal's logged `session` channel, when the caller knows it. */
  loggedChannel?: string | null;
  /** The already-read journal bytes; avoids re-reading the file at open. */
  from?: { data: Buffer };
};

/** Why a manifest was discarded. Every reason falls back to the dense replay. */
export const RejectReason = {
  noManifest: 'no-manifest',
  malformedManifest: 'malformed-manifest',
  unsupportedVersion: 'unsupported-version',
  sessionMismatch: 'session-mismatch',
  channelMismatch: 'channel-mismatch',
  initializationMismatch: 'initialization-mismatch',
  frontierBeyondFile: 'frontier-beyond-file',
  frontierLineMismatch: 'frontier-line-mismatch',
  mtimeChanged: 'mtime-changed',
  ctimeChanged: 'ctime-changed',
  generationMissing: 'generation-missing',
  generationDigestMismatch: 'generation-digest-mismatch',
  generationMalformed: 'generation-malformed',
  stateDigestMismatch: 'state-digest-mismatch',
} as const;

type RejectReasonValue = (typeof RejectReason)[keyof typeof RejectReason];

export type SourceVerdict =
  | {
      kind: 'accept';
      /** `size > frontierOffset`: the normal unpublished-tail candidate. */
      tailCandidate: boolean;
      frontierSeq: number;
      frontierOffset: number;
      manifest: JournalManifest;
      /** Parsed generation rows, present only with `verifyIndex`. Rows past
          `frontierSeq` may exist in the file and every fold ignores them —
          index rows are only authoritative through the verified cut. */
      rows?: IndexRow[];
    }
  | { kind: 'reject'; reason: RejectReasonValue };

function reject(reason: RejectReasonValue): SourceVerdict {
  return { kind: 'reject', reason };
}

function isErrno(error: unknown, code: string): boolean {
  return (error as NodeJS.ErrnoException).code === code;
}

function sha256(bytes: Buffer): string {
  return createHash('sha256').update(bytes).digest('hex');
}

/** The `.index/` directory beside one journal file. */
export function indexDirectoryFor(journalPath: string): string {
  return `${journalPath.slice(0, -'.jsonl'.length)}.index`;
}

/** Session identity a journal at this path publishes under: the channel is
    the parent directory and the session id is the file stem. The manifest
    must never be looser than this location binding. */
export function sourceIdentityOf(journalPath: string): { channel: string; sessionId: string } {
  return { channel: basename(dirname(journalPath)), sessionId: basename(journalPath, '.jsonl') };
}

/** sha256 of one committed logical value's canonical JSON. Values reaching a
    journal batch are validated JSON data, so the canonical spelling exists. */
export function valueDigestOf(value: unknown): string {
  return createHash('sha256').update(canonicalJson(value), 'utf8').digest('hex');
}

/** Fold of `id\tvalueDigest\n` lines sorted by id. */
export function foldStateDigest(entries: Iterable<readonly [string, string]>): string {
  const ordered = [...entries].sort((left, right) => (left[0] < right[0] ? -1 : left[0] > right[0] ? 1 : 0));
  const hash = createHash('sha256');
  for (const [id, digest] of ordered) hash.update(`${id}\t${digest}\n`, 'utf8');
  return hash.digest('hex');
}

/** Latest value digest per id across the rows through `throughSeq`.

    Rows past the cut are ignored: index rows are only authoritative through
    the verified frontier, never through whatever else a file may contain. */
export function foldRowsLatest(rows: readonly IndexRow[], throughSeq: number): string {
  const latest = new Map<string, string>();
  for (const row of rows) {
    if (row.seq > throughSeq) continue;
    for (const [id, digest] of Object.entries(row.ids)) latest.set(id, digest);
  }
  return foldStateDigest(latest);
}

/** Fold of a journal's live records — what the manifest's `stateDigest`
    equals at its frontier, and what diverges as soon as the journal grows. */
export function stateDigestOfRecords(records: ReadonlyMap<string, unknown>): string {
  const entries: [string, string][] = [];
  for (const [id, value] of records) entries.push([id, valueDigestOf(value)]);
  return foldStateDigest(entries);
}

export function serializeRows(rows: readonly IndexRow[]): Buffer {
  const lines = rows.map(row => JSON.stringify({ seq: row.seq, offset: row.offset, length: row.length, digest: row.digest, ids: row.ids }));
  return Buffer.from(`${lines.join('\n')}\n`, 'utf8');
}

/** Parse generation bytes; any deviation from the row shape throws, which the
    classifier reports as a malformed generation (discard, replay dense). */
export function parseGeneration(bytes: Buffer): IndexRow[] {
  const text = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
  if (text.length === 0 || !text.endsWith('\n')) throw new Error('generation must end with a newline');
  const rows: IndexRow[] = [];
  for (const line of text.slice(0, -1).split('\n')) {
    const row: unknown = JSON.parse(line);
    if (typeof row !== 'object' || row === null || Array.isArray(row)) throw new Error('row must be an object');
    const record = row as Record<string, unknown>;
    if (typeof record.seq !== 'number' || !Number.isSafeInteger(record.seq) || record.seq < 1) throw new Error('row seq');
    if (typeof record.offset !== 'number' || !Number.isSafeInteger(record.offset) || record.offset < 0) throw new Error('row offset');
    if (typeof record.length !== 'number' || !Number.isSafeInteger(record.length) || record.length < 2) throw new Error('row length');
    if (typeof record.digest !== 'string' || !HEX64.test(record.digest)) throw new Error('row digest');
    if (typeof record.ids !== 'object' || record.ids === null || Array.isArray(record.ids)) throw new Error('row ids');
    for (const [id, digest] of Object.entries(record.ids as Record<string, unknown>)) {
      if (id.length === 0 || typeof digest !== 'string' || !HEX64.test(digest)) throw new Error('row id digest');
    }
    rows.push({ seq: record.seq, offset: record.offset, length: record.length, digest: record.digest, ids: record.ids as Record<string, string> });
  }
  return rows;
}

function isManifestShape(value: unknown): value is JournalManifest {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const manifest = value as Record<string, unknown>;
  if (!Number.isInteger(manifest.indexVersion)) return false;
  for (const section of ['session', 'frontier', 'index', 'verification'] as const) {
    if (typeof manifest[section] !== 'object' || manifest[section] === null || Array.isArray(manifest[section])) return false;
  }
  const s = manifest.session as Record<string, unknown>;
  const f = manifest.frontier as Record<string, unknown>;
  const i = manifest.index as Record<string, unknown>;
  const v = manifest.verification as Record<string, unknown>;
  if (typeof s.channel !== 'string' || typeof s.sessionId !== 'string') return false;
  if (typeof s.initializationCommitDigest !== 'string' || !HEX64.test(s.initializationCommitDigest)) return false;
  if (typeof f.seq !== 'number' || !Number.isSafeInteger(f.seq) || f.seq < 1) return false;
  if (typeof f.offset !== 'number' || !Number.isSafeInteger(f.offset) || f.offset < 1) return false;
  if (typeof f.lineDigest !== 'string' || !HEX64.test(f.lineDigest)) return false;
  if (typeof f.sizeAtPublish !== 'number' || !Number.isSafeInteger(f.sizeAtPublish) || f.sizeAtPublish < 1) return false;
  if (f.mtimeNs !== null && typeof f.mtimeNs !== 'string') return false;
  if (f.ctimeNs !== null && typeof f.ctimeNs !== 'string') return false;
  if (typeof i.generation !== 'string' || !HEX64.test(i.generation)) return false;
  if (typeof i.sha256 !== 'string' || !HEX64.test(i.sha256)) return false;
  if (typeof i.bytes !== 'number' || !Number.isSafeInteger(i.bytes) || i.bytes < 1) return false;
  if (typeof v.family !== 'string' || typeof v.stateDigest !== 'string' || !HEX64.test(v.stateDigest)) return false;
  return true;
}

/** Decimal bigint stat spelling used by the manifest; `null` when unobservable. */
function timestampOf(value: bigint | null): string | null {
  return value === null ? null : value.toString();
}

function sameTimestamp(observed: bigint | null, published: string | null): boolean {
  if (observed === null || published === null) return false;
  return observed.toString() === published;
}

/** sha256 of the journal's first line (the initialization commit), or null
    when the bytes hold no complete line. */
function firstLineDigest(head: Buffer): string | null {
  const end = head.indexOf(0x0a);
  if (end < 0) return null;
  return sha256(head.subarray(0, end + 1));
}

/** sha256 of the line that ends exactly at `frontierOffset`, or null when
    that boundary is not a complete line inside the examined window. */
function frontierLineDigest(window: Buffer, windowStart: number, frontierOffset: number): string | null {
  const end = frontierOffset - windowStart;
  if (end < 2 || end > window.length || window[end - 1] !== 0x0a) return null;
  const start = window.lastIndexOf(0x0a, end - 2) + 1;
  if (end - start > MAX_LINE_WINDOW) return null;
  return sha256(window.subarray(start, end));
}

function readWindow(journalPath: string, start: number, length: number): Buffer | null {
  let fd: number;
  try {
    fd = openSync(journalPath, 'r');
  } catch {
    return null;
  }
  try {
    const window = Buffer.alloc(length);
    let read = 0;
    while (read < length) {
      const bytes = readSync(fd, window, read, length - read, start + read);
      if (bytes === 0) break;
      read += bytes;
    }
    return window.subarray(0, read);
  } catch {
    return null;
  } finally {
    closeSync(fd);
  }
}

function headDigest(journalPath: string, from: { data: Buffer } | undefined): string | null {
  if (from !== undefined) return firstLineDigest(from.data.subarray(0, Math.min(from.data.length, MAX_LINE_WINDOW)));
  const head = readWindow(journalPath, 0, MAX_LINE_WINDOW);
  return head === null ? null : firstLineDigest(head);
}

/** Journal stat plus the first-line observation. `from` reuses the open's
    buffer instead of re-reading the file. */
export function observeSource(journalPath: string, from?: { data: Buffer }): { stat: SourceObservation; initializationCommitDigest: string | null } {
  let size = 0;
  let mtimeNs: bigint | null = null;
  let ctimeNs: bigint | null = null;
  try {
    const stat = statSync(journalPath, { bigint: true });
    size = Number(stat.size);
    mtimeNs = stat.mtimeNs;
    ctimeNs = stat.ctimeNs;
  } catch { /* absent journal: every frontier check fails below */ }
  return { stat: { size, mtimeNs, ctimeNs }, initializationCommitDigest: headDigest(journalPath, from) };
}

/** Whether the sidecar may be trusted for the observed journal.

    源状态判定表（grok §5.2）：`size > frontier` 且前沿行摘要相符 → 接受为未发布
    尾部候选；`size == frontier` 且 mtime/ctime 同 → 接受空尾；同长而 mtime 或
    ctime 异 → 拒绝（回退 dense）；`size < frontier`、边界不在完整行上或前沿行
    摘要不符 → 废弃；生成文件缺失/摘要不符/格式坏/state 折叠不符/版本不识 → 废弃。
    废弃一律整体回退 dense，绝不部分权威。stat 只作快速失配信号，前沿行摘要才是
    必验的命中条件；不使用 inode（停服复制全卷后内容一致而 inode 必变）。 */
export function classifySource(journalPath: string, observation: SourceObservation, options: ClassifyOptions = {}): SourceVerdict {
  const indexDir = indexDirectoryFor(journalPath);
  let manifest: JournalManifest;
  try {
    const parsed: unknown = JSON.parse(readFileSync(join(indexDir, 'manifest.json'), 'utf8'));
    if (!isManifestShape(parsed)) throw new Error('manifest shape');
    manifest = parsed;
  } catch (error) {
    return reject(isErrno(error, 'ENOENT') ? RejectReason.noManifest : RejectReason.malformedManifest);
  }
  if (manifest.indexVersion !== INDEX_VERSION || manifest.verification.family !== VALIDATION_FAMILY) return reject(RejectReason.unsupportedVersion);
  const identity = sourceIdentityOf(journalPath);
  if (manifest.session.channel !== identity.channel || manifest.session.sessionId !== identity.sessionId) return reject(RejectReason.sessionMismatch);
  if (options.loggedChannel !== undefined && options.loggedChannel !== null && manifest.session.channel !== options.loggedChannel) return reject(RejectReason.channelMismatch);
  if (observation.size < manifest.frontier.offset) return reject(RejectReason.frontierBeyondFile);
  // The frontier must be the end of a complete line whose bytes still match.
  const frontierDigest = options.from !== undefined
    ? frontierLineDigest(options.from.data, 0, manifest.frontier.offset)
    : (() => {
      const windowStart = Math.max(0, manifest.frontier.offset - MAX_LINE_WINDOW);
      const window = readWindow(journalPath, windowStart, manifest.frontier.offset - windowStart);
      return window === null ? null : frontierLineDigest(window, windowStart, manifest.frontier.offset);
    })();
  if (frontierDigest === null || frontierDigest !== manifest.frontier.lineDigest) return reject(RejectReason.frontierLineMismatch);
  const initializationCommitDigest = headDigest(journalPath, options.from);
  if (initializationCommitDigest === null || initializationCommitDigest !== manifest.session.initializationCommitDigest) return reject(RejectReason.initializationMismatch);
  if (observation.size === manifest.frontier.offset && options.statSignals === true) {
    if (!sameTimestamp(observation.mtimeNs, manifest.frontier.mtimeNs)) return reject(RejectReason.mtimeChanged);
    if (!sameTimestamp(observation.ctimeNs, manifest.frontier.ctimeNs)) return reject(RejectReason.ctimeChanged);
  }
  let rows: IndexRow[] | undefined;
  if (options.verifyIndex === true) {
    let bytes: Buffer;
    try {
      bytes = readFileSync(join(indexDir, 'g', `${manifest.index.generation}.idx`));
    } catch {
      return reject(RejectReason.generationMissing);
    }
    if (bytes.length !== manifest.index.bytes || sha256(bytes) !== manifest.index.sha256) return reject(RejectReason.generationDigestMismatch);
    try {
      rows = parseGeneration(bytes);
    } catch {
      return reject(RejectReason.generationMalformed);
    }
    if (!rowsAlignedWithFrontier(rows, manifest)) return reject(RejectReason.generationMalformed);
    if (foldRowsLatest(rows, manifest.frontier.seq) !== manifest.verification.stateDigest) return reject(RejectReason.stateDigestMismatch);
  }
  return {
    kind: 'accept',
    tailCandidate: observation.size > manifest.frontier.offset,
    frontierSeq: manifest.frontier.seq,
    frontierOffset: manifest.frontier.offset,
    manifest,
    ...(rows === undefined ? {} : { rows }),
  };
}

/** The generation must carry rows 1..frontier.seq contiguously and end at the
    frontier line; rows past the cut are tolerated and ignored by folds. */
function rowsAlignedWithFrontier(rows: readonly IndexRow[], manifest: JournalManifest): boolean {
  const frontier = rows[manifest.frontier.seq - 1];
  if (frontier === undefined) return false;
  let offset = 0;
  for (let index = 0; index < manifest.frontier.seq; index += 1) {
    const row = rows[index]!;
    if (row.seq !== index + 1 || row.offset !== offset) return false;
    offset += row.length;
  }
  return offset === manifest.frontier.offset && frontier.digest === manifest.frontier.lineDigest;
}

/** Whether rows cover seq 1..N contiguously from offset 0. */
function rowsCoverPrefix(rows: readonly IndexRow[]): boolean {
  let offset = 0;
  for (let index = 0; index < rows.length; index += 1) {
    const row = rows[index]!;
    if (row.seq !== index + 1 || row.offset !== offset) return false;
    offset += row.length;
  }
  return true;
}

/** Assemble the manifest of one publication from its final rows.

    `stat.size` must equal the frontier's end offset: both observe the journal
    after the same committed prefix, and a divergence means the volume moved
    under the writer. */
export function buildManifest(inputs: {
  journalPath: string;
  rows: readonly IndexRow[];
  generationBytes: Buffer;
  stat: SourceObservation;
}): JournalManifest {
  const rows = inputs.rows;
  const last = rows[rows.length - 1];
  if (last === undefined || rows.length !== last.seq || !rowsCoverPrefix(rows)) throw new Error('publication rows must cover 1..seq from offset 0');
  if (inputs.stat.size !== last.offset + last.length) throw new Error('journal size moved during publication');
  const generation = sha256(inputs.generationBytes);
  const identity = sourceIdentityOf(inputs.journalPath);
  return {
    indexVersion: INDEX_VERSION,
    session: { channel: identity.channel, sessionId: identity.sessionId, initializationCommitDigest: rows[0]!.digest },
    frontier: {
      seq: last.seq,
      offset: last.offset + last.length,
      lineDigest: last.digest,
      sizeAtPublish: inputs.stat.size,
      mtimeNs: timestampOf(inputs.stat.mtimeNs),
      ctimeNs: timestampOf(inputs.stat.ctimeNs),
    },
    index: { generation, sha256: generation, bytes: inputs.generationBytes.length },
    verification: { family: VALIDATION_FAMILY, stateDigest: foldRowsLatest(rows, last.seq) },
  };
}

/** Write everything that loops writeSync through a partial write. */
function writeAllSync(fd: number, buffer: Buffer): void {
  let offset = 0;
  while (offset < buffer.length) offset += writeSync(fd, buffer, offset);
}

/** Directory entry durability: fsync the directory that owns the name. */
function fsyncDirectory(path: string): void {
  const fd = openSync(path, 'r');
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

/** Step 2 of the publication: the immutable, content-addressed generation.

    `wx` refuses an existing file; the name is the sha256 of the bytes, so an
    existing file with that name already holds exactly this content and a
    crash-before-rename orphan of the same generation is simply reused. */
export function writeGenerationFile(indexDir: string, generation: string, bytes: Buffer): void {
  mkdirSync(join(indexDir, 'g'), { recursive: true });
  const target = join(indexDir, 'g', `${generation}.idx`);
  let fd: number;
  try {
    fd = openSync(target, 'wx');
  } catch (error) {
    if (isErrno(error, 'EEXIST')) return;
    throw error;
  }
  try {
    writeAllSync(fd, bytes);
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
  fsyncDirectory(join(indexDir, 'g'));
}

/** Step 3 of the publication: `manifest.json.tmp` → fsync → same-directory
    rename → fsync the directory. Before the rename the old manifest stays
    valid; after it the new frontier is authoritative. */
export function publishManifestFile(indexDir: string, manifest: JournalManifest): void {
  const tmp = join(indexDir, 'manifest.json.tmp');
  const fd = openSync(tmp, 'w');
  try {
    writeAllSync(fd, Buffer.from(canonicalJson(manifest), 'utf8'));
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
  renameSync(tmp, join(indexDir, 'manifest.json'));
  fsyncDirectory(indexDir);
}

/** Drop generations the renamed manifest no longer references, including the
    orphans a crash-before-rename left behind. Best effort: leftovers that
    cannot go away stay ignored until the next publication. */
export function cleanupGenerations(indexDir: string, keep: string): void {
  const directory = join(indexDir, 'g');
  let entries: string[];
  try {
    entries = readdirSync(directory);
  } catch {
    return;
  }
  for (const entry of entries) {
    if (entry === `${keep}.idx`) continue;
    try {
      unlinkSync(join(directory, entry));
    } catch { /* best effort */ }
  }
}
