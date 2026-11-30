/** Derived publication sidecar for one journal: immutable generation rows plus a small manifest.
 *
 *  The JSONL journal stays the only authority. Everything under `<stem>.index/` is a
 *  rebuildable derivative: missing, foreign, or mismatched sidecars are discarded as a
 *  whole and fall back to canonical dense JSONL replay. */
import { createHash } from 'node:crypto';
import {
  closeSync, fsyncSync, mkdirSync, openSync, readFileSync, readSync, readdirSync, renameSync,
  statSync, unlinkSync, writeSync,
} from 'node:fs';
import { basename, join } from 'node:path';
import { SESSION_SCHEMA_VERSION } from '../records/conversation.js';
import { canonicalJson } from '../util/json.js';

export const INDEX_VERSION = 2;
export const VALIDATION_FAMILY = 'journal-dense-v2';
export const PUBLISH_PENDING_BYTES = 1024 * 1024;
export const PUBLISH_PENDING_BATCHES = 128;

const HEX64 = /^[0-9a-f]{64}$/;
const MAX_LINE_WINDOW = 1024 * 1024 + 1;

export type IndexRow = {
  seq: number;
  offset: number;
  length: number;
  digest: string;
  ids: Record<string, string>;
};

export type JournalManifest = {
  indexVersion: number;
  session: {
    sessionId: string;
    schemaVersion: number;
    initializationCommitDigest: string;
  };
  frontier: {
    seq: number;
    offset: number;
    lineDigest: string;
    sizeAtPublish: number;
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
  verifyIndex?: boolean;
  statSignals?: boolean;
  from?: { data: Buffer };
  indexDir?: string;
  sessionId?: string;
};

export const RejectReason = {
  noManifest: 'no-manifest',
  malformedManifest: 'malformed-manifest',
  unsupportedVersion: 'unsupported-version',
  sessionMismatch: 'session-mismatch',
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
      tailCandidate: boolean;
      frontierSeq: number;
      frontierOffset: number;
      manifest: JournalManifest;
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

export function indexDirectoryFor(journalPath: string, indexDir?: string): string {
  if (indexDir !== undefined) return indexDir;
  return `${journalPath.slice(0, -'.jsonl'.length)}.index`;
}

/** Session identity derived from explicit `sessionId` or the journal file basename + schemaVersion. */
export function sourceIdentityOf(journalPath: string, sessionId?: string): { sessionId: string; schemaVersion: number } {
  return { sessionId: sessionId ?? basename(journalPath, '.jsonl'), schemaVersion: SESSION_SCHEMA_VERSION };
}

export function valueDigestOf(value: unknown): string {
  return createHash('sha256').update(canonicalJson(value), 'utf8').digest('hex');
}

export function foldStateDigest(entries: Iterable<readonly [string, string]>): string {
  const ordered = [...entries].sort((left, right) => (left[0] < right[0] ? -1 : left[0] > right[0] ? 1 : 0));
  const hash = createHash('sha256');
  for (const [id, digest] of ordered) hash.update(`${id}\t${digest}\n`, 'utf8');
  return hash.digest('hex');
}

export function foldRowsLatest(rows: readonly IndexRow[], throughSeq: number): string {
  const latest = new Map<string, string>();
  for (const row of rows) {
    if (row.seq > throughSeq) continue;
    for (const [id, digest] of Object.entries(row.ids)) latest.set(id, digest);
  }
  return foldStateDigest(latest);
}

export function stateDigestOfRecords(records: ReadonlyMap<string, unknown>): string {
  const entries: [string, string][] = [];
  for (const [id, value] of records) entries.push([id, valueDigestOf(value)]);
  return foldStateDigest(entries);
}

export function serializeRows(rows: readonly IndexRow[]): Buffer {
  const lines = rows.map(row => JSON.stringify({ seq: row.seq, offset: row.offset, length: row.length, digest: row.digest, ids: row.ids }));
  return Buffer.from(`${lines.join('\n')}\n`, 'utf8');
}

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
  if (typeof s.sessionId !== 'string' || !Number.isSafeInteger(s.schemaVersion)) return false;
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

function timestampOf(value: bigint | null): string | null {
  return value === null ? null : value.toString();
}

function sameTimestamp(observed: bigint | null, published: string | null): boolean {
  if (observed === null || published === null) return false;
  return observed.toString() === published;
}

function firstLineDigest(head: Buffer): string | null {
  const end = head.indexOf(0x0a);
  if (end < 0) return null;
  return sha256(head.subarray(0, end + 1));
}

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

export function observeSource(journalPath: string, from?: { data: Buffer }): { stat: SourceObservation; initializationCommitDigest: string | null } {
  let size = 0;
  let mtimeNs: bigint | null = null;
  let ctimeNs: bigint | null = null;
  try {
    const stat = statSync(journalPath, { bigint: true });
    size = Number(stat.size);
    mtimeNs = stat.mtimeNs;
    ctimeNs = stat.ctimeNs;
  } catch { /* absent journal */ }
  return { stat: { size, mtimeNs, ctimeNs }, initializationCommitDigest: headDigest(journalPath, from) };
}

export function classifySource(journalPath: string, observation: SourceObservation, options: ClassifyOptions = {}): SourceVerdict {
  const indexDir = indexDirectoryFor(journalPath, options.indexDir);
  let manifest: JournalManifest;
  try {
    const parsed: unknown = JSON.parse(readFileSync(join(indexDir, 'manifest.json'), 'utf8'));
    if (!isManifestShape(parsed)) throw new Error('manifest shape');
    manifest = parsed;
  } catch (error) {
    return reject(isErrno(error, 'ENOENT') ? RejectReason.noManifest : RejectReason.malformedManifest);
  }
  if (manifest.indexVersion !== INDEX_VERSION || manifest.verification.family !== VALIDATION_FAMILY) {
    return reject(RejectReason.unsupportedVersion);
  }
  const identity = sourceIdentityOf(journalPath, options.sessionId);
  if (manifest.session.sessionId !== identity.sessionId || manifest.session.schemaVersion !== identity.schemaVersion) {
    return reject(RejectReason.sessionMismatch);
  }
  if (observation.size < manifest.frontier.offset) return reject(RejectReason.frontierBeyondFile);
  const frontierDigest = options.from !== undefined
    ? frontierLineDigest(options.from.data, 0, manifest.frontier.offset)
    : (() => {
      const windowStart = Math.max(0, manifest.frontier.offset - MAX_LINE_WINDOW);
      const window = readWindow(journalPath, windowStart, manifest.frontier.offset - windowStart);
      return window === null ? null : frontierLineDigest(window, windowStart, manifest.frontier.offset);
    })();
  if (frontierDigest === null || frontierDigest !== manifest.frontier.lineDigest) return reject(RejectReason.frontierLineMismatch);
  const initializationCommitDigest = headDigest(journalPath, options.from);
  if (initializationCommitDigest === null || initializationCommitDigest !== manifest.session.initializationCommitDigest) {
    return reject(RejectReason.initializationMismatch);
  }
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
    if (bytes.length !== manifest.index.bytes || sha256(bytes) !== manifest.index.sha256) {
      return reject(RejectReason.generationDigestMismatch);
    }
    try {
      rows = parseGeneration(bytes);
    } catch {
      return reject(RejectReason.generationMalformed);
    }
    if (!rowsAlignedWithFrontier(rows, manifest)) return reject(RejectReason.generationMalformed);
    if (foldRowsLatest(rows, manifest.frontier.seq) !== manifest.verification.stateDigest) {
      return reject(RejectReason.stateDigestMismatch);
    }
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

function rowsCoverPrefix(rows: readonly IndexRow[]): boolean {
  let offset = 0;
  for (let index = 0; index < rows.length; index += 1) {
    const row = rows[index]!;
    if (row.seq !== index + 1 || row.offset !== offset) return false;
    offset += row.length;
  }
  return true;
}

export function buildManifest(inputs: {
  journalPath: string;
  sessionId?: string;
  rows: readonly IndexRow[];
  generationBytes: Buffer;
  stat: SourceObservation;
}): JournalManifest {
  const rows = inputs.rows;
  const last = rows[rows.length - 1];
  if (last === undefined || rows.length !== last.seq || !rowsCoverPrefix(rows)) {
    throw new Error('publication rows must cover 1..seq from offset 0');
  }
  if (inputs.stat.size !== last.offset + last.length) {
    throw new Error('journal size moved during publication');
  }
  const generation = sha256(inputs.generationBytes);
  const identity = sourceIdentityOf(inputs.journalPath, inputs.sessionId);
  return {
    indexVersion: INDEX_VERSION,
    session: {
      sessionId: identity.sessionId,
      schemaVersion: identity.schemaVersion,
      initializationCommitDigest: rows[0]!.digest,
    },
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

function writeAllSync(fd: number, buffer: Buffer): void {
  let offset = 0;
  while (offset < buffer.length) offset += writeSync(fd, buffer, offset);
}

function fsyncDirectory(path: string): void {
  if (process.platform === 'win32') return;
  const fd = openSync(path, 'r');
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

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
