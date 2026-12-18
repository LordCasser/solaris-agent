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
import { readFile, type FileHandle } from 'node:fs/promises';
import { basename, join } from 'node:path';
import { SESSION_SCHEMA_VERSION } from '../records/conversation.js';
import type {
  AttemptMeta,
  CallMeta,
  JournalManifestSummary,
  LifecycleMeta,
  MessageMeta,
  RequestMeta,
  RowMeta,
  TimelineRowMeta,
} from '../records/metaIndex.js';
import { canonicalJson, isJsonObject } from '../util/json.js';

export const INDEX_VERSION = 8;
export const VALIDATION_FAMILY = 'journal-dense-v8';
export const PUBLISH_PENDING_BYTES = 1024 * 1024;
export const PUBLISH_PENDING_BATCHES = 128;

const HEX64 = /^[0-9a-f]{64}$/;
const MAX_LINE_WINDOW = 1024 * 1024 + 1;
const VALID_ROLES = new Set(['system', 'user', 'assistant', 'tool', 'event']);
const VALID_LIFECYCLE_KINDS = new Set([
  'turn',
  'sideband',
  'interaction',
  'inbox',
  'pending-directive',
  'conversation',
  'delegation',
  'subtree-close',
  'subtree-reparent',
]);

export type IndexRow = {
  readonly seq: number;
  readonly offset: number;
  readonly length: number;
  readonly digest: string;
  readonly ids: ReadonlyArray<readonly [string, string]>;
  readonly meta?: RowMeta;
};

export type JournalManifest = {
  readonly indexVersion: number;
  readonly session: {
    readonly sessionId: string;
    readonly schemaVersion: number;
    readonly initializationCommitDigest: string;
  };
  readonly frontier: {
    readonly seq: number;
    readonly offset: number;
    readonly lineDigest: string;
    readonly sizeAtPublish: number;
    readonly mtimeNs: string | null;
    readonly ctimeNs: string | null;
  };
  readonly index: { readonly generation: string; readonly sha256: string; readonly bytes: number };
  readonly verification: { readonly family: string; readonly stateDigest: string };
  readonly summary?: JournalManifestSummary;
};

export type SourceObservation = {
  readonly size: number;
  readonly mtimeNs: bigint | null;
  readonly ctimeNs: bigint | null;
};

export type ClassifyOptions = {
  readonly verifyIndex?: boolean;
  readonly statSignals?: boolean;
  readonly from?: { readonly data: Buffer };
  readonly fd?: number;
  readonly fileHandle?: FileHandle;
  readonly readWindowAsync?: (start: number, length: number) => Promise<Buffer | null>;
  readonly limitOffset?: number;
  readonly indexDir?: string;
  readonly sessionId?: string;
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
      readonly kind: 'accept';
      readonly tailCandidate: boolean;
      readonly frontierSeq: number;
      readonly frontierOffset: number;
      readonly manifest: JournalManifest;
      readonly rows?: IndexRow[];
    }
  | { readonly kind: 'reject'; readonly reason: RejectReasonValue };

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
    for (const [id, digest] of row.ids) latest.set(id, digest);
  }
  return foldStateDigest(latest);
}

export function stateDigestOfRecords(records: ReadonlyMap<string, unknown>): string {
  const entries: [string, string][] = [];
  for (const [id, value] of records) entries.push([id, valueDigestOf(value)]);
  return foldStateDigest(entries);
}

export function serializeRows(rows: readonly IndexRow[]): Buffer {
  const lines = rows.map(row =>
    JSON.stringify({
      seq: row.seq,
      offset: row.offset,
      length: row.length,
      digest: row.digest,
      ids: row.ids,
      ...(row.meta === undefined ? {} : { meta: row.meta }),
    }),
  );
  return Buffer.from(`${lines.join('\n')}\n`, 'utf8');
}

function isStringArray(v: unknown): v is string[] {
  return Array.isArray(v) && v.every(item => typeof item === 'string');
}

function validateMessageMeta(raw: unknown): MessageMeta {
  if (!isJsonObject(raw)) throw new Error('message meta');
  if (typeof raw.cid !== 'string' || raw.cid.length === 0) throw new Error('message cid');
  if (typeof raw.index !== 'number' || !Number.isSafeInteger(raw.index) || raw.index < 0) throw new Error('message index');
  if (typeof raw.role !== 'string' || !VALID_ROLES.has(raw.role)) throw new Error('message role');
  if (raw.turnId !== null && typeof raw.turnId !== 'string') throw new Error('message turnId');
  if (raw.createdAt !== null && typeof raw.createdAt !== 'string') throw new Error('message createdAt');
  if (raw.recordedAt !== undefined && typeof raw.recordedAt !== 'string') throw new Error('message recordedAt');
  if (typeof raw.hasToolCalls !== 'boolean') throw new Error('message hasToolCalls');
  if (typeof raw.toolCallCount !== 'number' || !Number.isSafeInteger(raw.toolCallCount) || raw.toolCallCount < 0) throw new Error('message toolCallCount');
  if (typeof raw.contentBytes !== 'number' || !Number.isSafeInteger(raw.contentBytes) || raw.contentBytes < 0) throw new Error('message contentBytes');
  if (typeof raw.preview !== 'string') throw new Error('message preview');
  if (raw.event !== undefined && (typeof raw.event !== 'string' || raw.event.length === 0)) throw new Error('message event');
  if (raw.imageArtifactRefs !== undefined && !isStringArray(raw.imageArtifactRefs)) throw new Error('message imageArtifactRefs');
  if (raw.callRef !== undefined && typeof raw.callRef !== 'string') throw new Error('message callRef');
  if (raw.name !== undefined && typeof raw.name !== 'string') throw new Error('message name');
  if (raw.isError !== undefined && typeof raw.isError !== 'boolean') throw new Error('message isError');
  if (raw.assistantToolCallRefs !== undefined && !isStringArray(raw.assistantToolCallRefs)) throw new Error('message assistantToolCallRefs');
  return raw as unknown as MessageMeta;
}

function validateAttemptMeta(raw: unknown): AttemptMeta {
  if (!isJsonObject(raw)) throw new Error('attempt meta');
  if (typeof raw.key !== 'string' || raw.key.length === 0) throw new Error('attempt key');
  if (typeof raw.ref !== 'string') throw new Error('attempt ref');
  if (typeof raw.number !== 'number' || !Number.isSafeInteger(raw.number) || raw.number < 0) throw new Error('attempt number');
  if (raw.conversationId !== null && typeof raw.conversationId !== 'string') throw new Error('attempt conversationId');
  if (raw.turnId !== null && typeof raw.turnId !== 'string') throw new Error('attempt turnId');
  if (typeof raw.model !== 'string' || typeof raw.purpose !== 'string' || typeof raw.status !== 'string') throw new Error('attempt fields');
  if (raw.usage !== undefined) {
    if (!isJsonObject(raw.usage)) throw new Error('attempt usage');
    for (const v of Object.values(raw.usage)) {
      if (typeof v !== 'number' || !Number.isSafeInteger(v) || v < 0) throw new Error('attempt usage value');
    }
  }
  if (raw.finalFields !== undefined && !isStringArray(raw.finalFields)) throw new Error('attempt finalFields');
  if (raw.malformed !== undefined && raw.malformed !== true) throw new Error('attempt malformed');
  return raw as unknown as AttemptMeta;
}

function validateCallMeta(raw: unknown): CallMeta {
  if (!isJsonObject(raw)) throw new Error('call meta');
  if (typeof raw.callRef !== 'string' || raw.callRef.length === 0) throw new Error('call callRef');
  if (typeof raw.conversationId !== 'string' || typeof raw.turnId !== 'string') throw new Error('call scope');
  if (typeof raw.name !== 'string' || typeof raw.status !== 'string') throw new Error('call status');
  if (typeof raw.dispatchStarted !== 'boolean') throw new Error('call dispatchStarted');
  if (typeof raw.changeIndex !== 'number' || !Number.isSafeInteger(raw.changeIndex) || raw.changeIndex < 0) throw new Error('call changeIndex');
  if (raw.isAdmittedSearchTools !== undefined && raw.isAdmittedSearchTools !== true) throw new Error('call admitted');
  if (raw.admittedToolNames !== undefined && !isStringArray(raw.admittedToolNames)) throw new Error('call admittedToolNames');
  if (raw.p1 !== undefined && typeof raw.p1 !== 'string') throw new Error('call p1');
  if (raw.continuationKind !== undefined && raw.continuationKind !== 'evidence' && raw.continuationKind !== 'projection') {
    throw new Error('call continuationKind');
  }
  if (
    raw.continuationBytes !== undefined
    && (typeof raw.continuationBytes !== 'number' || !Number.isSafeInteger(raw.continuationBytes) || raw.continuationBytes < 0)
  ) {
    throw new Error('call continuationBytes');
  }
  if (raw.continuationDigest !== undefined && typeof raw.continuationDigest !== 'string') throw new Error('call continuationDigest');
  if (raw.evidenceArtifactRef !== undefined && typeof raw.evidenceArtifactRef !== 'string') throw new Error('call evidenceArtifactRef');
  if (raw.argsArtifactRef !== undefined && typeof raw.argsArtifactRef !== 'string') throw new Error('call argsArtifactRef');
  if (
    raw.argumentsBytes !== undefined
    && (typeof raw.argumentsBytes !== 'number' || !Number.isSafeInteger(raw.argumentsBytes) || raw.argumentsBytes < 0)
  ) {
    throw new Error('call argumentsBytes');
  }
  if (raw.argumentsOversized !== undefined && raw.argumentsOversized !== true) throw new Error('call argumentsOversized');
  if (raw.preparedArtifactRef !== undefined && typeof raw.preparedArtifactRef !== 'string') throw new Error('call preparedArtifactRef');
  if (raw.receiptImageRefs !== undefined && !isStringArray(raw.receiptImageRefs)) throw new Error('call receiptImageRefs');
  if (raw.isOwnArtifact !== undefined && raw.isOwnArtifact !== true) throw new Error('call isOwnArtifact');
  if (raw.isResultProducer !== undefined && raw.isResultProducer !== true) throw new Error('call isResultProducer');
  if (raw.hasSchedule !== undefined && raw.hasSchedule !== true) throw new Error('call hasSchedule');
  if (raw.scheduleTerminalOrder !== undefined && (typeof raw.scheduleTerminalOrder !== 'number' || !Number.isSafeInteger(raw.scheduleTerminalOrder))) {
    throw new Error('call scheduleTerminalOrder');
  }
  return raw as unknown as CallMeta;
}

function validateRequestMeta(raw: unknown): RequestMeta {
  if (!isJsonObject(raw)) throw new Error('request meta');
  if (typeof raw.requestRef !== 'string' || raw.requestRef.length === 0) throw new Error('request ref');
  if (raw.conversationId !== null && typeof raw.conversationId !== 'string') throw new Error('request cid');
  if (raw.turnId !== null && typeof raw.turnId !== 'string') throw new Error('request turnId');
  if (typeof raw.model !== 'string' || typeof raw.purpose !== 'string') throw new Error('request model');
  if (typeof raw.hasResult !== 'boolean') throw new Error('request hasResult');
  if (raw.resultBodyArtifactRef !== undefined && (typeof raw.resultBodyArtifactRef !== 'string' || !HEX64.test(raw.resultBodyArtifactRef))) {
    throw new Error('request resultBodyArtifactRef');
  }
  if (raw.hasAnnouncedToolPool !== undefined && raw.hasAnnouncedToolPool !== true) throw new Error('request pool');
  if (raw.createdAt !== undefined && typeof raw.createdAt !== 'string') throw new Error('request createdAt');
  if (raw.replaces !== undefined && typeof raw.replaces !== 'string') throw new Error('request replaces');
  if (
    raw.estimatedInputTokens !== undefined
    && (typeof raw.estimatedInputTokens !== 'number' || !Number.isSafeInteger(raw.estimatedInputTokens) || raw.estimatedInputTokens < 0)
  ) {
    throw new Error('request estimatedInputTokens');
  }
  if (raw.modelBindingHash !== undefined && typeof raw.modelBindingHash !== 'string') {
    throw new Error('request modelBindingHash');
  }
  return raw as unknown as RequestMeta;
}

function validateLifecycleMeta(raw: unknown): LifecycleMeta {
  if (!isJsonObject(raw)) throw new Error('lifecycle meta');
  if (typeof raw.id !== 'string' || raw.id.length === 0) throw new Error('lifecycle id');
  if (typeof raw.kind !== 'string' || !VALID_LIFECYCLE_KINDS.has(raw.kind)) throw new Error('lifecycle kind');
  if (typeof raw.cid !== 'string' || typeof raw.status !== 'string') throw new Error('lifecycle fields');
  if (raw.wake !== undefined && typeof raw.wake !== 'string') throw new Error('lifecycle wake');
  if (raw.hasArtifacts !== undefined && raw.hasArtifacts !== true) throw new Error('lifecycle hasArtifacts');
  if (raw.maxTs !== undefined && typeof raw.maxTs !== 'string') throw new Error('lifecycle maxTs');
  if (raw.profileKey !== undefined && typeof raw.profileKey !== 'string') throw new Error('lifecycle profileKey');
  if (raw.model !== undefined && typeof raw.model !== 'string') throw new Error('lifecycle model');
  if (raw.instructionPreset !== undefined && typeof raw.instructionPreset !== 'string') throw new Error('lifecycle instructionPreset');
  if (raw.settlePreset !== undefined && typeof raw.settlePreset !== 'string') throw new Error('lifecycle settlePreset');
  if (raw.loadedSkills !== undefined && !isStringArray(raw.loadedSkills)) throw new Error('lifecycle loadedSkills');
  if (raw.delegatorCid !== undefined && typeof raw.delegatorCid !== 'string') throw new Error('lifecycle delegatorCid');
  if (raw.delegatorTurnId !== undefined && typeof raw.delegatorTurnId !== 'string') throw new Error('lifecycle delegatorTurnId');
  if (raw.deliveredToDelegator !== undefined && typeof raw.deliveredToDelegator !== 'boolean') throw new Error('lifecycle deliveredToDelegator');
  if (raw.observedByDelegator !== undefined && typeof raw.observedByDelegator !== 'boolean') throw new Error('lifecycle observedByDelegator');
  return raw as unknown as LifecycleMeta;
}

function validateTimelineEntryList(raw: unknown, prefix: string): readonly { readonly id: string; readonly value: Record<string, unknown> }[] {
  if (!Array.isArray(raw)) throw new Error(`timeline ${prefix} list`);
  const out: { readonly id: string; readonly value: Record<string, unknown> }[] = [];
  for (const item of raw) {
    if (!isJsonObject(item) || typeof item.id !== 'string' || !item.id.startsWith(prefix) || !isJsonObject(item.value)) {
      throw new Error(`timeline ${prefix} item`);
    }
    out.push({ id: item.id, value: item.value });
  }
  return out;
}

function validateTimelineRowMeta(raw: unknown): TimelineRowMeta {
  if (!isJsonObject(raw)) throw new Error('meta.timeline');
  const nodes = raw.nodes === undefined ? undefined : validateTimelineEntryList(raw.nodes, 'node:');
  const branches = raw.branches === undefined ? undefined : validateTimelineEntryList(raw.branches, 'branch:');
  const points = raw.points === undefined ? undefined : validateTimelineEntryList(raw.points, 'point:');
  let current: Record<string, unknown> | undefined;
  if (raw.current !== undefined) {
    if (!isJsonObject(raw.current)) throw new Error('timeline current');
    current = raw.current;
  }
  return {
    ...(nodes === undefined ? {} : { nodes }),
    ...(branches === undefined ? {} : { branches }),
    ...(points === undefined ? {} : { points }),
    ...(current === undefined ? {} : { current }),
  };
}

function validateRowMeta(raw: unknown): RowMeta {
  if (!isJsonObject(raw)) throw new Error('row meta must be an object');
  let messages: MessageMeta[] | undefined;
  let attempts: AttemptMeta[] | undefined;
  let calls: CallMeta[] | undefined;
  let requests: RequestMeta[] | undefined;
  let lifecycle: LifecycleMeta[] | undefined;
  let timeline: TimelineRowMeta | undefined;
  if (raw.messages !== undefined) {
    if (!Array.isArray(raw.messages)) throw new Error('meta.messages');
    messages = raw.messages.map(validateMessageMeta);
  }
  if (raw.attempts !== undefined) {
    if (!Array.isArray(raw.attempts)) throw new Error('meta.attempts');
    attempts = raw.attempts.map(validateAttemptMeta);
  }
  if (raw.calls !== undefined) {
    if (!Array.isArray(raw.calls)) throw new Error('meta.calls');
    calls = raw.calls.map(validateCallMeta);
  }
  if (raw.requests !== undefined) {
    if (!Array.isArray(raw.requests)) throw new Error('meta.requests');
    requests = raw.requests.map(validateRequestMeta);
  }
  if (raw.lifecycle !== undefined) {
    if (!Array.isArray(raw.lifecycle)) throw new Error('meta.lifecycle');
    lifecycle = raw.lifecycle.map(validateLifecycleMeta);
  }
  if (raw.timeline !== undefined) {
    timeline = validateTimelineRowMeta(raw.timeline);
  }
  return {
    ...(messages === undefined ? {} : { messages }),
    ...(attempts === undefined ? {} : { attempts }),
    ...(calls === undefined ? {} : { calls }),
    ...(requests === undefined ? {} : { requests }),
    ...(lifecycle === undefined ? {} : { lifecycle }),
    ...(timeline === undefined ? {} : { timeline }),
  };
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
    if (!Array.isArray(record.ids)) throw new Error('row ids must be ordered pairs array');
    const seen = new Set<string>();
    const ids: Array<readonly [string, string]> = [];
    for (const entry of record.ids) {
      if (!Array.isArray(entry) || entry.length !== 2) throw new Error('row id pair');
      const [id, digest] = entry as [unknown, unknown];
      if (typeof id !== 'string' || id.length === 0 || typeof digest !== 'string' || !HEX64.test(digest)) {
        throw new Error('row id digest');
      }
      if (seen.has(id)) throw new Error('duplicate id in row');
      seen.add(id);
      ids.push([id, digest]);
    }
    const meta = record.meta === undefined ? undefined : validateRowMeta(record.meta);
    rows.push({
      seq: record.seq,
      offset: record.offset,
      length: record.length,
      digest: record.digest,
      ids,
      ...(meta === undefined ? {} : { meta }),
    });
  }
  return rows;
}

function isSummaryShape(value: unknown): value is JournalManifestSummary {
  if (!isJsonObject(value)) return false;
  if (typeof value.createdAt !== 'string' || value.createdAt.length === 0) return false;
  if (typeof value.updatedAt !== 'string' || value.updatedAt.length === 0) return false;
  if (typeof value.rootProfileId !== 'string') return false;
  if (typeof value.foregroundConversationId !== 'string' || value.foregroundConversationId.length === 0) return false;
  if (!isJsonObject(value.conversationMessageCounts)) return false;
  for (const count of Object.values(value.conversationMessageCounts)) {
    if (typeof count !== 'number' || !Number.isSafeInteger(count) || count < 0) return false;
  }
  if (value.activeBranchId !== undefined && value.activeBranchId !== null && typeof value.activeBranchId !== 'string') {
    return false;
  }
  if (value.metadata !== undefined && !isJsonObject(value.metadata)) return false;
  return true;
}

export function isManifestShape(value: unknown): value is JournalManifest {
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
  if (manifest.summary !== undefined && !isSummaryShape(manifest.summary)) return false;
  return true;
}

function timestampOf(value: bigint | null): string | null {
  return value === null ? null : value.toString();
}

/** Windows-safe stat signal verification: always checks `mtimeNs`, and only checks `ctimeNs` when both
 *  the current OS observation and the published manifest carry `ctimeNs`. */
export function checkStatSignals(
  observation: SourceObservation,
  frontier: JournalManifest['frontier'],
): RejectReasonValue | null {
  if (observation.mtimeNs === null || frontier.mtimeNs === null || observation.mtimeNs.toString() !== frontier.mtimeNs) {
    return RejectReason.mtimeChanged;
  }
  if (observation.ctimeNs !== null && frontier.ctimeNs !== null && observation.ctimeNs.toString() !== frontier.ctimeNs) {
    return RejectReason.ctimeChanged;
  }
  return null;
}

export function firstLineDigest(head: Buffer): string | null {
  const end = head.indexOf(0x0a);
  if (end < 0) return null;
  return sha256(head.subarray(0, end + 1));
}

export function frontierLineDigest(window: Buffer, windowStart: number, frontierOffset: number): string | null {
  const end = frontierOffset - windowStart;
  if (end < 2 || end > window.length || window[end - 1] !== 0x0a) return null;
  const start = window.lastIndexOf(0x0a, end - 2) + 1;
  if (end - start > MAX_LINE_WINDOW) return null;
  return sha256(window.subarray(start, end));
}

function readWindowSyncFromFd(fd: number, start: number, length: number): Buffer | null {
  if (length <= 0) return Buffer.alloc(0);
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
  }
}

async function readWindowAsyncFromHandle(handle: FileHandle, start: number, length: number): Promise<Buffer | null> {
  if (length <= 0) return Buffer.alloc(0);
  try {
    const window = Buffer.alloc(length);
    let read = 0;
    while (read < length) {
      const { bytesRead } = await handle.read(window, read, length - read, start + read);
      if (bytesRead === 0) break;
      read += bytesRead;
    }
    return window.subarray(0, read);
  } catch {
    return null;
  }
}

function readWindow(journalPath: string, start: number, length: number, fd?: number): Buffer | null {
  if (fd !== undefined) return readWindowSyncFromFd(fd, start, length);
  let opened: number;
  try {
    opened = openSync(journalPath, 'r');
  } catch {
    return null;
  }
  try {
    return readWindowSyncFromFd(opened, start, length);
  } finally {
    closeSync(opened);
  }
}

function headDigest(journalPath: string, options: ClassifyOptions): string | null {
  const limit = options.limitOffset;
  if (options.from !== undefined) {
    const bound = limit === undefined ? options.from.data.length : Math.min(options.from.data.length, limit);
    return firstLineDigest(options.from.data.subarray(0, Math.min(bound, MAX_LINE_WINDOW)));
  }
  const len = limit === undefined ? MAX_LINE_WINDOW : Math.min(limit, MAX_LINE_WINDOW);
  const head = readWindow(journalPath, 0, len, options.fd);
  return head === null ? null : firstLineDigest(head);
}

export function observeSource(
  journalPath: string,
  from?: { readonly data: Buffer },
  fd?: number,
): { stat: SourceObservation; initializationCommitDigest: string | null } {
  let size = 0;
  let mtimeNs: bigint | null = null;
  let ctimeNs: bigint | null = null;
  try {
    const stat = statSync(journalPath, { bigint: true });
    size = Number(stat.size);
    mtimeNs = stat.mtimeNs;
    ctimeNs = stat.ctimeNs;
  } catch { /* absent journal */ }
  return {
    stat: { size, mtimeNs, ctimeNs },
    initializationCommitDigest: headDigest(journalPath, { from, fd }),
  };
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
  const effectiveSize = options.limitOffset === undefined ? observation.size : Math.min(observation.size, options.limitOffset);
  if (effectiveSize < manifest.frontier.offset) return reject(RejectReason.frontierBeyondFile);
  const frontierDigest = options.from !== undefined
    ? frontierLineDigest(options.from.data, 0, manifest.frontier.offset)
    : (() => {
      const windowStart = Math.max(0, manifest.frontier.offset - MAX_LINE_WINDOW);
      const window = readWindow(journalPath, windowStart, manifest.frontier.offset - windowStart, options.fd);
      return window === null ? null : frontierLineDigest(window, windowStart, manifest.frontier.offset);
    })();
  if (frontierDigest === null || frontierDigest !== manifest.frontier.lineDigest) return reject(RejectReason.frontierLineMismatch);
  const initializationCommitDigest = headDigest(journalPath, options);
  if (initializationCommitDigest === null || initializationCommitDigest !== manifest.session.initializationCommitDigest) {
    return reject(RejectReason.initializationMismatch);
  }
  if (observation.size === manifest.frontier.offset && options.statSignals === true) {
    const statRejection = checkStatSignals(observation, manifest.frontier);
    if (statRejection !== null) return reject(statRejection);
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
    tailCandidate: effectiveSize > manifest.frontier.offset,
    frontierSeq: manifest.frontier.seq,
    frontierOffset: manifest.frontier.offset,
    manifest,
    ...(rows === undefined ? {} : { rows }),
  };
}

/** Non-blocking async classification using `fs/promises` + pinned `FileHandle` (never reads the full journal). */
export async function classifySourceAsync(
  journalPath: string,
  observation: SourceObservation,
  options: ClassifyOptions = {},
): Promise<SourceVerdict> {
  const indexDir = indexDirectoryFor(journalPath, options.indexDir);
  let manifest: JournalManifest;
  try {
    const raw = await readFile(join(indexDir, 'manifest.json'), 'utf8');
    const parsed: unknown = JSON.parse(raw);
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
  const effectiveSize = options.limitOffset === undefined ? observation.size : Math.min(observation.size, options.limitOffset);
  if (effectiveSize < manifest.frontier.offset) return reject(RejectReason.frontierBeyondFile);

  let frontierDigest: string | null;
  let initializationCommitDigest: string | null;
  if (options.from !== undefined) {
    frontierDigest = frontierLineDigest(options.from.data, 0, manifest.frontier.offset);
    const bound = Math.min(options.from.data.length, effectiveSize, MAX_LINE_WINDOW);
    initializationCommitDigest = firstLineDigest(options.from.data.subarray(0, bound));
  } else if (options.readWindowAsync !== undefined) {
    const windowStart = Math.max(0, manifest.frontier.offset - MAX_LINE_WINDOW);
    const fWin = await options.readWindowAsync(windowStart, manifest.frontier.offset - windowStart);
    frontierDigest = fWin === null ? null : frontierLineDigest(fWin, windowStart, manifest.frontier.offset);
    const hWin = await options.readWindowAsync(0, Math.min(effectiveSize, MAX_LINE_WINDOW));
    initializationCommitDigest = hWin === null ? null : firstLineDigest(hWin);
  } else if (options.fileHandle !== undefined) {
    const windowStart = Math.max(0, manifest.frontier.offset - MAX_LINE_WINDOW);
    const fWin = await readWindowAsyncFromHandle(options.fileHandle, windowStart, manifest.frontier.offset - windowStart);
    frontierDigest = fWin === null ? null : frontierLineDigest(fWin, windowStart, manifest.frontier.offset);
    const hWin = await readWindowAsyncFromHandle(options.fileHandle, 0, Math.min(effectiveSize, MAX_LINE_WINDOW));
    initializationCommitDigest = hWin === null ? null : firstLineDigest(hWin);
  } else {
    const windowStart = Math.max(0, manifest.frontier.offset - MAX_LINE_WINDOW);
    const fWin = readWindow(journalPath, windowStart, manifest.frontier.offset - windowStart, options.fd);
    frontierDigest = fWin === null ? null : frontierLineDigest(fWin, windowStart, manifest.frontier.offset);
    initializationCommitDigest = headDigest(journalPath, options);
  }

  if (frontierDigest === null || frontierDigest !== manifest.frontier.lineDigest) {
    return reject(RejectReason.frontierLineMismatch);
  }
  if (initializationCommitDigest === null || initializationCommitDigest !== manifest.session.initializationCommitDigest) {
    return reject(RejectReason.initializationMismatch);
  }
  if (observation.size === manifest.frontier.offset && options.statSignals === true) {
    const statRejection = checkStatSignals(observation, manifest.frontier);
    if (statRejection !== null) return reject(statRejection);
  }
  let rows: IndexRow[] | undefined;
  if (options.verifyIndex === true) {
    let bytes: Buffer;
    try {
      bytes = await readFile(join(indexDir, 'g', `${manifest.index.generation}.idx`));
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
    tailCandidate: effectiveSize > manifest.frontier.offset,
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
  readonly journalPath: string;
  readonly sessionId?: string;
  readonly rows: readonly IndexRow[];
  readonly generationBytes: Buffer;
  readonly stat: SourceObservation;
  readonly summary?: JournalManifestSummary;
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
    ...(inputs.summary === undefined ? {} : { summary: inputs.summary }),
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
  const genDir = join(indexDir, 'g');
  mkdirSync(genDir, { recursive: true });
  const target = join(genDir, `${generation}.idx`);
  let fd: number;
  try {
    fd = openSync(target, 'wx');
  } catch (error) {
    if (!isErrno(error, 'EEXIST')) throw error;
    // Verify the existing generation file matches its content hash before trusting it;
    // if tampered or corrupted on disk, atomically heal it via temp file + rename.
    try {
      const existing = readFileSync(target);
      if (existing.length === bytes.length && sha256(existing) === generation) return;
    } catch {
      // Fall through to atomic replacement.
    }
    const tmp = join(genDir, `.tmp-${generation}-${process.pid}-${Date.now()}.idx`);
    const tfd = openSync(tmp, 'wx');
    try {
      writeAllSync(tfd, bytes);
      fsyncSync(tfd);
    } finally {
      closeSync(tfd);
    }
    renameSync(tmp, target);
    fsyncDirectory(genDir);
    return;
  }
  try {
    writeAllSync(fd, bytes);
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
  fsyncDirectory(genDir);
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

/** Retain the latest 2 generation `.idx` files (`keep` + previous generation) to prevent TOCTOU `ENOENT`
 *  on concurrent lock-free readers (`inspectSession` / `listSessionSummaries`) during live index rotation. */
export function cleanupGenerations(indexDir: string, keep: string, previousKeep?: string): void {
  const directory = join(indexDir, 'g');
  let entries: string[];
  try {
    entries = readdirSync(directory);
  } catch {
    return;
  }
  const keepNames = new Set<string>([`${keep}.idx`]);
  if (previousKeep !== undefined && previousKeep !== keep && entries.includes(`${previousKeep}.idx`)) {
    keepNames.add(`${previousKeep}.idx`);
  } else {
    const others = entries
      .filter(name => name.endsWith('.idx') && !keepNames.has(name))
      .map(name => {
        let mtimeMs = 0;
        try {
          mtimeMs = statSync(join(directory, name)).mtimeMs;
        } catch {
          mtimeMs = 0;
        }
        return { name, mtimeMs };
      })
      .sort((a, b) => b.mtimeMs - a.mtimeMs || (a.name < b.name ? 1 : -1));
    if (others.length > 0) {
      keepNames.add(others[0]!.name);
    }
  }
  for (const entry of entries) {
    if (keepNames.has(entry)) continue;
    try {
      unlinkSync(join(directory, entry));
    } catch { /* best effort */ }
  }
}
