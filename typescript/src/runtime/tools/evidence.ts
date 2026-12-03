/** Evidence persistence: inline values under the byte bound, artifact files above it. */
import { createHash, randomUUID } from 'node:crypto';
import {
  closeSync,
  constants,
  existsSync,
  fstatSync,
  fsyncSync,
  lstatSync,
  mkdirSync,
  openSync,
  readFileSync,
  renameSync,
  unlinkSync,
  writeSync,
} from 'node:fs';
import { join } from 'node:path';
import { DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES } from '../../definitions/profile.js';
import { ServiceError } from '../../errors/serviceError.js';
import {
  alignUtf8Down,
  clone,
  nextUtf8CodepointEnd,
  persistableReplacer,
  serializedInnerJsonBytes,
} from '../../util/json.js';
import type { CallContinuation, CallEvidence, ContinuationKind } from './records.js';

/** Evidence at or below this serialized size stays inline in the call record. */
export const INLINE_EVIDENCE_BYTES = 8192;

/** The artifact file name shape: its own content digest. */
export const ARTIFACT_REF = /^[0-9a-f]{64}$/;

/** The producer-scoped continuation locator shape: `p1.` plus 64 lowercase hex digits. */
export const CONTINUATION_REF = /^p1\.[0-9a-f]{64}$/;

/** Standalone fallback max page byte budget when model `contextTokens` is unavailable (`64 KiB`). */
export const MAX_READ_BYTES = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES;

/** One bounded artifact page handed back to the model. */
export type ArtifactPage = { artifactRef: string; text: string; nextOffset: number; totalBytes: number; done: boolean };

/** One complete, bounded JSON page and its exact final receipt encoding. */
export type EncodedArtifactPage = { page: ArtifactPage; content: string };

/** Strict UTF-8 decoder that preserves U+FEFF (BOM) even at the start of a slice. */
const UTF8_DECODER = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

function notFound(): ServiceError {
  return new ServiceError('artifact-not-found', 404);
}

function unavailable(): ServiceError {
  return new ServiceError('artifact-unavailable', 503);
}

function invalidArguments(): ServiceError {
  return new ServiceError('invalid-arguments');
}

/** Whether one JSON.stringify input is a non-finite number, including a boxed one.

    The replacer runs before `JSON.stringify` unboxes `Number` objects and
    rewrites `NaN` / `±Infinity` to `null`, so both shapes have to be refused
    here. `-0` is finite and stays. The check is the shared one: `instanceof`
    misses a boxed number from another realm, and a host `valueOf` is not what
    stringify calls when `Symbol.toPrimitive` is set. */
export function nonFiniteNumber(item: unknown): boolean {
  try {
    persistableReplacer('', item);
    return false;
  } catch (error) {
    return error instanceof TypeError && error.message === 'non-finite number';
  }
}

/** Replacer that refuses a value stringify would corrupt, before it unboxes.

    A workflow copies the host value before evidence is written. This copy has
    to use the same node rule as {@link persistableReplacer}: a cross-realm
    boxed `NaN` or a boxed string with a host hook would otherwise become
    `null` or a different string inside the copy, and the later serialize would
    only see the stand-in. `bigint` is left for stringify's own `TypeError`,
    which callers already map to `invalid-evidence`. */
function rejectNonFinite(key: string, item: unknown): unknown {
  try {
    return persistableReplacer(key, item);
  } catch (error) {
    if (error instanceof TypeError && error.message === 'bigint') return item;
    if (error instanceof TypeError) throw new ServiceError('invalid-tool-result');
    throw error;
  }
}

/** Serialize one tool value; a value JSON cannot hold is an invalid result.

    Non-finite numbers are not JSON, and a lone surrogate has no UTF-8 form.
    `JSON.stringify` would spell the numbers as `null` and escape the surrogate.
    Inline evidence keeps the host's original value, so the journal would
    reject the terminal batch (`invalid-json`) while the call stayed `running`.
    Past the inline bound that spelling is the artifact body and the call
    would succeed with a value the host never returned. Boxed `Number` and
    `String` are judged before stringify unboxes them. Refuse before either
    write. Status matches Python: 400. */
export function serialize(value: unknown): string {
  let text: string | undefined;
  try {
    text = JSON.stringify(value, persistableReplacer);
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    throw new ServiceError('invalid-tool-result');
  }
  if (text === undefined) throw new ServiceError('invalid-tool-result');
  return text;
}

/** Independent JSON copy of one host result, refusing values JSON would corrupt.

    A workflow materializes `toJSON` once, while the invocation is still
    valid, and only then checks eligibility and writes evidence. `clone` is
    `JSON.parse(JSON.stringify(...))` and would hand that write a `null` where
    the host returned `NaN` or `±Infinity`. This copy uses the same spelling
    as `clone` for values JSON can hold, and the same `invalid-tool-result`
    refusal as `serialize` for numbers and lone surrogates it cannot, including
    a boxed value whose primitive hooks are not the builtins. A `bigint`
    `TypeError` stays native, so a caller that already maps `TypeError` to
    `invalid-evidence` keeps that code. */
export function jsonCopy(value: unknown): unknown {
  try {
    return JSON.parse(JSON.stringify(value, rejectNonFinite) as string) as unknown;
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    // `bigint` stays a native `TypeError` for the caller that already maps
    // it. A length the engine cannot spell is the same refusal as a number
    // `serialize` cannot store.
    if (error instanceof RangeError) throw new ServiceError('invalid-tool-result');
    throw error;
  }
}

/** The content address of one serialized payload. */
export function digestOf(text: string): string {
  return createHash('sha256').update(text, 'utf8').digest('hex');
}

/** The producer locator of one truncated display.

    `p1.` plus SHA-256 of `p1`, the session id, the call ref and the kind,
    each separated by a NUL. The same inputs always hash the same; a different
    call does not share a locator. This is not a file name — the bytes stay
    under their content digest, and a locator is claimed only from a committed
    call record. */
export function producerRef(sessionId: string, callRef: string, kind: ContinuationKind): string {
  const hash = createHash('sha256');
  hash.update('p1\0', 'utf8');
  hash.update(sessionId, 'utf8');
  hash.update('\0', 'utf8');
  hash.update(callRef, 'utf8');
  hash.update('\0', 'utf8');
  hash.update(kind, 'utf8');
  return `p1.${hash.digest('hex')}`;
}

/** Where one truncated display's bytes live.

    The evidence artifact is reused when its content digest is the display
    text. Otherwise the display's own UTF-8 is stored under that digest.
    The string is not JSON-encoded again: a second spelling would change
    quotes and newlines. Inline evidence is left inline. */
export function addressDisplay(artifactsDir: string, evidence: CallEvidence, display: string): { kind: ContinuationKind; digest: string } {
  const digest = digestOf(display);
  if ('artifactRef' in evidence && evidence.artifactRef === digest) return { kind: 'evidence', digest };
  writeArtifact(artifactsDir, digest, display);
  return { kind: 'projection', digest };
}

/** The content address one value has as an artifact. */
export function refFor(value: unknown): string {
  return digestOf(serialize(value));
}

/** The artifacts directory of one session, derived from its journal path. */
export function artifactsDirOf(journalPath: string): string {
  const sessionDir = journalPath.slice(0, -'.jsonl'.length);
  return join(sessionDir, 'artifacts');
}

/** Persist one artifact file atomically under its content address; idempotent. */
export function writeArtifact(artifactsDir: string, artifactRef: string, text: string): void {
  const path = join(artifactsDir, `${artifactRef}.json`);
  let tempPath: string | undefined;
  try {
    mkdirSync(artifactsDir, { recursive: true });
    if (existsSync(path)) return;
    tempPath = join(artifactsDir, `.artifact-${randomUUID()}.tmp`);
    const body = Buffer.from(text, 'utf8');
    const fd = openSync(tempPath, 'wx');
    try {
      let offset = 0;
      while (offset < body.length) offset += writeSync(fd, body, offset);
      if (process.platform !== 'win32') fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
    renameSync(tempPath, path);
    tempPath = undefined;
  } catch {
    if (tempPath !== undefined) {
      try { unlinkSync(tempPath); } catch { /* ignore cleanup failure */ }
    }
    throw new ServiceError('storage-failed', 503);
  }
}

/** Store one tool result: inline when small, else an immutable artifact file. */
export function storeEvidence(value: unknown, artifactsDir: string): CallEvidence {
  const text = serialize(value);
  const bytes = Buffer.byteLength(text, 'utf8');
  if (bytes <= INLINE_EVIDENCE_BYTES) return { value };
  const artifactRef = digestOf(text);
  writeArtifact(artifactsDir, artifactRef, text);
  return { artifactRef, bytes };
}

/** Persist one inline value as an artifact so a truncation marker can name it.

    Live tool and coordination receipts publish `p1.` links instead; this stays
    only for direct callers of `projectedContent` without a producer locator. */
export function materialize(value: unknown, artifactsDir: string): string {
  const text = serialize(value);
  const artifactRef = digestOf(text);
  writeArtifact(artifactsDir, artifactRef, text);
  return artifactRef;
}

/** Read one artifact's bytes back, verifying its content address. */
export function artifactBytes(artifactsDir: string, artifactRef: string): Buffer {
  if (!ARTIFACT_REF.test(artifactRef)) throw notFound();
  let data: Buffer;
  try {
    data = readFileSync(join(artifactsDir, `${artifactRef}.json`));
  } catch {
    throw notFound();
  }
  if (createHash('sha256').update(data).digest('hex') !== artifactRef) throw notFound();
  return data;
}

/** Read one continuation target's bytes back, verifying both digest and declared length.

    Only called after `p1.` ownership resolved. A missing file, digest
    mismatch, or length mismatch is `artifact-unavailable` (503), never
    conflated with an unaddressable reference (`artifact-not-found`). */
export function continuationBytes(artifactsDir: string, continuation: CallContinuation): Buffer {
  let data: Buffer;
  try {
    data = artifactBytes(artifactsDir, continuation.digest);
  } catch {
    throw unavailable();
  }
  if (data.byteLength !== continuation.bytes) throw unavailable();
  return data;
}

/** Read and encode one final bounded `read_artifact` page for either owned bare or `p1.` references.
 *  Ownership is verified by the caller prior to entry; missing or tampered backing files fail with `503 artifact-unavailable`. */
export function readArtifactPage(
  artifactsDir: string,
  artifactRef: string,
  offset: number,
  limit: number,
  continuation?: CallContinuation,
  maxJsonBytes = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
): EncodedArtifactPage {
  if (!Number.isSafeInteger(offset) || offset < 0) throw invalidArguments();
  if (!Number.isSafeInteger(limit) || limit < 1) throw invalidArguments();
  const effectiveLimit = Math.min(maxJsonBytes, limit);
  let data: Buffer;
  if (continuation === undefined) {
    try {
      data = artifactBytes(artifactsDir, artifactRef);
    } catch {
      throw unavailable();
    }
  } else {
    data = continuationBytes(artifactsDir, continuation);
  }
  return encodeArtifactPage(data, artifactRef, offset, effectiveLimit, maxJsonBytes);
}

/** Build one complete, bounded JSON page from raw UTF-8 bytes.

    The slice satisfies both `effectiveLimit` (clamped to `1..maxJsonBytes`) and
    `maxJsonBytes` (final JSON tool-receipt `serializedInnerJsonBytes` ceiling). Starts
    align forward to a complete code point; ends align backward to a complete
    code point. Starting at EOF returns an empty final page; when `start < totalBytes`
    and `limit` (e.g. `1..3`) is smaller than the first code point width, `maxEnd`
    advances to include that single complete UTF-8 code point so paging never stalls. */
export function encodeArtifactPage(
  data: Buffer,
  artifactRef: string,
  offset: number,
  limit: number,
  maxJsonBytes = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
): EncodedArtifactPage {
  if (!Number.isSafeInteger(offset) || offset < 0) throw invalidArguments();
  if (!Number.isSafeInteger(limit) || limit < 1) throw invalidArguments();
  const effectiveLimit = Math.min(maxJsonBytes, limit);
  const start = alignStart(data, offset);
  if (start === data.length) {
    const empty = buildPage(data, artifactRef, start, start);
    if (empty.serializedBytes > maxJsonBytes) throw invalidArguments();
    return { page: empty.page, content: empty.content };
  }
  let maxEnd = alignEnd(data, start, effectiveLimit);
  if (maxEnd === start) {
    // Advance past one complete UTF-8 code point (1..4 bytes) to guarantee forward progress.
    maxEnd = nextUtf8CodepointEnd(data, start);
  }
  const full = buildPage(data, artifactRef, start, maxEnd);
  if (full.serializedBytes <= maxJsonBytes) return { page: full.page, content: full.content };

  const firstEnd = nextUtf8CodepointEnd(data, start);
  if (firstEnd >= maxEnd) throw invalidArguments();
  const first = buildPage(data, artifactRef, start, firstEnd);
  if (first.serializedBytes > maxJsonBytes) throw invalidArguments();

  let lo = firstEnd;
  let hi = alignUtf8Down(data, maxEnd - 1);
  let best = first;
  while (lo < hi) {
    const midRaw = Math.floor((lo + hi + 1) / 2);
    let mid = alignUtf8Down(data, midRaw);
    if (mid <= lo) mid = nextUtf8CodepointEnd(data, lo);
    const candidate = buildPage(data, artifactRef, start, mid);
    if (candidate.serializedBytes <= maxJsonBytes) {
      best = candidate;
      lo = mid;
    } else {
      hi = alignUtf8Down(data, mid - 1);
    }
  }
  return { page: best.page, content: best.content };
}

function buildPage(
  data: Buffer,
  artifactRef: string,
  start: number,
  end: number,
): { page: ArtifactPage; content: string; serializedBytes: number } {
  const text = UTF8_DECODER.decode(data.subarray(start, end));
  const page: ArtifactPage = { artifactRef, text, nextOffset: end, totalBytes: data.length, done: end >= data.length };
  const content = JSON.stringify(page);
  return { page, content, serializedBytes: serializedInnerJsonBytes(content) };
}

/** Align a requested offset forward to the next whole character.

    A byte inside a multi-byte character is a caller mistake about the offset
    it got; the next character that actually begins there is the only reading
    that makes progress, since a page cannot start mid-character. An offset
    past the end has no such position. */
function alignStart(data: Buffer, offset: number): number {
  if (offset > data.length) throw invalidArguments();
  let start = offset;
  while (start < data.length && (data[start] & 0xc0) === 0x80) start += 1;
  return start;
}

/** The end byte of one slice, shrunk back to a whole character. */
function alignEnd(data: Buffer, start: number, limit: number): number {
  let end = Math.min(data.length, start + limit);
  while (end > start && end < data.length && (data[end] & 0xc0) === 0x80) end -= 1;
  return end;
}

/** Open regular non-symlink artifact file (`lstatSync` + `O_NOFOLLOW` + `fstatSync`) and verify full-file SHA-256.
 *  Throws `503 artifact-unavailable` on missing file, symlink, non-regular file, read error, or hash mismatch. */
export function readVerifiedRegularArtifact(filePath: string, expectedSha256: string): Buffer {
  let fd: number | null = null;
  try {
    const lst = lstatSync(filePath);
    if (!lst.isFile()) {
      throw unavailable();
    }
    const noFollow = typeof constants.O_NOFOLLOW === 'number' ? constants.O_NOFOLLOW : 0;
    fd = openSync(filePath, constants.O_RDONLY | noFollow);
    const fst = fstatSync(fd);
    if (!fst.isFile()) {
      throw unavailable();
    }
    const raw = readFileSync(fd);
    if (createHash('sha256').update(raw).digest('hex') !== expectedSha256) {
      throw unavailable();
    }
    return raw;
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    throw unavailable();
  } finally {
    if (fd !== null) {
      try {
        closeSync(fd);
      } catch {
        // Ignore fd close error after read.
      }
    }
  }
}

/** Read one committed call's full evidence value back, inline or from its artifact.
 *  Missing, symlink, length-mismatched, SHA-256-mismatched, or invalid-JSON external evidence files fail with `503 artifact-unavailable`. */
export function evidenceValue(artifactsDir: string, evidence: CallEvidence): unknown {
  if ('value' in evidence) return clone(evidence.value);
  if (!ARTIFACT_REF.test(evidence.artifactRef)) throw unavailable();
  const data = readVerifiedRegularArtifact(join(artifactsDir, `${evidence.artifactRef}.json`), evidence.artifactRef);
  if (data.byteLength !== evidence.bytes) throw unavailable();
  try {
    return JSON.parse(UTF8_DECODER.decode(data)) as unknown;
  } catch {
    throw unavailable();
  }
}
