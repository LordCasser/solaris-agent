/** Evidence persistence: inline values under the byte bound, artifact files above it. */
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { ServiceError } from '../../errors/serviceError.js';
import { clone, persistableReplacer } from '../../util/json.js';
import type { CallEvidence } from './records.js';

/** Evidence at or below this serialized size stays inline in the call record. */
export const INLINE_EVIDENCE_BYTES = 8192;

/** The artifact file name shape: its own content digest. */
export const ARTIFACT_REF = /^[0-9a-f]{64}$/;

/** One bounded read never returns more than this many bytes. */
export const MAX_READ_BYTES = 8192;

/** One bounded artifact page handed back to the model. */
export type ArtifactPage = { artifactRef: string; text: string; nextOffset: number; done: boolean };

function notFound(): ServiceError {
  return new ServiceError('artifact-not-found', 503);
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

/** The content address one value has as an artifact. */
export function refFor(value: unknown): string {
  return digestOf(serialize(value));
}

/** The artifacts directory of one session, derived from its journal path. */
export function artifactsDirOf(journalPath: string): string {
  const sessionDir = journalPath.slice(0, -'.jsonl'.length);
  return join(sessionDir, 'artifacts');
}

/** Persist one artifact file under its content address; idempotent. */
export function writeArtifact(artifactsDir: string, artifactRef: string, text: string): void {
  const path = join(artifactsDir, `${artifactRef}.json`);
  try {
    mkdirSync(artifactsDir, { recursive: true });
    if (!existsSync(path)) writeFileSync(path, text, 'utf8');
  } catch {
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

/** Persist one inline value as an artifact so a truncation marker can name it. */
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

/** One bounded artifact read, always aligned to whole UTF-8 characters. */
export function readArtifact(artifactsDir: string, artifactRef: string, offset: number, limit: number): ArtifactPage {
  const data = artifactBytes(artifactsDir, artifactRef);
  const start = alignStart(data, offset);
  const end = alignEnd(data, start, limit);
  return { artifactRef, text: sliceText(data, start, end), nextOffset: end, done: end >= data.length };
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

/** Decode one slice; a slice that cannot hold a whole character is an error.

    A successful page that cannot advance is forbidden: when the remaining
    budget does not fit one complete character the read fails instead of
    returning empty text at the same offset. */
function sliceText(data: Buffer, start: number, end: number): string {
  if (end === start && start < data.length) throw invalidArguments();
  return new TextDecoder('utf-8', { fatal: true }).decode(data.subarray(start, end));
}

/** Read one committed call's full evidence value back, inline or from its artifact. */
export function evidenceValue(artifactsDir: string, evidence: CallEvidence): unknown {
  if ('value' in evidence) return clone(evidence.value);
  return JSON.parse(artifactBytes(artifactsDir, evidence.artifactRef).toString('utf8')) as unknown;
}
