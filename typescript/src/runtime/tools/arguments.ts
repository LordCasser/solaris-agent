/** Tool arguments: the validated snapshot and its single persisted copy.

    Per call the chain is fixed: parse+schema first, then the declared `parse`
    conversion, then the same schema over its result. A result that cannot be
    persisted fails instead of being spelled as a JSON stand-in, so execution
    only ever sees a schema-conforming, independent snapshot. That snapshot is
    what the approval/policy hook and the dispatch both receive.

    In v0.15.0 the durability boundary for `call:<ref>` and the model-replay
    budget for `conv:<cid>:msg:<idx>.toolCalls[].arguments` are decoupled:
    - `call:<ref>.rawArguments` (and `prepared`) retain the 64 KiB offload
      boundary: serialized payloads >64 KiB are written once as content-addressed
      artifacts beside the journal and replaced on `call:<ref>` with
      `{argumentsRef, bytes}` / `{preparedRef, bytes}`, preserving `read_artifact`
      and `inspectRawArguments` semantics.
    - `conv:<cid>:msg:<idx>.toolCalls[].arguments` is budgeted independently by
      `selectMessageToolArguments`: non-oversized calls up to 256 KiB serialized
      (within the batch budget minus actual Commit 1 overhead) are preserved 100%
      verbatim for lossless model replay, while oversized or over-budget calls
      degrade deterministically via `summarizeToolArguments` / `minimalArgumentSummary`
      to compact valid JSON summaries (Tier-1 <= 8 KiB, Tier-2 minimal). */
import { join } from 'node:path';
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import {
  canPersist,
  clone,
  isJsonObject,
  parseStrictFiniteJson,
  persistableReplacer,
  sanitizeUtf8String,
  serializedInnerJsonBytes,
  serializedPrefix,
} from '../../util/json.js';
import {
  ARTIFACT_REF,
  artifactBytes,
  digestOf,
  readVerifiedRegularArtifact,
  serialize,
  writeArtifact,
} from './evidence.js';
import type { Schema } from './schema.js';
import { argumentViolation } from './schema.js';

/** Arguments at or below this serialized size stay inline in `call:<ref>.rawArguments`. */
export const ARGUMENTS_INLINE_BYTES = 64 * 1024;

/** The pre-dispatch bound: larger arguments are refused, never dispatched. */
export const ARGUMENTS_MAX_BYTES = 1024 * 1024;

/** Per-call verbatim inline cap (in `serializedInnerJsonBytes`) on `conv:*:msg:*.toolCalls[].arguments`. */
export const MESSAGE_TOOL_ARGUMENTS_INLINE_BYTES = 262_144;

/** Upper cap on total serialized `msg.toolCalls[].arguments` in a single `BatchAdmit`. */
export const BATCH_MESSAGE_ARGUMENTS_BUDGET_BYTES = 393_216;

/** Total serialized Commit 1 / `BatchAdmit` row target (leaves 128 KiB headroom below `MAX_RECORD_BYTES = 1 MiB`). */
export const BATCH_ADMIT_ROW_CAP_BYTES = 917_504;

/** Tier-1 argument summary bounds (identical across TypeScript, Python, and Rust). */
export const ARG_SUMMARY_MAX_FIELD_BYTES = 512;
export const ARG_SUMMARY_MAX_SCALARS_BYTES = 4_096;
export const ARG_SUMMARY_MAX_OMITTED_NAMES = 64;
export const ARG_SUMMARY_MAX_OMITTED_KEY_BYTES = 128;
export const ARG_SUMMARY_MAX_OMITTED_TOTAL_BYTES = 2_048;
export const ARG_SUMMARY_MAX_TOTAL_BYTES = 8_192;
export const ARG_SUMMARY_INVALID_PREVIEW_BYTES = 1_024;
export const ARG_SUMMARY_PARSE_LIMIT_BYTES = 2_097_152;

export { serializedInnerJsonBytes };

const ARG_SUMMARY_MAX_ENTRY_BYTES = 640;

const RESERVED_SUMMARY_KEYS: ReadonlySet<string> = new Set([
  '_argumentsTruncated',
  '_argumentsOversized',
  '_invalidJsonArguments',
  '_totalBytes',
  '_omittedFields',
  '_omittedFieldCount',
  '_artifactRef',
  '_nonObject',
  '_preview',
]);

function compareUtf8CodePoint(a: string, b: string): number {
  const cmp = Buffer.compare(Buffer.from(a, 'utf8'), Buffer.from(b, 'utf8'));
  if (cmp !== 0) return cmp;
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Tier-2 minimal deterministic valid JSON summary (`<= 160` bytes). */
export function minimalArgumentSummary(
  totalBytes: number,
  isOversized: boolean,
  artifactRef?: string,
): string {
  const out: Record<string, unknown> = {
    ...(isOversized ? { _argumentsOversized: true } : { _argumentsTruncated: true }),
    _totalBytes: totalBytes,
    ...(artifactRef !== undefined && !isOversized ? { _artifactRef: artifactRef } : {}),
  };
  return JSON.stringify(out);
}

/** Tier-1 deterministic valid JSON summary (`serializedInnerJsonBytes <= 8,192`), preserving short top-level scalars
 *  (e.g. `file_path`, `command`, `path`) in Unicode code-point order plus explicit omission/truncation metadata. */
export function summarizeToolArguments(
  rawArguments: string,
  options: { readonly isOversized: boolean; readonly artifactRef?: string },
): string {
  const { isOversized, artifactRef } = options;
  const totalBytes = Buffer.byteLength(rawArguments, 'utf8');
  if (totalBytes > ARG_SUMMARY_PARSE_LIMIT_BYTES) {
    return minimalArgumentSummary(totalBytes, isOversized, artifactRef);
  }

  const parsed = parseStrictFiniteJson(rawArguments);
  if (!parsed.ok) {
    const preview = serializedPrefix(rawArguments, ARG_SUMMARY_INVALID_PREVIEW_BYTES);
    const out: Record<string, unknown> = {
      _invalidJsonArguments: true,
      ...(isOversized ? { _argumentsOversized: true } : {}),
      _totalBytes: totalBytes,
      _preview: preview,
      ...(artifactRef !== undefined && !isOversized ? { _artifactRef: artifactRef } : {}),
    };
    return JSON.stringify(out);
  }

  if (!isJsonObject(parsed.value)) {
    const out: Record<string, unknown> = {
      ...(isOversized ? { _argumentsOversized: true } : { _argumentsTruncated: true }),
      _totalBytes: totalBytes,
      _nonObject: true,
      ...(artifactRef !== undefined && !isOversized ? { _artifactRef: artifactRef } : {}),
    };
    return JSON.stringify(out);
  }

  // Use a null-prototype object so keys like `"__proto__"` are serialized as ordinary own JSON keys.
  const out = Object.create(null) as Record<string, unknown>;
  let preservedBytes = 0;
  const omittedAll: string[] = [];
  const keys = Object.keys(parsed.value).sort(compareUtf8CodePoint);

  for (const key of keys) {
    if (RESERVED_SUMMARY_KEYS.has(key)) {
      omittedAll.push(key);
      continue;
    }
    const val = parsed.value[key];
    const isShortScalar =
      val === null
      || typeof val === 'boolean'
      || (typeof val === 'number' && Number.isFinite(val))
      || (typeof val === 'string' && serializedInnerJsonBytes(val) <= ARG_SUMMARY_MAX_FIELD_BYTES);
    if (isShortScalar) {
      const entryBytes =
        Buffer.byteLength(JSON.stringify(key), 'utf8')
        + Buffer.byteLength(JSON.stringify(val), 'utf8')
        + 2;
      if (entryBytes <= ARG_SUMMARY_MAX_ENTRY_BYTES && preservedBytes + entryBytes <= ARG_SUMMARY_MAX_SCALARS_BYTES) {
        out[key] = val;
        preservedBytes += entryBytes;
        continue;
      }
    }
    omittedAll.push(key);
  }

  if (isOversized) out._argumentsOversized = true;
  else out._argumentsTruncated = true;
  out._totalBytes = totalBytes;
  if (artifactRef !== undefined && !isOversized) out._artifactRef = artifactRef;

  if (omittedAll.length > 0) {
    const listed: string[] = [];
    let omittedBytes = 2; // `[]`
    const maxNames = Math.min(omittedAll.length, ARG_SUMMARY_MAX_OMITTED_NAMES);
    for (let i = 0; i < maxNames; i += 1) {
      const safeK = serializedPrefix(omittedAll[i]!, ARG_SUMMARY_MAX_OMITTED_KEY_BYTES);
      const itemBytes = serializedInnerJsonBytes(safeK) + 3; // `""` + `,`
      if (omittedBytes + itemBytes > ARG_SUMMARY_MAX_OMITTED_TOTAL_BYTES) break;
      listed.push(safeK);
      omittedBytes += itemBytes;
    }
    if (listed.length > 0) out._omittedFields = listed;
    if (listed.length < omittedAll.length) out._omittedFieldCount = omittedAll.length;
  }

  const res = JSON.stringify(out);
  if (serializedInnerJsonBytes(res) > ARG_SUMMARY_MAX_TOTAL_BYTES) {
    return minimalArgumentSummary(totalBytes, isOversized, artifactRef);
  }
  return res;
}

export type MessageToolArgumentCandidate = {
  readonly rawArguments: string;
  readonly isOversized: boolean;
  readonly artifactRef?: string;
};

/** Select persisted `conv:<cid>:msg:<idx>.toolCalls[].arguments` strings for one `BatchAdmit` commit.
 *  Keeps all non-oversized calls `<= 256 KiB` serialized 100% verbatim whenever the batch fits within
 *  `min(384 KiB, max(0, 896 KiB - fixedCommitOverhead))`, degrading overflow entries deterministically
 *  to Tier-1 (`<= 8 KiB`) or Tier-2 (~130 B) valid JSON summaries while preserving smaller calls first. */
export function selectMessageToolArguments(
  entries: readonly MessageToolArgumentCandidate[],
  fixedCommitOverhead: number,
): string[] {
  const n = entries.length;
  if (n === 0) return [];
  const out = new Array<string>(n);
  let remainingBatchBudget = Math.max(
    0,
    Math.min(BATCH_MESSAGE_ARGUMENTS_BUDGET_BYTES, BATCH_ADMIT_ROW_CAP_BYTES - fixedCommitOverhead),
  );

  const rawSer = new Array<number>(n);
  const forced: number[] = [];
  const eligible: number[] = [];

  for (let i = 0; i < n; i += 1) {
    const entry = entries[i]!;
    const ser = serializedInnerJsonBytes(entry.rawArguments);
    rawSer[i] = ser;
    if (!entry.isOversized && ser <= MESSAGE_TOOL_ARGUMENTS_INLINE_BYTES) {
      eligible.push(i);
    } else {
      forced.push(i);
    }
  }

  if (forced.length > 0) {
    const t1 = new Map<number, string>();
    const t2 = new Map<number, string>();
    let forcedT1Total = 0;
    let forcedT2Total = 0;
    for (const i of forced) {
      const entry = entries[i]!;
      const totalBytes = Buffer.byteLength(entry.rawArguments, 'utf8');
      const s1 = summarizeToolArguments(entry.rawArguments, {
        isOversized: entry.isOversized,
        artifactRef: entry.artifactRef,
      });
      const s2 = minimalArgumentSummary(totalBytes, entry.isOversized, entry.artifactRef);
      t1.set(i, s1);
      t2.set(i, s2);
      forcedT1Total += serializedInnerJsonBytes(s1);
      forcedT2Total += serializedInnerJsonBytes(s2);
    }
    if (forcedT1Total <= remainingBatchBudget) {
      for (const i of forced) out[i] = t1.get(i)!;
      remainingBatchBudget -= forcedT1Total;
    } else {
      for (const i of forced) out[i] = t2.get(i)!;
      remainingBatchBudget = Math.max(0, remainingBatchBudget - forcedT2Total);
    }
  }

  let eligibleRawTotal = 0;
  for (const i of eligible) eligibleRawTotal += rawSer[i]!;
  if (eligibleRawTotal <= remainingBatchBudget) {
    for (const i of eligible) {
      out[i] = sanitizeUtf8String(entries[i]!.rawArguments);
    }
    return out;
  }

  const t1 = new Map<number, string>();
  const t2 = new Map<number, string>();
  let t1Total = 0;
  for (const i of eligible) {
    const entry = entries[i]!;
    const totalBytes = Buffer.byteLength(entry.rawArguments, 'utf8');
    const s1 = summarizeToolArguments(entry.rawArguments, {
      isOversized: entry.isOversized,
      artifactRef: entry.artifactRef,
    });
    const s2 = minimalArgumentSummary(totalBytes, entry.isOversized, entry.artifactRef);
    t1.set(i, s1);
    t2.set(i, s2);
    t1Total += serializedInnerJsonBytes(s1);
  }
  const useT1 = t1Total <= remainingBatchBudget;
  const fallback = new Map<number, string>();
  const fallbackSer = new Map<number, number>();
  let baseFallbackTotal = 0;
  for (const i of eligible) {
    const fb = useT1 ? t1.get(i)! : t2.get(i)!;
    const fbSer = serializedInnerJsonBytes(fb);
    fallback.set(i, fb);
    fallbackSer.set(i, fbSer);
    baseFallbackTotal += fbSer;
  }
  let extraBudget = Math.max(0, remainingBatchBudget - baseFallbackTotal);
  const sortedEligible = [...eligible].sort((a, b) => (rawSer[a]! - rawSer[b]!) || (a - b));
  for (const i of sortedEligible) {
    const delta = Math.max(0, rawSer[i]! - fallbackSer.get(i)!);
    if (delta <= extraBudget) {
      out[i] = sanitizeUtf8String(entries[i]!.rawArguments);
      extraBudget -= delta;
    } else {
      out[i] = fallback.get(i)!;
    }
  }
  return out;
}

/** The exact key set of one persisted prepared reference marker. */
const PREPARED_KEYS = ['preparedRef', 'bytes'];

/** One argument failure: the existing diagnostic sentence plus its public field. */
export class ArgumentError extends Error {
  readonly details: Record<string, unknown>;

  constructor(message: string, field: string, expected: string) {
    super(message);
    this.name = 'ArgumentError';
    this.details = { constraint: 'arguments', field, expected };
  }
}

/** Parse and validate one call's raw arguments into an independent snapshot.

    The first violated field stops the walk. `field` is a JSON path from `$`
    and `expected` names the schema type or shape, never the submitted value. */
export function prepare(definition: ToolDefinition, rawArguments: string): unknown {
  let value: unknown;
  try {
    value = JSON.parse(rawArguments);
  } catch {
    throw new ArgumentError('arguments: expected json', '$', 'json');
  }
  const before = argumentViolation(definition.parameters as Schema, value, 'arguments', '$');
  if (before !== null) throw new ArgumentError(before.message, before.field, before.expected);
  if (definition.parse === undefined) return clone(value);
  let prepared: unknown;
  try {
    prepared = definition.parse(clone(value));
  } catch (error) {
    if (error instanceof ServiceError || error instanceof ArgumentError) throw error;
    throw new ArgumentError('arguments: schema', '$', 'schema');
  }
  const after = argumentViolation(definition.parameters as Schema, prepared, 'arguments', '$');
  if (after !== null) throw new ArgumentError(after.message, after.field, after.expected);
  // Schema does not see an unconstrained field. canPersist does not call toJSON;
  // the one snapshot stringify does, and refuses what that call returns.
  if (!canPersist(prepared)) throw new ArgumentError('arguments: schema', '$', 'schema');
  return materialize(prepared);
}

/** One independent JSON snapshot of a parse result.

    `clone` would spell a non-finite `toJSON` result as `null`. This stringify
    sees that result and fails the same way as a value `canPersist` can see.
    A legal value keeps `clone`'s spelling, including dropped `undefined`.
    `RangeError` is the engine refusing a length it cannot spell; it is the
    same arguments failure, not an internal error. */
function materialize(prepared: unknown): unknown {
  try {
    return JSON.parse(JSON.stringify(prepared, persistableReplacer)) as unknown;
  } catch (error) {
    if (error instanceof RangeError || (error instanceof TypeError && persistRefusal(error.message))) {
      throw new ArgumentError('arguments: schema', '$', 'schema');
    }
    throw error;
  }
}

/** Whether a stringify rejection is the replacer's refusal, not another TypeError. */
function persistRefusal(message: string): boolean {
  return message === 'non-finite number' || message === 'unpaired surrogate' || message === 'bigint';
}

/** Whether one raw argument string exceeds the pre-dispatch bound. */
export function oversizedRaw(rawArguments: string): boolean {
  return Buffer.byteLength(rawArguments, 'utf8') > ARGUMENTS_MAX_BYTES;
}

/** Whether one prepared snapshot exceeds the same pre-dispatch bound. */
export function oversizedPrepared(prepared: unknown): boolean {
  return Buffer.byteLength(serialize(prepared), 'utf8') > ARGUMENTS_MAX_BYTES;
}

/** Persist one raw argument string inline, or as an artifact plus its marker. */
export function referenceArguments(rawArguments: string, artifactsDir: string): string {
  const text = serialize(rawArguments);
  const bytes = Buffer.byteLength(text, 'utf8');
  if (bytes <= ARGUMENTS_INLINE_BYTES) return rawArguments;
  const artifactRef = digestOf(text);
  writeArtifact(artifactsDir, artifactRef, text);
  return markerText('argumentsRef', artifactRef, bytes);
}

/** Persist one prepared snapshot inline, or as an artifact plus its marker. */
export function referencePrepared(prepared: unknown, artifactsDir: string): unknown {
  const text = serialize(prepared);
  const bytes = Buffer.byteLength(text, 'utf8');
  if (bytes <= ARGUMENTS_INLINE_BYTES) return prepared;
  const artifactRef = digestOf(text);
  writeArtifact(artifactsDir, artifactRef, text);
  return { preparedRef: artifactRef, bytes };
}

/** Restore an independent copy of the prepared JSON for a producer read decision. */
export function originalPrepared(prepared: unknown, artifactsDir: string): unknown {
  if (!hasMarkerFields(prepared, PREPARED_KEYS)) return structuredClone(prepared);
  const { preparedRef, bytes } = prepared;
  if (typeof preparedRef !== 'string' || typeof bytes !== 'number' || !Number.isSafeInteger(bytes) || bytes < 0) {
    throw new ServiceError('corrupt-session', 503);
  }
  try {
    const data = artifactBytes(artifactsDir, preparedRef);
    if (data.byteLength === bytes) {
      return JSON.parse(new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(data)) as unknown;
    }
  } catch {
    throw new ServiceError('corrupt-session', 503);
  }
  throw new ServiceError('corrupt-session', 503);
}

/** One canonical marker text: the reference plus the payload size. */
function markerText(key: string, artifactRef: string, bytes: number): string {
  return JSON.stringify({ [key]: artifactRef, bytes });
}

function hasMarkerFields(value: unknown, keys: readonly string[]): value is Record<string, unknown> {
  if (!isJsonObject(value)) return false;
  const fields = Object.keys(value);
  return fields.length === keys.length && fields.every(key => keys.includes(key));
}

const ARGS_UTF8_DECODER = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

export type InspectedRawArguments =
  | { readonly kind: 'offloaded'; readonly argumentsArtifactRef: string; readonly argumentsBytes: number }
  | { readonly kind: 'oversized'; readonly argumentsOversized: true; readonly argumentsBytes: number }
  | { readonly kind: 'inline'; readonly rawArguments: string; readonly argumentsBytes: number };

/** Classify persisted `call.rawArguments` BEFORE any `<= 4096 B` Watch check so internal markers NEVER leak:
 *  - Exact keys `['argumentsRef', 'bytes']` (64-hex + safe int `bytes > 65536`) -> offloaded
 *  - Exact key `['_oversizedBytes']` (safe int `> 1048576`) -> oversized
 *  - Else -> inline (`argumentsBytes = Buffer.byteLength(rawArguments, 'utf8')`). */
export function inspectRawArguments(rawArguments: string): InspectedRawArguments {
  if (rawArguments.startsWith('{') && rawArguments.endsWith('}')) {
    try {
      const parsed: unknown = JSON.parse(rawArguments);
      if (isJsonObject(parsed)) {
        const keys = Object.keys(parsed);
        if (
          keys.length === 2
          && Object.hasOwn(parsed, 'argumentsRef')
          && Object.hasOwn(parsed, 'bytes')
          && typeof parsed.argumentsRef === 'string'
          && ARTIFACT_REF.test(parsed.argumentsRef)
          && typeof parsed.bytes === 'number'
          && Number.isSafeInteger(parsed.bytes)
          && parsed.bytes > ARGUMENTS_INLINE_BYTES
        ) {
          return {
            kind: 'offloaded',
            argumentsArtifactRef: parsed.argumentsRef,
            argumentsBytes: parsed.bytes,
          };
        }
        if (
          keys.length === 1
          && Object.hasOwn(parsed, '_oversizedBytes')
          && typeof parsed._oversizedBytes === 'number'
          && Number.isSafeInteger(parsed._oversizedBytes)
          && parsed._oversizedBytes > ARGUMENTS_MAX_BYTES
        ) {
          return {
            kind: 'oversized',
            argumentsOversized: true,
            argumentsBytes: parsed._oversizedBytes,
          };
        }
      }
    } catch {
      // Non-JSON rawArguments stays inline.
    }
  }
  return {
    kind: 'inline',
    rawArguments,
    argumentsBytes: Buffer.byteLength(rawArguments, 'utf8'),
  };
}

/** Detect an offloaded `{ preparedRef, bytes }` marker on `call.prepared` (zero disk I/O). */
export function inspectPreparedArtifactRef(
  prepared: unknown,
): { readonly preparedArtifactRef: string; readonly bytes: number } | null {
  if (
    hasMarkerFields(prepared, PREPARED_KEYS)
    && typeof prepared.preparedRef === 'string'
    && ARTIFACT_REF.test(prepared.preparedRef)
    && typeof prepared.bytes === 'number'
    && Number.isSafeInteger(prepared.bytes)
    && prepared.bytes > ARGUMENTS_INLINE_BYTES
  ) {
    return { preparedArtifactRef: prepared.preparedRef, bytes: prepared.bytes };
  }
  return null;
}

/** Read and verify an offloaded `rawArguments` artifact (`<sha256>.json`: non-symlink + full-file SHA-256 + JSON string).
 *  Throws `503 artifact-unavailable` on missing, symlink, tampered, length-mismatched, or corrupt JSON files. */
export function loadOffloadedRawArguments(
  artifactsDir: string,
  artifactRef: string,
  expectedBytes: number,
): string {
  if (!ARTIFACT_REF.test(artifactRef)) {
    throw new ServiceError('artifact-unavailable', 503);
  }
  const data = readVerifiedRegularArtifact(join(artifactsDir, `${artifactRef}.json`), artifactRef);
  if (data.byteLength !== expectedBytes) {
    throw new ServiceError('artifact-unavailable', 503);
  }
  try {
    const parsed: unknown = JSON.parse(ARGS_UTF8_DECODER.decode(data));
    if (typeof parsed !== 'string') {
      throw new ServiceError('artifact-unavailable', 503);
    }
    return parsed;
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    throw new ServiceError('artifact-unavailable', 503);
  }
}

/** Read and verify an offloaded `prepared` artifact (`<sha256>.json`: non-symlink + full-file SHA-256 + JSON).
 *  Throws `503 artifact-unavailable` on missing, symlink, tampered, length-mismatched, or corrupt JSON files. */
export function loadOffloadedPrepared(
  artifactsDir: string,
  preparedRef: string,
  expectedBytes: number,
): unknown {
  if (!ARTIFACT_REF.test(preparedRef)) {
    throw new ServiceError('artifact-unavailable', 503);
  }
  const data = readVerifiedRegularArtifact(join(artifactsDir, `${preparedRef}.json`), preparedRef);
  if (data.byteLength !== expectedBytes) {
    throw new ServiceError('artifact-unavailable', 503);
  }
  try {
    return JSON.parse(ARGS_UTF8_DECODER.decode(data)) as unknown;
  } catch {
    throw new ServiceError('artifact-unavailable', 503);
  }
}
