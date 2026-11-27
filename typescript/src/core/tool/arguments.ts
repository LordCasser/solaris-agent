/** Tool arguments: the validated snapshot and its single persisted copy.

    Per call the chain is fixed: parse+schema first, then the declared `parse`
    conversion, then the same schema over its result. A result that cannot be
    persisted fails instead of being spelled as a JSON stand-in, so execution
    only ever sees a schema-conforming, independent snapshot. That snapshot is
    what the authorization decision and the dispatch both receive.

    Oversized arguments (serialized >64KB) never enter a journal batch more
    than once: their only full copy is the content-addressed artifact beside
    the journal, and every record — assistant message, call record, prepared
    snapshot — carries the `argumentsRef`/`preparedRef` marker instead, the
    same artifact mechanism tool evidence uses and `read_artifact` reads back. */
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import { canPersist, clone, isJsonObject, persistableReplacer } from '../../util/json.js';
import { CONTINUATION_REF, artifactBytes, digestOf, refFor, serialize, writeArtifact } from './evidence.js';
import type { Schema } from './schema.js';
import { argumentViolation } from './schema.js';

/** Arguments at or below this serialized size stay inline in every record. */
export const ARGUMENTS_INLINE_BYTES = 64 * 1024;

/** The pre-dispatch bound: larger arguments are refused, never dispatched. */
export const ARGUMENTS_MAX_BYTES = 1024 * 1024;

/** The exact key set of one persisted reference marker. */
const RAW_KEYS = ['argumentsRef', 'bytes'];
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

/** The persisted form of one raw string: itself, or its reference marker.

    Used where the artifact already exists (an attempt record), so nothing is
    written here; `referenceArguments` is the persisting form. */
export function argumentsMarker(rawArguments: string): string {
  const text = serialize(rawArguments);
  if (Buffer.byteLength(text, 'utf8') <= ARGUMENTS_INLINE_BYTES) return rawArguments;
  return markerText('argumentsRef', digestOf(text), Buffer.byteLength(text, 'utf8'));
}

/** The model argument string one persisted `rawArguments` value still names.

    Inline text is returned unchanged, including arguments that merely carry
    an `argumentsRef` key beside another key. The exact `{"argumentsRef",
    "bytes"}` marker is read back from its content-addressed artifact and
    decoded as the original string. A marker with an illegal field type, or
    one whose file is missing, whose digest or declared length disagrees, or
    whose content is not a string, is `corrupt-session`: the marker text is
    never a substitute for the arguments it replaced. */
export function originalArguments(rawArguments: string, artifactsDir: string): string {
  const parsed = markerFields(rawArguments);
  if (parsed === null) return rawArguments;
  const ref = parsed.argumentsRef;
  const bytes = parsed.bytes;
  if (typeof ref !== 'string' || typeof bytes !== 'number' || !Number.isSafeInteger(bytes) || bytes < 0) {
    throw new ServiceError('corrupt-session', 503);
  }
  let data: Buffer;
  try {
    data = artifactBytes(artifactsDir, ref);
  } catch {
    throw new ServiceError('corrupt-session', 503);
  }
  if (data.byteLength !== bytes) throw new ServiceError('corrupt-session', 503);
  let value: unknown;
  try {
    value = JSON.parse(data.toString('utf8'));
  } catch {
    throw new ServiceError('corrupt-session', 503);
  }
  if (typeof value !== 'string') throw new ServiceError('corrupt-session', 503);
  return value;
}

/** The exact two fields of one arguments marker, or null when this is not one. */
function markerFields(rawArguments: string): { argumentsRef: unknown; bytes: unknown } | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawArguments);
  } catch {
    return null;
  }
  if (!hasMarkerFields(parsed, RAW_KEYS)) return null;
  return { argumentsRef: parsed.argumentsRef, bytes: parsed.bytes };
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

/** Every artifact reference one committed call may expose for reading.

    Arguments, prepared snapshots and evidence are the three places a call
    stores content by reference; an inline value's address is its digest, so a
    projection artifact materialized later resolves to the same call. A marker
    only counts when it *is* the reference form the runtime wrote — ordinary
    arguments that merely carry an `argumentsRef` key do not make their target
    readable. */
export function ownedRefs(record: unknown): string[] {
  if (!isJsonObject(record)) return [];
  const refs: string[] = [];
  const raw = record.rawArguments;
  if (typeof raw === 'string') pushRef(refs, markerRef(raw, RAW_KEYS));
  if (isJsonObject(record.prepared)) pushRef(refs, markerRef(record.prepared, PREPARED_KEYS));
  const evidence = record.evidence;
  if (isJsonObject(evidence)) {
    if (typeof evidence.artifactRef === 'string') pushRef(refs, evidence.artifactRef);
    if ('value' in evidence) pushRef(refs, refFor(evidence.value));
  }
  const continuation = record.continuation;
  if (isJsonObject(continuation) && typeof continuation.p1 === 'string' && CONTINUATION_REF.test(continuation.p1)) {
    pushRef(refs, continuation.p1);
  }
  return refs;
}

/** The content address of one persisted marker, when it is that exact shape. */
function markerRef(value: unknown, keys: readonly string[]): string | null {
  let parsed: unknown = value;
  if (typeof value === 'string') {
    try {
      parsed = JSON.parse(value);
    } catch {
      return null;
    }
  }
  if (!hasMarkerFields(parsed, keys)) return null;
  const ref = parsed[keys[0]];
  return typeof ref === 'string' ? ref : null;
}

function hasMarkerFields(value: unknown, keys: readonly string[]): value is Record<string, unknown> {
  if (!isJsonObject(value)) return false;
  const fields = Object.keys(value);
  return fields.length === keys.length && fields.every(key => keys.includes(key));
}

function pushRef(refs: string[], ref: string | null): void {
  if (ref !== null && !refs.includes(ref)) refs.push(ref);
}
