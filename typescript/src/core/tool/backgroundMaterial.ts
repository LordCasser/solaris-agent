/** Durable background provenance within one selected conversation path. */
import { ServiceError } from '../../errors/serviceError.js';
import { callSources, toolSources } from '../../records/readSources.js';
import { clone, isJsonObject } from '../../util/json.js';
import type { ConversationMessage } from '../conversation/conversation.js';
import { originalPrepared } from './arguments.js';
import { parseBackgroundArguments } from './backgroundSpec.js';
import { artifactBytes } from './evidence.js';
import { parseCall, type CallRecord } from './records.js';

const corrupt = () => new ServiceError('corrupt-session', 503);

type Position = { declaration: number; entry: number; receipt: number };

function position(messages: readonly ConversationMessage[], call: CallRecord): Position {
  let declaration: Pick<Position, 'declaration' | 'entry'> | undefined;
  let receipt: number | undefined;
  for (const message of messages) {
    for (const [entry, declared] of (message.toolCalls ?? []).entries()) {
      if (declared.callRef !== call.callRef) continue;
      if (declaration !== undefined || message.role !== 'assistant' || declared.name !== call.name
        || message.turnId !== call.turnId || message.requestId !== call.requestId) throw corrupt();
      declaration = { declaration: message.index, entry };
    }
    if (message.role !== 'tool' || message.callRef !== call.callRef) continue;
    if (receipt !== undefined || message.name !== call.name || message.turnId !== call.turnId
      || message.requestId !== call.requestId || message.isError !== false) throw corrupt();
    receipt = message.index;
  }
  if (declaration === undefined || receipt === undefined || declaration.declaration >= receipt) throw corrupt();
  return { ...declaration, receipt };
}

function locate(records: ReadonlyMap<string, unknown>, messages: readonly ConversationMessage[], ref: string) {
  const call = parseCall(ref, records.get(`call:${ref}`));
  // A handoff always carries the snapshot its producer dispatched with. A P1
  // handoff is an object; a scheduled producer's snapshot is whatever JSON its
  // parse materialized, which `backgroundOriginPrepared` restores.
  if (call.status !== 'backgrounded' || call.prepared === undefined
    || (call.schedule === undefined && !isJsonObject(call.prepared))) throw corrupt();
  return { call, at: position(messages, call) };
}

/** Resolve a paired handoff from its own fixed, unprojected conversation. */
export function backgroundOrigin(records: ReadonlyMap<string, unknown>, messages: readonly ConversationMessage[], ref: string): CallRecord {
  return locate(records, messages, ref).call;
}

function inputBranch(records: ReadonlyMap<string, unknown>, call: CallRecord): string {
  const input = records.get(`input:${call.requestId}`);
  if (!isJsonObject(input) || input.requestId !== call.requestId || typeof input.branchId !== 'string' || input.branchId === '') throw corrupt();
  return input.branchId;
}

/** Resolve actual delivered targets in the order frozen by the control call. */
export function backgroundOrigins(records: ReadonlyMap<string, unknown>, messages: readonly ConversationMessage[], consumer: CallRecord): readonly CallRecord[] {
  const refs = consumer.backgroundOriginRefs;
  if (refs === undefined) return [];
  parseCall(consumer.callRef, consumer);
  // The bounded control arguments stay inline. Interpret targets using the same parser as dispatch.
  let args;
  try { args = parseBackgroundArguments(consumer.prepared, refs.length); } catch { throw corrupt(); }
  const targets = args.action === 'wait' ? args.taskIds : [args.taskId];
  if (refs.length !== targets.length || refs.some((ref, index) => ref !== targets[index])) throw corrupt();
  const at = position(messages, consumer);
  const branch = inputBranch(records, consumer);
  return refs.map(ref => {
    const origin = locate(records, messages, ref);
    if (inputBranch(records, origin.call) !== branch) throw corrupt();
    if (origin.at.declaration === at.declaration) {
      // The serial boundary can commit a prior sibling under the same assistant declaration.
      if (origin.at.entry >= at.entry || origin.at.receipt >= at.receipt) throw corrupt();
    } else if (origin.at.receipt >= at.declaration) throw corrupt();
    return origin.call;
  });
}

/** A backgrounded call always saves the dispatch-time sources, including an empty set. */
export function backgroundOriginSources(origin: CallRecord): readonly string[] {
  const sources = callSources(origin);
  if (sources === undefined) throw corrupt();
  return sources;
}

/** Sources one original call froze: its own record, else the session log's declaration.

    The live registry is not a source of truth. A name it no longer lists
    keeps the dispatch snapshot, or the creation snapshot when the call was
    written before `sources` existed, and never becomes an empty set. An
    undeclared name is not an empty grant: the host must not be asked as if
    the call touched no material, so it is the existing unavailable decision.
    The declaration is validated in full before one name is looked up. */
export function frozenCallSources(records: ReadonlyMap<string, unknown>, call: CallRecord): readonly string[] {
  const frozen = callSources(call);
  if (frozen !== undefined) return frozen;
  const declared = toolSources(records, call.name);
  if (declared === undefined) throw new ServiceError('authorization-unavailable', 503);
  return declared;
}

/** Restore only the original prepared value needed for the current read decision.

    A scheduled producer's snapshot is whatever legal JSON its parse
    materialized, inline or behind a `preparedRef`; it is read back the way
    the scheduler itself reads it. A P1 handoff is an object: an inline
    object is copied, and a marker must decode to an object. */
export function backgroundOriginPrepared(artifactsDir: string, origin: CallRecord): unknown {
  const prepared = origin.prepared;
  if (origin.schedule !== undefined) return originalPrepared(prepared, artifactsDir);
  if (!isJsonObject(prepared)) throw corrupt();
  if (Object.keys(prepared).length !== 2 || !('preparedRef' in prepared) || !('bytes' in prepared)) return clone(prepared);
  const { preparedRef, bytes } = prepared;
  if (typeof preparedRef !== 'string' || typeof bytes !== 'number' || !Number.isSafeInteger(bytes) || bytes < 0) throw corrupt();
  let value: unknown;
  try {
    const data = artifactBytes(artifactsDir, preparedRef);
    if (data.length !== bytes) throw corrupt();
    value = JSON.parse(new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(data));
  } catch { throw corrupt(); }
  if (!isJsonObject(value)) throw corrupt();
  return value;
}
