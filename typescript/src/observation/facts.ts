/** Read-only projection of persisted tool call facts, batch `toolFactsByRefs`, and `toolValue` (zero IAM). */
import { ServiceError } from '../errors/serviceError.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  inspectPreparedArtifactRef,
  inspectRawArguments,
  loadOffloadedPrepared,
  loadOffloadedRawArguments,
} from '../runtime/tools/arguments.js';
import { evidenceValue } from '../runtime/tools/evidence.js';
import {
  parseCall,
  projectToolScheduleView,
  resolveCallId,
  type CallContinuation,
  type CallRecord,
  type ToolScheduleView,
} from '../runtime/tools/records.js';
import { clone, isJsonObject } from '../util/json.js';

export type { ToolScheduleView };

export const MAX_TOOL_FACTS_BY_REFS = 256;

export type ToolFactView = {
  readonly callRef: string;
  readonly callId?: string;
  readonly conversationId: string;
  readonly turnId: string;
  readonly requestId: string;
  readonly name: string;
  readonly status: CallRecord['status'];
  readonly dispatchStarted: boolean;
  readonly interactionId?: string;
  readonly error?: CallRecord['error'];
  readonly effectUncertain?: boolean;
  readonly evidenceBytes?: number;
  readonly artifactRef?: string;
  readonly continuation?: CallContinuation;
  readonly value?: unknown;
  readonly argumentsBytes?: number;
  readonly argumentsArtifactRef?: string;
  readonly argumentsOversized?: boolean;
  readonly preparedArtifactRef?: string;
  readonly rawArguments?: string;
  readonly prepared?: unknown;
  readonly schedule?: ToolScheduleView;
};

export type ToolFactsQueryOptions = {
  readonly conversationId?: string;
  readonly branchId?: string;
  readonly includeValues?: boolean;
  readonly includeArguments?: boolean;
};

export type ToolFactsByRefsOptions = {
  readonly includeValues?: boolean;
  readonly includeArguments?: boolean;
  readonly branchId?: string;
};

export type ToolFactsByRefsResult = {
  readonly items: ToolFactView[];
  readonly missing: string[];
  readonly commitSeq: number;
};

export function projectToolFactFromCall(
  call: CallRecord,
  artifactsDir: string,
  includeValues: boolean,
  includeArguments = false,
): ToolFactView {
  let evidenceBytes: number | undefined;
  let artifactRef: string | undefined;
  if (call.evidence !== undefined) {
    if ('artifactRef' in call.evidence) {
      artifactRef = call.evidence.artifactRef;
      evidenceBytes = call.evidence.bytes;
    } else {
      const encoded = JSON.stringify(call.evidence.value);
      evidenceBytes = Buffer.byteLength(encoded ?? 'null', 'utf8');
    }
  }
  const value = includeValues && call.evidence !== undefined
    ? evidenceValue(artifactsDir, call.evidence)
    : undefined;

  const callId = resolveCallId(call);
  const argsInfo = inspectRawArguments(call.rawArguments);
  const prepMarker = inspectPreparedArtifactRef(call.prepared);
  const schedule = projectToolScheduleView(call.schedule);

  let rawArguments: string | undefined;
  let hasPrepared = false;
  let hydratedPrepared: unknown;
  if (includeArguments) {
    if (argsInfo.kind === 'inline') {
      rawArguments = argsInfo.rawArguments;
    } else if (argsInfo.kind === 'offloaded') {
      rawArguments = loadOffloadedRawArguments(artifactsDir, argsInfo.argumentsArtifactRef, argsInfo.argumentsBytes);
    }
    if (call.prepared !== null && call.prepared !== undefined) {
      hasPrepared = true;
      hydratedPrepared = prepMarker !== null
        ? loadOffloadedPrepared(artifactsDir, prepMarker.preparedArtifactRef, prepMarker.bytes)
        : clone(call.prepared);
    }
  }

  return {
    callRef: call.callRef,
    ...(callId === undefined ? {} : { callId }),
    conversationId: call.conversationId,
    turnId: call.turnId,
    requestId: call.requestId,
    name: call.name,
    status: call.status,
    dispatchStarted: call.dispatchStarted === true,
    ...(call.interactionId === undefined ? {} : { interactionId: call.interactionId }),
    ...(call.error === undefined ? {} : { error: clone(call.error) }),
    ...(call.effectUncertain === undefined ? {} : { effectUncertain: call.effectUncertain }),
    ...(evidenceBytes === undefined ? {} : { evidenceBytes }),
    ...(artifactRef === undefined ? {} : { artifactRef }),
    ...(call.continuation === undefined ? {} : { continuation: clone(call.continuation) }),
    ...(value === undefined ? {} : { value }),
    argumentsBytes: argsInfo.argumentsBytes,
    ...(argsInfo.kind === 'offloaded' ? { argumentsArtifactRef: argsInfo.argumentsArtifactRef } : {}),
    ...(argsInfo.kind === 'oversized' ? { argumentsOversized: true as const } : {}),
    ...(prepMarker === null ? {} : { preparedArtifactRef: prepMarker.preparedArtifactRef }),
    ...(rawArguments === undefined ? {} : { rawArguments }),
    ...(hasPrepared ? { prepared: hydratedPrepared } : {}),
    ...(schedule === undefined ? {} : { schedule }),
  };
}

export function projectToolFact(
  records: ReadonlyMap<string, unknown>,
  artifactsDir: string,
  callRef: string,
  includeValues = true,
  includeArguments = false,
): ToolFactView {
  const raw = records.get(`call:${callRef}`);
  if (!isJsonObject(raw)) throw new ServiceError('call-not-found', 404, { callRef });
  const call = parseCall(callRef, raw);
  return projectToolFactFromCall(call, artifactsDir, includeValues, includeArguments);
}

/** Read one committed tool call's full evidence value (inline or from `artifacts/`).
 *  Throws `404 call-not-found` if missing on the target branch, `503 artifact-unavailable` if external artifact is missing/tampered. */
export function projectToolValue(
  records: ReadonlyMap<string, unknown>,
  artifactsDir: string,
  callRef: string,
): unknown {
  if (typeof callRef !== 'string' || callRef.length === 0) {
    throw new ServiceError('invalid-arguments', 400, { field: 'callRef' });
  }
  const raw = records.get(`call:${callRef}`);
  if (!isJsonObject(raw)) throw new ServiceError('call-not-found', 404, { callRef });
  const call = parseCall(callRef, raw);
  if (call.evidence === undefined) return undefined;
  return evidenceValue(artifactsDir, call.evidence);
}

export function projectToolFacts(
  records: ReadonlyMap<string, unknown>,
  artifactsDir: string,
  conversationId?: string,
  includeValues = true,
  includeArguments = false,
): ToolFactView[] {
  const out: ToolFactView[] = [];
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.calls(conversationId)) {
      const raw = records.get(`call:${slot.meta.callRef}`);
      if (!isJsonObject(raw)) continue;
      const call = parseCall(slot.meta.callRef, raw);
      if (conversationId !== undefined && call.conversationId !== conversationId) continue;
      out.push(projectToolFactFromCall(call, artifactsDir, includeValues, includeArguments));
    }
    return out;
  }
  for (const key of records.keys()) {
    if (!key.startsWith('call:')) continue;
    const raw = records.get(key);
    if (!isJsonObject(raw)) continue;
    const callRef = key.slice('call:'.length);
    const call = parseCall(callRef, raw);
    if (conversationId !== undefined && call.conversationId !== conversationId) continue;
    out.push(projectToolFactFromCall(call, artifactsDir, includeValues, includeArguments));
  }
  return out;
}

/** Batch O(k) lookup of tool facts by `callRefs` (max 256, stable dedup, branch & conversation scoped).
 *  Default `includeValues: false` & `includeArguments: false` perform zero `artifacts/` disk reads;
 *  enabling either throws `503 artifact-unavailable` on missing/symlink/tampered/corrupt artifacts. */
export function projectToolFactsByRefs(params: {
  readonly records: ReadonlyMap<string, unknown>;
  readonly artifactsDir: string;
  readonly commitSeq: number;
  readonly callRefs: readonly string[];
  readonly includeValues?: boolean;
  readonly includeArguments?: boolean;
  readonly conversationId?: string;
}): ToolFactsByRefsResult {
  const {
    records,
    artifactsDir,
    commitSeq,
    callRefs,
    includeValues = false,
    includeArguments = false,
    conversationId,
  } = params;
  if (!Array.isArray(callRefs) || callRefs.length > MAX_TOOL_FACTS_BY_REFS) {
    throw new ServiceError('invalid-arguments', 400, { field: 'callRefs', max: MAX_TOOL_FACTS_BY_REFS });
  }
  if (typeof includeValues !== 'boolean') {
    throw new ServiceError('invalid-arguments', 400, { field: 'includeValues' });
  }
  if (typeof includeArguments !== 'boolean') {
    throw new ServiceError('invalid-arguments', 400, { field: 'includeArguments' });
  }
  const uniqueRefs: string[] = [];
  const seen = new Set<string>();
  for (const ref of callRefs) {
    if (typeof ref !== 'string' || ref.length === 0) {
      throw new ServiceError('invalid-arguments', 400, { field: 'callRefs' });
    }
    if (!seen.has(ref)) {
      seen.add(ref);
      uniqueRefs.push(ref);
    }
  }
  if (uniqueRefs.length === 0) {
    return { items: [], missing: [], commitSeq };
  }

  const items: ToolFactView[] = [];
  const missing: string[] = [];
  for (const callRef of uniqueRefs) {
    const raw = records.get(`call:${callRef}`);
    if (!isJsonObject(raw)) {
      missing.push(callRef);
      continue;
    }
    const call = parseCall(callRef, raw);
    if (conversationId !== undefined && call.conversationId !== conversationId) {
      missing.push(callRef);
      continue;
    }
    items.push(projectToolFactFromCall(call, artifactsDir, includeValues, includeArguments));
  }

  return { items, missing, commitSeq };
}
