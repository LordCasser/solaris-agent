/** Read-only projection of persisted tool call facts and evidence (zero IAM). */
import { ServiceError } from '../errors/serviceError.js';
import { evidenceValue } from '../runtime/tools/evidence.js';
import { parseCall, type CallRecord } from '../runtime/tools/records.js';
import { isJsonObject, clone } from '../util/json.js';

export type ToolFactView = {
  readonly callRef: string;
  readonly conversationId: string;
  readonly turnId: string;
  readonly requestId: string;
  readonly name: string;
  readonly status: CallRecord['status'];
  readonly dispatchStarted: boolean;
  readonly interactionId?: string;
  readonly error?: CallRecord['error'];
  readonly value?: unknown;
};

export function projectToolFact(
  records: ReadonlyMap<string, unknown>,
  artifactsDir: string,
  callRef: string,
): ToolFactView {
  const raw = records.get(`call:${callRef}`);
  if (!isJsonObject(raw)) throw new ServiceError('call-not-found', 404, { callRef });
  const call = parseCall(callRef, raw);
  const value = call.evidence === undefined ? undefined : evidenceValue(artifactsDir, call.evidence);
  return {
    callRef: call.callRef,
    conversationId: call.conversationId,
    turnId: call.turnId,
    requestId: call.requestId,
    name: call.name,
    status: call.status,
    dispatchStarted: call.dispatchStarted === true,
    ...(call.interactionId === undefined ? {} : { interactionId: call.interactionId }),
    ...(call.error === undefined ? {} : { error: clone(call.error) }),
    ...(value === undefined ? {} : { value }),
  };
}

export function projectToolFacts(
  records: ReadonlyMap<string, unknown>,
  artifactsDir: string,
  conversationId?: string,
): ToolFactView[] {
  const out: ToolFactView[] = [];
  for (const [key, raw] of records) {
    if (!key.startsWith('call:') || !isJsonObject(raw)) continue;
    const callRef = key.slice('call:'.length);
    const call = parseCall(callRef, raw);
    if (conversationId !== undefined && call.conversationId !== conversationId) continue;
    out.push(projectToolFact(records, artifactsDir, callRef));
  }
  return out;
}
