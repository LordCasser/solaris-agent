/** Numeric metadata of one original frozen request; never inspect its payload. */
import { ServiceError } from '../../errors/serviceError.js';
import { isJsonObject } from '../../util/json.js';
import { usageOwner } from './usageScope.js';

export type ContextBudgetView = {
  sessionId: string; requestRef: string; commitSeq: number; model: string;
  contextTokens: number | null; estimatedInputTokens: number | null;
  reservedOutputTokens: number | null; headroomTokens: number | null; remainingInputTokens: number | null;
};
const corrupt = () => new ServiceError('corrupt-session', 503);

/** Opaque request refs have no public UUID or Journal-id syntax requirement. */
export function contextScope(value: unknown): string {
  if (typeof value !== 'string' || value === '') throw new ServiceError('invalid-context-scope', 400);
  return value;
}

export function contextBudgetView(records: ReadonlyMap<string, unknown>, commitSeq: number, requestRef: string): ContextBudgetView {
  contextScope(requestRef);
  const session = records.get('session');
  if (!isJsonObject(session) || typeof session.sessionId !== 'string' || session.sessionId === ''
    || !Number.isSafeInteger(commitSeq) || commitSeq < 0) throw corrupt();
  if (!records.has(`request:${requestRef}`)) throw new ServiceError('request-not-found', 404);
  const request = records.get(`request:${requestRef}`);
  if (!isJsonObject(request) || (request.requestRef !== undefined && request.requestRef !== requestRef)
    || typeof request.model !== 'string' || request.model === '') throw corrupt();
  usageOwner(records, requestRef, request);
  const saved = request.contextBudget;
  if (saved != null && (!isJsonObject(saved) || ![Object.prototype, null].includes(Object.getPrototypeOf(saved)))) throw corrupt();
  const basis = saved == null ? undefined : saved;
  const contextTokens = numeric(basis?.contextTokens, 1);
  const estimatedInputTokens = numeric(basis?.estimatedInputTokens, 0);
  const originalOutput = numeric(request.maxOutputTokens, 1);
  const basisOutput = numeric(basis?.reservedOutputTokens, 1);
  if (originalOutput !== null && basisOutput !== null && originalOutput !== basisOutput) throw corrupt();
  const reservedOutputTokens = basisOutput ?? originalOutput;
  const headroomTokens = numeric(basis?.headroomTokens, 0);
  const remainingInputTokens = contextTokens === null || estimatedInputTokens === null || reservedOutputTokens === null || headroomTokens === null
    ? null : Math.max(0, contextTokens - estimatedInputTokens - reservedOutputTokens - headroomTokens);
  return { sessionId: session.sessionId, requestRef, commitSeq, model: request.model,
    contextTokens, estimatedInputTokens, reservedOutputTokens, headroomTokens, remainingInputTokens };
}

function numeric(value: unknown, minimum: number): number | null {
  if (value === undefined || value === null) return null;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < minimum) throw corrupt();
  return value;
}
