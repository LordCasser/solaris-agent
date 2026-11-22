/** One input over fixed committed records and ordinary local driver identities.
 * Session owns the original path/version/head and all material authorization.
 */
import { ServiceError } from '../../errors/serviceError.js';
import { parseAttemptKey, uniqueAttemptForms } from '../../records/attempt.js';
import { clone, isJsonObject } from '../../util/json.js';

export type InputStatus = 'accepted' | 'working' | 'blocked' | 'completed' | 'failed' | 'cancelled' | 'discarded';
export type InputView = {
  sessionId: string;
  requestId: string;
  commitSeq: number;
  contentVersion: string;
  status: InputStatus;
  cancelRequested: boolean;
  progress: { phase: string; details?: unknown };
  branchId?: string;
  historyHead?: string;
  delivery?: 'queued' | 'pending' | 'included' | 'discarded';
  turnId?: string;
  source?: string;
  scheduledAt?: string;
  deadlineAt?: string;
  output?: unknown;
  error?: { code: string; message: string; details?: unknown };
};
export type InputViewOptions = {
  contentVersion: string;
  runtime?: { readonly drivingInputs: readonly string[] };
  /** Already selected by Session for this original input/loop round. */
  workflow?: unknown;
  /** Interactive original node identity, already resolved by Session. */
  historyHead?: string;
};
const INPUT_STATUSES: readonly string[] = ['accepted', 'included', 'queued', 'pending', 'blocked', 'completed', 'failed', 'cancelled', 'discarded'];
const TERMINAL: readonly string[] = ['completed', 'failed', 'cancelled', 'discarded'];

function corrupt(): ServiceError { return new ServiceError('corrupt-session', 503); }
function object(value: unknown): Record<string, unknown> {
  if (!isJsonObject(value)) throw corrupt();
  return value;
}
function text(value: unknown): string {
  if (typeof value !== 'string' || value === '') throw corrupt();
  return value;
}
function inputOf(records: ReadonlyMap<string, unknown>, requestId: string): Record<string, unknown> {
  const input = object(records.get(`input:${requestId}`));
  if (input.requestId !== requestId || !INPUT_STATUSES.includes(input.status as string)) throw corrupt();
  return input;
}
function drivers(runtime: InputViewOptions['runtime']): ReadonlySet<string> {
  if (runtime === undefined) return new Set();
  if (!isJsonObject(runtime) || !Array.isArray(runtime.drivingInputs)
    || runtime.drivingInputs.some(value => typeof value !== 'string' || value === '')) {
    throw new ServiceError('invalid-input', 400);
  }
  return new Set(runtime.drivingInputs);
}

/** No execution, clock, Journal, callbacks or authorization occurs here. */
export function inputView(records: ReadonlyMap<string, unknown>, commitSeq: number, requestId: string, options: InputViewOptions): InputView | null {
  const driving = drivers(options.runtime);
  const session = object(records.get('session'));
  const sessionId = text(session.sessionId);
  text(session.channel);
  const kind = text(session.kind);
  const contentVersion = text(options.contentVersion);
  if (!Number.isSafeInteger(commitSeq) || commitSeq < 0 || !['interactive', 'generation', 'workflow', 'loop'].includes(kind)) throw corrupt();
  if (!records.has(`input:${requestId}`)) return null;
  const input = inputOf(records, requestId);
  if (kind === 'interactive') text(options.historyHead);
  let result = input;
  let canonicalId = requestId;
  let turnId: string | undefined;
  if (kind === 'interactive') {
    if (input.status === 'included') {
      turnId = text(input.turnId);
      const turn = object(records.get(`turn:${turnId}`));
      if (turn.turnId !== turnId || !['running', 'blocked', 'completed', 'failed', 'cancelled'].includes(turn.status as string)) throw corrupt();
      canonicalId = text(turn.requestId);
      const canonical = inputOf(records, canonicalId);
      if (canonical.status !== 'included' || canonical.turnId !== turnId || canonical.branchId !== input.branchId) throw corrupt();
      result = turn;
    } else if (input.status === 'pending') {
      // Bound to the target turn, but not yet a user message and not a local sample.
      turnId = text(input.turnId);
    } else if (input.status === 'discarded') {
      if (input.turnId !== undefined) turnId = text(input.turnId);
    } else if (input.status !== 'queued' || input.turnId !== undefined) throw corrupt();
  } else if (input.turnId !== undefined || ['included', 'queued', 'pending', 'discarded'].includes(input.status as string)) throw corrupt();

  const savedStatus = text(result.status);
  let status: InputStatus;
  let phase: string;
  if (input.status === 'pending') {
    status = 'accepted';
    phase = 'pending';
  } else if (TERMINAL.includes(savedStatus)) {
    status = savedStatus as InputStatus;
    phase = status;
  } else if (savedStatus === 'blocked') {
    status = 'blocked';
    phase = status;
  } else if (input.status === 'queued') {
    status = 'accepted';
    phase = 'queued';
  } else if (!driving.has(canonicalId)) {
    status = 'blocked';
    phase = status;
  } else {
    status = 'working';
    phase = status;
  }
  if (input.status !== 'pending' && input.status !== 'queued' && status === 'working') {
    if (kind === 'interactive') phase = 'conversation';
    else if (kind === 'generation') {
      phase = generationPhase(records, requestId);
      if (phase === 'accepted') status = 'accepted';
    } else phase = 'workflow';
  }
  const stop = records.get('stop');
  const cancelRequested = input.status !== 'pending' && (savedStatus === 'cancelled' || (isJsonObject(stop) && stop.status === 'cancelled'
    && (stop.requestId === requestId || stop.requestId === canonicalId)));
  const view: InputView = {
    sessionId, requestId, commitSeq, contentVersion,
    status, cancelRequested, progress: { phase },
  };
  for (const field of ['branchId', 'source', 'scheduledAt', 'deadlineAt'] as const) {
    if (input[field] !== undefined) view[field] = text(input[field]);
  }
  if (kind === 'interactive') {
    view.delivery = input.status as 'queued' | 'pending' | 'included' | 'discarded';
    if (turnId !== undefined) view.turnId = turnId;
    if (options.historyHead !== undefined) view.historyHead = text(options.historyHead);
  }
  if ((kind === 'workflow' || kind === 'loop') && options.workflow !== undefined) {
    const workflow = object(options.workflow);
    if (Object.hasOwn(workflow, 'progress')) view.progress.details = clone(workflow.progress);
  }
  if (status === 'completed') {
    if (!Object.hasOwn(result, 'output')) throw corrupt();
    view.output = clone(result.output);
  }
  if (status === 'failed' || status === 'discarded' || (status === 'blocked' && result.code !== undefined)) {
    const code = text(status === 'discarded' ? result.reason : result.code);
    view.error = { code, message: result.message === undefined ? code : text(result.message) };
    if (Object.hasOwn(result, 'details')) view.error.details = clone(result.details);
  }
  return view;
}

/** Generation only: original direct answer, never summaries or supervised work. */
function generationPhase(records: ReadonlyMap<string, unknown>, requestId: string): 'accepted' | 'generating' | 'validating' {
  const requests = new Map<string, Record<string, unknown>>();
  for (const [key, value] of records) {
    if (!key.startsWith('request:') || !isJsonObject(value) || value.origin !== 'generation' || value.purpose !== 'answer') continue;
    const owner = object(value.owner);
    if (owner.submissionId !== requestId || owner.turnId !== undefined || owner.conversationKey !== undefined) continue;
    requests.set(text(key.slice('request:'.length)), value);
  }
  const forms: { id: string; requestRef: string; number: number; value: Record<string, unknown> }[] = [];
  for (const [key, value] of records) {
    if (!key.startsWith('attempt:')) continue;
    const identity = parseAttemptKey(key);
    if (identity === null || !requests.has(identity.requestRef)) continue;
    const attempt = object(value);
    const number = attempt.number;
    if (!Number.isSafeInteger(number) || (number as number) < 1 || (identity.number !== null && identity.number !== number)
      || !['pending', 'failed', 'succeeded'].includes(attempt.status as string)) throw corrupt();
    forms.push({ id: key, requestRef: identity.requestRef, number: number as number, value: attempt });
  }
  const attempts = uniqueAttemptForms(forms);
  const latest = new Map<string, (typeof attempts)[number]>();
  for (const attempt of attempts) {
    const prior = latest.get(attempt.requestRef);
    if (prior === undefined || prior.number < attempt.number) latest.set(attempt.requestRef, attempt);
  }
  for (const request of requests.values()) {
    if (isJsonObject(request.result) && (request.result.status === 'completed' || protocolResponse(request.result))) return 'validating';
  }
  for (const { value } of latest.values()) {
    if (value.status === 'succeeded' && protocolResponse(value)) return 'validating';
  }
  return attempts.length === 0 ? 'accepted' : 'generating';
}

function protocolResponse(value: Record<string, unknown>): boolean {
  return typeof value.text === 'string' && ['stop', 'tools', 'length'].includes(value.stop as string);
}
