/** One interactive turn: the processing record of the input(s) it carries.

    A turn is keyed by its own `turnId`. One submission binds at most one turn
    and a turn may hold several submissions, so the input that opened it is a
    field (`requestId`), never the record's identity. */
import { ServiceError } from '../../errors/serviceError.js';
import type { Change } from '../../storage/journal.js';
import type { ContentBlock } from '../../llm/types.js';
import type { PublicDiagnostics } from '../model/attempt.js';
import { isJsonObject } from '../../util/json.js';

const STATUSES: readonly string[] = ['running', 'completed', 'failed', 'cancelled', 'blocked'];

export type TurnStatus = 'running' | 'completed' | 'failed' | 'cancelled' | 'blocked';

/** Persisted turn facts; the terminal fields are present only after the turn settles.

    `turnId` is the turn's own identity and is fixed when it is created; the
    record is keyed by it. `requestId` is the input that opened the turn: a
    submission binds at most one turn, so it stays exactly one input here even
    when the conversation later admits more inputs into the same turn. */
export type TurnRecord = {
  turnId: string;
  requestId: string;
  status: TurnStatus;
  startedAt: string;
  /** Effective deadline tightened by inputs claimed into this original turn. */
  deadlineAt?: string;
  /** Last interrupt whose claim committed this turn's continuation, including an expired correction. */
  resumeAfterInterrupt?: string;
  finishedAt?: string;
  output?: unknown;
  /** Actual adopted plain answer; its complete blocks stay on the assistant message. */
  responseRef?: string;
  code?: string;
  /** The failed cause's allowed diagnostic; absent on every other terminal. */
  details?: PublicDiagnostics;
};

/** Outcome one turn settles to; the finish time is added by the committing side. */
export type TurnOutcome =
  | { status: 'completed'; output: unknown; answer?: string; response?: { responseRef: string; blocks: ContentBlock[] } }
  | { status: 'failed'; code: string; details?: PublicDiagnostics }
  | { status: 'cancelled' }
  | { status: 'blocked'; code: string };

/** Report whether a turn still holds the conversation's single open turn slot. */
export function open(turn: TurnRecord): boolean {
  return turn.status === 'running' || turn.status === 'blocked';
}

export function turnChange(turn: TurnRecord): Change {
  return { id: `turn:${turn.turnId}`, value: turn };
}

/** Build the terminal turn record of one outcome; the answer stays on its message.

    A failed terminal also keeps the diagnostic its cause was allowed to
    declare. `blocked` is a checkpoint rather than a failure, so it keeps its
    code alone; every other status starts from the level fields and therefore
    never inherits an earlier checkpoint's cause or diagnostic. */
export function terminalTurn(turn: TurnRecord, outcome: TurnOutcome, finishedAt: string): TurnRecord {
  const base = { turnId: turn.turnId, requestId: turn.requestId, startedAt: turn.startedAt, finishedAt,
    ...(turn.deadlineAt === undefined ? {} : { deadlineAt: turn.deadlineAt }),
    ...(turn.resumeAfterInterrupt === undefined ? {} : { resumeAfterInterrupt: turn.resumeAfterInterrupt }) };
  if (outcome.status === 'completed') return { ...base, status: 'completed', output: outcome.output,
    ...(outcome.response === undefined ? {} : { responseRef: outcome.response.responseRef }) };
  if (outcome.status === 'cancelled') return { ...base, status: 'cancelled' };
  if (outcome.status === 'failed') return { ...base, status: 'failed', code: outcome.code,
    ...(outcome.details === undefined ? {} : { details: structuredClone(outcome.details) }) };
  return { ...base, status: 'blocked', code: outcome.code };
}

/** Parse one replayed turn record. */
export function parseTurn(value: unknown): TurnRecord {
  if (!isJsonObject(value)) throw new ServiceError('corrupt-session', 503);
  if (typeof value.turnId !== 'string' || typeof value.requestId !== 'string') {
    throw new ServiceError('corrupt-session', 503);
  }
  if (typeof value.status !== 'string' || !STATUSES.includes(value.status)) {
    throw new ServiceError('corrupt-session', 503);
  }
  if (typeof value.startedAt !== 'string') throw new ServiceError('corrupt-session', 503);
  if (value.deadlineAt !== undefined && (typeof value.deadlineAt !== 'string' || !Number.isFinite(Date.parse(value.deadlineAt)))) {
    throw new ServiceError('corrupt-session', 503);
  }
  if (value.status === 'completed' && !('output' in value)) throw new ServiceError('corrupt-session', 503);
  if ((value.status === 'failed' || value.status === 'blocked') && typeof value.code !== 'string') {
    throw new ServiceError('corrupt-session', 503);
  }
  return value as TurnRecord;
}

/** Rebuild every turn record from replayed records, keyed by its own turn id.

    A turn is addressed by `turnId`, which is fixed when it is created and
    survives until it settles: one turn may carry several submissions, so the
    input that opened it is a field of the record, never its identity. */
export function loadTurns(records: ReadonlyMap<string, unknown>): Map<string, TurnRecord> {
  const turns = new Map<string, TurnRecord>();
  for (const [key, value] of records) {
    if (!key.startsWith('turn:')) continue;
    const turn = parseTurn(value);
    if (key !== `turn:${turn.turnId}`) throw new ServiceError('corrupt-session', 503);
    turns.set(turn.turnId, turn);
  }
  return turns;
}
