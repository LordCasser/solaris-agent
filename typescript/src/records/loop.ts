/** Loop schedule record: journal key, shape, and fixed-point arithmetic.

    The loop record is the durable schedule of one session: the admission
    anchor, the interval, the round that still holds the schedule, and the
    next fixed point. Every round's terminal re-appends it under the same
    journal id together with the input terminal, so a replay can never show a
    finished round with a stale schedule. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';
import { epochMs, isoAt } from '../util/time.js';

/** Journal id of the one schedule record of a loop session. */
export const LOOP_KEY = 'loop';

/** Reserved request-id prefix of every service-generated round. */
export const REQUEST_PREFIX = 'loop-';

/** The durable schedule of one admitted loop; `active` names the holding round. */
export type LoopRecord = {
  anchorAt: string;
  intervalMs: number;
  nextAt: string;
  active: string | null;
  rounds: number;
  first: string;
  stoppedAt?: string;
  blocked?: string;
};

/** A session stop saved before any round: no anchor and no input.

    The admitted-only fields stay absent. They are typed so a reader of the
    stored union can see they are missing, not so a writer may set them. */
export type UnadmittedLoopRecord = {
  stoppedAt: string;
  rounds: 0;
  anchorAt?: never;
  intervalMs?: never;
  nextAt?: never;
  active?: never;
  first?: never;
  blocked?: never;
};

/** Either an admitted schedule or a stop that precedes the first round. */
export type StoredLoop = LoopRecord | UnadmittedLoopRecord;

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** One fixed point: the anchor plus that many whole intervals. */
export function point(anchorAt: string, intervalMs: number, index: number): string {
  return isoAt(epochMs(anchorAt) + index * intervalMs);
}

/** How many whole intervals fit between the anchor and one instant. */
function indexOf(anchorAt: string, intervalMs: number, instant: string): number {
  return Math.max(0, Math.floor((epochMs(instant) - epochMs(anchorAt)) / intervalMs));
}

/** The most recent point at or before one instant (a late wake). */
export function passedPoint(anchorAt: string, intervalMs: number, instant: string): string {
  return point(anchorAt, intervalMs, indexOf(anchorAt, intervalMs, instant));
}

/** The first point strictly after one instant; skipped points never return. */
export function nextAfter(anchorAt: string, intervalMs: number, instant: string): string {
  return point(anchorAt, intervalMs, indexOf(anchorAt, intervalMs, instant) + 1);
}

/** Keep nextAt moving forward: the later of the stored and computed point. */
export function later(stored: string, candidate: string): string {
  return epochMs(candidate) >= epochMs(stored) ? candidate : stored;
}

/** The stable request id of one fixed point, so a point is admitted once. */
export function requestId(instant: string): string {
  return `${REQUEST_PREFIX}${epochMs(instant)}`;
}

/** The schedule of the first external round, which is admitted and running. */
export function firstRecord(anchorAt: string, intervalMs: number, requestIdValue: string): LoopRecord {
  return {
    anchorAt,
    intervalMs,
    nextAt: point(anchorAt, intervalMs, 1),
    active: requestIdValue,
    rounds: 1,
    first: requestIdValue,
  };
}

/** Register the round admitted for one point; nextAt may only move forward. */
export function admitted(record: LoopRecord, requestIdValue: string, instant: string): LoopRecord {
  const following = nextAfter(record.anchorAt, record.intervalMs, instant);
  return { ...record, active: requestIdValue, rounds: record.rounds + 1, nextAt: later(record.nextAt, following) };
}

/** Clear the active round and move nextAt past the instant it finished.

    A round that was blocked drops that schedule flag with the round. A
    schedule blocked with no active round never reaches this revision. */
export function settled(record: LoopRecord, instant: string): LoopRecord {
  const { blocked: _blocked, ...rest } = record;
  const cleared: LoopRecord = { ...rest, active: null };
  if (record.stoppedAt !== undefined) return cleared;
  const following = nextAfter(record.anchorAt, record.intervalMs, instant);
  return { ...cleared, nextAt: later(record.nextAt, following) };
}

/** End the schedule: the running round is over and no future point fires. */
export function stopped(record: LoopRecord, instant: string): LoopRecord {
  return { ...settled(record, instant), stoppedAt: instant };
}

/** A session stop saved before any round: no anchor and no input. */
export function stoppedUnadmitted(instant: string): UnadmittedLoopRecord {
  return { stoppedAt: instant, rounds: 0 };
}

/** Keep the schedule blocked until a host decision: no timer, no retry. */
export function blocked(record: LoopRecord, code: string): LoopRecord {
  return { ...record, blocked: code };
}

/** Validate one replayed loop record; deviations are corruption.

    A stop saved before the first admission is only `{stoppedAt, rounds:0}`.
    Any anchor or input identity on that record is corruption, and `rounds`
    of an admitted schedule stays at least 1. */
export function checkedLoop(value: unknown): StoredLoop {
  if (!isJsonObject(value)) throw corrupt();
  if (value.rounds === 0) return checkedUnadmitted(value);
  for (const field of ['anchorAt', 'nextAt', 'first']) {
    if (typeof value[field] !== 'string') throw corrupt();
  }
  for (const field of ['intervalMs', 'rounds']) {
    if (!Number.isSafeInteger(value[field]) || (value[field] as number) < 1) throw corrupt();
  }
  if (value.active !== null && value.active !== undefined && typeof value.active !== 'string') throw corrupt();
  for (const field of ['stoppedAt', 'blocked']) {
    const fieldValue = value[field];
    if (fieldValue !== null && fieldValue !== undefined && typeof fieldValue !== 'string') throw corrupt();
  }
  return value as unknown as LoopRecord;
}

/** Accept only the pre-admission stop; an anchor here would be a round. */
function checkedUnadmitted(value: Record<string, unknown>): UnadmittedLoopRecord {
  const keys = Object.keys(value).sort();
  if (keys.length !== 2 || keys[0] !== 'rounds' || keys[1] !== 'stoppedAt') throw corrupt();
  if (!Number.isInteger(value.rounds)) throw corrupt();
  if (typeof value.stoppedAt !== 'string' || value.stoppedAt === '') throw corrupt();
  return { stoppedAt: value.stoppedAt, rounds: 0 };
}