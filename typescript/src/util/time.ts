/** UTC timestamp leaf: persisted instants, absolute deadlines, and armed wake-ups.

    Every timestamp and wake-up of the SDK reads the one installed clock, so a
    host (or a test) can put a controllable clock behind persisted records
    instead of the wall clock. The default clock is real wall time plus
    in-process timers. */
import { ServiceError } from '../errors/serviceError.js';

/** One armed wake-up; `cancel()` drops it before it fires. */
export type Timer = { cancel(): void };

/** The clock behind timestamps, deadlines, and armed wake-ups. */
export type Clock = {
  now(): string;
  callLater(milliseconds: number, callback: () => void): Timer;
};

const SYSTEM_CLOCK: Clock = {
  now: () => new Date().toISOString(),
  callLater: (milliseconds, callback) => {
    const handle = setTimeout(callback, Math.max(0, milliseconds));
    return { cancel: () => clearTimeout(handle) };
  },
};

let installed: Clock = SYSTEM_CLOCK;

/** The clock behind timestamps, deadlines, and armed wake-ups. */
export function clock(): Clock {
  return installed;
}

/** Install one clock behind this module; returns the clock it replaced. */
export function useClock(value: Clock): Clock {
  const previous = installed;
  installed = value;
  return previous;
}

/** Return the current UTC time of the installed clock as an ISO-8601 string. */
export function now(): string {
  return installed.now();
}

/** Return the epoch milliseconds of one persisted ISO-8601 instant. */
export function epochMs(instant: string): number {
  const milliseconds = Date.parse(instant);
  if (Number.isNaN(milliseconds)) throw new ServiceError('invalid-json');
  return milliseconds;
}

/** Return the persisted ISO-8601 instant of one epoch-millisecond value. */
export function isoAt(milliseconds: number): string {
  return new Date(milliseconds).toISOString();
}

/** Return the persisted instant that many milliseconds from now. */
export function deadlineAfter(milliseconds: number): string {
  return isoAt(epochMs(now()) + milliseconds);
}

/** Return the milliseconds left until one persisted instant; a passed one is <= 0. */
export function millisecondsUntil(instant: string): number {
  return epochMs(instant) - epochMs(now());
}

/** Report whether an optional persisted deadline has already been reached. */
export function expired(instant: string | undefined): boolean {
  if (instant === undefined) return false;
  return millisecondsUntil(instant) <= 0;
}

/** Arm one wake-up on the installed clock. */
export function callLater(milliseconds: number, callback: () => void): Timer {
  return installed.callLater(milliseconds, callback);
}