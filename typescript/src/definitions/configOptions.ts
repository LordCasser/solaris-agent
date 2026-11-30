/** Shared declaration primitives: identifier shape and reasoning effort levels. */
import { ServiceError } from '../errors/serviceError.js';

/** Valid profile or conversation identifier shape. */
export const PROFILE_ID = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

export const INTEGER_LIMIT = 2 ** 53 - 1;

export const REASONING_EFFORTS = ['none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max'] as const;

export type ReasoningEffort = (typeof REASONING_EFFORTS)[number];

export function isReasoningEffort(value: unknown): value is ReasoningEffort {
  return typeof value === 'string' && (REASONING_EFFORTS as readonly string[]).includes(value);
}

/** Validate an optional positive safe integer; returns undefined when omitted. */
export function optionalPositiveInt(value: unknown, code: string, min = 1, max = INTEGER_LIMIT): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < min || value > max) {
    throw new ServiceError(code);
  }
  return value;
}

/** Validate an optional non-negative safe integer; returns undefined when omitted. */
export function optionalNonNegativeInt(value: unknown, code: string, max = INTEGER_LIMIT): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0 || value > max) {
    throw new ServiceError(code);
  }
  return value;
}
