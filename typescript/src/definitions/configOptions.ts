/** Channel declaration options shared by every declared kind: name shape, sampling, limits. */
import { ServiceError } from '../errors/serviceError.js';
import { clone, isJsonObject, onlyKeys } from '../util/json.js';

/** Declared channel id shape; the same rule for every channel kind. */
export const CHANNEL_NAME = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

const INTEGER_LIMIT = 2 ** 53 - 1;

export type Sampling = { maxOutputTokens?: number };

/** Channel limits; `timeoutMs` starts at acceptance.

    `maxToolCalls` bounds one turn's tool calls, `maxModelCalls` bounds the
    model rounds of one investigation, and interactive `maxQueuedInputs`
    bounds inputs not yet included in a turn. `maxConcurrentTools` declares
    the bounded concurrency for one tool batch. Each channel kind passes the
    keys it consumes, so a kind that declares another one is rejected. */
export type Limits = { timeoutMs?: number; maxToolCalls?: number; maxModelCalls?: number; maxQueuedInputs?: number; maxConcurrentTools?: number };

/** Read one positive safe integer, or undefined when it is not declared. */
function positiveInteger(value: unknown, code: string): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > INTEGER_LIMIT) {
    throw new ServiceError(code);
  }
  return value;
}

/** Freeze one sampling declaration; `maxOutputTokens` is its only declared field. */
export function readSampling(value: unknown): Sampling {
  if (value === undefined) return {};
  if (!isJsonObject(value)) throw new ServiceError('invalid-sampling');
  onlyKeys(value, ['maxOutputTokens'], 'invalid-sampling');
  const limit = positiveInteger(value.maxOutputTokens, 'invalid-sampling');
  return clone(limit === undefined ? {} : { maxOutputTokens: limit });
}

/** Freeze the declared limits; the deadline starts at submit.

    Each channel kind passes the limit keys it consumes: generation declares
    only `timeoutMs`; interactive adds `maxToolCalls`, `maxQueuedInputs` and
    `maxConcurrentTools`; workflow adds its input deadline, investigation
    budgets and `maxConcurrentTools`; loop adds its round deadline and
    investigation budgets plus `maxConcurrentTools`. Any other key is rejected
    with `invalid-limits`. */
export function readLimits(value: unknown, allowed: readonly string[]): Limits {
  if (value === undefined) return {};
  if (!isJsonObject(value)) throw new ServiceError('invalid-limits');
  onlyKeys(value, allowed, 'invalid-limits');
  const timeout = positiveInteger(value.timeoutMs, 'invalid-limits');
  const toolCalls = positiveInteger(value.maxToolCalls, 'invalid-limits');
  const modelCalls = positiveInteger(value.maxModelCalls, 'invalid-limits');
  const queuedInputs = positiveInteger(value.maxQueuedInputs, 'invalid-limits');
  const concurrentTools = positiveInteger(value.maxConcurrentTools, 'invalid-limits');
  return clone({
    ...(timeout === undefined ? {} : { timeoutMs: timeout }),
    ...(toolCalls === undefined ? {} : { maxToolCalls: toolCalls }),
    ...(modelCalls === undefined ? {} : { maxModelCalls: modelCalls }),
    ...(queuedInputs === undefined ? {} : { maxQueuedInputs: queuedInputs }),
    ...(concurrentTools === undefined ? {} : { maxConcurrentTools: concurrentTools }),
  });
}
