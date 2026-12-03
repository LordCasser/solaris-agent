/** Tolerant unified five-dimension token usage normalization, cumulative tally folding, and protocol normalizers. */
import { ModelError } from '../errors/modelError.js';
import { isJsonObject } from '../util/json.js';
import type { Usage, UsageField } from './types.js';

export const usageFields: readonly UsageField[] = ['input', 'output', 'cacheRead', 'cacheWrite', 'reasoning'];

/** Strict usage object validator for already-normalized `Usage` payloads. */
export function usage(value: Usage): Usage {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new ModelError('invalid-usage');
  if (Object.keys(value).some(field => !usageFields.includes(field as UsageField))) throw new ModelError('invalid-usage');
  const result: Usage = {};
  for (const key of usageFields) {
    const number = value[key];
    if (number === undefined) continue;
    if (!Number.isSafeInteger(number) || number < 0) throw new ModelError('invalid-usage');
    result[key] = number === 0 ? 0 : number;
  }
  return result;
}

/** Tolerant non-negative safe-integer count primitive:
 *  `undefined` / `null` -> `undefined`; finite non-negative safe int `0..=2^53-1` (incl. `12.0`) -> `n`;
 *  any other value (bool, string, negative, fractional, NaN, Infinity, > MAX_SAFE_INTEGER) -> `ModelError('invalid-usage')`. */
export function optionalSafeCount(value: unknown): number | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new ModelError('invalid-usage');
  }
  return value === 0 ? 0 : value;
}

function firstOptionalSafeCount(...candidates: readonly unknown[]): number | undefined {
  for (const candidate of candidates) {
    const count = optionalSafeCount(candidate);
    if (count !== undefined) return count;
  }
  return undefined;
}

export function hasUsageFields(block: Usage): boolean {
  return usageFields.some(field => block[field] !== undefined);
}

/** What one attempt's usage events reported so far: the cumulative snapshot and
    the fields a protocol event already confirmed as final. */
export type UsageTally = { usage: Usage; final: ReadonlySet<UsageField> };

export function emptyUsageTally(): UsageTally {
  return { usage: {}, final: new Set() };
}

/** Fold one usage block into the attempt's tally: the cumulative snapshot updates per present field
 *  (missing/undefined fields never erase previously confirmed counts), and the confirmation set grows
 *  with the fields reported by a confirming usage block. */
export function foldUsage(
  previous: UsageTally,
  block: Usage,
  confirming: boolean,
): { tally: UsageTally; finalFields: UsageField[] } {
  const values: Usage = { ...previous.usage };
  for (const field of usageFields) {
    if (block[field] !== undefined) values[field] = block[field];
  }
  const finalFields = confirming ? usageFields.filter(field => block[field] !== undefined) : [];
  const final = new Set<UsageField>(previous.final);
  for (const field of finalFields) final.add(field);
  return { tally: { usage: values, final }, finalFields };
}

/** Normalize Chat Completions frame usage (`raw.usage` with `raw.x_groq.usage` fallback,
 *  DeepSeek/Anthropic cache aliases, nullable subfields, ignoring non-object `*_details`). */
export function normalizeChatUsage(rawFrame: Record<string, unknown>): Usage {
  let rawUsage = rawFrame.usage;
  if ((rawUsage === undefined || rawUsage === null) && isJsonObject(rawFrame.x_groq)) {
    rawUsage = rawFrame.x_groq.usage;
  }
  if (rawUsage === undefined || rawUsage === null) return {};
  if (!isJsonObject(rawUsage)) throw new ModelError('invalid-usage');

  const promptDetails = isJsonObject(rawUsage.prompt_tokens_details) ? rawUsage.prompt_tokens_details : undefined;
  const completionDetails = isJsonObject(rawUsage.completion_tokens_details) ? rawUsage.completion_tokens_details : undefined;

  const input = optionalSafeCount(rawUsage.prompt_tokens);
  const output = optionalSafeCount(rawUsage.completion_tokens);
  const cacheRead = firstOptionalSafeCount(
    promptDetails?.cached_tokens,
    rawUsage.prompt_cache_hit_tokens,
    rawUsage.cache_read_input_tokens,
  );
  const cacheWrite = firstOptionalSafeCount(
    promptDetails?.cache_write_tokens,
    promptDetails?.cache_creation_tokens,
    rawUsage.cache_creation_input_tokens,
  );
  const reasoning = optionalSafeCount(completionDetails?.reasoning_tokens);

  return {
    ...(input !== undefined ? { input } : {}),
    ...(output !== undefined ? { output } : {}),
    ...(cacheRead !== undefined ? { cacheRead } : {}),
    ...(cacheWrite !== undefined ? { cacheWrite } : {}),
    ...(reasoning !== undefined ? { reasoning } : {}),
  };
}

/** Normalize OpenAI Responses `response.usage` (preserves `cacheWrite` and nullable subfields,
 *  ignoring non-object `*_details`). */
export function normalizeResponsesUsage(rawUsage: unknown): Usage {
  if (rawUsage === undefined || rawUsage === null) return {};
  if (!isJsonObject(rawUsage)) throw new ModelError('invalid-usage');

  const inputDetails = isJsonObject(rawUsage.input_tokens_details) ? rawUsage.input_tokens_details : undefined;
  const outputDetails = isJsonObject(rawUsage.output_tokens_details) ? rawUsage.output_tokens_details : undefined;

  const input = optionalSafeCount(rawUsage.input_tokens);
  const output = optionalSafeCount(rawUsage.output_tokens);
  const cacheRead = optionalSafeCount(inputDetails?.cached_tokens);
  const cacheWrite = firstOptionalSafeCount(
    inputDetails?.cache_write_tokens,
    inputDetails?.cache_creation_tokens,
  );
  const reasoning = optionalSafeCount(outputDetails?.reasoning_tokens);

  return {
    ...(input !== undefined ? { input } : {}),
    ...(output !== undefined ? { output } : {}),
    ...(cacheRead !== undefined ? { cacheRead } : {}),
    ...(cacheWrite !== undefined ? { cacheWrite } : {}),
    ...(reasoning !== undefined ? { reasoning } : {}),
  };
}

/** Anthropic Messages usage accumulator with presence-monotonic dimension updates
 *  (newer non-null numbers overwrite; omitted/null fields preserve prior counts),
 *  total input sum (`input_tokens + cache_read_input_tokens + cache_creation_input_tokens`)
 *  with safe-integer overflow rejection, and `output_tokens_details.thinking_tokens` -> `reasoning`. */
export class AnthropicUsageAccumulator {
  private rawInput: number | undefined;
  private cacheRead: number | undefined;
  private cacheWrite: number | undefined;
  private output: number | undefined;
  private reasoning: number | undefined;

  /** Update accumulator from one Anthropic `usage` object.
   *  Returns `{}` if `rawUsage` is missing/null or carried no non-null known fields;
   *  otherwise returns the updated normalized `Usage` snapshot. */
  update(rawUsage: unknown): Usage {
    if (rawUsage === undefined || rawUsage === null) return {};
    if (!isJsonObject(rawUsage)) throw new ModelError('invalid-usage');

    const inTok = optionalSafeCount(rawUsage.input_tokens);
    const crTok = optionalSafeCount(rawUsage.cache_read_input_tokens);
    const cwTok = optionalSafeCount(rawUsage.cache_creation_input_tokens);
    const outTok = optionalSafeCount(rawUsage.output_tokens);
    const outputDetails = isJsonObject(rawUsage.output_tokens_details) ? rawUsage.output_tokens_details : undefined;
    const reasonTok = optionalSafeCount(outputDetails?.thinking_tokens);

    if (
      inTok === undefined
      && crTok === undefined
      && cwTok === undefined
      && outTok === undefined
      && reasonTok === undefined
    ) {
      return {};
    }

    const nextRawInput = inTok !== undefined ? inTok : this.rawInput;
    const nextCacheRead = crTok !== undefined ? crTok : this.cacheRead;
    const nextCacheWrite = cwTok !== undefined ? cwTok : this.cacheWrite;
    const nextOutput = outTok !== undefined ? outTok : this.output;
    const nextReasoning = reasonTok !== undefined ? reasonTok : this.reasoning;

    const totalInput = this.computeTotalInput(nextRawInput, nextCacheRead, nextCacheWrite);

    this.rawInput = nextRawInput;
    this.cacheRead = nextCacheRead;
    this.cacheWrite = nextCacheWrite;
    this.output = nextOutput;
    this.reasoning = nextReasoning;

    return {
      ...(totalInput !== undefined ? { input: totalInput } : {}),
      ...(nextOutput !== undefined ? { output: nextOutput } : {}),
      ...(nextCacheRead !== undefined ? { cacheRead: nextCacheRead } : {}),
      ...(nextCacheWrite !== undefined ? { cacheWrite: nextCacheWrite } : {}),
      ...(nextReasoning !== undefined ? { reasoning: nextReasoning } : {}),
    };
  }

  /** Return the current accumulated normalized `Usage` snapshot (or `{}` if nothing recorded yet). */
  current(): Usage {
    const totalInput = this.computeTotalInput(this.rawInput, this.cacheRead, this.cacheWrite);
    return {
      ...(totalInput !== undefined ? { input: totalInput } : {}),
      ...(this.output !== undefined ? { output: this.output } : {}),
      ...(this.cacheRead !== undefined ? { cacheRead: this.cacheRead } : {}),
      ...(this.cacheWrite !== undefined ? { cacheWrite: this.cacheWrite } : {}),
      ...(this.reasoning !== undefined ? { reasoning: this.reasoning } : {}),
    };
  }

  private computeTotalInput(
    rawInput: number | undefined,
    cacheRead: number | undefined,
    cacheWrite: number | undefined,
  ): number | undefined {
    if (rawInput === undefined && cacheRead === undefined && cacheWrite === undefined) {
      return undefined;
    }
    const a = rawInput ?? 0;
    const b = cacheRead ?? 0;
    const c = cacheWrite ?? 0;
    if (a > Number.MAX_SAFE_INTEGER - b || a + b > Number.MAX_SAFE_INTEGER - c) {
      throw new ModelError('invalid-usage');
    }
    return a + b + c;
  }
}
