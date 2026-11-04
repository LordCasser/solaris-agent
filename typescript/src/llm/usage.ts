/** Provider usage normalization: unknown fields and non-count values are rejected. */
import { ModelError } from '../errors/modelError.js';
import type { Usage, UsageField } from './types.js';

export const usageFields: readonly UsageField[] = ['input', 'output', 'cacheRead', 'cacheWrite', 'reasoning'];

export function usage(value: Usage): Usage {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new ModelError('invalid-usage');
  if (Object.keys(value).some(field => !usageFields.includes(field as UsageField))) throw new ModelError('invalid-usage');
  const result: Usage = {};
  for (const key of usageFields) {
    const number = value[key];
    if (number === undefined) continue;
    if (!Number.isSafeInteger(number) || number < 0) throw new ModelError('invalid-usage');
    result[key] = number;
  }
  return result;
}
