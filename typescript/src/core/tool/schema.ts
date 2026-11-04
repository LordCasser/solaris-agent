/** Minimal JSON Schema subset that validates model tool arguments.
 *
 * Supported: `type` (string, with `object`/`array` containers), `enum`,
 * `properties`, `required` and array `items`. Anything else in a declared
 * schema is ignored; the tool-conversations contract lets each language pick
 * its own validation mechanism instead of a full schema type system. */
import { isJsonObject } from '../../util/json.js';

export type Schema = Record<string, unknown>;

const TYPES: Readonly<Record<string, (value: unknown) => boolean>> = {
  object: isJsonObject,
  array: (value: unknown): boolean => Array.isArray(value),
  string: (value: unknown): boolean => typeof value === 'string',
  number: (value: unknown): boolean => typeof value === 'number' && Number.isFinite(value),
  integer: (value: unknown): boolean => typeof value === 'number' && Number.isInteger(value),
  boolean: (value: unknown): boolean => typeof value === 'boolean',
};

/** Report the first violated constraint as a stable message, or null when valid. */
export function schemaError(schema: Schema, value: unknown, where: string): string | null {
  const type = schema.type;
  if (typeof type === 'string' && !(TYPES[type]?.(value) ?? false)) return `${where}: expected ${type}`;
  if (Array.isArray(schema.enum) && !schema.enum.some(item => item === value)) return `${where}: outside enum`;
  if (isJsonObject(value)) return objectError(schema, value, where);
  if (Array.isArray(value) && isJsonObject(schema.items)) return itemsError(schema.items as Schema, value, where);
  return null;
}

/** Check one object value against `required` and `properties`. */
function objectError(schema: Schema, value: Record<string, unknown>, where: string): string | null {
  const required = schema.required;
  if (Array.isArray(required)) {
    const missing = required.find(key => !(key in value));
    if (missing !== undefined) return `${where}.${missing}: required`;
  }
  const properties = schema.properties;
  if (!isJsonObject(properties)) return null;
  for (const [key, property] of Object.entries(properties)) {
    if (!isJsonObject(property) || !(key in value)) continue;
    const error = schemaError(property, value[key], `${where}.${key}`);
    if (error !== null) return error;
  }
  return null;
}

/** Check every array item against the shared `items` schema. */
function itemsError(items: Schema, values: readonly unknown[], where: string): string | null {
  for (const [position, item] of values.entries()) {
    const error = schemaError(items, item, `${where}[${position}]`);
    if (error !== null) return error;
  }
  return null;
}
