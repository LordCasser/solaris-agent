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

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** The first violated argument constraint. `field` is a JSON path from `$`. */
export type ArgumentViolation = { message: string; field: string; expected: string };

/** One JSON-path step that names the key, never the rejected value. */
export function jsonPointer(field: string, key: string | number): string {
  if (typeof key === 'number') return `${field}[${key}]`;
  if (IDENT.test(key)) return `${field}.${key}`;
  return `${field}[${JSON.stringify(key)}]`;
}

/** Report the first violated constraint as a stable message, or null when valid. */
export function schemaError(schema: Schema, value: unknown, where: string): string | null {
  return argumentViolation(schema, value, where, '$')?.message ?? null;
}

/** The first violated field. `field` starts at `$` for a tool-argument root. */
export function argumentViolation(schema: Schema, value: unknown, where: string, field: string): ArgumentViolation | null {
  const type = schema.type;
  if (typeof type === 'string' && !(TYPES[type]?.(value) ?? false)) {
    return { message: `${where}: expected ${type}`, field, expected: type };
  }
  if (Array.isArray(schema.enum) && !schema.enum.some(item => item === value)) {
    return { message: `${where}: outside enum`, field, expected: 'enum' };
  }
  if (isJsonObject(value)) return objectViolation(schema, value, where, field);
  if (Array.isArray(value) && isJsonObject(schema.items)) return itemsViolation(schema.items as Schema, value, where, field);
  return null;
}

/** Check one object value against `required` and `properties`. */
function objectViolation(schema: Schema, value: Record<string, unknown>, where: string, field: string): ArgumentViolation | null {
  const required = schema.required;
  const properties = schema.properties;
  if (Array.isArray(required)) {
    const missing = required.find(key => !(key in value));
    if (missing !== undefined) {
      const name = typeof missing === 'string' || typeof missing === 'number' ? missing : String(missing);
      let expected = 'required';
      if (typeof missing === 'string' && isJsonObject(properties)) {
        const declared = properties[missing];
        if (isJsonObject(declared) && typeof declared.type === 'string') expected = declared.type;
      }
      return { message: `${where}.${name}: required`, field: jsonPointer(field, name), expected };
    }
  }
  if (!isJsonObject(properties)) return null;
  for (const [key, property] of Object.entries(properties)) {
    if (!isJsonObject(property) || !(key in value)) continue;
    const error = argumentViolation(property, value[key], `${where}.${key}`, jsonPointer(field, key));
    if (error !== null) return error;
  }
  return null;
}

/** Check every array item against the shared `items` schema. */
function itemsViolation(items: Schema, values: readonly unknown[], where: string, field: string): ArgumentViolation | null {
  for (const [position, item] of values.entries()) {
    const error = argumentViolation(items, item, `${where}[${position}]`, `${field}[${position}]`);
    if (error !== null) return error;
  }
  return null;
}
