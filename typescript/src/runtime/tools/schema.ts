/** Minimal JSON Schema subset that validates model tool arguments and structured outputs.
 *
 * Supported: `type` (string or union string[], including `null`, `object`, `array`, `string`,
 * `number`, `integer`, `boolean`), `enum`, `anyOf`, `properties`, `required`,
 * `additionalProperties: false`, and array `items`. */
import { isJsonObject } from '../../util/json.js';

export type Schema = Record<string, unknown>;

const TYPES: Readonly<Record<string, (value: unknown) => boolean>> = {
  object: isJsonObject,
  array: (value: unknown): boolean => Array.isArray(value),
  string: (value: unknown): boolean => typeof value === 'string',
  number: (value: unknown): boolean => typeof value === 'number' && Number.isFinite(value),
  integer: (value: unknown): boolean => typeof value === 'number' && Number.isInteger(value),
  boolean: (value: unknown): boolean => typeof value === 'boolean',
  null: (value: unknown): boolean => value === null,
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

/** The first violated field. `field` starts at `$` for a tool-argument root. */
export function argumentViolation(schema: Schema, value: unknown, where: string, field: string): ArgumentViolation | null {
  if (Array.isArray(schema.anyOf) && schema.anyOf.length > 0) {
    let matched = false;
    let firstErr: ArgumentViolation | null = null;
    for (const branch of schema.anyOf) {
      if (!isJsonObject(branch)) continue;
      const err = argumentViolation(branch as Schema, value, where, field);
      if (err === null) {
        matched = true;
        break;
      }
      if (firstErr === null) firstErr = err;
    }
    if (!matched) {
      return firstErr ?? { message: `${where}: failed anyOf`, field, expected: 'anyOf' };
    }
  }
  const type = schema.type;
  if (typeof type === 'string' && !(TYPES[type]?.(value) ?? false)) {
    return { message: `${where}: expected ${type}`, field, expected: type };
  }
  if (Array.isArray(type)) {
    const allowed = type.filter((t): t is string => typeof t === 'string');
    if (allowed.length > 0 && !allowed.some(t => TYPES[t]?.(value) ?? false)) {
      const expected = allowed.join('|');
      return { message: `${where}: expected ${expected}`, field, expected };
    }
  }
  if (Array.isArray(schema.enum) && !schema.enum.some(item => item === value)) {
    return { message: `${where}: outside enum`, field, expected: 'enum' };
  }
  if (isJsonObject(value)) return objectViolation(schema, value, where, field);
  if (Array.isArray(value) && isJsonObject(schema.items)) return itemsViolation(schema.items as Schema, value, where, field);
  return null;
}

/** Check one object value against `required`, `additionalProperties: false`, and `properties`. */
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
        if (isJsonObject(declared)) {
          if (typeof declared.type === 'string') {
            expected = declared.type;
          } else if (Array.isArray(declared.type)) {
            const names = declared.type.filter((t): t is string => typeof t === 'string');
            if (names.length > 0) expected = names.join('|');
          }
        }
      }
      return { message: `${where}.${name}: required`, field: jsonPointer(field, name), expected };
    }
  }
  if (schema.additionalProperties === false) {
    const allowedKeys = isJsonObject(properties) ? new Set(Object.keys(properties)) : new Set<string>();
    for (const key of Object.keys(value)) {
      if (!allowedKeys.has(key)) {
        return {
          message: `${where}.${key}: additional property not allowed`,
          field: jsonPointer(field, key),
          expected: 'never',
        };
      }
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
