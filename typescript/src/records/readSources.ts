/** Original material-source declarations, interpreted without runtime bindings. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';

const TOOL_NAME = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

function jsonRecord(value: unknown): value is Record<string, unknown> {
  return isJsonObject(value) && (Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null);
}

/** One frozen source list: non-empty unique strings, in their saved order. */
function sourceList(value: unknown): readonly string[] {
  if (!Array.isArray(value)) throw new ServiceError('corrupt-session', 503);
  const sources: string[] = [];
  for (const item of value) {
    if (typeof item !== 'string' || item === '') throw new ServiceError('corrupt-session', 503);
    if (sources.includes(item)) throw new ServiceError('corrupt-session', 503);
    sources.push(item);
  }
  return sources;
}

/** Validate and copy the optional sources saved on one call record.

    A missing field is a record written before dispatch saved the sources in
    effect, so the caller falls back to the declared tool sources. A present
    field is the exact frozen set: non-empty unique strings, and anything else
    is corruption rather than a silently narrowed material closure. */
export function callSources(call: unknown): readonly string[] | undefined {
  if (!jsonRecord(call)) throw new ServiceError('corrupt-session', 503);
  if (!Object.hasOwn(call, 'sources')) return undefined;
  return sourceList(call.sources);
}

/** Validate the complete saved declaration before looking up one tool. */
export function toolSources(records: ReadonlyMap<string, unknown>, name: string): readonly string[] | undefined {
  const session = records.get('session');
  if (!jsonRecord(session)) throw new ServiceError('corrupt-session', 503);
  if (!Object.hasOwn(session, 'toolSources')) throw new ServiceError('authorization-unavailable', 503);
  const sources = session.toolSources;
  if (!jsonRecord(sources)) throw new ServiceError('corrupt-session', 503);
  for (const key of Reflect.ownKeys(sources)) {
    if (typeof key !== 'string' || !TOOL_NAME.test(key)) throw new ServiceError('corrupt-session', 503);
    const value = sources[key];
    if (!Array.isArray(value) || Array.from(value).some(source => typeof source !== 'string' || source.length === 0)
      || new Set(value).size !== value.length) throw new ServiceError('corrupt-session', 503);
  }
  return Object.hasOwn(sources, name) ? [...sources[name] as string[]] : undefined;
}
