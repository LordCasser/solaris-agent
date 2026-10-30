import { createHash } from 'node:crypto';
import { readFile, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import type { Json, Usage, UsageField } from './types.js';

export class ServiceError extends Error {
  declare readonly details?: { [key: string]: Json };
  constructor(readonly code: string, readonly status = 400, details?: { [key: string]: Json }) { super(code); if(details!==undefined)this.details=details; }
}
export class ModelError extends Error {
  constructor(readonly code: string, readonly retryable = false, readonly retryAfterMs = 0) { super(code); }
}
export function json<T>(value: T): T {
  const visit = (v: unknown): void => {
    if (v === null || typeof v === 'string' || typeof v === 'boolean') return;
    if (typeof v === 'number' && Number.isFinite(v)) return;
    if (Array.isArray(v)) { v.forEach(visit); return; }
    if (typeof v === 'object' && Object.getPrototypeOf(v) === Object.prototype) { Object.values(v).forEach(visit); return; }
    throw new ServiceError('invalid-json');
  };
  try { visit(value); return JSON.parse(JSON.stringify(value)) as T; }
  catch { throw new ServiceError('invalid-json'); }
}
export function freeze<T>(value: T): T {
  if (value && typeof value === 'object') { Object.values(value).forEach(freeze); Object.freeze(value); }
  return value;
}
export function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new ServiceError('invalid-object');
  return value as Record<string, unknown>;
}
export function keys(value: unknown, allowed: string[]): void {
  if (Object.keys(object(value)).some(k => !allowed.includes(k))) throw new ServiceError('unsupported-configuration');
}
export function positive(value: number): void {
  if (!Number.isSafeInteger(value) || value <= 0) throw new ServiceError('invalid-limit');
}
export function validSession(id: string): void {
  if (typeof id !== 'string' || !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(id)) throw new ServiceError('invalid-session-id');
}
export function validChannel(name: string): void {
  if (typeof name !== 'string' || !/^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$/.test(name)) throw new ServiceError('invalid-channel');
}
export function validRequest(id: string): void {
  if (typeof id !== 'string' || !/^[a-zA-Z0-9_.-]{1,128}$/.test(id) || id === '.' || id === '..') throw new ServiceError('invalid-request-id');
}
export function usage(value: Usage): Usage {
  if(!value||typeof value!=='object'||Array.isArray(value)||Object.keys(value).some(field=>!usageFields.includes(field as UsageField)))throw new ModelError('invalid-usage');
  const result: Usage = {};
  for (const key of ['input', 'output', 'cacheRead', 'cacheWrite', 'reasoning'] as const) {
    const n = value[key];
    if (n !== undefined) {
      if (!Number.isSafeInteger(n) || n < 0) throw new ModelError('invalid-usage');
      result[key] = n;
    }
  }
  return result;
}
export const usageFields:readonly UsageField[]=['input','output','cacheRead','cacheWrite','reasoning'];
export function mergeUsage(previous:{usage:Usage;finalFields:readonly UsageField[]},value:Usage,finalFields:readonly UsageField[]=[]):{usage:Usage;finalFields:UsageField[]} {
  const next=usage(value);
  if(!Array.isArray(finalFields)||finalFields.some((field:UsageField)=>!usageFields.includes(field)||next[field]===undefined))throw new ModelError('invalid-usage');
  for(const field of previous.finalFields)if(next[field]!==undefined&&next[field]!==previous.usage[field])throw new ModelError('invalid-usage');
  const merged={...previous.usage,...next},final=usageFields.filter(field=>previous.finalFields.includes(field)||finalFields.includes(field));
  for(const [part,total] of [['cacheRead','input'],['cacheWrite','input'],['reasoning','output']] as const)if(final.includes(part)&&(!final.includes(total)||merged[part]!>merged[total]!))throw new ModelError('invalid-usage');
  return {usage:merged,finalFields:final};
}
export function digest(value: unknown): string { return createHash('sha256').update(JSON.stringify(value)).digest('hex'); }
// A conservative artifact hash: include the service build, business modules and lockfile.
export async function hashArtifacts(paths: string[]): Promise<string> {
  const hash = createHash('sha256');
  const files: string[] = [];
  async function walk(path: string) {
    try {
      for (const item of (await readdir(path, { withFileTypes: true })).sort((a,b) => a.name.localeCompare(b.name))) {
        if (item.isDirectory()) await walk(join(path, item.name));
        else if (item.isFile()) files.push(join(path, item.name));
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOTDIR') throw error;
      files.push(path);
    }
  }
  for (const path of paths) await walk(path);
  for (const path of files) { const bytes = await readFile(path); hash.update(String(bytes.length)).update(':').update(bytes); }
  return hash.digest('hex');
}
export async function bounded<T>(fn: (signal: AbortSignal) => Promise<T> | T, timeoutMs: number, outer?: AbortSignal): Promise<T> {
  const controller = new AbortController();
  const signal = outer ? AbortSignal.any([outer, controller.signal]) : controller.signal;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let abort: (() => void) | undefined;
  try {
    return await Promise.race([
      Promise.resolve().then(() => { signal.throwIfAborted(); return fn(signal); }),
      new Promise<never>((_, reject) => {
        abort = () => reject(signal.reason);
        if (signal.aborted) return abort();
        signal.addEventListener('abort', abort, { once: true });
        timer = setTimeout(() => controller.abort(new ServiceError('timeout', 503)), timeoutMs);
      }),
    ]);
  } finally { clearTimeout(timer); if (abort) signal.removeEventListener('abort', abort); }
}
export function asJson(value: unknown): Json { return json(value) as Json; }
