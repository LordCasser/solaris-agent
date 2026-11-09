/** Synchronous initial/save checkpoint projection; no writes or admission ownership. */
import { isPromise } from 'node:util/types';
import { ServiceError } from '../errors/serviceError.js';
import { callbackView } from '../records/checkpoint.js';
import type { WorkflowRecord } from '../records/checkpoint.js';
import type { RoundChannel } from '../core/execution/workflow/port.js';

/** Materialize only ordinary JSON containers, without JSON's silent coercions. */
function copyProjection(value: unknown, parents = new Set<object>()): unknown {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (isPromise(value)) {
    // Consume native rejections only; never call an arbitrary thenable's then.
    void Promise.prototype.then.call(value, undefined, () => undefined);
    throw new ServiceError('invalid-progress');
  }
  if (typeof value !== 'object' || value === null || parents.has(value)) throw new ServiceError('invalid-progress');
  const array = Array.isArray(value);
  const prototype: unknown = Object.getPrototypeOf(value);
  if (array ? prototype !== Array.prototype : prototype !== Object.prototype && prototype !== null) throw new ServiceError('invalid-progress');
  if (typeof (value as { then?: unknown }).then === 'function' || Object.getOwnPropertySymbols(value).length > 0) throw new ServiceError('invalid-progress');
  parents.add(value);
  try {
    if (array) {
      if (Object.keys(value).length !== value.length) throw new ServiceError('invalid-progress');
      return Array.from({ length: value.length }, (_, index) => {
        if (!Object.hasOwn(value, index)) throw new ServiceError('invalid-progress');
        return copyProjection(value[index], parents);
      });
    }
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, copyProjection(item, parents)]));
  } finally {
    parents.delete(value);
  }
}

/** Evaluate once over the complete detached callback checkpoint, preserving ServiceError. */
export function evaluateProgress(channel: RoundChannel, checkpoint: WorkflowRecord): unknown {
  try {
    return copyProjection(channel.progress!(callbackView(checkpoint)));
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    throw new ServiceError('invalid-progress');
  }
}
