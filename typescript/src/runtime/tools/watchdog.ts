/** Tier 2 single-tool execution timeout watchdog with optional heartbeat renewal (L4 leaf). */
import { ServiceError } from '../../errors/serviceError.js';
import { callLater, type Timer } from '../../util/time.js';

export type ToolExecutionWatchdog = {
  readonly signal: AbortSignal;
  heartbeat(): void;
  timedOut(): boolean;
  dispose(): void;
};

/** Tier 2 watchdog: isolates single-tool execution timeout (`toolExecutionTimeoutMs`) with optional `heartbeat()`. */
export function createToolWatchdog(timeoutMs: number | undefined, parentSignal: AbortSignal): ToolExecutionWatchdog {
  const controller = new AbortController();
  let expired = false;
  let timer: Timer | undefined;
  let disposed = false;

  const onParentAbort = (): void => {
    if (!controller.signal.aborted) controller.abort(parentSignal.reason);
  };
  if (parentSignal.aborted) {
    controller.abort(parentSignal.reason);
  } else {
    parentSignal.addEventListener('abort', onParentAbort, { once: true });
  }

  const arm = (): void => {
    timer?.cancel();
    timer = undefined;
    if (disposed || timeoutMs === undefined || controller.signal.aborted) return;
    timer = callLater(timeoutMs, () => {
      if (disposed || controller.signal.aborted) return;
      expired = true;
      controller.abort(new ServiceError('tool-timeout', 408, { limit: timeoutMs }));
    });
  };

  arm();

  return {
    signal: controller.signal,
    heartbeat: () => arm(),
    timedOut: () => expired,
    dispose: () => {
      if (disposed) return;
      disposed = true;
      timer?.cancel();
      timer = undefined;
      parentSignal.removeEventListener('abort', onParentAbort);
    },
  };
}
