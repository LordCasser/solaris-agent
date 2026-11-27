export interface ScheduledCall {
  callRef: string;
  queueId?: number;
  mode: 'parallel' | 'serial' | 'force' | 'control';
  /** Resolve only after committing the outcome and confirming exit or service readiness. */
  start: (queueId: number | undefined, signal: AbortSignal) => Promise<void>;
  /** Commit the cancellation synchronously before dispatch can resume. */
  cancelQueued?(): void;
}

export interface ScheduledCallSnapshot {
  callRef: string;
  queueId?: number;
  state: 'queued' | 'running' | 'awaiting-send';
}

export type TurnSchedulerError =
  | { phase: 'start' | 'cancelQueued'; callRef: string; error: unknown }
  | { phase: 'subscribe'; error: unknown };

type CallStatus =
  | { state: 'queued' | 'awaiting-send' }
  | { state: 'running'; controller: AbortController };

interface CallEntry extends ScheduledCall {
  status: CallStatus;
}

type Dispatch = { entry: CallEntry; queueId: number | undefined };

/** An event-driven scheduler for the accepted calls of one Turn. */
export class TurnScheduler {
  private readonly calls = new Map<string, CallEntry>();
  private readonly admittedRefs = new Set<string>();
  private readonly listeners = new Set<() => void>();
  private readonly errorListeners = new Set<(event: TurnSchedulerError) => void>();
  private readonly errors: TurnSchedulerError[] = [];
  private stopped = false;
  private advancing = false;
  private changed = false;

  constructor(private readonly limit: number) {
    if (!Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Turn scheduler limit must be a positive safe integer');
    }
  }

  /** Register the entire batch before entering any callback. Call refs are unique for this Turn. */
  admit(calls: readonly ScheduledCall[]): void {
    const batch: CallEntry[] = Array.from(calls, ({ callRef, queueId, mode, start, cancelQueued }) => ({
      callRef, queueId, mode, start, cancelQueued, status: { state: 'queued' },
    }));
    if (batch.length === 0) return;
    if (this.stopped) throw new Error('Turn scheduler is stopped');

    const batchRefs = new Set<string>();
    for (const { callRef, queueId } of batch) {
      if (batchRefs.has(callRef) || this.admittedRefs.has(callRef)) {
        throw new Error(`Call already admitted: ${callRef}`);
      }
      if (queueId !== undefined && (!Number.isSafeInteger(queueId) || queueId < 1 || queueId > this.limit)) {
        throw new RangeError(`Queue ID must be an integer between 1 and ${this.limit}`);
      }
      batchRefs.add(callRef);
    }

    this.advance(() => {
      for (const entry of batch) {
        this.calls.set(entry.callRef, entry);
        this.admittedRefs.add(entry.callRef);
      }
      this.changed = true;
    });
  }

  snapshot(): ScheduledCallSnapshot[] {
    return Array.from(this.calls.values(), ({ callRef, queueId, status }) => ({
      callRef,
      ...(queueId === undefined ? {} : { queueId }),
      state: status.state,
    }));
  }

  /** A synchronous wake-up after dispatch reaches a stable snapshot, or on stop. */
  subscribe(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => { this.listeners.delete(listener); };
  }

  /** Callback failures. Start and queued-cancellation failures stop the scheduler before notification. */
  subscribeErrors(listener: (event: TurnSchedulerError) => void): () => void {
    this.errorListeners.add(listener);
    return () => { this.errorListeners.delete(listener); };
  }

  cancel(callRef: string): boolean {
    if (this.stopped) return false;
    const entry = this.calls.get(callRef);
    if (entry === undefined || entry.status.state === 'awaiting-send') return false;
    const status = entry.status;
    if (status.state === 'running') {
      if (status.controller.signal.aborted) return false;
      this.advance(() => status.controller.abort());
    } else {
      this.advance(() => {
        this.remove(entry);
        this.cancelQueued(entry);
      });
    }
    return true;
  }

  /** Release the completed force call after the owner commits its transport confirmation. */
  release(callRef: string): boolean {
    if (this.stopped) return false;
    const entry = this.calls.get(callRef);
    if (entry?.status.state !== 'awaiting-send') return false;
    this.advance(() => this.remove(entry));
    return true;
  }

  stop(): void {
    this.advance(() => this.close());
  }

  private advance(change: () => void): void {
    if (this.advancing) {
      change();
      return;
    }
    this.advancing = true;
    try {
      change();
      this.pump();
    } finally {
      this.advancing = false;
    }
  }

  private pump(): void {
    // Reentrant changes are visible immediately. The outer pump resumes dispatch
    // after callbacks return, including callbacks that commit queued cancellation.
    for (;;) {
      const next = this.stopped ? undefined : this.next();
      if (next !== undefined) {
        this.dispatch(next);
        continue;
      }
      if (this.errors.length > 0) {
        for (const event of this.errors.splice(0)) this.notifyError(event);
        continue;
      }
      if (!this.changed) return;
      this.changed = false;
      for (const listener of [...this.listeners]) {
        if (!this.listeners.has(listener)) continue;
        try { listener(); } catch (error) {
          this.errors.push({ phase: 'subscribe', error });
        }
      }
    }
  }

  private next(): Dispatch | undefined {
    const namedQueues = new Set<number>();
    const unavailableQueues = new Set<number>();
    for (const { queueId, mode, status } of this.calls.values()) {
      if (queueId === undefined) continue;
      namedQueues.add(queueId);
      if (mode !== 'control' && status.state === 'running') unavailableQueues.add(queueId);
    }
    const emptyQueue = this.firstAvailableQueue(namedQueues);
    let hasEarlierWork = false;
    for (const entry of this.calls.values()) {
      const { queueId, mode, status } = entry;
      if (status.state === 'queued' && (mode === 'parallel' || mode === 'control' || !hasEarlierWork)) {
        if (queueId !== undefined) {
          if (!unavailableQueues.has(queueId)) return { entry, queueId };
        } else if (mode === 'control') {
          return { entry, queueId: undefined };
        } else {
          // Later explicit calls affect the empty-queue preference, but only
          // running work and earlier queue entries can make a queue unavailable.
          const availableQueue = emptyQueue ?? this.firstAvailableQueue(unavailableQueues);
          if (availableQueue !== undefined) return { entry, queueId: availableQueue };
        }
      }
      // A control can enter alongside older parallel work, then holds its tail
      // just like an exclusive call, even while it is waiting to enter.
      if (mode !== 'parallel') break;
      if (queueId !== undefined) unavailableQueues.add(queueId);
      hasEarlierWork = true;
    }
    return undefined;
  }

  private firstAvailableQueue(used: ReadonlySet<number>): number | undefined {
    for (let queueId = 1; queueId <= this.limit; queueId++) {
      if (!used.has(queueId)) return queueId;
    }
    return undefined;
  }

  private dispatch({ entry, queueId }: Dispatch): void {
    const controller = new AbortController();
    entry.queueId = queueId;
    entry.status = { state: 'running', controller };
    this.changed = true;
    try {
      Promise.resolve(entry.start(queueId, controller.signal)).then(
        () => this.advance(() => {
          if (entry.mode === 'force' && !this.stopped) {
            entry.status = { state: 'awaiting-send' };
            this.changed = true;
          } else {
            this.remove(entry);
          }
        }),
        (error: unknown) => this.advance(() => this.failStart(entry, error)),
      );
    } catch (error) {
      this.failStart(entry, error);
    }
  }

  private failStart(entry: CallEntry, error: unknown): void {
    this.errors.push({ phase: 'start', callRef: entry.callRef, error });
    this.close();
    this.remove(entry);
  }

  private remove(entry: CallEntry): void {
    this.calls.delete(entry.callRef);
    this.changed = true;
  }

  private cancelQueued(entry: CallEntry): void {
    try {
      entry.cancelQueued?.();
    } catch (error) {
      this.errors.push({ phase: 'cancelQueued', callRef: entry.callRef, error });
      this.close();
    }
  }

  private close(): void {
    if (this.stopped) return;
    this.stopped = true;
    this.changed = true;
    const queued: CallEntry[] = [];
    const controllers: AbortController[] = [];
    for (const entry of this.calls.values()) {
      if (entry.status.state === 'running') {
        controllers.push(entry.status.controller);
      } else {
        this.calls.delete(entry.callRef);
        if (entry.status.state === 'queued') queued.push(entry);
      }
    }
    for (const controller of controllers) controller.abort();
    for (const entry of queued) this.cancelQueued(entry);
  }

  private notifyError(event: TurnSchedulerError): void {
    for (const listener of [...this.errorListeners]) {
      if (!this.errorListeners.has(listener)) continue;
      try { listener(event); } catch {
        // Error observers cannot interfere with teardown or other observers.
      }
    }
  }
}
