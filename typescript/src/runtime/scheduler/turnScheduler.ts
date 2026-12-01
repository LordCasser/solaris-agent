export interface ScheduledCall {
  callRef: string;
  mode: 'parallel' | 'serial' | 'control' | 'suspend';
  /** Resolve only after committing the outcome and confirming exit or service readiness. */
  start: (signal: AbortSignal) => Promise<void>;
  /** Commit the cancellation synchronously before dispatch can resume. */
  cancelQueued?(): void;
}

export interface ScheduledCallSnapshot {
  callRef: string;
  state: 'queued' | 'running' | 'awaiting-approval';
}

export type TurnSchedulerError =
  | { phase: 'start' | 'cancelQueued'; callRef: string; error: unknown }
  | { phase: 'subscribe'; error: unknown };

type CallStatus =
  | { state: 'queued' | 'awaiting-approval' }
  | { state: 'running'; controller: AbortController };

interface CallEntry extends ScheduledCall {
  status: CallStatus;
  priority?: boolean;
}

/** An event-driven five-lane scheduler for the accepted calls of one Turn. */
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
    const batch: CallEntry[] = Array.from(calls, ({ callRef, mode, start, cancelQueued }) => ({
      callRef, mode, start, cancelQueued, status: { state: 'queued' },
    }));
    if (batch.length === 0) return;
    if (this.stopped) throw new Error('Turn scheduler is stopped');

    const batchRefs = new Set<string>();
    for (const { callRef } of batch) {
      if (batchRefs.has(callRef) || this.admittedRefs.has(callRef)) {
        throw new Error(`Call already admitted: ${callRef}`);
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
    return Array.from(this.calls.values(), ({ callRef, status }) => ({
      callRef,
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
    if (entry === undefined) return false;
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

  /** Release a running call's concurrency slot while it awaits HITL tool approval (Layer 5).
   *  Immediately pumps queued sibling calls into the freed slot. */
  suspendForApproval(callRef: string): boolean {
    if (this.stopped) return false;
    const entry = this.calls.get(callRef);
    if (entry === undefined || entry.status.state !== 'running') return false;
    this.advance(() => {
      entry.status = { state: 'awaiting-approval' };
      this.changed = true;
    });
    return true;
  }

  /** Re-enqueue an approved call at high priority so it acquires the next free slot and executes. */
  resumeApproved(callRef: string, runApproved: (signal: AbortSignal) => Promise<void>): boolean {
    if (this.stopped) return false;
    const entry = this.calls.get(callRef);
    if (entry === undefined || entry.status.state !== 'awaiting-approval') return false;
    this.advance(() => {
      entry.start = runApproved;
      entry.priority = true;
      entry.status = { state: 'queued' };
      this.changed = true;
    });
    return true;
  }

  /** Complete an approval-denied or approval-expired call without acquiring a slot. */
  finishWithoutSlot(callRef: string): boolean {
    const entry = this.calls.get(callRef);
    if (entry === undefined || entry.status.state !== 'awaiting-approval') return false;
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

  private next(): CallEntry | undefined {
    let runningSlots = 0;
    for (const { mode, status } of this.calls.values()) {
      if (mode !== 'control' && mode !== 'suspend' && status.state === 'running') {
        runningSlots += 1;
      }
    }
    // High-priority approved calls reclaim the first free slot ahead of normal queued calls.
    if (runningSlots < this.limit) {
      for (const entry of this.calls.values()) {
        if (entry.priority === true && entry.status.state === 'queued' && entry.mode === 'parallel') {
          entry.priority = false;
          return entry;
        }
      }
    }
    // Zero-slot SuspendWait (L2) enters immediately alongside running control/serial/full pool.
    for (const entry of this.calls.values()) {
      if (entry.mode === 'suspend' && entry.status.state === 'queued') {
        return entry;
      }
    }
    let hasEarlierWork = false;
    let hasEarlierSerial = false;
    for (const entry of this.calls.values()) {
      const { mode, status } = entry;
      if (status.state === 'awaiting-approval') continue;
      if (mode === 'suspend') continue;
      const canEnter = mode === 'parallel' || mode === 'control'
        ? !hasEarlierSerial
        : !hasEarlierWork && !hasEarlierSerial;
      if (status.state === 'queued' && canEnter) {
        if (mode === 'control') return entry;
        if (runningSlots < this.limit) return entry;
      }
      // Control holds its tail until completion; serial (L4) drains earlier work and holds later ordinary/control calls.
      if (mode === 'control') break;
      if (mode === 'serial') {
        hasEarlierSerial = true;
        hasEarlierWork = true;
        continue;
      }
      hasEarlierWork = true;
    }
    return undefined;
  }

  private dispatch(entry: CallEntry): void {
    const controller = new AbortController();
    entry.status = { state: 'running', controller };
    this.changed = true;
    try {
      Promise.resolve(entry.start(controller.signal)).then(
        () => this.advance(() => {
          if (entry.status.state === 'awaiting-approval') return;
          this.remove(entry);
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
