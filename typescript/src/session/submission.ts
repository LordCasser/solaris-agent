/** Public handle of one accepted submission. */
import type { SubmissionResult } from '../core/surface/views.js';

/** Race one settling promise against a timer; the timer never outlives the wait. */
async function raceTimeout(settling: Promise<boolean>, timeoutMs: number): Promise<boolean> {
  const { promise, resolve } = Promise.withResolvers<false>();
  const timer = setTimeout(resolve, timeoutMs);
  try {
    return await Promise.race([settling, promise]);
10  } finally {
    clearTimeout(timer);
  }
}

/** Awaitable handle to one accepted business input.

    The driving work is cooperatively cancelled through `signal`; a blocked
    projection is the only one a later terminal may replace. */
export class Submission {
  readonly requestId: string;
  private readonly controller = new AbortController();
  private readonly waiters: (() => void)[] = [];
  private result: SubmissionResult | null = null;
  private work: Promise<void> | null = null;
  /** Whether `work` already finished, whatever its outcome; one flag per handle. */
  private done = false;

  constructor(requestId: string) {
    this.requestId = requestId;
  }

  /** Cancellation signal handed to the in-flight attempt. */
  get signal(): AbortSignal {
    return this.controller.signal;
  }

  /** Keep the driving promise referenced so close() can wait for it.

      A submission binds its driving task once — launch and recovery both
      guard on `attached()` — so marking that one promise as done needs no
      identity check. */
  attach(work: Promise<void>): void {
    this.work = work;
    this.done = false;
    void work.then(() => { this.done = true; }, () => { this.done = true; });
  }

  /** Report whether driving work was already attached for this input. */
  attached(): boolean {
    return this.work !== null;
  }

  /** Report whether driving work is attached and still running.

      A submission without attached work is a replayed delivery, and one whose
      work already finished wrote its terminal: neither is in-flight work, so
      neither is something a caller could still be waiting for. */
  settling(): boolean {
    return this.work !== null && !this.done;
  }

  /** Report whether a projection was already published for this input. */
  published(): boolean {
    return this.result !== null;
  }

  /** Publish the latest projection; only a blocked input may be replaced. */
  finish(result: SubmissionResult): void {
    if (this.result !== null && this.result.status !== 'blocked') return;
    this.result = result;
    const waiters = this.waiters.splice(0, this.waiters.length);
    for (const notify of waiters) notify();
  }

  /** Request cooperative cancellation of the in-flight attempt. */
  cancel(): void {
    this.controller.abort();
  }

  /** Wait for the driving work to settle; report whether it did in time.

      A provider or host callback that ignores cooperative cancellation keeps
      its driving work running, so a declared bound ends the wait instead of
      blocking the caller forever; the work itself stays referenced and its
      late result still meets the saved-decision guard. */
  async join(timeoutMs?: number): Promise<boolean> {
    const work = this.work;
    if (work === null) return true;
    const settling = work.then(() => true, () => true);
    if (timeoutMs === undefined) {
      await settling;
      return true;
    }
    return await raceTimeout(settling, timeoutMs);
  }

  /** Wait for the current projection and return it. */
  async wait(): Promise<SubmissionResult> {
    while (this.result === null) {
      await new Promise<void>(resolve => this.waiters.push(resolve));
    }
    return this.result;
  }
}