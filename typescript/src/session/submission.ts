/** Public handle of one accepted submission. */
import type { SubmissionResult } from '../core/surface/views.js';
import type { SubmissionHandle } from './public.js';

/** Race one settling promise against a timer; the timer never outlives the wait. */
async function raceTimeout(settling: Promise<boolean>, timeoutMs: number): Promise<boolean> {
  const { promise, resolve } = Promise.withResolvers<false>();
  const timer = setTimeout(resolve, timeoutMs);
  try {
    return await Promise.race([settling, promise]);
  } finally {
    clearTimeout(timer);
  }
}

/** Awaitable handle to one accepted business input.

    The driving work is cooperatively aborted through `signal`; a blocked
    projection is the only one a later terminal may replace. The host-facing
    part of this handle is `SubmissionHandle` in [public.ts](public.ts): the
    admission identity and `wait`. */
export class Submission implements SubmissionHandle {
  readonly requestId: string;
  private readonly controller = new AbortController();
  private readonly waiters: (() => void)[] = [];
  private result: SubmissionResult | null = null;
  private work: Promise<void> | null = null;
  /** Whether `work` already finished, whatever its outcome; one flag per handle. */
  private done = false;
  /** Whether the attached driving promise itself is still executing. */
  private live = false;

  constructor(requestId: string) {
    this.requestId = requestId;
  }

  /** Cancellation signal handed to the in-flight attempt. */
  get signal(): AbortSignal {
    return this.controller.signal;
  }

  /** Keep the driving promise referenced so close() can wait for it.

      Launch attaches once. An explicit resume of a blocked checkpoint
      attaches again after that drive has finished. Only the current promise
      may mark the handle done, so the earlier drive cannot clear the new one. */
  attach(work: Promise<void>): void {
    this.work = work;
    this.done = false;
    this.live = true;
    void work.then(() => this.finishWork(work), () => this.finishWork(work));
  }

  /** Mark one driving promise finished; only the current one may do so. */
  private finishWork(work: Promise<void>): void {
    if (this.work !== work) return;
    this.done = true;
    this.live = false;
  }

  /** Report whether the attached driving promise is still executing.

      Publishing a blocked checkpoint ends the wait that projection answers but
      not the driver that raised it: a driver suspended in a wait for a
      delegated child is still live. Resume reads this to tell that position
      apart from one whose driver already stopped, which is what decides whether
      re-arming the child suffices or a new drive is needed. */
  running(): boolean {
    return this.live;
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

  /** The published projection is a blocked checkpoint, not an in-flight attempt.

      A drive can publish that checkpoint before its async function unwinds.
      The checkpoint is the terminal of that attempt; resume must not treat the
      unwind as still-running work. */
  blocked(): boolean {
    return this.result?.status === 'blocked';
  }

  /** Publish the latest projection; only a blocked input may be replaced. */
  finish(result: SubmissionResult): void {
    if (this.result !== null && this.result.status !== 'blocked') return;
    this.result = result;
    // The drive that publishes a blocked checkpoint returns as soon as this
    // call returns. Mark it finished before waiters run, so an explicit
    // resume in that turn does not see the attempt as still in flight.
    if (result.status === 'blocked') this.done = true;
    const waiters = this.waiters.splice(0, this.waiters.length);
    for (const notify of waiters) notify();
  }

  /** Wait again on this handle after an explicit resume of its blocked checkpoint.

      The previous wait already observed the blocked projection. Clearing it
      does not notify anyone; the next `wait` parks until the later terminal. */
  reopen(): void {
    if (this.result === null || this.result.status !== 'blocked') return;
    this.result = null;
  }

  /** Abort the local attempt signal. Not a stop decision.

      The persistent `stop` record and the input's terminal are committed by
      `Session.cancel` before this runs; aborting alone ends nothing and is
      never a host capability, so the only cancellation meaning a caller sees
      is the session's. */
  abort(): void {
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