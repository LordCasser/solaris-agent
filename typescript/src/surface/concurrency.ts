/** Reentrancy-guarded `CommitMutex`, `AsyncLocalStorage` lock-detachment helpers, and `ToolRetirementTracker` (Layer 3). */
import { AsyncLocalStorage } from 'node:async_hooks';
import type { ToolDefinition } from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';

const activeCommitMutexes = new AsyncLocalStorage<ReadonlySet<CommitMutex>>();
const activeServerTokens = new AsyncLocalStorage<ReadonlySet<object>>();
const EMPTY_MUTEX_SET: ReadonlySet<CommitMutex> = new Set();
const EMPTY_SERVER_SET: ReadonlySet<object> = new Set();

/** Assert the current async task is NOT reentering a `CommitMutex` belonging to `serverToken`. */
export function assertNotReentrantForServer(serverToken: object): void {
  if (activeServerTokens.getStore()?.has(serverToken)) {
    throw new ServiceError('reentrant-surface-update', 409);
  }
}

/** Run a detached background task or timer outside the caller's `CommitMutex` AsyncLocalStorage context. */
export function runDetachedFromCommitLock<T>(fn: () => T): T {
  return activeCommitMutexes.run(EMPTY_MUTEX_SET, () =>
    activeServerTokens.run(EMPTY_SERVER_SET, fn),
  );
}

/** FIFO async mutex with task-local `AsyncLocalStorage` reentrancy detection (`409 reentrant-surface-update`). */
export class CommitMutex {
  private chain: Promise<void> = Promise.resolve();

  constructor(private readonly serverToken?: object) {}

  isHeldByCurrentTask(): boolean {
    return activeCommitMutexes.getStore()?.has(this) === true;
  }

  assertNotReentrant(): void {
    if (this.isHeldByCurrentTask()) {
      throw new ServiceError('reentrant-surface-update', 409);
    }
  }

  acquire(): Promise<() => void> {
    if (this.isHeldByCurrentTask()) {
      return Promise.reject(new ServiceError('reentrant-surface-update', 409));
    }
    let releaseFn!: () => void;
    const gate = new Promise<void>(resolve => {
      releaseFn = resolve;
    });
    const acquired = this.chain.then(() => releaseFn);
    this.chain = this.chain.then(() => gate);
    return acquired;
  }

  async run<T>(fn: () => Promise<T> | T): Promise<T> {
    const release = await this.acquire();
    try {
      const nextMutexes = new Set(activeCommitMutexes.getStore());
      nextMutexes.add(this);
      const nextServers = new Set(activeServerTokens.getStore());
      if (this.serverToken !== undefined) nextServers.add(this.serverToken);
      return await activeCommitMutexes.run(nextMutexes, () =>
        activeServerTokens.run(nextServers, () => fn()),
      );
    } finally {
      release();
    }
  }

  /** Run `fn` inside the task-local context of a set of already-acquired mutexes (used by `updateSurface`). */
  static runInContext<T>(
    mutexes: Iterable<CommitMutex>,
    serverToken: object,
    fn: () => Promise<T> | T,
  ): Promise<T> | T {
    const nextMutexes = new Set(activeCommitMutexes.getStore());
    for (const m of mutexes) nextMutexes.add(m);
    const nextServers = new Set(activeServerTokens.getStore());
    nextServers.add(serverToken);
    return activeCommitMutexes.run(nextMutexes, () =>
      activeServerTokens.run(nextServers, () => fn()),
    );
  }
}

/** Tracks in-flight and approved-pending domain tool leases per `ToolDefinition` instance for `updateSurface().retired`. */
export class ToolRetirementTracker {
  private readonly counts = new Map<ToolDefinition, number>();
  private readonly waiters = new Set<{ readonly targets: ReadonlySet<ToolDefinition>; readonly resolve: () => void }>();

  acquire(def: ToolDefinition): () => void {
    this.counts.set(def, (this.counts.get(def) ?? 0) + 1);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const next = (this.counts.get(def) ?? 1) - 1;
      if (next <= 0) this.counts.delete(def);
      else this.counts.set(def, next);
      this.checkWaiters();
    };
  }

  /** Return a Promise that resolves once all currently active leases for any `ToolDefinition` in `retiredTools` drain. */
  waitForDrain(retiredTools: ReadonlySet<ToolDefinition>): Promise<void> {
    if (retiredTools.size === 0 || !this.hasActive(retiredTools)) {
      return Promise.resolve();
    }
    return new Promise<void>(resolve => {
      const entry = { targets: retiredTools, resolve };
      this.waiters.add(entry);
    });
  }

  private hasActive(targets: ReadonlySet<ToolDefinition>): boolean {
    for (const def of targets) {
      if ((this.counts.get(def) ?? 0) > 0) return true;
    }
    return false;
  }

  private checkWaiters(): void {
    for (const waiter of [...this.waiters]) {
      if (!this.hasActive(waiter.targets)) {
        this.waiters.delete(waiter);
        waiter.resolve();
      }
    }
  }
}
