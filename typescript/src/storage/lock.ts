/** Lifecycle ownership lock for one writable data volume. */
import { mkdirSync, realpathSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { ServiceError } from '../errors/serviceError.js';

const LOCK_NAME = '.solaris-agent.lock';

/** Real-path owners held by this process; the OS lock alone is per-process. */
const owners = new Set<string>();

function busy(error: unknown): boolean {
  const code = (error as { errcode?: unknown } | null)?.errcode;
  return code === 5 || code === 6;
}

function alreadyOpen(): ServiceError {
  return new ServiceError('volume-already-open', 409, { constraint: 'storage-owner' });
}

/** Exclusive lifecycle lock over one data directory (SQLite BEGIN EXCLUSIVE).

    The lock is an open `BEGIN EXCLUSIVE` transaction on a SQLite database
    file inside the volume: SQLite opens the database descriptor with
    `O_CLOEXEC` (`FD_CLOEXEC`) so tool-spawned child processes never inherit
    the lock handle across `exec`, and the OS releases it when the owning
    process dies so a crashed owner cannot wedge the volume. SQLite's file
    locks are per-process, so a same-process second acquire is refused by the
    owners set. The database file itself may remain after close; ownership is
    the held transaction, not the file's existence. */
export class VolumeLock {
  readonly path: string;
  private readonly real: string;
  private database: DatabaseSync | null = null;

  constructor(directory: string) {
    let real: string;
    try {
      mkdirSync(directory, { recursive: true, mode: 0o700 });
      real = realpathSync(directory);
    } catch {
      throw new ServiceError('storage-failed', 503);
    }
    if (owners.has(real)) throw alreadyOpen();
    let database: DatabaseSync | undefined;
    try {
      database = new DatabaseSync(join(real, LOCK_NAME), { timeout: 0 });
      database.exec('BEGIN EXCLUSIVE');
    } catch (error) {
      try {
        database?.close();
      } catch {
        // The failed acquisition is already unowned; its close failure is not the reason.
      }
      if (busy(error)) throw alreadyOpen();
      throw new ServiceError('storage-failed', 503);
    }
    owners.add(real);
    this.real = real;
    this.path = join(real, LOCK_NAME);
    this.database = database;
  }

  /** Release the volume so another process can become its owner. */
  close(): void {
    const database = this.database;
    this.database = null;
    if (database === null) return;
    owners.delete(this.real);
    let failure: unknown = null;
    try {
      database.exec('ROLLBACK');
    } catch (error) {
      failure = error;
    }
    try {
      database.close();
    } catch (error) {
      failure ??= error;
    }
    if (failure !== null) throw new ServiceError('storage-failed', 503);
  }
}
