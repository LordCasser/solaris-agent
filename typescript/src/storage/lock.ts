/** Lifecycle ownership lock for one writable data volume or session. */
import {
  closeSync,
  existsSync,
  fstatSync,
  mkdirSync,
  openSync,
  realpathSync,
  rmSync,
  statSync,
} from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { ServiceError } from '../errors/serviceError.js';
import { DEFAULT_LOCK_FILE } from './layout.js';

export type LockOptions = {
  /** Single-segment lock filename inside `directory` (defaults to neutral `'.lock'`). */
  readonly lockFile?: string;
  /** When set, contention reports `409 session-already-open` scoped to this session. */
  readonly sessionId?: string;
  /** Whether to create `directory` if missing (defaults to `true`; pass `false` for existing-session open/delete). */
  readonly createDir?: boolean;
  /** Internal test hook invoked between probe-fd open and `BEGIN EXCLUSIVE` for deterministic stale-inode testing. */
  readonly _beforeAcquireHook?: () => void;
};

const MAX_LOCK_RETRIES = 8;

/** Real-path owners held by this process; the OS lock alone is per-process. */
const owners = new Set<string>();

function busy(error: unknown): boolean {
  const code = (error as { errcode?: unknown } | null)?.errcode;
  if (typeof code !== 'number') return false;
  const primary = code & 0xff;
  return primary === 5 || primary === 6;
}

function alreadyOpen(sessionId?: string): ServiceError {
  if (sessionId !== undefined) {
    return new ServiceError('session-already-open', 409, { constraint: 'storage-owner', sessionId });
  }
  return new ServiceError('volume-already-open', 409, { constraint: 'storage-owner' });
}

function canonicalRealDir(directory: string): string {
  return typeof realpathSync.native === 'function'
    ? realpathSync.native(directory)
    : realpathSync(directory);
}

/** Best-effort cleanup of a released lock file and any SQLite rollback sidecars after deletion. */
export function cleanupLockArtifacts(lockPath: string): void {
  for (const suffix of ['', '-journal', '-wal', '-shm']) {
    try {
      rmSync(`${lockPath}${suffix}`, { force: true });
    } catch {
      // Ignore cleanup errors on already-removed or platform-busy sidecars.
    }
  }
}

/** Exclusive lifecycle lock over one data directory or session (SQLite BEGIN EXCLUSIVE).

    The lock is an open `BEGIN EXCLUSIVE` transaction on a SQLite database
    file inside the target directory: SQLite opens the database descriptor with
    `O_CLOEXEC` (`FD_CLOEXEC`) so tool-spawned child processes never inherit
    the lock handle across `exec`, and the OS releases it when the owning
    process dies so a crashed owner cannot wedge the volume or session.

    On POSIX, SQLite uses process-scoped `fcntl` byte-range locks:
    1. Same-process re-entry is rejected up front by the `owners` set BEFORE
       opening any file descriptor on the lock path.
    2. A companion probe descriptor (`openSync(..., 'a')`) records the pre-lock
       `(dev, ino)` and stays open until AFTER `database.close()` so closing it
       can never prematurely release POSIX `fcntl` locks. After `BEGIN EXCLUSIVE`
       succeeds, `statSync(lockPath)` is verified against the probe `(dev, ino)`
       with bounded retries to eliminate stale-inode split-brain under concurrent
       locked directory/file rename.
    3. Lock files are strictly SDK-internal; host code in the same process MUST
       NOT open or close lock files directly. */
export class VolumeLock {
  readonly path: string;
  private readonly ownerKey: string;
  private database: DatabaseSync | null = null;
  private probeFd: number | null = null;

  constructor(directory: string, options: LockOptions = {}) {
    const lockFile = options.lockFile ?? DEFAULT_LOCK_FILE;
    const createDir = options.createDir !== false;
    const isPosix = process.platform !== 'win32';

    for (let attempt = 0; attempt < MAX_LOCK_RETRIES; attempt += 1) {
      let realDir: string;
      try {
        if (createDir) {
          mkdirSync(directory, { recursive: true, mode: 0o700 });
        }
        realDir = canonicalRealDir(directory);
      } catch (error) {
        const code = (error as NodeJS.ErrnoException).code;
        if (code === 'ENOENT') {
          if (!createDir && options.sessionId !== undefined) {
            throw new ServiceError('session-not-found', 404, { sessionId: options.sessionId });
          }
          if (createDir && attempt + 1 < MAX_LOCK_RETRIES) {
            continue;
          }
        }
        throw new ServiceError('storage-failed', 503);
      }

      const lockPath = join(realDir, lockFile);
      const ownerKey = `${realDir}\0${lockFile}`;
      if (owners.has(ownerKey)) throw alreadyOpen(options.sessionId);

      let probeFd: number | null = null;
      let probeDev: bigint | null = null;
      let probeIno: bigint | null = null;
      let database: DatabaseSync | undefined;

      const cleanupAttempt = (rollback: boolean): void => {
        if (database !== undefined) {
          if (rollback) {
            try {
              database.exec('ROLLBACK');
            } catch {
              // Ignore rollback failure on failed/stale attempt.
            }
          }
          try {
            database.close();
          } catch {
            // Ignore close failure on failed/stale attempt.
          }
        }
        // ALWAYS close probeFd strictly AFTER database.close() so POSIX fcntl locks stay intact until release.
        if (probeFd !== null) {
          try {
            closeSync(probeFd);
          } catch {
            // Ignore probe close failure.
          }
        }
      };

      if (isPosix) {
        try {
          probeFd = openSync(lockPath, 'a', 0o600);
          const st = fstatSync(probeFd, { bigint: true });
          probeDev = st.dev;
          probeIno = st.ino;
        } catch (error) {
          cleanupAttempt(false);
          const code = (error as NodeJS.ErrnoException).code;
          if (code === 'ENOENT') {
            if (!createDir && options.sessionId !== undefined) {
              throw new ServiceError('session-not-found', 404, { sessionId: options.sessionId });
            }
            if (createDir && attempt + 1 < MAX_LOCK_RETRIES) {
              continue;
            }
          }
          throw new ServiceError('storage-failed', 503);
        }
      }

      if (attempt === 0 && options._beforeAcquireHook !== undefined) {
        options._beforeAcquireHook();
      }

      try {
        database = new DatabaseSync(lockPath, { timeout: 0 });
        database.exec('BEGIN EXCLUSIVE');
      } catch (error) {
        cleanupAttempt(false);
        if (busy(error)) throw alreadyOpen(options.sessionId);
        if (!existsSync(realDir)) {
          if (!createDir && options.sessionId !== undefined) {
            throw new ServiceError('session-not-found', 404, { sessionId: options.sessionId });
          }
          if (createDir && attempt + 1 < MAX_LOCK_RETRIES) {
            continue;
          }
        }
        throw new ServiceError('storage-failed', 503);
      }

      if (isPosix && probeDev !== null && probeIno !== null) {
        let sameInode = false;
        let pathMissing = false;
        try {
          const curStat = statSync(lockPath, { bigint: true });
          sameInode = curStat.dev === probeDev && curStat.ino === probeIno;
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
            pathMissing = true;
          } else {
            cleanupAttempt(true);
            throw new ServiceError('storage-failed', 503);
          }
        }
        if (!sameInode) {
          cleanupAttempt(true);
          if (pathMissing && !createDir && !existsSync(directory) && options.sessionId !== undefined) {
            throw new ServiceError('session-not-found', 404, { sessionId: options.sessionId });
          }
          if (attempt + 1 < MAX_LOCK_RETRIES) {
            continue;
          }
          throw new ServiceError('storage-failed', 503);
        }
      }

      owners.add(ownerKey);
      this.ownerKey = ownerKey;
      this.path = lockPath;
      this.database = database;
      this.probeFd = probeFd;
      return;
    }

    throw new ServiceError('storage-failed', 503);
  }

  /** Release the lock so another process can become its owner. */
  close(): void {
    const database = this.database;
    const probeFd = this.probeFd;
    this.database = null;
    this.probeFd = null;
    if (database === null) {
      if (probeFd !== null) {
        try {
          closeSync(probeFd);
        } catch {
          // Ignore already-closed probe fd.
        }
      }
      return;
    }
    owners.delete(this.ownerKey);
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
    if (probeFd !== null) {
      try {
        closeSync(probeFd);
      } catch (error) {
        failure ??= error;
      }
    }
    if (failure !== null) throw new ServiceError('storage-failed', 503);
  }
}
