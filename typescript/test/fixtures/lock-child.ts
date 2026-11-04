/** Child fixture for the volume-lock SIGKILL regression.

    Acquires the volume lock, prints `locked`, then holds it until the parent
    kills the process: the OS must release the SQLite transaction with the
    process, so the parent can re-acquire ownership without any cleanup. */
import { VolumeLock } from '../../src/storage/lock.js';

const lock = new VolumeLock(process.argv[2] ?? '.');
process.stdout.write(`locked ${lock.path}\n`);
process.on('SIGTERM', () => {
  // Hold until SIGKILL; a graceful exit would release the lock itself.
});
setInterval(() => undefined, 1_000);
