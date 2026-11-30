"""Operating-system ownership lock for one writable data volume."""

import errno
import os

from ..errors import ServiceError

_WINDOWS = os.name == "nt"
_POSIX_BUSY = (errno.EACCES, errno.EAGAIN)


class VolumeLock:
    """Exclusive lifecycle lock over one data directory.

    The lock lives on `<dataDir>/.solaris-agent.lock`. POSIX uses a
    non-blocking `flock`; Windows uses `msvcrt.locking` on one byte at
    offset 0. The owner keeps the same handle until `close()` or process
    exit. The file itself is left in place.
    """

    def __init__(self, directory):
        self.path = directory / ".solaris-agent.lock"
        try:
            handle = self.path.open("a+b", buffering=0)
            os.set_inheritable(handle.fileno(), False)
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        try:
            _acquire(handle)
        except ServiceError:
            handle.close()
            raise
        except (OSError, ImportError) as error:
            handle.close()
            if isinstance(error, OSError) and _contended(error):
                raise ServiceError("volume-already-open", 409,
                                   {"constraint": "storage-owner"}) from None
            raise ServiceError("storage-failed", 503) from None
        self._handle = handle

    def close(self) -> None:
        """Release the volume so another process can become its owner."""
        handle, self._handle = self._handle, None
        if handle is None:
            return
        try:
            if _WINDOWS:
                _unlock_windows(handle)
        finally:
            handle.close()


def _acquire(handle) -> None:
    if _WINDOWS:
        _position(handle)
        import msvcrt
        # One byte is enough. The CRT permits a lock past EOF, so the
        # lockfile is not pre-written.
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        return
    import fcntl
    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)


def _unlock_windows(handle) -> None:
    try:
        _position(handle)
        import msvcrt
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
    except (OSError, ImportError):
        raise ServiceError("storage-failed", 503) from None


def _position(handle) -> None:
    """Seek is not the lock call; its failure is never volume contention."""
    try:
        handle.seek(0)
    except OSError:
        raise ServiceError("storage-failed", 503) from None


def _contended(error: OSError) -> bool:
    if _WINDOWS:
        return error.errno == errno.EACCES
    return error.errno in _POSIX_BUSY
