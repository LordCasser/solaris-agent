"""Operating-system ownership lock for one writable data volume or session."""

import errno
import os
from pathlib import Path
import threading

from ..errors import ServiceError
from .layout import DEFAULT_LOCK_FILE

_WINDOWS = os.name == "nt"
_POSIX_BUSY = (errno.EACCES, errno.EAGAIN)
_MAX_INODE_RETRIES = 8

_OWNERS_GUARD = threading.Lock()
_OWNERS: set[str] = set()


def _already_open(session_id: str | None) -> ServiceError:
    if session_id is not None:
        return ServiceError(
            "session-already-open",
            409,
            {"constraint": "storage-owner", "sessionId": session_id},
        )
    return ServiceError("volume-already-open", 409, {"constraint": "storage-owner"})


def cleanup_lock_artifacts(lock_path: str | Path) -> None:
    """Best-effort removal of a staged or Windows-released lock file."""
    try:
        Path(lock_path).unlink(missing_ok=True)
    except OSError:
        pass


class VolumeLock:
    """Exclusive lifecycle lock over one data directory or session.

    The lock lives on ``<directory>/<lock_file>`` (default neutral ``.lock``).
    POSIX uses a non-blocking ``flock`` followed by ``fstat``/``stat``
    ``(st_dev, st_ino)`` verification so a concurrently unlinked or renamed
    inode can never cause split-brain; Windows uses ``msvcrt.locking`` on one
    byte at offset 0. Both mark the descriptor non-inheritable (``CLOEXEC``) so
    child processes never hold the lock across ``exec``, and an in-process
    canonical-path set refuses same-process re-acquisition consistently across
    all platforms and symlink aliases.
    """

    def __init__(
        self,
        directory: str | Path,
        *,
        lock_file: str = DEFAULT_LOCK_FILE,
        session_id: str | None = None,
        create_dir: bool = True,
    ):
        dir_path = Path(directory)
        self._handle = None
        self._owner_key = ""

        for _attempt in range(_MAX_INODE_RETRIES):
            try:
                if create_dir:
                    dir_path.mkdir(parents=True, exist_ok=True)
                elif not dir_path.is_dir():
                    if session_id is not None:
                        raise ServiceError("session-not-found", 404, {"sessionId": session_id})
                    raise ServiceError("storage-failed", 503)
                real_dir = os.path.realpath(dir_path)
            except ServiceError:
                raise
            except FileNotFoundError:
                if not create_dir and session_id is not None:
                    raise ServiceError("session-not-found", 404, {"sessionId": session_id}) from None
                raise ServiceError("storage-failed", 503) from None
            except OSError:
                raise ServiceError("storage-failed", 503) from None

            owner_key = f"{real_dir}\0{lock_file}"
            with _OWNERS_GUARD:
                if owner_key in _OWNERS:
                    raise _already_open(session_id)
                _OWNERS.add(owner_key)

            lock_path = Path(real_dir) / lock_file
            handle = None
            try:
                try:
                    handle = lock_path.open("a+b", buffering=0)
                    os.set_inheritable(handle.fileno(), False)
                except FileNotFoundError:
                    if not create_dir and session_id is not None:
                        raise ServiceError("session-not-found", 404, {"sessionId": session_id}) from None
                    raise ServiceError("storage-failed", 503) from None
                except OSError:
                    raise ServiceError("storage-failed", 503) from None

                try:
                    _acquire(handle)
                except ServiceError:
                    raise
                except (OSError, ImportError) as error:
                    if isinstance(error, OSError) and _contended(error):
                        raise _already_open(session_id) from None
                    raise ServiceError("storage-failed", 503) from None

                if not _WINDOWS:
                    try:
                        st_fd = os.fstat(handle.fileno())
                    except OSError:
                        raise ServiceError("storage-failed", 503) from None
                    try:
                        st_path = os.stat(lock_path)
                        same_inode = (
                            st_fd.st_dev == st_path.st_dev
                            and st_fd.st_ino == st_path.st_ino
                        )
                    except FileNotFoundError:
                        same_inode = False
                    except OSError:
                        raise ServiceError("storage-failed", 503) from None

                    if not same_inode:
                        # Stale/unlinked/renamed inode: close handle WITHOUT deleting lock_path.
                        try:
                            handle.close()
                        except OSError:
                            pass
                        handle = None
                        with _OWNERS_GUARD:
                            _OWNERS.discard(owner_key)
                        if not create_dir and not dir_path.is_dir():
                            if session_id is not None:
                                raise ServiceError("session-not-found", 404, {"sessionId": session_id})
                            raise ServiceError("storage-failed", 503)
                        continue
            except Exception:
                if handle is not None:
                    try:
                        handle.close()
                    except OSError:
                        pass
                with _OWNERS_GUARD:
                    _OWNERS.discard(owner_key)
                raise

            self.path = lock_path
            self._owner_key = owner_key
            self._handle = handle
            return

        raise ServiceError("storage-failed", 503)

    def close(self) -> None:
        """Release the lock so another process or caller can become its owner."""
        handle, self._handle = self._handle, None
        if handle is None:
            return
        try:
            if _WINDOWS:
                _unlock_windows(handle)
        finally:
            try:
                handle.close()
            except OSError:
                raise ServiceError("storage-failed", 503) from None
            finally:
                with _OWNERS_GUARD:
                    _OWNERS.discard(self._owner_key)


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
    """Seek is not the lock call; its failure is never contention."""
    try:
        handle.seek(0)
    except OSError:
        raise ServiceError("storage-failed", 503) from None


def _contended(error: OSError) -> bool:
    if _WINDOWS:
        return error.errno == errno.EACCES
    return error.errno in _POSIX_BUSY
