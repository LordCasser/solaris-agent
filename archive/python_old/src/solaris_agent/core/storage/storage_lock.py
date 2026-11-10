"""Operating-system ownership for one writable data volume."""
import errno
import os
from pathlib import Path

from ...errors import ServiceError


def _busy(error):
    return error.errno in (errno.EACCES, errno.EAGAIN) or getattr(error, "winerror", None) in (33, 36)


class VolumeLock:
    def __init__(self, directory):
        self.path = Path(directory) / ".solaris-agent.lock"
        self._handle = None
        descriptor = None
        try:
            descriptor = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
            handle = os.fdopen(descriptor, "r+b", buffering=0)
        except OSError:
            if descriptor is not None:
                os.close(descriptor)
            raise ServiceError("storage-failed", 503) from None
        try:
            if os.name == "nt":
                import msvcrt
                if os.fstat(handle.fileno()).st_size == 0:
                    os.write(handle.fileno(), b"\0")
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            handle.close()
            if _busy(error):
                raise ServiceError("volume-already-open", 409, {"constraint": "storage-owner"}) from None
            raise ServiceError("storage-failed", 503) from None
        except BaseException:
            handle.close()
            raise
        self._handle = handle

    def close(self):
        handle, self._handle = self._handle, None
        if handle is None:
            return
        try:
            if os.name == "nt":
                import msvcrt
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            try:
                handle.close()
            finally:
                raise ServiceError("storage-failed", 503) from None
        try:
            handle.close()
        except OSError:
            raise ServiceError("storage-failed", 503) from None
