"""Operating-system ownership lock for one writable data volume."""

import errno
import fcntl

from ..errors import ServiceError

_BUSY = (errno.EACCES, errno.EAGAIN)


class VolumeLock:
    """Exclusive lifecycle lock over one data directory (POSIX flock).

    The lock lives on `<dataDir>/.solaris-agent.lock`; closing the descriptor
    releases it, so the owner holds it for the whole server lifetime.
    """

    def __init__(self, directory):
        self.path = directory / ".solaris-agent.lock"
        try:
            handle = self.path.open("a+b", buffering=0)
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            handle.close()
            if error.errno in _BUSY:
                raise ServiceError("volume-already-open", 409,
                                   {"constraint": "storage-owner"}) from None
            raise ServiceError("storage-failed", 503) from None
        self._handle = handle

    def close(self) -> None:
        """Release the volume so another process can become its owner."""
        handle, self._handle = self._handle, None
        if handle is not None:
            handle.close()
