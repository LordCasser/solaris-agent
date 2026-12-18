"""Operating-system ownership lock for one writable data volume or session."""

import errno
import os
from pathlib import Path
import shutil
import threading

from ..errors import ServiceError
from ..util.ids import new_ref
from .layout import DEFAULT_LOCK_FILE, SessionPaths

FileIdentity = tuple[int, int] | str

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
            acquired = False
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
                    acquired = True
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
                        # Stale/unlinked/renamed inode: explicitly unlock open file description
                        # BEFORE closing so a concurrent fork()..execve() child sharing struct file
                        # never retains flock, and close handle WITHOUT deleting lock_path.
                        _unlock_best_effort(handle)
                        acquired = False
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
                    if acquired:
                        _unlock_best_effort(handle)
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
            else:
                _unlock_posix(handle)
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


def _unlock_posix(handle) -> None:
    try:
        import fcntl
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    except (OSError, ImportError, ValueError):
        raise ServiceError("storage-failed", 503) from None


def _unlock_windows(handle) -> None:
    try:
        _position(handle)
        import msvcrt
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
    except (OSError, ImportError):
        raise ServiceError("storage-failed", 503) from None


def _unlock_best_effort(handle) -> None:
    try:
        if _WINDOWS:
            _unlock_windows(handle)
        else:
            _unlock_posix(handle)
    except Exception:
        pass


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


def file_identity(path: Path) -> FileIdentity | None:
    """Stable underlying file identity for case-insensitive FS aliasing checks."""
    try:
        st = os.stat(path)
    except OSError:
        return None
    if st.st_ino != 0:
        return (st.st_dev, st.st_ino)
    return os.path.realpath(path).casefold()


def release_and_remove_lock(
    lock: VolumeLock,
    lock_path: Path,
    *,
    ignore_errors: bool = True,
) -> None:
    """Rename-stage a held lock file before closing.

    On POSIX, if rename fails we NEVER unlink ``lock_path`` after unlocking,
    because another process may already own a new inode at ``lock_path``.
    Post-unlock best-effort unlink is permitted on Windows (``os.name == "nt"``)
    only, where open files cannot be renamed while locked.
    """
    staging: Path | None = None
    rename_error: OSError | None = None
    try:
        candidate = lock_path.parent / f".delete-lock-{new_ref()}"
        os.rename(lock_path, candidate)
        staging = candidate
    except FileNotFoundError:
        staging = None
    except OSError as exc:
        staging = None
        rename_error = exc
    finally:
        try:
            lock.close()
        except Exception:
            pass
    if staging is not None:
        cleanup_lock_artifacts(staging)
    elif os.name == "nt":
        cleanup_lock_artifacts(lock_path)
    elif rename_error is not None and not ignore_errors:
        raise ServiceError("storage-failed", 503) from None


def atomic_cleanup_session_files(
    sessions_dir: Path,
    paths: SessionPaths,
    held_lock: VolumeLock | None,
    *,
    remove_session_dir: bool,
    rollback: bool = False,
) -> None:
    """Delete session files while still holding ``held_lock``; never do post-unlock recursive rmtree or POSIX lock unlink."""
    if paths.layout == "per-session-dir" and paths.session_dir is not None and remove_session_dir:
        staging_dir: Path | None = None
        staging_lock: Path | None = None
        cleanup_error: OSError | None = None
        try:
            candidate = sessions_dir / f".delete-{new_ref()}"
            os.rename(paths.session_dir, candidate)
            staging_dir = candidate
        except FileNotFoundError:
            staging_dir = None
        except OSError:
            legacy_skills_path = paths.session_dir / "skills.json"
            for action in (
                lambda: paths.journal_path.unlink(missing_ok=True),
                lambda: legacy_skills_path.unlink(missing_ok=True),
                lambda: shutil.rmtree(paths.artifacts_dir) if paths.artifacts_dir.exists() else None,
                lambda: shutil.rmtree(paths.index_dir) if paths.index_dir.exists() else None,
            ):
                try:
                    action()
                except FileNotFoundError:
                    pass
                except OSError as exc:
                    cleanup_error = cleanup_error or exc
            if held_lock is not None and os.name != "nt":
                try:
                    lock_candidate = sessions_dir / f".delete-lock-{new_ref()}"
                    os.rename(paths.lock_path, lock_candidate)
                    staging_lock = lock_candidate
                except FileNotFoundError:
                    pass
                except OSError as exc:
                    cleanup_error = cleanup_error or exc
        finally:
            if held_lock is not None:
                try:
                    held_lock.close()
                except Exception:
                    pass
        if staging_dir is not None:
            try:
                shutil.rmtree(staging_dir)
            except FileNotFoundError:
                pass
            except OSError as exc:
                cleanup_error = cleanup_error or exc
        else:
            if staging_lock is not None:
                cleanup_lock_artifacts(staging_lock)
            elif held_lock is not None and os.name == "nt":
                cleanup_lock_artifacts(paths.lock_path)
            try:
                paths.session_dir.rmdir()
            except FileNotFoundError:
                pass
            except OSError:
                pass
        if cleanup_error is not None and not rollback:
            raise ServiceError("storage-failed", 503) from None
        return

    cleanup_error = None
    legacy_skills_path = (
        paths.session_dir / "skills.json"
        if paths.session_dir is not None
        else paths.journal_path.with_name(f"{paths.session_id}.skills.json")
    )
    try:
        for action in (
            lambda: paths.journal_path.unlink(missing_ok=True),
            lambda: legacy_skills_path.unlink(missing_ok=True),
            lambda: shutil.rmtree(paths.artifacts_dir) if paths.artifacts_dir.exists() else None,
            lambda: shutil.rmtree(paths.index_dir) if paths.index_dir.exists() else None,
        ):
            try:
                action()
            except FileNotFoundError:
                pass
            except OSError as exc:
                cleanup_error = cleanup_error or exc
    finally:
        if held_lock is not None:
            release_and_remove_lock(held_lock, paths.lock_path, ignore_errors=rollback)
    if cleanup_error is not None and not rollback:
        raise ServiceError("storage-failed", 503) from None
