//go:build unix

package storage

import (
	stderrors "errors"
	"os"

	"golang.org/x/sys/unix"
)

func tryLockFile(f *os.File) (bool, error) {
	rawConn, err := f.SyscallConn()
	if err != nil {
		return false, err
	}
	var flockErr error
	if err := rawConn.Control(func(fd uintptr) {
		flockErr = unix.Flock(int(fd), unix.LOCK_EX|unix.LOCK_NB)
	}); err != nil {
		return false, err
	}
	if flockErr != nil {
		if stderrors.Is(flockErr, unix.EWOULDBLOCK) || stderrors.Is(flockErr, unix.EAGAIN) {
			return false, nil
		}
		return false, flockErr
	}
	return true, nil
}

func unlockFile(f *os.File) error {
	rawConn, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var flockErr error
	if err := rawConn.Control(func(fd uintptr) {
		for {
			flockErr = unix.Flock(int(fd), unix.LOCK_UN)
			if !stderrors.Is(flockErr, unix.EINTR) {
				break
			}
		}
	}); err != nil {
		return err
	}
	return flockErr
}

func verifyLockedInode(f *os.File, lockPath string) bool {
	fdInfo, err1 := f.Stat()
	pathInfo, err2 := os.Stat(lockPath)
	if err1 != nil || err2 != nil {
		return false
	}
	return os.SameFile(fdInfo, pathInfo)
}

// cleanupLockFile is intentionally a no-op on POSIX: NEVER unlink an active lock path after unlock.
func cleanupLockFile(string) {}

// RemoveEmptyDirOnly atomically removes dirPath ONLY when it is an empty directory via POSIX rmdir(2).
// Regular files and symlinks are never unlinked (returns unix.ENOTDIR / error with zero TOCTOU).
func RemoveEmptyDirOnly(dirPath string) error {
	for {
		err := unix.Rmdir(dirPath)
		if err == nil {
			return nil
		}
		if stderrors.Is(err, unix.EINTR) {
			continue
		}
		return &os.PathError{Op: "rmdir", Path: dirPath, Err: err}
	}
}
