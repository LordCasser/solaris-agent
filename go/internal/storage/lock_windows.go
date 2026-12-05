//go:build windows

package storage

import (
	stderrors "errors"
	"os"

	"golang.org/x/sys/windows"
)

func tryLockFile(f *os.File) (bool, error) {
	rawConn, err := f.SyscallConn()
	if err != nil {
		return false, err
	}
	var lockErr error
	if err := rawConn.Control(func(fd uintptr) {
		var ol windows.Overlapped
		lockErr = windows.LockFileEx(
			windows.Handle(fd),
			windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
			0,
			1,
			0,
			&ol,
		)
	}); err != nil {
		return false, err
	}
	if lockErr != nil {
		if stderrors.Is(lockErr, windows.ERROR_LOCK_VIOLATION) {
			return false, nil
		}
		return false, lockErr
	}
	return true, nil
}

func verifyLockedInode(_ *os.File, _ string) bool {
	return true
}

func cleanupLockFile(lockPath string) {
	_ = os.Remove(lockPath)
}
