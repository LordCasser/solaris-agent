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

func unlockFile(f *os.File) error {
	rawConn, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var unlockErr error
	if err := rawConn.Control(func(fd uintptr) {
		var ol windows.Overlapped
		unlockErr = windows.UnlockFileEx(windows.Handle(fd), 0, 1, 0, &ol)
	}); err != nil {
		return err
	}
	return unlockErr
}

func verifyLockedInode(_ *os.File, _ string) bool {
	return true
}

func cleanupLockFile(lockPath string) {
	_ = os.Remove(lockPath)
}

// RemoveEmptyDirOnly removes dirPath ONLY when it is an empty non-symlink directory.
// Regular files and symlinks are never unlinked.
func RemoveEmptyDirOnly(dirPath string) error {
	fi, err := os.Lstat(dirPath)
	if err != nil {
		return err
	}
	if !fi.Mode().IsDir() || fi.Mode()&os.ModeSymlink != 0 {
		return &os.PathError{Op: "rmdir", Path: dirPath, Err: windows.ERROR_DIRECTORY}
	}
	pathPtr, err := windows.UTF16PtrFromString(dirPath)
	if err != nil {
		return &os.PathError{Op: "rmdir", Path: dirPath, Err: err}
	}
	if err := windows.RemoveDirectory(pathPtr); err != nil {
		return &os.PathError{Op: "rmdir", Path: dirPath, Err: err}
	}
	return nil
}
