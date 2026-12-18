//go:build !unix && !windows

package storage

import "os"

func tryLockFile(_ *os.File) (bool, error) {
	return true, nil
}

func unlockFile(_ *os.File) error {
	return nil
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
		return &os.PathError{Op: "rmdir", Path: dirPath, Err: os.ErrInvalid}
	}
	return os.Remove(dirPath)
}
