//go:build !unix && !windows

package storage

import "os"

func tryLockFile(_ *os.File) (bool, error) {
	return true, nil
}

func verifyLockedInode(_ *os.File, _ string) bool {
	return true
}

func cleanupLockFile(lockPath string) {
	_ = os.Remove(lockPath)
}
