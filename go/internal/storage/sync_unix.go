//go:build unix

package storage

import "os"

// SyncDir fsyncs a directory entry on Unix so atomic renames and directory entries survive crashes.
func SyncDir(dirPath string) error {
	if dirPath == "" {
		dirPath = "."
	}
	f, err := os.Open(dirPath)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
