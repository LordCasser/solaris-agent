//go:build !unix

package storage

// SyncDir is a no-op on non-Unix platforms where directory handles cannot be fsynced directly.
func SyncDir(string) error {
	return nil
}
