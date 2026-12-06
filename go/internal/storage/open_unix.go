//go:build !windows

package storage

import "os"

// OpenReadOnlyShared opens path for shared read-only positional access compatible with
// concurrent live writers and deleters (POSIX O_RDONLY | O_CLOEXEC).
func OpenReadOnlyShared(path string) (*os.File, error) {
	return os.Open(path)
}

func openReadOnlyShared(path string) (*os.File, error) {
	return OpenReadOnlyShared(path)
}
