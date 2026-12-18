//go:build unix

package storage

import (
	"os"
	"syscall"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
)

// FileIdentity uniquely identifies an underlying file on disk across case-insensitive
// filesystem aliases (e.g. macOS APFS) via its Unix (dev, ino) pair.
type FileIdentity struct {
	Dev uint64
	Ino uint64
}

// ComputeFileIdentity resolves the underlying filesystem identity of path.
func ComputeFileIdentity(path string) (FileIdentity, error) {
	info, err := os.Stat(path)
	if err != nil {
		return FileIdentity{}, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return FileIdentity{}, errors.NewService("storage-failed", 503, "missing stat_t", nil)
	}
	return FileIdentity{
		Dev: uint64(st.Dev),
		Ino: uint64(st.Ino),
	}, nil
}
