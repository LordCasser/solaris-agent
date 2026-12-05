//go:build !unix

package storage

import (
	"os"
	"path/filepath"
	"strings"
)

// FileIdentity uniquely identifies an underlying file on non-Unix platforms using
// its lowercased canonical cleaned absolute path.
type FileIdentity struct {
	CanonicalPath string
}

// ComputeFileIdentity resolves the underlying filesystem identity of path.
func ComputeFileIdentity(path string) (FileIdentity, error) {
	if _, err := os.Stat(path); err != nil {
		return FileIdentity{}, err
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return FileIdentity{}, err
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		resolved = filepath.Clean(abs)
	}
	return FileIdentity{
		CanonicalPath: strings.ToLower(filepath.Clean(resolved)),
	}, nil
}
