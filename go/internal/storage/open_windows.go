//go:build windows

package storage

import (
	"os"

	"golang.org/x/sys/windows"
)

// OpenReadOnlyShared opens path with FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE
// so concurrent live writers and deleters never fail with sharing violations on Windows.
func OpenReadOnlyShared(path string) (*os.File, error) {
	pathPtr, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	shareMode := uint32(windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE | windows.FILE_SHARE_DELETE)
	h, err := windows.CreateFile(
		pathPtr,
		windows.GENERIC_READ,
		shareMode,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(h), path), nil
}

func openReadOnlyShared(path string) (*os.File, error) {
	return OpenReadOnlyShared(path)
}
