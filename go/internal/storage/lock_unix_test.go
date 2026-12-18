//go:build unix

package storage

import (
	"testing"

	"golang.org/x/sys/unix"
)

func TestVolumeLockReleaseExplicitlyUnlocksUnderDuplicatedFD(t *testing.T) {
	dir := t.TempDir()
	lk, err := AcquireLock(dir, DefaultLockFile, LockScopeVolume, "", true)
	if err != nil {
		t.Fatalf("AcquireLock: %v", err)
	}

	rawConn, err := lk.file.SyscallConn()
	if err != nil {
		_ = lk.Release()
		t.Fatalf("SyscallConn: %v", err)
	}
	var (
		dupFD  int
		dupErr error
	)
	if err := rawConn.Control(func(fd uintptr) {
		dupFD, dupErr = unix.Dup(int(fd))
	}); err != nil {
		_ = lk.Release()
		t.Fatalf("Control: %v", err)
	}
	if dupErr != nil {
		_ = lk.Release()
		t.Fatalf("unix.Dup: %v", dupErr)
	}
	defer func() { _ = unix.Close(dupFD) }()

	// Release must explicitly call flock(LOCK_UN) before closing fd so that even while
	// dupFD still holds the open file description (simulating a sibling goroutine's child
	// process in the fork()..execve() window), immediate re-acquisition succeeds cleanly.
	if err := lk.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}

	lk2, err := AcquireLock(dir, DefaultLockFile, LockScopeVolume, "", true)
	if err != nil {
		t.Fatalf("re-acquire after Release while dupFD still open failed: %v", err)
	}
	if err := lk2.Release(); err != nil {
		t.Fatalf("lk2.Release: %v", err)
	}
}
