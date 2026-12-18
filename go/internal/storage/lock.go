package storage

import (
	"cmp"
	stderrors "errors"
	"os"
	"path/filepath"
	"sync"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const maxLockRetries = 8

var (
	ownersMu sync.Mutex
	owners   = make(map[string]struct{})
)

func alreadyOpenError(scope StorageLockScope, sessionID string) error {
	if scope == LockScopeSession {
		return errors.NewService("session-already-open", 409, "", map[string]any{
			"constraint": "storage-owner",
			"sessionId":  sessionID,
		})
	}
	return errors.NewService("volume-already-open", 409, "", map[string]any{
		"constraint": "storage-owner",
	})
}

func storageFailedError(cause error) error {
	err := errors.NewService("storage-failed", 503, "", nil)
	if cause != nil {
		err.WithCause(cause)
	}
	return err
}

func sessionNotFoundError(sessionID string) error {
	return errors.NewService("session-not-found", 404, "", map[string]any{
		"sessionId": sessionID,
	})
}

// VolumeLock holds an exclusive OS file lock plus process-global canonical owner entry
// for either a whole dataDir volume ("volume") or a single session ("session").
type VolumeLock struct {
	mu       sync.Mutex
	file     *os.File
	ownerKey string
	lockPath string
}

// AcquireLock acquires a non-blocking exclusive lock on dir/lockFile under the requested scope.
//
//   - Same-process double-open and symlink aliases are rejected via the canonical process-global
//     owners map (`<canonicalDir>\x00<lockFile>`).
//   - Cross-process contention is enforced via OS flock (Unix) / LockFileEx (Windows).
//   - On Unix, post-lock os.SameFile(f.Stat(), os.Stat(lockPath)) rejects stale unlinked inodes
//     and retries up to 8 times without ever unlinking a live lock file.
//   - When createDir == false and dir does not exist, returns 404 session-not-found (for session
//     scope or non-empty sessionID) without creating any empty directory.
func AcquireLock(dir, lockFile string, scope StorageLockScope, sessionID string, createDir bool) (*VolumeLock, error) {
	lockFile = cmp.Or(lockFile, DefaultLockFile)
	scope = cmp.Or(scope, LockScopeVolume)

	for range maxLockRetries {
		if createDir {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, storageFailedError(err)
			}
		}

		absDir, err := filepath.Abs(dir)
		if err != nil {
			return nil, storageFailedError(err)
		}
		canonicalDir, err := filepath.EvalSymlinks(absDir)
		if err != nil {
			if stderrors.Is(err, os.ErrNotExist) {
				if createDir {
					// Concurrent deletion raced right after MkdirAll; retry and recreate.
					continue
				}
				if scope == LockScopeSession || sessionID != "" {
					return nil, sessionNotFoundError(sessionID)
				}
				return nil, storageFailedError(err)
			}
			return nil, storageFailedError(err)
		}

		ownerKey := canonicalDir + "\x00" + lockFile
		lockPath := filepath.Join(canonicalDir, lockFile)

		ownersMu.Lock()
		if _, exists := owners[ownerKey]; exists {
			ownersMu.Unlock()
			return nil, alreadyOpenError(scope, sessionID)
		}
		owners[ownerKey] = struct{}{}
		ownersMu.Unlock()

		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
		if err != nil {
			releaseOwnerKey(ownerKey)
			if stderrors.Is(err, os.ErrNotExist) {
				if createDir {
					continue
				}
				if scope == LockScopeSession || sessionID != "" {
					return nil, sessionNotFoundError(sessionID)
				}
			}
			return nil, storageFailedError(err)
		}

		locked, err := tryLockFile(f)
		if err != nil {
			_ = f.Close()
			releaseOwnerKey(ownerKey)
			return nil, storageFailedError(err)
		}
		if !locked {
			_ = f.Close()
			releaseOwnerKey(ownerKey)
			return nil, alreadyOpenError(scope, sessionID)
		}

		if !verifyLockedInode(f, lockPath) {
			// Stale inode (concurrently renamed/unlinked): explicitly unlock open file description
			// BEFORE closing so any sibling fork()..execve() child sharing struct file never
			// retains flock, and close FD WITHOUT unlinking lockPath.
			_ = unlockFile(f)
			_ = f.Close()
			releaseOwnerKey(ownerKey)
			if !createDir {
				if _, statErr := os.Stat(dir); stderrors.Is(statErr, os.ErrNotExist) {
					if scope == LockScopeSession || sessionID != "" {
						return nil, sessionNotFoundError(sessionID)
					}
					return nil, storageFailedError(statErr)
				}
			}
			continue
		}

		return &VolumeLock{
			file:     f,
			ownerKey: ownerKey,
			lockPath: lockPath,
		}, nil
	}

	return nil, storageFailedError(nil)
}

func releaseOwnerKey(ownerKey string) {
	ownersMu.Lock()
	delete(owners, ownerKey)
	ownersMu.Unlock()
}

// Release releases the OS file lock and process-global ownership entry. Idempotent.
// Never unlinks the lock file path on POSIX.
func (l *VolumeLock) Release() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	f := l.file
	key := l.ownerKey
	l.file = nil
	l.mu.Unlock()

	if f == nil {
		return nil
	}
	unlockErr := unlockFile(f)
	closeErr := f.Close()
	releaseOwnerKey(key)
	return cmp.Or(unlockErr, closeErr)
}

// LockPath returns the canonical filesystem path of the held lock file.
func (l *VolumeLock) LockPath() string {
	if l == nil {
		return ""
	}
	return l.lockPath
}

func (l *VolumeLock) statFile() os.FileInfo {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	f := l.file
	l.mu.Unlock()
	if f == nil {
		return nil
	}
	info, err := f.Stat()
	if err != nil {
		return nil
	}
	return info
}

// RemoveDirUnderLock atomically renames dirPath to a sibling staging directory while still
// holding lock, releases lock, and then removes the staging directory. This prevents POSIX
// lock-path unlink races against concurrent creators.
func RemoveDirUnderLock(dirPath string, lock *VolumeLock) error {
	parent := filepath.Dir(dirPath)
	staging := filepath.Join(parent, ".delete-"+util.NewUUID())

	renameErr := os.Rename(dirPath, staging)
	if renameErr == nil {
		var releaseErr error
		if lock != nil {
			releaseErr = lock.Release()
		}
		removeErr := os.RemoveAll(staging)
		if removeErr != nil {
			return removeErr
		}
		return releaseErr
	}

	if stderrors.Is(renameErr, os.ErrNotExist) {
		if lock != nil {
			return lock.Release()
		}
		return nil
	}

	// Fallback (e.g. Windows mandatory lock preventing directory rename, or EACCES on parent):
	// remove entries while still holding the lock, release lock, clean up lock file on non-Unix,
	// and attempt empty-dir-only removal so a concurrently recreated dir or regular file is never destroyed.
	var lockPath string
	var lockInfo os.FileInfo
	if lock != nil {
		lockPath = lock.LockPath()
		lockInfo = lock.statFile()
		if lockInfo == nil && lockPath != "" {
			lockInfo, _ = os.Stat(lockPath)
		}
	}
	var canonicalDir string
	if absDir, err := filepath.Abs(dirPath); err == nil {
		if evalDir, err := filepath.EvalSymlinks(absDir); err == nil {
			canonicalDir = evalDir
		} else {
			canonicalDir = absDir
		}
	}
	lockInDir := lockPath != "" && canonicalDir != "" && filepath.Dir(lockPath) == canonicalDir
	lockBase := filepath.Base(lockPath)
	var removeErr error
	recordRemoveErr := func(err error) {
		if err != nil && !stderrors.Is(err, os.ErrNotExist) && removeErr == nil {
			removeErr = err
		}
	}
	entries, readErr := os.ReadDir(dirPath)
	if readErr != nil {
		recordRemoveErr(readErr)
	} else {
		for _, entry := range entries {
			child := filepath.Join(dirPath, entry.Name())
			if isHeldLockEntry(child, entry, lockPath, lockBase, lockInDir, lockInfo) {
				continue
			}
			recordRemoveErr(os.RemoveAll(child))
		}
	}
	var releaseErr error
	if lock != nil {
		releaseErr = lock.Release()
	}
	if lockPath != "" {
		cleanupLockFile(lockPath)
	}
	_ = RemoveEmptyDirOnly(dirPath)
	if removeErr != nil {
		return removeErr
	}
	return releaseErr
}

// isHeldLockEntry reports whether child represents the active held lock file under dirPath,
// handling symlinked parent paths (such as macOS /tmp -> /private/tmp or /var -> /private/var)
// via inode identity (os.SameFile), canonical path resolution, and same-directory basename match.
func isHeldLockEntry(
	child string,
	entry os.DirEntry,
	lockPath string,
	lockBase string,
	lockInDir bool,
	lockInfo os.FileInfo,
) bool {
	if lockPath == "" {
		return false
	}
	if lockInDir && entry.Name() == lockBase {
		return true
	}
	if lockInfo != nil {
		if childInfo, err := entry.Info(); err == nil && os.SameFile(childInfo, lockInfo) {
			return true
		}
	}
	if evalChild, err := filepath.EvalSymlinks(child); err == nil && evalChild == lockPath {
		return true
	}
	if absChild, err := filepath.Abs(child); err == nil && absChild == lockPath {
		return true
	}
	return false
}
