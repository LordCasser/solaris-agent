// Package storage implements Solaris Go SDK's cross-platform declarative storage layout,
// dual-scope exclusive file locking, content-addressed artifact verification, Schema v7
// append-only JSONL journal, rebuildable v9 derived read index, and atomic session fork (Layer 2).
package storage

import (
	"cmp"
	stderrors "errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// DefaultLockFile is the neutral default volume/session exclusive lock filename.
	DefaultLockFile = ".lock"
	// DefaultSessionsDir is the default sessions subdirectory relative to dataDir.
	DefaultSessionsDir = "sessions"
	// DefaultJournalFile is the default main journal filename inside each session directory.
	DefaultJournalFile = "journal.jsonl"
)

// StorageLockScope defines exclusive ownership lock granularity for writable session storage.
type StorageLockScope string

const (
	// LockScopeVolume holds one exclusive lock over dataDir for the entire AgentServer lifetime.
	LockScopeVolume StorageLockScope = "volume"
	// LockScopeSession holds one exclusive lock per open Session for multi-process concurrency.
	LockScopeSession StorageLockScope = "session"
)

// StorageLayout defines the on-disk session directory organization under sessionsRoot.
type StorageLayout string

const (
	// LayoutPerSessionDir stores each session cohesively in <sessionsRoot>/<sessionId>/{journal.jsonl, artifacts/, index/, <lockFile>?}.
	LayoutPerSessionDir StorageLayout = "per-session-dir"
	// LayoutFlat stores sessions side-by-side in <sessionsRoot>/{<sid>.jsonl, <sid>.artifacts/, <sid>.index/, <sid><lockFile>?}.
	LayoutFlat StorageLayout = "flat"
)

// StorageOptions configures declarative storage layout and exclusive locking.
// A nil SessionsDir defaults to DefaultSessionsDir ("sessions"); a non-nil pointer to ""
// places session entries directly under dataDir.
type StorageOptions struct {
	LockScope   StorageLockScope `json:"lockScope,omitempty"`
	LockFile    string           `json:"lockFile,omitempty"`
	Layout      StorageLayout    `json:"layout,omitempty"`
	SessionsDir *string          `json:"sessionsDir,omitempty"`
	JournalFile string           `json:"journalFile,omitempty"`
}

// StringPtr returns a pointer to s (useful for setting StorageOptions.SessionsDir to "").
func StringPtr(s string) *string {
	return &s
}

// DefaultStorageOptions returns canonical default storage options
// (volume lock, ".lock", per-session-dir, "sessions", "journal.jsonl").
func DefaultStorageOptions() StorageOptions {
	return StorageOptions{
		LockScope:   LockScopeVolume,
		LockFile:    DefaultLockFile,
		Layout:      LayoutPerSessionDir,
		SessionsDir: StringPtr(DefaultSessionsDir),
		JournalFile: DefaultJournalFile,
	}
}

// ResolvedStorageLayout holds validated, concrete storage settings and paths derived from dataDir.
type ResolvedStorageLayout struct {
	DataDir      string
	SessionsRoot string
	LockScope    StorageLockScope
	LockFile     string
	Layout       StorageLayout
	SessionsDir  string
	JournalFile  string
}

// SessionPaths holds concrete on-disk paths for a single session.
type SessionPaths struct {
	SessionID    string
	Layout       StorageLayout
	SessionDir   string // non-empty for per-session-dir; empty for flat
	JournalPath  string
	LockDir      string
	LockFile     string
	LockPath     string
	ArtifactsDir string
	IndexDir     string
}

// SessionDirEntry represents one discovered session on disk.
type SessionDirEntry struct {
	SessionID string
	Paths     SessionPaths
}

var (
	reservedPerSessionNames  = []string{"artifacts", "index"}
	reservedFlatLockSuffixes = []string{".jsonl", ".artifacts", ".index"}
	sqliteSidecarSuffixes    = []string{"-journal", "-wal", "-shm"}
)

func invalidServerConfig(field, reason string) error {
	details := map[string]any{"field": field}
	if reason != "" {
		details["reason"] = reason
	}
	return errors.NewService("invalid-server-config", 400, "", details)
}

func hasControlOrWindowsIllegalChars(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			return true
		}
		switch r {
		case '<', '>', ':', '"', '|', '?', '*':
			return true
		}
	}
	return false
}

func validatePathSegment(segment, field string) error {
	if segment == "" || strings.TrimSpace(segment) == "" || segment != strings.TrimSpace(segment) {
		return invalidServerConfig(field, "")
	}
	if segment == "." || segment == ".." || strings.HasSuffix(segment, ".") {
		return invalidServerConfig(field, "")
	}
	if strings.ContainsAny(segment, `/\`+"\x00") || hasControlOrWindowsIllegalChars(segment) {
		return invalidServerConfig(field, "")
	}
	if util.IsWindowsReservedName(segment) {
		return invalidServerConfig(field, "reserved-device-name")
	}
	return nil
}

func validateSingleFilename(value, field string) error {
	if len(value) == 0 || len(value) > 128 {
		return invalidServerConfig(field, "")
	}
	return validatePathSegment(value, field)
}

func validateRelativeSubdir(value, field string) error {
	if len(value) > 256 {
		return invalidServerConfig(field, "")
	}
	if value == "" {
		return nil
	}
	if strings.HasPrefix(value, "/") ||
		strings.HasSuffix(value, "/") ||
		strings.ContainsAny(value, `\`+"\x00") ||
		hasControlOrWindowsIllegalChars(value) {
		return invalidServerConfig(field, "")
	}
	for segment := range strings.SplitSeq(value, "/") {
		if err := validatePathSegment(segment, field); err != nil {
			return err
		}
	}
	return nil
}

// ValidateAndResolveStorage strictly validates dataDir and StorageOptions synchronously BEFORE
// touching disk, returning a ResolvedStorageLayout or 400 invalid-server-config.
func ValidateAndResolveStorage(dataDir string, opts StorageOptions) (*ResolvedStorageLayout, error) {
	if strings.TrimSpace(dataDir) == "" || strings.ContainsRune(dataDir, '\x00') {
		return nil, invalidServerConfig("dataDir", "")
	}

	lockScope := cmp.Or(opts.LockScope, LockScopeVolume)
	if lockScope != LockScopeVolume && lockScope != LockScopeSession {
		return nil, invalidServerConfig("storage.lockScope", "")
	}

	layout := cmp.Or(opts.Layout, LayoutPerSessionDir)
	if layout != LayoutPerSessionDir && layout != LayoutFlat {
		return nil, invalidServerConfig("storage.layout", "")
	}

	lockFile := cmp.Or(opts.LockFile, DefaultLockFile)
	journalFile := cmp.Or(opts.JournalFile, DefaultJournalFile)
	sessionsDir := DefaultSessionsDir
	if opts.SessionsDir != nil {
		sessionsDir = *opts.SessionsDir
	}

	if err := validateSingleFilename(lockFile, "storage.lockFile"); err != nil {
		return nil, err
	}
	if err := validateRelativeSubdir(sessionsDir, "storage.sessionsDir"); err != nil {
		return nil, err
	}
	if err := validateSingleFilename(journalFile, "storage.journalFile"); err != nil {
		return nil, err
	}

	lockLower := strings.ToLower(lockFile)
	journalLower := strings.ToLower(journalFile)

	// Strictly require lowercase `.jsonl` suffix, non-empty stem, and non-hidden filename.
	if !strings.HasSuffix(journalFile, ".jsonl") ||
		len(journalFile) <= len(".jsonl") ||
		strings.HasPrefix(journalFile, ".") {
		return nil, invalidServerConfig("storage.journalFile", "")
	}
	if layout == LayoutFlat && journalFile != DefaultJournalFile {
		return nil, invalidServerConfig("storage.journalFile", "journalFile-unsupported-in-flat-layout")
	}

	switch layout {
	case LayoutPerSessionDir:
		if slices.Contains(reservedPerSessionNames, journalLower) {
			return nil, invalidServerConfig("storage.journalFile", "reserved-name")
		}
		if lockScope == LockScopeSession &&
			(slices.Contains(reservedPerSessionNames, lockLower) || lockLower == journalLower) {
			return nil, invalidServerConfig("storage.lockFile", "reserved-name")
		}
	case LayoutFlat:
		flatSuffixLower := lockLower
		if !strings.HasPrefix(flatSuffixLower, ".") {
			flatSuffixLower = "." + flatSuffixLower
		}
		if lockScope == LockScopeSession {
			for _, suffix := range reservedFlatLockSuffixes {
				if strings.HasSuffix(flatSuffixLower, suffix) {
					return nil, invalidServerConfig("storage.lockFile", "reserved-name")
				}
			}
		}
	}

	if lockScope == LockScopeVolume {
		if sessionsDir != "" {
			firstSeg, _, _ := strings.Cut(sessionsDir, "/")
			firstSegLower := strings.ToLower(firstSeg)
			conflictsSidecar := false
			for _, suffix := range sqliteSidecarSuffixes {
				if lockLower+suffix == firstSegLower {
					conflictsSidecar = true
					break
				}
			}
			if lockLower == firstSegLower || conflictsSidecar {
				return nil, invalidServerConfig("storage.lockFile", "conflicts-with-sessionsDir")
			}
		} else {
			// Empty sessionsDir places volume lock directly alongside session entries:
			// reject anything matching SESSION_ID_SHAPE, reserved names, or flat suffixes.
			conflictsFlat := false
			for _, suffix := range reservedFlatLockSuffixes {
				if strings.HasSuffix(lockLower, suffix) {
					conflictsFlat = true
					break
				}
			}
			if util.IsValidSessionID(lockFile) ||
				slices.Contains(reservedPerSessionNames, lockLower) ||
				conflictsFlat {
				return nil, invalidServerConfig("storage.lockFile", "conflicts-with-sessions")
			}
		}
	}

	sessionsRoot := dataDir
	if sessionsDir != "" {
		parts := append([]string{dataDir}, strings.Split(sessionsDir, "/")...)
		sessionsRoot = filepath.Join(parts...)
	}

	return &ResolvedStorageLayout{
		DataDir:      dataDir,
		SessionsRoot: sessionsRoot,
		LockScope:    lockScope,
		LockFile:     lockFile,
		Layout:       layout,
		SessionsDir:  sessionsDir,
		JournalFile:  journalFile,
	}, nil
}

// SessionPathsFor computes all concrete on-disk paths for sessionID under this resolved layout.
func (r *ResolvedStorageLayout) SessionPathsFor(sessionID string) (SessionPaths, error) {
	if !util.IsValidSessionID(sessionID) {
		return SessionPaths{}, errors.NewService("invalid-session-id", 400, "", map[string]any{"sessionId": sessionID})
	}
	switch r.Layout {
	case LayoutPerSessionDir:
		sessionDir := filepath.Join(r.SessionsRoot, sessionID)
		return SessionPaths{
			SessionID:    sessionID,
			Layout:       LayoutPerSessionDir,
			SessionDir:   sessionDir,
			JournalPath:  filepath.Join(sessionDir, r.JournalFile),
			LockDir:      sessionDir,
			LockFile:     r.LockFile,
			LockPath:     filepath.Join(sessionDir, r.LockFile),
			ArtifactsDir: filepath.Join(sessionDir, "artifacts"),
			IndexDir:     filepath.Join(sessionDir, "index"),
		}, nil
	case LayoutFlat:
		flatLockFile := sessionID + r.LockFile
		if !strings.HasPrefix(r.LockFile, ".") {
			flatLockFile = sessionID + "." + r.LockFile
		}
		return SessionPaths{
			SessionID:    sessionID,
			Layout:       LayoutFlat,
			SessionDir:   "",
			JournalPath:  filepath.Join(r.SessionsRoot, sessionID+".jsonl"),
			LockDir:      r.SessionsRoot,
			LockFile:     flatLockFile,
			LockPath:     filepath.Join(r.SessionsRoot, flatLockFile),
			ArtifactsDir: filepath.Join(r.SessionsRoot, sessionID+".artifacts"),
			IndexDir:     filepath.Join(r.SessionsRoot, sessionID+".index"),
		}, nil
	default:
		return SessionPaths{}, invalidServerConfig("storage.layout", "")
	}
}

// DetectStorageLayoutMismatch performs a zero-write probe checking whether layout.SessionsRoot
// already contains persisted sessions belonging to the opposite StorageLayout.
// Returns 409 storage-layout-mismatch with { constraint: "storage-layout", expectedLayout, detectedLayout }.
func DetectStorageLayoutMismatch(layout *ResolvedStorageLayout) error {
	if layout == nil {
		return nil
	}
	entries, err := os.ReadDir(layout.SessionsRoot)
	if err != nil {
		return nil
	}
	switch layout.Layout {
	case LayoutPerSessionDir:
		for _, entry := range entries {
			if !entry.Type().IsRegular() {
				continue
			}
			name := entry.Name()
			if strings.HasPrefix(name, ".") {
				continue
			}
			if stem, ok := strings.CutSuffix(name, ".jsonl"); ok && stem != "" {
				return errors.NewService("storage-layout-mismatch", 409, "", map[string]any{
					"constraint":     "storage-layout",
					"expectedLayout": string(LayoutPerSessionDir),
					"detectedLayout": string(LayoutFlat),
				})
			}
		}
	case LayoutFlat:
		for _, entry := range entries {
			if entry.Type()&os.ModeSymlink != 0 || !entry.IsDir() {
				continue
			}
			name := entry.Name()
			if strings.HasPrefix(name, ".") {
				continue
			}
			journalCandidate := filepath.Join(layout.SessionsRoot, name, DefaultJournalFile)
			if info, err := os.Stat(journalCandidate); err == nil && info.Mode().IsRegular() {
				return errors.NewService("storage-layout-mismatch", 409, "", map[string]any{
					"constraint":     "storage-layout",
					"expectedLayout": string(LayoutFlat),
					"detectedLayout": string(LayoutPerSessionDir),
				})
			}
		}
	}
	return nil
}

// ListSessionEntries enumerates valid stored sessions under layout in ascending lexicographical order.
func ListSessionEntries(layout *ResolvedStorageLayout) ([]SessionDirEntry, error) {
	if layout == nil {
		return nil, nil
	}
	entries, err := os.ReadDir(layout.SessionsRoot)
	if err != nil {
		if stderrors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, errors.NewService("storage-failed", 503, "", nil).WithCause(err)
	}
	var out []SessionDirEntry
	switch layout.Layout {
	case LayoutPerSessionDir:
		for _, entry := range entries {
			if entry.Type()&os.ModeSymlink != 0 || !entry.IsDir() {
				continue
			}
			name := entry.Name()
			if !util.IsValidSessionID(name) {
				continue
			}
			journalPath := filepath.Join(layout.SessionsRoot, name, layout.JournalFile)
			if info, statErr := os.Stat(journalPath); statErr == nil && info.Mode().IsRegular() {
				paths, err := layout.SessionPathsFor(name)
				if err == nil {
					out = append(out, SessionDirEntry{SessionID: name, Paths: paths})
				}
			}
		}
	case LayoutFlat:
		for _, entry := range entries {
			if !entry.Type().IsRegular() {
				continue
			}
			name := entry.Name()
			stem, ok := strings.CutSuffix(name, ".jsonl")
			if !ok || !util.IsValidSessionID(stem) {
				continue
			}
			paths, err := layout.SessionPathsFor(stem)
			if err == nil {
				out = append(out, SessionDirEntry{SessionID: stem, Paths: paths})
			}
		}
	}
	slices.SortFunc(out, func(a, b SessionDirEntry) int {
		return cmp.Compare(a.SessionID, b.SessionID)
	})
	return out, nil
}

// FirstLineSummaryStatus classifies the outcome of bounded line-1 inspection for list_session_summaries.
type FirstLineSummaryStatus uint8

const (
	FirstLineOK FirstLineSummaryStatus = iota
	FirstLineUnsupportedSchema
	FirstLineCorrupt
)

// FirstLineSummaryCheck reports the result of InspectFirstLineForSummary.
type FirstLineSummaryCheck struct {
	Status       FirstLineSummaryStatus
	FoundVersion *uint64
}

// InspectFirstLineForSummary strictly validates line 1 of an already-opened pinned journal file
// (bounded to MaxLineWindow) for fault-tolerant session listing.
func InspectFirstLineForSummary(f *os.File, limit uint64, expectedSessionID string) FirstLineSummaryCheck {
	lineBytes, ok, err := readFirstLineFromFile(f, limit)
	if err != nil || !ok || !utf8.Valid(lineBytes) {
		return FirstLineSummaryCheck{Status: FirstLineCorrupt}
	}
	trimmed := strings.TrimSuffix(string(lineBytes), "\n")
	raw, err := util.DecodeStrictJSON([]byte(trimmed))
	if err != nil {
		return FirstLineSummaryCheck{Status: FirstLineCorrupt}
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return FirstLineSummaryCheck{Status: FirstLineCorrupt}
	}
	ver, okV := util.ParseSafeNonNegInt(obj["version"])
	seq, okS := util.ParseSafeNonNegInt(obj["seq"])
	if !okV || ver != 1 || !okS || seq != 1 {
		return FirstLineSummaryCheck{Status: FirstLineCorrupt}
	}
	changes, ok := obj["changes"].([]any)
	if !ok {
		return FirstLineSummaryCheck{Status: FirstLineCorrupt}
	}
	var meta map[string]any
	for _, item := range changes {
		ch, ok := item.(map[string]any)
		if !ok {
			return FirstLineSummaryCheck{Status: FirstLineCorrupt}
		}
		id, okID := ch["id"].(string)
		val, hasVal := ch["value"]
		if !okID || !hasVal {
			return FirstLineSummaryCheck{Status: FirstLineCorrupt}
		}
		if id == records.SessionMetaKey && meta == nil {
			if m, okM := val.(map[string]any); okM {
				meta = m
			}
		}
	}
	if meta == nil {
		return FirstLineSummaryCheck{Status: FirstLineCorrupt}
	}
	if sid, _ := meta["sessionId"].(string); sid != expectedSessionID {
		return FirstLineSummaryCheck{Status: FirstLineCorrupt}
	}
	found, okVer := util.ParseSafeNonNegInt(meta["schemaVersion"])
	if !okVer || found != records.SessionSchemaVersion {
		var fv *uint64
		if okVer {
			fv = &found
		}
		return FirstLineSummaryCheck{
			Status:       FirstLineUnsupportedSchema,
			FoundVersion: fv,
		}
	}
	return FirstLineSummaryCheck{Status: FirstLineOK}
}

// verifyFirstLineMetaBytes performs zero-side-effect preflight verification of line 1's
// `session:meta.sessionId` (when expectedSessionID != "") and `schemaVersion == 7`.
func verifyFirstLineMetaBytes(firstLine []byte, expectedSessionID string) error {
	if len(firstLine) == 0 || firstLine[len(firstLine)-1] != '\n' || !utf8.Valid(firstLine) {
		return nil
	}
	raw, err := util.DecodeStrictJSON(firstLine[:len(firstLine)-1])
	if err != nil {
		return nil
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return nil
	}
	changes, ok := obj["changes"].([]any)
	if !ok {
		return nil
	}
	for _, item := range changes {
		ch, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if ch["id"] != records.SessionMetaKey {
			continue
		}
		meta, ok := ch["value"].(map[string]any)
		if !ok || meta == nil {
			continue
		}
		if expectedSessionID != "" {
			if metaSID, okSID := meta["sessionId"].(string); okSID && metaSID != expectedSessionID {
				return errors.NewService("session-not-found", 404, "", map[string]any{
					"sessionId": expectedSessionID,
				})
			}
		}
		return records.ValidateSessionSchemaVersion(meta)
	}
	return nil
}

// VerifyReadOnlyMetaFromFile checks line 1's sessionId and schemaVersion on an open file
// with zero disk writes (prevents tail repair or derived index mutation on case-aliases or v6/v8 logs).
func VerifyReadOnlyMetaFromFile(f *os.File, limit uint64, expectedSessionID string) error {
	lineBytes, ok, err := readFirstLineFromFile(f, limit)
	if err != nil || !ok {
		return nil
	}
	return verifyFirstLineMetaBytes(lineBytes, expectedSessionID)
}

// VerifyReadOnlyMetaFromPath opens journalPath read-only and validates line 1's sessionId and schemaVersion.
func VerifyReadOnlyMetaFromPath(journalPath, expectedSessionID string) error {
	f, err := openReadOnlyShared(journalPath)
	if err != nil {
		return nil
	}
	defer f.Close()
	return VerifyReadOnlyMetaFromFile(f, MaxLineWindow, expectedSessionID)
}

// LockedCleanupSessionPaths atomically removes session artifacts and releases lock without any
// post-unlock recursive deletion or POSIX lock-file unlink race against concurrent creators.
// Always releases lock cleanly even if removal fails; returns `503 storage-failed` when removing
// the journal or core session data fails (ignoring `os.ErrNotExist`).
func LockedCleanupSessionPaths(sessionsRoot string, paths SessionPaths, lock *VolumeLock, ownsSessionDir bool) error {
	if paths.Layout == LayoutPerSessionDir && paths.SessionDir != "" {
		if ownsSessionDir {
			if err := RemoveDirUnderLock(paths.SessionDir, lock); err != nil && !stderrors.Is(err, os.ErrNotExist) {
				if _, isSvc := errors.AsServiceError(err); isSvc {
					return err
				}
				return storageFailedError(err)
			}
			return nil
		}
		// Pre-existing directory we did not create: remove only our data and stage-rename lock while locked.
		var firstErr error
		recordErr := func(err error) {
			if err != nil && !stderrors.Is(err, os.ErrNotExist) && firstErr == nil {
				firstErr = err
			}
		}
		recordErr(os.Remove(paths.JournalPath))
		_ = os.Remove(filepath.Join(paths.SessionDir, "skills.json"))
		recordErr(os.RemoveAll(paths.ArtifactsDir))
		recordErr(RemoveIndexDirectoryAt(paths.IndexDir))
		releaseAndCleanupLock(paths.LockDir, paths.LockPath, lock)
		if firstErr != nil {
			if _, isSvc := errors.AsServiceError(firstErr); isSvc {
				return firstErr
			}
			return storageFailedError(firstErr)
		}
		return nil
	}

	// Flat layout: remove ONLY <sid>.jsonl, legacy <sid>.skills.json, <sid>.artifacts, <sid>.index.
	var firstErr error
	recordErr := func(err error) {
		if err != nil && !stderrors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
	}
	recordErr(os.Remove(paths.JournalPath))
	_ = os.Remove(filepath.Join(sessionsRoot, paths.SessionID+".skills.json"))
	recordErr(os.RemoveAll(paths.ArtifactsDir))
	recordErr(RemoveIndexDirectoryAt(paths.IndexDir))
	releaseAndCleanupLock(paths.LockDir, paths.LockPath, lock)
	if firstErr != nil {
		if _, isSvc := errors.AsServiceError(firstErr); isSvc {
			return firstErr
		}
		return storageFailedError(firstErr)
	}
	return nil
}

func releaseAndCleanupLock(lockDir, lockPath string, lock *VolumeLock) {
	if lock == nil {
		return
	}
	stagingLock := filepath.Join(lockDir, ".delete-lock-"+util.NewUUID())
	staged := os.Rename(lockPath, stagingLock) == nil
	_ = lock.Release()
	if staged {
		_ = os.Remove(stagingLock)
	} else {
		cleanupLockFile(lockPath)
	}
}
