package storage

import (
	"bufio"
	"bytes"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

func assertServiceError(t *testing.T, err error, wantCode string, wantStatus int) *errors.ServiceError {
	t.Helper()
	if err == nil {
		t.Fatalf("expected ServiceError %q (%d), got nil", wantCode, wantStatus)
	}
	se, ok := errors.AsServiceError(err)
	if !ok {
		t.Fatalf("expected *ServiceError %q (%d), got %T: %v", wantCode, wantStatus, err, err)
	}
	if se.Code != wantCode || se.Status != wantStatus {
		t.Fatalf("got ServiceError(%q, %d, details=%v), want (%q, %d)", se.Code, se.Status, se.Details, wantCode, wantStatus)
	}
	return se
}

// ==================== 1. Layout & FileIdentity Tests ====================

func TestLayoutValidationAndResolution(t *testing.T) {
	base := t.TempDir()
	nonExistentRoot := filepath.Join(base, "must-not-be-created")

	// Default options resolve cleanly without creating any directory.
	resolved, err := ValidateAndResolveStorage(nonExistentRoot, StorageOptions{})
	if err != nil {
		t.Fatalf("ValidateAndResolveStorage defaults: %v", err)
	}
	if resolved.LockScope != LockScopeVolume ||
		resolved.LockFile != DefaultLockFile ||
		resolved.Layout != LayoutPerSessionDir ||
		resolved.SessionsDir != DefaultSessionsDir ||
		resolved.JournalFile != DefaultJournalFile {
		t.Fatalf("unexpected resolved defaults: %+v", resolved)
	}
	if _, statErr := os.Stat(nonExistentRoot); !stderrors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("ValidateAndResolveStorage must not touch disk, got stat err=%v", statErr)
	}

	// Windows reserved device names across lockFile, sessionsDir, journalFile.
	reservedCases := []struct {
		name string
		opts StorageOptions
	}{
		{"lockFile CON", StorageOptions{LockFile: "CON"}},
		{"lockFile nul.lock", StorageOptions{LockFile: "nul.lock"}},
		{"lockFile com1", StorageOptions{LockFile: "com1"}},
		{"lockFile LPT9.txt", StorageOptions{LockFile: "LPT9.txt"}},
		{"sessionsDir PRN segment", StorageOptions{SessionsDir: StringPtr("nested/PRN/sub")}},
		{"journalFile aux.jsonl", StorageOptions{JournalFile: "aux.jsonl"}},
	}
	for _, tc := range reservedCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ValidateAndResolveStorage(nonExistentRoot, tc.opts)
			se := assertServiceError(t, err, "invalid-server-config", 400)
			if se.Details["reason"] != "reserved-device-name" {
				t.Fatalf("expected reason=reserved-device-name, got details=%v", se.Details)
			}
		})
	}

	// Other invalid configurations.
	invalidCases := []struct {
		name       string
		dataDir    string
		opts       StorageOptions
		wantReason string
	}{
		{"empty dataDir", "   ", StorageOptions{}, ""},
		{"invalid lockScope", nonExistentRoot, StorageOptions{LockScope: "cluster"}, ""},
		{"invalid layout", nonExistentRoot, StorageOptions{Layout: "sqlite"}, ""},
		{"lockFile > 128 UTF-8 bytes", nonExistentRoot, StorageOptions{LockFile: strings.Repeat("中", 43)}, ""}, // 129 bytes
		{"sessionsDir > 256 UTF-8 bytes", nonExistentRoot, StorageOptions{SessionsDir: StringPtr(strings.Repeat("a", 257))}, ""},
		{"journalFile uppercase .JSONL", nonExistentRoot, StorageOptions{JournalFile: "journal.JSONL"}, ""},
		{"journalFile hidden", nonExistentRoot, StorageOptions{JournalFile: ".journal.jsonl"}, ""},
		{"journalFile empty stem", nonExistentRoot, StorageOptions{JournalFile: ".jsonl"}, ""},
		{"flat non-default journalFile", nonExistentRoot, StorageOptions{Layout: LayoutFlat, JournalFile: "events.jsonl"}, "journalFile-unsupported-in-flat-layout"},
		{"windows illegal char in lockFile", nonExistentRoot, StorageOptions{LockFile: "a:b.lock"}, ""},
		{"control char in sessionsDir", nonExistentRoot, StorageOptions{SessionsDir: StringPtr("sub\x01dir")}, ""},
		{"path traversal in sessionsDir", nonExistentRoot, StorageOptions{SessionsDir: StringPtr("../escape")}, ""},
		{"session lockFile collides artifacts case-insensitively", nonExistentRoot, StorageOptions{LockScope: LockScopeSession, LockFile: "ARTIFACTS"}, "reserved-name"},
		{"session lockFile collides journalFile", nonExistentRoot, StorageOptions{LockScope: LockScopeSession, LockFile: "Journal.JSONL"}, "reserved-name"},
		{"flat session lockFile collides .jsonl", nonExistentRoot, StorageOptions{Layout: LayoutFlat, LockScope: LockScopeSession, LockFile: ".JSONL"}, "reserved-name"},
		{"volume lockFile collides sessionsDir sidecar", nonExistentRoot, StorageOptions{LockScope: LockScopeVolume, LockFile: "my.lock", SessionsDir: StringPtr("MY.LOCK-wal/sub")}, "conflicts-with-sessionsDir"},
		{"empty sessionsDir lockFile collides SESSION_ID_SHAPE", nonExistentRoot, StorageOptions{LockScope: LockScopeVolume, SessionsDir: StringPtr(""), LockFile: "valid_session_id"}, "conflicts-with-sessions"},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ValidateAndResolveStorage(tc.dataDir, tc.opts)
			se := assertServiceError(t, err, "invalid-server-config", 400)
			if tc.wantReason != "" && se.Details["reason"] != tc.wantReason {
				t.Fatalf("got reason=%v, want %q", se.Details["reason"], tc.wantReason)
			}
		})
	}

	// Empty sessionsDir with dot-prefixed lockFile is valid.
	emptyRes, err := ValidateAndResolveStorage(base, StorageOptions{
		LockScope:   LockScopeVolume,
		SessionsDir: StringPtr(""),
		LockFile:    ".app.lock",
	})
	if err != nil {
		t.Fatalf("empty sessionsDir with .app.lock should succeed: %v", err)
	}
	if emptyRes.SessionsRoot != base {
		t.Fatalf("SessionsRoot=%q, want %q", emptyRes.SessionsRoot, base)
	}

	// SessionPathsFor per-session-dir vs flat.
	pDir, err := resolved.SessionPathsFor("sess_1")
	if err != nil {
		t.Fatalf("SessionPathsFor per-session-dir: %v", err)
	}
	if pDir.SessionDir != filepath.Join(resolved.SessionsRoot, "sess_1") ||
		pDir.JournalPath != filepath.Join(pDir.SessionDir, DefaultJournalFile) ||
		pDir.ArtifactsDir != filepath.Join(pDir.SessionDir, "artifacts") ||
		pDir.IndexDir != filepath.Join(pDir.SessionDir, "index") {
		t.Fatalf("unexpected per-session-dir paths: %+v", pDir)
	}

	flatRes, err := ValidateAndResolveStorage(base, StorageOptions{Layout: LayoutFlat, LockFile: "app.lock"})
	if err != nil {
		t.Fatalf("flat resolve: %v", err)
	}
	pFlat, err := flatRes.SessionPathsFor("sess_1")
	if err != nil {
		t.Fatalf("SessionPathsFor flat: %v", err)
	}
	if pFlat.SessionDir != "" ||
		pFlat.JournalPath != filepath.Join(flatRes.SessionsRoot, "sess_1.jsonl") ||
		pFlat.LockFile != "sess_1.app.lock" ||
		pFlat.ArtifactsDir != filepath.Join(flatRes.SessionsRoot, "sess_1.artifacts") ||
		pFlat.IndexDir != filepath.Join(flatRes.SessionsRoot, "sess_1.index") {
		t.Fatalf("unexpected flat paths: %+v", pFlat)
	}

	if _, err := resolved.SessionPathsFor("../bad"); err == nil {
		t.Fatal("expected invalid-session-id error")
	} else {
		assertServiceError(t, err, "invalid-session-id", 400)
	}
}

func TestLayoutMismatchAndListEntriesAndFileIdentity(t *testing.T) {
	// Per-session-dir detects flat *.jsonl.
	dir1 := t.TempDir()
	resPerDir, err := ValidateAndResolveStorage(dir1, StorageOptions{Layout: LayoutPerSessionDir})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(resPerDir.SessionsRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	// Hidden .jsonl should be ignored.
	if err := os.WriteFile(filepath.Join(resPerDir.SessionsRoot, ".tmp.jsonl"), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := DetectStorageLayoutMismatch(resPerDir); err != nil {
		t.Fatalf("hidden file should not trigger mismatch: %v", err)
	}
	// Non-hidden flat session file triggers 409 storage-layout-mismatch.
	if err := os.WriteFile(filepath.Join(resPerDir.SessionsRoot, "old_sess.jsonl"), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	se := assertServiceError(t, DetectStorageLayoutMismatch(resPerDir), "storage-layout-mismatch", 409)
	if se.Details["constraint"] != "storage-layout" ||
		se.Details["expectedLayout"] != "per-session-dir" ||
		se.Details["detectedLayout"] != "flat" {
		t.Fatalf("unexpected mismatch details: %v", se.Details)
	}

	// Flat detects per-session-dir <sid>/journal.jsonl.
	dir2 := t.TempDir()
	resFlat, err := ValidateAndResolveStorage(dir2, StorageOptions{Layout: LayoutFlat})
	if err != nil {
		t.Fatal(err)
	}
	sDir := filepath.Join(resFlat.SessionsRoot, "S_B")
	if err := os.MkdirAll(sDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sDir, DefaultJournalFile), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	se2 := assertServiceError(t, DetectStorageLayoutMismatch(resFlat), "storage-layout-mismatch", 409)
	if se2.Details["expectedLayout"] != "flat" || se2.Details["detectedLayout"] != "per-session-dir" {
		t.Fatalf("unexpected flat mismatch details: %v", se2.Details)
	}

	// ListSessionEntries returns sorted valid sessions.
	resList, _ := ValidateAndResolveStorage(dir2, StorageOptions{Layout: LayoutPerSessionDir})
	sDirA := filepath.Join(resList.SessionsRoot, "S_A")
	_ = os.MkdirAll(sDirA, 0o755)
	_ = os.WriteFile(filepath.Join(sDirA, DefaultJournalFile), []byte("{}\n"), 0o644)
	entries, err := ListSessionEntries(resList)
	if err != nil {
		t.Fatalf("ListSessionEntries: %v", err)
	}
	if len(entries) != 2 || entries[0].SessionID != "S_A" || entries[1].SessionID != "S_B" {
		t.Fatalf("unexpected entries: %+v", entries)
	}

	// FileIdentity detects symlink alias and case-alias on case-insensitive FS (macOS APFS / Windows).
	targetFile := filepath.Join(dir2, "CaseTest.jsonl")
	if err := os.WriteFile(targetFile, []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	id1, err := ComputeFileIdentity(targetFile)
	if err != nil {
		t.Fatalf("ComputeFileIdentity: %v", err)
	}
	linkPath := filepath.Join(dir2, "alias_link.jsonl")
	if err := os.Symlink(targetFile, linkPath); err == nil {
		idLink, err := ComputeFileIdentity(linkPath)
		if err != nil {
			t.Fatalf("ComputeFileIdentity symlink: %v", err)
		}
		if id1 != idLink {
			t.Fatalf("expected identical FileIdentity across symlink: %+v != %+v", id1, idLink)
		}
	}
	// If running on case-insensitive filesystem (e.g. macOS APFS default), lowercased path resolves to same FileIdentity.
	lowerPath := filepath.Join(dir2, "casetest.jsonl")
	if _, err := os.Stat(lowerPath); err == nil {
		idLower, err := ComputeFileIdentity(lowerPath)
		if err != nil {
			t.Fatalf("ComputeFileIdentity case alias: %v", err)
		}
		if id1 != idLower {
			t.Fatalf("expected identical FileIdentity for case alias: %+v != %+v", id1, idLower)
		}
	}
}

// ==================== 2. Dual-Scope VolumeLock Tests ====================

func TestVolumeLockDualScopeAndNoCreateDir(t *testing.T) {
	base := t.TempDir()

	// createDir=false on missing dir returns 404 session-not-found without resurrecting empty dir.
	missingDir := filepath.Join(base, "NEVER_EXISTS")
	_, err := AcquireLock(missingDir, DefaultLockFile, LockScopeSession, "NEVER_EXISTS", false)
	se := assertServiceError(t, err, "session-not-found", 404)
	if se.Details["sessionId"] != "NEVER_EXISTS" {
		t.Fatalf("unexpected details: %v", se.Details)
	}
	if _, statErr := os.Stat(missingDir); !stderrors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("createDir=false must not create directory")
	}

	// Volume scope same-process double open -> 409 volume-already-open.
	volDir := filepath.Join(base, "vol")
	vl, err := AcquireLock(volDir, DefaultLockFile, LockScopeVolume, "", true)
	if err != nil {
		t.Fatalf("AcquireLock volume: %v", err)
	}
	_, err = AcquireLock(volDir, DefaultLockFile, LockScopeVolume, "", true)
	seVol := assertServiceError(t, err, "volume-already-open", 409)
	if seVol.Details["constraint"] != "storage-owner" {
		t.Fatalf("unexpected volume conflict details: %v", seVol.Details)
	}

	// Symlink alias to volDir also collides via canonical ownerKey!
	symVol := filepath.Join(base, "vol_sym")
	if err := os.Symlink(volDir, symVol); err == nil {
		_, err = AcquireLock(symVol, DefaultLockFile, LockScopeVolume, "", false)
		assertServiceError(t, err, "volume-already-open", 409)
	}

	// Idempotent Release allows re-acquisition.
	if err := vl.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := vl.Release(); err != nil {
		t.Fatalf("second Release should be idempotent: %v", err)
	}
	vl2, err := AcquireLock(volDir, DefaultLockFile, LockScopeVolume, "", false)
	if err != nil {
		t.Fatalf("re-acquire after release: %v", err)
	}
	_ = vl2.Release()

	// Session scope same-process contention -> 409 session-already-open { sessionId }.
	s1Dir := filepath.Join(base, "S1")
	sl, err := AcquireLock(s1Dir, ".app.lock", LockScopeSession, "S1", true)
	if err != nil {
		t.Fatalf("AcquireLock session: %v", err)
	}
	defer sl.Release()
	_, err = AcquireLock(s1Dir, ".app.lock", LockScopeSession, "S1", false)
	seSess := assertServiceError(t, err, "session-already-open", 409)
	if seSess.Details["sessionId"] != "S1" || seSess.Details["constraint"] != "storage-owner" {
		t.Fatalf("unexpected session conflict details: %v", seSess.Details)
	}
}

func TestVolumeLockCrossProcessSubprocess(t *testing.T) {
	if os.Getenv("SOLARIS_LOCK_HELPER") == "1" {
		dir := os.Getenv("SOLARIS_LOCK_DIR")
		lockFile := os.Getenv("SOLARIS_LOCK_FILE")
		sid := os.Getenv("SOLARIS_LOCK_SID")
		lk, err := AcquireLock(dir, lockFile, LockScopeSession, sid, true)
		if err != nil {
			fmt.Fprintf(os.Stderr, "helper acquire failed: %v\n", err)
			os.Exit(2)
		}
		defer lk.Release()
		fmt.Println("LOCKED")
		// Hold lock until parent closes stdin.
		_, _ = io.ReadAll(os.Stdin)
		return
	}

	base := t.TempDir()
	s1Dir := filepath.Join(base, "S1")
	s2Dir := filepath.Join(base, "S2")

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestVolumeLockCrossProcessSubprocess$")
	cmd.Env = append(os.Environ(),
		"SOLARIS_LOCK_HELPER=1",
		"SOLARIS_LOCK_DIR="+s1Dir,
		"SOLARIS_LOCK_FILE=.lock",
		"SOLARIS_LOCK_SID=S1",
	)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper subprocess: %v", err)
	}

	reader := bufio.NewReader(stdout)
	line, err := reader.ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "LOCKED" {
		_ = cmd.Process.Kill()
		t.Fatalf("helper failed to signal LOCKED: line=%q err=%v", line, err)
	}

	// Cross-process contention on S1 -> 409 session-already-open!
	_, err = AcquireLock(s1Dir, ".lock", LockScopeSession, "S1", false)
	se := assertServiceError(t, err, "session-already-open", 409)
	if se.Details["sessionId"] != "S1" {
		t.Fatalf("unexpected details: %v", se.Details)
	}

	// Distinct session S2 succeeds concurrently without contention!
	s2Lock, err := AcquireLock(s2Dir, ".lock", LockScopeSession, "S2", true)
	if err != nil {
		_ = cmd.Process.Kill()
		t.Fatalf("distinct session S2 lock should succeed: %v", err)
	}
	_ = s2Lock.Release()

	// Release child lock by closing stdin and waiting for child exit.
	_ = stdin.Close()
	if err := cmd.Wait(); err != nil {
		t.Fatalf("helper wait failed: %v", err)
	}

	// Now parent immediately acquires S1.
	s1Lock, err := AcquireLock(s1Dir, ".lock", LockScopeSession, "S1", false)
	if err != nil {
		t.Fatalf("acquire S1 after child exit: %v", err)
	}
	_ = s1Lock.Release()
}

func TestVolumeLockStaleInodeRetryAndRemoveDirUnderLock(t *testing.T) {
	base := t.TempDir()
	target := filepath.Join(base, "S_RETRY")
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for n := range 150 {
			if stop.Load() {
				return
			}
			staging := filepath.Join(base, fmt.Sprintf(".gone-%d", n))
			if os.Rename(target, staging) == nil {
				_ = os.RemoveAll(staging)
			}
			runtime.Gosched()
		}
	}()

	acquired := 0
	for range 20 {
		if lk, err := AcquireLock(target, DefaultLockFile, LockScopeSession, "S_RETRY", true); err == nil {
			acquired++
			_ = lk.Release()
		}
	}
	stop.Store(true)
	wg.Wait()

	if acquired == 0 {
		t.Fatal("expected at least one successful acquisition under concurrent deletion churn")
	}

	// Clean acquisition after churn stops and atomic RemoveDirUnderLock.
	lk, err := AcquireLock(target, DefaultLockFile, LockScopeSession, "S_RETRY", true)
	if err != nil {
		t.Fatalf("final AcquireLock failed (possible owners leak): %v", err)
	}
	if err := os.WriteFile(filepath.Join(target, "journal.jsonl"), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := RemoveDirUnderLock(target, lk); err != nil {
		t.Fatalf("RemoveDirUnderLock: %v", err)
	}
	if _, statErr := os.Stat(target); !stderrors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected target dir removed, got statErr=%v", statErr)
	}
}

// ==================== 3. CAS Artifacts & Response Codec Tests ====================

func TestVerifiedArtifactsAndSymlinkRejection(t *testing.T) {
	base := t.TempDir()
	artDir := filepath.Join(base, "artifacts")
	payload := []byte(`{"hello":"world"}`)

	hash, err := WriteVerifiedArtifact(artDir, ".json", payload)
	if err != nil {
		t.Fatalf("WriteVerifiedArtifact: %v", err)
	}
	if !util.IsValidArtifactRef(hash) {
		t.Fatalf("invalid hash: %q", hash)
	}
	// Idempotent rewrite succeeds.
	hash2, err := WriteVerifiedArtifact(artDir, "json", payload)
	if err != nil || hash2 != hash {
		t.Fatalf("idempotent rewrite failed: hash2=%q err=%v", hash2, err)
	}
	got, err := ReadVerifiedArtifact(artDir, hash, ".json")
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("ReadVerifiedArtifact mismatch: got=%q err=%v", got, err)
	}

	// Tampering 1 byte triggers 503 artifact-unavailable.
	target := filepath.Join(artDir, hash+".json")
	tampered := bytes.Clone(payload)
	tampered[len(tampered)-2] = 'X'
	if err := os.WriteFile(target, tampered, 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = ReadVerifiedArtifact(artDir, hash, ".json")
	se := assertServiceError(t, err, "artifact-unavailable", 503)
	if se.Details["artifactRef"] != hash {
		t.Fatalf("unexpected artifactRef detail: %v", se.Details)
	}

	// Symlink target file -> 503 artifact-unavailable.
	realOutside := filepath.Join(base, "outside.json")
	if err := os.WriteFile(realOutside, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(target)
	if err := os.Symlink(realOutside, target); err != nil {
		t.Fatal(err)
	}
	_, err = ReadVerifiedArtifact(artDir, hash, ".json")
	assertServiceError(t, err, "artifact-unavailable", 503)

	// Symlinked artifactsDir -> 503 artifact-unavailable.
	realArtDir := filepath.Join(base, "real_art")
	hBin, err := WriteVerifiedArtifact(realArtDir, ".bin", []byte{1, 2, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	symArtDir := filepath.Join(base, "sym_art")
	if err := os.Symlink(realArtDir, symArtDir); err != nil {
		t.Fatal(err)
	}
	_, err = ReadVerifiedArtifact(symArtDir, hBin, ".bin")
	assertServiceError(t, err, "artifact-unavailable", 503)
}

func TestValidateContentBlockAndShallowRequestResult(t *testing.T) {
	validBlocks := []map[string]any{
		{"type": "text", "text": "hello"},
		{"type": "reasoning", "text": "thinking"},
		{
			"type":             "reasoning",
			"text":             "deep",
			"signature":        "sig_1",
			"redactedData":     "red_1",
			"encryptedContent": "enc_1",
			"reasoningId":      "rid_1",
			"reasoningSummary": "sum_1",
			"reasoningFormat":  "summary",
		},
		{"type": "reasoning", "text": "", "reasoningFormat": "content"},
	}
	for _, blk := range validBlocks {
		if err := ValidateContentBlock(blk); err != nil {
			t.Fatalf("expected valid block %v, got %v", blk, err)
		}
	}

	invalidBlocks := []map[string]any{
		nil,
		{"type": "text", "text": "hi", "extra": true},
		{"type": "reasoning", "text": "x", "signature": ""},
		{"type": "reasoning", "text": "x", "reasoningFormat": "raw"},
		{"type": "reasoning", "text": "x", "unknown": "v"},
		{"type": "image", "text": "nope"},
	}
	for _, blk := range invalidBlocks {
		assertServiceError(t, ValidateContentBlock(blk), "corrupt-session", 503)
	}

	// Externalized > 8 KiB response body + shallow ReadRequestResult (O(1), never expands request.messages).
	dir := t.TempDir()
	jPath := filepath.Join(dir, "journal.jsonl")
	artDir := filepath.Join(dir, "artifacts")
	idxDir := filepath.Join(dir, "index")
	j, err := OpenJournal(jPath, JournalOpenOptions{
		SessionID:    "S_RESP",
		ArtifactsDir: artDir,
		IndexDir:     idxDir,
	})
	if err != nil {
		t.Fatal(err)
	}

	bigText := strings.Repeat("A", 10_000)
	blocks := []any{
		map[string]any{"type": "reasoning", "text": "plan", "reasoningFormat": "content", "signature": "s1"},
		map[string]any{"type": "text", "text": bigText},
	}
	if _, err := j.Append([]Change{
		{
			ID: records.SessionMetaKey,
			Value: map[string]any{
				"sessionId":                "S_RESP",
				"schemaVersion":            records.SessionSchemaVersion,
				"rootConversationId":       "main",
				"foregroundConversationId": "main",
				"createdAt":                "2026-12-01T00:00:00.000Z",
			},
		},
		{
			ID: "request:r1",
			Value: map[string]any{
				"requestRef": "r1",
				"owner":      map[string]any{"conversationId": "main", "turnId": "t1"},
				"model":      "prov/m1",
				"purpose":    "turn",
				"result": map[string]any{
					"text":   bigText,
					"blocks": blocks,
					"stop":   "stop",
				},
			},
		},
		{
			ID: "conv:main:msg:0",
			Value: map[string]any{
				"index":       0,
				"role":        "assistant",
				"content":     bigText,
				"blocks":      blocks,
				"responseRef": "r1",
				"createdAt":   "2026-12-01T00:00:01.000Z",
			},
		},
	}); err != nil {
		t.Fatalf("Append big response: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify an external artifact file was created.
	artEntries, err := os.ReadDir(artDir)
	if err != nil || len(artEntries) != 1 {
		t.Fatalf("expected 1 externalized resultBody artifact, got len=%d err=%v", len(artEntries), err)
	}

	// Warm reopen & shallow ReadRequestResult.
	j2, err := OpenJournal(jPath, JournalOpenOptions{
		SessionID:    "S_RESP",
		ArtifactsDir: artDir,
		IndexDir:     idxDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j2.Close()
	if !j2.WarmPrefixInstalled() {
		t.Fatal("expected warm prefix installed")
	}
	j2.ResetPreadCount()

	res, err := ReadRequestResult(j2, "r1")
	if err != nil {
		t.Fatalf("ReadRequestResult: %v", err)
	}
	if res["text"] != bigText || res["stop"] != "stop" {
		t.Fatalf("unexpected hydrated result stop=%v len=%d", res["stop"], len(res["text"].(string)))
	}
	if j2.PreadCount() != 1 {
		t.Fatalf("expected exactly 1 shallow pread, got %d", j2.PreadCount())
	}

	// Message hydrated cleanly via shallow ReadRecordAtSeq.
	msg, err := j2.ReadMessageAtSeq("main", 0, 1)
	if err != nil {
		t.Fatalf("ReadMessageAtSeq: %v", err)
	}
	if msg["content"] != bigText {
		t.Fatalf("hydrated msg content mismatch")
	}
}

// ==================== 4. Schema v8 Preflight & Journal Integrity Tests ====================

func TestJournalSchemaV8Preflight(t *testing.T) {
	for _, badVer := range []any{6, 7, 9, nil, "8"} {
		t.Run(fmt.Sprintf("schema_%v", badVer), func(t *testing.T) {
			dir := t.TempDir()
			jPath := filepath.Join(dir, "journal.jsonl")
			idxDir := filepath.Join(dir, "index")
			meta := map[string]any{
				"sessionId": "S_OLD",
				"createdAt": "2026-12-01T00:00:00.000Z",
			}
			if badVer != nil {
				meta["schemaVersion"] = badVer
			}
			line, _ := encodeLine(1, []Change{{ID: records.SessionMetaKey, Value: meta}})
			// Append a corrupt line 2 and torn tail to prove preflight runs BEFORE line 2 replay or tail repair!
			raw := append(line, []byte("{\"corrupt_line_2\":true}\n{torn_tail")...)
			if err := os.WriteFile(jPath, raw, 0o644); err != nil {
				t.Fatal(err)
			}

			_, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_OLD", IndexDir: idxDir})
			se := assertServiceError(t, err, "session-schema-unsupported", 409)
			if se.Details["supported"] != records.SessionSchemaVersion {
				t.Fatalf("expected supported=%d, got %v", records.SessionSchemaVersion, se.Details)
			}
			// Zero side effects: file bytes untouched, no index dir created!
			after, _ := os.ReadFile(jPath)
			if !bytes.Equal(after, raw) {
				t.Fatal("preflight mutated journal file on unsupported schema!")
			}
			if _, statErr := os.Stat(idxDir); !stderrors.Is(statErr, os.ErrNotExist) {
				t.Fatal("preflight created index directory on unsupported schema!")
			}

			// Also fails with 409 on OpenPinnedReadOnly.
			_, errRO := OpenPinnedReadOnly(jPath, JournalOpenOptions{SessionID: "S_OLD", IndexDir: idxDir})
			assertServiceError(t, errRO, "session-schema-unsupported", 409)
		})
	}

	// Case-alias sessionId mismatch returns 404 session-not-found with zero side effects.
	dir := t.TempDir()
	jPath := filepath.Join(dir, "journal.jsonl")
	line, _ := encodeLine(1, []Change{{
		ID: records.SessionMetaKey,
		Value: map[string]any{
			"sessionId":     "lowercase_sid",
			"schemaVersion": records.SessionSchemaVersion,
			"createdAt":     "2026-12-01T00:00:00.000Z",
		},
	}})
	_ = os.WriteFile(jPath, line, 0o644)
	_, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "LOWERCASE_SID"})
	assertServiceError(t, err, "session-not-found", 404)
}

func TestJournalMidLogTamperingAndWarmIndexDriftSelfHeal(t *testing.T) {
	dir := t.TempDir()
	jPath := filepath.Join(dir, "journal.jsonl")
	idxDir := filepath.Join(dir, "index")

	j, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_INT", IndexDir: idxDir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append([]Change{{
		ID: records.SessionMetaKey,
		Value: map[string]any{
			"sessionId":                "S_INT",
			"schemaVersion":            records.SessionSchemaVersion,
			"rootConversationId":       "main",
			"foregroundConversationId": "main",
			"createdAt":                "2026-12-01T00:00:00.000Z",
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append([]Change{{
		ID: "conv:main:msg:0",
		Value: map[string]any{
			"index":     0,
			"role":      "user",
			"content":   "AAAA_SECRET_LINE_2",
			"createdAt": "2026-12-01T00:00:01.000Z",
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append([]Change{{
		ID: "conv:main:msg:1",
		Value: map[string]any{
			"index":     1,
			"role":      "user",
			"content":   "LINE_3_FRONTIER",
			"createdAt": "2026-12-01T00:00:02.000Z",
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// --- Case A: Warm index valueDigest drift (while journal.jsonl is completely intact!) ---
	// Craft a coherently signed manifest + .idx where seq 2's valueDigest is drifted, keeping
	// lineDigest & stateDigest matching the forged .idx so warm open installs the prefix,
	// then ReadRecordAtSeq detects drift -> fallbackToDense() -> self-heals on Close()!
	manifestPath := filepath.Join(idxDir, "manifest.json")
	mBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	origManifest, ok := parseManifest(mBytes)
	if !ok {
		t.Fatal("parseManifest failed")
	}
	genPath := filepath.Join(idxDir, "g", origManifest.Index.Generation+".idx")
	genBytes, err := os.ReadFile(genPath)
	if err != nil {
		t.Fatal(err)
	}
	rows, ws, ok := parseGeneration(genBytes)
	if !ok {
		t.Fatal("parseGeneration failed")
	}
	// Drift row 2's valueDigest (seq 2 is disk-resident message, NOT in workingSet!).
	rows[1].IDs[0].Digest = strings.Repeat("f", 64)
	driftedGenBytes, err := serializeGeneration(rows, ws)
	if err != nil {
		t.Fatal(err)
	}
	driftedGenHash := util.SHA256Hex(driftedGenBytes)
	if err := writeGenerationFile(idxDir, driftedGenHash, driftedGenBytes); err != nil {
		t.Fatal(err)
	}
	driftedManifest := *origManifest
	driftedManifest.Index = ManifestIndex{
		Generation: driftedGenHash,
		SHA256:     driftedGenHash,
		Bytes:      uint64(len(driftedGenBytes)),
	}
	driftedManifest.Verification.StateDigest = foldRowsLatest(rows, driftedManifest.Frontier.Seq)
	if err := publishManifestFile(idxDir, &driftedManifest); err != nil {
		t.Fatal(err)
	}

	jDrift, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_INT", IndexDir: idxDir})
	if err != nil {
		t.Fatalf("warm open with drifted index: %v", err)
	}
	if !jDrift.WarmPrefixInstalled() {
		t.Fatal("expected warm prefix installed before on-demand drift detection")
	}
	val, err := jDrift.ReadRecordAtSeq(2, "conv:main:msg:0")
	if err != nil {
		t.Fatalf("expected ReadRecordAtSeq to self-heal via fallbackToDense, got %v", err)
	}
	if val.(map[string]any)["content"] != "AAAA_SECRET_LINE_2" {
		t.Fatalf("unexpected self-healed content: %v", val)
	}
	if jDrift.WarmPrefixInstalled() {
		t.Fatal("expected WarmPrefixInstalled == false after fallbackToDense")
	}
	// Close republishes clean self-healed index!
	if err := jDrift.Close(); err != nil {
		t.Fatal(err)
	}
	healedMBytes, _ := os.ReadFile(manifestPath)
	healedM, ok := parseManifest(healedMBytes)
	if !ok || healedM.Index.Generation != origManifest.Index.Generation {
		t.Fatalf("expected self-healed manifest generation %q, got %v", origManifest.Index.Generation, healedM)
	}

	// --- Case B: Mid-log tampering in journal.jsonl -> immediate 503 corrupt-session! ---
	jLive, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_INT", IndexDir: idxDir})
	if err != nil {
		t.Fatal(err)
	}
	defer jLive.Close()
	rawLog, err := os.ReadFile(jPath)
	if err != nil {
		t.Fatal(err)
	}
	// Flip 1 byte in line 2 preserving exact line length & valid JSON!
	tamperedLog := bytes.Replace(rawLog, []byte("AAAA_SECRET_LINE_2"), []byte("BBBB_SECRET_LINE_2"), 1)
	if len(tamperedLog) != len(rawLog) || bytes.Equal(tamperedLog, rawLog) {
		t.Fatal("failed to craft same-length mid-log tamper")
	}
	if err := os.WriteFile(jPath, tamperedLog, 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = jLive.ReadRecordAtSeq(2, "conv:main:msg:0")
	assertServiceError(t, err, "corrupt-session", 503)
}

func TestJournalLimitsFaultedSinkAndPinnedReadOnlyTornTail(t *testing.T) {
	dir := t.TempDir()
	jPath := filepath.Join(dir, "journal.jsonl")
	idxDir := filepath.Join(dir, "index")

	j, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_LIM", IndexDir: idxDir})
	if err != nil {
		t.Fatal(err)
	}

	// Empty changes & duplicate IDs -> 400 invalid-change.
	_, err = j.Append(nil)
	assertServiceError(t, err, "invalid-change", 400)
	_, err = j.Append([]Change{{ID: "a", Value: 1}, {ID: "a", Value: 2}})
	assertServiceError(t, err, "invalid-change", 400)

	// Record > 1 MiB -> 413 record-too-large.
	_, err = j.Append([]Change{{ID: "huge", Value: strings.Repeat("x", MaxRecordBytes)}})
	assertServiceError(t, err, "record-too-large", 413)

	// Commit valid v7 meta + message.
	batch, err := j.Append([]Change{{
		ID: records.SessionMetaKey,
		Value: map[string]any{
			"sessionId":                "S_LIM",
			"schemaVersion":            records.SessionSchemaVersion,
			"rootConversationId":       "main",
			"foregroundConversationId": "main",
			"createdAt":                "2026-12-01T00:00:00.000Z",
		},
	}})
	if err != nil || batch.Seq != 1 || !util.IsValidArtifactRef(batch.SHA256) {
		t.Fatalf("unexpected commit batch: %+v err=%v", batch, err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify generation retention cap (= 2): publish 3 distinct generations and verify <= 2 remain.
	for i := range 3 {
		jw, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_LIM", IndexDir: idxDir})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := jw.Append([]Change{{
			ID:    records.MessageKey("main", uint64(i)),
			Value: map[string]any{"index": i, "role": "user", "content": fmt.Sprintf("msg-%d", i), "createdAt": "2026-12-01T00:00:01.000Z"},
		}}); err != nil {
			t.Fatal(err)
		}
		if err := jw.Close(); err != nil {
			t.Fatal(err)
		}
	}
	gEntries, err := os.ReadDir(filepath.Join(idxDir, "g"))
	if err != nil {
		t.Fatal(err)
	}
	if len(gEntries) > RetainGenerations {
		t.Fatalf("expected at most %d retained generations, got %d", RetainGenerations, len(gEntries))
	}

	// Append an uncommitted torn non-newline tail (with split multi-byte UTF-8) directly on disk.
	tornBytes := []byte(`{"version":1,"seq":5,"changes":[{"id":"x","value":"` + "\xe4\xb8")
	f, err := os.OpenFile(jPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write(tornBytes)
	_ = f.Close()
	sizeWithTorn, _ := os.Stat(jPath)

	// OpenPinnedReadOnly ignores torn tail, never repairs it, never writes index.
	// Also delete all .idx files to test GenerationMissing bounded retry + graceful dense fallback!
	_ = os.RemoveAll(filepath.Join(idxDir, "g"))
	jRO, err := OpenPinnedReadOnly(jPath, JournalOpenOptions{SessionID: "S_LIM", IndexDir: idxDir})
	if err != nil {
		t.Fatalf("OpenPinnedReadOnly with torn tail + missing generation: %v", err)
	}
	if jRO.Seq() != 4 {
		t.Fatalf("expected seq=4 ignoring torn tail, got %d", jRO.Seq())
	}
	if jRO.IndexObservations() != 2 {
		t.Fatalf("expected exactly 2 index observations (1 retry on GenerationMissing), got %d", jRO.IndexObservations())
	}
	_ = jRO.Close()

	// File still has exact torn size (zero tail repair on read-only!).
	afterRO, _ := os.Stat(jPath)
	if afterRO.Size() != sizeWithTorn.Size() {
		t.Fatalf("OpenPinnedReadOnly mutated file size: %d != %d", afterRO.Size(), sizeWithTorn.Size())
	}
	// Missing g/ still not recreated by read-only close.
	if _, statErr := os.Stat(filepath.Join(idxDir, "g")); !stderrors.Is(statErr, os.ErrNotExist) {
		t.Fatal("OpenPinnedReadOnly must not recreate index/g/")
	}

	// Writable open truncates invalid torn tail back to seq 4.
	jFix, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_LIM", IndexDir: idxDir})
	if err != nil {
		t.Fatalf("writable reopen with torn tail: %v", err)
	}
	if jFix.Seq() != 4 {
		t.Fatalf("expected seq=4 after truncating torn tail, got %d", jFix.Seq())
	}
	if err := jFix.Close(); err != nil {
		t.Fatal(err)
	}
	afterFix, _ := os.Stat(jPath)
	if afterFix.Size() >= sizeWithTorn.Size() {
		t.Fatalf("expected writable open to truncate torn tail: %d >= %d", afterFix.Size(), sizeWithTorn.Size())
	}

	// Complete valid JSON line missing trailing '\n' is repaired on writable open (not truncated!).
	validTailLine, err := encodeLine(5, []Change{{
		ID:    records.MessageKey("main", 99),
		Value: map[string]any{"index": 99, "role": "user", "content": "repaired-tail", "createdAt": "2026-12-01T00:00:09.000Z"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	fTail, err := os.OpenFile(jPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fTail.Write(validTailLine[:len(validTailLine)-1]) // omit '\n'
	_ = fTail.Close()

	jRepaired, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_LIM", IndexDir: idxDir})
	if err != nil {
		t.Fatalf("writable reopen repairing complete tail: %v", err)
	}
	if jRepaired.Seq() != 5 {
		t.Fatalf("expected seq=5 after tail repair, got %d", jRepaired.Seq())
	}
	repairedMsg, err := jRepaired.ReadMessageAtSeq("main", 99, 5)
	if err != nil || repairedMsg["content"] != "repaired-tail" {
		t.Fatalf("unexpected repaired message: %v err=%v", repairedMsg, err)
	}

	// Faulted sink invariant: write/sync failure latches faulted state and does not advance seq.
	origHandle := jRepaired.handle
	jRepaired.handle = failingSink{inner: origHandle, failOnSync: true}
	_, err = jRepaired.Append([]Change{{ID: "k_fail", Value: "v"}})
	assertServiceError(t, err, "storage-failed", 503)
	if jRepaired.Seq() != 5 {
		t.Fatalf("failed append must not advance seq, got %d", jRepaired.Seq())
	}
	// Subsequent appends stay latched in faulted state.
	_, err = jRepaired.Append([]Change{{ID: "k_fail2", Value: "v2"}})
	assertServiceError(t, err, "storage-failed", 503)
	_ = jRepaired.CloseWithoutPublish()
}

type failingSink struct {
	inner      journalSink
	failOnSync bool
}

func (s failingSink) Write(p []byte) (int, error) {
	if s.failOnSync {
		return s.inner.Write(p)
	}
	return 0, stderrors.New("injected write error")
}

func (s failingSink) Sync() error {
	return stderrors.New("injected sync error")
}

func (s failingSink) Close() error {
	return s.inner.Close()
}

func TestResponseDeduplicationTurnAttemptAndFrozenPayloadHydration(t *testing.T) {
	dir := t.TempDir()
	jPath := filepath.Join(dir, "journal.jsonl")
	artDir := filepath.Join(dir, "artifacts")
	idxDir := filepath.Join(dir, "index")

	j, err := OpenJournal(jPath, JournalOpenOptions{
		SessionID:    "S_DEDUP",
		ArtifactsDir: artDir,
		IndexDir:     idxDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	blocks := []any{
		map[string]any{"type": "reasoning", "text": "step", "reasoningFormat": "summary", "reasoningSummary": "sum"},
		map[string]any{"type": "text", "text": "final answer"},
	}
	msg0 := map[string]any{
		"index":       0,
		"role":        "assistant",
		"content":     "final answer",
		"blocks":      blocks,
		"responseRef": "req1",
		"createdAt":   "2026-12-01T00:00:01.000Z",
	}
	if _, err := j.Append([]Change{
		{
			ID: records.SessionMetaKey,
			Value: map[string]any{
				"sessionId":                "S_DEDUP",
				"schemaVersion":            records.SessionSchemaVersion,
				"rootConversationId":       "main",
				"foregroundConversationId": "main",
				"createdAt":                "2026-12-01T00:00:00.000Z",
			},
		},
		{
			ID: "request:req1",
			Value: map[string]any{
				"requestRef": "req1",
				"owner":      map[string]any{"conversationId": "main", "turnId": "t1"},
				"model":      "prov/m1",
				"purpose":    "turn",
				"result":     map[string]any{"text": "final answer", "blocks": blocks, "stop": "stop"},
			},
		},
		{
			ID: "attempt:req1:1",
			Value: map[string]any{
				"requestRef":  "req1",
				"responseRef": "req1",
				"number":      1,
				"status":      "succeeded",
				"text":        "final answer",
				"blocks":      blocks,
				"stop":        "stop",
				"model":       "prov/m1",
				"purpose":     "turn",
			},
		},
		{ID: "conv:main:msg:0", Value: msg0},
		{
			ID: "conv:main:turn:t1",
			Value: map[string]any{
				"turnId":         "t1",
				"conversationId": "main",
				"status":         "completed",
				"output":         "final answer",
				"responseRef":    "req1",
				"createdAt":      "2026-12-01T00:00:01.000Z",
			},
		},
	}); err != nil {
		t.Fatalf("Append dedup batch: %v", err)
	}
	// Seq 2: frozen request:req2 embedding msg0 with responseRef.
	if _, err := j.Append([]Change{{
		ID: "request:req2",
		Value: map[string]any{
			"requestRef": "req2",
			"owner":      map[string]any{"conversationId": "main", "turnId": "t2"},
			"model":      "prov/m1",
			"purpose":    "turn",
			"messages":   []any{msg0},
		},
	}}); err != nil {
		t.Fatalf("Append frozen payload request: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify physical JSONL stripped duplicated bodies on disk.
	raw, err := os.ReadFile(jPath)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	if strings.Contains(lines[1], "final answer") {
		t.Fatalf("expected frozen request:req2.messages[0] content stripped on disk, got %s", lines[1])
	}

	// Cold reopen (remove index first) and verify full hydration across msg, turn, attempt, and request:req2.
	_ = RemoveIndexDirectoryAt(idxDir)
	jCold, err := OpenJournal(jPath, JournalOpenOptions{
		SessionID:    "S_DEDUP",
		ArtifactsDir: artDir,
		IndexDir:     idxDir,
	})
	if err != nil {
		t.Fatalf("cold reopen dedup journal: %v", err)
	}
	defer jCold.Close()

	turnVal, err := jCold.GetRecord("conv:main:turn:t1")
	if err != nil || turnVal.(map[string]any)["output"] != "final answer" {
		t.Fatalf("hydrated turn mismatch: %v err=%v", turnVal, err)
	}
	attVal, err := jCold.GetRecord("attempt:req1:1")
	if err != nil || attVal.(map[string]any)["text"] != "final answer" {
		t.Fatalf("hydrated attempt mismatch: %v err=%v", attVal, err)
	}
	req2Val, err := jCold.GetRecord("request:req2")
	if err != nil {
		t.Fatalf("GetRecord request:req2: %v", err)
	}
	frozenMsgs := req2Val.(map[string]any)["messages"].([]any)
	if frozenMsgs[0].(map[string]any)["content"] != "final answer" {
		t.Fatalf("hydrated frozen message mismatch: %v", frozenMsgs[0])
	}
}

func TestFrozenBranchMetaIsolationAcrossRewind(t *testing.T) {
	dir := t.TempDir()
	jPath := filepath.Join(dir, "journal.jsonl")
	idxDir := filepath.Join(dir, "index")

	j, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_BR", IndexDir: idxDir})
	if err != nil {
		t.Fatal(err)
	}
	// Seq 1: root node n1 on b1.
	if _, err := j.Append([]Change{
		{
			ID: records.SessionMetaKey,
			Value: map[string]any{
				"sessionId":                "S_BR",
				"schemaVersion":            records.SessionSchemaVersion,
				"rootConversationId":       "main",
				"foregroundConversationId": "main",
				"createdAt":                "2026-12-01T00:00:00.000Z",
			},
		},
		{ID: "node:n1", Value: map[string]any{"nodeId": "n1", "parent": nil, "seq": 1, "depth": 1}},
		{ID: "branch:b1", Value: map[string]any{"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 1}},
		{ID: "current", Value: map[string]any{"branchId": "b1", "head": "n1"}},
	}); err != nil {
		t.Fatal(err)
	}
	// Seq 2: b1 accounting-only request r_b1 (not a timeline node!).
	if _, err := j.Append([]Change{{
		ID: "request:r_b1",
		Value: map[string]any{
			"requestRef": "r_b1",
			"owner":      map[string]any{"conversationId": "main"},
			"model":      "prov/m1",
			"purpose":    "turn",
		},
	}}); err != nil {
		t.Fatal(err)
	}
	// Seq 3: b1 message + call + node n2.
	if _, err := j.Append([]Change{
		{ID: "conv:main:msg:0", Value: map[string]any{"index": 0, "role": "user", "content": "branch-1-msg", "createdAt": "2026-12-01T00:00:01.000Z"}},
		{ID: "call:c_b1", Value: map[string]any{"callRef": "c_b1", "conversationId": "main", "name": "echo", "status": "succeeded"}},
		{ID: "node:n2", Value: map[string]any{"nodeId": "n2", "parent": "n1", "seq": 3, "depth": 2}},
		{ID: "branch:b1", Value: map[string]any{"branchId": "b1", "head": "n2", "baseHead": "n1", "createdSeq": 1}},
		{ID: "current", Value: map[string]any{"branchId": "b1", "head": "n2"}},
	}); err != nil {
		t.Fatal(err)
	}
	// Seq 4: rewind to n1 on b2, tombstoning b1 msg & call and adding b2 msg & call.
	if _, err := j.Append([]Change{
		{ID: "conv:main:msg:0", Value: map[string]any{"index": 0, "role": "user", "content": "branch-2-msg", "createdAt": "2026-12-01T00:00:02.000Z"}},
		{ID: "call:c_b1", Value: nil},
		{ID: "call:c_b2", Value: map[string]any{"callRef": "c_b2", "conversationId": "main", "name": "echo", "status": "succeeded"}},
		{ID: "node:n3", Value: map[string]any{"nodeId": "n3", "parent": "n1", "seq": 4, "depth": 2, "kind": "rewind"}},
		{ID: "branch:b1", Value: map[string]any{"branchId": "b1", "head": "n2", "baseHead": "n1", "createdSeq": 1, "frozen": true}},
		{ID: "branch:b2", Value: map[string]any{"branchId": "b2", "head": "n3", "baseHead": "n1", "createdSeq": 4}},
		{ID: "current", Value: map[string]any{"branchId": "b2", "head": "n3"}},
	}); err != nil {
		t.Fatal(err)
	}
	// Seq 5: b2 accounting-only request r_b2.
	if _, err := j.Append([]Change{{
		ID: "request:r_b2",
		Value: map[string]any{
			"requestRef": "r_b2",
			"owner":      map[string]any{"conversationId": "main"},
			"model":      "prov/m1",
			"purpose":    "turn",
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify frozen branch isolation on warm reopen!
	jW, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_BR", IndexDir: idxDir})
	if err != nil {
		t.Fatal(err)
	}
	defer jW.Close()
	if !jW.WarmPrefixInstalled() {
		t.Fatal("expected warm prefix installed")
	}
	tl, err := jW.Timeline()
	if err != nil {
		t.Fatal(err)
	}
	visB1, err := records.Visible(tl, "b1", "")
	if err != nil || visB1 == nil {
		t.Fatalf("Visible b1: %v", err)
	}
	visB2, err := records.Visible(tl, "b2", "")
	if err != nil || visB2 == nil {
		t.Fatalf("Visible b2: %v", err)
	}

	msgsB1 := jW.ResolveAllBranchMessagesMeta(visB1.Seqs)
	if len(msgsB1) != 1 || msgsB1[0].Preview != "branch-1-msg" {
		t.Fatalf("unexpected b1 messages: %+v", msgsB1)
	}
	msgsB2 := jW.ResolveAllBranchMessagesMeta(nil)
	if len(msgsB2) != 1 || msgsB2[0].Preview != "branch-2-msg" {
		t.Fatalf("unexpected b2 messages: %+v", msgsB2)
	}

	callsB1 := jW.ResolveBranchCallsMeta(visB1.Seqs)
	if len(callsB1) != 1 || callsB1[0].Meta.CallRef != "c_b1" {
		t.Fatalf("unexpected b1 calls: %+v", callsB1)
	}
	callsB2 := jW.ResolveBranchCallsMeta(nil)
	if len(callsB2) != 1 || callsB2[0].Meta.CallRef != "c_b2" {
		t.Fatalf("unexpected b2 calls: %+v", callsB2)
	}

	reqsB1 := jW.ResolveBranchRequestsMeta(tl, "b1", visB1.Seqs)
	if len(reqsB1) != 1 || reqsB1[0].Meta.RequestRef != "r_b1" {
		t.Fatalf("unexpected b1 requests: %+v", reqsB1)
	}
	reqsB2 := jW.ResolveBranchRequestsMeta(tl, "b2", visB2.Seqs)
	if len(reqsB2) != 1 || reqsB2[0].Meta.RequestRef != "r_b2" {
		t.Fatalf("unexpected b2 requests: %+v", reqsB2)
	}
}

func TestJournalDelegationsZeroPreadCalibrationAndQueries(t *testing.T) {
	dir := t.TempDir()
	jPath := filepath.Join(dir, "journal.jsonl")
	idxDir := filepath.Join(dir, "index")

	j, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_Q", IndexDir: idxDir})
	if err != nil {
		t.Fatal(err)
	}

	// Seq 1: Session meta, branch b1, root conversation main, node n1.
	if _, err := j.Append([]Change{
		{
			ID: records.SessionMetaKey,
			Value: records.SessionMetaRecord{
				SessionID:                "S_Q",
				SchemaVersion:            records.SessionSchemaVersion,
				RootConversationID:       "main",
				RootProfileID:            "p_root",
				ForegroundConversationID: "main",
				CreatedAt:                "2026-12-01T00:00:00.000Z",
			},
		},
		{
			ID: records.ConversationKey("main"),
			Value: map[string]any{
				"conversationId": "main",
				"parentId":       nil,
				"profileKey":     "p_root",
				"lifecycle":      "idle",
				"activeBranchId": "b1",
				"stagedEvents":   []any{},
				"createdAt":      "2026-12-01T00:00:00.000Z",
			},
		},
		{ID: "node:n1", Value: map[string]any{"nodeId": "n1", "parent": nil, "seq": 1, "depth": 1}},
		{ID: "branch:b1", Value: map[string]any{"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 1}},
		{ID: "current", Value: map[string]any{"branchId": "b1", "head": "n1"}},
	}); err != nil {
		t.Fatal(err)
	}

	// Seq 2: Delegations across two turns, compaction, deferred search_tools calls (deterministic physical order!),
	// frozen request with estimatedInputTokens = 500 (BELOW 4096!) and announcedToolPool.
	if _, err := j.Append([]Change{
		{
			ID: records.DelegationKey("del_b"),
			Value: records.DelegationRecord{
				DelegationRef:           "del_b",
				Kind:                    records.DelegationKindDelegate,
				DelegatorConversationID: "main",
				DelegatorTurnID:         "turn_1",
				TargetConversationID:    "child_2",
				Status:                  records.DelegationStatusRunning,
				CreatedAt:               "2026-12-01T00:00:02.000Z",
			},
		},
		{
			ID: records.DelegationKey("del_a"),
			Value: records.DelegationRecord{
				DelegationRef:           "del_a",
				Kind:                    records.DelegationKindSpawn,
				DelegatorConversationID: "main",
				DelegatorTurnID:         "turn_1",
				TargetConversationID:    "child_1",
				Status:                  records.DelegationStatusCompleted,
				CreatedAt:               "2026-12-01T00:00:01.000Z",
			},
		},
		{
			ID: records.DelegationKey("del_other_turn"),
			Value: records.DelegationRecord{
				DelegationRef:           "del_other_turn",
				Kind:                    records.DelegationKindDelegate,
				DelegatorConversationID: "main",
				DelegatorTurnID:         "turn_2",
				TargetConversationID:    "child_3",
				Status:                  records.DelegationStatusQueued,
				CreatedAt:               "2026-12-01T00:00:03.000Z",
			},
		},
		{
			ID: records.CompactionKey("main"),
			Value: map[string]any{
				"viewId":                 "v1",
				"conversationId":         "main",
				"branchId":               "b1",
				"coveredThroughSeq":      1,
				"coveredThroughMsgIndex": 0,
				"entries":                []any{},
			},
		},
		{
			ID: "call:c_second_in_batch",
			Value: map[string]any{
				"callRef":        "c_second_in_batch",
				"conversationId": "main",
				"name":           "search_tools",
				"status":         "succeeded",
				"evidence":       map[string]any{"value": map[string]any{"admitted": []any{"tool_z", "tool_a"}}},
			},
		},
		{
			ID: "call:c_third_in_batch",
			Value: map[string]any{
				"callRef":        "c_third_in_batch",
				"conversationId": "main",
				"name":           "search_tools",
				"status":         "succeeded",
				"evidence":       map[string]any{"value": map[string]any{"admitted": []any{"tool_m", "tool_a"}}},
			},
		},
		{
			ID: "call:c_discovery_only",
			Value: map[string]any{
				"callRef":        "c_discovery_only",
				"conversationId": "main",
				"name":           "search_tools",
				"status":         "succeeded",
				"receiptContent": `{"tools":[{"name":"tool_discovered"}]}`,
			},
		},
		{
			ID: "call:c_explicitly_empty",
			Value: map[string]any{
				"callRef":        "c_explicitly_empty",
				"conversationId": "main",
				"name":           "search_tools",
				"status":         "succeeded",
				"receiptContent": `{"tools":[{"name":"tool_discovered"}],"admitted":[]}`,
			},
		},
		{
			ID: "request:req_cal",
			Value: map[string]any{
				"requestRef":           "req_cal",
				"owner":                map[string]any{"conversationId": "main", "turnId": "turn_1"},
				"model":                "prov/m1",
				"modelBindingHash":     "mbh_1",
				"purpose":              "turn",
				"estimatedInputTokens": 500, // intentionally < 4096 to prove NO business threshold in L2!
				"announcedToolPool":    map[string]any{"tools": []any{"tool_z"}},
				"result": map[string]any{
					"text":   "ok",
					"blocks": []any{map[string]any{"type": "text", "text": "ok"}},
					"stop":   "stop",
				},
			},
		},
		{
			ID: "conv:main:msg:0",
			Value: map[string]any{
				"index":       0,
				"role":        "assistant",
				"content":     "ok",
				"blocks":      []any{map[string]any{"type": "text", "text": "ok"}},
				"responseRef": "req_cal",
				"createdAt":   "2026-12-01T00:00:04.000Z",
			},
		},
		{ID: "node:n2", Value: map[string]any{"nodeId": "n2", "parent": "n1", "seq": 2, "depth": 2}},
		{ID: "branch:b1", Value: map[string]any{"branchId": "b1", "head": "n2", "baseHead": "n1", "createdSeq": 1}},
		{ID: "current", Value: map[string]any{"branchId": "b1", "head": "n2"}},
	}); err != nil {
		t.Fatal(err)
	}

	// Seq 3: Attempt with actualInput = 5000 (ratio = 10.0 > 2.5 — proves NO 2.5 clamp in L2!)
	// plus tombstone del_other_turn.
	if _, err := j.Append([]Change{
		{
			ID: "attempt:req_cal:1",
			Value: map[string]any{
				"requestRef":     "req_cal",
				"number":         1,
				"conversationId": "main",
				"turnId":         "turn_1",
				"model":          "prov/m1",
				"purpose":        "turn",
				"status":         "succeeded",
				"usage":          map[string]any{"input": 5000, "output": 200},
				"finalFields":    []any{"input", "output"},
				"createdAt":      "2026-12-01T00:00:05.000Z",
			},
		},
		{ID: records.DelegationKey("del_other_turn"), Value: nil},
	}); err != nil {
		t.Fatal(err)
	}

	// Close & warm reopen to verify warm open restores everything with ZERO pread!
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j2, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_Q", IndexDir: idxDir})
	if err != nil {
		t.Fatal(err)
	}
	defer j2.Close()
	if !j2.WarmPrefixInstalled() {
		t.Fatal("expected warm prefix installed")
	}
	j2.ResetPreadCount()

	// 1. O(turn delegations) zero pread!
	dels, err := j2.LoadTurnDelegations("main", "turn_1")
	if err != nil {
		t.Fatalf("LoadTurnDelegations: %v", err)
	}
	if len(dels) != 2 || dels[0].DelegationRef != "del_a" || dels[1].DelegationRef != "del_b" {
		t.Fatalf("unexpected turn_1 delegations: %+v", dels)
	}
	// Tombstoned delegation in turn_2 is gone.
	dels2, err := j2.LoadTurnDelegations("main", "turn_2")
	if err != nil || len(dels2) != 0 {
		t.Fatalf("expected 0 delegations for turn_2 after tombstone, got %+v err=%v", dels2, err)
	}
	if j2.PreadCount() != 0 {
		t.Fatalf("LoadTurnDelegations MUST execute 0 preads, got %d", j2.PreadCount())
	}

	// 2. Pure storage calibration sample (NO 4096 floor, NO 2.5 clamp!).
	sample, ok := j2.LatestConfirmedTurnAttemptSample("b1", "main", "prov/m1", "mbh_1")
	if !ok {
		t.Fatal("expected pure calibration sample even with rawEst=500 (<4096) and ratio=10.0 (>2.5)")
	}
	if sample.RequestCommitSeq != 2 || sample.AttemptNumber != 1 || sample.ActualInput != 5000 || sample.RawEst != 500 {
		t.Fatalf("unexpected calibration sample: %+v", sample)
	}
	if _, ok := j2.LatestConfirmedTurnAttemptSample("b1", "main", "other/model", "mbh_1"); ok {
		t.Fatal("model filter should reject mismatching model")
	}
	if _, ok := j2.LatestConfirmedTurnAttemptSample("b1", "main", "prov/m1", "wrong_hash"); ok {
		t.Fatal("modelBindingHash filter should reject mismatching hash")
	}
	if got := j2.ActiveCompactionCommitSeq("b1", "main"); got != 2 {
		t.Fatalf("ActiveCompactionCommitSeq=%d, want 2", got)
	}

	// 3. Physical-order DeriveAdmittedDeferredOrder (repeated 20 times to confirm zero map-order nondeterminism).
	allowed := map[string]struct{}{"tool_z": {}, "tool_a": {}, "tool_m": {}, "tool_discovered": {}}
	wantOrder := []string{"tool_z", "tool_a", "tool_m"}
	for range 20 {
		gotOrder := j2.DeriveAdmittedDeferredOrder("main", allowed)
		if !slices.Equal(gotOrder, wantOrder) {
			t.Fatalf("DeriveAdmittedDeferredOrder=%v, want %v", gotOrder, wantOrder)
		}
	}

	// 4. Usage projection & latest attempt status & summary (still 0 preads!).
	if st, ok := j2.LatestAttemptStatus("attempt:req_cal:1"); !ok || st != "succeeded" {
		t.Fatalf("LatestAttemptStatus=(%q, %v), want (succeeded, true)", st, ok)
	}
	report, err := j2.ProjectUsage(records.UsageQuery{})
	if err != nil {
		t.Fatalf("ProjectUsage: %v", err)
	}
	if report.Totals.Attempts != 1 || report.Totals.Tokens.Total == nil || *report.Totals.Tokens.Total != 5200 {
		t.Fatalf("unexpected usage report: %+v", report.Totals)
	}
	summary := j2.ComputeSummary()
	if summary.RootProfileID != "p_root" || summary.ConversationMessageCounts["main"] != 1 || summary.ActiveBranchID != "b1" {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	if j2.PreadCount() != 0 {
		t.Fatalf("expected 0 preads across all indexed queries, got %d", j2.PreadCount())
	}

	// 5. FindLastCommittedTurnAnnouncedPoolJSON (1 shallow pread).
	pool, err := j2.FindLastCommittedTurnAnnouncedPoolJSON("main")
	if err != nil || pool == nil {
		t.Fatalf("FindLastCommittedTurnAnnouncedPoolJSON: pool=%v err=%v", pool, err)
	}
	if j2.PreadCount() != 1 {
		t.Fatalf("expected 1 shallow pread for announcedToolPool, got %d", j2.PreadCount())
	}

	// 6. Rewind branch switch rebuilds calibrationSlots, activeCompactionCommitSeq, and activeDelegationsByTurn.
	if _, err := j2.Append([]Change{
		{ID: records.CompactionKey("main"), Value: nil},
		{ID: records.DelegationKey("del_a"), Value: nil},
		{ID: records.DelegationKey("del_b"), Value: nil},
		{ID: "node:n3", Value: map[string]any{"nodeId": "n3", "parent": "n1", "seq": 4, "depth": 2, "kind": "rewind"}},
		{ID: "branch:b1", Value: map[string]any{"branchId": "b1", "head": "n2", "baseHead": "n1", "createdSeq": 1, "frozen": true}},
		{ID: "branch:b2", Value: map[string]any{"branchId": "b2", "head": "n3", "baseHead": "n1", "createdSeq": 4}},
		{ID: "current", Value: map[string]any{"branchId": "b2", "head": "n3"}},
	}); err != nil {
		t.Fatal(err)
	}
	if got := j2.ActiveCompactionCommitSeq("b2", "main"); got != 0 {
		t.Fatalf("expected ActiveCompactionCommitSeq=0 after rewind, got %d", got)
	}
	if _, ok := j2.LatestConfirmedTurnAttemptSample("b2", "main", "", ""); ok {
		t.Fatal("expected no calibration sample on rewound branch b2")
	}
	if delsAfter, _ := j2.LoadTurnDelegations("main", "turn_1"); len(delsAfter) != 0 {
		t.Fatalf("expected 0 delegations after rewind, got %+v", delsAfter)
	}
}

// ==================== 5. ForkJournal Tests ====================

func TestForkJournalHeadHistoricalPointAndArtifactVerification(t *testing.T) {
	base := t.TempDir()
	layout, err := ValidateAndResolveStorage(base, StorageOptions{Layout: LayoutPerSessionDir})
	if err != nil {
		t.Fatal(err)
	}
	srcPaths, err := layout.SessionPathsFor("SRC_1")
	if err != nil {
		t.Fatal(err)
	}

	// Seed referenced continuation artifact + an unreferenced orphan artifact.
	contPayload := []byte("full tool output continuation text")
	contHash, err := WriteVerifiedArtifact(srcPaths.ArtifactsDir, ".json", contPayload)
	if err != nil {
		t.Fatal(err)
	}
	orphanHash, err := WriteVerifiedArtifact(srcPaths.ArtifactsDir, ".json", []byte("unused orphan artifact"))
	if err != nil {
		t.Fatal(err)
	}

	j, err := OpenJournal(srcPaths.JournalPath, JournalOpenOptions{
		SessionID:    "SRC_1",
		ArtifactsDir: srcPaths.ArtifactsDir,
		IndexDir:     srcPaths.IndexDir,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Seq 1: Initial quiescent safe point pt1.
	if _, err := j.Append([]Change{
		{
			ID: records.SessionMetaKey,
			Value: map[string]any{
				"sessionId":                "SRC_1",
				"schemaVersion":            records.SessionSchemaVersion,
				"rootConversationId":       "main",
				"rootProfileId":            "p_root",
				"foregroundConversationId": "main",
				"metadata":                 map[string]any{"origin": "source-session"},
				"limitOverrides":           map[string]any{"maxSteps": 42},
				"createdAt":                "2026-12-01T00:00:00.000Z",
			},
		},
		{
			ID: records.ConversationKey("main"),
			Value: map[string]any{
				"conversationId": "main",
				"parentId":       nil,
				"profileKey":     "p_root",
				"lifecycle":      "idle",
				"activeBranchId": "b1",
				"activeBinding":  map[string]any{"model": "prov/m1"},
				"stagedEvents":   []any{},
				"metadata":       map[string]any{"convTag": "keep-main-meta"},
				"createdAt":      "2026-12-01T00:00:00.000Z",
			},
		},
		{ID: records.BindingKey, Value: map[string]any{"boundHash": "h_rebound", "availableHash": "h_rebound", "boundAt": "2026-12-01T00:00:00.000Z"}},
		{ID: "node:n1", Value: map[string]any{"nodeId": "n1", "parent": nil, "seq": 1, "depth": 1}},
		{ID: "point:pt1", Value: map[string]any{"pointId": "pt1", "nodeId": "n1", "kind": "session-start"}},
		{ID: "branch:b1", Value: map[string]any{"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 1}},
		{ID: "current", Value: map[string]any{"branchId": "b1", "head": "n1"}},
	}); err != nil {
		t.Fatal(err)
	}

	// Seq 2: Sideband request referencing snapshotSeq=1 + call with continuation.digest.
	if _, err := j.Append([]Change{
		{
			ID: "request:r_sb",
			Value: map[string]any{
				"requestRef": "r_sb",
				"owner":      map[string]any{"conversationId": "main", "snapshotSeq": 1, "branchId": "b1"},
				"model":      "prov/m1",
				"purpose":    "sideband",
			},
		},
		{
			ID: "call:c1",
			Value: map[string]any{
				"callRef":        "c1",
				"conversationId": "main",
				"name":           "big_tool",
				"status":         "succeeded",
				"continuation": map[string]any{
					"p1":     "p1." + contHash,
					"kind":   "evidence",
					"digest": contHash,
					"bytes":  len(contPayload),
				},
			},
		},
		{ID: "node:n2", Value: map[string]any{"nodeId": "n2", "parent": "n1", "seq": 2, "depth": 2}},
		{ID: "point:pt2", Value: map[string]any{"pointId": "pt2", "nodeId": "n2", "kind": "quiescent-turn"}},
		{ID: "branch:b1", Value: map[string]any{"branchId": "b1", "head": "n2", "baseHead": "n1", "createdSeq": 1}},
		{ID: "current", Value: map[string]any{"branchId": "b1", "head": "n2"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// 1. Head fork with custom session metadata: overrides ONLY session:meta.metadata, preserves
	//    conversation:main.metadata, limitOverrides, binding, remaps snapshotSeq, copies ONLY contHash!
	newMeta := map[string]any{"origin": "forked-session"}
	forkRes, err := ForkJournal(ForkJournalOptions{
		Layout:          layout,
		SourceSessionID: "SRC_1",
		DestSessionID:   "DST_HEAD",
		Metadata:        &newMeta,
	})
	if err != nil {
		t.Fatalf("ForkJournal head: %v", err)
	}
	if !slices.Contains(forkRes.CopiedArtifacts, contHash+".json") {
		t.Fatalf("expected contHash copied, got %v", forkRes.CopiedArtifacts)
	}
	if slices.Contains(forkRes.CopiedArtifacts, orphanHash+".json") {
		t.Fatalf("orphan unreferenced artifact MUST NOT be copied: %v", forkRes.CopiedArtifacts)
	}
	if _, err := ReadVerifiedArtifact(forkRes.DestPaths.ArtifactsDir, contHash, ".json"); err != nil {
		t.Fatalf("forked artifact unreadable/unverified: %v", err)
	}

	// Verify forked journal contents cleanly.
	jDst, err := OpenPinnedReadOnly(forkRes.DestPaths.JournalPath, JournalOpenOptions{
		SessionID:    "DST_HEAD",
		ArtifactsDir: forkRes.DestPaths.ArtifactsDir,
		IndexDir:     forkRes.DestPaths.IndexDir,
	})
	if err != nil {
		t.Fatalf("open forked journal: %v", err)
	}
	defer jDst.Close()

	dstMeta := jDst.WorkingSet()[records.SessionMetaKey].(map[string]any)
	if dstMeta["sessionId"] != "DST_HEAD" {
		t.Fatalf("unexpected forked sessionId: %v", dstMeta["sessionId"])
	}
	if dstMeta["metadata"].(map[string]any)["origin"] != "forked-session" {
		t.Fatalf("expected session:meta.metadata overridden, got %v", dstMeta["metadata"])
	}
	if lim := dstMeta["limitOverrides"].(map[string]any); lim["maxSteps"] != json.Number("42") {
		t.Fatalf("expected limitOverrides preserved, got %v", lim)
	}
	dstMain := jDst.WorkingSet()[records.ConversationKey("main")].(map[string]any)
	if dstMain["metadata"].(map[string]any)["convTag"] != "keep-main-meta" {
		t.Fatalf("conversation:main.metadata MUST NOT be overwritten, got %v", dstMain["metadata"])
	}
	if dstMain["activeBranchId"] != forkRes.BranchID {
		t.Fatalf("expected activeBranchId=%q, got %v", forkRes.BranchID, dstMain["activeBranchId"])
	}
	dstBinding := jDst.WorkingSet()[records.BindingKey].(map[string]any)
	if dstBinding["boundHash"] != "h_rebound" {
		t.Fatalf("expected binding preserved, got %v", dstBinding)
	}
	reqVal, err := jDst.GetRecord("request:r_sb")
	if err != nil || reqVal == nil {
		t.Fatalf("GetRecord request:r_sb: %v", err)
	}
	reqOwner := reqVal.(map[string]any)["owner"].(map[string]any)
	if ss, ok := util.ParseSafeNonNegInt(reqOwner["snapshotSeq"]); !ok || ss != 1 {
		t.Fatalf("expected remapped snapshotSeq=1, got %v", reqOwner["snapshotSeq"])
	}
	if reqOwner["branchId"] != forkRes.BranchID {
		t.Fatalf("expected remapped owner.branchId=%q, got %v", forkRes.BranchID, reqOwner["branchId"])
	}

	// 2. Make source ACTIVE and append a torn tail:
	//    - Head fork MUST fail with 409 session-busy.
	//    - Historical pointID="pt1" fork MUST SUCCEED via OpenPinnedReadOnly with zero side effects!
	jSrcActive, err := OpenJournal(srcPaths.JournalPath, JournalOpenOptions{
		SessionID:    "SRC_1",
		ArtifactsDir: srcPaths.ArtifactsDir,
		IndexDir:     srcPaths.IndexDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jSrcActive.Append([]Change{{
		ID: records.ConversationKey("main"),
		Value: map[string]any{
			"conversationId": "main",
			"parentId":       nil,
			"profileKey":     "p_root",
			"lifecycle":      "active",
			"activeBranchId": "b1",
			"activeBinding":  map[string]any{"model": "prov/m1"},
			"stagedEvents":   []any{},
			"createdAt":      "2026-12-01T00:00:00.000Z",
		},
	}}); err != nil {
		t.Fatal(err)
	}
	_ = jSrcActive.CloseWithoutPublish()

	// Append torn tail to active source.
	af, _ := os.OpenFile(srcPaths.JournalPath, os.O_APPEND|os.O_WRONLY, 0o644)
	_, _ = af.Write([]byte(`{"version":1,"seq":4,"changes":[{"id":"partial`))
	_ = af.Close()
	activeSrcSizeBefore, _ := os.Stat(srcPaths.JournalPath)

	_, err = ForkJournal(ForkJournalOptions{
		Layout:          layout,
		SourceSessionID: "SRC_1",
		DestSessionID:   "DST_BUSY",
	})
	assertServiceError(t, err, "session-busy", 409)

	histRes, err := ForkJournal(ForkJournalOptions{
		Layout:          layout,
		SourceSessionID: "SRC_1",
		DestSessionID:   "DST_PT1",
		PointID:         "pt1",
		LiveBusy:        true, // live active source is allowed when PointID is specified!
	})
	if err != nil {
		t.Fatalf("historical PointID fork on active source failed: %v", err)
	}
	if histRes.CommitSeq != 1 {
		t.Fatalf("expected historical fork CommitSeq=1, got %d", histRes.CommitSeq)
	}
	activeSrcSizeAfter, _ := os.Stat(srcPaths.JournalPath)
	if activeSrcSizeAfter.Size() != activeSrcSizeBefore.Size() {
		t.Fatal("historical fork must not mutate active source journal!")
	}

	// 3. Missing required continuation.digest+".json" artifact -> 503 artifact-unavailable + zero dest residue!
	_ = os.Remove(filepath.Join(srcPaths.ArtifactsDir, contHash+".json"))
	_, err = ForkJournal(ForkJournalOptions{
		Layout:          layout,
		SourceSessionID: "SRC_1",
		DestSessionID:   "DST_MISSING_ART",
		PointID:         "pt2",
	})
	assertServiceError(t, err, "artifact-unavailable", 503)
	missingDestPaths, _ := layout.SessionPathsFor("DST_MISSING_ART")
	if _, statErr := os.Stat(missingDestPaths.SessionDir); !stderrors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("failed fork left behind destination dir %q", missingDestPaths.SessionDir)
	}

	// 4. Flat layout head fork with empty metadata map clears session:meta.metadata,
	//    preserves conversation:main.metadata AND standalone rebind binding!
	flatBase := t.TempDir()
	flatLayout, err := ValidateAndResolveStorage(flatBase, StorageOptions{Layout: LayoutFlat})
	if err != nil {
		t.Fatal(err)
	}
	flatSrc, err := flatLayout.SessionPathsFor("FLAT_SRC")
	if err != nil {
		t.Fatal(err)
	}
	jf, err := OpenJournal(flatSrc.JournalPath, JournalOpenOptions{
		SessionID:    "FLAT_SRC",
		ArtifactsDir: flatSrc.ArtifactsDir,
		IndexDir:     flatSrc.IndexDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := jf.Append([]Change{
		{
			ID: records.SessionMetaKey,
			Value: map[string]any{
				"sessionId":                "FLAT_SRC",
				"schemaVersion":            records.SessionSchemaVersion,
				"rootConversationId":       "main",
				"foregroundConversationId": "main",
				"metadata":                 map[string]any{"old": true},
				"createdAt":                "2026-12-01T00:00:00.000Z",
			},
		},
		{
			ID: records.ConversationKey("main"),
			Value: map[string]any{
				"conversationId": "main",
				"parentId":       nil,
				"profileKey":     "p_root",
				"lifecycle":      "idle",
				"activeBranchId": "b1",
				"stagedEvents":   []any{},
				"metadata":       map[string]any{"stay": "yes"},
				"createdAt":      "2026-12-01T00:00:00.000Z",
			},
		},
		{ID: records.BindingKey, Value: map[string]any{"boundHash": "h_initial", "availableHash": "h_initial", "boundAt": "2026-12-01T00:00:00.000Z"}},
		{ID: "node:n1", Value: map[string]any{"nodeId": "n1", "parent": nil, "seq": 1, "depth": 1}},
		{ID: "branch:b1", Value: map[string]any{"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 1}},
		{ID: "current", Value: map[string]any{"branchId": "b1", "head": "n1"}},
	}); err != nil {
		t.Fatal(err)
	}
	// Standalone rebind commit (no node:*) updating binding to h_rebound_v2.
	if _, err := jf.Append([]Change{
		{ID: records.BindingKey, Value: map[string]any{"boundHash": "h_rebound_v2", "availableHash": "h_rebound_v2", "boundAt": "2026-12-01T00:00:05.000Z"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := jf.Close(); err != nil {
		t.Fatal(err)
	}

	emptyMeta := map[string]any{}
	flatRes, err := ForkJournal(ForkJournalOptions{
		Layout:          flatLayout,
		SourceSessionID: "FLAT_SRC",
		DestSessionID:   "FLAT_DST",
		Metadata:        &emptyMeta,
	})
	if err != nil {
		t.Fatalf("flat ForkJournal: %v", err)
	}
	jfDst, err := OpenPinnedReadOnly(flatRes.DestPaths.JournalPath, JournalOpenOptions{
		SessionID:    "FLAT_DST",
		ArtifactsDir: flatRes.DestPaths.ArtifactsDir,
		IndexDir:     flatRes.DestPaths.IndexDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer jfDst.Close()

	flatMeta := jfDst.WorkingSet()[records.SessionMetaKey].(map[string]any)
	if _, hasMeta := flatMeta["metadata"]; hasMeta {
		t.Fatalf("expected empty Metadata override to clear session:meta.metadata, got %v", flatMeta["metadata"])
	}
	flatMain := jfDst.WorkingSet()[records.ConversationKey("main")].(map[string]any)
	if flatMain["metadata"].(map[string]any)["stay"] != "yes" {
		t.Fatalf("expected conversation:main.metadata untouched, got %v", flatMain["metadata"])
	}
	flatBind := jfDst.WorkingSet()[records.BindingKey].(map[string]any)
	if flatBind["boundHash"] != "h_rebound_v2" {
		t.Fatalf("expected standalone rebind binding preserved, got %v", flatBind)
	}
}

func TestP1_1_RemoveEmptyDirOnlyNeverUnlinksRegularFileOrSymlink(t *testing.T) {
	dir := t.TempDir()

	// 1. Regular file must NEVER be unlinked.
	regFile := filepath.Join(dir, "foo.jsonl")
	if err := os.WriteFile(regFile, []byte("keep-me\n"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := RemoveEmptyDirOnly(regFile); err == nil {
		t.Fatalf("RemoveEmptyDirOnly on regular file succeeded; must fail without unlinking")
	}
	raw, err := os.ReadFile(regFile)
	if err != nil || string(raw) != "keep-me\n" {
		t.Fatalf("regular file was damaged/removed: data=%q err=%v", string(raw), err)
	}

	// 2. Non-empty directory must NEVER be removed.
	nonEmptyDir := filepath.Join(dir, "nonempty")
	if err := os.MkdirAll(nonEmptyDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(nonEmptyDir, "child.txt"), []byte("x"), 0o644); err != nil {
		t.Fatalf("WriteFile child: %v", err)
	}
	if err := RemoveEmptyDirOnly(nonEmptyDir); err == nil {
		t.Fatalf("RemoveEmptyDirOnly on non-empty dir succeeded; must fail")
	}

	// 3. Symlink to an empty directory must NEVER be unlinked.
	targetDir := filepath.Join(dir, "real-empty")
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		t.Fatalf("MkdirAll target: %v", err)
	}
	linkPath := filepath.Join(dir, "link-to-empty")
	if err := os.Symlink(targetDir, linkPath); err == nil {
		if err := RemoveEmptyDirOnly(linkPath); err == nil {
			t.Fatalf("RemoveEmptyDirOnly on symlink succeeded; must fail without unlinking")
		}
		if _, err := os.Lstat(linkPath); err != nil {
			t.Fatalf("symlink was unexpectedly removed: %v", err)
		}
		if _, err := os.Stat(targetDir); err != nil {
			t.Fatalf("symlink target dir was unexpectedly removed: %v", err)
		}
	}

	// 4. Genuine empty directory IS removed cleanly.
	if err := RemoveEmptyDirOnly(targetDir); err != nil {
		t.Fatalf("RemoveEmptyDirOnly on empty dir failed: %v", err)
	}
	if _, err := os.Lstat(targetDir); !stderrors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected empty dir removed, got err=%v", err)
	}
}

func TestA_P1_2_ForkReconcilesLiveMaxSessionTokens(t *testing.T) {
	dataDir := t.TempDir()
	layout, err := ValidateAndResolveStorage(dataDir, StorageOptions{})
	if err != nil {
		t.Fatal(err)
	}

	makeBaseMeta := func(sid string) map[string]any {
		return map[string]any{
			"sessionId":                sid,
			"schemaVersion":            records.SessionSchemaVersion,
			"rootConversationId":       "main",
			"rootProfileId":            "p_root",
			"foregroundConversationId": "main",
			"createdAt":                "2026-12-01T00:00:00.000Z",
		}
	}
	makeMainConv := func() map[string]any {
		return map[string]any{
			"conversationId": "main",
			"parentId":       nil,
			"profileKey":     "p_root",
			"lifecycle":      "idle",
			"activeBranchId": "b1",
			"activeBinding":  map[string]any{"model": "prov/m1"},
			"stagedEvents":   []any{},
			"createdAt":      "2026-12-01T00:00:00.000Z",
		}
	}

	// Case A: n1 has maxSessionTokens=100; subsequent non-node commit explicitly clears maxSessionTokens=nil
	//         alongside limitOverrides. Head fork MUST preserve explicit nil; historical pt1 fork MUST keep 100.
	t.Run("explicit-nil-clear-and-historical-point", func(t *testing.T) {
		srcPaths, err := layout.SessionPathsFor("SRC_MAX_A")
		if err != nil {
			t.Fatal(err)
		}
		j, err := OpenJournal(srcPaths.JournalPath, JournalOpenOptions{
			SessionID:    "SRC_MAX_A",
			ArtifactsDir: srcPaths.ArtifactsDir,
			IndexDir:     srcPaths.IndexDir,
		})
		if err != nil {
			t.Fatal(err)
		}
		meta1 := makeBaseMeta("SRC_MAX_A")
		meta1["maxSessionTokens"] = 100
		if _, err := j.Append([]Change{
			{ID: records.SessionMetaKey, Value: meta1},
			{ID: records.ConversationKey("main"), Value: makeMainConv()},
			{ID: "node:n1", Value: map[string]any{"nodeId": "n1", "parent": nil, "seq": 1, "depth": 1}},
			{ID: "point:pt1", Value: map[string]any{"pointId": "pt1", "nodeId": "n1", "kind": "session-start"}},
			{ID: "branch:b1", Value: map[string]any{"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 1}},
			{ID: "current", Value: map[string]any{"branchId": "b1", "head": "n1"}},
		}); err != nil {
			t.Fatal(err)
		}
		// Non-node batch updates live session:meta clearing maxSessionTokens to explicit nil.
		meta2 := makeBaseMeta("SRC_MAX_A")
		meta2["limitOverrides"] = map[string]any{"maxSessionTokens": nil, "maxTurnSteps": 12}
		meta2["maxSessionTokens"] = nil
		if _, err := j.Append([]Change{
			{ID: records.SessionMetaKey, Value: meta2},
		}); err != nil {
			t.Fatal(err)
		}
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}

		// Head fork must reconcile BOTH limitOverrides AND explicit maxSessionTokens: nil.
		headRes, err := ForkJournal(ForkJournalOptions{
			Layout:          layout,
			SourceSessionID: "SRC_MAX_A",
			DestSessionID:   "DST_MAX_A_HEAD",
		})
		if err != nil {
			t.Fatalf("ForkJournal head: %v", err)
		}
		jHead, err := OpenPinnedReadOnly(headRes.DestPaths.JournalPath, JournalOpenOptions{
			SessionID:    "DST_MAX_A_HEAD",
			ArtifactsDir: headRes.DestPaths.ArtifactsDir,
			IndexDir:     headRes.DestPaths.IndexDir,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer jHead.Close()
		headMeta := jHead.WorkingSet()[records.SessionMetaKey].(map[string]any)
		val, hasMax := headMeta["maxSessionTokens"]
		if !hasMax || val != nil {
			t.Fatalf("head fork expected explicit maxSessionTokens=nil (present=true), got present=%v val=%#v", hasMax, val)
		}
		lo, ok := headMeta["limitOverrides"].(map[string]any)
		if !ok {
			t.Fatalf("head fork expected limitOverrides map, got %#v", headMeta["limitOverrides"])
		}
		loMax, hasLoMax := lo["maxSessionTokens"]
		if !hasLoMax || loMax != nil {
			t.Fatalf("head fork expected limitOverrides.maxSessionTokens=nil, got present=%v val=%#v", hasLoMax, loMax)
		}
		if n, ok := util.ParseSafeNonNegInt(lo["maxTurnSteps"]); !ok || n != 12 {
			t.Fatalf("head fork expected limitOverrides.maxTurnSteps=12, got %#v", lo["maxTurnSteps"])
		}

		// Historical point fork must preserve pt1's maxSessionTokens=100.
		ptRes, err := ForkJournal(ForkJournalOptions{
			Layout:          layout,
			SourceSessionID: "SRC_MAX_A",
			DestSessionID:   "DST_MAX_A_PT1",
			PointID:         "pt1",
		})
		if err != nil {
			t.Fatalf("ForkJournal pt1: %v", err)
		}
		jPt, err := OpenPinnedReadOnly(ptRes.DestPaths.JournalPath, JournalOpenOptions{
			SessionID:    "DST_MAX_A_PT1",
			ArtifactsDir: ptRes.DestPaths.ArtifactsDir,
			IndexDir:     ptRes.DestPaths.IndexDir,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer jPt.Close()
		ptMeta := jPt.WorkingSet()[records.SessionMetaKey].(map[string]any)
		if n, ok := util.ParseSafeNonNegInt(ptMeta["maxSessionTokens"]); !ok || n != 100 {
			t.Fatalf("pt1 fork expected maxSessionTokens=100, got %#v", ptMeta["maxSessionTokens"])
		}
	})

	// Case B: n1 has NO maxSessionTokens; live sets maxSessionTokens=nil with NO limitOverrides.
	t.Run("nil-from-absent-without-limitOverrides", func(t *testing.T) {
		srcPaths, err := layout.SessionPathsFor("SRC_MAX_B")
		if err != nil {
			t.Fatal(err)
		}
		j, err := OpenJournal(srcPaths.JournalPath, JournalOpenOptions{
			SessionID:    "SRC_MAX_B",
			ArtifactsDir: srcPaths.ArtifactsDir,
			IndexDir:     srcPaths.IndexDir,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := j.Append([]Change{
			{ID: records.SessionMetaKey, Value: makeBaseMeta("SRC_MAX_B")},
			{ID: records.ConversationKey("main"), Value: makeMainConv()},
			{ID: "node:n1", Value: map[string]any{"nodeId": "n1", "parent": nil, "seq": 1, "depth": 1}},
			{ID: "point:pt1", Value: map[string]any{"pointId": "pt1", "nodeId": "n1", "kind": "session-start"}},
			{ID: "branch:b1", Value: map[string]any{"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 1}},
			{ID: "current", Value: map[string]any{"branchId": "b1", "head": "n1"}},
		}); err != nil {
			t.Fatal(err)
		}
		meta2 := makeBaseMeta("SRC_MAX_B")
		meta2["maxSessionTokens"] = nil
		if _, err := j.Append([]Change{{ID: records.SessionMetaKey, Value: meta2}}); err != nil {
			t.Fatal(err)
		}
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}

		res, err := ForkJournal(ForkJournalOptions{
			Layout:          layout,
			SourceSessionID: "SRC_MAX_B",
			DestSessionID:   "DST_MAX_B",
		})
		if err != nil {
			t.Fatalf("ForkJournal: %v", err)
		}
		jDst, err := OpenPinnedReadOnly(res.DestPaths.JournalPath, JournalOpenOptions{
			SessionID:    "DST_MAX_B",
			ArtifactsDir: res.DestPaths.ArtifactsDir,
			IndexDir:     res.DestPaths.IndexDir,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer jDst.Close()
		dstMeta := jDst.WorkingSet()[records.SessionMetaKey].(map[string]any)
		val, hasMax := dstMeta["maxSessionTokens"]
		if !hasMax || val != nil {
			t.Fatalf("expected explicit maxSessionTokens=nil preserved even when absent on n1, got present=%v val=%#v", hasMax, val)
		}
	})

	// Case C: n1 has maxSessionTokens=100; live deletes top-level maxSessionTokens and updates limitOverrides.
	t.Run("deleted-top-level-maxSessionTokens-reconciled", func(t *testing.T) {
		srcPaths, err := layout.SessionPathsFor("SRC_MAX_C")
		if err != nil {
			t.Fatal(err)
		}
		j, err := OpenJournal(srcPaths.JournalPath, JournalOpenOptions{
			SessionID:    "SRC_MAX_C",
			ArtifactsDir: srcPaths.ArtifactsDir,
			IndexDir:     srcPaths.IndexDir,
		})
		if err != nil {
			t.Fatal(err)
		}
		meta1 := makeBaseMeta("SRC_MAX_C")
		meta1["maxSessionTokens"] = 100
		if _, err := j.Append([]Change{
			{ID: records.SessionMetaKey, Value: meta1},
			{ID: records.ConversationKey("main"), Value: makeMainConv()},
			{ID: "node:n1", Value: map[string]any{"nodeId": "n1", "parent": nil, "seq": 1, "depth": 1}},
			{ID: "point:pt1", Value: map[string]any{"pointId": "pt1", "nodeId": "n1", "kind": "session-start"}},
			{ID: "branch:b1", Value: map[string]any{"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 1}},
			{ID: "current", Value: map[string]any{"branchId": "b1", "head": "n1"}},
		}); err != nil {
			t.Fatal(err)
		}
		meta2 := makeBaseMeta("SRC_MAX_C")
		meta2["limitOverrides"] = map[string]any{"maxSessionTokens": 777}
		if _, err := j.Append([]Change{{ID: records.SessionMetaKey, Value: meta2}}); err != nil {
			t.Fatal(err)
		}
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}

		res, err := ForkJournal(ForkJournalOptions{
			Layout:          layout,
			SourceSessionID: "SRC_MAX_C",
			DestSessionID:   "DST_MAX_C",
		})
		if err != nil {
			t.Fatalf("ForkJournal: %v", err)
		}
		jDst, err := OpenPinnedReadOnly(res.DestPaths.JournalPath, JournalOpenOptions{
			SessionID:    "DST_MAX_C",
			ArtifactsDir: res.DestPaths.ArtifactsDir,
			IndexDir:     res.DestPaths.IndexDir,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer jDst.Close()
		dstMeta := jDst.WorkingSet()[records.SessionMetaKey].(map[string]any)
		if _, hasMax := dstMeta["maxSessionTokens"]; hasMax {
			t.Fatalf("stale top-level maxSessionTokens MUST be deleted when absent in live meta, got %#v", dstMeta["maxSessionTokens"])
		}
		lo := dstMeta["limitOverrides"].(map[string]any)
		if n, ok := util.ParseSafeNonNegInt(lo["maxSessionTokens"]); !ok || n != 777 {
			t.Fatalf("expected limitOverrides.maxSessionTokens=777, got %#v", lo["maxSessionTokens"])
		}
	})
}

func TestA_P1_4_TailRepairExactMaxRecordBytesTruncatesCleanly(t *testing.T) {
	// Helper to build a valid JSONL payload (without trailing '\n') of exact length targetLen.
	buildExactLenLine := func(t *testing.T, seq uint64, targetLen int) []byte {
		t.Helper()
		prefix := fmt.Sprintf(`{"version":1,"seq":%d,"changes":[{"id":"pad","value":"`, seq)
		suffix := `"}]}`
		padLen := targetLen - len(prefix) - len(suffix)
		if padLen < 0 {
			t.Fatalf("targetLen %d too small for seq %d", targetLen, seq)
		}
		line := make([]byte, targetLen)
		copy(line, prefix)
		for i := len(prefix); i < len(prefix)+padLen; i++ {
			line[i] = 'a'
		}
		copy(line[len(prefix)+padLen:], suffix)
		if len(line) != targetLen {
			t.Fatalf("line len = %d, want %d", len(line), targetLen)
		}
		if _, err := decodeLine(line, seq); err != nil {
			t.Fatalf("constructed line must be valid JSONL: %v", err)
		}
		return line
	}

	// 1. Exact MaxRecordBytes unterminated tail MUST be truncated (NOT repaired by appending '\n'
	//    into a MaxRecordBytes+1 line that would brick subsequent opens with 503 corrupt-session).
	t.Run("exact-MaxRecordBytes-tail-truncated", func(t *testing.T) {
		dir := t.TempDir()
		jPath := filepath.Join(dir, "journal.jsonl")
		j, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_TAIL_EXACT"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := j.Append([]Change{{
			ID: records.SessionMetaKey,
			Value: map[string]any{
				"sessionId":          "S_TAIL_EXACT",
				"schemaVersion":      records.SessionSchemaVersion,
				"rootConversationId": "main",
				"rootProfileId":      "p_root",
			},
		}}); err != nil {
			t.Fatal(err)
		}
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}
		origInfo, err := os.Stat(jPath)
		if err != nil {
			t.Fatal(err)
		}
		origSize := origInfo.Size()

		// Append exact MaxRecordBytes unterminated valid JSON line (seq 2).
		tail := buildExactLenLine(t, 2, MaxRecordBytes)
		f, err := os.OpenFile(jPath, os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(tail); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		// OpenJournal MUST truncate the MaxRecordBytes tail cleanly back to seq 1.
		j2, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_TAIL_EXACT"})
		if err != nil {
			t.Fatalf("OpenJournal on exact MaxRecordBytes tail failed: %v", err)
		}
		if j2.Seq() != 1 {
			_ = j2.Close()
			t.Fatalf("Seq after truncating exact-MaxRecordBytes tail = %d, want 1", j2.Seq())
		}
		if err := j2.Close(); err != nil {
			t.Fatal(err)
		}
		afterInfo, err := os.Stat(jPath)
		if err != nil {
			t.Fatal(err)
		}
		if afterInfo.Size() != origSize {
			t.Fatalf("file size after truncation = %d, want %d", afterInfo.Size(), origSize)
		}

		// Subsequent reopen MUST succeed cleanly (NOT 503 corrupt-session).
		j3, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_TAIL_EXACT"})
		if err != nil {
			t.Fatalf("subsequent OpenJournal bricked after tail truncation: %v", err)
		}
		if j3.Seq() != 1 {
			_ = j3.Close()
			t.Fatalf("Seq on reopen = %d, want 1", j3.Seq())
		}
		if err := j3.Close(); err != nil {
			t.Fatal(err)
		}
	})

	// 2. Positive boundary: MaxRecordBytes-1 unterminated valid JSON line IS repaired by appending '\n'
	//    (total 1_048_576 bytes including '\n') and subsequent reopen succeeds with Seq == 2.
	t.Run("MaxRecordBytes-minus-1-tail-repaired", func(t *testing.T) {
		dir := t.TempDir()
		jPath := filepath.Join(dir, "journal.jsonl")
		j, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_TAIL_FIT"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := j.Append([]Change{{
			ID: records.SessionMetaKey,
			Value: map[string]any{
				"sessionId":          "S_TAIL_FIT",
				"schemaVersion":      records.SessionSchemaVersion,
				"rootConversationId": "main",
				"rootProfileId":      "p_root",
			},
		}}); err != nil {
			t.Fatal(err)
		}
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}

		tail := buildExactLenLine(t, 2, MaxRecordBytes-1)
		f, err := os.OpenFile(jPath, os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(tail); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		j2, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_TAIL_FIT"})
		if err != nil {
			t.Fatalf("OpenJournal on MaxRecordBytes-1 tail failed: %v", err)
		}
		if j2.Seq() != 2 {
			_ = j2.Close()
			t.Fatalf("Seq after repairing MaxRecordBytes-1 tail = %d, want 2", j2.Seq())
		}
		if err := j2.Close(); err != nil {
			t.Fatal(err)
		}

		j3, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_TAIL_FIT"})
		if err != nil {
			t.Fatalf("reopen after MaxRecordBytes-1 repair failed: %v", err)
		}
		if j3.Seq() != 2 {
			_ = j3.Close()
			t.Fatalf("Seq on reopen = %d, want 2", j3.Seq())
		}
		if err := j3.Close(); err != nil {
			t.Fatal(err)
		}
	})

	// 3. Single-line torn file (completeOffset == 0) of exact MaxRecordBytes is truncated to 0 bytes cleanly.
	t.Run("single-line-exact-MaxRecordBytes-truncated", func(t *testing.T) {
		dir := t.TempDir()
		jPath := filepath.Join(dir, "journal.jsonl")
		tail := buildExactLenLine(t, 1, MaxRecordBytes)
		if err := os.WriteFile(jPath, tail, 0o644); err != nil {
			t.Fatal(err)
		}
		j, err := OpenJournal(jPath, JournalOpenOptions{SessionID: "S_SINGLE_EXACT"})
		if err != nil {
			t.Fatalf("OpenJournal on single-line exact MaxRecordBytes failed: %v", err)
		}
		if j.Seq() != 0 {
			_ = j.Close()
			t.Fatalf("Seq = %d, want 0", j.Seq())
		}
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(jPath)
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() != 0 {
			t.Fatalf("file size = %d, want 0", info.Size())
		}
	})
}

func TestA_P2_5_RemoveDirUnderLockSymlinkFallbackPreservesLiveLock(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX read-only parent dir EACCES fallback test")
	}
	if os.Geteuid() == 0 {
		t.Skip("root bypasses 0555 directory permissions")
	}

	root := t.TempDir()
	realParent := filepath.Join(root, "real-parent")
	realSub := filepath.Join(realParent, "session-dir")
	if err := os.MkdirAll(realSub, 0o755); err != nil {
		t.Fatal(err)
	}
	linkParent := filepath.Join(root, "link-parent")
	if err := os.Symlink(realParent, linkParent); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	// Access the session dir strictly through the symlinked parent (just like /tmp -> /private/tmp on macOS).
	aliasedDir := filepath.Join(linkParent, "session-dir")

	lock, err := AcquireLock(aliasedDir, DefaultLockFile, LockScopeSession, "s_sym", true)
	if err != nil {
		t.Fatalf("AcquireLock: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(realParent, 0o755)
		_ = lock.Release()
	})

	dataFile := filepath.Join(aliasedDir, "journal.jsonl")
	if err := os.WriteFile(dataFile, []byte("data\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	lockBefore, err := os.Stat(lock.LockPath())
	if err != nil {
		t.Fatalf("Stat live lock before RemoveDirUnderLock: %v", err)
	}

	// Make realParent read-only so os.Rename(aliasedDir, staging) fails with EACCES and forces the fallback path.
	if err := os.Chmod(realParent, 0o555); err != nil {
		t.Fatal(err)
	}
	if err := RemoveDirUnderLock(aliasedDir, lock); err != nil {
		t.Fatalf("RemoveDirUnderLock fallback returned error: %v", err)
	}
	// Restore write bit so assertions and cleanup run cleanly.
	if err := os.Chmod(realParent, 0o755); err != nil {
		t.Fatal(err)
	}

	// Data file MUST have been removed, while the live .lock file MUST NEVER have been unlinked!
	if _, err := os.Stat(dataFile); !stderrors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected dataFile removed in fallback path, got err=%v", err)
	}
	lockAfter, err := os.Stat(lock.LockPath())
	if err != nil {
		t.Fatalf("live .lock file was unlinked during symlinked fallback removal: %v", err)
	}
	if !os.SameFile(lockBefore, lockAfter) {
		t.Fatalf("live .lock inode changed during fallback removal")
	}
}

func TestA_P2_9_OpenReadOnlySharedExported(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sample.jsonl")
	if err := os.WriteFile(path, []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	f, err := OpenReadOnlyShared(path)
	if err != nil {
		t.Fatalf("OpenReadOnlyShared: %v", err)
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil || string(data) != "hello\n" {
		t.Fatalf("unexpected read from OpenReadOnlyShared: %q err=%v", string(data), err)
	}

	if _, err := OpenReadOnlyShared(filepath.Join(dir, "missing.jsonl")); !stderrors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected os.ErrNotExist for missing file, got %v", err)
	}
}
