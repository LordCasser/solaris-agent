package server

import (
	"bytes"
	"cmp"
	"context"
	stderrors "errors"
	"io"
	"maps"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/observation"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/session"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const tailScanChunkBytes = 64 * 1024

var billionBigInt = big.NewInt(1_000_000_000)

// ==================== Service Inspection Methods ====================

// IsClosed reports whether AgentServer.Close has begun or completed.
// Always works safely, including after Close.
func (s *AgentServer) IsClosed() bool {
	s.lifecycleMu.Lock()
	closed := s.lc.closed
	s.lifecycleMu.Unlock()
	return closed
}

// DataDir returns the configured data directory path.
func (s *AgentServer) DataDir() string {
	return s.layout.DataDir
}

// Storage returns an isolated copy of the resolved StorageOptions.
func (s *AgentServer) Storage() storage.StorageOptions {
	cp := s.storageOpts
	if s.storageOpts.SessionsDir != nil {
		cp.SessionsDir = storage.StringPtr(*s.storageOpts.SessionsDir)
	}
	return cp
}

// Generation returns the current monotonic HostSurfaceSnapshot generation.
func (s *AgentServer) Generation() uint64 {
	return s.surfaceSnapshot().Generation
}

// ModelDefaults returns an O(1) generation-cached, zero-secret, mutation-isolated
// ModelDefaultsSnapshot. Returns `503 server-closed` after Close.
func (s *AgentServer) ModelDefaults() (*surface.ModelDefaultsSnapshot, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.surfaceSnapshot().ModelDefaults(), nil
}

// Profiles returns deep-cloned, mutation-isolated ProfileDefinitions sorted ascending by ASCII ID.
// Returns `503 server-closed` after Close.
func (s *AgentServer) Profiles() ([]*definitions.ProfileDefinition, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.surfaceSnapshot().CloneProfilesSorted(), nil
}

// Providers returns deep-cloned, mutation-isolated provider declarations sorted ascending by ASCII ID.
// Returns `503 server-closed` after Close.
func (s *AgentServer) Providers() ([]map[string]any, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.surfaceSnapshot().CloneProviders(), nil
}

// ListTools returns server-level registered tools sorted by ASCII (group, name),
// optionally filtered by filter. Filtering by Owner == ToolOwnerSystem returns an empty slice.
// Returns `503 server-closed` after Close.
func (s *AgentServer) ListTools(filter *surface.ToolListFilter) ([]surface.ServerToolEntry, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return surface.ServerListTools(s.surfaceSnapshot(), filter), nil
}

// ListSkills returns host-path-free SkillSummary entries sorted ascending by ASCII ID,
// optionally filtered by prefix (`400 invalid-skill-id` on invalid prefix).
// Returns `503 server-closed` after Close.
func (s *AgentServer) ListSkills(prefix string) ([]definitions.SkillSummary, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.surfaceSnapshot().ServerListSkills(prefix)
}

// ListSessions enumerates valid stored session IDs under sessionsRoot sorted ascending
// (supports both `per-session-dir` and `flat`). Returns `503 server-closed` after Close.
func (s *AgentServer) ListSessions() ([]string, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	entries, err := storage.ListSessionEntries(s.layout)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.SessionID)
	}
	return out, nil
}

func (s *AgentServer) acquireReadOnlyOp() (func(), error) {
	s.lifecycleMu.Lock()
	if s.lc.closed {
		s.lifecycleMu.Unlock()
		return nil, errors.NewService("server-closed", 503, "", nil)
	}
	s.lc.activeOps++
	s.lifecycleMu.Unlock()

	return func() {
		s.lifecycleMu.Lock()
		s.lc.activeOps--
		s.lifecycleMu.Unlock()
		s.lifecycleBroadcaster.Broadcast()
	}, nil
}

// ==================== 100% Lock-Free Disk Queries ====================

// InspectSession opens a 100% lock-free, point-in-time read-only SessionInspector pinned at
// the journal's last committed newline boundary:
//   - Acquires zero storage locks and performs zero disk writes;
//   - Guards APFS / case-insensitive FS aliases (`404 session-not-found`) and Schema v7 (`409 session-schema-unsupported`);
//   - Silently ignores partial unterminated trailing lines from concurrent live writers;
//   - Retries once on transient `GenerationMissing` inside `storage.OpenPinnedReadOnlyFile`.
func (s *AgentServer) InspectSession(ctx context.Context, sessionID string) (*session.SessionInspector, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, cancelledError(err)
	}
	paths, err := s.layout.SessionPathsFor(sessionID)
	if err != nil {
		return nil, err
	}
	releaseOp, err := s.acquireReadOnlyOp()
	if err != nil {
		return nil, err
	}
	defer releaseOp()

	f, err := storage.OpenReadOnlyShared(paths.JournalPath)
	if err != nil {
		if stderrors.Is(err, os.ErrNotExist) {
			return nil, errors.NewService("session-not-found", 404, "", map[string]any{
				"sessionId": sessionID,
			})
		}
		return nil, errors.NewService("storage-failed", 503, "", nil).WithCause(err)
	}

	lastNL, err := findLastNewline(f)
	if err != nil {
		_ = f.Close()
		return nil, errors.NewService("storage-failed", 503, "", nil).WithCause(err)
	}
	if lastNL == 0 {
		_ = f.Close()
		return nil, errors.NewService("corrupt-session", 503, "", nil)
	}

	// Bounded line-1 precheck on the SAME pinned fd (APFS case-alias 404 + Schema v7 409).
	if err := storage.VerifyReadOnlyMetaFromFile(f, lastNL, sessionID); err != nil {
		_ = f.Close()
		return nil, err
	}

	j, err := storage.OpenPinnedReadOnlyFile(
		paths.JournalPath,
		f,
		lastNL,
		storage.JournalOpenOptions{
			SessionID:    sessionID,
			ArtifactsDir: paths.ArtifactsDir,
			IndexDir:     paths.IndexDir,
			ReadOnly:     true,
		},
	)
	if err != nil {
		_ = f.Close()
		return nil, err
	}

	ws := j.WorkingSet()
	meta, ok := ws[records.SessionMetaKey].(map[string]any)
	if !ok || meta == nil {
		_ = j.CloseWithoutPublish()
		return nil, errors.NewService("corrupt-session", 503, "", nil)
	}
	if persistedSID, _ := meta["sessionId"].(string); persistedSID != sessionID {
		_ = j.CloseWithoutPublish()
		return nil, errors.NewService("session-not-found", 404, "", map[string]any{
			"sessionId": sessionID,
		})
	}
	if err := records.ValidateSessionSchemaVersion(meta); err != nil {
		_ = j.CloseWithoutPublish()
		return nil, err
	}

	return session.NewSessionInspector(sessionID, j, paths.ArtifactsDir), nil
}

// ListSessionSummaries enumerates all sessions (both live open and closed on disk across
// `per-session-dir` and `flat`) with zero storage locks and zero disk writes, sorted ascending
// by ASCII `SessionID`:
//   - Per-item fault-tolerant (`ok` / `unsupported_schema` / `corrupt`);
//   - Skips concurrently deleted sessions (`ENOENT`);
//   - Uses O(1) verified `manifest.json` summary + incremental tail scan (including
//     `session:meta.updatedAt` and emptied `metadata` cleanup), falling back safely to
//     `storage.OpenPinnedReadOnlyFile` so a tampered `manifest.json` over a healthy journal
//     never falsely reports `corrupt`.
func (s *AgentServer) ListSessionSummaries(ctx context.Context) ([]observation.SessionSummary, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, cancelledError(err)
	}
	releaseOp, err := s.acquireReadOnlyOp()
	if err != nil {
		return nil, err
	}
	defer releaseOp()

	// Snapshot open non-closing sessions without holding lifecycleMu across Session queries.
	type openEntry struct {
		sid  string
		sess *session.Session
	}
	s.lifecycleMu.Lock()
	openSnap := make([]openEntry, 0, len(s.lc.openSessions))
	for sid, sess := range s.lc.openSessions {
		if sess == nil {
			continue
		}
		if _, closing := s.lc.closing[sid]; closing {
			continue
		}
		openSnap = append(openSnap, openEntry{sid: sid, sess: sess})
	}
	s.lifecycleMu.Unlock()

	results := make(map[string]observation.SessionSummary, len(openSnap))
	for _, entry := range openSnap {
		if err := ctx.Err(); err != nil {
			return nil, cancelledError(err)
		}
		if sum, sErr := entry.sess.SessionSummary(); sErr == nil {
			results[entry.sid] = sum
		}
	}

	diskEntries, err := storage.ListSessionEntries(s.layout)
	if err != nil {
		return nil, err
	}
	for _, entry := range diskEntries {
		if err := ctx.Err(); err != nil {
			return nil, cancelledError(err)
		}
		if _, already := results[entry.SessionID]; already {
			continue
		}
		if sum, ok := summarizeUnopenedSession(entry.Paths, entry.SessionID); ok {
			results[entry.SessionID] = sum
		}
	}

	sortedIDs := slices.Sorted(maps.Keys(results))
	out := make([]observation.SessionSummary, 0, len(sortedIDs))
	for _, sid := range sortedIDs {
		out = append(out, results[sid])
	}
	return out, nil
}

// ==================== Manifest Fast Path & Incremental Tail Scan ====================

type tailAdvanceStatus uint8

const (
	tailAdvanceOK tailAdvanceStatus = iota
	tailAdvanceNeedJournal
	tailAdvanceCorrupt
)

type verifiedManifest struct {
	frontierSeq    uint64
	frontierOffset uint64
	summary        storage.ManifestSummary
}

func summarizeUnopenedSession(paths storage.SessionPaths, sessionID string) (observation.SessionSummary, bool) {
	f, err := storage.OpenReadOnlyShared(paths.JournalPath)
	if err != nil {
		if stderrors.Is(err, os.ErrNotExist) {
			return observation.SessionSummary{}, false
		}
		return observation.SessionSummaryCorrupt(sessionID), true
	}

	lastNL, err := findLastNewline(f)
	if err != nil || lastNL == 0 {
		_ = f.Close()
		return observation.SessionSummaryCorrupt(sessionID), true
	}

	firstLine := storage.InspectFirstLineForSummary(f, lastNL, sessionID)
	switch firstLine.Status {
	case storage.FirstLineUnsupportedSchema:
		_ = f.Close()
		return observation.SessionSummaryUnsupportedSchema(sessionID, firstLine.FoundVersion), true
	case storage.FirstLineCorrupt:
		_ = f.Close()
		return observation.SessionSummaryCorrupt(sessionID), true
	}

	// Attempt O(1) verified manifest.json read (1 bounded retry on concurrent generation rotation).
	var accepted *verifiedManifest
	for attempt := range 2 {
		m, retryable := verifyManifestForSummary(f, paths.IndexDir, sessionID, lastNL)
		if m != nil {
			accepted = m
			break
		}
		if !retryable || attempt == 1 {
			break
		}
	}

	if accepted != nil {
		if lastNL == accepted.frontierOffset {
			_ = f.Close()
			return observation.SessionSummaryFromManifest(sessionID, false, accepted.summary), true
		}
		if lastNL > accepted.frontierOffset {
			updated, outcome := tryAdvanceSummaryOverTail(
				f,
				sessionID,
				accepted.frontierOffset,
				accepted.frontierSeq,
				lastNL,
				accepted.summary,
			)
			if outcome == tailAdvanceOK {
				_ = f.Close()
				return observation.SessionSummaryFromManifest(sessionID, false, updated), true
			}
			// On BOTH tailAdvanceNeedJournal and tailAdvanceCorrupt, fall through to
			// storage.OpenPinnedReadOnlyFile (which validates index/ with full verification
			// and replays journal.jsonl cleanly): a tampered manifest.json over a healthy
			// journal.jsonl ALWAYS recovers cleanly to `ok`, whereas genuinely corrupt tail
			// lines still fail OpenPinnedReadOnlyFile as `corrupt`!
		}
	}

	// Fallback: pinned read-only Journal bound to the exact same *os.File (zero TOCTOU, zero writes).
	j, err := storage.OpenPinnedReadOnlyFile(
		paths.JournalPath,
		f,
		lastNL,
		storage.JournalOpenOptions{
			SessionID:    sessionID,
			ArtifactsDir: paths.ArtifactsDir,
			IndexDir:     paths.IndexDir,
			ReadOnly:     true,
		},
	)
	if err != nil {
		_ = f.Close()
		if se, ok := errors.AsServiceError(err); ok && se.Code == "session-schema-unsupported" {
			var foundPtr *uint64
			if se.Details != nil {
				if v, valid := util.ParseSafeNonNegInt(se.Details["found"]); valid {
					foundPtr = &v
				}
			}
			return observation.SessionSummaryUnsupportedSchema(sessionID, foundPtr), true
		}
		return observation.SessionSummaryCorrupt(sessionID), true
	}
	defer func() { _ = j.CloseWithoutPublish() }()

	ws := j.WorkingSet()
	meta, ok := ws[records.SessionMetaKey].(map[string]any)
	if !ok || meta == nil {
		return observation.SessionSummaryCorrupt(sessionID), true
	}
	if persistedSID, _ := meta["sessionId"].(string); persistedSID != sessionID {
		return observation.SessionSummaryCorrupt(sessionID), true
	}
	if err := records.ValidateSessionSchemaVersion(meta); err != nil {
		if se, ok := errors.AsServiceError(err); ok && se.Code == "session-schema-unsupported" {
			var foundPtr *uint64
			if se.Details != nil {
				if v, valid := util.ParseSafeNonNegInt(se.Details["found"]); valid {
					foundPtr = &v
				}
			}
			return observation.SessionSummaryUnsupportedSchema(sessionID, foundPtr), true
		}
		return observation.SessionSummaryCorrupt(sessionID), true
	}
	return observation.SessionSummaryFromManifest(sessionID, false, j.ComputeSummary()), true
}

func verifyManifestForSummary(
	f *os.File,
	indexDir string,
	sessionID string,
	limitOffset uint64,
) (accepted *verifiedManifest, retryable bool) {
	if indexDir == "" {
		return nil, false
	}
	manifestBytes, err := readFileShared(filepath.Join(indexDir, "manifest.json"))
	if err != nil {
		return nil, false
	}
	raw, err := util.DecodeStrictJSON(manifestBytes)
	if err != nil {
		return nil, false
	}
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return nil, false
	}

	idxVer, okV := util.ParseSafeNonNegInt(obj["indexVersion"])
	if !okV || idxVer != storage.IndexVersion {
		return nil, false
	}
	verObj, ok := obj["verification"].(map[string]any)
	if !ok || verObj == nil {
		return nil, false
	}
	if fam, _ := verObj["family"].(string); fam != storage.ValidationFamily {
		return nil, false
	}
	if stateDig, _ := verObj["stateDigest"].(string); !util.IsValidArtifactRef(stateDig) {
		return nil, false
	}

	sessObj, ok := obj["session"].(map[string]any)
	if !ok || sessObj == nil {
		return nil, false
	}
	if sid, _ := sessObj["sessionId"].(string); sid != sessionID {
		return nil, false
	}
	sVer, okSV := util.ParseSafeNonNegInt(sessObj["schemaVersion"])
	if !okSV || sVer != records.SessionSchemaVersion {
		return nil, false
	}
	initDig, _ := sessObj["initializationCommitDigest"].(string)
	if !util.IsValidArtifactRef(initDig) {
		return nil, false
	}

	frontObj, ok := obj["frontier"].(map[string]any)
	if !ok || frontObj == nil {
		return nil, false
	}
	fSeq, okFS := util.ParseSafeNonNegInt(frontObj["seq"])
	fOff, okFO := util.ParseSafeNonNegInt(frontObj["offset"])
	fSize, okFSz := util.ParseSafeNonNegInt(frontObj["sizeAtPublish"])
	fDig, _ := frontObj["lineDigest"].(string)
	mtimeRaw, hasMtimeKey := frontObj["mtimeNs"]
	ctimeRaw, hasCtimeKey := frontObj["ctimeNs"]
	if !okFS || fSeq < 1 || !okFO || fOff < 1 || fOff > limitOffset ||
		!okFSz || fSize < 1 || !util.IsValidArtifactRef(fDig) ||
		!hasMtimeKey || !hasCtimeKey {
		return nil, false
	}
	var expectedMtime *string
	if mtimeRaw != nil {
		s, ok := mtimeRaw.(string)
		if !ok {
			return nil, false
		}
		expectedMtime = &s
	}
	var expectedCtime *string
	if ctimeRaw != nil {
		s, ok := ctimeRaw.(string)
		if !ok {
			return nil, false
		}
		expectedCtime = &s
	}

	idxObj, ok := obj["index"].(map[string]any)
	if !ok || idxObj == nil {
		return nil, false
	}
	gen, _ := idxObj["generation"].(string)
	genSHA, _ := idxObj["sha256"].(string)
	genBytes, okGB := util.ParseSafeNonNegInt(idxObj["bytes"])
	if !util.IsValidArtifactRef(gen) || !util.IsValidArtifactRef(genSHA) || !okGB || genBytes < 1 {
		return nil, false
	}

	summary, okSum := parseManifestSummary(obj["summary"])
	if !okSum {
		return nil, false
	}

	// Verify generation file exists (transient miss on live writer rotation -> retryable once).
	if _, statErr := os.Stat(filepath.Join(indexDir, "g", gen+".idx")); statErr != nil {
		if stderrors.Is(statErr, os.ErrNotExist) {
			return nil, true
		}
		return nil, false
	}

	// Verify line-1 initializationCommitDigest over the pinned fd.
	if dig, ok := readFirstLineDigest(f, limitOffset); !ok || dig != initDig {
		return nil, false
	}

	// Verify frontier.lineDigest over the pinned fd at [..frontierOffset].
	if dig, ok := readFrontierLineDigest(f, fOff); !ok || dig != fDig {
		return nil, false
	}

	// When the file has not grown past frontierOffset, verify recorded mtimeNs and ctimeNs stat
	// signals consistently with storage.classifySource (rejecting middle-tampered journals whose
	// mtime was restored while ctime advanced).
	info, statErr := f.Stat()
	if statErr != nil {
		return nil, false
	}
	if info.Size() >= 0 && uint64(info.Size()) == fOff {
		actualMtime, actualCtime := fileTimestamps(info)
		if (actualMtime != nil || expectedMtime != nil) && !sameTimestampPtr(actualMtime, expectedMtime) {
			return nil, false
		}
		if actualCtime != nil && !sameTimestampPtr(actualCtime, expectedCtime) {
			return nil, false
		}
	}

	return &verifiedManifest{
		frontierSeq:    fSeq,
		frontierOffset: fOff,
		summary:        summary,
	}, false
}

func parseManifestSummary(val any) (storage.ManifestSummary, bool) {
	obj, ok := val.(map[string]any)
	if !ok || obj == nil {
		return storage.ManifestSummary{}, false
	}
	createdAt, ok1 := obj["createdAt"].(string)
	updatedAt, ok2 := obj["updatedAt"].(string)
	rootProfileID, ok3 := obj["rootProfileId"].(string)
	fgCID, ok4 := obj["foregroundConversationId"].(string)
	countsObj, ok5 := obj["conversationMessageCounts"].(map[string]any)
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 {
		return storage.ManifestSummary{}, false
	}
	counts := make(map[string]uint64, len(countsObj))
	for cid, rawCnt := range countsObj {
		cnt, okC := util.ParseSafeNonNegInt(rawCnt)
		if !okC {
			return storage.ManifestSummary{}, false
		}
		counts[cid] = cnt
	}
	var metadata map[string]any
	if rawMeta, exists := obj["metadata"]; exists && rawMeta != nil {
		m, okM := rawMeta.(map[string]any)
		if !okM {
			return storage.ManifestSummary{}, false
		}
		if len(m) > 0 {
			metadata = cloneJSONMap(m)
		}
	}
	var activeBranchID string
	if rawBid, exists := obj["activeBranchId"]; exists && rawBid != nil {
		bid, okB := rawBid.(string)
		if !okB {
			return storage.ManifestSummary{}, false
		}
		activeBranchID = bid
	}
	return storage.ManifestSummary{
		CreatedAt:                 createdAt,
		UpdatedAt:                 updatedAt,
		RootProfileID:             rootProfileID,
		ForegroundConversationID:  fgCID,
		ConversationMessageCounts: counts,
		Metadata:                  metadata,
		ActiveBranchID:            activeBranchID,
	}, true
}

func tryAdvanceSummaryOverTail(
	f *os.File,
	sessionID string,
	frontierOffset uint64,
	frontierSeq uint64,
	limitOffset uint64,
	base storage.ManifestSummary,
) (storage.ManifestSummary, tailAdvanceStatus) {
	summary := storage.ManifestSummary{
		CreatedAt:                 base.CreatedAt,
		UpdatedAt:                 base.UpdatedAt,
		RootProfileID:             base.RootProfileID,
		ForegroundConversationID:  base.ForegroundConversationID,
		ConversationMessageCounts: maps.Clone(base.ConversationMessageCounts),
		Metadata:                  cloneJSONMap(base.Metadata),
		ActiveBranchID:            base.ActiveBranchID,
	}
	if summary.ConversationMessageCounts == nil {
		summary.ConversationMessageCounts = make(map[string]uint64)
	}

	pos := frontierOffset
	expectedSeq := frontierSeq + 1
	var carry []byte
	buf := make([]byte, tailScanChunkBytes)

	for pos < limitOffset {
		want := int(min(limitOffset-pos, uint64(tailScanChunkBytes)))
		n, err := readExactAtFull(f, buf[:want], pos)
		if err != nil || n != want {
			return storage.ManifestSummary{}, tailAdvanceCorrupt
		}
		pos += uint64(n)

		slice := buf[:n]
		for {
			nl := bytes.IndexByte(slice, '\n')
			if nl < 0 {
				break
			}
			if len(carry)+nl+1 > storage.MaxRecordBytes {
				return storage.ManifestSummary{}, tailAdvanceCorrupt
			}
			carry = append(carry, slice[:nl]...)
			line := carry
			if len(line) > 0 && line[len(line)-1] == '\r' {
				line = line[:len(line)-1]
			}
			if len(line) == 0 || !utf8.Valid(line) {
				return storage.ManifestSummary{}, tailAdvanceCorrupt
			}
			decoded, err := util.DecodeStrictJSON(line)
			if err != nil {
				return storage.ManifestSummary{}, tailAdvanceCorrupt
			}
			entry, ok := decoded.(map[string]any)
			if !ok || entry == nil {
				return storage.ManifestSummary{}, tailAdvanceCorrupt
			}
			ver, okV := util.ParseSafeNonNegInt(entry["version"])
			seq, okS := util.ParseSafeNonNegInt(entry["seq"])
			changes, okC := entry["changes"].([]any)
			if !okV || ver != 1 || !okS || seq != expectedSeq || !okC {
				return storage.ManifestSummary{}, tailAdvanceCorrupt
			}
			expectedSeq++

			convIDsUpdatedInBatch := make(map[string]struct{})
			var msgCIDsInBatch []string

			for _, item := range changes {
				ch, ok := item.(map[string]any)
				if !ok || ch == nil {
					return storage.ManifestSummary{}, tailAdvanceCorrupt
				}
				id, okID := ch["id"].(string)
				val, hasVal := ch["value"]
				if !okID || !hasVal {
					return storage.ManifestSummary{}, tailAdvanceCorrupt
				}

				if strings.HasPrefix(id, records.RewindPrefix) || strings.HasPrefix(id, records.RewindOpPrefix) {
					return storage.ManifestSummary{}, tailAdvanceNeedJournal
				}
				if id == records.CurrentKey {
					valObj, okObj := val.(map[string]any)
					bid, okBid := "", false
					if okObj && valObj != nil {
						bid, okBid = valObj["branchId"].(string)
					}
					if !okBid || summary.ActiveBranchID == "" || bid != summary.ActiveBranchID {
						return storage.ManifestSummary{}, tailAdvanceNeedJournal
					}
					continue
				}
				if bid, okBr := strings.CutPrefix(id, records.BranchPrefix); okBr {
					valObj, okObj := val.(map[string]any)
					if !okObj || valObj == nil {
						return storage.ManifestSummary{}, tailAdvanceNeedJournal
					}
					if frozen, _ := valObj["frozen"].(bool); frozen {
						return storage.ManifestSummary{}, tailAdvanceNeedJournal
					}
					if summary.ActiveBranchID != "" && bid != summary.ActiveBranchID {
						return storage.ManifestSummary{}, tailAdvanceNeedJournal
					}
					if ts, _ := valObj["createdAt"].(string); ts != "" {
						summary.UpdatedAt = maxISO(summary.UpdatedAt, ts)
					}
					continue
				}
				if id == records.SessionMetaKey {
					valObj, okObj := val.(map[string]any)
					if !okObj || valObj == nil {
						return storage.ManifestSummary{}, tailAdvanceCorrupt
					}
					if sid, okSID := valObj["sessionId"].(string); okSID && sid != sessionID {
						return storage.ManifestSummary{}, tailAdvanceNeedJournal
					}
					if sv, okSV := util.ParseSafeNonNegInt(valObj["schemaVersion"]); okSV && sv != records.SessionSchemaVersion {
						return storage.ManifestSummary{}, tailAdvanceNeedJournal
					}
					if fg, okFG := valObj["foregroundConversationId"].(string); okFG && fg != "" {
						summary.ForegroundConversationID = fg
					}
					if rp, okRP := valObj["rootProfileId"].(string); okRP && rp != "" {
						summary.RootProfileID = rp
					}
					// Handle metadata upsert AND emptied/omitted/null metadata cleanup cleanly!
					if rawMeta, exists := valObj["metadata"]; !exists || rawMeta == nil {
						summary.Metadata = nil
					} else if mObj, isMap := rawMeta.(map[string]any); isMap {
						if len(mObj) == 0 {
							summary.Metadata = nil
						} else {
							summary.Metadata = cloneJSONMap(mObj)
						}
					} else {
						summary.Metadata = nil
					}
					if ts, _ := valObj["createdAt"].(string); ts != "" {
						summary.UpdatedAt = maxISO(summary.UpdatedAt, ts)
					}
					if ts, _ := valObj["updatedAt"].(string); ts != "" {
						summary.UpdatedAt = maxISO(summary.UpdatedAt, ts)
					}
					continue
				}
				if id == records.BindingKey || id == "session:binding" {
					if valObj, okObj := val.(map[string]any); okObj && valObj != nil {
						if ts, _ := valObj["boundAt"].(string); ts != "" {
							summary.UpdatedAt = maxISO(summary.UpdatedAt, ts)
						}
					}
					continue
				}
				if cidSuffix, okConv := strings.CutPrefix(id, records.ConversationPrefix); okConv {
					if val == nil {
						return storage.ManifestSummary{}, tailAdvanceNeedJournal
					}
					valObj, okObj := val.(map[string]any)
					if !okObj || valObj == nil {
						continue
					}
					cid := cmp.Or(strField(valObj, "conversationId"), cidSuffix)
					mc, okMC := util.ParseSafeNonNegInt(valObj["messageCount"])
					if !okMC {
						return storage.ManifestSummary{}, tailAdvanceNeedJournal
					}
					summary.ConversationMessageCounts[cid] = mc
					convIDsUpdatedInBatch[cid] = struct{}{}
					if ts, _ := valObj["createdAt"].(string); ts != "" {
						summary.UpdatedAt = maxISO(summary.UpdatedAt, ts)
					}
					if ts, _ := valObj["updatedAt"].(string); ts != "" {
						summary.UpdatedAt = maxISO(summary.UpdatedAt, ts)
					}
					if summary.RootProfileID == "" && valObj["parentId"] == nil {
						if pk, _ := valObj["profileKey"].(string); pk != "" {
							summary.RootProfileID = pk
						}
					}
					continue
				}
				if cid, _, okMsg := records.ParseMessageKey(id); okMsg {
					if val == nil {
						return storage.ManifestSummary{}, tailAdvanceNeedJournal
					}
					if valObj, okObj := val.(map[string]any); okObj && valObj != nil {
						if ts, _ := valObj["createdAt"].(string); ts != "" {
							summary.UpdatedAt = maxISO(summary.UpdatedAt, ts)
						}
						msgCIDsInBatch = append(msgCIDsInBatch, cid)
					}
					continue
				}
				if _, _, okTurn := records.ParseTurnKey(id); okTurn {
					if valObj, okObj := val.(map[string]any); okObj && valObj != nil {
						for _, field := range []string{"startedAt", "createdAt", "completedAt", "finishedAt"} {
							if ts, _ := valObj[field].(string); ts != "" {
								summary.UpdatedAt = maxISO(summary.UpdatedAt, ts)
							}
						}
					}
				}
			}

			for _, mcid := range msgCIDsInBatch {
				if _, ok := convIDsUpdatedInBatch[mcid]; !ok {
					return storage.ManifestSummary{}, tailAdvanceNeedJournal
				}
			}

			carry = carry[:0]
			slice = slice[nl+1:]
		}

		if len(slice) > 0 {
			if len(carry)+len(slice) > storage.MaxRecordBytes {
				return storage.ManifestSummary{}, tailAdvanceCorrupt
			}
			carry = append(carry, slice...)
		}
	}

	if len(carry) > 0 {
		return storage.ManifestSummary{}, tailAdvanceCorrupt
	}
	return summary, tailAdvanceOK
}

// ==================== Positional File Helpers ====================

func readExactAtFull(f *os.File, buf []byte, offset uint64) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := f.ReadAt(buf[total:], int64(offset)+int64(total))
		total += n
		if err != nil {
			if stderrors.Is(err, io.EOF) {
				break
			}
			return total, err
		}
		if n == 0 {
			break
		}
	}
	return total, nil
}

// findLastNewline locates the byte offset immediately after the last '\n' in f (O(1) fast path).
func findLastNewline(f *os.File) (uint64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	length := uint64(info.Size())
	if length == 0 {
		return 0, nil
	}
	var last [1]byte
	if n, err := f.ReadAt(last[:], int64(length-1)); err == nil && n == 1 && last[0] == '\n' {
		return length, nil
	}
	buf := make([]byte, min(length, uint64(tailScanChunkBytes)))
	cursor := length
	for cursor > 0 {
		chunk := min(cursor, uint64(len(buf)))
		start := cursor - chunk
		n, err := readExactAtFull(f, buf[:chunk], start)
		if err != nil {
			return 0, err
		}
		if idx := bytes.LastIndexByte(buf[:n], '\n'); idx >= 0 {
			return start + uint64(idx) + 1, nil
		}
		cursor = start
	}
	return 0, nil
}

func readFirstLineDigest(f *os.File, limitOffset uint64) (string, bool) {
	winLen := min(limitOffset, storage.MaxLineWindow)
	if winLen == 0 {
		return "", false
	}
	buf := make([]byte, winLen)
	n, err := readExactAtFull(f, buf, 0)
	if err != nil || n == 0 {
		return "", false
	}
	nl := bytes.IndexByte(buf[:n], '\n')
	if nl < 0 {
		return "", false
	}
	return util.SHA256Hex(buf[:nl+1]), true
}

func readFrontierLineDigest(f *os.File, frontierOffset uint64) (string, bool) {
	if frontierOffset == 0 {
		return "", false
	}
	var winStart uint64
	if frontierOffset > storage.MaxLineWindow {
		winStart = frontierOffset - storage.MaxLineWindow
	}
	winLen := frontierOffset - winStart
	buf := make([]byte, winLen)
	n, err := readExactAtFull(f, buf, winStart)
	if err != nil || uint64(n) != winLen || winLen == 0 {
		return "", false
	}
	if buf[winLen-1] != '\n' {
		return "", false
	}
	prevNL := bytes.LastIndexByte(buf[:winLen-1], '\n')
	if prevNL >= 0 {
		return util.SHA256Hex(buf[prevNL+1 : winLen]), true
	}
	if winStart == 0 {
		return util.SHA256Hex(buf[:winLen]), true
	}
	return "", false
}

func readFileShared(path string) ([]byte, error) {
	f, err := storage.OpenReadOnlyShared(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return io.ReadAll(f)
}

func sameTimestampPtr(observed, published *string) bool {
	if observed == nil || published == nil {
		return false
	}
	return *observed == *published
}

func formatUnixNano(sec, nsec int64) string {
	v := new(big.Int).SetInt64(sec)
	v.Mul(v, billionBigInt)
	v.Add(v, new(big.Int).SetInt64(nsec))
	return v.String()
}

func maxISO(cur, incoming string) string {
	if incoming == "" {
		return cur
	}
	if cur == "" || incoming > cur {
		return incoming
	}
	return cur
}

func strField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}
