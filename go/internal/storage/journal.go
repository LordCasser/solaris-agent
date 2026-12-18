package storage

import (
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

type derivedState struct {
	frontierSeq    uint64
	frontierOffset uint64
	published      bool
	lastGeneration string
	pendingBytes   uint64
	pendingBatches uint64
	force          bool
}

// JournalOpenOptions configures opening a Journal with explicit session identity,
// artifact/index directories, cooperative cancellation, or read-only snapshot semantics.
type JournalOpenOptions struct {
	SessionID    string
	ArtifactsDir string
	IndexDir     string
	ReadOnly     bool
	InitialData  []byte
	CancelFlag   *atomic.Bool
}

// Journal is the single-session append-only JSONL persistence engine with bounded
// in-memory workingSet, unified SecondaryMetaIndex, reusable shared read-only *os.File
// for SHA-256-verified shallow pread, and rebuildable v9 sidecar index publication.
type Journal struct {
	path                 string
	sessionIDOverride    string
	artifactsDirOverride string
	indexDirOverride     string
	readOnly             bool
	seq                  uint64
	size                 uint64
	snapshotLimitOffset  *uint64
	reader               *os.File
	initialData          []byte
	workingSet           map[string]any
	order                []string
	rows                 []IndexRow
	secondary            SecondaryMetaIndex
	handle               journalSink
	faulted              bool
	derived              derivedState
	warmPrefixInstalled  bool
	indexObservations    uint32
	preadCount           atomic.Uint64
}

func newEmptyJournal(path string, opts JournalOpenOptions) *Journal {
	return &Journal{
		path:                 path,
		sessionIDOverride:    opts.SessionID,
		artifactsDirOverride: opts.ArtifactsDir,
		indexDirOverride:     opts.IndexDir,
		readOnly:             opts.ReadOnly,
		workingSet:           make(map[string]any),
		secondary:            NewSecondaryMetaIndex(),
	}
}

// OpenJournal opens a writable or read-only Journal at path.
// Runs zero-side-effect Schema v8 preflight (`409 session-schema-unsupported { found, supported: 8 }`)
// and sessionId verification BEFORE creating directories, repairing tails, or mutating index/.
func OpenJournal(path string, opts JournalOpenOptions) (*Journal, error) {
	j := newEmptyJournal(path, opts)
	if err := j.load(opts.InitialData, opts.CancelFlag); err != nil {
		return nil, err
	}
	return j, nil
}

// OpenPinnedReadOnly opens a strictly read-only Journal pinned at the file's last '\n' boundary
// via a single shared read-only *os.File: silently ignores torn non-newline tails, performs zero
// directory creation, zero tail repair, and zero index writes, and retries once on GenerationMissing.
func OpenPinnedReadOnly(path string, opts JournalOpenOptions) (*Journal, error) {
	opts.ReadOnly = true
	return OpenJournal(path, opts)
}

// OpenPinnedReadOnlyFile opens a strictly read-only Journal bound to an ALREADY-opened *os.File
// and explicit snapshotLimitOffset (zero path re-open, zero TOCTOU). Takes ownership of file on success.
func OpenPinnedReadOnlyFile(path string, file *os.File, snapshotLimitOffset uint64, opts JournalOpenOptions) (*Journal, error) {
	opts.ReadOnly = true
	j := newEmptyJournal(path, opts)
	if err := j.loadPinnedReadOnly(file, snapshotLimitOffset, opts.CancelFlag); err != nil {
		j.reader = nil
		return nil, err
	}
	return j, nil
}

// Path returns the journal file path.
func (j *Journal) Path() string { return j.path }

// Seq returns the current committed sequence number (0 for an empty journal).
func (j *Journal) Seq() uint64 { return j.seq }

// Size returns the committed byte size of the journal.
func (j *Journal) Size() uint64 { return j.size }

// RowEndOffset returns the end byte offset immediately after commit seq (0 for seq == 0).
func (j *Journal) RowEndOffset(seq uint64) (uint64, bool) {
	if seq == 0 {
		return 0, true
	}
	if int(seq) > len(j.rows) {
		return 0, false
	}
	row := &j.rows[seq-1]
	if row.Seq != seq {
		return 0, false
	}
	return row.Offset + row.Length, true
}

// WorkingSet returns the bounded in-memory logical working set (zero pread).
func (j *Journal) WorkingSet() map[string]any { return j.workingSet }

// Secondary returns a read-only pointer to the unified SecondaryMetaIndex.
func (j *Journal) Secondary() *SecondaryMetaIndex { return &j.secondary }

// Order returns the first-insertion key order across 1..=seq.
func (j *Journal) Order() []string { return j.order }

// MaxPendingDirectiveSeq returns the monotonic watermark of pending-directive sequence numbers.
func (j *Journal) MaxPendingDirectiveSeq() uint64 { return j.secondary.MaxPendingDirectiveSeq }

// NextScheduleTerminalOrder returns the next monotonic schedule.terminalOrder for turnID.
func (j *Journal) NextScheduleTerminalOrder(turnID string) uint64 {
	return j.secondary.MaxScheduleTerminalOrderByTurn[turnID] + 1
}

// PreadCount returns the number of on-demand preads performed after open.
func (j *Journal) PreadCount() uint64 { return j.preadCount.Load() }

// ResetPreadCount resets the on-demand pread counter.
func (j *Journal) ResetPreadCount() { j.preadCount.Store(0) }

// IndexObservations returns how many times derived index classification ran during open.
func (j *Journal) IndexObservations() uint32 { return j.indexObservations }

// WarmPrefixInstalled reports whether the current open loaded from a verified v9 sidecar index.
func (j *Journal) WarmPrefixInstalled() bool { return j.warmPrefixInstalled }

// RequestForcedPublication forces sidecar index publication on the next successful Append (used on rewind).
func (j *Journal) RequestForcedPublication() { j.derived.force = true }

func (j *Journal) activeBranchID() string {
	if cur, ok := j.workingSet[records.CurrentKey].(map[string]any); ok {
		if bid, ok := cur["branchId"].(string); ok {
			return bid
		}
	}
	return ""
}

// updateCalibrationSlotForAttemptO1 performs pure O(1) monotonic physical calibration slot updates.
// Enforces ONLY structural index invariants (`purpose == "turn"`, `!Malformed`, terminal status,
// `"input"` in `FinalFields`, `ActualInput > 0`, strict monotonic `(RequestCommitSeq, AttemptNumber)`).
// Business policies (4096 raw-estimate floor, 2.5 clamp, compaction barrier) live strictly in L4.
func (j *Journal) updateCalibrationSlotForAttemptO1(branchID string, att records.AttemptMeta) {
	if att.Purpose != "turn" || att.Malformed ||
		(att.Status != "succeeded" && att.Status != "failed" && att.Status != "cancelled") {
		return
	}
	if !slices.Contains(att.FinalFields, "input") {
		return
	}
	if att.Usage.Input == nil || *att.Usage.Input == 0 {
		return
	}
	if att.ConversationID == "" || att.Model == "" {
		return
	}
	reqKey := records.RequestKey(att.RequestRef)
	reqCommitSeq, ok := j.secondary.RequestFreezeSeq[reqKey]
	if !ok {
		return
	}
	reqMeta, ok := j.secondary.RequestMetaBySeq[keySeq{key: reqKey, seq: reqCommitSeq}]
	if !ok {
		reqMeta, ok = j.secondary.LatestRequests[reqKey]
	}
	if !ok || reqMeta.EstimatedInputTokens == nil {
		return
	}

	slotKey := [2]string{branchID, att.ConversationID}
	if existing, exists := j.secondary.CalibrationSlots[slotKey]; exists {
		if reqCommitSeq < existing.RequestCommitSeq ||
			(reqCommitSeq == existing.RequestCommitSeq && att.Number <= existing.AttemptNumber) {
			return
		}
	}
	j.secondary.CalibrationSlots[slotKey] = CalibrationSlot{
		RequestCommitSeq: reqCommitSeq,
		AttemptNumber:    att.Number,
		ActualInput:      *att.Usage.Input,
		RawEst:           *reqMeta.EstimatedInputTokens,
		Model:            att.Model,
		ModelBindingHash: reqMeta.ModelBindingHash,
	}
}

// rebuildCalibrationSlotsForActiveBranch performs a zero-pread rebuild of ActiveCompactionCommitSeq
// and CalibrationSlots for the current active branch (invoked on warm open or rewind branch switch).
func (j *Journal) rebuildCalibrationSlotsForActiveBranch() {
	activeBID := j.activeBranchID()
	tl, err := records.CheckedTimeline(j.workingSet)

	var isSeqVisible func(uint64) bool
	if err == nil && tl != nil && len(tl.Branches) > 0 && tl.Current != nil {
		if vis, vErr := records.Visible(tl, tl.Current.BranchID, ""); vErr == nil && vis != nil {
			isSeqVisible = buildTimelineVisibilityPredicate(tl, tl.Current.BranchID, vis.Seqs)
		}
	}
	if isSeqVisible == nil {
		isSeqVisible = func(uint64) bool { return true }
	}

	// 1. Reconstruct effective compaction commit seq for every live conv:<cid>:compaction.
	clear(j.secondary.ActiveCompactionCommitSeq)
	for key, val := range j.workingSet {
		cid, ok := records.ParseCompactionKey(key)
		if !ok {
			continue
		}
		if _, isObj := val.(map[string]any); !isObj {
			continue
		}
		var liveDigest string
		hasLiveDigest := false
		if lseq, ok := j.secondary.LatestLiveSeq[key]; ok && int(lseq) >= 1 && int(lseq) <= len(j.rows) {
			if dig, ok := j.rows[lseq-1].IDDigest(key); ok {
				liveDigest = dig
				hasLiveDigest = true
			}
		}

		var origSeq uint64
		if slots := j.secondary.VersionSeqs[key]; len(slots) > 0 {
			if hasLiveDigest {
				for _, sl := range slots {
					if !isSeqVisible(sl.Seq) {
						continue
					}
					if int(sl.Seq) >= 1 && int(sl.Seq) <= len(j.rows) {
						if dig, ok := j.rows[sl.Seq-1].IDDigest(key); ok && dig == liveDigest {
							origSeq = sl.Seq
							break
						}
					}
				}
			} else {
				for i := len(slots) - 1; i >= 0; i-- {
					if isSeqVisible(slots[i].Seq) {
						origSeq = slots[i].Seq
						break
					}
				}
			}
		}
		if origSeq == 0 {
			origSeq = j.secondary.LatestLiveSeq[key]
		}
		if origSeq > 0 {
			j.secondary.ActiveCompactionCommitSeq[cid] = origSeq
		}
	}

	// 2. Rebuild pure physical CalibrationSlots for activeBID across all conversations.
	for k := range j.secondary.CalibrationSlots {
		if k[0] == activeBID {
			delete(j.secondary.CalibrationSlots, k)
		}
	}

	for cid, attKeys := range j.secondary.AttemptKeysByConv {
		var best *CalibrationSlot
		for attKey := range attKeys {
			slots := j.secondary.VersionSeqs[attKey]
			var attSeq uint64
			foundAtt := false
			for i := len(slots) - 1; i >= 0; i-- {
				if isSeqVisible(slots[i].Seq) {
					attSeq = slots[i].Seq
					foundAtt = true
					break
				}
			}
			if !foundAtt {
				continue
			}
			attMeta, ok := j.secondary.AttemptMetaBySeq[keySeq{key: attKey, seq: attSeq}]
			if !ok {
				continue
			}
			if attMeta.Purpose != "turn" || attMeta.Malformed ||
				(attMeta.Status != "succeeded" && attMeta.Status != "failed" && attMeta.Status != "cancelled") ||
				!slices.Contains(attMeta.FinalFields, "input") ||
				attMeta.Usage.Input == nil || *attMeta.Usage.Input == 0 ||
				attMeta.Model == "" {
				continue
			}

			reqKey := records.RequestKey(attMeta.RequestRef)
			reqSlots := j.secondary.VersionSeqs[reqKey]
			var reqFreezeSeq uint64
			foundFreeze := false
			for _, sl := range reqSlots {
				if isSeqVisible(sl.Seq) {
					reqFreezeSeq = sl.Seq
					foundFreeze = true
					break
				}
			}
			if !foundFreeze {
				continue
			}

			reqMeta, ok := j.secondary.RequestMetaBySeq[keySeq{key: reqKey, seq: reqFreezeSeq}]
			if !ok {
				for i := len(reqSlots) - 1; i >= 0; i-- {
					if isSeqVisible(reqSlots[i].Seq) {
						if rm, exists := j.secondary.RequestMetaBySeq[keySeq{key: reqKey, seq: reqSlots[i].Seq}]; exists {
							reqMeta = rm
							ok = true
							break
						}
					}
				}
			}
			if !ok {
				reqMeta, ok = j.secondary.LatestRequests[reqKey]
			}
			if !ok || reqMeta.EstimatedInputTokens == nil {
				continue
			}

			if best == nil ||
				reqFreezeSeq > best.RequestCommitSeq ||
				(reqFreezeSeq == best.RequestCommitSeq && attMeta.Number > best.AttemptNumber) {
				slot := CalibrationSlot{
					RequestCommitSeq: reqFreezeSeq,
					AttemptNumber:    attMeta.Number,
					ActualInput:      *attMeta.Usage.Input,
					RawEst:           *reqMeta.EstimatedInputTokens,
					Model:            attMeta.Model,
					ModelBindingHash: reqMeta.ModelBindingHash,
				}
				best = &slot
			}
		}
		if best != nil {
			j.secondary.CalibrationSlots[[2]string{activeBID, cid}] = *best
		}
	}
}

func (j *Journal) rebuildActiveDelegationsForActiveBranch() {
	j.secondary.RebuildActiveDelegationsFromWorkingSet(j.workingSet)
}

// Append durably appends a validated batch of changes as a single JSONL line (Write + Sync),
// updates workingSet & SecondaryMetaIndex incrementally, and triggers periodic/forced sidecar
// index publication. Returns CommitBatch containing seq, timestamp, line sha256, offset, length.
func (j *Journal) Append(changes []Change) (*CommitBatch, error) {
	if j.readOnly || j.handle == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if j.faulted {
		return nil, storageFailedError(nil)
	}
	if err := validateChanges(changes); err != nil {
		return nil, err
	}
	normalized, err := normalizeChangeValues(changes)
	if err != nil {
		return nil, err
	}

	// Resolve ONLY codec-referenced keys (typically 0-2 records) — ZERO full-history clone.
	refIDs := collectCodecRefs(normalized)
	inBatch := make(map[string]struct{}, len(normalized))
	for _, ch := range normalized {
		inBatch[ch.ID] = struct{}{}
	}
	refRecords := make(map[string]any, len(refIDs))
	for refID := range refIDs {
		if _, same := inBatch[refID]; same {
			continue
		}
		val, found, err := j.getRecordForCodec(refID)
		if err != nil {
			return nil, err
		}
		if found {
			refRecords[refID] = val
		}
	}

	physical, err := encodeResponseChanges(normalized, refRecords, j.path, j.artifactsDirOverride)
	if err != nil {
		return nil, err
	}
	reqBodyRefs := extractPhysicalRequestResultBodyRefs(physical)
	lineBytes, err := encodeLine(j.seq+1, physical)
	if err != nil {
		return nil, err
	}
	if err := writeBatch(j.handle, lineBytes); err != nil {
		j.faulted = true
		return nil, storageFailedError(err)
	}
	if j.reader == nil {
		if rf, err := openReadOnlyShared(j.path); err == nil {
			j.reader = rf
		}
	}

	offset := j.size
	row, err := j.buildRowFromLogical(j.seq+1, offset, lineBytes, normalized, reqBodyRefs)
	if err != nil {
		return nil, err
	}
	j.commitRowInMemory(row, normalized)
	j.advancePublication(uint64(len(lineBytes)))

	return &CommitBatch{
		Seq:       row.Seq,
		Timestamp: util.NowISO(),
		SHA256:    row.Digest,
		Offset:    row.Offset,
		Length:    row.Length,
		Changes:   normalized,
	}, nil
}

func (j *Journal) buildRowFromLogical(
	seq, offset uint64,
	lineBytes []byte,
	batch []Change,
	reqResultBodyRefs map[string]string,
) (IndexRow, error) {
	ids := make([]IndexIDDigest, len(batch))
	for i, ch := range batch {
		dig, err := valueDigest(ch.Value)
		if err != nil {
			return IndexRow{}, err
		}
		ids[i] = IndexIDDigest{ID: ch.ID, Digest: dig}
	}
	meta := rowMetaFromLogicalBatch(batch, ids, reqResultBodyRefs)
	return IndexRow{
		Seq:    seq,
		Offset: offset,
		Length: uint64(len(lineBytes)),
		Digest: util.SHA256Hex(lineBytes),
		IDs:    ids,
		Meta:   meta,
	}, nil
}

func (j *Journal) commitRowInMemory(row IndexRow, batch []Change) {
	prevBID := j.activeBranchID()
	hadPrevBID := prevBID != ""

	j.secondary.ApplyRow(&row, &j.order)

	type compactionTouch struct {
		cid    string
		isLive bool
	}
	var touchedCompactions []compactionTouch
	for _, ch := range batch {
		if _, _, ok := records.ParsePendingDirectiveKey(ch.ID); ok {
			if obj, isObj := ch.Value.(map[string]any); isObj {
				if pdSeq, ok := util.ParseSafeNonNegInt(obj["sequence"]); ok && pdSeq > j.secondary.MaxPendingDirectiveSeq {
					j.secondary.MaxPendingDirectiveSeq = pdSeq
				}
			}
		}
		if cid, ok := records.ParseCompactionKey(ch.ID); ok {
			_, isObj := ch.Value.(map[string]any)
			touchedCompactions = append(touchedCompactions, compactionTouch{cid: cid, isLive: isObj})
		}
		if len(ch.ID) >= len(records.DelegationPrefix) && ch.ID[:len(records.DelegationPrefix)] == records.DelegationPrefix {
			if _, isObj := ch.Value.(map[string]any); isObj {
				j.secondary.UpsertActiveDelegation(ch.ID, ch.Value)
			} else {
				j.secondary.RemoveActiveDelegation(ch.ID)
			}
		}
		if records.ShouldKeepInWorkingSet(ch.ID, ch.Value) {
			j.workingSet[ch.ID] = util.DeepCloneJSON(ch.Value)
		} else {
			delete(j.workingSet, ch.ID)
		}
	}

	newBID := j.activeBranchID()
	rowSeq := row.Seq
	attemptsInRow := slices.Clone(row.Meta.Attempts)
	j.seq = rowSeq
	j.rows = append(j.rows, row)

	branchSwitched := hadPrevBID && prevBID != newBID
	if branchSwitched {
		j.rebuildCalibrationSlotsForActiveBranch()
		j.rebuildActiveDelegationsForActiveBranch()
	} else {
		for _, tc := range touchedCompactions {
			if tc.isLive {
				j.secondary.ActiveCompactionCommitSeq[tc.cid] = rowSeq
			} else {
				delete(j.secondary.ActiveCompactionCommitSeq, tc.cid)
			}
		}
		for _, att := range attemptsInRow {
			j.updateCalibrationSlotForAttemptO1(newBID, att)
		}
	}
}

func (j *Journal) currentGenerationWorkingSet() GenerationWorkingSet {
	return GenerationWorkingSet{
		Records:                        cloneWorkingSetMap(j.workingSet),
		MaxPendingDirectiveSeq:         j.secondary.MaxPendingDirectiveSeq,
		MaxScheduleTerminalOrderByTurn: cloneScheduleOrderMap(j.secondary.MaxScheduleTerminalOrderByTurn),
	}
}

func (j *Journal) openWriter() (journalSink, error) {
	parent := filepath.Dir(j.path)
	if parent != "" && parent != "." {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return nil, storageFailedError(err)
		}
	}
	f, err := os.OpenFile(j.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, storageFailedError(err)
	}
	return f, nil
}

func (j *Journal) writeLine(data []byte) error {
	if j.handle == nil {
		return errors.NewService("session-closed", 503, "", nil)
	}
	if err := writeBatch(j.handle, data); err != nil {
		return storageFailedError(err)
	}
	return nil
}

// Close closes writer and reader handles. On clean writable close, publishes any pending
// or self-healed derived v9 index. On read-only handles, touches zero disk. Idempotent.
func (j *Journal) Close() error {
	if j == nil {
		return nil
	}
	if j.readOnly {
		var err error
		if j.reader != nil {
			err = j.reader.Close()
			j.reader = nil
		}
		j.handle = nil
		j.initialData = nil
		return err
	}
	if j.handle != nil {
		j.publishDerived()
	}
	var closeErr error
	if j.handle != nil {
		closeErr = j.handle.Close()
		j.handle = nil
	}
	if j.reader != nil {
		if err := j.reader.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
		j.reader = nil
	}
	j.initialData = nil
	return closeErr
}

// CloseWithoutPublish releases handles immediately without writing derived index files
// (used on cancelled/unregistered rollback).
func (j *Journal) CloseWithoutPublish() error {
	if j == nil {
		return nil
	}
	var closeErr error
	if j.handle != nil {
		closeErr = j.handle.Close()
		j.handle = nil
	}
	if j.reader != nil {
		if err := j.reader.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
		j.reader = nil
	}
	j.initialData = nil
	return closeErr
}
