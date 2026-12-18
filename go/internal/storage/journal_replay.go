package storage

import (
	"bytes"
	stderrors "errors"
	"os"
	"strings"
	"sync/atomic"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const streamChunkBytes = 64 * 1024

// errDigestDrift discriminates derived warm-index value-digest drift on an intact journal.jsonl
// line (recoverable via dense streaming replay) from genuine log/artifact corruption.
var errDigestDrift = stderrors.New("derived index digest drift")

func checkCancelled(flag *atomic.Bool) bool {
	return flag != nil && flag.Load()
}

func (j *Journal) load(initialData []byte, cancelFlag *atomic.Bool) error {
	if initialData != nil {
		complete := 0
		if lastNL := bytes.LastIndexByte(initialData, '\n'); lastNL >= 0 {
			complete = lastNL + 1
		}
		if complete > 0 {
			if nl := bytes.IndexByte(initialData[:complete], '\n'); nl >= 0 {
				if err := verifyFirstLineMetaBytes(initialData[:nl+1], j.sessionIDOverride); err != nil {
					return err
				}
			}
		}
		j.size = uint64(complete)
		limit := uint64(complete)
		j.snapshotLimitOffset = &limit
		j.initialData = bytes.Clone(initialData)
		if err := j.streamColdFromInitialData(complete, cancelFlag); err != nil {
			return err
		}
		if j.readOnly {
			return nil
		}
		writer, err := j.openWriter()
		if err != nil {
			return err
		}
		j.handle = writer
		if rf, err := openReadOnlyShared(j.path); err == nil {
			j.reader = rf
		}
		return nil
	}

	if j.readOnly {
		f, err := openReadOnlyShared(j.path)
		if err != nil {
			if stderrors.Is(err, os.ErrNotExist) {
				j.size = 0
				zero := uint64(0)
				j.snapshotLimitOffset = &zero
				return nil
			}
			return storageFailedError(err)
		}
		limit, err := findLastNewline(f)
		if err != nil {
			_ = f.Close()
			return storageFailedError(err)
		}
		if err := j.loadPinnedReadOnly(f, limit, cancelFlag); err != nil {
			_ = f.Close()
			j.reader = nil
			return err
		}
		return nil
	}

	// Writable mode: open existing file read-only FIRST for zero-side-effect Schema v7 preflight.
	existingFile, openErr := openReadOnlyShared(j.path)
	if openErr != nil && !stderrors.Is(openErr, os.ErrNotExist) {
		return storageFailedError(openErr)
	}

	var verdict *SourceVerdict
	var completeOffset uint64
	var rawFileLen uint64

	if existingFile != nil {
		info, err := existingFile.Stat()
		if err != nil {
			_ = existingFile.Close()
			return storageFailedError(err)
		}
		rawFileLen = uint64(info.Size())
		completeOffset, err = findLastNewline(existingFile)
		if err != nil {
			_ = existingFile.Close()
			return storageFailedError(err)
		}

		// Zero-side-effect Schema v7 & sessionId preflight BEFORE creating dirs or mutating disk!
		if completeOffset > 0 {
			firstLine, hasFirst, err := readFirstLineFromFile(existingFile, completeOffset)
			if err != nil {
				_ = existingFile.Close()
				return storageFailedError(err)
			}
			if hasFirst {
				if err := verifyFirstLineMetaBytes(firstLine, j.sessionIDOverride); err != nil {
					_ = existingFile.Close()
					return err
				}
			}
		} else if rawFileLen > 0 && rawFileLen < MaxRecordBytes {
			// Also preflight a single-line torn file before touching/repairing it.
			tail := make([]byte, rawFileLen)
			n, _ := readExactAtFull(existingFile, tail, 0)
			if n > 0 {
				withLF := append(bytes.Clone(tail[:n]), '\n')
				if err := verifyFirstLineMetaBytes(withLF, j.sessionIDOverride); err != nil {
					_ = existingFile.Close()
					return err
				}
			}
		}

		j.size = completeOffset
		j.reader = existingFile

		if completeOffset > 0 {
			firstLine, hasFirst, err := readFirstLineFromFile(j.reader, completeOffset)
			if err != nil {
				j.closeReadersOnErr()
				return storageFailedError(err)
			}
			if hasFirst && fastEligibleFirstLine(firstLine) {
				v := j.observeIndexPinned(rawFileLen, false)
				installed := false
				if v.Accepted != nil {
					installed, err = j.installWarmPrefixAndTail(v.Accepted, completeOffset, cancelFlag)
					if err != nil {
						j.closeReadersOnErr()
						return err
					}
				}
				if installed {
					verdict = &v
				} else {
					j.resetStateKeepReader()
					if err := j.streamRangeFromReader(0, completeOffset, cancelFlag); err != nil {
						j.closeReadersOnErr()
						return err
					}
				}
			} else {
				if err := j.streamRangeFromReader(0, completeOffset, cancelFlag); err != nil {
					j.closeReadersOnErr()
					return err
				}
			}
		}
	}

	writer, err := j.openWriter()
	if err != nil {
		j.closeReadersOnErr()
		return err
	}
	j.handle = writer
	if j.reader == nil {
		if rf, err := openReadOnlyShared(j.path); err == nil {
			j.reader = rf
		}
	}

	if rawFileLen > completeOffset {
		tailLen := rawFileLen - completeOffset
		if tailLen >= MaxRecordBytes {
			if err := j.truncateTail(completeOffset); err != nil {
				j.closeAllOnErr()
				return err
			}
		} else {
			tail := make([]byte, tailLen)
			if j.reader == nil {
				j.closeAllOnErr()
				return storageFailedError(nil)
			}
			n, err := readExactAtFull(j.reader, tail, completeOffset)
			if err != nil {
				j.closeAllOnErr()
				return storageFailedError(err)
			}
			if err := j.repairTail(tail[:n], completeOffset); err != nil {
				j.closeAllOnErr()
				return err
			}
		}
	}

	if info, err := os.Stat(j.path); err == nil {
		j.size = uint64(info.Size())
	}
	if j.warmPrefixInstalled {
		j.settleDerived(verdict)
	} else {
		j.settleDerived(nil)
	}
	return nil
}

func (j *Journal) closeReadersOnErr() {
	if j.reader != nil {
		_ = j.reader.Close()
		j.reader = nil
	}
}

func (j *Journal) closeAllOnErr() {
	if j.handle != nil {
		_ = j.handle.Close()
		j.handle = nil
	}
	j.closeReadersOnErr()
}

// loadPinnedReadOnly loads a strictly read-only Journal bound to an already-opened (file, snapshotLimitOffset):
// zero path re-open, zero dir creation, zero tail repair, zero index writes; retries once on GenerationMissing.
func (j *Journal) loadPinnedReadOnly(file *os.File, snapshotLimitOffset uint64, cancelFlag *atomic.Bool) error {
	j.readOnly = true
	j.size = snapshotLimitOffset
	limit := snapshotLimitOffset
	j.snapshotLimitOffset = &limit
	j.reader = file

	if snapshotLimitOffset == 0 {
		return nil
	}

	firstLine, hasFirst, err := readFirstLineFromFile(j.reader, snapshotLimitOffset)
	if err != nil {
		return storageFailedError(err)
	}
	if hasFirst {
		if err := verifyFirstLineMetaBytes(firstLine, j.sessionIDOverride); err != nil {
			return err
		}
	}

	if hasFirst && fastEligibleFirstLine(firstLine) {
		v := j.observeIndexPinned(snapshotLimitOffset, true)
		if v.Accepted == nil && v.Reason == RejectGenerationMissing {
			// One bounded retry to absorb live-writer generation rotation races.
			v = j.observeIndexPinned(snapshotLimitOffset, true)
		}
		if v.Accepted != nil {
			installed, err := j.installWarmPrefixAndTail(v.Accepted, snapshotLimitOffset, cancelFlag)
			if err != nil {
				return err
			}
			if installed {
				return nil
			}
		}
		j.resetStateKeepReader()
	}

	return j.streamRangeFromReader(0, snapshotLimitOffset, cancelFlag)
}

func (j *Journal) observeIndexPinned(effectiveSize uint64, isReadOnly bool) SourceVerdict {
	j.indexObservations++
	sizeVal := effectiveSize
	stat := observeFileMetadata(j.reader, &sizeVal)
	actualLen := effectiveSize
	if info, err := j.reader.Stat(); err == nil {
		actualLen = uint64(info.Size())
	}
	checkStat := !isReadOnly || actualLen == effectiveSize
	return classifySource(j.path, stat, ClassifyOptions{
		VerifyIndex: true,
		StatSignals: checkStat,
		File:        j.reader,
		IndexDir:    j.indexDirOverride,
		SessionID:   j.sessionIDOverride,
	})
}

func (j *Journal) installWarmPrefixAndTail(accepted *AcceptedSource, completeOffset uint64, cancelFlag *atomic.Bool) (bool, error) {
	if accepted.Rows == nil || accepted.WorkingSet == nil {
		return false, nil
	}
	if uint64(len(accepted.Rows)) < accepted.FrontierSeq {
		return false, nil
	}

	prefixCount := int(accepted.FrontierSeq)
	for i := range prefixCount {
		if checkCancelled(cancelFlag) {
			return false, errors.NewService("operation-cancelled", 499, "", nil)
		}
		row := accepted.Rows[i]
		j.secondary.ApplyRow(&row, &j.order)
		j.rows = append(j.rows, row)
	}
	j.seq = accepted.FrontierSeq
	j.workingSet = cloneWorkingSetMap(accepted.WorkingSet.Records)
	j.secondary.MaxPendingDirectiveSeq = accepted.WorkingSet.MaxPendingDirectiveSeq
	j.secondary.MaxScheduleTerminalOrderByTurn = cloneScheduleOrderMap(accepted.WorkingSet.MaxScheduleTerminalOrderByTurn)
	j.warmPrefixInstalled = true

	// Restore active branch's pure O(1) calibration slots & O(turn delegations) index
	// directly from the verified prefix (ZERO prefix preads).
	j.rebuildCalibrationSlotsForActiveBranch()
	j.rebuildActiveDelegationsForActiveBranch()

	if completeOffset > accepted.FrontierOffset {
		err := j.streamRangeFromReaderInner(accepted.FrontierOffset, completeOffset, cancelFlag)
		if err != nil {
			if stderrors.Is(err, errDigestDrift) {
				return false, nil
			}
			return false, err
		}
	}
	return true, nil
}

func (j *Journal) resetStateKeepReader() {
	j.seq = 0
	clear(j.workingSet)
	j.order = j.order[:0]
	j.rows = j.rows[:0]
	j.secondary.Clear()
	j.warmPrefixInstalled = false
}

// fallbackToDense discards the derived warm index and rebuilds authoritative state via dense
// streaming replay of journal.jsonl, scheduling forced index self-healing on writable Close().
func (j *Journal) fallbackToDense() error {
	if !j.warmPrefixInstalled {
		return nil
	}
	complete := j.size
	if j.snapshotLimitOffset != nil {
		complete = *j.snapshotLimitOffset
	}
	j.resetStateKeepReader()

	var replayErr error
	if j.initialData != nil {
		replayErr = j.streamColdFromInitialData(int(complete), nil)
	} else {
		replayErr = j.streamRangeFromReader(0, complete, nil)
	}
	if replayErr != nil {
		j.faulted = true
		return replayErr
	}
	if !j.readOnly {
		j.derived.published = false
		j.derived.frontierSeq = 0
		j.derived.frontierOffset = 0
		j.derived.pendingBatches = j.seq
		j.derived.pendingBytes = j.size
		j.derived.force = true
	}
	return nil
}

func (j *Journal) streamRangeFromReader(startOffset, endOffset uint64, cancelFlag *atomic.Bool) error {
	err := j.streamRangeFromReaderInner(startOffset, endOffset, cancelFlag)
	if stderrors.Is(err, errDigestDrift) {
		return corruptSessionError()
	}
	return err
}

func (j *Journal) streamRangeFromReaderInner(startOffset, endOffset uint64, cancelFlag *atomic.Bool) error {
	if startOffset >= endOffset {
		return nil
	}
	pos := startOffset
	lineStartOffset := startOffset
	var pending []byte
	chunk := make([]byte, streamChunkBytes)

	for pos < endOffset {
		if checkCancelled(cancelFlag) {
			return errors.NewService("operation-cancelled", 499, "", nil)
		}
		if j.reader == nil {
			return storageFailedError(nil)
		}
		toRead := int(min(endOffset-pos, uint64(streamChunkBytes)))
		read, err := readExactAtFull(j.reader, chunk[:toRead], pos)
		if err != nil {
			return storageFailedError(err)
		}
		if read == 0 {
			return corruptSessionError()
		}
		pos += uint64(read)

		slice := chunk[:read]
		for {
			nlIdx := bytes.IndexByte(slice, '\n')
			if nlIdx < 0 {
				break
			}
			seg := slice[:nlIdx+1]
			if len(pending)+len(seg) > MaxRecordBytes {
				return corruptSessionError()
			}
			var lineBytes []byte
			if len(pending) == 0 {
				lineBytes = bytes.Clone(seg)
			} else {
				pending = append(pending, seg...)
				lineBytes = pending
				pending = nil
			}
			lineLen := uint64(len(lineBytes))
			if err := j.replaySingleLine(lineBytes, lineStartOffset); err != nil {
				return err
			}
			lineStartOffset += lineLen
			slice = slice[nlIdx+1:]
		}
		if len(slice) > 0 {
			if len(pending)+len(slice) > MaxRecordBytes {
				return corruptSessionError()
			}
			pending = append(pending, slice...)
		}
	}
	if len(pending) > 0 {
		return corruptSessionError()
	}
	return nil
}

func (j *Journal) streamColdFromInitialData(complete int, cancelFlag *atomic.Bool) error {
	offset := 0
	for offset < complete {
		if checkCancelled(cancelFlag) {
			return errors.NewService("operation-cancelled", 499, "", nil)
		}
		rel := bytes.IndexByte(j.initialData[offset:complete], '\n')
		if rel < 0 {
			return corruptSessionError()
		}
		lineBytes := j.initialData[offset : offset+rel+1]
		if err := j.replaySingleLine(lineBytes, uint64(offset)); err != nil {
			if stderrors.Is(err, errDigestDrift) {
				return corruptSessionError()
			}
			return err
		}
		offset += len(lineBytes)
	}
	return nil
}

func (j *Journal) replaySingleLine(lineWithLF []byte, offset uint64) error {
	if len(lineWithLF) == 0 || lineWithLF[len(lineWithLF)-1] != '\n' {
		return corruptSessionError()
	}
	rowLine, err := decodeLine(lineWithLF[:len(lineWithLF)-1], j.seq+1)
	if err != nil {
		return err
	}
	reqBodyRefs := extractPhysicalRequestResultBodyRefs(rowLine.Changes)
	logical, err := j.decodeLogicalBatchOnce(rowLine.Changes)
	if err != nil {
		return err
	}
	indexRow, err := j.buildRowFromLogical(j.seq+1, offset, lineWithLF, logical, reqBodyRefs)
	if err != nil {
		return err
	}
	j.commitRowInMemory(indexRow, logical)
	return nil
}

func (j *Journal) decodeLogicalBatchOnce(changes []Change) ([]Change, error) {
	refIDs := collectCodecRefs(changes)
	inBatch := make(map[string]struct{}, len(changes))
	for _, ch := range changes {
		inBatch[ch.ID] = struct{}{}
	}
	refRecords := make(map[string]any, len(refIDs))
	for refID := range refIDs {
		if _, same := inBatch[refID]; same {
			continue
		}
		val, found, err := j.getRecordForCodecAtOrBeforeOnce(refID, nil)
		if err != nil {
			return nil, err
		}
		if found {
			refRecords[refID] = val
		}
	}
	return decodeResponseChanges(changes, refRecords, j.path, j.artifactsDirOverride)
}

func (j *Journal) decodeLogicalBatchWithFallback(changes []Change) ([]Change, error) {
	logical, err := j.decodeLogicalBatchOnce(changes)
	if err != nil && stderrors.Is(err, errDigestDrift) && j.warmPrefixInstalled {
		if fbErr := j.fallbackToDense(); fbErr != nil {
			return nil, fbErr
		}
		logical, err = j.decodeLogicalBatchOnce(changes)
	}
	if stderrors.Is(err, errDigestDrift) {
		return nil, corruptSessionError()
	}
	return logical, err
}

func (j *Journal) getRecordForCodec(id string) (any, bool, error) {
	val, found, err := j.getRecordForCodecAtOrBeforeOnce(id, nil)
	if err != nil && stderrors.Is(err, errDigestDrift) && j.warmPrefixInstalled {
		if fbErr := j.fallbackToDense(); fbErr != nil {
			return nil, false, fbErr
		}
		val, found, err = j.getRecordForCodecAtOrBeforeOnce(id, nil)
	}
	if stderrors.Is(err, errDigestDrift) {
		return nil, false, corruptSessionError()
	}
	return val, found, err
}

func (j *Journal) getRecordForCodecAtOrBeforeOnce(id string, maxSeq *uint64) (any, bool, error) {
	if reqRef, ok := strings.CutPrefix(id, records.RequestPrefix); ok {
		return j.readRequestShallowStub(reqRef, maxSeq)
	}
	var seq uint64
	if maxSeq == nil {
		if val, ok := j.workingSet[id]; ok {
			return util.DeepCloneJSON(val), true, nil
		}
		s, ok := j.secondary.LatestLiveSeq[id]
		if !ok {
			return nil, false, nil
		}
		seq = s
	} else {
		slots := j.secondary.VersionSeqs[id]
		found := false
		for i := len(slots) - 1; i >= 0; i-- {
			if slots[i].Seq <= *maxSeq {
				seq = slots[i].Seq
				found = true
				break
			}
		}
		if !found {
			return nil, false, nil
		}
	}
	val, err := j.readRecordAtSeqOnce(seq, id)
	if err != nil {
		return nil, false, err
	}
	if val == nil {
		return nil, false, nil
	}
	return val, true, nil
}

// readRawLineAt reads and SHA-256-verifies a single raw physical JSONL line at commit seq.
// Mid-log tampering fails immediately with 503 corrupt-session.
func (j *Journal) readRawLineAt(seq uint64) (*IndexRow, *JournalLine, error) {
	if seq == 0 || int(seq) > len(j.rows) {
		return nil, nil, corruptSessionError()
	}
	row := &j.rows[seq-1]
	if row.Seq != seq {
		return nil, nil, corruptSessionError()
	}
	end := row.Offset + row.Length
	if end < row.Offset {
		return nil, nil, corruptSessionError()
	}
	if j.snapshotLimitOffset != nil && end > *j.snapshotLimitOffset {
		return nil, nil, corruptSessionError()
	}

	var buf []byte
	if j.initialData != nil {
		if end > uint64(len(j.initialData)) {
			return nil, nil, corruptSessionError()
		}
		buf = j.initialData[row.Offset:end]
	} else {
		if j.reader == nil {
			return nil, nil, corruptSessionError()
		}
		buf = make([]byte, row.Length)
		read, err := readExactAtFull(j.reader, buf, row.Offset)
		j.preadCount.Add(1)
		if err != nil || read != len(buf) {
			return nil, nil, corruptSessionError()
		}
	}

	if len(buf) == 0 || buf[len(buf)-1] != '\n' || util.SHA256Hex(buf) != row.Digest {
		return nil, nil, corruptSessionError()
	}
	parsed, err := decodeLine(buf[:len(buf)-1], seq)
	if err != nil {
		return nil, nil, err
	}
	return row, parsed, nil
}

func (j *Journal) resolveGlobalRequestSeq(reqKey string, maxSeq *uint64) (uint64, bool) {
	if maxSeq != nil {
		if slots := j.secondary.VersionSeqs[reqKey]; len(slots) > 0 {
			for i := len(slots) - 1; i >= 0; i-- {
				s := slots[i].Seq
				if s > *maxSeq {
					continue
				}
				if int(s) >= 1 && int(s) <= len(j.rows) {
					if dig, ok := j.rows[s-1].IDDigest(reqKey); ok && dig != NullValueDigest {
						return s, true
					}
				}
			}
		}
	}
	s, ok := j.secondary.LatestRequestSeq[reqKey]
	return s, ok
}

// ReadRequestResultWithOwner performs O(1) global shallow hydration of `request:<requestRef>.result`
// (at most 1 journal line + 1 external resultBody artifact, NEVER expanding request.messages).
func (j *Journal) ReadRequestResultWithOwner(requestRef string, maxSeq *uint64) (ownerCID, ownerTID string, result map[string]any, err error) {
	reqKey := records.RequestKey(requestRef)
	seq, ok := j.resolveGlobalRequestSeq(reqKey, maxSeq)
	if !ok {
		return "", "", nil, corruptSessionError()
	}
	_, parsed, err := j.readRawLineAt(seq)
	if err != nil {
		return "", "", nil, err
	}
	var reqVal any
	found := false
	for _, ch := range parsed.Changes {
		if ch.ID == reqKey {
			reqVal = ch.Value
			found = true
			break
		}
	}
	if !found {
		return "", "", nil, corruptSessionError()
	}
	res, err := decodeRequestResultShallow(reqKey, reqVal, j.path, j.artifactsDirOverride)
	if err != nil {
		return "", "", nil, err
	}
	if obj, ok := reqVal.(map[string]any); ok {
		if owner, ok := obj["owner"].(map[string]any); ok {
			ownerCID, _ = owner["conversationId"].(string)
			ownerTID, _ = owner["turnId"].(string)
		}
	}
	return ownerCID, ownerTID, res, nil
}

// ReadRequestResult performs O(1) shallow hydration of `request:<requestRef>.result`.
func (j *Journal) ReadRequestResult(requestRef string) (map[string]any, error) {
	_, _, res, err := j.ReadRequestResultWithOwner(requestRef, nil)
	return res, err
}

func (j *Journal) readRequestShallowStub(requestRef string, maxSeq *uint64) (any, bool, error) {
	reqKey := records.RequestKey(requestRef)
	seq, ok := j.resolveGlobalRequestSeq(reqKey, maxSeq)
	if !ok {
		return nil, false, nil
	}
	_, parsed, err := j.readRawLineAt(seq)
	if err != nil {
		return nil, false, err
	}
	var reqVal any
	found := false
	for _, ch := range parsed.Changes {
		if ch.ID == reqKey {
			reqVal = ch.Value
			found = true
			break
		}
	}
	if !found || reqVal == nil {
		return nil, false, nil
	}
	reqObj, ok := reqVal.(map[string]any)
	if !ok || reqObj == nil {
		return nil, false, corruptSessionError()
	}
	stub := map[string]any{
		"requestRef": requestRef,
	}
	if owner, exists := reqObj["owner"]; exists {
		stub["owner"] = util.DeepCloneJSON(owner)
	}
	if reqObj["result"] != nil || hasKey(reqObj, "resultBody") {
		hydrated, err := decodeRequestResultShallow(reqKey, reqObj, j.path, j.artifactsDirOverride)
		if err != nil {
			return nil, false, err
		}
		stub["result"] = hydrated
	}
	return stub, true, nil
}

// ReadRequestAnnouncedToolPool reads `request:<requestRef>.announcedToolPool` via at most 1 shallow line pread.
func (j *Journal) ReadRequestAnnouncedToolPool(requestRef string) (map[string]any, error) {
	reqKey := records.RequestKey(requestRef)
	seq, ok := j.secondary.LatestRequestSeq[reqKey]
	if !ok {
		return nil, nil
	}
	_, parsed, err := j.readRawLineAt(seq)
	if err != nil {
		return nil, err
	}
	for _, ch := range parsed.Changes {
		if ch.ID != reqKey {
			continue
		}
		reqObj, ok := ch.Value.(map[string]any)
		if !ok || reqObj == nil {
			return nil, nil
		}
		if pool, ok := reqObj["announcedToolPool"].(map[string]any); ok {
			cloned, _ := util.DeepCloneJSON(pool).(map[string]any)
			return cloned, nil
		}
		return nil, nil
	}
	return nil, nil
}

// ReadRecordAtSeq reads and SHA-256-verifies logical record (seq, id) via on-demand shallow pread.
//
//   - Mid-log journal.jsonl tampering (`lineDigest` mismatch) or missing/corrupt external `resultBody`
//     artifact fails immediately with 503 corrupt-session.
//   - If the raw JSONL line SHA-256 is valid and hydration succeeds, yet the warm sidecar index
//     `valueDigest` disagrees, automatically discards the warm index, runs dense full replay
//     (`fallbackToDense`), schedules writable index self-heal on Close(), and retries cleanly.
func (j *Journal) ReadRecordAtSeq(seq uint64, id string) (any, error) {
	val, err := j.readRecordAtSeqOnce(seq, id)
	if err != nil && stderrors.Is(err, errDigestDrift) && j.warmPrefixInstalled {
		if fbErr := j.fallbackToDense(); fbErr != nil {
			return nil, fbErr
		}
		val, err = j.readRecordAtSeqOnce(seq, id)
	}
	if stderrors.Is(err, errDigestDrift) {
		return nil, corruptSessionError()
	}
	return val, err
}

func (j *Journal) readRecordAtSeqOnce(seq uint64, id string) (any, error) {
	if latestSeq, ok := j.secondary.LatestLiveSeq[id]; ok && latestSeq == seq {
		if val, inWS := j.workingSet[id]; inWS {
			return util.DeepCloneJSON(val), nil
		}
	}
	row, parsed, err := j.readRawLineAt(seq)
	if err != nil {
		return nil, err
	}

	var matched *Change
	for i := range parsed.Changes {
		if parsed.Changes[i].ID == id {
			matched = &parsed.Changes[i]
			break
		}
	}
	if matched == nil {
		if j.warmPrefixInstalled {
			return nil, errDigestDrift
		}
		return nil, corruptSessionError()
	}

	var logical any
	rawVal := matched.Value
	if rawVal == nil {
		logical = nil
	} else if rawObj, isObj := rawVal.(map[string]any); isObj && rawObj != nil {
		switch {
		case isMessageKey(id) && hasKey(rawObj, "responseRef"):
			rref, ok := rawObj["responseRef"].(string)
			if !ok || rref == "" {
				return nil, corruptSessionError()
			}
			ownerCID, _, res, err := j.resolveRequestResultWithSameLine(parsed.Changes, rref, seq)
			if err != nil {
				return nil, err
			}
			hydrated, err := hydrateSingleMessageShallow(id, rawObj, ownerCID, res)
			if err != nil {
				return nil, err
			}
			logical = hydrated
		case isTurnKey(id) && hasKey(rawObj, "responseRef"):
			rref, ok := rawObj["responseRef"].(string)
			if !ok || rref == "" {
				return nil, corruptSessionError()
			}
			ownerCID, ownerTID, res, err := j.resolveRequestResultWithSameLine(parsed.Changes, rref, seq)
			if err != nil {
				return nil, err
			}
			hydrated, err := hydrateSingleTurnShallow(id, rawObj, ownerCID, ownerTID, res)
			if err != nil {
				return nil, err
			}
			logical = hydrated
		case strings.HasPrefix(id, records.AttemptPrefix) && hasKey(rawObj, "responseRef"):
			rref, ok := rawObj["responseRef"].(string)
			if !ok || rref == "" {
				return nil, corruptSessionError()
			}
			_, _, res, err := j.resolveRequestResultWithSameLine(parsed.Changes, rref, seq)
			if err != nil {
				return nil, err
			}
			hydrated, err := hydrateSingleAttemptShallow(id, rawObj, res)
			if err != nil {
				return nil, err
			}
			logical = hydrated
		case strings.HasPrefix(id, records.RequestPrefix):
			single := []Change{*matched}
			refIDs := collectCodecRefs(single)
			refRecords := make(map[string]any, len(refIDs))
			seqCopy := seq
			for rid := range refIDs {
				if rid == id {
					continue
				}
				v, found, err := j.getRecordForCodecAtOrBeforeOnce(rid, &seqCopy)
				if err != nil {
					return nil, err
				}
				if found {
					refRecords[rid] = v
				}
			}
			decoded, err := decodeResponseChanges(single, refRecords, j.path, j.artifactsDirOverride)
			if err != nil {
				return nil, err
			}
			if len(decoded) == 0 {
				return nil, corruptSessionError()
			}
			logical = decoded[0].Value
		default:
			logical = util.DeepCloneJSON(rawVal)
		}
	} else {
		logical = util.DeepCloneJSON(rawVal)
	}

	// Verify logical value digest against IndexRow (line SHA-256 already verified above).
	expectedDig, ok := row.IDDigest(id)
	if !ok {
		if j.warmPrefixInstalled {
			return nil, errDigestDrift
		}
		return nil, corruptSessionError()
	}
	actualDig, err := valueDigest(logical)
	if err != nil {
		return nil, corruptSessionError()
	}
	if actualDig != expectedDig {
		if j.warmPrefixInstalled {
			return nil, errDigestDrift
		}
		return nil, corruptSessionError()
	}
	return logical, nil
}

func (j *Journal) resolveRequestResultWithSameLine(sameLineChanges []Change, requestRef string, atSeq uint64) (ownerCID, ownerTID string, result map[string]any, err error) {
	reqKey := records.RequestKey(requestRef)
	for _, ch := range sameLineChanges {
		if ch.ID != reqKey {
			continue
		}
		reqObj, ok := ch.Value.(map[string]any)
		if !ok || reqObj == nil {
			continue
		}
		res, err := decodeRequestResultShallow(reqKey, reqObj, j.path, j.artifactsDirOverride)
		if err != nil {
			return "", "", nil, err
		}
		if owner, ok := reqObj["owner"].(map[string]any); ok {
			ownerCID, _ = owner["conversationId"].(string)
			ownerTID, _ = owner["turnId"].(string)
		}
		return ownerCID, ownerTID, res, nil
	}
	seqCopy := atSeq
	return j.ReadRequestResultWithOwner(requestRef, &seqCopy)
}

func (j *Journal) repairTail(tail []byte, completeOffset uint64) error {
	rowLine, err := decodeLine(tail, j.seq+1)
	if err != nil {
		return j.truncateTail(completeOffset)
	}
	reqBodyRefs := extractPhysicalRequestResultBodyRefs(rowLine.Changes)
	logical, err := j.decodeLogicalBatchWithFallback(rowLine.Changes)
	if err != nil {
		return err
	}
	if err := j.writeLine([]byte{'\n'}); err != nil {
		return err
	}
	lineWithLF := make([]byte, len(tail)+1)
	copy(lineWithLF, tail)
	lineWithLF[len(tail)] = '\n'

	indexRow, err := j.buildRowFromLogical(j.seq+1, completeOffset, lineWithLF, logical, reqBodyRefs)
	if err != nil {
		return err
	}
	j.commitRowInMemory(indexRow, logical)
	j.size = completeOffset + uint64(len(lineWithLF))
	return nil
}

func (j *Journal) truncateTail(size uint64) error {
	f, err := os.OpenFile(j.path, os.O_WRONLY, 0o644)
	if err != nil {
		return storageFailedError(err)
	}
	defer f.Close()
	if err := f.Truncate(int64(size)); err != nil {
		return storageFailedError(err)
	}
	if err := f.Sync(); err != nil {
		return storageFailedError(err)
	}
	j.size = size
	return nil
}

func (j *Journal) settleDerived(verdict *SourceVerdict) {
	if verdict != nil && verdict.Accepted != nil {
		j.derived.published = true
		j.derived.frontierSeq = verdict.Accepted.FrontierSeq
		j.derived.frontierOffset = verdict.Accepted.FrontierOffset
		j.derived.lastGeneration = verdict.Accepted.Manifest.Index.Generation
	}
	var fOff, fSeq uint64
	if j.derived.published {
		fOff = j.derived.frontierOffset
		fSeq = j.derived.frontierSeq
	}
	if j.size > fOff {
		j.derived.pendingBytes = j.size - fOff
	} else {
		j.derived.pendingBytes = 0
	}
	if j.seq > fSeq {
		j.derived.pendingBatches = j.seq - fSeq
	} else {
		j.derived.pendingBatches = 0
	}
}

func (j *Journal) advancePublication(bytesWritten uint64) {
	j.size += bytesWritten
	j.derived.pendingBytes += bytesWritten
	j.derived.pendingBatches++
	if !j.derived.force &&
		j.derived.pendingBytes < PublishPendingBytes &&
		j.derived.pendingBatches < PublishPendingBatches {
		return
	}
	j.publishDerived()
}

func (j *Journal) isCurrentSchemaIndexable() bool {
	meta, ok := j.workingSet[records.SessionMetaKey].(map[string]any)
	if !ok || meta == nil {
		return false
	}
	ver, ok := util.ParseSafeNonNegInt(meta["schemaVersion"])
	return ok && ver == records.SessionSchemaVersion
}

func (j *Journal) publishDerived() {
	if j.readOnly || j.faulted || j.handle == nil || len(j.rows) == 0 {
		return
	}
	if !j.isCurrentSchemaIndexable() {
		j.derived.force = false
		return
	}
	if !j.derived.force && j.derived.pendingBatches == 0 && j.derived.published {
		return
	}
	j.derived.force = false
	_ = j.publishDerivedInner()
}

func (j *Journal) publishDerivedInner() error {
	ws := j.currentGenerationWorkingSet()
	genBytes, err := serializeGeneration(j.rows, &ws)
	if err != nil {
		return storageFailedError(err)
	}
	stat := observePathMetadata(j.path)
	summary := j.ComputeSummary()
	manifest, err := buildManifest(j.path, j.rows, genBytes, stat, j.sessionIDOverride, summary)
	if err != nil {
		return storageFailedError(err)
	}
	idxDir := indexDirectoryFor(j.path, j.indexDirOverride)
	if err := writeGenerationFile(idxDir, manifest.Index.Generation, genBytes); err != nil {
		return storageFailedError(err)
	}
	if err := publishManifestFile(idxDir, manifest); err != nil {
		return storageFailedError(err)
	}
	prevGen := j.derived.lastGeneration
	cleanupGenerations(idxDir, manifest.Index.Generation, prevGen)

	j.derived.published = true
	j.derived.frontierSeq = manifest.Frontier.Seq
	j.derived.frontierOffset = manifest.Frontier.Offset
	j.derived.lastGeneration = manifest.Index.Generation
	j.derived.pendingBytes = 0
	j.derived.pendingBatches = 0
	return nil
}
