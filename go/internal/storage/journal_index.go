package storage

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	stderrors "errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// IndexVersion is the on-disk derived sidecar index schema version (`journal-v10`).
	IndexVersion uint64 = 10
	// ValidationFamily identifies the v10 sidecar verification family in manifest.json.
	ValidationFamily = "journal-v10"
	// RetainGenerations is the number of recent `.idx` generation files retained in index/g/.
	RetainGenerations = 2
	// PublishPendingBytes triggers sidecar index publication once >= 1 MiB of unindexed log accumulates.
	PublishPendingBytes uint64 = 1_048_576
	// PublishPendingBatches triggers sidecar index publication once >= 128 unindexed batches accumulate.
	PublishPendingBatches uint64 = 128
	// MaxLineWindow bounds single-line reads from a journal file (1 MiB + 1 byte).
	MaxLineWindow uint64 = MaxRecordBytes + 1

	// NullValueDigest is SHA-256 of canonical JSON "null", identifying tombstones in IndexRow.IDs.
	NullValueDigest = "74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b"
)

// IndexIDDigest pairs one committed key with SHA-256 of its canonical logical JSON value.
type IndexIDDigest struct {
	ID     string
	Digest string
}

// IndexRow is one verified commit entry stored in `index/g/<sha256>.idx` and in-memory Journal.rows.
type IndexRow struct {
	Seq    uint64
	Offset uint64
	Length uint64
	Digest string
	IDs    []IndexIDDigest
	Meta   records.RowMeta
}

// IDDigest returns the last recorded canonical logical value digest for id in this row.
func (r *IndexRow) IDDigest(id string) (string, bool) {
	for i := len(r.IDs) - 1; i >= 0; i-- {
		if r.IDs[i].ID == id {
			return r.IDs[i].Digest, true
		}
	}
	return "", false
}

// GenerationWorkingSet is the bounded working-set snapshot stored on the trailing line of `.idx`.
type GenerationWorkingSet struct {
	Records                        map[string]any
	MaxPendingDirectiveSeq         uint64
	MaxScheduleTerminalOrderByTurn map[string]uint64
}

// ManifestSummary is the deterministic O(1) session summary persisted in index/manifest.json.
type ManifestSummary struct {
	CreatedAt                 string
	UpdatedAt                 string
	RootProfileID             string
	ForegroundConversationID  string
	ConversationMessageCounts map[string]uint64
	Metadata                  map[string]any
	ActiveBranchID            string
}

func (s ManifestSummary) toMap() map[string]any {
	counts := make(map[string]any, len(s.ConversationMessageCounts))
	for cid, cnt := range s.ConversationMessageCounts {
		counts[cid] = cnt
	}
	obj := map[string]any{
		"createdAt":                 s.CreatedAt,
		"updatedAt":                 s.UpdatedAt,
		"rootProfileId":             s.RootProfileID,
		"foregroundConversationId":  s.ForegroundConversationID,
		"conversationMessageCounts": counts,
	}
	if s.Metadata != nil {
		obj["metadata"] = s.Metadata
	}
	if s.ActiveBranchID != "" {
		obj["activeBranchId"] = s.ActiveBranchID
	}
	return obj
}

func manifestSummaryFromMap(val any) (ManifestSummary, bool) {
	obj, ok := val.(map[string]any)
	if !ok || obj == nil {
		return ManifestSummary{}, false
	}
	createdAt, ok1 := obj["createdAt"].(string)
	updatedAt, ok2 := obj["updatedAt"].(string)
	rootProfileID, ok3 := obj["rootProfileId"].(string)
	fgCID, ok4 := obj["foregroundConversationId"].(string)
	countsObj, ok5 := obj["conversationMessageCounts"].(map[string]any)
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 {
		return ManifestSummary{}, false
	}
	counts := make(map[string]uint64, len(countsObj))
	for cid, rawCnt := range countsObj {
		cnt, ok := util.ParseSafeNonNegInt(rawCnt)
		if !ok {
			return ManifestSummary{}, false
		}
		counts[cid] = cnt
	}
	var metadata map[string]any
	if rawMeta, exists := obj["metadata"]; exists && rawMeta != nil {
		m, ok := rawMeta.(map[string]any)
		if !ok {
			return ManifestSummary{}, false
		}
		metadata, _ = util.DeepCloneJSON(m).(map[string]any)
	}
	var activeBranchID string
	if rawBid, exists := obj["activeBranchId"]; exists && rawBid != nil {
		bid, ok := rawBid.(string)
		if !ok {
			return ManifestSummary{}, false
		}
		activeBranchID = bid
	}
	return ManifestSummary{
		CreatedAt:                 createdAt,
		UpdatedAt:                 updatedAt,
		RootProfileID:             rootProfileID,
		ForegroundConversationID:  fgCID,
		ConversationMessageCounts: counts,
		Metadata:                  metadata,
		ActiveBranchID:            activeBranchID,
	}, true
}

// Manifest is the derived `index/manifest.json` metadata descriptor.
type Manifest struct {
	IndexVersion uint64
	Session      ManifestSession
	Frontier     ManifestFrontier
	Index        ManifestIndex
	Verification ManifestVerification
	Summary      ManifestSummary
}

type ManifestSession struct {
	SessionID                  string
	SchemaVersion              uint64
	InitializationCommitDigest string
}

type ManifestFrontier struct {
	Seq           uint64
	Offset        uint64
	LineDigest    string
	SizeAtPublish uint64
	MtimeNS       *string
	CtimeNS       *string
}

type ManifestIndex struct {
	Generation string
	SHA256     string
	Bytes      uint64
}

type ManifestVerification struct {
	Family      string
	StateDigest string
}

func (m *Manifest) toBytes() ([]byte, error) {
	var mtimeVal any
	if m.Frontier.MtimeNS != nil {
		mtimeVal = *m.Frontier.MtimeNS
	}
	var ctimeVal any
	if m.Frontier.CtimeNS != nil {
		ctimeVal = *m.Frontier.CtimeNS
	}
	return util.CanonicalJSONBytes(map[string]any{
		"indexVersion": m.IndexVersion,
		"session": map[string]any{
			"sessionId":                  m.Session.SessionID,
			"schemaVersion":              m.Session.SchemaVersion,
			"initializationCommitDigest": m.Session.InitializationCommitDigest,
		},
		"frontier": map[string]any{
			"seq":           m.Frontier.Seq,
			"offset":        m.Frontier.Offset,
			"lineDigest":    m.Frontier.LineDigest,
			"sizeAtPublish": m.Frontier.SizeAtPublish,
			"mtimeNs":       mtimeVal,
			"ctimeNs":       ctimeVal,
		},
		"index": map[string]any{
			"generation": m.Index.Generation,
			"sha256":     m.Index.SHA256,
			"bytes":      m.Index.Bytes,
		},
		"verification": map[string]any{
			"family":      m.Verification.Family,
			"stateDigest": m.Verification.StateDigest,
		},
		"summary": m.Summary.toMap(),
	})
}

func parseManifest(data []byte) (*Manifest, bool) {
	raw, err := util.DecodeStrictJSON(data)
	if err != nil {
		return nil, false
	}
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return nil, false
	}
	sessObj, ok1 := obj["session"].(map[string]any)
	frontObj, ok2 := obj["frontier"].(map[string]any)
	idxObj, ok3 := obj["index"].(map[string]any)
	verObj, ok4 := obj["verification"].(map[string]any)
	summary, ok5 := manifestSummaryFromMap(obj["summary"])
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 {
		return nil, false
	}

	idxVer, ok := util.ParseSafeNonNegInt(obj["indexVersion"])
	if !ok {
		return nil, false
	}
	sid, ok1 := sessObj["sessionId"].(string)
	sver, ok2 := util.ParseSafeNonNegInt(sessObj["schemaVersion"])
	initDig, ok3 := sessObj["initializationCommitDigest"].(string)
	if !ok1 || !ok2 || !ok3 {
		return nil, false
	}

	fSeq, ok1 := util.ParseSafeNonNegInt(frontObj["seq"])
	fOff, ok2 := util.ParseSafeNonNegInt(frontObj["offset"])
	fDig, ok3 := frontObj["lineDigest"].(string)
	fSize, ok4 := util.ParseSafeNonNegInt(frontObj["sizeAtPublish"])
	mtimeNS, ok5 := optNullableString(frontObj, "mtimeNs")
	ctimeNS, ok6 := optNullableString(frontObj, "ctimeNs")
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 {
		return nil, false
	}

	gen, ok1 := idxObj["generation"].(string)
	sha, ok2 := idxObj["sha256"].(string)
	sz, ok3 := util.ParseSafeNonNegInt(idxObj["bytes"])
	if !ok1 || !ok2 || !ok3 {
		return nil, false
	}

	fam, ok1 := verObj["family"].(string)
	stateDig, ok2 := verObj["stateDigest"].(string)
	if !ok1 || !ok2 {
		return nil, false
	}

	m := &Manifest{
		IndexVersion: idxVer,
		Session: ManifestSession{
			SessionID:                  sid,
			SchemaVersion:              sver,
			InitializationCommitDigest: initDig,
		},
		Frontier: ManifestFrontier{
			Seq:           fSeq,
			Offset:        fOff,
			LineDigest:    fDig,
			SizeAtPublish: fSize,
			MtimeNS:       mtimeNS,
			CtimeNS:       ctimeNS,
		},
		Index: ManifestIndex{
			Generation: gen,
			SHA256:     sha,
			Bytes:      sz,
		},
		Verification: ManifestVerification{
			Family:      fam,
			StateDigest: stateDig,
		},
		Summary: summary,
	}
	if !manifestShapeValid(m) {
		return nil, false
	}
	return m, true
}

func manifestShapeValid(m *Manifest) bool {
	return m.IndexVersion <= util.MaxSafeInt &&
		m.Session.SessionID != "" &&
		util.IsValidArtifactRef(m.Session.InitializationCommitDigest) &&
		m.Frontier.Seq >= 1 && m.Frontier.Seq <= util.MaxSafeInt &&
		m.Frontier.Offset >= 1 && m.Frontier.Offset <= util.MaxSafeInt &&
		util.IsValidArtifactRef(m.Frontier.LineDigest) &&
		m.Frontier.SizeAtPublish >= 1 && m.Frontier.SizeAtPublish <= util.MaxSafeInt &&
		util.IsValidArtifactRef(m.Index.Generation) &&
		util.IsValidArtifactRef(m.Index.SHA256) &&
		m.Index.Bytes >= 1 && m.Index.Bytes <= util.MaxSafeInt &&
		util.IsValidArtifactRef(m.Verification.StateDigest)
}

func optNullableString(obj map[string]any, key string) (*string, bool) {
	raw, exists := obj[key]
	if !exists {
		return nil, false
	}
	if raw == nil {
		return nil, true
	}
	s, ok := raw.(string)
	if !ok {
		return nil, false
	}
	return &s, true
}

// SourceObservation captures size and OS timestamps of a journal file for sidecar index classification.
type SourceObservation struct {
	Size    uint64
	MtimeNS *string
	CtimeNS *string
}

// ClassifyOptions configures sidecar index classification.
type ClassifyOptions struct {
	VerifyIndex bool
	StatSignals bool
	File        *os.File
	From        []byte
	IndexDir    string
	SessionID   string
}

// RejectReason identifies why a derived sidecar index was rejected.
type RejectReason uint8

const (
	RejectNone RejectReason = iota
	RejectNoManifest
	RejectMalformedManifest
	RejectUnsupportedVersion
	RejectSessionMismatch
	RejectInitializationMismatch
	RejectFrontierBeyondFile
	RejectFrontierLineMismatch
	RejectMtimeChanged
	RejectCtimeChanged
	RejectGenerationMissing
	RejectGenerationDigestMismatch
	RejectGenerationMalformed
	RejectStateDigestMismatch
)

// AcceptedSource holds a verified sidecar index ready for warm prefix installation.
type AcceptedSource struct {
	FrontierSeq    uint64
	FrontierOffset uint64
	Manifest       *Manifest
	Rows           []IndexRow
	WorkingSet     *GenerationWorkingSet
}

// SourceVerdict is the outcome of classifySource.
type SourceVerdict struct {
	Accepted *AcceptedSource
	Reason   RejectReason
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
	var lastByte [1]byte
	n, err := readExactAtFull(f, lastByte[:], length-1)
	if err != nil {
		return 0, err
	}
	if n == 1 && lastByte[0] == '\n' {
		return length, nil
	}
	const chunkSize uint64 = 64 * 1024
	buf := make([]byte, chunkSize)
	end := length
	for end > 0 {
		var start uint64
		if end > chunkSize {
			start = end - chunkSize
		}
		toRead := int(end - start)
		read, err := readExactAtFull(f, buf[:toRead], start)
		if err != nil {
			return 0, err
		}
		if pos := bytes.LastIndexByte(buf[:read], '\n'); pos >= 0 {
			return start + uint64(pos) + 1, nil
		}
		end = start
	}
	return 0, nil
}

func readFirstLineFromFile(f *os.File, limit uint64) ([]byte, bool, error) {
	winLen := min(limit, MaxLineWindow)
	if winLen == 0 {
		return nil, false, nil
	}
	buf := make([]byte, winLen)
	read, err := readExactAtFull(f, buf, 0)
	if err != nil {
		return nil, false, err
	}
	buf = buf[:read]
	nl := bytes.IndexByte(buf, '\n')
	if nl < 0 {
		return nil, false, nil
	}
	return buf[:nl+1], true, nil
}

func indexDirectoryFor(journalPath, explicitDir string) string {
	if explicitDir != "" {
		return explicitDir
	}
	name := filepath.Base(journalPath)
	stem := strings.TrimSuffix(name, ".jsonl")
	return filepath.Join(filepath.Dir(journalPath), stem+".index")
}

func expectedSessionID(journalPath, explicitSessionID string) string {
	if explicitSessionID != "" {
		return explicitSessionID
	}
	name := filepath.Base(journalPath)
	return strings.TrimSuffix(name, filepath.Ext(name))
}

func valueDigest(val any) (string, error) {
	if val == nil {
		return NullValueDigest, nil
	}
	raw, err := util.CanonicalJSONBytes(val)
	if err != nil {
		return "", err
	}
	return util.SHA256Hex(raw), nil
}

func foldStateDigest(entries []IndexIDDigest) string {
	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b IndexIDDigest) int {
		return cmp.Compare(a.ID, b.ID)
	})
	h := sha256.New()
	for _, e := range sorted {
		h.Write([]byte(e.ID))
		h.Write([]byte{'\t'})
		h.Write([]byte(e.Digest))
		h.Write([]byte{'\n'})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func foldRowsLatestMap(rows []IndexRow, throughSeq uint64) map[string]string {
	latest := make(map[string]string)
	for i := range rows {
		row := &rows[i]
		if row.Seq > throughSeq {
			continue
		}
		for _, pair := range row.IDs {
			latest[pair.ID] = pair.Digest
		}
	}
	return latest
}

func foldRowsLatest(rows []IndexRow, throughSeq uint64) string {
	latest := foldRowsLatestMap(rows, throughSeq)
	entries := make([]IndexIDDigest, 0, len(latest))
	for id, dig := range latest {
		entries = append(entries, IndexIDDigest{ID: id, Digest: dig})
	}
	return foldStateDigest(entries)
}

func observeFileMetadata(f *os.File, sizeOverride *uint64) SourceObservation {
	info, err := f.Stat()
	if err != nil {
		var sz uint64
		if sizeOverride != nil {
			sz = *sizeOverride
		}
		return SourceObservation{Size: sz}
	}
	mtime, ctime := fileTimestamps(info)
	sz := uint64(info.Size())
	if sizeOverride != nil {
		sz = *sizeOverride
	}
	return SourceObservation{Size: sz, MtimeNS: mtime, CtimeNS: ctime}
}

func observePathMetadata(journalPath string) SourceObservation {
	info, err := os.Stat(journalPath)
	if err != nil {
		return SourceObservation{}
	}
	mtime, ctime := fileTimestamps(info)
	return SourceObservation{
		Size:    uint64(info.Size()),
		MtimeNS: mtime,
		CtimeNS: ctime,
	}
}

// ==================== RowMeta Extraction & Serialization ====================

func extractPhysicalRequestResultBodyRefs(changes []Change) map[string]string {
	out := make(map[string]string)
	for _, ch := range changes {
		if !strings.HasPrefix(ch.ID, records.RequestPrefix) {
			continue
		}
		valObj, ok := ch.Value.(map[string]any)
		if !ok || valObj == nil {
			continue
		}
		rbObj, ok := valObj["resultBody"].(map[string]any)
		if !ok || rbObj == nil {
			continue
		}
		if aref, ok := rbObj["artifactRef"].(string); ok && util.IsValidArtifactRef(aref) {
			out[ch.ID] = aref
		}
	}
	return out
}

func extractSearchToolsAdmitted(callObj map[string]any) []string {
	if ev, ok := callObj["evidence"].(map[string]any); ok {
		if evVal, ok := ev["value"].(map[string]any); ok {
			if arr, ok := evVal["admitted"].([]any); ok {
				var out []string
				for _, item := range arr {
					if s, ok := item.(string); ok {
						out = append(out, s)
					}
				}
				return out
			}
		}
	}
	if rc, ok := callObj["receiptContent"].(string); ok && rc != "" {
		if parsed, err := util.DecodeStrictJSON([]byte(rc)); err == nil {
			if obj, ok := parsed.(map[string]any); ok {
				if arr, ok := obj["admitted"].([]any); ok {
					var out []string
					for _, item := range arr {
						if s, ok := item.(string); ok {
							out = append(out, s)
						}
					}
					return out
				}
			}
		}
	}
	return nil
}

func messageMetaFromLogical(cid string, index uint64, val map[string]any) records.MessageMeta {
	role, _ := val["role"].(string)
	var event string
	if role == "event" {
		if ev, ok := val["event"].(string); ok && ev != "" {
			event = ev
		}
	}
	var turnID *string
	if tid, ok := val["turnId"].(string); ok && tid != "" {
		turnID = &tid
	}
	var storedCreatedAt *string
	if ts, ok := val["createdAt"].(string); ok && ts != "" {
		storedCreatedAt = &ts
	}
	var createdAt *string
	if role != "tool" && storedCreatedAt != nil {
		ts := *storedCreatedAt
		createdAt = &ts
	}
	toolCalls, _ := val["toolCalls"].([]any)
	tcCount := uint64(len(toolCalls))
	contentBytes, preview := records.ExtractMessageTextStats(val, records.MaxPreviewChars)
	imageRefs := records.ExtractImageArtifactRefs(val["parts"])

	var callRef, callID, name string
	var isError *bool
	if role == "tool" {
		callRef, _ = val["callRef"].(string)
		callID, _ = val["callId"].(string)
		name, _ = val["name"].(string)
		if ie, ok := val["isError"].(bool); ok {
			isError = &ie
		}
	}

	var assistantToolCallRefs []string
	var responseRef string
	if role == "assistant" {
		for _, item := range toolCalls {
			tc, ok := item.(map[string]any)
			if !ok {
				continue
			}
			ref, _ := tc["callRef"].(string)
			if ref == "" {
				ref, _ = tc["id"].(string)
			}
			if ref != "" {
				assistantToolCallRefs = append(assistantToolCallRefs, ref)
			}
		}
		responseRef, _ = val["responseRef"].(string)
	}

	return records.MessageMeta{
		CID:                   cid,
		Index:                 index,
		Role:                  role,
		Event:                 event,
		TurnID:                turnID,
		CreatedAt:             createdAt,
		RawCreatedAt:          storedCreatedAt,
		HasToolCalls:          tcCount > 0,
		ToolCallCount:         tcCount,
		ContentBytes:          contentBytes,
		Preview:               preview,
		ImageArtifactRefs:     imageRefs,
		CallRef:               callRef,
		CallID:                callID,
		Name:                  name,
		IsError:               isError,
		AssistantToolCallRefs: assistantToolCallRefs,
		ResponseRef:           responseRef,
	}
}

func attemptMetaFromLogical(key string, val map[string]any, digest string) records.AttemptMeta {
	malformed := false
	keyReq, keyNum, hasSuffix, okKey := records.ParseAttemptKey(key)
	if !okKey {
		malformed = true
		keyReq = strings.TrimPrefix(key, records.AttemptPrefix)
	}

	requestRef := keyReq
	if rawReqRef, exists := val["requestRef"]; exists && rawReqRef != nil {
		if s, ok := rawReqRef.(string); ok && s != "" {
			if !malformed && keyReq != "" && s != keyReq {
				malformed = true
			}
			requestRef = s
		} else {
			malformed = true
		}
	}

	var number uint64
	if rawNum, exists := val["number"]; !exists || rawNum == nil {
		malformed = true
		if hasSuffix {
			number = keyNum
		}
	} else if n, ok := util.ParseSafeNonNegInt(rawNum); ok && n >= 1 {
		if hasSuffix && keyNum != n {
			malformed = true
		}
		number = n
	} else {
		malformed = true
		if hasSuffix {
			number = keyNum
		}
	}

	status, okStatus := val["status"].(string)
	if !okStatus || !slices.Contains(records.AttemptStatuses, status) {
		malformed = true
	}

	var usage records.UsageSnapshot
	if rawUsage, exists := val["usage"]; exists && rawUsage != nil {
		uMap, ok := rawUsage.(map[string]any)
		if !ok {
			malformed = true
		} else {
			for _, field := range records.UsageFields {
				rawV, hasField := uMap[field]
				if !hasField {
					continue
				}
				parsed, ok := util.ParseSafeNonNegInt(rawV)
				if !ok {
					malformed = true
					continue
				}
				v := parsed
				switch field {
				case "input":
					usage.Input = &v
				case "output":
					usage.Output = &v
				case "cacheRead":
					usage.CacheRead = &v
				case "cacheWrite":
					usage.CacheWrite = &v
				case "reasoning":
					usage.Reasoning = &v
				}
			}
		}
	}
	hasUsage := !usage.IsEmpty()

	var finalFields []string
	if rawFF, exists := val["finalFields"]; exists && rawFF != nil {
		arr, ok := rawFF.([]any)
		if !ok {
			malformed = true
		} else {
			for _, item := range arr {
				s, ok := item.(string)
				if !ok {
					malformed = true
					continue
				}
				if !slices.Contains(records.UsageFields, s) {
					malformed = true
					continue
				}
				if _, okVal := usage.Get(s); !okVal {
					malformed = true
					continue
				}
				if !slices.Contains(finalFields, s) {
					finalFields = append(finalFields, s)
				}
			}
		}
	}

	cid, _ := val["conversationId"].(string)
	tid, _ := val["turnId"].(string)
	model, _ := val["model"].(string)
	purpose, _ := val["purpose"].(string)

	return records.AttemptMeta{
		Key:            key,
		RequestRef:     requestRef,
		Number:         number,
		ConversationID: cid,
		TurnID:         tid,
		Model:          model,
		Purpose:        purpose,
		Status:         status,
		HasUsage:       hasUsage,
		Usage:          usage,
		FinalFields:    finalFields,
		Malformed:      malformed,
		Digest:         digest,
	}
}

func callMetaFromLogical(key string, val map[string]any, changeIndex int) records.CallMeta {
	suffix := strings.TrimPrefix(key, records.CallPrefix)
	callRef, _ := val["callRef"].(string)
	if callRef == "" {
		callRef = suffix
	}
	cid, _ := val["conversationId"].(string)
	var turnID *string
	if tid, ok := val["turnId"].(string); ok && tid != "" {
		turnID = &tid
	}
	name, _ := val["name"].(string)
	status, _ := val["status"].(string)
	dispatchStarted, _ := val["dispatchStarted"].(bool)

	var admitted []string
	if name == "search_tools" && status == "succeeded" {
		admitted = extractSearchToolsAdmitted(val)
	}

	var p1, contDigest string
	var contBytes uint64
	if cont, ok := val["continuation"].(map[string]any); ok {
		p1, _ = cont["p1"].(string)
		contDigest, _ = cont["digest"].(string)
		if b, ok := util.ParseSafeNonNegInt(cont["bytes"]); ok {
			contBytes = b
		}
	}
	var evRef string
	if ev, ok := val["evidence"].(map[string]any); ok {
		evRef, _ = ev["artifactRef"].(string)
	}

	var argsRef string
	var argsBytes uint64
	var hasArgsBytes bool
	argsOversized, _ := val["argumentsOversized"].(bool)
	if b, ok := util.ParseSafeNonNegInt(val["argumentsBytes"]); ok {
		argsBytes = b
		hasArgsBytes = true
	}
	if aref, b, ok := records.ParseOffloadStub(val["rawArguments"]); ok {
		argsRef = aref
		if !hasArgsBytes {
			argsBytes = b
			hasArgsBytes = true
		}
	} else if s, ok := val["rawArguments"].(string); ok && !argsOversized {
		if !hasArgsBytes {
			argsBytes = uint64(len(s))
			hasArgsBytes = true
		}
	} else if s, ok := val["argumentsRef"].(string); ok && util.IsValidArtifactRef(s) {
		argsRef = s
	} else if aref, b, ok := records.ParseOffloadStub(val["argumentsRef"]); ok {
		argsRef = aref
		if !hasArgsBytes {
			argsBytes = b
			hasArgsBytes = true
		}
	}

	var prepRef string
	if aref, _, ok := records.ParseOffloadStub(val["prepared"]); ok {
		prepRef = aref
	}

	receiptImages := records.ExtractImageArtifactRefs(val["receiptParts"])
	isOwnArtifact := (status == "succeeded" || status == "backgrounded") && (contDigest != "" || evRef != "")

	var hasUndelivered bool
	var termOrder *uint64
	if sched, ok := val["schedule"].(map[string]any); ok {
		ack, _ := sched["ack"].(string)
		delivered, _ := sched["delivered"].(bool)
		hasUndelivered = (ack == "running" || ack == "queued") && !delivered
		if ord, ok := util.ParseSafeNonNegInt(sched["terminalOrder"]); ok {
			termOrder = &ord
		}
	}

	return records.CallMeta{
		CallRef:                callRef,
		ConversationID:         cid,
		TurnID:                 turnID,
		Name:                   name,
		Status:                 status,
		DispatchStarted:        dispatchStarted,
		ChangeIndex:            changeIndex,
		IsAdmittedSearchTools:  len(admitted) > 0,
		AdmittedToolNames:      admitted,
		P1:                     p1,
		ContinuationDigest:     contDigest,
		ContinuationBytes:      contBytes,
		EvidenceArtifactRef:    evRef,
		ArgsArtifactRef:        argsRef,
		ArgumentsBytes:         argsBytes,
		HasArgumentsBytes:      hasArgsBytes,
		ArgumentsOversized:     argsOversized,
		PreparedArtifactRef:    prepRef,
		ReceiptImageRefs:       receiptImages,
		IsOwnArtifact:          isOwnArtifact,
		HasUndeliveredSchedule: hasUndelivered,
		ScheduleTerminalOrder:  termOrder,
	}
}

func requestMetaFromLogical(key string, val map[string]any, preHydrationResultBodyRef string) records.RequestMeta {
	suffix := strings.TrimPrefix(key, records.RequestPrefix)
	requestRef, _ := val["requestRef"].(string)
	if requestRef == "" {
		requestRef = suffix
	}
	var cid, tid string
	if owner, ok := val["owner"].(map[string]any); ok {
		cid, _ = owner["conversationId"].(string)
		tid, _ = owner["turnId"].(string)
	}
	if cid == "" {
		cid, _ = val["conversationId"].(string)
	}
	if tid == "" {
		tid, _ = val["turnId"].(string)
	}
	model, _ := val["model"].(string)
	purpose, _ := val["purpose"].(string)

	hasResult := false
	if res, ok := val["result"].(map[string]any); ok {
		stop, _ := res["stop"].(string)
		hasResult = stop == "stop" || stop == "tools" || stop == "length"
	}
	_, hasAnnouncedPool := val["announcedToolPool"].(map[string]any)

	var rbRef string
	if util.IsValidArtifactRef(preHydrationResultBodyRef) {
		rbRef = preHydrationResultBodyRef
	}

	var estTokens *uint64
	if est, ok := util.ParseSafeNonNegInt(val["estimatedInputTokens"]); ok {
		estTokens = &est
	} else if budget, ok := val["budget"].(map[string]any); ok {
		if est, ok := util.ParseSafeNonNegInt(budget["estimatedInputTokens"]); ok {
			estTokens = &est
		}
	}
	mbHash, _ := val["modelBindingHash"].(string)

	return records.RequestMeta{
		RequestRef:            requestRef,
		ConversationID:        cid,
		TurnID:                tid,
		Model:                 model,
		Purpose:               purpose,
		HasResult:             hasResult,
		HasAnnouncedToolPool:  hasAnnouncedPool,
		ResultBodyArtifactRef: rbRef,
		EstimatedInputTokens:  estTokens,
		ModelBindingHash:      mbHash,
	}
}

func turnMetaFromLogical(cid, turnID string, val map[string]any) records.TurnMeta {
	status, _ := val["status"].(string)
	createdAt, _ := val["createdAt"].(string)
	completedAt, _ := val["completedAt"].(string)
	finishedAt, _ := val["finishedAt"].(string)
	return records.TurnMeta{
		CID:         cid,
		TurnID:      turnID,
		Status:      status,
		CreatedAt:   createdAt,
		CompletedAt: completedAt,
		FinishedAt:  finishedAt,
	}
}

func rowMetaFromLogicalBatch(batch []Change, ids []IndexIDDigest, reqResultBodyRefs map[string]string) records.RowMeta {
	var meta records.RowMeta
	for i, ch := range batch {
		valObj, ok := ch.Value.(map[string]any)
		if !ok || valObj == nil {
			continue
		}
		if cid, idx, ok := records.ParseMessageKey(ch.ID); ok {
			meta.Messages = append(meta.Messages, messageMetaFromLogical(cid, idx, valObj))
		} else if strings.HasPrefix(ch.ID, records.AttemptPrefix) {
			var dig string
			if i < len(ids) {
				dig = ids[i].Digest
			}
			meta.Attempts = append(meta.Attempts, attemptMetaFromLogical(ch.ID, valObj, dig))
		} else if strings.HasPrefix(ch.ID, records.CallPrefix) {
			meta.Calls = append(meta.Calls, callMetaFromLogical(ch.ID, valObj, i))
		} else if strings.HasPrefix(ch.ID, records.RequestPrefix) {
			meta.Requests = append(meta.Requests, requestMetaFromLogical(ch.ID, valObj, reqResultBodyRefs[ch.ID]))
		} else if cid, tid, ok := records.ParseTurnKey(ch.ID); ok {
			meta.Turns = append(meta.Turns, turnMetaFromLogical(cid, tid, valObj))
		}
	}
	return meta
}

func rowMetaToMap(m records.RowMeta) map[string]any {
	msgs := make([]any, len(m.Messages))
	for i, mm := range m.Messages {
		obj := map[string]any{
			"cid":           mm.CID,
			"index":         mm.Index,
			"role":          mm.Role,
			"turnId":        strPtrOrNil(mm.TurnID),
			"createdAt":     strPtrOrNil(mm.CreatedAt),
			"hasToolCalls":  mm.HasToolCalls,
			"toolCallCount": mm.ToolCallCount,
			"contentBytes":  mm.ContentBytes,
			"preview":       mm.Preview,
		}
		if mm.Event != "" {
			obj["event"] = mm.Event
		}
		if mm.Role == "tool" && mm.RawCreatedAt != nil {
			obj["rawCreatedAt"] = *mm.RawCreatedAt
		}
		if len(mm.ImageArtifactRefs) > 0 {
			obj["imageArtifactRefs"] = mm.ImageArtifactRefs
		}
		if mm.CallRef != "" {
			obj["callRef"] = mm.CallRef
		}
		if mm.CallID != "" {
			obj["callId"] = mm.CallID
		}
		if mm.Name != "" {
			obj["name"] = mm.Name
		}
		if mm.IsError != nil {
			obj["isError"] = *mm.IsError
		}
		if len(mm.AssistantToolCallRefs) > 0 {
			obj["assistantToolCallRefs"] = mm.AssistantToolCallRefs
		}
		if mm.ResponseRef != "" {
			obj["responseRef"] = mm.ResponseRef
		}
		msgs[i] = obj
	}

	atts := make([]any, len(m.Attempts))
	for i, am := range m.Attempts {
		obj := map[string]any{
			"ref":            am.Key,
			"requestRef":     am.RequestRef,
			"number":         am.Number,
			"conversationId": strOrNil(am.ConversationID),
			"turnId":         strOrNil(am.TurnID),
			"model":          strOrNil(am.Model),
			"purpose":        strOrNil(am.Purpose),
			"status":         am.Status,
		}
		if am.HasUsage {
			u := map[string]any{}
			if am.Usage.Input != nil {
				u["input"] = *am.Usage.Input
			}
			if am.Usage.Output != nil {
				u["output"] = *am.Usage.Output
			}
			if am.Usage.CacheRead != nil {
				u["cacheRead"] = *am.Usage.CacheRead
			}
			if am.Usage.CacheWrite != nil {
				u["cacheWrite"] = *am.Usage.CacheWrite
			}
			if am.Usage.Reasoning != nil {
				u["reasoning"] = *am.Usage.Reasoning
			}
			obj["usage"] = u
		}
		if len(am.FinalFields) > 0 {
			obj["finalFields"] = am.FinalFields
		}
		if am.Malformed {
			obj["malformed"] = true
		}
		if am.Digest != "" {
			obj["digest"] = am.Digest
		}
		atts[i] = obj
	}

	calls := make([]any, len(m.Calls))
	for i, cm := range m.Calls {
		obj := map[string]any{
			"callRef":         cm.CallRef,
			"conversationId":  cm.ConversationID,
			"turnId":          strPtrOrNil(cm.TurnID),
			"name":            cm.Name,
			"status":          cm.Status,
			"dispatchStarted": cm.DispatchStarted,
			"changeIndex":     cm.ChangeIndex,
		}
		if cm.IsAdmittedSearchTools {
			obj["isAdmittedSearchTools"] = true
			obj["admittedToolNames"] = cm.AdmittedToolNames
		}
		if cm.P1 != "" {
			obj["p1"] = cm.P1
		}
		if cm.ContinuationDigest != "" {
			obj["continuationDigest"] = cm.ContinuationDigest
		}
		if cm.ContinuationBytes > 0 {
			obj["continuationBytes"] = cm.ContinuationBytes
		}
		if cm.EvidenceArtifactRef != "" {
			obj["evidenceArtifactRef"] = cm.EvidenceArtifactRef
		}
		if cm.ArgsArtifactRef != "" {
			obj["argsArtifactRef"] = cm.ArgsArtifactRef
		}
		if cm.HasArgumentsBytes {
			obj["argumentsBytes"] = cm.ArgumentsBytes
			obj["hasArgumentsBytes"] = true
		}
		if cm.ArgumentsOversized {
			obj["argumentsOversized"] = true
		}
		if cm.PreparedArtifactRef != "" {
			obj["preparedArtifactRef"] = cm.PreparedArtifactRef
		}
		if len(cm.ReceiptImageRefs) > 0 {
			obj["receiptImageRefs"] = cm.ReceiptImageRefs
		}
		if cm.IsOwnArtifact {
			obj["isOwnArtifact"] = true
		}
		if cm.HasUndeliveredSchedule {
			obj["hasUndeliveredSchedule"] = true
		}
		if cm.ScheduleTerminalOrder != nil {
			obj["scheduleTerminalOrder"] = *cm.ScheduleTerminalOrder
		}
		calls[i] = obj
	}

	reqs := make([]any, len(m.Requests))
	for i, rm := range m.Requests {
		obj := map[string]any{
			"requestRef":     rm.RequestRef,
			"conversationId": strOrNil(rm.ConversationID),
			"model":          strOrNil(rm.Model),
			"purpose":        strOrNil(rm.Purpose),
			"hasResult":      rm.HasResult,
		}
		if rm.TurnID != "" {
			obj["turnId"] = rm.TurnID
		}
		if rm.HasAnnouncedToolPool {
			obj["hasAnnouncedToolPool"] = true
		}
		if rm.ResultBodyArtifactRef != "" {
			obj["resultBodyArtifactRef"] = rm.ResultBodyArtifactRef
		}
		if rm.EstimatedInputTokens != nil {
			obj["estimatedInputTokens"] = *rm.EstimatedInputTokens
		}
		if rm.ModelBindingHash != "" {
			obj["modelBindingHash"] = rm.ModelBindingHash
		}
		reqs[i] = obj
	}

	out := map[string]any{
		"messages": msgs,
		"attempts": atts,
		"calls":    calls,
		"requests": reqs,
	}
	if len(m.Turns) > 0 {
		turns := make([]any, len(m.Turns))
		for i, tm := range m.Turns {
			obj := map[string]any{
				"cid":    tm.CID,
				"turnId": tm.TurnID,
				"status": tm.Status,
			}
			if tm.CreatedAt != "" {
				obj["createdAt"] = tm.CreatedAt
			}
			if tm.CompletedAt != "" {
				obj["completedAt"] = tm.CompletedAt
			}
			if tm.FinishedAt != "" {
				obj["finishedAt"] = tm.FinishedAt
			}
			turns[i] = obj
		}
		out["turns"] = turns
	}
	return out
}

func rowMetaFromMap(raw any) (records.RowMeta, bool) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return records.RowMeta{}, false
	}
	msgArr, ok1 := obj["messages"].([]any)
	attArr, ok2 := obj["attempts"].([]any)
	callArr, ok3 := obj["calls"].([]any)
	reqArr, ok4 := obj["requests"].([]any)
	if !ok1 || !ok2 || !ok3 || !ok4 {
		return records.RowMeta{}, false
	}

	var out records.RowMeta
	for _, item := range msgArr {
		mm, ok := messageMetaFromMap(item)
		if !ok {
			return records.RowMeta{}, false
		}
		out.Messages = append(out.Messages, mm)
	}
	for _, item := range attArr {
		am, ok := attemptMetaFromMap(item)
		if !ok {
			return records.RowMeta{}, false
		}
		out.Attempts = append(out.Attempts, am)
	}
	for _, item := range callArr {
		cm, ok := callMetaFromMap(item)
		if !ok {
			return records.RowMeta{}, false
		}
		out.Calls = append(out.Calls, cm)
	}
	for _, item := range reqArr {
		rm, ok := requestMetaFromMap(item)
		if !ok {
			return records.RowMeta{}, false
		}
		out.Requests = append(out.Requests, rm)
	}
	if rawTurns, exists := obj["turns"]; exists && rawTurns != nil {
		turnArr, ok := rawTurns.([]any)
		if !ok {
			return records.RowMeta{}, false
		}
		for _, item := range turnArr {
			tm, ok := turnMetaFromMap(item)
			if !ok {
				return records.RowMeta{}, false
			}
			out.Turns = append(out.Turns, tm)
		}
	}
	return out, true
}

func messageMetaFromMap(raw any) (records.MessageMeta, bool) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return records.MessageMeta{}, false
	}
	cid, ok1 := obj["cid"].(string)
	idx, ok2 := util.ParseSafeNonNegInt(obj["index"])
	role, ok3 := obj["role"].(string)
	hasTC, ok4 := obj["hasToolCalls"].(bool)
	tcCount, ok5 := util.ParseSafeNonNegInt(obj["toolCallCount"])
	cBytes, ok6 := util.ParseSafeNonNegInt(obj["contentBytes"])
	preview, ok7 := obj["preview"].(string)
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 || !ok7 {
		return records.MessageMeta{}, false
	}
	event, ok := optStrVal(obj, "event")
	if !ok {
		return records.MessageMeta{}, false
	}
	if role != "event" {
		event = ""
	}
	turnID, ok := optStrPtrVal(obj, "turnId")
	if !ok {
		return records.MessageMeta{}, false
	}
	createdAt, ok := optStrPtrVal(obj, "createdAt")
	if !ok {
		return records.MessageMeta{}, false
	}
	var rawCreatedAt *string
	if role == "tool" {
		rawCreatedAt, ok = optStrPtrVal(obj, "rawCreatedAt")
		if !ok {
			return records.MessageMeta{}, false
		}
		createdAt = nil
	} else if createdAt != nil {
		ts := *createdAt
		rawCreatedAt = &ts
	}
	imgRefs, ok := optStrSliceVal(obj, "imageArtifactRefs")
	if !ok {
		return records.MessageMeta{}, false
	}
	callRef, ok1 := optStrVal(obj, "callRef")
	callID, ok2 := optStrVal(obj, "callId")
	name, ok3 := optStrVal(obj, "name")
	if !ok1 || !ok2 || !ok3 {
		return records.MessageMeta{}, false
	}
	var isError *bool
	if rawIE, exists := obj["isError"]; exists && rawIE != nil {
		b, ok := rawIE.(bool)
		if !ok {
			return records.MessageMeta{}, false
		}
		isError = &b
	}
	assistantRefs, ok := optStrSliceVal(obj, "assistantToolCallRefs")
	if !ok {
		return records.MessageMeta{}, false
	}
	respRef, ok := optStrVal(obj, "responseRef")
	if !ok {
		return records.MessageMeta{}, false
	}
	return records.MessageMeta{
		CID:                   cid,
		Index:                 idx,
		Role:                  role,
		Event:                 event,
		TurnID:                turnID,
		CreatedAt:             createdAt,
		RawCreatedAt:          rawCreatedAt,
		HasToolCalls:          hasTC,
		ToolCallCount:         tcCount,
		ContentBytes:          cBytes,
		Preview:               preview,
		ImageArtifactRefs:     imgRefs,
		CallRef:               callRef,
		CallID:                callID,
		Name:                  name,
		IsError:               isError,
		AssistantToolCallRefs: assistantRefs,
		ResponseRef:           respRef,
	}, true
}

func attemptMetaFromMap(raw any) (records.AttemptMeta, bool) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return records.AttemptMeta{}, false
	}
	key, ok1 := obj["ref"].(string)
	reqRef, ok2 := obj["requestRef"].(string)
	num, ok3 := util.ParseSafeNonNegInt(obj["number"])
	status, ok4 := obj["status"].(string)
	if !ok1 || !ok2 || !ok3 || !ok4 {
		return records.AttemptMeta{}, false
	}
	cid, ok1 := optStrVal(obj, "conversationId")
	tid, ok2 := optStrVal(obj, "turnId")
	model, ok3 := optStrVal(obj, "model")
	purpose, ok4 := optStrVal(obj, "purpose")
	if !ok1 || !ok2 || !ok3 || !ok4 {
		return records.AttemptMeta{}, false
	}
	var usage records.UsageSnapshot
	hasUsage := false
	if rawU, exists := obj["usage"]; exists && rawU != nil {
		uObj, ok := rawU.(map[string]any)
		if !ok {
			return records.AttemptMeta{}, false
		}
		for _, field := range records.UsageFields {
			rv, ex := uObj[field]
			if !ex || rv == nil {
				continue
			}
			v, ok := util.ParseSafeNonNegInt(rv)
			if !ok {
				return records.AttemptMeta{}, false
			}
			val := v
			switch field {
			case "input":
				usage.Input = &val
			case "output":
				usage.Output = &val
			case "cacheRead":
				usage.CacheRead = &val
			case "cacheWrite":
				usage.CacheWrite = &val
			case "reasoning":
				usage.Reasoning = &val
			}
		}
		hasUsage = !usage.IsEmpty()
	}
	finalFields, ok := optStrSliceVal(obj, "finalFields")
	if !ok {
		return records.AttemptMeta{}, false
	}
	malformed, _ := obj["malformed"].(bool)
	digest, ok := optStrVal(obj, "digest")
	if !ok {
		return records.AttemptMeta{}, false
	}
	return records.AttemptMeta{
		Key:            key,
		RequestRef:     reqRef,
		Number:         num,
		ConversationID: cid,
		TurnID:         tid,
		Model:          model,
		Purpose:        purpose,
		Status:         status,
		HasUsage:       hasUsage,
		Usage:          usage,
		FinalFields:    finalFields,
		Malformed:      malformed,
		Digest:         digest,
	}, true
}

func callMetaFromMap(raw any) (records.CallMeta, bool) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return records.CallMeta{}, false
	}
	callRef, ok1 := obj["callRef"].(string)
	cid, ok2 := obj["conversationId"].(string)
	name, ok3 := obj["name"].(string)
	status, ok4 := obj["status"].(string)
	disp, ok5 := obj["dispatchStarted"].(bool)
	cIdx, ok6 := util.ParseSafeNonNegInt(obj["changeIndex"])
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 {
		return records.CallMeta{}, false
	}
	turnID, ok := optStrPtrVal(obj, "turnId")
	if !ok {
		return records.CallMeta{}, false
	}
	isAdmitted, _ := obj["isAdmittedSearchTools"].(bool)
	admitted, ok := optStrSliceVal(obj, "admittedToolNames")
	if !ok {
		return records.CallMeta{}, false
	}
	p1, ok1 := optStrVal(obj, "p1")
	contDig, ok2 := optStrVal(obj, "continuationDigest")
	evRef, ok3 := optStrVal(obj, "evidenceArtifactRef")
	argsRef, ok4 := optStrVal(obj, "argsArtifactRef")
	prepRef, ok5 := optStrVal(obj, "preparedArtifactRef")
	receiptImgs, ok6 := optStrSliceVal(obj, "receiptImageRefs")
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 {
		return records.CallMeta{}, false
	}
	var contBytes uint64
	if rawCB, exists := obj["continuationBytes"]; exists && rawCB != nil {
		v, ok := util.ParseSafeNonNegInt(rawCB)
		if !ok {
			return records.CallMeta{}, false
		}
		contBytes = v
	}
	var argsBytes uint64
	hasArgsBytes, _ := obj["hasArgumentsBytes"].(bool)
	if rawAB, exists := obj["argumentsBytes"]; exists && rawAB != nil {
		v, ok := util.ParseSafeNonNegInt(rawAB)
		if !ok {
			return records.CallMeta{}, false
		}
		argsBytes = v
		hasArgsBytes = true
	}
	argsOversized, _ := obj["argumentsOversized"].(bool)
	isOwn, _ := obj["isOwnArtifact"].(bool)
	hasUndel, _ := obj["hasUndeliveredSchedule"].(bool)
	var termOrder *uint64
	if rawOrd, exists := obj["scheduleTerminalOrder"]; exists && rawOrd != nil {
		v, ok := util.ParseSafeNonNegInt(rawOrd)
		if !ok {
			return records.CallMeta{}, false
		}
		termOrder = &v
	}
	return records.CallMeta{
		CallRef:                callRef,
		ConversationID:         cid,
		TurnID:                 turnID,
		Name:                   name,
		Status:                 status,
		DispatchStarted:        disp,
		ChangeIndex:            int(cIdx),
		IsAdmittedSearchTools:  isAdmitted,
		AdmittedToolNames:      admitted,
		P1:                     p1,
		ContinuationDigest:     contDig,
		ContinuationBytes:      contBytes,
		EvidenceArtifactRef:    evRef,
		ArgsArtifactRef:        argsRef,
		ArgumentsBytes:         argsBytes,
		HasArgumentsBytes:      hasArgsBytes,
		ArgumentsOversized:     argsOversized,
		PreparedArtifactRef:    prepRef,
		ReceiptImageRefs:       receiptImgs,
		IsOwnArtifact:          isOwn,
		HasUndeliveredSchedule: hasUndel,
		ScheduleTerminalOrder:  termOrder,
	}, true
}

func requestMetaFromMap(raw any) (records.RequestMeta, bool) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return records.RequestMeta{}, false
	}
	reqRef, ok1 := obj["requestRef"].(string)
	hasRes, ok2 := obj["hasResult"].(bool)
	if !ok1 || !ok2 {
		return records.RequestMeta{}, false
	}
	cid, ok1 := optStrVal(obj, "conversationId")
	tid, ok2 := optStrVal(obj, "turnId")
	model, ok3 := optStrVal(obj, "model")
	purpose, ok4 := optStrVal(obj, "purpose")
	rbRef, ok5 := optStrVal(obj, "resultBodyArtifactRef")
	mbHash, ok6 := optStrVal(obj, "modelBindingHash")
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 {
		return records.RequestMeta{}, false
	}
	hasPool, _ := obj["hasAnnouncedToolPool"].(bool)
	var est *uint64
	if rawEst, exists := obj["estimatedInputTokens"]; exists && rawEst != nil {
		v, ok := util.ParseSafeNonNegInt(rawEst)
		if !ok {
			return records.RequestMeta{}, false
		}
		est = &v
	}
	return records.RequestMeta{
		RequestRef:            reqRef,
		ConversationID:        cid,
		TurnID:                tid,
		Model:                 model,
		Purpose:               purpose,
		HasResult:             hasRes,
		HasAnnouncedToolPool:  hasPool,
		ResultBodyArtifactRef: rbRef,
		EstimatedInputTokens:  est,
		ModelBindingHash:      mbHash,
	}, true
}

func turnMetaFromMap(raw any) (records.TurnMeta, bool) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return records.TurnMeta{}, false
	}
	cid, ok1 := obj["cid"].(string)
	tid, ok2 := obj["turnId"].(string)
	status, ok3 := obj["status"].(string)
	if !ok1 || !ok2 || !ok3 {
		return records.TurnMeta{}, false
	}
	created, ok1 := optStrVal(obj, "createdAt")
	completed, ok2 := optStrVal(obj, "completedAt")
	finished, ok3 := optStrVal(obj, "finishedAt")
	if !ok1 || !ok2 || !ok3 {
		return records.TurnMeta{}, false
	}
	return records.TurnMeta{
		CID:         cid,
		TurnID:      tid,
		Status:      status,
		CreatedAt:   created,
		CompletedAt: completed,
		FinishedAt:  finished,
	}, true
}

func strPtrOrNil(p *string) any {
	if p == nil {
		return nil
	}
	return *p
}

func strOrNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func optStrVal(obj map[string]any, key string) (string, bool) {
	raw, exists := obj[key]
	if !exists || raw == nil {
		return "", true
	}
	s, ok := raw.(string)
	return s, ok
}

func optStrPtrVal(obj map[string]any, key string) (*string, bool) {
	raw, exists := obj[key]
	if !exists || raw == nil {
		return nil, true
	}
	s, ok := raw.(string)
	if !ok {
		return nil, false
	}
	return &s, true
}

func optStrSliceVal(obj map[string]any, key string) ([]string, bool) {
	raw, exists := obj[key]
	if !exists || raw == nil {
		return nil, true
	}
	arr, ok := raw.([]any)
	if !ok {
		return nil, false
	}
	out := make([]string, len(arr))
	for i, item := range arr {
		s, ok := item.(string)
		if !ok {
			return nil, false
		}
		out[i] = s
	}
	return out, true
}

// ==================== Generation Serialization / Parsing / Verification ====================

func serializeGeneration(rows []IndexRow, ws *GenerationWorkingSet) ([]byte, error) {
	var out bytes.Buffer
	for i := range rows {
		row := &rows[i]
		idsJSON := make([]any, len(row.IDs))
		for j, pair := range row.IDs {
			idsJSON[j] = []any{pair.ID, pair.Digest}
		}
		lineBytes, err := util.CanonicalJSONBytes(map[string]any{
			"seq":    row.Seq,
			"offset": row.Offset,
			"length": row.Length,
			"digest": row.Digest,
			"ids":    idsJSON,
			"meta":   rowMetaToMap(row.Meta),
		})
		if err != nil {
			return nil, err
		}
		out.Write(lineBytes)
		out.WriteByte('\n')
	}

	wsRecs := ws.Records
	if wsRecs == nil {
		wsRecs = map[string]any{}
	}
	schedMap := make(map[string]any, len(ws.MaxScheduleTerminalOrderByTurn))
	for tid, ord := range ws.MaxScheduleTerminalOrderByTurn {
		schedMap[tid] = ord
	}
	wsLine, err := util.CanonicalJSONBytes(map[string]any{
		"workingSet":                     wsRecs,
		"maxPendingDirectiveSeq":         ws.MaxPendingDirectiveSeq,
		"maxScheduleTerminalOrderByTurn": schedMap,
	})
	if err != nil {
		return nil, err
	}
	out.Write(wsLine)
	out.WriteByte('\n')
	return out.Bytes(), nil
}

func parseGeneration(data []byte) ([]IndexRow, *GenerationWorkingSet, bool) {
	if len(data) == 0 || data[len(data)-1] != '\n' || !utf8.Valid(data) {
		return nil, nil, false
	}
	text := string(data[:len(data)-1])
	lines := strings.Split(text, "\n")
	if len(lines) < 2 {
		return nil, nil, false
	}

	rows := make([]IndexRow, 0, len(lines)-1)
	for _, line := range lines[:len(lines)-1] {
		raw, err := util.DecodeStrictJSON([]byte(line))
		if err != nil {
			return nil, nil, false
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			return nil, nil, false
		}
		seq, ok1 := util.ParseSafeNonNegInt(obj["seq"])
		offset, ok2 := util.ParseSafeNonNegInt(obj["offset"])
		length, ok3 := util.ParseSafeNonNegInt(obj["length"])
		digest, ok4 := obj["digest"].(string)
		if !ok1 || seq < 1 || !ok2 || !ok3 || length < 2 || !ok4 || !util.IsValidArtifactRef(digest) {
			return nil, nil, false
		}
		idsArr, ok := obj["ids"].([]any)
		if !ok {
			return nil, nil, false
		}
		ids := make([]IndexIDDigest, 0, len(idsArr))
		seen := make(map[string]struct{}, len(idsArr))
		for _, pairRaw := range idsArr {
			pairArr, ok := pairRaw.([]any)
			if !ok || len(pairArr) != 2 {
				return nil, nil, false
			}
			id, okID := pairArr[0].(string)
			dig, okDig := pairArr[1].(string)
			if !okID || id == "" || !okDig || !util.IsValidArtifactRef(dig) {
				return nil, nil, false
			}
			if _, dup := seen[id]; dup {
				return nil, nil, false
			}
			seen[id] = struct{}{}
			ids = append(ids, IndexIDDigest{ID: id, Digest: dig})
		}
		meta, ok := rowMetaFromMap(obj["meta"])
		if !ok {
			return nil, nil, false
		}
		rows = append(rows, IndexRow{
			Seq:    seq,
			Offset: offset,
			Length: length,
			Digest: digest,
			IDs:    ids,
			Meta:   meta,
		})
	}

	wsRaw, err := util.DecodeStrictJSON([]byte(lines[len(lines)-1]))
	if err != nil {
		return nil, nil, false
	}
	wsObj, ok := wsRaw.(map[string]any)
	if !ok || wsObj == nil {
		return nil, nil, false
	}
	wsRecs, ok := wsObj["workingSet"].(map[string]any)
	if !ok || wsRecs == nil {
		return nil, nil, false
	}
	maxPDSeq, _ := util.ParseSafeNonNegInt(wsObj["maxPendingDirectiveSeq"])
	maxSched := make(map[string]uint64)
	if rawSched, exists := wsObj["maxScheduleTerminalOrderByTurn"]; exists && rawSched != nil {
		schedObj, ok := rawSched.(map[string]any)
		if !ok {
			return nil, nil, false
		}
		for tid, ordRaw := range schedObj {
			ord, ok := util.ParseSafeNonNegInt(ordRaw)
			if !ok {
				return nil, nil, false
			}
			maxSched[tid] = ord
		}
	}

	return rows, &GenerationWorkingSet{
		Records:                        wsRecs,
		MaxPendingDirectiveSeq:         maxPDSeq,
		MaxScheduleTerminalOrderByTurn: maxSched,
	}, true
}

func verifyWorkingSetAgainstRows(rows []IndexRow, frontierSeq uint64, ws *GenerationWorkingSet) bool {
	latest := foldRowsLatestMap(rows, frontierSeq)
	// 1. Every entry cached in ws.Records MUST match its authoritative latest value digest.
	for id, val := range ws.Records {
		expected, ok := latest[id]
		if !ok || expected == NullValueDigest {
			return false
		}
		actual, err := valueDigest(val)
		if err != nil || actual != expected {
			return false
		}
	}
	// 2. Every always-working-set key whose latest value is non-null MUST be present in ws.Records.
	for id, dig := range latest {
		if dig == NullValueDigest {
			continue
		}
		if records.IsAlwaysWorkingSetKey(id) {
			if _, ok := ws.Records[id]; !ok {
				return false
			}
		}
	}
	// 3. Every non-terminal turn / call / attempt in rows whose latest value is non-null MUST be in ws.Records.
	latestTurnRunning := make(map[string]bool)
	latestCallActive := make(map[string]bool)
	latestAttemptPending := make(map[string]bool)
	limit := min(int(frontierSeq), len(rows))
	for i := range limit {
		row := &rows[i]
		for _, pair := range row.IDs {
			if pair.Digest == NullValueDigest {
				delete(latestTurnRunning, pair.ID)
				delete(latestCallActive, pair.ID)
				delete(latestAttemptPending, pair.ID)
			}
		}
		for _, t := range row.Meta.Turns {
			latestTurnRunning[records.TurnKey(t.CID, t.TurnID)] = t.Status == "running"
		}
		for _, c := range row.Meta.Calls {
			latestCallActive[records.CallKey(c.CallRef)] = c.Status == "running" || c.HasUndeliveredSchedule
		}
		for _, a := range row.Meta.Attempts {
			latestAttemptPending[a.Key] = a.Status == "pending"
		}
	}
	for k, active := range latestTurnRunning {
		if active {
			if _, ok := ws.Records[k]; !ok {
				return false
			}
		}
	}
	for k, active := range latestCallActive {
		if active {
			if _, ok := ws.Records[k]; !ok {
				return false
			}
		}
	}
	for k, active := range latestAttemptPending {
		if active {
			if _, ok := ws.Records[k]; !ok {
				return false
			}
		}
	}
	return true
}

func firstLineDigest(head []byte) (string, bool) {
	nl := bytes.IndexByte(head, '\n')
	if nl < 0 {
		return "", false
	}
	return util.SHA256Hex(head[:nl+1]), true
}

func frontierLineDigest(window []byte, windowStart, frontierOffset uint64) (string, bool) {
	if frontierOffset < windowStart {
		return "", false
	}
	end := int(frontierOffset - windowStart)
	if end < 2 || end > len(window) || window[end-1] != '\n' {
		return "", false
	}
	prevNL := bytes.LastIndexByte(window[:end-1], '\n')
	start := 0
	if prevNL >= 0 {
		start = prevNL + 1
	}
	if uint64(end-start) > MaxLineWindow {
		return "", false
	}
	return util.SHA256Hex(window[start:end]), true
}

func readWindowFromFile(f *os.File, start, length uint64) ([]byte, bool) {
	buf := make([]byte, length)
	read, err := readExactAtFull(f, buf, start)
	if err != nil {
		return nil, false
	}
	return buf[:read], true
}

func readWindowFromPath(path string, start, length uint64) ([]byte, bool) {
	f, err := openReadOnlyShared(path)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	return readWindowFromFile(f, start, length)
}

func headDigest(journalPath string, opts ClassifyOptions) (string, bool) {
	if opts.From != nil {
		winLen := min(uint64(len(opts.From)), MaxLineWindow)
		return firstLineDigest(opts.From[:winLen])
	}
	if opts.File != nil {
		win, ok := readWindowFromFile(opts.File, 0, MaxLineWindow)
		if !ok {
			return "", false
		}
		return firstLineDigest(win)
	}
	win, ok := readWindowFromPath(journalPath, 0, MaxLineWindow)
	if !ok {
		return "", false
	}
	return firstLineDigest(win)
}

func sameTimestampPtr(observed, published *string) bool {
	if observed == nil || published == nil {
		return false
	}
	return *observed == *published
}

func rowsAligned(rows []IndexRow, manifest *Manifest) bool {
	fSeq := int(manifest.Frontier.Seq)
	if fSeq < 1 || fSeq > len(rows) {
		return false
	}
	var offset uint64
	for i := range fSeq {
		row := &rows[i]
		if row.Seq != uint64(i+1) || row.Offset != offset {
			return false
		}
		offset += row.Length
	}
	return offset == manifest.Frontier.Offset && rows[fSeq-1].Digest == manifest.Frontier.LineDigest
}

func rowsCoverPrefix(rows []IndexRow) bool {
	var offset uint64
	for i := range rows {
		if rows[i].Seq != uint64(i+1) || rows[i].Offset != offset {
			return false
		}
		offset += rows[i].Length
	}
	return true
}

func classifySource(journalPath string, obs SourceObservation, opts ClassifyOptions) SourceVerdict {
	idxDir := indexDirectoryFor(journalPath, opts.IndexDir)
	manifestBytes, err := os.ReadFile(filepath.Join(idxDir, "manifest.json"))
	if err != nil {
		if stderrors.Is(err, os.ErrNotExist) {
			return SourceVerdict{Reason: RejectNoManifest}
		}
		return SourceVerdict{Reason: RejectMalformedManifest}
	}
	manifest, ok := parseManifest(manifestBytes)
	if !ok {
		return SourceVerdict{Reason: RejectMalformedManifest}
	}
	if manifest.IndexVersion != IndexVersion ||
		manifest.Verification.Family != ValidationFamily ||
		manifest.Session.SchemaVersion != records.SessionSchemaVersion {
		return SourceVerdict{Reason: RejectUnsupportedVersion}
	}
	sid := expectedSessionID(journalPath, opts.SessionID)
	if manifest.Session.SessionID != sid {
		return SourceVerdict{Reason: RejectSessionMismatch}
	}
	if obs.Size < manifest.Frontier.Offset {
		return SourceVerdict{Reason: RejectFrontierBeyondFile}
	}

	var frontDig string
	var frontOK bool
	if opts.From != nil {
		frontDig, frontOK = frontierLineDigest(opts.From, 0, manifest.Frontier.Offset)
	} else {
		var winStart uint64
		if manifest.Frontier.Offset > MaxLineWindow {
			winStart = manifest.Frontier.Offset - MaxLineWindow
		}
		winLen := manifest.Frontier.Offset - winStart
		var win []byte
		var okWin bool
		if opts.File != nil {
			win, okWin = readWindowFromFile(opts.File, winStart, winLen)
		} else {
			win, okWin = readWindowFromPath(journalPath, winStart, winLen)
		}
		if okWin {
			frontDig, frontOK = frontierLineDigest(win, winStart, manifest.Frontier.Offset)
		}
	}
	if !frontOK || frontDig != manifest.Frontier.LineDigest {
		return SourceVerdict{Reason: RejectFrontierLineMismatch}
	}

	initDig, initOK := headDigest(journalPath, opts)
	if !initOK || initDig != manifest.Session.InitializationCommitDigest {
		return SourceVerdict{Reason: RejectInitializationMismatch}
	}

	if obs.Size == manifest.Frontier.Offset && opts.StatSignals {
		if (obs.MtimeNS != nil || manifest.Frontier.MtimeNS != nil) &&
			!sameTimestampPtr(obs.MtimeNS, manifest.Frontier.MtimeNS) {
			return SourceVerdict{Reason: RejectMtimeChanged}
		}
		if obs.CtimeNS != nil && !sameTimestampPtr(obs.CtimeNS, manifest.Frontier.CtimeNS) {
			return SourceVerdict{Reason: RejectCtimeChanged}
		}
	}

	var rows []IndexRow
	var ws *GenerationWorkingSet
	if opts.VerifyIndex {
		genPath := filepath.Join(idxDir, "g", manifest.Index.Generation+".idx")
		genBytes, err := os.ReadFile(genPath)
		if err != nil {
			if stderrors.Is(err, os.ErrNotExist) {
				return SourceVerdict{Reason: RejectGenerationMissing}
			}
			return SourceVerdict{Reason: RejectGenerationMalformed}
		}
		if uint64(len(genBytes)) != manifest.Index.Bytes || util.SHA256Hex(genBytes) != manifest.Index.SHA256 {
			return SourceVerdict{Reason: RejectGenerationDigestMismatch}
		}
		parsedRows, parsedWS, ok := parseGeneration(genBytes)
		if !ok || !rowsAligned(parsedRows, manifest) {
			return SourceVerdict{Reason: RejectGenerationMalformed}
		}
		if foldRowsLatest(parsedRows, manifest.Frontier.Seq) != manifest.Verification.StateDigest {
			return SourceVerdict{Reason: RejectStateDigestMismatch}
		}
		if !verifyWorkingSetAgainstRows(parsedRows, manifest.Frontier.Seq, parsedWS) {
			return SourceVerdict{Reason: RejectStateDigestMismatch}
		}
		rows = parsedRows
		ws = parsedWS
	}

	return SourceVerdict{
		Accepted: &AcceptedSource{
			FrontierSeq:    manifest.Frontier.Seq,
			FrontierOffset: manifest.Frontier.Offset,
			Manifest:       manifest,
			Rows:           rows,
			WorkingSet:     ws,
		},
	}
}

func buildManifest(
	journalPath string,
	rows []IndexRow,
	generationBytes []byte,
	stat SourceObservation,
	explicitSessionID string,
	summary ManifestSummary,
) (*Manifest, error) {
	if len(rows) == 0 {
		return nil, stderrors.New("publication rows must cover 1..seq from offset 0")
	}
	last := rows[len(rows)-1]
	if uint64(len(rows)) != last.Seq || !rowsCoverPrefix(rows) {
		return nil, stderrors.New("publication rows must cover 1..seq from offset 0")
	}
	if stat.Size != last.Offset+last.Length {
		return nil, stderrors.New("journal size moved during publication")
	}
	gen := util.SHA256Hex(generationBytes)
	sid := expectedSessionID(journalPath, explicitSessionID)
	return &Manifest{
		IndexVersion: IndexVersion,
		Session: ManifestSession{
			SessionID:                  sid,
			SchemaVersion:              records.SessionSchemaVersion,
			InitializationCommitDigest: rows[0].Digest,
		},
		Frontier: ManifestFrontier{
			Seq:           last.Seq,
			Offset:        last.Offset + last.Length,
			LineDigest:    last.Digest,
			SizeAtPublish: stat.Size,
			MtimeNS:       stat.MtimeNS,
			CtimeNS:       stat.CtimeNS,
		},
		Index: ManifestIndex{
			Generation: gen,
			SHA256:     gen,
			Bytes:      uint64(len(generationBytes)),
		},
		Verification: ManifestVerification{
			Family:      ValidationFamily,
			StateDigest: foldRowsLatest(rows, last.Seq),
		},
		Summary: summary,
	}, nil
}

func writeGenerationFile(indexDir, generation string, data []byte) error {
	gDir := filepath.Join(indexDir, "g")
	if err := os.MkdirAll(gDir, 0o755); err != nil {
		return err
	}
	target := filepath.Join(gDir, generation+".idx")
	if existing, err := os.ReadFile(target); err == nil && len(existing) == len(data) && util.SHA256Hex(existing) == generation {
		return nil
	}
	tmpPath := filepath.Join(gDir, "."+generation+"-"+util.NewUUID()+".tmp")
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	if err := writeAllAndSyncClose(f, data); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, target); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return SyncDir(gDir)
}

func publishManifestFile(indexDir string, manifest *Manifest) error {
	if err := os.MkdirAll(indexDir, 0o755); err != nil {
		return err
	}
	data, err := manifest.toBytes()
	if err != nil {
		return err
	}
	tmpPath := filepath.Join(indexDir, "manifest.json.tmp")
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if err := writeAllAndSyncClose(f, data); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, filepath.Join(indexDir, "manifest.json")); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return SyncDir(indexDir)
}

// cleanupGenerations retains the newly published generation PLUS the previous generation
// (RetainGenerations = 2 total) to eliminate live-writer rotation ENOENT races.
func cleanupGenerations(indexDir, keepLatest, keepPrevious string) {
	gDir := filepath.Join(indexDir, "g")
	entries, err := os.ReadDir(gDir)
	if err != nil {
		return
	}
	keepLatestName := keepLatest + ".idx"
	var keepPrevName string
	if keepPrevious != "" && keepPrevious != keepLatest {
		keepPrevName = keepPrevious + ".idx"
	}

	type candidate struct {
		mtime time.Time
		name  string
		path  string
	}
	var others []candidate
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".idx") {
			continue
		}
		if name == keepLatestName || (keepPrevName != "" && name == keepPrevName) {
			continue
		}
		var mtime time.Time
		if info, err := entry.Info(); err == nil {
			mtime = info.ModTime()
		}
		others = append(others, candidate{
			mtime: mtime,
			name:  name,
			path:  filepath.Join(gDir, name),
		})
	}

	extraKeep := RetainGenerations - 1
	if keepPrevName != "" {
		extraKeep = max(0, RetainGenerations-2)
	}
	slices.SortFunc(others, func(a, b candidate) int {
		if !a.mtime.Equal(b.mtime) {
			if a.mtime.After(b.mtime) {
				return -1
			}
			return 1
		}
		return cmp.Compare(b.name, a.name)
	})
	for i := extraKeep; i < len(others); i++ {
		_ = os.Remove(others[i].path)
	}
}

// RemoveIndexDirectoryAt removes indexDir if present, ignoring NotFound.
func RemoveIndexDirectoryAt(indexDir string) error {
	if err := os.RemoveAll(indexDir); err != nil && !stderrors.Is(err, os.ErrNotExist) {
		return storageFailedError(err)
	}
	return nil
}

func cloneWorkingSetMap(src map[string]any) map[string]any {
	out := make(map[string]any, len(src))
	for k, v := range src {
		out[k] = util.DeepCloneJSON(v)
	}
	return out
}

func cloneScheduleOrderMap(src map[string]uint64) map[string]uint64 {
	return maps.Clone(src)
}
