package storage

import (
	"encoding/json"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// MaxRecordBytes is the hard per-line JSONL size limit (1 MiB, including trailing '\n').
const MaxRecordBytes = 1_048_576

// Change is one atomic key/value mutation inside a committed Journal batch.
type Change struct {
	ID    string `json:"id"`
	Value any    `json:"value"`
}

// JournalLine is the canonical cross-language on-disk JSONL batch envelope
// (`{"version":1,"seq":<seq>,"changes":[{"id":...,"value":...}]}`).
type JournalLine struct {
	Version uint64   `json:"version"`
	Seq     uint64   `json:"seq"`
	Changes []Change `json:"changes"`
}

// CommitBatch describes one durably committed journal batch returned by Journal.Append.
type CommitBatch struct {
	Seq       uint64   `json:"seq"`
	Timestamp string   `json:"timestamp,omitempty"`
	SHA256    string   `json:"sha256"`
	Offset    uint64   `json:"offset"`
	Length    uint64   `json:"length"`
	Changes   []Change `json:"changes"`
}

// journalSink abstracts the append-only writer handle (satisfied by *os.File in production
// and injectable in tests for fault-injection verification).
type journalSink interface {
	Write(p []byte) (int, error)
	Sync() error
	Close() error
}

func validateChanges(changes []Change) error {
	if len(changes) == 0 {
		return errors.NewService("invalid-change", 400, "", nil)
	}
	seen := make(map[string]struct{}, len(changes))
	for _, ch := range changes {
		if !util.IsValidChangeID(ch.ID) {
			return errors.NewService("invalid-change", 400, "", nil)
		}
		if _, dup := seen[ch.ID]; dup {
			return errors.NewService("invalid-change", 400, "", nil)
		}
		seen[ch.ID] = struct{}{}
	}
	return nil
}

// normalizeChangeValues ensures every Change.Value is a normalized JSON-shaped Go value
// (converting Go structs/typed slices/maps into canonical map[string]any/[]any/json.Number trees
// while rejecting non-finite floats).
func normalizeChangeValues(changes []Change) ([]Change, error) {
	out := make([]Change, len(changes))
	for i, ch := range changes {
		norm, err := normalizeJSONValue(ch.Value)
		if err != nil {
			return nil, err
		}
		out[i] = Change{ID: ch.ID, Value: norm}
	}
	return out, nil
}

func normalizeJSONValue(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	switch x := v.(type) {
	case bool, string, json.Number:
		return x, nil
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return x, nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, errors.NewService("invalid-json", 400, "non-finite number", nil)
		}
		return x, nil
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, errors.NewService("invalid-json", 400, "non-finite number", nil)
		}
		return f, nil
	case map[string]any:
		if x == nil {
			return nil, nil
		}
		m := make(map[string]any, len(x))
		for k, val := range x {
			nv, err := normalizeJSONValue(val)
			if err != nil {
				return nil, err
			}
			m[k] = nv
		}
		return m, nil
	case []any:
		if x == nil {
			return nil, nil
		}
		arr := make([]any, len(x))
		for i, item := range x {
			nv, err := normalizeJSONValue(item)
			if err != nil {
				return nil, err
			}
			arr[i] = nv
		}
		return arr, nil
	default:
		raw, err := util.MarshalNoEscape(v)
		if err != nil {
			return nil, err
		}
		return util.DecodeStrictJSON(raw)
	}
}

// encodeLine serializes one committed journal batch into a single '\n'-terminated UTF-8 line,
// rejecting non-JSON values (400 invalid-json) and lines exceeding MaxRecordBytes (413 record-too-large).
func encodeLine(seq uint64, changes []Change) ([]byte, error) {
	payload := JournalLine{
		Version: 1,
		Seq:     seq,
		Changes: changes,
	}
	raw, err := util.MarshalNoEscape(payload)
	if err != nil {
		return nil, err
	}
	if len(raw)+1 > MaxRecordBytes {
		return nil, errors.NewService("record-too-large", 413, "", nil)
	}
	out := make([]byte, len(raw)+1)
	copy(out, raw)
	out[len(raw)] = '\n'
	return out, nil
}

// decodeLine strictly decodes one JSONL line (without trailing '\n') and validates version == 1,
// seq == expectedSeq, and well-formed changes array. Any deviation returns 503 corrupt-session.
func decodeLine(lineNoLF []byte, expectedSeq uint64) (*JournalLine, error) {
	if !utf8.Valid(lineNoLF) {
		return nil, corruptSessionError()
	}
	raw, err := util.DecodeStrictJSON(lineNoLF)
	if err != nil {
		return nil, corruptSessionError()
	}
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return nil, corruptSessionError()
	}
	ver, okV := util.ParseSafeNonNegInt(obj["version"])
	seq, okS := util.ParseSafeNonNegInt(obj["seq"])
	if !okV || ver != 1 || !okS || seq != expectedSeq {
		return nil, corruptSessionError()
	}
	rawChanges, ok := obj["changes"].([]any)
	if !ok {
		return nil, corruptSessionError()
	}
	changes := make([]Change, len(rawChanges))
	for i, item := range rawChanges {
		chObj, ok := item.(map[string]any)
		if !ok || chObj == nil {
			return nil, corruptSessionError()
		}
		id, okID := chObj["id"].(string)
		val, hasVal := chObj["value"]
		if !okID || !hasVal {
			return nil, corruptSessionError()
		}
		changes[i] = Change{ID: id, Value: val}
	}
	return &JournalLine{
		Version: ver,
		Seq:     seq,
		Changes: changes,
	}, nil
}

// fastEligibleFirstLine reports whether line 1 belongs to a Schema v7 (`session:meta`) session
// eligible for derived v9 index warm-prefix loading and publication.
func fastEligibleFirstLine(firstLine []byte) bool {
	trimmed := firstLine
	if len(trimmed) > 0 && trimmed[len(trimmed)-1] == '\n' {
		trimmed = trimmed[:len(trimmed)-1]
	}
	if !utf8.Valid(trimmed) {
		return false
	}
	raw, err := util.DecodeStrictJSON(trimmed)
	if err != nil {
		return false
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return false
	}
	changes, ok := obj["changes"].([]any)
	if !ok {
		return false
	}
	for _, item := range changes {
		ch, ok := item.(map[string]any)
		if !ok || ch["id"] != records.SessionMetaKey {
			continue
		}
		meta, ok := ch["value"].(map[string]any)
		if !ok || meta == nil {
			continue
		}
		if ver, ok := util.ParseSafeNonNegInt(meta["schemaVersion"]); ok && ver == records.SessionSchemaVersion {
			return true
		}
	}
	return false
}

// collectCodecRefs extracts the minimal set of prior record keys referenced by response
// deduplication/hydration for changes in one batch.
func collectCodecRefs(changes []Change) map[string]struct{} {
	ids := make(map[string]struct{})
	for _, ch := range changes {
		valObj, ok := ch.Value.(map[string]any)
		if !ok || valObj == nil {
			continue
		}
		switch {
		case strings.HasPrefix(ch.ID, records.RequestPrefix):
			msgs, ok := valObj["messages"].([]any)
			if !ok {
				continue
			}
			var ownerCID string
			if owner, ok := valObj["owner"].(map[string]any); ok {
				if cid, ok := owner["conversationId"].(string); ok && cid != "" && !strings.Contains(cid, ":") {
					ownerCID = cid
				}
			}
			for _, item := range msgs {
				mObj, ok := item.(map[string]any)
				if !ok {
					continue
				}
				ref, ok := mObj["responseRef"].(string)
				if !ok || ref == "" {
					continue
				}
				if ownerCID != "" {
					if idx, ok := util.ParseSafeNonNegInt(mObj["index"]); ok {
						ids[records.MessageKey(ownerCID, idx)] = struct{}{}
					}
				}
				ids[records.RequestKey(ref)] = struct{}{}
			}
		case strings.HasPrefix(ch.ID, records.AttemptPrefix):
			if _, hasRef := valObj["responseRef"]; hasRef {
				rest := strings.TrimPrefix(ch.ID, records.AttemptPrefix)
				ref := rest
				if colon := strings.LastIndexByte(rest, ':'); colon >= 0 {
					ref = rest[:colon]
				}
				if ref != "" {
					ids[records.RequestKey(ref)] = struct{}{}
				}
			}
		case isMessageKey(ch.ID) || isTurnKey(ch.ID):
			if ref, ok := valObj["responseRef"].(string); ok && ref != "" {
				ids[records.RequestKey(ref)] = struct{}{}
			}
		}
	}
	return ids
}

func writeBatch(sink journalSink, data []byte) error {
	written := 0
	for written < len(data) {
		n, err := sink.Write(data[written:])
		if err != nil {
			return err
		}
		if n == 0 {
			return storageFailedError(nil)
		}
		written += n
	}
	return sink.Sync()
}
