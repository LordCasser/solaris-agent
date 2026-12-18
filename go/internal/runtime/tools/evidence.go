package tools

import (
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// InlineEvidenceBytes is the byte threshold (8 KiB) at or below which tool evidence stays
// inline in call:<callRef>.evidence; larger canonical JSON payloads offload to CAS artifacts.
const InlineEvidenceBytes = 8_192

// ArtifactPage is the canonical JSON payload returned by read_artifact and EncodeArtifactPage.
type ArtifactPage struct {
	ArtifactRef string `json:"artifactRef"`
	Text        string `json:"text"`
	NextOffset  int    `json:"nextOffset"`
	TotalBytes  int    `json:"totalBytes"`
	Done        bool   `json:"done"`
}

// IsValidArtifactOrContinuationRef reports whether s is a valid `p1.<64-lower-hex>`
// continuation locator or bare `<64-lower-hex>` CAS artifact digest.
func IsValidArtifactOrContinuationRef(s string) bool {
	return util.IsValidContinuationRef(s) || util.IsValidArtifactRef(s)
}

// ProducerRef computes the deterministic producer-scoped continuation locator:
//
//	"p1." + SHA256Hex("p1\x00" + sessionID + "\x00" + callRef + "\x00" + kind)
//
// where kind is "evidence" or "projection".
func ProducerRef(sessionID, callRef, kind string) string {
	var b strings.Builder
	b.Grow(3 + len(sessionID) + 1 + len(callRef) + 1 + len(kind))
	b.WriteString("p1\x00")
	b.WriteString(sessionID)
	b.WriteByte(0)
	b.WriteString(callRef)
	b.WriteByte(0)
	b.WriteString(kind)
	return "p1." + util.SHA256Hex([]byte(b.String()))
}

// StoreEvidence persists raw tool evidence inline when its canonical JSON encoding is
// <= InlineEvidenceBytes (8 KiB), or offloads it atomically via storage.WriteVerifiedArtifact
// to `<artifactsDir>/<sha256>.json`.
func StoreEvidence(artifactsDir, sessionID, callRef string, value any) (records.CallEvidence, error) {
	_ = sessionID
	_ = callRef
	raw, err := util.CanonicalJSONBytes(value)
	if err != nil {
		return records.CallEvidence{}, errors.NewService("invalid-tool-result", 400, "tool result is not valid JSON", nil).WithCause(err)
	}
	if len(raw) <= InlineEvidenceBytes {
		snapshot, decErr := util.DecodeStrictJSON(raw)
		if decErr != nil {
			return records.CallEvidence{}, errors.NewService("invalid-tool-result", 400, "tool result is not valid JSON", nil).WithCause(decErr)
		}
		return records.CallEvidence{
			Value: snapshot,
			Bytes: uint64(len(raw)),
		}, nil
	}
	sha, writeErr := storage.WriteVerifiedArtifact(artifactsDir, ".json", raw)
	if writeErr != nil {
		return records.CallEvidence{}, writeErr
	}
	return records.CallEvidence{
		ArtifactRef: sha,
		Bytes:       uint64(len(raw)),
	}, nil
}

// LoadEvidenceValue restores an inline or offloaded CallEvidence value, strictly verifying
// symlink absence, declared byte length, and full-file SHA-256 on external artifacts.
func LoadEvidenceValue(artifactsDir string, ev *records.CallEvidence) (any, error) {
	if ev == nil {
		return nil, nil
	}
	if ev.ArtifactRef == "" {
		return util.DeepCloneJSON(ev.Value), nil
	}
	raw, err := storage.ReadVerifiedArtifact(artifactsDir, ev.ArtifactRef, ".json")
	if err != nil {
		return nil, err
	}
	if ev.Bytes > 0 && uint64(len(raw)) != ev.Bytes {
		return nil, errors.NewService("artifact-unavailable", 503, "", map[string]any{"artifactRef": ev.ArtifactRef})
	}
	decoded, err := util.DecodeStrictJSON(raw)
	if err != nil {
		return nil, errors.NewService("artifact-unavailable", 503, "", map[string]any{"artifactRef": ev.ArtifactRef}).WithCause(err)
	}
	return decoded, nil
}

// AddressDisplay writes raw UTF-8 display text (never re-JSON-encoded) to its content-addressed
// CAS artifact `<artifactsDir>/<sha256>.json` and returns the producer-scoped `p1.<sha256>`
// continuation handle, content SHA-256 digest, and total UTF-8 byte length.
func AddressDisplay(artifactsDir, sessionID, callRef, text string) (ref string, digest string, totalBytes int, err error) {
	cont, err := AddressDisplayWithKind(artifactsDir, sessionID, callRef, "projection", text)
	if err != nil {
		return "", "", 0, err
	}
	return cont.P1, cont.Digest, int(cont.Bytes), nil
}

// AddressDisplayWithKind writes raw UTF-8 display bytes to `<artifactsDir>/<sha256>.json`
// and builds the canonical CallContinuation descriptor for kind ("evidence" | "projection").
func AddressDisplayWithKind(artifactsDir, sessionID, callRef, kind, text string) (records.CallContinuation, error) {
	if kind == "" {
		kind = "projection"
	}
	if kind != "evidence" && kind != "projection" {
		return records.CallContinuation{}, errors.NewService("invalid-tool-projection", 400, "invalid continuation kind", map[string]any{"kind": kind})
	}
	raw := []byte(text)
	digest, err := storage.WriteVerifiedArtifact(artifactsDir, ".json", raw)
	if err != nil {
		return records.CallContinuation{}, err
	}
	return records.CallContinuation{
		P1:     ProducerRef(sessionID, callRef, kind),
		Kind:   kind,
		Bytes:  uint64(len(raw)),
		Digest: digest,
	}, nil
}

func alignStartForward(data []byte, offset int) int {
	pos := min(offset, len(data))
	for pos < len(data) && (data[pos]&0xc0) == 0x80 {
		pos++
	}
	return pos
}

func alignEndBackward(data []byte, end int) int {
	pos := min(end, len(data))
	for pos > 0 && pos < len(data) && (data[pos]&0xc0) == 0x80 {
		pos--
	}
	return pos
}

func nextCharBoundary(data []byte, start int) int {
	if start >= len(data) {
		return len(data)
	}
	pos := start + 1
	for pos < len(data) && (data[pos]&0xc0) == 0x80 {
		pos++
	}
	return pos
}

func marshalArtifactPage(artifactRef string, slice []byte, nextOffset, totalBytes int) (string, error) {
	page := ArtifactPage{
		ArtifactRef: artifactRef,
		Text:        string(slice),
		NextOffset:  nextOffset,
		TotalBytes:  totalBytes,
		Done:        nextOffset >= totalBytes,
	}
	raw, err := util.MarshalNoEscape(page)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// EncodeArtifactPage is the terminal self-capping UTF-8 page encoder for read_artifact.
// It clamps limit to maxJSONBytes, aligns start forward and end backward to complete UTF-8
// code points (advancing at least one complete code point when start < len(fullText)), and
// binary-searches the largest slice whose complete serialized JSON page satisfies
// util.SerializedInnerJSONBytes(pageJSON) <= maxJSONBytes without creating any secondary artifact.
func EncodeArtifactPage(artifactRef, fullText string, offset, limit, maxJSONBytes int) (string, error) {
	total := len(fullText)
	if offset < 0 || offset > total {
		return "", errors.NewService("invalid-arguments", 400, "offset out of range", map[string]any{
			"field":      "offset",
			"offset":     offset,
			"totalBytes": total,
		})
	}
	if limit < 1 {
		return "", errors.NewService("invalid-arguments", 400, "limit must be >= 1", map[string]any{"field": "limit"})
	}
	if maxJSONBytes < 1 {
		return "", errors.NewService("invalid-arguments", 400, "maxJSONBytes must be >= 1", map[string]any{"field": "maxJSONBytes"})
	}

	effectiveLimit := min(limit, maxJSONBytes)
	data := []byte(fullText)
	start := alignStartForward(data, offset)
	if start >= total {
		empty, err := marshalArtifactPage(artifactRef, nil, total, total)
		if err != nil {
			return "", err
		}
		if util.SerializedInnerJSONBytes(empty) > maxJSONBytes {
			return "", errors.NewService("invalid-arguments", 400, "page envelope exceeds maxJSONBytes", nil)
		}
		return empty, nil
	}

	rawEnd := total
	if effectiveLimit < total-start {
		rawEnd = start + effectiveLimit
	}
	maxEnd := alignEndBackward(data, rawEnd)
	if maxEnd <= start {
		// effectiveLimit (e.g. 1..3) is narrower than the multibyte code point at start:
		// advance past that single complete code point so pagination always makes progress.
		maxEnd = nextCharBoundary(data, start)
	}

	fullPage, err := marshalArtifactPage(artifactRef, data[start:maxEnd], maxEnd, total)
	if err != nil {
		return "", err
	}
	if util.SerializedInnerJSONBytes(fullPage) <= maxJSONBytes {
		return fullPage, nil
	}

	firstEnd := nextCharBoundary(data, start)
	firstPage, err := marshalArtifactPage(artifactRef, data[start:firstEnd], firstEnd, total)
	if err != nil {
		return "", err
	}
	if util.SerializedInnerJSONBytes(firstPage) > maxJSONBytes {
		return "", errors.NewService("invalid-arguments", 400, "single code point page exceeds maxJSONBytes", nil)
	}
	if firstEnd >= maxEnd {
		return firstPage, nil
	}

	lo := firstEnd
	hi := alignEndBackward(data, maxEnd-1)
	best := firstPage
	for lo < hi {
		midRaw := lo + (hi-lo+1)/2
		mid := alignEndBackward(data, midRaw)
		if mid <= lo {
			mid = nextCharBoundary(data, lo)
		}
		if mid >= maxEnd {
			break
		}
		cand, err := marshalArtifactPage(artifactRef, data[start:mid], mid, total)
		if err != nil {
			return "", err
		}
		if util.SerializedInnerJSONBytes(cand) <= maxJSONBytes {
			best = cand
			lo = mid
		} else {
			hi = alignEndBackward(data, mid-1)
		}
	}
	return best, nil
}

// CanConversationAccessArtifactMeta checks whether callerCID may read the artifact owned by
// callMeta: either callerCID is the producer conversation, received a delivered inbox item
// referencing the artifact, or is the target of a non-queued formal delegation carrying it.
func CanConversationAccessArtifactMeta(workingSet map[string]any, callerCID string, callMeta records.CallMeta) bool {
	if callMeta.ConversationID == callerCID {
		return true
	}
	if workingSet == nil {
		return false
	}
	matchesAny := func(refsRaw any) bool {
		switch refs := refsRaw.(type) {
		case []any:
			for _, item := range refs {
				r, ok := item.(string)
				if !ok || r == "" {
					continue
				}
				if (callMeta.P1 != "" && callMeta.P1 == r) ||
					(callMeta.ContinuationDigest != "" && callMeta.ContinuationDigest == r) ||
					(callMeta.EvidenceArtifactRef != "" && callMeta.EvidenceArtifactRef == r) {
					return true
				}
			}
		case []string:
			for _, r := range refs {
				if r == "" {
					continue
				}
				if (callMeta.P1 != "" && callMeta.P1 == r) ||
					(callMeta.ContinuationDigest != "" && callMeta.ContinuationDigest == r) ||
					(callMeta.EvidenceArtifactRef != "" && callMeta.EvidenceArtifactRef == r) {
					return true
				}
			}
		}
		return false
	}

	inboxPrefix := records.ConvPrefix + callerCID + ":inbox:"
	for k, v := range workingSet {
		obj, ok := v.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if strings.HasPrefix(k, inboxPrefix) &&
			obj["status"] == "delivered" &&
			matchesAny(obj["artifactRefs"]) {
			return true
		}
		if strings.HasPrefix(k, records.DelegationPrefix) &&
			obj["targetConversationId"] == callerCID &&
			obj["status"] != "queued" &&
			matchesAny(obj["artifactRefs"]) {
			return true
		}
	}
	return false
}

// FindAccessibleArtifactProducer resolves an accessible closed producer call matching
// artifactRef (`p1.<sha256>` or `<sha256>`) using zero journal preads.
func FindAccessibleArtifactProducer(j *storage.Journal, callerCID, artifactRef string) (producerCallRef, digest string, ok bool) {
	if j == nil || !IsValidArtifactOrContinuationRef(artifactRef) {
		return "", "", false
	}
	ws := j.WorkingSet()
	for _, match := range j.FindMatchingArtifactProducers(artifactRef) {
		if CanConversationAccessArtifactMeta(ws, callerCID, match.Meta) {
			return match.Meta.CallRef, match.Digest, true
		}
	}
	return "", "", false
}

// ConversationHasArtifactAccessSources performs a zero-pread check for whether cid has
// transferred artifacts (delivered inbox OR assigned non-queued delegation) or its own
// persisted call artifacts (used by the unified read_artifact mounting predicate).
func ConversationHasArtifactAccessSources(j *storage.Journal, cid string) (hasTransferred, hasOwn bool) {
	if j == nil || cid == "" {
		return false, false
	}
	inboxPrefix := records.ConvPrefix + cid + ":inbox:"
	for k, v := range j.WorkingSet() {
		obj, ok := v.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		isDeliveredInbox := strings.HasPrefix(k, inboxPrefix) && obj["status"] == "delivered"
		isAssignedDelegation := strings.HasPrefix(k, records.DelegationPrefix) &&
			obj["targetConversationId"] == cid &&
			obj["status"] != "queued"
		if !isDeliveredInbox && !isAssignedDelegation {
			continue
		}
		switch refs := obj["artifactRefs"].(type) {
		case []any:
			if len(refs) > 0 {
				hasTransferred = true
			}
		case []string:
			if len(refs) > 0 {
				hasTransferred = true
			}
		}
		if hasTransferred {
			break
		}
	}
	hasOwn = j.HasOwnPersistedArtifacts(cid)
	return hasTransferred, hasOwn
}

// ReadArtifactSlice executes the terminal read_artifact({ artifactRef, offset?, limit? })
// operation against j and artifactsDir:
//   - invalid ref or offset > totalBytes -> 400 invalid-arguments
//   - missing or unauthorized ref -> 404 artifact-not-found
//   - missing or tampered backing file -> 503 artifact-unavailable
//   - limit defaults to and clamps safely at maxLimit (default 65,536 B).
func ReadArtifactSlice(
	j *storage.Journal,
	artifactsDir string,
	callerCID string,
	artifactRef string,
	offset int,
	limit *int,
	maxLimit *int,
) (string, error) {
	if !IsValidArtifactOrContinuationRef(artifactRef) {
		return "", errors.NewService("invalid-arguments", 400, "invalid artifactRef", map[string]any{
			"field":       "artifactRef",
			"artifactRef": artifactRef,
		})
	}
	_, digest, found := FindAccessibleArtifactProducer(j, callerCID, artifactRef)
	if !found {
		return "", errors.NewService("artifact-not-found", 404, "", map[string]any{
			"artifactRef": artifactRef,
		})
	}
	rawBytes, err := storage.ReadVerifiedArtifactFile(artifactsDir, digest+".json", digest, artifactRef)
	if err != nil {
		return "", err
	}
	if offset < 0 || offset > len(rawBytes) {
		return "", errors.NewService("invalid-arguments", 400, "offset out of range", map[string]any{
			"field":      "offset",
			"offset":     offset,
			"totalBytes": len(rawBytes),
		})
	}
	capBytes := definitions.DefaultFallbackToolOutputBytes
	if maxLimit != nil {
		capBytes = max(*maxLimit, definitions.MinBatchPerCallOutputBytes)
	}
	reqLimit := capBytes
	if limit != nil {
		if *limit < 1 {
			return "", errors.NewService("invalid-arguments", 400, "limit must be >= 1", map[string]any{"field": "limit"})
		}
		reqLimit = min(*limit, capBytes)
	}
	return EncodeArtifactPage(artifactRef, string(rawBytes), offset, reqLimit, capBytes)
}

// ValidateTransferredArtifactRefs validates that every artifactRef in refs is syntactically
// valid (`p1.<64-hex>` or `<64-hex>`) and accessible to callerCID, returning deduplicated refs.
func ValidateTransferredArtifactRefs(j *storage.Journal, callerCID string, refs []string) ([]string, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(refs))
	for _, ref := range refs {
		if !IsValidArtifactOrContinuationRef(ref) {
			return nil, errors.NewService("invalid-arguments", 400, "invalid artifactRef", map[string]any{
				"field":       "artifactRefs",
				"artifactRef": ref,
			})
		}
		if _, _, ok := FindAccessibleArtifactProducer(j, callerCID, ref); !ok {
			return nil, errors.NewService("artifact-not-found", 404, "", map[string]any{
				"artifactRef": ref,
			})
		}
		if !slices.Contains(out, ref) {
			out = append(out, ref)
		}
	}
	return out, nil
}
