package observation

import (
	"bytes"
	"cmp"
	"encoding/base64"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// DefaultReadArtifactBytes is the default single-slice byte limit for ReadArtifact (1 MiB).
	DefaultReadArtifactBytes = 1_048_576

	// MaxReadArtifactBytes is the hard maximum single-slice byte limit for ReadArtifact (20 MiB).
	MaxReadArtifactBytes = 20_971_520
)

// ArtifactKind identifies the semantic payload kind of a persisted content-addressed artifact.
type ArtifactKind string

const (
	ArtifactKindJSON   ArtifactKind = "json"
	ArtifactKindText   ArtifactKind = "text"
	ArtifactKindBinary ArtifactKind = "binary"
)

// ArtifactSourceKind identifies the producer provenance tier of a branch-owned artifact.
type ArtifactSourceKind string

const (
	ArtifactSourceToolContinuation ArtifactSourceKind = "tool_continuation"
	ArtifactSourceToolEvidence     ArtifactSourceKind = "tool_evidence"
	ArtifactSourceToolArguments    ArtifactSourceKind = "tool_arguments"
	ArtifactSourceToolPrepared     ArtifactSourceKind = "tool_prepared"
	ArtifactSourceResponseBody     ArtifactSourceKind = "response_body"
	ArtifactSourceToolImage        ArtifactSourceKind = "tool_image"
	ArtifactSourceMessageImage     ArtifactSourceKind = "message_image"
)

// ArtifactSource is the zero-disk-I/O, zero-pread provenance descriptor for a branch-owned
// persisted artifact returned by ResolveArtifactSource and attached to ArtifactSlice.
type ArtifactSource struct {
	ArtifactRef    string             `json:"artifactRef"`
	SHA256         string             `json:"sha256"`
	ContentKind    ArtifactKind       `json:"contentKind"`
	Kind           ArtifactSourceKind `json:"kind"`
	ConversationID string             `json:"conversationId"`
	TurnID         *string            `json:"turnId,omitempty"`
	CallRef        *string            `json:"callRef,omitempty"`
	ToolName       *string            `json:"toolName,omitempty"`
	RequestRef     *string            `json:"requestRef,omitempty"`
	Model          *string            `json:"model,omitempty"`
	Purpose        *string            `json:"purpose,omitempty"`
	MessageIndex   *uint64            `json:"messageIndex,omitempty"`
	Role           *string            `json:"role,omitempty"`
}

// ToMap converts ArtifactSource into its canonical cross-language JSON object map.
func (s *ArtifactSource) ToMap() map[string]any {
	if s == nil {
		return nil
	}
	out := map[string]any{
		"artifactRef":    s.ArtifactRef,
		"sha256":         s.SHA256,
		"contentKind":    string(s.ContentKind),
		"kind":           string(s.Kind),
		"conversationId": s.ConversationID,
	}
	if s.TurnID != nil && *s.TurnID != "" {
		out["turnId"] = *s.TurnID
	}
	switch s.Kind {
	case ArtifactSourceToolContinuation,
		ArtifactSourceToolEvidence,
		ArtifactSourceToolArguments,
		ArtifactSourceToolPrepared,
		ArtifactSourceToolImage:
		if s.CallRef != nil {
			out["callRef"] = *s.CallRef
		}
		if s.ToolName != nil {
			out["toolName"] = *s.ToolName
		}
	case ArtifactSourceResponseBody:
		if s.RequestRef != nil {
			out["requestRef"] = *s.RequestRef
		}
		if s.Model != nil {
			out["model"] = *s.Model
		}
		if s.Purpose != nil {
			out["purpose"] = *s.Purpose
		}
	case ArtifactSourceMessageImage:
		if s.MessageIndex != nil {
			out["messageIndex"] = *s.MessageIndex
		}
		if s.Role != nil {
			out["role"] = *s.Role
		}
		if s.CallRef != nil && *s.CallRef != "" {
			out["callRef"] = *s.CallRef
		}
		if s.ToolName != nil && *s.ToolName != "" {
			out["toolName"] = *s.ToolName
		}
	}
	return out
}

// ReadArtifactOptions configures bounded byte slicing and artifact directory resolution for ReadArtifact.
type ReadArtifactOptions struct {
	Offset       uint64
	Limit        *int
	ArtifactsDir string
}

// ArtifactSlice is the verified byte slice returned by ReadArtifact.
type ArtifactSlice struct {
	ArtifactRef string         `json:"artifactRef"`
	SHA256      string         `json:"sha256"`
	Kind        ArtifactKind   `json:"kind"`
	Bytes       []byte         `json:"-"`
	Offset      uint64         `json:"offset"`
	TotalBytes  uint64         `json:"totalBytes"`
	Done        bool           `json:"done"`
	Source      ArtifactSource `json:"source"`
}

// ToMap converts ArtifactSlice into its canonical JSON object map with Base64 bytes.
func (s *ArtifactSlice) ToMap() map[string]any {
	if s == nil {
		return nil
	}
	return map[string]any{
		"artifactRef": s.ArtifactRef,
		"sha256":      s.SHA256,
		"kind":        string(s.Kind),
		"bytesBase64": base64.StdEncoding.EncodeToString(s.Bytes),
		"offset":      s.Offset,
		"totalBytes":  s.TotalBytes,
		"done":        s.Done,
		"source":      s.Source.ToMap(),
	}
}

func toolArtifactSource(
	artifactRef string,
	sha256 string,
	contentKind ArtifactKind,
	kind ArtifactSourceKind,
	meta records.CallMeta,
) *ArtifactSource {
	var turnID *string
	if meta.TurnID != nil && *meta.TurnID != "" {
		v := *meta.TurnID
		turnID = &v
	}
	callRef := meta.CallRef
	toolName := meta.Name
	return &ArtifactSource{
		ArtifactRef:    artifactRef,
		SHA256:         sha256,
		ContentKind:    contentKind,
		Kind:           kind,
		ConversationID: meta.ConversationID,
		TurnID:         turnID,
		CallRef:        &callRef,
		ToolName:       &toolName,
	}
}

// resolveArtifactSourceInBranch executes deterministic zero-disk-I/O, zero-pread artifact
// ownership and provenance resolution strictly across all 8 cross-language tiers:
//   - Tier 0 (`p1.<64-hex>`): `CallMeta.P1` earliest `(firstCommitSeq ASC, changeIndex ASC)` -> `tool_continuation` (`text`)
//   - Tier (a1): `CallMeta.EvidenceArtifactRef` -> `tool_evidence` (`json`)
//   - Tier (a2): `CallMeta.ArgsArtifactRef` -> `tool_arguments` (`json`)
//   - Tier (a3): `CallMeta.PreparedArtifactRef` -> `tool_prepared` (`json`)
//   - Tier (b): `RequestMeta.ResultBodyArtifactRef` earliest `(commitSeq ASC, requestRef ASCII ASC)` -> `response_body` (`json`)
//   - Tier (c): `CallMeta.ContinuationDigest` -> `tool_continuation` (`text`)
//   - Tier (d1): `CallMeta.ReceiptImageRefs` -> `tool_image` (`binary`)
//   - Tier (d2): `MessageMeta.ImageArtifactRefs` earliest `(conversationId ASCII ASC, messageIndex ASC)` -> `message_image` (`binary`)
func resolveArtifactSourceInBranch(
	j *storage.Journal,
	branchID string,
	artifactRef string,
) (source *ArtifactSource, filename string, err error) {
	if !tools.IsValidArtifactOrContinuationRef(artifactRef) {
		return nil, "", errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field":       "artifactRef",
			"artifactRef": artifactRef,
		})
	}

	resolved, err := resolveBranchView(j, branchID)
	if err != nil {
		return nil, "", err
	}

	// Already deterministically sorted by (firstCommitSeq ASC, changeIndex ASC, key ASCII ASC).
	branchCalls := j.ResolveBranchCallsMeta(resolved.branchSeqs)

	// Tier 0: `p1.<64-hex>` -> literal match on visible CallMeta.P1.
	if strings.HasPrefix(artifactRef, "p1.") {
		for _, c := range branchCalls {
			if c.Meta.P1 == artifactRef && util.IsValidArtifactRef(c.Meta.ContinuationDigest) {
				digest := c.Meta.ContinuationDigest
				return toolArtifactSource(
					artifactRef,
					digest,
					ArtifactKindText,
					ArtifactSourceToolContinuation,
					c.Meta,
				), digest + ".json", nil
			}
		}
		return nil, "", nil
	}

	// Tier (a1): CallMeta.EvidenceArtifactRef -> `tool_evidence` (json)
	for _, c := range branchCalls {
		if c.Meta.EvidenceArtifactRef == artifactRef {
			return toolArtifactSource(
				artifactRef,
				artifactRef,
				ArtifactKindJSON,
				ArtifactSourceToolEvidence,
				c.Meta,
			), artifactRef + ".json", nil
		}
	}

	// Tier (a2): CallMeta.ArgsArtifactRef -> `tool_arguments` (json)
	for _, c := range branchCalls {
		if c.Meta.ArgsArtifactRef == artifactRef {
			return toolArtifactSource(
				artifactRef,
				artifactRef,
				ArtifactKindJSON,
				ArtifactSourceToolArguments,
				c.Meta,
			), artifactRef + ".json", nil
		}
	}

	// Tier (a3): CallMeta.PreparedArtifactRef -> `tool_prepared` (json)
	for _, c := range branchCalls {
		if c.Meta.PreparedArtifactRef == artifactRef {
			return toolArtifactSource(
				artifactRef,
				artifactRef,
				ArtifactKindJSON,
				ArtifactSourceToolPrepared,
				c.Meta,
			), artifactRef + ".json", nil
		}
	}

	// Tier (b): Branch-visible RequestMeta.ResultBodyArtifactRef sorted by (commitSeq ASC, requestRef ASCII ASC).
	branchRequests := j.ResolveBranchRequestsMeta(resolved.timeline, resolved.branchID, resolved.visSeqs)
	for _, r := range branchRequests {
		if r.Meta.ResultBodyArtifactRef == artifactRef {
			reqRef := r.Meta.RequestRef
			model := r.Meta.Model
			purpose := cmp.Or(r.Meta.Purpose, "turn")
			return &ArtifactSource{
				ArtifactRef:    artifactRef,
				SHA256:         artifactRef,
				ContentKind:    ArtifactKindJSON,
				Kind:           ArtifactSourceResponseBody,
				ConversationID: r.Meta.ConversationID,
				TurnID:         nonEmptyStrPtr(r.Meta.TurnID),
				RequestRef:     &reqRef,
				Model:          &model,
				Purpose:        &purpose,
			}, artifactRef + ".json", nil
		}
	}

	// Tier (c): CallMeta.ContinuationDigest -> `tool_continuation` (text)
	for _, c := range branchCalls {
		if c.Meta.ContinuationDigest == artifactRef {
			return toolArtifactSource(
				artifactRef,
				artifactRef,
				ArtifactKindText,
				ArtifactSourceToolContinuation,
				c.Meta,
			), artifactRef + ".json", nil
		}
	}

	// Tier (d1): CallMeta.ReceiptImageRefs -> `tool_image` (binary), strictly BEFORE Tier (d2).
	for _, c := range branchCalls {
		if slices.Contains(c.Meta.ReceiptImageRefs, artifactRef) {
			return toolArtifactSource(
				artifactRef,
				artifactRef,
				ArtifactKindBinary,
				ArtifactSourceToolImage,
				c.Meta,
			), artifactRef + ".bin", nil
		}
	}

	// Tier (d2): MessageMeta.ImageArtifactRefs sorted by (conversationId ASCII ASC, messageIndex ASC) -> `message_image` (binary).
	// Includes role: "event", excludes inline <= 8 KiB images (which carry sha256 only, no artifactRef),
	// and excludes queued pending-directive images (not committed messages).
	branchMessages := j.ResolveAllBranchMessagesMeta(resolved.branchSeqs)
	for _, mm := range branchMessages {
		if slices.Contains(mm.ImageArtifactRefs, artifactRef) {
			var turnID *string
			if mm.TurnID != nil && *mm.TurnID != "" {
				v := *mm.TurnID
				turnID = &v
			}
			idx := mm.Index
			role := mm.Role
			return &ArtifactSource{
				ArtifactRef:    artifactRef,
				SHA256:         artifactRef,
				ContentKind:    ArtifactKindBinary,
				Kind:           ArtifactSourceMessageImage,
				ConversationID: mm.CID,
				TurnID:         turnID,
				CallRef:        nonEmptyStrPtr(mm.CallRef),
				ToolName:       nonEmptyStrPtr(mm.Name),
				MessageIndex:   &idx,
				Role:           &role,
			}, artifactRef + ".bin", nil
		}
	}

	return nil, "", nil
}

// ResolveArtifactSource resolves branch-scoped artifact provenance purely from SecondaryMetaIndex
// with ZERO artifacts/ disk I/O and ZERO journal.jsonl body preads.
// Returns (nil, nil) when artifactRef is unowned on the target branch (including cross-branch,
// inline <= 8 KiB images, and queued pending-directive images).
func ResolveArtifactSource(j *storage.Journal, branchID, artifactRef string) (*ArtifactSource, error) {
	src, _, err := resolveArtifactSourceInBranch(j, branchID, artifactRef)
	if err != nil {
		return nil, err
	}
	return src, nil
}

// ReadArtifact performs branch-scoped, symlink-safe, full-file SHA-256-verified read-only slicing.
// Always rejects symlinks and verifies full-file SHA-256 BEFORE applying offset/limit slicing —
// even when opts.Offset >= totalBytes (`503 artifact-unavailable` on missing/symlink/tampered file).
func ReadArtifact(
	j *storage.Journal,
	branchID string,
	artifactRef string,
	opts ReadArtifactOptions,
) (*ArtifactSlice, error) {
	if !tools.IsValidArtifactOrContinuationRef(artifactRef) {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field":       "artifactRef",
			"artifactRef": artifactRef,
		})
	}
	if opts.Offset > util.MaxSafeInt {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field":  "offset",
			"offset": opts.Offset,
		})
	}
	limit := DefaultReadArtifactBytes
	if opts.Limit != nil {
		limit = *opts.Limit
		if limit < 1 || limit > MaxReadArtifactBytes {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
				"field":    "limit",
				"limit":    limit,
				"maxBytes": MaxReadArtifactBytes,
			})
		}
	}

	source, filename, err := resolveArtifactSourceInBranch(j, branchID, artifactRef)
	if err != nil {
		return nil, err
	}
	if source == nil {
		return nil, errors.NewService("artifact-not-found", 404, "", map[string]any{
			"artifactRef": artifactRef,
		})
	}

	artifactsDir := ResolveArtifactsDir(j, opts.ArtifactsDir)
	// Always verify non-symlink regular file + full-file SHA-256 BEFORE slicing (even when offset >= totalBytes).
	raw, err := storage.ReadVerifiedArtifactFile(artifactsDir, filename, source.SHA256, artifactRef)
	if err != nil {
		return nil, err
	}

	totalBytes := uint64(len(raw))
	var sliceBytes []byte
	var done bool
	if opts.Offset >= totalBytes {
		sliceBytes = []byte{}
		done = true
	} else {
		start := int(opts.Offset)
		end := min(start+limit, len(raw))
		sliceBytes = bytes.Clone(raw[start:end])
		done = opts.Offset+uint64(len(sliceBytes)) >= totalBytes
	}

	return &ArtifactSlice{
		ArtifactRef: artifactRef,
		SHA256:      source.SHA256,
		Kind:        source.ContentKind,
		Bytes:       sliceBytes,
		Offset:      opts.Offset,
		TotalBytes:  totalBytes,
		Done:        done,
		Source:      *source,
	}, nil
}
