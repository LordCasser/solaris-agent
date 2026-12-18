package observation

import (
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// MaxToolFactsByRefs is the maximum number of callRefs accepted by ToolFactsByRefs.
const MaxToolFactsByRefs = 256

// ToolFactsOptions configures branch-aware ToolFactsInBranch queries.
// Default IncludeValues=false and IncludeArguments=false perform zero artifacts/ disk reads.
type ToolFactsOptions struct {
	TurnID           string
	Limit            *int
	Cursor           int
	IncludeValues    bool
	IncludeArguments bool
	ArtifactsDir     string
}

// ToolFactsByRefsOptions configures branch-aware batch ToolFactsByRefs queries.
// Default IncludeValues=false and IncludeArguments=false perform zero artifacts/ disk reads.
type ToolFactsByRefsOptions struct {
	ConversationID   string
	IncludeValues    bool
	IncludeArguments bool
	ArtifactsDir     string
}

// ToolFactsByRefsResult is the result of ToolFactsByRefs.
type ToolFactsByRefsResult struct {
	Items     []map[string]any `json:"items"`
	Missing   []string         `json:"missing"`
	CommitSeq uint64           `json:"commitSeq"`
}

// ToMap converts ToolFactsByRefsResult into its canonical JSON object map.
func (r *ToolFactsByRefsResult) ToMap() map[string]any {
	if r == nil {
		return nil
	}
	items := r.Items
	if items == nil {
		items = []map[string]any{}
	}
	missing := r.Missing
	if missing == nil {
		missing = []string{}
	}
	return map[string]any{
		"items":     items,
		"missing":   missing,
		"commitSeq": r.CommitSeq,
	}
}

// CallArgumentsMeta summarizes persisted call:<callRef> rawArguments and prepared metadata
// with zero artifacts/ disk I/O.
type CallArgumentsMeta struct {
	ArgumentsBytes       uint64
	HasArgumentsBytes    bool
	ArgumentsArtifactRef string
	ArgumentsOversized   bool
	InlineRaw            string
	HasInlineRaw         bool
	PreparedArtifactRef  string
	PreparedStubBytes    uint64
}

// ExtractCallID extracts the provider-facing callId from `call.callId` or `call.schedule.callId`.
func ExtractCallID(val map[string]any) string {
	if val == nil {
		return ""
	}
	if cid := strField(val, "callId"); cid != "" {
		return cid
	}
	return nestedStrField(val, "schedule", "callId")
}

// BuildToolScheduleView projects `call.schedule` into `{ batchRef, ack?, delivered?: true }`,
// strictly omitting `delivered` unless it is `true`.
func BuildToolScheduleView(val map[string]any) map[string]any {
	if val == nil {
		return nil
	}
	sched, ok := val["schedule"].(map[string]any)
	if !ok || sched == nil {
		return nil
	}
	batchRef := strField(sched, "batchRef")
	if batchRef == "" {
		return nil
	}
	out := map[string]any{
		"batchRef": batchRef,
	}
	if ack := strField(sched, "ack"); ack == "running" || ack == "queued" {
		out["ack"] = ack
	}
	if delivered, ok := sched["delivered"].(bool); ok && delivered {
		out["delivered"] = true
	}
	return out
}

// InspectCallArgumentsMeta classifies persisted `rawArguments` and `prepared` on `call:<callRef>`
// without touching disk, filtering out both Go/Rust CAS stubs and cross-language internal markers
// so markers never leak into inline Watch or ToolFact projections.
func InspectCallArgumentsMeta(val map[string]any) CallArgumentsMeta {
	if val == nil {
		return CallArgumentsMeta{}
	}
	var meta CallArgumentsMeta

	if oversized, ok := val["argumentsOversized"].(bool); ok && oversized {
		meta.ArgumentsOversized = true
		if b, ok := util.ParseSafeNonNegInt(val["argumentsBytes"]); ok {
			meta.ArgumentsBytes = b
			meta.HasArgumentsBytes = true
		}
	} else if s, ok := val["rawArguments"].(string); ok {
		if aref, b, isOffload := parseStringOffloadMarker(s); isOffload {
			meta.ArgumentsArtifactRef = aref
			meta.ArgumentsBytes = b
			meta.HasArgumentsBytes = true
		} else if b, isOversized := parseStringOversizedMarker(s); isOversized {
			meta.ArgumentsOversized = true
			meta.ArgumentsBytes = b
			meta.HasArgumentsBytes = true
		} else {
			meta.InlineRaw = s
			meta.HasInlineRaw = true
			meta.ArgumentsBytes = uint64(len(s))
			meta.HasArgumentsBytes = true
		}
	} else if aref, b, ok := records.ParseOffloadStub(val["rawArguments"]); ok {
		meta.ArgumentsArtifactRef = aref
		meta.ArgumentsBytes = b
		if ab, ok := util.ParseSafeNonNegInt(val["argumentsBytes"]); ok {
			meta.ArgumentsBytes = ab
		}
		meta.HasArgumentsBytes = true
	} else if b, ok := util.ParseSafeNonNegInt(val["argumentsBytes"]); ok {
		meta.ArgumentsBytes = b
		meta.HasArgumentsBytes = true
	}

	if pref, pbytes, ok := records.ParseOffloadStub(val["prepared"]); ok {
		meta.PreparedArtifactRef = pref
		meta.PreparedStubBytes = pbytes
	} else if pref, pbytes, ok := parsePreparedRefMarker(val["prepared"]); ok {
		meta.PreparedArtifactRef = pref
		meta.PreparedStubBytes = pbytes
	}
	return meta
}

func parseStringOffloadMarker(s string) (string, uint64, bool) {
	if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' {
		return "", 0, false
	}
	decoded, err := util.DecodeStrictJSON([]byte(s))
	if err != nil {
		return "", 0, false
	}
	obj, ok := decoded.(map[string]any)
	if !ok || len(obj) != 2 {
		return "", 0, false
	}
	aref, okRef := obj["argumentsRef"].(string)
	b, okBytes := util.ParseSafeNonNegInt(obj["bytes"])
	if !okRef || !okBytes || !util.IsValidArtifactRef(aref) || b <= records.InlineArgumentBytes {
		return "", 0, false
	}
	return aref, b, true
}

func parseStringOversizedMarker(s string) (uint64, bool) {
	if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' {
		return 0, false
	}
	decoded, err := util.DecodeStrictJSON([]byte(s))
	if err != nil {
		return 0, false
	}
	obj, ok := decoded.(map[string]any)
	if !ok || len(obj) != 1 {
		return 0, false
	}
	b, okBytes := util.ParseSafeNonNegInt(obj["_oversizedBytes"])
	if !okBytes || b <= tools.MaxArgumentBytes {
		return 0, false
	}
	return b, true
}

func parsePreparedRefMarker(v any) (string, uint64, bool) {
	obj, ok := v.(map[string]any)
	if !ok || len(obj) != 2 {
		return "", 0, false
	}
	pref, okRef := obj["preparedRef"].(string)
	b, okBytes := util.ParseSafeNonNegInt(obj["bytes"])
	if !okRef || !okBytes || !util.IsValidArtifactRef(pref) || b <= records.InlineArgumentBytes {
		return "", 0, false
	}
	return pref, b, true
}

// BuildToolFact constructs the lightweight read-only ToolFact map for a call:<callRef> record
// with zero artifacts/ disk reads.
func BuildToolFact(val map[string]any) map[string]any {
	dispatchStarted, _ := val["dispatchStarted"].(bool)
	fact := map[string]any{
		"callRef":         strField(val, "callRef"),
		"conversationId":  strField(val, "conversationId"),
		"name":            strField(val, "name"),
		"status":          strField(val, "status"),
		"turnId":          strField(val, "turnId"),
		"requestId":       strField(val, "requestId"),
		"dispatchStarted": dispatchStarted,
	}
	if callID := ExtractCallID(val); callID != "" {
		fact["callId"] = callID
	}
	if iid := strField(val, "interactionId"); iid != "" {
		fact["interactionId"] = iid
	}
	if errObj, ok := val["error"].(map[string]any); ok && errObj != nil {
		fact["error"] = util.DeepCloneJSON(errObj)
	}
	if eu, ok := val["effectUncertain"].(bool); ok {
		fact["effectUncertain"] = eu
	}
	if ev, ok := val["evidence"].(map[string]any); ok && ev != nil {
		if b, okB := util.ParseSafeNonNegInt(ev["bytes"]); okB {
			fact["evidenceBytes"] = b
		} else if evVal, hasVal := ev["value"]; hasVal {
			if raw, err := util.CanonicalJSONBytes(evVal); err == nil {
				fact["evidenceBytes"] = uint64(len(raw))
			}
		}
		if aref := strField(ev, "artifactRef"); aref != "" {
			fact["artifactRef"] = aref
		}
	}
	if cont, ok := val["continuation"].(map[string]any); ok && cont != nil {
		fact["continuation"] = util.DeepCloneJSON(cont)
		if _, hasRef := fact["artifactRef"]; !hasRef {
			if p1 := strField(cont, "p1"); p1 != "" {
				fact["artifactRef"] = p1
			}
		}
	}

	argMeta := InspectCallArgumentsMeta(val)
	if argMeta.HasArgumentsBytes {
		fact["argumentsBytes"] = argMeta.ArgumentsBytes
	}
	if argMeta.ArgumentsArtifactRef != "" {
		fact["argumentsArtifactRef"] = argMeta.ArgumentsArtifactRef
	}
	if argMeta.ArgumentsOversized {
		fact["argumentsOversized"] = true
	}
	if argMeta.PreparedArtifactRef != "" {
		fact["preparedArtifactRef"] = argMeta.PreparedArtifactRef
	}
	if sched := BuildToolScheduleView(val); sched != nil {
		fact["schedule"] = sched
	}
	return fact
}

func hydrateToolFactValue(fact, val map[string]any, artifactsDir string) error {
	ev, ok := val["evidence"].(map[string]any)
	if !ok || ev == nil {
		return nil
	}
	if aref := strField(ev, "artifactRef"); aref != "" {
		evBytes, _ := util.ParseSafeNonNegInt(ev["bytes"])
		loaded, err := tools.LoadEvidenceValue(artifactsDir, &records.CallEvidence{
			ArtifactRef: aref,
			Bytes:       evBytes,
		})
		if err != nil {
			return err
		}
		if loaded != nil {
			fact["value"] = loaded
		}
		return nil
	}
	if v, hasVal := ev["value"]; hasVal && v != nil {
		fact["value"] = util.DeepCloneJSON(v)
	}
	return nil
}

func hydrateToolFactArguments(fact, val map[string]any, artifactsDir string) error {
	meta := InspectCallArgumentsMeta(val)
	if !meta.ArgumentsOversized {
		if meta.HasInlineRaw {
			fact["rawArguments"] = meta.InlineRaw
		} else if meta.ArgumentsArtifactRef != "" {
			raw, err := tools.ReadVerifiedArgumentsArtifact(artifactsDir, meta.ArgumentsArtifactRef)
			if err != nil {
				return err
			}
			fact["rawArguments"] = raw
		}
	}

	// Preserve falsy prepared values (`false`, `0`, `""`, `{}`, `[]`); omit ONLY when nil/missing.
	if prep, exists := val["prepared"]; exists && prep != nil {
		if meta.PreparedArtifactRef != "" {
			rawBytes, err := storage.ReadVerifiedArtifact(artifactsDir, meta.PreparedArtifactRef, ".json")
			if err != nil {
				return err
			}
			if meta.PreparedStubBytes > 0 && uint64(len(rawBytes)) != meta.PreparedStubBytes {
				return errors.NewService("artifact-unavailable", 503, "", map[string]any{
					"artifactRef": meta.PreparedArtifactRef,
				})
			}
			decoded, err := util.DecodeStrictJSON(rawBytes)
			if err != nil {
				return errors.NewService("artifact-unavailable", 503, "", map[string]any{
					"artifactRef": meta.PreparedArtifactRef,
				}).WithCause(err)
			}
			if decoded != nil {
				fact["prepared"] = decoded
			}
		} else {
			fact["prepared"] = util.DeepCloneJSON(prep)
		}
	}
	return nil
}

// ToolFactsInBranch performs indexed, branch-aware tool call fact queries, filtering through
// SecondaryMetaIndex first and preading ONLY the sliced [cursor..cursor+limit] page.
// Default options perform zero artifacts/ disk reads.
func ToolFactsInBranch(
	j *storage.Journal,
	branchID string,
	conversationID string,
	opts ToolFactsOptions,
) ([]map[string]any, error) {
	if opts.Cursor < 0 {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field":  "cursor",
			"cursor": opts.Cursor,
		})
	}
	if opts.Limit != nil && *opts.Limit < 0 {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field": "limit",
			"limit": *opts.Limit,
		})
	}

	resolved, err := resolveBranchView(j, branchID)
	if err != nil {
		return nil, err
	}

	calls := j.ResolveBranchCallsMeta(resolved.branchSeqs)
	matched := make([]storage.BranchCallMeta, 0, len(calls))
	for _, c := range calls {
		if conversationID != "" && c.Meta.ConversationID != conversationID {
			continue
		}
		if opts.TurnID != "" {
			if c.Meta.TurnID == nil || *c.Meta.TurnID != opts.TurnID {
				continue
			}
		}
		matched = append(matched, c)
	}

	if opts.Cursor >= len(matched) {
		return []map[string]any{}, nil
	}
	sliced := matched[opts.Cursor:]
	if opts.Limit != nil {
		sliced = sliced[:min(len(sliced), *opts.Limit)]
	}

	var artifactsDir string
	if opts.IncludeValues || opts.IncludeArguments {
		artifactsDir = ResolveArtifactsDir(j, opts.ArtifactsDir)
	}

	items := make([]map[string]any, 0, len(sliced))
	for _, c := range sliced {
		raw, err := j.ReadRecordAtSeq(c.Seq, c.Key)
		if err != nil {
			return nil, err
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		fact := BuildToolFact(obj)
		if opts.IncludeValues {
			if err := hydrateToolFactValue(fact, obj, artifactsDir); err != nil {
				return nil, err
			}
		}
		if opts.IncludeArguments {
			if err := hydrateToolFactArguments(fact, obj, artifactsDir); err != nil {
				return nil, err
			}
		}
		items = append(items, fact)
	}
	return items, nil
}

// ToolFactsByRefs performs batch, deduplicated (max 256), branch- and optional conversation-scoped
// O(k) tool fact lookups. Default options perform zero artifacts/ disk reads.
func ToolFactsByRefs(
	j *storage.Journal,
	branchID string,
	callRefs []string,
	opts ToolFactsByRefsOptions,
) (*ToolFactsByRefsResult, error) {
	if len(callRefs) > MaxToolFactsByRefs {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field":  "callRefs",
			"max":    MaxToolFactsByRefs,
			"actual": len(callRefs),
		})
	}

	dedup := make([]string, 0, len(callRefs))
	seen := make(map[string]struct{}, len(callRefs))
	for _, ref := range callRefs {
		if ref == "" || strings.TrimSpace(ref) == "" {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
				"field":  "callRefs",
				"reason": "empty-call-ref",
			})
		}
		if _, dup := seen[ref]; !dup {
			seen[ref] = struct{}{}
			dedup = append(dedup, ref)
		}
	}

	resolved, err := resolveBranchView(j, branchID)
	if err != nil {
		return nil, err
	}
	commitSeq := j.Seq()
	if len(dedup) == 0 {
		return &ToolFactsByRefsResult{
			Items:     []map[string]any{},
			Missing:   []string{},
			CommitSeq: commitSeq,
		}, nil
	}

	var artifactsDir string
	if opts.IncludeValues || opts.IncludeArguments {
		artifactsDir = ResolveArtifactsDir(j, opts.ArtifactsDir)
	}

	items := make([]map[string]any, 0, len(dedup))
	missing := make([]string, 0)
	for _, cref := range dedup {
		seq, meta, found := j.ResolveCallMetaInBranch(cref, resolved.branchSeqs)
		if !found || (opts.ConversationID != "" && meta.ConversationID != opts.ConversationID) {
			missing = append(missing, cref)
			continue
		}
		raw, err := j.ReadRecordAtSeq(seq, records.CallKey(cref))
		if err != nil {
			return nil, err
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			missing = append(missing, cref)
			continue
		}
		fact := BuildToolFact(obj)
		if opts.IncludeValues {
			if err := hydrateToolFactValue(fact, obj, artifactsDir); err != nil {
				return nil, err
			}
		}
		if opts.IncludeArguments {
			if err := hydrateToolFactArguments(fact, obj, artifactsDir); err != nil {
				return nil, err
			}
		}
		items = append(items, fact)
	}

	return &ToolFactsByRefsResult{
		Items:     items,
		Missing:   missing,
		CommitSeq: commitSeq,
	}, nil
}

// ToolValueInBranch performs branch-aware, O(1)-pread tool evidence hydration
// (`503 artifact-unavailable` on missing/symlink/tampered/corrupt artifact).
func ToolValueInBranch(
	j *storage.Journal,
	branchID string,
	callRef string,
	artifactsDir string,
) (any, error) {
	if callRef == "" || strings.TrimSpace(callRef) == "" {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field": "callRef",
		})
	}
	resolved, err := resolveBranchView(j, branchID)
	if err != nil {
		return nil, err
	}
	seq, _, found := j.ResolveCallMetaInBranch(callRef, resolved.branchSeqs)
	if !found {
		return nil, nil
	}
	raw, err := j.ReadRecordAtSeq(seq, records.CallKey(callRef))
	if err != nil {
		return nil, err
	}
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return nil, nil
	}
	ev, ok := obj["evidence"].(map[string]any)
	if !ok || ev == nil {
		return nil, nil
	}
	if aref := strField(ev, "artifactRef"); aref != "" {
		evBytes, _ := util.ParseSafeNonNegInt(ev["bytes"])
		return tools.LoadEvidenceValue(ResolveArtifactsDir(j, artifactsDir), &records.CallEvidence{
			ArtifactRef: aref,
			Bytes:       evBytes,
		})
	}
	if v, hasVal := ev["value"]; hasVal && v != nil {
		return util.DeepCloneJSON(v), nil
	}
	return nil, nil
}
