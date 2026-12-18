// Package session implements Solaris Go SDK's L5.1 Session, SessionInspector,
// ConversationHandle, ConversationRegistry, orthogonal Directive control plane,
// single-lock atomic ResumeAll, overrides/limits/metadata management, timeline
// rewind/rebind/safePoints, and inbox/watch coordination.
//
// Layer 5, subRank 1 (SINGLE Go package, zero subpackages): imports ONLY Go stdlib,
// L0–L4, and L5.0 (internal/observation). Strictly forbids importing internal/server,
// root solarisagent, or unsafe.
//
// Global lock ordering (strictly acyclic):
//
//	SessionCore.mu -> drivers.mu -> driver.mu
//	SessionCore.mu -> WatchHub.mu -> ObserverEntry.mu
//	SessionCore.mu -> DependencyWaitGraph.mu
//	SessionCore.mu -> InteractionChannel.mu
//
// NEVER invoke SessionCore methods while holding drivers.mu, driver.mu, WatchHub.mu,
// DependencyWaitGraph.mu, or InteractionChannel.mu.
package session

import (
	"cmp"
	"encoding/json"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

func strField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

func mapField(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	sub, _ := m[key].(map[string]any)
	return sub
}

func u64Field(m map[string]any, key string) (uint64, bool) {
	if m == nil {
		return 0, false
	}
	return util.ParseSafeNonNegInt(m[key])
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	cp, _ := util.DeepCloneJSON(m).(map[string]any)
	return cp
}

func cloneSliceOfMaps(src []map[string]any) []map[string]any {
	if src == nil {
		return nil
	}
	out := make([]map[string]any, len(src))
	for i, m := range src {
		out[i] = cloneMap(m)
	}
	return out
}

func sliceOfMaps(raw any) []map[string]any {
	switch arr := raw.(type) {
	case []map[string]any:
		return cloneSliceOfMaps(arr)
	case []any:
		out := make([]map[string]any, 0, len(arr))
		for _, item := range arr {
			if obj, ok := item.(map[string]any); ok && obj != nil {
				out = append(out, cloneMap(obj))
			}
		}
		return out
	default:
		return nil
	}
}

func cloneUint64Ptr(p *uint64) *uint64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func conversationRecordFromMap(convMap map[string]any) *records.ConversationRecord {
	if convMap == nil {
		return nil
	}
	raw, err := json.Marshal(convMap)
	if err != nil {
		return nil
	}
	var rec records.ConversationRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil
	}
	return &rec
}

func loadActiveCompactionView(ws map[string]any, cid string) (*records.CompactionViewRecord, map[string]any, string) {
	if ws == nil || cid == "" {
		return nil, nil, ""
	}
	var (
		raw  map[string]any
		ckey string
	)
	if conv, ok := ws[records.ConversationKey(cid)].(map[string]any); ok && conv != nil {
		if viewID := strField(conv, "activeCompactionViewId"); viewID != "" {
			vkey := records.CompactionViewKey(cid, viewID)
			if v, exists := ws[vkey].(map[string]any); exists && v != nil {
				raw = v
				ckey = vkey
			}
		}
	}
	if raw == nil {
		legacyKey := records.CompactionKey(cid)
		if v, exists := ws[legacyKey].(map[string]any); exists && v != nil {
			raw = v
			ckey = legacyKey
		}
	}
	if raw == nil {
		return nil, nil, ""
	}
	cloned := cloneMap(raw)
	b, err := json.Marshal(raw)
	if err != nil {
		return nil, cloned, ckey
	}
	var rec records.CompactionViewRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return nil, cloned, ckey
	}
	return &rec, cloned, ckey
}

func hasCompactEntry(view *records.CompactionViewRecord) bool {
	return rtcontext.HasCompactEntry(view)
}

func hasAnyDescendantsInWS(ws map[string]any, cid string) bool {
	if len(ws) == 0 || cid == "" {
		return false
	}
	for key, raw := range ws {
		if !strings.HasPrefix(key, records.ConversationPrefix) {
			continue
		}
		if obj, ok := raw.(map[string]any); ok && obj != nil {
			if strField(obj, "parentId") == cid {
				return true
			}
		}
	}
	return false
}

func extractDirectiveBehaviorsFromPD(pd map[string]any) []map[string]any {
	if pd == nil {
		return nil
	}
	if b := sliceOfMaps(pd["behaviors"]); len(b) > 0 {
		return b
	}
	if red := mapField(pd, "reduced"); red != nil {
		if b := sliceOfMaps(red["behaviors"]); len(b) > 0 {
			return b
		}
	}
	return nil
}

// ContextBudgetView is the pure-memory read-only context budget projection returned by
// `Session.ContextBudget` and `ConversationHandle.ContextBudget` (matching Rust & TS).
type ContextBudgetView struct {
	Model                 string  `json:"model"`
	ContextTokens         uint64  `json:"contextTokens"`
	EstimatedInputTokens  uint64  `json:"estimatedInputTokens"`
	ReservedOutputTokens  uint64  `json:"reservedOutputTokens"`
	HeadroomTokens        uint64  `json:"headroomTokens"`
	AvailableInputBudget  uint64  `json:"availableInputBudget"`
	AvailableInputTokens  uint64  `json:"availableInputTokens"`
	RemainingInputTokens  int64   `json:"remainingInputTokens"`
	Ratio                 float64 `json:"ratio"`
	SoftTriggerTokens     uint64  `json:"softTriggerTokens"`
	BlockingTriggerTokens uint64  `json:"blockingTriggerTokens"`
}

// ToMap converts ContextBudgetView into its canonical JSON map representation.
func (v ContextBudgetView) ToMap() map[string]any {
	return map[string]any{
		"model":                 v.Model,
		"contextTokens":         v.ContextTokens,
		"estimatedInputTokens":  v.EstimatedInputTokens,
		"reservedOutputTokens":  v.ReservedOutputTokens,
		"headroomTokens":        v.HeadroomTokens,
		"availableInputBudget":  v.AvailableInputBudget,
		"availableInputTokens":  v.AvailableInputTokens,
		"remainingInputTokens":  v.RemainingInputTokens,
		"ratio":                 v.Ratio,
		"softTriggerTokens":     v.SoftTriggerTokens,
		"blockingTriggerTokens": v.BlockingTriggerTokens,
	}
}

// ContextView is the full read-only context projection returned by `Session.Context`
// and `ConversationHandle.Context` (matching Rust & TS).
type ContextView struct {
	ConversationID       string            `json:"conversationId"`
	CommitSeq            uint64            `json:"commitSeq"`
	MessageCount         uint64            `json:"messageCount"`
	Budget               ContextBudgetView `json:"budget"`
	Compaction           map[string]any    `json:"compaction"`
	ActiveCompactionView map[string]any    `json:"activeCompactionView"`
	ClosedUnits          []map[string]any  `json:"closedUnits"`
}

// ToMap converts ContextView into its canonical JSON map representation.
func (v ContextView) ToMap() map[string]any {
	units := v.ClosedUnits
	if units == nil {
		units = []map[string]any{}
	}
	var compVal any
	if v.Compaction != nil {
		compVal = cloneMap(v.Compaction)
	}
	var activeCompVal any
	if v.ActiveCompactionView != nil {
		activeCompVal = cloneMap(v.ActiveCompactionView)
	}
	return map[string]any{
		"conversationId":       v.ConversationID,
		"commitSeq":            v.CommitSeq,
		"messageCount":         v.MessageCount,
		"budget":               v.Budget.ToMap(),
		"compaction":           compVal,
		"activeCompactionView": activeCompVal,
		"closedUnits":          units,
	}
}

// projectContextBudgetLocked computes ContextBudgetView strictly in memory using
// ResolveActiveBindingWithFallbackLocked(PhaseExecution) without mutating the journal.
// Safe on closed, paused, idle, or active conversations.
func projectContextBudgetLocked(
	core *host.SessionCore,
	st *host.SessionState,
	cid string,
	effSurface *surface.EffectiveSurface,
) (ContextBudgetView, *records.CompactionViewRecord, map[string]any, error) {
	if st == nil || st.Journal == nil {
		return ContextBudgetView{}, nil, nil, errors.NewService("session-closed", 503, "", nil)
	}
	convMap := st.GetConversation(cid)
	if convMap == nil {
		return ContextBudgetView{}, nil, nil, errors.NewService("conversation-not-found", 404, "", map[string]any{
			"conversationId": cid,
		})
	}
	pk := strField(convMap, "profileKey")
	if effSurface == nil {
		effSurface = surface.SingleEffectiveSurface(st.Surface)
	}
	if effSurface == nil || effSurface.Core == nil {
		return ContextBudgetView{}, nil, nil, errors.NewService("profile-not-found", 404, "", map[string]any{
			"profileId": pk,
		})
	}
	profile, ok := effSurface.Core.ProfileMap[pk]
	if !ok || profile == nil {
		return ContextBudgetView{}, nil, nil, errors.NewService("profile-not-found", 404, "", map[string]any{
			"profileId": pk,
		})
	}

	resolved, err := surface.ResolveBindingWithFallback(
		effSurface.Core,
		st.BindingFallback,
		surface.PhaseExecution,
		st.SessionID,
		cid,
		profile,
		mapField(convMap, "activeBinding"),
	)
	if err != nil {
		return ContextBudgetView{}, nil, nil, err
	}

	modelKey := resolved.Model
	rawProv, rawEntry, err := definitions.LookupCatalogModel(effSurface.Core.ProviderMap, modelKey)
	if err != nil {
		return ContextBudgetView{}, nil, nil, err
	}
	bindingHash, err := definitions.ModelBindingHash(modelKey, rawProv, rawEntry)
	if err != nil {
		return ContextBudgetView{}, nil, nil, err
	}
	effProvider := definitions.ResolveEffectiveProvider(rawProv, rawEntry)
	strippedEntry := definitions.StripModelTransportOverrides(rawEntry)

	ws := st.Journal.WorkingSet()
	compRec, compMap, _ := loadActiveCompactionView(ws, cid)
	convRec := conversationRecordFromMap(convMap)
	if convRec == nil {
		return ContextBudgetView{}, nil, nil, errors.NewService("corrupt-session", 503, "", nil)
	}
	convRec.ActiveBinding.Model = resolved.Model
	convRec.ActiveBinding.Effort = resolved.Effort
	convRec.ActiveBinding.MaxOutputTokens = resolved.StoredMaxOutputTokens

	hasBG := st.Background != nil && st.Background.HasActiveForConversation(cid)
	toolEval := tools.ResolveEffectiveTools(tools.ResolveToolsInput{
		Surface:           effSurface,
		Profile:           profile,
		Conversation:      convRec,
		SessionOverrides:  st.SessionOverridesLayer(),
		MemoryOverrides:   *st.MemoryOverrides,
		Journal:           st.Journal,
		HasCompactionView: hasCompactEntry(compRec),
		HasActiveBGTask:   hasBG,
	})

	rawMsgs, err := st.Journal.LoadConversationMessages(cid)
	if err != nil {
		return ContextBudgetView{}, nil, nil, err
	}
	layer7Notices, err := rtcontext.BuildLayer7Notices(
		st.Journal,
		cid,
		profile,
		compRec,
		toolEval.AnnouncedToolPool,
		toolEval.HasSearchTools,
	)
	if err != nil {
		return ContextBudgetView{}, nil, nil, err
	}

	var customInst string
	if ab := mapField(convMap, "activeBinding"); ab != nil {
		customInst = strField(ab, "instructions")
	}
	var branchID string
	if tl, tlErr := st.Journal.Timeline(); tlErr == nil && tl != nil && tl.Current != nil {
		branchID = tl.Current.BranchID
	}
	maxOut := resolved.EffectiveMaxOutputTokens
	_, budget, err := rtcontext.AssembleModelRequest(rtcontext.AssembleRequestInput{
		Surface:            effSurface,
		Profile:            profile,
		Conversation:       convRec,
		Provider:           effProvider,
		ModelEntry:         strippedEntry,
		ModelKey:           modelKey,
		ModelBindingHash:   bindingHash,
		Effort:             resolved.Effort,
		MaxOutputTokens:    &maxOut,
		ToolEval:           &toolEval,
		ToolsMode:          definitions.SidebandToolsInherit,
		RawMessages:        rawMsgs,
		CompactionView:     compRec,
		StagedEvents:       convRec.StagedEvents,
		Layer7Notices:      layer7Notices,
		CustomInstructions: customInst,
		ArtifactsDir:       st.ArtifactsDir,
		Journal:            st.Journal,
		BranchID:           cmp.Or(branchID, convRec.ActiveBranchID),
	})
	if err != nil {
		return ContextBudgetView{}, nil, nil, err
	}

	view := ContextBudgetView{
		Model:                 modelKey,
		ContextTokens:         budget.ContextTokens,
		EstimatedInputTokens:  budget.CalibratedEstimate,
		ReservedOutputTokens:  budget.ReservedOutputTokens,
		HeadroomTokens:        budget.HeadroomTokens,
		AvailableInputBudget:  budget.AvailableInputBudget,
		AvailableInputTokens:  budget.AvailableInputBudget,
		RemainingInputTokens:  budget.RemainingInputTokens,
		Ratio:                 budget.Ratio,
		SoftTriggerTokens:     budget.BackgroundTriggerTokens,
		BlockingTriggerTokens: budget.BlockingLimitTokens,
	}
	return view, compRec, compMap, nil
}

// projectContextFullLocked builds the full ContextView (budget + compaction + closedUnits).
func projectContextFullLocked(
	core *host.SessionCore,
	st *host.SessionState,
	cid string,
	effSurface *surface.EffectiveSurface,
) (ContextView, error) {
	budget, compRec, compMap, err := projectContextBudgetLocked(core, st, cid, effSurface)
	if err != nil {
		return ContextView{}, err
	}
	spineMaxBytes := definitions.DefaultRecallSpineMaxBytes
	if conv := st.GetConversation(cid); conv != nil {
		if prof, pErr := core.GetProfileLocked(st, strField(conv, "profileKey")); pErr == nil && prof != nil {
			spineMaxBytes = prof.Context.EffectiveRecallSpineMaxBytes()
		}
	}
	commitSeq := st.Journal.Seq()
	rawMsgs, err := st.Journal.LoadConversationMessages(cid)
	if err != nil {
		return ContextView{}, err
	}
	totalMsgCount := st.Journal.ActiveConversationMessageCount(cid)
	slots := st.Journal.ActiveConversationMessagesMeta(cid)
	seqByIdx := make(map[uint64]uint64, len(slots))
	for _, sl := range slots {
		seqByIdx[sl.Meta.Index] = sl.Seq
	}
	indexedMsgs := make([]rtcontext.IndexedMessage, 0, len(rawMsgs))
	for _, m := range rawMsgs {
		idx, _ := u64Field(m, "index")
		indexedMsgs = append(indexedMsgs, rtcontext.IndexedMessage{
			Index:     idx,
			CommitSeq: seqByIdx[idx],
			Message:   m,
		})
	}
	units, _, _ := rtcontext.BuildLogicalUnitsWithSpine(indexedMsgs, compRec, spineMaxBytes)

	closedUnits := make([]map[string]any, 0, len(units))
	for _, u := range units {
		item := map[string]any{
			"unitId":        u.UnitID,
			"kind":          u.Kind,
			"startMsgIndex": u.StartMsgIndex,
			"endMsgIndex":   u.EndMsgIndex,
		}
		if u.SummaryID != "" {
			item["summaryId"] = u.SummaryID
		}
		if u.Summary != "" {
			item["summary"] = u.Summary
		}
		if len(u.CoveredUnitIDs) > 0 {
			item["coveredUnitIds"] = slices.Clone(u.CoveredUnitIDs)
		}
		if len(u.PreservedRefs) > 0 {
			item["preservedRefs"] = slices.Clone(u.PreservedRefs)
		}
		closedUnits = append(closedUnits, item)
	}

	return ContextView{
		ConversationID:       cid,
		CommitSeq:            commitSeq,
		MessageCount:         totalMsgCount,
		Budget:               budget,
		Compaction:           compMap,
		ActiveCompactionView: cloneMap(compMap),
		ClosedUnits:          closedUnits,
	}, nil
}

func resolveActiveBranchID(j *storage.Journal) (string, error) {
	if j == nil {
		return "", errors.NewService("session-closed", 503, "", nil)
	}
	tl, err := j.Timeline()
	if err != nil {
		return "", err
	}
	if tl == nil || tl.Current == nil {
		return "", errors.NewService("corrupt-session", 503, "", nil)
	}
	return tl.Current.BranchID, nil
}

func sortedConversationIDs(ws map[string]any) []string {
	var ids []string
	for key, raw := range ws {
		cid, ok := strings.CutPrefix(key, records.ConversationPrefix)
		if !ok || cid == "" {
			continue
		}
		if obj, isObj := raw.(map[string]any); isObj && obj != nil {
			ids = append(ids, cmp.Or(strField(obj, "conversationId"), cid))
		}
	}
	slices.Sort(ids)
	return ids
}
