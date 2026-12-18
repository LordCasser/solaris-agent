package observation

import (
	"cmp"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// BranchRef identifies the current active timeline branch and head node.
type BranchRef struct {
	BranchID string `json:"branchId"`
	Head     string `json:"head"`
}

// ToMap converts BranchRef into its canonical JSON object representation.
func (b *BranchRef) ToMap() map[string]any {
	if b == nil {
		return nil
	}
	return map[string]any{
		"branchId": b.BranchID,
		"head":     b.Head,
	}
}

// ActivityView is the canonical JSON-shaped live activity projection for a session
// (or a single filtered conversation).
type ActivityView = map[string]any

// SessionView is the read-only live session view returned by Session.View(),
// including derived updatedAt, transparent metadata, active branch, compatibility
// diagnostics, and active-branch conversations with effective { model, effort? }.
type SessionView struct {
	SessionID                string           `json:"sessionId"`
	SchemaVersion            uint64           `json:"schemaVersion"`
	RootConversationID       string           `json:"rootConversationId"`
	RootProfileID            string           `json:"rootProfileId,omitempty"`
	ForegroundConversationID string           `json:"foregroundConversationId"`
	CreatedAt                string           `json:"createdAt"`
	UpdatedAt                string           `json:"updatedAt"`
	MaxSessionTokens         *uint64          `json:"maxSessionTokens"`
	ActiveConversations      int              `json:"activeConversations"`
	PendingInteractionCount  int              `json:"pendingInteractionCount"`
	BranchID                 string           `json:"branchId,omitempty"`
	Branch                   *BranchRef       `json:"branch"`
	Compatible               bool             `json:"compatible"`
	Implementation           map[string]any   `json:"implementation,omitempty"`
	Metadata                 map[string]any   `json:"metadata,omitempty"`
	Conversations            []map[string]any `json:"conversations"`
}

// ToMap converts SessionView into its canonical JSON map representation.
func (v *SessionView) ToMap() map[string]any {
	if v == nil {
		return nil
	}
	var maxTokens any
	if v.MaxSessionTokens != nil {
		maxTokens = *v.MaxSessionTokens
	}
	var branchVal any
	if v.Branch != nil {
		branchVal = v.Branch.ToMap()
	}
	convs := v.Conversations
	if convs == nil {
		convs = []map[string]any{}
	}
	out := map[string]any{
		"sessionId":                v.SessionID,
		"schemaVersion":            v.SchemaVersion,
		"rootConversationId":       v.RootConversationID,
		"foregroundConversationId": v.ForegroundConversationID,
		"createdAt":                v.CreatedAt,
		"updatedAt":                v.UpdatedAt,
		"maxSessionTokens":         maxTokens,
		"activeConversations":      v.ActiveConversations,
		"pendingInteractionCount":  v.PendingInteractionCount,
		"branch":                   branchVal,
		"compatible":               v.Compatible,
		"conversations":            convs,
	}
	if v.RootProfileID != "" {
		out["rootProfileId"] = v.RootProfileID
	}
	if v.BranchID != "" {
		out["branchId"] = v.BranchID
	}
	if v.Implementation != nil {
		out["implementation"] = cloneMap(v.Implementation)
	}
	if v.Metadata != nil {
		out["metadata"] = cloneMap(v.Metadata)
	}
	return out
}

// InspectorSessionView is the dedicated 11-field lock-free read-only session view
// returned by SessionInspector.View(). It deliberately omits `implementation` because
// lock-free inspection does not bind a host runtime surface.
type InspectorSessionView struct {
	SessionID                string           `json:"sessionId"`
	SchemaVersion            uint64           `json:"schemaVersion"`
	RootProfileID            *string          `json:"rootProfileId"`
	ForegroundConversationID string           `json:"foregroundConversationId"`
	CreatedAt                *string          `json:"createdAt"`
	UpdatedAt                *string          `json:"updatedAt"`
	CommitSeq                uint64           `json:"commitSeq"`
	Branch                   *BranchRef       `json:"branch"`
	Metadata                 map[string]any   `json:"metadata"`
	Conversations            []map[string]any `json:"conversations"`
	PendingInteractionCount  int              `json:"pendingInteractionCount"`
}

// ToMap converts InspectorSessionView into its exact 11-field JSON object representation.
func (v *InspectorSessionView) ToMap() map[string]any {
	if v == nil {
		return nil
	}
	var rootProfile any
	if v.RootProfileID != nil {
		rootProfile = *v.RootProfileID
	}
	var createdAt any
	if v.CreatedAt != nil {
		createdAt = *v.CreatedAt
	}
	var updatedAt any
	if v.UpdatedAt != nil {
		updatedAt = *v.UpdatedAt
	}
	var branchVal any
	if v.Branch != nil {
		branchVal = v.Branch.ToMap()
	}
	var metadataVal any
	if v.Metadata != nil {
		metadataVal = cloneMap(v.Metadata)
	}
	convs := v.Conversations
	if convs == nil {
		convs = []map[string]any{}
	}
	return map[string]any{
		"sessionId":                v.SessionID,
		"schemaVersion":            v.SchemaVersion,
		"rootProfileId":            rootProfile,
		"foregroundConversationId": v.ForegroundConversationID,
		"createdAt":                createdAt,
		"updatedAt":                updatedAt,
		"commitSeq":                v.CommitSeq,
		"branch":                   branchVal,
		"metadata":                 metadataVal,
		"conversations":            convs,
		"pendingInteractionCount":  v.PendingInteractionCount,
	}
}

// SessionSummaryStatus classifies per-item health in AgentServer.ListSessionSummaries().
type SessionSummaryStatus string

const (
	SessionSummaryStatusOK                SessionSummaryStatus = "ok"
	SessionSummaryStatusUnsupportedSchema SessionSummaryStatus = "unsupported_schema"
	SessionSummaryStatusCorrupt           SessionSummaryStatus = "corrupt"
)

// SessionSummary is a fault-tolerant per-session summary entry returned by ListSessionSummaries().
type SessionSummary struct {
	SessionID                string               `json:"sessionId"`
	Status                   SessionSummaryStatus `json:"status"`
	IsOpen                   bool                 `json:"isOpen"`
	SchemaVersion            *uint64              `json:"schemaVersion,omitempty"`
	CreatedAt                *string              `json:"createdAt,omitempty"`
	UpdatedAt                *string              `json:"updatedAt,omitempty"`
	RootProfileID            *string              `json:"rootProfileId,omitempty"`
	ForegroundConversationID *string              `json:"foregroundConversationId,omitempty"`
	MessageCount             *uint64              `json:"messageCount,omitempty"`
	ConversationCount        *int                 `json:"conversationCount,omitempty"`
	Metadata                 map[string]any       `json:"metadata,omitempty"`
	ErrorCode                *string              `json:"errorCode,omitempty"`
}

// SessionSummaryFromManifest constructs an "ok" SessionSummary from a storage.ManifestSummary.
func SessionSummaryFromManifest(sessionID string, isOpen bool, summary storage.ManifestSummary) SessionSummary {
	fg := cmp.Or(summary.ForegroundConversationID, records.RootConversationID)
	msgCount := summary.ConversationMessageCounts[fg]
	convCount := len(summary.ConversationMessageCounts)
	schemaVer := records.SessionSchemaVersion

	return SessionSummary{
		SessionID:                sessionID,
		Status:                   SessionSummaryStatusOK,
		IsOpen:                   isOpen,
		SchemaVersion:            &schemaVer,
		CreatedAt:                nonEmptyStrPtr(summary.CreatedAt),
		UpdatedAt:                nonEmptyStrPtr(summary.UpdatedAt),
		RootProfileID:            nonEmptyStrPtr(summary.RootProfileID),
		ForegroundConversationID: &fg,
		MessageCount:             &msgCount,
		ConversationCount:        &convCount,
		Metadata:                 cloneMap(summary.Metadata),
	}
}

// SessionSummaryUnsupportedSchema constructs an "unsupported_schema" SessionSummary.
func SessionSummaryUnsupportedSchema(sessionID string, found *uint64) SessionSummary {
	var sv *uint64
	if found != nil {
		v := *found
		sv = &v
	}
	code := "session-schema-unsupported"
	return SessionSummary{
		SessionID:     sessionID,
		Status:        SessionSummaryStatusUnsupportedSchema,
		IsOpen:        false,
		SchemaVersion: sv,
		ErrorCode:     &code,
	}
}

// SessionSummaryCorrupt constructs a "corrupt" SessionSummary.
func SessionSummaryCorrupt(sessionID string) SessionSummary {
	code := "corrupt-session"
	return SessionSummary{
		SessionID: sessionID,
		Status:    SessionSummaryStatusCorrupt,
		IsOpen:    false,
		ErrorCode: &code,
	}
}

// ToMap converts SessionSummary into its canonical JSON map representation,
// omitting absent optional fields.
func (s SessionSummary) ToMap() map[string]any {
	out := map[string]any{
		"sessionId": s.SessionID,
		"status":    string(s.Status),
		"isOpen":    s.IsOpen,
	}
	if s.SchemaVersion != nil {
		out["schemaVersion"] = *s.SchemaVersion
	}
	if s.CreatedAt != nil {
		out["createdAt"] = *s.CreatedAt
	}
	if s.UpdatedAt != nil {
		out["updatedAt"] = *s.UpdatedAt
	}
	if s.RootProfileID != nil {
		out["rootProfileId"] = *s.RootProfileID
	}
	if s.ForegroundConversationID != nil {
		out["foregroundConversationId"] = *s.ForegroundConversationID
	}
	if s.MessageCount != nil {
		out["messageCount"] = *s.MessageCount
	}
	if s.ConversationCount != nil {
		out["conversationCount"] = *s.ConversationCount
	}
	if s.Metadata != nil {
		out["metadata"] = cloneMap(s.Metadata)
	}
	if s.ErrorCode != nil {
		out["errorCode"] = *s.ErrorCode
	}
	return out
}

// BuildActivityView builds a zero-pread live ActivityView map directly from SessionState's
// workingSet, SecondaryMetaIndex, and ActiveDrivers.
func BuildActivityView(st *host.SessionState) map[string]any {
	view, _ := buildActivityViewInternal(st, "")
	return view
}

// BuildActivityViewForConversation builds a zero-pread ActivityView filtered to conversationID,
// returning 404 conversation-not-found if conversationID does not exist on the active branch.
func BuildActivityViewForConversation(st *host.SessionState, conversationID string) (map[string]any, error) {
	if st == nil || st.Journal == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	return buildActivityViewInternal(st, conversationID)
}

// BuildWatchSnapshot builds the initial WatchEvent(type: "snapshot") frame for a session-wide
// or conversation-filtered WatchStream subscriber without triggering any historical preads.
func BuildWatchSnapshot(st *host.SessionState, conversationID string) (map[string]any, error) {
	view, err := BuildActivityViewForConversation(st, conversationID)
	if err != nil {
		return nil, err
	}
	view["type"] = WatchEventTypeSnapshot
	if conversationID != "" {
		view["conversationId"] = conversationID
		if convs, ok := view["conversations"].([]map[string]any); ok && len(convs) > 0 {
			c := convs[0]
			view["lifecycle"] = c["lifecycle"]
			view["phase"] = c["phase"]
			view["model"] = c["model"]
			view["activeTurnId"] = c["activeTurnId"]
			view["activeHeadline"] = c["activeHeadline"]
			view["pendingInteractions"] = c["pendingInteractions"]
			if eff, ok := c["effort"]; ok {
				view["effort"] = eff
			}
			if tb, ok := c["taskBoard"]; ok {
				view["taskBoard"] = util.DeepCloneJSON(tb)
			}
			if pr, ok := c["pauseReason"]; ok {
				view["pauseReason"] = pr
			}
			if pn, ok := c["pauseNote"]; ok {
				view["pauseNote"] = pn
			}
		}
	}
	return view, nil
}

func buildActivityViewInternal(st *host.SessionState, filterCID string) (map[string]any, error) {
	if st == nil || st.Journal == nil {
		return map[string]any{
			"sessionId":                "",
			"commitSeq":                uint64(0),
			"foregroundConversationId": records.RootConversationID,
			"pendingInteractionCount":  0,
			"conversations":            []map[string]any{},
			"requests":                 []map[string]any{},
		}, nil
	}

	ws := st.Journal.WorkingSet()
	sec := st.Journal.Secondary()
	meta, _ := ws[records.SessionMetaKey].(map[string]any)
	sessionID := cmp.Or(st.SessionID, strField(meta, "sessionId"))
	fgCID := records.ForegroundConversationIDFromMeta(meta)

	// Index pending interactions per conversation (0 pread).
	pendingByConv := make(map[string]int)
	totalPending := 0
	for key, raw := range ws {
		if !strings.HasPrefix(key, records.InteractionPrefix) {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if strField(obj, "status") != string(records.InteractionStatusPending) {
			continue
		}
		totalPending++
		if cid := strField(obj, "conversationId"); cid != "" {
			pendingByConv[cid]++
		}
	}

	// Index running turns per conversation from workingSet (0 pread).
	runningTurnByConv := make(map[string]string)
	for key, raw := range ws {
		cid, tid, ok := records.ParseTurnKey(key)
		if !ok {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if strField(obj, "status") == "running" {
			runningTurnByConv[cid] = cmp.Or(strField(obj, "turnId"), tid)
		}
	}

	// Index task boards per conversation from workingSet (0 pread).
	boardsByConv := make(map[string]map[string]any)
	for key, raw := range ws {
		cid, ok := records.ParseTaskBoardKey(key)
		if !ok {
			continue
		}
		if obj, isObj := raw.(map[string]any); isObj && obj != nil {
			boardsByConv[cid] = obj
		}
	}

	// Resolve requests visible on the active branch (0 pread) so rewound-away turns and
	// discarded child conversations never leak into ActivityView.Requests or inflate modelCalls.
	var activeRequests []storage.BranchRequestMeta
	if resolved, rErr := resolveBranchView(st.Journal, ""); rErr == nil {
		activeRequests = st.Journal.ResolveBranchRequestsMeta(resolved.timeline, resolved.branchID, resolved.visSeqs)
	} else {
		activeRequests = st.Journal.ResolveBranchRequestsMeta(nil, "", nil)
	}
	activeReqRefs := make(map[string]struct{}, len(activeRequests))
	for _, br := range activeRequests {
		if br.Meta.RequestRef != "" {
			activeReqRefs[br.Meta.RequestRef] = struct{}{}
		}
	}

	// Group active-branch attempts by requestRef via UniqueAttemptForms (fallback gracefully if corrupt).
	rawAttempts := make([]*records.AttemptMeta, 0, len(activeReqRefs))
	for _, att := range sec.LatestAttempts {
		if att.RequestRef == "" {
			continue
		}
		if _, visible := activeReqRefs[att.RequestRef]; !visible {
			continue
		}
		rawAttempts = append(rawAttempts, &att)
	}
	uniqueAttempts, err := records.UniqueAttemptForms(rawAttempts)
	if err != nil {
		uniqueAttempts = rawAttempts
	}
	type attemptBrief struct {
		number uint64
		status string
	}
	attemptsByReq := make(map[string][]attemptBrief)
	for _, att := range uniqueAttempts {
		if att == nil || att.RequestRef == "" {
			continue
		}
		attemptsByReq[att.RequestRef] = append(attemptsByReq[att.RequestRef], attemptBrief{
			number: att.Number,
			status: att.Status,
		})
	}
	for reqRef := range attemptsByReq {
		list := attemptsByReq[reqRef]
		slices.SortFunc(list, func(a, b attemptBrief) int {
			return cmp.Compare(a.number, b.number)
		})
	}

	// Project active-branch requests (already sorted by commitSeq ASC, requestRef ASCII ASC)
	// and count model calls per conversation.
	modelCallsByConv := make(map[string]int)
	requests := make([]map[string]any, 0, len(activeRequests))
	for _, br := range activeRequests {
		rm := br.Meta
		atts := attemptsByReq[rm.RequestRef]
		if rm.ConversationID != "" {
			modelCallsByConv[rm.ConversationID] += len(atts)
		}

		status := "pending"
		hasSucceeded := slices.ContainsFunc(atts, func(a attemptBrief) bool {
			return a.status == "succeeded"
		})
		if hasSucceeded || rm.HasResult {
			status = "completed"
		} else if len(atts) > 0 {
			switch atts[len(atts)-1].status {
			case "cancelled":
				status = "cancelled"
			case "failed":
				status = "failed"
			case "pending":
				if st.ActiveDrivers[rm.ConversationID] {
					status = "running"
				} else {
					status = "unknown"
				}
			}
		}

		if filterCID == "" || rm.ConversationID == filterCID {
			var cidVal any
			if rm.ConversationID != "" {
				cidVal = rm.ConversationID
			}
			requests = append(requests, map[string]any{
				"requestRef":     rm.RequestRef,
				"purpose":        cmp.Or(rm.Purpose, "turn"),
				"status":         status,
				"conversationId": cidVal,
			})
		}
	}

	// Count active tool calls per conversation (0 pread).
	toolCallsByConv := make(map[string]int)
	for _, call := range st.Journal.ResolveBranchCallsMeta(nil) {
		if call.Meta.ConversationID != "" {
			toolCallsByConv[call.Meta.ConversationID]++
		}
	}

	// Project conversations sorted deterministically by (createdAt, conversationId).
	type convSortItem struct {
		createdAt string
		cid       string
		item      map[string]any
	}
	var convItems []convSortItem
	for key, raw := range ws {
		cid, ok := strings.CutPrefix(key, records.ConversationPrefix)
		if !ok || cid == "" {
			continue
		}
		obj, isObj := raw.(map[string]any)
		if !isObj || obj == nil {
			continue
		}
		convID := cmp.Or(strField(obj, "conversationId"), cid)
		if filterCID != "" && convID != filterCID {
			continue
		}

		lc := cmp.Or(strField(obj, "lifecycle"), string(records.LifecycleIdle))
		phase := defaultConversationPhase(lc, st.ActiveDrivers[convID])
		model, effort, _ := extractEffectiveBindingTriple(obj)
		depth, _ := util.ParseSafeNonNegInt(obj["depth"])

		var parentID any
		if pid := strField(obj, "parentId"); pid != "" {
			parentID = pid
		}
		var activeTurnID any
		if tid := cmp.Or(runningTurnByConv[convID], strField(obj, "activeTurnId")); tid != "" {
			activeTurnID = tid
		}

		var activeHeadline any
		var taskBoardSummary map[string]any
		if board := boardsByConv[convID]; board != nil {
			if hl := strField(board, "activeHeadline"); hl != "" {
				activeHeadline = hl
			}
			if sum, ok := board["summary"].(map[string]any); ok && sum != nil {
				taskBoardSummary = cloneMap(sum)
			}
		}

		item := map[string]any{
			"conversationId":      convID,
			"parentId":            parentID,
			"profileKey":          strField(obj, "profileKey"),
			"model":               model,
			"depth":               depth,
			"lifecycle":           lc,
			"phase":               phase,
			"activeTurnId":        activeTurnID,
			"modelCalls":          modelCallsByConv[convID],
			"toolCalls":           toolCallsByConv[convID],
			"pendingInteractions": pendingByConv[convID],
			"activeHeadline":      activeHeadline,
		}
		if effort != nil {
			item["effort"] = *effort
		}
		if pr := strField(obj, "pauseReason"); pr != "" {
			item["pauseReason"] = pr
		}
		if pn := strField(obj, "pauseNote"); pn != "" {
			item["pauseNote"] = pn
		}
		if taskBoardSummary != nil {
			item["taskBoard"] = taskBoardSummary
		}
		if md, ok := obj["metadata"].(map[string]any); ok && md != nil {
			item["metadata"] = cloneMap(md)
		}

		convItems = append(convItems, convSortItem{
			createdAt: strField(obj, "createdAt"),
			cid:       convID,
			item:      item,
		})
	}

	if filterCID != "" && len(convItems) == 0 {
		return nil, errors.NewService("conversation-not-found", 404, "", map[string]any{
			"conversationId": filterCID,
		})
	}

	slices.SortFunc(convItems, func(a, b convSortItem) int {
		if c := cmp.Compare(a.createdAt, b.createdAt); c != 0 {
			return c
		}
		return cmp.Compare(a.cid, b.cid)
	})
	convs := make([]map[string]any, len(convItems))
	for i, c := range convItems {
		convs[i] = c.item
	}

	return map[string]any{
		"sessionId":                sessionID,
		"commitSeq":                st.Journal.Seq(),
		"foregroundConversationId": fgCID,
		"pendingInteractionCount":  totalPending,
		"conversations":            convs,
		"requests":                 requests,
	}, nil
}

// BuildSessionView projects the live read-only SessionView from SessionState and optional
// ImplementationStatus with zero historical journal preads.
func BuildSessionView(st *host.SessionState, implStatus *host.ImplementationStatus) (*SessionView, error) {
	if st == nil || st.Journal == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	ws := st.Journal.WorkingSet()
	meta, _ := ws[records.SessionMetaKey].(map[string]any)
	summary := st.Journal.ComputeSummary()

	tl, err := st.Journal.Timeline()
	if err != nil {
		return nil, err
	}
	var branch *BranchRef
	var branchID string
	if tl.Current != nil {
		branch = &BranchRef{
			BranchID: tl.Current.BranchID,
			Head:     tl.Current.Head,
		}
		branchID = tl.Current.BranchID
	}

	convs := ConversationsSummary(st.Journal)
	activeCount := 0
	for _, c := range convs {
		if strField(c, "lifecycle") == string(records.LifecycleActive) {
			activeCount++
		}
	}

	pendingCount := countPendingInteractions(ws)

	schemaVer := records.SessionSchemaVersion
	if meta != nil {
		if sv, ok := util.ParseSafeNonNegInt(meta["schemaVersion"]); ok && sv > 0 {
			schemaVer = sv
		}
	}

	var maxTokens *uint64
	if meta != nil {
		if mt, ok := util.ParseSafeNonNegInt(meta["maxSessionTokens"]); ok {
			v := mt
			maxTokens = &v
		}
	}

	compatible := st.Compatible
	var implMap map[string]any
	if implStatus != nil {
		compatible = implStatus.Compatible
		implMap = implStatus.ToMap()
	}

	return &SessionView{
		SessionID:                cmp.Or(st.SessionID, strField(meta, "sessionId")),
		SchemaVersion:            schemaVer,
		RootConversationID:       records.RootConversationIDFromMeta(meta),
		RootProfileID:            summary.RootProfileID,
		ForegroundConversationID: cmp.Or(summary.ForegroundConversationID, records.ForegroundConversationIDFromMeta(meta)),
		CreatedAt:                summary.CreatedAt,
		UpdatedAt:                cmp.Or(summary.UpdatedAt, summary.CreatedAt),
		MaxSessionTokens:         maxTokens,
		ActiveConversations:      activeCount,
		PendingInteractionCount:  pendingCount,
		BranchID:                 branchID,
		Branch:                   branch,
		Compatible:               compatible,
		Implementation:           implMap,
		Metadata:                 cloneMap(summary.Metadata),
		Conversations:            convs,
	}, nil
}

// BuildInspectorSessionView builds the lock-free 11-field InspectorSessionView directly from
// a pinned read-only or live Journal with zero body preads.
func BuildInspectorSessionView(j *storage.Journal, sessionID string) (*InspectorSessionView, error) {
	if j == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	ws := j.WorkingSet()
	meta, _ := ws[records.SessionMetaKey].(map[string]any)
	summary := j.ComputeSummary()

	tl, err := j.Timeline()
	if err != nil {
		return nil, err
	}
	var branch *BranchRef
	if tl.Current != nil {
		branch = &BranchRef{
			BranchID: tl.Current.BranchID,
			Head:     tl.Current.Head,
		}
	}

	schemaVer := records.SessionSchemaVersion
	if meta != nil {
		if sv, ok := util.ParseSafeNonNegInt(meta["schemaVersion"]); ok && sv > 0 {
			schemaVer = sv
		}
	}

	return &InspectorSessionView{
		SessionID:                cmp.Or(sessionID, strField(meta, "sessionId")),
		SchemaVersion:            schemaVer,
		RootProfileID:            nonEmptyStrPtr(summary.RootProfileID),
		ForegroundConversationID: cmp.Or(summary.ForegroundConversationID, records.RootConversationID),
		CreatedAt:                nonEmptyStrPtr(summary.CreatedAt),
		UpdatedAt:                nonEmptyStrPtr(summary.UpdatedAt),
		CommitSeq:                j.Seq(),
		Branch:                   branch,
		Metadata:                 cloneMap(summary.Metadata),
		Conversations:            ConversationsSummary(j),
		PendingInteractionCount:  countPendingInteractions(ws),
	}, nil
}

// ConversationsSummary projects active-branch conversation summaries sorted deterministically
// by (createdAt ASC, conversationId ASC) with zero journal body preads.
// Each item carries effective `model` and optional non-empty `effort` (omitted when unset).
func ConversationsSummary(j *storage.Journal) []map[string]any {
	if j == nil {
		return []map[string]any{}
	}
	type sortItem struct {
		createdAt string
		cid       string
		item      map[string]any
	}
	var items []sortItem
	for key, raw := range j.WorkingSet() {
		cid, ok := strings.CutPrefix(key, records.ConversationPrefix)
		if !ok || cid == "" {
			continue
		}
		obj, isObj := raw.(map[string]any)
		if !isObj || obj == nil {
			continue
		}
		convID := cmp.Or(strField(obj, "conversationId"), cid)
		model, effort, _ := extractEffectiveBindingTriple(obj)
		depth, _ := util.ParseSafeNonNegInt(obj["depth"])
		remDepth, _ := util.ParseSafeNonNegInt(obj["remainingDepth"])
		msgCount := j.ActiveConversationMessageCount(convID)
		if msgCount == 0 {
			if storedCount, ok := util.ParseSafeNonNegInt(obj["messageCount"]); ok {
				msgCount = storedCount
			}
		}

		var parentID any
		if pid := strField(obj, "parentId"); pid != "" {
			parentID = pid
		}
		var activeTurnID any
		if tid := strField(obj, "activeTurnId"); tid != "" {
			activeTurnID = tid
		}

		entry := map[string]any{
			"conversationId": convID,
			"parentId":       parentID,
			"depth":          depth,
			"remainingDepth": remDepth,
			"profileKey":     strField(obj, "profileKey"),
			"model":          model,
			"retention":      strField(obj, "retention"),
			"lifecycle":      cmp.Or(strField(obj, "lifecycle"), string(records.LifecycleIdle)),
			"activeTurnId":   activeTurnID,
			"messageCount":   msgCount,
			"createdAt":      strField(obj, "createdAt"),
		}
		if effort != nil {
			entry["effort"] = *effort
		}
		if pr := strField(obj, "pauseReason"); pr != "" {
			entry["pauseReason"] = pr
		}
		if pn := strField(obj, "pauseNote"); pn != "" {
			entry["pauseNote"] = pn
		}
		if ca := strField(obj, "closedAt"); ca != "" {
			entry["closedAt"] = ca
		}
		if md, ok := obj["metadata"].(map[string]any); ok && md != nil {
			entry["metadata"] = cloneMap(md)
		}

		items = append(items, sortItem{
			createdAt: strField(obj, "createdAt"),
			cid:       convID,
			item:      entry,
		})
	}

	slices.SortFunc(items, func(a, b sortItem) int {
		if c := cmp.Compare(a.createdAt, b.createdAt); c != 0 {
			return c
		}
		return cmp.Compare(a.cid, b.cid)
	})
	out := make([]map[string]any, len(items))
	for i, it := range items {
		out[i] = it.item
	}
	return out
}

// LastResponseFromJournal performs an O(1) lookup (at most 1 pread) of the latest
// completed turn response for conversationID on the active branch.
func LastResponseFromJournal(j *storage.Journal, conversationID string) (map[string]any, error) {
	if j == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	key, seq, _, ok := j.FindLastTurnMeta(conversationID, func(m records.TurnMeta) bool {
		return m.Status == "completed"
	})
	if !ok {
		return nil, nil
	}
	raw, err := j.ReadRecordAtSeq(seq, key)
	if err != nil {
		return nil, err
	}
	obj, isObj := raw.(map[string]any)
	if !isObj || obj == nil {
		return nil, nil
	}
	out := map[string]any{
		"turnId":     obj["turnId"],
		"requestId":  obj["requestId"],
		"output":     util.DeepCloneJSON(obj["output"]),
		"finishedAt": obj["finishedAt"],
	}
	if rref, exists := obj["responseRef"]; exists && rref != nil {
		out["responseRef"] = rref
	}
	if okind := strField(obj, "outputKind"); okind != "" {
		out["outputKind"] = okind
	}
	return out, nil
}

// ReadTimeTurnProjection applies the single-source 15-code errors.ModelRetryable(code)
// classification at read time onto failed turns, injecting top-level `retryable` (ONLY for
// the 15 model protocol failure codes) and sanitized/cloned top-level `details` (from
// `error.details`, preserving `error` intact). Never mutates the input map or persists to journal.
func ReadTimeTurnProjection(turn map[string]any) map[string]any {
	out := cloneMap(turn)
	if out == nil {
		return nil
	}
	if strField(out, "status") != "failed" {
		return out
	}

	code := cmp.Or(strField(out, "code"), nestedStrField(out, "error", "code"))
	retryable, known := errors.ModelRetryable(code)
	if known {
		out["retryable"] = retryable
	} else {
		delete(out, "retryable")
	}

	if errObj, ok := out["error"].(map[string]any); ok && errObj != nil {
		if rawDetails, ok := errObj["details"].(map[string]any); ok && len(rawDetails) > 0 {
			if known {
				if sanitized := errors.PublicDiagnostics(code, rawDetails); len(sanitized) > 0 {
					out["details"] = sanitized
				} else {
					delete(out, "details")
				}
			} else {
				out["details"] = util.DeepCloneJSON(rawDetails)
			}
		}
	}
	return out
}

func countPendingInteractions(ws map[string]any) int {
	count := 0
	for key, raw := range ws {
		if !strings.HasPrefix(key, records.InteractionPrefix) {
			continue
		}
		if obj, ok := raw.(map[string]any); ok && obj != nil {
			if strField(obj, "status") == string(records.InteractionStatusPending) {
				count++
			}
		}
	}
	return count
}

func nonEmptyStrPtr(s string) *string {
	if s == "" {
		return nil
	}
	v := s
	return &v
}
