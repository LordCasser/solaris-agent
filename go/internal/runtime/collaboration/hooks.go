package collaboration

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// WakeMode describes how a peer driver should be woken or notified after durable inbox/delegation writes.
type WakeMode string

const (
	WakeModeAutoWake WakeMode = "auto-wake"
	WakeModeNotify   WakeMode = "notify"
	WakeModeAlways   WakeMode = "always"
	WakeModeIfActive WakeMode = "if_active"
)

// CollaborationHost is the small consumer-defined upward callback surface implemented by
// L4.5 execution / L5 session so L4.4 collaboration can launch turns, notify boundaries,
// abort live drivers/compactions, and schedule drains without inverting the 6-layer DAG.
//
// All fields are optional; nil callbacks fall back to pure SessionState / no-op behavior
// so collaboration helpers can be unit-tested standalone or wired directly into Session.
type CollaborationHost struct {
	// IsDriverRunning reports whether cid currently has a live running turn driver goroutine.
	// When nil, callers fall back to `st.IsDriverActive(cid)`.
	IsDriverRunning func(cid string) bool

	// WaitDriverStopped blocks unlocked until cid's unwinding driver loop exits.
	WaitDriverStopped func(ctx context.Context, cid string) error

	// StartTurn launches cid's turn driver for an already-committed running turn `(turnID, requestID)`.
	// Always invoked strictly OUTSIDE `SessionCore.mu`.
	StartTurn func(cid, turnID, requestID string)

	// AttachWokenTurnLocked optionally attaches and reserves cid's turn driver under `SessionCore.mu`
	// right after an atomic idle-wake commit (e.g. `PostToInboxLocked`), returning an unlocked launch
	// closure to invoke strictly OUTSIDE `SessionCore.mu` for linearizable close-vs-start ordering.
	AttachWokenTurnLocked func(st *host.SessionState, cid, turnID, requestID string) func()

	// NotifyBoundary wakes an active driver's Coalescing / SuspendedWait / CompletionGate loop.
	// Always invoked strictly OUTSIDE `SessionCore.mu`.
	NotifyBoundary func(cid string)

	// WakePeer optionally overrides peer wake routing (`mode ∈ {"auto-wake", "notify", "always", "if_active"}`).
	// Always invoked strictly OUTSIDE `SessionCore.mu`.
	WakePeer func(cid string, mode WakeMode)

	// ScheduleDrain triggers asynchronous post-turn draining of queued directives/inbox on cid.
	// Always invoked strictly OUTSIDE `SessionCore.mu`.
	ScheduleDrain func(cid string)

	// EffectiveTurnSurface returns the turn-pinned core + live dynamic surface for active cid.
	// When nil, falls back to `surface.SingleEffectiveSurface(st.Surface)`.
	EffectiveTurnSurface func(cid string) *surface.EffectiveSurface

	// StageConfigSteerLocked mirrors a newly committed non-interruptive config-only steer into
	// an active driver's in-memory steer queue without triggering interrupt or boundary wakeup.
	StageConfigSteerLocked func(cid, requestID string, behaviors []map[string]any, nextBinding map[string]any)

	// PruneAbsorbedDirectivesLocked removes absorbed directive request IDs from a driver's in-memory queues.
	PruneAbsorbedDirectivesLocked func(cid string, absorbedIDs map[string]struct{})

	// AdoptQueuedDelegationLocked optionally mirrors a newly committed queued delegation directive
	// into a live driver's in-memory queue.
	AdoptQueuedDelegationLocked func(cid string, pending records.PendingDirectiveRecord)

	// AbortDriver aborts cid's live turn driver and waits for it to stop outside `SessionCore.mu`.
	AbortDriver func(ctx context.Context, cid string) error

	// IsCompactionRunning reports whether cid has an in-flight compaction run.
	// When nil, falls back to `st.HasInFlightCompaction(cid)`.
	IsCompactionRunning func(cid string) bool

	// CancelCompaction cancels and waits for any in-flight compaction on cid outside `SessionCore.mu`.
	CancelCompaction func(ctx context.Context, cid string) error

	// ClearDriverQueuesLocked clears all in-memory followUp/steer/interrupt queues during cancel/terminate.
	ClearDriverQueuesLocked func(cid string)

	// ClearDriverSteerQueuesLocked clears only in-memory steer/interrupt queues (preserving followUpQueue)
	// when a non-closing cancel runs with `reclaimQueuedInputs: false`.
	ClearDriverSteerQueuesLocked func(cid string)

	// TakeCancelledPartialOutputLocked consumes and clears any captured mid-stream partial output
	// draft for `(cid, turnID)` from cid's driver. Safe under `SessionCore.mu -> drivers.mu -> driver.mu`.
	TakeCancelledPartialOutputLocked func(cid, turnID string) *records.TurnPartialOutputDraft

	// ClearCancelledPartialOutputLocked discards any remaining buffered cancelled partial output
	// draft for cid after stop settlement so stale drafts never linger. Safe under
	// `SessionCore.mu -> drivers.mu -> driver.mu`.
	ClearCancelledPartialOutputLocked func(cid string)

	// StopBackgroundTasks stops background tasks belonging to cids outside `SessionCore.mu`.
	// When nil, callers invoke `st.Background.StopConversations(ctx, cids)` if present.
	StopBackgroundTasks func(ctx context.Context, cids []string) error
}

func (h *CollaborationHost) isDriverRunningLocked(st *host.SessionState, cid string) bool {
	if h != nil && h.IsDriverRunning != nil {
		return h.IsDriverRunning(cid)
	}
	return st != nil && st.IsDriverActive(cid)
}

func (h *CollaborationHost) isCompactionRunningLocked(st *host.SessionState, cid string) bool {
	if h != nil && h.IsCompactionRunning != nil {
		return h.IsCompactionRunning(cid)
	}
	return st != nil && st.HasInFlightCompaction(cid)
}

// ==================== Shared Tree, Directive & Conversation Preparation Helpers ====================

// ChildrenOfInRecords returns direct child conversation records of parentID sorted deterministically
// by (createdAt ASC, conversationId ASC). When includeClosed is false, `lifecycle == "closed"` children
// are filtered out.
func ChildrenOfInRecords(ws map[string]any, parentID string, includeClosed bool) []map[string]any {
	if len(ws) == 0 || parentID == "" {
		return nil
	}
	var out []map[string]any
	for key, raw := range ws {
		if !strings.HasPrefix(key, records.ConversationPrefix) {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		pid, _ := obj["parentId"].(string)
		if pid != parentID {
			continue
		}
		if !includeClosed {
			if lc, _ := obj["lifecycle"].(string); lc == string(records.LifecycleClosed) {
				continue
			}
		}
		out = append(out, cloneMap(obj))
	}
	slices.SortFunc(out, func(a, b map[string]any) int {
		ca, _ := a["createdAt"].(string)
		cb, _ := b["createdAt"].(string)
		if c := cmp.Compare(ca, cb); c != 0 {
			return c
		}
		ia, _ := a["conversationId"].(string)
		ib, _ := b["conversationId"].(string)
		return cmp.Compare(ia, ib)
	})
	return out
}

// IsDescendantInRecords reports whether targetID is a strict descendant of ancestorID in ws,
// penetrating any closed intermediate nodes.
func IsDescendantInRecords(ws map[string]any, ancestorID, targetID string) bool {
	return records.IsDescendantInRecords(ws, ancestorID, targetID)
}

// SubtreeIDsInRecords traverses the subtree rooted at rootID in BFS order (starting with rootID).
// When includeClosed is true, traversal penetrates already-closed intermediate nodes and includes
// every reachable node; when false, only non-closed nodes are returned (still penetrating closed
// intermediates if penetrateClosed is true).
func SubtreeIDsInRecords(ws map[string]any, rootID string, includeClosed bool) []string {
	if len(ws) == 0 || rootID == "" {
		return nil
	}
	rootObj, ok := ws[records.ConversationKey(rootID)].(map[string]any)
	if !ok || rootObj == nil {
		return nil
	}
	seen := map[string]struct{}{rootID: {}}
	queue := []string{rootID}
	var out []string
	if includeClosed || strField(rootObj, "lifecycle") != string(records.LifecycleClosed) {
		out = append(out, rootID)
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, child := range ChildrenOfInRecords(ws, cur, true) {
			chid := strField(child, "conversationId")
			if chid == "" {
				continue
			}
			if _, dup := seen[chid]; dup {
				continue
			}
			seen[chid] = struct{}{}
			if includeClosed || strField(child, "lifecycle") != string(records.LifecycleClosed) {
				out = append(out, chid)
			}
			queue = append(queue, chid)
		}
	}
	return out
}

// LoadQueuedPendingDirectives returns all `status == "queued"` `conv:<cid>:pending-directive:*`
// records for cid in strict persisted FIFO order: `(sequence/order ASC, createdAt ASC, requestId ASC)`.
func LoadQueuedPendingDirectives(ws map[string]any, cid string) []map[string]any {
	if len(ws) == 0 || cid == "" {
		return nil
	}
	var out []map[string]any
	for key, raw := range ws {
		pdCID, reqID, ok := records.ParsePendingDirectiveKey(key)
		if !ok || pdCID != cid {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if strField(obj, "status") != string(records.PendingDirectiveQueued) {
			continue
		}
		cloned := cloneMap(obj)
		if strField(cloned, "requestId") == "" {
			cloned["requestId"] = reqID
		}
		if strField(cloned, "conversationId") == "" {
			cloned["conversationId"] = cid
		}
		out = append(out, cloned)
	}
	slices.SortFunc(out, func(a, b map[string]any) int {
		sa := pendingDirectiveOrder(a)
		sb := pendingDirectiveOrder(b)
		if c := cmp.Compare(sa, sb); c != 0 {
			return c
		}
		ca := strField(a, "createdAt")
		cb := strField(b, "createdAt")
		if c := cmp.Compare(ca, cb); c != 0 {
			return c
		}
		return cmp.Compare(strField(a, "requestId"), strField(b, "requestId"))
	})
	return out
}

func pendingDirectiveOrder(pd map[string]any) uint64 {
	if n, ok := util.ParseSafeNonNegInt(pd["sequence"]); ok && n > 0 {
		return n
	}
	if n, ok := util.ParseSafeNonNegInt(pd["order"]); ok && n > 0 {
		return n
	}
	return 0
}

// PendingDirectiveDelegationRef extracts a delegationRef from a pending-directive map whether
// stored at top-level `delegationRef` or nested under `delegation.delegationRef`.
func PendingDirectiveDelegationRef(pd map[string]any) string {
	if pd == nil {
		return ""
	}
	if ref := strField(pd, "delegationRef"); ref != "" {
		return ref
	}
	if del, ok := pd["delegation"].(map[string]any); ok && del != nil {
		return strField(del, "delegationRef")
	}
	return ""
}

// CompactCancelledPendingDirectiveMap converts a raw pending-directive map into a compact
// cancelled tombstone stripping large directive payloads while preserving delegationRef audit info.
func CompactCancelledPendingDirectiveMap(pd map[string]any, stamp, cancelReason string) records.PendingDirectiveRecord {
	rec := records.PendingDirectiveRecord{
		RequestID:      strField(pd, "requestId"),
		ConversationID: strField(pd, "conversationId"),
		Control:        strField(pd, "control"),
		DelegationRef:  strField(pd, "delegationRef"),
		Status:         records.PendingDirectiveStatus(strField(pd, "status")),
		Fingerprint:    strField(pd, "fingerprint"),
		PayloadHash:    strField(pd, "payloadHash"),
		CreatedAt:      strField(pd, "createdAt"),
	}
	if n, ok := util.ParseSafeNonNegInt(pd["order"]); ok {
		rec.Order = n
	}
	if n, ok := util.ParseSafeNonNegInt(pd["sequence"]); ok {
		rec.Sequence = n
	}
	if del, ok := pd["delegation"].(map[string]any); ok && del != nil {
		rec.Delegation = &records.PendingDelegationPayload{
			DelegationRef:      strField(del, "delegationRef"),
			FromConversationID: strField(del, "fromConversationId"),
			FromTurnID:         strField(del, "fromTurnId"),
		}
		if rec.DelegationRef == "" {
			rec.DelegationRef = rec.Delegation.DelegationRef
		}
	}
	return records.CompactCancelledPendingDirective(rec, stamp, cancelReason)
}

// EffectiveBindingValues reads effective `(model, effort, maxOutputTokens)` from a conversation map
// without auto-binding single-tier fallbackEffort or profile DefaultEffort (Golden G1 parity).
func EffectiveBindingValues(conv map[string]any, profile *definitions.ProfileDefinition) (model string, effort *string, maxOutputTokens *uint64) {
	if conv != nil {
		if ab, ok := conv["activeBinding"].(map[string]any); ok && ab != nil {
			if m := strField(ab, "model"); m != "" {
				model = m
			}
			if eff := surface.BindingEffectiveEffort(ab); eff != nil {
				v := *eff
				effort = &v
			}
			if rawMax, exists := ab["maxOutputTokens"]; exists && rawMax != nil {
				if n, ok := util.ParseSafeNonNegInt(rawMax); ok && n >= 1 {
					v := n
					maxOutputTokens = &v
				}
			}
		}
	}
	if model == "" && profile != nil {
		model = profile.Models.Default
	}
	return model, effort, maxOutputTokens
}

// CreateConversationOptions describes options for preparing a new durable ConversationRecord.
type CreateConversationOptions struct {
	ConversationID    string
	ParentID          string
	ProfileID         string
	Retention         string
	Tools             []string
	HasTools          bool
	ToolPool          *records.ConversationToolPool
	Skills            []string
	HasSkills         bool
	Model             string
	HasModel          bool
	Effort            definitions.Override[string]
	MaxOutputTokens   definitions.Override[uint64]
	InstructionPreset string
	Instructions      string
	HasInstructions   bool
	Metadata          map[string]any
	InitialTasks      []map[string]any
}

// PrepareConversationLocked validates topology, delegation quotas (`maxOpenChildren` + `maxDepth`),
// monotonic `toolPool` convergence, skills, `instructionPreset`, metadata size, and birth
// `(model, effort, maxOutputTokens)` binding, returning the ready-to-commit `conversation:<cid>` map.
func PrepareConversationLocked(
	st *host.SessionState,
	opts CreateConversationOptions,
	fromDelegation bool,
	remainingDepthCap *uint64,
	allowAskUserOverride *bool,
) (map[string]any, error) {
	if st == nil || st.Journal == nil || st.Surface == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if records.HasActiveSubtreeReparent(st.Journal.WorkingSet()) {
		return nil, errors.NewService("invalid-reparent", 409, "", map[string]any{
			"conversationId": opts.ParentID,
			"reason":         "reparent-recovery-pending",
		})
	}
	if opts.Metadata != nil {
		raw, err := util.MarshalNoEscape(opts.Metadata)
		if err != nil || len(raw) > records.MaxConversationMetadataBytes {
			return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "metadata"})
		}
	}

	snap := st.Surface
	effSurf := surface.SingleEffectiveSurface(snap)
	profile, ok := snap.ProfileMap[opts.ProfileID]
	if !ok || profile == nil {
		return nil, errors.NewService("profile-not-found", 404, "", map[string]any{"profileId": opts.ProfileID})
	}
	if profile.TaskBoard == nil && len(opts.InitialTasks) > 0 {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{
			"field":  "initialTasks",
			"reason": "task-board-disabled",
		})
	}
	if opts.InstructionPreset != "" {
		if _, exists := profile.InstructionPresets[opts.InstructionPreset]; !exists {
			return nil, errors.NewService("invalid-instruction-preset", 400, "", map[string]any{
				"profileId": opts.ProfileID,
				"preset":    opts.InstructionPreset,
			})
		}
	}

	allowedLive := surface.EffectiveAllowedSkillIDs(profile, snap.SkillMap)
	var resolvedSkills []string
	if opts.HasSkills {
		validated, err := surface.ValidateExplicitSkillIDs(opts.Skills, snap.SkillMap, allowedLive)
		if err != nil {
			return nil, err
		}
		resolvedSkills = validated
	} else {
		resolvedSkills = surface.EffectiveDefaultSkillIDs(profile, snap.SkillMap)
	}
	if resolvedSkills == nil {
		resolvedSkills = []string{}
	}

	cid := opts.ConversationID
	if cid == "" {
		cid = "conv_" + util.NewUUID()[:12]
	}
	if !util.IsValidConversationID(cid) {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"conversationId": cid})
	}
	if st.GetConversation(cid) != nil {
		return nil, errors.NewService("conversation-already-exists", 409, "", map[string]any{"conversationId": cid})
	}
	if _, reserved := st.PendingSpawnIDs[cid]; reserved {
		return nil, errors.NewService("conversation-already-exists", 409, "", map[string]any{"conversationId": cid})
	}

	effRetention := cmp.Or(opts.Retention, string(profile.Retention), string(definitions.RetentionPersistent))
	if !definitions.RetentionPolicy(effRetention).IsValid() {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"retention": effRetention})
	}

	var depth uint64
	var ownMaxDepth uint64
	if profile.Delegation != nil {
		ownMaxDepth = uint64(profile.Delegation.MaxDepth)
	}
	remainingDepth := ownMaxDepth
	var maxDepthCeiling uint64 = ownMaxDepth

	var convToolPool records.ConversationToolPool
	ws := st.Journal.WorkingSet()

	if opts.ParentID != "" {
		parent := st.GetConversation(opts.ParentID)
		if parent == nil {
			return nil, errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": opts.ParentID})
		}
		if st.IsConvRecordClosedOrClosing(opts.ParentID, parent) {
			return nil, errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": opts.ParentID})
		}
		parentPK := strField(parent, "profileKey")
		parentProfile, ok := snap.ProfileMap[parentPK]
		if !ok || parentProfile == nil {
			return nil, errors.NewService("profile-not-found", 404, "", map[string]any{"profileId": parentPK})
		}
		parentDeleg := parentProfile.Delegation

		if fromDelegation {
			if parentDeleg == nil {
				return nil, errors.NewService("delegation-disabled", 403, "", nil)
			}
			if !slices.Contains(parentDeleg.AllowedProfiles, opts.ProfileID) {
				return nil, errors.NewService("profile-not-allowed", 403, "", map[string]any{"profileId": opts.ProfileID})
			}
			if opts.Retention == "" && parentDeleg.DefaultRetention != "" {
				effRetention = string(parentDeleg.DefaultRetention)
			}
		}

		parentRem, _ := util.ParseSafeNonNegInt(parent["remainingDepth"])
		parentDepth, _ := util.ParseSafeNonNegInt(parent["depth"])
		parentCeiling, hasParentCeiling := util.ParseSafeNonNegInt(parent["maxDepthCeiling"])
		if !hasParentCeiling {
			parentCeiling = parentDepth + parentRem
		}
		hasParentCap := fromDelegation || parentDeleg != nil
		if hasParentCap && (parentRem == 0 || parentDepth+1 > parentCeiling) {
			return nil, errors.NewService("max-depth-exceeded", 409, "", map[string]any{"parentId": opts.ParentID})
		}

		if parentDeleg != nil {
			nonClosed := len(ChildrenOfInRecords(ws, opts.ParentID, false)) + st.PendingSpawnCountsByParent[opts.ParentID]
			if nonClosed >= int(parentDeleg.MaxOpenChildren) {
				return nil, errors.NewService("max-open-children", 409, "", map[string]any{
					"parentId": opts.ParentID,
					"limit":    parentDeleg.MaxOpenChildren,
				})
			}
		}

		depth = parentDepth + 1
		if hasParentCap {
			if parentRem > 0 {
				remainingDepth = min(parentRem-1, ownMaxDepth)
			} else {
				remainingDepth = 0
			}
			if remainingDepthCap != nil {
				remainingDepth = min(remainingDepth, *remainingDepthCap)
			}
			maxDepthCeiling = min(parentCeiling, depth+remainingDepth)
		} else {
			remainingDepth = ownMaxDepth
			if remainingDepthCap != nil {
				remainingDepth = min(remainingDepth, *remainingDepthCap)
			}
			maxDepthCeiling = depth + remainingDepth
		}

		if !fromDelegation && opts.ToolPool != nil {
			if err := validateHostCustomToolPool(*opts.ToolPool); err != nil {
				return nil, err
			}
			convToolPool = cloneToolPool(*opts.ToolPool)
		} else {
			parentRec := conversationRecordForPool(parent)
			childPoolCfg := profile.EffectiveToolPool()
			if parentRec.ToolPool.Mode != string(definitions.ToolPoolDynamic) ||
				childPoolCfg.Mode == definitions.ToolPoolLocked ||
				opts.HasTools {
				parentBoundary := surface.ConversationPoolBoundaryTools(parentRec, parentProfile, effSurf)
				childCap := surface.ChildCapTools(profile, effSurf)
				intersected := make([]string, 0, len(childCap))
				for _, t := range childCap {
					if _, allowed := parentBoundary[t]; allowed {
						intersected = append(intersected, t)
					}
				}
				var finalTools []string
				if opts.HasTools {
					allowedSet := make(map[string]struct{}, len(intersected))
					for _, t := range intersected {
						allowedSet[t] = struct{}{}
					}
					seen := make(map[string]struct{}, len(opts.Tools))
					finalTools = make([]string, 0, len(opts.Tools))
					for _, t := range opts.Tools {
						if _, ok := allowedSet[t]; !ok {
							return nil, errors.NewService("tool-not-allowed", 400, "", map[string]any{"tool": t})
						}
						if _, dup := seen[t]; !dup {
							seen[t] = struct{}{}
							finalTools = append(finalTools, t)
						}
					}
				} else {
					finalTools = intersected
				}
				convToolPool = records.ConversationToolPool{
					Mode:  string(definitions.ToolPoolLocked),
					Tools: finalTools,
				}
			} else {
				// Dynamic parent + dynamic child without explicit tools narrowing:
				// materialize BOTH allowedTools and canonical prefix-intersected allowedGroups.
				pStatic := surface.ParentStaticBoundary(parentRec, parentProfile, effSurf)
				pStaticSet := make(map[string]struct{}, len(pStatic))
				for _, t := range pStatic {
					pStaticSet[t] = struct{}{}
				}
				allowedTools := make([]string, 0, len(profile.Tools))
				for _, t := range profile.Tools {
					if _, ok := pStaticSet[t]; ok {
						allowedTools = append(allowedTools, t)
					}
				}
				pGroups := surface.ParentGroupPatterns(parentRec, parentProfile)
				allowedGroups := surface.IntersectGroupPatterns(pGroups, childPoolCfg.Groups)
				if allowedGroups == nil {
					allowedGroups = []string{}
				}
				convToolPool = records.ConversationToolPool{
					Mode:          string(definitions.ToolPoolDynamic),
					AllowedTools:  allowedTools,
					AllowedGroups: allowedGroups,
				}
			}
		}
	} else {
		if remainingDepthCap != nil {
			remainingDepth = min(remainingDepth, *remainingDepthCap)
		}
		maxDepthCeiling = remainingDepth
		if !fromDelegation && opts.ToolPool != nil {
			if err := validateHostCustomToolPool(*opts.ToolPool); err != nil {
				return nil, err
			}
			convToolPool = cloneToolPool(*opts.ToolPool)
		} else if opts.HasTools {
			capTools := surface.ChildCapTools(profile, effSurf)
			allowedSet := make(map[string]struct{}, len(capTools))
			for _, t := range capTools {
				allowedSet[t] = struct{}{}
			}
			seen := make(map[string]struct{}, len(opts.Tools))
			finalTools := make([]string, 0, len(opts.Tools))
			for _, t := range opts.Tools {
				if _, ok := allowedSet[t]; !ok {
					return nil, errors.NewService("tool-not-allowed", 400, "", map[string]any{"tool": t})
				}
				if _, dup := seen[t]; !dup {
					seen[t] = struct{}{}
					finalTools = append(finalTools, t)
				}
			}
			convToolPool = records.ConversationToolPool{
				Mode:  string(definitions.ToolPoolLocked),
				Tools: finalTools,
			}
		} else if profile.EffectiveToolPool().Mode == definitions.ToolPoolDynamic {
			convToolPool = records.ConversationToolPool{Mode: string(definitions.ToolPoolDynamic)}
		} else {
			convToolPool = records.ConversationToolPool{
				Mode:  string(definitions.ToolPoolLocked),
				Tools: surface.ChildCapTools(profile, effSurf),
			}
		}
	}

	resolvedBinding, err := rtcontext.ResolveInitialBinding(snap, profile, rtcontext.InitialBindingInput{
		Model:           opts.Model,
		HasModel:        opts.HasModel,
		Effort:          opts.Effort,
		MaxOutputTokens: opts.MaxOutputTokens,
	})
	if err != nil {
		return nil, err
	}

	profileAllowAsk := profile.HumanInteraction != nil && profile.HumanInteraction.AllowAskUser
	allowAsk := profileAllowAsk
	if allowAskUserOverride != nil {
		allowAsk = profileAllowAsk && *allowAskUserOverride
	}

	activeBinding := map[string]any{
		"model":        resolvedBinding.Model,
		"allowAskUser": allowAsk,
		"loadedSkills": resolvedSkills,
	}
	if opts.InstructionPreset != "" {
		activeBinding["instructionPreset"] = opts.InstructionPreset
	} else if opts.HasInstructions && opts.Instructions != "" {
		activeBinding["instructions"] = opts.Instructions
	}
	if resolvedBinding.Effort != nil {
		activeBinding["effort"] = *resolvedBinding.Effort
	} else if opts.Effort.State() == definitions.OverrideClear ||
		(opts.Effort.State() == definitions.OverrideUnspecified && profile.Models.DefaultEffort != "") {
		// Explicitly persist effort: null when cleared or when profile.defaultEffort was incompatible
		// with the chosen non-default model so cold open never re-adopts an invalid defaultEffort.
		activeBinding["effort"] = nil
	}
	if resolvedBinding.MaxOutputTokens != nil {
		activeBinding["maxOutputTokens"] = *resolvedBinding.MaxOutputTokens
	}
	if profile.Limits.TurnDurationMS != nil {
		activeBinding["turnDurationMs"] = *profile.Limits.TurnDurationMS
	}

	branchID := "main"
	if cur, ok := ws[records.CurrentKey].(map[string]any); ok && cur != nil {
		if bid := strField(cur, "branchId"); bid != "" {
			branchID = bid
		}
	}

	stamp := util.NowISO()
	var parentVal any
	if opts.ParentID != "" {
		parentVal = opts.ParentID
	}

	convRec := map[string]any{
		"conversationId":  cid,
		"parentId":        parentVal,
		"depth":           depth,
		"remainingDepth":  remainingDepth,
		"maxDepthCeiling": maxDepthCeiling,
		"profileKey":      opts.ProfileID,
		"retention":       effRetention,
		"lifecycle":       string(records.LifecycleIdle),
		"activeTurnId":    nil,
		"activeBranchId":  branchID,
		"toolPool":        toolPoolToMap(convToolPool),
		"activeBinding":   activeBinding,
		"stagedEvents":    []any{},
		"messageCount":    uint64(0),
		"createdAt":       stamp,
		"updatedAt":       stamp,
	}
	if opts.Metadata != nil {
		convRec["metadata"] = util.DeepCloneJSON(opts.Metadata)
	}
	return convRec, nil
}

func validateHostCustomToolPool(tp records.ConversationToolPool) error {
	switch tp.Mode {
	case string(definitions.ToolPoolLocked):
		for _, t := range tp.Tools {
			if !util.IsValidToolName(t) || definitions.IsReservedToolName(t) {
				return errors.NewService("invalid-profile", 400, "", map[string]any{
					"field": "toolPool.tools",
					"tool":  t,
				})
			}
		}
	case string(definitions.ToolPoolDynamic):
		for _, t := range tp.AllowedTools {
			if !util.IsValidToolName(t) || definitions.IsReservedToolName(t) {
				return errors.NewService("invalid-profile", 400, "", map[string]any{
					"field": "toolPool.allowedTools",
					"tool":  t,
				})
			}
		}
		for _, pat := range tp.AllowedGroups {
			if !definitions.IsValidGroupPattern(pat) {
				return errors.NewService("invalid-profile", 400, "", map[string]any{
					"field":   "toolPool.allowedGroups",
					"pattern": pat,
				})
			}
		}
	default:
		return errors.NewService("invalid-profile", 400, "", map[string]any{"field": "toolPool.mode"})
	}
	return nil
}

func cloneToolPool(tp records.ConversationToolPool) records.ConversationToolPool {
	return records.ConversationToolPool{
		Mode:          tp.Mode,
		Tools:         slices.Clone(tp.Tools),
		AllowedTools:  slices.Clone(tp.AllowedTools),
		AllowedGroups: slices.Clone(tp.AllowedGroups),
	}
}

func toolPoolToMap(tp records.ConversationToolPool) map[string]any {
	if tp.Mode == string(definitions.ToolPoolDynamic) {
		m := map[string]any{"mode": string(definitions.ToolPoolDynamic)}
		if tp.AllowedTools != nil {
			m["allowedTools"] = slices.Clone(tp.AllowedTools)
		}
		if tp.AllowedGroups != nil {
			m["allowedGroups"] = slices.Clone(tp.AllowedGroups)
		}
		return m
	}
	tools := tp.Tools
	if tools == nil {
		tools = []string{}
	}
	return map[string]any{
		"mode":  string(definitions.ToolPoolLocked),
		"tools": slices.Clone(tools),
	}
}

func conversationRecordForPool(conv map[string]any) *records.ConversationRecord {
	rec := &records.ConversationRecord{
		ConversationID: strField(conv, "conversationId"),
		ProfileKey:     strField(conv, "profileKey"),
	}
	if tp, err := records.ParseConversationToolPool(conv["toolPool"]); err == nil && tp != nil {
		rec.ToolPool = *tp
	} else {
		rec.ToolPool = records.ConversationToolPool{
			Mode:  string(definitions.ToolPoolLocked),
			Tools: []string{},
		}
	}
	return rec
}

// ApplyBindingBehaviors projects canonical directive behaviors (as emitted by
// `execution.ReducedBehaviorSet.ToBehaviors()`, plus legacy alias types) onto a copy of binding
// using Layer-3 model/effort/maxOutputTokens delta rules plus instructions/settlePolicy/tools/
// allowAskUser/skills/timeout deltas.
//
// Explicit `null` clears for `settlePolicy` (`settlePreset: nil`) and `timeout` (`turnDurationMs: nil`)
// are preserved as explicit `nil` entries rather than deleted so downstream resolvers distinguish
// explicit clearing from inherited profile defaults.
func ApplyBindingBehaviors(
	binding map[string]any,
	behaviors []map[string]any,
	profile *definitions.ProfileDefinition,
	providers map[string]map[string]any,
) map[string]any {
	nextB := surface.ProjectBindingDeltaL3(binding, behaviors, profile, providers)
	for _, b := range behaviors {
		if b == nil {
			continue
		}
		btype := strField(b, "type")
		switch btype {
		case "instructions":
			if rawPreset, hasPreset := b["preset"]; hasPreset {
				if rawPreset == nil {
					delete(nextB, "instructionPreset")
				} else if p, ok := rawPreset.(string); ok {
					nextB["instructionPreset"] = p
					delete(nextB, "instructions")
				}
			}
			if rawInst, hasInst := b["instructions"]; hasInst {
				if rawInst == nil {
					delete(nextB, "instructions")
				} else if s, ok := rawInst.(string); ok {
					nextB["instructions"] = s
					delete(nextB, "instructionPreset")
				}
			}
		case "instructionPreset":
			if rawPreset, hasPreset := b["preset"]; hasPreset {
				if rawPreset == nil {
					delete(nextB, "instructionPreset")
				} else if p, ok := rawPreset.(string); ok {
					nextB["instructionPreset"] = p
					delete(nextB, "instructions")
				}
			}
		case "settlePolicy", "settlePreset":
			if rawPreset, hasPreset := b["preset"]; hasPreset {
				if rawPreset == nil {
					nextB["settlePreset"] = nil
				} else if p, ok := rawPreset.(string); ok {
					nextB["settlePreset"] = p
				}
			} else if btype == "settlePreset" {
				if rawSP, hasSP := b["settlePreset"]; hasSP {
					if rawSP == nil {
						nextB["settlePreset"] = nil
					} else if p, ok := rawSP.(string); ok {
						nextB["settlePreset"] = p
					}
				}
			}
		case "tools":
			if rawTools, exists := b["tools"]; exists {
				if rawTools == nil {
					delete(nextB, "tools")
				} else {
					nextB["tools"] = util.DeepCloneJSON(rawTools)
				}
			}
		case "allowAskUser":
			if v, ok := b["allowAskUser"].(bool); ok {
				nextB["allowAskUser"] = v
			}
		case "skills":
			if rawSkills, exists := b["skills"]; exists {
				if rawSkills == nil {
					nextB["loadedSkills"] = []string{}
				} else if sArr, ok := rawSkills.([]string); ok {
					if len(sArr) == 0 {
						nextB["loadedSkills"] = []string{}
					} else {
						nextB["loadedSkills"] = slices.Clone(sArr)
					}
				} else if skills := extractStringSlice(rawSkills); skills != nil {
					nextB["loadedSkills"] = skills
				}
			}
		case "timeout", "turnDurationMs":
			if rawTimeout, exists := b["turnDurationMs"]; exists {
				if rawTimeout == nil {
					nextB["turnDurationMs"] = nil
				} else if n, ok := util.ParseSafeNonNegInt(rawTimeout); ok {
					nextB["turnDurationMs"] = n
				}
			}
		}
	}
	return nextB
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	cloned, _ := util.DeepCloneJSON(m).(map[string]any)
	return cloned
}

func cloneStringMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	return maps.Clone(m)
}

func strField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

func extractStringSlice(raw any) []string {
	switch arr := raw.(type) {
	case []string:
		return slices.Clone(arr)
	case []any:
		out := make([]string, 0, len(arr))
		for _, item := range arr {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

func extractStringMap(raw any) map[string]string {
	switch m := raw.(type) {
	case map[string]string:
		return maps.Clone(m)
	case map[string]any:
		out := make(map[string]string, len(m))
		for k, v := range m {
			if s, ok := v.(string); ok && s != "" {
				out[k] = s
			}
		}
		if len(out) == 0 {
			return nil
		}
		return out
	default:
		return nil
	}
}
