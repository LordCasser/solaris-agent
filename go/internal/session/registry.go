package session

import (
	"cmp"
	"context"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/taskboard"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// CreateConversationOptions configures ConversationRegistry.Create.
// Omitting optional binding fields inherits Profile defaults cleanly.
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

// ConversationRegistry manages multi-conversation tree topology, foreground focus,
// safe reparenting, safe-boundary configuration, and irreversible subtree termination.
//
// Zero legacy aliases: uses Terminate() (NEVER Close()).
type ConversationRegistry struct {
	session *Session
}

// List returns all conversation records on the active branch sorted deterministically
// by (createdAt ASC, conversationId ASC).
func (r *ConversationRegistry) List() ([]map[string]any, error) {
	var out []map[string]any
	err := r.session.core.WithState(context.Background(), func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		list := make([]map[string]any, 0)
		for key, raw := range ws {
			if !strings.HasPrefix(key, records.ConversationPrefix) {
				continue
			}
			if obj, ok := raw.(map[string]any); ok && obj != nil {
				list = append(list, cloneMap(obj))
			}
		}
		slices.SortFunc(list, func(a, b map[string]any) int {
			if c := cmp.Compare(strField(a, "createdAt"), strField(b, "createdAt")); c != 0 {
				return c
			}
			return cmp.Compare(strField(a, "conversationId"), strField(b, "conversationId"))
		})
		out = list
		return nil
	})
	return out, err
}

// Get returns a ConversationHandle for conversationID (empty defaults to current foreground),
// returning `404 conversation-not-found` if conversationID does not exist on the active branch.
func (r *ConversationRegistry) Get(conversationID string) (*ConversationHandle, error) {
	var resolved string
	err := r.session.core.WithState(context.Background(), func(st *host.SessionState) error {
		cid := conversationID
		if cid == "" {
			cid = r.session.core.ForegroundConversationIDLocked(st)
		}
		if st.GetConversation(cid) == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{
				"conversationId": cid,
			})
		}
		resolved = cid
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &ConversationHandle{session: r.session, cid: resolved}, nil
}

// Foreground returns a ConversationHandle for the session's current foreground conversation.
func (r *ConversationRegistry) Foreground() (*ConversationHandle, error) {
	var cid string
	err := r.session.core.WithState(context.Background(), func(st *host.SessionState) error {
		cid = r.session.core.ForegroundConversationIDLocked(st)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &ConversationHandle{session: r.session, cid: cid}, nil
}

// ChildrenOf returns direct child conversation records of parentID sorted deterministically
// by (createdAt ASC, conversationId ASC).
func (r *ConversationRegistry) ChildrenOf(parentID string, includeClosed bool) ([]map[string]any, error) {
	var out []map[string]any
	err := r.session.core.WithState(context.Background(), func(st *host.SessionState) error {
		out = collaboration.ChildrenOfInRecords(st.Journal.WorkingSet(), parentID, includeClosed)
		if out == nil {
			out = []map[string]any{}
		}
		return nil
	})
	return out, err
}

// IsDescendant reports whether targetID is a strict descendant of ancestorID on the active
// branch (penetrating any already-closed intermediate nodes).
func (r *ConversationRegistry) IsDescendant(ancestorID, targetID string) (bool, error) {
	var out bool
	err := r.session.core.WithState(context.Background(), func(st *host.SessionState) error {
		out = collaboration.IsDescendantInRecords(st.Journal.WorkingSet(), ancestorID, targetID)
		return nil
	})
	return out, err
}

// HasAnyDescendants reports whether conversationID has at least one child conversation
// (open or closed) on the active branch.
func (r *ConversationRegistry) HasAnyDescendants(conversationID string) (bool, error) {
	var out bool
	err := r.session.core.WithState(context.Background(), func(st *host.SessionState) error {
		out = hasAnyDescendantsInWS(st.Journal.WorkingSet(), conversationID)
		return nil
	})
	return out, err
}

// Create creates a new conversation enforcing `maxOpenChildren` (`409 max-open-children { parentId, limit }`),
// `maxDepth`, monotonic `toolPool` convergence, skills, `instructionPreset`, metadata size, and birth binding.
func (r *ConversationRegistry) Create(ctx context.Context, opts CreateConversationOptions) (*ConversationHandle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	collabOpts := collaboration.CreateConversationOptions{
		ConversationID:    opts.ConversationID,
		ParentID:          opts.ParentID,
		ProfileID:         opts.ProfileID,
		Retention:         opts.Retention,
		Tools:             slices.Clone(opts.Tools),
		HasTools:          opts.HasTools,
		ToolPool:          opts.ToolPool,
		Skills:            slices.Clone(opts.Skills),
		HasSkills:         opts.HasSkills,
		Model:             opts.Model,
		HasModel:          opts.HasModel,
		Effort:            opts.Effort,
		MaxOutputTokens:   opts.MaxOutputTokens,
		InstructionPreset: opts.InstructionPreset,
		Instructions:      opts.Instructions,
		HasInstructions:   opts.HasInstructions,
		Metadata:          cloneMap(opts.Metadata),
		InitialTasks:      cloneSliceOfMaps(opts.InitialTasks),
	}

	var cid string
	err := r.session.core.WithState(ctx, func(st *host.SessionState) error {
		if err := r.session.core.EnsureCompatibleLocked(st); err != nil {
			return err
		}
		if records.HasActiveSubtreeReparent(st.Journal.WorkingSet()) {
			return errors.NewService("invalid-reparent", 409, "", map[string]any{
				"conversationId": opts.ParentID,
				"reason":         "reparent-recovery-pending",
			})
		}
		profile, err := r.session.core.GetProfileLocked(st, opts.ProfileID)
		if err != nil {
			return err
		}
		convRec, err := collaboration.PrepareConversationLocked(st, collabOpts, false, nil, nil)
		if err != nil {
			return err
		}
		cid = strField(convRec, "conversationId")
		stamp := cmp.Or(strField(convRec, "createdAt"), util.NowISO())

		changes := []storage.Change{
			{
				ID:    records.ConversationKey(cid),
				Value: convRec,
			},
		}
		if len(opts.InitialTasks) > 0 {
			if profile.TaskBoard == nil {
				return errors.NewService("invalid-input", 400, "", map[string]any{
					"field":  "initialTasks",
					"reason": "task-board-disabled",
				})
			}
			maxItems := definitions.DefaultTaskBoardMaxItems
			if profile.TaskBoard.MaxItems != nil {
				maxItems = *profile.TaskBoard.MaxItems
			}
			board, bErr := taskboard.BuildInitialTaskBoard(
				cid,
				opts.InitialTasks,
				maxItems,
				st.Journal.Seq()+1,
				stamp,
			)
			if bErr != nil {
				return bErr
			}
			if board != nil {
				changes = append(changes, taskboard.BoardChange(board))
			}
		}

		if _, err := r.session.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	r.session.OnIdleChange()
	return &ConversationHandle{session: r.session, cid: cid}, nil
}

// Configure updates conversationID's `(model, effort, maxOutputTokens)` binding at a safe
// boundary without waking paused conversations or launching ghost turns on idle.
func (r *ConversationRegistry) Configure(
	ctx context.Context,
	conversationID string,
	patch ConfigureConversationPatch,
) (*ConfigureConversationResult, error) {
	return r.session.ConfigureConversation(ctx, conversationID, patch)
}

// SetForeground moves the session's foreground focus to conversationID, rejecting unknown
// (`404 conversation-not-found`) or closed/closing (`409 conversation-closed`) conversations.
func (r *ConversationRegistry) SetForeground(ctx context.Context, conversationID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	err := r.session.core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(conversationID)
		if conv == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{
				"conversationId": conversationID,
			})
		}
		if st.IsConvRecordClosedOrClosing(conversationID, conv) {
			return errors.NewService("conversation-closed", 409, "", map[string]any{
				"conversationId": conversationID,
			})
		}
		meta := cloneMap(mapField(st.Journal.WorkingSet(), records.SessionMetaKey))
		if meta == nil {
			meta = map[string]any{}
		}
		meta["foregroundConversationId"] = conversationID
		meta["updatedAt"] = util.NowISO()
		_, err := r.session.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.SessionMetaKey,
			Value: meta,
		}}, host.CommitOptions{})
		return err
	})
	if err != nil {
		return err
	}
	r.session.OnIdleChange()
	return nil
}

// Reparent atomically moves conversationID (and its full subtree) under newParentID,
// enforcing all 4 structural prechecks plus full-subtree closing barrier and monotonic
// `remainingDepth` tightening:
//  1. Target & newParent existence (`404 conversation-not-found`);
//  2. Root protection (`409 invalid-reparent { reason: "cannot-reparent-root" }`);
//  3. Closing barrier (`409 conversation-closed`) & terminal closed check (`409 invalid-reparent`);
//  4. Cycle / self-reparent check (`409 reparent-cycle`), `maxOpenChildren` (`409 max-open-children`),
//     full-subtree closing barrier, and `maxDepth` fit (`409 max-depth-exceeded`).
func (r *ConversationRegistry) Reparent(ctx context.Context, conversationID, newParentID string) (map[string]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var updated map[string]any
	err := r.session.core.WithState(ctx, func(st *host.SessionState) error {
		if err := r.session.core.EnsureCompatibleLocked(st); err != nil {
			return err
		}
		ws := st.Journal.WorkingSet()
		if records.HasActiveSubtreeReparent(ws) {
			return errors.NewService("session-busy", 409, "", map[string]any{
				"conversationId": conversationID,
				"reason":         "subtree-reparent-pending",
			})
		}

		// 1. Target existence.
		target := st.GetConversation(conversationID)
		if target == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{
				"conversationId": conversationID,
			})
		}

		// 2. Root conversation cannot be reparented.
		rootID := r.session.core.RootConversationIDLocked(st)
		if strField(target, "parentId") == "" || conversationID == rootID {
			return errors.NewService("invalid-reparent", 409, "", map[string]any{
				"conversationId": conversationID,
				"reason":         "cannot-reparent-root",
			})
		}

		// 3. New parent existence.
		newParent := st.GetConversation(newParentID)
		if newParent == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{
				"conversationId": newParentID,
			})
		}

		// 4a. Active closing barriers -> 409 conversation-closed.
		if st.IsConversationClosing(conversationID) {
			return errors.NewService("conversation-closed", 409, "", map[string]any{
				"conversationId": conversationID,
			})
		}
		if st.IsConversationClosing(newParentID) {
			return errors.NewService("conversation-closed", 409, "", map[string]any{
				"conversationId": newParentID,
			})
		}

		// 4b. Already-closed target or newParent -> 409 invalid-reparent.
		if strField(target, "lifecycle") == string(records.LifecycleClosed) {
			return errors.NewService("invalid-reparent", 409, "", map[string]any{
				"conversationId": conversationID,
				"reason":         "conversation-closed",
			})
		}
		if strField(newParent, "lifecycle") == string(records.LifecycleClosed) {
			return errors.NewService("invalid-reparent", 409, "", map[string]any{
				"conversationId": newParentID,
				"reason":         "new-parent-closed",
			})
		}

		// 4c. Self-reparent or cycle -> 409 reparent-cycle.
		if newParentID == conversationID || collaboration.IsDescendantInRecords(ws, conversationID, newParentID) {
			return errors.NewService("reparent-cycle", 409, "", map[string]any{
				"conversationId": conversationID,
				"newParentId":    newParentID,
			})
		}

		// Traverse entire subtree to check full-subtree closing barrier, closed descendants,
		// and compute max relative depth (runs even when target.parentId == newParentID).
		subtreeIDs := collaboration.SubtreeIDsInRecords(ws, conversationID, true)
		targetDepth, _ := u64Field(target, "depth")
		var maxRelDepth uint64
		for _, subCID := range subtreeIDs {
			if st.IsConversationClosing(subCID) {
				return errors.NewService("conversation-closed", 409, "", map[string]any{
					"conversationId": subCID,
				})
			}
			if subRec := st.GetConversation(subCID); subRec != nil {
				if strField(subRec, "lifecycle") == string(records.LifecycleClosed) {
					return errors.NewService("invalid-reparent", 409, "", map[string]any{
						"conversationId":     conversationID,
						"closedDescendantId": subCID,
						"reason":             "subtree-contains-closed",
					})
				}
				sd, _ := u64Field(subRec, "depth")
				if sd > targetDepth && sd-targetDepth > maxRelDepth {
					maxRelDepth = sd - targetDepth
				}
			}
		}

		// Same-parent reparent is a zero-commit no-op AFTER verifying closed descendants & closing barriers
		// (succeeds cleanly even if newParent has remainingDepth == 0 or is at maxOpenChildren).
		if strField(target, "parentId") == newParentID {
			updated = cloneMap(target)
			return nil
		}

		// Check newParent's maxOpenChildren when changing parents.
		npProf, err := r.session.core.GetProfileLocked(st, strField(newParent, "profileKey"))
		if err != nil {
			return err
		}
		if npProf.Delegation != nil {
			nonClosed := len(collaboration.ChildrenOfInRecords(ws, newParentID, false)) +
				st.PendingSpawnCountsByParent[newParentID]
			if nonClosed >= int(npProf.Delegation.MaxOpenChildren) {
				return errors.NewService("max-open-children", 409, "", map[string]any{
					"parentId": newParentID,
					"limit":    npProf.Delegation.MaxOpenChildren,
				})
			}
		}

		npDepth, _ := u64Field(newParent, "depth")
		npRem, _ := u64Field(newParent, "remainingDepth")
		npCeiling, hasNPCeiling := u64Field(newParent, "maxDepthCeiling")
		if !hasNPCeiling {
			npCeiling = npDepth + npRem
		}
		requiredAdditionalDepth := 1 + maxRelDepth
		if npRem < requiredAdditionalDepth || npDepth+requiredAdditionalDepth > npCeiling {
			return errors.NewService("max-depth-exceeded", 409, "", map[string]any{
				"conversationId":          conversationID,
				"newParentId":             newParentID,
				"requiredAdditionalDepth": requiredAdditionalDepth,
				"remainingDepth":          npRem,
				"maxDepthCeiling":         npCeiling,
			})
		}

		// Atomic BFS update with strict monotonic tightening of remainingDepth and maxDepthCeiling.
		type bfsItem struct {
			cid           string
			parentRem     uint64
			parentDepth   uint64
			parentCeiling uint64
		}
		queue := []bfsItem{{
			cid:           conversationID,
			parentRem:     npRem,
			parentDepth:   npDepth,
			parentCeiling: npCeiling,
		}}
		seen := make(map[string]struct{}, len(subtreeIDs))
		stamp := util.NowISO()
		var (
			rootChange        storage.Change
			hasRootChange     bool
			rootDepth         uint64
			rootRem           uint64
			rootCeiling       uint64
			descendantChanges []storage.Change
		)

		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			if _, dup := seen[cur.cid]; dup {
				continue
			}
			seen[cur.cid] = struct{}{}

			node := st.GetConversation(cur.cid)
			if node == nil {
				continue
			}
			nodeProf, err := r.session.core.GetProfileLocked(st, strField(node, "profileKey"))
			if err != nil {
				return err
			}
			var ownMax uint64
			if nodeProf.Delegation != nil {
				ownMax = uint64(nodeProf.Delegation.MaxDepth)
			}

			upd := cloneMap(node)
			if cur.cid == conversationID {
				upd["parentId"] = newParentID
			}
			newDepth := cur.parentDepth + 1
			oldRem, _ := u64Field(node, "remainingDepth")
			var parentBudget uint64
			if cur.parentRem > 0 {
				parentBudget = cur.parentRem - 1
			}
			newRem := min(oldRem, parentBudget, ownMax)
			newCeiling := min(cur.parentCeiling, newDepth+newRem)

			upd["depth"] = newDepth
			upd["remainingDepth"] = newRem
			upd["maxDepthCeiling"] = newCeiling
			upd["updatedAt"] = stamp

			ch := storage.Change{
				ID:    records.ConversationKey(cur.cid),
				Value: upd,
			}
			if cur.cid == conversationID {
				updated = cloneMap(upd)
				rootChange = ch
				hasRootChange = true
				rootDepth = newDepth
				rootRem = newRem
				rootCeiling = newCeiling
			} else {
				descendantChanges = append(descendantChanges, ch)
			}

			for _, child := range collaboration.ChildrenOfInRecords(ws, cur.cid, true) {
				if childCID := strField(child, "conversationId"); childCID != "" {
					queue = append(queue, bfsItem{
						cid:           childCID,
						parentRem:     newRem,
						parentDepth:   newDepth,
						parentCeiling: newCeiling,
					})
				}
			}
		}

		if hasRootChange {
			if _, err := r.session.core.CommitBoundedReparentLocked(
				st,
				conversationID,
				newParentID,
				rootDepth,
				rootRem,
				rootCeiling,
				stamp,
				rootChange,
				descendantChanges,
			); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	r.session.OnIdleChange()
	return updated, nil
}

// Terminate irreversibly terminates conversationID and its entire descendant subtree,
// rejecting the root conversation (`409 cannot-close-root`), settling open delegations
// (`DOWN`) and displaced foreground focus, and releasing parent `maxOpenChildren` slots.
func (r *ConversationRegistry) Terminate(ctx context.Context, conversationID string) (*TerminateConversationResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	res, err := collaboration.ExecuteTerminate(
		ctx,
		r.session.core,
		r.session.waitGraph,
		r.session.BuildCollaborationHost(),
		conversationID,
		"",
		collaboration.TerminateOptions{},
	)
	if err != nil {
		return nil, err
	}
	r.session.OnIdleChange()
	out := TerminateConversationResult(res)
	return &out, nil
}

// ==================== Cross-Conversation Collaboration Helpers ====================

// SpawnChildConversation executes the two-phase short-lock child spawn protocol
// (`ReserveSpawn` -> unlocked `ResolveSpawn` with `WithoutCommitLock` -> atomic commit).
func (s *Session) SpawnChildConversation(
	ctx context.Context,
	callerID string,
	turnID string,
	callRef string,
	args collaboration.SpawnArgs,
) (collaboration.SpawnResult, error) {
	res, err := collaboration.ExecuteSpawn(
		ctx,
		s.core,
		s.waitGraph,
		s.BuildCollaborationHost(),
		callerID,
		turnID,
		callRef,
		args,
	)
	if err == nil {
		s.OnIdleChange()
	}
	return res, err
}

// DelegateTaskToConversation executes a formal `1 delegation = 1 dedicated Turn` delegation.
func (s *Session) DelegateTaskToConversation(
	ctx context.Context,
	callerID string,
	callerTurnID string,
	callRef string,
	args collaboration.DelegateArgs,
) (collaboration.DelegateResult, error) {
	res, err := collaboration.ExecuteDelegate(
		ctx,
		s.core,
		s.waitGraph,
		s.BuildCollaborationHost(),
		callerID,
		callerTurnID,
		callRef,
		args,
	)
	if err == nil {
		s.OnIdleChange()
	}
	return res, err
}

// WakePeerConversation wakes or notifies targetID outside SessionCore.mu after durable inbox
// or delegation state changes, strictly honoring `mode`:
//   - `if_active` / `notify`: NEVER wakes an idle target; notifies boundary if active without ask_user.
//   - `always` / `auto-wake`: starts a fresh turn on an idle target (unless pending ask_user),
//     or notifies boundary on an active target (unless pending ask_user). NEVER wakes `paused` or `closed`.
func (s *Session) WakePeerConversation(targetID string, mode collaboration.WakeMode) bool {
	if targetID == "" {
		return false
	}
	var (
		launch       func()
		shouldNotify bool
		woke         bool
	)
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		conv := st.GetConversation(targetID)
		if conv == nil || st.IsConvRecordClosedOrClosing(targetID, conv) {
			return nil
		}
		lc := records.ConversationLifecycle(strField(conv, "lifecycle"))
		if lc == records.LifecycleClosed || lc == records.LifecyclePaused {
			return nil
		}
		ws := st.Journal.WorkingSet()
		if collaboration.HasPendingAskUser(ws, targetID) {
			return nil
		}

		drv := s.DriverFor(targetID)
		driverRunning := drv.IsRunning() || st.IsDriverActive(targetID)

		if lc == records.LifecycleIdle && !driverRunning {
			if mode == collaboration.WakeModeIfActive || mode == collaboration.WakeModeNotify {
				return nil
			}
			if !st.Compatible {
				return nil
			}
			drainRes, dErr := drv.DrainFollowUpsLocked(st)
			if dErr != nil {
				return dErr
			}
			launch = drainRes.Launch
			woke = launch != nil
			return nil
		}

		if driverRunning {
			shouldNotify = true
			woke = true
		}
		return nil
	})
	if err != nil {
		return false
	}
	if launch != nil {
		launch()
	} else if shouldNotify {
		if d := s.DriverIfExists(targetID); d != nil {
			d.NotifyBoundary()
		}
	}
	return woke
}
