package session

import (
	"context"
	"slices"

	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/execution"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/surface"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

// ResumeResult summarizes one resumed paused conversation (`paused -> active`, Status: "resumed")
// or one idle conversation with queued directives / wakeable inbox scheduled for draining
// (Status: "draining").
type ResumeResult struct {
	ConversationID string `json:"conversationId"`
	Status         string `json:"status"` // "resumed" | "draining"
	TurnID         string `json:"turnId,omitempty"`
	RequestID      string `json:"requestId,omitempty"`
	Lifecycle      string `json:"lifecycle"` // "active" | "idle"
}

// ToMap converts ResumeResult into its canonical JSON map representation.
func (r ResumeResult) ToMap() map[string]any {
	out := map[string]any{
		"conversationId": r.ConversationID,
		"status":         r.Status,
		"lifecycle":      r.Lifecycle,
	}
	if r.TurnID != "" {
		out["turnId"] = r.TurnID
	}
	if r.RequestID != "" {
		out["requestId"] = r.RequestID
	}
	return out
}

func hasIdleDrainableWorkLocked(ws map[string]any, cid string) bool {
	if len(collaboration.LoadQueuedPendingDirectives(ws, cid)) > 0 {
		return true
	}
	return collaboration.HasAlwaysWakeInbox(ws, cid) && !collaboration.HasPendingAskUser(ws, cid)
}

// Resume atomically transitions conversationID (empty defaults to current foreground conversation)
// from `paused` back to `active` (preflighting its own Profile `effectiveMaxSessionTokens` quota
// strictly when `pauseReason == "quota_paused"`, `bindingFallback(PhaseExecution)`, and any paused
// unpaired HITL interactions BEFORE mutating state), or schedules draining on an `idle`
// conversation that has queued `pending-directive` records or a `wake == "always"` inbox item
// (without a pending `ask_user`).
func (s *Session) Resume(ctx context.Context, conversationID string) (*ResumeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		var (
			waitDrv  *execution.ConversationTurnDriver
			launch   func()
			drainCID string
			result   *ResumeResult
		)

		err := s.core.WithState(ctx, func(st *host.SessionState) error {
			if err := s.core.EnsureCompatibleLocked(st); err != nil {
				return err
			}
			cid := s.resolveConversationIDLocked(st, conversationID)
			conv := st.GetConversation(cid)
			if conv == nil {
				return errors.NewService("conversation-not-found", 404, "", map[string]any{
					"conversationId": cid,
				})
			}
			if st.IsConvRecordClosedOrClosing(cid, conv) {
				return errors.NewService("conversation-closed", 409, "", map[string]any{
					"conversationId": cid,
				})
			}
			lc := records.ConversationLifecycle(strField(conv, "lifecycle"))
			if lc != records.LifecyclePaused && lc != records.LifecycleIdle {
				return errors.NewService("not-paused", 409, "", map[string]any{
					"conversationId": cid,
					"lifecycle":      string(lc),
				})
			}

			// Await any finishing post-pause/post-turn unwind on a non-active driver outside the lock
			// (strictly NEVER awaits an `active` driver).
			if drv := s.DriverIfExists(cid); (drv != nil && drv.IsRunning()) || st.IsDriverActive(cid) {
				waitDrv = s.DriverFor(cid)
				return nil
			}

			if lc == records.LifecycleIdle {
				if hasIdleDrainableWorkLocked(st.Journal.WorkingSet(), cid) {
					drainCID = cid
					result = &ResumeResult{
						ConversationID: cid,
						Status:         "draining",
						Lifecycle:      string(records.LifecycleIdle),
					}
					return nil
				}
				return errors.NewService("not-paused", 409, "", map[string]any{
					"conversationId": cid,
					"lifecycle":      string(lc),
				})
			}

			drv := s.DriverFor(cid)
			profile, err := s.core.GetProfileLocked(st, strField(conv, "profileKey"))
			if err != nil {
				return err
			}

			// Preflight own Profile effectiveMaxSessionTokens quota ONLY when paused by quota.
			if strField(conv, "pauseReason") == string(records.PauseReasonQuotaPaused) {
				reached, confirmed, limit, qErr := execution.CheckSessionTokenQuotaLocked(st, profile)
				if qErr != nil {
					return qErr
				}
				if reached && limit != nil {
					return execution.SessionTokenQuotaError(confirmed, *limit)
				}
			}

			// Preflight live bindingFallback(PhaseExecution).
			resolved, fbErr := surface.ResolveBindingWithFallback(
				st.Surface,
				st.BindingFallback,
				surface.PhaseExecution,
				st.SessionID,
				cid,
				profile,
				mapField(conv, "activeBinding"),
			)
			if fbErr != nil {
				return fbErr
			}
			nextBinding := cloneMap(mapField(conv, "activeBinding"))
			if resolved.UpdatedActiveBinding != nil {
				nextBinding = resolved.UpdatedActiveBinding
			}
			if resolved.FallbackReason != nil {
				st.EnsureMapsInitialized()
				st.PendingBindingFallbackReasons[cid] = string(*resolved.FallbackReason)
			}

			outcome, cErr := drv.CommitPausedResumeLocked(st, execution.ResumeOptions{
				NextBinding: nextBinding,
			})
			if cErr != nil {
				if resolved.FallbackReason != nil {
					delete(st.PendingBindingFallbackReasons, cid)
				}
				return cErr
			}

			launch = outcome.Launch
			result = &ResumeResult{
				ConversationID: cid,
				Status:         "resumed",
				TurnID:         outcome.TurnID,
				RequestID:      outcome.RequestID,
				Lifecycle:      string(outcome.Lifecycle),
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if waitDrv != nil {
			if wErr := waitDrv.WaitUntilStopped(ctx); wErr != nil {
				return nil, wErr
			}
			continue
		}
		if launch != nil {
			launch()
		}
		if drainCID != "" {
			s.SchedulePostTurnDrain(drainCID)
		}
		s.OnIdleChange()
		return result, nil
	}
}

// ResumeAll acquires SessionCore's commit lock ONCE and atomically resumes EVERY paused and
// drainable idle non-closed conversation in strict ASCII ascending order of `conversationId`:
//   - Phase 1 (All-or-Nothing Preflight — ZERO mutations): verifies compatibility, checks every
//     `quota_paused` conversation's own Profile `effectiveMaxSessionTokens` quota,
//     `bindingFallback(PhaseExecution)`, and unpaired HITL plan. If ANY paused conversation fails
//     preflight, returns that error with ZERO conversations mutated or drained!
//   - Phase 2 (Commit & Launch/Drain): commits all paused resumptions under the same single lock,
//     collects drainable idle conversations, then starts every driver and schedules idle drains
//     strictly OUTSIDE the lock.
func (s *Session) ResumeAll(ctx context.Context) ([]ResumeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	type resumeTarget struct {
		cid      string
		isPaused bool
	}

	type preflightEntry struct {
		cid            string
		drv            *execution.ConversationTurnDriver
		nextBinding    map[string]any
		fallbackReason *surface.BindingFallbackReason
	}

	for {
		var (
			waitDrivers []*execution.ConversationTurnDriver
			launches    []func()
			drainCIDs   []string
			results     []ResumeResult
		)

		err := s.core.WithState(ctx, func(st *host.SessionState) error {
			if err := s.core.EnsureCompatibleLocked(st); err != nil {
				return err
			}

			// Collect all paused and drainable idle non-closed/non-closing conversations in strict ASCII order.
			ws := st.Journal.WorkingSet()
			sortedCIDs := sortedConversationIDs(ws)
			slices.Sort(sortedCIDs)

			var targets []resumeTarget
			for _, cid := range sortedCIDs {
				conv := st.GetConversation(cid)
				if conv == nil || st.IsConvRecordClosedOrClosing(cid, conv) {
					continue
				}
				lc := records.ConversationLifecycle(strField(conv, "lifecycle"))
				switch lc {
				case records.LifecyclePaused:
					if drv := s.DriverIfExists(cid); (drv != nil && drv.IsRunning()) || st.IsDriverActive(cid) {
						waitDrivers = append(waitDrivers, s.DriverFor(cid))
					}
					targets = append(targets, resumeTarget{cid: cid, isPaused: true})
				case records.LifecycleIdle:
					if hasIdleDrainableWorkLocked(ws, cid) {
						if drv := s.DriverIfExists(cid); (drv != nil && drv.IsRunning()) || st.IsDriverActive(cid) {
							waitDrivers = append(waitDrivers, s.DriverFor(cid))
						}
						targets = append(targets, resumeTarget{cid: cid, isPaused: false})
					}
				}
			}

			if len(waitDrivers) > 0 {
				return nil
			}
			if len(targets) == 0 {
				results = []ResumeResult{}
				return nil
			}

			// PHASE 1: Whole-batch ALL-OR-NOTHING preflight for ALL paused targets before mutating ANY!
			stamp := util.NowISO()
			pausedPlans := make(map[string]preflightEntry)
			for _, target := range targets {
				if !target.isPaused {
					continue
				}
				cid := target.cid
				conv := st.GetConversation(cid)
				profile, pErr := s.core.GetProfileLocked(st, strField(conv, "profileKey"))
				if pErr != nil {
					return pErr
				}

				// 1. Conversation's OWN Profile effectiveMaxSessionTokens quota check ONLY when pauseReason == "quota_paused".
				if strField(conv, "pauseReason") == string(records.PauseReasonQuotaPaused) {
					reached, confirmed, limit, qErr := execution.CheckSessionTokenQuotaLocked(st, profile)
					if qErr != nil {
						return qErr
					}
					if reached && limit != nil {
						return execution.SessionTokenQuotaError(confirmed, *limit)
					}
				}

				// 2. Live bindingFallback(PhaseExecution) preflight.
				resolved, fbErr := surface.ResolveBindingWithFallback(
					st.Surface,
					st.BindingFallback,
					surface.PhaseExecution,
					st.SessionID,
					cid,
					profile,
					mapField(conv, "activeBinding"),
				)
				if fbErr != nil {
					return fbErr
				}

				// 3. Unpaired HITL plan preflight (pure read-only computation, zero journal writes).
				if _, hitlErr := execution.PreparePausedUnpairedHitlForResumeLocked(st, cid, false, stamp); hitlErr != nil {
					return hitlErr
				}

				nextBinding := cloneMap(mapField(conv, "activeBinding"))
				if resolved.UpdatedActiveBinding != nil {
					nextBinding = resolved.UpdatedActiveBinding
				}
				pausedPlans[cid] = preflightEntry{
					cid:            cid,
					drv:            s.DriverFor(cid),
					nextBinding:    nextBinding,
					fallbackReason: resolved.FallbackReason,
				}
			}

			// PHASE 2: Commit every preflighted paused conversation and collect drainable idle targets
			// under this SAME single lock in strict ASCII ascending order!
			results = make([]ResumeResult, 0, len(targets))
			launches = make([]func(), 0, len(pausedPlans))
			for _, target := range targets {
				if !target.isPaused {
					results = append(results, ResumeResult{
						ConversationID: target.cid,
						Status:         "draining",
						Lifecycle:      string(records.LifecycleIdle),
					})
					drainCIDs = append(drainCIDs, target.cid)
					continue
				}
				entry := pausedPlans[target.cid]
				if entry.fallbackReason != nil {
					st.EnsureMapsInitialized()
					st.PendingBindingFallbackReasons[entry.cid] = string(*entry.fallbackReason)
				}
				outcome, cErr := entry.drv.CommitPausedResumeLocked(st, execution.ResumeOptions{
					NextBinding: entry.nextBinding,
				})
				if cErr != nil {
					if entry.fallbackReason != nil {
						delete(st.PendingBindingFallbackReasons, entry.cid)
					}
					return cErr
				}
				results = append(results, ResumeResult{
					ConversationID: entry.cid,
					Status:         "resumed",
					TurnID:         outcome.TurnID,
					RequestID:      outcome.RequestID,
					Lifecycle:      string(outcome.Lifecycle),
				})
				if outcome.Launch != nil {
					launches = append(launches, outcome.Launch)
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if len(waitDrivers) > 0 {
			for _, d := range waitDrivers {
				if wErr := d.WaitUntilStopped(ctx); wErr != nil {
					return nil, wErr
				}
			}
			continue
		}

		for _, lfn := range launches {
			lfn()
		}
		for _, cid := range drainCIDs {
			s.SchedulePostTurnDrain(cid)
		}
		if len(launches) > 0 || len(drainCIDs) > 0 {
			s.OnIdleChange()
		}
		return results, nil
	}
}
