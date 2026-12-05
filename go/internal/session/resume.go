package session

import (
	"context"
	"slices"

	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/execution"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/surface"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

// ResumeResult summarizes one resumed paused conversation (`paused -> active`).
type ResumeResult struct {
	ConversationID string `json:"conversationId"`
	TurnID         string `json:"turnId"`
	RequestID      string `json:"requestId"`
	Lifecycle      string `json:"lifecycle"` // "active"
}

// ToMap converts ResumeResult into its canonical JSON map representation.
func (r ResumeResult) ToMap() map[string]any {
	return map[string]any{
		"conversationId": r.ConversationID,
		"turnId":         r.TurnID,
		"requestId":      r.RequestID,
		"lifecycle":      r.Lifecycle,
	}
}

// Resume atomically transitions conversationID (empty defaults to current foreground conversation)
// from `paused` back to `active`, preflighting its own Profile `effectiveMaxSessionTokens` quota,
// `bindingFallback(PhaseExecution)`, and any paused unpaired HITL interactions BEFORE mutating state.
func (s *Session) Resume(ctx context.Context, conversationID string) (*ResumeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		var (
			waitDrv *execution.ConversationTurnDriver
			launch  func()
			result  *ResumeResult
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
			if lc != records.LifecyclePaused {
				return errors.NewService("not-paused", 409, "", map[string]any{
					"conversationId": cid,
					"lifecycle":      string(lc),
				})
			}

			drv := s.DriverFor(cid)
			if drv.IsRunning() || st.IsDriverActive(cid) {
				waitDrv = drv
				return nil
			}

			profile, err := s.core.GetProfileLocked(st, strField(conv, "profileKey"))
			if err != nil {
				return err
			}

			// Preflight own Profile effectiveMaxSessionTokens quota.
			reached, confirmed, limit, qErr := execution.CheckSessionTokenQuotaLocked(st, profile)
			if qErr != nil {
				return qErr
			}
			if reached && limit != nil {
				return execution.SessionTokenQuotaError(confirmed, *limit)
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
				return cErr
			}

			launch = outcome.Launch
			result = &ResumeResult{
				ConversationID: cid,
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
		s.OnIdleChange()
		return result, nil
	}
}

// ResumeAll acquires SessionCore's commit lock ONCE and atomically resumes EVERY paused
// non-closed conversation in strict ASCII ascending order of `conversationId`:
//   - Phase 1 (All-or-Nothing Preflight — ZERO mutations): verifies compatibility, checks every
//     paused conversation's own Profile `effectiveMaxSessionTokens` quota, `bindingFallback(PhaseExecution)`,
//     and unpaired HITL plan. If ANY conversation fails preflight, returns that error with ZERO
//     conversations mutated!
//   - Phase 2 (Commit & Launch): commits all resumed transitions under the same single lock,
//     reserving all driver slots synchronously, then starts every driver strictly OUTSIDE the lock.
func (s *Session) ResumeAll(ctx context.Context) ([]ResumeResult, error) {
	if ctx == nil {
		ctx = context.Background()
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
			results     []ResumeResult
		)

		err := s.core.WithState(ctx, func(st *host.SessionState) error {
			if err := s.core.EnsureCompatibleLocked(st); err != nil {
				return err
			}

			// Collect all paused non-closed/non-closing conversations sorted in strict ASCII ascending order.
			ws := st.Journal.WorkingSet()
			var pausedCIDs []string
			for _, cid := range sortedConversationIDs(ws) {
				conv := st.GetConversation(cid)
				if conv == nil || st.IsConvRecordClosedOrClosing(cid, conv) {
					continue
				}
				if records.ConversationLifecycle(strField(conv, "lifecycle")) == records.LifecyclePaused {
					pausedCIDs = append(pausedCIDs, cid)
				}
			}
			slices.Sort(pausedCIDs)

			if len(pausedCIDs) == 0 {
				results = []ResumeResult{}
				return nil
			}

			// If any paused conversation's prior driver is still finishing unwind, await unlocked first.
			for _, cid := range pausedCIDs {
				drv := s.DriverFor(cid)
				if drv.IsRunning() || st.IsDriverActive(cid) {
					waitDrivers = append(waitDrivers, drv)
				}
			}
			if len(waitDrivers) > 0 {
				return nil
			}

			// PHASE 1: Whole-batch ALL-OR-NOTHING preflight before mutating ANY conversation!
			stamp := util.NowISO()
			plan := make([]preflightEntry, 0, len(pausedCIDs))
			for _, cid := range pausedCIDs {
				conv := st.GetConversation(cid)
				profile, pErr := s.core.GetProfileLocked(st, strField(conv, "profileKey"))
				if pErr != nil {
					return pErr
				}

				// 1. Conversation's OWN Profile effectiveMaxSessionTokens quota check.
				reached, confirmed, limit, qErr := execution.CheckSessionTokenQuotaLocked(st, profile)
				if qErr != nil {
					return qErr
				}
				if reached && limit != nil {
					return execution.SessionTokenQuotaError(confirmed, *limit)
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
				plan = append(plan, preflightEntry{
					cid:            cid,
					drv:            s.DriverFor(cid),
					nextBinding:    nextBinding,
					fallbackReason: resolved.FallbackReason,
				})
			}

			// PHASE 2: Commit every preflighted conversation under this SAME single lock!
			results = make([]ResumeResult, 0, len(plan))
			launches = make([]func(), 0, len(plan))
			for _, entry := range plan {
				if entry.fallbackReason != nil {
					st.EnsureMapsInitialized()
					st.PendingBindingFallbackReasons[entry.cid] = string(*entry.fallbackReason)
				}
				outcome, cErr := entry.drv.CommitPausedResumeLocked(st, execution.ResumeOptions{
					NextBinding: entry.nextBinding,
				})
				if cErr != nil {
					return cErr
				}
				results = append(results, ResumeResult{
					ConversationID: entry.cid,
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
		s.OnIdleChange()
		return results, nil
	}
}
