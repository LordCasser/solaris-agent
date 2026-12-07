package execution

import (
	"context"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/collaboration"
	rtcontext "github.com/LordCasser/solaris-agent/go/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/interaction"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/taskboard"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/internal/storage"
	"github.com/LordCasser/solaris-agent/go/internal/surface"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

// ==================== Built-in Tool Admission & Execution (All 17 Builtins) ====================

// admitSubmitTurnOutput admits Lane 5 ExclusiveTerminal `submit_turn_output`.
func (d *ConversationTurnDriver) admitSubmitTurnOutput(bctx *batchDispatchContext, entry BatchEntry) {
	bctx.markNonAck(entry.CallRef)
	closeDone := bctx.trackCall()

	bctx.scheduled = append(bctx.scheduled, scheduler.ScheduledCall{
		CallRef: entry.CallRef,
		Lane:    scheduler.LaneExclusive,
		Start: func(callCtx context.Context) {
			defer closeDone()
			defer bctx.unmarkNonAck(entry.CallRef)

			if callCtx.Err() != nil || isClosed(bctx.batchAbortCh) || d.isCancelled() {
				if !d.isCancelled() {
					bounded := tools.BoundedErrorReceiptAndRecord("cancelled", "Tool call cancelled before execution started.", nil, definitions.ErrorContentMaxBytes)
					_ = bctx.commitTerminal(entry, CallTerminalUpdate{
						Status:          CallStatusNotExecuted,
						Content:         bounded.Content,
						IsError:         true,
						Error:           bounded.Error,
						DispatchStarted: boolPtr(false),
					})
				}
				return
			}

			// If earlier scheduled tools settled while submit_turn_output waited, let the model review them first.
			if bctx.schedulingEnabled {
				hasLate := false
				_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
					hasLate = len(rtcontext.CollectUndeliveredLateSettled(st.Journal.WorkingSet(), d.cid, bctx.turnID)) > 0
					return nil
				})
				if hasLate {
					msg := "Earlier scheduled tool calls have now settled; review their results before submitting final output."
					bounded := tools.BoundedErrorReceiptAndRecord("pending-tool-results", msg, nil, definitions.ErrorContentMaxBytes)
					_ = bctx.commitTerminal(entry, CallTerminalUpdate{
						Status:          CallStatusFailed,
						Content:         bounded.Content,
						IsError:         true,
						Error:           bounded.Error,
						DispatchStarted: boolPtr(true),
					})
					return
				}
			}

			policy := bctx.profile.Completion
			if policy.Mode != definitions.CompletionModeStrict && policy.Mode != definitions.CompletionModeCollaborative {
				bounded := tools.BoundedErrorReceiptAndRecord("invalid-tool", "submit_turn_output is not enabled on this profile.", nil, definitions.ErrorContentMaxBytes)
				_ = bctx.commitTerminal(entry, CallTerminalUpdate{
					Status:          CallStatusFailed,
					Content:         bounded.Content,
					IsError:         true,
					Error:           bounded.Error,
					DispatchStarted: boolPtr(false),
				})
				return
			}

			var (
				valCtx       definitions.TurnValidationContext
				artifactsDir string
			)
			_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
				artifactsDir = st.ArtifactsDir
				conv := st.GetConversation(d.cid)
				var parentPtr *string
				if pid := strField(conv, "parentId"); pid != "" {
					parentPtr = &pid
				}
				depth, _ := u64Field(conv, "depth")
				valCtx = definitions.TurnValidationContext{
					SessionID:            st.SessionID,
					ConversationID:       d.cid,
					ParentConversationID: parentPtr,
					Depth:                uint32(depth),
					ProfileKey:           strField(conv, "profileKey"),
					ConversationMetadata: cloneMap(mapField(conv, "metadata")),
					TurnID:               bctx.turnID,
					CallRef:              entry.CallRef,
				}
				return nil
			})

			evalCtx, evalCancel := d.deriveCallContext(callCtx, bctx.batchAbortCh)
			eval := tools.EvaluateTurnOutput(evalCtx, bctx.profile, entry.RawArguments, valCtx, bctx.limits.ToolExecutionTimeoutMS)
			evalCancel()

			if callCtx.Err() != nil || isClosed(bctx.batchAbortCh) || d.isCancelled() {
				if !d.isCancelled() {
					bounded := tools.BoundedErrorReceiptAndRecord("cancelled", "submit_turn_output cancelled during evaluation.", nil, definitions.ErrorContentMaxBytes)
					_ = bctx.commitTerminal(entry, CallTerminalUpdate{
						Status:          CallStatusFailed,
						Content:         bounded.Content,
						IsError:         true,
						Error:           bounded.Error,
						DispatchStarted: boolPtr(true),
					})
				}
				return
			}

			if eval.Accepted {
				// Bound/offload contract Evidence via StoreEvidence so large contracts never trigger 413 record-too-large!
				ev, evErr := tools.StoreEvidence(artifactsDir, d.core.SessionID(), entry.CallRef, eval.Output)
				if evErr != nil {
					code := "tool-error"
					if se, ok := errors.AsServiceError(evErr); ok && se.Code != "" {
						code = se.Code
					}
					bounded := tools.BoundedErrorReceiptAndRecord(code, "Failed to store submit_turn_output evidence.", nil, definitions.ErrorContentMaxBytes)
					_ = bctx.commitTerminal(entry, CallTerminalUpdate{
						Status:          CallStatusFailed,
						Content:         bounded.Content,
						IsError:         true,
						Error:           bounded.Error,
						DispatchStarted: boolPtr(true),
					})
					return
				}
				if cErr := bctx.commitTerminal(entry, CallTerminalUpdate{
					Status:          CallStatusSucceeded,
					Content:         eval.ReceiptContent,
					IsError:         false,
					Evidence:        &ev,
					DispatchStarted: boolPtr(true),
				}); cErr == nil {
					d.mu.Lock()
					d.hasAcceptedContract = true
					d.acceptedContractOutput = util.DeepCloneJSON(eval.Output)
					d.mu.Unlock()
				}
				return
			}
			bounded := tools.BoundedErrorReceiptAndRecord(eval.Code, eval.Feedback, nil, definitions.ErrorContentMaxBytes)
			_ = bctx.commitTerminal(entry, CallTerminalUpdate{
				Status:          CallStatusFailed,
				Content:         eval.ReceiptContent,
				IsError:         true,
				Error:           bounded.Error,
				DispatchStarted: boolPtr(true),
			})
		},
		OnNotExecuted: bctx.makeOnNotExecuted(entry, nil, closeDone, nil),
	})
}

// admitAskUser admits Lane 2 SuspendWait `ask_user`.
func (d *ConversationTurnDriver) admitAskUser(bctx *batchDispatchContext, entry BatchEntry, rawParsed any) {
	allowAsk := false
	_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
		if conv := st.GetConversation(d.cid); conv != nil {
			allowAsk = boolField(mapField(conv, "activeBinding"), "allowAskUser")
		}
		return nil
	})
	if !allowAsk {
		bctx.failImmediately(entry, "ask-user-not-allowed", "ask_user is disabled on this conversation.", nil)
		return
	}

	rawObj, ok := rawParsed.(map[string]any)
	if !ok {
		bctx.failImmediately(entry, "invalid-arguments", "Invalid ask_user arguments.", nil)
		return
	}
	askArgs, err := interaction.ParseAskUserArguments(rawObj)
	if err != nil {
		bctx.failImmediately(entry, "invalid-arguments", "Invalid ask_user arguments.", nil)
		return
	}

	bctx.markNonAck(entry.CallRef)
	closeDone := bctx.trackCall()

	bctx.scheduled = append(bctx.scheduled, scheduler.ScheduledCall{
		CallRef: entry.CallRef,
		Lane:    scheduler.LaneSuspend,
		Start: func(callCtx context.Context) {
			defer closeDone()
			defer bctx.unmarkNonAck(entry.CallRef)

			releaseWait := bctx.schedTurn.BeginWait()
			defer releaseWait()
			exitSuspend := d.enterSuspendPhase()
			defer exitSuspend()
			hitlGuard := d.quotaTracker.EnterHitlWait()
			defer hitlGuard.Release()

			if callCtx.Err() != nil || isClosed(bctx.batchAbortCh) || d.isCancelled() {
				if !d.isCancelled() {
					bctx.commitTerminal(entry, CallTerminalUpdate{
						Status:          CallStatusNotExecuted,
						Content:         tools.ErrorContent("cancelled", "ask_user cancelled before start.", nil),
						IsError:         true,
						HasPrepared:     true,
						Prepared:        askArgs,
						Error:           map[string]any{"code": "cancelled"},
						DispatchStarted: boolPtr(false),
					})
				}
				return
			}

			var (
				timeoutMS       *uint64
				timeoutBehavior = records.InteractionTimeoutReturnNotice
			)
			if askArgs.TimeoutMS != nil {
				v := *askArgs.TimeoutMS
				timeoutMS = &v
			} else if bctx.profile.HumanInteraction != nil && bctx.profile.HumanInteraction.AskTimeoutMS != nil {
				v := *bctx.profile.HumanInteraction.AskTimeoutMS
				timeoutMS = &v
			}
			if bctx.profile.HumanInteraction != nil && bctx.profile.HumanInteraction.OnAskTimeout != "" {
				timeoutBehavior = records.InteractionTimeoutBehavior(bctx.profile.HumanInteraction.OnAskTimeout)
			}

			interRec, openErr := d.host.Interactions().OpenPending(callCtx, interaction.OpenInteractionRequest{
				ConversationID:  d.cid,
				TurnID:          bctx.turnID,
				CallRef:         entry.CallRef,
				Kind:            records.InteractionKindAskUser,
				Payload:         askArgs.ToPayload(),
				Profile:         bctx.profile,
				TimeoutMS:       timeoutMS,
				TimeoutBehavior: timeoutBehavior,
				BuildExtraChanges: func(interactionID string, st *host.SessionState) ([]storage.Change, error) {
					if st.IsConversationClosedOrClosing(d.cid) {
						return nil, errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": d.cid})
					}
					prepRef, pErr := tools.PersistPreparedArguments(st.ArtifactsDir, askArgs)
					if pErr != nil {
						return nil, pErr
					}
					rawExisting, _ := st.Journal.GetRecord(tools.CallKey(entry.CallRef))
					existing := asMap(rawExisting)
					createdAt := strField(existing, "createdAt")
					if createdAt == "" {
						createdAt = util.NowISO()
					}
					replay := strField(existing, "replay")
					if replay == "" {
						replay = tools.ReplayForTool(entry.Def)
					}
					callRec := map[string]any{
						"callRef":         entry.CallRef,
						"callId":          entry.CallID,
						"conversationId":  d.cid,
						"name":            entry.Name,
						"rawArguments":    entry.PersistedRawArguments,
						"prepared":        prepRef,
						"status":          string(CallStatusRunning),
						"replay":          replay,
						"dispatchStarted": true,
						"interactionId":   interactionID,
						"turnId":          bctx.turnID,
						"requestId":       bctx.requestID,
						"createdAt":       createdAt,
					}
					if bctx.schedulingEnabled {
						sched := cloneMap(mapField(existing, "schedule"))
						if sched == nil {
							sched = map[string]any{"batchRef": bctx.responseRef, "callId": entry.CallID}
						}
						callRec["schedule"] = sched
					}
					return []storage.Change{tools.CallChange(callRec)}, nil
				},
			})
			if openErr != nil {
				if errors.IsCode(openErr, "conversation-closed") || errors.IsCode(openErr, "session-closed") {
					return
				}
				code := "tool-error"
				if se, ok := errors.AsServiceError(openErr); ok && se.Code != "" {
					code = se.Code
				}
				bctx.commitTerminal(entry, CallTerminalUpdate{
					Status:          CallStatusFailed,
					Content:         tools.ErrorContent(code, "Failed to create ask_user interaction.", nil),
					IsError:         true,
					HasPrepared:     true,
					Prepared:        askArgs,
					Error:           map[string]any{"code": code},
					DispatchStarted: boolPtr(false),
				})
				return
			}

			iid := interRec.InteractionID
			settled := d.awaitAskUserOrInterrupt(callCtx, iid, bctx.batchAbortCh)
			if settled == nil {
				// Atomically cancel pending OR read authoritative already-settled record so a concurrent
				// 200 OK human resolve is NEVER overwritten as cancelled!
				settled, _ = d.host.Interactions().CancelOne(iid, "interrupted")
			}

			if d.isCancelled() {
				return
			}
			if settled == nil || settled.Status == records.InteractionStatusCancelled {
				bctx.commitTerminal(entry, CallTerminalUpdate{
					Status:          CallStatusFailed,
					Content:         tools.ErrorContent("cancelled", "ask_user interaction was cancelled.", nil),
					IsError:         true,
					HasPrepared:     true,
					Prepared:        askArgs,
					Error:           map[string]any{"code": "cancelled"},
					InteractionID:   iid,
					DispatchStarted: boolPtr(true),
				})
				return
			}

			formatted, fErr := interaction.FormatAskUserOutcome(settled, timeoutBehavior)
			upd := CallTerminalUpdate{
				Status:          CallStatusSucceeded,
				Content:         formatted.Content,
				IsError:         formatted.IsError,
				HasPrepared:     true,
				Prepared:        askArgs,
				InteractionID:   iid,
				DispatchStarted: boolPtr(true),
			}
			if formatted.IsError {
				upd.Status = CallStatusFailed
				if len(formatted.ErrorObj) > 0 {
					upd.Error = cloneMap(formatted.ErrorObj)
				} else {
					code := "ask-user-timed-out"
					if se, ok := errors.AsServiceError(fErr); ok && se.Code != "" {
						code = se.Code
					}
					upd.Error = map[string]any{"code": code}
				}
			} else if fErr != nil {
				upd.Status = CallStatusFailed
				upd.IsError = true
				upd.Content = tools.ErrorContent("tool-error", fErr.Error(), nil)
				upd.Error = map[string]any{"code": "tool-error"}
			} else if formatted.Value != nil {
				upd.Evidence = &records.CallEvidence{Value: util.DeepCloneJSON(formatted.Value)}
			}
			_ = bctx.commitTerminal(entry, upd)
		},
		OnNotExecuted: bctx.makeOnNotExecuted(entry, askArgs, closeDone, nil),
	})
}

// admitCollaborationTool admits all 8 `conversation_*` collaboration built-in tools cleanly
// delegating to package collaboration executors.
func (d *ConversationTurnDriver) admitCollaborationTool(bctx *batchDispatchContext, entry BatchEntry, rawParsed any) {
	callerCanSpawn := d.computeCallerCanSpawn(bctx.profile)
	failCollab := func(err error) {
		out := tools.CollaborationErrorReceiptFromError(err, entry.Name, callerCanSpawn)
		bctx.commitTerminal(entry, CallTerminalUpdate{
			Status:          CallStatusFailed,
			Content:         out.Content,
			IsError:         true,
			Error:           out.Error,
			DispatchStarted: boolPtr(false),
		})
	}

	// Special lane handling for `conversation_observe` (wait=false -> Builtin; wait=true -> SuspendWait + WaitGraph).
	if entry.Name == "conversation_observe" {
		obsArgs, err := collaboration.ParseObserveArgs(rawParsed)
		if err != nil {
			failCollab(err)
			return
		}
		if !obsArgs.Wait {
			bctx.markNonAck(entry.CallRef)
			closeDone := bctx.trackCall()
			bctx.scheduled = append(bctx.scheduled, scheduler.ScheduledCall{
				CallRef: entry.CallRef,
				Lane:    scheduler.LaneBuiltin,
				Start: func(callCtx context.Context) {
					defer closeDone()
					defer bctx.unmarkNonAck(entry.CallRef)
					if callCtx.Err() != nil || isClosed(bctx.batchAbortCh) || d.isCancelled() {
						if !d.isCancelled() {
							bounded := tools.BoundedErrorReceiptAndRecord("cancelled", "Cancelled before execution.", nil, definitions.ErrorContentMaxBytes)
							_ = bctx.commitTerminal(entry, CallTerminalUpdate{
								Status:          CallStatusNotExecuted,
								Content:         bounded.Content,
								IsError:         true,
								HasPrepared:     true,
								Prepared:        obsArgs,
								Error:           bounded.Error,
								DispatchStarted: boolPtr(false),
							})
						}
						return
					}
					res, runErr := collaboration.ExecuteObserve(callCtx, d.core, d.host.WaitGraph(), collaboration.ObserveOptions{
						CallerID:            d.cid,
						CallerTurnID:        bctx.turnID,
						HasExternalBoundary: func() bool { return d.hasInterruptiveBoundary() },
						BoundaryNotifyCh:    func() <-chan struct{} { return d.boundaryWaitCh() },
						DeferObservedCommit: true,
					}, obsArgs)
					if d.isCancelled() {
						return
					}
					if runErr != nil {
						out := tools.CollaborationErrorReceiptFromError(runErr, entry.Name, callerCanSpawn)
						_ = bctx.commitTerminal(entry, CallTerminalUpdate{
							Status:          CallStatusFailed,
							Content:         out.Content,
							IsError:         true,
							HasPrepared:     true,
							Prepared:        obsArgs,
							Error:           out.Error,
							DispatchStarted: boolPtr(true),
						})
						return
					}
					if len(res.ObservedChanges) > 0 &&
						res.Reason != collaboration.ObserveReasonTimeout &&
						res.Reason != collaboration.ObserveReasonBoundary &&
						res.Reason != "cancelled" {
						bctx.recordObservedChanges(res.ObservedChanges)
					}
					rawJSON, _ := util.MarshalNoEscape(res)
					_ = bctx.commitTerminal(entry, CallTerminalUpdate{
						Status:          CallStatusSucceeded,
						Content:         string(rawJSON),
						IsError:         false,
						HasPrepared:     true,
						Prepared:        obsArgs,
						Evidence:        &records.CallEvidence{Value: structToMap(res)},
						DispatchStarted: boolPtr(true),
					})
				},
				OnNotExecuted: bctx.makeOnNotExecuted(entry, obsArgs, closeDone, nil),
			})
			return
		}

		// Lane 2 SuspendWait: synchronously resolve targets and acquire WaitGraph observe edge at BatchAdmit.
		var (
			targetIDs []string
			missErr   error
		)
		_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
			ws := st.Journal.WorkingSet()
			targetIDs = collaboration.ResolveObserveTargets(ws, d.cid, obsArgs.ConversationIDs)
			for _, tid := range targetIDs {
				if _, ok := collaboration.SnapshotObserveItem(st, d.cid, tid); !ok {
					missErr = errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": tid})
					return nil
				}
			}
			return nil
		})
		if missErr != nil {
			failCollab(missErr)
			return
		}

		var preLease *collaboration.WaitLease
		if len(targetIDs) > 0 {
			lease, cycleErr := d.host.WaitGraph().AcquireObserve(d.cid, targetIDs)
			if cycleErr != nil {
				failCollab(cycleErr)
				return
			}
			preLease = lease
		}

		bctx.markNonAck(entry.CallRef)
		closeDone := bctx.trackCall()
		bctx.scheduled = append(bctx.scheduled, scheduler.ScheduledCall{
			CallRef: entry.CallRef,
			Lane:    scheduler.LaneSuspend,
			Start: func(callCtx context.Context) {
				defer closeDone()
				defer bctx.unmarkNonAck(entry.CallRef)
				defer func() {
					if preLease != nil {
						preLease.Release()
					}
				}()

				releaseWait := bctx.schedTurn.BeginWait()
				defer releaseWait()
				exitSuspend := d.enterSuspendPhase()
				defer exitSuspend()

				if callCtx.Err() != nil || isClosed(bctx.batchAbortCh) || d.isCancelled() {
					if !d.isCancelled() {
						bounded := tools.BoundedErrorReceiptAndRecord("cancelled", "Cancelled before execution.", nil, definitions.ErrorContentMaxBytes)
						_ = bctx.commitTerminal(entry, CallTerminalUpdate{
							Status:          CallStatusNotExecuted,
							Content:         bounded.Content,
							IsError:         true,
							HasPrepared:     true,
							Prepared:        obsArgs,
							Error:           bounded.Error,
							DispatchStarted: boolPtr(false),
						})
					}
					return
				}

				obsCtx, obsCancel := d.deriveCallContext(callCtx, bctx.batchAbortCh)
				defer obsCancel()

				// Pass preLease into ExecuteObserve (which releases it on return).
				leaseToUse := preLease
				preLease = nil
				res, runErr := collaboration.ExecuteObserve(obsCtx, d.core, d.host.WaitGraph(), collaboration.ObserveOptions{
					CallerID:            d.cid,
					CallerTurnID:        bctx.turnID,
					HasExternalBoundary: func() bool { return d.hasInterruptiveBoundary() },
					BoundaryNotifyCh:    func() <-chan struct{} { return d.boundaryWaitCh() },
					PreAcquiredLease:    leaseToUse,
					DeferObservedCommit: true,
				}, obsArgs)
				if d.isCancelled() {
					return
				}
				if runErr != nil {
					out := tools.CollaborationErrorReceiptFromError(runErr, entry.Name, callerCanSpawn)
					_ = bctx.commitTerminal(entry, CallTerminalUpdate{
						Status:          CallStatusFailed,
						Content:         out.Content,
						IsError:         true,
						HasPrepared:     true,
						Prepared:        obsArgs,
						Error:           out.Error,
						DispatchStarted: boolPtr(true),
					})
					return
				}
				if len(res.ObservedChanges) > 0 &&
					res.Reason != collaboration.ObserveReasonTimeout &&
					res.Reason != collaboration.ObserveReasonBoundary &&
					res.Reason != "cancelled" {
					bctx.recordObservedChanges(res.ObservedChanges)
				}
				rawJSON, _ := util.MarshalNoEscape(res)
				_ = bctx.commitTerminal(entry, CallTerminalUpdate{
					Status:          CallStatusSucceeded,
					Content:         string(rawJSON),
					IsError:         false,
					HasPrepared:     true,
					Prepared:        obsArgs,
					Evidence:        &records.CallEvidence{Value: structToMap(res)},
					DispatchStarted: boolPtr(true),
				})
			},
			OnNotExecuted: bctx.makeOnNotExecuted(entry, obsArgs, closeDone, func() {
				if preLease != nil {
					preLease.Release()
				}
			}),
		})
		return
	}

	// `conversation_ask` runs in Lane 3 (Read/Parallel) with synchronous WaitGraph.AcquireAsk check at BatchAdmit.
	isAsk := entry.Name == "conversation_ask"
	var (
		parsedAsk   collaboration.AskArgs
		preAskLease *collaboration.WaitLease
	)
	if isAsk {
		pa, err := collaboration.ParseAskArgs(rawParsed)
		if err != nil {
			failCollab(err)
			return
		}
		if pa.TargetID == d.cid {
			failCollab(errors.NewService("self-target-forbidden", 400, "A conversation cannot ask itself.", map[string]any{"conversationId": d.cid}))
			return
		}
		lease, cycleErr := d.host.WaitGraph().AcquireAsk(d.cid, pa.TargetID)
		if cycleErr != nil {
			failCollab(cycleErr)
			return
		}
		parsedAsk = pa
		preAskLease = lease
	} else {
		bctx.markNonAck(entry.CallRef)
	}

	lane := scheduler.LaneBuiltin
	if isAsk {
		lane = scheduler.LaneRead
	}
	closeDone := bctx.trackCall()
	bctx.scheduled = append(bctx.scheduled, scheduler.ScheduledCall{
		CallRef: entry.CallRef,
		Lane:    lane,
		Start: func(callCtx context.Context) {
			defer closeDone()
			defer bctx.unmarkNonAck(entry.CallRef)
			defer func() {
				if preAskLease != nil {
					preAskLease.Release()
				}
			}()

			if callCtx.Err() != nil || isClosed(bctx.batchAbortCh) || d.isCancelled() {
				if !d.isCancelled() {
					bctx.commitTerminal(entry, CallTerminalUpdate{
						Status:          CallStatusNotExecuted,
						Content:         tools.ErrorContent("cancelled", "Cancelled before execution.", nil),
						IsError:         true,
						HasPrepared:     true,
						Prepared:        rawParsed,
						Error:           map[string]any{"code": "cancelled"},
						DispatchStarted: boolPtr(false),
					})
				}
				return
			}

			execCtx, execCancel := d.deriveCallContext(callCtx, bctx.batchAbortCh)
			defer execCancel()
			collabHost := d.host.BuildCollaborationHost()

			var (
				val    any
				runErr error
			)
			switch entry.Name {
			case "conversation_spawn":
				args, err := collaboration.ParseSpawnArgs(rawParsed)
				if err != nil {
					runErr = err
				} else {
					val, runErr = collaboration.ExecuteSpawn(execCtx, d.core, d.host.WaitGraph(), collabHost, d.cid, bctx.turnID, entry.CallRef, args)
				}
			case "conversation_configure":
				args, err := collaboration.ParseConfigureArgs(rawParsed)
				if err != nil {
					runErr = err
				} else {
					patch := collaboration.ConfigurePatchFromArgs(args)
					val, runErr = collaboration.ExecuteConfigure(execCtx, d.core, collabHost, args.TargetID, patch, d.cid)
				}
			case "conversation_delegate":
				args, err := collaboration.ParseDelegateArgs(rawParsed)
				if err != nil {
					runErr = err
				} else {
					val, runErr = collaboration.ExecuteDelegate(execCtx, d.core, d.host.WaitGraph(), collabHost, d.cid, bctx.turnID, entry.CallRef, args)
				}
			case "conversation_send":
				args, err := collaboration.ParseSendArgs(rawParsed)
				if err != nil {
					runErr = err
				} else {
					val, runErr = collaboration.ExecuteSend(execCtx, d.core, collabHost, d.cid, entry.CallRef, args)
				}
			case "conversation_cancel":
				args, err := collaboration.ParseCancelArgs(rawParsed)
				if err != nil {
					runErr = err
				} else {
					val, runErr = collaboration.ExecuteCancel(execCtx, d.core, d.host.WaitGraph(), collabHost, args.TargetID, d.cid)
				}
			case "conversation_terminate":
				args, err := collaboration.ParseTerminateArgs(rawParsed)
				if err != nil {
					runErr = err
				} else {
					val, runErr = collaboration.ExecuteTerminate(execCtx, d.core, d.host.WaitGraph(), collabHost, args.TargetID, d.cid, collaboration.TerminateOptions{})
				}
			case "conversation_ask":
				d.addActiveToolRef(entry.CallRef)
				defer d.removeActiveToolRef(entry.CallRef)
				leaseToUse := preAskLease
				preAskLease = nil
				val, runErr = collaboration.ExecuteAsk(execCtx, d.core, d.host.WaitGraph(), d.cid, parsedAsk, leaseToUse)
			default:
				runErr = errors.NewService("unknown-tool", 400, "", map[string]any{"tool": entry.Name})
			}

			if d.isCancelled() {
				return
			}
			if runErr != nil {
				canSpawnNow := d.computeCallerCanSpawn(bctx.profile)
				out := tools.CollaborationErrorReceiptFromError(runErr, entry.Name, canSpawnNow)
				bctx.commitTerminal(entry, CallTerminalUpdate{
					Status:          CallStatusFailed,
					Content:         out.Content,
					IsError:         true,
					HasPrepared:     true,
					Prepared:        rawParsed,
					Error:           out.Error,
					DispatchStarted: boolPtr(true),
				})
				return
			}
			rawJSON, _ := util.MarshalNoEscape(val)
			bctx.commitTerminal(entry, CallTerminalUpdate{
				Status:          CallStatusSucceeded,
				Content:         string(rawJSON),
				IsError:         false,
				HasPrepared:     true,
				Prepared:        rawParsed,
				Evidence:        &records.CallEvidence{Value: structToMap(val)},
				DispatchStarted: boolPtr(true),
			})
		},
		OnNotExecuted: bctx.makeOnNotExecuted(entry, rawParsed, closeDone, func() {
			if preAskLease != nil {
				preAskLease.Release()
			}
		}),
	})
}

// admitSystemBuiltin admits the remaining 7 built-in runtime utility tools:
// `read_artifact`, `recall_context`, `search_tools`, `search_skills`, `load_skill`,
// `task_board`, and `background_task`.
func (d *ConversationTurnDriver) admitSystemBuiltin(
	bctx *batchDispatchContext,
	entry BatchEntry,
	systemRole string,
	rawParsed any,
) {
	rawObj, _ := rawParsed.(map[string]any)
	isBGWait := systemRole == "background-task" && strField(rawObj, "action") == "wait"
	isSerialBuiltin := systemRole == "read-artifact" || systemRole == "recall"

	lane := scheduler.LaneBuiltin
	if isBGWait {
		lane = scheduler.LaneSuspend
	} else if isSerialBuiltin {
		lane = scheduler.LaneExclusive
	}

	bctx.markNonAck(entry.CallRef)
	closeDone := bctx.trackCall()

	bctx.scheduled = append(bctx.scheduled, scheduler.ScheduledCall{
		CallRef: entry.CallRef,
		Lane:    lane,
		Start: func(callCtx context.Context) {
			defer closeDone()
			defer bctx.unmarkNonAck(entry.CallRef)

			if isBGWait {
				releaseWait := bctx.schedTurn.BeginWait()
				defer releaseWait()
				exitSuspend := d.enterSuspendPhase()
				defer exitSuspend()
			}

			if callCtx.Err() != nil || isClosed(bctx.batchAbortCh) || d.isCancelled() {
				if !d.isCancelled() {
					bctx.commitTerminal(entry, CallTerminalUpdate{
						Status:          CallStatusNotExecuted,
						Content:         tools.ErrorContent("cancelled", "Cancelled before execution.", nil),
						IsError:         true,
						HasPrepared:     true,
						Prepared:        rawParsed,
						Error:           map[string]any{"code": "cancelled"},
						DispatchStarted: boolPtr(false),
					})
				}
				return
			}

			execCtx, execCancel := d.deriveCallContext(callCtx, bctx.batchAbortCh)
			defer execCancel()

			outcome, runErr := d.executeSystemBuiltin(execCtx, bctx, entry, systemRole, rawParsed)
			if d.isCancelled() {
				return
			}
			if runErr != nil {
				code := "tool-error"
				msg := runErr.Error()
				var details map[string]any
				if se, ok := errors.AsServiceError(runErr); ok {
					code = se.Code
					details = se.Details
				} else if me, ok := errors.AsModelError(runErr); ok {
					code = me.Code
					details = errors.PublicDiagnostics(me.Code, me.Details)
				}
				bounded := tools.BoundedErrorReceiptAndRecord(code, msg, details, definitions.ErrorContentMaxBytes)
				bctx.commitTerminal(entry, CallTerminalUpdate{
					Status:          CallStatusFailed,
					Content:         bounded.Content,
					IsError:         true,
					HasPrepared:     true,
					Prepared:        rawParsed,
					Error:           bounded.Error,
					DispatchStarted: boolPtr(true),
				})
				return
			}

			outcome.Status = CallStatusSucceeded
			outcome.IsError = false
			outcome.HasPrepared = true
			outcome.Prepared = rawParsed
			outcome.DispatchStarted = boolPtr(true)
			_ = bctx.commitTerminal(entry, outcome)
		},
		OnNotExecuted: bctx.makeOnNotExecuted(entry, rawParsed, closeDone, nil),
	})
}

func (d *ConversationTurnDriver) executeSystemBuiltin(
	ctx context.Context,
	bctx *batchDispatchContext,
	entry BatchEntry,
	systemRole string,
	rawParsed any,
) (CallTerminalUpdate, error) {
	switch systemRole {
	case "read-artifact":
		obj, ok := rawParsed.(map[string]any)
		if !ok || obj == nil {
			return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", nil)
		}
		if err := util.OnlyKeys(obj, []string{"artifactRef", "offset", "limit"}, "invalid-arguments"); err != nil {
			return CallTerminalUpdate{}, err
		}
		aref := strField(obj, "artifactRef")
		if aref == "" {
			return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "artifactRef"})
		}
		offset := 0
		if rawOff, exists := obj["offset"]; exists && rawOff != nil {
			n, ok := util.ParseSafeNonNegInt(rawOff)
			if !ok {
				return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "offset"})
			}
			offset = int(n)
		}
		limit := bctx.effectiveLimit
		if rawLim, exists := obj["limit"]; exists && rawLim != nil {
			n, ok := util.ParseSafeNonNegInt(rawLim)
			if !ok || n < 1 {
				return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "limit"})
			}
			limit = min(bctx.effectiveLimit, int(n))
		}
		var (
			encodedJSON     string
			producerCallRef string
		)
		limCopy := limit
		capCopy := bctx.effectiveLimit
		err := d.core.WithState(ctx, func(st *host.SessionState) error {
			content, rErr := tools.ReadArtifactSlice(
				st.Journal,
				st.ArtifactsDir,
				d.cid,
				aref,
				offset,
				&limCopy,
				&capCopy,
			)
			if rErr != nil {
				return rErr
			}
			encodedJSON = content
			if pRef, _, ok := tools.FindAccessibleArtifactProducer(st.Journal, d.cid, aref); ok {
				producerCallRef = pRef
			}
			return nil
		})
		if err != nil {
			return CallTerminalUpdate{}, err
		}
		// Terminal paging primitive: NEVER re-truncated, NEVER creates secondary artifact.
		return CallTerminalUpdate{
			Content:         encodedJSON,
			ProducerCallRef: producerCallRef,
		}, nil

	case "recall":
		args, err := ParseRecallArguments(rawParsed)
		if err != nil {
			return CallTerminalUpdate{}, err
		}
		formatted, reqRef, err := ExecuteRecallContext(ctx, d.core, d.cid, entry.CallRef, args, bctx.effectiveLimit)
		if err != nil {
			return CallTerminalUpdate{}, err
		}
		ev := formatted.Evidence
		return CallTerminalUpdate{
			Content:          formatted.Content,
			Evidence:         &ev,
			Continuation:     formatted.Continuation,
			RecallRequestRef: reqRef,
		}, nil

	case "search-tools":
		obj, ok := rawParsed.(map[string]any)
		if !ok || obj == nil {
			return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", nil)
		}
		rawQuery, okQ := obj["query"].(string)
		if !okQ {
			return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "query"})
		}
		query := strings.ToLower(strings.TrimSpace(rawQuery))
		tokens := strings.Fields(query)
		limit := 10
		if rawLim, exists := obj["limit"]; exists && rawLim != nil {
			if n, ok := util.ParseSafeNonNegInt(rawLim); ok && n >= 1 {
				limit = int(n)
			}
		}

		var (
			matches    []map[string]any
			admitted   []string
			candidates []map[string]any
		)
		err := d.core.WithState(ctx, func(st *host.SessionState) error {
			convMap := st.GetConversation(d.cid)
			if convMap == nil {
				return nil
			}
			effSurface := d.effectiveSurfaceForLocked(st, bctx.pinnedCore)
			convRec := conversationRecordFromMap(convMap)
			compView := loadActiveCompactionView(st.Journal.WorkingSet(), d.cid)
			hasBG := st.Background != nil && st.Background.HasActiveForConversation(d.cid)
			eval := tools.ResolveEffectiveTools(tools.ResolveToolsInput{
				Surface:           effSurface,
				Profile:           bctx.profile,
				Conversation:      convRec,
				SessionOverrides:  st.SessionOverridesLayer(),
				MemoryOverrides:   *st.MemoryOverrides,
				Journal:           st.Journal,
				HasCompactionView: compView != nil,
				HasActiveBGTask:   hasBG,
			})
			for _, td := range eval.EffectiveDeferredPool {
				if td == nil {
					continue
				}
				hay := strings.ToLower(td.Name + " " + td.Description + " " + td.EffectiveGroup() + " " + td.EffectiveKind())
				matched := len(tokens) == 0
				for _, tok := range tokens {
					if strings.Contains(hay, tok) {
						matched = true
						break
					}
				}
				if !matched {
					continue
				}
				fp, _ := td.Fingerprint()
				matches = append(matches, map[string]any{
					"name":        td.Name,
					"description": td.Description,
					"group":       td.EffectiveGroup(),
					"kind":        td.EffectiveKind(),
				})
				admitted = append(admitted, td.Name)
				candidates = append(candidates, map[string]any{
					"name":        td.Name,
					"fingerprint": fp,
				})
				if len(matches) >= limit {
					break
				}
			}
			return nil
		})
		if err != nil {
			return CallTerminalUpdate{}, err
		}
		if matches == nil {
			matches = []map[string]any{}
		}
		if admitted == nil {
			admitted = []string{}
		}
		val := map[string]any{
			"query":    rawQuery,
			"tools":    matches,
			"matches":  matches,
			"admitted": admitted,
		}
		encoded, _ := util.MarshalNoEscape(val)
		return CallTerminalUpdate{
			Content:  string(encoded),
			Evidence: &records.CallEvidence{Value: val},
			Discovery: map[string]any{
				"requestRef": bctx.requestID,
				"candidates": candidates,
			},
		}, nil

	case "skill-search":
		obj, ok := rawParsed.(map[string]any)
		if !ok || obj == nil {
			return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", nil)
		}
		if err := util.OnlyKeys(obj, []string{"query", "prefix", "limit"}, "invalid-arguments"); err != nil {
			return CallTerminalUpdate{}, err
		}
		query, okQ := obj["query"].(string)
		if !okQ {
			return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "query"})
		}
		prefix := ""
		if rawPref, exists := obj["prefix"]; exists && rawPref != nil {
			p, ok := rawPref.(string)
			if !ok {
				return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "prefix"})
			}
			prefix = p
		}
		limit := surface.DefaultSearchSkillsLimit
		if rawLim, exists := obj["limit"]; exists && rawLim != nil {
			n, ok := util.ParseSafeNonNegInt(rawLim)
			if !ok || n < 1 {
				return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "limit"})
			}
			limit = int(n)
		}
		var loadedIDs []string
		_ = d.core.WithState(ctx, func(st *host.SessionState) error {
			if conv := st.GetConversation(d.cid); conv != nil {
				loadedIDs = stringSliceField(mapField(conv, "activeBinding")["loadedSkills"])
			}
			return nil
		})
		res, err := surface.SearchAllowedSkills(bctx.profile, loadedIDs, bctx.pinnedCore.SkillMap, query, prefix, limit)
		if err != nil {
			return CallTerminalUpdate{}, err
		}
		encoded, _ := util.MarshalNoEscape(res)
		return CallTerminalUpdate{
			Content:  string(encoded),
			Evidence: &records.CallEvidence{Value: res},
		}, nil

	case "skill-load":
		obj, ok := rawParsed.(map[string]any)
		if !ok || obj == nil {
			return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", nil)
		}
		if err := util.OnlyKeys(obj, []string{"id"}, "invalid-arguments"); err != nil {
			return CallTerminalUpdate{}, err
		}
		sid := strField(obj, "id")
		if !definitions.IsValidSkillID(sid) {
			return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "id"})
		}
		allowedIDs := surface.EffectiveAllowedSkillIDs(bctx.profile, bctx.pinnedCore.SkillMap)
		skillEntry, exists := bctx.pinnedCore.SkillMap[sid]
		if !exists || skillEntry == nil || !slices.Contains(allowedIDs, sid) {
			return CallTerminalUpdate{}, errors.NewService("skill-not-found", 404, "", map[string]any{"skillId": sid})
		}

		// KV-cache-safe: read from Turn-Start pinned in-memory catalog and return directly
		// as `role: "tool"` tail receipt. NEVER mutate `activeBinding.loadedSkills`!
		receiptObj := map[string]any{
			"id":          skillEntry.ID,
			"name":        skillEntry.Name,
			"description": skillEntry.Description,
			"content":     skillEntry.Body,
		}
		if skillEntry.Compatibility != "" {
			receiptObj["compatibility"] = skillEntry.Compatibility
		}
		if len(skillEntry.Resources) > 0 {
			paths := make([]string, len(skillEntry.Resources))
			for i, r := range skillEntry.Resources {
				paths[i] = r.Path
			}
			receiptObj["resources"] = paths
		}
		encoded, err := util.MarshalNoEscape(receiptObj)
		if err != nil {
			return CallTerminalUpdate{}, err
		}
		receiptStr := string(encoded)

		batchCapPerCall := max(definitions.MinBatchPerCallOutputBytes, definitions.BatchToolOutputTotalCapBytes/max(1, bctx.batchSize))
		skillInlineLimit := min(batchCapPerCall, max(definitions.SkillInlineReceiptBytes, bctx.effectiveLimit))

		var artifactsDir string
		_ = d.core.WithState(ctx, func(st *host.SessionState) error {
			artifactsDir = st.ArtifactsDir
			return nil
		})

		if util.SerializedInnerJSONBytes(receiptStr) <= skillInlineLimit {
			ev, err := tools.StoreEvidence(artifactsDir, d.core.SessionID(), entry.CallRef, receiptObj)
			if err != nil {
				return CallTerminalUpdate{}, err
			}
			return CallTerminalUpdate{
				Content:  receiptStr,
				Evidence: &ev,
			}, nil
		}

		previewStr, previewVal, cont, err := tools.FormatSkillOverflowReceipt(
			skillEntry,
			skillEntry.Body,
			d.core.SessionID(),
			entry.CallRef,
			artifactsDir,
			bctx.effectiveLimit,
		)
		if err != nil {
			return CallTerminalUpdate{}, err
		}
		return CallTerminalUpdate{
			Content:      previewStr,
			Evidence:     &records.CallEvidence{Value: previewVal},
			Continuation: &cont,
		}, nil

	case "background-task":
		obj, ok := rawParsed.(map[string]any)
		if !ok || obj == nil {
			return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", nil)
		}
		var (
			bgMgr        *scheduler.BackgroundTaskManager
			artifactsDir string
		)
		_ = d.core.WithState(ctx, func(st *host.SessionState) error {
			bgMgr = st.Background
			artifactsDir = st.ArtifactsDir
			return nil
		})
		if bgMgr == nil {
			return CallTerminalUpdate{}, errors.NewService("background-not-configured", 400, "", nil)
		}
		res, err := bgMgr.ExecuteTool(ctx, d.cid, obj)
		if err != nil {
			return CallTerminalUpdate{}, err
		}
		// Bound background task resultValue via standard StoreEvidence + ProjectToolResult so
		// large background task results offload cleanly via p1.<sha256> instead of 413 record-too-large!
		ev, evErr := tools.StoreEvidence(artifactsDir, d.core.SessionID(), entry.CallRef, res)
		if evErr != nil {
			return CallTerminalUpdate{}, evErr
		}
		proj, projErr := tools.ProjectToolResult(
			nil,
			res,
			bctx.effectiveLimit,
			artifactsDir,
			d.core.SessionID(),
			entry.CallRef,
		)
		if projErr != nil {
			return CallTerminalUpdate{}, projErr
		}
		return CallTerminalUpdate{
			Content:      proj.Content,
			Evidence:     &ev,
			Continuation: proj.Continuation,
		}, nil

	case "task-board":
		parsed, err := taskboard.ParseTaskBoardArguments(rawParsed)
		if err != nil {
			return CallTerminalUpdate{}, err
		}
		if parsed.Action == "read" {
			targetID := parsed.ConversationID
			if targetID == "" {
				targetID = d.cid
			}
			var val map[string]any
			err := d.core.WithState(ctx, func(st *host.SessionState) error {
				ws := st.Journal.WorkingSet()
				targetConv := st.GetConversation(targetID)
				if targetConv == nil {
					return errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": targetID})
				}
				targetProf := bctx.pinnedCore.ProfileMap[strField(targetConv, "profileKey")]
				allowed := taskboard.CanReadConversationTaskBoard(
					d.cid,
					targetID,
					bctx.profile,
					targetProf,
					func(anc, tgt string) bool { return collaboration.IsDescendantInRecords(ws, anc, tgt) },
				)
				if !allowed {
					return errors.NewService("board-access-denied", 403, "", map[string]any{"conversationId": targetID})
				}
				board, err := taskboard.LoadBoard(st.Journal, targetID)
				if err != nil {
					return err
				}
				if board == nil {
					val = map[string]any{
						"conversationId": targetID,
						"rev":            uint64(0),
						"activeHeadline": nil,
						"summary":        structToMap(taskboard.EmptySummary(0)),
						"items":          []any{},
					}
				} else {
					val = map[string]any{
						"conversationId": targetID,
						"rev":            board.Rev,
						"activeHeadline": board.ActiveHeadline,
						"summary":        structToMap(board.Summary),
						"items":          board.Items,
					}
				}
				return nil
			})
			if err != nil {
				return CallTerminalUpdate{}, err
			}
			encoded, _ := util.MarshalNoEscape(val)
			return CallTerminalUpdate{
				Content:  string(encoded),
				Evidence: &records.CallEvidence{Value: val},
			}, nil
		}

		// Write / update action on own task board.
		if parsed.ConversationID != "" && parsed.ConversationID != d.cid {
			return CallTerminalUpdate{}, errors.NewService("board-access-denied", 403, "", map[string]any{"conversationId": parsed.ConversationID})
		}
		if bctx.profile.TaskBoard == nil {
			return CallTerminalUpdate{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"reason": "task-board-disabled"})
		}
		rawObj, _ := rawParsed.(map[string]any)
		curStep := d.quotaTracker.Steps()
		var val map[string]any
		err = d.core.WithState(ctx, func(st *host.SessionState) error {
			conv := st.GetConversation(d.cid)
			if conv == nil {
				return errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": d.cid})
			}
			if st.IsConvRecordClosedOrClosing(d.cid, conv) {
				return errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": d.cid})
			}
			existing, err := taskboard.LoadBoard(st.Journal, d.cid)
			if err != nil {
				return err
			}
			msgCount, _ := u64Field(conv, "messageCount")
			msgIdx := int64(0)
			if msgCount > 0 {
				msgIdx = int64(msgCount - 1)
			}
			cmdRes, err := taskboard.ApplyTaskBoardCommand(existing, rawObj, taskboard.CommandContext{
				ConversationID: d.cid,
				Profile:        bctx.profile,
				Step:           curStep,
				CommitSeq:      st.Journal.Seq() + 1,
				MsgIndex:       msgIdx,
				UpdatedAt:      util.NowISO(),
			})
			if err != nil {
				return err
			}
			if cmdRes.Change != nil {
				if _, err := d.core.CommitWithTimelineLocked(st, []storage.Change{
					*cmdRes.Change,
				}, host.CommitOptions{}); err != nil {
					return err
				}
			}
			val = structToMap(cmdRes.Receipt)
			return nil
		})
		if err != nil {
			return CallTerminalUpdate{}, err
		}
		encoded, _ := util.MarshalNoEscape(val)
		return CallTerminalUpdate{
			Content:  string(encoded),
			Evidence: &records.CallEvidence{Value: val},
		}, nil

	default:
		return CallTerminalUpdate{}, errors.NewService("internal-error", 500, "", nil)
	}
}

func (d *ConversationTurnDriver) computeCallerCanSpawn(profile *definitions.ProfileDefinition) bool {
	if profile == nil || profile.Delegation == nil {
		return false
	}
	if profile.Delegation.MaxOpenChildren == 0 || len(profile.Delegation.AllowedProfiles) == 0 {
		return false
	}
	var remDepth uint64
	_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
		if conv := st.GetConversation(d.cid); conv != nil {
			remDepth, _ = u64Field(conv, "remainingDepth")
		}
		return nil
	})
	return remDepth > 0
}
