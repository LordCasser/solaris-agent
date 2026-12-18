package session

import (
	"cmp"
	"context"
	stderrors "errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/observation"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/execution"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/interaction"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/sideband"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/taskboard"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
)

// Compile-time verification that *Session satisfies execution.ExecutionHost.
var _ execution.ExecutionHost = (*Session)(nil)

// SessionConfig configures construction of a live Session instance.
type SessionConfig struct {
	// Core optionally supplies a pre-constructed *host.SessionCore. When nil,
	// NewSession constructs one from CoreConfig.
	Core *host.SessionCore

	// CoreConfig is used to construct *host.SessionCore when Core is nil.
	CoreConfig host.SessionCoreConfig

	// WatchHub optionally supplies an existing *observation.WatchHub. When nil,
	// a new WatchHub is created and installed onto SessionState.WatchSink.
	WatchHub *observation.WatchHub

	// WatchDefaults supplies validated process-wide WatchStream defaults inherited from
	// AgentServerOptions.Watch (zero values normalize to SDK defaults: 128 items / 1 MiB / false).
	WatchDefaults observation.ResolvedWatchDefaults

	// Lock optionally attaches the session-scoped storage VolumeLock owned by this
	// Session and released ONLY after all active drivers, compactors, sidebands,
	// background tasks, WatchHub, and Journal have fully drained and closed.
	Lock *storage.VolumeLock

	// OnInteraction optionally registers an out-of-band callback invoked whenever a
	// new pending HITL interaction is committed (executed lock-free with panic recovery).
	OnInteraction func(records.InteractionRecord)

	// OnClosing is invoked synchronously when Close begins shutdown (before resource drain).
	OnClosing func()

	// OnClosed is invoked once after full shutdown, journal close, and lock release complete.
	OnClosed func()
}

// Session is the live, thread-safe L5.1 session coordinator wrapping SessionCore,
// WatchHub, InteractionChannel, DependencyWaitGraph, ConversationCompactor,
// BackgroundTaskManager, and per-conversation ConversationTurnDrivers.
//
// Global lock ordering (strictly acyclic):
//
//	SessionCore.mu -> driversMu -> driver.mu
//	SessionCore.mu -> WatchHub.mu -> observerEntry.mu
//	SessionCore.mu -> DependencyWaitGraph.mu
//	SessionCore.mu -> InteractionChannel.mu
//
// *storage.Journal is strictly private and NEVER exposed publicly from Session.
type Session struct {
	core          *host.SessionCore
	watchHub      *observation.WatchHub
	watchDefaults observation.ResolvedWatchDefaults
	interactions  *interaction.InteractionChannel
	waitGraph     *collaboration.DependencyWaitGraph
	compactor     *execution.ConversationCompactor
	background    *scheduler.BackgroundTaskManager
	lock          *storage.VolumeLock

	onClosing func()
	onClosed  func()

	driversMu sync.Mutex
	drivers   map[string]*execution.ConversationTurnDriver

	idleBroadcaster *scheduler.Broadcaster

	inFlightDirMu      sync.Mutex
	inFlightDirectives map[string]*directiveInFlight

	closeMu      sync.Mutex
	closeStarted bool
	closeDone    chan struct{}
	closeErr     error

	deleteReserved atomic.Bool
}

// NewSession constructs and wires a live Session from cfg, syncing the
// DependencyWaitGraph delegation mirror edges from the active branch.
func NewSession(cfg SessionConfig) (*Session, error) {
	hub := cfg.WatchHub
	if hub == nil {
		hub = observation.NewWatchHub()
	}

	core := cfg.Core
	if core == nil {
		coreCfg := cfg.CoreConfig
		if coreCfg.WatchSink == nil {
			coreCfg.WatchSink = hub
		}
		var err error
		core, err = host.NewSessionCore(coreCfg)
		if err != nil {
			return nil, err
		}
	}

	st, unlock := core.LockStateRaw()
	if st.WatchSink == nil {
		core.SetWatchSinkLocked(st, hub)
	} else if existingHub, ok := st.WatchSink.(*observation.WatchHub); ok && cfg.WatchHub == nil {
		hub = existingHub
	}
	bg := st.Background
	wg := collaboration.NewDependencyWaitGraph()
	wg.SyncDelegationEdgesFromState(st)
	unlock()

	s := &Session{
		core:               core,
		watchHub:           hub,
		watchDefaults:      observation.NormalizeWatchDefaults(cfg.WatchDefaults),
		waitGraph:          wg,
		background:         bg,
		lock:               cfg.Lock,
		onClosing:          cfg.OnClosing,
		onClosed:           cfg.OnClosed,
		drivers:            make(map[string]*execution.ConversationTurnDriver),
		idleBroadcaster:    scheduler.NewBroadcaster(),
		inFlightDirectives: make(map[string]*directiveInFlight),
	}
	s.compactor = execution.NewConversationCompactor(s.OnIdleChange)
	s.interactions = interaction.NewInteractionChannel(core, cfg.OnInteraction)
	s.waitGraph.SetNotifyHook(s.notifyAllDriversBoundary)

	return s, nil
}

// SessionID returns the immutable session identifier.
func (s *Session) SessionID() string {
	return s.core.SessionID()
}

// ==================== execution.ExecutionHost Implementation (12 Methods) ====================

// Core returns the underlying Layer-4 *host.SessionCore (internal hook for execution & L5.2 server).
func (s *Session) Core() *host.SessionCore {
	return s.core
}

// Interactions returns the durable HITL InteractionChannel for this session.
func (s *Session) Interactions() *interaction.InteractionChannel {
	return s.interactions
}

// Compactor returns the session-wide singleflight ConversationCompactor.
func (s *Session) Compactor() *execution.ConversationCompactor {
	return s.compactor
}

// WaitGraph returns the session-wide DependencyWaitGraph tracking explicit & delegation edges.
func (s *Session) WaitGraph() *collaboration.DependencyWaitGraph {
	return s.waitGraph
}

// WatchHub returns the live WatchHub fanning out session WatchEvents.
func (s *Session) WatchHub() *observation.WatchHub {
	return s.watchHub
}

// DriverFor returns (creating lazily if absent) the ConversationTurnDriver for cid.
// Safe to call both outside and inside SessionCore.mu (respects `SessionCore.mu -> driversMu`).
func (s *Session) DriverFor(cid string) *execution.ConversationTurnDriver {
	s.driversMu.Lock()
	d := s.drivers[cid]
	if d == nil {
		d = execution.NewConversationTurnDriver(s.core, s, cid)
		s.drivers[cid] = d
	}
	s.driversMu.Unlock()
	return d
}

// DriverIfExists returns the ConversationTurnDriver for cid if already instantiated, or nil.
// Safe to call both outside and inside SessionCore.mu (respects `SessionCore.mu -> driversMu`).
func (s *Session) DriverIfExists(cid string) *execution.ConversationTurnDriver {
	s.driversMu.Lock()
	d := s.drivers[cid]
	s.driversMu.Unlock()
	return d
}

// LiveRunningCIDs returns the set of conversation IDs with an actively running turn loop goroutine.
func (s *Session) LiveRunningCIDs() map[string]struct{} {
	s.driversMu.Lock()
	out := make(map[string]struct{})
	for cid, d := range s.drivers {
		if d != nil && d.IsRunning() {
			out[cid] = struct{}{}
		}
	}
	s.driversMu.Unlock()
	return out
}

// SchedulePostTurnDrain triggers coalescing asynchronous idle FIFO directive / wakeable inbox
// draining on cid strictly outside SessionCore.mu.
func (s *Session) SchedulePostTurnDrain(cid string) {
	if cid == "" {
		return
	}
	s.DriverFor(cid).ScheduleDrain()
}

// DrainOneFollowUp runs a single synchronous idle FIFO directive / wakeable inbox drain pass on cid.
func (s *Session) DrainOneFollowUp(ctx context.Context, cid string) error {
	if cid == "" {
		return nil
	}
	return s.DriverFor(cid).DrainOneFollowUp(ctx)
}

// OnIdleChange broadcasts a zero-polling wakeup to all WhenIdle / WhenConversationIdle waiters.
func (s *Session) OnIdleChange() {
	s.idleBroadcaster.Broadcast()
	s.core.NotifyStateChange()
}

// IsConversationClosedOrClosing reports whether cid is permanently closed, under an active
// in-memory close barrier, or under an active durable `subtree-close:*` ancestor barrier.
func (s *Session) IsConversationClosedOrClosing(cid string) bool {
	if cid == "" {
		return false
	}
	var closed bool
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		closed = st.IsConversationClosedOrClosing(cid)
		return nil
	})
	if err != nil {
		return true
	}
	return closed
}

// BuildCollaborationHost constructs the L4.4 CollaborationHost callback bundle wired to this
// Session's drivers, compactor, and background task manager while strictly preserving lock order.
func (s *Session) BuildCollaborationHost() *collaboration.CollaborationHost {
	return &collaboration.CollaborationHost{
		IsDriverRunning: func(cid string) bool {
			d := s.DriverIfExists(cid)
			return d != nil && d.IsRunning()
		},
		WaitDriverStopped: func(ctx context.Context, cid string) error {
			d := s.DriverIfExists(cid)
			if d == nil {
				return nil
			}
			return d.WaitUntilStopped(ctx)
		},
		StartTurn: func(cid, turnID, reqID string) {
			s.DriverFor(cid).StartTurn(turnID, reqID)
		},
		AttachWokenTurnLocked: func(st *host.SessionState, cid, turnID, requestID string) func() {
			return s.DriverFor(cid).AttachRunningTurnLocked(st, turnID, requestID, false)
		},
		NotifyBoundary: func(cid string) {
			if d := s.DriverIfExists(cid); d != nil {
				d.NotifyBoundary()
			}
		},
		WakePeer: func(cid string, mode collaboration.WakeMode) {
			s.WakePeerConversation(cid, mode)
		},
		ScheduleDrain: func(cid string) {
			s.SchedulePostTurnDrain(cid)
		},
		// Called under SessionCore.mu: MUST NOT re-acquire SessionCore.mu!
		EffectiveTurnSurface: func(cid string) *surface.EffectiveSurface {
			d := s.DriverIfExists(cid)
			if d == nil {
				return nil
			}
			if pinned := d.ActivePinnedCore(); pinned != nil {
				return surface.SingleEffectiveSurface(pinned)
			}
			return nil
		},
		StageConfigSteerLocked: func(cid, requestID string, behaviors []map[string]any, nextBinding map[string]any) {
			s.DriverFor(cid).EnqueueConfigSteerLocked(requestID, behaviors, nextBinding)
		},
		PruneAbsorbedDirectivesLocked: func(cid string, absorbedIDs map[string]struct{}) {
			if d := s.DriverIfExists(cid); d != nil {
				d.PruneAbsorbedLocked(absorbedIDs)
			}
		},
		AdoptQueuedDelegationLocked: func(cid string, pending records.PendingDirectiveRecord) {
			item := execution.PendingDirectiveItem{
				RequestID:  pending.RequestID,
				Control:    execution.DirectiveFollowUp,
				Delegation: pending.Delegation,
			}
			s.DriverFor(cid).EnqueueConfigFollowUpLocked(item)
		},
		AbortDriver: func(ctx context.Context, cid string) error {
			d := s.DriverIfExists(cid)
			if d == nil {
				return nil
			}
			return d.AbortForCancel(ctx)
		},
		IsCompactionRunning: func(cid string) bool {
			return s.compactor.IsRunning(cid)
		},
		CancelCompaction: func(ctx context.Context, cid string) error {
			s.compactor.CancelConversation(cid)
			return s.compactor.WaitForInFlight(ctx, cid)
		},
		ClearDriverQueuesLocked: func(cid string) {
			if d := s.DriverIfExists(cid); d != nil {
				d.ClearPendingQueuesLocked()
			}
		},
		ClearDriverSteerQueuesLocked: func(cid string) {
			if d := s.DriverIfExists(cid); d != nil {
				d.ClearSteerQueueLocked()
			}
		},
		TakeCancelledPartialOutputLocked: func(cid, turnID string) *records.TurnPartialOutputDraft {
			if d := s.DriverIfExists(cid); d != nil {
				return d.TakeCancelledPartialOutput(turnID)
			}
			return nil
		},
		ClearCancelledPartialOutputLocked: func(cid string) {
			if d := s.DriverIfExists(cid); d != nil {
				d.ClearCancelledPartialOutput()
			}
		},
		StopBackgroundTasks: func(ctx context.Context, cids []string) error {
			if s.background == nil || len(cids) == 0 {
				return nil
			}
			return s.background.StopConversations(ctx, cids)
		},
	}
}

func (s *Session) notifyAllDriversBoundary() {
	s.driversMu.Lock()
	list := make([]*execution.ConversationTurnDriver, 0, len(s.drivers))
	for _, d := range s.drivers {
		if d != nil {
			list = append(list, d)
		}
	}
	s.driversMu.Unlock()
	for _, d := range list {
		d.NotifyBoundary()
	}
}

func (s *Session) snapshotDrivers() []*execution.ConversationTurnDriver {
	s.driversMu.Lock()
	out := make([]*execution.ConversationTurnDriver, 0, len(s.drivers))
	for _, d := range s.drivers {
		if d != nil {
			out = append(out, d)
		}
	}
	s.driversMu.Unlock()
	return out
}

// ==================== Zero-Polling Idle Awaiting ====================

// IsInMemoryBusyLocked reports whether the session currently has any active in-memory driver,
// background drain, compaction, in-memory close barrier, in-flight sideband/probe, or active
// spawn reservation.
// NEVER treats persisted unrecovered records or `paused` conversations as in-memory busy work.
// Caller MUST hold SessionCore.mu (`SessionCore.mu -> driversMu -> driver.mu`).
func (s *Session) IsInMemoryBusyLocked(st *host.SessionState) bool {
	if st == nil {
		return false
	}
	for _, active := range st.ActiveDrivers {
		if active {
			return true
		}
	}
	if st.HasAnyInFlightCompaction() || st.HasInMemoryClosingConversations() ||
		st.HasAnyInFlightSideband() || len(st.PendingSpawnIDs) > 0 {
		return true
	}
	if s.compactor.HasInFlight() {
		return true
	}
	s.driversMu.Lock()
	for _, d := range s.drivers {
		if d != nil && (d.IsRunning() || d.IsDraining()) {
			s.driversMu.Unlock()
			return true
		}
	}
	s.driversMu.Unlock()
	return false
}

// IsBusyLocked reports whether the session currently has ANY active in-memory work, any closing
// conversation barrier (in-memory or durable `subtree-close:*`), or any durable unfinished
// journal work (`!IsPointReadyWithOverlayLocked(st, nil)`).
// Used by quiescent-only mutations (`Rewind`, `Rebind`, online `DeleteSession`).
// Caller MUST hold SessionCore.mu (`SessionCore.mu -> driversMu -> driver.mu`).
func (s *Session) IsBusyLocked(st *host.SessionState) bool {
	if st == nil {
		return false
	}
	if s.IsInMemoryBusyLocked(st) || st.HasAnyClosingConversations() {
		return true
	}
	return !s.core.IsPointReadyWithOverlayLocked(st, nil)
}

// isConversationBusyLocked reports whether a SINGLE conversation cid has active in-memory work
// (driver, drain, compaction, in-memory close barrier, in-flight sideband/probe, or spawn).
// Strictly isolated from sibling conversations and NEVER waits on persisted `subtree-close:*`.
// Caller MUST hold SessionCore.mu.
func (s *Session) isConversationBusyLocked(st *host.SessionState, cid string) bool {
	if st == nil || cid == "" {
		return false
	}
	if st.IsDriverActive(cid) || st.HasInFlightCompaction(cid) ||
		st.IsInMemoryConversationClosing(cid) || st.HasInFlightSideband(cid) {
		return true
	}
	if _, spawning := st.PendingSpawnIDs[cid]; spawning {
		return true
	}
	if s.compactor.IsRunning(cid) {
		return true
	}
	if d := s.DriverIfExists(cid); d != nil && (d.IsRunning() || d.IsDraining()) {
		return true
	}
	return false
}

// WhenIdle blocks with ZERO polling until every active driver, post-turn drain, compactor,
// in-memory close barrier, in-flight sideband/probe, and spawn reservation in this session
// has settled. Returns `503 session-closed` if the session is closing/closed, or
// `*errors.ServiceError{Code: "timeout", Status: 408}` wrapping `context.DeadlineExceeded`
// if ctx expires.
func (s *Session) WhenIdle(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		// Capture notification channels BEFORE checking busy state to prevent missed wakeups.
		stateCh := s.core.StateNotifyCh()
		idleCh := s.idleBroadcaster.WaitChan()

		var busy bool
		err := s.core.WithState(ctx, func(st *host.SessionState) error {
			busy = s.IsInMemoryBusyLocked(st)
			return nil
		})
		if err != nil {
			return err
		}
		if !busy {
			return nil
		}

		select {
		case <-stateCh:
		case <-idleCh:
		case <-ctx.Done():
			return wrapWaitContextErr(ctx.Err())
		}
	}
}

// WhenConversationIdle blocks with ZERO polling until conversationID has no running driver,
// drain task, compactor, in-memory close barrier, in-flight sideband/probe, or spawn reservation.
// NEVER blocked by busy sibling conversations and NEVER waits on persisted `subtree-close:*`.
// Returns `404 conversation-not-found` if conversationID does not exist, `503 session-closed`
// if the session is closing/closed, or `408 timeout` wrapping `context.DeadlineExceeded`.
func (s *Session) WhenConversationIdle(ctx context.Context, conversationID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		stateCh := s.core.StateNotifyCh()
		idleCh := s.idleBroadcaster.WaitChan()

		var busy bool
		err := s.core.WithState(ctx, func(st *host.SessionState) error {
			cid := conversationID
			if cid == "" {
				cid = s.core.ForegroundConversationIDLocked(st)
			}
			if st.GetConversation(cid) == nil {
				return errors.NewService("conversation-not-found", 404, "", map[string]any{
					"conversationId": cid,
				})
			}
			busy = s.isConversationBusyLocked(st, cid)
			return nil
		})
		if err != nil {
			return err
		}
		if !busy {
			return nil
		}

		select {
		case <-stateCh:
		case <-idleCh:
		case <-ctx.Done():
			return wrapWaitContextErr(ctx.Err())
		}
	}
}

func wrapWaitContextErr(err error) error {
	if stderrors.Is(err, context.DeadlineExceeded) {
		return errors.NewService("timeout", 408, "", nil).WithCause(context.DeadlineExceeded)
	}
	return err
}

// ==================== Recovery, Compaction, Sideband & Probe ====================

// Recover performs explicit deterministic two-phase session crash recovery and resyncs
// the DependencyWaitGraph delegation mirror edges from the recovered workingSet.
func (s *Session) Recover(ctx context.Context) (execution.RecoverResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	res, err := execution.RecoverSessionState(ctx, s)
	if err != nil {
		return execution.RecoverResult{}, err
	}
	_ = s.core.WithState(ctx, func(st *host.SessionState) error {
		s.waitGraph.SyncDelegationEdgesFromState(st)
		return nil
	})
	s.OnIdleChange()
	return res, nil
}

// Compact triggers an explicit manual selective compaction on conversationID (defaulting to
// the current foreground conversation when empty), sharing singleflight coordination with
// background/blocking compaction.
func (s *Session) Compact(ctx context.Context, conversationID string, opts execution.CompactOptions) (*execution.CompactResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var cid string
	err := s.core.WithState(ctx, func(st *host.SessionState) error {
		if err := s.core.EnsureCompatibleLocked(st); err != nil {
			return err
		}
		cid = conversationID
		if cid == "" {
			cid = s.core.ForegroundConversationIDLocked(st)
		}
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
		return nil
	})
	if err != nil {
		return nil, err
	}
	res, err := s.compactor.CompactNow(ctx, s.core, cid, &opts)
	s.OnIdleChange()
	if err != nil {
		return nil, err
	}
	return &res, nil
}

// RunSideband executes a read-only point-in-time sideband query without mutating conversation
// message history, tracked per-conversation for WhenIdle / WhenConversationIdle / Close.
func (s *Session) RunSideband(ctx context.Context, opts sideband.SidebandOptions) (*sideband.SidebandResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.ConversationID == "" {
		if err := s.core.WithState(ctx, func(st *host.SessionState) error {
			opts.ConversationID = s.core.ForegroundConversationIDLocked(st)
			return nil
		}); err != nil {
			return nil, err
		}
	}
	defer s.OnIdleChange()
	return sideband.RunSideband(ctx, s.core, opts)
}

// RunProbe executes a structured read-only probe against conversationID (defaulting to the
// current foreground conversation when empty), tracked per-conversation for WhenIdle / Close.
func (s *Session) RunProbe(ctx context.Context, conversationID string, opts sideband.ProbeOptions) (*sideband.SidebandResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cid := conversationID
	if cid == "" {
		if err := s.core.WithState(ctx, func(st *host.SessionState) error {
			cid = s.core.ForegroundConversationIDLocked(st)
			return nil
		}); err != nil {
			return nil, err
		}
	}
	defer s.OnIdleChange()
	return sideband.RunProbe(ctx, s.core, cid, opts)
}

// ==================== Lifecycle Shutdown & L5.2 AgentServer Hooks ====================

// Close performs singleflight idempotent graceful shutdown: marks the session closing, aborts
// and drains ALL active drivers, post-turn drains, compactors, in-flight sidebands, background
// tasks, tracked goroutines, InteractionChannel, WatchHub, and Journal BEFORE releasing the
// storage lock and invoking onClosed.
func (s *Session) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.closeMu.Lock()
	if !s.closeStarted {
		s.closeStarted = true
		done := make(chan struct{})
		s.closeDone = done
		go func() {
			err := s.executeClose(context.Background())
			s.closeMu.Lock()
			s.closeErr = err
			close(done)
			s.closeMu.Unlock()
		}()
	}
	done := s.closeDone
	s.closeMu.Unlock()

	select {
	case <-done:
		s.closeMu.Lock()
		err := s.closeErr
		s.closeMu.Unlock()
		return err
	default:
	}

	select {
	case <-done:
		s.closeMu.Lock()
		err := s.closeErr
		s.closeMu.Unlock()
		return err
	case <-ctx.Done():
		return wrapWaitContextErr(ctx.Err())
	}
}

func (s *Session) executeClose(ctx context.Context) error {
	// 1. Mark ResourcesClosing, cancel InternalContext, wake WhenIdle waiters with 503.
	s.core.BeginShutdown(errors.NewService("session-closed", 503, "", nil))
	if s.onClosing != nil {
		s.onClosing()
	}

	// 2. Abort & drain ALL live drivers and their post-turn drain goroutines.
	drainCtx := context.Background()
	drivers := s.snapshotDrivers()
	for _, d := range drivers {
		_ = d.StopForClose(drainCtx)
	}
	s.waitAllDrainsComplete(drainCtx)

	// 3. Cancel & drain singleflight compactor.
	s.compactor.Close()
	s.waitInFlightCompactionsDrained(drainCtx)

	// 4. Wait for all in-flight sideband/probe calls (cancelled via core.InternalContext).
	s.waitInFlightSidebandsDrained(drainCtx)

	// 5. Drain background task manager and tracked SessionCore goroutines.
	if s.background != nil {
		_ = s.background.DrainAll(drainCtx)
	}
	s.core.WaitBackground()

	// 6. Close InteractionChannel (cancels pending timers & subscriptions cleanly).
	s.interactions.Close()

	// 7. Mark Closed=true, clear memory overrides, close WatchHub, wake remaining waiters.
	s.core.FinalizeClosed()
	s.idleBroadcaster.Broadcast()

	// 8. Close Journal strictly AFTER every writer goroutine has exited.
	var firstErr error
	st, unlock := s.core.LockStateRaw()
	j := st.Journal
	unlock()
	if j != nil {
		if jErr := j.Close(); jErr != nil && firstErr == nil {
			firstErr = jErr
		}
	}

	// 9. Release session volume lock strictly AFTER Journal is closed.
	if s.lock != nil {
		if lErr := s.lock.Release(); lErr != nil && firstErr == nil {
			firstErr = lErr
		}
	}

	// 10. Invoke server unregister / post-close callback.
	if s.onClosed != nil {
		s.onClosed()
	}
	_ = ctx
	return firstErr
}

// CloseUnregisteredSync performs synchronous cleanup for an unregistered or failed-open Session
// (closing InteractionChannel, WatchHub, Journal, and releasing the VolumeLock without waiting
// on active network turns). Used by L5.2 AgentServer during open rollback.
func (s *Session) CloseUnregisteredSync() error {
	s.closeMu.Lock()
	if s.closeStarted {
		done := s.closeDone
		s.closeMu.Unlock()
		<-done
		s.closeMu.Lock()
		err := s.closeErr
		s.closeMu.Unlock()
		return err
	}
	s.closeStarted = true
	done := make(chan struct{})
	s.closeDone = done
	s.closeMu.Unlock()

	s.core.BeginShutdown(errors.NewService("session-closed", 503, "", nil))
	for _, d := range s.snapshotDrivers() {
		d.MarkClosedSynchronized()
	}
	s.compactor.Close()
	if s.background != nil {
		_ = s.background.DrainAll(context.Background())
	}
	s.core.WaitBackground()
	s.interactions.Close()
	s.core.FinalizeClosed()
	s.idleBroadcaster.Broadcast()

	var firstErr error
	st, unlock := s.core.LockStateRaw()
	j := st.Journal
	unlock()
	if j != nil {
		if err := j.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if s.lock != nil {
		if err := s.lock.Release(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	s.closeMu.Lock()
	s.closeErr = firstErr
	close(done)
	s.closeMu.Unlock()
	return firstErr
}

// ReserveForDeletion atomically reserves this Session for deletion by L5.2 AgentServer.
// Returns true if this caller won the reservation, or false if already reserved.
func (s *Session) ReserveForDeletion() bool {
	return s.deleteReserved.CompareAndSwap(false, true)
}

// IsDeleteReserved reports whether this Session has been reserved for deletion.
func (s *Session) IsDeleteReserved() bool {
	return s.deleteReserved.Load()
}

func (s *Session) waitAllDrainsComplete(ctx context.Context) {
	for {
		idleCh := s.idleBroadcaster.WaitChan()
		stateCh := s.core.StateNotifyCh()
		anyDraining := false
		for _, d := range s.snapshotDrivers() {
			if d.IsDraining() {
				anyDraining = true
				break
			}
		}
		if !anyDraining {
			return
		}
		select {
		case <-idleCh:
		case <-stateCh:
		case <-ctx.Done():
			return
		}
	}
}

func (s *Session) waitInFlightCompactionsDrained(ctx context.Context) {
	for {
		stateCh := s.core.StateNotifyCh()
		idleCh := s.idleBroadcaster.WaitChan()
		st, unlock := s.core.LockStateRaw()
		active := st.HasAnyInFlightCompaction() || s.compactor.HasInFlight()
		unlock()
		if !active {
			return
		}
		select {
		case <-stateCh:
		case <-idleCh:
		case <-ctx.Done():
			return
		}
	}
}

func (s *Session) waitInFlightSidebandsDrained(ctx context.Context) {
	for {
		stateCh := s.core.StateNotifyCh()
		idleCh := s.idleBroadcaster.WaitChan()
		st, unlock := s.core.LockStateRaw()
		active := st.HasAnyInFlightSideband()
		unlock()
		if !active {
			return
		}
		select {
		case <-stateCh:
		case <-idleCh:
		case <-ctx.Done():
			return
		}
	}
}

// LockStateRaw acquires SessionCore's raw commit mutex directly (for L5.2 AgentServer
// ascending session lock ordering in UpdateSurface) and returns an idempotent unlock function.
func (s *Session) LockStateRaw() (*host.SessionState, func()) {
	return s.core.LockStateRaw()
}

// SetColdOpenDrifted sets st.ColdOpenDrifted under SessionCore.mu (for L5.2 OpenSession).
func (s *Session) SetColdOpenDrifted(drifted bool) {
	st, unlock := s.core.LockStateRaw()
	st.ColdOpenDrifted = drifted
	unlock()
}

// ClearColdOpenDrifted clears st.ColdOpenDrifted under SessionCore.mu.
func (s *Session) ClearColdOpenDrifted() {
	s.SetColdOpenDrifted(false)
}

// IsColdOpenDrifted reports whether this session was opened cold in a drifted state and has not
// yet been rebound or rewound.
func (s *Session) IsColdOpenDrifted() bool {
	st, unlock := s.core.LockStateRaw()
	v := st.ColdOpenDrifted
	unlock()
	return v
}

// CaptureToolWatchStatesLocked snapshots effective per-conversation tool visibility across all
// non-closed conversations on the active branch (for `tools_changed` diffing under SessionCore.mu).
func (s *Session) CaptureToolWatchStatesLocked(st *host.SessionState) map[string]surface.ConversationToolsSnapshot {
	if st == nil || st.Journal == nil || st.Surface == nil {
		return nil
	}
	ws := st.Journal.WorkingSet()
	effSurface := surface.SingleEffectiveSurface(st.Surface)
	sessOv := st.SessionOverridesLayer()
	memOv := surface.EmptyOverridesLayer()
	if st.MemoryOverrides != nil {
		memOv = *st.MemoryOverrides
	}
	out := make(map[string]surface.ConversationToolsSnapshot)
	for _, cid := range sortedConversationIDs(ws) {
		convMap := st.GetConversation(cid)
		if convMap == nil || strField(convMap, "lifecycle") == string(records.LifecycleClosed) {
			continue
		}
		pk := strField(convMap, "profileKey")
		prof := st.Surface.ProfileMap[pk]
		if prof == nil {
			continue
		}
		convRec := conversationRecordFromMap(convMap)
		if convRec == nil {
			continue
		}
		compRec, _, _ := loadActiveCompactionView(ws, cid)
		hasBG := st.Background != nil && st.Background.HasActiveForConversation(cid)
		eval := tools.ResolveEffectiveTools(tools.ResolveToolsInput{
			Surface:           effSurface,
			Profile:           prof,
			Conversation:      convRec,
			SessionOverrides:  sessOv,
			MemoryOverrides:   memOv,
			Journal:           st.Journal,
			HasCompactionView: hasCompactEntry(compRec),
			HasActiveBGTask:   hasBG,
		})
		out[cid] = surface.SnapshotFromToolEval(eval)
	}
	return out
}

// EmitToolsChangedDiffLocked diffs per-conversation tool visibility against before and emits
// `tools_changed` WatchEvents via WatchHub while preserving `SessionCore.mu -> WatchHub.mu`.
func (s *Session) EmitToolsChangedDiffLocked(
	st *host.SessionState,
	before map[string]surface.ConversationToolsSnapshot,
) {
	if st == nil || st.Closed || st.ResourcesClosing || st.ResourcesClosed || st.WatchSink == nil || st.Surface == nil {
		return
	}
	after := s.CaptureToolWatchStatesLocked(st)
	gen := st.Surface.Generation
	ovRev := st.OverridesRev
	for _, cid := range slices.Sorted(maps.Keys(after)) {
		prev, existed := before[cid]
		if !existed {
			continue
		}
		if ev := surface.ComputeToolsChangedEvent(cid, gen, ovRev, prev, after[cid]); ev != nil {
			st.WatchSink.EmitTransient(ev)
		}
	}
}

// CaptureSkillWatchStatesLocked snapshots canonical visible skill descriptors per non-closed
// conversation on the active branch (for `skills_changed` diffing under SessionCore.mu).
func (s *Session) CaptureSkillWatchStatesLocked(st *host.SessionState) map[string]map[string][]byte {
	if st == nil || st.Journal == nil || st.Surface == nil {
		return nil
	}
	ws := st.Journal.WorkingSet()
	out := make(map[string]map[string][]byte)
	for _, cid := range sortedConversationIDs(ws) {
		convMap := st.GetConversation(cid)
		if convMap == nil || strField(convMap, "lifecycle") == string(records.LifecycleClosed) {
			continue
		}
		pk := strField(convMap, "profileKey")
		prof := st.Surface.ProfileMap[pk]
		if prof == nil {
			continue
		}
		out[cid] = surface.VisibleSkillDescriptors(prof, st.Surface.SkillMap)
	}
	return out
}

// EmitSkillsChangedDiffLocked diffs visible skill descriptors against before and emits
// `skills_changed` WatchEvents via WatchHub while preserving `SessionCore.mu -> WatchHub.mu`.
func (s *Session) EmitSkillsChangedDiffLocked(
	st *host.SessionState,
	before map[string]map[string][]byte,
) {
	if st == nil || st.Closed || st.ResourcesClosing || st.ResourcesClosed || st.WatchSink == nil || st.Surface == nil {
		return
	}
	after := s.CaptureSkillWatchStatesLocked(st)
	gen := st.Surface.Generation
	for _, cid := range slices.Sorted(maps.Keys(after)) {
		prev, existed := before[cid]
		if !existed {
			continue
		}
		added, updated, removed := surface.DiffSkillDescriptorMaps(prev, after[cid])
		if len(added) == 0 && len(updated) == 0 && len(removed) == 0 {
			continue
		}
		ev := observation.NewSkillsChangedEvent(cid, gen, added, updated, removed)
		st.WatchSink.EmitTransient(ev)
	}
}

// ApplySurfaceUpdateResultLocked installs newSnap onto st under SessionCore.mu, refreshes
// implementation compatibility diagnostics, and emits `tools_changed` & `skills_changed` diffs.
// Used by L5.2 AgentServer.UpdateSurface / SkillLoader.Reload.
func (s *Session) ApplySurfaceUpdateResultLocked(
	st *host.SessionState,
	newSnap *surface.HostSurfaceSnapshot,
	beforeTools map[string]surface.ConversationToolsSnapshot,
	beforeSkills map[string]map[string][]byte,
) error {
	if st == nil || st.Closed || st.ResourcesClosing || st.ResourcesClosed {
		return errors.NewService("session-closed", 503, "", nil)
	}
	st.Surface = newSnap
	if _, err := s.core.RefreshImplementationInfoLocked(st); err != nil {
		return err
	}
	if beforeTools != nil {
		s.EmitToolsChangedDiffLocked(st, beforeTools)
	}
	if beforeSkills != nil {
		s.EmitSkillsChangedDiffLocked(st, beforeSkills)
	}
	s.core.NotifyStateChange()
	return nil
}

// SessionSummary builds a live observation.SessionSummary from the session's current manifest state.
func (s *Session) SessionSummary() (observation.SessionSummary, error) {
	var out observation.SessionSummary
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		out = observation.SessionSummaryFromManifest(st.SessionID, true, st.Journal.ComputeSummary())
		return nil
	})
	return out, err
}

// ==================== Read-Only Projection Surface ====================

// View returns the live read-only SessionView (including implementation compatibility status,
// derived updatedAt, metadata, active branch, and active-branch conversations).
func (s *Session) View() (*observation.SessionView, error) {
	var view *observation.SessionView
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		var implStatus *host.ImplementationStatus
		if st.Surface != nil {
			status, sErr := s.core.ImplementationStatusLocked(st)
			if sErr != nil {
				return sErr
			}
			st.ImplementationInfo = status.Info
			st.Compatible = status.Compatible
			implStatus = &status
		}
		v, vErr := observation.BuildSessionView(st, implStatus)
		if vErr != nil {
			return vErr
		}
		view = v
		return nil
	})
	return view, err
}

// ImplementationInfo computes the live implementation compatibility diagnostics for this session.
func (s *Session) ImplementationInfo() (*host.ImplementationStatus, error) {
	var out host.ImplementationStatus
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		status, sErr := s.core.ImplementationStatusLocked(st)
		if sErr != nil {
			return sErr
		}
		st.ImplementationInfo = status.Info
		st.Compatible = status.Compatible
		out = status
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// Activity returns the zero-pread live session-wide ActivityView map.
func (s *Session) Activity() (observation.ActivityView, error) {
	var view observation.ActivityView
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		view = observation.BuildActivityView(st)
		s.overlayLiveDriverPhasesLocked(view)
		return nil
	})
	return view, err
}

// ConversationActivity returns the zero-pread live ActivityView filtered to conversationID
// (defaulting to current foreground when empty).
func (s *Session) ConversationActivity(conversationID string) (observation.ActivityView, error) {
	var view observation.ActivityView
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		cid := conversationID
		if cid == "" {
			cid = s.core.ForegroundConversationIDLocked(st)
		}
		v, err := observation.BuildActivityViewForConversation(st, cid)
		if err != nil {
			return err
		}
		s.overlayLiveDriverPhasesLocked(v)
		view = v
		return nil
	})
	return view, err
}

func (s *Session) overlayLiveDriverPhasesLocked(view map[string]any) {
	convs, ok := view["conversations"].([]map[string]any)
	if !ok || len(convs) == 0 {
		return
	}
	s.driversMu.Lock()
	defer s.driversMu.Unlock()
	for _, c := range convs {
		cid := strField(c, "conversationId")
		if d := s.drivers[cid]; d != nil && d.IsRunning() {
			c["phase"] = string(d.Phase())
		}
	}
}

// Conversations returns the ConversationRegistry bound to this Session.
func (s *Session) Conversations() *ConversationRegistry {
	return &ConversationRegistry{session: s}
}

// Conversation returns a ConversationHandle for conversationID (empty defaults to current
// foreground conversation), validating existence on the active branch.
func (s *Session) Conversation(conversationID string) (*ConversationHandle, error) {
	return s.Conversations().Get(conversationID)
}

// Branches returns all timeline branch summaries ordered deterministically.
func (s *Session) Branches() ([]observation.BranchSummary, error) {
	var out []observation.BranchSummary
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		b, bErr := observation.Branches(st.Journal)
		if bErr != nil {
			return bErr
		}
		out = b
		return nil
	})
	return out, err
}

// Turns returns all turns for conversationID (empty defaults to foreground) on the active branch,
// with read-time 15-code retryable/details projection applied.
func (s *Session) Turns(conversationID string) ([]map[string]any, error) {
	return s.TurnsInBranch("", conversationID)
}

// TurnsInBranch returns all turns for conversationID on branchID (empty defaults to active branch).
func (s *Session) TurnsInBranch(branchID, conversationID string) ([]map[string]any, error) {
	var out []map[string]any
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		cid := conversationID
		if cid == "" && branchID == "" {
			cid = s.core.ForegroundConversationIDLocked(st)
		}
		list, tErr := observation.TurnsInBranch(st.Journal, branchID, cid)
		if tErr != nil {
			return tErr
		}
		out = list
		return nil
	})
	return out, err
}

// Messages loads all committed messages for conversationID (empty defaults to foreground) on the
// active branch.
func (s *Session) Messages(conversationID string) ([]map[string]any, error) {
	var out []map[string]any
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		cid := conversationID
		if cid == "" {
			cid = s.core.ForegroundConversationIDLocked(st)
		}
		if st.GetConversation(cid) == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{
				"conversationId": cid,
			})
		}
		msgs, mErr := st.Journal.LoadConversationMessages(cid)
		if mErr != nil {
			return mErr
		}
		out = msgs
		return nil
	})
	return out, err
}

// MessagesPage queries a branch-aware, byte-budgeted lazy page of messages.
func (s *Session) MessagesPage(query observation.MessagesPageQuery, opts observation.MessagesPageOptions) (*observation.MessagesPage, error) {
	var page *observation.MessagesPage
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		p, pErr := observation.QueryMessagesPage(st.Journal, query, opts)
		if pErr != nil {
			return pErr
		}
		page = p
		return nil
	})
	return page, err
}

// MessageSummaries returns compact message metadata summaries with zero body preads.
func (s *Session) MessageSummaries(opts observation.MessageSummariesOptions) (*observation.MessageSummaryPage, error) {
	var page *observation.MessageSummaryPage
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		p, pErr := observation.MessageSummaries(st.Journal, opts)
		if pErr != nil {
			return pErr
		}
		page = p
		return nil
	})
	return page, err
}

// TaskBoard returns the current durable TaskBoardRecord for conversationID (empty defaults to
// foreground), or nil when no task board has been created yet.
func (s *Session) TaskBoard(conversationID string) (*records.TaskBoardRecord, error) {
	var board *records.TaskBoardRecord
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		cid := conversationID
		if cid == "" {
			cid = s.core.ForegroundConversationIDLocked(st)
		}
		if st.GetConversation(cid) == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{
				"conversationId": cid,
			})
		}
		b, bErr := taskboard.LoadBoard(st.Journal, cid)
		if bErr != nil {
			return bErr
		}
		board = b
		return nil
	})
	return board, err
}

// LastResponse returns the latest completed turn response for conversationID (empty defaults to
// foreground) using an O(1) lookup, or nil if no completed turn exists.
func (s *Session) LastResponse(conversationID string) (map[string]any, error) {
	var resp map[string]any
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		cid := conversationID
		if cid == "" {
			cid = s.core.ForegroundConversationIDLocked(st)
		}
		if st.GetConversation(cid) == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{
				"conversationId": cid,
			})
		}
		r, rErr := observation.LastResponseFromJournal(st.Journal, cid)
		if rErr != nil {
			return rErr
		}
		resp = r
		return nil
	})
	return resp, err
}

// ToolFacts returns all tool call facts for conversationID (empty returns all conversations) on
// the active branch with default options (zero artifacts/ disk reads).
func (s *Session) ToolFacts(conversationID string) ([]map[string]any, error) {
	return s.ToolFactsInBranch("", conversationID, observation.ToolFactsOptions{})
}

// ToolFactsWithOptions returns filtered/paginated tool call facts on the active branch.
func (s *Session) ToolFactsWithOptions(conversationID string, opts observation.ToolFactsOptions) ([]map[string]any, error) {
	return s.ToolFactsInBranch("", conversationID, opts)
}

// ToolFactsInBranch returns indexed, branch-aware tool call facts.
func (s *Session) ToolFactsInBranch(branchID, conversationID string, opts observation.ToolFactsOptions) ([]map[string]any, error) {
	var out []map[string]any
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		if opts.ArtifactsDir == "" {
			opts.ArtifactsDir = st.ArtifactsDir
		}
		facts, fErr := observation.ToolFactsInBranch(st.Journal, branchID, conversationID, opts)
		if fErr != nil {
			return fErr
		}
		out = facts
		return nil
	})
	return out, err
}

// ToolFactsByRefs performs deduplicated batch O(k) tool call fact lookups by callRefs.
func (s *Session) ToolFactsByRefs(branchID string, callRefs []string, opts observation.ToolFactsByRefsOptions) (*observation.ToolFactsByRefsResult, error) {
	var out *observation.ToolFactsByRefsResult
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		if opts.ArtifactsDir == "" {
			opts.ArtifactsDir = st.ArtifactsDir
		}
		res, fErr := observation.ToolFactsByRefs(st.Journal, branchID, callRefs, opts)
		if fErr != nil {
			return fErr
		}
		out = res
		return nil
	})
	return out, err
}

// ToolValue hydrates the full tool result payload for callRef on the active branch.
func (s *Session) ToolValue(callRef string) (any, error) {
	return s.ToolValueInBranch("", callRef)
}

// ToolValueInBranch hydrates the full tool result payload for callRef on branchID.
func (s *Session) ToolValueInBranch(branchID, callRef string) (any, error) {
	var out any
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		val, vErr := observation.ToolValueInBranch(st.Journal, branchID, callRef, st.ArtifactsDir)
		if vErr != nil {
			return vErr
		}
		out = val
		return nil
	})
	return out, err
}

// ArtifactSource resolves branch-scoped artifact provenance purely from SecondaryMetaIndex
// with zero disk reads. Returns (nil, nil) if unowned on branchID.
func (s *Session) ArtifactSource(branchID, artifactRef string) (*observation.ArtifactSource, error) {
	var out *observation.ArtifactSource
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		src, sErr := observation.ResolveArtifactSource(st.Journal, branchID, artifactRef)
		if sErr != nil {
			return sErr
		}
		out = src
		return nil
	})
	return out, err
}

// ReadArtifact performs branch-scoped, symlink-safe, full-file SHA-256-verified artifact slicing.
func (s *Session) ReadArtifact(branchID, artifactRef string, opts observation.ReadArtifactOptions) (*observation.ArtifactSlice, error) {
	var out *observation.ArtifactSlice
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		if opts.ArtifactsDir == "" {
			opts.ArtifactsDir = st.ArtifactsDir
		}
		sl, rErr := observation.ReadArtifact(st.Journal, branchID, artifactRef, opts)
		if rErr != nil {
			return rErr
		}
		out = sl
		return nil
	})
	return out, err
}

// UsageQuery projects aggregated token usage filtered by query (branch, conversation, turn, purpose).
func (s *Session) UsageQuery(query records.UsageQuery) (*records.UsageReport, error) {
	var out *records.UsageReport
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		rep, uErr := observation.UsageQuery(st.Journal, query)
		if uErr != nil {
			return uErr
		}
		out = rep
		return nil
	})
	return out, err
}

// Usage returns the full session usage report on the active branch.
func (s *Session) Usage() (*records.UsageReport, error) {
	return s.UsageQuery(records.UsageQuery{})
}

// Context projects the full read-only context view (calibrated budget, compaction view, and
// logical closedUnits) for conversationID (empty defaults to foreground).
func (s *Session) Context(conversationID string) (*ContextView, error) {
	var out ContextView
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		cid := conversationID
		if cid == "" {
			cid = s.core.ForegroundConversationIDLocked(st)
		}
		effSurface := surface.SingleEffectiveSurface(st.Surface)
		if d := s.DriverIfExists(cid); d != nil {
			if pinned := d.ActivePinnedCore(); pinned != nil && pinned != st.Surface {
				effSurface = surface.PinnedEffectiveSurface(pinned, st.Surface)
			}
		}
		cv, cErr := projectContextFullLocked(s.core, st, cid, effSurface)
		if cErr != nil {
			return cErr
		}
		out = cv
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// ContextBudget projects the pure-memory calibrated ContextBudgetView for conversationID
// (empty defaults to foreground) using ResolveActiveBindingWithFallbackLocked(PhaseExecution)
// without mutating the journal.
func (s *Session) ContextBudget(conversationID string) (*ContextBudgetView, error) {
	var out ContextBudgetView
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		cid := conversationID
		if cid == "" {
			cid = s.core.ForegroundConversationIDLocked(st)
		}
		effSurface := surface.SingleEffectiveSurface(st.Surface)
		if d := s.DriverIfExists(cid); d != nil {
			if pinned := d.ActivePinnedCore(); pinned != nil && pinned != st.Surface {
				effSurface = surface.PinnedEffectiveSurface(pinned, st.Surface)
			}
		}
		bv, _, _, bErr := projectContextBudgetLocked(s.core, st, cid, effSurface)
		if bErr != nil {
			return bErr
		}
		out = bv
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// ensureConversationNotEmpty resolves an empty cid to the session's foreground conversation ID.
func (s *Session) resolveConversationIDLocked(st *host.SessionState, conversationID string) string {
	if strings.TrimSpace(conversationID) != "" {
		return conversationID
	}
	return s.core.ForegroundConversationIDLocked(st)
}

// ResolveArtifactsDir returns the resolved artifacts directory path for this session.
func (s *Session) ResolveArtifactsDir() string {
	st, unlock := s.core.LockStateRaw()
	dir := observation.ResolveArtifactsDir(st.Journal, st.ArtifactsDir)
	unlock()
	return dir
}

// EffectiveLimitsLocked returns the current effective profile limits for profileID under lock.
func (s *Session) EffectiveLimitsLocked(st *host.SessionState, profileID string) (string, error) {
	prof, err := s.core.GetProfileLocked(st, profileID)
	if err != nil {
		return "", err
	}
	return cmp.Or(prof.ID, profileID), nil
}
