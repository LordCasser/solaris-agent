package host

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/errorpolicy"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// PendingSpawnBinding records an in-flight `conversation_spawn` target binding reservation
// checked by AgentServer.UpdateSurface to prevent retiring an in-flight spawn target model
// or narrowing its effort regardless of BindingFallbackPolicy.
type PendingSpawnBinding struct {
	ProfileKey string
	Model      string
	Effort     *string
}

// Clone returns an independent copy of PendingSpawnBinding.
func (b PendingSpawnBinding) Clone() PendingSpawnBinding {
	var eff *string
	if b.Effort != nil {
		v := *b.Effort
		eff = &v
	}
	return PendingSpawnBinding{
		ProfileKey: b.ProfileKey,
		Model:      b.Model,
		Effort:     eff,
	}
}

// EffectiveBindingResult holds the resolved active model/effort/maxOutputTokens binding
// returned by ResolveActiveBindingWithFallbackLocked.
type EffectiveBindingResult struct {
	ConversationID           string
	ProfileID                string
	Profile                  *definitions.ProfileDefinition
	Phase                    surface.BindingFallbackPhase
	Model                    string
	Effort                   *string
	StoredMaxOutputTokens    *uint64
	EffectiveMaxOutputTokens uint64
	FallbackReason           *surface.BindingFallbackReason
	UpdatedActiveBinding     map[string]any
	Changed                  bool
	CatalogModel             surface.CatalogModel
}

// ImplementationStatus captures both the structural version-7 ImplementationInfo and
// active-branch compatibility diagnostics against a HostSurfaceSnapshot.
type ImplementationStatus struct {
	BoundHash                 string
	AvailableHash             string
	Compatible                bool
	Info                      surface.ImplementationInfo
	MissingProfiles           []string
	InvalidModels             []map[string]any
	InvalidEfforts            []map[string]any
	InvalidFallbackBindings   []map[string]any
	MissingInstructionPresets []map[string]any
	MissingSettlePresets      []map[string]any
}

// ToMap serializes ImplementationStatus to the canonical cross-language JSON view.
func (s ImplementationStatus) ToMap() map[string]any {
	out := map[string]any{
		"boundHash":     s.BoundHash,
		"availableHash": s.AvailableHash,
		"compatible":    s.Compatible,
	}
	if len(s.MissingProfiles) > 0 {
		out["missingProfiles"] = slices.Clone(s.MissingProfiles)
	}
	if len(s.InvalidModels) > 0 {
		out["invalidModels"] = cloneMapSlice(s.InvalidModels)
	}
	if len(s.InvalidEfforts) > 0 {
		out["invalidEfforts"] = cloneMapSlice(s.InvalidEfforts)
	}
	if len(s.InvalidFallbackBindings) > 0 {
		out["invalidFallbackBindings"] = cloneMapSlice(s.InvalidFallbackBindings)
	}
	if len(s.MissingInstructionPresets) > 0 {
		out["missingInstructionPresets"] = cloneMapSlice(s.MissingInstructionPresets)
	}
	if len(s.MissingSettlePresets) > 0 {
		out["missingSettlePresets"] = cloneMapSlice(s.MissingSettlePresets)
	}
	return out
}

// SessionState holds the commit-locked synchronous runtime state of one Session.
// Protected strictly by SessionCore.mu — NEVER held across network I/O, disk scans,
// waits, or unlocked external host callbacks.
type SessionState struct {
	SessionID         string
	DataDir           string
	ArtifactsDir      string
	Journal           *storage.Journal
	Surface           *surface.HostSurfaceSnapshot
	BindingFallback   surface.BindingFallbackPolicy
	ModelErrorPolicy  errorpolicy.ModelErrorPolicy
	Protocol          wire.Protocol
	ResolveCredential func(ctx context.Context, ref string) (string, error)
	ResolveSpawn      definitions.ResolveSpawnFn
	InFlightTools     *surface.InFlightToolTracker

	Compatible         bool
	ColdOpenDrifted    bool
	ImplementationInfo surface.ImplementationInfo

	Closed           bool
	ResourcesClosing bool
	ResourcesClosed  bool

	LimitOverrides                map[string]*uint64
	PendingDirectiveSeq           uint64
	PendingBindingFallbackReasons map[string]string

	ClosingConversations       map[string]int
	PendingSpawnIDs            map[string]struct{}
	PendingSpawnProfiles       map[string]int
	PendingSpawnCountsByParent map[string]int
	PendingSpawnBindings       map[string]PendingSpawnBinding
	pendingSpawnParents        map[string]string

	InFlightSidebands   map[string]int
	InFlightCompactions map[string]int
	ActiveDrivers       map[string]bool

	SessionOverrides *records.SessionOverridesRecord
	MemoryOverrides  *surface.OverridesLayer
	OverridesRev     uint64

	Background            *scheduler.BackgroundTaskManager
	WatchSink             WatchEventSink
	InteractionNotifyHook func(interactionID string)
}

// EnsureMapsInitialized initializes any nil maps on SessionState so locked helpers
// can safely read and mutate them.
func (st *SessionState) EnsureMapsInitialized() {
	if st == nil {
		return
	}
	if st.LimitOverrides == nil {
		st.LimitOverrides = make(map[string]*uint64)
	}
	if st.PendingBindingFallbackReasons == nil {
		st.PendingBindingFallbackReasons = make(map[string]string)
	}
	if st.ClosingConversations == nil {
		st.ClosingConversations = make(map[string]int)
	}
	if st.PendingSpawnIDs == nil {
		st.PendingSpawnIDs = make(map[string]struct{})
	}
	if st.PendingSpawnProfiles == nil {
		st.PendingSpawnProfiles = make(map[string]int)
	}
	if st.PendingSpawnCountsByParent == nil {
		st.PendingSpawnCountsByParent = make(map[string]int)
	}
	if st.PendingSpawnBindings == nil {
		st.PendingSpawnBindings = make(map[string]PendingSpawnBinding)
	}
	if st.pendingSpawnParents == nil {
		st.pendingSpawnParents = make(map[string]string)
	}
	if st.InFlightSidebands == nil {
		st.InFlightSidebands = make(map[string]int)
	}
	if st.InFlightCompactions == nil {
		st.InFlightCompactions = make(map[string]int)
	}
	if st.ActiveDrivers == nil {
		st.ActiveDrivers = make(map[string]bool)
	}
	if st.MemoryOverrides == nil {
		empty := surface.EmptyOverridesLayer()
		st.MemoryOverrides = &empty
	}
}

// IsInMemoryConversationClosing reports whether cid currently has an active in-memory close barrier.
func (st *SessionState) IsInMemoryConversationClosing(cid string) bool {
	return st != nil && st.ClosingConversations[cid] > 0
}

// HasInMemoryClosingConversations reports whether any conversation currently has an in-memory close barrier.
func (st *SessionState) HasInMemoryClosingConversations() bool {
	if st == nil {
		return false
	}
	for _, cnt := range st.ClosingConversations {
		if cnt > 0 {
			return true
		}
	}
	return false
}

// IsConversationClosing reports whether cid is blocked by an in-memory close barrier OR a durable
// active `subtree-close:<rootId>` ancestor barrier.
func (st *SessionState) IsConversationClosing(cid string) bool {
	if st == nil || cid == "" {
		return false
	}
	if st.IsInMemoryConversationClosing(cid) {
		return true
	}
	if st.Journal == nil {
		return false
	}
	return records.IsUnderActiveSubtreeClose(st.Journal.WorkingSet(), cid)
}

// HasAnyClosingConversations reports whether any conversation is in-memory closing OR under an
// active durable `subtree-close:*` barrier.
func (st *SessionState) HasAnyClosingConversations() bool {
	if st == nil {
		return false
	}
	if st.HasInMemoryClosingConversations() {
		return true
	}
	if st.Journal == nil {
		return false
	}
	return len(records.ActiveSubtreeCloseRoots(st.Journal.WorkingSet())) > 0
}

// GetConversation returns a deep clone of `conversation:<cid>` from workingSet, or nil if absent.
func (st *SessionState) GetConversation(cid string) map[string]any {
	if st == nil || st.Journal == nil || cid == "" {
		return nil
	}
	obj, ok := st.Journal.WorkingSet()[records.ConversationKey(cid)].(map[string]any)
	if !ok || obj == nil {
		return nil
	}
	return cloneMap(obj)
}

// IsConvRecordClosedOrClosing reports whether conv has lifecycle == "closed" or cid is closing.
func (st *SessionState) IsConvRecordClosedOrClosing(cid string, conv map[string]any) bool {
	if conv != nil {
		if lc, _ := conv["lifecycle"].(string); lc == string(records.LifecycleClosed) {
			return true
		}
	}
	return st.IsConversationClosing(cid)
}

// IsConversationClosedOrClosing reports whether cid is closed or closing.
func (st *SessionState) IsConversationClosedOrClosing(cid string) bool {
	if st.IsConversationClosing(cid) {
		return true
	}
	if st == nil || st.Journal == nil || cid == "" {
		return false
	}
	if obj, ok := st.Journal.WorkingSet()[records.ConversationKey(cid)].(map[string]any); ok && obj != nil {
		if lc, _ := obj["lifecycle"].(string); lc == string(records.LifecycleClosed) {
			return true
		}
	}
	return false
}

// HasInFlightSideband reports whether cid currently has at least one in-flight sideband or probe run.
func (st *SessionState) HasInFlightSideband(cid string) bool {
	return st != nil && st.InFlightSidebands[cid] > 0
}

// HasAnyInFlightSideband reports whether any conversation has an in-flight sideband or probe run.
func (st *SessionState) HasAnyInFlightSideband() bool {
	if st == nil {
		return false
	}
	for _, cnt := range st.InFlightSidebands {
		if cnt > 0 {
			return true
		}
	}
	return false
}

// HasInFlightCompaction reports whether cid currently has an in-flight compaction run.
func (st *SessionState) HasInFlightCompaction(cid string) bool {
	return st != nil && st.InFlightCompactions[cid] > 0
}

// HasAnyInFlightCompaction reports whether any conversation has an in-flight compaction run.
func (st *SessionState) HasAnyInFlightCompaction() bool {
	if st == nil {
		return false
	}
	for _, cnt := range st.InFlightCompactions {
		if cnt > 0 {
			return true
		}
	}
	return false
}

// IsDriverActive reports whether cid currently has an active turn driver registered.
func (st *SessionState) IsDriverActive(cid string) bool {
	return st != nil && st.ActiveDrivers[cid]
}

// HasAnyActiveDriver reports whether any conversation currently has an active turn driver registered.
func (st *SessionState) HasAnyActiveDriver() bool {
	if st == nil {
		return false
	}
	for _, active := range st.ActiveDrivers {
		if active {
			return true
		}
	}
	return false
}

// IsConversationBusyInMemory reports whether cid has any live in-memory activity that
// blocks single-conversation `WhenIdle(ctx)`: active driver, in-memory close barrier,
// in-flight sideband/probe, or in-flight compaction.
func (st *SessionState) IsConversationBusyInMemory(cid string) bool {
	if st == nil || cid == "" {
		return false
	}
	return st.IsDriverActive(cid) ||
		st.IsInMemoryConversationClosing(cid) ||
		st.HasInFlightSideband(cid) ||
		st.HasInFlightCompaction(cid)
}

// SessionOverridesLayer returns the persisted Layer-2 session tool/group overrides.
func (st *SessionState) SessionOverridesLayer() surface.OverridesLayer {
	if st == nil {
		return surface.EmptyOverridesLayer()
	}
	if st.Journal != nil {
		if raw, ok := st.Journal.WorkingSet()[records.SessionOverridesKey]; ok && raw != nil {
			if layer, err := surface.OverridesLayerFromJSON(raw); err == nil {
				return layer
			}
		}
	}
	if st.SessionOverrides != nil {
		out := surface.EmptyOverridesLayer()
		for k, v := range st.SessionOverrides.ToolGroups {
			if stVal, ok := surface.ParseToolOverrideState(v); ok && stVal != surface.ToolOverrideInherit {
				out.ToolGroups[k] = stVal
			}
		}
		for k, v := range st.SessionOverrides.Tools {
			if stVal, ok := surface.ParseToolOverrideState(v); ok && stVal != surface.ToolOverrideInherit {
				out.Tools[k] = stVal
			}
		}
		return out
	}
	return surface.EmptyOverridesLayer()
}

// EffectiveOverridesLayer returns the merged Layer-3 (Memory) > Layer-2 (Session) overrides view.
func (st *SessionState) EffectiveOverridesLayer() surface.OverridesLayer {
	sess := st.SessionOverridesLayer()
	if st == nil || st.MemoryOverrides == nil {
		return sess
	}
	return surface.MergeOverridesLayers(sess, *st.MemoryOverrides)
}

// EffectiveLimits computes the effective ProfileLimits merging profile defaults,
// SessionState.LimitOverrides, and persisted `session:meta.limitOverrides`
// (preserving explicit `maxSessionTokens: null` clearing the profile cap).
func (st *SessionState) EffectiveLimits(profile *definitions.ProfileDefinition) definitions.ProfileLimits {
	if profile == nil {
		return definitions.ProfileLimits{}
	}
	lim := profile.Limits
	if st == nil {
		return lim
	}
	merged := make(map[string]*uint64, len(st.LimitOverrides)+4)
	for k, v := range st.LimitOverrides {
		merged[k] = cloneUint64Ptr(v)
	}
	if st.Journal != nil {
		if meta, ok := st.Journal.WorkingSet()[records.SessionMetaKey].(map[string]any); ok && meta != nil {
			if lo, ok := meta["limitOverrides"].(map[string]any); ok {
				for k, v := range lo {
					if v == nil && k == "maxSessionTokens" {
						merged[k] = nil
					} else if n, valid := util.ParseSafeNonNegInt(v); valid {
						cp := n
						merged[k] = &cp
					}
				}
			}
			if rawMax, exists := meta["maxSessionTokens"]; exists {
				if rawMax == nil {
					merged["maxSessionTokens"] = nil
				} else if n, valid := util.ParseSafeNonNegInt(rawMax); valid {
					cp := n
					merged["maxSessionTokens"] = &cp
				}
			}
		}
	}
	if v, ok := merged["maxTurnSteps"]; ok && v != nil {
		lim.MaxTurnSteps = cloneUint64Ptr(v)
	}
	if v, ok := merged["maxTurnModelCalls"]; ok && v != nil {
		lim.MaxTurnModelCalls = cloneUint64Ptr(v)
	}
	if v, ok := merged["maxTurnToolCalls"]; ok && v != nil {
		lim.MaxTurnToolCalls = cloneUint64Ptr(v)
	}
	if v, ok := merged["turnDurationMs"]; ok && v != nil {
		lim.TurnDurationMS = cloneUint64Ptr(v)
	}
	if v, ok := merged["maxQueuedInputs"]; ok && v != nil {
		n := int(*v)
		lim.MaxQueuedInputs = &n
	}
	if v, ok := merged["streamIdleTimeoutMs"]; ok && v != nil {
		lim.StreamIdleTimeoutMS = cloneUint64Ptr(v)
	}
	if v, ok := merged["toolExecutionTimeoutMs"]; ok && v != nil {
		lim.ToolExecutionTimeoutMS = cloneUint64Ptr(v)
	}
	if v, ok := merged["maxSessionTokens"]; ok {
		lim.MaxSessionTokens = cloneUint64Ptr(v)
	}
	return lim
}

// SessionCoreConfig configures a new Layer 4 SessionCore.
type SessionCoreConfig struct {
	SessionID             string
	DataDir               string
	ArtifactsDir          string
	Journal               *storage.Journal
	Surface               *surface.HostSurfaceSnapshot
	BindingFallback       surface.BindingFallbackPolicy
	ModelErrorPolicy      errorpolicy.ModelErrorPolicy
	Protocol              wire.Protocol
	ResolveCredential     func(ctx context.Context, ref string) (string, error)
	ResolveSpawn          definitions.ResolveSpawnFn
	InFlightTools         *surface.InFlightToolTracker
	Background            *scheduler.BackgroundTaskManager
	MaxBackgroundTasks    int
	WatchSink             WatchEventSink
	InteractionNotifyHook func(interactionID string)
	IsColdOpen            bool
}

type watchSinkHolder struct {
	sink WatchEventSink
}

// SessionCore is the Layer 4 short-locked session state & commit coordinator wrapped by
// Layer 5 `internal/session.Session`.
type SessionCore struct {
	mu               sync.Mutex
	state            *SessionState
	watchSink        atomic.Pointer[watchSinkHolder]
	closedOrClosing  atomic.Bool
	stateBroadcaster *scheduler.Broadcaster
	closeOnce        sync.Once
	internalCtx      context.Context
	internalCancel   context.CancelCauseFunc
	bgWG             sync.WaitGroup
}

// NewSessionCore constructs an initialized SessionCore, evaluating initial cold-open
// implementation drift (`PhaseOpen`) vs live compatibility (`PhaseExecution`).
func NewSessionCore(cfg SessionCoreConfig) (*SessionCore, error) {
	if cfg.Journal == nil {
		return nil, errors.NewService("invalid-server-config", 400, "nil journal", nil)
	}

	policy := cfg.BindingFallback
	if policy.Mode == "" {
		var err error
		policy, err = surface.ValidateBindingFallbackPolicy(policy)
		if err != nil {
			return nil, err
		}
	}

	errPolicy, err := errorpolicy.ValidateModelErrorPolicy(&cfg.ModelErrorPolicy)
	if err != nil {
		return nil, err
	}

	inFlight := cfg.InFlightTools
	if inFlight == nil {
		inFlight = surface.NewInFlightToolTracker()
	}

	bg := cfg.Background
	if bg == nil {
		maxBG := cfg.MaxBackgroundTasks
		if maxBG <= 0 {
			maxBG = resolveInitialMaxBackgroundTasks(cfg.Journal.WorkingSet(), cfg.Surface)
		}
		bg = scheduler.NewBackgroundTaskManager(maxBG)
	}

	var sessOverrides *records.SessionOverridesRecord
	if rawOv, ok := cfg.Journal.WorkingSet()[records.SessionOverridesKey].(map[string]any); ok && rawOv != nil {
		if parsed, err := parseSessionOverridesRecord(rawOv); err == nil {
			sessOverrides = parsed
		}
	}

	emptyMem := surface.EmptyOverridesLayer()
	st := &SessionState{
		SessionID:                     cfg.SessionID,
		DataDir:                       cfg.DataDir,
		ArtifactsDir:                  cfg.ArtifactsDir,
		Journal:                       cfg.Journal,
		Surface:                       cfg.Surface,
		BindingFallback:               policy,
		ModelErrorPolicy:              errPolicy,
		Protocol:                      cfg.Protocol,
		ResolveCredential:             cfg.ResolveCredential,
		ResolveSpawn:                  cfg.ResolveSpawn,
		InFlightTools:                 inFlight,
		Compatible:                    true,
		ColdOpenDrifted:               false,
		LimitOverrides:                make(map[string]*uint64),
		PendingDirectiveSeq:           cfg.Journal.MaxPendingDirectiveSeq(),
		PendingBindingFallbackReasons: make(map[string]string),
		ClosingConversations:          make(map[string]int),
		PendingSpawnIDs:               make(map[string]struct{}),
		PendingSpawnProfiles:          make(map[string]int),
		PendingSpawnCountsByParent:    make(map[string]int),
		PendingSpawnBindings:          make(map[string]PendingSpawnBinding),
		pendingSpawnParents:           make(map[string]string),
		InFlightSidebands:             make(map[string]int),
		InFlightCompactions:           make(map[string]int),
		ActiveDrivers:                 make(map[string]bool),
		SessionOverrides:              sessOverrides,
		MemoryOverrides:               &emptyMem,
		Background:                    bg,
		WatchSink:                     cfg.WatchSink,
		InteractionNotifyHook:         cfg.InteractionNotifyHook,
	}

	if cfg.Surface != nil {
		phase := surface.PhaseExecution
		if cfg.IsColdOpen {
			phase = surface.PhaseOpen
		}
		status, err := ComputeImplementationStatus(
			cfg.Journal.WorkingSet(),
			cfg.Surface,
			policy,
			cfg.SessionID,
			phase,
		)
		if err != nil {
			return nil, err
		}
		st.ImplementationInfo = status.Info
		st.Compatible = status.Compatible
		if cfg.IsColdOpen && !status.Compatible {
			st.ColdOpenDrifted = true
		}
	}

	intCtx, intCancel := context.WithCancelCause(context.Background())
	core := &SessionCore{
		state:            st,
		stateBroadcaster: scheduler.NewBroadcaster(),
		internalCtx:      intCtx,
		internalCancel:   intCancel,
	}
	if cfg.WatchSink != nil {
		core.watchSink.Store(&watchSinkHolder{sink: cfg.WatchSink})
	}
	return core, nil
}

// SessionID returns the session identifier.
func (c *SessionCore) SessionID() string {
	c.mu.Lock()
	id := c.state.SessionID
	c.mu.Unlock()
	return id
}

// InternalContext returns the session-scoped internal cancellation context bound to SessionCore.
func (c *SessionCore) InternalContext() context.Context {
	return c.internalCtx
}

// CancelInternal cancels the session's internal context with cause.
func (c *SessionCore) CancelInternal(cause error) {
	c.internalCancel(cause)
}

// Go spawns a tracked background goroutine bound to InternalContext with panic recovery.
func (c *SessionCore) Go(fn func(ctx context.Context)) {
	if fn == nil {
		return
	}
	c.bgWG.Add(1)
	go func() {
		defer c.bgWG.Done()
		defer func() {
			_ = recover()
		}()
		fn(c.internalCtx)
	}()
}

// WaitBackground blocks until all goroutines launched via Go have exited.
func (c *SessionCore) WaitBackground() {
	c.bgWG.Wait()
}

// LockStateRaw acquires SessionCore's commit mutex directly (for AgentServer.UpdateSurface
// ascending session lock ordering and Session.Close finalization) and returns an idempotent
// unlock function.
func (c *SessionCore) LockStateRaw() (*SessionState, func()) {
	c.mu.Lock()
	return c.state, sync.OnceFunc(func() {
		c.mu.Unlock()
	})
}

// WithState runs fn synchronously under SessionCore's short commit lock, enforcing open session
// state (`503 session-closed` when Closed, ResourcesClosing, or ResourcesClosed) and installing
// the hybrid reentrancy guard so reentrant UpdateSurface/SetOverrides/SkillLoader.Reload calls
// fail fast with `409 reentrant-surface-update`.
func (c *SessionCore) WithState(ctx context.Context, fn func(st *SessionState) error) error {
	_ = surface.WithCommitLock(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	exitScope := surface.EnterCommitCallbackScope()
	defer exitScope()

	if c.state.Closed || c.state.ResourcesClosing || c.state.ResourcesClosed {
		return errors.NewService("session-closed", 503, "", nil)
	}
	return fn(c.state)
}

// WithStateCtx runs fn synchronously under SessionCore's short commit lock, passing a context
// carrying the O(1) commit-lock marker (`surface.WithCommitLock(ctx)`) alongside the active
// goroutine callback scope.
func (c *SessionCore) WithStateCtx(ctx context.Context, fn func(lockCtx context.Context, st *SessionState) error) error {
	lockCtx := surface.WithCommitLock(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	exitScope := surface.EnterCommitCallbackScope()
	defer exitScope()

	if c.state.Closed || c.state.ResourcesClosing || c.state.ResourcesClosed {
		return errors.NewService("session-closed", 503, "", nil)
	}
	return fn(lockCtx, c.state)
}

// WithStateForShutdown runs fn synchronously under SessionCore's commit lock ONLY for exiting
// goroutines' `defer` cleanup during the `ResourcesClosing` drain window BEFORE `st.Closed = true`.
// Rejects with `503 session-closed` once `st.Closed` or `st.ResourcesClosed` is finalized.
func (c *SessionCore) WithStateForShutdown(fn func(st *SessionState) error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	exitScope := surface.EnterCommitCallbackScope()
	defer exitScope()

	if c.state.Closed || c.state.ResourcesClosed {
		return errors.NewService("session-closed", 503, "", nil)
	}
	return fn(c.state)
}

// BeginShutdown marks `ResourcesClosing = true`, cancels InternalContext, and wakes all
// `StateNotifyCh()` waiters (such as `WhenIdle`) immediately so they observe `503 session-closed`
// while exiting goroutines remain permitted to clean up via `WithStateForShutdown`.
// Returns true if this call initiated the transition.
func (c *SessionCore) BeginShutdown(cause error) bool {
	c.mu.Lock()
	if c.state.Closed || c.state.ResourcesClosing || c.state.ResourcesClosed {
		c.mu.Unlock()
		return false
	}
	c.state.ResourcesClosing = true
	c.closedOrClosing.Store(true)
	c.mu.Unlock()

	if cause == nil {
		cause = errors.NewService("session-closed", 503, "", nil)
	}
	c.internalCancel(cause)
	c.NotifyStateChange()
	return true
}

// FinalizeClosed atomically finalizes `Closed = true` and `ResourcesClosed = true`, clears
// ephemeral memory overrides, closes WatchSink (if installed), and wakes all state waiters.
// Idempotent via closeOnce.
func (c *SessionCore) FinalizeClosed() {
	c.closeOnce.Do(func() {
		c.internalCancel(errors.NewService("session-closed", 503, "", nil))
		c.mu.Lock()
		c.state.Closed = true
		c.state.ResourcesClosed = true
		c.state.ResourcesClosing = false
		c.closedOrClosing.Store(true)
		empty := surface.EmptyOverridesLayer()
		c.state.MemoryOverrides = &empty
		sink := c.state.WatchSink
		c.mu.Unlock()

		if sink != nil {
			sink.Close()
		}
		c.NotifyStateChange()
	})
}

// IsClosedOrClosing reports lock-free whether session shutdown has started or finalized.
func (c *SessionCore) IsClosedOrClosing() bool {
	return c == nil || c.closedOrClosing.Load()
}

// SetWatchSinkLocked installs sink onto st while publishing it atomically for lock-free
// HasWatchSubscribers / HasWatchSubscribersFor fast-path checks. Caller MUST hold SessionCore.mu.
func (c *SessionCore) SetWatchSinkLocked(st *SessionState, sink WatchEventSink) {
	if st != nil {
		st.WatchSink = sink
	}
	if c == nil {
		return
	}
	if sink == nil {
		c.watchSink.Store(nil)
		return
	}
	c.watchSink.Store(&watchSinkHolder{sink: sink})
}

// HasWatchSubscribers reports lock-free whether at least one live watch observer is attached.
func (c *SessionCore) HasWatchSubscribers() bool {
	if c == nil || c.closedOrClosing.Load() {
		return false
	}
	h := c.watchSink.Load()
	if h == nil || h.sink == nil {
		return false
	}
	return h.sink.HasSubscribers()
}

// HasWatchSubscribersFor reports lock-free whether at least one live watch observer accepts eventType.
func (c *SessionCore) HasWatchSubscribersFor(eventType string) bool {
	if c == nil || c.closedOrClosing.Load() {
		return false
	}
	h := c.watchSink.Load()
	if h == nil || h.sink == nil {
		return false
	}
	return h.sink.HasSubscribersFor(eventType)
}

// NotifyStateChange broadcasts a close-and-replace wakeup to all waiters subscribed to StateNotifyCh.
func (c *SessionCore) NotifyStateChange() {
	c.stateBroadcaster.Broadcast()
}

// StateNotifyCh returns the current close-and-replace channel closed on the next state transition.
// Callers MUST capture StateNotifyCh() BEFORE inspecting SessionState to avoid missed wakeups.
func (c *SessionCore) StateNotifyCh() <-chan struct{} {
	return c.stateBroadcaster.WaitChan()
}

// EmitTransientIfOpen emits a transient WatchEvent ONLY while the session is open and not
// closing, using the lock-free WatchEventSink type-mask fast-path before acquiring
// SessionCore.mu while preserving `SessionCore.mu -> WatchHub` lock ordering.
func (c *SessionCore) EmitTransientIfOpen(event map[string]any) {
	if c == nil || event == nil {
		return
	}
	if evType, _ := event["type"].(string); !c.HasWatchSubscribersFor(evType) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state.Closed || c.state.ResourcesClosing || c.state.ResourcesClosed || c.state.WatchSink == nil {
		return
	}
	c.state.WatchSink.EmitTransient(event)
}

// SurfaceSnapshot returns the current immutable HostSurfaceSnapshot under a brief lock.
func (c *SessionCore) SurfaceSnapshot() *surface.HostSurfaceSnapshot {
	c.mu.Lock()
	snap := c.state.Surface
	c.mu.Unlock()
	return snap
}

// ResolveCredential invokes the session's ResolveCredential callback strictly OUTSIDE
// SessionCore.mu with the commit-lock marker stripped via surface.WithoutCommitLock(ctx).
// Empty returned secrets fail closed with `503 invalid-credential`.
func (c *SessionCore) ResolveCredential(ctx context.Context, ref string) (string, error) {
	c.mu.Lock()
	if c.state.Closed || c.state.ResourcesClosing || c.state.ResourcesClosed {
		c.mu.Unlock()
		return "", errors.NewService("session-closed", 503, "", nil)
	}
	resolver := c.state.ResolveCredential
	c.mu.Unlock()

	if resolver == nil {
		return "", errors.NewService("invalid-credential", 503, "", map[string]any{"credentialRef": ref})
	}
	var (
		val string
		err error
	)
	func() {
		defer func() {
			if r := recover(); r != nil {
				err = errors.NewService("invalid-credential", 503, fmt.Sprintf("credential resolver panicked: %v", r), map[string]any{"credentialRef": ref})
			}
		}()
		val, err = resolver(surface.WithoutCommitLock(ctx), ref)
	}()
	if err != nil {
		return "", err
	}
	if val == "" {
		return "", errors.NewService("invalid-credential", 503, "", map[string]any{"credentialRef": ref})
	}
	return val, nil
}

// GetProfileLocked looks up profileID in st.Surface, returning `404 profile-not-found` if missing.
func (c *SessionCore) GetProfileLocked(st *SessionState, profileID string) (*definitions.ProfileDefinition, error) {
	if st == nil || st.Surface == nil {
		return nil, errors.NewService("profile-not-found", 404, "", map[string]any{"profileId": profileID})
	}
	prof, ok := st.Surface.ProfileMap[profileID]
	if !ok || prof == nil {
		return nil, errors.NewService("profile-not-found", 404, "", map[string]any{"profileId": profileID})
	}
	return prof, nil
}

// GetProfile looks up profileID in the current HostSurfaceSnapshot.
func (c *SessionCore) GetProfile(profileID string) (*definitions.ProfileDefinition, error) {
	snap := c.SurfaceSnapshot()
	if snap == nil {
		return nil, errors.NewService("profile-not-found", 404, "", map[string]any{"profileId": profileID})
	}
	prof, ok := snap.ProfileMap[profileID]
	if !ok || prof == nil {
		return nil, errors.NewService("profile-not-found", 404, "", map[string]any{"profileId": profileID})
	}
	return prof, nil
}

// EnterCloseBarrier increments the ref-counted in-memory close barrier for every unique
// non-empty conversation ID in cids and returns an idempotent release function that
// decrements the counters under raw lock (shutdown-safe) and broadcasts NotifyStateChange.
func (c *SessionCore) EnterCloseBarrier(cids []string) (release func()) {
	unique := dedupNonEmpty(cids)
	if len(unique) == 0 {
		return func() {}
	}
	c.mu.Lock()
	c.state.EnsureMapsInitialized()
	for _, cid := range unique {
		c.state.ClosingConversations[cid]++
	}
	c.mu.Unlock()

	return c.makeCloseBarrierRelease(unique)
}

// EnterCloseBarrierLocked increments the ref-counted in-memory close barrier while the caller
// already holds SessionCore.mu (eliminating TOCTOU between subtree discovery and barrier entry)
// and returns an idempotent release function.
func (c *SessionCore) EnterCloseBarrierLocked(st *SessionState, cids []string) (release func()) {
	unique := dedupNonEmpty(cids)
	if len(unique) == 0 {
		return func() {}
	}
	st.EnsureMapsInitialized()
	for _, cid := range unique {
		st.ClosingConversations[cid]++
	}
	return c.makeCloseBarrierRelease(unique)
}

func (c *SessionCore) makeCloseBarrierRelease(unique []string) func() {
	return sync.OnceFunc(func() {
		c.mu.Lock()
		for _, cid := range unique {
			if n := c.state.ClosingConversations[cid]; n <= 1 {
				delete(c.state.ClosingConversations, cid)
			} else {
				c.state.ClosingConversations[cid] = n - 1
			}
		}
		c.mu.Unlock()
		c.NotifyStateChange()
	})
}

// IsConversationClosing reports whether cid is blocked by either an in-memory close barrier
// or a durable active `subtree-close:*` ancestor barrier.
func (c *SessionCore) IsConversationClosing(cid string) bool {
	c.mu.Lock()
	closing := c.state.IsConversationClosing(cid)
	c.mu.Unlock()
	return closing
}

// ReserveSpawn atomically reserves childCID, parentCID's open-child pending slot, and the
// target PendingSpawnBinding (profileKey, model, effort), returning an idempotent release guard.
func (c *SessionCore) ReserveSpawn(childCID, parentCID string, binding PendingSpawnBinding) (release func(), err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state.Closed || c.state.ResourcesClosing || c.state.ResourcesClosed {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	return c.ReserveSpawnLocked(c.state, childCID, parentCID, binding)
}

// ReserveSpawnLocked reserves childCID and its target binding while the caller holds SessionCore.mu,
// returning an idempotent release function that releases under raw lock.
func (c *SessionCore) ReserveSpawnLocked(
	st *SessionState,
	childCID string,
	parentCID string,
	binding PendingSpawnBinding,
) (release func(), err error) {
	if childCID == "" {
		return nil, errors.NewService("invalid-conversation-id", 400, "", nil)
	}
	st.EnsureMapsInitialized()
	if _, exists := st.PendingSpawnIDs[childCID]; exists {
		return nil, errors.NewService("conversation-already-exists", 409, "", map[string]any{
			"conversationId": childCID,
		})
	}
	st.PendingSpawnIDs[childCID] = struct{}{}
	st.PendingSpawnBindings[childCID] = binding.Clone()
	if binding.ProfileKey != "" {
		st.PendingSpawnProfiles[binding.ProfileKey]++
	}
	if parentCID != "" {
		st.PendingSpawnCountsByParent[parentCID]++
		st.pendingSpawnParents[childCID] = parentCID
	}
	return sync.OnceFunc(func() {
		c.ReleaseSpawn(childCID, parentCID)
	}), nil
}

// ReleaseSpawn releases a previously reserved child spawn (idempotent, shutdown-safe).
func (c *SessionCore) ReleaseSpawn(childCID, parentCID string) {
	if childCID == "" {
		return
	}
	c.mu.Lock()
	changed := c.releaseSpawnLocked(c.state, childCID, parentCID)
	c.mu.Unlock()
	if changed {
		c.NotifyStateChange()
	}
}

// ReleaseSpawnLocked releases a previously reserved child spawn while holding SessionCore.mu (idempotent).
func (c *SessionCore) ReleaseSpawnLocked(st *SessionState, childCID, parentCID string) {
	_ = c.releaseSpawnLocked(st, childCID, parentCID)
}

func (c *SessionCore) releaseSpawnLocked(st *SessionState, childCID, parentCID string) bool {
	if st == nil || childCID == "" {
		return false
	}
	if _, ok := st.PendingSpawnIDs[childCID]; !ok {
		return false
	}
	delete(st.PendingSpawnIDs, childCID)

	if b, ok := st.PendingSpawnBindings[childCID]; ok {
		delete(st.PendingSpawnBindings, childCID)
		if b.ProfileKey != "" {
			if n := st.PendingSpawnProfiles[b.ProfileKey]; n <= 1 {
				delete(st.PendingSpawnProfiles, b.ProfileKey)
			} else {
				st.PendingSpawnProfiles[b.ProfileKey] = n - 1
			}
		}
	}

	effParent := cmp.Or(parentCID, st.pendingSpawnParents[childCID])
	delete(st.pendingSpawnParents, childCID)
	if effParent != "" {
		if n := st.PendingSpawnCountsByParent[effParent]; n <= 1 {
			delete(st.PendingSpawnCountsByParent, effParent)
		} else {
			st.PendingSpawnCountsByParent[effParent] = n - 1
		}
	}
	return true
}

// EnterInFlightSideband increments the per-conversation in-flight sideband/probe reference count
// tracked by WhenIdle, returning an idempotent release function that decrements and broadcasts
// NotifyStateChange.
func (c *SessionCore) EnterInFlightSideband(cid string) (release func()) {
	if cid == "" {
		return func() {}
	}
	c.mu.Lock()
	c.state.EnsureMapsInitialized()
	c.state.InFlightSidebands[cid]++
	c.mu.Unlock()

	return sync.OnceFunc(func() {
		c.mu.Lock()
		if n := c.state.InFlightSidebands[cid]; n <= 1 {
			delete(c.state.InFlightSidebands, cid)
		} else {
			c.state.InFlightSidebands[cid] = n - 1
		}
		c.mu.Unlock()
		c.NotifyStateChange()
	})
}

// EnterInFlightCompaction increments the per-conversation in-flight compaction reference count
// tracked by WhenIdle, returning an idempotent release function that decrements and broadcasts
// NotifyStateChange.
func (c *SessionCore) EnterInFlightCompaction(cid string) (release func()) {
	if cid == "" {
		return func() {}
	}
	c.mu.Lock()
	c.state.EnsureMapsInitialized()
	c.state.InFlightCompactions[cid]++
	c.mu.Unlock()

	return sync.OnceFunc(func() {
		c.mu.Lock()
		if n := c.state.InFlightCompactions[cid]; n <= 1 {
			delete(c.state.InFlightCompactions, cid)
		} else {
			c.state.InFlightCompactions[cid] = n - 1
		}
		c.mu.Unlock()
		c.NotifyStateChange()
	})
}

// SetDriverActive updates the active driver flag for cid and broadcasts NotifyStateChange.
func (c *SessionCore) SetDriverActive(cid string, active bool) {
	if cid == "" {
		return
	}
	c.mu.Lock()
	c.state.EnsureMapsInitialized()
	if active {
		c.state.ActiveDrivers[cid] = true
	} else {
		delete(c.state.ActiveDrivers, cid)
	}
	c.mu.Unlock()
	c.NotifyStateChange()
}

// ComputeImplementationStatus evaluates active-branch referential integrity and computes the
// structural version-7 implementation hash against snap under policy and phase.
func ComputeImplementationStatus(
	branchRecords map[string]any,
	snap *surface.HostSurfaceSnapshot,
	policy surface.BindingFallbackPolicy,
	sessionID string,
	phase surface.BindingFallbackPhase,
) (ImplementationStatus, error) {
	if snap == nil {
		return ImplementationStatus{}, errors.NewService("invalid-server-config", 400, "nil surface snapshot", nil)
	}
	var rootPID string
	if meta, ok := branchRecords[records.SessionMetaKey].(map[string]any); ok && meta != nil {
		rootPID, _ = meta["rootProfileId"].(string)
	}
	integrity := surface.CheckActiveBranchReferentialIntegrity(branchRecords, snap, policy, sessionID, phase)
	seeds := surface.ExtractActiveBranchSeeds(branchRecords, rootPID, integrity.EffectiveModels)
	info, err := surface.ComputeImplementationHash(snap, seeds)
	if err != nil {
		return ImplementationStatus{}, err
	}
	boundHash := info.Hash
	if bObj, ok := branchRecords[records.BindingKey].(map[string]any); ok && bObj != nil {
		if bh, ok := bObj["boundHash"].(string); ok && bh != "" {
			boundHash = bh
		}
	}
	compatible := (boundHash == info.Hash) && integrity.IsOK()
	return ImplementationStatus{
		BoundHash:                 boundHash,
		AvailableHash:             info.Hash,
		Compatible:                compatible,
		Info:                      info,
		MissingProfiles:           slices.Clone(integrity.MissingProfiles),
		InvalidModels:             cloneMapSlice(integrity.InvalidModels),
		InvalidEfforts:            cloneMapSlice(integrity.InvalidEfforts),
		InvalidFallbackBindings:   cloneMapSlice(integrity.InvalidFallbackBindings),
		MissingInstructionPresets: cloneMapSlice(integrity.MissingInstructionPresets),
		MissingSettlePresets:      cloneMapSlice(integrity.MissingSettlePresets),
	}, nil
}

// ImplementationStatusWithPhaseLocked evaluates implementation status using an explicit phase.
func (c *SessionCore) ImplementationStatusWithPhaseLocked(
	st *SessionState,
	snap *surface.HostSurfaceSnapshot,
	phase surface.BindingFallbackPhase,
) (ImplementationStatus, error) {
	if st == nil || st.Journal == nil {
		return ImplementationStatus{}, errors.NewService("session-closed", 503, "", nil)
	}
	return ComputeImplementationStatus(st.Journal.WorkingSet(), snap, st.BindingFallback, st.SessionID, phase)
}

// ImplementationStatusForSurfaceLocked evaluates implementation status against snap using
// PhaseOpen when st.ColdOpenDrifted is true, and PhaseExecution for live sessions.
func (c *SessionCore) ImplementationStatusForSurfaceLocked(
	st *SessionState,
	snap *surface.HostSurfaceSnapshot,
) (ImplementationStatus, error) {
	phase := surface.PhaseExecution
	if st != nil && st.ColdOpenDrifted {
		phase = surface.PhaseOpen
	}
	return c.ImplementationStatusWithPhaseLocked(st, snap, phase)
}

// ImplementationStatusLocked evaluates implementation status against st.Surface.
func (c *SessionCore) ImplementationStatusLocked(st *SessionState) (ImplementationStatus, error) {
	if st == nil {
		return ImplementationStatus{}, errors.NewService("session-closed", 503, "", nil)
	}
	return c.ImplementationStatusForSurfaceLocked(st, st.Surface)
}

// RefreshImplementationInfoLocked recomputes and caches st.ImplementationInfo and st.Compatible.
func (c *SessionCore) RefreshImplementationInfoLocked(st *SessionState) (ImplementationStatus, error) {
	status, err := c.ImplementationStatusLocked(st)
	if err != nil {
		return ImplementationStatus{}, err
	}
	st.ImplementationInfo = status.Info
	st.Compatible = status.Compatible
	return status, nil
}

// EnsureCompatibleLocked verifies that the session is currently compatible with its host
// surface, returning `409 implementation-incompatible` when `!st.Compatible` or live
// structural/referential drift is detected.
func (c *SessionCore) EnsureCompatibleLocked(st *SessionState) error {
	if st == nil {
		return errors.NewService("session-closed", 503, "", nil)
	}
	if !st.Compatible {
		boundHash := st.ImplementationInfo.Hash
		if st.Journal != nil {
			if bObj, ok := st.Journal.WorkingSet()[records.BindingKey].(map[string]any); ok && bObj != nil {
				if bh, ok := bObj["boundHash"].(string); ok && bh != "" {
					boundHash = bh
				}
			}
		}
		details := map[string]any{
			"boundHash":     boundHash,
			"availableHash": st.ImplementationInfo.Hash,
		}
		if st.Surface != nil && st.Journal != nil {
			if status, err := c.ImplementationStatusLocked(st); err == nil {
				details["boundHash"] = status.BoundHash
				details["availableHash"] = status.AvailableHash
			}
		}
		return errors.NewService("implementation-incompatible", 409, "", details)
	}
	if st.Surface != nil && st.Journal != nil {
		status, err := c.ImplementationStatusLocked(st)
		if err != nil {
			return err
		}
		st.ImplementationInfo = status.Info
		if !status.Compatible {
			return errors.NewService("implementation-incompatible", 409, "", map[string]any{
				"boundHash":     status.BoundHash,
				"availableHash": status.AvailableHash,
			})
		}
	}
	return nil
}

// RootConversationIDLocked reads `session:meta.rootConversationId`, defaulting to `"main"`.
func (c *SessionCore) RootConversationIDLocked(st *SessionState) string {
	if st == nil || st.Journal == nil {
		return records.RootConversationID
	}
	meta, _ := st.Journal.WorkingSet()[records.SessionMetaKey].(map[string]any)
	return records.RootConversationIDFromMeta(meta)
}

// ForegroundConversationIDLocked reads `session:meta.foregroundConversationId`, defaulting
// to `RootConversationIDLocked(st)`.
func (c *SessionCore) ForegroundConversationIDLocked(st *SessionState) string {
	if st == nil || st.Journal == nil {
		return records.RootConversationID
	}
	meta, _ := st.Journal.WorkingSet()[records.SessionMetaKey].(map[string]any)
	return records.ForegroundConversationIDFromMeta(meta)
}

// NeedsForegroundResetOnCloseLocked reports whether closing closingSet displaces the current
// `foregroundConversationId` while the session root conversation remains open.
func (c *SessionCore) NeedsForegroundResetOnCloseLocked(st *SessionState, closingSet map[string]struct{}) bool {
	if st == nil || st.Journal == nil || len(closingSet) == 0 {
		return false
	}
	ws := st.Journal.WorkingSet()
	meta, ok := ws[records.SessionMetaKey].(map[string]any)
	if !ok || meta == nil {
		return false
	}
	rootID := records.RootConversationIDFromMeta(meta)
	fg := records.ForegroundConversationIDFromMeta(meta)
	if _, fgClosing := closingSet[fg]; !fgClosing {
		return false
	}
	if _, rootClosing := closingSet[rootID]; rootClosing {
		return false
	}
	rootConv, ok := ws[records.ConversationKey(rootID)].(map[string]any)
	if !ok || rootConv == nil {
		return false
	}
	lc, _ := rootConv["lifecycle"].(string)
	return lc != string(records.LifecycleClosed)
}

// MaybeResetForegroundOnCloseLocked appends an atomic `session:meta` update resetting a
// displaced `foregroundConversationId` back to `rootConversationId` whenever closingSet
// includes the current foreground and root remains open.
func (c *SessionCore) MaybeResetForegroundOnCloseLocked(
	st *SessionState,
	closingSet map[string]struct{},
	changes *[]storage.Change,
) bool {
	if changes == nil || !c.NeedsForegroundResetOnCloseLocked(st, closingSet) {
		return false
	}
	meta, ok := st.Journal.WorkingSet()[records.SessionMetaKey].(map[string]any)
	if !ok || meta == nil {
		return false
	}
	rootID := records.RootConversationIDFromMeta(meta)
	nextMeta := cloneMap(meta)
	nextMeta["foregroundConversationId"] = rootID
	nextMeta["updatedAt"] = util.NowISO()
	*changes = append(*changes, storage.Change{
		ID:    records.SessionMetaKey,
		Value: nextMeta,
	})
	return true
}

// IsConversationBlockedLocked checks whether cid is permanently closed, inside an active
// in-memory `ClosingConversations` barrier, or under an active durable `subtree-close:*`
// ancestor barrier, returning `409 conversation-closed` if blocked.
func (c *SessionCore) IsConversationBlockedLocked(st *SessionState, cid string) error {
	if st == nil || cid == "" {
		return nil
	}
	if st.IsConversationClosedOrClosing(cid) {
		return errors.NewService("conversation-closed", 409, "", map[string]any{
			"conversationId": cid,
		})
	}
	return nil
}

// IsTargetBlockedLocked checks whether collaboration/inbox target cid is closed, in-memory
// closing, or under an active durable `subtree-close:*` ancestor barrier, returning `409 target-closed`
// with the strict structured details `{ conversationId, canAsk: true, retention?, closedAt? }`.
func (c *SessionCore) IsTargetBlockedLocked(st *SessionState, cid string) error {
	if st == nil || cid == "" {
		return nil
	}
	if !st.IsConversationClosedOrClosing(cid) {
		return nil
	}
	details := map[string]any{
		"conversationId": cid,
		"canAsk":         true,
	}
	if st.Journal != nil {
		if conv, ok := st.Journal.WorkingSet()[records.ConversationKey(cid)].(map[string]any); ok && conv != nil {
			if ret, ok := conv["retention"].(string); ok && ret != "" {
				details["retention"] = ret
			}
			if ca, ok := conv["closedAt"].(string); ok && ca != "" {
				details["closedAt"] = ca
			}
		}
	}
	return errors.NewService("target-closed", 409, "", details)
}

// ResolveActiveBindingWithFallbackLocked resolves cid's active (model, effort, maxOutputTokens)
// binding against st.Surface via surface.ResolveBindingWithFallback while strictly preserving
// ColdOpenDrifted phase fidelity (`PhaseOpen` vs `PhaseExecution` vs `PhaseSurfaceUpdate`):
//   - Explicit `PhaseSurfaceUpdate` / `PhaseRebind` / `PhaseRewind` are always preserved verbatim.
//   - `PhaseExecution` (or empty phase) elevates to `PhaseOpen` iff `allowColdOpen && st.ColdOpenDrifted`.
//   - `PhaseOpen` downgrades to `PhaseExecution` when `!allowColdOpen` (preventing live sessions
//     from erroneously entering the cold-open phase).
func (c *SessionCore) ResolveActiveBindingWithFallbackLocked(
	st *SessionState,
	cid string,
	phase surface.BindingFallbackPhase,
	allowColdOpen bool,
) (EffectiveBindingResult, error) {
	if st == nil || st.Journal == nil {
		return EffectiveBindingResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	conv := st.GetConversation(cid)
	if conv == nil {
		return EffectiveBindingResult{}, errors.NewService("conversation-not-found", 404, "", map[string]any{
			"conversationId": cid,
		})
	}
	profileKey, _ := conv["profileKey"].(string)
	profile, err := c.GetProfileLocked(st, profileKey)
	if err != nil {
		return EffectiveBindingResult{}, err
	}

	effectivePhase := resolveEffectiveFallbackPhase(phase, allowColdOpen, st.ColdOpenDrifted)
	activeBinding, _ := conv["activeBinding"].(map[string]any)
	resolved, err := surface.ResolveBindingWithFallback(
		st.Surface,
		st.BindingFallback,
		effectivePhase,
		st.SessionID,
		cid,
		profile,
		activeBinding,
	)
	if err != nil {
		return EffectiveBindingResult{}, err
	}

	var catModel surface.CatalogModel
	if st.Surface != nil {
		if cm, ok := st.Surface.ModelCatalog[resolved.Model]; ok {
			catModel = cm.Clone()
		}
	}

	return EffectiveBindingResult{
		ConversationID:           cid,
		ProfileID:                profile.ID,
		Profile:                  profile,
		Phase:                    effectivePhase,
		Model:                    resolved.Model,
		Effort:                   resolved.Effort,
		StoredMaxOutputTokens:    resolved.StoredMaxOutputTokens,
		EffectiveMaxOutputTokens: resolved.EffectiveMaxOutputTokens,
		FallbackReason:           resolved.FallbackReason,
		UpdatedActiveBinding:     resolved.UpdatedActiveBinding,
		Changed:                  resolved.UpdatedActiveBinding != nil,
		CatalogModel:             catModel,
	}, nil
}

func resolveEffectiveFallbackPhase(
	phase surface.BindingFallbackPhase,
	allowColdOpen bool,
	coldOpenDrifted bool,
) surface.BindingFallbackPhase {
	switch phase {
	case "":
		if allowColdOpen && coldOpenDrifted {
			return surface.PhaseOpen
		}
		return surface.PhaseExecution
	case surface.PhaseExecution:
		if allowColdOpen && coldOpenDrifted {
			return surface.PhaseOpen
		}
		return surface.PhaseExecution
	case surface.PhaseOpen:
		if !allowColdOpen {
			return surface.PhaseExecution
		}
		return surface.PhaseOpen
	default:
		return phase
	}
}

func resolveInitialMaxBackgroundTasks(ws map[string]any, snap *surface.HostSurfaceSnapshot) int {
	if snap != nil && ws != nil {
		if meta, ok := ws[records.SessionMetaKey].(map[string]any); ok && meta != nil {
			if rootPID, ok := meta["rootProfileId"].(string); ok && rootPID != "" {
				if prof, ok := snap.ProfileMap[rootPID]; ok && prof != nil {
					return scheduler.ResolveMaxBackgroundTasks(prof.Background)
				}
			}
		}
	}
	return scheduler.DefaultMaxBackgroundTasks
}

func parseSessionOverridesRecord(raw map[string]any) (*records.SessionOverridesRecord, error) {
	layer, err := surface.OverridesLayerFromJSON(raw)
	if err != nil {
		return nil, err
	}
	rec := &records.SessionOverridesRecord{
		ToolGroups: make(map[string]string, len(layer.ToolGroups)),
		Tools:      make(map[string]string, len(layer.Tools)),
	}
	for k, v := range layer.ToolGroups {
		rec.ToolGroups[k] = string(v)
	}
	for k, v := range layer.Tools {
		rec.Tools[k] = string(v)
	}
	rec.UpdatedAt, _ = raw["updatedAt"].(string)
	return rec, nil
}

func dedupNonEmpty(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, s := range items {
		if s == "" {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func cloneUint64Ptr(p *uint64) *uint64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneMapSlice(items []map[string]any) []map[string]any {
	if len(items) == 0 {
		return nil
	}
	out := make([]map[string]any, len(items))
	for i, m := range items {
		out[i] = cloneMap(m)
	}
	return out
}
