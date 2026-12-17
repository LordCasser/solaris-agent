// Package execution implements Solaris Go SDK's L4.5 conversation execution engine:
// the 11-phase ReActLoop (ConversationTurnDriver), 3-tier execution quotas and watchdogs,
// singleflight selective ConversationCompactor, recall_context execution, 5-lane tool
// dispatch, CompletionGate & terminal turn settlement, and two-phase explicit crash
// recovery (RecoverSessionState).
//
// Layer 4, subRank 5 (SINGLE Go package, zero subpackages): imports ONLY Go stdlib,
// L0 (errors, util), L1 (definitions, records), L2 (storage, llm/*), L3 (surface),
// and L4.0-L4.4 (prompts, scheduler, taskboard, tools, host, context, interaction,
// sideband, collaboration). Strictly forbids importing L5 (observation, session, server),
// root solarisagent, or unsafe.
//
// Lock ordering (strictly acyclic):
//
//	SessionCore.mu -> drivers.mu -> driver.mu
//	SessionCore.mu -> DependencyWaitGraph.mu
//	SessionCore.mu -> InteractionChannel.mu
//
// Never invoke SessionCore methods while holding driver.mu, DependencyWaitGraph.mu,
// or InteractionChannel.mu.
package execution

import (
	"context"
	"encoding/json"
	"maps"
	"slices"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/collaboration"
	rtcontext "github.com/LordCasser/solaris-agent/go/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/interaction"
	"github.com/LordCasser/solaris-agent/go/internal/storage"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

// ==================== Turn Phases (11-Phase ReActLoop) ====================

// TurnPhase identifies the current execution phase of a ConversationTurnDriver.
type TurnPhase string

const (
	PhaseIdle            TurnPhase = "Idle"
	PhaseBoundaryCommit  TurnPhase = "BoundaryCommit"
	PhaseBlockingCompact TurnPhase = "BlockingCompact"
	PhaseSampling        TurnPhase = "Sampling"
	PhaseBatchAdmit      TurnPhase = "BatchAdmit"
	PhaseCoalescing      TurnPhase = "Coalescing"
	PhaseSuspendedWait   TurnPhase = "SuspendedWait"
	PhasePairReceipts    TurnPhase = "PairReceipts"
	PhaseCompletionGate  TurnPhase = "CompletionGate"
	PhasePaused          TurnPhase = "Paused"
	PhaseClosed          TurnPhase = "Closed"
)

// IsValid reports whether p is one of the 11 closed TurnPhase values.
func (p TurnPhase) IsValid() bool {
	switch p {
	case PhaseIdle, PhaseBoundaryCommit, PhaseBlockingCompact, PhaseSampling,
		PhaseBatchAdmit, PhaseCoalescing, PhaseSuspendedWait, PhasePairReceipts,
		PhaseCompletionGate, PhasePaused, PhaseClosed:
		return true
	default:
		return false
	}
}

// ==================== Directive & Control Types ====================

// DirectiveControl identifies the admission priority and preemption semantics of a directive.
type DirectiveControl string

const (
	DirectiveFollowUp  DirectiveControl = "followUp"
	DirectiveSteer     DirectiveControl = "steer"
	DirectiveInterrupt DirectiveControl = "interrupt"
	DirectiveCancel    DirectiveControl = "cancel"
)

// IsValid reports whether c is one of the 4 closed DirectiveControl values.
func (c DirectiveControl) IsValid() bool {
	switch c {
	case DirectiveFollowUp, DirectiveSteer, DirectiveInterrupt, DirectiveCancel:
		return true
	default:
		return false
	}
}

// ReducedBehaviorSet holds the normalized non-redundant behavior delta extracted from one
// directive's ordered behaviors list. Tri-state fields use definitions.Override so explicit
// `null` resets (e.g. `effort(null)`, `timeout(null)`, `maxSessionTokens(null)`) are preserved
// distinctly from omitted fields.
type ReducedBehaviorSet struct {
	Message           *string                        `json:"message,omitempty"`
	MessageParts      []records.StoredMessagePart    `json:"messageParts,omitempty"`
	Model             *string                        `json:"model,omitempty"`
	Effort            definitions.Override[string]   `json:"effort,omitzero"`
	MaxOutputTokens   definitions.Override[uint64]   `json:"maxOutputTokens,omitzero"`
	InstructionPreset definitions.Override[string]   `json:"instructionPreset,omitzero"`
	Instructions      definitions.Override[string]   `json:"instructions,omitzero"`
	SettlePreset      definitions.Override[string]   `json:"settlePreset,omitzero"`
	Tools             definitions.Override[[]string] `json:"tools,omitzero"`
	AllowAskUser      *bool                          `json:"allowAskUser,omitempty"`
	Skills            []string                       `json:"skills,omitempty"`
	HasSkills         bool                           `json:"hasSkills,omitempty"`
	TurnDurationMS    definitions.Override[uint64]   `json:"turnDurationMs,omitzero"`
	MaxSessionTokens  definitions.Override[uint64]   `json:"maxSessionTokens,omitzero"`
}

// HasMessage reports whether this behavior set carries a user message (text or multimodal parts).
func (r ReducedBehaviorSet) HasMessage() bool {
	return r.Message != nil || len(r.MessageParts) > 0
}

// IsEmpty reports whether no behavior deltas are present (e.g. empty `interrupt([])` -> WUNTRACED pause).
func (r ReducedBehaviorSet) IsEmpty() bool {
	return r.Message == nil &&
		len(r.MessageParts) == 0 &&
		r.Model == nil &&
		r.Effort.State() == definitions.OverrideUnspecified &&
		r.MaxOutputTokens.State() == definitions.OverrideUnspecified &&
		r.InstructionPreset.State() == definitions.OverrideUnspecified &&
		r.Instructions.State() == definitions.OverrideUnspecified &&
		r.SettlePreset.State() == definitions.OverrideUnspecified &&
		r.Tools.State() == definitions.OverrideUnspecified &&
		r.AllowAskUser == nil &&
		!r.HasSkills &&
		r.TurnDurationMS.State() == definitions.OverrideUnspecified &&
		r.MaxSessionTokens.State() == definitions.OverrideUnspecified
}

// ToBehaviors serializes ReducedBehaviorSet into canonical journal behavior maps compatible
// with `collaboration.ApplyBindingBehaviors` and `surface.ProjectBindingDeltaL3`.
func (r ReducedBehaviorSet) ToBehaviors() []map[string]any {
	var out []map[string]any
	if r.Model != nil {
		out = append(out, map[string]any{"type": "model", "model": *r.Model})
	}
	if r.Effort.State() == definitions.OverrideClear {
		out = append(out, map[string]any{"type": "effort", "effort": nil})
	} else if v, ok := r.Effort.Value(); ok {
		out = append(out, map[string]any{"type": "effort", "effort": v})
	}
	if r.MaxOutputTokens.State() == definitions.OverrideClear {
		out = append(out, map[string]any{"type": "maxOutputTokens", "maxOutputTokens": nil})
	} else if v, ok := r.MaxOutputTokens.Value(); ok {
		out = append(out, map[string]any{"type": "maxOutputTokens", "maxOutputTokens": v})
	}
	if r.InstructionPreset.State() == definitions.OverrideClear {
		out = append(out, map[string]any{"type": "instructions", "preset": nil})
	} else if v, ok := r.InstructionPreset.Value(); ok {
		out = append(out, map[string]any{"type": "instructions", "preset": v})
	} else if r.Instructions.State() == definitions.OverrideClear {
		out = append(out, map[string]any{"type": "instructions", "instructions": nil})
	} else if v, ok := r.Instructions.Value(); ok {
		out = append(out, map[string]any{"type": "instructions", "instructions": v})
	}
	if r.SettlePreset.State() == definitions.OverrideClear {
		out = append(out, map[string]any{"type": "settlePolicy", "preset": nil})
	} else if v, ok := r.SettlePreset.Value(); ok {
		out = append(out, map[string]any{"type": "settlePolicy", "preset": v})
	}
	if r.Tools.State() == definitions.OverrideClear {
		out = append(out, map[string]any{"type": "tools", "tools": nil})
	} else if tv, ok := r.Tools.Value(); ok {
		list := make([]any, len(tv))
		for i, t := range tv {
			list[i] = t
		}
		out = append(out, map[string]any{"type": "tools", "tools": list})
	}
	if r.AllowAskUser != nil {
		out = append(out, map[string]any{"type": "allowAskUser", "allowAskUser": *r.AllowAskUser})
	}
	if r.HasSkills {
		list := make([]any, len(r.Skills))
		for i, s := range r.Skills {
			list[i] = s
		}
		out = append(out, map[string]any{"type": "skills", "skills": list})
	}
	if r.TurnDurationMS.State() == definitions.OverrideClear {
		out = append(out, map[string]any{"type": "timeout", "turnDurationMs": nil})
	} else if v, ok := r.TurnDurationMS.Value(); ok {
		out = append(out, map[string]any{"type": "timeout", "turnDurationMs": v})
	}
	if r.MaxSessionTokens.State() == definitions.OverrideClear {
		out = append(out, map[string]any{"type": "maxSessionTokens", "maxSessionTokens": nil})
	} else if v, ok := r.MaxSessionTokens.Value(); ok {
		out = append(out, map[string]any{"type": "maxSessionTokens", "maxSessionTokens": v})
	}
	if r.HasMessage() {
		msg := map[string]any{"type": "message"}
		if r.Message != nil {
			msg["content"] = *r.Message
		} else {
			msg["content"] = ""
		}
		if len(r.MessageParts) > 0 {
			parts := make([]any, len(r.MessageParts))
			for i, p := range r.MessageParts {
				parts[i] = storedPartToMap(p)
			}
			msg["parts"] = parts
		}
		out = append(out, msg)
	}
	return out
}

// ReducedBehaviorSetFromBehaviors folds a persisted slice of journal behavior objects into a
// normalized ReducedBehaviorSet (last-write-wins per dimension).
func ReducedBehaviorSetFromBehaviors(behaviors []map[string]any) ReducedBehaviorSet {
	var r ReducedBehaviorSet
	for _, b := range behaviors {
		if b == nil {
			continue
		}
		switch strField(b, "type") {
		case "message":
			c := strField(b, "content")
			r.Message = &c
			if rawParts := sliceOfMaps(b["parts"]); len(rawParts) > 0 {
				r.MessageParts = storedPartsFromMaps(rawParts)
			} else {
				r.MessageParts = nil
			}
		case "model":
			if m := strField(b, "model"); m != "" {
				r.Model = &m
			}
		case "effort":
			raw, exists := b["effort"]
			if exists {
				if raw == nil {
					r.Effort = definitions.Clear[string]()
				} else if s, ok := raw.(string); ok {
					r.Effort = definitions.Set(s)
				}
			}
		case "maxOutputTokens":
			raw, exists := b["maxOutputTokens"]
			if exists {
				if raw == nil {
					r.MaxOutputTokens = definitions.Clear[uint64]()
				} else if n, ok := util.ParseSafeNonNegInt(raw); ok {
					r.MaxOutputTokens = definitions.Set(n)
				}
			}
		case "instructions":
			if raw, exists := b["preset"]; exists {
				r.Instructions = definitions.Override[string]{}
				if raw == nil {
					r.InstructionPreset = definitions.Clear[string]()
				} else if s, ok := raw.(string); ok {
					r.InstructionPreset = definitions.Set(s)
				}
			} else if raw, exists := b["instructions"]; exists {
				r.InstructionPreset = definitions.Override[string]{}
				if raw == nil {
					r.Instructions = definitions.Clear[string]()
				} else if s, ok := raw.(string); ok {
					r.Instructions = definitions.Set(s)
				}
			}
		case "settlePolicy":
			raw, exists := b["preset"]
			if exists {
				if raw == nil {
					r.SettlePreset = definitions.Clear[string]()
				} else if s, ok := raw.(string); ok {
					r.SettlePreset = definitions.Set(s)
				}
			}
		case "tools":
			raw, exists := b["tools"]
			if exists {
				if raw == nil {
					r.Tools = definitions.Clear[[]string]()
				} else {
					r.Tools = definitions.Set(stringSliceField(raw))
				}
			}
		case "allowAskUser":
			if v, ok := b["allowAskUser"].(bool); ok {
				r.AllowAskUser = &v
			}
		case "skills":
			r.HasSkills = true
			r.Skills = stringSliceField(b["skills"])
		case "timeout":
			raw, exists := b["turnDurationMs"]
			if exists {
				if raw == nil {
					r.TurnDurationMS = definitions.Clear[uint64]()
				} else if n, ok := util.ParseSafeNonNegInt(raw); ok {
					r.TurnDurationMS = definitions.Set(n)
				}
			}
		case "maxSessionTokens":
			raw, exists := b["maxSessionTokens"]
			if exists {
				if raw == nil {
					r.MaxSessionTokens = definitions.Clear[uint64]()
				} else if n, ok := util.ParseSafeNonNegInt(raw); ok {
					r.MaxSessionTokens = definitions.Set(n)
				}
			}
		}
	}
	return r
}

// PendingDirectiveItem represents one validated directive queued or staged on a conversation driver.
type PendingDirectiveItem struct {
	RequestID               string
	Control                 DirectiveControl
	Behaviors               []map[string]any
	Reduced                 ReducedBehaviorSet
	NextBinding             map[string]any
	NextMaxSessionTokens    definitions.Override[uint64]
	Delegation              *records.PendingDelegationPayload
	ReclaimQueuedInputs     bool
	CancelRunningTools      bool
	DiscardUncommittedDraft bool
}

// EffectiveBehaviors returns Behaviors if populated, otherwise Reduced.ToBehaviors().
func (p PendingDirectiveItem) EffectiveBehaviors() []map[string]any {
	if len(p.Behaviors) > 0 {
		return p.Behaviors
	}
	return p.Reduced.ToBehaviors()
}

// EffectiveReduced returns Reduced if non-empty, otherwise folds Behaviors.
func (p PendingDirectiveItem) EffectiveReduced() ReducedBehaviorSet {
	if !p.Reduced.IsEmpty() {
		return p.Reduced
	}
	if len(p.Behaviors) > 0 {
		return ReducedBehaviorSetFromBehaviors(p.Behaviors)
	}
	return p.Reduced
}

// HasMessage reports whether this directive carries a user message payload.
func (p PendingDirectiveItem) HasMessage() bool {
	if p.Reduced.HasMessage() {
		return true
	}
	for _, b := range p.Behaviors {
		if strField(b, "type") == "message" {
			return true
		}
	}
	return false
}

// IsEmptyBehaviorSet reports whether this directive carries zero behaviors (e.g. empty `interrupt([])`).
func (p PendingDirectiveItem) IsEmptyBehaviorSet() bool {
	return len(p.Behaviors) == 0 && p.Reduced.IsEmpty()
}

// PendingCancelState tracks an active conversation cancellation request (never closing `persistent`).
type PendingCancelState struct {
	RequestID             string
	ReclaimQueuedInputs   *bool
	DeferPostTurnDrain    bool
	BuildExtraChanges     func(conv map[string]any, commitSeq uint64) []storage.Change
	OnExtraCommitted      func(commitSeq uint64)
	ExtraCommitted        bool
	CommittedSeq          uint64
	Settled               bool
	BecameClosed          bool
	HasPreservedFollowUps bool
}

// ShouldReclaimQueuedInputs returns true unless ReclaimQueuedInputs was explicitly set to false.
func (p *PendingCancelState) ShouldReclaimQueuedInputs() bool {
	return p == nil || p.ReclaimQueuedInputs == nil || *p.ReclaimQueuedInputs
}

// DirectiveApplyOutcome summarizes the durable outcome returned by driver directive admission methods.
type DirectiveApplyOutcome struct {
	TurnID        string
	Lifecycle     records.ConversationLifecycle
	PauseReason   records.PauseReason
	ActiveBinding map[string]any
}

// ==================== Compaction & Recovery Types ====================

// CompactOptions configures an explicit manual compaction run (`Session.Compact` / `Conversation.Compact`).
type CompactOptions struct {
	Focus              string
	Prompt             string
	Model              string
	ToolsMode          definitions.SidebandToolsMode
	MaxOutputTokens    *uint64
	Effort             *string
	HasFocus           bool
	HasPrompt          bool
	HasModel           bool
	HasToolsMode       bool
	HasMaxOutputTokens bool
	HasEffort          bool
}

// CompactResult reports the structured outcome of a background, blocking, or manual compaction run.
type CompactResult struct {
	Compacted         bool                          `json:"compacted"`
	CommitSeq         uint64                        `json:"commitSeq,omitempty"`
	ViewID            string                        `json:"viewId,omitempty"`
	CoveredThroughSeq uint64                        `json:"coveredThroughSeq,omitempty"`
	BeforeTokens      uint64                        `json:"beforeTokens,omitempty"`
	AfterTokens       uint64                        `json:"afterTokens,omitempty"`
	Reason            string                        `json:"reason,omitempty"`
	StopReason        string                        `json:"stopReason,omitempty"`
	ReusedInFlight    bool                          `json:"reusedInFlight,omitempty"`
	View              *records.CompactionViewRecord `json:"-"`
}

// RecoverResult summarizes the deterministic convergence performed by RecoverSessionState.
type RecoverResult struct {
	RecoveredConversations []string `json:"recoveredConversations"`
	SettledCalls           int      `json:"settledCalls"`
	ExpiredInteractions    []string `json:"expiredInteractions"`
	ResumedInteractions    []string `json:"resumedInteractions"`
	PendingInteractions    int      `json:"pendingInteractions"`
	SettledAttempts        int      `json:"settledAttempts"`
	Compatible             bool     `json:"compatible"`
}

// ==================== Settle Policy Re-exports ====================

// SettleAction aliases definitions.SettleAction (`settle` | `continue` | `pause`).
type SettleAction = definitions.SettleAction

const (
	SettleActionSettle   = definitions.SettleActionSettle
	SettleActionContinue = definitions.SettleActionContinue
	SettleActionPause    = definitions.SettleActionPause
)

// SettleDecision aliases definitions.SettleDecision (`Continue` / `Pause` / `Settle`).
type SettleDecision = definitions.SettleDecision

// SettleContext aliases definitions.TurnSettleContext.
type SettleContext = definitions.TurnSettleContext

// SettleCandidate aliases definitions.SettleCandidate.
type SettleCandidate = definitions.SettleCandidate

// SettlePreset aliases definitions.SettlePolicyFn.
type SettlePreset = definitions.SettlePolicyFn

// SettleProbeFn aliases definitions.SettleProbeFn.
type SettleProbeFn = definitions.SettleProbeFn

// SettleProbeOptions aliases definitions.SettleProbeOptions.
type SettleProbeOptions = definitions.SettleProbeOptions

// SettleProbeResult aliases definitions.SettleProbeResult.
type SettleProbeResult = definitions.SettleProbeResult

// ==================== Consumer-Defined ExecutionHost (L4 -> L5 Cycle Breaker) ====================

// ExecutionHost is the consumer-defined coordinator interface implemented by L5 `session.Session`
// (or a test harness). It breaks the L4 -> L5 dependency cycle while allowing ConversationTurnDriver,
// ConversationCompactor, builtins, and RecoverSessionState to coordinate peer drivers, wakeups,
// collaboration hooks, HITL channels, and idle notifications cleanly.
//
// Implementations MUST uphold lock ordering `SessionCore.mu -> drivers.mu -> driver.mu`:
// methods invoked from outside `SessionCore.mu` may acquire `SessionCore.mu` briefly, whereas
// methods suffixed `Locked` MUST NOT re-acquire `SessionCore.mu`.
type ExecutionHost interface {
	// Core returns the underlying SessionCore owning the journal, commit lock, surface, and watch sink.
	Core() *host.SessionCore

	// Interactions returns the durable HITL InteractionChannel for this session.
	Interactions() *interaction.InteractionChannel

	// Compactor returns the session-wide singleflight ConversationCompactor.
	Compactor() *ConversationCompactor

	// WaitGraph returns the session-wide DependencyWaitGraph tracking observe/ask/delegation edges.
	WaitGraph() *collaboration.DependencyWaitGraph

	// DriverFor returns (creating if necessary) the ConversationTurnDriver for cid.
	// Safe to call outside SessionCore.mu; when called under SessionCore.mu must preserve lock order.
	DriverFor(cid string) *ConversationTurnDriver

	// DriverIfExists returns the ConversationTurnDriver for cid if already instantiated, or nil.
	DriverIfExists(cid string) *ConversationTurnDriver

	// LiveRunningCIDs returns the set of conversation IDs with a currently running turn loop goroutine.
	LiveRunningCIDs() map[string]struct{}

	// SchedulePostTurnDrain schedules asynchronous idle FIFO directive / wakeable inbox draining on cid.
	SchedulePostTurnDrain(cid string)

	// DrainOneFollowUp drains leading binding-only directives and starts at most one queued turn on cid.
	DrainOneFollowUp(ctx context.Context, cid string) error

	// OnIdleChange notifies session-level WhenIdle() waiters that a driver, drain, or compaction settled.
	OnIdleChange()

	// IsConversationClosedOrClosing reports whether cid is permanently closed or currently under a close barrier.
	IsConversationClosedOrClosing(cid string) bool

	// BuildCollaborationHost constructs the CollaborationHost callback bundle wired to this host's
	// drivers, compactor, and background tasks so package collaboration executors can coordinate peers.
	BuildCollaborationHost() *collaboration.CollaborationHost
}

// ==================== Internal Execution Records & Helpers ====================

// BatchEntry holds one model-emitted tool call frozen at Commit 1 / BatchAdmit.
type BatchEntry struct {
	CallRef               string
	CallID                string
	Name                  string
	RawArguments          string
	PersistedRawArguments any
	RawArtifactRef        string
	IsOversized           bool
	Def                   *definitions.ToolDefinition
	ToolFingerprint       string
}

// TerminalReceipt holds the settled model-visible receipt for one call in the active batch.
type TerminalReceipt struct {
	Content string
	Parts   []records.StoredMessagePart
	IsError bool
}

// CallStatus classifies the durable execution state of a `call:<callRef>` record.
type CallStatus string

const (
	CallStatusRunning      CallStatus = "running"
	CallStatusSucceeded    CallStatus = "succeeded"
	CallStatusFailed       CallStatus = "failed"
	CallStatusNotExecuted  CallStatus = "not-executed"
	CallStatusBackgrounded CallStatus = "backgrounded"
)

// CallTerminalUpdate carries all fields written when committing a CallRecord's terminal state.
type CallTerminalUpdate struct {
	Status           CallStatus
	Content          string
	Parts            []records.StoredMessagePart
	IsError          bool
	HasPrepared      bool
	Prepared         any
	Evidence         *records.CallEvidence
	Continuation     *records.CallContinuation
	Error            map[string]any
	Discovery        map[string]any
	ProducerCallRef  string
	RecallRequestRef string
	InteractionID    string
	DispatchStarted  *bool
	EffectUncertain  bool
}

// RecoveredPendingCall pairs an unpaired running CallRecord with its surviving HITL InteractionRecord.
type RecoveredPendingCall struct {
	Call        map[string]any
	CallID      string
	Interaction records.InteractionRecord
}

func cloneMap(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	cloned, _ := util.DeepCloneJSON(src).(map[string]any)
	if cloned == nil {
		return maps.Clone(src)
	}
	return cloned
}

func strField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

func boolField(m map[string]any, key string) bool {
	if m == nil {
		return false
	}
	b, _ := m[key].(bool)
	return b
}

func u64Field(m map[string]any, key string) (uint64, bool) {
	if m == nil {
		return 0, false
	}
	return util.ParseSafeNonNegInt(m[key])
}

func mapField(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	v, _ := m[key].(map[string]any)
	return v
}

func sliceOfMaps(raw any) []map[string]any {
	switch list := raw.(type) {
	case []map[string]any:
		return list
	case []any:
		out := make([]map[string]any, 0, len(list))
		for _, item := range list {
			if m, ok := item.(map[string]any); ok && m != nil {
				out = append(out, m)
			}
		}
		return out
	default:
		return nil
	}
}

func stringSliceField(raw any) []string {
	switch list := raw.(type) {
	case []string:
		return slices.Clone(list)
	case []any:
		out := make([]string, 0, len(list))
		for _, item := range list {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

func storedPartToMap(p records.StoredMessagePart) map[string]any {
	m := map[string]any{"type": p.Type}
	if p.Text != "" {
		m["text"] = p.Text
	}
	if p.MediaType != "" {
		m["mediaType"] = p.MediaType
	}
	if p.Bytes > 0 {
		m["bytes"] = p.Bytes
	}
	if p.Width > 0 {
		m["width"] = p.Width
	}
	if p.Height > 0 {
		m["height"] = p.Height
	}
	if p.SHA256 != "" {
		m["sha256"] = p.SHA256
	}
	if p.Data != "" {
		m["data"] = p.Data
	}
	if p.ArtifactRef != "" {
		m["artifactRef"] = p.ArtifactRef
	}
	return m
}

func storedPartsToAnySlice(parts []records.StoredMessagePart) []any {
	if len(parts) == 0 {
		return nil
	}
	out := make([]any, len(parts))
	for i, p := range parts {
		out[i] = storedPartToMap(p)
	}
	return out
}

func storedPartsFromMaps(raw []map[string]any) []records.StoredMessagePart {
	if len(raw) == 0 {
		return nil
	}
	out := make([]records.StoredMessagePart, 0, len(raw))
	for _, m := range raw {
		if m == nil {
			continue
		}
		p := records.StoredMessagePart{
			Type:        strField(m, "type"),
			Text:        strField(m, "text"),
			MediaType:   strField(m, "mediaType"),
			SHA256:      strField(m, "sha256"),
			Data:        strField(m, "data"),
			ArtifactRef: strField(m, "artifactRef"),
		}
		if b, ok := u64Field(m, "bytes"); ok {
			p.Bytes = b
		}
		if w, ok := u64Field(m, "width"); ok {
			p.Width = int(w)
		}
		if h, ok := u64Field(m, "height"); ok {
			p.Height = int(h)
		}
		out = append(out, p)
	}
	return out
}

func structToMap(v any) map[string]any {
	raw, err := util.MarshalNoEscape(v)
	if err != nil {
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil
	}
	return m
}

func conversationRecordFromMap(m map[string]any) *records.ConversationRecord {
	if m == nil {
		return nil
	}
	raw, err := util.MarshalNoEscape(m)
	if err != nil {
		return nil
	}
	var rec records.ConversationRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil
	}
	return &rec
}

func compactionViewFromMap(m map[string]any) *records.CompactionViewRecord {
	if m == nil {
		return nil
	}
	raw, err := util.MarshalNoEscape(m)
	if err != nil {
		return nil
	}
	var rec records.CompactionViewRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil
	}
	return &rec
}

func asMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func loadActiveCompactionView(ws map[string]any, cid string) *records.CompactionViewRecord {
	if ws == nil || cid == "" {
		return nil
	}
	if conv, ok := ws[records.ConversationKey(cid)].(map[string]any); ok && conv != nil {
		if viewID := strField(conv, "activeCompactionViewId"); viewID != "" {
			if raw, ok := ws[records.CompactionViewKey(cid, viewID)].(map[string]any); ok && raw != nil {
				return compactionViewFromMap(raw)
			}
		}
		if cv, ok := conv["compactionView"].(map[string]any); ok && cv != nil {
			return compactionViewFromMap(cv)
		}
	}
	if raw, ok := ws[records.CompactionKey(cid)].(map[string]any); ok && raw != nil {
		return compactionViewFromMap(raw)
	}
	return nil
}

func compactionViewToMap(cv *records.CompactionViewRecord) map[string]any {
	if cv == nil {
		return nil
	}
	return structToMap(cv)
}

func toIndexedMessages(j *storage.Journal, cid string, msgs []map[string]any) []rtcontext.IndexedMessage {
	if len(msgs) == 0 {
		return nil
	}
	seqByIdx := make(map[uint64]uint64, len(msgs))
	if j != nil && cid != "" {
		for _, slot := range j.ActiveConversationMessagesMeta(cid) {
			seqByIdx[slot.Meta.Index] = slot.Seq
		}
	}
	out := make([]rtcontext.IndexedMessage, 0, len(msgs))
	for _, m := range msgs {
		if m == nil {
			continue
		}
		idx, _ := u64Field(m, "index")
		out = append(out, rtcontext.IndexedMessage{
			Index:     idx,
			CommitSeq: seqByIdx[idx],
			Message:   m,
		})
	}
	return out
}

func conversationChange(conv map[string]any) storage.Change {
	return storage.Change{
		ID:    records.ConversationKey(strField(conv, "conversationId")),
		Value: conv,
	}
}

func messageChange(cid string, msg map[string]any) storage.Change {
	idx, _ := u64Field(msg, "index")
	return storage.Change{
		ID:    records.MessageKey(cid, idx),
		Value: msg,
	}
}

func turnChange(cid, turnID string, rec map[string]any) storage.Change {
	return storage.Change{
		ID:    records.TurnKey(cid, turnID),
		Value: rec,
	}
}

func pendingDirectiveChange(cid, requestID string, rec map[string]any) storage.Change {
	return storage.Change{
		ID:    records.PendingDirectiveKey(cid, requestID),
		Value: rec,
	}
}

func requestChange(requestRef string, rec map[string]any) storage.Change {
	return storage.Change{
		ID:    records.RequestKey(requestRef),
		Value: rec,
	}
}

func attemptChange(requestRef string, number uint64, rec map[string]any) storage.Change {
	return storage.Change{
		ID:    records.AttemptKey(requestRef, number),
		Value: rec,
	}
}

func interactionChange(rec records.InteractionRecord) storage.Change {
	return storage.Change{
		ID:    records.InteractionKey(rec.InteractionID),
		Value: structToMap(rec),
	}
}

func boolPtr(b bool) *bool {
	return &b
}
