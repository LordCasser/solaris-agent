package session

import (
	"context"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/observation"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/execution"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/sideband"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
)

// SubmitOptions configures ConversationHandle.Submit / SubmitParts.
type SubmitOptions struct {
	RequestID string
	Behaviors []DirectiveBehavior
}

// SteerOptions configures ConversationHandle.Steer / SteerMessage.
type SteerOptions struct {
	RequestID string
	Behaviors []DirectiveBehavior
}

// InterruptOptions configures ConversationHandle.Interrupt.
type InterruptOptions struct {
	RequestID               string
	Behaviors               []DirectiveBehavior
	ReclaimQueuedInputs     *bool
	CancelRunningTools      *bool
	DiscardUncommittedDraft *bool
}

// CancelOptions configures ConversationHandle.Cancel.
type CancelOptions struct {
	RequestID           string
	CascadeChildren     *bool
	ReclaimQueuedInputs *bool
}

// ConversationHandle is the scoped handle for one conversation inside a live Session.
//
// Exposes the unified 5 directive verbs (`Submit`, `Steer`, `Interrupt`, `Directive`, `Cancel`)
// plus `Configure`, `Terminate`, `PostToInbox`, `Resume`, `WhenIdle`, `Sideband`, `Probe`,
// `Compact`, and scoped read-only observation queries.
//
// Zero legacy aliases: NO `Close()` (use `Terminate()`) and NO `FollowUp()` (use `Submit()`).
type ConversationHandle struct {
	session *Session
	cid     string
}

// ID returns the immutable conversation identifier bound to this handle.
func (h *ConversationHandle) ID() string {
	return h.cid
}

// Snapshot returns a cloned JSON map snapshot of this conversation's durable record on the
// active branch, or `404 conversation-not-found` if absent.
func (h *ConversationHandle) Snapshot() (map[string]any, error) {
	var out map[string]any
	err := h.session.core.WithState(context.Background(), func(st *host.SessionState) error {
		conv := st.GetConversation(h.cid)
		if conv == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{
				"conversationId": h.cid,
			})
		}
		out = cloneMap(conv)
		return nil
	})
	return out, err
}

// Phase returns the conversation driver's current 11-phase ReActLoop state.
func (h *ConversationHandle) Phase() execution.TurnPhase {
	if d := h.session.DriverIfExists(h.cid); d != nil {
		return d.Phase()
	}
	var phase = execution.PhaseIdle
	_ = h.session.core.WithState(context.Background(), func(st *host.SessionState) error {
		conv := st.GetConversation(h.cid)
		if conv == nil {
			return nil
		}
		switch records.ConversationLifecycle(strField(conv, "lifecycle")) {
		case records.LifecycleClosed:
			phase = execution.PhaseClosed
		case records.LifecyclePaused:
			phase = execution.PhasePaused
		case records.LifecycleActive:
			phase = execution.PhaseBoundaryCommit
		default:
			phase = execution.PhaseIdle
		}
		return nil
	})
	return phase
}

// ==================== Unified 5 Directive Verbs ====================

// Submit sends a `followUp` text message directive to this conversation.
func (h *ConversationHandle) Submit(ctx context.Context, text string, opts ...SubmitOptions) (*DirectiveResult, error) {
	var o SubmitOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	behaviors := make([]DirectiveBehavior, 0, len(o.Behaviors)+1)
	behaviors = append(behaviors, o.Behaviors...)
	behaviors = append(behaviors, BehaviorMessage(text))
	return h.session.Directive(ctx, h.cid, DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		RequestID: o.RequestID,
		Behaviors: behaviors,
	})
}

// SubmitParts sends a multimodal `followUp` message directive (text + image parts) to this conversation.
func (h *ConversationHandle) SubmitParts(ctx context.Context, parts []definitions.ContentPart, opts ...SubmitOptions) (*DirectiveResult, error) {
	var o SubmitOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	behaviors := make([]DirectiveBehavior, 0, len(o.Behaviors)+1)
	behaviors = append(behaviors, o.Behaviors...)
	behaviors = append(behaviors, BehaviorMessageParts(parts))
	return h.session.Directive(ctx, h.cid, DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		RequestID: o.RequestID,
		Behaviors: behaviors,
	})
}

// Steer sends a `steer` directive to this conversation with the provided options/behaviors.
func (h *ConversationHandle) Steer(ctx context.Context, opts SteerOptions) (*DirectiveResult, error) {
	return h.session.Directive(ctx, h.cid, DirectiveOptions{
		Control:   execution.DirectiveSteer,
		RequestID: opts.RequestID,
		Behaviors: opts.Behaviors,
	})
}

// SteerMessage sends a `steer` directive carrying a user text message (plus optional behaviors).
func (h *ConversationHandle) SteerMessage(ctx context.Context, text string, opts ...SteerOptions) (*DirectiveResult, error) {
	var o SteerOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	behaviors := make([]DirectiveBehavior, 0, len(o.Behaviors)+1)
	behaviors = append(behaviors, o.Behaviors...)
	behaviors = append(behaviors, BehaviorMessage(text))
	return h.session.Directive(ctx, h.cid, DirectiveOptions{
		Control:   execution.DirectiveSteer,
		RequestID: o.RequestID,
		Behaviors: behaviors,
	})
}

// Interrupt sends an `interrupt` directive to this conversation (empty Behaviors -> WUNTRACED pause).
func (h *ConversationHandle) Interrupt(ctx context.Context, opts InterruptOptions) (*DirectiveResult, error) {
	return h.session.Directive(ctx, h.cid, DirectiveOptions{
		Control:                 execution.DirectiveInterrupt,
		RequestID:               opts.RequestID,
		Behaviors:               opts.Behaviors,
		ReclaimQueuedInputs:     opts.ReclaimQueuedInputs,
		CancelRunningTools:      opts.CancelRunningTools,
		DiscardUncommittedDraft: opts.DiscardUncommittedDraft,
	})
}

// Directive executes an orthogonal directive against this conversation.
func (h *ConversationHandle) Directive(ctx context.Context, opts DirectiveOptions) (*DirectiveResult, error) {
	return h.session.Directive(ctx, h.cid, opts)
}

// Cancel sends a `cancel` directive to this conversation (never closing persistent conversations).
func (h *ConversationHandle) Cancel(ctx context.Context, opts ...CancelOptions) (*DirectiveResult, error) {
	var o CancelOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	return h.session.Directive(ctx, h.cid, DirectiveOptions{
		Control:             execution.DirectiveCancel,
		RequestID:           o.RequestID,
		CascadeChildren:     o.CascadeChildren,
		ReclaimQueuedInputs: o.ReclaimQueuedInputs,
	})
}

// ==================== Lifecycle, Configuration, Inbox & Sideband ====================

// Configure applies a non-waking safe-boundary `(model, effort, maxOutputTokens)` patch.
func (h *ConversationHandle) Configure(ctx context.Context, patch ConfigureConversationPatch) (*ConfigureConversationResult, error) {
	return h.session.ConfigureConversation(ctx, h.cid, patch)
}

// Terminate permanently closes this conversation and its entire descendant subtree.
// Rejects closing the root conversation with `409 cannot-close-root`.
func (h *ConversationHandle) Terminate(ctx context.Context) (*TerminateConversationResult, error) {
	return h.session.Conversations().Terminate(ctx, h.cid)
}

// PostToInbox posts a durable inbox event targeted at this conversation.
func (h *ConversationHandle) PostToInbox(ctx context.Context, opts PostToInboxOptions) (*collaboration.PostToInboxResult, error) {
	opts.ConversationID = h.cid
	return h.session.PostToInbox(ctx, opts)
}

// Resume resumes this paused conversation (`paused -> active`), preflighting quota and bindingFallback.
func (h *ConversationHandle) Resume(ctx context.Context) (*ResumeResult, error) {
	return h.session.Resume(ctx, h.cid)
}

// WhenIdle blocks with ZERO polling until this conversation is idle (never blocked by busy siblings).
func (h *ConversationHandle) WhenIdle(ctx context.Context) error {
	return h.session.WhenConversationIdle(ctx, h.cid)
}

// Sideband runs a read-only point-in-time sideband query scoped to this conversation.
func (h *ConversationHandle) Sideband(ctx context.Context, opts sideband.SidebandOptions) (*sideband.SidebandResult, error) {
	opts.ConversationID = h.cid
	return h.session.RunSideband(ctx, opts)
}

// Probe runs a structured read-only probe scoped to this conversation.
func (h *ConversationHandle) Probe(ctx context.Context, opts sideband.ProbeOptions) (*sideband.SidebandResult, error) {
	return h.session.RunProbe(ctx, h.cid, opts)
}

// Compact triggers an explicit manual selective compaction on this conversation.
func (h *ConversationHandle) Compact(ctx context.Context, opts execution.CompactOptions) (*execution.CompactResult, error) {
	return h.session.Compact(ctx, h.cid, opts)
}

// ==================== Scoped Read-Only Queries & Watch ====================

// TaskBoard returns this conversation's durable TaskBoardRecord, or nil if absent.
func (h *ConversationHandle) TaskBoard() (*records.TaskBoardRecord, error) {
	return h.session.TaskBoard(h.cid)
}

// Context returns this conversation's full read-only ContextView.
func (h *ConversationHandle) Context() (*ContextView, error) {
	return h.session.Context(h.cid)
}

// ContextBudget returns this conversation's pure-memory calibrated ContextBudgetView.
func (h *ConversationHandle) ContextBudget() (*ContextBudgetView, error) {
	return h.session.ContextBudget(h.cid)
}

// Messages loads all committed messages for this conversation on the active branch.
func (h *ConversationHandle) Messages() ([]map[string]any, error) {
	return h.session.Messages(h.cid)
}

// MessagesPage queries a byte-budgeted lazy message page scoped to this conversation.
func (h *ConversationHandle) MessagesPage(
	query observation.MessagesPageQuery,
	opts observation.MessagesPageOptions,
) (*observation.MessagesPage, error) {
	opts.ConversationID = h.cid
	return h.session.MessagesPage(query, opts)
}

// MessageSummaries returns compact message metadata summaries scoped to this conversation.
func (h *ConversationHandle) MessageSummaries(opts observation.MessageSummariesOptions) (*observation.MessageSummaryPage, error) {
	opts.ConversationID = h.cid
	return h.session.MessageSummaries(opts)
}

// Turns returns all turns for this conversation on the active branch.
func (h *ConversationHandle) Turns() ([]map[string]any, error) {
	return h.session.Turns(h.cid)
}

// Activity returns the live ActivityView filtered to this conversation.
func (h *ConversationHandle) Activity() (observation.ActivityView, error) {
	return h.session.ConversationActivity(h.cid)
}

// Response returns the latest completed turn response for this conversation, or nil.
func (h *ConversationHandle) Response() (map[string]any, error) {
	return h.session.LastResponse(h.cid)
}

// ToolFacts returns all tool call facts for this conversation on the active branch.
func (h *ConversationHandle) ToolFacts() ([]map[string]any, error) {
	return h.session.ToolFacts(h.cid)
}

// ToolFactsByRefs performs deduplicated batch O(k) tool call fact lookups scoped to this conversation.
func (h *ConversationHandle) ToolFactsByRefs(
	branchID string,
	callRefs []string,
	opts observation.ToolFactsByRefsOptions,
) (*observation.ToolFactsByRefsResult, error) {
	opts.ConversationID = h.cid
	return h.session.ToolFactsByRefs(branchID, callRefs, opts)
}

// UsageQuery projects aggregated token usage scoped to this conversation.
func (h *ConversationHandle) UsageQuery(query records.UsageQuery) (*records.UsageReport, error) {
	query.ConversationID = h.cid
	return h.session.UsageQuery(query)
}

// Usage returns this conversation's aggregated usage report on the active branch.
func (h *ConversationHandle) Usage() (*records.UsageReport, error) {
	return h.UsageQuery(records.UsageQuery{})
}

// ListTools returns the 6-state effective tool entries scoped to this conversation.
func (h *ConversationHandle) ListTools(filter *surface.ToolListFilter) ([]surface.SessionToolEntry, error) {
	return h.session.ListTools(h.cid, filter)
}

// Watch subscribes to a conversation-filtered live WatchStream beginning with an initial snapshot.
func (h *ConversationHandle) Watch(ctx context.Context, opts WatchOptions) (*observation.WatchStream, error) {
	opts.ConversationID = h.cid
	return h.session.Watch(ctx, opts)
}
