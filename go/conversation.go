package solarisagent

import (
	"context"

	internalerrors "github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/session"
)

// ==================== ConversationRegistry (Handle 7/11) ====================

// ConversationRegistry manages multi-conversation tree topology, foreground focus,
// safe reparenting, safe-boundary configuration, and irreversible subtree termination.
//
// Zero legacy aliases: uses Terminate() (never Close()).
type ConversationRegistry struct {
	inner *session.ConversationRegistry
}

func (r *ConversationRegistry) ensureOpen() error {
	if r == nil || r.inner == nil {
		return internalerrors.NewService("session-closed", 503, "", nil)
	}
	return nil
}

// List returns all conversations on the active branch.
func (r *ConversationRegistry) List() ([]map[string]any, error) {
	if err := r.ensureOpen(); err != nil {
		return nil, err
	}
	return r.inner.List()
}

// Get returns a scoped ConversationHandle for conversationID.
func (r *ConversationRegistry) Get(conversationID string) (*ConversationHandle, error) {
	if err := r.ensureOpen(); err != nil {
		return nil, err
	}
	h, err := r.inner.Get(conversationID)
	if err != nil {
		return nil, err
	}
	return &ConversationHandle{inner: h}, nil
}

// Foreground returns a scoped ConversationHandle for the current foreground conversation.
func (r *ConversationRegistry) Foreground() (*ConversationHandle, error) {
	if err := r.ensureOpen(); err != nil {
		return nil, err
	}
	h, err := r.inner.Foreground()
	if err != nil {
		return nil, err
	}
	return &ConversationHandle{inner: h}, nil
}

// ChildrenOf returns direct children of parentID, optionally including closed children.
func (r *ConversationRegistry) ChildrenOf(parentID string, includeClosed bool) ([]map[string]any, error) {
	if err := r.ensureOpen(); err != nil {
		return nil, err
	}
	return r.inner.ChildrenOf(parentID, includeClosed)
}

// IsDescendant reports whether targetID is a strict descendant of ancestorID.
func (r *ConversationRegistry) IsDescendant(ancestorID, targetID string) (bool, error) {
	if err := r.ensureOpen(); err != nil {
		return false, err
	}
	return r.inner.IsDescendant(ancestorID, targetID)
}

// HasAnyDescendants reports whether conversationID has any descendants on the active branch.
func (r *ConversationRegistry) HasAnyDescendants(conversationID string) (bool, error) {
	if err := r.ensureOpen(); err != nil {
		return false, err
	}
	return r.inner.HasAnyDescendants(conversationID)
}

// Create creates a new child conversation in the session tree.
func (r *ConversationRegistry) Create(ctx context.Context, opts CreateConversationOptions) (*ConversationHandle, error) {
	if err := r.ensureOpen(); err != nil {
		return nil, err
	}
	h, err := r.inner.Create(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &ConversationHandle{inner: h}, nil
}

// Configure applies a non-waking safe-boundary configuration patch to conversationID.
func (r *ConversationRegistry) Configure(ctx context.Context, conversationID string, patch ConfigureConversationPatch) (*ConfigureConversationResult, error) {
	if err := r.ensureOpen(); err != nil {
		return nil, err
	}
	return r.inner.Configure(ctx, conversationID, patch)
}

// SetForeground switches the session's foreground focus to conversationID.
func (r *ConversationRegistry) SetForeground(ctx context.Context, conversationID string) error {
	if err := r.ensureOpen(); err != nil {
		return err
	}
	return r.inner.SetForeground(ctx, conversationID)
}

// Reparent moves conversationID under newParentID with cycle and depth validation.
func (r *ConversationRegistry) Reparent(ctx context.Context, conversationID, newParentID string) (map[string]any, error) {
	if err := r.ensureOpen(); err != nil {
		return nil, err
	}
	return r.inner.Reparent(ctx, conversationID, newParentID)
}

// Terminate irreversibly terminates conversationID and its non-root subtree.
func (r *ConversationRegistry) Terminate(ctx context.Context, conversationID string) (*TerminateConversationResult, error) {
	if err := r.ensureOpen(); err != nil {
		return nil, err
	}
	return r.inner.Terminate(ctx, conversationID)
}

// ==================== ConversationHandle (Handle 8/11) ====================

// ConversationHandle is the opaque scoped handle for one conversation inside a live Session.
//
// Exposes the unified 5 directive verbs (`Submit`/`SubmitParts`, `Steer`/`SteerMessage`,
// `Interrupt`, `Directive`, `Cancel`) plus `Configure`, `Terminate`, `PostToInbox`,
// `Resume`, `WhenIdle`, `Sideband`, `Probe`, `Compact`, `Watch`, and scoped read-only queries.
//
// Zero legacy aliases: NO Close() (use Terminate()) and NO FollowUp() (use Submit()).
type ConversationHandle struct {
	inner *session.ConversationHandle
}

func (h *ConversationHandle) ensureOpen() error {
	if h == nil || h.inner == nil {
		return internalerrors.NewService("session-closed", 503, "", nil)
	}
	return nil
}

// ID returns the conversation identifier bound to this handle.
func (h *ConversationHandle) ID() string {
	if h == nil || h.inner == nil {
		return ""
	}
	return h.inner.ID()
}

// Snapshot returns a read-only JSON snapshot of the conversation record.
func (h *ConversationHandle) Snapshot() (map[string]any, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Snapshot()
}

// Phase returns the current 11-phase ReActLoop execution phase of this conversation.
func (h *ConversationHandle) Phase() TurnPhase {
	if h == nil || h.inner == nil {
		return PhaseClosed
	}
	return h.inner.Phase()
}

// Submit sends a followUp text message directive to this conversation.
func (h *ConversationHandle) Submit(ctx context.Context, text string, opts ...SubmitOptions) (*DirectiveResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Submit(ctx, text, opts...)
}

// SubmitParts sends a multimodal followUp message directive (text + image parts).
func (h *ConversationHandle) SubmitParts(ctx context.Context, parts []ContentPart, opts ...SubmitOptions) (*DirectiveResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.SubmitParts(ctx, parts, opts...)
}

// Steer sends a steer directive to this conversation.
func (h *ConversationHandle) Steer(ctx context.Context, opts SteerOptions) (*DirectiveResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Steer(ctx, opts)
}

// SteerMessage sends a steer directive carrying a user text message.
func (h *ConversationHandle) SteerMessage(ctx context.Context, text string, opts ...SteerOptions) (*DirectiveResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.SteerMessage(ctx, text, opts...)
}

// Interrupt preempts active work on this conversation.
func (h *ConversationHandle) Interrupt(ctx context.Context, opts InterruptOptions) (*DirectiveResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Interrupt(ctx, opts)
}

// Directive submits an orthogonal directive to this conversation.
func (h *ConversationHandle) Directive(ctx context.Context, opts DirectiveOptions) (*DirectiveResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Directive(ctx, opts)
}

// Cancel stops in-flight work while keeping persistent conversations open.
func (h *ConversationHandle) Cancel(ctx context.Context, opts ...CancelOptions) (*DirectiveResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Cancel(ctx, opts...)
}

// Configure applies a non-waking safe-boundary configuration patch.
func (h *ConversationHandle) Configure(ctx context.Context, patch ConfigureConversationPatch) (*ConfigureConversationResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Configure(ctx, patch)
}

// Terminate irreversibly terminates this non-root conversation and its subtree.
func (h *ConversationHandle) Terminate(ctx context.Context) (*TerminateConversationResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Terminate(ctx)
}

// PostToInbox durably writes an external message to this conversation's inbox.
func (h *ConversationHandle) PostToInbox(ctx context.Context, opts PostToInboxOptions) (*PostToInboxResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	res, err := h.inner.PostToInbox(ctx, opts)
	if err != nil {
		return nil, err
	}
	return wrapPostToInboxResult(res), nil
}

// Resume resumes this conversation when paused.
func (h *ConversationHandle) Resume(ctx context.Context) (*ResumeResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Resume(ctx)
}

// WhenIdle blocks until this conversation becomes idle without blocking on busy siblings.
func (h *ConversationHandle) WhenIdle(ctx context.Context) error {
	if err := h.ensureOpen(); err != nil {
		return err
	}
	return h.inner.WhenIdle(ctx)
}

// Sideband runs a non-intrusive 3-phase sideband sampling pass on this conversation.
func (h *ConversationHandle) Sideband(ctx context.Context, opts SidebandOptions) (*SidebandResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Sideband(ctx, toInternalSidebandOptions(opts))
}

// Probe runs a read-only probe against this conversation's closed prefix.
func (h *ConversationHandle) Probe(ctx context.Context, opts ProbeOptions) (*SidebandResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Probe(ctx, opts)
}

// Compact triggers an explicit manual selective compaction on this conversation.
func (h *ConversationHandle) Compact(ctx context.Context, opts CompactOptions) (*CompactResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Compact(ctx, opts)
}

// Watch subscribes to a bounded WatchStream scoped to this conversation.
func (h *ConversationHandle) Watch(ctx context.Context, opts WatchOptions) (*WatchStream, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	ws, err := h.inner.Watch(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &WatchStream{inner: ws}, nil
}

// Activity returns the live ActivityView scoped to this conversation.
func (h *ConversationHandle) Activity() (ActivityView, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Activity()
}

// Context returns the read-only ContextView for this conversation.
func (h *ConversationHandle) Context() (*ContextView, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Context()
}

// ContextBudget returns the pure-memory ContextBudgetView for this conversation.
func (h *ConversationHandle) ContextBudget() (*ContextBudgetView, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.ContextBudget()
}

// ListTools lists evaluated tools for this conversation optionally filtered by filter.
func (h *ConversationHandle) ListTools(filter *ToolListFilter) ([]SessionToolEntry, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.ListTools(filter)
}

// TaskBoard returns this conversation's current TaskBoardRecord, or nil if absent.
func (h *ConversationHandle) TaskBoard() (*TaskBoardRecord, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.TaskBoard()
}

// Response returns the latest assistant response view for this conversation.
func (h *ConversationHandle) Response() (map[string]any, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Response()
}

// Turns returns all turns for this conversation on the active branch.
func (h *ConversationHandle) Turns() ([]map[string]any, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Turns()
}

// Messages returns all messages for this conversation on the active branch.
func (h *ConversationHandle) Messages() ([]map[string]any, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Messages()
}

// MessagesPage queries a branch-aware, cursor/range-paginated message page for this conversation.
func (h *ConversationHandle) MessagesPage(query MessagesPageQuery, opts MessagesPageOptions) (*MessagesPage, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.MessagesPage(query, opts)
}

// MessageSummaries returns compact message metadata summaries for this conversation.
func (h *ConversationHandle) MessageSummaries(opts MessageSummariesOptions) (*MessageSummaryPage, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.MessageSummaries(opts)
}

// ToolFacts returns all tool call facts for this conversation on the active branch.
func (h *ConversationHandle) ToolFacts() ([]ToolFact, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.ToolFacts()
}

// ToolFactsByRefs performs deduplicated batch tool call fact lookups scoped to this conversation.
func (h *ConversationHandle) ToolFactsByRefs(branchID string, callRefs []string, opts ToolFactsByRefsOptions) (*ToolFactsByRefsResult, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.ToolFactsByRefs(branchID, callRefs, opts)
}

// Usage returns the `usage-statistics@1.0.0` report scoped to this conversation.
func (h *ConversationHandle) Usage() (*UsageReport, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.Usage()
}

// UsageQuery projects aggregated token usage filtered by query and scoped to this conversation.
func (h *ConversationHandle) UsageQuery(query UsageQuery) (*UsageReport, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	return h.inner.UsageQuery(query)
}
