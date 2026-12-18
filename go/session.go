package solarisagent

import (
	"context"

	internalerrors "github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/sideband"
	"github.com/LordCasser/solaris-agent/go/v2/internal/session"
)

// ==================== Translated Public DTOs ====================

// PostToInboxResult is the durable receipt returned by Session.PostToInbox and
// ConversationHandle.PostToInbox.
type PostToInboxResult struct {
	MessageID      string              `json:"messageId"`
	ConversationID string              `json:"conversationId"`
	Status         string              `json:"status"` // "woken" | "queued"
	Delivery       PostToInboxDelivery `json:"delivery"`
	Woke           bool                `json:"woke"`
	Coalesced      bool                `json:"coalesced"`
	CoalesceCount  int                 `json:"coalesceCount"`
	CommitSeq      uint64              `json:"commitSeq"`
	Replayed       bool                `json:"replayed,omitzero"`
	RequestID      string              `json:"requestId,omitempty"`
	TurnID         string              `json:"turnId,omitempty"`
	Wake           PostToInboxWakeMode `json:"wake,omitempty"`
}

func wrapPostToInboxResult(res *collaboration.PostToInboxResult) *PostToInboxResult {
	if res == nil {
		return nil
	}
	return &PostToInboxResult{
		MessageID:      res.MessageID,
		ConversationID: res.ConversationID,
		Status:         res.Status,
		Delivery:       res.Delivery,
		Woke:           res.Woke,
		Coalesced:      res.Coalesced,
		CoalesceCount:  res.CoalesceCount,
		CommitSeq:      res.CommitSeq,
		Replayed:       res.Replayed,
		RequestID:      res.RequestID,
		TurnID:         res.TurnID,
		Wake:           res.Wake,
	}
}

// SidebandOptions configures one non-intrusive 3-phase conversation sideband execution.
type SidebandOptions struct {
	ConversationID            string
	Purpose                   string
	Prompt                    string
	PromptParts               []ContentPart
	SystemSuffix              string
	Model                     string
	Effort                    Override[string]
	MaxOutputTokens           Override[uint64]
	ToolsMode                 SidebandToolsMode
	ResponseFormat            map[string]any
	OutputSchema              map[string]any
	AbortIfOverBudget         bool
	AllowClosed               bool
	ProjectedMessagesOverride []map[string]any
	DirectiveBuilder          func(snap *SnapshotView) (prompt string, projectedOverride []map[string]any, ok bool, err error)
	OnComplete                func(ctx context.Context, output SidebandOutput, commit *SidebandCommit) error
}

func toInternalSidebandOptions(opts SidebandOptions) sideband.SidebandOptions {
	out := sideband.SidebandOptions{
		ConversationID:            opts.ConversationID,
		Purpose:                   opts.Purpose,
		Prompt:                    opts.Prompt,
		PromptParts:               opts.PromptParts,
		SystemSuffix:              opts.SystemSuffix,
		Model:                     opts.Model,
		Effort:                    opts.Effort,
		MaxOutputTokens:           opts.MaxOutputTokens,
		ToolsMode:                 opts.ToolsMode,
		ResponseFormat:            opts.ResponseFormat,
		OutputSchema:              opts.OutputSchema,
		AbortIfOverBudget:         opts.AbortIfOverBudget,
		AllowClosed:               opts.AllowClosed,
		ProjectedMessagesOverride: opts.ProjectedMessagesOverride,
		DirectiveBuilder:          opts.DirectiveBuilder,
	}
	if opts.OnComplete != nil {
		onComplete := opts.OnComplete
		out.OnComplete = func(ctx context.Context, output sideband.SidebandOutput, commit *sideband.SidebandCommit) error {
			var wrapped *SidebandCommit
			if commit != nil {
				wrapped = &SidebandCommit{inner: commit}
			}
			return onComplete(ctx, output, wrapped)
		}
	}
	return out
}

// ==================== SidebandCommit (Handle 4/11) ====================

// SidebandCommit is the sealed single-use CAS writeback handle passed exclusively to
// SidebandOptions.OnComplete.
type SidebandCommit struct {
	inner *sideband.SidebandCommit
}

func (c *SidebandCommit) ensureValid() error {
	if c == nil || c.inner == nil {
		return internalerrors.NewService("sideband-sealed", 409, "", nil)
	}
	return nil
}

// BranchID returns the active timeline branch ID captured in Phase 1.
func (c *SidebandCommit) BranchID() string {
	if c == nil || c.inner == nil {
		return ""
	}
	return c.inner.BranchID()
}

// SnapshotSeq returns the journal commit sequence captured in Phase 1.
func (c *SidebandCommit) SnapshotSeq() uint64 {
	if c == nil || c.inner == nil {
		return 0
	}
	return c.inner.SnapshotSeq()
}

// RecordEvent records one validated persistent runtime event onto the target conversation.
func (c *SidebandCommit) RecordEvent(spec RuntimeEventSpec) error {
	if err := c.ensureValid(); err != nil {
		return err
	}
	return c.inner.RecordEvent(spec)
}

// CommitCompactionView atomically persists a CompactionViewRecord via CAS.
func (c *SidebandCommit) CommitCompactionView(view CompactionViewRecord) error {
	if err := c.ensureValid(); err != nil {
		return err
	}
	return c.inner.CommitCompactionView(view)
}

// SetConversationMeta performs a bounded top-level merge-patch on conversation metadata.
func (c *SidebandCommit) SetConversationMeta(patch map[string]any) error {
	if err := c.ensureValid(); err != nil {
		return err
	}
	return c.inner.SetConversationMeta(patch)
}

// ==================== Session (Handle 5/11) ====================

// Session is the opaque live session handle coordinating conversations, execution,
// persistent HITL interactions, overrides, timeline operations, and observation streams.
type Session struct {
	inner *session.Session
}

func (s *Session) ensureOpen() error {
	if s == nil || s.inner == nil {
		return internalerrors.NewService("session-closed", 503, "", nil)
	}
	return nil
}

// SessionID returns the immutable session identifier.
func (s *Session) SessionID() string {
	if s == nil || s.inner == nil {
		return ""
	}
	return s.inner.SessionID()
}

// Close releases all in-process resources, drains background goroutines, and closes
// storage handles idempotently.
func (s *Session) Close(ctx context.Context) error {
	if s == nil || s.inner == nil {
		return nil
	}
	return s.inner.Close(ctx)
}

// Recover runs explicit two-phase deterministic crash recovery on the session.
func (s *Session) Recover(ctx context.Context) (RecoverResult, error) {
	if err := s.ensureOpen(); err != nil {
		return RecoverResult{}, err
	}
	return s.inner.Recover(ctx)
}

// WhenIdle blocks until every conversation in the session is idle, ctx is cancelled,
// or the session closes.
func (s *Session) WhenIdle(ctx context.Context) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	return s.inner.WhenIdle(ctx)
}

// WhenConversationIdle blocks until conversationID is idle without blocking on busy siblings.
func (s *Session) WhenConversationIdle(ctx context.Context, conversationID string) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	return s.inner.WhenConversationIdle(ctx, conversationID)
}

// Conversations returns the opaque ConversationRegistry handle for managing tree topology.
func (s *Session) Conversations() *ConversationRegistry {
	if s == nil || s.inner == nil {
		return &ConversationRegistry{}
	}
	return &ConversationRegistry{inner: s.inner.Conversations()}
}

// Conversation returns a scoped ConversationHandle for conversationID (empty defaults to foreground).
func (s *Session) Conversation(conversationID string) (*ConversationHandle, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	h, err := s.inner.Conversation(conversationID)
	if err != nil {
		return nil, err
	}
	return &ConversationHandle{inner: h}, nil
}

// Interactions returns the opaque persistent HITL InteractionChannel handle.
func (s *Session) Interactions() *InteractionChannel {
	if s == nil || s.inner == nil {
		return &InteractionChannel{}
	}
	return &InteractionChannel{inner: s.inner.Interactions()}
}

// Submit sends a followUp text message directive to conversationID (empty defaults to foreground).
func (s *Session) Submit(ctx context.Context, conversationID, text string, opts ...SubmitOptions) (*DirectiveResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Submit(ctx, conversationID, text, opts...)
}

// SubmitParts sends a multimodal followUp directive to conversationID (empty defaults to foreground).
func (s *Session) SubmitParts(ctx context.Context, conversationID string, parts []ContentPart, opts ...SubmitOptions) (*DirectiveResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.SubmitParts(ctx, conversationID, parts, opts...)
}

// Directive submits a general orthogonal directive to conversationID (empty defaults to foreground).
func (s *Session) Directive(ctx context.Context, conversationID string, opts DirectiveOptions) (*DirectiveResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Directive(ctx, conversationID, opts)
}

// CancelConversation cancels active work on conversationID without closing persistent conversations.
func (s *Session) CancelConversation(ctx context.Context, conversationID string, opts ...CancelOptions) (*DirectiveResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.CancelConversation(ctx, conversationID, opts...)
}

// ConfigureConversation applies a non-waking safe-boundary configuration patch to conversationID.
func (s *Session) ConfigureConversation(ctx context.Context, conversationID string, patch ConfigureConversationPatch) (*ConfigureConversationResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ConfigureConversation(ctx, conversationID, patch)
}

// Resume resumes one paused conversation (empty conversationID targets foreground).
func (s *Session) Resume(ctx context.Context, conversationID string) (*ResumeResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Resume(ctx, conversationID)
}

// ResumeAll atomically preflights and resumes all paused conversations on the active branch.
func (s *Session) ResumeAll(ctx context.Context) ([]ResumeResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ResumeAll(ctx)
}

// PostToInbox durably writes an external message to a conversation's inbox.
func (s *Session) PostToInbox(ctx context.Context, opts PostToInboxOptions) (*PostToInboxResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	res, err := s.inner.PostToInbox(ctx, opts)
	if err != nil {
		return nil, err
	}
	return wrapPostToInboxResult(res), nil
}

// RunSideband runs a non-intrusive 3-phase sideband sampling pass on a conversation.
func (s *Session) RunSideband(ctx context.Context, opts SidebandOptions) (*SidebandResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.RunSideband(ctx, toInternalSidebandOptions(opts))
}

// RunProbe runs a read-only probe built on top of RunSideband.
func (s *Session) RunProbe(ctx context.Context, conversationID string, opts ProbeOptions) (*SidebandResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.RunProbe(ctx, conversationID, opts)
}

// Compact triggers an explicit manual selective compaction on conversationID.
func (s *Session) Compact(ctx context.Context, conversationID string, opts CompactOptions) (*CompactResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Compact(ctx, conversationID, opts)
}

// ImplementationInfo returns the structural v7 implementation status and compatibility diagnostics.
func (s *Session) ImplementationInfo() (*ImplementationStatus, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ImplementationInfo()
}

// Rebind explicitly accepts the live server implementation hash on a drifted session.
func (s *Session) Rebind(ctx context.Context, opts RebindOptions) (*ImplementationStatus, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Rebind(ctx, opts)
}

// Rewind creates or switches to a branch anchored at a historical safePoint.
func (s *Session) Rewind(ctx context.Context, opts RewindOptions) (*RewindResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Rewind(ctx, opts)
}

// Overrides returns the current 3-layer tool/group override view.
func (s *Session) Overrides() (SessionOverridesView, error) {
	if err := s.ensureOpen(); err != nil {
		return SessionOverridesView{}, err
	}
	return s.inner.Overrides()
}

// SetOverrides applies a 3-state tool/group override patch to memory or session scope.
func (s *Session) SetOverrides(ctx context.Context, patch SessionOverridesPatch, opts ...SetOverridesOptions) (SessionOverridesView, error) {
	if err := s.ensureOpen(); err != nil {
		return SessionOverridesView{}, err
	}
	return s.inner.SetOverrides(ctx, patch, opts...)
}

// UpdateLimits updates mutable session-level limit overrides.
func (s *Session) UpdateLimits(ctx context.Context, patch map[string]any) (map[string]any, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.UpdateLimits(ctx, patch)
}

// UpdateMetadata performs a bounded top-level merge-patch on session metadata.
func (s *Session) UpdateMetadata(ctx context.Context, patch map[string]any, opts ...UpdateMetadataOptions) (map[string]any, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.UpdateMetadata(ctx, patch, opts...)
}

// Watch subscribes to a bounded WatchStream of session or conversation observation events.
func (s *Session) Watch(ctx context.Context, opts WatchOptions) (*WatchStream, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	ws, err := s.inner.Watch(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &WatchStream{inner: ws}, nil
}

// View returns the live read-only SessionView.
func (s *Session) View() (*SessionView, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.View()
}

// SessionSummary returns the fault-tolerant SessionSummary projection for this session.
func (s *Session) SessionSummary() (SessionSummary, error) {
	if err := s.ensureOpen(); err != nil {
		return SessionSummary{}, err
	}
	return s.inner.SessionSummary()
}

// Activity returns the live session-wide ActivityView.
func (s *Session) Activity() (ActivityView, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Activity()
}

// ConversationActivity returns the live ActivityView filtered to conversationID.
func (s *Session) ConversationActivity(conversationID string) (ActivityView, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ConversationActivity(conversationID)
}

// Context returns the read-only ContextView for conversationID.
func (s *Session) Context(conversationID string) (*ContextView, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Context(conversationID)
}

// ContextBudget returns the pure-memory ContextBudgetView for conversationID.
func (s *Session) ContextBudget(conversationID string) (*ContextBudgetView, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ContextBudget(conversationID)
}

// ListTools lists evaluated tools for conversationID optionally filtered by filter.
func (s *Session) ListTools(conversationID string, filter *ToolListFilter) ([]SessionToolEntry, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ListTools(conversationID, filter)
}

// TaskBoard returns the current TaskBoardRecord for conversationID, or nil if absent.
func (s *Session) TaskBoard(conversationID string) (*TaskBoardRecord, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.TaskBoard(conversationID)
}

// LastResponse returns the latest assistant response view for conversationID.
func (s *Session) LastResponse(conversationID string) (map[string]any, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.LastResponse(conversationID)
}

// Branches returns all timeline branches sorted deterministically.
func (s *Session) Branches() ([]BranchSummary, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Branches()
}

// SafePoints returns all safe points visible on branchID (empty defaults to active branch).
func (s *Session) SafePoints(branchID string) ([]SafePointEntry, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.SafePoints(branchID)
}

// ListSafePoints returns paginated safe points visible on opts.BranchID.
func (s *Session) ListSafePoints(opts SafePointsOptions) (*SafePointsPage, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ListSafePoints(opts)
}

// Turns returns all turns for conversationID on the active branch.
func (s *Session) Turns(conversationID string) ([]map[string]any, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Turns(conversationID)
}

// TurnsInBranch returns all turns for conversationID on branchID.
func (s *Session) TurnsInBranch(branchID, conversationID string) ([]map[string]any, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.TurnsInBranch(branchID, conversationID)
}

// Messages returns all messages for conversationID on the active branch.
func (s *Session) Messages(conversationID string) ([]map[string]any, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Messages(conversationID)
}

// MessagesPage queries a branch-aware, cursor/range-paginated, byte-budgeted message page.
func (s *Session) MessagesPage(query MessagesPageQuery, opts MessagesPageOptions) (*MessagesPage, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.MessagesPage(query, opts)
}

// MessageSummaries returns compact message metadata summaries with zero body preads.
func (s *Session) MessageSummaries(opts MessageSummariesOptions) (*MessageSummaryPage, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.MessageSummaries(opts)
}

// ToolFacts returns all tool call facts for conversationID on the active branch.
func (s *Session) ToolFacts(conversationID string) ([]ToolFact, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ToolFacts(conversationID)
}

// ToolFactsWithOptions returns filtered/paginated tool call facts on the active branch.
func (s *Session) ToolFactsWithOptions(conversationID string, opts ToolFactsOptions) ([]ToolFact, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ToolFactsWithOptions(conversationID, opts)
}

// ToolFactsInBranch returns indexed, branch-aware tool call facts.
func (s *Session) ToolFactsInBranch(branchID, conversationID string, opts ToolFactsOptions) ([]ToolFact, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ToolFactsInBranch(branchID, conversationID, opts)
}

// ToolFactsByRefs performs deduplicated batch O(k) tool call fact lookups.
func (s *Session) ToolFactsByRefs(branchID string, callRefs []string, opts ToolFactsByRefsOptions) (*ToolFactsByRefsResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ToolFactsByRefs(branchID, callRefs, opts)
}

// ToolValue hydrates the full tool result payload for callRef on the active branch.
func (s *Session) ToolValue(callRef string) (any, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ToolValue(callRef)
}

// ToolValueInBranch hydrates the full tool result payload for callRef on branchID.
func (s *Session) ToolValueInBranch(branchID, callRef string) (any, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ToolValueInBranch(branchID, callRef)
}

// ArtifactSource resolves branch-scoped artifact provenance metadata with zero disk I/O.
func (s *Session) ArtifactSource(branchID, artifactRef string) (*ArtifactSource, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ArtifactSource(branchID, artifactRef)
}

// ReadArtifact performs branch-scoped, symlink-safe, SHA-256-verified artifact slicing.
func (s *Session) ReadArtifact(branchID, artifactRef string, opts ReadArtifactOptions) (*ArtifactSlice, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ReadArtifact(branchID, artifactRef, opts)
}

// Usage returns the full `usage-statistics@1.0.0` report on the active branch.
func (s *Session) Usage() (*UsageReport, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Usage()
}

// UsageQuery projects aggregated token usage filtered by query.
func (s *Session) UsageQuery(query UsageQuery) (*UsageReport, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.UsageQuery(query)
}

// ==================== SessionInspector (Handle 6/11) ====================

// SessionInspector is an opaque, lock-free, point-in-time read-only inspection handle
// over a persisted session snapshot.
type SessionInspector struct {
	inner *session.SessionInspector
}

func (ins *SessionInspector) ensureOpen() error {
	if ins == nil || ins.inner == nil {
		return internalerrors.NewService("session-closed", 503, "", nil)
	}
	return nil
}

// SessionID returns the session identifier bound to this inspector.
func (ins *SessionInspector) SessionID() string {
	if ins == nil || ins.inner == nil {
		return ""
	}
	return ins.inner.SessionID()
}

// View returns the 11-field lock-free InspectorSessionView omitting `implementation`.
func (ins *SessionInspector) View() (*InspectorSessionView, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.View()
}

// Conversations returns all conversations on the inspected session's active branch.
func (ins *SessionInspector) Conversations() ([]map[string]any, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.Conversations()
}

// Branches returns all timeline branches sorted deterministically.
func (ins *SessionInspector) Branches() ([]BranchSummary, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.Branches()
}

// SafePoints returns all safe points visible on branchID (empty defaults to active branch).
func (ins *SessionInspector) SafePoints(branchID string) ([]SafePointEntry, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.SafePoints(branchID)
}

// ListSafePoints returns paginated safe points visible on opts.BranchID.
func (ins *SessionInspector) ListSafePoints(opts SafePointsOptions) (*SafePointsPage, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.ListSafePoints(opts)
}

// Turns returns all turns for conversationID on the active branch.
func (ins *SessionInspector) Turns(conversationID string) ([]map[string]any, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.Turns(conversationID)
}

// TurnsInBranch returns all turns for conversationID on branchID.
func (ins *SessionInspector) TurnsInBranch(branchID, conversationID string) ([]map[string]any, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.TurnsInBranch(branchID, conversationID)
}

// MessagesPage queries a branch-aware, cursor/range-paginated, byte-budgeted message page.
func (ins *SessionInspector) MessagesPage(query MessagesPageQuery, opts MessagesPageOptions) (*MessagesPage, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.MessagesPage(query, opts)
}

// MessageSummaries returns compact message metadata summaries with zero body preads.
func (ins *SessionInspector) MessageSummaries(opts MessageSummariesOptions) (*MessageSummaryPage, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.MessageSummaries(opts)
}

// ToolFacts returns all tool call facts for conversationID on the active branch.
func (ins *SessionInspector) ToolFacts(conversationID string) ([]ToolFact, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.ToolFacts(conversationID)
}

// ToolFactsWithOptions returns filtered/paginated tool call facts on the active branch.
func (ins *SessionInspector) ToolFactsWithOptions(conversationID string, opts ToolFactsOptions) ([]ToolFact, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.ToolFactsWithOptions(conversationID, opts)
}

// ToolFactsInBranch returns indexed, branch-aware tool call facts.
func (ins *SessionInspector) ToolFactsInBranch(branchID, conversationID string, opts ToolFactsOptions) ([]ToolFact, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.ToolFactsInBranch(branchID, conversationID, opts)
}

// ToolFactsByRefs performs deduplicated batch O(k) tool call fact lookups.
func (ins *SessionInspector) ToolFactsByRefs(branchID string, callRefs []string, opts ToolFactsByRefsOptions) (*ToolFactsByRefsResult, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.ToolFactsByRefs(branchID, callRefs, opts)
}

// ToolValue hydrates the full tool result payload for callRef on the active branch.
func (ins *SessionInspector) ToolValue(callRef string) (any, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.ToolValue(callRef)
}

// ToolValueInBranch hydrates the full tool result payload for callRef on branchID.
func (ins *SessionInspector) ToolValueInBranch(branchID, callRef string) (any, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.ToolValueInBranch(branchID, callRef)
}

// ArtifactSource resolves branch-scoped artifact provenance metadata with zero disk I/O.
func (ins *SessionInspector) ArtifactSource(branchID, artifactRef string) (*ArtifactSource, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.ArtifactSource(branchID, artifactRef)
}

// ReadArtifact performs branch-scoped, symlink-safe, SHA-256-verified artifact slicing.
func (ins *SessionInspector) ReadArtifact(branchID, artifactRef string, opts ReadArtifactOptions) (*ArtifactSlice, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.ReadArtifact(branchID, artifactRef, opts)
}

// Usage returns the full `usage-statistics@1.0.0` report on the active branch.
func (ins *SessionInspector) Usage() (*UsageReport, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.Usage()
}

// UsageQuery projects aggregated token usage filtered by query.
func (ins *SessionInspector) UsageQuery(query UsageQuery) (*UsageReport, error) {
	if err := ins.ensureOpen(); err != nil {
		return nil, err
	}
	return ins.inner.UsageQuery(query)
}

// Close releases the pinned read-only file descriptor idempotently.
func (ins *SessionInspector) Close() error {
	if ins == nil || ins.inner == nil {
		return nil
	}
	return ins.inner.Close()
}
