package session

import (
	"os"
	"sync"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/observation"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
)

// SessionInspector is a 100% lock-free, point-in-time read-only inspection handle backed
// by a pinned read-only *storage.Journal. It NEVER acquires a storage volume lock, NEVER
// repairs torn tails, NEVER writes sidecar indices, and NEVER exposes *storage.Journal.
//
// After Close() is invoked (idempotently), every query method returns `503 session-closed`.
type SessionInspector struct {
	mu           sync.Mutex
	sessionID    string
	journal      *storage.Journal
	artifactsDir string
	closed       bool
}

// NewSessionInspector wraps an already-opened pinned read-only *storage.Journal.
func NewSessionInspector(sessionID string, journal *storage.Journal, artifactsDir string) *SessionInspector {
	resolvedArtifacts := observation.ResolveArtifactsDir(journal, artifactsDir)
	return &SessionInspector{
		sessionID:    sessionID,
		journal:      journal,
		artifactsDir: resolvedArtifacts,
	}
}

// OpenSessionInspector opens a lock-free pinned read-only SessionInspector for journalPath.
func OpenSessionInspector(sessionID, journalPath, indexDir, artifactsDir string) (*SessionInspector, error) {
	j, err := storage.OpenPinnedReadOnly(journalPath, storage.JournalOpenOptions{
		SessionID: sessionID,
		IndexDir:  indexDir,
	})
	if err != nil {
		return nil, err
	}
	return NewSessionInspector(sessionID, j, artifactsDir), nil
}

// OpenSessionInspectorFile opens a lock-free pinned read-only SessionInspector bound to an
// already-opened *os.File pinned at snapshotLimitOffset (used for TOCTOU-free inspection).
func OpenSessionInspectorFile(
	sessionID string,
	journalPath string,
	file *os.File,
	snapshotLimitOffset uint64,
	indexDir string,
	artifactsDir string,
) (*SessionInspector, error) {
	j, err := storage.OpenPinnedReadOnlyFile(journalPath, file, snapshotLimitOffset, storage.JournalOpenOptions{
		SessionID: sessionID,
		IndexDir:  indexDir,
	})
	if err != nil {
		return nil, err
	}
	return NewSessionInspector(sessionID, j, artifactsDir), nil
}

// SessionID returns the session identifier bound to this inspector.
func (ins *SessionInspector) SessionID() string {
	ins.mu.Lock()
	id := ins.sessionID
	ins.mu.Unlock()
	return id
}

func (ins *SessionInspector) withJournal(fn func(j *storage.Journal, sessionID, artifactsDir string) error) error {
	ins.mu.Lock()
	defer ins.mu.Unlock()
	if ins.closed || ins.journal == nil {
		return errors.NewService("session-closed", 503, "", nil)
	}
	return fn(ins.journal, ins.sessionID, ins.artifactsDir)
}

// View returns the exact 11-field lock-free InspectorSessionView omitting `implementation`.
func (ins *SessionInspector) View() (*observation.InspectorSessionView, error) {
	var out *observation.InspectorSessionView
	err := ins.withJournal(func(j *storage.Journal, sessionID, _ string) error {
		v, vErr := observation.BuildInspectorSessionView(j, sessionID)
		if vErr != nil {
			return vErr
		}
		out = v
		return nil
	})
	return out, err
}

// Conversations projects active-branch conversation summaries with zero journal body preads.
func (ins *SessionInspector) Conversations() ([]map[string]any, error) {
	var out []map[string]any
	err := ins.withJournal(func(j *storage.Journal, _, _ string) error {
		out = observation.ConversationsSummary(j)
		return nil
	})
	return out, err
}

// Branches returns all timeline branch summaries ordered deterministically.
func (ins *SessionInspector) Branches() ([]observation.BranchSummary, error) {
	var out []observation.BranchSummary
	err := ins.withJournal(func(j *storage.Journal, _, _ string) error {
		b, bErr := observation.Branches(j)
		if bErr != nil {
			return bErr
		}
		out = b
		return nil
	})
	return out, err
}

// Turns returns all turns for conversationID on the active branch (empty defaults to foreground).
func (ins *SessionInspector) Turns(conversationID string) ([]map[string]any, error) {
	return ins.TurnsInBranch("", conversationID)
}

// TurnsInBranch returns all turns for conversationID on branchID (empty defaults to active branch).
func (ins *SessionInspector) TurnsInBranch(branchID, conversationID string) ([]map[string]any, error) {
	var out []map[string]any
	err := ins.withJournal(func(j *storage.Journal, _, _ string) error {
		cid := conversationID
		if cid == "" && branchID == "" {
			meta, _ := j.WorkingSet()[records.SessionMetaKey].(map[string]any)
			cid = records.ForegroundConversationIDFromMeta(meta)
		}
		list, tErr := observation.TurnsInBranch(j, branchID, cid)
		if tErr != nil {
			return tErr
		}
		out = list
		return nil
	})
	return out, err
}

// MessagesPage queries a branch-aware, cursor/range-paginated, byte-budgeted message page.
func (ins *SessionInspector) MessagesPage(
	query observation.MessagesPageQuery,
	opts observation.MessagesPageOptions,
) (*observation.MessagesPage, error) {
	var out *observation.MessagesPage
	err := ins.withJournal(func(j *storage.Journal, _, _ string) error {
		p, pErr := observation.QueryMessagesPage(j, query, opts)
		if pErr != nil {
			return pErr
		}
		out = p
		return nil
	})
	return out, err
}

// MessageSummaries returns compact message metadata summaries with zero body preads.
func (ins *SessionInspector) MessageSummaries(opts observation.MessageSummariesOptions) (*observation.MessageSummaryPage, error) {
	var out *observation.MessageSummaryPage
	err := ins.withJournal(func(j *storage.Journal, _, _ string) error {
		p, pErr := observation.MessageSummaries(j, opts)
		if pErr != nil {
			return pErr
		}
		out = p
		return nil
	})
	return out, err
}

// ToolFacts returns all tool call facts for conversationID on the active branch (zero disk reads).
func (ins *SessionInspector) ToolFacts(conversationID string) ([]map[string]any, error) {
	return ins.ToolFactsInBranch("", conversationID, observation.ToolFactsOptions{})
}

// ToolFactsWithOptions returns filtered/paginated tool call facts on the active branch.
func (ins *SessionInspector) ToolFactsWithOptions(conversationID string, opts observation.ToolFactsOptions) ([]map[string]any, error) {
	return ins.ToolFactsInBranch("", conversationID, opts)
}

// ToolFactsInBranch returns indexed, branch-aware tool call facts.
func (ins *SessionInspector) ToolFactsInBranch(
	branchID string,
	conversationID string,
	opts observation.ToolFactsOptions,
) ([]map[string]any, error) {
	var out []map[string]any
	err := ins.withJournal(func(j *storage.Journal, _, artifactsDir string) error {
		if opts.ArtifactsDir == "" {
			opts.ArtifactsDir = artifactsDir
		}
		facts, fErr := observation.ToolFactsInBranch(j, branchID, conversationID, opts)
		if fErr != nil {
			return fErr
		}
		out = facts
		return nil
	})
	return out, err
}

// ToolFactsByRefs performs deduplicated batch O(k) tool call fact lookups.
func (ins *SessionInspector) ToolFactsByRefs(
	branchID string,
	callRefs []string,
	opts observation.ToolFactsByRefsOptions,
) (*observation.ToolFactsByRefsResult, error) {
	var out *observation.ToolFactsByRefsResult
	err := ins.withJournal(func(j *storage.Journal, _, artifactsDir string) error {
		if opts.ArtifactsDir == "" {
			opts.ArtifactsDir = artifactsDir
		}
		res, fErr := observation.ToolFactsByRefs(j, branchID, callRefs, opts)
		if fErr != nil {
			return fErr
		}
		out = res
		return nil
	})
	return out, err
}

// ToolValue hydrates the full tool result payload for callRef on the active branch.
func (ins *SessionInspector) ToolValue(callRef string) (any, error) {
	return ins.ToolValueInBranch("", callRef)
}

// ToolValueInBranch hydrates the full tool result payload for callRef on branchID.
func (ins *SessionInspector) ToolValueInBranch(branchID, callRef string) (any, error) {
	var out any
	err := ins.withJournal(func(j *storage.Journal, _, artifactsDir string) error {
		val, vErr := observation.ToolValueInBranch(j, branchID, callRef, artifactsDir)
		if vErr != nil {
			return vErr
		}
		out = val
		return nil
	})
	return out, err
}

// ArtifactSource resolves branch-scoped artifact provenance purely from SecondaryMetaIndex.
func (ins *SessionInspector) ArtifactSource(branchID, artifactRef string) (*observation.ArtifactSource, error) {
	var out *observation.ArtifactSource
	err := ins.withJournal(func(j *storage.Journal, _, _ string) error {
		src, sErr := observation.ResolveArtifactSource(j, branchID, artifactRef)
		if sErr != nil {
			return sErr
		}
		out = src
		return nil
	})
	return out, err
}

// ReadArtifact performs branch-scoped, symlink-safe, full-file SHA-256-verified artifact slicing.
func (ins *SessionInspector) ReadArtifact(
	branchID string,
	artifactRef string,
	opts observation.ReadArtifactOptions,
) (*observation.ArtifactSlice, error) {
	var out *observation.ArtifactSlice
	err := ins.withJournal(func(j *storage.Journal, _, artifactsDir string) error {
		if opts.ArtifactsDir == "" {
			opts.ArtifactsDir = artifactsDir
		}
		sl, rErr := observation.ReadArtifact(j, branchID, artifactRef, opts)
		if rErr != nil {
			return rErr
		}
		out = sl
		return nil
	})
	return out, err
}

// UsageQuery projects aggregated token usage filtered by query.
func (ins *SessionInspector) UsageQuery(query records.UsageQuery) (*records.UsageReport, error) {
	var out *records.UsageReport
	err := ins.withJournal(func(j *storage.Journal, _, _ string) error {
		rep, uErr := observation.UsageQuery(j, query)
		if uErr != nil {
			return uErr
		}
		out = rep
		return nil
	})
	return out, err
}

// Usage returns the full session usage report on the active branch.
func (ins *SessionInspector) Usage() (*records.UsageReport, error) {
	return ins.UsageQuery(records.UsageQuery{})
}

// SafePoints returns all safe points visible on branchID (empty defaults to active branch)
// sorted deterministically by (node.Seq ASC, pointId ASC).
func (ins *SessionInspector) SafePoints(branchID string) ([]SafePointEntry, error) {
	var out []SafePointEntry
	err := ins.withJournal(func(j *storage.Journal, _, _ string) error {
		pts, pErr := safePointsInJournal(j, branchID)
		if pErr != nil {
			return pErr
		}
		out = pts
		return nil
	})
	return out, err
}

// ListSafePoints returns paginated safe points visible on opts.BranchID (empty defaults to
// active branch), rejecting limit == 0 (`400 invalid-cursor`) and unknown branches (`404 branch-not-found`).
func (ins *SessionInspector) ListSafePoints(opts SafePointsOptions) (*SafePointsPage, error) {
	var out *SafePointsPage
	err := ins.withJournal(func(j *storage.Journal, _, _ string) error {
		page, pErr := listSafePointsInJournal(j, opts)
		if pErr != nil {
			return pErr
		}
		out = page
		return nil
	})
	return out, err
}

// Close releases the pinned read-only journal file descriptor idempotently.
// All subsequent query calls fail with `503 session-closed`.
func (ins *SessionInspector) Close() error {
	ins.mu.Lock()
	if ins.closed {
		ins.mu.Unlock()
		return nil
	}
	ins.closed = true
	j := ins.journal
	ins.journal = nil
	ins.mu.Unlock()

	if j != nil {
		return j.CloseWithoutPublish()
	}
	return nil
}
