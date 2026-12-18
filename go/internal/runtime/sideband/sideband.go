// Package sideband implements Solaris Go SDK's L4.3 non-intrusive dual-mode
// (`inherit` | `disabled`) sideband sampling engine, read-only `probe` wrapper,
// bounded in-step model retry loop with armed cancel guard, and single-use sealed
// `SidebandCommit` CAS writeback handle.
//
// Layer 4, subRank 3: imports ONLY stdlib, L0 (errors, util), L1 (definitions, records),
// L2 (storage, llm, llm/{projection,wire,estimate}), L3 (surface), L4.0 (tools),
// L4.1 (host), and L4.2 (rtcontext). Never imports interaction, collaboration,
// execution, or L5.
package sideband

import (
	"cmp"
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/estimate"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/errorpolicy"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

var validSidebandPurposes = []string{
	"sideband",
	"probe",
	"compaction",
}

var (
	errAbortOverBudget  = stderrors.New("sideband: abort over budget")
	errBuilderCancelled = stderrors.New("sideband: directive builder aborted")
)

// ==================== Public Types ====================

// SnapshotView exposes the read-only closed snapshot captured atomically during Phase 1
// to optional internal DirectiveBuilder hooks (e.g. selective compaction prefix fitting).
type SnapshotView struct {
	ConversationID       string
	BranchID             string
	ActiveBranchID       string
	SnapshotSeq          uint64
	ClosedEnd            uint64
	TargetClosed         bool
	Profile              *definitions.ProfileDefinition
	ClosedMessages       []map[string]any
	Units                []rtcontext.ContextUnit
	CompactionView       *records.CompactionViewRecord
	StagedEvents         []records.RuntimeEventRecord
	AvailableInputBudget uint64
	EstimateWireTokens   func(projectedMessages []map[string]any, prompt string) (uint64, error)
}

// SidebandOptions configures one non-intrusive 3-phase conversation sideband execution.
type SidebandOptions struct {
	ConversationID    string
	Purpose           string // "sideband" (default) | "probe" | "compaction"
	Prompt            string
	PromptParts       []definitions.ContentPart
	SystemSuffix      string
	Model             string
	Effort            definitions.Override[string]
	MaxOutputTokens   definitions.Override[uint64]
	ToolsMode         definitions.SidebandToolsMode // "inherit" (default) | "disabled"
	ResponseFormat    map[string]any
	OutputSchema      map[string]any
	AbortIfOverBudget bool
	AllowClosed       bool
	// ProjectedMessagesOverride optionally replaces the closed+compacted+staged history projection
	// (used when selective compaction fits a prefix [u_1..u_k] into budget).
	ProjectedMessagesOverride []map[string]any
	// DirectiveBuilder optionally constructs the prompt and optional projected override atomically
	// from the captured Phase 1 snapshot. Returning ok=false aborts cleanly with zero model calls.
	DirectiveBuilder func(snap *SnapshotView) (prompt string, projectedOverride []map[string]any, ok bool, err error)
	// OnComplete executes unlocked after Stage 3a commits request.result + attempt(succeeded)
	// while sideband:<cid>:<runId> remains "running". Buffered SidebandCommit mutations are
	// applied atomically with sideband:<cid>:<runId> ("completed") in Stage 3c once OnComplete
	// returns nil.
	OnComplete func(ctx context.Context, output SidebandOutput, commit *SidebandCommit) error
}

// ProbeOptions configures a read-only conversation probe built on top of RunSideband.
type ProbeOptions struct {
	Prompt          string
	OutputSchema    map[string]any
	Model           string
	Effort          definitions.Override[string]
	MaxOutputTokens definitions.Override[uint64]
	ToolsMode       definitions.SidebandToolsMode
}

// SidebandOutput holds the validated model sampling outcome delivered to OnComplete and returned
// inside SidebandResult.
type SidebandOutput struct {
	RequestRef   string
	Attempt      uint64
	Text         string
	Blocks       []map[string]any
	StopReason   string
	Usage        wire.Usage
	FinalFields  []string
	SnapshotSeq  uint64
	ParsedOutput any
}

// SidebandResult is the structured return value of RunSideband and RunProbe.
type SidebandResult struct {
	RunID      string
	RequestRef string
	Output     SidebandOutput
	Committed  bool
	OverBudget bool
	// CommitSeq is the exact journal commit sequence of the Stage 3 terminal commit
	// (`sideband:<cid>:<runId>` settled to "completed" alongside any atomic writebacks).
	CommitSeq uint64
	// CompactionCommitSeq is the exact journal commit sequence of the Stage 3 atomic commit
	// when a buffered CommitCompactionView was actually persisted (0 otherwise).
	CompactionCommitSeq uint64
	// WritebackSkippedClosed is true when OnComplete buffered one or more writeback mutations
	// that were silently skipped as a no-op because the target conversation was closed/closing.
	WritebackSkippedClosed bool
}

// ==================== SidebandCommit (Sealed Single-Use Buffered CAS Handle) ====================

// SidebandCommit is the controlled writeback handle passed exclusively to SidebandOptions.OnComplete.
// Every mutating method validates arguments and seal state immediately and buffers its mutations in
// memory (never committing eagerly in separate transactions). After OnComplete returns nil, RunSideband
// acquires SessionCore.mu ONCE in Stage 3c to atomically apply all buffered mutations (silently skipping
// closed/closing targets) alongside transitioning `sideband:<cid>:<runId>` to `"completed"` in a single
// commit batch. If OnComplete returns an error or panics, all buffered mutations are discarded and
// `sideband:<cid>:<runId>` transitions directly from `"running"` to `"failed"`.
// Once OnComplete returns (or fails/panics), SidebandCommit is permanently sealed and any subsequent
// call fails immediately with `409 sideband-sealed`.
type SidebandCommit struct {
	cid            string
	branchID       string
	activeBranchID string
	snapshotSeq    uint64

	mu             sync.Mutex
	sealed         bool
	events         []records.RuntimeEventSpec
	compactionView *records.CompactionViewRecord
	metaPatches    []map[string]any
}

func newSidebandCommit(
	cid, branchID, activeBranchID string,
	snapshotSeq uint64,
) *SidebandCommit {
	return &SidebandCommit{
		cid:            cid,
		branchID:       branchID,
		activeBranchID: activeBranchID,
		snapshotSeq:    snapshotSeq,
	}
}

func (c *SidebandCommit) seal() {
	c.mu.Lock()
	c.sealed = true
	c.mu.Unlock()
}

func (c *SidebandCommit) takeMutations() (
	events []records.RuntimeEventSpec,
	compView *records.CompactionViewRecord,
	metaPatches []map[string]any,
	hasAny bool,
) {
	c.mu.Lock()
	events = c.events
	compView = c.compactionView
	metaPatches = c.metaPatches
	c.events = nil
	c.compactionView = nil
	c.metaPatches = nil
	c.mu.Unlock()
	hasAny = len(events) > 0 || compView != nil || len(metaPatches) > 0
	return events, compView, metaPatches, hasAny
}

// SnapshotSeq returns the journal commit sequence captured in Phase 1.
func (c *SidebandCommit) SnapshotSeq() uint64 {
	return c.snapshotSeq
}

// BranchID returns the active timeline branch ID captured in Phase 1.
func (c *SidebandCommit) BranchID() string {
	return c.branchID
}

// RecordEvent validates spec against the closed 9-kind persistent runtime event whitelist
// (`records.PersistentRuntimeEventKinds`) and buffers it for atomic Stage 3c commit.
// During Stage 3c commit:
//   - Closed/closing targets silently skip writeback as a no-op (zero orphan writes);
//   - On `idle` targets: materializes directly into `conv:<cid>:msg:<next>` (`role: "event"`),
//     advances `messageCount`, keeps `stagedEvents == []`, and emits a safe point when
//     `IsPointReadyWithOverlayLocked` holds;
//   - On `active` or `paused` targets: appends to `conversation:<cid>.stagedEvents` so subsequent
//     sideband snapshots observe it immediately and the next BoundaryCommit/idle materializes it.
func (c *SidebandCommit) RecordEvent(spec records.RuntimeEventSpec) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sealed {
		return errors.NewService("sideband-sealed", 409, "", nil)
	}

	validated, err := records.ValidatePersistentRuntimeEvent(spec)
	if err != nil {
		return err
	}
	if len(validated.Parts) > 0 {
		if _, err := util.CanonicalJSONBytes(validated.Parts); err != nil {
			return errors.NewService("invalid-input", 400, "", map[string]any{"field": "parts"})
		}
	}

	cloned := records.RuntimeEventSpec{
		Event:   validated.Event,
		Content: validated.Content,
	}
	if len(validated.Meta) > 0 {
		cloned.Meta, _ = util.DeepCloneJSON(validated.Meta).(map[string]any)
	}
	if len(validated.Parts) > 0 {
		cloned.Parts = slices.Clone(validated.Parts)
	}
	c.events = append(c.events, cloned)
	return nil
}

// CommitCompactionView validates view and buffers it for atomic Stage 3c CAS persistence of
// `conv:<cid>:compaction:<viewId>` and `conversation:<cid>.activeCompactionViewId`, preserving
// any concurrent tail messages beyond `view.CoveredThroughMsgIndex` lock-free.
//
// During Stage 3c commit, closed/closing targets and stale candidates (branch changed,
// `view.CoveredThroughSeq <= existing.CoveredThroughSeq`, or
// `view.CoveredThroughMsgIndex >= live.messageCount`) are silently skipped as no-ops.
func (c *SidebandCommit) CommitCompactionView(view records.CompactionViewRecord) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sealed {
		return errors.NewService("sideband-sealed", 409, "", nil)
	}
	if view.ConversationID != "" && view.ConversationID != c.cid {
		return errors.NewService("invalid-change", 400, "", map[string]any{"reason": "conversation-mismatch"})
	}
	if view.ConversationID == "" {
		view.ConversationID = c.cid
	}
	if view.ViewID == "" {
		view.ViewID = util.NewID("cv_")
	}
	if view.BranchID == "" {
		view.BranchID = c.branchID
	}
	if view.CreatedAt == "" {
		view.CreatedAt = util.NowISO()
	}

	cloned := cloneCompactionViewRecord(view)
	c.compactionView = &cloned
	return nil
}

// SetConversationMeta validates a bounded (`<= 16_384` UTF-8 bytes) top-level merge-patch
// on `conversation:<cid>.metadata` and buffers it for atomic Stage 3c commit: top-level nil
// deletes the key, nested nil values are preserved verbatim, and an empty resulting map omits
// `metadata`. Closed/closing targets silently skip writeback during Stage 3c.
func (c *SidebandCommit) SetConversationMeta(patch map[string]any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sealed {
		return errors.NewService("sideband-sealed", 409, "", nil)
	}
	if patch == nil {
		return errors.NewService("invalid-input", 400, "", map[string]any{"field": "metadata"})
	}
	if _, err := util.CanonicalJSONBytes(patch); err != nil {
		return errors.NewService("invalid-input", 400, "", map[string]any{"field": "metadata"})
	}

	// Pre-validate cumulative buffered metadata size immediately so oversized patches fail
	// synchronously inside OnComplete without corrupting previously buffered patches.
	candidate := make(map[string]any)
	for _, prev := range c.metaPatches {
		applyMetaPatchInPlace(candidate, prev)
	}
	clonedPatch, _ := util.DeepCloneJSON(patch).(map[string]any)
	if clonedPatch == nil {
		clonedPatch = map[string]any{}
	}
	applyMetaPatchInPlace(candidate, clonedPatch)
	if len(candidate) > 0 {
		encoded, err := util.MarshalNoEscape(candidate)
		if err != nil {
			return errors.NewService("invalid-input", 400, "", map[string]any{"field": "metadata"})
		}
		if len(encoded) > records.MaxConversationMetadataBytes {
			return errors.NewService("invalid-input", 400, "", map[string]any{
				"field":    "metadata",
				"maxBytes": records.MaxConversationMetadataBytes,
			})
		}
	}

	c.metaPatches = append(c.metaPatches, clonedPatch)
	return nil
}

func applyMetaPatchInPlace(dst map[string]any, patch map[string]any) {
	for k, v := range patch {
		if v == nil {
			delete(dst, k)
		} else {
			dst[k] = util.DeepCloneJSON(v)
		}
	}
}

func cloneCompactionViewRecord(v records.CompactionViewRecord) records.CompactionViewRecord {
	cp := v
	if v.ParentViewID != nil {
		s := *v.ParentViewID
		cp.ParentViewID = &s
	}
	if v.NextUnitOrdinal != nil {
		n := *v.NextUnitOrdinal
		cp.NextUnitOrdinal = &n
	}
	if v.NextSummaryOrdinal != nil {
		n := *v.NextSummaryOrdinal
		cp.NextSummaryOrdinal = &n
	}
	if len(v.Entries) > 0 {
		cp.Entries = make([]records.CompactionViewEntry, len(v.Entries))
		for i, e := range v.Entries {
			ec := e
			if len(e.PreservedRefs) > 0 {
				ec.PreservedRefs = slices.Clone(e.PreservedRefs)
			}
			if len(e.UnitRanges) > 0 {
				ec.UnitRanges = slices.Clone(e.UnitRanges)
			}
			if len(e.SummaryRanges) > 0 {
				ec.SummaryRanges = slices.Clone(e.SummaryRanges)
			}
			cp.Entries[i] = ec
		}
	}
	return cp
}

func matchesLiveBranchLocked(st *host.SessionState, live map[string]any, branchID, activeBranchID string) bool {
	liveBranch := activeBranchIDFromWS(st.Journal.WorkingSet())
	if branchID != "" && liveBranch != branchID {
		return false
	}
	liveActiveBranch, _ := live["activeBranchId"].(string)
	if activeBranchID != "" && liveActiveBranch != activeBranchID {
		return false
	}
	return true
}

// ==================== Retry Helpers ====================

// ComputeRetryDelayMS computes bounded exponential backoff with equal jitter `[0.5, 1.0)`
// after `failedAttempt` (`>= 1`), honoring `retryAfterMS` up to `policy.MaxDelayMS`:
//
//	min(policy.MaxDelayMS, max(floor(expBase * (0.5 + 0.5*U)), retryAfterMS))
func ComputeRetryDelayMS(policy definitions.ResolvedModelRetry, failedAttempt uint64, retryAfterMS uint64) uint64 {
	return errorpolicy.ComputeRetryDelayMS(policy, failedAttempt, retryAfterMS)
}

// BuildAttemptRetryEvent constructs the 17th WatchStream transient event (`type: "attempt_retry"`).
// For non-turn purposes (`purpose != "turn"`), `turnId` is omitted and `hadDelta` is forced to `false`.
// `details` is sanitized through `errors.PublicDiagnostics` and omitted when empty.
func BuildAttemptRetryEvent(
	commitSeq uint64,
	conversationID string,
	turnID string,
	requestRef string,
	purpose string,
	model string,
	failedAttempt uint64,
	maxAttempts uint32,
	delayMS uint64,
	code string,
	hadDelta bool,
	rawDetails map[string]any,
) map[string]any {
	ev := map[string]any{
		"type":           "attempt_retry",
		"commitSeq":      commitSeq,
		"conversationId": conversationID,
		"requestRef":     requestRef,
		"purpose":        purpose,
		"model":          model,
		"failedAttempt":  failedAttempt,
		"nextAttempt":    failedAttempt + 1,
		"maxAttempts":    maxAttempts,
		"delayMs":        delayMS,
		"code":           code,
		"hadDelta":       purpose == "turn" && hadDelta,
	}
	if purpose == "turn" && turnID != "" {
		ev["turnId"] = turnID
	}
	if sanitized := errors.PublicDiagnostics(code, rawDetails); len(sanitized) > 0 {
		ev["details"] = sanitized
	}
	return ev
}

// ==================== Cancel Cleanup Guard ====================

// sidebandCancelGuard ensures that if RunSideband panics or exits abruptly:
//   - while `attempt:<ref>:<k>` is live `pending` (`armed == true`), `:k` is settled as `cancelled`
//     preserving any observed partial usage;
//   - while `sideband:<cid>:<runId>` is still `running` (`sidebandLive == true`), it is settled as
//     `cancelled` so zero `running` residue ever poisons `pointReady()` / `rewind` / `rebind`;
//   - disarmed BEFORE committing terminal `:k` and kept disarmed throughout backoff sleep so
//     cancellation/panic during sleep NEVER corrupts `:k` or writes a phantom `:(k+1)`.
type sidebandCancelGuard struct {
	core          *host.SessionCore
	reqRef        string
	cid           string
	parentCID     string
	purpose       string
	modelKey      string
	runRecord     records.SidebandRunRecord
	attemptNumber atomic.Uint64
	armed         atomic.Bool
	sidebandLive  atomic.Bool

	mu           sync.Mutex
	startedAt    string
	partialUsage wire.Usage
	finalFields  []string
}

func (g *sidebandCancelGuard) prepareAttempt(num uint64, startedAt string) {
	g.attemptNumber.Store(num)
	g.mu.Lock()
	g.startedAt = startedAt
	g.partialUsage = wire.Usage{}
	g.finalFields = nil
	g.mu.Unlock()
}

func (g *sidebandCancelGuard) arm() {
	g.armed.Store(true)
}

func (g *sidebandCancelGuard) disarm() {
	g.armed.Store(false)
}

func (g *sidebandCancelGuard) recordUsage(u wire.Usage, finalFields []string) {
	g.mu.Lock()
	g.partialUsage = u.Clone()
	g.finalFields = wire.CloneFinalFields(finalFields)
	g.mu.Unlock()
}

func runModelAttemptSafely(
	ctx context.Context,
	proto wire.Protocol,
	req wire.ModelRequest,
) (out llm.AttemptOutcome, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = errors.NewService("internal-error", 500, fmt.Sprintf("sideband model attempt panicked: %v", r), nil)
		}
	}()
	return llm.RunModelAttempt(ctx, proto, req, nil)
}

func (g *sidebandCancelGuard) settleSidebandShutdown(status string) {
	if !g.sidebandLive.Swap(false) {
		return
	}
	rec := g.runRecord
	rec.Status = status
	rec.FinishedAt = util.NowISO()
	_ = g.core.WithStateForShutdown(func(st *host.SessionState) error {
		_, err := g.core.CommitAccountingChangesLocked(st, []storage.Change{
			{ID: records.SidebandKey(g.cid, rec.RunID), Value: rec},
		})
		return err
	})
}

func (g *sidebandCancelGuard) cleanupOnExit() {
	wasArmed := g.armed.Swap(false)
	wasSidebandLive := g.sidebandLive.Swap(false)
	if !wasArmed && !wasSidebandLive {
		return
	}
	finishedAt := util.NowISO()
	changes := make([]storage.Change, 0, 2)
	if wasArmed {
		attemptNum := g.attemptNumber.Load()
		g.mu.Lock()
		started := g.startedAt
		pUsage := g.partialUsage.Clone()
		pFF := wire.CloneFinalFields(g.finalFields)
		g.mu.Unlock()
		attRec := buildTerminalAttemptMap(
			g.reqRef,
			attemptNum,
			g.cid,
			g.parentCID,
			g.purpose,
			g.modelKey,
			"cancelled",
			started,
			finishedAt,
			pUsage,
			pFF,
			map[string]any{"code": "cancelled"},
			"",
			"",
			nil,
			"",
		)
		changes = append(changes, storage.Change{
			ID:    records.AttemptKey(g.reqRef, attemptNum),
			Value: attRec,
		})
	}
	if wasSidebandLive {
		rec := g.runRecord
		rec.Status = "cancelled"
		rec.FinishedAt = finishedAt
		changes = append(changes, storage.Change{
			ID:    records.SidebandKey(g.cid, rec.RunID),
			Value: rec,
		})
	}
	if len(changes) > 0 {
		_ = g.core.WithStateForShutdown(func(st *host.SessionState) error {
			_, err := g.core.CommitAccountingChangesLocked(st, changes)
			return err
		})
	}
}

// ==================== Phase 1 Snapshot State ====================

type sidebandSnapshot struct {
	runID                  string
	reqRef                 string
	startedAt              string
	purpose                string
	sessionID              string
	conversationID         string
	parentCID              string
	profileID              string
	branchID               string
	activeBranchID         string
	snapshotSeq            uint64
	targetClosedAtSnapshot bool
	chosenModel            string
	providerID             string
	wireProtocol           errorpolicy.ModelProtocol
	modelBindingHash       string
	credRef                string
	artifactsDir           string
	protocol               wire.Protocol
	wireReq                wire.ModelRequest
	reqRecord              map[string]any
	runningRecord          records.SidebandRunRecord
	modelRetry             definitions.ResolvedModelRetry
	errorPolicy            errorpolicy.ModelErrorPolicy
}

// ==================== 3-Phase Sideband Execution ====================

// RunSideband executes the 3-phase non-intrusive conversation sideband sampling protocol:
//   - Entry: registers per-conversation `InFlightSidebands` tracking for `WhenIdle()` and links
//     caller cancellation with `core.InternalContext()` via `context.AfterFunc`.
//   - Phase 1 (short commit lock): validates existence/compatibility/closed status, captures a
//     closed-boundary snapshot + `stagedEvents` overlay, resolves effective model/effort/maxOutputTokens
//     purely in memory without mutating disk, assembles the dual-mode (`inherit` | `disabled`)
//     `wire.ModelRequest` with `SkipImageHydration: true` (zero disk I/O under lock) and zero Layer 7
//     notices, enforces optional `AbortIfOverBudget` preflight, and persists `request:<ref>` +
//     `sideband:<cid>:<runId> (running)` via `CommitAccountingChangesLocked`.
//   - Phase 2 (unlocked): hydrates offloaded image artifacts outside `SessionCore.mu` via
//     `rtcontext.HydrateModelMessages`, then runs single-request bounded retry sampling
//     (`Profile.limits.modelRetry`) with per-attempt credential re-resolution, partial usage capture,
//     equal-jitter backoff + `Retry-After`, 0ms cancel preemption, `attempt_retry` emission after
//     failed commit, and armed cancel guard.
//   - Phase 3 (atomic Stage 3a/3b/3c): when `OnComplete != nil`, Stage 3a commits `request.result` +
//     `attempt(succeeded)` BEFORE running `OnComplete` outside `SessionCore.mu` while keeping
//     `sideband:<cid>:<runId>` `"running"`; Stage 3b executes `OnComplete(surface.WithoutCommitLock(ctx),
//     output, commit)` with `defer recover()` and immediate `commit.seal()`, buffering validated
//     `SidebandCommit` mutations in memory; Stage 3c acquires `SessionCore.mu` ONCE to atomically
//     apply buffered mutations (silently skipping closed/closing targets) alongside settling
//     `sideband:<cid>:<runId>` to `"completed"` in a single commit batch (or discards all buffered
//     mutations and transitions `"running" -> "failed"` if `OnComplete` errors or panics).
func RunSideband(ctx context.Context, core *host.SessionCore, opts SidebandOptions) (*SidebandResult, error) {
	if core == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Track per-conversation in-flight sideband for Session.WhenIdle() & Conv.WhenIdle().
	if opts.ConversationID != "" {
		releaseInFlight := core.EnterInFlightSideband(opts.ConversationID)
		defer releaseInFlight()
	}

	purpose := cmp.Or(opts.Purpose, "sideband")
	if !slices.Contains(validSidebandPurposes, purpose) {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "purpose", "purpose": purpose})
	}
	toolsMode := opts.ToolsMode
	if toolsMode == "" {
		toolsMode = definitions.SidebandToolsInherit
	}
	if !toolsMode.IsValid() {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "toolsMode"})
	}
	if opts.DirectiveBuilder == nil && strings.TrimSpace(opts.Prompt) == "" && len(opts.PromptParts) == 0 {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "prompt"})
	}
	if opts.OutputSchema != nil {
		if err := tools.ValidateSchemaDefinition(opts.OutputSchema); err != nil {
			return nil, err
		}
	}

	// Pre-validate PromptParts outside locks (zero disk I/O).
	validatedParts, derivedPartText, err := buildPromptPartMaps(opts.PromptParts)
	if err != nil {
		return nil, err
	}

	if ctx.Err() != nil {
		return nil, errors.NewService("cancelled", 499, "", nil).WithCause(ctx.Err())
	}
	if core.InternalContext().Err() != nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}

	// Link caller ctx with session shutdown InternalContext via zero-goroutine context.AfterFunc.
	runCtx, cancelRun := context.WithCancelCause(ctx)
	defer cancelRun(nil)
	stopSessionLink := context.AfterFunc(core.InternalContext(), func() {
		cancelRun(context.Cause(core.InternalContext()))
	})
	defer stopSessionLink()

	if runCtx.Err() != nil {
		return nil, errors.NewService("cancelled", 499, "", nil).WithCause(runCtx.Err())
	}

	// ==================== Phase 1: Short-Lock Snapshot & Persistence ====================
	var snap *sidebandSnapshot
	err = core.WithStateCtx(runCtx, func(_ context.Context, st *host.SessionState) error {
		convMap := st.GetConversation(opts.ConversationID)
		if convMap == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{
				"conversationId": opts.ConversationID,
			})
		}
		if err := core.EnsureCompatibleLocked(st); err != nil {
			return err
		}
		targetClosed := st.IsConvRecordClosedOrClosing(opts.ConversationID, convMap)
		if targetClosed && (!opts.AllowClosed || purpose == "compaction") {
			return core.IsConversationBlockedLocked(st, opts.ConversationID)
		}

		profileKey, _ := convMap["profileKey"].(string)
		profile, err := core.GetProfileLocked(st, profileKey)
		if err != nil {
			return err
		}
		if st.Surface == nil {
			return errors.NewService("profile-not-found", 404, "", map[string]any{"profileId": profileKey})
		}

		activeBindingMap, _ := convMap["activeBinding"].(map[string]any)
		resolvedModel, err := resolveSidebandModelLocked(
			core,
			st,
			opts.ConversationID,
			profile,
			activeBindingMap,
			purpose,
			opts.Model,
			opts.Effort,
			opts.MaxOutputTokens,
		)
		if err != nil {
			return err
		}

		ws := st.Journal.WorkingSet()
		snapshotSeq := st.Journal.Seq()
		branchID := activeBranchIDFromWS(ws)
		activeBranchID, _ := convMap["activeBranchId"].(string)
		parentCID, _ := convMap["parentId"].(string)

		compView, _ := loadActiveCompactionView(ws, opts.ConversationID, convMap)
		closedEnd := st.Journal.ClosedBoundaryIndex(opts.ConversationID)
		rawMsgs, err := st.Journal.LoadConversationMessages(opts.ConversationID)
		if err != nil {
			return err
		}

		activeSlots := st.Journal.Secondary().ActiveMsgsByConv[opts.ConversationID]
		closedMsgs := make([]map[string]any, 0, len(rawMsgs))
		closedIndexed := make([]rtcontext.IndexedMessage, 0, len(rawMsgs))
		for _, m := range rawMsgs {
			idx, ok := util.ParseSafeNonNegInt(m["index"])
			if !ok || idx >= closedEnd {
				continue
			}
			closedMsgs = append(closedMsgs, m)
			var commitSeq uint64
			if slot, found := activeSlots[idx]; found {
				commitSeq = slot.Seq
			}
			closedIndexed = append(closedIndexed, rtcontext.IndexedMessage{
				Index:     idx,
				CommitSeq: commitSeq,
				Message:   m,
			})
		}

		var units []rtcontext.ContextUnit
		if compView == nil {
			units = rtcontext.PartitionContextUnits(closedIndexed)
		} else {
			spineMaxBytes := profile.Context.EffectiveRecallSpineMaxBytes()
			units, _, _ = rtcontext.BuildLogicalUnitsWithSpine(closedIndexed, compView, spineMaxBytes)
		}

		convRec, err := conversationRecordFromMap(convMap)
		if err != nil {
			return err
		}
		// Never leak a stale/incompatible persisted effort into AssembleModelRequest.
		convRec.ActiveBinding.Effort = cloneStringPtr(resolvedModel.effort)
		stagedEvents := slices.Clone(convRec.StagedEvents)

		hasBG := st.Background != nil && st.Background.HasActiveForConversation(opts.ConversationID)
		effSurface := surface.SingleEffectiveSurface(st.Surface)
		toolEval := tools.ResolveEffectiveTools(tools.ResolveToolsInput{
			Surface:           effSurface,
			Snapshot:          st.Surface,
			Profile:           profile,
			Conversation:      convRec,
			SessionOverrides:  st.SessionOverridesLayer(),
			MemoryOverrides:   *st.MemoryOverrides,
			Journal:           st.Journal,
			HasCompactionView: hasCompactSpan(compView),
			HasActiveBGTask:   hasBG,
		})

		effLimits := st.EffectiveLimits(profile)
		var streamIdleTimeoutMS uint64
		if effLimits.StreamIdleTimeoutMS != nil {
			streamIdleTimeoutMS = *effLimits.StreamIdleTimeoutMS
		}
		modelRetry := definitions.ResolveModelRetry(effLimits.ModelRetry)

		responseFormat := resolveSidebandResponseFormat(opts.ResponseFormat, opts.OutputSchema, purpose)
		toolChoice := ""
		if toolsMode == definitions.SidebandToolsInherit && len(toolEval.Tools) > 0 {
			toolChoice = "none"
		}

		var effortArg *string
		if resolvedModel.effort != nil {
			v := *resolvedModel.effort
			effortArg = &v
		} else {
			empty := ""
			effortArg = &empty
		}
		maxOutArg := resolvedModel.maxOutputTokens
		sysSuffix := strings.TrimSpace(opts.SystemSuffix)

		assembleCandidate := func(
			useOverride bool,
			projectedOverride []map[string]any,
			promptText string,
			parts []map[string]any,
		) (wire.ModelRequest, rtcontext.ContextBudgetProjection, error) {
			trailing := buildTrailingPromptMessage(promptText, parts)
			asmInput := rtcontext.AssembleRequestInput{
				Surface:             effSurface,
				Snapshot:            st.Surface,
				Profile:             profile,
				Conversation:        convRec,
				Provider:            resolvedModel.effectiveProvider,
				ModelEntry:          resolvedModel.strippedEntry,
				ModelKey:            resolvedModel.modelKey,
				ModelBindingHash:    resolvedModel.bindingHash,
				Effort:              effortArg,
				MaxOutputTokens:     &maxOutArg,
				ToolEval:            &toolEval,
				ToolChoice:          toolChoice,
				ToolsMode:           toolsMode,
				ResponseFormat:      responseFormat,
				StreamIdleTimeoutMS: streamIdleTimeoutMS,
				Layer7Notices:       nil, // Sideband NEVER carries Layer 7 notices!
				TrailingMessages:    []map[string]any{trailing},
				ArtifactsDir:        st.ArtifactsDir,
				SkipImageHydration:  true, // Zero disk I/O under SessionCore.mu; hydrate unlocked in Phase 2!
				Journal:             st.Journal,
				BranchID:            branchID,
			}
			if useOverride {
				asmInput.RawMessages = projectedOverride
				asmInput.CompactionView = nil
				asmInput.StagedEvents = []records.RuntimeEventRecord{} // non-nil empty slice prevents fallback to convRec.StagedEvents
				if compView != nil {
					asmInput.CalibrationRatio = rtcontext.ResolveInputTokenCalibrationRatio(
						st.Journal,
						branchID,
						opts.ConversationID,
						resolvedModel.modelKey,
						resolvedModel.bindingHash,
						compView.CoveredThroughSeq,
					)
				}
			} else {
				asmInput.RawMessages = closedMsgs
				asmInput.CompactionView = compView
				asmInput.StagedEvents = stagedEvents
			}
			req, budget, err := rtcontext.AssembleModelRequest(asmInput)
			if err != nil {
				return wire.ModelRequest{}, rtcontext.ContextBudgetProjection{}, err
			}
			if sysSuffix != "" {
				if req.System != "" {
					req.System = req.System + "\n\n" + sysSuffix
				} else {
					req.System = sysSuffix
				}
				rawEst, err := estimate.EstimateInputTokens(req)
				if err != nil {
					return wire.ModelRequest{}, rtcontext.ContextBudgetProjection{}, err
				}
				var headroomOverride *uint64
				var bgRatio, blkRatio *float64
				if profile.Context != nil {
					headroomOverride = profile.Context.HeadroomTokens
					if profile.Context.Compaction != nil {
						bgRatio = profile.Context.Compaction.BackgroundTriggerRatio
						blkRatio = profile.Context.Compaction.BlockingLimitRatio
					}
				}
				var activeCompCovered uint64
				if compView != nil {
					activeCompCovered = compView.CoveredThroughSeq
				}
				budget = rtcontext.ProjectContextBudget(rtcontext.ContextBudgetInput{
					ContextTokens:                     rtcontext.EntryContextTokens(resolvedModel.strippedEntry),
					MaxOutputTokens:                   resolvedModel.maxOutputTokens,
					HeadroomOverride:                  headroomOverride,
					BackgroundTriggerRatio:            bgRatio,
					BlockingLimitRatio:                blkRatio,
					RawEstimate:                       rawEst,
					Journal:                           st.Journal,
					BranchID:                          branchID,
					ConversationID:                    opts.ConversationID,
					Model:                             resolvedModel.modelKey,
					ModelBindingHash:                  resolvedModel.bindingHash,
					ActiveCompactionCoveredThroughSeq: activeCompCovered,
				})
			}
			return req, budget, nil
		}

		promptText := cmp.Or(opts.Prompt, derivedPartText)
		useOverride := opts.ProjectedMessagesOverride != nil
		projectedOverride := opts.ProjectedMessagesOverride

		if opts.DirectiveBuilder != nil {
			var headroomOverride *uint64
			if profile.Context != nil {
				headroomOverride = profile.Context.HeadroomTokens
			}
			baseBudget := rtcontext.ProjectContextBudget(rtcontext.ContextBudgetInput{
				ContextTokens:    rtcontext.EntryContextTokens(resolvedModel.strippedEntry),
				MaxOutputTokens:  resolvedModel.maxOutputTokens,
				HeadroomOverride: headroomOverride,
			})
			view := &SnapshotView{
				ConversationID:       opts.ConversationID,
				BranchID:             branchID,
				ActiveBranchID:       activeBranchID,
				SnapshotSeq:          snapshotSeq,
				ClosedEnd:            closedEnd,
				TargetClosed:         targetClosed,
				Profile:              profile,
				ClosedMessages:       closedMsgs,
				Units:                units,
				CompactionView:       compView,
				StagedEvents:         stagedEvents,
				AvailableInputBudget: baseBudget.AvailableInputBudget,
				EstimateWireTokens: func(proj []map[string]any, p string) (uint64, error) {
					_, b, estErr := assembleCandidate(true, proj, p, nil)
					if estErr != nil {
						return 0, estErr
					}
					return b.CalibratedEstimate, nil
				},
			}
			builtPrompt, builtProj, ok, bErr := opts.DirectiveBuilder(view)
			if bErr != nil {
				return bErr
			}
			if !ok {
				return errBuilderCancelled
			}
			if strings.TrimSpace(builtPrompt) == "" && len(validatedParts) == 0 {
				return errors.NewService("invalid-input", 400, "", map[string]any{"field": "prompt"})
			}
			promptText = builtPrompt
			if builtProj != nil {
				useOverride = true
				projectedOverride = builtProj
			}
		}

		wireReq, budget, err := assembleCandidate(useOverride, projectedOverride, promptText, validatedParts)
		if err != nil {
			return err
		}

		if opts.AbortIfOverBudget && budget.IsOverBudget {
			return errAbortOverBudget
		}

		runID := util.NewUUID()
		reqRef := util.NewUUID()
		startedAt := util.NowISO()

		ownerMap := map[string]any{
			"conversationId": opts.ConversationID,
			"branchId":       branchID,
			"sidebandRunId":  runID,
			"snapshotSeq":    snapshotSeq,
		}
		if parentCID != "" {
			ownerMap["parentConversationId"] = parentCID
		}

		providerID, _ := resolvedModel.effectiveProvider["id"].(string)
		reqRecord := map[string]any{
			"requestRef":           reqRef,
			"conversationId":       opts.ConversationID,
			"purpose":              purpose,
			"owner":                ownerMap,
			"model":                resolvedModel.modelKey,
			"wireModel":            wireReq.Model,
			"providerId":           providerID,
			"modelBindingHash":     resolvedModel.bindingHash,
			"estimatedInputTokens": budget.RawEstimate,
			"maxOutputTokens":      wireReq.MaxOutputTokens,
			"budget": map[string]any{
				"contextTokens":        budget.ContextTokens,
				"reservedOutputTokens": budget.ReservedOutputTokens,
				"headroomTokens":       budget.HeadroomTokens,
				"availableInputBudget": budget.AvailableInputBudget,
				"estimatedInputTokens": budget.CalibratedEstimate,
				"calibrationRatio":     budget.CalibrationRatio,
			},
			"createdAt": startedAt,
		}
		if wireReq.ReasoningEffort != "" {
			reqRecord["effort"] = wireReq.ReasoningEffort
		}
		if compView != nil && compView.ViewID != "" {
			reqRecord["compactionViewId"] = compView.ViewID
		}

		runningRec := records.SidebandRunRecord{
			RunID:          runID,
			ConversationID: opts.ConversationID,
			BranchID:       branchID,
			Kind:           purpose,
			SnapshotSeq:    snapshotSeq,
			RequestRef:     reqRef,
			Status:         "running",
			CreatedAt:      startedAt,
		}

		if _, err := core.CommitAccountingChangesLocked(st, []storage.Change{
			{ID: records.RequestKey(reqRef), Value: reqRecord},
			{ID: records.SidebandKey(opts.ConversationID, runID), Value: runningRec},
		}); err != nil {
			return err
		}

		credRef := extractCredentialRef(resolvedModel.effectiveProvider)
		effectiveProviderID := providerID
		if effectiveProviderID == "" {
			if pid, _, ok := definitions.SplitModel(resolvedModel.modelKey); ok {
				effectiveProviderID = pid
			}
		}
		wireProtoStr, _ := resolvedModel.effectiveProvider["type"].(string)
		effectiveProfileID := cmp.Or(profile.ID, profileKey)
		snap = &sidebandSnapshot{
			runID:                  runID,
			reqRef:                 reqRef,
			startedAt:              startedAt,
			purpose:                purpose,
			sessionID:              st.SessionID,
			conversationID:         opts.ConversationID,
			parentCID:              parentCID,
			profileID:              effectiveProfileID,
			branchID:               branchID,
			activeBranchID:         activeBranchID,
			snapshotSeq:            snapshotSeq,
			targetClosedAtSnapshot: targetClosed,
			chosenModel:            resolvedModel.modelKey,
			providerID:             effectiveProviderID,
			wireProtocol:           errorpolicy.ModelProtocol(cmp.Or(wireProtoStr, string(errorpolicy.ModelProtocolChatCompletions))),
			modelBindingHash:       resolvedModel.bindingHash,
			credRef:                credRef,
			artifactsDir:           st.ArtifactsDir,
			protocol:               st.Protocol,
			wireReq:                wireReq,
			reqRecord:              reqRecord,
			runningRecord:          runningRec,
			modelRetry:             modelRetry,
			errorPolicy:            st.ModelErrorPolicy,
		}
		return nil
	})
	if err != nil {
		if stderrors.Is(err, errAbortOverBudget) {
			return &SidebandResult{OverBudget: true}, nil
		}
		if stderrors.Is(err, errBuilderCancelled) {
			return &SidebandResult{}, nil
		}
		return nil, err
	}

	// ==================== Phase 2: Unlocked Hydration & Sampling with Bounded Retry ====================
	guard := &sidebandCancelGuard{
		core:      core,
		reqRef:    snap.reqRef,
		cid:       snap.conversationID,
		parentCID: snap.parentCID,
		purpose:   snap.purpose,
		modelKey:  snap.chosenModel,
		runRecord: snap.runningRecord,
	}
	guard.sidebandLive.Store(true)
	defer guard.cleanupOnExit()

	if runCtx.Err() != nil {
		guard.settleSidebandShutdown("cancelled")
		return nil, errors.NewService("cancelled", 499, "", nil).WithCause(runCtx.Err())
	}

	// Hydrate any offloaded image artifacts strictly OUTSIDE SessionCore.mu before RunModelAttempt.
	hydratedMsgs, hydErr := rtcontext.HydrateModelMessages(snap.wireReq.Messages, snap.artifactsDir)
	if hydErr != nil {
		guard.settleSidebandShutdown("failed")
		return nil, hydErr
	}
	snap.wireReq.Messages = hydratedMsgs

	var (
		outcome             llm.AttemptOutcome
		succeededAttemptNum uint64
		succeededStartedAt  string
		attemptNum          uint64 = 1
	)

	for {
		if runCtx.Err() != nil {
			guard.settleSidebandShutdown("cancelled")
			return nil, errors.NewService("cancelled", 499, "", nil).WithCause(runCtx.Err())
		}

		// Re-resolve credentials before EVERY attempt outside commit lock (supports key rotation).
		secret, credErr := core.ResolveCredential(runCtx, snap.credRef)
		if credErr != nil {
			if runCtx.Err() != nil || errors.IsCode(credErr, "cancelled") || stderrors.Is(credErr, context.Canceled) {
				guard.settleSidebandShutdown("cancelled")
				return nil, errors.NewService("cancelled", 499, "", nil).WithCause(cmp.Or(runCtx.Err(), credErr))
			}
			guard.settleSidebandShutdown("failed")
			return nil, credErr
		}
		if runCtx.Err() != nil {
			guard.settleSidebandShutdown("cancelled")
			return nil, errors.NewService("cancelled", 499, "", nil).WithCause(runCtx.Err())
		}

		attemptStartedAt := util.NowISO()
		guard.prepareAttempt(attemptNum, attemptStartedAt)

		pendingAtt := map[string]any{
			"requestRef":     snap.reqRef,
			"number":         attemptNum,
			"status":         "pending",
			"conversationId": snap.conversationID,
			"purpose":        snap.purpose,
			"model":          snap.chosenModel,
			"createdAt":      attemptStartedAt,
		}
		if snap.parentCID != "" {
			pendingAtt["parentConversationId"] = snap.parentCID
		}

		if err := core.WithState(runCtx, func(st *host.SessionState) error {
			_, err := core.CommitAccountingChangesLocked(st, []storage.Change{
				{ID: records.AttemptKey(snap.reqRef, attemptNum), Value: pendingAtt},
			})
			return err
		}); err != nil {
			guard.settleSidebandShutdown("failed")
			return nil, err
		}

		// Arm cancel guard strictly AFTER committing live pending attempt (zero gap before I/O).
		guard.arm()

		attemptReq := snap.wireReq
		attemptReq.Credential = secret
		attemptOutcome, attemptErr := runModelAttemptSafely(runCtx, snap.protocol, attemptReq)

		// Snapshot collected usage onto guard while keeping guard ARMED until terminal
		// attempt status is durably committed (so concurrent Session.Close() or panic
		// can NEVER orphan a `"pending"` `attempt:<ref>:k`!).
		guard.recordUsage(attemptOutcome.Usage, attemptOutcome.FinalFields)

		if attemptErr == nil {
			if runCtx.Err() != nil {
				finishedAt := util.NowISO()
				cancelAtt := buildTerminalAttemptMap(
					snap.reqRef,
					attemptNum,
					snap.conversationID,
					snap.parentCID,
					snap.purpose,
					snap.chosenModel,
					"cancelled",
					attemptStartedAt,
					finishedAt,
					attemptOutcome.Usage,
					attemptOutcome.FinalFields,
					map[string]any{"code": "cancelled"},
					"",
					"",
					nil,
					"",
				)
				cancelRunRec := snap.runningRecord
				cancelRunRec.Status = "cancelled"
				cancelRunRec.FinishedAt = finishedAt
				if commitErr := core.WithStateForShutdown(func(st *host.SessionState) error {
					_, err := core.CommitAccountingChangesLocked(st, []storage.Change{
						{ID: records.AttemptKey(snap.reqRef, attemptNum), Value: cancelAtt},
						{ID: records.SidebandKey(snap.conversationID, snap.runID), Value: cancelRunRec},
					})
					return err
				}); commitErr == nil {
					guard.disarm()
					guard.sidebandLive.Store(false)
				}
				return nil, errors.NewService("cancelled", 499, "", nil).WithCause(runCtx.Err())
			}
			outcome = attemptOutcome
			succeededAttemptNum = attemptNum
			succeededStartedAt = attemptStartedAt
			break
		}

		isCancelled := runCtx.Err() != nil ||
			errors.IsCode(attemptErr, "cancelled") ||
			stderrors.Is(attemptErr, context.Canceled)

		modelErr, isModelErr := errors.AsModelError(attemptErr)

		// Evaluate unified ModelErrorPolicy strictly outside locks and AFTER cancellation/close checks.
		// Mirror Rust's exact guard: preserve read-only `probe` on an already-closed conversation
		// when `targetClosedAtSnapshot` was already true, while skipping policy evaluation if the
		// session is closing/closed or an initially-open conversation starts closing or closes mid-flight.
		var (
			sessionClosedForPolicy bool
			convClosedForPolicy    bool
			evalRes                errorpolicy.EvaluateResult
		)
		if !isCancelled && isModelErr {
			sessionClosedForPolicy, convClosedForPolicy = checkClosedForPolicy(core, snap.conversationID, snap.targetClosedAtSnapshot)
		}
		closedForPolicy := sessionClosedForPolicy || convClosedForPolicy
		if !isCancelled && !closedForPolicy && isModelErr {
			evalRes = errorpolicy.Evaluate(errorpolicy.EvaluateInput{
				Policy:             snap.errorPolicy,
				RetryPolicy:        snap.modelRetry,
				SessionID:          snap.sessionID,
				ConversationID:     snap.conversationID,
				TurnID:             "",
				ProfileID:          snap.profileID,
				Purpose:            errorpolicy.ModelErrorPurpose(snap.purpose),
				RequestRef:         snap.reqRef,
				Model:              snap.chosenModel,
				ProviderID:         snap.providerID,
				Protocol:           snap.wireProtocol,
				AttemptNumber:      attemptNum,
				HadDelta:           false,
				OverflowCompacted:  false,
				CompactionEnabled:  false,
				HasModelCallBudget: true,
				Error:              modelErr,
			})
		}

		// Re-check cancellation and session/conversation close after custom policy callback.
		cancelledAfterEval := !isCancelled && runCtx.Err() != nil
		var (
			sessionClosedAfterEval bool
			convClosedAfterEval    bool
		)
		if !isCancelled && !cancelledAfterEval && !closedForPolicy && isModelErr {
			sessionClosedAfterEval, convClosedAfterEval = checkClosedForPolicy(core, snap.conversationID, snap.targetClosedAtSnapshot)
		}
		closedAfterEval := sessionClosedAfterEval || convClosedAfterEval
		canRetry := !isCancelled &&
			!cancelledAfterEval &&
			!closedForPolicy &&
			!closedAfterEval &&
			isModelErr &&
			evalRes.Kind == errorpolicy.OutcomeRetry

		finishedAt := util.NowISO()
		attStatus := "failed"
		errCode := extractErrorCode(attemptErr)
		if isCancelled {
			attStatus = "cancelled"
			errCode = "cancelled"
		}
		errObj := map[string]any{"code": errCode}
		if !isCancelled && isModelErr {
			if sanitized := errors.PublicDiagnostics(modelErr.Code, modelErr.Details); len(sanitized) > 0 {
				errObj["details"] = sanitized
			}
		}

		failedAtt := buildTerminalAttemptMap(
			snap.reqRef,
			attemptNum,
			snap.conversationID,
			snap.parentCID,
			snap.purpose,
			snap.chosenModel,
			attStatus,
			attemptStartedAt,
			finishedAt,
			attemptOutcome.Usage,
			attemptOutcome.FinalFields,
			errObj,
			"",
			"",
			nil,
			"",
		)

		if !canRetry {
			termSideband := snap.runningRecord
			if isCancelled || cancelledAfterEval {
				termSideband.Status = "cancelled"
			} else {
				termSideband.Status = "failed"
			}
			termSideband.FinishedAt = finishedAt
			if commitErr := core.WithStateForShutdown(func(st *host.SessionState) error {
				_, err := core.CommitAccountingChangesLocked(st, []storage.Change{
					{ID: records.AttemptKey(snap.reqRef, attemptNum), Value: failedAtt},
					{ID: records.SidebandKey(snap.conversationID, snap.runID), Value: termSideband},
				})
				return err
			}); commitErr == nil {
				guard.disarm()
				guard.sidebandLive.Store(false)
			}
			if isCancelled || cancelledAfterEval {
				return nil, errors.NewService("cancelled", 499, "", nil).WithCause(cmp.Or(runCtx.Err(), attemptErr))
			}
			if sessionClosedForPolicy || sessionClosedAfterEval {
				return nil, errors.NewService("session-closed", 503, "", nil)
			}
			if evalRes.Kind == errorpolicy.OutcomePolicyError && evalRes.PolicyErr != nil {
				return nil, evalRes.PolicyErr
			}
			if isModelErr {
				return nil, modelErr.AsServiceError()
			}
			return nil, attemptErr
		}

		// Commit failed attempt `:k` (emitting partial usage watch event) BEFORE emitting `attempt_retry`.
		// Uses WithStateForShutdown so concurrent Session.Close() settles `:k` + sideband cleanly
		// without EVER leaving an orphaned `"pending"` attempt!
		var (
			failedCommitSeq     uint64
			sessionClosingRetry bool
			convClosingRetry    bool
			cancelDuringRetry   bool
		)
		if commitErr := core.WithStateForShutdown(func(st *host.SessionState) error {
			sessionClosingRetry = st.Closed || st.ResourcesClosing || st.ResourcesClosed
			cancelDuringRetry = runCtx.Err() != nil
			convClosingRetry = !snap.targetClosedAtSnapshot && st.IsConversationClosedOrClosing(snap.conversationID)
			closingDuringRetry := sessionClosingRetry || cancelDuringRetry || convClosingRetry
			changes := []storage.Change{
				{ID: records.AttemptKey(snap.reqRef, attemptNum), Value: failedAtt},
			}
			if closingDuringRetry {
				termSideband := snap.runningRecord
				if cancelDuringRetry {
					termSideband.Status = "cancelled"
				} else {
					termSideband.Status = "failed"
				}
				termSideband.FinishedAt = finishedAt
				changes = append(changes, storage.Change{
					ID:    records.SidebandKey(snap.conversationID, snap.runID),
					Value: termSideband,
				})
			}
			batch, err := core.CommitAccountingChangesLocked(st, changes)
			if err != nil {
				return err
			}
			failedCommitSeq = batch.Seq
			return nil
		}); commitErr != nil {
			return nil, commitErr
		}
		// Disarm strictly AFTER `:k` terminal status is durably committed (keeps backoff sleep
		// disarmed so cancellation during sleep never corrupts `:k` or writes ghost `:(k+1)`).
		guard.disarm()
		if sessionClosingRetry || cancelDuringRetry || convClosingRetry {
			guard.sidebandLive.Store(false)
			if cancelDuringRetry {
				return nil, errors.NewService("cancelled", 499, "", nil).WithCause(runCtx.Err())
			}
			if sessionClosingRetry {
				return nil, errors.NewService("session-closed", 503, "", nil)
			}
			return nil, modelErr.AsServiceError()
		}

		delayMS := evalRes.DelayMS

		retryEv := BuildAttemptRetryEvent(
			failedCommitSeq,
			snap.conversationID,
			"",
			snap.reqRef,
			snap.purpose,
			snap.chosenModel,
			attemptNum,
			snap.modelRetry.MaxAttempts,
			delayMS,
			modelErr.Code,
			false,
			modelErr.Details,
		)
		core.EmitTransientIfOpen(retryEv)

		// Backoff sleep: guard.armed stays FALSE throughout sleep so 0ms cancel NEVER writes
		// ghost attempt `:(k+1)` or mutates already-committed `:k`.
		if !sleepBackoffCtx(runCtx, delayMS) {
			guard.settleSidebandShutdown("cancelled")
			return nil, errors.NewService("cancelled", 499, "", nil).WithCause(runCtx.Err())
		}

		attemptNum++
	}

	// Normalize text/blocks parity for storage response codec validation.
	resultText, resultBlocks := normalizeResultTextAndBlocks(outcome.Text, outcome.Blocks)

	// Validate optional OutputSchema while guaranteeing usage persistence regardless of outcome.
	var parsedOutput any
	var schemaErr error
	if opts.OutputSchema != nil {
		parsedOutput, schemaErr = parseAndValidateOutput(resultText, opts.OutputSchema, outcome.StopReason)
	}

	// CRITICAL ORDERING:
	// - When schemaErr != nil or opts.OnComplete == nil: atomically commit request.result +
	//   attempt(succeeded) + sideband(failed|completed) via WithStateForShutdown +
	//   CommitAccountingChangesLocked.
	// - When opts.OnComplete != nil: Stage 3a atomically commits request.result + attempt(succeeded)
	//   BEFORE invoking OnComplete outside SessionCore.mu, keeping sideband:<cid>:<runId> "running"
	//   (NO premature "completed" commit and NO premature safe point!). Stage 3c then atomically
	//   commits all buffered SidebandCommit mutations + sideband:<cid>:<runId> ("completed") in a
	//   SINGLE commit batch (or transitions directly "running" -> "failed" if OnComplete errors/panics).
	finishedAt := util.NowISO()
	completedReq, _ := util.DeepCloneJSON(snap.reqRecord).(map[string]any)
	completedReq["result"] = map[string]any{
		"text":   resultText,
		"blocks": resultBlocks,
		"stop":   outcome.StopReason,
	}

	succeededAtt := buildTerminalAttemptMap(
		snap.reqRef,
		succeededAttemptNum,
		snap.conversationID,
		snap.parentCID,
		snap.purpose,
		snap.chosenModel,
		"succeeded",
		succeededStartedAt,
		finishedAt,
		outcome.Usage,
		outcome.FinalFields,
		nil,
		snap.reqRef,
		resultText,
		resultBlocks,
		outcome.StopReason,
	)

	output := SidebandOutput{
		RequestRef:   snap.reqRef,
		Attempt:      succeededAttemptNum,
		Text:         resultText,
		Blocks:       cloneBlockSlice(resultBlocks),
		StopReason:   outcome.StopReason,
		Usage:        outcome.Usage.Clone(),
		FinalFields:  wire.CloneFinalFields(outcome.FinalFields),
		SnapshotSeq:  snap.snapshotSeq,
		ParsedOutput: parsedOutput,
	}

	if schemaErr != nil || opts.OnComplete == nil {
		termSideband := snap.runningRecord
		if schemaErr != nil {
			termSideband.Status = "failed"
		} else {
			termSideband.Status = "completed"
		}
		termSideband.FinishedAt = finishedAt

		var terminalCommitSeq uint64
		if err := core.WithStateForShutdown(func(st *host.SessionState) error {
			batch, err := core.CommitAccountingChangesLocked(st, []storage.Change{
				{ID: records.RequestKey(snap.reqRef), Value: completedReq},
				{ID: records.AttemptKey(snap.reqRef, succeededAttemptNum), Value: succeededAtt},
				{ID: records.SidebandKey(snap.conversationID, snap.runID), Value: termSideband},
			})
			if err != nil {
				return err
			}
			terminalCommitSeq = batch.Seq
			return nil
		}); err != nil {
			return nil, err
		}
		guard.disarm()
		guard.sidebandLive.Store(false)

		if schemaErr != nil {
			return nil, schemaErr
		}
		return &SidebandResult{
			RunID:      snap.runID,
			RequestRef: snap.reqRef,
			Output:     output,
			Committed:  false,
			OverBudget: false,
			CommitSeq:  terminalCommitSeq,
		}, nil
	}

	// Stage 3a: Atomically persist request.result + attempt(succeeded) BEFORE invoking OnComplete,
	// keeping sideband:<cid>:<runId> in "running" state until Stage 3c settles it terminally.
	if err := core.WithStateForShutdown(func(st *host.SessionState) error {
		_, err := core.CommitAccountingChangesLocked(st, []storage.Change{
			{ID: records.RequestKey(snap.reqRef), Value: completedReq},
			{ID: records.AttemptKey(snap.reqRef, succeededAttemptNum), Value: succeededAtt},
		})
		return err
	}); err != nil {
		return nil, err
	}
	guard.disarm()

	// ==================== Phase 3b: Unlocked OnComplete + Panic Recovery + Seal ====================
	unlockedCtx := surface.WithoutCommitLock(runCtx)
	commit := newSidebandCommit(
		snap.conversationID,
		snap.branchID,
		snap.activeBranchID,
		snap.snapshotSeq,
	)

	var cbErr error
	func() {
		defer commit.seal()
		defer func() {
			if r := recover(); r != nil {
				cbErr = errors.NewService(
					"sideband-callback-failed",
					500,
					fmt.Sprintf("sideband onComplete panicked: %v", r),
					nil,
				)
			}
		}()
		cbErr = opts.OnComplete(unlockedCtx, output, commit)
	}()

	if cbErr != nil {
		// Discard ALL buffered mutations and settle sideband:<cid>:<runId> directly
		// "running" -> "failed" (preserving already-committed request.result + attempt(succeeded)).
		_, _, _, _ = commit.takeMutations()
		failedRec := snap.runningRecord
		failedRec.Status = "failed"
		failedRec.FinishedAt = util.NowISO()
		if settleErr := core.WithStateForShutdown(func(st *host.SessionState) error {
			_, err := core.CommitAccountingChangesLocked(st, []storage.Change{
				{ID: records.SidebandKey(snap.conversationID, snap.runID), Value: failedRec},
			})
			return err
		}); settleErr == nil {
			guard.sidebandLive.Store(false)
		}
		return nil, cbErr
	}

	// ==================== Phase 3c: Single Atomic Stage 3 Writeback + Sideband Terminal Commit ====================
	events, compView, metaPatches, hasMutations := commit.takeMutations()

	var (
		committed              bool
		commitSeq              uint64
		compactionCommitSeq    uint64
		writebackSkippedClosed bool
	)

	if err := core.WithStateForShutdown(func(st *host.SessionState) error {
		stamp := util.NowISO()
		if st.Closed || st.ResourcesClosing || st.ResourcesClosed || runCtx.Err() != nil {
			cancelRec := snap.runningRecord
			cancelRec.Status = "cancelled"
			cancelRec.FinishedAt = stamp
			if _, cErr := core.CommitAccountingChangesLocked(st, []storage.Change{
				{ID: records.SidebandKey(snap.conversationID, snap.runID), Value: cancelRec},
			}); cErr == nil {
				guard.sidebandLive.Store(false)
			}
			if runCtx.Err() != nil {
				return errors.NewService("cancelled", 499, "", nil).WithCause(runCtx.Err())
			}
			return errors.NewService("session-closed", 503, "", nil)
		}

		var (
			writebackChanges    []storage.Change
			convDirty           bool
			emitSafePoint       bool
			didCommitCompaction bool
		)

		if hasMutations {
			live := st.GetConversation(snap.conversationID)
			switch {
			case live == nil:
				// Target absent: silent no-op writeback.
			case st.IsConvRecordClosedOrClosing(snap.conversationID, live):
				// Target closed or closing: silently skip writeback as no-op (zero orphan writes).
				writebackSkippedClosed = true
			case matchesLiveBranchLocked(st, live, snap.branchID, snap.activeBranchID):
				origLiveMsgCount, _ := util.ParseSafeNonNegInt(live["messageCount"])

				// 1. Buffered RecordEvent mutations.
				if len(events) > 0 {
					lc, _ := live["lifecycle"].(string)
					if lc == string(records.LifecycleIdle) {
						cursor := origLiveMsgCount
						for _, ev := range events {
							msg := buildDurableEventMessage(cursor, ev, stamp)
							writebackChanges = append(writebackChanges, storage.Change{
								ID:    records.MessageKey(snap.conversationID, cursor),
								Value: msg,
							})
							cursor++
						}
						live["messageCount"] = cursor
						live["stagedEvents"] = []any{}
						convDirty = true
						emitSafePoint = true
					} else {
						staged := extractAnySlice(live["stagedEvents"])
						for _, ev := range events {
							stagedEntry := map[string]any{
								"event":     ev.Event,
								"content":   ev.Content,
								"createdAt": stamp,
							}
							if len(ev.Meta) > 0 {
								stagedEntry["meta"] = ev.Meta
							}
							if len(ev.Parts) > 0 {
								stagedEntry["parts"] = storedPartsToAnySlice(ev.Parts)
							}
							staged = append(staged, stagedEntry)
						}
						live["stagedEvents"] = staged
						convDirty = true
					}
				}

				// 2. Buffered CommitCompactionView CAS mutation.
				if compView != nil {
					branchOK := compView.BranchID == "" || snap.branchID == "" || compView.BranchID == snap.branchID
					curView, _ := loadActiveCompactionView(st.Journal.WorkingSet(), snap.conversationID, live)
					seqOK := curView == nil || compView.CoveredThroughSeq > curView.CoveredThroughSeq
					idxOK := origLiveMsgCount > 0 && compView.CoveredThroughMsgIndex < origLiveMsgCount
					if branchOK && seqOK && idxOK {
						if oldViewID, _ := live["activeCompactionViewId"].(string); oldViewID != "" && oldViewID != compView.ViewID {
							writebackChanges = append(writebackChanges, storage.Change{
								ID:    records.CompactionViewKey(snap.conversationID, oldViewID),
								Value: nil,
							})
						}
						live["activeCompactionViewId"] = compView.ViewID
						writebackChanges = append(writebackChanges, storage.Change{
							ID:    records.CompactionViewKey(snap.conversationID, compView.ViewID),
							Value: *compView,
						})
						convDirty = true
						emitSafePoint = true
						didCommitCompaction = true
					}
				}

				// 3. Buffered SetConversationMeta merge-patches.
				if len(metaPatches) > 0 {
					merged := make(map[string]any)
					if existing, ok := live["metadata"].(map[string]any); ok && existing != nil {
						for k, v := range existing {
							merged[k] = util.DeepCloneJSON(v)
						}
					}
					for _, patch := range metaPatches {
						applyMetaPatchInPlace(merged, patch)
					}
					if len(merged) == 0 {
						delete(live, "metadata")
					} else {
						encoded, mErr := util.MarshalNoEscape(merged)
						if mErr != nil || len(encoded) > records.MaxConversationMetadataBytes {
							// Discard all buffered mutations and settle sideband directly to "failed".
							failedRec := snap.runningRecord
							failedRec.Status = "failed"
							failedRec.FinishedAt = stamp
							if _, sErr := core.CommitAccountingChangesLocked(st, []storage.Change{
								{ID: records.SidebandKey(snap.conversationID, snap.runID), Value: failedRec},
							}); sErr == nil {
								guard.sidebandLive.Store(false)
							}
							if mErr != nil {
								return errors.NewService("invalid-input", 400, "", map[string]any{"field": "metadata"})
							}
							return errors.NewService("invalid-input", 400, "", map[string]any{
								"field":    "metadata",
								"maxBytes": records.MaxConversationMetadataBytes,
							})
						}
						live["metadata"] = merged
					}
					convDirty = true
				}

				if convDirty {
					live["updatedAt"] = stamp
					writebackChanges = append(writebackChanges, storage.Change{
						ID:    records.ConversationKey(snap.conversationID),
						Value: live,
					})
				}
			}
		}

		completedRec := snap.runningRecord
		completedRec.Status = "completed"
		completedRec.FinishedAt = stamp
		sidebandCh := storage.Change{
			ID:    records.SidebandKey(snap.conversationID, snap.runID),
			Value: completedRec,
		}

		if len(writebackChanges) > 0 {
			allChanges := make([]storage.Change, 0, len(writebackChanges)+1)
			allChanges = append(allChanges, writebackChanges...)
			allChanges = append(allChanges, sidebandCh)
			batch, err := core.CommitWithTimelineLocked(st, allChanges, host.CommitOptions{
				EmitSafePoint: emitSafePoint,
				PointReason:   records.PointKindConversationTurn,
			})
			if err != nil {
				return err
			}
			committed = true
			commitSeq = batch.Seq
			if didCommitCompaction {
				compactionCommitSeq = batch.Seq
			}
			guard.sidebandLive.Store(false)
			return nil
		}

		batch, err := core.CommitAccountingChangesLocked(st, []storage.Change{sidebandCh})
		if err != nil {
			return err
		}
		commitSeq = batch.Seq
		guard.sidebandLive.Store(false)
		return nil
	}); err != nil {
		return nil, err
	}

	return &SidebandResult{
		RunID:                  snap.runID,
		RequestRef:             snap.reqRef,
		Output:                 output,
		Committed:              committed,
		OverBudget:             false,
		CommitSeq:              commitSeq,
		CompactionCommitSeq:    compactionCommitSeq,
		WritebackSkippedClosed: writebackSkippedClosed,
	}, nil
}

// RunProbe executes a zero-writeback read-only sideband inspection against conversation cid.
// Thin convenience wrapper over RunSideband with Purpose="probe", AllowClosed=true, OnComplete=nil.
func RunProbe(ctx context.Context, core *host.SessionCore, cid string, opts ProbeOptions) (*SidebandResult, error) {
	return RunSideband(ctx, core, SidebandOptions{
		ConversationID:  cid,
		Purpose:         "probe",
		Prompt:          opts.Prompt,
		OutputSchema:    opts.OutputSchema,
		Model:           opts.Model,
		Effort:          opts.Effort,
		MaxOutputTokens: opts.MaxOutputTokens,
		ToolsMode:       opts.ToolsMode,
		AllowClosed:     true,
		OnComplete:      nil,
	})
}

// ==================== Model & Binding Resolution (Pure In-Memory) ====================

type resolvedSidebandModel struct {
	modelKey          string
	effectiveProvider map[string]any
	strippedEntry     map[string]any
	bindingHash       string
	effort            *string
	maxOutputTokens   uint64
}

func resolveSidebandModelLocked(
	core *host.SessionCore,
	st *host.SessionState,
	cid string,
	profile *definitions.ProfileDefinition,
	activeBinding map[string]any,
	purpose string,
	explicitModel string,
	effortOverride definitions.Override[string],
	maxOutOverride definitions.Override[uint64],
) (resolvedSidebandModel, error) {
	var (
		chosenModel string
		rawProv     map[string]any
		rawEntry    map[string]any
		chosenEff   *string
		resolvedMax uint64
		err         error
	)

	var explicitEffortPtr *string
	if effortOverride.State() == definitions.OverrideSet {
		v, _ := effortOverride.Value()
		explicitEffortPtr = &v
	}
	var explicitMaxPtr *uint64
	if maxOutOverride.State() == definitions.OverrideSet {
		v, _ := maxOutOverride.Value()
		explicitMaxPtr = &v
	}

	switch {
	case purpose == "compaction":
		var compCfg *definitions.CompactionOptions
		if profile.Context != nil {
			compCfg = profile.Context.Compaction
		}
		compOverrideModel := ""
		if compCfg != nil {
			compOverrideModel = compCfg.Model
		}
		switch {
		case explicitModel != "":
			chosenModel = explicitModel
		case compOverrideModel != "":
			chosenModel = compOverrideModel
		default:
			res, rErr := core.ResolveActiveBindingWithFallbackLocked(st, cid, surface.PhaseExecution, false)
			if rErr != nil {
				return resolvedSidebandModel{}, rErr
			}
			chosenModel = res.Model
		}

		isProfileCompModel := compOverrideModel != "" && chosenModel == compOverrideModel
		if isProfileCompModel {
			rawProv, rawEntry, err = definitions.LookupCatalogModel(st.Surface.ProviderMap, chosenModel)
		} else {
			rawProv, rawEntry, _, err = rtcontext.ValidateModelForProfile(profile, st.Surface.ProviderMap, chosenModel, nil, nil)
		}
		if err != nil {
			return resolvedSidebandModel{}, err
		}

		supportedEfforts := surface.EntryReasoningEfforts(rawEntry)
		switch effortOverride.State() {
		case definitions.OverrideSet:
			eff := *explicitEffortPtr
			if !definitions.IsReasoningEffort(eff) || !slices.Contains(supportedEfforts, eff) {
				return resolvedSidebandModel{}, errors.NewService("effort-not-allowed", 400, "", map[string]any{
					"effort":           eff,
					"model":            chosenModel,
					"supportedEfforts": supportedEfforts,
				})
			}
			chosenEff = &eff
		case definitions.OverrideClear:
			chosenEff = nil
		default:
			if compCfg != nil && compCfg.Effort != "" && slices.Contains(supportedEfforts, compCfg.Effort) {
				v := compCfg.Effort
				chosenEff = &v
			}
		}

		entryMax := rtcontext.EntryMaxOutputTokens(rawEntry)
		switch maxOutOverride.State() {
		case definitions.OverrideSet:
			m := *explicitMaxPtr
			if m < 1 || m > entryMax {
				return resolvedSidebandModel{}, errors.NewService("invalid-sampling", 400, "", map[string]any{
					"field":           "maxOutputTokens",
					"maxOutputTokens": m,
					"limit":           entryMax,
				})
			}
			resolvedMax = m
		case definitions.OverrideClear:
			// Explicitly cleared: ignore profile.context.compaction.maxOutputTokens and use the
			// spec default compaction output budget (already clamped to entryMax).
			resolvedMax = rtcontext.DefaultCompactionMaxOutputTokens(rawEntry)
		default:
			if compCfg != nil && compCfg.MaxOutputTokens != nil {
				resolvedMax = max(min(*compCfg.MaxOutputTokens, entryMax), uint64(1))
			} else {
				resolvedMax = rtcontext.DefaultCompactionMaxOutputTokens(rawEntry)
			}
		}

	case explicitModel != "":
		// Explicit model skips fallback on old persisted model; strictly validates explicit overrides
		// and silently clears an inherited effort unsupported by the explicit target model.
		chosenModel = explicitModel
		rawProv, rawEntry, _, err = rtcontext.ValidateModelForProfile(
			profile,
			st.Surface.ProviderMap,
			chosenModel,
			explicitEffortPtr,
			explicitMaxPtr,
		)
		if err != nil {
			return resolvedSidebandModel{}, err
		}

		supportedEfforts := surface.EntryReasoningEfforts(rawEntry)
		switch effortOverride.State() {
		case definitions.OverrideSet:
			v := *explicitEffortPtr
			chosenEff = &v
		case definitions.OverrideClear:
			chosenEff = nil
		default:
			if inherited := surface.BindingEffectiveEffort(activeBinding); inherited != nil && slices.Contains(supportedEfforts, *inherited) {
				v := *inherited
				chosenEff = &v
			}
		}

		entryMax := rtcontext.EntryMaxOutputTokens(rawEntry)
		switch maxOutOverride.State() {
		case definitions.OverrideSet:
			resolvedMax = *explicitMaxPtr
		case definitions.OverrideClear:
			if profile.Models.MaxOutputTokens != nil {
				resolvedMax = max(min(*profile.Models.MaxOutputTokens, entryMax), uint64(1))
			} else {
				resolvedMax = entryMax
			}
		default:
			resolvedMax = resolveInheritedMaxOutputTokens(activeBinding, nil, profile.Models.MaxOutputTokens, entryMax)
		}

	default:
		// Inherit conversation's activeBinding purely in-memory via bindingFallback.
		var baseResolved *host.EffectiveBindingResult
		if effortOverride.State() != definitions.OverrideUnspecified {
			diag := surface.DiagnoseBindingInvalidation(st.Surface, profile, activeBinding)
			if diag != nil && *diag == surface.ReasonModelUnavailable {
				res, rErr := core.ResolveActiveBindingWithFallbackLocked(st, cid, surface.PhaseExecution, false)
				if rErr != nil {
					return resolvedSidebandModel{}, rErr
				}
				baseResolved = &res
			}
		} else {
			res, rErr := core.ResolveActiveBindingWithFallbackLocked(st, cid, surface.PhaseExecution, false)
			if rErr != nil {
				return resolvedSidebandModel{}, rErr
			}
			baseResolved = &res
		}

		switch {
		case baseResolved != nil && baseResolved.Model != "":
			chosenModel = baseResolved.Model
		case activeBinding != nil && stringOrEmpty(activeBinding["model"]) != "":
			chosenModel = stringOrEmpty(activeBinding["model"])
		default:
			chosenModel = profile.Models.Default
		}

		switch effortOverride.State() {
		case definitions.OverrideSet:
			v := *explicitEffortPtr
			chosenEff = &v
		case definitions.OverrideClear:
			chosenEff = nil
		default:
			if baseResolved != nil {
				chosenEff = cloneStringPtr(baseResolved.Effort)
			} else {
				chosenEff = surface.BindingEffectiveEffort(activeBinding)
			}
		}

		rawProv, rawEntry, _, err = rtcontext.ValidateModelForProfile(
			profile,
			st.Surface.ProviderMap,
			chosenModel,
			chosenEff,
			explicitMaxPtr,
		)
		if err != nil {
			return resolvedSidebandModel{}, err
		}

		entryMax := rtcontext.EntryMaxOutputTokens(rawEntry)
		switch maxOutOverride.State() {
		case definitions.OverrideSet:
			resolvedMax = *explicitMaxPtr
		case definitions.OverrideClear:
			if profile.Models.MaxOutputTokens != nil {
				resolvedMax = max(min(*profile.Models.MaxOutputTokens, entryMax), uint64(1))
			} else {
				resolvedMax = entryMax
			}
		default:
			var resolvedStoredMax *uint64
			if baseResolved != nil {
				resolvedStoredMax = baseResolved.StoredMaxOutputTokens
			}
			resolvedMax = resolveInheritedMaxOutputTokens(activeBinding, resolvedStoredMax, profile.Models.MaxOutputTokens, entryMax)
		}
	}

	bindingHash, err := definitions.ModelBindingHash(chosenModel, rawProv, rawEntry)
	if err != nil {
		return resolvedSidebandModel{}, err
	}

	return resolvedSidebandModel{
		modelKey:          chosenModel,
		effectiveProvider: definitions.ResolveEffectiveProvider(rawProv, rawEntry),
		strippedEntry:     definitions.StripModelTransportOverrides(rawEntry),
		bindingHash:       bindingHash,
		effort:            chosenEff,
		maxOutputTokens:   resolvedMax,
	}, nil
}

func resolveInheritedMaxOutputTokens(
	activeBinding map[string]any,
	fallbackStored *uint64,
	profileMax *uint64,
	entryMax uint64,
) uint64 {
	if fallbackStored != nil {
		return max(min(*fallbackStored, entryMax), uint64(1))
	}
	if activeBinding != nil {
		if n, ok := util.ParseSafeNonNegInt(activeBinding["maxOutputTokens"]); ok && n >= 1 {
			return max(min(n, entryMax), uint64(1))
		}
	}
	if profileMax != nil {
		return max(min(*profileMax, entryMax), uint64(1))
	}
	return max(entryMax, uint64(1))
}

// ==================== Internal Helpers ====================

func sleepBackoffCtx(ctx context.Context, delayMS uint64) bool {
	if ctx.Err() != nil {
		return false
	}
	if delayMS == 0 {
		return true
	}
	d := time.Duration(delayMS) * time.Millisecond
	clock := util.CurrentClock()
	if _, isSys := clock.(util.SystemClock); isSys {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return ctx.Err() == nil
		}
	}
	select {
	case <-ctx.Done():
		return false
	case <-clock.After(d):
		return ctx.Err() == nil
	}
}

func buildPromptPartMaps(parts []definitions.ContentPart) ([]map[string]any, string, error) {
	if len(parts) == 0 {
		return nil, "", nil
	}
	out := make([]map[string]any, 0, len(parts))
	var texts []string
	for _, p := range parts {
		switch p.Type {
		case "text":
			out = append(out, map[string]any{
				"type": "text",
				"text": p.Text,
			})
			if p.Text != "" {
				texts = append(texts, p.Text)
			}
		case "image":
			img, err := tools.ValidateImagePart(p)
			if err != nil {
				return nil, "", err
			}
			out = append(out, map[string]any{
				"type":      "image",
				"mediaType": img.MediaType,
				"bytes":     uint64(len(img.RawBytes)),
				"sha256":    img.SHA256,
				"data":      img.CanonicalBase64,
				"width":     img.Width,
				"height":    img.Height,
			})
		default:
			return nil, "", errors.NewService("invalid-input", 400, "", map[string]any{"field": "promptParts"})
		}
	}
	return out, strings.Join(texts, "\n"), nil
}

func buildTrailingPromptMessage(promptText string, parts []map[string]any) map[string]any {
	msg := map[string]any{
		"role":    "user",
		"content": promptText,
	}
	if len(parts) > 0 {
		msg["parts"] = parts
	}
	return msg
}

func resolveSidebandResponseFormat(rf, outputSchema map[string]any, purpose string) map[string]any {
	if rf != nil {
		cloned, _ := util.DeepCloneJSON(rf).(map[string]any)
		return cloned
	}
	if outputSchema == nil {
		return nil
	}
	return map[string]any{
		"type": "json_schema",
		"json_schema": map[string]any{
			"name":   "sideband_" + sanitizeSchemaName(purpose),
			"strict": true,
			"schema": util.DeepCloneJSON(outputSchema),
		},
	}
}

func sanitizeSchemaName(raw string) string {
	var b strings.Builder
	for i := range len(raw) {
		c := raw[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "output"
	}
	return b.String()
}

func parseAndValidateOutput(rawText string, schema map[string]any, stopReason string) (any, error) {
	candidate := extractJSONCandidate(rawText)
	parsed, err := util.DecodeStrictJSON([]byte(candidate))
	if err != nil {
		return nil, errors.NewService("invalid-output", 400, "", map[string]any{
			"reason":     "invalid-json",
			"stopReason": stopReason,
		})
	}
	violation, err := tools.ArgumentViolation(schema, parsed)
	if err != nil {
		return nil, err
	}
	if violation != nil {
		return nil, errors.NewService("invalid-output", 400, "", map[string]any{
			"field":      violation.Field,
			"message":    violation.Message,
			"stopReason": stopReason,
		})
	}
	return util.DeepCloneJSON(parsed), nil
}

func extractJSONCandidate(text string) string {
	trimmed := strings.TrimSpace(text)
	if !strings.HasPrefix(trimmed, "```") {
		return trimmed
	}
	_, rest, hasNL := strings.Cut(trimmed, "\n")
	if !hasNL {
		return trimmed
	}
	lastFence := strings.LastIndex(rest, "```")
	if lastFence < 0 {
		return trimmed
	}
	return strings.TrimSpace(rest[:lastFence])
}

func normalizeResultTextAndBlocks(rawText string, rawBlocks []map[string]any) (string, []map[string]any) {
	blocks := make([]map[string]any, 0, len(rawBlocks)+1)
	var textFromBlocks strings.Builder
	for _, b := range rawBlocks {
		if b == nil {
			continue
		}
		cloned, _ := util.DeepCloneJSON(b).(map[string]any)
		if cloned == nil {
			continue
		}
		if projection.StringField(cloned, "type") == "text" {
			textFromBlocks.WriteString(projection.StringField(cloned, "text"))
		}
		blocks = append(blocks, cloned)
	}
	derived := textFromBlocks.String()
	if derived != "" {
		return derived, blocks
	}
	if rawText != "" {
		blocks = append(blocks, map[string]any{
			"type": "text",
			"text": rawText,
		})
		return rawText, blocks
	}
	return "", blocks
}

func buildTerminalAttemptMap(
	reqRef string,
	number uint64,
	cid string,
	parentCID string,
	purpose string,
	modelKey string,
	status string,
	startedAt string,
	finishedAt string,
	usage wire.Usage,
	finalFields []string,
	errObj map[string]any,
	responseRef string,
	text string,
	blocks []map[string]any,
	stop string,
) map[string]any {
	rec := map[string]any{
		"requestRef":     reqRef,
		"number":         number,
		"status":         status,
		"conversationId": cid,
		"purpose":        purpose,
		"model":          modelKey,
		"createdAt":      startedAt,
		"finishedAt":     finishedAt,
	}
	if parentCID != "" {
		rec["parentConversationId"] = parentCID
	}
	if responseRef != "" {
		rec["responseRef"] = responseRef
		rec["text"] = text
		rec["blocks"] = blocks
		rec["stop"] = stop
	}
	if errObj != nil {
		rec["error"] = errObj
	}
	if !usage.IsEmpty() {
		rec["usage"] = usage.ToMap()
		var cleanFF []string
		for _, f := range finalFields {
			if slices.Contains(records.UsageFields, f) && usage.HasField(f) && !slices.Contains(cleanFF, f) {
				cleanFF = append(cleanFF, f)
			}
		}
		if len(cleanFF) > 0 {
			rec["finalFields"] = cleanFF
		}
	}
	return rec
}

func buildDurableEventMessage(index uint64, spec records.RuntimeEventSpec, createdAt string) map[string]any {
	msg := map[string]any{
		"index":     index,
		"role":      "event",
		"event":     spec.Event,
		"content":   spec.Content,
		"createdAt": createdAt,
	}
	if len(spec.Meta) > 0 {
		msg["meta"] = util.DeepCloneJSON(spec.Meta)
	}
	if len(spec.Parts) > 0 {
		msg["parts"] = storedPartsToAnySlice(spec.Parts)
	}
	return msg
}

func storedPartsToAnySlice(parts []records.StoredMessagePart) []any {
	out := make([]any, len(parts))
	for i, p := range parts {
		m := map[string]any{
			"type": p.Type,
		}
		if p.Text != "" {
			m["text"] = p.Text
		}
		if p.MediaType != "" {
			m["mediaType"] = p.MediaType
		}
		if p.Bytes > 0 {
			m["bytes"] = p.Bytes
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
		if p.Width > 0 {
			m["width"] = p.Width
		}
		if p.Height > 0 {
			m["height"] = p.Height
		}
		out[i] = m
	}
	return out
}

func loadActiveCompactionView(
	ws map[string]any,
	cid string,
	convMap map[string]any,
) (*records.CompactionViewRecord, map[string]any) {
	if ws == nil || cid == "" {
		return nil, nil
	}
	var rawObj map[string]any
	if convMap != nil {
		if viewID, ok := convMap["activeCompactionViewId"].(string); ok && viewID != "" {
			if v, ok := ws[records.CompactionViewKey(cid, viewID)].(map[string]any); ok && v != nil {
				rawObj = v
			}
		}
	}
	if rawObj == nil {
		if v, ok := ws[records.CompactionKey(cid)].(map[string]any); ok && v != nil {
			rawObj = v
		}
	}
	if rawObj == nil {
		return nil, nil
	}
	cloned, _ := util.DeepCloneJSON(rawObj).(map[string]any)
	data, err := util.MarshalNoEscape(cloned)
	if err != nil {
		return nil, nil
	}
	var rec records.CompactionViewRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, nil
	}
	return &rec, cloned
}

func hasCompactSpan(view *records.CompactionViewRecord) bool {
	return rtcontext.HasCompactEntry(view)
}

func conversationRecordFromMap(convMap map[string]any) (*records.ConversationRecord, error) {
	raw, err := util.MarshalNoEscape(convMap)
	if err != nil {
		return nil, errors.NewService("corrupt-session", 503, "", nil).WithCause(err)
	}
	var rec records.ConversationRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, errors.NewService("corrupt-session", 503, "", nil).WithCause(err)
	}
	return &rec, nil
}

func activeBranchIDFromWS(ws map[string]any) string {
	if ws == nil {
		return ""
	}
	cur, ok := ws[records.CurrentKey].(map[string]any)
	if !ok || cur == nil {
		return ""
	}
	bid, _ := cur["branchId"].(string)
	return bid
}

func extractCredentialRef(provider map[string]any) string {
	if provider == nil {
		return ""
	}
	auth, ok := provider["auth"].(map[string]any)
	if !ok || auth == nil {
		return ""
	}
	ref, _ := auth["credentialRef"].(string)
	return ref
}

func extractErrorCode(err error) string {
	if err == nil {
		return ""
	}
	if me, ok := errors.AsModelError(err); ok && me.Code != "" {
		return me.Code
	}
	if se, ok := errors.AsServiceError(err); ok && se.Code != "" {
		return se.Code
	}
	return "model-failed"
}

func extractAnySlice(raw any) []any {
	switch list := raw.(type) {
	case []any:
		out := make([]any, len(list))
		for i, item := range list {
			out[i] = util.DeepCloneJSON(item)
		}
		return out
	default:
		return []any{}
	}
}

func cloneStringPtr(p *string) *string {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneBlockSlice(blocks []map[string]any) []map[string]any {
	if blocks == nil {
		return nil
	}
	out := make([]map[string]any, len(blocks))
	for i, b := range blocks {
		out[i] = maps.Clone(b)
	}
	return out
}

func stringOrEmpty(v any) string {
	s, _ := v.(string)
	return s
}

func checkClosedForPolicy(core *host.SessionCore, cid string, targetClosedAtSnapshot bool) (sessionClosed, convClosed bool) {
	if core.IsClosedOrClosing() {
		return true, false
	}
	if targetClosedAtSnapshot {
		if err := core.WithState(context.Background(), func(_ *host.SessionState) error {
			return nil
		}); err != nil {
			return true, false
		}
		return false, false
	}
	var cClosed bool
	if err := core.WithState(context.Background(), func(st *host.SessionState) error {
		cClosed = st.IsConversationClosedOrClosing(cid)
		return nil
	}); err != nil {
		return true, false
	}
	return false, cClosed
}
