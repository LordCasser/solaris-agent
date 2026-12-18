package execution

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/sideband"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// CompactionTrigger identifies what initiated a compaction pass.
type CompactionTrigger string

const (
	CompactionTriggerBackground CompactionTrigger = "background"
	CompactionTriggerBlocking   CompactionTrigger = "blocking"
	CompactionTriggerManual     CompactionTrigger = "manual"
)

var compactionNoopReasons = []string{
	"no-units",
	"already-covered",
	"no-compact-span",
	"no-net-token-reduction",
	"cas-stale",
}

type inFlightCompaction struct {
	runID     uint64
	trigger   CompactionTrigger
	configKey string
	runCtx    context.Context
	cancel    context.CancelFunc
	done      chan struct{}

	mu     sync.Mutex
	result CompactResult
	err    error
}

func (e *inFlightCompaction) setOutcome(res CompactResult, err error) {
	e.mu.Lock()
	e.result = res
	e.err = err
	e.mu.Unlock()
}

func (e *inFlightCompaction) outcome() (CompactResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.result, e.err
}

// ConversationCompactor coordinates per-conversation singleflight selective unit compaction
// across background soft-watermark (75%), blocking hard-watermark (95% / context-overflow),
// and explicit host manual compaction runs.
//
// Lock ordering: never acquires SessionCore.mu while holding ConversationCompactor.mu.
type ConversationCompactor struct {
	mu           sync.Mutex
	inFlight     map[string]*inFlightCompaction
	nextRunID    atomic.Uint64
	onIdleChange func()
}

// NewConversationCompactor constructs a singleflight ConversationCompactor.
func NewConversationCompactor(onIdleChange func()) *ConversationCompactor {
	return &ConversationCompactor{
		inFlight:     make(map[string]*inFlightCompaction),
		onIdleChange: onIdleChange,
	}
}

// HasInFlight reports whether any conversation currently has an active compaction pass.
func (c *ConversationCompactor) HasInFlight() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.inFlight) > 0
}

// IsRunning reports whether cid currently has an in-flight compaction pass.
func (c *ConversationCompactor) IsRunning(cid string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.inFlight[cid]
	return ok
}

// WaitForInFlight awaits completion of any in-flight compaction pass for cid (or ctx cancellation).
func (c *ConversationCompactor) WaitForInFlight(ctx context.Context, cid string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	entry := c.inFlight[cid]
	c.mu.Unlock()
	if entry == nil {
		return nil
	}
	select {
	case <-entry.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CancelConversation cancels and awaits any in-flight compaction pass for cid.
func (c *ConversationCompactor) CancelConversation(cid string) {
	c.mu.Lock()
	entry := c.inFlight[cid]
	c.mu.Unlock()
	if entry == nil {
		return
	}
	entry.cancel()
	<-entry.done
}

// Close cancels and drains all in-flight compaction passes across every conversation.
func (c *ConversationCompactor) Close() {
	c.mu.Lock()
	entries := make([]*inFlightCompaction, 0, len(c.inFlight))
	for _, entry := range c.inFlight {
		entries = append(entries, entry)
	}
	c.mu.Unlock()

	for _, entry := range entries {
		entry.cancel()
	}
	for _, entry := range entries {
		<-entry.done
	}
}

// TriggerBackground launches a detached, fault-isolated soft-watermark background compaction pass.
// Returns true if a new background pass was launched, false if skipped (already running, closed,
// compaction disabled on profile, or zero closed logical units exist).
func (c *ConversationCompactor) TriggerBackground(core *host.SessionCore, cid string) bool {
	if core == nil || cid == "" || c.IsRunning(cid) {
		return false
	}

	var (
		canLaunch bool
		configKey string
	)
	err := core.WithState(context.Background(), func(st *host.SessionState) error {
		conv := st.GetConversation(cid)
		if conv == nil || st.IsConvRecordClosedOrClosing(cid, conv) {
			return nil
		}
		pk := strField(conv, "profileKey")
		profile, err := core.GetProfileLocked(st, pk)
		if err != nil || profile == nil || profile.Context == nil || profile.Context.Compaction == nil {
			// Automatic compaction strictly omitted when Profile.context.compaction == nil.
			return nil
		}
		compView := loadActiveCompactionView(st.Journal.WorkingSet(), cid)
		msgs, err := st.Journal.LoadConversationMessages(cid)
		if err != nil {
			return err
		}
		spineMaxBytes := profile.Context.EffectiveRecallSpineMaxBytes()
		units, _, _ := rtcontext.BuildLogicalUnitsWithSpine(toIndexedMessages(st.Journal, cid, msgs), compView, spineMaxBytes)
		if len(units) == 0 {
			return nil
		}
		configKey = computeCompactionConfigKeyLocked(core, st, conv, profile, nil)
		canLaunch = true
		return nil
	})
	if err != nil || !canLaunch {
		return false
	}

	_, launched := c.startOrJoin(core, cid, CompactionTriggerBackground, nil, configKey)
	return launched
}

// RunBlocking performs a singleflight hard-watermark blocking compaction pass.
//   - Joins any already in-flight pass first; if stillNeedsCompaction != nil and still returns true
//     after joining an older background run, runs at most one fresh blocking pass.
//   - Aborts immediately on ctx cancel, cancelCh, or interruptCh.
//   - Fault-tolerant: returns CompactResult without masking foreground errors when compaction fails.
func (c *ConversationCompactor) RunBlocking(
	ctx context.Context,
	core *host.SessionCore,
	cid string,
	cancelCh <-chan struct{},
	interruptCh <-chan struct{},
	stillNeedsCompaction func() bool,
) (CompactResult, error) {
	if core == nil || cid == "" {
		return CompactResult{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Verify compaction is enabled and conversation is open.
	var (
		enabled   bool
		configKey string
	)
	err := core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(cid)
		if conv == nil || st.IsConvRecordClosedOrClosing(cid, conv) {
			return nil
		}
		pk := strField(conv, "profileKey")
		profile, err := core.GetProfileLocked(st, pk)
		if err != nil || profile == nil || profile.Context == nil || profile.Context.Compaction == nil {
			return nil
		}
		configKey = computeCompactionConfigKeyLocked(core, st, conv, profile, nil)
		enabled = true
		return nil
	})
	if err != nil || !enabled {
		return CompactResult{}, err
	}

	waitEntry := func(entry *inFlightCompaction, cancelOnAbort bool) (CompactResult, error) {
		select {
		case <-entry.done:
			return entry.outcome()
		case <-cancelCh:
			if cancelOnAbort {
				entry.cancel()
				<-entry.done
			}
			return CompactResult{}, errors.NewService("cancelled", 499, "", nil)
		case <-interruptCh:
			if cancelOnAbort {
				entry.cancel()
				<-entry.done
			}
			return CompactResult{}, errors.NewService("interrupted", 499, "", nil)
		case <-ctx.Done():
			if cancelOnAbort {
				entry.cancel()
				<-entry.done
			}
			return CompactResult{}, errors.NewService("cancelled", 499, "", nil)
		}
	}

	// Step 1: Join any existing in-flight compaction first.
	for {
		if isClosed(cancelCh) || ctx.Err() != nil {
			return CompactResult{}, errors.NewService("cancelled", 499, "", nil)
		}
		if isClosed(interruptCh) {
			return CompactResult{}, errors.NewService("interrupted", 499, "", nil)
		}
		c.mu.Lock()
		existing := c.inFlight[cid]
		c.mu.Unlock()
		if existing == nil {
			break
		}
		// Interrupt aborts blocking wait immediately; if it's our blocking run cancel it too.
		res, wErr := waitEntry(existing, existing.trigger == CompactionTriggerBlocking)
		if wErr != nil {
			return CompactResult{}, wErr
		}
		if stillNeedsCompaction == nil || !stillNeedsCompaction() {
			res.ReusedInFlight = true
			return res, nil
		}
	}

	// Step 2: Launch a fresh blocking compaction pass.
	if isClosed(cancelCh) || ctx.Err() != nil {
		return CompactResult{}, errors.NewService("cancelled", 499, "", nil)
	}
	if isClosed(interruptCh) {
		return CompactResult{}, errors.NewService("interrupted", 499, "", nil)
	}
	entry, _ := c.startOrJoin(core, cid, CompactionTriggerBlocking, nil, configKey)
	return waitEntry(entry, true)
}

// CompactNow executes an explicit host-triggered manual compaction run:
//   - Strictly validates ALL explicit CompactOptions BEFORE preempting any in-flight run or
//     emitting `compaction_started`.
//   - If an in-flight default `background` compaction exists whose normalized configKey differs
//     from the manual options, preempts and awaits that background pass before launching.
//   - Otherwise joins and reuses the in-flight pass (`ReusedInFlight: true`).
func (c *ConversationCompactor) CompactNow(
	ctx context.Context,
	core *host.SessionCore,
	cid string,
	opts *CompactOptions,
) (CompactResult, error) {
	if core == nil {
		return CompactResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	targetConfigKey, err := validateManualCompactionOptions(ctx, core, cid, opts)
	if err != nil {
		return CompactResult{}, err
	}

	var optsCopy *CompactOptions
	if opts != nil {
		cp := *opts
		optsCopy = &cp
	}

	var (
		entry    *inFlightCompaction
		launched bool
	)
	for {
		if ctx.Err() != nil {
			return CompactResult{}, errors.NewService("cancelled", 499, "", nil)
		}
		c.mu.Lock()
		existing := c.inFlight[cid]
		if existing == nil {
			// Atomically reserve & install the manual slot under c.mu BEFORE unlocking so no
			// mismatched background compaction can sneak in between preemption and launch.
			entry = c.installEntryLocked(core, cid, CompactionTriggerManual, targetConfigKey)
			launched = true
			c.mu.Unlock()
			c.launchEntry(core, cid, entry, optsCopy)
			break
		}
		if existing.trigger == CompactionTriggerBackground && existing.configKey != targetConfigKey {
			cancelFn := existing.cancel
			doneCh := existing.done
			c.mu.Unlock()
			cancelFn()
			select {
			case <-doneCh:
				continue
			case <-ctx.Done():
				return CompactResult{}, errors.NewService("cancelled", 499, "", nil)
			}
		}
		entry = existing
		launched = false
		c.mu.Unlock()
		break
	}

	select {
	case <-entry.done:
		res, runErr := entry.outcome()
		if runErr != nil {
			return CompactResult{}, runErr
		}
		if !res.Compacted {
			if err := assertConversationOpen(ctx, core, cid); err != nil {
				return CompactResult{}, err
			}
		}
		if !launched {
			res.ReusedInFlight = true
		}
		return res, nil
	case <-ctx.Done():
		if launched {
			entry.cancel()
			<-entry.done
		}
		return CompactResult{}, errors.NewService("cancelled", 499, "", nil)
	}
}

func (c *ConversationCompactor) installEntryLocked(
	core *host.SessionCore,
	cid string,
	trigger CompactionTrigger,
	configKey string,
) *inFlightCompaction {
	runID := c.nextRunID.Add(1)
	parentCtx := core.InternalContext()
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	runCtx, cancel := context.WithCancel(parentCtx)
	entry := &inFlightCompaction{
		runID:     runID,
		trigger:   trigger,
		configKey: configKey,
		runCtx:    runCtx,
		cancel:    cancel,
		done:      make(chan struct{}),
	}
	c.inFlight[cid] = entry
	return entry
}

func (c *ConversationCompactor) launchEntry(
	core *host.SessionCore,
	cid string,
	entry *inFlightCompaction,
	manualOpts *CompactOptions,
) {
	// Track in-flight compaction on SessionCore BEFORE spawning goroutine so WhenIdle() sees it synchronously.
	releaseCoreCompaction := core.EnterInFlightCompaction(cid)
	runID := entry.runID
	trigger := entry.trigger
	runCtx := entry.runCtx
	cancel := entry.cancel

	core.Go(func(_ context.Context) {
		var (
			res CompactResult
			err error
		)
		// CompactionFinishGuard: ALWAYS release inFlight map entry, release core compaction tracking,
		// notify state listeners & idle waiters BEFORE closing entry.done so follow-up BlockingCompact
		// or WhenIdle() never observes stale state.
		defer func() {
			entry.setOutcome(res, err)
			c.mu.Lock()
			if cur := c.inFlight[cid]; cur != nil && cur.runID == runID {
				delete(c.inFlight, cid)
			}
			c.mu.Unlock()
			releaseCoreCompaction()
			core.NotifyStateChange()
			if c.onIdleChange != nil {
				c.onIdleChange()
			}
			cancel()
			close(entry.done)
		}()

		res, err = executeCompactionOnce(runCtx, core, cid, trigger, manualOpts)
		if trigger == CompactionTriggerBackground && err != nil {
			// Background compaction is 100% fault-isolated.
			res = CompactResult{Compacted: false, Reason: compactionErrorReason(err)}
			err = nil
		}
	})
}

func (c *ConversationCompactor) startOrJoin(
	core *host.SessionCore,
	cid string,
	trigger CompactionTrigger,
	manualOpts *CompactOptions,
	configKey string,
) (*inFlightCompaction, bool) {
	c.mu.Lock()
	if existing := c.inFlight[cid]; existing != nil {
		c.mu.Unlock()
		return existing, false
	}
	entry := c.installEntryLocked(core, cid, trigger, configKey)
	c.mu.Unlock()

	c.launchEntry(core, cid, entry, manualOpts)
	return entry, true
}

func assertConversationOpen(ctx context.Context, core *host.SessionCore, cid string) error {
	return core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(cid)
		if conv == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": cid})
		}
		if st.IsConvRecordClosedOrClosing(cid, conv) {
			return errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": cid})
		}
		return nil
	})
}

func validateManualCompactionOptions(
	ctx context.Context,
	core *host.SessionCore,
	cid string,
	opts *CompactOptions,
) (string, error) {
	if opts != nil {
		if (opts.HasFocus || opts.Focus != "") && strings.TrimSpace(opts.Focus) == "" {
			return "", errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "focus"})
		}
		if (opts.HasPrompt || opts.Prompt != "") && strings.TrimSpace(opts.Prompt) == "" {
			return "", errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "prompt"})
		}
		if (opts.HasModel || opts.Model != "") && strings.TrimSpace(opts.Model) == "" {
			return "", errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "model"})
		}
		if (opts.HasToolsMode || opts.ToolsMode != "") &&
			opts.ToolsMode != definitions.SidebandToolsInherit &&
			opts.ToolsMode != definitions.SidebandToolsDisabled {
			return "", errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "toolsMode"})
		}
	}

	var configKey string
	err := core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(cid)
		if conv == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": cid})
		}
		if st.IsConvRecordClosedOrClosing(cid, conv) {
			return errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": cid})
		}
		pk := strField(conv, "profileKey")
		profile, err := core.GetProfileLocked(st, pk)
		if err != nil {
			return err
		}
		snap := st.Surface
		var compCfg *definitions.CompactionOptions
		if profile.Context != nil {
			compCfg = profile.Context.Compaction
		}

		// Resolve baseline background compaction model & entry.
		var bgModel string
		if compCfg != nil && compCfg.Model != "" {
			bgModel = compCfg.Model
		} else {
			effBind, err := core.ResolveActiveBindingWithFallbackLocked(st, cid, surface.PhaseExecution, false)
			if err != nil {
				return err
			}
			bgModel = effBind.Model
		}
		_, bgEntry, err := definitions.LookupCatalogModel(snap.ProviderMap, bgModel)
		if err != nil {
			return err
		}

		// Validate explicit manual overrides strictly BEFORE preemption or compaction_started.
		chosenModel := bgModel
		chosenEntry := bgEntry
		if opts != nil && opts.Model != "" {
			chosenModel = opts.Model
			if compCfg != nil && compCfg.Model == opts.Model {
				_, chosenEntry, err = definitions.LookupCatalogModel(snap.ProviderMap, opts.Model)
			} else {
				_, chosenEntry, _, err = rtcontext.ValidateModelForProfile(profile, snap.ProviderMap, opts.Model, nil, nil)
			}
			if err != nil {
				return err
			}
		}

		if opts != nil && opts.Effort != nil {
			eff := *opts.Effort
			supported := surface.EntryReasoningEfforts(chosenEntry)
			if eff == "" || !slices.Contains(supported, eff) {
				return errors.NewService("effort-not-allowed", 400, "", map[string]any{
					"effort":           eff,
					"model":            chosenModel,
					"supportedEfforts": supported,
				})
			}
		}
		if opts != nil && opts.MaxOutputTokens != nil {
			m := *opts.MaxOutputTokens
			entryMax := rtcontext.EntryMaxOutputTokens(chosenEntry)
			if m < 1 || m > entryMax {
				return errors.NewService("invalid-sampling", 400, "", map[string]any{
					"field":           "maxOutputTokens",
					"maxOutputTokens": m,
					"limit":           entryMax,
				})
			}
		}

		configKey = computeCompactionConfigKeyLocked(core, st, conv, profile, opts)
		return nil
	})
	if err != nil {
		return "", err
	}
	return configKey, nil
}

func computeCompactionConfigKeyLocked(
	core *host.SessionCore,
	st *host.SessionState,
	conv map[string]any,
	profile *definitions.ProfileDefinition,
	opts *CompactOptions,
) string {
	var compCfg *definitions.CompactionOptions
	if profile != nil && profile.Context != nil {
		compCfg = profile.Context.Compaction
	}
	cid := strField(conv, "conversationId")

	model := ""
	if opts != nil && opts.Model != "" {
		model = opts.Model
	} else if compCfg != nil && compCfg.Model != "" {
		model = compCfg.Model
	} else if effBind, err := core.ResolveActiveBindingWithFallbackLocked(st, cid, surface.PhaseExecution, false); err == nil {
		model = effBind.Model
	} else if ab := mapField(conv, "activeBinding"); ab != nil {
		model = strField(ab, "model")
	}

	var entry map[string]any
	if st != nil && st.Surface != nil && model != "" {
		_, entry, _ = definitions.LookupCatalogModel(st.Surface.ProviderMap, model)
	}

	focus := ""
	if opts != nil {
		focus = strings.TrimSpace(opts.Focus)
	}
	prompt := ""
	if opts != nil && strings.TrimSpace(opts.Prompt) != "" {
		prompt = strings.TrimSpace(opts.Prompt)
	} else if compCfg != nil {
		prompt = strings.TrimSpace(compCfg.Prompt)
	}

	toolsMode := definitions.SidebandToolsInherit
	if opts != nil && opts.ToolsMode != "" {
		toolsMode = opts.ToolsMode
	} else if compCfg != nil && compCfg.ToolsMode != "" {
		toolsMode = compCfg.ToolsMode
	}

	var eff any
	if opts != nil && opts.Effort != nil {
		eff = *opts.Effort
	} else if compCfg != nil && compCfg.Effort != "" {
		supported := surface.EntryReasoningEfforts(entry)
		if slices.Contains(supported, compCfg.Effort) {
			eff = compCfg.Effort
		}
	}

	var maxOut uint64
	if opts != nil && opts.MaxOutputTokens != nil {
		maxOut = *opts.MaxOutputTokens
	} else if compCfg != nil && compCfg.MaxOutputTokens != nil {
		entryMax := rtcontext.EntryMaxOutputTokens(entry)
		maxOut = max(uint64(1), min(*compCfg.MaxOutputTokens, entryMax))
	} else if entry != nil {
		maxOut = rtcontext.DefaultCompactionMaxOutputTokens(entry)
	}

	raw, _ := util.MarshalNoEscape(map[string]any{
		"focus":           focus,
		"prompt":          prompt,
		"model":           model,
		"toolsMode":       string(toolsMode),
		"maxOutputTokens": maxOut,
		"effort":          eff,
	})
	return string(raw)
}

func executeCompactionOnce(
	ctx context.Context,
	core *host.SessionCore,
	cid string,
	trigger CompactionTrigger,
	manualOpts *CompactOptions,
) (CompactResult, error) {
	var (
		chosenModel  string
		toolsMode    definitions.SidebandToolsMode
		effortOv     definitions.Override[string]
		maxOutOv     definitions.Override[uint64]
		customPrompt string
		trimmedFocus string
		convFound    bool
	)
	if manualOpts != nil {
		trimmedFocus = strings.TrimSpace(manualOpts.Focus)
		customPrompt = strings.TrimSpace(manualOpts.Prompt)
		chosenModel = strings.TrimSpace(manualOpts.Model)
		toolsMode = manualOpts.ToolsMode
		if manualOpts.Effort != nil {
			effortOv = definitions.Set(*manualOpts.Effort)
		}
		if manualOpts.MaxOutputTokens != nil {
			maxOutOv = definitions.Set(*manualOpts.MaxOutputTokens)
		}
	}

	err := core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(cid)
		if conv == nil {
			if trigger == CompactionTriggerManual {
				return errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": cid})
			}
			return nil
		}
		if st.IsConvRecordClosedOrClosing(cid, conv) {
			if trigger == CompactionTriggerManual {
				return errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": cid})
			}
			return nil
		}
		pk := strField(conv, "profileKey")
		profile, err := core.GetProfileLocked(st, pk)
		if err != nil {
			return err
		}
		var compCfg *definitions.CompactionOptions
		if profile.Context != nil {
			compCfg = profile.Context.Compaction
		}
		// Only pass manually supplied opts.Model into sideband.RunSideband; leave empty
		// otherwise so sideband.resolveSidebandModelLocked resolves compCfg.Model cleanly.
		if toolsMode == "" {
			if compCfg != nil && compCfg.ToolsMode != "" {
				toolsMode = compCfg.ToolsMode
			} else {
				toolsMode = definitions.SidebandToolsInherit
			}
		}
		if customPrompt == "" && compCfg != nil && strings.TrimSpace(compCfg.Prompt) != "" {
			customPrompt = strings.TrimSpace(compCfg.Prompt)
		}
		convFound = true
		return nil
	})
	if err != nil || !convFound {
		return CompactResult{}, err
	}

	var (
		stateMu           sync.Mutex
		startedEmitted    bool
		startedCh         chan struct{}
		earlyStartSnapSeq uint64
		settledEmitted    bool
		earlyStatus       rtcontext.CompactionSettledStatus
		earlyReason       string
		selectedPrefix    []rtcontext.ContextUnit
		selectedIsPrefix  bool
		selectedSnapSeq   uint64
		selectedBranchID    string
		selectedParent      *records.CompactionViewRecord
		selectedRawMessages []map[string]any
		selectedSpineMax    int

		planOutcomeKind  string // "committed" | "noop" | "failed"
		planReason       string
		materializedView *records.CompactionViewRecord
	)

	waitStarted := func() {
		stateMu.Lock()
		ch := startedCh
		stateMu.Unlock()
		if ch != nil {
			<-ch
		}
	}

	// Guarantee every run that emits `compaction_started` emits a paired `compaction_settled`
	// even on cancellation/preemption/panic.
	defer func() {
		waitStarted()
		stateMu.Lock()
		needCancelledSettled := startedEmitted && !settledEmitted
		if needCancelledSettled {
			settledEmitted = true
		}
		stateMu.Unlock()
		if needCancelledSettled {
			emitCompactionSettled(core, cid, trigger, false, rtcontext.CompactionStatusCancelled, "cancelled", "", nil, 0)
		}
	}()

	directiveBuilder := func(snap *sideband.SnapshotView) (string, []map[string]any, bool, error) {
		if snap.TargetClosed {
			if trigger == CompactionTriggerManual {
				return "", nil, false, errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": cid})
			}
			return "", nil, false, nil
		}
		units := snap.Units
		coveredSeq := uint64(0)
		if snap.CompactionView != nil {
			coveredSeq = snap.CompactionView.CoveredThroughSeq
		}

		// Empty units: short-circuit cleanly with reason "no-units" and zero LLM calls.
		// NOTE: DirectiveBuilder executes while sideband.RunSideband holds SessionCore.mu,
		// so early compaction_started emission is deferred until immediately after RunSideband returns.
		if len(units) == 0 {
			stateMu.Lock()
			startedEmitted = true
			earlyStartSnapSeq = snap.SnapshotSeq
			earlyStatus = rtcontext.CompactionStatusNoop
			earlyReason = "no-units"
			stateMu.Unlock()
			return "", nil, false, nil
		}
		if snap.SnapshotSeq <= coveredSeq && coveredSeq > 0 {
			stateMu.Lock()
			startedEmitted = true
			earlyStartSnapSeq = snap.SnapshotSeq
			earlyStatus = rtcontext.CompactionStatusNoop
			earlyReason = "already-covered"
			stateMu.Unlock()
			return "", nil, false, nil
		}

		// Fit longest contiguous prefix [u_1..u_k] via O(log N) binary search against target model budget.
		collectUnitMessages := func(prefix []rtcontext.ContextUnit) []map[string]any {
			var out []map[string]any
			for _, u := range prefix {
				for _, im := range u.Messages {
					if im.Message != nil {
						out = append(out, im.Message)
					}
				}
			}
			return out
		}

		spineMaxBytes := snap.Profile.Context.EffectiveRecallSpineMaxBytes()
		fullProjected := rtcontext.ProjectEffectiveMessagesWithSpine(snap.ClosedMessages, snap.CompactionView, snap.StagedEvents, spineMaxBytes)
		bestK, fitErr := rtcontext.FindLongestFittingPrefix(units, snap.AvailableInputBudget, func(prefix []rtcontext.ContextUnit) (uint64, error) {
			var proj []map[string]any
			if len(prefix) == len(units) {
				proj = fullProjected
			} else {
				proj = collectUnitMessages(prefix)
			}
			dir := rtcontext.FormatCompactionDirective(prefix, customPrompt, trimmedFocus)
			return snap.EstimateWireTokens(proj, dir)
		})
		if fitErr != nil {
			return "", nil, false, fitErr
		}

		if bestK == 0 {
			// Single-unit overflow -> 0 model calls, emit compaction_started + failed(compaction-input-too-large).
			stateMu.Lock()
			startedEmitted = true
			earlyStartSnapSeq = snap.SnapshotSeq
			earlyStatus = rtcontext.CompactionStatusFailed
			earlyReason = "compaction-input-too-large"
			stateMu.Unlock()
			return "", nil, false, nil
		}

		prefixUnits := units[:bestK]
		isPrefix := bestK < len(units)
		effSnapSeq := snap.SnapshotSeq
		if isPrefix {
			lastUnit := prefixUnits[bestK-1]
			if lastUnit.EndSeq > 0 {
				effSnapSeq = lastUnit.EndSeq
			}
			if coveredSeq > 0 && effSnapSeq <= coveredSeq {
				stateMu.Lock()
				startedEmitted = true
				earlyStartSnapSeq = snap.SnapshotSeq
				earlyStatus = rtcontext.CompactionStatusFailed
				earlyReason = "compaction-input-too-large"
				stateMu.Unlock()
				return "", nil, false, nil
			}
		}

		ch := make(chan struct{})
		stateMu.Lock()
		startedEmitted = true
		startedCh = ch
		selectedPrefix = slices.Clone(prefixUnits)
		selectedIsPrefix = isPrefix
		selectedSnapSeq = effSnapSeq
		selectedBranchID = snap.BranchID
		selectedParent = snap.CompactionView
		selectedRawMessages = snap.ClosedMessages
		selectedSpineMax = spineMaxBytes
		stateMu.Unlock()

		// Emit compaction_started strictly outside SessionCore.mu (acquired as soon as RunSideband
		// releases Phase 1 lock) and synchronized via startedCh before any compaction_settled.
		go func(seq uint64) {
			defer close(ch)
			emitCompactionStarted(core, cid, trigger, seq, trimmedFocus)
		}(effSnapSeq)

		prompt := rtcontext.FormatCompactionDirective(prefixUnits, customPrompt, trimmedFocus)
		var projOverride []map[string]any
		if isPrefix {
			projOverride = collectUnitMessages(prefixUnits)
		}
		return prompt, projOverride, true, nil
	}

	onComplete := func(_ context.Context, output sideband.SidebandOutput, commit *sideband.SidebandCommit) error {
		stateMu.Lock()
		prefix := selectedPrefix
		isPrefix := selectedIsPrefix
		snapSeq := selectedSnapSeq
		branchID := selectedBranchID
		parentView := selectedParent
		rawMsgs := selectedRawMessages
		spineMax := selectedSpineMax
		stateMu.Unlock()

		if branchID == "" {
			branchID = commit.BranchID()
		}
		if snapSeq == 0 {
			snapSeq = commit.SnapshotSeq()
		}

		mat, matErr := rtcontext.MaterializeCompactionPlanWithContext(
			output.ParsedOutput,
			prefix,
			rtcontext.CompactionMaterializeOptions{
				ConversationID: cid,
				BranchID:       branchID,
				ParentView:     parentView,
				IsPrefix:       isPrefix,
				SnapshotSeq:    snapSeq,
				CreatedAt:      util.NowISO(),
				RawMessages:    rawMsgs,
				SpineMaxBytes:  &spineMax,
			},
		)
		if matErr != nil {
			reason := compactionErrorReason(matErr)
			kind := "failed"
			if slices.Contains(compactionNoopReasons, reason) {
				kind = "noop"
			}
			stateMu.Lock()
			planOutcomeKind = kind
			planReason = reason
			stateMu.Unlock()
			return nil
		}

		viewCopy := mat.View
		if commitErr := commit.CommitCompactionView(viewCopy); commitErr != nil {
			if errors.IsCode(commitErr, "cas-stale") || errors.IsCode(commitErr, "stale-snapshot") {
				stateMu.Lock()
				planOutcomeKind = "noop"
				planReason = "cas-stale"
				stateMu.Unlock()
				return nil
			}
			return commitErr
		}

		stateMu.Lock()
		planOutcomeKind = "committed"
		materializedView = &viewCopy
		stateMu.Unlock()
		return nil
	}

	sbRes, sbErr := sideband.RunSideband(ctx, core, sideband.SidebandOptions{
		ConversationID:   cid,
		Purpose:          "compaction",
		Model:            chosenModel,
		Effort:           effortOv,
		MaxOutputTokens:  maxOutOv,
		ToolsMode:        toolsMode,
		OutputSchema:     rtcontext.CompactionPlanSchema(),
		DirectiveBuilder: directiveBuilder,
		OnComplete:       onComplete,
	})

	waitStarted()

	stateMu.Lock()
	wasStarted := startedEmitted
	eStartSeq := earlyStartSnapSeq
	eStatus := earlyStatus
	eReason := earlyReason
	pKind := planOutcomeKind
	pReason := planReason
	matView := materializedView
	stateMu.Unlock()

	if sbErr != nil {
		status, reason, stopReason := mapSidebandErrorToCompactionSettled(ctx, sbErr)
		if wasStarted {
			stateMu.Lock()
			settledEmitted = true
			stateMu.Unlock()
			emitCompactionSettled(core, cid, trigger, false, status, reason, stopReason, nil, 0)
		}
		return CompactResult{
			Compacted:  false,
			Reason:     reason,
			StopReason: stopReason,
		}, sbErr
	}

	// DirectiveBuilder returned ok=false (empty units / already-covered / compaction-input-too-large / closed).
	if sbRes == nil || sbRes.RequestRef == "" {
		if eStatus == "" {
			eStatus = rtcontext.CompactionStatusNoop
			eReason = "no-units"
		}
		if wasStarted {
			if eStartSeq > 0 || eReason != "" {
				emitCompactionStarted(core, cid, trigger, eStartSeq, trimmedFocus)
			}
			stateMu.Lock()
			settledEmitted = true
			stateMu.Unlock()
			emitCompactionSettled(core, cid, trigger, false, eStatus, eReason, "", nil, 0)
		}
		return CompactResult{
			Compacted: false,
			Reason:    eReason,
		}, nil
	}

	stopReason := sbRes.Output.StopReason

	if pKind == "committed" && matView != nil && sbRes.Committed {
		commitSeq := sbRes.CompactionCommitSeq
		if commitSeq == 0 {
			commitSeq = sbRes.CommitSeq
		}
		if wasStarted {
			stateMu.Lock()
			settledEmitted = true
			stateMu.Unlock()
			emitCompactionSettled(core, cid, trigger, true, rtcontext.CompactionStatusCommitted, "", stopReason, matView, commitSeq)
		}
		return CompactResult{
			Compacted:         true,
			CommitSeq:         commitSeq,
			ViewID:            matView.ViewID,
			CoveredThroughSeq: matView.CoveredThroughSeq,
			BeforeTokens:      matView.BeforeTokens,
			AfterTokens:       matView.AfterTokens,
			StopReason:        stopReason,
			View:              matView,
		}, nil
	}

	if sbRes.WritebackSkippedClosed {
		if wasStarted {
			stateMu.Lock()
			settledEmitted = true
			stateMu.Unlock()
			emitCompactionSettled(core, cid, trigger, false, rtcontext.CompactionStatusFailed, "conversation-closed", stopReason, nil, 0)
		}
		if trigger == CompactionTriggerManual {
			return CompactResult{
				Compacted:  false,
				Reason:     "conversation-closed",
				StopReason: stopReason,
			}, errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": cid})
		}
		return CompactResult{
			Compacted:  false,
			Reason:     "conversation-closed",
			StopReason: stopReason,
		}, nil
	}

	if pKind == "committed" && !sbRes.Committed {
		if wasStarted {
			stateMu.Lock()
			settledEmitted = true
			stateMu.Unlock()
			emitCompactionSettled(core, cid, trigger, false, rtcontext.CompactionStatusNoop, "cas-stale", stopReason, nil, 0)
		}
		return CompactResult{
			Compacted:  false,
			Reason:     "cas-stale",
			StopReason: stopReason,
		}, nil
	}

	if pKind == "noop" {
		if pReason == "" {
			pReason = "no-units"
		}
		if wasStarted {
			stateMu.Lock()
			settledEmitted = true
			stateMu.Unlock()
			emitCompactionSettled(core, cid, trigger, false, rtcontext.CompactionStatusNoop, pReason, stopReason, nil, 0)
		}
		return CompactResult{
			Compacted:  false,
			Reason:     pReason,
			StopReason: stopReason,
		}, nil
	}

	if pKind == "failed" {
		effReason := pReason
		if stopReason == "length" && !slices.Contains(compactionNoopReasons, effReason) {
			effReason = "stop-length"
		}
		if effReason == "" {
			effReason = "invalid-spans"
		}
		if wasStarted {
			stateMu.Lock()
			settledEmitted = true
			stateMu.Unlock()
			emitCompactionSettled(core, cid, trigger, false, rtcontext.CompactionStatusFailed, effReason, stopReason, nil, 0)
		}
		return CompactResult{
			Compacted:  false,
			Reason:     effReason,
			StopReason: stopReason,
		}, nil
	}

	// Fallback when OnComplete did not produce a plan.
	if wasStarted {
		stateMu.Lock()
		settledEmitted = true
		stateMu.Unlock()
		emitCompactionSettled(core, cid, trigger, false, rtcontext.CompactionStatusNoop, "no-units", stopReason, nil, 0)
	}
	return CompactResult{
		Compacted:  false,
		Reason:     "no-units",
		StopReason: stopReason,
	}, nil
}

func emitCompactionStarted(
	core *host.SessionCore,
	cid string,
	trigger CompactionTrigger,
	snapshotSeq uint64,
	focus string,
) {
	ev := map[string]any{
		"type":           "compaction_started",
		"conversationId": cid,
		"trigger":        string(trigger),
		"snapshotSeq":    snapshotSeq,
	}
	if focus != "" {
		ev["focus"] = focus
	}
	core.EmitTransientIfOpen(ev)
}

func emitCompactionSettled(
	core *host.SessionCore,
	cid string,
	trigger CompactionTrigger,
	compacted bool,
	status rtcontext.CompactionSettledStatus,
	reason string,
	stopReason string,
	view *records.CompactionViewRecord,
	commitSeq uint64,
) {
	ev := map[string]any{
		"type":           "compaction_settled",
		"conversationId": cid,
		"trigger":        string(trigger),
		"compacted":      compacted,
		"status":         string(status),
	}
	if commitSeq > 0 {
		ev["commitSeq"] = commitSeq
	}
	if view != nil {
		if view.ViewID != "" {
			ev["viewId"] = view.ViewID
		}
		if view.CoveredThroughSeq > 0 {
			ev["coveredThroughSeq"] = view.CoveredThroughSeq
		}
		ev["beforeTokens"] = view.BeforeTokens
		ev["afterTokens"] = view.AfterTokens
	}
	if reason != "" {
		ev["reason"] = reason
	}
	if stopReason != "" {
		ev["stopReason"] = stopReason
	}
	core.EmitTransientIfOpen(ev)
}

func compactionErrorReason(err error) string {
	if err == nil {
		return ""
	}
	if se, ok := errors.AsServiceError(err); ok && se.Code != "" {
		return se.Code
	}
	if me, ok := errors.AsModelError(err); ok && me.Code != "" {
		return me.Code
	}
	return "model-error"
}

func mapSidebandErrorToCompactionSettled(
	ctx context.Context,
	err error,
) (rtcontext.CompactionSettledStatus, string, string) {
	var (
		code       string
		stopReason string
		details    map[string]any
		isModelErr bool
	)
	if se, ok := errors.AsServiceError(err); ok {
		code = se.Code
		details = se.Details
		isModelErr = se.IsModelError
	} else if me, ok := errors.AsModelError(err); ok {
		code = me.Code
		details = me.Details
		isModelErr = true
	}
	if details != nil {
		stopReason = strField(details, "stopReason")
	}

	if ctx.Err() != nil || code == "cancelled" || code == "session-closed" {
		return rtcontext.CompactionStatusCancelled, "cancelled", stopReason
	}
	if stopReason == "length" {
		return rtcontext.CompactionStatusFailed, "stop-length", stopReason
	}
	if code == "context-overflow" {
		return rtcontext.CompactionStatusFailed, "context-overflow", stopReason
	}
	if code == "invalid-output" {
		if details != nil {
			if r := strField(details, "reason"); r == "sideband-json-parse-failed" || r == "invalid-json" {
				return rtcontext.CompactionStatusFailed, "invalid-json", stopReason
			} else if r != "" {
				return rtcontext.CompactionStatusFailed, r, stopReason
			}
			if f := strField(details, "field"); strings.HasSuffix(f, ".action") {
				return rtcontext.CompactionStatusFailed, "invalid-span-action", stopReason
			}
		}
		return rtcontext.CompactionStatusFailed, "invalid-spans", stopReason
	}
	if isModelErr {
		return rtcontext.CompactionStatusFailed, "model-error", stopReason
	}
	if code != "" {
		return rtcontext.CompactionStatusFailed, code, stopReason
	}
	return rtcontext.CompactionStatusFailed, "model-error", stopReason
}
