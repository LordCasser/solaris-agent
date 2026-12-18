package surface

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	stderrors "errors"
	"fmt"
	"hash"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
)

const (
	// MinSkillWatchPollIntervalMS is the lower bound (milliseconds) for SkillWatchOptions.PollIntervalMS.
	MinSkillWatchPollIntervalMS uint64 = 50
	// DefaultSkillWatchPollIntervalMS is the default watcher poll interval when omitted.
	DefaultSkillWatchPollIntervalMS uint64 = 1000
	// DefaultSkillWatchDebounceMS is the default watcher debounce interval when omitted.
	DefaultSkillWatchDebounceMS uint64 = 150
)

// SkillSurfaceApplyResult is returned by L5 SkillSurfaceSink.ApplySkills after an atomic surface swap.
type SkillSurfaceApplyResult struct {
	Changed    bool
	Generation uint64
}

// SkillSurfaceSink is the one-way L3 -> L5 boundary implemented by AgentServer so L3 SkillLoader
// has zero upward imports and zero reference cycles.
type SkillSurfaceSink interface {
	ApplySkills(ctx context.Context, skills []definitions.SkillDefinition) (SkillSurfaceApplyResult, error)
}

// SkillWatchOptions configures the zero-dependency debounced `lstat` directory watcher on SkillLoader.
type SkillWatchOptions struct {
	Enabled        bool
	PollIntervalMS *uint64
	DebounceMS     *uint64
}

// SkillReloadResult is the structured result returned by SkillLoader.Reload.
type SkillReloadResult struct {
	Changed     bool                                   `json:"changed"`
	Generation  *uint64                                `json:"generation,omitempty"`
	Added       []string                               `json:"added"`
	Updated     []string                               `json:"updated"`
	Removed     []string                               `json:"removed"`
	Diagnostics []definitions.SkillDiscoveryDiagnostic `json:"diagnostics"`
}

func (r *SkillReloadResult) clone() *SkillReloadResult {
	if r == nil {
		return nil
	}
	return &SkillReloadResult{
		Changed:     r.Changed,
		Generation:  cloneUint64Ptr(r.Generation),
		Added:       slices.Clone(r.Added),
		Updated:     slices.Clone(r.Updated),
		Removed:     slices.Clone(r.Removed),
		Diagnostics: slices.Clone(r.Diagnostics),
	}
}

// SkillReloadEvent is delivered to SkillLoaderOptions.OnReload AFTER releasing internal reload
// locks and completing any bound AgentServer surface update.
type SkillReloadEvent struct {
	Changed     bool                                   `json:"changed"`
	Generation  *uint64                                `json:"generation,omitempty"`
	Added       []string                               `json:"added"`
	Updated     []string                               `json:"updated"`
	Removed     []string                               `json:"removed"`
	Diagnostics []definitions.SkillDiscoveryDiagnostic `json:"diagnostics"`
	Error       error                                  `json:"-"`
}

// SkillTransformFn maps discovered disk skills and diagnostics into pure SkillDefinitions.
type SkillTransformFn func(discovered []definitions.DiscoveredSkill, diagnostics []definitions.SkillDiscoveryDiagnostic) ([]definitions.SkillDefinition, error)

// SkillReloadCallbackFn is a lock-free observation callback invoked after each reload pass completes.
type SkillReloadCallbackFn func(event SkillReloadEvent)

// SkillLoaderOptions configures CreateSkillLoader.
type SkillLoaderOptions struct {
	Roots           []string
	StaticSkills    []definitions.SkillDefinition
	Transform       SkillTransformFn
	DiscoverOptions definitions.DiscoverSkillsOptions
	Watch           SkillWatchOptions
	OnReload        SkillReloadCallbackFn
}

type resolvedLoaderConfig struct {
	roots        []string
	staticSkills []definitions.SkillDefinition
	transform    SkillTransformFn
	discoverRaw  definitions.DiscoverSkillsOptions
	discover     resolvedDiscoverOptions
	watchEnabled bool
	pollInterval time.Duration
	debounce     time.Duration
	onReload     SkillReloadCallbackFn
}

type coalesceSlot struct {
	done    chan struct{}
	aborted bool
	res     *SkillReloadResult
	err     error
}

// SkillLoader is the unified in-memory Agent Skills loader with multi-root discovery, optional
// transform + staticSkills merge, coalescing singleflight Reload, debounced lstat polling watcher,
// lock-free OnReload notifications, and atomic 1-to-1 SkillSurfaceSink binding.
type SkillLoader struct {
	cfg resolvedLoaderConfig

	mu          sync.Mutex
	skills      map[string]*NormalizedSkill
	diagnostics []definitions.SkillDiscoveryDiagnostic
	boundSink   SkillSurfaceSink
	closed      bool
	watchCancel context.CancelFunc

	watchWG sync.WaitGroup

	// 1-buffered cancellable semaphore serializing reload passes.
	reloadSem chan struct{}

	coalesceMu  sync.Mutex
	pendingSlot *coalesceSlot
}

// CreateSkillLoader synchronously validates options, performs the initial deterministic discovery
// + transform + merge pass, and optionally starts the debounced lstat watcher goroutine.
func CreateSkillLoader(opts SkillLoaderOptions) (*SkillLoader, error) {
	pollMS := DefaultSkillWatchPollIntervalMS
	if opts.Watch.PollIntervalMS != nil {
		if *opts.Watch.PollIntervalMS < MinSkillWatchPollIntervalMS {
			return nil, errors.NewService("invalid-server-config", 400, "", map[string]any{
				"field":  "watch.pollIntervalMs",
				"min":    MinSkillWatchPollIntervalMS,
				"actual": *opts.Watch.PollIntervalMS,
			})
		}
		pollMS = *opts.Watch.PollIntervalMS
	}
	debounceMS := DefaultSkillWatchDebounceMS
	if opts.Watch.DebounceMS != nil {
		debounceMS = *opts.Watch.DebounceMS
	}

	resolvedDisc, err := resolveDiscoverOptions(opts.DiscoverOptions)
	if err != nil {
		return nil, err
	}

	staticCopy := make([]definitions.SkillDefinition, len(opts.StaticSkills))
	for i, s := range opts.StaticSkills {
		staticCopy[i] = definitions.SkillDefinition{
			ID:            s.ID,
			Name:          s.Name,
			Description:   s.Description,
			WhenToUse:     s.WhenToUse,
			Body:          s.Body,
			License:       s.License,
			Compatibility: s.Compatibility,
			Metadata:      maps.Clone(s.Metadata),
			AllowedTools:  slices.Clone(s.AllowedTools),
			Resources:     slices.Clone(s.Resources),
		}
	}

	cfg := resolvedLoaderConfig{
		roots:        slices.Clone(opts.Roots),
		staticSkills: staticCopy,
		transform:    opts.Transform,
		discoverRaw:  opts.DiscoverOptions,
		discover:     resolvedDisc,
		watchEnabled: opts.Watch.Enabled,
		pollInterval: time.Duration(pollMS) * time.Millisecond,
		debounce:     time.Duration(debounceMS) * time.Millisecond,
		onReload:     opts.OnReload,
	}

	// Compute initial fingerprint BEFORE startup discovery so any edit racing startup is caught
	// on the very first watcher poll.
	var initialFP [32]byte
	if cfg.watchEnabled {
		initialFP = computeRootsFingerprint(cfg.roots, cfg.discover)
	}

	initialSkills, initialDiags, err := loadBatchSync(&cfg)
	if err != nil {
		return nil, err
	}

	loader := &SkillLoader{
		cfg:         cfg,
		skills:      initialSkills,
		diagnostics: initialDiags,
		reloadSem:   make(chan struct{}, 1),
	}

	if cfg.watchEnabled {
		watchCtx, cancel := context.WithCancel(context.Background())
		loader.watchCancel = cancel
		loader.watchWG.Add(1)
		go loader.runWatcherLoop(watchCtx, initialFP)
	}

	return loader, nil
}

// Skills returns read-only SkillSummary entries sorted ascending by ASCII ID, optionally filtered by prefix.
func (l *SkillLoader) Skills(prefix string) ([]definitions.SkillSummary, error) {
	if err := ValidateSkillListPrefix(prefix); err != nil {
		return nil, err
	}
	l.mu.Lock()
	ids := slices.Sorted(maps.Keys(l.skills))
	out := make([]definitions.SkillSummary, 0, len(ids))
	for _, id := range ids {
		if prefix != "" && !strings.HasPrefix(id, prefix) {
			continue
		}
		out = append(out, l.skills[id].ToSummary())
	}
	l.mu.Unlock()
	return out, nil
}

// Get returns a host-path-free SkillDefinition copy for id, or (nil, false) if missing or invalid.
func (l *SkillLoader) Get(id string) (*definitions.SkillDefinition, bool) {
	if !definitions.IsValidSkillID(id) {
		return nil, false
	}
	l.mu.Lock()
	ns, ok := l.skills[id]
	var out *definitions.SkillDefinition
	if ok && ns != nil {
		def := ns.ToDefinition()
		out = &def
	}
	l.mu.Unlock()
	return out, out != nil
}

// Snapshot returns independent copies of all loaded skills sorted ascending by ASCII ID.
func (l *SkillLoader) Snapshot() []definitions.SkillDefinition {
	l.mu.Lock()
	defer l.mu.Unlock()
	return snapshotDefsLocked(l.skills)
}

// Diagnostics returns a copy of diagnostics from the most recent load or reload pass.
func (l *SkillLoader) Diagnostics() []definitions.SkillDiscoveryDiagnostic {
	l.mu.Lock()
	out := slices.Clone(l.diagnostics)
	l.mu.Unlock()
	return out
}

// IsClosed reports whether Close has been called on this SkillLoader.
func (l *SkillLoader) IsClosed() bool {
	l.mu.Lock()
	closed := l.closed
	l.mu.Unlock()
	return closed
}

// CheckBindable verifies the loader is neither closed nor already bound to an AgentServer.
func (l *SkillLoader) CheckBindable() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return errors.NewService("invalid-server-config", 400, "", map[string]any{
			"field":  "skillLoader",
			"reason": "loader-closed",
		})
	}
	if l.boundSink != nil {
		return errors.NewService("invalid-server-config", 400, "", map[string]any{
			"field":  "skillLoader",
			"reason": "loader-already-bound",
		})
	}
	return nil
}

// Bind atomically attaches sink under the loader state lock and returns the exact bind-time
// snapshot so server startup avoids any TOCTOU window. Rejects double-bind or bind-after-close
// with `400 invalid-server-config`.
func (l *SkillLoader) Bind(sink SkillSurfaceSink) ([]definitions.SkillDefinition, error) {
	if sink == nil {
		return nil, errors.NewService("invalid-server-config", 400, "", map[string]any{
			"field":  "skillLoader",
			"reason": "nil-sink",
		})
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, errors.NewService("invalid-server-config", 400, "", map[string]any{
			"field":  "skillLoader",
			"reason": "loader-closed",
		})
	}
	if l.boundSink != nil {
		return nil, errors.NewService("invalid-server-config", 400, "", map[string]any{
			"field":  "skillLoader",
			"reason": "loader-already-bound",
		})
	}
	l.boundSink = sink
	return snapshotDefsLocked(l.skills), nil
}

// Unbind detaches any bound SkillSurfaceSink (used on startup rollback or server close).
func (l *SkillLoader) Unbind() {
	l.mu.Lock()
	l.boundSink = nil
	l.mu.Unlock()
}

// StopAndDrainForServerClose detaches the bound sink, stops the background watcher goroutine,
// and drains any in-flight Reload pass without marking the standalone loader closed.
func (l *SkillLoader) StopAndDrainForServerClose(ctx context.Context) error {
	l.mu.Lock()
	l.boundSink = nil
	cancel := l.watchCancel
	l.watchCancel = nil
	l.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	l.watchWG.Wait()
	return l.drainInFlightReload(ctx)
}

// Close idempotently marks the loader closed, stops the background watcher goroutine, and drains
// any in-flight Reload pass. Subsequent Reload calls return `503 loader-closed` while read methods
// continue returning the last frozen in-memory snapshot.
func (l *SkillLoader) Close(ctx context.Context) error {
	l.mu.Lock()
	l.closed = true
	cancel := l.watchCancel
	l.watchCancel = nil
	l.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	l.watchWG.Wait()
	return l.drainInFlightReload(ctx)
}

func (l *SkillLoader) drainInFlightReload(ctx context.Context) error {
	if ctx == nil {
		l.reloadSem <- struct{}{}
		<-l.reloadSem
		return nil
	}
	select {
	case l.reloadSem <- struct{}{}:
		<-l.reloadSem
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Reload performs a coalescing singleflight reload pass:
//   - Returns `503 loader-closed` once Close has been called.
//   - When bound to a SkillSurfaceSink, fails fast with `409 reentrant-surface-update` if invoked
//     from inside a commit lock or active commit callback scope.
//   - Concurrent callers coalesce behind the active pass and trigger at most 1 trailing rescan.
//   - Invokes OnReload AFTER releasing internal locks and finishing sink ApplySkills.
func (l *SkillLoader) Reload(ctx context.Context) (*SkillReloadResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return l.reloadCoalesced(ctx, false)
}

func (l *SkillLoader) reloadCoalesced(ctx context.Context, fromWatcher bool) (*SkillReloadResult, error) {
	for {
		l.mu.Lock()
		closed := l.closed
		bound := l.boundSink != nil
		l.mu.Unlock()
		if closed {
			return nil, errors.NewService("loader-closed", 503, "", nil)
		}
		if bound {
			if err := CheckNotReentrant(ctx); err != nil {
				return nil, err
			}
		}

		// Fast path: no reload active -> acquire semaphore and run as leader immediately.
		select {
		case l.reloadSem <- struct{}{}:
			return l.executeSingleReload(ctx, fromWatcher)
		default:
		}

		// Slow path: a reload is currently in flight -> join or become the single trailing rescan leader.
		l.coalesceMu.Lock()
		if slot := l.pendingSlot; slot != nil {
			l.coalesceMu.Unlock()
			select {
			case <-slot.done:
				if slot.aborted {
					continue
				}
				return slot.res.clone(), slot.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		slot := &coalesceSlot{done: make(chan struct{})}
		l.pendingSlot = slot
		l.coalesceMu.Unlock()

		// Wait for the in-flight reload semaphore as trailing leader.
		select {
		case l.reloadSem <- struct{}{}:
		case <-ctx.Done():
			l.coalesceMu.Lock()
			if l.pendingSlot == slot {
				l.pendingSlot = nil
			}
			l.coalesceMu.Unlock()
			slot.aborted = true
			close(slot.done)
			return nil, ctx.Err()
		}

		// Clear pendingSlot BEFORE executing so newer concurrent callers coalesce into the next pass.
		l.coalesceMu.Lock()
		if l.pendingSlot == slot {
			l.pendingSlot = nil
		}
		l.coalesceMu.Unlock()

		res, err := l.executeSingleReload(ctx, fromWatcher)
		slot.res = res
		slot.err = err
		close(slot.done)
		return res.clone(), err
	}
}

// executeSingleReload runs while caller holds l.reloadSem, releasing l.reloadSem BEFORE invoking OnReload.
func (l *SkillLoader) executeSingleReload(ctx context.Context, fromWatcher bool) (*SkillReloadResult, error) {
	released := false
	releaseSem := func() {
		if !released {
			released = true
			<-l.reloadSem
		}
	}
	defer releaseSem()

	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil, errors.NewService("loader-closed", 503, "", nil)
	}
	prevDescs := make(map[string][]byte, len(l.skills))
	for id, ns := range l.skills {
		prevDescs[id] = ns.CanonicalDescriptorBytes()
	}
	l.mu.Unlock()

	// Scan filesystem + transform + merge outside l.mu.
	nextSkills, diags, scanErr := loadBatchSync(&l.cfg)
	if scanErr != nil {
		l.mu.Lock()
		closed := l.closed
		if !closed {
			l.diagnostics = slices.Clone(diags)
		}
		l.mu.Unlock()
		releaseSem()
		if fromWatcher && !closed {
			l.invokeOnReload(SkillReloadEvent{
				Changed:     false,
				Added:       []string{},
				Updated:     []string{},
				Removed:     []string{},
				Diagnostics: slices.Clone(diags),
				Error:       scanErr,
			})
		}
		return nil, scanErr
	}

	nextDescs := make(map[string][]byte, len(nextSkills))
	for id, ns := range nextSkills {
		nextDescs[id] = ns.CanonicalDescriptorBytes()
	}
	added, updated, removed := DiffSkillDescriptorMaps(prevDescs, nextDescs)
	changed := len(added) > 0 || len(updated) > 0 || len(removed) > 0

	if !changed {
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			return nil, errors.NewService("loader-closed", 503, "", nil)
		}
		l.diagnostics = slices.Clone(diags)
		l.mu.Unlock()
		releaseSem()
		l.invokeOnReload(SkillReloadEvent{
			Changed:     false,
			Added:       []string{},
			Updated:     []string{},
			Removed:     []string{},
			Diagnostics: slices.Clone(diags),
		})
		return &SkillReloadResult{
			Changed:     false,
			Added:       added,
			Updated:     updated,
			Removed:     removed,
			Diagnostics: slices.Clone(diags),
		}, nil
	}

	nextDefs := snapshotDefsLocked(nextSkills)
	appliedSink := false
	sinkSucceeded := false
	var generation *uint64
	pendingSkills := nextSkills

	// Loop at most twice to handle a bind() racing an unbound disk scan.
	for {
		var sink SkillSurfaceSink
		l.mu.Lock()
		if !sinkSucceeded && l.closed {
			l.mu.Unlock()
			return nil, errors.NewService("loader-closed", 503, "", nil)
		}
		if !appliedSink && l.boundSink != nil {
			sink = l.boundSink
		} else {
			if pendingSkills != nil {
				l.skills = pendingSkills
				pendingSkills = nil
			}
			l.diagnostics = slices.Clone(diags)
			l.mu.Unlock()
			break
		}
		l.mu.Unlock()

		appliedSink = true
		// Watcher reloads must not inherit the cancellable watchCtx into sink.ApplySkills,
		// so server.Close() / loader.Close() resolves cleanly or returns 503 server-closed
		// instead of triggering a spurious 499 operation-cancelled OnReload error.
		applyCtx := ctx
		if fromWatcher {
			applyCtx = context.Background()
		}
		applyRes, applyErr := sink.ApplySkills(WithoutCommitLock(applyCtx), cloneSkillDefs(nextDefs))
		if applyErr == nil {
			sinkSucceeded = true
			if applyRes.Changed {
				g := applyRes.Generation
				generation = &g
			} else {
				generation = nil
			}
			continue
		}
		if errors.IsCode(applyErr, "server-closed") {
			// Server closed concurrently while reload was in flight: absorb cleanly and commit
			// standalone snapshot (if loader is still open) without reporting a generation.
			generation = nil
			continue
		}

		l.mu.Lock()
		closed := l.closed
		if !closed {
			l.diagnostics = slices.Clone(diags)
		}
		l.mu.Unlock()
		releaseSem()
		isShutdownCancel := fromWatcher && ctx.Err() != nil &&
			(errors.IsCode(applyErr, "operation-cancelled") || stderrors.Is(applyErr, context.Canceled))
		if fromWatcher && !closed && !isShutdownCancel {
			l.invokeOnReload(SkillReloadEvent{
				Changed:     false,
				Added:       []string{},
				Updated:     []string{},
				Removed:     []string{},
				Diagnostics: slices.Clone(diags),
				Error:       applyErr,
			})
		}
		return nil, applyErr
	}

	// Release reloadSem BEFORE invoking OnReload so reentrant calls inside OnReload never deadlock.
	releaseSem()
	l.invokeOnReload(SkillReloadEvent{
		Changed:     true,
		Generation:  cloneUint64Ptr(generation),
		Added:       slices.Clone(added),
		Updated:     slices.Clone(updated),
		Removed:     slices.Clone(removed),
		Diagnostics: slices.Clone(diags),
	})

	return &SkillReloadResult{
		Changed:     true,
		Generation:  generation,
		Added:       added,
		Updated:     updated,
		Removed:     removed,
		Diagnostics: slices.Clone(diags),
	}, nil
}

func (l *SkillLoader) invokeOnReload(event SkillReloadEvent) {
	if l.cfg.onReload == nil {
		return
	}
	defer func() {
		_ = recover()
	}()
	l.cfg.onReload(event)
}

func snapshotDefsLocked(skills map[string]*NormalizedSkill) []definitions.SkillDefinition {
	ids := slices.Sorted(maps.Keys(skills))
	out := make([]definitions.SkillDefinition, 0, len(ids))
	for _, id := range ids {
		out = append(out, skills[id].ToDefinition())
	}
	return out
}

func cloneSkillDefs(defs []definitions.SkillDefinition) []definitions.SkillDefinition {
	out := make([]definitions.SkillDefinition, len(defs))
	for i, d := range defs {
		out[i] = definitions.SkillDefinition{
			ID:            d.ID,
			Name:          d.Name,
			Description:   d.Description,
			WhenToUse:     d.WhenToUse,
			Body:          d.Body,
			License:       d.License,
			Compatibility: d.Compatibility,
			Metadata:      maps.Clone(d.Metadata),
			AllowedTools:  slices.Clone(d.AllowedTools),
			Resources:     slices.Clone(d.Resources),
		}
	}
	return out
}

// ==================== Deterministic load + transform + merge pipeline ====================

func loadBatchSync(cfg *resolvedLoaderConfig) (map[string]*NormalizedSkill, []definitions.SkillDiscoveryDiagnostic, error) {
	disc, err := DiscoverSkills(cfg.roots, cfg.discoverRaw)
	if err != nil {
		return nil, nil, err
	}
	diagnostics := disc.Diagnostics

	// Duplicate conflicts within discovery under on_duplicate == Error are fatal even in Lenient mode.
	if cfg.discover.onDuplicate == definitions.SkillDuplicateError {
		for _, d := range diagnostics {
			if d.Severity == definitions.SkillDiagnosticError && d.Code == "duplicate-skill-id" {
				return nil, diagnostics, errors.NewService("invalid-skill", 400, "", map[string]any{
					"reason":  "duplicate-skill-id",
					"skillId": d.SkillID,
					"message": d.Message,
				})
			}
		}
	}

	// In Strict mode, any error-severity discovery diagnostic aborts the batch.
	if cfg.discover.validation == definitions.SkillValidationStrict {
		for _, d := range diagnostics {
			if d.Severity == definitions.SkillDiagnosticError {
				return nil, diagnostics, errors.NewService("invalid-skill", 400, "", map[string]any{
					"reason":  d.Code,
					"skillId": d.SkillID,
					"path":    d.Path,
					"message": d.Message,
				})
			}
		}
	}

	var transformed []definitions.SkillDefinition
	if cfg.transform != nil {
		var tfErr error
		var panicked bool
		transformed, tfErr, panicked = invokeTransform(cfg.transform, disc.Skills, diagnostics)
		if panicked {
			return nil, diagnostics, errors.NewService("invalid-skill", 400, "", map[string]any{
				"reason": "transform-panicked",
			})
		}
		if tfErr != nil {
			return nil, diagnostics, tfErr
		}
	} else {
		transformed = make([]definitions.SkillDefinition, len(disc.Skills))
		for i, sk := range disc.Skills {
			transformed[i] = sk.ToDefinition()
		}
	}

	// Deterministic merge order: `[...transformed, ...staticSkills]`.
	merged := make(map[string]*NormalizedSkill, len(transformed)+len(cfg.staticSkills))
	combined := make([]definitions.SkillDefinition, 0, len(transformed)+len(cfg.staticSkills))
	combined = append(combined, transformed...)
	combined = append(combined, cfg.staticSkills...)

	for _, def := range combined {
		ns, err := NormalizeSkillDefinition(def)
		if err != nil {
			return nil, diagnostics, err
		}
		if _, exists := merged[ns.ID]; exists {
			switch cfg.discover.onDuplicate {
			case definitions.SkillDuplicateFirstWins:
				diagnostics = append(diagnostics, skillDiag(
					definitions.SkillDiagnosticWarning,
					"duplicate-skill-id",
					fmt.Sprintf("Duplicate skill ID '%s' skipped during merge (first-wins).", ns.ID),
					"",
					ns.ID,
				))
			case definitions.SkillDuplicateLastWins:
				diagnostics = append(diagnostics, skillDiag(
					definitions.SkillDiagnosticWarning,
					"duplicate-skill-id",
					fmt.Sprintf("Duplicate skill ID '%s' replaced earlier entry during merge (last-wins).", ns.ID),
					"",
					ns.ID,
				))
				merged[ns.ID] = ns
			case definitions.SkillDuplicateError:
				diagnostics = append(diagnostics, skillDiag(
					definitions.SkillDiagnosticError,
					"duplicate-skill-id",
					fmt.Sprintf("Duplicate skill ID '%s' rejected during merge (on_duplicate=error).", ns.ID),
					"",
					ns.ID,
				))
				return nil, diagnostics, errors.NewService("invalid-skill", 400, "", map[string]any{
					"reason":  "duplicate-skill-id",
					"skillId": ns.ID,
				})
			}
		} else {
			merged[ns.ID] = ns
		}
	}

	return merged, diagnostics, nil
}

func invokeTransform(
	fn SkillTransformFn,
	discovered []definitions.DiscoveredSkill,
	diagnostics []definitions.SkillDiscoveryDiagnostic,
) (defs []definitions.SkillDefinition, err error, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
		}
	}()
	defs, err = fn(discovered, diagnostics)
	return defs, err, false
}

// ==================== Debounced `lstat` polling watcher ====================

func (l *SkillLoader) runWatcherLoop(ctx context.Context, lastCommittedFP [32]byte) {
	defer l.watchWG.Done()
	defer func() {
		_ = recover()
	}()

	pollInterval := l.cfg.pollInterval
	debounce := l.cfg.debounce
	hasPending := false
	var pendingFP [32]byte
	var pendingSince time.Time

	for {
		if ctx.Err() != nil {
			return
		}
		sleepDur := pollInterval
		if hasPending {
			rem := debounce - time.Since(pendingSince)
			if rem <= 0 {
				sleepDur = time.Millisecond
			} else if rem < pollInterval {
				sleepDur = rem
			}
		}

		timer := time.NewTimer(sleepDur)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}

		if ctx.Err() != nil {
			return
		}

		currentFP := computeRootsFingerprint(l.cfg.roots, l.cfg.discover)
		if ctx.Err() != nil {
			return
		}

		if currentFP == lastCommittedFP {
			hasPending = false
			continue
		}

		readyToReload := false
		if debounce <= 0 {
			readyToReload = true
		} else if hasPending && pendingFP == currentFP {
			if time.Since(pendingSince) >= debounce {
				readyToReload = true
			}
		} else {
			hasPending = true
			pendingFP = currentFP
			pendingSince = time.Now()
		}

		if readyToReload {
			hasPending = false
			lastCommittedFP = currentFP
			_, err := l.reloadCoalesced(ctx, true)
			if err != nil && errors.IsCode(err, "loader-closed") {
				return
			}
			// Fatal batch errors are reported via onReload({ Error }) and preserve previous valid
			// snapshot; continue watching for subsequent fixes.
		}
	}
}

func hashFileStat(h hash.Hash, tag, relPath string, info os.FileInfo) {
	_, _ = h.Write([]byte(tag))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(relPath))
	_, _ = h.Write([]byte{0})
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(max(info.Size(), 0)))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(info.ModTime().UnixNano()))
	_, _ = h.Write(buf[:])
	_, _ = h.Write([]byte{'\n'})
}

func computeRootsFingerprint(roots []string, opts resolvedDiscoverOptions) [32]byte {
	ignoreSet := make(map[string]struct{}, len(opts.ignoreDirs))
	for _, d := range opts.ignoreDirs {
		ignoreSet[d] = struct{}{}
	}
	h := sha256.New()
	visitedDirs := 0
	var idxBuf [8]byte

	for i, rawRoot := range roots {
		root := filepath.Clean(rawRoot)
		_, _ = h.Write([]byte("R:"))
		binary.LittleEndian.PutUint64(idxBuf[:], uint64(i))
		_, _ = h.Write(idxBuf[:])
		_, _ = h.Write([]byte{'\n'})

		info, err := os.Lstat(root)
		if err != nil {
			_, _ = h.Write([]byte("MISSING\n"))
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			_, _ = h.Write([]byte("NOT_DIR\n"))
			continue
		}
		fingerprintDirRecursive(
			root,
			"",
			0,
			ignoreSet,
			opts.maxDepth,
			opts.maxDirectories,
			opts.maxResourcesPerSkill,
			&visitedDirs,
			h,
		)
	}

	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func fingerprintDirRecursive(
	dir string,
	relDir string,
	depth int,
	ignoreSet map[string]struct{},
	maxDepth int,
	maxDirectories int,
	maxResources int,
	visitedDirs *int,
	h hash.Hash,
) {
	// Root (depth == 0) is NOT charged against maxDirectories, matching DiscoverSkills.
	if depth >= 1 {
		if *visitedDirs >= maxDirectories {
			return
		}
		*visitedDirs++
	}

	dirEntries, err := os.ReadDir(dir)
	if err != nil {
		_, _ = h.Write([]byte("UNREADABLE:"))
		_, _ = h.Write([]byte(relDir))
		_, _ = h.Write([]byte{'\n'})
		return
	}

	names := make([]string, 0, len(dirEntries))
	for _, de := range dirEntries {
		names = append(names, de.Name())
	}
	slices.Sort(names)

	_, _ = h.Write([]byte("D:"))
	_, _ = h.Write([]byte(relDir))
	_, _ = h.Write([]byte{'\n'})

	skillMDPresent := false
	type childDir struct {
		name string
		path string
	}
	var subdirs []childDir

	for _, name := range names {
		fullPath := filepath.Join(dir, name)
		info, err := os.Lstat(fullPath)
		if err != nil {
			continue
		}
		mode := info.Mode()
		kindTag := "o"
		switch {
		case mode&os.ModeSymlink != 0:
			kindTag = "l"
		case info.IsDir():
			kindTag = "d"
		case mode.IsRegular():
			kindTag = "f"
		}
		_, _ = h.Write([]byte("E:"))
		_, _ = h.Write([]byte(kindTag))
		_, _ = h.Write([]byte{':'})
		_, _ = h.Write([]byte(name))
		_, _ = h.Write([]byte{'\n'})

		if mode&os.ModeSymlink != 0 {
			continue
		}
		// Match DiscoverSkills: only subdirectories (depth >= 1) can be skill directories;
		// a stray root/SKILL.md at depth 0 MUST NOT blind the watcher to child subdirs.
		if depth >= 1 && name == "SKILL.md" && mode.IsRegular() {
			skillMDPresent = true
			rel := "SKILL.md"
			if relDir != "" {
				rel = relDir + "/SKILL.md"
			}
			hashFileStat(h, "SKILL", rel, info)
		} else if info.IsDir() {
			if _, ignored := ignoreSet[name]; !ignored {
				subdirs = append(subdirs, childDir{name: name, path: fullPath})
			}
		}
	}

	if skillMDPresent {
		resCount := 0
		// Resource traversal uses maxDepth relative to skillDir (matching TS skillLoader.ts & spec),
		// so a skill discovered at depth == maxDepth still hashes its references/, scripts/, assets/.
		fingerprintSkillResources(
			dir,
			relDir,
			0,
			maxDepth,
			ignoreSet,
			maxResources,
			maxDirectories,
			visitedDirs,
			&resCount,
			h,
		)
		return
	}

	if depth >= maxDepth {
		return
	}
	for _, sd := range subdirs {
		if *visitedDirs >= maxDirectories {
			break
		}
		childRel := sd.name
		if relDir != "" {
			childRel = relDir + "/" + sd.name
		}
		fingerprintDirRecursive(
			sd.path,
			childRel,
			depth+1,
			ignoreSet,
			maxDepth,
			maxDirectories,
			maxResources,
			visitedDirs,
			h,
		)
	}
}

func fingerprintSkillResources(
	dir string,
	relPrefix string,
	resDepth int,
	maxResDepth int,
	ignoreSet map[string]struct{},
	maxResources int,
	maxDirectories int,
	visitedDirs *int,
	resCount *int,
	h hash.Hash,
) {
	if *resCount >= maxResources {
		return
	}
	dirEntries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	names := make([]string, 0, len(dirEntries))
	for _, de := range dirEntries {
		names = append(names, de.Name())
	}
	slices.Sort(names)

	for _, name := range names {
		if *resCount >= maxResources {
			break
		}
		fullPath := filepath.Join(dir, name)
		info, err := os.Lstat(fullPath)
		if err != nil {
			continue
		}
		mode := info.Mode()
		if mode&os.ModeSymlink != 0 {
			continue
		}
		if info.IsDir() {
			if _, ignored := ignoreSet[name]; ignored {
				continue
			}
			if resDepth >= maxResDepth || *visitedDirs >= maxDirectories {
				continue
			}
			*visitedDirs++
			nextRel := name
			if relPrefix != "" {
				nextRel = relPrefix + "/" + name
			}
			fingerprintSkillResources(
				fullPath,
				nextRel,
				resDepth+1,
				maxResDepth,
				ignoreSet,
				maxResources,
				maxDirectories,
				visitedDirs,
				resCount,
				h,
			)
		} else if mode.IsRegular() {
			if resDepth == 0 && name == "SKILL.md" {
				continue
			}
			fileRel := name
			if relPrefix != "" {
				fileRel = relPrefix + "/" + name
			}
			hashFileStat(h, "RES", fileRel, info)
			*resCount++
		}
	}
}
