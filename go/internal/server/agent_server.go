package server

import (
	"cmp"
	"context"
	stderrors "errors"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/observation"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/errorpolicy"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/taskboard"
	"github.com/LordCasser/solaris-agent/go/v2/internal/session"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// AgentServer is the in-process L5.2 host runtime managing versioned HostSurfaceSnapshots,
// dual-scope storage locking, concurrent Session lifecycles, lock-free inspection & summaries,
// atomic UpdateSurface hot-updates, and 1-to-1 SkillLoader binding.
//
// Strict global acyclic lock order:
//
//	updateSem -> surfaceGate(write) -> lifecycleMu -> ascending sessionID SessionCore.mu -> surfaceMu
//
// *storage.Journal is strictly private and never exposed.
type AgentServer struct {
	layout          *storage.ResolvedStorageLayout
	storageOpts      storage.StorageOptions
	bindingFallback  surface.BindingFallbackPolicy
	modelErrorPolicy errorpolicy.ModelErrorPolicy
	watchDefaults    observation.ResolvedWatchDefaults
	skillLoader     *surface.SkillLoader
	inFlightTools   *surface.InFlightToolTracker

	resolveCredential CredentialResolverFn
	resolveSpawn      definitions.ResolveSpawnFn
	protocol          wire.Protocol
	onInteraction     func(records.InteractionRecord)

	// updateSem is a 1-buffered cancellable mutex serializing UpdateSurface & SkillLoader reloads.
	updateSem   chan struct{}
	surfaceGate *SurfaceReadWriteGate

	lifecycleMu          sync.Mutex
	lc                   serverLifecycle
	lifecycleBroadcaster *scheduler.Broadcaster

	surfaceMu sync.RWMutex
	surface   *surface.HostSurfaceSnapshot

	mcpMu          sync.Mutex
	mcpConnections []*definitions.MCPConnection

	volumeLockMu sync.Mutex
	volumeLock   *storage.VolumeLock

	closeMu      sync.Mutex
	closeStarted bool
	closeDone    chan struct{}
	closeErr     error
}

// CreateAgentServer validates all declarative server options, storage layout, profiles,
// providers, tools, skills, and MCP sources BEFORE touching disk; acquires the volume lock
// (in volume scope), verifies zero opposite-layout mismatch, connects optional MCP tool sources,
// builds the generation-1 HostSurfaceSnapshot, and atomically 1-to-1 binds any SkillLoader.
func CreateAgentServer(ctx context.Context, opts AgentServerOptions) (*AgentServer, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, cancelledError(err)
	}

	if strings.TrimSpace(opts.DataDir) == "" {
		return nil, errors.NewService("invalid-server-config", 400, "", map[string]any{"field": "dataDir"})
	}
	if opts.SkillLoader != nil && (opts.HasSkills || len(opts.Skills) > 0) {
		return nil, errors.NewService("invalid-server-config", 400, "", map[string]any{
			"field":  "skillLoader",
			"reason": "mutually-exclusive-with-skills",
		})
	}
	if opts.SkillLoader != nil {
		if err := opts.SkillLoader.CheckBindable(); err != nil {
			return nil, err
		}
	}

	rawPolicy := surface.DefaultBindingFallbackPolicy()
	if opts.BindingFallback != nil {
		rawPolicy = *opts.BindingFallback
	}
	bindingFallback, err := surface.ValidateBindingFallbackPolicy(rawPolicy)
	if err != nil {
		return nil, err
	}

	modelErrorPolicy, err := errorpolicy.ValidateModelErrorPolicy(opts.ModelErrorPolicy)
	if err != nil {
		return nil, err
	}

	rawStorage := storage.DefaultStorageOptions()
	if opts.Storage != nil {
		rawStorage = *opts.Storage
	}
	layout, err := storage.ValidateAndResolveStorage(opts.DataDir, rawStorage)
	if err != nil {
		return nil, err
	}

	watchDefaults, err := observation.ValidateAndResolveWatchServerOptions(opts.Watch)
	if err != nil {
		return nil, err
	}

	// Validate MCP source declarations upfront BEFORE acquiring locks or creating directories.
	for _, src := range opts.MCPSources {
		if src == nil {
			return nil, errors.NewService("invalid-tool", 400, "", map[string]any{"field": "mcpSources"})
		}
		if src.Connection == nil && src.Connector == nil {
			return nil, errors.NewService("unsupported-capability", 400, "", map[string]any{
				"capability": "mcp",
			})
		}
	}

	previewSkills := opts.Skills
	if opts.SkillLoader != nil {
		previewSkills = opts.SkillLoader.Snapshot()
	}

	// Dry-run validate providers, profiles, static tools, toolGroups, skills, and defaultProfileId
	// strictly BEFORE creating directories, acquiring locks, connecting MCP, or binding SkillLoader.
	var initialSurface *surface.HostSurfaceSnapshot
	if len(opts.MCPSources) == 0 {
		initialSurface, err = surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
			Generation:            1,
			Providers:             opts.Providers,
			Profiles:              opts.Profiles,
			DefaultProfileID:      opts.DefaultProfileID,
			RegisteredTools:       opts.RegisteredTools,
			ToolGroups:            opts.ToolGroups,
			Skills:                previewSkills,
			WorkspaceInstructions: cloneStringPtr(opts.WorkspaceInstructions),
		})
		if err != nil {
			return nil, err
		}
	} else {
		// Profiles may reference MCP tool names discovered only after MCP connect; validate
		// everything else upfront with tool lists temporarily cleared on cloned profiles.
		dryProfiles := make([]*definitions.ProfileDefinition, 0, len(opts.Profiles))
		for _, p := range opts.Profiles {
			if p == nil {
				dryProfiles = append(dryProfiles, nil)
				continue
			}
			cp := surface.CloneProfile(p)
			cp.Tools = nil
			cp.DeferredTools = nil
			if cp.ToolScheduling != nil {
				cp.ToolScheduling.SerialTools = nil
			}
			dryProfiles = append(dryProfiles, cp)
		}
		if _, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
			Generation:            1,
			Providers:             opts.Providers,
			Profiles:              dryProfiles,
			DefaultProfileID:      opts.DefaultProfileID,
			RegisteredTools:       opts.RegisteredTools,
			ToolGroups:            opts.ToolGroups,
			Skills:                previewSkills,
			WorkspaceInstructions: cloneStringPtr(opts.WorkspaceInstructions),
		}); err != nil {
			return nil, err
		}
	}

	// Acquire volume lock (if volume scope), probe layout mismatch with zero writes, then create dirs.
	var volumeLock *storage.VolumeLock
	if layout.LockScope == storage.LockScopeVolume {
		lk, lkErr := storage.AcquireLock(layout.DataDir, layout.LockFile, storage.LockScopeVolume, "", true)
		if lkErr != nil {
			return nil, lkErr
		}
		volumeLock = lk
	}

	releaseVolLock := func() {
		if volumeLock != nil {
			_ = volumeLock.Release()
			volumeLock = nil
		}
	}

	if mismatchErr := storage.DetectStorageLayoutMismatch(layout); mismatchErr != nil {
		releaseVolLock()
		return nil, mismatchErr
	}

	if layout.LockScope == storage.LockScopeSession {
		if mkErr := os.MkdirAll(layout.DataDir, 0o700); mkErr != nil {
			return nil, errors.NewService("storage-failed", 503, "", nil).WithCause(mkErr)
		}
	}
	if mkErr := os.MkdirAll(layout.SessionsRoot, 0o700); mkErr != nil {
		releaseVolLock()
		return nil, errors.NewService("storage-failed", 503, "", nil).WithCause(mkErr)
	}

	// Connect optional MCP tool sources ONLY AFTER config, lock, and layout checks succeed.
	var (
		managedMCPConns []*definitions.MCPConnection
		openedByUsConns []*definitions.MCPConnection
		startupMCPTools []*definitions.ToolDefinition
		currentSurface  *surface.HostSurfaceSnapshot
	)
	rollbackStartup := func() {
		for _, conn := range openedByUsConns {
			_ = closeMCPConnection(context.Background(), conn)
		}
		releaseVolLock()
	}

	if initialSurface != nil {
		currentSurface = initialSurface
	} else {
		seenMCPNames := make(map[string]struct{})
		for _, src := range opts.MCPSources {
			if err := ctx.Err(); err != nil {
				rollbackStartup()
				return nil, cancelledError(err)
			}
			conn := src.Connection
			if conn == nil {
				c, cErr := src.Connector.Connect(ctx, src)
				if cErr != nil {
					rollbackStartup()
					return nil, cErr
				}
				conn = c
				openedByUsConns = append(openedByUsConns, conn)
			}
			managedMCPConns = append(managedMCPConns, conn)

			converted, convErr := definitions.ConvertMCPConnectionTools(src, conn)
			if convErr != nil {
				rollbackStartup()
				return nil, convErr
			}
			for _, td := range converted {
				if _, dup := seenMCPNames[td.Name]; dup {
					rollbackStartup()
					return nil, errors.NewService("tool-name-conflict", 409, "", map[string]any{
						"tool":          td.Name,
						"existingGroup": definitions.DefaultToolGroup,
						"incomingGroup": definitions.DefaultToolGroup,
					})
				}
				seenMCPNames[td.Name] = struct{}{}
				startupMCPTools = append(startupMCPTools, td)
			}
		}

		built, buildErr := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
			Generation:            1,
			Providers:             opts.Providers,
			Profiles:              opts.Profiles,
			DefaultProfileID:      opts.DefaultProfileID,
			StartupMCPTools:       startupMCPTools,
			RegisteredTools:       opts.RegisteredTools,
			ToolGroups:            opts.ToolGroups,
			Skills:                previewSkills,
			WorkspaceInstructions: cloneStringPtr(opts.WorkspaceInstructions),
		})
		if buildErr != nil {
			rollbackStartup()
			return nil, buildErr
		}
		currentSurface = built
	}

	proto := opts.Protocol
	if proto == nil {
		proto = llm.NewDefaultProtocol()
	}

	resolvedStorageCopy := storage.StorageOptions{
		LockScope:   layout.LockScope,
		LockFile:    layout.LockFile,
		Layout:      layout.Layout,
		SessionsDir: storage.StringPtr(layout.SessionsDir),
		JournalFile: layout.JournalFile,
	}

	srv := &AgentServer{
		layout:               layout,
		storageOpts:          resolvedStorageCopy,
		bindingFallback:      bindingFallback,
		modelErrorPolicy:     modelErrorPolicy,
		watchDefaults:        watchDefaults,
		skillLoader:          opts.SkillLoader,
		inFlightTools:        surface.NewInFlightToolTracker(),
		resolveCredential:    opts.ResolveCredential,
		resolveSpawn:         opts.ResolveSpawn,
		protocol:             proto,
		onInteraction:        opts.OnInteraction,
		updateSem:            make(chan struct{}, 1),
		surfaceGate:          NewSurfaceReadWriteGate(),
		lc:                   newServerLifecycle(),
		lifecycleBroadcaster: scheduler.NewBroadcaster(),
		surface:              currentSurface,
		mcpConnections:       managedMCPConns,
		volumeLock:           volumeLock,
	}

	// Atomically 1-to-1 bind SkillLoader while holding updateSem so any concurrent watcher
	// reload waits until generation 1 reflects the exact bind-time snapshot (zero TOCTOU).
	if opts.SkillLoader != nil {
		srv.updateSem <- struct{}{}
		sink := &serverSkillSink{server: srv}
		bindSkills, bindErr := opts.SkillLoader.Bind(sink)
		if bindErr != nil {
			<-srv.updateSem
			rollbackStartup()
			return nil, bindErr
		}
		boundSurface, buildErr := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
			Generation:            1,
			Providers:             opts.Providers,
			Profiles:              opts.Profiles,
			DefaultProfileID:      opts.DefaultProfileID,
			StartupMCPTools:       startupMCPTools,
			RegisteredTools:       opts.RegisteredTools,
			ToolGroups:            opts.ToolGroups,
			Skills:                bindSkills,
			WorkspaceInstructions: cloneStringPtr(opts.WorkspaceInstructions),
		})
		if buildErr != nil {
			opts.SkillLoader.Unbind()
			<-srv.updateSem
			rollbackStartup()
			return nil, buildErr
		}
		srv.surfaceMu.Lock()
		srv.surface = boundSurface
		srv.surfaceMu.Unlock()
		<-srv.updateSem
	}

	return srv, nil
}

func (s *AgentServer) surfaceSnapshot() *surface.HostSurfaceSnapshot {
	s.surfaceMu.RLock()
	snap := s.surface
	s.surfaceMu.RUnlock()
	return snap
}

func (s *AgentServer) openJournalAndBuildSession(
	sessionID string,
	paths storage.SessionPaths,
	cancelFlag *atomic.Bool,
	isColdOpen bool,
) (*session.Session, *atomic.Bool, error) {
	j, err := storage.OpenJournal(paths.JournalPath, storage.JournalOpenOptions{
		SessionID:    sessionID,
		ArtifactsDir: paths.ArtifactsDir,
		IndexDir:     paths.IndexDir,
		CancelFlag:   cancelFlag,
	})
	if err != nil {
		if errors.IsCode(err, "operation-cancelled") {
			return nil, nil, cancelledError(context.Canceled)
		}
		return nil, nil, err
	}

	meta, ok := j.WorkingSet()[records.SessionMetaKey].(map[string]any)
	if !ok || meta == nil {
		_ = j.CloseWithoutPublish()
		return nil, nil, errors.NewService("corrupt-session", 503, "", nil)
	}
	if persistedSID, _ := meta["sessionId"].(string); persistedSID != sessionID {
		_ = j.CloseWithoutPublish()
		return nil, nil, errors.NewService("session-not-found", 404, "", map[string]any{
			"sessionId": sessionID,
		})
	}
	if err := records.ValidateSessionSchemaVersion(meta); err != nil {
		_ = j.CloseWithoutPublish()
		return nil, nil, err
	}

	hub := observation.NewWatchHub()
	snap := s.surfaceSnapshot()
	core, err := host.NewSessionCore(host.SessionCoreConfig{
		SessionID:         sessionID,
		DataDir:           s.layout.DataDir,
		ArtifactsDir:      paths.ArtifactsDir,
		Journal:           j,
		Surface:           snap,
		BindingFallback:   s.bindingFallback,
		ModelErrorPolicy:  s.modelErrorPolicy,
		Protocol:          s.protocol,
		ResolveCredential: s.resolveCredential,
		ResolveSpawn:      s.resolveSpawn,
		InFlightTools:     s.inFlightTools,
		WatchSink:         hub,
		IsColdOpen:        isColdOpen,
	})
	if err != nil {
		_ = j.CloseWithoutPublish()
		return nil, nil, err
	}

	registered, onClosing, onClosed := s.makeSessionHooks(sessionID)
	sess, err := session.NewSession(session.SessionConfig{
		Core:          core,
		WatchHub:      hub,
		WatchDefaults: s.watchDefaults,
		OnInteraction: s.onInteraction,
		OnClosing:     onClosing,
		OnClosed:      onClosed,
	})
	if err != nil {
		_ = j.CloseWithoutPublish()
		return nil, nil, err
	}
	return sess, registered, nil
}

// CreateSession creates a new Schema v7 durable Session initialized atomically with `session:meta`,
// v7 `binding`, root `"main"` conversation (`stagedEvents: []`, `rootConversationId: "main"`),
// optional initial `TaskBoard`, and the initial `conversation-start` safePoint.
func (s *AgentServer) CreateSession(ctx context.Context, opts CreateSessionOptions) (*session.Session, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, cancelledError(err)
	}
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}

	sid := cmp.Or(opts.SessionID, util.NewUUID())
	paths, err := s.layout.SessionPathsFor(sid)
	if err != nil {
		return nil, err
	}

	cleanMeta, err := validateSessionMetadata(opts.Metadata)
	if err != nil {
		return nil, err
	}
	if opts.MaxSessionTokens.State() == definitions.OverrideSet {
		v, _ := opts.MaxSessionTokens.Value()
		if v < 1 || v > util.MaxSafeInt {
			return nil, errors.NewService("invalid-limits", 400, "", map[string]any{
				"field": "maxSessionTokens",
			})
		}
	}

	// Acquire surfaceGate read slot + per-session exclusivity without ever holding surfaceGate across waits.
	var releaseGate func()
	for {
		rel, gErr := s.surfaceGate.AcquireRead(ctx)
		if gErr != nil {
			return nil, gErr
		}
		waitCh := s.lifecycleBroadcaster.WaitChan()
		s.lifecycleMu.Lock()
		if s.lc.closed {
			s.lifecycleMu.Unlock()
			rel()
			return nil, errors.NewService("server-closed", 503, "", nil)
		}
		if _, closing := s.lc.closing[sid]; closing {
			s.lifecycleMu.Unlock()
			rel()
			return nil, s.transitioningError(sid)
		}
		_, hasExclusive := s.lc.exclusiveOps[sid]
		_, hasOpening := s.lc.opening[sid]
		if hasExclusive || hasOpening {
			s.lifecycleMu.Unlock()
			rel()
			select {
			case <-waitCh:
				continue
			case <-ctx.Done():
				return nil, cancelledError(ctx.Err())
			}
		}
		if _, exists := s.lc.openSessions[sid]; exists {
			s.lifecycleMu.Unlock()
			rel()
			return nil, errors.NewService("session-already-exists", 409, "", map[string]any{
				"sessionId": sid,
			})
		}
		s.lc.activeOps++
		s.lc.openingSessions++
		s.lc.exclusiveOps[sid] = struct{}{}
		s.lifecycleMu.Unlock()
		releaseGate = rel
		break
	}

	defer func() {
		s.lifecycleMu.Lock()
		delete(s.lc.exclusiveOps, sid)
		s.lc.openingSessions--
		s.lc.activeOps--
		s.lifecycleMu.Unlock()
		s.lifecycleBroadcaster.Broadcast()
		releaseGate()
	}()

	if pathExists(paths.JournalPath) {
		return nil, errors.NewService("session-already-exists", 409, "", map[string]any{
			"sessionId": sid,
		})
	}

	snap := s.surfaceSnapshot()
	profileID := cmp.Or(opts.ProfileID, snap.DefaultProfileID)
	profile, ok := snap.ProfileMap[profileID]
	if !ok || profile == nil {
		return nil, errors.NewService("profile-not-found", 404, "", map[string]any{
			"profileId": profileID,
		})
	}
	if profile.Retention == definitions.RetentionEphemeral {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{
			"field":  "profile",
			"reason": "root-must-be-persistent",
		})
	}
	if profile.TaskBoard == nil && len(opts.InitialTasks) > 0 {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{
			"field":  "initialTasks",
			"reason": "task-board-disabled",
		})
	}
	if opts.InstructionPreset != "" {
		if _, hasPreset := profile.InstructionPresets[opts.InstructionPreset]; !hasPreset {
			return nil, errors.NewService("invalid-instruction-preset", 400, "", map[string]any{
				"profileId": profileID,
				"preset":    opts.InstructionPreset,
			})
		}
	}

	resolvedBinding, err := rtcontext.ResolveInitialBinding(snap, profile, rtcontext.InitialBindingInput{
		Model:           opts.Model,
		HasModel:        opts.HasModel,
		Effort:          opts.Effort,
		MaxOutputTokens: opts.MaxOutputTokens,
	})
	if err != nil {
		return nil, err
	}

	stamp := util.NowISO()
	var initialBoard *records.TaskBoardRecord
	if profile.TaskBoard != nil {
		maxItems := definitions.DefaultTaskBoardMaxItems
		if profile.TaskBoard.MaxItems != nil {
			maxItems = *profile.TaskBoard.MaxItems
		}
		initialBoard, err = taskboard.BuildInitialTaskBoard(
			records.RootConversationID,
			opts.InitialTasks,
			maxItems,
			1,
			stamp,
		)
		if err != nil {
			return nil, err
		}
	}

	allowedLive := surface.EffectiveAllowedSkillIDs(profile, snap.SkillMap)
	var resolvedSkills []string
	if opts.HasSkills || opts.Skills != nil {
		resolvedSkills, err = surface.ValidateExplicitSkillIDs(opts.Skills, snap.SkillMap, allowedLive)
		if err != nil {
			return nil, err
		}
	} else {
		resolvedSkills = surface.EffectiveDefaultSkillIDs(profile, snap.SkillMap)
	}
	if resolvedSkills == nil {
		resolvedSkills = []string{}
	}

	var (
		acquiredLock *storage.VolumeLock
		dirCreated   bool
	)
	if s.layout.LockScope == storage.LockScopeSession {
		lk, created, lkErr := acquireNewSessionLock(paths)
		if lkErr != nil {
			return nil, lkErr
		}
		acquiredLock = lk
		dirCreated = created
	} else {
		dirCreated = paths.SessionDir != "" && !pathExists(paths.SessionDir)
	}

	cleanupOnErr := func(j *storage.Journal, sess *session.Session) {
		if sess != nil {
			_ = sess.CloseUnregisteredSync()
		} else if j != nil {
			_ = j.CloseWithoutPublish()
		}
		_ = storage.LockedCleanupSessionPaths(s.layout.SessionsRoot, paths, acquiredLock, dirCreated)
		acquiredLock = nil
	}

	j, err := storage.OpenJournal(paths.JournalPath, storage.JournalOpenOptions{
		SessionID:    sid,
		ArtifactsDir: paths.ArtifactsDir,
		IndexDir:     paths.IndexDir,
	})
	if err != nil {
		cleanupOnErr(nil, nil)
		return nil, err
	}

	initModels := []string{profile.Models.Default}
	if resolvedBinding.Model != profile.Models.Default {
		initModels = append(initModels, resolvedBinding.Model)
	}
	implInfo, err := surface.ComputeImplementationHash(snap, surface.ActiveBranchSeeds{
		RootProfileID:  profileID,
		SeedProfileIDs: []string{profileID},
		BoundModelKeys: initModels,
	})
	if err != nil {
		cleanupOnErr(j, nil)
		return nil, err
	}

	metaRec := map[string]any{
		"schemaVersion":            records.SessionSchemaVersion,
		"sessionId":                sid,
		"rootProfileId":            profileID,
		"rootConversationId":       records.RootConversationID,
		"foregroundConversationId": records.RootConversationID,
		"createdAt":                stamp,
		"updatedAt":                stamp,
	}
	if len(cleanMeta) > 0 {
		metaRec["metadata"] = cloneJSONMap(cleanMeta)
	}
	switch opts.MaxSessionTokens.State() {
	case definitions.OverrideSet:
		v, _ := opts.MaxSessionTokens.Value()
		metaRec["maxSessionTokens"] = v
		metaRec["limitOverrides"] = map[string]any{"maxSessionTokens": v}
	case definitions.OverrideClear:
		metaRec["maxSessionTokens"] = nil
		metaRec["limitOverrides"] = map[string]any{"maxSessionTokens": nil}
	}

	allowAsk := profile.HumanInteraction != nil && profile.HumanInteraction.AllowAskUser
	activeBinding := map[string]any{
		"model":        resolvedBinding.Model,
		"allowAskUser": allowAsk,
		"loadedSkills": resolvedSkills,
	}
	if opts.InstructionPreset != "" {
		activeBinding["instructionPreset"] = opts.InstructionPreset
	}
	if resolvedBinding.Effort != nil {
		activeBinding["effort"] = *resolvedBinding.Effort
	} else if opts.Effort.State() == definitions.OverrideClear ||
		(opts.Effort.State() == definitions.OverrideUnspecified && profile.Models.DefaultEffort != "") {
		activeBinding["effort"] = nil
	}
	if resolvedBinding.MaxOutputTokens != nil {
		activeBinding["maxOutputTokens"] = *resolvedBinding.MaxOutputTokens
	}
	if profile.Limits.TurnDurationMS != nil {
		activeBinding["turnDurationMs"] = *profile.Limits.TurnDurationMS
	}

	effSurface := surface.SingleEffectiveSurface(snap)
	var toolPool map[string]any
	if profile.EffectiveToolPool().Mode == definitions.ToolPoolLocked {
		capTools := surface.ChildCapTools(profile, effSurface)
		if capTools == nil {
			capTools = []string{}
		}
		toolPool = map[string]any{
			"mode":  string(definitions.ToolPoolLocked),
			"tools": capTools,
		}
	} else {
		toolPool = map[string]any{
			"mode": string(definitions.ToolPoolDynamic),
		}
	}

	var ownMaxDepth uint64
	if profile.Delegation != nil && profile.Delegation.MaxDepth > 0 {
		ownMaxDepth = uint64(profile.Delegation.MaxDepth)
	}
	initialBranchID := util.NewUUID()
	rootConv := map[string]any{
		"conversationId":  records.RootConversationID,
		"parentId":        nil,
		"depth":           uint64(0),
		"remainingDepth":  ownMaxDepth,
		"maxDepthCeiling": ownMaxDepth,
		"profileKey":      profileID,
		"createdBy":       map[string]any{"kind": "host"},
		"retention":       string(cmp.Or(profile.Retention, definitions.RetentionPersistent)),
		"lifecycle":       string(records.LifecycleIdle),
		"activeTurnId":    nil,
		"activeBranchId":  initialBranchID,
		"toolPool":        toolPool,
		"activeBinding":   activeBinding,
		"stagedEvents":    []any{},
		"messageCount":    uint64(0),
		"createdAt":       stamp,
		"updatedAt":       stamp,
	}
	if len(cleanMeta) > 0 {
		rootConv["metadata"] = cloneJSONMap(cleanMeta)
	}

	initChanges := []storage.Change{
		{ID: records.SessionMetaKey, Value: metaRec},
		{
			ID: records.BindingKey,
			Value: records.BindingRecord{
				BoundHash:     implInfo.Hash,
				AvailableHash: implInfo.Hash,
				BoundAt:       stamp,
			},
		},
		{ID: records.ConversationKey(records.RootConversationID), Value: rootConv},
	}
	if initialBoard != nil {
		initChanges = append(initChanges, taskboard.BoardChange(initialBoard))
	}

	hub := observation.NewWatchHub()
	core, err := host.NewSessionCore(host.SessionCoreConfig{
		SessionID:         sid,
		DataDir:           s.layout.DataDir,
		ArtifactsDir:      paths.ArtifactsDir,
		Journal:           j,
		Surface:           snap,
		BindingFallback:   s.bindingFallback,
		ModelErrorPolicy:  s.modelErrorPolicy,
		Protocol:          s.protocol,
		ResolveCredential: s.resolveCredential,
		ResolveSpawn:      s.resolveSpawn,
		InFlightTools:     s.inFlightTools,
		WatchSink:         nil, // install WatchHub after initial bootstrap commit
		IsColdOpen:        false,
	})
	if err != nil {
		cleanupOnErr(j, nil)
		return nil, err
	}

	commitErr := core.WithState(ctx, func(st *host.SessionState) error {
		if _, cErr := core.CommitWithTimelineLocked(st, initChanges, host.CommitOptions{
			EmitSafePoint:   true,
			PointReason:     records.PointKindConversationStart,
			InitialBranchID: initialBranchID,
			SkipBindingSync: true,
		}); cErr != nil {
			return cErr
		}
		core.SetWatchSinkLocked(st, hub)
		_, rErr := core.RefreshImplementationInfoLocked(st)
		return rErr
	})
	if commitErr != nil {
		cleanupOnErr(j, nil)
		return nil, commitErr
	}

	registered, onClosing, onClosed := s.makeSessionHooks(sid)
	sess, err := session.NewSession(session.SessionConfig{
		Core:          core,
		WatchHub:      hub,
		WatchDefaults: s.watchDefaults,
		OnInteraction: s.onInteraction,
		OnClosing:     onClosing,
		OnClosed:      onClosed,
	})
	if err != nil {
		cleanupOnErr(j, nil)
		return nil, err
	}

	ident, idErr := storage.ComputeFileIdentity(paths.JournalPath)
	hasIdent := idErr == nil

	s.lifecycleMu.Lock()
	regErr := s.registerOpenedSessionLocked(sid, sess, registered, acquiredLock, ident, hasIdent)
	s.lifecycleMu.Unlock()
	if regErr != nil {
		cleanupOnErr(nil, sess)
		return nil, regErr
	}
	acquiredLock = nil
	return sess, nil
}

// OpenSession opens an existing Schema v7 session from disk (or converges onto an already-open
// or concurrently-opening session). Strictly cancel-safe: cancelling the last waiter atomically
// closes unregistered handles and releases the session lock before returning `499 cancelled`.
// Cold-open evaluates `bindingFallback(PhaseOpen)` read-only so invalid fallback callbacks mark
// `compatible = false` + `coldOpenDrifted = true` rather than failing open.
func (s *AgentServer) OpenSession(ctx context.Context, sessionID string, _ OpenSessionOptions) (*session.Session, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, cancelledError(err)
	}
	paths, err := s.layout.SessionPathsFor(sessionID)
	if err != nil {
		return nil, err
	}

	followerRetried := false
	for {
		if err := ctx.Err(); err != nil {
			return nil, cancelledError(err)
		}

		// Fast path: check already-open or in-flight opening BEFORE acquiring surfaceGate.
		s.lifecycleMu.Lock()
		if s.lc.closed {
			s.lifecycleMu.Unlock()
			return nil, errors.NewService("server-closed", 503, "", nil)
		}
		if _, closing := s.lc.closing[sessionID]; closing {
			s.lifecycleMu.Unlock()
			return nil, s.transitioningError(sessionID)
		}
		if existing := s.lc.openSessions[sessionID]; existing != nil {
			s.lifecycleMu.Unlock()
			return existing, nil
		}
		if inFlight := s.lc.opening[sessionID]; inFlight != nil {
			if inFlight.aborted {
				cleanupDone := inFlight.cleanupDone
				s.lifecycleMu.Unlock()
				select {
				case <-cleanupDone:
					continue
				case <-ctx.Done():
					return nil, cancelledError(ctx.Err())
				}
			}
			inFlight.waiters++
			s.lifecycleMu.Unlock()

			sess, waitErr, selfCancelled := s.awaitOpeningEntry(ctx, inFlight)
			if waitErr == nil {
				return sess, nil
			}
			if !selfCancelled && errors.IsCode(waitErr, "cancelled") && !followerRetried && !s.IsClosed() && ctx.Err() == nil {
				followerRetried = true
				select {
				case <-inFlight.cleanupDone:
					continue
				case <-ctx.Done():
					return nil, cancelledError(ctx.Err())
				}
			}
			return nil, waitErr
		}
		s.lifecycleMu.Unlock()

		// Acquire surfaceGate read slot before creating a new opening entry.
		releaseGate, gErr := s.surfaceGate.AcquireRead(ctx)
		if gErr != nil {
			return nil, gErr
		}

		waitCh := s.lifecycleBroadcaster.WaitChan()
		s.lifecycleMu.Lock()
		if s.lc.closed {
			s.lifecycleMu.Unlock()
			releaseGate()
			return nil, errors.NewService("server-closed", 503, "", nil)
		}
		if _, closing := s.lc.closing[sessionID]; closing {
			s.lifecycleMu.Unlock()
			releaseGate()
			return nil, s.transitioningError(sessionID)
		}
		if existing := s.lc.openSessions[sessionID]; existing != nil {
			s.lifecycleMu.Unlock()
			releaseGate()
			return existing, nil
		}
		if inFlight := s.lc.opening[sessionID]; inFlight != nil {
			if inFlight.aborted {
				cleanupDone := inFlight.cleanupDone
				s.lifecycleMu.Unlock()
				releaseGate()
				select {
				case <-cleanupDone:
					continue
				case <-ctx.Done():
					return nil, cancelledError(ctx.Err())
				}
			}
			inFlight.waiters++
			s.lifecycleMu.Unlock()
			releaseGate()

			sess, waitErr, selfCancelled := s.awaitOpeningEntry(ctx, inFlight)
			if waitErr == nil {
				return sess, nil
			}
			if !selfCancelled && errors.IsCode(waitErr, "cancelled") && !followerRetried && !s.IsClosed() && ctx.Err() == nil {
				followerRetried = true
				select {
				case <-inFlight.cleanupDone:
					continue
				case <-ctx.Done():
					return nil, cancelledError(ctx.Err())
				}
			}
			return nil, waitErr
		}
		if _, hasExclusive := s.lc.exclusiveOps[sessionID]; hasExclusive {
			// Never hold surfaceGate across a lifecycleBroadcaster wait!
			s.lifecycleMu.Unlock()
			releaseGate()
			select {
			case <-waitCh:
				continue
			case <-ctx.Done():
				return nil, cancelledError(ctx.Err())
			}
		}

		// Become the single opening leader for sessionID.
		entry := &openingSessionEntry{
			waiters:     1,
			done:        make(chan struct{}),
			cleanupDone: make(chan struct{}),
		}
		s.lc.activeOps++
		s.lc.openingSessions++
		s.lc.exclusiveOps[sessionID] = struct{}{}
		s.lc.opening[sessionID] = entry
		s.lifecycleMu.Unlock()

		go s.runOpenSessionWorker(sessionID, paths, releaseGate, entry)

		sess, waitErr, _ := s.awaitOpeningEntry(ctx, entry)
		return sess, waitErr
	}
}

func (s *AgentServer) awaitOpeningEntry(ctx context.Context, entry *openingSessionEntry) (*session.Session, error, bool) {
	select {
	case <-entry.done:
		// Wait for worker defer to release surfaceGate and finish exit (microseconds, zero I/O).
		<-entry.cleanupDone
		return entry.session, entry.err, false
	case <-ctx.Done():
		s.lifecycleMu.Lock()
		if entry.published {
			sess := entry.session
			s.lifecycleMu.Unlock()
			<-entry.cleanupDone
			return sess, nil, false
		}
		entry.waiters--
		lastWaiter := entry.waiters <= 0
		if lastWaiter {
			entry.aborted = true
			entry.cancelFlag.Store(true)
		}
		s.lifecycleMu.Unlock()
		if lastWaiter {
			// Guarantee atomic lock & handle release BEFORE returning `499 cancelled`.
			<-entry.cleanupDone
		}
		return nil, cancelledError(ctx.Err()), true
	}
}

func (s *AgentServer) runOpenSessionWorker(
	sessionID string,
	paths storage.SessionPaths,
	releaseGate func(),
	entry *openingSessionEntry,
) {
	var (
		acquiredLock *storage.VolumeLock
		sess         *session.Session
		openErr      error
		published    bool
	)

	defer func() {
		if !published {
			if sess != nil {
				_ = sess.CloseUnregisteredSync()
			}
			if acquiredLock != nil {
				_ = acquiredLock.Release()
			}
			if openErr == nil {
				openErr = cancelledError(context.Canceled)
			}
			s.lifecycleMu.Lock()
			entry.err = openErr
			if s.lc.opening[sessionID] == entry {
				delete(s.lc.opening, sessionID)
			}
			delete(s.lc.exclusiveOps, sessionID)
			s.lc.openingSessions--
			s.lc.activeOps--
			close(entry.done)
			s.lifecycleMu.Unlock()
		}
		releaseGate()
		s.lifecycleBroadcaster.Broadcast()
		close(entry.cleanupDone)
	}()

	checkCancelled := func() error {
		if entry.cancelFlag.Load() {
			return cancelledError(context.Canceled)
		}
		return nil
	}

	if err := checkCancelled(); err != nil {
		openErr = err
		return
	}
	if !isRegularFile(paths.JournalPath) {
		openErr = errors.NewService("session-not-found", 404, "", map[string]any{
			"sessionId": sessionID,
		})
		return
	}

	// Case-insensitive FS alias check (stat outside lifecycleMu, brief lock for map lookup).
	if ident, idErr := storage.ComputeFileIdentity(paths.JournalPath); idErr == nil {
		s.lifecycleMu.Lock()
		if owner, ok := s.lc.openByIdentity[ident]; ok && owner != sessionID {
			s.lifecycleMu.Unlock()
			openErr = errors.NewService("session-already-open", 409, "", map[string]any{
				"constraint": "storage-owner",
				"sessionId":  sessionID,
			})
			return
		}
		if _, deleting := s.lc.deletingByIdentity[ident]; deleting {
			s.lifecycleMu.Unlock()
			openErr = errors.NewService("session-busy", 409, "", map[string]any{
				"sessionId": sessionID,
			})
			return
		}
		s.lifecycleMu.Unlock()
	}

	if err := checkCancelled(); err != nil {
		openErr = err
		return
	}
	if s.layout.LockScope == storage.LockScopeSession {
		lk, lkErr := acquireExistingSessionLock(paths)
		if lkErr != nil {
			openErr = lkErr
			return
		}
		acquiredLock = lk
	}

	if err := checkCancelled(); err != nil {
		openErr = err
		return
	}
	if err := storage.VerifyReadOnlyMetaFromPath(paths.JournalPath, sessionID); err != nil {
		openErr = err
		return
	}
	if err := checkCancelled(); err != nil {
		openErr = err
		return
	}

	builtSess, registered, buildErr := s.openJournalAndBuildSession(sessionID, paths, &entry.cancelFlag, true)
	if buildErr != nil {
		openErr = buildErr
		return
	}
	sess = builtSess

	if err := checkCancelled(); err != nil {
		openErr = err
		return
	}

	journalIdent, idErr := storage.ComputeFileIdentity(paths.JournalPath)
	hasIdent := idErr == nil

	s.lifecycleMu.Lock()
	if entry.cancelFlag.Load() || entry.aborted || entry.waiters <= 0 {
		s.lifecycleMu.Unlock()
		openErr = cancelledError(context.Canceled)
		return
	}
	if regErr := s.registerOpenedSessionLocked(sessionID, sess, registered, acquiredLock, journalIdent, hasIdent); regErr != nil {
		s.lifecycleMu.Unlock()
		openErr = regErr
		return
	}

	// Ownership of sess & acquiredLock is now cleanly transferred to AgentServer.
	entry.published = true
	entry.session = sess
	entry.err = nil
	sess = nil
	acquiredLock = nil
	published = true
	if s.lc.opening[sessionID] == entry {
		delete(s.lc.opening, sessionID)
	}
	delete(s.lc.exclusiveOps, sessionID)
	s.lc.openingSessions--
	s.lc.activeOps--
	close(entry.done)
	s.lifecycleMu.Unlock()
}

// ForkSession creates an independent single-branch clone of a quiescent session or any historical
// safePoint (`opts.PointID`). Zero disk I/O occurs under `lifecycleMu` or `SessionCore.mu`,
// `forkReaders[sourceSessionID]` is registered synchronously BEFORE acquiring `surfaceGate(read)`
// so concurrent `DeleteSession(sourceSessionID)` always waits, and online/cold fork phase
// fidelity (`PhaseExecution` vs `PhaseOpen`) is preserved strictly.
func (s *AgentServer) ForkSession(
	ctx context.Context,
	sourceSessionID string,
	opts ForkSessionOptions,
) (*session.Session, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, cancelledError(err)
	}
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}

	sourcePaths, err := s.layout.SessionPathsFor(sourceSessionID)
	if err != nil {
		return nil, err
	}
	if opts.HasPointID && strings.TrimSpace(opts.PointID) == "" {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "pointId"})
	}
	pointID := strings.TrimSpace(opts.PointID)

	newSID := cmp.Or(opts.NewSessionID, util.NewUUID())
	destPaths, err := s.layout.SessionPathsFor(newSID)
	if err != nil {
		return nil, err
	}

	var cleanMetaPtr *map[string]any
	if opts.Metadata != nil {
		cleaned, mErr := validateSessionMetadata(*opts.Metadata)
		if mErr != nil {
			return nil, mErr
		}
		if cleaned == nil {
			cleaned = map[string]any{}
		}
		cleanMetaPtr = &cleaned
	}

	// Register forkReaders[sourceSessionID] synchronously BEFORE acquiring surfaceGate read lock
	// so any concurrent DeleteSession(sourceSessionID) waits until forkReaders reaches 0.
	s.lifecycleMu.Lock()
	if s.lc.closed {
		s.lifecycleMu.Unlock()
		return nil, errors.NewService("server-closed", 503, "", nil)
	}
	s.lc.activeOps++
	s.lc.forkReaders[sourceSessionID]++
	s.lifecycleMu.Unlock()

	forkReaderHeld := true
	holdsSourceExclusive := false
	hasDestExclusive := false
	var releaseGate func()

	releaseForkReader := func() {
		if !forkReaderHeld && !holdsSourceExclusive {
			return
		}
		s.lifecycleMu.Lock()
		if forkReaderHeld {
			if n := s.lc.forkReaders[sourceSessionID]; n <= 1 {
				delete(s.lc.forkReaders, sourceSessionID)
			} else {
				s.lc.forkReaders[sourceSessionID] = n - 1
			}
			forkReaderHeld = false
		}
		if holdsSourceExclusive {
			delete(s.lc.exclusiveOps, sourceSessionID)
			holdsSourceExclusive = false
		}
		s.lifecycleMu.Unlock()
		s.lifecycleBroadcaster.Broadcast()
	}

	defer func() {
		releaseForkReader()
		s.lifecycleMu.Lock()
		if hasDestExclusive {
			delete(s.lc.exclusiveOps, newSID)
			s.lc.openingSessions--
		}
		s.lc.activeOps--
		s.lifecycleMu.Unlock()
		s.lifecycleBroadcaster.Broadcast()
		if releaseGate != nil {
			releaseGate()
		}
	}()

	var existingSource *session.Session
	for {
		rel, gErr := s.surfaceGate.AcquireRead(ctx)
		if gErr != nil {
			return nil, gErr
		}

		waitCh := s.lifecycleBroadcaster.WaitChan()
		s.lifecycleMu.Lock()
		if s.lc.closed {
			s.lifecycleMu.Unlock()
			rel()
			return nil, errors.NewService("server-closed", 503, "", nil)
		}
		if pointID == "" {
			if _, closing := s.lc.closing[sourceSessionID]; closing {
				s.lifecycleMu.Unlock()
				rel()
				return nil, s.transitioningError(sourceSessionID)
			}
		}
		if _, closing := s.lc.closing[newSID]; closing {
			s.lifecycleMu.Unlock()
			rel()
			return nil, s.transitioningError(newSID)
		}

		srcSess := s.lc.openSessions[sourceSessionID]
		if srcSess != nil && (newSID == sourceSessionID || s.lc.openSessions[newSID] != nil) {
			s.lifecycleMu.Unlock()
			rel()
			return nil, errors.NewService("session-already-exists", 409, "", map[string]any{
				"sessionId": newSID,
			})
		}

		_, destBusy := s.lc.exclusiveOps[newSID]
		_, destOpening := s.lc.opening[newSID]
		_, srcBusy := s.lc.exclusiveOps[sourceSessionID]
		_, srcOpening := s.lc.opening[sourceSessionID]
		if destBusy || destOpening || srcBusy || srcOpening {
			s.lifecycleMu.Unlock()
			rel()
			select {
			case <-waitCh:
				continue
			case <-ctx.Done():
				return nil, cancelledError(ctx.Err())
			}
		}

		s.lc.openingSessions++
		s.lc.exclusiveOps[newSID] = struct{}{}
		hasDestExclusive = true
		if pointID == "" && srcSess == nil && sourceSessionID != newSID {
			s.lc.exclusiveOps[sourceSessionID] = struct{}{}
			holdsSourceExclusive = true
		}
		existingSource = srcSess
		s.lifecycleMu.Unlock()
		releaseGate = rel
		break
	}

	surfaceForFork := s.surfaceSnapshot()

	srcCompatAndCoverage := func(
		ws map[string]any,
		phase surface.BindingFallbackPhase,
	) (bool, map[string]struct{}, map[string]struct{}) {
		var rootPID string
		if meta, ok := ws[records.SessionMetaKey].(map[string]any); ok && meta != nil {
			rootPID, _ = meta["rootProfileId"].(string)
		}
		integrity := surface.CheckActiveBranchReferentialIntegrity(
			ws,
			surfaceForFork,
			s.bindingFallback,
			sourceSessionID,
			phase,
		)
		seeds := surface.ExtractActiveBranchSeeds(ws, rootPID, integrity.EffectiveModels)
		info, hErr := surface.ComputeImplementationHash(surfaceForFork, seeds)
		if hErr != nil {
			return false, nil, nil
		}
		boundHash := info.Hash
		if bObj, ok := ws[records.BindingKey].(map[string]any); ok && bObj != nil {
			if bh, ok := bObj["boundHash"].(string); ok && bh != "" {
				boundHash = bh
			}
		}
		coveredSeeds := make(map[string]struct{}, len(seeds.SeedProfileIDs)+1)
		for _, pid := range seeds.SeedProfileIDs {
			coveredSeeds[pid] = struct{}{}
		}
		if rootPID != "" {
			coveredSeeds[rootPID] = struct{}{}
		}
		coveredModels := make(map[string]struct{}, len(seeds.BoundModelKeys)+len(coveredSeeds))
		for _, m := range seeds.BoundModelKeys {
			coveredModels[m] = struct{}{}
		}
		for pid := range coveredSeeds {
			if prof, ok := surfaceForFork.ProfileMap[pid]; ok && prof != nil && prof.Models.Default != "" {
				coveredModels[prof.Models.Default] = struct{}{}
			}
		}
		return boundHash == info.Hash && integrity.IsOK(), coveredSeeds, coveredModels
	}

	var (
		sourceLock     *storage.VolumeLock
		cut            *storage.ForkCutInfo
		rawBytes       []byte
		forkPhase      surface.BindingFallbackPhase
		destIsColdOpen bool
	)
	defer func() {
		if sourceLock != nil {
			_ = sourceLock.Release()
		}
	}()

	if existingSource != nil {
		if pathExists(destPaths.JournalPath) {
			return nil, errors.NewService("session-already-exists", 409, "", map[string]any{
				"sessionId": newSID,
			})
		}

		var snapshotOffset uint64
		stateErr := existingSource.Core().WithState(ctx, func(st *host.SessionState) error {
			// ZERO disk I/O inside WithState: resolve cut + snapshot offset purely from workingSet.
			liveBusy := existingSource.IsInMemoryBusyLocked(st) || st.HasAnyClosingConversations()
			ws := st.Journal.WorkingSet()
			srcColdDrifted := st.ColdOpenDrifted
			phase := surface.PhaseExecution
			if srcColdDrifted {
				phase = surface.PhaseOpen
			}
			srcOK, srcSeeds, srcModels := srcCompatAndCoverage(ws, phase)
			c, cErr := storage.ResolveForkCut(
				sourceSessionID,
				pointID,
				ws,
				st.Journal.IsPointReady(),
				st.Journal.Seq(),
				liveBusy,
				srcOK,
				srcSeeds,
				srcModels,
			)
			if cErr != nil {
				return cErr
			}
			off, okOff := st.Journal.RowEndOffset(c.UpperSeq)
			if !okOff {
				return errors.NewService("corrupt-session", 503, "", nil)
			}
			cut = c
			snapshotOffset = off
			forkPhase = phase
			destIsColdOpen = srcColdDrifted
			return nil
		})
		if stateErr != nil {
			if errors.IsCode(stateErr, "session-closed") {
				return nil, s.transitioningError(sourceSessionID)
			}
			return nil, stateErr
		}

		if err := ctx.Err(); err != nil {
			return nil, cancelledError(err)
		}
		f, fErr := storage.OpenReadOnlyShared(sourcePaths.JournalPath)
		if fErr != nil {
			if stderrors.Is(fErr, os.ErrNotExist) {
				return nil, errors.NewService("session-not-found", 404, "", map[string]any{
					"sessionId": sourceSessionID,
				})
			}
			return nil, errors.NewService("storage-failed", 503, "", nil).WithCause(fErr)
		}
		prefix, rErr := storage.ReadFilePrefix(f, snapshotOffset)
		_ = f.Close()
		if rErr != nil {
			return nil, errors.NewService("storage-failed", 503, "", nil).WithCause(rErr)
		}
		rawBytes = prefix
	} else {
		if !isRegularFile(sourcePaths.JournalPath) {
			return nil, errors.NewService("session-not-found", 404, "", map[string]any{
				"sessionId": sourceSessionID,
			})
		}
		if ident, idErr := storage.ComputeFileIdentity(sourcePaths.JournalPath); idErr == nil {
			s.lifecycleMu.Lock()
			if owner, ok := s.lc.openByIdentity[ident]; ok && owner != sourceSessionID {
				s.lifecycleMu.Unlock()
				return nil, errors.NewService("session-not-found", 404, "", map[string]any{
					"sessionId": sourceSessionID,
				})
			}
			if _, deleting := s.lc.deletingByIdentity[ident]; deleting {
				s.lifecycleMu.Unlock()
				return nil, errors.NewService("session-busy", 409, "", map[string]any{
					"sessionId": sourceSessionID,
				})
			}
			s.lifecycleMu.Unlock()
		}

		if s.layout.LockScope == storage.LockScopeSession && pointID == "" {
			lk, lkErr := acquireExistingSessionLock(sourcePaths)
			if lkErr != nil {
				return nil, lkErr
			}
			sourceLock = lk
		}

		srcFile, fErr := storage.OpenReadOnlyShared(sourcePaths.JournalPath)
		if fErr != nil {
			if stderrors.Is(fErr, os.ErrNotExist) {
				return nil, errors.NewService("session-not-found", 404, "", map[string]any{
					"sessionId": sourceSessionID,
				})
			}
			return nil, errors.NewService("storage-failed", 503, "", nil).WithCause(fErr)
		}
		lastNL, nlErr := findLastNewline(srcFile)
		if nlErr != nil {
			_ = srcFile.Close()
			return nil, errors.NewService("storage-failed", 503, "", nil).WithCause(nlErr)
		}
		if lastNL == 0 {
			_ = srcFile.Close()
			return nil, errors.NewService("corrupt-session", 503, "", nil)
		}
		if err := storage.VerifyReadOnlyMetaFromFile(srcFile, lastNL, sourceSessionID); err != nil {
			_ = srcFile.Close()
			return nil, err
		}

		s.lifecycleMu.Lock()
		_, destOpen := s.lc.openSessions[newSID]
		s.lifecycleMu.Unlock()
		if newSID == sourceSessionID || destOpen || pathExists(destPaths.JournalPath) {
			_ = srcFile.Close()
			return nil, errors.NewService("session-already-exists", 409, "", map[string]any{
				"sessionId": newSID,
			})
		}

		if err := ctx.Err(); err != nil {
			_ = srcFile.Close()
			return nil, cancelledError(err)
		}

		var cancelFlag atomic.Bool
		stopWatch := context.AfterFunc(ctx, func() { cancelFlag.Store(true) })
		tmpJournal, jErr := storage.OpenPinnedReadOnlyFile(
			sourcePaths.JournalPath,
			srcFile,
			lastNL,
			storage.JournalOpenOptions{
				SessionID:    sourceSessionID,
				ArtifactsDir: sourcePaths.ArtifactsDir,
				IndexDir:     sourcePaths.IndexDir,
				ReadOnly:     true,
				CancelFlag:   &cancelFlag,
			},
		)
		stopWatch()
		if jErr != nil {
			_ = srcFile.Close()
			if errors.IsCode(jErr, "operation-cancelled") {
				return nil, cancelledError(ctx.Err())
			}
			return nil, jErr
		}

		ws := tmpJournal.WorkingSet()
		meta, ok := ws[records.SessionMetaKey].(map[string]any)
		if !ok || meta == nil {
			_ = tmpJournal.CloseWithoutPublish()
			return nil, errors.NewService("corrupt-session", 503, "", nil)
		}
		if persistedSID, _ := meta["sessionId"].(string); persistedSID != sourceSessionID {
			_ = tmpJournal.CloseWithoutPublish()
			return nil, errors.NewService("session-not-found", 404, "", map[string]any{
				"sessionId": sourceSessionID,
			})
		}
		if err := records.ValidateSessionSchemaVersion(meta); err != nil {
			_ = tmpJournal.CloseWithoutPublish()
			return nil, err
		}

		srcOK, srcSeeds, srcModels := srcCompatAndCoverage(ws, surface.PhaseOpen)
		c, cErr := storage.ResolveForkCut(
			sourceSessionID,
			pointID,
			ws,
			tmpJournal.IsPointReady(),
			tmpJournal.Seq(),
			false,
			srcOK,
			srcSeeds,
			srcModels,
		)
		if cErr != nil {
			_ = tmpJournal.CloseWithoutPublish()
			return nil, cErr
		}
		snapshotOffset, okOff := tmpJournal.RowEndOffset(c.UpperSeq)
		if !okOff {
			_ = tmpJournal.CloseWithoutPublish()
			return nil, errors.NewService("corrupt-session", 503, "", nil)
		}
		if err := ctx.Err(); err != nil {
			_ = tmpJournal.CloseWithoutPublish()
			return nil, cancelledError(err)
		}

		// Positional ReadAt on the exact pinned srcFile BEFORE closing tmpJournal (zero TOCTOU).
		prefix, rErr := storage.ReadFilePrefix(srcFile, snapshotOffset)
		_ = tmpJournal.CloseWithoutPublish()
		if rErr != nil {
			return nil, errors.NewService("storage-failed", 503, "", nil).WithCause(rErr)
		}
		cut = c
		rawBytes = prefix
		forkPhase = surface.PhaseOpen
		destIsColdOpen = true
	}

	if err := ctx.Err(); err != nil {
		return nil, cancelledError(err)
	}

	payload, err := storage.RewriteForkJournal(
		rawBytes,
		cut,
		newSID,
		pointID,
		cleanMetaPtr,
		func(fRootPID string, fConvs map[string]map[string]any) map[string]any {
			seedSet := make(map[string]struct{}, len(fConvs)+1)
			modelSet := make(map[string]struct{}, len(fConvs))
			if fRootPID != "" {
				seedSet[fRootPID] = struct{}{}
			}
			for _, conv := range fConvs {
				pk, _ := conv["profileKey"].(string)
				cid, _ := conv["conversationId"].(string)
				if pk != "" {
					seedSet[pk] = struct{}{}
				}
				ab, _ := conv["activeBinding"].(map[string]any)
				if prof, ok := surfaceForFork.ProfileMap[pk]; ok && prof != nil {
					if res, fbErr := surface.ResolveBindingWithFallback(
						surfaceForFork,
						s.bindingFallback,
						forkPhase,
						newSID,
						cid,
						prof,
						ab,
					); fbErr == nil && res != nil && res.Model != "" {
						modelSet[res.Model] = struct{}{}
						continue
					}
				}
				if ab != nil {
					if m, ok := ab["model"].(string); ok && m != "" {
						modelSet[m] = struct{}{}
					}
				}
			}
			info, hErr := surface.ComputeImplementationHash(surfaceForFork, surface.ActiveBranchSeeds{
				RootProfileID:  fRootPID,
				SeedProfileIDs: slices.Sorted(maps.Keys(seedSet)),
				BoundModelKeys: slices.Sorted(maps.Keys(modelSet)),
			})
			if hErr != nil {
				return nil
			}
			return map[string]any{
				"boundHash":     info.Hash,
				"availableHash": info.Hash,
				"boundAt":       util.NowISO(),
			}
		},
	)
	if err != nil {
		return nil, err
	}

	if err := ctx.Err(); err != nil {
		return nil, cancelledError(err)
	}
	s.lifecycleMu.Lock()
	if s.lc.closed {
		s.lifecycleMu.Unlock()
		return nil, errors.NewService("server-closed", 503, "", nil)
	}
	if _, closing := s.lc.closing[newSID]; closing {
		s.lifecycleMu.Unlock()
		return nil, s.transitioningError(newSID)
	}
	_, destOpen := s.lc.openSessions[newSID]
	s.lifecycleMu.Unlock()
	if destOpen || pathExists(destPaths.JournalPath) {
		return nil, errors.NewService("session-already-exists", 409, "", map[string]any{
			"sessionId": newSID,
		})
	}

	var (
		destLock       *storage.VolumeLock
		destDirCreated bool
	)
	if s.layout.LockScope == storage.LockScopeSession {
		lk, created, lkErr := acquireNewSessionLock(destPaths)
		if lkErr != nil {
			return nil, lkErr
		}
		destLock = lk
		destDirCreated = created
	} else {
		destDirCreated = destPaths.SessionDir != "" && !pathExists(destPaths.SessionDir)
	}

	cleanupDest := func(sess *session.Session) {
		if sess != nil {
			_ = sess.CloseUnregisteredSync()
		}
		_ = storage.LockedCleanupSessionPaths(s.layout.SessionsRoot, destPaths, destLock, destDirCreated)
		destLock = nil
	}

	_, writeErr := storage.MaterializeForkFiles(
		s.layout.SessionsRoot,
		sourcePaths,
		destPaths,
		newSID,
		payload,
		func() {
			if sourceLock != nil {
				_ = sourceLock.Release()
				sourceLock = nil
			}
		},
	)
	if sourceLock != nil {
		_ = sourceLock.Release()
		sourceLock = nil
	}
	// Source prefix reads and artifact copies are done: release forkReaders pin immediately.
	releaseForkReader()

	if writeErr != nil {
		cleanupDest(nil)
		if _, isSvc := errors.AsServiceError(writeErr); isSvc {
			return nil, writeErr
		}
		if stderrors.Is(writeErr, os.ErrNotExist) {
			return nil, errors.NewService("artifact-unavailable", 503, "", nil)
		}
		return nil, errors.NewService("storage-failed", 503, "", nil).WithCause(writeErr)
	}

	if err := ctx.Err(); err != nil {
		cleanupDest(nil)
		return nil, cancelledError(err)
	}

	var openCancel atomic.Bool
	stopWatch := context.AfterFunc(ctx, func() { openCancel.Store(true) })
	destSess, registered, buildErr := s.openJournalAndBuildSession(newSID, destPaths, &openCancel, destIsColdOpen)
	stopWatch()
	if buildErr != nil {
		cleanupDest(nil)
		if errors.IsCode(buildErr, "cancelled") && ctx.Err() != nil {
			return nil, cancelledError(ctx.Err())
		}
		return nil, buildErr
	}
	if err := ctx.Err(); err != nil {
		cleanupDest(destSess)
		return nil, cancelledError(err)
	}

	destIdent, idErr := storage.ComputeFileIdentity(destPaths.JournalPath)
	hasIdent := idErr == nil

	s.lifecycleMu.Lock()
	regErr := s.registerOpenedSessionLocked(newSID, destSess, registered, destLock, destIdent, hasIdent)
	s.lifecycleMu.Unlock()
	if regErr != nil {
		cleanupDest(destSess)
		return nil, regErr
	}
	destLock = nil
	return destSess, nil
}

func validateSessionMetadata(meta map[string]any) (map[string]any, error) {
	if meta == nil {
		return nil, nil
	}
	raw, err := util.CanonicalJSONBytes(meta)
	if err != nil {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{
			"field":    "metadata",
			"maxBytes": session.MaxSessionMetadataBytes,
		})
	}
	decoded, err := util.DecodeStrictJSON(raw)
	if err != nil {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{
			"field":    "metadata",
			"maxBytes": session.MaxSessionMetadataBytes,
		})
	}
	clean, ok := decoded.(map[string]any)
	if !ok || clean == nil {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{
			"field":    "metadata",
			"maxBytes": session.MaxSessionMetadataBytes,
		})
	}
	compact, err := util.MarshalNoEscape(clean)
	if err != nil || len(compact) > session.MaxSessionMetadataBytes {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{
			"field":    "metadata",
			"maxBytes": session.MaxSessionMetadataBytes,
		})
	}
	return clean, nil
}

func cloneJSONMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	cp, _ := util.DeepCloneJSON(m).(map[string]any)
	return cp
}

func cloneStringPtr(p *string) *string {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
