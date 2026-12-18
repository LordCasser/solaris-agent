package solarisagent

import (
	"context"

	internalerrors "github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/server"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
)

// ==================== AgentServer (Handle 1/11) ====================

// AgentServerOptions configures CreateAgentServer.
type AgentServerOptions struct {
	DataDir               string
	Storage               *StorageOptions
	Providers             []map[string]any
	Profiles              []*ProfileDefinition
	DefaultProfileID      string
	RegisteredTools       []*ToolDefinition
	ToolGroups            map[string]ToolGroupUpdate
	MCPSources            []*MCPToolSource
	Skills                []SkillDefinition
	HasSkills             bool
	SkillLoader           *SkillLoader
	WorkspaceInstructions *string
	ResolveCredential     CredentialResolverFn
	ResolveSpawn          ResolveSpawnFn
	Protocol              Protocol
	OnInteraction         func(InteractionRecord)
	BindingFallback       *BindingFallbackPolicy
	ModelErrorPolicy      *ModelErrorPolicy
	Watch                 *WatchServerOptions
}

// AgentServer is the opaque in-process host runtime managing versioned surface snapshots,
// dual-scope storage locking, concurrent Session lifecycles, lock-free inspection & summaries,
// atomic UpdateSurface hot-updates, and optional 1-to-1 SkillLoader binding.
type AgentServer struct {
	inner *server.AgentServer
}

// CreateAgentServer validates all declarative options before touching disk, acquires any
// required volume lock, verifies layout compatibility, connects optional MCP tool sources,
// and returns a ready AgentServer.
func CreateAgentServer(ctx context.Context, opts AgentServerOptions) (*AgentServer, error) {
	var loader *surface.SkillLoader
	if opts.SkillLoader != nil {
		loader = opts.SkillLoader.inner
	}
	var proto wire.Protocol = opts.Protocol
	if dp, ok := opts.Protocol.(*DefaultProtocol); ok {
		if dp == nil || dp.inner == nil {
			proto = nil
		} else {
			proto = dp.inner
		}
	}
	inner, err := server.CreateAgentServer(ctx, server.AgentServerOptions{
		DataDir:               opts.DataDir,
		Storage:               opts.Storage,
		Providers:             opts.Providers,
		Profiles:              opts.Profiles,
		DefaultProfileID:      opts.DefaultProfileID,
		RegisteredTools:       opts.RegisteredTools,
		ToolGroups:            opts.ToolGroups,
		MCPSources:            opts.MCPSources,
		Skills:                opts.Skills,
		HasSkills:             opts.HasSkills,
		SkillLoader:           loader,
		WorkspaceInstructions: opts.WorkspaceInstructions,
		ResolveCredential:     opts.ResolveCredential,
		ResolveSpawn:          opts.ResolveSpawn,
		Protocol:              proto,
		OnInteraction:         opts.OnInteraction,
		BindingFallback:       opts.BindingFallback,
		ModelErrorPolicy:      opts.ModelErrorPolicy,
		Watch:                 opts.Watch,
	})
	if err != nil {
		return nil, err
	}
	return &AgentServer{inner: inner}, nil
}

func (s *AgentServer) ensureOpen() error {
	if s == nil || s.inner == nil {
		return internalerrors.NewService("server-closed", 503, "", nil)
	}
	return nil
}

// Close performs singleflight, idempotent, orderly server shutdown.
func (s *AgentServer) Close(ctx context.Context) error {
	if s == nil || s.inner == nil {
		return nil
	}
	return s.inner.Close(ctx)
}

// CreateSession creates a new Schema v7 durable Session.
func (s *AgentServer) CreateSession(ctx context.Context, opts CreateSessionOptions) (*Session, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	sess, err := s.inner.CreateSession(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &Session{inner: sess}, nil
}

// OpenSession opens an existing durable Session (with optional singleflight convergence).
func (s *AgentServer) OpenSession(ctx context.Context, sessionID string, opts OpenSessionOptions) (*Session, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	sess, err := s.inner.OpenSession(ctx, sessionID, opts)
	if err != nil {
		return nil, err
	}
	return &Session{inner: sess}, nil
}

// ForkSession creates an independent single-branch clone of a quiescent session or historical safePoint.
func (s *AgentServer) ForkSession(ctx context.Context, sourceSessionID string, opts ForkSessionOptions) (*Session, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	sess, err := s.inner.ForkSession(ctx, sourceSessionID, opts)
	if err != nil {
		return nil, err
	}
	return &Session{inner: sess}, nil
}

// DeleteSession deletes a quiescent session's durable data on disk.
func (s *AgentServer) DeleteSession(ctx context.Context, sessionID string) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	return s.inner.DeleteSession(ctx, sessionID)
}

// InspectSession opens a lock-free, point-in-time read-only SessionInspector.
func (s *AgentServer) InspectSession(ctx context.Context, sessionID string) (*SessionInspector, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	ins, err := s.inner.InspectSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	return &SessionInspector{inner: ins}, nil
}

// ListSessions enumerates persisted session IDs in ascending lexicographical order.
func (s *AgentServer) ListSessions() ([]string, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ListSessions()
}

// ListSessionSummaries returns lock-free, fault-tolerant summaries for all persisted sessions.
func (s *AgentServer) ListSessionSummaries(ctx context.Context) ([]SessionSummary, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ListSessionSummaries(ctx)
}

// ListTools lists registered server tools optionally filtered by filter.
func (s *AgentServer) ListTools(filter *ToolListFilter) ([]ServerToolEntry, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ListTools(filter)
}

// ListSkills lists loaded server skills optionally filtered by prefix.
func (s *AgentServer) ListSkills(prefix string) ([]SkillSummary, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ListSkills(prefix)
}

// ModelDefaults returns a secret-free, generation-cached read-only snapshot of live profile
// defaults and model catalog capabilities.
func (s *AgentServer) ModelDefaults() (*ModelDefaultsSnapshot, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.ModelDefaults()
}

// Profiles returns deep-cloned registered ProfileDefinitions.
func (s *AgentServer) Profiles() ([]*ProfileDefinition, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Profiles()
}

// Providers returns deep-cloned registered Provider declarations.
func (s *AgentServer) Providers() ([]map[string]any, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	return s.inner.Providers()
}

// DataDir returns the configured data directory path.
func (s *AgentServer) DataDir() string {
	if s == nil || s.inner == nil {
		return ""
	}
	return s.inner.DataDir()
}

// Storage returns the resolved declarative StorageOptions.
func (s *AgentServer) Storage() StorageOptions {
	if s == nil || s.inner == nil {
		return StorageOptions{}
	}
	return s.inner.Storage()
}

// Generation returns the current monotonic surface snapshot generation.
func (s *AgentServer) Generation() uint64 {
	if s == nil || s.inner == nil {
		return 0
	}
	return s.inner.Generation()
}

// IsClosed reports whether Close has been initiated on this AgentServer.
func (s *AgentServer) IsClosed() bool {
	if s == nil || s.inner == nil {
		return true
	}
	return s.inner.IsClosed()
}

// UpdateSurface atomically applies a hot-update patch to the server's surface snapshot.
func (s *AgentServer) UpdateSurface(ctx context.Context, patch UpdateSurfacePatch) (UpdateSurfaceResult, error) {
	if err := s.ensureOpen(); err != nil {
		return UpdateSurfaceResult{}, err
	}
	return s.inner.UpdateSurface(ctx, patch)
}

// ==================== SkillLoader (Handle 2/11) ====================

// SkillLoader is the opaque live in-memory Agent Skills loader with multi-root discovery,
// optional transform + staticSkills merge, coalescing singleflight Reload, and optional
// debounced directory watching.
type SkillLoader struct {
	inner *surface.SkillLoader
}

// CreateSkillLoader validates opts, performs the initial deterministic discovery pass,
// and optionally starts the debounced directory watcher.
func CreateSkillLoader(opts SkillLoaderOptions) (*SkillLoader, error) {
	inner, err := surface.CreateSkillLoader(opts)
	if err != nil {
		return nil, err
	}
	return &SkillLoader{inner: inner}, nil
}

// Reload triggers a coalesced singleflight re-discovery pass and applies changes to any
// bound AgentServer.
func (l *SkillLoader) Reload(ctx context.Context) (*SkillReloadResult, error) {
	if l == nil || l.inner == nil {
		return nil, internalerrors.NewService("server-closed", 503, "", nil)
	}
	return l.inner.Reload(ctx)
}

// Snapshot returns an independent copy of all currently loaded SkillDefinitions.
func (l *SkillLoader) Snapshot() []SkillDefinition {
	if l == nil || l.inner == nil {
		return nil
	}
	return l.inner.Snapshot()
}

// Skills returns read-only SkillSummary entries sorted ascending by ASCII ID, optionally
// filtered by prefix.
func (l *SkillLoader) Skills(prefix string) ([]SkillSummary, error) {
	if l == nil || l.inner == nil {
		return nil, internalerrors.NewService("server-closed", 503, "", nil)
	}
	return l.inner.Skills(prefix)
}

// Get returns a host-path-free SkillDefinition copy for id, or (nil, false) if missing.
func (l *SkillLoader) Get(id string) (*SkillDefinition, bool) {
	if l == nil || l.inner == nil {
		return nil, false
	}
	return l.inner.Get(id)
}

// Diagnostics returns structured discovery diagnostics captured during the latest pass.
func (l *SkillLoader) Diagnostics() []SkillDiscoveryDiagnostic {
	if l == nil || l.inner == nil {
		return nil
	}
	return l.inner.Diagnostics()
}

// IsClosed reports whether Close has been called on this SkillLoader.
func (l *SkillLoader) IsClosed() bool {
	if l == nil || l.inner == nil {
		return true
	}
	return l.inner.IsClosed()
}

// Close stops watching, drains any in-flight reload, and releases resources idempotently.
func (l *SkillLoader) Close(ctx context.Context) error {
	if l == nil || l.inner == nil {
		return nil
	}
	return l.inner.Close(ctx)
}

// ==================== DefaultProtocol (Handle 3/11) ====================

// DefaultProtocol is the opaque concurrency-safe multi-provider wire protocol router
// dispatching across `chat-completions`, `openai-responses`, and `anthropic-messages`.
type DefaultProtocol struct {
	inner *llm.DefaultProtocol
}

var _ Protocol = (*DefaultProtocol)(nil)

// NewDefaultProtocol constructs a direct DefaultProtocol (`ProxyNone`), ignoring proxy
// environment variables and OS system proxies.
func NewDefaultProtocol() *DefaultProtocol {
	return &DefaultProtocol{inner: llm.NewDefaultProtocol()}
}

// NewDefaultProtocolWithProxy constructs a DefaultProtocol with explicit ProxyConfig.
func NewDefaultProtocolWithProxy(cfg ProxyConfig) (*DefaultProtocol, error) {
	inner, err := llm.NewDefaultProtocolWithProxy(cfg)
	if err != nil {
		return nil, err
	}
	return &DefaultProtocol{inner: inner}, nil
}

// Stream resolves the effective provider transport configuration and opens a single-attempt ModelStream.
func (p *DefaultProtocol) Stream(ctx context.Context, req ModelRequest) (ModelStream, error) {
	if p == nil || p.inner == nil {
		return nil, internalerrors.NewModel("protocol-closed", false, "", nil)
	}
	return p.inner.Stream(ctx, req)
}

// ProxyConfig returns the configured proxy policy for this protocol instance.
func (p *DefaultProtocol) ProxyConfig() ProxyConfig {
	if p == nil || p.inner == nil {
		return ProxyConfig{Mode: ProxyNone}
	}
	return p.inner.ProxyConfig()
}
