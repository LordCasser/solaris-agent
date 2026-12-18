// Package server implements Solaris Go SDK's L5.2 AgentServer host runtime:
// declarative surface assembly, dual-scope storage locking, concurrent session
// lifecycle management (`CreateSession`, `OpenSession`, `ForkSession`, `DeleteSession`,
// singleflight `Close`), 100% lock-free disk queries (`ListSessionSummaries`,
// `InspectSession`), atomic `UpdateSurface`, and 1-to-1 `SkillLoader` binding.
//
// Layer 5, subRank 2 (SINGLE Go package, zero subpackages): imports ONLY Go stdlib,
// L0–L4, L5.0 (`internal/observation`), and L5.1 (`internal/session`). Strictly forbids
// importing root `solarisagent` or `unsafe`.
//
// Strict global acyclic lock order:
//
//	updateSem -> surfaceGate(write) -> lifecycleMu -> ascending sessionID SessionCore.mu -> surfaceMu
//
// Never holds `lifecycleMu` or `SessionCore.mu` across blocking disk I/O or waits.
// Never exposes `*storage.Journal`.
package server

import (
	"context"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/observation"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/errorpolicy"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
)

// Re-exported L3 surface & L5.0 observation types used directly on AgentServer's public contract.
type (
	UpdateSurfacePatch  = surface.UpdateSurfacePatch
	UpdateSurfaceResult = surface.UpdateSurfaceResult
	ServerToolEntry     = surface.ServerToolEntry
	ToolListFilter      = surface.ToolListFilter
	WatchServerOptions  = observation.WatchServerOptions
)

// CredentialResolverFn resolves a provider credential reference into a live secret
// strictly outside commit locks (`surface.WithoutCommitLock(ctx)`).
type CredentialResolverFn func(ctx context.Context, credentialRef string) (string, error)

// AgentServerOptions configures CreateAgentServer.
type AgentServerOptions struct {
	DataDir               string
	Storage               *storage.StorageOptions
	Providers             []map[string]any
	Profiles              []*definitions.ProfileDefinition
	DefaultProfileID      string
	RegisteredTools       []*definitions.ToolDefinition
	ToolGroups            map[string]definitions.ToolGroupUpdate
	MCPSources            []*definitions.MCPToolSource
	Skills                []definitions.SkillDefinition
	HasSkills             bool
	SkillLoader           *surface.SkillLoader
	WorkspaceInstructions *string
	ResolveCredential     CredentialResolverFn
	ResolveSpawn          definitions.ResolveSpawnFn
	Protocol              wire.Protocol
	OnInteraction         func(records.InteractionRecord)
	BindingFallback       *surface.BindingFallbackPolicy
	ModelErrorPolicy      *errorpolicy.ModelErrorPolicy
	Watch                 *WatchServerOptions
}

// CreateSessionOptions configures AgentServer.CreateSession.
type CreateSessionOptions struct {
	SessionID         string
	ProfileID         string
	Model             string
	HasModel          bool
	Effort            definitions.Override[string]
	MaxOutputTokens   definitions.Override[uint64]
	Metadata          map[string]any
	Skills            []string
	HasSkills         bool
	InstructionPreset string
	InitialTasks      []map[string]any
	MaxSessionTokens  definitions.Override[uint64]
}

// OpenSessionOptions configures AgentServer.OpenSession.
// Request cancellation is conveyed via the ctx argument passed to OpenSession.
type OpenSessionOptions struct{}

// ForkSessionOptions configures AgentServer.ForkSession.
type ForkSessionOptions struct {
	PointID      string
	HasPointID   bool
	NewSessionID string
	// Metadata controls destination `session:meta.metadata`:
	//   - nil: preserve source metadata verbatim
	//   - pointer to empty map: clear destination metadata
	//   - pointer to non-empty map: override ONLY `session:meta.metadata`
	//     (never mutates `conversation:main.metadata`).
	Metadata *map[string]any
}
