// Package solarisagent is the public entrypoint for the Solaris Agent native Go SDK
// (github.com/LordCasser/solaris-agent/go/v2).
//
// Solaris Agent provides a durable, in-process, multi-conversation cloud agent runtime
// organized across 5 runtime layers backed by a compiler-enforced 6-layer acyclic
// internal package DAG (`go/internal/`):
//
//   - Declarative definitions & validation: Providers, Profiles, Tools, MCP tool sources,
//     Agent Skills (`agentskills.io`), and tri-state `Override[T]`.
//   - Durable Schema v8 persistence: cross-platform declarative storage layouts, dual-scope
//     exclusive locking (`volume` and `session`), rebuildable derived indices, content-addressed
//     artifact verification, timeline branches, safe-point rewinds, and atomic session forks.
//   - Decoupled streaming wire engine: built-in `chat-completions`, `openai-responses`, and
//     `anthropic-messages` adapters via `DefaultProtocol`, proxy routing (`ProxyConfig`), and
//     protocol-aware input token estimation (`EstimateInputTokens`).
//   - Multi-conversation execution & collaboration: 11-phase ReActLoop, orthogonal directives,
//     5-lane tool scheduling, adaptive tool output sizing, selective context compaction,
//     non-intrusive `Sideband` / `Probe`, cross-conversation delegation & inbox, TaskBoard,
//     and persistent HITL `InteractionChannel`.
//   - Read-only observation: bounded `WatchStream`, live `Session` queries, lock-free
//     `SessionInspector`, and `usage-statistics@1.0.0` reporting.
//
// All 11 stateful runtime handles (`AgentServer`, `Session`, `ConversationRegistry`,
// `ConversationHandle`, `SessionInspector`, `SkillLoader`, `InteractionChannel`,
// `InteractionSubscription`, `WatchStream`, `SidebandCommit`, and `DefaultProtocol`)
// are opaque wrapper structs that never expose internal storage journals or lock internals.
//
// Optional stdio MCP server connectivity lives in the independent sub-module
// `github.com/LordCasser/solaris-agent/go/mcp/v2` (`package solarismcp`), keeping the core
// module free of any MCP SDK dependency.
package solarisagent
