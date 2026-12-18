# Solaris Agent for Go

English | [简体中文](README.zh-CN.md)

`github.com/LordCasser/solaris-agent/go/v2` (`package solarisagent`, `v2.0.0`, Go `>= 1.24.0`) is the native Go in-process SDK for the **Solaris Agent** runtime substrate. It runs on standard Go concurrency (`context.Context`, short `sync.Mutex` guards, deterministic `sync.WaitGroup` shutdown), uses zero `unsafe`, and keeps core third-party dependencies minimal (`github.com/google/uuid`, `golang.org/x/sys`, `github.com/santhosh-tekuri/jsonschema/v6`, `gopkg.in/yaml.v3`).

Optional stdio MCP server connectivity lives in the standalone sub-module `github.com/LordCasser/solaris-agent/go/mcp/v2` (`package solarismcp`, built on the official `github.com/modelcontextprotocol/go-sdk`), so callers that do not use MCP take zero MCP dependency.

Host applications declare their own model catalog, domain tools, `Agent Skills`, and `Profile` policies through `package solarisagent`, then assemble single-shot structured workers, interactive assistants, autonomous coding terminals, deterministic multi-stage pipelines, multi-specialist swarms, event-driven daemons, or human-in-the-loop approval flows without bundling an HTTP server or IAM layer. See the [root README](../README.md) for architecture diagrams and domain fit, the [Kernel Reference Manual](../docs/manual/README.md) for layer-by-layer usage, [root OpenSpec](../openspec/README.md) for cross-language contracts, and [go/openspec/specs/native-runtime/spec.md](openspec/specs/native-runtime/spec.md) for Go-specific implementation rules.

---

## Installation, Requirements & Verification

```sh
go get github.com/LordCasser/solaris-agent/go/v2@v2.0.0
# Optional standalone stdio MCP sub-module:
go get github.com/LordCasser/solaris-agent/go/mcp/v2@v2.0.0
```

- **Go toolchain**: `>= 1.24.0` (uses `json:",omitzero"` for tri-state `Override[T]`, `iter.Seq2` streams, and `testing.T.Context`).
- **Core module isolation**: pass `GOWORK=off GOTOOLCHAIN=local` when validating the core module so Go does not pick up `go/go.work` or auto-upgrade the toolchain baseline.
- **Optional MCP sub-module**: `github.com/LordCasser/solaris-agent/go/mcp/v2` imports only public `package solarisagent`, the official `github.com/modelcontextprotocol/go-sdk`, and the standard library (`0` imports from `go/internal/...`). Passing an unbound `MCPToolSource` without `Connection` or `Connector` fails cleanly with `400 unsupported-capability { capability: "mcp" }`.

```sh
cd go

# Core module static checks and race-enabled full test suite (GOWORK=off proves zero MCP dep)
GOWORK=off GOTOOLCHAIN=local go vet ./...
GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...

# Optional stdio MCP sub-module (via go/go.work)
GOTOOLCHAIN=local go vet ./mcp/...
GOTOOLCHAIN=local go test -race -count=1 ./mcp/...

# Cross-platform compilation checks (Linux + Windows file-lock backends)
GOWORK=off GOTOOLCHAIN=local GOOS=linux GOARCH=amd64 go build ./...
GOWORK=off GOTOOLCHAIN=local GOOS=windows GOARCH=amd64 go build ./...

# Out-of-tree consumer module check (core isolation + 6 negative freeze assertions + optional MCP)
python3 scripts/check-package.py --mcp
```

- `go test -race -count=1 ./...`: runs unit and integration suites across all core packages, including `internal/dag_test.go` (AST 6-layer DAG & L1 zero-I/O guard), `export_audit_test.go` (`go/types` public export audit), `protocols_e2e_test.go` (live `httptest` 3-protocol roundtrips), `adversarial_e2e_test.go` (Pre-1.0 Golden G1-G3 and P1-P3), `v1_2_0_watch_decoupling_test.go` (`session-service@1.2.0` WatchStream decoupling, bounded config, and lossless causal-barrier `delta` coalescing), `v1_4_0_unified_model_error_handling_test.go` (SSE `provider_protocol_error` classification, `UpstreamRawError` zero-barrier passthrough, and `AgentServerOptions.ModelErrorPolicy` unified policy & hard-ceiling suite), `v1_5_0_cancelled_turn_partial_output_test.go` (bounded display-only `TurnRecord.partialOutput`), `v2_0_0_recall_spine_and_pagination_test.go` (Schema v8, `implementationHash` v8, XML-escaped `<compacted_context>` + proportional `<unit_spine>`, Layer 4a `<recall_context>`, 64-bit integer BM25F golden vectors, `rc1.` watermark cursor, Range + Rung 4 60-call safety valve, and lossless UTF-8 `MessageSlice`), and `sigkill_recovery_test.go` (real child-process `SIGKILL` recovery and multi-process `lockScope: "session"` tests).
- `scripts/check-package.py --mcp`: builds isolated Go consumer modules outside the repository tree under `GOWORK=off`, verifying public API execution, absence of `modelcontextprotocol/go-sdk` in core `go list -m all`, `go vet` + `go build` compilation of all Quickstart blocks in `go/README.md` and `go/README.zh-CN.md`, 7 compile-time negative checks (including compiler rejection of `go/internal/...` and removed `ModelErrorPurposeRecall`), and live stdio MCP roundtrips with `--mcp`.

---

## Quickstart

```go
package main

import (
	"context"
	"log"
	"os"
	"time"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
)

func main() {
	ctx := context.Background()

	lookupStatus, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "lookup_status",
		Description: "Check health status of a target service",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"service": map[string]any{"type": "string"},
			},
			"required": []any{"service"},
		},
		Execute: func(_ context.Context, args any, _ solarisagent.ToolContext) (any, error) {
			m, _ := args.(map[string]any)
			return map[string]any{"service": m["service"], "healthy": true}, nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	opsProfile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "ops-assistant",
		Instructions: "Verify service health before summarizing findings.",
		Models: solarisagent.ProfileModelsOptions{
			Default: "openai/gpt-4o",
			Allowed: []string{"openai/gpt-4o"},
		},
		Tools:      []string{"lookup_status"},
		Retention:  solarisagent.RetentionPersistent,
		Completion: solarisagent.CompletionPolicy{Mode: solarisagent.CompletionModeOpen},
	})
	if err != nil {
		log.Fatal(err)
	}

	server, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir: "./data/solaris",
		Providers: []map[string]any{{
			"id":      "openai",
			"type":    "chat-completions",
			"baseUrl": "https://api.openai.com/v1",
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "OPENAI_API_KEY"},
			"models": []any{
				map[string]any{
					"id":              "gpt-4o",
					"contextTokens":   128_000,
					"maxOutputTokens": 16_384,
				},
			},
		}},
		Profiles:        []*solarisagent.ProfileDefinition{opsProfile},
		RegisteredTools: []*solarisagent.ToolDefinition{lookupStatus},
		ResolveCredential: func(_ context.Context, ref string) (string, error) {
			return os.Getenv(ref), nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = server.Close(context.Background()) }()

	session, err := server.CreateSession(ctx, solarisagent.CreateSessionOptions{
		ProfileID: "ops-assistant",
	})
	if err != nil {
		log.Fatal(err)
	}
	// Close releases in-process handles; persisted sessions remain openable via OpenSession.
	defer func() { _ = session.Close(context.Background()) }()

	mainConv, err := session.Conversations().Get("main")
	if err != nil {
		log.Fatal(err)
	}
	if _, err := mainConv.Submit(ctx, "Check the payment gateway health"); err != nil {
		log.Fatal(err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := session.WhenIdle(waitCtx); err != nil {
		log.Fatal(err)
	}
}
```

---

## Runtime Capabilities (`2.0.0`)

- **Four-verb lifecycle & unified five-verb handle**: `Close(ctx)` exists only on resource handles (`AgentServer`, `Session`, `SessionInspector`, `SkillLoader`, `WatchStream`, `InteractionSubscription`) and never on `ConversationHandle` or `ConversationRegistry`. `Cancel(ctx)` stops in-flight work while keeping `persistent` conversations open. `Terminate(ctx)` (`Conversations().Terminate(id)`, `conv.Terminate(ctx)`, and built-in `conversation_terminate`) permanently ends a non-root subtree on the current branch via resumable `<= 512 KiB` batched commits and a `subtree-close:<targetId>` barrier (root guarded with `409 cannot-close-root`), freeing `maxOpenChildren` slots. `DeleteSession(ctx, id)` deletes idle persisted data. `ConversationHandle` exposes `Submit`/`SubmitParts`, `Steer`/`SteerMessage`, `Interrupt`, `Directive`, and `Cancel`, alongside structured `Configure(ctx, patch)` using generic tri-state `Override[T]`, foreground-default `Session.Resume(ctx, id)`, single-lock atomic `Session.ResumeAll(ctx)`, `PostToInbox`, and zero-polling per-conversation `WhenIdle(ctx)`.
- **Three native protocols, bounded upstream diagnostics, raw error passthrough & unified model error policy**: Built-in `chat-completions`, stateless `openai-responses` (`store: false`), and `anthropic-messages` (four cache breakpoints, provider-scoped thinking signatures, and `last_pure_user_idx`), with single-provider per-model overrides (`ResolveEffectiveProvider`), optional HTTP(S) proxy (`NewDefaultProtocolWithProxy`), `Profile.Limits.ModelRetry`, closed 16-member `InvalidStreamReasons`, `model-catalog@1.1.0` overflow parity (`invalid_request` in `genericOverflowErrorTypes`), exact SSE structured `provider_protocol_error` -> retryable `transport` (`source: "sse-error-token"`), bounded unredacted upstream error diagnostics (`MaxUpstreamMessageBytes = 4096` UTF-8 bytes across HTTP non-2xx, 2xx non-SSE, and SSE error frames; HTTP 407 remains zero-details fast-return), orthogonal in-memory `UpstreamRawError` (`ModelError.Raw`, bounded `<= 64 KiB` body / `<= 256 B` headers / unstripped `JSON` / credential-scrubbed `<= 4096 B` `Cause`; HTTP 407 carries only `HTTPStatus: 407`), and protocol-aware `EstimateInputTokens`. `AgentServerOptions.ModelErrorPolicy` (`DefaultModelErrorPolicy` / `CustomModelErrorPolicy`) provides a pure runtime-only, lock-free, panic-isolated (`defer recover()`), fail-closed (`400 invalid-model-error-policy`) override hook across all 4 sampling purposes (`turn`, `sideband`, `probe`, `compaction`) with non-bypassable hard ceilings (`maxAttempts`, `retryOnMidStream`, `maxTurnModelCalls`, `turnDurationMs`, single-shot `compact_and_retry`), excluded from `implementationHash` v8. `AgentServer.ModelDefaults()` serves an `O(1)` generation-cached secret-free snapshot (including `fallbackEffort`); `BindingFallbackPolicy` supports `Fallback`, `Strict`, and synchronous `Custom` callbacks protected against panics and reentrant surface updates (`409 reentrant-surface-update`); `AgentServer.Profiles()` returns deep copies (`503 server-closed` after shutdown); `AgentServer.UpdateSurface(ctx, patch)` narrows the active surface atomically.
- **Schema v8 persistence, projection-time `<unit_spine>` & pure local 3-mode `recall_context`**: Append-only `SessionSchemaVersion = 8`, sidecar dense index `IndexVersion = 10` (`journal-v10`, `index/manifest.json` + latest 2 generations), and `ImplementationDescriptorVersion = 8` (`implementationHash` v8, `delegation.maxOpenChildren`, with `Profile.Context.Recall` excluded from `implementationHash` v8 and included in `CanonicalSurfaceDescriptor`). Unified Schema v8 `CompactionViewRecord` (`kind`, `summaryId`, `startUnitId`, `endUnitId`, leaf-only `unitRanges`, nested `summaryRanges`) renders XML-escaped `<compacted_context>` anchors with proportional net-savings-capped `<unit_spine>` (`Profile.Context.Recall.SpineMaxBytes`, default `2_048`, `[0, 8_192]`) and co-sourced Layer 4a `<recall_context>` guidance. Built-in `recall_context` is 100% pure local, zero-LLM, terminal self-capped (`Profile.Context.Recall.MaxPageBytes`, default `16_384`, `[2_048, 65_536]`, `continuation == nil`) across 3 mutually exclusive modes: zero-regex pure-rune + 64-bit integer BM25F **Search** (`rc1.` watermark cursor immune to background compaction), **Range** (`in_active_context` stubs + `compact`/`full` + 4-rung escalation ladder including Rung 4 partial window), and unified UTF-8 **MessageSlice** (transparent `p1.` and `callId` `rawArguments` hydration). Cross-platform non-blocking exclusive locks use `golang.org/x/sys` (`unix.Flock` with `O_CLOEXEC` and stale-inode retry on Unix; `windows.LockFileEx` on Windows) for both `volume` and `session` scopes. Includes 12 native `role: "event"` kinds, `SidebandCommit.RecordEvent`, 8 built-in collaboration tools (`conversation_{spawn, configure, cancel, terminate, observe, ask, delegate, send}`), decoupled `delegation:<callRef>` waits, 5-lane `ToolScheduler`, `//go:embed` prompt assets, in-memory `SkillLoader` (`agentskills.io`), durable HITL `InteractionChannel`, decoupled 18-family / 19-discriminant `WatchStream` (`session-service@1.2.0`), `usage-statistics@1.0.0`, and lock-free `InspectSession`.

---

## Deferred discovery and selection

Under `tool-conversations@1.3.0` ([proposal](../openspec/changes/archive/2026-12-12-separate-discovery-and-admission/proposal.md)), `toolPool.discovery: "auto"` projects the conversation's effective deferred catalog in the first model request (single-line descriptions truncated to 256 UTF-8 bytes), falling back to greedy group counts within 6,144 UTF-8 bytes. The `"always"` setting keeps constant guidance while the pool changes.

`search_tools({query, group?, limit?})` exposes a flat provider-compatible object schema, ranks candidates before applying the page limit, and reports `totalMatched`. A case-sensitive canonical name or an unambiguous exact MCP short name selects one tool. `search_tools({names})` selects exact canonical names in caller order, deduplicates repeats, and rejects the entire batch if a name is unavailable. The next request mounts the schemas in journal admission order. Use `names` when updating scripted callers that previously relied on fuzzy discovery to activate tools. `search_skills` uses the same ranking and skill bodies remain available through `load_skill({id})`.

---

## Opaque Handle Boundary & Public Exports

All **11 stateful runtime handles** are defined opaque wrapper structs in root `package solarisagent` holding unexported pointers, so internal journals, surface snapshots, lock handles, and coordination primitives cannot escape:

`AgentServer` · `Session` · `ConversationRegistry` · `ConversationHandle` · `SessionInspector` · `SkillLoader` · `InteractionChannel` · `InteractionSubscription` · `WatchStream` · `SidebandCommit` · `DefaultProtocol`

- **Zero legacy aliases**: `PostEvent`, `PostEventOptions`, `ConversationHandle.Close`, `ConversationRegistry.Close`, `ConversationHandle.FollowUp`, `MaxActiveChildren`, `OverrideInherit`, `WakeMode`, `CloseConversation`, `Journal`, `ModelErrorPurposeRecall`, `RecallSynthesis`, and `RecallRequestRef` are not exported.
- **Automated `go/types` audit**: [export_audit_test.go](export_audit_test.go) type-checks root `package solarisagent` and recursively inspects every reachable exported symbol to verify all 11 opaque handles, zero legacy aliases, and zero reachable forbidden internal types.

---

## Six-Layer Acyclic Source Architecture (`go/internal/`)

All internal packages live under [internal/](internal/README.md), where the Go compiler rejects imports from external modules. [internal/dag_test.go](internal/dag_test.go) parses the AST of every package on each `go test` run to enforce zero upward imports, zero cycles, L1 zero-I/O, L3 zero `storage`/`llm` imports, and zero `internal/` imports in `go/mcp` and `go/examples`:

| Layer | Packages | Responsibilities |
| --- | --- | --- |
| **L0** | [internal/errors/](internal/errors/README.md), [internal/util/](internal/util/README.md) | `*ServiceError`, `*ModelError`, `UpstreamRawError`, bounded diagnostic tables (`PublicDiagnostics`), canonical JSON, safe-integer decoding, injectable `Clock`. |
| **L1** | [internal/definitions/](internal/definitions/README.md), [internal/records/](internal/records/README.md) | Pure declarative contracts (`Override[T]`, `Profile`, `RecallConfig`, `Provider`, `Tool`, `MCP`, `Skill`) and Schema v8 orthogonal records + `usage-statistics@1.0.0` aggregation (zero I/O). |
| **L2** | [internal/storage/](internal/storage/README.md), [internal/llm/](internal/llm/README.md) | Declarative layout, cross-platform `flock`/`LockFileEx` dual-scope locks, Schema v8 `Journal`, rebuildable v10 sidecar index, `fork`; decoupled `projection -> wire -> {chat, responses, anthropic} -> estimate -> llm`. |
| **L3** | [internal/surface/](internal/surface/README.md) | Immutable `HostSurfaceSnapshot`, `ModelDefaults()`, `BindingFallbackPolicy`, `SkillLoader`, `ToolPool`, `implementationHash` v8 (zero `storage`/`llm` imports). |
| **L4** | [internal/runtime/](internal/runtime/README.md) (`errorpolicy`, `prompts`, `scheduler`, `taskboard`, `tools`, `host`, `context`, `interaction`, `sideband`, `collaboration`, `execution`) | Unified `ModelErrorPolicy` evaluator, embedded prompt assets, 5-lane tool scheduler, `TaskBoard`, `jsonschema/v6` tool gate, L4 calibration & closed-unit compaction, durable HITL channel, sideband/probe, 8 collaboration tools, 11-phase `ReActLoop`, two-phase recovery. |
| **L5** | [internal/observation/](internal/observation/README.md) -> [internal/session/](internal/session/README.md) -> [internal/server/](internal/server/README.md) | Read-only trajectory/usage queries & 18-family `WatchStream`; private-journal session control plane & 5-verb handles; `AgentServer` lifecycle, singleflight `Close`, and atomic `UpdateSurface`. |

---

## Subdirectory Index & Root Package Files

### Subdirectories

- [internal/](internal/README.md): Compiler-enforced 6-layer acyclic internal implementation and AST DAG guard.
- [mcp/](mcp/README.md): Standalone optional stdio MCP sub-module (`github.com/LordCasser/solaris-agent/go/mcp/v2`, `package solarismcp`).
- [examples/](examples/README.md): Minimal standard-library `net/http` HTTP/SSE reference server (zero `internal/` imports, outside SDK contract).
- [scripts/](scripts/README.md): Out-of-tree Go consumer verification script ([scripts/check-package.py](scripts/check-package.py)).
- [openspec/](openspec/README.md): Go native runtime OpenSpec constraints ([native-runtime/spec.md](openspec/specs/native-runtime/spec.md)).

### Root Package Files

| File | Description |
| --- | --- |
| [doc.go](doc.go) | Package-level documentation for `package solarisagent`, summarizing the 5 runtime layers, 11 opaque handles, and `go/mcp` boundary. |
| [errors.go](errors.go) | `*ServiceError`, `*ModelError`, `UpstreamRawError`, frozen model error taxonomies, bounded diagnostic tables (`PublicDiagnostics`, `MaxUpstreamMessageBytes`, `MaxRawErrorBodyBytes`/`HeaderBytes`/`CauseBytes`), and error helpers. |
| [definitions.go](definitions.go) | `SessionSchemaVersion = 8`, frozen constants (including Recall page/spine constants `DefaultRecallMaxPageBytes`/`MinRecallMaxPageBytes`/`MaxRecallMaxPageBytes`/`DefaultRecallSpineMaxBytes`/`MaxRecallSpineMaxBytes`, WatchStream bounded queue constants & 19 event discriminants, `MaxPartialOutputTextBytes`/`MaxPartialOutputReasoningBytes`/`MaxPartialOutputBlocks`, 4-purpose `ModelErrorPurpose` / `ModelErrorPolicy` / `ModelErrorAction` / `ModelProtocol` enums), 11 tool-output sizing constants/resolvers, tri-state `Override[T]`, declarative factories (`DefineProfile`, `DefineTool`, `DefineMCPTools`, `ValidateProvider`, `DiscoverSkills`, `EstimateInputTokens`, `UseClock`, `DefaultModelErrorPolicy`, `CustomModelErrorPolicy`, `ModelErrorDecision` builders), and pure DTO re-exports (`RecallConfig`, `WatchServerOptions`, `WatchOptions`, `PartialOutputBlock`, `TurnPartialOutput`, `ModelErrorContext`, `ModelErrorSnapshot`, etc.). |
| [server.go](server.go) | Opaque handles `AgentServer` (`AgentServerOptions` with optional `ModelErrorPolicy` and `Watch`, `CreateAgentServer`), `SkillLoader` (`CreateSkillLoader`), and `DefaultProtocol` (`NewDefaultProtocol`, `NewDefaultProtocolWithProxy`). |
| [session.go](session.go) | Opaque handles `Session`, `SessionInspector`, and `SidebandCommit`, plus root-boundary `SidebandOptions` and `PostToInboxResult`. |
| [conversation.go](conversation.go) | Opaque handles `ConversationRegistry` (no `Close`) and `ConversationHandle` (unified 5 verbs, `Configure`, `Terminate`, `PostToInbox`, `WhenIdle`, `Sideband`, `Probe`, `Compact`, `Watch`, scoped read-only queries; no `Close`/`FollowUp`). |
| [streams.go](streams.go) | Opaque handles `WatchStream`, `InteractionChannel` (with `OpenInteractionRequest`), and `InteractionSubscription`. |
| [export_audit_test.go](export_audit_test.go) | Automated `go/types` public export audit (11 opaque handles, zero legacy aliases, zero forbidden internal leaks), constant/factory checks, and root E2E smoke test. |
| [protocols_e2e_test.go](protocols_e2e_test.go) | Live local `httptest` E2E tests for `chat-completions`, stateless `openai-responses`, `anthropic-messages`, and single-provider multi-protocol overrides with `route_handoff`. |
| [adversarial_e2e_test.go](adversarial_e2e_test.go) | Pre-1.0 Golden G1-G3 and P1-P3 conformance suites, multi-conversation collaboration, HITL + zero-polling `WhenIdle`, `SkillLoader` live reload + `UpdateSurface` + `BindingFallback`, timeline/usage/cold-reopen checks, deferred tool discovery and selection, and review regressions. |
| [v1_2_0_watch_decoupling_test.go](v1_2_0_watch_decoupling_test.go) | Full 14-scenario adversarial `-race` suite for `session-service@1.2.0` WatchStream decoupling (`includeTypes`/`excludeTypes`, uniform `snapshot` filtering, two-level bounded config validation & precedence, 4-sub-agent lossless causal-barrier `delta` coalescing, lock-free `hadDelta`/`retryOnMidStream` invariance, `ConversationHandle.Watch` parity, growable ring > 128 items, and zero `implementationHash` v8 drift). |
| [v1_4_0_unified_model_error_handling_test.go](v1_4_0_unified_model_error_handling_test.go) | Live `httptest` and custom-protocol `-race` E2E suite for SSE `provider_protocol_error` classification, `UpstreamRawError` zero-barrier passthrough (OpenRouter metadata, FastAPI `detail`, HTML 502, malformed SSE, proxy `Cause` credential scrubbing, HTTP 407 zero body read), and `AgentServerOptions.ModelErrorPolicy` (startup zero side effects, `implementationHash` v8 invariance, all 4 sampling purposes `turn`/`sideband`/`probe`/`compaction`, all 4 decisions, hard ceilings, fail-closed panic/error/invalid-decision, `Turns()` projection, pure-local `recall_context` zero-LLM verification, and graceful `compaction` degradation). |
| [v1_5_0_cancelled_turn_partial_output_test.go](v1_5_0_cancelled_turn_partial_output_test.go) | Full `-race` E2E suite for `async-execution-engine@1.2.0` / `session-service@1.4.0` bounded display-only `TurnRecord.partialOutput` (reasoning+text cancel parity across live/cold/inspector, zero context/compaction/watch leakage, reasoning-only & independent `64 KiB`/`32 KiB` budgets without 413, multi-step tool loop `afterMessageIndex`, retry/interrupt/tool_call-only/0-delta/recover exclusions, active child `Terminate`, `stagedEvents`, `ForkSession`, `Rewind`, and `implementationHash` v8 invariance). |
| [v2_0_0_recall_spine_and_pagination_test.go](v2_0_0_recall_spine_and_pagination_test.go) | Full `-race` golden parity & E2E adversarial suite for `v2.0.0`: 7 bit-exact 64-bit integer BM25F IDF golden vectors, 3-doc cross-language BM25F golden corpus & pure-codepoint CJK/ASCII tokenizer parity, 5-part 128-bit `rc1.<mac22>.<wmTag11>.<wm_b36>.<rank_b36>` golden cursor & canonical base36 validation, anti-echo assistant-prose preservation, XML-escaped `<compacted_context>` + proportional `<unit_spine>` (with `"runtime_event"` fallback), Schema v8 / `implementationHash` v8 / `RecallConfig` validation, Layer 4a `<recall_context>` Prefix KV Cache invariance, 512 B `query` cap & `budget-too-small` enforcement, multi-gen leaf `u_<N>` `StartUnitID`/`EndUnitID` & `summaryRanges`, cross-branch `rewind` `stale-cursor`, canonical `"tool_step"` / `"message_slice"` / `omittedMessageRange` object & assistant-level `omittedToolCallsCount`, `in_active_context` stubs, transparent `p1.` & offloaded/oversized `callId` UTF-8 slicing, `503 artifact-unavailable`, and Rung 4 60-parallel-call 2 KiB floor. |
| [sigkill_recovery_test.go](sigkill_recovery_test.go) | Real child-process `SIGKILL` crash recovery mid-tool/orphan-attempt two-phase recovery and multi-process `lockScope: "session"` concurrency + read-only historical `ForkSession` tests. |

---

## Versioning & License

- **Version**: `2.0.0` (Go `/v2` SIV sub-module tags follow `go/v2.0.0` and `go/mcp/v2.0.0`; SemVer compatibility policy and release history live in [root README](../README.md#versioning-and-compatibility) and [CHANGELOG.md](../CHANGELOG.md)).
- **License**: Apache License 2.0. See [LICENSE](LICENSE).
