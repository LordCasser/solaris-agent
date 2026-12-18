# Solaris Agent

English | [简体中文](README.zh-CN.md)

**Solaris Agent** is an in-process agent runtime substrate shipped natively in **TypeScript**, **Python**, **Rust**, and **Go**. All four SDKs share one set of behavioral contracts and common schemas (`2.0.0`), while staying idiomatic in each language.

Host applications assemble their own prompts, domain tools, model catalog, authentication, and delivery layer (HTTP/SSE, CLI, desktop, queue worker, or RPC) above the SDK. Solaris owns the hard runtime mechanics underneath: durable session journals, crash recovery, multi-conversation scheduling, prefix KV-cache-safe mid-turn signals, context compaction, human-in-the-loop pause/resume, and structured observation.

---

## Core Philosophy: One Substrate, Any Agent Pattern

Most agent frameworks lock you into one orchestration topology: a single chat loop, a rigid DAG workflow, or a hard-coded multi-agent hierarchy. When requirements shift from a simple assistant to background delegation, human approvals, or crash-resumable long runs, teams end up rewriting the runtime.

Solaris separates **runtime mechanics** from **agent topology**. Every execution unit, whether the root conversation or a spawned specialist, is a `Conversation` backed by the same ReAct loop, tool scheduler, and append-only journal. Different agent shapes emerge by configuring declarative `Profile` policies and combining orthogonal primitives:

| Agent Pattern | How You Assemble It on Solaris |
| --- | --- |
| **Single-shot structured worker** | `retention: "ephemeral"`, `completion: { mode: "structured" }` with host `outputValidate`, zero sub-conversations. |
| **Interactive multi-turn assistant** | `retention: "persistent"`, `completion: { mode: "open" }`, streaming `WatchStream`, rolling compaction + `recall_context`. |
| **Autonomous coding / CLI agent** | Local read/write/shell tools mapped across the 5 concurrency lanes, `TaskBoard` progress tracking, `rewind()` / `forkSession()` branching, `SIGKILL` recovery. |
| **Deterministic multi-stage pipeline** | Host drives explicit steps via `submit()` + `whenIdle()`, using `sideband` / `probe` for isolated checks and `configure()` to switch models or reasoning effort per stage. |
| **Coordinator & specialist swarm** | Parent `Profile` enables `delegation` (`maxOpenChildren`, `allowConfigure`); spawns persistent or ephemeral child conversations via `conversation_spawn` / `conversation_delegate`, coordinates via `postToInbox()` and `conversation_observe`. |
| **Event-driven background daemon** | Long-lived persistent conversation woken by external triggers via `postToInbox()`, bounded by `ProfileLimits` and `modelRetry`, observed through `WatchStream`. |
| **Human-in-the-loop approval agent** | Tools marked with static or dynamic approval policies pause inside `session.interactions` (`ask_user` / `tool_approval`), survive process restarts, and resume deterministically on `resolve()`. |

Solaris deliberately stops at the in-process SDK boundary. It does not bundle an HTTP server, business IAM, multi-tenant router, or frontend UI; reference HTTP/SSE delivery layers live under `examples/` outside the published packages.

---

## Architecture: Runtime Capability Stack

![Solaris Agent runtime capability stack](docs/diagrams/runtime-layers.svg)

*Source: [docs/diagrams/runtime-layers.html](docs/diagrams/runtime-layers.html)*

Rather than hiding orchestration behind opaque callbacks, Solaris stacks six clear responsibility bands:

- **Storage, Locking, and Protocol Surface (Base)**: Append-only `SessionJournal` (Schema v8) with sidecar dense indexes for `O(working_set)` cold open, exclusive lease locks (`node:sqlite` in TypeScript, OS file locks in Python, Rust, and Go via `flock` / `LockFileEx`) to prevent split-brain writes, three built-in streaming protocols (`chat-completions`, stateless `openai-responses`, `anthropic-messages`), pluggable custom `Protocol` adapters, and optional stdio MCP tool sources (including Go's standalone `go/mcp/v2` sub-module).
- **Conversation Core and Lifecycle Contracts (L1)**: One `Conversation` abstraction covers both root and child agents. Lifecycle operations are split into four non-overlapping verbs so hosts cannot accidentally destroy durable state:
  - `close()` releases in-process handles (`AgentServer`, `Session`, `SessionInspector`, `SkillLoader`); persisted data stays intact and can be reopened. `ConversationHandle` does not expose `close()`.
  - `cancel()` stops in-flight work; persistent conversations stay open for subsequent turns.
  - `terminate()` permanently ends a non-root subtree on the current branch (root is guarded with `409 cannot-close-root`), commits through a resumable `subtree-close:<targetId>` barrier, and frees `maxOpenChildren` slots while preserving readable history.
  - `deleteSession()` deletes durable storage for an idle session.
- **ReAct Engine and 5-Lane Tool Scheduler (L2, focal layer)**: Every turn runs through an 11-phase `ReActLoop` paired with a 5-lane `ToolScheduler` (`read`, `write`, `exclusive`, `unclassified`, `builtin`). Read-only calls overlap concurrently, writes serialize cleanly around shared resources, and exclusive calls drain surrounding work before running.
- **Sideband, Signals, and Delegation (L3)**: External notifications, child completions, and host cues arrive through `postToInbox()` and native `role: "event"` records. Sideband calls (`sideband` / `probe`) inspect or summarize state without rewriting the active prompt prefix, keeping provider Prefix KV cache hit rates intact. Supervision trees (`maxOpenChildren`) are decoupled from delegation waits (`delegation:<callRef>`), so persistent specialists can stay alive across multiple parent turns without blocking unrelated work.
- **Context Budgeting, HITL, and Observation (L4-L5)**: Protocol-aware input token estimation drives selective closed-unit compaction with projection-time `<unit_spine>` indices and pure local, zero-LLM 3-mode deterministic `recall_context` (integer BM25F search with snapshot-watermark cursors, bounded unit range reading, and unified UTF-8 message/argument slicing alongside `read_artifact`). Human approvals and `ask_user` prompts persist inside `session.interactions` and survive restarts. `WatchStream` fans out 19 bounded event types alongside read-only trajectory queries (`branches`, `turns`, `messagesPage`, `messageSummaries`, `toolFacts`, `usageQuery`, and lock-free `inspectSession`).

---

## Turn Execution and `BoundaryCommit`

![Solaris Agent turn execution and BoundaryCommit architecture](docs/diagrams/turn-execution.svg)

*Source: [docs/diagrams/turn-execution.html](docs/diagrams/turn-execution.html)*

Most subtle bugs in long-running agents come from concurrent mutations: a tool finishes while a user steers the turn, an inbox signal lands during streaming, or the process receives `SIGKILL` mid-batch.

Solaris eliminates those races by funneling every durable state transition through one serialized **`BoundaryCommit`** point:

1. Host directives (`submit`, `steer`, `interrupt`, `directive`, `cancel`) enter `Session Control` under short-lived state guards and route to the target conversation driver.
2. `ReActLoop` streams from the model provider and dispatches tool batches across `ToolScheduler`'s 5 concurrency lanes.
3. Asynchronous `postToInbox()` deliveries and HITL answers land in the sideband/interaction plane without mutating the in-flight prompt prefix.
4. At each safe step boundary, `ReActLoop` and drained sideband signals commit atomically through `BoundaryCommit` into the append-only `SessionJournal v8`, after which `WatchStream` broadcasts ordered updates.
5. On crash recovery (`openSession`), two-phase replay reconciles any uncommitted tool calls, interrupted compaction, or in-flight `subtree-close` barriers into a valid, resumable state.

---

## Four-Language Source Architecture (Strict L5 -> L0 DAG)

![Solaris Agent six-layer strict acyclic source DAG](docs/diagrams/source-dag.svg)

*Source: [docs/diagrams/source-dag.html](docs/diagrams/source-dag.html)*

TypeScript, Python, Rust, and Go each follow native idioms rather than translating another language line-for-line, yet all four enforce the same 6-layer acyclic dependency hierarchy verified by automated static checks:

- **Zero upward imports, zero strongly connected components (SCCs)** from `L5` down to `L0`.
- **L2 / L4 decoupling**: `storage/` and `llm/` stay pure infrastructure (journal records, lease locks, streaming codecs, raw token estimators). Context calibration, compaction heuristics, and execution orchestration belong strictly to `L4 runtime/`.
- **Strict encapsulation at L5**: `server/ -> session/ -> observation/` has no reverse edges. Internal journals, surface snapshots, and lock handles remain private (`_journal` in Python, crate-private modules in Rust, non-exported internals in TypeScript, compiler-enforced `go/internal/` with 11 opaque handles in Go); downstream applications depend solely on the public package root.

---

## Where Solaris Fits Best

Because Solaris provides durable execution rather than a fixed UI or prompt template, it adapts cleanly across production domains:

- **Coding Agents & Automated Engineering**: Concurrent read/search tools with serialized file writes (`ToolScheduler` lanes), `rewind()` / `forkSession()` to explore alternative patches, `TaskBoard` tracking, and `SIGKILL`-safe recovery for long test/build loops.
- **DevOps, SRE & Incident Response**: Event-driven conversations triggered via `postToInbox()` from alerts, read-only diagnostics running in parallel before destructive remediations pause behind `tool_approval` HITL gates, and full audit trails via `toolFacts` / `WatchStream`.
- **Deep Research & Document Synthesis**: Parent coordinators spawning specialized sub-conversations with distinct models and reasoning effort (`configure()`), selective closed-unit compaction keeping long multi-document traces within token budgets, and `read_artifact` / `recall_context` preventing silent context loss.
- **Enterprise Workflow & Compliance Operations**: Declarative `Profile` allowlists for models, tools, and `Agent Skills` (`agentskills.io`), hot surface narrowing via atomic `server.updateSurface()`, persistent human sign-off queues (`session.interactions`) that survive restarts, and per-session `usage-statistics@2.0.0` accounting.
- **Security Triage & Data Investigation**: Isolated `sideband` / `probe` inspections that analyze intermediate findings without polluting main conversation history or breaking Prefix KV cache, paired with deterministic `SessionInspector` replay for post-incident review.
- **Embedded Product Copilots**: Zero required runtime dependencies in TypeScript and Python (`dependencies = []`), feature-gated builds in Rust (`--no-default-features`, `rustls-no-provider`, `mcp`), and minimal core dependencies with a standalone optional `go/mcp` sub-module in Go, keeping in-process embedding lightweight across backend stacks.

---

## Native SDKs & Quickstart

TypeScript, Python, and Rust publish under `solaris-agent` (Python import `solaris_agent`, Rust crate `solaris_agent`); Go publishes with Semantic Import Versioning as `github.com/LordCasser/solaris-agent/go/v2` (`package solarisagent`) with standalone optional sub-module `github.com/LordCasser/solaris-agent/go/mcp/v2`:

| Language | Registry / Install | Runtime Baseline | Core Runtime Deps | Documentation |
| --- | --- | --- | --- | --- |
| **TypeScript** | `npm install solaris-agent` ([npm](https://www.npmjs.com/package/solaris-agent)) | Node.js `>= 24.0.0`, native ESM | Zero required (`@modelcontextprotocol/sdk` optional peer) | [EN](typescript/README.md) · [中文](typescript/README.zh-CN.md) |
| **Python** | `pip install solaris-agent` ([PyPI](https://pypi.org/project/solaris-agent/)) | Python `>= 3.12`, native `asyncio` | Zero required (`[aiohttp]`, `[mcp]` optional extras) | [EN](python/README.md) · [中文](python/README.zh-CN.md) |
| **Rust** | `cargo add solaris-agent` ([crates.io](https://crates.io/crates/solaris-agent)) | Rust `>= 1.89`, Edition 2024, `tokio` | Feature-gated (`default-tls`, `rustls-no-provider`, `mcp`) | [EN](rust/README.md) · [中文](rust/README.zh-CN.md) |
| **Go** | `go get github.com/LordCasser/solaris-agent/go/v2@v2.0.1` | Go `>= 1.24.0`, stdlib concurrency | Minimal core deps (`github.com/LordCasser/solaris-agent/go/mcp/v2` optional sub-module) | [EN](go/README.md) · [中文](go/README.zh-CN.md) |

### Minimal TypeScript Example

Install via `npm install solaris-agent` and import from `'solaris-agent'` directly:

```ts
import { createAgentServer, defineProfile, defineTool } from 'solaris-agent';

const lookupStatus = defineTool<{ service: string }>({
  name: 'lookup_status',
  description: 'Check health status of a target service',
  parameters: {
    type: 'object',
    properties: { service: { type: 'string' } },
    required: ['service'],
  },
  execute: async ({ service }) => ({ service, healthy: true }),
});

const opsProfile = defineProfile({
  id: 'ops-assistant',
  instructions: 'Verify service health before summarizing findings.',
  models: { default: 'openai/gpt-4o', allowed: ['openai/gpt-4o'] },
  tools: ['lookup_status'],
  retention: 'persistent',
  completion: { mode: 'open' },
});

const server = await createAgentServer({
  dataDir: './data/solaris',
  providers: [{
    id: 'openai',
    type: 'chat-completions',
    baseUrl: 'https://api.openai.com/v1',
    auth: { scheme: 'bearer', credentialRef: 'OPENAI_API_KEY' },
    models: [{ id: 'gpt-4o', contextTokens: 128_000, maxOutputTokens: 16_384 }],
  }],
  profiles: [opsProfile],
  registeredTools: [lookupStatus],
  resolveCredential: ref => process.env[ref] ?? '',
});

const session = await server.createSession({ profileId: 'ops-assistant' });
try {
  const main = session.conversations.get('main')!;
  await main.submit('Check the payment gateway status');
  await session.whenIdle();
} finally {
  // close() releases in-process handles; persisted sessions remain openable via openSession()
  await session.close();
  await server.close();
}
```

See [typescript/README.md](typescript/README.md), [python/README.md](python/README.md), [rust/README.md](rust/README.md), and [go/README.md](go/README.md) for full language-specific examples and exported API tables.

---

## Versioning and Compatibility

Current spec baseline: **`2.0.0`**

- Starting at **`1.0.0`**, Solaris Agent follows strict 3-segment Semantic Versioning (`MAJOR.MINOR.PATCH`) across all four SDK packages and all 12 common schemas: minor and patch releases (`X.y.z`) maintain backward compatibility within the same major line; breaking changes land on major boundaries (`2.0.0`) — see [CHANGELOG.md](CHANGELOG.md) for the `2.0.0` clean-architecture migration guide and historical `1.x` notes.
- **`MAJOR.MINOR` aligns with the shared root spec baseline** (all four languages bump together to `MAJOR.MINOR.0` when shared contracts or schemas change). When the root spec has not changed, language-specific bug fixes increment **only that language's `PATCH`** independently (`2.0.1`, `2.0.2`, ... via `<lang>/vX.Y.Z` tags, or aligned `vX.Y.Z` when all four languages share the same patch). Each common schema carries an independent version and only bumps when its wire structure or observable semantics change.
- For full release history, `0.x`/`1.x` upgrade notes, and historical version-to-schema mappings, see [CHANGELOG.md](CHANGELOG.md) and [docs/release.md](docs/release.md).

### Package Version Mapping

| Spec Baseline | TypeScript (`solaris-agent`) | Python (`solaris-agent`) | Rust (`solaris-agent`) | Go (`.../go/v2` & `.../go/mcp/v2`; `1.x` without `/v2`) |
| --- | --- | --- | --- | --- |
| `2.0.0` | `2.0.1` | `2.0.1` | `2.0.1` | `2.0.1` |
| `2.0.0` | `2.0.0` | `2.0.0` | `2.0.0` | `2.0.0` |
| `1.5.0` | `1.5.0` | `1.5.0` | `1.5.0` | `1.5.0` |
| `1.4.0` | `1.4.0` | `1.4.0` | `1.4.0` | `1.4.0` |
| `1.3.0` | `1.3.0` | `1.3.0` | `1.3.0` | `1.3.0` |
| `1.2.0` | `1.2.0` | `1.2.0` | `1.2.0` | `1.2.0` |
| `1.1.0` | `1.1.1` | `1.1.1` | `1.1.1` | `1.1.1` |
| `1.1.0` | `1.1.0` | `1.1.0` | `1.1.0` | `1.1.0` |
| `1.0.0` | `1.0.0` | `1.0.0` | `1.0.0` | `—` |

Aligned release tags follow `v2.0.1`, `go/v2.0.1`, and `go/mcp/v2.0.1`; subsequent single-language bugfix patches use `typescript/vX.Y.Z`, `python/vX.Y.Z`, `rust/vX.Y.Z`, and `go/vX.Y.Z` + `go/mcp/vX.Y.Z`.

### Common Schema Version Mapping

| Spec Baseline | Schema ID | Schema Version | Specification |
| --- | --- | --- | --- |
| `2.0.0` | `async-execution-engine` | `2.0.0` | [spec](openspec/specs/async-execution-engine/spec.md) |
| `2.0.0` | `context-compaction` | `2.0.0` | [spec](openspec/specs/context-compaction/spec.md) |
| `2.0.0` | `conversation-delegation` | `1.0.0` | [spec](openspec/specs/conversation-delegation/spec.md) |
| `2.0.0` | `conversation-runtime` | `2.0.0` | [spec](openspec/specs/conversation-runtime/spec.md) |
| `2.0.0` | `human-interaction` | `1.0.0` | [spec](openspec/specs/human-interaction/spec.md) |
| `2.0.0` | `model-catalog` | `2.0.0` | [spec](openspec/specs/model-catalog/spec.md) |
| `2.0.0` | `session-configuration` | `2.0.0` | [spec](openspec/specs/session-configuration/spec.md) |
| `2.0.0` | `session-service` | `2.0.0` | [spec](openspec/specs/session-service/spec.md) |
| `2.0.0` | `sideband-and-collaboration` | `1.0.0` | [spec](openspec/specs/sideband-and-collaboration/spec.md) |
| `2.0.0` | `timeline-branches` | `2.0.0` | [spec](openspec/specs/timeline-branches/spec.md) |
| `2.0.0` | `tool-conversations` | `2.0.0` | [spec](openspec/specs/tool-conversations/spec.md) |
| `2.0.0` | `usage-statistics` | `2.0.0` | [spec](openspec/specs/usage-statistics/spec.md) |

---

## Documentation & Verification

- **Kernel Reference Manual (v2.0.0)**: [docs/manual/README.md](docs/manual/README.md) (10-chapter guide from storage/locking to HITL and multi-agent collaboration)
- **Architecture & Living Design Docs**: [docs/design/README.md](docs/design/README.md) · [docs/README.md](docs/README.md) · [docs/diagrams/README.md](docs/diagrams/README.md)
- **Cross-Language Specifications**: [openspec/README.md](openspec/README.md)
- **Development, Testing & Release**: [docs/development.md](docs/development.md) · [docs/release.md](docs/release.md) · [docs/implementation-matrix.md](docs/implementation-matrix.md) · [CHANGELOG.md](CHANGELOG.md)

Local verification commands:

```sh
# Release baseline & schema alignment
python/.venv/bin/python scripts/check-release.py

# TypeScript (requires Node.js >= 24)
cd typescript && PATH=/opt/homebrew/bin:$PATH npm run check && PATH=/opt/homebrew/bin:$PATH npm test

# Python
cd python && .venv/bin/python -m pytest -q tests

# Rust (clean rust/target/ after verification while preserving Cargo.lock)
cd rust && cargo test --locked --all-targets && cargo test --all-features

# Go (GOWORK=off validates core module isolation without go/mcp)
cd go && GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./... && GOTOOLCHAIN=local go test -race -count=1 ./mcp/...
```

## License

Apache License 2.0. See [LICENSE](LICENSE).
