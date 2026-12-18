# Solaris Agent for TypeScript

English | [简体中文](README.zh-CN.md)

`solaris-agent` (`2.0.0`) is the native Node.js in-process SDK for the **Solaris Agent** runtime substrate. It targets **Node.js `>= 24.0.0`** using native ESM with zero required third-party runtime dependencies.

Host applications declare their own model catalog, domain tools, `Agent Skills`, and `Profile` policies through the package root, then assemble any agent pattern (single-shot structured workers, interactive assistants, autonomous coding terminals, deterministic multi-stage pipelines, multi-specialist swarms, event-driven daemons, or human-in-the-loop approval flows) without embedding an opinionated HTTP server or IAM layer. See the [root README](../README.md) for architecture diagrams and domain fit, the [Kernel Reference Manual (v1.0.0)](../docs/manual/README.md) for layer-by-layer usage, [root OpenSpec](../openspec/README.md) for cross-language contracts, and [typescript/openspec/](openspec/README.md) for TypeScript-specific implementation rules.

---

## Requirements & Verification

`package.json` declares `"engines": { "node": ">=24.0.0" }` because [src/storage/lock.ts](src/storage/lock.ts) uses Node 24's built-in `node:sqlite` for cross-process exclusive locking. On machines where the default `PATH` points to an older Node release, prepend Node 24+ to `PATH`:

```sh
cd typescript
PATH=/opt/homebrew/bin:$PATH npm ci
PATH=/opt/homebrew/bin:$PATH npm run check
PATH=/opt/homebrew/bin:$PATH npm test
PATH=/opt/homebrew/bin:$PATH npm run test:package
```

- `npm run build`: compiles TypeScript into `dist/` and copies all 8 prompt Markdown assets from `src/runtime/prompts/` into `dist/src/runtime/prompts/`.
- `npm run check`: strict `tsc --noEmit` type verification.
- `npm test`: builds and runs the full `node --test dist/test/*.test.js` suite (including the 6-layer DAG / 0-SCC static guard and real child-process `SIGKILL` crash-recovery tests).
- `npm run test:package`: runs [scripts/check-package.mjs](scripts/check-package.mjs), packing an actual `.tgz`, installing it outside the source tree, and validating ESM runtime consumption, strict TypeScript type resolution, and frozen negative assertions.

---

## Quickstart

Install from npm:

```sh
npm install solaris-agent
# Optional MCP stdio client peer dependency:
npm install @modelcontextprotocol/sdk
```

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
  await main.submit('Check the payment gateway health');
  await session.whenIdle();
} finally {
  // close() releases in-process handles; persisted sessions remain openable via openSession()
  await session.close();
  await server.close();
}
```

---

## Runtime Capabilities (`2.0.0`)

- **Four-verb lifecycle & unified five-verb handle**: `close()` releases in-process handles (`AgentServer`, `Session`, `SessionInspector`, `SkillLoader`, `VolumeLock`) and is absent on `ConversationHandle`; `cancel()` stops in-flight work while keeping `persistent` conversations open; `terminate()` (`conversations.terminate(id)` / `conv.terminate()` / builtin `conversation_terminate`) permanently ends a non-root subtree on the current branch through resumable `<= 512 KiB` batched commits and a `subtree-close:<targetId>` barrier (root guarded with `409 cannot-close-root`), freeing `maxOpenChildren` slots; `deleteSession()` deletes idle persisted data. `ConversationHandle` exposes `submit`, `steer`, `interrupt`, `directive`, and `cancel`, paired with structured `configure()`, foreground-default `session.resume(id?)`, single-lock atomic `session.resumeAll()`, `postToInbox()`, and zero-polling `whenIdle()`.
- **Three native protocols, bounded upstream error diagnostics, live binding fallback & host model error policy**: Built-in `chat-completions`, stateless `openai-responses` (`store: false`), and `anthropic-messages` (four cache breakpoints and provider-scoped thinking signatures), with per-model transport overrides (`resolveEffectiveProvider`), optional HTTP(S) proxy via `createDefaultProtocol({ proxy })`, `Profile.limits.modelRetry`, closed 16-member `INVALID_STREAM_REASONS`, structured SSE `provider_protocol_error` -> retryable `transport` (`sse-error-token`), bounded unredacted upstream error diagnostics (`<= 4096` UTF-8 bytes via `publicDiagnostics`, HTTP 407 zero-detail fast-return, `invalid_request` overflow classifier parity) plus in-memory bounded `ModelError.raw` (`UpstreamRawError`, `<= 64 KiB` raw body / full parsed `json` / credential-scrubbed `cause`), protocol-aware `estimateInputTokens`, and runtime-only `AgentServerOptions.modelErrorPolicy` (`'default'` or synchronous callback across all 4 request purposes `turn | sideband | probe | compaction` with hard safety ceilings and fail-closed `400 invalid-model-error-policy`). `server.modelDefaults()` exposes an `O(1)` frozen secret-free snapshot (including `fallbackEffort`); `bindingFallback` supports `'fallback'`, `'strict'`, or a synchronous callback; `server.profiles()` rejects with `503 server-closed` after shutdown; `server.updateSurface(patch)` performs atomic live surface narrowing.
- **Schema v8 persistence, projection-time `<unit_spine>`, 3-mode local `recall_context` & Layers 1-5**: Append-only `SESSION_SCHEMA_VERSION = 8` and `implementationHash` v8 (`delegation.maxOpenChildren`) with sidecar dense index `INDEX_VERSION = 8` (`journal-dense-v8`) for `O(working_set)` cold open. Unified Schema v8 `CompactionViewRecord` (`kind`, `summaryId`, `startUnitId`/`endUnitId`, leaf-only `unitRanges`, optional absorbed `summaryRanges`) projects XML-escaped `<compacted_context>` anchors with proportionally capped projection-time `<unit_spine>` indices and constant Layer 4a `<recall_context>` guidance. Built-in `recall_context` is 100% pure local and deterministic with zero auxiliary LLM calls (removing legacy `recall.synthesis` and `'recall'` sampling purpose), offering flat-schema Search (zero-regex pure-codepoint CJK/identifier tokenizer + 64-bit integer BM25F + watermark cursor `rc1`), Range (`in_active_context` stubs + 4-rung safety valve), and lossless UTF-8 MessageSlice (`p1.` continuations & authoritative `callId` arguments) bounded by `Profile.context.recall.{ maxPageBytes, spineMaxBytes }`. Also includes 12 native `role: 'event'` kinds, `SidebandCommit.recordEvent`, 8 built-in collaboration tools (`conversation_{spawn, configure, cancel, terminate, observe, ask, delegate, send}`), decoupled `delegation:<callRef>` waits, 5-lane `ToolScheduler`, in-memory `SkillLoader` (`agentskills.io`), durable HITL `session.interactions`, decoupled `WatchStream` (`session-service@1.2.0`: L5.0 `WatchHub`, 19-discriminant `WATCH_EVENT_TYPES`), `usage-statistics@2.0.0`, and lock-free `inspectSession`.

---

### Deferred tool and skill discovery (`tool-conversations@1.3.0`)

In `auto` mode, the main request includes a bounded catalog of eligible deferred tools (single-line descriptions truncated to 256 UTF-8 bytes); catalogs over 6,144 UTF-8 bytes fall back to greedily bounded group counts. Set `toolPool.discovery: 'always'` for constant search guidance as tool groups connect. `search_tools` exposes a flat provider-compatible object schema: `search_tools({ query, group?, limit? })` filters by optional exact group ID and ranks before returning up to 20 entries plus `totalMatched`; a case-sensitive canonical name or unique exact MCP short name also admits that tool. Use `search_tools({ names: [...] })` to admit up to 20 canonical names in order atomically. Scripts that used fuzzy queries to activate tools should switch to exact names. Only the receipt's `admitted` names gain schemas and usage prompts in the following request (pre-1.3.0 journals without `admitted` retain legacy `discovery.candidates` replay fallback). `search_skills` uses the same ranking before paging its eligible catalog. See the [shared change](../openspec/changes/archive/2026-12-12-separate-discovery-and-admission/proposal.md).

## Public Exports (`src/index.ts`)

The package root `solaris-agent` (`dist/src/index.js` + `dist/src/index.d.ts`) exposes only stable assembly and control surfaces; internal `Journal` classes and storage internals remain private:

| Category | Key Exported Symbols | Role |
| --- | --- | --- |
| **Server & Session** | `createAgentServer`, `Session`, `SessionInspector`, `SESSION_SCHEMA_VERSION`, `resolveSingleToolOutputLimit`, `resolveToolOutputLimit`, sizing constants | Validates/freezes host config, acquires dual-scope locks, returns `AgentServer`; supports `openSession`, `forkSession`, `deleteSession`, `listSessionSummaries`, lock-free `inspectSession`, `modelDefaults`, `profiles`, `updateSurface`, and read-only trajectory APIs. |
| **Agent Skills** | `createSkillLoader`, `parseSkillMarkdown`, `parseSkillDir`, `discoverSkills`, `isValidSkillId`, `isValidSkillPattern`, `matchesSkillPattern` | In-memory live `SkillLoader` (multi-root, `transform`, `staticSkills`, singleflight `reload()`, debounced `lstat` watcher) and zero-dependency `agentskills.io` parsers. |
| **Protocols & Estimation** | `defaultProtocol`, `createDefaultProtocol`, `chatCompletions`, `openaiResponses`, `anthropicMessages`, `estimateInputTokens` | Three built-in streaming protocols, optional proxy routing (`createDefaultProtocol({ proxy })`), and protocol-aware input token estimation. |
| **Declarations & Constants** | `defineProfile`, `defineTool`, `defineMcpTools`, `McpToolSource`, `validateProvider`, `resolveEffectiveProvider`, `modelBindingHash`, `splitModel`, `RESERVED_TOOL_NAMES`, `COLLABORATION_TOOL_NAMES`, `RUNTIME_EVENT_KINDS`, `PERSISTENT_RUNTIME_EVENT_KINDS`, `TRANSIENT_RUNTIME_EVENT_KINDS`, `LAYER7_NOTICE_NAMES`, `WATCH_EVENT_TYPES`, `DEFAULT_WATCH_QUEUE_ITEMS`, `MIN_WATCH_QUEUE_ITEMS`, `MAX_CONFIGURED_WATCH_QUEUE_ITEMS`, `DEFAULT_WATCH_QUEUE_BYTES`, `MIN_WATCH_QUEUE_BYTES`, `MAX_CONFIGURED_WATCH_QUEUE_BYTES`, `MAX_PARTIAL_OUTPUT_TEXT_BYTES`, `MAX_PARTIAL_OUTPUT_REASONING_BYTES`, `MAX_PARTIAL_OUTPUT_BLOCKS`, `DEFAULT_RECALL_MAX_PAGE_BYTES`, `MIN_RECALL_MAX_PAGE_BYTES`, `MAX_RECALL_MAX_PAGE_BYTES`, `DEFAULT_RECALL_SPINE_MAX_BYTES`, `MAX_RECALL_SPINE_MAX_BYTES`, `intersectGroupPatterns` | Declares `ProfileDefinition` (with `RecallOptions`), multi-protocol providers, native tools, bounded `WatchStream` / cancelled-turn `partialOutput` / recall pagination & spine constants, and optional stdio MCP sources (`@modelcontextprotocol/sdk` peer installed on demand). |
| **Errors & Recovery Policy** | `ServiceError`, `ModelError`, `RETRYABLE_MODEL_CODES`, `TRANSPORT_SOURCES`, `INVALID_STREAM_REASONS`, `DEFAULT_MODEL_ERROR_POLICY` | Typed error classes with stable codes, HTTP status mappings, bounded structured diagnostics (`<= 4096` UTF-8 byte unredacted `upstream.message`), in-memory `UpstreamRawError` passthrough, and host `modelErrorPolicy` default constant. |
| **Public Handles & DTO Types** | `AgentServer`, `AgentServerOptions`, `ModelDefaultsSnapshot`, `BindingFallbackPolicy`, `UpstreamRawError`, `DefaultModelErrorDecision`, `ModelErrorDecision`, `ModelErrorSnapshot`, `ModelErrorContext`, `ResolveModelErrorPolicy`, `ModelErrorPolicy`, `PartialOutputBlock`, `TurnPartialOutput`, `RecallOptions`, `ConversationHandle`, `ConversationRegistryHandle`, `ConfigureConversationPatch`, `ConfigureConversationResult`, `ResumeResult`, `PostToInboxOptions`, `PostToInboxResult`, `InteractionChannel`, `SidebandSpec`, `ProbeResult`, `WatchEvent`, `WatchEventType`, `WatchServerOptions`, `WatchOptions`, `ConversationWatchOptions`, `WatchStream`, `StorageOptions`, `UpdateSurfacePatch`, `SkillLoader` | Complete strict TypeScript definitions without leaking internal implementation types. |

---

## Six-Layer Acyclic Source Architecture

Source code lives under [src/](src/README.md) in a strict 6-layer DAG enforced by automated static tests (`0` upward imports, `0` SCCs including `import type` edges). Every directory maintains a local `README.md`:

| Layer | Modules | Responsibilities |
| --- | --- | --- |
| **L0** | [src/errors/](src/errors/README.md), [src/util/](src/util/README.md) | `ServiceError` / `ModelError`, closed diagnostic enums, canonical JSON, injectable clock, `raceWithAbort` (`async.ts`). |
| **L1** | [src/definitions/](src/definitions/README.md), [src/records/](src/records/README.md) | `Profile` / `Provider` / `Tool` / `Skill` validation and Schema v8 orthogonal record keyspace (zero I/O). |
| **L2** | [src/storage/](src/storage/README.md), [src/llm/](src/llm/README.md) | Declarative layout, `node:sqlite` dual-scope locks, lazy async `Journal`, v8 dense index, `fork`; decoupled `sse` / `usage` / `projection` / `wire` / 3 protocols -> `estimate.ts`. |
| **L3** | [src/surface/](src/surface/README.md) | Immutable `HostSurfaceSnapshot`, `concurrency.ts`, `modelDefaults()`, `bindingFallback`, `SkillLoader`, `ToolPool`, `implementationHash` v8. |
| **L4** | [src/runtime/](src/runtime/README.md) ([prompts/](src/runtime/prompts/README.md), [tools/](src/runtime/tools/README.md), [scheduler/](src/runtime/scheduler/README.md), [context/](src/runtime/context/README.md), [collaboration/](src/runtime/collaboration/README.md), [execution/](src/runtime/execution/README.md)) | 8 bundled prompt assets, tool execution gate & MCP source, 5-lane scheduler, 8-layer context + compaction/recall, sideband & 8 collaboration tools, 11-phase `ReActLoop`, two-phase recovery. |
| **L5** | [src/observation/](src/observation/README.md) -> [src/session/](src/session/README.md) -> [src/server/](src/server/README.md) | Read-only trajectory/usage & L5.0 `WatchHub` / configurable 19-type `WatchStream` (filtering + causal-barrier `coalesceDeltas`); private-journal session facade & 5-verb handles (with `ConversationHandle.watch`); `AgentServer` lifecycle (`AgentServerOptions.watch`) & atomic `updateSurface`. |

Supporting directories:
- [openspec/](openspec/README.md): TypeScript native runtime spec and language-specific implementation records.
- [examples/](examples/README.md): Minimal `node:http` HTTP/SSE and HITL reference delivery layer (excluded from npm tarball).
- [scripts/](scripts/README.md): Out-of-tree tarball verification and benchmark scripts.
- [test/](test/README.md) and [test/fixtures/](test/fixtures/README.md): Unit, integration, DAG static guard, and real `SIGKILL` recovery tests.

---

## Versioning & License

- **Version**: `2.0.0` (SemVer compatibility policy and release history live in [root README](../README.md#versioning-and-compatibility) and [CHANGELOG.md](../CHANGELOG.md)).
- **License**: Apache License 2.0. See [LICENSE](LICENSE).
