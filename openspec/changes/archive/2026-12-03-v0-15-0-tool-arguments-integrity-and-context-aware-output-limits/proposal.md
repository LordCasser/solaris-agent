# Change: v0.15.0 Tool Call Arguments Integrity, Anthropic Replay Hardening, and Context-Percentage-Aware Output Limits

## Why

Production usage in Grow v3 (`solaris-agent v0.14.0`, Anthropic Messages protocol with `magpie/glm-5.4` on a 200K-token context) exposed one **P0 correctness bug** and one **P1 architectural limitation** that require synchronized cross-language fixes:

1. **P0 — Destructive 4,096-character slicing of historical `toolCalls[].arguments` + silent `{}` collapse on Anthropic wire replay**:
   - Python (`runtime/execution/sampling.py`) and Rust (`runtime/execution/sampling.rs`) truncate `conv:<cid>:msg:<idx>.toolCalls[].arguments` at 4,096 characters via raw substring slicing. Any tool call whose arguments exceed 4 KiB (such as `write(file_path="/tmp/poc/poc.c", content="...16KB...")` or a 9 KB shell heredoc) is persisted as **malformed half-cut JSON**.
   - On the next turn, Rust's and TypeScript's `anthropic-messages` adapters fail `JSON.parse` on that truncated string and silently fall back to `input: {}`. The model observes itself calling `write({})`, believes it omitted the arguments, loops 19× rewriting the file, suffers few-shot pollution into genuinely emitting `write({})`, and abandons `write`. Meanwhile `chat-completions` and `openai-responses` replay invalid half-cut JSON strings in conversation history.
   - Furthermore, TypeScript (`runtime/execution/dispatch.ts`) replaces any `> 64 KiB` `write`/`edit` arguments with a bare `{"argumentsRef":"...","bytes":N}` stub that hides key scalar fields like `file_path`, and naive verbatim duplication in `BatchAdmit` risks `413 record-too-large` on large parallel batches.
   - Model-generated `edit`/`write`/`apply_patch` tool calls within normal model output sizes (up to `256 KiB` serialized) MUST NEVER be truncated in conversation history.

2. **P1 — Hardcoded `MODEL_OUTPUT_BYTES = 8192` aggressively truncates ordinary tool outputs**:
   - All three languages hardcode both domain tool output projection and `read_artifact` paging to `8,192` UTF-8 bytes (`8 KiB`). Reading a modest 194-line (`8,975 B`) source file immediately spills to `artifactRef` and forces extra `read_artifact` round-trips.
   - The `artifactRef` truncation mechanism was designed strictly as a **safety backstop** against a single huge tool output consuming the entire model context window — not as a tight 8 KiB throttle on 128K–1M-token models.
   - Tool output inline limits and `read_artifact` page limits should automatically scale as **`10%` of the active model's `contextTokens`** (with sensible floor/ceiling/batch bounds and a larger `64 KiB` fallback when `contextTokens` is unavailable), with optional `Profile.context` tuning excluded from `implementationHash` v6.

## What Changes

1. **`tool-conversations@0.12.0` (`openspec/specs/tool-conversations/spec.md`)**:
   - **Historical `toolCalls[].arguments` integrity**:
     - Eliminate raw character slicing in Python and Rust completely.
     - Keep `call:<ref>.rawArguments` offload threshold unchanged at `64 KiB` (`> 64 KiB` offloaded to `artifacts/<sha256>.json`, `> 1 MiB` oversized) for full `v0.12.0` compatibility, while aligning Python and Rust to measure serialized JSON bytes (closing the 6× `\u0000` expansion exploit).
     - Keep `conv:<cid>:msg:<idx>.toolCalls[].arguments` **100% verbatim** up to `MESSAGE_TOOL_ARGUMENTS_INLINE_BYTES = 256 KiB` (`262,144` serialized inner JSON bytes per call), bounded per batch by `BATCH_MESSAGE_ARGUMENTS_BUDGET_BYTES = 384 KiB` and actual Commit 1 / `BatchAdmit` row headroom below `896 KiB`, so model-generated `edit`/`write`/`apply_patch`/`bash` calls up to `256 KiB` (~64K tokens) are never truncated and `BatchAdmit` never hits `413 record-too-large`.
     - Only above those bounds (or `> 1 MiB` oversized), serialize a deterministic **valid JSON summary object** (Tier-1 strictly `<= 8 KiB` serialized, with automatic Tier-2 minimal fallback ~130 B under extreme parallelism) preserving top-level short scalar fields (e.g., `file_path`, `command`, `path`) in UTF-8 code-point order plus explicit metadata (`_argumentsTruncated: true` or `_argumentsOversized: true`, `_totalBytes`, `_omittedFields`, `_artifactRef?`), or `{"_invalidJsonArguments": true, "_totalBytes", "_preview", ...}` for huge invalid JSON / non-finite numbers.
   - **Context-percentage-aware tool output & `read_artifact` limits**:
     - Replace hardcoded `8,192` bytes with a deterministic IEEE-754 `f64` dynamic formula based on the active model's `contextTokens`: **`10%`** of `contextTokens` × `4 bytes/token` (`floor(contextTokens * 0.10 * 4.0)`), clamped to `[max(1_024, min(8 KiB, maxToolOutputBytes, contextTokens * 4)), maxToolOutputBytes]` (default ceiling `256 KiB` = `262,144` B), with standalone/missing-context fallback **`64 KiB`** (`65,536` B).
     - Bound `K > 1` parallel calls in a single batch by `batchCap = min(384 KiB, max(max(1_024, min(16 KiB, ceiling * K, contextTokens * 4)), floor(contextTokens * min(ratio * 2.0, 0.30) * 4.0)))`, giving each call `min(singleLimit, max(1_024, floor(batchCap / K)))`; halve text budget for `toModelParts` when persisting both `content` and `parts`; check `serializedInnerJsonBytes` everywhere (decoupling `errorContent` at `<= 8 KiB`) and bound Python/Rust `recall_context` verbatim output via `store_evidence` + `effectiveLimit` preview/continuation.
     - Scale built-in `read_artifact({ artifactRef, offset?, limit? })` default `limit`, clamp ceiling, complete-JSON `serializedInnerJsonBytes` hard cap, and continuation hints to the same dynamic `effectiveLimit` (keeping `{ value: page }` inline with strictly zero secondary artifact files).
     - Scale `load_skill` inline threshold to `min(max(32 KiB, effectiveLimit), max(1_024, floor(384 KiB / batchSize)))` and its overflow preview to `effectiveLimit`.
     - Eliminate redundant `call.schedule.content` / Python `call.schedule.parts` duplication on new `call:<ref>` writes (readers fall back `call.schedule.content ?? call.receiptContent`), budget entire physical rows (`<= 768 KiB`) for `PairReceipts` sibling ACKs and late scheduling materialization with single-item forward progress across all 3 languages, and protect TypeScript `FrozenRequest` (`request:<ref>`) via transparent `requestBody` offloading (`{ messages, tools?, scheduling?, schedulingHistory? }`) with warm-index `collectCodecRefs` and `forkSession` support.
2. **`conversation-runtime@0.8.0` (`openspec/specs/conversation-runtime/spec.md`)**:
   - Add two optional fields to `Profile.context`: `toolOutputContextRatio` (default `0.10`, range `(0, 0.5]`) and `maxToolOutputBytes` (default `262_144`, range `[4_096, 262_144]`), dual-gate validated at `defineProfile` & `createAgentServer`/`updateSurface` (`400 invalid-profile`, strict explicit `null`/`None` rejection), always canonicalized in surface descriptors (omitted equals `{}` equals explicit defaults -> `updateSurface.changed === false`), and excluded from `implementationHash` v6 (zero `409` on existing v6 sessions).
   - Update Layer 1/2 `load_skill` scheduling wording.
3. **`model-catalog@0.7.0` (`openspec/specs/model-catalog/spec.md`)**:
   - Harden `anthropic-messages` wire replay of historical `tool_use.input` across all 3 languages using strict finite RFC 8259 JSON parsing (rejecting `NaN`/`Infinity`/`1e999`) and UTF-16 lone-surrogate sanitization: empty/whitespace -> `{}`, valid JSON object -> parsed object, valid non-object JSON -> `{"_value": parsed}`, invalid/malformed/legacy-truncated/non-finite JSON -> `{"_raw": boundedUtf8Prefix(raw, 8192)}`. Never silently collapse non-empty malformed JSON to `{}`, retroactively healing already-persisted legacy v0.14.0 sessions.

## Impact

- **Version bump**: Overall SDK and all three packages (`typescript/`, `python/`, `rust/`) bump `0.14.0 -> 0.15.0`.
- **Shared schemas bumped**: `tool-conversations@0.12.0`, `conversation-runtime@0.8.0`, `model-catalog@0.7.0` (other 9 schemas unchanged).
- **Storage & compatibility**: `SESSION_SCHEMA_VERSION = 6`, derived `INDEX_VERSION` (TS `4`, Python `7`, Rust `7`), `MAX_RECORD_BYTES = 1 MiB`, `implementationHash` v6, and zero new third-party dependencies all remain unchanged. 100% compatible with existing `0.9.0`–`0.14.0` v6 session volumes (and retroactively protects legacy v0.14.0 sessions with broken 4096-char arguments on Anthropic wire replay).
