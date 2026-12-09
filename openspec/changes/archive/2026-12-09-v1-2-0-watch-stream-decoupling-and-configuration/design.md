# Design: v1.2.0 WatchStream Decoupling & Bounded Configuration

## Architectural Principles
1. **Zero silent data loss on subscribed events**: Do not add silent `delta` drop or separate unordered lanes that violate causal ordering (`delta(att=1) -> usage(att=1) -> attempt_retry -> delta(att=2) -> turn_completed`).
2. **Orthogonal, minimal closed loop**: Three independent mechanisms compose cleanly on a single per-observer FIFO causal queue:
   - **Event selection** (`includeTypes` / `excludeTypes`) decouples control-plane/audit subscribers from `delta` storms completely.
   - **Opt-in lossless coalescing** (`coalesceDeltas`) collapses high-frequency concurrent sub-agent `delta` bursts (e.g. 400/s across 4 sub-agents) into at most 1 queued slot per active conversation stream without losing a single character or violating per-conversation causal barriers.
   - **Bounded queue budget** (`maxQueueItems`, `maxQueueBytes`) gives streaming UIs safe headroom (`[1, 16_384]` items, `[1 KiB, 64 MiB]` bytes) while retaining `503 slow-observer` OOM protection.
3. **Strict two-level configuration precedence**:
   - `AgentServerOptions.watch` holds transport/backpressure defaults only (`maxQueueItems`, `maxQueueBytes`, `coalesceDeltas`)—never `includeTypes`/`excludeTypes`/`conversationId`, avoiding surprise breakage for shared callers of `session.watch()`.
   - Per-subscription `WatchOptions` overrides server defaults (`subscription ?? serverDefault ?? sdkDefault`). Explicit `false` on `coalesceDeltas` overrides server `true`.
   - Runtime-only: never serialized into `SessionJournal`, never part of `implementationHash` v7, not mutated by `updateSurface`.
4. **Canonical 19-discriminant vocabulary & uniform `snapshot` filtering**:
   - `snapshot`, `activity`, `delta`, `turn_started`, `turn_completed`, `turn_failed`, `turn_cancelled`, `conversation_state`, `conversation_binding`, `tool`, `usage`, `attempt_retry`, `tool_progress`, `interaction`, `task_board`, `compaction_started`, `compaction_settled`, `tools_changed`, `skills_changed`.
   - `∀ ev delivered by WatchStream: ev.type ∈ allowedTypes`. Omitting `"snapshot"` from `includeTypes` or including `"snapshot"` in `excludeTypes` skips frame-0 `snapshot` projection and enqueueing (while still checking `404 conversation-not-found` for explicit `conversationId`).
   - `"activity"` is accepted by filters in all 4 SDKs; TS skips `ctx.activity()` projection when no subscriber accepts `"activity"`.
5. **Per-Conversation-Stream Causal-Barrier Coalescing Algorithm**:
   - Stream identity 6-tuple: `(conversationId, turnId, requestRef, attempt, kind, blockIndex)` (strict null-vs-string equality on `turnId`, non-empty `conversationId`/`requestRef`, `attempt >= 1`, `kind ∈ {"text", "reasoning"}`, integer `blockIndex >= 0`, string `text`, no `commitSeq`).
   - Track `pendingDeltaByConv: Map<conversationId, slotSeq>` using a monotonic `headSeq` counter so `offset = slotSeq - headSeq` stays O(1) invariant across circular buffer growth.
   - Barrier invalidation:
     - Any non-coalesced event for `cid` clears/replaces `pendingDeltaByConv[cid]`.
     - Any session-wide event (`conversationId` absent/empty) clears all of `pendingDeltaByConv`.
     - Popping a slot removes its `pendingDeltaByConv` entry so delivered events are never mutated.
   - Check coalescing eligibility **before** `count >= maxQueueItems` (coalescing adds 0 slots), and check `queuedBytes + addedBytes > maxQueueBytes` **before** mutating the queued item.
   - Amortized O(1) string concatenation (`chunks: string[]` joined on pop in TS/Python/Go, `String::push_str` in Rust) + O(len(newText)) UTF-8 JSON byte delta:
     `addedBytes = (jsonStringUTF8Bytes(newText) - 2) + (decimalDigits(newSeq) - decimalDigits(prevSeq))`.
6. **Lock-Free Type-Bitmask Fast-Path & Lock Ordering**:
   - `WatchHub` maintains 19-slot observer refcounts under `WatchHub.mu` and publishes the union 19-bit `activeTypeMask` atomically (`atomic.Uint32` in Go, `AtomicU32` in Rust, plain integer in TS/Python).
   - L4 `WatchEventSink` exposes `hasSubscribersFor(eventType)` (1 atomic load, zero locks).
   - Sampling loops MUST still run `deltaTracker` (`blockIndex`/`sequence`) and set `hadDelta = true` even when `hasSubscribersFor("delta") == false`, preserving `modelRetry.retryOnMidStream` and `attempt_retry.hadDelta`.
   - Strict lock order unchanged: `SessionCore.mu -> WatchHub.mu -> ObserverEntry.mu -> Broadcaster.mu`.
7. **Uniform `lastCommitSeq` Invariance**:
   - Every observer initializes `lastDeliveredSeq = 0` and advances it ONLY when `next()`/`Next()` delivers an event carrying a non-negative integer `commitSeq`. Unread frames (including unread `snapshot`) and filtered-out committed events never advance `lastCommitSeq`.
   - Frame-0 `snapshot` is always enqueued unconditionally even if its JSON size exceeds a small configured `maxQueueBytes`; subsequent pushes enforce `queuedBytes + evBytes <= maxQueueBytes` strictly.

## Cross-Language Public API Mapping (100% `1.x` Compatible)
- **TypeScript**: `WATCH_EVENT_TYPES`, `WatchEventType`, `WatchServerOptions`, `WatchOptions`, `ConversationWatchOptions`, `DEFAULT_WATCH_QUEUE_ITEMS`/`MIN_WATCH_QUEUE_ITEMS`/`MAX_CONFIGURED_WATCH_QUEUE_ITEMS`, `DEFAULT_WATCH_QUEUE_BYTES`/`MIN_WATCH_QUEUE_BYTES`/`MAX_CONFIGURED_WATCH_QUEUE_BYTES`, `AgentServerOptions.watch`, `Session.watch(options?)`, `ConversationHandle.watch(options?)`; internal L5.0 `WatchHub` extracted in `src/observation/watch.ts`.
- **Python**: `WATCH_EVENT_TYPES`, `WatchServerOptions`, `WatchOptions`, `DEFAULT_WATCH_QUEUE_*`/`MIN_WATCH_QUEUE_*`/`MAX_CONFIGURED_WATCH_QUEUE_*`, `create_agent_server(..., watch=...)`, `Session.watch(options=None, *, conversation_id=None, include_types=None, exclude_types=None, max_queue_items=None, max_queue_bytes=None, coalesce_deltas=None)`, `ConversationHandle.watch(...)`.
- **Rust**: `WATCH_EVENT_TYPES`, `WatchServerOptions`, `WatchOptions`, `DEFAULT_WATCH_QUEUE_*`/`MIN_WATCH_QUEUE_*`/`MAX_CONFIGURED_WATCH_QUEUE_*`, `AgentServerOptions.watch` + `.with_watch(...)`, `Session::watch(Option<&str>)` (preserved) + `Session::watch_with(WatchOptions)`, `ConversationHandle::watch()` + `ConversationHandle::watch_with(WatchOptions)`.
- **Go**: `WatchServerOptions`, `WatchOptions` (`IncludeTypes`, `ExcludeTypes`, `MaxQueueItems *int`, `MaxQueueBytes *int`, `CoalesceDeltas *bool`), `DefaultWatchQueueItems`/`MinWatchQueueItems`/`MaxConfiguredWatchQueueItems`, `DefaultWatchQueueBytes`/`MinWatchQueueBytes`/`MaxConfiguredWatchQueueBytes`, `AgentServerOptions.Watch`, `Session.Watch(ctx, opts)`, `ConversationHandle.Watch(ctx, opts)`; dynamic growable ring in `internal/observation/watch.go`.
