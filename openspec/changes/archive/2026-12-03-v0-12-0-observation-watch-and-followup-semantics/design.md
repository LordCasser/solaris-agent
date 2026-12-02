# Design: v0.12.0 Observation / WatchHub Enhancements, Binding-Only `followUp` Drain, and Rust `Send` Hardening

## 1. Non-Goals & Compatibility Invariants

- **`SESSION_SCHEMA_VERSION = 6` unchanged** and **derived `INDEX_VERSION` unchanged** (TS `4`, Python `7`, Rust `7`): all new observation metadata is either already present in `SecondaryMetaIndex` (`CallMeta`/`RequestMeta`/`MessageMeta`) or read from existing `call:<callRef>` / `attempt:*` journal records on demand.
- **Zero new third-party dependencies** (`python/pyproject.toml` retains `dependencies = []`, `rust/Cargo.toml` zero new crates, `typescript/package.json` zero runtime deps).
- **Model-facing `read_artifact` tool output stays untouched**: artifact provenance is a host-facing read-only observation capability (`artifactSource` + `ArtifactSlice.source`), never injected into the model's `read_artifact` JSON receipt (zero extra tokens, zero `<= 8192` byte budget impact).
- **Backward compatibility with `0.9.0`–`0.11.1` v6 sessions**:
  - Legacy TS v6 `call:<callRef>` records lacking top-level `callId` resolve `callId` via `call.schedule?.callId` and otherwise omit `callId` without error;
  - Legacy TS v6 `call.schedule` records lacking `delivered: true` still work seamlessly; newly delivered late scheduled calls persist `schedule.delivered = true` on `call:<callRef>` across all 3 languages;
  - Existing `toolFacts` / `toolFactsByRefs` callers default `includeArguments = false` (zero extra `artifacts/` disk I/O).

---

## 2. Pillar A — Binding-Only `Directive` & Post-Turn `followUp` Drain (`async-execution-engine@0.4.0`)

### 2.1 Unified State Machine Across TS, Python, and Rust

1. **Idle submission (`lifecycle === "idle"` and no active driver)**:
   - **FIFO guard**: If `control === "followUp"` and durable queued `pending-directive`s ALREADY exist for `cid`, append the new `followUp` behind the durable queue (preserving strict FIFO ordering across crash recovery) AND immediately schedule/trigger `drainFollowUps(cid)` across ALL 3 languages (matching Rust `commit.rs:584-586`) so the queue cannot strand in `idle`.
   - Otherwise, for `control ∈ {"followUp", "steer"}` or non-empty `interrupt`:
     - Apply binding deltas sequentially onto `conv.activeBinding` (including model-change `effort` clearing & `maxOutputTokens` clamping below; reconciling `BINDING_KEY` if `model` changed; in TS also applying `sessionQuota` / `nextMaxSessionTokens` if present).
     - **If `hasMessage === false` (binding-only)**:
       - Keep `lifecycle: "idle"`, do **NOT** allocate `turnId`, do **NOT** write `turn:*`, do **NOT** launch a turn loop;
       - Commit `[conversation, directive, ...(bindingReconcile?)]` atomically (emitting a timeline safe point when session-wide `pointReady` holds).
       - In TS, return `{ control, conversationId, requestId, branchId, accepted: true, lifecycle: 'idle', binding }` (`turnId` omitted!).
     - **If `hasMessage === true`**: launch a new `Turn` as today (`lifecycle: "active"`).
2. **Paused submission (`lifecycle === "paused"`)**:
   - Unchanged: non-empty `followUp`, `steer`, or `interrupt` (even binding-only!) resumes the paused turn with the updated binding (`lifecycle: "active"`).
   - Empty `interrupt([])` on `paused` remains `paused` without allocating or returning a bogus `turnId` (fixing Python `directive.py:656-679` & Rust `commit.rs:494-519`).
3. **Model-Change Normalization & Sequential Preflight (All 3 Languages Unified)**:
   - **Model-change normalization (preflight AND apply/drain in TS, Python, AND Rust)**: Whenever a directive changes `model` to `M_new` without explicitly specifying `effort` (or `maxOutputTokens`), BOTH preflight and `apply_binding_behaviors` (given the resolved target model catalog entry) MUST:
     - Clear incompatible inherited/profile-default `effort` if `M_new.reasoningEfforts` does not allow it (in Python & Rust, explicitly setting `"effort": None` / `json!(null)` or stripping so `profile.models.defaultEffort` fallback cannot re-inject an illegal effort into `validate_model_for_profile`!);
     - Clamp inherited `maxOutputTokens` to `min(inherited, M_new.maxOutputTokens)` when it exceeds `M_new.maxOutputTokens`.
   - **Sequential preflight projection**:
     - When preflighting `steer` / `interrupt`: project `conv.activeBinding` through pending `interrupt` / `steer` deltas only (never through queued `followUp`s).
     - When preflighting `followUp`: project `conv.activeBinding` through pending `interrupt` / `steer` deltas followed by already-queued `followUp` deltas in strict FIFO order, then merge the new directive's delta. This allows sequential `followUp([model: M2])` + `followUp([effort: 'high'])` to pass preflight cleanly even when `M1` does not support `'high'`.
   - **TS `nextBinding` clobber fix**: At boundary and drain apply time, TS MUST apply `item.reduced` delta sequentially onto the latest `activeConv.activeBinding` (using the same model-change normalization helper, plus applying `item.nextMaxSessionTokens` if present), NEVER blindly overwriting `activeConv.activeBinding` with a stale submission-time `item.nextBinding` snapshot.
4. **Post-turn / `resume()` / `recover()` drain (`drainFollowUps(cid)`)**:
   - **Double drift guard (P0-1)**: Guard `compatible === true` at **BOTH**:
     1. Inside `drainFollowUps(cid)` (early no-op if session closed/closing, `!compatible`, `conv.lifecycle !== "idle"`, or driver is running), **AND**
     2. At `when_idle()`'s `pending_idle` scan boundary in Python (`session.py:1136-1161`) and Rust (`session.rs:629-649`): if `!compatible`, skip collecting `pending_idle` completely so `when_idle()` returns immediately once no drivers are running instead of busy-looping; additionally, break out of `when_idle()`'s drain loop if a drain pass makes zero progress on an unexpected error.
   - **TypeScript `drainPromise` tracking (P0-2)**: In TS `ConversationTurnDriver`, `idleWaiters` is unused; `finishLoopCleanup(loop)` MUST synchronously assign `this.drainPromise` (cleared in its `finally`) BEFORE releasing control whenever scheduling post-turn drain (and similarly on idle FIFO-queued `followUp` drain), and BOTH `driver.whenIdle()` and `session.whenIdle()` MUST await `drainPromise` alongside `loopPromise` and `compaction.isInFlight()` so `await session.whenIdle()` NEVER returns before binding-only `followUp` absorption and safe-point emission commit!
   - Inside ONE single atomic commit lock (`commitMutex` / `with_state`):
     - Load all durable queued `pending-directive`s for `cid` in strict FIFO order (`sequence` / `order` ASC).
     - Remember `orig_model = conv.activeBinding.model`.
     - Loop from the head of the queue:
       - While `head` has **NO `message` behavior** (`hasMessage === false`):
         - Apply `head`'s binding delta onto `upd_conv.activeBinding` (with model-change normalization; in TS also applying `sessionQuota` / `nextMaxSessionTokens` if present; for empty `interrupt([])` racing turn completion, mark absorbed/included without changing binding or launching a turn);
         - Mark `head` settled (`included` in TS / `absorbed` in Python & Rust);
         - Pop `head` and continue.
       - If the next `head` **HAS `message`** (`hasMessage === true`):
         - Apply `head`'s binding delta + append user `message` + allocate ONE `turnId` + set `lifecycle = "active"` + clear `pauseReason`/`pauseNote` + write `turn(running)` + mark `head` settled;
         - Reconcile `BINDING_KEY` once if `upd_conv.activeBinding.model !== orig_model`;
         - Commit atomically and launch ONE turn for `(turnId, head.requestId)`.
       - If **NO `message` directive remains** (queue exhausted after absorbing `>= 1` binding-only directives, OR queue was empty):
         - Check for queued `wake === "always"` inbox events for `cid` when there is NO pending `ask_user` interaction for `cid`:
           - **Rust**: add this missing `wake == "always"` check to `drain_one_follow_up`, `when_idle`, and `recover_session` (matching Python & TS);
           - **TS**: drop the redundant `latest.retention === 'persistent'` gate on idle wakeable inbox and add `!hasPendingAskUser` (matching Python & Rust).
         - If a wakeable inbox event exists:
           - Keep the newly applied `upd_conv.activeBinding`, reconcile `BINDING_KEY` if `model` changed, set `lifecycle = "active"`, create ONE `turn(running)` (`event_<msgId[:12]>`), commit atomically, and launch the inbox turn!
         - Else if `absorbed_count > 0` (pure binding-only drain staying `idle`):
           - Reconcile `BINDING_KEY` if `upd_conv.activeBinding.model !== orig_model`;
           - Keep `upd_conv.lifecycle = "idle"`;
           - **Commit with `pointReady`-gated timeline safe-point emission** (`{ safePoint: true }` in TS / `commit_with_timeline_point(..., "conversation-turn")` in Python & Rust — emits a safe point iff session-wide `pointReady` holds, e.g. no other conversation is `active` or awaiting interaction);
           - After releasing lock: call `notify_state_change()` / `onStateChanged?.()`; emit ZERO `turn_started`/`turn_completed`/`conversation_state(active)` Watch events.
   - **`recover()` alignment**:
     - Fix Python (`recovery.py:395-403`) and Rust (`recovery.rs:480-490`) so `idle` conversations with queued pending directives or wakeable `wake: "always"` inbox are drained via an independent `if` (not `elif` after `added_receipts`).
     - Align TS `recover()` to sync durable queues and drain `idle` conversations with queued directives or wakeable inbox when `compatible === true`.
   - **`Session.resume()` on `idle`**:
     - When `conv.lifecycle === "idle"` and durable queued directives exist, invoke `drainFollowUps(cid)`. If all queued directives were binding-only (and no wakeable inbox exists), bindings are applied, safe point is emitted when `pointReady`, and conversation stays `idle` without launching a spurious turn.

### 2.2 Rust `Send` Future Guarantee
- Fix `rust/src/session/directive/control.rs:31-33`:
  ```rust
  let existing_drv = self.drivers.lock().unwrap().get(&cid).cloned();
  if let Some(existing_drv) = existing_drv {
      existing_drv.wait_until_stopped().await;
  }
  ```
- Add compile-time `fn assert_send<T: Send>(_: &T) {}` test in `rust/tests/` verifying EVERY public `async fn` across `AgentServer`, `Session`, `ConversationRegistry`, `ConversationHandle`, `SkillLoader`, `InteractionChannel`, `InteractionSubscription`, `WatchStream`, and optional `#[cfg(feature = "mcp")]` helpers (all 46 public async methods).

---

## 3. Pillar B — Tool Arguments, `callId`, and Async ReAct `schedule` Observability (`tool-conversations@0.11.0`, `session-service@0.12.0`)

### 3.1 Top-Level `callId` Persistence on `call:<callRef>`
- **Python & Rust**: already persist top-level `callId` on `call:<callRef>`.
- **TypeScript**: add optional `callId?: string` to `CallRecord` (`src/runtime/tools/records.ts`) and populate `callId: call.id` on every newly created `call:<callRef>` in `dispatch.ts` (keeping `parseCall` backward-compatible with legacy v6 records lacking `callId`, falling back to `call.schedule?.callId` on reads).

### 3.2 Unified Arguments Inspection & Cross-Language Encoding Normalization (P1-3)
Because on-disk offload formats differ by language (TS: JSON string `'{"argumentsRef":"<64-hex>","bytes":N}'` / `{ preparedRef, bytes }` & `'{"_oversizedBytes":N}'`; Python/Rust: `{ artifactRef, bytes }` wrapping `{"raw": ...}` & `argumentsOversized: true`), all 3 languages normalize via a dedicated helper BEFORE any `<= 4096` Watch check:
- **TS exact marker classification (MUST run before `<= 4096` check so internal markers NEVER leak into `WatchEvent(tool).rawArguments`)**:
  - Parse `call.rawArguments` as JSON object:
    - Exact keys `['argumentsRef', 'bytes']` with 64-hex `argumentsRef` and safe int `bytes > 65536` -> **offloaded** (`argumentsArtifactRef = argumentsRef`, `argumentsBytes = bytes`);
    - Exact key `['_oversizedBytes']` with safe int `_oversizedBytes > 1048576` -> **oversized** (`argumentsOversized = true`, `argumentsBytes = _oversizedBytes`);
    - Otherwise -> **inline** (`argumentsBytes = utf8Bytes(call.rawArguments)`).
- **Public metadata contract (zero `artifacts/` disk I/O)**:
  - `argumentsBytes?: number`:
    - Inline string `rawArguments` -> exact UTF-8 byte length of `rawArguments`;
    - Offloaded (`argumentsArtifactRef` present) -> stored offloaded artifact payload size `marker.bytes` (positive integer `> 65536`, zero disk I/O);
    - Oversized (`argumentsOversized === true`) -> recorded oversized byte count when present (TS `_oversizedBytes`; optional in Py/Rs — Py/Rs MAY also persist `argumentsBytes` on Commit 1 when oversized).
  - `argumentsArtifactRef?: string`: bare `<64-hex>` SHA-256 when offloaded (`> 64 KiB` .. `<= 1 MiB`).
  - `argumentsOversized?: boolean`: `true` ONLY when raw arguments exceeded the 1 MiB pre-dispatch hard cap (omitted otherwise).
  - `preparedArtifactRef?: string`: bare `<64-hex>` SHA-256 when `prepared` was offloaded (`> 64 KiB`).
- **On-demand materialization (`includeArguments: true` on `toolFacts` / `toolFactsByRefs`)**:
  - **API surfaces (P2-2)**:
    - `toolFactsByRefs` (`Session`, `ConversationHandle`, `SessionInspector`): add optional `includeArguments?: boolean` (default `false`; Rust `ToolFactsByRefsOptions.include_arguments: bool`);
    - `toolFacts` (`Session`, `SessionInspector`): add optional `includeArguments?: boolean` (default `false`; in Rust add non-breaking `ToolFactsOptions { conversation_id, turn_id, branch_id, limit, cursor, include_values, include_arguments }` + `tool_facts_with_options(opts)` on `Session` & `SessionInspector`, keeping existing positional `tool_facts` / `tool_facts_in_branch` unchanged!).
  - When `includeArguments === true`:
    - `rawArguments?: string`: omitted if `argumentsOversized === true`; exact string if inline; if offloaded `<sha256>.json`, open regular non-symlink file, verify full-file SHA-256 === `sha256`, parse JSON (TS: string; Py/Rs: `obj["raw"]` string) -> return exact raw argument string (missing/symlink/hash-mismatch/corrupt JSON throws **`503 artifact-unavailable`**).
    - `prepared?: unknown`: omitted if `call.prepared === null || call.prepared === undefined` (preserves falsy values like `false`, `0`, `""`, `{}`); if offloaded marker (`{ preparedRef, bytes }` in TS; `{ artifactRef, bytes }` in Py/Rs), verify non-symlink + full-file SHA-256 + parse JSON (throwing **`503 artifact-unavailable`** on failure); otherwise deep-cloned inline value.
- **Python/Rust `tool_approval` preserving `createdAt`**: Fix `domain_dispatch.py:622-640` and `domain_admit.rs:288-308` to preserve `createdAt` from `existing` call record.

### 3.3 Unified `schedule` View & TS `schedule.delivered = true` Parity (P1-2)
- **Public `ToolScheduleView`**:
  ```ts
  type ToolScheduleView = {
    readonly batchRef: string;
    readonly ack?: 'running' | 'queued';
    readonly delivered?: boolean;
  };
  ```
  - Present on `ToolFact` and `WatchEvent(type: 'tool')` whenever `call.schedule` carries non-empty `batchRef`.
  - `ack`: `'running' | 'queued'` once `PairReceipts` commits the ACK for a still-running/queued call.
  - `delivered`: `true` once late results for an ACKed call are formally adopted as delivered to a subsequent model step (omitted when unset/false).
- **TypeScript persistence parity (matching `adoptedForDelivery` & `includedResults` in `schedulingTurn.ts:106-151`)**:
  - Allow optional `delivered?: boolean` in `CallSchedule` / `parseCallSchedule` (`records.ts:107-120`: `value.delivered === undefined || typeof value.delivered === 'boolean'`).
  - In `sampling.ts:210-215`, ONLY when `schedulingEnabled && (sampleResult.stop === 'stop' || sampleResult.stop === 'tools')` (matching `adoptedForDelivery` — NOT on `stop === 'length'`!), collect all newly delivered origin `callRef`s from BOTH `completedRequest.scheduling?.results` (`item.callRef` AND `call.schedule.deliveredRef`) AND `immediateReceipts(completedRequest.messages, calls)` (`call.schedule.deliveredRef`). For each collected `callRef` whose persisted `call:<callRef>` is non-running (`status !== 'running'`), has `schedule.ack !== undefined`, and `schedule.delivered !== true`, append `callChange({ ...existing, schedule: { ...existing.schedule, delivered: true } })` in that same atomic commit batch!
  - That single atomic commit automatically persists `schedule.delivered: true` for `toolFacts`/`toolFactsByRefs` AND emits a `WatchEvent(type: 'tool')` carrying `schedule: { batchRef, ack, delivered: true }`!
- **Rust terminal non-ack consistency**:
  - In `rust/src/runtime/execution/dispatch.rs:294`, preserve existing `schedule: { batchRef, callId }` on terminal commits for non-ack system tools (without adding `content`/`terminalOrder`, verified NOT to affect `has_undelivered_schedule`), matching TS and Python.
- **Python `WatchHub` diff-filter fix**:
  - In `python/src/solaris_agent/observation/watch.py:296-318`, expand `prev_sig`/`new_sig` to include `(schedule.get("batchRef"), schedule.get("ack"), bool(schedule.get("delivered", False)), val.get("error"), val.get("effectUncertain"))` so BOTH `schedule.ack` and `schedule.delivered = True` transitions reliably emit `type: "tool"` events.

### 3.4 Unified `WatchEvent(type: 'tool')` & `tool_progress` Payloads (Bounded for 1 MiB Queue)
All 3 languages emit on `type: 'tool'`:
```ts
{
  type: 'tool',
  commitSeq: number,
  conversationId: string,
  turnId: string,
  requestId: string,
  callRef: string,
  callId?: string,               // always present on 0.12.0+ calls
  name: string,
  status: 'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded',
  dispatchStarted: boolean,
  interactionId?: string,
  errorCode?: string,            // equals error.code when error present
  error?: { code: string; message?: string; details?: Record<string, unknown> },
  effectUncertain?: boolean,
  argumentsBytes?: number,       // inline UTF-8 bytes, offloaded marker.bytes, or recorded oversized bytes
  rawArguments?: string,         // included ONLY when inline AND utf8Bytes <= 4096; NEVER truncated mid-JSON & NEVER internal markers!
  argumentsOversized?: boolean,  // true ONLY when > 1 MiB pre-dispatch cap
  schedule?: { batchRef: string; ack?: 'running' | 'queued'; delivered?: boolean },
}
```
- Worst-case bounding: `4,096 B × 128 items = 512 KiB` (< 50% of the 1 MiB shared `WatchHub` queue budget).
- `tool_progress` parity: add `summary` (512-char truncated) alongside existing `progress` in Rust (`domain_exec.rs:154-162` & `recovery/interactions.rs:351-360`), matching TS & Python.

---

## 4. Pillar C — Zero-Disk-I/O Artifact Provenance & Deterministic Tie-Breaking (`session-service@0.12.0`)

### 4.1 Deterministic Tier Order & CAS Collision Tie-Breaking (P1-4)
All 3 languages resolve `artifactRef` (`p1.<64-hex>` or `<64-hex>`) strictly from `SecondaryMetaIndex` scoped to `branchId` (default active branch; unknown -> `404 branch-not-found`; invalid syntax -> `400 invalid-arguments`), with exact cross-language tie-breaking (eliminating Rust `HashMap` randomness, TS Tier (b) split-loop, and mixed Tier (a) scans; **zero `INDEX_VERSION` change**):

| Tier | Match Source (in `SecondaryMetaIndex`) | Deterministic Tie-Breaking Winner | `ArtifactSource` Shape |
|---|---|---|---|
| **Tier 0** (`p1.<64-hex>`) | `CallMeta.p1` | Earliest `(firstCommitSeq ASC, changeIndex ASC)` | `{ artifactRef, sha256, contentKind: 'text', kind: 'tool_continuation', callRef, toolName, conversationId, turnId? }` |
| **Tier (a1)** (`<64-hex>`) | `CallMeta.evidenceArtifactRef` | Earliest `(firstCommitSeq ASC, changeIndex ASC)` | `{ artifactRef, sha256, contentKind: 'json', kind: 'tool_evidence', callRef, toolName, conversationId, turnId? }` |
| **Tier (a2)** (`<64-hex>`) | `CallMeta.argsArtifactRef` | Earliest `(firstCommitSeq ASC, changeIndex ASC)` | `{ artifactRef, sha256, contentKind: 'json', kind: 'tool_arguments', callRef, toolName, conversationId, turnId? }` |
| **Tier (a3)** (`<64-hex>`) | `CallMeta.preparedArtifactRef` | Earliest `(firstCommitSeq ASC, changeIndex ASC)` | `{ artifactRef, sha256, contentKind: 'json', kind: 'tool_prepared', callRef, toolName, conversationId, turnId? }` |
| **Tier (b)** (`<64-hex>`) | `RequestMeta.resultBodyArtifactRef` (merged visible timeline + visible accounting requests!) | Earliest `(commitSeq ASC, requestRef ASCII ASC)` | `{ artifactRef, sha256, contentKind: 'json', kind: 'response_body', requestRef, conversationId, turnId?, model, purpose }` |
| **Tier (c)** (`<64-hex>`) | `CallMeta.continuationDigest` | Earliest `(firstCommitSeq ASC, changeIndex ASC)` | `{ artifactRef, sha256, contentKind: 'text', kind: 'tool_continuation', callRef, toolName, conversationId, turnId? }` |
| **Tier (d1)** (`<64-hex>`) | `CallMeta.receiptImageRefs` | Earliest `(firstCommitSeq ASC, changeIndex ASC)` | `{ artifactRef, sha256, contentKind: 'binary', kind: 'tool_image', callRef, toolName, conversationId, turnId? }` |
| **Tier (d2)** (`<64-hex>`) | `MessageMeta.imageArtifactRefs` | Earliest `(conversationId ASCII ASC, messageIndex ASC)` | `{ artifactRef, sha256, contentKind: 'binary', kind: 'message_image', conversationId, turnId?, messageIndex, role, callRef?, toolName? }` |

*(Note: in Tier (a), sub-tiers `(a1) -> (a2) -> (a3)` are strictly scanned in sub-tier order across all visible calls before falling through to the next sub-tier!)*

### 4.2 Public Read Surfaces
1. **`Session.artifactSource(artifactRef, options?)` & `SessionInspector.artifactSource(artifactRef, options?)`** (Python/Rust `artifact_source`):
   - **Zero `artifacts/` disk reads, zero SHA-256 file hashing, zero `journal.jsonl` `pread`s!**
   - Closed handle -> `503 session-closed`; invalid `artifactRef` -> `400 invalid-arguments`; unknown `branchId` -> `404 branch-not-found`; unowned on target branch -> `null` / `None`.
2. **`ArtifactSlice.source`**:
   - `Session.readArtifact` & `SessionInspector.readArtifact` attach the exact resolved `source: ArtifactSource` onto the returned `ArtifactSlice` (additive field, zero extra I/O).

---

## 5. Pillar D — 16th `WatchStream` Event: Step-Level `usage` (`session-service@0.12.0`)

### 5.1 Purpose & `finalFields` Alignment (P1-5)
- **Unified `RequestPurpose` across all 3 languages**: `'turn' | 'sideband' | 'probe' | 'compaction' | 'recall'`.
  - TypeScript `src/runtime/context/request.ts:18` and `src/runtime/sideband.ts:366` add `'probe'` (`spec.kind === 'compaction' ? 'compaction' : spec.kind === 'probe' ? 'probe' : 'sideband'`), aligning with Python & Rust (and updating `typescript/test/conversation-sideband-kv-cache.test.ts:79`).
- **Protocol-confirmed `finalFields` propagation**:
  - `finalFields?: ('input' | 'output' | 'cacheRead' | 'cacheWrite' | 'reasoning')[]` — non-empty array of protocol-confirmed usage field names (omitted when absent/empty).
  - Propagate protocol `finalFields` through Python `llm/attempt.py` and Rust `llm/attempt.rs` onto terminal `attempt:*` records (WARNING: NEVER read Python's unrelated internal `AttemptMeta["finalFields"]` `{finishedAt, stop}` dict!).

### 5.2 Emission Contract & Batch Ordering (P1-5, P2-3)
- Trigger condition: on ANY commit (`commit_changes` OR `commit_accounting_changes`) containing `attempt:<requestRef>:<number>` where:
  1. `new_status ∈ {'succeeded', 'failed', 'cancelled', 'interrupted'}` AND `prev_status !== new_status` (prevents duplicate emission on re-writes);
  2. Validated `usage` extracted across the 5 keys (`input`, `output`, `cacheRead`, `cacheWrite`, `reasoning`) keeping ONLY non-negative safe integers (`>= 0`, `<= 9007199254740991`, rejecting `null`/`bool`/floats, **accepting `0`**!) contains **`>= 1` valid field**.
- Payload:
  ```ts
  {
    type: 'usage',
    commitSeq: number,
    conversationId: string,
    turnId?: string,         // present when non-empty (main ReAct 'turn'), omitted otherwise
    requestRef: string,
    attempt: number,
    purpose: 'turn' | 'sideband' | 'probe' | 'compaction' | 'recall',
    model: string,           // frozen '<providerId>/<modelId>'
    status: 'succeeded' | 'failed' | 'cancelled' | 'interrupted',
    usage: Usage,            // filtered 5-dim non-empty token metrics
    finalFields?: readonly ('input' | 'output' | 'cacheRead' | 'cacheWrite' | 'reasoning')[],
  }
  ```
- **Strict batch ordering (P2-3)**: In ALL 3 languages (explicitly refactoring Python `watch.py` and TS `events.ts` to match Rust `watch.rs`'s early-vs-terminal phase separation), `usage` events MUST be emitted in the **early phase** strictly **BEFORE** `turn_completed` / `turn_failed` / `turn_cancelled` in the same commit batch.
- **Post-append `!closed` guard (P2-3)**: Python & Rust `commit_accounting_changes` MUST derive events before append and emit ONLY AFTER `journal.append` succeeds AND when `!closed` (safe even when invoked from `SidebandCancelGuard::drop` during shutdown).
- **Zero disk I/O & TS fixes**:
  - Python & Rust read `conversationId`, `turnId?`, `requestRef`, `number`, `purpose`, `model`, `status`, `usage`, `finalFields?` directly from the committed `attempt:*` value;
  - TypeScript passes the **`AttemptObservations`-enriched `appendedBatch`** (fixing `session.ts:1209-1228`) into `publishSessionWatchEvents` and reads `{ conversationId, turnId?, model, purpose }` from same-batch `request:<ref>` or in-memory `metaView.requestByRef(requestRef)` (zero disk I/O);
  - TypeScript `recall_context` (`src/runtime/execution/builtins.ts:761-763`) commits `failedAttempt` on `runAttempt` error so failed recall attempts never leak in `pending` state.
- **Watch scope & budget**: Filtered by `conversationId` and counted against the shared 128-item / 1 MiB bounded queue (`503 slow-observer`).
