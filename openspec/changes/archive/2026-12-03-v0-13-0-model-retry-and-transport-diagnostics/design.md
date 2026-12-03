# Design: v0.13.0 Automatic Retryable Model Backoff (`modelRetry` + `attempt_retry`), First-Class Bounded `Error.details.transport`, and Optional `DefaultProtocol` Proxy Support

## 1. Non-Goals & Compatibility Invariants

- **`SESSION_SCHEMA_VERSION = 6` unchanged** and **derived `INDEX_VERSION` unchanged** (TS `4`, Python `7`, Rust `7`): `attempt:<ref>:<number>` already supports arbitrary positive integer `number >= 1` across storage codecs, `SecondaryMetaIndex`, `usage()`, and `forkSession`; `attempt.error.details` and `turn.error.details` are already optional JSON objects.
- **Unchanged companion schemas**: `usage-statistics@0.1.0` and `sideband-and-collaboration@0.4.0` do NOT bump schema versions because multi-attempt `attempt:<ref>:<number>` usage aggregation and sideband attempt persistence already satisfy their existing schemas.
- **Zero new third-party dependencies** (`python/pyproject.toml` retains `dependencies = []`, `rust/Cargo.toml` zero new crates, `typescript/package.json` zero runtime deps).
- **Zero `implementation_hash` v6 breakage**: `Profile.limits` (including `limits.modelRetry`) is already stripped from `structuralProfileDescriptor` across all 3 languages, so adding or tuning `modelRetry` causes zero `409 implementation-incompatible` on existing v6 sessions. Meanwhile, `surface/snapshot` canonical descriptors include canonicalized `limits.modelRetry` (fixing Rust `surface/snapshot.rs:822-831`) so `updateSurface` detects live policy changes accurately.
- **Strict zero-prose error privacy**: ONLY closed enums, safe ASCII tokens (`^[A-Za-z0-9._:/-]{1,64}$`), and bounded non-negative integers enter `publicDiagnostics` (`attempt.error.details`, `turn.error.details`, Watch `turn_failed` & `attempt_retry`). Upstream error messages (`upstream.message`), response bodies, URLs, credentials, and raw exception strings MUST NEVER enter persisted diagnostics or Watch events.

---

## 2. Pillar 1 — `Profile.limits.modelRetry` Configuration & Eligibility (`conversation-runtime@0.7.0`)

### 2.1 Configuration Schema, Effective Validation & Canonicalization
```ts
export type ModelRetryOptions = {
  /** Total attempts per frozen model request (1 disables automatic retries). Default: 4. Range: 1..=10. */
  readonly maxAttempts?: number;
  /** Base backoff delay before the first retry in ms (0 allows instant deterministic tests). Default: 500. Range: 0..=60_000. */
  readonly initialDelayMs?: number;
  /** Maximum backoff delay cap in ms (effective maxDelayMs must be >= effective initialDelayMs). Default: 30_000. Range: 0..=300_000. */
  readonly maxDelayMs?: number;
  /** Whether to retry after >= 1 preview delta was emitted on the failed attempt. Default: true. */
  readonly retryOnMidStream?: boolean;
};
```
- **Defaults**: `{ maxAttempts: 4, initialDelayMs: 500, maxDelayMs: 30_000, retryOnMidStream: true }`. Setting `maxAttempts: 1` cleanly disables automatic retries.
- **Validation (in BOTH `defineProfile` AND direct surface snapshot builders `typescript/src/surface/snapshot.ts` / `rust/src/surface/snapshot.rs` / `createAgentServer` / `updateSurface`)**:
  - Invalid shape, unknown keys, non-integer / out-of-range bounds (`maxAttempts` not in `1..=10`, `initialDelayMs` not in `0..=60_000`, `maxDelayMs` not in `0..=300_000`, non-boolean `retryOnMidStream`) -> `400 invalid-profile`.
  - **Effective delay ordering**: resolve omitted fields to defaults FIRST, then enforce `effectiveMaxDelayMs >= effectiveInitialDelayMs` **even when `maxAttempts === 1`** (so `{ initialDelayMs: 40_000 }` against default `maxDelayMs: 30_000`, or `{ maxDelayMs: 100 }` against default `initialDelayMs: 500`, rejects with `400 invalid-profile`).
  - **Canonical descriptor normalization**: normalize omitted `limits.modelRetry`, `{}`, and explicit `{ maxAttempts: 4, initialDelayMs: 500, maxDelayMs: 30_000, retryOnMidStream: true }` to the **same canonical 4-field object** inside `surfaceProfileCanonical` (TS/Py) and `profile_descriptor` (Rust `surface/snapshot.rs:822-831`) so `updateSurface` never disagrees on `changed: true/false`.
  - **Python typing & alias rules (`definitions/profile.py`)**: widen `ProfileDefinition.limits` typing from `dict[str, int]` to `dict[str, Any]`; accept `modelRetry` or `model_retry` (and inner camelCase/snake_case keys) normalizing to canonical camelCase `modelRetry`, **reject simultaneous camelCase + snake_case aliases** with `400 invalid-profile`, enforce `type(v) is int` (rejecting `bool`!) for integer fields and `type(v) is bool` (rejecting `int`!) for `retryOnMidStream`.
  - **`session.update_limits` strictness across all 3 languages**: reject unknown/non-scalar keys (including `modelRetry`/`model_retry`) and simultaneous camelCase + snake_case aliases with `400 invalid-limits` in Python (`session/session.py:869-890`) and Rust (`session/overrides.rs:216-238`), matching TypeScript (`session.ts:885`).

### 2.2 Closed Retry Eligibility Set, Preemption Precedence & `stream-idle-timeout` / `incomplete-stream` Alignment
- **Retryable code set (STRICT closed set)**:
  `RETRYABLE_MODEL_CODES = {'transport', 'rate-limit', 'incomplete-stream', 'stream-idle-timeout'}`.
- **Strict terminal preemption precedence (ALL 3 languages)**:
  `external cancel` > `interrupt` > `turnDurationMs` (`deadlineAt`) > `stream-idle-timeout`.
  - In **TypeScript `llm/attempt.ts:584-597`**, check `bounds.signal?.aborted` and `deadlineAt` (`boundTerminal` excluding the internal idle-watchdog abort reason!) **BEFORE** checking `idleWatchdog.timedOut()` so a concurrent cancel/interrupt/turn-deadline is NEVER misclassified as retryable `ModelError('stream-idle-timeout')`. Conversely, when `idleWatchdog` fires alone (with `bounds.signal?.aborted === false` and `deadlineAt` not elapsed), `boundTerminal` MUST NOT misread the watchdog's internal `controller.abort(...)` as `'cancelled'`.
- **An attempt error is eligible for automatic retry iff ALL of the following hold**:
  1. `error` is a model error with `error.retryable === true` **AND** `error.code ∈ RETRYABLE_MODEL_CODES` (prevents rogue/custom non-retryable codes like `model-error` with `retryable=true` from retrying);
  2. `attemptNumber < policy.maxAttempts`;
  3. `!hadDelta || policy.retryOnMidStream` (where `hadDelta` tracks emitted `WatchStream` preview deltas; non-turn purposes emit no `delta` Watch events so `hadDelta` is always `false`);
  4. Not cancelled (`!signal.aborted && pendingCancel === null`) and no pending `interrupt` (`pendingInterrupt === null`);
  5. For main ReAct `turn`: `maxTurnModelCalls` has remaining budget (`modelCalls < maxTurnModelCalls`) for another attempt (if `maxTurnModelCalls` is already reached, STOP retrying and surface the failed attempt's actual model error — do NOT mask it as `turn-model-limit`!);
  6. Remaining `turnDurationMs` (if configured) strictly exceeds the computed `delayMs` (`remainingMs > delayMs` and `remainingMs > 0`; if `remainingMs <= 0`, fail with `turn-duration-exceeded`; if `0 < remainingMs <= delayMs`, stop retrying and surface the actual model error without burning the remaining clock).
- **`stream-idle-timeout` alignment across all 3 languages**:
  - `details` is ALWAYS `{ limit: <streamIdleTimeoutMs, 1..=86_400_000>, elapsedMs: <total clamped ms since attempt start, 0..=86_400_000> }` (mandatory `elapsedMs`, matching `transport.elapsedMs` and `incomplete-stream.elapsedMs`).
  - TypeScript `llm/attempt.ts:213, 585, 592`: throw `new ModelError('stream-idle-timeout', true, 0, { limit: bounds.streamIdleTimeoutMs, elapsedMs })` (replacing `ServiceError('stream-idle-timeout', 408)`), and add `'stream-idle-timeout'` to `MODEL_FAILURES` and `RETRYABLE_FAILURES` in `observation/views.ts:32-39`.
  - Python `llm/attempt.py:56` & Rust `llm/attempt.rs:63, 77`: attach `{ limit: stream_idle_timeout_ms, elapsedMs }` onto `ModelError('stream-idle-timeout', retryable=True)`.
- **L2 empty-stream `incomplete-stream` alignment in TypeScript (`llm/attempt.ts:589`)**:
  - When a protocol stream terminates cleanly with `outcome === null` (no final `result` yielded), TS `runAttempt` MUST throw `new ModelError('incomplete-stream', true, 0, { elapsedMs })` BEFORE calling `validated(outcome)` (matching Python `attempt.py:83-84` and Rust `attempt.rs:105`), keeping malformed non-null `result` as non-retryable `invalid-stream`.

### 2.3 Backoff Delay Calculation & `Retry-After` Parsing (`model-catalog@0.5.0`)
- **Protocol `Retry-After` parsing (all 3 protocols in TS, Python, Rust; ZERO new third-party deps)**:
  - Helper returns `Option<u64>` / `int | None` / `number | undefined` (`None`/`undefined` when header is absent or invalid; `Some(ms)` clamped to `0..=300_000` when valid):
  - Inspected on real HTTP `429` (`rate-limit`) and HTTP `503` (`transport`) responses BEFORE reading the response body (and NEVER attached if a `503` response body overrides classification to `context-overflow`!):
    - Trim ASCII OWS (`' '`, `'\t'`).
    - **Duplicate header alignment**: `reqwest`/`aiohttp` `.get()` returns the first header value; in JS (`Headers.get` joins duplicate headers with `", "`), parse the first value (match leading `^\d+(?:\s*,|$)` or leading strict IMF-fixdate `^[A-Z][a-z]{2}, \d{2} [A-Z][a-z]{2} \d{4} \d{2}:\d{2}:\d{2} GMT(?:\s*,|$)`).
    - **Delta-seconds**: non-negative ASCII digits (`^\d+$`): multiply by `1000` using saturating/clamped arithmetic so huge integers like `99999999999999999999999999` saturate to `300_000` ms (never wrap or fail as `0`!).
    - **Strict RFC 7231 IMF-fixdate** (identical grammar in TS, Python, AND Rust — do NOT use lenient `Date.parse` or `email.utils.parsedate_to_datetime` that accept RFC 850 / asctime / non-GMT!):
      `Day, DD Mon YYYY HH:MM:SS GMT` with exact case-sensitive English weekday/month names, strict leap-year calendar validation (rejecting e.g. `31 Feb`, `29 Feb 2025`, `HH > 23`, `MM > 59`, `SS > 59`), GMT-only, computing `max(0, parsedEpochMs - nowMs)` (valid past date -> `Some(0)`), clamped to `<= 300_000` ms.
    - Unparseable/negative/empty -> `None`/`undefined` (`ModelError.retryAfterMs = 0`, `details.retryAfterMs` **omitted**!).
    - Valid parsed `Some(ms)` (including explicit `Retry-After: 0` or a valid past IMF-fixdate) -> `ModelError.retryAfterMs = ms` AND (for HTTP 429 `rate-limit`) `details.retryAfterMs = ms`.
- **Backoff formula after failed attempt `k` (`1 <= k < maxAttempts`)**:
  - `expBase = min(policy.maxDelayMs, policy.initialDelayMs * 2^(k - 1))` (with saturating arithmetic so overflow is impossible);
  - Equal jitter: `jittered = expBase === 0 ? 0 : Math.floor(expBase * (0.5 + 0.5 * random()))` (deterministic `0` for `jittered` when `initialDelayMs === 0`);
  - Honor `Retry-After`: `delayMs = min(policy.maxDelayMs, max(jittered, error.retryAfterMs))` (note: tests wanting `0 ms` even with `Retry-After` set `maxDelayMs: 0`).

---

## 3. Pillar 2 — In-Step Retry Execution, Attempt Numbering, Recovery & Preemption (`async-execution-engine@0.5.0`)

### 3.1 Multi-Attempt Lifecycle on One Frozen Request
- **Attempt numbering (`attemptNumber = 1, 2, ..., maxAttempts`)**:
  - Update attempt builders across all 3 languages (`pendingAttempt(number)`, `succeededAttempt(result, startedAt, number)`, `failedAttempt(code, startedAt, cause, number)` in TS; explicit `attempt_number` parameter in Python & Rust `sampling`, `turn_driver.record_attempt_terminal`, `sideband`, and TS `recall_context`).
  - Commit `request:<requestRef>` + `attempt:<requestRef>:1` (`status: 'pending'`) on attempt 1; on retry `attemptNumber >= 2`, commit ONLY `attempt:<requestRef>:<attemptNumber>` (`status: 'pending'`) referencing the exact same frozen `request:<requestRef>` (do NOT rewrite `request:<requestRef>` on retries).
  - Re-resolve credentials via `resolveCredential(ref)` before EVERY attempt so credential rotation works seamlessly mid-retry (`model-catalog/spec.md:84-90`).
  - **TS `AttemptObservation` lifecycle (`session/attempts.ts:132-147`)**:
    - Allocate a **fresh** `new AttemptObservation()` and register it via `ctx.host.onObservation(reqRef, attemptNumber, observation, turnId)` for EVERY attempt `1, 2, ...`;
    - Capture `hadDelta = observation.lastDelta !== null` **BEFORE** committing failed `attempt:<ref>:k` (because `commitInternal -> observations.settle -> observation.discard()` clears `lastDelta`!).
  - **Quota accounting**:
    - `maxTurnSteps` increments ONCE per logical step (attempt 1 only);
    - `maxTurnModelCalls`: check `modelCalls < maxTurnModelCalls` before deciding to retry, and **increment `modelCalls` ONLY AFTER backoff sleep completes and post-sleep cancel/interrupt/deadline checks pass**, immediately before committing `attempt:<ref>:(k+1)` (zero leaked model-call slots when preempted during backoff sleep!).
  - **Partial usage preservation**:
    - TS (`AttemptObservation`) and Python already retain mid-stream partial `usage`/`finalFields` on failed attempts;
    - **Rust (`sampling.rs` & `sideband.rs`)**: capture mid-stream `usage` / `finalFields` from `on_event` into a per-attempt shared mutex (wiring `Some(&on_sb_event)` in `sideband.rs:562` as well!) so failed/cancelled attempts persist observed partial `usage` & `finalFields` and emit `WatchEvent(type: "usage")` when non-empty.
  - **`context-overflow` remains non-retryable** for `modelRetry` across ALL 3 languages (Python and Rust fail the turn immediately on `context-overflow` as before; TypeScript's existing post-sampling `context-overflow -> BlockingCompact -> retry-boundary` fallback continues working after prior retry attempts by committing `attempt:<ref>:<attemptNumber>` rather than hardcoded `:1`).

### 3.2 Backoff Sleep Preemption, Deadline Semantics & Sideband Safety
- **Main ReAct `turn`**:
  - **Turn deadline consistency**: TS uses `conv.activeBinding.turnDurationMs` (initialized from `profile.limits.turnDurationMs` at conversation creation and cleared only by an explicit `timeout(null)` directive); Python & Rust read `activeBinding.turnDurationMs` with fallback to `effective_limits.turnDurationMs` when not cleared.
  - **Deadline expiring during sleep**: if `remainingMs > delayMs` passed pre-sleep (so `attempt_retry` was emitted) and OS timer/scheduling jitter causes `turnDurationMs` to expire during sleep (or `remainingMs <= 0` upon wake), immediately abort retry and fail the turn with `turn-duration-exceeded` (408) WITHOUT creating `attempt:<ref>:(k+1)` (and without masking as cancelled).
  - **TS**: Keep retry loop + backoff sleep inside `streamController`'s scope (racing sleep against `streamController.signal`, `signal`, and remaining `turnDurationMs`); on `interrupt`, return `{ kind: 'retry-boundary' }` immediately (`0ms`) without creating `attempt:<ref>:(k+1)`; on `cancel`, return `{ kind: 'cancelled' }` immediately (`0ms`).
  - **Python**: Race backoff sleep against `_cancel_event.wait()`, `_interrupt_event.wait()`, and `remaining_duration_s` (`asyncio.wait(..., return_when=FIRST_COMPLETED)`, cancelling & awaiting loser tasks cleanly). Fix `sampling.py:322-352` to catch `ServiceError("turn-duration-exceeded", 408)` and settle `attempt:<ref>:k` as `status: "failed"`, `error: {"code": "turn-duration-exceeded"}` while preserving observed partial `stream_usage`/`stream_final_fields` (matching TS!) before re-raising.
  - **Rust**: Use `tokio::select!` over `tokio::time::sleep(delay)`, `wait_true(&mut cancel_rx)`, `wait_true(&mut interrupt_rx)`, and remaining `turnDurationMs`.
- **`compaction`, `sideband`, `probe`, `recall`**:
  - Apply the conversation profile's effective `modelRetry` policy across ALL sampling callers (`compaction`, `sideband`, `probe`, `recall`), racing backoff sleep against caller `signal`/cancellation (and compaction preemption).
  - **Sleep-cancellation guard across all 3 languages**: track whether a `pending` `attempt:<ref>:k` is currently in flight (`inFlightPending` in TS/Python; `armed: AtomicBool` in Rust). If cancellation / `CancelledError` / future Drop occurs **during backoff sleep** (after `:k` committed `failed`, before `:(k+1)` is written), NEVER overwrite `:k` as `cancelled` and NEVER create phantom `:(k+1)`.
  - **TS plumbing (`runtime/execution/types.ts`, `runtime/sideband.ts`, `runtime/execution/builtins.ts`)**: add explicit `onAttemptRetry` and `modelRetry` fields to `TurnDriverHost` and `SidebandPort` (preserving the 6-layer DAG); route `builtins.ts:735-784` `recall_context` through the shared retryable attempt helper passing `streamIdleTimeoutMs` and `modelRetry`, ensuring `attempt_retry.turnId` is **omitted** for `purpose === 'recall'` even when `synthReq.owner.turnId` is set.
  - **Rust `SidebandCancelGuard` (`runtime/sideband.rs:517-563`)**: store `attempt_number: AtomicU64`, `armed: AtomicBool`, per-attempt `started_at: Mutex<String>`, AND per-attempt partial `usage`/`finalFields` handle; arm ONLY while `attempt:<ref>:k` is live `pending`, disarm BEFORE committing terminal `:k`, and re-update `attempt_number`/`started_at`/usage-handle before re-arming for `:(k+1)`.
- **Python `recovery.py` orphan `pending` attempt fix**:
  - Scan `sec.attempts_latest` for `status == "pending"` belonging to non-live conversations (any `number >= 1`), **loading the full attempt record from `host.journal.read_record_at_seq(att_key, meta.seq)` (or `host.journal.records.get(att_key)`) rather than passing lightweight `AttemptMeta`** (which lacks `number`/`createdAt`/protocol `finalFields`!), and settle via `attempt_change` (`status: "interrupted", error: {"code": "interrupted-by-crash"}`, matching Rust). Include a fallback scan over `host.journal.records` when `sec is None`.

---

## 4. Pillar 3 — Per-`code` Bounded `Error.details` Diagnostics & Removal of Default Raw `stderr` (`model-catalog@0.5.0`, `session-service@0.13.0`)

### 4.1 Strict Per-`code` Allowlisted Public Model Error Details (`publicDiagnostics(code, details)`)
ALL 3 languages implement an identical **code-keyed** prose-free sanitizer `publicDiagnostics(code, details)` used before persisting `attempt.error.details`, `turn.error.details` (for model errors), and Watch `attempt_retry.details` / `turn_failed` details:
- Safe ASCII token regex: `^[A-Za-z0-9._:/-]{1,64}$`.
- Unknown keys or mismatched-code fields are strictly stripped/rejected:
  1. **`transport`**:
     ```json
     {
       "transport": {
         "source": "send-exception | http-response-5xx | sse-error-token | sse-embedded-status | non-sse-error-token | non-sse-embedded-status | stream-read-exception",
         "elapsedMs": 6120,
         "bytes": 4820,
         "status": 503
       }
     }
     ```
     - `source`: closed 7-value enum;
     - `elapsedMs`: integer `0..=86_400_000`;
     - `bytes`: optional integer `0..=67_108_864`;
     - `status`: optional integer `500..=599`, ONLY permitted for `'http-response-5xx' | 'sse-embedded-status' | 'non-sse-embedded-status'`.
     - Protocol fixes:
       - Python `openai_responses.py:463-468` & `anthropic_messages.py:548-553`: eliminate non-2xx 5xx double-emit (classify cleanly as `http-response-5xx` with `status: response.status`, keeping `context-overflow` override without `transport`/`retryAfterMs`).
       - Rust `chat_completions.rs:755-982`: unify `open_stream` onto `open_sse_response` (or update both so `/error/type` is read, strict `Content-Type` essence before `;` is checked, `Retry-After` is parsed, and `protocol_client().map_err(...)` attaches `details.transport` with `send-exception`); fix Rust `openai_responses.rs:781` & `anthropic_messages.rs:599` invalid UTF-8 frames to attach `stream-read-exception`.
  2. **`incomplete-stream`**: `{ "elapsedMs": <0..=86_400_000>, "bytes"?: <0..=67_108_864> }` (wire protocols include `bytes`; L2 empty-stream fallback across TS/Py/Rs includes `elapsedMs`).
  3. **`stream-idle-timeout`**: `{ "limit": <1..=86_400_000>, "elapsedMs": <0..=86_400_000> }` (`elapsedMs` mandatory total elapsed ms since attempt start).
  4. **`rate-limit`**: `{ "status"?: 429, "retryAfterMs"?: <0..=300_000> }`:
     - `status: 429` is set ONLY on real HTTP `429` responses (NOT on HTTP `200` SSE / non-SSE embedded `429` frames!);
     - `retryAfterMs` is set ONLY when a valid `Retry-After` header was parsed (including `0`);
     - If neither field is present, return `undefined`/`None` (omit `details`).
  5. **`model-error`**: explicitly extract ONLY `{ "upstream": { "type": <safe ASCII token> } }` from `details.upstream`, discarding `upstream.message` and any other key (fixing TS `attempt.ts:627-638` which previously dropped `upstream.type` whenever `upstream.message` was present on in-memory `ModelError.details`! Persisted `attempt.error.details`, `turn.error.details`, and Watch MUST NEVER contain `upstream.message`).
  6. **`invalid-stream`**: `{ "status": <200..=299>, "code"?: <safe ASCII token> }` — add `{ status, code? }` to TS `protocol.ts:254-258` (`nonSseError`) so all 3 languages emit identical 2xx non-SSE diagnostics.
  7. **Any other model code** -> `undefined`/`None`.
- **Non-model `ServiceError` details**: `TurnRecord.error.details` and `turn_failed.details` apply `publicDiagnostics(code, details)` ONLY to model errors; non-model `ServiceError` (e.g., `turn-step-limit { limit, actual }`, `turn-duration-exceeded { limit, actual }`, `turn-model-limit`, `turn-tool-limit`) preserves its existing structured `ServiceError.details` untouched across all 3 languages.

### 4.2 Default Removal of Raw `stderr` / `fd 2` Writing & Zero `unsafe` in Rust `llm/`
- In ALL 3 languages (`typescript/src/llm/transportDiagnostics.ts`, `python/src/solaris_agent/llm/transport_diagnostics.py`, `rust/src/llm/transport_diagnostics.rs`):
  - **Default sink is a no-op** — NEVER write raw bytes to `stderr` or POSIX `fd 2` by default!
  - In Rust, **completely delete ALL `unsafe` code from `rust/src/llm/transport_diagnostics.rs`** (both `unsafe extern "C" fn write` / `write_fd` AND `#[cfg(test)] struct StderrPipe` `dup`/`dup2`/`pipe`! Zero `stderr` emission is verified by a safe subprocess integration test in `rust/tests/`).
  - Protocol helpers build the bounded `TransportDiagnostic` value via the existing `bound()` sanitizer and attach `{ "transport": diag }` directly onto the returned `ModelError` / `Error::model` (`emit` only invokes an explicitly installed test sink if present).

---

## 5. Pillar 4 — 3-Language Derived `retryable`, 17th `WatchStream` Event `attempt_retry`, Aligned `delta`, and `turn_failed.details` (`session-service@0.13.0`)

### 5.1 3-Language Derived `modelRetryable(code)` Parity
- All 3 languages maintain one identical single-source 15-code table (`observation/views.ts` in TS, `observation/indexed_reads.py` in Python, `observation/indexed.rs` in Rust):
  - `true` (4 codes): `transport`, `rate-limit`, `incomplete-stream`, `stream-idle-timeout`;
  - `false` (11 codes): `context-overflow`, `context-budget`, `model-auth`, `invalid-request`, `invalid-stream`, `invalid-usage`, `unsupported-finish-reason`, `protocol-closed`, `model-error`, `model-output-too-large`, `model-stream-too-large`;
  - `undefined`/`None`: all non-model codes.
- `retryable` is NEVER persisted to `journal.jsonl`; it is projected at read-time on public failed turn views (`turns()` in TS/Py/Rs — top-level `retryable` in all 3 languages, plus Python/Rust also project top-level `details` cloned from `turn["error"]["details"]` when present while preserving `turn["error"]` intact).
- All 3 languages include an automated protocol-vs-table parity test verifying every model failure `(code, retryable)` emitted by the language's protocol/attempt layer matches `modelRetryable(code)`.

### 5.2 17th Event: `attempt_retry`
- Emitted ONLY after failed `attempt:<ref>:k` commits (`commitSeq` equals the failed attempt's commit sequence, and if `attempt:<ref>:k` had partial usage, `usage` emits BEFORE `attempt_retry`) and ONLY while the session is not closed (matching `usage` closed-session guard), immediately BEFORE starting backoff sleep:
  ```ts
  type AttemptRetryWatchEvent = {
    readonly type: 'attempt_retry';
    readonly commitSeq: number;
    readonly conversationId: string;
    readonly turnId?: string;        // present ONLY when purpose === 'turn'; omitted (never null) otherwise
    readonly requestRef: string;
    readonly purpose: 'turn' | 'sideband' | 'probe' | 'compaction' | 'recall';
    readonly model: string;
    readonly failedAttempt: number;  // k >= 1
    readonly nextAttempt: number;    // k + 1
    readonly maxAttempts: number;
    readonly delayMs: number;
    readonly code: 'transport' | 'rate-limit' | 'incomplete-stream' | 'stream-idle-timeout';
    readonly hadDelta: boolean;      // true iff failedAttempt emitted >= 1 preview delta (always false for non-turn purposes)
    readonly details?: Record<string, unknown>; // sanitized publicDiagnostics; omitted (never null) when undefined
  };
  ```
- Scoped by `WatchStream`'s `conversationId` filter and counted in the shared 128-item / 1 MiB queue (`503 slow-observer`).

### 5.3 Cross-Language `delta` & `turn_failed` Alignment
- **`delta` Watch event (all 3 languages)**:
  `{ type: 'delta', conversationId, turnId, requestRef, attempt, kind: 'text' | 'reasoning', blockIndex, text, sequence }` (1-based `sequence` per attempt).
  - Python `sampling.py` and Rust `sampling.rs` MUST maintain a per-attempt `(lastKind, blockIndex)` fallback (matching TS `AttemptObservation`) whenever a custom/mock protocol omits `blockIndex`, and ignore empty `text === ""` deltas so `blockIndex` is always a non-negative integer and `sequence`/`hadDelta` only count non-empty preview deltas.
- **`turn_failed` & `TurnRecord.error.details` (all 3 languages)**:
  - Persist sanitized `details` on `TurnRecord.error.details` (fixing TS `settle.ts:530` dropping `ModelError.details`, and adding `details` parameter to Python `fail_turn` & Rust `fail_turn`).
  - `WatchEvent(type: 'turn_failed')` carries sanitized `details` at top level across ALL 3 languages (omitted when absent, never `null`), while Python & Rust ALSO preserve `error: { code, message, details? }` for 100% backward compatibility with existing consumers.

---

## 6. Pillar 5 — Optional `DefaultProtocol` Proxy Configuration (`model-catalog@0.5.0`)

### 6.1 Proxy Modes, Validation & Default Behavior
- **Default remains direct (`none` / `no_proxy`)** across ALL 3 languages when proxy is omitted (`defaultProtocol`, `DefaultProtocol()`, `DefaultProtocol::new()` / `DefaultProtocol::default()`, and `AgentServer` with omitted `protocol`) so local loopback tests and direct deployments are never hijacked by host/developer proxies.
- **Three explicit modes (zero new third-party dependencies in TS, Python, and Rust)**:
  1. **`none`** (default): direct connection, ignoring `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`/`NO_PROXY` and OS system proxies.
  2. **`env`**: **per-request** resolution of standard environment proxy variables across ALL 3 languages (NO OS system proxy fallback, NO CGI `REQUEST_METHOD` disablement, NO `~/.netrc` injection — identical deterministic semantics across TS, Python, and Rust!):
     - First evaluate `no_proxy` (falling back to `NO_PROXY` if unset/empty/whitespace-only; split on `,`, trim ASCII whitespace, ignore empty or unparseable segments cleanly in env mode); if target matches, connect directly.
     - Look up scheme-specific env var (`http_proxy` -> `HTTP_PROXY` for `http://`; `https_proxy` -> `HTTPS_PROXY` for `https://`), treating empty/whitespace-only values as unset; if unset, fall back to `all_proxy` -> `ALL_PROXY`.
     - If no env proxy applies -> connect directly.
     - If a value is selected: trim ASCII whitespace; if it contains no `://`, normalize scheme-less `host:port` to `http://<trimmed>`; then validate with the strict proxy URL validator (`http://` or `https://` only, non-empty host, empty or `/` path, no `?query`/`#fragment`, valid `%XX` escapes). If invalid or unsupported scheme (e.g. `socks5://`) -> **fail closed** at request time with retryable `ModelError('transport', true, details: { transport: { source: 'send-exception', elapsedMs } })` (zero env value / credential leak; never silently bypass a configured proxy!). Note: because `http_proxy`/`https_proxy` takes precedence over `all_proxy`, a valid `HTTPS_PROXY=http://...` alongside `ALL_PROXY=socks5://...` works cleanly.
  3. **`custom`**: explicit proxy URL(s) and optional `noProxy` bypass list (`{ url }` OR `{ http?, https? }`, plus optional `noProxy: string[]`):
     - **Fail-fast validation (`400 invalid-proxy`; register `"invalid-proxy": 400` in Python `util/codes.py` `ERROR_STATUS`) at protocol construction time**:
       - Reject unknown keys in TS options & Python dicts; in Python dicts accept `noProxy` or `no_proxy` (reject simultaneous `noProxy` + `no_proxy`), and reject bare `str` passed to `no_proxy` (must be a non-str sequence/iterable of strings);
       - `url` and `http`/`https` are mutually exclusive; at least one of `url`, `http`, or `https` must be provided;
       - Supported proxy URL schemes are strictly **`http://` and `https://`** across all 3 languages (no `socks5://` — avoids requiring new optional crates/packages);
       - Proxy URL must have a valid non-empty host, optional port, optional userinfo (`user@` or `user:pass@` with valid `%XX` percent-encoding — reject malformed `%` escapes!), empty or `"/"` path, NO `?query`, NO `#fragment`, and NO leading/trailing whitespace or ASCII control characters;
       - Each `noProxy` entry must be a non-empty ASCII string with no whitespace, commas, or ASCII control characters, rejecting invalid CIDR masks (`10.0.0.0/99`, `::1/200`), invalid ports (`host:0`, `host:99999`, `host:abc`), bare `"."`, and wildcards anywhere other than exact `"*"` (reject `*.example.com` with `400 invalid-proxy`).
     - **`noProxy` matching rules (ONE identical matcher implemented in TS `llm/proxy.ts`, Python `llm/proxy.py`, and Rust `llm/proxy.rs`)**:
       - `*` matches every target host (including IPv4/IPv6 literals!);
       - Case-insensitive exact hostname or IP literal (stripping `[...]` around IPv6), with optional `:port` matching only that target port (defaulting target port to `80` for `http` / `443` for `https`; do NOT misparse unbracketed IPv6 like `::1` as `host:port` — only split `:port` on `[ipv6]:port` or single-colon `host:port` / `ipv4:port`);
       - Domain suffix `.example.com` or `example.com` matches `example.com` and `*.example.com` (never `notexample.com`);
       - IPv4/IPv6 CIDR (e.g. `127.0.0.0/8`, `10.0.0.0/8`, `::1/128`) matches IP literal target hosts within range.
     - **Rust `reqwest` custom closure (MUST NOT use `reqwest::NoProxy::from_string` or `Matcher::from_system`)**: because `hyper-util 0.1.20` (`reqwest 0.13.5`) ignores `:port`, does not match `*` on IP literals, does not strip `[...]` on IPv6, and `Matcher::from_system` diverges on uppercase-vs-lowercase / OS system proxies / CGI `REQUEST_METHOD` / snapshot-vs-per-request, Rust MUST build BOTH `Env` and `Custom` clients via `Client::builder().redirect(Policy::none()).no_proxy().proxy(reqwest::Proxy::custom(move |url| ...))` backed by `llm/proxy.rs`'s exact matcher (and in `Env` mode pre-validate the resolved env proxy for the target URL in `open_sse_response` before sending so malformed/`socks5://` selected env vars fail closed with `send-exception`!).

### 6.2 Security, Redirect & Diagnostic Invariants Under Proxy
- **Zero proxy credential leakage**: proxy URLs may contain Basic Auth userinfo (`http://user@proxy.corp:8080` or `http://user:pass@proxy.corp:8080`). Whenever username OR password is present (including username-only `user@`), send `Proxy-Authorization: Basic base64(utf8(unquote(user) + ":" + unquote(pass ?? "")))`. Userinfo MUST be redacted (`***`) in Rust `Debug` impls (`ProxyConfig`, `CustomProxyConfig`, `DefaultProtocol`), Python `__repr__`, and MUST NEVER appear in `Error.message`, `Error.details`, `journal.jsonl`, or `WatchStream`.
- **Never follow redirects**: preserve `redirect: 'manual'` (TS), `allow_redirects=False` (Python), and `Policy::none()` (Rust) even when routing through a proxy.
- **Transport classification**: proxy connection refusal, TLS handshake failure, invalid/unsupported selected `env` proxy, or HTTP `CONNECT` tunnel non-200 failure maps to retryable `ModelError('transport', true, details: { transport: { source: 'send-exception', elapsedMs } })`; direct HTTP forward proxy `407` maps to non-retryable `invalid-request` with `details = undefined/None` across ALL 3 protocols in ALL 3 languages (zero body/auth leak); upstream HTTP 5xx/429/SSE frames retain identical diagnostic and `Retry-After` handling.
- **Zero `implementation_hash` impact**: proxy configuration lives strictly on `DefaultProtocol` (transport layer), never inside persisted session bindings or `Profile`.

### 6.3 Language-Idiomatic Public Surfaces & Selected-Entry Dispatch
- **Rust (`rust/src/llm/proxy.rs`, `rust/src/llm.rs`, `rust/src/llm/attempt.rs`, `rust/src/lib.rs`)**:
  - Export `ProxyConfig` (`None` | `Env` | `Custom(CustomProxyConfig)` with `ProxyConfig::none()`, `ProxyConfig::env()`, `ProxyConfig::url(...)`), `CustomProxyConfig` (builder methods `new()`, `with_url`, `with_http`, `with_https`, `with_no_proxy`), and upgraded `DefaultProtocol` (`DefaultProtocol::new()`, `DefaultProtocol::default()`, `DefaultProtocol::from_env_proxy() -> Result<Self>`, `DefaultProtocol::with_proxy(ProxyConfig) -> Result<Self>`, `DefaultProtocol::proxy_config(&self) -> &ProxyConfig`).
  - **Infallible lazy direct `Client` + explicit `0.x` constructor migration**: `DefaultProtocol` transitions from a unit struct to a `Clone + Send + Sync` struct. `DefaultProtocol::new()` / `Default::default()` (and `AgentServerOptions.protocol = None`) share an infallible lazy `OnceLock<Result<Client, ()>>` direct client (reusing keep-alive connections without ever panicking in `Default::default()` — falling back to `send-exception` if TLS initialization somehow fails). `DefaultProtocol::with_proxy(cfg)` / `from_env_proxy()` validate `ProxyConfig` eagerly (`400 invalid-proxy`) and build a reusable pooled `reqwest::Client`. Existing Rust callers using unit literal `DefaultProtocol` migrate to `DefaultProtocol::new()` / `DefaultProtocol::default()`; callers leaving `AgentServerOptions.protocol = None` require zero changes.
  - Add defaulted method `async fn stream_with_entry(&self, request: Value, _entry: &Value) -> Result<ModelStream> { self.stream(request).await }` to `Protocol` trait (100% source-compatible for custom `Protocol` decorators wrapping `DefaultProtocol`), update `llm/attempt.rs:56` to call `p.stream_with_entry(req, model_entry).await`, and override it on `DefaultProtocol` to pass the exact selected catalog entry and its cached `Client` to the 3 wire adapters.
- **Python (`python/src/solaris_agent/llm/proxy.py`, `default_protocol.py`, `util/codes.py`, `__init__.py`)**:
  - Register `"invalid-proxy": 400` in `util/codes.py` (`ERROR_STATUS`).
  - Export `ProxyConfig` (`ProxyConfig.none()`, `ProxyConfig.env()`, `ProxyConfig.from_url(url, no_proxy=...)`, `ProxyConfig.custom(url=None, http=None, https=None, no_proxy=())`) from `solaris_agent` and `solaris_agent.llm`.
  - Extend `DefaultProtocol(proxy=None)` (and `ChatCompletions(proxy=None)`, `OpenAIResponses(proxy=None)`, `AnthropicMessages(proxy=None)`) accepting `None | "none" | "env" | "http(s)://..." | ProxyConfig | dict` — 100% backwards-compatible with `DefaultProtocol()`. Also support `async with DefaultProtocol(...)` context manager (caller owns `await protocol.close()` when passing a custom protocol to `create_agent_server`).
  - Keep `aiohttp.ClientSession(trust_env=False)` ALWAYS and pass resolved `proxy=` (stripped of userinfo) + `proxy_auth=aiohttp.BasicAuth(user, password, encoding="utf-8")` per request (explicit `encoding="utf-8"` prevents `aiohttp`'s default `latin1` crash on UTF-8 proxy passwords!).
- **TypeScript (`typescript/src/llm/proxy.ts`, `typescript/src/llm/httpTransport.ts`, `typescript/src/llm/defaultProtocol.ts`, `typescript/src/llm/attempt.ts`, `typescript/src/index.ts`)**:
  - Keep `export const defaultProtocol: ProviderProtocol` (100% backwards-compatible direct transport using `fetch()`).
  - Export `ProxyConfig`, `CustomProxyConfig`, `DefaultProtocolOptions`, and `createDefaultProtocol(options?: DefaultProtocolOptions): ProviderProtocol` accepting `proxy?: 'none' | 'env' | string | ProxyConfig`.
  - Track created instances in a module-private `WeakMap<ProviderProtocol, NormalizedProxyConfig>` so `llm/attempt.ts` dispatches ANY `createDefaultProtocol(...)` instance via `streamDefaultProtocol(..., selectedEntry, proxyConfig)` (fixing reference-equality `protocol === defaultProtocol`).
  - Fast path (`proxy === 'none'` or bypassed by `noProxy` / unmatched scheme): continue calling `fetch(url, ...)`.
  - Proxied path (`httpTransport.ts`, zero deps using `node:http`, `node:https`, `node:tls`):
    - **Forward (`http://` target)**: send `POST <full-absolute-url>` over `http.request` (for `http://` proxy) or `https.request` (for `https://` proxy) with `Host` and optional `Proxy-Authorization` (UTF-8 Base64).
    - **Tunnel (`https://` target)**: send cleartext/TLS `CONNECT <targetAuthority>` (keeping brackets on IPv6 e.g. `[::1]:8443`) using `http.request` (for `http://` proxy) or `https.request` (for `https://` proxy — TLS-in-TLS!), sending **ONLY `Host` and optional `Proxy-Authorization` on `CONNECT` (NEVER upstream `Authorization`, `x-api-key`, or `provider.endpoint.headers`!)**; on `200`, if `head.length > 0` call `socket.unshift(head)` BEFORE `tls.connect({ socket, ...(isIpLiteral(hostname) ? {} : { servername: hostname }) })` (RFC 6066: omit SNI for IPv4/IPv6 literals!), then issue `https.request({ createConnection: () => tlsSocket, agent: false, ... })`.
    - **Web `Response` synthesis**: construct `Headers` from `res.rawHeaders` pairs (preserving duplicate headers such as `Retry-After`); pass `null` body (destroying `IncomingMessage`) for null-body statuses `204 | 205 | 304` (preventing `new Response(stream, { status: 204 })` `TypeError`), and a `ReadableStream<Uint8Array>` otherwise.
    - **`AbortSignal` & diagnostic ownership**: check `signal.throwIfAborted()` before dialing; attach abort listener that immediately destroys any active connect request, tunnel socket, HTTP request, and response stream across every phase and removes the listener on settle; `httpTransport.ts` throws raw errors without emitting `send-exception` so protocol adapters run `signal.throwIfAborted()` first, preserving `cancel > interrupt > turnDurationMs > stream-idle-timeout` precedence!

---

## 7. Impact on Existing Tests
- Update existing `transport_diagnostics` and `details === undefined|None` tests across all 3 languages (`typescript/test/transport-diagnostics.test.ts`, `typescript/test/stream-error-frame.test.ts`, `python/tests/test_transport_diagnostics.py`, `python/tests/test_non_sse_response.py`, `rust/src/llm/transport_diagnostics.rs`, `rust/tests/transport_diagnostics.rs`, `rust/src/llm/chat_completions/tests.rs`) to assert structured `details.transport` / `details` (including 2xx non-SSE `invalid-stream` in TS and `upstream.type` without `upstream.message`), zero prose leakage, and zero default `stderr` output.
- Update any TS test asserting `invalid-stream` on an empty custom stream (to `incomplete-stream`), and update single-attempt failure tests (`v0-8-0` `failOnceWith502` in TS/Python, `v0-12-0` recall failure in TS, and stalled-stream `streamIdleTimeoutMs` tests in TS/Python) to pass `modelRetry: { maxAttempts: 1 }` where immediate single-attempt failure is what the test intentionally asserts.
- Update Rust tests constructing unit literal `DefaultProtocol` (`rust/tests/v0_6_0_settle_gate_task_board_and_fork.rs:127,220,1104`) to `DefaultProtocol::new()` / `DefaultProtocol::default()`.
