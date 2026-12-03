# Design: v0.15.0 Tool Call Arguments Integrity & Context-Percentage-Aware Output Limits

## 1. Design Principles & Non-Negotiable Invariants

1. **Zero destructive JSON slicing**: No code path in TypeScript, Python, or Rust may substring-slice a JSON `toolCalls[].arguments` string by characters or bytes and persist broken JSON.
2. **Never truncate normal model-generated `edit`/`write` arguments**: Model-generated tool call arguments up to `256 KiB` serialized inner JSON bytes (~64K output tokens) stay 100% verbatim in `conv:<cid>:msg:<idx>.toolCalls[].arguments`.
3. **Never silently collapse malformed `tool_use.input` to `{}` on Anthropic wire**: Unify all three languages so invalid/legacy-truncated JSON (including non-finite numbers such as `NaN`/`Infinity`/`1e999`) replays as `{"_raw": boundedPrefix}` and non-object JSON replays as `{"_value": parsed}`, retroactively healing already-corrupted legacy v0.14.0 sessions on disk.
4. **Context-percentage-aware backstop (`10%` of `contextTokens`)**: Tool output truncation (`artifactRef` / `p1.`) exists strictly to prevent huge outputs from eating the model's context window. Limits scale automatically with `activeBinding.model`'s `contextTokens`, with a generous `64 KiB` fallback when `contextTokens` is unavailable.
5. **Mathematical `MAX_RECORD_BYTES = 1 MiB` safety without raising `MAX_RECORD_BYTES`**: `commitCallTerminal`, `PairReceipts`, late scheduling materialization (`materialize_late_scheduling_results` / `schedulingTurn`), `recall_context`, TypeScript's `request:<ref>` (`FrozenRequest`), and `BatchAdmit` (across any realistic batch within `call.rawArguments` `64 KiB` inline boundary — up to 14 simultaneous `60 KiB` inline calls or 64+ parallel `> 64 KiB` offloaded calls) MUST remain strictly below `1 MiB` even under parallel fan-out and adversarial JSON-escape-heavy payloads (e.g., `\u0000`, `\"`), while preserving `SESSION_SCHEMA_VERSION = 6` and `0` new third-party dependencies.
6. **Strict 6-layer acyclic DAG**: New shared limit constants and pure calculators live in L1 `definitions/` (zero upward imports, zero SCCs across TS, Python, Rust).

---

## 2. Shared Helpers: `serializedInnerJsonBytes`, Strict Finite JSON, and UTF-8 Safe Slicing

### 2.1 `serializedInnerJsonBytes(s)`
To guarantee `Journal` commits never blow `MAX_RECORD_BYTES = 1 MiB` under adversarial JSON escaping (`\u0000` expands 6×, `"`/`\`/`\n` expand 2×) while keeping exact 1:1 intuitive byte boundaries for normal ASCII/UTF-8 text:

```text
serializedInnerJsonBytes(s: string) -> int:
  // UTF-8 byte length of JSON-stringified `s` (with UTF-8 non-ASCII emitted directly),
  // minus the 2 surrounding quote bytes `""`.
  return utf8Bytes(jsonStringifyUtf8(s)) - 2
```

- TS: `Buffer.byteLength(JSON.stringify(s), 'utf8') - 2` (after sanitizing lone UTF-16 surrogates via `Buffer.from(s, 'utf8').toString('utf8')` whenever `s` comes from untrusted/malformed raw strings).
- Python: `len(json.dumps(s, ensure_ascii=False).encode("utf-8")) - 2`
- Rust: `serde_json::to_string(s).unwrap().len() - 2`

### 2.2 Strict RFC 8259 Finite JSON Parsing
Both `summarizeToolArguments` and `anthropic-messages` `parseToolUseInput` MUST reject non-finite JSON numbers (`NaN`, `Infinity`, `-Infinity`, and overflowed exponents like `1e999`) consistently across all 3 languages (preventing Python `json.dumps(..., allow_nan=False)` `ValueError` crashes and JS `Infinity -> null` divergence from Rust `serde_json`):
- **Python**: `json.loads(s, parse_constant=_reject_non_finite)` followed by recursive `math.isfinite` check on every `float` leaf; any non-finite value is treated as invalid JSON.
- **TypeScript**: `JSON.parse(s)` followed by recursive `Number.isFinite` check on every `number` leaf; any non-finite value is treated as invalid JSON.
- **Rust**: `serde_json::from_str::<Value>(s)` already enforces finite RFC 8259 numbers natively.

### 2.3 Safe UTF-8 Prefix Slicing & Code-Point Key Sorting
- `utf8CodepointPrefix(s, maxBytes)` MUST NEVER split a multi-byte UTF-8 sequence or a UTF-16 surrogate pair. In TypeScript, sanitize malformed strings with lone surrogates via `Buffer.from(s, 'utf8').toString('utf8')` before slicing so `persistableReplacer` never throws `TypeError('unpaired surrogate')`.
- `serializedPrefix(s, maxSerializedInnerBytes)` finds the longest UTF-8 codepoint prefix `p` of sanitized `s` with `serializedInnerJsonBytes(p) <= maxSerializedInnerBytes` via binary search over UTF-8 char boundaries.
- Key sorting in `summarizeToolArguments` MUST use **Unicode code-point (UTF-8 byte) order** across all 3 languages (matching Python `sorted()` and Rust `str::cmp`; in TypeScript, compare by `Buffer.compare(Buffer.from(a, 'utf8'), Buffer.from(b, 'utf8'))` rather than UTF-16 `Array.prototype.sort()`).

---

## 3. Pillar 1: Historical `toolCalls[].arguments` Integrity & Wire Replay

### 3.1 Constants (Identical Across All 3 Languages)

| Constant | Value | Purpose |
|---|---|---|
| `INLINE_ARGUMENT_BYTES` (unchanged threshold; Py/Rust now check serialized bytes) | `65,536` (`64 KiB`) | `call:<ref>.rawArguments` disk offload threshold (`v0.12.0` `parse_offload_stub` compatibility) |
| `MAX_RAW_ARGUMENTS_BYTES` (unchanged) | `1,048,576` (`1 MiB`) | Oversized argument rejection threshold |
| `MESSAGE_TOOL_ARGUMENTS_INLINE_BYTES` | `262,144` (`256 KiB`) | Per-call verbatim inline cap (in `serializedInnerJsonBytes`) on `conv:*:msg:*.toolCalls[].arguments` |
| `BATCH_MESSAGE_ARGUMENTS_BUDGET_BYTES` | `393,216` (`384 KiB`) | Upper cap on total serialized `msg.toolCalls[].arguments` in a single `BatchAdmit` |
| `BATCH_ADMIT_ROW_CAP_BYTES` | `917,504` (`896 KiB`) | Total serialized Commit 1 / `BatchAdmit` row target (leaves `128 KiB` headroom below `MAX_RECORD_BYTES = 1 MiB`) |
| `ARG_SUMMARY_MAX_FIELD_BYTES` | `512` | Max `serializedInnerJsonBytes` of a single preserved top-level scalar string |
| `ARG_SUMMARY_MAX_SCALARS_BYTES` | `4,096` | Max total preserved top-level scalar entries in a Tier-1 summary |
| `ARG_SUMMARY_MAX_OMITTED_NAMES` | `64` | Max field names listed in `_omittedFields` |
| `ARG_SUMMARY_MAX_OMITTED_KEY_BYTES` | `128` | Max `serializedInnerJsonBytes` of a single key name in `_omittedFields` |
| `ARG_SUMMARY_MAX_OMITTED_TOTAL_BYTES` | `2,048` | Max total serialized bytes spent on `_omittedFields` array |
| `ARG_SUMMARY_MAX_TOTAL_BYTES` | `8,192` | Hard ceiling on `serializedInnerJsonBytes(summaryJson)` for any Tier-1 summary |
| `ARG_SUMMARY_INVALID_PREVIEW_BYTES` | `1,024` | Max `serializedInnerJsonBytes` for `_preview` on huge invalid JSON arguments |
| `ARG_SUMMARY_PARSE_LIMIT_BYTES` | `2,097,152` (`2 MiB`) | Max UTF-8 bytes to attempt `JSON.parse` when summarizing arguments |
| `ANTHROPIC_RAW_FALLBACK_BYTES` | `8,192` | Max UTF-8 bytes for `{"_raw": ...}` on Anthropic wire replay of malformed JSON |

### 3.2 `call:<ref>.rawArguments` Serialized Offload Alignment (Python & Rust Fix)
- **TypeScript** (`arguments.ts:112-119`) already checks `utf8Bytes(JSON.stringify(rawArguments)) <= 65_536`.
- **Python** (`arguments.py`) and **Rust** (`arguments.rs`) MUST offload `call:<ref>.rawArguments` to `artifacts/<sha256>.json` whenever `len(utf8Bytes(jsonSerialize({"raw": raw_arguments}))) > 65_536` (`INLINE_ARGUMENT_BYTES`), shutting down the 6× `\u0000` expansion exploit (`3 × 60 KiB \u0000` = `1.08 MiB` inline) while guaranteeing offloaded stub `bytes > 65_536` (`parse_offload_stub` and `toolFacts` remain 100% compatible).
- Note on `v0.12.0` anti-spoof boundary: `call:<ref>.rawArguments` preserves `bytes > 65_536` for offloaded stubs. Up to 14 simultaneous `60 KiB` inline calls (`~840 KiB`) fit cleanly below `1 MiB` alongside Tier-2 summaries; any call `> 64 KiB` serialized offloads to a ~90 B stub on `call:<ref>`, so even 64 parallel `256 KiB` calls have tiny `call:<ref>` footprint and zero `413`.

### 3.3 `BatchAdmit` Allocation Algorithm (`selectMessageToolArguments`)

Given ordered `batchEntries` (`0..K-1`) and the **exact serialized byte size** `fixedCommitOverhead` of all other changes in the same `BatchAdmit` / Commit 1 Journal row (`request:<ref>` + `attempt:<ref>:<k>` in Python/Rust, `conversationChange`, `assistantMsg` shell without `toolCalls[].arguments`, and all `K` `call:<ref>` records including their `callPersistedRawArguments`):

1. `remainingBatchBudget = max(0, min(BATCH_MESSAGE_ARGUMENTS_BUDGET_BYTES, BATCH_ADMIT_ROW_CAP_BYTES - fixedCommitOverhead))`.
   - For a single `200 KiB` `write`/`edit`: `call.rawArguments` is offloaded (~90 B), `fixedCommitOverhead` is ~2–10 KiB, so `remainingBatchBudget = 384 KiB` -> `200 KiB` stays **100% verbatim**!
   - For 4 parallel `55 KiB` calls: `fixedCommitOverhead ≈ 230 KiB`, `remainingBatchBudget = 384 KiB`, `sum(eligible) ≈ 225 KiB <= 384 KiB` -> **all 4 calls stay 100% verbatim**!
2. For each entry `i`:
   - `rawSer = serializedInnerJsonBytes(entry.rawArguments)`.
   - `isEligible = !entry.isOversized && rawSer <= MESSAGE_TOOL_ARGUMENTS_INLINE_BYTES`.
3. Partition into `forced` (`!isEligible`) and `eligible` (`isEligible`).
4. Build Tier-1 summary `t1[i] = summarizeToolArguments(...)` and Tier-2 minimal summary `t2[i] = minimalArgumentSummary(...)` (~130 B) for `forced` entries.
   - Compute `forcedT1Total = sum(serializedInnerJsonBytes(t1[i]) for i in forced)`.
   - If `forcedT1Total <= remainingBatchBudget`, use `t1[i]` for `forced` and subtract `forcedT1Total` from `remainingBatchBudget`; otherwise use `t2[i]` for `forced` and subtract `sum(serializedInnerJsonBytes(t2[i]))` (clamped at `0`).
5. If `sum(rawSer[i] for i in eligible) <= remainingBatchBudget`:
   - Keep **ALL** `eligible` entries 100% verbatim (`out[i] = entry.rawArguments`)!
6. Else (large parallel batch where `eligible` entries exceed `remainingBatchBudget`):
   - Pre-build `t1[i]` and `t2[i]` for every `i in eligible`.
   - Choose `fallback[i] = t1[i]` if `sum(serializedInnerJsonBytes(t1[i])) <= remainingBatchBudget`, else `fallback[i] = t2[i]` (Tier-2 compact fallback guarantees `K` summaries NEVER exceed remaining budget!).
   - `baseFallbackTotal = sum(serializedInnerJsonBytes(fallback[i]) for i in eligible)`.
   - `extraBudget = max(0, remainingBatchBudget - baseFallbackTotal)`.
   - Sort `eligible` indices by `(rawSer[i] ASC, i ASC)` (deterministic tie-break by original call index; keeps smaller calls like `read_file`/`glob` verbatim first).
   - For each `i` in sorted order:
     - `delta = max(0, rawSer[i] - serializedInnerJsonBytes(fallback[i]))`.
     - If `delta <= extraBudget`: `out[i] = entry.rawArguments`; `extraBudget -= delta`.
     - Else: `out[i] = fallback[i]`.

### 3.4 Deterministic `summarizeToolArguments` (Tier-1 `<= 8 KiB` Hard Cap & Tier-2 Minimal)

Reserved metadata keys (never copied from user object):
```text
RESERVED_SUMMARY_KEYS = {
  "_argumentsTruncated", "_argumentsOversized", "_invalidJsonArguments",
  "_totalBytes", "_omittedFields", "_omittedFieldCount", "_artifactRef",
  "_nonObject", "_preview"
}
```

**Tier-2 minimal summary** (`minimalArgumentSummary(totalBytes, isOversized, artifactRef?)`):
- Compact JSON object `<= 160` bytes:
  `{ (isOversized ? "_argumentsOversized" : "_argumentsTruncated"): true, "_totalBytes": totalBytes, ...(artifactRef && !isOversized ? { "_artifactRef": artifactRef } : {}) }`.

**Tier-1 rich summary** (`summarizeToolArguments(rawArguments, { isOversized, artifactRef? })`):
1. `totalBytes = utf8Bytes(rawArguments)`.
2. If `totalBytes > ARG_SUMMARY_PARSE_LIMIT_BYTES` (`2 MiB`):
   - Return `minimalArgumentSummary(totalBytes, isOversized, artifactRef)` (uniform handling regardless of `isOversized`; never falsely labels valid `> 2 MiB` JSON as `_invalidJsonArguments`!).
3. Attempt strict finite RFC 8259 JSON parse (§2.2):
   - **Case A — Valid JSON object (`{ ... }`)**:
     - `out = {}`, `preservedBytes = 0`, `omittedAll = []`.
     - Iterate keys in **Unicode code-point (UTF-8 byte) ascending order**:
       - If `key in RESERVED_SUMMARY_KEYS`: push `key` to `omittedAll`; continue.
       - Check short scalar: `null` | `boolean` | finite `number` | (`string` with `serializedInnerJsonBytes(val) <= 512`).
       - If short scalar: compute `entryBytes = utf8Bytes(jsonSerialize(key)) + utf8Bytes(jsonSerialize(val)) + 2`. If `entryBytes <= 640` and `preservedBytes + entryBytes <= 4,096`, set `out[key] = val` and `preservedBytes += entryBytes`; continue.
       - Otherwise: push `key` to `omittedAll`.
     - Attach `(isOversized ? "_argumentsOversized" : "_argumentsTruncated"): true`, `"_totalBytes": totalBytes`, and `if (artifactRef && !isOversized) "_artifactRef": artifactRef`.
     - If `omittedAll.length > 0`:
       - Build `listed = []`, `omittedBytes = 2` (`[]`).
       - For each `k` in `omittedAll` (up to `64` items):
         - `safeK = serializedPrefix(k, 128)` (`serializedInnerJsonBytes(safeK) <= 128`).
         - `itemBytes = serializedInnerJsonBytes(safeK) + 3` (`""` + `,`).
         - If `omittedBytes + itemBytes > ARG_SUMMARY_MAX_OMITTED_TOTAL_BYTES` (`2,048`): break.
         - `listed.push(safeK)`; `omittedBytes += itemBytes`.
       - If `listed.length > 0`: `out["_omittedFields"] = listed`.
       - If `listed.length < omittedAll.length`: `out["_omittedFieldCount"] = omittedAll.length`.
     - Serialize compact JSON `res`.
     - **Hard ceiling assertion**: If `serializedInnerJsonBytes(res) > ARG_SUMMARY_MAX_TOTAL_BYTES` (`8,192`), fall back to `minimalArgumentSummary(...)`. Return `res`.
   - **Case B — Valid non-object JSON**:
     - Return compact JSON `{ (isOversized ? "_argumentsOversized" : "_argumentsTruncated"): true, "_totalBytes": totalBytes, "_nonObject": true, ...(artifactRef && !isOversized ? {"_artifactRef": artifactRef} : {}) }`.
   - **Case C — Invalid JSON (or non-finite numbers)**:
     - `preview = serializedPrefix(rawArguments, ARG_SUMMARY_INVALID_PREVIEW_BYTES)` (`serializedInnerJsonBytes(preview) <= 1,024`, safe UTF-8 / no lone surrogates).
     - Return compact JSON `{ "_invalidJsonArguments": true, ...(isOversized ? {"_argumentsOversized": true} : {}), "_totalBytes": totalBytes, "_preview": preview, ...(artifactRef && !isOversized ? {"_artifactRef": artifactRef} : {}) }`.

### 3.5 `anthropic-messages` Wire Replay Hardening (All 3 Languages)

Unified helper `parseToolUseInput(rawArgs)` in `typescript/src/llm/anthropicMessages.ts`, `python/src/solaris_agent/llm/anthropic_messages.py`, and `rust/src/llm/anthropic_messages.rs`:
1. If `rawArgs` is already a JSON object (`dict` in Python): verify finite numbers (fallback `{"_raw": ...}` if non-finite), return shallow copy.
2. If `rawArgs` is a string:
   - Trim whitespace; if empty → return `{}`.
   - Attempt strict finite RFC 8259 JSON parse (§2.2):
     - If JSON object → return parsed object.
     - If valid non-object JSON → return `{"_value": parsed}`.
     - If parse fails (malformed / legacy-truncated / non-finite) → return `{"_raw": utf8CodepointPrefix(rawArgs, 8192)}` (sanitizing lone UTF-16 surrogates in TS; NEVER `{}`!).
3. Otherwise → return `{}`.

---

## 4. Pillar 2: Context-Percentage-Aware Tool Output & `read_artifact` Backstop Limits

### 4.1 Constants & `Profile.context` Configuration (L1 `definitions/`)

| Constant | Value | Notes |
|---|---|---|
| `TOOL_OUTPUT_BYTES_PER_TOKEN` | `4` | Matches SDK `estimateInputTokens` 4 chars/token heuristic |
| `DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO` | `0.10` | **10%** of active model's `contextTokens` |
| `MAX_TOOL_OUTPUT_CONTEXT_RATIO` | `0.50` | Maximum allowed `Profile.context.toolOutputContextRatio` |
| `MIN_TOOL_OUTPUT_BYTES` | `8,192` (`8 KiB`) | Dynamic floor (clamped by `min(ceiling, contextTokens * 4)`) |
| `MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES` | `4,096` (`4 KiB`) | Minimum allowed `Profile.context.maxToolOutputBytes` |
| `MAX_TOOL_OUTPUT_BYTES` | `262,144` (`256 KiB`) | Hard single-tool ceiling (default `maxToolOutputBytes`) |
| `DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES` | `65,536` (`64 KiB`) | Fallback when `contextTokens` is unavailable / standalone call |
| `BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES` | `393,216` (`384 KiB`) | Hard total inline cap across `K` parallel calls in one `PairReceipts` commit |
| `MIN_BATCH_PER_CALL_OUTPUT_BYTES` | `1,024` (`1 KiB`) | Minimum per-call page budget (ensures `read_artifact` & `load_skill` envelope + progress) |
| `ERROR_CONTENT_MAX_BYTES` | `8,192` (`8 KiB`) | Dedicated serialized bound for tool error receipts (`errorContent`), decoupled from `DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES` |

**New optional `Profile.context` fields (`conversation-runtime@0.8.0`)**:
- `toolOutputContextRatio?: number` (Python accepts `toolOutputContextRatio` or `tool_output_context_ratio`, dual-alias rejected; Rust: `ContextOptions.tool_output_context_ratio: Option<f64>` with `.with_tool_output_context_ratio(f64)`):
  - Validation (BOTH `defineProfile` AND `buildHostSurfaceSnapshot` in all 3 languages): explicit `null`/`None` rejected (`key in context` check in Python!), `bool` rejected, non-finite (`NaN`/`Infinity`) rejected, `<= 0` or `> 0.5` rejected -> `400 invalid-profile`.
- `maxToolOutputBytes?: number` (Python accepts `maxToolOutputBytes` or `max_tool_output_bytes`, dual-alias rejected; Rust: `ContextOptions.max_tool_output_bytes: Option<usize>` with `.with_max_tool_output_bytes(usize)`):
  - Validation (BOTH `defineProfile` AND `buildHostSurfaceSnapshot`): explicit `null`/`None` rejected, `bool`/non-integer rejected, `< 4,096` or `> 262,144` rejected -> `400 invalid-profile`.
- **Canonical surface descriptor (`surface/snapshot.{ts,py,rs}`)**:
  - Mirror `v0.13.0`'s `limits.modelRetry` canonicalization: ALWAYS emit a normalized `context` object containing `{ toolOutputContextRatio: effectiveRatio (default 0.10), maxToolOutputBytes: effectiveCeiling (default 262_144), ...(headroomTokens/compaction/recall when present) }` so `context: undefined/None`, `context: {}`, and `context: { toolOutputContextRatio: 0.10, maxToolOutputBytes: 262_144 }` produce **byte-identical canonical surface descriptors** (`updateSurface.changed === false`), while real changes yield `changed === true`.
- **`implementationHash` v6**: `Profile.context` is already excluded in all 3 languages -> zero `409 implementation-incompatible`.

### 4.2 Exact Dynamic Budget Formula (`resolveToolOutputLimit`, IEEE-754 `f64`)

All arithmetic uses IEEE-754 binary64 (`number` in TS, `float` in Python, `f64` in Rust) with `floor((contextTokens as f64) * ratio * 4.0)` and `saturating_mul` in Rust so all 3 languages produce bit-identical integers:

```text
resolveSingleToolOutputLimit(contextTokens?: int, profileContext?: ContextOptions) -> int:
  ratio = profileContext?.toolOutputContextRatio ?? 0.10
  ceiling = profileContext?.maxToolOutputBytes ?? 262_144
  if contextTokens is int and contextTokens > 0:
    windowBytes = contextTokens.saturating_mul(4)
    floorBytes = max(1_024, min(8_192, ceiling, windowBytes))
    raw = floor((contextTokens as f64) * ratio * 4.0) as int
    return min(ceiling, max(floorBytes, raw))
  return min(ceiling, 65_536)

resolveToolOutputLimit(contextTokens?: int, profileContext?: ContextOptions, batchSize: int = 1) -> int:
  singleLimit = resolveSingleToolOutputLimit(contextTokens, profileContext)
  if batchSize <= 1:
    return singleLimit
  ratio = profileContext?.toolOutputContextRatio ?? 0.10
  ceiling = profileContext?.maxToolOutputBytes ?? 262_144
  if contextTokens is int and contextTokens > 0:
    windowBytes = contextTokens.saturating_mul(4)
    batchFloor = max(1_024, min(16_384, ceiling.saturating_mul(batchSize), windowBytes))
    batchRatio = min(ratio * 2.0, 0.30)
    batchCap = min(393_216, max(batchFloor, floor((contextTokens as f64) * batchRatio * 4.0) as int))
  else:
    batchCap = 393_216
  perCallShare = max(1_024, floor(batchCap / batchSize))
  return min(singleLimit, perCallShare)
```

*(Note: Because `ceiling >= 4_096 >= 1_024` always, `effectiveLimit >= 1_024` is a universal invariant for every `contextTokens >= 1`, guaranteeing every continuation marker, `read_artifact` JSON page, and `load_skill` overflow envelope has sufficient headroom. For all practical batches `batchSize <= 384` — both OpenAI and Anthropic bound parallel tool calls well below 384 — `batchSize * perCallShare <= 384 KiB`.)*

**Exact values (default `ratio = 0.10`, `ceiling = 256 KiB`)**:

| Model `contextTokens` | `batchSize = 1` | `batchSize = 2` | `batchSize = 4` | `batchSize = 8` |
|---|---|---|---|---|
| `1,024` (tiny 1K) | `4,096 B` (window-clamped) | `2,048 B` | `1,024 B` | `1,024 B` |
| `8,192` (8K) | `8,192 B` (8 KiB) | `8,192 B` | `4,096 B` | `2,048 B` |
| `32,768` (32K) | `13,107 B` (12.8 KiB) | `13,107 B` | `6,553 B` | `3,276 B` |
| `65,536` (64K) | `26,214 B` (25.6 KiB) | `26,214 B` | `13,107 B` | `6,553 B` |
| `128,000` (128K) | **`51,200 B` (50 KiB)** | `51,200 B` | `25,600 B` | `12,800 B` |
| **`200,000` (200K)** | **`80,000 B` (~78 KiB)** | **`80,000 B`** | **`40,000 B`** | **`20,000 B`** |
| `1,000,000` (1M) | **`262,144 B` (256 KiB)** | **`196,608 B`** | **`98,304 B`** | **`49,152 B`** |
| Unspecified (fallback) | **`65,536 B` (64 KiB)** | `65,536 B` | `65,536 B` | `49,152 B` |

### 4.3 Call-Site Wiring Across All 3 Languages

Resolve `contextTokens` from `pinnedSurface.modelCatalog / providers` using the conversation's `activeBinding.model` (if missing, pass `undefined`/`None` -> `64 KiB` fallback), and thread `batchSize` into both domain tool execution AND built-in tool execution (`read_artifact`, `load_skill`, `recall_context`):

1. **Domain tool projection (`projectedToolReceipt` / `projected_content`)** — all 4 call sites (foreground domain, background finished in window, background service ready in window, recovered pending approval):
   - Plain `toModel` (no `parts` persisted): `textLimit = effectiveLimit`.
   - Multimodal `toModelParts` (when `parts` are persisted alongside `content`, causing 2× text storage on `call:<ref>` and `msg`): `textLimit = max(1_024, floor(effectiveLimit / 2))` so `serializedInnerJsonBytes(content) + serializedInnerJsonBytes(partsText) <= effectiveLimit`!
   - Fit check uses `serializedInnerJsonBytes(candidateText) <= textLimit` (including TS `legacyReceipt`'s `\n[artifact:<sha256>]` suffix when present; if appending that suffix crosses `textLimit`, route cleanly into `continuedReceipt`).
   - Truncated preview receipt enforces `serializedInnerJsonBytes(receiptContent) <= textLimit` via **binary search** over UTF-8 codepoint boundaries in ALL 3 languages (replacing TS `continuedText`'s 8-pass linear loop which could fail on escape-heavy `\u0000` payloads!), and emits `"limit":<effectiveLimit>` in the `read_artifact` continuation hint.
   - Tool error receipts (`errorContent`) stay explicitly bounded at `ERROR_CONTENT_MAX_BYTES = 8,192` serialized inner bytes across all 3 languages (decoupled from `DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES`).
2. **Built-in `read_artifact({ artifactRef, offset?, limit? })`**:
   - Compute `effectiveLimit = resolveToolOutputLimit(contextTokens, profile.context, batchSize)`.
   - Default `limit = effectiveLimit`; explicit `limit > effectiveLimit` safely clamps to `effectiveLimit`.
   - Remove TS `encodeArtifactPage`'s internal `8,192` clamp.
   - `encodeArtifactPage(..., effectiveLimit, maxJsonBytes = effectiveLimit)` enforces **`serializedInnerJsonBytes(encoded) <= maxJsonBytes`** across all 3 languages (which automatically implies `utf8Bytes(encoded) <= maxJsonBytes` and gives strict 1× outer JSONL bound!).
   - Keep `call.evidence = { value: page }` inline (strictly zero secondary artifact file; `receiptContent + evidence <= 514 KiB < 1 MiB` and `read_artifact` never writes `schedule.content`).
   - Standalone `readArtifactPage` / `encodeArtifactPage` default `maxJsonBytes = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES` (`65,536`).
   - Update `read_artifact` tool schema description in all 3 languages to describe the dynamic model-context-aware page limit.
3. **Built-in `load_skill({ id })`**:
   - Compute `skillInlineLimit = min(max(32_768, effectiveLimit), max(1_024, floor(393_216 / batchSize)))`.
   - Inline check uses `serializedInnerJsonBytes(encoded) <= skillInlineLimit`.
   - When exceeding `skillInlineLimit`: persist raw UTF-8 skill `body` via `addressDisplay` + `p1.` `call.continuation`, and cap overflow preview JSON to `serializedInnerJsonBytes(previewJson) <= effectiveLimit` using `minPreviewBudget = min(512, floor(effectiveLimit / 4))` and `"limit":<effectiveLimit>`.
   - Add `entry.name` shrinking to TS `discovery.ts` (matching Python & Rust) so long skill names cannot break tight `effectiveLimit` envelopes.
   - Export `SKILL_INLINE_RECEIPT_BYTES` in Rust (`definitions/skill.rs` & `lib.rs`) for 3-language parity.
4. **Built-in `recall_context` (Python & Rust `1 MiB` safety fix)**:
   - Persist `call.evidence` via `store_evidence` (offloads `> 16 KiB` to `artifacts/<sha256>.json` instead of duplicating `256 KiB` inline on `call:<ref>`).
   - If `serializedInnerJsonBytes(encoded) <= effectiveLimit`, return `encoded` inline; else persist the full UTF-8 recall JSON via `address_display` + `call.continuation` (`p1.`) and return a binary-searched preview JSON (`serializedInnerJsonBytes <= effectiveLimit`) with exact keys `{ "mode": "verbatim", "startUnitId", "endUnitId", "startMsgIndex", "endMsgIndex", "truncated": true, "artifactRef": p1, "totalBytes", "nextOffset", "preview", "hint" }` pointing to `read_artifact({"artifactRef": p1, "offset": nextOffset, "limit": effectiveLimit})`.

### 4.4 Storage, Scheduling, and TS `FrozenRequest` `1 MiB` Guardrails

1. **Eliminate redundant `call.schedule.content` & Python `call.schedule.parts` on new writes (All 3 Languages)**:
   - Newly committed `call:<ref>` records keep `call.schedule` strictly lightweight (`{ batchRef, callId, terminalOrder?, ack?, delivered?, deliveredRef?, originRefs?, askRequestRef? }`), NEVER duplicating `receiptContent` into `schedule.content` or `receiptParts` into `schedule.parts`.
   - All scheduling readers (`schedulingTurn.ts`, `scheduleProjection.ts`, `schedule_projection.py`, `schedule_projection.rs`) read `call.schedule.content ?? (call.status !== 'running' ? call.receiptContent : undefined)` and `call.schedule.parts ?? (call.status !== 'running' ? call.receiptParts : undefined)` (ensuring `running` calls never expose `content` while remaining 100% backwards-compatible with legacy v6 journals).
   - TS `records.ts` `isCallResultProducer` AND TS `records/metaIndex.ts` (`extractRowMeta` `isResultProducer`) MUST both check `status === 'succeeded' || (status === 'backgrounded' && (typeof val.receiptContent === 'string' || (isJsonObject(val.schedule) && typeof val.schedule.content === 'string')) && val.evidence != null)` so backgrounded service-ready calls remain indexed as valid result producers for warm-index `read_artifact`, `artifactSource`, and cross-conversation handoffs!
   - TS `parseCallSchedule` (`records.ts:138-139`) and `boundedResult` (`scheduleProjection.ts:162-165`) validate legacy `schedule.content` and `receiptContent` using `serializedInnerJsonBytes(content) <= MAX_TOOL_OUTPUT_BYTES` (`262,144`), preventing false `503 corrupt-session`.
   - Single `call:<ref>` worst case is now `rawArguments (<= 64 KiB) + prepared (<= 64 KiB) + evidence (<= 16 KiB) + receiptContent+receiptParts (<= 256 KiB) = <= 400 KiB << 1 MiB`!
2. **`PairReceipts` (`commitBatchReceipts`) ACK chunking safety & Recovery double-delivery guard (All 3 Languages)**:
   - When `toolScheduling` is enabled and `K` calls include both finished receipts (`sum <= 384 KiB`) and still-running sibling `call:<ref>` ACK updates (`schedule.ack`), check total serialized bytes of `ackCallUpdates + toolMessages + conversationChange`.
   - If `<= 768 KiB` (all normal batches): commit in a single atomic row unchanged.
   - If `> 768 KiB`: commit `ackCallUpdates` in bounded `<= 512 KiB` chunks inside the same `commitLock` immediately prior to committing `toolMessages + conversationChange`, guaranteeing `PairReceipts` never hits `413 record-too-large`.
   - **Crash-recovery double-delivery guard (`recovery.{ts,py,rs}`)**: Whenever crash recovery settles and synchronously pairs an unpaired `call:<ref>` whose `schedule.ack` is already set (e.g., SIGKILL hit between an ACK chunk commit and `PairReceipts` while another sibling has an active HITL interaction keeping the same `turnId` alive), recovery MUST also mark `schedule.delivered = true` on that settled `call:<ref>` record so subsequent steps of the resumed turn never re-deliver the already-paired call as a late scheduling result!
3. **Late Scheduling Materialization Row Cap (All 3 Languages)**:
   - **Python & Rust** (`runtime/context/schedule_projection.{py,rs}`): In `materialize_late_scheduling_results` (and keeping `build_scheduling_delivery_messages` strictly in sync with selected items), track the **exact serialized byte budget of the ENTIRE commit row**: `a_msg + t_msg` (including JSON-in-JSON escaping + `t_msg.parts`) + all selected `call_updates` (without `schedule.content`, each `<= 400 KiB`) `<= 768 KiB`, with **single-item forward progress** (`selected.len() > 0 && projectedRowBytes > 768 KiB => break`), emitting `delivered = true` updates ONLY for selected items and leaving any overflow late results queued for the next turn boundary.
   - **TypeScript** (`runtime/scheduler/scheduleProjection.ts`, `runtime/execution/sampling.ts`):
     - Raise `SCHEDULE_RESULT_BYTES` to `393,216` (`384 KiB`) and guarantee single-item forward progress in `selectResults` (`if (results.length > 0 && bytes + size > SCHEDULE_RESULT_BYTES) break;`).
     - In `sampling.ts:363`, if `request + attempt + deliveredChanges` serialized bytes exceed `768 KiB`, commit `request + attempt` + maximal prefix of `deliveredChanges` fitting `<= 768 KiB`, then commit remaining `deliveredChanges` in bounded `<= 512 KiB` chunks inside the same `commitLock`.
4. **TypeScript `FrozenRequest` (`request:<ref>`) `requestBody` Offloading (`storage/response.ts`, `storage/journalCodec.ts`, `storage/journal.ts`, `storage/fork.ts`)**:
   - Add `INLINE_REQUEST_PAYLOAD_BYTES = 65_536` (`64 KiB`) in `typescript/src/storage/response.ts`.
   - In `encodeResponses`:
     - Reject any caller-supplied pre-existing `'requestBody' in value` on `request:` with `corrupt()`.
     - After existing `resultBody` offloading and `withoutMessageBody` stripping on `request:<ref>`, if `Array.isArray(encoded.messages)` and `Buffer.byteLength(JSON.stringify(encoded), 'utf8') > INLINE_REQUEST_PAYLOAD_BYTES`:
       - Build payload `{ messages: encoded.messages, ...(encoded.tools === undefined ? {} : { tools: encoded.tools }), ...(encoded.scheduling === undefined ? {} : { scheduling: encoded.scheduling }), ...(encoded.schedulingHistory === undefined ? {} : { schedulingHistory: encoded.schedulingHistory }) }`.
       - Atomically write UTF-8 JSON bytes via `writeBody(path, body, responseArtifactsDir)` and store `requestBody: { artifactRef, bytes }`, deleting `messages`, `tools`, `scheduling`, `schedulingHistory` from the physical row (keeping `requestRef`, `purpose`, `owner`, `model`, `wireModel`, `providerId`, `budget`, `layer7Notices`, `announcedToolPool`, `toolFingerprints`, `result`/`resultBody`, `createdAt` inline!).
   - Dedicated `readRequestBody(path, ref, responseArtifactsDir)` validator: checks valid `{ artifactRef, bytes }` ref, reads `<sha256>.json` with SHA-256 verification, asserts allowed keys subset `['messages', 'tools', 'scheduling', 'schedulingHistory']` and `Array.isArray(decoded.messages)` (else `503 corrupt-session`).
   - In `decodeResponses`: hydrate `requestBody` on **ANY** `request:` record where `'requestBody' in value` (regardless of whether `result`/`resultBody` is present, covering attempt-1 writes!) BEFORE hydrating `withoutMessageBody` assistant message references. Legacy v6 inline `request:<ref>` records continue to decode unchanged.
   - **Warm-index & lazy-open codec ref hydration** (`storage/journalCodec.ts` `collectCodecRefs` + `storage/journal.ts` `candidateFor` / `materializeRecordUncached` / `openWindow`):
     - When `collectCodecRefs` encounters a physical `request:` row with `'requestBody' in value`, load `requestBody.messages` via `readRequestBody` to collect all `conv:<cid>:msg:<idx>` and `request:<responseRef>` codec dependencies before calling `decodeResponses`!
     - `decodeShallowRequestResult`, `readRequestAnnouncedToolPool`, and non-request shallow reads NEVER touch `requestBody` — O(1) shallow-read performance and `metaIndex` (`RequestMeta.resultBodyArtifactRef` / `Session.readArtifact` / `artifactSource`) stay 100% untouched!
   - **`storage/fork.ts`**:
     - When scanning physical `request:` rows, add `${val.requestBody.artifactRef}.json` to `responseFiles` (copied into forked session's artifacts dir).
     - Do **NOT** add `"_artifactRef"` found inside `msg.toolCalls[].arguments` to `required.mainFiles` (`call:<ref>.rawArguments` authoritatively owns argument artifact liveness, preventing any business tool argument containing `"_artifactRef"` from crashing `forkSession`).
