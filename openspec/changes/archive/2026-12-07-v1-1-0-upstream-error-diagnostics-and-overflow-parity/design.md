# Design: v1.1.0 Upstream Error Diagnostics & Overflow Parity

## 1. Bounded `upstream` Structure (`<= 4096` UTF-8 Bytes, Zero SDK Redaction)
- **No SDK-invented redaction**: Downstream hosts control whether and how to redact or display `upstream.message`. The SDK never rewrites message substrings with heuristic regexes.
- **Deterministic bounds**: `upstream.message` trims leading/trailing whitespace, drops empty/whitespace-only strings, and truncates safely at a UTF-8 codepoint boundary to at most `4096` UTF-8 bytes (`MAX_UPSTREAM_MESSAGE_BYTES = 4096`).
- **Source precedence in `llm/wire`**:
  - Parsed JSON error object: `message` (string) -> `detail` (string).
  - Non-JSON HTTP non-2xx body (excluding HTTP 407): valid UTF-8 prefix (from the existing 8 KiB body buffer), trimmed, skipping raw HTML (`<!doctype` / `<html` case-insensitive prefix).
  - `upstream.type`: safe ASCII token `^[A-Za-z0-9_.:-]{1,64}$` (`!isFlatEnvelope`: `type` -> `error_type`; `isFlatEnvelope`: `error_type` -> non-all-digits `code`).
  - `upstream.code`: safe ASCII token `^[A-Za-z0-9_.:-]{1,64}$` from non-all-digits `code` when distinct from `upstream.type`.
- **HTTP 407 invariance**: Proxy HTTP 407 continues fast-returning `invalid-request` with zero body read and zero `details`.

## 2. `publicDiagnostics(code, details)` Per-Code Allowlist
All existing fields remain unchanged; new fields are strictly additive optional properties:
- `transport`: `{ transport: { source, elapsedMs, bytes?, status? }, upstream? }`
- `incomplete-stream`: `{ elapsedMs, bytes? }`
- `stream-idle-timeout`: `{ limit, elapsedMs }`
- `rate-limit`: `{ status?: 429, retryAfterMs?, upstream? }`
- `model-error`: `{ status?: 200..=599, upstream? }`
- `invalid-request`: `{ status?: 400..=499, upstream? }`
- `model-auth`: `{ status?: 401 | 403, upstream? }`
- `context-overflow`: `{ status?: 400 | 413, upstream? }`
- `invalid-stream`: mutually exclusive `{ status: 200..=299, code?, upstream? }` (strips `reason`) vs `{ reason }` (16-enum only; strips `status`/`code`/`upstream`).

## 3. Overflow Classifier Parity (`model-catalog@1.1.0`)
- `GENERIC_OVERFLOW_ERROR_TYPES = ["invalid_request_error", "invalid_request", "request_too_large", "bad_request", "api_error"]`.
- Match candidates ASCII case-insensitively (`to_ascii_lowercase` / `.toLowerCase()` / `.lower()` / `strings.ToLower`).
- Reject numeric JSON `code` values other than `400` and `413` consistently across all four SDKs.

## 4. Storage & Observation Continuity
- Persisted via existing `attempt.error.details` and `turn.error.details` under `SESSION_SCHEMA_VERSION = 7` (zero migration).
- `WatchStream` (`attempt_retry`, `turn_failed`), `Session.turns()`, and `SessionInspector.turns()` automatically expose identical sanitized diagnostics without side-channel drift.
