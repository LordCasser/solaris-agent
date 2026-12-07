# Proposal: v1.1.0 Upstream Error Diagnostics & Overflow Parity

## Why
Downstream hosts (such as Grow) cannot inspect why upstream LLM providers or relays rejected a request when an HTTP 4xx/5xx, 2xx non-SSE error body, or SSE error frame occurs:
1. L2 `llm/wire` parses `error.message` solely in memory to check `context-overflow` and immediately discards it (as well as dropping `status` and `upstream.type`/`upstream.code` on HTTP 4xx `invalid-request`, `model-auth`, `context-overflow`, `rate-limit`, and 2xx non-SSE / SSE failures).
2. `publicDiagnostics(code, details)` explicitly strips `upstream.message` and returns empty details for `invalid-request`, `model-auth`, and `context-overflow`.
3. `GENERIC_OVERFLOW_ERROR_TYPES` omits `"invalid_request"`, causing relays that emit `"type": "invalid_request"` or `"code": "invalid_request"` on context-window overflow to fail as fatal `invalid-request` instead of triggering automatic blocking compaction.

## What Changes
- **Root Shared Contracts (`session-service@1.1.0`, `model-catalog@1.1.0`)**:
  - Preserve bounded `upstream.{type?, code?, message?}` (where `message` is trimmed, non-empty, truncated safely to `<= 4096` UTF-8 bytes with **zero SDK-side content redaction** — redaction/display belongs to the caller/host) and HTTP `status?` across HTTP non-2xx (except HTTP 407 fast-return which stays zero-details), 2xx non-SSE error objects, and SSE error frames.
  - Extend `publicDiagnostics(code, details)` compatibly across `invalid-request`, `model-auth`, `context-overflow`, `model-error`, `rate-limit`, `transport`, and 2xx non-SSE `invalid-stream` so sanitized bounded diagnostics persist uniformly into `attempt.error.details`, `turn.error.details`, real-time `WatchStream` (`attempt_retry`, `turn_failed`), `Session.turns()`, and `SessionInspector.turns()`.
  - Keep `SESSION_SCHEMA_VERSION = 7` unchanged (100% compatible with existing `1.0.0` volumes) and keep `retryable` strictly derived from `code` (never inferred from `upstream.message`).
  - Add `"invalid_request"` to `GENERIC_OVERFLOW_ERROR_TYPES` with ASCII case-insensitive matching and non-400/413 numeric `code` rejection across all four SDKs.
- **Version Alignment (`v1.1.0`)**:
  - Bump root spec baseline and all four native SDKs (TypeScript, Python, Rust, Go + `go/mcp`) synchronously to **`1.1.0`** (with `session-service@1.1.0` and `model-catalog@1.1.0`; the other 10 unchanged shared schemas remain `@1.0.0`).
