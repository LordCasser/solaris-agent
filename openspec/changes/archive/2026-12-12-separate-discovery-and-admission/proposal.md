## Why

A broad keyword search currently admits every early match. Unrelated schemas persist on the branch and a relevant name can fall outside the page. The model also lacks an initial inventory of searchable groups.

## What Changes

- Project a bounded catalog from the conversation's effective deferred pool, with per-entry 256-byte single-line description summaries and greedy group-count fallback within 6,144 UTF-8 bytes.
- Rank tools and skills deterministically before taking a page. Distinguish read-only discovery from exact or explicit selection, using a flat LLM-provider-compatible `search_tools` object schema across all four SDKs.
- **1.x Behavioral Convergence Exception (`tool-conversations@1.3.0`)**: A fuzzy or ambiguous query no longer auto-admits tools, and `search_tools` receipts unify across all four SDKs on `{ tools, admitted, totalMatched }`.

## 1.x Exception Rationale & Upgrade Path

- **Why this cannot wait for `2.0.0`**: Automatic admission on every fuzzy keyword hit causes irreversible tool-schema bloat on active branches and hides exact deferred tools behind arbitrary pool order in production MCP deployments.
- **Impact**: Existing `1.0.0`–`1.2.0` persisted session journals and `SESSION_SCHEMA_VERSION = 7` / `implementationHash` v7 remain 100% compatible without migration (including TypeScript legacy `discovery.candidates` replay fallback when `admitted` is absent). Only scripted callers/tests that relied on fuzzy `search_tools({ query })` auto-admission or legacy TypeScript/Go `matches`/`query` receipt keys need updating.
- **Upgrade path**: Replace fuzzy auto-admission calls with `search_tools({ names: [...] })` (or exact canonical / unique MCP short name `query`), and read `{ tools, admitted, totalMatched }` from `search_tools` receipts.

## Impact

Applies to `tool-conversations@1.3.0` and all four SDKs aligned to spec baseline `1.3.0` (`v1.3.0`, `go/v1.3.0`, `go/mcp/v1.3.0`). No changes to stored journal formats (`SESSION_SCHEMA_VERSION = 7`) or `implementationHash` v7.
