## ADDED Requirements

### Requirement: Progressive tool disclosure and deterministic discovery
For `tool-conversations@1.3.0`, the runtime SHALL disclose only eligible deferred tools when discovery is mounted in auto mode, using a 6144-byte inline catalog (with each description collapsed to a single line, bounded to a complete UTF-8 prefix of 256 bytes, and XML-escaped alongside group and name) or bounded `Groups:` counts (with greedy `... and M more` truncation on group-summary overflow) and a consistent footer guidance line. Always mode SHALL retain constant guidance. Tools and skills SHALL rank full ID, short name, prefix, name coverage and metadata coverage before limiting, breaking ties by canonical ID, while `*` SHALL list the filtered pool purely in ascending canonical ID order. Search SHALL expose `totalMatched` independently of page length. Tool queries SHALL accept a limit from 1 to 20, defaulting to 10. Tool receipts SHALL bound descriptions to a complete UTF-8 prefix of 256 bytes and show any automatically selected identity first. Sidebands with tools disabled SHALL omit the catalog.

#### Scenario: Filtering and budgeting
- **WHEN** a tool has an oversized description, a group becomes disabled, or an effective pool grows beyond the inline budget
- **THEN** a single verbose description is truncated to 256 UTF-8 bytes without forcing a small inline catalog into search mode, ineligible entries are omitted, and an oversized pool uses a bounded summary within 6144 bytes without schemas or usage prompts.

#### Scenario: Exact item beyond a page
- **WHEN** a query matches more tools or skills than the limit and an exact ID sorts last alphabetically
- **THEN** that ID ranks first, with the full filtered match count and only the requested page.

### Requirement: Explicit deferred tool selection
For `tool-conversations@1.3.0`, the runtime SHALL expose a flat provider-compatible object schema for `search_tools` (without top-level `oneOf`, `not`, or boolean subschemas) and atomically separate `query` discovery from `names` selection. Queries optionally filter by exact group. A case-sensitive canonical name takes priority over a unique case-sensitive short name. Only such an exact match can auto-admit. Explicit selection accepts 1 to 20 canonical names. The explicit `admitted` list in successful receipts SHALL determine journal admission (retaining legacy fallback only when `admitted` is absent on pre-1.3.0 journals), and journal discovery metadata SHALL never record unadmitted search hits. Unknown names and mixed selectors SHALL fail atomically.

#### Scenario: Fuzzy and ambiguous queries
- **WHEN** a query only matches descriptions or a short name exists in two groups and limit is one
- **THEN** the response contains `tools` and an empty `admitted` array and no new schema is mounted.

#### Scenario: Selection, repetition and recovery
- **WHEN** a caller submits a valid ordered `names` batch with duplicates or scopes an exact query to one group and reopens the conversation
- **THEN** each eligible selection appears once in first admission order. A batch containing an unavailable name admits nothing.
