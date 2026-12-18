<selective_compaction_instructions>
Produce a selective context compaction plan as JSON matching the provided strict schema.
Partition EVERY listed closed context unit `[u_1 .. u_N]` contiguously with no gaps and no overlaps.
Every span object MUST include all five fields: `action`, `startUnitId`, `endUnitId`, `summary`, and `preservedRefs` (no extra properties):
- Use `action: "keep"` for recent high-value units, active constraints, exact code/data patches, or critical evidence that must remain verbatim; set `summary: null` and `preservedRefs: null`.
- Use `action: "compact"` for older exploratory steps, redundant tool outputs, or superseded discussion, writing a concise non-empty high-density `summary` string and listing important evidence/call identifiers in `preservedRefs` (or `[]` / `null` if none) for `recall_context`.
- Never copy <unit_spine> lines or <compacted_context> XML tags into summary; write concise factual prose/bullets only, as the runtime projects <unit_spine> automatically.
The plan MUST include at least one `compact` span and strictly reduce total token footprint.
</selective_compaction_instructions>
