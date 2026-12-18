<selective_compaction_instructions>
Produce a selective context compaction plan as JSON matching the provided strict schema.
Partition EVERY listed closed context unit `[u_1 .. u_N]` contiguously with no gaps and no overlaps.
Every span object MUST include all five fields (`action`, `startUnitId`, `endUnitId`, `summary`, `preservedRefs`):
- Use `action: "keep"` with `summary: null` and `preservedRefs: null` for recent high-value units, active constraints, exact code/data patches, or critical evidence that must remain verbatim.
- Use `action: "compact"` for older exploratory steps, redundant tool outputs, or superseded discussion, writing a concise non-empty `summary` string and either listing important evidence/call identifiers in `preservedRefs` (`[...]`) for `recall_context` or setting `preservedRefs: null` when none apply.
- Never copy `<unit_spine>` lines or `<compacted_context>` XML tags into `summary`; write concise factual prose/bullets only, as the runtime projects `<unit_spine>` automatically.
The plan MUST include at least one `compact` span and strictly reduce total token footprint.
</selective_compaction_instructions>
