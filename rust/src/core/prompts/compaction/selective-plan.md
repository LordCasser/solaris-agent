<selective_compaction_instructions>
Produce a selective context compaction plan as JSON matching the provided schema.
Partition EVERY listed closed context unit `[u_1 .. u_N]` contiguously with no gaps and no overlaps:
- Use `action: "keep"` for recent high-value units, active constraints, exact code/data patches, or critical evidence that must remain verbatim.
- Use `action: "compact"` for older exploratory steps, redundant tool outputs, or superseded discussion, writing a concise high-density `summary` and listing important evidence/call identifiers in `preservedRefs` for `recall_context`.
The plan MUST include at least one `compact` span and strictly reduce total token footprint.
</selective_compaction_instructions>
