"""CompactionPlanSchema and strict partition + net-token-reduction validator."""

import json
import math
from typing import Any

from ..prompts import selective_compaction_prompt
from ...records.media import estimate_image_tokens
from ...records.runtime_event import build_compaction_anchor_event
from .units import build_logical_units

COMPACTION_PLAN_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["spans"],
    "properties": {
        "spans": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["action", "startUnitId", "endUnitId", "summary", "preservedRefs"],
                "properties": {
                    "action": {"type": "string", "enum": ["keep", "compact"]},
                    "startUnitId": {"type": "string"},
                    "endUnitId": {"type": "string"},
                    "summary": {"type": ["string", "null"]},
                    "preservedRefs": {
                        "anyOf": [
                            {"type": "array", "items": {"type": "string"}},
                            {"type": "null"},
                        ],
                    },
                },
            },
        }
    },
}


def slice_compaction_view_for_prefix(
    existing_view: dict[str, Any] | None,
    prefix_end_idx: int,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Split ``existing_view`` at unit boundary ``prefix_end_idx`` into ``(prefix_view, preserved_suffix_entries)``."""
    if not isinstance(existing_view, dict):
        return None, []
    covered_through = int(existing_view.get("coveredThroughMsgIndex", -1))
    if prefix_end_idx >= covered_through:
        return existing_view, []

    prefix_entries: list[dict[str, Any]] = []
    suffix_entries: list[dict[str, Any]] = []
    for entry in existing_view.get("entries") or ():
        s_idx = int(entry.get("startMsgIndex", 0))
        e_idx = int(entry.get("endMsgIndex", -1))
        if e_idx <= prefix_end_idx:
            prefix_entries.append(entry)
        elif s_idx > prefix_end_idx:
            suffix_entries.append(entry)
        elif entry.get("kind") == "keep":
            unit_ids = list(entry.get("unitIds") or ())
            unit_ranges = dict(entry.get("unitRanges") or {})
            left_ids: list[str] = []
            left_ranges: dict[str, dict[str, int]] = {}
            right_ids: list[str] = []
            right_ranges: dict[str, dict[str, int]] = {}
            for uid in unit_ids:
                r = unit_ranges.get(uid)
                if not isinstance(r, dict):
                    continue
                if int(r["endMsgIndex"]) <= prefix_end_idx:
                    left_ids.append(uid)
                    left_ranges[uid] = dict(r)
                else:
                    right_ids.append(uid)
                    right_ranges[uid] = dict(r)
            if left_ids:
                prefix_entries.append({
                    "kind": "keep",
                    "unitIds": left_ids,
                    "startMsgIndex": left_ranges[left_ids[0]]["startMsgIndex"],
                    "endMsgIndex": left_ranges[left_ids[-1]]["endMsgIndex"],
                    "unitRanges": left_ranges,
                })
            if right_ids:
                suffix_entries.append({
                    "kind": "keep",
                    "unitIds": right_ids,
                    "startMsgIndex": right_ranges[right_ids[0]]["startMsgIndex"],
                    "endMsgIndex": right_ranges[right_ids[-1]]["endMsgIndex"],
                    "unitRanges": right_ranges,
                })
        else:
            suffix_entries.append(entry)

    prefix_view = (
        {
            **existing_view,
            "coveredThroughMsgIndex": prefix_end_idx,
            "entries": prefix_entries,
        }
        if prefix_entries
        else None
    )
    return prefix_view, suffix_entries


def estimate_messages_tokens(messages: list[dict[str, Any]]) -> int:
    """Deterministic UTF-8 / 3 + visual-tile heuristic aligned with estimator."""
    has_parts = any(isinstance(m, dict) and m.get("parts") for m in messages)
    if not has_parts:
        raw = json.dumps(messages, ensure_ascii=False, separators=(",", ":"))
        return math.ceil(len(raw.encode("utf-8")) / 3)
    image_tokens = 0
    stripped: list[dict[str, Any]] = []
    for m in messages:
        parts = m.get("parts")
        if not parts:
            stripped.append(m)
            continue
        for p in parts:
            if isinstance(p, dict) and p.get("type") == "image":
                image_tokens += estimate_image_tokens(p)
        stripped.append({k: v for k, v in m.items() if k != "parts"})
    raw = json.dumps(stripped, ensure_ascii=False, separators=(",", ":"))
    return math.ceil(len(raw.encode("utf-8")) / 3) + image_tokens


def format_compaction_directive(
    units: list[dict[str, Any]],
    *,
    custom_prompt: str | None = None,
    focus: str | None = None,
) -> str:
    """Render the sideband directive prompt listing every logical unit ID & snippet."""
    lines = [selective_compaction_prompt()]
    if custom_prompt:
        lines.append(f"<custom_compaction_guidance>\n{custom_prompt.strip()}\n</custom_compaction_guidance>")
    lines.append("<context_units>")
    for unit in units:
        uid = unit["unitId"]
        kind = unit["kind"]
        msgs = unit["messages"]
        tok = estimate_messages_tokens(msgs)
        preview = _unit_preview(unit)
        lines.append(f"- {uid} [{kind}, ~{tok} tok]: {preview}")
    lines.append("</context_units>")
    lines.append(
        f"Return JSON matching the CompactionPlanSchema covering EVERY unit contiguously from {units[0]['unitId']} to {units[-1]['unitId']}."
    )
    if focus and focus.strip():
        lines.append(f"<compaction_focus>\n{focus.strip()}\n</compaction_focus>")
    return "\n".join(lines)


def _unit_preview(unit: dict[str, Any]) -> str:
    if unit["kind"] == "compact":
        text = unit.get("summary", "")
        return text[:160].replace("\n", " ")
    parts: list[str] = []
    for m in unit["messages"]:
        role = m.get("role", "?")
        if role == "assistant" and m.get("toolCalls"):
            names = ",".join(tc.get("name", "?") for tc in m["toolCalls"])
            parts.append(f"assistant[tools:{names}]")
        else:
            snippet = str(m.get("content", ""))[:80].replace("\n", " ")
            parts.append(f"{role}:{snippet}")
    return " | ".join(parts)[:180]


def validate_and_materialize_compaction_plan(
    *,
    plan: Any,
    messages: list[dict[str, Any]],
    existing_view: dict[str, Any] | None,
    snapshot_seq: int,
    created_at: str,
    covered_through_seq: int | None = None,
    preserved_suffix_entries: list[dict[str, Any]] | None = None,
    original_existing_view: dict[str, Any] | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    """Validate partition completeness & net token reduction, returning ``(CompactionView, None)`` or ``(None, reason)``."""
    units, next_u, next_c = build_logical_units(messages, existing_view)
    if not units:
        return None, "no-units"

    base_view = original_existing_view if isinstance(original_existing_view, dict) else existing_view
    if isinstance(base_view, dict):
        next_c = max(next_c, int(base_view.get("nextSummaryOrdinal", 1)))

    if not isinstance(plan, dict) or not isinstance(plan.get("spans"), list) or not plan["spans"]:
        return None, "invalid-spans"

    id_to_pos = {u["unitId"]: idx for idx, u in enumerate(units)}
    spans = plan["spans"]
    cursor = 0
    has_compact = False
    entries: list[dict[str, Any]] = []
    projected_messages: list[dict[str, Any]] = []

    for span in spans:
        if not isinstance(span, dict):
            return None, "invalid-spans"
        action = span.get("action")
        start_id = span.get("startUnitId")
        end_id = span.get("endUnitId")
        if action not in ("keep", "compact"):
            return None, "invalid-span-action"
        if start_id not in id_to_pos or end_id not in id_to_pos:
            return None, "unknown-unit-id"
        s_pos = id_to_pos[start_id]
        e_pos = id_to_pos[end_id]
        if s_pos != cursor or e_pos < s_pos:
            return None, "non-contiguous-or-overlapping-span"

        slice_units = units[s_pos : e_pos + 1]
        s_msg = slice_units[0]["startMsgIndex"]
        e_msg = slice_units[-1]["endMsgIndex"]

        if action == "keep":
            keep_summary = span.get("summary")
            if keep_summary is not None and not isinstance(keep_summary, str):
                return None, "invalid-spans"
            keep_preserved = span.get("preservedRefs")
            if keep_preserved is not None and not (
                isinstance(keep_preserved, list) and all(isinstance(r, str) for r in keep_preserved)
            ):
                return None, "invalid-spans"
            unit_ids: list[str] = []
            unit_ranges: dict[str, dict[str, int]] = {}
            for u in slice_units:
                if u["kind"] == "compact":
                    # Preserve prior compact entry verbatim without flattening its summary.
                    if unit_ids:
                        entries.append({
                            "kind": "keep",
                            "unitIds": unit_ids,
                            "startMsgIndex": unit_ranges[unit_ids[0]]["startMsgIndex"],
                            "endMsgIndex": unit_ranges[unit_ids[-1]]["endMsgIndex"],
                            "unitRanges": unit_ranges,
                        })
                        unit_ids = []
                        unit_ranges = {}
                    entries.append({
                        "kind": "compact",
                        "summaryId": u["summaryId"],
                        "startUnitId": u["startUnitId"],
                        "endUnitId": u["endUnitId"],
                        "startMsgIndex": u["startMsgIndex"],
                        "endMsgIndex": u["endMsgIndex"],
                        "coveredUnitIds": list(u["coveredUnitIds"]),
                        "unitRanges": dict(u["unitRanges"]),
                        "summary": u["summary"],
                        "preservedRefs": list(u["preservedRefs"]),
                    })
                    projected_messages.extend(u["messages"])
                else:
                    uid = u["unitId"]
                    unit_ids.append(uid)
                    unit_ranges[uid] = {
                        "startMsgIndex": u["startMsgIndex"],
                        "endMsgIndex": u["endMsgIndex"],
                    }
                    projected_messages.extend(u["messages"])
            if unit_ids:
                entries.append({
                    "kind": "keep",
                    "unitIds": unit_ids,
                    "startMsgIndex": unit_ranges[unit_ids[0]]["startMsgIndex"],
                    "endMsgIndex": unit_ranges[unit_ids[-1]]["endMsgIndex"],
                    "unitRanges": unit_ranges,
                })
        else:
            has_compact = True
            summary = span.get("summary")
            if not isinstance(summary, str) or not summary.strip():
                return None, "empty-compact-summary"
            preserved = span.get("preservedRefs")
            if preserved is None:
                preserved_list: list[str] = []
            elif isinstance(preserved, list) and all(isinstance(r, str) for r in preserved):
                preserved_list = list(preserved)
            else:
                return None, "invalid-spans"

            summary_id = f"c_{next_c}"
            next_c += 1
            covered_ids: list[str] = []
            merged_ranges: dict[str, dict[str, int]] = {}
            for u in slice_units:
                covered_ids.append(u["unitId"])
                for rid, rval in (u.get("unitRanges") or {}).items():
                    merged_ranges[rid] = dict(rval)
                merged_ranges[u["unitId"]] = {
                    "startMsgIndex": u["startMsgIndex"],
                    "endMsgIndex": u["endMsgIndex"],
                }
            merged_ranges[summary_id] = {
                "startMsgIndex": s_msg,
                "endMsgIndex": e_msg,
            }
            entries.append({
                "kind": "compact",
                "summaryId": summary_id,
                "startUnitId": slice_units[0]["unitId"],
                "endUnitId": slice_units[-1]["unitId"],
                "startMsgIndex": s_msg,
                "endMsgIndex": e_msg,
                "coveredUnitIds": covered_ids,
                "unitRanges": merged_ranges,
                "summary": summary.strip(),
                "preservedRefs": preserved_list,
            })
            anchor_msg = build_compaction_anchor_event(
                summary_id=summary_id,
                start_unit_id=slice_units[0]["unitId"],
                end_unit_id=slice_units[-1]["unitId"],
                summary=summary.strip(),
                preserved_refs=preserved_list,
                covered_unit_ids=covered_ids,
            )
            projected_messages.append(anchor_msg)

        cursor = e_pos + 1

    if cursor != len(units):
        return None, "incomplete-partition"
    if not has_compact:
        return None, "no-compact-span"

    before_messages = [m for u in units for m in u["messages"]]
    before_tokens = estimate_messages_tokens(before_messages)
    after_tokens = estimate_messages_tokens(projected_messages)
    if after_tokens >= before_tokens:
        return None, "no-net-token-reduction"

    generation = int(base_view.get("generation", 0)) + 1 if isinstance(base_view, dict) else 1
    eff_cov_seq = (
        covered_through_seq
        if type(covered_through_seq) is int and covered_through_seq > 0
        else snapshot_seq
    )
    if preserved_suffix_entries:
        entries.extend(preserved_suffix_entries)
        covered_through_msg_index = max(
            units[-1]["endMsgIndex"],
            int(base_view.get("coveredThroughMsgIndex", -1)) if isinstance(base_view, dict) else -1,
        )
        final_next_u = max(
            next_u,
            int(base_view.get("nextUnitOrdinal", 1)) if isinstance(base_view, dict) else 1,
        )
        base_cov_seq = (
            int(base_view.get("coveredThroughSeq", base_view.get("snapshotSeq", 0)))
            if isinstance(base_view, dict)
            else 0
        )
        final_cov_seq = max(eff_cov_seq, base_cov_seq)
    else:
        covered_through_msg_index = units[-1]["endMsgIndex"]
        final_next_u = next_u
        final_cov_seq = eff_cov_seq

    view = {
        "viewId": f"cv_{generation}",
        "generation": generation,
        "snapshotSeq": snapshot_seq,
        "coveredThroughSeq": final_cov_seq,
        "coveredThroughMsgIndex": covered_through_msg_index,
        "nextUnitOrdinal": final_next_u,
        "nextSummaryOrdinal": next_c,
        "beforeTokens": before_tokens,
        "afterTokens": after_tokens,
        "createdAt": created_at,
        "entries": entries,
    }
    return view, None
