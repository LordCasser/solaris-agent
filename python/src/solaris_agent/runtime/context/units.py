"""Closed ContextUnit segmentation (u_<N> atomic / c_<N> compacted anchors) and history projection.

Invariants (Layer 4):
- Atomic units carry monotonic ``u_<N>`` IDs; compacted summary anchors carry
  monotonic ``c_<N>`` IDs (separate namespaces prevent ID collision across
  multi-generation compaction).
- Every Schema v8 ``CompactionViewEntry`` persists leaf-only ``unitRanges``
  (``list[{"unitId": "u_<N>", "startMsgIndex": int, "endMsgIndex": int}]`` strictly
  ascending by ``startMsgIndex``), and ``compact`` entries optionally carry
  ``summaryRanges`` for nested absorbed ``c_<N>`` IDs from multi-generation compaction.
- Compacted spans project strictly as a single transient ``role: "event"``
  (``compacted_context_anchor``) with deterministic XML ``<compacted_context>`` and
  proportionally capped ``<unit_spine>`` — zero mid-history ``role: "system"`` messages.
"""

from typing import Any

from ...definitions.profile import DEFAULT_RECALL_SPINE_MAX_BYTES
from ...records.runtime_event import build_compaction_anchor_event


def classify_leaf_unit_kind(messages: list[dict[str, Any]]) -> str:
    """Classify one closed leaf unit strictly into ``'user' | 'tool_step' | 'assistant' | 'event'``."""
    if not messages:
        return "assistant"
    first = messages[0]
    role = first.get("role")
    if role == "user":
        return "user"
    if role == "event":
        return "event"
    if (role == "assistant" and first.get("toolCalls")) or role == "tool":
        return "tool_step"
    return "assistant"


def segment_raw_units(
    messages: list[dict[str, Any]],
    *,
    start_ordinal: int = 1,
) -> tuple[list[dict[str, Any]], int]:
    """Deterministically group raw physical messages into indivisible closed ContextUnits."""
    units: list[dict[str, Any]] = []
    ordinal = start_ordinal
    i = 0
    n = len(messages)
    while i < n:
        msg = messages[i]
        role = msg.get("role")
        if role == "assistant" and msg.get("toolCalls"):
            expected_refs = {
                tc.get("callRef") or tc.get("id")
                for tc in (msg.get("toolCalls") or ())
                if tc.get("callRef") or tc.get("id")
            }
            group = [msg]
            j = i + 1
            seen_refs: set[str] = set()
            while j < n and expected_refs - seen_refs:
                nxt = messages[j]
                if nxt.get("role") == "tool":
                    ref = nxt.get("callRef") or nxt.get("callId")
                    if ref in expected_refs:
                        seen_refs.add(ref)
                        group.append(nxt)
                        j += 1
                        continue
                break
            # If this step has unpaired tool calls, stop before including an open unit.
            if expected_refs - seen_refs:
                break
            uid = f"u_{ordinal}"
            units.append({
                "unitId": uid,
                "kind": "raw",
                "startMsgIndex": group[0]["index"],
                "endMsgIndex": group[-1]["index"],
                "messages": group,
                "unitRanges": [
                    {
                        "unitId": uid,
                        "startMsgIndex": group[0]["index"],
                        "endMsgIndex": group[-1]["index"],
                    }
                ],
            })
            ordinal += 1
            i = j
            continue

        uid = f"u_{ordinal}"
        unit_kind = "event" if role == "event" else "raw"
        units.append({
            "unitId": uid,
            "kind": unit_kind,
            "startMsgIndex": msg["index"],
            "endMsgIndex": msg["index"],
            "messages": [msg],
            "unitRanges": [
                {
                    "unitId": uid,
                    "startMsgIndex": msg["index"],
                    "endMsgIndex": msg["index"],
                }
            ],
        })
        ordinal += 1
        i += 1
    return units, ordinal


def build_logical_units(
    messages: list[dict[str, Any]],
    compaction_view: dict[str, Any] | None = None,
    *,
    spine_max_bytes: int = DEFAULT_RECALL_SPINE_MAX_BYTES,
) -> tuple[list[dict[str, Any]], int, int]:
    """Build current logical units from ``CompactionView + RawTail``.

    Returns ``(units, next_unit_ordinal, next_summary_ordinal)``.
    """
    msg_by_index = {m["index"]: m for m in messages}
    if compaction_view is None:
        raw_units, next_u = segment_raw_units(messages, start_ordinal=1)
        return raw_units, next_u, 1

    covered_through = compaction_view.get("coveredThroughMsgIndex", -1)
    next_u = int(compaction_view.get("nextUnitOrdinal", 1))
    next_c = int(compaction_view.get("nextSummaryOrdinal", 1))
    units: list[dict[str, Any]] = []

    for entry in compaction_view.get("entries", []):
        kind = entry.get("kind")
        if kind == "keep":
            for ur in entry.get("unitRanges") or ():
                if not isinstance(ur, dict):
                    continue
                uid = ur.get("unitId")
                s_idx = ur.get("startMsgIndex")
                e_idx = ur.get("endMsgIndex")
                if not isinstance(uid, str) or type(s_idx) is not int or type(e_idx) is not int:
                    continue
                grp = [msg_by_index[idx] for idx in range(s_idx, e_idx + 1) if idx in msg_by_index]
                if not grp:
                    continue
                unit_kind = "event" if len(grp) == 1 and grp[0].get("role") == "event" else "raw"
                units.append({
                    "unitId": uid,
                    "kind": unit_kind,
                    "startMsgIndex": s_idx,
                    "endMsgIndex": e_idx,
                    "messages": grp,
                    "unitRanges": [{"unitId": uid, "startMsgIndex": s_idx, "endMsgIndex": e_idx}],
                })
        elif kind == "compact":
            sid = entry["summaryId"]
            anchor_msg = build_compaction_anchor_event(
                entry,
                msg_by_index,
                spine_max_bytes=spine_max_bytes,
            )
            leaf_ranges = [
                {
                    "unitId": str(r["unitId"]),
                    "startMsgIndex": int(r["startMsgIndex"]),
                    "endMsgIndex": int(r["endMsgIndex"]),
                }
                for r in (entry.get("unitRanges") or ())
                if isinstance(r, dict)
            ]
            summary_ranges = [
                {
                    "unitId": str(r["unitId"]),
                    "startMsgIndex": int(r["startMsgIndex"]),
                    "endMsgIndex": int(r["endMsgIndex"]),
                }
                for r in (entry.get("summaryRanges") or ())
                if isinstance(r, dict)
            ]
            u_obj: dict[str, Any] = {
                "unitId": sid,
                "kind": "compact",
                "summaryId": sid,
                "startUnitId": entry["startUnitId"],
                "endUnitId": entry["endUnitId"],
                "startMsgIndex": entry["startMsgIndex"],
                "endMsgIndex": entry["endMsgIndex"],
                "summary": entry["summary"],
                "preservedRefs": list(entry.get("preservedRefs", [])),
                "messages": [anchor_msg],
                "unitRanges": leaf_ranges,
            }
            if summary_ranges:
                u_obj["summaryRanges"] = summary_ranges
            units.append(u_obj)

    tail_messages = [m for m in messages if m["index"] > covered_through]
    if tail_messages:
        tail_units, next_u = segment_raw_units(tail_messages, start_ordinal=next_u)
        units.extend(tail_units)

    return units, next_u, next_c


def build_all_leaf_units(
    messages: list[dict[str, Any]],
    compaction_view: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, tuple[int, int]]]:
    """Build all leaf ``u_<N>`` units in physical order along with an ``id -> (start, end)`` map covering ``u_*`` & ``c_*``."""
    msg_by_index = {m["index"]: m for m in messages}
    leaf_units: list[dict[str, Any]] = []
    id_to_range: dict[str, tuple[int, int]] = {}

    if compaction_view is None:
        raw_units, _ = segment_raw_units(messages, start_ordinal=1)
        for u in raw_units:
            uid = u["unitId"]
            s_idx = int(u["startMsgIndex"])
            e_idx = int(u["endMsgIndex"])
            grp = u["messages"]
            leaf_units.append({
                "unitId": uid,
                "kind": classify_leaf_unit_kind(grp),
                "compacted": False,
                "summaryId": None,
                "startMsgIndex": s_idx,
                "endMsgIndex": e_idx,
                "messages": grp,
            })
            id_to_range[uid] = (s_idx, e_idx)
        return leaf_units, id_to_range

    covered_through = int(compaction_view.get("coveredThroughMsgIndex", -1))
    next_u = int(compaction_view.get("nextUnitOrdinal", 1))
    seen_leaf: set[str] = set()

    for entry in compaction_view.get("entries") or ():
        if not isinstance(entry, dict):
            continue
        ekind = entry.get("kind")
        is_compacted = ekind == "compact"
        sid = entry.get("summaryId") if is_compacted else None
        if is_compacted and isinstance(sid, str) and sid:
            id_to_range[sid] = (int(entry["startMsgIndex"]), int(entry["endMsgIndex"]))
            for sr in entry.get("summaryRanges") or ():
                if isinstance(sr, dict) and isinstance(sr.get("unitId"), str):
                    id_to_range[sr["unitId"]] = (int(sr["startMsgIndex"]), int(sr["endMsgIndex"]))

        for ur in entry.get("unitRanges") or ():
            if not isinstance(ur, dict):
                continue
            uid = ur.get("unitId")
            s_idx = ur.get("startMsgIndex")
            e_idx = ur.get("endMsgIndex")
            if not isinstance(uid, str) or type(s_idx) is not int or type(e_idx) is not int:
                continue
            id_to_range[uid] = (s_idx, e_idx)
            if uid in seen_leaf:
                continue
            seen_leaf.add(uid)
            grp = [msg_by_index[idx] for idx in range(s_idx, e_idx + 1) if idx in msg_by_index]
            leaf_units.append({
                "unitId": uid,
                "kind": classify_leaf_unit_kind(grp),
                "compacted": is_compacted,
                "summaryId": sid if is_compacted else None,
                "startMsgIndex": s_idx,
                "endMsgIndex": e_idx,
                "messages": grp,
            })

    tail_messages = [m for m in messages if m["index"] > covered_through]
    if tail_messages:
        tail_units, _ = segment_raw_units(tail_messages, start_ordinal=next_u)
        for u in tail_units:
            uid = u["unitId"]
            s_idx = int(u["startMsgIndex"])
            e_idx = int(u["endMsgIndex"])
            id_to_range[uid] = (s_idx, e_idx)
            if uid in seen_leaf:
                continue
            seen_leaf.add(uid)
            grp = u["messages"]
            leaf_units.append({
                "unitId": uid,
                "kind": classify_leaf_unit_kind(grp),
                "compacted": False,
                "summaryId": None,
                "startMsgIndex": s_idx,
                "endMsgIndex": e_idx,
                "messages": grp,
            })

    leaf_units.sort(key=lambda u: (u["startMsgIndex"], u["unitId"]))
    return leaf_units, id_to_range


def trim_compaction_view_to_messages(
    compaction_view: dict[str, Any] | None,
    max_msg_index: int,
) -> dict[str, Any] | None:
    """Trim an inherited CompactionView after branch rewind so no entry exceeds ``max_msg_index``."""
    if compaction_view is None:
        return None
    if max_msg_index < 0:
        return None
    kept_entries: list[dict[str, Any]] = []
    highest = -1
    for entry in compaction_view.get("entries", []):
        if entry["endMsgIndex"] <= max_msg_index:
            kept_entries.append(entry)
            highest = max(highest, entry["endMsgIndex"])
        elif entry.get("kind") == "keep" and entry["startMsgIndex"] <= max_msg_index:
            sub_ranges = [
                dict(r)
                for r in (entry.get("unitRanges") or ())
                if isinstance(r, dict) and int(r["endMsgIndex"]) <= max_msg_index
            ]
            if sub_ranges:
                kept_entries.append({
                    "kind": "keep",
                    "startUnitId": sub_ranges[0]["unitId"],
                    "endUnitId": sub_ranges[-1]["unitId"],
                    "startMsgIndex": sub_ranges[0]["startMsgIndex"],
                    "endMsgIndex": sub_ranges[-1]["endMsgIndex"],
                    "unitRanges": sub_ranges,
                })
                highest = max(highest, sub_ranges[-1]["endMsgIndex"])
            break
        else:
            break
    if not kept_entries or not any(e.get("kind") == "compact" for e in kept_entries):
        return None
    return {
        **compaction_view,
        "coveredThroughMsgIndex": highest,
        "entries": kept_entries,
    }


def project_effective_messages(
    messages: list[dict[str, Any]],
    compaction_view: dict[str, Any] | None = None,
    staged_events: list[dict[str, Any]] | None = None,
    *,
    spine_max_bytes: int = DEFAULT_RECALL_SPINE_MAX_BYTES,
) -> list[dict[str, Any]]:
    """Project ``CompactionView(<= K) + RawTail(> K) + stagedEvents`` for model input."""
    out: list[dict[str, Any]] = []
    if compaction_view is None:
        out.extend(messages)
    else:
        covered_through = compaction_view.get("coveredThroughMsgIndex", -1)
        msg_by_index = {m["index"]: m for m in messages}
        for entry in compaction_view.get("entries", []):
            if entry.get("kind") == "keep":
                for idx in range(entry["startMsgIndex"], entry["endMsgIndex"] + 1):
                    if idx in msg_by_index:
                        out.append(msg_by_index[idx])
            elif entry.get("kind") == "compact":
                out.append(
                    build_compaction_anchor_event(
                        entry,
                        msg_by_index,
                        spine_max_bytes=spine_max_bytes,
                    )
                )
        for m in messages:
            if m["index"] > covered_through:
                out.append(m)

    if staged_events:
        for ev in staged_events:
            ev_msg: dict[str, Any] = {
                "role": "event",
                "event": ev["event"],
                "content": ev.get("content", ""),
            }
            if ev.get("parts"):
                ev_msg["parts"] = ev["parts"]
            out.append(ev_msg)
    return out


def resolve_unit_physical_range(
    unit_id: str,
    messages: list[dict[str, Any]],
    compaction_view: dict[str, Any] | None = None,
) -> tuple[int, int] | None:
    """Resolve any ``u_<N>`` or ``c_<N>`` ID (including multi-gen ``summaryRanges``) to ``(start_idx, end_idx)``."""
    _leaves, id_to_range = build_all_leaf_units(messages, compaction_view)
    return id_to_range.get(unit_id)
