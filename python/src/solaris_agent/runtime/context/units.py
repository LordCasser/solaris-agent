"""Closed ContextUnit segmentation (u_<N> atomic / c_<N> compacted anchors) and history projection.

Invariants (Layer 4):
- Atomic units carry monotonic ``u_<N>`` IDs; compacted summary anchors carry
  monotonic ``c_<N>`` IDs (separate namespaces prevent ID collision across
  multi-generation compaction).
- Every ``compact`` entry persists flattened ``unitRanges`` mapping every
  covered ``u_*`` / ``c_*`` ID to its exact physical ``[startMsgIndex, endMsgIndex]``.
- Compacted spans project strictly as a single transient ``role: "event"`` (``compacted_context_anchor``)
  (``compacted_context_anchor``) — zero mid-history ``role: 'system'`` messages.
"""

from typing import Any

from ...records.runtime_event import build_compaction_anchor_event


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
            units.append({
                "unitId": f"u_{ordinal}",
                "kind": "raw",
                "startMsgIndex": group[0]["index"],
                "endMsgIndex": group[-1]["index"],
                "messages": group,
                "unitRanges": {
                    f"u_{ordinal}": {
                        "startMsgIndex": group[0]["index"],
                        "endMsgIndex": group[-1]["index"],
                    }
                },
            })
            ordinal += 1
            i = j
            continue

        if role == "event":
            units.append({
                "unitId": f"u_{ordinal}",
                "kind": "event",
                "startMsgIndex": msg["index"],
                "endMsgIndex": msg["index"],
                "messages": [msg],
                "unitRanges": {
                    f"u_{ordinal}": {
                        "startMsgIndex": msg["index"],
                        "endMsgIndex": msg["index"],
                    }
                },
            })
            ordinal += 1
            i += 1
            continue

        if role == "tool":
            # Orphan tool message (should not occur in valid closed history); keep atomic.
            units.append({
                "unitId": f"u_{ordinal}",
                "kind": "raw",
                "startMsgIndex": msg["index"],
                "endMsgIndex": msg["index"],
                "messages": [msg],
                "unitRanges": {
                    f"u_{ordinal}": {
                        "startMsgIndex": msg["index"],
                        "endMsgIndex": msg["index"],
                    }
                },
            })
            ordinal += 1
            i += 1
            continue

        units.append({
            "unitId": f"u_{ordinal}",
            "kind": "raw",
            "startMsgIndex": msg["index"],
            "endMsgIndex": msg["index"],
            "messages": [msg],
            "unitRanges": {
                f"u_{ordinal}": {
                    "startMsgIndex": msg["index"],
                    "endMsgIndex": msg["index"],
                }
            },
        })
        ordinal += 1
        i += 1
    return units, ordinal


def build_logical_units(
    messages: list[dict[str, Any]],
    compaction_view: dict[str, Any] | None = None,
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
            unit_ranges = entry.get("unitRanges") or {}
            unit_ids = entry.get("unitIds") or []
            for uid in unit_ids:
                r = unit_ranges.get(uid)
                if not isinstance(r, dict):
                    continue
                s_idx, e_idx = r["startMsgIndex"], r["endMsgIndex"]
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
                    "unitRanges": {uid: {"startMsgIndex": s_idx, "endMsgIndex": e_idx}},
                })
        elif kind == "compact":
            sid = entry["summaryId"]
            anchor_msg = build_compaction_anchor_event(
                summary_id=sid,
                start_unit_id=entry["startUnitId"],
                end_unit_id=entry["endUnitId"],
                summary=entry["summary"],
                preserved_refs=entry.get("preservedRefs", []),
                covered_unit_ids=entry.get("coveredUnitIds", []),
            )
            ranges = dict(entry.get("unitRanges") or {})
            ranges[sid] = {
                "startMsgIndex": entry["startMsgIndex"],
                "endMsgIndex": entry["endMsgIndex"],
            }
            units.append({
                "unitId": sid,
                "kind": "compact",
                "summaryId": sid,
                "startUnitId": entry["startUnitId"],
                "endUnitId": entry["endUnitId"],
                "startMsgIndex": entry["startMsgIndex"],
                "endMsgIndex": entry["endMsgIndex"],
                "coveredUnitIds": list(entry.get("coveredUnitIds", [])),
                "summary": entry["summary"],
                "preservedRefs": list(entry.get("preservedRefs", [])),
                "messages": [anchor_msg],
                "unitRanges": ranges,
            })

    tail_messages = [m for m in messages if m["index"] > covered_through]
    if tail_messages:
        tail_units, next_u = segment_raw_units(tail_messages, start_ordinal=next_u)
        units.extend(tail_units)

    return units, next_u, next_c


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
                        summary_id=entry["summaryId"],
                        start_unit_id=entry["startUnitId"],
                        end_unit_id=entry["endUnitId"],
                        summary=entry["summary"],
                        preserved_refs=entry.get("preservedRefs", []),
                        covered_unit_ids=entry.get("coveredUnitIds", []),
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
    """Resolve any ``u_<N>`` or ``c_<N>`` ID to its exact physical ``(start_idx, end_idx)``."""
    units, _, _ = build_logical_units(messages, compaction_view)
    for u in units:
        if u["unitId"] == unit_id:
            return u["startMsgIndex"], u["endMsgIndex"]
        ranges = u.get("unitRanges") or {}
        if unit_id in ranges:
            r = ranges[unit_id]
            return r["startMsgIndex"], r["endMsgIndex"]
    return None
