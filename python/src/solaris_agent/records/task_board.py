"""Orthogonal per-Conversation TaskBoard state record (``conv:<cid>:board``) & KV-safe Layer 7 notice."""

import re
from typing import Any

from ..definitions.config_options import is_json_object, is_safe_int
from ..errors import ServiceError
from ..util.json_copy import clone

TASK_BOARD_STATUSES: tuple[str, ...] = ("pending", "in_progress", "done", "blocked", "skipped")
MAX_TASK_ID_CHARS = 64
MAX_TASK_TITLE_CHARS = 240
MAX_TASK_NOTE_CHARS = 1000
MAX_HEADLINE_CHARS = 240

_BOARD_KEY_RE = re.compile(r"^conv:([^:]+):board$")


def task_board_key(cid: str) -> str:
    return f"conv:{cid}:board"


def parse_task_board_key(key: str) -> str | None:
    match = _BOARD_KEY_RE.fullmatch(key)
    return None if match is None else match.group(1)


def task_board_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": task_board_key(record["conversationId"]), "value": record}


def empty_task_board_summary(rev: int = 0) -> dict[str, int]:
    return {
        "rev": rev,
        "total": 0,
        "pending": 0,
        "inProgress": 0,
        "done": 0,
        "blocked": 0,
        "skipped": 0,
    }


def compute_task_board_summary(
    rev: int,
    items: list[dict[str, Any]],
) -> tuple[dict[str, int], str | None]:
    pending = 0
    in_progress = 0
    done = 0
    blocked = 0
    skipped = 0
    active_titles: list[str] = []

    for item in items:
        st = item["status"]
        if st == "pending":
            pending += 1
        elif st == "in_progress":
            in_progress += 1
            active_titles.append(item["title"])
        elif st == "done":
            done += 1
        elif st == "blocked":
            blocked += 1
        elif st == "skipped":
            skipped += 1

    if not active_titles:
        headline: str | None = None
    else:
        joined = " · ".join(active_titles)
        headline = (
            f"{joined[: MAX_HEADLINE_CHARS - 1]}…"
            if len(joined) > MAX_HEADLINE_CHARS
            else joined
        )

    return (
        {
            "rev": rev,
            "total": len(items),
            "pending": pending,
            "inProgress": in_progress,
            "done": done,
            "blocked": blocked,
            "skipped": skipped,
        },
        headline,
    )


def _validate_task_item_fields(
    raw: Any,
    code: str,
    *,
    default_id: str | None = None,
    default_status: str | None = None,
) -> dict[str, Any]:
    if not is_json_object(raw):
        raise ServiceError(code, 400)
    extra = set(raw) - {"id", "title", "status", "note"}
    if extra:
        raise ServiceError(code, 400, {"unknownFields": sorted(extra)})

    raw_id = default_id if raw.get("id") is None else raw["id"]
    if not isinstance(raw_id, str) or len(raw_id.strip()) == 0 or len(raw_id.strip()) > MAX_TASK_ID_CHARS:
        raise ServiceError(code, 400, {"field": "id"})
    tid = raw_id.strip()

    raw_title = raw.get("title")
    if (
        not isinstance(raw_title, str)
        or len(raw_title.strip()) == 0
        or len(raw_title.strip()) > MAX_TASK_TITLE_CHARS
    ):
        raise ServiceError(code, 400, {"field": "title"})
    title = raw_title.strip()

    raw_status = default_status if raw.get("status") is None else raw["status"]
    if not isinstance(raw_status, str) or raw_status not in TASK_BOARD_STATUSES:
        raise ServiceError(code, 400, {"field": "status"})

    raw_note = raw.get("note")
    note: str | None = None
    if raw_note is not None:
        if not isinstance(raw_note, str) or len(raw_note) > MAX_TASK_NOTE_CHARS:
            raise ServiceError(code, 400, {"field": "note"})
        trimmed_note = raw_note.strip()
        note = trimmed_note if trimmed_note else None

    out: dict[str, Any] = {"id": tid, "title": title, "status": raw_status}
    if note is not None:
        out["note"] = note
    return out


def build_initial_task_board(
    *,
    conversation_id: str,
    initial_tasks: Any,
    max_items: int,
    commit_seq: int,
    created_at: str,
) -> dict[str, Any] | None:
    """Validate host-supplied ``initialTasks`` and construct initial ``rev = 1`` board record."""
    if initial_tasks is None:
        return None
    if not isinstance(initial_tasks, (list, tuple)):
        raise ServiceError("invalid-input", 400, {"field": "initialTasks"})
    if len(initial_tasks) == 0:
        return None
    if len(initial_tasks) > max_items:
        raise ServiceError("invalid-input", 400, {"field": "initialTasks", "maxItems": max_items})

    seen_ids: set[str] = set()
    items: list[dict[str, Any]] = []
    for idx, raw in enumerate(initial_tasks):
        validated = _validate_task_item_fields(
            raw,
            "invalid-input",
            default_id=f"t{idx + 1}",
            default_status="pending",
        )
        if validated["id"] in seen_ids:
            raise ServiceError("invalid-input", 400, {"field": "initialTasks", "duplicateId": validated["id"]})
        seen_ids.add(validated["id"])
        items.append({**validated, "updatedAt": created_at})

    summary, active_headline = compute_task_board_summary(1, items)
    return {
        "conversationId": conversation_id,
        "rev": 1,
        "activeHeadline": active_headline,
        "summary": summary,
        "items": items,
        "lastUpdatedStep": 0,
        "lastUpdatedCommitSeq": commit_seq,
        "lastUpdatedMsgIndex": -1,
        "updatedAt": created_at,
    }


def apply_task_board_update(
    *,
    conversation_id: str,
    existing: dict[str, Any] | None,
    raw_items: Any,
    max_items: int,
    step: int,
    commit_seq: int,
    msg_index: int,
    updated_at: str,
) -> dict[str, Any]:
    """Validate model ``task_board(action="update")`` items and compute monotonic ``rev + 1`` record."""
    if not isinstance(raw_items, (list, tuple)) or len(raw_items) > max_items:
        raise ServiceError("invalid-arguments", 400, {"field": "items", "maxItems": max_items})

    prev_by_id: dict[str, dict[str, Any]] = {}
    if existing is not None:
        for prev in existing.get("items") or ():
            if isinstance(prev, dict) and isinstance(prev.get("id"), str):
                prev_by_id[prev["id"]] = prev

    seen_ids: set[str] = set()
    items: list[dict[str, Any]] = []
    for raw in raw_items:
        validated = _validate_task_item_fields(raw, "invalid-arguments")
        tid = validated["id"]
        if tid in seen_ids:
            raise ServiceError("invalid-arguments", 400, {"field": "items", "duplicateId": tid})
        seen_ids.add(tid)
        prev = prev_by_id.get(tid)
        unchanged = (
            prev is not None
            and prev.get("title") == validated["title"]
            and prev.get("status") == validated["status"]
            and prev.get("note") == validated.get("note")
        )
        items.append({
            **validated,
            "updatedAt": prev["updatedAt"] if (unchanged and prev is not None) else updated_at,
        })

    next_rev = (existing["rev"] if existing is not None else 0) + 1
    summary, active_headline = compute_task_board_summary(next_rev, items)
    return {
        "conversationId": conversation_id,
        "rev": next_rev,
        "activeHeadline": active_headline,
        "summary": summary,
        "items": items,
        "lastUpdatedStep": step,
        "lastUpdatedCommitSeq": commit_seq,
        "lastUpdatedMsgIndex": msg_index,
        "updatedAt": updated_at,
    }


def parse_task_board_record(cid: str, value: Any) -> dict[str, Any]:
    if not is_json_object(value):
        raise ServiceError("corrupt-session", 503)
    if (
        value.get("conversationId") != cid
        or not is_safe_int(value.get("rev"))
        or value["rev"] < 1
        or (value.get("activeHeadline") is not None and not isinstance(value.get("activeHeadline"), str))
        or not is_json_object(value.get("summary"))
        or not isinstance(value.get("items"), list)
        or not is_safe_int(value.get("lastUpdatedStep"))
        or not is_safe_int(value.get("lastUpdatedCommitSeq"))
        or not is_safe_int(value.get("lastUpdatedMsgIndex"))
        or not isinstance(value.get("updatedAt"), str)
    ):
        raise ServiceError("corrupt-session", 503)
    return clone(value)


def load_task_board(records: dict[str, Any], cid: str) -> dict[str, Any] | None:
    raw = records.get(task_board_key(cid))
    if raw is None:
        return None
    return parse_task_board_record(cid, raw)


def _escape_xml(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def format_task_board_xml(board: dict[str, Any]) -> str:
    active = _escape_xml(board["activeHeadline"]) if board.get("activeHeadline") else "none"
    lines = [f'<task_board rev="{board["rev"]}" active="{active}">']
    for item in board["items"]:
        note_attr = f' note="{_escape_xml(item["note"])}"' if item.get("note") is not None else ""
        lines.append(
            f'  <task id="{_escape_xml(item["id"])}" status="{item["status"]}"{note_attr}>{_escape_xml(item["title"])}</task>'
        )
    lines.append("</task_board>")
    return "\n".join(lines)


def format_task_board_stale_notice_xml(board: dict[str, Any], steps_since_update: int) -> str:
    active = _escape_xml(board["activeHeadline"]) if board.get("activeHeadline") else "none"
    return "\n".join([
        f'<task_board_stale_notice rev="{board["rev"]}" steps_since_update="{steps_since_update}">',
        f"Your task board has not been updated for {steps_since_update} tool steps (active: {active}). "
        "Update task statuses via `task_board` if progress has changed, or continue if still working on the active task.",
        "</task_board_stale_notice>",
    ])


def compute_task_board_notice(
    *,
    board: dict[str, Any] | None,
    raw_messages: list[dict[str, Any]],
    active_compaction_view: dict[str, Any] | None,
    stale_steps_reminder: int,
) -> dict[str, Any] | None:
    """Compute transient Layer 7 KV-cache-safe TaskBoard notice (initial, compacted, and/or stale)."""
    if board is None or len(board.get("items") or ()) == 0:
        return None

    tail_raw = raw_messages[-1] if raw_messages else None
    just_reminded = (
        isinstance(tail_raw, dict)
        and tail_raw.get("role") == "tool"
        and tail_raw.get("name") in ("completion_output_required", "completion_gate_reminder")
    )

    steps_since_update = 0
    if not just_reminded:
        for msg in raw_messages:
            if (
                msg.get("index", -1) > board["lastUpdatedMsgIndex"]
                and msg.get("role") == "assistant"
                and msg.get("synthetic") is not True
                and len(msg.get("toolCalls") or ()) > 0
            ):
                steps_since_update += 1

    has_in_progress = int((board.get("summary") or {}).get("inProgress", 0)) > 0
    is_stale = (
        has_in_progress
        and stale_steps_reminder > 0
        and steps_since_update >= stale_steps_reminder
    )
    stale_notice = format_task_board_stale_notice_xml(board, steps_since_update) if is_stale else None

    if board["lastUpdatedMsgIndex"] < 0:
        base = format_task_board_xml(board)
        suffix = f"_s{steps_since_update}" if stale_notice is not None else ""
        return {
            "reason": "initial",
            "rev": board["rev"],
            "callId": f"syn_board_init_r{board['rev']}{suffix}",
            "content": f"{base}\n{stale_notice}" if stale_notice is not None else base,
        }

    if isinstance(active_compaction_view, dict):
        entries = active_compaction_view.get("entries") or ()
        has_compact = any(
            isinstance(e, dict) and (e.get("kind") == "compact" or e.get("action") == "compact")
            for e in entries
        )
        covered_msg = active_compaction_view.get("coveredThroughMsgIndex", -1)
        covered_seq = active_compaction_view.get(
            "coveredThroughSeq",
            active_compaction_view.get("snapshotSeq", -1),
        )
        if has_compact and (
            covered_msg >= board["lastUpdatedMsgIndex"]
            or covered_seq >= board["lastUpdatedCommitSeq"]
        ):
            base = format_task_board_xml(board)
            view_tag = str(
                active_compaction_view.get("viewId")
                or f"g{active_compaction_view.get('generation', 1)}"
            )[:8]
            suffix = f"_s{steps_since_update}" if stale_notice is not None else ""
            return {
                "reason": "compacted",
                "rev": board["rev"],
                "callId": f"syn_board_cmp_r{board['rev']}_{view_tag}{suffix}",
                "content": f"{base}\n{stale_notice}" if stale_notice is not None else base,
            }

    if stale_notice is not None:
        return {
            "reason": "stale",
            "rev": board["rev"],
            "callId": f"syn_board_stale_r{board['rev']}_s{steps_since_update}",
            "content": stale_notice,
        }

    return None
