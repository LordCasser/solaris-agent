"""Indexed O(log N + k) message paging, orthogonal batch toolFactsByRefs, and zero-body messageSummaries."""

from bisect import bisect_left, bisect_right
import json
from pathlib import Path
import re
from typing import Any, Sequence

from ..errors import ServiceError
from ..llm.transport_diagnostics import public_diagnostics
from ..records import timeline as timeline_rec
from ..records.conversation import SESSION_META_KEY, conversation_key, message_key
from ..records.summary import (
    DEFAULT_PREVIEW_CHARS,
    MAX_PREVIEW_CHARS,
    VALID_MESSAGE_ROLES,
    truncate_preview,
)
from ..runtime.tools.arguments import INLINE_ARGUMENT_BYTES
from ..runtime.tools.evidence import load_evidence_value
from ..util.json_copy import clone
from .artifacts import read_verified_artifact_file as _read_verified_artifact_file

_MAX_SAFE_INT = 9007199254740991
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
DEFAULT_MESSAGES_PAGE_LIMIT = 50
MAX_MESSAGES_PAGE_LIMIT = 500
MAX_AROUND_SPAN = 500
MAX_TOOL_REFS_BATCH = 256
DEFAULT_SUMMARIES_LIMIT = 200
MAX_SUMMARIES_LIMIT = 1000

# Single-source 15-code read-time retryability classification for model protocol failures.
# Never persisted to journal.jsonl; projected at read-time onto failed turns().
MODEL_RETRYABLE_MAP: dict[str, bool] = {
    "transport": True,
    "rate-limit": True,
    "incomplete-stream": True,
    "stream-idle-timeout": True,
    "context-overflow": False,
    "context-budget": False,
    "model-auth": False,
    "invalid-request": False,
    "invalid-stream": False,
    "invalid-usage": False,
    "unsupported-finish-reason": False,
    "protocol-closed": False,
    "model-error": False,
    "model-output-too-large": False,
    "model-stream-too-large": False,
}


def model_retryable(code: Any) -> bool | None:
    """Return read-time retryability for the 15 model failure codes, or ``None`` for non-model codes."""
    if not isinstance(code, str):
        return None
    return MODEL_RETRYABLE_MAP.get(code)


def project_turn_view(val: dict[str, Any]) -> dict[str, Any]:
    """Project read-time ``retryable`` and top-level ``details`` onto failed turn views."""
    out = clone(val)
    if out.get("status") == "failed":
        err = out.get("error")
        code = out.get("code") or (err.get("code") if isinstance(err, dict) else None)
        retryable = model_retryable(code)
        if retryable is not None:
            out["retryable"] = retryable
        else:
            out.pop("retryable", None)
        if isinstance(err, dict):
            raw_details = err.get("details")
            if isinstance(raw_details, dict) and raw_details:
                if retryable is not None:
                    sanitized = public_diagnostics(code, raw_details)
                    if sanitized is not None:
                        out["details"] = sanitized
                    else:
                        out.pop("details", None)
                else:
                    out["details"] = clone(raw_details)
            else:
                out.pop("details", None)
    return out


def _is_safe_int(val: Any) -> bool:
    return type(val) is int and 0 <= val <= _MAX_SAFE_INT


def _invalid_arg(field: str, extra: dict[str, Any] | None = None) -> ServiceError:
    details: dict[str, Any] = {"field": field}
    if extra:
        details.update(extra)
    return ServiceError("invalid-arguments", 400, details)


def _compact_json_utf8_bytes(item: dict[str, Any]) -> int:
    return len(json.dumps(item, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def _extract_artifact_stub(value: Any, *, alt_key: str | None = None) -> tuple[str, int] | None:
    """Return ``(sha256, bytes)`` ONLY for genuine offloaded argument/prepared markers (``bytes > 65536``)."""
    if not isinstance(value, dict):
        return None
    keys = set(value)
    if keys == {"artifactRef", "bytes"}:
        ref_key = "artifactRef"
    elif alt_key is not None and keys == {alt_key, "bytes"}:
        ref_key = alt_key
    else:
        return None
    ref = value.get(ref_key)
    nbytes = value.get("bytes")
    if (
        isinstance(ref, str)
        and _HEX64_RE.fullmatch(ref) is not None
        and _is_safe_int(nbytes)
        and nbytes > INLINE_ARGUMENT_BYTES
    ):
        return ref, nbytes
    return None


def extract_call_id(val: dict[str, Any]) -> str | None:
    """Resolve top-level ``callId`` with backward-compatible fallback to ``schedule.callId``."""
    cid = val.get("callId")
    if isinstance(cid, str) and cid:
        return cid
    sched = val.get("schedule")
    if isinstance(sched, dict):
        scid = sched.get("callId")
        if isinstance(scid, str) and scid:
            return scid
    return None


def extract_schedule_view(val: dict[str, Any]) -> dict[str, Any] | None:
    """Project public ``ToolScheduleView`` (``batchRef``, optional ``ack`` and ``delivered: True``)."""
    sched = val.get("schedule")
    if not isinstance(sched, dict):
        return None
    batch_ref = sched.get("batchRef")
    if not isinstance(batch_ref, str) or not batch_ref:
        return None
    out: dict[str, Any] = {"batchRef": batch_ref}
    ack = sched.get("ack")
    if ack in ("running", "queued"):
        out["ack"] = ack
    if sched.get("delivered") is True:
        out["delivered"] = True
    return out


def extract_call_arguments_meta(
    val: dict[str, Any],
) -> tuple[int | None, str | None, bool, str | None, str | None]:
    """Zero-disk-I/O extraction of ``(argumentsBytes, argumentsArtifactRef, argumentsOversized, inlineRaw, preparedArtifactRef)``."""
    oversized = val.get("argumentsOversized") is True
    raw_args = val.get("rawArguments")
    arguments_bytes: int | None = None
    arguments_artifact_ref: str | None = None
    inline_raw: str | None = None

    if oversized:
        rec_bytes = val.get("argumentsBytes")
        if _is_safe_int(rec_bytes):
            arguments_bytes = rec_bytes
    else:
        arg_stub = _extract_artifact_stub(raw_args, alt_key="argumentsRef")
        if arg_stub is not None:
            arguments_artifact_ref, arguments_bytes = arg_stub
        elif isinstance(raw_args, str):
            inline_raw = raw_args
            arguments_bytes = len(raw_args.encode("utf-8"))

    prep_stub = _extract_artifact_stub(val.get("prepared"), alt_key="preparedRef")
    prepared_artifact_ref = prep_stub[0] if prep_stub is not None else None
    return (
        arguments_bytes,
        arguments_artifact_ref,
        oversized,
        inline_raw,
        prepared_artifact_ref,
    )


def _load_offloaded_raw_arguments(artifacts_dir: Path | None, sha256: str) -> str:
    if artifacts_dir is None:
        raise ServiceError("artifact-unavailable", 503, {"sha256": sha256})
    raw = _read_verified_artifact_file(artifacts_dir / f"{sha256}.json", sha256)
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise ServiceError("artifact-unavailable", 503, {"sha256": sha256}) from None
    if isinstance(parsed, dict) and isinstance(parsed.get("raw"), str):
        return parsed["raw"]
    if isinstance(parsed, str):
        return parsed
    raise ServiceError("artifact-unavailable", 503, {"sha256": sha256})


def _load_offloaded_prepared(artifacts_dir: Path | None, sha256: str) -> Any:
    if artifacts_dir is None:
        raise ServiceError("artifact-unavailable", 503, {"sha256": sha256})
    raw = _read_verified_artifact_file(artifacts_dir / f"{sha256}.json", sha256)
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise ServiceError("artifact-unavailable", 503, {"sha256": sha256}) from None


def format_tool_fact(
    val: dict[str, Any],
    *,
    fallback_call_ref: str | None = None,
    include_value: bool = False,
    include_arguments: bool = False,
    artifacts_dir: Path | None = None,
) -> dict[str, Any]:
    """Project one persisted ``CallRecord`` into the cross-language unified ``ToolFact`` shape."""
    fact: dict[str, Any] = {
        "callRef": val.get("callRef") or fallback_call_ref,
        "conversationId": val.get("conversationId"),
        "turnId": val.get("turnId"),
        "requestId": val.get("requestId"),
        "name": val.get("name"),
        "status": val.get("status"),
        "dispatchStarted": bool(val.get("dispatchStarted", False)),
    }
    call_id = extract_call_id(val)
    if call_id is not None:
        fact["callId"] = call_id
    if "interactionId" in val and val["interactionId"] is not None:
        fact["interactionId"] = val["interactionId"]
    if "error" in val and val["error"] is not None:
        fact["error"] = clone(val["error"])
    if "effectUncertain" in val and val["effectUncertain"] is not None:
        fact["effectUncertain"] = bool(val["effectUncertain"])
    ev = val.get("evidence")
    if isinstance(ev, dict):
        if "bytes" in ev:
            fact["evidenceBytes"] = ev["bytes"]
        if isinstance(ev.get("artifactRef"), str):
            fact["artifactRef"] = ev["artifactRef"]
    cont = val.get("continuation")
    if isinstance(cont, dict):
        fact["continuation"] = clone(cont)
        if "artifactRef" not in fact and isinstance(cont.get("p1"), str):
            fact["artifactRef"] = cont["p1"]

    arg_bytes, arg_art_ref, arg_oversized, inline_raw, prep_art_ref = extract_call_arguments_meta(val)
    if arg_bytes is not None:
        fact["argumentsBytes"] = arg_bytes
    if arg_art_ref is not None:
        fact["argumentsArtifactRef"] = arg_art_ref
    if arg_oversized:
        fact["argumentsOversized"] = True
    if prep_art_ref is not None:
        fact["preparedArtifactRef"] = prep_art_ref

    sched_view = extract_schedule_view(val)
    if sched_view is not None:
        fact["schedule"] = sched_view

    if include_value and artifacts_dir is not None and isinstance(ev, dict):
        if "value" in ev or "artifactRef" in ev:
            fact["value"] = clone(load_evidence_value(ev, artifacts_dir))

    if include_arguments:
        if not arg_oversized:
            if inline_raw is not None:
                fact["rawArguments"] = inline_raw
            elif arg_art_ref is not None:
                fact["rawArguments"] = _load_offloaded_raw_arguments(artifacts_dir, arg_art_ref)
        raw_prep = val.get("prepared")
        if prep_art_ref is not None:
            loaded_prep = _load_offloaded_prepared(artifacts_dir, prep_art_ref)
            if loaded_prep is not None:
                fact["prepared"] = clone(loaded_prep)
        elif raw_prep is not None:
            fact["prepared"] = clone(raw_prep)

    return fact


def _resolve_target_branch_and_conversation(
    journal: Any,
    *,
    branch_id: str | None,
    conversation_id: str | None,
) -> tuple[str | None, set[int] | None, str]:
    if branch_id is not None and (not isinstance(branch_id, str) or not branch_id):
        raise _invalid_arg("branchId")
    if conversation_id is not None and (not isinstance(conversation_id, str) or not conversation_id):
        raise _invalid_arg("conversationId")

    resolved_branch_id, branch_seqs, _tl_idx = journal.resolve_branch_seqs(branch_id)

    if conversation_id is None:
        meta = journal.read_record_in_branch(SESSION_META_KEY, branch_seqs)
        fg = meta.get("foregroundConversationId") if isinstance(meta, dict) else None
        raw_root = meta.get("rootConversationId") if isinstance(meta, dict) else None
        root_cid = raw_root if isinstance(raw_root, str) and raw_root else "main"
        cid = fg if isinstance(fg, str) and fg else root_cid
    else:
        cid = conversation_id

    conv_rec = journal.read_record_in_branch(conversation_key(cid), branch_seqs)
    if not isinstance(conv_rec, dict):
        raise ServiceError("conversation-not-found", 404, {"conversationId": cid})

    return resolved_branch_id, branch_seqs, cid


def query_messages_page(
    journal: Any,
    query: dict[str, Any] | None = None,
    *,
    mode: str | None = None,
    limit: int | None = None,
    index: int | None = None,
    before: int | None = None,
    after: int | None = None,
    max_bytes: int | None = None,
    conversation_id: str | None = None,
    branch_id: str | None = None,
    scoped_conversation_id: str | None = None,
) -> dict[str, Any]:
    """Indexed range pagination (``latest`` / ``before`` / ``after`` / ``around``) with gapless ``maxBytes``."""
    eff_mode = mode
    eff_limit = limit
    eff_index = index
    eff_before = before
    eff_after = after
    eff_max_bytes = max_bytes
    eff_cid = conversation_id
    eff_branch_id = branch_id

    if query is not None:
        if not isinstance(query, dict):
            raise _invalid_arg("query")
        allowed = {
            "mode",
            "limit",
            "index",
            "before",
            "after",
            "maxBytes",
            "max_bytes",
            "branchId",
            "branch_id",
        }
        if scoped_conversation_id is None:
            allowed.update({"conversationId", "conversation_id"})
        extra = set(query) - allowed
        if extra:
            raise _invalid_arg("query", {"unknownFields": sorted(extra)})
        for camel, snake in (
            ("maxBytes", "max_bytes"),
            ("conversationId", "conversation_id"),
            ("branchId", "branch_id"),
        ):
            if camel in query and snake in query:
                raise _invalid_arg(camel)
        if eff_mode is None and "mode" in query:
            eff_mode = query["mode"]
        if eff_limit is None and "limit" in query:
            eff_limit = query["limit"]
        if eff_index is None and "index" in query:
            eff_index = query["index"]
        if eff_before is None and "before" in query:
            eff_before = query["before"]
        if eff_after is None and "after" in query:
            eff_after = query["after"]
        if eff_max_bytes is None:
            if "maxBytes" in query:
                eff_max_bytes = query["maxBytes"]
            elif "max_bytes" in query:
                eff_max_bytes = query["max_bytes"]
        if eff_cid is None and scoped_conversation_id is None:
            if "conversationId" in query:
                eff_cid = query["conversationId"]
            elif "conversation_id" in query:
                eff_cid = query["conversation_id"]
        if eff_branch_id is None:
            if "branchId" in query:
                eff_branch_id = query["branchId"]
            elif "branch_id" in query:
                eff_branch_id = query["branch_id"]

    if scoped_conversation_id is not None:
        eff_cid = scoped_conversation_id

    if eff_mode is None:
        eff_mode = "latest"
    if not isinstance(eff_mode, str) or eff_mode not in ("latest", "before", "after", "around"):
        raise _invalid_arg("mode")

    if eff_max_bytes is not None:
        if not _is_safe_int(eff_max_bytes) or eff_max_bytes < 1:
            raise _invalid_arg("maxBytes")

    if eff_mode == "latest":
        if eff_index is not None or eff_before is not None or eff_after is not None:
            raise _invalid_arg("mode")
        if eff_limit is None:
            eff_limit = DEFAULT_MESSAGES_PAGE_LIMIT
        if type(eff_limit) is not int or not 1 <= eff_limit <= MAX_MESSAGES_PAGE_LIMIT:
            raise _invalid_arg("limit")
    elif eff_mode in ("before", "after"):
        if eff_before is not None or eff_after is not None:
            raise _invalid_arg("mode")
        if not _is_safe_int(eff_index):
            raise _invalid_arg("index")
        if eff_limit is None:
            eff_limit = DEFAULT_MESSAGES_PAGE_LIMIT
        if type(eff_limit) is not int or not 1 <= eff_limit <= MAX_MESSAGES_PAGE_LIMIT:
            raise _invalid_arg("limit")
    else:  # around
        if eff_limit is not None:
            raise _invalid_arg("limit")
        if not _is_safe_int(eff_index):
            raise _invalid_arg("index")
        if type(eff_before) is not int or not 0 <= eff_before <= MAX_AROUND_SPAN:
            raise _invalid_arg("before")
        if type(eff_after) is not int or not 0 <= eff_after <= MAX_AROUND_SPAN:
            raise _invalid_arg("after")

    resolved_branch_id, branch_seqs, cid = _resolve_target_branch_and_conversation(
        journal,
        branch_id=eff_branch_id,
        conversation_id=eff_cid,
    )

    slots = journal.get_conversation_message_slots(cid, branch_seqs)
    total_messages = len(slots)
    if total_messages == 0:
        return {
            "conversationId": cid,
            "branchId": resolved_branch_id,
            "commitSeq": journal.seq,
            "totalMessages": 0,
            "items": [],
            "hasOlder": False,
            "hasNewer": False,
        }

    indices = [s[0] for s in slots]
    min_idx = indices[0]
    max_idx = indices[-1]

    def _load_pos(pos: int) -> dict[str, Any]:
        m_idx, seq = slots[pos]
        val = journal.read_record_at_seq(message_key(cid, m_idx), seq)
        if not isinstance(val, dict):
            raise ServiceError("corrupt-session", 503)
        return val

    def _fill_positions(positions: list[int], *, reverse_result: bool = False, sort_result: bool = False) -> list[dict[str, Any]]:
        collected: list[dict[str, Any]] = []
        used_bytes = 0
        for pos in positions:
            item = _load_pos(pos)
            item_bytes = _compact_json_utf8_bytes(item)
            if eff_max_bytes is not None and collected and used_bytes + item_bytes > eff_max_bytes:
                break
            collected.append(item)
            used_bytes += item_bytes
            if eff_max_bytes is not None and used_bytes > eff_max_bytes:
                break
        if reverse_result:
            collected.reverse()
        elif sort_result:
            collected.sort(key=lambda m: m["index"])
        return collected

    if eff_mode == "latest":
        assert eff_limit is not None
        start = max(0, total_messages - eff_limit)
        positions = list(range(total_messages - 1, start - 1, -1))
        items = _fill_positions(positions, reverse_result=True)
    elif eff_mode == "before":
        assert eff_index is not None and eff_limit is not None
        end = bisect_left(indices, eff_index)
        start = max(0, end - eff_limit)
        positions = list(range(end - 1, start - 1, -1))
        items = _fill_positions(positions, reverse_result=True)
    elif eff_mode == "after":
        assert eff_index is not None and eff_limit is not None
        start = bisect_right(indices, eff_index)
        end = min(total_messages, start + eff_limit)
        positions = list(range(start, end))
        items = _fill_positions(positions)
    else:  # around
        assert eff_index is not None and eff_before is not None and eff_after is not None
        lo_idx = max(0, eff_index - eff_before)
        hi_idx = eff_index + eff_after
        win_start = bisect_left(indices, lo_idx)
        win_end = bisect_right(indices, hi_idx)
        if win_start >= win_end:
            items = []
        elif eff_index > indices[win_end - 1]:
            positions = list(range(win_end - 1, win_start - 1, -1))
            items = _fill_positions(positions, reverse_result=True)
        elif eff_index < indices[win_start]:
            positions = list(range(win_start, win_end))
            items = _fill_positions(positions)
        else:
            idx_to_pos = {indices[p]: p for p in range(win_start, win_end)}
            positions = []
            if eff_index in idx_to_pos:
                positions.append(idx_to_pos[eff_index])
            max_dist = max(eff_before, eff_after)
            for dist in range(1, max_dist + 1):
                if dist <= eff_before:
                    left_idx = eff_index - dist
                    if left_idx >= lo_idx and left_idx in idx_to_pos:
                        positions.append(idx_to_pos[left_idx])
                if dist <= eff_after:
                    right_idx = eff_index + dist
                    if right_idx <= hi_idx and right_idx in idx_to_pos:
                        positions.append(idx_to_pos[right_idx])
            items = _fill_positions(positions, sort_result=True)

    if items:
        has_older = items[0]["index"] > min_idx
        has_newer = items[-1]["index"] < max_idx
    else:
        if eff_mode == "before":
            assert eff_index is not None
            has_older = False
            has_newer = eff_index <= max_idx
        elif eff_mode == "after":
            assert eff_index is not None
            has_older = eff_index >= min_idx
            has_newer = False
        elif eff_mode == "around":
            assert eff_index is not None and eff_before is not None and eff_after is not None
            has_older = max(0, eff_index - eff_before) > min_idx
            has_newer = (eff_index + eff_after) < max_idx
        else:
            has_older = False
            has_newer = False

    return {
        "conversationId": cid,
        "branchId": resolved_branch_id,
        "commitSeq": journal.seq,
        "totalMessages": total_messages,
        "items": items,
        "hasOlder": has_older,
        "hasNewer": has_newer,
    }


def query_tool_facts_by_refs(
    journal: Any,
    artifacts_dir: Path,
    call_refs: Sequence[str],
    options: dict[str, Any] | None = None,
    *,
    include_values: bool | None = None,
    include_arguments: bool | None = None,
    branch_id: str | None = None,
    scoped_conversation_id: str | None = None,
) -> dict[str, Any]:
    """Orthogonal O(k) batch lookup of tool call facts by ``callRefs`` (max 256, stable dedup)."""
    if not isinstance(call_refs, (list, tuple)):
        raise _invalid_arg("callRefs")
    if len(call_refs) > MAX_TOOL_REFS_BATCH:
        raise _invalid_arg("callRefs", {"maxItems": MAX_TOOL_REFS_BATCH})
    dedup_refs: list[str] = []
    seen: set[str] = set()
    for ref in call_refs:
        if not isinstance(ref, str) or not ref:
            raise _invalid_arg("callRefs")
        if ref not in seen:
            seen.add(ref)
            dedup_refs.append(ref)

    eff_include_values = include_values
    eff_include_arguments = include_arguments
    eff_branch_id = branch_id
    if options is not None:
        if not isinstance(options, dict):
            raise _invalid_arg("options")
        extra = set(options) - {
            "includeValues",
            "include_values",
            "includeArguments",
            "include_arguments",
            "branchId",
            "branch_id",
        }
        if extra:
            raise _invalid_arg("options", {"unknownFields": sorted(extra)})
        if "includeValues" in options and "include_values" in options:
            raise _invalid_arg("includeValues")
        if "includeArguments" in options and "include_arguments" in options:
            raise _invalid_arg("includeArguments")
        if "branchId" in options and "branch_id" in options:
            raise _invalid_arg("branchId")
        if eff_include_values is None:
            if "includeValues" in options:
                eff_include_values = options["includeValues"]
            elif "include_values" in options:
                eff_include_values = options["include_values"]
        if eff_include_arguments is None:
            if "includeArguments" in options:
                eff_include_arguments = options["includeArguments"]
            elif "include_arguments" in options:
                eff_include_arguments = options["include_arguments"]
        if eff_branch_id is None:
            if "branchId" in options:
                eff_branch_id = options["branchId"]
            elif "branch_id" in options:
                eff_branch_id = options["branch_id"]

    if eff_include_values is None:
        eff_include_values = False
    if type(eff_include_values) is not bool:
        raise _invalid_arg("includeValues")
    if eff_include_arguments is None:
        eff_include_arguments = False
    if type(eff_include_arguments) is not bool:
        raise _invalid_arg("includeArguments")
    if eff_branch_id is not None and (not isinstance(eff_branch_id, str) or not eff_branch_id):
        raise _invalid_arg("branchId")

    _resolved_branch_id, branch_seqs, _tl_idx = journal.resolve_branch_seqs(eff_branch_id)
    if not dedup_refs:
        return {"items": [], "missing": [], "commitSeq": journal.seq}

    items: list[dict[str, Any]] = []
    missing: list[str] = []
    for ref in dedup_refs:
        val = journal.read_record_in_branch(f"call:{ref}", branch_seqs)
        if not isinstance(val, dict):
            missing.append(ref)
            continue
        if scoped_conversation_id is not None and val.get("conversationId") != scoped_conversation_id:
            missing.append(ref)
            continue
        items.append(
            format_tool_fact(
                val,
                fallback_call_ref=ref,
                include_value=eff_include_values,
                include_arguments=eff_include_arguments,
                artifacts_dir=artifacts_dir,
            )
        )
    return {
        "items": items,
        "missing": missing,
        "commitSeq": journal.seq,
    }


def query_message_summaries(
    journal: Any,
    options: dict[str, Any] | None = None,
    *,
    conversation_id: str | None = None,
    branch_id: str | None = None,
    roles: Sequence[str] | None = None,
    cursor: int | None = None,
    limit: int | None = None,
    max_preview_chars: int | None = None,
    scoped_conversation_id: str | None = None,
) -> dict[str, Any]:
    """Zero-body-pread lightweight outline page derived from ``SecondaryMetaIndex``."""
    eff_cid = conversation_id
    eff_branch_id = branch_id
    eff_roles = roles
    eff_cursor = cursor
    eff_limit = limit
    eff_max_preview = max_preview_chars

    if options is not None:
        if not isinstance(options, dict):
            raise _invalid_arg("options")
        allowed = {
            "branchId",
            "branch_id",
            "roles",
            "cursor",
            "limit",
            "maxPreviewChars",
            "max_preview_chars",
        }
        if scoped_conversation_id is None:
            allowed.update({"conversationId", "conversation_id"})
        extra = set(options) - allowed
        if extra:
            raise _invalid_arg("options", {"unknownFields": sorted(extra)})
        for camel, snake in (
            ("conversationId", "conversation_id"),
            ("branchId", "branch_id"),
            ("maxPreviewChars", "max_preview_chars"),
        ):
            if camel in options and snake in options:
                raise _invalid_arg(camel)
        if eff_cid is None and scoped_conversation_id is None:
            if "conversationId" in options:
                eff_cid = options["conversationId"]
            elif "conversation_id" in options:
                eff_cid = options["conversation_id"]
        if eff_branch_id is None:
            if "branchId" in options:
                eff_branch_id = options["branchId"]
            elif "branch_id" in options:
                eff_branch_id = options["branch_id"]
        if eff_roles is None and "roles" in options:
            eff_roles = options["roles"]
        if eff_cursor is None and "cursor" in options:
            eff_cursor = options["cursor"]
        if eff_limit is None and "limit" in options:
            eff_limit = options["limit"]
        if eff_max_preview is None:
            if "maxPreviewChars" in options:
                eff_max_preview = options["maxPreviewChars"]
            elif "max_preview_chars" in options:
                eff_max_preview = options["max_preview_chars"]

    if scoped_conversation_id is not None:
        eff_cid = scoped_conversation_id

    role_set: set[str] | None = None
    if eff_roles is not None:
        if not isinstance(eff_roles, (list, tuple, set, frozenset)):
            raise _invalid_arg("roles")
        role_set = set()
        for r in eff_roles:
            if not isinstance(r, str) or r not in VALID_MESSAGE_ROLES:
                raise _invalid_arg("roles", {"role": r})
            role_set.add(r)

    if eff_cursor is None:
        eff_cursor = 0
    if not _is_safe_int(eff_cursor):
        raise _invalid_arg("cursor")

    if eff_limit is None:
        eff_limit = DEFAULT_SUMMARIES_LIMIT
    if type(eff_limit) is not int or not 1 <= eff_limit <= MAX_SUMMARIES_LIMIT:
        raise _invalid_arg("limit")

    if eff_max_preview is None:
        eff_max_preview = DEFAULT_PREVIEW_CHARS
    if type(eff_max_preview) is not int or not 0 <= eff_max_preview <= MAX_PREVIEW_CHARS:
        raise _invalid_arg("maxPreviewChars")

    resolved_branch_id, branch_seqs, cid = _resolve_target_branch_and_conversation(
        journal,
        branch_id=eff_branch_id,
        conversation_id=eff_cid,
    )

    all_metas = journal.get_conversation_message_metas(cid, branch_seqs)
    total_messages = len(all_metas)
    if role_set is None:
        matching = all_metas
    elif not role_set:
        matching = []
    else:
        matching = [m for m in all_metas if m.get("role") in role_set]

    total_matching = len(matching)
    if eff_cursor >= total_matching:
        page_slice: list[dict[str, Any]] = []
        next_cursor: int | None = None
    else:
        end = eff_cursor + eff_limit
        page_slice = matching[eff_cursor:end]
        next_cursor = end if end < total_matching else None

    items: list[dict[str, Any]] = []
    for m in page_slice:
        role = m["role"]
        entry: dict[str, Any] = {
            "index": m["index"],
            "role": role,
            "turnId": m.get("turnId"),
            "createdAt": None if role == "tool" else m.get("createdAt"),
            "hasToolCalls": bool(m.get("hasToolCalls", False)),
            "toolCallCount": int(m.get("toolCallCount", 0)),
            "contentBytes": int(m.get("contentBytes", 0)),
            "preview": truncate_preview(m.get("preview") or "", eff_max_preview),
        }
        if role == "event" and isinstance(m.get("event"), str):
            entry["event"] = m["event"]
        if role == "tool":
            if "callRef" in m:
                entry["callRef"] = m["callRef"]
            if "name" in m:
                entry["name"] = m["name"]
            if "isError" in m:
                entry["isError"] = bool(m["isError"])
        items.append(entry)

    return {
        "conversationId": cid,
        "branchId": resolved_branch_id,
        "commitSeq": journal.seq,
        "totalMessages": total_messages,
        "totalMatching": total_matching,
        "items": items,
        "nextCursor": next_cursor,
    }


def query_branches(journal: Any) -> list[dict[str, Any]]:
    """Return deterministic topology of all active and frozen branches (0 journal body pread)."""
    tl = timeline_rec.checked_timeline(journal.records)
    branches = tl.get("branches") or {}
    nodes = tl.get("nodes") or {}
    current = tl.get("current")
    current_id = current["branchId"] if isinstance(current, dict) else None
    items: list[dict[str, Any]] = []
    for branch in branches.values():
        head_node = nodes.get(branch["head"])
        base_node = nodes.get(branch["baseHead"])
        if head_node is None or base_node is None:
            raise ServiceError("corrupt-session", 503)
        items.append({
            "branchId": branch["branchId"],
            "head": branch["head"],
            "baseHead": branch["baseHead"],
            "headSeq": int(head_node["seq"]),
            "baseSeq": int(base_node["seq"]),
            "createdSeq": int(branch["createdSeq"]),
            "frozen": bool(branch.get("frozen", False)),
            "isCurrent": branch["branchId"] == current_id,
        })
    items.sort(key=lambda item: (item["createdSeq"], item["branchId"]))
    return items


def query_turns(
    journal: Any,
    conversation_id: str | None = None,
    *,
    branch_id: str | None = None,
) -> list[dict[str, Any]]:
    """Return committed turns of one conversation on the selected branch in physical admission order."""
    _resolved_branch_id, branch_seqs, cid = _resolve_target_branch_and_conversation(
        journal,
        branch_id=branch_id,
        conversation_id=conversation_id,
    )
    sec = journal.secondary_meta
    prefix = f"conv:{cid}:turn:"
    turns: list[dict[str, Any]] = []
    if branch_seqs is None:
        active_map = sec.active_turns.get(cid)
        if not active_map:
            return []
        for key in sec.key_order:
            if not key.startswith(prefix):
                continue
            tid = key[len(prefix):]
            entry = active_map.get(tid)
            if entry is None:
                continue
            val = journal.read_record_at_seq(key, entry[0])
            if isinstance(val, dict):
                turns.append(project_turn_view(val))
        return turns

    for key in sec.key_order:
        if not key.startswith(prefix):
            continue
        seq = sec.latest_seq_in(key, branch_seqs)
        if seq is None or not sec.is_non_null_at(key, seq):
            continue
        val = journal.read_record_at_seq(key, seq)
        if isinstance(val, dict):
            turns.append(project_turn_view(val))
    return turns
