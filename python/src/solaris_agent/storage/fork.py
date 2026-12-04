"""Storage-level session forking, branch filtering, artifact collection/copying, and zero-side-effect header peeks."""

import json
import os
from pathlib import Path
import re
import shutil
from typing import Any, Callable

from ..errors import ServiceError
from ..records import binding as binding_rec, timeline
from ..records.closure import point_ready
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    SESSION_SCHEMA_VERSION,
    check_session_schema_version,
    parse_compaction_key,
    parse_inbox_key,
    parse_message_key,
    parse_pending_directive_key,
    parse_turn_key,
)
from ..records.task_board import parse_task_board_key
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now
from .journal import Journal
from .journal_codec import MAX_RECORD_BYTES, _decode as _decode_journal_line
from .journal_index import (
    _fsync_directory,
    find_last_newline_offset,
    open_readonly_shared,
    read_first_line_fd,
    read_region_fd,
)
from .layout import SessionPaths

INLINE_ARGUMENT_BYTES = 64 * 1024
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_TERMINAL_CALL_STATUSES = frozenset({"succeeded", "failed", "not-executed", "backgrounded"})


def meta_session_id(records: dict[str, Any]) -> str | None:
    meta = records.get(SESSION_META_KEY)
    if isinstance(meta, dict) and isinstance(meta.get("sessionId"), str):
        return meta["sessionId"]
    return None


def parse_fork_options(
    options: dict[str, Any] | None,
    *,
    point_id: str | None,
    new_session_id: str | None,
    metadata: dict[str, Any] | None,
) -> tuple[str | None, str | None, dict[str, Any] | None]:
    """Validate and resolve camelCase/snake_case ``fork_session`` option inputs."""
    if options is not None:
        if not isinstance(options, dict):
            raise ServiceError("invalid-input", 400, {"field": "options"})
        extra_opts = set(options) - {"pointId", "point_id", "newSessionId", "new_session_id", "metadata"}
        if extra_opts:
            raise ServiceError("invalid-input", 400, {"unknownFields": sorted(extra_opts)})
        if "pointId" in options and "point_id" in options:
            raise ServiceError("invalid-input", 400, {"field": "pointId"})
        if "newSessionId" in options and "new_session_id" in options:
            raise ServiceError("invalid-input", 400, {"field": "newSessionId"})

    eff_point_id = (
        point_id
        if point_id is not None
        else (options.get("pointId", options.get("point_id")) if options is not None else None)
    )
    eff_new_sid = (
        new_session_id
        if new_session_id is not None
        else (options.get("newSessionId", options.get("new_session_id")) if options is not None else None)
    )
    eff_meta_raw = (
        metadata
        if metadata is not None
        else (options.get("metadata") if options is not None else None)
    )
    if eff_point_id is not None and (not isinstance(eff_point_id, str) or not eff_point_id.strip()):
        raise ServiceError("invalid-input", 400, {"field": "pointId"})
    return eff_point_id, eff_new_sid, eff_meta_raw


def _first_line_meta_info_from_line(first: bytes) -> tuple[str | None, Any, bool]:
    """Parse line 1's authoritative ``session:meta`` ``(sessionId, schemaVersion, found)``."""
    if not first.endswith(b"\n"):
        return (None, None, False)
    try:
        row = json.loads(first.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return (None, None, False)
    if not isinstance(row, dict) or not isinstance(row.get("changes"), list):
        return (None, None, False)
    for ch in row["changes"]:
        if isinstance(ch, dict) and ch.get("id") == SESSION_META_KEY:
            val = ch.get("value")
            if isinstance(val, dict):
                sid = val.get("sessionId") if isinstance(val.get("sessionId"), str) else None
                return (sid, val.get("schemaVersion"), True)
    return (None, None, False)


def first_line_meta_info(journal_path: Path) -> tuple[str | None, Any, bool]:
    """Peek at line 1's authoritative ``session:meta`` without opening a writer or mutating disk."""
    try:
        with journal_path.open("rb") as fh:
            first = fh.readline(MAX_RECORD_BYTES + 1)
    except OSError:
        return (None, None, False)
    return _first_line_meta_info_from_line(first)


def first_line_meta_info_from_bytes(raw_bytes: bytes) -> tuple[str | None, Any, bool]:
    """Peek at line 1's authoritative ``session:meta`` from an already-read snapshot buffer."""
    nl = raw_bytes.find(b"\n")
    if nl < 0 or nl + 1 > MAX_RECORD_BYTES + 1:
        return (None, None, False)
    return _first_line_meta_info_from_line(raw_bytes[: nl + 1])


def validate_first_line_meta(meta_info: tuple[str | None, Any, bool], expected_session_id: str) -> None:
    """Zero-side-effect pre-check for case-alias mismatch and unsupported schemaVersion."""
    first_meta_sid, first_schema_ver, has_first_meta = meta_info
    if first_meta_sid is not None and first_meta_sid != expected_session_id:
        raise ServiceError("session-not-found", 404, {"sessionId": expected_session_id})
    if has_first_meta and (type(first_schema_ver) is not int or first_schema_ver != SESSION_SCHEMA_VERSION):
        raise ServiceError(
            "session-schema-unsupported",
            409,
            {"found": first_schema_ver, "supported": SESSION_SCHEMA_VERSION},
        )


def first_line_meta_info_fd(
    fd: int,
    limit_offset: int,
    *,
    lock: Any = None,
) -> tuple[str | None, Any, bool]:
    """Bounded line-1 ``session:meta`` peek from a pinned read-only fd (zero mutation)."""
    first = read_first_line_fd(fd, limit_offset, lock=lock)
    if first is None:
        return (None, None, False)
    return _first_line_meta_info_from_line(first)


def first_line_root_profile_from_line(first: bytes) -> str:
    """Extract ``session:meta.rootProfileId ?? conversation:<root>.profileKey`` from line 1."""
    if not first.endswith(b"\n"):
        return ""
    try:
        row = json.loads(first.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return ""
    if not isinstance(row, dict) or not isinstance(row.get("changes"), list):
        return ""
    meta_rp = ""
    conv_pk = ""
    for ch in row["changes"]:
        if not isinstance(ch, dict):
            continue
        cid_key = ch.get("id")
        val = ch.get("value")
        if not isinstance(val, dict):
            continue
        if cid_key == SESSION_META_KEY:
            rp = val.get("rootProfileId")
            if isinstance(rp, str) and rp:
                meta_rp = rp
        elif isinstance(cid_key, str) and cid_key.startswith(CONVERSATION_PREFIX):
            pk = val.get("profileKey")
            if isinstance(pk, str) and pk and (cid_key == "conversation:main" or not conv_pk):
                conv_pk = pk
    return meta_rp or conv_pk


def parse_raw_rows(raw_bytes: bytes, read_until_seq: int) -> list[dict[str, Any]]:
    complete = raw_bytes.rfind(b"\n") + 1
    if complete <= 0:
        raise ServiceError("corrupt-session", 503)
    try:
        text = raw_bytes[:complete].decode("utf-8")
    except UnicodeDecodeError:
        raise ServiceError("corrupt-session", 503) from None
    lines = [line for line in text[:-1].split("\n") if line]
    if len(lines) < read_until_seq:
        raise ServiceError("corrupt-session", 503)
    return [_decode_journal_line(lines[i], i + 1) for i in range(read_until_seq)]


def collect_required_artifacts(
    rewritten_batches: list[list[dict[str, Any]]],
) -> tuple[set[str], set[str], set[str]]:
    """Extract required artifact filenames strictly from storage-owned schema slots keyed by ``ch["id"]``.

    Never inspects opaque business payloads (``metadata``, inline ``evidence.value``,
    inline ``prepared``, ``turn.output``, ``post-event``, or ``content`` text).
    """
    required_artifacts: set[str] = set()
    required_responses: set[str] = set()
    optional_digests: set[str] = set()

    def _is_hex64(value: Any) -> bool:
        return isinstance(value, str) and _HEX64_RE.fullmatch(value) is not None

    def _is_exact_artifact_desc(obj: Any) -> bool:
        return (
            isinstance(obj, dict)
            and set(obj) == {"artifactRef", "bytes"}
            and _is_hex64(obj.get("artifactRef"))
            and type(obj.get("bytes")) is int
            and obj["bytes"] >= 0
        )

    def _walk_parts(parts: Any) -> None:
        if not isinstance(parts, list):
            return
        for part in parts:
            if (
                isinstance(part, dict)
                and part.get("type") == "image"
                and "data" not in part
                and _is_hex64(part.get("artifactRef"))
                and type(part.get("bytes")) is int
                and part["bytes"] > 0
            ):
                required_artifacts.add(f"{part['artifactRef']}.bin")

    def _walk_tool_calls(tool_calls: Any) -> None:
        if not isinstance(tool_calls, list):
            return
        for tc in tool_calls:
            if isinstance(tc, dict):
                args = tc.get("arguments")
                if _is_exact_artifact_desc(args):
                    required_artifacts.add(f"{args['artifactRef']}.json")

    latest_call_status: dict[str, Any] = {}
    for batch in rewritten_batches:
        for ch in batch:
            k = ch.get("id")
            v = ch.get("value")
            if isinstance(k, str) and k.startswith("call:") and isinstance(v, dict):
                latest_call_status[k] = v.get("status")

    for batch in rewritten_batches:
        for ch in batch:
            key = ch.get("id")
            val = ch.get("value")
            if not isinstance(key, str) or not isinstance(val, dict):
                continue

            if key.startswith("request:"):
                rb = val.get("resultBody")
                if _is_exact_artifact_desc(rb):
                    required_responses.add(f"{rb['artifactRef']}.json")
                msgs = val.get("messages")
                if isinstance(msgs, list):
                    for msg in msgs:
                        if isinstance(msg, dict):
                            _walk_parts(msg.get("parts"))
                            _walk_tool_calls(msg.get("toolCalls"))
                continue

            if key.startswith("attempt:"):
                _walk_tool_calls(val.get("toolCalls"))
                continue

            if key.startswith("call:"):
                ev = val.get("evidence")
                if _is_exact_artifact_desc(ev):
                    required_artifacts.add(f"{ev['artifactRef']}.json")
                raw_args = val.get("rawArguments")
                if _is_exact_artifact_desc(raw_args):
                    required_artifacts.add(f"{raw_args['artifactRef']}.json")
                prep = val.get("prepared")
                if _is_exact_artifact_desc(prep) and prep["bytes"] > INLINE_ARGUMENT_BYTES:
                    if latest_call_status.get(key) in _TERMINAL_CALL_STATUSES:
                        optional_digests.add(prep["artifactRef"])
                    else:
                        required_artifacts.add(f"{prep['artifactRef']}.json")
                for field in ("argumentsRef", "preparedRef"):
                    ref = val.get(field)
                    if _is_hex64(ref):
                        required_artifacts.add(f"{ref}.json")
                cont = val.get("continuation")
                if isinstance(cont, dict):
                    if _is_hex64(cont.get("artifactRef")):
                        required_artifacts.add(f"{cont['artifactRef']}.json")
                    if _is_hex64(cont.get("digest")):
                        required_artifacts.add(f"{cont['digest']}.json")
                _walk_parts(val.get("receiptParts"))
                continue

            if parse_message_key(key) is not None:
                _walk_parts(val.get("parts"))
                _walk_tool_calls(val.get("toolCalls"))
                continue

            if parse_pending_directive_key(key) is not None:
                _walk_parts(val.get("messageParts"))
                behaviors = val.get("behaviors")
                if isinstance(behaviors, list):
                    for behavior in behaviors:
                        if isinstance(behavior, dict) and behavior.get("type") == "message":
                            _walk_parts(behavior.get("parts"))
                continue

            if parse_inbox_key(key) is not None or key.startswith("delegation:"):
                artifact_refs = val.get("artifactRefs")
                if isinstance(artifact_refs, list):
                    for ref in artifact_refs:
                        if isinstance(ref, str):
                            clean = ref[3:] if ref.startswith("p1.") else ref
                            if _is_hex64(clean):
                                optional_digests.add(clean)
                continue

            if key.startswith(CONVERSATION_PREFIX):
                for ev in val.get("stagedEvents") or ():
                    if isinstance(ev, dict):
                        _walk_parts(ev.get("parts"))
                continue

    return required_artifacts, required_responses, optional_digests


def extract_fork_plan(
    *,
    src_journal: Journal,
    source_session_id: str,
    point_id: str | None,
    live_is_busy: bool,
    profiles: dict[str, Any],
    compute_hash: Callable[[str, list[str], list[str]], str],
    resolve_conv_model: Callable[[str, str, dict[str, Any]], str | None] | None = None,
) -> dict[str, Any]:
    """Validate schema/quiescence and compute lazy fork cut metadata + ``snapshot_offset`` without full file read."""
    check_session_schema_version(src_journal.records)
    idx = timeline.checked_timeline(src_journal.records)
    live_limit_overrides: dict[str, int] | None = None
    if point_id is None:
        vis = timeline.visible(idx)
        if vis is None or not vis["nodes"]:
            raise ServiceError("corrupt-session", 503)
        if live_is_busy:
            raise ServiceError("session-busy", 409, {"sessionId": source_session_id})
        if not point_ready(src_journal.records, journal=src_journal) or any(
            isinstance(src_journal.records.get(k), dict)
            and src_journal.records.get(k).get("lifecycle") in ("active", "paused")
            for k in src_journal.iter_keys_with_prefix(CONVERSATION_PREFIX)
        ):
            raise ServiceError("session-busy", 409, {"sessionId": source_session_id})
        path_nodes = list(vis["nodes"])
        target_seq = vis["untilSeq"] or src_journal.seq
        read_until_seq = src_journal.seq
        live_meta = src_journal.records.get(SESSION_META_KEY)
        if isinstance(live_meta, dict) and isinstance(live_meta.get("limitOverrides"), dict):
            live_limit_overrides = clone(live_meta["limitOverrides"])
    else:
        pt = idx["points"].get(point_id)
        if pt is None:
            raise ServiceError(
                "safe-point-not-found",
                404,
                {"sessionId": source_session_id, "pointId": point_id},
            )
        target_node_id = pt["nodeId"]
        target_node = idx["nodes"].get(target_node_id)
        if target_node is None:
            raise ServiceError("corrupt-session", 503)
        path_nodes = timeline.chain(idx, target_node_id)
        target_seq = target_node["seq"]
        read_until_seq = target_seq

    visible_node_ids = set(path_nodes)
    visible_node_seqs = {idx["nodes"][nid]["seq"] for nid in path_nodes}

    sec = src_journal.secondary_meta
    visible_turn_ids: set[str] = set()
    visible_response_refs: set[str] = set()
    for key in sec.key_order:
        if key.startswith("conv:") and ":turn:" in key:
            parsed_t = parse_turn_key(key)
            if parsed_t is not None:
                seq = sec.latest_seq_in(key, visible_node_seqs)
                if seq is not None and seq <= target_seq and sec.is_non_null_at(key, seq):
                    visible_turn_ids.add(parsed_t[1])
                    t_meta = sec.turns_meta_at.get((parsed_t[0], parsed_t[1], seq))
                    if t_meta is not None:
                        if isinstance(t_meta.get("responseRef"), str):
                            visible_response_refs.add(t_meta["responseRef"])
                    else:
                        t_rec = src_journal.read_record_at_seq(key, seq)
                        if isinstance(t_rec, dict) and isinstance(t_rec.get("responseRef"), str):
                            visible_response_refs.add(t_rec["responseRef"])
        elif key.startswith("conv:") and ":msg:" in key:
            parsed_m = parse_message_key(key)
            if parsed_m is not None:
                seq = sec.latest_seq_in(key, visible_node_seqs)
                if seq is not None and seq <= target_seq and sec.is_non_null_at(key, seq):
                    m_meta = sec.msg_meta_at.get((parsed_m[0], parsed_m[1], seq))
                    if m_meta is not None and isinstance(m_meta.get("responseRef"), str):
                        visible_response_refs.add(m_meta["responseRef"])

    src_meta = src_journal.records.get(SESSION_META_KEY) or {}
    src_root_pid = src_meta.get("rootProfileId", "") if isinstance(src_meta, dict) else ""
    src_profiles_set: set[str] = set()
    src_models_set: set[str] = set()
    for k in src_journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
        v = src_journal.records.get(k)
        if not isinstance(v, dict):
            continue
        cid_k = v.get("conversationId") or k[len(CONVERSATION_PREFIX):]
        pid_k = v.get("profileKey")
        if isinstance(pid_k, str):
            src_profiles_set.add(pid_k)
        ab = v.get("activeBinding")
        if isinstance(ab, dict):
            eff_m = (
                resolve_conv_model(cid_k, pid_k, ab)
                if (resolve_conv_model is not None and isinstance(pid_k, str))
                else None
            )
            if isinstance(eff_m, str) and eff_m:
                src_models_set.add(eff_m)
            elif isinstance(ab.get("model"), str):
                src_models_set.add(ab["model"])
    src_profiles = sorted(src_profiles_set)
    src_models = sorted(src_models_set)
    src_bind = src_journal.records.get(binding_rec.BINDING_KEY)
    src_is_compatible = False
    if (
        isinstance(src_bind, dict)
        and src_root_pid in profiles
        and all(pid in profiles for pid in src_profiles)
    ):
        src_is_compatible = src_bind.get("boundHash") == compute_hash(src_root_pid, src_profiles, src_models)

    fork_meta = src_journal.read_record_in_branch(SESSION_META_KEY, visible_node_seqs)
    if not isinstance(fork_meta, dict):
        fork_meta = src_meta if isinstance(src_meta, dict) else {}
    fork_root_pid = fork_meta.get("rootProfileId", "")
    fork_profiles_set: set[str] = set()
    fork_models_set: set[str] = set()
    for k in sec.key_order:
        if not k.startswith(CONVERSATION_PREFIX):
            continue
        v = src_journal.read_record_in_branch(k, visible_node_seqs)
        if not isinstance(v, dict):
            continue
        cid_k = v.get("conversationId") or k[len(CONVERSATION_PREFIX):]
        pid_k = v.get("profileKey")
        if isinstance(pid_k, str):
            fork_profiles_set.add(pid_k)
        ab = v.get("activeBinding")
        if isinstance(ab, dict):
            eff_m = (
                resolve_conv_model(cid_k, pid_k, ab)
                if (resolve_conv_model is not None and isinstance(pid_k, str))
                else None
            )
            if isinstance(eff_m, str) and eff_m:
                fork_models_set.add(eff_m)
            elif isinstance(ab.get("model"), str):
                fork_models_set.add(ab["model"])
    fork_profiles = sorted(fork_profiles_set)
    fork_models = sorted(fork_models_set)

    branch_bind = src_journal.read_record_in_branch(binding_rec.BINDING_KEY, visible_node_seqs)
    effective_binding_rec: dict[str, Any] | None = None
    if point_id is None and isinstance(src_bind, dict):
        effective_binding_rec = clone(src_bind)
    elif (
        src_is_compatible
        and fork_root_pid in profiles
        and all(pid in profiles for pid in fork_profiles)
    ):
        target_hash = compute_hash(fork_root_pid, fork_profiles, fork_models)
        introduces_unverified = bool(
            (set(fork_profiles) - set(src_profiles))
            or (set(fork_models) - set(src_models))
        )
        if (
            introduces_unverified
            and isinstance(branch_bind, dict)
            and branch_bind.get("boundHash") != target_hash
        ):
            effective_binding_rec = clone(branch_bind)
        else:
            effective_binding_rec = binding_rec.record(target_hash, now())
    elif isinstance(branch_bind, dict):
        effective_binding_rec = clone(branch_bind)
    elif isinstance(src_bind, dict):
        effective_binding_rec = clone(src_bind)

    return {
        "snapshot_offset": src_journal._size,
        "read_until_seq": read_until_seq,
        "visible_node_ids": visible_node_ids,
        "visible_node_seqs": visible_node_seqs,
        "visible_turn_ids": visible_turn_ids,
        "visible_response_refs": visible_response_refs,
        "live_limit_overrides": live_limit_overrides,
        "effective_binding_rec": effective_binding_rec,
    }


def extract_fork_cut(
    *,
    src_journal: Journal,
    raw_bytes: bytes,
    source_session_id: str,
    point_id: str | None,
    live_is_busy: bool,
    profiles: dict[str, Any],
    compute_hash: Callable[[str, list[str], list[str]], str],
    resolve_conv_model: Callable[[str, str, dict[str, Any]], str | None] | None = None,
) -> dict[str, Any]:
    """Validate schema/quiescence and extract the visible branch cut from ``src_journal``."""
    plan = extract_fork_plan(
        src_journal=src_journal,
        source_session_id=source_session_id,
        point_id=point_id,
        live_is_busy=live_is_busy,
        profiles=profiles,
        compute_hash=compute_hash,
        resolve_conv_model=resolve_conv_model,
    )
    raw_rows = parse_raw_rows(raw_bytes, plan["read_until_seq"])
    return {
        **plan,
        "raw_rows": raw_rows,
    }


def read_fork_raw_rows_from_slice(
    journal_path: Path,
    snapshot_offset: int,
    read_until_seq: int,
    *,
    source_session_id: str,
) -> list[dict[str, Any]]:
    """Read ONLY ``[0..snapshot_offset]`` outside locks and parse the first ``read_until_seq`` raw rows."""
    try:
        fd = open_readonly_shared(journal_path)
    except FileNotFoundError:
        raise ServiceError("session-not-found", 404, {"sessionId": source_session_id}) from None
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    try:
        raw_bytes = read_region_fd(fd, 0, snapshot_offset)
        if raw_bytes is None:
            raise ServiceError("storage-failed", 503)
    finally:
        os.close(fd)
    return parse_raw_rows(raw_bytes, read_until_seq)


def read_cold_fork_cut(
    *,
    source_paths: SessionPaths,
    source_session_id: str,
    point_id: str | None,
    profiles: dict[str, Any],
    compute_hash: Callable[[str, list[str], list[str]], str],
    cancel_event: Any = None,
    resolve_conv_model: Callable[[str, str, dict[str, Any]], str | None] | None = None,
) -> dict[str, Any]:
    """Read-only zero-side-effect pinned-fd snapshot read and fork cut extraction for a closed/external session."""
    try:
        fd = open_readonly_shared(source_paths.journal_path)
    except FileNotFoundError:
        raise ServiceError("session-not-found", 404, {"sessionId": source_session_id}) from None
    except OSError:
        raise ServiceError("storage-failed", 503) from None

    temp_journal: Journal | None = None
    fd_transferred = False
    try:
        raw_size = os.fstat(fd).st_size
        complete = find_last_newline_offset(fd, raw_size)
        validate_first_line_meta(first_line_meta_info_fd(fd, complete), source_session_id)
        temp_journal = Journal(
            source_paths.journal_path,
            session_id=source_session_id,
            response_artifacts_dir=source_paths.artifacts_dir,
            index_dir=source_paths.index_dir,
            read_only=True,
            pinned_fd=fd,
            snapshot_limit_offset=complete,
            cancel_event=cancel_event,
        )
        fd_transferred = True
        src_meta_sid = meta_session_id(temp_journal.records)
        if src_meta_sid != source_session_id:
            raise ServiceError("session-not-found", 404, {"sessionId": source_session_id})
        plan = extract_fork_plan(
            src_journal=temp_journal,
            source_session_id=source_session_id,
            point_id=point_id,
            live_is_busy=False,
            profiles=profiles,
            compute_hash=compute_hash,
            resolve_conv_model=resolve_conv_model,
        )
        # Read [0..complete] through the SAME pinned fd owned by temp_journal!
        raw_bytes = read_region_fd(
            temp_journal._read_fd,
            0,
            complete,
            limit_offset=complete,
            lock=temp_journal._fd_lock,
        )
        if raw_bytes is None:
            raise ServiceError("storage-failed", 503)
        raw_rows = parse_raw_rows(raw_bytes, plan["read_until_seq"])
        return {**plan, "raw_rows": raw_rows}
    finally:
        if temp_journal is not None:
            temp_journal.close()
        elif not fd_transferred:
            try:
                os.close(fd)
            except OSError:
                pass


def rewrite_fork_journal(
    cut: dict[str, Any],
    *,
    dest_sid: str,
    clean_metadata: dict[str, Any] | None,
) -> tuple[str, set[str], set[str], set[str]]:
    """Filter abandoned branches, renumber sequences to contiguous 1..K, and collect referenced artifacts."""
    raw_rows: list[dict[str, Any]] = cut["raw_rows"]
    visible_node_ids: set[str] = cut["visible_node_ids"]
    visible_node_seqs: set[int] = cut["visible_node_seqs"]
    visible_turn_ids: set[str] = cut["visible_turn_ids"]
    visible_response_refs: set[str] = cut["visible_response_refs"]
    live_limit_overrides: dict[str, int] | None = cut["live_limit_overrides"]
    effective_binding_rec: dict[str, Any] | None = cut["effective_binding_rec"]

    kept_rows: list[dict[str, Any]] = []
    last_seen_node_visible = True
    for row in raw_rows:
        rseq = row["seq"]
        rchanges = row["changes"]
        for ch in rchanges:
            if ch["id"].startswith("node:") and isinstance(ch["value"], dict):
                last_seen_node_visible = ch["value"].get("nodeId") in visible_node_ids
            elif ch["id"] == timeline.CURRENT_KEY and isinstance(ch["value"], dict):
                last_seen_node_visible = ch["value"].get("head") in visible_node_ids
        if rseq in visible_node_seqs:
            kept_rows.append(row)
            continue
        if rchanges and all(ch["id"].startswith(("request:", "attempt:")) for ch in rchanges):
            keep_acc = False
            for ch in rchanges:
                cid_key = ch["id"]
                cval = ch["value"]
                if not isinstance(cval, dict):
                    continue
                if cid_key.startswith("request:"):
                    rref = cid_key[len("request:"):]
                    owner = cval.get("owner") if isinstance(cval.get("owner"), dict) else {}
                    if (
                        rref in visible_response_refs
                        or owner.get("turnId") in visible_turn_ids
                        or (owner.get("turnId") is None and last_seen_node_visible)
                    ):
                        keep_acc = True
                        break
                elif cid_key.startswith("attempt:"):
                    rest = cid_key[len("attempt:"):]
                    rref = rest.rsplit(":", 1)[0] if ":" in rest else rest
                    if (
                        rref in visible_response_refs
                        or cval.get("turnId") in visible_turn_ids
                        or (cval.get("turnId") is None and last_seen_node_visible)
                    ):
                        keep_acc = True
                        break
            if keep_acc:
                kept_rows.append(row)

    if not kept_rows:
        raise ServiceError("corrupt-session", 503)

    seq_remap = {row["seq"]: idx_pos + 1 for idx_pos, row in enumerate(kept_rows)}
    sorted_old_seqs = sorted(seq_remap)

    def _remap_seq(old_seq: int) -> int:
        if old_seq in seq_remap:
            return seq_remap[old_seq]
        best = 1
        for k in sorted_old_seqs:
            if k <= old_seq:
                best = seq_remap[k]
            else:
                break
        return best

    fork_branch_id = f"fork_{new_ref()[:12]}"
    root_node_id: str | None = None
    root_node_seq = 1
    last_node_id: str | None = None
    node_depth = 0
    rewritten_batches: list[list[dict[str, Any]]] = []

    last_meta_row_pos = max(
        (
            i
            for i, r in enumerate(kept_rows)
            if any(c["id"] == SESSION_META_KEY for c in r["changes"])
        ),
        default=-1,
    )

    for idx_pos, row in enumerate(kept_rows):
        new_seq = idx_pos + 1
        new_changes: list[dict[str, Any]] = []
        row_has_node = False

        for ch in row["changes"]:
            key = ch["id"]
            val = ch["value"]
            if (
                key == timeline.CURRENT_KEY
                or key.startswith(timeline.BRANCH_PREFIX)
                or key.startswith("rewind:")
                or key.startswith("rewind-op:")
                or key == binding_rec.BINDING_KEY
            ):
                continue
            if key.startswith(timeline.POINT_PREFIX):
                if not isinstance(val, dict) or val.get("nodeId") not in visible_node_ids:
                    continue
                new_changes.append(clone(ch))
                continue
            if key.startswith(timeline.NODE_PREFIX):
                if not isinstance(val, dict):
                    raise ServiceError("corrupt-session", 503)
                row_has_node = True
                node_depth += 1
                nid = val["nodeId"]
                if root_node_id is None:
                    root_node_id = nid
                    root_node_seq = new_seq
                last_node_id = nid
                new_changes.append({
                    "id": key,
                    "value": {**clone(val), "seq": new_seq, "depth": node_depth},
                })
                continue
            if key == SESSION_META_KEY and isinstance(val, dict):
                m_val = {**clone(val), "sessionId": dest_sid}
                if clean_metadata is not None:
                    m_val["metadata"] = clone(clean_metadata)
                if idx_pos == last_meta_row_pos and live_limit_overrides is not None:
                    m_val["limitOverrides"] = clone(live_limit_overrides)
                new_changes.append({"id": SESSION_META_KEY, "value": m_val})
                continue
            if key.startswith(CONVERSATION_PREFIX) and isinstance(val, dict):
                c_val = {**clone(val), "activeBranchId": fork_branch_id}
                new_changes.append({"id": key, "value": c_val})
                continue
            if key.startswith("interaction:") and isinstance(val, dict):
                i_val = clone(val)
                if "sessionId" in i_val:
                    i_val["sessionId"] = dest_sid
                new_changes.append({"id": key, "value": i_val})
                continue
            if parse_compaction_key(key) is not None and isinstance(val, dict):
                cp_val = clone(val)
                if type(cp_val.get("snapshotSeq")) is int:
                    cp_val["snapshotSeq"] = _remap_seq(cp_val["snapshotSeq"])
                if type(cp_val.get("coveredThroughSeq")) is int:
                    cp_val["coveredThroughSeq"] = _remap_seq(cp_val["coveredThroughSeq"])
                if "branchId" in cp_val:
                    cp_val["branchId"] = fork_branch_id
                new_changes.append({"id": key, "value": cp_val})
                continue
            if parse_task_board_key(key) is not None and isinstance(val, dict):
                tb_val = clone(val)
                if type(tb_val.get("lastUpdatedCommitSeq")) is int:
                    tb_val["lastUpdatedCommitSeq"] = _remap_seq(tb_val["lastUpdatedCommitSeq"])
                new_changes.append({"id": key, "value": tb_val})
                continue
            if key.startswith("directive:") and isinstance(val, dict):
                d_val = clone(val)
                if type(d_val.get("commitSeq")) is int:
                    d_val["commitSeq"] = _remap_seq(d_val["commitSeq"])
                new_changes.append({"id": key, "value": d_val})
                continue
            if key.startswith("post-event:") and isinstance(val, dict):
                pe_val = clone(val)
                if isinstance(pe_val.get("receipt"), dict) and type(pe_val["receipt"].get("commitSeq")) is int:
                    pe_val["receipt"]["commitSeq"] = _remap_seq(pe_val["receipt"]["commitSeq"])
                new_changes.append({"id": key, "value": pe_val})
                continue
            if key.startswith("request:") and isinstance(val, dict):
                req_val = clone(val)
                if isinstance(req_val.get("owner"), dict) and type(req_val["owner"].get("snapshotSeq")) is int:
                    req_val["owner"] = {
                        **req_val["owner"],
                        "snapshotSeq": _remap_seq(req_val["owner"]["snapshotSeq"]),
                    }
                new_changes.append({"id": key, "value": req_val})
                continue
            new_changes.append(clone(ch))

        if idx_pos == 0 and effective_binding_rec is not None:
            new_changes.append({"id": binding_rec.BINDING_KEY, "value": clone(effective_binding_rec)})

        if row_has_node:
            assert root_node_id is not None and last_node_id is not None
            new_changes.append({
                "id": timeline.BRANCH_PREFIX + fork_branch_id,
                "value": timeline.new_branch(fork_branch_id, last_node_id, root_node_id, root_node_seq),
            })
            new_changes.append({
                "id": timeline.CURRENT_KEY,
                "value": timeline.new_current(fork_branch_id, last_node_id),
            })

        if new_changes:
            rewritten_batches.append(new_changes)

    serialized_lines: list[str] = []
    for idx_pos, chs in enumerate(rewritten_batches):
        encoded = (
            json.dumps(
                {"version": 1, "seq": idx_pos + 1, "changes": chs},
                ensure_ascii=False,
                separators=(",", ":"),
            )
            + "\n"
        )
        if len(encoded.encode("utf-8")) > MAX_RECORD_BYTES:
            raise ServiceError("record-too-large", 413)
        serialized_lines.append(encoded)
    jsonl_payload = "".join(serialized_lines)

    required_artifacts, required_responses, optional_digests = collect_required_artifacts(rewritten_batches)
    return jsonl_payload, required_artifacts, required_responses, optional_digests


def copy_fork_artifacts(
    src_dir: Path,
    dst_dir: Path,
    required_files: set[str],
    optional_digests: set[str],
) -> None:
    """Hardlink or copy required/optional referenced artifacts and verify completeness."""
    if not required_files and not optional_digests:
        return
    names_to_copy: set[str] = set(required_files)
    try:
        src_exists = src_dir.is_dir()
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    if optional_digests and src_exists:
        try:
            for entry in src_dir.iterdir():
                try:
                    if (
                        entry.is_file()
                        and not entry.name.startswith(".")
                        and entry.name.split(".", 1)[0] in optional_digests
                    ):
                        names_to_copy.add(entry.name)
                except OSError:
                    continue
        except FileNotFoundError:
            pass
        except OSError:
            raise ServiceError("storage-failed", 503) from None
    if not names_to_copy:
        return
    for name in sorted(required_files):
        try:
            req_exists = (src_dir / name).is_file()
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        if not req_exists:
            raise ServiceError("artifact-unavailable", 503, {"artifact": name})
    try:
        dst_dir.mkdir(parents=True, exist_ok=True)
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    for name in sorted(names_to_copy):
        src_file = src_dir / name
        try:
            src_is_file = src_file.is_file()
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        if not src_is_file:
            if name in required_files:
                raise ServiceError("artifact-unavailable", 503, {"artifact": name})
            continue
        dst_file = dst_dir / name
        try:
            dst_exists = dst_file.exists()
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        if dst_exists:
            continue
        try:
            os.link(src_file, dst_file)
        except FileNotFoundError:
            if name in required_files:
                raise ServiceError("artifact-unavailable", 503, {"artifact": name}) from None
            continue
        except OSError:
            try:
                shutil.copy2(src_file, dst_file)
            except FileNotFoundError:
                if name in required_files:
                    raise ServiceError("artifact-unavailable", 503, {"artifact": name}) from None
                continue
            except OSError:
                raise ServiceError("storage-failed", 503) from None
        try:
            copied_ok = dst_file.is_file()
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        if name in required_files and not copied_ok:
            raise ServiceError("artifact-unavailable", 503, {"artifact": name})


def copy_fork_bundle_and_write_journal(
    *,
    source_paths: SessionPaths,
    dest_paths: SessionPaths,
    jsonl_payload: str,
    required_artifact_files: set[str],
    required_response_files: set[str],
    optional_artifact_digests: set[str],
    tmp_path: Path,
    on_source_copied: Callable[[], None] | None = None,
) -> None:
    """Copy referenced artifacts, release source lock hook, and fsync+replace journal."""
    dest_journal_dir = dest_paths.journal_path.parent
    try:
        dest_journal_dir.mkdir(parents=True, exist_ok=True)
    except OSError:
        raise ServiceError("storage-failed", 503) from None

    copy_fork_artifacts(
        source_paths.artifacts_dir,
        dest_paths.artifacts_dir,
        required_artifact_files | required_response_files,
        optional_artifact_digests,
    )

    if on_source_copied is not None:
        on_source_copied()

    try:
        with tmp_path.open("wb") as fh:
            fh.write(jsonl_payload.encode("utf-8"))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, dest_paths.journal_path)
        _fsync_directory(str(dest_journal_dir))
    except OSError:
        raise ServiceError("storage-failed", 503) from None
