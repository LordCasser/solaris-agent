"""Lock-free, zero-side-effect session summary scanning and SessionInspector opening helpers."""

import os
import re
import threading
from typing import Any

from ..errors import ServiceError
from ..records import timeline
from ..records.binding import BINDING_KEY
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    SESSION_SCHEMA_VERSION,
    check_conversation_record,
    check_session_schema_version,
    parse_message_key,
    parse_turn_key,
)
from ..records.summary import (
    REWIND_OP_PREFIX,
    REWIND_PREFIX,
    max_iso_timestamp,
)
from ..session.inspector import SessionInspector
from ..storage import journal_index
from ..storage.fork import (
    first_line_meta_info_fd,
    first_line_root_profile_from_line,
    meta_session_id,
    validate_first_line_meta,
)
from ..storage.journal import Journal, JournalOpenCancelled
from ..storage.journal_codec import _decode as _decode_journal_line
from ..storage.layout import SessionPaths
from ..util.json_copy import clone

_TAIL_CHUNK_BYTES = 65536
SESSION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


def format_ok_session_summary(
    session_id: str,
    summary: dict[str, Any],
    *,
    is_open: bool,
) -> dict[str, Any]:
    """Derive public ``SessionSummary`` (``status == "ok"``) from an internal summary dict."""
    counts = summary.get("conversationMessageCounts") or {}
    fg_cid = summary.get("foregroundConversationId") or "main"
    out: dict[str, Any] = {
        "sessionId": session_id,
        "status": "ok",
        "isOpen": is_open,
        "schemaVersion": SESSION_SCHEMA_VERSION,
        "createdAt": summary.get("createdAt", ""),
        "updatedAt": summary.get("updatedAt", summary.get("createdAt", "")),
        "rootProfileId": summary.get("rootProfileId", ""),
        "foregroundConversationId": fg_cid,
        "messageCount": int(counts.get(fg_cid, 0)),
        "conversationCount": len(counts),
    }
    if isinstance(summary.get("metadata"), dict):
        out["metadata"] = clone(summary["metadata"])
    return out


def _corrupt_summary(session_id: str) -> dict[str, Any]:
    return {
        "sessionId": session_id,
        "status": "corrupt",
        "isOpen": False,
        "errorCode": "corrupt-session",
    }


def _unsupported_schema_summary(session_id: str, found: Any) -> dict[str, Any]:
    return {
        "sessionId": session_id,
        "status": "unsupported_schema",
        "isOpen": False,
        "schemaVersion": found,
        "errorCode": "session-schema-unsupported",
    }


def _try_advance_summary_tail(
    fd: int,
    base_summary: dict[str, Any],
    *,
    frontier_seq: int,
    frontier_offset: int,
    complete: int,
) -> tuple[str, dict[str, Any] | None]:
    """Stream tail ``[frontier_offset..complete)`` updating ``base_summary`` incrementally.

    Returns:
      - ``("ok", updated_summary)`` if tail has zero timeline/rewind transitions.
      - ``("needs_journal", None)`` if tail contains ``current`` / ``branch:*`` / ``rewind:*`` / ``rewind-op:*``.
      - ``("corrupt", None)`` if any committed line in the tail is malformed or out of sequence.
    """
    summary: dict[str, Any] = {
        "createdAt": base_summary.get("createdAt", ""),
        "updatedAt": base_summary.get("updatedAt", ""),
        "rootProfileId": base_summary.get("rootProfileId", ""),
        "foregroundConversationId": base_summary.get("foregroundConversationId", "main"),
        "conversationMessageCounts": dict(base_summary.get("conversationMessageCounts") or {}),
    }
    if isinstance(base_summary.get("metadata"), dict):
        summary["metadata"] = clone(base_summary["metadata"])

    counts: dict[str, int] = summary["conversationMessageCounts"]
    updated_at: str | None = summary["updatedAt"] or summary["createdAt"]
    expected_seq = frontier_seq + 1
    pos = frontier_offset
    buf = bytearray()

    while pos < complete:
        chunk_end = min(complete, pos + _TAIL_CHUNK_BYTES)
        chunk = journal_index.read_region_fd(fd, pos, chunk_end, limit_offset=complete)
        if chunk is None:
            return ("corrupt", None)
        buf.extend(chunk)
        pos = chunk_end
        cursor = 0
        while True:
            nl = buf.find(b"\n", cursor)
            if nl < 0:
                break
            raw_line = bytes(buf[cursor:nl])
            cursor = nl + 1
            try:
                text = raw_line.decode("utf-8")
                row = _decode_journal_line(text, expected_seq)
            except (UnicodeDecodeError, ServiceError):
                return ("corrupt", None)
            expected_seq += 1

            for ch in row["changes"]:
                key = ch["id"]
                val = ch["value"]
                if (
                    key == timeline.CURRENT_KEY
                    or key.startswith(timeline.BRANCH_PREFIX)
                    or key.startswith(REWIND_PREFIX)
                    or key.startswith(REWIND_OP_PREFIX)
                ):
                    return ("needs_journal", None)

                if key == SESSION_META_KEY:
                    if not isinstance(val, dict):
                        return ("corrupt", None)
                    fg = val.get("foregroundConversationId")
                    if isinstance(fg, str) and fg:
                        summary["foregroundConversationId"] = fg
                    rp = val.get("rootProfileId")
                    if isinstance(rp, str) and rp:
                        summary["rootProfileId"] = rp
                    if isinstance(val.get("metadata"), dict):
                        summary["metadata"] = clone(val["metadata"])
                    else:
                        summary.pop("metadata", None)
                    updated_at = max_iso_timestamp(updated_at, val.get("createdAt"), val.get("updatedAt"))
                elif key == BINDING_KEY and isinstance(val, dict):
                    updated_at = max_iso_timestamp(updated_at, val.get("boundAt"))
                elif key.startswith(CONVERSATION_PREFIX):
                    cid = key[len(CONVERSATION_PREFIX):]
                    if val is None:
                        return ("needs_journal", None)
                    elif isinstance(val, dict):
                        mc = val.get("messageCount")
                        if type(mc) is int and mc >= 0:
                            counts[cid] = mc
                        updated_at = max_iso_timestamp(updated_at, val.get("createdAt"), val.get("updatedAt"))
                elif key.startswith("conv:") and isinstance(val, dict):
                    if ":msg:" in key and parse_message_key(key) is not None:
                        updated_at = max_iso_timestamp(updated_at, val.get("createdAt"))
                    elif ":turn:" in key and parse_turn_key(key) is not None:
                        updated_at = max_iso_timestamp(
                            updated_at,
                            val.get("createdAt"),
                            val.get("completedAt"),
                            val.get("finishedAt"),
                        )
        if cursor > 0:
            del buf[:cursor]
    if buf:
        return ("corrupt", None)

    summary["updatedAt"] = updated_at or summary["createdAt"]
    return ("ok", summary)


def _summary_via_readonly_journal(
    paths: SessionPaths,
    fd: int,
    complete: int,
) -> dict[str, Any]:
    """Compute exact summary via warm/cold read-only ``Journal`` over a dup of pinned ``fd`` (0 writes)."""
    dup_fd = os.dup(fd)
    try:
        os.set_inheritable(dup_fd, False)
    except OSError:
        os.close(dup_fd)
        raise
    journal: Journal | None = None
    try:
        journal = Journal(
            paths.journal_path,
            session_id=paths.session_id,
            response_artifacts_dir=paths.artifacts_dir,
            index_dir=paths.index_dir,
            read_only=True,
            pinned_fd=dup_fd,
            snapshot_limit_offset=complete,
        )
        dup_fd = -1
        if SESSION_META_KEY not in journal.records:
            return _corrupt_summary(paths.session_id)
        if meta_session_id(journal.records) != paths.session_id:
            return _corrupt_summary(paths.session_id)
        check_session_schema_version(journal.records)
        summary = journal.compute_active_summary()
        return format_ok_session_summary(paths.session_id, summary, is_open=False)
    except ServiceError as exc:
        if exc.code == "session-schema-unsupported":
            found = (exc.details or {}).get("found")
            return _unsupported_schema_summary(paths.session_id, found)
        return _corrupt_summary(paths.session_id)
    except Exception:
        return _corrupt_summary(paths.session_id)
    finally:
        if journal is not None:
            journal.close()
        elif dup_fd >= 0:
            try:
                os.close(dup_fd)
            except OSError:
                pass


def scan_single_session_summary(paths: SessionPaths) -> dict[str, Any] | None:
    """Lock-free, zero-write, fault-tolerant summary scan for one closed session.

    Returns ``None`` ONLY when the journal disappears concurrently (``FileNotFoundError``).
    """
    sid = paths.session_id
    try:
        fd = journal_index.open_readonly_shared(paths.journal_path)
    except FileNotFoundError:
        return None
    except OSError:
        return _corrupt_summary(sid)

    try:
        try:
            raw_size = os.fstat(fd).st_size
        except OSError:
            return _corrupt_summary(sid)
        complete = journal_index.find_last_newline_offset(fd, raw_size)
        if complete <= 0:
            return _corrupt_summary(sid)

        first_line = journal_index.read_first_line_fd(fd, complete)
        if first_line is None:
            return _corrupt_summary(sid)
        meta_sid, schema_ver, has_meta = first_line_meta_info_fd(fd, complete)
        if not has_meta:
            return _corrupt_summary(sid)
        if type(schema_ver) is not int or schema_ver != SESSION_SCHEMA_VERSION:
            return _unsupported_schema_summary(sid, schema_ver)
        if meta_sid != sid:
            return _corrupt_summary(sid)

        obs = journal_index.observe_source(paths.journal_path, fd=fd, limit_offset=complete)
        obs_stat = dict(obs["stat"])
        obs_stat["size"] = complete
        obs_stat["rawSize"] = raw_size
        verdict = journal_index.classify_source(
            paths.journal_path,
            obs_stat,
            verify_index=False,
            stat_signals=False,
            index_dir=paths.index_dir,
            session_id=sid,
            fd=fd,
            limit_offset=complete,
            retry_on_generation_missing=1,
        )
        if verdict["kind"] == "accept":
            manifest_summary = verdict["manifest"]["summary"]
            if not manifest_summary.get("rootProfileId"):
                rp_fallback = first_line_root_profile_from_line(first_line)
                if rp_fallback:
                    manifest_summary = {**manifest_summary, "rootProfileId": rp_fallback}
            if complete == verdict["frontierOffset"]:
                return format_ok_session_summary(sid, manifest_summary, is_open=False)

            status_kind, advanced = _try_advance_summary_tail(
                fd,
                manifest_summary,
                frontier_seq=verdict["frontierSeq"],
                frontier_offset=verdict["frontierOffset"],
                complete=complete,
            )
            if status_kind == "ok" and advanced is not None:
                return format_ok_session_summary(sid, advanced, is_open=False)
            return _summary_via_readonly_journal(paths, fd, complete)

        return _summary_via_readonly_journal(paths, fd, complete)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def open_session_inspector_sync(
    paths: SessionPaths,
    *,
    cancel_event: threading.Event | None = None,
) -> SessionInspector:
    """100% lock-free, zero-side-effect point-in-time read-only inspector opener (runs in worker thread)."""
    sid = paths.session_id
    if cancel_event is not None and cancel_event.is_set():
        raise JournalOpenCancelled()
    try:
        fd = journal_index.open_readonly_shared(paths.journal_path)
    except FileNotFoundError:
        raise ServiceError("session-not-found", 404, {"sessionId": sid}) from None
    except OSError:
        raise ServiceError("storage-failed", 503) from None

    journal: Journal | None = None
    fd_transferred = False
    try:
        if cancel_event is not None and cancel_event.is_set():
            raise JournalOpenCancelled()
        try:
            raw_size = os.fstat(fd).st_size
        except OSError:
            raise ServiceError("storage-failed", 503) from None
        complete = journal_index.find_last_newline_offset(fd, raw_size)
        if complete <= 0:
            raise ServiceError("corrupt-session", 503)

        meta_info = first_line_meta_info_fd(fd, complete)
        validate_first_line_meta(meta_info, sid)
        if cancel_event is not None and cancel_event.is_set():
            raise JournalOpenCancelled()

        journal = Journal(
            paths.journal_path,
            session_id=sid,
            response_artifacts_dir=paths.artifacts_dir,
            index_dir=paths.index_dir,
            read_only=True,
            pinned_fd=fd,
            snapshot_limit_offset=complete,
            cancel_event=cancel_event,
        )
        fd_transferred = True

        if cancel_event is not None and cancel_event.is_set():
            raise JournalOpenCancelled()
        if SESSION_META_KEY not in journal.records:
            raise ServiceError("corrupt-session", 503)
        if meta_session_id(journal.records) != sid:
            raise ServiceError("session-not-found", 404, {"sessionId": sid})
        check_session_schema_version(journal.records)
        for key in journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
            val = journal.records.get(key)
            if val is not None:
                check_conversation_record(val)
        if cancel_event is not None and cancel_event.is_set():
            raise JournalOpenCancelled()
        return SessionInspector(
            session_id=sid,
            journal=journal,
            artifacts_dir=paths.artifacts_dir,
        )
    except BaseException:
        if journal is not None:
            try:
                journal.close()
            except Exception:
                pass
        elif not fd_transferred:
            try:
                os.close(fd)
            except OSError:
                pass
        raise
