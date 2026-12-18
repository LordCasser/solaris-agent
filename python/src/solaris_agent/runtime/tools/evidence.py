"""Content-addressed evidence/display persistence, producer-scoped p1 refs, and terminal self-capping read_artifact."""

import hashlib
import json
import os
from pathlib import Path
import re
import stat as stat_mod
import tempfile
from typing import Any

from ...definitions.profile import (
    DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
    MAX_TOOL_OUTPUT_BYTES,
    MIN_BATCH_PER_CALL_OUTPUT_BYTES,
    MIN_TOOL_OUTPUT_BYTES,
)
from ...errors import ServiceError
from ...util.json_copy import serialized_inner_json_bytes

INLINE_EVIDENCE_BYTES = 16 * 1024
MODEL_OUTPUT_BYTES = MIN_TOOL_OUTPUT_BYTES
DEFAULT_READ_ARTIFACT_LIMIT = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES
MAX_READ_ARTIFACT_LIMIT = MAX_TOOL_OUTPUT_BYTES

ARTIFACT_REF_RE = re.compile(r"^(?:p1\.[0-9a-f]{64}|[0-9a-f]{64})$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_READABLE_CALL_STATUSES = frozenset({"succeeded", "backgrounded"})


def compute_producer_ref(session_id: str, call_ref: str, kind: str) -> str:
    """Canonical producer-scoped continuation handle: ``p1. + sha256('p1\\0' + sessionId + '\\0' + callRef + '\\0' + kind)``."""
    raw = f"p1\0{session_id}\0{call_ref}\0{kind}".encode("utf-8")
    return "p1." + hashlib.sha256(raw).hexdigest()


def _write_artifact_bytes(artifacts_dir: Path, digest: str, raw: bytes) -> None:
    target = artifacts_dir / f"{digest}.json"
    try:
        st = os.lstat(target)
        if stat_mod.S_ISLNK(st.st_mode) or not stat_mod.S_ISREG(st.st_mode):
            raise ServiceError("storage-failed", 503, {"artifactRef": digest})
        if st.st_size == len(raw):
            return
    except FileNotFoundError:
        pass
    except ServiceError:
        raise
    except OSError:
        raise ServiceError("storage-failed", 503, {"artifactRef": digest}) from None

    artifacts_dir.mkdir(parents=True, exist_ok=True)
    tmp: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(dir=artifacts_dir, prefix=".ev-", delete=False) as fh:
            tmp = Path(fh.name)
            fh.write(raw)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, target)
        tmp = None
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    finally:
        if tmp is not None:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass


def store_evidence(value: Any, artifacts_dir: Path) -> dict[str, Any]:
    """Persist tool return value inline (<= 16 KiB) or as content-addressed JSON artifact."""
    try:
        serialized = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    except (TypeError, ValueError):
        serialized = json.dumps(str(value), ensure_ascii=False, separators=(",", ":"))
        value = str(value)
    raw = serialized.encode("utf-8")
    if len(raw) <= INLINE_EVIDENCE_BYTES:
        return {"value": value, "bytes": len(raw)}
    digest = hashlib.sha256(raw).hexdigest()
    _write_artifact_bytes(artifacts_dir, digest, raw)
    return {"artifactRef": digest, "bytes": len(raw)}


def address_display(
    text: str,
    artifacts_dir: Path | None,
    *,
    session_id: str,
    call_ref: str,
    kind: str = "projection",
) -> tuple[dict[str, Any], bytes]:
    """Persist raw UTF-8 display text (NOT re-JSON-encoded) to ``<artifactsDir>/<sha256>.json`` and build ``CallContinuation``."""
    raw = text.encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    if artifacts_dir is not None:
        _write_artifact_bytes(artifacts_dir, digest, raw)
    p1 = compute_producer_ref(session_id, call_ref, kind)
    continuation = {
        "p1": p1,
        "kind": kind,
        "digest": digest,
        "bytes": len(raw),
    }
    return continuation, raw


def read_verified_artifact_bytes(artifacts_dir: Path, digest: str) -> bytes:
    """Confirm regular non-symlink artifact file (lstat + O_NOFOLLOW + fstat) and verify full-file SHA-256."""
    if not isinstance(digest, str) or _HEX64_RE.fullmatch(digest) is None:
        raise ServiceError("artifact-unavailable", 503)
    target = artifacts_dir / f"{digest}.json"
    try:
        st = os.lstat(target)
    except OSError:
        raise ServiceError("artifact-unavailable", 503, {"digest": digest}) from None
    if stat_mod.S_ISLNK(st.st_mode) or not stat_mod.S_ISREG(st.st_mode):
        raise ServiceError("artifact-unavailable", 503, {"digest": digest})
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    fd: int | None = None
    try:
        fd = os.open(target, flags)
        fst = os.fstat(fd)
        if not stat_mod.S_ISREG(fst.st_mode):
            raise ServiceError("artifact-unavailable", 503, {"digest": digest})
        chunks: list[bytes] = []
        while True:
            buf = os.read(fd, 65536)
            if not buf:
                break
            chunks.append(buf)
        raw = b"".join(chunks)
    except ServiceError:
        raise
    except OSError:
        raise ServiceError("artifact-unavailable", 503, {"digest": digest}) from None
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ServiceError("artifact-unavailable", 503, {"digest": digest, "reason": "checksum-mismatch"})
    return raw


_read_verified_artifact_bytes = read_verified_artifact_bytes


def load_evidence_value(evidence: dict[str, Any] | None, artifacts_dir: Path) -> Any:
    """Resolve an inline or artifact-backed evidence descriptor back to its Python value."""
    if not isinstance(evidence, dict):
        return None
    if "value" in evidence:
        return evidence["value"]
    ref = evidence.get("artifactRef")
    if not isinstance(ref, str) or not ref:
        return None
    raw = _read_verified_artifact_bytes(artifacts_dir, ref)
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise ServiceError("artifact-unavailable", 503) from None


def align_utf8_start(data: bytes, offset: int) -> int:
    """Advance ``offset`` forward to the start of the next complete UTF-8 code point if inside a multi-byte sequence."""
    n = len(data)
    pos = max(0, min(offset, n))
    while pos < n and (data[pos] & 0xC0) == 0x80:
        pos += 1
    return pos


def utf8_char_end(data: bytes, pos: int) -> int:
    """Given ``pos`` at a UTF-8 code-point start (``pos < len(data)``), return the byte index immediately after that char."""
    n = len(data)
    if pos >= n:
        return n
    end = pos + 1
    while end < n and (data[end] & 0xC0) == 0x80:
        end += 1
    return end


def align_utf8_end(data: bytes, start: int, end: int) -> int:
    """Retreat ``end`` backward (down to ``start``) so ``data[start:end]`` ends cleanly on a UTF-8 code-point boundary."""
    n = len(data)
    pos = min(end, n)
    if pos <= start:
        return start
    if pos == n:
        return n
    while pos > start and (data[pos] & 0xC0) == 0x80:
        pos -= 1
    return pos


def encode_artifact_page(
    data: bytes,
    artifact_ref: str,
    offset: int,
    effective_limit: int,
    *,
    max_json_bytes: int = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
) -> tuple[dict[str, Any], str]:
    """Terminal self-capping binary-search page encoder guaranteeing ``serialized_inner_json_bytes(encoded) <= max_json_bytes``.

    - Advances ``offset`` forward if inside a multi-byte UTF-8 character (``align_utf8_start``).
    - Guarantees forward progress of >= 1 complete UTF-8 code point for any ``effective_limit >= 1``
      when ``start < totalBytes`` (even when ``limit`` is 1..3 on a 2..4 byte UTF-8 character).
    - Binary searches over UTF-8 code-point boundaries so the exact serialized inner JSON size
      (including all ``\\n`` / ``\\"`` / ``\\\\`` / ``\\u00xx`` escapes and field overhead) is strictly
      ``<= max_json_bytes``.
    """
    total_bytes = len(data)
    start = align_utf8_start(data, offset)
    if start >= total_bytes:
        page: dict[str, Any] = {
            "artifactRef": artifact_ref,
            "text": "",
            "nextOffset": total_bytes,
            "totalBytes": total_bytes,
            "done": True,
        }
        return page, json.dumps(page, ensure_ascii=False, separators=(",", ":"))

    raw_max_end = min(total_bytes, start + max(1, effective_limit))
    max_end = align_utf8_end(data, start, raw_max_end)
    if max_end == start:
        # Advance across at least one complete multi-byte UTF-8 code point so paging NEVER stalls.
        max_end = utf8_char_end(data, start)

    def _try_end(end_pos: int) -> tuple[dict[str, Any], str, int]:
        text = data[start:end_pos].decode("utf-8", errors="replace")
        p = {
            "artifactRef": artifact_ref,
            "text": text,
            "nextOffset": end_pos,
            "totalBytes": total_bytes,
            "done": end_pos >= total_bytes,
        }
        enc = json.dumps(p, ensure_ascii=False, separators=(",", ":"))
        return p, enc, serialized_inner_json_bytes(enc)

    # Fast path: whole requested slice fits within max_json_bytes
    fast_page, fast_enc, fast_bytes = _try_end(max_end)
    if fast_bytes <= max_json_bytes:
        return fast_page, fast_enc

    lo = start
    hi = max_end
    best_page: dict[str, Any] | None = None
    best_enc: str | None = None

    while lo <= hi:
        mid = (lo + hi) // 2
        cand = align_utf8_end(data, start, mid)
        if cand < lo:
            cand = utf8_char_end(data, cand)
            if cand > hi:
                break
        p, enc, nbytes = _try_end(cand)
        if nbytes <= max_json_bytes:
            best_page, best_enc = p, enc
            lo = cand + 1
        else:
            hi = cand - 1

    if best_page is None or best_enc is None:
        p0, enc0, _ = _try_end(start)
        return p0, enc0
    return best_page, best_enc


def has_transferred_artifacts(records: dict[str, Any], cid: str) -> bool:
    """True when ``cid`` has at least one delivered inbox item OR delegation carrying ``artifactRefs``."""
    journal = getattr(records, "_journal", None)
    sec = getattr(journal, "secondary_meta", None) if journal is not None else None
    if sec is not None:
        imap = sec.active_inboxes.get(cid)
        if imap and any(
            meta.get("status") == "delivered" and meta.get("hasArtifactRefs") is True
            for _seq, meta in imap.values()
        ):
            return True
        if any(
            d_meta.get("targetConversationId") == cid and d_meta.get("hasArtifactRefs") is True
            for _seq, d_meta in sec.active_delegations.values()
        ):
            return True
        return False

    prefix = f"conv:{cid}:inbox:"
    for key in records:
        if key.startswith(prefix):
            val = records.get(key)
            if isinstance(val, dict) and val.get("status") == "delivered" and val.get("artifactRefs"):
                return True
        elif key.startswith("delegation:"):
            val = records.get(key)
            if isinstance(val, dict) and val.get("targetConversationId") == cid and val.get("artifactRefs"):
                return True
    return False


has_delivered_inbox_artifacts = has_transferred_artifacts


def has_own_persisted_artifacts(records: dict[str, Any], cid: str) -> bool:
    """True when ``cid`` has at least one readable call record with a persisted continuation or evidence artifact."""
    journal = getattr(records, "_journal", None)
    sec = getattr(journal, "secondary_meta", None) if journal is not None else None
    if sec is not None:
        return any(
            c_meta.get("conversationId") == cid and c_meta.get("isOwnArtifact") is True
            for _seq, c_meta in sec.active_calls.values()
        )
    for key in records:
        if not key.startswith("call:"):
            continue
        val = records.get(key)
        if not isinstance(val, dict):
            continue
        if val.get("conversationId") != cid:
            continue
        if val.get("status") not in _READABLE_CALL_STATUSES:
            continue
        cont = val.get("continuation")
        if isinstance(cont, dict) and (isinstance(cont.get("p1"), str) or isinstance(cont.get("digest"), str)):
            return True
        ev = val.get("evidence")
        if isinstance(ev, dict) and isinstance(ev.get("artifactRef"), str):
            return True
    return False


def can_conversation_access_artifact(
    records: dict[str, Any],
    caller_cid: str,
    call_record: dict[str, Any],
) -> bool:
    """Strictly scope artifact access to producer conversation OR delivered inbox / delegation recipient."""
    if call_record.get("conversationId") == caller_cid:
        return True
    evidence = call_record.get("evidence") or {}
    cont = call_record.get("continuation") or {}
    candidate_refs = {
        r
        for r in (evidence.get("artifactRef"), cont.get("p1"), cont.get("digest"))
        if isinstance(r, str) and r
    }
    if not candidate_refs:
        return False
    journal = getattr(records, "_journal", None)
    sec = getattr(journal, "secondary_meta", None) if journal is not None else None
    if sec is not None:
        imap = sec.active_inboxes.get(caller_cid)
        if imap:
            for key, (_seq, meta) in imap.items():
                if meta.get("status") != "delivered" or not meta.get("hasArtifactRefs"):
                    continue
                val = records.get(key)
                if isinstance(val, dict) and val.get("status") == "delivered":
                    if any(r in candidate_refs for r in (val.get("artifactRefs") or ())):
                        return True
        for dkey, (_seq, d_meta) in sec.active_delegations.items():
            if d_meta.get("targetConversationId") != caller_cid or not d_meta.get("hasArtifactRefs"):
                continue
            d_refs = d_meta.get("artifactRefs")
            if isinstance(d_refs, list):
                if any(r in candidate_refs for r in d_refs):
                    return True
            else:
                d_val = records.get(dkey)
                if isinstance(d_val, dict) and any(
                    r in candidate_refs for r in (d_val.get("artifactRefs") or ())
                ):
                    return True
        return False

    prefix = f"conv:{caller_cid}:inbox:"
    for key in records:
        if key.startswith(prefix):
            val = records.get(key)
            if isinstance(val, dict) and val.get("status") == "delivered":
                if any(r in candidate_refs for r in (val.get("artifactRefs") or ())):
                    return True
        elif key.startswith("delegation:"):
            val = records.get(key)
            if isinstance(val, dict) and val.get("targetConversationId") == caller_cid:
                if any(r in candidate_refs for r in (val.get("artifactRefs") or ())):
                    return True
    return False


def resolve_session_artifact_producer(
    records: dict[str, Any],
    caller_id: str,
    ref: str,
    matched_call: dict[str, Any],
) -> str:
    """Preserve original producer's ``callRef`` across multi-hop ``inbox:* ∪ delegation:*`` forwarding."""
    if matched_call.get("conversationId") != caller_id:
        journal = getattr(records, "_journal", None)
        sec = getattr(journal, "secondary_meta", None) if journal is not None else None
        if sec is not None:
            imap = sec.active_inboxes.get(caller_id) or {}
            for key, (_seq, meta) in imap.items():
                if meta.get("status") != "delivered" or not meta.get("hasArtifactRefs"):
                    continue
                val = records.get(key)
                if not isinstance(val, dict) or val.get("status") != "delivered":
                    continue
                producers = val.get("artifactProducers")
                if isinstance(producers, dict) and isinstance(producers.get(ref), str) and producers[ref]:
                    return producers[ref]
            for dkey, (_seq, d_meta) in sec.active_delegations.items():
                if d_meta.get("targetConversationId") != caller_id or not d_meta.get("hasArtifactRefs"):
                    continue
                prods = d_meta.get("producerCallRefs")
                if isinstance(prods, dict) and isinstance(prods.get(ref), str) and prods[ref]:
                    return prods[ref]
                d_val = records.get(dkey)
                if isinstance(d_val, dict):
                    d_prods = d_val.get("producerCallRefs")
                    if isinstance(d_prods, dict) and isinstance(d_prods.get(ref), str) and d_prods[ref]:
                        return d_prods[ref]
            return str(matched_call.get("callRef") or "")

        prefix = f"conv:{caller_id}:inbox:"
        for key in records:
            if key.startswith(prefix):
                val = records.get(key)
                if isinstance(val, dict) and val.get("status") == "delivered":
                    producers = val.get("artifactProducers")
                    if isinstance(producers, dict) and isinstance(producers.get(ref), str) and producers[ref]:
                        return producers[ref]
            elif key.startswith("delegation:"):
                val = records.get(key)
                if isinstance(val, dict) and val.get("targetConversationId") == caller_id:
                    prods = val.get("producerCallRefs")
                    if isinstance(prods, dict) and isinstance(prods.get(ref), str) and prods[ref]:
                        return prods[ref]
    return str(matched_call.get("callRef") or "")


def validate_and_resolve_transferred_artifacts(
    records: dict[str, Any],
    caller_id: str,
    artifact_refs: list[str] | tuple[str, ...],
) -> dict[str, str]:
    """Validate caller access to each handed-off ``artifactRef`` and resolve its original producer ``callRef``."""
    producers: dict[str, str] = {}
    for ref in artifact_refs:
        if not isinstance(ref, str) or ARTIFACT_REF_RE.fullmatch(ref) is None:
            raise ServiceError("invalid-input", 400, {"field": "artifactRefs", "artifactRef": ref})
        call_rec, _digest = find_accessible_call_for_artifact_ref(records, caller_id, ref)
        if call_rec is None:
            raise ServiceError("artifact-not-found", 404, {"artifactRef": ref})
        prod_ref = resolve_session_artifact_producer(records, caller_id, ref, call_rec)
        if prod_ref:
            producers[ref] = prod_ref
    return producers


def find_accessible_call_for_artifact_ref(
    records: dict[str, Any],
    caller_cid: str,
    artifact_ref: str,
) -> tuple[dict[str, Any] | None, str | None]:
    """Resolve ``p1.<64-hex>`` or ``<64-hex>`` to an accessible call record and its on-disk digest.

    Matches ``p1.`` strictly by stored literal ``call.continuation.p1`` (NEVER recomputing with
    the current ``session_id`` so forked sessions continue reading historical ``p1.`` handles).
    """
    if not isinstance(artifact_ref, str) or ARTIFACT_REF_RE.fullmatch(artifact_ref) is None:
        return None, None

    is_p1 = artifact_ref.startswith("p1.")
    journal = getattr(records, "_journal", None)
    sec = getattr(journal, "secondary_meta", None) if journal is not None else None
    if sec is not None:
        for cref, (_seq, c_meta) in sec.active_calls.items():
            if c_meta.get("status") not in _READABLE_CALL_STATUSES:
                continue
            matched_digest: str | None = None
            if is_p1:
                if c_meta.get("p1") == artifact_ref and isinstance(c_meta.get("continuationDigest"), str):
                    matched_digest = c_meta["continuationDigest"]
            else:
                if c_meta.get("continuationDigest") == artifact_ref:
                    matched_digest = artifact_ref
                elif c_meta.get("evidenceArtifactRef") == artifact_ref:
                    matched_digest = artifact_ref
            if matched_digest is not None:
                val = records.get(f"call:{cref}")
                if isinstance(val, dict) and can_conversation_access_artifact(records, caller_cid, val):
                    return val, matched_digest
        return None, None

    for key in records:
        if not key.startswith("call:"):
            continue
        val = records.get(key)
        if not isinstance(val, dict):
            continue
        if val.get("status") not in _READABLE_CALL_STATUSES:
            continue
        cont = val.get("continuation")
        ev = val.get("evidence")
        matched_digest = None
        if is_p1:
            if isinstance(cont, dict) and cont.get("p1") == artifact_ref and isinstance(cont.get("digest"), str):
                matched_digest = cont["digest"]
        else:
            if isinstance(cont, dict) and cont.get("digest") == artifact_ref:
                matched_digest = artifact_ref
            elif isinstance(ev, dict) and ev.get("artifactRef") == artifact_ref:
                matched_digest = artifact_ref
        if matched_digest is not None and can_conversation_access_artifact(records, caller_cid, val):
            return val, matched_digest
    return None, None


def read_artifact_page(
    *,
    records: dict[str, Any],
    artifacts_dir: Path,
    caller_cid: str,
    artifact_ref: str,
    offset: int = 0,
    limit: int | None = None,
    max_limit: int = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
) -> tuple[dict[str, Any], str]:
    """Read one UTF-8 byte-aligned, self-capping (<= ``max_limit`` serialized inner JSON bytes) page of a persisted artifact."""
    if not isinstance(artifact_ref, str) or not artifact_ref:
        raise ServiceError("invalid-arguments", 400, {"field": "artifactRef"})
    if type(offset) is not int or offset < 0:
        raise ServiceError("invalid-arguments", 400, {"field": "offset"})
    cap = max(MIN_BATCH_PER_CALL_OUTPUT_BYTES, max_limit)
    if limit is None:
        effective_limit = cap
    else:
        if type(limit) is not int or limit < 1:
            raise ServiceError("invalid-arguments", 400, {"field": "limit"})
        effective_limit = min(limit, cap)

    call_rec, digest = find_accessible_call_for_artifact_ref(records, caller_cid, artifact_ref)
    if call_rec is None or digest is None:
        raise ServiceError("artifact-not-found", 404, {"artifactRef": artifact_ref})

    raw = _read_verified_artifact_bytes(artifacts_dir, digest)
    if offset > len(raw):
        raise ServiceError(
            "invalid-arguments",
            400,
            {"field": "offset", "offset": offset, "totalBytes": len(raw)},
        )

    return encode_artifact_page(
        raw,
        artifact_ref,
        offset,
        effective_limit,
        max_json_bytes=cap,
    )
