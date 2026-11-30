"""Content-addressed tool evidence persistence and owner-scoped read_artifact paging."""

import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any

from ...errors import ServiceError

INLINE_EVIDENCE_BYTES = 16 * 1024
DEFAULT_READ_ARTIFACT_CHARS = 8_000
MAX_READ_ARTIFACT_CHARS = 32_000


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
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    target = artifacts_dir / f"{digest}.json"
    if not target.exists():
        tmp = None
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
    return {"artifactRef": digest, "bytes": len(raw)}


def load_evidence_value(evidence: dict[str, Any] | None, artifacts_dir: Path) -> Any:
    """Resolve an inline or artifact-backed evidence descriptor back to its Python value."""
    if not isinstance(evidence, dict):
        return None
    if "value" in evidence:
        return evidence["value"]
    ref = evidence.get("artifactRef")
    if not isinstance(ref, str) or not ref:
        return None
    target = artifacts_dir / f"{ref}.json"
    if not target.is_file():
        raise ServiceError("artifact-unavailable", 503)
    return json.loads(target.read_text(encoding="utf-8"))


def has_delivered_inbox_artifacts(records: dict[str, Any], cid: str) -> bool:
    """True when ``cid`` has at least one delivered inbox item carrying ``artifactRefs``."""
    prefix = f"conv:{cid}:inbox:"
    for key, val in records.items():
        if key.startswith(prefix) and isinstance(val, dict) and val.get("status") == "delivered":
            if val.get("artifactRefs"):
                return True
    return False


def can_conversation_access_artifact(
    records: dict[str, Any],
    caller_cid: str,
    call_record: dict[str, Any],
) -> bool:
    """P1-9: Strictly scope artifact access to producer conversation OR delivered inbox recipient."""
    producer_cid = call_record.get("conversationId")
    if producer_cid == caller_cid:
        return True
    target_ref = call_record.get("callRef")
    evidence = call_record.get("evidence") or {}
    target_artifact_ref = evidence.get("artifactRef")
    cont = call_record.get("continuation") or {}
    cont_p1 = cont.get("p1")
    cont_digest = cont.get("digest")
    candidate_refs = {
        r for r in (target_ref, target_artifact_ref, cont_p1, cont_digest)
        if isinstance(r, str) and r
    }
    # Check already-delivered inbox records targeting caller_cid.
    prefix = f"conv:{caller_cid}:inbox:"
    for key, val in records.items():
        if not key.startswith(prefix) or not isinstance(val, dict):
            continue
        if val.get("status") != "delivered":
            continue
        refs = val.get("artifactRefs") or []
        if any(r in candidate_refs for r in refs):
            return True
    return False


def _resolve_call_record_for_read(
    records: dict[str, Any],
    caller_cid: str,
    call_or_artifact_ref: str,
) -> dict[str, Any] | None:
    direct = records.get(f"call:{call_or_artifact_ref}")
    if isinstance(direct, dict):
        return direct
    fallback: dict[str, Any] | None = None
    for key, val in records.items():
        if not key.startswith("call:") or not isinstance(val, dict):
            continue
        if val.get("status") not in ("succeeded", "backgrounded"):
            continue
        ev = val.get("evidence") or {}
        cont = val.get("continuation") or {}
        if call_or_artifact_ref in (ev.get("artifactRef"), cont.get("p1"), cont.get("digest")):
            if can_conversation_access_artifact(records, caller_cid, val):
                return val
            if fallback is None:
                fallback = val
    return fallback


def read_artifact_slice(
    *,
    records: dict[str, Any],
    artifacts_dir: Path,
    caller_cid: str,
    call_ref: str,
    offset: int = 0,
    limit: int = DEFAULT_READ_ARTIFACT_CHARS,
) -> dict[str, Any]:
    """Read a bounded character slice of a tool call's persisted evidence (by callRef or handed-off artifactRef)."""
    call_record = _resolve_call_record_for_read(records, caller_cid, call_ref)
    if not isinstance(call_record, dict):
        raise ServiceError("artifact-not-found", 404, {"callRef": call_ref})
    if not can_conversation_access_artifact(records, caller_cid, call_record):
        raise ServiceError("artifact-forbidden", 403, {"callRef": call_ref})
    evidence = call_record.get("evidence")
    if not isinstance(evidence, dict):
        raise ServiceError("artifact-not-found", 404, {"callRef": call_ref})

    val = load_evidence_value(evidence, artifacts_dir)
    text = val if isinstance(val, str) else json.dumps(val, ensure_ascii=False, separators=(",", ":"))
    clamped_offset = max(0, offset)
    clamped_limit = max(1, min(limit, MAX_READ_ARTIFACT_CHARS))
    chunk = text[clamped_offset : clamped_offset + clamped_limit]
    next_offset = clamped_offset + len(chunk)
    has_more = next_offset < len(text)
    return {
        "callRef": call_ref,
        "offset": clamped_offset,
        "length": len(chunk),
        "totalLength": len(text),
        "hasMore": has_more,
        **({"nextOffset": next_offset} if has_more else {}),
        "content": chunk,
    }
