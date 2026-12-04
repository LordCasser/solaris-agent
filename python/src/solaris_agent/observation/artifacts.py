"""Branch-scoped zero-disk-I/O artifact provenance lookup and SHA-256-verified bounded artifact reads."""

import hashlib
import os
from pathlib import Path
import re
import stat as stat_mod
from typing import Any

from ..errors import ServiceError
from ..records import timeline as timeline_rec
from ..records.timeline import is_seq_visible_in_branch
from ..runtime.tools.evidence import ARTIFACT_REF_RE

_MAX_SAFE_INT = 9007199254740991
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
DEFAULT_HOST_ARTIFACT_LIMIT = 1_048_576
MAX_HOST_ARTIFACT_LIMIT = 20_971_520


def _is_safe_int(val: Any) -> bool:
    return type(val) is int and 0 <= val <= _MAX_SAFE_INT


def _invalid_arg(field: str, extra: dict[str, Any] | None = None) -> ServiceError:
    details: dict[str, Any] = {"field": field}
    if extra:
        details.update(extra)
    return ServiceError("invalid-arguments", 400, details)


def read_verified_artifact_file(path: Path, expected_sha: str) -> bytes:
    """Confirm regular non-symlink file and verify full-file SHA-256 BEFORE any slicing."""
    try:
        st = os.lstat(path)
    except OSError:
        raise ServiceError("artifact-unavailable", 503, {"sha256": expected_sha}) from None
    if stat_mod.S_ISLNK(st.st_mode) or not stat_mod.S_ISREG(st.st_mode):
        raise ServiceError("artifact-unavailable", 503, {"sha256": expected_sha})

    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    fd: int | None = None
    try:
        fd = os.open(path, flags)
        fst = os.fstat(fd)
        if not stat_mod.S_ISREG(fst.st_mode):
            raise ServiceError("artifact-unavailable", 503, {"sha256": expected_sha})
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
        raise ServiceError("artifact-unavailable", 503, {"sha256": expected_sha}) from None
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass

    if hashlib.sha256(raw).hexdigest() != expected_sha:
        raise ServiceError(
            "artifact-unavailable",
            503,
            {"sha256": expected_sha, "reason": "checksum-mismatch"},
        )
    return raw


def _call_admission_sort_key(
    sec: Any,
    cref: str,
    latest_seq: int,
    visible_node_seqs: set[int] | None,
) -> tuple[int, int, str]:
    """Deterministic ``(firstCommitSeq ASC, changeIndex ASC, callRef ASC)`` key for CAS tie-breaking."""
    key = f"call:{cref}"
    versions = sec.version_seqs.get(key) or ()
    first_seq: int | None = None
    for s in versions:
        if visible_node_seqs is not None and s not in visible_node_seqs:
            continue
        if sec.is_non_null_at(key, s):
            first_seq = s
            break
    if first_seq is None:
        first_seq = latest_seq
    first_meta = sec.calls_meta_at.get((cref, first_seq))
    first_change_idx = int(first_meta.get("changeIndex", 0)) if isinstance(first_meta, dict) else 0
    return (first_seq, first_change_idx, cref)


def _build_call_artifact_source(
    *,
    artifact_ref: str,
    sha256: str,
    content_kind: str,
    kind: str,
    cm: dict[str, Any],
) -> dict[str, Any]:
    src: dict[str, Any] = {
        "artifactRef": artifact_ref,
        "sha256": sha256,
        "contentKind": content_kind,
        "kind": kind,
        "callRef": cm["callRef"],
        "toolName": cm.get("name"),
        "conversationId": cm.get("conversationId"),
    }
    tid = cm.get("turnId")
    if isinstance(tid, str) and tid:
        src["turnId"] = tid
    return src


def _build_message_image_source(
    *,
    artifact_ref: str,
    m_meta: dict[str, Any],
) -> dict[str, Any]:
    src: dict[str, Any] = {
        "artifactRef": artifact_ref,
        "sha256": artifact_ref,
        "contentKind": "binary",
        "kind": "message_image",
        "conversationId": m_meta["cid"],
        "messageIndex": m_meta["index"],
        "role": m_meta["role"],
    }
    tid = m_meta.get("turnId")
    if isinstance(tid, str) and tid:
        src["turnId"] = tid
    cref = m_meta.get("callRef")
    if isinstance(cref, str) and cref:
        src["callRef"] = cref
    tname = m_meta.get("name")
    if isinstance(tname, str) and tname:
        src["toolName"] = tname
    return src


def _resolve_artifact_target(
    journal: Any,
    artifacts_dir: Path,
    artifact_ref: str,
    *,
    branch_id: str | None = None,
) -> tuple[Path, str, str, dict[str, Any]] | None:
    """Pure in-memory deterministic branch-scoped artifact resolver (0 disk reads, 0 journal preads)."""
    resolved_branch_id, branch_seqs, tl_idx = journal.resolve_branch_seqs(branch_id)
    if branch_seqs is not None:
        visible_node_seqs: set[int] | None = branch_seqs
    elif resolved_branch_id is not None:
        vis = timeline_rec.visible(tl_idx, branch_id=resolved_branch_id)
        visible_node_seqs = (
            {int(tl_idx["nodes"][nid]["seq"]) for nid in vis["nodes"]}
            if vis is not None
            else None
        )
    else:
        visible_node_seqs = None

    sec = journal.secondary_meta
    if branch_seqs is None:
        visible_call_entries = [
            (cref, entry[0], entry[1])
            for cref, entry in sec.active_calls.items()
        ]
    else:
        visible_call_entries = []
        for key in sec.key_order:
            if not key.startswith("call:"):
                continue
            cref = key[5:]
            seq = sec.latest_seq_in(key, branch_seqs)
            if seq is not None and sec.is_non_null_at(key, seq):
                c_meta = sec.calls_meta_at.get((cref, seq))
                if c_meta is not None:
                    visible_call_entries.append((cref, seq, c_meta))

    visible_call_entries.sort(
        key=lambda item: _call_admission_sort_key(sec, item[0], item[1], visible_node_seqs)
    )
    ordered_calls = [item[2] for item in visible_call_entries]

    # Tier 0: p1.<64-hex> -> CallMeta.p1 (earliest firstCommitSeq ASC, changeIndex ASC)
    if artifact_ref.startswith("p1."):
        for cm in ordered_calls:
            if cm.get("p1") == artifact_ref:
                digest = cm.get("continuationDigest")
                if isinstance(digest, str) and _HEX64_RE.fullmatch(digest) is not None:
                    source = _build_call_artifact_source(
                        artifact_ref=artifact_ref,
                        sha256=digest,
                        content_kind="text",
                        kind="tool_continuation",
                        cm=cm,
                    )
                    return artifacts_dir / f"{digest}.json", digest, "text", source
        return None

    # Tier (a1): CallMeta.evidenceArtifactRef -> tool_evidence (json)
    for cm in ordered_calls:
        if cm.get("evidenceArtifactRef") == artifact_ref:
            source = _build_call_artifact_source(
                artifact_ref=artifact_ref,
                sha256=artifact_ref,
                content_kind="json",
                kind="tool_evidence",
                cm=cm,
            )
            return artifacts_dir / f"{artifact_ref}.json", artifact_ref, "json", source

    # Tier (a2): CallMeta.argsArtifactRef -> tool_arguments (json)
    for cm in ordered_calls:
        if cm.get("argsArtifactRef") == artifact_ref:
            source = _build_call_artifact_source(
                artifact_ref=artifact_ref,
                sha256=artifact_ref,
                content_kind="json",
                kind="tool_arguments",
                cm=cm,
            )
            return artifacts_dir / f"{artifact_ref}.json", artifact_ref, "json", source

    # Tier (a3): CallMeta.preparedArtifactRef -> tool_prepared (json)
    for cm in ordered_calls:
        if cm.get("preparedArtifactRef") == artifact_ref:
            source = _build_call_artifact_source(
                artifact_ref=artifact_ref,
                sha256=artifact_ref,
                content_kind="json",
                kind="tool_prepared",
                cm=cm,
            )
            return artifacts_dir / f"{artifact_ref}.json", artifact_ref, "json", source

    # Tier (b): RequestMeta.resultBodyArtifactRef -> response_body (json), earliest (commitSeq ASC, requestRef ASC)
    matching_reqs: list[tuple[int, str]] = []
    for rref, req_seq in sec.request_refs_by_result_body.get(artifact_ref) or ():
        if not sec.is_non_null_at(f"request:{rref}", req_seq):
            continue
        if is_seq_visible_in_branch(tl_idx, resolved_branch_id, visible_node_seqs, req_seq):
            matching_reqs.append((req_seq, rref))
    if matching_reqs:
        matching_reqs.sort(key=lambda pair: (pair[0], pair[1]))
        best_seq, best_rref = matching_reqs[0]
        r_meta = sec.requests_meta_at.get((best_rref, best_seq))
        if r_meta is None:
            latest_entry = sec.requests_latest.get(best_rref)
            r_meta = latest_entry[1] if latest_entry is not None else {}
        resp_dir = getattr(journal, "_response_artifacts_dir", None) or artifacts_dir
        source = {
            "artifactRef": artifact_ref,
            "sha256": artifact_ref,
            "contentKind": "json",
            "kind": "response_body",
            "requestRef": best_rref,
            "conversationId": r_meta.get("conversationId") if isinstance(r_meta, dict) else None,
            "model": r_meta.get("model") if isinstance(r_meta, dict) else None,
            "purpose": r_meta.get("purpose") if isinstance(r_meta, dict) else None,
        }
        if isinstance(r_meta, dict) and isinstance(r_meta.get("turnId"), str) and r_meta["turnId"]:
            source["turnId"] = r_meta["turnId"]
        return Path(resp_dir) / f"{artifact_ref}.json", artifact_ref, "json", source

    # Tier (c): CallMeta.continuationDigest -> tool_continuation (text)
    for cm in ordered_calls:
        if cm.get("continuationDigest") == artifact_ref:
            source = _build_call_artifact_source(
                artifact_ref=artifact_ref,
                sha256=artifact_ref,
                content_kind="text",
                kind="tool_continuation",
                cm=cm,
            )
            return artifacts_dir / f"{artifact_ref}.json", artifact_ref, "text", source

    # Tier (d1): CallMeta.receiptImageRefs -> tool_image (binary), strictly BEFORE MessageMeta.imageArtifactRefs
    for cm in ordered_calls:
        if artifact_ref in (cm.get("receiptImageRefs") or ()):
            source = _build_call_artifact_source(
                artifact_ref=artifact_ref,
                sha256=artifact_ref,
                content_kind="binary",
                kind="tool_image",
                cm=cm,
            )
            return artifacts_dir / f"{artifact_ref}.bin", artifact_ref, "binary", source

    # Tier (d2): MessageMeta.imageArtifactRefs -> message_image (binary), earliest (conversationId ASC, messageIndex ASC)
    if branch_seqs is None:
        for cid in sorted(sec.active_conv_messages):
            conv_map = sec.active_conv_messages[cid]
            for idx in sec.active_sorted_message_indices(cid):
                m_meta = conv_map[idx][1]
                if artifact_ref in (m_meta.get("imageArtifactRefs") or ()):
                    source = _build_message_image_source(artifact_ref=artifact_ref, m_meta=m_meta)
                    return artifacts_dir / f"{artifact_ref}.bin", artifact_ref, "binary", source
    else:
        for cid in sorted(sec.conv_msg_all_indices):
            metas = sec.get_conversation_message_metas(cid, branch_seqs)
            for m_meta in metas:
                if artifact_ref in (m_meta.get("imageArtifactRefs") or ()):
                    source = _build_message_image_source(artifact_ref=artifact_ref, m_meta=m_meta)
                    return artifacts_dir / f"{artifact_ref}.bin", artifact_ref, "binary", source

    return None


def query_artifact_source(
    journal: Any,
    artifacts_dir: Path,
    artifact_ref: str,
    options: dict[str, Any] | None = None,
    *,
    branch_id: str | None = None,
) -> dict[str, Any] | None:
    """Zero-disk-I/O, zero-journal-pread deterministic provenance lookup for ``artifact_ref``."""
    if not isinstance(artifact_ref, str) or ARTIFACT_REF_RE.fullmatch(artifact_ref) is None:
        raise _invalid_arg("artifactRef")

    eff_branch_id = branch_id
    if options is not None:
        if not isinstance(options, dict):
            raise _invalid_arg("options")
        extra = set(options) - {"branchId", "branch_id"}
        if extra:
            raise _invalid_arg("options", {"unknownFields": sorted(extra)})
        if "branchId" in options and "branch_id" in options:
            raise _invalid_arg("branchId")
        if eff_branch_id is None:
            if "branchId" in options:
                eff_branch_id = options["branchId"]
            elif "branch_id" in options:
                eff_branch_id = options["branch_id"]

    if eff_branch_id is not None and (not isinstance(eff_branch_id, str) or not eff_branch_id):
        raise _invalid_arg("branchId")

    resolved = _resolve_artifact_target(
        journal,
        artifacts_dir,
        artifact_ref,
        branch_id=eff_branch_id,
    )
    return None if resolved is None else resolved[3]


def query_read_artifact(
    journal: Any,
    artifacts_dir: Path,
    artifact_ref: str,
    options: dict[str, Any] | None = None,
    *,
    branch_id: str | None = None,
    offset: int | None = None,
    limit: int | None = None,
) -> dict[str, Any]:
    """Controlled, branch-scoped, SHA-256-verified bounded slice read of one session artifact."""
    if not isinstance(artifact_ref, str) or ARTIFACT_REF_RE.fullmatch(artifact_ref) is None:
        raise _invalid_arg("artifactRef")

    eff_branch_id = branch_id
    eff_offset = offset
    eff_limit = limit
    if options is not None:
        if not isinstance(options, dict):
            raise _invalid_arg("options")
        extra = set(options) - {"branchId", "branch_id", "offset", "limit"}
        if extra:
            raise _invalid_arg("options", {"unknownFields": sorted(extra)})
        if "branchId" in options and "branch_id" in options:
            raise _invalid_arg("branchId")
        if eff_branch_id is None:
            if "branchId" in options:
                eff_branch_id = options["branchId"]
            elif "branch_id" in options:
                eff_branch_id = options["branch_id"]
        if eff_offset is None and "offset" in options:
            eff_offset = options["offset"]
        if eff_limit is None and "limit" in options:
            eff_limit = options["limit"]

    if eff_branch_id is not None and (not isinstance(eff_branch_id, str) or not eff_branch_id):
        raise _invalid_arg("branchId")
    if eff_offset is None:
        eff_offset = 0
    if not _is_safe_int(eff_offset):
        raise _invalid_arg("offset")
    if eff_limit is None:
        eff_limit = DEFAULT_HOST_ARTIFACT_LIMIT
    if type(eff_limit) is not int or not 1 <= eff_limit <= MAX_HOST_ARTIFACT_LIMIT:
        raise _invalid_arg("limit")

    resolved = _resolve_artifact_target(
        journal,
        artifacts_dir,
        artifact_ref,
        branch_id=eff_branch_id,
    )
    if resolved is None:
        raise ServiceError("artifact-not-found", 404, {"artifactRef": artifact_ref})

    target_path, expected_sha, kind, source = resolved
    raw = read_verified_artifact_file(target_path, expected_sha)
    total_bytes = len(raw)
    if eff_offset >= total_bytes:
        sliced = b""
        done = True
    else:
        end = min(total_bytes, eff_offset + eff_limit)
        sliced = raw[eff_offset:end]
        done = (eff_offset + len(sliced)) >= total_bytes

    return {
        "artifactRef": artifact_ref,
        "sha256": expected_sha,
        "kind": kind,
        "bytes": sliced,
        "offset": eff_offset,
        "totalBytes": total_bytes,
        "done": done,
        "source": source,
    }
