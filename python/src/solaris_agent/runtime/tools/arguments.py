"""Tool argument byte bounds, serialized artifact offloading, deterministic JSON summaries, and BatchAdmit selection."""

import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any

from ...errors import ServiceError
from ...util.json_copy import (
    parse_strict_finite_json,
    sanitize_utf8,
    serialized_inner_json_bytes,
    serialized_prefix,
    utf8_codepoint_prefix,
)

MAX_RAW_ARGUMENTS_BYTES = 1024 * 1024
INLINE_ARGUMENT_BYTES = 64 * 1024

MESSAGE_TOOL_ARGUMENTS_INLINE_BYTES = 262_144
BATCH_MESSAGE_ARGUMENTS_BUDGET_BYTES = 393_216
BATCH_ADMIT_ROW_CAP_BYTES = 917_504

ARG_SUMMARY_MAX_FIELD_BYTES = 512
ARG_SUMMARY_MAX_SCALARS_BYTES = 4_096
ARG_SUMMARY_MAX_OMITTED_NAMES = 64
ARG_SUMMARY_MAX_OMITTED_KEY_BYTES = 128
ARG_SUMMARY_MAX_OMITTED_TOTAL_BYTES = 2_048
ARG_SUMMARY_MAX_TOTAL_BYTES = 8_192
ARG_SUMMARY_INVALID_PREVIEW_BYTES = 1_024
ARG_SUMMARY_PARSE_LIMIT_BYTES = 2_097_152
ANTHROPIC_RAW_FALLBACK_BYTES = 8_192

RESERVED_SUMMARY_KEYS: frozenset[str] = frozenset({
    "_argumentsTruncated",
    "_argumentsOversized",
    "_invalidJsonArguments",
    "_totalBytes",
    "_omittedFields",
    "_omittedFieldCount",
    "_artifactRef",
    "_nonObject",
    "_preview",
})


def is_oversized_raw_arguments(raw_arguments: str) -> bool:
    return len(sanitize_utf8(raw_arguments).encode("utf-8")) > MAX_RAW_ARGUMENTS_BYTES


def _write_artifact_bytes(artifacts_dir: Path, payload: bytes) -> dict[str, Any]:
    digest = hashlib.sha256(payload).hexdigest()
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    target = artifacts_dir / f"{digest}.json"
    if not target.exists():
        tmp = None
        try:
            with tempfile.NamedTemporaryFile(dir=artifacts_dir, prefix=".arg-", delete=False) as fh:
                tmp = Path(fh.name)
                fh.write(payload)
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
    return {"artifactRef": digest, "bytes": len(payload)}


def persist_raw_arguments(raw_arguments: str, artifacts_dir: Path) -> str | dict[str, Any]:
    """Keep raw arguments inline up to 64 KiB serialized JSON bytes, otherwise offload to content-addressed artifact."""
    clean = sanitize_utf8(raw_arguments)
    payload = json.dumps({"raw": clean}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(payload) <= INLINE_ARGUMENT_BYTES:
        return clean
    return _write_artifact_bytes(artifacts_dir, payload)


def reference_prepared(prepared: Any, artifacts_dir: Path) -> Any:
    """Keep prepared args inline up to 64 KiB, otherwise store artifact reference."""
    try:
        payload = json.dumps(prepared, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError):
        return None
    if len(payload) <= INLINE_ARGUMENT_BYTES:
        return prepared
    return _write_artifact_bytes(artifacts_dir, payload)


def resolve_prepared_reference(value: Any, artifacts_dir: Path) -> Any:
    """Hydrate a possibly artifact-offloaded prepared argument value (``bytes > 65536``)."""
    if (
        isinstance(value, dict)
        and set(value) == {"artifactRef", "bytes"}
        and isinstance(value.get("artifactRef"), str)
        and type(value.get("bytes")) is int
        and value["bytes"] > INLINE_ARGUMENT_BYTES
    ):
        target = artifacts_dir / f"{value['artifactRef']}.json"
        if not target.is_file():
            raise ServiceError("artifact-unavailable", 503)
        return json.loads(target.read_text(encoding="utf-8"))
    return value


def minimal_argument_summary(
    total_bytes: int,
    *,
    is_oversized: bool = False,
    artifact_ref: str | None = None,
) -> str:
    """Build compact Tier-2 valid JSON summary object (<= 160 bytes)."""
    obj: dict[str, Any] = {
        "_argumentsOversized" if is_oversized else "_argumentsTruncated": True,
        "_totalBytes": total_bytes,
    }
    if artifact_ref and not is_oversized:
        obj["_artifactRef"] = artifact_ref
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def summarize_tool_arguments(
    raw_arguments: str,
    *,
    is_oversized: bool = False,
    artifact_ref: str | None = None,
) -> str:
    """Build deterministic Tier-1 valid JSON summary strictly <= ``ARG_SUMMARY_MAX_TOTAL_BYTES`` serialized bytes."""
    clean_raw = sanitize_utf8(raw_arguments)
    total_bytes = len(clean_raw.encode("utf-8"))
    if total_bytes > ARG_SUMMARY_PARSE_LIMIT_BYTES:
        return minimal_argument_summary(
            total_bytes,
            is_oversized=is_oversized,
            artifact_ref=artifact_ref,
        )

    ok, parsed = parse_strict_finite_json(clean_raw)
    if ok and isinstance(parsed, dict):
        out: dict[str, Any] = {}
        preserved_bytes = 0
        omitted_all: list[str] = []
        for key in sorted(parsed.keys()):
            if key in RESERVED_SUMMARY_KEYS:
                omitted_all.append(key)
                continue
            val = parsed[key]
            is_short_scalar = False
            if val is None or isinstance(val, bool) or isinstance(val, (int, float)):
                is_short_scalar = True
            elif isinstance(val, str):
                if serialized_inner_json_bytes(val) <= ARG_SUMMARY_MAX_FIELD_BYTES:
                    is_short_scalar = True
            if is_short_scalar:
                try:
                    ser_key = json.dumps(key, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                    ser_val = json.dumps(val, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
                except (TypeError, ValueError):
                    omitted_all.append(key)
                    continue
                entry_bytes = len(ser_key) + len(ser_val) + 2
                if entry_bytes <= 640 and preserved_bytes + entry_bytes <= ARG_SUMMARY_MAX_SCALARS_BYTES:
                    out[key] = val
                    preserved_bytes += entry_bytes
                    continue
            omitted_all.append(key)

        out["_argumentsOversized" if is_oversized else "_argumentsTruncated"] = True
        out["_totalBytes"] = total_bytes
        if artifact_ref and not is_oversized:
            out["_artifactRef"] = artifact_ref

        if omitted_all:
            listed: list[str] = []
            omitted_bytes = 2
            for k in omitted_all[:ARG_SUMMARY_MAX_OMITTED_NAMES]:
                safe_k = serialized_prefix(k, ARG_SUMMARY_MAX_OMITTED_KEY_BYTES)
                item_bytes = serialized_inner_json_bytes(safe_k) + 3
                if omitted_bytes + item_bytes > ARG_SUMMARY_MAX_OMITTED_TOTAL_BYTES:
                    break
                listed.append(safe_k)
                omitted_bytes += item_bytes
            if listed:
                out["_omittedFields"] = listed
            if len(listed) < len(omitted_all):
                out["_omittedFieldCount"] = len(omitted_all)

        res = json.dumps(out, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
        if serialized_inner_json_bytes(res) > ARG_SUMMARY_MAX_TOTAL_BYTES:
            return minimal_argument_summary(
                total_bytes,
                is_oversized=is_oversized,
                artifact_ref=artifact_ref,
            )
        return res

    if ok:
        obj: dict[str, Any] = {
            "_argumentsOversized" if is_oversized else "_argumentsTruncated": True,
            "_totalBytes": total_bytes,
            "_nonObject": True,
        }
        if artifact_ref and not is_oversized:
            obj["_artifactRef"] = artifact_ref
        return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))

    preview = serialized_prefix(clean_raw, ARG_SUMMARY_INVALID_PREVIEW_BYTES)
    inv_obj: dict[str, Any] = {"_invalidJsonArguments": True}
    if is_oversized:
        inv_obj["_argumentsOversized"] = True
    inv_obj["_totalBytes"] = total_bytes
    inv_obj["_preview"] = preview
    if artifact_ref and not is_oversized:
        inv_obj["_artifactRef"] = artifact_ref
    inv_res = json.dumps(inv_obj, ensure_ascii=False, separators=(",", ":"))
    if serialized_inner_json_bytes(inv_res) > ARG_SUMMARY_MAX_TOTAL_BYTES:
        return minimal_argument_summary(
            total_bytes,
            is_oversized=is_oversized,
            artifact_ref=artifact_ref,
        )
    return inv_res


def _entry_artifact_ref(entry: dict[str, Any]) -> str | None:
    persisted = entry.get("persistedRawArguments")
    if isinstance(persisted, dict):
        ref = persisted.get("artifactRef")
        if isinstance(ref, str) and ref:
            return ref
    return None


def select_message_tool_arguments(
    batch_entries: list[dict[str, Any]],
    fixed_commit_overhead: int,
) -> list[str]:
    """Select per-call ``msg.toolCalls[].arguments`` preserving verbatim JSON up to 256 KiB within Commit 1 budget."""
    if not batch_entries:
        return []

    remaining_budget = max(
        0,
        min(
            BATCH_MESSAGE_ARGUMENTS_BUDGET_BYTES,
            BATCH_ADMIT_ROW_CAP_BYTES - fixed_commit_overhead,
        ),
    )

    clean_raws: list[str] = []
    raw_ser: list[int] = []
    forced: list[int] = []
    eligible: list[int] = []

    for i, entry in enumerate(batch_entries):
        clean_arg = sanitize_utf8(entry["rawArguments"])
        clean_raws.append(clean_arg)
        ser = serialized_inner_json_bytes(clean_arg)
        raw_ser.append(ser)
        is_oversized = bool(entry.get("isOversized"))
        if (not is_oversized) and ser <= MESSAGE_TOOL_ARGUMENTS_INLINE_BYTES:
            eligible.append(i)
        else:
            forced.append(i)

    out: list[str] = [""] * len(batch_entries)

    if forced:
        forced_t1: dict[int, str] = {}
        forced_t2: dict[int, str] = {}
        forced_t1_total = 0
        for i in forced:
            entry = batch_entries[i]
            is_ov = bool(entry.get("isOversized"))
            aref = _entry_artifact_ref(entry)
            t1 = summarize_tool_arguments(clean_raws[i], is_oversized=is_ov, artifact_ref=aref)
            t2 = minimal_argument_summary(
                len(clean_raws[i].encode("utf-8")),
                is_oversized=is_ov,
                artifact_ref=aref,
            )
            forced_t1[i] = t1
            forced_t2[i] = t2
            forced_t1_total += serialized_inner_json_bytes(t1)

        if forced_t1_total <= remaining_budget:
            for i in forced:
                out[i] = forced_t1[i]
            remaining_budget -= forced_t1_total
        else:
            forced_t2_total = 0
            for i in forced:
                out[i] = forced_t2[i]
                forced_t2_total += serialized_inner_json_bytes(forced_t2[i])
            remaining_budget = max(0, remaining_budget - forced_t2_total)

    if not eligible:
        return out

    eligible_raw_total = sum(raw_ser[i] for i in eligible)
    if eligible_raw_total <= remaining_budget:
        for i in eligible:
            out[i] = clean_raws[i]
        return out

    elig_t1: dict[int, str] = {}
    elig_t2: dict[int, str] = {}
    elig_t1_total = 0
    for i in eligible:
        aref = _entry_artifact_ref(batch_entries[i])
        t1 = summarize_tool_arguments(clean_raws[i], is_oversized=False, artifact_ref=aref)
        t2 = minimal_argument_summary(
            len(clean_raws[i].encode("utf-8")),
            is_oversized=False,
            artifact_ref=aref,
        )
        elig_t1[i] = t1
        elig_t2[i] = t2
        elig_t1_total += serialized_inner_json_bytes(t1)

    use_t1 = elig_t1_total <= remaining_budget
    fallback = elig_t1 if use_t1 else elig_t2
    fallback_ser = {i: serialized_inner_json_bytes(fallback[i]) for i in eligible}
    base_fallback_total = sum(fallback_ser.values())
    extra_budget = max(0, remaining_budget - base_fallback_total)

    for i in sorted(eligible, key=lambda idx: (raw_ser[idx], idx)):
        delta = max(0, raw_ser[i] - fallback_ser[i])
        if delta <= extra_budget:
            out[i] = clean_raws[i]
            extra_budget -= delta
        else:
            out[i] = fallback[i]

    return out


__all__ = [
    "ANTHROPIC_RAW_FALLBACK_BYTES",
    "ARG_SUMMARY_INVALID_PREVIEW_BYTES",
    "ARG_SUMMARY_MAX_FIELD_BYTES",
    "ARG_SUMMARY_MAX_OMITTED_KEY_BYTES",
    "ARG_SUMMARY_MAX_OMITTED_NAMES",
    "ARG_SUMMARY_MAX_OMITTED_TOTAL_BYTES",
    "ARG_SUMMARY_MAX_SCALARS_BYTES",
    "ARG_SUMMARY_MAX_TOTAL_BYTES",
    "ARG_SUMMARY_PARSE_LIMIT_BYTES",
    "BATCH_ADMIT_ROW_CAP_BYTES",
    "BATCH_MESSAGE_ARGUMENTS_BUDGET_BYTES",
    "INLINE_ARGUMENT_BYTES",
    "MAX_RAW_ARGUMENTS_BYTES",
    "MESSAGE_TOOL_ARGUMENTS_INLINE_BYTES",
    "RESERVED_SUMMARY_KEYS",
    "is_oversized_raw_arguments",
    "minimal_argument_summary",
    "parse_strict_finite_json",
    "persist_raw_arguments",
    "reference_prepared",
    "resolve_prepared_reference",
    "select_message_tool_arguments",
    "serialized_inner_json_bytes",
    "serialized_prefix",
    "summarize_tool_arguments",
    "utf8_codepoint_prefix",
]
