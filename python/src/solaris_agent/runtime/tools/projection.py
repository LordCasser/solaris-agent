"""Bounded UTF-8 byte tool output projection (8192 B) and load_skill overflow preview encoder."""

import json
from pathlib import Path
from typing import Any

from ...records.media import persist_content_parts, validate_content_parts
from .evidence import (
    MODEL_OUTPUT_BYTES,
    address_display,
    align_utf8_end,
    utf8_char_end,
)

MIN_SKILL_OVERFLOW_PREVIEW_BUDGET = 512


def _binary_search_utf8_prefix(
    raw: bytes,
    build_json: Any,
    *,
    max_json_bytes: int = MODEL_OUTPUT_BYTES,
) -> tuple[dict[str, Any], str]:
    """Find the largest UTF-8 code-point-aligned prefix ``[0..end]`` whose serialized JSON fits ``<= max_json_bytes``."""
    total = len(raw)

    def _encode_at(end_pos: int) -> tuple[dict[str, Any], str, int]:
        preview_text = raw[:end_pos].decode("utf-8", errors="replace")
        obj = build_json(preview_text, end_pos)
        enc = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
        return obj, enc, len(enc.encode("utf-8"))

    lo = 0
    hi = min(total, max_json_bytes)
    best_obj: dict[str, Any] | None = None
    best_enc: str | None = None

    while lo <= hi:
        mid = (lo + hi) // 2
        cand = align_utf8_end(raw, 0, mid)
        if cand < lo:
            cand = utf8_char_end(raw, cand)
            if cand > hi:
                break
        obj, enc, nbytes = _encode_at(cand)
        if nbytes <= max_json_bytes:
            best_obj, best_enc = obj, enc
            lo = cand + 1
        else:
            hi = cand - 1

    if best_obj is None or best_enc is None:
        obj0, enc0, _ = _encode_at(0)
        return obj0, enc0
    return best_obj, best_enc


def _truncate_receipt_text(
    rendered: str,
    *,
    session_id: str,
    call_ref: str,
    artifacts_dir: Path | None,
    kind: str,
) -> tuple[str, dict[str, Any] | None]:
    raw_bytes = rendered.encode("utf-8")
    if len(raw_bytes) <= MODEL_OUTPUT_BYTES:
        return rendered, None

    continuation, raw = address_display(
        rendered,
        artifacts_dir,
        session_id=session_id,
        call_ref=call_ref,
        kind=kind,
    )
    p1 = continuation["p1"]
    total_bytes = len(raw)

    def _build(preview_text: str, next_offset: int) -> dict[str, Any]:
        return {
            "truncated": True,
            "artifactRef": p1,
            "totalBytes": total_bytes,
            "nextOffset": next_offset,
            "preview": preview_text,
            "hint": f'Call read_artifact({{"artifactRef":"{p1}","offset":{next_offset},"limit":{MODEL_OUTPUT_BYTES}}}) to read the rest.',
        }

    _obj, envelope = _binary_search_utf8_prefix(raw, _build, max_json_bytes=MODEL_OUTPUT_BYTES)
    return envelope, continuation


def build_skill_overflow_preview(
    *,
    skill_id: str,
    name: str,
    description: str,
    compatibility: str | None,
    resources: list[str] | None,
    body_bytes: bytes,
    artifact_ref: str,
    max_json_bytes: int = MODEL_OUTPUT_BYTES,
) -> tuple[dict[str, Any], str]:
    """Build bounded (<= 8192 UTF-8 JSON bytes) preview receipt for ``load_skill`` > 32 KiB overflow.

    Progressively truncates ``resources`` (with ``resourcesTruncated: true``), then ``compatibility``,
    ``description``, and ``name`` on Unicode code-point boundaries whenever fixed metadata leaves less
    than 512 UTF-8 JSON bytes for ``preview`` so the serialized envelope ALWAYS fits strictly within
    ``max_json_bytes`` with ``nextOffset > 0`` for any non-empty ``body_bytes``.
    """
    total_bytes = len(body_bytes)
    eff_resources = list(resources) if resources else None
    resources_truncated = False
    eff_name = name
    eff_description = description
    eff_compatibility: str | None = compatibility if compatibility else None

    def _make_obj(
        res_list: list[str] | None,
        res_trunc: bool,
        cur_name: str,
        cur_desc: str,
        cur_compat: str | None,
        preview_text: str,
        next_offset: int,
    ) -> dict[str, Any]:
        obj: dict[str, Any] = {
            "id": skill_id,
            "name": cur_name,
            "description": cur_desc,
        }
        if cur_compat:
            obj["compatibility"] = cur_compat
        if res_list:
            obj["resources"] = res_list
        if res_trunc:
            obj["resourcesTruncated"] = True
        obj["truncated"] = True
        obj["artifactRef"] = artifact_ref
        obj["totalBytes"] = total_bytes
        obj["nextOffset"] = next_offset
        obj["preview"] = preview_text
        obj["hint"] = (
            f'Call read_artifact({{"artifactRef":"{artifact_ref}","offset":{next_offset},"limit":{MODEL_OUTPUT_BYTES}}}) to read the rest.'
        )
        return obj

    def _overhead(
        res_list: list[str] | None,
        res_trunc: bool,
        cur_name: str,
        cur_desc: str,
        cur_compat: str | None,
    ) -> int:
        sample = _make_obj(res_list, res_trunc, cur_name, cur_desc, cur_compat, "", total_bytes)
        return len(json.dumps(sample, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))

    def _shrink_str(text: str, fits_fn: Any) -> str:
        lo, hi = 0, len(text)
        best = 0
        while lo <= hi:
            mid = (lo + hi) // 2
            if fits_fn(text[:mid]):
                best = mid
                lo = mid + 1
            else:
                hi = mid - 1
        return text[:best]

    def _has_preview_budget(
        res_list: list[str] | None,
        res_trunc: bool,
        cur_name: str,
        cur_desc: str,
        cur_compat: str | None,
    ) -> bool:
        return (
            max_json_bytes - _overhead(res_list, res_trunc, cur_name, cur_desc, cur_compat)
        ) >= MIN_SKILL_OVERFLOW_PREVIEW_BUDGET

    # 1. Truncate resources first (marking resourcesTruncated=True)
    if eff_resources and not _has_preview_budget(
        eff_resources, False, eff_name, eff_description, eff_compatibility
    ):
        resources_truncated = True
        lo_r, hi_r = 0, len(eff_resources)
        best_r = 0
        while lo_r <= hi_r:
            mid_r = (lo_r + hi_r) // 2
            cand_r = eff_resources[:mid_r]
            if _has_preview_budget(
                cand_r if cand_r else None, True, eff_name, eff_description, eff_compatibility
            ):
                best_r = mid_r
                lo_r = mid_r + 1
            else:
                hi_r = mid_r - 1
        eff_resources = eff_resources[:best_r] if best_r > 0 else None

    # 2. Shrink compatibility on Unicode code-point boundaries (dropping if needed)
    if eff_compatibility and not _has_preview_budget(
        eff_resources, resources_truncated, eff_name, eff_description, eff_compatibility
    ):
        shrunk_compat = _shrink_str(
            eff_compatibility,
            lambda s: _has_preview_budget(
                eff_resources, resources_truncated, eff_name, eff_description, s or None
            ),
        )
        eff_compatibility = shrunk_compat if shrunk_compat else None

    # 3. Shrink description on Unicode code-point boundaries
    if eff_description and not _has_preview_budget(
        eff_resources, resources_truncated, eff_name, eff_description, eff_compatibility
    ):
        eff_description = _shrink_str(
            eff_description,
            lambda s: _has_preview_budget(
                eff_resources, resources_truncated, eff_name, s, eff_compatibility
            ),
        )

    # 4. Shrink name on Unicode code-point boundaries
    if eff_name and not _has_preview_budget(
        eff_resources, resources_truncated, eff_name, eff_description, eff_compatibility
    ):
        eff_name = _shrink_str(
            eff_name,
            lambda s: _has_preview_budget(
                eff_resources, resources_truncated, s, eff_description, eff_compatibility
            ),
        )

    return _binary_search_utf8_prefix(
        body_bytes,
        lambda preview_text, next_offset: _make_obj(
            eff_resources,
            resources_truncated,
            eff_name,
            eff_description,
            eff_compatibility,
            preview_text,
            next_offset,
        ),
        max_json_bytes=max_json_bytes,
    )


def projected_content(
    tool_def: Any,
    evidence: dict[str, Any],
    raw_value: Any,
    *,
    session_id: str = "",
    call_ref: str,
    artifacts_dir: Path | None = None,
) -> dict[str, Any]:
    """Project tool execution result into bounded (<= 8192 UTF-8 B) model receipt, multimodal parts, and continuation."""
    to_model_parts = getattr(tool_def, "to_model_parts", None)
    if callable(to_model_parts):
        raw_parts = to_model_parts(raw_value)
        norm_parts, has_image = validate_content_parts(
            raw_parts,
            invalid_structure_code="invalid-tool-output",
            require_non_empty_content=False,
        )
        durable_parts = (
            persist_content_parts(norm_parts, artifacts_dir)
            if artifacts_dir is not None
            else norm_parts
        )
        text_segments = [
            p["text"]
            for p in durable_parts
            if p.get("type") == "text" and isinstance(p.get("text"), str)
        ]
        plain = "\n".join(text_segments)
        if not plain and has_image:
            plain = "[image attachment]"
        bounded_text, continuation = _truncate_receipt_text(
            plain,
            session_id=session_id,
            call_ref=call_ref,
            artifacts_dir=artifacts_dir,
            kind="projection",
        )
        if continuation is not None:
            image_only = [p for p in durable_parts if p.get("type") == "image"]
            durable_parts = [{"type": "text", "text": bounded_text}, *image_only]
        return {
            "content": bounded_text,
            "parts": durable_parts,
            "continuation": continuation,
        }

    to_model = getattr(tool_def, "to_model", None)
    if callable(to_model):
        try:
            rendered = to_model(raw_value)
            if not isinstance(rendered, str):
                rendered = json.dumps(rendered, ensure_ascii=False, separators=(",", ":"))
        except Exception:
            rendered = json.dumps(raw_value, ensure_ascii=False, separators=(",", ":"))
        kind = "projection"
    elif isinstance(raw_value, str):
        rendered = raw_value
        kind = "evidence"
    else:
        rendered = json.dumps(raw_value, ensure_ascii=False, separators=(",", ":"))
        kind = "evidence"

    bounded, continuation = _truncate_receipt_text(
        rendered,
        session_id=session_id,
        call_ref=call_ref,
        artifacts_dir=artifacts_dir,
        kind=kind,
    )
    return {"content": bounded, "parts": None, "continuation": continuation}
