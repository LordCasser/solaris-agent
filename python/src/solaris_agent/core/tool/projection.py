"""Bounded tool output projection (text & multimodal parts) for model tool receipts."""

import hashlib
import json
from pathlib import Path
from typing import Any

from ...records.media import (
    parts_plain_text,
    persist_content_parts,
    validate_content_parts,
)

MAX_MODEL_TOOL_RECEIPT_CHARS = 12_000


def _truncate_receipt_text(
    rendered: str,
    call_ref: str,
    *,
    artifact_ref: str | None = None,
) -> tuple[str, dict[str, Any] | None]:
    if len(rendered) <= MAX_MODEL_TOOL_RECEIPT_CHARS:
        return rendered, None
    preview = rendered[:MAX_MODEL_TOOL_RECEIPT_CHARS]
    digest = artifact_ref or hashlib.sha256(rendered.encode("utf-8")).hexdigest()
    continuation = {
        "callRef": call_ref,
        "digest": digest,
        "p1": f"p1.{digest}",
        "totalLength": len(rendered),
        "previewLength": len(preview),
        "truncated": True,
    }
    envelope = json.dumps(
        {
            "preview": preview,
            "truncated": True,
            "callRef": call_ref,
            "totalLength": len(rendered),
            "hint": f"Use read_artifact with callRef='{call_ref}' and offset={len(preview)} to read more.",
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return envelope, continuation


def projected_content(
    tool_def: Any,
    evidence: dict[str, Any],
    raw_value: Any,
    *,
    call_ref: str,
    artifacts_dir: Path | None = None,
) -> dict[str, Any]:
    """Project tool execution result into bounded model receipt text, optional multimodal parts, and continuation."""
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
        plain = parts_plain_text(durable_parts)
        if not plain and has_image:
            plain = "[image attachment]"
        ev_ref = evidence.get("artifactRef") if isinstance(evidence, dict) else None
        bounded_text, continuation = _truncate_receipt_text(plain, call_ref, artifact_ref=ev_ref)
        if continuation is not None:
            # Replace text parts with the bounded envelope while keeping all image parts intact!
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
    elif isinstance(raw_value, str):
        rendered = raw_value
    else:
        rendered = json.dumps(raw_value, ensure_ascii=False, separators=(",", ":"))

    ev_ref = evidence.get("artifactRef") if isinstance(evidence, dict) else None
    bounded, continuation = _truncate_receipt_text(rendered, call_ref, artifact_ref=ev_ref)
    return {"content": bounded, "parts": None, "continuation": continuation}
