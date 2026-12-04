"""Content-addressed ``> 8 KiB`` image artifact persistence and model-input hydration (L4 disk I/O)."""

import base64
import hashlib
import os
import re
import tempfile
from pathlib import Path
from typing import Any

from ...errors import ServiceError
from ...records.media import (
    INLINE_IMAGE_BYTES,
    format_omitted_image_placeholder,
    parts_plain_text,
)

_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")
_WINDOWS = os.name == "nt"


def _sync_directory(path: Path) -> None:
    if _WINDOWS:
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def persist_binary_artifact(
    raw_bytes: bytes,
    artifacts_dir: Path,
    expected_digest: str | None = None,
) -> str:
    """Atomically persist binary bytes to ``<artifacts_dir>/<sha256>.bin`` with fsync before returning sha256."""
    digest = hashlib.sha256(raw_bytes).hexdigest()
    if expected_digest is not None and digest != expected_digest:
        raise ServiceError("storage-failed", 503)
    target = artifacts_dir / f"{digest}.bin"
    tmp: Path | None = None
    try:
        artifacts_dir.mkdir(parents=True, exist_ok=True)
        _sync_directory(artifacts_dir.parent)
        if target.exists():
            with target.open("rb") as fh:
                existing = fh.read()
                if len(existing) != len(raw_bytes) or hashlib.sha256(existing).hexdigest() != digest:
                    raise OSError("binary artifact content mismatch")
                if not _WINDOWS:
                    os.fsync(fh.fileno())
        else:
            with tempfile.NamedTemporaryFile(dir=artifacts_dir, prefix=".img-", delete=False) as fh:
                tmp = Path(fh.name)
                fh.write(raw_bytes)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, target)
            tmp = None
        _sync_directory(artifacts_dir)
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    finally:
        if tmp is not None:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                raise ServiceError("storage-failed", 503) from None
    return digest


def load_binary_artifact(artifact_ref: str, expected_bytes: int | None, artifacts_dir: Path) -> bytes:
    """Read and verify ``<artifacts_dir>/<sha256>.bin``."""
    if not isinstance(artifact_ref, str) or _DIGEST_RE.fullmatch(artifact_ref) is None:
        raise ServiceError("corrupt-session", 503)
    target = artifacts_dir / f"{artifact_ref}.bin"
    if not target.is_file():
        raise ServiceError("artifact-unavailable", 503, {"artifactRef": artifact_ref})
    try:
        raw = target.read_bytes()
    except OSError:
        raise ServiceError("storage-failed", 503) from None
    if expected_bytes is not None and len(raw) != expected_bytes:
        raise ServiceError("corrupt-session", 503)
    if hashlib.sha256(raw).hexdigest() != artifact_ref:
        raise ServiceError("corrupt-session", 503)
    return raw


def persist_content_parts(parts: list[dict[str, Any]], artifacts_dir: Path) -> list[dict[str, Any]]:
    """Convert validated content parts into durable JSONL parts (spilling > 8 KiB images to ``.bin`` first)."""
    durable: list[dict[str, Any]] = []
    for p in parts:
        if p["type"] == "text":
            durable.append({"type": "text", "text": p["text"]})
            continue
        if "artifactRef" in p and "data" not in p:
            item: dict[str, Any] = {
                "type": "image",
                "mediaType": p["mediaType"],
                "bytes": p["bytes"],
                "artifactRef": p["artifactRef"],
            }
            if "width" in p and "height" in p:
                item["width"] = p["width"]
                item["height"] = p["height"]
            durable.append(item)
            continue

        nbytes = int(p["bytes"])
        dims = {"width": p["width"], "height": p["height"]} if ("width" in p and "height" in p) else {}
        if nbytes <= INLINE_IMAGE_BYTES:
            durable.append({
                "type": "image",
                "mediaType": p["mediaType"],
                "bytes": nbytes,
                "data": p["data"],
                **dims,
            })
        else:
            raw_bytes = base64.b64decode(p["data"])
            digest = persist_binary_artifact(raw_bytes, artifacts_dir, p.get("sha256"))
            durable.append({
                "type": "image",
                "mediaType": p["mediaType"],
                "bytes": nbytes,
                "artifactRef": digest,
                **dims,
            })
    return durable


def project_parts_for_model(
    parts: list[dict[str, Any]],
    *,
    supports_image: bool,
    artifacts_dir: Path | None = None,
    hydrate_artifacts: bool = True,
) -> tuple[str, list[dict[str, Any]] | None]:
    """Project persisted message ``parts`` for an outbound model request.

    - When ``supports_image`` is False: replaces every image block with the lossless
      ``[Image omitted: ...]`` placeholder and returns ``(text_only_str, None)``.
    - When ``supports_image`` is True: hydrates ``artifactRef`` from ``<sha256>.bin``
      (when ``hydrate_artifacts`` is True) and returns ``(plain_text, hydrated_parts)``.
    """
    if not supports_image:
        chunks: list[str] = []
        for p in parts:
            if p.get("type") == "text":
                t = p.get("text", "")
                if t:
                    chunks.append(t)
            elif p.get("type") == "image":
                placeholder = format_omitted_image_placeholder(p)
                if chunks and not chunks[-1].endswith(("\n", " ")):
                    chunks.append(" ")
                chunks.append(placeholder)
        return "".join(chunks), None

    hydrated: list[dict[str, Any]] = []
    for p in parts:
        if p.get("type") == "text":
            hydrated.append({"type": "text", "text": p.get("text", "")})
        elif p.get("type") == "image":
            dims = {"width": p["width"], "height": p["height"]} if ("width" in p and "height" in p) else {}
            if "data" in p and isinstance(p["data"], str):
                hydrated.append({
                    "type": "image",
                    "mediaType": p["mediaType"],
                    "bytes": p["bytes"],
                    "data": p["data"],
                    **({"artifactRef": p["artifactRef"]} if "artifactRef" in p else {}),
                    **dims,
                })
            elif "artifactRef" in p:
                if hydrate_artifacts:
                    if artifacts_dir is None:
                        raise ServiceError("artifact-unavailable", 503, {"artifactRef": p["artifactRef"]})
                    raw = load_binary_artifact(p["artifactRef"], p.get("bytes"), artifacts_dir)
                    b64 = base64.b64encode(raw).decode("ascii")
                    hydrated.append({
                        "type": "image",
                        "mediaType": p["mediaType"],
                        "bytes": p["bytes"],
                        "artifactRef": p["artifactRef"],
                        "data": b64,
                        **dims,
                    })
                else:
                    hydrated.append({
                        "type": "image",
                        "mediaType": p["mediaType"],
                        "bytes": p["bytes"],
                        "artifactRef": p["artifactRef"],
                        **dims,
                    })
    return parts_plain_text(hydrated), hydrated
