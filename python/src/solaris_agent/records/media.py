"""Validated multimodal image blocks, > 8 KiB content-addressed .bin storage, and tile token estimation."""

import base64
import binascii
import hashlib
import math
import os
import re
import struct
import tempfile
from pathlib import Path
from typing import Any

from ..errors import ServiceError

ALLOWED_IMAGE_MEDIA_TYPES: tuple[str, ...] = (
    "image/png",
    "image/jpeg",
    "image/webp",
    "image/gif",
)
INLINE_IMAGE_BYTES = 8192
MAX_IMAGE_BYTES = 20 * 1024 * 1024
# Strict Base64 expanded ceiling for 20 MiB raw payload (+ small safety margin before decode).
_MAX_BASE64_CHARS = ((MAX_IMAGE_BYTES + 2) // 3) * 4
_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")
_WINDOWS = os.name == "nt"

_JPEG_SOF_MARKERS = frozenset({
    0xC0, 0xC1, 0xC2, 0xC3,
    0xC5, 0xC6, 0xC7,
    0xC9, 0xCA, 0xCB,
    0xCD, 0xCE, 0xCF,
})


def _invalid_image(reason: str | None = None) -> ServiceError:
    details = {"reason": reason} if reason else None
    return ServiceError("invalid-image", 400, details)


def _sync_directory(path: Path) -> None:
    if _WINDOWS:
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _inspect_png(raw: bytes) -> tuple[int, int]:
    if len(raw) < 24 or raw[:8] != b"\x89PNG\r\n\x1a\n" or raw[12:16] != b"IHDR":
        raise _invalid_image("png-header")
    width, height = struct.unpack(">II", raw[16:24])
    if width < 1 or height < 1:
        raise _invalid_image("png-dimensions")
    return int(width), int(height)


def _inspect_gif(raw: bytes) -> tuple[int, int]:
    if len(raw) < 10 or raw[:6] not in (b"GIF87a", b"GIF89a"):
        raise _invalid_image("gif-header")
    width, height = struct.unpack("<HH", raw[6:10])
    if width < 1 or height < 1:
        raise _invalid_image("gif-dimensions")
    return int(width), int(height)


def _inspect_webp(raw: bytes) -> tuple[int, int]:
    if len(raw) < 16 or raw[:4] != b"RIFF" or raw[8:12] != b"WEBP":
        raise _invalid_image("webp-header")
    chunk_tag = raw[12:16]
    if chunk_tag == b"VP8X":
        if len(raw) < 30:
            raise _invalid_image("webp-header-truncated")
        width = 1 + int.from_bytes(raw[24:27], "little")
        height = 1 + int.from_bytes(raw[27:30], "little")
        if width < 1 or height < 1:
            raise _invalid_image("webp-dimensions")
        return width, height
    if chunk_tag == b"VP8L":
        if len(raw) < 25 or raw[20] != 0x2F:
            raise _invalid_image("webp-header-truncated")
        bits = int.from_bytes(raw[21:25], "little")
        width = (bits & 0x3FFF) + 1
        height = ((bits >> 14) & 0x3FFF) + 1
        if width < 1 or height < 1:
            raise _invalid_image("webp-dimensions")
        return width, height
    if chunk_tag == b"VP8 ":
        if len(raw) < 30 or raw[23:26] != b"\x9d\x01\x2a":
            raise _invalid_image("webp-header-truncated")
        width = int.from_bytes(raw[26:28], "little") & 0x3FFF
        height = int.from_bytes(raw[28:30], "little") & 0x3FFF
        if width < 1 or height < 1:
            raise _invalid_image("webp-dimensions")
        return width, height
    raise _invalid_image("webp-unsupported-chunk")


def _inspect_jpeg(raw: bytes) -> tuple[int, int]:
    if len(raw) < 4 or raw[:3] != b"\xff\xd8\xff":
        raise _invalid_image("jpeg-header")
    pos = 2
    n = len(raw)
    while pos + 1 < n:
        if raw[pos] != 0xFF:
            raise _invalid_image("jpeg-header")
        while pos < n and raw[pos] == 0xFF:
            pos += 1
        if pos >= n:
            break
        marker = raw[pos]
        pos += 1
        if marker in (0xD8, 0xD9, 0x01) or 0xD0 <= marker <= 0xD7:
            continue
        if pos + 2 > n:
            raise _invalid_image("jpeg-header-truncated")
        seg_len = struct.unpack(">H", raw[pos : pos + 2])[0]
        if seg_len < 2 or pos + seg_len > n:
            raise _invalid_image("jpeg-header-truncated")
        if marker in _JPEG_SOF_MARKERS:
            if seg_len < 7:
                raise _invalid_image("jpeg-header-truncated")
            height, width = struct.unpack(">HH", raw[pos + 3 : pos + 7])
            if width < 1 or height < 1:
                raise _invalid_image("jpeg-dimensions")
            return int(width), int(height)
        if marker == 0xDA:
            break
        pos += seg_len
    raise _invalid_image("jpeg-missing-sof")


def validate_image_part(part: dict[str, Any]) -> dict[str, Any]:
    """Validate one input image block enforcing strict single canonical shape ``{type, mediaType, data}``."""
    if not isinstance(part, dict):
        raise _invalid_image("not-object")
    ptype = part.get("type")
    if ptype == "image_url" or "url" in part or "image_url" in part or "source" in part:
        raise _invalid_image("non-canonical-image-shape")
    if ptype != "image":
        raise _invalid_image("invalid-type")
    if set(part) != {"type", "mediaType", "data"}:
        raise _invalid_image("non-canonical-image-shape")

    media_type = part.get("mediaType")
    raw_b64 = part.get("data")

    if type(media_type) is not str or media_type not in ALLOWED_IMAGE_MEDIA_TYPES:
        raise _invalid_image("unsupported-media-type")
    if type(raw_b64) is not str or not raw_b64:
        raise _invalid_image("empty-data")
    if raw_b64.startswith(("http://", "https://", "data:")):
        raise _invalid_image("external-url-forbidden")
    if len(raw_b64) > _MAX_BASE64_CHARS or len(raw_b64) % 4 != 0:
        raise _invalid_image("invalid-base64")
    try:
        raw_bytes = base64.b64decode(raw_b64, validate=True)
    except (binascii.Error, ValueError):
        raise _invalid_image("invalid-base64") from None

    nbytes = len(raw_bytes)
    if nbytes < 1 or nbytes > MAX_IMAGE_BYTES:
        raise _invalid_image("size-out-of-range")

    if media_type == "image/png":
        width, height = _inspect_png(raw_bytes)
    elif media_type == "image/jpeg":
        width, height = _inspect_jpeg(raw_bytes)
    elif media_type == "image/webp":
        width, height = _inspect_webp(raw_bytes)
    else:
        width, height = _inspect_gif(raw_bytes)

    canonical_b64 = base64.b64encode(raw_bytes).decode("ascii")
    digest = hashlib.sha256(raw_bytes).hexdigest()
    out: dict[str, Any] = {
        "type": "image",
        "mediaType": media_type,
        "bytes": nbytes,
        "sha256": digest,
        "data": canonical_b64,
    }
    if width is not None and height is not None:
        out["width"] = width
        out["height"] = height
    return out


def validate_content_parts(
    parts: Any,
    *,
    invalid_structure_code: str = "invalid-directive",
    require_non_empty_content: bool = True,
) -> tuple[list[dict[str, Any]], bool]:
    """Validate a multimodal ``ContentPart[]`` list, returning ``(normalized_parts, has_image)``."""
    if not isinstance(parts, (list, tuple)) or len(parts) == 0:
        raise ServiceError(invalid_structure_code, 400, {"field": "content"})

    normalized: list[dict[str, Any]] = []
    has_image = False
    has_non_empty_text = False

    for item in parts:
        if not isinstance(item, dict):
            raise ServiceError(invalid_structure_code, 400, {"field": "content"})
        ptype = item.get("type")
        if (
            ptype in ("image", "image_url")
            or "url" in item
            or "image_url" in item
            or "source" in item
            or "media_type" in item
            or "base64" in item
        ):
            img = validate_image_part(item)
            has_image = True
            normalized.append(img)
        elif ptype == "text":
            if set(item) != {"type", "text"} or type(item.get("text")) is not str:
                raise ServiceError(invalid_structure_code, 400, {"field": "content.text"})
            if item["text"].strip():
                has_non_empty_text = True
            normalized.append({"type": "text", "text": item["text"]})
        else:
            raise ServiceError(invalid_structure_code, 400, {"partType": ptype})

    if require_non_empty_content and not has_image and not has_non_empty_text:
        raise ServiceError(invalid_structure_code, 400, {"field": "content"})

    return normalized, has_image


def persist_binary_artifact(raw_bytes: bytes, artifacts_dir: Path, expected_digest: str | None = None) -> str:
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
        # Already persisted reference (e.g. absorbed from PendingDirective)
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


def parts_plain_text(parts: list[dict[str, Any]]) -> str:
    """Concatenate text parts from a multimodal part list."""
    return "".join(p["text"] for p in parts if p.get("type") == "text" and isinstance(p.get("text"), str))


def image_ref_prefix(part: dict[str, Any]) -> str:
    """Deterministic 12-char sha256 prefix for placeholder rendering."""
    ref = part.get("artifactRef") or part.get("sha256")
    if isinstance(ref, str) and len(ref) >= 12:
        return ref[:12]
    data = part.get("data")
    if isinstance(data, str) and data:
        try:
            return hashlib.sha256(base64.b64decode(data)).hexdigest()[:12]
        except Exception:
            pass
    return "inline"


def format_omitted_image_placeholder(part: dict[str, Any]) -> str:
    media_type = part.get("mediaType", "application/octet-stream")
    nbytes = part.get("bytes", 0)
    prefix = image_ref_prefix(part)
    return f"[Image omitted: {media_type}, {nbytes} bytes, ref={prefix}; active model does not support image input]"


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


def estimate_image_tokens(part: dict[str, Any]) -> int:
    """Visual tile token formula: ``clamp(ceil(w/512)*ceil(h/512)*170 + 85, 255, 2560)``, or ``1600`` if unknown."""
    w = part.get("width")
    h = part.get("height")
    if type(w) is int and w >= 1 and type(h) is int and h >= 1:
        tiles = math.ceil(w / 512) * math.ceil(h / 512)
        return max(255, min(2560, tiles * 170 + 85))
    return 1600
