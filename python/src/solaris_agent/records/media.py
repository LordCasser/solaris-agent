"""Pure multimodal image validation, placeholder formatting, and visual tile token estimation (zero disk I/O)."""

import base64
import binascii
import hashlib
import math
import struct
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

_JPEG_SOF_MARKERS = frozenset({
    0xC0, 0xC1, 0xC2, 0xC3,
    0xC5, 0xC6, 0xC7,
    0xC9, 0xCA, 0xCB,
    0xCD, 0xCE, 0xCF,
})


def _invalid_image(reason: str | None = None) -> ServiceError:
    details = {"reason": reason} if reason else None
    return ServiceError("invalid-image", 400, details)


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


def estimate_image_tokens(part: dict[str, Any]) -> int:
    """Visual tile token formula: ``clamp(ceil(w/512)*ceil(h/512)*170 + 85, 255, 2560)``, or ``1600`` if unknown."""
    w = part.get("width")
    h = part.get("height")
    if type(w) is int and w >= 1 and type(h) is int and h >= 1:
        tiles = math.ceil(w / 512) * math.ceil(h / 512)
        return max(255, min(2560, tiles * 170 + 85))
    return 1600
