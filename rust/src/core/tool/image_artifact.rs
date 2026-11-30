//! Validated multimodal `image` block persistence (`> 8 KiB` content-addressed `<session>.artifacts/<sha256>.bin`),
//! header dimension extraction, conservative vision token estimation, and text-only model fallback.

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::errors::{Error, Result};
use crate::util::base64::{decode_strict, encode as b64_encode};
use crate::util::ids::new_ref;

pub const ALLOWED_IMAGE_MEDIA_TYPES: &[&str] = &[
    "image/png",
    "image/jpeg",
    "image/webp",
    "image/gif",
];

pub const INLINE_IMAGE_BYTES: usize = 8_192;
pub const MAX_IMAGE_BYTES: usize = 20 * 1024 * 1024;
pub const DEFAULT_VISION_FALLBACK_TOKENS: usize = 1_600;

#[derive(Clone, Debug)]
pub(crate) struct ValidatedImage {
    pub media_type: String,
    pub raw_bytes: Vec<u8>,
    pub canonical_base64: String,
    pub sha256: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
}

fn invalid_image() -> Error {
    Error::new("invalid-image", 400)
}

/// Inspect image header magic bytes matching `media_type` and extract `(width, height)` when present.
fn verify_magic_and_dimensions(media_type: &str, bytes: &[u8]) -> Result<(Option<u32>, Option<u32>)> {
    match media_type {
        "image/png" => {
            if bytes.len() < 24 || &bytes[0..8] != b"\x89PNG\r\n\x1a\n" || &bytes[12..16] != b"IHDR" {
                return Err(invalid_image());
            }
            let w = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
            let h = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
            if w == 0 || h == 0 {
                return Err(invalid_image());
            }
            Ok((Some(w), Some(h)))
        }
        "image/gif" => {
            if bytes.len() < 10 || (&bytes[0..6] != b"GIF87a" && &bytes[0..6] != b"GIF89a") {
                return Err(invalid_image());
            }
            let w = u16::from_le_bytes([bytes[6], bytes[7]]) as u32;
            let h = u16::from_le_bytes([bytes[8], bytes[9]]) as u32;
            if w == 0 || h == 0 {
                return Err(invalid_image());
            }
            Ok((Some(w), Some(h)))
        }
        "image/jpeg" => {
            if bytes.len() < 4 || bytes[0] != 0xFF || bytes[1] != 0xD8 || bytes[2] != 0xFF {
                return Err(invalid_image());
            }
            // Scan JPEG segments for SOF0..SOF3/SOF5..SOF15 frame header to extract (height, width)
            let mut pos = 2usize;
            while pos + 4 <= bytes.len() {
                if bytes[pos] != 0xFF {
                    break;
                }
                while pos < bytes.len() && bytes[pos] == 0xFF {
                    pos += 1;
                }
                if pos >= bytes.len() {
                    break;
                }
                let marker = bytes[pos];
                pos += 1;
                if marker == 0xD9 || marker == 0xDA {
                    break;
                }
                if marker == 0x01 || (0xD0..=0xD8).contains(&marker) {
                    continue;
                }
                if pos + 2 > bytes.len() {
                    break;
                }
                let seg_len = u16::from_be_bytes([bytes[pos], bytes[pos + 1]]) as usize;
                if seg_len < 2 || pos + seg_len > bytes.len() {
                    break;
                }
                if matches!(
                    marker,
                    0xC0..=0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF
                ) && seg_len >= 7
                {
                    let h = u16::from_be_bytes([bytes[pos + 3], bytes[pos + 4]]) as u32;
                    let w = u16::from_be_bytes([bytes[pos + 5], bytes[pos + 6]]) as u32;
                    if w == 0 || h == 0 {
                        return Err(invalid_image());
                    }
                    return Ok((Some(w), Some(h)));
                }
                pos += seg_len;
            }
            Err(invalid_image())
        }
        "image/webp" => {
            if bytes.len() < 16 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WEBP" {
                return Err(invalid_image());
            }
            match &bytes[12..16] {
                b"VP8 " => {
                    if bytes.len() < 30 || &bytes[23..26] != &[0x9d, 0x01, 0x2a] {
                        return Err(invalid_image());
                    }
                    let w = (u16::from_le_bytes([bytes[26], bytes[27]]) & 0x3fff) as u32;
                    let h = (u16::from_le_bytes([bytes[28], bytes[29]]) & 0x3fff) as u32;
                    if w == 0 || h == 0 {
                        return Err(invalid_image());
                    }
                    Ok((Some(w), Some(h)))
                }
                b"VP8L" => {
                    if bytes.len() < 25 || bytes[20] != 0x2f {
                        return Err(invalid_image());
                    }
                    let b0 = bytes[21] as u32;
                    let b1 = bytes[22] as u32;
                    let b2 = bytes[23] as u32;
                    let b3 = bytes[24] as u32;
                    let w = 1 + (((b1 & 0x3f) << 8) | b0);
                    let h = 1 + (((b3 & 0x0f) << 10) | (b2 << 2) | ((b1 & 0xc0) >> 6));
                    Ok((Some(w), Some(h)))
                }
                b"VP8X" => {
                    if bytes.len() < 30 {
                        return Err(invalid_image());
                    }
                    let w = 1 + (bytes[24] as u32 | ((bytes[25] as u32) << 8) | ((bytes[26] as u32) << 16));
                    let h = 1 + (bytes[27] as u32 | ((bytes[28] as u32) << 8) | ((bytes[29] as u32) << 16));
                    Ok((Some(w), Some(h)))
                }
                _ => Err(invalid_image()),
            }
        }
        _ => Err(invalid_image()),
    }
}

/// Validate a raw JSON image part strictly matching `{type: "image", mediaType, data}`
/// (rejecting aliases like `media_type`, nested `source`/`url`, `data:` URI prefixes, and `http(s)://`).
pub(crate) fn validate_image_part_json(obj: &serde_json::Map<String, Value>) -> Result<ValidatedImage> {
    if obj
        .keys()
        .any(|k| !matches!(k.as_str(), "type" | "mediaType" | "data"))
    {
        return Err(invalid_image());
    }
    if obj.get("type").and_then(Value::as_str) != Some("image") {
        return Err(invalid_image());
    }
    let media_type = obj
        .get("mediaType")
        .and_then(Value::as_str)
        .filter(|m| ALLOWED_IMAGE_MEDIA_TYPES.contains(m))
        .ok_or_else(invalid_image)?;
    let raw_b64 = obj
        .get("data")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(invalid_image)?;
    let trimmed = raw_b64.trim_start();
    if trimmed.starts_with("http://")
        || trimmed.starts_with("https://")
        || trimmed.starts_with("data:")
    {
        return Err(invalid_image());
    }
    let b64_body = raw_b64;
    // Pre-bound check before allocating huge buffer (`MAX_IMAGE_BYTES` * 4 / 3 + whitespace margin)
    if b64_body.len() > (MAX_IMAGE_BYTES / 3 + 2) * 4 + 4096 {
        return Err(invalid_image());
    }
    let raw_bytes = decode_strict(b64_body, "invalid-image")?;
    if raw_bytes.is_empty() || raw_bytes.len() > MAX_IMAGE_BYTES {
        return Err(invalid_image());
    }
    let (width, height) = verify_magic_and_dimensions(media_type, &raw_bytes)?;
    let sha256 = format!("{:x}", Sha256::digest(&raw_bytes));
    let canonical_base64 = b64_encode(&raw_bytes);
    Ok(ValidatedImage {
        media_type: media_type.to_owned(),
        raw_bytes,
        canonical_base64,
        sha256,
        width,
        height,
    })
}

/// Persist image bytes to `<artifacts_dir>/<sha256>.bin` when `> 8 KiB`, returning the stored JSON part.
pub(crate) fn store_validated_image(img: &ValidatedImage, artifacts_dir: &Path) -> Result<Value> {
    let mut part = json!({
        "type": "image",
        "mediaType": img.media_type,
        "bytes": img.raw_bytes.len(),
    });
    if let (Some(w), Some(h)) = (img.width, img.height) {
        part["width"] = json!(w);
        part["height"] = json!(h);
    }
    if img.raw_bytes.len() <= INLINE_IMAGE_BYTES {
        part["sha256"] = json!(img.sha256);
        part["data"] = json!(img.canonical_base64);
        return Ok(part);
    }
    fs::create_dir_all(artifacts_dir).map_err(|_| Error::new("storage-failed", 503))?;
    let target = artifacts_dir.join(format!("{}.bin", img.sha256));
    if !target.exists() {
        let tmp = artifacts_dir.join(format!(".img-{}", new_ref()));
        let mut file = File::create(&tmp).map_err(|_| Error::new("storage-failed", 503))?;
        file.write_all(&img.raw_bytes)
            .and_then(|()| file.sync_all())
            .map_err(|_| {
                let _ = fs::remove_file(&tmp);
                Error::new("storage-failed", 503)
            })?;
        drop(file);
        fs::rename(&tmp, &target).map_err(|_| {
            let _ = fs::remove_file(&tmp);
            Error::new("storage-failed", 503)
        })?;
    }
    part["artifactRef"] = json!(img.sha256);
    Ok(part)
}

/// Resolve base64 payload for wire assembly, verifying SHA-256 when loaded from `<artifacts_dir>/<sha256>.bin`.
pub(crate) fn load_stored_image_base64(part: &Value, artifacts_dir: &Path) -> Result<String> {
    if let Some(inline) = part.get("data").and_then(Value::as_str) {
        return Ok(inline.to_owned());
    }
    let aref = part
        .get("artifactRef")
        .and_then(Value::as_str)
        .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or_else(|| Error::new("artifact-unavailable", 503))?;
    let path = artifacts_dir.join(format!("{aref}.bin"));
    let data = fs::read(&path).map_err(|_| Error::new("artifact-unavailable", 503))?;
    let actual = format!("{:x}", Sha256::digest(&data));
    if actual != aref {
        return Err(Error::new("artifact-unavailable", 503));
    }
    Ok(b64_encode(&data))
}

/// Deterministic placeholder when projecting historical image blocks to a text-only model.
pub(crate) fn omitted_image_placeholder(part: &Value) -> String {
    let media_type = part["mediaType"].as_str().unwrap_or("image/*");
    let bytes = part["bytes"].as_u64().unwrap_or(0);
    let full_ref = part["artifactRef"]
        .as_str()
        .or_else(|| part["sha256"].as_str())
        .unwrap_or("inline");
    let short_ref = &full_ref[..full_ref.len().min(12)];
    format!(
        "[Image omitted: {media_type}, {bytes} bytes, ref={short_ref}; active model does not support image input]"
    )
}

/// Conservative tile-based vision token estimate (never inflates by base64 string byte count).
pub(crate) fn estimate_image_part_tokens(part: &Value) -> usize {
    if let (Some(w), Some(h)) = (part["width"].as_u64(), part["height"].as_u64())
        && w > 0
        && h > 0
    {
        let tiles = w.div_ceil(512).saturating_mul(h.div_ceil(512));
        return (tiles.saturating_mul(170).saturating_add(85)).clamp(255, 2560) as usize;
    }
    DEFAULT_VISION_FALLBACK_TOKENS
}

/// Whether `model_entry` supports `"image"` input modality.
pub(crate) fn model_supports_image(model_entry: &Value) -> bool {
    model_entry
        .get("inputModalities")
        .and_then(Value::as_array)
        .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some("image")))
}
