//! Zero-dependency strict RFC 4648 standard Base64 encoder and decoder.

use crate::errors::{Error, Result};

const ENCODE_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub fn encode(input: &[u8]) -> String {
    if input.is_empty() {
        return String::new();
    }
    let mut out = Vec::with_capacity(input.len().div_ceil(3) * 4);
    let mut chunks = input.chunks_exact(3);
    for chunk in &mut chunks {
        let b0 = chunk[0] as u32;
        let b1 = chunk[1] as u32;
        let b2 = chunk[2] as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(ENCODE_TABLE[((n >> 18) & 0x3f) as usize]);
        out.push(ENCODE_TABLE[((n >> 12) & 0x3f) as usize]);
        out.push(ENCODE_TABLE[((n >> 6) & 0x3f) as usize]);
        out.push(ENCODE_TABLE[(n & 0x3f) as usize]);
    }
    let rem = chunks.remainder();
    if rem.len() == 1 {
        let n = (rem[0] as u32) << 16;
        out.push(ENCODE_TABLE[((n >> 18) & 0x3f) as usize]);
        out.push(ENCODE_TABLE[((n >> 12) & 0x3f) as usize]);
        out.push(b'=');
        out.push(b'=');
    } else if rem.len() == 2 {
        let n = ((rem[0] as u32) << 16) | ((rem[1] as u32) << 8);
        out.push(ENCODE_TABLE[((n >> 18) & 0x3f) as usize]);
        out.push(ENCODE_TABLE[((n >> 12) & 0x3f) as usize]);
        out.push(ENCODE_TABLE[((n >> 6) & 0x3f) as usize]);
        out.push(b'=');
    }
    // SAFETY: ENCODE_TABLE and '=' are pure ASCII.
    String::from_utf8(out).expect("ASCII base64")
}

#[inline]
fn decode_val(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

pub fn decode_strict(raw: &str, code: &str) -> Result<Vec<u8>> {
    let invalid = || Error::new(code, 400);
    // Strip ASCII whitespace if formatted, then require exact 4-char padded RFC 4648 blocks.
    let cleaned: Vec<u8> = raw
        .bytes()
        .filter(|b| !matches!(*b, b' ' | b'\n' | b'\r' | b'\t'))
        .collect();
    if cleaned.is_empty() || cleaned.len() % 4 != 0 {
        return Err(invalid());
    }
    let mut out = Vec::with_capacity((cleaned.len() / 4) * 3);
    let num_blocks = cleaned.len() / 4;
    for (idx, block) in cleaned.chunks_exact(4).enumerate() {
        let is_last = idx + 1 == num_blocks;
        let c0 = decode_val(block[0]).ok_or_else(invalid)? as u32;
        let c1 = decode_val(block[1]).ok_or_else(invalid)? as u32;
        if block[2] == b'=' {
            if !is_last || block[3] != b'=' || (c1 & 0x0f) != 0 {
                return Err(invalid());
            }
            let n = (c0 << 18) | (c1 << 12);
            out.push(((n >> 16) & 0xff) as u8);
        } else if block[3] == b'=' {
            if !is_last {
                return Err(invalid());
            }
            let c2 = decode_val(block[2]).ok_or_else(invalid)? as u32;
            if (c2 & 0x03) != 0 {
                return Err(invalid());
            }
            let n = (c0 << 18) | (c1 << 12) | (c2 << 6);
            out.push(((n >> 16) & 0xff) as u8);
            out.push(((n >> 8) & 0xff) as u8);
        } else {
            let c2 = decode_val(block[2]).ok_or_else(invalid)? as u32;
            let c3 = decode_val(block[3]).ok_or_else(invalid)? as u32;
            let n = (c0 << 18) | (c1 << 12) | (c2 << 6) | c3;
            out.push(((n >> 16) & 0xff) as u8);
            out.push(((n >> 8) & 0xff) as u8);
            out.push((n & 0xff) as u8);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::{decode_strict, encode};

    #[test]
    fn roundtrip_and_strict_padding() {
        for sample in [&b"a"[..], b"ab", b"abc", b"abcd", b"\x89PNG\r\n\x1a\n\x00\xff"] {
            let b64 = encode(sample);
            assert_eq!(decode_strict(&b64, "invalid-image").unwrap(), sample);
        }
        assert!(decode_strict("", "invalid-image").is_err());
        assert!(decode_strict("abc", "invalid-image").is_err());
        assert!(decode_strict("ab=c", "invalid-image").is_err());
        // Non-canonical trailing bits rejected
        assert!(decode_strict("QR==", "invalid-image").is_err());
    }
}
