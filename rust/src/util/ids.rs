//! 记录引用、session 身份与请求/操作标识校验。

use uuid::Uuid;

/// 生成一个新的小写 UUID 字符串作为记录引用。
pub(crate) fn new_ref() -> String {
    Uuid::new_v4().to_string()
}

/// Cross-language `requestId` / `operationId` format (`timeline-branches/spec.md`):
/// `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$` (1..=128 ASCII chars).
pub(crate) fn is_valid_request_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    if !bytes[0].is_ascii_alphanumeric() {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'))
}
