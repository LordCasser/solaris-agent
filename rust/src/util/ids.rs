//! 记录引用与 session 身份形状:小写 UUID。

use uuid::Uuid;

/// 生成一个新的小写 UUID 字符串作为记录引用。
pub(crate) fn new_ref() -> String {
    Uuid::new_v4().to_string()
}

/// 判断是否为小写 UUID 字符串。
pub(crate) fn is_uuid(value: &str) -> bool {
    value.len() == 36 && Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}
