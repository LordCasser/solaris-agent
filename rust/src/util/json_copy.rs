//! JSON 值深拷贝:交给调用方后与内部记录互不影响。

use serde_json::Value;

/// 返回 JSON 值的独立副本。
pub(crate) fn clone(value: &Value) -> Value {
    value.clone()
}
