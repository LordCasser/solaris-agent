//! session 的实现绑定记录(close-contract-gaps C)。
//!
//! 一个日志键 [`BINDING_KEY`] 以 append-only revision 承载整段绑定历史:初始批
//! 首存创建时的绑定快照,每次被接受的 rebind 在同名键下追加新接受的部署绑定。
//! `Journal::records` 暴露最新 revision(冷重放读它),`Journal::versions` 保留
//! 含初始在内的全部历史,所以初始记录在每次 rebind 之后仍然可寻址。哈希值本身
//! 由 surface 装配期计算([surface/implementation](../../surface/implementation.rs)),
//! 本模块只定义记录形状。

use serde_json::Value;

/// 绑定历史在日志里的记录键。
pub(crate) const BINDING_KEY: &str = "binding";

/// 一份绑定快照:被接受的绑定哈希与当时的部署标识。
pub(crate) fn record(available_hash: &str, at: &str) -> Value {
    serde_json::json!({
        "boundHash": available_hash,
        "availableHash": available_hash,
        "boundAt": at,
    })
}

pub(crate) use record as binding_record;

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{BINDING_KEY, record};

    #[test]
    fn a_snapshot_carries_bound_available_and_time() {
        let value = record("h1", "t0");
        assert_eq!(
            value,
            json!({"boundHash": "h1", "availableHash": "h1", "boundAt": "t0"})
        );
        assert_eq!(BINDING_KEY, "binding");
    }
}
