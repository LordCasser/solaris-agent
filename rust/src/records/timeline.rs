//! timeline 记录:node/branch/point/current 的形状、构造与派生索引。
//!
//! 一个 node 是一次提交在时间线上的落点,`parent` 链本身就是路径,因此一条
//! branch 只是"head 加它分叉自的那个 node"。这些记录出生即固定:node 从不改写,
//! 冻结的 branch 不接受任何 revision。索引只从记录派生,所以冷重放重建同样的
//! 路径,不需要第二份历史。
//!
//! 本层是纯函数:无 I/O、不持 session 状态,rewind 命令与读路径调用它,它不
//! 反向依赖。分支归属的权威判据是祖先链上各 node 的 `seq` 集合,`baseSeq`/
//! `untilSeq` 只是粗界——单独用窗口判定会错,反例见 [`index::visible`]。可安全
//! 分叉点由 [`branch::safe_point`] 判:它只接调用方在同一份快照上取好的
//! [`branch::OpenWork`] 计数,本层不读 turn 状态;取数与授权归
//! `session/read.rs`(F9-2a)与 F9-2b 的命令层。
//!
//! 分工:[`node`](node.rs) 是节点与它出生时固定的深度,[`branch`](branch.rs) 是
//! 分支、四类 point 与 current 标记的形状,[`checked`](checked.rs) 是冷重放校验,
//! [`index`](index.rs) 是据此派生的祖先链与可见范围。

// 记录层先于命令层落地。F9-2a 的 safePoints 已经接上本层(`session/read.rs` 用
// `checked_timeline`/`visible`/`safe_point`/`point_record`),因此索引与重放校验有
// crate 内调用方;仍无读取方的是 rewind 侧的写入构造器(`new_node`/`new_branch`/
// `with_head`/`freeze`/`new_current`/`point_kind` 与三份 `*_record`),它们随 F9-2b
// 的命令层接入。豁免随最后一个构造器接线一并删除,不是本层永久属性。
#![allow(
    dead_code,
    unused_imports,
    reason = "rewind 写入构造器待 F9-2b 命令层接入"
)]

use serde_json::Value;

use crate::errors::Error;

mod branch;
mod checked;
mod index;
mod node;

pub(crate) use branch::{
    Branch, Current, OpenWork, POINT_KINDS, Point, branch_record, current_record, freeze,
    new_branch, new_current, new_point, point_kind, point_record, safe_point, with_head,
};
pub(crate) use checked::checked_timeline;
pub(crate) use index::{TimelineIndex, VisibleRange, chain, visible};
pub(crate) use node::{Node, new_node, node_record};

/// node 记录在日志里的变更 id 前缀。
pub(crate) const NODE_PREFIX: &str = "node:";
/// branch 记录在日志里的变更 id 前缀。
pub(crate) const BRANCH_PREFIX: &str = "branch:";
/// point 记录在日志里的变更 id 前缀。
pub(crate) const POINT_PREFIX: &str = "point:";
/// 唯一 current 标记的日志变更 id。
pub(crate) const CURRENT_KEY: &str = "current";

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

fn invalid_change() -> Error {
    Error::new("invalid-change", 400)
}

/// 一条记录 id:非空字符串;字符集由日志层固定。
fn identifier(value: &Value) -> Option<&str> {
    value.as_str().filter(|id| !id.is_empty())
}

/// 一个正计数:提交序号与 depth 的唯一形状。
fn count_field(value: &Value) -> Option<u64> {
    value.as_u64().filter(|count| *count >= 1)
}

#[cfg(test)]
mod tests {
    use super::{CURRENT_KEY, count_field, identifier};
    use serde_json::json;

    #[test]
    fn record_ids_are_non_empty_strings() {
        assert_eq!(identifier(&json!("n1")), Some("n1"));
        assert_eq!(identifier(&json!("")), None);
        assert_eq!(identifier(&json!(1)), None);
        assert_eq!(identifier(&json!(null)), None);
    }

    #[test]
    fn counts_are_positive_integers() {
        assert_eq!(count_field(&json!(1)), Some(1));
        assert_eq!(count_field(&json!(0)), None);
        assert_eq!(count_field(&json!(-1)), None);
        assert_eq!(count_field(&json!(1.5)), None);
        assert_eq!(count_field(&json!("1")), None);
    }

    #[test]
    fn record_prefixes_are_the_contract_keys() {
        assert_eq!(
            (
                super::NODE_PREFIX,
                super::BRANCH_PREFIX,
                super::POINT_PREFIX
            ),
            ("node:", "branch:", "point:")
        );
        assert_eq!(CURRENT_KEY, "current");
    }
}
