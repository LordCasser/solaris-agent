//! 节点:时间线上一个已提交的落点,出生即固定。
//!
//! node 的 `parent` 链就是路径,所以一条分支不需要复制历史。深度跟着 parent 走,
//! 提交序号恒大于 parent 的:这两条同时成立时链不可能成环。

use serde_json::{Value, json};

use crate::errors::Result;

use super::invalid_change;

/// 时间线上一个已提交的落点;出生固定,从不重新追加。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Node {
    pub node_id: String,
    /// 本 node 提交在其之后的那个 node;root 没有。
    pub parent: Option<String>,
    /// 产生本 node 的提交序号;恒大于 parent 的。
    pub seq: u64,
    /// root 为 1,否则 `parent.depth + 1`,因此链不可能成环。
    pub depth: u64,
}

/// 一条在提交 `seq` 上出生的 node;depth 跟着 parent 走。
///
/// 根不带 parent 且位于 depth 1,因此 parent 的序号恒小于子节点的,链不可能成环。
pub(crate) fn new_node(node_id: &str, parent: Option<&Node>, seq: u64) -> Result<Node> {
    let Some(parent) = parent else {
        if seq < 1 {
            return Err(invalid_change());
        }
        return Ok(Node {
            node_id: node_id.to_owned(),
            parent: None,
            seq,
            depth: 1,
        });
    };
    if parent.seq >= seq {
        return Err(invalid_change());
    }
    Ok(Node {
        node_id: node_id.to_owned(),
        parent: Some(parent.node_id.clone()),
        seq,
        depth: parent.depth + 1,
    })
}

/// 一条 node 要追加进日志的那份记录。
pub(crate) fn node_record(node: &Node) -> Value {
    json!({"nodeId": node.node_id, "parent": node.parent, "seq": node.seq, "depth": node.depth})
}

#[cfg(test)]
mod tests {
    use super::{new_node, node_record};
    use crate::errors::Error;

    fn code(error: Error) -> String {
        error.code
    }

    #[test]
    fn a_root_sits_at_depth_one() {
        let root = new_node("n1", None, 1).unwrap();
        assert_eq!((root.parent.as_deref(), root.seq, root.depth), (None, 1, 1));
        assert_eq!(
            node_record(&root),
            serde_json::json!({"nodeId": "n1", "parent": null, "seq": 1, "depth": 1})
        );
    }

    #[test]
    fn a_child_takes_the_next_depth() {
        let root = new_node("n1", None, 1).unwrap();
        let child = new_node("n2", Some(&root), 2).unwrap();
        assert_eq!((child.parent.as_deref(), child.depth), (Some("n1"), 2));
        assert_eq!(node_record(&child)["parent"], "n1");
    }

    #[test]
    fn a_parent_must_be_strictly_older() {
        let root = new_node("n1", None, 3).unwrap();
        for seq in [1, 2, 3] {
            assert_eq!(
                code(new_node("n2", Some(&root), seq).unwrap_err()),
                "invalid-change",
                "seq {seq}"
            );
        }
        assert!(new_node("n2", Some(&root), 4).is_ok());
    }

    #[test]
    fn a_sequence_must_be_positive() {
        assert_eq!(code(new_node("n1", None, 0).unwrap_err()), "invalid-change");
        assert!(new_node("n1", None, 1).is_ok());
    }

    #[test]
    fn a_record_never_carries_a_parent_it_does_not_have() {
        let root = new_node("n1", None, 1).unwrap();
        assert!(node_record(&root)["parent"].is_null());
    }
}
