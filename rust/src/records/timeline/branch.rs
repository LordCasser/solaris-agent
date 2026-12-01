//! 分支、安全分叉点与 current 标记。
//!
//! 一条 branch 只是"head 加它分叉自的那个 node":祖先链由 node 链表达,不在这里
//! 复制。冻结是 rewind 不可逆的来源——旧路径继续可读,但 `with_head` 再也移不动
//! 它。

use serde_json::{Value, json};

use crate::errors::Result;

use super::invalid_change;

/// 可安全分叉点类型（统一 Conversation 边界）。
pub(crate) const POINT_KINDS: [&str; 2] = ["conversation-start", "conversation-turn"];

/// 日志里 `frozen` 字段的名字;它只在冻结时出现。
pub(crate) const FROZEN_FIELD: &str = "frozen";

/// 一条分支:它的 head、它分叉自的那个 node,以及创建它的提交。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Branch {
    pub branch_id: String,
    pub head: String,
    pub base_head: String,
    pub created_seq: u64,
    /// 冻结的分支保持可读,但不接受任何 revision。
    pub frozen: bool,
}

/// 一个被标记为安全分叉边界的 node。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Point {
    pub point_id: String,
    pub node_id: String,
    pub kind: String,
}

/// 当前选中的分支;重新追加这条记录就是那次原子切换。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Current {
    pub branch_id: String,
    pub head: String,
}

/// 一条 branch:它的 head node 与它分叉自的那个 node。
///
/// 两个 node id 是否存在、分叉点是否在这条分支自己的路径上,由
/// [`super::checked_timeline`] 校验——只有那里能看到其余记录;构造器只守自己的
/// 字段。
pub(crate) fn new_branch(
    branch_id: &str,
    head: &str,
    base_head: &str,
    created_seq: u64,
) -> Result<Branch> {
    if created_seq < 1 {
        return Err(invalid_change());
    }
    Ok(Branch {
        branch_id: branch_id.to_owned(),
        head: head.to_owned(),
        base_head: base_head.to_owned(),
        created_seq,
        frozen: false,
    })
}

/// 一次移动分支 head 的 revision;冻结的分支不接受任何一条。
///
/// 冻结正是 rewind 不可逆的来源:旧路径继续可读,但之后的 `with_head` 再也移
/// 不动它,想沿它继续就得建新分支。head id 本身在重放时对 node 记录校验。
pub(crate) fn with_head(branch: &Branch, head: &str) -> Result<Branch> {
    if branch.frozen {
        return Err(invalid_change());
    }
    Ok(Branch {
        head: head.to_owned(),
        ..branch.clone()
    })
}

/// 一次让分支只读的 revision;它的 node 继续可读。
pub(crate) fn freeze(branch: &Branch) -> Branch {
    Branch {
        frozen: true,
        ..branch.clone()
    }
}

/// 一条把一个 node 标记为安全分叉边界的 point。
pub(crate) fn new_point(point_id: &str, node_id: &str, kind: &str) -> Result<Point> {
    if !POINT_KINDS.contains(&kind) {
        return Err(invalid_change());
    }
    Ok(Point {
        point_id: point_id.to_owned(),
        node_id: node_id.to_owned(),
        kind: kind.to_owned(),
    })
}

/// 当前选中的分支标记;写下它就是那次原子切换。
pub(crate) fn new_current(branch_id: &str, head: &str) -> Current {
    Current {
        branch_id: branch_id.to_owned(),
        head: head.to_owned(),
    }
}

/// 一条 branch 要追加进日志的那份记录;`frozen` 只在为真时出现。
pub(crate) fn branch_record(branch: &Branch) -> Value {
    let mut record = json!({
        "branchId": branch.branch_id,
        "head": branch.head,
        "baseHead": branch.base_head,
        "createdSeq": branch.created_seq,
    });
    if branch.frozen {
        record[FROZEN_FIELD] = json!(true);
    }
    record
}

/// 一条 point 要追加进日志的那份记录。
pub(crate) fn point_record(point: &Point) -> Value {
    json!({"pointId": point.point_id, "nodeId": point.node_id, "kind": point.kind})
}

/// 一个 current 标记要追加进日志的那份记录。
pub(crate) fn current_record(current: &Current) -> Value {
    json!({"branchId": current.branch_id, "head": current.head})
}

#[cfg(test)]
mod tests {
    use super::{
        FROZEN_FIELD, POINT_KINDS, branch_record, current_record, freeze, new_branch, new_current,
        new_point, point_record, with_head,
    };
    use crate::errors::Error;

    fn code(error: Error) -> String {
        error.code
    }

    #[test]
    fn a_branch_carries_its_head_its_fork_and_the_creating_commit() {
        let branch = new_branch("b1", "n1", "n1", 1).unwrap();
        assert_eq!(
            branch_record(&branch),
            serde_json::json!({"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 1})
        );
        assert_eq!(
            branch_record(&branch).get(FROZEN_FIELD),
            None,
            "未冻结的分支不带该字段"
        );
        assert_eq!(
            code(new_branch("b1", "n1", "n1", 0).unwrap_err()),
            "invalid-change"
        );
    }

    #[test]
    fn a_frozen_branch_takes_no_revision_and_keeps_its_head() {
        let branch = new_branch("b1", "n1", "n1", 1).unwrap();
        let frozen = freeze(&branch);
        assert!(frozen.frozen);
        assert!(!branch.frozen, "冻结返回新值,原记录不动");
        assert_eq!(branch_record(&frozen)[FROZEN_FIELD], true);
        assert_eq!(
            code(with_head(&frozen, "n2").unwrap_err()),
            "invalid-change"
        );
        assert_eq!(frozen.head, "n1");
        assert_eq!(with_head(&branch, "n2").unwrap().head, "n2");
    }

    #[test]
    fn a_point_rejects_an_unknown_kind() {
        assert_eq!(
            point_record(&new_point("p1", "n1", "conversation-start").unwrap()),
            serde_json::json!({"pointId": "p1", "nodeId": "n1", "kind": "conversation-start"})
        );
        assert_eq!(
            code(new_point("p1", "n1", "unknown-kind").unwrap_err()),
            "invalid-change"
        );
        assert_eq!(POINT_KINDS.len(), 2);
    }

    #[test]
    fn the_current_marker_names_one_branch_and_its_head() {
        assert_eq!(
            current_record(&new_current("b1", "n2")),
            serde_json::json!({"branchId": "b1", "head": "n2"})
        );
    }
}
