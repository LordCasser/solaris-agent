//! 分支、四类安全分叉点与 current 标记。
//!
//! 一条 branch 只是"head 加它分叉自的那个 node":祖先链由 node 链表达,不在这里
//! 复制。冻结是 rewind 不可逆的来源——旧路径继续可读,但 `with_head` 再也移不动
//! 它。point 的四类 kind 由 [`point_kind`] 从 channel 与位置派生,调用方不必自己
//! 拼词汇。

use serde_json::{Value, json};

use crate::errors::Result;

use super::invalid_change;

/// 四类可安全分叉点:按 channel 与位置命名。
pub(crate) const POINT_KINDS: [&str; 4] = [
    "interactive-start",
    "interactive-turn",
    "workflow-start",
    "workflow-checkpoint",
];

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

/// 一次 node 提交携带的 kind:channel 的起点,或之后的某个边界。
///
/// 在这里派生 kind,四类词汇就只有一处出处:rewind 侧写 point,调用方不必再
/// 自己拼 `interactive-turn`。generation 与 loop 没有四类 kind,因此这里对它们
/// 报错,句柄层据此把"该 kind 不支持分叉"表达成 `unsupported-capability`。
pub(crate) fn point_kind(channel: &str, first: bool) -> Result<&'static str> {
    match (channel, first) {
        ("interactive", true) => Ok(POINT_KINDS[0]),
        ("interactive", false) => Ok(POINT_KINDS[1]),
        ("workflow", true) => Ok(POINT_KINDS[2]),
        ("workflow", false) => Ok(POINT_KINDS[3]),
        _ => Err(invalid_change()),
    }
}

/// 一次提交之后仍开着的工作事实:安全点的排除条件。
///
/// 逐项对应 design-f9 二节给 safePoints 的五个条件与 spec 的忙时词表(在途模型
/// 与工具调用、排队输入、待执行输入、父级回调、待提交辅助工作、活动 loop 调度),
/// 再加"关闭已开始"——关闭不是业务收尾,收尾期间不产生新的可分叉边界。
///
/// 这一层只接计数、不读 session:计数由句柄层在同一份快照上取好后传入(与
/// Python `safe_point` 的入参形态一致)。Python 那个 `settled` 标记在这里展开成
/// `unsettled_inputs`/`queued_inputs` 两项,因为读路径看到的是当前已提交状态而不是
/// 某一批的收尾标记;`open_children` 同时覆盖"父级回调尚未采用"那一档。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct OpenWork {
    /// 未配对的调用:模型 attempt 仍 `pending`,或工具 call 仍 `running`。
    pub unpaired_calls: u64,
    /// 排队中的输入:尚未被提升的 followUp。
    pub queued_inputs: u64,
    /// 已接纳未终结的输入:含 `blocked` 检查点——它不等于业务收尾。
    pub unsettled_inputs: u64,
    /// 未收尾的委派 child(及尚未采用其结果的父级回调)。
    pub open_children: u64,
    /// 待提交的辅助工作:已接纳未消费的收件箱消息等。
    pub pending_auxiliary: u64,
    /// 仍持有调度的 loop 轮次。
    pub scheduled_rounds: u64,
    /// 关闭已开始。
    pub closing: bool,
}

impl OpenWork {
    /// 这批事实里是否还留着未闭合的工作。
    pub(crate) fn has_open_work(&self) -> bool {
        self.unpaired_calls != 0
            || self.queued_inputs != 0
            || self.unsettled_inputs != 0
            || self.open_children != 0
            || self.pending_auxiliary != 0
            || self.scheduled_rounds != 0
            || self.closing
    }
}

/// 一个 node 的安全点:它的提交没有留下未闭合事实时给出 point 记录,否则 `None`。
///
/// 纯判定:不读 session、不写日志、不改入参,重复同样的输入给出相等的 point。
/// `None` 意味着调用方什么都不 Persist——一个仍被在途工作占住的落点不是分叉边界,
/// blocked 或连接关闭也不是。point 的 kind 不在这里判:它由 [`point_kind`] 从
/// channel 与位置派生,四类之外的 channel 在那里就被拒。
pub(crate) fn safe_point(
    point_id: &str,
    node_id: &str,
    kind: &str,
    open: &OpenWork,
) -> Option<Point> {
    if open.has_open_work() {
        return None;
    }
    new_point(point_id, node_id, kind).ok()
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
        FROZEN_FIELD, OpenWork, POINT_KINDS, Point, branch_record, current_record, freeze,
        new_branch, new_current, new_point, point_kind, point_record, safe_point, with_head,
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
    fn point_kinds_come_from_the_channel_and_the_position() {
        assert_eq!(
            point_kind("interactive", true).unwrap(),
            "interactive-start"
        );
        assert_eq!(
            point_kind("interactive", false).unwrap(),
            "interactive-turn"
        );
        assert_eq!(point_kind("workflow", true).unwrap(), "workflow-start");
        assert_eq!(
            point_kind("workflow", false).unwrap(),
            "workflow-checkpoint"
        );
        for channel in ["loop", "generation", ""] {
            assert_eq!(
                code(point_kind(channel, true).unwrap_err()),
                "invalid-change",
                "{channel}"
            );
        }
    }

    #[test]
    fn a_point_rejects_an_unknown_kind() {
        assert_eq!(
            point_record(&new_point("p1", "n1", "workflow-start").unwrap()),
            serde_json::json!({"pointId": "p1", "nodeId": "n1", "kind": "workflow-start"})
        );
        assert_eq!(
            code(new_point("p1", "n1", "generation-start").unwrap_err()),
            "invalid-change"
        );
        assert_eq!(POINT_KINDS.len(), 4);
    }

    #[test]
    fn the_current_marker_names_one_branch_and_its_head() {
        assert_eq!(
            current_record(&new_current("b1", "n2")),
            serde_json::json!({"branchId": "b1", "head": "n2"})
        );
    }

    /// 全空的工作事实给出 point;七类来源各自单列一项时都不给。
    ///
    /// 判定的入参是调用方传来的计数,所以这里不需要 session:同样的输入永远给同样的
    /// 输出,重复调用不改变任何东西。
    #[test]
    fn a_closed_commit_yields_the_point_and_any_open_work_yields_none() {
        let closed = safe_point("p1", "n1", "interactive-turn", &OpenWork::default());
        assert_eq!(
            closed,
            Some(Point {
                point_id: "p1".into(),
                node_id: "n1".into(),
                kind: "interactive-turn".into()
            })
        );
        assert_eq!(
            point_record(&closed.unwrap()),
            serde_json::json!({"pointId": "p1", "nodeId": "n1", "kind": "interactive-turn"})
        );

        let sources: [(&str, OpenWork); 7] = [
            (
                "unpaired calls",
                OpenWork {
                    unpaired_calls: 1,
                    ..OpenWork::default()
                },
            ),
            (
                "queued inputs",
                OpenWork {
                    queued_inputs: 1,
                    ..OpenWork::default()
                },
            ),
            (
                "unsettled inputs",
                OpenWork {
                    unsettled_inputs: 1,
                    ..OpenWork::default()
                },
            ),
            (
                "open children",
                OpenWork {
                    open_children: 1,
                    ..OpenWork::default()
                },
            ),
            (
                "pending auxiliary work",
                OpenWork {
                    pending_auxiliary: 1,
                    ..OpenWork::default()
                },
            ),
            (
                "scheduled rounds",
                OpenWork {
                    scheduled_rounds: 1,
                    ..OpenWork::default()
                },
            ),
            (
                "closing",
                OpenWork {
                    closing: true,
                    ..OpenWork::default()
                },
            ),
        ];
        for (name, open) in &sources {
            assert_eq!(
                safe_point("p1", "n1", "interactive-turn", open),
                None,
                "{name}"
            );
        }
        assert_eq!(sources.len(), 7);
    }

    /// 零计数不是"没有这一类工作"的反面而是同一件事:大于零才排除,零不排除。
    #[test]
    fn only_non_zero_counts_exclude_the_point() {
        let mut open = OpenWork::default();
        open.unpaired_calls = 3;
        assert!(open.has_open_work());
        assert!(safe_point("p1", "n1", "interactive-start", &open).is_none());
        open = OpenWork::default();
        open.queued_inputs = 3;
        assert!(safe_point("p1", "n1", "interactive-start", &open).is_none());
        open = OpenWork::default();
        open.open_children = 3;
        assert!(safe_point("p1", "n1", "interactive-start", &open).is_none());
        assert!(!OpenWork::default().has_open_work());
    }

    /// 四类之外的 kind 不给 point:kind 词汇只有一处出处。
    #[test]
    fn a_kind_outside_the_vocabulary_yields_no_point() {
        assert!(safe_point("p1", "n1", "generation-start", &OpenWork::default()).is_none());
        assert!(safe_point("p1", "n1", "loop-checkpoint", &OpenWork::default()).is_none());
        for channel in ["interactive", "workflow"] {
            for first in [true, false] {
                let kind = point_kind(channel, first).unwrap();
                assert!(
                    safe_point("p1", "n1", kind, &OpenWork::default()).is_some(),
                    "{channel}/{first}"
                );
            }
        }
    }
}
