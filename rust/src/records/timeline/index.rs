//! 派生索引:祖先链与一次读取能看见的历史。
//!
//! 索引只由记录派生,不持第二份历史。`chain` 走 `parent` 链接得到根在前的路径;
//! `visible` 把一条分支与可选 head 解析成那次读取能看见的提交集合。归属判据是
//! seq 集合,窗口上下界只是粗界——见 [`visible`] 的反例。

use std::collections::{BTreeMap, BTreeSet};

use crate::errors::Result;

use super::branch::{Branch, Current, Point};
use super::corrupt;
use super::node::Node;

/// 从重放记录派生出的时间线;没写过时间线记录的 session 没有分支。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TimelineIndex {
    pub nodes: BTreeMap<String, Node>,
    pub branches: BTreeMap<String, Branch>,
    pub points: BTreeMap<String, Point>,
    pub current: Option<Current>,
}

/// 一次读取能看见的历史:某个 head 的祖先链,以及它覆盖的提交集合。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VisibleRange {
    /// 只有线性默认是 None:不存在可用来过滤的 branch 记录。
    pub branch_id: Option<String>,
    pub head: Option<String>,
    /// 根在前、目标在后的祖先链。
    pub nodes: Vec<String>,
    /// 权威归属:祖先链各 node 的 seq 集合;None 表示不按 seq 过滤。
    pub seqs: Option<BTreeSet<u64>>,
    /// `seqs` 的粗下界;不足以单独判定可见性。
    pub base_seq: Option<u64>,
    /// `seqs` 的粗上界;不足以单独判定可见性。
    pub until_seq: Option<u64>,
}

impl VisibleRange {
    /// 无分支 session 的线性默认。
    ///
    /// 每个字段都缺席而不是填一个替身:没有 branch id 可点名、没有链可走、没有
    /// seq 集合可过滤,读方因此取整份日志。这里填粗界会诱使调用方把
    /// `[baseSeq, untilSeq]` 当成真的区间,而线性默认的前提恰恰是没有任何提交
    /// 被排除。
    fn linear() -> Self {
        Self {
            branch_id: None,
            head: None,
            nodes: Vec::new(),
            seqs: None,
            base_seq: None,
            until_seq: None,
        }
    }
}

/// 以某个 head 结尾、根在前的 node 链;断掉的链接就是损坏。
///
/// 路径按 `parent` 链接走出来,不信任任何存储的链:长度上界把(校验过的记录
/// 不可能形成的)环变成报告的损坏,而不是无尽的走。
pub(crate) fn chain(index: &TimelineIndex, head: &str) -> Result<Vec<String>> {
    let mut path = Vec::new();
    let mut cursor = Some(head.to_owned());
    while let Some(node_id) = cursor {
        let Some(node) = index.nodes.get(&node_id) else {
            return Err(corrupt());
        };
        if path.len() > index.nodes.len() {
            return Err(corrupt());
        }
        cursor = node.parent.clone();
        path.push(node_id);
    }
    path.reverse();
    Ok(path)
}

/// 把一条分支与一个可选 head 解析成它能看见的历史。
///
/// **归属是返回链上各 node 的提交 seq 集合**:一条记录可见,当且仅当它所属提交
/// 批次的 seq 在 `seqs` 里。`base_seq`/`until_seq` 只是把这个集合夹起来,连续窗口
/// 永远不是充分判据。在 A3 处从 A1..A4 分叉再沿 B 继续,得到 B 的 seq 集合
/// `{1, 2, 3, 6}`,而它的窗口是 `[1, 6]`:窗口会把 A4(seq 4)包进来,集合把它
/// 排除,而排除它正是 spec 的要求("A4 不进入 B 的模型上下文或业务进度")。因此
/// 任何按历史过滤的读路径都必须判定 `seqs`,而不是窗口上下界。
///
/// 没写过 branch 记录的 session 保持线性默认:`branch_id`/`head`/`seqs` 都是
/// None 且什么都不过滤,这是分支之前的 session 的意思——不虚构 `main`。未知
/// 分支,或不在该分支自己路径上的 head,返回 `Ok(None)`,让读层报自己的公开
/// 错误,而不是把它当损坏。
pub(crate) fn visible(
    index: &TimelineIndex,
    branch: Option<&str>,
    head: Option<&str>,
) -> Result<Option<VisibleRange>> {
    let chosen = match branch {
        Some(branch_id) => Some(branch_id.to_owned()),
        None => index
            .current
            .as_ref()
            .map(|current| current.branch_id.clone()),
    };
    let Some(branch_id) = chosen else {
        return Ok(Some(VisibleRange::linear()));
    };
    let Some(record) = index.branches.get(&branch_id) else {
        return Ok(None);
    };
    let path = chain(index, &record.head)?;
    let target = head.unwrap_or(&record.head);
    let Some(end) = path.iter().position(|node_id| node_id == target) else {
        return Ok(None);
    };
    let nodes = path[..=end].to_vec();
    let mut seqs = BTreeSet::new();
    for node_id in &nodes {
        seqs.insert(seq_of(index, node_id)?);
    }
    Ok(Some(VisibleRange {
        branch_id: Some(branch_id),
        head: Some(target.to_owned()),
        base_seq: Some(seq_of(index, &nodes[0])?),
        until_seq: Some(seq_of(index, target)?),
        nodes,
        seqs: Some(seqs),
    }))
}

/// 一个已存在 node 的提交序号;缺了这个 node 就是损坏。
fn seq_of(index: &TimelineIndex, node_id: &str) -> Result<u64> {
    index
        .nodes
        .get(node_id)
        .map(|node| node.seq)
        .ok_or_else(corrupt)
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use serde_json::{Value, json};

    use super::{TimelineIndex, chain, visible};
    use crate::errors::Error;
    use crate::records::timeline::checked_timeline;

    /// 设计里的 A1..A4 / B4 反例。
    ///
    /// A 沿 n1..n4 走(seq 1..4),B 在 n3 处分叉(created at seq 5)并继续到 n5
    /// (seq 6,即 "B4")。
    fn timeline_records() -> BTreeMap<String, Value> {
        [
            ("node:n1", json!({"nodeId": "n1", "parent": null, "seq": 1, "depth": 1})),
            ("node:n2", json!({"nodeId": "n2", "parent": "n1", "seq": 2, "depth": 2})),
            ("node:n3", json!({"nodeId": "n3", "parent": "n2", "seq": 3, "depth": 3})),
            ("node:n4", json!({"nodeId": "n4", "parent": "n3", "seq": 4, "depth": 4})),
            ("node:n5", json!({"nodeId": "n5", "parent": "n3", "seq": 6, "depth": 4})),
            ("branch:b1", json!({"branchId": "b1", "head": "n4", "baseHead": "n1", "createdSeq": 1, "frozen": true})),
            ("branch:b2", json!({"branchId": "b2", "head": "n5", "baseHead": "n3", "createdSeq": 5})),
            ("point:p1", json!({"pointId": "p1", "nodeId": "n1", "kind": "conversation-start"})),
            ("point:p2", json!({"pointId": "p2", "nodeId": "n3", "kind": "conversation-turn"})),
            ("current", json!({"branchId": "b2", "head": "n5"})),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
    }

    fn replayed() -> TimelineIndex {
        checked_timeline(&timeline_records()).unwrap()
    }

    #[test]
    fn the_ancestor_chain_runs_root_first_and_ends_at_the_head() {
        let index = replayed();
        assert_eq!(chain(&index, "n4").unwrap(), ["n1", "n2", "n3", "n4"]);
        assert_eq!(chain(&index, "n5").unwrap(), ["n1", "n2", "n3", "n5"]);
        assert_eq!(chain(&index, "n1").unwrap(), ["n1"]);
        let error = chain(&index, "nope").unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.status),
            ("corrupt-session", 503)
        );
    }

    #[test]
    fn a_dangling_link_in_a_hand_built_index_is_damage() {
        // 环:校验过的记录不可能形成它,链必须报损坏而不是无尽的走。
        let mut index = replayed();
        index.nodes.get_mut("n2").unwrap().parent = Some("n1".to_owned());
        index.nodes.get_mut("n1").unwrap().parent = Some("n2".to_owned());
        let error = chain(&index, "n1").unwrap_err();
        assert_eq!(error.code, "corrupt-session");
        // 缺节点同样。
        let mut index = replayed();
        index.nodes.get_mut("n3").unwrap().parent = Some("gone".to_owned());
        assert_eq!(chain(&index, "n5").unwrap_err().code, "corrupt-session");
    }

    #[test]
    fn the_visible_range_is_the_branch_path_and_its_seq_set() {
        let index = replayed();
        let range = visible(&index, None, None)
            .unwrap()
            .expect("the current branch resolves");
        assert_eq!(range.branch_id.as_deref(), Some("b2"));
        assert_eq!(range.head.as_deref(), Some("n5"));
        assert_eq!(range.nodes, ["n1", "n2", "n3", "n5"]);
        assert_eq!(range.seqs.clone().unwrap(), BTreeSet::from([1, 2, 3, 6]));
        assert_eq!((range.base_seq, range.until_seq), (Some(1), Some(6)));
    }

    #[test]
    fn a4_stays_out_of_because_the_seq_set_excludes_it() {
        let index = replayed();
        let range = visible(&index, Some("b2"), None).unwrap().unwrap();
        let (base_seq, until_seq, seqs) = (
            range.base_seq.unwrap(),
            range.until_seq.unwrap(),
            range.seqs.unwrap(),
        );
        let a4 = index.nodes["n4"].seq;
        // 连续窗口 [1, 6] 会把 A4(seq 4)包进来——这就是不能只看窗口的理由。
        assert!(a4 >= base_seq && a4 <= until_seq, "窗口会错含 A4");
        assert!(!seqs.contains(&a4), "seq 集合排除 A4");
        assert_eq!(
            chain(&index, "n5").unwrap(),
            ["n1", "n2", "n3", "n5"],
            "B 的链不含 n4"
        );
        assert!(seqs.contains(&index.nodes["n5"].seq), "B4(seq 6)可见");
    }

    #[test]
    fn the_frozen_branch_still_reads_its_own_commits() {
        let index = replayed();
        let frozen = visible(&index, Some("b1"), None).unwrap().unwrap();
        assert_eq!(frozen.nodes, ["n1", "n2", "n3", "n4"]);
        assert_eq!(frozen.until_seq, Some(4));
        let seqs = frozen.seqs.unwrap();
        assert!(seqs.contains(&4) && !seqs.contains(&6));
    }

    #[test]
    fn an_explicit_head_stays_on_its_own_branch_path() {
        let index = replayed();
        let prefix = visible(&index, Some("b2"), Some("n3")).unwrap().unwrap();
        assert_eq!(prefix.nodes, ["n1", "n2", "n3"]);
        assert_eq!(prefix.head.as_deref(), Some("n3"));
        assert_eq!(prefix.until_seq, Some(3));
        assert_eq!(prefix.seqs.unwrap(), BTreeSet::from([1, 2, 3]));
        assert!(visible(&index, Some("b2"), Some("n4")).unwrap().is_none());
        assert!(visible(&index, Some("b1"), Some("n5")).unwrap().is_none());
    }

    #[test]
    fn an_unknown_branch_or_head_does_not_resolve() {
        let index = replayed();
        assert!(visible(&index, Some("nope"), None).unwrap().is_none());
        assert!(visible(&index, Some("b2"), Some("nope")).unwrap().is_none());
    }

    #[test]
    fn a_linear_session_keeps_every_commit_visible_without_inventing_main() {
        let linear = checked_timeline(&BTreeMap::new()).unwrap();
        let range = visible(&linear, None, None).unwrap().unwrap();
        assert_eq!(
            (
                range.branch_id,
                range.head,
                range.nodes,
                range.seqs,
                range.base_seq,
                range.until_seq
            ),
            (None, None, Vec::new(), None, None, None)
        );
        // 线性 session 没有 `main` 可点名:整份日志可见,不是一个叫 main 的分支。
        assert!(visible(&linear, Some("main"), None).unwrap().is_none());
    }

    #[test]
    fn each_read_gets_a_fresh_range() {
        let index = replayed();
        let mut first = visible(&index, None, None).unwrap().unwrap();
        first.nodes.clear();
        first.seqs.as_mut().unwrap().insert(4);
        let second = visible(&index, None, None).unwrap().unwrap();
        assert_eq!(second.nodes.len(), 4);
        assert!(!second.seqs.unwrap().contains(&4));
        assert_eq!(Error::new("corrupt-session", 503).code, "corrupt-session");
    }
}
