//! 冷重放校验:记录形状与跨记录关系。
//!
//! 校验分两段:先逐条校验 node/branch/point/current 的形状(必需字段齐全、无未知
//! 字段、id 与日志键一致),再校验它们彼此声称的关系(node 的 parent 存在且更旧、
//! branch 两端存在且分叉点在它自己的路径上、point 点名一个 node、current 点名一条
//! 活着的分支)。任何偏离都是 `corrupt-session`:完整日志里出现这种关系,说明写入
//! 方违反了自己的合同,读方不能靠当前 head 补齐。

use std::collections::BTreeMap;

use serde_json::{Map, Value};

use crate::errors::Result;

use super::branch::{Branch, Current, FROZEN_FIELD, POINT_KINDS, Point};
use super::index::{TimelineIndex, chain};
use super::node::Node;
use super::{
    BRANCH_PREFIX, CURRENT_KEY, NODE_PREFIX, POINT_PREFIX, corrupt, count_field, identifier,
};

const NODE_FIELDS: [&str; 4] = ["nodeId", "parent", "seq", "depth"];
const BRANCH_FIELDS: [&str; 4] = ["branchId", "head", "baseHead", "createdSeq"];
const POINT_FIELDS: [&str; 3] = ["pointId", "nodeId", "kind"];
const CURRENT_FIELDS: [&str; 2] = ["branchId", "head"];

/// 校验重放出的时间线记录,并据此派生分支索引。
///
/// 每条 node/branch/point/current 按写下的样子校验,跨记录关系在派生任何东西
/// 之前校验。一条时间线记录都没写过的 session 早于分支,索引为没有分支
/// (`current` 保持 None),不去虚构一条没人写过的分支。索引持它读到的那一批副本,
/// 之后追加的批次因此不改变这次重建。
pub(crate) fn checked_timeline(records: &BTreeMap<String, Value>) -> Result<TimelineIndex> {
    let mut index = TimelineIndex {
        nodes: BTreeMap::new(),
        branches: BTreeMap::new(),
        points: BTreeMap::new(),
        current: None,
    };
    for (key, value) in records {
        if let Some(suffix) = key.strip_prefix(NODE_PREFIX) {
            let node = checked_node(suffix, value)?;
            index.nodes.insert(node.node_id.clone(), node);
        } else if let Some(suffix) = key.strip_prefix(BRANCH_PREFIX) {
            let branch = checked_branch(suffix, value)?;
            index.branches.insert(branch.branch_id.clone(), branch);
        } else if let Some(suffix) = key.strip_prefix(POINT_PREFIX) {
            let point = checked_point(suffix, value)?;
            index.points.insert(point.point_id.clone(), point);
        } else if key == CURRENT_KEY {
            index.current = Some(checked_current(value)?);
        }
    }
    checked_relations(&index)?;
    Ok(index)
}

/// 重放校验:记录是对象、带齐必需字段,且没有未知字段。
fn exact_object<'a>(
    value: &'a Value,
    required: &[&str],
    optional: &[&str],
) -> Result<&'a Map<String, Value>> {
    let Some(object) = value.as_object() else {
        return Err(corrupt());
    };
    let complete = required.iter().all(|field| object.contains_key(*field));
    let known = object
        .keys()
        .all(|key| required.contains(&key.as_str()) || optional.contains(&key.as_str()));
    if !complete || !known {
        return Err(corrupt());
    }
    Ok(object)
}

/// 校验一条重放出的 node 记录;任何偏离都是损坏。
fn checked_node(suffix: &str, value: &Value) -> Result<Node> {
    let object = exact_object(value, &NODE_FIELDS, &[])?;
    let node_id = identifier(&object["nodeId"]).ok_or_else(corrupt)?;
    if node_id != suffix {
        return Err(corrupt());
    }
    let parent = match &object["parent"] {
        Value::Null => None,
        other => Some(identifier(other).ok_or_else(corrupt)?.to_owned()),
    };
    Ok(Node {
        node_id: node_id.to_owned(),
        parent,
        seq: count_field(&object["seq"]).ok_or_else(corrupt)?,
        depth: count_field(&object["depth"]).ok_or_else(corrupt)?,
    })
}

/// 校验一条重放出的 branch 记录;任何偏离都是损坏。
fn checked_branch(suffix: &str, value: &Value) -> Result<Branch> {
    let object = exact_object(value, &BRANCH_FIELDS, &[FROZEN_FIELD])?;
    let branch_id = identifier(&object["branchId"]).ok_or_else(corrupt)?;
    if branch_id != suffix {
        return Err(corrupt());
    }
    let frozen = match object.get(FROZEN_FIELD) {
        None => false,
        Some(Value::Bool(frozen)) => *frozen,
        Some(_) => return Err(corrupt()),
    };
    Ok(Branch {
        branch_id: branch_id.to_owned(),
        head: identifier(&object["head"]).ok_or_else(corrupt)?.to_owned(),
        base_head: identifier(&object["baseHead"])
            .ok_or_else(corrupt)?
            .to_owned(),
        created_seq: count_field(&object["createdSeq"]).ok_or_else(corrupt)?,
        frozen,
    })
}

/// 校验一条重放出的 point 记录;任何偏离都是损坏。
fn checked_point(suffix: &str, value: &Value) -> Result<Point> {
    let object = exact_object(value, &POINT_FIELDS, &[])?;
    let point_id = identifier(&object["pointId"]).ok_or_else(corrupt)?;
    if point_id != suffix {
        return Err(corrupt());
    }
    let kind = identifier(&object["kind"]).ok_or_else(corrupt)?;
    if !POINT_KINDS.contains(&kind) {
        return Err(corrupt());
    }
    Ok(Point {
        point_id: point_id.to_owned(),
        node_id: identifier(&object["nodeId"])
            .ok_or_else(corrupt)?
            .to_owned(),
        kind: kind.to_owned(),
    })
}

/// 校验一条重放出的 current 标记;任何偏离都是损坏。
fn checked_current(value: &Value) -> Result<Current> {
    let object = exact_object(value, &CURRENT_FIELDS, &[])?;
    Ok(Current {
        branch_id: identifier(&object["branchId"])
            .ok_or_else(corrupt)?
            .to_owned(),
        head: identifier(&object["head"]).ok_or_else(corrupt)?.to_owned(),
    })
}

/// 校验记录集声称的每一条关系:id 本身不能单独作证。
fn checked_relations(index: &TimelineIndex) -> Result<()> {
    for node in index.nodes.values() {
        checked_parent(index, node)?;
    }
    for branch in index.branches.values() {
        checked_base(index, branch)?;
    }
    for point in index.points.values() {
        if !index.nodes.contains_key(&point.node_id) {
            return Err(corrupt());
        }
    }
    checked_marker(index)
}

/// 一个 node 对它的 parent:根在 depth 1,子节点恰在下一层且更晚。
fn checked_parent(index: &TimelineIndex, node: &Node) -> Result<()> {
    let Some(parent_id) = &node.parent else {
        return if node.depth == 1 {
            Ok(())
        } else {
            Err(corrupt())
        };
    };
    let Some(parent) = index.nodes.get(parent_id) else {
        return Err(corrupt());
    };
    if parent.seq >= node.seq || parent.depth + 1 != node.depth {
        return Err(corrupt());
    }
    Ok(())
}

/// 一条 branch 对它的 node:两端存在、创建提交不早于基点,分叉点在自己的路径上。
///
/// `head` 与 `created_seq` 是两个不同维度的事实,**它们之间没有大小关系**,不要
/// 加回"创建提交必须不晚于 head"这类夹逼:从截点 A3 分叉的新分支 head 继承 A3
/// (seq 3),而创建它的那次提交是 seq 6,`created_seq > head.seq` 是合法且必然的
/// (根 timeline 合同「B 的 head 仍为 A3」)。该维度真正的不变量是
/// `created_seq >= base.seq`:创建提交不早于它所分叉的那个 node。
fn checked_base(index: &TimelineIndex, branch: &Branch) -> Result<()> {
    let Some(base) = index.nodes.get(&branch.base_head) else {
        return Err(corrupt());
    };
    if !index.nodes.contains_key(&branch.head) || base.seq > branch.created_seq {
        return Err(corrupt());
    }
    if !chain(index, &branch.head)?
        .iter()
        .any(|node_id| *node_id == branch.base_head)
    {
        return Err(corrupt());
    }
    Ok(())
}

/// current 必须点名一条活着、并且正停在它自己 head 上的分支。
///
/// 写过时间线记录却没有标记是损坏,不是"分支之前的 session":线性默认会把整份
/// 日志当成可见,于是悄悄给调用方看了一条没人选过的路径。
fn checked_marker(index: &TimelineIndex) -> Result<()> {
    let Some(current) = &index.current else {
        return if index.nodes.is_empty() && index.branches.is_empty() && index.points.is_empty() {
            Ok(())
        } else {
            Err(corrupt())
        };
    };
    let Some(branch) = index.branches.get(&current.branch_id) else {
        return Err(corrupt());
    };
    if branch.frozen || branch.head != current.head {
        return Err(corrupt());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::{Value, json};

    use super::checked_timeline;

    /// 设计里的 A1..A4 / B4 反例,按重放后的日志记录书写。
    ///
    /// A 沿 n1..n4 走(seq 1..4),B 在 n3 处 分叉(created at seq 5)并继续到
    /// n5(seq 6,即 "B4")。旁边的普通对话记录必须被时间线校验忽略。
    fn timeline_records() -> BTreeMap<String, Value> {
        let rows = [
            (
                "node:n1",
                json!({"nodeId": "n1", "parent": null, "seq": 1, "depth": 1}),
            ),
            (
                "node:n2",
                json!({"nodeId": "n2", "parent": "n1", "seq": 2, "depth": 2}),
            ),
            (
                "node:n3",
                json!({"nodeId": "n3", "parent": "n2", "seq": 3, "depth": 3}),
            ),
            (
                "node:n4",
                json!({"nodeId": "n4", "parent": "n3", "seq": 4, "depth": 4}),
            ),
            (
                "node:n5",
                json!({"nodeId": "n5", "parent": "n3", "seq": 6, "depth": 4}),
            ),
            (
                "branch:b1",
                json!({"branchId": "b1", "head": "n4", "baseHead": "n1", "createdSeq": 1, "frozen": true}),
            ),
            (
                "branch:b2",
                json!({"branchId": "b2", "head": "n5", "baseHead": "n3", "createdSeq": 5}),
            ),
            (
                "point:p1",
                json!({"pointId": "p1", "nodeId": "n1", "kind": "conversation-start"}),
            ),
            (
                "point:p2",
                json!({"pointId": "p2", "nodeId": "n3", "kind": "conversation-turn"}),
            ),
            ("current", json!({"branchId": "b2", "head": "n5"})),
            (
                "conversation:main",
                json!({"conversationId": "c1", "messageCount": 1}),
            ),
            (
                "message:c1:0",
                json!({"index": 0, "role": "system", "content": "prefix"}),
            ),
        ];
        rows.into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect()
    }

    /// 同一批记录,其中一个日志键被换成带新字段值的副本。
    fn changed(key: &str, fields: Value) -> BTreeMap<String, Value> {
        let mut records = timeline_records();
        let value = records[key].as_object().cloned().unwrap_or_default();
        let patch = fields.as_object().cloned().unwrap_or_default();
        records.insert(
            key.to_owned(),
            Value::Object(value.into_iter().chain(patch).collect()),
        );
        records
    }

    /// 同一批记录,其中一个日志键的某字段被删掉。
    fn dropped(key: &str, field: &str) -> BTreeMap<String, Value> {
        let mut records = timeline_records();
        if let Some(object) = records.get_mut(key).and_then(Value::as_object_mut) {
            object.remove(field);
        }
        records
    }

    /// 同一批记录,其中一个日志键消失。
    fn without(records: &BTreeMap<String, Value>, key: &str) -> BTreeMap<String, Value> {
        let mut records = records.clone();
        records.remove(key);
        records
    }

    /// 一个日志键被挪到另一个 id 下。
    fn renamed(key: &str, alias: &str) -> BTreeMap<String, Value> {
        let mut records = timeline_records();
        let value = records.remove(key).expect("the record exists");
        records.insert(alias.to_owned(), value);
        records
    }

    /// 一条单节点时间线,让根的关系单独成立。
    fn single_node(depth: u64) -> BTreeMap<String, Value> {
        single_node_at(1, depth)
    }

    /// 一条单节点时间线,根落在给定提交上:序号与深度可以各自单独成立。
    fn single_node_at(seq: u64, depth: u64) -> BTreeMap<String, Value> {
        [
            (
                "node:n1",
                json!({"nodeId": "n1", "parent": null, "seq": seq, "depth": depth}),
            ),
            (
                "branch:b1",
                json!({"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": seq}),
            ),
            ("current", json!({"branchId": "b1", "head": "n1"})),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
    }

    fn assert_corrupt(records: &BTreeMap<String, Value>, label: &str) {
        let error = checked_timeline(records).expect_err(label);
        assert_eq!(
            (error.code.as_str(), error.status),
            ("corrupt-session", 503),
            "{label}"
        );
    }

    fn assert_corrupt_records(records: &BTreeMap<String, Value>) {
        assert_corrupt(records, "records are damage");
    }

    fn assert_all_corrupt(cases: Vec<(&str, BTreeMap<String, Value>)>) {
        for (name, records) in cases {
            let error = checked_timeline(&records).expect_err(name);
            assert_eq!(
                (error.code.as_str(), error.status),
                ("corrupt-session", 503),
                "{name}"
            );
        }
    }

    #[test]
    fn valid_records_index_and_rebuild_equal() {
        let records = timeline_records();
        let first = checked_timeline(&records).unwrap();
        assert_eq!(first.nodes.len(), 5);
        assert_eq!(first.branches.len(), 2);
        assert_eq!(first.points.len(), 2);
        assert!(first.branches["b1"].frozen);
        assert!(!first.branches["b2"].frozen);
        // 重放顺序不改变结果,输入也不被改写。
        let reversed: BTreeMap<String, Value> = records
            .iter()
            .rev()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        assert_eq!(checked_timeline(&reversed).unwrap(), first);
        assert_eq!(checked_timeline(&timeline_records()).unwrap(), first);
        assert_eq!(records, timeline_records());
    }

    #[test]
    fn the_index_keeps_the_batch_it_read() {
        let mut records = timeline_records();
        let index = checked_timeline(&records).unwrap();
        records.insert(
            "node:n5".to_owned(),
            json!({"nodeId": "n5", "parent": "n3", "seq": 9, "depth": 4}),
        );
        assert_eq!(index.nodes["n5"].seq, 6);
    }

    #[test]
    fn non_timeline_records_are_ignored() {
        let index = checked_timeline(&timeline_records()).unwrap();
        assert_eq!(
            index.nodes.keys().cloned().collect::<Vec<_>>(),
            ["n1", "n2", "n3", "n4", "n5"]
        );
        assert_eq!(index.points["p2"].node_id, "n3");
        assert_eq!(
            index
                .current
                .as_ref()
                .map(|current| current.branch_id.as_str()),
            Some("b2")
        );
    }

    #[test]
    fn node_violations_are_corruption() {
        assert_all_corrupt(vec![
            ("key", renamed("node:n2", "node:zz")),
            ("missing", dropped("node:n2", "depth")),
            ("extra", changed("node:n2", json!({"branchId": "b1"}))),
            ("parent", changed("node:n2", json!({"parent": "zz"}))),
            ("old parent", changed("node:n2", json!({"seq": 1}))),
            ("depth", changed("node:n2", json!({"depth": 3}))),
            ("root depth", single_node(2)),
            ("seq", changed("node:n2", json!({"seq": 0}))),
            (
                "not object",
                timeline_records()
                    .into_iter()
                    .chain([("node:n2".to_owned(), json!([]))])
                    .collect(),
            ),
            ("parent type", changed("node:n1", json!({"parent": 1}))),
            ("empty id", changed("node:n2", json!({"nodeId": ""}))),
            ("fractional seq", changed("node:n2", json!({"seq": 1.5}))),
        ]);
    }

    #[test]
    fn an_off_path_node_still_has_to_name_a_live_older_parent() {
        // 孤立节点:不在任何 branch 的路径上,也没有子节点,所以只有逐条关系校验
        // 能看到它——路径走查看不见它。
        let mut records = timeline_records();
        records.insert(
            "node:n9".to_owned(),
            json!({"nodeId": "n9", "parent": "gone", "seq": 7, "depth": 2}),
        );
        assert_corrupt(&records, "孤立节点名了一个不存在的 parent");
        records.insert(
            "node:n9".to_owned(),
            json!({"nodeId": "n9", "parent": null, "seq": 7, "depth": 1}),
        );
        assert!(
            checked_timeline(&records).is_ok(),
            "parent 成立时孤立节点不破坏索引"
        );
    }

    #[test]
    fn a_parent_link_is_checked_even_when_the_path_is_reachable() {
        // 同一批记录,但 n1 的 parent 不在了:n1 出现在 b1 与 b2 的路径上,链会
        // 走到断点,所以这里出去的是损坏而不是一条被截短的路径。
        let mut records = timeline_records();
        records.insert(
            "node:n1".to_owned(),
            json!({"nodeId": "n1", "parent": "gone", "seq": 1, "depth": 1}),
        );
        assert_corrupt(&records, "路径上的断链");
    }

    #[test]
    fn a_root_sequence_and_depth_are_checked_separately() {
        assert!(checked_timeline(&single_node_at(1, 1)).is_ok());
        // 序号非正:root 关系与 branch.createdSeq 都按正计数判。
        assert_corrupt(&single_node_at(0, 1), "seq 0 的根");
        assert_corrupt(&single_node_at(1, 0), "depth 0 的根");
    }

    #[test]
    fn a_creation_commit_is_positive_and_numeric() {
        // base.seq == createdSeq == head.seq == 0 时两个夹逼条件都成立(0 <= 0 <= 0),
        // 只有"正计数"这一条能拒掉它。
        let mut records = single_node_at(1, 1);
        records.insert(
            "branch:b1".to_owned(),
            json!({"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 0}),
        );
        assert_corrupt(&records, "createdSeq 0");
        // 字符串形式的序号在夹逼范围内同样成立(1 <= 1 <= 1):形状校验要按数字拒它。
        records.insert(
            "branch:b1".to_owned(),
            json!({"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": "1"}),
        );
        assert_corrupt(&records, "createdSeq 是字符串");
        records.insert(
            "branch:b1".to_owned(),
            json!({"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 1.5}),
        );
        assert_corrupt(&records, "createdSeq 是小数");
    }

    #[test]
    fn a_node_off_every_path_is_still_shape_checked() {
        // 孤立节点既不在任何分支路径上、也没有子节点:它的字段形状只能靠逐条
        // 校验发现,关系校验看不到它。
        let mut records = timeline_records();
        records.insert(
            "node:n9".to_owned(),
            json!({"nodeId": "n9", "parent": null, "seq": 0, "depth": 1}),
        );
        assert_corrupt(&records, "孤立节点的 seq 非正");
        records.insert(
            "node:n9".to_owned(),
            json!({"nodeId": "n9", "parent": null, "seq": 7, "depth": 1}),
        );
        assert!(
            checked_timeline(&records).is_ok(),
            "形状成立时孤立节点不破坏索引"
        );
    }

    #[test]
    fn branch_violations_are_corruption() {
        assert_all_corrupt(vec![
            ("key", renamed("branch:b2", "branch:zz")),
            ("missing", dropped("branch:b2", "baseHead")),
            ("extra", changed("branch:b2", json!({"seed": "x"}))),
            ("head", changed("branch:b2", json!({"head": "zz"}))),
            ("base", changed("branch:b2", json!({"baseHead": "zz"}))),
            (
                "created early",
                changed("branch:b2", json!({"createdSeq": 2})),
            ),
            (
                "base off path",
                changed("branch:b2", json!({"baseHead": "n4"})),
            ),
            (
                "frozen type",
                changed("branch:b1", json!({"frozen": "yes"})),
            ),
            (
                "created zero",
                changed("branch:b2", json!({"createdSeq": 0})),
            ),
        ]);
    }

    /// 创建提交与 head 是两个维度:rewind 建的空分支 head 继承截点(seq 3),
    /// 创建提交却是之后那次(seq 7),`createdSeq > head.seq` 合法。反过来,创建
    /// 提交早于它所分叉的基点才是损坏——那会让 untilCommit 早于分支自己的起点。
    #[test]
    fn a_creation_commit_may_be_later_than_the_head_it_inherits() {
        let forked = changed("branch:b2", json!({"createdSeq": 7}));
        let index = checked_timeline(&forked).expect("继承截点的空分支是合法形状");
        assert_eq!(index.branches["b2"].created_seq, 7);
        assert!(!index.branches["b2"].frozen);
        assert_corrupt(
            &changed("branch:b2", json!({"createdSeq": 1})),
            "创建提交早于基点 n3(seq 3)",
        );
    }

    #[test]
    fn point_violations_are_corruption() {
        assert_all_corrupt(vec![
            ("key", renamed("point:p2", "point:zz")),
            ("node", changed("point:p2", json!({"nodeId": "zz"}))),
            ("kind", changed("point:p2", json!({"kind": "any"}))),
            ("missing", dropped("point:p2", "kind")),
            ("extra", changed("point:p2", json!({"seq": 3}))),
        ]);
    }

    #[test]
    fn current_marker_violations_are_corruption() {
        assert_all_corrupt(vec![
            ("branch", changed("current", json!({"branchId": "zz"}))),
            ("head", changed("current", json!({"head": "n4"}))),
            (
                "frozen",
                changed("current", json!({"branchId": "b1", "head": "n4"})),
            ),
            ("missing field", dropped("current", "head")),
            (
                "only current",
                [(
                    "current".to_owned(),
                    json!({"branchId": "b1", "head": "n1"}),
                )]
                .into_iter()
                .collect(),
            ),
            ("empty id", changed("current", json!({"head": ""}))),
        ]);
    }

    #[test]
    fn a_written_timeline_without_a_current_marker_is_corruption() {
        assert_corrupt_records(&without(&timeline_records(), "current"));
        assert_corrupt_records(&without(&single_node(1), "current"));
    }

    #[test]
    fn a_timeline_that_wrote_nothing_indexes_no_branch() {
        let index = checked_timeline(&BTreeMap::new()).unwrap();
        assert!(index.nodes.is_empty() && index.branches.is_empty() && index.points.is_empty());
        assert!(index.current.is_none(), "不虚构 main");
        // 只有非时间线记录也是同一个意思:分支之前的 session。
        let linear: BTreeMap<String, Value> = [
            (
                "conversation:main".to_owned(),
                json!({"conversationId": "c1", "messageCount": 1}),
            ),
            (
                "message:c1:0".to_owned(),
                json!({"index": 0, "role": "system", "content": "prefix"}),
            ),
        ]
        .into_iter()
        .collect();
        assert!(checked_timeline(&linear).unwrap().current.is_none());
    }

    #[test]
    fn a_damaged_record_reports_corrupt_session() {
        assert_corrupt_records(
            &timeline_records()
                .into_iter()
                .chain([("node:n1".to_owned(), Value::Null)])
                .collect(),
        );
    }
}
