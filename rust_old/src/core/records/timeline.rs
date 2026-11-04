//! Rebuildable immutable sequence indexes. Leaves share original journal values.
//! Branch membership helpers answer whether a record set is on the current branch.
use crate::Result;
use crate::core::storage::journal::Records;
use crate::util::{record, text};
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc};

pub(crate) fn branched(records: &Records) -> bool {
    records
        .get("init")
        .is_some_and(|i| ["interactive", "workflow"].contains(&text(&i["kind"])))
}
pub(crate) fn current_branch(records: &Records) -> Value {
    records
        .get("timeline-current")
        .cloned()
        .unwrap_or(Value::Null)
}
pub(crate) fn on_current(records: &Records, input: &Value) -> bool {
    !branched(records) || input["branchId"] == records["timeline-current"]["branchId"]
}
pub(crate) fn reachable(records: &Records, head: &str, seq: u64) -> bool {
    records.path(head).is_some_and(|p| p.contains_seq(seq))
}
pub(crate) fn node(records: &Records, head: &str) -> Result<Value> {
    record(records, &format!("timeline-node:{head}"))
}

#[derive(Clone, Debug)]
pub(crate) struct Entry {
    pub key: Arc<str>,
    pub value: Arc<Value>,
}
#[derive(Clone, Debug)]
enum Node {
    Leaf(Vec<Entry>),
    Branch {
        left: Arc<Node>,
        right: Arc<Node>,
        len: usize,
        height: usize,
        users: usize,
        visible: usize,
    },
}
impl Node {
    fn len(&self) -> usize {
        match self {
            Self::Leaf(v) => v.len(),
            Self::Branch { len, .. } => *len,
        }
    }
    fn height(&self) -> usize {
        match self {
            Self::Leaf(_) => 1,
            Self::Branch { height, .. } => *height,
        }
    }
    fn visible(&self) -> usize {
        match self {
            Self::Leaf(v) => v.iter().filter(|e| !e.value["position"].is_null()).count(),
            Self::Branch { visible, .. } => *visible,
        }
    }
    fn users(&self) -> usize {
        match self {
            Self::Leaf(v) => v.iter().filter(|e| user(&e.value)).count(),
            Self::Branch { users, .. } => *users,
        }
    }
}
fn user(v: &Value) -> bool {
    v["role"] == "user" && !v["turnId"].is_null() || !v["safeKind"].is_null()
}
fn join(left: Arc<Node>, right: Arc<Node>) -> Arc<Node> {
    Arc::new(Node::Branch {
        len: left.len() + right.len(),
        height: 1 + left.height().max(right.height()),
        users: left.users() + right.users(),
        visible: left.visible() + right.visible(),
        left,
        right,
    })
}
fn balance(left: Arc<Node>, right: Arc<Node>) -> Arc<Node> {
    if left.height() > right.height() + 1 {
        if let Node::Branch {
            left: a, right: b, ..
        } = left.as_ref()
        {
            return if a.height() >= b.height() {
                join(a.clone(), join(b.clone(), right))
            } else if let Node::Branch {
                left: c, right: d, ..
            } = b.as_ref()
            {
                join(join(a.clone(), c.clone()), join(d.clone(), right))
            } else {
                unreachable!()
            };
        }
    }
    if right.height() > left.height() + 1 {
        if let Node::Branch {
            left: a, right: b, ..
        } = right.as_ref()
        {
            return if b.height() >= a.height() {
                join(join(left, a.clone()), b.clone())
            } else if let Node::Branch {
                left: c, right: d, ..
            } = a.as_ref()
            {
                join(join(left, c.clone()), join(d.clone(), b.clone()))
            } else {
                unreachable!()
            };
        }
    }
    join(left, right)
}
fn append(root: &Arc<Node>, entry: Entry) -> Arc<Node> {
    match root.as_ref() {
        Node::Leaf(v) if v.len() < 32 => {
            let mut v = v.clone();
            v.push(entry);
            Arc::new(Node::Leaf(v))
        }
        Node::Leaf(_) => join(root.clone(), Arc::new(Node::Leaf(vec![entry]))),
        Node::Branch { left, right, .. } => balance(left.clone(), append(right, entry)),
    }
}
fn prefix(root: &Arc<Node>, count: usize) -> Option<Arc<Node>> {
    if count == 0 {
        return None;
    }
    if count == root.len() {
        return Some(root.clone());
    }
    match root.as_ref() {
        Node::Leaf(v) => Some(Arc::new(Node::Leaf(v[..count].to_vec()))),
        Node::Branch { left, right, .. } => {
            if count <= left.len() {
                prefix(left, count)
            } else {
                Some(balance(
                    left.clone(),
                    prefix(right, count - left.len()).unwrap(),
                ))
            }
        }
    }
}
#[derive(Clone, Debug, Default)]
pub(crate) struct Sequence(Option<Arc<Node>>);
impl Sequence {
    pub fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |n| n.len())
    }
    pub fn push(&mut self, entry: Entry) {
        self.0 = Some(self.0.as_ref().map_or_else(
            || Arc::new(Node::Leaf(vec![entry.clone()])),
            |r| append(r, entry.clone()),
        ))
    }
    pub fn replace(&mut self, position: usize, entry: Entry) {
        fn set(root: &Arc<Node>, position: usize, entry: Entry) -> Arc<Node> {
            match root.as_ref() {
                Node::Leaf(v) => {
                    let mut v = v.clone();
                    v[position] = entry;
                    Arc::new(Node::Leaf(v))
                }
                Node::Branch { left, right, .. } => {
                    if position < left.len() {
                        join(set(left, position, entry), right.clone())
                    } else {
                        join(left.clone(), set(right, position - left.len(), entry))
                    }
                }
            }
        }
        if let Some(root) = &self.0 {
            self.0 = Some(set(root, position, entry));
        }
    }
    pub fn prefix(&self, count: usize) -> Option<Self> {
        if count > self.len() {
            None
        } else {
            Some(Self(self.0.as_ref().and_then(|r| prefix(r, count))))
        }
    }
    pub fn range(&self, from: usize, to: usize, users_only: bool) -> Vec<(usize, &Entry)> {
        self.query(from, to, if users_only { 1 } else { 0 }, usize::MAX)
    }
    pub fn query(&self, from: usize, to: usize, mode: u8, limit: usize) -> Vec<(usize, &Entry)> {
        self.query_counted(from, to, mode, limit).0
    }
    fn query_counted(
        &self,
        from: usize,
        to: usize,
        mode: u8,
        limit: usize,
    ) -> (Vec<(usize, &Entry)>, usize) {
        fn visit<'a>(
            n: &'a Node,
            base: usize,
            from: usize,
            to: usize,
            mode: u8,
            limit: usize,
            out: &mut Vec<(usize, &'a Entry)>,
            visited: &mut usize,
        ) {
            *visited += 1;
            if out.len() >= limit
                || base >= to
                || base + n.len() <= from
                || mode == 1 && n.users() == 0
                || mode == 2 && n.visible() == 0
            {
                return;
            }
            match n {
                Node::Leaf(v) => {
                    for (i, e) in v.iter().enumerate() {
                        let p = base + i;
                        if out.len() >= limit {
                            break;
                        }
                        if p >= from
                            && p < to
                            && (mode != 1 || user(&e.value))
                            && (mode != 2 || !e.value["position"].is_null())
                        {
                            out.push((p, e));
                        }
                    }
                }
                Node::Branch { left, right, .. } => {
                    visit(left, base, from, to, mode, limit, out, visited);
                    visit(
                        right,
                        base + left.len(),
                        from,
                        to,
                        mode,
                        limit,
                        out,
                        visited,
                    );
                }
            }
        }
        let mut out = Vec::new();
        let mut visited = 0;
        if let Some(r) = &self.0 {
            visit(r, 0, from, to, mode, limit, &mut out, &mut visited)
        }
        (out, visited)
    }
    pub fn floor(&self, seq: u64) -> Option<&Entry> {
        fn first_seq(n: &Node) -> u64 {
            match n {
                Node::Leaf(v) => v
                    .first()
                    .and_then(|e| e.value["commitSeq"].as_u64())
                    .unwrap_or(0),
                Node::Branch { left, .. } => first_seq(left),
            }
        }
        fn walk(n: &Node, seq: u64) -> Option<&Entry> {
            match n {
                Node::Leaf(v) => v
                    .iter()
                    .rev()
                    .find(|e| e.value["commitSeq"].as_u64().is_some_and(|s| s <= seq)),
                Node::Branch { left, right, .. } => {
                    if first_seq(right) <= seq {
                        walk(right, seq)
                    } else {
                        walk(left, seq)
                    }
                }
            }
        }
        self.0.as_ref().and_then(|n| walk(n, seq))
    }
    pub fn contains_seq(&self, seq: u64) -> bool {
        fn find(n: &Node, seq: u64) -> bool {
            match n {
                Node::Leaf(v) => v.iter().any(|e| e.value["commitSeq"].as_u64() == Some(seq)),
                Node::Branch { left, right, .. } => {
                    let last = last_seq(left);
                    if seq <= last {
                        find(left, seq)
                    } else {
                        find(right, seq)
                    }
                }
            }
        }
        fn last_seq(n: &Node) -> u64 {
            match n {
                Node::Leaf(v) => v
                    .last()
                    .and_then(|e| e.value["commitSeq"].as_u64())
                    .unwrap_or(0),
                Node::Branch { right, .. } => last_seq(right),
            }
        }
        self.0.as_ref().is_some_and(|r| find(r, seq))
    }
}
#[derive(Clone, Debug, Default)]
pub(crate) struct Indexes {
    pub histories: BTreeMap<String, Sequence>,
    pub paths: BTreeMap<String, Sequence>,
    pub resources: BTreeMap<String, Sequence>,
    pub inputs: BTreeMap<String, Arc<Value>>,
    pub calls: BTreeMap<(String, String), Arc<Value>>,
    pub conversations: BTreeMap<String, Arc<Value>>,
}
impl Indexes {
    pub fn tracks(key: &str) -> bool {
        [
            "input:",
            "call:",
            "conversation:",
            "message:",
            "history-base:",
            "timeline-node:",
        ]
        .iter()
        .any(|prefix| key.starts_with(prefix))
    }
    pub fn insert(&mut self, key: &str, value: Arc<Value>, records: &BTreeMap<String, Arc<Value>>) {
        if key.starts_with("input:") {
            if let Some(turn) = value["turnId"].as_str() {
                self.inputs.insert(turn.to_owned(), value);
            }
        } else if key.starts_with("call:") {
            if let (Some(turn), Some(provider)) =
                (value["turnId"].as_str(), value["providerCallId"].as_str())
            {
                self.calls
                    .insert((turn.to_owned(), provider.to_owned()), value);
            }
        } else if key.starts_with("conversation:") {
            if let Some(id) = value["id"].as_str() {
                self.conversations.insert(id.to_owned(), value);
            }
        } else if let Some(rest) = key.strip_prefix("message:") {
            if let Some((id, position)) = rest.rsplit_once(':') {
                if let Ok(position) = position.parse::<usize>() {
                    let seq = self.histories.entry(id.to_owned()).or_default();
                    if position == seq.len() {
                        seq.push(Entry {
                            key: Arc::from(key),
                            value,
                        });
                    } else if position < seq.len() {
                        seq.replace(
                            position,
                            Entry {
                                key: Arc::from(key),
                                value,
                            },
                        );
                    }
                }
            }
        } else if let Some(id) = key.strip_prefix("history-base:") {
            if let (Some(source), Some(count)) = (value["source"].as_str(), value["count"].as_u64())
            {
                if let Some(prefix) = self
                    .histories
                    .get(source)
                    .and_then(|s| s.prefix(count as usize))
                {
                    self.histories.insert(id.to_owned(), prefix);
                }
            }
        } else if let Some(id) = key.strip_prefix("timeline-node:") {
            // A committed head retains its original path and resource references.
            if records.contains_key(key) {
                return;
            }
            let mut resources = value["parent"]
                .as_str()
                .and_then(|p| self.resources.get(p))
                .cloned()
                .unwrap_or_default();
            if let Some(refs) = value["authRefs"].as_array() {
                for reference in refs {
                    if let Some(key) = reference.as_str() {
                        if let Some(call) = records.get(key) {
                            resources.push(Entry {
                                key: Arc::from(key),
                                value: call.clone(),
                            });
                        }
                    }
                }
            }
            self.resources.insert(id.to_owned(), resources);
            let mut sequence = value["parent"]
                .as_str()
                .and_then(|p| self.paths.get(p))
                .cloned()
                .unwrap_or_default();
            sequence.push(Entry {
                key: Arc::from(key),
                value,
            });
            self.paths.insert(id.to_owned(), sequence);
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn entry(i: usize) -> Entry {
        Entry {
            key: Arc::from(format!("message:h:{i}")),
            value: Arc::new(json!({"role":"assistant","content":i,"commitSeq":i+1})),
        }
    }
    fn check(n: &Node) -> usize {
        match n {
            Node::Leaf(v) => {
                assert!(v.len() <= 32);
                v.len()
            }
            Node::Branch {
                left,
                right,
                len,
                height,
                ..
            } => {
                assert!(left.height().abs_diff(right.height()) <= 1);
                assert_eq!(*height, 1 + left.height().max(right.height()));
                assert_eq!(*len, check(left) + check(right));
                *len
            }
        }
    }
    fn shared(a: &Arc<Node>, b: &Arc<Node>) -> usize {
        if Arc::ptr_eq(a, b) {
            return a.len();
        }
        match (a.as_ref(), b.as_ref()) {
            (
                Node::Branch {
                    left: a, right: b, ..
                },
                Node::Branch {
                    left: c, right: d, ..
                },
            ) => shared(a, c) + shared(b, d),
            _ => 0,
        }
    }
    #[test]
    fn balanced_append_shares_body_and_right_path_without_mutating_old_leaf() {
        let mut sequence = Sequence::default();
        for i in 0..4095 {
            sequence.push(entry(i));
        }
        let before = sequence.clone();
        let branch = sequence.prefix(4000).unwrap();
        assert_eq!(branch.len(), 4000);
        assert!(Arc::ptr_eq(
            &branch.range(3999, 4000, false)[0].1.value,
            &sequence.range(3999, 4000, false)[0].1.value
        ));
        sequence.push(entry(4095));
        assert_eq!(before.len(), 4095);
        assert_eq!(before.range(4094, 4095, false)[0].1.value["content"], 4094);
        assert!(shared(before.0.as_ref().unwrap(), sequence.0.as_ref().unwrap()) >= 4095 - 32);
        assert_eq!(check(sequence.0.as_ref().unwrap()), 4096);
        let mut fork = branch.clone();
        fork.push(entry(9999));
        assert_eq!(fork.range(4000, 4001, false)[0].1.value["content"], 9999);
        assert_eq!(branch.len(), 4000);
        assert_eq!(before.range(4000, 4001, false)[0].1.value["content"], 4000);
    }
    #[test]
    fn sparse_aggregates_and_fixed_tail_do_not_expand_control_or_summary_prefix() {
        let mut sequence = Sequence::default();
        for i in 0..16384 {
            let mut e = entry(i);
            if i == 10 || i == 16000 {
                e.value = Arc::new(
                    json!({"role":"user","turnId":i,"content":i,"commitSeq":i+1,"position":{"commitSeq":i+1}}),
                );
            }
            sequence.push(e);
        }
        let (users, visits) = sequence.query_counted(0, sequence.len(), 1, 1);
        assert!(visits < 40, "sparse query visited {visits} nodes");
        assert_eq!(users.len(), 1);
        assert_eq!(users[0].0, 10);
        let visible = sequence.query(100, sequence.len(), 2, 2);
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].0, 16000);
        let (tail, visits) = sequence.query_counted(16380, 16384, 0, usize::MAX);
        assert!(visits < 40, "tail query visited {visits} nodes");
        assert_eq!(tail.len(), 4);
        assert_eq!(tail[0].0, 16380);
        assert!(sequence.contains_seq(16001));
        assert_eq!(sequence.floor(100).unwrap().value["commitSeq"], 100);
    }
}

#[cfg(test)]
mod alias_tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn empty_branch_depth_and_control_commits_share_the_exact_message_root() {
        let mut records = crate::core::storage::journal::Records::new();
        for i in 0..128 {
            records.insert(
                format!("message:root:{i}"),
                json!({"role":"assistant","content":i}),
            );
        }
        let before = records.history("root").unwrap().clone();
        let root = before.0.clone().unwrap();
        let mut source = "root".to_owned();
        for i in 0..256 {
            let id = format!("branch{i}");
            records.insert(
                format!("history-base:{id}"),
                json!({"source":source,"count":128}),
            );
            assert!(Arc::ptr_eq(
                records.history(&id).unwrap().0.as_ref().unwrap(),
                &root
            ));
            source = id;
        }
        let visits = records
            .history(&source)
            .unwrap()
            .query_counted(124, 128, 0, 50)
            .1;
        for i in 0..4096 {
            records.insert(format!("control:{i}"), json!({"state":i}));
        }
        assert!(Arc::ptr_eq(
            records.history(&source).unwrap().0.as_ref().unwrap(),
            &root
        ));
        assert_eq!(
            records
                .history(&source)
                .unwrap()
                .query_counted(124, 128, 0, 50)
                .1,
            visits
        );
        assert_eq!(before.len(), 128);
    }
}
