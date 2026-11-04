use crate::core::context::history;
use crate::core::context::history::Changes;
use crate::core::records::validation::{validate_call_response, validate_response_reference};
use crate::core::records::validation::{validate_changes, validate_records};
use crate::core::session::{Runtime, State, Stored, add_timeline, publish_commit};
use crate::core::storage::attempt::Attempt;
use crate::core::storage::journal::{Journal, Records};
use crate::util::{set, text, uid};
use serde_json::{Value, json};
use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};
use std::time::Instant;
use tokio::sync::{broadcast, watch};
thread_local! { pub(crate) static RECORD_VISITS: Cell<usize> = const { Cell::new(0) }; }
fn reset_costs() {
    RECORD_VISITS.with(|n| n.set(0));
    history::costs::MESSAGE_CLONES.with(|n| n.set(0));
}
fn costs() -> (usize, usize) {
    (
        RECORD_VISITS.with(Cell::get),
        history::costs::MESSAGE_CLONES.with(Cell::get),
    )
}

fn history_fixture(count: usize) -> Records {
    let mut records = Records::new();
    records.insert("init".into(), json!({"owner":{"id":"owner","namespace":"test","scope":"test"},"sessionId":"b098f3e9-09a4-4345-a655-114f6ad06b54","kind":"generation"}));
    for i in 0..count {
        records.insert(
            format!("message:h:{i}"),
            json!({"role":"assistant","content":"x".repeat(128)}),
        );
    }
    records.insert(
        "conversation:main".into(),
        json!({"id":"h","messageCount":count}),
    );
    for i in 0..16 {
        records.insert(
            format!("request:r{i}"),
            json!({"requestRef":format!("r{i}"),"model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":count}}}),
        );
    }
    validate_records(&records, None).unwrap();
    records
}

fn text_result(text: &str) -> Value {
    json!({"text":text,"blocks":[{"type":"text","text":text}]})
}

#[test]
fn journal_candidate_costs() {
    for count in [256, 2048] {
        let records = history_fixture(count);
        let started = Instant::now();
        for _ in 0..1000 {
            std::hint::black_box(records.clone());
        }
        let snapshots = started.elapsed();
        let started = Instant::now();
        let mut candidate = records.clone();
        candidate.insert("state".into(), json!({"status":"working"}));
        let candidate_time = started.elapsed();
        let started = Instant::now();
        reset_costs();
        validate_records(&candidate, Some(&records)).unwrap();
        let full = started.elapsed();
        let full_costs = costs();
        assert_eq!(full_costs, (count + 19, 17 * count));
        let changes = vec![("state".into(), json!({"status":"working"}))];
        let started = Instant::now();
        reset_costs();
        validate_changes(&candidate, &records, &changes).unwrap();
        let incremental = started.elapsed();
        assert_eq!(costs(), (1, 0));
        eprintln!(
            "D-J01 optimized checked_records=1 projected_message_values=0 incremental={incremental:?}"
        );
        eprintln!(
            "D-J01 baseline messages={count} records={} candidate_copied_keys={} candidate_shared_values={} snapshot_1000={snapshots:?} candidate={candidate_time:?} full={full:?} projected_message_values={}",
            records.iter().count(),
            records.iter().count(),
            records.iter().count(),
            17 * count
        );
        let path = std::env::temp_dir().join(format!("solaris-dj01-cold-{}.jsonl", uid()));
        let mut journal = Journal::open(&path).unwrap();
        journal.repair_tail().unwrap();
        let mut batch = vec![("init".into(), records["init"].clone())];
        batch.extend((0..count).map(|i| {
            let key = format!("message:h:{i}");
            (key.clone(), records[&key].clone())
        }));
        batch.extend(
            records
                .iter()
                .filter(|(key, _)| key.starts_with("request:") || key.starts_with("conversation:"))
                .map(|(key, value)| (key.clone(), value.clone())),
        );
        journal.commit(batch).unwrap();
        journal.commit(changes.clone()).unwrap();
        journal.close().unwrap();
        let started = Instant::now();
        reset_costs();
        let cold = Journal::open_incremental(&path, validate_records, validate_changes).unwrap();
        let cold_time = started.elapsed();
        assert_eq!(costs(), (3 * (count + 18) + 2, 3 * 17 * count));
        assert_eq!(
            cold.records.iter().collect::<Vec<_>>(),
            candidate.iter().collect::<Vec<_>>()
        );
        eprintln!(
            "D-J01 cold batches=2 full_passes=3 projected_message_values={} elapsed={cold_time:?}",
            3 * 17 * count
        );
        std::fs::remove_file(path).unwrap();
    }
}
struct Pair {
    optimized: Journal,
    full: Journal,
    paths: [PathBuf; 2],
}
impl Pair {
    fn new() -> Self {
        let paths = ["optimized", "full"]
            .map(|name| std::env::temp_dir().join(format!("solaris-dj01-{name}-{}.jsonl", uid())));
        let mut optimized =
            Journal::open_incremental(&paths[0], validate_records, validate_changes).unwrap();
        let mut full = Journal::open_validated(&paths[1], validate_records).unwrap();
        optimized.repair_tail().unwrap();
        full.repair_tail().unwrap();
        Self {
            optimized,
            full,
            paths,
        }
    }
    fn apply(&mut self, changes: Changes, accepted: bool) {
        let before = self.optimized.records.clone();
        let original = before
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<Vec<_>>();
        let a = self
            .optimized
            .commit(changes.clone())
            .map_err(|e| (e.code, e.status));
        let b = self.full.commit(changes).map_err(|e| (e.code, e.status));
        assert_eq!(a, b);
        assert_eq!(a.is_ok(), accepted);
        assert_eq!(
            before
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<Vec<_>>(),
            original
        );
        assert_eq!(
            self.optimized.records.iter().collect::<Vec<_>>(),
            self.full.records.iter().collect::<Vec<_>>()
        );
        // Each oracle is rebuilt from its own complete persisted batch sequence.
        for path in &self.paths {
            let cold = Journal::open_validated(path, validate_records).unwrap();
            assert_eq!(cold.seq, self.optimized.seq);
            assert_eq!(
                cold.records.iter().collect::<Vec<_>>(),
                self.optimized.records.iter().collect::<Vec<_>>()
            );
        }
    }
}
impl Drop for Pair {
    fn drop(&mut self) {
        self.optimized.close().unwrap();
        self.full.close().unwrap();
        for path in &self.paths {
            std::fs::remove_file(path).unwrap();
        }
    }
}

#[test]
fn optimized_batches_match_independent_full_replay_and_immutable_snapshots() {
    let mut pair = Pair::new();
    let base = history_fixture(8);
    pair.apply(
        base.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        true,
    );
    pair.apply(vec![("state".into(), json!({"status":"working"}))], true);
    pair.apply(
        vec![(
            "request:new".into(),
            json!({"requestRef":"new","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":8}}}),
        )],
        true,
    );
    pair.apply(
        vec![(
            "request:new".into(),
            json!({"requestRef":"new","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":8}},"result":text_result("done")}),
        )],
        true,
    );
    pair.apply(
        vec![(
            "request:new".into(),
            json!({"requestRef":"new","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":8}},"result":text_result("changed")}),
        )],
        false,
    );
    pair.apply(
        vec![(
            "request:r0".into(),
            json!({"requestRef":"r0","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":7}}}),
        )],
        false,
    );
    pair.apply(
        vec![(
            "message:h:0".into(),
            json!({"role":"assistant","content":"rewrite"}),
        )],
        false,
    );
    // A new spelling of an existing position can replace an indexed old slot.
    pair.apply(vec![("message:h:00".into(), json!(false))], false);

    pair.apply(
        vec![("state:tool".into(), json!({"status":"accepted"}))],
        true,
    );
    pair.apply(
        vec![("state:tool".into(), json!({"status":"completed"}))],
        true,
    );
    pair.apply(
        vec![(
            "conversation:main".into(),
            json!({"id":"h","messageCount":9}),
        )],
        false,
    );
    pair.apply(vec![("request:bad".into(), json!({"requestRef":"bad","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":8,"notes":[{"before":9,"content":"late"}]}}}))], false);
}

#[test]
fn optimized_rechecks_old_compaction_readers_on_mutated_sources_and_aliases() {
    let mut pair = Pair::new();
    let mut base = history_fixture(3);
    base.insert(
        "message:h:0".into(),
        json!({"role":"user","content":"accepted","turnId":"turn"}),
    );
    base.insert(
        "input:one".into(),
        json!({"requestId":"one","turnId":"turn","submissionId":"sub","content":"accepted"}),
    );
    base.insert(
        "request:summary".into(),
        json!({"requestRef":"summary","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":2}},"result":text_result("summary")}),
    );
    base.insert("compaction:span".into(), json!({"historyId":"h","from":0,"to":2,"summary":"summary","replacement":"request:compacted"}));
    base.insert(
        "request:compacted".into(),
        json!({"requestRef":"compacted","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":3,"compaction":"span"}}}),
    );
    pair.apply(
        base.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        true,
    );
    pair.apply(
        vec![(
            "input:one".into(),
            json!({"requestId":"one","turnId":"turn","submissionId":"sub","content":"changed"}),
        )],
        false,
    );
    pair.apply(
        vec![(
            "input:alias".into(),
            json!({"requestId":"alias","turnId":"turn","submissionId":"other","content":"changed"}),
        )],
        false,
    );
    pair.apply(vec![("compaction:span".into(), json!({"historyId":"missing","from":0,"to":2,"summary":"summary","replacement":"request:compacted"}))], false);
    pair.apply(
        vec![(
            "request:summary".into(),
            json!({"requestRef":"summary","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":2}},"result":{"text":false}}),
        )],
        false,
    );
    pair.apply(
        vec![(
            "message:h:3".into(),
            json!({"role":"assistant","content":"later"}),
        )],
        true,
    );
    assert_eq!(
        history::read_payload(
            &pair.optimized.records,
            &pair.optimized.records["request:compacted"]["payload"]
        )
        .unwrap()["messages"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
}

#[test]
fn optimized_timeline_writes_check_old_safe_point_originals_and_current_branch() {
    let mut pair = Pair::new();
    let mut base = vec![
        (
            "init".into(),
            json!({"owner":{"id":"owner","namespace":"test","scope":"test"},"sessionId":"b098f3e9-09a4-4345-a655-114f6ad06b54","kind":"interactive"}),
        ),
        (
            "conversation:main".into(),
            json!({"id":"h","key":"main","messageCount":1}),
        ),
        (
            "message:h:0".into(),
            json!({"role":"assistant","content":"start"}),
        ),
    ];
    add_timeline(&Records::new(), &mut base, 1).unwrap();
    pair.apply(base, true);
    let input = json!({"requestId":"one","turnId":"turn","submissionId":"sub","branchId":pair.optimized.records["timeline-current"]["branchId"],"content":"original","terminal":{"status":"cancelled"}});
    let mut turn = vec![
        ("input:one".into(), input.clone()),
        (
            "conversation:main".into(),
            json!({"id":"h","key":"main","messageCount":1,"ownerSubmissionId":"sub","turn":{"id":"turn","requestId":"one","terminal":{"status":"cancelled"}}}),
        ),
    ];
    add_timeline(&pair.optimized.records, &mut turn, 2).unwrap();
    pair.apply(turn, true);
    pair.apply(
        vec![("input:one".into(), set(&input, "content", json!("changed")))],
        false,
    );
    let records = &pair.optimized.records;
    let current = records["timeline-current"].clone();
    let branch_key = format!("timeline-branch:{}", text(&current["branchId"]));
    let node_key = format!("timeline-node:{}", text(&current["head"]));
    let node = records[&node_key].clone();
    pair.apply(
        vec![(node_key, set(&node, "parent", json!("missing")))],
        false,
    );
    pair.apply(
        vec![(
            branch_key,
            json!({"branchId":current["branchId"],"head":"missing","createdSeq":1,"frozen":false}),
        )],
        false,
    );
    pair.apply(
        vec![(
            "timeline-current".into(),
            json!({"branchId":"missing","head":current["head"]}),
        )],
        false,
    );
    let point = pair
        .optimized
        .records
        .prefix("safe-point:")
        .find(|(_, point)| point["kind"] == "interactive-start")
        .unwrap()
        .0
        .clone();
    let value = pair.optimized.records[&point].clone();
    pair.apply(
        vec![(point, set(&value, "kind", json!("interactive-turn")))],
        false,
    );
    pair.apply(
        vec![(
            "history-base:bad".into(),
            json!({"source":"h","count":2,"pointId":value["pointId"]}),
        )],
        false,
    );
}
#[test]
fn repeated_nodes_preserve_frozen_payloads_across_later_facts_and_rewind() {
    let mut pair = Pair::new();
    let mut base = vec![
        (
            "init".into(),
            json!({"owner":{"id":"owner","namespace":"test","scope":"test"},"sessionId":"b098f3e9-09a4-4345-a655-114f6ad06b54","kind":"interactive"}),
        ),
        (
            "message:h:0".into(),
            json!({"role":"assistant","content":"one"}),
        ),
        (
            "message:h:1".into(),
            json!({"role":"assistant","content":"two"}),
        ),
        (
            "message:h:2".into(),
            json!({"role":"assistant","content":"three"}),
        ),
        (
            "conversation:main".into(),
            json!({"id":"h","key":"main","messageCount":3,"compaction":"old"}),
        ),
        (
            "request:summary-old".into(),
            json!({"requestRef":"summary-old","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":2}},"result":text_result("old summary")}),
        ),
        (
            "compaction:old".into(),
            json!({"historyId":"h","from":0,"to":2,"summary":"summary-old","replacement":"request:frozen"}),
        ),
        (
            "request:frozen".into(),
            json!({"requestRef":"frozen","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":3,"compaction":"old","notes":[{"before":3,"content":"old note"}]}}}),
        ),
    ];
    add_timeline(&Records::new(), &mut base, 1).unwrap();
    pair.apply(base, true);
    let before = pair.optimized.records.clone();
    let branch = before["timeline-current"].clone();
    let node_key = format!("timeline-node:{}", text(&branch["head"]));
    let old_node = before[&node_key].clone();
    let point_key = format!("safe-point:{}", text(&old_node["pointId"]));
    let payload = before["request:frozen"]["payload"].clone();
    let frozen = history::read_payload(&before, &payload).unwrap();
    pair.apply(vec![(node_key.clone(), old_node.clone())], true);
    pair.apply(vec![
        (node_key.clone(), old_node.clone()),
        ("compaction:old".into(), before["compaction:old"].clone()),
        ("request:summary-new".into(), json!({"requestRef":"summary-new","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":3}},"result":text_result("new summary")})),
        ("compaction:new".into(), json!({"historyId":"h","from":0,"to":3,"summary":"summary-new","replacement":"request:new"})),
        ("request:new".into(), json!({"requestRef":"new","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":3,"compaction":"new"}}})),
        ("conversation:main".into(), json!({"id":"h","key":"main","messageCount":3,"compaction":"new"})),
    ], true);
    pair.apply(
        vec![
            (
                node_key.clone(),
                set(
                    &old_node,
                    "conversation",
                    json!({"id":"h","messageCount":2}),
                ),
            ),
            ("state".into(), json!({"status":"must not publish"})),
        ],
        false,
    );
    pair.apply(
        vec![
            (node_key.clone(), old_node.clone()),
            (
                "request:summary-old".into(),
                set(
                    &before["request:summary-old"],
                    "result",
                    text_result("rewritten"),
                ),
            ),
        ],
        false,
    );
    pair.apply(
        vec![
            (node_key.clone(), old_node.clone()),
            (
                "compaction:old".into(),
                set(&before["compaction:old"], "summary", json!("missing")),
            ),
        ],
        false,
    );
    pair.apply(
        vec![
            (node_key.clone(), old_node.clone()),
            (
                "message:h:0".into(),
                json!({"role":"assistant","content":"rewritten"}),
            ),
        ],
        false,
    );

    // Use the same facts as Session::rewind, then append only on its new history.
    let mut archived_branch =
        before[&format!("timeline-branch:{}", text(&branch["branchId"]))].clone();
    archived_branch["frozen"] = json!(true);
    let new_branch = json!({"branchId":"fork","head":branch["head"]});
    let seq = pair.optimized.seq + 1;
    pair.apply(vec![
        ("history-base:fork-history".into(), json!({"source":"h","count":3,"pointId":old_node["pointId"]})),
        (format!("timeline-branch:{}", text(&branch["branchId"])), archived_branch),
        ("timeline-branch:fork".into(), json!({"branchId":"fork","head":branch["head"],"createdSeq":seq,"frozen":false,"seed":old_node["pointId"]})),
        ("timeline-current".into(), new_branch.clone()),
        ("rewind:fork".into(), json!({"parameters":{"operationId":"fork","pointId":old_node["pointId"],"expectedHead":branch},"receipt":{"operationId":"fork","pointId":old_node["pointId"],"from":branch,"branch":new_branch,"commitSeq":seq}})),
        ("conversation:main".into(), json!({"id":"fork-history","key":"main","messageCount":3,"compaction":"old"})),
    ], true);
    let mut suffix = vec![
        (
            "message:fork-history:3".into(),
            json!({"role":"assistant","content":"fork suffix"}),
        ),
        (
            "conversation:main".into(),
            json!({"id":"fork-history","key":"main","messageCount":4,"compaction":"old"}),
        ),
    ];
    add_timeline(&pair.optimized.records, &mut suffix, pair.optimized.seq + 1).unwrap();
    pair.apply(suffix, true);
    let prior = pair.optimized.records.clone();
    let prior_payload = prior["request:new"]["payload"].clone();
    let prior_projection = history::read_payload(&prior, &prior_payload).unwrap();
    let fork_payload = json!({"history":{"id":"fork-history","count":4,"compaction":"fork-span"}});
    let mut rolling = vec![
        (
            "request:fork-source".into(),
            json!({"requestRef":"fork-source","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"fork-history","count":4,"compaction":"old"}}}),
        ),
        (
            "request:fork-summary".into(),
            json!({"requestRef":"fork-summary","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"fork-history","count":4,"compaction":"old"}},"result":text_result("fork summary")}),
        ),
        (
            "compaction:fork-span".into(),
            json!({"source":"fork-source","historyId":"fork-history","from":0,"to":4,"summary":"fork-summary","previous":"old","replacement":"fork-replacement"}),
        ),
        (
            "request:fork-replacement".into(),
            json!({"requestRef":"fork-replacement","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":fork_payload}),
        ),
        (
            "conversation:main".into(),
            json!({"id":"fork-history","key":"main","messageCount":4,"compaction":"fork-span"}),
        ),
    ];
    add_timeline(&prior, &mut rolling, pair.optimized.seq + 1).unwrap();
    pair.apply(rolling, true);
    pair.apply(
        vec![(
            "compaction:old".into(),
            set(&before["compaction:old"], "summary", json!("fork-summary")),
        )],
        false,
    );
    assert_eq!(
        history::read_payload(&pair.optimized.records, &prior_payload).unwrap(),
        prior_projection
    );
    assert!(history::read_payload(&pair.optimized.records, &fork_payload).unwrap()["messages"][0]["content"].as_str().unwrap().contains("fork summary"));
    let fork_head = pair.optimized.records["timeline-current"].clone();
    pair.apply(vec![(node_key.clone(), old_node.clone())], true);
    for records in [&before, &pair.optimized.records, &pair.full.records] {
        assert_eq!(history::read_payload(records, &payload).unwrap(), frozen);
        assert_eq!(records[&node_key], old_node);
        assert_eq!(records[&point_key], before[&point_key]);
        assert_eq!(records.path(text(&branch["head"])).unwrap().len(), 1);
    }
    for path in &pair.paths {
        let cold = Journal::open_validated(path, validate_records).unwrap();
        assert_eq!(
            history::read_payload(&cold.records, &payload).unwrap(),
            frozen
        );
        assert_eq!(cold.records["timeline-current"], fork_head);
        assert_eq!(cold.records.path(text(&branch["head"])).unwrap().len(), 1);
        assert_eq!(
            cold.records.path(text(&fork_head["head"])).unwrap().len(),
            3
        );
    }
}

#[test]
fn repeated_node_keeps_original_resource_arguments() {
    let mut pair = Pair::new();
    let mut base = vec![
        (
            "init".into(),
            json!({"owner":{"id":"owner","namespace":"test","scope":"test"},"sessionId":"b098f3e9-09a4-4345-a655-114f6ad06b54","kind":"interactive"}),
        ),
        (
            "input:request".into(),
            json!({"requestId":"request","submissionId":"submission","turnId":"turn","branchId":"aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa","acceptedAt":1,"deadlineAt":2}),
        ),
        (
            "conversation:main".into(),
            json!({"id":"h","key":"main","messageCount":0}),
        ),
    ];
    base.extend([
        (
            "timeline-current".into(),
            json!({"branchId":"aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa","head":"bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"}),
        ),
        (
            "timeline-branch:aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa".into(),
            json!({"branchId":"aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa","head":"bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb","frozen":false,"createdSeq":1}),
        ),
        (
            "timeline-node:bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb".into(),
            json!({"head":"bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb","parent":null,"branchId":"aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa","commitSeq":1,"conversation":{"id":"h","key":"main","messageCount":0},"configuration":{},"bindingId":"initial","authRefs":[]}),
        ),
    ]);
    pair.apply(base, true);
    let mut accepted = vec![
        (
            "request:response".into(),
            json!({"requestRef":"response","model":"fixture/model","purpose":"answer","owner":{"conversationKey":"main","turnId":"turn","submissionId":"submission"},"payload":{"history":{"id":"h","count":0}},"result":{"text":"","blocks":[],"toolCalls":[{"id":"provider","name":"lookup","arguments":"{\\\"query\\\":\\\"original\\\"}"}]}}),
        ),
        (
            "conversation:main".into(),
            json!({"id":"h","key":"main","messageCount":1,"ownerSubmissionId":"submission","turn":{"id":"turn","requestId":"request","batch":["one"],"toolCalls":1}}),
        ),
        (
            "message:h:0".into(),
            json!({"role":"assistant","content":"","blocks":[],"turnId":"turn","responseRef":"response","toolCalls":[{"id":"provider","name":"lookup","arguments":"{\\\"query\\\":\\\"original\\\"}"}],"callRefs":["one"]}),
        ),
        (
            "call:one".into(),
            json!({"callRef":"one","responseRef":"response","conversationKey":"main","turnId":"turn","submissionId":"submission","providerCallId":"provider","name":"lookup","rawArguments":"{\\\"query\\\":\\\"original\\\"}","prepared":{"query":"original"},"evidence":{"data":"saved"}}),
        ),
    ];
    add_timeline(&pair.optimized.records, &mut accepted, 2).unwrap();
    let mut candidate = pair.optimized.records.clone();
    for (key, value) in &accepted {
        candidate.insert(key.clone(), value.clone());
    }
    validate_changes(&candidate, &pair.optimized.records, &accepted).unwrap();
    validate_records(&candidate, Some(&pair.optimized.records)).unwrap();
    pair.apply(accepted.clone(), true);
    let valid = candidate;
    validate_records(&valid, None).unwrap();
    validate_response_reference(&valid, "response", "main", "turn", "submission").unwrap();
    validate_call_response(&valid, &valid["call:one"]).unwrap();
    let mut missing_source = valid.clone();
    let mut call = missing_source["call:one"].clone();
    call.as_object_mut().unwrap().remove("responseRef");
    missing_source.insert("call:one".into(), call);
    assert_eq!(
        validate_records(&missing_source, None).unwrap_err().code,
        "corrupt-session"
    );
    let before = pair.optimized.records.clone();
    let head = text(&before["timeline-current"]["head"]);
    let mut changed_call = before["call:one"].clone();
    changed_call["prepared"]["query"] = json!("changed");
    pair.apply(vec![("call:one".into(), changed_call)], false);
    let mut descendant = vec![("state".into(), json!({"status":"working"}))];
    let mut descendant_call = before["call:one"].clone();
    descendant_call["attempts"] = json!(1);
    descendant_call["startedAt"] = json!(1);
    descendant.push(("call:one".into(), descendant_call));
    add_timeline(
        &pair.optimized.records,
        &mut descendant,
        pair.optimized.seq + 1,
    )
    .unwrap();
    pair.apply(descendant, true);
    let descendant_head = pair.optimized.records["timeline-current"]["head"].clone();
    for records in [&before, &pair.optimized.records, &pair.full.records] {
        assert_eq!(
            records.resources(head).unwrap().range(0, 1, false)[0]
                .1
                .value["prepared"],
            json!({"query":"original"})
        );
    }
    assert_eq!(
        pair.optimized.records["call:one"]["prepared"]["query"],
        "original"
    );
    for path in &pair.paths {
        let cold = Journal::open_validated(path, validate_records).unwrap();
        for selected in [head, text(&descendant_head)] {
            assert_eq!(
                cold.records.resources(selected).unwrap().range(0, 1, false)[0]
                    .1
                    .value["prepared"],
                json!({"query":"original"})
            );
        }
    }
}

#[test]
fn adopted_compaction_rejects_rebinding_and_field_deletion() {
    let mut pair = Pair::new();
    let mut base = history_fixture(4);
    for (id, text) in [("s1", "old summary"), ("s2", "new summary")] {
        base.insert(
            format!("request:{id}"),
            json!({"requestRef":format!("{id}"),"model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":2}},"result":text_result(text)}),
        );
    }
    base.insert("compaction:previous".into(), json!({"source":"r1","historyId":"h","from":0,"to":1,"summary":"s1","replacement":"previous"}));
    base.insert(
        "request:previous".into(),
        json!({"requestRef":"previous","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":4,"compaction":"previous"}}}),
    );
    base.insert(
        "request:r0".into(),
        json!({"requestRef":"r0","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":4,"compaction":"previous"}}}),
    );
    let span = json!({"source":"r0","historyId":"h","from":0,"to":2,"summary":"s1","previous":"previous","replacement":"frozen"});
    base.insert("compaction:span".into(), span.clone());
    let payload = json!({"history":{"id":"h","count":4,"compaction":"span"}});
    base.insert("request:frozen".into(), json!({"requestRef":"frozen","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":payload}));
    pair.apply(
        base.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        true,
    );
    let before = pair.optimized.records.clone();
    let frozen = history::read_payload(&before, &payload).unwrap();
    let seq = pair.optimized.seq;
    let bytes = pair.paths.each_ref().map(|p| std::fs::read(p).unwrap());
    pair.apply(vec![("compaction:span".into(), span.clone())], true);
    for (field, value) in [
        ("summary", json!("s2")),
        ("source", json!("another-source")),
        ("historyId", json!("another-history")),
        ("from", json!(1)),
        ("to", json!(3)),
        ("previous", json!("another-previous")),
        ("replacement", json!("another-replacement")),
        ("replacement", Value::Null),
        ("extra", json!(true)),
    ] {
        pair.apply(
            vec![
                ("compaction:span".into(), set(&span, field, value)),
                ("state".into(), json!({"must":"not publish"})),
            ],
            false,
        );
    }
    for field in span.as_object().unwrap().keys() {
        let mut changed = span.clone();
        changed.as_object_mut().unwrap().remove(field);
        pair.apply(vec![("compaction:span".into(), changed)], false);
    }
    assert_eq!(pair.optimized.seq, seq + 1);
    assert!(!pair.optimized.records.contains_key("state"));
    for records in [&before, &pair.optimized.records, &pair.full.records] {
        assert_eq!(history::read_payload(records, &payload).unwrap(), frozen);
    }
    for (path, original) in pair.paths.iter().zip(bytes) {
        let saved = std::fs::read(path).unwrap();
        assert!(saved.starts_with(&original));
        assert_eq!(
            saved[original.len()..]
                .iter()
                .filter(|b| **b == b'\n')
                .count(),
            1
        );
        let cold = Journal::open_validated(path, validate_records).unwrap();
        assert_eq!(
            history::read_payload(&cold.records, &payload).unwrap(),
            frozen
        );
    }
    let path = std::env::temp_dir().join(format!("solaris-dj03-middle-{}.jsonl", uid()));
    std::fs::copy(&pair.paths[0], &path).unwrap();
    let mut repair = Journal::open_validated(&path, validate_records).unwrap();
    let mut raw = Journal::open(&path).unwrap();
    raw.repair_tail().unwrap();
    raw.commit(vec![(
        "compaction:span".into(),
        set(&span, "summary", json!("s2")),
    )])
    .unwrap();
    raw.commit(vec![("compaction:span".into(), span)]).unwrap();
    raw.close().unwrap();
    assert_eq!(
        Journal::open_validated(&path, validate_records)
            .err()
            .unwrap()
            .code,
        "corrupt-session"
    );
    assert_eq!(
        Journal::open_incremental(&path, validate_records, validate_changes)
            .err()
            .unwrap()
            .code,
        "corrupt-session"
    );
    assert_eq!(repair.repair_tail().unwrap_err().code, "corrupt-session");
    assert_eq!(repair.seq, pair.optimized.seq);
    assert_eq!(
        history::read_payload(&repair.records, &payload).unwrap(),
        frozen
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn pending_compaction_only_adds_replacement_and_survives_reopen() {
    let mut pair = Pair::new();
    let mut base = history_fixture(4);
    base.insert(
        "request:summary".into(),
        json!({"requestRef":"summary","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":2}}}),
    );
    let pending = json!({"source":"r0","historyId":"h","from":0,"to":2,"summary":"summary"});
    base.insert("compaction:span".into(), pending.clone());
    base.insert("compaction:unused".into(), json!(false));
    pair.apply(
        base.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        true,
    );
    let before = pair.optimized.records.clone();
    let original = history::read_payload(&before, &before["request:r0"]["payload"]).unwrap();
    pair.apply(
        vec![("compaction:unused".into(), json!({"replacement":"frozen"}))],
        false,
    );
    pair.apply(vec![("compaction:span".into(), pending.clone())], true);
    for field in pending.as_object().unwrap().keys() {
        let mut changed = set(&pending, "replacement", json!("frozen"));
        changed.as_object_mut().unwrap().remove(field);
        pair.apply(vec![("compaction:span".into(), changed)], false);
    }
    for (field, value) in [
        ("summary", json!("r0")),
        ("to", json!(3)),
        ("previous", json!("new")),
        ("extra", json!(true)),
    ] {
        let changed = set(&set(&pending, field, value), "replacement", json!("frozen"));
        pair.apply(vec![("compaction:span".into(), changed)], false);
    }
    for value in [Value::Null, json!(7)] {
        pair.apply(
            vec![(
                "compaction:span".into(),
                set(&pending, "replacement", value),
            )],
            false,
        );
    }
    pair.apply(
        vec![(
            "request:summary".into(),
            set(
                &before["request:summary"],
                "result",
                text_result("saved summary"),
            ),
        )],
        true,
    );
    pair.optimized.close().unwrap();
    pair.full.close().unwrap();
    pair.optimized =
        Journal::open_incremental(&pair.paths[0], validate_records, validate_changes).unwrap();
    pair.full = Journal::open_validated(&pair.paths[1], validate_records).unwrap();
    pair.optimized.repair_tail().unwrap();
    pair.full.repair_tail().unwrap();
    assert_eq!(pair.optimized.records["compaction:span"], pending);
    let adopted = set(&pending, "replacement", json!("frozen"));
    let payload = json!({"history":{"id":"h","count":4,"compaction":"span"}});
    assert!(history::read_payload(&before, &payload).is_err());
    pair.apply(
        vec![
            ("compaction:span".into(), adopted.clone()),
            ("request:frozen".into(), json!({"requestRef":"frozen","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":payload})),
            (
                "request:r0".into(),
                set(&before["request:r0"], "replacedBy", json!("frozen")),
            ),
            (
                "conversation:main".into(),
                json!({"id":"h","messageCount":4,"compaction":"span"}),
            ),
        ],
        true,
    );
    let frozen = history::read_payload(&pair.optimized.records, &payload).unwrap();
    pair.apply(vec![("compaction:span".into(), adopted)], true);
    for path in &pair.paths {
        let cold = Journal::open_validated(path, validate_records).unwrap();
        assert_eq!(
            history::read_payload(&cold.records, &payload).unwrap(),
            frozen
        );
        assert_eq!(
            history::read_payload(&cold.records, &before["request:r0"]["payload"]).unwrap(),
            original
        );
    }
    assert_eq!(
        history::read_payload(&before, &before["request:r0"]["payload"]).unwrap(),
        original
    );
}

#[test]
fn same_content_turn_alias_preserves_frozen_input_identity() {
    let mut pair = Pair::new();
    let mut base = history_fixture(3);
    base.insert(
        "message:h:0".into(),
        json!({"role":"user","content":"accepted","turnId":"turn"}),
    );
    base.insert(
        "input:one".into(),
        json!({"requestId":"one","turnId":"turn","submissionId":"sub","content":"accepted"}),
    );
    base.insert(
        "request:summary".into(),
        json!({"requestRef":"summary","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":2}},"result":text_result("summary")}),
    );
    base.insert(
        "compaction:span".into(),
        json!({"historyId":"h","from":0,"to":2,"summary":"summary","replacement":"compacted"}),
    );
    let payload = json!({"history":{"id":"h","count":3,"compaction":"span"}});
    base.insert("request:compacted".into(), json!({"requestRef":"compacted","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":payload}));
    pair.apply(
        base.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        true,
    );
    let before = pair.optimized.records.clone();
    let frozen = history::read_payload(&before, &payload).unwrap();
    pair.apply(vec![("input:alias".into(), json!({"requestId":"alias","turnId":"turn","submissionId":"other","content":"accepted"}))], false);
    for (field, value) in [
        ("submissionId", json!("other")),
        ("turnId", json!("other-turn")),
        ("turnId", Value::Null),
    ] {
        pair.apply(
            vec![("input:one".into(), set(&before["input:one"], field, value))],
            false,
        );
    }
    for field in ["turnId", "requestId", "submissionId"] {
        let mut changed = before["input:one"].clone();
        changed.as_object_mut().unwrap().remove(field);
        pair.apply(vec![("input:one".into(), changed)], false);
    }
    for reverse in [false, true] {
        let mut aliases = ["left", "right"].map(|id| (format!("input:{id}"), json!({"requestId":id,"turnId":"new-turn","submissionId":"new-sub","content":"same"}))).to_vec();
        if reverse {
            aliases.reverse();
        }
        pair.apply(aliases, false);
    }
    let mut updated = before["input:one"].clone();
    updated["parsed"] = json!({"saved":"value"});
    updated["terminal"] = json!({"status":"completed"});
    pair.apply(vec![("input:one".into(), updated)], true);
    let queued = json!({"requestId":"queued","submissionId":"queue-sub","content":"queued"});
    pair.apply(vec![("input:queued".into(), queued.clone())], true);
    pair.apply(
        vec![(
            "input:queued".into(),
            set(&queued, "turnId", json!("queue-turn")),
        )],
        true,
    );
    let current = history::read_payload(&pair.optimized.records, &payload).unwrap();
    assert_eq!(history::read_payload(&before, &payload).unwrap(), frozen);
    for path in &pair.paths {
        let cold = Journal::open_validated(path, validate_records).unwrap();
        assert_eq!(
            history::read_payload(&cold.records, &payload).unwrap(),
            current
        );
    }
    assert_eq!(current, frozen);
    let path = std::env::temp_dir().join(format!("solaris-dj04-middle-{}.jsonl", uid()));
    std::fs::copy(&pair.paths[0], &path).unwrap();
    let mut repair = Journal::open_validated(&path, validate_records).unwrap();
    let mut raw = Journal::open(&path).unwrap();
    raw.repair_tail().unwrap();
    raw.commit(vec![(
        "input:alias".into(),
        json!({"requestId":"alias","turnId":"turn","submissionId":"other","content":"accepted"}),
    )])
    .unwrap();
    raw.commit(vec![(
        "input:one".into(),
        pair.optimized.records["input:one"].clone(),
    )])
    .unwrap();
    raw.close().unwrap();
    assert_eq!(
        Journal::open_validated(&path, validate_records)
            .err()
            .unwrap()
            .code,
        "corrupt-session"
    );
    assert_eq!(
        Journal::open_incremental(&path, validate_records, validate_changes)
            .err()
            .unwrap()
            .code,
        "corrupt-session"
    );
    assert_eq!(repair.repair_tail().unwrap_err().code, "corrupt-session");
    assert_eq!(
        history::read_payload(&repair.records, &payload).unwrap(),
        frozen
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn frozen_request_scope_and_final_usage_are_immutable_in_full_hot_and_cold() {
    let mut pair = Pair::new();
    let mut base = history_fixture(3);
    let request = json!({"requestRef":"meter","model":"a/model","purpose":"answer","owner":{"submissionId":"sub"},"payload":{"history":{"id":"h","count":3}}});
    base.insert("request:meter".into(), request.clone());
    let mut attempt = Attempt::new("meter".into(), 1, 42);
    attempt
        .merge_usage(&json!({"usage":{"input":100,"output":20},"finalFields":["input","output"]}))
        .unwrap();
    let saved = attempt.into_value();
    base.insert("attempt:meter:1".into(), saved.clone());
    pair.apply(
        base.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        true,
    );
    for (field, value) in [
        ("requestRef", json!("other")),
        ("model", json!("b/model")),
        ("purpose", json!("summary")),
        ("owner", json!({"submissionId":"other"})),
        ("summaryFor", json!("other")),
        ("sourceCommit", json!(42)),
        ("sourceCallRefs", json!(["other"])),
        ("targetConversationId", json!("other")),
    ] {
        pair.apply(
            vec![("request:meter".into(), set(&request, field, value))],
            false,
        );
    }
    for (field, value) in [
        ("usage", json!({"input":101,"output":20})),
        ("finalFields", json!([])),
        ("recordedAt", json!(43)),
    ] {
        pair.apply(
            vec![("attempt:meter:1".into(), set(&saved, field, value))],
            false,
        );
    }
    let path = std::env::temp_dir().join(format!("solaris-usage-bad-{}.jsonl", uid()));
    std::fs::copy(&pair.paths[0], &path).unwrap();
    let mut raw = Journal::open(&path).unwrap();
    raw.repair_tail().unwrap();
    raw.commit(vec![(
        "attempt:meter:1".into(),
        set(&saved, "finalFields", json!([])),
    )])
    .unwrap();
    raw.commit(vec![("attempt:meter:1".into(), saved)]).unwrap();
    raw.close().unwrap();
    assert_eq!(
        Journal::open_validated(&path, validate_records)
            .err()
            .unwrap()
            .code,
        "corrupt-session"
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn frozen_catalog_must_keep_the_provider_component() {
    let mut pair = Pair::new();
    pair.apply(vec![("init".into(),json!({"kind":"generation","sessionId":"b098f3e9-09a4-4345-a655-114f6ad06b54","owner":{"id":"owner","namespace":"test","scope":"test"},"config":{"generate":{"model":"selected/model","provider":{"id":"other","models":[{"id":"model"}]}}}}))],false);
}

#[test]
fn new_requests_cannot_omit_frozen_attribution_even_without_an_attempt() {
    let mut pair = Pair::new();
    let mut base = history_fixture(3);
    base.insert(
        "input:fixture".into(),
        json!({"requestId":"fixture","submissionId":"fixture-submission","content":"fixture"}),
    );
    pair.apply(
        base.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        true,
    );
    let before = std::fs::read(&pair.paths[0]).unwrap();
    let malformed = json!({"payload":{"history":{"id":"h","count":3}}});
    let a = pair
        .optimized
        .commit(vec![("request:missing".into(), malformed.clone())]);
    let b = pair
        .full
        .commit(vec![("request:missing".into(), malformed.clone())]);
    let path = std::env::temp_dir().join(format!("solaris-request-shape-{}.jsonl", uid()));
    std::fs::write(&path, before).unwrap();
    let mut raw = Journal::open(&path).unwrap();
    raw.repair_tail().unwrap();
    raw.commit(vec![("request:missing".into(), malformed)])
        .unwrap();
    raw.close().unwrap();
    let cold = Journal::open_validated(&path, validate_records);
    let projected = crate::usage::project(&raw.records, raw.seq, &crate::UsageOptions::default());
    eprintln!(
        "request shape full_error={} hot_error={} cold_error={} usage_error={}",
        b.is_err(),
        a.is_err(),
        cold.is_err(),
        projected.is_err()
    );
    std::fs::remove_file(path).unwrap();
    assert!(a.is_err() && b.is_err() && cold.is_err() && projected.is_err());
    let complete = json!({"requestRef":"damaged","model":"fixture/model","purpose":"answer","owner":{"submissionId":"fixture-submission"},"payload":{"history":{"id":"h","count":3}}});
    for field in ["requestRef", "model", "owner", "purpose"] {
        let mut damaged = complete.clone();
        damaged.as_object_mut().unwrap().remove(field);
        pair.apply(vec![("request:damaged".into(), damaged)], false);
    }
    pair.apply(
        vec![(
            "request:prepared".into(),
            set(&complete, "requestRef", json!("prepared")),
        )],
        true,
    );
    assert_eq!(
        crate::usage::project(
            &pair.optimized.records,
            pair.optimized.seq,
            &crate::UsageOptions::default()
        )
        .unwrap()["totals"]["attempts"],
        0
    );
}

#[test]
fn cold_oracle_rejects_bad_middle_batch_even_after_later_repair() {
    let path = std::env::temp_dir().join(format!("solaris-dj01-middle-{}.jsonl", uid()));
    let mut raw = Journal::open(&path).unwrap();
    raw.repair_tail().unwrap();
    let base = history_fixture(3);
    raw.commit(
        base.iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
    )
    .unwrap();
    raw.commit(vec![("message:h:0".into(), json!(false))])
        .unwrap();
    raw.commit(vec![("message:h:0".into(), base["message:h:0"].clone())])
        .unwrap();
    raw.close().unwrap();
    let error = Journal::open_incremental(&path, validate_records, validate_changes)
        .err()
        .unwrap();
    assert_eq!(error.code, "corrupt-session");
    std::fs::remove_file(path).unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn optimized_commit_keeps_owned_guard_after_lost_receipt_until_close() {
    let path = std::env::temp_dir().join(format!("solaris-dj01-owned-{}.jsonl", uid()));
    let mut journal = Journal::open_incremental(&path, validate_records, validate_changes).unwrap();
    journal.repair_tail().unwrap();
    let mut base = history_fixture(3);
    base.insert("request:meter".into(), json!({"requestRef":"meter","model":"fixture/model","purpose":"answer","owner":{"submissionId":"sub"},"payload":{"history":{"id":"h","count":3}}}));
    let registered = Attempt::new("meter".into(), 1, 42);
    base.insert(registered.key(), registered.into_value());
    journal
        .commit(
            base.iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        )
        .unwrap();
    let before = journal.records.clone();
    let (notices, _) = broadcast::channel(32);
    let (signal, _) = watch::channel(false);
    let stored = Arc::new(Stored {
        server: Weak::new(),
        folder: path.parent().unwrap().to_owned(),
        state: State::new(Runtime {
            journal,
            ready: true,
            blocked: String::new(),
            deleted: false,
            epoch: 0,
            observer_generation: 0,
            worker: None,
            timer: None,
            partial: Value::Null,
            previews: std::collections::HashMap::new(),
        }),
        notices,
        signal,
        resuming: tokio::sync::Mutex::new(()),
        child_jobs: tokio::sync::Mutex::new(HashMap::new()),
        active_calls: Arc::new(Mutex::new(HashSet::new())),
        active_requests: Arc::new(Mutex::new(HashSet::new())),
    });
    let mut notices = stored.notices.subscribe();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (written_tx, written_rx) = tokio::sync::oneshot::channel();
    let (write_tx, write_rx) = std::sync::mpsc::channel();
    let (return_tx, return_rx) = std::sync::mpsc::channel();
    let writer = {
        let stored = stored.clone();
        tokio::spawn(async move {
            let mut state = stored.state.lock().await;
            let notices = stored.notices.clone();
            state
                .blocking(move |state| {
                    entered_tx.send(()).unwrap();
                    write_rx.recv().unwrap();
                    publish_commit(
                        state,
                        vec![("state".into(), json!({"status":"saved"})), ("attempt:meter:1".into(), json!({"requestRef":"meter","number":1,"recordedAt":42,"usage":{"input":5,"output":3},"finalFields":["input","output"]}))],
                        &notices,
                    )
                    .unwrap();
                    written_tx.send(()).unwrap();
                    return_rx.recv().unwrap();
                })
                .await;
        })
    };
    entered_rx.await.unwrap();
    assert!(notices.try_recv().is_err());
    writer.abort();
    assert!(writer.await.unwrap_err().is_cancelled());
    let close = {
        let stored = stored.clone();
        tokio::spawn(async move {
            stored.close().await;
        })
    };
    tokio::task::yield_now().await;
    assert!(!close.is_finished());
    write_tx.send(()).unwrap();
    written_rx.await.unwrap();
    assert!(!close.is_finished());
    assert_eq!(notices.try_recv().unwrap()["type"], "change");
    assert!(!before.contains_key("state"));
    // A complete line exists while the original caller has no receipt or guard.
    let cold = Journal::open_validated(&path, validate_records).unwrap();
    assert_eq!(cold.seq, 2);
    assert_eq!(cold.records["state"]["status"], "saved");
    assert_eq!(
        cold.records["attempt:meter:1"]["usage"],
        json!({"input":5,"output":3})
    );
    assert_eq!(before["attempt:meter:1"]["usage"], json!({}));
    return_tx.send(()).unwrap();
    close.await.unwrap();
    let mut state = stored.state.lock().await;
    assert!(!state.ready);
    assert_eq!(state.epoch, 1);
    assert_eq!(state.journal.seq, 2);
    assert_eq!(notices.try_recv().unwrap()["type"], "closed");
    assert!(notices.try_recv().is_err());
    state.journal.close().unwrap();
    std::fs::remove_file(path).unwrap();
}

#[test]
fn saved_input_error_details_are_immutable_and_cannot_be_added_later() {
    let mut pair = Pair::new();
    let base = history_fixture(0);
    pair.apply(
        base.iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        true,
    );
    let details = json!({"constraint":"material-read","conversationId":"conversation-a"});
    let input = json!({
        "requestId":"one",
        "submissionId":"sub",
        "acceptedAt":1,
        "deadlineAt":10,
        "stop":{"status":"failed","code":"conversation-forbidden","details":details},
        "terminal":{"status":"failed","code":"conversation-forbidden","details":details}
    });
    pair.apply(vec![("input:one".into(), input.clone())], true);
    let mut invalid_shape_pair = Pair::new();
    invalid_shape_pair.apply(
        base.iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        true,
    );
    let mut invalid_shape = input.clone();
    invalid_shape["stop"]["details"] = json!(null);
    invalid_shape["terminal"]["details"] = json!(["invalid"]);
    invalid_shape_pair.apply(vec![("input:one".into(), invalid_shape)], false);

    let mut changed_both = input.clone();
    changed_both["stop"]["details"]["sourceTool"] = json!("query");
    changed_both["terminal"]["details"]["sourceTool"] = json!("query");
    pair.apply(vec![("input:one".into(), changed_both)], false);

    let mut removed_both = input.clone();
    removed_both["stop"]
        .as_object_mut()
        .unwrap()
        .remove("details");
    removed_both["terminal"]
        .as_object_mut()
        .unwrap()
        .remove("details");
    pair.apply(vec![("input:one".into(), removed_both)], false);

    let mut no_details = input;
    no_details["stop"]
        .as_object_mut()
        .unwrap()
        .remove("details");
    no_details["terminal"]
        .as_object_mut()
        .unwrap()
        .remove("details");
    let mut empty_pair = Pair::new();
    empty_pair.apply(
        base.iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        true,
    );
    empty_pair.apply(vec![("input:one".into(), no_details.clone())], true);
    no_details["stop"]["details"] = details.clone();
    no_details["terminal"]["details"] = details;
    empty_pair.apply(vec![("input:one".into(), no_details)], false);

    let mut request_pair = Pair::new();
    request_pair.apply(
        base.iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        true,
    );
    let request = request_pair.optimized.records["request:r0"].clone();
    let mut invalid_request_pair = Pair::new();
    invalid_request_pair.apply(
        base.iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        true,
    );
    invalid_request_pair.apply(
        vec![(
            "request:r0".into(),
            set(
                &request,
                "stop",
                json!({"status":"failed","code":"conversation-forbidden","details":null}),
            ),
        )],
        false,
    );
    let stopped = set(
        &request,
        "stop",
        json!({"status":"failed","code":"conversation-forbidden","details":{"constraint":"material-read"}}),
    );
    request_pair.apply(vec![("request:r0".into(), stopped.clone())], true);
    let changed = set(
        &stopped,
        "stop",
        json!({"status":"failed","code":"conversation-forbidden","details":{"constraint":"target"}}),
    );
    request_pair.apply(vec![("request:r0".into(), changed)], false);
    let mut no_details = stopped;
    no_details["stop"]
        .as_object_mut()
        .unwrap()
        .remove("details");
    request_pair.apply(vec![("request:r0".into(), no_details)], false);

    let mut request_pair = Pair::new();
    request_pair.apply(
        base.iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        true,
    );
    let request = request_pair.optimized.records["request:r0"].clone();
    let mut no_details = set(
        &request,
        "stop",
        json!({"status":"failed","code":"conversation-forbidden"}),
    );
    request_pair.apply(vec![("request:r0".into(), no_details.clone())], true);
    no_details["stop"]["details"] = json!({"constraint":"material-read"});
    request_pair.apply(vec![("request:r0".into(), no_details)], false);
}
