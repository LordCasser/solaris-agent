//! 从同一固定快照的请求、attempt 与物理消息解释可压缩的闭合 step 前缀。

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::errors::{Error, Result};

/// 只在本次解释中存在的 assistant 决策及其配对进度,不保存第二份索引。
struct Decision {
    request_settled: bool,
    remaining_calls: usize,
    end: u64,
}

/// 返回目标 conversation 已闭合 step 的物理排他结束下标。
///
/// `records`、`order` 与已校验且按物理 index 排序的 `messages` 必须来自同一
/// 固定分支快照。`order` 是记录 id 的首插序,BTreeMap 字典序不能代替它。
/// 请求只按同 conversation、同 turn 的最近 answer 归属;一次 `replaces`
/// 归回原请求族。第一个未闭合决策之后没有切点,分支下标的间隙保持原样。
#[allow(
    dead_code,
    reason = "S4 records 解释先落地,context/execution 消费者单独接线"
)]
pub(crate) fn closed_step_ends(
    records: &BTreeMap<String, Value>,
    order: &[String],
    conversation_key: &str,
    messages: &[Value],
) -> Result<Vec<u64>> {
    let conversation_id = records
        .get(conversation_key)
        .and_then(|conversation| conversation["conversationId"].as_str())
        .ok_or_else(corrupt)?;
    let message_prefix = format!("message:{conversation_id}:");
    let mut latest_answer = BTreeMap::new();
    let mut families = BTreeMap::new();
    let mut owners = BTreeMap::new();
    for id in order {
        let Some(record) = records.get(id) else {
            continue;
        };
        if let Some(reference) = id.strip_prefix("request:") {
            if record["purpose"] != "answer"
                || record["owner"]["conversationKey"] != conversation_key
            {
                continue;
            }
            let Some(turn) = record["owner"]["turnId"].as_str() else {
                continue;
            };
            // 当前执行每个准备位置最多替换一次,不解释任意 replacement 图。
            let family = record["replaces"].as_str().unwrap_or(reference);
            families.insert(reference, family);
            latest_answer.insert(turn, family);
        } else if id.starts_with(&message_prefix) && record["role"] == "assistant" {
            if let Some(family) = record["turnId"]
                .as_str()
                .and_then(|turn| latest_answer.get(turn))
            {
                let index = record["index"].as_u64().ok_or_else(corrupt)?;
                owners.insert(index, *family);
            }
        }
    }

    let mut pending = BTreeSet::new();
    for (id, attempt) in records {
        if attempt["status"] != "pending" {
            continue;
        }
        let Some(reference) = id
            .strip_prefix("attempt:")
            .and_then(|suffix| suffix.rsplit_once(':').map(|(reference, _)| reference))
        else {
            continue;
        };
        if let Some(family) = families.get(reference) {
            pending.insert(*family);
        }
    }

    let mut decisions = Vec::<Decision>::new();
    let mut calls = BTreeMap::new();
    for message in messages {
        match message["role"].as_str() {
            Some("assistant") => {
                let index = message["index"].as_u64().ok_or_else(corrupt)?;
                let position = decisions.len();
                let mut remaining_calls = 0;
                for call in message["toolCalls"].as_array().into_iter().flatten() {
                    let turn = message["turnId"].as_str().ok_or_else(corrupt)?;
                    let reference = call["callRef"].as_str().ok_or_else(corrupt)?;
                    let provider_id = call["id"].as_str().ok_or_else(corrupt)?;
                    if calls
                        .insert((turn, reference), (position, provider_id))
                        .is_some()
                    {
                        return Err(corrupt());
                    }
                    remaining_calls += 1;
                }
                decisions.push(Decision {
                    request_settled: owners
                        .get(&index)
                        .is_some_and(|family| !pending.contains(family)),
                    remaining_calls,
                    end: index.checked_add(1).ok_or_else(corrupt)?,
                });
            }
            Some("tool") => {
                let turn = message["turnId"].as_str().ok_or_else(corrupt)?;
                let reference = message["callRef"].as_str().ok_or_else(corrupt)?;
                let (position, provider_id) =
                    calls.remove(&(turn, reference)).ok_or_else(corrupt)?;
                if message["callId"].as_str() != Some(provider_id) {
                    return Err(corrupt());
                }
                let decision = &mut decisions[position];
                decision.remaining_calls -= 1;
                decision.end = message["index"]
                    .as_u64()
                    .and_then(|index| index.checked_add(1))
                    .ok_or_else(corrupt)?;
            }
            _ => {}
        }
    }

    Ok(decisions
        .into_iter()
        .take_while(|decision| decision.request_settled && decision.remaining_calls == 0)
        .map(|decision| decision.end)
        .collect())
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use serde_json::{Value, json};

    use super::closed_step_ends;
    use crate::storage::Journal;

    const CONVERSATION: &str = "conversation:investigation:r1:research";
    const ID: &str = "c1";

    #[derive(Default)]
    struct Snapshot {
        records: BTreeMap<String, Value>,
        order: Vec<String>,
        messages: Vec<Value>,
    }

    impl Snapshot {
        fn new() -> Self {
            let mut snapshot = Self::default();
            snapshot.put(
                CONVERSATION,
                json!({"conversationId": ID, "messageCount": 1}),
            );
            snapshot.put("turn:t1", json!({"turnId": "t1", "status": "running"}));
            snapshot.message(json!({"index": 0, "role": "system", "content": "prefix"}));
            snapshot
        }

        fn put(&mut self, id: &str, value: Value) {
            if !self.records.contains_key(id) {
                self.order.push(id.to_owned());
            }
            self.records.insert(id.to_owned(), value);
        }

        fn request(&mut self, reference: &str, turn: &str, purpose: &str) {
            self.put(
                &format!("request:{reference}"),
                json!({"purpose": purpose,
                    "owner": {"submissionId": "input", "turnId": turn, "conversationKey": CONVERSATION}}),
            );
        }

        fn attempt(&mut self, reference: &str, number: u64, status: &str) {
            self.put(
                &format!("attempt:{reference}:{number}"),
                json!({"number": number, "status": status}),
            );
        }

        fn message(&mut self, message: Value) {
            let index = message["index"].as_u64().unwrap();
            self.put(&format!("message:{ID}:{index}"), message.clone());
            self.messages.push(message);
        }

        fn ends(&self) -> Vec<u64> {
            closed_step_ends(&self.records, &self.order, CONVERSATION, &self.messages).unwrap()
        }
    }

    fn assistant(index: u64, turn: &str, calls: &[(&str, &str)]) -> Value {
        json!({"index": index, "role": "assistant", "turnId": turn, "content": "decision",
            "toolCalls": calls.iter().map(|(reference, id)|
                json!({"callRef": reference, "id": id, "name": "fetch", "arguments": "{}"}))
                .collect::<Vec<_>>()})
    }

    fn receipt(index: u64, turn: &str, reference: &str, provider_id: &str) -> Value {
        json!({"index": index, "role": "tool", "turnId": turn, "callRef": reference,
            "callId": provider_id, "name": "fetch", "content": "result", "isError": false})
    }

    fn replacement(snapshot: &mut Snapshot, reference: &str, original: &str) {
        snapshot.request(reference, "t1", "answer");
        snapshot
            .records
            .get_mut(&format!("request:{reference}"))
            .unwrap()["replaces"] = json!(original);
    }

    #[test]
    fn running_turn_has_multiple_closed_steps_at_the_last_paired_receipt() {
        let mut snapshot = Snapshot::new();
        snapshot.request("z-first", "t1", "answer");
        snapshot.attempt("z-first", 1, "succeeded");
        snapshot.message(assistant(
            2,
            "t1",
            &[("r1", "provider-1"), ("r2", "provider-2")],
        ));
        snapshot.message(receipt(3, "t1", "r2", "provider-2"));
        assert!(
            snapshot.ends().is_empty(),
            "every declaration needs a receipt"
        );
        snapshot.message(receipt(4, "t1", "r1", "provider-1"));
        snapshot.request("a-second", "t1", "answer");
        snapshot.attempt("a-second", 1, "succeeded");
        snapshot.message(assistant(5, "t1", &[]));
        assert_eq!(snapshot.records["turn:t1"]["status"], "running");
        assert_eq!(snapshot.ends(), [5, 6]);
    }

    #[test]
    fn an_open_first_step_blocks_later_cuts_and_an_open_tail_keeps_earlier_cuts() {
        for first_open in [true, false] {
            let mut snapshot = Snapshot::new();
            snapshot.request("first", "t1", "answer");
            snapshot.message(assistant(
                1,
                "t1",
                if first_open { &[("open", "p")] } else { &[] },
            ));
            snapshot.request("second", "t1", "answer");
            snapshot.message(assistant(
                2,
                "t1",
                if first_open { &[] } else { &[("open", "p")] },
            ));
            assert_eq!(snapshot.ends(), if first_open { vec![] } else { vec![2] });
        }
    }

    #[test]
    fn provider_ids_can_repeat_but_each_call_ref_still_needs_its_own_receipt() {
        let mut snapshot = Snapshot::new();
        snapshot.request("first", "t1", "answer");
        snapshot.message(assistant(1, "t1", &[("r1", "reused")]));
        snapshot.message(receipt(2, "t1", "r1", "reused"));
        snapshot.request("second", "t1", "answer");
        snapshot.message(assistant(3, "t1", &[("r2", "reused")]));
        assert_eq!(snapshot.ends(), [3]);
        snapshot.message(receipt(4, "t1", "r2", "reused"));
        assert_eq!(snapshot.ends(), [3, 5]);
    }

    #[test]
    fn receipts_with_another_reference_turn_or_provider_id_are_corruption() {
        for (turn, reference, provider_id) in [
            ("t1", "other-ref", Some("p")),
            ("other-turn", "r1", Some("p")),
            ("t1", "r1", Some("other-provider")),
            ("t1", "r1", None),
        ] {
            let mut snapshot = Snapshot::new();
            snapshot.request("answer", "t1", "answer");
            snapshot.message(assistant(1, "t1", &[("r1", "p")]));
            let mut tool = receipt(2, turn, reference, provider_id.unwrap_or("p"));
            if provider_id.is_none() {
                tool.as_object_mut().unwrap().remove("callId");
            }
            snapshot.message(tool);
            let error = closed_step_ends(
                &snapshot.records,
                &snapshot.order,
                CONVERSATION,
                &snapshot.messages,
            )
            .unwrap_err();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("corrupt-session", 503)
            );
        }
    }

    #[test]
    fn any_pending_attempt_in_the_request_family_leaves_its_step_open() {
        for pending_ref in ["original", "replacement"] {
            let mut snapshot = Snapshot::new();
            snapshot.request("original", "t1", "answer");
            replacement(&mut snapshot, "replacement", "original");
            snapshot.attempt("original", 1, "failed");
            snapshot.attempt("replacement", 1, "succeeded");
            snapshot.attempt(pending_ref, 2, "pending");
            snapshot.message(assistant(1, "t1", &[]));
            snapshot.request("later", "t1", "answer");
            snapshot.message(assistant(2, "t1", &[]));
            assert!(snapshot.ends().is_empty(), "pending in {pending_ref}");
            snapshot.attempt(pending_ref, 2, "stop-unknown");
            assert_eq!(snapshot.ends(), [2, 3]);
        }
    }

    #[test]
    fn later_and_other_conversation_pending_attempts_do_not_reopen_an_earlier_step() {
        let mut snapshot = Snapshot::new();
        snapshot.request("earlier", "t1", "answer");
        snapshot.attempt("earlier", 1, "succeeded");
        snapshot.message(assistant(1, "t1", &[]));
        snapshot.request("later", "t1", "answer");
        snapshot.attempt("later", 1, "pending");
        snapshot.message(assistant(2, "t1", &[]));
        snapshot.put(
            "request:sibling",
            json!({"purpose": "answer", "owner": {
            "conversationKey": "conversation:child:t1:sibling", "turnId": "t1"}}),
        );
        snapshot.attempt("sibling", 1, "pending");
        assert_eq!(snapshot.ends(), [2]);
    }

    #[test]
    fn summary_ask_and_other_owners_do_not_replace_the_latest_answer() {
        let mut snapshot = Snapshot::new();
        snapshot.request("answer", "t1", "answer");
        for purpose in ["summary", "ask", "recall"] {
            snapshot.request(purpose, "t1", purpose);
            snapshot.attempt(purpose, 1, "pending");
        }
        snapshot.request("other-turn", "t2", "answer");
        snapshot.attempt("other-turn", 1, "pending");
        snapshot.put(
            "request:other-conversation",
            json!({"purpose": "answer", "owner": {
            "conversationKey": "conversation:child:t1:other", "turnId": "t1"}}),
        );
        snapshot.attempt("other-conversation", 1, "pending");
        snapshot.message(assistant(1, "t1", &[]));
        assert_eq!(snapshot.ends(), [2]);
    }

    #[test]
    fn requests_without_an_assistant_and_replacements_add_no_steps() {
        let mut snapshot = Snapshot::new();
        snapshot.request("waiting-for-child", "t1", "answer");
        snapshot.attempt("waiting-for-child", 1, "pending");
        assert!(snapshot.ends().is_empty());
        snapshot.request("next-answer", "t1", "answer");
        replacement(&mut snapshot, "replacement", "next-answer");
        snapshot.message(assistant(4, "t1", &[]));
        assert_eq!(
            snapshot.ends(),
            [5],
            "the assistant belongs to the nearest answer family"
        );
    }

    #[test]
    fn an_assistant_without_an_answer_owner_is_not_a_closed_prefix() {
        let mut snapshot = Snapshot::new();
        snapshot.request("ask-only", "t1", "ask");
        snapshot.message(assistant(1, "t1", &[]));
        snapshot.request("answer", "t1", "answer");
        snapshot.message(assistant(2, "t1", &[]));
        assert!(snapshot.ends().is_empty());
    }

    #[test]
    fn sparse_message_indices_are_physical_ends_and_inputs_remain_unchanged() {
        let mut snapshot = Snapshot::new();
        snapshot.request("first", "t1", "answer");
        snapshot.message(assistant(7, "t1", &[("r1", "p")]));
        snapshot.message(receipt(12, "t1", "r1", "p"));
        snapshot.request("second", "t1", "answer");
        snapshot.message(assistant(20, "t1", &[]));
        let before = (
            snapshot.records.clone(),
            snapshot.order.clone(),
            snapshot.messages.clone(),
        );
        assert_eq!(snapshot.ends(), [13, 21]);
        assert_eq!(
            (snapshot.records, snapshot.order, snapshot.messages),
            before
        );
    }

    #[test]
    fn first_insert_order_and_cold_journal_replay_have_the_same_answer_attribution() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut snapshot = Snapshot::new();
        snapshot.request("z-first", "t1", "answer");
        snapshot.attempt("z-first", 1, "pending");
        snapshot.request("a-latest", "t1", "answer");
        snapshot.attempt("a-latest", 1, "pending");
        snapshot.message(assistant(3, "t1", &[]));
        let mut journal = Journal::open(&path).unwrap();
        for id in &snapshot.order {
            journal
                .append(&[json!({"id": id, "value": snapshot.records[id]})])
                .unwrap();
        }
        let order = journal.order().to_vec();
        journal
            .append(&[json!({"id": "attempt:a-latest:1", "value": {
            "number": 1, "status": "succeeded"}})])
            .unwrap();
        assert_eq!(
            journal.order(),
            order,
            "attempt updates preserve first-insert positions"
        );
        let live = closed_step_ends(
            journal.records(),
            journal.order(),
            CONVERSATION,
            &snapshot.messages,
        )
        .unwrap();
        assert_eq!(live, [4], "z is older although its reference sorts after a");
        journal.close();
        let before = std::fs::read(&path).unwrap();
        let cold = Journal::open(&path).unwrap();
        assert_eq!(cold.order(), order);
        assert_eq!(cold.records(), journal.records());
        assert_eq!(
            closed_step_ends(
                cold.records(),
                cold.order(),
                CONVERSATION,
                &snapshot.messages
            )
            .unwrap(),
            live
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[test]
    fn a_sibling_receipt_cannot_close_the_selected_snapshot_before_or_after_replay() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("branches.jsonl");
        let mut snapshot = Snapshot::new();
        snapshot.request("answer", "t1", "answer");
        snapshot.message(assistant(3, "t1", &[("r1", "p")]));
        let mut journal = Journal::open(&path).unwrap();
        let prefix = snapshot
            .order
            .iter()
            .map(|id| json!({"id": id, "value": snapshot.records[id]}))
            .collect::<Vec<_>>();
        journal.append(&prefix).unwrap();
        let sibling = receipt(4, "t1", "r1", "p");
        journal
            .append(&[json!({"id": "message:c1:4", "value": sibling})])
            .unwrap();
        let selected = journal.snapshot(Some(&BTreeSet::from([1])), None);
        let order = journal
            .order()
            .iter()
            .filter(|id| selected.contains_key(*id))
            .cloned()
            .collect::<Vec<_>>();
        assert!(
            closed_step_ends(&selected, &order, CONVERSATION, &snapshot.messages)
                .unwrap()
                .is_empty()
        );
        let mut complete_messages = snapshot.messages.clone();
        complete_messages.push(sibling);
        assert_eq!(
            closed_step_ends(
                journal.records(),
                journal.order(),
                CONVERSATION,
                &complete_messages
            )
            .unwrap(),
            [5]
        );
        journal.close();
        let cold = Journal::open(&path).unwrap();
        let selected_cold = cold.snapshot(Some(&BTreeSet::from([1])), None);
        assert_eq!(selected_cold, selected);
        assert!(
            closed_step_ends(&selected_cold, &order, CONVERSATION, &snapshot.messages)
                .unwrap()
                .is_empty()
        );
    }
}
